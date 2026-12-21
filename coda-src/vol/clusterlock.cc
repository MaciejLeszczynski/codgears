/* BLURB gpl

                           Coda File System
                              Release 8

          Copyright (c) 1987-2021 Carnegie Mellon University
                  Additional copyrights listed below

This  code  is  distributed "AS IS" without warranty of any kind under
the terms of the GNU General Public Licence Version 2, as shown in the
file  LICENSE.  The  technical and financial  contributors to Coda are
listed in the file CREDITS.

                        Additional copyrights
                           none currently

#*/

/* Cluster-wide resolution locks on the kernel DLM, see clusterlock.h. */

#ifdef HAVE_CONFIG_H
#include <config.h>
#endif

#ifdef __cplusplus
extern "C" {
#endif

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/time.h>
#include <sys/select.h>
#include <lwp/lwp.h>
#ifdef HAVE_LIBDLM
#include <libdlm.h>
#include <linux/dlmconstants.h>
#endif

#ifdef __cplusplus
}
#endif

#include <util.h>
#include <srv.h>
#include "clusterlock.h"

#ifndef HAVE_LIBDLM

int ClusterLock_Init(int enable)
{
    if (enable)
        SLog(0, "ClusterLock: dlm=1 requested but built without libdlm");
    return enable ? ENOSYS : 0;
}
void ClusterLock_Shutdown(void) {}
int ClusterLock_Enabled(void)
{
    return 0;
}
int ClusterLock_AcquireResolve(VolumeId, struct ClusterLock **lk)
{
    *lk = NULL;
    return ENOSYS;
}
void ClusterLock_Release(struct ClusterLock *) {}
int ClusterLock_ResolveHeld(VolumeId)
{
    return -1;
}

#else /* HAVE_LIBDLM */

#define CL_LOCKSPACE "coda"
/* NOQUEUE requests complete as soon as the resource master answers; this
 * only expires while the lockspace is in recovery or the network is down. */
#define CL_TIMEOUT_SECS 5

static dlm_lshandle_t cl_ls = NULL;
static int cl_fd            = -1;

enum cl_phase
{
    CL_LOCKING,
    CL_HELD,
    CL_UNLOCKING,
};

/* One DLM lock request. Heap allocated because the kernel writes the
 * completion into lksb asynchronously, possibly after the LWP that issued
 * the request has given up waiting (then 'orphaned' is set and the AST
 * cleans up). */
struct ClusterLock {
    struct dlm_lksb lksb;
    enum cl_phase phase;
    int done; /* completion AST for the current phase arrived */
    int status; /* lksb.sb_status at completion */
    int orphaned; /* nobody waits for or owns this lock any more */
    char name[32];
};

static void cl_unlock_async(struct ClusterLock *lk);

/* Completion AST, run from dlm_dispatch() inside whichever LWP happens to
 * be waiting on the lockspace fd. */
static void cl_ast(void *arg)
{
    struct ClusterLock *lk = (struct ClusterLock *)arg;
    lk->status             = lk->lksb.sb_status;
    lk->done               = 1;

    switch (lk->phase) {
    case CL_LOCKING:
        if (lk->status == 0)
            lk->phase = CL_HELD;
        if (lk->orphaned) {
            if (lk->status == 0)
                cl_unlock_async(lk); /* granted after the caller timed out */
            else
                free(lk);
        }
        break;
    case CL_UNLOCKING:
        /* DLM_EUNLOCK on success; nobody waits for unlocks */
        if (lk->status != DLM_EUNLOCK)
            SLog(0, "ClusterLock: unlock of %s completed with %d", lk->name,
                 lk->status);
        free(lk);
        break;
    case CL_HELD:
        break;
    }
}

static void cl_unlock_async(struct ClusterLock *lk)
{
    lk->phase = CL_UNLOCKING;
    lk->done  = 0;
    if (dlm_ls_unlock(cl_ls, lk->lksb.sb_lkid, 0, &lk->lksb, lk) != 0) {
        /* the lock dies with the process; don't leak the struct */
        SLog(0, "ClusterLock: dlm_ls_unlock(%s) failed: %s", lk->name,
             strerror(errno));
        free(lk);
    }
}

/* Wait for lk's completion AST without blocking other LWPs. */
static int cl_wait(struct ClusterLock *lk)
{
    struct timeval start, now;
    gettimeofday(&start, NULL);

    while (!lk->done) {
        fd_set rfds;
        struct timeval tv = { 0, 200000 };
        FD_ZERO(&rfds);
        FD_SET(cl_fd, &rfds);
        if (IOMGR_Select(cl_fd + 1, &rfds, NULL, NULL, &tv) > 0)
            dlm_dispatch(cl_fd);
        if (lk->done)
            break;
        gettimeofday(&now, NULL);
        if (now.tv_sec - start.tv_sec >= CL_TIMEOUT_SECS)
            return ETIMEDOUT;
    }
    return 0;
}

/* Request 'name' in 'mode' without queueing. Returns 0 and the held lock,
 * EWOULDBLOCK if it conflicts, or another errno. */
static int cl_trylock(const char *name, uint32_t mode, struct ClusterLock **out)
{
    *out = NULL;
    if (!cl_ls)
        return ENOTCONN;

    struct ClusterLock *lk = (struct ClusterLock *)calloc(1, sizeof(*lk));
    if (!lk)
        return ENOMEM;
    strncpy(lk->name, name, sizeof(lk->name) - 1);
    lk->phase = CL_LOCKING;

    if (dlm_ls_lock(cl_ls, mode, &lk->lksb, LKF_NOQUEUE, lk->name,
                    strlen(lk->name), 0, cl_ast, lk, NULL, NULL) != 0) {
        int err = errno;
        SLog(0, "ClusterLock: dlm_ls_lock(%s) failed: %s", lk->name,
             strerror(err));
        free(lk);
        return err ? err : EIO;
    }

    if (cl_wait(lk) == ETIMEDOUT) {
        SLog(0, "ClusterLock: %s: no answer from the DLM in %ds", lk->name,
             CL_TIMEOUT_SECS);
        lk->orphaned = 1; /* cl_ast frees (and unlocks) it later */
        return ETIMEDOUT;
    }

    if (lk->status == 0) {
        *out = lk;
        return 0;
    }
    int status = lk->status;
    free(lk);
    return (status == EAGAIN) ? EWOULDBLOCK : status;
}

int ClusterLock_Init(int enable)
{
    if (!enable)
        return 0;

    /* creates the lockspace if this is the first member, joins otherwise;
     * blocks until dlm_controld has done the membership handshake */
    cl_ls = dlm_new_lockspace(CL_LOCKSPACE, 0600, 0);
    if (!cl_ls) {
        int err = errno;
        SLog(0,
             "ClusterLock: cannot join DLM lockspace \"%s\": %s "
             "(is dlm_controld running?); using classic volume locks only",
             CL_LOCKSPACE, strerror(err));
        return err ? err : EIO;
    }
    cl_fd = dlm_ls_get_fd(cl_ls);
    SLog(0, "ClusterLock: joined DLM lockspace \"%s\"", CL_LOCKSPACE);
    return 0;
}

void ClusterLock_Shutdown(void)
{
    if (!cl_ls)
        return;
    /* the kernel drops all of our locks when the lockspace is released */
    dlm_release_lockspace(CL_LOCKSPACE, cl_ls, 1);
    cl_ls = NULL;
    cl_fd = -1;
}

int ClusterLock_Enabled(void)
{
    return cl_ls != NULL;
}

static void resolve_name(VolumeId repvol, char *buf, size_t len)
{
    snprintf(buf, len, "res.%08x", (unsigned)repvol);
}

int ClusterLock_AcquireResolve(VolumeId repvol, struct ClusterLock **lk)
{
    char name[32];
    *lk = NULL;
    if (!cl_ls)
        return ENOTCONN;
    resolve_name(repvol, name, sizeof(name));
    int rc = cl_trylock(name, LKM_EXMODE, lk);
    SLog(1, "ClusterLock_AcquireResolve(%s) = %d", name, rc);
    return rc;
}

void ClusterLock_Release(struct ClusterLock *lk)
{
    if (!lk)
        return;
    SLog(1, "ClusterLock_Release(%s)", lk->name);
    cl_unlock_async(lk);
}

int ClusterLock_ResolveHeld(VolumeId repvol)
{
    char name[32];
    struct ClusterLock *probe;

    if (!cl_ls)
        return -1;
    resolve_name(repvol, name, sizeof(name));

    /* PR is compatible with other probes but conflicts with the
     * coordinator's EX, including one held by this very process. */
    int rc = cl_trylock(name, LKM_PRMODE, &probe);
    if (rc == 0) {
        cl_unlock_async(probe);
        return 0;
    }
    if (rc == EWOULDBLOCK)
        return 1;
    return -1;
}

#endif /* HAVE_LIBDLM */
