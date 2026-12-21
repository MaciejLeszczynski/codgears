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

/*
 * Cluster-wide resolution locks on top of the Linux kernel DLM.
 *
 * Classic Coda protects a resolution with a per-replica volume write lock
 * (V_VolLock) that the coordinator takes on every server through
 * RS_LockAndFetch and drops with RS_UnlockVol.  If the unlock never
 * arrives (coordinator crashed, RPC lost) the subordinate only finds out
 * through the lock queue manager's blind 300 second timeout, and a
 * resolution that legitimately takes longer than that has its lock broken.
 *
 * With dlm=1 in server.conf the coordinator additionally holds an
 * exclusive DLM lock named "res.<replicated volume id>" in the "coda"
 * lockspace for the whole resolution.  The kernel releases that lock when
 * the holding process exits or its node leaves the cluster, so a
 * subordinate can ask the DLM whether the coordinator is still there:
 *
 *   - not held  -> the volume lock leaked, release it now;
 *   - held      -> a coordinator is still working, keep the volume lock;
 *   - unknown   -> DLM unavailable or slow, fall back to the timeout.
 *
 * All calls are asynchronous underneath and wait through IOMGR_Select, so
 * a slow or recovering lockspace only delays the calling LWP (bounded by
 * a timeout), never the whole server.
 */

#ifndef _VOL_CLUSTERLOCK_H_
#define _VOL_CLUSTERLOCK_H_ 1

#include <vice.h>

struct ClusterLock;

/* Join (creating if needed) the "coda" lockspace. Returns 0 on success;
 * on failure, or when built without libdlm, cluster locking stays
 * disabled and every call below degrades to the classic behaviour. */
int ClusterLock_Init(int enable);
void ClusterLock_Shutdown(void);
int ClusterLock_Enabled(void);

/* Coordinator: take the resolution lock for a replicated volume without
 * queueing.  Returns 0 (granted, *lk set), EWOULDBLOCK (another
 * coordinator holds it), or another errno (DLM unusable; *lk == NULL and
 * the caller should continue with classic locking only). */
int ClusterLock_AcquireResolve(VolumeId repvol, struct ClusterLock **lk);
void ClusterLock_Release(struct ClusterLock *lk);

/* Subordinate: is a resolution lock for repvol currently held anywhere in
 * the cluster?  Returns 1 (held), 0 (free), -1 (unknown). */
int ClusterLock_ResolveHeld(VolumeId repvol);

#endif /* _VOL_CLUSTERLOCK_H_ */
