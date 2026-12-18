/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include <stdbool.h>
#include <stdint.h>

#include "redismodule.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Waits, on an SST import's destination master, until every replica has rebuilt the import's
 * slots, so the master can release its import gate.
 *
 * A replica runs the same sweep as its master, started by the same stage events, and the live
 * tail reaches it only after the gate is released. Releasing it is therefore safe once each
 * replica's sweep has completed: no replica can then meet a tail write in a slot it still sweeps.
 *
 * The wait runs in rounds. Each round asks every replica the cluster config lists for this node
 * (`_FT.ASM_REBUILD_STATUS`), from a background thread, over TLS when `tls-cluster` is set. The
 * wait ends:
 * - with DISK_ASM_REPLICAS_REBUILT after a round in which every replica answered done, no
 *   replica joined the config, the master links no more replicas than the round asked, and the
 *   server forked no child (a link or a fork may be a replica the config does not list yet);
 * - with DISK_ASM_REPLICA_FAILED as soon as a replica answers failed;
 * - with DISK_ASM_REPLICA_UNREACHABLE as soon as a replica cannot be asked: connecting, TLS,
 *   AUTH or the request fails, or another node answers at its address.
 * A replica that answers pending, as it does while it full-syncs, holds the gate: the wait has no
 * time bound.
 *
 * Every function runs on the main thread or under the GIL.
 */

typedef enum {
  DISK_ASM_REPLICAS_REBUILT,
  DISK_ASM_REPLICA_FAILED,
  DISK_ASM_REPLICA_UNREACHABLE,
} DiskASMReplicaWaitOutcome;

typedef struct {
  size_t rounds;
  // Replicas the latest settled round asked, and those of them that answered done.
  size_t replicas;
  size_t done;
} DiskASMReplicaWaitStats;

typedef void (*DiskASMReplicaWaitCB)(DiskASMReplicaWaitOutcome outcome,
                                     const DiskASMReplicaWaitStats *stats, void *privdata);

typedef struct DiskASMReplicaWait DiskASMReplicaWait;

// Calls `cb` once, from a timer, unless cancelled first. The wait is freed after `cb` returns.
DiskASMReplicaWait *DiskASMReplicaWait_Start(const char *taskId, DiskASMReplicaWaitCB cb,
                                             void *privdata);
// Frees the wait; `cb` is not called.
void DiskASMReplicaWait_Cancel(DiskASMReplicaWait *wait);

// Counts the forks the rounds compare against. Subscribed to RedisModuleEvent_ForkChild.
void DiskASMReplicaWait_OnForkChild(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent,
                                    void *data);

const DiskASMReplicaWaitStats *DiskASMReplicaWait_Stats(const DiskASMReplicaWait *wait);

#ifdef __cplusplus
}
#endif
