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
 * Rebuilds search for the slots of an SST (physical) slot-migration import, on disk.
 *
 * An SST import installs the source's keys with the source's DocIdMeta, and search keeps out of
 * their slots while the RAM overlay replays (disk_asm_import_window.h). Each import attempt
 * (`task_id`) then rebuilds them:
 *
 * - IMPORT_SST_BASE_READY: the master takes the import gate, which holds back the source's later
 *   writes (the live tail) until search releases it. A replica runs every step below on its
 *   master's stage events, but holds no gate: the tail reaches it only after its master's.
 * - IMPORT_RAM_OVERLAY_RESTORE_END: freezes the participating indexes, the disk indexes that
 *   exist now, and starts a single AsyncScan sweep of the slots. For every key it clears the
 *   DocIdMeta, skips the key if it expired, and indexes it into each participating index whose
 *   rule selects it. An index created later is never indexed into, even under a reused name.
 * - The sweep completed: the slots leave the import window. The master releases the gate once
 *   every replica's sweep completed too (disk_asm_replica_wait.h), so the live tail is indexed by
 *   its notifications, and its deletes find the sweep's own docIds, on every node. A replica
 *   whose rebuild fails makes the master fail its own. A sweep
 *   that ends any other way fails the attempt, which keeps the gate and is never re-swept: a
 *   second sweep would clear DocIdMeta the first one wrote.
 * - A failed rebuild aborts the attempt (RedisModule_ClusterAbortSlotMigration).
 * - IMPORT_COMPLETED / IMPORT_FAILED: ends the attempt, stopping its sweep.
 * - After IMPORT_FAILED, the slots stay in the import window until Flex trims them with
 *   TRIM_BACKGROUND, whose handler deletes their documents.
 * - The backfill of an index created after the overlay ended waits for the import to end
 *   (DiskASM_ImportRebuild_DefersBackfill): the sweep never indexes into it, and the backfill
 *   skips slots this node does not serve yet, so started earlier it would miss them for good.
 *
 * Every function runs on the main thread or under the GIL.
 */

// Handlers of the import's stage events. Flex runs at most one ASM task per node, so each applies
// to the live attempt.
void DiskASM_ImportRebuild_OnBaseReady(RedisModuleCtx *ctx,
                                       const RedisModuleClusterSlotMigrationInfo *info);
void DiskASM_ImportRebuild_OnOverlayStart(void);
void DiskASM_ImportRebuild_OnOverlayEnd(RedisModuleCtx *ctx, const char *taskId);
// Returns whether the slots stay in the import window until their trim.
bool DiskASM_ImportRebuild_OnImportEnded(bool completed);

#ifdef ENABLE_ASSERT
// Whether `key`'s slot is being rebuilt. Flex promises that no write and no delete reaches such a
// slot until the gate is released, which debug builds assert.
bool DiskASM_ImportRebuild_IsRebuildingKey(const RedisModuleString *key);
#endif

// A replica's dataset is replaced: by a flush, or a load. The load then restores the attempt its
// master's snapshot shows (DiskASM_ImportRebuild_RegisterType), once it ended. `fromSst`: the
// load reused the snapshot's disk indexes rather than rebuilding them from the keyspace.
void DiskASM_ImportRebuild_OnFlush(void);
void DiskASM_ImportRebuild_OnLoadingStarted(void);
void DiskASM_ImportRebuild_OnLoadingEnded(RedisModuleCtx *ctx, bool fromSst);
void DiskASM_ImportRebuild_OnLoadingFailed(void);

// Registers the aux-only type a snapshot saves the live attempt in: its task, slots, frozen
// specId, and how far its rebuild got. A replica that loads its master's snapshot during the hold
// restores the attempt from it: it waits for the stages still to come, sweeps the slots again
// when the snapshot caught the sweep part way, or is done. The backfills the load starts for later
// indexes wait for the restored attempt as for a live one.
int DiskASM_ImportRebuild_RegisterType(RedisModuleCtx *ctx);

// Makes the next rebuild that finishes on this node fail, as if its sweep had.
void DiskASM_ImportRebuild_FailNextRebuildForTests(void);

// Makes the next master wait for its replicas settle at once, as if every replica had rebuilt.
void DiskASM_ImportRebuild_SkipNextReplicaWaitForTests(void);

// _FT.ASM_GATE_RELEASED <task_id>: replicated by the master as it releases attempt `task_id`'s
// gate. A replica that has not rebuilt the slots by then missed the hold, and requests a full sync.
int DiskASM_ImportRebuild_GateReleasedCommand(RedisModuleCtx *ctx, RedisModuleString **argv,
                                              int argc);

// _FT.ASM_REBUILD_STATUS <task_id>: replies [this node's id, done|failed|pending], whether this
// replica rebuilt the slots of its master's attempt `task_id`. Called by the master's replica wait
// (disk_asm_replica_wait.h).
int DiskASM_ImportRebuild_StatusCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
// Whether the backfill of the index `specId` must not start yet. Only meaningful on disk, the only
// mode with SST imports. Lock-free, for reindex threads.
bool DiskASM_ImportRebuild_DefersBackfill(uint64_t specId);

// INFO fields of the latest import attempt, active or ended.
void DiskASM_ImportRebuild_AddInfo(RedisModuleInfoCtx *ctx);

#ifdef __cplusplus
}
#endif
