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
 * - IMPORT_SST_BASE_READY: a master takes the import gate, which holds back the source's later
 *   writes (the live tail) until search releases it.
 * - IMPORT_RAM_OVERLAY_RESTORE_END: freezes the participating indexes, the disk indexes that
 *   exist now, turns the slots into rebuilding slots tagged for the attempt, and starts an
 *   AsyncScan pass over them. For every key that does not carry the tag, it clears the DocIdMeta,
 *   skips the key if it expired, and indexes it into each participating index whose rule selects
 *   it, under the tag. An index created later is never indexed into, even under a reused name.
 * - The pass completed: the slots stop being rebuilt and a master releases the gate, so the live
 *   tail is indexed by its notifications, and its deletes find the sweep's own docIds. A pass
 *   that ends any other way fails the rebuild: a master aborts the attempt
 *   (RedisModule_ClusterAbortSlotMigration), a replica requests a full sync
 *   (RedisModule_ReplicaRequestFullSync).
 * - IMPORT_COMPLETED / IMPORT_FAILED: ends the attempt. A failed attempt's pass stops, and its
 *   slots stay in the import window until Flex trims them with TRIM_BACKGROUND, whose handler
 *   deletes their documents.
 *
 * A replica takes no gate, so the master's live tail and IMPORT_COMPLETED can reach it while its
 * pass runs. The tag lets the tail and the pass index each key once, whichever comes first, so a
 * replica's rebuild outlives a completed attempt. If the replica cannot yet scan every slot when
 * the attempt completes, the pass may miss keys, and a second one runs once it can. A replica
 * that full-synced after its master's base was ready starts the rebuild at the overlay's end.
 * - The backfill of an index created after a rebuild froze its indexes waits until every such
 *   rebuild on this node ended (DiskASM_ImportRebuild_DefersBackfill): the sweep never indexes
 *   into it, and the backfill skips slots this node does not serve yet, so started earlier it
 *   would miss them for good. On a master that is the attempt's end. On a replica it is its own
 *   rebuild's end, which can come after: a backfill that reached an imported key first would tag
 *   it, and the rebuild would skip it for the indexes it froze.
 *
 * A replica that loads its master's dataset during an import gets IMPORT_STARTED for it from
 * Flex, and none of the stages the import already went through. It rebuilds the import's slots
 * under the import's tag once the load ended and it serves them, or from the stages that still
 * reach it. A node that hot-restarts after its master completed the import, with its own rebuild
 * unfinished, loses the rebuild: nothing records it.
 *
 * Every function runs on the main thread or under the GIL.
 */

// Handlers of the import's stage events. Flex runs at most one ASM task per node, so each applies
// to the live attempt.
void DiskASM_ImportRebuild_OnImportStarted(RedisModuleCtx *ctx,
                                           const RedisModuleClusterSlotMigrationInfo *info);
void DiskASM_ImportRebuild_OnBaseReady(RedisModuleCtx *ctx,
                                       const RedisModuleClusterSlotMigrationInfo *info);
void DiskASM_ImportRebuild_OnOverlayEnd(RedisModuleCtx *ctx,
                                        const RedisModuleClusterSlotMigrationInfo *info);
// Returns whether the slots stay in the import window until their trim.
bool DiskASM_ImportRebuild_OnImportEnded(const char *taskId, bool completed);

// The trim of `slots` starts: a rebuild of any of them is abandoned.
void DiskASM_ImportRebuild_OnTrimStarted(const RedisModuleSlotRangeArray *slots);

// A load replaces the dataset: every rebuild is abandoned, with a full sync this replica still
// waits to request. The load may restore its master's import, rebuilt once it ended.
void DiskASM_ImportRebuild_OnLoadingStarted(void);
void DiskASM_ImportRebuild_OnLoadingEnded(void);

#ifdef ENABLE_ASSERT
// Whether `key`'s slot is being rebuilt behind the import gate. Flex promises that no write and
// no delete reaches such a slot until the gate is released, which debug builds assert. `key` may
// be NULL.
bool DiskASM_ImportRebuild_IsGatedKey(const RedisModuleString *key);
#endif

// Whether the backfill of the index `specId` must not start yet. Only meaningful on disk, the only
// mode with SST imports. Lock-free, for reindex threads.
bool DiskASM_ImportRebuild_DefersBackfill(uint64_t specId);

// Makes the next rebuild that finishes on this node fail, as if its pass had.
void DiskASM_ImportRebuild_FailNextRebuildForTests(void);

// While held, no rebuild pass starts; the rebuilds wait.
void DiskASM_ImportRebuild_HoldPassesForTests(bool hold);

// INFO fields of the latest rebuild, active or ended.
void DiskASM_ImportRebuild_AddInfo(RedisModuleInfoCtx *ctx);

#ifdef __cplusplus
}
#endif
