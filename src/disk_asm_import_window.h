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
#include <stddef.h>
#include <stdint.h>

#include "redismodule.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Slots of an SST (physical) slot-migration import whose keys search must neither
 * index nor de-index on its own.
 *
 * The keys of an SST import arrive with the DocIdMeta of the source: their docIds
 * name the source's documents, and here they may name unrelated local ones. The RAM
 * overlay then replaces the stale SST copy of every key the source changed since its
 * last flush. For a key in the window:
 *
 * - keyspace notifications are ignored: the rebuild that follows the overlay indexes
 *   the imported keys from their final values;
 * - the DocIdMeta unlink callback deletes no document by docId.
 *
 * The window opens when the overlay starts and closes when it ends, where the slots
 * become rebuilding slots (below). A failed import's slots enter it again until Flex
 * trims them.
 *
 * Rebuilding slots carry the tag of the import search is rebuilding them for
 * (disk_asm_import_rebuild.h). DocIdMeta that search writes in such a slot carries that
 * tag, and DocIdMeta that does not is the source's: doc_id_meta.c treats it as absent.
 * So the rebuild and the writes that reach the slots while it runs, such as the live
 * tail on a replica, index each key exactly once, in either order.
 *
 * Both are driven by the ASM state machine (asm_state_machine.h) and the import rebuild,
 * only when search runs on disk.
 *
 * Every function, and every read of the counters below, must run on the main thread or
 * under the GIL: the stage events, keyspace notifications and the DocIdMeta callbacks all
 * do, so the state is not atomic. A reader off the GIL would need atomics.
 */

// Number of slots in the window, exposed only for the inline fast path below.
extern uint32_t DiskASM_ImportWindow_numSlots_g;

// Every slot of `slots` enters the window.
void DiskASM_ImportWindow_Open(const RedisModuleSlotRangeArray *slots);

// Every slot of `slots` leaves the window.
void DiskASM_ImportWindow_Close(const RedisModuleSlotRangeArray *slots);

// Every slot leaves the window.
void DiskASM_ImportWindow_Reset(void);

// The window's slots as ranges, allocated with rm_malloc, or NULL when the window is empty.
RedisModuleSlotRangeArray *DiskASM_ImportWindow_Ranges(void);

// Whether `slot` is in the window.
bool DiskASM_IsSlotBeingImported(unsigned int slot);

// The out-of-line part of DiskASM_IsKeyBeingImported.
bool DiskASM_IsKeySlotBeingImported(const RedisModuleString *key);

// Whether `key` is in the window: its notifications are ignored and its unlink keeps its
// documents. `key` may be NULL, which is never in the window.
static inline bool DiskASM_IsKeyBeingImported(const RedisModuleString *key) {
  return DiskASM_ImportWindow_numSlots_g != 0 && key && DiskASM_IsKeySlotBeingImported(key);
}

// The out-of-line part of DiskASM_IsAnySlotBeingImported.
bool DiskASM_IsAnyRangeSlotBeingImported(const RedisModuleSlotRangeArray *slots);

// Whether any slot of `slots` is in the window. The window is empty on a node that imports
// nothing, such as a source trimming the slots it migrated away, so that check is inline.
static inline bool DiskASM_IsAnySlotBeingImported(const RedisModuleSlotRangeArray *slots) {
  return DiskASM_ImportWindow_numSlots_g != 0 && slots &&
         DiskASM_IsAnyRangeSlotBeingImported(slots);
}

// Number of rebuilding slots, exposed only for the inline fast path below.
extern uint32_t DiskASM_RebuildSlots_numSlots_g;

// Every slot of `slots` is rebuilt for the import tagged `tag`, which is never 0.
void DiskASM_RebuildSlots_Set(const RedisModuleSlotRangeArray *slots, uint64_t tag);

// Every slot of `slots` stops being rebuilt.
void DiskASM_RebuildSlots_Clear(const RedisModuleSlotRangeArray *slots);

// No slot is rebuilt.
void DiskASM_RebuildSlots_Reset(void);

// The tag `slot` is rebuilt for, or 0 when it is not rebuilt.
uint64_t DiskASM_RebuildTagOfSlot(unsigned int slot);

// The out-of-line part of DiskASM_RebuildTagOfKey.
uint64_t DiskASM_RebuildTagOfKeySlot(const RedisModuleString *key);

// The tag `key`'s slot is rebuilt for, or 0 when it is not rebuilt. `key` may be NULL.
static inline uint64_t DiskASM_RebuildTagOfKey(const RedisModuleString *key) {
  return DiskASM_RebuildSlots_numSlots_g != 0 && key ? DiskASM_RebuildTagOfKeySlot(key) : 0;
}

#ifdef __cplusplus
}
#endif
