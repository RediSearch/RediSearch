/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "op_block_client.h"
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>

#include "types_ffi.h"
#include "debug_commands.h"
#include "indexes.h"
#include "indexes_scan.h"
#include "indexes_scanner.h"
#include "coord/debug_command_names.h"
#include "vecsim/vec_sim_debug.h"
#include "inverted_index.h"
#include "redis_index.h"
#include "numeric_range_tree.h"
#include "inverted_index_ffi.h"
#include "tag_index.h"
#include "iterators_ffi.h"
#include "iterators/vector_top_k.h"
#include "numeric_range_tree_ffi.h"
#include "sorting_vector_ffi.h"
#include "sparse_vector_index_ffi.h"
#include "geometry/geometry_api.h"
#include "geometry_index.h"
#include "phonetic_manager.h"
#include "gc/gc.h"
#include "module.h"
#include "query_memory.h"
#include "query_request.h"
#include "util/redis_mem_info.h"
#include "trie/trie.h"
#include "triemap_ffi.h"
#include "util/workers.h"
#include "cursor.h"
#include "aggregate/aggregate_debug.h"
#include "hybrid/hybrid_debug.h"
#include "notifications.h"
#include "hybrid/hybrid_exec.h"
#include "reply.h"
#include "info/info_command.h"
#include "search_disk.h"
#include "ext/debug_scorers.h"
#include "query_error_ffi.h"
#include "doc_id_meta.h"
#include "coord/rmr/rmr.h"
#include "vecsim/info_iterator.h"
#include "vecsim/vec_sim.h"
#include "vecsim/vec_sim_common.h"
#include "concurrent_ctx.h"
#include "config.h"
#include "doc_table.h"
#include "deleted_docs_ffi.h"
#include "field_spec.h"
#include "geometry/geometry_types.h"
#include "hiredis/sds.h"
#include "iterators/iterator_api.h"
#include "profile/options.h"
#include "profile/profile.h"
#include "query_error.h"
#include "redisearch.h"
#include "rmalloc.h"
#include "rmutil/args.h"
#include "rmutil/rm_assert.h"
#include "rqe_core.h"
#include "rules.h"
#include "search_ctx.h"
#include "search_disk_types.h"
#include "search_result_rs.h"
#include "spec.h"
#include "thpool/thpool.h"
#include "trie/rune_util.h"
#include "trie/trie_node.h"
#include "util/dict/dict.h"
#include "util/references.h"
#include "util/strconv.h"
#include "util/timeout.h"
#include "vector_index.h"

DebugCTX globalDebugCtx = {0};

// QueryDebugCtx API implementations
bool QueryDebugCtx_IsPaused(void) {
  return globalDebugCtx.query.pause;
}

void QueryDebugCtx_SetPause(bool pause) {
  globalDebugCtx.query.pause = pause;
}

ResultProcessor* QueryDebugCtx_GetDebugRP(void) {
  return globalDebugCtx.query.debugRP;
}

void QueryDebugCtx_SetDebugRP(ResultProcessor* debugRP) {
  globalDebugCtx.query.debugRP = debugRP;
}

bool QueryDebugCtx_HasDebugRP(void) {
  return globalDebugCtx.query.debugRP != NULL;
}

#ifdef ENABLE_ASSERT
// Global coordinator reduce debug context (separate from DebugCTX since it uses atomics)
static CoordReduceDebugCtx globalCoordReduceDebugCtx = {0};

bool CoordReduceDebugCtx_IsPaused(void) {
  return atomic_load(&globalCoordReduceDebugCtx.pause);
}

void CoordReduceDebugCtx_SetPause(bool pause) {
  atomic_store(&globalCoordReduceDebugCtx.pause, pause);
}

int CoordReduceDebugCtx_GetPauseBeforeN(void) {
  return atomic_load(&globalCoordReduceDebugCtx.pauseBeforeN);
}

void CoordReduceDebugCtx_SetPauseBeforeN(int n) {
  atomic_store(&globalCoordReduceDebugCtx.pauseBeforeN, n);
  // Reset reduce count when setting a new pause point
  atomic_store(&globalCoordReduceDebugCtx.reduceCount, 0);
}

void CoordReduceDebugCtx_IncrementReduceCount(void) {
  atomic_fetch_add(&globalCoordReduceDebugCtx.reduceCount, 1);
}

int CoordReduceDebugCtx_GetReduceCount(void) {
  return atomic_load(&globalCoordReduceDebugCtx.reduceCount);
}

// Global AggregateResults debug context (separate from DebugCTX since it uses atomics)
static AggregateResultsDebugCtx globalAggregateResultsDebugCtx = {0};

bool AggregateResultsDebugCtx_IsPaused(void) {
  return atomic_load(&globalAggregateResultsDebugCtx.pause);
}

void AggregateResultsDebugCtx_SetPause(bool pause) {
  atomic_store(&globalAggregateResultsDebugCtx.pause, pause);
}

int AggregateResultsDebugCtx_GetPauseAfterN(void) {
  return atomic_load(&globalAggregateResultsDebugCtx.pauseAfterN);
}

void AggregateResultsDebugCtx_SetPauseAfterN(int n) {
  atomic_store(&globalAggregateResultsDebugCtx.pauseAfterN, n);
  // Reset results count when setting a new pause point
  atomic_store(&globalAggregateResultsDebugCtx.resultsCount, 0);
}

void AggregateResultsDebugCtx_IncrementResultsCount(void) {
  atomic_fetch_add(&globalAggregateResultsDebugCtx.resultsCount, 1);
}

int AggregateResultsDebugCtx_GetResultsCount(void) {
  return atomic_load(&globalAggregateResultsDebugCtx.resultsCount);
}

// Global store results debug context
static StoreResultsDebugCtx globalStoreResultsDebugCtx = {0};

bool StoreResultsDebugCtx_IsPauseBeforeEnabled(void) {
  return atomic_load(&globalStoreResultsDebugCtx.pauseBeforeEnabled);
}

void StoreResultsDebugCtx_SetPauseBeforeEnabled(bool enabled, StoreResultsScope scope) {
  atomic_store(&globalStoreResultsDebugCtx.scope, (int)scope);
  atomic_store(&globalStoreResultsDebugCtx.pauseBeforeEnabled, enabled);
  atomic_store(&globalStoreResultsDebugCtx.pause, false);
}

bool StoreResultsDebugCtx_IsPauseAfterEnabled(void) {
  return atomic_load(&globalStoreResultsDebugCtx.pauseAfterEnabled);
}

void StoreResultsDebugCtx_SetPauseAfterEnabled(bool enabled, StoreResultsScope scope) {
  atomic_store(&globalStoreResultsDebugCtx.scope, (int)scope);
  atomic_store(&globalStoreResultsDebugCtx.pauseAfterEnabled, enabled);
  atomic_store(&globalStoreResultsDebugCtx.pause, false);
}

StoreResultsScope StoreResultsDebugCtx_GetScope(void) {
  return (StoreResultsScope)atomic_load(&globalStoreResultsDebugCtx.scope);
}

bool StoreResultsDebugCtx_IsPaused(void) {
  return atomic_load(&globalStoreResultsDebugCtx.pause);
}

void StoreResultsDebugCtx_SetPause(bool pause) {
  atomic_store(&globalStoreResultsDebugCtx.pause, pause);
}

// Tracks the currently active coordinator MRIterator. Set by RPNet after the
// iterator is created, cleared before it is released. A simple pointer is
// sufficient since tests only run one blocked aggregate at a time.
static _Atomic(struct MRIterator *) globalDebugBgIterator = NULL;

void DebugBgIterator_Set(struct MRIterator *it) {
  atomic_store_explicit(&globalDebugBgIterator, it, memory_order_release);
}

void DebugBgIterator_Clear(struct MRIterator *it) {
  // CAS so a stale clear (if iterators ever overlapped) cannot wipe the
  // pointer set by a newer iterator.
  struct MRIterator *expected = it;
  atomic_compare_exchange_strong_explicit(&globalDebugBgIterator, &expected, NULL,
                                          memory_order_release, memory_order_relaxed);
}

// ============================================================================
// Named Sync Points Implementation
// ============================================================================

// Maximum number of named sync points that can be armed simultaneously
#define SYNC_POINT_MAX_ARMED 16
// Maximum length of a sync point name
#define SYNC_POINT_NAME_MAX_LEN 64

// State of a single sync point
typedef struct SyncPointState {
  char name[SYNC_POINT_NAME_MAX_LEN];   // Name of the sync point
  atomic_bool armed;                    // Whether this sync point is armed (will block)
  _Atomic uint32_t waiting;             // Number of threads currently waiting at this point
  _Atomic uint32_t hit_count;           // Number of times this point was reached while armed
  _Atomic uint64_t last_hit_seq;         // Monotonic event id for the last armed hit
  _Atomic uint64_t last_release_seq;     // Monotonic event id for the last waiter release
  _Atomic long long auto_release_ms;    // >0: a parked SyncPoint_Wait self-releases after
                                        // this many ms even without a SIGNAL; 0: wait for SIGNAL.
} SyncPointState;

// Container for all sync point states
typedef struct SyncPointCtx {
  SyncPointState points[SYNC_POINT_MAX_ARMED];   // Array of sync points
  _Atomic uint32_t count;                        // Number of armed sync points
  _Atomic uint64_t next_event_seq;               // Monotonic sync-point event sequence
} SyncPointCtx;

static SyncPointCtx globalSyncPointCtx = {0};

static uint64_t SyncPoint_NextEventSeq(void) {
  return atomic_fetch_add(&globalSyncPointCtx.next_event_seq, 1) + 1;
}

void SyncPoint_PublishMaxSeq(_Atomic uint64_t *target, uint64_t seq) {
  uint64_t cur = atomic_load(target);
  do {
    if (cur >= seq) return;
  } while (!atomic_compare_exchange_weak(target, &cur, seq));
}

// Internal helper: find sync point by name
static SyncPointState* SyncPoint_FindByName(const char *name) {
  // Use acquire semantics to synchronize with the release fence in SyncPoint_Arm,
  // ensuring we see fully initialized slots when iterating.
  uint32_t count = atomic_load_explicit(&globalSyncPointCtx.count, memory_order_acquire);
  for (uint32_t i = 0; i < count; i++) {
    if (strcmp(globalSyncPointCtx.points[i].name, name) == 0) {
      return &globalSyncPointCtx.points[i];
    }
  }
  return NULL;
}

// Arm `name`, self-releasing a parked waiter after `auto_release_ms` (0 = wait
// for SIGNAL). Shared by SyncPoint_Arm / SyncPoint_ArmWithTimeout.
static bool SyncPoint_ArmInternal(const char *name, long long auto_release_ms) {
  SyncPointState *existing = SyncPoint_FindByName(name);
  if (existing) {
    // Publish the timeout before re-arming so a Wait that observes `armed`
    // reads the intended auto-release window (seq_cst stores order the two).
    atomic_store(&existing->auto_release_ms, auto_release_ms);
    atomic_store(&existing->hit_count, 0);
    atomic_store(&existing->last_hit_seq, 0);
    atomic_store(&existing->last_release_seq, 0);
    atomic_store(&existing->armed, true);
    return true;
  }
  // Reserve a slot atomically. We use a simple counter since ARM is only called
  // from the main thread (via FT.DEBUG command), so no concurrent ARMs occur.
  uint32_t idx = atomic_load(&globalSyncPointCtx.count);
  if (idx >= SYNC_POINT_MAX_ARMED) {
    return false;
  }
  // Initialize the slot BEFORE making it visible to avoid data race:
  // Other threads calling SyncPoint_FindByName iterate up to `count`,
  // so we must fully initialize before incrementing count.
  SyncPointState *sp = &globalSyncPointCtx.points[idx];
  strncpy(sp->name, name, SYNC_POINT_NAME_MAX_LEN - 1);
  sp->name[SYNC_POINT_NAME_MAX_LEN - 1] = '\0';
  atomic_store(&sp->auto_release_ms, auto_release_ms);
  atomic_store(&sp->hit_count, 0);
  atomic_store(&sp->last_hit_seq, 0);
  atomic_store(&sp->last_release_seq, 0);
  atomic_store(&sp->armed, true);
  // Note: We intentionally do NOT reset sp->waiting here.
  // The slot is either newly allocated (waiting is 0 from static init) or
  // reused after ClearAll drained it to 0. Resetting it here would race with
  // threads executing atomic_fetch_sub after exiting the spin-wait loop.

  // Memory fence: ensure all writes above are visible before incrementing count
  atomic_thread_fence(memory_order_release);
  atomic_fetch_add(&globalSyncPointCtx.count, 1);
  return true;
}

bool SyncPoint_Arm(const char *name) {
  return SyncPoint_ArmInternal(name, 0);
}

bool SyncPoint_ArmWithTimeout(const char *name, long long auto_release_ms) {
  return SyncPoint_ArmInternal(name, auto_release_ms);
}

void SyncPoint_Signal(const char *name) {
  SyncPointState *sp = SyncPoint_FindByName(name);
  if (sp) atomic_store(&sp->armed, false);  // Disarm to release waiting thread
}

bool SyncPoint_IsWaiting(const char *name) {
  const SyncPointState *sp = SyncPoint_FindByName(name);
  return sp ? (atomic_load(&sp->waiting) > 0) : false;
}

uint32_t SyncPoint_HitCount(const char *name) {
  const SyncPointState *sp = SyncPoint_FindByName(name);
  return sp ? atomic_load(&sp->hit_count) : 0;
}

uint64_t SyncPoint_LastHitSeq(const char *name) {
  const SyncPointState *sp = SyncPoint_FindByName(name);
  return sp ? atomic_load(&sp->last_hit_seq) : 0;
}

uint64_t SyncPoint_LastReleaseSeq(const char *name) {
  const SyncPointState *sp = SyncPoint_FindByName(name);
  return sp ? atomic_load(&sp->last_release_seq) : 0;
}

bool SyncPoint_IsArmed(const char *name) {
  const SyncPointState *sp = SyncPoint_FindByName(name);
  return sp ? atomic_load(&sp->armed) : false;
}

void SyncPoint_ClearAll(void) {
  uint32_t count = atomic_load(&globalSyncPointCtx.count);

  // First, disarm all sync points to release waiting threads
  for (uint32_t i = 0; i < count; i++) {
    atomic_store(&globalSyncPointCtx.points[i].armed, false);
  }

  // Wait for all waiting threads to exit their spin-wait loops.
  // This prevents a slot reuse race: if we reset count while a thread still
  // holds a pointer to a slot, a subsequent Arm could reuse that slot and
  // set armed=true, causing the old thread to get trapped waiting on the
  // wrong sync point.
  for (uint32_t i = 0; i < count; i++) {
    while (atomic_load(&globalSyncPointCtx.points[i].waiting) > 0) {
      usleep(1000);  // Brief sleep to avoid busy-waiting
    }
  }

  // Now it's safe to reset count - no threads hold pointers to slots
  atomic_store(&globalSyncPointCtx.count, 0);
}

void SyncPoint_Wait(const char *name) {
  SyncPointState *sp = SyncPoint_FindByName(name);
  if (!sp || !atomic_load(&sp->armed)) return;

  // Read the auto-release window once; >0 caps the park so it self-releases
  // even without a SIGNAL. This is what lets a test hold a background apply
  // while the main thread blocks in disable_compactions() (which waits for the
  // in-flight compaction) — a SIGNAL could never be processed by the frozen
  // main thread, so the timeout is the only way out.
  long long auto_release_ms = atomic_load(&sp->auto_release_ms);
  SyncPoint_PublishMaxSeq(&sp->last_hit_seq, SyncPoint_NextEventSeq());
  atomic_fetch_add(&sp->hit_count, 1);
  atomic_fetch_add(&sp->waiting, 1);  // Increment waiting counter
  long long waited_ms = 0;
  while (atomic_load(&sp->armed)) {
    if (auto_release_ms > 0 && waited_ms >= auto_release_ms) break;  // self-release
    usleep(1000);  // Spin-wait with 1ms sleep (matches existing pattern)
    waited_ms++;
  }
  SyncPoint_PublishMaxSeq(&sp->last_release_seq, SyncPoint_NextEventSeq());
  atomic_fetch_sub(&sp->waiting, 1);  // Decrement waiting counter
}

void SyncPoint_WaitUntil(const char *name, SyncPointStopFn stop_fn, void *arg) {
  SyncPointState *sp = SyncPoint_FindByName(name);
  if (!sp || !atomic_load(&sp->armed)) return;

  SyncPoint_PublishMaxSeq(&sp->last_hit_seq, SyncPoint_NextEventSeq());
  atomic_fetch_add(&sp->hit_count, 1);
  atomic_fetch_add(&sp->waiting, 1);
  while (atomic_load(&sp->armed)) {
    if (stop_fn && stop_fn(arg)) break;
    usleep(1000);
  }
  SyncPoint_PublishMaxSeq(&sp->last_release_seq, SyncPoint_NextEventSeq());
  atomic_fetch_sub(&sp->waiting, 1);
}

// Shard dispatch fault injection (test-only, see DebugSendError_* in header).
// Set from the main thread via FT.DEBUG SEND_ERROR, consumed from the IO threads.
static _Atomic int g_debugSendErrorCount = 0;

void DebugSendError_Arm(int count) {
  atomic_store(&g_debugSendErrorCount, count);
}

bool DebugSendError_Consume(void) {
  int cur = atomic_load(&g_debugSendErrorCount);
  while (cur > 0) {
    if (atomic_compare_exchange_weak(&g_debugSendErrorCount, &cur, cur - 1)) {
      return true;
    }
  }
  return false;
}

static _Atomic uint32_t g_pendingSpecWriters = 0;

void PendingSpecWriters_Incr(void) {
  atomic_fetch_add_explicit(&g_pendingSpecWriters, 1, memory_order_relaxed);
}

void PendingSpecWriters_Decr(void) {
  atomic_fetch_sub_explicit(&g_pendingSpecWriters, 1, memory_order_relaxed);
}

uint32_t PendingSpecWriters_Get(void) {
  return atomic_load_explicit(&g_pendingSpecWriters, memory_order_relaxed);
}

// Global hybrid store cursors debug context (for HREQ cursor storage only)
static HybridStoreCursorsDebugCtx globalHybridStoreCursorsDebugCtx = {0};

bool HybridStoreCursorsDebugCtx_IsPauseBeforeEnabled(void) {
  return atomic_load(&globalHybridStoreCursorsDebugCtx.pauseBeforeEnabled);
}

void HybridStoreCursorsDebugCtx_SetPauseBeforeEnabled(bool enabled) {
  atomic_store(&globalHybridStoreCursorsDebugCtx.pauseBeforeEnabled, enabled);
  atomic_store(&globalHybridStoreCursorsDebugCtx.pause, false);
}

bool HybridStoreCursorsDebugCtx_IsPauseAfterEnabled(void) {
  return atomic_load(&globalHybridStoreCursorsDebugCtx.pauseAfterEnabled);
}

void HybridStoreCursorsDebugCtx_SetPauseAfterEnabled(bool enabled) {
  atomic_store(&globalHybridStoreCursorsDebugCtx.pauseAfterEnabled, enabled);
  atomic_store(&globalHybridStoreCursorsDebugCtx.pause, false);
}

bool HybridStoreCursorsDebugCtx_IsPaused(void) {
  return atomic_load(&globalHybridStoreCursorsDebugCtx.pause);
}

void HybridStoreCursorsDebugCtx_SetPause(bool pause) {
  atomic_store(&globalHybridStoreCursorsDebugCtx.pause, pause);
}

static atomic_uint_fast64_t g_queryRequestOnFreeCount = 0;

void QueryRequestOnFreeDebug_Increment(void) {
  atomic_fetch_add_explicit(&g_queryRequestOnFreeCount, 1, memory_order_relaxed);
}

uint64_t QueryRequestOnFreeDebug_GetCount(void) {
  return atomic_load_explicit(&g_queryRequestOnFreeCount, memory_order_relaxed);
}
#endif

void validateDebugMode(DebugCTX *debugCtx) {
  // Debug mode is enabled if any of its field is non-default
  // Should be called after each debug command that changes the debugCtx
  debugCtx->debugMode =
    (debugCtx->bgIndexing.maxDocsTBscanned > 0) ||
    (debugCtx->bgIndexing.maxDocsTBscannedPause > 0) ||
    (debugCtx->bgIndexing.pauseBeforeScan) ||
    (debugCtx->bgIndexing.pauseOnOOM) ||
    (debugCtx->bgIndexing.pauseBeforeOOMretry);

}

// Debug commands read index structures that background GC and indexing mutate, so they hold
// the spec lock for their whole run like any other command. Release with SearchCtx_Release.
#define GET_SEARCH_CTX_LOCKED(name, lock)                           \
  RedisSearchCtx *sctx = NewSearchCtx(ctx, name, true);             \
  if (!sctx) {                                                      \
    RedisModule_ReplyWithError(ctx, "Can not create a search ctx"); \
    return REDISMODULE_OK;                                          \
  }                                                                 \
  lock(sctx->spec);
#define GET_SEARCH_CTX(name) GET_SEARCH_CTX_LOCKED(name, IndexSpec_LockRead)
#define GET_SEARCH_CTX_WRITE(name) GET_SEARCH_CTX_LOCKED(name, IndexSpec_LockWrite)

static void SearchCtx_Release(RedisSearchCtx *sctx) {
  IndexSpec_Unlock(sctx->spec);
  SearchCtx_Free(sctx);
}

#define REPLY_WITH_LONG_LONG(name, val, len)                  \
  RedisModule_ReplyWithStringBuffer(ctx, name, strlen(name)); \
  RedisModule_ReplyWithLongLong(ctx, val);                    \
  len += 2;

#define REPLY_WITH_DOUBLE(name, val, len)                     \
  RedisModule_ReplyWithStringBuffer(ctx, name, strlen(name)); \
  RedisModule_ReplyWithDouble(ctx, val);                      \
  len += 2;

#define REPLY_WITH_STR(name, len)                        \
  RedisModule_ReplyWithStringBuffer(ctx, name, strlen(name)); \
  len += 1;

#define START_POSTPONED_LEN_ARRAY(array_name) \
  size_t len_##array_name = 0;                \
  RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN)

#define ARRAY_LEN_VAR(array_name) len_##array_name

#define END_POSTPONED_LEN_ARRAY(array_name) \
  RedisModule_ReplySetArrayLength(ctx, len_##array_name)

static void ReplyIteratorResultsIDs(QueryIterator *iterator, RedisModuleCtx *ctx) {
  size_t resultSize = 0;
  RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
  while (iterator->Read(iterator) == ITERATOR_OK) {
    RedisModule_ReplyWithLongLong(ctx, iterator->lastDocId);
    ++resultSize;
  }
  RedisModule_ReplySetArrayLength(ctx, resultSize);
  iterator->Free(iterator);
}

static void ReplyReaderResultsIDs(IndexReader *reader, RSIndexResult *res, RedisModuleCtx *ctx) {
  size_t resultSize = 0;
  RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
  while (IndexReader_Next(reader, res)) {
      RedisModule_ReplyWithLongLong(ctx, res->docId);
      ++resultSize;
  }
  RedisModule_ReplySetArrayLength(ctx, resultSize);
  IndexReader_Free(reader);
  IndexResult_Free(res);
}

static FieldSpec *getFieldByNameAndType(IndexSpec *spec, RedisModuleString *fieldNameRS,
                                          FieldType t) {
  size_t len;
  const char *fieldName = RedisModule_StringPtrLen(fieldNameRS, &len);
  const FieldSpec *fieldSpec = IndexSpec_GetFieldWithLength(spec, fieldName, len);
  if (!fieldSpec || !FIELD_IS(fieldSpec, t)) {
    return NULL;
  }
  return (FieldSpec *)fieldSpec;
}

typedef struct {
  // The ratio between *num entries to the index size (in blocks)* an inverted index.
  double blocks_efficiency;
} InvertedIndexStats;

DEBUG_COMMAND(DumpTerms) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  rune *rstr = NULL;
  t_len slen = 0;
  float score = 0;
  size_t termLen;

  RedisModule_ReplyWithArray(ctx, Trie_Size(sctx->spec->terms));

  TrieIterator *it = Trie_IterateAll(sctx->spec->terms);
  while (TrieIterator_Next(it, &rstr, &slen, NULL, &score, NULL, NULL)) {
    char *res = runesToStr(rstr, slen, &termLen);
    RedisModule_ReplyWithStringBuffer(ctx, res, termLen);
    rm_free(res);
  }
  TrieIterator_Free(it);

  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}


static size_t InvertedIndexSummaryHeader(RedisModuleCtx *ctx, InvertedIndex *invidx) {
  IISummary summary = InvertedIndex_Summary(invidx);
  size_t invIdxBulkLen = 0;

  REPLY_WITH_LONG_LONG("numDocs", summary.number_of_docs, invIdxBulkLen);
  REPLY_WITH_LONG_LONG("numEntries", summary.number_of_entries, invIdxBulkLen);
  REPLY_WITH_LONG_LONG("lastId", summary.last_doc_id, invIdxBulkLen);
  REPLY_WITH_LONG_LONG("flags", summary.flags, invIdxBulkLen);
  REPLY_WITH_LONG_LONG("numberOfBlocks", summary.number_of_blocks, invIdxBulkLen);
  if (summary.has_efficiency) {
    REPLY_WITH_DOUBLE("blocks_efficiency (numEntries/numberOfBlocks)", summary.block_efficiency, invIdxBulkLen);
  }
  return invIdxBulkLen;
}

DEBUG_COMMAND(InvertedIndexSummary) {
  size_t len;
  const char *invIdxName = NULL;
  InvertedIndex *invidx = NULL;
  size_t invIdxBulkLen = 0;
  size_t blockCount = 0;
  IIBlockSummary *blocksSummary = NULL;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  invIdxName = RedisModule_StringPtrLen(argv[3], &len);
  invidx = Redis_OpenInvertedIndex(sctx->spec, invIdxName, len, 0, NULL);
  if (!invidx) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Can not find the inverted index");
    goto end;
  }

  RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
  invIdxBulkLen = InvertedIndexSummaryHeader(ctx, invidx);

  RedisModule_ReplyWithStringBuffer(ctx, "blocks", strlen("blocks"));

  blocksSummary = InvertedIndex_BlocksSummary(invidx, &blockCount);

  for (size_t i = 0; i < blockCount; i++) {
    IIBlockSummary *blockSummary = blocksSummary + i;
    size_t blockBulkLen = 0;
    RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);

    REPLY_WITH_LONG_LONG("firstId", blockSummary->first_doc_id, blockBulkLen);
    REPLY_WITH_LONG_LONG("lastId", blockSummary->last_doc_id, blockBulkLen);
    REPLY_WITH_LONG_LONG("numEntries", blockSummary->number_of_entries, blockBulkLen);

    RedisModule_ReplySetArrayLength(ctx, blockBulkLen);
  }

  InvertedIndex_BlocksSummaryFree(blocksSummary, blockCount);

  invIdxBulkLen += 2;

  RedisModule_ReplySetArrayLength(ctx, invIdxBulkLen);

end:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

DEBUG_COMMAND(DumpInvertedIndex) {
  size_t len = 0;
  const char *invIdxName = NULL;
  InvertedIndex *invidx = NULL;
  IndexDecoderCtx decoderCtx;
  IndexReader *reader = NULL;
  RSIndexResult *res = NULL;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  invIdxName = RedisModule_StringPtrLen(argv[3], &len);
  invidx = Redis_OpenInvertedIndex(sctx->spec, invIdxName, len, 0, NULL);
  if (!invidx) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Can not find the inverted index");
    goto end;
  }
  decoderCtx = (IndexDecoderCtx){.fieldmask_tag = IndexDecoderCtx_FieldMask, .fieldmask = RS_FIELDMASK_ALL};
  reader = NewIndexReader(invidx, decoderCtx);
  res = NewTokenRecord(NULL, 1);
  res->freq = 1;
  res->fieldMask = RS_FIELDMASK_ALL;
  ReplyReaderResultsIDs(reader, res, sctx->redisCtx);

end:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

// FT.DEBUG NUMIDX_SUMMARY INDEX_NAME NUMERIC_FIELD_NAME
DEBUG_COMMAND(NumericIndexSummary) {
  FieldSpec *fs = NULL;
  NumericRangeTree *rt = NULL;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_NUMERIC | INDEXFLD_T_GEO);
  if (!fs) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Could not find given field in index spec");
    goto end;
  }
  rt = openNumericOrGeoIndex(sctx->spec, fs, DONT_CREATE_INDEX);
  NumericRangeTree_DebugSummary(sctx->redisCtx, rt);
end:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

// FT.DEBUG DUMP_NUMIDX <INDEX_NAME> <NUMERIC_FIELD_NAME> [WITH_HEADERS]
DEBUG_COMMAND(DumpNumericIndex) {
  FieldSpec *fs = NULL;
  bool with_headers = false;
  NumericRangeTree *rt = NULL;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_NUMERIC | INDEXFLD_T_GEO);
  if (!fs) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Could not find given field in index spec");
    goto end;
  }

  // It's a debug command... lets not waste time on string comparison.
  with_headers = argc == 5 ? true : false;

  rt = openNumericOrGeoIndex(sctx->spec, fs, DONT_CREATE_INDEX);
  NumericRangeTree_DebugDumpIndex(sctx->redisCtx, rt, with_headers);
end:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

DEBUG_COMMAND(DumpGeometryIndex) {
  FieldSpec *fs = NULL;
  const GeometryIndex *idx = NULL;
  const GeometryApi *api = NULL;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_GEOMETRY);
  if (!fs) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Could not find given field in index spec");
    goto end;
  }

  // TODO: use DONT_CREATE_INDEX and imitate the reply struct of an empty index.
  idx = OpenGeometryIndex(fs, CREATE_INDEX);
  if (!idx) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Could not open geoshape index");
    goto end;
  }
  api = GeometryApi_Get(idx);
  api->dump(idx, ctx);

end:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

// TODO: Elaborate prefixes dictionary information
// FT.DEBUG DUMP_PREFIX_TRIE
DEBUG_COMMAND(DumpPrefixTrie) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }

  TrieMap *prefixes_map = SchemaPrefixes_g;

  START_POSTPONED_LEN_ARRAY(prefixesMapDump);
  REPLY_WITH_LONG_LONG("prefixes_count", TrieMap_NUniqueKeys(prefixes_map), ARRAY_LEN_VAR(prefixesMapDump));
  REPLY_WITH_LONG_LONG("prefixes_trie_nodes", TrieMap_NNodes(prefixes_map), ARRAY_LEN_VAR(prefixesMapDump));
  END_POSTPONED_LEN_ARRAY(prefixesMapDump);

  return REDISMODULE_OK;
}

// FT.DEBUG DUMP_NUMIDXTREE INDEX_NAME NUMERIC_FIELD_NAME [MINIMAL]
DEBUG_COMMAND(DumpNumericIndexTree) {
  FieldSpec *fs = NULL;
  NumericRangeTree *rt = NULL;
  bool minimal = false;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 4 || argc > 5) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_NUMERIC | INDEXFLD_T_GEO);
  if (!fs) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Could not find given field in index spec");
    goto end;
  }
  rt = openNumericOrGeoIndex(sctx->spec, fs, DONT_CREATE_INDEX);
  minimal = argc > 4 && !strcasecmp(RedisModule_StringPtrLen(argv[4], NULL), "minimal");
  NumericRangeTree_DebugDumpTree(sctx->redisCtx, rt, minimal);
end:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

// FT.DEBUG SPEC_INVIDXES_INFO INDEX_NAME
DEBUG_COMMAND(SpecInvertedIndexesInfo) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  START_POSTPONED_LEN_ARRAY(specInvertedIndexesInfo);
  REPLY_WITH_LONG_LONG("inverted_indexes_dict_size", dictSize(sctx->spec->keysDict), ARRAY_LEN_VAR(specInvertedIndexesInfo));
  REPLY_WITH_LONG_LONG("inverted_indexes_memory", sctx->spec->stats.invertedSize, ARRAY_LEN_VAR(specInvertedIndexesInfo));
  END_POSTPONED_LEN_ARRAY(specInvertedIndexesInfo);

  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

DEBUG_COMMAND(DumpTagIndex) {
  FieldSpec *fs = NULL;
  const TagIndex *tagIndex = NULL;
  TrieMapIterator *iter = NULL;
  char *tag = NULL;
  tm_len_t len = 0;
  InvertedIndex *iv = NULL;
  size_t resultSize = 0;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_TAG);
  if (!fs) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Could not find given field in index spec");
    goto end;
  }
  tagIndex = TagIndex_Open(fs);

  // Field was not initialized yet
  if (!tagIndex) {
    RedisModule_ReplyWithEmptyArray(sctx->redisCtx);
    goto end;
  }

  iter = TagIndex_IterateValues(tagIndex);
  RedisModule_ReplyWithArray(sctx->redisCtx, REDISMODULE_POSTPONED_ARRAY_LEN);
  while (TrieMapIterator_Next(iter, &tag, &len, (void **)&iv)) {
    RedisModule_ReplyWithArray(sctx->redisCtx, 2);
    RedisModule_ReplyWithStringBuffer(sctx->redisCtx, tag, len);
    if (TagIndex_HasDiskSpec(tagIndex)) {
      RedisModule_ReplyWithLongLong(sctx->redisCtx, (uintptr_t)iv);
      ++resultSize;
      continue;
    }
    IndexDecoderCtx decoderCtx = {.fieldmask_tag = IndexDecoderCtx_FieldMask, .fieldmask = RS_FIELDMASK_ALL};
    IndexReader *reader = NewIndexReader(iv, decoderCtx);
    RSIndexResult *res = NewTokenRecord(NULL, 1);
    res->freq = 1;
    res->fieldMask = RS_FIELDMASK_ALL;
    ReplyReaderResultsIDs(reader, res, sctx->redisCtx);
    ++resultSize;
  }
  RedisModule_ReplySetArrayLength(sctx->redisCtx, resultSize);
  TrieMapIterator_Free(iter);

end:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

DEBUG_COMMAND(DumpSuffix) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3 && argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2]);
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  if (argc == 3) { // suffix trie of global text field
    Trie *suffix = sctx->spec->suffix;
    if (!suffix) {
      RedisModule_ReplyWithError(ctx, "Index does not have suffix trie");
      goto end;
    }

    RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
    long resultSize = 0;

    // iterate trie and reply with terms
    TrieIterator *it = Trie_IterateAll(suffix);
    rune *rstr;
    t_len len;
    float score;

    while (TrieIterator_Next(it, &rstr, &len, NULL, &score, NULL, NULL)) {
      size_t slen;
      char *s = runesToStr(rstr, len, &slen);
      RedisModule_ReplyWithStringBuffer(ctx, s, slen);
      rm_free(s);
      ++resultSize;
    }

    TrieIterator_Free(it);

    RedisModule_ReplySetArrayLength(ctx, resultSize);

  } else { // suffix triemap of tag field
    FieldSpec *fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_TAG);
    if (!fs) {
      RedisModule_ReplyWithError(sctx->redisCtx, "Could not find given field in index spec");
      goto end;
    }
    const TagIndex *idx = TagIndex_Open(fs);

    // Field was not initialized yet
    if (!idx) {
      RedisModule_ReplyWithEmptyArray(sctx->redisCtx);
      goto end;
    }

    TrieMapIterator *it = TagIndex_IterateSuffix(idx);
    if (!it) {
      RedisModule_ReplyWithError(sctx->redisCtx, "tag field does have suffix trie");
      goto end;
    }

    RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
    long resultSize = 0;

    char *str;
    tm_len_t len;
    void *value;
    while (TrieMapIterator_Next(it, &str, &len, &value)) {
      str[len] = '\0';
      RedisModule_ReplyWithStringBuffer(ctx, str, len);
      ++resultSize;
    }

    TrieMapIterator_Free(it);

    RedisModule_ReplySetArrayLength(ctx, resultSize);
  }
end:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

static t_docId getDocIdFromKey(RedisModuleCtx *ctx, const IndexSpec *spec, RedisModuleString *key) {
  // key -> docId now lives in the DocIdMeta key metadata in both modes.
  return IndexSpec_GetDocIdByKeyR(spec, ctx, key);
}

DEBUG_COMMAND(IdToDocId) {
  long long id;
  const RSDocumentMetadata *doc;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  if (RedisModule_StringToLongLong(argv[3], &id) != REDISMODULE_OK) {
    RedisModule_ReplyWithError(sctx->redisCtx, "bad id given");
    goto end;
  }
  doc = DocTable_Borrow(&sctx->spec->docs, id);
  if (!doc || (doc->flags & Document_Deleted)) {
    RedisModule_ReplyWithError(sctx->redisCtx, "document was removed");
  } else {
    RedisModule_ReplyWithStringBuffer(sctx->redisCtx, doc->keyPtr, strlen(doc->keyPtr));
  }
  DMD_Return(doc);
end:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

DEBUG_COMMAND(DocIdToId) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  t_docId docId = getDocIdFromKey(sctx->redisCtx, sctx->spec, argv[3]);
  SearchCtx_Release(sctx);

  return RedisModule_ReplyWithLongLong(ctx, docId);
}

DEBUG_COMMAND(DumpPhoneticHash) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  size_t len;
  const char *term_c = RedisModule_StringPtrLen(argv[2], &len);

  char *primary = NULL;
  char *secondary = NULL;

  PhoneticManager_ExpandPhonetics(term_c, len, &primary, &secondary);

  // A term with no phonetic code (digits, for one) leaves the code NULL.
  RedisModule_ReplyWithArray(ctx, 2);
  if (primary) {
    RedisModule_ReplyWithStringBuffer(ctx, primary, strlen(primary));
  } else {
    RedisModule_ReplyWithNull(ctx);
  }
  if (secondary) {
    RedisModule_ReplyWithStringBuffer(ctx, secondary, strlen(secondary));
  } else {
    RedisModule_ReplyWithNull(ctx);
  }

  rm_free(primary);
  rm_free(secondary);
  return REDISMODULE_OK;
}

static int GCForceInvokeReply(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  // Replying DONE for a cycle that never started would be indistinguishable from one that
  // ran and found nothing to collect.
  const GCForcedRunOutcome *outcome = RedisModule_GetBlockedClientPrivateData(ctx);
  if (outcome && *outcome == GC_FORCED_RUN_NO_FORK) {
    return RedisModule_ReplyWithError(
        ctx, "GC_NO_FORK no child process could be created within TIMEOUT");
  }
  if (outcome && *outcome == GC_DISK_FORCED_RUN_RETRY_REQUIRED) {
    return RedisModule_ReplyWithError(ctx, "GC_DISK_RETRY disk cleanup requires retry");
  }
  if (outcome && *outcome == GC_FORCED_RUN_FAILED) {
    return RedisModule_ReplyWithError(ctx, "GC_FAILED the cycle stopped on an error, see the log");
  }
  if (outcome && *outcome == GC_FORCED_RUN_COMPACT_ALL_INCOMPLETE) {
    return RedisModule_ReplyWithError(
        ctx, "GC_COMPACT_ALL_INCOMPLETE COMPACT_ALL did not complete (index unavailable, background "
             "work paused or compaction cancelled)");
  }
  if (outcome && *outcome == GC_FORCED_RUN_BUSY) {
    return RedisModule_ReplyWithError(ctx, "GC_BUSY another GC run of this index is in progress");
  }
  return RedisModule_ReplyWithSimpleString(ctx, "DONE");
}

static int GCForceInvokeReplyTimeout(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  return RedisModule_ReplyWithError(ctx, "INVOCATION FAILED");
}

// Refuse a forced GC on a disk index while background work is paused: the
// compaction's wait=true memtable flush cannot be scheduled until a resume, so
// the cycle parks — stranding a GC worker that holds the disk-GC run lock, or
// blocking the main thread on the no-GCContext fallback. Mirrors DISK_FLUSH.
// Replies with an error and returns true when the caller must refuse.
static bool rejectForcedGCWhileBgWorkPaused(RedisModuleCtx *ctx, IndexSpec *sp) {
  if (sp->diskSpec && SearchDisk_IsBackgroundWorkPaused(sp->diskSpec)) {
    RedisModule_ReplyWithError(
        ctx, "Cannot run GC while background work is paused; use DISK_RESUME_BG_WORK first");
    return true;
  }
  return false;
}

// Reads GC_FORCEINVOKE's optional arguments after the index name, in any order: a TIMEOUT and
// the COMPACT_ALL flag (default off). Replies with an error and returns false when they are
// invalid.
static bool parseForcedGCArgs(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                              const IndexSpec *sp, long long *timeout, bool *compactAll) {
  // Disk GC cycles (SpeedB compaction) take longer than fork GC, so disk
  // indexes get a higher default timeout.
  *timeout = sp->diskSpec ? 60000 : 30000;
  *compactAll = false;
  bool timeoutSet = false;
  for (int i = 3; i < argc; i++) {
    if (!*compactAll && !strcasecmp(RedisModule_StringPtrLen(argv[i], NULL), "COMPACT_ALL")) {
      *compactAll = true;
    } else if (!timeoutSet) {
      if (RedisModule_StringToLongLong(argv[i], timeout) != REDISMODULE_OK || *timeout < 0) {
        RedisModule_ReplyWithError(ctx, "Invalid TIMEOUT value");
        return false;
      }
      timeoutSet = true;
    } else {
      RedisModule_WrongArity(ctx);
      return false;
    }
  }
  if (*compactAll && !sp->diskSpec) {
    RedisModule_ReplyWithError(ctx, "COMPACT_ALL requires a disk index");
    return false;
  }
  // The compaction runs on the GC thread; without one it would block the main thread.
  if (*compactAll && !sp->gc) {
    RedisModule_ReplyWithError(ctx, "COMPACT_ALL requires the index's GC, which is disabled");
    return false;
  }
  return true;
}

// FT.DEBUG GC_FORCEINVOKE <index> [TIMEOUT] [COMPACT_ALL]
// COMPACT_ALL makes the cycle also flush and fully compact the rest of the index's disk storage,
// so its on-disk state, and the metrics derived from it, settle. Writes still in flight are not
// waited for: with vector fields, run WORKERS DRAIN first.
DEBUG_COMMAND(GCForceInvoke) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3 || argc > 5) {
    return RedisModule_WrongArity(ctx);
  }
  StrongRef ref = Indexes_LoadIndexSpecUnsafe(RedisModule_StringPtrLen(argv[2], NULL));
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (rejectForcedGCWhileBgWorkPaused(ctx, sp)) {
    return REDISMODULE_OK;
  }

  long long timeout;
  bool compactAll;
  if (!parseForcedGCArgs(ctx, argv, argc, sp, &timeout, &compactAll)) {
    return REDISMODULE_OK;
  }

  // Indexes normally own a GCContext (`sp->gc`). Routing the forced invoke
  // through it runs the periodic callback with force=true, which for the disk
  // path performs the compaction *and* accumulates the per-cycle GC stats
  // (bytes_collected, cycles, timing). Calling SearchDisk_RunGC directly here
  // would bypass that accounting and leave FT.INFO/INFO reporting stale stats
  // after a forced GC. The fallback below covers the only case where a disk
  // index has no GCContext (GC globally disabled or a temporary index).
  if (sp->gc) {
    // TIMEOUT bounds the wait for a fork slot as well as the client's patience, less a margin
    // so this reply wins the race against the block timeout. A short TIMEOUT gets half of it,
    // since a fixed margin would leave nothing to wait with. 0 stays 0, meaning no limit.
    long long forkWaitMs = timeout;  // TIMEOUT 0 asks for no limit, and stays that way
    if (timeout > 2 * GC_FORCED_RUN_REPLY_MARGIN_MS) {
      forkWaitMs = timeout - GC_FORCED_RUN_REPLY_MARGIN_MS;
    } else if (timeout > 0) {
      // Halving rounds down, and 0 here would read as no limit -- the opposite of a 1ms budget.
      forkWaitMs = timeout / 2 > 0 ? timeout / 2 : 1;
    }
    GCForcedRun forced = GCForcedRun_New(forkWaitMs, GC_FORCED_RUN_RETRY_INTERVAL_MS);
    forced.compactAll = compactAll;
    RedisModuleBlockedClient *bc = RedisModule_BlockClient(
        ctx, GCForceInvokeReply, GCForceInvokeReplyTimeout, GCForcedRunOutcomeFree, timeout);
    GCContext_ForceInvoke(sp->gc, bc, forced);
    return REDISMODULE_OK;
  } else if (sp->diskSpec) {
    // Fallback described above: with no GCContext there is no DiskGC stats
    // context to accumulate into and FT.INFO/INFO render no GC section, so run
    // the compaction inline and let the stats go nowhere.
    DiskGCRunStats stats = {0};
    const DiskGCRunResult result = SearchDisk_RunGC(sp->diskSpec, &stats);
    if (result == DISK_GC_RUN_RETRY_REQUIRED) {
      return RedisModule_ReplyWithError(ctx, "GC_DISK_RETRY disk cleanup requires retry");
    }
    return RedisModule_ReplyWithSimpleString(ctx, "DONE");
  }
  return RedisModule_ReplyWithError(ctx, "GC is not available for this index");
}

// FT.DEBUG DISK_FLUSH <index>
// Flush the index
DEBUG_COMMAND(DiskFlush) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  StrongRef ref = Indexes_LoadIndexSpecUnsafe(RedisModule_StringPtrLen(argv[2], NULL));
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!sp->diskSpec) {
    return RedisModule_ReplyWithError(ctx, "Index is not a disk index");
  }

  // A blocking flush would deadlock against a paused background worker; refuse
  // it and point the caller at the non-blocking variant.
  if (SearchDisk_IsBackgroundWorkPaused(sp->diskSpec)) {
    return RedisModule_ReplyWithError(
        ctx, "Cannot flush while background work is paused; use DISK_FLUSH_NOWAIT or "
             "DISK_RESUME_BG_WORK first");
  }

  SearchDisk_Flush(sp->diskSpec);
  RedisModule_ReplyWithSimpleString(ctx, "OK");
  return REDISMODULE_OK;
}

// FT.DEBUG DISK_LIVE_QUERY_VIEWS
// Number of per-query disk read views (RedisSearchDiskQueryView handles) currently alive, so
// tests can assert they are released.
DEBUG_COMMAND(DiskLiveQueryViews) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }
  return RedisModule_ReplyWithLongLong(ctx, (long long)SearchDisk_GetLiveQueryViewCount());
}

// FT.DEBUG DISK_FLUSH_NOWAIT <index>
// Seal the index's memtables and schedule a flush without waiting for it.
// Runs regardless of whether background work is enabled or disabled.
DEBUG_COMMAND(DiskFlushNoWait) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  StrongRef ref = Indexes_LoadIndexSpecUnsafe(RedisModule_StringPtrLen(argv[2], NULL));
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!sp->diskSpec) {
    return RedisModule_ReplyWithError(ctx, "Index is not a disk index");
  }

  SearchDisk_FlushNoWait(sp->diskSpec);
  RedisModule_ReplyWithSimpleString(ctx, "OK");
  return REDISMODULE_OK;
}

// FT.DEBUG DISK_PAUSE_BG_WORK <index>
// Pause background flush and compaction on the index's database. Blocks until
// in-flight storage jobs drain. Refuses a pending GC pass, which can itself
// need those workers. Must be balanced by DISK_RESUME_BG_WORK; while paused,
// DISK_FLUSH, GC_FORCEINVOKE and GC_FORCEBGINVOKE are rejected — all deadlock.
DEBUG_COMMAND(DiskPauseBackgroundWork) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  StrongRef ref = Indexes_LoadIndexSpecUnsafe(RedisModule_StringPtrLen(argv[2], NULL));
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!sp->diskSpec) {
    return RedisModule_ReplyWithError(ctx, "Index is not a disk index");
  }

  if (sp->gc && GCContext_RunPending(sp->gc)) {
    return RedisModule_ReplyWithError(ctx, "GC_BUSY another GC run of this index is in progress");
  }
  SearchDisk_PauseBackgroundWork(sp->diskSpec);
  RedisModule_ReplyWithSimpleString(ctx, "OK");
  return REDISMODULE_OK;
}

// FT.DEBUG DISK_RESUME_BG_WORK <index>
// Resume background work paused by DISK_PAUSE_BG_WORK.
DEBUG_COMMAND(DiskResumeBackgroundWork) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  StrongRef ref = Indexes_LoadIndexSpecUnsafe(RedisModule_StringPtrLen(argv[2], NULL));
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!sp->diskSpec) {
    return RedisModule_ReplyWithError(ctx, "Index is not a disk index");
  }

  if (!SearchDisk_IsBackgroundWorkPaused(sp->diskSpec)) {
    return RedisModule_ReplyWithError(ctx, "Background work is not paused");
  }

  SearchDisk_ContinueBackgroundWork(sp->diskSpec);
  RedisModule_ReplyWithSimpleString(ctx, "OK");
  return REDISMODULE_OK;
}

// Resolves argv[2] to a spec that owns a GCContext, replying with the error and returning NULL
// if it names no index or one without a GC (a TEMPORARY index, or any index under NOGC).
static IndexSpec *debugSpecWithGC(RedisModuleCtx *ctx, RedisModuleString **argv) {
  StrongRef ref = Indexes_LoadIndexSpecUnsafe(RedisModule_StringPtrLen(argv[2], NULL));
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    RedisModule_ReplyWithErrorFormat(ctx, "%s: %s",
                                     QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
    return NULL;
  }
  if (!sp->gc) {
    RedisModule_ReplyWithError(ctx, "GC is not available for this index");
    return NULL;
  }
  return sp;
}

DEBUG_COMMAND(GCForceBGInvoke) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  IndexSpec *sp = debugSpecWithGC(ctx, argv);
  if (!sp) {
    return REDISMODULE_OK;
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  if (rejectForcedGCWhileBgWorkPaused(ctx, sp)) {
    return REDISMODULE_OK;
  }
  // Nobody is waiting on this one, so it gets the default budget rather than a TIMEOUT.
  GCForcedRun forced = GCForcedRun_New(GC_FORCED_RUN_DEFAULT_WAIT_MS,
                                       GC_FORCED_RUN_RETRY_INTERVAL_MS);
  switch (GCContext_ForceBGInvoke(sp->gc, forced)) {
    case GC_FORCED_RUN_BUSY:
      return RedisModule_ReplyWithError(ctx, "GC_BUSY another GC run of this index is in progress");
    case GC_FORCED_RUN_FAILED:
      return RedisModule_ReplyWithError(ctx, "GC_FAILED the run could not be queued");
    default:
      return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
}

DEBUG_COMMAND(GCStopFutureRuns) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  IndexSpec *sp = debugSpecWithGC(ctx, argv);
  if (!sp) {
    return REDISMODULE_OK;
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  GCContext_StopFutureRuns(sp->gc);
  RedisModule_Log(ctx, "verbose", "Stopped GC %p periodic run for index %s", sp->gc, IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog));
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

DEBUG_COMMAND(GCContinueFutureRuns) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  IndexSpec *sp = debugSpecWithGC(ctx, argv);
  if (!sp) {
    return REDISMODULE_OK;
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  if (GCContext_IsEnabled(sp->gc)) {
    return RedisModule_ReplyWithError(ctx, "GC is already running periodically");
  }
  GCContext_StartNow(sp->gc);
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

// FT.DEBUG GC_TIMER_INFO <index>
// The index's live GC timer as [type, run_interval|retry, interval_ms, <armed interval>,
// remaining_ms, <time to the run>], or [type, none] when no timer is live, so tests can check
// a restart without sleeping through the jitter.
DEBUG_COMMAND(GCTimerInfo) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  IndexSpec *sp = debugSpecWithGC(ctx, argv);
  if (!sp) {
    return REDISMODULE_OK;
  }
  GCTimerPlan plan;
  long long remainingMs = 0;
  if (!GCContext_GetTimerInfo(sp->gc, &plan, &remainingMs)) {
    RedisModule_ReplyWithArray(ctx, 2);
    RedisModule_ReplyWithSimpleString(ctx, "type");
    return RedisModule_ReplyWithSimpleString(ctx, "none");
  }
  RedisModule_ReplyWithArray(ctx, 6);
  RedisModule_ReplyWithSimpleString(ctx, "type");
  RedisModule_ReplyWithSimpleString(ctx, plan.kind == GC_TIMER_RETRY ? "retry" : "run_interval");
  RedisModule_ReplyWithSimpleString(ctx, "interval_ms");
  RedisModule_ReplyWithLongLong(ctx, plan.intervalMs);
  RedisModule_ReplyWithSimpleString(ctx, "remaining_ms");
  return RedisModule_ReplyWithLongLong(ctx, remainingMs);
}

// Block the client until the GC pool is idle: no job queued and none running on any GC thread.
// Callers stop the schedules they wait on first, or the pool may never go idle.
DEBUG_COMMAND(GCWaitForAllJobs) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  RedisModuleBlockedClient *bc = OpBlockClient_Block(ctx, GCForceInvokeReply);
  GCContext_WaitForAllOperations(bc);
  return REDISMODULE_OK;
}

// GC_THREADS_ALIVE: how many GC pool threads are running.
DEBUG_COMMAND(GCThreadsAlive) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  return RedisModule_ReplyWithLongLong(ctx, (long long)GC_ThreadPoolThreadsAlive());
}

// GC_CLEAN_NUMERIC INDEX_NAME NUMERIC_FIELD_NAME
DEBUG_COMMAND(GCCleanNumeric) {
  FieldSpec *fs;
  NumericRangeTree *rt;
  TrimEmptyLeavesResult rv;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }

  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX_WRITE(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_NUMERIC | INDEXFLD_T_GEO);
  if (!fs) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Could not find given field in index spec");
    goto end;
  }
  rt = openNumericOrGeoIndex(sctx->spec, fs, DONT_CREATE_INDEX);
  if (!rt) {
    goto end;
  }

  rv = NumericRangeTree_TrimEmptyLeaves(rt);
  IndexStats_BlockCountAdd(&sctx->spec->stats, rv.block_count_delta);

end:
  SearchCtx_Release(sctx);
  RedisModule_ReplyWithSimpleString(ctx, "OK");
  return REDISMODULE_OK;
}

DEBUG_COMMAND(ttl) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  IndexLoadOptions lopts = {.nameC = RedisModule_StringPtrLen(argv[2], NULL),
                            .flags = INDEXSPEC_LOAD_NOTIMERUPDATE};

  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&lopts);
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!(sp->flags & Index_Temporary)) {
    return RedisModule_ReplyWithError(ctx, "Index is not temporary");
  }

  if (RedisModule_GetTimerInfo(RSDummyContext, sp->timerId, NULL, NULL) != REDISMODULE_OK) {
    // timer was called but free operation is async so its gone be free each moment.
    // lets return 0 timeout.
    return RedisModule_ReplyWithLongLong(ctx, 0);
  }

  // in seconds
  return RedisModule_ReplyWithLongLong(ctx, (long long)(IndexSpec_TimeoutRemainingMs(sp) / 1000));
}

DEBUG_COMMAND(ttlPause) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  IndexLoadOptions lopts = {.nameC = RedisModule_StringPtrLen(argv[2], NULL),
                            .flags = INDEXSPEC_LOAD_NOTIMERUPDATE};

  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&lopts);
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!(sp->flags & Index_Temporary)) {
    return RedisModule_ReplyWithError(ctx, "Index is not temporary");
  }

  if (!sp->isTimerSet) {
    return RedisModule_ReplyWithError(ctx, "Index does not have a timer");
  }

  WeakRef timer_ref;
  // The timed-out callback is called from the main thread and removes the index from the global
  // dictionary, so at this point we know that the timer exists.
  int rc = RedisModule_StopTimer(RSDummyContext, sp->timerId, (void**)&timer_ref);
  RS_ASSERT(rc == REDISMODULE_OK);
  WeakRef_Release(timer_ref);
  sp->timerId = 0;
  sp->isTimerSet = false;

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

DEBUG_COMMAND(ttlExpire) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  IndexLoadOptions lopts = {.nameC = RedisModule_StringPtrLen(argv[2], NULL),
                            .flags = INDEXSPEC_LOAD_NOTIMERUPDATE};

  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&lopts);
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!(sp->flags & Index_Temporary)) {
    return RedisModule_ReplyWithError(ctx, "Index is not temporary");
  }

  long long timeout = sp->timeout;
  sp->timeout = 1; // Expire in 1ms
  lopts.flags &= ~INDEXSPEC_LOAD_NOTIMERUPDATE; // Re-enable timer updates
  // We validated that the index exists and is temporary, so we know that
  // calling this function will set or reset a timer.
  Indexes_LoadIndexSpecUnsafeEx(&lopts);
  sp->timeout = timeout; // Restore the original timeout

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

typedef struct {
  int docs;
  int notDocs;
  int fields;
  int notFields;
} MonitorExpirationOptions;

DEBUG_COMMAND(setMonitorExpiration) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }

  IndexLoadOptions lopts = {.nameC = RedisModule_StringPtrLen(argv[2], NULL),
                            .flags = INDEXSPEC_LOAD_NOTIMERUPDATE};

  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&lopts);
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  MonitorExpirationOptions options = {0};
  ACArgSpec argspecs[] = {
      {.name = "not-documents", .type = AC_ARGTYPE_BOOLFLAG, .target = &options.notDocs},
      {.name = "documents", .type = AC_ARGTYPE_BOOLFLAG, .target = &options.docs},
      {.name = "fields", .type = AC_ARGTYPE_BOOLFLAG, .target = &options.fields},
      {.name = "not-fields", .type = AC_ARGTYPE_BOOLFLAG, .target = &options.notFields},
      {NULL}};
  RedisModuleKey *keyp = NULL;
  ArgsCursor ac = {0};
  ACArgSpec *errSpec = NULL;
  ArgsCursor_InitRString(&ac, argv + 3, argc - 3);
  int rv = AC_ParseArgSpec(&ac, argspecs, &errSpec);
  if (rv != AC_OK) {
    return RedisModule_ReplyWithError(ctx, "Could not parse argument (argspec fixme)");
  }
  if (options.docs && options.notDocs) {
    return RedisModule_ReplyWithError(ctx, "Can't set both documents and not-documents");
  }
  if (options.fields && options.notFields) {
    return RedisModule_ReplyWithError(ctx, "Can't set both fields and not-fields");
  }

  // Note: enabling these per-spec flags only takes effect when
  // RSGlobalConfig.monitorExpiration is also true. The keyspace-notification
  // fast path (Indexes_UpdateMatchingDocExpiration) early-returns on the
  // global flag, so a spec-level override to "on" is a no-op while the
  // global config is "off".
  if (options.docs || options.notDocs) {
    sp->monitorDocumentExpiration = options.docs && !options.notDocs;
  }
  if (options.fields || options.notFields) {
    sp->monitorFieldExpiration = options.fields && !options.notFields && RedisModule_HashFieldMinExpire != NULL;
  }
  RedisModule_ReplyWithSimpleString(ctx, "OK");
  return REDISMODULE_OK;
}

DEBUG_COMMAND(GitSha) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
#ifdef GIT_SHA
  RedisModule_ReplyWithStringBuffer(ctx, GIT_SHA, strlen(GIT_SHA));
#else
  RedisModule_ReplyWithError(ctx, "GIT SHA was not defined on compilation");
#endif
  return REDISMODULE_OK;
}

typedef struct {
  // Whether to enumerate the number of docids per entry
  int countValueEntries;

  // Whether to enumerate the *actual* document IDs in the entry
  int dumpIdEntries;

  // offset and limit for the tag entry
  unsigned offset, limit;

  // only inspect this value
  const char *prefix;
} DumpOptions;

static void seekTagIterator(TrieMapIterator *it, size_t offset) {
  char *tag;
  tm_len_t len;
  InvertedIndex *iv;

  for (size_t n = 0; n < offset; n++) {
    if (!TrieMapIterator_Next(it, &tag, &len, (void **)&iv)) {
      break;
    }
  }
}

// How many dimensions INFO_SPARSEIDX lists when TOP is not given.
#define SPARSE_DEBUG_DEFAULT_TOP 10

/**
 * FT.DEBUG INFO_SPARSEIDX <index> <field> [TOP <n>]
 * The field's size and its `n` longest dimensions, longest first.
 */
DEBUG_COMMAND(InfoSparseVectorIndex) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4 && argc != 6) {
    return RedisModule_WrongArity(ctx);
  }
  long long top = SPARSE_DEBUG_DEFAULT_TOP;
  if (argc == 6) {
    const char *opt = RedisModule_StringPtrLen(argv[4], NULL);
    if (strcasecmp(opt, "TOP") || RedisModule_StringToLongLong(argv[5], &top) != REDISMODULE_OK ||
        top < 0) {
      return RedisModule_ReplyWithError(ctx, "Expected TOP <non-negative integer>");
    }
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  FieldSpec *fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_SPARSE_VECTOR);
  if (!fs) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Could not find given field in index spec");
  } else {
    SparseVectorIndex_DebugInfo(sctx->redisCtx, FieldSpec_OpenSparseVectorIndex(fs, false),
                                (size_t)top);
  }
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

/**
 * FT.DEBUG DUMP_SPARSEIDX <index> <field> <dim_id>
 * The posting list of one dimension, as a flat [doc_id, weight, ...] array.
 */
DEBUG_COMMAND(DumpSparseVectorIndex) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 5) {
    return RedisModule_WrongArity(ctx);
  }
  long long dimId;
  if (RedisModule_StringToLongLong(argv[4], &dimId) != REDISMODULE_OK || dimId < 0 ||
      dimId > UINT32_MAX) {
    return RedisModule_ReplyWithError(ctx, "Invalid dimension ID");
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  FieldSpec *fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_SPARSE_VECTOR);
  if (!fs) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Could not find given field in index spec");
  } else {
    SparseVectorIndex_DebugDumpDimension(sctx->redisCtx, FieldSpec_OpenSparseVectorIndex(fs, false),
                                         (uint32_t)dimId);
  }
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

/**
 * INFO_TAGIDX <index> <field> [OPTIONS...]
 */
DEBUG_COMMAND(InfoTagIndex) {
  DumpOptions options = {0};
  ACArgSpec argspecs[] = {
      {.name = "count_value_entries",
       .type = AC_ARGTYPE_BOOLFLAG,
       .target = &options.countValueEntries},
      {.name = "dump_id_entries", .type = AC_ARGTYPE_BOOLFLAG, .target = &options.dumpIdEntries},
      {.name = "prefix", .type = AC_ARGTYPE_STRING, .target = &options.prefix},
      {.name = "offset", .type = AC_ARGTYPE_UINT, .target = &options.offset},
      {.name = "limit", .type = AC_ARGTYPE_UINT, .target = &options.limit},
      {NULL}};
  ArgsCursor ac = {0};
  ACArgSpec *errSpec = NULL;
  int rv;
  FieldSpec *fs;
  const TagIndex *idx;
  size_t nelem = 0;
  int shouldDescend;
  size_t limit;
  TrieMapIterator *iter;
  char *tag;
  tm_len_t len;
  InvertedIndex *iv;
  size_t nvalues = 0;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2]);
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }
  ArgsCursor_InitRString(&ac, argv + 4, argc - 4);
  rv = AC_ParseArgSpec(&ac, argspecs, &errSpec);
  if (rv != AC_OK) {
    RedisModule_ReplyWithError(ctx, "Could not parse argument (argspec fixme)");
    goto end;
  }

  fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_TAG);
  if (!fs) {
    RedisModule_ReplyWithError(sctx->redisCtx, "Could not find given field in index spec");
    goto end;
  }

  idx = TagIndex_Open(fs);

  // Field was not initialized yet
  if (!idx) {
    RedisModule_ReplyWithEmptyArray(sctx->redisCtx);
    goto end;
  }

  if (TagIndex_HasDiskSpec(idx) && options.dumpIdEntries) {
    RedisModule_ReplyWithError(ctx, "dump_id_entries not supported for disk-mode indexes");
    goto end;
  }

  RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
  RedisModule_ReplyWithLiteral(ctx, "num_values");
  RedisModule_ReplyWithLongLong(ctx, TagIndex_NUniqueValues(idx));
  nelem += 2;

  if (options.dumpIdEntries) {
    options.countValueEntries = 1;
  }
  shouldDescend = options.countValueEntries || options.dumpIdEntries;
  if (!shouldDescend) {
    goto reply_done;
  }

  limit = options.limit ? options.limit : 0;
  iter = TagIndex_IterateValues(idx);

  nelem += 2;
  RedisModule_ReplyWithLiteral(ctx, "values");
  RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);

  seekTagIterator(iter, options.offset);
  while (nvalues++ < limit && TrieMapIterator_Next(iter, &tag, &len, (void **)&iv)) {
    size_t nsubelem = 8;
    if (!options.dumpIdEntries) {
      nsubelem -= 2;
    }
    RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);

    RedisModule_ReplyWithLiteral(ctx, "value");
    RedisModule_ReplyWithStringBuffer(ctx, tag, len);

    RedisModule_ReplyWithLiteral(ctx, "num_entries");
    if (TagIndex_HasDiskSpec(idx)) {
      RedisModule_ReplyWithLongLong(ctx, (uintptr_t)iv);
      nsubelem -= 2;
    } else {
      RedisModule_ReplyWithLongLong(ctx, InvertedIndex_NumDocs(iv));
      RedisModule_ReplyWithLiteral(ctx, "num_blocks");
      RedisModule_ReplyWithLongLong(ctx, InvertedIndex_NumBlocks(iv));
    }

    if (options.dumpIdEntries) {
      RedisModule_ReplyWithLiteral(ctx, "entries");
      IndexDecoderCtx decoderCtx = {.fieldmask_tag = IndexDecoderCtx_FieldMask, .fieldmask = RS_FIELDMASK_ALL};
      IndexReader *reader = NewIndexReader(iv, decoderCtx);
      RSIndexResult *res = NewTokenRecord(NULL, 1);
      res->freq = 1;
      res->fieldMask = RS_FIELDMASK_ALL;
      ReplyReaderResultsIDs(reader, res, sctx->redisCtx);
    }

    RedisModule_ReplySetArrayLength(ctx, nsubelem);
  }
  TrieMapIterator_Free(iter);
  RedisModule_ReplySetArrayLength(ctx, nvalues - 1);

reply_done:
  RedisModule_ReplySetArrayLength(ctx, nelem);

end:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

static void replyDocFlags(const char *name, const RSDocumentMetadata *dmd, RedisModule_Reply *reply) {
  char buf[1024] = {0};
  snprintf(buf, sizeof(buf), "(0x%x):", dmd->flags);
  if (dmd->flags & Document_Deleted) {
    strcat(buf, "Deleted,");
  }
  if (dmd->flags & Document_HasPayload) {
    strcat(buf, "HasPayload,");
  }
  if (dmd->flags & Document_HasSortVector) {
    strcat(buf, "HasSortVector,");
  }
  if (dmd->flags & Document_HasOffsetVector) {
    strcat(buf, "HasOffsetVector,");
  }
  RedisModule_Reply_CString(reply, name);
  RedisModule_Reply_CString(reply, buf);
}

static void replySortVector(const char *name, const RSDocumentMetadata *dmd,
                            RedisSearchCtx *sctx, bool obfuscate, RedisModule_Reply *reply) {
  const RSSortingVector *sv = &dmd->sortVector;
  RedisModule_ReplyKV_Array(reply, name);
  for (size_t ii = 0; ii < RSSortingVector_Length(sv); ++ii) {
    if (!RSSortingVector_Get(sv, ii)) {
      continue;
    }
    RedisModule_Reply_Array(reply);
      RedisModule_ReplyKV_LongLong(reply, "index", ii);

      RedisModule_Reply_CString(reply, "field");
      const FieldSpec *fs = IndexSpec_GetFieldBySortingIndex(sctx->spec, ii);

      if (!fs) {
        RedisModule_Reply_CString(reply, "!!! AS ???");
      } else if (!fs->fieldPath) {
        char *name = FieldSpec_FormatName(fs, obfuscate);
        RedisModule_Reply_CString(reply, name);
        rm_free(name);
      } else {
        char *path = FieldSpec_FormatPath(fs, obfuscate);
        char *name = FieldSpec_FormatName(fs, obfuscate);
        RedisModule_Reply_Stringf(reply, "%s AS %s", path, name);
        rm_free(path);
        rm_free(name);
      }

      RedisModule_Reply_CString(reply, "value");
      RedisModule_Reply_RSValue(reply, RSSortingVector_Get(sv, ii), 0);
    RedisModule_Reply_ArrayEnd(reply);
  }
  RedisModule_Reply_ArrayEnd(reply);
}

/**
 * FT.DEBUG DOC_INFO <index> <doc> [OBFUSCATE/REVEAL]
 */
DEBUG_COMMAND(DocInfo) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 5) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2]);
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  const RSDocumentMetadata *dmd = NULL;
  if (SearchDisk_IsEnabled()) {
    uint64_t docId;
    if (DocIdMeta_Get(ctx, argv[3], sctx->spec->specId, &docId) == REDISMODULE_OK) {
      RSDocumentMetadata *dmd_disk = rm_calloc(1, sizeof(RSDocumentMetadata));
      dmd_disk->sortVector = RSSortingVector_Empty();
      dmd_disk->ref_count = 1;
      if (SearchDisk_GetDocumentMetadata(sctx->spec->diskSpec, sctx, docId, dmd_disk, NULL, NULL)) {
        dmd = dmd_disk;
      } else {
        DMD_Return(dmd_disk);
      }
    }
  } else {
    dmd = IndexSpec_BorrowDocByKeyR(sctx->spec, ctx, argv[3]);
  }
  if (!dmd) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, "Document not found in index");
  }

  const char *obfuscateOrReveal = RedisModule_StringPtrLen(argv[4], NULL);
  const bool reveal = !strcasecmp(obfuscateOrReveal, "REVEAL");
  const bool obfuscate = !strcasecmp(obfuscateOrReveal, "OBFUSCATE");
  if (!reveal && !obfuscate) {
    DMD_Return(dmd);
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, "Invalid argument. Expected REVEAL or OBFUSCATE as the last argument");
  }
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;

  RedisModule_Reply_Map(reply);
    RedisModule_ReplyKV_LongLong(reply, "internal_id", dmd->id);
    replyDocFlags("flags", dmd, reply);
    RedisModule_ReplyKV_Double(reply, "score", dmd->score);
    RedisModule_ReplyKV_LongLong(reply, "num_tokens", dmd->docLen);
    RedisModule_ReplyKV_LongLong(reply, "max_freq", dmd->maxTermFreq);
    RedisModule_ReplyKV_LongLong(reply, "refcount", dmd->ref_count - 1); // TODO: should include the refcount of the command call?
    if (RSSortingVector_Length(&dmd->sortVector)) {
      replySortVector("sortables", dmd, sctx, obfuscate, reply);
    }
  RedisModule_Reply_MapEnd(reply);

  RedisModule_EndReply(reply);
  DMD_Return(dmd);
  SearchCtx_Release(sctx);

  return REDISMODULE_OK;
}

static void VecSim_Reply_Info_Iterator(RedisModuleCtx *ctx, VecSimDebugInfoIterator *infoIter) {
  RedisModule_ReplyWithArray(ctx, VecSimDebugInfoIterator_NumberOfFields(infoIter)*2);
  while(VecSimDebugInfoIterator_HasNextField(infoIter)) {
    VecSim_InfoField* infoField = VecSimDebugInfoIterator_NextField(infoIter);
    RedisModule_ReplyWithCString(ctx, infoField->fieldName);
    switch (infoField->fieldType) {
    case INFOFIELD_STRING:
      RedisModule_ReplyWithCString(ctx, infoField->fieldValue.stringValue);
      break;
    case INFOFIELD_FLOAT64:
      RedisModule_ReplyWithDouble(ctx, infoField->fieldValue.floatingPointValue);
      break;
    case INFOFIELD_INT64:
      RedisModule_ReplyWithLongLong(ctx, infoField->fieldValue.integerValue);
      break;
    case INFOFIELD_UINT64:
      RedisModule_ReplyWithLongLong(ctx, infoField->fieldValue.uintegerValue);
      break;
    case INFOFIELD_ITERATOR:
      VecSim_Reply_Info_Iterator(ctx, infoField->fieldValue.iteratorValue);
      break;
    }
  }
}

/**
 * FT.DEBUG VECSIM_INFO <index> <field>
 */
DEBUG_COMMAND(VecsimInfo) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  // Write-locked: opening the vector index may create it, and a THREAD GC cycle reads it.
  GET_SEARCH_CTX_WRITE(argv[2]);
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  FieldSpec *fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_VECTOR);
  if (!fs) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, "Vector index not found");
  }
  // This call can't fail, since we already checked that the key exists
  // (or should exist, and this call will create it).
  VecSimIndex *vecsimIndex = openVectorIndex(ctx, fs, CREATE_INDEX);
  if(!vecsimIndex) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, "Can't open vector index");
  }

  VecSimDebugInfoIterator *infoIter = VecSimIndex_DebugInfoIterator(vecsimIndex);
  // Recursively reply with the info iterator
  VecSim_Reply_Info_Iterator(ctx, infoIter);

  // Cleanup
  VecSimDebugInfoIterator_Free(infoIter); // Free the iterator (and all its nested children)
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

/**
 * FT.DEBUG VECSIM_RELABEL_SUPPORTED <index> <field>
 */
DEBUG_COMMAND(VecsimRelabelSupported) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  // Write-locked: opening the vector index may create it, and a THREAD GC cycle reads it.
  GET_SEARCH_CTX_WRITE(argv[2]);
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  FieldSpec *fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_VECTOR);
  if (!fs) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, "Vector index not found");
  }
  VecSimIndex *vecsimIndex = openVectorIndex(ctx, fs, CREATE_INDEX);
  if (!vecsimIndex) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, "Can't open vector index");
  }

  // A supported implementation rejects an identity move as SameLabel without touching the index.
  // The interface default returns Unsupported, which is how builds lacking the backend operation
  // advertise that the caller must fall back to delete and insert.
  VecSimRelabelCode code = VecSimIndex_RelabelVector(vecsimIndex, INVALID_LABEL, INVALID_LABEL);
  SearchCtx_Release(sctx);
  return RedisModule_ReplyWithLongLong(ctx, code != VecSimRelabel_Unsupported);
}

/**
 * FT.DEBUG DEL_CURSORS
 * Deletes the local cursors of the shard.
*/
DEBUG_COMMAND(DeleteCursors) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  RedisModule_Log(ctx, "warning", "Deleting local cursors!");
  CursorList_Empty(&g_CursorsList);
  RedisModule_Log(ctx, "warning", "Done deleting local cursors.");
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

DEBUG_COMMAND(DeleteCoordCursors) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  RedisModule_Log(ctx, "warning", "Deleting local coord cursors!");
  CursorList_Empty(&g_CursorsListCoord);
  RedisModule_Log(ctx, "warning", "Done deleting local coord cursors.");
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

void replyDumpHNSW(RedisModuleCtx *ctx, VecSimIndex *index, t_docId doc_id) {
  int **neighbours_data = NULL;
  VecSimDebugCommandCode res = VecSimDebug_GetElementNeighborsInHNSWGraph(index, doc_id, &neighbours_data);
  RedisModule_Reply reply = RedisModule_NewReply(ctx);
  if (res == VecSimDebugCommandCode_LabelNotExists){
    RedisModule_Reply_Stringf(&reply, "Doc id %d doesn't contain the given field", doc_id);
    RedisModule_EndReply(&reply);
    return;
  }
  START_POSTPONED_LEN_ARRAY(response);
  REPLY_WITH_LONG_LONG("Doc id", (long long)doc_id, ARRAY_LEN_VAR(response));

  size_t level = 0;
  while (neighbours_data[level]) {
    RedisModule_ReplyWithArray(ctx, neighbours_data[level][0] + 1);
    RedisModule_Reply_Stringf(&reply, "Neighbors in level %d", level);
    for (size_t i = 0; i < neighbours_data[level][0]; i++) {
      RedisModule_ReplyWithLongLong(ctx, neighbours_data[level][i + 1]);
    }
    level++; ARRAY_LEN_VAR(response)++;
  }
  END_POSTPONED_LEN_ARRAY(response);
  VecSimDebug_ReleaseElementNeighborsInHNSWGraph(neighbours_data);
  RedisModule_EndReply(&reply);
}

DEBUG_COMMAND(dumpHNSWData) {
  FieldSpec *fs;
  VecSimIndex *vecsimIndex;
  VecSimIndexBasicInfo info;
  size_t len_num_docs = 0;

  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 4 || argc > 5) { // it should be 4 or 5 (allowing specifying a certain doc)
    return RedisModule_WrongArity(ctx);
  }
  if (SearchDisk_IsEnabled()) {
    return RedisModule_ReplyWithError(ctx, "Command not supported in disk mode");
  }
  // Write-locked: opening the vector index may create it, and a THREAD GC cycle reads it.
  GET_SEARCH_CTX_WRITE(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  fs = getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_VECTOR);
  if (!fs) {
    RedisModule_ReplyWithError(ctx, "Vector index not found");
    goto cleanup;
  }
  // This call can't fail, since we already checked that the key exists
  // (or should exist, and this call will create it).
  vecsimIndex = openVectorIndex(ctx, fs, CREATE_INDEX);

  if(!vecsimIndex) {
    RedisModule_ReplyWithError(ctx, "Can't open vector index");
    goto cleanup;
  }


  info = VecSimIndex_BasicInfo(vecsimIndex);
  if (info.algo != VecSimAlgo_HNSWLIB) {
    RedisModule_ReplyWithError(ctx, "Vector index is not an HNSW index");
    goto cleanup;
  }
  if (info.isMulti) {
    RedisModule_ReplyWithError(ctx, "Command not supported for HNSW multi-value index");
    goto cleanup;
  }

  if (argc == 5) {  // we want the neighbors of a specific vector only
    t_docId doc_id = getDocIdFromKey(ctx, sctx->spec, argv[4]);
    if (doc_id == 0) {
      RedisModule_ReplyWithError(ctx, "The given key does not exist in index");
      goto cleanup;
    }
    replyDumpHNSW(ctx, vecsimIndex, doc_id);
    goto cleanup;
  }
  // Otherwise, dump neighbors for every document in the index.
  RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
  DOCTABLE_FOREACH((&sctx->spec->docs), {replyDumpHNSW(ctx, vecsimIndex, dmd->id); len_num_docs++;})
  RedisModule_ReplySetArrayLength(ctx, len_num_docs);

  cleanup:
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

/**
 * FT.DEBUG WORKERS [PAUSE / RESUME / DRAIN / STATS / N_THREADS]
 *
 * @warning Calling FT.DEBUG WORKERS DRAIN will block the main thread until all workers are idle, this could lead to a deadlock,
 *          if there are pending jobs that require to acquire the GIL (like when LOAD is called from a worker thread)
 */
DEBUG_COMMAND(WorkerThreadsSwitch) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  const char* op = RedisModule_StringPtrLen(argv[2], NULL);
  bool pause = !strcasecmp(op, "pause");
  bool pauseNoWait = false;
#ifdef ENABLE_ASSERT
  // A test may need to stop dispatch before releasing a worker held at a sync point.
  pauseNoWait = !strcasecmp(op, "pause_nowait");
#endif
  if (pause || pauseNoWait) {
    if (workersThreadPool_pause(pause) != REDISMODULE_OK) {
      return RedisModule_ReplyWithError(ctx, "Operation failed: workers thread pool doesn't exists"
                                      " or is not running");
    }
  } else if (!strcasecmp(op, "resume")) {
    if (workersThreadPool_resume() != REDISMODULE_OK) {
      return RedisModule_ReplyWithError(ctx, "Operation failed: workers thread pool doesn't exists"
                                        " or is already running");
    }
  } else if (!strcasecmp(op, "drain")) {
    if (workerThreadPool_isPaused()) {
      return RedisModule_ReplyWithError(ctx, "Operation failed: workers thread pool is not running");
    }
    // Log that we're waiting for the workers to finish.
    RedisModule_Log(RSDummyContext, "notice", "Debug workers drain");

    workersThreadPool_Drain(RSDummyContext, 0);
    // After we drained the thread pool and there are no more jobs in the queue, we wait until all
    // threads are idle, so we can be sure that all jobs were executed.
    workersThreadPool_wait();
  } else if (!strcasecmp(op, "stats")) {
    thpool_stats stats = workersThreadPool_getStats();
    START_POSTPONED_LEN_ARRAY(num_stats_fields);
    REPLY_WITH_LONG_LONG("totalJobsDone", stats.total_jobs_done, ARRAY_LEN_VAR(num_stats_fields));
    REPLY_WITH_LONG_LONG("totalPendingJobs", stats.total_pending_jobs, ARRAY_LEN_VAR(num_stats_fields));
    REPLY_WITH_LONG_LONG("highPriorityPendingJobs", stats.high_priority_pending_jobs, ARRAY_LEN_VAR(num_stats_fields));
    REPLY_WITH_LONG_LONG("lowPriorityPendingJobs", stats.low_priority_pending_jobs, ARRAY_LEN_VAR(num_stats_fields));
    REPLY_WITH_LONG_LONG("numThreadsAlive", stats.num_threads_alive, ARRAY_LEN_VAR(num_stats_fields));
    REPLY_WITH_LONG_LONG("numJobsInProgress", stats.num_jobs_in_progress, ARRAY_LEN_VAR(num_stats_fields));
    END_POSTPONED_LEN_ARRAY(num_stats_fields);
    return REDISMODULE_OK;
  }  else if (!strcasecmp(op, "n_threads")) {
    return RedisModule_ReplyWithLongLong(ctx, workersThreadPool_NumThreads());
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'WORKERS' subcommand");
  }
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG COORD_THREADS [PAUSE / RESUME / STATS]
 *
 */
DEBUG_COMMAND(CoordThreadsSwitch) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  const char* op = RedisModule_StringPtrLen(argv[2], NULL);
  if (!strcasecmp(op, "pause")) {
    if (ConcurrentSearch_pause() != REDISMODULE_OK) {
      return RedisModule_ReplyWithError(ctx, "Operation failed: coordinator thread pool doesn't exists"
                                      " or is not running");
    }
  } else if (!strcasecmp(op, "resume")) {
    if (ConcurrentSearch_resume() != REDISMODULE_OK) {
      return RedisModule_ReplyWithError(ctx, "Operation failed: coordinator thread pool doesn't exists"
                                        " or is already running");
    }
  } else if (!strcasecmp(op, "is_paused")) {
    return RedisModule_ReplyWithLongLong(ctx, ConcurrentSearch_isPaused());
  } else if (!strcasecmp(op, "stats")) {
    thpool_stats stats = ConcurrentSearch_getStats();
    START_POSTPONED_LEN_ARRAY(num_stats_fields);
    REPLY_WITH_LONG_LONG("totalJobsDone", stats.total_jobs_done, ARRAY_LEN_VAR(num_stats_fields));
    REPLY_WITH_LONG_LONG("totalPendingJobs", stats.total_pending_jobs, ARRAY_LEN_VAR(num_stats_fields));
    END_POSTPONED_LEN_ARRAY(num_stats_fields);
    return REDISMODULE_OK;
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'COORD_THREADS' subcommand");
  }
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

DEBUG_COMMAND(DistSearchCommand_DebugWrapper) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  // at least one debug_param should be provided
  // (1)_FT.DEBUG (2)FT.SEARCH (3)<index> (4)<query> [query_options] (5)[debug_params] (6)DEBUG_PARAMS_COUNT (7)<debug_params_count>
  if (argc < 7) {
    return RedisModule_WrongArity(ctx);
  }

  if (GetNumShards_UnSafe() == 1) {
    // skip _FT.DEBUG
    return DEBUG_RSSearchCommand(ctx, ++argv, --argc);
  }

  return DistSearchCommandImp(ctx, ++argv, --argc, true);
}

DEBUG_COMMAND(DistAggregateCommand_DebugWrapper) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  // at least one debug_param should be provided
  // (1)_FT.DEBUG (2)FT.AGGREGATE (3)<index> (4)<query> [query_options] (5)[debug_params] (6)DEBUG_PARAMS_COUNT (7)<debug_params_count>
  if (argc < 7) {
    return RedisModule_WrongArity(ctx);
  }

  if (GetNumShards_UnSafe() == 1) {
    // skip _FT.DEBUG
    return DEBUG_RSAggregateCommand(ctx, ++argv, --argc);
  }

  return DistAggregateCommandImp(ctx, ++argv, --argc, true);
}

DEBUG_COMMAND(RSSearchCommandShard) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  return DEBUG_RSSearchCommand(ctx, ++argv, --argc);
}

DEBUG_COMMAND(RSAggregateCommandShard) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  return DEBUG_RSAggregateCommand(ctx, ++argv, --argc);
}

DEBUG_COMMAND(RSProfileCommandShard) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  return RSProfileCommandImp(ctx, ++argv, --argc, true);
}

DEBUG_COMMAND(ProfileCommandCommand_DebugWrapper) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }

  // at least one debug_param should be provided
  // (1)_FT.DEBUG (2) FT.PROFILE (3) <index> (4) SEARCH | AGGREGATE [LIMITED] (6) QUERY <query> [query_options] (5) debug_params (6)DEBUG_PARAMS_COUNT (7) <debug_params_count>
  if (argc < 7) {
    return RedisModule_WrongArity(ctx);
  }

  return ProfileCommandHandlerImp(ctx, ++argv, --argc, true);
}

DEBUG_COMMAND(RSShardedHybridCommand_Debug) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 9) {
    return RedisModule_WrongArity(ctx);
  }
  // Skip _FT.DEBUG prefix — argv now starts at FT.HYBRID / _FT.HYBRID
  return DEBUG_hybridCommandHandler(ctx, ++argv, --argc, true);
}

DEBUG_COMMAND(HybridCommand_DebugWrapper) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 9) {
    // Minimum: _FT.DEBUG FT.HYBRID idx SEARCH query VSIM field vector DEBUG_PARAMS_COUNT count
    return RedisModule_WrongArity(ctx);
  }

  if (GetNumShards_UnSafe() == 1) {
    return DEBUG_hybridCommandHandler(ctx, ++argv, --argc, false);
  }

  return DistHybridCommandInternal(ctx, ++argv, --argc, true, false /* isProfile */);
}

// The debug scanner limit/pause knobs (SET_MAX_SCANNED_DOCS, SET_PAUSE_ON_SCANNED_DOCS,
// SET_PAUSE_BEFORE_SCAN, SET_PAUSE_ON_OOM, SET_PAUSE_BEFORE_OOM_RETRY) and the
// GET_DEBUG_SCANNER_STATUS readout are implemented entirely by DebugIndexes_ScanProc on the
// synchronous RAM scan path — it is what enforces the doc limits, flips the pause flag, and
// advances DebugIndexesScanner.status. In disk mode the scan is dispatched to
// Indexes_AsyncScanAndReindexTask, which never invokes that proc; the DebugIndexesScanner would
// be allocated but never driven, so these controls would silently never take effect and any
// client polling GET_DEBUG_SCANNER_STATUS for PAUSED would hang. Reject them up front instead
// (mirrors TERMINATE_BG_POOL), until/unless the hooks are implemented in the async driver.
static bool rejectDiskDebugScannerControl(RedisModuleCtx *ctx, const char *cmd) {
  if (SearchDisk_IsEnabled()) {
    RedisModule_ReplyWithErrorFormat(ctx, "%s is not supported when disk is enabled", cmd);
    return true;
  }
  return false;
}

/**
 * FT.DEBUG BG_SCAN_CONTROLLER SET_MAX_SCANNED_DOCS <max_scanned_docs>
 */
DEBUG_COMMAND(setMaxScannedDocs) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  if (rejectDiskDebugScannerControl(ctx, "SET_MAX_SCANNED_DOCS")) {
    return REDISMODULE_OK;
  }
  long long max_scanned_docs;
  if (RedisModule_StringToLongLong(argv[2], &max_scanned_docs) != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_MAX_SCANNED_DOCS'");
  }

  // Negative maxDocsTBscanned represents no limit

  globalDebugCtx.bgIndexing.maxDocsTBscanned = (int) max_scanned_docs;

  // Check if we need to enable debug mode
  validateDebugMode(&globalDebugCtx);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG BG_SCAN_CONTROLLER SET_PAUSE_ON_SCANNED_DOCS <pause_scanned_docs>
 */
DEBUG_COMMAND(setPauseOnScannedDocs) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  if (rejectDiskDebugScannerControl(ctx, "SET_PAUSE_ON_SCANNED_DOCS")) {
    return REDISMODULE_OK;
  }
  long long pause_scanned_docs;
  if (RedisModule_StringToLongLong(argv[2], &pause_scanned_docs) != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_PAUSE_ON_SCANNED_DOCS'");
  }

  globalDebugCtx.bgIndexing.maxDocsTBscannedPause = (int) pause_scanned_docs;

  // Check if we need to enable debug mode
  validateDebugMode(&globalDebugCtx);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG BG_SCAN_CONTROLLER SET_BG_INDEX_RESUME
 */
DEBUG_COMMAND(setBgIndexResume) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  globalDebugCtx.bgIndexing.pause = false;

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG BG_SCAN_CONTROLLER GET_DEBUG_SCANNER_STATUS <index_name>
 */
DEBUG_COMMAND(getDebugScannerStatus) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  if (rejectDiskDebugScannerControl(ctx, "GET_DEBUG_SCANNER_STATUS")) {
    return REDISMODULE_OK;
  }

  IndexLoadOptions lopts = {.nameC = RedisModule_StringPtrLen(argv[2], NULL),
                            .flags = INDEXSPEC_LOAD_NOTIMERUPDATE};

  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&lopts);
  IndexSpec *sp = StrongRef_Get(ref);

  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!sp->scanner) {
    return RedisModule_ReplyWithError(ctx, "Scanner is not initialized");
  }

  if(!(sp->scanner->isDebug)) {
    return RedisModule_ReplyWithError(ctx, "Debug mode enabled but scanner is not a debug scanner");
  }

  // Assuming this file is aware of spec.h, via direct or in-direct include
  DebugIndexesScanner *dScanner = (DebugIndexesScanner*)sp->scanner;


  return RedisModule_ReplyWithSimpleString(ctx, DEBUG_INDEX_SCANNER_STATUS_STRS[dScanner->status]);
}

/**
 * FT.DEBUG BG_SCAN_CONTROLLER SET_PAUSE_BEFORE_SCAN <true/false>
 */
DEBUG_COMMAND(setPauseBeforeScan) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  if (rejectDiskDebugScannerControl(ctx, "SET_PAUSE_BEFORE_SCAN")) {
    return REDISMODULE_OK;
  }
  const char* op = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcasecmp(op, "true")) {
    globalDebugCtx.bgIndexing.pauseBeforeScan = true;
  } else if (!strcasecmp(op, "false")) {
    globalDebugCtx.bgIndexing.pauseBeforeScan = false;
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_PAUSE_BEFORE_SCAN'");
  }

  validateDebugMode(&globalDebugCtx);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG BG_SCAN_CONTROLLER SET_PAUSE_ON_OOM <true/false>
 */
DEBUG_COMMAND(setPauseOnOOM) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  if (rejectDiskDebugScannerControl(ctx, "SET_PAUSE_ON_OOM")) {
    return REDISMODULE_OK;
  }
  const char* op = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcasecmp(op, "true")) {
    globalDebugCtx.bgIndexing.pauseOnOOM = true;
  } else if (!strcasecmp(op, "false")) {
    globalDebugCtx.bgIndexing.pauseOnOOM = false;
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_PAUSE_ON_OOM'");
  }

  validateDebugMode(&globalDebugCtx);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG BG_SCAN_CONTROLLER TERMINATE_BG_POOL
 */
DEBUG_COMMAND(terminateBgPool) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  // When disk is enabled, initial indexing runs as async batches whose completion
  // callback (done_cb) is dispatched on the main thread. ReindexPool_ThreadPoolDrain()
  // joins the worker threads from the main thread, but a worker that is mid-batch is
  // itself blocked waiting for that main-thread done_cb to run. Tearing the pool down
  // here would therefore deadlock the main thread against the worker. Reject the command
  // in disk mode instead of risking the deadlock.
  if (SearchDisk_IsEnabled()) {
    return RedisModule_ReplyWithError(
        ctx, "TERMINATE_BG_POOL is not supported when disk is enabled");
  }

  ReindexPool_ThreadPoolDrain();
  // We do not create a new thread pool here, as it will automatically be created on the next background indexing job

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG BG_SCAN_CONTROLLER SET_PAUSE_BEFORE_OOM_RETRY <true/false>
 */
DEBUG_COMMAND(setPauseBeforeOOMretry) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  if (rejectDiskDebugScannerControl(ctx, "SET_PAUSE_BEFORE_OOM_RETRY")) {
    return REDISMODULE_OK;
  }
  const char* op = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcasecmp(op, "true")) {
    globalDebugCtx.bgIndexing.pauseBeforeOOMretry = true;
  } else if (!strcasecmp(op, "false")) {
    globalDebugCtx.bgIndexing.pauseBeforeOOMretry = false;
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_PAUSE_BEFORE_OOM_RETRY'");
  }

  validateDebugMode(&globalDebugCtx);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG BG_SCAN_CONTROLLER SET_SIMULATE_ASYNC_OOM <true/false>
 *
 * Test hook: force the AsyncScan reindex driver to take its OOM terminal branch after
 * the next batch, so the OOM-surfacing path (scan_failed_OOM + FT.INFO "background
 * indexing status") can be exercised deterministically. Engine OOM is otherwise not
 * reproducible from the module side. Only effective in ENABLE_ASSERT builds.
 */
DEBUG_COMMAND(setSimulateAsyncOOM) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  // The AsyncScan reindex driver only runs in disk mode, so the OOM hook is a no-op
  // elsewhere — reject rather than silently accept a flag that will never fire.
  if (!SearchDisk_IsEnabled()) {
    return RedisModule_ReplyWithError(ctx, "SET_SIMULATE_ASYNC_OOM is only supported in disk mode");
  }
  const char* op = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcasecmp(op, "true")) {
    globalDebugCtx.bgIndexing.simulateAsyncOOM = true;
  } else if (!strcasecmp(op, "false")) {
    globalDebugCtx.bgIndexing.simulateAsyncOOM = false;
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_SIMULATE_ASYNC_OOM'");
  }

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG BG_SCAN_CONTROLLER DEBUG_SCANNER_UPDATE_CONFIG <index_name>
 */
DEBUG_COMMAND(debugScannerUpdateConfig) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  if (rejectDiskDebugScannerControl(ctx, "DEBUG_SCANNER_UPDATE_CONFIG")) {
    return REDISMODULE_OK;
  }

  IndexLoadOptions lopts = {.nameC = RedisModule_StringPtrLen(argv[2], NULL),
                            .flags = INDEXSPEC_LOAD_NOTIMERUPDATE};

  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&lopts);
  IndexSpec *sp = StrongRef_Get(ref);

  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[2], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!sp->scanner) {
    return RedisModule_ReplyWithError(ctx, "Scanner is not initialized");
  }

  if(!(sp->scanner->isDebug)) {
    return RedisModule_ReplyWithError(ctx, "Debug mode enabled but scanner is not a debug scanner");
  }

  // Assuming this file is aware of spec.h, via direct or in-direct include
  DebugIndexesScanner *dScanner = (DebugIndexesScanner*)sp->scanner;
  // Update the scanner with the new settings
  dScanner->maxDocsTBscanned = globalDebugCtx.bgIndexing.maxDocsTBscanned;
  dScanner->maxDocsTBscannedPause = globalDebugCtx.bgIndexing.maxDocsTBscannedPause;
  dScanner->wasPaused = false;
  dScanner->pauseOnOOM = globalDebugCtx.bgIndexing.pauseOnOOM;
  dScanner->pauseBeforeOOMRetry = globalDebugCtx.bgIndexing.pauseBeforeOOMretry;

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}


#ifdef ENABLE_ASSERT
// ----------------------------------------------------------------------------
// FT.DEBUG REPL_COMPACTION_COORDINATOR ...
//
// Test harness for the SpeedB compaction × SST-replication interaction. The
// coordinator itself lives in `redisearch_disk` (Rust) and is reached via the
// symbols declared in `search_disk.h`. Each lifecycle "site" can be paused,
// cross-wired to release another site when reached, released out-of-band, and
// polled for its arrival count. See redisearch_disk/src/compaction/debug.rs.
// ----------------------------------------------------------------------------

// Maps a site name to its SearchDiskCompactionSite value. Returns 1 on
// success, 0 if the name is unknown.
static int parseCompactionSite(const char *name, int *out) {
  if (!strcasecmp(name, "compaction_begin")) {
    *out = SEARCH_DISK_SITE_COMPACTION_BEGIN;
  } else if (!strcasecmp(name, "compaction_completed")) {
    *out = SEARCH_DISK_SITE_COMPACTION_COMPLETED;
  } else if (!strcasecmp(name, "consistency_window_open")) {
    *out = SEARCH_DISK_SITE_CONSISTENCY_WINDOW_OPEN;
  } else if (!strcasecmp(name, "numeric_split_pre_commit")) {
    *out = SEARCH_DISK_SITE_NUMERIC_SPLIT_PRE_COMMIT;
  } else if (!strcasecmp(name, "numeric_gate_closed")) {
    *out = SEARCH_DISK_SITE_NUMERIC_GATE_CLOSED;
  } else {
    return 0;
  }
  return 1;
}

/**
 * FT.DEBUG REPL_COMPACTION_COORDINATOR <command> [options]
 *
 *   ARM_PAUSE <site> <true/false>      park <site> when next reached
 *   WAKE_ON_REACH <trigger> <target>   reaching <trigger> releases <target>
 *                                      (<target> may be "none" to clear)
 *   RELEASE <site>                     release a parked <site> out-of-band
 *   REACHED <site>                     -> integer arrival count
 *   RESET                              clear all state, free waiters
 *
 * <site> is one of: compaction_begin, compaction_completed, consistency_window_open,
 * numeric_split_pre_commit, numeric_gate_closed.
 */
DEBUG_COMMAND(replCompactionCoordinator) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  if (!SearchDisk_IsEnabled()) {
    return RedisModule_ReplyWithError(ctx, "REPL_COMPACTION_COORDINATOR is only supported in disk mode");
  }
  const char *op = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcasecmp("ARM_PAUSE", op)) {
    if (argc != 5) {
      return RedisModule_WrongArity(ctx);
    }
    int site;
    if (!parseCompactionSite(RedisModule_StringPtrLen(argv[3], NULL), &site)) {
      return RedisModule_ReplyWithError(ctx, "Unknown site for 'ARM_PAUSE'");
    }
    const char *val = RedisModule_StringPtrLen(argv[4], NULL);
    bool armed;
    if (!strcasecmp(val, "true")) {
      armed = true;
    } else if (!strcasecmp(val, "false")) {
      armed = false;
    } else {
      return RedisModule_ReplyWithError(ctx, "Invalid argument for 'ARM_PAUSE'");
    }
    SearchDisk_DebugCoordinatorArmPause(site, armed);
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }

  if (!strcasecmp("WAKE_ON_REACH", op)) {
    if (argc != 5) {
      return RedisModule_WrongArity(ctx);
    }
    int trigger;
    if (!parseCompactionSite(RedisModule_StringPtrLen(argv[3], NULL), &trigger)) {
      return RedisModule_ReplyWithError(ctx, "Unknown trigger site for 'WAKE_ON_REACH'");
    }
    const char *targetName = RedisModule_StringPtrLen(argv[4], NULL);
    int target = -1;
    if (strcasecmp(targetName, "none") != 0 && !parseCompactionSite(targetName, &target)) {
      return RedisModule_ReplyWithError(ctx, "Unknown target site for 'WAKE_ON_REACH'");
    }
    SearchDisk_DebugCoordinatorSetWake(trigger, target);
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }

  if (!strcasecmp("RELEASE", op)) {
    if (argc != 4) {
      return RedisModule_WrongArity(ctx);
    }
    int site;
    if (!parseCompactionSite(RedisModule_StringPtrLen(argv[3], NULL), &site)) {
      return RedisModule_ReplyWithError(ctx, "Unknown site for 'RELEASE'");
    }
    SearchDisk_DebugCoordinatorRelease(site);
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }

  if (!strcasecmp("REACHED", op)) {
    if (argc != 4) {
      return RedisModule_WrongArity(ctx);
    }
    int site;
    if (!parseCompactionSite(RedisModule_StringPtrLen(argv[3], NULL), &site)) {
      return RedisModule_ReplyWithError(ctx, "Unknown site for 'REACHED'");
    }
    return RedisModule_ReplyWithLongLong(ctx, SearchDisk_DebugCoordinatorReached(site));
  }

  if (!strcasecmp("RESET", op)) {
    if (argc != 3) {
      return RedisModule_WrongArity(ctx);
    }
    SearchDisk_DebugResetCompactionController();
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }

  return RedisModule_ReplyWithError(ctx, "Invalid command for 'REPL_COMPACTION_COORDINATOR'");
}
#endif // ENABLE_ASSERT

/**
 * FT.DEBUG BG_SCAN_CONTROLLER <command> [options]
 */
DEBUG_COMMAND(bgScanController) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  const char* op = RedisModule_StringPtrLen(argv[2], NULL);

  // Check here all background indexing possible commands
  if (!strcmp("SET_MAX_SCANNED_DOCS", op)) {
    return setMaxScannedDocs(ctx, argv+1, argc-1);
  }
  if (!strcmp("SET_PAUSE_ON_SCANNED_DOCS", op)) {
    return setPauseOnScannedDocs(ctx, argv+1, argc-1);
  }
  if (!strcmp("SET_BG_INDEX_RESUME", op)) {
    return setBgIndexResume(ctx, argv+1, argc-1);
  }
  if (!strcmp("GET_DEBUG_SCANNER_STATUS", op)) {
    return getDebugScannerStatus(ctx, argv+1, argc-1);
  }
  if (!strcmp("SET_PAUSE_BEFORE_SCAN", op)) {
    return setPauseBeforeScan(ctx, argv+1, argc-1);
  }
  if (!strcmp("SET_PAUSE_ON_OOM", op)) {
    return setPauseOnOOM(ctx, argv+1, argc-1);
  }
  if (!strcmp("TERMINATE_BG_POOL", op)) {
    return terminateBgPool(ctx, argv+1, argc-1);
  }
  if (!strcmp("SET_PAUSE_BEFORE_OOM_RETRY", op)) {
    return setPauseBeforeOOMretry(ctx, argv+1, argc-1);
  }
  if (!strcmp("SET_SIMULATE_ASYNC_OOM", op)) {
    return setSimulateAsyncOOM(ctx, argv+1, argc-1);
  }
  if (!strcmp("DEBUG_SCANNER_UPDATE_CONFIG", op)) {
    return debugScannerUpdateConfig(ctx, argv+1, argc-1);
  }
  return RedisModule_ReplyWithError(ctx, "Invalid command for 'BG_SCAN_CONTROLLER'");

}

DEBUG_COMMAND(ListIndexesSwitch) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  RedisModule_Reply _reply = RedisModule_NewReply(ctx);
  Indexes_List_Authorized(&_reply, true);
  return REDISMODULE_OK;
}

DEBUG_COMMAND(getHideUserDataFromLogs) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  const long long value = RSGlobalConfig.hideUserDataFromLog;
  return RedisModule_ReplyWithLongLong(ctx, value);
}

DEBUG_COMMAND(hashSubkeyNotifications) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  return RedisModule_ReplyWithBool(ctx, HashSubkeyNotificationsSupported());
}

DEBUG_COMMAND(forcePlainHashNotifications) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  // argv[0] = FT.DEBUG, argv[1] = FORCE_PLAIN_HASH_NOTIFICATIONS, argv[2] = 0|1
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  long long force;
  if (RedisModule_StringToLongLong(argv[2], &force) != REDISMODULE_OK || force < 0 || force > 1) {
    return RedisModule_ReplyWithError(ctx, "Invalid value. Must be 0 or 1.");
  }
  if (!ForcePlainHashNotifications_Set(force != 0)) {
    return RedisModule_ReplyWithError(
        ctx, "Keyspace notifications are already subscribed; the channel cannot be changed. "
             "Set this before creating any index.");
  }
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

// Global counter for tracking yield calls
typedef struct {
  size_t yieldOnLoadCounter;
  size_t yieldOnBgIndexCounter;
  size_t indexerSleepBeforeYieldMicros;
} YieldCallHandler;

static YieldCallHandler g_yieldCallHandler = {0};

// Function to increment the yield counter upon loading (to be called from IndexerBulkAdd)
void IncrementLoadYieldCounter(void) {
  g_yieldCallHandler.yieldOnLoadCounter++;
}

// Function to increment the yield counter upon bg indexing
void IncrementBgIndexYieldCounter(void) {
  g_yieldCallHandler.yieldOnBgIndexCounter++;
}

// Reset the yield counter
void ResetYieldCounters(void) {
  g_yieldCallHandler.yieldOnLoadCounter = 0;
  g_yieldCallHandler.yieldOnBgIndexCounter = 0;
}

// Both are only ever bumped on the main thread.
typedef struct {
  size_t total;
  size_t fromOneShot;
} GCTimerArmCounters;

static GCTimerArmCounters g_gcTimerArms = {0};

void IncrementGCTimerArm(void) {
  g_gcTimerArms.total++;
}

void IncrementGCTimerArmFromOneShot(void) {
  g_gcTimerArms.fromOneShot++;
}

// FT.DEBUG GC_TIMER_ARMS TOTAL|FROM_ONESHOT|RESET
DEBUG_COMMAND(GCTimerArms) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }

  size_t len;
  const char *subCmd = RedisModule_StringPtrLen(argv[2], &len);
  if (STR_EQCASE(subCmd, len, "RESET")) {
    g_gcTimerArms = (GCTimerArmCounters){0};
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
  if (STR_EQCASE(subCmd, len, "TOTAL")) {
    return RedisModule_ReplyWithLongLong(ctx, (long long)g_gcTimerArms.total);
  }
  if (STR_EQCASE(subCmd, len, "FROM_ONESHOT")) {
    return RedisModule_ReplyWithLongLong(ctx, (long long)g_gcTimerArms.fromOneShot);
  }
  return RedisModule_ReplyWithError(ctx, "Unknown subcommand");
}

// Get the current sleep time before yielding (in microseconds)
unsigned int GetIndexerSleepBeforeYieldMicros(void) {
  return g_yieldCallHandler.indexerSleepBeforeYieldMicros;
}

/**
 * FT.DEBUG YIELDS_COUNTER LOAD/BG_INDEX/RESET
 * Get or reset the counter for yields indexing / loading operations
 */
DEBUG_COMMAND(YieldCounter) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }

  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }

  size_t len;
  const char *subCmd = RedisModule_StringPtrLen(argv[2], &len);
  if (STR_EQCASE(subCmd, len, "RESET")) {
    ResetYieldCounters();
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
  if (STR_EQCASE(subCmd, len, "BG_INDEX")) {
    return RedisModule_ReplyWithLongLong(ctx, (long long)g_yieldCallHandler.yieldOnBgIndexCounter);
  }
  if (STR_EQCASE(subCmd, len, "LOAD")) {
    return RedisModule_ReplyWithLongLong(ctx, (long long)g_yieldCallHandler.yieldOnLoadCounter);
  }
  return RedisModule_ReplyWithError(ctx, "Unknown subcommand");
}

/**
 * FT.DEBUG INDEXER_SLEEP_BEFORE_YIELD [<microseconds>]
 * Get or set the sleep time in microseconds before yielding during indexing while loading
 */
DEBUG_COMMAND(IndexerSleepBeforeYieldMicros) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }

  if (argc > 3) {
    return RedisModule_WrongArity(ctx);
  }

  // Set new sleep time
  if (argc == 3) {
    long long sleepMicros;
    if (RedisModule_StringToLongLong(argv[2], &sleepMicros) != REDISMODULE_OK || sleepMicros < 0) {
      return RedisModule_ReplyWithError(ctx, "Invalid sleep time. Must be a non-negative integer.");
    }

    g_yieldCallHandler.indexerSleepBeforeYieldMicros = (unsigned int)sleepMicros;
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }

  return RedisModule_WrongArity(ctx);
}

/**
 * FT.DEBUG QUERY_CONTROLLER SET_PAUSE_RP_RESUME
 */
DEBUG_COMMAND(setPauseRPResume) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  if (!QueryDebugCtx_IsPaused()) {
    return RedisModule_ReplyWithError(ctx, "Query is not paused");
  }

  QueryDebugCtx_SetPause(false);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG QUERY_CONTROLLER GET_IS_RP_PAUSED
 */
DEBUG_COMMAND(getIsRPPaused) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  return RedisModule_ReplyWithLongLong(ctx, QueryDebugCtx_IsPaused());
}


int parseDebugParamsCount(RedisModuleString **argv, int argc, QueryError *status, unsigned long long *debug_params_count) {
    // Verify DEBUG_PARAMS_COUNT exists in its expected position (second to last argument)
    if (argc < 2) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "DEBUG_PARAMS_COUNT arg is missing");
      return 1;
    }

    size_t n;
    const char *arg = RedisModule_StringPtrLen(argv[argc - 2], &n);
    if (!(strncasecmp(arg, "DEBUG_PARAMS_COUNT", n) == 0)) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "DEBUG_PARAMS_COUNT arg is missing or not in the expected position");
      return 1;
    }

    // The count of debug params is the last argument in argv
    unsigned long long count = 0;
    if (RedisModule_StringToULongLong(argv[argc - 1], &count) != REDISMODULE_OK || count == 0) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid DEBUG_PARAMS_COUNT count");
      return 1;
    }

    if (count > (unsigned long long)(argc - 2)) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                          "DEBUG_PARAMS_COUNT exceeds the number of available arguments");
      return 1;
    }

    *debug_params_count = count;
    return 0;
}

#ifdef ENABLE_ASSERT
/**
 * FT.DEBUG QUERY_CONTROLLER SET_PAUSE_BEFORE_REDUCE <N>
 * COORD_REDUCE_NO_PAUSE (0): no pause
 * COORD_REDUCE_PAUSE_BEFORE_REDUCER_INIT (-2): pause after acquiring the
 *         REDUCING state but before reducer context setup (used to test the
 *         edge case where the background reducer starts, but a timeout fires
 *         before it can finish setting up req->rctx)
 * COORD_REDUCE_PAUSE_AFTER_LAST_RESULT (-1): pause after the last result is reduced
 * N>0: pause before the Nth result is reduced (1-based)
 */
DEBUG_COMMAND(setPauseBeforeReduce) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }

  long long n;
  if (RedisModule_StringToLongLong(argv[2], &n) != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_PAUSE_BEFORE_REDUCE'");
  }

  CoordReduceDebugCtx_SetPauseBeforeN((int)n);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG QUERY_CONTROLLER GET_IS_COORD_REDUCE_PAUSED
 */
DEBUG_COMMAND(getIsCoordReducePaused) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  return RedisModule_ReplyWithBool(ctx, CoordReduceDebugCtx_IsPaused());
}

/**
 * FT.DEBUG QUERY_CONTROLLER SET_COORD_REDUCE_RESUME
 */
DEBUG_COMMAND(setCoordReduceResume) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  if (!CoordReduceDebugCtx_IsPaused()) {
    return RedisModule_ReplyWithError(ctx, "Coordinator reduce is not paused");
  }

  CoordReduceDebugCtx_SetPause(false);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG QUERY_CONTROLLER GET_COORD_REDUCE_COUNT
 */
DEBUG_COMMAND(getCoordReduceCount) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  return RedisModule_ReplyWithLongLong(ctx, CoordReduceDebugCtx_GetReduceCount());
}

/**
 * FT.DEBUG QUERY_CONTROLLER GET_BLOCKED_REQUEST_ONFREE_COUNT
 */
DEBUG_COMMAND(getQueryRequestOnFreeCount) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  return RedisModule_ReplyWithLongLong(ctx, (long long)QueryRequestOnFreeDebug_GetCount());
}

/**
 * FT.DEBUG QUERY_CONTROLLER SET_PAUSE_AFTER_AGGREGATE_RESULT <N>
 * AGGREGATE_RESULTS_NO_PAUSE (0): no pause
 * N>0: pause after the Nth result is extracted from the AggregateResults loop
 */
DEBUG_COMMAND(setPauseAfterAggregateResult) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }

  long long n;
  if (RedisModule_StringToLongLong(argv[2], &n) != REDISMODULE_OK || n < 0) {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_PAUSE_AFTER_AGGREGATE_RESULT'");
  }

  AggregateResultsDebugCtx_SetPauseAfterN((int)n);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG QUERY_CONTROLLER GET_IS_AGGREGATE_RESULTS_PAUSED
 */
DEBUG_COMMAND(getIsAggregateResultsPaused) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  return RedisModule_ReplyWithBool(ctx, AggregateResultsDebugCtx_IsPaused());
}

/**
 * FT.DEBUG QUERY_CONTROLLER SET_AGGREGATE_RESULTS_RESUME
 */
DEBUG_COMMAND(setAggregateResultsResume) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  if (!AggregateResultsDebugCtx_IsPaused()) {
    return RedisModule_ReplyWithError(ctx, "Aggregate results is not paused");
  }

  AggregateResultsDebugCtx_SetPause(false);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG QUERY_CONTROLLER GET_AGGREGATE_RESULTS_COUNT
 */
DEBUG_COMMAND(getAggregateResultsCount) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  return RedisModule_ReplyWithLongLong(ctx, AggregateResultsDebugCtx_GetResultsCount());
}

// Parse the optional StoreResults scope token (argv[3], when present).
// Mirrors the INTERNAL_ONLY token convention used in src/aggregate/aggregate_debug.c.
// Returns REDISMODULE_OK on success (scope written via *out), REDISMODULE_ERR on
// unknown token (caller is responsible for replying with the error).
static int parseStoreResultsScope(RedisModuleString **argv, int argc, StoreResultsScope *out) {
  if (argc < 4) {
    *out = STORE_RESULTS_SCOPE_BOTH;
    return REDISMODULE_OK;
  }
  const char *tok = RedisModule_StringPtrLen(argv[3], NULL);
  if (!strcasecmp(tok, "INTERNAL_ONLY")) {
    *out = STORE_RESULTS_SCOPE_INTERNAL_ONLY;
  } else if (!strcasecmp(tok, "NON_INTERNAL_ONLY")) {
    *out = STORE_RESULTS_SCOPE_NON_INTERNAL_ONLY;
  } else {
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

/**
 * FT.DEBUG QUERY_CONTROLLER SET_PAUSE_BEFORE_STORE_RESULTS <true/false> [INTERNAL_ONLY|NON_INTERNAL_ONLY]
 * Enable/disable pausing before AREQ_StoreResults/HREQ_StoreResults.
 * The optional scope token restricts the pause to internal (coordinator-dispatched)
 * or non-internal (user-facing) requests; omitting it applies to both.
 */
DEBUG_COMMAND(setPauseBeforeStoreResults) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3 && argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  StoreResultsScope scope;
  if (parseStoreResultsScope(argv, argc, &scope) != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "Invalid scope for 'SET_PAUSE_BEFORE_STORE_RESULTS', expected INTERNAL_ONLY or NON_INTERNAL_ONLY");
  }
  const char *op = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcasecmp(op, "true")) {
    StoreResultsDebugCtx_SetPauseBeforeEnabled(true, scope);
  } else if (!strcasecmp(op, "false")) {
    StoreResultsDebugCtx_SetPauseBeforeEnabled(false, scope);
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_PAUSE_BEFORE_STORE_RESULTS'");
  }

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG QUERY_CONTROLLER SET_PAUSE_AFTER_STORE_RESULTS <true/false> [INTERNAL_ONLY|NON_INTERNAL_ONLY]
 * Enable/disable pausing after AREQ_StoreResults/HREQ_StoreResults.
 * The optional scope token restricts the pause to internal (coordinator-dispatched)
 * or non-internal (user-facing) requests; omitting it applies to both.
 */
DEBUG_COMMAND(setPauseAfterStoreResults) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3 && argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  StoreResultsScope scope;
  if (parseStoreResultsScope(argv, argc, &scope) != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "Invalid scope for 'SET_PAUSE_AFTER_STORE_RESULTS', expected INTERNAL_ONLY or NON_INTERNAL_ONLY");
  }
  const char *op = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcasecmp(op, "true")) {
    StoreResultsDebugCtx_SetPauseAfterEnabled(true, scope);
  } else if (!strcasecmp(op, "false")) {
    StoreResultsDebugCtx_SetPauseAfterEnabled(false, scope);
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_PAUSE_AFTER_STORE_RESULTS'");
  }

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG QUERY_CONTROLLER GET_IS_STORE_RESULTS_PAUSED
 */
DEBUG_COMMAND(getIsStoreResultsPaused) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  return RedisModule_ReplyWithBool(ctx, StoreResultsDebugCtx_IsPaused());
}

/**
 * FT.DEBUG QUERY_CONTROLLER SET_STORE_RESULTS_RESUME
 */
DEBUG_COMMAND(setStoreResultsResume) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  if (!StoreResultsDebugCtx_IsPaused()) {
    return RedisModule_ReplyWithError(ctx, "Store results is not paused");
  }

  StoreResultsDebugCtx_SetPause(false);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG QUERY_CONTROLLER SET_PAUSE_BEFORE_HYBRID_STORE_CURSORS <true/false>
 */
DEBUG_COMMAND(setPauseBeforeHybridStoreCursors) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  const char *op = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcasecmp(op, "true")) {
    HybridStoreCursorsDebugCtx_SetPauseBeforeEnabled(true);
  } else if (!strcasecmp(op, "false")) {
    HybridStoreCursorsDebugCtx_SetPauseBeforeEnabled(false);
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid argument");
  }

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG QUERY_CONTROLLER SET_PAUSE_AFTER_HYBRID_STORE_CURSORS <true/false>
 */
DEBUG_COMMAND(setPauseAfterHybridStoreCursors) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  const char *op = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcasecmp(op, "true")) {
    HybridStoreCursorsDebugCtx_SetPauseAfterEnabled(true);
  } else if (!strcasecmp(op, "false")) {
    HybridStoreCursorsDebugCtx_SetPauseAfterEnabled(false);
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid argument");
  }

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG QUERY_CONTROLLER GET_IS_HYBRID_STORE_CURSORS_PAUSED
 */
DEBUG_COMMAND(getIsHybridStoreCursorsPaused) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  return RedisModule_ReplyWithBool(ctx, HybridStoreCursorsDebugCtx_IsPaused());
}

/**
 * FT.DEBUG QUERY_CONTROLLER SET_HYBRID_STORE_CURSORS_RESUME
 */
DEBUG_COMMAND(setHybridStoreCursorsResume) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  if (!HybridStoreCursorsDebugCtx_IsPaused()) {
    return RedisModule_ReplyWithError(ctx, "Hybrid store cursors is not paused");
  }

  HybridStoreCursorsDebugCtx_SetPause(false);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}
#endif

/**
 * FT.DEBUG QUERY_CONTROLLER PRINT_RP_STREAM
 */
DEBUG_COMMAND(printRPStream) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  if (!QueryDebugCtx_HasDebugRP()) {
    return RedisModule_ReplyWithError(ctx, "No debug RP is set");
  }

  ResultProcessor* root = QueryDebugCtx_GetDebugRP()->parent->endProc;
  ResultProcessor *cur = root;

  RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);


  size_t resultSize = 0;

  while (cur) {
    if (cur->type < RP_MAX) {
      RedisModule_ReplyWithSimpleString(ctx, RPTypeToString(cur->type));
    }
    else {
      RedisModule_ReplyWithSimpleString(ctx, "DEBUG_RP");
    }
    cur = cur->upstream;
    resultSize++;
  }
  RedisModule_ReplySetArrayLength(ctx, resultSize);

  return REDISMODULE_OK;
}

#ifdef ENABLE_ASSERT
// Subcommand constants for SYNC_POINT
#define SYNC_POINT_SUBCMD_ARM        "ARM"
#define SYNC_POINT_SUBCMD_SIGNAL     "SIGNAL"
#define SYNC_POINT_SUBCMD_IS_WAITING "IS_WAITING"
#define SYNC_POINT_SUBCMD_HIT_COUNT  "HIT_COUNT"
#define SYNC_POINT_SUBCMD_LAST_HIT_SEQ     "LAST_HIT_SEQ"
#define SYNC_POINT_SUBCMD_LAST_RELEASE_SEQ "LAST_RELEASE_SEQ"
#define SYNC_POINT_SUBCMD_IS_ARMED   "IS_ARMED"
#define SYNC_POINT_SUBCMD_CLEAR      "CLEAR"

/**
 * FT.DEBUG SYNC_POINT <subcommand> [point_name]
 *
 * Subcommands:
 *   ARM <name> [auto_release_ms]  - Enable a sync point (threads pause when reaching it).
 *                                   With auto_release_ms > 0 a parked thread self-releases
 *                                   after that many ms even without a SIGNAL.
 *   SIGNAL <name>     - Resume execution at a sync point
 *   IS_WAITING <name> - Check if a query is paused at a sync point
 *   HIT_COUNT <name>  - Count how many times a sync point was reached since ARM
 *   LAST_HIT_SEQ <name>     - Last event id recorded before a sync point parked
 *   LAST_RELEASE_SEQ <name> - Last event id recorded before a parked thread resumed
 *   IS_ARMED <name>   - Check if a sync point is armed
 *   CLEAR             - Reset all sync points
 */
DEBUG_COMMAND(syncPoint) {
  if (!debugCommandsEnabled(ctx)) return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  // argc layout: FT.DEBUG SYNC_POINT <subcommand> [<point_name>]
  // argv[0] = FT.DEBUG, argv[1] = SYNC_POINT, argv[2] = subcommand, argv[3] = point_name
  if (argc < 3) return RedisModule_WrongArity(ctx);

  const char *subOp = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcmp(SYNC_POINT_SUBCMD_ARM, subOp)) {
    // ARM <name> [auto_release_ms]
    if (argc != 4 && argc != 5) return RedisModule_WrongArity(ctx);
    const char *name = RedisModule_StringPtrLen(argv[3], NULL);
    bool armed;
    if (argc == 5) {
      long long auto_release_ms;
      if (RedisModule_StringToLongLong(argv[4], &auto_release_ms) != REDISMODULE_OK ||
          auto_release_ms < 0) {
        return RedisModule_ReplyWithError(ctx, "ERR invalid auto_release_ms");
      }
      armed = SyncPoint_ArmWithTimeout(name, auto_release_ms);
    } else {
      armed = SyncPoint_Arm(name);
    }
    if (!armed) {
      return RedisModule_ReplyWithError(ctx, "ERR max sync points reached");
    }
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
  if (!strcmp(SYNC_POINT_SUBCMD_SIGNAL, subOp)) {
    if (argc != 4) return RedisModule_WrongArity(ctx);
    const char *name = RedisModule_StringPtrLen(argv[3], NULL);
    SyncPoint_Signal(name);
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
  if (!strcmp(SYNC_POINT_SUBCMD_IS_WAITING, subOp)) {
    if (argc != 4) return RedisModule_WrongArity(ctx);
    const char *name = RedisModule_StringPtrLen(argv[3], NULL);
    return RedisModule_ReplyWithBool(ctx, SyncPoint_IsWaiting(name));
  }
  if (!strcmp(SYNC_POINT_SUBCMD_HIT_COUNT, subOp)) {
    if (argc != 4) return RedisModule_WrongArity(ctx);
    const char *name = RedisModule_StringPtrLen(argv[3], NULL);
    return RedisModule_ReplyWithLongLong(ctx, SyncPoint_HitCount(name));
  }
  if (!strcmp(SYNC_POINT_SUBCMD_LAST_HIT_SEQ, subOp)) {
    if (argc != 4) return RedisModule_WrongArity(ctx);
    const char *name = RedisModule_StringPtrLen(argv[3], NULL);
    return RedisModule_ReplyWithLongLong(ctx, (long long)SyncPoint_LastHitSeq(name));
  }
  if (!strcmp(SYNC_POINT_SUBCMD_LAST_RELEASE_SEQ, subOp)) {
    if (argc != 4) return RedisModule_WrongArity(ctx);
    const char *name = RedisModule_StringPtrLen(argv[3], NULL);
    return RedisModule_ReplyWithLongLong(ctx, (long long)SyncPoint_LastReleaseSeq(name));
  }
  if (!strcmp(SYNC_POINT_SUBCMD_IS_ARMED, subOp)) {
    if (argc != 4) return RedisModule_WrongArity(ctx);
    const char *name = RedisModule_StringPtrLen(argv[3], NULL);
    return RedisModule_ReplyWithBool(ctx, SyncPoint_IsArmed(name));
  }
  if (!strcmp(SYNC_POINT_SUBCMD_CLEAR, subOp)) {
    SyncPoint_ClearAll();
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
  return RedisModule_ReplyWithError(ctx,
                                    "Unknown SYNC_POINT subcommand. Valid: ARM, SIGNAL, "
                                    "IS_WAITING, HIT_COUNT, LAST_HIT_SEQ, LAST_RELEASE_SEQ, "
                                    "IS_ARMED, CLEAR");
}

/**
 * FT.DEBUG SEND_ERROR <count>
 * Arm the next <count> MRCluster_SendCommand dispatches to return REDIS_ERR,
 * simulating a no-reply shard failure.
 */
DEBUG_COMMAND(sendError) {
  if (!debugCommandsEnabled(ctx)) return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  if (argc != 3) return RedisModule_WrongArity(ctx);
  long long count;
  if (RedisModule_StringToLongLong(argv[2], &count) != REDISMODULE_OK || count < 0 ||
      count > INT_MAX) {
    return RedisModule_ReplyWithError(ctx,
        "SEND_ERROR count must be a non-negative integer no greater than INT_MAX");
  }
  DebugSendError_Arm((int)count);
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG BG_PENDING_REPLIES
 * Returns the `pending` shard counter of the currently active coordinator
 * MRIterator (the number of shards that have not yet delivered their final
 * reply / EOF). Returns -1 when no iterator is active. Tests use this to
 * deterministically wait until every shard reply has been admitted into the
 * coordinator's channel before firing CLIENT UNBLOCK TIMEOUT.
 */
DEBUG_COMMAND(bgPendingReplies) {
  if (!debugCommandsEnabled(ctx)) return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  if (argc != 2) return RedisModule_WrongArity(ctx);
  struct MRIterator *it = atomic_load_explicit(&globalDebugBgIterator, memory_order_acquire);
  long long pending = it ? (long long)MRIterator_GetPending(it) : -1;
  return RedisModule_ReplyWithLongLong(ctx, pending);
}

#ifdef ENABLE_ASSERT
/**
 * FT.DEBUG IO_RUNTIME_PENDING_REQUESTS
 * Returns the number of queued or active coordinator IO requests.
 */
DEBUG_COMMAND(ioRuntimePendingRequests) {
  if (!debugCommandsEnabled(ctx)) return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  if (argc != 2) return RedisModule_WrongArity(ctx);
  return RedisModule_ReplyWithLongLong(ctx, MR_Debug_GetPendingRequests());
}
#endif

/**
 * FT.DEBUG QUERY_CONTROLLER SET_CURSOR_READ_SIZE <N>
 * Override RSGlobalConfig.cursorConfigParams.chunkSize at runtime. Returns the previous
 * value so the caller can restore it. N must be >= 1.
 */
DEBUG_COMMAND(setCursorReadSize) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  long long n;
  if (RedisModule_StringToLongLong(argv[2], &n) != REDISMODULE_OK || n < 1) {
    return RedisModule_ReplyWithError(ctx, "Invalid argument for 'SET_CURSOR_READ_SIZE'");
  }

  long long previous = RSGlobalConfig.cursorConfigParams.chunkSize;
  RSGlobalConfig.cursorConfigParams.chunkSize = n > UINT32_MAX ? UINT32_MAX : (uint32_t)n;
  return RedisModule_ReplyWithLongLong(ctx, previous);
}
#endif

/**
 * FT.DEBUG QUERY_CONTROLLER <command> [options]
 */
DEBUG_COMMAND(queryController) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  const char *op = RedisModule_StringPtrLen(argv[2], NULL);

  // Query pause RP commands
  if (!strcmp("SET_PAUSE_RP_RESUME", op)) {
    return setPauseRPResume(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("GET_IS_RP_PAUSED", op)) {
    return getIsRPPaused(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("PRINT_RP_STREAM", op)) {
    return printRPStream(ctx, argv + 1, argc - 1);
  }
#ifdef ENABLE_ASSERT
  if (!strcmp("SET_CURSOR_READ_SIZE", op)) {
    return setCursorReadSize(ctx, argv + 1, argc - 1);
  }
  // Coordinator reduce pause commands (only available with ENABLE_ASSERT)
  if (!strcmp("SET_PAUSE_BEFORE_REDUCE", op)) {
    return setPauseBeforeReduce(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("GET_IS_COORD_REDUCE_PAUSED", op)) {
    return getIsCoordReducePaused(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("SET_COORD_REDUCE_RESUME", op)) {
    return setCoordReduceResume(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("GET_COORD_REDUCE_COUNT", op)) {
    return getCoordReduceCount(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("GET_BLOCKED_REQUEST_ONFREE_COUNT", op)) {
    return getQueryRequestOnFreeCount(ctx, argv + 1, argc - 1);
  }
  // AggregateResults loop pause commands
  if (!strcmp("SET_PAUSE_AFTER_AGGREGATE_RESULT", op)) {
    return setPauseAfterAggregateResult(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("GET_IS_AGGREGATE_RESULTS_PAUSED", op)) {
    return getIsAggregateResultsPaused(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("SET_AGGREGATE_RESULTS_RESUME", op)) {
    return setAggregateResultsResume(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("GET_AGGREGATE_RESULTS_COUNT", op)) {
    return getAggregateResultsCount(ctx, argv + 1, argc - 1);
  }
  // Store results pause commands
  if (!strcmp("SET_PAUSE_BEFORE_STORE_RESULTS", op)) {
    return setPauseBeforeStoreResults(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("SET_PAUSE_AFTER_STORE_RESULTS", op)) {
    return setPauseAfterStoreResults(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("GET_IS_STORE_RESULTS_PAUSED", op)) {
    return getIsStoreResultsPaused(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("SET_STORE_RESULTS_RESUME", op)) {
    return setStoreResultsResume(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("SET_PAUSE_BEFORE_HYBRID_STORE_CURSORS", op)) {
    return setPauseBeforeHybridStoreCursors(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("SET_PAUSE_AFTER_HYBRID_STORE_CURSORS", op)) {
    return setPauseAfterHybridStoreCursors(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("GET_IS_HYBRID_STORE_CURSORS_PAUSED", op)) {
    return getIsHybridStoreCursorsPaused(ctx, argv + 1, argc - 1);
  }
  if (!strcmp("SET_HYBRID_STORE_CURSORS_RESUME", op)) {
    return setHybridStoreCursorsResume(ctx, argv + 1, argc - 1);
  }
#endif
  return RedisModule_ReplyWithError(ctx, "Invalid command for 'QUERY_CONTROLLER'");
}


/**
 * FT.DEBUG DUMP_SCHEMA <index>
 * Dump the schema of the index in a serialized format.
 * Returns an array with two elements:
 * 1. The serialized schema string.
 * 2. The version of the index at the time of serialization.
 */
DEBUG_COMMAND(DumpSchema) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2]);
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  RedisModuleString *schemaStr = IndexSpec_Serialize(sctx->spec);
  SearchCtx_Release(sctx);

  if (!schemaStr) return RedisModule_ReplyWithError(ctx, "Failed to serialize schema");

  RedisModule_ReplyWithArray(ctx, 2);
  RedisModule_ReplyWithString(ctx, schemaStr);
  RedisModule_ReplyWithLongLong(ctx, INDEX_CURRENT_VERSION);
  RedisModule_FreeString(NULL, schemaStr);
  return REDISMODULE_OK;
}

static inline int TimedOut_Always(QueryRequestLimits *timeout) {
  (void)timeout; // Unused parameter
  return TIMED_OUT;
}

/**
 * FT.DEBUG VECSIM_MOCK_TIMEOUT <enable|disable>
 * Set the timeout callback for VecSim searches globally
 * enable - will cause an immediate timeout for all VecSim searches
 * disable - will remove the timeout callback and restore normal behavior
 */
DEBUG_COMMAND(VecSimMockTimeout) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  const char *op = RedisModule_StringPtrLen(argv[2], NULL);
  if (!strcmp("enable", op)) {
    RS_VecSimSetTimeoutCallback(TimedOut_Always);
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  } else if (!strcmp("disable", op)) {
    RS_VecSimSetTimeoutCallback(NULL);
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid command for 'VECSIM_MOCK_TIMEOUT'");
  }
}

/**
 * FT.DEBUG MEMORY_PRESSURE <subcommand>
 * Fake memory pressure for the query memory checkpoints (QueryMemory_Checkpoint), process-wide,
 * so tests can stop queries for OOM on a Redis without a real memory limit or memory API.
 *   RATIO <ratio>         - every checkpoint memory read, and the query entry guard, see <ratio>
 *                           instead of the real used-memory ratio. Must be >= 0.
 *   AT_CALL <n>           - the n-th checkpoint call from now (1-based, n >= 1) reports pressure.
 *   READ_INTERVAL <n>     - checkpoints read memory every n calls, n >= 1.
 *   RESET                 - undo all of the above; the only way back to the defaults.
 *   STATUS                - [ratio, <r>, at_call, <n>, checkpoint_calls, <n>, read_interval, <n>,
 *                            raw_ratio, <the server's real ratio, or null without the memory API>]
 *   OOM_THRESHOLD         - [threshold, <t>, ram_limit, <n>, process_mem_limit, <n>]: the cached
 *                           ratio at which queries stop and the Redis limits it was computed from
 *                           (0 means not set). Not affected by RATIO.
 * ON_OOM IGNORE still disables the checkpoints and the entry guard.
 */
DEBUG_COMMAND(MemoryPressure) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  const char *op = RedisModule_StringPtrLen(argv[2], NULL);
  if (!strcasecmp("RESET", op) || !strcasecmp("STATUS", op) ||
      !strcasecmp("OOM_THRESHOLD", op)) {
    if (argc != 3) {
      return RedisModule_WrongArity(ctx);
    }
    if (!strcasecmp("OOM_THRESHOLD", op)) {
      uint64_t ramLimit, processMemLimit;
      QueryMemory_GetOomLimits(&ramLimit, &processMemLimit);
      RedisModule_ReplyWithArray(ctx, 6);
      RedisModule_ReplyWithSimpleString(ctx, "threshold");
      RedisModule_ReplyWithDouble(ctx, QueryMemory_GetOomThreshold());
      RedisModule_ReplyWithSimpleString(ctx, "ram_limit");
      RedisModule_ReplyWithLongLong(ctx, (long long)ramLimit);
      RedisModule_ReplyWithSimpleString(ctx, "process_mem_limit");
      RedisModule_ReplyWithLongLong(ctx, (long long)processMemLimit);
      return REDISMODULE_OK;
    }
    if (!strcasecmp("RESET", op)) {
      QueryMemory_ResetFakePressure();
      return RedisModule_ReplyWithSimpleString(ctx, "OK");
    }
    RedisModule_ReplyWithArray(ctx, 10);
    RedisModule_ReplyWithSimpleString(ctx, "ratio");
    RedisModule_ReplyWithDouble(ctx, QueryMemory_GetForcedRatio());
    RedisModule_ReplyWithSimpleString(ctx, "at_call");
    RedisModule_ReplyWithLongLong(ctx, (long long)QueryMemory_GetPressureAtCall());
    RedisModule_ReplyWithSimpleString(ctx, "checkpoint_calls");
    RedisModule_ReplyWithLongLong(ctx, (long long)QueryMemory_GetCheckpointCalls());
    RedisModule_ReplyWithSimpleString(ctx, "read_interval");
    RedisModule_ReplyWithLongLong(ctx, QueryMemory_GetRatioReadInterval());
    RedisModule_ReplyWithSimpleString(ctx, "raw_ratio");
    if (RedisModule_GetUsedMemoryRatioEstimate) {
      RedisModule_ReplyWithDouble(ctx, RedisMemory_GetUsedMemoryRatioEstimate());
    } else {
      RedisModule_ReplyWithNull(ctx);
    }
    return REDISMODULE_OK;
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  if (!strcasecmp("RATIO", op)) {
    double ratio;
    if (RedisModule_StringToDouble(argv[3], &ratio) != REDISMODULE_OK || signbit(ratio)) {
      return RedisModule_ReplyWithError(ctx, "Invalid ratio");
    }
    QueryMemory_SetForcedRatio((float)ratio);
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
  long long n;
  if (RedisModule_StringToLongLong(argv[3], &n) != REDISMODULE_OK || n < 1) {
    return RedisModule_ReplyWithError(ctx, "Invalid count");
  }
  if (!strcasecmp("AT_CALL", op)) {
    QueryMemory_SetPressureAtCall((uint64_t)n);
  } else if (!strcasecmp("READ_INTERVAL", op)) {
    if (n > UINT32_MAX) {
      return RedisModule_ReplyWithError(ctx, "Invalid count");
    }
    QueryMemoryDebug_SetRatioReadInterval((uint32_t)n);
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid command for 'MEMORY_PRESSURE'");
  }
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG FORCE_TIMEOUT <subcommand>
 * Forces a timeout on this process's own queries (QueryRequestLimitsDebug_SetForcedTimeoutAtCycle),
 * so a test can time out one shard of a cluster: the shard replies the genuine ON_TIMEOUT
 * outcome, which TIMEOUT_AFTER_N cannot do for a cursor read under ON_TIMEOUT FAIL.
 * Only queries whose timeout is a clock deadline (no workers, or ON_TIMEOUT RETURN) are forced.
 *   AT_CALL <n>  - the n-th such query cycle from now (1-based) starts timed out; 0 disarms.
 *   RESET        - same as AT_CALL 0.
 *   STATUS       - [at_call, <n>, cycles, <n>]
 */
DEBUG_COMMAND(ForceTimeout) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  const char *op = RedisModule_StringPtrLen(argv[2], NULL);
  if (!strcasecmp("RESET", op) || !strcasecmp("STATUS", op)) {
    if (argc != 3) {
      return RedisModule_WrongArity(ctx);
    }
    if (!strcasecmp("RESET", op)) {
      QueryRequestLimitsDebug_SetForcedTimeoutAtCycle(0);
      return RedisModule_ReplyWithSimpleString(ctx, "OK");
    }
    RedisModule_ReplyWithArray(ctx, 4);
    RedisModule_ReplyWithSimpleString(ctx, "at_call");
    RedisModule_ReplyWithLongLong(ctx, (long long)QueryRequestLimitsDebug_GetForcedTimeoutAtCycle());
    RedisModule_ReplyWithSimpleString(ctx, "cycles");
    RedisModule_ReplyWithLongLong(ctx, (long long)QueryRequestLimitsDebug_GetClockCycles());
    return REDISMODULE_OK;
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  if (strcasecmp("AT_CALL", op)) {
    return RedisModule_ReplyWithError(ctx, "Invalid command for 'FORCE_TIMEOUT'");
  }
  long long n;
  if (RedisModule_StringToLongLong(argv[3], &n) != REDISMODULE_OK || n < 0) {
    return RedisModule_ReplyWithError(ctx, "Invalid count");
  }
  QueryRequestLimitsDebug_SetForcedTimeoutAtCycle((uint64_t)n);
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG MOCK_REVALIDATE_TIMEOUT <enable|disable|status>
 * Make every iterator revalidation report VALIDATE_TIMEOUT, globally
 * enable - every revalidation reports a timeout, as if the query ran out of time while re-seeking
 *          the index after a concurrent change
 * disable - restore normal behavior
 * status - show whether the switch is currently on. Nothing resets it, so a test that dies before
 *          disabling it leaves every later cursor resume reporting a timeout
 */
DEBUG_COMMAND(MockRevalidateTimeout) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  const char *op = RedisModule_StringPtrLen(argv[2], NULL);
  if (!strcmp("enable", op)) {
    RQEIterators_SetMockRevalidateTimeout(true);
  } else if (!strcmp("disable", op)) {
    RQEIterators_SetMockRevalidateTimeout(false);
  } else if (!strcmp("status", op)) {
    return RedisModule_ReplyWithSimpleString(
        ctx, RQEIterators_GetMockRevalidateTimeout() ? "Mock revalidation timeout: enabled"
                                                     : "Mock revalidation timeout: disabled");
  } else {
    return RedisModule_ReplyWithError(
        ctx, "Invalid command for 'MOCK_REVALIDATE_TIMEOUT'. Use: enable, disable, or status");
  }
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/**
 * FT.DEBUG DISK_IO_CONTROL <enable|disable|status>
 *
 * Control async disk I/O behavior for testing and debugging.
 * - enable: Enable async I/O (default)
 * - disable: Disable async I/O, use sync path instead
 * - status: Show current async I/O status
 */
DEBUG_COMMAND(DiskIOControl) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }

  const char *op = RedisModule_StringPtrLen(argv[2], NULL);

  if (!strcasecmp("enable", op)) {
    // Check if disk is available first
    if (!SearchDisk_IsAsyncIOSupported()) {
      return RedisModule_ReplyWithError(ctx, "Async I/O is not supported (disk API not available or disk doesn't support async I/O)");
    }
    SearchDisk_SetAsyncIOEnabled(true);
    return RedisModule_ReplyWithSimpleString(ctx, "OK - Async I/O enabled");
  } else if (!strcasecmp("disable", op)) {
    SearchDisk_SetAsyncIOEnabled(false);
    return RedisModule_ReplyWithSimpleString(ctx, "OK - Async I/O disabled");
  } else if (!strcasecmp("status", op)) {
    bool flagEnabled = SearchDisk_GetAsyncIOEnabled();
    bool diskSupported = SearchDisk_IsAsyncIOSupported();

    if (!diskSupported) {
      return RedisModule_ReplyWithSimpleString(ctx, "Async I/O: not supported by disk");
    }
    return RedisModule_ReplyWithSimpleString(ctx, flagEnabled ? "Async I/O: enabled" : "Async I/O: disabled");
  } else {
    return RedisModule_ReplyWithError(ctx, "Invalid command for 'DISK_IO_CONTROL'. Use: enable, disable, or status");
  }
}

// FT.DEBUG GET_MAX_DOC_ID INDEX_NAME
DEBUG_COMMAND(GetMaxDocId) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  t_docId maxDocId;
  if (sctx->spec->diskSpec) {
    maxDocId = SearchDisk_GetMaxDocId(sctx->spec->diskSpec);
  } else {
    maxDocId = DocTable_GetMaxDocId(&sctx->spec->docs);
  }

  RedisModule_ReplyWithLongLong(sctx->redisCtx, maxDocId);
  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

static void replyDeletedId(void *ctx, t_docId id) {
  RedisModule_ReplyWithLongLong(ctx, id);
}

// FT.DEBUG DUMP_DELETED_IDS INDEX_NAME
DEBUG_COMMAND(DumpDeletedIds) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (sctx->spec->diskSpec) {
    // Disk-based index
    uint64_t count = SearchDisk_GetDeletedIdsCount(sctx->spec->diskSpec);

    if (count == 0) {
      RedisModule_ReplyWithEmptyArray(sctx->redisCtx);
    } else {
      t_docId *buffer = rm_malloc(count * sizeof(t_docId));
      if (!buffer) {
        RedisModule_ReplyWithError(sctx->redisCtx, "Out of memory");
        SearchCtx_Release(sctx);
        return REDISMODULE_OK;
      }

      // Note: There is a TOCTOU window between obtaining `count` and fetching
      // the IDs.
      // This command is for debugging only, so it is acceptable if some IDs are
      // missed or added between these calls. `count` is treated as a hard upper
      // bound on the number of IDs written into `buffer`.
      size_t actual_count = SearchDisk_GetDeletedIds(sctx->spec->diskSpec, buffer, count);
      if (actual_count > count) {
        // Clamp to buffer capacity to avoid reading beyond the allocated array
        actual_count = count;
      }
      RedisModule_ReplyWithArray(sctx->redisCtx, actual_count);
      for (size_t i = 0; i < actual_count; i++) {
        RedisModule_ReplyWithLongLong(sctx->redisCtx, buffer[i]);
      }
      rm_free(buffer);
    }
  } else if (sctx->spec->docs.deletedDocs) {
    // The THREAD GC policy tracks an in-memory index's deleted IDs until a cycle collects them.
    const struct DeletedDocs *deleted = sctx->spec->docs.deletedDocs;
    RedisModule_ReplyWithArray(sctx->redisCtx, DeletedDocs_Len(deleted));
    DeletedDocs_ForEach(deleted, replyDeletedId, sctx->redisCtx);
  } else {
    // Other in-memory indexes hold no deleted-ids set, so we return an empty array
    RedisModule_ReplyWithEmptyArray(sctx->redisCtx);
  }

  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

// FT.DEBUG NUMERIC_BUCKET_MAP <index> <field>
// Dumps the in-memory bucket routing map of a disk NUMERIC or GEO field (GEO
// shares the NUMERIC field's bucket map) as a JSON string:
// [{"max_val": ..., "state": "Active"|"BeingCreated", ("source": ...,)
// "num_values": ...}, ...]. Debug/testing only (e.g. asserting a bucket
// split's routing state on a master and its replica).
DEBUG_COMMAND(NumericBucketMap) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!sctx->spec->diskSpec) {
    RedisModule_ReplyWithError(sctx->redisCtx, "NUMERIC_BUCKET_MAP is only supported on disk indexes");
  } else {
    const FieldSpec *fs =
        getFieldByNameAndType(sctx->spec, argv[3], INDEXFLD_T_NUMERIC | INDEXFLD_T_GEO);
    if (!fs) {
      RedisModule_ReplyWithError(sctx->redisCtx, "Unknown numeric field");
    } else {
      char *json = SearchDisk_DebugDumpNumericBucketMap(sctx->spec->diskSpec, fs->index);
      if (!json) {
        RedisModule_ReplyWithError(sctx->redisCtx, "No bucket map for field");
      } else {
        RedisModule_ReplyWithStringBuffer(sctx->redisCtx, json, sdslen(json));
        sdsfree(json);
      }
    }
  }

  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

// FT.DEBUG DISK_STATS <index> [VERBOSE]
// Storage-engine level and block-cache stats for every column family of a disk
// index. VERBOSE appends the sections shared by every index, so callers pass it
// for one index per shard.
DEBUG_COMMAND(DiskStats) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3 && argc != 4) {
    return RedisModule_WrongArity(ctx);
  }
  bool withStatistics = false;
  if (argc == 4) {
    if (strcasecmp(RedisModule_StringPtrLen(argv[3], NULL), "VERBOSE")) {
      return RedisModule_ReplyWithError(ctx, "Expected VERBOSE");
    }
    withStatistics = true;
  }
  GET_SEARCH_CTX(argv[2])
  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Release(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!sctx->spec->diskSpec) {
    RedisModule_ReplyWithError(sctx->redisCtx, "DISK_STATS is only supported on disk indexes");
  } else {
    char *text = SearchDisk_DebugDiskStats(sctx->spec->diskSpec, withStatistics);
    if (!text) {
      RedisModule_ReplyWithError(sctx->redisCtx, "Disk stats are unavailable");
    } else {
      RedisModule_ReplyWithStringBuffer(sctx->redisCtx, text, sdslen(text));
      sdsfree(text);
    }
  }

  SearchCtx_Release(sctx);
  return REDISMODULE_OK;
}

/**
 * FT.DEBUG REGISTER_TEST_SCORERS
 * Register the test scorers for testing purposes.
 * Registers: TEST_NUM_DOCS, TEST_NUM_TERMS, TEST_AVG_DOC_LEN, TEST_SUM_IDF, TEST_SUM_BM25_IDF
 */
DEBUG_COMMAND(RegisterTestScorers) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  int result = Ext_RegisterTestScorers();
  if (result == REDISEARCH_OK) {
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  } else {
    return RedisModule_ReplyWithError(ctx, "Scorer already registered or registration failed");
  }
}

// Global variable defined in spec.c - maximum number of indexes allowed
extern uint32_t maxIndexes_g;

/**
 * FT.DEBUG SET_MAX_INDEXES <value>
 * Set the maximum number of indexes allowed (for testing only).
 * Value must be between max(1, current number of indexes) and
 * DEFAULT_MAX_INDEXES (200000).
 */
DEBUG_COMMAND(SetMaxIndexes) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }

  long long newMaxIndexes;
  if (RedisModule_StringToLongLong(argv[2], &newMaxIndexes) != REDISMODULE_OK ||
      newMaxIndexes < 1 || newMaxIndexes > DEFAULT_MAX_INDEXES) {
    return RedisModule_ReplyWithErrorFormat(ctx,
        "Invalid value. Must be between 1 and %d.", DEFAULT_MAX_INDEXES);
  }

  // Get current number of indexes
  size_t numIndexes = Indexes_Count();
  if (newMaxIndexes < numIndexes) {
    return RedisModule_ReplyWithErrorFormat(ctx,
        "Invalid value. Must be at least current number of indexes: %zu.", numIndexes);
  }

  maxIndexes_g = (uint32_t)newMaxIndexes;
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

DebugCommandType commands[] = {{"DUMP_INVIDX", DumpInvertedIndex}, // Print all the inverted index entries.
                               {"DUMP_NUMIDX", DumpNumericIndex}, // Print all the headers (optional) + entries of the numeric tree.
                               {"DUMP_NUMIDXTREE", DumpNumericIndexTree}, // Print tree general info, all leaves + nodes + stats
                               {"DUMP_TAGIDX", DumpTagIndex},
                               {"INFO_TAGIDX", InfoTagIndex},
                               {"INFO_SPARSEIDX", InfoSparseVectorIndex},
                               {"DUMP_SPARSEIDX", DumpSparseVectorIndex},
                               {"DUMP_GEOMIDX", DumpGeometryIndex},
                               {"DUMP_PREFIX_TRIE", DumpPrefixTrie},
                               {"IDTODOCID", IdToDocId},
                               {"DOCIDTOID", DocIdToId},
                               {"DOCINFO", DocInfo},
                               {"DUMP_PHONETIC_HASH", DumpPhoneticHash},
                               {"DUMP_SUFFIX_TRIE", DumpSuffix},
                               {"DUMP_TERMS", DumpTerms},
                               {"INVIDX_SUMMARY", InvertedIndexSummary}, // Print info about an inverted index and each of its blocks.
                               {"NUMIDX_SUMMARY", NumericIndexSummary}, // Quick summary of the numeric index
                               {"SPEC_INVIDXES_INFO", SpecInvertedIndexesInfo}, // Print general information about the inverted indexes in the spec
                               {"GC_FORCEINVOKE", GCForceInvoke},
                               {"GC_FORCEBGINVOKE", GCForceBGInvoke},
                               {"DISK_FLUSH", DiskFlush},
                               {"DISK_FLUSH_NOWAIT", DiskFlushNoWait},
                               {"DISK_LIVE_QUERY_VIEWS", DiskLiveQueryViews},
                               {"DISK_LIVE_SNAPSHOTS", DiskLiveQueryViews}, // Former name, kept for existing diagnostic scripts.
                               {"DISK_PAUSE_BG_WORK", DiskPauseBackgroundWork},
                               {"DISK_RESUME_BG_WORK", DiskResumeBackgroundWork},
                               {"GC_CLEAN_NUMERIC", GCCleanNumeric},
                               {"GC_STOP_SCHEDULE", GCStopFutureRuns},
                               {"GC_CONTINUE_SCHEDULE", GCContinueFutureRuns},
                               {"GC_WAIT_FOR_JOBS", GCWaitForAllJobs},
                               {"GC_THREADS_ALIVE", GCThreadsAlive},
                               {"GIT_SHA", GitSha},
                               {"TTL", ttl},
                               {"TTL_PAUSE", ttlPause},
                               {"TTL_EXPIRE", ttlExpire},
                               {"VECSIM_INFO", VecsimInfo},
                               {"VECSIM_RELABEL_SUPPORTED", VecsimRelabelSupported},
                               {"DELETE_LOCAL_CURSORS", DeleteCursors},
                               {"DELETE_LOCAL_COORD_CURSORS", DeleteCoordCursors},
                               {"DUMP_HNSW", dumpHNSWData},
                               {"SET_MONITOR_EXPIRATION", setMonitorExpiration},
                               {"WORKERS", WorkerThreadsSwitch},
                               {"COORD_THREADS", CoordThreadsSwitch},
                               {"BG_SCAN_CONTROLLER", bgScanController},
                               {"INDEXES", ListIndexesSwitch},
                               {"INFO", IndexObfuscatedInfo},
                               {"GET_HIDE_USER_DATA_FROM_LOGS", getHideUserDataFromLogs},
                               {"HASH_SUBKEY_NOTIFICATIONS", hashSubkeyNotifications},
                               {"FORCE_PLAIN_HASH_NOTIFICATIONS", forcePlainHashNotifications},
                               {"YIELDS_COUNTER", YieldCounter},
                               {"GC_TIMER_ARMS", GCTimerArms},
                               {"GC_TIMER_INFO", GCTimerInfo},
                               {"INDEXER_SLEEP_BEFORE_YIELD_MICROS", IndexerSleepBeforeYieldMicros},
                               {"QUERY_CONTROLLER", queryController},
                               {"DUMP_SCHEMA", DumpSchema},
                               {"VECSIM_MOCK_TIMEOUT", VecSimMockTimeout},
                               {"MEMORY_PRESSURE", MemoryPressure},
                               {"FORCE_TIMEOUT", ForceTimeout},
                               {"MOCK_REVALIDATE_TIMEOUT", MockRevalidateTimeout},
                               {"GET_MAX_DOC_ID", GetMaxDocId},
                               {"DUMP_DELETED_IDS", DumpDeletedIds},
                               {"NUMERIC_BUCKET_MAP", NumericBucketMap},
                               {"DISK_STATS", DiskStats},
                               {"DISK_IO_CONTROL", DiskIOControl},
                               {"REGISTER_TEST_SCORERS", RegisterTestScorers},
                               {"SET_MAX_INDEXES", SetMaxIndexes},
                               /**
                                * The following commands are for debugging distributed search/aggregation.
                                */
                               {"FT.AGGREGATE", DistAggregateCommand_DebugWrapper},
                               {"_FT.AGGREGATE", RSAggregateCommandShard}, // internal use only, in SA use FT.AGGREGATE
                               {"FT.SEARCH", DistSearchCommand_DebugWrapper},
                               {"_FT.SEARCH", RSSearchCommandShard}, // internal use only, in SA use FT.SEARCH
                               {"FT.HYBRID", HybridCommand_DebugWrapper},
                               {"_FT.HYBRID", RSShardedHybridCommand_Debug},
                               {"FT.PROFILE", ProfileCommandCommand_DebugWrapper},
                               {"_FT.PROFILE", RSProfileCommandShard},
                               /* IMPORTANT NOTE: Every debug command starts with
                                * checking if redis allows this context to execute
                                * debug commands by calling `debugCommandsEnabled(ctx)`.
                                * If you add a new debug command, make sure to add it.
                               */
                               {NULL, NULL}};

#ifdef ENABLE_ASSERT
// Debug commands only available with ENABLE_ASSERT (debug/test builds)
// Add new assert-only commands to this array instead of hard-coding #ifdef blocks
static DebugCommandType assertOnlyCommands[] = {
    {"SYNC_POINT", syncPoint},
    {"BG_PENDING_REPLIES", bgPendingReplies},
    {"IO_RUNTIME_PENDING_REQUESTS", ioRuntimePendingRequests},
    {"SEND_ERROR", sendError},
    {"REPL_COMPACTION_COORDINATOR", replCompactionCoordinator},
    {NULL, NULL}};
#endif

int DebugHelpCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
  size_t len = 0;
  for (DebugCommandType *c = &commands[0]; c->name != NULL; c++) {
    RedisModule_ReplyWithCString(ctx, c->name);
    ++len;
  }
  for (size_t i = 0; coordCommandsNames[i]; i++) {
    RedisModule_ReplyWithCString(ctx, coordCommandsNames[i]);
    ++len;
  }
#ifdef ENABLE_ASSERT
  for (DebugCommandType *c = &assertOnlyCommands[0]; c->name != NULL; c++) {
    RedisModule_ReplyWithCString(ctx, c->name);
    ++len;
  }
#endif
  RedisModule_ReplySetArrayLength(ctx, len);
  return REDISMODULE_OK;
}

int RegisterDebugCommands(RedisModuleCommand *debugCommand) {
  for (DebugCommandType *c = &commands[0]; c->name != NULL; c++) {
    int rc = RedisModule_CreateSubcommand(debugCommand, c->name, c->callback,
              RS_IsEnterpriseServer() ? "readonly " CMD_PROXY_FILTERED : "readonly",
              RS_DEBUG_FLAGS);
    if (rc != REDISMODULE_OK) return rc;
  }
#ifdef ENABLE_ASSERT
  for (DebugCommandType *c = &assertOnlyCommands[0]; c->name != NULL; c++) {
    int rc = RedisModule_CreateSubcommand(debugCommand, c->name, c->callback,
              RS_IsEnterpriseServer() ? "readonly " CMD_PROXY_FILTERED : "readonly",
              RS_DEBUG_FLAGS);
    if (rc != REDISMODULE_OK) return rc;
  }
#endif
  return RedisModule_CreateSubcommand(debugCommand, "HELP", DebugHelpCommand,
          RS_IsEnterpriseServer() ? "readonly " CMD_PROXY_FILTERED : "readonly",
          RS_DEBUG_FLAGS);
}

#if (defined(DEBUG) || defined(_DEBUG)) && !defined(NDEBUG)
#include "readies/cetara/diag/gdb.c"
#endif
