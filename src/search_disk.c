/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "search_disk.h"
#include "search_disk_api.h"
#include "slot_cleanup.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "config.h"
#include "spec.h"
#include "tag_index.h"
#include "compound_field_index_ffi.h"
#include "nested_field.h"
#include "indexes.h"
#include "query_term_ffi.h"
#include "sorting_vector_ffi.h"
#include "redismodule.h"
#include "hiredis/sds.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "util/dict/dict.h"
#include "util/references.h"

struct timespec;

RedisSearchDiskAPI *disk = NULL;
RedisSearchDisk *disk_db = NULL;

static size_t diskMemoryLimitBytes = 0;

// Orders SearchDisk_CloseIndex against SearchDisk_Close. A close that can run on any thread (the
// last reference of a dropped index may be released by a worker) takes it shared, so closes stay
// parallel; closing the shared context takes it exclusive, so no index is mid-close when the
// context goes away and none starts after.
static pthread_rwlock_t diskLifetimeLock_g = PTHREAD_RWLOCK_INITIALIZER;

// Index handles that SearchDisk_CloseIndex could not close because the disk context was already
// closed. Kept in a global only so that they stay reachable and leak checkers (LeakSanitizer,
// valgrind) do not report an intentional leak at exit.
static pthread_mutex_t leakedDiskIndexesLock_g = PTHREAD_MUTEX_INITIALIZER;
static RedisSearchDiskIndexSpec **leakedDiskIndexes_g = NULL;
static size_t leakedDiskIndexesLen_g = 0;

static void SearchDisk_KeepLeakedIndexReachable(RedisSearchDiskIndexSpec *index) {
  pthread_mutex_lock(&leakedDiskIndexesLock_g);
  RedisSearchDiskIndexSpec **grown =
      rm_realloc(leakedDiskIndexes_g, (leakedDiskIndexesLen_g + 1) * sizeof(*grown));
  leakedDiskIndexes_g = grown;
  leakedDiskIndexes_g[leakedDiskIndexesLen_g++] = index;
  pthread_mutex_unlock(&leakedDiskIndexesLock_g);
}

// Whether the backend supports async I/O, copied from the backend by SearchDisk_CacheAsyncIOSupport.
static _Atomic bool asyncIOSupported_g = false;

static size_t SearchDisk_CountDiskIndexes(bool includeStaged) {
  if (!specDict_g) {
    return 0;
  }

  size_t count = 0;
  dictIterator *iterator = dictGetIterator(specDict_g);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iterator))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *spec = StrongRef_Get(spec_ref);
    if (spec && (spec->diskRegistered || (includeStaged && spec->pendingDiskRdbState))) {
      ++count;
    }
  }
  dictReleaseIterator(iterator);
  return count;
}

static size_t SearchDisk_RegisteredIndexCount(void) {
  return SearchDisk_CountDiskIndexes(false);
}

// Sets `*count` to the number of disk indexes whose write-buffer budgets fit the Search disk
// maximum memory. Returns false, and sets nothing, if the memory configuration is invalid.
static bool SearchDisk_MaxIndexCount(size_t *count) {
  const size_t percentage = RSGlobalConfig.diskMaxMemoryPercentage;
  if (diskMemoryLimitBytes == 0 || percentage == 0 || percentage > 100) {
    return false;
  }
  const size_t maximumMemory =
      (diskMemoryLimitBytes / 100) * percentage + ((diskMemoryLimitBytes % 100) * percentage) / 100;
  *count = maximumMemory / ((size_t)DISK_WBM_BUDGET_PER_INDEX_MB * 1024 * 1024);
  return true;
}

static bool SearchDisk_HasMemoryForIndexCount(size_t count, bool restoring, QueryError *status) {
  size_t maxCount;
  if (!SearchDisk_MaxIndexCount(&maxCount)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_DISK_CREATION,
                        restoring
                            ? "Cannot restore disk index: invalid Search disk memory configuration"
                            : "Cannot create disk index: invalid Search disk memory configuration");
    return false;
  }
  if (count > maxCount) {
    QueryError_SetError(
        status, QUERY_ERROR_CODE_DISK_CREATION,
        restoring
            ? "Cannot restore disk index: write-buffer budget exceeds Search disk maximum memory; "
              "raise search-disk-buffer-cache-percentage or reduce the number of indexes"
            : "Cannot create disk index: write-buffer budget exceeds Search disk maximum memory; "
              "raise search-disk-buffer-cache-percentage or reduce the number of indexes");
    return false;
  }
  return true;
}

bool SearchDisk_CanRestoreIndex(QueryError *status) {
  RS_ASSERT(status);
  const size_t total = SearchDisk_CountDiskIndexes(true) + 1;
  if (!SearchDisk_HasMemoryForIndexCount(total, true, status)) {
    return false;
  }
  RS_ASSERT(disk && disk_db && disk->basic.reserveRestoreOpenFiles);
  const size_t unopened = total - SearchDisk_RegisteredIndexCount();
  if (!disk->basic.reserveRestoreOpenFiles(disk_db, unopened)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_DISK_CREATION,
                        "Cannot restore disk index: not enough file descriptors available; "
                        "lower search-disk-sst-reader-pool-size or reduce the number of indexes");
    return false;
  }
  return true;
}

bool SearchDisk_CanCreateIndex(QueryError *status) {
  RS_ASSERT(status);
  if (!SearchDisk_HasMemoryForIndexCount(SearchDisk_RegisteredIndexCount() + 1, false, status)) {
    return false;
  }

  RS_ASSERT(disk && disk_db && disk->basic.reserveOpenFiles);
  if (!disk->basic.reserveOpenFiles(disk_db)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_DISK_CREATION,
                        "Cannot create disk index: not enough file descriptors available; "
                        "lower search-disk-sst-reader-pool-size or reduce the number of indexes");
    return false;
  }
  return true;
}

void SearchDisk_ReleaseCreateFailure(void) {
  RS_ASSERT(disk && disk_db && disk->basic.releaseOpenFiles);
  disk->basic.releaseOpenFiles(disk_db);
}

// Global flag to control async I/O (enabled by default, can be toggled via debug command)
static bool asyncIOEnabled = true;

// Throttle callbacks for vector disk tiered indexes
static int VecSim_EnableThrottle(void);
static int VecSim_DisableThrottle(void);


// Weak default implementations for when disk API is not available
__attribute__((weak))
bool SearchDisk_HasAPI() {
  return false;
}

__attribute__((weak))
RedisSearchDiskAPI *SearchDisk_GetAPI() {
  return NULL;
}

__attribute__((weak))
void SearchDisk_SetAPI() {
  // Default to no implementation. SearchEnterprise should implement this to correctly set globals
  // of API implementations. Eg setting the `SEARCH_ENTERPRISE_ITERATORS` Rust global to allow
  // the iterators to access the enterprise iterator implementations.
  return;
}

__attribute__((weak))
void VecSimDisk_AcquireConsistencyLock(void) {}

__attribute__((weak))
void VecSimDisk_ReleaseConsistencyLock(void) {}

__attribute__((weak))
void SearchDisk_DebugCoordinatorArmPause(int site, bool armed) {}

__attribute__((weak))
void SearchDisk_DebugCoordinatorSetWake(int trigger, int target) {}

__attribute__((weak))
void SearchDisk_DebugCoordinatorRelease(int site) {}

__attribute__((weak))
unsigned int SearchDisk_DebugCoordinatorReached(int site) {
  return 0;
}

__attribute__((weak))
void SearchDisk_DebugResetCompactionController(void) {}

bool SearchDisk_Initialize(RedisModuleCtx *ctx) {
  if (!SearchDisk_HasAPI()) {
    RedisModule_Log(ctx, "notice", "RediSearch_Disk API not available");
    return false;
  }

  long long configured_memory_limit = getRedisConfigNumeric(ctx, "bigredis-max-ram", 0);
  diskMemoryLimitBytes = (size_t)configured_memory_limit;

  disk = SearchDisk_GetAPI();
  if (!disk) {
    RedisModule_Log(ctx, "warning", "RediSearch disk API disabled");
    return false;
  }
  SearchDisk_SetAPI();
  RedisModule_Log(ctx, "warning", "RediSearch disk API enabled");

  // Set throttle callbacks for vector disk tiered indexes
  RS_ASSERT(disk->basic.setThrottleCallbacks);
  disk->basic.setThrottleCallbacks(VecSim_EnableThrottle, VecSim_DisableThrottle);

  SearchDiskResourceConfig resource_config = {
    .memoryLimitBytes = diskMemoryLimitBytes,
    .maxMemoryPercentage = RSGlobalConfig.diskMaxMemoryPercentage,
    .sstReaderPoolSize = (size_t)RSGlobalConfig.diskSstReaderPoolSize,
  };
  disk_db = disk->basic.open(ctx, &resource_config, RSGlobalConfig.hideUserDataFromLog,
                             RSGlobalConfig.diskDropReadCache, RSGlobalConfig.diskUseDirectReads,
                             RSGlobalConfig.diskStatistics);
  if (!disk_db) {
    RedisModule_Log(ctx, "warning", "Search Disk is enabled but could not be initialized");
    return false;
  }
  SearchDisk_CacheAsyncIOSupport();

  // Register BigModule callbacks for disk usage reporting
  if (!SearchDisk_RegisterBigModuleCallbacks(ctx)) {
    RedisModule_Log(ctx, "warning", "Failed to register BigModule callbacks for disk usage reporting");
    SearchDisk_Close(ctx);
    return false;
  }
  SlotCleanup_StartDiskJobs();
  return true;
}

bool SearchDisk_IsInitialized() {
  return disk_db != NULL;
}

static size_t getDiskUsageCallback(void) {
  return disk_db ? disk->metrics.getCachedTotalDiskUsage(disk_db) : 0;
}

bool SearchDisk_RegisterBigModuleCallbacks(RedisModuleCtx *ctx) {
  if (!RedisModule_BigModuleRegister) return false;
  RedisModuleBigCallbacks callbacks = {.version = REDISMODULE_BIG_CALLBACKS_VERSION, .getDiskUsage = getDiskUsageCallback};
  if (RedisModule_BigModuleRegister(ctx, &callbacks) != REDISMODULE_OK) return false;
  return true;
}

void SearchDisk_StopMetrics(void) {
  if (disk && disk_db) disk->metrics.stopMetrics(disk_db);
}

void SearchDisk_Close(RedisModuleCtx *ctx) {
  if (disk && disk_db) {
    if (SearchDisk_IsEnabled()) {
      SlotCleanup_StopDiskJobs();
    }
    SearchDisk_StopMetrics();
    pthread_rwlock_wrlock(&diskLifetimeLock_g);
    RedisSearchDisk *closing = disk_db;
    disk_db = NULL;
    atomic_store(&asyncIOSupported_g, false);
    diskMemoryLimitBytes = 0;
    pthread_rwlock_unlock(&diskLifetimeLock_g);
    // Closing the context can drain the clean pool. An index teardown on that pool
    // must be able to acquire the read lock and see that the context is detached.
    disk->basic.close(ctx, closing);
  }
}

// Seeding precedes registry insertion; only visible indexes contribute to quota accounting.
void SearchDisk_ActivateUsage(IndexSpec *spec) {
  if (disk_db && spec && spec->diskSpec) {
    RS_ASSERT(specDict_g && StrongRef_Get((StrongRef){dictFetchValue(specDict_g, spec->specName)}) == spec);
    disk->metrics.activateTarget(spec->diskSpec);
  }
}

static void *Compaction_BeginUpdate(void *private_data) {
  IndexSpec *sp = private_data;
  RS_ASSERT(sp);
  IndexSpec_AcquireWriteLock(sp);
  return sp;
}

static bool Compaction_DecrementTrieTermCount(void *update_ctx, const char *term, size_t term_len,
                                              size_t doc_count_decrement) {
    IndexSpec *sp = update_ctx;
    RS_ASSERT(sp);

    return IndexSpec_DecrementTrieTermCount(sp, term, term_len, doc_count_decrement);
}

static void Compaction_DecrementNumTerms(void *update_ctx, uint64_t num_terms_removed) {
    IndexSpec *sp = update_ctx;
    RS_ASSERT(sp);

    IndexSpec_DecrementNumTerms(sp, num_terms_removed);
}

static bool Compaction_DecrementTagValueCount(void *update_ctx, t_fieldIndex field_index,
                                              const char *tag, size_t tag_len, size_t count) {
  IndexSpec *sp = update_ctx;
  RS_ASSERT(sp && sp->diskSpec && field_index < sp->numFields);
  FieldSpec *fs = &sp->fields[field_index];
  if (FIELD_IS(fs, INDEXFLD_T_NESTED)) {
    // The key holds the terminal's routing values and the tag, as ingest staged it.
    return CompoundFieldIndex_DecrementDiskTag(fs->nestedOpts.compoundIndex, tag, tag_len, count);
  }
  TagIndex *idx = TagIndex_Open(fs);
  RS_ASSERT(idx);
  return TagIndex_DecrementValueCount(idx, tag, tag_len, count);
}

static void Compaction_MarkNestedNumericTerminalDrained(void *update_ctx, t_fieldIndex field_index,
                                                        uint64_t terminal_id) {
  IndexSpec *sp = update_ctx;
  RS_ASSERT(sp && sp->diskSpec && field_index < sp->numFields);
  FieldSpec *fs = &sp->fields[field_index];
  RS_ASSERT(FIELD_IS(fs, INDEXFLD_T_NESTED) && fs->nestedOpts.compoundIndex &&
            FieldSpec_NestedTerminalKind(fs) == NestedTerminalKind_Numeric);
  CompoundFieldIndex_MarkNumericTerminalDrained(fs->nestedOpts.compoundIndex, terminal_id);
}

static void Compaction_EndUpdate(void *update_ctx) {
    IndexSpec *sp = update_ctx;
    RS_ASSERT(sp);

    IndexSpec_ReleaseWriteLock(sp);
}

// Built once per IndexSpec at openIndexSpec time and copied into the Rust
// IndexSpec's compaction listener; the C-side struct itself does not need to
// outlive the openIndexSpec call.
//
// The debug/test-only compaction sync points are deliberately absent: the Rust
// disk layer parks on them via `SyncPoint_Wait` directly, gated to the
// `enable-assert` cargo feature, so they cost nothing here in any build.
static SearchDiskCompactionCallbacks SearchDisk_CompactionCallbacks(void) {
  return (SearchDiskCompactionCallbacks){
      .beginUpdate = Compaction_BeginUpdate,
      .decrementTrieTermCount = Compaction_DecrementTrieTermCount,
      .decrementNumTerms = Compaction_DecrementNumTerms,
      .decrementTagValueCount = Compaction_DecrementTagValueCount,
      .markNestedNumericTerminalDrained = Compaction_MarkNestedNumericTerminalDrained,
      .endUpdate = Compaction_EndUpdate,
  };
}

// Basic API wrappers
static void SearchDisk_CompleteLogicalOpen(RedisSearchDiskIndexSpec *result, IndexSpec *spec) {
  if (result) {
    // Open atomically registers with BigModule, so the spec needs a
    // matching SearchDisk_CloseIndexOnMainThread before SearchDisk_CloseIndex.
    spec->diskRegistered = true;
  }
}
static SearchDiskField *SearchDisk_DescribeFields(const IndexSpec *sp) {
  SearchDiskField *fields = sp->numFields ? rm_calloc(sp->numFields, sizeof(*fields)) : NULL;
  for (size_t i = 0; i < sp->numFields; ++i) {
    const FieldSpec *fs = sp->fields + i;
    fields[i] = (SearchDiskField){
        .fieldIndex = fs->index,
        .types = fs->types,
        .indexMissing = FieldSpec_IndexesMissing(fs),
    };
    if (FIELD_IS(fs, INDEXFLD_T_VECTOR)) {
      fields[i].fieldName = HiddenString_GetUnsafe(fs->fieldName, &fields[i].fieldNameLen);
      fields[i].vectorParams = &fs->vectorOpts.vecSimParams;
    }
  }
  return fields;
}

static void SearchDisk_CheckOpenResult(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *result) {
  if (!result && (RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_REPLICATED)) {
    RedisModule_Log(ctx, "warning", "Disk index open failed during replication; aborting");
    abort();
  }
}

RedisSearchDiskIndexSpec *SearchDisk_OpenIndex(RedisModuleCtx *ctx, const HiddenString *indexName,
                                               const char *obfuscatedName, DocumentType type,
                                               bool deleteBeforeOpen, IndexSpec *c_index_spec,
                                               QueryError *status) {
  RS_ASSERT(disk_db && c_index_spec);
  SearchDiskField *fields = SearchDisk_DescribeFields(c_index_spec);
  SearchDiskCompactionCallbacks callbacks = SearchDisk_CompactionCallbacks();
  RedisSearchDiskIndexSpec *result = disk->basic.openIndexSpec(
      ctx, disk_db, indexName, obfuscatedName, strlen(obfuscatedName), c_index_spec->specId, type, deleteBeforeOpen,
      c_index_spec->flags, fields, c_index_spec->numFields, &callbacks, c_index_spec, status);
  rm_free(fields);
  SearchDisk_CompleteLogicalOpen(result, c_index_spec);
  SearchDisk_CheckOpenResult(ctx, result);
  return result;
}

ResultProcessor *SearchDisk_NewAsyncLoaderResultProcessor(RedisSearchCtx *sctx, uint32_t reqflags,
                                                          RLookup *lk, const RLookupKey **keys,
                                                          size_t nkeys, uint32_t *outStateFlags) {
    return disk->basic.newAsyncLoaderResultProcessor(sctx, reqflags, lk, keys, nkeys,
                                                     outStateFlags);
}

void SearchDisk_AsyncLoader_SetSyncCtx(ResultProcessor *rp, QueryRequest *request) {
    RS_ASSERT(disk);
    disk->basic.asyncLoaderSetSyncCtx(rp, request);
}

uint64_t SearchDisk_AsyncLoader_GetAsyncWaitTime(ResultProcessor *rp) {
    RS_ASSERT(disk);
    return disk->basic.asyncLoaderGetAsyncWaitTime(rp);
}

void SearchDisk_UpdateLogObfuscation() {
    if (disk && disk_db) {
        disk->basic.setLogObfuscation(disk_db, RSGlobalConfig.hideUserDataFromLog);
    }
}

void SearchDisk_MarkIndexForDeletion(RedisSearchDiskIndexSpec *index) {
    RS_ASSERT(disk_db);
    disk->index.markToBeDeleted(index);
}

void SearchDisk_CloseIndexOnMainThread(RedisModuleCtx *ctx, IndexSpec *spec) {
  RS_ASSERT(disk_db && spec && spec->diskSpec && ctx);
  if (!spec->diskRegistered) {
    return;
  }
  disk->basic.closeIndexOnMainThread(ctx, disk_db, spec->diskSpec);
  spec->diskRegistered = false;
}

void SearchDisk_CloseSpec(RedisModuleCtx *ctx, IndexSpec *spec, bool markForDeletion) {
  if (!spec->diskSpec) {
    return;
  }
  SearchDisk_CloseIndexOnMainThread(ctx, spec);
  if (markForDeletion) {
    SearchDisk_MarkIndexForDeletion(spec->diskSpec);
  }
}

bool SearchDisk_CloseIndex(RedisSearchDiskIndexSpec *index) {
  RS_ASSERT(index);
  pthread_rwlock_rdlock(&diskLifetimeLock_g);
  if (!disk_db) {
    pthread_rwlock_unlock(&diskLifetimeLock_g);
    SearchDisk_KeepLeakedIndexReachable(index);
    RedisModule_Log(RSDummyContext, "notice",
                    "Skipped closing a disk index released after the disk context was closed");
    return false;
  }
  disk->basic.closeIndexSpec(disk_db, index);
  pthread_rwlock_unlock(&diskLifetimeLock_g);
  return true;
}

void SearchDisk_IndexSpecRdbSave(RedisModuleIO *rdb, RedisSearchDiskIndexSpec *index) {
  RS_ASSERT(disk && index);
  disk->basic.indexSpecRdbSave(rdb, index);
}

RedisSearchDiskRdbState* SearchDisk_LoadRdbToTempObject(RedisModuleIO *rdb) {
  RS_ASSERT(disk);
  return disk->basic.loadRdbToTempObject(rdb);
}

RedisSearchDiskIndexSpec *SearchDisk_OpenIndexWithRdbState(
    RedisModuleCtx *ctx, const HiddenString *indexName, const char *obfuscatedName,
    DocumentType type, RedisSearchDiskRdbState *rdbState, IndexSpec *c_index_spec) {
  RS_ASSERT(disk && disk_db && indexName && rdbState && c_index_spec);
  SearchDiskField *fields = SearchDisk_DescribeFields(c_index_spec);
  SearchDiskCompactionCallbacks callbacks = SearchDisk_CompactionCallbacks();
  RedisSearchDiskIndexSpec *result = disk->basic.openIndexSpecWithRdbState(
      ctx, disk_db, indexName, obfuscatedName, strlen(obfuscatedName), c_index_spec->specId, type, rdbState,
      c_index_spec->flags, fields, c_index_spec->numFields, &callbacks, c_index_spec);
  rm_free(fields);
  SearchDisk_CompleteLogicalOpen(result, c_index_spec);
  SearchDisk_CheckOpenResult(ctx, result);
  return result;
}

void SearchDisk_FreeRdbState(RedisSearchDiskRdbState *rdbState) {
  RS_ASSERT(disk);
  disk->basic.freeRdbState(rdbState);
}

// Index API wrappers — thin pass-throughs over the disk-API vtable. The
// `SearchDiskWriteBatchHandle` is the storage-layer batch handle itself; no
// C-side wrapping is needed.

SearchDiskWriteBatchHandle *SearchDisk_CreateWriteBatch(RedisSearchDiskIndexSpec *index) {
    RS_ASSERT(disk && index);
    return disk->index.createWriteBatch(index);
}

bool SearchDisk_CommitWriteBatch(SearchDiskWriteBatchHandle *batch) {
    RS_ASSERT(disk && batch);
    return disk->index.commitWriteBatch(batch);
}

void SearchDisk_AbortWriteBatch(SearchDiskWriteBatchHandle *batch) {
    RS_ASSERT(disk && batch);
    disk->index.abortWriteBatch(batch);
}

void SearchDisk_FreeWriteBatch(SearchDiskWriteBatchHandle *batch) {
    // Null-safe so AddDocumentCtx_Free can call unconditionally — including
    // in memory-mode contexts where the disk module isn't loaded and no batch
    // was ever created.
    if (!batch) return;
    RS_ASSERT(disk);
    disk->index.freeWriteBatch(batch);
}

bool SearchDisk_IndexTerm(RedisSearchDiskIndexSpec *index, SearchDiskWriteBatchHandle *batch,
                          const char *term, size_t termLen, t_docId docId, t_fieldMask fieldMask,
                          uint32_t freq, SearchDiskDocStats docStats, const uint8_t *offsets,
                          size_t offsetsLen) {
  RS_ASSERT(disk && index && batch);
  return disk->index.indexTerm(index, batch, term, termLen, docId, fieldMask, freq, docStats,
                               offsets, offsetsLen);
}

double SearchDisk_GetMaxDocScore(RedisSearchDiskIndexSpec *index) {
  RS_ASSERT(disk && index);
  return disk->index.maxDocScore(index);
}

bool SearchDisk_IndexTags(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index, SearchDiskWriteBatchHandle *batch, const char **values, size_t numValues, t_docId docId, t_fieldIndex fieldIndex) {
    RS_ASSERT(disk && index && batch);
    return disk->index.indexTags(ctx, index, batch, values, numValues, docId, fieldIndex);
}

bool SearchDisk_IndexMissingFields(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                                   SearchDiskWriteBatchHandle *batch, const t_fieldIndex *fields,
                                   size_t numFields, t_docId docId) {
  RS_ASSERT(disk && index && batch && (fields || numFields == 0));
  return disk->index.indexMissingFields(ctx, index, batch, fields, numFields, docId);
}

QueryIterator *SearchDisk_NewMissingIterator(RedisSearchDiskIndexSpec *index,
                                             const RedisSearchCtx *sctx, t_fieldIndex fieldIndex,
                                             QueryError *status) {
  RS_ASSERT(disk && index && sctx && sctx->diskQueryView);
  return disk->index.newMissingIterator(index, fieldIndex, sctx->diskQueryView, status);
}

bool SearchDisk_IndexNumerics(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                              SearchDiskWriteBatchHandle *batch, const double *values,
                              size_t numValues, t_docId docId, t_fieldIndex fieldIndex,
                              FieldType fieldType) {
  RS_ASSERT(disk && index && batch && (values || numValues == 0));
  RS_ASSERT(fieldType == INDEXFLD_T_NUMERIC || fieldType == INDEXFLD_T_GEO);
  return disk->index.indexNumerics(ctx, index, batch, values, numValues, docId, fieldIndex,
                                   fieldType);
}

bool SearchDisk_IndexTagsWithLengths(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                                     SearchDiskWriteBatchHandle *batch, const char *const *values,
                                     const size_t *lengths, size_t numValues, t_docId docId,
                                     t_fieldIndex fieldIndex, size_t levels) {
  RS_ASSERT(disk && index && batch && levels > 0);
  return disk->index.indexTagsWithLengths(ctx, index, batch, values, lengths, numValues, docId,
                                          fieldIndex, levels);
}

bool SearchDisk_IndexNestedNumerics(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                                    SearchDiskWriteBatchHandle *batch, const double *values,
                                    size_t numValues, t_docId docId, t_fieldIndex fieldIndex,
                                    uint64_t terminalId) {
  RS_ASSERT(disk && index && batch && (values || numValues == 0));
  return disk->index.indexNestedNumerics(ctx, index, batch, values, numValues, docId, fieldIndex,
                                         terminalId);
}

bool SearchDisk_DropNestedNumericTerminal(RedisSearchDiskIndexSpec *index, t_fieldIndex fieldIndex,
                                          uint64_t terminalId) {
  RS_ASSERT(disk && index);
  return disk->index.dropNestedNumericTerminal(index, fieldIndex, terminalId);
}

QueryIterator* SearchDisk_NewTermIterator(RedisSearchDiskIndexSpec *index, const RedisSearchCtx *sctx, RSToken *tok, int tokenId, t_fieldMask fieldMask, double weight, size_t numDocs, double idf, double bm25_idf, bool needsOffsets, QueryError *status) {
    RS_ASSERT(disk && index && sctx && sctx->diskQueryView && tok);
    RSQueryTerm *term = NewQueryTerm(tok, tokenId);
    QueryTerm_SetIDFs(term, idf, bm25_idf);
    // Ownership of `term` is transferred to Rust, which handles cleanup on all paths
    return disk->index.newTermIterator(index, term, fieldMask, weight, numDocs, needsOffsets, sctx->diskQueryView, status);
}

QueryIterator* SearchDisk_NewTagIterator(RedisSearchDiskIndexSpec *index, const RedisSearchCtx *sctx, const RSToken *tok, int yieldRequestIdx, int yieldTagTermValueIdx, t_fieldIndex fieldIndex, double weight, size_t numDocs, QueryError *status) {
    RS_ASSERT(disk && index && sctx && sctx->diskQueryView && tok);
    return disk->index.newTagIterator(index, tok, yieldRequestIdx, yieldTagTermValueIdx, fieldIndex, weight, numDocs, sctx->diskQueryView, status);
}

QueryIterator *SearchDisk_NewNestedTagIterator(RedisSearchDiskIndexSpec *index,
                                               const RedisSearchCtx *sctx, const RSToken *tok,
                                               int yieldRequestIdx, int yieldTagTermValueIdx,
                                               t_fieldIndex fieldIndex, size_t levels,
                                               double weight, size_t numDocs, QueryError *status) {
  RS_ASSERT(disk && index && sctx && sctx->diskQueryView && tok && levels > 0);
  return disk->index.newNestedTagIterator(index, tok, yieldRequestIdx, yieldTagTermValueIdx,
                                          fieldIndex, levels, weight, numDocs, sctx->diskQueryView,
                                          status);
}

// Read views pin storage resources until freed, so tests need to see whether any outlived their query.
static atomic_size_t liveQueryViews = 0;

RedisSearchDiskQueryView* SearchDisk_CreateQueryView(RedisSearchDiskIndexSpec *index) {
    RS_ASSERT(disk && index);
    RedisSearchDiskQueryView *view = disk->index.createQueryView(index);
    if (view) {
        atomic_fetch_add(&liveQueryViews, 1);
    }
    return view;
}

void SearchDisk_FreeQueryView(RedisSearchDiskQueryView *view) {
    if (!view) {
        return;
    }
    RS_ASSERT(disk);
    disk->index.freeQueryView(view);
    const size_t prev = atomic_fetch_sub(&liveQueryViews, 1);
    RS_ASSERT(prev > 0);
}

size_t SearchDisk_GetLiveQueryViewCount(void) {
    return atomic_load(&liveQueryViews);
}

bool SearchDisk_GCL0Pressure(RedisSearchDiskIndexSpec *index) {
  RS_ASSERT(disk && index);
  return disk->index.gcL0Pressure(index);
}

DiskGCRunResult SearchDisk_RunGC(RedisSearchDiskIndexSpec *index, DiskGCRunStats *stats) {
    RS_ASSERT(disk && index && stats);
    return disk->index.runGC(index, stats);
}

t_docId SearchDisk_PutDocument(RedisSearchDiskIndexSpec *handle, SearchDiskWriteBatchHandle *batch, const char *key, size_t keyLen, float score, uint32_t flags, uint32_t maxTermFreq, uint32_t docLen, uint32_t *oldLen, t_expirationTimePoint documentTtl, t_docId *oldDocId, uint32_t knownOldLen) {
    RS_ASSERT(disk && handle && batch);
    return disk->docTable.putDocument(handle, batch, key, keyLen, score, flags, maxTermFreq, docLen, oldLen, documentTtl, oldDocId, knownOldLen);
}

bool SearchDisk_GetDocumentMetadata(RedisSearchDiskIndexSpec *handle, const RedisSearchCtx *sctx, t_docId docId, RSDocumentMetadata *dmd, struct timespec *current_time, DiskReadFailureReason *failure_reason) {
    RS_ASSERT(disk && handle);
    RedisSearchDiskQueryView *view = sctx ? sctx->diskQueryView : NULL;
    // TODO: disk DMDs leave `slot` unset, since disk mode supports neither ASM nor SFLUSH. Whoever
    // adds them must decide how to provide it (stored on disk, or computed from the key).
    DiskReadFailureReason ignored = DISK_READ_ERROR;
    if (!failure_reason) failure_reason = &ignored;
    return disk->docTable.getDocumentMetadata(handle, docId, dmd, &sdsnewlen, current_time, view, failure_reason);
}

bool SearchDisk_DocIdDeleted(RedisSearchDiskIndexSpec *handle, t_docId docId) {
    RS_ASSERT(disk && handle);
    return disk->docTable.isDocIdDeleted(handle, docId);
}

t_docId SearchDisk_GetMaxDocId(RedisSearchDiskIndexSpec *handle) {
    RS_ASSERT(disk && handle);
    return disk->docTable.getMaxDocId(handle);
}

uint64_t SearchDisk_GetDeletedIdsCount(RedisSearchDiskIndexSpec *handle) {
    RS_ASSERT(disk && handle);
    return disk->docTable.getDeletedIdsCount(handle);
}

size_t SearchDisk_GetDeletedIds(RedisSearchDiskIndexSpec *handle, t_docId *buffer, size_t buffer_size) {
    RS_ASSERT(disk && handle);
    return disk->docTable.getDeletedIds(handle, buffer, buffer_size);
}

char *SearchDisk_DebugDiskStats(RedisSearchDiskIndexSpec *handle, bool withStatistics) {
  RS_ASSERT(disk && disk_db && handle);
  return disk->metrics.debugDiskStats(disk_db, handle, withStatistics, &sdsnewlen);
}

char *SearchDisk_DebugDumpNumericBucketMap(RedisSearchDiskIndexSpec *handle, t_fieldIndex fieldIndex) {
    RS_ASSERT(disk && handle);
    return disk->index.debugDumpNumericBucketMap(handle, fieldIndex, &sdsnewlen);
}

bool SearchDisk_ReplaceKey(RedisSearchDiskIndexSpec *handle, t_docId docId, const char *newKey, size_t newKeyLen) {
    RS_ASSERT(disk && handle);
    return disk->docTable.replaceKey(handle, docId, newKey, newKeyLen);
}

RedisSearchDiskAsyncReadPool SearchDisk_CreateAsyncReadPool(RedisSearchDiskIndexSpec *handle, const RedisSearchCtx *sctx, uint16_t max_concurrent, bool isProfiled) {
    RS_ASSERT(disk && handle);
    RedisSearchDiskQueryView *view = sctx ? sctx->diskQueryView : NULL;
    return disk->docTable.createAsyncReadPool(handle, max_concurrent, view, isProfiled);
}

bool SearchDisk_AddAsyncRead(RedisSearchDiskAsyncReadPool pool, t_docId docId, uint64_t user_data) {
    RS_ASSERT(disk && pool);
    return disk->docTable.addAsyncRead(pool, docId, user_data);
}

// Callback to allocate a new RSDocumentMetadata with ref_count=1 and keyPtr set
static RSDocumentMetadata* allocateDMD(const void* key_data, size_t key_len) {
    RSDocumentMetadata* dmd = (RSDocumentMetadata *)rm_calloc(1, sizeof(RSDocumentMetadata));
    if (dmd) {
        dmd->sortVector = RSSortingVector_Empty();
        dmd->ref_count = 1;
        dmd->keyPtr = sdsnewlen(key_data, key_len);
    }
    return dmd;
}

uint16_t SearchDisk_PollAsyncReads(RedisSearchDiskAsyncReadPool pool, uint32_t timeout_ms, arrayof(AsyncReadResult) results, arrayof(AsyncReadFailure) failed_reads, const t_expirationTimePoint* expiration_point) {
    RS_ASSERT(disk && pool);
    AsyncPollResult pollResult = disk->docTable.pollAsyncReads(pool, timeout_ms, results, array_cap(results), failed_reads, array_cap(failed_reads), *expiration_point, &allocateDMD);
    array_set_len(results, pollResult.ready_count);
    array_set_len(failed_reads, pollResult.failed_count);
    return pollResult.pending_count;
}

uint64_t SearchDisk_AsyncReadPool_GetAsyncWaitTime(RedisSearchDiskAsyncReadPool pool) {
    RS_ASSERT(disk && pool);
    return disk->docTable.asyncReadPoolGetAsyncWaitTime(pool);
}

void SearchDisk_FreeAsyncReadPool(RedisSearchDiskAsyncReadPool pool) {
    RS_ASSERT(disk);
    if (pool) {
        disk->docTable.freeAsyncReadPool(pool);
    }
}

void SearchDisk_CacheAsyncIOSupport() {
    atomic_store(&asyncIOSupported_g, disk && disk_db && disk->basic.isAsyncIOSupported(disk_db));
}

bool SearchDisk_IsAsyncIOSupported() {
    // Workers call this while shutdown may close the disk context, so it must not touch disk_db.
    return atomic_load(&asyncIOSupported_g);
}

void SearchDisk_SetAsyncIOEnabled(bool enabled) {
    asyncIOEnabled = enabled;
}

bool SearchDisk_GetAsyncIOEnabled() {
    return asyncIOEnabled;
}

bool SearchDisk_DeleteDocumentById(RedisSearchDiskIndexSpec *handle, t_docId docId, const char *key, size_t keyLen) {
    RS_ASSERT(disk && handle);
    return disk->index.deleteDocumentById(handle, docId, key, keyLen);
}

bool SearchDisk_GetDocumentLength(RedisSearchDiskIndexSpec *handle, t_docId docId, uint32_t *docLen) {
    RS_ASSERT(disk && handle);
    return disk->index.getDocumentLength(handle, docId, docLen);
}

bool SearchDisk_CheckEnableConfiguration(RedisModuleCtx *ctx) {
  return getRedisConfigBool(ctx, "bigredis-enabled", false);
}

bool SearchDisk_IsEnabled() {
  return isFlex;
}

bool SearchDisk_IsEnabledForValidation() {
  return isFlex || RSGlobalConfig.simulateInFlex;
}

bool SearchDisk_SupportsMultiValue(FieldType types) {
  return types == INDEXFLD_T_FULLTEXT || types == INDEXFLD_T_TAG || types == INDEXFLD_T_NUMERIC ||
         types == INDEXFLD_T_GEO || types == INDEXFLD_T_VECTOR || types == INDEXFLD_T_NESTED;
}

// Vector API wrappers
bool SearchDisk_SupportsVectorQuantization(VecSimQuantType quantType) {
  if (!disk) {
    return true;
  }
  // An engine without the callback predates TurboQuant.
  if (!disk->vector.supportsQuantization) {
    return !VecSim_IsTurboQuant(quantType);
  }
  return disk->vector.supportsQuantization(quantType);
}

void* SearchDisk_CreateVectorIndex(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index, const VecSimParamsDisk *params) {
    RS_ASSERT(disk && ctx && index && params);
    RS_ASSERT(disk->vector.createVectorIndex);
    return disk->vector.createVectorIndex(ctx, index, params);
}

void SearchDisk_FreeVectorIndex(void *vecIndex) {
    RS_ASSERT(disk);
    // Assert that if vecIndex is not NULL, the free function must be set
    // to avoid silent memory leaks from partially implemented API
    RS_ASSERT(!vecIndex || disk->vector.freeVectorIndex);
    disk->vector.freeVectorIndex(vecIndex);
}

bool SearchDisk_VectorIndexHasData(void *vecIndex, bool takeLocks) {
  RS_ASSERT(disk && vecIndex);
  RS_ASSERT(disk->vector.vectorIndexHasData);
  return disk->vector.vectorIndexHasData(vecIndex, takeLocks);
}

bool SearchDisk_SaveVectorIndexToRDB(void *vecIndex, RedisModuleIO *rdb, bool takeLocks) {
  RS_ASSERT(disk && vecIndex && rdb);
  RS_ASSERT(disk->vector.saveVectorIndexToRDB);
  return disk->vector.saveVectorIndexToRDB(vecIndex, rdb, takeLocks);
}

void* SearchDisk_CreateUnboundVectorIndex(const VecSimParamsDisk *params) {
    RS_ASSERT(disk && params);
    RS_ASSERT(disk->vector.createUnboundVectorIndex);
    return disk->vector.createUnboundVectorIndex(params);
}

bool SearchDisk_LoadVectorIndexFromRDB(void *vecIndex, RedisModuleIO *rdb) {
    RS_ASSERT(disk && vecIndex && rdb);
    RS_ASSERT(disk->vector.loadVectorIndexFromRDB);
    return disk->vector.loadVectorIndexFromRDB(vecIndex, rdb);
}

bool SearchDisk_BindVectorIndexStorage(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                                       void *vecIndex, const VecSimParamsDisk *params) {
    RS_ASSERT(disk && ctx && index && vecIndex && params);
    RS_ASSERT(disk->vector.bindVectorIndexStorage);
    return disk->vector.bindVectorIndexStorage(ctx, index, vecIndex, params);
}

// Module-side mirror of the client-postpone throttle depth we raise: Redis' own counter is
// not queryable through the module API. VecSim_Enable/DisableThrottle are the sole callers of
// RedisModule_Enable/DisablePostponeClients, so this tracks exactly the depth we raised.
static atomic_int vecSimThrottleDepth = 0;

// Throttle callback wrappers for VecSim
static int VecSim_EnableThrottle(void) {
  RS_ASSERT(RedisModule_EnablePostponeClients);
  // Raise the mirror before enabling so it stays >= the real depth.
  atomic_fetch_add(&vecSimThrottleDepth, 1);
  return RedisModule_EnablePostponeClients();  // Always returns OK
}

static int VecSim_DisableThrottle(void) {
  RS_ASSERT(RedisModule_DisablePostponeClients);
  int ret = RedisModule_DisablePostponeClients();
  if (ret == REDISMODULE_ERR) {
      // Disable without a matching enable (a bug): leave the mirror alone so it can't go negative.
      RedisModule_Log(RSDummyContext, "warning",
          "VecSim_DisableThrottle: no matching enable call");
  } else {
      // Lower the mirror only after the real disable succeeded.
      atomic_fetch_sub(&vecSimThrottleDepth, 1);
  }

  return ret;
}

bool SearchDisk_IsVectorWriteThrottling(void) {
  return atomic_load(&vecSimThrottleDepth) > 0;
}

CachedIndexMetrics SearchDisk_CollectInfoIndexMetrics(RedisSearchDiskIndexSpec *index) {
  RS_ASSERT(disk && disk_db && index);
  return disk->metrics.collectInfoIndexMetrics(disk_db, index);
}

uint64_t SearchDisk_CollectIndexMetrics(RedisSearchDiskIndexSpec *index) {
  RS_ASSERT(disk && disk_db && index);
  return disk->metrics.collectIndexMetrics(disk_db, index);
}

uint64_t SearchDisk_GetDocTableTotalMemory(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && disk_db && index);
  return disk->metrics.getDocTableTotalMemory(disk_db, index);
}

uint64_t SearchDisk_GetInvertedIndexTotalMemory(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && disk_db && index);
  return disk->metrics.getInvertedIndexTotalMemory(disk_db, index);
}

uint64_t SearchDisk_GetNumRecords(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && index);
  return disk->metrics.getNumRecords(index);
}

uint64_t SearchDisk_GetInvertedIndexTotalBlocks(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && index);
  return disk->metrics.getInvertedIndexTotalBlocks(index);
}

void SearchDisk_OutputInfoMetrics(RedisModuleInfoCtx *ctx, const IndexInfoTotals *totals) {
  RS_ASSERT(disk && disk_db && ctx && totals);
  disk->metrics.outputInfoMetrics(disk_db, ctx, totals);
}

PerFieldTextDiskMetrics SearchDisk_GetTextFieldMetrics(const RedisSearchDiskIndexSpec *index,
                                                       t_fieldId ftId) {
  RS_ASSERT(disk && index);
  return disk->metrics.getTextFieldMetrics(index, ftId);
}

PerFieldCfDiskMetrics SearchDisk_GetCfFieldMetrics(const RedisSearchDiskIndexSpec* index,
                                                   t_fieldIndex fieldIndex) {
  RS_ASSERT(disk && index);
  return disk->metrics.getCfFieldMetrics(index, fieldIndex);
}

uint64_t SearchDisk_GetDiskUsage(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && index);
  return disk->index.getDiskUsage(index);
}

void SearchDisk_Flush(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && index);
  disk->index.flush(index);
}

void SearchDisk_FlushNoWait(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && index);
  disk->index.flushNoWait(index);
}

bool SearchDisk_CompactNonGcStorage(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && index);
  return disk->index.compactNonGcStorage(index);
}

void SearchDisk_PauseBackgroundWork(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && index);
  disk->index.pauseBackgroundWork(index);
}

void SearchDisk_ContinueBackgroundWork(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && index);
  disk->index.continueBackgroundWork(index);
}

bool SearchDisk_IsBackgroundWorkPaused(RedisSearchDiskIndexSpec* index) {
  RS_ASSERT(disk && index);
  return disk->index.isBackgroundWorkPaused(index);
}

void SearchDisk_OpenConsistencyWindow(IndexSpec *sp) {
  RS_ASSERT(disk && sp && sp->diskSpec);
  // No spec lock taken: being on the main thread is what keeps writes out.
  disk->index.openConsistencyWindow(sp->diskSpec);
}

void SearchDisk_CloseConsistencyWindow(IndexSpec *sp, bool reopenNumericGate) {
  RS_ASSERT(disk && sp && sp->diskSpec);
  disk->index.closeConsistencyWindow(sp->diskSpec, reopenNumericGate);
}

void SearchDisk_UpdateMemoryLimit(size_t memoryLimitBytes) {
  RS_ASSERT(disk && disk_db);
  diskMemoryLimitBytes = memoryLimitBytes;
  if (!disk->basic.updateMemoryLimit(disk_db, diskMemoryLimitBytes,
                                     RSGlobalConfig.diskMaxMemoryPercentage)) {
    RedisModule_Log(RSDummyContext, "warning", "Failed to apply updated disk memory limit");
  }
}

bool SearchDisk_UpdateBufferCachePercentage(const char **reason) {
  RS_ASSERT(disk && disk_db && reason);
  size_t maxCount;
  // A value that the registered indexes do not fit would also fail their restore on the next load.
  if (SearchDisk_MaxIndexCount(&maxCount) && SearchDisk_RegisteredIndexCount() > maxCount) {
    *reason =
        "the write-buffer budgets of the existing disk indexes exceed the Search disk "
        "maximum memory; use a higher value or reduce the number of indexes";
    return false;
  }
  if (!disk->basic.updateMemoryLimit(disk_db, diskMemoryLimitBytes,
                                     RSGlobalConfig.diskMaxMemoryPercentage)) {
    *reason = "the disk backend refused the value; see the log";
    return false;
  }
  return true;
}

bool SearchDisk_RegisterSlotTrim(RedisSearchDiskIndexSpec *index, const SearchDiskSlotRange *ranges,
                                 size_t numRanges, t_docId *maxDocId) {
  RS_ASSERT(disk && disk->slotMigration.registerTrim);
  return disk->slotMigration.registerTrim(index, ranges, numRanges, maxDocId);
}

void SearchDisk_ForEachPendingSlotTrim(RedisSearchDiskIndexSpec *index,
                                       SearchDiskPendingSlotTrimCallback callback, void *ctx) {
  RS_ASSERT(disk && disk->slotMigration.forEachPendingTrim);
  disk->slotMigration.forEachPendingTrim(index, callback, ctx);
}

SearchDiskSlotTrimResult SearchDisk_RunSlotTrimBatch(
    RedisSearchDiskIndexSpec *index, SearchDiskWriteBatchHandle *batch,
    const SearchDiskSlotRange *ranges, size_t numRanges, t_docId maxDocId,
    size_t maxScanned, SearchDiskSlotTrimCallback callback, void *ctx) {
  RS_ASSERT(disk && disk->slotMigration.runTrimBatch);
  return disk->slotMigration.runTrimBatch(index, batch, ranges, numRanges, maxDocId, maxScanned, callback,
                                          ctx);
}
