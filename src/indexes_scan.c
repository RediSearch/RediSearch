/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// indexes_scan.c -- background scanner / reindex subsystem.
//
// Owns the IndexesScanner family, the debug scanner, the reindex thread pool,
// and the full-rescan / legacy-upgrade entry points. A self-contained subsystem
// with a one-directional dependency on the IndexSpec core (spec.h) and a
// data-only read of the global registry (specDict_g, declared in indexes.h).

#include <unistd.h>
#include <sched.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

#include "spec.h"
#include "indexes.h"
#include "indexes_scanner.h"
#include "indexes_scan.h"
#include "indexes_asyncscan.h"
#include "search_disk.h"
#include "document.h"
#include "util/logging.h"
#include "rmutil/rm_assert.h"
#include "trie/trie.h"
#include "rmalloc.h"
#include "config.h"
#include "redis_index.h"
#include "rules.h"
#include "doc_types.h"
#include "debug_commands.h"
#include "util/arr/arr.h"
#include "doc_table.h"
#include "document_rs.h"
#include "field_spec.h"
#include "info/index_error.h"
#include "obfuscation/hidden.h"
#include "search_ctx.h"
#include "thpool/thpool.h"
#include "trie/rune_util.h"
#include "trie/trie_node.h"
#include "util/dict/dict.h"

extern DebugCTX globalDebugCtx;

// Registry globals (data-only dependency): specDict_g/specIdDict_g are defined
// in indexes.c, legacySpecDict in spec.c.
extern dict *specDict_g;
extern dict *specIdDict_g;
extern dict *legacySpecDict;

typedef struct {
  IndexesScanner *scanner;
  arrayof(RedisModuleString *) pendingKeys;
} ScanProcCtx;

// Debug scanner functions
static void DebugIndexes_ScanProc(RedisModuleCtx *ctx, RedisModuleString *keyname,
                                  RedisModuleKey *key, ScanProcCtx *scanCtx);
static void DebugIndexesScanner_pauseCheck(DebugIndexesScanner* dScanner, RedisModuleCtx *ctx, bool pauseField, DebugIndexScannerCode code);

static GilGate reindexGilGate = GIL_GATE_INIT;

// The reindex jobs take the GIL through a gate so ReindexPool_ThreadPoolDestroy can join them.
void ReindexPool_LockGIL(RedisModuleCtx *ctx) {
  GilGate_Lock(&reindexGilGate, ctx);
}

void ReindexPool_UnlockGIL(RedisModuleCtx *ctx) {
  GilGate_Unlock(&reindexGilGate, ctx);
}

// Backoff between checks while a backfill waits for the imports in progress to end.
#define REINDEX_IMPORT_WAIT_US 10000

// The task IDs of the slot-migration imports in progress. Main thread only.
static arrayof(char *) importTasks = NULL;
// The number of entries in importTasks. Written on the main thread, read by reindex threads.
static uint32_t importsInProgress = 0;

static void publishImportsInProgress(void) {
  __atomic_store_n(&importsInProgress, (uint32_t)array_len(importTasks), __ATOMIC_RELEASE);
}

static void forgetImportTask(uint32_t i) {
  rm_free(importTasks[i]);
  array_del_fast(importTasks, i);
}

static int findImportTask(const char *task_id) {
  for (uint32_t i = 0; i < array_len(importTasks); i++) {
    if (!strcmp(importTasks[i], task_id)) {
      return (int)i;
    }
  }
  return -1;
}

void Indexes_OnImportStarted(const char *task_id) {
  if (!importTasks) {
    importTasks = array_new(char *, 1);
  }
  // A replica follows its master's import task, one at a time: a start of another task means the
  // previous one ended while the replica could not hear it, for example during a full sync.
  if (RedisModule_GetContextFlags(RSDummyContext) & REDISMODULE_CTX_FLAGS_SLAVE) {
    while (array_len(importTasks) > 0) {
      forgetImportTask(0);
    }
  }
  if (findImportTask(task_id) < 0) {
    array_append(importTasks, rm_strdup(task_id));
  }
  publishImportsInProgress();
}

void Indexes_OnImportEnded(const char *task_id) {
  // An end with no start in this process, after a restart during an import, releases nothing.
  const int i = importTasks ? findImportTask(task_id) : -1;
  if (i >= 0) {
    forgetImportTask((uint32_t)i);
    publishImportsInProgress();
  }
}

// Logs the task IDs of the imports in progress that the queued scanner will wait for. Runs on the
// main thread, which owns importTasks: the reindex thread only sees their count.
static void logImportsToWaitFor(const IndexesScanner *scanner) {
  const uint32_t n = importTasks ? array_len(importTasks) : 0;
  if (n == 0) {
    return;
  }
  size_t len = 0;
  for (uint32_t i = 0; i < n; i++) {
    len += strlen(importTasks[i]) + 2;
  }
  char *ids = rm_malloc(len + 1);
  char *end = ids;
  for (uint32_t i = 0; i < n; i++) {
    end += sprintf(end, "%s%s", i ? ", " : "", importTasks[i]);
  }
  if (scanner->global) {
    RedisModule_Log(RSDummyContext, "notice",
                    "Scanning indexes in background: will wait for slot-migration import task(s) "
                    "%s to end",
                    ids);
  } else {
    RedisModule_Log(RSDummyContext, "notice",
                    "Scanning index %s in background: will wait for slot-migration import task(s) "
                    "%s to end",
                    scanner->spec_name_for_logs, ids);
  }
  rm_free(ids);
}

static bool ReindexPool_IndexDropped(IndexesScanner *scanner) {
  StrongRef ref = IndexSpecRef_Promote(scanner->spec_ref);
  const bool dropped = StrongRef_Get(ref) == NULL;
  if (!dropped) {
    IndexSpecRef_Release(ref);
  }
  return dropped;
}

void ReindexPool_WaitForImports(IndexesScanner *scanner) {
  if (__atomic_load_n(&importsInProgress, __ATOMIC_ACQUIRE) == 0) {
    return;
  }
  if (scanner->global) {
    RedisModule_Log(RSDummyContext, "notice",
                    "Scanning indexes in background: waiting for the slot-migration imports in "
                    "progress to end");
  } else {
    RedisModule_Log(RSDummyContext, "notice",
                    "Scanning index %s in background: waiting for the slot-migration imports in "
                    "progress to end",
                    scanner->spec_name_for_logs);
  }
  while (__atomic_load_n(&importsInProgress, __ATOMIC_ACQUIRE) > 0) {
    if (IndexesScanner_IsCancelled(scanner) || GilGate_IsJoining(&reindexGilGate) ||
        (!scanner->global && ReindexPool_IndexDropped(scanner))) {
      return;
    }
    usleep(REINDEX_IMPORT_WAIT_US);
  }
  if (scanner->global) {
    RedisModule_Log(RSDummyContext, "notice",
                    "Scanning indexes in background: the slot-migration imports ended");
  } else {
    RedisModule_Log(RSDummyContext, "notice",
                    "Scanning index %s in background: the slot-migration imports ended",
                    scanner->spec_name_for_logs);
  }
}

// This function should be called after the first background scan OOM error
// It will wait for resource manager to allocate more memory to the process if possible
// and after the function returns, the scan will continue
static inline void threadSleepByConfigTime(RedisModuleCtx *ctx, IndexesScanner *scanner) {
  // Thread sleep based on the config
  uint32_t sleepTime = RSGlobalConfig.bgIndexingOomPauseTimeBeforeRetry;
  RedisModule_Log(ctx, "notice", "Scanning index %s in background: paused for %u seconds due to OOM, waiting for memory allocation",
                  scanner->spec_name_for_logs, sleepTime);

  ReindexPool_UnlockGIL(ctx);
  sleep(sleepTime);
  ReindexPool_LockGIL(ctx);
}

static redisearch_thpool_t *reindexPool = NULL;

static void verifyReindexPoolInit(void) {
  if (!reindexPool) {
    GilGate_Reset(&reindexGilGate);
    reindexPool =
        redisearch_thpool_create(1, DEFAULT_HIGH_PRIORITY_BIAS_THRESHOLD, LogCallback, "reindex");
  }
}

#define KEY_MAP_BUILD_BATCH_SIZE 1024

typedef struct {
  WeakRef spec;
  DocTableKeyMapIterator iterator;
} KeyMapBuild;

static void KeyMapBuild_Run(void *arg) {
  KeyMapBuild *build = arg;
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("KeyMapBeforeBatch");
#endif
  StrongRef ref = IndexSpecRef_Promote(build->spec);
  IndexSpec *spec = StrongRef_Get(ref);
  bool done = true;
  if (spec) {
    IndexSpec_LockWrite(spec);
    done = DocTable_BuildKeyMapBatch(&spec->docs, &build->iterator, KEY_MAP_BUILD_BATCH_SIZE);
    IndexSpec_Unlock(spec);
#ifdef ENABLE_ASSERT
    if (done) SyncPoint_Wait("KeyMapBuildComplete");
#endif
    IndexSpecRef_Release(ref);
  }
  if (!done) {
    // One low-priority continuation per build keeps the queue bounded and lets other
    // reindex work run between batches. Pool destruction drains these continuations.
    int rc = redisearch_thpool_add_work(reindexPool, KeyMapBuild_Run, build, THPOOL_PRIORITY_LOW);
    RS_ASSERT_ALWAYS(rc == 0);
  } else {
    DocTable_KeyMapIteratorReleaseNext(&build->iterator);
    WeakRef_Release(build->spec);
    rm_free(build);
  }
}

void IndexSpec_ActivateKeyMap(IndexSpec *spec) {
  // Only GIL-owning callers publish this pointer; the builder never replaces it.
  if (SearchDisk_IsEnabled() || spec->docs.keyMap) return;
  IndexSpec_LockWrite(spec);
  DocKeyMapActivation activation = DocTable_StartKeyMap(&spec->docs);
  IndexSpec_Unlock(spec);
  if (activation != DocKeyMapActivation_NeedsBackfill) return;
  verifyReindexPoolInit();
  KeyMapBuild *build = rm_calloc(1, sizeof(*build));
  build->spec = StrongRef_Demote(IndexSpec_GetStrongRefUnsafe(spec));
  int rc = redisearch_thpool_add_work(reindexPool, KeyMapBuild_Run, build, THPOOL_PRIORITY_LOW);
  RS_ASSERT_ALWAYS(rc == 0);
}

//---------------------------------------------------------------------------------------------

static void IndexSpec_DoneIndexingCallabck(struct RSAddDocumentCtx *docCtx, RedisModuleCtx *ctx,
                                           void *pd) {
}

//---------------------------------------------------------------------------------------------

static void IndexScanner_QueuePendingScanKey(ScanProcCtx *scanCtx, RedisModuleString *keyname) {
  array_append(scanCtx->pendingKeys, RedisModule_HoldString(RSDummyContext, keyname));
}

static void IndexScanner_FreePendingScanKeys(ScanProcCtx *scanCtx) {
  RS_LOG_ASSERT(scanCtx->pendingKeys, "pending scan keys must be initialized");
  for (size_t i = 0; i < array_len(scanCtx->pendingKeys); ++i) {
    RedisModule_FreeString(RSDummyContext, scanCtx->pendingKeys[i]);
  }
  array_set_len(scanCtx->pendingKeys, 0);
}

static bool IndexScanner_MarkOOMIfNeeded(RedisModuleCtx *ctx, IndexesScanner *scanner,
                                         RedisModuleString *keyname) {
  if (!isBgIndexingMemoryOverLimit(ctx)) {
    return false;
  }

  scanner->scanFailedOnOOM = true;
  if (scanner->OOMkey) {
    RedisModule_FreeString(RSDummyContext, scanner->OOMkey);
  }
  // Hold the key that triggered OOM in case we need to attach an index error.
  scanner->OOMkey = RedisModule_HoldString(RSDummyContext, keyname);
  return true;
}

// Run debug-only pause/cancel controls before processing a queued scan key.
// Returns true when pending-key draining should stop.
static bool DebugIndexScanner_ShouldStopBeforePendingScanKey(RedisModuleCtx *ctx,
                                                             IndexesScanner *scanner) {
  if (!scanner->isDebug) {
    return false;
  }

  DebugIndexesScanner *dScanner = (DebugIndexesScanner *)scanner;

  if (dScanner->maxDocsTBscannedPause > 0 && (!dScanner->wasPaused) &&
      scanner->scannedKeys == dScanner->maxDocsTBscannedPause) {
    globalDebugCtx.bgIndexing.pause = true;
    dScanner->wasPaused = true;
  }

  if ((dScanner->maxDocsTBscanned > 0) && (scanner->scannedKeys == dScanner->maxDocsTBscanned)) {
    IndexesScanner_Cancel(scanner);
    dScanner->status = DEBUG_INDEX_SCANNER_CODE_CANCELLED;
    return true;
  }

  if (globalDebugCtx.bgIndexing.pause) {
    ReindexPool_UnlockGIL(ctx);
    while (globalDebugCtx.bgIndexing.pause) {  // volatile variable
      dScanner->status = DEBUG_INDEX_SCANNER_CODE_PAUSED;
      usleep(1000);
    }
    ReindexPool_LockGIL(ctx);
  }

  if (dScanner->status == DEBUG_INDEX_SCANNER_CODE_PAUSED) {
    dScanner->status = DEBUG_INDEX_SCANNER_CODE_RESUMED;
  }

  return IndexesScanner_IsCancelled(scanner);
}

// Per-key body of a per-index scan. Takes ownership of `key`, which was opened read-only with
// DOCUMENT_OPEN_KEY_INDEXING_FLAGS for type detection, and closes it before any reindex.
static void IndexScanner_ScanKeyForSpec(RedisModuleCtx *ctx, const IndexesScanner *scanner,
                                        IndexSpec *sp, RedisModuleString *keyname,
                                        RedisModuleKey *key, DocumentType type) {
  // This check is performed without locking the spec, but it's ok since we locked the GIL
  // So the main thread is not running and the GC is not touching the relevant data
  // Deliberately not handed `key`: a FILTER clause evaluates through
  // RLookup_LoadRuleFields, which opens the document with DOCUMENT_OPEN_KEY_QUERY_FLAGS.
  // This scan's handle carries the narrower DOCUMENT_OPEN_KEY_INDEXING_FLAGS, so reusing it
  // would evaluate FILTER against a key opened without NOEXPIRE/ACCESS_EXPIRED/
  // ACCESS_TRIMMED and could change which documents a filtered index accepts.
  bool shouldIndex = SchemaRule_ShouldIndex(sp, keyname, type, NULL);
  // scanner->addedFields is non-empty only for a selective ALTER scan (see
  // AddedFieldsRange in indexes_scanner.h); skip the document when every added field is
  // confirmed absent, so this backfill does not force a full replacement of documents
  // the ALTER cannot affect. A probe failure falls through to the full-reindex path.
  bool selective = scanner->addedFields.start != scanner->addedFields.end;
  bool skipUnchanged =
      shouldIndex && selective &&
      Document_ProbeFieldsPresent(sp, key, type, scanner->addedFields.start,
                                  scanner->addedFields.end) == DOCUMENT_FIELDS_ABSENT;
  // The reindex (IndexSpec_UpdateDoc or IndexSpec_UpdateDocForAlter) can update key metadata
  // and must retain its own key-opening behavior, so the read-only handle is closed rather than
  // passed through.
  RedisModule_CloseKey(key);
  if (shouldIndex && !skipUnchanged) {
    if (selective) {
      IndexSpec_UpdateDocForAlter(sp, ctx, keyname, type, scanner->addedFields.start);
    } else {
      IndexSpec_UpdateDoc(sp, ctx, keyname, type, NULL, NULL, 0);
    }
  }
}

static void IndexScanner_DrainPendingScanKeys(RedisModuleCtx *ctx, ScanProcCtx *scanCtx) {
  IndexesScanner *scanner = scanCtx->scanner;

  for (size_t i = 0; i < array_len(scanCtx->pendingKeys); ++i) {
    RedisModuleString *keyname = scanCtx->pendingKeys[i];
    if (IndexesScanner_IsCancelled(scanner) ||
        DebugIndexScanner_ShouldStopBeforePendingScanKey(ctx, scanner) ||
        IndexScanner_MarkOOMIfNeeded(ctx, scanner, keyname)) {
      break;
    }

    RedisModuleKey *key = RedisModule_OpenKey(ctx, keyname, DOCUMENT_OPEN_KEY_INDEXING_FLAGS);
    DocumentType type = getDocType(key);
    if (type == DocumentType_Unsupported) {
      RedisModule_CloseKey(key);
      ++scanner->scannedKeys;
      continue;
    }

    if (scanner->global) {
      RedisModule_CloseKey(key);
      Indexes_UpdateMatchingWithSchemaRules(ctx, keyname, type, NULL, 0);
    } else {
      StrongRef curr_run_ref = IndexSpecRef_Promote(scanner->spec_ref);
      IndexSpec *sp = StrongRef_Get(curr_run_ref);
      if (sp) {
        IndexScanner_ScanKeyForSpec(ctx, scanner, sp, keyname, key, type);
        IndexSpecRef_Release(curr_run_ref);
      } else {
        RedisModule_CloseKey(key);
        // spec was deleted, cancel scan
        IndexesScanner_Cancel(scanner);
      }
    }

    ++scanner->scannedKeys;
  }

  IndexScanner_FreePendingScanKeys(scanCtx);
}

static void Indexes_ScanProc(RedisModuleCtx *ctx, RedisModuleString *keyname, RedisModuleKey *key,
                             ScanProcCtx *scanCtx) {
  IndexesScanner *scanner = scanCtx->scanner;

  if (IndexesScanner_IsCancelled(scanner) || scanner->scanFailedOnOOM) {
    return;
  }

  if (IndexScanner_MarkOOMIfNeeded(ctx, scanner, keyname)) {
    return;
  }

  // RMKey it is provided as best effort but in some cases it might be NULL
  bool keyOpened = false;
  if (!key || isCrdt) {
    key = RedisModule_OpenKey(ctx, keyname, DOCUMENT_OPEN_KEY_INDEXING_FLAGS);
    keyOpened = true;
  }
  // Get the document type
  DocumentType type = getDocType(key);

  // Verify that the document type is supported and document is not empty
  if (type == DocumentType_Unsupported) {
    goto done;
  }

  IndexScanner_QueuePendingScanKey(scanCtx, keyname);

done:
  // The callback only reads the scan-provided key handle. Updates are drained
  // after RM_Scan returns, once Redis has closed any scan-owned handle.
  if (keyOpened) {
    RedisModule_CloseKey(key);
  }
}

//---------------------------------------------------------------------------------------------
// Define for neater code, first argument is the debug scanner flag field , second is the status code
#define IF_DEBUG_PAUSE_CHECK(scanner, ctx, status_bool, status_code)                   \
  if (scanner->isDebug) {                                                              \
    DebugIndexesScanner *dScanner = (DebugIndexesScanner *)scanner;                    \
    DebugIndexesScanner_pauseCheck(dScanner, ctx, dScanner->status_bool, status_code); \
  }
#define IF_DEBUG_PAUSE_CHECK_BEFORE_OOM_RETRY(scanner, ctx) IF_DEBUG_PAUSE_CHECK(scanner, ctx, pauseBeforeOOMRetry, DEBUG_INDEX_SCANNER_CODE_PAUSED_BEFORE_OOM_RETRY)
#define IF_DEBUG_PAUSE_CHECK_ON_OOM(scanner, ctx) IF_DEBUG_PAUSE_CHECK(scanner, ctx, pauseOnOOM, DEBUG_INDEX_SCANNER_CODE_PAUSED_ON_OOM)

typedef enum {
  ScanStep_Continue,
  ScanStep_Restart,
  ScanStep_Stop,
} ScanStep;

static ScanStep IndexScanner_HandleScanState(RedisModuleCtx *ctx, IndexesScanner *scanner,
                                             RedisModuleScanCursor *cursor) {
  // Check if we need to handle OOM but must check if the scanner was cancelled for other reasons
  // (i.e. FT. ALTER)
  if (scanner->scanFailedOnOOM && !IndexesScanner_IsCancelled(scanner)) {

    // Check the config to see if we should wait for memory allocation
    if (RSGlobalConfig.bgIndexingOomPauseTimeBeforeRetry > 0) {
      IF_DEBUG_PAUSE_CHECK_BEFORE_OOM_RETRY(scanner, ctx);
      // Call the wait function
      threadSleepByConfigTime(ctx, scanner);
      if (!isBgIndexingMemoryOverLimit(ctx)) {
        // We can continue the scan
        RedisModule_Log(
            ctx, "notice",
            "Scanning index %s in background: resuming after OOM due to memory limit increase",
            scanner->spec_name_for_logs);
        IndexesScanner_ResetProgression(scanner);
        RedisModule_ScanCursorRestart(cursor);
        return ScanStep_Restart;
      }
    }
    // At this point we either waited for memory allocation and failed
    // or the config is set to not wait for memory allocation after OOM
    scanStopAfterOOM(ctx, scanner);
    IF_DEBUG_PAUSE_CHECK_ON_OOM(scanner, ctx);
  }

  if (IndexesScanner_IsCancelled(scanner)) {
    if (scanner->global) {
      RedisModule_Log(ctx, "notice", "Scanning indexes in background: cancelled (scanned=%zu)",
                      scanner->scannedKeys);
    } else {
      RedisModule_Log(ctx, "notice", "Scanning index %s in background: cancelled (scanned=%zu)",
                      scanner->spec_name_for_logs, scanner->scannedKeys);
      return ScanStep_Stop;
    }
  }

  return ScanStep_Continue;
}

static void Indexes_ScanAndReindexTask(IndexesScanner *scanner) {
  RS_LOG_ASSERT(scanner, "invalid IndexesScanner");
  ReindexPool_WaitForImports(scanner);

  size_t counter = 0;
  RedisModuleScanCB scanner_func = (RedisModuleScanCB)Indexes_ScanProc;
  ScanProcCtx scanCtx = {
      .scanner = scanner,
      .pendingKeys = array_new(RedisModuleString *, 0),
  };
  bool hasMore = true;

  RedisModuleCtx *ctx = RedisModule_GetDetachedThreadSafeContext(RSDummyContext);
  RedisModuleScanCursor *cursor = RedisModule_ScanCursorCreate();
  ReindexPool_LockGIL(ctx);

  if (IndexesScanner_IsCancelled(scanner)) {
    goto end;
  }
  if (scanner->global) {
    RedisModule_Log(ctx, "notice", "Scanning indexes in background");
  } else {
    RedisModule_Log(ctx, "notice", "Scanning index %s in background", scanner->spec_name_for_logs);
  }
  if (scanner->isDebug) {
    // The callback requires a DebugIndexesScanner, even if debug mode changed after queueing.
    scanner_func = (RedisModuleScanCB)DebugIndexes_ScanProc;

    // If background indexing paused, wait until it is resumed
    // Allow the redis server to acquire the GIL while we release it
    ReindexPool_UnlockGIL(ctx);
    while (globalDebugCtx.bgIndexing.pause) { // volatile variable
      usleep(1000);
    }
    ReindexPool_LockGIL(ctx);
  }

  while (hasMore) {
    // RedisModule_Scan may deliver keys and return 0 on the final call. Keep
    // the drain and state handling inside this loop so that final callback
    // batch is processed after Redis closes scan-owned keys.
    hasMore = RedisModule_Scan(ctx, cursor, scanner_func, &scanCtx);
    IndexScanner_DrainPendingScanKeys(ctx, &scanCtx);

    switch (IndexScanner_HandleScanState(ctx, scanner, cursor)) {
      case ScanStep_Restart:
        hasMore = true;
        continue;
      case ScanStep_Stop:
        goto end;
      case ScanStep_Continue:
        break;
    }

    if (!hasMore) {
      break;
    }

    ReindexPool_UnlockGIL(ctx);
    counter++;
    if (counter % RSGlobalConfig.numBGIndexingIterationsBeforeSleep == 0) {
      // Sleep to allow redis server to acquire the GIL while we release it.
      // We do that periodically every X iterations (100 as default), otherwise we call
      // 'sched_yield()'. That is since 'sched_yield()' doesn't give up the processor for enough
      // time to ensure that other threads that are waiting for the GIL will actually have the
      // chance to take it.
      usleep(RSGlobalConfig.bgIndexingSleepDurationMicroseconds);
      IncrementBgIndexYieldCounter();
    } else {
      sched_yield();
    }
    ReindexPool_LockGIL(ctx);
  }

  if (scanner->isDebug) {
    DebugIndexesScanner* dScanner = (DebugIndexesScanner*)scanner;
    dScanner->status = DEBUG_INDEX_SCANNER_CODE_DONE;
  }

  if (scanner->global) {
    RedisModule_Log(ctx, "notice", "Scanning indexes in background: done (scanned=%zu)",
                    scanner->scannedKeys);
  } else {
    RedisModule_Log(ctx, "notice", "Scanning index %s in background: done (scanned=%zu)",
                    scanner->spec_name_for_logs, scanner->scannedKeys);
  }

end:
  IndexScanner_FreePendingScanKeys(&scanCtx);
  array_free(scanCtx.pendingKeys);

  if (!IndexesScanner_IsCancelled(scanner) && scanner->global) {
    Indexes_SetTempSpecsTimers(TimerOp_Add);
  }

  IndexesScanner_Free(scanner);

  ReindexPool_UnlockGIL(ctx);
  RedisModule_ScanCursorDestroy(cursor);
  RedisModule_FreeThreadSafeContext(ctx);
}

//---------------------------------------------------------------------------------------------

static void IndexSpec_ScanAndReindexAsync(StrongRef spec_ref, AddedFieldsRange addedFields) {
  verifyReindexPoolInit();
#ifdef _DEBUG
  IndexSpec* spec = (IndexSpec*)StrongRef_Get(spec_ref);
  const char* indexName = IndexSpec_FormatName(spec, RSGlobalConfig.hideUserDataFromLog);
  RedisModule_Log(RSDummyContext, "notice", "Register index %s for async scan", indexName);
#endif
  IndexesScanner *scanner;
  if (globalDebugCtx.debugMode) {
    // If we are in debug mode, we need to allocate a debug scanner
    scanner = (IndexesScanner*)DebugIndexesScanner_New(spec_ref);
    // If we need to pause before the scan, we set the pause flag
    if (globalDebugCtx.bgIndexing.pauseBeforeScan) {
      globalDebugCtx.bgIndexing.pause = true;
    }
  } else {
    scanner = IndexesScanner_New(spec_ref);
  }
  // Record after construction: IndexesScanner_New/DebugIndexesScanner_New may cancel and
  // replace sp->scanner, but the freshly-constructed scanner returned here is always the one
  // that ends up running, so there is nothing to preserve from a prior scanner's range.
  scanner->addedFields = addedFields;

  // Route disk indexes to the AsyncScan driver; RAM keeps the synchronous scan
  // (in-RAM key loads are cheap and gain nothing from offloading the read). The
  // disk AsyncScan API is guaranteed present when SearchDisk_IsEnabled().
  redisearch_thpool_proc reindexTask = SearchDisk_IsEnabled()
      ? (redisearch_thpool_proc)Indexes_AsyncScanAndReindexTask
      : (redisearch_thpool_proc)Indexes_ScanAndReindexTask;

  logImportsToWaitFor(scanner);
  redisearch_thpool_add_work(reindexPool, reindexTask, scanner, THPOOL_PRIORITY_HIGH);
}

void ReindexPool_ThreadPoolDestroy() {
  if (reindexPool != NULL) {
#ifdef ENABLE_ASSERT
    // A shutdown regression test pins the final spec reference until this drain.
    SyncPoint_Signal("KeyMapBuildComplete");
#endif
    GilGate_BeginJoin(&reindexGilGate);
    redisearch_thpool_destroy(reindexPool);
    reindexPool = NULL;
  }
}

// Unlike ReindexPool_ThreadPoolDestroy, called from a command: Lock's bookkeeping is in place, so
// the GIL can be dropped for real and running scans finish on it instead of borrowing.
void ReindexPool_ThreadPoolDrain() {
  if (reindexPool != NULL) {
    RedisModule_ThreadSafeContextUnlock(RSDummyContext);
    redisearch_thpool_destroy(reindexPool);
    reindexPool = NULL;
    RedisModule_ThreadSafeContextLock(RSDummyContext);
  }
}

// Whether a backfill would find no key. DbSize leaves out the keys of the slots being imported,
// so it is 0 on a destination that holds nothing else; the backfill must still run, to index
// those keys once the imports end. Main thread only, as importTasks.
static bool ReindexPool_NothingToScan(RedisModuleCtx *ctx) {
  const bool importing = importTasks && array_len(importTasks) > 0;
  return !importing && RedisModule_DbSize(ctx) == 0;
}

// Assumes that the spec is in a safe state to set a scanner on it (write lock or main thread)
void IndexSpec_ScanAndReindex(RedisModuleCtx *ctx, StrongRef spec_ref) {
  if (!ReindexPool_NothingToScan(ctx)) {
    IndexSpec_ScanAndReindexAsync(spec_ref, (AddedFieldsRange){0});
  }
}

// See indexes_scan.h for the contract. Falls back to the same full scan
// IndexSpec_ScanAndReindex schedules unless every one of the conditions below holds; each
// describes a case where a selective scan could skip a document that still needs the full
// reindex path to converge. These must all be checked before IndexesScanner_New runs, since
// that call cancels any active scanner and clears scan_failed_OOM out from under this check.
void IndexSpec_ScanAndReindexForAlter(RedisModuleCtx *ctx, StrongRef spec_ref,
                                      t_fieldIndex addedFieldsStart) {
  // DiskDisabledCmd rejects ALTER before it can schedule a disk backfill.
  RS_ASSERT(!SearchDisk_IsEnabled());
  IndexSpec *sp = StrongRef_Get(spec_ref);
  RS_LOG_ASSERT(sp, "caller must hold a strong ref to the spec being scanned");
  RS_ASSERT(addedFieldsStart < sp->numFields);

  if (ReindexPool_NothingToScan(ctx)) {
    return;
  }

  bool canBeSelective = sp->scanner == NULL && !RS_AtomicBoolLoadRelaxed(&sp->scan_failed_OOM);
  for (t_fieldIndex i = addedFieldsStart; canBeSelective && i < sp->numFields; ++i) {
    const FieldSpec *fs = sp->fields + i;
    // A sortable field widens every document's sorting vector, and only the full reindex path
    // rebuilds one, so a skipped document would keep a vector sized for the old schema.
    canBeSelective = !FieldSpec_IndexesMissing(fs) && !FieldSpec_IsSortable(fs);
  }

  AddedFieldsRange range = {0};
  if (canBeSelective) {
    range.start = addedFieldsStart;
    range.end = sp->numFields;
  }
  IndexSpec_ScanAndReindexAsync(spec_ref, range);
}

// only used on "RDB load finished" event (before the server is ready to accept commands)
// so it threadsafe
void IndexSpec_DropLegacyIndexFromKeySpace(IndexSpec *sp) {
  RedisSearchCtx ctx = SEARCH_CTX_STATIC(RSDummyContext, sp);

  rune *rstr = NULL;
  t_len slen = 0;
  float score = 0;
  size_t termLen;

  TrieIterator *it = Trie_IterateAll(ctx.spec->terms);
  while (TrieIterator_Next(it, &rstr, &slen, NULL, &score, NULL, NULL)) {
    char *res = runesToStr(rstr, slen, &termLen);
    RedisModuleString *keyName = Legacy_fmtRedisTermKey(&ctx, res, strlen(res));
    Redis_LegacyDropScanHandler(ctx.redisCtx, keyName, &ctx);
    RedisModule_FreeString(ctx.redisCtx, keyName);
    rm_free(res);
  }
  TrieIterator_Free(it);

  // Delete the numeric, tag, and geo indexes which reside on separate keys
  for (size_t i = 0; i < ctx.spec->numFields; i++) {
    const FieldSpec *fs = ctx.spec->fields + i;
    if (FIELD_IS(fs, INDEXFLD_T_NUMERIC)) {
      RedisModuleString *key = IndexSpec_LegacyGetFormattedKey(ctx.spec, fs, INDEXFLD_T_NUMERIC);
      Redis_LegacyDeleteKey(ctx.redisCtx, key);
    }
    if (FIELD_IS(fs, INDEXFLD_T_TAG)) {
      RedisModuleString *key = IndexSpec_LegacyGetFormattedKey(ctx.spec, fs, INDEXFLD_T_TAG);
      Redis_LegacyDeleteKey(ctx.redisCtx, key);
    }
    if (FIELD_IS(fs, INDEXFLD_T_GEO)) {
      RedisModuleString *key = IndexSpec_LegacyGetFormattedKey(ctx.spec, fs, INDEXFLD_T_GEO);
      Redis_LegacyDeleteKey(ctx.redisCtx, key);
    }
  }
  HiddenString_LegacyDropFromKeySpace(ctx.redisCtx, INDEX_SPEC_KEY_FMT, sp->specName);
}

void Indexes_UpgradeLegacyIndexes() {
  dictIterator *iter = dictGetIterator(legacySpecDict);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    IndexSpec_DropLegacyIndexFromKeySpace(sp);

    // recreate the doctable
    DocTable_Free(&sp->docs);
    sp->docs = DocTable_New(INITIAL_DOC_TABLE_SIZE);
    if (!sp->gc) {
      // As IndexSpec_StartGC decided at load: no cycle will ever prune what it records.
      DocTable_StopTrackingDeleted(&sp->docs);
    }

    // clear index stats
    IndexError_Clear(sp->stats.indexError);
    memset(&sp->stats, 0, sizeof(sp->stats));
    // Init the index error
    sp->stats.indexError = IndexError_Init();

    // put the new index in the global spec dictionaries (by name and by specId)
    dictAdd(specDict_g, (void*)sp->specName, spec_ref.rm);
    dictAdd(specIdDict_g, (void*)(uintptr_t)sp->specId, spec_ref.rm);
    SearchDisk_ActivateUsage(sp);
  }
  dictReleaseIterator(iter);
}

void Indexes_ScanAndReindex() {
  verifyReindexPoolInit();

  RedisModule_Log(RSDummyContext, "notice", "Scanning all indexes");
  IndexesScanner *scanner = IndexesScanner_NewGlobal();
  // check no global scan is in progress
  if (scanner) {
    logImportsToWaitFor(scanner);
    redisearch_thpool_add_work(reindexPool, (redisearch_thpool_proc)Indexes_ScanAndReindexTask, scanner, THPOOL_PRIORITY_HIGH);
  }
}

// Debug Scanner Functions

static void DebugIndexes_ScanProc(RedisModuleCtx *ctx, RedisModuleString *keyname,
                                  RedisModuleKey *key, ScanProcCtx *scanCtx) {

  DebugIndexesScanner *dScanner = (DebugIndexesScanner *)scanCtx->scanner;

  if (dScanner->status == DEBUG_INDEX_SCANNER_CODE_NEW) {
    dScanner->status = DEBUG_INDEX_SCANNER_CODE_RUNNING;
  }

  Indexes_ScanProc(ctx, keyname, key, scanCtx);
}

// If this function is called, it means that the scan did not complete due to OOM, should be verified by the caller
static inline void DebugIndexesScanner_pauseCheck(DebugIndexesScanner* dScanner, RedisModuleCtx *ctx, bool pauseField, DebugIndexScannerCode code) {
  if (!dScanner || !pauseField) {
    return;
  }
  globalDebugCtx.bgIndexing.pause = true;
  ReindexPool_UnlockGIL(ctx);
  while (globalDebugCtx.bgIndexing.pause) { // volatile variable
    dScanner->status = code;
    usleep(1000);
  }
  dScanner->status = DEBUG_INDEX_SCANNER_CODE_RESUMED;
  ReindexPool_LockGIL(ctx);
}
