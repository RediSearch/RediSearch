/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// indexes_scanner.c -- IndexesScanner core shared by the synchronous (indexes_scan.c)
// and AsyncScan (indexes_asyncscan.c) reindex strategies: scanner state, lifecycle,
// the debug-scanner variant, and the background-indexing memory-limit helpers.

#include <assert.h>

#include "indexes_scanner.h"
#include "spec.h"
#include "config.h"
#include "rmalloc.h"
#include "debug_commands.h"
#include "util/redis_mem_info.h"
#include "info/index_error.h"
#include "rmutil/rm_assert.h"

extern DebugCTX globalDebugCtx;

// Owned scanner globals.
IndexesScanner *global_spec_scanner = NULL;
size_t pending_global_indexing_ops = 0;

const char *DEBUG_INDEX_SCANNER_STATUS_STRS[] = {
    "NEW", "SCANNING", "DONE", "CANCELLED", "PAUSED", "RESUMED", "PAUSED_ON_OOM", "PAUSED_BEFORE_OOM_RETRY",
};

// Static assertion to ensure array size matches the number of statuses
static_assert(
    (sizeof(DEBUG_INDEX_SCANNER_STATUS_STRS) / sizeof(char*)) == DEBUG_INDEX_SCANNER_CODE_COUNT,
    "Mismatch between DebugIndexScannerCode enum and DEBUG_INDEX_SCANNER_STATUS_STRS array"
);

// Record a background-indexing failure on the scanner's spec so clients see it. See the
// header for the full contract. Promotes the scanner's spec and, while it is alive AND this
// scanner is still the spec's current one (a newer scan may have superseded it while the GIL
// was released — see the inline note), records `error` as the spec's last indexing error
// (visible in FT.INFO "Index Errors"), so a partially-built index is not silently treated as
// complete. When `oom` is set it
// additionally marks the failure as out-of-memory: it sets the spec's scan_failed_OOM
// flag (consulted at query time to warn results may be incomplete, aggregated in
// FT.INFO) and raises the OOM background-index status flag — pass false for non-OOM
// failures (e.g. a disk I/O error) so they are not mislabelled as out-of-memory.
//
// Caller MUST hold the GIL. Why the GIL and not the IndexSpec write lock: the write lock
// *would* serialize the sp->stats.indexError struct itself — FT.INFO reads it under the
// spec read lock, and the other stats.indexError writers (the early returns in
// IndexSpec_UpdateDoc) could be made to take the write lock too. But that is not the
// whole story. IndexError_AddError calls RedisModule_HoldString / RedisModule_FreeString
// on error->key, and when the key is NULL it falls back to the process-global NA_rstr
// sentinel (the default key of *every* spec's IndexError). Hold/Free mutate that
// object's refcount, which is a plain non-atomic int (decrRefCount does
// `--(o->refcount)` and frees at 0). Because NA_rstr is shared across all specs, a
// per-spec write lock cannot serialize our refcount op against another spec's FT.INFO
// touching the same NA_rstr — only a global lock can. So the GIL is load-bearing here
// independently of the spec lock: it is the only thing that serializes the shared
// RedisModuleString refcount churn. (To drop the GIL we would have to stop touching
// NA_rstr off-thread, e.g. record flag-only with no AddError, or hold a per-spec key.)
void IndexesScanner_RecordBackgroundFailure(RedisModuleCtx *ctx, IndexesScanner *scanner,
                                            const char *error, bool oom) {
  // The global scanner has no single spec to annotate.
  if (scanner->global) {
    return;
  }
  // We need to report the error message besides the log, so we can show it in FT.INFO.
  StrongRef curr_run_ref = WeakRef_Promote(scanner->spec_ref);
  IndexSpec *sp = StrongRef_Get(curr_run_ref);
  if (sp) {
    // A newer scan may have superseded this one while the GIL was released (the async OOM path
    // drops it between aborting the cursor and re-taking it here): a recovery FT.ALTER would have
    // run IndexesScanner_New, which cancels this scanner, installs a replacement as sp->scanner,
    // and cleared the OOM state. Recording this stale scanner's failure now would clobber that
    // fresh state — re-raising scan_failed_OOM makes IndexSpec_UpdateDoc reject the replacement
    // scan's keys, leaving the index permanently partial. So only record while this scanner is
    // still the spec's current one. Both this function and IndexesScanner_New run under the GIL.
    if (sp->scanner == scanner) {
      // Error message does not contain user data. scanner->OOMkey may be NULL when no
      // single key is to blame; IndexError_AddError falls back to the NA sentinel then.
      IndexError_AddError(&sp->stats.indexError, error, error, scanner->OOMkey);
      if (oom) {
        sp->recoveryMode = SCAN_REINDEX;
        RS_AtomicBoolStoreRelaxed(&sp->scan_failed_OOM, true);
        // Freeze how far the aborted scan got: once IndexesScanner_Free clears the
        // scanner, IndexesScanner_IndexedPercent would otherwise default to 1.0 and hide
        // the incomplete build. Store the raw scanned-key count (the scanner is still
        // alive here); IndexesScanner_IndexedPercent divides it by the live DbSize so the
        // partial build is not reported as complete.
        sp->scan_failed_OOM_scanned_keys = scanner->scannedKeys;
        IndexError_RaiseBackgroundIndexFailureFlag(&sp->stats.indexError);
      }
    } else {
      RedisModule_Log(ctx, "notice",
                      "Scanning index %s in background: %s but a newer scan superseded it; "
                      "not recording the failure",
                      scanner->spec_name_for_logs,
                      oom ? "cancelled due to OOM" : "failed");
    }
    StrongRef_Release(curr_run_ref);
  } else {
    // spec was deleted
    RedisModule_Log(ctx, "notice",
                    "Scanning index %s in background: %s and index was dropped",
                    scanner->spec_name_for_logs,
                    oom ? "cancelled due to OOM" : "failed");
  }
}

// This function should be called after the second background scan OOM error
// It will stop the background scan process
void scanStopAfterOOM(RedisModuleCtx *ctx, IndexesScanner *scanner) {
  char* error;
  rm_asprintf(&error, "Used memory is more than %u percent of max memory, cancelling the scan", RSGlobalConfig.indexingMemoryLimit);
  RedisModule_Log(ctx, "warning", "%s", error);

  if (!scanner->global) {
    IndexesScanner_Cancel(scanner);
  }
  IndexesScanner_RecordBackgroundFailure(ctx, scanner, error, /*oom=*/true);
  rm_free(error);
}

// Return true if used_memory exceeds (indexingMemoryLimit % × memoryLimit); false if within bounds or limit is 0.
bool isBgIndexingMemoryOverLimit(RedisModuleCtx *ctx) {
  // if memory limit is set to 0, we don't need to check for memory usage
  if(RSGlobalConfig.indexingMemoryLimit == 0) {
    return false;
  }

  float used_memory_ratio = RedisMemory_GetUsedMemoryRatioUnified(ctx);
  float memory_limit_ratio = (float)RSGlobalConfig.indexingMemoryLimit / 100;

  return (used_memory_ratio > memory_limit_ratio) ;
}

// Margin (percentage points) a RAM term must exceed its budget by before the guard believes it.
// The swapout term is the engine's control variable: whenever max_ram is the binding limit — i.e.
// max_ram_by_data_ratio sits above it — eviction parks that term *at* max_ram and holds it there
// with no low watermark, so its budget is the healthy operating point and only a departure from it
// is a signal. Measured parked at 0.99988 of max_ram, rippling by ~0.14%, so this clears the ripple
// by an order of magnitude. Proportional, so it scales with the budget rather than assuming one.
#define ASYNC_BG_INDEXING_RAM_MARGIN_PCT 2

BgIndexingMemVerdict AsyncBgIndexingMemVerdict(RedisModuleCtx *ctx) {
  const RedisMemoryFlexRatios mem = RedisMemory_GetFlexRatios(ctx);

  if (mem.total_memory_ratio >= 1.0f) {
    return BG_INDEXING_MEM_EXHAUSTED;
  }

  // Either RAM term past its budget by the margin. Which of the two reads higher is not fixed: the
  // swapout term usually does, carrying the unused memtable budget, but that budget scales with
  // max_ram and the memtables can hold more than it just after a budget cut — measured inverted at
  // 16.0MB swapout against 22.8MB allocated on an 8mb budget. Testing both keeps that ordering from
  // being load-bearing.
  const float ram_over = 1.0f + (float)ASYNC_BG_INDEXING_RAM_MARGIN_PCT / 100;
  if (mem.ram_ratio > ram_over || mem.ram_for_swapout_ratio > ram_over) {
    return BG_INDEXING_MEM_THROTTLE;
  }

  return BG_INDEXING_MEM_OK;
}

double IndexesScanner_IndexedPercent(RedisModuleCtx *ctx, IndexesScanner *scanner, const IndexSpec *sp) {
  // Pick the scanned-key count to measure against the current DbSize:
  size_t scannedKeys;
  if (scanner) {
    scannedKeys = scanner->scannedKeys;             // active scan: live progress
  } else if (sp->scan_in_progress) {
    return 0.0;                                     // scan pending, no scanner yet: 0%
  } else if (RS_AtomicBoolLoadRelaxed(&sp->scan_failed_OOM)) {
    scannedKeys = sp->scan_failed_OOM_scanned_keys; // last build OOM-aborted: frozen progress
  } else {
    return 1.0;                                     // no scan pending: build completed
  }
  size_t totalKeys = RedisModule_DbSize(ctx);
  // scannedKeys counts every delivery, so duplicate deliveries (SCAN/AsyncScan are
  // at-least-once) can push it past totalKeys; clamp so the reported percent never
  // exceeds 100%.
  double pct = totalKeys > 0 ? (double)scannedKeys / totalKeys : 0.0;
  return pct > 1.0 ? 1.0 : pct;
}

IndexesScanner *IndexesScanner_NewGlobal() {
  if (global_spec_scanner) {
    return NULL;
  }

  IndexesScanner *scanner = rm_calloc(1, sizeof(IndexesScanner));
  scanner->global = true;
  scanner->scannedKeys = 0;

  global_spec_scanner = scanner;
  RedisModule_Log(RSDummyContext, "notice", "Global scanner created");

  return scanner;
}

IndexesScanner *IndexesScanner_New(StrongRef global_ref) {

  IndexesScanner *scanner = rm_calloc(1, sizeof(IndexesScanner));

  scanner->spec_ref = StrongRef_Demote(global_ref);
  IndexSpec *spec = StrongRef_Get(global_ref);
  scanner->spec_name_for_logs = rm_strdup(IndexSpec_FormatName(spec, RSGlobalConfig.hideUserDataFromLog));
  scanner->isDebug = false;

  // scan already in progress?
  if (spec->scanner) {
    // cancel ongoing scan, keep on_progress indicator on
    IndexesScanner_Cancel(spec->scanner);
    const char* name = IndexSpec_FormatName(spec, RSGlobalConfig.hideUserDataFromLog);
    RedisModule_Log(RSDummyContext, "notice", "Scanning index %s in background: cancelled and restarted", name);
  }
  spec->scanner = scanner;
  spec->scan_in_progress = true;
  if (spec->recoveryMode == SCAN_NONE) {
    spec->recoveryMode = SCAN_RESUME;
  }
  // A fresh scan supersedes any earlier OOM-aborted build: clear the persisted OOM state so
  // percent_indexed, FT.INFO's background-indexing status, and the new-document write-block in
  // IndexSpec_UpdateDoc reflect this run rather than the old failure. If this scan also aborts on
  // OOM, IndexesScanner_RecordBackgroundFailure re-sets them (and its supersession guard keeps a
  // stale, superseded scanner from re-setting them behind this scan's back).
  RS_AtomicBoolStoreRelaxed(&spec->scan_failed_OOM, false);
  spec->scan_failed_OOM_scanned_keys = 0;
  IndexError_ClearBackgroundIndexFailureFlag(&spec->stats.indexError);

  return scanner;
}

void IndexesScanner_Free(IndexesScanner *scanner, bool completed) {
  rm_free(scanner->spec_name_for_logs);
  if (global_spec_scanner == scanner) {
    global_spec_scanner = NULL;
  } else {
    StrongRef tmp = WeakRef_Promote(scanner->spec_ref);
    IndexSpec *spec = StrongRef_Get(tmp);
    if (spec) {
      if (spec->scanner == scanner) {
        spec->scanner = NULL;
        spec->scan_in_progress = false;
        if (completed) {
          spec->recoveryMode = SCAN_NONE;
        }
      }
      StrongRef_Release(tmp);
    }
    WeakRef_Release(scanner->spec_ref);
  }
  // Free the last scanned key
  if (scanner->OOMkey) {
    RedisModule_FreeString(RSDummyContext, scanner->OOMkey);
  }
  rm_free(scanner);
}

void IndexesScanner_Cancel(IndexesScanner *scanner) {
  // Relaxed atomic: paired with IndexesScanner_IsCancelled so an off-GIL reader (async scan
  // backoff waits) sees the latch without a data race. See the `cancelled` field docs.
  __atomic_store_n(&scanner->cancelled, true, __ATOMIC_RELAXED);
}

void IndexesScanner_ResetProgression(IndexesScanner *scanner) {
  scanner->scanFailedOnOOM = false;
  scanner->scannedKeys = 0;
}

DebugIndexesScanner *DebugIndexesScanner_New(StrongRef global_ref) {

  DebugIndexesScanner *dScanner = rm_realloc(IndexesScanner_New(global_ref), sizeof(DebugIndexesScanner));

  dScanner->maxDocsTBscanned = globalDebugCtx.bgIndexing.maxDocsTBscanned;
  dScanner->maxDocsTBscannedPause = globalDebugCtx.bgIndexing.maxDocsTBscannedPause;
  dScanner->wasPaused = false;
  dScanner->status = DEBUG_INDEX_SCANNER_CODE_NEW;
  dScanner->base.isDebug = true;
  dScanner->pauseOnOOM = globalDebugCtx.bgIndexing.pauseOnOOM;
  dScanner->pauseBeforeOOMRetry = globalDebugCtx.bgIndexing.pauseBeforeOOMretry;

  IndexSpec *spec = StrongRef_Get(global_ref);
  spec->scanner = (IndexesScanner*)dScanner;

  return dScanner;
}
