/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include <stdlib.h>
#include <unistd.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <time.h>

#include "fork_cycle.h"
#include "thread_cycle.h"
#include "time_sample.h"
#include "module.h"
#include "info/global_stats.h"
#include "config.h"
#include "debug_commands.h"
#include "dense_numeric_ffi.h"
#include "index_gc.h"
#include "gc.h"
#include "redismodule.h"
#include "reply.h"
#include "result_processor.h"
#include "rmalloc.h"
#include "search_ctx.h"
#include "spec.h"
#include "util/references.h"

// GC_POLICY is load-time, so a GC runs the same policy for its whole life.
static bool threadPolicyEnabled(void) {
  return RSGlobalConfig.gcConfigParams.gcPolicy == GCPolicy_Thread;
}

void IndexGC_TakeDeferredDeletes(IndexGC *gc, IndexSpec *sp) {
  const size_t deferred = IndexSpec_TakeGCDeferredDeletes(sp);
  if (deferred) {
    gc->deletedOrUpdatedDocsFromLastRun += deferred;
    IndexsGlobalStats_IncreaseLogicallyDeleted(deferred);
  }
}

static size_t runIntervalSec(void) {
  const GCSettings *settings = &RSGlobalConfig.gcConfigParams.gcSettings;
  return threadPolicyEnabled() ? settings->threadGcRunIntervalSec : settings->forkGcRunIntervalSec;
}

// Whether a scheduled cycle should wait for more deletions; under THREAD the wait grows with the
// index. Check the absolute threshold before taking a lock for the ratio test.
static bool belowCleanThreshold(IndexSpec *sp, size_t deleted) {
  const GCSettings *settings = &RSGlobalConfig.gcConfigParams.gcSettings;
  if (!threadPolicyEnabled()) {
    return deleted < settings->forkGcCleanThreshold;
  }
  return !GC_MeetsCleanThreshold(sp, deleted, settings->threadGcCleanThreshold,
                                 settings->gcCleanRatioPpm);
}

// Owner and value blocks share a single 256 KiB budget per write lock.
#define DENSE_TRIM_BATCH_SIZE 64u

// Periodic GC skips the rest of the trim if it cannot acquire the spec lock
// immediately for reading or writing. Empty blocks left attached are available
// for reuse or a later GC pass. Forced GC waits for access at each step.
static void trimDenseBlocks(IndexGC *gc, IndexSpec *sp, bool forced) {
  if (forced) {
    IndexSpec_LockRead(sp);
  } else if (IndexSpec_TryLockRead(sp) != REDISMODULE_OK) {
    return;
  }
  // Check under a shared lock so an idle pass never requests exclusive access.
  // Only the count crosses the unlock. It bounds this pass even if more rows
  // are deleted, but it cannot tell us which blocks are still safe to detach.
  size_t remaining = DocTable_DenseEmptyBlocks(&sp->docs);
  IndexSpec_Unlock(sp);

  if (!remaining) return;

  // Reserve both block directories once per pass, outside either spec lock.
  DenseNumericBatch *batch = DenseNumericBatch_New(DENSE_TRIM_BATCH_SIZE);
  while (remaining) {
    const size_t limit = remaining < DENSE_TRIM_BATCH_SIZE ? remaining : DENSE_TRIM_BATCH_SIZE;
    if (forced) {
      IndexSpec_LockWrite(sp);
    } else if (IndexSpec_TryLockWrite(sp) != REDISMODULE_OK) {
      break;
    }
    // Detach rechecks the live row count under this write lock. Account for
    // the bytes as soon as the blocks leave the document table.
    const size_t count = DocTable_DetachDenseBlocks(&sp->docs, batch, limit);
    gc->stats.totalCollected += DenseNumericBatch_Bytes(batch);
    IndexSpec_Unlock(sp);

    // The worker now owns these blocks exclusively. Freeing them outside the
    // lock lets readers and writers use the index between batches.
    DenseNumericBatch_Clear(batch);
    if (count < limit) break;  // A writer reused some of the empty blocks.
    remaining -= count;
  }
  DenseNumericBatch_Free(batch);
}

bool IndexGC_RunCycle(IndexGC *gc, GCForcedRun *forced, const IndexGCHook *hook) {
  // This check must be done first, because some values (like `deletedDocsFromLastRun`) that are used for
  // early termination might never change after index deletion and will cause periodicCb to always return true,
  // which will cause the GC to never stop rescheduling itself.
  // If the index was deleted, we don't want to reschedule the GC, so we return false.
  // If the index is still valid, we MUST hold the strong reference to it until after the fork, to make sure
  // the child process has a valid reference to the index.
  // If we were to try and revalidate the index after the fork, it might already be dropped and the child
  // will exit before sending any data, and might left the parent waiting for data that will never arrive.
  // Attempting to revalidate the index after the fork is also problematic because the parent and child are
  // not synchronized, and the parent might see the index alive while the child sees it as deleted.
  StrongRef early_check = IndexSpecRef_Promote(gc->index);
  if (!StrongRef_Get(early_check)) {
    // Index was deleted
    return false;
  }

  IndexSpec *sp = StrongRef_Get(early_check);
  IndexGC_TakeDeferredDeletes(gc, sp);

  // A single deletion can empty a DENSE block even below the posting threshold.
  // Both policies trim in the parent before deciding whether to clean postings.
  trimDenseBlocks(gc, sp, forced != NULL);

  if (!forced && belowCleanThreshold(StrongRef_Get(early_check), gc->deletedOrUpdatedDocsFromLastRun)) {
    // A cycle sets the interval it re-arms with; a skipped one must too, or a CONFIG SET never
    // reaches an index that stays below the threshold.
    gc->retryIntervalMs = GC_IntervalSecToMs(runIntervalSec());
    IndexSpecRef_Release(early_check);
    return true;
  }

  if (threadPolicyEnabled()) {
    return ThreadCycle_Run(gc, forced, early_check);
  } else {
    return ForkCycle_Run(gc, forced, hook, early_check);
  }
}

static bool periodicCb(void *privdata, GCForcedRun *forced) {
  return IndexGC_RunCycle(privdata, forced, NULL);
}

static void onTerminateCb(void *privdata) {
  IndexGC *gc = privdata;
  size_t deleted_or_updated_docs = atomic_exchange(&gc->deletedOrUpdatedDocsFromLastRun, 0);
  IndexsGlobalStats_DecreaseLogicallyDeleted(deleted_or_updated_docs);
  WeakRef_Release(gc->index);
  RedisModule_FreeThreadSafeContext(gc->ctx);
  rm_free(gc);
}

static void statsCb(RedisModule_Reply *reply, void *gcCtx) {
#define REPLY_KVNUM(k, v) RedisModule_ReplyKV_Double(reply, (k), (v))
  IndexGC *gc = gcCtx;
  if (!gc) return;
  REPLY_KVNUM("bytes_collected", gc->stats.totalCollected);
  REPLY_KVNUM("total_ms_run", gc->stats.totalMSRun);
  REPLY_KVNUM("total_cycles", gc->stats.numCycles);
  REPLY_KVNUM("average_cycle_time_ms", (double)gc->stats.totalMSRun / gc->stats.numCycles);
  REPLY_KVNUM("last_run_time_ms", (double)gc->stats.lastRunTimeMs);
  REPLY_KVNUM("gc_numeric_trees_missed", (double)gc->stats.gcNumericNodesMissed);
  REPLY_KVNUM("gc_blocks_denied", (double)gc->stats.gcBlocksDenied);
}

static void statsForInfoCb(RedisModuleInfoCtx *ctx, void *gcCtx) {
  IndexGC *gc = gcCtx;
  RedisModule_InfoBeginDictField(ctx, "gc_stats");
  RedisModule_InfoAddFieldLongLong(ctx, "bytes_collected", gc->stats.totalCollected);
  RedisModule_InfoAddFieldLongLong(ctx, "total_ms_run", gc->stats.totalMSRun);
  RedisModule_InfoAddFieldLongLong(ctx, "total_cycles", gc->stats.numCycles);
  RedisModule_InfoAddFieldDouble(ctx, "average_cycle_time_ms", (double)gc->stats.totalMSRun / gc->stats.numCycles);
  RedisModule_InfoAddFieldDouble(ctx, "last_run_time_ms", (double)gc->stats.lastRunTimeMs);
  RedisModule_InfoAddFieldDouble(ctx, "gc_numeric_trees_missed", (double)gc->stats.gcNumericNodesMissed);
  RedisModule_InfoAddFieldDouble(ctx, "gc_blocks_denied", (double)gc->stats.gcBlocksDenied);
  RedisModule_InfoEndDictField(ctx);
}

static void deleteOrUpdateCb(void *ctx) {
  IndexGC *gc = ctx;
  ++gc->deletedOrUpdatedDocsFromLastRun;
  IndexsGlobalStats_IncreaseLogicallyDeleted(1);
}

static void getStatsCb(void *gcCtx, InfoGCStats *out) {
  const IndexGC *gc = gcCtx;
  out->totalCollectedBytes = gc->stats.totalCollected;
  out->totalCycles = gc->stats.numCycles;
  out->totalTime = gc->stats.totalMSRun;
  out->lastRunTimeMs = gc->stats.lastRunTimeMs;
}

static long long getIntervalMsCb(void *ctx) {
  IndexGC *gc = ctx;
  return gc->retryIntervalMs;
}

IndexGC *IndexGC_Create(StrongRef spec_ref, GCCallbacks *callbacks) {
  IndexGC *forkGc = rm_calloc(1, sizeof(*forkGc));
  *forkGc = (IndexGC){
      .index = StrongRef_Demote(spec_ref),
      .deletedOrUpdatedDocsFromLastRun = 0,
  };
  forkGc->retryIntervalMs = GC_IntervalSecToMs(runIntervalSec());

  forkGc->cleanNumericEmptyNodes = RSGlobalConfig.gcConfigParams.gcSettings.forkGCCleanNumericEmptyNodes;
  forkGc->ctx = RedisModule_GetDetachedThreadSafeContext(RSDummyContext);

  callbacks->onTerm = onTerminateCb;
  callbacks->periodicCallback = periodicCb;
  callbacks->renderStats = statsCb;
  callbacks->renderStatsForInfo = statsForInfoCb;
  callbacks->getIntervalMs = getIntervalMsCb;
  callbacks->onDelete = deleteOrUpdateCb;
  callbacks->onWrite = NULL; // writes are not tracked for forkGC
  callbacks->onUpdate = deleteOrUpdateCb;
  callbacks->getStats = getStatsCb;

  return forkGc;
}
