/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "disk_gc.h"

#include <stdatomic.h>
#include <pthread.h>
#include <stdbool.h>

#include "compound_field_index_ffi.h"
#include "config.h"
#include "module.h"
#include "nested_field.h"
#include "spec.h"
#include "search_disk.h"
#include "vector_index.h"
#include "redismodule.h"
#include "rmalloc.h"
#include "info/global_stats.h"
#include "reply.h"
#include "result_processor.h"
#include "rmutil/rm_assert.h"
#include "search_disk_types.h"

// Explicit handshake between disk GC runs (background GC thread pool) and disk-index
// teardown (main thread, on shutdown), implemented as a readers-writer lock so it does
// not serialize GC:
//   - each GC run holds the READ (shared) lock for its duration, so runs for different
//     indexes can proceed concurrently should the GC pool ever grow past one thread;
//   - teardown holds the WRITE (exclusive) lock, which blocks until every in-flight run
//     drains and stops any new run from starting while teardown closes the disk indexes.
// A plain mutex would work too, but it would force all GC runs to serialize even for
// different indexes — pointless the moment more than one GC thread exists.
//
// Per-index runs are still assumed to be non-overlapping (one run at a time for a given
// index), which is the GC scheduler's responsibility; the read lock only coordinates
// runs against teardown, not runs of the same index against each other.
//
// `g_diskGcDisabled` is a one-way latch, written under the write lock and read under the
// read lock (so the rwlock provides the happens-before). It outlives the lock, so a run
// queued behind teardown bails instead of touching a closed index — see
// docs/design/disk-gc-disabled-flag-rationale.md for why the latch is required and why
// nulling sp->diskSpec is not a substitute.
static pthread_rwlock_t g_diskGcRunLock = PTHREAD_RWLOCK_INITIALIZER;
static bool g_diskGcDisabled = false;

typedef enum {
  DISK_GC_WAIT,             // Skip compaction on this check.
  DISK_GC_CHANGE_PRESSURE,  // Committed document changes meet both thresholds.
  DISK_GC_FILE_PRESSURE,    // A postings column family has reached the L0 file threshold.
  DISK_GC_FORCED,           // A debug request bypasses automatic eligibility.
} DiskGCAdmission;

static const char *const admissionNames[] = {
    [DISK_GC_CHANGE_PRESSURE] = "change-pressure",
    [DISK_GC_FILE_PRESSURE] = "l0-pressure",
    [DISK_GC_FORCED] = "forced",
};

static void recordDeletes(DiskGC *gc, size_t count) {
  IndexsGlobalStats_IncreaseLogicallyDeleted(count);
  atomic_fetch_add(&gc->logicallyDeleted, count);
  atomic_fetch_add(&gc->numChanges, count);
}

static void retireLogicalDeletes(DiskGC *gc, size_t count) {
  size_t pending = atomic_load(&gc->logicallyDeleted);
  size_t retired;
  do {
    // Never subtract another index's contribution if backend accounting disagrees.
    retired = pending < count ? pending : count;
  } while (!atomic_compare_exchange_weak(&gc->logicallyDeleted, &pending, pending - retired));
  IndexsGlobalStats_DecreaseLogicallyDeleted(retired);
}

static void takeDeferredDeletes(DiskGC *gc, IndexSpec *spec) {
  const size_t deferred = IndexSpec_TakeGCDeferredDeletes(spec);
  if (deferred) {
    recordDeletes(gc, deferred);
  }
}

// Record work from completed and interrupted attempts.
// Retire only the document IDs whose markers the backend actually removed.
static void accumulateCycleStats(DiskGC *gc, const DiskGCRunStats *stats) {
  atomic_fetch_add(&gc->totalCollectedBytes, stats->bytes_collected);
  atomic_fetch_add(&gc->totalCycles, (size_t)1);
  atomic_fetch_add(&gc->totalTimeMs, stats->cycle_time_ms);
  atomic_store(&gc->lastRunTimeMs, stats->cycle_time_ms);
  retireLogicalDeletes(gc, stats->num_cleaned_docs);
}

// A NESTED field whose numeric terminals compaction may have emptied, for `dropDrainedTerminals`.
static bool hasDiskNumericTerminals(const FieldSpec *fs) {
  return FIELD_IS(fs, INDEXFLD_T_NESTED) && fs->nestedOpts.compoundIndex &&
         CompoundFieldIndex_IsOnDisk(fs->nestedOpts.compoundIndex) &&
         FieldSpec_NestedTerminalKind(fs) == NestedTerminalKind_Numeric;
}

// Drop the NESTED numeric terminals compaction reported drained: their storage from the disk
// index, without the spec lock, since the drop reads the disk and takes the lock itself; then the
// dropped terminals from RAM, unless a document wrote to one in between.
static void dropDrainedTerminals(IndexSpec *sp) {
  IndexSpec_LockWrite(sp);
  const t_fieldIndex numFields = sp->numFields;
  struct NestedNumericDrop **drops = NULL;
  for (t_fieldIndex i = 0; i < numFields; i++) {
    if (!hasDiskNumericTerminals(&sp->fields[i])) continue;
    if (!drops) drops = rm_calloc(numFields, sizeof(*drops));
    drops[i] = CompoundFieldIndex_BeginNumericDrop(sp->fields[i].nestedOpts.compoundIndex);
  }
  IndexSpec_Unlock(sp);
  if (!drops) return;

  for (t_fieldIndex i = 0; i < numFields; i++) {
    if (!drops[i]) continue;
    for (size_t k = 0; k < NestedNumericDrop_Len(drops[i]); k++) {
      const uint64_t id = NestedNumericDrop_Id(drops[i], k);
      if (SearchDisk_DropNestedNumericTerminal(sp->diskSpec, i, id)) {
        NestedNumericDrop_MarkDropped(drops[i], k);
      }
    }
  }

  IndexSpec_LockWrite(sp);
  for (t_fieldIndex i = 0; i < numFields; i++) {
    // FT.ALTER only appends fields, so field `i` is the one the drop began on.
    if (drops[i]) {
      CompoundFieldIndex_FinishNumericDrop(sp->fields[i].nestedOpts.compoundIndex, drops[i]);
    }
  }
  IndexSpec_Unlock(sp);
  rm_free(drops);
}

static bool periodicCb(void *privdata, GCForcedRun *forced) {
  DiskGC *gc = privdata;
  StrongRef spec_ref = IndexSpecRef_Promote(gc->index);
  IndexSpec *sp = StrongRef_Get(spec_ref);
  if (!sp) {
    if (forced && forced->compactAll) {
      forced->outcome = GC_FORCED_RUN_COMPACT_ALL_INCOMPLETE;
    }
    return false;
  }

  takeDeferredDeletes(gc, sp);

  // Hold the read lock across the whole check-and-run so shutdown teardown
  // (DiskGC_LockRunsAndDisable, which takes the write lock) waits for an in-flight run to
  // finish before it closes the diskSpec, and g_diskGcDisabled stops a new run from
  // starting once teardown has begun. The read lock lets runs for different indexes
  // overlap; it is teardown's write lock that makes this run exclusive with teardown.
  pthread_rwlock_rdlock(&g_diskGcRunLock);

  // Compaction can wait for a flush that only a resume can schedule.
  // Keep eligibility checks under the same teardown/pause gates as the run.
  const bool can_run = !g_diskGcDisabled && sp->diskSpec &&
                       !SearchDisk_IsBackgroundWorkPaused(sp->diskSpec);
  const size_t numChanges = atomic_load(&gc->numChanges);
  DiskGCAdmission admission = forced ? DISK_GC_FORCED : DISK_GC_WAIT;
  if (can_run && !forced) {
    if (numChanges &&
        GC_MeetsCleanThreshold(sp, numChanges, gc->cleanThreshold, gc->cleanRatioPpm)) {
      admission = DISK_GC_CHANGE_PRESSURE;
    } else if (SearchDisk_GCL0Pressure(sp->diskSpec)) {
      admission = DISK_GC_FILE_PRESSURE;
    }
    // Background work may have paused while the worker sampled CF metadata.
    if (admission != DISK_GC_WAIT && SearchDisk_IsBackgroundWorkPaused(sp->diskSpec)) {
      admission = DISK_GC_WAIT;
    }
  }
  if (can_run && admission != DISK_GC_WAIT) {
    DiskGCRunStats stats = {0};
    const DiskGCRunResult result = SearchDisk_RunGC(sp->diskSpec, &stats);
    if (result == DISK_GC_RUN_OK) {
      // Keep changes published during compaction for the next pass.
      atomic_fetch_sub(&gc->numChanges, numChanges);
    }
    // A trim can publish deleted IDs after the first drain but before storage's
    // snapshot. Wait for its write-locked accounting before retiring those IDs.
    IndexSpec_LockRead(sp);
    takeDeferredDeletes(gc, sp);
    accumulateCycleStats(gc, &stats);
    if (forced && result == DISK_GC_RUN_RETRY_REQUIRED) {
      forced->outcome = GC_DISK_FORCED_RUN_RETRY_REQUIRED;
    }
    IndexSpec_Unlock(sp);

    // The vector counterpart of the compaction above, as the RAM fork GC cycle ends. It takes the
    // spec read lock itself, and that lock is not recursive, so the lock above is already released.
    // The tiered disk index only plans moves in memory and queues them, so this does no storage IO.
    VecSim_CallTieredIndexesGC(gc->index);

    // After the cycle's compaction reported which terminals it emptied.
    dropDrainedTerminals(sp);

    // After the cycle, which itself writes to that storage, and here rather than on the main
    // thread, which must not wait on the disk I/O. No separate flush: the compaction flushes the
    // memtables it covers first.
    if (forced && forced->compactAll && result == DISK_GC_RUN_OK) {
      if (!SearchDisk_CompactNonGcStorage(sp->diskSpec)) {
        forced->outcome = GC_FORCED_RUN_COMPACT_ALL_INCOMPLETE;
      }
    }
  } else if (forced && forced->compactAll) {
    forced->outcome = GC_FORCED_RUN_COMPACT_ALL_INCOMPLETE;
  }

  pthread_rwlock_unlock(&g_diskGcRunLock);
  if (can_run && admission != DISK_GC_WAIT && !RS_IsMock) {
    RedisModule_Log(RSDummyContext, REDISMODULE_LOGLEVEL_VERBOSE,
                    "disk GC admission=%s", admissionNames[admission]);
  }
  IndexSpecRef_Release(spec_ref);
  return true;
}

// Take the run lock (write/exclusive) and disable disk GC, blocking until any in-flight
// run finishes. Returns with g_diskGcRunLock HELD so the caller can close the disk indexes
// and clear each sp->diskSpec while it holds the lock — no GC run can be executing or start
// while the write lock is held.
void DiskGC_LockRunsAndDisable(void) {
  pthread_rwlock_wrlock(&g_diskGcRunLock);
  g_diskGcDisabled = true;
}

// Release the run lock taken by DiskGC_LockRunsAndDisable().
void DiskGC_UnlockRuns(void) {
  pthread_rwlock_unlock(&g_diskGcRunLock);
}

void DiskGC_Cleanup(void) {
  // Destroy the module-global disk GC lock on full teardown. Must run after the GC
  // thread pool has been destroyed (RediSearch_CleanupModule) so no GC thread can
  // still hold or take the lock. Only reached on the full-cleanup path
  // (RS_GLOBAL_DTORS / sanitizer builds); on a plain production shutdown the process
  // just exits and the static mutex is reclaimed by the OS.
  pthread_rwlock_destroy(&g_diskGcRunLock);
}

static void onTerminateCb(void *privdata) {
  DiskGC *gc = privdata;
  IndexsGlobalStats_DecreaseLogicallyDeleted(atomic_exchange(&gc->logicallyDeleted, 0));
  WeakRef_Release(gc->index);
  rm_free(gc);
}

static void statsCb(RedisModule_Reply *reply, void *gcCtx) {
#define REPLY_KVNUM(k, v) RedisModule_ReplyKV_Double(reply, (k), (v))
  DiskGC *gc = gcCtx;
  RS_LOG_ASSERT(gc, "DiskGC stats callback invoked with NULL context");
  ssize_t bytes = atomic_load(&gc->totalCollectedBytes);
  size_t total_ms = atomic_load(&gc->totalTimeMs);
  size_t cycles = atomic_load(&gc->totalCycles);
  size_t last_ms = atomic_load(&gc->lastRunTimeMs);
  REPLY_KVNUM("bytes_collected", (double)bytes);
  REPLY_KVNUM("total_ms_run", (double)total_ms);
  REPLY_KVNUM("total_cycles", (double)cycles);
  REPLY_KVNUM("average_cycle_time_ms", cycles ? (double)total_ms / (double)cycles : 0.0);
  REPLY_KVNUM("last_run_time_ms", (double)last_ms);
#undef REPLY_KVNUM
}

static void statsForInfoCb(RedisModuleInfoCtx *ctx, void *gcCtx) {
  DiskGC *gc = gcCtx;
  RS_LOG_ASSERT(gc, "DiskGC stats callback invoked with NULL context");
  ssize_t bytes = atomic_load(&gc->totalCollectedBytes);
  size_t total_ms = atomic_load(&gc->totalTimeMs);
  size_t cycles = atomic_load(&gc->totalCycles);
  size_t last_ms = atomic_load(&gc->lastRunTimeMs);
  RedisModule_InfoBeginDictField(ctx, "gc_stats");
  RedisModule_InfoAddFieldLongLong(ctx, "bytes_collected", bytes);
  RedisModule_InfoAddFieldLongLong(ctx, "total_ms_run", total_ms);
  RedisModule_InfoAddFieldLongLong(ctx, "total_cycles", cycles);
  RedisModule_InfoAddFieldDouble(ctx, "average_cycle_time_ms",
                                 cycles ? (double)total_ms / (double)cycles : 0.0);
  RedisModule_InfoAddFieldDouble(ctx, "last_run_time_ms", (double)last_ms);
  RedisModule_InfoEndDictField(ctx);
}

static void writeCb(void *ctx) {
  DiskGC *gc = ctx;
  atomic_fetch_add(&gc->numChanges, (size_t)1);
}

static void deleteCb(void *ctx) {
  recordDeletes(ctx, 1);
}

static void getStatsCb(void *gcCtx, InfoGCStats *out) {
  const DiskGC *gc = gcCtx;
  out->totalCollectedBytes = atomic_load(&gc->totalCollectedBytes);
  out->totalCycles = atomic_load(&gc->totalCycles);
  out->totalTime = atomic_load(&gc->totalTimeMs);
  out->lastRunTimeMs = (long long)atomic_load(&gc->lastRunTimeMs);
}

static void prepareRunCb(void *gcCtx) {
  DiskGC *gc = gcCtx;
  const GCSettings *settings = &RSGlobalConfig.gcConfigParams.gcSettings;
  gc->cleanThreshold = settings->threadGcCleanThreshold;
  gc->cleanRatioPpm = settings->gcCleanRatioPpm;
}

// Read at each arm, so FT.INFO's effective interval is the one the next timer uses.
static GCTimerPlan nextTimerCb(void *gcCtx) {
  const DiskGC *gc = gcCtx;
  const long long intervalMs =
      GC_IntervalSecToMs(RSGlobalConfig.gcConfigParams.gcSettings.threadGcRunIntervalSec);
  // Spread checks when many indexes on a shard start together.
  const uint64_t jitterLimitMs = (uint64_t)intervalMs / 2;
  return (GCTimerPlan){
      .kind = GC_TIMER_RUN_INTERVAL,
      .intervalMs = intervalMs + (long long)(gc->intervalJitterSeed % (jitterLimitMs + 1))};
}

DiskGC *DiskGC_Create(StrongRef spec_ref, GCCallbacks *callbacks) {
  RS_LOG_ASSERT(SearchDisk_IsEnabled(), "Disk GC is not enabled");
  RS_LOG_ASSERT(SearchDisk_IsInitialized(), "Search Disk is not initialized");
  IndexSpec *spec = StrongRef_Get(spec_ref);
  RS_ASSERT_ALWAYS(spec && spec->diskSpec);
  // Restore opens the disk handle before starting GC, so these existing markers
  // have no notifications to replay. Charge them once before indexing resumes.
  const uint64_t restoredDeletes = SearchDisk_GetDeletedIdsCount(spec->diskSpec);
  RS_ASSERT_ALWAYS(restoredDeletes <= SIZE_MAX);
  DiskGC *gc = rm_calloc(1, sizeof(*gc));
  *gc = (DiskGC){
      .index = StrongRef_Demote(spec_ref),
      .logicallyDeleted = 0,
  };
  if (!RS_IsMock) {
    RedisModule_GetRandomBytes((unsigned char *)&gc->intervalJitterSeed, sizeof(gc->intervalJitterSeed));
  }
  recordDeletes(gc, (size_t)restoredDeletes);
  prepareRunCb(gc);

  callbacks->prepareRun = prepareRunCb;
  callbacks->onTerm = onTerminateCb;
  callbacks->periodicCallback = periodicCb;
  callbacks->renderStats = statsCb;
  callbacks->renderStatsForInfo = statsForInfoCb;
  callbacks->nextTimer = nextTimerCb;
  callbacks->onDelete = deleteCb;
  callbacks->onWrite = writeCb;
  callbacks->onUpdate = deleteCb;
  callbacks->getStats = getStatsCb;

  return gc;
}
