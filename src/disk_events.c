/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#ifdef ENABLE_ASSERT
#include "debug_commands.h" // IWYU pragma: keep
#endif

#include "disk_events.h"
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include "config.h"
#include "doc_id_meta.h"
#include "spec.h"
#include "indexes.h"
#include "indexer.h"
#include "doc_types.h"
#include "redismodule.h"
#include "rdb.h"
#include "module.h"
#include "util/workers.h"
#include "dictionary.h"
#include "asm_state_machine.h"
#include "slot_cleanup.h"
#include "coord/rmr/redis_cluster.h"
#include "coord/config.h"
#include "cursor.h"
#include "search_disk.h"
#include "gc/disk_gc.h"
#include "gc/gc.h"
#include "doc_id_meta.h"
#include "module_init_ffi.h"
#include "document_rs.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "search_disk_types.h"
#include "slots_tracker_ffi.h"
#include "util/dict/dict.h"
#include "util/references.h"

static void ServerReadyEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  REDISMODULE_NOT_USED(eid);
  REDISMODULE_NOT_USED(subevent);
  REDISMODULE_NOT_USED(data);
  RS_ASSERT(SearchDisk_IsEnabled());
  RedisModule_Log(ctx, "notice", "Got Server ready event.");
  bool disk_initialized = SearchDisk_Initialize(ctx);
  RS_LOG_ASSERT(disk_initialized, "Search Disk is enabled but could not be initialized")
  if (RSGlobalConfig.numWorkerThreads == 0) {
    RSGlobalConfig.numWorkerThreads = DEFAULT_WORKER_THREADS_FLEX;
    workersThreadPool_SetNumWorkers();
    RedisModule_Log(ctx, "notice", "WORKERS set to 1 (Flex mode default)");
  }
}

// Latched true when a foreground hot-restart save runs (SYNC_RDB_START with SST,
// see PersistenceEvent). On a successful save it stays set, because the save is
// immediately followed by process exit and the shutdown handler below reads it
// to decide whether the on-disk DBs must be preserved for the restart. It is
// cleared again if the save fails (PERSISTENCE_FAILED): the process keeps
// running after a failed save, so a later ordinary shutdown must not mistake the
// stale latch for a successful hot restart and skip the on-disk index deletion.
static bool g_hotRestartSave = false;

// Retire disk indexes on a normal shutdown. Existing StrongRefs keep their
// storage alive until the last query or background job releases the spec.
static void DeleteDiskIndexesOnShutdown(RedisModuleCtx *ctx) {
  if (!specDict_g) {
    return;
  }

  // Mark before waiting for GC so compactions are cancelled first.
  // SearchDisk_MarkIndexForDeletion also disable_compactions(), which cancels the
  // in-flight GC cycle (the GC pool has a single thread) so the wait below returns
  // promptly instead of sitting through a full compaction.
  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    if (sp && sp->diskSpec) {
      SearchDisk_MarkIndexForDeletion(sp->diskSpec);
    }
  }
  dictReleaseIterator(iter);

  DiskGC_LockRunsAndDisable();
  DiskGC_UnlockRuns();

  // The specs are already marked. Unlink through the normal teardown so queued
  // jobs cannot promote them and active jobs keep their database until release.
  Indexes_Free(ctx, specDict_g, false);

#ifdef ENABLE_ASSERT
  SyncPoint_Wait(SYNC_POINT_AFTER_DISK_INDEX_CLOSE);
#endif
}

// Workers are not waited for: one that still holds a dropped index (for example after FLUSHALL)
// finds the disk context closed when it releases it, and SearchDisk_CloseIndex then leaks the
// index instead of closing it. Its files are reclaimed by the startup cleanup of the storage.
void ShutdownDiskClose(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  SlotCleanup_StopDiskJobs();
  RedisModule_Log(ctx, "notice", "%s", "Begin releasing RediSearch DiskAPI resources on shutdown");
  if (!g_hotRestartSave) {
    RedisModule_Log(ctx, "notice", "%s",
                    "Deleting on-disk search indexes on shutdown (not a hot restart)");
    DeleteDiskIndexesOnShutdown(ctx);
  } else {
    // Hot restart preserves the on-disk DBs, but SearchDisk_Close still closes the
    // shared DiskContext; wait out any in-flight disk GC run first so no compaction
    // races that close. The checkpoint (index_spec_open_consistency_window) already
    // disable_compactions()d during the save, so this wait is prompt. Nothing clears
    // sp->diskSpec here, so release the lock immediately — the wait is all we need.
    DiskGC_LockRunsAndDisable();
    DiskGC_UnlockRuns();
  }
  SearchDisk_Close(ctx);
#ifdef ENABLE_ASSERT
  // Lets a worker that holds a dropped index release it now that the context is closed, and keeps
  // the process alive long enough for it to do so.
  SyncPoint_Signal(SYNC_POINT_BEFORE_AREQ_SPEC_RELEASE);
  SyncPoint_Wait(SYNC_POINT_AFTER_DISK_CONTEXT_CLOSE);
#endif
  RedisModule_Log(ctx, "notice", "%s", "End releasing RediSearch DiskAPI resources");
}

// Iterate every live IndexSpec with a disk-backed companion and invoke `fn`
// against the IndexSpec. This must be called from the main thread
static void ForEachIndex(void (*fn)(IndexSpec *)) {
  if (!specDict_g) {
    return;
  }
  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry = NULL;
  while ((entry = dictNext(iter))) {
    StrongRef spec_ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(spec_ref);
    if (sp) {
      RS_ASSERT(sp->diskSpec);
      fn(sp);
    }
  }
  dictReleaseIterator(iter);
}

static void PauseIndexGCScheduling(IndexSpec *sp) {
  if (sp->gc) {
    GCContext_PauseScheduling(sp->gc);
  }
}

static void ResumeIndexGCScheduling(IndexSpec *sp) {
  if (sp->gc) {
    GCContext_ResumeScheduling(sp->gc);
  }
}

static void FlushIndex(IndexSpec *sp) {
  if (sp->diskSpec) {
    SearchDisk_Flush(sp->diskSpec);
  }
}

// ForEachIndex takes a one-argument hook, so the gate flag rides in these two.
static void CloseWindowReopeningGate(IndexSpec *sp) {
  SearchDisk_CloseConsistencyWindow(sp, true);
}

static void CloseWindowKeepingGateClosed(IndexSpec *sp) {
  SearchDisk_CloseConsistencyWindow(sp, false);
}

static bool InForkChild(void) {
  return (RedisModule_GetContextFlags(RSDummyContext) & REDISMODULE_CTX_FLAGS_IS_CHILD) != 0;
}

// Backstop only; the begin hook cancels compactions first, so the expected wait is that
// cycle's cancellation tail. Bounded because it runs on the main thread under the GIL.
#define DISK_GC_CONSISTENCY_DRAIN_TIMEOUT_MS 5000

// TODO(MOD-17856): re-review this state machine's shape -- whether GC_PAUSED and INDEX_HOOKS
// need to be separate parts, and whether Quiesce/Seal and End's dispositions read well.
// What the window is currently holding. One variable rather than three flags, because the
// parts are acquired and released on different events and every unwind has to ask "which of
// these do I still hold?" -- as a bitmask that is one load, and DISK_WINDOW_NONE answers
// "anything at all?".
typedef enum {
  DISK_WINDOW_NONE = 0,
  // The vecsim_disk global lock, which keeps background vector index jobs off on-disk state.
  // The shortest-lived part: POST_CHECKPOINT drops it and PRE_FORK retakes it.
  DISK_WINDOW_VECSIM_LOCK = 1 << 0,
  // The disk GC pause (thread pool plus per-index scheduling). Held PRE_CHECKPOINT..POST_FORK
  // as one hold, and outlives the rest on a hot restart, which stays paused through exit.
  DISK_WINDOW_GC_PAUSED = 1 << 1,
  // The per-index disk hooks. This side owns their pairing, since it is the only side that
  // knows the event sequence: the disk side is told to open once and close once, so it needs
  // no idempotence of its own.
  DISK_WINDOW_INDEX_HOOKS = 1 << 2,
} DiskWindowParts;

static unsigned disk_window_held = DISK_WINDOW_NONE;

static bool DiskConsistencyWindow_IsOpen(void) {
  return disk_window_held != DISK_WINDOW_NONE;
}

bool DiskConsistencyWindow_IsIndexWindowOpen(void) {
  return (disk_window_held & DISK_WINDOW_INDEX_HOOKS) != 0;
}

// One close per open. Two End paths can fire for one failed save - PERSISTENCE_FAILED is gated
// on DiskConsistencyWindow_IsOpen, SST ABORT is not - and the disk side no longer absorbs the
// repeat.
static void CloseIndexWindows(void (*how)(IndexSpec *)) {
  if (disk_window_held & DISK_WINDOW_INDEX_HOOKS) {
    ForEachIndex(how);
    disk_window_held &= ~(unsigned)DISK_WINDOW_INDEX_HOOKS;
  }
}

// Quiesce every background writer that could mutate on-disk state, and tell each index to
// open its window. Runs at the two points that start a window - SST PRE_CHECKPOINT and the
// foreground hot-restart save - and not at PRE_FORK, which inherits this quiesce and needs
// only DiskConsistencyWindow_Seal.
static void DiskConsistencyWindow_Quiesce(void) {
  if (disk_window_held & DISK_WINDOW_INDEX_HOOKS) {
    return;
  }
  if (!(disk_window_held & DISK_WINDOW_GC_PAUSED)) {
    GC_ThreadPoolPause();               // no queued job starts
    ForEachIndex(PauseIndexGCScheduling);  // no timer queues one
    disk_window_held |= DISK_WINDOW_GC_PAUSED;
  }

  SlotCleanup_PauseDiskJobs();
  ForEachIndex(SearchDisk_OpenConsistencyWindow);  // disable + cancel compactions
  disk_window_held |= DISK_WINDOW_INDEX_HOOKS;
}

// Seal the window against what the quiesce cannot stop on its own, immediately before the
// on-disk state is captured. Runs at every capture point, PRE_FORK included: the drain is
// what keeps a disk GC thread from holding one of its own in-memory structures mid-mutation
// when the fork lands, which a child would inherit locked with the owner thread gone, and it
// can only give that guarantee at the moment it runs.
//
// The step order is load-bearing. The quiesce cancelled compactions first, which is what
// lets this drain finish promptly; and flushing last, under the vector consistency lock, is
// what keeps both classes of background writer out of what gets captured.
static void DiskConsistencyWindow_Seal(void) {
  if (!GC_ThreadPoolWaitForPause(DISK_GC_CONSISTENCY_DRAIN_TIMEOUT_MS)) {
    // Cannot decline the snapshot from here - the subevent handler returns void.
    RedisModule_Log(RSDummyContext, "warning",
                    "Disk consistency window: %zu disk GC job(s) still running after %d ms; "
                    "proceeding without the fork-safety guarantee",
                    GC_ThreadPoolJobsInProgress(), DISK_GC_CONSISTENCY_DRAIN_TIMEOUT_MS);
  }

  // After the drain, never before: a GC run needing this lock would deadlock against us.
  VecSimDisk_AcquireConsistencyLock();
  disk_window_held |= DISK_WINDOW_VECSIM_LOCK;

  // Flush last, under the lock. Both classes of background writer are now excluded: the
  // disk GC by the drain, vector jobs by the lock. Flushing inside the quiesce would leave
  // the whole drain as a gap in which vector jobs could dirty on-disk state.
  ForEachIndex(FlushIndex);
}

// Open a full window: quiesce, then seal. Used by the two window-start points, so they cannot
// drift apart on the protocol. Pairs with DiskConsistencyWindow_End.
static void DiskConsistencyWindow_Begin(void) {
  DiskConsistencyWindow_Quiesce();
  DiskConsistencyWindow_Seal();
}

// How much of the window to give back. Which parts are released is correlated - the finalize
// hook and the disk-GC disposition cannot disagree - so it travels as one parameter.
typedef enum {
  // SST POST_CHECKPOINT: the checkpoint is taken but the fork has not happened, so release
  // only the vector lock (which PRE_FORK retakes) and leave the rest held.
  DISK_WINDOW_END_CHECKPOINT,
  // POST_FORK, SST ABORT, or a failed foreground save: the process keeps running.
  DISK_WINDOW_END_RESUME,
  // Successful hot restart: the process exits shortly and the kept on-disk DBs must stay
  // frozen at what restart.rdb serialized, so disk GC stays paused and the numeric
  // consistency gate stays closed.
  DISK_WINDOW_END_HOT_RESTART,
} DiskWindowEnd;

// Give back some or all of the window opened by DiskConsistencyWindow_Begin. Safe on a path
// where it was never opened, or was only partly opened (e.g. SST ABORT): each part is
// released only if held. The parts have different lifetimes - DISK_WINDOW_END_CHECKPOINT
// drops the vector lock but keeps disk GC paused - so an abort between POST_CHECKPOINT and
// PRE_FORK sees the pause held and the lock not.
static void DiskConsistencyWindow_End(DiskWindowEnd how) {
  if (InForkChild()) {
    // Reached because the child fires its own PERSISTENCE_ENDED/FAILED from stopSaving, and
    // sees these bits through COW - not a window this process opened. The child owns no GC
    // threads and must not run the finalize hooks: they re-enable compactions against DB
    // files the parent owns.
    disk_window_held = DISK_WINDOW_NONE;
    return;
  }

  switch (how) {
    case DISK_WINDOW_END_CHECKPOINT:
      // Nothing per-index: the fork still needs the quiesce, and re-seals over it.
      break;

    case DISK_WINDOW_END_HOT_RESTART:
      // Close the hooks but leave the GC paused, so the kept DBs cannot advance past what
      // restart.rdb captured in the moments before the process exits.
      CloseIndexWindows(CloseWindowKeepingGateClosed);
      break;

    case DISK_WINDOW_END_RESUME:
      CloseIndexWindows(CloseWindowReopeningGate);
      if (disk_window_held & DISK_WINDOW_GC_PAUSED) {
        ForEachIndex(ResumeIndexGCScheduling);
        GC_ThreadPoolResume();
        disk_window_held &= ~(unsigned)DISK_WINDOW_GC_PAUSED;
      }
      break;
  }

  // Given back on every path: PRE_FORK retakes it after POST_CHECKPOINT drops it.
  if (disk_window_held & DISK_WINDOW_VECSIM_LOCK) {
    VecSimDisk_ReleaseConsistencyLock();
    disk_window_held &= ~(unsigned)DISK_WINDOW_VECSIM_LOCK;
  }
  if (how == DISK_WINDOW_END_RESUME) {
    SlotCleanup_ResumeDiskJobs();
  }
}


// SST replication event handler.
//
// Dispatches each replication sub-event to the matching per-spec wrapper in
// search_disk.h
//
static void SSTReplicationEvent(RedisModuleCtx *ctx, RedisModuleEvent eid,
                                uint64_t subevent, void *data) {
  REDISMODULE_NOT_USED(eid);
  REDISMODULE_NOT_USED(data);
  RS_ASSERT(SearchDisk_IsEnabled());

  if (!SearchDisk_IsInitialized()) {
    return;
  }

  switch (subevent) {
    case REDISMODULE_SUBEVENT_SST_REPL_PRE_CHECKPOINT:
      RedisModule_Log(ctx, "notice", "SST replication: PRE_CHECKPOINT");
      // Hold the consistency lock across the checkpoint so background vector
      // index jobs cannot mutate on-disk state while the checkpoint is taken.
      // Released at POST_CHECKPOINT (or unwound by ABORT); PRE_FORK re-seals with
      // it. The quiesce this opens stays held through POST_FORK.
      DiskConsistencyWindow_Begin();
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_POST_CHECKPOINT:
      RedisModule_Log(ctx, "notice", "SST replication: POST_CHECKPOINT");
      // No matching disk hook here - OSS handles the checkpoint itself - so this gives back
      // only the vector lock and leaves the quiesce for PRE_FORK to inherit.
      RS_ASSERT(disk_window_held & DISK_WINDOW_VECSIM_LOCK);
      DiskConsistencyWindow_End(DISK_WINDOW_END_CHECKPOINT);
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_PRE_FORK:
      RedisModule_Log(ctx, "notice", "SST replication: PRE_FORK");
      // Seal only: PRE_CHECKPOINT's quiesce still holds (POST_CHECKPOINT released the
      // VecSim lock and nothing else), so what the fork needs is the drain, the lock again,
      // and a flush of everything written since the checkpoint.
      //
      // Asserted rather than handled: the drain only means anything against a paused pool,
      // and Redis guarantees the pairing - a session fires PRE_CHECKPOINT before any fork,
      // and a second SST replica is refused while one is connected. If that ever relaxes,
      // this fires instead of draining a live pool.
      RS_ASSERT(DiskConsistencyWindow_IsIndexWindowOpen());
      DiskConsistencyWindow_Seal();
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_POST_FORK:
      RedisModule_Log(ctx, "notice", "SST replication: POST_FORK");
      RS_ASSERT(disk_window_held & DISK_WINDOW_VECSIM_LOCK);
      DiskConsistencyWindow_End(DISK_WINDOW_END_RESUME);
      break;
    case REDISMODULE_SUBEVENT_SST_REPL_ABORT:
      RedisModule_Log(ctx, "notice", "SST replication: ABORT");
      // Can fire anywhere between PRE_CHECKPOINT and POST_FORK, so either half of the
      // window may or may not be held; End unwinds each only if it is.
      DiskConsistencyWindow_End(DISK_WINDOW_END_RESUME);
      break;
    default:
      RS_LOG_ASSERT_FMT(false, "Received unknown sub-event %llu for SST replication", (unsigned long long)subevent);
      RedisModule_Log(ctx, "warning",
                      "SST replication: unknown sub-event %llu",
                      (unsigned long long)subevent);
      break;
  }
}

// Whether a foreground save with the SST flag on is a hot restart. Flex marks a hot restart
// with REDISMODULE_PERSISTENCE_FLAG_HOT_RESTART and fires no SST replication events around it.
// Every other such save (SAVE, the FLUSHALL save or RM_RdbSave under SST persistence) runs
// inside the window those events open. A server without SST persistence sets neither, and a
// hot restart is its only foreground SST save.
static bool IsHotRestartSave(const RedisModulePersistenceInfo *info) {
  if (info && (info->flags & REDISMODULE_PERSISTENCE_FLAG_HOT_RESTART)) {
    return true;
  }
  return !DiskConsistencyWindow_IsIndexWindowOpen();
}

// Persistence event handler.
// Called on BGSAVE/AOF rewrite start and end.
static void PersistenceEvent(RedisModuleCtx *ctx, RedisModuleEvent eid,
                             uint64_t subevent, void *data) {
  REDISMODULE_NOT_USED(eid);
  RS_ASSERT(SearchDisk_IsEnabled());
  bool useSst = IS_SST_RDB_IN_PROCESS(ctx);

  switch (subevent) {
  case REDISMODULE_SUBEVENT_PERSISTENCE_RDB_START:
    // In a fork child this bit is COW-inherited, not a lock this process holds.
    disk_window_held &= ~(unsigned)DISK_WINDOW_VECSIM_LOCK;
    g_hotRestartSave = false;
    // Async (fork child) save: BGSAVE / replication. This can never be a hot
    // restart (those only happen in the foreground, main-process SYNC_ variant)
    RedisModule_Log(ctx, "notice", "SAVE start mode=%s proc=fork sst=%s",
                    useSst ? "PARTIAL_RDB" : "FULL_RDB", useSst ? "true" : "false");
    if (!useSst) {
      DocIdMeta_SetForgetDocIdMetadata(true);
    }
    break;
  case REDISMODULE_SUBEVENT_PERSISTENCE_SYNC_RDB_START:
    if (!useSst) {
      RedisModule_Log(ctx, "notice", "SAVE start mode=FULL_RDB proc=main sst=false");
      DocIdMeta_SetForgetDocIdMetadata(true);
    } else if (!IsHotRestartSave(data)) {
      // The SST replication events own this save's window: POST_FORK or ABORT closes it.
      RedisModule_Log(ctx, "notice", "SAVE start mode=SST_BACKUP proc=main sst=true");
    } else {
      disk_window_held &= ~(unsigned)DISK_WINDOW_VECSIM_LOCK;
      // Hot restart: a RAM-only RDB (restart.rdb) is being saved in the
      // foreground alongside the on-disk state. No SST replication event fires
      // around it, so open the consistency window here instead.
      RedisModule_Log(ctx, "notice", "SAVE start mode=HOT_RESTART proc=main sst=true disk_index=preserved");
      // Latch so the upcoming shutdown keeps the on-disk DBs (see ShutdownDiskClose).
      g_hotRestartSave = true;
      DiskConsistencyWindow_Begin();
    }
    break;
  case REDISMODULE_SUBEVENT_PERSISTENCE_ENDED:
    if (g_hotRestartSave) {
      // The process exits shortly: resuming GC or reopening the gate would let the kept
      // DBs advance past what restart.rdb captured.
      DiskConsistencyWindow_End(DISK_WINDOW_END_HOT_RESTART);
      RedisModule_Log(ctx, "notice", "SAVE end mode=HOT_RESTART sst=true ok=true");
    } else if (DiskConsistencyWindow_IsOpen()) {
      // Only a fork child's COW copy is released here; in the main process the SST
      // replication events own the window.
      if (InForkChild()) {
        DiskConsistencyWindow_End(DISK_WINDOW_END_RESUME);
      }
      RedisModule_Log(ctx, "notice", "SAVE end mode=SST_BACKUP sst=true ok=true");
    } else if (!useSst) {
      RedisModule_Log(ctx, "notice", "SAVE end mode=FULL_RDB sst=false ok=true");
      DocIdMeta_SetForgetDocIdMetadata(false);
    }
    break;
  case REDISMODULE_SUBEVENT_PERSISTENCE_FAILED:
    if (g_hotRestartSave) {
      // Unwind the window opened at SYNC_RDB_START, re-enabling compactions.
      DiskConsistencyWindow_End(DISK_WINDOW_END_RESUME);
      RedisModule_Log(ctx, "warning", "SAVE end mode=HOT_RESTART sst=true ok=false");
      // The process keeps running, so a later ordinary shutdown must still delete the
      // on-disk indexes (see ShutdownDiskClose).
      g_hotRestartSave = false;
    } else if (DiskConsistencyWindow_IsOpen()) {
      // As on ENDED; in the main process SST ABORT follows and unwinds the window.
      if (InForkChild()) {
        DiskConsistencyWindow_End(DISK_WINDOW_END_RESUME);
      }
      RedisModule_Log(ctx, "warning", "SAVE end mode=SST_BACKUP sst=true ok=false");
    } else if (!useSst) {
      RedisModule_Log(ctx, "notice", "SAVE end mode=FULL_RDB sst=false ok=false");
      DocIdMeta_SetForgetDocIdMetadata(false);
    }
    break;
  }
}

// Jobs can stall after startup on enqueue/storage failure or a checkpoint pause.
// Retry them periodically and reap completed jobs; disk work stays on CleanPool.
static void RetryDiskSlotCleanup(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent,
                                 void *data) {
  if (SearchDisk_IsInitialized() && !g_isLoading) {
    SlotCleanup_RetryDiskJobs();
  }
}

void DiskEvents_Register(RedisModuleCtx *ctx, bool shutdownEventHandled) {
  if (!SearchDisk_IsEnabled()) {
    return;
  }
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_CronLoop, RetryDiskSlotCleanup);

  if (!shutdownEventHandled) {
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Shutdown, ShutdownDiskClose);
  }

  RedisModule_Log(ctx, "notice", "Subscribe to Server ready event");
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_ServerReady, ServerReadyEvent);

  RedisModule_Log(ctx, "notice", "Subscribe to persistence events");
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Persistence, PersistenceEvent);

  RedisModule_Log(ctx, "notice", "Subscribe to SST replication events");
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_SSTReplication, SSTReplicationEvent);
}

#define BIGREDIS_MAX_RAM "bigredis-max-ram"

void DiskEvents_OnConfigChange(RedisModuleCtx *ctx, const char *confName) {
  if (strcmp(confName, BIGREDIS_MAX_RAM) != 0 || !SearchDisk_IsInitialized()) {
    return;
  }
  long long configured_memory_limit = getRedisConfigNumeric(ctx, BIGREDIS_MAX_RAM, 0);
  SearchDisk_UpdateMemoryLimit((size_t)configured_memory_limit);
}

void DiskEvents_OnHideUserDataFromLogsChanged(void) {
  SearchDisk_UpdateLogObfuscation();
}

int DiskEvents_ModuleOptions(void) {
  return SearchDisk_IsEnabled() ? REDISMODULE_OPTIONS_REQUIRE_LOADED_KEYS_IN_RAM : 0;
}

// Latched at any LOADING_*_START when an SST load is staged.
//
// The SST_RDB context flag is reliably ON when a load starts, but the server may
// clear it before LOADING_ENDED fires: a hot restart always does, and an SST
// replication does so once its RDB and SST phases are done, before the final
// ingestion wait. Latching at start lets the LOADING_ENDED handler run the
// finish step regardless of the flag's clear-timing.
static bool g_sstLoadStaged = false;

void DiskEvents_LoadingStarted(bool useSst) {
  if (useSst) {
    g_sstLoadStaged = true;
  }
}

bool DiskEvents_HandleLoadingEnded(RedisModuleCtx *ctx, bool useSst, bool *finishSst) {
  // The server may have cleared the SST_RDB flag before firing this event
  // (see g_sstLoadStaged), so decide from the latch as well as the flag.
  *finishSst = useSst || g_sstLoadStaged;
  g_sstLoadStaged = false;
  if (!SearchDisk_IsEnabled()) {
    return false;
  }
  if (*finishSst) {
    Indexes_FinishSSTReplication(ctx);
  }
  return true;
}

void DiskEvents_LoadingFailed(RedisModuleCtx *ctx) {
  // If the failure happens in the middle of an SST replication round (master
  // aborted, network dropped, validation rejected, etc.) Redis fires LOADING_FAILED.
  // Tear down anything we staged for the round so the next attempt starts from a
  // clean slate.
  // No-op when no specs are staged.
  g_sstLoadStaged = false;
  if (SearchDisk_IsEnabled()) {
    Indexes_AbortSSTReplicationLoading(ctx);
  }
}

void DiskEvents_KeyLoaded(RedisModuleCtx *ctx, RedisModuleString *key) {
  // Without SST the index is rebuilt from the keyspace, so any D-ID the key
  // arrived with names the saving process's documents. Clearing it here, rather
  // than dropping it in docIdMetaRDBLoad, keeps that callback faithful for Flex,
  // which reuses it to read keys back from flash during the load.
  if (SearchDisk_IsEnabled()) {
    DocIdMeta_Clear(ctx, key);
  }
}

void DiskEvents_KeyRestored(RedisModuleCtx *ctx, RedisModuleString *key) {
  if (SearchDisk_IsEnabledForValidation()) {
    DocIdMeta_Clear(ctx, key);
  }
}

bool DiskEvents_HandleKeyTtlChange(RedisModuleCtx *ctx, RedisModuleString *key,
                                   RedisModuleString **changedFields, size_t numChangedFields) {
  if (!SearchDisk_IsEnabled()) {
    return false;
  }
  // Disk-backed indexes still take the full reindex path until they grow an
  // equivalent expiration-only fast path.
  Indexes_UpdateMatchingWithSchemaRules(ctx, key, getDocTypeFromString(key), changedFields, numChangedFields);
  return true;
}

bool DiskEvents_HandleHashFieldExpired(RedisModuleCtx *ctx) {
  if (!SearchDisk_IsEnabled()) {
    return false;
  }
  static bool hexpired_warned = false;
  if (!hexpired_warned && Indexes_Count() > 0) {
    RedisModule_Log(ctx, "warning", "HEXPIRED event is not supported on Search when Flex is enabled. Ignoring HEXPIRED on Search");
    hexpired_warned = true;
  }
  return true;
}

bool DiskEvents_HandleHashFieldTtlChange(RedisModuleCtx *ctx) {
  if (!SearchDisk_IsEnabled()) {
    return false;
  }
  static bool hpexpire_warned = false;
  if (!hpexpire_warned && Indexes_Count() > 0) {
    RedisModule_Log(ctx, "warning", "Field-level expiration is not supported on Search when Flex is enabled. Ignoring HPEXPIRE/HPERSIST on Search");
    hpexpire_warned = true;
  }
  return true;
}
