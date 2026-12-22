/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "op_block_client.h"
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

#include "gc.h"
#include "index_gc.h"
#include "disk_gc.h"
#include "config.h"
#include "redismodule.h"
#include "rmalloc.h"
#include "module.h"
#include "thpool/thpool.h"
#include "rmutil/rm_assert.h"
#include "util/logging.h"
#include "redisearch.h"
#include "result_processor.h"
#include "debug_commands.h"
#include "util/module_timer.h"
#include "spec.h"

static redisearch_thpool_t *gcThreadpool_g = NULL;
GilGate gcGilGate_g = GIL_GATE_INIT;
// GCSchedFlags bits seeded into every GCContext created from here on, so one created while a
// consistency window is already open starts paused; live ones are paused and resumed by
// walking IndexSpec->gc. Guarded by the GIL.
static unsigned gcNewContextSchedFlags_g = GC_SCHED_NONE;

typedef struct GCDebugTask {
  GCContext* gc;
  RedisModuleBlockedClient* bClient;
  GCForcedRun forced;
} GCDebugTask;

static GCDebugTask *GCDebugTaskCreate(GCContext *gc, RedisModuleBlockedClient* bClient,
                                      GCForcedRun forced) {
  GCDebugTask *task = rm_new(GCDebugTask);
  task->gc = gc;
  task->bClient = bClient;
  task->forced = forced;
  return task;
}

void GCForcedRunOutcomeFree(RedisModuleCtx* ctx, void* privdata) {
  rm_free(privdata);
}

GCContext* GCContext_CreateGC(StrongRef spec_ref, uint32_t gcPolicy) {
  GCContext* ret = rm_calloc(1, sizeof(GCContext));
  if (gcNewContextSchedFlags_g != GC_SCHED_NONE) {
    RS_AtomicUintFetchOrRelaxed(&ret->schedFlags, gcNewContextSchedFlags_g);
  }
  switch (gcPolicy) {
    case GCPolicy_Fork:
      ret->gcCtx = IndexGC_Create(spec_ref, &ret->callbacks);
      break;
    case GCPolicy_Disk:
      ret->gcCtx = DiskGC_Create(spec_ref, &ret->callbacks);
      ret->diskGC = true;
      break;
    default:
      RS_LOG_ASSERT(false, "Invalid GC policy");
      break;
  }
  return ret;
}

static void timerCallback(RedisModuleCtx* ctx, void* data);
static void taskCallback(void* data);

bool GCContext_RunPending(const GCContext* gc) {
  return (RS_AtomicUintLoadRelaxed(&gc->schedFlags) & GC_SCHED_RUN_PENDING) != 0;
}

static bool GCContext_IsSchedulingPaused(GCContext* gc) {
  return (RS_AtomicUintLoadRelaxed(&gc->schedFlags) & GC_SCHED_PAUSED) != 0;
}

long long GC_TimerDelayMs(long long intervalMs, unsigned long draw) {
  if (intervalMs <= 0) {
    return 0;
  }
  // A longer timer cannot be armed, so the cycle runs early. That costs little: a cycle that finds
  // nothing to collect is skipped cheaply.
  if (intervalMs >= RS_MAX_TIMER_DELAY_MS) {
    return RS_MAX_TIMER_DELAY_MS;
  }
  // Randomness avoids congestion by GCs from different shards. Both terms are below INT_MAX, so
  // the sum cannot overflow.
  const long long delayMs = intervalMs + (long long)(draw % (unsigned long)intervalMs);
  return delayMs < RS_MAX_TIMER_DELAY_MS ? delayMs : RS_MAX_TIMER_DELAY_MS;
}

static bool GCTimerPlan_Equal(GCTimerPlan a, GCTimerPlan b) {
  return a.kind == b.kind && a.intervalMs == b.intervalMs;
}

bool GC_MeetsCleanThreshold(IndexSpec* sp, size_t changes, size_t threshold, size_t ppm) {
  if (changes < threshold) return false;
  if (ppm == 0) return true;

  IndexSpec_LockRead(sp);
  const size_t liveDocs = sp->stats.scoring.numDocuments;
  IndexSpec_Unlock(sp);

  // Scale the quotient and remainder separately to avoid overflowing the product.
  const size_t scale = GC_CLEAN_RATIO_PPM_SCALE;
  const size_t ratioThreshold = liveDocs / scale * ppm + (uint64_t)(liveDocs % scale) * ppm / scale;
  return changes >= ratioThreshold;
}

long long GCContext_NextPeriodMs(const GCContext* gc, long long intervalMs) {
  // Disk GC bounds its jitter in its interval callback. In-memory thread cycles fork nothing, and
  // the pool already bounds how many run at once.
  if (gc->diskGC || RSGlobalConfig.gcConfigParams.gcPolicy == GCPolicy_Thread) {
    return GC_TimerDelayMs(intervalMs, 0);
  }
  // Spread forks of indexes and shards that would otherwise start together. The jitter needs no
  // strong randomness; Redis's generator is just the one at hand.
  unsigned long draw;
  RedisModule_GetRandomBytes((unsigned char*)&draw, sizeof(draw));
  return GC_TimerDelayMs(intervalMs, draw);
}

// Main thread only -- arming off it is unsafe even under the GIL (MOD-17309). Callable blindly;
// the no-timer-while-a-run-is-pending invariant comes from QueueRun declining, timerCallback
// zeroing timerID and a forced run disarming it, not from the RunPending check here. A spec
// paused for a consistency window arms nothing; the window's resume re-arms it.
static bool GCContext_ArmTimer(GCContext* gc) {
  if (!gc->enabled || gc->timerID || GCContext_RunPending(gc) ||
      GCContext_IsSchedulingPaused(gc)) {
    return false;
  }
  if (RS_IsMock) {
    return false;  // the unit-test harness has no timers
  }
  const GCTimerPlan plan = gc->callbacks.nextTimer(gc->gcCtx);
  IncrementGCTimerArm();
  gc->timerID = RedisModule_CreateTimer(RSDummyContext, GCContext_NextPeriodMs(gc, plan.intervalMs),
                                        timerCallback, gc);
  if (gc->timerID == 0) {
    RedisModule_Log(RSDummyContext, "warning", "GC did not schedule next collection");
    return false;
  }
  gc->armedPlan = plan;
  return true;
}

static void GCContext_DisarmTimer(GCContext* gc) {
  if (gc->timerID) {
    RedisModule_StopTimer(RSDummyContext, gc->timerID, NULL);
    gc->timerID = 0;
  }
}

// A queued pass owns the context until the worker hands it back to the main thread.
static bool GCContext_PrepareRun(GCContext* gc) {
  if (RS_AtomicUintFetchOrRelaxed(&gc->schedFlags, GC_SCHED_RUN_PENDING) & GC_SCHED_RUN_PENDING) {
    return false;
  }
  if (gc->callbacks.prepareRun) {
    gc->callbacks.prepareRun(gc->gcCtx);
  }
  return true;
}

#ifdef ENABLE_ASSERT
static RS_Atomic(bool) failNextSubmit_g;

void GC_FailNextSubmitForTests(void) {
  RS_AtomicBoolStoreRelaxed(&failNextSubmit_g, true);
}
#endif

// Puts a claimed run on the GC pool. Marks it queued first, so the worker's
// clear in runPass can never come before the set. Returns false when the pool
// took nothing, with RUN_PENDING and TASK_QUEUED already cleared again.
static bool GCContext_Submit(GCContext* gc, void (*fn)(void*), void* arg) {
  const unsigned prev = RS_AtomicUintFetchOrRelaxed(&gc->schedFlags, GC_SCHED_TASK_QUEUED);
  RS_ASSERT((prev & GC_SCHED_RUN_PENDING) && !(prev & GC_SCHED_TASK_QUEUED));
  bool failed;
#ifdef ENABLE_ASSERT
  // Skip the real submit: a job queued behind a reported failure would run against state the
  // caller has already freed.
  if (RS_AtomicBoolLoadRelaxed(&failNextSubmit_g)) {
    RS_AtomicBoolStoreRelaxed(&failNextSubmit_g, false);
    failed = true;
  } else
#endif
  {
    failed = redisearch_thpool_add_work(gcThreadpool_g, fn, arg, THPOOL_PRIORITY_HIGH) != 0;
  }
  if (failed) {
    RS_AtomicUintFetchAndRelaxed(&gc->schedFlags,
                                 ~(unsigned)(GC_SCHED_RUN_PENDING | GC_SCHED_TASK_QUEUED));
  }
  return !failed;
}

bool GCContext_HasQueuedTask(const GCContext* gc) {
  return (RS_AtomicUintLoadRelaxed(&gc->schedFlags) & GC_SCHED_TASK_QUEUED) != 0;
}

static void GCContext_QueueRun(GCContext* gc) {
  if (!GCContext_PrepareRun(gc)) {
    return;  // that run's tail re-arms
  }
  // Only after the claim: a run that already holds the context may be reading what this writes.
  if (gc->callbacks.onQueueRun) {
    gc->callbacks.onQueueRun(gc->gcCtx);
  }
  if (!GCContext_Submit(gc, taskCallback, gc)) {
    // No run is coming to re-arm, so without this the index loses collection for the life of the
    // process.
    GCContext_ArmTimer(gc);
  }
}

// Answer a forced run's caller, if it has one, and free the task.
static void GCDebugTask_Finish(GCDebugTask *task) {
  // The outcome outlives this task, so the reply gets its own copy.
  if (task->bClient) {
    GCForcedRunOutcome *outcome = rm_new(GCForcedRunOutcome);
    *outcome = task->forced.outcome;
    RedisModule_UnblockClient(task->bClient, outcome);
  }
  rm_free(task);
}

// Posted from the GC thread, run on the main thread. The pass keeps RUN_PENDING until here,
// so nothing could arm a timer or queue a run while the post was in flight. The interval is
// read here rather than by the pass, so a change that lands while the post is in flight is
// not missed.
static void rearmOneShotCb(void* data) {
  GCContext* gc = data;
  RS_AtomicUintFetchAndRelaxed(&gc->schedFlags, ~(unsigned)GC_SCHED_RUN_PENDING);
  if (GCContext_ArmTimer(gc)) {
    IncrementGCTimerArmFromOneShot();
  }
}

// rearmOneShotCb for a forced run, whose caller is answered only now, so that a command it
// sends next finds RUN_PENDING free.
static void forcedRearmOneShotCb(void* data) {
  GCDebugTask *task = data;
  rearmOneShotCb(task->gc);
  GCDebugTask_Finish(task);
}

// One pass of `gc`, scheduled, or forced by `task`, which holds `gc`.
static void runPass(GCContext* gc, GCDebugTask *task) {
  // Before the sync point below, so a test parked there sees the run as executing.
  RS_AtomicUintFetchAndRelaxed(&gc->schedFlags, ~(unsigned)GC_SCHED_TASK_QUEUED);

  // Test hook (ENABLE_ASSERT): park before the pass starts, with RUN_PENDING held and no GIL --
  // this pass never takes it, the re-arm it posts runs on the main thread. Lets a test drive
  // the scheduling guards against a real in-flight run rather than racing one.
#ifdef ENABLE_ASSERT
  SyncPoint_Wait(SYNC_POINT_GC_TASK_START);
#endif

  bool keep_running = gc->callbacks.periodicCallback(gc->gcCtx, task ? &task->forced : NULL);

  if (keep_running) { // The common case
    // The index was not freed. Hand the re-arm to the main thread.
    if (RS_IsMock) {  // the unit-test harness has no event loop
      RS_AtomicUintFetchAndRelaxed(&gc->schedFlags, ~(unsigned)GC_SCHED_RUN_PENDING);
      if (task) {
        GCDebugTask_Finish(task);
      }
      return;
    }

    // Test hook (ENABLE_ASSERT): park with the pass over but the re-arm not yet posted -- the
    // window a drop can overtake, where RUN_PENDING is held by a run that no longer exists.
#ifdef ENABLE_ASSERT
    SyncPoint_Wait(SYNC_POINT_GC_BEFORE_REARM_POST);
#endif

    if (task) {
      RedisModule_EventLoopAddOneShot(forcedRearmOneShotCb, task);
    } else {
      RedisModule_EventLoopAddOneShot(rearmOneShotCb, gc);
    }
  } else {
    // The index was freed. RUN_PENDING is still set for this run, so no timer is armed and no
    // second run is queued -- free inline, which keeps the GC pool join in GC_ThreadPoolDestroy
    // as the guarantee that this happens at shutdown.
    RedisModule_Log(RSDummyContext, REDISMODULE_LOGLEVEL_VERBOSE, "GC %p: Self-Terminating. Index was freed.", gc);
    if (task) {
      GCDebugTask_Finish(task);
    }
    gc->callbacks.onTerm(gc->gcCtx);
    rm_free(gc);
  }
}

static void taskCallback(void* data) {
  runPass(data, NULL);
}

static void debugTaskCallback(void* data) {
  GCDebugTask *task = data;
  runPass(task->gc, task);
}

static void timerCallback(RedisModuleCtx* ctx, void* data) {
  GCContext* gc = data;
  gc->timerID = 0;  // the timer that just fired is gone

  if (!gc->enabled || GCContext_IsSchedulingPaused(gc)) {
    return;  // the resume path re-arms
  }
  if (RedisModule_AvoidReplicaTraffic && RedisModule_AvoidReplicaTraffic()) {
    // If slave traffic is not allowed it means that there is a state machine running
    // we do not want to run any GC which might cause a FORK process to start for example.
    // Its better to just avoid it.
    GCContext_ArmTimer(gc);
    return;
  }
  GCContext_QueueRun(gc);
}

void GCContext_StartNow(GCContext* gc) {
  RS_LOG_ASSERT_FMT(!gc->enabled && gc->timerID == 0,
                    "GC %p: StartNow called while GC is already running", gc);
  gc->enabled = true;
  if (GCContext_IsSchedulingPaused(gc)) {
    return;  // the resume path arms a timer instead
  }
  GCContext_QueueRun(gc);
}

void GCContext_Start(GCContext* gc) {
  gc->enabled = true;
  GCContext_ArmTimer(gc);
}

bool GCContext_BeginDrop(GCContext* gc) {
  // The mock harness has no GC pool and frees the GC inside `IndexSpec_Free`.
  if (RS_IsMock) {
    return false;
  }
  // Re-enable unconditionally, before deciding anything else. A run in flight is about to
  // choose whether to re-arm, and if this GC was stopped that choice is the difference between
  // the timer eventually discovering the drop and nothing ever doing so. A no-op when already
  // enabled, which is why it cannot disturb the ordinary path below.
  gc->enabled = true;
  // Same for a consistency-window pause, and for the same reason -- the window's resume
  // re-derives its set by walking specDict_g, which this spec is about to leave.
  RS_AtomicUintFetchAndRelaxed(&gc->schedFlags, ~(unsigned)GC_SCHED_PAUSED);
  // An armed timer, or a run in flight (which now re-arms), will discover the drop on its own --
  // the mechanism `IndexSpec_Free` already relies on. Leave those alone: a run in flight also
  // frees this context itself, on the GC thread and without the GIL, as soon as the unlink makes
  // its promote fail, so it must not be touched after the unlink either. Reading the bit is
  // safe: that run's tail clears it under the GIL, and only the main thread ever sets it.
  if (gc->timerID != 0 || GCContext_RunPending(gc)) {
    return false;
  }
  // Neither exists, so nothing would discover the drop -- the state `GC_STOP_SCHEDULE` leaves
  // behind once its run has finished. Queue one after the unlink.
  return true;
}

void GCContext_FinishDrop(GCContext* gc) {
  // `GCContext_BeginDrop` returned true, so there is no timer to collide with: it established
  // `timerID == 0`, and only the main thread -- us, without yielding since -- arms one.
  GCContext_QueueRun(gc);
}

void GCContext_StopFutureRuns(GCContext* gc) {
  gc->enabled = false;
  GCContext_DisarmTimer(gc);
}

bool GCContext_IsEnabled(const GCContext* gc) {
  return gc->enabled;
}

void GCContext_OnIntervalChanged(GCContext* gc) {
  if (!gc) {
    return;
  }
  // A live timer means no run holds RUN_PENDING, GC is enabled and scheduling is not paused --
  // every path that leaves those states disarms -- so the re-arm below cannot decline.
  if (!gc->timerID || gc->armedPlan.kind != GC_TIMER_RUN_INTERVAL) {
    return;
  }
  // Compared with what the timer was armed with, not with the interval before the change: a
  // repeated change must not postpone GC, and a CONFIG SET since the arm still counts.
  if (GCTimerPlan_Equal(gc->callbacks.nextTimer(gc->gcCtx), gc->armedPlan)) {
    return;
  }
  GCContext_DisarmTimer(gc);
  GCContext_ArmTimer(gc);
}

bool GCContext_GetTimerInfo(const GCContext* gc, GCTimerPlan* plan, long long* remainingMs) {
  if (!gc->timerID) {
    return false;
  }
  *plan = gc->armedPlan;
  uint64_t remaining = 0;
  if (RedisModule_GetTimerInfo(RSDummyContext, gc->timerID, &remaining, NULL) != REDISMODULE_OK) {
    return false;
  }
  *remainingMs = (long long)remaining;
  return true;
}

void GCContext_PauseScheduling(GCContext* gc) {
  if (!gc) {
    return;
  }
  RS_AtomicUintFetchOrRelaxed(&gc->schedFlags, GC_SCHED_PAUSED);
  GCContext_DisarmTimer(gc);
}

void GCContext_ResumeScheduling(GCContext* gc) {
  if (!gc || !GCContext_IsSchedulingPaused(gc)) {
    return;
  }
  // Clearing PAUSED and reading RUN_PENDING is one read-modify-write, so this cannot see a
  // half-updated word. A run that outlived the window re-arms from its own one-shot; arming
  // here as well would leave two live timers for one GC, the first of them orphaned.
  const unsigned prev =
      RS_AtomicUintFetchAndRelaxed(&gc->schedFlags, ~(unsigned)GC_SCHED_PAUSED);
  if (!(prev & GC_SCHED_RUN_PENDING)) {
    GCContext_ArmTimer(gc);
  }
}

void GCContext_StopMock(GCContext* gc) {
  gc->callbacks.onTerm(gc->gcCtx);
  rm_free(gc);
}

void GCContext_RenderStats(GCContext* gc, RedisModule_Reply* reply) {
  gc->callbacks.renderStats(reply, gc->gcCtx);
}

void GCContext_RenderStatsForInfo(GCContext* gc, RedisModuleInfoCtx* ctx) {
  gc->callbacks.renderStatsForInfo(ctx, gc->gcCtx);
}

void GCContext_OnDelete(GCContext* gc) {
  if (gc->callbacks.onDelete) {
    gc->callbacks.onDelete(gc->gcCtx);
  }
}

void GCContext_OnWrite(GCContext* gc) {
  if (gc->callbacks.onWrite) {
    gc->callbacks.onWrite(gc->gcCtx);
  }
}

void GCContext_OnUpdate(GCContext* gc) {
  if (gc->callbacks.onUpdate) {
    gc->callbacks.onUpdate(gc->gcCtx);
  }
}

void GCContext_GetStats(GCContext* gc, InfoGCStats* out) {
  gc->callbacks.getStats(gc->gcCtx, out);
}

// Main thread only. A forced run holds RUN_PENDING like a scheduled one, so the two never
// overlap on one index however many GC threads there are. These are debug commands, so one that
// finds a run in flight does not wait for it: it fails, and the caller retries.
static GCForcedRunOutcome GCContext_CommonForceInvoke(GCContext* gc, RedisModuleBlockedClient* bc,
                                                      GCForcedRun forced) {
  GCDebugTask *task = GCDebugTaskCreate(gc, bc, forced);
  if (!GCContext_PrepareRun(gc)) {
    task->forced.outcome = GC_FORCED_RUN_BUSY;
    GCDebugTask_Finish(task);
    return GC_FORCED_RUN_BUSY;
  }
  // A scheduled run starts from its timer, which is gone by then; a forced one can find it still
  // armed. Disarm it, as no timer may outlive a pending run: a run that finds the index dropped
  // frees this context, and the timer would then fire on it. The run's tail re-arms.
  GCContext_DisarmTimer(gc);
  if (!GCContext_Submit(gc, debugTaskCallback, task)) {
    // Nothing re-arms the timer disarmed above.
    GCContext_ArmTimer(gc);
    task->forced.outcome = GC_FORCED_RUN_FAILED;
    GCDebugTask_Finish(task);
    return GC_FORCED_RUN_FAILED;
  }
  return GC_FORCED_RUN_OK;
}

void GCContext_ForceInvoke(GCContext* gc, RedisModuleBlockedClient* bc, GCForcedRun forced) {
  GCContext_CommonForceInvoke(gc, bc, forced);
}

GCForcedRunOutcome GCContext_ForceBGInvoke(GCContext* gc, GCForcedRun forced) {
  return GCContext_CommonForceInvoke(gc, NULL, forced);
}

static void GCContext_UnblockClient(void* data) {
  OpBlockClient_Unblock(data);
}

// Whether the GC pool has no job queued and none running; the stats are read under its lock,
// so a job being taken off a queue is counted on one side or the other.
static bool GC_ThreadPoolIdle(void) {
  thpool_stats stats = redisearch_thpool_get_stats(gcThreadpool_g);
  return !stats.high_priority_pending_jobs && !stats.low_priority_pending_jobs &&
         !stats.admin_priority_pending_jobs && !stats.num_jobs_in_progress;
}

static void waitForIdleCb(RedisModuleCtx* ctx, void* bc) {
  if (GC_ThreadPoolIdle()) {
    // A run that just ended may have posted its re-arm; answering through the same queue lets it
    // run first, so the caller finds the index's RUN_PENDING free.
    RedisModule_EventLoopAddOneShot(GCContext_UnblockClient, bc);
  } else {
    RedisModule_CreateTimer(ctx, 1, waitForIdleCb, bc);
  }
}

// Main thread only: polls until the GC pool is idle, every GC thread included.
void GCContext_WaitForAllOperations(RedisModuleBlockedClient* bc) {
  waitForIdleCb(RSDummyContext, bc);
}

// Cycles of different indexes run in parallel only under the thread policy: fork cycles all
// compete for Redis' single child slot.
static size_t GC_ThreadPoolDesiredSize(void) {
  const GCConfig *gc = &RSGlobalConfig.gcConfigParams;
  return gc->gcPolicy == GCPolicy_Thread ? gc->gcThreads : 1;
}

void GC_ThreadPoolStart() {
  if (gcThreadpool_g == NULL) {
    GilGate_Reset(&gcGilGate_g);
    gcThreadpool_g = redisearch_thpool_create(GC_ThreadPoolDesiredSize(), DEFAULT_HIGH_PRIORITY_BIAS_THRESHOLD, LogCallback, "gc");
  }
}

void GC_ThreadPoolSetSize(void) {
  if (gcThreadpool_g == NULL) {
    return;  // created at its size once the module starts its GCs
  }
  const size_t want = GC_ThreadPoolDesiredSize();
  const size_t have = redisearch_thpool_get_num_threads(gcThreadpool_g);
  if (want > have) {
    redisearch_thpool_add_threads(gcThreadpool_g, want - have);
  } else if (want < have && !redisearch_thpool_paused(gcThreadpool_g)) {
    // A reduction is a job, which a paused queue would not run; GC_ThreadPoolResume reapplies
    // the size once the consistency window that paused it closes.
    redisearch_thpool_schedule_config_reduce_threads_job(gcThreadpool_g, have - want, false);
  }
}

void GC_ThreadPoolDestroy() {
  if (gcThreadpool_g != NULL) {
    if (redisearch_thpool_paused(gcThreadpool_g)) {
      gcNewContextSchedFlags_g &= ~GC_SCHED_PAUSED;
      redisearch_thpool_resume_threads(gcThreadpool_g);
    }
    GilGate_BeginJoin(&gcGilGate_g);
    redisearch_thpool_destroy(gcThreadpool_g);
    gcThreadpool_g = NULL;
  }
}

void GC_ThreadPoolPause(void) {
  gcNewContextSchedFlags_g |= GC_SCHED_PAUSED;
  if (gcThreadpool_g) {
    redisearch_thpool_pause_threads_no_wait(gcThreadpool_g);
  }
}

bool GC_ThreadPoolWaitForPause(long timeoutMs) {
  if (!gcThreadpool_g) {
    return true;
  }
  // The queue is already flagged paused, so no new job can start; wait only for the running
  // ones to return. Bounded because this runs on the main thread with the GIL held -- an
  // unbounded spin here stalls the whole shard.
  struct timespec start;
  clock_gettime(CLOCK_MONOTONIC, &start);
  while (redisearch_thpool_num_jobs_in_progress(gcThreadpool_g)) {
#ifdef ENABLE_ASSERT
    // Only reached while a job is still in progress, so this is the only place that can
    // release a disk-GC writer parked mid-mutation: drop the drain and it stays parked, and
    // the capture behind it never completes. Signal disarms, so the repeat costs a name
    // lookup.
    SyncPoint_Signal(SYNC_POINT_NUMERIC_MAP_WRITE_LOCKED);
#endif
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    long elapsedMs = (now.tv_sec - start.tv_sec) * 1000 + (now.tv_nsec - start.tv_nsec) / 1000000;
    if (elapsedMs >= timeoutMs) {
      return false;
    }
    usleep(100);
  }
  return true;
}

size_t GC_ThreadPoolNumThreads(void) {
  return gcThreadpool_g ? redisearch_thpool_get_num_threads(gcThreadpool_g) : 0;
}

size_t GC_ThreadPoolThreadsAlive(void) {
  return gcThreadpool_g ? redisearch_thpool_get_stats(gcThreadpool_g).num_threads_alive : 0;
}

size_t GC_ThreadPoolJobsInProgress(void) {
  return gcThreadpool_g ? redisearch_thpool_num_jobs_in_progress(gcThreadpool_g) : 0;
}

void GC_ThreadPoolResume(void) {
  gcNewContextSchedFlags_g &= ~GC_SCHED_PAUSED;
  if (gcThreadpool_g && redisearch_thpool_paused(gcThreadpool_g)) {
    redisearch_thpool_resume_threads(gcThreadpool_g);
    GC_ThreadPoolSetSize();  // a shrink requested while paused waited for this
  }
}

void GC_ThreadPoolAddJobForTests(void (*fn)(void*), void* arg) {
  if (gcThreadpool_g) {
    redisearch_thpool_add_work(gcThreadpool_g, fn, arg, THPOOL_PRIORITY_HIGH);
  }
}
