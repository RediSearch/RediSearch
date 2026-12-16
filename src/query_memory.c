/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "query_memory.h"

#include <math.h>
#include <stdatomic.h>
#include <time.h>

#include "config.h"
#include "query_error_ffi.h"
#include "doc_types.h"
#include "redismodule.h"
#include "util/redis_mem_info.h"

// The trip is logged for diagnosis only; a storm of failing queries must not flood the log.
#define OOM_TRIP_LOG_INTERVAL_MS 10000

RS_Atomic(uint32_t) QueryMemory_ratioReadInterval = QUERY_MEMORY_RATIO_READ_INTERVAL;
RS_Atomic(uint32_t) QueryMemory_pressureArmed = 0;
static _Atomic(float) forcedRatio = -1;
static _Atomic(uint64_t) pressureAtCall = 0;
static _Atomic(uint64_t) checkpointCalls = 0;

void QueryMemoryDebug_SetRatioReadInterval(uint32_t interval) {
  atomic_store_explicit(&QueryMemory_ratioReadInterval, interval, memory_order_relaxed);
}

uint32_t QueryMemory_GetRatioReadInterval(void) {
  return atomic_load_explicit(&QueryMemory_ratioReadInterval, memory_order_relaxed);
}

void QueryMemory_SetForcedRatio(float ratio) {
  atomic_store_explicit(&forcedRatio, ratio, memory_order_relaxed);
}

float QueryMemory_GetForcedRatio(void) {
  return atomic_load_explicit(&forcedRatio, memory_order_relaxed);
}

void QueryMemory_SetPressureAtCall(uint64_t n) {
  atomic_store_explicit(&pressureAtCall, 0, memory_order_relaxed);
  atomic_store_explicit(&checkpointCalls, 0, memory_order_relaxed);
  atomic_store_explicit(&pressureAtCall, n, memory_order_relaxed);
  atomic_store_explicit(&QueryMemory_pressureArmed, n != 0, memory_order_relaxed);
}

uint64_t QueryMemory_GetPressureAtCall(void) {
  return atomic_load_explicit(&pressureAtCall, memory_order_relaxed);
}

uint64_t QueryMemory_GetCheckpointCalls(void) {
  return atomic_load_explicit(&checkpointCalls, memory_order_relaxed);
}

void QueryMemory_ResetFakePressure(void) {
  QueryMemory_SetForcedRatio(-1);
  atomic_store_explicit(&pressureAtCall, 0, memory_order_relaxed);
  atomic_store_explicit(&QueryMemory_pressureArmed, 0, memory_order_relaxed);
  atomic_store_explicit(&checkpointCalls, 0, memory_order_relaxed);
  QueryMemoryDebug_SetRatioReadInterval(QUERY_MEMORY_RATIO_READ_INTERVAL);
}

// Counts the call only while positional pressure is armed, so production pays one relaxed load.
static bool isPressureAtThisCall(void) {
  const uint64_t at = atomic_load_explicit(&pressureAtCall, memory_order_relaxed);
  if (!at) {
    return false;
  }
  return atomic_fetch_add_explicit(&checkpointCalls, 1, memory_order_relaxed) + 1 == at;
}

float QueryMemory_OomThreshold(void) {
  const uint32_t pct = __atomic_load_n(&RSGlobalConfig.queryOomHeadroomPct, __ATOMIC_RELAXED);
  return REDIS_MEMORY_FULL_RATIO + (float)pct / 100.0f;
}

bool QueryMemory_RatioIsOom(float ratio) {
  return ratio >= QueryMemory_OomThreshold();
}

static uint64_t nowMs(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

// Starts at 0, so the first trip logs unless the monotonic clock is under the interval.
static _Atomic(uint64_t) lastTripLogMs = 0;

// The divisor (the memory limit) is not exposed by the module API, only the ratio.
static void logTrip(float ratio, const char *site) {
  const uint64_t now = nowMs();
  uint64_t last = atomic_load_explicit(&lastTripLogMs, memory_order_relaxed);
  if ((last != 0 && now - last < OOM_TRIP_LOG_INTERVAL_MS) ||
      !atomic_compare_exchange_strong_explicit(&lastTripLogMs, &last, now, memory_order_relaxed,
                                               memory_order_relaxed)) {
    return;
  }
  RedisModule_Log(RSDummyContext, "warning",
                  "Query memory guard tripped at %s: used memory ratio %.3f >= threshold %.3f "
                  "(limit 1.0 + search-_query-oom-headroom-pct %u%%)",
                  site, ratio, QueryMemory_OomThreshold(),
                  __atomic_load_n(&RSGlobalConfig.queryOomHeadroomPct, __ATOMIC_RELAXED));
}

static float readRatio(void) {
  const float forced = QueryMemory_GetForcedRatio();
  return forced >= 0 ? forced : RedisMemory_GetUsedMemoryRatioEstimate();
}

static bool oomPolicyIsIgnore(void) {
  // Global like QueryMemoryGuard's, not the request's snapshot. Atomic because this runs on any
  // thread while CONFIG SET writes the policy on the main thread.
  return __atomic_load_n(&RSGlobalConfig.requestConfigParams.oomPolicy, __ATOMIC_RELAXED) ==
         OomPolicy_Ignore;
}

// The memory read of a checkpoint: requests the memory stop under pressure.
static bool memoryStops(QueryRequestLimits *limits, bool forcedPressure, const char *site) {
  if (oomPolicyIsIgnore()) {
    return false;
  }
  const float ratio = forcedPressure ? QueryMemory_OomThreshold() : readRatio();
  if (!QueryMemory_RatioIsOom(ratio)) {
    return false;
  }
  logTrip(ratio, site);
  if (limits) {
    QueryRequestLimits_RequestMemoryStop(limits);
  }
  return true;
}

bool QueryMemory_CheckpointSlow(QueryRequestLimits *limits) {
  if (QueryRequestLimits_IsMemoryStopped(limits)) {
    return true;
  }
  const bool forcedPressure = isPressureAtThisCall();
  if (!QueryMemory_CountCall(limits) && !forcedPressure) {
    return false;
  }
  return QueryMemory_ReadAndReset(limits, forcedPressure);
}

bool QueryMemory_CheckpointExtern(QueryRequestLimits *limits) {
  return QueryMemory_Checkpoint(limits);
}

bool QueryMemory_ReadAndReset(QueryRequestLimits *limits, bool forcedPressure) {
  atomic_store_explicit(&limits->memory.counter, 0, memory_order_relaxed);
  return memoryStops(limits, forcedPressure, "checkpoint");
}

static bool checkpointExact(QueryRequestLimits *limits, const char *site) {
  if (limits && QueryRequestLimits_IsMemoryStopped(limits)) {
    return true;
  }
  return memoryStops(limits, isPressureAtThisCall(), site);
}

bool QueryMemory_CheckpointExact(QueryRequestLimits *limits) {
  return checkpointExact(limits, "exact checkpoint");
}

bool QueryMemory_IsOverLimit(void) {
  return memoryStops(NULL, false, "over-limit read");
}

int QueryMemory_CheckBeforeExecution(QueryRequestLimits *limits, RSOomPolicy oomPolicy,
                                     QueryError *err) {
  RS_ASSERT(limits);
  if (!checkpointExact(limits, "after build") || oomPolicy != OomPolicy_Fail ||
      !QueryRequestLimits_IsMemoryStopped(limits)) {
    return REDISMODULE_OK;
  }
  QueryError_SetCode(err, QUERY_ERROR_CODE_OUT_OF_MEMORY);
  return REDISMODULE_ERR;
}

bool QueryMemory_EntryGuardTrips(void) {
  const float ratio = readRatio();
  if (!QueryMemory_RatioIsOom(ratio)) {
    return false;
  }
  logTrip(ratio, "query start");
  return true;
}
