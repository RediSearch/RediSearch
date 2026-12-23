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

#include "config.h"
#include "module.h"
#include "query_error_ffi.h"
#include "redismodule.h"
#include "search_disk.h"
#include "util/redis_mem_info.h"

RS_Atomic(uint32_t) QueryMemory_ratioReadInterval = QUERY_MEMORY_RATIO_READ_INTERVAL;
RS_Atomic(uint32_t) QueryMemory_pressureArmed = 0;
static _Atomic(float) forcedRatio = -1;
// The ratio at which queries stop, over the denominator of the used-memory ratio estimate. Starts
// at the default headroom, which is also the answer when no limit is known.
static _Atomic(float) oomThreshold = 1.0f + DEFAULT_QUERY_OOM_HEADROOM_PCT / 100.0f;
// The limits oomThreshold was computed from, kept for FT.DEBUG.
static _Atomic(uint64_t) cachedRamLimit = 0;
static _Atomic(uint64_t) cachedProcessMemLimit = 0;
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

float QueryMemory_ComputeOomThreshold(uint64_t ramLimit, uint64_t processMemLimit,
                                      uint32_t headroomPct, uint32_t processMemPct) {
  // Computed in doubles and rounded to float once, so 18% gives exactly 1.18f.
  const double headroom = 1.0 + headroomPct / 100.0;
  const double share = processMemPct / 100.0;
  if (processMemLimit == 0) {
    // Redis divides by ramLimit (or by nothing, and the estimate is 0).
    return (float)headroom;
  }
  if (ramLimit == 0 || processMemLimit < ramLimit) {
    // Redis divides by processMemLimit. A set ramLimit is above it, so its headroom never binds.
    return (float)share;
  }
  // Redis divides by ramLimit: the headroom, but never past the share of processMemLimit.
  return (float)fmin(headroom, share * (double)processMemLimit / (double)ramLimit);
}

void QueryMemory_SetOomThreshold(float threshold) {
  atomic_store_explicit(&oomThreshold, threshold, memory_order_relaxed);
}

float QueryMemory_GetOomThreshold(void) {
  return atomic_load_explicit(&oomThreshold, memory_order_relaxed);
}

void QueryMemory_GetOomLimits(uint64_t* ramLimit, uint64_t* processMemLimit) {
  *ramLimit = atomic_load_explicit(&cachedRamLimit, memory_order_relaxed);
  *processMemLimit = atomic_load_explicit(&cachedProcessMemLimit, memory_order_relaxed);
}

static uint64_t readLimit(const char* name) {
  long long value = 0;
  // A missing config (OSS has no max-process-mem or bigredis-max-ram) reads as no limit.
  if (!RedisModule_ConfigGetNumeric ||
      RedisModule_ConfigGetNumeric(RSDummyContext, name, &value) != REDISMODULE_OK || value < 0) {
    return 0;
  }
  return (uint64_t)value;
}

bool QueryMemory_IgnoresMaxmemory(bool isMaster, int rlIgnore, bool ossIgnore) {
  if (isMaster) {
    return false;
  }
  return rlIgnore >= 0 ? rlIgnore != 0 : ossIgnore;
}

// Whether Redis ignores maxmemory on this node. Redis Enterprise zeroes maxmemory on a replica by
// slave-ignore-maxmemory-rl and leaves replica-ignore-maxmemory at its own default, so the
// Enterprise config wins when it exists.
static bool ignoresMaxmemory(void) {
  if (!RedisModule_GetContextFlags) {
    return false;
  }
  const bool isMaster = RedisModule_GetContextFlags(RSDummyContext) & REDISMODULE_CTX_FLAGS_MASTER;
  int rlIgnore = -1;
  if (RedisModule_ConfigGetBool(RSDummyContext, "slave-ignore-maxmemory-rl", &rlIgnore) !=
      REDISMODULE_OK) {
    rlIgnore = -1;
  }
  return QueryMemory_IgnoresMaxmemory(
      isMaster, rlIgnore, getRedisConfigBool(RSDummyContext, "replica-ignore-maxmemory", true));
}

// Whether Redis is loading a dataset or has the Redis Enterprise importing config on.
static bool loadingOrImporting(void) {
  if (RedisModule_GetContextFlags &&
      (RedisModule_GetContextFlags(RSDummyContext) & REDISMODULE_CTX_FLAGS_LOADING)) {
    return true;
  }
  int importing = 0;
  return RedisModule_ConfigGetBool(RSDummyContext, "importing", &importing) == REDISMODULE_OK &&
         importing;
}

void QueryMemory_RecomputeOomThreshold(void) {
  // Atomic because CONFIG SET on the main thread writes them while queries read the threshold.
  const uint32_t headroomPct =
      __atomic_load_n(&RSGlobalConfig.queryOomHeadroomPct, __ATOMIC_RELAXED);
  const uint32_t processMemPct =
      __atomic_load_n(&RSGlobalConfig.queryOomProcessMemPct, __ATOMIC_RELAXED);
  uint64_t ramLimit, processMemLimit;
  QueryMemory_GetOomLimits(&ramLimit, &processMemLimit);
  QueryMemory_SetOomThreshold(
      QueryMemory_ComputeOomThreshold(ramLimit, processMemLimit, headroomPct, processMemPct));
}

void QueryMemory_UpdateOomThreshold(void) {
  if (!RSDummyContext) {
    return;
  }
  // Mirrors the denominator Redis picks for the used-memory ratio estimate: the RAM limit
  // (bigredis-max-ram on Flex, maxmemory otherwise) or max-process-mem, whichever is smaller and
  // set. maxmemory counts as unset on a replica that ignores it (see ignoresMaxmemory), and Flex is
  // unaffected by the role. Redis Enterprise counts maxmemory 10% higher while loading or
  // importing; bigredis-max-ram gets no such grace.
  uint64_t ramLimit;
  if (SearchDisk_IsEnabled()) {
    ramLimit = readLimit("bigredis-max-ram");
  } else if (ignoresMaxmemory()) {
    ramLimit = 0;
  } else {
    ramLimit = readLimit("maxmemory");
    if (loadingOrImporting()) {
      ramLimit = (uint64_t)(ramLimit * 1.1);  // Truncated, as Redis does.
    }
  }
  atomic_store_explicit(&cachedRamLimit, ramLimit, memory_order_relaxed);
  atomic_store_explicit(&cachedProcessMemLimit, readLimit("max-process-mem"), memory_order_relaxed);
  QueryMemory_RecomputeOomThreshold();
}

bool QueryMemory_RatioIsOom(float ratio) {
  return ratio >= QueryMemory_GetOomThreshold();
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
static bool memoryStops(QueryRequestLimits *limits, bool forcedPressure) {
  if (oomPolicyIsIgnore() || !(forcedPressure || QueryMemory_RatioIsOom(readRatio()))) {
    return false;
  }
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
  return memoryStops(limits, forcedPressure);
}

bool QueryMemory_CheckpointExact(QueryRequestLimits *limits) {
  if (limits && QueryRequestLimits_IsMemoryStopped(limits)) {
    return true;
  }
  return memoryStops(limits, isPressureAtThisCall());
}

bool QueryMemory_IsOverLimit(void) {
  return memoryStops(NULL, false);
}

int QueryMemory_CheckBeforeExecution(QueryRequestLimits *limits, RSOomPolicy oomPolicy,
                                     QueryError *err) {
  RS_ASSERT(limits);
  if (!QueryMemory_CheckpointExact(limits) || oomPolicy != OomPolicy_Fail ||
      !QueryRequestLimits_IsMemoryStopped(limits)) {
    return REDISMODULE_OK;
  }
  QueryError_SetCode(err, QUERY_ERROR_CODE_OUT_OF_MEMORY);
  return REDISMODULE_ERR;
}
