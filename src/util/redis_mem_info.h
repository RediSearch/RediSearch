/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include "redismodule.h"
#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/** Unified Memory Consumption Checker
 *
 * This component provides a thin wrapper around the existing Redis Modules API
 * for memory usage introspection. Its purpose is to unify and simplify memory
 * consumption checks within RediSearch by abstracting direct calls to the
 * underlying Redis memory introspection functions.
 *
 * */

// Used memory divided by the memory limit, a GIL-free estimate readable from any thread: the raw
// allocator total, with nothing subtracted, over the limit the server enforces. Returns 0 when no
// limit is configured and when the server lacks RedisModule_GetUsedMemoryRatioEstimate.
static inline float RedisMemory_GetUsedMemoryRatioEstimate(void) {
  return RedisModule_GetUsedMemoryRatioEstimate ? RedisModule_GetUsedMemoryRatioEstimate() : 0;
}

// Get the used memory ratio from Redis modules API.
// The ratio is calculated by dividing the used memory by the memory limit.
// OSS : maxmemory
// Enterprise : MIN(max_process_mem, maxmemory)
// GIL must be held before calling this function
static inline float RedisMemory_GetUsedMemoryRatio(void) {
  return RedisModule_GetUsedMemoryRatio();
}

// Get the used memory ratio from Redis server info.
// Same function as before
// GIL must be held before calling this function
// Returns 0 if maxmemory is 0
// TODO: remove this function and use RedisMemory_GetUsedMemoryRatio instead after benchmarking
float RedisMemory_GetUsedMemoryRatioUnified(RedisModuleCtx *ctx);


// Each term is a ratio against its own budget: the RAM + flash quota for the first, max_ram (folded
// with max_process_mem) for the other two. The swapout term is the one the engine itself regulates,
// and usually the higher of the two RAM terms, though not always — see RedisMemory_GetFlexRatios
// for what each of the underlying INFO fields counts.
typedef struct {
  float total_memory_ratio;
  float ram_ratio;
  float ram_for_swapout_ratio;
} RedisMemoryFlexRatios;

// Read the Flex memory state, in one INFO call. A budget of 0 yields a 0 ratio for the terms that
// divide by it, so an absent bigredis section cannot report pressure.
// GIL must be held before calling this function.
RedisMemoryFlexRatios RedisMemory_GetFlexRatios(RedisModuleCtx *ctx);

// The limits behind the denominator of RedisMemory_GetUsedMemoryRatioEstimate, which Redis divides
// by the smaller one that is set. 0 means not set.
typedef struct {
  uint64_t ram;         // maxmemory, or bigredis-max-ram on Flex
  uint64_t processMem;  // max-process-mem, the per-node cap Redis Enterprise sets
} RedisMemoryLimits;

// Reads the limits as Redis applies them to that denominator. On Flex the RAM limit is
// bigredis-max-ram. Otherwise it is maxmemory: none on a replica that ignores it, and 10% more
// while loading or importing, as Redis Enterprise counts it. A config Redis does not have reads as
// 0. Main thread only.
RedisMemoryLimits RedisMemory_GetRatioLimits(RedisModuleCtx *ctx, bool flex);

// Whether a change of the Redis config `name` can change RedisMemory_GetRatioLimits.
bool RedisMemory_IsRatioLimitConfig(const char *name);

// Whether Redis ignores maxmemory: never on a master; on a replica by slave-ignore-maxmemory-rl
// when Redis Enterprise has it (`rlIgnore` 0 or 1, negative when missing), else by
// replica-ignore-maxmemory (`ossIgnore`). Pure.
bool RedisMemory_IgnoresMaxmemory(bool isMaster, int rlIgnore, bool ossIgnore);

#ifdef __cplusplus
}
#endif
