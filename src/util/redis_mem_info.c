/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "redis_mem_info.h"

#include <stddef.h>
#include <string.h>

#include "minmax.h"

#define MIN_NOT_0(a,b) (((a)&&(b))?MIN((a),(b)):MAX((a),(b)))

// Get the used memory ratio from Redis server info.
// Same function as before
// GIL must be held before calling this function
// Returns 0 if maxmemory is 0
float RedisMemory_GetUsedMemoryRatioUnified(RedisModuleCtx *ctx) {

  RedisModuleServerInfoData *info = RedisModule_GetServerInfo(ctx, "memory");

  size_t maxmemory = RedisModule_ServerInfoGetFieldUnsigned(info, "maxmemory", NULL);
  size_t max_process_mem = RedisModule_ServerInfoGetFieldUnsigned(info, "max_process_mem", NULL); // Enterprise limit
  maxmemory = MIN_NOT_0(maxmemory, max_process_mem);

  float used_memory = (float)RedisModule_ServerInfoGetFieldUnsigned(info, "used_memory", NULL);

  RedisModule_FreeServerInfo(ctx, info);
  return maxmemory ? used_memory / (float)maxmemory : 0;
}

// The two RAM fields read below, both from INFO bigredis:
//
//   used_ram              everything the process allocated (zmalloc_used_memory): resident values,
//                         key names and per-key metadata — kept even for flash-resident keys —
//                         client and replication buffers, module memory, and the disk-related overhead
//   used_ram_for_swapout  the same total, with actual memtable usage replaced by the full memtable
//                         budget.
//
// Values swapped out to flash are in neither; they reach used_memory through bsUsedQuota().
RedisMemoryFlexRatios RedisMemory_GetFlexRatios(RedisModuleCtx *ctx) {
  // "mem" returns both the `memory` and `bigredis` sections on Flex in a single call.
  RedisModuleServerInfoData *info = RedisModule_GetServerInfo(ctx, "mem");

  size_t max_process_mem = RedisModule_ServerInfoGetFieldUnsigned(info, "max_process_mem", NULL);

  size_t maxmemory = RedisModule_ServerInfoGetFieldUnsigned(info, "maxmemory", NULL);
  float used_memory = (float)RedisModule_ServerInfoGetFieldUnsigned(info, "used_memory", NULL);

  // max_ram does not fold in max_process_mem, but getMaxRAM() does, so apply it here too for parity
  // with the server's own RAM accounting.
  size_t max_ram = RedisModule_ServerInfoGetFieldUnsigned(info, "max_ram", NULL);
  size_t ram_limit = MIN_NOT_0(max_ram, max_process_mem);

  size_t used_ram = RedisModule_ServerInfoGetFieldUnsigned(info, "used_ram", NULL);
  size_t used_ram_for_swapout =
      RedisModule_ServerInfoGetFieldUnsigned(info, "used_ram_for_swapout", NULL);

  RedisModule_FreeServerInfo(ctx, info);

  return (RedisMemoryFlexRatios){
      .total_memory_ratio = maxmemory ? used_memory / (float)maxmemory : 0,
      .ram_ratio = ram_limit ? (float)used_ram / (float)ram_limit : 0,
      .ram_for_swapout_ratio = ram_limit ? (float)used_ram_for_swapout / (float)ram_limit : 0,
  };
}

// A numeric Redis config as a limit; 0 when Redis does not have it.
static uint64_t configLimit(RedisModuleCtx *ctx, const char *name) {
  long long value = 0;
  if (RedisModule_ConfigGetNumeric(ctx, name, &value) != REDISMODULE_OK || value < 0) {
    return 0;
  }
  return (uint64_t)value;
}

// A boolean Redis config as 0 or 1; -1 when Redis does not have it.
static int configBool(RedisModuleCtx *ctx, const char *name) {
  int value = 0;
  return RedisModule_ConfigGetBool(ctx, name, &value) == REDISMODULE_OK ? value != 0 : -1;
}

bool RedisMemory_IgnoresMaxmemory(bool isMaster, int rlIgnore, bool ossIgnore) {
  if (isMaster) {
    return false;
  }
  return rlIgnore >= 0 ? rlIgnore != 0 : ossIgnore;
}

RedisMemoryLimits RedisMemory_GetRatioLimits(RedisModuleCtx *ctx, bool flex) {
  RedisMemoryLimits limits = {0};
  if (!RedisModule_ConfigGetNumeric) {
    return limits;
  }
  limits.processMem = configLimit(ctx, "max-process-mem");
  if (flex) {
    // bigredis-max-ram does not depend on the role, loading or importing.
    limits.ram = configLimit(ctx, "bigredis-max-ram");
    return limits;
  }
  const int flags = RedisModule_GetContextFlags(ctx);
  // Redis Enterprise drops maxmemory on a replica by slave-ignore-maxmemory-rl and leaves
  // replica-ignore-maxmemory at its default, so its own config wins when it exists.
  if (RedisMemory_IgnoresMaxmemory(flags & REDISMODULE_CTX_FLAGS_MASTER,
                                   configBool(ctx, "slave-ignore-maxmemory-rl"),
                                   configBool(ctx, "replica-ignore-maxmemory") != 0)) {
    return limits;
  }
  limits.ram = configLimit(ctx, "maxmemory");
  if ((flags & REDISMODULE_CTX_FLAGS_LOADING) || configBool(ctx, "importing") == 1) {
    limits.ram = (uint64_t)(limits.ram * 1.1);  // Truncated, as Redis does.
  }
  return limits;
}

bool RedisMemory_IsRatioLimitConfig(const char *name) {
  static const char *const configs[] = {
      "maxmemory",
      "bigredis-max-ram",
      "max-process-mem",
      "replica-ignore-maxmemory",
      "slave-ignore-maxmemory",
      "slave-ignore-maxmemory-rl",
      "importing",
  };
  for (size_t i = 0; i < sizeof(configs) / sizeof(*configs); i++) {
    if (!strcmp(name, configs[i])) {
      return true;
    }
  }
  return false;
}
