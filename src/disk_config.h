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

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Registration-time defaults of the configs whose default differs under Flex. Each field holds
 * the value to register: the Flex value when Flex is enabled, otherwise the in-memory one. Filled
 * once, before the configs are registered, so config.c needs no Flex check of its own.
 */
typedef struct DiskConfigDefaults {
  long long forkGcCleanThreshold;
  long long threadGcCleanThreshold;
  long long threadGcRunInterval;
  long long forkGcRunInterval;
  long long maxAggregateResults;
  long long maxAggregateGroups;
  long long queryTimeoutMS;
  int timeoutPolicy;  // TimeoutPolicy
  int oomPolicy;      // OomPolicy
} DiskConfigDefaults;

DiskConfigDefaults DiskConfig_Defaults(void);

/**
 * Raise a requested worker-thread count to the Flex minimum, logging a warning when it does. Returns
 * `requested` unchanged without Flex.
 */
long long DiskConfig_ClampWorkerThreads(long long requested);

// The `apply` callback of search-disk-cache-limit-percentage. Pushes the new limit to the disk and
// rejects the change, with `*err` set, when the disk refuses it. A no-op until the disk is open.
int DiskConfig_ApplyCacheLimitPercentage(RedisModuleCtx *ctx, void *privdata,
                                         RedisModuleString **err);

#ifdef __cplusplus
}
#endif
