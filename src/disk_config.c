/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "disk_config.h"

#include "config.h"
#include "search_disk.h"

DiskConfigDefaults DiskConfig_Defaults(void) {
  // The GC defaults follow SearchDisk_IsEnabledForValidation(); the rest follow real disk
  // enablement (resolved before config registration), not _SIMULATE_IN_FLEX, which is itself a
  // config applied only after registration.
  const bool gcFlex = SearchDisk_IsEnabledForValidation();
  const bool flex = SearchDisk_IsEnabled();
  return (DiskConfigDefaults){
      .forkGcCleanThreshold =
          gcFlex ? DEFAULT_DISK_GC_CLEAN_THRESHOLD : DEFAULT_FORK_GC_CLEAN_THRESHOLD,
      .threadGcCleanThreshold =
          gcFlex ? DEFAULT_DISK_GC_CLEAN_THRESHOLD : DEFAULT_THREAD_GC_CLEAN_THRESHOLD,
      .threadGcRunInterval =
          gcFlex ? DEFAULT_DISK_THREAD_GC_RUN_INTERVAL : DEFAULT_THREAD_GC_RUN_INTERVAL,
      .forkGcRunInterval = gcFlex ? DEFAULT_DISK_GC_RUN_INTERVAL : DEFAULT_FORK_GC_RUN_INTERVAL,
      .maxAggregateResults = flex ? DEFAULT_MAX_AGGREGATE_REQUEST_RESULTS_FLEX
                                  : DEFAULT_MAX_AGGREGATE_REQUEST_RESULTS,
      .maxAggregateGroups = flex ? DEFAULT_MAX_AGGREGATE_GROUPS_FLEX : DEFAULT_MAX_AGGREGATE_GROUPS,
      .queryTimeoutMS = flex ? DEFAULT_QUERY_TIMEOUT_MS_FLEX : DEFAULT_QUERY_TIMEOUT_MS,
      .timeoutPolicy = flex ? DEFAULT_TIMEOUT_POLICY_FLEX : DEFAULT_TIMEOUT_POLICY,
      .oomPolicy = flex ? DEFAULT_OOM_POLICY_FLEX : DEFAULT_OOM_POLICY,
  };
}

long long DiskConfig_ClampWorkerThreads(long long requested) {
  if (requested < MIN_WORKER_THREADS_FLEX && SearchDisk_IsEnabledForValidation()) {
    RedisModule_Log(RSDummyContext, "warning", "WORKERS must be at least %d in Flex mode, setting to %d", MIN_WORKER_THREADS_FLEX, MIN_WORKER_THREADS_FLEX);
    return MIN_WORKER_THREADS_FLEX;
  }
  return requested;
}

// Redis calls this on CONFIG SET only, after the set callback, and restores the previous value
// when it fails.
int DiskConfig_ApplyCacheLimitPercentage(RedisModuleCtx *ctx, void *privdata,
                                         RedisModuleString **err) {
  REDISMODULE_NOT_USED(ctx);
  REDISMODULE_NOT_USED(privdata);
  if (!SearchDisk_IsInitialized()) {
    return REDISMODULE_OK;
  }
  const char *reason = NULL;
  if (!SearchDisk_UpdateCacheLimitPercentage(&reason)) {
    *err = RedisModule_CreateStringPrintf(NULL, "Cannot set search-disk-cache-limit-percentage: %s",
                                          reason);
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}
