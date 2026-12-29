/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include <dlfcn.h>
// __USE_GNU; glibc-only header
#if __has_include(<features.h>)
#include <features.h>  // IWYU pragma: keep
#endif
#include <stdbool.h>
#include <string.h>

#include "redismodule.h"
#include "module.h"
#include "indexes.h"
#include "config.h"
#include "cursor.h"
#include "extension.h"
#include "alias.h"
#include "notifications.h"
#include "util/misc.h"
#include "ext/default.h"
#include "json.h"
#include "vecsim/vec_sim.h"
#include "util/workers.h"
#include "info/info_redis/info_redis.h"
#include "util/logging.h"
#include "asm_state_machine.h"
#include "vecsim/vec_sim_common.h"
#include "iterators/vector_top_k.h"
#include "aggregate/functions/function.h"
#include "gc/gc.h"
#include "hiredis/sds.h"
#include "redisearch.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "spec.h"
#include "thpool/thpool.h"
#include "util/timeout.h"
#include "vector_index.h"
#include "version.h"

#define DEPLETER_POOL_SIZE 4

/**
 * Check if we can run under the current AOF configuration. Returns true
 * or false
 */
static int validateAofSettings(RedisModuleCtx *ctx) {
  int rc = 1;

  if (RedisModule_GetContextFlags == NULL) {
    RedisModule_Log(ctx, "warning",
                    "Could not determine if AOF is in use. AOF Rewrite will crash!");
    return 1;
  }

  if ((RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_AOF) == 0) {
    // AOF disabled. All is OK, and no further checks needed
    return rc;
  }

  // Can't execute commands on the loading context, so use the dummy one
  if (!getRedisConfigBool(RSDummyContext, "aof-use-rdb-preamble", false)) {
    RedisModule_Log(RSDummyContext, "warning", "FATAL: aof-use-rdb-preamble required if AOF is used!");
    rc = 0;
  }
  return rc;
}

static int initAsModule(RedisModuleCtx *ctx) {
  if (!validateAofSettings(ctx)) {
    return REDISMODULE_ERR;
  }

  GetJSONAPIs(ctx, 1);

  return REDISMODULE_OK;
}

static inline const char* RS_GetExtraVersion() {
#ifdef GIT_VERSPEC
  return GIT_VERSPEC;
#else
  return "";
#endif
}

int RS_Initialized = 0;
RedisModuleCtx *RSDummyContext = NULL;

static int initLocalWorkers(RedisModuleCtx *ctx) {
  // Register rm_malloc memory functions as vector similarity memory functions.
  // Must be done before workersThreadPool_CreatePool, which calls VecSim_UpdateThreadPoolSize
  // and may allocate VecSim internal structures (shared SVS thread pool).
  VecSimMemoryFunctions vecsimMemoryFunctions = {
      .allocFunction = rm_malloc,
      .callocFunction = rm_calloc,
      .reallocFunction = rm_realloc,
      .freeFunction = rm_free,
  };
  VecSim_SetMemoryFunctions(vecsimMemoryFunctions);
  VecSim_SetStopCallbackFunction(RS_VecSimShouldStop);
  VecSim_SetLogCallbackFunction(VecSimLogCallback);

  if (workersThreadPool_CreatePool() == REDISMODULE_ERR) {
    return REDISMODULE_ERR;
  }
  if (ctx) {
    RedisModule_Log(ctx, "verbose",
                    "threadpool has %lu high-priority bias that always prefer running queries "
                    "when possible", RSGlobalConfig.highPriorityBiasNum);
  }

  depleterPool = redisearch_thpool_create(DEPLETER_POOL_SIZE, DEFAULT_HIGH_PRIORITY_BIAS_THRESHOLD,
                                         LogCallback, "depleter");

  return REDISMODULE_OK;
}

int RediSearch_Init(RedisModuleCtx *ctx, SearchRoles roles) {
#define DO_LOG(...)                        \
  do {                                     \
    if (ctx) {                             \
      RedisModule_Log(ctx, ##__VA_ARGS__); \
    }                                      \
  } while (false)

  // Print version string!
  DO_LOG("notice", "RediSearch version %d.%d.%d (Git=%s)", REDISEARCH_VERSION_MAJOR,
         REDISEARCH_VERSION_MINOR, REDISEARCH_VERSION_PATCH, RS_GetExtraVersion());
#ifdef __USE_GNU
  // we print the base addesss to allow easier translation of backtrace symbols
  Dl_info info;
  dladdr((void *)RediSearch_Init, &info);
  DO_LOG("debug", "RediSearch base address: %p", info.dli_fbase);
#endif
  RS_Initialized = 1;
  MainThread_Set();

  if (!RSDummyContext) {
    RSDummyContext = RedisModule_GetDetachedThreadSafeContext(ctx);
  }

  if (initAsModule(ctx) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }

  sds confstr = RSConfig_GetInfoString(&RSGlobalConfig);
  DO_LOG("notice", "%s", confstr);
  sdsfree(confstr);

  // Init extension mechanism
  Extensions_Init();

  if (roles & SearchIndexerRole) {
    Indexes_Init(ctx);
    GC_ThreadPoolStart();
    CleanPool_ThreadPoolStart();
    DO_LOG("notice", "Initialized thread pools!");
  } else {
    Indexes_SubscribeToFlush(ctx);
  }

  // Shared INFO and index cleanup access both cursor registries.
  CursorList_Init(&g_CursorsList, false);
  CursorList_Init(&g_CursorsListCoord, true);

  // Handle deprecated MT configurations
  UpgradeDeprecatedMTConfigs();

  if ((roles & SearchIndexerRole) && initLocalWorkers(ctx) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }

  if (roles & SearchIndexerRole) {
    IndexAlias_InitGlobal();
  }

  // Register aggregation functions
  RegisterAllFunctions();

  /* Load extensions if needed */
  if (RSGlobalConfig.extLoad != NULL && strlen(RSGlobalConfig.extLoad)) {

    char *errMsg = NULL;
    // Load the extension so TODO: pass with param
    if (Extension_LoadDynamic(RSGlobalConfig.extLoad, &errMsg) == REDISMODULE_ERR) {
      DO_LOG("warning", "Could not load extension %s: %s", RSGlobalConfig.extLoad, errMsg);
      rm_free(errMsg);
      return REDISMODULE_ERR;
    }
    DO_LOG("notice", "Loaded RediSearch extension '%s'", RSGlobalConfig.extLoad);
  }

  // Register the default hard coded extension
  if (Extension_Load("DEFAULT", DefaultExtensionInit) == REDISEARCH_ERR) {
    DO_LOG("warning", "Could not register default extension");
    return REDISMODULE_ERR;
  }

  RS_ASSERT(RSGlobalConfig.defaultScorer);
  ExtScoringFunctionCtx *scoreCtx = Extensions_GetScoringFunction(NULL, RSGlobalConfig.defaultScorer);
  if (scoreCtx == NULL || Extensions_IsAutomaticScorer(RSGlobalConfig.defaultScorer)) {
    DO_LOG("warning", "The scorer '%s' specified in the configuration for the default scorer is not a valid scorer", RSGlobalConfig.defaultScorer);
    return REDISMODULE_ERR;
  }

  // Register to Info function
  if (RedisModule_RegisterInfoFunc && RedisModule_RegisterInfoFunc(ctx, RS_moduleInfoFunc) == REDISMODULE_ERR) {
    return REDISMODULE_ERR;
  }

  ASM_StateMachine_Init();
  Initialize_ServerEventNotifications(ctx, roles & SearchIndexerRole);
  Initialize_RdbNotifications(ctx, roles & SearchIndexerRole);
  Initialize_RoleChangeNotifications(ctx);

  return REDISMODULE_OK;
}
