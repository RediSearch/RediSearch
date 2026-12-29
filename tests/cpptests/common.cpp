
/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "redismodule.h"
#include "module.h"
#include "version.h"
#include "common.h"
#include "doc_id_meta.h"
#include "redismock/util.h"
#include "redismock/internal.h"

#include "gtest/gtest.h"
#include "util/misc.h"

extern "C" {

static int my_OnLoad(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (RedisModule_Init(ctx, REDISEARCH_MODULE_NAME, REDISEARCH_MODULE_VERSION,
                       REDISMODULE_APIVER_1) == REDISMODULE_ERR) {
    return REDISMODULE_ERR;
  }
  RSGlobalConfig.defaultScorer = rm_strdup(DEFAULT_SCORER_NAME);
  // Unit tests assume an empty workers pool, so vector writes run in place.
  RSGlobalConfig.minMaintenanceWorkers = 0;
  if (!DocIdMeta_Init(ctx, false)) {
    return REDISMODULE_ERR;
  }
  return RediSearch_InitModuleInternal(ctx, SearchCombinedRoles);
}

}

class MyEnvironment : public ::testing::Environment {
  virtual void SetUp() {
    const char *arguments[] = {"NOGC"};
    // No arguments..
    RMCK_Bootstrap(my_OnLoad, arguments, 1);
    RSGlobalConfig.freeResourcesThread = false;
  }

  virtual void TearDown() {
    RMCK_Shutdown();
    // Module shutdown holds the Redis lock; pool drains release it temporarily.
    RedisModule_ThreadSafeContextLock(nullptr);
    RediSearch_CleanupModule(NULL);
    RedisModule_ThreadSafeContextUnlock(nullptr);
  }
};

bool RS::deleteDocument(RedisModuleCtx *ctx, RSIndex *index, const char *docid) {
  return RediSearch_DeleteDocument(index, docid, strlen(docid)) == REDISMODULE_OK;
}

int main(int argc, char **argv) {
  RS::InstallSegvStackTraceHandler();
  MainThread_Set();
  ::testing::InitGoogleTest(&argc, argv);
  ::testing::AddGlobalTestEnvironment(new MyEnvironment());
  return RUN_ALL_TESTS();
}
