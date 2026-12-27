/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// How broken internal contracts are handled where assertions are compiled out.
// With assertions enabled the same conditions abort, so there is nothing to observe.
#ifndef ENABLE_ASSERT

#include "gtest/gtest.h"
#include "redismock/redismock.h"
#include "redismock/util.h"

#include "common.h"
#include "indexes.h"
#include "spec.h"

#include <string>

extern "C" {
#include "indexer_internal.h"
}

class ReleaseChecksTest : public ::testing::Test {
 protected:
  RedisModuleCtx *ctx = nullptr;
  IndexSpec *spec = nullptr;

  void SetUp() override {
    ctx = RedisModule_GetThreadSafeContext(nullptr);
    RMCK::flushdb(ctx);
    static int counter = 0;
    std::string name = "releasechecks" + std::to_string(++counter);
    QueryError err = QueryError_Default();
    RMCK::ArgvList args(ctx, "FT.CREATE", name.c_str(), "ON", "HASH", "SCHEMA", "title", "TEXT");
    spec = Indexes_CreateNewSpec(ctx, args, args.size(), &err);
    ASSERT_NE(spec, nullptr) << QueryError_GetUserError(&err);
  }

  void TearDown() override {
    RMCK_RefusePostNotificationJobsForKey(false);
    if (spec) {
      Indexes_RemoveSpecFromGlobals(IndexSpec_GetStrongRefUnsafe(spec), false);
    }
    RedisModule_FreeThreadSafeContext(ctx);
  }
};

TEST_F(ReleaseChecksTest, UnmatchedStatDecrementClampsToZero) {
  spec->stats.scoring.numDocuments = 1;
  spec->stats.scoring.totalDocsLen = 3;
  Indexer_RemoveOldDocStats(spec, 5);
  EXPECT_EQ(spec->stats.scoring.numDocuments, 0);
  EXPECT_EQ(spec->stats.scoring.totalDocsLen, 0);

  Indexer_RemoveOldDocStats(spec, 0);
  EXPECT_EQ(spec->stats.scoring.numDocuments, 0);

  spec->stats.scoring.numTerms = 2;
  IndexSpec_DecrementNumTerms(spec, 3);
  EXPECT_EQ(spec->stats.scoring.numTerms, 0);
}

TEST_F(ReleaseChecksTest, RefusedNotificationJobIsHandledInline) {
  RMCK::hset(ctx, "doc1", "title", "hello");
  RMCK_RefusePostNotificationJobsForKey(true);
  RMCK_Notify("hset", REDISMODULE_NOTIFY_HASH, "doc1");
  EXPECT_EQ(spec->stats.scoring.numDocuments, 1);
}

#endif  // ENABLE_ASSERT
