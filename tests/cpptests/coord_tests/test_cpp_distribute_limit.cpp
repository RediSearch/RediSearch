/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// Argv-level tests for `LIMIT <offset> -1` parsing and distributed shard
// serialization in `src/aggregate/aggregate_request.c` and
// `src/coord/dist_plan.cpp`.

#include "gtest/gtest.h"

#include "redismock/redismock.h"
#include "redismock/util.h"
#include "aggregate/aggregate.h"
#include "aggregate/aggregate_plan.h"
#include "config.h"
#include "dist_plan.h"

#include <string>
#include <vector>

namespace {

class ScopedMaxResults {
 public:
  ScopedMaxResults(size_t maxSearch, size_t maxAggregate)
      : prevSearch_(RSGlobalConfig.maxSearchResults),
        prevAggregate_(RSGlobalConfig.maxAggregateResults) {
    RSGlobalConfig.maxSearchResults = maxSearch;
    RSGlobalConfig.maxAggregateResults = maxAggregate;
  }

  ~ScopedMaxResults() {
    RSGlobalConfig.maxSearchResults = prevSearch_;
    RSGlobalConfig.maxAggregateResults = prevAggregate_;
  }

 private:
  size_t prevSearch_;
  size_t prevAggregate_;
};

class DistributeLimitTest : public ::testing::Test {
 private:
  RedisModuleCtx *ctx = nullptr;

 protected:
  void SetUp() override {
    ctx = RedisModule_GetThreadSafeContext(nullptr);
  }

  void TearDown() override {
    if (ctx) {
      RedisModule_FreeThreadSafeContext(ctx);
      ctx = nullptr;
    }
  }

  AREQ *compile(const std::vector<std::string> &argv, QueryError *qerr, uint32_t extraFlags = 0) {
    RMCK::ArgvList rmArgs(ctx, argv);
    AREQ *r = AREQ_New(rmArgs, rmArgs.size());
    AREQ_AddRequestFlags(r, QEXEC_F_IS_COORDINATOR | extraFlags);
    if (AREQ_Compile(r, ctx, 0, false, qerr) != REDISMODULE_OK) {
      AREQ_Free(r);
      return nullptr;
    }
    return r;
  }

  static std::vector<std::string> serializedTokens(const AGGPlan *plan) {
    std::vector<std::string> out;
    auto dstp = (PLN_DistributeStep *)AGPLN_FindStep(plan, nullptr, nullptr, PLN_T_DISTRIBUTE);
    EXPECT_NE(dstp, nullptr);
    if (!dstp) return out;
    for (size_t i = 0; i < array_len(dstp->serialized); ++i) {
      out.emplace_back(dstp->serialized[i]);
    }
    return out;
  }
};

TEST_F(DistributeLimitTest, UnlimitedNumClampedAndSerializedWithoutMinusOne) {
  ScopedMaxResults guard(DEFAULT_MAX_SEARCH_REQUEST_RESULTS, MAX_AGGREGATE_REQUEST_RESULTS);
  QueryError qerr = QueryError_Default();
  AREQ *r = compile({"*", "SORTBY", "2", "@x", "ASC", "LIMIT", "5", "-1"}, &qerr);
  ASSERT_NE(r, nullptr) << QueryError_GetUserError(&qerr);

  AGGPlan *plan = AREQ_AGGPlan(r);
  PLN_ArrangeStep *localArrange = AGPLN_GetArrangeStep(plan);
  ASSERT_NE(localArrange, nullptr);
  EXPECT_TRUE(localArrange->isLimited);
  EXPECT_EQ(localArrange->offset, 5U);
  EXPECT_EQ(localArrange->limit, MAX_AGGREGATE_REQUEST_RESULTS);

  ASSERT_EQ(AGGPLN_DistributeWithMaxResults(plan, r->maxAggregateResults, &qerr), REDISMODULE_OK)
      << QueryError_GetUserError(&qerr);

  // Shards must receive a positive finite LIMIT clamped to maxAggregateResults, never -1 and
  // never offset + maxAggregateResults (which shards would reject).
  std::vector<std::string> wire = serializedTokens(plan);
  ASSERT_GE(wire.size(), 3U);
  EXPECT_EQ(wire[0], "LIMIT");
  EXPECT_EQ(wire[1], "0");
  EXPECT_EQ(wire[2], std::to_string(MAX_AGGREGATE_REQUEST_RESULTS));

  AREQ_Free(r);
  QueryError_ClearError(&qerr);
}

TEST_F(DistributeLimitTest, FiniteMaxAggregateResultsCapsRemoteAndLocal) {
  ScopedMaxResults guard(1000, 100);
  QueryError qerr = QueryError_Default();
  AREQ *r = compile({"*", "LIMIT", "15", "-1"}, &qerr);
  ASSERT_NE(r, nullptr) << QueryError_GetUserError(&qerr);

  AGGPlan *plan = AREQ_AGGPlan(r);
  PLN_ArrangeStep *localArrange = AGPLN_GetArrangeStep(plan);
  ASSERT_NE(localArrange, nullptr);
  EXPECT_EQ(localArrange->offset, 15U);
  EXPECT_EQ(localArrange->limit, 100U);

  ASSERT_EQ(AGGPLN_DistributeWithMaxResults(plan, r->maxAggregateResults, &qerr), REDISMODULE_OK)
      << QueryError_GetUserError(&qerr);

  std::vector<std::string> wire = serializedTokens(plan);
  EXPECT_EQ(wire, (std::vector<std::string>{"LIMIT", "0", "100"}));

  AREQ_Free(r);
  QueryError_ClearError(&qerr);
}

TEST_F(DistributeLimitTest, ExplicitPositiveLimitNotClampedOnDistribute) {
  ScopedMaxResults guard(1000, 100);
  QueryError qerr = QueryError_Default();
  AREQ *r = compile({"*", "LIMIT", "15", "90"}, &qerr);
  ASSERT_NE(r, nullptr) << QueryError_GetUserError(&qerr);

  AGGPlan *plan = AREQ_AGGPlan(r);
  ASSERT_EQ(AGGPLN_DistributeWithMaxResults(plan, r->maxAggregateResults, &qerr), REDISMODULE_OK)
      << QueryError_GetUserError(&qerr);

  std::vector<std::string> wire = serializedTokens(plan);
  EXPECT_EQ(wire, (std::vector<std::string>{"LIMIT", "0", "105"}));

  AREQ_Free(r);
  QueryError_ClearError(&qerr);
}

TEST_F(DistributeLimitTest, ZeroMaxAggregateResultsDoesNotEmitInvalidShardLimit) {
  ScopedMaxResults guard(1000, 0);
  QueryError qerr = QueryError_Default();
  AREQ *r = compile({"*", "LIMIT", "5", "-1"}, &qerr);
  ASSERT_NE(r, nullptr) << QueryError_GetUserError(&qerr);
  EXPECT_NE(AREQ_RequestFlags(r) & QEXEC_F_NOROWS, 0U);

  AGGPlan *plan = AREQ_AGGPlan(r);
  ASSERT_EQ(AGGPLN_DistributeWithMaxResults(plan, r->maxAggregateResults, &qerr), REDISMODULE_OK)
      << QueryError_GetUserError(&qerr);

  std::vector<std::string> wire = serializedTokens(plan);
  EXPECT_TRUE(wire.empty());

  AREQ_Free(r);
  QueryError_ClearError(&qerr);
}

TEST_F(DistributeLimitTest, NegativeBelowMinusOneRejected) {
  QueryError qerr = QueryError_Default();
  AREQ *r = compile({"*", "LIMIT", "5", "-2"}, &qerr);
  ASSERT_EQ(r, nullptr);
  EXPECT_EQ(QueryError_GetCode(&qerr), QUERY_ERROR_CODE_PARSE_ARGS);
  QueryError_ClearError(&qerr);

  r = compile({"*", "LIMIT", "-1", "-1"}, &qerr);
  ASSERT_EQ(r, nullptr);
  EXPECT_EQ(QueryError_GetCode(&qerr), QUERY_ERROR_CODE_PARSE_ARGS);
  QueryError_ClearError(&qerr);
}

TEST_F(DistributeLimitTest, SearchOffsetExceedsZeroMaxSearchResultsRejected) {
  ScopedMaxResults guard(0, MAX_AGGREGATE_REQUEST_RESULTS);
  QueryError qerr = QueryError_Default();
  AREQ *r = compile({"*", "LIMIT", "5", "-1"}, &qerr, QEXEC_F_IS_SEARCH);
  ASSERT_EQ(r, nullptr);
  EXPECT_EQ(QueryError_GetCode(&qerr), QUERY_ERROR_CODE_LIMIT);
  const char *msg = QueryError_GetUserError(&qerr);
  ASSERT_NE(msg, nullptr);
  EXPECT_NE(std::string(msg).find("OFFSET exceeds maximum of 0"), std::string::npos) << msg;
  QueryError_ClearError(&qerr);
}

}  // namespace
