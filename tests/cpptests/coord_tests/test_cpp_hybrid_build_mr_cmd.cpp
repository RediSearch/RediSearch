/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "gtest/gtest.h"
#include "redismock/redismock.h"
#include "redismock/util.h"
#include "hybrid/hybrid_request.h"
#include "hybrid/parse_hybrid.h"
#include "rmr/command.h"
#include "dist_plan.h"
#include "index_utils.h"
#include "common.h"
#include "profile/options.h"
#include "vector_index.h"
#include "shard_window_ratio.h"
#include "redisearch_rs/headers/query_error.h"
#include "hybrid/hybrid_cursor_mappings.h"

#include "dist_hybrid.h"
#include "concurrent_ctx.h"
#include "hybrid/dist_hybrid_plan.h"
#include "hybrid/hybrid_scoring.h"
#include "param.h"
#include "config.h"

#include <string>
#include <string_view>
#include <vector>
#include <set>
#include <utility>

#define TEST_BLOB_DATA "AQIDBAUGBwgJCg=="

using ParamList = std::vector<std::pair<std::string, std::string>>;
using PairSet = std::set<std::pair<std::string, std::string>>;

// Copy an MRCommand's args into a binary-safe token vector (each token carries
// its explicit length, so embedded NULs survive).
static std::vector<std::string> toTokens(const MRCommand *cmd) {
  std::vector<std::string> toks;
  toks.reserve(cmd->num);
  for (int i = 0; i < cmd->num; i++) toks.emplace_back(cmd->strs[i], cmd->lens[i]);
  return toks;
}

// Count output tokens exactly matching `tok` (case-insensitive).
static int countTok(const std::vector<std::string> &toks, std::string_view tok) {
  int n = 0;
  for (const auto &t : toks) {
    if (t.size() == tok.size() && strncasecmp(t.data(), tok.data(), t.size()) == 0) n++;
  }
  return n;
}

// Collect the {name, value} pairs of the PARAMS clause whose "PARAMS" keyword is
// at toks[start]; toks[start + 1] is the declared token count (2 * #pairs).
// *outCount, when non-NULL, receives that count. Values are copied verbatim, so
// a token vector built from length-delimited wire data stays binary-safe.
// Centralizes the "PARAMS n k v k v ..." decoding shared by the assertions below.
static PairSet collectParamsPairs(const std::vector<std::string> &toks, size_t start,
                                  long *outCount) {
  long count = (start + 1 < toks.size()) ? atol(toks[start + 1].c_str()) : 0;
  if (outCount) *outCount = count;
  PairSet pairs;
  for (long j = 0; j + 1 < count && start + 3 + (size_t)j < toks.size(); j += 2) {
    pairs.emplace(toks[start + 2 + j], toks[start + 3 + j]);
  }
  return pairs;
}

// Assert the built command carries exactly the PARAMS clause described by
// `expected` (as an order-independent set of pairs, with count == 2*N), or no
// PARAMS clause at all when `expected` is empty.
static void expectParamsBlock(const std::vector<std::string> &toks, const ParamList &expected) {
  bool found = false;
  long count = -1;
  PairSet got;
  for (size_t i = 0; i + 1 < toks.size(); i++) {
    if (toks[i] == "PARAMS") {
      found = true;
      got = collectParamsPairs(toks, i, &count);
      break;
    }
  }
  if (expected.empty()) {
    EXPECT_FALSE(found) << "expected no PARAMS clause";
    return;
  }
  EXPECT_TRUE(found) << "expected a PARAMS clause";
  EXPECT_EQ(count, (long)expected.size() * 2) << "PARAMS count must be 2 * number of pairs";
  PairSet want(expected.begin(), expected.end());
  EXPECT_EQ(got, want);
}

// Return the token following the first occurrence of `clause`, or "" if absent.
static std::string valueAfter(const std::vector<std::string> &toks, const char *clause) {
  for (size_t i = 0; i + 1 < toks.size(); i++) {
    if (toks[i] == clause) return toks[i + 1];
  }
  return "";
}

// Verify the reconstructed PARAMS and TIMEOUT clauses on an output token stream.
// A parameter value may itself spell "TIMEOUT"; such occurrences live inside the
// PARAMS block and must not be counted as the top-level clause, so the expected
// TIMEOUT token count is (forwarded ? 1 : 0) + (# param values == TIMEOUT).
static void expectParamsAndTimeout(const std::vector<std::string> &toks,
                                   const ParamList &expectedPairs,
                                   bool forwardTimeout, long long timeoutMS) {
  expectParamsBlock(toks, expectedPairs);
  int timeoutInParams = 0;
  for (const auto &[name, value] : expectedPairs) {
    if (strcasecmp(value.c_str(), "TIMEOUT") == 0) timeoutInParams++;
  }
  EXPECT_EQ(countTok(toks, "TIMEOUT"), (forwardTimeout ? 1 : 0) + timeoutInParams);
  if (forwardTimeout && timeoutInParams == 0) {
    EXPECT_EQ(valueAfter(toks, "TIMEOUT"), std::to_string(timeoutMS));
  }
}

// A parameter dict built from a flat name,value,... list, recording the
// expected pairs. `d` is NULL for an empty list (the no-PARAMS case). The dict
// borrows its names and values, so this object keeps both alive.
struct TestParamsDict {
  std::vector<std::string> kv;
  std::vector<RedisModuleString *> values;
  dict *d = nullptr;

  TestParamsDict(const std::vector<std::string>& paramsKV, ParamList &expectedPairs) : kv(paramsKV) {
    if (kv.empty()) return;
    d = Param_DictCreate(kv.size() / 2);
    QueryError status = QueryError_Default();
    for (size_t i = 0; i + 1 < kv.size(); i += 2) {
      values.push_back(RedisModule_CreateString(NULL, kv[i + 1].data(), kv[i + 1].size()));
      Param_DictAdd(d, kv[i].c_str(), kv[i].size(), values.back(), &status);
      expectedPairs.emplace_back(kv[i], kv[i + 1]);
    }
  }
  TestParamsDict(const TestParamsDict &) = delete;
  TestParamsDict &operator=(const TestParamsDict &) = delete;
  ~TestParamsDict() {
    if (d) Param_DictFree(d);
    for (RedisModuleString *v : values) RedisModule_FreeString(NULL, v);
  }
};

// Format a double exactly as MRCommand_appendCombine does for the wire
// (round-trip-safe "%.17g"). Tests use this so expectations can be written
// against readable source values - fmtWireDouble(0.7) - instead of pinning the
// expanded form (0.69999999999999996) by hand.
static std::string fmtWireDouble(double v) {
  char buf[32];
  snprintf(buf, sizeof(buf), "%.17g", v);
  return std::string(buf);
}

// Rebuild the exact tokens the coordinator is expected to emit for a
// reconstructed COMBINE clause. Mirrors MRCommand_appendCombine so the wire
// format is pinned byte-for-byte (including the "%.17g" round-trip double
// formatting via fmtWireDouble).
static std::vector<std::string> expectedCombineTokens(const HybridCombineWireParams &cp) {
  std::vector<std::string> t;
  if (!cp.scoringCtx) {
    return t;
  }
  const HybridScoringContext *sc = cp.scoringCtx;
  const bool hasAlias = cp.scoreAlias != nullptr;
  // WINDOW is omitted when it resolves to 0 (MAXSEARCHRESULTS 0): 0 is outside
  // the shard-side input range, so the count and tokens reflect its absence.
  const size_t window = HybridScoringContext_GetWindow(sc);
  const bool hasWindow = window > 0;
  t.emplace_back("COMBINE");
  if (sc->scoringType == HYBRID_SCORING_RRF) {
    t.emplace_back("RRF");
    t.push_back(std::to_string(2 + (hasWindow ? 2 : 0) + (hasAlias ? 2 : 0)));
    t.emplace_back("CONSTANT");
    t.push_back(fmtWireDouble(sc->rrfCtx.constant));
  } else {
    t.emplace_back("LINEAR");
    t.push_back(std::to_string(4 + (hasWindow ? 2 : 0) + (hasAlias ? 2 : 0)));
    t.emplace_back("ALPHA");
    t.push_back(fmtWireDouble(sc->linearCtx.linearWeights[0]));
    t.emplace_back("BETA");
    t.push_back(fmtWireDouble(sc->linearCtx.linearWeights[1]));
  }
  if (hasWindow) {
    t.emplace_back("WINDOW");
    t.push_back(std::to_string(window));
  }
  if (hasAlias) {
    t.emplace_back("YIELD_SCORE_AS");
    t.emplace_back(cp.scoreAlias);
  }
  return t;
}

// Fill a caller-owned HybridScoringContext for a LINEAR wire clause. Both `sc`
// and the 2-element `weights` array must outlive the returned params.
static HybridCombineWireParams linearWireParams(HybridScoringContext *sc, double *weights,
                                                double alpha, double beta, size_t window,
                                                const char *alias = nullptr) {
  weights[0] = alpha;
  weights[1] = beta;
  sc->scoringType = HYBRID_SCORING_LINEAR;
  sc->linearCtx.linearWeights = weights;
  sc->linearCtx.numWeights = 2;
  sc->linearCtx.window = window;
  return HybridCombineWireParams{sc, alias};
}

// Fill a caller-owned HybridScoringContext for an RRF wire clause. `sc` must
// outlive the returned params.
static HybridCombineWireParams rrfWireParams(HybridScoringContext *sc, double constant,
                                             size_t window, const char *alias = nullptr) {
  sc->scoringType = HYBRID_SCORING_RRF;
  sc->rrfCtx.constant = constant;
  sc->rrfCtx.window = window;
  return HybridCombineWireParams{sc, alias};
}

// Extract the reconstructed COMBINE clause tokens from a built MR command. The
// clause is self-delimiting: COMBINE <method> <count> <count args...>. Returns
// an empty vector if no COMBINE clause is present.
static std::vector<std::string> extractReconstructedCombineClause(const MRCommand *xcmd) {
  std::vector<std::string> out;
  for (int i = 0; i < xcmd->num; i++) {
    if (xcmd->lens[i] == strlen("COMBINE") &&
        strncasecmp(xcmd->strs[i], "COMBINE", xcmd->lens[i]) == 0) {
      int count = (i + 2 < xcmd->num) ? atoi(xcmd->strs[i + 2]) : 0;
      int end = i + 3 + count;
      for (int j = i; j < end && j < xcmd->num; j++) {
        out.emplace_back(xcmd->strs[j], xcmd->lens[j]);
      }
      break;
    }
  }
  return out;
}

// Advance `ii` past a client-supplied COMBINE clause - COMBINE + method + count
// + N args, plus a trailing positional YIELD_SCORE_AS <alias>.
// No-op when the client supplied no COMBINE.
static void skipClientCombineClause(const std::vector<const char *> &inputArgs, size_t &ii) {
  if (strcasecmp(inputArgs[ii], "COMBINE") != 0) {
    return;
  }
  ii += 2;                             // COMBINE, method
  const long n = atol(inputArgs[ii]);  // count
  ii += 1 + (size_t)n;                 // count token + its args
  if (ii < inputArgs.size() && strcasecmp(inputArgs[ii], "YIELD_SCORE_AS") == 0) {
    ii += 2;                           // positional YIELD_SCORE_AS <alias>
  }
}

// Assert the output PARAMS clause at `oi` carries exactly the pairs of the input
// PARAMS clause at `ii`, then advance both indices past their clause.
static void verifyParamsClause(const MRCommand *xcmd, const std::vector<const char *> &inputArgs,
                               size_t &ii, int &oi) {
  const std::vector<std::string> inToks(inputArgs.begin(), inputArgs.end());
  long inCount = 0;
  PairSet want = collectParamsPairs(inToks, ii, &inCount);
  ii += 2 + (size_t)inCount;

  EXPECT_LT(oi + 1, xcmd->num) << "output should carry a reconstructed PARAMS clause";
  EXPECT_STREQ(xcmd->strs[oi], "PARAMS") << "PARAMS clause expected at output index " << oi;
  long outCount = 0;
  PairSet got = collectParamsPairs(toTokens(xcmd), oi, &outCount);
  EXPECT_EQ(outCount, inCount) << "PARAMS count must equal 2 * number of parsed params";
  EXPECT_EQ(got, want)
      << "reconstructed PARAMS pairs must match the client's (order-independent)";
  oi += 2 + (size_t)outCount;
}

// Assert every input arg is preserved by position in the output. The
// coordinator always inserts one reconstructed COMBINE clause after the VSIM
// block; the oracle spots it in the output (COMBINE followed by a scoring
// method - a PARAMS-value COMBINE never is) and, if the client supplied its own
// COMBINE clause, drops that clause from the input side since the reconstructed
// form replaces it.
static int verifyArgsPreservedWithReconstructedCombine(
    const MRCommand *xcmd, const std::vector<const char *> &inputArgs,
    const HybridCombineWireParams *cp) {
  const bool expectReconstructed = cp && cp->scoringCtx;
  bool reconstructedMatched = false;
  int oi = 1;  // strs[0] is _FT.HYBRID, checked separately
  for (size_t ii = 1; ii < inputArgs.size();) {
    const bool outStartsReconstructed =
        expectReconstructed && !reconstructedMatched && oi + 1 < xcmd->num &&
        xcmd->lens[oi] == strlen("COMBINE") &&
        strncasecmp(xcmd->strs[oi], "COMBINE", xcmd->lens[oi]) == 0 &&
        (!strcasecmp(xcmd->strs[oi + 1], "RRF") || !strcasecmp(xcmd->strs[oi + 1], "LINEAR"));
    if (outStartsReconstructed) {
      for (const auto &tok : expectedCombineTokens(*cp)) {
        EXPECT_STREQ(xcmd->strs[oi], tok.c_str())
            << "Reconstructed COMBINE token mismatch at output index " << oi;
        oi++;
      }
      reconstructedMatched = true;
      skipClientCombineClause(inputArgs, ii);
    } else if (strcasecmp(inputArgs[ii], "PARAMS") == 0) {
      verifyParamsClause(xcmd, inputArgs, ii, oi);
    } else {
      EXPECT_STREQ(xcmd->strs[oi], inputArgs[ii])
          << "Argument at input index " << ii << " should be preserved";
      EXPECT_EQ(xcmd->lens[oi], strlen(inputArgs[ii]))
          << "Recorded length at output index " << oi << " should match the arg bytes";
      oi++;
      ii++;
    }
  }
  return oi;
}

class HybridBuildMRCommandTest : public ::testing::Test {
protected:
    void SetUp() override {
        ctx = RedisModule_GetThreadSafeContext(NULL);

        // Create index used by SHARD_K_RATIO tests
        QueryError qerr = QueryError_Default();
        RMCK::ArgvList createArgs(ctx, "FT.CREATE", "test_idx", "ON", "HASH",
                                  "SCHEMA", "title", "TEXT", "vector_field", "VECTOR", "FLAT", "6",
                                  "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "COSINE");
        testIndexSpec = Indexes_CreateNewSpec(ctx, createArgs, createArgs.size(), &qerr);
        ASSERT_NE(testIndexSpec, nullptr) << "Failed to create index: " << QueryError_GetDisplayableError(&qerr, false);
    }

    void TearDown() override {
        if (testIndexSpec) {
            Indexes_RemoveSpecFromGlobals(testIndexSpec->own_ref, false);
        }
        if (ctx) {
            RedisModule_FreeThreadSafeContext(ctx);
        }
    }

    RedisModuleCtx *ctx = nullptr;
    IndexSpec *testIndexSpec = nullptr;

    // Helper function to validate VectorQuery from AREQ
    // Returns the VectorQuery pointer if validation passes, nullptr otherwise
    VectorQuery* validateVectorQuery(AREQ *vectorReq, size_t expectedK, double expectedShardWindowRatio) {
        EXPECT_NE(vectorReq->ast.root, nullptr) << "Vector AST root should not be NULL";
        if (!vectorReq->ast.root) return nullptr;

        EXPECT_EQ(vectorReq->ast.root->type, QN_VECTOR) << "Vector AST root should be QN_VECTOR";
        if (vectorReq->ast.root->type != QN_VECTOR) return nullptr;

        VectorQuery *vq = vectorReq->ast.root->vn.vq;
        EXPECT_NE(vq, nullptr) << "VectorQuery should not be NULL";
        if (!vq) return nullptr;

        EXPECT_EQ(vq->type, VECSIM_QT_KNN);
        EXPECT_EQ(vq->knn.k, expectedK);
        EXPECT_DOUBLE_EQ(vq->knn.shardWindowRatio, expectedShardWindowRatio);

        return vq;
    }

    // Helper function to test SHARD_K_RATIO command transformation
    // Uses stack-allocated variables following the pattern in hybrid_debug.c
    // Tests the new architecture where:
    // 1. HybridRequest_buildMRCommand builds the command with original K value
    // 2. HybridKnnApplyShardKRatio is called on IO thread to calculate effectiveK
    void testShardKRatioTransformation(const std::vector<const char*>& inputArgs,
                                       size_t numShards,
                                       size_t expectedK,
                                       double expectedRatio,
                                       long long expectedEffectiveK,
                                       bool passNullKnnContext = false) {
        // Set up args
        std::vector<const char*> argsWithNull = inputArgs;
        argsWithNull.push_back(nullptr);
        RMCK::ArgvList args(ctx, argsWithNull.data(), inputArgs.size());

        // Create search context and hybrid request
        RedisSearchCtx *sctx = NewSearchCtxC(ctx, "test_idx", true);
        ASSERT_NE(sctx, nullptr) << "Failed to create search context";

        HybridRequest *hreq = MakeDefaultHybridRequest(sctx, args, args.size());
        ASSERT_NE(hreq, nullptr) << "Failed to create hybrid request";

        // Stack-allocated variables (following hybrid_debug.c pattern)
        HybridPipelineParams hybridParams = {};
        ParseHybridCommandCtx cmd = {};
        cmd.search = hreq->requests[0];
        cmd.vector = hreq->requests[1];
        cmd.tailPlan = &hreq->tailPipeline->ap;
        cmd.hybridParams = &hybridParams;
        cmd.reqConfig = &hreq->base.reqConfig;
        cmd.timeoutConfig = &hreq->base.limits.timeout.config;
        cmd.cursorConfig = &hreq->base.cursorConfig;
        cmd.coordDispatchTime = &hreq->profileClocks.coordDispatchTime;

        ArgsCursor ac = {};
        HybridRequest_InitArgsCursor(hreq, &ac, args.size());

        QueryError status = QueryError_Default();
        if (int rc = parseHybridCommand(ctx, &ac, sctx, &cmd, &status, false, EXEC_NO_FLAGS); rc != REDISMODULE_OK) {
            if (hybridParams.scoringCtx) {
                HybridScoringContext_Free(hybridParams.scoringCtx);
            }
            HybridRequest_Free(hreq);
            FAIL() << "Failed to parse hybrid command";
        }

        // Validate VectorQuery
        const VectorQuery *vq = validateVectorQuery(cmd.vector, expectedK, expectedRatio);
        ASSERT_NE(vq, nullptr) << "VectorQuery validation failed";

        // Borrow the resolved scoring context (as the coordinator does before
        // the merger takes ownership) so the reconstructed COMBINE clause is
        // forwarded to the shard.
        HybridShardWireParams shardWireParams = {};
        shardWireParams.combine = HybridCombineWireParams{
            hybridParams.scoringCtx,
            hybridParams.aggregationParams.common.scoreAlias
        };
        shardWireParams.params = cmd.search->searchopts.params;
        shardWireParams.forwardTimeout = cmd.timeoutSpecified;
        shardWireParams.timeoutMS = cmd.clientTimeoutMS;

        shardWireParams.knn = HybridKnnWireParams_Resolve(cmd.vector);

        // Build MR command - now returns kArgIndex instead of calculating effectiveK
        MRCommand xcmd;
        int kArgIndex = -1;
        HybridRequest_buildMRCommand(args, args.size(), &shardWireParams, &xcmd, nullptr,
                                     testIndexSpec, &kArgIndex);

        // Verify the command was built correctly
        EXPECT_STREQ(xcmd.strs[0], "_FT.HYBRID");

        // Verify K value in output command is the ORIGINAL K value (before modifier)
        long long kValue;
        int kIndex = findKValue(&xcmd, &kValue);
        EXPECT_NE(kIndex, -1) << "K keyword should be present in output command";
        EXPECT_EQ(kValue, (long long)expectedK) << "Initial K value should be original K";

        // Verify kArgIndex points to the correct position (kIndex + 1 is the value)
        EXPECT_EQ(kArgIndex, kIndex + 1) << "kArgIndex should point to K value position";

        // Simulate the IO thread applying the SHARD_K_RATIO optimization.
        // Call HybridKnnApplyShardKRatio directly to avoid duplicating the
        // file-local processCursorMappingCallbackContext layout used by the
        // HybridKnnCommandModifier callback wrapper.
        if (!passNullKnnContext) {
            HybridKnnContext knnCtxValue = {};
            knnCtxValue.originalK = vq->knn.k;
            knnCtxValue.shardWindowRatio = vq->knn.shardWindowRatio;
            knnCtxValue.kArgIndex = kArgIndex;

            HybridKnnApplyShardKRatio(&xcmd, numShards, &knnCtxValue);

            // Verify K value is now updated to effectiveK
            kIndex = findKValue(&xcmd, &kValue);
            EXPECT_NE(kIndex, -1) << "K keyword should still be present after modification";
            EXPECT_EQ(kValue, expectedEffectiveK) << "K value should be effectiveK after modifier";
        }

        // Cleanup (following hybrid_debug.c pattern)
        MRCommand_Free(&xcmd);
        if (hybridParams.scoringCtx) {
            HybridScoringContext_Free(hybridParams.scoringCtx);
        }
        HybridRequest_Free(hreq);
    }

    // Parse a full FT.HYBRID command, build the per-shard MR command as the
    // coordinator would (capturing resolved scoring params), and return the
    // reconstructed COMBINE clause tokens found in the output (empty if none).
    // The clause is self-delimiting: COMBINE <method> <count> <count args...>.
    std::vector<std::string> buildAndExtractCombineClause(const std::vector<const char*>& inputArgs) {
        std::vector<std::string> out;
        std::vector<const char*> argsWithNull = inputArgs;
        argsWithNull.push_back(nullptr);
        RMCK::ArgvList args(ctx, argsWithNull.data(), inputArgs.size());

        RedisSearchCtx *sctx = NewSearchCtxC(ctx, "test_idx", true);
        EXPECT_NE(sctx, nullptr);
        if (!sctx) return out;
        HybridRequest *hreq = MakeDefaultHybridRequest(sctx, args, args.size());

        HybridPipelineParams hybridParams = {};
        ParseHybridCommandCtx cmd = {};
        cmd.search = hreq->requests[0];
        cmd.vector = hreq->requests[1];
        cmd.tailPlan = &hreq->tailPipeline->ap;
        cmd.hybridParams = &hybridParams;
        cmd.reqConfig = &hreq->base.reqConfig;
        cmd.timeoutConfig = &hreq->base.limits.timeout.config;
        cmd.cursorConfig = &hreq->base.cursorConfig;
        cmd.coordDispatchTime = &hreq->profileClocks.coordDispatchTime;

        ArgsCursor ac = {};
        HybridRequest_InitArgsCursor(hreq, &ac, args.size());
        QueryError status = QueryError_Default();
        int rc = parseHybridCommand(ctx, &ac, sctx, &cmd, &status, false, EXEC_NO_FLAGS);
        EXPECT_EQ(rc, REDISMODULE_OK) << QueryError_GetDisplayableError(&status, false);
        if (rc != REDISMODULE_OK) {
            if (hybridParams.scoringCtx) HybridScoringContext_Free(hybridParams.scoringCtx);
            HybridRequest_Free(hreq);
            return out;
        }

        HybridShardWireParams shardWireParams = {};
        shardWireParams.combine = HybridCombineWireParams{
            hybridParams.scoringCtx,
            hybridParams.aggregationParams.common.scoreAlias
        };
        shardWireParams.params = cmd.search->searchopts.params;
        shardWireParams.forwardTimeout = cmd.timeoutSpecified;
        shardWireParams.timeoutMS = cmd.clientTimeoutMS;

        MRCommand xcmd;
        int kArgIndex = -1;
        HybridRequest_buildMRCommand(args, args.size(), &shardWireParams, &xcmd, nullptr,
                                     testIndexSpec, &kArgIndex);

        // Assert the parse-driven path also preserves every non-COMBINE arg by
        // position (this is what verifies the PARAMS block - including any
        // COMBINE token used as a param value - is forwarded verbatim) and
        // reconstructs the COMBINE clause against the computed oracle. The caller
        // additionally pins the extracted clause against a literal vector, so the
        // two oracles stay independent.
        EXPECT_STREQ(xcmd.strs[0], "_FT.HYBRID");
        verifyArgsPreservedWithReconstructedCombine(&xcmd, inputArgs, &shardWireParams.combine);

        out = extractReconstructedCombineClause(&xcmd);

        MRCommand_Free(&xcmd);
        HybridScoringContext_Free(hybridParams.scoringCtx);
        HybridRequest_Free(hreq);
        return out;
    }

    // Build the per-shard MR command from a caller-provided resolved scoring
    // context, bypassing the parser, and return the reconstructed COMBINE clause.
    // Pins the wire form of a resolved window of 0 (MAXSEARCHRESULTS 0) without
    // changing the global configuration.
    std::vector<std::string> buildAndExtractCombineClauseDirect(
        const std::vector<const char*>& inputArgs, const HybridCombineWireParams *cp) {
        std::vector<const char*> argsWithNull = inputArgs;
        argsWithNull.push_back(nullptr);
        RMCK::ArgvList args(ctx, argsWithNull.data(), inputArgs.size());

        MRCommand xcmd;
        int kArgIndex = -1;
        HybridShardWireParams shardWireParams = {};
        if (cp) shardWireParams.combine = *cp;
        HybridRequest_buildMRCommand(args, args.size(), &shardWireParams, &xcmd, nullptr,
                                     testIndexSpec, &kArgIndex);

        EXPECT_STREQ(xcmd.strs[0], "_FT.HYBRID");
        verifyArgsPreservedWithReconstructedCombine(&xcmd, inputArgs, cp);

        std::vector<std::string> out = extractReconstructedCombineClause(&xcmd);

        MRCommand_Free(&xcmd);
        return out;
    }

    // Helper function to find K value in MRCommand
    // Returns the index of K keyword, or -1 if not found
    // If found, kValue will contain the K value as long long
    int findKValue(const MRCommand *cmd, long long *kValue) {
        for (int i = 0; i < cmd->num; i++) {
            bool kFound = (cmd->lens[i] == 1 && strncasecmp(cmd->strs[i], "K", 1) == 0);
            if (kFound && i + 1 < cmd->num) {
                if (kValue) {
                    *kValue = atoll(cmd->strs[i + 1]);
                }
                return i;
            }
        }
        return -1;
    }

    // Result of parseAndBuildMRCommandForK: the built command (caller must
    // MRCommand_Free it) plus the resolved-K bookkeeping the real coordinator
    // would have computed for the same input.
    struct ParsedMRCommand {
        MRCommand xcmd;
        int kArgIndex = -1;
        bool forwardResolvedKnnK = false;
        size_t resolvedKnnK = 0;
    };

    // Parse a full FT.HYBRID command and build the per-shard MR command the
    // same way HybridRequest_prepareForExecution does for KNN K forwarding:
    // resolve vq->knn.k (post window-cap, post default) from the parsed AST
    // and pass it through to HybridRequest_buildMRCommand, rather than a
    // hardcoded value. Returns false on parse failure.
    bool parseAndBuildMRCommandForK(const std::vector<const char*>& inputArgs,
                                    ParsedMRCommand *out) {
        std::vector<const char*> argsWithNull = inputArgs;
        argsWithNull.push_back(nullptr);
        RMCK::ArgvList args(ctx, argsWithNull.data(), inputArgs.size());

        RedisSearchCtx *sctx = NewSearchCtxC(ctx, "test_idx", true);
        EXPECT_NE(sctx, nullptr);
        if (!sctx) return false;
        HybridRequest *hreq = MakeDefaultHybridRequest(sctx, args, args.size());
        EXPECT_NE(hreq, nullptr);
        if (!hreq) return false;

        HybridPipelineParams hybridParams = {};
        ParseHybridCommandCtx cmd = {};
        cmd.search = hreq->requests[0];
        cmd.vector = hreq->requests[1];
        cmd.tailPlan = &hreq->tailPipeline->ap;
        cmd.hybridParams = &hybridParams;
        cmd.reqConfig = &hreq->base.reqConfig;
        cmd.timeoutConfig = &hreq->base.limits.timeout.config;
        cmd.cursorConfig = &hreq->base.cursorConfig;
        cmd.coordDispatchTime = &hreq->profileClocks.coordDispatchTime;

        ArgsCursor ac = {};
        HybridRequest_InitArgsCursor(hreq, &ac, args.size());
        QueryError status = QueryError_Default();
        int rc = parseHybridCommand(ctx, &ac, sctx, &cmd, &status, false, EXEC_NO_FLAGS);
        EXPECT_EQ(rc, REDISMODULE_OK) << QueryError_GetDisplayableError(&status, false);
        if (rc != REDISMODULE_OK) {
            if (hybridParams.scoringCtx) HybridScoringContext_Free(hybridParams.scoringCtx);
            HybridRequest_Free(hreq);
            return false;
        }

        HybridShardWireParams shardWireParams = {};
        shardWireParams.combine = HybridCombineWireParams{
            hybridParams.scoringCtx, hybridParams.aggregationParams.common.scoreAlias};
        shardWireParams.knn = HybridKnnWireParams_Resolve(cmd.vector);
        out->forwardResolvedKnnK = shardWireParams.knn.forwardResolvedKnnK;
        out->resolvedKnnK = shardWireParams.knn.resolvedKnnK;

        HybridRequest_buildMRCommand(args, args.size(), &shardWireParams, &out->xcmd, nullptr,
                                     testIndexSpec, &out->kArgIndex);

        HybridScoringContext_Free(hybridParams.scoringCtx);
        HybridRequest_Free(hreq);
        return true;
    }

    // Helper function to test command transformation
    void testCommandTransformationWithoutIndexSpec(const std::vector<const char*>& inputArgs,
                                                   const HybridCombineWireParams *combineParams = nullptr) {
        testCommandTransformationWithoutIndexSpecWithParams(inputArgs, /*paramsKV=*/{},
                                                            /*timeoutMS=*/-1, combineParams);
    }

    // Helper function to test command transformation
    void testCommandTransformationWithIndexSpec(const std::vector<const char*>& inputArgs,
                                                const HybridCombineWireParams *combineParams = nullptr) {
        testCommandTransformationWithIndexSpecAndParams(inputArgs, /*paramsKV=*/{},
                                                        /*timeoutMS=*/-1, combineParams);
    }

  void testCommandTransformationWithoutIndexSpecWithParams(
          const std::vector<const char*>& baseArgs,
          const std::vector<std::string>& paramsKV,
          long long timeoutMS,
          const HybridCombineWireParams *combineParams = nullptr) {
      ASSERT_EQ(paramsKV.size() % 2, 0u) << "paramsKV must be name,value pairs";

      ParamList expectedPairs;
      TestParamsDict params(paramsKV, expectedPairs);
      const bool forwardTimeout = timeoutMS >= 0;

      std::vector<const char*> argsWithNull = baseArgs;
      argsWithNull.push_back(nullptr);
      RMCK::ArgvList args(ctx, argsWithNull.data(), baseArgs.size());

      HybridShardWireParams shardWireParams = {};
      if (combineParams) shardWireParams.combine = *combineParams;
      shardWireParams.params = params.d;
      shardWireParams.forwardTimeout = forwardTimeout;
      shardWireParams.timeoutMS = forwardTimeout ? timeoutMS : 0;

      MRCommand xcmd;
      int kArgIndex = -1;
      HybridRequest_buildMRCommand(args, args.size(), &shardWireParams, &xcmd, nullptr, nullptr,
                                   &kArgIndex);

      // FT.HYBRID -> _FT.HYBRID, and the base args (no PARAMS/TIMEOUT) preserved
      // with the COMBINE clause reconstructed.
      EXPECT_STREQ(xcmd.strs[0], "_FT.HYBRID");
      verifyArgsPreservedWithReconstructedCombine(&xcmd, baseArgs, combineParams);

      // Check the reconstructed PARAMS/TIMEOUT clauses on the token stream.
      std::vector<std::string> toks = toTokens(&xcmd);
      expectParamsAndTimeout(toks, expectedPairs, forwardTimeout, timeoutMS);

      // The fixed trailing block is unaffected by PARAMS/TIMEOUT length.
      EXPECT_STREQ(xcmd.strs[xcmd.num - 7], "WITHCURSOR") << "WITHCURSOR should be seventh to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 6], "WITHSCORES") << "WITHSCORES should be sixth to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 5], "_NUM_SSTRING") << "_NUM_SSTRING should be fifth to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 2], "_COORD_DISPATCH_TIME") << "_COORD_DISPATCH_TIME should be second to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 1], "") << "Dispatch time placeholder should be last (empty)";

      MRCommand_Free(&xcmd);
  }

  void testCommandTransformationWithIndexSpecAndParams(
          const std::vector<const char*>& baseArgs,
          const std::vector<std::string>& paramsKV,
          long long timeoutMS,
          const HybridCombineWireParams *combineParams = nullptr) {
      ASSERT_EQ(paramsKV.size() % 2, 0u) << "paramsKV must be name,value pairs";

      ParamList expectedPairs;
      TestParamsDict params(paramsKV, expectedPairs);
      const bool forwardTimeout = timeoutMS >= 0;

      std::vector<const char*> argsWithNull = baseArgs;
      argsWithNull.push_back(nullptr);
      RMCK::ArgvList args(ctx, argsWithNull.data(), baseArgs.size());
      RefManager *ism = createSpec(ctx, {"prefix1", "prefix2"});
      IndexSpec *sp = get_spec(ism);
      ASSERT_NE(sp, nullptr) << "IndexSpec should be accessible from RefManager";
      ASSERT_NE(sp->rule, nullptr) << "IndexSpec should have a rule";
      ASSERT_NE(sp->rule->prefixes, nullptr) << "IndexSpec rule should have prefixes";
      ASSERT_EQ(array_len(sp->rule->prefixes), 2) << "IndexSpec rule should have 2 prefixes";

      HybridShardWireParams shardWireParams = {};
      if (combineParams) shardWireParams.combine = *combineParams;
      shardWireParams.params = params.d;
      shardWireParams.forwardTimeout = forwardTimeout;
      shardWireParams.timeoutMS = forwardTimeout ? timeoutMS : 0;

      MRCommand xcmd;
      int kArgIndex = -1;
      HybridRequest_buildMRCommand(args, args.size(), &shardWireParams, &xcmd, nullptr, sp,
                                   &kArgIndex);

      // FT.HYBRID -> _FT.HYBRID, base args preserved, COMBINE reconstructed.
      EXPECT_STREQ(xcmd.strs[0], "_FT.HYBRID");
      verifyArgsPreservedWithReconstructedCombine(&xcmd, baseArgs, combineParams);

      // PARAMS/TIMEOUT are emitted before the spec trailing block, so they are
      // asserted the same way regardless of the spec.
      std::vector<std::string> toks = toTokens(&xcmd);
      expectParamsAndTimeout(toks, expectedPairs, forwardTimeout, timeoutMS);

      // Spec-dependent trailing block:
      // ... WITHCURSOR WITHSCORES _NUM_SSTRING _SLOTS <blob> _COORD_DISPATCH_TIME <placeholder> _INDEX_PREFIXES 2 prefix1 prefix2
      EXPECT_STREQ(xcmd.strs[xcmd.num - 11], "WITHCURSOR") << "WITHCURSOR should be 11th to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 10], "WITHSCORES") << "WITHSCORES should be 10th to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 9], "_NUM_SSTRING") << "_NUM_SSTRING should be 9th to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 8], SLOTS_STR) << SLOTS_STR << " should be 8th to last";
      // slots blob is 7th to last (xcmd.num - 7)
      EXPECT_STREQ(xcmd.strs[xcmd.num - 6], "_COORD_DISPATCH_TIME") << "_COORD_DISPATCH_TIME should be 6th to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 5], "") << "Dispatch time placeholder should be 5th to last (empty)";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 4], "_INDEX_PREFIXES") << "_INDEX_PREFIXES should be 4th to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 3], "2") << "Prefix count should be 3rd to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 2], "prefix1") << "First prefix should be 2nd to last";
      EXPECT_STREQ(xcmd.strs[xcmd.num - 1], "prefix2") << "Second prefix should be last";

      MRCommand_Free(&xcmd);
      freeSpec(ism);
  }
};

// Test basic command transformation
TEST_F(HybridBuildMRCommandTest, testBasicCommandTransformation) {
    testCommandTransformationWithoutIndexSpec({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", TEST_BLOB_DATA
    });
    testCommandTransformationWithIndexSpec({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", TEST_BLOB_DATA
    });
}

// Test command with PARAMS (supplied separately, as parse would produce them).
TEST_F(HybridBuildMRCommandTest, testCommandWithParams) {
    const std::vector<const char*> baseArgs = {
        "FT.HYBRID", "test_idx", "SEARCH", "@title:($param1)", "VSIM", "@vector_field", "$BLOB"};
    const std::vector<std::string> paramsKV = {"param1", "hello", "BLOB", TEST_BLOB_DATA};
    testCommandTransformationWithoutIndexSpecWithParams(baseArgs, paramsKV, /*timeoutMS=*/-1);
    testCommandTransformationWithIndexSpecAndParams(baseArgs, paramsKV, /*timeoutMS=*/-1);
}

// Parameter names are binary-safe: a name with an embedded NUL is forwarded in full and does not
// collide with its prefix.
TEST_F(HybridBuildMRCommandTest, testCommandWithBinaryParamName) {
    const std::vector<const char*> baseArgs = {
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB"};
    const std::vector<std::string> paramsKV = {std::string("blob\0suffix", 11), TEST_BLOB_DATA,
                                               "blob", "other"};
    testCommandTransformationWithoutIndexSpecWithParams(baseArgs, paramsKV, /*timeoutMS=*/-1);
    testCommandTransformationWithIndexSpecAndParams(baseArgs, paramsKV, /*timeoutMS=*/-1);
}

// Test command with TIMEOUT (no params).
TEST_F(HybridBuildMRCommandTest, testCommandWithTimeout) {
    const std::vector<const char*> baseArgs = {
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", TEST_BLOB_DATA};
    testCommandTransformationWithoutIndexSpecWithParams(baseArgs, /*paramsKV=*/{}, /*timeoutMS=*/5000);
    testCommandTransformationWithIndexSpecAndParams(baseArgs, /*paramsKV=*/{}, /*timeoutMS=*/5000);
}

// Note: there is no DIALECT test - FT.HYBRID rejects DIALECT at parse time, so
// it is never forwarded to shards

// Test command with COMBINE
TEST_F(HybridBuildMRCommandTest, testCommandWithCombine) {
    HybridScoringContext sc = {};
    double w[2];
    HybridCombineWireParams cp = linearWireParams(&sc, w, 0.7, 0.3, HYBRID_DEFAULT_WINDOW);
    testCommandTransformationWithoutIndexSpec({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", TEST_BLOB_DATA, "FILTER", "@tag:{invalid_tag}",
        "COMBINE", "LINEAR", "4", "ALPHA", "0.7", "BETA", "0.3"
    }, &cp);
    testCommandTransformationWithIndexSpec({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", TEST_BLOB_DATA, "FILTER", "@tag:{invalid_tag}",
        "COMBINE", "LINEAR", "4", "ALPHA", "0.7", "BETA", "0.3"
    }, &cp);
}


// Test FILTER with POLICY BATCHES
TEST_F(HybridBuildMRCommandTest, testFilterWithPolicyBatches) {
    testCommandTransformationWithoutIndexSpec({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", TEST_BLOB_DATA,
        "FILTER", "3", "@tag:{test}", "POLICY", "BATCHES"
    });
}

// Test FILTER with BATCH_SIZE only
TEST_F(HybridBuildMRCommandTest, testFilterWithBatchSize) {
    testCommandTransformationWithoutIndexSpec({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", TEST_BLOB_DATA,
        "FILTER", "3","@tag:{test}", "BATCH_SIZE", "100"
    });
}

// Test FILTER with POLICY and BATCH_SIZE together
TEST_F(HybridBuildMRCommandTest, testFilterWithPolicyAndBatchSize) {
    testCommandTransformationWithoutIndexSpec({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", TEST_BLOB_DATA,
        "FILTER", "5", "@tag:{test}", "POLICY", "BATCHES", "BATCH_SIZE", "50"
    });
}

// Test FILTER with BATCH_SIZE and POLICY (reversed order - order independent)
TEST_F(HybridBuildMRCommandTest, testFilterWithBatchSizeAndPolicyReversed) {
    testCommandTransformationWithoutIndexSpec({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", TEST_BLOB_DATA,
        "FILTER", "5", "@tag:{test}", "BATCH_SIZE", "75", "POLICY", "ADHOC"
    });
}

// Test FILTER with POLICY, BATCH_SIZE and COMBINE
TEST_F(HybridBuildMRCommandTest, testFilterWithPolicyBatchSizeAndCombine) {
    HybridScoringContext sc = {};
    double w[2];
    HybridCombineWireParams cp = linearWireParams(&sc, w, 0.7, 0.3, HYBRID_DEFAULT_WINDOW);
    testCommandTransformationWithoutIndexSpec({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", TEST_BLOB_DATA,
        "FILTER", "5", "@tag:{test}", "POLICY", "BATCHES", "BATCH_SIZE", "100",
        "COMBINE", "LINEAR", "4", "ALPHA", "0.7", "BETA", "0.3"
    }, &cp);
}

// Test complex command with COMBINE + PARAMS + TIMEOUT together.
TEST_F(HybridBuildMRCommandTest, testComplexCommandWithAllParams) {
    HybridScoringContext sc = {};
    double w[2];
    HybridCombineWireParams cp = linearWireParams(&sc, w, 0.7, 0.3, HYBRID_DEFAULT_WINDOW);
    const std::vector<const char*> baseArgs = {
        "FT.HYBRID", "test_idx", "SEARCH", "@title:($param1)",
        "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "LINEAR", "4", "ALPHA", "0.7", "BETA", "0.3"};
    const std::vector<std::string> paramsKV = {"param1", "hello", "BLOB", TEST_BLOB_DATA};
    testCommandTransformationWithoutIndexSpecWithParams(baseArgs, paramsKV, /*timeoutMS=*/3000, &cp);
    testCommandTransformationWithIndexSpecAndParams(baseArgs, paramsKV, /*timeoutMS=*/3000, &cp);
}

// A parameter *value* that spells a top-level keyword is carried inside the PARAMS
// block, never mistaken for that clause (the value happens to be "TIMEOUT" here).
TEST_F(HybridBuildMRCommandTest, testCommandWithParamValueSpellingKeyword) {
    const std::vector<const char*> baseArgs = {
        "FT.HYBRID", "test_idx", "SEARCH", "@title:($p)", "VSIM", "@vector_field", "$BLOB"};
    const std::vector<std::string> paramsKV = {"p", "TIMEOUT", "BLOB", TEST_BLOB_DATA};
    testCommandTransformationWithoutIndexSpecWithParams(baseArgs, paramsKV, /*timeoutMS=*/-1);
    testCommandTransformationWithIndexSpecAndParams(baseArgs, paramsKV, /*timeoutMS=*/-1);
}

// Test minimal command
TEST_F(HybridBuildMRCommandTest, testMinimalCommand) {
    testCommandTransformationWithoutIndexSpec({
        "FT.HYBRID", "idx", "SEARCH", "test", "VSIM", "@vec", "data"
    });
    testCommandTransformationWithIndexSpec({
        "FT.HYBRID", "idx", "SEARCH", "test", "VSIM", "@vec", "data"
    });
}

// Client-controlled arguments can carry embedded NULs; the builder must
// forward each at its full byte length — a strlen-based assembly would
// truncate them at the first NUL.
TEST_F(HybridBuildMRCommandTest, testBinaryArgsForwardedAtFullLength) {
    const std::string index("id\0x", 4);
    const std::string query("he\0llo", 6);
    const std::string vector("d\0ta", 4);
    RMCK::ArgvList args(ctx, std::vector<std::string>{
        "FT.HYBRID", index, "SEARCH", query, "VSIM", "@vec", vector});

    HybridShardWireParams shardWireParams = {};  // no COMBINE, no PARAMS, no TIMEOUT
    MRCommand xcmd;
    int kArgIndex = -1;
    HybridRequest_buildMRCommand(args, args.size(), &shardWireParams, &xcmd, nullptr, nullptr,
                                 &kArgIndex);

    // _FT.HYBRID <index> SEARCH <query> VSIM @vec <vector> ...
    ASSERT_GE(xcmd.num, 7);
    EXPECT_EQ(xcmd.lens[1], index.size());
    EXPECT_EQ(memcmp(xcmd.strs[1], index.data(), index.size()), 0);
    EXPECT_EQ(xcmd.lens[3], query.size());
    EXPECT_EQ(memcmp(xcmd.strs[3], query.data(), query.size()), 0);
    EXPECT_EQ(xcmd.lens[6], vector.size());
    EXPECT_EQ(memcmp(xcmd.strs[6], vector.data(), vector.size()), 0);

    MRCommand_Free(&xcmd);
}

// EXPLAINSCORE forwarding to the shard is driven by the parsed top-level
// option, not by argv text. A SEARCH query token or PARAMS value equal to
// "EXPLAINSCORE" must not trigger forwarding; sendExplainScore=true must.
TEST_F(HybridBuildMRCommandTest, testExplainScoreNotForwardedFromArgvText) {
    {
        std::vector<const char *> input = {
            "FT.HYBRID", "test_idx", "SEARCH", "EXPLAINSCORE",
            "VSIM", "@vector_field", TEST_BLOB_DATA, nullptr};
        RMCK::ArgvList args(ctx, input.data(), input.size() - 1);

        HybridShardWireParams shardWireParams = {};  // no COMBINE, no PARAMS, no TIMEOUT
        MRCommand xcmd;
        int kArgIndex = -1;
        HybridRequest_buildMRCommand(args, args.size(), &shardWireParams, &xcmd, nullptr, nullptr,
                                     &kArgIndex);

        EXPECT_EQ(countTok(toTokens(&xcmd), "EXPLAINSCORE"), 1)
            << "EXPLAINSCORE in the search query must not be re-appended as a "
               "top-level shard option";
        MRCommand_Free(&xcmd);
    }

    // A PARAMS *value* equal to "EXPLAINSCORE" is carried inside the PARAMS
    // block (reconstructed from the parsed dict) and must not be re-appended as
    // a top-level shard option when the parsed flag is unset. It therefore
    // appears exactly once - as the param value.
    {
        std::vector<const char *> input = {
            "FT.HYBRID", "test_idx", "SEARCH", "@title:($param1)",
            "VSIM", "@vector_field", "$BLOB", nullptr};
        RMCK::ArgvList args(ctx, input.data(), input.size() - 1);

        ParamList expectedPairs;
        TestParamsDict params({"param1", "EXPLAINSCORE", "BLOB", TEST_BLOB_DATA}, expectedPairs);

        HybridShardWireParams shardWireParams = {};
        shardWireParams.params = params.d;

        MRCommand xcmd;
        int kArgIndex = -1;
        HybridRequest_buildMRCommand(args, args.size(), &shardWireParams, &xcmd, nullptr, nullptr,
                                     &kArgIndex);

        EXPECT_EQ(countTok(toTokens(&xcmd), "EXPLAINSCORE"), 1)
            << "EXPLAINSCORE as a PARAMS value must not be re-appended as a "
               "top-level shard option";
        MRCommand_Free(&xcmd);
    }

    {
        std::vector<const char *> input = {
            "FT.HYBRID", "test_idx", "SEARCH", "hello",
            "VSIM", "@vector_field", TEST_BLOB_DATA, nullptr};
        RMCK::ArgvList args(ctx, input.data(), input.size() - 1);

        HybridShardWireParams shardWireParams = {};
        shardWireParams.sendExplainScore = true;

        MRCommand xcmd;
        int kArgIndex = -1;
        HybridRequest_buildMRCommand(args, args.size(), &shardWireParams, &xcmd, nullptr, nullptr,
                                     &kArgIndex);

        EXPECT_EQ(countTok(toTokens(&xcmd), "EXPLAINSCORE"), 1)
            << "EXPLAINSCORE should be appended exactly once when the parsed "
               "flag is set";
        MRCommand_Free(&xcmd);
    }
}

// Test SHARD_K_RATIO modifies K value in distributed command with multiple shards
// With 4 shards, K=100, ratio=0.5:
// effectiveK = max(100/4, ceil(100*0.5)) = max(25, 50) = 50
TEST_F(HybridBuildMRCommandTest, testShardKRatioModifiesK) {
    testShardKRatioTransformation({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", "$BLOB",
        "KNN", "4", "K", "100", "SHARD_K_RATIO", "0.5",
        "COMBINE", "RRF", "2", "WINDOW", "100",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }, /*numShards=*/4, /*expectedK=*/100, /*expectedRatio=*/0.5,
    /*expectedEffectiveK=*/50);
}

// Test SHARD_K_RATIO with small ratio where min guarantee kicks in
// With 4 shards, K=100, ratio=0.1:
// effectiveK = max(100/4, ceil(100*0.1)) = max(25, 10) = 25
TEST_F(HybridBuildMRCommandTest, testShardKRatioMinGuarantee) {
    testShardKRatioTransformation({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", "$BLOB",
        "KNN", "4", "K", "100", "SHARD_K_RATIO", "0.1",
        "COMBINE", "RRF", "2", "WINDOW", "100",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }, /*numShards=*/4, /*expectedK=*/100, /*expectedRatio=*/0.1,
    /*expectedEffectiveK=*/25);
}

// Test SHARD_K_RATIO with ratio = 1.0 (no modification)
// K value should remain 50 since ratio = 1.0 means no modification
TEST_F(HybridBuildMRCommandTest, testShardKRatioNoModificationWhenRatioIsOne) {
    testShardKRatioTransformation({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", "$BLOB",
        "KNN", "4", "K", "50", "SHARD_K_RATIO", "1.0",
        "COMBINE", "RRF", "2", "WINDOW", "50",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }, /*numShards=*/4, /*expectedK=*/50, /*expectedRatio=*/1.0,
    /*expectedEffectiveK=*/50);
}

// ============================================================================
// Resolved-K forwarding (MOD-18306): the coordinator must forward vq->knn.k
// - already window-capped and default-filled by the parser - instead of copying
// whatever K token happened to be in argv (or nothing, for a bare VSIM).
// ============================================================================

// Client K (100) exceeds the fusion WINDOW (2): the wire must carry the
// capped value, not the client's raw token, so an old shard - which has no
// cap of its own - never runs KNN with more candidates than the window uses.
TEST_F(HybridBuildMRCommandTest, testExplicitKAboveWindowForwardsCappedValue) {
    ParsedMRCommand pmc;
    ASSERT_TRUE(parseAndBuildMRCommandForK({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", "$BLOB",
        "KNN", "2", "K", "100",
        "COMBINE", "RRF", "2", "WINDOW", "2",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }, &pmc));

    EXPECT_TRUE(pmc.forwardResolvedKnnK);
    EXPECT_EQ(pmc.resolvedKnnK, 2u) << "K should be capped to WINDOW";

    long long kValue = -1;
    int kIndex = findKValue(&pmc.xcmd, &kValue);
    EXPECT_NE(kIndex, -1) << "K keyword should be present in output command";
    EXPECT_EQ(kValue, 2) << "Wire K must be the capped value, not the client's raw 100";
    EXPECT_EQ(pmc.kArgIndex, kIndex + 1);

    MRCommand_Free(&pmc.xcmd);
}

// A bare VSIM (no KNN/RANGE clause) still defaults to a KNN query with
// K = HYBRID_DEFAULT_KNN_K (10). With WINDOW below that default, the
// coordinator must synthesize a full "KNN 2 K <resolvedK>" clause on the
// wire - there is no existing K token to overwrite - so an old shard's own
// default of 10 can never exceed the fusion window either.
TEST_F(HybridBuildMRCommandTest, testBareVsimSynthesizesCappedDefaultK) {
    ParsedMRCommand pmc;
    ASSERT_TRUE(parseAndBuildMRCommandForK({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "RRF", "2", "WINDOW", "2",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }, &pmc));

    EXPECT_TRUE(pmc.forwardResolvedKnnK);
    EXPECT_EQ(pmc.resolvedKnnK, 2u) << "Default K (10) should be capped to WINDOW";

    long long kValue = -1;
    int kIndex = findKValue(&pmc.xcmd, &kValue);
    ASSERT_NE(kIndex, -1) << "A KNN clause should have been synthesized";
    EXPECT_EQ(kValue, 2);
    EXPECT_EQ(pmc.kArgIndex, kIndex + 1);

    // The synthesized clause ("KNN" "2" "K" "<resolvedK>") must sit
    // immediately after the vector argument - the same position a
    // client-written clause would occupy.
    int vsimIdx = -1;
    for (int i = 0; i < pmc.xcmd.num; i++) {
        if (pmc.xcmd.lens[i] == strlen("VSIM") &&
            strncasecmp(pmc.xcmd.strs[i], "VSIM", pmc.xcmd.lens[i]) == 0) {
            vsimIdx = i;
            break;
        }
    }
    ASSERT_NE(vsimIdx, -1);
    ASSERT_EQ(kIndex, vsimIdx + 3 + 2) << "KNN keyword+count should precede K";
    EXPECT_STREQ(pmc.xcmd.strs[vsimIdx + 3], "KNN");
    EXPECT_STREQ(pmc.xcmd.strs[vsimIdx + 4], "2");

    MRCommand_Free(&pmc.xcmd);
}

// RANGE queries never forward a resolved KNN K: forwardResolvedKnnK is false
// for any non-KNN query type, and the RANGE clause must reach the wire
// byte-identical to today's (unchanged) behavior, with no K token appended.
TEST_F(HybridBuildMRCommandTest, testRangeQueryUnaffectedByKForwarding) {
    ParsedMRCommand pmc;
    ASSERT_TRUE(parseAndBuildMRCommandForK({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", "$BLOB",
        "RANGE", "2", "RADIUS", "5",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }, &pmc));

    EXPECT_FALSE(pmc.forwardResolvedKnnK);
    EXPECT_EQ(pmc.kArgIndex, -1);

    long long kValue = -1;
    EXPECT_EQ(findKValue(&pmc.xcmd, &kValue), -1) << "RANGE queries carry no K token";

    int vsimIdx = -1;
    for (int i = 0; i < pmc.xcmd.num; i++) {
        if (pmc.xcmd.lens[i] == strlen("VSIM") &&
            strncasecmp(pmc.xcmd.strs[i], "VSIM", pmc.xcmd.lens[i]) == 0) {
            vsimIdx = i;
            break;
        }
    }
    ASSERT_NE(vsimIdx, -1);
    EXPECT_STREQ(pmc.xcmd.strs[vsimIdx + 3], "RANGE");
    EXPECT_STREQ(pmc.xcmd.strs[vsimIdx + 4], "2");
    EXPECT_STREQ(pmc.xcmd.strs[vsimIdx + 5], "RADIUS");
    EXPECT_STREQ(pmc.xcmd.strs[vsimIdx + 6], "5");

    MRCommand_Free(&pmc.xcmd);
}

// ============================================================================
// Old-shard-compatible COMBINE reconstruction
//
// The coordinator must never forward the positional YIELD_SCORE_AS form or a
// zero argument count to shards (old shards reject both). It reconstructs the
// clause from the resolved scoring params into the legacy counted form with an
// explicit, positive, even argument count.
// ============================================================================

// COMBINE RRF 0 -> explicit defaults with a positive even count.
TEST_F(HybridBuildMRCommandTest, testCombineRRFZeroCountReconstructed) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "RRF", "0",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {"COMBINE", "RRF", "4", "CONSTANT", "60", "WINDOW", "20"};
    EXPECT_EQ(clause, expected);
}

// COMBINE RRF 0 YIELD_SCORE_AS s (positional alias, zero count) ->
// counted form with the alias folded into the count (6).
TEST_F(HybridBuildMRCommandTest, testCombineRRFZeroCountPositionalAliasReconstructed) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "RRF", "0", "YIELD_SCORE_AS", "s",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {"COMBINE", "RRF", "6", "CONSTANT", "60",
                                         "WINDOW", "20", "YIELD_SCORE_AS", "s"};
    EXPECT_EQ(clause, expected);
}

// COMBINE RRF 2 YIELD_SCORE_AS s (counted alias) produces the same
// wire form as the positional variant above.
TEST_F(HybridBuildMRCommandTest, testCombineRRFCountedAliasReconstructed) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "RRF", "2", "YIELD_SCORE_AS", "s",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {"COMBINE", "RRF", "6", "CONSTANT", "60",
                                         "WINDOW", "20", "YIELD_SCORE_AS", "s"};
    EXPECT_EQ(clause, expected);
}

// COMBINE RRF 4 CONSTANT 60 YIELD_SCORE_AS s (counted alias) produces the same
// wire form as the positional variant above.
TEST_F(HybridBuildMRCommandTest, testCombineRRFCountedAliasAndConstantReconstructed) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "RRF", "4", "CONSTANT", "60.5", "YIELD_SCORE_AS", "s",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {
        "COMBINE", "RRF", "6", "CONSTANT", "60.5", "WINDOW", "20",
        "YIELD_SCORE_AS", "s"};
    EXPECT_EQ(clause, expected);
}

// COMBINE LINEAR 0 -> explicit default weights with a positive even count.
TEST_F(HybridBuildMRCommandTest, testCombineLinearZeroCountReconstructed) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "LINEAR", "0",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {
        "COMBINE", "LINEAR", "6", "ALPHA", fmtWireDouble(0.3), "BETA", fmtWireDouble(0.7), "WINDOW", "20"};
    EXPECT_EQ(clause, expected);
}

// COMBINE LINEAR 2 YIELD_SCORE_AS s (counted alias) produces the same
// wire form as the positional variant above.
TEST_F(HybridBuildMRCommandTest, testCombineLinearCountedAliasReconstructed) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "LINEAR", "2", "YIELD_SCORE_AS", "s",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {
        "COMBINE", "LINEAR", "8", "ALPHA", fmtWireDouble(0.3), "BETA", fmtWireDouble(0.7), "WINDOW", "20",
        "YIELD_SCORE_AS", "s"};
    EXPECT_EQ(clause, expected);
}

// COMBINE LINEAR 4 YIELD_SCORE_AS s WINDOW 20 (counted alias) produces the same
// wire form as the positional variant above.
TEST_F(HybridBuildMRCommandTest, testCombineLinearCountedAliasAndWindowReconstructed) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "LINEAR", "4", "YIELD_SCORE_AS", "s", "WINDOW", "20",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {
        "COMBINE", "LINEAR", "8", "ALPHA", fmtWireDouble(0.3), "BETA", fmtWireDouble(0.7), "WINDOW", "20",
        "YIELD_SCORE_AS", "s"};
    EXPECT_EQ(clause, expected);
}

TEST_F(HybridBuildMRCommandTest, testCombineLinearArgsCountedAliasAndWindowReconstructed) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "LINEAR", "8", "ALPHA", "0.45", "BETA", "0.65",
            "YIELD_SCORE_AS", "s", "WINDOW", "20",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {
        "COMBINE", "LINEAR", "8", "ALPHA", fmtWireDouble(0.45), "BETA", fmtWireDouble(0.65),
        "WINDOW", "20", "YIELD_SCORE_AS", "s"};
    EXPECT_EQ(clause, expected);
}

// No COMBINE clause -> the coordinator still forwards its resolved defaults in
// counted form, so every shard fuses identically regardless of its own version
// defaults (rolling-upgrade consistency).
TEST_F(HybridBuildMRCommandTest, testNoCombineForwardsResolvedDefault) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {"COMBINE", "RRF", "4", "CONSTANT", "60", "WINDOW", "20"};
    EXPECT_EQ(clause, expected);
}

// COMBINE LINEAR 0 YIELD_SCORE_AS s (positional alias, zero count) ->
// counted form with the alias folded into the count (8), full defaults expanded.
TEST_F(HybridBuildMRCommandTest, testCombineLinearZeroCountPositionalAliasReconstructed) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "LINEAR", "0", "YIELD_SCORE_AS", "fused_score",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {
        "COMBINE", "LINEAR", "8", "ALPHA", fmtWireDouble(0.3), "BETA", fmtWireDouble(0.7), "WINDOW", "20",
        "YIELD_SCORE_AS", "fused_score"};
    EXPECT_EQ(clause, expected);
}

// COMBINE RRF 4 CONSTANT 60 WINDOW 20 YIELD_SCORE_AS s (full args + positional
// alias) -> counted form with the alias folded into the count (6).
TEST_F(HybridBuildMRCommandTest, testCombineRRFFullPositionalAliasReconstructed) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "RRF", "4", "CONSTANT", "60", "WINDOW", "20", "YIELD_SCORE_AS", "fused_score",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    });
    std::vector<std::string> expected = {
        "COMBINE", "RRF", "6", "CONSTANT", "60", "WINDOW", "20",
        "YIELD_SCORE_AS", "fused_score"};
    EXPECT_EQ(clause, expected);
}

// A COMBINE token that appears only as a PARAMS *value* (not as a top-level
// clause after VSIM) must not be mistaken for the fusion clause. The
// coordinator forwards exactly one reconstructed clause built from its resolved
// (default) scoring context; the extracted clause is that default, and the
// positional oracle inside the helper confirms the PARAMS block - including its
// literal "COMBINE" value - is preserved verbatim.
TEST_F(HybridBuildMRCommandTest, testCombineInsideParamsNotMistakenForClause) {
    auto clause = buildAndExtractCombineClause({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", "$BLOB",
        "PARAMS", "4", "BLOB", TEST_BLOB_DATA, "COMBINE", "value"
    });
    std::vector<std::string> expected = {"COMBINE", "RRF", "4", "CONSTANT", "60", "WINDOW", "20"};
    EXPECT_EQ(clause, expected);
}

// ----------------------------------------------------------------------------
// Zero-window coverage (MAXSEARCHRESULTS 0): a resolved K of 0 is never
// wire-representable (shards reject "K 0" with "Invalid K value"), so it must
// never be forwarded - not by overwriting an explicit K, and not by
// synthesizing a clause for a bare VSIM.
// ----------------------------------------------------------------------------

class HybridBuildMRCommandZeroWindowTest : public HybridBuildMRCommandTest {
protected:
    void SetUp() override {
        HybridBuildMRCommandTest::SetUp();
        savedMaxSearchResults = RSGlobalConfig.maxSearchResults;
        RSGlobalConfig.maxSearchResults = 0;
    }

    void TearDown() override {
        RSGlobalConfig.maxSearchResults = savedMaxSearchResults;
        HybridBuildMRCommandTest::TearDown();
    }

    size_t savedMaxSearchResults = 0;
};

// Explicit K 100 with a resolved window of 0: the wire carries the client's raw
// 100, not the capped 0. Forwarding "K 0" would make shards reject a query that
// returns an empty result set.
TEST_F(HybridBuildMRCommandZeroWindowTest, testZeroWindowExplicitKForwardsClientValueVerbatim) {
    ParsedMRCommand pmc;
    ASSERT_TRUE(parseAndBuildMRCommandForK({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", "$BLOB",
        "KNN", "2", "K", "100",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }, &pmc));

    EXPECT_FALSE(pmc.forwardResolvedKnnK) << "A resolved K of 0 must never be forwarded";

    long long kValue = -1;
    int kIndex = findKValue(&pmc.xcmd, &kValue);
    EXPECT_NE(kIndex, -1);
    EXPECT_EQ(kValue, 100) << "Wire K must stay the client's raw value, not the capped 0";

    MRCommand_Free(&pmc.xcmd);
}

// A bare VSIM with a resolved window of 0: no KNN clause is synthesized, since
// that would put an unrepresentable "K 0" on the wire.
TEST_F(HybridBuildMRCommandZeroWindowTest, testZeroWindowBareVsimSynthesizesNoClause) {
    ParsedMRCommand pmc;
    ASSERT_TRUE(parseAndBuildMRCommandForK({
        "FT.HYBRID", "test_idx", "SEARCH", "hello",
        "VSIM", "@vector_field", "$BLOB",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }, &pmc));

    EXPECT_FALSE(pmc.forwardResolvedKnnK);
    EXPECT_EQ(pmc.kArgIndex, -1);

    long long kValue = -1;
    EXPECT_EQ(findKValue(&pmc.xcmd, &kValue), -1)
        << "No K token (and no KNN clause) should be synthesized for a zero window";

    MRCommand_Free(&pmc.xcmd);
}

// A resolved window of 0 is not serialized: 0 is outside the shard-side WINDOW
// input range [1, maxWindow]. The clause drops WINDOW and shrinks the count.
TEST_F(HybridBuildMRCommandTest, testCombineRRFZeroWindowOmitsWindow) {
    HybridScoringContext sc = {};
    HybridCombineWireParams cp = rrfWireParams(&sc, /*constant=*/50, /*window=*/0);
    auto clause = buildAndExtractCombineClauseDirect({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", TEST_BLOB_DATA
    }, &cp);
    std::vector<std::string> expected = {"COMBINE", "RRF", "2", "CONSTANT", fmtWireDouble(50)};
    EXPECT_EQ(clause, expected);
}

// RRF with an alias: WINDOW is dropped but YIELD_SCORE_AS stays counted.
TEST_F(HybridBuildMRCommandTest, testCombineRRFZeroWindowWithAliasOmitsWindow) {
    HybridScoringContext sc = {};
    HybridCombineWireParams cp = rrfWireParams(&sc, /*constant=*/40, /*window=*/0, "s");
    auto clause = buildAndExtractCombineClauseDirect({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", TEST_BLOB_DATA
    }, &cp);
    std::vector<std::string> expected = {
        "COMBINE", "RRF", "4", "CONSTANT", fmtWireDouble(40), "YIELD_SCORE_AS", "s"};
    EXPECT_EQ(clause, expected);
}

TEST_F(HybridBuildMRCommandTest, testCombineLinearZeroWindowOmitsWindow) {
    HybridScoringContext sc = {};
    double w[2];
    HybridCombineWireParams cp = linearWireParams(&sc, w, /*alpha=*/0.4,
                                                  /*beta=*/0.6, /*window=*/0);
    auto clause = buildAndExtractCombineClauseDirect({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", TEST_BLOB_DATA
    }, &cp);
    std::vector<std::string> expected = {
        "COMBINE", "LINEAR", "4", "ALPHA", fmtWireDouble(0.4), "BETA", fmtWireDouble(0.6)};
    EXPECT_EQ(clause, expected);
}

TEST_F(HybridBuildMRCommandTest, testCombineLinearZeroWindowWithAliasOmitsWindow) {
    HybridScoringContext sc = {};
    double w[2];
    HybridCombineWireParams cp = linearWireParams(&sc, w, /*alpha=*/0.3,
                                                  /*beta=*/0.7, /*window=*/0, "s");
    auto clause = buildAndExtractCombineClauseDirect({
        "FT.HYBRID", "test_idx", "SEARCH", "hello", "VSIM", "@vector_field", TEST_BLOB_DATA
    }, &cp);
    std::vector<std::string> expected = {
        "COMBINE", "LINEAR", "6", "ALPHA", fmtWireDouble(0.3),
        "BETA", fmtWireDouble(0.7), "YIELD_SCORE_AS", "s"};
    EXPECT_EQ(clause, expected);
}

// Verify that coordinator pipeline construction requests SORTABLE fields
// referenced in APPLY/FILTER/SORTBY/GROUPBY from shards via LOAD, because
// coordinator rows have no local sorting vector.
class HybridDistributedPlanSortableTest : public ::testing::Test {
protected:
    void SetUp() override {
        ConcurrentSearch_CreatePool(1);
        ctx = RedisModule_GetThreadSafeContext(NULL);
        QueryError qerr = QueryError_Default();
        RMCK::ArgvList createArgs(ctx, "FT.CREATE", "sortable_idx", "ON", "HASH",
                                  "LANGUAGE_FIELD", "my_lang",
                                  "SCHEMA", "title", "TEXT",
                                  "price", "NUMERIC", "SORTABLE",
                                  "raw_price", "AS", "aliased_price", "NUMERIC", "SORTABLE",
                                  "category", "TAG", "SORTABLE",
                                  "my_lang", "TAG", "SORTABLE",
                                  "vector_field", "VECTOR", "FLAT", "6",
                                  "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "COSINE");
        indexSpec = Indexes_CreateNewSpec(ctx, createArgs, createArgs.size(), &qerr);
        ASSERT_NE(indexSpec, nullptr)
            << "Failed to create index: " << QueryError_GetDisplayableError(&qerr, false);
    }

    void TearDown() override {
        if (indexSpec) {
            Indexes_RemoveSpecFromGlobals(indexSpec->own_ref, false);
        }
        if (ctx) {
            RedisModule_FreeThreadSafeContext(ctx);
        }
        ConcurrentSearch_ThreadPoolDestroy();
    }

    // Build the coordinator distributed pipeline for `inputArgs` against `idxName`
    // and return the serialized shard tokens (including implicit/unresolved LOAD clauses).
    std::vector<std::string> buildDistributedTokensForIndex(
        const char *idxName, const std::vector<const char *> &inputArgs) {
        std::vector<const char *> argsWithNull = inputArgs;
        argsWithNull.push_back(nullptr);
        RMCK::ArgvList args(ctx, argsWithNull.data(), inputArgs.size());

        RedisSearchCtx *sctx = NewSearchCtxC(ctx, idxName, true);
        EXPECT_NE(sctx, nullptr);
        if (!sctx) {
            return {};
        }
        HybridRequest *hreq = MakeDefaultHybridRequest(sctx, args, args.size());
        EXPECT_NE(hreq, nullptr);
        if (!hreq) {
            SearchCtx_Free(sctx);
            return {};
        }

        HybridPipelineParams hybridParams = {};
        ParseHybridCommandCtx cmd = {};
        cmd.search = hreq->requests[0];
        cmd.vector = hreq->requests[1];
        cmd.tailPlan = &hreq->tailPipeline->ap;
        cmd.hybridParams = &hybridParams;
        cmd.reqConfig = &hreq->base.reqConfig;
        cmd.timeoutConfig = &hreq->base.limits.timeout.config;
        cmd.cursorConfig = &hreq->base.cursorConfig;
        cmd.coordDispatchTime = &hreq->profileClocks.coordDispatchTime;

        ArgsCursor ac = {};
        HybridRequest_InitArgsCursor(hreq, &ac, args.size());
        QueryError status = QueryError_Default();
        int rc = parseHybridCommand(ctx, &ac, sctx, &cmd, &status, false, EXEC_NO_FLAGS);
        EXPECT_EQ(rc, REDISMODULE_OK) << QueryError_GetDisplayableError(&status, false);

        // Mirror HybridRequest_prepareForExecution: propagate parsed flags onto hreq
        // before HybridRequest_BuildDistributedPipeline inspects QEXEC_AGG_LOAD_ALL.
        hreq->reqflags =
            (QEFlags)hybridParams.aggregationParams.common.reqflags | QEXEC_F_IS_COORDINATOR;

        for (size_t i = 0; i < hreq->nrequests; i++) {
            EXPECT_EQ(AGGPLN_Distribute(AREQ_AGGPlan(hreq->requests[i]), &status), REDISMODULE_OK)
                << QueryError_GetDisplayableError(&status, false);
        }

        RLookup *lookups[HYBRID_REQUEST_NUM_SUBQUERIES] = {0};
        arrayof(char *) serialized =
            HybridRequest_BuildDistributedPipeline(hreq, &hybridParams, lookups, &status);
        EXPECT_NE(serialized, nullptr) << QueryError_GetDisplayableError(&status, false);

        std::vector<std::string> out;
        if (serialized) {
            for (size_t i = 0; i < array_len(serialized); i++) {
                out.emplace_back(serialized[i]);
            }
        }

        HybridPipelineParams_Cleanup(&hybridParams);
        HybridRequest_Free(hreq);
        return out;
    }

    std::vector<std::string> buildDistributedTokens(const std::vector<const char *> &inputArgs) {
        return buildDistributedTokensForIndex("sortable_idx", inputArgs);
    }

    // Parse all `LOAD <n> <arg1> ... <argn>` and `LOAD *` clauses out of `toks`,
    // asserting well-formed counts and returning all loaded field tokens in order.
    static std::vector<std::string> extractLoadedFieldTokens(const std::vector<std::string> &toks) {
        std::vector<std::string> loaded;
        for (size_t i = 0; i < toks.size(); i++) {
            if (toks[i] != "LOAD") {
                continue;
            }
            EXPECT_LT(i + 1, toks.size()) << "LOAD missing argument";
            if (i + 1 >= toks.size()) {
                break;
            }
            if (toks[i + 1] == "*") {
                loaded.push_back("*");
                i += 1;
                continue;
            }
            long count = atol(toks[i + 1].c_str());
            EXPECT_GT(count, 0);
            EXPECT_LE(i + 1 + (size_t)count, toks.size()) << "LOAD count exceeds token stream";
            for (long j = 0; j < count && i + 2 + (size_t)j < toks.size(); j++) {
                loaded.push_back(toks[i + 2 + j]);
            }
            i += 1 + (size_t)count;
        }
        return loaded;
    }

    RedisModuleCtx *ctx = nullptr;
    IndexSpec *indexSpec = nullptr;
};

TEST_F(HybridDistributedPlanSortableTest, testApplyRequestsSortableFieldFromShards) {
    auto loaded = extractLoadedFieldTokens(buildDistributedTokens({
        "FT.HYBRID", "sortable_idx",
        "SEARCH", "*",
        "VSIM", "@vector_field", "$BLOB",
        "APPLY", "@price * 2", "AS", "doubled",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }));
    EXPECT_EQ(countTok(loaded, "@price"), 1);
}

TEST_F(HybridDistributedPlanSortableTest, testFilterRequestsSortableFieldFromShards) {
    auto loaded = extractLoadedFieldTokens(buildDistributedTokens({
        "FT.HYBRID", "sortable_idx",
        "SEARCH", "*",
        "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "RRF", "2", "CONSTANT", "60",
        "FILTER", "@price > 10",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }));
    EXPECT_EQ(countTok(loaded, "@price"), 1);
}

TEST_F(HybridDistributedPlanSortableTest, testSortbyRequestsSortableFieldFromShards) {
    auto loaded = extractLoadedFieldTokens(buildDistributedTokens({
        "FT.HYBRID", "sortable_idx",
        "SEARCH", "*",
        "VSIM", "@vector_field", "$BLOB",
        "SORTBY", "2", "@price", "DESC",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }));
    EXPECT_EQ(countTok(loaded, "@price"), 1);
}

TEST_F(HybridDistributedPlanSortableTest, testGroupbyAndReduceRequestSortableFieldsFromShards) {
    auto loaded = extractLoadedFieldTokens(buildDistributedTokens({
        "FT.HYBRID", "sortable_idx",
        "SEARCH", "*",
        "VSIM", "@vector_field", "$BLOB",
        "GROUPBY", "1", "@category", "REDUCE", "SUM", "1", "@price", "AS", "total",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }));
    EXPECT_EQ(countTok(loaded, "@category"), 1);
    EXPECT_EQ(countTok(loaded, "@price"), 1);
}

TEST_F(HybridDistributedPlanSortableTest, testExplicitLoadDoesNotDuplicateSortableField) {
    auto loaded = extractLoadedFieldTokens(buildDistributedTokens({
        "FT.HYBRID", "sortable_idx",
        "SEARCH", "*",
        "VSIM", "@vector_field", "$BLOB",
        "LOAD", "2", "@__key", "@price",
        "APPLY", "@price * 2", "AS", "doubled",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }));
    EXPECT_EQ(countTok(loaded, "@price"), 1);
}

TEST_F(HybridDistributedPlanSortableTest, testApplyOverridingSortableFieldStillRequestsFromShards) {
    auto loaded = extractLoadedFieldTokens(buildDistributedTokens({
        "FT.HYBRID", "sortable_idx",
        "SEARCH", "*",
        "VSIM", "@vector_field", "$BLOB",
        "APPLY", "@price * 2", "AS", "price",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }));
    EXPECT_EQ(countTok(loaded, "@price"), 1);
}

TEST_F(HybridDistributedPlanSortableTest, testFilterThenApplyOverrideStillRequestsFromShards) {
    auto loaded = extractLoadedFieldTokens(buildDistributedTokens({
        "FT.HYBRID", "sortable_idx",
        "SEARCH", "*",
        "VSIM", "@vector_field", "$BLOB",
        "COMBINE", "RRF", "2", "CONSTANT", "60",
        "FILTER", "@price > 10",
        "APPLY", "0", "AS", "price",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }));
    EXPECT_EQ(countTok(loaded, "@price"), 1);
}

TEST_F(HybridDistributedPlanSortableTest, testLoadStarOnHashDoesNotAppendSortableFields) {
    auto loaded = extractLoadedFieldTokens(buildDistributedTokens({
        "FT.HYBRID", "sortable_idx",
        "SEARCH", "*",
        "VSIM", "@vector_field", "$BLOB",
        "LOAD", "*",
        "APPLY", "@price * 2", "AS", "doubled",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }));
    EXPECT_EQ(loaded, (std::vector<std::string>{"*", "@__key"}));
}

TEST_F(HybridDistributedPlanSortableTest, testLoadStarOnHashStillLoadsAliasedSchemaField) {
    auto loaded = extractLoadedFieldTokens(buildDistributedTokens({
        "FT.HYBRID", "sortable_idx",
        "SEARCH", "*",
        "VSIM", "@vector_field", "$BLOB",
        "LOAD", "*",
        "APPLY", "@aliased_price * 2", "AS", "doubled",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }));
    EXPECT_EQ(countTok(loaded, "*"), 1);
    EXPECT_EQ(countTok(loaded, "@aliased_price"), 1);
}

TEST_F(HybridDistributedPlanSortableTest, testHiddenSortableControlFieldUsesWireAlias) {
    auto loaded = extractLoadedFieldTokens(buildDistributedTokens({
        "FT.HYBRID", "sortable_idx",
        "SEARCH", "*",
        "VSIM", "@vector_field", "$BLOB",
        "APPLY", "exists(@my_lang)", "AS", "has_lang",
        "PARAMS", "2", "BLOB", TEST_BLOB_DATA
    }));
    EXPECT_EQ(countTok(loaded, "@my_lang"), 1);
    EXPECT_EQ(countTok(loaded, "AS"), 1);
    EXPECT_EQ(countTok(loaded, "__rs_hybrid_hidden_0"), 1);
}
