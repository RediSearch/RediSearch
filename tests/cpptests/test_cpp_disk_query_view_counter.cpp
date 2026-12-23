/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "gtest/gtest.h"
// Before common.h, which reaches dict.h through spec.h with C++ linkage otherwise.
extern "C" {
#include "util/dict.h"
}
#include "common.h"
#include "module.h"
#include <vector>
extern "C" {
#include "hybrid/hybrid_request.h"
#include "obfuscation/hidden.h"
#include "result_processor.h"
#include "search_result_ffi.h"
#include "sorting_vector_ffi.h"
#include "search_ctx.h"
#include "search_disk.h"
#include "search_disk_api.h"
extern RedisSearchDiskAPI* disk;
extern RedisSearchDisk* disk_db;
int HybridRequest_StartCursors(HybridRequest* req, RedisModuleCtx* replyCtx, QueryError* status,
                               bool backgroundDepletion);
}

class DiskQueryViewCounterTest : public ::testing::Test {
 protected:
  static bool failNextCreate;
  static int sentinel;

  RedisSearchDiskAPI* savedDisk = nullptr;
  RedisSearchDiskAPI api{};
  RedisSearchDiskIndexSpec* index = reinterpret_cast<RedisSearchDiskIndexSpec*>(&sentinel);

  void SetUp() override {
    failNextCreate = false;
    api.index.createQueryView = [](RedisSearchDiskIndexSpec*) -> RedisSearchDiskQueryView* {
      return failNextCreate ? nullptr : reinterpret_cast<RedisSearchDiskQueryView*>(&sentinel);
    };
    api.index.freeQueryView = [](RedisSearchDiskQueryView*) {};
    savedDisk = disk;
    disk = &api;
    ASSERT_EQ(SearchDisk_GetLiveQueryViewCount(), 0u);
  }

  void TearDown() override {
    disk = savedDisk;
  }
};

bool DiskQueryViewCounterTest::failNextCreate = false;
int DiskQueryViewCounterTest::sentinel = 0;

TEST_F(DiskQueryViewCounterTest, CountsCreatedAndFreedQueryViews) {
  RedisSearchDiskQueryView* a = SearchDisk_CreateQueryView(index);
  RedisSearchDiskQueryView* b = SearchDisk_CreateQueryView(index);
  ASSERT_NE(a, nullptr);
  ASSERT_NE(b, nullptr);
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 2u);

  SearchDisk_FreeQueryView(a);
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 1u);
  SearchDisk_FreeQueryView(b);
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 0u);
}

TEST_F(DiskQueryViewCounterTest, FailedCreateIsNotCounted) {
  failNextCreate = true;
  EXPECT_EQ(SearchDisk_CreateQueryView(index), nullptr);
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 0u);
}

TEST_F(DiskQueryViewCounterTest, FreeingNullIsNotCounted) {
  RedisSearchDiskQueryView* view = SearchDisk_CreateQueryView(index);
  SearchDisk_FreeQueryView(nullptr);
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 1u);
  SearchDisk_FreeQueryView(view);
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 0u);
}

// A two-subquery hybrid request on a disk-backed index, with just enough state to take each
// subquery's own read view as HybridRequest_BuildDepletionPipeline does: a lockable spec, since
// SearchCtx_OpenDiskQueryView asserts the spec read lock.
class HybridQueryViewTest : public DiskQueryViewCounterTest {
 protected:
  bool savedFlex = false;
  RedisSearchDisk* savedDiskDb = nullptr;
  dictType type{};
  IndexSpec spec{};
  AREQ first{};
  AREQ second{};
  AREQ* subqueries[2] = {&first, &second};
  RedisSearchCtx firstCtx = SEARCH_CTX_STATIC(nullptr, &spec);
  RedisSearchCtx secondCtx = SEARCH_CTX_STATIC(nullptr, &spec);
  HybridRequest hybrid{};

  void SetUp() override {
    DiskQueryViewCounterTest::SetUp();
    savedFlex = isFlex;
    savedDiskDb = disk_db;
    isFlex = true;
    disk_db = reinterpret_cast<RedisSearchDisk*>(&sentinel);
    ASSERT_EQ(pthread_rwlock_init(&spec.rwlock, nullptr), 0);
    spec.keysDict = dictCreate(&type, nullptr);
    spec.diskSpec = index;
    spec.specName = NewHiddenString("idx", 3, true);
    first.sctx = &firstCtx;
    second.sctx = &secondCtx;
    first.base.reply.err = QueryError_Default();
    second.base.reply.err = QueryError_Default();
    hybrid.requests = subqueries;
    hybrid.nrequests = 2;
  }

  int openQueryViews() {
    int rc = REDISMODULE_OK;
    IndexSpec_LockRead(&spec);
    for (AREQ* sub : subqueries) {
      if (SearchCtx_OpenDiskQueryView(AREQ_SearchCtx(sub), &sub->base.reply.err) !=
          REDISMODULE_OK) {
        rc = REDISMODULE_ERR;
        break;
      }
    }
    IndexSpec_Unlock(&spec);
    return rc;
  }

  void TearDown() override {
    QueryError_ClearError(&first.base.reply.err);
    QueryError_ClearError(&second.base.reply.err);
    HiddenString_Free(spec.specName, true);
    IndexSpec_AssertLockNotHeld();
    dictRelease(spec.keysDict);
    EXPECT_EQ(pthread_rwlock_destroy(&spec.rwlock), 0);
    isFlex = savedFlex;
    disk_db = savedDiskDb;
    DiskQueryViewCounterTest::TearDown();
  }
};

// Stand-in result processors that record when they are freed and how many views were still
// alive at that moment, to pin the order the teardown must keep.
struct FakeRP {
  ResultProcessor base;
  int id;
};
static std::vector<int> freedIds;
static std::vector<size_t> liveViewsWhenFreed;

static void fakeRPFree(ResultProcessor* rp) {
  freedIds.push_back(reinterpret_cast<FakeRP*>(rp)->id);
  liveViewsWhenFreed.push_back(SearchDisk_GetLiveQueryViewCount());
}

class HybridReleaseUpstreamTest : public HybridQueryViewTest {
 protected:
  FakeRP chains[2][3]{};  // per subquery: [0] root, [1] middle, [2] depleter

  void SetUp() override {
    HybridQueryViewTest::SetUp();
    freedIds.clear();
    liveViewsWhenFreed.clear();
    AREQ* subs[2] = {&first, &second};
    for (int q = 0; q < 2; q++) {
      QueryProcessingCtx* qctx = &subs[q]->pipeline.qctx;
      *qctx = {};
      for (int i = 0; i < 3; i++) {
        chains[q][i].id = q * 10 + i;
        chains[q][i].base.Free = fakeRPFree;
        chains[q][i].base.type = i == 2 ? RP_DEPLETER : RP_INDEX;
        QITR_PushRP(qctx, &chains[q][i].base);
      }
    }
  }
};

TEST_F(HybridReleaseUpstreamTest, FreesUpstreamBeforeTheQueryViewAndKeepsTheDepleter) {
  ASSERT_EQ(openQueryViews(), REDISMODULE_OK);
  HybridRequest_ReleaseDepletedUpstream(&hybrid);

  // The middle and root processors go, downstream first, while the view is still alive.
  // Each subquery frees its own view, so the other one is still alive while the first
  // subquery's chain is freed.
  EXPECT_EQ(freedIds, (std::vector<int>{1, 0, 11, 10}));
  EXPECT_EQ(liveViewsWhenFreed, (std::vector<size_t>{2, 2, 1, 1}));
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 0u);
  EXPECT_EQ(firstCtx.diskQueryView, nullptr);
  EXPECT_EQ(secondCtx.diskQueryView, nullptr);

  // What is left is the depleter alone, so the request's own teardown frees just that.
  for (AREQ* sub : {&first, &second}) {
    QueryProcessingCtx* qctx = &sub->pipeline.qctx;
    EXPECT_EQ(qctx->endProc, qctx->rootProc);
    EXPECT_EQ(qctx->endProc->type, RP_DEPLETER);
    EXPECT_EQ(qctx->endProc->upstream, nullptr);
  }
  freedIds.clear();
  QITR_FreeChain(&first.pipeline.qctx);
  QITR_FreeChain(&second.pipeline.qctx);
  EXPECT_EQ(freedIds, (std::vector<int>{2, 12}));
}

TEST_F(HybridReleaseUpstreamTest, ProfileModeKeepsTheChainAndTheQueryView) {
  hybrid.reqflags |= QEXEC_F_PROFILE;
  ASSERT_EQ(openQueryViews(), REDISMODULE_OK);
  HybridRequest_ReleaseDepletedUpstream(&hybrid);

  EXPECT_TRUE(freedIds.empty());
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 2u);
  EXPECT_NE(firstCtx.diskQueryView, nullptr);
  EXPECT_NE(first.pipeline.qctx.endProc->upstream, nullptr);

  SearchCtx_CleanUp(&firstCtx);
  SearchCtx_CleanUp(&secondCtx);
}

TEST_F(HybridReleaseUpstreamTest, IndexWithoutDiskBackingIsLeftAlone) {
  spec.diskSpec = nullptr;
  ASSERT_EQ(openQueryViews(), REDISMODULE_OK);
  HybridRequest_ReleaseDepletedUpstream(&hybrid);

  EXPECT_TRUE(freedIds.empty());
  EXPECT_NE(first.pipeline.qctx.endProc->upstream, nullptr);
}

// Drives HybridRequest_StartCursors with real depleters over stand-in upstreams, to
// pin which outcomes of depletion release the view and which leave it for the teardown.
class HybridStartCursorsTest : public HybridQueryViewTest {
 protected:
  static int upstreamRc;
  static int secondSubqueryRc;  // the second subquery's result; kSameRc follows upstreamRc
  static constexpr int kSameRc = -1;
  static QueryRequestLimits* timeoutToTrip;  // marked timed out from inside the upstream read
  FakeRP upstream[2][2]{};                    // per subquery: [0] root, [1] middle
  RPStatus subqueriesReturnCodes[2]{};
  QueryError status = QueryError_Default();

  static int fakeNext(ResultProcessor* rp, SearchResult*) {
    if (timeoutToTrip) {
      QueryRequestLimits_MarkTimedOut(timeoutToTrip);
    }
    const bool second = reinterpret_cast<FakeRP*>(rp)->id >= 10;
    return second && secondSubqueryRc != kSameRc ? secondSubqueryRc : upstreamRc;
  }

  void SetUp() override {
    HybridQueryViewTest::SetUp();
    freedIds.clear();
    liveViewsWhenFreed.clear();
    upstreamRc = RS_RESULT_EOF;
    secondSubqueryRc = kSameRc;
    timeoutToTrip = nullptr;
    TimeoutConfig timeoutConfig = {.queryTimeoutMS = 0, .timeoutPolicy = TimeoutPolicy_Fail};
    QueryRequestLimits_Init(&hybrid.base.limits, &timeoutConfig);
    QueryRequestLimits_BeginCycle(&hybrid.base.limits, QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT);
    hybrid.base.replyDeferred = true;  // the reply callback replies, not StartCursors
    hybrid.subqueriesReturnCodes = subqueriesReturnCodes;

    AREQ* subs[2] = {&first, &second};
    for (int q = 0; q < 2; q++) {
      QueryProcessingCtx* qctx = &subs[q]->pipeline.qctx;
      *qctx = {};
      for (int i = 0; i < 2; i++) {
        upstream[q][i].id = q * 10 + i;
        upstream[q][i].base.Free = fakeRPFree;
        upstream[q][i].base.Next = fakeNext;
        upstream[q][i].base.type = RP_INDEX;
        QITR_PushRP(qctx, &upstream[q][i].base);
      }
      QITR_PushRP(qctx, RPDepleter_New());
      qctx->timeoutPolicy = TimeoutPolicy_Fail;
    }
    ASSERT_EQ(openQueryViews(), REDISMODULE_OK);
  }

  void TearDown() override {
    // What AREQ_Free does to the pipelines, then to the contexts.
    QITR_FreeChain(&first.pipeline.qctx);
    QITR_FreeChain(&second.pipeline.qctx);
    SearchCtx_CleanUp(&firstCtx);
    SearchCtx_CleanUp(&secondCtx);
    QueryError_ClearError(&status);
    EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 0u);
    HybridQueryViewTest::TearDown();
  }

  bool released() const {
    return firstCtx.diskQueryView == nullptr && secondCtx.diskQueryView == nullptr;
  }
};
int HybridStartCursorsTest::upstreamRc = RS_RESULT_EOF;
int HybridStartCursorsTest::secondSubqueryRc = HybridStartCursorsTest::kSameRc;
QueryRequestLimits* HybridStartCursorsTest::timeoutToTrip = nullptr;

TEST_F(HybridStartCursorsTest, SuccessfulDepletionReleasesUpstreamAndQueryViewBeforePublishing) {
  ASSERT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, false), REDISMODULE_OK);
  EXPECT_TRUE(released());
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 0u);
  EXPECT_EQ(freedIds, (std::vector<int>{1, 0, 11, 10}));
  EXPECT_EQ(liveViewsWhenFreed, (std::vector<size_t>{2, 2, 1, 1}));
  EXPECT_EQ(first.base.cursorInfo.disposition, CURSOR_DISPOSITION_PAUSE);
  EXPECT_EQ(second.base.cursorInfo.disposition, CURSOR_DISPOSITION_PAUSE);
}

TEST_F(HybridStartCursorsTest, PartialTimeoutUnderReturnPolicyKeepsTheChainForTheTeardown) {
  // In-flight disk reads are drained when the iterators are freed, which must not delay the reply.
  upstreamRc = RS_RESULT_STOPPED;
  hybrid.base.limits.timeout.config.timeoutPolicy = TimeoutPolicy_Return;
  ASSERT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, false), REDISMODULE_OK);
  EXPECT_FALSE(released());
  EXPECT_TRUE(freedIds.empty());
  EXPECT_EQ(first.base.cursorInfo.disposition, CURSOR_DISPOSITION_PAUSE);
}

TEST_F(HybridStartCursorsTest, FailedBackgroundDepletionReleasesViewsBeforeCursorTeardown) {
  // Stop the subqueries, leaving the parent live so the worker actually launches both jobs.
  StrongRef sync = DepleterSync_New(2);
  for (AREQ* sub : subqueries) {
    QueryRequestLimits_Init(&sub->base.limits, &hybrid.base.limits.timeout.config);
    QueryRequestLimits_BeginCycle(&sub->base.limits, QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT);
    QueryRequestLimits_MarkTimedOut(&sub->base.limits);
    RedisSearchCtx* ctx = AREQ_SearchCtx(sub);
    ctx->limits = &sub->base.limits;

    QueryProcessingCtx* qctx = &sub->pipeline.qctx;
    ResultProcessor* foreground = qctx->endProc;
    qctx->endProc = foreground->upstream;
    foreground->Free(foreground);
    QITR_PushRP(qctx, RPSafeDepleter_New(StrongRef_Clone(sync), ctx, depleterPool));
  }
  StrongRef_Release(sync);

  ASSERT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, true), REDISMODULE_ERR);
  EXPECT_EQ(QueryError_GetCode(&status), QUERY_ERROR_CODE_TIMED_OUT);
  EXPECT_TRUE(released());
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 0u);
  EXPECT_EQ(freedIds, (std::vector<int>{1, 0, 11, 10}));
  for (AREQ* sub : subqueries) {
    EXPECT_EQ(sub->pipeline.qctx.rootProc, sub->pipeline.qctx.endProc);
    EXPECT_EQ(sub->pipeline.qctx.endProc->upstream, nullptr);
    EXPECT_EQ(sub->base.cursorInfo.disposition, CURSOR_DISPOSITION_FREE);
  }
}

TEST_F(HybridStartCursorsTest, TimeoutUnderFailPolicyKeepsTheChainForTheTeardown) {
  upstreamRc = RS_RESULT_STOPPED;
  EXPECT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, false), REDISMODULE_ERR);
  EXPECT_FALSE(released());
  EXPECT_TRUE(freedIds.empty());
}

// One subquery stops for memory while a sibling's deadline elapses: the depletion result collapses
// both into a timeout, which ON_TIMEOUT must still decide under ON_OOM RETURN.
TEST_F(HybridStartCursorsTest, SiblingDeadlineBesideAnOomStopFollowsTheTimeoutPolicy) {
  TimeoutConfig timeoutConfig = {.queryTimeoutMS = 0, .timeoutPolicy = TimeoutPolicy_Fail};
  QueryRequestLimits_Init(&first.base.limits, &timeoutConfig);
  QueryRequestLimits_Init(&second.base.limits, &timeoutConfig);
  QueryRequestLimits_RequestMemoryStop(&first.base.limits);
  *QueryRequestLimits_GetClockDeadlineForUpdate(&second.base.limits) = {0, 0};
  hybrid.base.reqConfig.oomPolicy = OomPolicy_Return;
  upstreamRc = RS_RESULT_STOPPED;
  EXPECT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, false), REDISMODULE_ERR);
  EXPECT_EQ(QueryError_GetCode(&status), QUERY_ERROR_CODE_TIMED_OUT);
}

TEST_F(HybridStartCursorsTest, OomStopAloneIgnoresTheTimeoutPolicy) {
  TimeoutConfig timeoutConfig = {.queryTimeoutMS = 0, .timeoutPolicy = TimeoutPolicy_Fail};
  QueryRequestLimits_Init(&first.base.limits, &timeoutConfig);
  QueryRequestLimits_Init(&second.base.limits, &timeoutConfig);
  QueryRequestLimits_RequestMemoryStop(&first.base.limits);
  hybrid.base.reqConfig.oomPolicy = OomPolicy_Return;
  upstreamRc = RS_RESULT_STOPPED;
  secondSubqueryRc = RS_RESULT_EOF;
  EXPECT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, false), REDISMODULE_OK);
}

// The stopped subquery's own deadline elapsed too: the timeout outranks the stop under ON_OOM
// RETURN, so ON_TIMEOUT FAIL replies its error.
TEST_F(HybridStartCursorsTest, StoppedSubqueryBesideItsOwnDeadlineFollowsTheTimeoutPolicy) {
  TimeoutConfig timeoutConfig = {.queryTimeoutMS = 0, .timeoutPolicy = TimeoutPolicy_Fail};
  QueryRequestLimits_Init(&first.base.limits, &timeoutConfig);
  QueryRequestLimits_Init(&second.base.limits, &timeoutConfig);
  QueryRequestLimits_RequestMemoryStop(&first.base.limits);
  *QueryRequestLimits_GetClockDeadlineForUpdate(&first.base.limits) = {0, 0};
  hybrid.base.reqConfig.oomPolicy = OomPolicy_Return;
  upstreamRc = RS_RESULT_STOPPED;
  secondSubqueryRc = RS_RESULT_EOF;
  EXPECT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, false), REDISMODULE_ERR);
  EXPECT_EQ(QueryError_GetCode(&status), QUERY_ERROR_CODE_TIMED_OUT);
}

// The sibling's deadline has elapsed by the time depletion is classified, but it finished before
// it: its recorded result, not the clock, says whether it timed out.
TEST_F(HybridStartCursorsTest, SiblingFinishedJustBeforeItsDeadlineIsNotATimeout) {
  TimeoutConfig timeoutConfig = {.queryTimeoutMS = 0, .timeoutPolicy = TimeoutPolicy_Fail};
  QueryRequestLimits_Init(&first.base.limits, &timeoutConfig);
  QueryRequestLimits_Init(&second.base.limits, &timeoutConfig);
  QueryRequestLimits_RequestMemoryStop(&first.base.limits);
  *QueryRequestLimits_GetClockDeadlineForUpdate(&second.base.limits) = {0, 0};
  hybrid.base.reqConfig.oomPolicy = OomPolicy_Return;
  upstreamRc = RS_RESULT_STOPPED;
  secondSubqueryRc = RS_RESULT_EOF;
  EXPECT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, false), REDISMODULE_OK);
}

TEST_F(HybridStartCursorsTest, DepletionErrorKeepsTheChainForTheTeardown) {
  upstreamRc = RS_RESULT_ERROR;
  EXPECT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, false), REDISMODULE_ERR);
  EXPECT_FALSE(released());
  EXPECT_TRUE(freedIds.empty());
}

TEST_F(HybridStartCursorsTest, TimeoutAfterDepletionLeavesATrimmedChainThatTearsDownCleanly) {
  // The blocked-client timeout fires while depleting: depletion itself succeeds and releases,
  // then the publication check fails and the container frees the subqueries.
  timeoutToTrip = &hybrid.base.limits;
  EXPECT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, false), REDISMODULE_ERR);
  EXPECT_TRUE(released());
  EXPECT_EQ(freedIds, (std::vector<int>{1, 0, 11, 10}));
  EXPECT_EQ(first.base.cursorInfo.disposition, CURSOR_DISPOSITION_FREE);

  // TearDown frees only the depleters left behind; each must be freed exactly once.
}

// Rows buffered by the depleters must stay readable after the iterators and the view they were
// read from are gone: they own their document metadata and carry no borrowed index result.
TEST_F(HybridStartCursorsTest, BufferedRowsAreReadableAfterTheEarlyRelease) {
  static int rowsLeft;
  rowsLeft = 3;
  for (int q = 0; q < 2; q++) {
    upstream[q][0].base.Next = [](ResultProcessor*, SearchResult* res) {
      if (rowsLeft == 0) {
        return static_cast<int>(RS_RESULT_EOF);
      }
      RSDocumentMetadata* dmd = reinterpret_cast<RSDocumentMetadata*>(rm_calloc(1, sizeof(*dmd)));
      dmd->ref_count = 1;
      dmd->sortVector = RSSortingVector_Empty();
      dmd->id = rowsLeft--;
      SearchResult_SetDocId(res, dmd->id);
      SearchResult_SetDocumentMetadata(res, dmd);
      return static_cast<int>(RS_RESULT_OK);
    };
    // The middle processor passes rows through from the root.
    upstream[q][1].base.Next = [](ResultProcessor* rp, SearchResult* res) {
      return rp->upstream->Next(rp->upstream, res);
    };
  }
  ASSERT_EQ(HybridRequest_StartCursors(&hybrid, nullptr, &status, false), REDISMODULE_OK);
  ASSERT_TRUE(released());
  EXPECT_EQ(SearchDisk_GetLiveQueryViewCount(), 0u);

  ResultProcessor* depleter = first.pipeline.qctx.endProc;
  for (t_docId expected : {3, 2, 1}) {
    SearchResult res = SearchResult_New();
    ASSERT_EQ(depleter->Next(depleter, &res), RS_RESULT_OK);
    EXPECT_EQ(SearchResult_GetDocId(&res), expected);
    ASSERT_NE(SearchResult_GetDocumentMetadata(&res), nullptr);
    EXPECT_EQ(SearchResult_GetDocumentMetadata(&res)->id, expected);
    SearchResult_Destroy(&res);
  }
  SearchResult res = SearchResult_New();
  EXPECT_EQ(depleter->Next(depleter, &res), RS_RESULT_EOF);
  SearchResult_Destroy(&res);
}
