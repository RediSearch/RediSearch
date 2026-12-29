/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/


#include "result_processor.h"
#include "query.h"
#include "query_request.h"
#include "value_ffi.h"
#include "gtest/gtest.h"
#include "search_result_ffi.h"
#include "search_result.h"

struct processor1Ctx : public ResultProcessor {
  processor1Ctx() {
    memset(static_cast<ResultProcessor *>(this), 0, sizeof(ResultProcessor));
    counter = 0;
  }
  int counter;
  RLookupKey *kout = NULL;
};

#define NUM_RESULTS 5

static int p1_Next(ResultProcessor *rp, SearchResult *res) {
  processor1Ctx *p = static_cast<processor1Ctx *>(rp);
  if (p->counter >= NUM_RESULTS) return RS_RESULT_EOF;

  SearchResult_SetDocId(res, ++p->counter);
  SearchResult_SetScore(res, (double)SearchResult_GetDocId(res));
  RLookup_WriteOwnKey(p->kout, SearchResult_GetRowDataMut(res), RSValue_NewNumber(SearchResult_GetDocId(res)));
  return RS_RESULT_OK;
}

static int p2_Next(ResultProcessor *rp, SearchResult *res) {
  int rc = rp->upstream->Next(rp->upstream, res);
  processor1Ctx *p = static_cast<processor1Ctx *>(rp);
  if (rc == RS_RESULT_EOF) return rc;
  rp->parent->totalResults++;
  return RS_RESULT_OK;
}

static int numFreed = 0;

static void resultProcessor_GenericFree(ResultProcessor *rp) {
  numFreed++;
  delete static_cast<processor1Ctx *>(rp);
}

class ResultProcessorTest : public ::testing::Test {};

TEST_F(ResultProcessorTest, testProcessorChain) {
  QueryProcessingCtx qitr = {0};
  RLookup lk = RLookup_New();
  processor1Ctx *p = new processor1Ctx();
  p->counter = 0;
  p->Next = p1_Next;
  p->Free = resultProcessor_GenericFree;
  p->kout = RLookup_GetKey_Write(&lk, "foo", RLOOKUP_F_NOFLAGS);
  QITR_PushRP(&qitr, p);

  processor1Ctx *p2 = new processor1Ctx();
  p2->Next = p2_Next;
  p2->Free = resultProcessor_GenericFree;
  QITR_PushRP(&qitr, p2);

  size_t count = 0;
  SearchResult r = SearchResult_New();
  ResultProcessor *rpTail = qitr.endProc;
  while (rpTail->Next(rpTail, &r) == RS_RESULT_OK) {
    count++;
    ASSERT_EQ(count, SearchResult_GetDocId(&r));
    ASSERT_EQ(count, SearchResult_GetScore(&r));
    RSValue *v = RLookupRow_Get(p->kout, SearchResult_GetRowData(&r));
    ASSERT_TRUE(v != NULL);
    ASSERT_EQ(RSValueType_Number, RSValue_Type(v));
    ASSERT_EQ(count, RSValue_Number_Get(v));
    SearchResult_Clear(&r);
  }

  ASSERT_EQ(NUM_RESULTS, count);
  ASSERT_EQ(NUM_RESULTS, qitr.totalResults);
  SearchResult_Destroy(&r);

  numFreed = 0;
  QITR_FreeChain(&qitr);
  ASSERT_EQ(2, numFreed);
  RLookup_Cleanup(&lk);
}

TEST_F(ResultProcessorTest, sorterEndsOnABlockedClientTimeoutAfterAnOomStop) {
  // Under ON_OOM RETURN a sorter keeps filling past an OOM stop; a blocked-client timeout that
  // fires meanwhile ends the fill, since its callback waits for this worker.
  TimeoutConfig config = {1000, TimeoutPolicy_ReturnStrict};
  QueryRequestLimits timeout = {};
  QueryRequestLimits_Init(&timeout, &config);
  QueryRequestLimits_BeginCycle(&timeout, QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT);
  QueryProcessingCtx qitr = {0};
  qitr.limits = &timeout;
  qitr.timeoutPolicy = TimeoutPolicy_ReturnStrict;
  qitr.oomPolicy = OomPolicy_Return;

  RLookup lk = RLookup_New();
  processor1Ctx *p = new processor1Ctx();
  p->type = RP_SCORER;  // Not an RP_INDEX root: ending the row source must not touch it.
  p->Next = p1_Next;
  p->Free = resultProcessor_GenericFree;
  p->kout = RLookup_GetKey_Write(&lk, "foo", RLOOKUP_F_NOFLAGS);
  QITR_PushRP(&qitr, p);
  ResultProcessor *sorter = RPSorter_NewByScore(NUM_RESULTS, NULL, false);
  QITR_PushRP(&qitr, sorter);

  QueryRequestLimits_RequestMemoryStop(&timeout);
  QueryRequestLimits_MarkTimedOut(&timeout);
  SearchResult r = SearchResult_New();
  EXPECT_EQ(sorter->Next(sorter, &r), RS_RESULT_STOPPED);
  EXPECT_EQ(p->counter, 1);

  SearchResult_Destroy(&r);
  QITR_FreeChain(&qitr);
  RLookup_Cleanup(&lk);
}

/*
 * Test SearchResult_mergeFlags function with no flags set
 */
TEST_F(ResultProcessorTest, testmergeFlags_NoFlags) {
  SearchResult a = SearchResult_New();
  SearchResult b = SearchResult_New();

  // Test merging no flags
  SearchResult_MergeFlags(&a, &b);
  EXPECT_EQ(SearchResult_GetFlags(&a), 0);
}

/*
 * Test SearchResult_mergeFlags function with Result_ExpiredDoc flag
 */
TEST_F(ResultProcessorTest, testmergeFlags_ExpiredDoc) {
  SearchResult a = SearchResult_New();
  SearchResult b = SearchResult_New();
  SearchResult_SetFlags(&b, Result_ExpiredDoc); // Source has expired flag

  // Test merging expired flag
  SearchResult_MergeFlags(&a, &b);
  EXPECT_TRUE(SearchResult_GetFlags(&a) & Result_ExpiredDoc);
}

/*
 * Test that SearchResult_MergeFlags does NOT propagate the ownership flag
 * `Result_OwnsIndexResult` from `other` into `res`. This flag is a per-result
 * memory-management property (it tracks whether *this* result's `_index_result`
 * was deep-copied and therefore must be freed by `SearchResult_Clear`).
 * Inheriting it from a sibling would cause `clear()` to free a borrowed
 * (or NULL) pointer.
 */
TEST_F(ResultProcessorTest, testmergeFlags_OwnsIndexResultNotPropagated) {
  SearchResult a = SearchResult_New();
  SearchResult b = SearchResult_New();
  // `b` "owns" its index result; `a` does not.
  SearchResult_SetFlags(&b, Result_OwnsIndexResult | Result_ExpiredDoc);

  SearchResult_MergeFlags(&a, &b);

  // Document-semantic flag should propagate.
  EXPECT_TRUE(SearchResult_GetFlags(&a) & Result_ExpiredDoc);
  // Ownership flag must NOT propagate — `a` did not perform a deep copy.
  EXPECT_FALSE(SearchResult_GetFlags(&a) & Result_OwnsIndexResult);
  // `b`'s flags must be left untouched by the merge.
  EXPECT_TRUE(SearchResult_GetFlags(&b) & Result_OwnsIndexResult);
}

namespace {
struct PagerSpyRP : public ResultProcessor {
  int stopRc;
  int yieldsBeforeStop;
  int seenCalls;
  uint32_t firstObservedResultLimit;
  uint32_t lastObservedResultLimit;
};

static int pagerSpyNext(ResultProcessor *rp, SearchResult *res) {
  PagerSpyRP *self = static_cast<PagerSpyRP *>(rp);
  self->seenCalls++;
  if (self->seenCalls == 1) {
    self->firstObservedResultLimit = rp->parent->resultLimit;
  }
  self->lastObservedResultLimit = rp->parent->resultLimit;
  if (self->seenCalls > self->yieldsBeforeStop) {
    return self->stopRc;
  }
  SearchResult_SetDocId(res, (t_docId)self->seenCalls);
  return RS_RESULT_OK;
}

static void pagerSpyFree(ResultProcessor *rp) {
  delete static_cast<PagerSpyRP *>(rp);
}
}  // namespace

TEST_F(ResultProcessorTest, testPagerSaturatesLargeOffsetAndRestoresResultLimitOnEarlyExit) {
  const uint32_t downstreamLimit = 1ULL << 31;
  for (int stopRc : {RS_RESULT_EOF, RS_RESULT_STOPPED}) {
    QueryProcessingCtx qctx = {0};
    qctx.resultLimit = downstreamLimit;

    PagerSpyRP *spy = new PagerSpyRP();
    memset(static_cast<ResultProcessor *>(spy), 0, sizeof(ResultProcessor));
    spy->Next = pagerSpyNext;
    spy->Free = pagerSpyFree;
    spy->stopRc = stopRc;
    spy->yieldsBeforeStop = 2;
    QITR_PushRP(&qctx, spy);

    // offset = 2^31 and limit = 2^31 would wrap uint32_t (offset + limit == 0) without saturation.
    ResultProcessor *pager = RPPager_New((size_t)1ULL << 31, (size_t)1ULL << 31);
    QITR_PushRP(&qctx, pager);

    SearchResult r = SearchResult_New();
    int rc = qctx.endProc->Next(qctx.endProc, &r);
    EXPECT_EQ(rc, stopRc);
    EXPECT_EQ(spy->seenCalls, 3);
    EXPECT_EQ(spy->firstObservedResultLimit, UINT32_MAX);
    EXPECT_EQ(spy->lastObservedResultLimit, UINT32_MAX - 1);
    EXPECT_EQ(qctx.resultLimit, downstreamLimit);

    SearchResult_Destroy(&r);
    QITR_FreeChain(&qctx);
  }
}
