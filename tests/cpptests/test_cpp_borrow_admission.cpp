/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

// The root hands RAM rows out with borrowed document metadata; a processor takes a reference only
// when it buffers the row. These tests pin that a candidate that is rejected, evicted before it
// was admitted or never stored costs no reference count, and that a stored one costs exactly one.

#include <string>
#include <tuple>
#include <vector>

#include "gtest/gtest.h"
#include "asm_state_machine.h"
#include "doc_table.h"
#include "extension.h"
#include "indexes.h"
#include "iterator_util.h"
#include "iterators_ffi.h"
#include "query_flags.h"
#include "query_request.h"
#include "redismock/redismock.h"
#include "redismock/util.h"
#include "result_processor.h"
#include "rmalloc.h"
#include "search_ctx.h"
#include "search_result.h"
#include "search_result_ffi.h"
#include "spec.h"

// The post-drain transition is internal to result_processor.c.
extern "C" int RPSorter_FinishTextDrain(ResultProcessor *sorter, TextBatchStatus status);

namespace {

double scoreByDocId(const ScoringFunctionArgs *, const RSIndexResult *res,
                    const RSDocumentMetadata *dmd, double) {
  EXPECT_NE(dmd, nullptr);
  return (double)res->docId;
}

RedisModuleSlotRangeArray *singleSlot(uint16_t slot) {
  auto *array = static_cast<RedisModuleSlotRangeArray *>(rm_malloc(SlotRangeArray_SizeOf(1)));
  array->num_ranges = 1;
  array->ranges[0].start = slot;
  array->ranges[0].end = slot;
  return array;
}

// Slots as reported by `CLUSTER KEYSLOT` on a real Redis.
constexpr uint16_t SLOT_A = 15495;  // "{a}..."
constexpr uint16_t SLOT_B = 3300;   // "{b}..."

class BorrowAdmissionTest : public ::testing::Test {
 protected:
  static constexpr size_t kDocs = 100;
  RedisModuleCtx *ctx = nullptr;
  RedisSearchCtx *sctx = nullptr;
  QueryRequestLimits limits = {};
  QueryProcessingCtx qctx = {};

  void SetUp() override {
    ctx = RedisModule_GetThreadSafeContext(NULL);
    RMCK::flushdb(ctx);
    static int indexCount = 0;
    const std::string name = "borrow_admission" + std::to_string(++indexCount);
    QueryError qerr = QueryError_Default();
    RMCK::ArgvList args(ctx, "FT.CREATE", name.c_str(), "ON", "HASH", "SCHEMA", "t", "TEXT");
    ASSERT_TRUE(Indexes_CreateNewSpec(ctx, args, args.size(), &qerr));
    sctx = NewSearchCtxC(ctx, name.c_str(), true);
    ASSERT_TRUE(sctx);
    TimeoutConfig timeoutConfig = {0, TimeoutPolicy_Return};
    QueryRequestLimits_Init(&limits, &timeoutConfig);
    sctx->limits = &limits;
  }

  void TearDown() override {
    // A test that stops reading before EOF leaves the read lock held.
    if (sctx) IndexSpec_Unlock(sctx->spec);
    QITR_FreeChain(&qctx);
    if (sctx) SearchCtx_Free(sctx);
    RMCK::flushdb(ctx);
    RedisModule_FreeThreadSafeContext(ctx);
  }

  void putDocs(size_t count, const char *prefix = "doc") {
    for (size_t i = 1; i <= count; i++) {
      const std::string key = prefix + std::to_string(i);
      RSDocumentMetadata *dmd = DocTable_Put(&sctx->spec->docs, key.c_str(), key.size(), 1.0,
                                             Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
      ASSERT_EQ(dmd->id, i);
      DMD_Return(dmd);
    }
  }

  uint16_t refCount(t_docId id) {
    const RSDocumentMetadata *dmd = DocTable_GetVisible(&sctx->spec->docs, id);
    EXPECT_NE(dmd, nullptr);
    return dmd->ref_count;
  }

  MockIterator *pushRoot(size_t count, const RedisModuleSlotRangeArray *slots = nullptr,
                         uint32_t keySpaceVersion = 0) {
    auto *mock = new MockIterator();
    for (t_docId id = 1; id <= count; id++) {
      mock->docIds.push_back(id);
    }
    QITR_PushRP(
        &qctx, RPQueryIterator_New(&mock->base, slots, keySpaceVersion, sctx, false, false, false));
    return mock;
  }

  void pushScorerAndSorter(size_t k) {
    ExtScoringFunctionCtx funcs = {.sf = scoreByDocId};
    ScoringFunctionArgs args = {};
    QITR_PushRP(&qctx, RPScorer_New(&funcs, &args, NULL));
    QITR_PushRP(&qctx, RPSorter_NewByScore(k, NULL, false));
  }
};

}  // namespace

// A sorter of K = 3 over 100 candidates: the rows it keeps own one reference each on top of the
// index's, the other 97 candidates were never admitted or were evicted, and nothing is left over
// once the rows are released.
TEST_F(BorrowAdmissionTest, OnlyBufferedRowsTakeAReference) {
  putDocs(kDocs);
  pushRoot(kDocs);
  pushScorerAndSorter(3);
  ResultProcessor *end = qctx.endProc;

  SearchResult res = SearchResult_New();
  ASSERT_EQ(end->Next(end, &res), RS_RESULT_OK);
  // Doc 100 was yielded; docs 99 and 98 stay in the heap. All three rows are owned.
  EXPECT_EQ(SearchResult_GetDocId(&res), 100u);
  EXPECT_TRUE(SearchResult_DocumentMetadataIsOwned(&res));
  size_t held = 0, untouched = 0;
  for (t_docId id = 1; id <= kDocs; id++) {
    const uint16_t refs = refCount(id);
    if (id >= 98) {
      EXPECT_EQ(refs, 2) << "doc " << id;
      held++;
    } else {
      EXPECT_EQ(refs, 1) << "doc " << id;
      untouched++;
    }
  }
  EXPECT_EQ(held, 3u);
  EXPECT_EQ(untouched, kDocs - 3);

  SearchResult_Clear(&res);
  EXPECT_EQ(refCount(100), 1);
  ASSERT_EQ(end->Next(end, &res), RS_RESULT_OK);
  SearchResult_Clear(&res);
  ASSERT_EQ(end->Next(end, &res), RS_RESULT_OK);
  SearchResult_Clear(&res);
  EXPECT_EQ(end->Next(end, &res), RS_RESULT_EOF);
  SearchResult_Destroy(&res);
  for (t_docId id = 1; id <= kDocs; id++) {
    EXPECT_EQ(refCount(id), 1) << "doc " << id;
  }
}

TEST_F(BorrowAdmissionTest, TextDecodeErrorNeverYieldsOrReplaysTheBufferedPrefix) {
  putDocs(2);
  MockIterator *mock = pushRoot(2);
  pushScorerAndSorter(1);
  QueryError err = QueryError_Default();
  qctx.err = &err;
  qctx.resultLimit = 7;
  qctx.timeoutPolicy = TimeoutPolicy_Return;
  ResultProcessor *sorter = qctx.endProc;
  ResultProcessor *scorer = sorter->upstream;
  const auto next = scorer->Next;
  static unsigned suspensions;
  suspensions = 0;
  mock->base.Suspend = [](QueryIterator *) {
    EXPECT_TRUE(IndexSpec_ThreadHoldsLock());
    ++suspensions;
  };

  // Admit one real row, then simulate the status of a failed second window under the same lock.
  scorer->Next = [](ResultProcessor *rp, SearchResult *res) {
    if (!rp->parent->totalResults) {
      return rp->upstream->Next(rp->upstream, res);
    }
    return RPSorter_FinishTextDrain(rp->parent->endProc, TextBatchStatus_IoError);
  };
  SearchResult res = SearchResult_New();
  EXPECT_EQ(sorter->Next(sorter, &res), RS_RESULT_ERROR);
  EXPECT_EQ(QueryError_GetCode(&err), QUERY_ERROR_CODE_GENERIC);
  EXPECT_STREQ(QueryError_GetUserError(&err), "SEARCH_GENERIC Failed to decode text postings");
  EXPECT_EQ(qctx.resultLimit, 7u);
  EXPECT_FALSE(IndexSpec_IsLocked(sctx->spec));
  EXPECT_EQ(SearchResult_GetDocId(&res), 0u);
  EXPECT_EQ(refCount(1), 2u);

  // A later drain attempt must neither yield the heap nor resume the ordinary scorer.
  scorer->Next = next;
  EXPECT_EQ(sorter->Next(sorter, &res), RS_RESULT_ERROR);
  EXPECT_EQ(SearchResult_GetDocId(&res), 0u);
  EXPECT_EQ(mock->readCount, 1u);
  EXPECT_EQ(suspensions, 1u);
  EXPECT_EQ(qctx.totalResults, 1u);
  EXPECT_FALSE(IndexSpec_IsLocked(sctx->spec));
  QITR_FreeChain(&qctx);
  qctx = {};
  QueryError_ClearError(&err);
  EXPECT_EQ(refCount(1), 1u);

  // A fresh search can acquire the same spec and rank both documents.
  pushRoot(2);
  pushScorerAndSorter(2);
  EXPECT_EQ(qctx.endProc->Next(qctx.endProc, &res), RS_RESULT_OK);
  EXPECT_EQ(SearchResult_GetDocId(&res), 2u);
  EXPECT_EQ(qctx.totalResults, 2u);
  SearchResult_Destroy(&res);
}

namespace {

// The unconfigured scalar sorter is the control for callers outside standalone FT.SEARCH.
enum class FillPath { Scalar, Text, Unconfigured };
enum class StopCause { Clock, Memory, Both };

class FullPageStopTest : public BorrowAdmissionTest,
                         public ::testing::WithParamInterface<std::tuple<FillPath, StopCause>> {};

}  // namespace

TEST_P(FullPageStopTest, RetainsWarningsWhenThePagerHidesTheStop) {
  putDocs(kDocs);
  MockIterator *mock = pushRoot(kDocs);
  pushScorerAndSorter(7);
  ResultProcessor *scorer = qctx.endProc->upstream;
  QITR_PushRP(&qctx, RPPager_New(3, 4));
  QueryError err = QueryError_Default();
  qctx.err = &err;
  qctx.limits = &limits;
  qctx.resultLimit = UINT32_MAX;
  qctx.timeoutPolicy = TimeoutPolicy_Return;
  qctx.oomPolicy = OomPolicy_Return;
  const auto [path, cause] = GetParam();
  if (path != FillPath::Unconfigured) {
    QITR_ConfigureStandaloneSearch(&qctx, QEXEC_F_IS_SEARCH | QEXEC_F_HAS_WITHCOUNT);
  }

  // Stop under the spec lock after one word of tied hits has filled the heap.
  scorer->Next = [](ResultProcessor *rp, SearchResult *res) {
    if (rp->parent->totalResults < 64) {
      return rp->upstream->Next(rp->upstream, res);
    }
    const auto [source, stop] = GetParam();
    if (stop != StopCause::Memory) {
      *QueryRequestLimits_GetClockDeadlineForUpdate(rp->parent->limits) = {0, 0};
    }
    if (stop != StopCause::Clock) {
      QueryRequestLimits_RequestMemoryStop(rp->parent->limits);
    }
    if (source == FillPath::Text) {
      return RPSorter_FinishTextDrain(rp->parent->endProc->upstream, TextBatchStatus_Stopped);
    }
    RP_EndRowSourceOnStop(rp->parent);
    return rp->upstream->Next(rp->upstream, res);
  };

  ResultProcessor *pager = qctx.endProc;
  SearchResult res = SearchResult_New();
  for (t_docId id = 4; id <= 7; ++id) {
    ASSERT_EQ(pager->Next(pager, &res), RS_RESULT_OK);
    EXPECT_EQ(SearchResult_GetDocId(&res), id);
    SearchResult_Clear(&res);
  }
  // The pager hides the sorter's STOPPED, so the reply relies on these two signals.
  EXPECT_EQ(pager->Next(pager, &res), RS_RESULT_EOF);
  const bool timedOut = path != FillPath::Unconfigured && cause != StopCause::Memory;
  EXPECT_EQ(QueryError_GetCode(&err), timedOut ? QUERY_ERROR_CODE_TIMED_OUT : QUERY_ERROR_CODE_OK);
  EXPECT_EQ(qctx.oomCut, cause != StopCause::Clock);
  EXPECT_EQ(mock->readCount, 64u);
  EXPECT_EQ(qctx.totalResults, 64u);
  EXPECT_FALSE(IndexSpec_IsLocked(sctx->spec));
  SearchResult_Destroy(&res);
  QueryError_ClearError(&err);
}

INSTANTIATE_TEST_SUITE_P(
    StopSignals, FullPageStopTest,
    ::testing::Combine(::testing::Values(FillPath::Scalar, FillPath::Text, FillPath::Unconfigured),
                       ::testing::Values(StopCause::Clock, StopCause::Memory, StopCause::Both)));

TEST_F(BorrowAdmissionTest, CursorReportsTimeoutOnceAfterBufferedRows) {
  putDocs(kDocs);
  MockIterator *mock = pushRoot(kDocs);
  pushScorerAndSorter(7);
  QueryError err = QueryError_Default();
  qctx.err = &err;
  qctx.limits = &limits;
  qctx.resultLimit = 2;
  qctx.timeoutPolicy = TimeoutPolicy_Return;
  qctx.oomPolicy = OomPolicy_Return;
  QITR_ConfigureStandaloneSearch(&qctx, QEXEC_F_IS_SEARCH | QEXEC_F_IS_CURSOR);

  ResultProcessor *sorter = qctx.endProc;
  sorter->upstream->Next = [](ResultProcessor *rp, SearchResult *res) {
    if (rp->parent->totalResults == 64) {
      *QueryRequestLimits_GetClockDeadlineForUpdate(rp->parent->limits) = {0, 0};
      RP_EndRowSourceOnStop(rp->parent);
    }
    return rp->upstream->Next(rp->upstream, res);
  };

  SearchResult res = SearchResult_New();
  for (t_docId id = 1; id <= 7; ++id) {
    ASSERT_EQ(sorter->Next(sorter, &res), RS_RESULT_OK);
    EXPECT_EQ(SearchResult_GetDocId(&res), id);
    SearchResult_Clear(&res);
    if (id == 2) {
      // The first chunk ends before the sorter can surface its stop.
      EXPECT_TRUE(QueryRequestLimits_IsTimedOutExact(&limits));
      EXPECT_TRUE(QueryError_IsOk(&err));
      QueryError_ClearError(&err);
      QueryRequestLimits_BeginCycle(&limits, QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE);
      qctx.resultLimit = 10;
    }
  }
  EXPECT_FALSE(QueryRequestLimits_IsTimedOutExact(&limits));
  EXPECT_EQ(sorter->Next(sorter, &res), RS_RESULT_STOPPED);
  EXPECT_EQ(sorter->Next(sorter, &res), RS_RESULT_EOF);
  EXPECT_TRUE(QueryError_IsOk(&err));
  EXPECT_EQ(mock->readCount, 64u);
  SearchResult_Destroy(&res);
  QueryError_ClearError(&err);
}

// The root alone yields unowned rows: reading them and clearing them leaves the count at one.
TEST_F(BorrowAdmissionTest, RootRowsAreUnowned) {
  putDocs(5);
  pushRoot(5);
  ResultProcessor *end = qctx.endProc;

  SearchResult res = SearchResult_New();
  for (t_docId id = 1; id <= 5; id++) {
    ASSERT_EQ(end->Next(end, &res), RS_RESULT_OK);
    EXPECT_TRUE(SearchResult_DocumentMetadataIsUnowned(&res));
    EXPECT_FALSE(SearchResult_DocumentMetadataIsOwned(&res));
    EXPECT_EQ(SearchResult_GetDocumentMetadata(&res)->id, id);
    EXPECT_EQ(refCount(id), 1);
    SearchResult_Clear(&res);
    EXPECT_EQ(refCount(id), 1);
  }
  EXPECT_EQ(end->Next(end, &res), RS_RESULT_EOF);
  SearchResult_Destroy(&res);
}

// Admission takes exactly one reference however often it runs, and clearing returns it.
TEST_F(BorrowAdmissionTest, AdmissionIsIdempotent) {
  putDocs(1);
  pushRoot(1);
  ResultProcessor *root = qctx.endProc;

  SearchResult res = SearchResult_New();
  ASSERT_EQ(root->Next(root, &res), RS_RESULT_OK);
  ASSERT_TRUE(SearchResult_DocumentMetadataIsUnowned(&res));
  SearchResult_AdmitDocumentMetadata(&res, NULL);
  EXPECT_TRUE(SearchResult_DocumentMetadataIsOwned(&res));
  EXPECT_EQ(refCount(1), 2);
  SearchResult_AdmitDocumentMetadata(&res, NULL);
  EXPECT_EQ(refCount(1), 2);
  SearchResult_Clear(&res);
  EXPECT_EQ(refCount(1), 1);
  SearchResult_Destroy(&res);
}

// A candidate the root drops for its slot never held a reference, so it must not give one back.
// The metadata of a document in range is handed out unowned, and one out of range is skipped.
TEST_F(BorrowAdmissionTest, SlotRejectedCandidateKeepsItsCount) {
  const uint32_t savedVersion = key_space_version;
  key_space_version = 7;
  putDocs(2, "{a}doc");
  // Version 3 differs from the global one, so the root filters by the query slots.
  pushRoot(2, singleSlot(SLOT_B), 3);
  ResultProcessor *root = qctx.endProc;

  SearchResult res = SearchResult_New();
  EXPECT_EQ(root->Next(root, &res), RS_RESULT_EOF);
  SearchResult_Destroy(&res);
  EXPECT_EQ(refCount(1), 1);
  EXPECT_EQ(refCount(2), 1);
  key_space_version = savedVersion;
}

TEST_F(BorrowAdmissionTest, SlotAcceptedCandidateIsUnowned) {
  const uint32_t savedVersion = key_space_version;
  key_space_version = 7;
  putDocs(2, "{a}doc");
  pushRoot(2, singleSlot(SLOT_A), 3);
  ResultProcessor *root = qctx.endProc;

  SearchResult res = SearchResult_New();
  ASSERT_EQ(root->Next(root, &res), RS_RESULT_OK);
  EXPECT_TRUE(SearchResult_DocumentMetadataIsUnowned(&res));
  EXPECT_EQ(refCount(1), 1);
  SearchResult_Destroy(&res);
  EXPECT_EQ(refCount(1), 1);
  key_space_version = savedVersion;
}
