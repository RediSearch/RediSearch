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
#include <vector>

#include "gtest/gtest.h"
#include "asm_state_machine.h"
#include "doc_table.h"
#include "extension.h"
#include "indexes.h"
#include "iterator_util.h"
#include "query_request.h"
#include "redismock/redismock.h"
#include "redismock/util.h"
#include "result_processor.h"
#include "rmalloc.h"
#include "search_ctx.h"
#include "search_result.h"
#include "search_result_ffi.h"
#include "spec.h"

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

  void pushRoot(size_t count, const RedisModuleSlotRangeArray *slots = nullptr,
                uint32_t keySpaceVersion = 0) {
    auto *mock = new MockIterator();
    for (t_docId id = 1; id <= count; id++) {
      mock->docIds.push_back(id);
    }
    QITR_PushRP(
        &qctx, RPQueryIterator_New(&mock->base, slots, keySpaceVersion, sctx, false, false, false));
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
