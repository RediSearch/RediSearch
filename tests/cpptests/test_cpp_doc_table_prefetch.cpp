/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "gtest/gtest.h"

#include <string>
#include <vector>

#include "doc_table.h"

namespace {

class DocTablePrefetchTest : public ::testing::Test {
 protected:
  // A small maxSize, so docIds past it share buckets and form chains.
  static constexpr t_docId MAX_SIZE = 8;
  DocTable dt = NewDocTable(2, MAX_SIZE, false);

  void TearDown() override { DocTable_Free(&dt); }

  t_docId put(const std::string &key) {
    RSDocumentMetadata *dmd =
        DocTable_Put(&dt, key.data(), key.size(), 1.0, Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
    t_docId id = dmd->id;
    DMD_Return(dmd);
    return id;
  }

  void deleteDoc(t_docId id) { DMD_Return(DocTable_DeleteById(&dt, id)); }

  // Prefetches as the wildcard scan does; with ASan this catches any out-of-bounds read.
  void prefetchAllAndBeyond() {
    for (t_docId id = 0; id <= DocTable_GetMaxDocId(&dt) + 2 * MAX_SIZE; ++id) {
      const RSDocumentMetadata *head = DocTable_GetBucketHead(&dt, id);
      if (head) {
        __builtin_prefetch(head);
      }
    }
  }
};

}  // namespace

TEST_F(DocTablePrefetchTest, EmptyTable) {
  prefetchAllAndBeyond();
  EXPECT_EQ(DocTable_Borrow(&dt, 1), nullptr);
}

TEST_F(DocTablePrefetchTest, LeavesDocsAndRefCountsUnchanged) {
  std::vector<t_docId> ids;
  for (int i = 0; i < 3 * MAX_SIZE; ++i) {
    ids.push_back(put("doc" + std::to_string(i)));
  }
  // Holes in the id range: a bucket left empty and a chain with a removed link.
  deleteDoc(ids[2]);
  deleteDoc(ids[MAX_SIZE + 3]);
  deleteDoc(ids[3]);
  deleteDoc(ids[2 * MAX_SIZE + 3]);

  std::vector<uint16_t> refCounts;
  for (t_docId id : ids) {
    const RSDocumentMetadata *dmd = DocTable_Borrow(&dt, id);
    refCounts.push_back(dmd ? dmd->ref_count : 0);
    DMD_Return(dmd);
  }

  prefetchAllAndBeyond();

  for (size_t i = 0; i < ids.size(); ++i) {
    const RSDocumentMetadata *dmd = DocTable_Borrow(&dt, ids[i]);
    EXPECT_EQ(dmd ? dmd->ref_count : 0, refCounts[i]) << "docId " << ids[i];
    if (dmd) {
      EXPECT_EQ(dmd->id, ids[i]);
    }
    DMD_Return(dmd);
  }
}

TEST_F(DocTablePrefetchTest, IdBeyondCapacity) {
  const t_docId id = put("doc1");
  ASSERT_LT(DocTable_Capacity(&dt), MAX_SIZE - 1);
  EXPECT_EQ(DocTable_GetBucketHead(&dt, id)->id, id);
  // An unassigned id, even one whose bucket is past the allocated ones, has no head.
  EXPECT_EQ(DocTable_GetBucketHead(&dt, MAX_SIZE - 1), nullptr);
}
