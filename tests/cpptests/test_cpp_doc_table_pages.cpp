/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// The DocTable keeps a copy of each live document's scalars in its page store, which the RAM
// query root reads instead of the metadata. These tests check that every DocTable writer leaves
// the row equal to the metadata, and that a document leaves the store with the table.

#include "gtest/gtest.h"

#include "doc_table.h"
#include "doc_pages_ffi.h"

#include <string>

static t_expirationTimePoint at(time_t sec, long nsec) {
  t_expirationTimePoint t = {};
  t.tv_sec = sec;
  t.tv_nsec = nsec;
  return t;
}

class DocTablePagesTest : public ::testing::Test {
 protected:
  DocTable dt = NewDocTable(16, 1000, false);

  void TearDown() override {
    DocTable_Free(&dt);
  }

  RSDocumentMetadata *put(const std::string &key, double score = 1.0) {
    RSDocumentMetadata *dmd = DocTable_Put(&dt, key.data(), key.size(), score,
                                           Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
    DMD_Return(dmd);
    return dmd;
  }

  // The row of `id`, which must have one.
  DocScalars row(t_docId id) {
    DocScalars out = {};
    EXPECT_TRUE(DocPages_Get(dt.pages, id, &out)) << "no row for " << id;
    return out;
  }

  bool hasRow(t_docId id) {
    DocScalars out;
    return DocPages_Get(dt.pages, id, &out);
  }

  void expectRowMatches(const RSDocumentMetadata *dmd) {
    const DocScalars r = row(dmd->id);
    EXPECT_FLOAT_EQ(r.score, dmd->score);
    EXPECT_EQ(r.doc_len, dmd->docLen);
    EXPECT_EQ(r.max_term_freq, dmd->maxTermFreq);
    EXPECT_EQ(r.expiration, dmd->expirationTimeNs ? DocExpiration_InMetadata : DocExpiration_None);
  }
};

TEST_F(DocTablePagesTest, PutAddsTheRowOfTheNewDocument) {
  const RSDocumentMetadata *a = put("a", 0.5);
  const RSDocumentMetadata *b = put("b", 2.0);
  expectRowMatches(a);
  expectRowMatches(b);
  EXPECT_FLOAT_EQ(row(a->id).score, 0.5f);
  EXPECT_EQ(row(a->id).max_term_freq, 1u);
  EXPECT_EQ(row(a->id).doc_len, 0u);
  EXPECT_FALSE(hasRow(b->id + 1));
}

// The indexer writes docLen and maxTermFreq after DocTable_Put, and a metadata-only update writes
// the score in place; both then sync the row.
TEST_F(DocTablePagesTest, SyncScalarsCopiesInPlaceWrites) {
  RSDocumentMetadata *dmd = put("a");
  dmd->docLen = 17;
  dmd->maxTermFreq = 3;
  dmd->score = 0.25;
  DocTable_SyncScalars(&dt, dmd);
  expectRowMatches(dmd);
  EXPECT_EQ(row(dmd->id).doc_len, 17u);
}

TEST_F(DocTablePagesTest, DeleteRemovesTheRow) {
  const size_t empty = DocPages_MemoryUsage(dt.pages);
  const t_docId a = put("a")->id;
  const t_docId b = put("b")->id;
  EXPECT_GT(DocPages_MemoryUsage(dt.pages), empty);

  DMD_Return(DocTable_DeleteById(&dt, a));
  EXPECT_FALSE(hasRow(a));
  EXPECT_TRUE(hasRow(b));

  DMD_Return(DocTable_DeleteById(&dt, b));
  EXPECT_FALSE(hasRow(b));
  EXPECT_EQ(DocPages_MemoryUsage(dt.pages), empty);
  EXPECT_EQ(DocPages_Stats(dt.pages, 0).records, 0u);
}

// A replace deletes the old id and puts a new one: only the new id has a row.
TEST_F(DocTablePagesTest, ReplaceMovesTheRowToTheNewId) {
  const t_docId old = put("a", 0.5)->id;
  DMD_Return(DocTable_DeleteById(&dt, old));
  const RSDocumentMetadata *dmd = put("a", 0.75);
  EXPECT_FALSE(hasRow(old));
  expectRowMatches(dmd);
}

// EXPIRE and PERSIST set the deadline under the read lock, and the flag with it; clearing the
// expiration data clears every flag.
TEST_F(DocTablePagesTest, ExpirationFlagFollowsTheDeadline) {
  RSDocumentMetadata *a = put("a");
  RSDocumentMetadata *b = put("b");

  DocTable_SetDocExpiration(&dt, a, at(100, 0));
  EXPECT_EQ(row(a->id).expiration, DocExpiration_InMetadata);
  EXPECT_EQ(row(b->id).expiration, DocExpiration_None);

  DocTable_SetDocExpiration(&dt, a, at(0, 0));
  EXPECT_EQ(row(a->id).expiration, DocExpiration_None);

  DocTable_UpdateExpiration(&dt, b, at(0, 5), FieldExpirations_Empty());
  expectRowMatches(b);
  EXPECT_EQ(row(b->id).expiration, DocExpiration_InMetadata);

  // A score sync keeps the flag: the row is rebuilt from the metadata, deadline included.
  b->score = 3;
  DocTable_SyncScalars(&dt, b);
  EXPECT_EQ(row(b->id).expiration, DocExpiration_InMetadata);

  DocTable_SetDocExpiration(&dt, a, at(100, 0));
  DocTable_ClearExpirationData(&dt);
  EXPECT_EQ(row(a->id).expiration, DocExpiration_None);
  EXPECT_EQ(row(b->id).expiration, DocExpiration_None);
  expectRowMatches(a);
  expectRowMatches(b);
}
