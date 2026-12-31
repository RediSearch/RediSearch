/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "gtest/gtest.h"

#include <cmath>
#include <string>

#include "doc_table.h"

namespace {

class DocTableMaxScoreTest : public ::testing::Test {
 protected:
  DocTable dt = NewDocTable(16, 16, false);

  void TearDown() override { DocTable_Free(&dt); }

  RSDocumentMetadata *put(const std::string &key, double score) {
    return DocTable_Put(&dt, key.data(), key.size(), score, Document_DefaultFlags, nullptr, 0,
                        DocumentType_Hash);
  }
};

TEST_F(DocTableMaxScoreTest, AnEmptyTableBoundsNoScore) {
  EXPECT_EQ(0, dt.maxDocScore);
}

TEST_F(DocTableMaxScoreTest, OnlyRisesAsDocumentsAreAdded) {
  struct Step {
    const char *key;
    double score;
    double max;
  };
  for (const Step &step : {Step{"a", 0.5, 0.5}, Step{"b", 3.0, 3.0}, Step{"c", 1.0, 3.0},
                           Step{"d", -2.0, 3.0}}) {
    DMD_Return(put(step.key, step.score));
    EXPECT_EQ(step.max, dt.maxDocScore) << step.key;
  }
}

TEST_F(DocTableMaxScoreTest, ANanScoreLeavesNoBound) {
  DMD_Return(put("a", 0.5));
  DMD_Return(put("b", NAN));
  EXPECT_EQ(INFINITY, dt.maxDocScore);
  DMD_Return(put("c", 2.0));
  EXPECT_EQ(INFINITY, dt.maxDocScore);
}

TEST_F(DocTableMaxScoreTest, IsNotLoweredWhenTheTopDocumentIsDeleted) {
  DMD_Return(put("a", 0.5));
  RSDocumentMetadata *top = put("b", 4.0);
  const t_docId topId = top->id;
  DMD_Return(top);
  DMD_Return(DocTable_DeleteById(&dt, topId));
  EXPECT_EQ(4.0, dt.maxDocScore);
}

TEST_F(DocTableMaxScoreTest, AddingDocumentsRaisesNoScoreInPlace) {
  DMD_Return(put("a", 0.5));
  DMD_Return(put("b", 4.0));
  EXPECT_EQ(0, dt.maxRaisedScore);
}

TEST_F(DocTableMaxScoreTest, AnInPlaceChangeRaisesOnlyWhatGoesUp) {
  struct Step {
    float old;
    float score;
    double raised;
  };
  // Lowered scores raise nothing: the blocks holding the document still cover the old one.
  for (const Step &step : {Step{1.0, 2.0, 2.0}, Step{5.0, 3.0, 2.0}, Step{0.5, 1.5, 2.0},
                           Step{2.0, 6.0, 6.0}}) {
    DocTable_IncludeScoreChange(&dt, step.old, step.score);
    EXPECT_EQ(step.raised, dt.maxRaisedScore) << step.old << " -> " << step.score;
  }
  EXPECT_EQ(6.0, dt.maxDocScore);
}

TEST_F(DocTableMaxScoreTest, AnInPlaceNanScoreLeavesNoBound) {
  DocTable_IncludeScoreChange(&dt, 1.0, NAN);
  EXPECT_EQ(INFINITY, dt.maxRaisedScore);
  EXPECT_EQ(INFINITY, dt.maxDocScore);
}

}  // namespace
