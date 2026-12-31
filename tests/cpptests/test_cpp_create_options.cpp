/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include "gtest/gtest.h"
#include "spec.h"
#include <cstring>
#include <vector>

class CreateOptionsTest : public ::testing::Test {
 protected:
  QueryError error = QueryError_Default();
  IndexSpecOptions options = {};
  ArgsCursor cursor = {};
  std::vector<const char*> args;

  int parse(std::initializer_list<const char*> input, bool flex = false) {
    args = input;
    ArgsCursor_InitCString(&cursor, args.data(), args.size());
    QueryError_ClearError(&error);
    return IndexSpec_ParseOptions(&cursor, flex, &options, &error);
  }

  void TearDown() override {
    QueryError_ClearError(&error);
  }
};

TEST_F(CreateOptionsTest, DefaultsAndSchemaBoundary) {
  for (bool flex : {false, true}) {
    ASSERT_EQ(REDISMODULE_OK, parse({"SCHEMA", "TEMPORARY", "TEXT"}, flex));
    EXPECT_EQ(INDEX_DEFAULT_FLAGS | (flex ? (Index_DiskScoreSkipping | Index_DiskDocTableRamSlim) : 0),
              options.flags);
    EXPECT_EQ(-1000, options.timeout);
    EXPECT_FALSE(AC_IsInitialized(&options.prefixes));
    EXPECT_FALSE(AC_IsInitialized(&options.stopwords));
    EXPECT_EQ(3, AC_NumRemaining(&cursor));
    EXPECT_STREQ("SCHEMA", AC_GetStringNC(&cursor, nullptr));
    ASSERT_EQ(REDISMODULE_OK, parse({}, flex));
    EXPECT_EQ(0, AC_NumRemaining(&cursor));
  }
}

TEST_F(CreateOptionsTest, BorrowedListsAndOptionLookingValues) {
  ASSERT_EQ(REDISMODULE_OK, parse({"PREFIX", "2", "TEMPORARY", "SCHEMA", "STOPWORDS", "2", "PREFIX",
                                   "TEMPORARY", "SCHEMA", "TEMPORARY", "TEXT"}));
  EXPECT_FALSE(options.flags & Index_Temporary);
  EXPECT_EQ(2, AC_NumRemaining(&options.prefixes));
  EXPECT_EQ(2, AC_NumRemaining(&options.stopwords));
  ArgsCursor prefixes = options.prefixes;
  EXPECT_STREQ("TEMPORARY", AC_GetStringNC(&prefixes, nullptr));
  EXPECT_STREQ("SCHEMA", AC_GetStringNC(&prefixes, nullptr));
  EXPECT_EQ(2, AC_NumRemaining(&options.prefixes));
  EXPECT_STREQ("PREFIX", AC_GetStringNC(&options.stopwords, nullptr));
  EXPECT_EQ(3, AC_NumRemaining(&cursor));
}

TEST_F(CreateOptionsTest, MalformedOptionsAndFailureCursor) {
  ASSERT_EQ(REDISMODULE_ERR, parse({"TEMPORARY", "bad", "SCHEMA"}));
  EXPECT_TRUE(QueryError_HasError(&error));
  EXPECT_EQ(2, AC_NumRemaining(&cursor));
  EXPECT_STREQ("bad", AC_GetStringNC(&cursor, nullptr));
}

TEST_F(CreateOptionsTest, DeferredUnknownAndUnsupportedOptions) {
  ASSERT_EQ(REDISMODULE_OK, parse({"TEMPORARY", "1", "SCHEMA"}, true));
  EXPECT_TRUE(options.unsupportedOption);
  EXPECT_EQ(3, AC_NumRemaining(&cursor));
  EXPECT_FALSE(QueryError_HasError(&error));
  for (bool flex : {false, true}) {
    ASSERT_EQ(REDISMODULE_OK, parse({"UNKNOWN", "SCHEMA"}, flex));
    EXPECT_FALSE(options.unsupportedOption);
    EXPECT_EQ(2, AC_NumRemaining(&cursor));
    EXPECT_FALSE(QueryError_HasError(&error));
  }
}

TEST_F(CreateOptionsTest, DocTableModeReplacesOnlyPlacementBits) {
  IndexFlags flags = Index_StoreFreqs;
  IndexFlags_SetDocTableMode(&flags, DocTableMode_RamFull);
  EXPECT_EQ(IndexFlags_DocTableMode(flags), DocTableMode_RamFull);
  IndexFlags_SetDocTableMode(&flags, DocTableMode_RamSlim);
  EXPECT_EQ(IndexFlags_DocTableMode(flags), DocTableMode_RamSlim);
  IndexFlags_SetDocTableMode(&flags, DocTableMode_Disk);
  EXPECT_EQ(flags, Index_StoreFreqs);
}

TEST_F(CreateOptionsTest, FlexDocTablePlacement) {
  ASSERT_EQ(REDISMODULE_OK,
            parse({"ON", "HASH", "doctable-mode", "ram_slim", "SKIPINITIALSCAN", "SCHEMA"}, true));
  EXPECT_TRUE(options.flags & Index_DiskDocTableRamSlim);
  EXPECT_TRUE(options.flags & Index_SkipInitialScan);
  EXPECT_STREQ("SCHEMA", AC_GetStringNC(&cursor, nullptr));

  ASSERT_EQ(REDISMODULE_OK,
            parse({"SCORE_SKIPPING", "YES", "DOCTABLE-MODE", "RAM_SLIM", "SCHEMA"}, true));
  EXPECT_TRUE(options.flags & Index_DiskScoreSkipping);
  EXPECT_TRUE(options.flags & Index_DiskDocTableRamSlim);

  ASSERT_EQ(REDISMODULE_OK, parse({"DOCTABLE-MODE", "ram_full", "SCHEMA"}, true));
  EXPECT_TRUE(options.flags & Index_DiskDocTableRamFull);
  EXPECT_FALSE(options.flags & Index_DiskDocTableRamSlim);
  EXPECT_STREQ("SCHEMA", AC_GetStringNC(&cursor, nullptr));

  ASSERT_EQ(REDISMODULE_OK,
            parse({"DOCTABLE-MODE", "DISK", "SCORE_SKIPPING", "NO", "SCHEMA"}, true));
  EXPECT_EQ(INDEX_DEFAULT_FLAGS, options.flags);
  EXPECT_EQ(REDISMODULE_OK, parse({"DOCTABLE-MODE", "DISK"}));
  EXPECT_STREQ("DOCTABLE-MODE", AC_GetStringNC(&cursor, nullptr));
  EXPECT_EQ(REDISMODULE_ERR, parse({"DOCTABLE-MODE"}, true));
  EXPECT_STREQ("SEARCH_PARSE_ARGS DOCTABLE-MODE requires DISK, RAM_SLIM or RAM_FULL",
               QueryError_GetUserError(&error));
  EXPECT_EQ(REDISMODULE_ERR, parse({"DOCTABLE-MODE", "RAM"}, true));
  EXPECT_STREQ("SEARCH_PARSE_ARGS DOCTABLE-MODE requires DISK, RAM_SLIM or RAM_FULL",
               QueryError_GetUserError(&error));
  EXPECT_EQ(REDISMODULE_ERR, parse({"DOCTABLE-MODE", "RAM_SLIM", "DOCTABLE-MODE", "RAM_FULL"}, true));
  EXPECT_STREQ("SEARCH_QUERY_BAD DOCTABLE-MODE may only be specified once", QueryError_GetUserError(&error));
  EXPECT_EQ(REDISMODULE_ERR, parse({"DOCTABLE-MODE", "DISK", "PREFIX", "1", "DOCTABLE-MODE",
                                   "doctable-mode", "RAM_SLIM"}, true));
  EXPECT_STREQ("SEARCH_QUERY_BAD DOCTABLE-MODE may only be specified once", QueryError_GetUserError(&error));
}

// The TTL is kept in ms as a long long, so larger values used to wrap and drop the index at once.
TEST_F(CreateOptionsTest, TemporaryMustFitInMilliseconds) {
  ASSERT_EQ(REDISMODULE_OK, parse({"TEMPORARY", "9223372036854775", "SCHEMA"}));
  EXPECT_EQ(9223372036854775000LL, options.timeout);
  ASSERT_EQ(REDISMODULE_OK, parse({"TEMPORARY", "-9223372036854775", "SCHEMA"}));
  EXPECT_EQ(-9223372036854775000LL, options.timeout);
  for (const char* tooFar : {"9223372036854776", "9223372036854775806", "-9223372036854776"}) {
    ASSERT_EQ(REDISMODULE_ERR, parse({"TEMPORARY", tooFar, "SCHEMA"})) << tooFar;
    EXPECT_NE(nullptr, strstr(QueryError_GetUserError(&error), "TEMPORARY value out of range"))
        << QueryError_GetUserError(&error);
  }
}

TEST_F(CreateOptionsTest, ScoreSkippingIsAFlexOptionTakingYesOrNo) {
  ASSERT_EQ(REDISMODULE_OK, parse({"SCORE_SKIPPING", "YES", "SCHEMA"}, true));
  EXPECT_TRUE(options.flags & Index_DiskScoreSkipping);
  ASSERT_EQ(REDISMODULE_OK, parse({"SCORE_SKIPPING", "yes", "SCHEMA"}, true));
  EXPECT_TRUE(options.flags & Index_DiskScoreSkipping);
  ASSERT_EQ(REDISMODULE_OK, parse({"SCORE_SKIPPING", "NO", "SCHEMA"}, true));
  EXPECT_FALSE(options.flags & Index_DiskScoreSkipping);
  ASSERT_EQ(REDISMODULE_OK, parse({"SCHEMA"}, true));
  EXPECT_TRUE(options.flags & Index_DiskScoreSkipping);
  for (auto input : {std::initializer_list<const char *>{"SCORE_SKIPPING", "MAYBE", "SCHEMA"},
                     std::initializer_list<const char *>{"SCORE_SKIPPING"}}) {
    ASSERT_EQ(REDISMODULE_ERR, parse(input, true));
    EXPECT_TRUE(QueryError_HasError(&error));
  }
  // A RAM index does not know it: parsing stops on it, and the caller reports it unknown.
  ASSERT_EQ(REDISMODULE_OK, parse({"SCORE_SKIPPING", "YES", "SCHEMA"}));
  EXPECT_FALSE(options.flags & Index_DiskScoreSkipping);
  EXPECT_FALSE(options.unsupportedOption);
  EXPECT_STREQ("SCORE_SKIPPING", AC_GetStringNC(&cursor, nullptr));
}
