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
#include <string>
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
    EXPECT_EQ(INDEX_DEFAULT_FLAGS | (flex ? Index_DiskScoreSkipping : 0), options.flags);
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

static IndexNameCheck checkName(const std::string& name) {
  return IndexName_Check(name.data(), name.size());
}

TEST(IndexNameCheckTest, BlankNames) {
  EXPECT_EQ(INDEX_NAME_BLANK, checkName(""));
  EXPECT_EQ(INDEX_NAME_BLANK, checkName(" "));
  EXPECT_EQ(INDEX_NAME_BLANK, checkName("   "));
}

TEST(IndexNameCheckTest, ControlBytesAnywhere) {
  for (int c = 0x01; c < 0x20; ++c) {
    const std::string byte(1, static_cast<char>(c));
    EXPECT_EQ(INDEX_NAME_HAS_CONTROL_CHAR, checkName(byte)) << c;
    EXPECT_EQ(INDEX_NAME_HAS_CONTROL_CHAR, checkName("a" + byte)) << c;
    EXPECT_EQ(INDEX_NAME_HAS_CONTROL_CHAR, checkName(byte + "a")) << c;
    EXPECT_EQ(INDEX_NAME_HAS_CONTROL_CHAR, checkName("a" + byte + "b")) << c;
  }
  EXPECT_EQ(INDEX_NAME_HAS_CONTROL_CHAR, checkName("x\x7f"));
  // Spaces around a control byte do not make the name blank: the control byte is reported.
  EXPECT_EQ(INDEX_NAME_HAS_CONTROL_CHAR, checkName(" \t "));
}

TEST(IndexNameCheckTest, NulIsReportedFirst) {
  EXPECT_EQ(INDEX_NAME_HAS_NUL, checkName(std::string("\0", 1)));
  EXPECT_EQ(INDEX_NAME_HAS_NUL, checkName(std::string("a\x01\0", 3)));
  EXPECT_EQ(INDEX_NAME_HAS_NUL, checkName(std::string(" \0 ", 3)));
}

TEST(IndexNameCheckTest, AcceptedNames) {
  for (const char* name : {"idx", " idx", "idx ", "my idx", "\xc3\xadndice",
                           "\xe7\xb4\xa2\xe5\xbc\x95", "\xff\xfe", "\x80", "~"}) {
    EXPECT_EQ(INDEX_NAME_OK, checkName(name)) << name;
  }
}
