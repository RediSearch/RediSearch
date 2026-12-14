/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "gtest/gtest.h"
#include "common.h"
#include "disk_module.h"

extern "C" {
#include "config.h"
extern bool isFlex;
}

namespace {

int FakeHandler(RedisModuleCtx *, RedisModuleString **, int) { return REDISMODULE_OK; }

// The commands Flex does not support. Pinned here so a change to the set is a deliberate edit of
// both this list and DiskModule_GateCommand().
const char *const kUnsupported[] = {
    "FT.ADD",        "FT.DEL",         "FT.GET",         "FT.MGET",         "FT.SAFEADD",
    "FT.SUGADD",     "FT.SUGDEL",      "FT.SUGGET",      "FT.SUGLEN",       "FT.SYNADD",
    "FT.SYNDUMP",    "FT.SYNUPDATE",   "FT.DICTADD",     "FT.DICTDEL",      "FT.DICTDUMP",
    "FT.ALTER",      "FT._ALTERIFNX",  "FT.SPELLCHECK",  "_FT.DEL",         "_FT.MGET",
    "_FT.SAFEADD",   "_FT.SYNUPDATE",  "_FT.DICTADD",    "_FT.DICTDEL",     "_FT.ALTER",
    "_FT._ALTERIFNX", "_FT.SPELLCHECK", "FT.CURSOR|READ", "FT.CURSOR|DEL",  "FT.CURSOR|GC",
};

// Commands Flex supports: they must never be gated.
const char *const kSupported[] = {
    "FT.CREATE", "FT.SEARCH", "FT.AGGREGATE", "FT.HYBRID", "FT.INFO",   "FT.DROPINDEX",
    "FT.CURSOR", "FT.CONFIG", "FT.EXPLAIN",   "_FT.SEARCH", "_FT.CREATE", "FT._LIST",
    "_FT.CURSOR|READ",
};

class DiskModuleGateTest : public ::testing::Test {
 protected:
  bool savedFlex = isFlex;
  bool savedSimulate = RSGlobalConfig.simulateInFlex;

  void SetUp() override {
    isFlex = false;
    RSGlobalConfig.simulateInFlex = false;
  }
  void TearDown() override {
    isFlex = savedFlex;
    RSGlobalConfig.simulateInFlex = savedSimulate;
  }
};

TEST_F(DiskModuleGateTest, WithoutFlexEveryCommandKeepsItsHandler) {
  for (const char *name : kUnsupported) {
    EXPECT_EQ(DiskModule_GateCommand(name, FakeHandler), FakeHandler) << name;
  }
  for (const char *name : kSupported) {
    EXPECT_EQ(DiskModule_GateCommand(name, FakeHandler), FakeHandler) << name;
  }
}

TEST_F(DiskModuleGateTest, FlexReplacesTheHandlerOfUnsupportedCommands) {
  isFlex = true;
  RedisModuleCmdFunc replacement = nullptr;
  for (const char *name : kUnsupported) {
    RedisModuleCmdFunc gated = DiskModule_GateCommand(name, FakeHandler);
    EXPECT_NE(gated, FakeHandler) << name;
    // All unsupported commands share one reply handler.
    if (!replacement) replacement = gated;
    EXPECT_EQ(gated, replacement) << name;
  }
}

TEST_F(DiskModuleGateTest, FlexKeepsTheHandlerOfSupportedCommands) {
  isFlex = true;
  for (const char *name : kSupported) {
    EXPECT_EQ(DiskModule_GateCommand(name, FakeHandler), FakeHandler) << name;
  }
}

TEST_F(DiskModuleGateTest, SimulatedFlexGatesLikeRealFlex) {
  RSGlobalConfig.simulateInFlex = true;
  for (const char *name : kUnsupported) {
    EXPECT_NE(DiskModule_GateCommand(name, FakeHandler), FakeHandler) << name;
  }
  for (const char *name : kSupported) {
    EXPECT_EQ(DiskModule_GateCommand(name, FakeHandler), FakeHandler) << name;
  }
}

TEST_F(DiskModuleGateTest, NullHandlerOfAnUnsupportedCommandIsStillReplaced) {
  isFlex = true;
  EXPECT_NE(DiskModule_GateCommand("FT.ADD", nullptr), nullptr);
  EXPECT_EQ(DiskModule_GateCommand("FT.SEARCH", nullptr), nullptr);
}

}  // namespace
