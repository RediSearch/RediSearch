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

extern "C" {
#include "indexes.h"
#include "notifications.h"
#include "search_disk.h"
extern RedisSearchDiskAPI *disk;
extern RedisSearchDisk *disk_db;
extern bool isFlex;
}

namespace {

template <typename T>
struct Restore {
  T &target;
  T saved;
  explicit Restore(T &target) : target(target), saved(target) {
  }
  ~Restore() {
    target = saved;
  }
};

struct CaptureState {
  RedisModuleEventCallback sstEvent = nullptr;
  size_t windowsOpened = 0, windowsClosed = 0, flushes = 0;
  bool lastReopenGate = false;
  int moduleOptions = 0;
} state;

class SSTNativeCaptureTest : public ::testing::Test {
 protected:
  Restore<decltype(disk)> diskApi{disk};
  Restore<decltype(disk_db)> diskDb{disk_db};
  Restore<decltype(isFlex)> flex{isFlex};
  Restore<decltype(RSGlobalConfig.gcConfigParams.enableGC)> gc{
      RSGlobalConfig.gcConfigParams.enableGC};
  Restore<decltype(RedisModule_SubscribeToServerEvent)> subscribe{
      RedisModule_SubscribeToServerEvent};
  Restore<decltype(RedisModule_SetModuleOptions)> setOptions{RedisModule_SetModuleOptions};
  RedisSearchDiskAPI api{};
  StrongRef ref{};

  void SetUp() override {
    state = {};
    RSGlobalConfig.gcConfigParams.enableGC = false;
    api.index.openConsistencyWindow = [](RedisSearchDiskIndexSpec *) { ++state.windowsOpened; };
    api.index.closeConsistencyWindow = [](RedisSearchDiskIndexSpec *, bool reopenGate) {
      ++state.windowsClosed;
      state.lastReopenGate = reopenGate;
    };
    api.index.flush = [](RedisSearchDiskIndexSpec *) { ++state.flushes; };
    RedisModule_SetModuleOptions = [](RedisModuleCtx *, int options) {
      state.moduleOptions = options;
    };
    RedisModule_SubscribeToServerEvent = [](RedisModuleCtx *, RedisModuleEvent event,
                                            RedisModuleEventCallback callback) {
      if (event.id == RedisModuleEvent_SSTReplication.id) state.sstEvent = callback;
      return REDISMODULE_OK;
    };
  }

  void TearDown() override {
    if (ref.rm) {
      IndexSpec *sp = static_cast<IndexSpec *>(StrongRef_Get(ref));
      sp->diskSpec = nullptr;
      Indexes_RemoveSpecFromGlobals(ref, false);
    }
  }

  void enableDisk() {
    disk = &api;
    disk_db = reinterpret_cast<RedisSearchDisk *>(&api);
    isFlex = true;
  }

  // One disk index, so the window has something to open, flush and close. Parsed before
  // enableDisk, which would make the parse open it through the mocked disk API.
  void addDiskIndex() {
    const char *args[] = {"SCHEMA", "t", "TEXT"};
    QueryError err = QueryError_Default();
    ref = IndexSpec_ParseC(nullptr, "sst_native_capture", args, 3, &err);
    IndexSpec *sp = static_cast<IndexSpec *>(StrongRef_Get(ref));
    ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
    Spec_AddToDict(ref.rm);
    sp->diskSpec = reinterpret_cast<RedisSearchDiskIndexSpec *>(sp);
  }

  // Redis resets the status before every phase, so each one must be answered on its own.
  int fire(RedisModuleSSTCaptureInfo &info, uint64_t subevent) {
    info.status = REDISMODULE_SST_CAPTURE_UNKNOWN;
    state.sstEvent(RSDummyContext, RedisModuleEvent_SSTReplication, subevent, &info);
    return info.status;
  }

  RedisModuleSSTCaptureInfo captureInfo() {
    return {REDISMODULE_SST_CAPTURE_INFO_VERSION, sizeof(RedisModuleSSTCaptureInfo), 7,
            REDISMODULE_SST_CAPTURE_UNKNOWN};
  }
};

TEST_F(SSTNativeCaptureTest, DiskAdvertisesNativeCapture) {
  enableDisk();
  Initialize_RdbNotifications(RSDummyContext);
  EXPECT_TRUE(state.moduleOptions & REDISMODULE_OPTIONS_NATIVE_SST_CAPTURE);
}

TEST_F(SSTNativeCaptureTest, RamOnlyNeitherAdvertisesNorSubscribes) {
  isFlex = false;
  Initialize_RdbNotifications(RSDummyContext);
  Initialize_ServerEventNotifications(RSDummyContext);
  EXPECT_FALSE(state.moduleOptions & REDISMODULE_OPTIONS_NATIVE_SST_CAPTURE);
  EXPECT_EQ(state.sstEvent, nullptr);
}

TEST_F(SSTNativeCaptureTest, EveryPhaseIsAnsweredAndTheIndexesStaySealedUntilTheFork) {
  addDiskIndex();
  enableDisk();
  Initialize_ServerEventNotifications(RSDummyContext);
  ASSERT_NE(state.sstEvent, nullptr);
  auto info = captureInfo();

  EXPECT_EQ(fire(info, REDISMODULE_SUBEVENT_SST_REPL_PRE_CHECKPOINT), REDISMODULE_SST_CAPTURE_OK);
  EXPECT_EQ(fire(info, REDISMODULE_SUBEVENT_SST_REPL_POST_CHECKPOINT), REDISMODULE_SST_CAPTURE_OK);
  EXPECT_EQ(fire(info, REDISMODULE_SUBEVENT_SST_REPL_PRE_FORK), REDISMODULE_SST_CAPTURE_OK);
  EXPECT_EQ(state.windowsOpened, 1u);
  EXPECT_EQ(state.windowsClosed, 0u);
  // The capture's checkpoint follows PRE_FORK, so PRE_FORK must flush again.
  EXPECT_EQ(state.flushes, 2u);

  EXPECT_EQ(fire(info, REDISMODULE_SUBEVENT_SST_REPL_POST_FORK), REDISMODULE_SST_CAPTURE_OK);
  EXPECT_EQ(state.windowsClosed, 1u);
  EXPECT_TRUE(state.lastReopenGate);
}

TEST_F(SSTNativeCaptureTest, AbortIsAnsweredAndResumes) {
  addDiskIndex();
  enableDisk();
  Initialize_ServerEventNotifications(RSDummyContext);
  ASSERT_NE(state.sstEvent, nullptr);
  auto info = captureInfo();

  EXPECT_EQ(fire(info, REDISMODULE_SUBEVENT_SST_REPL_PRE_CHECKPOINT), REDISMODULE_SST_CAPTURE_OK);
  EXPECT_EQ(fire(info, REDISMODULE_SUBEVENT_SST_REPL_ABORT), REDISMODULE_SST_CAPTURE_OK);
  EXPECT_EQ(state.windowsClosed, 1u);
  EXPECT_TRUE(state.lastReopenGate);
}

}  // namespace
