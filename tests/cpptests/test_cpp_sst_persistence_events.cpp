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

struct WindowState {
  RedisModuleEventCallback backupEvent = nullptr, persistenceEvent = nullptr;
  size_t windowsOpened = 0, windowsClosed = 0, flushes = 0;
  bool lastReopenGate = false;
} state;

class SSTPersistenceEventTest : public ::testing::Test {
 protected:
  Restore<decltype(disk)> diskApi{disk};
  Restore<decltype(disk_db)> diskDb{disk_db};
  Restore<decltype(isFlex)> flex{isFlex};
  Restore<decltype(RSGlobalConfig.gcConfigParams.enableGC)> gc{
      RSGlobalConfig.gcConfigParams.enableGC};
  Restore<decltype(RedisModule_SubscribeToServerEvent)> subscribe{
      RedisModule_SubscribeToServerEvent};
  Restore<decltype(RedisModule_GetContextFlags)> flags{RedisModule_GetContextFlags};
  RedisSearchDiskAPI api{};
  StrongRef ref{};

  void SetUp() override {
    state = {};
    RSGlobalConfig.gcConfigParams.enableGC = false;
    // One disk index, so the window has something to open, flush and close. Parsed before
    // disk is enabled, which would make the parse open it through the mocked disk API.
    const char *args[] = {"SCHEMA", "t", "TEXT"};
    QueryError err = QueryError_Default();
    ref = IndexSpec_ParseC(nullptr, "sst_persistence_events", args, 3, &err);
    IndexSpec *sp = static_cast<IndexSpec *>(StrongRef_Get(ref));
    ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
    Spec_AddToDict(ref.rm);
    sp->diskSpec = reinterpret_cast<RedisSearchDiskIndexSpec *>(sp);

    api.index.openConsistencyWindow = [](RedisSearchDiskIndexSpec *) { ++state.windowsOpened; };
    api.index.closeConsistencyWindow = [](RedisSearchDiskIndexSpec *, bool reopenGate) {
      ++state.windowsClosed;
      state.lastReopenGate = reopenGate;
    };
    api.index.flush = [](RedisSearchDiskIndexSpec *) { ++state.flushes; };
    disk = &api;
    disk_db = reinterpret_cast<RedisSearchDisk *>(&api);
    isFlex = true;

    // Every save here runs with the SST flag on, as under SST persistence.
    RedisModule_GetContextFlags = [](RedisModuleCtx *) { return REDISMODULE_CTX_FLAGS_SST_RDB; };
    RedisModule_SubscribeToServerEvent = [](RedisModuleCtx *, RedisModuleEvent event,
                                            RedisModuleEventCallback callback) {
      if (event.id == RedisModuleEvent_SSTPersistence.id) state.backupEvent = callback;
      if (event.id == RedisModuleEvent_Persistence.id) state.persistenceEvent = callback;
      return REDISMODULE_OK;
    };
    Initialize_ServerEventNotifications(RSDummyContext);
    ASSERT_NE(state.backupEvent, nullptr);
    ASSERT_NE(state.persistenceEvent, nullptr);
  }

  void TearDown() override {
    // A successful hot restart leaves the GC paused for the exit that never comes here; a
    // failed save is the only event that unwinds it.
    if (state.persistenceEvent) persistence(REDISMODULE_SUBEVENT_PERSISTENCE_FAILED);
    if (ref.rm) {
      static_cast<IndexSpec *>(StrongRef_Get(ref))->diskSpec = nullptr;
      Indexes_RemoveSpecFromGlobals(ref, false);
    }
  }

  void backup(uint64_t subevent) {
    state.backupEvent(RSDummyContext, RedisModuleEvent_SSTPersistence, subevent, nullptr);
  }
  void persistence(uint64_t subevent, RedisModulePersistenceInfo *info = nullptr) {
    state.persistenceEvent(RSDummyContext, RedisModuleEvent_Persistence, subevent, info);
  }
  // SYNC_RDB_START for a foreground save; the server marks a hot restart in the event data.
  void startForegroundSave(bool hotRestart) {
    RedisModulePersistenceInfo info = {REDISMODULE_PERSISTENCEINFO_VERSION,
                                       hotRestart ? REDISMODULE_PERSISTENCE_FLAG_HOT_RESTART : 0};
    persistence(REDISMODULE_SUBEVENT_PERSISTENCE_SYNC_RDB_START, &info);
  }
};

TEST_F(SSTPersistenceEventTest, BackupSealsTheIndexesUntilTheSnapshotIsTaken) {
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_PRE_CHECKPOINT);
  EXPECT_EQ(state.windowsOpened, 1u);
  EXPECT_EQ(state.flushes, 1u);
  EXPECT_EQ(state.windowsClosed, 0u);

  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_SNAPSHOT_TAKEN);
  EXPECT_EQ(state.windowsClosed, 1u);
  EXPECT_TRUE(state.lastReopenGate);
}

TEST_F(SSTPersistenceEventTest, AbortedBackupResumes) {
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_PRE_CHECKPOINT);
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_ABORT);
  EXPECT_EQ(state.windowsClosed, 1u);
  EXPECT_TRUE(state.lastReopenGate);
}

TEST_F(SSTPersistenceEventTest, EndWithoutABackupIsIgnored) {
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_PRE_CHECKPOINT);
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_SNAPSHOT_TAKEN);
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_ABORT);
  EXPECT_EQ(state.windowsOpened, 1u);
  EXPECT_EQ(state.windowsClosed, 1u);
}

// A foreground SAVE writes its RDB body before SNAPSHOT_TAKEN, so the save's own end must
// leave the window to the backup.
TEST_F(SSTPersistenceEventTest, ForegroundSaveLeavesTheWindowToItsBackup) {
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_PRE_CHECKPOINT);
  startForegroundSave(false);
  persistence(REDISMODULE_SUBEVENT_PERSISTENCE_ENDED);
  EXPECT_EQ(state.windowsOpened, 1u);
  EXPECT_EQ(state.windowsClosed, 0u);

  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_SNAPSHOT_TAKEN);
  EXPECT_EQ(state.windowsClosed, 1u);
  EXPECT_TRUE(state.lastReopenGate);
}

// The DBs must stay frozen until exit, which the backup's SNAPSHOT_TAKEN would undo.
TEST_F(SSTPersistenceEventTest, HotRestartTakesOverItsBackupAndKeepsTheIndexesFrozen) {
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_PRE_CHECKPOINT);
  startForegroundSave(true);
  EXPECT_EQ(state.windowsOpened, 1u);
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_SNAPSHOT_TAKEN);
  EXPECT_EQ(state.windowsClosed, 0u);

  persistence(REDISMODULE_SUBEVENT_PERSISTENCE_ENDED);
  EXPECT_EQ(state.windowsClosed, 1u);
  EXPECT_FALSE(state.lastReopenGate);
}

TEST_F(SSTPersistenceEventTest, FailedHotRestartInsideABackupResumes) {
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_PRE_CHECKPOINT);
  startForegroundSave(true);
  backup(REDISMODULE_SUBEVENT_SST_PERSISTENCE_ABORT);
  EXPECT_EQ(state.windowsClosed, 0u);

  persistence(REDISMODULE_SUBEVENT_PERSISTENCE_FAILED);
  EXPECT_EQ(state.windowsClosed, 1u);
  EXPECT_TRUE(state.lastReopenGate);
}

}  // namespace
