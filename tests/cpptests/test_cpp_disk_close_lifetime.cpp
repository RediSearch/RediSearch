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
#include "module.h"
#include "notifications.h"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <iostream>
#include <thread>
#include <vector>

extern "C" {
#include "search_disk.h"
#include "search_disk_api.h"
extern RedisSearchDiskAPI *disk;
extern RedisSearchDisk *disk_db;
extern bool isFlex;
extern size_t in_event;
void ShutdownDiskClose(RedisModuleCtx *ctx, RedisModuleEvent event, uint64_t subevent, void *data);
int DropIndexCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
}

namespace {

// Closing an index must be ordered against closing the shared disk context, because the last
// reference of a dropped index can be released by a worker while shutdown closes the context.
class DiskCloseLifetimeTest : public ::testing::Test {
 protected:
  RedisSearchDiskAPI savedApi{};
  RedisSearchDiskAPI *savedDisk = nullptr;
  RedisSearchDisk *savedDiskDb = nullptr;
  bool savedIsFlex = false;
  RedisSearchDiskAPI api{};
  // Stands in for an index handle; the mock never dereferences it.
  int index = 0;

  static inline std::atomic<int> closeIndexCalls{0};
  static inline std::atomic<int> closeContextCalls{0};
  static inline std::atomic<bool> indexClosedBeforeContext{false};
  static inline std::atomic<int> asyncIOQueries{0};
  static inline std::promise<void> insideClose;
  static inline std::shared_future<void> releaseClose;

  void SetUp() override {
    savedDisk = disk;
    savedDiskDb = disk_db;
    savedIsFlex = isFlex;
    closeIndexCalls = 0;
    closeContextCalls = 0;
    indexClosedBeforeContext = false;
    asyncIOQueries = 0;

    api.basic.isAsyncIOSupported = [](RedisSearchDisk *) {
      ++asyncIOQueries;
      return true;
    };
    api.basic.closeIndexSpec = [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) {
      ++closeIndexCalls;
    };
    api.basic.close = [](RedisModuleCtx *, RedisSearchDisk *) {
      indexClosedBeforeContext = closeIndexCalls > 0;
      ++closeContextCalls;
    };
    api.metrics.stopMetrics = [](RedisSearchDisk *) {};
    disk = &api;
    disk_db = reinterpret_cast<RedisSearchDisk *>(&api);
    // Keeps SearchDisk_Close away from the slot-cleanup jobs, which are not started here.
    isFlex = false;
  }

  void TearDown() override {
    disk = savedDisk;
    disk_db = savedDiskDb;
    isFlex = savedIsFlex;
    SearchDisk_CacheAsyncIOSupport();
  }

  RedisSearchDiskIndexSpec *handle() {
    return reinterpret_cast<RedisSearchDiskIndexSpec *>(&index);
  }

  StrongRef addIndex(const char *name) {
    const char *args[] = {"SCHEMA", "t", "TEXT"};
    QueryError error = QueryError_Default();
    StrongRef ref = IndexSpec_ParseC(nullptr, name, args, 3, &error);
    if (auto *spec = static_cast<IndexSpec *>(StrongRef_Get(ref))) {
      spec->diskSpec = reinterpret_cast<RedisSearchDiskIndexSpec *>(spec);
      spec->diskRegistered = true;
      Spec_AddToDict(ref.rm);
    }
    return ref;
  }
};

TEST_F(DiskCloseLifetimeTest, ClosesTheIndexWhileTheContextIsOpen) {
  EXPECT_TRUE(SearchDisk_CloseIndex(handle()));
  EXPECT_EQ(closeIndexCalls, 1);
}

TEST_F(DiskCloseLifetimeTest, SkipsTheIndexCloseOnceTheContextIsClosed) {
  SearchDisk_Close(nullptr);
  EXPECT_EQ(closeContextCalls, 1);
  EXPECT_EQ(disk_db, nullptr);

  EXPECT_FALSE(SearchDisk_CloseIndex(handle()));
  EXPECT_EQ(closeIndexCalls, 0);
}

TEST_F(DiskCloseLifetimeTest, ContextCloseCanDrainPastALateIndexClose) {
  struct PendingCloses {
    RedisSearchDiskIndexSpec *index;
    std::promise<void> drained;
  } pending{handle(), {}};
  static PendingCloses *work;
  work = &pending;
  api.basic.close = [](RedisModuleCtx *, RedisSearchDisk *) {
    auto *pending = work;
    auto drained = pending->drained.get_future();
    // Make the pool process a late index release before the physical close the backend awaits.
    EXPECT_EQ(CleanPool_AddWork([](void *arg) {
      EXPECT_FALSE(SearchDisk_CloseIndex(static_cast<PendingCloses *>(arg)->index));
    }, pending), 0);
    EXPECT_EQ(CleanPool_AddWork([](void *arg) {
      static_cast<PendingCloses *>(arg)->drained.set_value();
    }, pending), 0);
    EXPECT_EQ(drained.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  };

  CleanPool_ThreadPoolStart();
  SearchDisk_Close(RSDummyContext);
  CleanPool_Wait();
}

TEST_F(DiskCloseLifetimeTest, SstImportFailureBeforeRdbStartKeepsWorkerEventsBalanced) {
  const size_t events = in_event;
  RDB_LoadingEvent(RSDummyContext, RedisModuleEvent_Loading, REDISMODULE_SUBEVENT_LOADING_SST_START,
                   nullptr);
  RDB_LoadingEvent(RSDummyContext, RedisModuleEvent_Loading, REDISMODULE_SUBEVENT_LOADING_FAILED,
                   nullptr);
  EXPECT_EQ(in_event, events);
}

TEST_F(DiskCloseLifetimeTest, ShutdownClosesIdleIndexWhileAReferenceKeepsBusyIndexAlive) {
  // Shutdown permanently disables disk GC. Run it in a separate process so the
  // rest of the unit suite can still run disk GC.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  auto shutdown = [&] {
    static int marked = 0;
    static int unregistered = 0;
    api.index.markToBeDeleted = [](RedisSearchDiskIndexSpec *) { ++marked; };
    api.basic.closeIndexOnMainThread = [](RedisModuleCtx *, RedisSearchDisk *,
                                         RedisSearchDiskIndexSpec *, bool) {
      EXPECT_EQ(marked, 2);
      ++unregistered;
    };
    ASSERT_NE(addIndex("shutdown_idle").rm, nullptr);
    StrongRef busy = addIndex("shutdown_busy");
    ASSERT_NE(busy.rm, nullptr);
    StrongRef worker = StrongRef_Clone(busy);
    WeakRef queued = StrongRef_Demote(busy);
    auto *busySpec = static_cast<IndexSpec *>(StrongRef_Get(worker));
    auto *busyHandle = busySpec->diskSpec;
    isFlex = true;

    ShutdownDiskClose(RSDummyContext, RedisModuleEvent_Shutdown, 0, nullptr);

    EXPECT_EQ(marked, 2);
    EXPECT_EQ(unregistered, 2);
    EXPECT_EQ(dictSize(specDict_g), 0u);
    EXPECT_EQ(closeIndexCalls, 1);
    EXPECT_EQ(closeContextCalls, 1);
    EXPECT_TRUE(indexClosedBeforeContext);
    EXPECT_EQ(busySpec->diskSpec, busyHandle);
    StrongRef promoted = WeakRef_Promote(queued);
    EXPECT_EQ(promoted.rm, nullptr);
    if (promoted.rm) StrongRef_Release(promoted);
    WeakRef_Release(queued);
    StrongRef_Release(worker);
    EXPECT_EQ(closeIndexCalls, 1);
  };
  EXPECT_EXIT(
      {
        shutdown();
        const auto *result = ::testing::UnitTest::GetInstance()->current_test_info()->result();
        for (int i = 0; i < result->total_part_count(); ++i) {
          const auto &part = result->GetTestPartResult(i);
          if (part.failed()) std::cerr << part << '\n';
        }
        // The child exits before the global test environment's teardown runs.
        RMCK_Shutdown();
        // A normal exit flushes the child process's coverage counters.
        std::exit(result->Failed() ? EXIT_FAILURE : EXIT_SUCCESS);
      },
      ::testing::ExitedWithCode(EXIT_SUCCESS), "");
}

class DiskCloseSchedulingTest : public DiskCloseLifetimeTest {
 protected:
  static constexpr const char *indexName = "disk_close_scheduling";
  static inline std::vector<bool> closeInlineArgs;
  static inline int contextFlags;
  decltype(RedisModule_GetContextFlags) savedGetContextFlags;
  decltype(RedisModule_BigModuleRegister) savedBigModuleRegister;
  bool savedFreeResourcesThread;
  RedisModuleCtx *ctx;

  void SetUp() override {
    DiskCloseLifetimeTest::SetUp();
    savedFreeResourcesThread = RSGlobalConfig.freeResourcesThread;
    savedGetContextFlags = RedisModule_GetContextFlags;
    savedBigModuleRegister = RedisModule_BigModuleRegister;
    ctx = RedisModule_GetThreadSafeContext(nullptr);
    RSGlobalConfig.freeResourcesThread = true;
    contextFlags = 0;
    RedisModule_GetContextFlags = [](RedisModuleCtx *) { return contextFlags; };
    closeInlineArgs.clear();
    api.basic.closeIndexOnMainThread = [](RedisModuleCtx *, RedisSearchDisk *,
                                          RedisSearchDiskIndexSpec *, bool closeInline) {
      closeInlineArgs.push_back(closeInline);
    };
    api.index.markToBeDeleted = [](RedisSearchDiskIndexSpec *) {};

    ASSERT_NE(addIndex(indexName).rm, nullptr);
    isFlex = true;
    CleanPool_ThreadPoolStart();
    CleanPool_Pause();
  }

  void TearDown() override {
    CleanPool_ThreadPoolStart();
    CleanPool_Resume();
    StrongRef ref = Indexes_LoadIndexSpecUnsafe(indexName);
    if (ref.rm) Indexes_RemoveSpecFromGlobals(ref, false);
    CleanPool_Wait();
    RedisModule_GetContextFlags = savedGetContextFlags;
    RedisModule_BigModuleRegister = savedBigModuleRegister;
    RSGlobalConfig.freeResourcesThread = savedFreeResourcesThread;
    RedisModule_FreeThreadSafeContext(ctx);
    DiskCloseLifetimeTest::TearDown();
  }

  void dropIndex() {
    RMCK::ArgvList args(ctx, "FT.DROPINDEX", indexName);
    EXPECT_EQ(DropIndexCommand(ctx, args, args.size()), REDISMODULE_OK);
    EXPECT_EQ(Indexes_LoadIndexSpecUnsafe(indexName).rm, nullptr);
  }
};

TEST_F(DiskCloseSchedulingTest, DropClosesIndexAfterCleanPoolResumes) {
  dropIndex();
  EXPECT_EQ(closeInlineArgs, std::vector<bool>{false});
  EXPECT_EQ(closeIndexCalls, 0);

  CleanPool_Resume();
  CleanPool_Wait();
  EXPECT_EQ(closeIndexCalls, 1);
}

TEST_F(DiskCloseSchedulingTest, GuardedSstImportAllowsDropToDeferClose) {
  api.canReplaceDbPath = [](const char *path) { return strcmp(path, "/busy") != 0; };
  RedisModule_BigModuleRegister = [](RedisModuleCtx *, RedisModuleBigCallbacks *callbacks) {
    EXPECT_EQ(callbacks->version, REDISMODULE_BIG_CALLBACKS_VERSION_V2);
    auto *v2 = reinterpret_cast<RedisModuleBigCallbacksV2 *>(callbacks);
    EXPECT_EQ(v2->canReplaceDbPath("/busy"), REDISMODULE_ERR);
    EXPECT_EQ(v2->canReplaceDbPath("/free"), REDISMODULE_OK);
    return REDISMODULE_OK;
  };
  ASSERT_TRUE(SearchDisk_RegisterBigModuleCallbacks(ctx));
  EXPECT_TRUE(SearchDisk_ConsumeSstImportPathBusy());
  EXPECT_FALSE(SearchDisk_ConsumeSstImportPathBusy());
  dropIndex();
  EXPECT_EQ(closeInlineArgs, std::vector<bool>{false});
  EXPECT_EQ(closeIndexCalls, 0);
  CleanPool_Resume();
  CleanPool_Wait();
  EXPECT_EQ(closeIndexCalls, 1);
}

TEST_F(DiskCloseSchedulingTest, DropClosesIndexInlineWithoutSstImportGuard) {
  api.canReplaceDbPath = [](const char *) { return true; };
  RedisModule_BigModuleRegister = [](RedisModuleCtx *, RedisModuleBigCallbacks *callbacks) {
    return callbacks->version == REDISMODULE_BIG_CALLBACKS_VERSION ? REDISMODULE_OK : REDISMODULE_ERR;
  };
  ASSERT_TRUE(SearchDisk_RegisterBigModuleCallbacks(ctx));
  dropIndex();
  EXPECT_EQ(closeInlineArgs, std::vector<bool>{true});
  EXPECT_EQ(closeIndexCalls, 1);
}

TEST_F(DiskCloseSchedulingTest, ReplicaFullSyncClosesIdleIndexInline) {
  contextFlags = REDISMODULE_CTX_FLAGS_REPLICA_IS_TRANSFERRING;
  Indexes_StartRDBLoadingEvent(ctx);
  EXPECT_EQ(closeInlineArgs, std::vector<bool>{true});
  EXPECT_EQ(closeIndexCalls, 1);
  Indexes_EndLoading();
}

TEST_F(DiskCloseSchedulingTest, ReplicaFullSyncFlushClosesIdleIndexInline) {
  contextFlags = REDISMODULE_CTX_FLAGS_REPLICA_IS_TRANSFERRING;
  RMCK_NotifyFlushAllStart(ctx);
  EXPECT_EQ(closeInlineArgs, std::vector<bool>{true});
  EXPECT_EQ(closeIndexCalls, 1);
  EXPECT_EQ(Indexes_LoadIndexSpecUnsafe(indexName).rm, nullptr);
}

TEST_F(DiskCloseSchedulingTest, DropClosesIndexInlineWhenFreeResourcesThreadIsDisabled) {
  RSGlobalConfig.freeResourcesThread = false;
  dropIndex();
  EXPECT_EQ(closeInlineArgs, std::vector<bool>{false});
  EXPECT_EQ(closeIndexCalls, 1);
}

TEST_F(DiskCloseSchedulingTest, DropClosesIndexInlineWhenCleanPoolIsMissing) {
  CleanPool_Resume();
  CleanPool_ThreadPoolDestroy();
  dropIndex();
  EXPECT_EQ(closeInlineArgs, std::vector<bool>{false});
  EXPECT_EQ(closeIndexCalls, 1);
}

// Workers building a query pipeline ask this while shutdown may be freeing the context, so the
// backend is asked once, when the context opens, and never through disk_db after that.
TEST_F(DiskCloseLifetimeTest, AsyncIOSupportIsReadFromTheBackendOnlyWhenCached) {
  EXPECT_FALSE(SearchDisk_IsAsyncIOSupported());
  EXPECT_EQ(asyncIOQueries, 0);

  SearchDisk_CacheAsyncIOSupport();
  EXPECT_EQ(asyncIOQueries, 1);
  EXPECT_TRUE(SearchDisk_IsAsyncIOSupported());
  EXPECT_TRUE(SearchDisk_IsAsyncIOSupported());
  EXPECT_EQ(asyncIOQueries, 1);
}

TEST_F(DiskCloseLifetimeTest, AsyncIOSupportIsClearedWhenTheContextIsClosed) {
  SearchDisk_CacheAsyncIOSupport();
  ASSERT_TRUE(SearchDisk_IsAsyncIOSupported());

  SearchDisk_Close(nullptr);
  EXPECT_FALSE(SearchDisk_IsAsyncIOSupported());
  EXPECT_EQ(asyncIOQueries, 1);
}

TEST_F(DiskCloseLifetimeTest, ClosingTheContextWaitsForAnIndexThatIsMidClose) {
  insideClose = std::promise<void>();
  std::promise<void> release;
  releaseClose = release.get_future().share();
  api.basic.closeIndexSpec = [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) {
    ++closeIndexCalls;
    insideClose.set_value();
    releaseClose.wait();
  };

  auto closeIndex = std::async(std::launch::async, [&] { return SearchDisk_CloseIndex(handle()); });
  insideClose.get_future().wait();

  std::atomic<bool> contextClosed{false};
  std::thread closeContext([&] {
    SearchDisk_Close(nullptr);
    contextClosed = true;
  });

  // The context must stay open for as long as the index close is running.
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  EXPECT_FALSE(contextClosed);
  EXPECT_EQ(closeContextCalls, 0);

  release.set_value();
  EXPECT_TRUE(closeIndex.get());
  closeContext.join();
  EXPECT_TRUE(contextClosed);
  EXPECT_EQ(closeContextCalls, 1);
  EXPECT_TRUE(indexClosedBeforeContext);
}

}  // namespace
