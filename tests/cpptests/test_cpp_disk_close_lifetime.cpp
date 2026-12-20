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

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <iostream>
#include <thread>

extern "C" {
#include "search_disk.h"
#include "search_disk_api.h"
extern RedisSearchDiskAPI *disk;
extern RedisSearchDisk *disk_db;
extern bool isFlex;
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

TEST_F(DiskCloseLifetimeTest, ShutdownClosesIdleIndexWhileAReferenceKeepsBusyIndexAlive) {
  // Shutdown permanently disables disk GC. Run it in a separate process so the
  // rest of the unit suite can still run disk GC.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  auto shutdown = [&] {
    static int marked = 0;
    static int unregistered = 0;
    api.index.markToBeDeleted = [](RedisSearchDiskIndexSpec *) { ++marked; };
    api.basic.closeIndexOnMainThread = [](RedisModuleCtx *, RedisSearchDisk *,
                                         RedisSearchDiskIndexSpec *) {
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

TEST_F(DiskCloseLifetimeTest, FlexDropClosesIndexWithCleanPoolPaused) {
  const char *indexName = "disk_close_scheduling";
  api.basic.closeIndexOnMainThread = [](RedisModuleCtx *, RedisSearchDisk *,
                                        RedisSearchDiskIndexSpec *) {};
  api.index.markToBeDeleted = [](RedisSearchDiskIndexSpec *) {};
  ASSERT_NE(addIndex(indexName).rm, nullptr);
  isFlex = true;

  const bool savedFreeResourcesThread = RSGlobalConfig.freeResourcesThread;
  RSGlobalConfig.freeResourcesThread = true;
  CleanPool_ThreadPoolStart();
  CleanPool_Pause();

  RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(nullptr);
  {
    RMCK::ArgvList args(ctx, "FT.DROPINDEX", indexName);
    EXPECT_EQ(DropIndexCommand(ctx, args, args.size()), REDISMODULE_OK);
  }
  EXPECT_EQ(closeIndexCalls, 1);

  CleanPool_Resume();
  StrongRef ref = Indexes_LoadIndexSpecUnsafe(indexName);
  EXPECT_EQ(ref.rm, nullptr);
  if (ref.rm) Indexes_RemoveSpecFromGlobals(ref, false);
  CleanPool_Wait();
  RSGlobalConfig.freeResourcesThread = savedFreeResourcesThread;
  RedisModule_FreeThreadSafeContext(ctx);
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
