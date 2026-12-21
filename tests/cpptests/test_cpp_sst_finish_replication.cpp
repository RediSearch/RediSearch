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
#include "disk_spec.h"
#include "notifications.h"
#include "search_disk.h"
#include "search_disk_api.h"
extern RedisSearchDiskAPI *disk;
extern RedisSearchDisk *disk_db;
extern bool isFlex;
extern size_t in_event;
}

#include <cstdio>
#include <cstdlib>
#include <map>
#include <string>
#include <vector>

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

// Counts are per spec, keyed by the IndexSpec the disk layer receives as
// private data / returns as its handle.
std::map<void *, int> opens;
std::map<void *, int> activations;
std::map<void *, int> trimRestores;

class SSTFinishReplicationTestBase : public ::testing::Test {
 protected:
  Restore<decltype(disk)> diskApi{disk};
  Restore<decltype(disk_db)> diskDb{disk_db};
  Restore<decltype(isFlex)> flex{isFlex};
  Restore<decltype(RSGlobalConfig.gcConfigParams.enableGC)> gc{
      RSGlobalConfig.gcConfigParams.enableGC};
  RedisSearchDiskAPI api{};
  std::vector<StrongRef> refs;

  void SetUp() override {
    opens.clear();
    activations.clear();
    trimRestores.clear();
    RSGlobalConfig.gcConfigParams.enableGC = false;
    api.basic.openIndexSpecWithRdbState =
        [](RedisModuleCtx *, RedisSearchDisk *, const HiddenString *, const char *, size_t,
           uint64_t, DocumentType, RedisSearchDiskRdbState *, IndexFlags, const SearchDiskField *, size_t,
           const SearchDiskCompactionCallbacks *, void *privateData) {
          ++opens[privateData];
          return reinterpret_cast<RedisSearchDiskIndexSpec *>(privateData);
        };
    api.metrics.activateTarget = [](RedisSearchDiskIndexSpec *index) { ++activations[index]; };
    api.slotMigration.forEachPendingTrim = [](RedisSearchDiskIndexSpec *index,
                                              SearchDiskPendingSlotTrimCallback,
                                              void *) { ++trimRestores[index]; };
  }

  void TearDown() override {
    isFlex = false;
    for (StrongRef ref : refs) {
      IndexSpec *sp = static_cast<IndexSpec *>(StrongRef_Get(ref));
      sp->diskSpec = nullptr;
      sp->diskRegistered = false;
      // Pending states are borrowed fixture tokens, including in the death-test parent.
      sp->pendingDiskRdbState = nullptr;
      Indexes_RemoveSpecFromGlobals(ref, false);
    }
  }

  // Publishes a spec in the state an SST load leaves it in until LOADING_ENDED.
  IndexSpec *stageSpec(const std::string &name) {
    const char *args[] = {"SCHEMA", "t", "TEXT"};
    QueryError err = QueryError_Default();
    StrongRef ref = IndexSpec_ParseC(nullptr, name.c_str(), args, 3, &err);
    IndexSpec *sp = static_cast<IndexSpec *>(StrongRef_Get(ref));
    EXPECT_NE(sp, nullptr) << QueryError_GetUserError(&err);
    Spec_AddToDict(ref.rm);
    refs.push_back(ref);
    // Opaque to the mocked disk layer, which never dereferences it.
    sp->pendingDiskRdbState = reinterpret_cast<RedisSearchDiskRdbState *>(sp);
    return sp;
  }
};

class SSTFinishReplicationTest : public SSTFinishReplicationTestBase,
                                 public ::testing::WithParamInterface<size_t> {};

TEST_F(SSTFinishReplicationTestBase, FailedOpenAbortsCompletion) {
  stageSpec("sst_finish_open_failure");
  api.basic.openIndexSpecWithRdbState =
      [](RedisModuleCtx *, RedisSearchDisk *, const HiddenString *, const char *, size_t,
         uint64_t, DocumentType, RedisSearchDiskRdbState *, IndexFlags, const SearchDiskField *, size_t,
         const SearchDiskCompactionCallbacks *,
         void *) { return static_cast<RedisSearchDiskIndexSpec *>(nullptr); };
  Restore<decltype(RedisModule_GetContextFlags)> flags{RedisModule_GetContextFlags};
  RedisModule_GetContextFlags = [](RedisModuleCtx *) { return 0; };
  // The mock normally throws; reproduce Redis's terminating assertion for this test.
  Restore<decltype(RedisModule__Assert)> assertion{RedisModule__Assert};
  RedisModule__Assert = [](const char *condition, const char *file, int) {
    std::fprintf(stderr, "%s: %s\n", file, condition);
    std::abort();
  };
  disk = &api;
  disk_db = reinterpret_cast<RedisSearchDisk *>(&api);
  isFlex = true;

  EXPECT_DEATH(Indexes_FinishSSTReplication(RSDummyContext), "disk_spec\\.c: ok");
}

// The registry is often still resizing when the load ends; the walk must still
// open every staged spec exactly once.
TEST_P(SSTFinishReplicationTest, OpensEveryStagedSpecExactlyOnce) {
  std::vector<IndexSpec *> specs;
  for (size_t i = 0; i < GetParam(); ++i) {
    specs.push_back(stageSpec("sst_finish_" + std::to_string(i)));
  }
  disk = &api;
  disk_db = reinterpret_cast<RedisSearchDisk *>(&api);
  isFlex = true;

  Indexes_FinishSSTReplication(RSDummyContext);

  for (IndexSpec *sp : specs) {
    EXPECT_EQ(opens[sp], 1) << HiddenString_GetUnsafe(sp->specName, nullptr);
    EXPECT_EQ(activations[sp], 1) << HiddenString_GetUnsafe(sp->specName, nullptr);
    EXPECT_EQ(trimRestores[sp], 1) << HiddenString_GetUnsafe(sp->specName, nullptr);
    EXPECT_EQ(sp->diskSpec, reinterpret_cast<RedisSearchDiskIndexSpec *>(sp));
  }
}

TEST_P(SSTFinishReplicationTest, CreatesGcBeforeResumingCleanup) {
  RSGlobalConfig.gcConfigParams.enableGC = true;
  api.docTable.getDeletedIdsCount = [](RedisSearchDiskIndexSpec *) { return uint64_t{0}; };
  api.slotMigration.forEachPendingTrim = [](RedisSearchDiskIndexSpec *index,
                                            SearchDiskPendingSlotTrimCallback, void *) {
    auto *spec = reinterpret_cast<IndexSpec *>(index);
    EXPECT_NE(spec->gc, nullptr);
    ++trimRestores[index];
  };
  std::vector<IndexSpec *> specs;
  for (size_t i = 0; i < GetParam(); ++i) {
    specs.push_back(stageSpec("sst_cleanup_gc_" + std::to_string(i)));
  }
  disk = &api;
  disk_db = reinterpret_cast<RedisSearchDisk *>(&api);
  isFlex = true;

  Indexes_FinishSSTReplication(RSDummyContext);

  for (IndexSpec *spec : specs) {
    EXPECT_EQ(trimRestores[spec], 1);
  }
}

INSTANTIATE_TEST_SUITE_P(IndexCounts, SSTFinishReplicationTest,
                         ::testing::Values(1, 4, 5, 8, 9, 10, 16, 17, 33));

// Drives the loading event handler through the sequences Flex sends for an SST load.
class SSTLoadEventsTest : public SSTFinishReplicationTestBase {
 protected:
  Restore<decltype(RedisModule_GetContextFlags)> ctxFlags{RedisModule_GetContextFlags};
  static inline int flags = 0;
  size_t eventsBefore = in_event;

  void SetUp() override {
    SSTFinishReplicationTestBase::SetUp();
    api.basic.freeRdbState = [](RedisSearchDiskRdbState *) {};
    disk = &api;
    disk_db = reinterpret_cast<RedisSearchDisk *>(&api);
    isFlex = true;
    flags = REDISMODULE_CTX_FLAGS_SST_RDB;
    RedisModule_GetContextFlags = [](RedisModuleCtx *) { return flags; };
  }

  void fire(uint64_t subevent) {
    RDB_LoadingEvent(RSDummyContext, RedisModuleEvent{}, subevent, nullptr);
  }

  // Parsing with isFlex on validates a disk memory configuration the unit setup lacks.
  IndexSpec *stageSpec(const std::string &name) {
    isFlex = false;
    IndexSpec *sp = SSTFinishReplicationTestBase::stageSpec(name);
    isFlex = true;
    return sp;
  }
};

// The AOF tail replays between BASE_READY and LOADING_ENDED, so the indexes must
// be open by then, and LOADING_ENDED must not open them again.
TEST_F(SSTLoadEventsTest, BaseReadyOpensTheIndexesBeforeTheTailAndEndedKeepsThem) {
  fire(REDISMODULE_SUBEVENT_LOADING_AOF_START);
  IndexSpec *sp = stageSpec("sst_load_base_ready");

  fire(REDISMODULE_SUBEVENT_LOADING_SST_RDB_BASE_READY);
  EXPECT_EQ(opens[sp], 1);
  EXPECT_EQ(sp->diskSpec, reinterpret_cast<RedisSearchDiskIndexSpec *>(sp));

  flags = 0;
  fire(REDISMODULE_SUBEVENT_LOADING_ENDED);
  EXPECT_EQ(opens[sp], 1);
  EXPECT_EQ(in_event, eventsBefore);
}

// A hot restart restores no backup, so Flex sends no BASE_READY; core may also
// clear the SST flag before LOADING_ENDED.
TEST_F(SSTLoadEventsTest, HotRestartOpensTheIndexesAtLoadingEnded) {
  fire(REDISMODULE_SUBEVENT_LOADING_RDB_START);
  IndexSpec *sp = stageSpec("sst_load_hot_restart");

  flags = 0;
  fire(REDISMODULE_SUBEVENT_LOADING_ENDED);
  EXPECT_EQ(opens[sp], 1);
  EXPECT_EQ(in_event, eventsBefore);
}

TEST_F(SSTLoadEventsTest, FailedLoadDropsItsSpecsAndTheRetryOpensOnlyItsOwn) {
  fire(REDISMODULE_SUBEVENT_LOADING_REPL_START);
  stageSpec("sst_load_failed");
  fire(REDISMODULE_SUBEVENT_LOADING_FAILED);
  EXPECT_EQ(dictSize(specDict_g), 0);
  EXPECT_TRUE(opens.empty());
  // The abort released the staged spec.
  refs.clear();

  fire(REDISMODULE_SUBEVENT_LOADING_REPL_START);
  IndexSpec *sp = stageSpec("sst_load_retry");
  fire(REDISMODULE_SUBEVENT_LOADING_SST_RDB_BASE_READY);
  fire(REDISMODULE_SUBEVENT_LOADING_ENDED);
  EXPECT_EQ(opens.size(), 1);
  EXPECT_EQ(opens[sp], 1);
  EXPECT_EQ(in_event, eventsBefore);
}

}  // namespace
