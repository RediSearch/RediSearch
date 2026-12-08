/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include <algorithm>
#include "gtest/gtest.h"
#include "common.h"
#include "gc/disk_gc.h"

extern "C" {
#include "indexes.h"
#include "search_disk.h"
extern RedisSearchDiskAPI* disk;
extern RedisSearchDisk* disk_db;
extern bool isFlex;
}

namespace {
class DiskGCSchedulingTest : public ::testing::Test {
 protected:
  static inline DiskGCSchedulingTest* active;
  RedisSearchDiskAPI api{};
  RedisSearchDiskAPI* savedDisk = disk;
  RedisSearchDisk* savedDb = disk_db;
  bool savedFlex = isFlex;
  GCConfig savedConfig = RSGlobalConfig.gcConfigParams;
  StrongRef ref{};
  IndexSpec* spec = nullptr;
  GCCallbacks callbacks{};
  DiskGC* gc = nullptr;
  size_t runs = 0, probes = 0;
  size_t cycleDurationMs = 0;
  bool pressure = false, paused = false, updateDuringRun = false;
  bool pauseDuringProbe = false;
  DiskGCRunResult outcome = DISK_GC_RUN_OK;

  GCSettings& settings() { return RSGlobalConfig.gcConfigParams.gcSettings; }

  void SetUp() override {
    active = this;
    isFlex = false;
    RSGlobalConfig.gcConfigParams.enableGC = false;
    const char* args[] = {"SCHEMA", "t", "TEXT"};
    QueryError error = QueryError_Default();
    ref = IndexSpec_ParseC(nullptr, "disk_gc_scheduling", args, 3, &error);
    spec = static_cast<IndexSpec*>(StrongRef_Get(ref));
    ASSERT_NE(spec, nullptr) << QueryError_GetUserError(&error);
    Spec_AddToDict(ref.rm);
    spec->diskSpec = reinterpret_cast<RedisSearchDiskIndexSpec*>(spec);
    disk = &api;
    disk_db = reinterpret_cast<RedisSearchDisk*>(&api);
    isFlex = true;
    api.docTable.getDeletedIdsCount = [](RedisSearchDiskIndexSpec*) { return uint64_t{0}; };
    api.index.isBackgroundWorkPaused = [](RedisSearchDiskIndexSpec*) { return active->paused; };
    api.index.gcL0Pressure = [](RedisSearchDiskIndexSpec*) {
      ++active->probes;
      if (active->pauseDuringProbe) active->paused = true;
      return active->pressure;
    };
    api.index.runGC = [](RedisSearchDiskIndexSpec*, DiskGCRunStats* stats) {
      ++active->runs;
      stats->cycle_time_ms = active->cycleDurationMs;
      if (active->updateDuringRun) active->callbacks.onUpdate(active->gc);
      return active->outcome;
    };
    settings().threadGcRunIntervalSec = 300;
    settings().threadGcCleanThreshold = 3;
    settings().gcCleanRatioPpm = 1000;
    gc = DiskGC_Create(ref, &callbacks);
  }

  void TearDown() override {
    if (gc) callbacks.onTerm(gc);
    if (spec) {
      spec->diskSpec = nullptr;
      spec->diskRegistered = false;
    }
    disk = savedDisk;
    disk_db = savedDb;
    isFlex = savedFlex;
    if (ref.rm) Indexes_RemoveSpecFromGlobals(ref, false);
    RSGlobalConfig.gcConfigParams = savedConfig;
  }

  void check(GCForcedRun* forced = nullptr) {
    callbacks.prepareRun(gc);
    ASSERT_TRUE(callbacks.periodicCallback(gc, forced));
  }

  void advanceSinceRun(uint64_t ms) {
    ASSERT_GE(gc->lastRunEndMs.load(), ms);
    gc->lastRunEndMs.fetch_sub(ms);
  }
};

TEST_F(DiskGCSchedulingTest, CancelledL0PassWaitsForPressureToReturn) {
  pressure = true;
  outcome = DISK_GC_RUN_RETRY_REQUIRED;
  check();
  EXPECT_EQ(runs, 1u);
  EXPECT_EQ(gc->logicallyDeleted.load(), 0u);
  pressure = false;
  outcome = DISK_GC_RUN_OK;
  check();
  EXPECT_EQ(runs, 1u);
  pressure = true;
  check();
  EXPECT_EQ(runs, 2u);
}

TEST_F(DiskGCSchedulingTest, PreviousCycleDurationDoesNotDelayPressure) {
  cycleDurationMs = 3600000;
  pressure = true;
  check();
  EXPECT_EQ(runs, 1u);
  const size_t initialProbes = probes;
  check();
  EXPECT_EQ(runs, 2u);
  EXPECT_EQ(probes, initialProbes + 1);
  GCForcedRun forced{};
  paused = true;
  check(&forced);
  EXPECT_EQ(runs, 2u);
  paused = false;
  check(&forced);
  EXPECT_EQ(runs, 3u);
}

TEST_F(DiskGCSchedulingTest, PauseDuringPressureProbePreventsCompaction) {
  pressure = true;
  pauseDuringProbe = true;
  check();
  EXPECT_EQ(probes, 1u);
  EXPECT_EQ(runs, 0u);
  paused = false;
  pauseDuringProbe = false;
  check();
  EXPECT_EQ(runs, 1u);
}

TEST_F(DiskGCSchedulingTest, CancelledForcedRunDoesNotAdmitAnotherPass) {
  outcome = DISK_GC_RUN_RETRY_REQUIRED;
  GCForcedRun forced{};
  check(&forced);
  ASSERT_EQ(forced.outcome, GC_DISK_FORCED_RUN_RETRY_REQUIRED);
  ASSERT_EQ(runs, 1u);
  outcome = DISK_GC_RUN_OK;
  check();
  EXPECT_EQ(runs, 1u);
  EXPECT_EQ(probes, 1u);
}

TEST_F(DiskGCSchedulingTest, SettingsAreCapturedWhenThePassIsQueued) {
  settings().threadGcCleanThreshold = 1;
  callbacks.onDelete(gc);
  ASSERT_TRUE(callbacks.periodicCallback(gc, nullptr));
  EXPECT_EQ(runs, 0u);
  check();
  EXPECT_EQ(runs, 1u);
}

TEST_F(DiskGCSchedulingTest, TimerSpreadsChecksAndCapsTheDelayAtTheInterval) {
  long long minDelay = LLONG_MAX, maxDelay = 0;
  for (size_t i = 0; i < 100; ++i) {
    const long long delay = callbacks.getIntervalMs(gc);
    minDelay = std::min(minDelay, delay);
    maxDelay = std::max(maxDelay, delay);
  }
  EXPECT_GE(minDelay, 10000);
  EXPECT_LT(maxDelay, 20000);
  EXPECT_GT(maxDelay, minDelay);

  settings().threadGcRunIntervalSec = 4;
  advanceSinceRun(1000);
  EXPECT_GT(callbacks.getIntervalMs(gc), 0);
  EXPECT_LE(callbacks.getIntervalMs(gc), 3000);
  advanceSinceRun(3000);
  EXPECT_EQ(callbacks.getIntervalMs(gc), 1);
  // Disarming that timer does not consume the overdue check.
  EXPECT_EQ(callbacks.getIntervalMs(gc), 1);
  auto savedAvoidReplicaTraffic = RedisModule_AvoidReplicaTraffic;
  RedisModule_AvoidReplicaTraffic = [] { return 1; };
  EXPECT_GE(callbacks.getIntervalMs(gc), 10000);
  RedisModule_AvoidReplicaTraffic = savedAvoidReplicaTraffic;
  EXPECT_EQ(callbacks.getIntervalMs(gc), 1);
  callbacks.prepareRun(gc);
  EXPECT_GE(callbacks.getIntervalMs(gc), 10000);
}

TEST_F(DiskGCSchedulingTest, IntervalIsCapturedWhenThePassIsQueued) {
  settings().threadGcRunIntervalSec = 1;
  advanceSinceRun(1000);
  ASSERT_TRUE(callbacks.periodicCallback(gc, nullptr));
  EXPECT_EQ(runs, 0u);
  check();
  EXPECT_EQ(runs, 1u);
}

TEST_F(DiskGCSchedulingTest, IntervalDeadlinesSpreadCollectorsStartedTogether) {
  settings().threadGcRunIntervalSec = 4;
  GCCallbacks otherCallbacks{};
  DiskGC* other = DiskGC_Create(ref, &otherCallbacks);
  gc->intervalJitterSeed = 0;
  other->intervalJitterSeed = 400;
  advanceSinceRun(1000);
  other->lastRunEndMs.store(gc->lastRunEndMs.load());

  const long long later = callbacks.getIntervalMs(gc);
  const long long earlier = otherCallbacks.getIntervalMs(other);
  otherCallbacks.onTerm(other);

  EXPECT_GT(earlier, 1);
  EXPECT_LT(earlier, later);
  EXPECT_LE(later, 3000);
}

TEST_F(DiskGCSchedulingTest, ChangeAndIntervalTriggersWorkWithoutL0Pressure) {
  check();
  EXPECT_EQ(runs, 0u);
  callbacks.onDelete(gc);
  callbacks.onDelete(gc);
  check();
  EXPECT_EQ(runs, 0u);
  callbacks.onDelete(gc);
  check();
  EXPECT_EQ(runs, 1u);
  settings().threadGcCleanThreshold = 100;
  settings().threadGcRunIntervalSec = 1;
  callbacks.onDelete(gc);
  advanceSinceRun(1000);
  check();
  EXPECT_EQ(runs, 2u);
  EXPECT_EQ(probes, 2u);
}

TEST_F(DiskGCSchedulingTest, IntervalAdmitsAnIdleIndexAndRestartsAfterThePass) {
  settings().threadGcRunIntervalSec = 1;
  cycleDurationMs = 60000;
  check();
  EXPECT_EQ(runs, 0u);
  advanceSinceRun(1000);
  paused = true;
  check();
  EXPECT_EQ(runs, 0u);
  paused = false;
  check();
  EXPECT_EQ(runs, 1u);
  check();
  EXPECT_EQ(runs, 1u);
  advanceSinceRun(1000);
  check();
  EXPECT_EQ(runs, 2u);
}

TEST_F(DiskGCSchedulingTest, EarlyChangePressureRequiresTheCountAndRatio) {
  spec->stats.scoring.numDocuments = 4000;
  callbacks.onWrite(gc);
  callbacks.onUpdate(gc);
  callbacks.onDelete(gc);
  check();
  EXPECT_EQ(runs, 0u);
  callbacks.onWrite(gc);
  settings().threadGcCleanThreshold = 5;
  check();
  EXPECT_EQ(runs, 0u);
  callbacks.onDelete(gc);
  check();
  EXPECT_EQ(runs, 1u);
}

TEST_F(DiskGCSchedulingTest, RatioIsCapturedWhenThePassIsQueuedAndZeroDisablesIt) {
  spec->stats.scoring.numDocuments = 4000;
  for (size_t i = 0; i < 3; ++i) callbacks.onUpdate(gc);
  settings().gcCleanRatioPpm = 0;
  ASSERT_TRUE(callbacks.periodicCallback(gc, nullptr));
  EXPECT_EQ(runs, 0u);
  check();
  EXPECT_EQ(runs, 1u);
}

TEST_F(DiskGCSchedulingTest, CancelledPassPreservesChanges) {
  callbacks.onDelete(gc);
  callbacks.onWrite(gc);
  check();
  EXPECT_EQ(runs, 0u);
  callbacks.onDelete(gc);
  updateDuringRun = true;
  outcome = DISK_GC_RUN_RETRY_REQUIRED;
  check();
  EXPECT_EQ(runs, 1u);
  EXPECT_EQ(gc->numChanges.load(), 4u);
  EXPECT_EQ(gc->logicallyDeleted.load(), 3u);
  updateDuringRun = false;
  outcome = DISK_GC_RUN_OK;
  check();
  EXPECT_EQ(runs, 2u);
}

TEST_F(DiskGCSchedulingTest, SuccessfulPassKeepsOnlyNewChanges) {
  for (size_t i = 0; i < 3; ++i) callbacks.onWrite(gc);
  EXPECT_EQ(gc->logicallyDeleted.load(), 0u);
  updateDuringRun = true;
  check();
  ASSERT_EQ(runs, 1u);
  EXPECT_EQ(gc->numChanges.load(), 1u);
  EXPECT_EQ(gc->logicallyDeleted.load(), 1u);
  updateDuringRun = false;
  check();
  EXPECT_EQ(runs, 1u);
}
}  // namespace
