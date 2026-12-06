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
  bool pressure = false, paused = false, writeDuringRun = false;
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
      if (active->writeDuringRun) active->callbacks.onWrite(active->gc);
      return active->outcome;
    };
    settings().threadGcRunIntervalSec = 300;
    settings().threadGcCleanThreshold = 3;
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
};

TEST_F(DiskGCSchedulingTest, CancelledL0PassWaitsForPressureToReturn) {
  pressure = true;
  outcome = DISK_GC_RUN_RETRY_REQUIRED;
  check();
  EXPECT_EQ(runs, 1u);
  EXPECT_EQ(gc->writesFromLastRun.load(), 0u);
  pressure = false;
  outcome = DISK_GC_RUN_OK;
  check();
  EXPECT_EQ(runs, 1u);
  pressure = true;
  check();
  EXPECT_EQ(runs, 2u);
}

TEST_F(DiskGCSchedulingTest, PreviousCycleDurationSpreadsOutAutomaticRuns) {
  cycleDurationMs = 3600000;
  pressure = true;
  check();
  EXPECT_EQ(runs, 1u);
  const size_t initialProbes = probes;
  check();
  EXPECT_EQ(runs, 1u);
  EXPECT_EQ(probes, initialProbes);
  GCForcedRun forced{};
  paused = true;
  check(&forced);
  EXPECT_EQ(runs, 1u);
  paused = false;
  check(&forced);
  EXPECT_EQ(runs, 2u);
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
  EXPECT_EQ(callbacks.getIntervalMs(gc), 5000);
  settings().threadGcRunIntervalSec = 2;
  settings().threadGcCleanThreshold = 1;
  EXPECT_EQ(callbacks.getIntervalMs(gc), 2000);
  callbacks.onDelete(gc);
  ASSERT_TRUE(callbacks.periodicCallback(gc, nullptr));
  EXPECT_EQ(runs, 0u);
  check();
  EXPECT_EQ(callbacks.getIntervalMs(gc), 2000);
  EXPECT_EQ(runs, 1u);
}

TEST_F(DiskGCSchedulingTest, MissingPressureCallbackPreservesDeletionAndAgeTriggers) {
  api.index.gcL0Pressure = nullptr;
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
  check();
  ASSERT_GE(gc->policy.dirtySinceMs, 1000u);
  gc->policy.dirtySinceMs -= 1000;
  check();
  EXPECT_EQ(runs, 2u);
  EXPECT_EQ(probes, 0u);
}

TEST_F(DiskGCSchedulingTest, WritesBelowCountThresholdDoNotTriggerByAge) {
  settings().threadGcRunIntervalSec = 1;
  callbacks.onWrite(gc);
  check();
  ASSERT_GE(gc->policy.dirtySinceMs, 1000u);
  gc->policy.dirtySinceMs -= 1000;
  check();
  EXPECT_EQ(runs, 0u);
  callbacks.onWrite(gc);
  callbacks.onWrite(gc);
  check();
  EXPECT_EQ(runs, 1u);
}

TEST_F(DiskGCSchedulingTest, CancelledDeletionPressurePassPreservesNewWrites) {
  callbacks.onDelete(gc);
  callbacks.onUpdate(gc);
  check();
  EXPECT_EQ(runs, 0u);
  callbacks.onDelete(gc);
  writeDuringRun = true;
  outcome = DISK_GC_RUN_RETRY_REQUIRED;
  check();
  EXPECT_EQ(runs, 1u);
  EXPECT_EQ(gc->deletesFromLastRun.load(), 2u);
  EXPECT_EQ(gc->updatesFromLastRun.load(), 1u);
  EXPECT_EQ(gc->writesFromLastRun.load(), 1u);
  writeDuringRun = false;
  outcome = DISK_GC_RUN_OK;
  check();
  EXPECT_EQ(runs, 2u);
  EXPECT_EQ(gc->writesFromLastRun.load(), 0u);
  EXPECT_EQ(callbacks.getIntervalMs(gc), 5000);
}
}  // namespace
