/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include "gtest/gtest.h"
#include "redismock/redismock.h"

#include "disk_asm_import_window.h"
#include "asm_state_machine.h"
#include "spec.h"
#include "rmalloc.h"

#include <initializer_list>
#include <string>
#include <utility>

class DiskASMImportWindowTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ctx = RedisModule_GetThreadSafeContext(nullptr);
    DiskASM_ImportWindow_Reset();
    DiskASM_RebuildSlots_Reset();
  }

  void TearDown() override {
    DiskASM_ImportWindow_Reset();
    DiskASM_RebuildSlots_Reset();
    RedisModule_FreeThreadSafeContext(ctx);
  }

  static RedisModuleSlotRangeArray *ranges(std::initializer_list<std::pair<uint16_t, uint16_t>> rs) {
    auto *array = static_cast<RedisModuleSlotRangeArray *>(
        rm_malloc(sizeof(RedisModuleSlotRangeArray) + rs.size() * sizeof(RedisModuleSlotRange)));
    array->num_ranges = static_cast<int32_t>(rs.size());
    int32_t i = 0;
    for (auto [start, end] : rs) {
      array->ranges[i++] = {start, end};
    }
    return array;
  }

  void apply(void (*transition)(const RedisModuleSlotRangeArray *),
             std::initializer_list<std::pair<uint16_t, uint16_t>> rs) {
    RedisModuleSlotRangeArray *array = ranges(rs);
    transition(array);
    rm_free(array);
  }

  // A key in `slot`, through a hash tag whose slot is known.
  RedisModuleString *keyInSlot(unsigned int slot) {
    for (unsigned int i = 0;; i++) {
      std::string name = "{t" + std::to_string(i) + "}:k";
      if (RedisModule_ClusterKeySlotC(name.c_str(), name.size()) == slot) {
        return RedisModule_CreateString(ctx, name.c_str(), name.size());
      }
    }
  }

  RedisModuleCtx *ctx = nullptr;
};

TEST_F(DiskASMImportWindowTest, ClosedByDefault) {
  RedisModuleString *key = keyInSlot(100);
  EXPECT_EQ(DiskASM_ImportWindow_numSlots_g, 0);
  EXPECT_FALSE(DiskASM_IsSlotBeingImported(100));
  EXPECT_FALSE(DiskASM_IsKeyBeingImported(key));
  EXPECT_FALSE(DiskASM_IsKeyBeingImported(nullptr));
  RedisModule_FreeString(ctx, key);
}

TEST_F(DiskASMImportWindowTest, CoversItsSlotsOnly) {
  RedisModuleString *inside = keyInSlot(100);
  RedisModuleString *outside = keyInSlot(200);
  apply(DiskASM_ImportWindow_Open, {{50, 150}});

  EXPECT_EQ(DiskASM_ImportWindow_numSlots_g, 101);
  EXPECT_TRUE(DiskASM_IsSlotBeingImported(50));
  EXPECT_TRUE(DiskASM_IsSlotBeingImported(150));
  EXPECT_FALSE(DiskASM_IsSlotBeingImported(49));
  EXPECT_FALSE(DiskASM_IsSlotBeingImported(151));
  EXPECT_TRUE(DiskASM_IsKeyBeingImported(inside));
  EXPECT_FALSE(DiskASM_IsKeyBeingImported(outside));

  RedisModule_FreeString(ctx, inside);
  RedisModule_FreeString(ctx, outside);
}

TEST_F(DiskASMImportWindowTest, CloseNeverOpensTheWindow) {
  apply(DiskASM_ImportWindow_Close, {{0, 15}});
  EXPECT_EQ(DiskASM_ImportWindow_numSlots_g, 0);
  EXPECT_FALSE(DiskASM_IsSlotBeingImported(5));
}

TEST_F(DiskASMImportWindowTest, ConcurrentImportsCloseIndependently) {
  RedisModuleString *first = keyInSlot(100);
  RedisModuleString *second = keyInSlot(9000);
  apply(DiskASM_ImportWindow_Open, {{0, 4999}});
  apply(DiskASM_ImportWindow_Open, {{5000, 16383}});

  apply(DiskASM_ImportWindow_Close, {{0, 4999}});

  EXPECT_FALSE(DiskASM_IsKeyBeingImported(first));
  EXPECT_TRUE(DiskASM_IsKeyBeingImported(second));
  apply(DiskASM_ImportWindow_Close, {{5000, 16383}});
  EXPECT_EQ(DiskASM_ImportWindow_numSlots_g, 0);

  RedisModule_FreeString(ctx, first);
  RedisModule_FreeString(ctx, second);
}

TEST_F(DiskASMImportWindowTest, OverlapsAreCountedOnce) {
  apply(DiskASM_ImportWindow_Open, {{0, 10}, {5, 15}});
  apply(DiskASM_ImportWindow_Open, {{0, 15}});
  EXPECT_EQ(DiskASM_ImportWindow_numSlots_g, 16);

  apply(DiskASM_ImportWindow_Close, {{0, 7}, {4, 15}});
  EXPECT_EQ(DiskASM_ImportWindow_numSlots_g, 0);
}

TEST_F(DiskASMImportWindowTest, StateMachineOpensTheWindowOnlyOnDisk) {
  const bool savedFlex = isFlex;

  isFlex = false;
  apply(ASM_StateMachine_StartImportOverlay, {{0, 15}});
  EXPECT_EQ(DiskASM_ImportWindow_numSlots_g, 0);

  isFlex = true;
  apply(ASM_StateMachine_StartImportOverlay, {{0, 15}});
  EXPECT_TRUE(DiskASM_IsSlotBeingImported(5));
  apply(ASM_StateMachine_FailImport, {{0, 15}});
  EXPECT_EQ(DiskASM_ImportWindow_numSlots_g, 0);

  isFlex = savedFlex;
}

TEST_F(DiskASMImportWindowTest, RebuildingSlotsCarryTheirImportsTag) {
  RedisModuleString *first = keyInSlot(100);
  RedisModuleString *second = keyInSlot(9000);
  RedisModuleString *outside = keyInSlot(6000);
  EXPECT_EQ(DiskASM_RebuildTagOfKey(first), 0);

  RedisModuleSlotRangeArray *a = ranges({{0, 4999}});
  RedisModuleSlotRangeArray *b = ranges({{7000, 16383}});
  DiskASM_RebuildSlots_Set(a, 11);
  DiskASM_RebuildSlots_Set(b, 22);
  EXPECT_EQ(DiskASM_RebuildSlots_numSlots_g, 5000 + 9384);
  EXPECT_EQ(DiskASM_RebuildTagOfKey(first), 11);
  EXPECT_EQ(DiskASM_RebuildTagOfKey(second), 22);
  EXPECT_EQ(DiskASM_RebuildTagOfKey(outside), 0);
  EXPECT_EQ(DiskASM_RebuildTagOfKey(nullptr), 0);

  // Retagging a rebuilding slot does not count it twice.
  DiskASM_RebuildSlots_Set(a, 33);
  EXPECT_EQ(DiskASM_RebuildSlots_numSlots_g, 5000 + 9384);
  EXPECT_EQ(DiskASM_RebuildTagOfKey(first), 33);

  DiskASM_RebuildSlots_Clear(a);
  EXPECT_EQ(DiskASM_RebuildTagOfKey(first), 0);
  EXPECT_EQ(DiskASM_RebuildTagOfKey(second), 22);
  DiskASM_RebuildSlots_Clear(b);
  EXPECT_EQ(DiskASM_RebuildSlots_numSlots_g, 0);

  rm_free(a);
  rm_free(b);
  RedisModule_FreeString(ctx, first);
  RedisModule_FreeString(ctx, second);
  RedisModule_FreeString(ctx, outside);
}

TEST_F(DiskASMImportWindowTest, OverlayEndTurnsWindowSlotsIntoRebuildingSlots) {
  const bool savedFlex = isFlex;
  isFlex = true;
  apply(ASM_StateMachine_StartImportOverlay, {{0, 15}});

  RedisModuleSlotRangeArray *slots = ranges({{0, 15}});
  ASM_StateMachine_StartImportRebuild(slots, 7);
  EXPECT_EQ(DiskASM_ImportWindow_numSlots_g, 0);
  EXPECT_EQ(DiskASM_RebuildTagOfSlot(5), 7);

  // A failed import's slots stop being rebuilt and wait for their trim in the window.
  ASM_StateMachine_AwaitFailedImportTrim(slots);
  EXPECT_EQ(DiskASM_RebuildSlots_numSlots_g, 0);
  EXPECT_TRUE(DiskASM_IsSlotBeingImported(5));

  rm_free(slots);
  isFlex = savedFlex;
}
