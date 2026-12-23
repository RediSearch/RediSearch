/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "dense_numeric/columns.h"
#include "doc_table.h"
#include "common.h"
#include "index_utils.h"
#include "notifications.h"
#include <gtest/gtest.h>
#include <cmath>
#include <memory>
#include <new>
#include <string>

namespace {
constexpr size_t width = DENSE_NUMERIC_BLOCK_SIZE;

struct Pool {
  size_t live = 0;
  size_t allocations = 0;
  size_t blocksUntilFailure = SIZE_MAX;

  static void *allocate(void *ctx, size_t bytes) {
    auto &p = *static_cast<Pool *>(ctx);
    if (bytes == DENSE_NUMERIC_BLOCK_BYTES) {
      if (!p.blocksUntilFailure) return nullptr;
      --p.blocksUntilFailure;
    }
    auto *ptr = ::operator new(bytes, std::nothrow);
    if (ptr) {
      ++p.live;
      ++p.allocations;
    }
    return ptr;
  }

  static void deallocate(void *ctx, void *ptr) {
    --static_cast<Pool *>(ctx)->live;
    ::operator delete(ptr);
  }
};

class DenseNumericColumnsTest : public ::testing::Test {
 protected:
  Pool pool;
  std::unique_ptr<DenseNumericColumns, decltype(&DenseNumericColumns_Free)> store{
      DenseNumericColumns_New({&pool, Pool::allocate, Pool::deallocate}, 20),
      DenseNumericColumns_Free};

  void SetUp() override {
    ASSERT_NE(store, nullptr);
    ASSERT_TRUE(DenseNumericColumns_Register(store.get(), 19));
    ASSERT_TRUE(DenseNumericColumns_Register(store.get(), 3));
  }
  void TearDown() override {
    store.reset();
    EXPECT_EQ(pool.live, 0u);
  }
};

TEST_F(DenseNumericColumnsTest, ReserveOnceForKnownRowCount) {
  ASSERT_TRUE(DenseNumericColumns_Reserve(store.get(), 2 * width + 1));
  const size_t allocations = pool.allocations;
  EXPECT_EQ(DenseNumericColumns_Size(store.get()), 0u);
  EXPECT_FALSE(DenseNumericColumns_Write(store.get(), 3, 0, 1.0));
  ASSERT_TRUE(DenseNumericColumns_Reserve(store.get(), width));
  for (size_t i = 0; i < 3 * width; ++i) {
    ASSERT_TRUE(DenseNumericColumns_AppendMissing(store.get()));
    ASSERT_TRUE(DenseNumericColumns_Write(store.get(), 19, i, double(i)));
  }
  EXPECT_EQ(pool.allocations, allocations);
  EXPECT_EQ(DenseNumericColumns_Size(store.get()), 3 * width);
  EXPECT_EQ(DenseNumericColumns_Trim(store.get()), 0u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DenseNumericColumns_Find(store.get(), 19), width), width);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(DenseNumericColumns_Find(store.get(), 3), width)));
  EXPECT_FALSE(DenseNumericColumns_Register(store.get(), 4));
  EXPECT_FALSE(DenseNumericColumns_Write(store.get(), 4, 0, 1.0));
  EXPECT_EQ(DenseNumericColumns_Find(store.get(), 20), nullptr);
  EXPECT_FALSE(DenseNumericColumns_Erase(store.get(), 3 * width));
  ASSERT_TRUE(DenseNumericColumns_AppendMissing(store.get()));
  EXPECT_GT(pool.allocations, allocations);
}

TEST_F(DenseNumericColumnsTest, FailedGrowthPreservesRowsAndReleasesPartialBlocks) {
  ASSERT_TRUE(DenseNumericColumns_AppendMissing(store.get()));
  ASSERT_TRUE(DenseNumericColumns_Write(store.get(), 19, 0, 41.25));
  const size_t live = pool.live;
  pool.blocksUntilFailure = 1;
  EXPECT_FALSE(DenseNumericColumns_Reserve(store.get(), width + 1));
  EXPECT_EQ(pool.live, live);
  EXPECT_EQ(DenseNumericColumns_Size(store.get()), 1u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DenseNumericColumns_Find(store.get(), 19), 0), 41.25);
  pool.blocksUntilFailure = 2;
  ASSERT_TRUE(DenseNumericColumns_Reserve(store.get(), width + 1));
  EXPECT_EQ(DenseNumericColumns_Trim(store.get()), 2 * DENSE_NUMERIC_BLOCK_BYTES);
  EXPECT_EQ(DenseNumericColumns_Trim(store.get()), 0u);
  EXPECT_FALSE(DenseNumericColumns_Reserve(store.get(), SIZE_MAX));
}

TEST_F(DenseNumericColumnsTest, ReclaimMultipleTailBlocksWithoutMovingLiveValues) {
  ASSERT_TRUE(DenseNumericColumns_Reserve(store.get(), 3 * width));
  for (size_t i = 0; i < 2 * width + 1; ++i) {
    ASSERT_TRUE(DenseNumericColumns_AppendMissing(store.get()));
    ASSERT_TRUE(DenseNumericColumns_Write(store.get(), 3, i, double(i)));
  }
  const size_t before = DenseNumericColumns_MemoryUsage(store.get());
  for (size_t i = 0; i <= width; ++i) {
    ASSERT_TRUE(DenseNumericColumns_Erase(store.get(), 0));
  }
  EXPECT_EQ(DenseNumericColumns_MemoryUsage(store.get()), before);
  EXPECT_EQ(DenseNumericColumns_Trim(store.get()), 4 * DENSE_NUMERIC_BLOCK_BYTES);
  EXPECT_EQ(DenseNumericColumns_MemoryUsage(store.get()), before - 4 * DENSE_NUMERIC_BLOCK_BYTES);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DenseNumericColumns_Find(store.get(), 3), 0), width);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DenseNumericColumns_Find(store.get(), 3), 1), 1.0);
}

class DenseDocTableTest : public ::testing::Test {
 protected:
  DocTable docs = NewDocTable(16, 16, false);
  void SetUp() override {
    DocTable_EnableDense(&docs, 8);
    DocTable_RegisterDense(&docs, 1);
    DocTable_RegisterDense(&docs, 7);
  }
  void TearDown() override {
    DocTable_Free(&docs);
  }

  t_docId put(bool payload = false) {
    auto key = std::to_string(docs.maxDocId + 1);
    auto *md = DocTable_Put(&docs, key.data(), key.size(), 1.0, Document_DefaultFlags,
                            payload ? "x" : nullptr, payload ? 1 : 0, DocumentType_Hash);
    const auto id = md->id;
    DMD_Return(md);
    return id;
  }

  void erase(t_docId id) {
    auto *md = DocTable_DeleteById(&docs, id);
    ASSERT_NE(md, nullptr);
    DMD_Return(md);
  }
};

TEST_F(DenseDocTableTest, ReserveOwnersAndValuesWithoutPublishingRows) {
  const size_t rows = 3 * width + 1;
  ASSERT_TRUE(DocTable_ReserveDense(&docs, rows));
  EXPECT_EQ(DocTable_DenseRow(&docs, 1), SIZE_MAX);
  const size_t bytes = DocTable_DenseMemoryUsage(&docs);
  for (size_t row = 0; row < rows; ++row) {
    ASSERT_EQ(DocTable_DenseRow(&docs, put()), row);
  }
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), bytes);
  EXPECT_FALSE(DocTable_ReserveDense(&docs, SIZE_MAX));
  EXPECT_EQ(DocTable_TrimDense(&docs), 0u);
}

TEST_F(DenseDocTableTest, ReuseBeforeGcAndRepairMovedOwner) {
  const auto first = put();
  for (size_t i = 1; i < width; ++i) put();
  const auto last = put(true);
  DocTable_SetDense(&docs, DocTable_DenseRow(&docs, last), 7, 19.5);
  const size_t before = DocTable_DenseMemoryUsage(&docs);
  EXPECT_FALSE(DocTable_DenseTrimPending(&docs));
  erase(first);
  EXPECT_EQ(DocTable_DenseRow(&docs, first), SIZE_MAX);
  ASSERT_EQ(DocTable_DenseRow(&docs, last), 0u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 7), 0), 19.5);
  EXPECT_TRUE(DocTable_DenseTrimPending(&docs));
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), before);

  const auto replacement = put();
  ASSERT_EQ(DocTable_DenseRow(&docs, replacement), width);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 7), width)));
  EXPECT_EQ(DocTable_TrimDense(&docs), 0u);
  EXPECT_FALSE(DocTable_DenseTrimPending(&docs));
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), before);

  erase(replacement);
  EXPECT_EQ(DocTable_TrimDense(&docs), 2 * DENSE_NUMERIC_BLOCK_BYTES);
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), before - 2 * DENSE_NUMERIC_BLOCK_BYTES);
  EXPECT_EQ(DocTable_TrimDense(&docs), 0u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 7), 0), 19.5);
  erase(last);
  EXPECT_FALSE(DocTable_DenseTrimPending(&docs));
}

TEST_F(DenseDocTableTest, TrimToEmptyAndAppendAgain) {
  const auto old = put(true);
  DocTable_SetDense(&docs, 0, 1, 101.0);
  erase(old);
  EXPECT_EQ(DocTable_TrimDense(&docs), 2 * DENSE_NUMERIC_BLOCK_BYTES);
  const auto fresh = put();
  EXPECT_GT(fresh, old);
  EXPECT_EQ(DocTable_DenseRow(&docs, fresh), 0u);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 1), 0)));
  EXPECT_EQ(DocTable_DenseColumn(&docs, 4), nullptr);
}

TEST(DenseIndexingTest, IngestAndUpdateBySchemaOrdinal) {
  RMCK::Context ctx;
  Initialize_KeyspaceNotifications();
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  const auto price = RediSearch_CreateNumericField(owner.get(), "price");
  const auto plain = RediSearch_CreateNumericField(owner.get(), "plain");
  const auto rating = RediSearch_CreateNumericField(owner.get(), "rating");
  spec->hasDenseNumeric = true;
  for (auto id : {price, rating}) {
    spec->fields[id].options = (FieldSpecOptions)(spec->fields[id].options | FieldSpec_Dense);
  }

  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "a", "rating", "4.5", "price", "42"));
  auto *docs = &spec->docs;
  const auto original = docs->maxDocId;
  auto read = [&](size_t field, t_docId id) {
    return DenseNumericColumn_Get(DocTable_DenseColumn(docs, field), DocTable_DenseRow(docs, id));
  };
  ASSERT_NE(DocTable_DenseColumn(docs, price), nullptr);
  ASSERT_NE(DocTable_DenseColumn(docs, rating), nullptr);
  EXPECT_EQ(DocTable_DenseColumn(docs, plain), nullptr);
  EXPECT_DOUBLE_EQ(read(price, original), 42);
  EXPECT_DOUBLE_EQ(read(rating, original), 4.5);
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "b", "plain", "6", "price", "12"));
  const auto other = docs->maxDocId;
  EXPECT_TRUE(std::isnan(read(rating, other)));
  // A partial HASH update keeps the key metadata and the unchanged rating.
  RMCK::ArgvList update(ctx, "a", "price", "7.25");
  RedisModuleString **args = update;
  RedisModule_Call(ctx, "HSET", "!v", args, static_cast<size_t>(update.size()));
  ASSERT_GT(docs->maxDocId, other);
  ASSERT_EQ(DocTable_DenseRow(docs, original), SIZE_MAX);
  EXPECT_DOUBLE_EQ(read(price, other), 12);
  EXPECT_DOUBLE_EQ(read(price, docs->maxDocId), 7.25);
  EXPECT_DOUBLE_EQ(read(rating, docs->maxDocId), 4.5);
}

}  // namespace
