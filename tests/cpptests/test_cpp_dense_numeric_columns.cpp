/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "dense_numeric/columns.h"
#include <gtest/gtest.h>
#include <cmath>
#include <memory>
#include <new>

namespace {

// Model an owner with no vector index. Track payload and actual allocations separately.
struct Pool {
  size_t live = 0;
  bool refuseBlock = false;
  static thread_local size_t charged;
  static thread_local size_t limit;

  static void *allocate(void *ctx, size_t bytes) {
    auto &pool = *static_cast<Pool *>(ctx);
    if (pool.refuseBlock && bytes == DENSE_NUMERIC_BLOCK_BYTES) {
      return nullptr;
    }
    void *ptr = ::operator new(bytes, std::nothrow);
    if (ptr) {
      ++pool.live;
    }
    return ptr;
  }

  static void deallocate(void *ctx, void *ptr) {
    --static_cast<Pool *>(ctx)->live;
    ::operator delete(ptr);
  }

  static bool reserve(size_t bytes) {
    if (charged + bytes > limit) {
      return false;
    }
    charged += bytes;
    return true;
  }

  static void release(size_t bytes) {
    EXPECT_LE(bytes, charged);
    charged -= bytes;
  }

  using Store = std::unique_ptr<DenseNumericColumns, decltype(&DenseNumericColumns_Free)>;

  Store create(bool budget = false) {
    DenseNumericAllocator allocator{this, allocate, deallocate, budget ? reserve : nullptr,
                                    budget ? release : nullptr};
    return Store(DenseNumericColumns_New(allocator), DenseNumericColumns_Free);
  }
};
thread_local size_t Pool::charged = 0;
thread_local size_t Pool::limit = 0;

TEST(DenseNumericColumns, CopiesByFieldAndKeepsMissingValues) {
  Pool pool;
  auto source = pool.create();
  auto target = pool.create();
  ASSERT_NE(source, nullptr);
  ASSERT_NE(target, nullptr);
  ASSERT_TRUE(DenseNumericColumns_Register(source.get(), 19));
  ASSERT_TRUE(DenseNumericColumns_Register(source.get(), 3));
  ASSERT_TRUE(DenseNumericColumns_Register(target.get(), 3));
  ASSERT_TRUE(DenseNumericColumns_Register(target.get(), 19));
  ASSERT_TRUE(DenseNumericColumns_AppendMissing(source.get(), 0));
  ASSERT_TRUE(DenseNumericColumns_AppendMissing(target.get(), 0));
  ASSERT_TRUE(DenseNumericColumns_AppendMissing(target.get(), 1));
  ASSERT_TRUE(DenseNumericColumns_Write(source.get(), 19, 0, 1, 41.25));
  ASSERT_TRUE(DenseNumericColumns_CopyRow(target.get(), 1, source.get(), 0));
  source.reset();
  ASSERT_TRUE(DenseNumericColumns_Erase(target.get(), 0, 1));
  auto *price = DenseNumericColumns_Find(target.get(), 19);
  auto *rating = DenseNumericColumns_Find(target.get(), 3);
  ASSERT_NE(price, nullptr);
  ASSERT_NE(rating, nullptr);
  ASSERT_EQ(price->size, 1u);
  ASSERT_EQ(rating->size, 1u);
  EXPECT_EQ(*DenseNumericColumn_At(price, 0), 41.25);
  EXPECT_TRUE(std::isnan(*DenseNumericColumn_At(rating, 0)));
  target.reset();
  EXPECT_EQ(pool.live, 0u);
}

TEST(DenseNumericColumns, ReleasesAndReusesWholeBlocks) {
  Pool pool;
  Pool::limit = 2 * DENSE_NUMERIC_BLOCK_BYTES;
  auto store = pool.create(true);
  ASSERT_NE(store, nullptr);
  constexpr size_t width = DENSE_NUMERIC_BLOCK_SIZE;
  for (size_t i = 0; i <= width; ++i) {
    ASSERT_TRUE(DenseNumericColumns_Write(store.get(), 3, i, i + 1, double(i)));
  }
  EXPECT_EQ(Pool::charged, Pool::limit);
  EXPECT_FALSE(DenseNumericColumns_Write(store.get(), 4, width, width + 1, 1.0));
  EXPECT_EQ(DenseNumericColumns_Find(store.get(), 4), nullptr);
  ASSERT_TRUE(DenseNumericColumns_Erase(store.get(), 1, width));
  EXPECT_EQ(Pool::charged, DENSE_NUMERIC_BLOCK_BYTES);
  auto *col = DenseNumericColumns_Find(store.get(), 3);
  ASSERT_NE(col, nullptr);
  EXPECT_EQ(*DenseNumericColumn_At(col, 1), double(width));
  ASSERT_TRUE(DenseNumericColumns_Write(store.get(), 3, width, width + 1, 73.5));
  EXPECT_EQ(Pool::charged, Pool::limit);
  store.reset();
  EXPECT_EQ(Pool::charged, 0u);
  EXPECT_EQ(pool.live, 0u);
}

TEST(DenseNumericColumns, FailedReservationInvalidatesAllFields) {
  Pool pool;
  Pool::limit = DENSE_NUMERIC_BLOCK_BYTES;
  auto store = pool.create(true);
  ASSERT_NE(store, nullptr);
  ASSERT_TRUE(DenseNumericColumns_Register(store.get(), 1));
  ASSERT_TRUE(DenseNumericColumns_Register(store.get(), 2));
  EXPECT_FALSE(DenseNumericColumns_AppendMissing(store.get(), 0));
  EXPECT_EQ(DenseNumericColumns_Find(store.get(), 1), nullptr);
  EXPECT_EQ(DenseNumericColumns_Find(store.get(), 2), nullptr);
  EXPECT_FALSE(DenseNumericColumns_Register(store.get(), 3));
  EXPECT_EQ(Pool::charged, 0u);
  store.reset();
  EXPECT_EQ(pool.live, 0u);
}

TEST(DenseNumericColumns, ReturnsChargeWhenAllocationFailsAfterReservation) {
  Pool pool;
  Pool::limit = DENSE_NUMERIC_BLOCK_BYTES;
  auto store = pool.create(true);
  ASSERT_NE(store, nullptr);
  pool.refuseBlock = true;
  EXPECT_FALSE(DenseNumericColumns_Write(store.get(), 3, 0, 1, 1.0));
  EXPECT_EQ(Pool::charged, 0u);
  EXPECT_EQ(DenseNumericColumns_Find(store.get(), 3), nullptr);
  store.reset();
  EXPECT_EQ(pool.live, 0u);
}
}  // namespace
