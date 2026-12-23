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
#include "redismock/redismock.h"
#include "triemap_ffi.h"
#include "gc/gc.h"
#include "gc/index_gc.h"
#include <gtest/gtest.h>
#include <chrono>
#include <cmath>
#include <future>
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
    EXPECT_EQ(DocTable_DenseTrimPending(&docs), row < 3 * width);
  }
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), bytes);
  EXPECT_FALSE(DocTable_ReserveDense(&docs, SIZE_MAX));
  EXPECT_EQ(DocTable_TrimDense(&docs), 0u);
}

TEST_F(DenseDocTableTest, ReclaimUnusedReservationWithoutDeletes) {
  ASSERT_TRUE(DocTable_ReserveDense(&docs, 2 * width + 1));
  const auto id = put();
  DocTable_SetDense(&docs, DocTable_DenseRow(&docs, id), 1, 12.5);
  ASSERT_TRUE(DocTable_DenseTrimPending(&docs));
  EXPECT_EQ(DocTable_TrimDense(&docs), 4 * DENSE_NUMERIC_BLOCK_BYTES);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 1), 0), 12.5);
  EXPECT_FALSE(DocTable_DenseTrimPending(&docs));
}

TEST_F(DenseDocTableTest, SchemaGrowthPreservesExistingBlocksUntilGc) {
  ASSERT_TRUE(DocTable_ReserveDense(&docs, 2 * width + 1));
  erase(put());
  const auto before = DocTable_DenseMemoryUsage(&docs);
  // Appending an ordinary field grows only the schema directory.
  ASSERT_TRUE(DocTable_EnableDense(&docs, 9));
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), before + sizeof(DenseNumericColumn *));
  ASSERT_TRUE(DocTable_EnableDense(&docs, 10));
  DocTable_RegisterDense(&docs, 9);
  const auto id = put();
  const size_t row = DocTable_DenseRow(&docs, id);
  ASSERT_EQ(row, 0u);
  DocTable_SetDense(&docs, row, 9, 17.5);
  // Only the two original columns have two extra blocks each.
  EXPECT_TRUE(DocTable_DenseTrimPending(&docs));
  EXPECT_EQ(DocTable_TrimDense(&docs), 4 * DENSE_NUMERIC_BLOCK_BYTES);
  for (auto field : {1, 7, 9}) {
    ASSERT_NE(DocTable_DenseColumn(&docs, field), nullptr);
  }
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 9), row), 17.5);
  EXPECT_FALSE(DocTable_DenseTrimPending(&docs));
}

TEST_F(DenseDocTableTest, CompactOutsideBorrowedMetadata) {
  const auto first = put();
  const auto last = put();
  const auto *borrowed = DocTable_Borrow(&docs, last);
  ASSERT_NE(borrowed, nullptr);
  EXPECT_EQ(borrowed->payload, nullptr);
  EXPECT_EQ(DocTable_DenseRow(&docs, last), 1u);
  erase(first);
  EXPECT_EQ(borrowed->payload, nullptr);
  EXPECT_EQ(DocTable_DenseRow(&docs, last), 0u);
  DMD_Return(borrowed);

  auto *md = DocTable_Put(&docs, "payload", 7, 1.0, Document_HasPayloadSlot, nullptr, 0,
                          DocumentType_Hash);
  ASSERT_NE(md, nullptr);
  EXPECT_EQ(DocTable_SetPayload(&docs, md, "data", 4), 1);
  erase(last);
  EXPECT_EQ(DocTable_DenseRow(&docs, md->id), 0u);
  EXPECT_EQ(md->payload->len, 4u);
  DocTable_ClearPayload(&docs, md);
  EXPECT_EQ(DocTable_DenseRow(&docs, md->id), 0u);
  DMD_Return(md);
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
  EXPECT_FALSE(DocTable_DenseTrimPending(&docs));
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

TEST(DenseIndexingTest, PeriodicTrimDefersWhileSpecIsBusy) {
  RMCK::Context ctx;
  Initialize_KeyspaceNotifications();
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  auto *gc = static_cast<IndexGC *>(spec->gc->gcCtx);
  auto *docs = &spec->docs;
  ASSERT_TRUE(DocTable_EnableDense(docs, 1));
  DocTable_RegisterDense(docs, 0);
  ASSERT_TRUE(DocTable_ReserveDense(docs, width + 1));

  auto &settings = RSGlobalConfig.gcConfigParams.gcSettings;
  const auto saved = settings;
  settings.forkGcCleanThreshold = settings.threadGcCleanThreshold = 100;
  for (auto lock : {IndexSpec_LockRead, IndexSpec_LockWrite}) {
    lock(spec);
    auto cycle =
        std::async(std::launch::async, [gc] { return IndexGC_RunCycle(gc, nullptr, nullptr); });
    // Release the lock even on a timeout so a regression cannot hang teardown.
    const auto status = cycle.wait_for(std::chrono::seconds(5));
    IndexSpec_Unlock(spec);
    EXPECT_TRUE(cycle.get());
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_TRUE(DocTable_DenseTrimPending(docs));
  }
  EXPECT_TRUE(IndexGC_RunCycle(gc, nullptr, nullptr));
  settings = saved;
  EXPECT_FALSE(DocTable_DenseTrimPending(docs));
}

TEST(DenseIndexingTest, RebuildValuesAndMissingCellsAfterRdbLoad) {
  RMCK::Context ctx;
  RMCK::hset(ctx, "reload:p", "a", "3.75");
  RMCK::hset(ctx, "reload:q", "b", "7");
  const char *args[] = {"ON", "HASH",    "PREFIX", "1", "reload:", "SCHEMA",
                        "a",  "NUMERIC", "DENSE",  "b", "NUMERIC", "DENSE"};
  QueryError err = QueryError_Default();
  auto owner = IndexSpec_ParseC(nullptr, "reload_dense", args, std::size(args), &err);
  auto *spec = static_cast<IndexSpec *>(StrongRef_Get(owner));
  ASSERT_NE(spec, nullptr);
  auto *io = RMCK_CreateRdbIO();
  IndexSpec_RdbSave(io, spec, 0);
  EXPECT_FALSE(RMCK_IsIOError(io));
  IndexSpec_Unlink(owner, false);
  EXPECT_EQ(TrieMap_Find(SchemaPrefixes_g, "reload:", 7), TRIEMAP_NOTFOUND);
  io->read_pos = 0;
  auto discard = [](IndexSpec *sp) { IndexSpec_RdbLoadDiscard(sp->own_ref); };
  std::unique_ptr<IndexSpec, decltype(discard)> loaded(
      IndexSpec_RdbLoad(io, INDEX_CURRENT_VERSION, false, &err), discard);
  RMCK_FreeRdbIO(io);
  ASSERT_NE(loaded, nullptr);

  // Reload restores the schema. Replay both hashes as a backfill would.
  for (auto key : {"reload:p", "reload:q"}) {
    ASSERT_EQ(IndexSpec_UpdateDoc(loaded.get(), ctx, RMCK::RString(key), DocumentType_Hash, nullptr,
                                  nullptr, 0),
              REDISMODULE_OK);
  }
  const auto *docs = &loaded->docs;
  const auto *a = DocTable_DenseColumn(docs, 0);
  const auto *b = DocTable_DenseColumn(docs, 1);
  ASSERT_NE(a, nullptr);
  ASSERT_NE(b, nullptr);
  ASSERT_EQ(docs->size, 3u);  // Two live rows and the reserved ID.
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(a, 0), 3.75);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(b, 0)));
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(b, 1), 7);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(a, 1)));
}

TEST(DenseIndexingTest, KeepTreePrecisionAfterConfigChange) {
  RMCK::Context ctx;
  Initialize_KeyspaceNotifications();
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  const auto field = RediSearch_CreateNumericField(owner.get(), "a");
  spec->fields[field].options = (FieldSpecOptions)(spec->fields[field].options | FieldSpec_Dense);
  spec->hasDenseNumeric = true;

  // A tree keeps the compression mode selected at its first insertion.
  const bool saved = RSGlobalConfig.numericCompress;
  RSGlobalConfig.numericCompress = true;
  const bool created = RS::addDocument(ctx, owner.get(), "first", "a", "1");
  RSGlobalConfig.numericCompress = false;
  const bool added = RS::addDocument(ctx, owner.get(), "next", "a", "1.234567890123");
  RSGlobalConfig.numericCompress = saved;
  ASSERT_TRUE(created);
  ASSERT_TRUE(added);
  const auto *docs = &spec->docs;
  const auto *column = DocTable_DenseColumn(docs, field);
  ASSERT_NE(column, nullptr);
  const auto row = DocTable_DenseRow(docs, docs->maxDocId);
  ASSERT_NE(row, SIZE_MAX);
  // The numeric tree tests compare this lossy value with decoded postings.
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(column, row), static_cast<double>(1.234567890123f));
}

TEST(DenseIndexingTest, RegisterAddedFieldWhenEmptyAndTrimBelowPostingThreshold) {
  RMCK::Context ctx;
  Initialize_KeyspaceNotifications();
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  auto addDense = [&](const char *name) {
    const auto field = RediSearch_CreateNumericField(owner.get(), name);
    spec->fields[field].options = (FieldSpecOptions)(spec->fields[field].options | FieldSpec_Dense);
    spec->hasDenseNumeric = true;
    return field;
  };
  const auto a = addDense("a");
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "first", "a", "1"));
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "second", "a", "2"));
  const auto b = addDense("b");
  DocTable *docs = &spec->docs;
  // Adding a field cannot expose an incomplete column, even after a replacement.
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "third", "a", "4", "b", "5"));
  EXPECT_EQ(DocTable_DenseColumn(docs, b), nullptr);
  RMCK::ArgvList update(ctx, "first", "a", "6", "b", "7");
  RedisModuleString **args = update;
  RedisModule_Call(ctx, "HSET", "!v", args, static_cast<size_t>(update.size()));
  const auto row = DocTable_DenseRow(docs, docs->maxDocId);
  ASSERT_NE(row, SIZE_MAX);
  ASSERT_NE(DocTable_DenseColumn(docs, a), nullptr);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(docs, a), row), 6);
  EXPECT_EQ(DocTable_DenseColumn(docs, b), nullptr);

  for (auto key : {"first", "second", "third"}) {
    ASSERT_TRUE(RS::deleteDocument(ctx, owner.get(), key));
  }
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "next", "a", "2", "b", "3"));
  ASSERT_NE(DocTable_DenseColumn(docs, a), nullptr);
  ASSERT_NE(DocTable_DenseColumn(docs, b), nullptr);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(docs, a), 0), 2);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(docs, b), 0), 3);
  ASSERT_TRUE(RS::deleteDocument(ctx, owner.get(), "next"));
  ASSERT_TRUE(DocTable_DenseTrimPending(docs));

  auto *gc = static_cast<IndexGC *>(spec->gc->gcCtx);
  const auto cycles = gc->stats.numCycles;
  const auto collected = gc->stats.totalCollected;
  const auto bytes = DocTable_DenseMemoryUsage(docs);
  auto &settings = RSGlobalConfig.gcConfigParams.gcSettings;
  const auto saved = settings;
  settings.forkGcCleanThreshold = settings.threadGcCleanThreshold = 100;
  const bool alive = IndexGC_RunCycle(gc, nullptr, nullptr);
  settings = saved;
  ASSERT_TRUE(alive);
  EXPECT_EQ(gc->stats.numCycles, cycles);
  EXPECT_EQ(gc->stats.totalCollected - collected, 2 * DENSE_NUMERIC_BLOCK_BYTES);
  EXPECT_EQ(bytes - DocTable_DenseMemoryUsage(docs), 2 * DENSE_NUMERIC_BLOCK_BYTES);
  EXPECT_FALSE(DocTable_DenseTrimPending(docs));
}

}  // namespace
