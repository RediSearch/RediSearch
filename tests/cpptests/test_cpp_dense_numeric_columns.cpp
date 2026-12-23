/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "dense_numeric_ffi.h"
#include "doc_table.h"
#include "common.h"
#include "index_utils.h"
#include "notifications.h"
#include "redismock/redismock.h"
#include "triemap_ffi.h"
#include "gc/gc.h"
#include "gc/index_gc.h"
extern "C" {
#include "indexer.h"
}
#include <gtest/gtest.h>
#include <chrono>
#include <cmath>
#include <future>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

namespace {
constexpr size_t width = DENSE_NUMERIC_BLOCK_SIZE;
constexpr size_t blockBytes = width * sizeof(double);

auto makeBatch(size_t limit) {
  return std::unique_ptr<DenseNumericBatch, decltype(&DenseNumericBatch_Free)>(
      DenseNumericBatch_New(limit), DenseNumericBatch_Free);
}

class DenseNumericColumnsTest : public ::testing::Test {
 protected:
  DenseNumericColumns *store = DenseNumericColumns_New();

  void SetUp() override {
    DenseNumericColumns_Register(store, 19, 20);
    DenseNumericColumns_Register(store, 3, 20);
  }
  void TearDown() override {
    DenseNumericColumns_Free(store);
  }
};

TEST_F(DenseNumericColumnsTest, AllocateOnlyAtBlockBoundaries) {
  EXPECT_FALSE(DenseNumericColumns_Write(store, 3, 0, 1.0));
  std::vector<int> owners(3 * width);
  for (size_t i = 0; i < 3 * width; ++i) {
    const size_t before = DenseNumericColumns_MemoryUsage(store);
    ASSERT_EQ(DenseNumericColumns_AppendMissing(store, &owners[i]), i);
    ASSERT_TRUE(DenseNumericColumns_Write(store, 19, i, double(i)));
    EXPECT_EQ(DenseNumericColumns_MemoryUsage(store) > before, i % width == 0);
  }
  EXPECT_FALSE(DenseNumericColumns_Write(store, 3, 3 * width, 1.0));
  EXPECT_EQ(DenseNumericColumns_EmptyBlockCount(store), 0u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DenseNumericColumns_Find(store, 19), width), width);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(DenseNumericColumns_Find(store, 3), width)));
  EXPECT_FALSE(DenseNumericColumns_Write(store, 4, 0, 1.0));
  EXPECT_EQ(DenseNumericColumns_Find(store, 20), nullptr);
}

TEST_F(DenseNumericColumnsTest, ReclaimMultipleTailBlocksWithoutMovingLiveValues) {
  std::vector<int> owners(2 * width + 1);
  for (size_t i = 0; i < 2 * width + 1; ++i) {
    ASSERT_EQ(DenseNumericColumns_AppendMissing(store, &owners[i]), i);
    ASSERT_TRUE(DenseNumericColumns_Write(store, 3, i, double(i)));
  }
  const size_t before = DenseNumericColumns_MemoryUsage(store);
  void *first = &owners[0];
  for (size_t i = 0; i <= width; ++i) {
    first = DenseNumericColumns_Erase(store, 0, first);
    ASSERT_EQ(first, &owners[2 * width - i]);
  }
  EXPECT_EQ(DenseNumericColumns_MemoryUsage(store), before);
  auto batch = makeBatch(6);
  ASSERT_EQ(DenseNumericColumns_EmptyBlockCount(store), 6u);
  const auto detached = DenseNumericColumns_DetachEmptyBlocks(store, batch.get(), 6);
  EXPECT_EQ(detached, 6u);
  EXPECT_EQ(DenseNumericColumns_EmptyBlockCount(store), 0u);
  DenseNumericBatch_Clear(batch.get());
  EXPECT_EQ(DenseNumericColumns_MemoryUsage(store), before - 6 * blockBytes);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DenseNumericColumns_Find(store, 3), 0), width);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DenseNumericColumns_Find(store, 3), 1), 1.0);
}

class DenseDocTableTest : public ::testing::Test {
 protected:
  DocTable docs = NewDocTable(16, 16, false);
  void SetUp() override {
    DocTable_RegisterDense(&docs, 1, 8);
    DocTable_RegisterDense(&docs, 7, 8);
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

  size_t trim() {
    auto batch = makeBatch(64);
    DocTable_DetachDenseBlocks(&docs, batch.get(), 64);
    return DenseNumericBatch_Bytes(batch.get());
  }

  void erase(t_docId id) {
    auto *md = DocTable_DeleteById(&docs, id);
    ASSERT_NE(md, nullptr);
    DMD_Return(md);
  }
};

TEST_F(DenseDocTableTest, GrowOwnersAndColumnsOnDemand) {
  const auto first = put();
  DocTable_SetDense(&docs, 0, 1, 12.5);
  for (size_t row = 1; row <= 3 * width; ++row) {
    const size_t bytes = DocTable_DenseMemoryUsage(&docs);
    ASSERT_EQ(DocTable_DenseRow(&docs, put()), row);
    const auto growth = DocTable_DenseMemoryUsage(&docs) - bytes;
    if (row == 3 * width) {
      // The directories have room for a fourth block of owners and both values.
      EXPECT_EQ(growth, 3 * blockBytes);
    } else {
      EXPECT_EQ(growth > 0, row % width == 0);
    }
  }
  ASSERT_EQ(DocTable_DenseRow(&docs, first), 0u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 1), 0), 12.5);
  EXPECT_EQ(DocTable_DenseEmptyBlocks(&docs), 0u);
}

TEST_F(DenseDocTableTest, ExtendWithLiveAndReclaimableBlocks) {
  for (size_t i = 0; i <= 3 * width; ++i) put();
  for (t_docId id = docs.maxDocId; id > width + 1; --id) erase(id);
  DocTable_SetDense(&docs, width, 1, 42);
  const auto before = DocTable_DenseMemoryUsage(&docs);
  DocTable_RegisterDense(&docs, 10, 12);
  DocTable_RegisterDense(&docs, 11, 12);
  // Two live blocks per new column. Older columns still retain four each.
  EXPECT_LT(DocTable_DenseMemoryUsage(&docs) - before, 5 * blockBytes);
  EXPECT_EQ(DocTable_DenseEmptyBlocks(&docs), 6u);
  EXPECT_EQ(DocTable_DenseColumn(&docs, 9), nullptr);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 1), width), 42);
  for (auto field : {10, 11}) {
    const auto *col = DocTable_DenseColumn(&docs, field);
    ASSERT_NE(col, nullptr);
    for (size_t row = 0; row <= width; ++row) {
      EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(col, row)));
    }
  }
  // Grow past the second block. Only the new columns need more space.
  for (size_t i = 0; i < width; ++i) put();
  DocTable_SetDense(&docs, 2 * width, 11, 7);
  EXPECT_EQ(trim(), 3 * blockBytes);
  EXPECT_EQ(DocTable_DenseEmptyBlocks(&docs), 0u);
  erase(1);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 11), 0), 7);
  EXPECT_EQ(trim(), 5 * blockBytes);
}

TEST_F(DenseDocTableTest, ReuseBetweenBatchesKeepsAllLiveBlocks) {
  // 22 blocks per column. A batch of 64 leaves only two empty owner blocks.
  for (size_t i = 0; i <= 21 * width; ++i) put();
  for (t_docId id = docs.maxDocId; id > 0; --id) erase(id);
  ASSERT_EQ(DocTable_DenseEmptyBlocks(&docs), 66u);
  auto batch = makeBatch(64);
  const auto before = DocTable_DenseMemoryUsage(&docs);
  const auto count = DocTable_DetachDenseBlocks(&docs, batch.get(), 64);
  EXPECT_EQ(count, 64u);
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), before - 64 * blockBytes);
  EXPECT_EQ(DocTable_DenseEmptyBlocks(&docs), 2u);

  // A writer can grow the directory and reuse a block while GC owns the detached ones.
  DocTable_RegisterDense(&docs, 8, 9);
  const auto id = put();
  const auto row = DocTable_DenseRow(&docs, id);
  ASSERT_EQ(row, 0u);
  for (auto field : {1, 7, 8}) DocTable_SetDense(&docs, row, field, field + 0.5);
  DenseNumericBatch_Clear(batch.get());
  EXPECT_EQ(DocTable_DenseEmptyBlocks(&docs), 1u);
  EXPECT_EQ(trim(), blockBytes);
  for (auto field : {1, 7, 8}) {
    EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, field), row), field + 0.5);
  }
  erase(id);
  EXPECT_EQ(trim(), 4 * blockBytes);
}

TEST(DenseDocTableAlterTest, FirstColumnPreservesBorrowedDocumentsAndAccounting) {
  DocTable docs = NewDocTable(16, 16, false);
  const auto baseline = docs.memsize;
  auto *old =
      DocTable_Put(&docs, "a", 1, 1.0, Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
  auto *payload =
      DocTable_Put(&docs, "b", 1, 1.0, Document_DefaultFlags, "x", 1, DocumentType_Hash);
  DocTable_RegisterDense(&docs, 2, 3);
  const auto *col = DocTable_DenseColumn(&docs, 2);
  ASSERT_NE(col, nullptr);
  EXPECT_EQ(DocTable_DenseRow(&docs, old->id), SIZE_MAX);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(col, DocTable_DenseRow(&docs, payload->id))));
  auto *fresh =
      DocTable_Put(&docs, "c", 1, 1.0, Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
  ASSERT_EQ(DocTable_DenseRow(&docs, fresh->id), 0u);
  DocTable_SetDense(&docs, 0, 2, 17);
  for (auto *md : {old, payload}) {
    DMD_Return(DocTable_DeleteById(&docs, md->id));
    DMD_Return(md);
  }
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 2), 0), 17);
  DMD_Return(DocTable_DeleteById(&docs, fresh->id));
  DMD_Return(fresh);
  EXPECT_EQ(docs.memsize, baseline);
  DocTable_Free(&docs);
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
  EXPECT_EQ(DocTable_DenseEmptyBlocks(&docs), 0u);
  erase(first);
  EXPECT_EQ(DocTable_DenseRow(&docs, first), SIZE_MAX);
  ASSERT_EQ(DocTable_DenseRow(&docs, last), 0u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 7), 0), 19.5);
  EXPECT_EQ(DocTable_DenseEmptyBlocks(&docs), 3u);
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), before);

  const auto replacement = put();
  ASSERT_EQ(DocTable_DenseRow(&docs, replacement), width);
  EXPECT_EQ(DocTable_DenseEmptyBlocks(&docs), 0u);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 7), width)));
  EXPECT_EQ(trim(), 0u);
  EXPECT_EQ(DocTable_DenseEmptyBlocks(&docs), 0u);
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), before);

  erase(replacement);
  EXPECT_EQ(trim(), 3 * blockBytes);
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), before - 3 * blockBytes);
  EXPECT_EQ(trim(), 0u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 7), 0), 19.5);
  erase(last);
  EXPECT_EQ(DocTable_DenseEmptyBlocks(&docs), 0u);
}

TEST_F(DenseDocTableTest, TrimToEmptyAndAppendAgain) {
  const auto old = put(true);
  DocTable_SetDense(&docs, 0, 1, 101.0);
  erase(old);
  EXPECT_EQ(trim(), 3 * blockBytes);
  const auto fresh = put();
  EXPECT_GT(fresh, old);
  EXPECT_EQ(DocTable_DenseRow(&docs, fresh), 0u);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 1), 0)));
  EXPECT_EQ(DocTable_DenseColumn(&docs, 4), nullptr);
}

TEST_F(DenseDocTableTest, RegrowOwnerBlockWhileGcHoldsDetachedBlocks) {
  const auto first = put();
  for (size_t i = 1; i < width; ++i) put();
  const auto tail = put();
  const auto full = DocTable_DenseMemoryUsage(&docs);
  erase(first);
  ASSERT_EQ(DocTable_DenseRow(&docs, tail), 0u);

  // Detach the two value blocks and the owner block, then cross the same
  // boundary before the worker frees its batch.
  auto batch = makeBatch(3);
  const auto count = DocTable_DetachDenseBlocks(&docs, batch.get(), 3);
  EXPECT_EQ(count, 3u);
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), full - 3 * blockBytes);
  const auto fresh = put();
  DenseNumericBatch_Clear(batch.get());
  ASSERT_EQ(DocTable_DenseRow(&docs, fresh), width);
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), full);
  DocTable_SetDense(&docs, width, 1, 42);
  erase(tail);
  ASSERT_EQ(DocTable_DenseRow(&docs, fresh), 0u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 1), 0), 42);
  EXPECT_EQ(trim(), 3 * blockBytes);
  erase(fresh);
}

// Commit a schema batch without scheduling a scan. Tests can then inspect the
// column before replaying only the documents selected by the ALTER scanner.
static bool addFields(RedisModuleCtx *ctx, RefManager *owner, std::vector<const char *> args) {
  auto *spec = get_spec(owner);
  ArgsCursor cursor;
  ArgsCursor_InitCString(&cursor, args.data(), args.size());
  QueryError error = QueryError_Default();
  IndexSpec_LockWrite(spec);
  const bool added = IndexSpec_AddFields({owner}, spec, ctx, &cursor, &error);
  IndexSpec_Unlock(spec);
  QueryError_ClearError(&error);
  return added;
}

TEST(DenseIndexingTest, IngestAndUpdateBySchemaOrdinal) {
  RMCK::Context ctx;
  Initialize_KeyspaceNotifications();
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  ASSERT_TRUE(
      addFields(ctx, owner.get(),
                {"price", "NUMERIC", "DENSE", "plain", "NUMERIC", "rating", "NUMERIC", "DENSE"}));
  constexpr size_t price = 0, plain = 1, rating = 2;
  ASSERT_NE(DocTable_DenseColumn(&spec->docs, price), nullptr);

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

static void runPeriodicTrim(bool reuseBetweenBatches) {
  RMCK::Context ctx;
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  auto *docs = &spec->docs;
  auto *gc = static_cast<IndexGC *>(spec->gc->gcCtx);
  constexpr size_t fields = 128;
  for (size_t i = 0; i < fields; ++i) DocTable_RegisterDense(docs, i, fields);
  // The owner block alone requires a third batch after the two batches of values.
  struct Capture {
    IndexSpec *spec;
    std::unordered_set<void *> blocks;
    std::vector<size_t> remaining;
    std::unordered_set<void *> batch;
    bool reuse;
    bool locked = false;
  } capture{spec, {}, {}, {}, reuseBetweenBatches};
  static thread_local Capture *active;
  static const auto alloc = RedisModule_Alloc;
  static const auto release = RedisModule_Free;
  struct Restore {
    ~Restore() {
      RedisModule_Alloc = alloc;
      RedisModule_Free = release;
      active = nullptr;
    }
  } restore;
  active = &capture;
  RedisModule_Alloc = [](size_t size) {
    auto *p = alloc(size);
    if (active && size == blockBytes) active->blocks.insert(p);
    return p;
  };
  auto *md =
      DocTable_Put(docs, "key", 3, 1.0, Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
  RedisModule_Alloc = alloc;
  ASSERT_EQ(capture.blocks.size(), fields + 1);
  const auto id = md->id;
  DMD_Return(md);
  DMD_Return(DocTable_DeleteById(docs, id));
  ASSERT_EQ(DocTable_DenseEmptyBlocks(docs), fields + 1);
  const auto collected = gc->stats.totalCollected;

  // Track batch allocations until the first release, including the two
  // directories. A short second batch must also release this storage.
  RedisModule_Alloc = [](size_t size) {
    auto *p = alloc(size);
    if (active) {
      active->locked |= IndexSpec_IsLocked(active->spec);
      active->batch.insert(p);
    }
    return p;
  };
  RedisModule_Free = [](void *p) {
    if (active) active->batch.erase(p);
    if (active && active->blocks.erase(p)) {
      RedisModule_Alloc = alloc;
      auto *sp = active->spec;
      if (IndexSpec_IsLocked(sp)) {
        active->locked = true;
      } else {
        IndexSpec_LockRead(sp);
        auto pending = DocTable_DenseEmptyBlocks(&sp->docs);
        IndexSpec_Unlock(sp);
        auto &remaining = active->remaining;
        if (remaining.empty() || remaining.back() != pending) remaining.push_back(pending);
        if (active->reuse) {
          // The next acquisition must recheck the live boundary and detach zero blocks.
          active->reuse = false;
          IndexSpec_LockWrite(sp);
          auto *fresh = DocTable_Put(&sp->docs, "new", 3, 1.0, Document_DefaultFlags, nullptr, 0,
                                     DocumentType_Hash);
          const auto row = DocTable_DenseRow(&sp->docs, fresh->id);
          for (size_t i = 0; i < fields; ++i) DocTable_SetDense(&sp->docs, row, i, i + 0.5);
          DMD_Return(fresh);
          IndexSpec_Unlock(sp);
        }
      }
    }
    release(p);
  };
  EXPECT_TRUE(IndexGC_RunCycle(gc, nullptr, nullptr));
  EXPECT_FALSE(capture.locked);
  EXPECT_TRUE(capture.batch.empty());
  EXPECT_EQ(DocTable_DenseEmptyBlocks(docs), 0u);
  if (reuseBetweenBatches) {
    EXPECT_EQ(capture.blocks.size(), 65u);
    EXPECT_EQ(gc->stats.totalCollected - collected, 64 * blockBytes);
    ASSERT_EQ(DocTable_DenseRow(docs, docs->maxDocId), 0u);
    for (size_t i = 0; i < fields; ++i) {
      EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(docs, i), 0), i + 0.5);
    }
  } else {
    EXPECT_TRUE(capture.blocks.empty());
    EXPECT_EQ(capture.remaining, (std::vector<size_t>{65, 1, 0}));
    EXPECT_EQ(gc->stats.totalCollected - collected, (fields + 1) * blockBytes);
  }
}

TEST(DenseIndexingTest, PeriodicGcFreesBlocksOutsideLockInBatches) {
  runPeriodicTrim(false);
}

TEST(DenseIndexingTest, PeriodicGcStopsWhenWriterReusesRemainingBlocks) {
  runPeriodicTrim(true);
}

TEST(DenseIndexingTest, PeriodicTrimDefersWhileSpecIsBusy) {
  RMCK::Context ctx;
  Initialize_KeyspaceNotifications();
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  auto *gc = static_cast<IndexGC *>(spec->gc->gcCtx);
  auto *docs = &spec->docs;
  DocTable_RegisterDense(docs, 0, 1);
  auto *md =
      DocTable_Put(docs, "key", 3, 1.0, Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
  ASSERT_NE(md, nullptr);
  const auto id = md->id;
  DMD_Return(md);
  DMD_Return(DocTable_DeleteById(docs, id));
  ASSERT_EQ(DocTable_DenseEmptyBlocks(docs), 2u);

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
    EXPECT_EQ(DocTable_DenseEmptyBlocks(docs), 2u);
  }
  EXPECT_TRUE(IndexGC_RunCycle(gc, nullptr, nullptr));
  settings = saved;
  EXPECT_EQ(DocTable_DenseEmptyBlocks(docs), 0u);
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
  EXPECT_NE(DocTable_DenseColumn(&loaded->docs, 0), nullptr);
  EXPECT_NE(DocTable_DenseColumn(&loaded->docs, 1), nullptr);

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
  ASSERT_TRUE(addFields(ctx, owner.get(), {"a", "NUMERIC", "DENSE"}));
  constexpr size_t field = 0;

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

TEST(DenseIndexingTest, SkippedPostingLeavesStoredValueIntact) {
  RMCK::Context ctx;
  Initialize_KeyspaceNotifications();
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  ASSERT_TRUE(addFields(ctx, owner.get(), {"a", "NUMERIC", "DENSE"}));
  constexpr size_t field = 0;
  auto *fs = &spec->fields[field];
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "key", "a", "42"));

  // Re-submit the same scalar doc ID. The tree skips it without an indexing error.
  Document doc = {};
  doc.docId = spec->docs.maxDocId;
  DocumentField input = {};
  input.indexAs = INDEXFLD_T_NUMERIC;
  FieldIndexerData data = {};
  data.numeric = 17;
  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, spec);
  RSAddDocumentCtx add = {};
  add.doc = &doc;
  add.spec = spec;
  QueryError error = QueryError_Default();
  const auto row = DocTable_DenseRow(&spec->docs, doc.docId);
  ASSERT_NE(row, SIZE_MAX);
  IndexSpec_LockWrite(spec);
  const int rc = IndexerBulkAdd(&add, &sctx, &input, fs, &data, row, &error);
  IndexSpec_Unlock(spec);
  ASSERT_EQ(rc, 0);
  const auto *column = DocTable_DenseColumn(&spec->docs, field);
  ASSERT_NE(column, nullptr);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(column, row), 42);
}

TEST(DenseIndexingTest, SelectiveBackfillAndFailedAlter) {
  RMCK::Context ctx;
  Initialize_KeyspaceNotifications();
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  auto *docs = &spec->docs;
  ASSERT_TRUE(addFields(ctx, owner.get(), {"a", "NUMERIC"}));
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "first", "a", "1", "b", "6"));
  const auto before = docs->maxDocId;
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "second", "a", "2"));
  const auto skipped = docs->maxDocId;
  const auto bytes = docs->memsize;
  ASSERT_FALSE(addFields(ctx, owner.get(), {"b", "NUMERIC", "DENSE", "bad", "TAG", "DENSE"}));
  EXPECT_EQ(DocTable_DenseMemoryUsage(docs), 0u);
  ASSERT_TRUE(addFields(ctx, owner.get(), {"b", "NUMERIC", "DENSE"}));
  ASSERT_NE(DocTable_DenseColumn(docs, 1), nullptr);
  auto readB = [docs](t_docId id) {
    return DenseNumericColumn_Get(DocTable_DenseColumn(docs, 1), DocTable_DenseRow(docs, id));
  };
  EXPECT_EQ(docs->memsize, bytes);
  EXPECT_TRUE(std::isnan(readB(before)));
  ASSERT_EQ(IndexSpec_UpdateDocForAlter(spec, ctx, RMCK::RString("first"), DocumentType_Hash, 1),
            REDISMODULE_OK);
  ASSERT_GT(docs->maxDocId, skipped);
  EXPECT_DOUBLE_EQ(readB(docs->maxDocId), 6);
  EXPECT_TRUE(DocTable_Exists(docs, skipped));
  EXPECT_TRUE(std::isnan(readB(skipped)));
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "second", "a", "2", "b", "7"));
  EXPECT_DOUBLE_EQ(readB(docs->maxDocId), 7);
}

TEST(DenseIndexingTest, AddColumnToLiveRowsAndTrimBelowPostingThreshold) {
  RMCK::Context ctx;
  Initialize_KeyspaceNotifications();
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  DocTable *docs = &spec->docs;
  constexpr size_t a = 0, b = 2;
  ASSERT_TRUE(addFields(ctx, owner.get(), {"a", "NUMERIC", "DENSE"}));
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "first", "a", "1"));
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "second", "a", "2"));
  const auto second = docs->maxDocId;
  const auto beforePlain = DocTable_DenseMemoryUsage(docs);
  ASSERT_TRUE(addFields(ctx, owner.get(), {"plain", "NUMERIC"}));
  EXPECT_EQ(DocTable_DenseMemoryUsage(docs), beforePlain);
  ASSERT_TRUE(addFields(ctx, owner.get(), {"b", "NUMERIC", "DENSE"}));
  ASSERT_NE(DocTable_DenseColumn(docs, b), nullptr);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(DocTable_DenseColumn(docs, b), 0)));
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "third", "a", "4", "b", "5"));
  const auto third = docs->maxDocId;
  RMCK::ArgvList update(ctx, "first", "a", "6", "b", "7");
  RedisModuleString **args = update;
  RedisModule_Call(ctx, "HSET", "!v", args, static_cast<size_t>(update.size()));
  auto read = [&](size_t field, t_docId id) {
    return DenseNumericColumn_Get(DocTable_DenseColumn(docs, field), DocTable_DenseRow(docs, id));
  };
  EXPECT_DOUBLE_EQ(read(a, docs->maxDocId), 6);
  EXPECT_DOUBLE_EQ(read(b, docs->maxDocId), 7);
  EXPECT_DOUBLE_EQ(read(a, second), 2);
  EXPECT_TRUE(std::isnan(read(b, second)));
  EXPECT_DOUBLE_EQ(read(a, third), 4);
  EXPECT_DOUBLE_EQ(read(b, third), 5);

  for (auto key : {"first", "second", "third"}) {
    ASSERT_TRUE(RS::deleteDocument(ctx, owner.get(), key));
  }
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "next", "a", "2", "b", "3"));
  ASSERT_NE(DocTable_DenseColumn(docs, a), nullptr);
  ASSERT_NE(DocTable_DenseColumn(docs, b), nullptr);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(docs, a), 0), 2);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(docs, b), 0), 3);
  ASSERT_TRUE(RS::deleteDocument(ctx, owner.get(), "next"));
  ASSERT_EQ(DocTable_DenseEmptyBlocks(docs), 3u);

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
  EXPECT_EQ(gc->stats.totalCollected - collected, 3 * blockBytes);
  EXPECT_EQ(bytes - DocTable_DenseMemoryUsage(docs), 3 * blockBytes);
  EXPECT_EQ(DocTable_DenseEmptyBlocks(docs), 0u);
}

}  // namespace
