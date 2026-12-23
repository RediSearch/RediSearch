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
extern "C" {
#include "indexer.h"
}
#include <gtest/gtest.h>
#include <chrono>
#include <cmath>
#include <future>
#include <memory>
#include <string>

namespace {
constexpr size_t width = DENSE_NUMERIC_BLOCK_SIZE;

class DenseNumericColumnsTest : public ::testing::Test {
 protected:
  std::unique_ptr<DenseNumericColumns, decltype(&DenseNumericColumns_Free)> store{
      DenseNumericColumns_New(20), DenseNumericColumns_Free};

  void SetUp() override {
    DenseNumericColumns_Register(store.get(), 19);
    DenseNumericColumns_Register(store.get(), 3);
  }
};

TEST_F(DenseNumericColumnsTest, AllocateOnlyAtBlockBoundaries) {
  EXPECT_EQ(DenseNumericColumns_Size(store.get()), 0u);
  EXPECT_FALSE(DenseNumericColumns_Write(store.get(), 3, 0, 1.0));
  for (size_t i = 0; i < 3 * width; ++i) {
    const size_t before = DenseNumericColumns_MemoryUsage(store.get());
    DenseNumericColumns_AppendMissing(store.get());
    ASSERT_TRUE(DenseNumericColumns_Write(store.get(), 19, i, double(i)));
    EXPECT_EQ(DenseNumericColumns_MemoryUsage(store.get()) > before, i % width == 0);
  }
  EXPECT_EQ(DenseNumericColumns_Size(store.get()), 3 * width);
  EXPECT_EQ(DenseNumericColumns_Trim(store.get()), 0u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DenseNumericColumns_Find(store.get(), 19), width), width);
  EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(DenseNumericColumns_Find(store.get(), 3), width)));
  EXPECT_FALSE(DenseNumericColumns_Write(store.get(), 4, 0, 1.0));
  EXPECT_EQ(DenseNumericColumns_Find(store.get(), 20), nullptr);
}

TEST_F(DenseNumericColumnsTest, ReclaimMultipleTailBlocksWithoutMovingLiveValues) {
  for (size_t i = 0; i < 2 * width + 1; ++i) {
    DenseNumericColumns_AppendMissing(store.get());
    ASSERT_TRUE(DenseNumericColumns_Write(store.get(), 3, i, double(i)));
  }
  const size_t before = DenseNumericColumns_MemoryUsage(store.get());
  for (size_t i = 0; i <= width; ++i) {
    DenseNumericColumns_Erase(store.get(), 0);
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

TEST_F(DenseDocTableTest, GrowOwnersAndColumnsOnDemand) {
  const auto first = put();
  DocTable_SetDense(&docs, 0, 1, 12.5);
  for (size_t row = 1; row <= 3 * width; ++row) {
    const size_t bytes = DocTable_DenseMemoryUsage(&docs);
    ASSERT_EQ(DocTable_DenseRow(&docs, put()), row);
    const auto growth = DocTable_DenseMemoryUsage(&docs) - bytes;
    if (row == 3 * width) {
      // The owner and block directories have room for the fourth value block.
      EXPECT_EQ(growth, 2 * DENSE_NUMERIC_BLOCK_BYTES);
    } else {
      EXPECT_EQ(growth > 0, row % width == 0);
    }
  }
  ASSERT_EQ(DocTable_DenseRow(&docs, first), 0u);
  EXPECT_DOUBLE_EQ(DenseNumericColumn_Get(DocTable_DenseColumn(&docs, 1), 0), 12.5);
  EXPECT_FALSE(DocTable_DenseTrimPending(&docs));
}

TEST_F(DenseDocTableTest, RebuildOnlyWhenEmptyTableChangesSchema) {
  const auto initial = DocTable_DenseMemoryUsage(&docs);
  for (size_t i = 0; i <= 2 * width; ++i) put();
  for (t_docId id = docs.maxDocId; id > 0; --id) erase(id);
  const auto retained = DocTable_DenseMemoryUsage(&docs);
  ASSERT_GT(retained, initial);
  EXPECT_FALSE(DocTable_EnableDense(&docs, 8));
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), retained);

  // Adding even a plain field resets the empty store. Register the full schema again.
  ASSERT_TRUE(DocTable_EnableDense(&docs, 9));
  DocTable_RegisterDense(&docs, 1);
  DocTable_RegisterDense(&docs, 7);
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), initial + sizeof(DenseNumericColumn *));
  EXPECT_FALSE(DocTable_DenseTrimPending(&docs));
  const auto row = DocTable_DenseRow(&docs, put());
  ASSERT_EQ(row, 0u);
  for (auto field : {1, 7}) {
    const auto *column = DocTable_DenseColumn(&docs, field);
    ASSERT_NE(column, nullptr);
    EXPECT_TRUE(std::isnan(DenseNumericColumn_Get(column, row)));
  }
  EXPECT_EQ(DocTable_DenseColumn(&docs, 8), nullptr);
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
  auto *md =
      DocTable_Put(docs, "key", 3, 1.0, Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
  ASSERT_NE(md, nullptr);
  const auto id = md->id;
  DMD_Return(md);
  DMD_Return(DocTable_DeleteById(docs, id));
  ASSERT_TRUE(DocTable_DenseTrimPending(docs));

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

TEST(DenseIndexingTest, SkippedPostingLeavesStoredValueIntact) {
  RMCK::Context ctx;
  Initialize_KeyspaceNotifications();
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  const auto field = RediSearch_CreateNumericField(owner.get(), "a");
  auto *fs = &spec->fields[field];
  fs->options = (FieldSpecOptions)(fs->options | FieldSpec_Dense);
  spec->hasDenseNumeric = true;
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
