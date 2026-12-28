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

// The caller knows the document is live. Missing fields still return NaN.
double readValue(const DocTable *docs, size_t field, t_docId id) {
  const auto *store = DocTable_DenseForRead(docs);
  double value = NAN;
  EXPECT_NE(store, nullptr);
  if (store) EXPECT_TRUE(DenseNumericColumns_Read(store, field, id, &value));
  return value;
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
    DocTable_DetachDenseChunks(&docs, batch.get(), 64);
    return DenseNumericBatch_Bytes(batch.get());
  }

  void erase(t_docId id) {
    auto *md = DocTable_DeleteById(&docs, id);
    ASSERT_NE(md, nullptr);
    DMD_Return(md);
  }
};

TEST_F(DenseDocTableTest, ReclaimInteriorChunkWithoutMovingItsNeighbors) {
  for (size_t i = 1; i <= 2 * width; ++i) put();
  DocTable_SetDense(&docs, width - 1, 1, 11);
  DocTable_SetDense(&docs, width, 1, 22);
  DocTable_SetDense(&docs, width, 7, 33);
  DocTable_SetDense(&docs, 2 * width, 7, 44);
  const size_t bytes = DocTable_DenseMemoryUsage(&docs);
  for (size_t i = width; i < 2 * width - 1; ++i) erase(i);
  // Even a live document with no values in any column keeps this chunk alive.
  EXPECT_EQ(trim(), 0u);
  EXPECT_TRUE(std::isnan(readValue(&docs, 1, 2 * width - 1)));
  erase(2 * width - 1);
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), bytes);
  const size_t released = trim();
  EXPECT_GT(released, 2 * blockBytes);
  EXPECT_EQ(DocTable_DenseMemoryUsage(&docs), bytes - released);
  EXPECT_DOUBLE_EQ(readValue(&docs, 1, width - 1), 11);
  EXPECT_DOUBLE_EQ(readValue(&docs, 7, 2 * width), 44);
  double value;
  EXPECT_FALSE(DenseNumericColumns_Read(docs.dense, 1, width, &value));
}

TEST_F(DenseDocTableTest, FallbackWhileFieldExpirationIsActive) {
  auto *doc =
      DocTable_Put(&docs, "key", 3, 1.0, Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
  ASSERT_NE(doc, nullptr);
  DocTable_SetDense(&docs, doc->id, 1, 42);
  FieldExpirations fields = FieldExpirations_Empty();
  FieldExpiration expiration = {1, {123456789, 0}};
  FieldExpirations_Push(&fields, expiration);
  DocTable_UpdateFieldExpiration(&docs, doc, fields);
  EXPECT_EQ(DocTable_DenseForRead(&docs), nullptr);
  DocTable_UpdateFieldExpiration(&docs, doc, FieldExpirations_Empty());
  EXPECT_DOUBLE_EQ(readValue(&docs, 1, doc->id), 42);
  DMD_Return(doc);
}

TEST_F(DenseDocTableTest, FirstRegistrationSeedsSurvivorsAcrossBucketChains) {
  DocTable_Free(&docs);
  docs = NewDocTable(2, 2, false);
  const auto first = put(true);
  const auto deleted = put();
  const auto third = put();
  erase(deleted);
  const auto metadata = docs.memsize;
  DocTable_RegisterDense(&docs, 2, 3);
  EXPECT_EQ(docs.memsize, metadata);
  EXPECT_TRUE(std::isnan(readValue(&docs, 2, first)));
  EXPECT_TRUE(std::isnan(readValue(&docs, 2, third)));
  double value;
  EXPECT_FALSE(DenseNumericColumns_Read(docs.dense, 2, deleted, &value));
  EXPECT_FALSE(DenseNumericColumns_Read(docs.dense, 2, 0, &value));
  EXPECT_FALSE(DenseNumericColumns_Read(docs.dense, 2, third + 1, &value));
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
  ASSERT_NE(DocTable_DenseForRead(&spec->docs), nullptr);

  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "a", "rating", "4.5", "price", "42"));
  auto *docs = &spec->docs;
  const auto original = docs->maxDocId;
  auto read = [&](size_t field, t_docId id) { return readValue(docs, field, id); };
  double value;
  EXPECT_FALSE(DenseNumericColumns_Read(docs->dense, plain, original, &value));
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
  EXPECT_FALSE(DenseNumericColumns_Read(docs->dense, price, original, &value));
  EXPECT_DOUBLE_EQ(read(price, other), 12);
  EXPECT_DOUBLE_EQ(read(price, docs->maxDocId), 7.25);
  EXPECT_DOUBLE_EQ(read(rating, docs->maxDocId), 4.5);
}

TEST(DenseIndexingTest, PeriodicGcFreesBlocksOutsideLockInBatches) {
  RMCK::Context ctx;
  std::unique_ptr<RefManager, decltype(&freeSpec)> owner(createSpec(ctx), freeSpec);
  ASSERT_NE(owner, nullptr);
  auto *spec = get_spec(owner.get());
  auto *docs = &spec->docs;
  auto *gc = static_cast<IndexGC *>(spec->gc->gcCtx);
  DocTable_RegisterDense(docs, 0, 1);
  constexpr size_t chunks = 65;
  struct Capture {
    IndexSpec *spec;
    std::unordered_set<void *> blocks;
    std::vector<size_t> remaining;
    bool locked = false;
  } capture{spec, {}, {}};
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
  std::vector<t_docId> ids;
  // Leave a single ID in each of 65 chunks without building 33,000 documents.
  for (size_t i = 0; i < chunks; ++i) {
    docs->maxDocId = i * width;
    auto key = std::to_string(i);
    auto *md = DocTable_Put(docs, key.data(), key.size(), 1.0, Document_DefaultFlags, nullptr, 0,
                            DocumentType_Hash);
    ids.push_back(md->id);
    DocTable_SetDense(docs, md->id, 0, 17);
    DMD_Return(md);
  }
  RedisModule_Alloc = alloc;
  ASSERT_EQ(capture.blocks.size(), chunks);
  // Advance once more so all 65 chunks are eligible for collection.
  docs->maxDocId = chunks * width;
  DMD_Return(
      DocTable_Put(docs, "tail", 4, 1.0, Document_DefaultFlags, nullptr, 0, DocumentType_Hash));
  for (auto it = ids.rbegin(); it != ids.rend(); ++it) DMD_Return(DocTable_DeleteById(docs, *it));
  ASSERT_EQ(DocTable_DensePendingChunks(docs), chunks);
  const auto before = DocTable_DenseMemoryUsage(docs);
  const auto collected = gc->stats.totalCollected;

  RedisModule_Free = [](void *p) {
    if (active && active->blocks.erase(p)) {
      RedisModule_Alloc = alloc;
      auto *sp = active->spec;
      if (IndexSpec_IsLocked(sp)) {
        active->locked = true;
      } else {
        IndexSpec_LockRead(sp);
        auto pending = DocTable_DensePendingChunks(&sp->docs);
        IndexSpec_Unlock(sp);
        auto &remaining = active->remaining;
        if (remaining.empty() || remaining.back() != pending) remaining.push_back(pending);
      }
    }
    release(p);
  };
  EXPECT_TRUE(IndexGC_RunCycle(gc, nullptr, nullptr));
  EXPECT_FALSE(capture.locked);
  EXPECT_EQ(DocTable_DensePendingChunks(docs), 0u);
  EXPECT_EQ(gc->stats.totalCollected - collected, before - DocTable_DenseMemoryUsage(docs));
  EXPECT_TRUE(capture.blocks.empty());
  EXPECT_EQ(capture.remaining, (std::vector<size_t>{1, 0}));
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
  docs->maxDocId = width - 1;
  DMD_Return(
      DocTable_Put(docs, "tail", 4, 1.0, Document_DefaultFlags, nullptr, 0, DocumentType_Hash));
  DMD_Return(DocTable_DeleteById(docs, id));
  ASSERT_EQ(DocTable_DensePendingChunks(docs), 1u);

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
    EXPECT_EQ(DocTable_DensePendingChunks(docs), 1u);
  }
  EXPECT_TRUE(IndexGC_RunCycle(gc, nullptr, nullptr));
  settings = saved;
  EXPECT_EQ(DocTable_DensePendingChunks(docs), 0u);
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
  EXPECT_NE(DocTable_DenseForRead(&loaded->docs), nullptr);

  // Reload restores the schema. Replay both hashes as a backfill would.
  for (auto key : {"reload:p", "reload:q"}) {
    ASSERT_EQ(IndexSpec_UpdateDoc(loaded.get(), ctx, RMCK::RString(key), DocumentType_Hash, nullptr,
                                  nullptr, 0),
              REDISMODULE_OK);
  }
  const auto *docs = &loaded->docs;
  ASSERT_EQ(docs->size, 3u);  // Two live documents and the reserved ID.
  EXPECT_DOUBLE_EQ(readValue(docs, 0, 1), 3.75);
  EXPECT_TRUE(std::isnan(readValue(docs, 1, 1)));
  EXPECT_DOUBLE_EQ(readValue(docs, 1, 2), 7);
  EXPECT_TRUE(std::isnan(readValue(docs, 0, 2)));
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
  // The numeric tree tests compare this lossy value with decoded postings.
  EXPECT_DOUBLE_EQ(readValue(docs, field, docs->maxDocId), static_cast<double>(1.234567890123f));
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
  IndexSpec_LockWrite(spec);
  const int rc = IndexerBulkAdd(&add, &sctx, &input, fs, &data, &error);
  IndexSpec_Unlock(spec);
  ASSERT_EQ(rc, 0);
  EXPECT_DOUBLE_EQ(readValue(&spec->docs, field, doc.docId), 42);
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
  auto readB = [docs](t_docId id) { return readValue(docs, 1, id); };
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
  EXPECT_TRUE(std::isnan(readValue(docs, b, docs->maxDocId)));
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "third", "a", "4", "b", "5"));
  const auto third = docs->maxDocId;
  RMCK::ArgvList update(ctx, "first", "a", "6", "b", "7");
  RedisModuleString **args = update;
  RedisModule_Call(ctx, "HSET", "!v", args, static_cast<size_t>(update.size()));
  auto read = [&](size_t field, t_docId id) { return readValue(docs, field, id); };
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
  EXPECT_DOUBLE_EQ(readValue(docs, a, docs->maxDocId), 2);
  EXPECT_DOUBLE_EQ(readValue(docs, b, docs->maxDocId), 3);
  ASSERT_TRUE(RS::deleteDocument(ctx, owner.get(), "next"));
  ASSERT_EQ(DocTable_DensePendingChunks(docs), 0u);
  docs->maxDocId = width - 1;
  ASSERT_TRUE(RS::addDocument(ctx, owner.get(), "tail", "a", "8"));
  ASSERT_EQ(DocTable_DensePendingChunks(docs), 1u);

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
  EXPECT_GT(bytes - DocTable_DenseMemoryUsage(docs), 2 * blockBytes);
  EXPECT_EQ(gc->stats.totalCollected - collected, bytes - DocTable_DenseMemoryUsage(docs));
  EXPECT_EQ(DocTable_DensePendingChunks(docs), 0u);
}

}  // namespace
