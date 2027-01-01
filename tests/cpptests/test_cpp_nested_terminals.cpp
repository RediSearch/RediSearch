/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

// Saving and restoring a NESTED field's terminals, which a disk index keeps in its SST RDB.

#include "gtest/gtest.h"
#include "common.h"

extern "C" {
#include "compound_field_index_ffi.h"
#include "disk_indexer.h"
#include "document.h"
#include "field_spec.h"
#include "indexer.h"
#include "iterators_ffi.h"
#include "json.h"
#include "search_ctx.h"
#include "search_disk_api.h"
#include "spec.h"

extern RedisSearchDiskAPI *disk;
extern RedisSearchDisk *disk_db;
}

#include "query_eval_ffi.h"
#include "query_test_utils.h"

#include <algorithm>
#include <cstring>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace {

using Terminals = std::vector<std::pair<uint64_t, std::vector<std::string>>>;

class NestedTerminalsRdbTest : public ::testing::Test {
 protected:
  RedisJSONAPI json = {};
  RedisJSONAPI *savedJson = nullptr;
  int savedJsonVersion = 0;
  std::vector<StrongRef> specs;
  IndexSpec *lastSpec = nullptr;
  RedisModuleIO *io = nullptr;

  void SetUp() override {
    savedJson = japi;
    savedJsonVersion = japi_ver;
    // Only paths are parsed: nothing here reads a document.
    json.pathParse = [](const char *path, RedisModuleCtx *, RedisModuleString **) -> JSONPath {
      return new std::string(path);
    };
    json.pathParseNoErrorMsg = [](const char *path) -> JSONPath { return new std::string(path); };
    json.pathFree = [](JSONPath path) { delete static_cast<const std::string *>(path); };
    json.pathIsSingle = [](JSONPath) { return 0; };
    json.pathHasDefinedOrder = [](JSONPath) { return 1; };
    japi = &json;
    japi_ver = 10;
    io = RMCK_CreateRdbIO();
  }

  void TearDown() override {
    for (auto ref : specs) Indexes_RemoveSpecFromGlobals(ref, false);
    RMCK_FreeRdbIO(io);
    japi = savedJson;
    japi_ver = savedJsonVersion;
  }

  // An index with a NESTED field routing on color, then size, to a price.
  FieldSpec *createItems() {
    static int counter = 0;
    std::string name = "nested_terminals_" + std::to_string(++counter);
    std::vector<const char *> argv = {"FT.CREATE",  name.c_str(), "SKIPINITIALSCAN",
                                      "ON",         "JSON",       "SCHEMA",
                                      "$.items[*]", "AS",         "items",
                                      "NESTED",     "3",          "$.color",
                                      "AS",         "color",      "TAG",
                                      "$.size",     "AS",         "size",
                                      "TAG",        "$.price",    "AS",
                                      "price",      "NUMERIC"};
    RMCK::ArgvList args(RSDummyContext, argv.data(), argv.size());
    QueryError err = QueryError_Default();
    IndexSpec *sp = Indexes_CreateNewSpec(RSDummyContext, args, args.size(), &err);
    EXPECT_NE(sp, nullptr) << QueryError_GetUserError(&err);
    QueryError_ClearError(&err);
    if (!sp) return nullptr;
    specs.push_back(IndexSpec_GetStrongRefUnsafe(sp));
    lastSpec = sp;
    return &sp->fields[0];
  }

  static CompoundFieldIndex *compound(FieldSpec *fs) {
    return fs->nestedOpts.compoundIndex;
  }

  // Index one document whose elements are (color, size, price).
  static void index(FieldSpec *fs, t_docId docId,
                    std::vector<std::tuple<std::string, std::string, double>> elements) {
    NestedRows *rows = NestedRows_New(2);
    for (const auto &[color, size, price] : elements) {
      NestedRows_PushTagKey(rows, color.data(), color.size());
      NestedRows_PushTagKey(rows, size.data(), size.size());
      NestedRows_FinishNumeric(rows, price);
    }
    CompoundIndexOutcome outcome{};
    char err[256] = {0};
    EXPECT_TRUE(CompoundFieldIndex_IndexDocument(compound(fs), docId, rows, 0, false, &outcome, err,
                                                 sizeof(err)))
        << err;
    NestedRows_Free(rows);
  }

  // An index with a NESTED field routing on color to a size TAG, its terminals kept on disk.
  FieldSpec *createDiskSizes() {
    static int counter = 0;
    std::string name = "nested_disk_tags_" + std::to_string(++counter);
    std::vector<const char *> argv = {"FT.CREATE",  name.c_str(), "SKIPINITIALSCAN",
                                      "ON",         "JSON",       "SCHEMA",
                                      "$.items[*]", "AS",         "items",
                                      "NESTED",     "2",          "$.color",
                                      "AS",         "color",      "TAG",
                                      "$.size",     "AS",         "size",
                                      "TAG"};
    RMCK::ArgvList args(RSDummyContext, argv.data(), argv.size());
    QueryError err = QueryError_Default();
    IndexSpec *sp = Indexes_CreateNewSpec(RSDummyContext, args, args.size(), &err);
    EXPECT_NE(sp, nullptr) << QueryError_GetUserError(&err);
    QueryError_ClearError(&err);
    if (!sp) return nullptr;
    specs.push_back(IndexSpec_GetStrongRefUnsafe(sp));
    lastSpec = sp;
    FieldSpec *fs = &sp->fields[0];
    // The unit tests run without a disk; only the index's storage is under test.
    char errBuf[256] = {0};
    CompoundFieldIndex *disk =
        CompoundFieldIndex_New(1, NestedTerminalKind_Tag, false, true, errBuf, sizeof(errBuf));
    EXPECT_NE(disk, nullptr) << errBuf;
    CompoundFieldIndex_Free(fs->nestedOpts.compoundIndex);
    fs->nestedOpts.compoundIndex = disk;
    return fs;
  }

  // Stage one document whose elements are (color, size) and apply it, as a committed disk
  // batch does.
  static void stage(FieldSpec *fs, t_docId docId,
                    std::vector<std::pair<std::string, std::string>> elements) {
    NestedRows *rows = NestedRows_New(1);
    for (const auto &[color, size] : elements) {
      NestedRows_PushTagKey(rows, color.data(), color.size());
      NestedRows_FinishTag(rows, size.data(), size.size());
    }
    char err[256] = {0};
    NestedStagedDocument *staged =
        CompoundFieldIndex_StageDocument(compound(fs), docId, rows, err, sizeof(err));
    EXPECT_NE(staged, nullptr) << err;
    if (staged) {
      CompoundIndexOutcome outcome{};
      CompoundFieldIndex_ApplyStaged(compound(fs), staged, &outcome);
      NestedStagedDocument_Free(staged);
    }
    NestedRows_Free(rows);
  }

  static Terminals terminals(FieldSpec *fs) {
    Terminals out;
    CompoundFieldIndex_ForEachTerminalById(
        compound(fs),
        [](void *ctx, uint64_t id, const char *const *keys, const size_t *lens, size_t n) {
          std::vector<std::string> path;
          for (size_t i = 0; i < n; i++) path.emplace_back(keys[i], lens[i]);
          static_cast<Terminals *>(ctx)->emplace_back(id, std::move(path));
        },
        &out);
    return out;
  }

  static void setNextId(FieldSpec *fs, uint64_t next) {
    char err[256] = {0};
    ASSERT_TRUE(CompoundFieldIndex_RestoreNextTerminalId(compound(fs), next, err, sizeof(err)))
        << err;
  }

  // Write terminals as `FieldSpec_RdbSaveNestedTerminals` lays them out, for state no index
  // would save.
  void writeTerminals(const Terminals &saved, uint64_t next) {
    RMCK_SaveUnsigned(io, saved.size());
    for (const auto &[id, path] : saved) {
      RMCK_SaveUnsigned(io, id);
      for (const auto &key : path) RMCK_SaveStringBuffer(io, key.data(), key.size());
    }
    RMCK_SaveUnsigned(io, next);
  }

  int load(FieldSpec *fs) {
    io->read_pos = 0;
    return FieldSpec_RdbLoadNestedTerminals(io, fs);
  }
};

TEST_F(NestedTerminalsRdbTest, TerminalsAndTheNextIdRoundTrip) {
  FieldSpec *source = createItems();
  ASSERT_NE(source, nullptr);
  index(source, 1, {{"red", "m", 1}, {"blue", "s", 2}});
  // A path seen before keeps its terminal; a value with a NUL is kept whole.
  index(source, 2, {{"red", "m", 3}, {std::string("gr\0en", 5), "l", 4}});
  const Terminals expected = {
      {0, {"red", "m"}}, {1, {"blue", "s"}}, {2, {std::string("gr\0en", 5), "l"}}};
  ASSERT_EQ(terminals(source), expected);
  FieldSpec_RdbSaveNestedTerminals(io, source);

  FieldSpec *loaded = createItems();
  ASSERT_NE(loaded, nullptr);
  ASSERT_EQ(load(loaded), REDISMODULE_OK);
  EXPECT_EQ(io->read_pos, io->buffer.size());
  EXPECT_EQ(terminals(loaded), expected);
  EXPECT_EQ(CompoundFieldIndex_NextTerminalId(compound(loaded)), 3u);
  // The next terminal created after the load gets the next id.
  index(loaded, 3, {{"blue", "l", 5}});
  EXPECT_EQ(terminals(loaded).back(), (Terminals::value_type{3, {"blue", "l"}}));
}

TEST_F(NestedTerminalsRdbTest, TheNextIdStaysAboveDroppedTerminals) {
  FieldSpec *source = createItems();
  ASSERT_NE(source, nullptr);
  index(source, 1, {{"red", "m", 1}});
  // As if terminals 1 to 6 had been created and dropped.
  setNextId(source, 7);
  FieldSpec_RdbSaveNestedTerminals(io, source);

  FieldSpec *loaded = createItems();
  ASSERT_NE(loaded, nullptr);
  ASSERT_EQ(load(loaded), REDISMODULE_OK);
  index(loaded, 2, {{"blue", "s", 2}});
  EXPECT_EQ(terminals(loaded), (Terminals{{0, {"red", "m"}}, {7, {"blue", "s"}}}));
}

TEST_F(NestedTerminalsRdbTest, AnEmptyIndexRoundTrips) {
  FieldSpec *source = createItems();
  ASSERT_NE(source, nullptr);
  FieldSpec_RdbSaveNestedTerminals(io, source);
  FieldSpec *loaded = createItems();
  ASSERT_NE(loaded, nullptr);
  ASSERT_EQ(load(loaded), REDISMODULE_OK);
  EXPECT_EQ(CompoundFieldIndex_NumTerminals(compound(loaded)), 0u);
  EXPECT_EQ(CompoundFieldIndex_NextTerminalId(compound(loaded)), 0u);
}

TEST_F(NestedTerminalsRdbTest, ANextIdBelowAnIdInUseFailsTheLoad) {
  writeTerminals({{0, {"red", "m"}}, {1, {"blue", "s"}}}, 1);
  FieldSpec *loaded = createItems();
  ASSERT_NE(loaded, nullptr);
  EXPECT_EQ(load(loaded), REDISMODULE_ERR);
}

TEST_F(NestedTerminalsRdbTest, TheNextIdAfterTheLastIdLoads) {
  writeTerminals({{UINT64_MAX - 1, {"red", "m"}}}, UINT64_MAX);
  FieldSpec *loaded = createItems();
  ASSERT_NE(loaded, nullptr);
  ASSERT_EQ(load(loaded), REDISMODULE_OK);
  EXPECT_EQ(terminals(loaded), (Terminals{{UINT64_MAX - 1, {"red", "m"}}}));
  EXPECT_EQ(CompoundFieldIndex_NextTerminalId(compound(loaded)), UINT64_MAX);
}

TEST_F(NestedTerminalsRdbTest, APathSavedTwiceFailsTheLoad) {
  writeTerminals({{0, {"red", "m"}}, {1, {"red", "m"}}}, 2);
  FieldSpec *loaded = createItems();
  ASSERT_NE(loaded, nullptr);
  EXPECT_EQ(load(loaded), REDISMODULE_ERR);
}

TEST_F(NestedTerminalsRdbTest, AnIdSavedTwiceFailsTheLoad) {
  writeTerminals({{3, {"red", "m"}}, {3, {"blue", "s"}}}, 4);
  FieldSpec *loaded = createItems();
  ASSERT_NE(loaded, nullptr);
  EXPECT_EQ(load(loaded), REDISMODULE_ERR);
}

TEST_F(NestedTerminalsRdbTest, ATruncatedTerminalFailsTheLoad) {
  writeTerminals({{0, {"red", "m"}}}, 1);
  // Cut inside the terminal's second routing value, after its length.
  io->buffer.resize(io->buffer.size() - sizeof(uint64_t) - 1);
  FieldSpec *loaded = createItems();
  ASSERT_NE(loaded, nullptr);
  EXPECT_EQ(load(loaded), REDISMODULE_ERR);
  EXPECT_EQ(CompoundFieldIndex_NumTerminals(compound(loaded)), 0u);
}

// Only an SST RDB of a disk index carries terminals: an in-memory index rebuilds them from the
// keyspace on load.
TEST_F(NestedTerminalsRdbTest, APlainRdbSavesNoTerminals) {
  FieldSpec *source = createItems();
  ASSERT_NE(source, nullptr);
  index(source, 1, {{"red", "m", 1}});
  IndexSpec_RdbSave(io, lastSpec, 0);
  Indexes_RemoveSpecFromGlobals(specs.back(), false);
  specs.pop_back();

  QueryError err = QueryError_Default();
  IndexSpec *loaded = IndexSpec_RdbLoad(io, INDEX_CURRENT_VERSION, false, &err);
  ASSERT_NE(loaded, nullptr) << QueryError_GetUserError(&err);
  EXPECT_EQ(io->read_pos, io->buffer.size());
  EXPECT_EQ(CompoundFieldIndex_NumTerminals(compound(&loaded->fields[0])), 0u);
  EXPECT_EQ(CompoundFieldIndex_NextTerminalId(compound(&loaded->fields[0])), 0u);
  IndexSpec_RdbLoadDiscard(IndexSpec_GetStrongRefUnsafe(loaded));
}

// A disk tag terminal's value counts live only in RAM, so the SST RDB carries them after the
// terminal's path.
TEST_F(NestedTerminalsRdbTest, DiskTagCountsRoundTrip) {
  FieldSpec *source = createDiskSizes();
  ASSERT_NE(source, nullptr);
  ASSERT_TRUE(CompoundFieldIndex_IsOnDisk(compound(source)));
  stage(source, 1, {{"red", "medium"}, {"red", "small"}, {"blue", "small"}});
  RedisModuleIO *beforeSecond = RMCK_CreateRdbIO();
  FieldSpec_RdbSaveNestedTerminals(beforeSecond, source);
  // The second document changes only red's count of medium, so the save carries the counts.
  stage(source, 2, {{"red", "medium"}});
  FieldSpec_RdbSaveNestedTerminals(io, source);
  const std::vector<uint8_t> saved = io->buffer;
  EXPECT_NE(beforeSecond->buffer, saved);
  RMCK_FreeRdbIO(beforeSecond);

  FieldSpec *loaded = createDiskSizes();
  ASSERT_NE(loaded, nullptr);
  ASSERT_EQ(load(loaded), REDISMODULE_OK);
  EXPECT_EQ(io->read_pos, io->buffer.size());
  EXPECT_EQ(terminals(loaded), (Terminals{{0, {"red"}}, {1, {"blue"}}}));
  // The counts are observable only through the next save: it matches the first one exactly.
  RedisModuleIO *resaved = RMCK_CreateRdbIO();
  FieldSpec_RdbSaveNestedTerminals(resaved, loaded);
  EXPECT_EQ(resaved->buffer, saved);
  RMCK_FreeRdbIO(resaved);
}

TEST_F(NestedTerminalsRdbTest, TruncatedDiskTagCountsFailTheLoad) {
  FieldSpec *source = createDiskSizes();
  ASSERT_NE(source, nullptr);
  stage(source, 1, {{"red", "m"}});
  FieldSpec_RdbSaveNestedTerminals(io, source);
  // Drop the next id and the last byte of the counts.
  io->buffer.resize(io->buffer.size() - sizeof(uint64_t) - 1);

  FieldSpec *loaded = createDiskSizes();
  ASSERT_NE(loaded, nullptr);
  EXPECT_EQ(load(loaded), REDISMODULE_ERR);
}

// A NESTED field of an index whose disk is a mock: the disk paths run, with every write and
// reader the disk would see recorded.
class NestedOnDiskTest : public NestedTerminalsRdbTest {
 protected:
  RedisSearchDiskAPI api{};
  RedisSearchDiskAPI *savedDisk = nullptr;
  RedisSearchDisk *savedDb = nullptr;

  // One disk write or reader: the key or terminal, and the values or the estimate.
  struct Tags {
    std::vector<std::string> keys;
    size_t levels = 0;
  };
  static inline std::vector<Tags> taggedWrites;
  static inline std::vector<std::pair<uint64_t, std::vector<double>>> numericWrites;
  static inline std::vector<std::pair<std::string, size_t>> readers;
  static inline bool commits = true;

  void SetUp() override {
    NestedTerminalsRdbTest::SetUp();
    savedDisk = disk;
    savedDb = disk_db;
    disk = &api;
    disk_db = reinterpret_cast<RedisSearchDisk *>(&api);
    taggedWrites.clear();
    numericWrites.clear();
    readers.clear();
    commits = true;
    api.index.createWriteBatch = [](RedisSearchDiskIndexSpec *) {
      return reinterpret_cast<SearchDiskWriteBatchHandle *>(uintptr_t{1});
    };
    api.index.commitWriteBatch = [](SearchDiskWriteBatchHandle *) { return commits; };
    api.index.abortWriteBatch = [](SearchDiskWriteBatchHandle *) {};
    api.index.freeWriteBatch = [](SearchDiskWriteBatchHandle *) {};
    api.docTable.putDocument = [](RedisSearchDiskIndexSpec *, SearchDiskWriteBatchHandle *,
                                  const char *, size_t, float, uint32_t, uint32_t, uint32_t,
                                  uint32_t *oldLen, t_expirationTimePoint, t_docId *oldId,
                                  uint32_t) {
      *oldId = 0;
      *oldLen = 0;
      return t_docId{1};
    };
    api.index.indexTagsWithLengths = [](RedisModuleCtx *, RedisSearchDiskIndexSpec *,
                                        SearchDiskWriteBatchHandle *, const char *const *values,
                                        const size_t *lengths, size_t numValues, t_docId,
                                        t_fieldIndex, size_t levels) {
      Tags write{{}, levels};
      for (size_t i = 0; i < numValues; i++) write.keys.emplace_back(values[i], lengths[i]);
      std::sort(write.keys.begin(), write.keys.end());
      taggedWrites.push_back(std::move(write));
      return true;
    };
    api.index.indexNestedNumerics =
        [](RedisModuleCtx *, RedisSearchDiskIndexSpec *, SearchDiskWriteBatchHandle *,
           const double *values, size_t numValues, t_docId, t_fieldIndex, uint64_t terminalId) {
          numericWrites.emplace_back(terminalId, std::vector<double>(values, values + numValues));
          return true;
        };
    api.index.createQueryView = [](RedisSearchDiskIndexSpec *index) {
      return reinterpret_cast<RedisSearchDiskQueryView *>(index);
    };
    api.index.freeQueryView = [](RedisSearchDiskQueryView *) {};
    api.index.newNestedTagIterator =
        [](RedisSearchDiskIndexSpec *, const RSToken *tok, int, int, t_fieldIndex, size_t, double,
           size_t numDocs, RedisSearchDiskQueryView *, QueryError *) -> QueryIterator * {
      readers.emplace_back(std::string(tok->str, tok->len), numDocs);
      return NewEmptyIterator();
    };
  }

  void TearDown() override {
    // The mock disk owns nothing, so the specs are freed as RAM indexes.
    for (auto ref : specs) static_cast<IndexSpec *>(StrongRef_Get(ref))->diskSpec = nullptr;
    NestedTerminalsRdbTest::TearDown();
    disk = savedDisk;
    disk_db = savedDb;
  }

  // Point the last spec created at the mock disk.
  void onDisk() {
    lastSpec->diskSpec = reinterpret_cast<RedisSearchDiskIndexSpec *>(lastSpec);
  }

  // Index `rows` as the NESTED field `fs` of a new document, through the disk indexer, and
  // return whether it committed.
  bool ingest(FieldSpec *fs, NestedRows *rows) {
    IndexSpec *sp = lastSpec;
    const char *key = "item:1";
    // The key holds the document id once the batch commits.
    RedisModuleKey *k = RedisModule_OpenKey(
        RSDummyContext, RedisModule_CreateString(nullptr, key, strlen(key)), REDISMODULE_WRITE);
    RedisModuleString *v = RedisModule_CreateString(nullptr, "x", 1);
    RedisModule_HashSet(k, REDISMODULE_HASH_CFIELDS, "x", v, nullptr);
    RedisModule_FreeString(nullptr, v);
    RedisModule_CloseKey(k);

    Document doc{};
    Document_Init(&doc, RedisModule_CreateString(nullptr, key, strlen(key)), 1, RS_LANG_ENGLISH,
                  DocumentType_Json);
    doc.flags = DOCUMENT_F_OWNSTRINGS;
    Document_AddFieldC(&doc, "items", "", 0, INDEXFLD_T_NESTED);
    doc.fields[0].schemaIndex = fs->index;
    RSAddDocumentCtx *ctx = NewAddDocumentCtx(sp, &doc);
    EXPECT_NE(ctx, nullptr);
    ctx->stateFlags |= ACTX_F_NOFREEDOC;
    // The preprocessor would move the parsed rows here; the context frees them.
    ctx->fdatas[0].nestedRows = rows;
    RedisSearchCtx search{};
    search.redisCtx = RSDummyContext;
    search.spec = sp;
    DiskIndexer_StageDocument(ctx, &search);
    DiskIndexer_IndexDocument(ctx, &search);
    const bool committed = !(ctx->stateFlags & ACTX_F_ERRORED);
    AddDocumentCtx_Free(ctx);
    Document_Free(&doc);
    return committed;
  }
};

TEST_F(NestedOnDiskTest, IngestWritesEachTagKeyOnceAndCountsItAfterTheCommit) {
  FieldSpec *fs = createDiskSizes();
  ASSERT_NE(fs, nullptr);
  onDisk();
  NestedRows *rows = NestedRows_New(1);
  for (const auto &[color, size] : std::vector<std::pair<std::string, std::string>>{
           {"red", "medium"}, {"red", "medium"}, {"red", "small"}, {"blue", "small"}}) {
    NestedRows_PushTagKey(rows, color.data(), color.size());
    NestedRows_FinishTag(rows, size.data(), size.size());
  }
  const size_t recordsBefore = lastSpec->stats.numRecords;

  ASSERT_TRUE(ingest(fs, rows));

  ASSERT_EQ(taggedWrites.size(), 1u);
  EXPECT_EQ(taggedWrites[0].keys, (std::vector<std::string>{std::string("blue\0small", 10),
                                                            std::string("red\0medium", 10),
                                                            std::string("red\0small", 9)}));
  // A key holds the routing value and the tag: two parts.
  EXPECT_EQ(taggedWrites[0].levels, 2u);
  EXPECT_TRUE(numericWrites.empty());
  // The applier ran: each distinct (path, value) counts one record.
  EXPECT_EQ(lastSpec->stats.numRecords - recordsBefore, 3u);
  EXPECT_EQ(terminals(fs), (Terminals{{0, {"red"}}, {1, {"blue"}}}));
}

TEST_F(NestedOnDiskTest, AFailedCommitCountsNothing) {
  FieldSpec *fs = createDiskSizes();
  ASSERT_NE(fs, nullptr);
  onDisk();
  NestedRows *rows = NestedRows_New(1);
  NestedRows_PushTagKey(rows, "red", 3);
  NestedRows_FinishTag(rows, "small", 5);
  const size_t recordsBefore = lastSpec->stats.numRecords;
  commits = false;

  EXPECT_FALSE(ingest(fs, rows));

  EXPECT_EQ(taggedWrites.size(), 1u);
  EXPECT_EQ(lastSpec->stats.numRecords, recordsBefore);
}

TEST_F(NestedOnDiskTest, IngestWritesNumericValuesUnderTheirTerminal) {
  FieldSpec *fs = createItems();
  ASSERT_NE(fs, nullptr);
  char errBuf[256] = {0};
  CompoundFieldIndex *onDiskIndex =
      CompoundFieldIndex_New(2, NestedTerminalKind_Numeric, false, true, errBuf, sizeof(errBuf));
  ASSERT_NE(onDiskIndex, nullptr) << errBuf;
  CompoundFieldIndex_Free(fs->nestedOpts.compoundIndex);
  fs->nestedOpts.compoundIndex = onDiskIndex;
  onDisk();
  NestedRows *rows = NestedRows_New(2);
  for (const auto &[color, size, price] : std::vector<std::tuple<std::string, std::string, double>>{
           {"red", "m", 1}, {"blue", "s", 2}, {"red", "m", 3}}) {
    NestedRows_PushTagKey(rows, color.data(), color.size());
    NestedRows_PushTagKey(rows, size.data(), size.size());
    NestedRows_FinishNumeric(rows, price);
  }
  const size_t recordsBefore = lastSpec->stats.numRecords;

  ASSERT_TRUE(ingest(fs, rows));

  std::sort(numericWrites.begin(), numericWrites.end());
  EXPECT_EQ(numericWrites,
            (std::vector<std::pair<uint64_t, std::vector<double>>>{{0, {1, 3}}, {1, {2}}}));
  EXPECT_TRUE(taggedWrites.empty());
  // Numeric postings live on disk only.
  EXPECT_EQ(lastSpec->stats.numRecords, recordsBefore);
}

TEST_F(NestedOnDiskTest, QueriesOpenOneDiskReaderPerMatchedValue) {
  FieldSpec *fs = createDiskSizes();
  ASSERT_NE(fs, nullptr);
  stage(fs, 1, {{"red", "medium"}, {"red", "small"}, {"blue", "small"}});
  stage(fs, 2, {{"red", "medium"}});
  onDisk();
  RedisSearchCtx sctx = SEARCH_CTX_STATIC(RSDummyContext, lastSpec);
  QueryError err = QueryError_Default();
  // A disk deployment opens this view for the query; the mock view is the spec itself.
  sctx.diskQueryView = reinterpret_cast<RedisSearchDiskQueryView *>(lastSpec);

  const std::string redMedium("red\0medium", 10), redSmall("red\0small", 9);
  const std::pair<const char *, std::vector<std::pair<std::string, size_t>>> cases[] = {
      // Each reader carries the terminal's count of its value as the estimate.
      {"@items:( @color:{red} @size:{medium} )", {{redMedium, 2}}},
      {"@items:( @color:{red} @size:{sm*} )", {{redSmall, 1}}},
      // No condition on the terminal opens every value red holds.
      {"@items:( @color:{red} )", {{redMedium, 2}, {redSmall, 1}}},
      {"@items:( @color:{red} -@size:{medium} )", {{redSmall, 1}}},
      // A value the terminal never counted opens nothing.
      {"@items:( @color:{red} @size:{large} )", {}},
  };
  for (const auto &[query, expected] : cases) {
    SCOPED_TRACE(query);
    QASTCXX ast(sctx);
    if (!ast.parse(query, 2)) {
      ADD_FAILURE() << ast.getError();
      continue;
    }
    readers.clear();
    iteratorsConfig_init(&ast.config);
    SearchOptionsCXX opts;
    IndexSpec_LockRead(lastSpec);
    QueryIteratorTree *tree = QAST_Iterate(&ast, &opts, &sctx, 0, &err);
    QueryIteratorTree_Free(tree);
    IndexSpec_Unlock(lastSpec);
    std::sort(readers.begin(), readers.end());
    EXPECT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
    EXPECT_EQ(readers, expected);
    QueryError_ClearError(&err);
  }
  sctx.diskQueryView = nullptr;
  SearchCtx_CleanUp(&sctx);
}

}  // namespace
