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
#include "field_spec.h"
#include "json.h"
#include "spec.h"
}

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
    std::vector<const char *> argv = {
        "FT.CREATE", name.c_str(), "ON",      "JSON", "SCHEMA", "$.items[*]", "AS",     "items",
        "NESTED",  "3",          "$.color", "AS",   "color",  "TAG",        "$.size", "AS",
        "size",      "TAG",        "$.price", "AS",   "price",  "NUMERIC"};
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

}  // namespace
