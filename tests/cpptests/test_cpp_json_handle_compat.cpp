/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

// Tests for `JSON_GetJsonFromHandleCompat` (json.h).
//
// The flow tests always load a RedisJSON that exports the latest API, so they never reach the
// V7 branch, and they never run on an Active-Active database, where the module value behind a
// key is the CRDT wrapper rather than the JSON root. These tests install a fake RedisJSON
// vtable and store a stand-in wrapper as the key's module value, so a helper that returned the
// module value instead of asking RedisJSON for the root would fail.
//
// The mock, like OSS Redis, does not provide the Enterprise-only
// RedisModule_GetContextFromModuleKey, so a helper that called it would crash here.

#include "gtest/gtest.h"
#include "redismock/redismock.h"
#include "redismock/util.h"

#include "document.h"
#include "indexes.h"
#include "json.h"
#include "search_ctx.h"
#include "spec.h"

#include <cstring>
#include <string>
#include <vector>

namespace {

// Distinct addresses the fake vtable hands out, so each test can tell which path produced the
// returned root.
int kRootByName;
int kRootFromHandle;
int kCrdtWrapper;

struct OpenByNameCall {
  int calls = 0;
  RedisModuleCtx *ctx = nullptr;
  std::string keyName;
  int flags = 0;
};
OpenByNameCall openByName;

int fakeIsJSON(RedisModuleKey *key) {
  return RedisModule_KeyType(key) == REDISMODULE_KEYTYPE_MODULE;
}

RedisJSON fakeOpenKeyWithFlags(RedisModuleCtx *ctx, RedisModuleString *keyName, int flags) {
  ++openByName.calls;
  openByName.ctx = ctx;
  openByName.keyName = RedisModule_StringPtrLen(keyName, nullptr);
  openByName.flags = flags;
  return &kRootByName;
}

RedisJSON fakeGetJsonFromHandle(RedisModuleKey *) {
  return &kRootFromHandle;
}

// The root the document loaders read their fields from. Every field resolves to nothing, so the
// loaders finish without needing the rest of the vtable.
RedisJSON lastGetRoot = nullptr;
JSONResultsIterator fakeGet(RedisJSON root, const char *) {
  lastGetRoot = root;
  return nullptr;
}

// Enough of the path API for FT.CREATE to accept a JSON schema.
int kParsedPath;
JSONPath fakePathParse(const char *, RedisModuleCtx *, RedisModuleString **) {
  return &kParsedPath;
}
void fakePathFree(JSONPath) {}
int fakePathTrue(JSONPath) {
  return 1;
}

RedisJSONAPI makeFakeApi() {
  RedisJSONAPI api = {};
  api.isJSON = fakeIsJSON;
  api.openKeyWithFlags = fakeOpenKeyWithFlags;
  api.getJsonFromHandle = fakeGetJsonFromHandle;
  api.get = fakeGet;
  api.pathParse = fakePathParse;
  api.pathFree = fakePathFree;
  api.pathIsSingle = fakePathTrue;
  api.pathHasDefinedOrder = fakePathTrue;
  return api;
}

// The mock keeps data types for the whole process and refuses a second registration.
RedisModuleType *wrapperType() {
  static RedisModuleType *type = [] {
    RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(nullptr);
    RedisModuleTypeMethods meths = {};
    RedisModuleType *t = RedisModule_CreateDataType(ctx, "crdtwrapr", 0, &meths);
    RedisModule_FreeThreadSafeContext(ctx);
    return t;
  }();
  return type;
}

}  // namespace

class JsonHandleCompatTest : public ::testing::Test {
 protected:
  RedisModuleCtx *ctx = nullptr;
  RedisJSONAPI fakeApi = makeFakeApi();
  RedisJSONAPI *savedApi = nullptr;
  int savedVer = 0;

  void SetUp() override {
    ctx = RedisModule_GetThreadSafeContext(nullptr);
    RMCK::flushdb(ctx);
    openByName = {};
    lastGetRoot = nullptr;
    savedApi = japi;
    savedVer = japi_ver;
    japi = &fakeApi;
  }

  void TearDown() override {
    japi = savedApi;
    japi_ver = savedVer;
    if (ctx) {
      RedisModule_FreeThreadSafeContext(ctx);
      ctx = nullptr;
    }
  }

  // Store `kCrdtWrapper` as the module value of `name`, the way the CRDT module owns the value of
  // a JSON key on an Active-Active database, and return a read handle to it.
  RedisModuleKey *openCrdtJsonKey(const char *name) {
    RedisModuleType *type = wrapperType();
    EXPECT_TRUE(type != nullptr);
    RedisModuleKey *w = RedisModule_OpenKey(ctx, RMCK::RString(name), REDISMODULE_WRITE);
    EXPECT_EQ(RedisModule_ModuleTypeSetValue(w, type, &kCrdtWrapper), REDISMODULE_OK);
    RedisModule_CloseKey(w);
    return RedisModule_OpenKey(ctx, RMCK::RString(name), REDISMODULE_READ);
  }

  IndexSpec *createJsonSpec() {
    static int counter = 0;
    std::string indexName = "compatidx" + std::to_string(++counter);
    QueryError err = QueryError_Default();
    RMCK::ArgvList argv(ctx, std::vector<std::string>{"FT.CREATE", indexName, "ON", "JSON",
                                                      "SCHEMA", "$.title", "AS", "title",
                                                      "TEXT"});
    IndexSpec *spec = Indexes_CreateNewSpec(ctx, argv, argv.size(), &err);
    EXPECT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
    return spec;
  }

  // Load `name`'s schema fields through Document_LoadSchemaFieldJson, as indexing does.
  int loadJson(IndexSpec *spec, const char *name, RedisModuleKey *openKey) {
    RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, spec);
    RedisModuleString *docKey = RedisModule_CreateString(ctx, name, strlen(name));
    Document doc = {0};
    Document_Init(&doc, docKey, 1, DEFAULT_LANGUAGE, DocumentType_Json);
    QueryError status = QueryError_Default();
    int rv = Document_LoadSchemaFieldJson(&doc, &sctx, openKey, &status);
    EXPECT_FALSE(QueryError_HasError(&status)) << QueryError_GetUserError(&status);
    Document_Free(&doc);
    RedisModule_FreeString(ctx, docKey);
    return rv;
  }
};

TEST_F(JsonHandleCompatTest, v7AsksRedisJsonForTheRootByName) {
  japi_ver = 7;
  RedisModuleKey *key = openCrdtJsonKey("doc:1");
  ASSERT_TRUE(key != nullptr);
  ASSERT_EQ(RedisModule_ModuleTypeGetValue(key), &kCrdtWrapper);

  RMCK::RString name("doc:1");
  EXPECT_EQ(JSON_GetJsonFromHandleCompat(ctx, key, name), &kRootByName);
  EXPECT_EQ(openByName.calls, 1);
  EXPECT_EQ(openByName.ctx, ctx);
  EXPECT_EQ(openByName.keyName, "doc:1");
  EXPECT_EQ(openByName.flags, (DOCUMENT_OPEN_KEY_QUERY_FLAGS));
  RedisModule_CloseKey(key);
}

// An async scan's pinned handle is not addressable by name, so the helper must not reopen it.
TEST_F(JsonHandleCompatTest, v7PinnedHandleReturnsTheModuleValue) {
  japi_ver = 7;
  RedisModuleKey *key = openCrdtJsonKey("doc:pinned");
  ASSERT_TRUE(key != nullptr);

  EXPECT_EQ(JSON_GetJsonFromHandleCompat(nullptr, key, nullptr), &kCrdtWrapper);
  EXPECT_EQ(openByName.calls, 0);
  RedisModule_CloseKey(key);
}

TEST_F(JsonHandleCompatTest, v7NonJsonKeyReturnsNullWithoutReopening) {
  japi_ver = 7;
  RMCK::hset(ctx, "doc:hash", "f", "v");
  RedisModuleKey *key = RedisModule_OpenKey(ctx, RMCK::RString("doc:hash"), REDISMODULE_READ);
  ASSERT_TRUE(key != nullptr);

  RMCK::RString name("doc:hash");
  EXPECT_EQ(JSON_GetJsonFromHandleCompat(ctx, key, name), nullptr);
  EXPECT_EQ(openByName.calls, 0);
  RedisModule_CloseKey(key);
}

TEST_F(JsonHandleCompatTest, v8ResolvesTheRootFromTheHandle) {
  japi_ver = 8;
  RedisModuleKey *key = openCrdtJsonKey("doc:2");
  ASSERT_TRUE(key != nullptr);

  RMCK::RString name("doc:2");
  EXPECT_EQ(JSON_GetJsonFromHandleCompat(ctx, key, name), &kRootFromHandle);
  EXPECT_EQ(JSON_GetJsonFromHandleCompat(nullptr, key, nullptr), &kRootFromHandle);
  EXPECT_EQ(openByName.calls, 0);
  RedisModule_CloseKey(key);
}

// The callers decide which V7 path runs, by passing their context and key name or not.

TEST_F(JsonHandleCompatTest, v7JsonLoadWithoutOpenKeyReopensByName) {
  japi_ver = 7;
  IndexSpec *spec = createJsonSpec();
  ASSERT_TRUE(spec != nullptr);
  RedisModuleKey *key = openCrdtJsonKey("doc:load");
  ASSERT_TRUE(key != nullptr);
  RedisModule_CloseKey(key);

  EXPECT_EQ(loadJson(spec, "doc:load", nullptr), REDISMODULE_OK);
  EXPECT_EQ(openByName.calls, 1);
  EXPECT_EQ(openByName.keyName, "doc:load");
  EXPECT_EQ(lastGetRoot, &kRootByName);
}

TEST_F(JsonHandleCompatTest, v7JsonLoadWithPinnedKeyReadsTheModuleValue) {
  japi_ver = 7;
  IndexSpec *spec = createJsonSpec();
  ASSERT_TRUE(spec != nullptr);
  RedisModuleKey *key = openCrdtJsonKey("doc:pinned-load");
  ASSERT_TRUE(key != nullptr);

  EXPECT_EQ(loadJson(spec, "doc:pinned-load", key), REDISMODULE_OK);
  EXPECT_EQ(openByName.calls, 0);
  EXPECT_EQ(lastGetRoot, &kCrdtWrapper);
  RedisModule_CloseKey(key);
}

TEST_F(JsonHandleCompatTest, v7ProbeReopensByName) {
  japi_ver = 7;
  IndexSpec *spec = createJsonSpec();
  ASSERT_TRUE(spec != nullptr);
  RedisModuleKey *key = openCrdtJsonKey("doc:probe");
  ASSERT_TRUE(key != nullptr);

  RMCK::RString name("doc:probe");
  EXPECT_EQ(Document_ProbeFieldsPresent(ctx, spec, key, name, DocumentType_Json, 0,
                                        spec->numFields),
            DOCUMENT_FIELDS_ABSENT);
  EXPECT_EQ(openByName.calls, 1);
  EXPECT_EQ(openByName.keyName, "doc:probe");
  EXPECT_EQ(lastGetRoot, &kRootByName);
  RedisModule_CloseKey(key);
}
