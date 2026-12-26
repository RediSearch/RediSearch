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
#include "redismock/util.h"
#include "doc_id_meta.h"
#include "spec.h"
#include "indexes.h"
#include "common.h"
#include "index_utils.h"

#include <cstring>
#include <tuple>
#include <vector>

extern "C" int DropIndexCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);

class DocIdMetaTest : public ::testing::Test {
 protected:
  static constexpr const char *DOC_ID_META_CLASS_NAME = "D-ID";

  RedisModuleKeyMetaClassId getDocIdMetaClassId() {
    RedisModuleKeyMetaClassId classId = RMCK_GetKeyMetaClassByName(DOC_ID_META_CLASS_NAME);
    EXPECT_GE(classId, 0);
    return classId;
  }

  void SetUp() override {
    // The DocIdMeta RDB save/load callbacks are a disk-mode feature and are only
    // registered when disk mode is (really or simulated) enabled. Simulate it so
    // DocIdMeta_Init registers rdb_save/rdb_load for these tests.
    prevSimulateInFlex = RSGlobalConfig.simulateInFlex;
    RSGlobalConfig.simulateInFlex = true;

    // Get context - MyEnvironment already initialized redismock
    ctx = RedisModule_GetThreadSafeContext(nullptr);
    RMCK::flushdb(ctx);

    // Initialize spec dictionary (creates specDict_g)
    Indexes_Init(ctx);

    ASSERT_TRUE(DocIdMeta_Init(ctx));

    // Create a mock key name for testing
    testKeyName = RedisModule_CreateString(ctx, "testkey", 7);

    // Create the key in the database with an actual value (so it exists for metadata operations)
    RedisModuleKey *key = RedisModule_OpenKey(ctx, testKeyName, REDISMODULE_WRITE);
    RedisModuleString *fieldName = RedisModule_CreateString(ctx, "field", 5);
    RedisModuleString *fieldValue = RedisModule_CreateString(ctx, "value", 5);
    RedisModule_HashSet(key, REDISMODULE_HASH_NONE, fieldName, fieldValue, nullptr);
    RedisModule_FreeString(ctx, fieldName);
    RedisModule_FreeString(ctx, fieldValue);
    RedisModule_CloseKey(key);

    // Create RDB IO context
    rdbIO = RMCK_CreateRdbIO();
  }

  void TearDown() override {
    // Clean up specs from specDict_g
    for (auto *rm : createdSpecs) {
      freeSpec(rm);
    }
    createdSpecs.clear();

    // Clean up KeyMeta storage
    RMCK_ClearKeyMetaStorage();

    if (rdbIO) {
      RMCK_FreeRdbIO(rdbIO);
      rdbIO = nullptr;
    }

    if (testKeyName) {
      RedisModule_FreeString(ctx, testKeyName);
    }
    if (ctx) {
      RedisModule_FreeThreadSafeContext(ctx);
      ctx = nullptr;
    }

    RSGlobalConfig.simulateInFlex = prevSimulateInFlex;
  }

  // Helper: creates a spec in specDict_g with the given name and specId.
  void addTestSpec(const char *name, uint64_t specId) {
    RSIndexOptions opts = {0};
    opts.gcPolicy = GC_POLICY_FORK;
    auto ism = RediSearch_CreateIndex(name, &opts);
    ASSERT_NE(ism, nullptr);

    IndexSpec *spec = get_spec(ism);
    spec->specId = specId;

    SchemaRuleArgs args = {0};
    args.type = "HASH";
    const char *empty_prefix = "";
    args.prefixes = &empty_prefix;
    args.nprefixes = 1;
    QueryError status = QueryError_Default();
    spec->rule = SchemaRule_Create(&args, {ism}, &status);

    Spec_AddToDict(ism);
    createdSpecs.push_back(ism);
  }

  // Helper: create a Redis hash key with a dummy field/value.
  // Returns the RedisModuleString key name (caller must free).
  RedisModuleString *createHashKey(const char *name) {
    RedisModuleString *keyName = RedisModule_CreateStringPrintf(ctx, "%s", name);
    RedisModuleKey *key = RedisModule_OpenKey(ctx, keyName, REDISMODULE_WRITE);
    RedisModuleString *fieldName = RedisModule_CreateString(ctx, "field", 5);
    RedisModuleString *fieldValue = RedisModule_CreateString(ctx, "value", 5);
    RedisModule_HashSet(key, REDISMODULE_HASH_NONE, fieldName, fieldValue, nullptr);
    RedisModule_FreeString(ctx, fieldName);
    RedisModule_FreeString(ctx, fieldValue);
    RedisModule_CloseKey(key);
    return keyName;
  }

  // Helper: get the raw metadata uint64 for a key.
  uint64_t getKeyMeta(RedisModuleString *keyName) {
    RedisModuleKey *key = RedisModule_OpenKey(ctx, keyName, REDISMODULE_READ);
    uint64_t meta = 0;
    EXPECT_EQ(RedisModule_GetKeyMeta(getDocIdMetaClassId(), key, &meta), REDISMODULE_OK);
    EXPECT_NE(meta, 0);
    RedisModule_CloseKey(key);
    return meta;
  }

  // Helper: RDB save. Writes meta to rdbIO buffer.
  void rdbSave(uint64_t meta) {
    RMCK_KeyMetaRdbSave(getDocIdMetaClassId(), rdbIO, &meta);
    EXPECT_EQ(RMCK_IsIOError(rdbIO), 0);
  }

  int currentVersion() {
    return RMCK_GetKeyMetaClassVersion(getDocIdMetaClassId());
  }

  // Helper: RDB load from the current rdbIO buffer as a payload of `encver`. Returns the loaded
  // metadata.
  uint64_t rdbLoadVersion(int encver) {
    rdbIO->read_pos = 0;
    uint64_t loadedMeta = 0;
    int result = RMCK_KeyMetaRdbLoad(getDocIdMetaClassId(), rdbIO, &loadedMeta, encver);
    // RedisModuleKeyMetaLoadFunc returns 1 to attach the loaded meta to the key.
    EXPECT_EQ(result, 1);
    EXPECT_EQ(RMCK_IsIOError(rdbIO), 0);
    EXPECT_NE(loadedMeta, 0);
    return loadedMeta;
  }

  // Helper: RDB load of a payload this build saved.
  uint64_t rdbLoad() {
    return rdbLoadVersion(currentVersion());
  }

  // Helper: write a version-1 payload, (specId, docId) pairs with no length, into rdbIO.
  void writeVersion1Payload(const std::vector<std::pair<uint64_t, uint64_t>> &entries) {
    RedisModule_SaveUnsigned(rdbIO, entries.size());
    for (const auto &[specId, docId] : entries) {
      RedisModule_SaveUnsigned(rdbIO, specId);
      RedisModule_SaveUnsigned(rdbIO, docId);
    }
    EXPECT_EQ(RMCK_IsIOError(rdbIO), 0);
  }

  // Helper: write a version-2 payload, (specId, docId, docLen) triples after a plain entry count,
  // into rdbIO.
  void writeVersion2Payload(const std::vector<std::tuple<uint64_t, uint64_t, uint64_t>> &entries) {
    RedisModule_SaveUnsigned(rdbIO, entries.size());
    for (const auto &[specId, docId, docLen] : entries) {
      RedisModule_SaveUnsigned(rdbIO, specId);
      RedisModule_SaveUnsigned(rdbIO, docId);
      RedisModule_SaveUnsigned(rdbIO, docLen);
    }
    EXPECT_EQ(RMCK_IsIOError(rdbIO), 0);
  }

  // Helper: the n-th value RedisModule_SaveUnsigned wrote to rdbIO. The mock stores each one as 8
  // raw bytes.
  uint64_t savedUnsigned(size_t n) {
    uint64_t value = 0;
    EXPECT_LE((n + 1) * sizeof(value), rdbIO->buffer.size());
    memcpy(&value, rdbIO->buffer.data() + n * sizeof(value), sizeof(value));
    return value;
  }

  // Helper: how many values RedisModule_SaveUnsigned wrote to rdbIO.
  size_t savedUnsignedCount() {
    EXPECT_EQ(rdbIO->buffer.size() % sizeof(uint64_t), 0u);
    return rdbIO->buffer.size() / sizeof(uint64_t);
  }

  // Helper: RDB save, reset, load. Returns the loaded metadata.
  uint64_t rdbSaveAndLoad(uint64_t meta) {
    rdbSave(meta);
    return rdbLoad();
  }

  // Helper: create a new hash key and attach metadata to it. Returns the key name.
  RedisModuleString *createKeyWithMeta(const char *name, uint64_t meta) {
    RedisModuleString *keyName = createHashKey(name);
    RedisModuleKey *key = RedisModule_OpenKey(ctx, keyName, REDISMODULE_WRITE);
    EXPECT_EQ(RedisModule_SetKeyMeta(getDocIdMetaClassId(), key, meta), REDISMODULE_OK);
    RedisModule_CloseKey(key);
    return keyName;
  }

  // Helper: verify a docId can be retrieved for a spec on a key.
  void verifyDocId(RedisModuleString *keyName, uint64_t specId, uint64_t expectedDocId) {
    uint64_t retrieved;
    EXPECT_EQ(DocIdMeta_Get(ctx, keyName, specId, &retrieved), REDISMODULE_OK);
    EXPECT_EQ(retrieved, expectedDocId);
  }

  // Helper: verify a docId is missing for a spec on a key.
  void verifyDocIdMissing(RedisModuleString *keyName, uint64_t specId) {
    uint64_t retrieved;
    EXPECT_EQ(DocIdMeta_Get(ctx, keyName, specId, &retrieved), REDISMODULE_ERR);
  }

  // Helper: verify the docId and document length recorded for a spec on a key.
  void verifyEntry(RedisModuleString *keyName, uint64_t specId, uint64_t expectedDocId,
                   uint32_t expectedDocLen) {
    uint64_t docId;
    uint32_t docLen;
    EXPECT_EQ(DocIdMeta_GetEntry(ctx, keyName, specId, &docId, &docLen), REDISMODULE_OK);
    EXPECT_EQ(docId, expectedDocId);
    EXPECT_EQ(docLen, expectedDocLen);
  }

  // Helper: read the raw metadata uint64 for a key, allowing the KeyMeta
  // reset_value(0) after the last dict entry was removed.
  uint64_t readKeyMetaAllowZero(RedisModuleString *keyName) {
    RedisModuleKey *key = RedisModule_OpenKey(ctx, keyName, REDISMODULE_READ);
    uint64_t meta = 0;
    EXPECT_EQ(RedisModule_GetKeyMeta(getDocIdMetaClassId(), key, &meta), REDISMODULE_OK);
    RedisModule_CloseKey(key);
    return meta;
  }

  bool keyMetaSlotExists(RedisModuleString *keyName) {
    const char *key = RedisModule_StringPtrLen(keyName, nullptr);
    return RMCK_KeyMetaSlotExists(key, getDocIdMetaClassId());
  }

  // Simulates a key loaded clean from storage: only later SetKeyMeta calls mark it dirty again.
  void clearKeyMetaDirty(RedisModuleString *keyName) {
    RMCK_KeyMetaClearDirty(RedisModule_StringPtrLen(keyName, nullptr), getDocIdMetaClassId());
  }

  bool keyMetaIsDirty(RedisModuleString *keyName) {
    return RMCK_KeyMetaIsDirty(RedisModule_StringPtrLen(keyName, nullptr), getDocIdMetaClassId());
  }

  RedisModuleCtx *ctx;
  RedisModuleString *testKeyName;
  RedisModuleIO *rdbIO;
  std::vector<RefManager *> createdSpecs;
  bool prevSimulateInFlex = false;

  // Helper constants for spec IDs and names
  static constexpr uint32_t DOC_LEN = 7;
  static constexpr uint64_t SPEC1_ID = 1;
  static constexpr uint64_t SPEC2_ID = 2;
  static constexpr uint64_t SPEC3_ID = 3;
};

#ifndef ENABLE_ASSERT
TEST(DocIdMetaInitTest, MissingKeyMetaApiReturnsFalse) {
  RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(nullptr);
  auto savedCreateKeyMetaClass = RedisModule_CreateKeyMetaClass;

  RedisModule_CreateKeyMetaClass = nullptr;
  EXPECT_FALSE(DocIdMeta_Init(ctx));

  RedisModule_CreateKeyMetaClass = savedCreateKeyMetaClass;
  RedisModule_FreeThreadSafeContext(ctx);
}
#endif

TEST(DocIdMetaInitTest, GlobalTestEnvironmentRegistersKeyMetaClass) {
  EXPECT_GE(RMCK_GetKeyMetaClassByName("D-ID"), 0);
}

TEST_F(DocIdMetaTest, TestSetAndGetDocId) {
  uint64_t docId = 12345;

  int result = DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, docId, DOC_LEN);
  EXPECT_EQ(result, REDISMODULE_OK);

  uint64_t retrievedDocId;
  result = DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrievedDocId);
  EXPECT_EQ(result, REDISMODULE_OK);
  EXPECT_EQ(retrievedDocId, docId);
}

// After a slot migration the source keeps its index entries for the moved slots until it
// trims them, and keeps answering coordinators that still route those slots to it. Redis
// hides the keys from lookups that don't pass ACCESS_TRIMMED; DocIdMeta_Get must still
// read them, or the query drops every moved document.
TEST_F(DocIdMetaTest, TestGetReadsKeyAwaitingTrim) {
  const uint64_t docId = 4242;
  ASSERT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, docId, DOC_LEN), REDISMODULE_OK);

  RMCK::setKeyTrimmed(ctx, "testkey", true);
  // A lookup without the flag no longer sees the key.
  EXPECT_EQ(RedisModule_OpenKey(ctx, testKeyName, REDISMODULE_READ), nullptr);

  uint64_t retrievedDocId = 0;
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrievedDocId), REDISMODULE_OK);
  EXPECT_EQ(retrievedDocId, docId);
  RMCK::setKeyTrimmed(ctx, "testkey", false);
}

TEST_F(DocIdMetaTest, TestGetNonExistentDocId) {
  // Test getting a docId that doesn't exist
  uint64_t docId;
  int result = DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &docId);
  EXPECT_EQ(result, REDISMODULE_ERR);
}

TEST_F(DocIdMetaTest, TestSetMultipleDocIds) {
  uint64_t docId1 = 111;
  uint64_t docId2 = 222;
  uint64_t docId3 = 333;

  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, docId1, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, docId2, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC3_ID, docId3, DOC_LEN), REDISMODULE_OK);

  uint64_t retrieved;
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrieved), REDISMODULE_OK);
  EXPECT_EQ(retrieved, docId1);

  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC2_ID, &retrieved), REDISMODULE_OK);
  EXPECT_EQ(retrieved, docId2);

  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC3_ID, &retrieved), REDISMODULE_OK);
  EXPECT_EQ(retrieved, docId3);

  // Test that unset specs return error
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, 999, &retrieved), REDISMODULE_ERR);
}

TEST_F(DocIdMetaTest, TestOverwriteDocId) {
  uint64_t originalDocId = 111;
  uint64_t newDocId = 222;

  // Set original value
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, originalDocId, DOC_LEN), REDISMODULE_OK);

  uint64_t retrieved;
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrieved), REDISMODULE_OK);
  EXPECT_EQ(retrieved, originalDocId);

  // Overwrite with new value
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, newDocId, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrieved), REDISMODULE_OK);
  EXPECT_EQ(retrieved, newDocId);
}

TEST_F(DocIdMetaTest, TestDeleteDocId) {
  uint64_t docId = 555;

  // Set a value first
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, docId, DOC_LEN), REDISMODULE_OK);

  uint64_t retrieved;
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrieved), REDISMODULE_OK);
  EXPECT_EQ(retrieved, docId);

  int result = DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID);
  EXPECT_EQ(result, REDISMODULE_OK);

  // Should now return error when trying to get
  result = DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrieved);
  EXPECT_EQ(result, REDISMODULE_ERR);
}

TEST_F(DocIdMetaTest, TestDeleteNonExistentDocId) {
  int result = DocIdMeta_Delete(ctx, testKeyName, 999);
  EXPECT_EQ(result, REDISMODULE_ERR);
}

TEST_F(DocIdMetaTest, TestDeleteOnlyRemovesRequestedSpec) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);

  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID), REDISMODULE_OK);
  verifyDocIdMissing(testKeyName, SPEC1_ID);
  verifyDocId(testKeyName, SPEC2_ID, 2002);
}

TEST_F(DocIdMetaTest, TestSetAfterDeleteRecreatesEntry) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 3003, DOC_LEN), REDISMODULE_OK);

  verifyDocId(testKeyName, SPEC1_ID, 3003);
}

TEST_F(DocIdMetaTest, TestMultipleKeys) {
  // Test that different keys maintain separate docId maps
  RedisModuleString *keyName1 = createHashKey("testkey1");
  RedisModuleString *keyName2 = createHashKey("testkey2");

  // Set different values for the same spec on different keys
  EXPECT_EQ(DocIdMeta_Set(ctx, keyName1, SPEC1_ID, 111, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, keyName2, SPEC1_ID, 222, DOC_LEN), REDISMODULE_OK);

  // Verify they're independent
  verifyDocId(keyName1, SPEC1_ID, 111);
  verifyDocId(keyName2, SPEC1_ID, 222);

  RedisModule_FreeString(ctx, keyName1);
  RedisModule_FreeString(ctx, keyName2);
}

TEST_F(DocIdMetaTest, TestEdgeCases) {
  // Test with docId = 1 (minimum valid docId since 0 is DOCID_META_INVALID)
  uint64_t minValidDocId = 1;
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, minValidDocId, DOC_LEN), REDISMODULE_OK);

  uint64_t retrieved;
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrieved), REDISMODULE_OK);
  EXPECT_EQ(retrieved, minValidDocId);

  // Test with maximum uint64_t value
  uint64_t maxDocId = UINT64_MAX;
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, maxDocId, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC2_ID, &retrieved), REDISMODULE_OK);
  EXPECT_EQ(retrieved, maxDocId);
}

TEST_F(DocIdMetaTest, TestDeleteAndReget) {
  // Test that getting from an unset spec returns ERR
  uint64_t retrieved;
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrieved), REDISMODULE_ERR);

  // Set a valid docId and then delete it to test missing-entry behavior
  uint64_t validDocId = 42;
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, validDocId, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrieved), REDISMODULE_OK);
  EXPECT_EQ(retrieved, validDocId);

  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrieved), REDISMODULE_ERR);
}

TEST_F(DocIdMetaTest, TestRenameCallbackIsNotRegistered) {
  EXPECT_FALSE(RMCK_KeyMetaHasRename(getDocIdMetaClassId()));
}

TEST_F(DocIdMetaTest, TestPruneDeletedSpecsKeepsLiveEntries) {
  addTestSpec("idx_live", SPEC1_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);

  EXPECT_EQ(DocIdMeta_PruneDeletedSpecs(ctx, testKeyName), REDISMODULE_OK);

  EXPECT_NE(readKeyMetaAllowZero(testKeyName), 0u);
  verifyDocId(testKeyName, SPEC1_ID, 1001);
  verifyDocIdMissing(testKeyName, SPEC2_ID);
}

TEST_F(DocIdMetaTest, TestPruneDeletedSpecsResetsMetaWhenAllEntriesAreStale) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_NE(readKeyMetaAllowZero(testKeyName), 0u);

  EXPECT_EQ(DocIdMeta_PruneDeletedSpecs(ctx, testKeyName), REDISMODULE_OK);

  EXPECT_TRUE(keyMetaSlotExists(testKeyName));
  EXPECT_EQ(readKeyMetaAllowZero(testKeyName), 0u);
  verifyDocIdMissing(testKeyName, SPEC1_ID);
}

TEST_F(DocIdMetaTest, TestRenameToPrunesDeletedSpecEntries) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_NE(readKeyMetaAllowZero(testKeyName), 0u);

  RedisModuleString *fromKey = createHashKey("oldkey");
  Indexes_ReplaceMatchingWithSchemaRules(ctx, fromKey, testKeyName);

  EXPECT_TRUE(keyMetaSlotExists(testKeyName));
  EXPECT_EQ(readKeyMetaAllowZero(testKeyName), 0u);

  RedisModule_FreeString(ctx, fromKey);
}

// Deleting the last entry must reset the KeyMeta value and free the now-empty
// per-key dict. The Redis module API leaves the KeyMeta slot attached with
// reset_value(0), so freeing without resetting would leave a dangling pointer
// for the free callback to double-free at key deletion.
TEST_F(DocIdMetaTest, TestDeleteLastEntryResetsMetaValue) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_TRUE(keyMetaSlotExists(testKeyName));
  EXPECT_NE(readKeyMetaAllowZero(testKeyName), 0u);

  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID), REDISMODULE_OK);
  verifyDocIdMissing(testKeyName, SPEC1_ID);
  // The per-key dict was the last holder of an entry, so the slot is reset.
  EXPECT_TRUE(keyMetaSlotExists(testKeyName));
  EXPECT_EQ(readKeyMetaAllowZero(testKeyName), 0u);
}

// Deleting a non-last entry must keep the dict attached (other specs still use
// it), so the remaining entry is still resolvable.
TEST_F(DocIdMetaTest, TestDeleteNonLastEntryKeepsMeta) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);

  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID), REDISMODULE_OK);
  // Dict still holds SPEC2, so it stays attached.
  EXPECT_NE(readKeyMetaAllowZero(testKeyName), 0u);
  verifyDocIdMissing(testKeyName, SPEC1_ID);
  verifyDocId(testKeyName, SPEC2_ID, 2002);

  // Removing the last remaining entry now resets the slot.
  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC2_ID), REDISMODULE_OK);
  EXPECT_TRUE(keyMetaSlotExists(testKeyName));
  EXPECT_EQ(readKeyMetaAllowZero(testKeyName), 0u);
}

// After the metadata value is reset, a subsequent Set must transparently
// recreate the per-key dict.
TEST_F(DocIdMetaTest, TestSetAfterLastDeleteRecreatesDict) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID), REDISMODULE_OK);
  EXPECT_TRUE(keyMetaSlotExists(testKeyName));
  EXPECT_EQ(readKeyMetaAllowZero(testKeyName), 0u);

  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 3003, DOC_LEN), REDISMODULE_OK);
  EXPECT_NE(readKeyMetaAllowZero(testKeyName), 0u);
  verifyDocId(testKeyName, SPEC1_ID, 3003);
}

// The per-key dict is edited in place once attached. Every such edit must still be reported
// through SetKeyMeta, or a server that persists key metadata keeps the old doc ids.
TEST_F(DocIdMetaTest, TestOverwriteOfAttachedDictMarksMetaChanged) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  clearKeyMetaDirty(testKeyName);

  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1002, DOC_LEN), REDISMODULE_OK);
  EXPECT_TRUE(keyMetaIsDirty(testKeyName));
  verifyDocId(testKeyName, SPEC1_ID, 1002);
}

TEST_F(DocIdMetaTest, TestAddingSpecToAttachedDictMarksMetaChanged) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  clearKeyMetaDirty(testKeyName);

  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);
  EXPECT_TRUE(keyMetaIsDirty(testKeyName));
}

TEST_F(DocIdMetaTest, TestDeleteNonLastEntryMarksMetaChanged) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);
  clearKeyMetaDirty(testKeyName);

  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID), REDISMODULE_OK);
  EXPECT_TRUE(keyMetaIsDirty(testKeyName));
  verifyDocId(testKeyName, SPEC2_ID, 2002);
}

TEST_F(DocIdMetaTest, TestDeleteOfMissingSpecLeavesMetaClean) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  clearKeyMetaDirty(testKeyName);

  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC2_ID), REDISMODULE_ERR);
  EXPECT_FALSE(keyMetaIsDirty(testKeyName));
}

TEST_F(DocIdMetaTest, TestPruneKeepingLiveEntriesMarksMetaChanged) {
  addTestSpec("idx_live", SPEC1_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);
  clearKeyMetaDirty(testKeyName);

  EXPECT_EQ(DocIdMeta_PruneDeletedSpecs(ctx, testKeyName), REDISMODULE_OK);
  EXPECT_TRUE(keyMetaIsDirty(testKeyName));
  verifyDocId(testKeyName, SPEC1_ID, 1001);
}

TEST_F(DocIdMetaTest, TestPruneWithNothingStaleLeavesMetaClean) {
  addTestSpec("idx_live", SPEC1_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  clearKeyMetaDirty(testKeyName);

  EXPECT_EQ(DocIdMeta_PruneDeletedSpecs(ctx, testKeyName), REDISMODULE_OK);
  EXPECT_FALSE(keyMetaIsDirty(testKeyName));
}

TEST_F(DocIdMetaTest, TestClearKeyMetaStoragePreservesClassRegistration) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_NE(readKeyMetaAllowZero(testKeyName), 0u);

  RMCK_ClearKeyMetaStorage();

  EXPECT_FALSE(keyMetaSlotExists(testKeyName));
  EXPECT_EQ(readKeyMetaAllowZero(testKeyName), 0u);
  EXPECT_EQ(RMCK_GetKeyMetaClassByName(DOC_ID_META_CLASS_NAME), getDocIdMetaClassId());
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 2002, DOC_LEN), REDISMODULE_OK);
  verifyDocId(testKeyName, SPEC1_ID, 2002);
}

TEST_F(DocIdMetaTest, TestFlushDbClearsKeyMeta) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_NE(readKeyMetaAllowZero(testKeyName), 0u);

  RMCK::flushdb(ctx);

  EXPECT_FALSE(keyMetaSlotExists(testKeyName));
  EXPECT_EQ(readKeyMetaAllowZero(testKeyName), 0u);
}

TEST_F(DocIdMetaTest, TestDropIndexKeepDocsPrunesMetaWhenFreeingSynchronously) {
  struct FreeResourcesThreadGuard {
    explicit FreeResourcesThreadGuard(bool value) : old(RSGlobalConfig.freeResourcesThread) {
      RSGlobalConfig.freeResourcesThread = value;
    }
    ~FreeResourcesThreadGuard() {
      RSGlobalConfig.freeResourcesThread = old;
    }
    bool old;
  } freeResourcesThreadGuard(false);

  RMCK::ArgvList createArgs(ctx, "FT.CREATE", "idx_sync_drop", "ON", "HASH", "SKIPINITIALSCAN",
                            "SCHEMA", "field", "TEXT");
  QueryError status = QueryError_Default();
  IndexSpec *spec = Indexes_CreateNewSpec(ctx, createArgs, createArgs.size(), &status);
  ASSERT_NE(spec, nullptr) << QueryError_GetDisplayableError(&status, true);

  RedisModuleString *keyName = createHashKey("doc_sync_drop");
  EXPECT_EQ(DocIdMeta_Set(ctx, keyName, spec->specId, 1, DOC_LEN), REDISMODULE_OK);
  RSDocumentMetadata *dmd = DocTable_Put(&spec->docs, "doc_sync_drop", 13, 1.0,
                                         Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
  ASSERT_NE(dmd, nullptr);
  DMD_Return(dmd);
  EXPECT_NE(readKeyMetaAllowZero(keyName), 0u);

  RMCK::ArgvList dropArgs(ctx, "FT.DROPINDEX", "idx_sync_drop");
  EXPECT_EQ(DropIndexCommand(ctx, dropArgs, dropArgs.size()), REDISMODULE_OK);

  EXPECT_EQ(readKeyMetaAllowZero(keyName), 0u);

  RedisModule_FreeString(ctx, keyName);
}

TEST_F(DocIdMetaTest, TestDropIndexKeepDocsPrunesMetaWhenFreeingAsynchronously) {
  struct FreeResourcesThreadGuard {
    explicit FreeResourcesThreadGuard(bool value) : old(RSGlobalConfig.freeResourcesThread) {
      RSGlobalConfig.freeResourcesThread = value;
    }
    ~FreeResourcesThreadGuard() {
      RSGlobalConfig.freeResourcesThread = old;
    }
    bool old;
  } freeResourcesThreadGuard(true);

  RMCK::ArgvList createArgs(ctx, "FT.CREATE", "idx_async_drop", "ON", "HASH", "SKIPINITIALSCAN",
                            "SCHEMA", "field", "TEXT");
  QueryError status = QueryError_Default();
  IndexSpec *spec = Indexes_CreateNewSpec(ctx, createArgs, createArgs.size(), &status);
  ASSERT_NE(spec, nullptr) << QueryError_GetDisplayableError(&status, true);

  RedisModuleString *keyName = createHashKey("doc_async_drop");
  EXPECT_EQ(DocIdMeta_Set(ctx, keyName, spec->specId, 1, DOC_LEN), REDISMODULE_OK);
  RSDocumentMetadata *dmd = DocTable_Put(&spec->docs, "doc_async_drop", 14, 1.0,
                                         Document_DefaultFlags, nullptr, 0, DocumentType_Hash);
  ASSERT_NE(dmd, nullptr);
  DMD_Return(dmd);
  EXPECT_NE(readKeyMetaAllowZero(keyName), 0u);

  RMCK::ArgvList dropArgs(ctx, "FT.DROPINDEX", "idx_async_drop");
  EXPECT_EQ(DropIndexCommand(ctx, dropArgs, dropArgs.size()), REDISMODULE_OK);

  ASSERT_TRUE(RS::WaitForCondition([]() { return CleanInProgressOrPending() == 0; }, 5, 1000));
  EXPECT_EQ(readKeyMetaAllowZero(keyName), 0u);

  RedisModule_FreeString(ctx, keyName);
}

// Simple test to check if basic setup works
TEST_F(DocIdMetaTest, TestBasicSetup) {
  // Just verify that the test setup doesn't crash
  EXPECT_NE(ctx, nullptr);
  EXPECT_NE(testKeyName, nullptr);
}

TEST_F(DocIdMetaTest, TestBasicRdbSaveLoad) {
  // Create specs in specDict_g so RDB save/load doesn't filter them out
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);
  addTestSpec("spec3", SPEC3_ID);

  // Set up some docId metadata
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 12345, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 67890, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC3_ID, 11111, DOC_LEN), REDISMODULE_OK);

  // RDB round-trip
  uint64_t meta = getKeyMeta(testKeyName);
  uint64_t loadedMeta = rdbSaveAndLoad(meta);
  RedisModuleString *newKeyName = createKeyWithMeta("newkey", loadedMeta);

  // Verify loaded data
  verifyDocId(newKeyName, SPEC1_ID, 12345);
  verifyDocId(newKeyName, SPEC2_ID, 67890);
  verifyDocId(newKeyName, SPEC3_ID, 11111);
  verifyDocIdMissing(newKeyName, 999);

  RedisModule_FreeString(ctx, newKeyName);
}

TEST_F(DocIdMetaTest, TestEmptyMetaRdbSaveLoad) {
  // Test saving/loading when there's no metadata
  uint64_t meta = 0;

  // Call RDB save with empty meta (should return early without writing anything)
  RMCK_KeyMetaRdbSave(getDocIdMetaClassId(), rdbIO, &meta);
  EXPECT_EQ(RMCK_IsIOError(rdbIO), 0);

  // Since nothing was saved, we can't test loading empty meta directly
  // Instead, test that we can handle the case where no data is available
  uint64_t retrieved;
  EXPECT_EQ(DocIdMeta_Get(ctx, testKeyName, SPEC1_ID, &retrieved), REDISMODULE_ERR);
}

TEST_F(DocIdMetaTest, TestMultipleSpecsRdbSaveLoad) {
  // Create specs in specDict_g
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);
  addTestSpec("spec3", SPEC3_ID);
  addTestSpec("spec4", 4);

  // Test with multiple specs: (specId, docId)
  struct SpecEntry {
    uint64_t specId;
    uint64_t docId;
  };
  std::vector<SpecEntry> specs = {
      {SPEC1_ID, 1001},
      {SPEC2_ID, 2002},
      {SPEC3_ID, 3003},
      {4, 4004},
  };

  for (const auto &spec : specs) {
    EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, spec.specId, spec.docId, DOC_LEN), REDISMODULE_OK);
  }

  // RDB round-trip
  uint64_t meta = getKeyMeta(testKeyName);
  uint64_t loadedMeta = rdbSaveAndLoad(meta);
  RedisModuleString *newKeyName = createKeyWithMeta("largekey", loadedMeta);

  for (const auto &spec : specs) {
    verifyDocId(newKeyName, spec.specId, spec.docId);
  }
  verifyDocIdMissing(newKeyName, 999);

  RedisModule_FreeString(ctx, newKeyName);
}

TEST_F(DocIdMetaTest, TestMaxValueRdbSaveLoad) {
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);

  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, UINT64_MAX, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 1, DOC_LEN), REDISMODULE_OK);

  // RDB round-trip
  uint64_t meta = getKeyMeta(testKeyName);
  uint64_t loadedMeta = rdbSaveAndLoad(meta);
  RedisModuleString *newKeyName = createKeyWithMeta("maxkey", loadedMeta);

  verifyDocId(newKeyName, SPEC1_ID, UINT64_MAX);
  verifyDocId(newKeyName, SPEC2_ID, 1);

  RedisModule_FreeString(ctx, newKeyName);
}

TEST_F(DocIdMetaTest, TestSingleElementRdbSaveLoad) {
  addTestSpec("spec1", SPEC1_ID);

  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 99999, DOC_LEN), REDISMODULE_OK);

  // RDB round-trip
  uint64_t meta = getKeyMeta(testKeyName);
  uint64_t loadedMeta = rdbSaveAndLoad(meta);
  RedisModuleString *newKeyName = createKeyWithMeta("singlekey", loadedMeta);

  verifyDocId(newKeyName, SPEC1_ID, 99999);
  verifyDocIdMissing(newKeyName, SPEC2_ID);
  verifyDocIdMissing(newKeyName, SPEC3_ID);

  RedisModule_FreeString(ctx, newKeyName);
}

///////////////////////////////////////////////////////////////////////////////////////////////
// RDB save/load filtering tests (specs not in specDict_g are skipped)
///////////////////////////////////////////////////////////////////////////////////////////////

TEST_F(DocIdMetaTest, TestRdbLoadSkipsRemovedSpecEntries) {
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);
  addTestSpec("spec3", SPEC3_ID);

  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC3_ID, 3003, DOC_LEN), REDISMODULE_OK);

  // Save to RDB while all 3 specs are live
  rdbSave(getKeyMeta(testKeyName));

  // Remove SPEC2 from specDict_g (simulates index drop)
  freeSpec(createdSpecs[1]);
  createdSpecs.erase(createdSpecs.begin() + 1);

  // Load from RDB — SPEC2_ID entry should be skipped
  uint64_t loadedMeta = rdbLoad();
  RedisModuleString *newKeyName = createKeyWithMeta("stalekey", loadedMeta);

  verifyDocId(newKeyName, SPEC1_ID, 1001);
  verifyDocIdMissing(newKeyName, SPEC2_ID);
  verifyDocId(newKeyName, SPEC3_ID, 3003);

  RedisModule_FreeString(ctx, newKeyName);
}

TEST_F(DocIdMetaTest, TestRdbSaveSkipsRemovedSpecEntries) {
  // Create only SPEC1 and SPEC3 in specDict_g (SPEC2 is "dropped")
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec3", SPEC3_ID);

  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC3_ID, 3003, DOC_LEN), REDISMODULE_OK);

  // RDB round-trip — should skip SPEC2_ID (not in specIdDict_g)
  uint64_t loadedMeta = rdbSaveAndLoad(getKeyMeta(testKeyName));
  RedisModuleString *newKeyName = createKeyWithMeta("savekey", loadedMeta);

  verifyDocId(newKeyName, SPEC1_ID, 1001);
  verifyDocIdMissing(newKeyName, SPEC2_ID);
  verifyDocId(newKeyName, SPEC3_ID, 3003);

  RedisModule_FreeString(ctx, newKeyName);
}

TEST_F(DocIdMetaTest, TestRdbSaveAllRemoved_SavesNothing) {
  // No specs in specIdDict_g — all entries are considered stale
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);

  // Save to RDB — all entries are stale, should save nothing
  rdbSave(getKeyMeta(testKeyName));
  // Nothing was written, so we can't call rdbLoad — just verify no crash.
}

TEST_F(DocIdMetaTest, TestRdbSaveSkipsDeletedEntries) {
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);
  addTestSpec("spec3", SPEC3_ID);

  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC3_ID, 3003, DOC_LEN), REDISMODULE_OK);

  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC2_ID), REDISMODULE_OK);
  verifyDocIdMissing(testKeyName, SPEC2_ID);

  // RDB round-trip — should skip SPEC2 (deleted)
  uint64_t loadedMeta = rdbSaveAndLoad(getKeyMeta(testKeyName));
  RedisModuleString *newKeyName = createKeyWithMeta("deletedkey", loadedMeta);

  verifyDocId(newKeyName, SPEC1_ID, 1001);
  verifyDocIdMissing(newKeyName, SPEC2_ID);
  verifyDocId(newKeyName, SPEC3_ID, 3003);

  RedisModule_FreeString(ctx, newKeyName);
}

// When persistence is in progress at load time, the load callback must still
// consume every byte that the save callback wrote, so that the key-meta
// framework's trailing EOF marker stays aligned. The callback is expected to
// return SKIP (0) and leave the output meta untouched (0).
TEST_F(DocIdMetaTest, TestRdbLoadDuringPersistenceConsumesBytesAndSkips) {
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);

  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);

  // Save while persistence is NOT in progress, so bytes are actually written.
  rdbSave(getKeyMeta(testKeyName));
  const size_t bytesWritten = rdbIO->buffer.size();
  EXPECT_GT(bytesWritten, 0u);

  // Simulate persistence in progress during the load.
  DocIdMeta_SetForgetDocIdMetadata(true);

  rdbIO->read_pos = 0;
  uint64_t loadedMeta = 0xDEADBEEF;  // sentinel; load must overwrite to 0
  int result = RMCK_KeyMetaRdbLoad(getDocIdMetaClassId(), rdbIO, &loadedMeta, currentVersion());

  DocIdMeta_SetForgetDocIdMetadata(false);

  // Return value is SKIP (0): do not attach the meta to the key.
  EXPECT_EQ(result, 0);
  // Meta is not filled.
  EXPECT_EQ(loadedMeta, 0u);
  // No I/O error occurred and exactly all the saved bytes were consumed.
  EXPECT_EQ(RMCK_IsIOError(rdbIO), 0);
  EXPECT_EQ(rdbIO->read_pos, bytesWritten);
}

///////////////////////////////////////////////////////////////////////////////////////////////
// Document length: stored with the docId, persisted from version 2 on
///////////////////////////////////////////////////////////////////////////////////////////////

TEST_F(DocIdMetaTest, TestGetEntryReturnsDocLen) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 42), REDISMODULE_OK);
  verifyEntry(testKeyName, SPEC1_ID, 1001, 42);
  verifyDocId(testKeyName, SPEC1_ID, 1001);
}

TEST_F(DocIdMetaTest, TestOverwriteReplacesDocLen) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 3), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1002, 9), REDISMODULE_OK);
  verifyEntry(testKeyName, SPEC1_ID, 1002, 9);
}

TEST_F(DocIdMetaTest, TestGetEntryWithOpenKeyReturnsDocLen) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 42), REDISMODULE_OK);
  RedisModuleKey *key = RedisModule_OpenKey(ctx, testKeyName, REDISMODULE_READ);
  uint64_t docId;
  uint32_t docLen;
  EXPECT_EQ(DocIdMeta_GetEntryWithOpenKey(key, SPEC1_ID, &docId, &docLen), REDISMODULE_OK);
  EXPECT_EQ(docId, 1001u);
  EXPECT_EQ(docLen, 42u);
  EXPECT_EQ(DocIdMeta_GetEntryWithOpenKey(key, SPEC2_ID, &docId, &docLen), REDISMODULE_ERR);
  RedisModule_CloseKey(key);
}

TEST_F(DocIdMetaTest, TestRdbRoundTripPreservesDocLen) {
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 3), REDISMODULE_OK);
  // An entry loaded from a version-1 payload stays unknown through later saves.
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOCID_META_DOCLEN_UNKNOWN),
            REDISMODULE_OK);

  uint64_t loadedMeta = rdbSaveAndLoad(getKeyMeta(testKeyName));
  RedisModuleString *newKeyName = createKeyWithMeta("lenkey", loadedMeta);

  verifyEntry(newKeyName, SPEC1_ID, 1001, 3);
  verifyEntry(newKeyName, SPEC2_ID, 2002, DOCID_META_DOCLEN_UNKNOWN);

  RedisModule_FreeString(ctx, newKeyName);
}

TEST_F(DocIdMetaTest, TestRdbLoadVersion1PayloadLeavesDocLenUnknown) {
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);
  writeVersion1Payload({{SPEC1_ID, 1001}, {SPEC2_ID, 2002}});

  uint64_t loadedMeta = rdbLoadVersion(1);
  EXPECT_EQ(rdbIO->read_pos, rdbIO->buffer.size());
  RedisModuleString *newKeyName = createKeyWithMeta("v1key", loadedMeta);

  verifyEntry(newKeyName, SPEC1_ID, 1001, DOCID_META_DOCLEN_UNKNOWN);
  verifyEntry(newKeyName, SPEC2_ID, 2002, DOCID_META_DOCLEN_UNKNOWN);

  RedisModule_FreeString(ctx, newKeyName);
}

TEST_F(DocIdMetaTest, TestRdbLoadVersion1DuringPersistenceConsumesAllBytes) {
  addTestSpec("spec1", SPEC1_ID);
  writeVersion1Payload({{SPEC1_ID, 1001}});
  const size_t bytesWritten = rdbIO->buffer.size();

  DocIdMeta_SetForgetDocIdMetadata(true);
  rdbIO->read_pos = 0;
  uint64_t loadedMeta = 0xDEADBEEF;
  int result = RMCK_KeyMetaRdbLoad(getDocIdMetaClassId(), rdbIO, &loadedMeta, 1);
  DocIdMeta_SetForgetDocIdMetadata(false);

  EXPECT_EQ(result, 0);
  EXPECT_EQ(loadedMeta, 0u);
  EXPECT_EQ(RMCK_IsIOError(rdbIO), 0);
  EXPECT_EQ(rdbIO->read_pos, bytesWritten);
}

TEST_F(DocIdMetaTest, TestRdbLoadRejectsNewerVersion) {
  addTestSpec("spec1", SPEC1_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 3), REDISMODULE_OK);
  rdbSave(getKeyMeta(testKeyName));

  rdbIO->read_pos = 0;
  uint64_t loadedMeta = 0xDEADBEEF;
  int result = RMCK_KeyMetaRdbLoad(getDocIdMetaClassId(), rdbIO, &loadedMeta, currentVersion() + 1);

  EXPECT_EQ(result, -1);
  EXPECT_EQ(loadedMeta, 0u);
}

TEST_F(DocIdMetaTest, TestRdbLoadRejectsDocLenAbove32Bits) {
  addTestSpec("spec1", SPEC1_ID);
  writeVersion2Payload({{SPEC1_ID, 1001, (uint64_t)UINT32_MAX + 1}});

  rdbIO->read_pos = 0;
  uint64_t loadedMeta = 0xDEADBEEF;
  int result = RMCK_KeyMetaRdbLoad(getDocIdMetaClassId(), rdbIO, &loadedMeta, 2);

  EXPECT_EQ(result, -1);
  EXPECT_EQ(loadedMeta, 0u);
}

///////////////////////////////////////////////////////////////////////////////////////////////
// Import task stamp: one per key, persisted from version 3 on
///////////////////////////////////////////////////////////////////////////////////////////////

TEST_F(DocIdMetaTest, TestTaskStampIsFnv1a64AndNeverZero) {
  // The FNV-1a 64-bit test vectors: master and replica must compute the same stamp.
  EXPECT_EQ(DocIdMeta_TaskStamp("", 0), 0xcbf29ce484222325ULL);
  EXPECT_EQ(DocIdMeta_TaskStamp("a", 1), 0xaf63dc4c8601ec8cULL);
  EXPECT_EQ(DocIdMeta_TaskStamp("foobar", 6), 0x85944171f73967e8ULL);
  // Only the first `len` bytes count.
  EXPECT_EQ(DocIdMeta_TaskStamp("abc", 1), DocIdMeta_TaskStamp("a", 1));
}

TEST_F(DocIdMetaTest, TestKeyStartsUnstamped) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_GetStamp(ctx, testKeyName), (uint64_t)DOCID_META_NO_STAMP);
}

TEST_F(DocIdMetaTest, TestSetAndGetStamp) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  const uint64_t stamp = DocIdMeta_TaskStamp("task-a", 6);
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, stamp), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_GetStamp(ctx, testKeyName), stamp);
  // The entries are untouched.
  verifyEntry(testKeyName, SPEC1_ID, 1001, DOC_LEN);

  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, DOCID_META_NO_STAMP), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_GetStamp(ctx, testKeyName), (uint64_t)DOCID_META_NO_STAMP);
}

TEST_F(DocIdMetaTest, TestSetStampWithOpenKey) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  const uint64_t stamp = DocIdMeta_TaskStamp("task-a", 6);
  RedisModuleKey *key = RedisModule_OpenKey(ctx, testKeyName, REDISMODULE_READ | REDISMODULE_WRITE);
  EXPECT_EQ(DocIdMeta_SetStampWithOpenKey(key, stamp), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_GetStampWithOpenKey(key), stamp);
  RedisModule_CloseKey(key);
  EXPECT_EQ(DocIdMeta_GetStamp(ctx, testKeyName), stamp);
}

TEST_F(DocIdMetaTest, TestSetStampWithoutEntriesFails) {
  // The key exists but holds no DocIdMeta entry, so there is nothing to stamp.
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, DocIdMeta_TaskStamp("task-a", 6)),
            REDISMODULE_ERR);
  EXPECT_EQ(DocIdMeta_GetStamp(ctx, testKeyName), (uint64_t)DOCID_META_NO_STAMP);
}

TEST_F(DocIdMetaTest, TestSetKeepsStamp) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  const uint64_t stamp = DocIdMeta_TaskStamp("task-a", 6);
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, stamp), REDISMODULE_OK);

  // Overwriting an entry, adding one and deleting a non-last one all keep the key's stamp.
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1002, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_GetStamp(ctx, testKeyName), stamp);
}

TEST_F(DocIdMetaTest, TestDeletingLastEntryDropsStamp) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, DocIdMeta_TaskStamp("task-a", 6)), REDISMODULE_OK);

  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_GetStamp(ctx, testKeyName), (uint64_t)DOCID_META_NO_STAMP);
  // A new entry starts a new, unstamped dict.
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1003, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_GetStamp(ctx, testKeyName), (uint64_t)DOCID_META_NO_STAMP);
}

TEST_F(DocIdMetaTest, TestClearDropsStamp) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, DocIdMeta_TaskStamp("task-a", 6)), REDISMODULE_OK);

  EXPECT_EQ(DocIdMeta_Clear(ctx, testKeyName), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_GetStamp(ctx, testKeyName), (uint64_t)DOCID_META_NO_STAMP);
}

// A server that persists key metadata learns of the new stamp only through SetKeyMeta.
TEST_F(DocIdMetaTest, TestSetStampMarksMetaChanged) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  clearKeyMetaDirty(testKeyName);

  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, DocIdMeta_TaskStamp("task-a", 6)), REDISMODULE_OK);
  EXPECT_TRUE(keyMetaIsDirty(testKeyName));
}

TEST_F(DocIdMetaTest, TestSetSameStampLeavesMetaClean) {
  const uint64_t stamp = DocIdMeta_TaskStamp("task-a", 6);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, stamp), REDISMODULE_OK);
  clearKeyMetaDirty(testKeyName);

  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, stamp), REDISMODULE_OK);
  EXPECT_FALSE(keyMetaIsDirty(testKeyName));
}

TEST_F(DocIdMetaTest, TestRdbRoundTripPreservesStamp) {
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 3), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, 4), REDISMODULE_OK);
  const uint64_t stamp = DocIdMeta_TaskStamp("task-a", 6);
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, stamp), REDISMODULE_OK);

  uint64_t loadedMeta = rdbSaveAndLoad(getKeyMeta(testKeyName));
  EXPECT_EQ(rdbIO->read_pos, rdbIO->buffer.size());
  RedisModuleString *newKeyName = createKeyWithMeta("stampkey", loadedMeta);

  EXPECT_EQ(DocIdMeta_GetStamp(ctx, newKeyName), stamp);
  verifyEntry(newKeyName, SPEC1_ID, 1001, 3);
  verifyEntry(newKeyName, SPEC2_ID, 2002, 4);

  RedisModule_FreeString(ctx, newKeyName);
}

TEST_F(DocIdMetaTest, TestRdbRoundTripOfUnstampedKeyStaysUnstamped) {
  addTestSpec("spec1", SPEC1_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 3), REDISMODULE_OK);

  uint64_t loadedMeta = rdbSaveAndLoad(getKeyMeta(testKeyName));
  RedisModuleString *newKeyName = createKeyWithMeta("plainkey", loadedMeta);

  EXPECT_EQ(DocIdMeta_GetStamp(ctx, newKeyName), (uint64_t)DOCID_META_NO_STAMP);
  verifyEntry(newKeyName, SPEC1_ID, 1001, 3);

  RedisModule_FreeString(ctx, newKeyName);
}

// An unstamped key writes the same values as in version 2, with the count shifted left by one.
// Redis encodes a value below 64 in one byte, so for fewer than 32 indexes the bytes are equal.
TEST_F(DocIdMetaTest, TestRdbSaveOfUnstampedKeyWritesNoStampField) {
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 3), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, 4), REDISMODULE_OK);

  rdbSave(getKeyMeta(testKeyName));
  EXPECT_EQ(savedUnsignedCount(), 1u + 2 * 3);
  EXPECT_EQ(savedUnsigned(0), 2u << 1);
}

TEST_F(DocIdMetaTest, TestRdbSaveOfStampedKeyWritesStampAfterHeader) {
  addTestSpec("spec1", SPEC1_ID);
  addTestSpec("spec2", SPEC2_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 3), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, 4), REDISMODULE_OK);
  const uint64_t stamp = DocIdMeta_TaskStamp("task-a", 6);
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, stamp), REDISMODULE_OK);

  rdbSave(getKeyMeta(testKeyName));
  EXPECT_EQ(savedUnsignedCount(), 2u + 2 * 3);
  EXPECT_EQ(savedUnsigned(0), (2u << 1) | 1);
  EXPECT_EQ(savedUnsigned(1), stamp);
}

// A stamp with no live entry left to vouch for is not saved.
TEST_F(DocIdMetaTest, TestRdbSaveDropsStampWhenNoEntryIsLive) {
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, DocIdMeta_TaskStamp("task-a", 6)), REDISMODULE_OK);

  // SPEC1_ID is not in specIdDict_g, so its entry is stale.
  rdbSave(getKeyMeta(testKeyName));
  EXPECT_EQ(savedUnsignedCount(), 1u);
  EXPECT_EQ(savedUnsigned(0), 0u);
}

TEST_F(DocIdMetaTest, TestRdbLoadVersion2PayloadIsUnstamped) {
  addTestSpec("spec1", SPEC1_ID);
  // Under version 3 the count 1 would announce a stamp, so this checks the version gates it.
  writeVersion2Payload({{SPEC1_ID, 1001, 3}});

  uint64_t loadedMeta = rdbLoadVersion(2);
  EXPECT_EQ(rdbIO->read_pos, rdbIO->buffer.size());
  RedisModuleString *newKeyName = createKeyWithMeta("v2key", loadedMeta);

  EXPECT_EQ(DocIdMeta_GetStamp(ctx, newKeyName), (uint64_t)DOCID_META_NO_STAMP);
  verifyEntry(newKeyName, SPEC1_ID, 1001, 3);

  RedisModule_FreeString(ctx, newKeyName);
}

TEST_F(DocIdMetaTest, TestRdbLoadOfAnnouncedZeroStampIsUnstamped) {
  addTestSpec("spec1", SPEC1_ID);
  RedisModule_SaveUnsigned(rdbIO, (1u << 1) | 1);
  RedisModule_SaveUnsigned(rdbIO, DOCID_META_NO_STAMP);
  RedisModule_SaveUnsigned(rdbIO, SPEC1_ID);
  RedisModule_SaveUnsigned(rdbIO, 1001);
  RedisModule_SaveUnsigned(rdbIO, 3);

  uint64_t loadedMeta = rdbLoad();
  EXPECT_EQ(rdbIO->read_pos, rdbIO->buffer.size());
  RedisModuleString *newKeyName = createKeyWithMeta("zerostampkey", loadedMeta);

  EXPECT_EQ(DocIdMeta_GetStamp(ctx, newKeyName), (uint64_t)DOCID_META_NO_STAMP);
  verifyEntry(newKeyName, SPEC1_ID, 1001, 3);

  RedisModule_FreeString(ctx, newKeyName);
}

// A stamped key whose every entry names an index this process does not have loads unstamped.
TEST_F(DocIdMetaTest, TestRdbLoadDropsStampWhenNoEntrySurvives) {
  addTestSpec("spec1", SPEC1_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 3), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, DocIdMeta_TaskStamp("task-a", 6)), REDISMODULE_OK);
  rdbSave(getKeyMeta(testKeyName));

  // Remove SPEC1 from specDict_g, so its entry is skipped on load.
  freeSpec(createdSpecs[0]);
  createdSpecs.erase(createdSpecs.begin());

  uint64_t loadedMeta = rdbLoad();
  EXPECT_EQ(rdbIO->read_pos, rdbIO->buffer.size());
  RedisModuleString *newKeyName = createKeyWithMeta("orphankey", loadedMeta);

  EXPECT_EQ(DocIdMeta_GetStamp(ctx, newKeyName), (uint64_t)DOCID_META_NO_STAMP);

  RedisModule_FreeString(ctx, newKeyName);
}

TEST_F(DocIdMetaTest, TestRdbLoadDuringPersistenceConsumesStamp) {
  addTestSpec("spec1", SPEC1_ID);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, 3), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_SetStamp(ctx, testKeyName, DocIdMeta_TaskStamp("task-a", 6)), REDISMODULE_OK);
  rdbSave(getKeyMeta(testKeyName));
  const size_t bytesWritten = rdbIO->buffer.size();

  DocIdMeta_SetForgetDocIdMetadata(true);
  rdbIO->read_pos = 0;
  uint64_t loadedMeta = 0xDEADBEEF;
  int result = RMCK_KeyMetaRdbLoad(getDocIdMetaClassId(), rdbIO, &loadedMeta, currentVersion());
  DocIdMeta_SetForgetDocIdMetadata(false);

  EXPECT_EQ(result, 0);
  EXPECT_EQ(loadedMeta, 0u);
  EXPECT_EQ(RMCK_IsIOError(rdbIO), 0);
  EXPECT_EQ(rdbIO->read_pos, bytesWritten);
}

///////////////////////////////////////////////////////////////////////////////////////////////
// Unlink callback tests
//
// Note: These tests don't add specs to specIdDict_g, so findSpecBySpecId returns NULL
// and IndexSpec_DeleteDocById is not called. This tests the entry invalidation logic
// without requiring disk-based index support (which would trigger isSpecOnDisk assertions).
// The full unlink flow with IndexSpec_DeleteDocById is tested in integration/flow tests.
///////////////////////////////////////////////////////////////////////////////////////////////

TEST_F(DocIdMetaTest, TestUnlinkWithEmptyMeta) {
  // Test that unlink handles empty/zero meta gracefully
  uint64_t meta = 0;
  RMCK_KeyMetaUnlink(getDocIdMetaClassId(), &meta);
  // Should not crash, just return early
  EXPECT_EQ(meta, 0);
}

TEST_F(DocIdMetaTest, TestUnlinkInvalidatesEntries) {
  // Don't add specs to specIdDict_g - this tests entry invalidation without triggering
  // IndexSpec_DeleteDocById (which requires disk-based indexes)
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);

  verifyDocId(testKeyName, SPEC1_ID, 1001);
  verifyDocId(testKeyName, SPEC2_ID, 2002);

  // Call unlink - specs don't exist in specIdDict_g, so IndexSpec_DeleteDocById is skipped
  // but entries should still be invalidated
  uint64_t meta = getKeyMeta(testKeyName);
  RMCK_KeyMetaUnlink(getDocIdMetaClassId(), &meta);

  verifyDocIdMissing(testKeyName, SPEC1_ID);
  verifyDocIdMissing(testKeyName, SPEC2_ID);
}

TEST_F(DocIdMetaTest, TestUnlinkSkipsDeletedEntries) {
  // Don't add specs to specIdDict_g
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC1_ID, 1001, DOC_LEN), REDISMODULE_OK);
  EXPECT_EQ(DocIdMeta_Set(ctx, testKeyName, SPEC2_ID, 2002, DOC_LEN), REDISMODULE_OK);

  // Delete SPEC1's entry
  EXPECT_EQ(DocIdMeta_Delete(ctx, testKeyName, SPEC1_ID), REDISMODULE_OK);
  verifyDocIdMissing(testKeyName, SPEC1_ID);
  verifyDocId(testKeyName, SPEC2_ID, 2002);

  // Call unlink - should skip SPEC1 (already deleted) and process SPEC2
  uint64_t meta = getKeyMeta(testKeyName);
  RMCK_KeyMetaUnlink(getDocIdMetaClassId(), &meta);

  // Both entries should now be invalid
  verifyDocIdMissing(testKeyName, SPEC1_ID);
  verifyDocIdMissing(testKeyName, SPEC2_ID);
}
