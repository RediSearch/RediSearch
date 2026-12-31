/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include "gtest/gtest.h"
#include "gtest/internal/gtest-port.h"  // For CaptureStderr/GetCapturedStderr
extern "C" {
#include "util/dict.h"
}
#include "common.h"
#include "redismock/internal.h"
#include "redismock/redismock.h"
#include "redismock/util.h"
#include "synonym_map.h"
#include "../charbuf_test_utils.h"
#include "trie/trie.h"
#include <algorithm>
#include <array>
#include <cstdint>  // For SIZE_MAX, UINT32_MAX
#include <climits>
#include <iterator>  // For std::size
#include <memory>
#include <string>
#include <vector>

extern "C" {
#include "spec.h"
#include "vector_index.h"
#include "indexes.h"
#include "indexes_asyncscan.h"
#include "indexes_scan.h"
#include "indexer.h"
#include "query_error_ffi.h"
#include "rules.h"
#include "alias.h"
#include "triemap_ffi.h"
#include "tag_index.h"
#include "search_disk.h"
#include "search_disk_api.h"
#include "stopwords.h"
#include "doc_table.h"
#include "doc_id_meta.h"
#include "sorting_vector_ffi.h"
#include "value_ffi.h"

// Forward declarations for RDB functions
extern int Indexes_RdbLoad(RedisModuleIO *rdb, int encver, int when);
extern void Spec_AddToDict(RefManager *rm);  // Helper to add spec to global dict
extern RedisSearchDiskAPI *disk;
extern dict *legacySpecDict;
}


class RdbMockTest : public ::testing::Test {
protected:
    void SetUp() override {
        // Initialize Redis mock
        ctx = RedisModule_GetThreadSafeContext(NULL);
        ASSERT_TRUE(ctx != nullptr);
    }

    void TearDown() override {
        if (ctx) {
            RedisModule_FreeThreadSafeContext(ctx);
            ctx = nullptr;
        }
    }

    RedisModuleCtx *ctx = nullptr;
};

TEST_F(RdbMockTest, testBasicRdbOperations) {
    // Test basic RDB save/load operations
    RedisModuleIO *io = RMCK_CreateRdbIO();
    ASSERT_TRUE(io != nullptr);

    // Test unsigned integer
    uint64_t original_uint = 0x123456789ABCDEF0ULL;
    RMCK_SaveUnsigned(io, original_uint);

    // Test signed integer
    int64_t original_int = -0x123456789ABCDEF0LL;
    RMCK_SaveSigned(io, original_int);

    // Test double
    double original_double = 3.14159265359;
    RMCK_SaveDouble(io, original_double);

    // Test string
    const char *original_str = "Hello, RediSearch!";
    RMCK_SaveStringBuffer(io, original_str, strlen(original_str));

    // Reset read position
    io->read_pos = 0;

    // Load and verify
    uint64_t loaded_uint = RMCK_LoadUnsigned(io);
    EXPECT_EQ(original_uint, loaded_uint);

    int64_t loaded_int = RMCK_LoadSigned(io);
    EXPECT_EQ(original_int, loaded_int);

    double loaded_double = RMCK_LoadDouble(io);
    EXPECT_DOUBLE_EQ(original_double, loaded_double);

    size_t loaded_str_len;
    char *loaded_str = RMCK_LoadStringBuffer(io, &loaded_str_len);
    ASSERT_TRUE(loaded_str != nullptr);
    EXPECT_EQ(strlen(original_str), loaded_str_len);
    EXPECT_STREQ(original_str, loaded_str);
    free(loaded_str);

    // Verify no errors
    EXPECT_EQ(0, RMCK_IsIOError(io));

    RMCK_FreeRdbIO(io);
}

TEST_F(RdbMockTest, testCreateIndexSpec) {
    // Test creating a simple IndexSpec using IndexSpec_ParseC
    const char *args[] = {"SCHEMA", "title", "TEXT", "WEIGHT", "1.0", "body", "TEXT", "price", "NUMERIC"};
    QueryError err = QueryError_Default();

    StrongRef spec_ref = IndexSpec_ParseC(NULL, "test_idx", args, sizeof(args) / sizeof(const char *), &err);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);

    IndexSpec *spec = (IndexSpec *)StrongRef_Get(spec_ref);
    ASSERT_TRUE(spec != nullptr);

    // Verify basic properties
    EXPECT_EQ(3, spec->numFields);
    EXPECT_TRUE(spec->fields != nullptr);

    // Verify the rwlock is properly initialized
    // We can't directly test the lock state, but we can verify it's initialized
    // by trying to acquire and release it
    int lock_result = pthread_rwlock_tryrdlock(&spec->rwlock);
    if (lock_result == 0) {
        pthread_rwlock_unlock(&spec->rwlock);
    }
    // If tryrdlock failed, it means the lock is either already locked or there's an error
    // For a newly created spec, it should be unlocked, so we expect success (0)
    EXPECT_EQ(0, lock_result);

    // Clean up
    Indexes_RemoveSpecFromGlobals(spec_ref, false);
}

// Helper function to test lock state
bool testLockState(IndexSpec *spec) {
    int lock_result = pthread_rwlock_tryrdlock(&spec->rwlock);
    if (lock_result == 0) {
        pthread_rwlock_unlock(&spec->rwlock);
        return true;  // Lock is properly initialized and unlocked
    }
    return false;  // Lock failed - either not initialized or locked
}

// Second function - IndexSpec RDB serialization test
TEST_F(RdbMockTest, testIndexSpecRdbSerialization) {

    // Create an IndexSpec
    const char *args[] = {"SCHEMA", "title", "TEXT", "WEIGHT", "2.0", "body", "TEXT", "price", "NUMERIC"};
    QueryError err = QueryError_Default();

    StrongRef original_spec_ref = IndexSpec_ParseC(NULL, "test_rdb_idx", args, sizeof(args) / sizeof(const char *), &err);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);

    IndexSpec *spec = (IndexSpec *)StrongRef_Get(original_spec_ref);
    ASSERT_TRUE(spec != nullptr);
    std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> specPtr(spec, [](IndexSpec *spec) {
        StrongRef_Release(spec->own_ref);
    });

    // Verify original lock state
    EXPECT_TRUE(testLockState(spec)) << "Original IndexSpec should have properly initialized rwlock";

    spec->queryCounter = 3;
    spec->adminCounter = 5;

    // Create RDB IO context
    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    // Save all indexes to RDB using existing function (while spec is still in globals)
    IndexSpec_RdbSave(io, spec, 0);
    EXPECT_EQ(0, RMCK_IsIOError(io));

    // Reset read position to load it back
    io->read_pos = 0;

    QueryError status = QueryError_Default();
    IndexSpec *loadedSpec = IndexSpec_RdbLoad(io, INDEX_CURRENT_VERSION, false, &status);
    EXPECT_TRUE(loadedSpec != nullptr);
    std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> loadedSpecPtr(loadedSpec, [](IndexSpec *spec) {
        StrongRef_Release(spec->own_ref);
    });
    EXPECT_FALSE(QueryError_HasError(&status)) << QueryError_GetUserError(&status);
    EXPECT_EQ(0, RMCK_IsIOError(io));

    // Compare the original and loaded specs
    EXPECT_EQ(spec->numFields, loadedSpec->numFields);
    EXPECT_EQ(spec->flags, loadedSpec->flags);
    EXPECT_EQ(spec->timeout, loadedSpec->timeout);
    EXPECT_EQ(spec->isTimerSet, loadedSpec->isTimerSet);
    EXPECT_EQ(spec->timerId, loadedSpec->timerId);
    EXPECT_EQ(spec->monitorDocumentExpiration, loadedSpec->monitorDocumentExpiration);
    EXPECT_EQ(spec->monitorFieldExpiration, loadedSpec->monitorFieldExpiration);
    EXPECT_EQ(spec->isDuplicate, loadedSpec->isDuplicate);
    EXPECT_EQ(loadedSpec->scanner, nullptr);
    EXPECT_EQ(spec->scan_failed_OOM, loadedSpec->scan_failed_OOM);
    EXPECT_EQ(spec->used_dialects, loadedSpec->used_dialects);
    EXPECT_EQ(0, loadedSpec->queryCounter);
    EXPECT_EQ(0, loadedSpec->adminCounter);
    EXPECT_EQ(spec->activeCursors, loadedSpec->activeCursors);
    // verify read locks can be taken
    int lockResult = pthread_rwlock_tryrdlock(&spec->rwlock);
    EXPECT_EQ(0, lockResult);
    if (lockResult == 0) {
        pthread_rwlock_unlock(&spec->rwlock);
    }
    lockResult = pthread_rwlock_tryrdlock(&loadedSpec->rwlock);
    EXPECT_EQ(0, lockResult);
    if (lockResult == 0) {
        pthread_rwlock_unlock(&loadedSpec->rwlock);
    }

    // verify write locks can be taken
    lockResult = pthread_rwlock_trywrlock(&spec->rwlock);
    EXPECT_EQ(0, lockResult);
    if (lockResult == 0) {
        pthread_rwlock_unlock(&spec->rwlock);
    }
    lockResult = pthread_rwlock_trywrlock(&loadedSpec->rwlock);
    EXPECT_EQ(0, lockResult);
    if (lockResult == 0) {
        pthread_rwlock_unlock(&loadedSpec->rwlock);
    }

    // Verify field specifications are preserved
    for (int i = 0; i < loadedSpec->numFields; i++) {
        FieldSpec *field = &spec->fields[i];
        FieldSpec *loadedField = &loadedSpec->fields[i];
        EXPECT_NE(loadedField->types, 0);
        EXPECT_GE(loadedField->index, 0);
        EXPECT_NE(loadedField->fieldName, nullptr);
    }
}

TEST_F(RdbMockTest, testIndexSpecRdbLoadNormalizesInvalidStorageFlags) {

    const char *args[] = {"NOFIELDS", "SCHEMA", "title", "TEXT"};
    QueryError err = QueryError_Default();

    StrongRef original_spec_ref = IndexSpec_ParseC(NULL, "test_rdb_invalid_idx", args, sizeof(args) / sizeof(const char *), &err);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);

    IndexSpec *spec = (IndexSpec *)StrongRef_Get(original_spec_ref);
    ASSERT_TRUE(spec != nullptr);
    std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> specPtr(spec, [](IndexSpec *spec) {
        StrongRef_Release(spec->own_ref);
    });

    // Make sure Index_StoreFieldFlags is not set, and turn on Index_WideSchema which is invalid without it, to simulate an invalid RDB state that we want to normalize on load
    ASSERT_FALSE(spec->flags & Index_StoreFieldFlags) << "Original IndexSpec should not have storage flags set";
    uint64_t flags = spec->flags;
    flags |= Index_WideSchema;
    spec->flags = (IndexFlags)flags;

    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    IndexSpec_RdbSave(io, spec, 0);
    EXPECT_EQ(0, RMCK_IsIOError(io));

    io->read_pos = 0;

    QueryError status = QueryError_Default();
    IndexSpec *loadedSpec = IndexSpec_RdbLoad(io, INDEX_CURRENT_VERSION, false, &status);
    ASSERT_NE(nullptr, loadedSpec);
    std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> loadedSpecPtr(loadedSpec, [](IndexSpec *spec) {
        StrongRef_Release(spec->own_ref);
    });
    // We expect no error, and the invalid storage flags to be normalized (i.e., Index_WideSchema should be turned off because Index_StoreFieldFlags is not set)
    EXPECT_FALSE(QueryError_HasError(&status)) << QueryError_GetUserError(&status);
    EXPECT_FALSE(loadedSpec->flags & Index_WideSchema);
    EXPECT_FALSE(loadedSpec->flags & Index_StoreFieldFlags);
}

TEST_F(RdbMockTest, testIndexSpecRdbLoadRejectsNumericStorageFlag) {
  const char *args[] = {"SCHEMA", "title", "TEXT", "price", "NUMERIC"};
  QueryError status = QueryError_Default();
  StrongRef originalRef =
      IndexSpec_ParseC(nullptr, "storage_flags", args, std::size(args), &status);
  ASSERT_FALSE(QueryError_HasError(&status)) << QueryError_GetUserError(&status);
  auto *original = static_cast<IndexSpec *>(StrongRef_Get(originalRef));
  ASSERT_NE(original, nullptr);
  std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> originalPtr(
      original, [](IndexSpec *spec) { Indexes_RemoveSpecFromGlobals(spec->own_ref, false); });

  // Numeric fields are valid; only a numeric encoding on the whole spec is unsupported.
  for (unsigned storage = 0; storage < 8; ++storage) {
    const uint64_t flags = Index_StoreByteOffsets | ((storage & 1) ? Index_StoreTermOffsets : 0) |
                           ((storage & 2) ? Index_StoreFieldFlags : 0) |
                           ((storage & 4) ? Index_StoreFreqs : 0);
    for (bool numericStorage : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "flags=" << flags << " numeric=" << numericStorage);
      original->flags = static_cast<IndexFlags>(flags | (numericStorage ? Index_StoreNumeric : 0));
      std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(RMCK_CreateRdbIO(),
                                                                   RMCK_FreeRdbIO);
      IndexSpec_RdbSave(io.get(), original, 0);
      ASSERT_EQ(RMCK_IsIOError(io.get()), 0);
      io->read_pos = 0;
      char *name = RMCK_LoadStringBuffer(io.get(), nullptr);
      rm_free(name);
      RMCK_LoadUnsigned(io.get());
      const size_t flagsEnd = io->read_pos;
      io->read_pos = 0;

      IndexSpec *loaded = IndexSpec_RdbLoad(io.get(), INDEX_CURRENT_VERSION, false, &status);
      if (numericStorage) {
        EXPECT_EQ(loaded, nullptr);
        EXPECT_TRUE(QueryError_HasError(&status));
        EXPECT_EQ(io->read_pos, flagsEnd);
      } else {
        ASSERT_NE(loaded, nullptr) << QueryError_GetUserError(&status);
        EXPECT_FALSE(QueryError_HasError(&status));
        EXPECT_EQ(loaded->flags, flags);
        EXPECT_EQ(loaded->numFields, 2);
        EXPECT_EQ(loaded->fields[1].types, INDEXFLD_T_NUMERIC);
        EXPECT_EQ(io->read_pos, io->buffer.size());
      }
      if (loaded) {
        IndexSpec_RdbLoadDiscard(loaded->own_ref);
      }
      EXPECT_EQ(RMCK_IsIOError(io.get()), 0);
      QueryError_ClearError(&status);
    }
  }
}

// Sets up the globals IndexSpec_LegacyRdbLoad requires, as an RDB load does, and restores them.
class LegacyLoadScope {
 public:
  LegacyLoadScope() {
    RedisModule_GetKeyNameFromIO = [](RedisModuleIO *) -> const RedisModuleString * {
      return nullptr;
    };
    g_isLoading = true;
    legacySpecRules = dictCreate(&dictTypeHeapHiddenStrings, nullptr);
    legacySpecDict = dictCreate(&dictTypeHeapHiddenStrings, nullptr);
  }
  ~LegacyLoadScope() {
    dictRelease(legacySpecRules);
    dictRelease(legacySpecDict);
    legacySpecRules = originalRules;
    legacySpecDict = originalSpecs;
    g_isLoading = originalLoading;
    RedisModule_GetKeyNameFromIO = originalGetKeyName;
  }

 private:
  decltype(RedisModule_GetKeyNameFromIO) originalGetKeyName = RedisModule_GetKeyNameFromIO;
  bool originalLoading = g_isLoading;
  dict *originalRules = legacySpecRules;
  dict *originalSpecs = legacySpecDict;
};

TEST_F(RdbMockTest, testLegacyIndexSpecRdbLoadRejectsNumericStorageFlag) {
  LegacyLoadScope legacyLoad;

  for (int encver = LEGACY_INDEX_MIN_VERSION; encver <= LEGACY_INDEX_MAX_VERSION; ++encver) {
    for (bool numericStorage : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "encver=" << encver << " numeric=" << numericStorage);
      std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(RMCK_CreateRdbIO(),
                                                                   RMCK_FreeRdbIO);
      RMCK_SaveStringBuffer(io.get(), "legacy_storage_flags", sizeof("legacy_storage_flags"));
      RMCK_SaveUnsigned(io.get(), INDEX_DEFAULT_FLAGS | (numericStorage ? Index_StoreNumeric : 0));
      const size_t flagsEnd = io->buffer.size();
      // A later, distinct validation failure keeps the control safe on unfixed code and proves
      // valid storage flags reach the schema, while numeric storage must stop before it.
      RMCK_SaveUnsigned(io.get(), SPEC_MAX_FIELDS + 1);

      EXPECT_EQ(IndexSpec_LegacyRdbLoad(io.get(), encver), nullptr);
      EXPECT_EQ(io->read_pos, numericStorage ? flagsEnd : io->buffer.size());
      EXPECT_EQ(RMCK_IsIOError(io.get()), 0);
    }
  }
}

// Parses `args` into a spec, saves it and loads it back with `encver`, then
// checks that missing.fields on both specs matches `expectedMissingFields`.
static void checkIndexMissingRoundTrip(const char *name, const char **args, size_t nargs, int encver,
                                       const std::vector<t_fieldIndex> &expectedMissingFields) {
    QueryError err = QueryError_Default();
    StrongRef original_spec_ref = IndexSpec_ParseC(nullptr, name, args, nargs, &err);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);

    auto *spec = static_cast<IndexSpec *>(StrongRef_Get(original_spec_ref));
    ASSERT_TRUE(spec != nullptr);
    std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> specPtr(spec, [](const IndexSpec *spec) {
        StrongRef_Release(spec->own_ref);
    });

    auto checkMissing = [&](const IndexSpec *sp) {
        EXPECT_EQ(!expectedMissingFields.empty(), IndexSpec_HasIndexMissing(sp));
        ASSERT_EQ(expectedMissingFields.size(), array_len(sp->missing.fields));
        for (size_t i = 0; i < expectedMissingFields.size(); ++i) {
            EXPECT_EQ(expectedMissingFields[i], sp->missing.fields[i]);
        }
    };
    checkMissing(spec);

    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    IndexSpec_RdbSave(io, spec, 0);
    EXPECT_EQ(0, RMCK_IsIOError(io));

    io->read_pos = 0;

    QueryError status = QueryError_Default();
    IndexSpec *loadedSpec = IndexSpec_RdbLoad(io, encver, false, &status);
    ASSERT_NE(nullptr, loadedSpec);
    std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> loadedSpecPtr(loadedSpec, [](const IndexSpec *spec) {
        StrongRef_Release(spec->own_ref);
    });
    EXPECT_FALSE(QueryError_HasError(&status)) << QueryError_GetUserError(&status);
    checkMissing(loadedSpec);
}

TEST_F(RdbMockTest, testIndexSpecRdbLoadIndexMissing) {
    const char *args[] = {"SCHEMA", "title", "TEXT", "tags", "TAG", "INDEXMISSING", "price", "NUMERIC", "INDEXMISSING"};
    const size_t nargs = std::size(args);

    checkIndexMissingRoundTrip("test_rdb_indexmissing_idx", args, nargs, INDEX_CURRENT_VERSION, {1, 2});
}

TEST_F(RdbMockTest, testIndexSpecRdbLoadWithoutIndexMissing) {
    const char *args[] = {"SCHEMA", "title", "TEXT", "tags", "TAG"};
    checkIndexMissingRoundTrip("test_rdb_no_indexmissing_idx", args, std::size(args), INDEX_CURRENT_VERSION, {});
}

TEST_F(RdbMockTest, testIndexSpecStringSerialize) {

    // Create an IndexSpec
    const char *args[] = {"SCHEMA", "title", "TEXT", "WEIGHT", "2.0", "body", "TEXT", "price", "NUMERIC"};
    QueryError err = QueryError_Default();

    StrongRef original_spec_ref = IndexSpec_ParseC(NULL, "test_rdb_idx", args, sizeof(args) / sizeof(const char *), &err);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);

    IndexSpec *spec = (IndexSpec *)StrongRef_Get(original_spec_ref);

    ASSERT_TRUE(spec != nullptr);

    // Create serialized string
    RedisModuleString *serialized = IndexSpec_Serialize(spec);
    int encver = INDEX_CURRENT_VERSION;
    ASSERT_TRUE(serialized != nullptr);

    // Drop the original spec from globals
    Indexes_RemoveSpecFromGlobals(original_spec_ref, false);
    ASSERT_TRUE(Indexes_LoadIndexSpecUnsafe("test_rdb_idx").rm == NULL);

    // Deserialize
    IndexSpec *deserialized = IndexSpec_Deserialize(serialized, encver);
    int res = Indexes_StoreSpecAfterRdbLoad(deserialized);
    ASSERT_EQ(REDISMODULE_OK, res);
    StrongRef loaded_spec_ref = Indexes_LoadIndexSpecUnsafe("test_rdb_idx");
    spec = (IndexSpec *)StrongRef_Get(loaded_spec_ref);

    // Sanity checks that the spec is loaded correctly
    // This test verifies that the serialization and deserialization to string work correctly,
    // and isn't focused on deep equality of all fields. That's covered in other RDB tests.
    ASSERT_TRUE(spec != nullptr);
    ASSERT_STREQ(HiddenString_GetUnsafe(spec->specName, NULL), "test_rdb_idx");
    ASSERT_EQ(spec->numFields, 3);
    ASSERT_STREQ(HiddenString_GetUnsafe(spec->fields[0].fieldName, NULL), "title");
    ASSERT_STREQ(HiddenString_GetUnsafe(spec->fields[1].fieldName, NULL), "body");
    ASSERT_STREQ(HiddenString_GetUnsafe(spec->fields[2].fieldName, NULL), "price");

    // Clean up
    Indexes_RemoveSpecFromGlobals(loaded_spec_ref, false);
    RedisModule_FreeString(NULL, serialized);
}

TEST_F(RdbMockTest, testDuplicateIndexRdbLoad) {
    // Create an index with a single text field
    const char *args[] = {"ON", "HASH", "SCHEMA", "title", "TEXT"};
    QueryError err = QueryError_Default();

    StrongRef spec_ref = IndexSpec_ParseC(NULL, "test_duplicate_idx", args, sizeof(args) / sizeof(const char *), &err);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);

    IndexSpec *spec = (IndexSpec *)StrongRef_Get(spec_ref);
    ASSERT_TRUE(spec != nullptr);

    // Create RDB IO context
    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    // Write the same index 30 times to RDB
    // First write the count (30)
    RMCK_SaveUnsigned(io, 30);

    // Then write the index 30 times
    for (int i = 0; i < 30; i++) {
        IndexSpec_RdbSave(io, spec, 0);
    }
    RMCK_SaveUnsigned(io, IndexSpec_NextSpecId());
    EXPECT_EQ(0, RMCK_IsIOError(io));

    // Remove the original spec from globals before loading from RDB
    Indexes_RemoveSpecFromGlobals(spec_ref, false);
    ASSERT_TRUE(Indexes_LoadIndexSpecUnsafe("test_duplicate_idx").rm == NULL);

    // Reset read position to load from RDB
    io->read_pos = 0;

    // Load from RDB - this should load 30 copies but only store one
    int result = Indexes_RdbLoad(io, INDEX_CURRENT_VERSION, REDISMODULE_AUX_BEFORE_RDB);
    EXPECT_EQ(REDISMODULE_OK, result);
    EXPECT_EQ(0, RMCK_IsIOError(io));


    // Verify the loaded index exists and has the correct name
    StrongRef loaded_spec_ref = Indexes_LoadIndexSpecUnsafe("test_duplicate_idx");
    IndexSpec *loaded_spec = (IndexSpec *)StrongRef_Get(loaded_spec_ref);
    ASSERT_TRUE(loaded_spec != nullptr);
    ASSERT_STREQ(HiddenString_GetUnsafe(loaded_spec->specName, NULL), "test_duplicate_idx");
    ASSERT_EQ(loaded_spec->numFields, 1);

    // Clean up
    Indexes_RemoveSpecFromGlobals(loaded_spec_ref, false);
}

namespace {
// Loads an aux payload with no indexes and the given saved specId counter.
int loadSavedSpecIdCounter(uint64_t savedNext) {
  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, void (*)(RedisModuleIO *)> ioPtr(io, RMCK_FreeRdbIO);
  RMCK_SaveUnsigned(io, 0);
  RMCK_SaveUnsigned(io, savedNext);
  io->read_pos = 0;
  return Indexes_RdbLoad(io, INDEX_CURRENT_VERSION, REDISMODULE_AUX_BEFORE_RDB);
}
}  // namespace

// A restart must not reissue the specId of an index dropped before the save: keys on
// flash may still carry DocIdMeta entries under it.
TEST_F(RdbMockTest, testSavedSpecIdCounterIsNotReissued) {
  const uint64_t savedNext = IndexSpec_NextSpecId() + 1000;
  ASSERT_EQ(REDISMODULE_OK, loadSavedSpecIdCounter(savedNext));
  EXPECT_EQ(savedNext, IndexSpec_NextSpecId());

  const char *args[] = {"ON", "HASH", "SCHEMA", "title", "TEXT"};
  QueryError err = QueryError_Default();
  StrongRef spec_ref =
      IndexSpec_ParseC(NULL, "test_spec_id_counter_idx", args, std::size(args), &err);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  EXPECT_EQ(savedNext, ((IndexSpec *)StrongRef_Get(spec_ref))->specId);
  Indexes_RemoveSpecFromGlobals(spec_ref, false);
}

TEST_F(RdbMockTest, testOlderSavedSpecIdCounterDoesNotMoveCounterBack) {
  const uint64_t current = IndexSpec_NextSpecId();
  ASSERT_EQ(REDISMODULE_OK, loadSavedSpecIdCounter(1));
  EXPECT_EQ(current, IndexSpec_NextSpecId());
}

TEST_F(RdbMockTest, testInvalidSavedSpecIdCounterFailsLoad) {
  const uint64_t current = IndexSpec_NextSpecId();
  EXPECT_EQ(REDISMODULE_ERR, loadSavedSpecIdCounter(0));
  EXPECT_EQ(REDISMODULE_ERR, loadSavedSpecIdCounter((uint64_t)INT64_MAX + 2));
  EXPECT_EQ(current, IndexSpec_NextSpecId());
}

// Once the last index is dropped, the aux payload is the only place the counter survives.
TEST_F(RdbMockTest, testAuxSaveKeepsSpecIdCounterAfterLastIndexDropped) {
  ASSERT_EQ(0, dictSize(specDict_g));
  const char *args[] = {"ON", "HASH", "SCHEMA", "title", "TEXT"};
  QueryError err = QueryError_Default();
  StrongRef spec_ref =
      IndexSpec_ParseC(NULL, "test_aux_save_counter_idx", args, std::size(args), &err);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  Indexes_RemoveSpecFromGlobals(spec_ref, false);
  ASSERT_EQ(0, dictSize(specDict_g));
  const uint64_t next = IndexSpec_NextSpecId();

  const auto type = RedisModuleType::typemap.find("ft_index0");
  ASSERT_NE(type, RedisModuleType::typemap.end());
  const auto auxSave2 = type->second->typemeths.aux_save2;
  ASSERT_NE(auxSave2, nullptr);

  using Io = std::unique_ptr<RedisModuleIO, void (*)(RedisModuleIO *)>;
  Io diskIo(RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  Io ramIo(RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  const bool savedFlex = isFlex;
  isFlex = true;
  auxSave2(diskIo.get(), REDISMODULE_AUX_BEFORE_RDB);
  isFlex = false;
  auxSave2(ramIo.get(), REDISMODULE_AUX_BEFORE_RDB);
  isFlex = savedFlex;

  ASSERT_EQ(2 * sizeof(uint64_t), diskIo->buffer.size());
  EXPECT_EQ(0, RMCK_LoadUnsigned(diskIo.get()));
  EXPECT_EQ(next, RMCK_LoadUnsigned(diskIo.get()));
  // Without disk mode an RDB with no indexes still holds no module data.
  EXPECT_TRUE(ramIo->buffer.empty());
}

namespace {
// Disk API stub under which the restore-capacity check passes and the index
// open fails.
struct ScopedMockDisk {
    RedisSearchDiskAPI api{};
    RedisSearchDiskAPI *savedDisk = disk;
    RedisSearchDisk *savedDb = disk_db;
    bool savedFlex = isFlex;

    ScopedMockDisk() {
        api.basic.close = [](RedisModuleCtx *, RedisSearchDisk *) {};
        api.metrics.stopMetrics = [](RedisSearchDisk *) {};
        api.basic.updateMemoryLimit = [](RedisSearchDisk *, size_t, size_t) { return true; };
        api.basic.reserveRestoreOpenFiles = [](RedisSearchDisk *, size_t) { return true; };
        api.basic.openIndexSpec = [](RedisModuleCtx *, RedisSearchDisk *, const HiddenString *,
                                     const char *, size_t, uint64_t, DocumentType, bool, IndexFlags,
                                     const SearchDiskField *, size_t,
                                     const SearchDiskCompactionCallbacks *, void *, QueryError *) {
          return static_cast<RedisSearchDiskIndexSpec *>(nullptr);
        };
        disk = &api;
        disk_db = reinterpret_cast<RedisSearchDisk *>(&api);
        SearchDisk_UpdateMemoryLimit(size_t{1} << 40);
    }

    ~ScopedMockDisk() {
        SearchDisk_Close(nullptr);
        disk = savedDisk;
        disk_db = savedDb;
        isFlex = savedFlex;
    }
};

// Reloads a spec with a prefix and an alias under the installed ScopedMockDisk;
// the load must fail and leave neither entry registered.
void ExpectFailedLoadUnpublishes() {
    static constexpr char prefix[] = "rdb_load_fail:";
    static constexpr char aliasName[] = "test_load_fail_alias";
    const char *args[] = {"ON", "HASH", "PREFIX", "1", prefix, "SCHEMA", "title", "TEXT"};
    QueryError err = QueryError_Default();
    StrongRef spec_ref =
        IndexSpec_ParseC(NULL, "test_load_fail_idx", args, std::size(args), &err);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);

    HiddenString *alias = NewHiddenString(aliasName, sizeof(aliasName) - 1, false);
    std::unique_ptr<HiddenString, void (*)(HiddenString *)> aliasPtr(
        alias, [](HiddenString *s) { HiddenString_Free(s, false); });
    ASSERT_EQ(REDISMODULE_OK, IndexAlias_Add(alias, spec_ref, 0, &err));

    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, void (*)(RedisModuleIO *)> ioPtr(io, RMCK_FreeRdbIO);
    RMCK_SaveUnsigned(io, 1);
    IndexSpec_RdbSave(io, (IndexSpec *)StrongRef_Get(spec_ref), 0);
    RMCK_SaveUnsigned(io, IndexSpec_NextSpecId());
    ASSERT_EQ(0, RMCK_IsIOError(io));

    Indexes_RemoveSpecFromGlobals(spec_ref, false);
    io->read_pos = 0;

    isFlex = true;
    EXPECT_EQ(REDISMODULE_ERR,
              Indexes_RdbLoad(io, INDEX_CURRENT_VERSION, REDISMODULE_AUX_BEFORE_RDB));

    EXPECT_EQ(TRIEMAP_NOTFOUND, TrieMap_Find(SchemaPrefixes_g, prefix, sizeof(prefix) - 1));
    EXPECT_EQ(nullptr, IndexAlias_Get(alias).rm);
}
}  // namespace

TEST_F(RdbMockTest, testFailedRestoreCapacityUnpublishesSpec) {
    ScopedMockDisk mockDisk;
    mockDisk.api.basic.reserveRestoreOpenFiles = [](RedisSearchDisk *, size_t) { return false; };
    ExpectFailedLoadUnpublishes();
}

TEST_F(RdbMockTest, testFailedDiskOpenUnpublishesSpec) {
    ScopedMockDisk mockDisk;
    ExpectFailedLoadUnpublishes();
}

template <RedisModuleAsyncScanResult result, const char *keyName = nullptr>
static void runDiskScan(StrongRef ref) {
    auto create = RedisModule_ScanCursorCreateWithName;
    auto start = RedisModule_AsyncScanStart;
    RedisModule_ScanCursorCreateWithName = [](const char *) {
        return RedisModule_ScanCursorCreate();
    };
    RedisModule_AsyncScanStart = [](auto ctx, auto cursor, auto, auto, auto, auto visit, auto,
                                    auto, auto data) {
        if constexpr (keyName != nullptr) {
            RMCK::RString name(keyName);
            auto *key = RedisModule_OpenKey(ctx, name, REDISMODULE_READ | REDISMODULE_WRITE);
            visit(ctx, cursor, key, name, data);
            RedisModule_CloseKey(key);
        }
        return result;
    };
    Indexes_AsyncScanAndReindexTask(IndexesScanner_New(ref));
    RedisModule_AsyncScanStart = start;
    RedisModule_ScanCursorCreateWithName = create;
}

class ScanRecoveryTest : public RdbMockTest {
protected:
    ScopedMockDisk mockDisk;
    StrongRef ref{};

    void SetUp() override {
        RdbMockTest::SetUp();
        const char *args[] = {"SCHEMA", "title", "TEXT"};
        QueryError err = QueryError_Default();
        ref = IndexSpec_ParseC(nullptr, "scan_recovery", args, std::size(args), &err);
        ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
        isFlex = true;
        mockDisk.api.basic.indexSpecRdbSave = [](RedisModuleIO *, RedisSearchDiskIndexSpec *) {};
        mockDisk.api.basic.loadRdbToTempObject = [](RedisModuleIO *) {
            return reinterpret_cast<RedisSearchDiskRdbState *>(disk_db);
        };
        mockDisk.api.basic.freeRdbState = [](RedisSearchDiskRdbState *) {};
    }

    void TearDown() override {
        if (ref.rm) Indexes_RemoveSpecFromGlobals(ref, false);
        RdbMockTest::TearDown();
    }

    auto reload(StrongRef source) {
        auto *spec = static_cast<IndexSpec *>(StrongRef_Get(source));
        std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(
            RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
        spec->diskSpec = reinterpret_cast<RedisSearchDiskIndexSpec *>(disk_db);
        IndexSpec_RdbSave(io.get(), spec,
                          REDISMODULE_CTX_FLAGS_SST_RDB | REDISMODULE_CTX_FLAGS_IS_CHILD);
        spec->diskSpec = nullptr;
        io->read_pos = 0;
        QueryError status = QueryError_Default();
        auto *loaded = IndexSpec_RdbLoad(io.get(), INDEX_CURRENT_VERSION, true, &status);
        EXPECT_FALSE(QueryError_HasError(&status)) << QueryError_GetUserError(&status);
        QueryError_ClearError(&status);
        auto discard = [](IndexSpec *sp) { IndexSpec_RdbLoadDiscard(sp->own_ref); };
        return std::unique_ptr<IndexSpec, decltype(discard)>(loaded, discard);
    }
};

TEST_F(ScanRecoveryTest, SupersededScannerCannotClearQueuedRecovery) {
    auto *spec = static_cast<IndexSpec *>(StrongRef_Get(ref));
    spec->recoveryMode = SCAN_REINDEX;
    auto *old = IndexesScanner_New(ref);
    auto *replacement = IndexesScanner_New(ref);
    EXPECT_TRUE(IndexesScanner_IsCancelled(old));
    EXPECT_EQ(spec->scanner, replacement);

    // The old scan may have exhausted its cursor before it reacquires the GIL for teardown.
    IndexesScanner_Free(old, true);
    EXPECT_EQ(spec->scanner, replacement);
    EXPECT_EQ(spec->recoveryMode, SCAN_REINDEX);

    IndexesScanner_Free(replacement, true);
    EXPECT_EQ(spec->scanner, nullptr);
    EXPECT_EQ(spec->recoveryMode, SCAN_NONE);
}

TEST_F(ScanRecoveryTest, ExistingDocumentIsSkippedOnResumeAndReplacedOnReindex) {
    // Use the real in-memory index as the write target of the async scan callback.
    isFlex = false;
    static constexpr char key[] = "doc:recovery";
    auto *spec = static_cast<IndexSpec *>(StrongRef_Get(ref));
    RMCK::RString name(key);
    RMCK::hset(ctx, key, "title", "original");
    ASSERT_EQ(IndexSpec_UpdateDoc(spec, ctx, name, DocumentType_Hash, nullptr, nullptr, 0),
              REDISMODULE_OK);
    uint64_t original = 0;
    ASSERT_EQ(DocIdMeta_Get(ctx, name, spec->specId, &original), REDISMODULE_OK);
    ASSERT_NE(original, 0u);

    RMCK::hset(ctx, key, "title", "updated title");
    spec->recoveryMode = SCAN_RESUME;
    runDiskScan<REDISMODULE_ASYNCSCAN_EXHAUSTED, key>(ref);
    uint64_t current = 0;
    ASSERT_EQ(DocIdMeta_Get(ctx, name, spec->specId, &current), REDISMODULE_OK);
    EXPECT_EQ(current, original);
    EXPECT_EQ(spec->stats.scoring.totalDocsLen, 1u);

    spec->recoveryMode = SCAN_REINDEX;
    runDiskScan<REDISMODULE_ASYNCSCAN_EXHAUSTED, key>(ref);
    ASSERT_EQ(DocIdMeta_Get(ctx, name, spec->specId, &current), REDISMODULE_OK);
    EXPECT_GT(current, original);
    EXPECT_EQ(spec->stats.scoring.totalDocsLen, 2u);
    RMCK::flushdb(ctx);
}

TEST_F(ScanRecoveryTest, OomRecoverySurvivesIoErrorUntilScanCompletes) {
    runDiskScan<REDISMODULE_ASYNCSCAN_OUT_OF_MEMORY>(ref);
    auto recovery = reload(ref);
    ASSERT_NE(recovery, nullptr);
    ASSERT_EQ(recovery->recoveryMode, SCAN_REINDEX);

    runDiskScan<REDISMODULE_ASYNCSCAN_IO_ERROR>(recovery->own_ref);
    auto retry = reload(recovery->own_ref);
    ASSERT_NE(retry, nullptr);
    ASSERT_EQ(retry->recoveryMode, SCAN_REINDEX);

    runDiskScan<REDISMODULE_ASYNCSCAN_EXHAUSTED>(retry->own_ref);
    auto complete = reload(retry->own_ref);
    ASSERT_NE(complete, nullptr);
    EXPECT_EQ(complete->recoveryMode, SCAN_NONE);
}

TEST_F(ScanRecoveryTest, EmptyDatabaseCompletesRecoveryWithoutStartingScanner) {
    RMCK::flushdb(ctx);
    runDiskScan<REDISMODULE_ASYNCSCAN_OUT_OF_MEMORY>(ref);
    auto recovery = reload(ref);
    ASSERT_NE(recovery, nullptr);
    ASSERT_EQ(recovery->recoveryMode, SCAN_REINDEX);

    IndexSpec_ScanAndReindex(ctx, recovery->own_ref);
    EXPECT_EQ(recovery->scanner, nullptr);
    auto complete = reload(recovery->own_ref);
    ASSERT_NE(complete, nullptr);
    EXPECT_EQ(complete->recoveryMode, SCAN_NONE);
}

TEST_F(ScanRecoveryTest, OrdinaryIoErrorPersistsResumeMode) {
    runDiskScan<REDISMODULE_ASYNCSCAN_IO_ERROR>(ref);
    auto retry = reload(ref);
    ASSERT_NE(retry, nullptr);
    EXPECT_EQ(retry->recoveryMode, SCAN_RESUME);
}

// Leaves stack slots that, read as an uninitialized QueryError, carry an OK code and non-null
// message pointers — the state in which QueryError_SetError frees garbage.
// Leaves stack memory that an uninitialized QueryError in a later frame reads as an OK code with
// non-null messages, so setting an error on it frees garbage instead of passing by chance.
static void __attribute__((noinline)) dirtyStackForUninitializedQueryError() {
  volatile uint64_t slots[8192];
  for (size_t i = 0; i < std::size(slots); i++) {
    slots[i] = 0xdeadbe00;
  }
}

TEST_F(RdbMockTest, testDuplicateIndexRdbLoadWithRegisteredAlias) {
  const char *args[] = {"ON", "HASH", "SCHEMA", "title", "TEXT"};
  QueryError err = QueryError_Default();
  HiddenString *alias = NewHiddenString("dup_alias", strlen("dup_alias"), false);
  std::unique_ptr<HiddenString, void (*)(HiddenString *)> aliasGuard(
      alias, [](HiddenString *a) { HiddenString_Free(a, false); });
  StrongRef spec_ref = IndexSpec_ParseC(NULL, "dup_alias_idx", args, std::size(args), &err);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  IndexSpec *spec = (IndexSpec *)StrongRef_Get(spec_ref);
  Spec_AddToDict(spec_ref.rm);
  std::unique_ptr<IndexSpec, void (*)(IndexSpec *)> specGuard(
      spec, [](IndexSpec *s) { Indexes_RemoveSpecFromGlobals(s->own_ref, false); });

  ASSERT_EQ(REDISMODULE_OK, IndexAlias_Add(alias, spec_ref, 0, &err));

  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(
      io, [](RedisModuleIO *io) { RMCK_FreeRdbIO(io); });
  const size_t nCopies = 3;
  RMCK_SaveUnsigned(io, nCopies);
  for (size_t i = 0; i < nCopies; i++) {
    IndexSpec_RdbSave(io, spec, 0);
  }
  RMCK_SaveUnsigned(io, IndexSpec_NextSpecId());
  io->read_pos = 0;

  dirtyStackForUninitializedQueryError();
  ASSERT_EQ(REDISMODULE_OK, Indexes_RdbLoad(io, INDEX_CURRENT_VERSION, REDISMODULE_AUX_BEFORE_RDB));
  EXPECT_EQ(0, RMCK_IsIOError(io));

  // The registered spec and its alias are untouched by the discarded duplicates.
  EXPECT_EQ(1, Indexes_Count());
  EXPECT_EQ(spec_ref.rm, Indexes_LoadIndexSpecUnsafe("dup_alias_idx").rm);
  EXPECT_EQ(spec_ref.rm, IndexAlias_Get(alias).rm);
  ASSERT_EQ(1, array_len(spec->aliases));

  ASSERT_EQ(REDISMODULE_OK, IndexAlias_Del(alias, spec_ref, 0, &err));
  EXPECT_EQ(NULL, IndexAlias_Get(alias).rm);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
}

// The oldest layout that IndexSpec_LegacyRdbLoad reads aliases from, compacted doc table included.
static constexpr int kLegacyAliasEncver = LEGACY_INDEX_MAX_VERSION;
static_assert(kLegacyAliasEncver >= INDEX_MIN_ALIAS_VERSION &&
              kLegacyAliasEncver >= INDEX_MIN_COMPACTED_DOCTABLE_VERSION &&
              kLegacyAliasEncver < INDEX_DISK_VERSION);

// Writes a kLegacyAliasEncver spec with no fields, documents or terms, and one alias.
static void saveLegacySpecWithAlias(RedisModuleIO *io, const std::string &name,
                                    const std::string &alias) {
  RMCK_SaveStringBuffer(io, name.c_str(), name.size() + 1);
  RMCK_SaveUnsigned(io, INDEX_DEFAULT_FLAGS);
  RMCK_SaveUnsigned(io, 0);  // fields
  for (int i = 0; i < 10; i++) {
    RMCK_SaveUnsigned(io, 0);  // stats
  }
  RMCK_SaveUnsigned(io, 1);  // doc table size, which counts the unused doc id 0
  RMCK_SaveUnsigned(io, 0);  // doc table max doc id
  RMCK_SaveUnsigned(io, 0);  // doc table max size
  RMCK_SaveUnsigned(io, 0);  // terms
  RMCK_SaveUnsigned(io, 0);  // timeout
  RMCK_SaveUnsigned(io, 1);  // aliases
  RMCK_SaveStringBuffer(io, alias.c_str(), alias.size() + 1);
}

// The upgrade definition that FT.CONFIG's UPGRADE_INDEX would register for `name`.
static void addLegacyRule(const std::string &name, const char *scoreDefault) {
  SchemaRuleArgs *rule = (SchemaRuleArgs *)rm_calloc(1, sizeof(*rule));
  rule->type = rm_strdup(RULE_TYPE_HASH);
  rule->nprefixes = 1;
  rule->prefixes = (const char **)rm_malloc(sizeof(*rule->prefixes));
  rule->prefixes[0] = rm_strdup("legacy:");
  rule->score_default = scoreDefault ? rm_strdup(scoreDefault) : nullptr;
  HiddenString *key = NewHiddenString(name.c_str(), name.size(), false);
  dictAdd(legacySpecRules, key, rule);
  HiddenString_Free(key, false);
}

TEST_F(RdbMockTest, testLegacyIndexSpecPublishesAliasOnRegistration) {
  LegacyLoadScope legacyLoad;
  HiddenString *alias = NewHiddenString("legacy_alias", strlen("legacy_alias"), false);
  std::unique_ptr<HiddenString, void (*)(HiddenString *)> aliasGuard(
      alias, [](HiddenString *a) { HiddenString_Free(a, false); });
  addLegacyRule("legacy_alias_idx", nullptr);
  std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  saveLegacySpecWithAlias(io.get(), "legacy_alias_idx", "legacy_alias");

  dirtyStackForUninitializedQueryError();
  StrongRef loaded = {(RefManager *)IndexSpec_LegacyRdbLoad(io.get(), kLegacyAliasEncver)};
  ASSERT_NE(loaded.rm, nullptr);
  std::unique_ptr<RefManager, void (*)(RefManager *)> loadedGuard(loaded.rm, [](RefManager *rm) {
    IndexSpec *sp = (IndexSpec *)StrongRef_Get({rm});
    dictDelete(legacySpecDict, sp->specName);
    if (sp->definitionRegistry) {
      Indexes_RemoveSpecFromGlobals(sp->own_ref, false);
    } else {
      IndexSpec_RdbLoadDiscard(sp->own_ref);
    }
  });
  EXPECT_EQ(io->read_pos, io->buffer.size());
  EXPECT_EQ(RMCK_IsIOError(io.get()), 0);
  EXPECT_EQ(IndexAlias_Get(alias).rm, nullptr);
  const std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> beforeRegistration(
      Indexes_GetDefinition(alias), IndexSpecCache_Decref);
  EXPECT_EQ(beforeRegistration.get(), nullptr);
  ASSERT_TRUE(Indexes_RegisterSpec(loaded));
  EXPECT_EQ(IndexAlias_Get(alias).rm, loaded.rm);
  auto *sp = static_cast<IndexSpec *>(StrongRef_Get(loaded));
  std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> definition(
      Indexes_GetDefinition(alias), IndexSpecCache_Decref);
  EXPECT_EQ(definition.get(), sp->spcache);
  EXPECT_EQ(array_len(sp->aliases), 1);
}

// A legacy spec rejected during rule creation must leave no alias behind.
TEST_F(RdbMockTest, testLegacyIndexSpecRdbLoadFailureLeavesAliasUnpublished) {
  enum class Rule { Missing, InvalidScore };
  for (Rule rule : {Rule::Missing, Rule::InvalidScore}) {
    SCOPED_TRACE(::testing::Message()
                 << "rule=" << (rule == Rule::Missing ? "missing" : "invalid"));
    LegacyLoadScope legacyLoad;
    HiddenString *alias = NewHiddenString("legacy_alias", strlen("legacy_alias"), false);
    std::unique_ptr<HiddenString, void (*)(HiddenString *)> aliasGuard(
        alias, [](HiddenString *a) { HiddenString_Free(a, false); });
    if (rule == Rule::InvalidScore) {
      addLegacyRule("legacy_alias_idx", "2");
    }
    std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(RMCK_CreateRdbIO(),
                                                                 RMCK_FreeRdbIO);
    saveLegacySpecWithAlias(io.get(), "legacy_alias_idx", "legacy_alias");

    dirtyStackForUninitializedQueryError();
    EXPECT_EQ(IndexSpec_LegacyRdbLoad(io.get(), kLegacyAliasEncver), nullptr);
    EXPECT_EQ(dictSize(legacySpecDict), 0);
    EXPECT_EQ(IndexAlias_Get(alias).rm, nullptr);
    if (IndexAlias_Get(alias).rm) {
      // Keep the dangling entry away from later tests.
      dictDelete(AliasTable_g->d, alias);
    }
  }
}

TEST_F(RdbMockTest, testSynonymMapRdbSerialization) {
    // Create a SynonymMap and add some terms
    SynonymMap *smap = SynonymMap_New(false);
    ASSERT_TRUE(smap != nullptr);
    std::unique_ptr<SynonymMap, std::function<void(SynonymMap *)>> smapPtr(smap, [](SynonymMap *s) {
        SynonymMap_Free(s);
    });

    // Add terms to synonym groups
    const CharBuf group1_terms[] = {CB_LIT("hello"), CB_LIT("hi"), CB_LIT("greetings")};
    const CharBuf group2_terms[] = {CB_LIT("bye"), CB_LIT("goodbye"), CB_LIT("farewell")};
    // hello and bye belong to multiple groups
    const CharBuf group3_terms[] = {CB_LIT("hello"), CB_LIT("bye")};

    ASSERT_EQ(SYNONYM_MAP_OK, SynonymMap_Update(smap, group1_terms, 3, "greet"));
    ASSERT_EQ(SYNONYM_MAP_OK, SynonymMap_Update(smap, group2_terms, 3, "part"));
    ASSERT_EQ(SYNONYM_MAP_OK, SynonymMap_Update(smap, group3_terms, 2, "common"));

    // Verify the synonym map has the expected terms
    TermData *td = SynonymMap_GetIdsBySynonym_cstr(smap, "hello");
    ASSERT_TRUE(td != nullptr);
    // hello belongs to "greet" and "common"
    EXPECT_EQ(2, array_len(td->groupIds));

    // Create RDB IO context
    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    // Save synonym map to RDB
    SynonymMap_RdbSave(io, smap);
    EXPECT_EQ(0, RMCK_IsIOError(io));

    // Reset read position to load it back
    io->read_pos = 0;

    // Load synonym map from RDB
    SynonymMap *loadedSmap = (SynonymMap *)SynonymMap_RdbLoad(io, INDEX_CURRENT_VERSION);
    ASSERT_TRUE(loadedSmap != nullptr);
    std::unique_ptr<SynonymMap, std::function<void(SynonymMap *)>> loadedSmapPtr(loadedSmap, [](SynonymMap *s) {
        SynonymMap_Free(s);
    });
    EXPECT_EQ(0, RMCK_IsIOError(io));

    // Verify loaded synonym map has the same terms
    td = SynonymMap_GetIdsBySynonym_cstr(loadedSmap, "hello");
    ASSERT_TRUE(td != nullptr);
    EXPECT_EQ(2, array_len(td->groupIds));

    td = SynonymMap_GetIdsBySynonym_cstr(loadedSmap, "hi");
    ASSERT_TRUE(td != nullptr);
    EXPECT_EQ(1, array_len(td->groupIds));

    td = SynonymMap_GetIdsBySynonym_cstr(loadedSmap, "bye");
    ASSERT_TRUE(td != nullptr);
    EXPECT_EQ(2, array_len(td->groupIds));

    td = SynonymMap_GetIdsBySynonym_cstr(loadedSmap, "farewell");
    ASSERT_TRUE(td != nullptr);
    EXPECT_EQ(1, array_len(td->groupIds));
}

TEST_F(RdbMockTest, testSynonymMapRdbLoadExceedsTermsLimit) {
    // Test that loading a synonym map with more terms than MAX_SYNONYM_TERMS fails
    // The check is in SynonymMap_RdbLoad at the dict_size level

    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    // Write dict_size that exceeds MAX_SYNONYM_TERMS
    uint64_t dict_size = MAX_SYNONYM_TERMS + 1;
    RMCK_SaveUnsigned(io, dict_size);

    // Write some dummy data to prove failure is from limit check, not EOF
    const char *term = "test_term";
    RMCK_SaveStringBuffer(io, term, strlen(term) + 1);

    // Reset read position
    io->read_pos = 0;

    // Capture stderr to verify the error message
    testing::internal::CaptureStderr();

    // Try to load - should fail due to exceeding MAX_SYNONYM_TERMS
    SynonymMap *loadedSmap = (SynonymMap *)SynonymMap_RdbLoad(io, INDEX_CURRENT_VERSION);
    EXPECT_TRUE(loadedSmap == nullptr) << "Expected RDB load to fail when terms exceed limit";

    // Verify the error message was logged to stderr
    std::string stderr_output = testing::internal::GetCapturedStderr();
    std::string expected = "RDB Load: Synonym map size (" +
        std::to_string(dict_size) +
        ") exceeds maximum allowed (" +
        std::to_string(MAX_SYNONYM_TERMS) + ")";
    EXPECT_TRUE(stderr_output.find(expected) != std::string::npos)
        << "Expected: " << expected << ", got: " << stderr_output;
}

TEST_F(RdbMockTest, testTermDataRdbLoadExceedsGroupIdsLimit) {
    // Test that loading term data with more group IDs than MAX_SYNONYM_GROUP_IDS fails
    // The check is in TermData_RdbLoad at the group IDs level

    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    // Write term string
    const char *term = "test_term";
    RMCK_SaveStringBuffer(io, term, strlen(term) + 1);

    // Write number of group IDs - exceeds the limit
    uint64_t num_group_ids = MAX_SYNONYM_GROUP_IDS + 1;
    RMCK_SaveUnsigned(io, num_group_ids);

    // Write some dummy data to prove failure is from limit check, not EOF
    const char *dummy = "dummy_group";
    RMCK_SaveStringBuffer(io, dummy, strlen(dummy) + 1);

    // Reset read position
    io->read_pos = 0;

    // Capture stderr to verify the error message
    testing::internal::CaptureStderr();

    // Try to load - should fail due to exceeding MAX_SYNONYM_GROUP_IDS
    TermData *td = TermData_RdbLoad(io, INDEX_CURRENT_VERSION);
    EXPECT_TRUE(td == nullptr) << "Expected RDB load to fail when synonym groups exceed limit";

    // Verify the error message was logged to stderr
    std::string stderr_output = testing::internal::GetCapturedStderr();
    std::string expected = "RDB Load: Synonym group IDs (" +
        std::to_string(num_group_ids) +
        ") exceeds maximum allowed (" +
        std::to_string(MAX_SYNONYM_GROUP_IDS) + ")";
    EXPECT_TRUE(stderr_output.find(expected) != std::string::npos)
        << "Expected: " << expected << ", got: " << stderr_output;
}

TEST_F(RdbMockTest, testSynonymMapRdbLoadValidGroupIds) {
    // Test that loading a synonym map with valid group IDs succeeds
    // We manually craft an RDB payload with a valid number of group IDs

    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    // Write RDB data: dict_size, then for each term: term_string, num_group_ids, group_id_strings...
    uint64_t dict_size = 1;  // One term
    RMCK_SaveUnsigned(io, dict_size);

    // Write term data
    const char *term = "test_term";
    RMCK_SaveStringBuffer(io, term, strlen(term) + 1);  // +1 for null terminator

    // Write number of group IDs
    uint64_t num_group_ids = 2;
    RMCK_SaveUnsigned(io, num_group_ids);

    // Write the actual group ID strings (without the ~ prefix, as that's added during load)
    const char *group1 = "group1";
    const char *group2 = "group2";
    RMCK_SaveStringBuffer(io, group1, strlen(group1) + 1);
    RMCK_SaveStringBuffer(io, group2, strlen(group2) + 1);

    // Reset read position
    io->read_pos = 0;

    // Load should succeed
    SynonymMap *loadedSmap = (SynonymMap *)SynonymMap_RdbLoad(io, INDEX_CURRENT_VERSION);
    ASSERT_TRUE(loadedSmap != nullptr) << "Expected RDB load to succeed with valid group IDs";
    std::unique_ptr<SynonymMap, std::function<void(SynonymMap *)>> loadedSmapPtr(loadedSmap, [](SynonymMap *s) {
        SynonymMap_Free(s);
    });
    EXPECT_EQ(0, RMCK_IsIOError(io));

    // Verify the loaded data
    TermData *td = SynonymMap_GetIdsBySynonym_cstr(loadedSmap, "test_term");
    ASSERT_TRUE(td != nullptr);
    EXPECT_EQ(2, array_len(td->groupIds));
}

TEST_F(RdbMockTest, testSynonymMapRdbLoadDuplicateTerms) {
  for (int encver : {INDEX_MIN_WITH_SYNONYMS_INT_GROUP_ID, INDEX_CURRENT_VERSION}) {
    SCOPED_TRACE(encver);
    std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(RMCK_CreateRdbIO(),
                                                                 RMCK_FreeRdbIO);
    ASSERT_NE(io, nullptr);
    const bool integerGroups = encver <= INDEX_MIN_WITH_SYNONYMS_INT_GROUP_ID;
    if (integerGroups) RMCK_SaveUnsigned(io.get(), 0);
    RMCK_SaveUnsigned(io.get(), 3);
    const char *terms[] = {"duplicate", "duplicate", "unique"};
    const char *groups[] = {"1", "2", "3"};
    for (size_t i = 0; i < std::size(terms); ++i) {
      if (integerGroups) RMCK_SaveUnsigned(io.get(), 0);
      RMCK_SaveStringBuffer(io.get(), terms[i], strlen(terms[i]) + 1);
      RMCK_SaveUnsigned(io.get(), 1);
      if (integerGroups) {
        RMCK_SaveUnsigned(io.get(), i + 1);
      } else {
        RMCK_SaveStringBuffer(io.get(), groups[i], 1);
      }
    }
    io->read_pos = 0;
    std::unique_ptr<SynonymMap, decltype(&SynonymMap_Free)> smap(
        static_cast<SynonymMap *>(SynonymMap_RdbLoad(io.get(), encver)), SynonymMap_Free);
    ASSERT_NE(smap, nullptr);
    EXPECT_EQ(RMCK_IsIOError(io.get()), 0);
    EXPECT_EQ(dictSize(smap->h_table), 2);
    // Preserve the first duplicate's IDs and continue loading the following term.
    TermData *duplicate = SynonymMap_GetIdsBySynonym_cstr(smap.get(), "duplicate");
    ASSERT_NE(duplicate, nullptr);
    ASSERT_EQ(array_len(duplicate->groupIds), 1);
    EXPECT_STREQ(duplicate->groupIds[0], "~1");
    TermData *unique = SynonymMap_GetIdsBySynonym_cstr(smap.get(), "unique");
    ASSERT_NE(unique, nullptr);
    ASSERT_EQ(array_len(unique->groupIds), 1);
    EXPECT_STREQ(unique->groupIds[0], "~3");
  }
}

TEST_F(RdbMockTest, testTrieRdbLoadMoreThan65535Elements) {
    // Test that a trie with more than 65535 (UINT16_MAX) elements can be
    // saved and loaded correctly from RDB.

    const size_t NUM_ELEMENTS = 65536 + 100;  // Just over UINT16_MAX
    const char *MIDDLE = "_dictionary_entry_with_a_long_string_to_stress_test_the_trie_node_allocation_";

    // Create a trie and populate it with many elements
    Trie *originalTrie = NewTrie(NULL, Trie_Sort_Lex);
    ASSERT_TRUE(originalTrie != nullptr);
    std::unique_ptr<Trie, std::function<void(Trie *)>> originalTriePtr(originalTrie, [](Trie *t) {
        TrieType_Free(t);
    });

    // Insert NUM_ELEMENTS entries using longer strings with number as prefix
    // AND suffix. This creates more unique trie paths instead of one prefix
    // node with many children
    for (size_t i = 0; i < NUM_ELEMENTS; i++) {
        char buf[160];
        snprintf(buf, sizeof(buf), "%zu%s%zu", i, MIDDLE, i);
        Trie_InsertStringBuffer(originalTrie, buf, strlen(buf), 1.0, 0, NULL, 0);
    }

    ASSERT_EQ(NUM_ELEMENTS, Trie_Size(originalTrie));

    // Create RDB IO context
    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    // Save the trie to RDB (without payloads, like dictionary)
    TrieType_GenericSave(io, originalTrie, 0, false);
    EXPECT_EQ(0, RMCK_IsIOError(io));

    // Reset read position to load it back
    io->read_pos = 0;

    // Load the trie from RDB
    Trie *loadedTrie = (Trie *)TrieType_GenericLoad(io, 0, false, Trie_Sort_Lex);
    ASSERT_TRUE(loadedTrie != nullptr) << "Failed to load trie with more than 65535 elements";
    std::unique_ptr<Trie, std::function<void(Trie *)>> loadedTriePtr(loadedTrie, [](Trie *t) {
        TrieType_Free(t);
    });
    EXPECT_EQ(0, RMCK_IsIOError(io));

    // Verify the loaded trie has the correct size
    EXPECT_EQ(NUM_ELEMENTS, Trie_Size(loadedTrie));
}

TEST_F(RdbMockTest, testTriePayloadNoOverflow) {
    // Test that triePayload_New correctly handles large payloads without
    // overflow

    // Create RDB IO context
    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    // Test 1: Normal payload - should succeed
    {
        const char *normal_payload = "This is a normal payload";
        size_t normal_len = strlen(normal_payload);

        // Save a trie entry with normal payload
        RMCK_SaveUnsigned(io, 1);  // 1 element
        RMCK_SaveStringBuffer(io, "test", 5);  // key with null terminator
        RMCK_SaveDouble(io, 1.0);  // score
        RMCK_SaveStringBuffer(io, normal_payload, normal_len + 1);  // payload with null terminator

        io->read_pos = 0;
        Trie *trie = (Trie *)TrieType_GenericLoad(io, 1, false, Trie_Sort_Lex);  // loadPayloads = 1
        ASSERT_TRUE(trie != nullptr) << "Failed to load trie with normal payload";
        EXPECT_EQ(1, Trie_Size(trie));
        TrieType_Free(trie);
    }

    // Test 2: Large but valid payload (1MB) - should succeed
    RMCK_ResetRdbIO(io);
    {
        const size_t large_size = 1024 * 1024;  // 1MB
        std::vector<char> large_payload(large_size, 'A');
        large_payload[large_size - 1] = '\0';

        // Save a trie entry with large payload
        RMCK_SaveUnsigned(io, 1);  // 1 element
        RMCK_SaveStringBuffer(io, "large", 6);  // key with null terminator
        RMCK_SaveDouble(io, 1.0);  // score
        RMCK_SaveStringBuffer(io, large_payload.data(), large_size);  // payload with null terminator

        io->read_pos = 0;
        Trie *trie = (Trie *)TrieType_GenericLoad(io, 1, false, Trie_Sort_Lex);  // loadPayloads = 1
        ASSERT_TRUE(trie != nullptr) << "Failed to load trie with 1MB payload";
        EXPECT_EQ(1, Trie_Size(trie));
        TrieType_Free(trie);
    }

    // Test 3: Maximum valid uint32_t payload length - should handle gracefully
    // Note: We can't actually allocate UINT32_MAX bytes in a test, but we can
    // verify the RDB load handles the size correctly
    RMCK_ResetRdbIO(io);
    {
        // Create a malicious RDB with a payload length that would cause overflow
        // if not properly checked: UINT32_MAX
        RMCK_SaveUnsigned(io, 1);  // 1 element
        RMCK_SaveStringBuffer(io, "overflow", 9);  // key with null terminator
        RMCK_SaveDouble(io, 1.0);  // score

        // Save a payload length of UINT32_MAX (this would overflow when adding 1)
        RMCK_SaveUnsigned(io, UINT32_MAX);

        io->read_pos = 0;
        Trie *trie = (Trie *)TrieType_GenericLoad(io, 1, false, Trie_Sort_Lex);  // loadPayloads = 1

        // The load should fail gracefully (return NULL) rather than crash
        // due to integer overflow in the allocation
        EXPECT_TRUE(trie == nullptr) << "Expected RDB load to fail with UINT32_MAX payload length";
    }
}

TEST_F(RdbMockTest, testTriePayloadOverflowDirectInsert) {
    // Test that Trie_InsertRune correctly detects payload overflow
    // when payload length would cause uint32_t overflow in allocation.
    //
    // LIMITATION: This overflow check is impractical to trigger via FT.SUGADD
    // command:
    // - Redis defaults to 512MB max string size (proto-max-bulk-len), though
    //   it is configurable
    // - The overflow requires payload size > ~4GB (UINT32_MAX - sizeof(TriePayload) - 1)
    // - Even if proto-max-bulk-len is increased, allocating ~4GB for a single
    //   suggestion payload would likely fail due to memory constraints before
    //   reaching the overflow check
    //
    // The overflow check exists to protect against:
    // 1. Malicious/corrupted RDB files with crafted payload lengths
    // 2. Internal API misuse where payload.len could be set to an invalid value
    //
    // This test exercises the overflow check directly via
    // Trie_InsertStringBuffer with artificially large payload.len values
    // (without actually allocating memory).

    // Create a trie
    Trie *trie = NewTrie(NULL, Trie_Sort_Score);
    ASSERT_TRUE(trie != nullptr);
    std::unique_ptr<Trie, std::function<void(Trie *)>> triePtr(trie, [](Trie *t) {
        TrieType_Free(t);
    });

    // Test 1: Normal payload insertion should succeed
    {
        const char *key = "normal_key";
        const char *payload_data = "normal_payload";
        RSPayload payload = {
            .data = const_cast<char*>(payload_data),
            .len = strlen(payload_data)
        };

        int rc = Trie_InsertStringBuffer(trie, key, strlen(key), 1.0, 0, &payload, 0);
        EXPECT_EQ(TRIE_OK_NEW, rc) << "Normal payload insertion should succeed";
        EXPECT_EQ(1, Trie_Size(trie));
    }

    // Test 2: Payload with length that would overflow uint32_t should fail
    // The overflow check is: sizeof(TriePayload) + 1 + plen > UINT32_MAX
    // sizeof(TriePayload) is 4 (for the uint32_t len field)
    // So overflow occurs when plen > UINT32_MAX - 5
    {
        const char *key = "overflow_key";
        char dummy_data = 'X';  // Non-NULL pointer to trigger the overflow check
        RSPayload payload = {
            .data = &dummy_data,
            // This will overflow: 4 + 1 + (UINT32_MAX - 4) > UINT32_MAX
            .len = static_cast<size_t>(UINT32_MAX) - 4
        };

        int rc = Trie_InsertStringBuffer(trie, key, strlen(key), 1.0, 0, &payload, 0);
        EXPECT_EQ(TRIE_ERR_PAYLOAD_OVERFLOW, rc) << "Payload overflow should be detected";
        EXPECT_EQ(1, Trie_Size(trie)) << "Trie size should not change on failed insert";
    }

    // Test 3: Payload with SIZE_MAX length should also fail (extreme case)
    {
        const char *key = "extreme_key";
        char dummy_data = 'Y';
        RSPayload payload = {
            .data = &dummy_data,
            .len = SIZE_MAX
        };

        int rc = Trie_InsertStringBuffer(trie, key, strlen(key), 1.0, 0, &payload, 0);
        EXPECT_EQ(TRIE_ERR_PAYLOAD_OVERFLOW, rc) << "SIZE_MAX payload should trigger overflow";
        EXPECT_EQ(1, Trie_Size(trie)) << "Trie size should not change on failed insert";
    }

}

TEST_F(RdbMockTest, testSchemaPrefixesRdbLoadExceedsLimit) {
    // Test that loading schema rules with more prefixes than
    // MAX_SCHEMA_PREFIXES fails.
    // This exercises the RDB load path in SchemaRule_RdbLoad (src/rules.c).

    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    // Craft RDB data with prefixes exceeding MAX_SCHEMA_PREFIXES (1024)
    // RDB format for SchemaRule:
    //   1. type string (e.g., "HASH")
    //   2. number of prefixes (uint64)
    //   3. prefix strings...

    // Write type string
    const char *type = "HASH";
    RMCK_SaveStringBuffer(io, type, strlen(type) + 1);

    // Write number of prefixes exceeding the limit
    uint64_t nprefixes = MAX_SCHEMA_PREFIXES + 1;
    RMCK_SaveUnsigned(io, nprefixes);

    // Write some dummy prefix data to prove failure is from limit check, not EOF
    const char *prefix = "prefix:";
    RMCK_SaveStringBuffer(io, prefix, strlen(prefix) + 1);

    // Reset read position
    io->read_pos = 0;

    // Create QueryError to capture the error message
    QueryError status = QueryError_Default();

    // Try to load - should fail due to exceeding MAX_SCHEMA_PREFIXES
    // We pass an invalid StrongRef since we expect failure before it's used
    StrongRef dummy_ref = INVALID_STRONG_REF;
    int rc = SchemaRule_RdbLoad(dummy_ref, io, INDEX_CURRENT_VERSION, &status);

    EXPECT_EQ(REDISMODULE_ERR, rc) << "Expected RDB load to fail when prefixes exceed limit";
    EXPECT_TRUE(QueryError_HasError(&status)) << "Expected QueryError to be set";

    // Verify the error message mentions the limit
    const char *err_msg = QueryError_GetUserError(&status);
    EXPECT_TRUE(err_msg != nullptr);
    if (err_msg) {
        std::string expected = "RDB Load: Number of prefixes (" +
            std::to_string(MAX_SCHEMA_PREFIXES + 1) +
            ") exceeds maximum allowed (" +
            std::to_string(MAX_SCHEMA_PREFIXES) + ")";
        EXPECT_TRUE(strstr(err_msg, expected.c_str()) != nullptr)
            << "Expected: " << expected << ", got: " << err_msg;
    }

    QueryError_ClearError(&status);
}

// A schema rule whose persisted default language is not a language must fail
// to load, not be loaded with some other language in its place.
TEST_F(RdbMockTest, testSchemaRuleRdbLoadRejectsInvalidDefaultLanguage) {
    // 1 << 32 narrows to RS_LANG_ENGLISH, so it shows the check runs on the
    // value as stored rather than after the cast to RSLanguage.
    const uint64_t invalid[] = {RS_LANG_UNSUPPORTED, RS_LANG_UNSET, (uint64_t)1 << 32};
    for (uint64_t lang : invalid) {
        RedisModuleIO *io = RMCK_CreateRdbIO();
        std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
            RMCK_FreeRdbIO(io);
        });
        ASSERT_TRUE(io != nullptr);

        const char *type = "HASH";
        RMCK_SaveStringBuffer(io, type, strlen(type) + 1);
        RMCK_SaveUnsigned(io, 0);  // prefixes
        for (int i = 0; i < 4; ++i) {
            RMCK_SaveUnsigned(io, 0);  // no filter, language, score, or payload field
        }
        RMCK_SaveDouble(io, 1.0);  // score_default
        RMCK_SaveUnsigned(io, lang);
        RMCK_SaveUnsigned(io, 0);  // index_all
        io->read_pos = 0;

        QueryError status = QueryError_Default();
        // The rejection comes before the rule is attached, so the ref is never used.
        int rc = SchemaRule_RdbLoad(INVALID_STRONG_REF, io, INDEX_CURRENT_VERSION, &status);

        EXPECT_EQ(REDISMODULE_ERR, rc) << "language " << lang << " was accepted";
        const char *err_msg = QueryError_GetUserError(&status);
        ASSERT_TRUE(err_msg != nullptr) << "language " << lang;
        std::string expected = "RDB Load: Invalid default language (" + std::to_string(lang) + ")";
        EXPECT_NE(std::string(err_msg).find(expected), std::string::npos)
            << "Expected: " << expected << ", got: " << err_msg;
        QueryError_ClearError(&status);
    }
}

// Prefixes are binary-safe: RDB load must restore each one byte-for-byte,
// including embedded and trailing NULs, dropping only the NUL the saver
// appends. Covers both the on-stack and the heap-allocated prefix buffers.
TEST_F(RdbMockTest, testSchemaRuleRdbLoadKeepsBinaryPrefixes) {
    for (size_t nprefixes : {size_t{4}, size_t{40}}) {
        std::vector<std::string> expected = {std::string("a\0b", 3), std::string("\0", 1), "",
                                             std::string("x\0", 2)};
        while (expected.size() < nprefixes) {
            expected.push_back("p" + std::to_string(expected.size()));
        }

        const char *args[] = {"SCHEMA", "title", "TEXT"};
        QueryError err = QueryError_Default();
        StrongRef ref = IndexSpec_ParseC(NULL, "binary_prefix_idx", args, std::size(args), &err);
        ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
        IndexSpec *spec = (IndexSpec *)StrongRef_Get(ref);
        ASSERT_TRUE(spec != nullptr);
        std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> specPtr(
            spec, [](IndexSpec *s) { StrongRef_Release(s->own_ref); });
        // SchemaRule_RdbLoad attaches a new rule to the spec, so drop the parsed one.
        SchemaPrefixes_RemoveSpec(ref);
        SchemaRule_Free(spec->rule);
        spec->rule = nullptr;

        RedisModuleIO *io = RMCK_CreateRdbIO();
        std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(
            io, [](RedisModuleIO *x) { RMCK_FreeRdbIO(x); });
        ASSERT_TRUE(io != nullptr);
        const char *type = "HASH";
        RMCK_SaveStringBuffer(io, type, strlen(type) + 1);
        RMCK_SaveUnsigned(io, expected.size());
        for (const std::string &prefix : expected) {
            // Same encoding as HiddenUnicodeString_SaveToRdb: the bytes plus a NUL.
            RMCK_SaveStringBuffer(io, prefix.c_str(), prefix.size() + 1);
        }
        for (int i = 0; i < 4; ++i) {
            RMCK_SaveUnsigned(io, 0);  // no filter, language, score, or payload field
        }
        RMCK_SaveDouble(io, 1.0);  // score_default
        RMCK_SaveUnsigned(io, DEFAULT_LANGUAGE);
        RMCK_SaveUnsigned(io, 0);  // index_all
        io->read_pos = 0;

        QueryError status = QueryError_Default();
        ASSERT_EQ(REDISMODULE_OK, SchemaRule_RdbLoad(ref, io, INDEX_CURRENT_VERSION, &status))
            << QueryError_GetUserError(&status);
        ASSERT_TRUE(spec->rule != nullptr);
        ASSERT_EQ(expected.size(), array_len(spec->rule->prefixes));
        for (size_t i = 0; i < expected.size(); ++i) {
            size_t len = 0;
            const char *prefix = HiddenUnicodeString_GetUnsafe(spec->rule->prefixes[i], &len);
            EXPECT_EQ(expected[i], std::string(prefix, len)) << "prefix " << i;
        }
    }
}

TEST_F(RdbMockTest, testSchemaRuleDefaultLanguageRdbRoundtrip) {
    for (int lang = 0; lang < RS_LANG_UNSUPPORTED; ++lang) {
        const char *name = RSLanguage_ToString((RSLanguage)lang);
        ASSERT_TRUE(name != nullptr) << "language " << lang;
        const char *args[] = {"LANGUAGE", name, "SCHEMA", "title", "TEXT"};
        QueryError err = QueryError_Default();
        StrongRef original_ref = IndexSpec_ParseC(NULL, "lang_idx", args, std::size(args), &err);
        ASSERT_FALSE(QueryError_HasError(&err)) << name << ": " << QueryError_GetUserError(&err);
        IndexSpec *spec = (IndexSpec *)StrongRef_Get(original_ref);
        ASSERT_TRUE(spec != nullptr);
        std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> specPtr(
            spec, [](IndexSpec *s) { StrongRef_Release(s->own_ref); });
        ASSERT_EQ(lang, spec->rule->lang_default) << name;

        RedisModuleIO *io = RMCK_CreateRdbIO();
        std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(
            io, [](RedisModuleIO *x) { RMCK_FreeRdbIO(x); });
        ASSERT_TRUE(io != nullptr);
        IndexSpec_RdbSave(io, spec, 0);
        ASSERT_EQ(0, RMCK_IsIOError(io));

        io->read_pos = 0;
        QueryError status = QueryError_Default();
        IndexSpec *loaded = IndexSpec_RdbLoad(io, INDEX_CURRENT_VERSION, false, &status);
        ASSERT_TRUE(loaded != nullptr) << name << ": " << QueryError_GetUserError(&status);
        std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> loadedPtr(
            loaded, [](IndexSpec *s) { StrongRef_Release(s->own_ref); });
        EXPECT_EQ(lang, loaded->rule->lang_default) << name;
    }
}

TEST_F(RdbMockTest, testDocTableLegacyRdbLoadOverflow) {
    // Test that DocTable_LegacyRdbLoad correctly handles allocation overflow
    // when maxDocId > maxSize and the allocation would overflow.
    //
    // The overflow check is: t->cap * sizeof(DMDChain) > SIZE_MAX
    // We craft RDB data with a maxSize that would cause this overflow.

    RedisModuleIO *io = RMCK_CreateRdbIO();
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(io, [](RedisModuleIO *io) {
        RMCK_FreeRdbIO(io);
    });
    ASSERT_TRUE(io != nullptr);

    // Create a DocTable with initial small capacity
    // Use NewDocTable directly to avoid RSGlobalConfig dependency
    DocTable t = NewDocTable(16, 1000000, false);
    std::unique_ptr<DocTable, std::function<void(DocTable *)>> tablePtr(&t, [](DocTable *t) {
        DocTable_Free(t);
    });

    // Craft RDB data that will trigger the overflow check:
    // - size: 2 (at least 1 document to load)
    // - maxDocId: SIZE_MAX (very large, will be > maxSize)
    // - maxSize: (SIZE_MAX / sizeof(DMDChain)) + 1 (will cause overflow in allocation)
    //
    // RDB format for legacy DocTable (encver >= INDEX_MIN_COMPACTED_DOCTABLE_VERSION):
    //   1. size (uint64)
    //   2. maxDocId (uint64)
    //   3. maxSize (uint64)
    //   4. document entries...

    uint64_t size = 2;
    uint64_t maxDocId = SIZE_MAX;
    // Calculate a maxSize that will cause overflow: cap * sizeof(DMDChain) > SIZE_MAX
    // sizeof(DMDChain) is typically 8 bytes (pointer to DLLIST2)
    uint64_t maxSize = (SIZE_MAX / sizeof(DMDChain)) + 1;

    RMCK_SaveUnsigned(io, size);
    RMCK_SaveUnsigned(io, maxDocId);
    RMCK_SaveUnsigned(io, maxSize);

    // Write some dummy document data (won't be reached due to early return)
    const char *docKey = "doc:1";
    RMCK_SaveStringBuffer(io, docKey, strlen(docKey));

    // Reset read position
    io->read_pos = 0;

    // Capture stderr to verify the error message
    testing::internal::CaptureStderr();

    // Try to load - should fail due to allocation overflow
    int rc = DocTable_LegacyRdbLoad(&t, io, INDEX_MIN_COMPACTED_DOCTABLE_VERSION);
    EXPECT_EQ(REDISMODULE_ERR, rc) << "Expected DocTable_LegacyRdbLoad to fail on allocation overflow";

    // Verify the error message was logged
    std::string stderr_output = testing::internal::GetCapturedStderr();
    EXPECT_TRUE(stderr_output.find("DocTable_LegacyRdbLoad: allocation overflow") != std::string::npos)
        << "Expected overflow error message, got: " << stderr_output;

    // Verify the DocTable is in a safe state after failure
    // buckets should be NULL and cap should be 0
    EXPECT_TRUE(t.buckets == nullptr) << "buckets should be NULL after overflow error";
    EXPECT_EQ(0, t.cap) << "cap should be 0 after overflow error";
}

// Returns the index of the (single) vector field in `spec`, or -1 if not found.
static int findVectorField(const IndexSpec *spec) {
    for (int i = 0; i < spec->numFields; i++) {
        if (FIELD_IS(&spec->fields[i], INDEXFLD_T_VECTOR)) {
            return i;
        }
    }
    return -1;
}

// Round-trip an HNSW field's diskCtx.rerank through IndexSpec_RdbSave +
// IndexSpec_RdbLoad and check both possible values survive. Flow tests can't
// reach this path because diskCtx.indexName is only set when isFlex==true
// (Enterprise-only), so this is the only place we exercise the new
// INDEX_VECTOR_RERANK_VERSION byte end-to-end in OSS CI.
TEST_F(RdbMockTest, testHnswRerankRdbRoundtrip) {
    const char *args[] = {
        "SCHEMA", "v", "VECTOR", "HNSW", "6",
        "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2",
    };
    for (bool initialRerank : {true, false}) {
        QueryError err = QueryError_Default();
        StrongRef original_ref = IndexSpec_ParseC(
            NULL, "rerank_idx", args, sizeof(args) / sizeof(const char *), &err);
        ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
        IndexSpec *spec = (IndexSpec *)StrongRef_Get(original_ref);
        ASSERT_TRUE(spec != nullptr);
        std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> specPtr(
            spec, [](IndexSpec *s) { StrongRef_Release(s->own_ref); });

        // FT.CREATE only stores rerank into diskCtx when sp->diskSpec is set
        // (i.e. isFlex). isFlex is false here, so set the field directly so
        // RdbSave has a known value to persist.
        int vfIdx = findVectorField(spec);
        ASSERT_GE(vfIdx, 0) << "vector field not found in parsed spec";
        spec->fields[vfIdx].vectorOpts.diskCtx.rerank = initialRerank;

        RedisModuleIO *io = RMCK_CreateRdbIO();
        std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(
            io, [](RedisModuleIO *x) { RMCK_FreeRdbIO(x); });
        ASSERT_TRUE(io != nullptr);

        IndexSpec_RdbSave(io, spec, 0);
        EXPECT_EQ(0, RMCK_IsIOError(io));

        io->read_pos = 0;
        QueryError status = QueryError_Default();
        IndexSpec *loaded = IndexSpec_RdbLoad(io, INDEX_CURRENT_VERSION, false, &status);
        ASSERT_TRUE(loaded != nullptr)
            << "load failed for rerank=" << initialRerank
            << ": " << QueryError_GetUserError(&status);
        std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> loadedPtr(
            loaded, [](IndexSpec *s) { StrongRef_Release(s->own_ref); });
        EXPECT_FALSE(QueryError_HasError(&status)) << QueryError_GetUserError(&status);
        EXPECT_EQ(0, RMCK_IsIOError(io));

        int loadedVfIdx = findVectorField(loaded);
        ASSERT_GE(loadedVfIdx, 0) << "vector field not found in loaded spec";
        EXPECT_EQ(initialRerank, loaded->fields[loadedVfIdx].vectorOpts.diskCtx.rerank)
            << "rerank did not round-trip (expected " << initialRerank << ")";
    }
}

TEST_F(RdbMockTest, testHnswSq8ParamsRdbRoundtripAndLegacyDefaults) {
  std::array args{
      "SCHEMA", "v",  "VECTOR",          "HNSW", "10",          "TYPE", "FLOAT32",
      "DIM",    "64", "DISTANCE_METRIC", "L2",   "COMPRESSION", "SQ8",  "TRAINING_THRESHOLD",
      "2048",
  };
  QueryError err = QueryError_Default();
  StrongRef originalRef = IndexSpec_ParseC(nullptr, "hnsw_sq8_idx", args.data(), args.size(), &err);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  auto *original = static_cast<IndexSpec *>(StrongRef_Get(originalRef));
  ASSERT_TRUE(original != nullptr);
  std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> originalPtr(
      original, [](const IndexSpec *spec) { StrongRef_Release(spec->own_ref); });

  RedisModuleIO *io = RMCK_CreateRdbIO();
  ASSERT_TRUE(io != nullptr);
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(
      io, [](RedisModuleIO *rdb) { RMCK_FreeRdbIO(rdb); });

  IndexSpec_RdbSave(io, original, 0);
  ASSERT_EQ(0, RMCK_IsIOError(io));
  io->read_pos = 0;

  QueryError status = QueryError_Default();
  IndexSpec *loaded = IndexSpec_RdbLoad(io, INDEX_CURRENT_VERSION, false, &status);
  ASSERT_TRUE(loaded != nullptr) << QueryError_GetUserError(&status);
  std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> loadedPtr(
      loaded, [](const IndexSpec *spec) { StrongRef_Release(spec->own_ref); });

  int loadedFieldIndex = findVectorField(loaded);
  ASSERT_GE(loadedFieldIndex, 0);
  const TieredIndexParams *loadedTiered =
      &loaded->fields[loadedFieldIndex].vectorOpts.vecSimParams.algoParams.tieredParams;
  EXPECT_EQ(VecSimQuant_SQ8, loadedTiered->primaryIndexParams->algoParams.hnswParams.quantType);
  EXPECT_EQ(2048u, loadedTiered->specificParams.tieredHnswParams.QuantNormalizationSetSize);

  // Version 4 ended immediately after epsilon in the HNSW branch. Loading that exact legacy
  // layout must synthesize the pre-SQ8 defaults rather than reading nonexistent fields.
  RedisModuleIO *legacyIo = RMCK_CreateRdbIO();
  ASSERT_TRUE(legacyIo != nullptr);
  std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> legacyIoPtr(
      legacyIo, [](RedisModuleIO *rdb) { RMCK_FreeRdbIO(rdb); });
  RMCK_SaveUnsigned(legacyIo, VecSimAlgo_TIERED);
  RMCK_SaveUnsigned(legacyIo, VecSimAlgo_HNSWLIB);
  RMCK_SaveUnsigned(legacyIo, 0);  // swapJobThreshold
  RMCK_SaveUnsigned(legacyIo, VecSimType_FLOAT32);
  RMCK_SaveUnsigned(legacyIo, 64);  // dim
  RMCK_SaveUnsigned(legacyIo, VecSimMetric_L2);
  RMCK_SaveUnsigned(legacyIo, 0);  // multi
  RMCK_SaveUnsigned(legacyIo, HNSW_DEFAULT_M);
  RMCK_SaveUnsigned(legacyIo, HNSW_DEFAULT_EF_C);
  RMCK_SaveUnsigned(legacyIo, HNSW_DEFAULT_EF_RT);
  RMCK_SaveDouble(legacyIo, HNSW_DEFAULT_EPSILON);
  legacyIo->read_pos = 0;

  VecSimParams legacyParams = {};
  ASSERT_EQ(REDISMODULE_OK, VecSim_RdbLoad_v4(legacyIo, &legacyParams, originalRef, "v", 0));
  const HNSWParams *legacyHnsw =
      &legacyParams.algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams;
  EXPECT_EQ(VecSimQuant_NONE, legacyHnsw->quantType);
  EXPECT_EQ(0u, legacyParams.algoParams.tieredParams.specificParams.tieredHnswParams
                    .QuantNormalizationSetSize);
  EXPECT_EQ(legacyIo->buffer.size(), legacyIo->read_pos);
  VecSimParams_Cleanup(&legacyParams);
}

TEST_F(RdbMockTest, testVectorDimensionOverflow) {
  for (const char *algorithm : {"FLAT", "HNSW", "SVS-VAMANA"}) {
    for (size_t dim : {SIZE_MAX / 4 + 2, SIZE_MAX / 8 + 1}) {
      SCOPED_TRACE(::testing::Message() << algorithm << " dim=" << dim);
      std::string dimension = std::to_string(dim);
      std::array args{"SCHEMA",  "v",   "VECTOR",          algorithm,         "6",     "TYPE",
                      "FLOAT32", "DIM", dimension.c_str(), "DISTANCE_METRIC", "COSINE"};
      QueryError err = QueryError_Default();
      StrongRef ref = IndexSpec_ParseC(nullptr, "overflow", args.data(), args.size(), &err);
      EXPECT_EQ(nullptr, StrongRef_Get(ref));
      EXPECT_STREQ("SEARCH_QUERY_BAD Invalid vector DIM: vector size is too large",
                   QueryError_GetUserError(&err));
      if (StrongRef_Get(ref)) StrongRef_Release(ref);
      QueryError_ClearError(&err);
    }
  }
}

TEST_F(RdbMockTest, testLegacyVectorDimensionOverflow) {
  for (auto algorithm : {VecSimAlgo_BF, VecSimAlgo_HNSWLIB}) {
    for (int version : {1, 2}) {
      RedisModuleIO *io = RMCK_CreateRdbIO();
      RMCK_SaveUnsigned(io, algorithm);
      RMCK_SaveUnsigned(io, VecSimType_FLOAT32);
      RMCK_SaveUnsigned(io, SIZE_MAX / 4 + 2);
      RMCK_SaveUnsigned(io, VecSimMetric_Cosine);
      if (version == 2) RMCK_SaveUnsigned(io, 0);
      RMCK_SaveUnsigned(io, 0);
      RMCK_SaveUnsigned(io, algorithm == VecSimAlgo_BF ? 1024 : HNSW_DEFAULT_M);
      if (algorithm == VecSimAlgo_HNSWLIB) {
        RMCK_SaveUnsigned(io, HNSW_DEFAULT_EF_C);
        RMCK_SaveUnsigned(io, HNSW_DEFAULT_EF_RT);
      }
      VecSimParams params = {};
      EXPECT_EQ(REDISMODULE_ERR,
                version == 1 ? VecSim_RdbLoad(io, &params) : VecSim_RdbLoad_v2(io, &params));
      VecSimParams_Cleanup(&params);
      RMCK_FreeRdbIO(io);
    }
  }
}

TEST_F(RdbMockTest, testHnswSq8ValidatesRdbParameters) {
  std::array args{
      "SCHEMA", "v", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32", "DIM", "64", "DISTANCE_METRIC", "L2",
  };
  QueryError err = QueryError_Default();
  StrongRef specRef = IndexSpec_ParseC(nullptr, "hnsw_sq8_invalid", args.data(), args.size(), &err);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  auto *spec = static_cast<IndexSpec *>(StrongRef_Get(specRef));
  ASSERT_NE(spec, nullptr);
  std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> specPtr(
      spec, [](const IndexSpec *s) { StrongRef_Release(s->own_ref); });

  struct TestParams {
    uint64_t compression;
    uint64_t threshold;
    VecSimType type;
    size_t truncatedBytes;
    size_t dim = 64;
    VecSimMetric metric = VecSimMetric_L2;
    bool disk = false;
    int expectedResult = REDISMODULE_ERR;
  };
  const std::array<TestParams, 30> cases{{
      {VecSimQuant_NONE, 0, VecSimType_FLOAT32, 0, SIZE_MAX / 4 + 2},
      {5, 0, VecSimType_FLOAT32, 0},
      {(uint64_t{1} << 32) + VecSimQuant_SQ8, 0, VecSimType_FLOAT32, 0},
      {VecSimQuant_SQ8, HNSW_QUANT_MAX_TRAINING_THRESHOLD + 1, VecSimType_FLOAT32, 0},
      {VecSimQuant_SQ8, uint64_t{1} << 32, VecSimType_FLOAT32, 0},
      {VecSimQuant_NONE, 1, VecSimType_FLOAT32, 0},
      {VecSimQuant_SQ8, 0, VecSimType_FLOAT64, 0},
      {VecSimQuant_SQ8, 4, VecSimType_FLOAT32, sizeof(uint64_t)},
      {VecSimQuant_SQ8, 4, VecSimType_FLOAT32, 2 * sizeof(uint64_t)},
      {VecSimQuant_SQ8, 4, VecSimType_FLOAT32, 0, 0},
      {VecSimQuant_SQ8, 4, VecSimType_FLOAT32, 0, 64, static_cast<VecSimMetric>(3)},
      {VecSimQuant_SQ8, 0, VecSimType_FLOAT32, 0, 64, VecSimMetric_L2, true, REDISMODULE_OK},
      {VecSimQuant_SQ8, 4, VecSimType_FLOAT32, 0, 64, VecSimMetric_L2, true, REDISMODULE_OK},
      {VecSimQuant_NONE, 0, VecSimType_FLOAT64, 0, 64, VecSimMetric_L2, true, REDISMODULE_OK},
      {VecSimQuant_SQ8, 0, VecSimType_FLOAT64, 0, 64, VecSimMetric_L2, true, REDISMODULE_OK},
      {VecSimQuant_SQ8, 4, VecSimType_FLOAT64, 0, 64, VecSimMetric_IP, true, REDISMODULE_OK},
      {VecSimQuant_SQ4, 4, VecSimType_FLOAT64, 0, 64, VecSimMetric_L2, true},
      {VecSimQuant_SQ4, 0, VecSimType_FLOAT32, 0, 64, VecSimMetric_L2, true, REDISMODULE_OK},
      {VecSimQuant_SQ4, 4, VecSimType_FLOAT32, 0, 64, VecSimMetric_L2, true, REDISMODULE_OK},
      {VecSimQuant_SQ4, 0, VecSimType_FLOAT16, 0, 64, VecSimMetric_L2, true},
      {VecSimQuant_SQ4, HNSW_QUANT_MAX_TRAINING_THRESHOLD + 1, VecSimType_FLOAT32, 0, 64,
       VecSimMetric_L2, true},
      // TQ2/TQ3: FLOAT32, IP or Cosine, and DIM a multiple of 64.
      {VecSimQuant_TQ2, 4, VecSimType_FLOAT32, 0, 65600, VecSimMetric_IP, false, REDISMODULE_OK},
      {VecSimQuant_TQ3, 0, VecSimType_FLOAT32, 0, 65600, VecSimMetric_Cosine, false,
       REDISMODULE_OK},
      {VecSimQuant_TQ2, 4, VecSimType_FLOAT16, 0, 64, VecSimMetric_IP},
      {VecSimQuant_TQ3, 4, VecSimType_FLOAT32, 0, 64, VecSimMetric_L2},
      {VecSimQuant_TQ2, 4, VecSimType_FLOAT32, 0, 96, VecSimMetric_IP},
      {VecSimQuant_TQ2, 4, VecSimType_FLOAT32, 0, 64, VecSimMetric_IP, true, REDISMODULE_OK},
      {VecSimQuant_TQ2, 4, VecSimType_FLOAT32, 0, 1'000'064, VecSimMetric_IP, true, REDISMODULE_OK},
      {VecSimQuant_TQ3, 0, VecSimType_FLOAT32, 0, 128, VecSimMetric_Cosine, true, REDISMODULE_OK},
      {VecSimQuant_TQ3, 4, VecSimType_FLOAT32, 0, 1'000'064, VecSimMetric_IP, true, REDISMODULE_OK},
  }};
  for (const auto &test : cases) {
    SCOPED_TRACE(::testing::Message()
                 << "compression=" << test.compression << " threshold=" << test.threshold
                 << " type=" << test.type << " truncated=" << test.truncatedBytes
                 << " dim=" << test.dim << " metric=" << test.metric << " disk=" << test.disk);
    RedisModuleIO *io = RMCK_CreateRdbIO();
    ASSERT_NE(io, nullptr);
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(
        io, [](RedisModuleIO *rdb) { RMCK_FreeRdbIO(rdb); });
    VecSimParams *params = &spec->fields[0].vectorOpts.vecSimParams;
    params->algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams.type = test.type;
    params->algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams.dim = test.dim;
    params->algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams.metric = test.metric;
    VecSim_RdbSave(io, params);
    // Replace the two new fields with wire values, including values wider than the enum.
    io->buffer.resize(io->buffer.size() - 2 * sizeof(uint64_t));
    RMCK_SaveUnsigned(io, test.compression);
    RMCK_SaveUnsigned(io, test.threshold);
    io->buffer.resize(io->buffer.size() - test.truncatedBytes);

    VecSimParams loaded = {};
    const bool previousFlex = RSGlobalConfig.simulateInFlex;
    RSGlobalConfig.simulateInFlex = test.disk;
    const bool previousSq8Gate = RSGlobalConfig.diskSq8Enabled;
    RSGlobalConfig.diskSq8Enabled = false;
    const bool previousTurboQuantGate = RSGlobalConfig.diskTurboQuantEnabled;
    RSGlobalConfig.diskTurboQuantEnabled = false;
    const bool previousFloat64Gate = RSGlobalConfig.diskFloat64Enabled;
    RSGlobalConfig.diskFloat64Enabled = false;
    const int result = VecSim_RdbLoad_v5(io, &loaded, specRef, "v", 0);
    RSGlobalConfig.diskSq8Enabled = previousSq8Gate;
    RSGlobalConfig.diskTurboQuantEnabled = previousTurboQuantGate;
    RSGlobalConfig.diskFloat64Enabled = previousFloat64Gate;
    RSGlobalConfig.simulateInFlex = previousFlex;
    EXPECT_EQ(test.expectedResult, result);
    if (result == REDISMODULE_OK) {
      EXPECT_EQ(test.compression,
                loaded.algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams.quantType);
      EXPECT_EQ(
          test.threshold,
          loaded.algoParams.tieredParams.specificParams.tieredHnswParams.QuantNormalizationSetSize);
    }
    VecSimParams_Cleanup(&loaded);
  }
}

// FT.INFO and the SVS factories dispatch on the persisted compression, so a value outside
// VecSimSvsQuantBits must fail the load instead of reaching them.
TEST_F(RdbMockTest, testSvsQuantBitsRdbLoad) {
  std::array args{"SCHEMA",  "v",   "VECTOR", "SVS-VAMANA",      "6", "TYPE",
                  "FLOAT32", "DIM", "64",     "DISTANCE_METRIC", "L2"};
  QueryError err = QueryError_Default();
  StrongRef specRef = IndexSpec_ParseC(nullptr, "svs_quant_bits", args.data(), args.size(), &err);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  auto *spec = static_cast<IndexSpec *>(StrongRef_Get(specRef));
  ASSERT_NE(spec, nullptr);
  std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> specPtr(
      spec, [](const IndexSpec *s) { StrongRef_Release(s->own_ref); });

  // quantBits is followed by four unsigned fields and the epsilon double.
  constexpr size_t quantBitsOffsetFromEnd = 6 * sizeof(uint64_t);
  auto load = [&](uint64_t quantBits, VecSimParams *loaded) {
    RedisModuleIO *io = RMCK_CreateRdbIO();
    VecSim_RdbSave(io, &spec->fields[0].vectorOpts.vecSimParams);
    memcpy(io->buffer.data() + io->buffer.size() - quantBitsOffsetFromEnd, &quantBits,
           sizeof(quantBits));
    const int result = VecSim_RdbLoad_v5(io, loaded, specRef, "v", 0);
    RMCK_FreeRdbIO(io);
    return result;
  };

  for (uint64_t quantBits : {VecSimSvsQuant_NONE, VecSimSvsQuant_Scalar, VecSimSvsQuant_4,
                             VecSimSvsQuant_8, VecSimSvsQuant_4x4, VecSimSvsQuant_4x8,
                             VecSimSvsQuant_4x8_LeanVec, VecSimSvsQuant_8x8_LeanVec}) {
    SCOPED_TRACE(::testing::Message() << "quantBits=" << quantBits);
    VecSimParams loaded = {};
    ASSERT_EQ(REDISMODULE_OK, load(quantBits, &loaded));
    const VecSimSvsQuantBits loadedBits =
        loaded.algoParams.tieredParams.primaryIndexParams->algoParams.svsParams.quantBits;
    EXPECT_EQ(quantBits, loadedBits);
    EXPECT_NE(nullptr, VecSimSvsCompression_ToString(loadedBits))
        << "unchecked SVS compression: loaded value has no FT.INFO name";
    VecSimParams_Cleanup(&loaded);
  }

  // Run in a child: without validation, debug builds abort inside the load.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  for (uint64_t quantBits : {uint64_t{2}, uint64_t{VecSimSvsQuant_8x8_LeanVec} + 1,
                             (uint64_t{1} << 32) + VecSimSvsQuant_8, UINT64_MAX}) {
    SCOPED_TRACE(::testing::Message() << "quantBits=" << quantBits);
    EXPECT_EXIT(
        {
          VecSimParams loaded = {};
          _exit(load(quantBits, &loaded) == REDISMODULE_ERR ? 0 : 1);
        },
        ::testing::ExitedWithCode(0), "")
        << "unchecked SVS compression: invalid value was loaded";
  }
}

// FT.CREATE rejects REDUCE > DIM, but specs saved before that bound must still load.
TEST_F(RdbMockTest, testSvsLeanVecReduceAboveDimIsClampedOnRdbLoad) {
  const size_t dim = 4;
  std::array args{"SCHEMA", "v",           "VECTOR",    "SVS-VAMANA", "8",
                  "TYPE",   "FLOAT32",     "DIM",       "4",          "DISTANCE_METRIC",
                  "L2",     "COMPRESSION", "LeanVec4x8"};
  QueryError err = QueryError_Default();
  StrongRef specRef = IndexSpec_ParseC(nullptr, "svs_reduce_clamp", args.data(), args.size(), &err);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  auto *spec = static_cast<IndexSpec *>(StrongRef_Get(specRef));
  ASSERT_NE(spec, nullptr);
  std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> specPtr(
      spec, [](const IndexSpec *s) { StrongRef_Release(s->own_ref); });

  for (size_t reduce : {dim, dim + 1, size_t{1000000}}) {
    SCOPED_TRACE(::testing::Message() << "reduce=" << reduce);
    RedisModuleIO *io = RMCK_CreateRdbIO();
    ASSERT_NE(io, nullptr);
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(
        io, [](RedisModuleIO *rdb) { RMCK_FreeRdbIO(rdb); });
    VecSimParams *params = &spec->fields[0].vectorOpts.vecSimParams;
    params->algoParams.tieredParams.primaryIndexParams->algoParams.svsParams.leanvec_dim = reduce;
    VecSim_RdbSave(io, params);

    VecSimParams loaded = {};
    ASSERT_EQ(REDISMODULE_OK, VecSim_RdbLoad_v5(io, &loaded, specRef, "v", 0));
    EXPECT_EQ(0, RMCK_IsIOError(io));
    EXPECT_EQ(dim,
              loaded.algoParams.tieredParams.primaryIndexParams->algoParams.svsParams.leanvec_dim);
    VecSimParams_Cleanup(&loaded);
  }
}

// A GEOSHAPE field's coordinate system indexes fixed per-system tables, so a value outside
// GEOMETRY_COORDS must fail the load instead of reaching them.
TEST_F(RdbMockTest, testGeometryCoordsRdbLoad) {
  std::array args{"SCHEMA", "g", "GEOSHAPE", "FLAT"};
  QueryError err = QueryError_Default();
  StrongRef specRef = IndexSpec_ParseC(nullptr, "geometry_coords", args.data(), args.size(), &err);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  auto *spec = static_cast<IndexSpec *>(StrongRef_Get(specRef));
  ASSERT_NE(spec, nullptr);
  std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> specPtr(
      spec, [](const IndexSpec *s) { StrongRef_Release(s->own_ref); });

  auto save = [spec](GEOMETRY_COORDS coords) {
    spec->fields[0].geometryOpts.geometryCoords = coords;
    RedisModuleIO *io = RMCK_CreateRdbIO();
    IndexSpec_RdbSave(io, spec, 0);
    std::vector<uint8_t> buffer = io->buffer;
    RMCK_FreeRdbIO(io);
    return buffer;
  };
  // The two saves differ only in the coordinate system, which locates it in the stream.
  const std::vector<uint8_t> spherical = save(GEOMETRY_COORDS_Geographic);
  const std::vector<uint8_t> flat = save(GEOMETRY_COORDS_Cartesian);
  ASSERT_EQ(flat.size(), spherical.size());
  const size_t offset =
      std::mismatch(flat.begin(), flat.end(), spherical.begin()).first - flat.begin();
  ASSERT_LE(offset + sizeof(uint64_t), flat.size());
  ASSERT_TRUE(std::equal(flat.begin() + offset + sizeof(uint64_t), flat.end(),
                         spherical.begin() + offset + sizeof(uint64_t)));

  struct Case {
    uint64_t coords;
    bool valid;
  };
  const std::array<Case, 5> cases{{
      {GEOMETRY_COORDS_Cartesian, true},
      {GEOMETRY_COORDS_Geographic, true},
      {GEOMETRY_COORDS__NUM, false},
      // Would truncate to a valid value if narrowed to the enum before the check.
      {(uint64_t{1} << 32) + GEOMETRY_COORDS_Cartesian, false},
      {UINT64_MAX, false},
  }};
  for (const auto &test : cases) {
    SCOPED_TRACE(::testing::Message() << "coords=" << test.coords);
    RedisModuleIO *io = RMCK_CreateRdbIO();
    ASSERT_NE(io, nullptr);
    std::unique_ptr<RedisModuleIO, std::function<void(RedisModuleIO *)>> ioPtr(
        io, [](RedisModuleIO *rdb) { RMCK_FreeRdbIO(rdb); });
    io->buffer = flat;
    memcpy(io->buffer.data() + offset, &test.coords, sizeof(test.coords));

    QueryError status = QueryError_Default();
    IndexSpec *loaded = IndexSpec_RdbLoad(io, INDEX_CURRENT_VERSION, false, &status);
    std::unique_ptr<IndexSpec, std::function<void(IndexSpec *)>> loadedPtr(
        loaded, [](const IndexSpec *s) { StrongRef_Release(s->own_ref); });
    if (test.valid) {
      ASSERT_NE(loaded, nullptr) << QueryError_GetUserError(&status);
      EXPECT_EQ(test.coords, loaded->fields[0].geometryOpts.geometryCoords);
    } else {
      EXPECT_EQ(loaded, nullptr) << "out-of-range geometry coordinate system was loaded";
      EXPECT_TRUE(QueryError_HasError(&status));
    }
    QueryError_ClearError(&status);
  }
}

// Legacy pre-2.0 module types (ft_invidx / numericdx / ft_tagidx) exist only so an old RDB can be read
// and discarded during an upgrade. Their loaders return the `dummyNonNull` sentinel rather than NULL,
// so a key can outlive the upgrade sweep holding nothing but that sentinel.
//
// Such a key is written with no payload at all, stamped LEGACY_EMPTY_ENC_VER so the loader knows not to
// read one. Writing nothing under the *old* version is what corrupted the RDB: the loader then consumed
// Redis's module EOF marker as its first field. See MOD-15685.
extern "C" {
extern void *dummyNonNull;
void GenericType_DummyRdbSave(RedisModuleIO *rdb, void *value);
void *InvertedIndex_RdbLoad_Consume(RedisModuleIO *rdb, int encver);
void *NumericIndexType_RdbLoad_Consume(RedisModuleIO *rdb, int encver);
void *TagIndex_RdbLoad_Consume(RedisModuleIO *rdb, int encver);
}

namespace {
// Mirrors the constants in src/legacy_types.c, which are private to that translation unit.
constexpr int kLegacyEncVer = 1;
constexpr int kLegacyLegacyEncVer = 0;
constexpr int kLegacyEmptyEncVer = 2;
}  // namespace

TEST_F(RdbMockTest, testLegacyEmptySaveConsumesNothingOnLoad) {
  void *(*loaders[])(RedisModuleIO *, int) = {
      InvertedIndex_RdbLoad_Consume, NumericIndexType_RdbLoad_Consume, TagIndex_RdbLoad_Consume};

  for (auto *load : loaders) {
    RedisModuleIO *io = RMCK_CreateRdbIO();
    ASSERT_TRUE(io != nullptr);

    GenericType_DummyRdbSave(io, dummyNonNull);
    // Nothing is written, which is the point: Redis appends its EOF marker straight after the header.
    EXPECT_EQ(0u, io->buffer.size());

    io->read_pos = 0;
    EXPECT_EQ(dummyNonNull, load(io, kLegacyEmptyEncVer));
    // The loader must not have advanced, or it would eat the marker Redis expects to read next.
    EXPECT_EQ(0u, io->read_pos);
    EXPECT_EQ(0, RMCK_IsIOError(io));

    RMCK_FreeRdbIO(io);
  }
}

// A genuine pre-2.0 payload must still be consumed in full, so upgrading from a real 1.x RDB keeps
// working. Bumping the registered version must not change how older records are read.
TEST_F(RdbMockTest, testLegacyRealPayloadStillConsumed) {
  {  // inverted index: flags, lastId, numDocs, then zero blocks
    RedisModuleIO *io = RMCK_CreateRdbIO();
    ASSERT_TRUE(io != nullptr);
    for (int i = 0; i < 4; i++) RMCK_SaveUnsigned(io, 0);
    io->read_pos = 0;
    EXPECT_EQ(dummyNonNull, InvertedIndex_RdbLoad_Consume(io, kLegacyEncVer));
    EXPECT_EQ(io->buffer.size(), io->read_pos);
    EXPECT_EQ(0, RMCK_IsIOError(io));
    RMCK_FreeRdbIO(io);
  }
  {  // numeric v1: a lone terminator
    RedisModuleIO *io = RMCK_CreateRdbIO();
    ASSERT_TRUE(io != nullptr);
    RMCK_SaveUnsigned(io, 0);
    io->read_pos = 0;
    EXPECT_EQ(dummyNonNull, NumericIndexType_RdbLoad_Consume(io, kLegacyEncVer));
    EXPECT_EQ(io->buffer.size(), io->read_pos);
    RMCK_FreeRdbIO(io);
  }
  {  // numeric v0: a zero entry count
    RedisModuleIO *io = RMCK_CreateRdbIO();
    ASSERT_TRUE(io != nullptr);
    RMCK_SaveUnsigned(io, 0);
    io->read_pos = 0;
    EXPECT_EQ(dummyNonNull, NumericIndexType_RdbLoad_Consume(io, kLegacyLegacyEncVer));
    EXPECT_EQ(io->buffer.size(), io->read_pos);
    RMCK_FreeRdbIO(io);
  }
  {  // tag index: zero tags
    RedisModuleIO *io = RMCK_CreateRdbIO();
    ASSERT_TRUE(io != nullptr);
    RMCK_SaveUnsigned(io, 0);
    io->read_pos = 0;
    EXPECT_EQ(dummyNonNull, TagIndex_RdbLoad_Consume(io, kLegacyEncVer));
    EXPECT_EQ(io->buffer.size(), io->read_pos);
    RMCK_FreeRdbIO(io);
  }
}

TEST_F(RdbMockTest, testLegacyDocTableRejectsZeroCapacity) {
  for (int encver :
       {INDEX_MIN_COMPACTED_DOCTABLE_VERSION - 1, INDEX_MIN_COMPACTED_DOCTABLE_VERSION}) {
    for (bool empty : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "encver=" << encver << " empty=" << empty);
      RedisModuleIO *io = RMCK_CreateRdbIO();
      ASSERT_NE(io, nullptr);
      DocTable table = NewDocTable(4, 4, false);
      RMCK_SaveUnsigned(io, empty ? 1 : 2);  // Size includes the unused document ID zero.
      // Older encodings derive capacity from maxDocId, so zero exercises that path too.
      RMCK_SaveUnsigned(io, !empty && encver >= INDEX_MIN_COMPACTED_DOCTABLE_VERSION ? 1 : 0);
      if (encver >= INDEX_MIN_COMPACTED_DOCTABLE_VERSION) {
        RMCK_SaveUnsigned(io, 0);
      }
      const size_t headerEnd = io->buffer.size();
      if (!empty) {
        RMCK_SaveStringBuffer(io, "doc", 3);
        if (encver >= INDEX_MIN_COMPACTED_DOCTABLE_VERSION) {
          RMCK_SaveUnsigned(io, 1);
        }
        RMCK_SaveUnsigned(io, Document_DefaultFlags);
        RMCK_SaveUnsigned(io, 1);
        RMCK_SaveUnsigned(io, 1);
        RMCK_SaveDouble(io, 0.5);
      }
      io->read_pos = 0;
      auto originalLoadFloat = RedisModule_LoadFloat;
      RedisModule_LoadFloat = [](RedisModuleIO *rdb) {
        return static_cast<float>(RMCK_LoadDouble(rdb));
      };
      int result = DocTable_LegacyRdbLoad(&table, io, encver);
      RedisModule_LoadFloat = originalLoadFloat;
      EXPECT_EQ(result, empty ? REDISMODULE_OK : REDISMODULE_ERR);
      EXPECT_EQ(io->read_pos, headerEnd);
      EXPECT_EQ(table.cap, 4);
      EXPECT_EQ(table.buckets[0].root, nullptr);
      DocTable_Free(&table);
      RMCK_FreeRdbIO(io);
    }
  }
}

TEST_F(RdbMockTest, testLegacyDocTableReservesPayloadSlot) {
  DocTableKeyMapIterator iter = {};
  RedisModuleIO *io = RMCK_CreateRdbIO();
  ASSERT_NE(io, nullptr);
  DocTable table = NewDocTable(4, 4, false);
  RMCK_SaveUnsigned(io, 2);  // Table size includes the unused document ID zero.
  RMCK_SaveUnsigned(io, 1);
  RMCK_SaveUnsigned(io, 4);
  RMCK_SaveStringBuffer(io, "doc", 3);
  RMCK_SaveUnsigned(io, 1);
  RMCK_SaveUnsigned(io, Document_DefaultFlags);
  RMCK_SaveUnsigned(io, 1);
  RMCK_SaveUnsigned(io, 1);
  RMCK_SaveDouble(io, 0.5);
  io->read_pos = 0;

  // The mock stores numeric values as doubles; this exercises the loader's allocation logic.
  auto originalLoadFloat = RedisModule_LoadFloat;
  RedisModule_LoadFloat = [](RedisModuleIO *rdb) { return static_cast<float>(RMCK_LoadDouble(rdb)); };
  int result = DocTable_LegacyRdbLoad(&table, io, INDEX_MIN_COMPACTED_DOCTABLE_VERSION);
  RedisModule_LoadFloat = originalLoadFloat;
  EXPECT_EQ(result, REDISMODULE_OK);
  ASSERT_EQ(table.keyMap, nullptr);
  ASSERT_TRUE(DocTable_StartKeyMap(&table));
  ASSERT_TRUE(DocTable_BuildKeyMapBatch(&table, &iter, SIZE_MAX));
  EXPECT_EQ(DocTable_GetIdByKey(&table, "doc", 3), 1);

  auto *dmd = const_cast<RSDocumentMetadata *>(DocTable_Borrow(&table, 1));
  EXPECT_NE(dmd, nullptr);
  if (dmd) {
    EXPECT_TRUE(dmd->flags & Document_HasPayloadSlot);
    EXPECT_FALSE(hasPayload(dmd->flags));
    // The cluster slot of "doc", rebuilt from the key since the legacy format does not store it.
    EXPECT_EQ(dmd->slot, 122);
    const size_t loadedSize = table.memsize;
    EXPECT_EQ(DocTable_SetPayload(&table, dmd, "first", 5), 1);
    EXPECT_EQ(table.memsize, loadedSize + sizeof(RSPayload) + 5);
    DocTable_ClearPayload(&table, dmd);
    EXPECT_EQ(table.memsize, loadedSize);
    EXPECT_TRUE(dmd->flags & Document_HasPayloadSlot);
    DMD_Return(dmd);
  }
  DocTable_Free(&table);
  RMCK_FreeRdbIO(io);
}

TEST_F(RdbMockTest, testSortingVectorRdbLoadRejectsEmptyString) {
  RedisModuleIO *io = RMCK_CreateRdbIO();
  ASSERT_NE(io, nullptr);
  RMCK_SaveUnsigned(io, 2);
  RMCK_SaveUnsigned(io, RSValueType_String);
  RMCK_SaveStringBuffer(io, "", 0);
  RMCK_SaveUnsigned(io, RSValueType_String);
  RMCK_SaveStringBuffer(io, "abc", 4);
  io->read_pos = 0;

  RSSortingVector vec = RSSortingVector_LegacyRdbLoad(io);
  ASSERT_EQ(RSSortingVector_Length(&vec), 2);
  EXPECT_TRUE(RSValue_IsNull(RSSortingVector_Get(&vec, 0)));
  // The empty element must not desynchronize the elements that follow it.
  EXPECT_STREQ(RSValue_StringPtrLen(RSSortingVector_Get(&vec, 1), nullptr), "abc");
  EXPECT_EQ(io->read_pos, io->buffer.size());
  RSSortingVector_ClearAndDeAlloc(&vec);
  RMCK_FreeRdbIO(io);
}

TEST_F(RdbMockTest, testSortingVectorRdbLoadTruncatedString) {
  RedisModuleIO *io = RMCK_CreateRdbIO();
  ASSERT_NE(io, nullptr);
  RMCK_SaveUnsigned(io, 1);
  RMCK_SaveUnsigned(io, RSValueType_String);
  io->read_pos = 0;

  RSSortingVector vec = RSSortingVector_LegacyRdbLoad(io);
  EXPECT_EQ(RSSortingVector_Length(&vec), 0);
  EXPECT_EQ(RMCK_IsIOError(io), 1);
  RSSortingVector_ClearAndDeAlloc(&vec);
  RMCK_FreeRdbIO(io);
}

TEST_F(RdbMockTest, testLegacyDocTableFailsOnTruncatedSortingVector) {
  RedisModuleIO *io = RMCK_CreateRdbIO();
  ASSERT_NE(io, nullptr);
  DocTable table = NewDocTable(4, 4, false);
  RMCK_SaveUnsigned(io, 2);  // Table size includes the unused document ID zero.
  RMCK_SaveUnsigned(io, 1);
  RMCK_SaveUnsigned(io, 4);
  RMCK_SaveStringBuffer(io, "doc", 3);
  RMCK_SaveUnsigned(io, 1);
  RMCK_SaveUnsigned(io, Document_DefaultFlags | Document_HasSortVector);
  RMCK_SaveUnsigned(io, 1);
  RMCK_SaveUnsigned(io, 1);
  RMCK_SaveDouble(io, 0.5);
  RMCK_SaveUnsigned(io, 1);
  RMCK_SaveUnsigned(io, RSValueType_String);
  io->read_pos = 0;

  auto originalLoadFloat = RedisModule_LoadFloat;
  RedisModule_LoadFloat = [](RedisModuleIO *rdb) { return static_cast<float>(RMCK_LoadDouble(rdb)); };
  int result = DocTable_LegacyRdbLoad(&table, io, INDEX_MIN_COMPACTED_DOCTABLE_VERSION);
  RedisModule_LoadFloat = originalLoadFloat;
  EXPECT_EQ(result, REDISMODULE_ERR);
  EXPECT_EQ(DocTable_Borrow(&table, 1), nullptr);
  DocTable_Free(&table);
  RMCK_FreeRdbIO(io);
}

TEST_F(RdbMockTest, testLegacyFieldTypeMapping) {
  const std::array<FieldType, 4> expectedTypes{INDEXFLD_T_FULLTEXT, INDEXFLD_T_NUMERIC,
                                               INDEXFLD_T_GEO, INDEXFLD_T_TAG};
  const std::array<uint64_t, 9> storedTypes{IDXFLD_LEGACY_FULLTEXT,
                                            IDXFLD_LEGACY_NUMERIC,
                                            IDXFLD_LEGACY_GEO,
                                            IDXFLD_LEGACY_TAG,
                                            IDXFLD_LEGACY_MAX + 1,
                                            255,
                                            256,
                                            (uint64_t{1} << 32) + IDXFLD_LEGACY_TAG,
                                            UINT64_MAX};

  // Exercise the shared field loader through the spec loader, with a complete trailing schema rule
  // so rejection cannot be mistaken for an unrelated short read.
  for (int encver = INDEX_MIN_TAGFIELD_VERSION; encver < INDEX_MIN_MULTITYPE_VERSION; ++encver) {
    for (uint64_t storedType : storedTypes) {
      SCOPED_TRACE(::testing::Message() << "encver=" << encver << " type=" << storedType);
      std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(RMCK_CreateRdbIO(),
                                                                   RMCK_FreeRdbIO);
      ASSERT_NE(io, nullptr);
      RMCK_SaveStringBuffer(io.get(), "legacy_field_type", sizeof("legacy_field_type"));
      RMCK_SaveUnsigned(io.get(), INDEX_DEFAULT_FLAGS);
      RMCK_SaveUnsigned(io.get(), 1);
      RMCK_SaveStringBuffer(io.get(), "field", sizeof("field"));
      RMCK_SaveUnsigned(io.get(), storedType);
      const size_t typeEnd = io->buffer.size();
      RMCK_SaveUnsigned(io.get(), 0);  // Field options.
      RMCK_SaveSigned(io.get(), -1);
      const uint64_t narrowedType = storedType & 255;
      if (narrowedType == IDXFLD_LEGACY_FULLTEXT) {
        RMCK_SaveUnsigned(io.get(), 0);
        RMCK_SaveDouble(io.get(), 1);
      } else if (narrowedType == IDXFLD_LEGACY_TAG) {
        RMCK_SaveUnsigned(io.get(), TagField_CaseSensitive);
        RMCK_SaveStringBuffer(io.get(), ",", 1);
      }
      RMCK_SaveStringBuffer(io.get(), "HASH", sizeof("HASH"));
      RMCK_SaveUnsigned(io.get(), 0);  // Prefixes.
      for (int i = 0; i < 4; ++i) {
        RMCK_SaveUnsigned(io.get(), 0);  // Optional rule fields.
      }
      RMCK_SaveDouble(io.get(), 1);
      RMCK_SaveUnsigned(io.get(), DEFAULT_LANGUAGE);
      RMCK_SaveUnsigned(io.get(), -1);  // Timeout.
      RMCK_SaveUnsigned(io.get(), 0);   // Aliases.
      io->read_pos = 0;

      QueryError status = QueryError_Default();
      IndexSpec *loaded = IndexSpec_RdbLoad(io.get(), encver, false, &status);
      if (storedType <= IDXFLD_LEGACY_MAX) {
        ASSERT_NE(loaded, nullptr) << QueryError_GetUserError(&status);
        EXPECT_EQ(loaded->fields[0].types, expectedTypes[storedType]);
        EXPECT_EQ(io->read_pos, io->buffer.size());
        EXPECT_FALSE(QueryError_HasError(&status));
      } else {
        EXPECT_EQ(loaded, nullptr);
        EXPECT_TRUE(QueryError_HasError(&status));
        EXPECT_EQ(io->read_pos, typeEnd);
      }
      if (loaded) {
        IndexSpec_RdbLoadDiscard(loaded->own_ref);
      }
      EXPECT_EQ(RMCK_IsIOError(io.get()), 0);
      QueryError_ClearError(&status);
    }
  }
}

// ---------------------------------------------------------------------------------------------
// Per-index GC settings: the override block at the end of the spec record.

namespace {

using GCSpecPtr = std::unique_ptr<IndexSpec, void (*)(IndexSpec *)>;
using GCIOPtr = std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)>;

// Parsing and loading both publish the spec in the global prefix trie; a spec released without
// unregistering stays there, and the next matching write in any later test dereferences it.
void releaseGCSpec(IndexSpec *sp) {
  if (sp) IndexSpec_RdbLoadDiscard(sp->own_ref);
}

GCSpecPtr parseGCSpec(const char *name) {
  const char *args[] = {"SCHEMA", "title", "TEXT"};
  QueryError err = QueryError_Default();
  StrongRef ref = IndexSpec_ParseC(nullptr, name, args, std::size(args), &err);
  EXPECT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  QueryError_ClearError(&err);
  return GCSpecPtr(static_cast<IndexSpec *>(StrongRef_Get(ref)), releaseGCSpec);
}

GCIOPtr saveGCSpec(IndexSpec *sp) {
  GCIOPtr io(RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  IndexSpec_RdbSave(io.get(), sp, 0);
  EXPECT_EQ(RMCK_IsIOError(io.get()), 0);
  return io;
}

// Saves a spec with no overrides and drops its empty block (the count), so the caller can write
// a block of its own, or load the record as an encoding without one.
GCIOPtr saveGCSpecWithoutBlock(const char *name) {
  GCSpecPtr sp = parseGCSpec(name);
  GCIOPtr io = saveGCSpec(sp.get());
  uint64_t count;
  memcpy(&count, io->buffer.data() + io->buffer.size() - sizeof(count), sizeof(count));
  EXPECT_EQ(count, 0u) << "an index without overrides saves only the count";
  io->buffer.resize(io->buffer.size() - sizeof(count));
  return io;
}

GCSpecPtr loadGCSpec(RedisModuleIO *io, int encver = INDEX_CURRENT_VERSION) {
  io->read_pos = 0;
  QueryError status = QueryError_Default();
  IndexSpec *sp = IndexSpec_RdbLoad(io, encver, false, &status);
  EXPECT_EQ(sp == nullptr, QueryError_HasError(&status));
  QueryError_ClearError(&status);
  return GCSpecPtr(sp, releaseGCSpec);
}

void expectUnset(const IndexGCSettings &s) {
  for (size_t key = 0; key < INDEX_GC_SETTINGS_COUNT; ++key) {
    EXPECT_FALSE(s.overrides[key].isSet) << IndexGCSettings_Def((IndexGCSettingKey)key)->name;
  }
}

void expectSame(const IndexGCOverride &expected, const IndexGCOverride &actual) {
  EXPECT_EQ(expected.isSet, actual.isSet);
  if (expected.isSet) EXPECT_EQ(expected.value, actual.value);
}

void expectSame(const IndexGCSettings &expected, const IndexGCSettings &actual) {
  for (size_t key = 0; key < INDEX_GC_SETTINGS_COUNT; ++key) {
    SCOPED_TRACE(IndexGCSettings_Def((IndexGCSettingKey)key)->name);
    expectSame(expected.overrides[key], actual.overrides[key]);
  }
}

// Settings with only `values` set, as {key, value} pairs.
IndexGCSettings gcSettingsWith(std::initializer_list<std::pair<IndexGCSettingKey, size_t>> values) {
  IndexGCSettings s;
  IndexGCSettings_Init(&s);
  for (const auto &[key, value] : values) {
    s.overrides[key] = {true, value};
  }
  return s;
}

}  // namespace

TEST_F(RdbMockTest, testGCSettingsRoundTrip) {
  struct Case {
    std::string what;
    IndexGCSettings settings;
  };
  std::vector<Case> cases = {
      {"none", gcSettingsWith({})},
      {"threshold 0", gcSettingsWith({{INDEX_GC_THREAD_CLEAN_THRESHOLD, 0}})},
      {"ratios of 0",
       gcSettingsWith({{INDEX_GC_THREAD_CLEAN_RATIO, 0}, {INDEX_GC_FORK_CLEAN_RATIO, 0}})},
      {"both policies' names", gcSettingsWith({{INDEX_GC_FORK_RUN_INTERVAL, 100},
                                               {INDEX_GC_FORK_CLEAN_THRESHOLD, 500},
                                               {INDEX_GC_FORK_CLEAN_RATIO, 200},
                                               {INDEX_GC_THREAD_RUN_INTERVAL, 3},
                                               {INDEX_GC_THREAD_CLEAN_THRESHOLD, 0},
                                               {INDEX_GC_THREAD_CLEAN_RATIO, 300}})},
  };
  for (size_t key = 0; key < INDEX_GC_SETTINGS_COUNT; ++key) {
    const IndexGCSettingDef *def = IndexGCSettings_Def((IndexGCSettingKey)key);
    cases.push_back(
        {std::string(def->name) + " alone", gcSettingsWith({{(IndexGCSettingKey)key, 7}})});
    cases.push_back({std::string(def->name) + " at its largest",
                     gcSettingsWith({{(IndexGCSettingKey)key, def->max}})});
  }
  for (const auto &c : cases) {
    SCOPED_TRACE(c.what);
    GCSpecPtr sp = parseGCSpec("gc_settings_round_trip");
    sp->gcSettings = c.settings;
    GCIOPtr io = saveGCSpec(sp.get());

    GCSpecPtr loaded = loadGCSpec(io.get());
    ASSERT_NE(loaded, nullptr);
    EXPECT_EQ(io->read_pos, io->buffer.size());
    expectSame(c.settings, loaded->gcSettings);
  }
}

TEST_F(RdbMockTest, testGCSettingsRoundTripWithoutGCContext) {
  GCSpecPtr sp = parseGCSpec("gc_settings_no_gc");
  ASSERT_EQ(sp->gc, nullptr);  // the parser builds the spec only; nothing started its GC
  sp->gcSettings =
      gcSettingsWith({{INDEX_GC_FORK_RUN_INTERVAL, 7}, {INDEX_GC_THREAD_CLEAN_THRESHOLD, 0}});
  GCIOPtr io = saveGCSpec(sp.get());

  GCSpecPtr loaded = loadGCSpec(io.get());
  ASSERT_NE(loaded, nullptr);
  expectSame(sp->gcSettings, loaded->gcSettings);
}

// DEFAULT clears the override rather than storing the value it inherits, so the saved index
// carries no ratio and, once loaded, follows the global as it is when read.
TEST_F(RdbMockTest, testGCSettingsRatioClearedWithDefaultRoundTrip) {
  GCSpecPtr sp = parseGCSpec("gc_settings_ratio_default");
  const auto parse = [&](std::vector<const char *> args) {
    ArgsCursor ac;
    ArgsCursor_InitCString(&ac, args.data(), (int)args.size());
    QueryError status = QueryError_Default();
    bool setsRunInterval = false;
    EXPECT_EQ(IndexGCSettings_ParseSet(&ac, &sp->gcSettings, &setsRunInterval, &status),
              REDISMODULE_OK)
        << QueryError_GetUserError(&status);
    QueryError_ClearError(&status);
  };
  parse({"search-gc-clean-ratio-ppm", "300", "search-fork-gc-clean-ratio-ppm", "200"});
  parse({"search-gc-clean-ratio-ppm", "DEFAULT"});
  GCIOPtr io = saveGCSpec(sp.get());

  GCSpecPtr loaded = loadGCSpec(io.get());
  ASSERT_NE(loaded, nullptr);
  expectSame(gcSettingsWith({{INDEX_GC_FORK_CLEAN_RATIO, 200}}), loaded->gcSettings);
  size_t &global = RSGlobalConfig.gcConfigParams.gcSettings.gcCleanRatioPpm;
  const size_t saved = global;
  for (const size_t value : {saved, saved + 4321}) {
    global = value;
    EXPECT_EQ(IndexGCSettings_Effective(&loaded->gcSettings, INDEX_GC_THREAD_CLEAN_RATIO), value);
  }
  global = saved;
}

TEST_F(RdbMockTest, testGCSettingsAtTheirEncoding) {
  // A release branch that adopts the block skips every format added after it, so a record at the
  // block's encoding must load the block and none of those formats.
  static_assert(INDEX_GC_SETTINGS_VERSION < INDEX_SST_TAG_VALUES_VERSION);
  static_assert(INDEX_GC_SETTINGS_VERSION < INDEX_SPARSE_VECTOR_VERSION);
  static_assert(INDEX_GC_SETTINGS_VERSION < INDEX_VECTOR_ALPHA_VERSION);
  GCSpecPtr sp = parseGCSpec("gc_settings_at_block");
  sp->gcSettings =
      gcSettingsWith({{INDEX_GC_FORK_RUN_INTERVAL, 7}, {INDEX_GC_THREAD_CLEAN_THRESHOLD, 0}});
  GCIOPtr io = saveGCSpec(sp.get());

  GCSpecPtr loaded = loadGCSpec(io.get(), INDEX_GC_SETTINGS_VERSION);
  ASSERT_NE(loaded, nullptr);
  EXPECT_EQ(io->read_pos, io->buffer.size());
  expectSame(sp->gcSettings, loaded->gcSettings);
}

TEST_F(RdbMockTest, testGCSettingsAbsentBeforeTheirEncoding) {
  // Every encoding below the block's, including the one just before it, ends the record without
  // it. A TEXT-only schema saves the same fields at each of these encodings.
  for (const int encver : {INDEX_DISK_VERSION, INDEX_GC_SETTINGS_VERSION - 1}) {
    SCOPED_TRACE(encver);
    GCIOPtr io = saveGCSpecWithoutBlock("gc_settings_before_block");
    GCSpecPtr loaded = loadGCSpec(io.get(), encver);
    ASSERT_NE(loaded, nullptr);
    EXPECT_EQ(io->read_pos, io->buffer.size());
    expectUnset(loaded->gcSettings);
  }
}

namespace {

// One setting as the override block stores it: the id, then the value as a string buffer.
void saveRawGCSetting(RedisModuleIO *io, uint64_t id, const std::string &value) {
  RMCK_SaveUnsigned(io, id);
  RMCK_SaveStringBuffer(io, value.data(), value.size());
}

// A numeric value: an unsigned 64-bit number, little-endian.
std::string numericGCValue(uint64_t value) {
  std::string bytes(8, '\0');
  for (size_t i = 0; i < bytes.size(); ++i) {
    bytes[i] = static_cast<char>(value >> (8 * i));
  }
  return bytes;
}

}  // namespace

// The ids are the persisted format, so they are spelled out rather than read from the table.
TEST_F(RdbMockTest, testGCSettingsLoadEachId) {
  const struct {
    uint64_t id;
    IndexGCSettingKey key;
  } ids[] = {
      {1, INDEX_GC_FORK_RUN_INTERVAL},   {2, INDEX_GC_FORK_CLEAN_THRESHOLD},
      {3, INDEX_GC_THREAD_RUN_INTERVAL}, {4, INDEX_GC_THREAD_CLEAN_THRESHOLD},
      {5, INDEX_GC_THREAD_CLEAN_RATIO},  {6, INDEX_GC_FORK_CLEAN_RATIO},
  };
  static_assert(std::size(ids) == INDEX_GC_SETTINGS_COUNT, "every setting needs an id here");
  for (const auto &[id, key] : ids) {
    SCOPED_TRACE(id);
    GCIOPtr io = saveGCSpecWithoutBlock("gc_settings_each_id");
    RMCK_SaveUnsigned(io.get(), 1);
    saveRawGCSetting(io.get(), id, numericGCValue(11));
    GCSpecPtr loaded = loadGCSpec(io.get());
    ASSERT_NE(loaded, nullptr);
    EXPECT_EQ(io->read_pos, io->buffer.size());
    expectSame(gcSettingsWith({{key, 11}}), loaded->gcSettings);

    // And a save writes the same id back.
    GCIOPtr block(RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
    IndexGCSettings_RdbSave(block.get(), &loaded->gcSettings);
    block->read_pos = 0;
    EXPECT_EQ(RMCK_LoadUnsigned(block.get()), 1u);  // the count
    EXPECT_EQ(RMCK_LoadUnsigned(block.get()), id);
  }
}

TEST_F(RdbMockTest, testGCSettingsUnknownIdIsSkipped) {
  GCIOPtr io = saveGCSpecWithoutBlock("gc_settings_unknown_id");
  RMCK_SaveUnsigned(io.get(), 4);
  // Settings from a later version, whose values are not one unsigned number.
  saveRawGCSetting(io.get(), 99, "FORK");
  saveRawGCSetting(io.get(), 3, numericGCValue(50));       // search-thread-gc-run-interval
  saveRawGCSetting(io.get(), 0, std::string(20, '\x7f'));  // 0 is never assigned either
  saveRawGCSetting(io.get(), 100, "");

  GCSpecPtr loaded = loadGCSpec(io.get());
  IndexGCSettings_ReportSkipped();
  ASSERT_NE(loaded, nullptr);
  EXPECT_EQ(io->read_pos, io->buffer.size());
  expectSame(gcSettingsWith({{INDEX_GC_THREAD_RUN_INTERVAL, 50}}), loaded->gcSettings);
}

TEST_F(RdbMockTest, testGCSettingsUnknownIdsAreReportedOncePerLoad) {
  const char *names[] = {"gc_settings_report_a", "gc_settings_report_b", "gc_settings_report_c"};
  GCIOPtr io(RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  RMCK_SaveUnsigned(io.get(), std::size(names));
  for (const char *name : names) {
    GCIOPtr spec = saveGCSpecWithoutBlock(name);
    io->buffer.insert(io->buffer.end(), spec->buffer.begin(), spec->buffer.end());
    RMCK_SaveUnsigned(io.get(), 1);
    saveRawGCSetting(io.get(), 99, "FORK");
  }
  RMCK_SaveUnsigned(io.get(), IndexSpec_NextSpecId());

  IndexGCSettings_ReportSkipped();  // nothing left over from an earlier test
  testing::internal::CaptureStderr();
  const int rc = Indexes_RdbLoad(io.get(), INDEX_CURRENT_VERSION, REDISMODULE_AUX_BEFORE_RDB);
  const std::string log = testing::internal::GetCapturedStderr();
  for (const char *name : names) {
    StrongRef ref = Indexes_LoadIndexSpecUnsafe(name);
    EXPECT_NE(ref.rm, nullptr) << name;
    if (ref.rm) Indexes_RemoveSpecFromGlobals(ref, false);
  }

  ASSERT_EQ(rc, REDISMODULE_OK);
  const std::string line = "ignored 3 GC setting(s) unknown to this version";
  EXPECT_NE(log.find(line), std::string::npos) << log;
  size_t mentions = 0;
  for (size_t at = log.find("unknown to this version"); at != std::string::npos;
       at = log.find("unknown to this version", at + 1)) {
    ++mentions;
  }
  EXPECT_EQ(mentions, 1u) << log;
}

TEST_F(RdbMockTest, testGCSettingsBlockValidation) {
  const uint64_t tooLarge = (uint64_t)LLONG_MAX + 1;
  const std::string runInterval5 = numericGCValue(5);
  // Persisted ids: 1 and 2 are the fork run interval and threshold, 3 and 4 THREAD's, 5 and 6 the
  // THREAD and FORK clean ratios.
  const struct {
    const char *what;
    std::vector<std::pair<uint64_t, std::string>> pairs;
    bool loads;
  } cases[] = {
      {"run intervals of 1", {{1, numericGCValue(1)}, {3, numericGCValue(1)}}, true},
      {"fork run interval 0", {{1, numericGCValue(0)}}, false},
      {"thread run interval 0", {{3, numericGCValue(0)}}, false},
      {"fork run interval above GC_MAX_INTERVAL_SEC",
       {{1, numericGCValue(GC_MAX_INTERVAL_SEC + 1)}},
       true},
      {"thread run interval above its maximum",
       {{3, numericGCValue(MAX_THREAD_GC_RUN_INTERVAL + 1)}},
       false},
      {"fork run interval above 2^63-1", {{1, numericGCValue(tooLarge)}}, false},
      {"fork threshold above 2^63-1", {{2, numericGCValue(tooLarge)}}, false},
      {"thread threshold above 2^63-1", {{4, numericGCValue(tooLarge)}}, false},
      {"thresholds of 0", {{2, numericGCValue(0)}, {4, numericGCValue(0)}}, true},
      {"ratios of 0", {{5, numericGCValue(0)}, {6, numericGCValue(0)}}, true},
      {"ratios of 1000000", {{5, numericGCValue(1000000)}, {6, numericGCValue(1000000)}}, true},
      {"thread ratio above 1000000", {{5, numericGCValue(1000001)}}, false},
      {"fork ratio above 1000000", {{6, numericGCValue(1000001)}}, false},
      {"a setting given twice", {{4, numericGCValue(5)}, {4, numericGCValue(6)}}, false},
      {"a ratio given twice", {{6, numericGCValue(5)}, {6, numericGCValue(5)}}, false},
      {"a numeric value that is too short", {{1, runInterval5.substr(0, 4)}}, false},
      {"a numeric value that is too long", {{3, runInterval5 + '\0'}}, false},
  };
  for (const auto &c : cases) {
    SCOPED_TRACE(c.what);
    GCIOPtr io = saveGCSpecWithoutBlock("gc_settings_validation");
    RMCK_SaveUnsigned(io.get(), c.pairs.size());
    for (const auto &[id, value] : c.pairs) {
      saveRawGCSetting(io.get(), id, value);
    }
    GCSpecPtr loaded = loadGCSpec(io.get());
    EXPECT_EQ(loaded != nullptr, c.loads);
  }
}

TEST_F(RdbMockTest, testGCSettingsTruncatedBlockFailsTheLoad) {
  {
    GCIOPtr io = saveGCSpecWithoutBlock("gc_settings_truncated");
    RMCK_SaveUnsigned(io.get(), 1);
    RMCK_SaveUnsigned(io.get(), 1);  // search-fork-gc-run-interval, with no value following
    EXPECT_EQ(loadGCSpec(io.get()), nullptr);
  }
  {
    GCIOPtr io = saveGCSpecWithoutBlock("gc_settings_truncated");
    RMCK_SaveUnsigned(io.get(), 1);
    RMCK_SaveUnsigned(io.get(), 99);
    RMCK_SaveUnsigned(io.get(), 16);  // a value length past the end of the stream
    EXPECT_EQ(loadGCSpec(io.get()), nullptr);
  }
}

TEST_F(RdbMockTest, testGCSettingsUnsetOnCreate) {
  expectUnset(parseGCSpec("gc_settings_parsed")->gcSettings);

  HiddenString *name = NewHiddenString("gc_settings_new", strlen("gc_settings_new"), true);
  IndexSpec *sp = NewIndexSpec(name);
  expectUnset(sp->gcSettings);
  StrongRef ref = StrongRef_New(sp, (RefManager_Free)IndexSpec_Free);
  sp->own_ref = ref;
  StrongRef_Release(ref);
}

TEST_F(RdbMockTest, testGCSettingsSurviveSerialization) {
  for (bool withOverrides : {false, true}) {
    SCOPED_TRACE(withOverrides);
    const char *name = "gc_settings_serialize";
    GCSpecPtr sp = parseGCSpec(name);
    if (withOverrides) {
      sp->gcSettings = gcSettingsWith({{INDEX_GC_THREAD_RUN_INTERVAL, 30},
                                       {INDEX_GC_FORK_CLEAN_THRESHOLD, 0},
                                       {INDEX_GC_FORK_CLEAN_RATIO, 200}});
    }
    RedisModuleString *serialized = IndexSpec_Serialize(sp.get());
    ASSERT_NE(serialized, nullptr);
    sp.reset();

    IndexSpec *deserialized = IndexSpec_Deserialize(serialized, INDEX_CURRENT_VERSION);
    RedisModule_FreeString(nullptr, serialized);
    ASSERT_NE(deserialized, nullptr);
    ASSERT_EQ(REDISMODULE_OK, Indexes_StoreSpecAfterRdbLoad(deserialized));
    StrongRef ref = Indexes_LoadIndexSpecUnsafe(name);
    const IndexSpec *loaded = static_cast<IndexSpec *>(StrongRef_Get(ref));
    ASSERT_NE(loaded, nullptr);
    if (withOverrides) {
      expectSame(gcSettingsWith({{INDEX_GC_THREAD_RUN_INTERVAL, 30},
                                 {INDEX_GC_FORK_CLEAN_THRESHOLD, 0},
                                 {INDEX_GC_FORK_CLEAN_RATIO, 200}}),
                 loaded->gcSettings);
    } else {
      expectUnset(loaded->gcSettings);
    }
    Indexes_RemoveSpecFromGlobals(ref, false);
  }
}

TEST_F(RdbMockTest, testGCSettingsUnsetOnLegacyLoad) {
  const auto originalGetKeyName = RedisModule_GetKeyNameFromIO;
  const bool originalLoading = g_isLoading;
  dict *originalRules = legacySpecRules;
  dict *originalSpecs = legacySpecDict;
  RedisModule_GetKeyNameFromIO = [](RedisModuleIO *) -> const RedisModuleString * {
    return nullptr;
  };
  g_isLoading = true;
  legacySpecRules = dictCreate(&dictTypeHeapHiddenStrings, nullptr);
  legacySpecDict = dictCreate(&dictTypeHeapHiddenStrings, nullptr);

  static constexpr char name[] = "gc_settings_legacy";
  SchemaRuleArgs *ruleArgs = static_cast<SchemaRuleArgs *>(rm_calloc(1, sizeof(*ruleArgs)));
  ruleArgs->type = rm_strdup("HASH");
  ruleArgs->prefixes = static_cast<const char **>(rm_malloc(sizeof(*ruleArgs->prefixes)));
  ruleArgs->prefixes[0] = rm_strdup("");
  ruleArgs->nprefixes = 1;
  HiddenString *key = NewHiddenString(name, sizeof(name) - 1, true);
  dictAdd(legacySpecRules, key, ruleArgs);  // the dict copies the key
  HiddenString_Free(key, true);

  // The oldest legacy encoding: no fields, no terms trie, timeout or aliases.
  GCIOPtr io(RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  RMCK_SaveStringBuffer(io.get(), name, sizeof(name));
  RMCK_SaveUnsigned(io.get(), INDEX_DEFAULT_FLAGS);
  RMCK_SaveUnsigned(io.get(), 0);  // Fields.
  for (int i = 0; i < 10; ++i) {
    RMCK_SaveUnsigned(io.get(), 0);  // Index stats.
  }
  RMCK_SaveUnsigned(io.get(), 1);  // Doc table size, counting the unused doc ID zero.
  RMCK_SaveUnsigned(io.get(), 0);  // Max doc ID.

  RefManager *rm =
      static_cast<RefManager *>(IndexSpec_LegacyRdbLoad(io.get(), LEGACY_INDEX_MIN_VERSION));
  ASSERT_NE(rm, nullptr);
  EXPECT_EQ(io->read_pos, io->buffer.size());
  StrongRef ref = {rm};
  expectUnset(static_cast<IndexSpec *>(StrongRef_Get(ref))->gcSettings);

  dictDelete(legacySpecDict, static_cast<IndexSpec *>(StrongRef_Get(ref))->specName);
  IndexSpec_RdbLoadDiscard(ref);
  dictRelease(legacySpecRules);
  dictRelease(legacySpecDict);
  legacySpecRules = originalRules;
  legacySpecDict = originalSpecs;
  g_isLoading = originalLoading;
  RedisModule_GetKeyNameFromIO = originalGetKeyName;
}

static void freeCountTrie(TrieMap *map) {
  TrieMap_Free(map, [](void *) {});
}

TEST_F(RdbMockTest, DiskTagTrieCountsRoundTrip) {
  std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  std::unique_ptr<TrieMap, decltype(&freeCountTrie)> map(NewTrieMap(), freeCountTrie);
  const char binaryTag[] = {'a', '\0', 'b'};
  TrieMap_Add(map.get(), "", 0, reinterpret_cast<void *>(uintptr_t{1}), nullptr);
  TrieMap_Add(map.get(), binaryTag, sizeof(binaryTag), reinterpret_cast<void *>(UINTPTR_MAX),
              nullptr);

  TrieMap_RdbSave(io.get(), map.get());
  io->read_pos = 0;
  std::unique_ptr<TrieMap, decltype(&freeCountTrie)> restored(TrieMap_RdbLoad(io.get()),
                                                              freeCountTrie);
  ASSERT_NE(restored, nullptr);
  EXPECT_EQ(RMCK_IsIOError(io.get()), 0);
  EXPECT_EQ(TrieMap_NUniqueKeys(restored.get()), 2u);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(TrieMap_Find(restored.get(), "", 0)), 1u);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(TrieMap_Find(restored.get(), binaryTag, sizeof(binaryTag))),
            UINTPTR_MAX);
}

TEST_F(RdbMockTest, DiskTagTrieLoadReturnsNullOnValidationAndIoErrors) {
  for (const auto &[key, count] :
       std::vector<std::pair<std::string, uint64_t>>{{std::string("tag\0", 4), 0}, {"tag", 1}}) {
    std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(RMCK_CreateRdbIO(),
                                                                 RMCK_FreeRdbIO);
    RMCK_SaveUnsigned(io.get(), 1);
    RMCK_SaveStringBuffer(io.get(), key.data(), key.size());
    RMCK_SaveDouble(io.get(), 0.0);
    RMCK_SaveUnsigned(io.get(), count);
    io->read_pos = 0;
    std::unique_ptr<TrieMap, decltype(&freeCountTrie)> restored(TrieMap_RdbLoad(io.get()),
                                                                freeCountTrie);
    EXPECT_EQ(restored, nullptr);
  }
  std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  RMCK_SaveUnsigned(io.get(), 1);
  io->read_pos = 0;
  std::unique_ptr<TrieMap, decltype(&freeCountTrie)> restored(TrieMap_RdbLoad(io.get()),
                                                              freeCountTrie);
  EXPECT_EQ(restored, nullptr);
  EXPECT_NE(RMCK_IsIOError(io.get()), 0);
}

TEST_F(RdbMockTest, DiskTagCountsRestoreSuffixBeforeStorageBinding) {
  std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  auto *diskSpec = reinterpret_cast<RedisSearchDiskIndexSpec *>(uintptr_t{1});
  std::unique_ptr<TagIndex, decltype(&TagIndex_Free)> source(NewTagIndex(diskSpec, 2, true),
                                                             TagIndex_Free);
  const char *tags[] = {"hello", "world", ""};
  IndexStats stats = {0};
  TagIndex_Commit(source.get(), tags, 3, &stats);
  TagIndex_RdbSave(io.get(), source.get());
  io->read_pos = 0;
  std::unique_ptr<TagIndex, decltype(&TagIndex_Free)> restored(TagIndex_RdbLoad(io.get(), 2, true),
                                                               TagIndex_Free);
  ASSERT_NE(restored, nullptr);
  EXPECT_EQ(restored->diskSpec, nullptr);
  EXPECT_TRUE(restored->valuesAreCounts);
  auto matches = TagIndex_GetSuffixMatches(restored.get(), "llo", 3, false, nullptr);
  ASSERT_EQ(array_len(matches), 1u);
  EXPECT_STREQ(matches[0][0], "hello");
  array_free(matches);
  auto *iter = TrieMap_IterateWithFilter(restored->values, "hel", 3, TM_PREFIX_MODE);
  char *key;
  tm_len_t len;
  void *count;
  ASSERT_EQ(TrieMapIterator_Next(iter, &key, &len, &count), 1);
  EXPECT_EQ(std::string(key, len), "hello");
  EXPECT_EQ(reinterpret_cast<uintptr_t>(count), 1u);
  EXPECT_EQ(TrieMapIterator_Next(iter, &key, &len, &count), 0);
  TrieMapIterator_Free(iter);
}

namespace {
using IoPtr = std::unique_ptr<RedisModuleIO, void (*)(RedisModuleIO *)>;

constexpr bool kMulti = true;
constexpr bool kFlat = true;

// Only a JSON path yields a multi-value vector, so flip the flag on a HASH spec.
class ScopedVectorSpec {
 public:
  explicit ScopedVectorSpec(bool multi, bool flat = false, const char *name = "reqcaps_idx");
  ~ScopedVectorSpec();
  ScopedVectorSpec(const ScopedVectorSpec &) = delete;
  ScopedVectorSpec &operator=(const ScopedVectorSpec &) = delete;

 private:
  StrongRef ref;
};

ScopedVectorSpec::ScopedVectorSpec(bool multi, bool flat, const char *name) {
  const char *algo = flat ? "FLAT" : "HNSW";
  std::array args = {"ON",   "HASH",    "SCHEMA", "vec", "VECTOR",          algo, "6",
                     "TYPE", "FLOAT32", "DIM",    "4",   "DISTANCE_METRIC", "L2",
                     "t",    "TEXT"};
  QueryError err = QueryError_Default();
  ref = IndexSpec_ParseC(nullptr, name, args.data(), args.size(), &err);
  if (QueryError_HasError(&err)) {
    ADD_FAILURE() << QueryError_GetUserError(&err);
    QueryError_ClearError(&err);
    return;
  }

  auto *sp = static_cast<IndexSpec *>(StrongRef_Get(ref));
  VecSimParams *params = &sp->fields[0].vectorOpts.vecSimParams;
  if (flat) {
    params->algoParams.bfParams.multi = multi;
  } else {
    params->algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams.multi = multi;
  }
  Spec_AddToDict(ref.rm);
}

ScopedVectorSpec::~ScopedVectorSpec() {
  if (ref.rm) {
    Indexes_RemoveSpecFromGlobals(ref, false);
  }
}

IoPtr SaveReqCaps(bool flex) {
  IoPtr io(RMCK_CreateRdbIO(), &RMCK_FreeRdbIO);
  const bool savedFlex = isFlex;
  isFlex = flex;
  Indexes_ReqCapsAuxSave2(io.get(), REDISMODULE_AUX_BEFORE_RDB);
  isFlex = savedFlex;
  return io;
}

IoPtr IoWithCaps(uint64_t caps) {
  IoPtr io(RMCK_CreateRdbIO(), &RMCK_FreeRdbIO);
  RMCK_SaveUnsigned(io.get(), caps);
  return io;
}
}  // namespace

TEST_F(RdbMockTest, ReqCapsNotWrittenForRamMultiVector) {
  ScopedVectorSpec spec(true);
  EXPECT_TRUE(SaveReqCaps(false)->buffer.empty());
}

TEST_F(RdbMockTest, ReqCapsNotWrittenForSingleValueVector) {
  ScopedVectorSpec spec(false);
  EXPECT_TRUE(SaveReqCaps(true)->buffer.empty());
}

TEST_F(RdbMockTest, ReqCapsNotWrittenForFlatSingleValueVector) {
  ScopedVectorSpec spec(!kMulti, kFlat);
  EXPECT_TRUE(SaveReqCaps(true)->buffer.empty());
}

TEST_F(RdbMockTest, ReqCapsNotWrittenWithoutIndexes) {
  EXPECT_TRUE(SaveReqCaps(true)->buffer.empty());
}

TEST_F(RdbMockTest, ReqCapsWrittenForFlexMultiVectorAndAccepted) {
  ScopedVectorSpec spec(true);
  const IoPtr io = SaveReqCaps(true);
  ASSERT_EQ(io->buffer.size(), sizeof(uint64_t));

  EXPECT_EQ(RMCK_LoadUnsigned(io.get()), REQCAP_DISK_MULTI_VECTOR);
  io->read_pos = 0;
  EXPECT_EQ(REDISMODULE_OK,
            Indexes_ReqCapsAuxLoad(io.get(), REQCAPS_ENCVER, REDISMODULE_AUX_BEFORE_RDB));
  EXPECT_EQ(0, RMCK_IsIOError(io.get()));
}

TEST_F(RdbMockTest, ReqCapsWrittenForFlexFlatMultiVector) {
  ScopedVectorSpec spec(kMulti, kFlat);
  const IoPtr io = SaveReqCaps(true);
  ASSERT_EQ(io->buffer.size(), sizeof(uint64_t));

  EXPECT_EQ(RMCK_LoadUnsigned(io.get()), REQCAP_DISK_MULTI_VECTOR);
}

TEST_F(RdbMockTest, ReqCapsWrittenOnceForSeveralFlexMultiVectorIndexes) {
  ScopedVectorSpec first(kMulti, !kFlat, "reqcaps_idx1");
  ScopedVectorSpec second(kMulti, !kFlat, "reqcaps_idx2");
  const IoPtr io = SaveReqCaps(true);
  ASSERT_EQ(io->buffer.size(), sizeof(uint64_t));

  EXPECT_EQ(RMCK_LoadUnsigned(io.get()), REQCAP_DISK_MULTI_VECTOR);
}

TEST_F(RdbMockTest, ReqCapsRegisterFailsOnDuplicateType) {
  EXPECT_EQ(REDISMODULE_ERR, Indexes_RegisterType(ctx));
}

TEST_F(RdbMockTest, ReqCapsRejectsUnknownBit) {
  const IoPtr io = IoWithCaps(REQCAP_DISK_MULTI_VECTOR | ~REQCAPS_KNOWN);
  EXPECT_EQ(REDISMODULE_ERR,
            Indexes_ReqCapsAuxLoad(io.get(), REQCAPS_ENCVER, REDISMODULE_AUX_BEFORE_RDB));
}

TEST_F(RdbMockTest, ReqCapsRejectsNewerEncverWithoutReading) {
  const IoPtr io = IoWithCaps(REQCAP_DISK_MULTI_VECTOR);
  EXPECT_EQ(REDISMODULE_ERR,
            Indexes_ReqCapsAuxLoad(io.get(), REQCAPS_ENCVER + 1, REDISMODULE_AUX_BEFORE_RDB));
  EXPECT_EQ(io->read_pos, 0u);
}

TEST_F(RdbMockTest, testRestoredAliasIsVisibleOnlyAfterIndexRegistration) {
  const char *args[] = {"ON", "HASH", "SCHEMA", "title", "TEXT"};
  const char aliasName[] = "staged_rdb_alias";
  const char duplicateAliasName[] = "duplicate_rdb_alias";
  auto freeAlias = [](HiddenString *alias) { HiddenString_Free(alias, false); };
  const std::unique_ptr<HiddenString, decltype(freeAlias)> alias(
      NewHiddenString(aliasName, sizeof(aliasName) - 1, false), freeAlias);
  const std::unique_ptr<HiddenString, decltype(freeAlias)> duplicateAlias(
      NewHiddenString(duplicateAliasName, sizeof(duplicateAliasName) - 1, false), freeAlias);
  const std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> io(
      RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  const std::unique_ptr<RedisModuleIO, decltype(&RMCK_FreeRdbIO)> duplicateIO(
      RMCK_CreateRdbIO(), RMCK_FreeRdbIO);
  ASSERT_NE(io.get(), nullptr);
  ASSERT_NE(duplicateIO.get(), nullptr);
  QueryError status = QueryError_Default();
  const auto removeSpec = [](IndexSpec *spec) {
    Indexes_RemoveSpecFromGlobals(spec->own_ref, false);
  };

  const StrongRef sourceRef =
      IndexSpec_ParseC(nullptr, "staged_rdb_idx", args, std::size(args), &status);
  std::unique_ptr<IndexSpec, decltype(removeSpec)> source(
      static_cast<IndexSpec *>(StrongRef_Get(sourceRef)), removeSpec);
  ASSERT_NE(source.get(), nullptr);
  ASSERT_EQ(REDISMODULE_OK, IndexAlias_Add(alias.get(), sourceRef, 0, &status));
  IndexSpec_RdbSave(io.get(), source.get(), 0);
  ASSERT_EQ(0, RMCK_IsIOError(io.get()));
  ASSERT_EQ(REDISMODULE_OK, IndexAlias_Del(alias.get(), sourceRef, 0, &status));
  ASSERT_EQ(REDISMODULE_OK, IndexAlias_Add(duplicateAlias.get(), sourceRef, 0, &status));
  IndexSpec_RdbSave(duplicateIO.get(), source.get(), 0);
  ASSERT_EQ(0, RMCK_IsIOError(duplicateIO.get()));
  source.reset();

  io->read_pos = 0;
  const auto discardLoaded = [](IndexSpec *spec) { IndexSpec_RdbLoadDiscard(spec->own_ref); };
  std::unique_ptr<IndexSpec, decltype(discardLoaded)> staged(
      IndexSpec_RdbLoad(io.get(), INDEX_CURRENT_VERSION, false, &status), discardLoaded);
  ASSERT_NE(staged.get(), nullptr);
  EXPECT_EQ(nullptr, IndexAlias_Get(alias.get()).rm);
  const std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> beforeRegistration(
      Indexes_GetDefinition(alias.get()), IndexSpecCache_Decref);
  EXPECT_EQ(nullptr, beforeRegistration.get());

  ASSERT_EQ(REDISMODULE_OK, Indexes_StoreSpecAfterRdbLoad(staged.get()));
  const std::unique_ptr<IndexSpec, decltype(removeSpec)> registered(staged.release(), removeSpec);
  EXPECT_EQ(registered->own_ref.rm, IndexAlias_Get(alias.get()).rm);
  const std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> afterRegistration(
      Indexes_GetDefinition(alias.get()), IndexSpecCache_Decref);
  EXPECT_EQ(registered->spcache, afterRegistration.get());

  duplicateIO->read_pos = 0;
  staged.reset(IndexSpec_RdbLoad(duplicateIO.get(), INDEX_CURRENT_VERSION, false, &status));
  ASSERT_NE(staged.get(), nullptr);
  EXPECT_EQ(nullptr, IndexAlias_Get(duplicateAlias.get()).rm);
  // The existing canonical name wins, so this load must leave both alias tables unchanged.
  ASSERT_EQ(REDISMODULE_OK, Indexes_StoreSpecAfterRdbLoad(staged.release()));
  EXPECT_EQ(nullptr, IndexAlias_Get(duplicateAlias.get()).rm);
  const std::unique_ptr<IndexSpecCache, decltype(&IndexSpecCache_Decref)> discardedDefinition(
      Indexes_GetDefinition(duplicateAlias.get()), IndexSpecCache_Decref);
  EXPECT_EQ(nullptr, discardedDefinition.get());
  EXPECT_EQ(registered->own_ref.rm, IndexAlias_Get(alias.get()).rm);
}

// A HiddenString whose buffer holds one more non-NUL byte past its length, so that saving it (which
// writes length + 1 bytes) produces the unterminated string a malformed RDB can carry.
template <size_t N>
static HiddenString *unterminatedForSave(const char (&bytes)[N]) {
  // Copies all of bytes, then rewraps that copy one byte shorter.
  HiddenString *full = NewHiddenString(bytes, N - 1, true);
  const char *buf = HiddenString_GetUnsafe(full, nullptr);
  HiddenString_Free(full, false);
  // The caller frees it with tookOwnership = true, releasing buf.
  return NewHiddenString(buf, N - 2, false);
}

// Saves a spec whose name or second alias is unterminated, then expects the load to fail without
// leaving the spec or the alias it registered before the failure behind.
static void expectUnterminatedLoadFails(bool unterminatedName) {
  const char *args[] = {"ON", "HASH", "SCHEMA", "title", "TEXT"};
  QueryError err = QueryError_Default();
  StrongRef ref = IndexSpec_ParseC(nullptr, "unterminated_idx", args, std::size(args), &err);
  ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
  const size_t specsBefore = Indexes_Count();
  IndexSpec *spec = (IndexSpec *)StrongRef_Get(ref);
  HiddenString *first = NewHiddenString("first_alias", strlen("first_alias"), false);
  HiddenString *second = NewHiddenString("ab", 2, false);
  ASSERT_EQ(REDISMODULE_OK, IndexAlias_Add(first, ref, 0, &err));
  ASSERT_EQ(REDISMODULE_OK, IndexAlias_Add(second, ref, 0, &err));
  if (unterminatedName) {
    HiddenString_Free(spec->specName, true);
    spec->specName = unterminatedForSave("idxX");
  } else {
    // Same bytes as the registered alias, so unregistering it below still finds it.
    HiddenString_Free(spec->aliases[1], true);
    spec->aliases[1] = unterminatedForSave("abX");
  }

  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, void (*)(RedisModuleIO *)> ioPtr(io, &RMCK_FreeRdbIO);
  RMCK_SaveUnsigned(io, 1);
  IndexSpec_RdbSave(io, spec, 0);
  RMCK_SaveUnsigned(io, IndexSpec_NextSpecId());
  ASSERT_EQ(0, RMCK_IsIOError(io));
  Indexes_RemoveSpecFromGlobals(ref, false);
  io->read_pos = 0;

  EXPECT_EQ(REDISMODULE_ERR,
            Indexes_RdbLoad(io, INDEX_CURRENT_VERSION, REDISMODULE_AUX_BEFORE_RDB));
  EXPECT_EQ(specsBefore, Indexes_Count());
  EXPECT_EQ(nullptr, IndexAlias_Get(first).rm);
  EXPECT_EQ(nullptr, IndexAlias_Get(second).rm);
  HiddenString_Free(first, false);
  HiddenString_Free(second, false);
}

// Index names and aliases load with the length they were saved with, minus their terminator. Names
// created before interior NULs were rejected therefore keep all of their bytes, so two that differ
// only after the NUL stay distinct, and a name or alias saved without a terminator fails the load.
TEST_F(RdbMockTest, testRdbLoadUsesSavedNameAndAliasLengths) {
  static constexpr char names[2][6] = {"idx\0A", "idx\0B"};
  static constexpr char aliases[2][5] = {"al\0A", "al\0B"};
  const size_t nameLen = sizeof(names[0]) - 1;
  const size_t aliasLen = sizeof(aliases[0]) - 1;
  const char *args[] = {"ON", "HASH", "SCHEMA", "title", "TEXT"};

  // Earlier tests in the same process may leave specs registered.
  const size_t specsBefore = Indexes_Count();
  RedisModuleIO *io = RMCK_CreateRdbIO();
  std::unique_ptr<RedisModuleIO, void (*)(RedisModuleIO *)> ioPtr(io, &RMCK_FreeRdbIO);
  RMCK_SaveUnsigned(io, std::size(names));
  for (size_t i = 0; i < std::size(names); i++) {
    QueryError err = QueryError_Default();
    StrongRef ref = IndexSpec_ParseC(nullptr, "placeholder", args, std::size(args), &err);
    ASSERT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
    IndexSpec *spec = (IndexSpec *)StrongRef_Get(ref);
    HiddenString_Free(spec->specName, true);
    spec->specName = NewHiddenString(names[i], nameLen, true);
    HiddenString *alias = NewHiddenString(aliases[i], aliasLen, false);
    ASSERT_EQ(REDISMODULE_OK, IndexAlias_Add(alias, ref, 0, &err))
        << QueryError_GetUserError(&err);
    HiddenString_Free(alias, false);
    IndexSpec_RdbSave(io, spec, 0);
    ASSERT_EQ(0, RMCK_IsIOError(io));
    // Unregisters the alias too, so the load below can register it again.
    Indexes_RemoveSpecFromGlobals(ref, false);
  }
  RMCK_SaveUnsigned(io, IndexSpec_NextSpecId());
  io->read_pos = 0;

  ASSERT_EQ(REDISMODULE_OK, Indexes_RdbLoad(io, INDEX_CURRENT_VERSION, REDISMODULE_AUX_BEFORE_RDB));
  EXPECT_EQ(0, RMCK_IsIOError(io));
  ASSERT_EQ(specsBefore + std::size(names), Indexes_Count())
      << "a spec was not loaded under its full name";

  StrongRef loadedRefs[std::size(names)] = {};
  for (size_t i = 0; i < std::size(names); i++) {
    HiddenString *name = NewHiddenString(names[i], nameLen, false);
    HiddenString *alias = NewHiddenString(aliases[i], aliasLen, false);
    StrongRef ref = {(RefManager *)dictFetchValue(specDict_g, name)};
    IndexSpec *spec = (IndexSpec *)StrongRef_Get(ref);
    ASSERT_NE(nullptr, spec) << "spec " << i << " was not loaded under its full name";
    size_t loadedLen = 0;
    const char *loaded = HiddenString_GetUnsafe(spec->specName, &loadedLen);
    EXPECT_EQ(std::string(names[i], nameLen), std::string(loaded, loadedLen));
    EXPECT_EQ(ref.rm, IndexAlias_Get(alias).rm) << "alias " << i;
    HiddenString_Free(name, false);
    HiddenString_Free(alias, false);
    loadedRefs[i] = ref;
  }
  EXPECT_NE(0, HiddenString_Compare(((IndexSpec *)StrongRef_Get(loadedRefs[0]))->specName,
                                    ((IndexSpec *)StrongRef_Get(loadedRefs[1]))->specName));
  for (StrongRef ref : loadedRefs) {
    Indexes_RemoveSpecFromGlobals(ref, false);
  }

  expectUnterminatedLoadFails(true);
  expectUnterminatedLoadFails(false);
}
