/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include "gtest/gtest.h"
extern "C" {
#include "util/dict.h"
}
#include "common.h"

// Give openVectorIndex C linkage before query_test_utils.h includes this header transitively.
extern "C" {
#include "vector_index.h"
}

#include "concurrent_ctx.h"

extern "C" {
#include "alias.h"
#include "disk_spec.h"
#include "info/info_command.h"
#include "info/field_spec_info.h"
#include "rules.h"
#include "search_disk.h"
#include "compound_field_index_ffi.h"
#include "json.h"
#include "spec_id_registry_ffi.h"
#include "search_disk_api.h"
#include "tag_index.h"
#include "vector_index.h"
#include "triemap_ffi.h"
int RegisterDebugCommands(RedisModuleCommand *debugCommand);
int TagValsCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
extern RedisSearchDiskAPI *disk;
extern bool isFlex;
}

#include "query_eval_ffi.h"
#include "query_test_utils.h"

#include <algorithm>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

namespace {

template <typename T>
struct Restore {
  T &target;
  T saved;
  explicit Restore(T &target) : target(target), saved(target) {
  }
  ~Restore() {
    target = saved;
  }
};

using Desc = std::tuple<t_fieldIndex, FieldType>;

const char *const kVectorF32Dim4[] = {"VECTOR",  "HNSW",       "14", "TYPE",
                                      "FLOAT32", "DIM",        "4",  "DISTANCE_METRIC",
                                      "L2",      "M",          "16", "EF_CONSTRUCTION",
                                      "200",     "EF_RUNTIME", "10", "RERANK",
                                      "TRUE"};

// Drives the real create/alter/load code against a recording mock of the disk API.
class DiskSchemaOpenTest : public ::testing::Test {
 protected:
  Restore<decltype(disk)> diskApi{disk};
  Restore<decltype(disk_db)> diskDb{disk_db};
  Restore<decltype(isFlex)> flex{isFlex};
  Restore<decltype(RSGlobalConfig.gcConfigParams.enableGC)> gcEnabled{
      RSGlobalConfig.gcConfigParams.enableGC};
  RedisSearchDiskAPI api{};
  std::vector<StrongRef> created;

  static inline std::vector<std::string> events;
  static inline double forwardedAlpha;
  static inline std::vector<std::vector<Desc>> openCalls;
  // The schema must be complete before the database is opened.
  static inline std::vector<size_t> numFieldsAtOpen;
  static inline std::vector<IndexFlags> flagsAtOpen;
  static inline std::vector<uint64_t> specIdsAtOpen;
  static inline bool openResult = true;
  // When set, the mock refuses the open and reports this reason through `status`.
  static inline const char *openError = nullptr;
  static inline bool initMissingResult = true;
  static inline int closeOnMainThreadCalls = 0;
  static inline int closeIndexSpecCalls = 0;
  static inline int rdbStateToken = 0;
  // Off where a spec is opened through an RDB IO, which brings its own context.
  static inline bool openFromDummyCtx = true;
  static inline SearchDiskCompactionCallbacks compactionCallbacks{};

  static bool recordSchema(RedisModuleCtx *ctx, void *privateData, IndexFlags flags,
                           const SearchDiskField *fields, size_t n) {
    auto *index = reinterpret_cast<RedisSearchDiskIndexSpec *>(privateData);
    if (openFromDummyCtx) EXPECT_EQ(ctx, RSDummyContext);
    flagsAtOpen.push_back(flags);
    numFieldsAtOpen.push_back(reinterpret_cast<IndexSpec *>(index)->numFields);
    std::vector<Desc> descs;
    bool indexMissing = false;
    for (size_t i = 0; i < n; ++i) {
      descs.emplace_back(fields[i].fieldIndex, fields[i].types);
      const auto *sp = reinterpret_cast<const IndexSpec *>(index);
      const auto *fs = sp->fields + fields[i].fieldIndex;
      EXPECT_EQ(fields[i].indexMissing, FieldSpec_IndexesMissing(fs) != 0);
      indexMissing |= fields[i].indexMissing;
      if (fields[i].types & INDEXFLD_T_VECTOR) {
        size_t nameLen;
        const char *name = HiddenString_GetUnsafe(fs->fieldName, &nameLen);
        EXPECT_NE(fields[i].fieldName, nullptr);
        EXPECT_EQ(fields[i].fieldNameLen, nameLen);
        if (fields[i].fieldName) {
          EXPECT_EQ(std::string(fields[i].fieldName, fields[i].fieldNameLen),
                    std::string(name, nameLen));
        }
        EXPECT_EQ(fields[i].vectorParams, &fs->vectorOpts.vecSimParams);
      } else {
        EXPECT_EQ(fields[i].fieldName, nullptr);
        EXPECT_EQ(fields[i].fieldNameLen, 0u);
        EXPECT_EQ(fields[i].vectorParams, nullptr);
      }
    }
    openCalls.push_back(std::move(descs));
    return openResult && (!indexMissing || initMissingResult);
  }

  void SetUp() override {
    ConcurrentSearch_CreatePool(1);
    RSGlobalConfig.gcConfigParams.enableGC = false;
    events.clear();
    openCalls.clear();
    numFieldsAtOpen.clear();
    flagsAtOpen.clear();
    specIdsAtOpen.clear();
    openResult = true;
    openError = nullptr;
    initMissingResult = true;
    closeOnMainThreadCalls = closeIndexSpecCalls = 0;
    openFromDummyCtx = true;

    api.basic.updateMemoryLimit = [](RedisSearchDisk *, size_t, size_t) { return true; };
    api.basic.reserveOpenFiles = [](RedisSearchDisk *) { return true; };
    api.basic.releaseOpenFiles = [](RedisSearchDisk *) {};
    // The mock uses the C spec as an opaque disk handle.
    api.basic.openIndexSpec = [](RedisModuleCtx *ctx, RedisSearchDisk *, const HiddenString *,
                                 const char *, size_t, uint64_t specId, DocumentType, bool,
                                 IndexFlags flags, const SearchDiskField *fields, size_t n,
                                 const SearchDiskCompactionCallbacks *callbacks, void *privateData,
                                 QueryError *status) {
      compactionCallbacks = *callbacks;
      events.emplace_back("openIndex");
      specIdsAtOpen.push_back(specId);
      if (openError) {
        QueryError_SetError(status, QUERY_ERROR_CODE_DISK_CREATION, openError);
        return static_cast<RedisSearchDiskIndexSpec *>(nullptr);
      }
      return recordSchema(ctx, privateData, flags, fields, n)
                 ? reinterpret_cast<RedisSearchDiskIndexSpec *>(privateData)
                 : nullptr;
    };
    api.basic.openIndexSpecWithRdbState =
        [](RedisModuleCtx *ctx, RedisSearchDisk *, const HiddenString *, const char *, size_t,
           uint64_t specId, DocumentType, RedisSearchDiskRdbState *state, IndexFlags flags,
           const SearchDiskField *fields, size_t n, const SearchDiskCompactionCallbacks *,
           void *privateData) {
          EXPECT_EQ(state, reinterpret_cast<RedisSearchDiskRdbState *>(&rdbStateToken));
          events.emplace_back("openIndexWithRdbState");
          specIdsAtOpen.push_back(specId);
          return recordSchema(ctx, privateData, flags, fields, n)
                     ? reinterpret_cast<RedisSearchDiskIndexSpec *>(privateData)
                     : nullptr;
        };
    api.basic.freeRdbState = [](RedisSearchDiskRdbState *) {};
    api.basic.closeIndexOnMainThread = [](RedisModuleCtx *, RedisSearchDisk *,
                                          RedisSearchDiskIndexSpec *) { ++closeOnMainThreadCalls; };
    api.basic.closeIndexSpec = [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) {
      ++closeIndexSpecCalls;
    };
    api.basic.close = [](RedisModuleCtx *, RedisSearchDisk *) {};
    api.index.markToBeDeleted = [](RedisSearchDiskIndexSpec *) {};
    // New disk indexes keep score bounds, so queries ask for the maximum document score.
    api.index.maxDocScore = [](RedisSearchDiskIndexSpec *) {
      return std::numeric_limits<double>::infinity();
    };

    api.vector.createVectorIndex = [](RedisModuleCtx *, RedisSearchDiskIndexSpec *index,
                                      const VecSimParamsDisk *params) -> void * {
      EXPECT_EQ(params->diskContext->storage, index);
      forwardedAlpha = params->indexParams->algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams.alpha;
      events.emplace_back("createVector");
      return VecSimIndex_New(params->indexParams->algoParams.tieredParams.primaryIndexParams);
    };
    api.vector.bindVectorIndexStorage = [](RedisModuleCtx *, RedisSearchDiskIndexSpec *index,
                                           void *, const VecSimParamsDisk *params) {
      EXPECT_EQ(params->diskContext->storage, index);
      events.emplace_back("bindVector");
      return true;
    };
    api.vector.freeVectorIndex = [](void *index) {
      VecSimIndex_Free(static_cast<VecSimIndex *>(index));
    };
    api.vector.supportsQuantization = [](VecSimQuantType) { return true; };
    api.metrics.activateTarget = [](RedisSearchDiskIndexSpec *) {};
    api.metrics.stopMetrics = [](RedisSearchDisk *) {};
    disk = &api;
    disk_db = reinterpret_cast<RedisSearchDisk *>(&api);
    isFlex = true;
    SearchDisk_UpdateMemoryLimit(size_t{1} << 40);
  }

  void TearDown() override {
    for (auto ref : created) {
      Indexes_RemoveSpecFromGlobals(ref, false);
    }
    if (disk_db) SearchDisk_Close(nullptr);
    ConcurrentSearch_ThreadPoolDestroy();
  }

  // FT.CREATE <name> SKIPINITIALSCAN <options...> SCHEMA <schema...>
  IndexSpec *create(const char *name, std::vector<const char *> schema, QueryError *err,
                    std::vector<const char *> options = {}) {
    std::vector<const char *> argv = {"FT.CREATE", name, "SKIPINITIALSCAN"};
    argv.insert(argv.end(), options.begin(), options.end());
    argv.push_back("SCHEMA");
    argv.insert(argv.end(), schema.begin(), schema.end());
    RMCK::ArgvList args(RSDummyContext, argv.data(), argv.size());
    IndexSpec *sp = Indexes_CreateNewSpec(RSDummyContext, args, args.size(), err);
    if (sp) created.push_back(IndexSpec_GetStrongRefUnsafe(sp));
    return sp;
  }

  // The disk metrics FT.INFO reads, all zero.
  void stubInfoMetrics() {
    api.docTable.getMaxDocId = [](RedisSearchDiskIndexSpec *) -> t_docId { return 0; };
    api.metrics.getNumRecords = [](RedisSearchDiskIndexSpec *) -> uint64_t { return 0; };
    api.metrics.getInvertedIndexTotalBlocks = [](RedisSearchDiskIndexSpec *) -> uint64_t {
      return 0;
    };
    api.metrics.getInvertedIndexTotalMemory =
        [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) -> uint64_t { return 0; };
    api.metrics.collectIndexMetrics = [](RedisSearchDisk *,
                                         RedisSearchDiskIndexSpec *) -> uint64_t { return 0; };
    api.metrics.collectInfoIndexMetrics = [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) {
      return CachedIndexMetrics{};
    };
    api.metrics.getCfFieldMetrics = [](const RedisSearchDiskIndexSpec *, t_fieldIndex) {
      return PerFieldCfDiskMetrics{};
    };
  }

  static std::vector<const char *> withVector(std::vector<const char *> schema, const char *name) {
    schema.push_back(name);
    schema.insert(schema.end(), std::begin(kVectorF32Dim4), std::end(kVectorF32Dim4));
    return schema;
  }
};

TEST_F(DiskSchemaOpenTest, CreateOpensAllFieldsOnceAfterParsing) {
  auto schema =
      withVector({"title", "TEXT", "tags", "TAG", "price", "NUMERIC", "loc", "GEO"}, "v32");
  schema.insert(schema.end(), {"v16", "VECTOR", "HNSW", "14", "TYPE", "FLOAT16", "DIM", "3",
                               "DISTANCE_METRIC", "COSINE", "M", "16", "EF_CONSTRUCTION", "200",
                               "EF_RUNTIME", "10", "RERANK", "FALSE"});
  QueryError err = QueryError_Default();
  IndexSpec *sp = create("open_fields_create", schema, &err);
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);

  EXPECT_EQ(events, (std::vector<std::string>{"openIndex"}));
  ASSERT_EQ(openCalls.size(), 1u);
  EXPECT_EQ(numFieldsAtOpen, std::vector<size_t>{6});
  EXPECT_EQ(openCalls[0], (std::vector<Desc>{
                              {0, INDEXFLD_T_FULLTEXT},
                              {1, INDEXFLD_T_TAG},
                              {2, INDEXFLD_T_NUMERIC},
                              {3, INDEXFLD_T_GEO},
                              {4, INDEXFLD_T_VECTOR},
                              {5, INDEXFLD_T_VECTOR},
                          }));
  // C-side field handles are bound after a successful database open.
  EXPECT_EQ(sp->fields[4].vectorOpts.diskCtx.storage, sp->diskSpec);
  EXPECT_TRUE(sp->fields[4].vectorOpts.diskCtx.rerank);
  EXPECT_FALSE(sp->fields[5].vectorOpts.diskCtx.rerank);
  EXPECT_NE(sp->fields[1].tagOpts.tagIndex, nullptr);
}

TEST_F(DiskSchemaOpenTest, CreateForwardsIndexFlags) {
  QueryError err = QueryError_Default();
  IndexSpec *sp = create("open_fields_flags", {"title", "TEXT"}, &err, {"NOOFFSETS", "NOFIELDS"});
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);

  EXPECT_EQ(flagsAtOpen, std::vector<IndexFlags>{sp->flags});
  EXPECT_FALSE(sp->flags & (Index_StoreTermOffsets | Index_StoreByteOffsets));
  EXPECT_FALSE(sp->flags & Index_StoreFieldFlags);
}

class DiskTurboQuantReplayTest : public DiskSchemaOpenTest,
                                 public ::testing::WithParamInterface<VecSimQuantType> {};

INSTANTIATE_TEST_SUITE_P(BothWidths, DiskTurboQuantReplayTest,
                         ::testing::Values(VecSimQuant_TQ2, VecSimQuant_TQ3));

TEST_P(DiskTurboQuantReplayTest, ReplayCreatesDiskIndexWithTrainingWhileAdmissionIsDisabled) {
  Restore gate{RSGlobalConfig.diskTurboQuantEnabled};
  Restore flags{RedisModule_GetContextFlags};
  Restore clientId{RedisModule_GetClientId};
  RSGlobalConfig.diskTurboQuantEnabled = false;

  static constexpr size_t trainingThreshold = 32;
  const std::string thresholdArg = std::to_string(trainingThreshold);
  const std::vector<const char *> schema = {
      "v", "VECTOR", "HNSW", "18", "TYPE", "FLOAT32", "DIM", "64", "DISTANCE_METRIC", "IP",
      "M", "16", "EF_CONSTRUCTION", "200", "EF_RUNTIME", "10", "RERANK", "TRUE",
      "COMPRESSION", VecSimHnswCompression_ToString(GetParam()),
      "TRAINING_THRESHOLD", thresholdArg.c_str(),
  };
  api.vector.createVectorIndex = [](RedisModuleCtx *, RedisSearchDiskIndexSpec *,
                                    const VecSimParamsDisk *params) -> void * {
    events.emplace_back("createVector");
    const auto &tiered = params->indexParams->algoParams.tieredParams;
    EXPECT_EQ(tiered.specificParams.tieredHnswDiskParams.QuantNormalizationSetSize,
              trainingThreshold);
    EXPECT_EQ(tiered.primaryIndexParams->algoParams.hnswParams.quantType, GetParam());
    return VecSimIndex_New(tiered.primaryIndexParams);
  };

  for (bool aof : {false, true}) {
    SCOPED_TRACE(aof ? "AOF replay" : "replication");
    RedisModule_GetContextFlags =
        aof ? +[](RedisModuleCtx *) { return 0; }
            : +[](RedisModuleCtx *) { return REDISMODULE_CTX_FLAGS_REPLICATED; };
    RedisModule_GetClientId =
        aof ? +[](RedisModuleCtx *) -> unsigned long long { return UINT64_MAX; } : nullptr;
    QueryError err = QueryError_Default();
    IndexSpec *sp = create(aof ? "disk_tq_aof" : "disk_tq_replica", schema, &err);
    ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
    auto *field = &sp->fields[0];
    events.clear();
    ASSERT_NE(openVectorIndex(RSDummyContext, field, true), nullptr);
    EXPECT_EQ(events, std::vector<std::string>{"createVector"});
    const auto &tiered = field->vectorOpts.vecSimParams.algoParams.tieredParams;
    EXPECT_EQ(tiered.specificParams.tieredHnswParams.QuantNormalizationSetSize, trainingThreshold);
  }
}

TEST_F(DiskSchemaOpenTest, EngineWithoutTheCallbackKeepsPreTurboQuantCodecs) {
  Restore supports{api.vector.supportsQuantization};
  api.vector.supportsQuantization = nullptr;
  for (VecSimQuantType type : {VecSimQuant_NONE, VecSimQuant_SQ8, VecSimQuant_SQ4}) {
    EXPECT_TRUE(SearchDisk_SupportsVectorQuantization(type)) << type;
  }
  for (VecSimQuantType type : {VecSimQuant_TQ2, VecSimQuant_TQ3}) {
    EXPECT_FALSE(SearchDisk_SupportsVectorQuantization(type)) << type;
  }
}

TEST_P(DiskTurboQuantReplayTest, CreateIsRefusedWhenTheEngineLacksTheQuantization) {
  Restore gate{RSGlobalConfig.diskTurboQuantEnabled};
  Restore supports{api.vector.supportsQuantization};
  RSGlobalConfig.diskTurboQuantEnabled = true;
  api.vector.supportsQuantization = [](VecSimQuantType type) { return !VecSim_IsTurboQuant(type); };
  const std::vector<const char *> schema = {
      "v",
      "VECTOR",
      "HNSW",
      "16",
      "TYPE",
      "FLOAT32",
      "DIM",
      "64",
      "DISTANCE_METRIC",
      "IP",
      "M",
      "16",
      "EF_CONSTRUCTION",
      "200",
      "EF_RUNTIME",
      "10",
      "RERANK",
      "TRUE",
      "COMPRESSION",
      VecSimHnswCompression_ToString(GetParam()),
  };
  Restore flags{RedisModule_GetContextFlags};
  Restore clientId{RedisModule_GetClientId};
  for (const char *source : {"client", "replication", "AOF replay"}) {
    SCOPED_TRACE(source);
    const std::string_view name{source};
    if (name == "replication") {
      RedisModule_GetContextFlags =
          +[](RedisModuleCtx *) { return REDISMODULE_CTX_FLAGS_REPLICATED; };
    } else if (name == "AOF replay") {
      RedisModule_GetContextFlags = +[](RedisModuleCtx *) { return 0; };
      RedisModule_GetClientId = +[](RedisModuleCtx *) -> unsigned long long { return UINT64_MAX; };
    }
    QueryError err = QueryError_Default();
    EXPECT_EQ(create("disk_tq_unsupported", schema, &err), nullptr);
    EXPECT_EQ(QueryError_GetCode(&err), QUERY_ERROR_CODE_INVAL);
    std::string message = QueryError_GetUserError(&err);
    EXPECT_NE(message.find("not supported by the disk engine"), std::string::npos) << message;
    QueryError_ClearError(&err);
    EXPECT_TRUE(openCalls.empty());
    EXPECT_TRUE(events.empty());
  }
}

// `SCORE_SKIPPING YES` or omitting it sets the index's score-skipping flag; `NO` leaves it off.
TEST_F(DiskSchemaOpenTest, CreateRecordsTheScoreSkippingOptionAsAFlag) {
  QueryError err = QueryError_Default();
  IndexSpec *on = create("skipping_on", {"title", "TEXT"}, &err, {"SCORE_SKIPPING", "YES"});
  ASSERT_NE(on, nullptr) << QueryError_GetUserError(&err);
  EXPECT_TRUE(on->flags & Index_DiskScoreSkipping);
  EXPECT_EQ(flagsAtOpen.back(), on->flags);

  IndexSpec *off = create("skipping_off", {"title", "TEXT"}, &err, {"SCORE_SKIPPING", "NO"});
  ASSERT_NE(off, nullptr) << QueryError_GetUserError(&err);
  EXPECT_FALSE(off->flags & Index_DiskScoreSkipping);

  IndexSpec *omitted = create("skipping_omitted", {"title", "TEXT"}, &err);
  ASSERT_NE(omitted, nullptr) << QueryError_GetUserError(&err);
  EXPECT_TRUE(omitted->flags & Index_DiskScoreSkipping);
}

TEST_F(DiskSchemaOpenTest, MemoryIndexDoesNotOpenDiskFieldStorage) {
  isFlex = false;
  QueryError err = QueryError_Default();
  IndexSpec *sp = create("open_fields_memory", {"title", "TEXT", "tags", "TAG"}, &err);
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  EXPECT_EQ(sp->diskSpec, nullptr);
  EXPECT_TRUE(events.empty());
  EXPECT_TRUE(openCalls.empty());
}

TEST_F(DiskSchemaOpenTest, CreateWithSchemaErrorOpensNoField) {
  QueryError err = QueryError_Default();
  EXPECT_EQ(create("open_fields_bad_schema", {"title", "TEXT", "bad", "NOSUCHTYPE"}, &err),
            nullptr);
  QueryError_ClearError(&err);
  EXPECT_TRUE(openCalls.empty());
}

// Exercises a schema with many declarations.
TEST_F(DiskSchemaOpenTest, CreateWithWideSchemaPassesEveryField) {
  std::vector<std::string> names;
  for (int i = 0; i < 20; ++i) names.push_back("f" + std::to_string(i));
  std::vector<const char *> schema;
  for (int i = 0; i < 20; ++i) {
    schema.push_back(names[i].c_str());
    schema.push_back(i % 2 ? "TAG" : "NUMERIC");
  }
  QueryError err = QueryError_Default();
  ASSERT_NE(create("open_fields_wide", schema, &err), nullptr) << QueryError_GetUserError(&err);

  ASSERT_EQ(openCalls.size(), 1u);
  std::vector<Desc> expected;
  for (t_fieldIndex i = 0; i < 20; ++i) {
    expected.emplace_back(i, i % 2 ? INDEXFLD_T_TAG : INDEXFLD_T_NUMERIC);
  }
  EXPECT_EQ(openCalls[0], expected);
}

TEST_F(DiskSchemaOpenTest, FailedMissingStorageInitFailsCreate) {
  initMissingResult = false;
  QueryError err = QueryError_Default();
  EXPECT_EQ(create("open_fields_create_missing_fail", {"tags", "TAG", "INDEXMISSING"}, &err),
            nullptr);
  EXPECT_EQ(QueryError_GetCode(&err), QUERY_ERROR_CODE_DISK_CREATION);
  QueryError_ClearError(&err);

  EXPECT_EQ(openCalls.size(), 1u);
  EXPECT_EQ(StrongRef_Get(Indexes_LoadIndexSpecUnsafe("open_fields_create_missing_fail")), nullptr);
  EXPECT_EQ(closeOnMainThreadCalls, 0);
}

TEST_F(DiskSchemaOpenTest, FailedCreateRegistersNothing) {
  openResult = false;
  QueryError err = QueryError_Default();
  EXPECT_EQ(create("open_fields_create_fail", {"title", "TEXT", "tags", "TAG"}, &err), nullptr);
  EXPECT_EQ(QueryError_GetCode(&err), QUERY_ERROR_CODE_DISK_CREATION);
  QueryError_ClearError(&err);

  EXPECT_EQ(openCalls.size(), 1u);
  EXPECT_EQ(StrongRef_Get(Indexes_LoadIndexSpecUnsafe("open_fields_create_fail")), nullptr);
  EXPECT_EQ(closeOnMainThreadCalls, 0);
  EXPECT_EQ(closeIndexSpecCalls, 0);
}

TEST_F(DiskSchemaOpenTest, FailedCreateReportsTheDiskLayersReason) {
  openError = "index name contains a NUL byte";
  QueryError err = QueryError_Default();
  EXPECT_EQ(create("open_fields_create_reason", {"title", "TEXT"}, &err), nullptr);
  EXPECT_EQ(QueryError_GetCode(&err), QUERY_ERROR_CODE_DISK_CREATION);
  std::string message = QueryError_GetUserError(&err);
  EXPECT_NE(message.find(openError), std::string::npos) << message;
  QueryError_ClearError(&err);
  EXPECT_EQ(StrongRef_Get(Indexes_LoadIndexSpecUnsafe("open_fields_create_reason")), nullptr);
}

TEST_F(DiskSchemaOpenTest, FailedCreateWithoutReasonReportsGenericError) {
  openResult = false;
  QueryError err = QueryError_Default();
  EXPECT_EQ(create("open_fields_create_generic", {"title", "TEXT"}, &err), nullptr);
  std::string message = QueryError_GetUserError(&err);
  EXPECT_NE(message.find("Could not open disk index"), std::string::npos) << message;
  QueryError_ClearError(&err);
}

TEST_F(DiskSchemaOpenTest, CreateIsRefusedAboveTheWriteBufferBudget) {
  Restore<decltype(RSGlobalConfig.diskMaxMemoryPercentage)> percentage{
      RSGlobalConfig.diskMaxMemoryPercentage};
  RSGlobalConfig.diskMaxMemoryPercentage = 50;
  // The maximum memory is the budget of two indexes.
  SearchDisk_UpdateMemoryLimit(size_t{4} * DISK_WBM_BUDGET_PER_INDEX_MB * 1024 * 1024);

  QueryError err = QueryError_Default();
  ASSERT_NE(create("open_fields_budget_1", {"title", "TEXT"}, &err), nullptr)
      << QueryError_GetUserError(&err);
  ASSERT_NE(create("open_fields_budget_2", {"title", "TEXT"}, &err), nullptr)
      << QueryError_GetUserError(&err);

  EXPECT_EQ(create("open_fields_budget_3", {"title", "TEXT"}, &err), nullptr);
  EXPECT_EQ(QueryError_GetCode(&err), QUERY_ERROR_CODE_DISK_CREATION);
  std::string message = QueryError_GetUserError(&err);
  EXPECT_NE(message.find("write-buffer budget exceeds Search disk maximum memory"),
            std::string::npos)
      << message;
  QueryError_ClearError(&err);
  EXPECT_EQ(openCalls.size(), 2u);
}

TEST_F(DiskSchemaOpenTest, BufferCachePercentageReachesDiskBackend) {
  Restore<decltype(RSGlobalConfig.diskMaxMemoryPercentage)> percentage{
      RSGlobalConfig.diskMaxMemoryPercentage};
  static size_t appliedPercentage;
  static bool applyResult;
  appliedPercentage = 0;
  applyResult = true;
  api.basic.updateMemoryLimit = [](RedisSearchDisk *, size_t, size_t maxMemoryPercentage) {
    appliedPercentage = maxMemoryPercentage;
    return applyResult;
  };

  const char *reason = nullptr;
  RSGlobalConfig.diskMaxMemoryPercentage = 45;
  EXPECT_TRUE(SearchDisk_UpdateBufferCachePercentage(&reason));
  EXPECT_EQ(appliedPercentage, 45u);

  RSGlobalConfig.diskMaxMemoryPercentage = 55;
  SearchDisk_UpdateMemoryLimit(size_t{1} << 40);
  EXPECT_EQ(appliedPercentage, 55u);

  applyResult = false;
  EXPECT_FALSE(SearchDisk_UpdateBufferCachePercentage(&reason));
  ASSERT_NE(reason, nullptr);
  EXPECT_NE(std::string(reason).find("see the log"), std::string::npos) << reason;
}

TEST_F(DiskSchemaOpenTest, BufferCachePercentageBelowTheRegisteredIndexesIsRefused) {
  Restore<decltype(RSGlobalConfig.diskMaxMemoryPercentage)> percentage{
      RSGlobalConfig.diskMaxMemoryPercentage};
  static size_t backendCalls;
  api.basic.updateMemoryLimit = [](RedisSearchDisk *, size_t, size_t) {
    ++backendCalls;
    return true;
  };
  RSGlobalConfig.diskMaxMemoryPercentage = 50;
  // The maximum memory is the budget of two indexes.
  SearchDisk_UpdateMemoryLimit(size_t{4} * DISK_WBM_BUDGET_PER_INDEX_MB * 1024 * 1024);
  QueryError err = QueryError_Default();
  ASSERT_NE(create("open_fields_percentage_1", {"title", "TEXT"}, &err), nullptr)
      << QueryError_GetUserError(&err);
  ASSERT_NE(create("open_fields_percentage_2", {"title", "TEXT"}, &err), nullptr)
      << QueryError_GetUserError(&err);
  backendCalls = 0;

  // The maximum memory is the budget of one index.
  RSGlobalConfig.diskMaxMemoryPercentage = 25;
  const char *reason = nullptr;
  EXPECT_FALSE(SearchDisk_UpdateBufferCachePercentage(&reason));
  ASSERT_NE(reason, nullptr);
  EXPECT_NE(std::string(reason).find("existing disk indexes"), std::string::npos) << reason;
  EXPECT_EQ(backendCalls, 0u);

  RSGlobalConfig.diskMaxMemoryPercentage = 50;
  EXPECT_TRUE(SearchDisk_UpdateBufferCachePercentage(&reason));
  EXPECT_EQ(backendCalls, 1u);
}

TEST_F(DiskSchemaOpenTest, ReplicatedCreateStorageFailureAborts) {
  Restore flags{RedisModule_GetContextFlags};
  RedisModule_GetContextFlags = [](RedisModuleCtx *) { return REDISMODULE_CTX_FLAGS_REPLICATED; };
  openResult = false;
  EXPECT_DEATH(
      {
        QueryError err = QueryError_Default();
        create("replicated_create_fail", {"title", "TEXT"}, &err);
      },
      "");
}

TEST_F(DiskSchemaOpenTest, ReplicatedMissingStorageFailureAborts) {
  Restore flags{RedisModule_GetContextFlags};
  RedisModule_GetContextFlags = [](RedisModuleCtx *) { return REDISMODULE_CTX_FLAGS_REPLICATED; };
  initMissingResult = false;
  EXPECT_DEATH(
      {
        QueryError err = QueryError_Default();
        create("replicated_missing_fail", {"tags", "TAG", "INDEXMISSING"}, &err);
      },
      "");
}

class DiskSchemaOpenLoadTest : public DiskSchemaOpenTest {
 protected:
  RedisModuleIO *io = nullptr;
  IndexSpec *loaded = nullptr;

  // Saves a disk index created from `schema` and loads it back without opening its disk index.
  void saveAndLoad(const char *name, std::vector<const char *> schema,
                   std::vector<const char *> options = {}, int version = INDEX_CURRENT_VERSION) {
    QueryError err = QueryError_Default();
    IndexSpec *sp = create(name, schema, &err, options);
    ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
    io = RMCK_CreateRdbIO();
    IndexSpec_RdbSave(io, sp, 0);
    ASSERT_EQ(RMCK_IsIOError(io), 0);
    Indexes_RemoveSpecFromGlobals(created.back(), false);
    created.pop_back();
    io->read_pos = 0;

    loaded = IndexSpec_RdbLoad(io, version, false, &err);
    ASSERT_NE(loaded, nullptr) << QueryError_GetUserError(&err);
    events.clear();
    openCalls.clear();
    flagsAtOpen.clear();
    specIdsAtOpen.clear();
    closeOnMainThreadCalls = closeIndexSpecCalls = 0;
  }

  void TearDown() override {
    if (loaded) {
      StrongRef ref = IndexSpec_GetStrongRefUnsafe(loaded);
      if (loaded->diskSpec) SearchDisk_CloseIndexOnMainThread(RSDummyContext, loaded);
      SchemaPrefixes_RemoveSpec(ref);
      StrongRef_Release(ref);
    }
    if (io) RMCK_FreeRdbIO(io);
    DiskSchemaOpenTest::TearDown();
  }
};

const std::vector<Desc> kLoadedFields = {
    {0, INDEXFLD_T_FULLTEXT},
    {1, INDEXFLD_T_TAG},
    {2, INDEXFLD_T_VECTOR},
};

TEST_F(DiskSchemaOpenLoadTest, LegacyHnswSchemaUsesHistoricalPruning) {
  // The previous schema encoding ended the HNSW options immediately after RERANK.
  constexpr double alpha = 1.125;
  Restore saveDouble{RedisModule_SaveDouble};
  RedisModule_SaveDouble = [](RedisModuleIO *io, double value) {
    if (value != alpha) RMCK_SaveDouble(io, value);
  };
  ASSERT_NO_FATAL_FAILURE(saveAndLoad(
      "legacy_alpha", {"v", "VECTOR", "HNSW", "16", "TYPE", "FLOAT32", "DIM", "4",
                       "DISTANCE_METRIC", "L2", "M", "16", "EF_CONSTRUCTION", "200",
                       "EF_RUNTIME", "10", "RERANK", "FALSE", "ALPHA", "1.125"},
      {}, INDEX_VECTOR_ALPHA_VERSION - 1));
  EXPECT_DOUBLE_EQ(loaded->fields[0].vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams.alpha, 1.0);
  EXPECT_FALSE(loaded->fields[0].vectorOpts.diskCtx.rerank);
}

// {M given, M the disk index is built with}
using HnswMCase = std::pair<size_t, size_t>;
const auto kHnswMCases =
    ::testing::Values(HnswMCase{1, HNSW_MIN_M}, HnswMCase{HNSW_MIN_M, HNSW_MIN_M},
                      HnswMCase{HNSW_MAX_M, HNSW_MAX_M}, HnswMCase{HNSW_MAX_M + 1, HNSW_MAX_M});

static std::vector<const char *> hnswSchemaWithM(const char *m) {
  return {"v", "VECTOR", "HNSW", "14", "TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2",
          "M", m, "EF_CONSTRUCTION", "200", "EF_RUNTIME", "10", "RERANK", "TRUE"};
}

static size_t hnswM(const IndexSpec *sp) {
  return sp->fields[0]
      .vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams.M;
}

class DiskHnswMReplayTest : public DiskSchemaOpenTest,
                            public ::testing::WithParamInterface<HnswMCase> {};

INSTANTIATE_TEST_SUITE_P(Bounds, DiskHnswMReplayTest, kHnswMCases);

TEST_P(DiskHnswMReplayTest, OnlyReplayAcceptsOutOfRangeMAndClampsIt) {
  const auto [given, expected] = GetParam();
  const std::string m = std::to_string(given);
  QueryError err = QueryError_Default();
  EXPECT_EQ(create("hnsw_m_client", hnswSchemaWithM(m.c_str()), &err) != nullptr, given == expected)
      << QueryError_GetUserError(&err);
  QueryError_ClearError(&err);

  Restore flags{RedisModule_GetContextFlags};
  RedisModule_GetContextFlags = [](RedisModuleCtx *) { return REDISMODULE_CTX_FLAGS_REPLICATED; };
  IndexSpec *sp = create("hnsw_m_replayed", hnswSchemaWithM(m.c_str()), &err);
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  EXPECT_EQ(hnswM(sp), expected);
}

class DiskHnswMLoadTest : public DiskSchemaOpenLoadTest,
                          public ::testing::WithParamInterface<HnswMCase> {};

INSTANTIATE_TEST_SUITE_P(Bounds, DiskHnswMLoadTest, kHnswMCases);

TEST_P(DiskHnswMLoadTest, RdbLoadClampsM) {
  // FT.CREATE rejects some M that older versions saved, so save the case's M in place of the
  // created one.
  static constexpr uint64_t kCreatedM = 61;
  static uint64_t savedM;
  static int replaced;
  savedM = GetParam().first;
  replaced = 0;
  Restore saveUnsigned{RedisModule_SaveUnsigned};
  RedisModule_SaveUnsigned = [](RedisModuleIO *io, uint64_t value) {
    if (value == kCreatedM) {
      ++replaced;
      value = savedM;
    }
    RMCK_SaveUnsigned(io, value);
  };
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("hnsw_m_rdb", hnswSchemaWithM("61")));
  EXPECT_EQ(replaced, 1);
  EXPECT_EQ(hnswM(loaded), GetParam().second);
}

TEST_F(DiskSchemaOpenLoadTest, RdbLoadOpensAllFieldsOnce) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad(
      "open_fields_rdb", withVector({"title", "TEXT", "tags", "TAG", "INDEXMISSING"}, "v")));

  QueryError err = QueryError_Default();
  ASSERT_EQ(IndexSpec_RdbLoadOpenDisk(RSDummyContext, loaded, false, &err), REDISMODULE_OK)
      << QueryError_GetUserError(&err);

  EXPECT_EQ(events, (std::vector<std::string>{"openIndex"}));
  ASSERT_EQ(openCalls.size(), 1u);
  EXPECT_EQ(openCalls[0], kLoadedFields);
  EXPECT_EQ(loaded->fields[2].vectorOpts.diskCtx.storage, loaded->diskSpec);
}

TEST_F(DiskSchemaOpenLoadTest, RdbLoadFailsWhenOpeningFieldsFails) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("open_fields_rdb_fail", {"title", "TEXT", "tags", "TAG"}));

  openResult = false;
  QueryError err = QueryError_Default();
  EXPECT_EQ(IndexSpec_RdbLoadOpenDisk(RSDummyContext, loaded, false, &err), REDISMODULE_ERR);
  EXPECT_EQ(QueryError_GetCode(&err), QUERY_ERROR_CODE_DISK_CREATION);
  QueryError_ClearError(&err);

  EXPECT_EQ(openCalls.size(), 1u);
  EXPECT_EQ(closeOnMainThreadCalls, 0);
}

TEST_F(DiskSchemaOpenLoadTest, RdbLoadForwardsIndexFlags) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("open_fields_rdb_flags", {"title", "TEXT"}, {"NOOFFSETS"}));

  QueryError err = QueryError_Default();
  ASSERT_EQ(IndexSpec_RdbLoadOpenDisk(RSDummyContext, loaded, false, &err), REDISMODULE_OK)
      << QueryError_GetUserError(&err);

  EXPECT_EQ(flagsAtOpen, std::vector<IndexFlags>{loaded->flags});
  EXPECT_FALSE(loaded->flags & Index_StoreTermOffsets);
}

// A loaded index keeps the mode it was created with, and opens its disk index in it.
TEST_F(DiskSchemaOpenLoadTest, RdbLoadKeepsTheScoreSkippingMode) {
  for (bool saved : {true, false}) {
    ASSERT_NO_FATAL_FAILURE(saveAndLoad(saved ? "skipping_saved_on" : "skipping_saved_off",
                                        {"title", "TEXT"},
                                        {"SCORE_SKIPPING", saved ? "YES" : "NO"}));

    QueryError err = QueryError_Default();
    ASSERT_EQ(IndexSpec_RdbLoadOpenDisk(RSDummyContext, loaded, false, &err), REDISMODULE_OK)
        << QueryError_GetUserError(&err);
    EXPECT_EQ(!!(loaded->flags & Index_DiskScoreSkipping), saved);
    ASSERT_EQ(flagsAtOpen.size(), 1u);
    EXPECT_EQ(!!(flagsAtOpen.back() & Index_DiskScoreSkipping), saved);

    StrongRef ref = IndexSpec_GetStrongRefUnsafe(loaded);
    SearchDisk_CloseIndexOnMainThread(RSDummyContext, loaded);
    SchemaPrefixes_RemoveSpec(ref);
    StrongRef_Release(ref);
    loaded = nullptr;
    RMCK_FreeRdbIO(io);
    io = nullptr;
  }
}

TEST_F(DiskSchemaOpenLoadTest, RdbLoadReportsTheDiskLayersReason) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("open_fields_rdb_reason", {"title", "TEXT"}));

  openError = "index name contains a NUL byte";
  QueryError err = QueryError_Default();
  EXPECT_EQ(IndexSpec_RdbLoadOpenDisk(RSDummyContext, loaded, false, &err), REDISMODULE_ERR);
  EXPECT_EQ(QueryError_GetCode(&err), QUERY_ERROR_CODE_DISK_CREATION);
  std::string message = QueryError_GetUserError(&err);
  EXPECT_NE(message.find(openError), std::string::npos) << message;
  QueryError_ClearError(&err);
}

// Loads through the non-SST path and plants the pending state, so vector fields, which SST load
// creates up front, are left out.

TEST_F(DiskSchemaOpenLoadTest, SstOpenOpensNonVectorFieldsOnce) {
  ASSERT_NO_FATAL_FAILURE(
      saveAndLoad("open_fields_sst", {"title", "TEXT", "tags", "TAG", "INDEXMISSING"}));
  loaded->pendingDiskRdbState = reinterpret_cast<RedisSearchDiskRdbState *>(&rdbStateToken);

  ASSERT_TRUE(IndexSpec_SSTRdbOpenAndApply(RSDummyContext, loaded));

  EXPECT_EQ(events, (std::vector<std::string>{"openIndexWithRdbState"}));
  ASSERT_EQ(openCalls.size(), 1u);
  EXPECT_EQ(openCalls[0], (std::vector<Desc>(kLoadedFields.begin(), kLoadedFields.end() - 1)));
}

TEST_F(DiskSchemaOpenLoadTest, SstOpenForwardsIndexFlags) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("open_fields_sst_flags", {"title", "TEXT"}, {"NOFIELDS"}));
  loaded->pendingDiskRdbState = reinterpret_cast<RedisSearchDiskRdbState *>(&rdbStateToken);

  ASSERT_TRUE(IndexSpec_SSTRdbOpenAndApply(RSDummyContext, loaded));

  EXPECT_EQ(flagsAtOpen, std::vector<IndexFlags>{loaded->flags});
  EXPECT_FALSE(loaded->flags & Index_StoreFieldFlags);
}

TEST_F(DiskSchemaOpenLoadTest, SstOpenPassesVectorSchemaBeforeCreatingVector) {
  double constexpr alpha = 1.125;
  ASSERT_NO_FATAL_FAILURE(saveAndLoad(
      "schema_sst_vector", {"tags", "TAG", "v", "VECTOR", "HNSW", "16", "TYPE", "FLOAT32",
                            "DIM", "4", "DISTANCE_METRIC", "L2", "M", "16", "EF_CONSTRUCTION",
                            "200", "EF_RUNTIME", "10", "RERANK", "FALSE", "ALPHA", "1.125"}));
  forwardedAlpha = 0;
  loaded->pendingDiskRdbState = reinterpret_cast<RedisSearchDiskRdbState *>(&rdbStateToken);
  ASSERT_TRUE(IndexSpec_SSTRdbOpenAndApply(RSDummyContext, loaded));
  EXPECT_EQ(events, (std::vector<std::string>{"openIndexWithRdbState", "createVector"}));
  EXPECT_DOUBLE_EQ(forwardedAlpha, alpha);
  ASSERT_EQ(openCalls.size(), 1u);
  EXPECT_EQ(openCalls[0], (std::vector<Desc>{{0, INDEXFLD_T_TAG}, {1, INDEXFLD_T_VECTOR}}));
  EXPECT_EQ(loaded->pendingDiskRdbState, nullptr);
}

TEST_F(DiskSchemaOpenLoadTest, SstOpenPassesVectorSchemaBeforeBindingVector) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("schema_sst_bind", withVector({"tags", "TAG"}, "v")));
  auto *fs = &loaded->fields[1];
  fs->vectorOpts.vecSimIndex =
      VecSimIndex_New(fs->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams);
  loaded->pendingDiskRdbState = reinterpret_cast<RedisSearchDiskRdbState *>(&rdbStateToken);
  ASSERT_TRUE(IndexSpec_SSTRdbOpenAndApply(RSDummyContext, loaded));
  EXPECT_EQ(events, (std::vector<std::string>{"openIndexWithRdbState", "bindVector"}));
  EXPECT_EQ(loaded->pendingDiskRdbState, nullptr);
}

TEST_F(DiskSchemaOpenLoadTest, SstOpenFailureConsumesPendingState) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("schema_sst_fail", {"tags", "TAG", "INDEXMISSING"}));
  loaded->pendingDiskRdbState = reinterpret_cast<RedisSearchDiskRdbState *>(&rdbStateToken);
  openResult = false;
  EXPECT_FALSE(IndexSpec_SSTRdbOpenAndApply(RSDummyContext, loaded));
  EXPECT_EQ(loaded->pendingDiskRdbState, nullptr);
  EXPECT_EQ(loaded->diskSpec, nullptr);
  EXPECT_FALSE(loaded->diskRegistered);
  EXPECT_EQ(closeOnMainThreadCalls, 0);
}

}  // namespace

TEST_F(DiskSchemaOpenTest, TagCompactionCallbackUpdatesOnlyTheSelectedField) {
  QueryError err = QueryError_Default();
  IndexSpec *sp = create("tag_compaction_counts", {"first", "TAG", "second", "TAG"}, &err);
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  const char *values[] = {"hello"};
  for (size_t field = 0; field < 2; ++field) {
    TagIndex_Commit(TagIndex_Open(&sp->fields[field]), values, 1, &sp->stats);
  }
  TagIndex_Commit(TagIndex_Open(&sp->fields[1]), values, 1, &sp->stats);
  ASSERT_NE(compactionCallbacks.decrementTagValueCount, nullptr);
  void *update = compactionCallbacks.beginUpdate(sp);
  EXPECT_FALSE(compactionCallbacks.decrementTagValueCount(update, 1, "hello", 5, 1));
  EXPECT_TRUE(compactionCallbacks.decrementTagValueCount(update, 1, "hello", 5, 1));
  compactionCallbacks.endUpdate(update);
  EXPECT_EQ(TrieMap_Find(TagIndex_Open(&sp->fields[1])->values, "hello", 5), TRIEMAP_NOTFOUND);
  EXPECT_EQ(
      reinterpret_cast<uintptr_t>(TrieMap_Find(TagIndex_Open(&sp->fields[0])->values, "hello", 5)),
      1u);
}

TEST_F(DiskSchemaOpenTest, RepeatedTagValuesCountOncePerDocument) {
  QueryError err = QueryError_Default();
  IndexSpec *sp = create("tag_repeat_counts", {"tags", "TAG", "SEPARATOR", ","}, &err);
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  DocumentField field{};
  field.unionType = FLD_VAR_T_CSTR;
  field.strval = (char *)"a,b,a,B";
  field.strlen = strlen(field.strval);
  FieldIndexerData fdata{};
  ASSERT_EQ(TagIndex_Preprocess(&sp->fields[0], &field, &fdata), 1);
  auto *idx = TagIndex_Ensure(&sp->fields[0], sp->diskSpec, false);
  ASSERT_NE(idx, nullptr);
  const size_t recordsBefore = sp->stats.numRecords;
  TagIndex_Commit(idx, (const char **)fdata.tags, array_len(fdata.tags), &sp->stats);
  TagIndex_FreePreprocessedData(fdata.tags);

  EXPECT_EQ(sp->stats.numRecords - recordsBefore, 2u);
  for (const char *value : {"a", "b"}) {
    EXPECT_EQ(reinterpret_cast<uintptr_t>(TrieMap_Find(idx->values, value, 1)), 1u) << value;
  }

  // Compaction removes each stored `(value, doc)` entry once; that must drain the count.
  void *update = compactionCallbacks.beginUpdate(sp);
  for (const char *value : {"a", "b"}) {
    EXPECT_TRUE(compactionCallbacks.decrementTagValueCount(update, 0, value, 1, 1)) << value;
  }
  compactionCallbacks.endUpdate(update);
  EXPECT_EQ(TagIndex_NUniqueValues(idx), 0u);
}

TEST_F(DiskSchemaOpenTest, TagDebugCommandsReportDiskCountsAndRejectPostingDumps) {
  QueryError err = QueryError_Default();
  IndexSpec *sp = create("tag_debug_counts", {"tags", "TAG"}, &err);
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  const char *values[] = {"hello"};
  auto *idx = TagIndex_Open(&sp->fields[0]);
  TagIndex_Commit(idx, values, 1, &sp->stats);
  TagIndex_Commit(idx, values, 1, &sp->stats);

  Restore createHook{RedisModule_CreateSubcommand};
  Restore flagsHook{RedisModule_GetContextFlagsAll};
  Restore arrayHook{RedisModule_ReplyWithArray};
  Restore lengthHook{RedisModule_ReplySetArrayLength};
  Restore stringHook{RedisModule_ReplyWithStringBuffer};
  Restore integerHook{RedisModule_ReplyWithLongLong};
  static RedisModuleCmdFunc dump;
  static RedisModuleCmdFunc info;
  static std::vector<std::string> replies;
  dump = info = nullptr;
  RedisModule_GetContextFlagsAll = [] { return 0; };
  RedisModule_CreateSubcommand = [](RedisModuleCommand *, const char *name,
                                    RedisModuleCmdFunc callback, const char *, int, int, int) {
    if (strcmp(name, "DUMP_TAGIDX") == 0) dump = callback;
    if (strcmp(name, "INFO_TAGIDX") == 0) info = callback;
    return REDISMODULE_OK;
  };
  ASSERT_EQ(RegisterDebugCommands(nullptr), REDISMODULE_OK);
  ASSERT_NE(dump, nullptr);
  ASSERT_NE(info, nullptr);
  RedisModule_ReplyWithArray = [](RedisModuleCtx *, long length) {
    replies.push_back("array:" + std::to_string(length));
    return REDISMODULE_OK;
  };
  RedisModule_ReplySetArrayLength = [](RedisModuleCtx *, long length) {
    replies.push_back("length:" + std::to_string(length));
  };
  RedisModule_ReplyWithStringBuffer = [](RedisModuleCtx *, const char *value, size_t len) {
    replies.emplace_back(value, len);
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithLongLong = [](RedisModuleCtx *, long long value) {
    replies.push_back(std::to_string(value));
    return REDISMODULE_OK;
  };

  RMCK::ArgvList dumpArgs(RSDummyContext, "FT.DEBUG", "DUMP_TAGIDX", "tag_debug_counts", "tags");
  replies.clear();
  EXPECT_EQ(dump(RSDummyContext, dumpArgs.data(), dumpArgs.size()), REDISMODULE_OK);
  EXPECT_EQ(replies, (std::vector<std::string>{"array:-1", "array:2", "hello", "2", "length:1"}));

  RMCK::ArgvList infoArgs(RSDummyContext, "FT.DEBUG", "INFO_TAGIDX", "tag_debug_counts", "tags",
                          "COUNT_VALUE_ENTRIES", "LIMIT", "10");
  replies.clear();
  EXPECT_EQ(info(RSDummyContext, infoArgs.data(), infoArgs.size()), REDISMODULE_OK);
  EXPECT_EQ(replies, (std::vector<std::string>{"array:-1", "num_values", "1", "values", "array:-1",
                                               "array:-1", "value", "hello", "num_entries", "2",
                                               "length:4", "length:1", "length:4"}));

  RMCK::ArgvList postingArgs(RSDummyContext, "FT.DEBUG", "INFO_TAGIDX", "tag_debug_counts", "tags",
                             "DUMP_ID_ENTRIES");
  RMCK_GetLastError(RSDummyContext).clear();
  EXPECT_EQ(info(RSDummyContext, postingArgs.data(), postingArgs.size()), REDISMODULE_OK);
  EXPECT_EQ(RMCK_GetLastError(RSDummyContext),
            "dump_id_entries not supported for disk-mode indexes");
  RMCK_GetLastError(RSDummyContext).clear();
}

TEST_F(DiskSchemaOpenTest, TagReaderPassesTrieCountToDisk) {
  QueryError err = QueryError_Default();
  IndexSpec *sp = create("tag_reader_counts", {"tag", "TAG"}, &err);
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  auto *tagIndex = TagIndex_Open(&sp->fields[0]);
  const char *values[] = {"hello"};
  TagIndex_Commit(tagIndex, values, 1, &sp->stats);
  TagIndex_Commit(tagIndex, values, 1, &sp->stats);

  api.index.createQueryView = [](RedisSearchDiskIndexSpec *index) {
    return reinterpret_cast<RedisSearchDiskQueryView *>(index);
  };
  api.index.freeQueryView = [](RedisSearchDiskQueryView *) {};
  static std::vector<size_t> estimates;
  static std::vector<std::pair<int, int>> yieldTargets;
  estimates.clear();
  yieldTargets.clear();
  api.index.newTagIterator = [](RedisSearchDiskIndexSpec *, const RSToken *, int yieldRequestIdx,
                                int yieldTagTermValueIdx, t_fieldIndex, double, size_t numDocs,
                                RedisSearchDiskQueryView *, QueryError *) -> QueryIterator * {
    estimates.push_back(numDocs);
    yieldTargets.emplace_back(yieldRequestIdx, yieldTagTermValueIdx);
    return nullptr;
  };

  RedisSearchCtx sctx = SEARCH_CTX_STATIC(RSDummyContext, sp);
  const std::string oversized = "hello" + std::string(size_t{UINT16_MAX} + 1, 'x');
  IndexSpec_LockRead(sp);
  const int viewStatus = SearchCtx_OpenDiskQueryView(&sctx, &err);
  if (viewStatus == REDISMODULE_OK) {
    TagIndex_OpenReader(tagIndex, &sctx, "hello", 5, nullptr, -1, 0, 1.0, sp->fields[0].index,
                        &err);
    void *entry = TrieMap_Find(tagIndex->values, "hello", 5);
    TagIndex_OpenReader(tagIndex, &sctx, "hello", 5, entry, 3, 7, 1.0, sp->fields[0].index, &err);
    TagIndex_OpenReader(tagIndex, &sctx, "missing", 7, nullptr, -1, 0, 1.0, sp->fields[0].index,
                        &err);
    TagIndex_OpenReader(tagIndex, &sctx, oversized.data(), oversized.size(), nullptr, -1, 0, 1.0,
                        sp->fields[0].index, &err);
  }
  IndexSpec_Unlock(sp);
  SearchCtx_CleanUp(&sctx);

  ASSERT_EQ(viewStatus, REDISMODULE_OK) << QueryError_GetUserError(&err);
  EXPECT_EQ(estimates, (std::vector<size_t>{2, 2, 0, 0}));
  EXPECT_EQ(yieldTargets, (std::vector<std::pair<int, int>>{{-1, 0}, {3, 7}, {-1, 0}, {-1, 0}}));
  QueryError_ClearError(&err);
}

TEST_F(DiskSchemaOpenTest, TagWildcardOpensOnlyMatchingDiskReaders) {
  QueryError err = QueryError_Default();
  IndexSpec *sp =
      create("tag_wildcard_disk", {"folded", "TAG", "exact", "TAG", "CASESENSITIVE"}, &err);
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  const char *folded[] = {"hello"};
  const char *exact[] = {"a*b?end", "axbyend", "azend"};
  TagIndex_Commit(TagIndex_Open(&sp->fields[0]), folded, 1, &sp->stats);
  TagIndex_Commit(TagIndex_Open(&sp->fields[1]), exact, std::size(exact), &sp->stats);

  Restore minPrefix{RSGlobalConfig.iteratorsConfigParams.minTermPrefix};
  RSGlobalConfig.iteratorsConfigParams.minTermPrefix = 2;
  api.index.createQueryView = [](RedisSearchDiskIndexSpec *index) {
    return reinterpret_cast<RedisSearchDiskQueryView *>(index);
  };
  api.index.freeQueryView = [](RedisSearchDiskQueryView *) {};
  static std::vector<std::string> opened;
  api.index.newTagIterator = [](RedisSearchDiskIndexSpec *, const RSToken *tok, int, int,
                                t_fieldIndex, double, size_t numDocs, RedisSearchDiskQueryView *,
                                QueryError *) -> QueryIterator * {
    EXPECT_EQ(numDocs, 1u);
    opened.emplace_back(tok->str, tok->len);
    return nullptr;
  };

  RedisSearchCtx sctx = SEARCH_CTX_STATIC(RSDummyContext, sp);
  IndexSpec_LockRead(sp);
  const int viewStatus = SearchCtx_OpenDiskQueryView(&sctx, &err);
  IndexSpec_Unlock(sp);
  ASSERT_EQ(viewStatus, REDISMODULE_OK) << QueryError_GetUserError(&err);

  const std::pair<const char *, std::vector<std::string>> cases[] = {
      {"@folded:{w'HE*'}", {"hello"}},
      {"@folded:{w'H*'}", {}},
      // RAM removes the escapes before interpreting wildcard metacharacters.
      {R"(@exact:{w'a\*b\?*'})", {"a*b?end", "axbyend"}},
  };
  for (const auto &[query, expected] : cases) {
    SCOPED_TRACE(query);
    QASTCXX ast(sctx);
    if (!ast.parse(query, 2)) {
      ADD_FAILURE() << ast.getError();
      continue;
    }
    opened.clear();
    iteratorsConfig_init(&ast.config);
    SearchOptionsCXX opts;
    IndexSpec_LockRead(sp);
    QueryIteratorTree *tree = QAST_Iterate(&ast, &opts, &sctx, 0, &err);
    QueryIteratorTree_Free(tree);
    IndexSpec_Unlock(sp);
    EXPECT_FALSE(QueryError_HasError(&err)) << QueryError_GetUserError(&err);
    EXPECT_EQ(opened, expected);
    QueryError_ClearError(&err);
  }
  SearchCtx_CleanUp(&sctx);
}

TEST_F(DiskSchemaOpenTest, TagValsEnumeratesDiskDictionary) {
  QueryError err = QueryError_Default();
  IndexSpec *sp = create("tag_vals_disk", {"tags", "TAG", "INDEXEMPTY"}, &err);
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  const char *values[] = {"hello", "", "hello"};
  TagIndex_Commit(TagIndex_Open(&sp->fields[0]), values, 3, &sp->stats);

  Restore stringHook{RedisModule_ReplyWithStringBuffer};
  RedisModule_ReplyWithStringBuffer = [](RedisModuleCtx *ctx, const char *value, size_t len) {
    RMCK_GetReplyLog(ctx).emplace_back(value, len);
    return REDISMODULE_OK;
  };

  auto &reply = RMCK_GetReplyLog(RSDummyContext);
  reply.clear();
  RMCK::ArgvList args(RSDummyContext, "FT.TAGVALS", "tag_vals_disk", "tags");
  EXPECT_EQ(TagValsCommand(RSDummyContext, args.data(), args.size()), REDISMODULE_OK);
  EXPECT_EQ(reply, (std::vector<std::string>{"set:postponed", "", "hello", "setset:2"}));
  reply.clear();
}

TEST_F(DiskSchemaOpenTest, IndexInfoReportsTagDictionaryMemoryAndResourceTotals) {
  api.docTable.getMaxDocId = [](RedisSearchDiskIndexSpec *) -> t_docId { return 0; };
  api.metrics.getNumRecords = [](RedisSearchDiskIndexSpec *) -> uint64_t { return 0; };
  api.metrics.getInvertedIndexTotalBlocks = [](RedisSearchDiskIndexSpec *) -> uint64_t {
    return 0;
  };
  api.metrics.getInvertedIndexTotalMemory =
      [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) -> uint64_t { return 0; };
  api.metrics.collectIndexMetrics = [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) -> uint64_t {
    return 0;
  };
  api.metrics.collectInfoIndexMetrics = [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) {
    CachedIndexMetrics result{};
    result.ram_usage_bytes = 123;
    result.disk_usage = 4567;
    result.memory = 99999;
    return result;
  };
  api.metrics.getTextFieldMetrics = [](const RedisSearchDiskIndexSpec *, t_fieldId) {
    return PerFieldTextDiskMetrics{};
  };
  api.metrics.getCfFieldMetrics = [](const RedisSearchDiskIndexSpec *, t_fieldIndex) {
    return PerFieldCfDiskMetrics{};
  };

  QueryError err = QueryError_Default();
  IndexSpec *withTags =
      create("info_with_tags", withVector({"tag", "TAG", "title", "TEXT"}, "embedding"), &err);
  ASSERT_NE(withTags, nullptr) << QueryError_GetUserError(&err);
  ASSERT_NE(withTags->diskSpec, nullptr);
  IndexSpec *withoutTags = create("info_without_tags", {"price", "NUMERIC"}, &err);
  ASSERT_NE(withoutTags, nullptr) << QueryError_GetUserError(&err);
  ASSERT_NE(withoutTags->diskSpec, nullptr);

  VecSimIndex *vectorIndex = openVectorIndex(RSDummyContext, &withTags->fields[2], CREATE_INDEX);
  ASSERT_NE(vectorIndex, nullptr);
  float vector[] = {1, 2, 3, 4};
  ASSERT_EQ(VecSimIndex_AddVector(vectorIndex, vector, 1), 1);
  size_t vectorRam = IndexSpec_VectorIndexesSize(withTags);
  ASSERT_GT(vectorRam, 0u);
  IndexSpec_AddTerm(withTags, "hello", 5);
  const char *values[] = {"blue", "green"};
  TagIndex *tag = TagIndex_Open(&withTags->fields[0]);
  ASSERT_NE(tag, nullptr);
  TagIndex_Commit(tag, values, std::size(values), &withTags->stats);

  Restore stringHook{RedisModule_ReplyWithSimpleString};
  Restore doubleHook{RedisModule_ReplyWithDouble};
  Restore integerHook{RedisModule_ReplyWithLongLong};
  static bool isTagOverheadKey;
  static std::string key;
  static std::map<std::string, long long> totals;
  static std::optional<double> tagOverhead;
  RedisModule_ReplyWithSimpleString = [](RedisModuleCtx *, const char *value) {
    key = value;
    isTagOverheadKey = key == "tag_overhead_sz_mb";
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithDouble = [](RedisModuleCtx *, double value) {
    if (isTagOverheadKey) {
      tagOverhead = value;
    }
    return REDISMODULE_OK;
  };

  RedisModule_ReplyWithLongLong = [](RedisModuleCtx *, long long value) {
    if (key == "ram_usage_bytes" || key == "storage_bytes") totals.emplace(key, value);
    return REDISMODULE_OK;
  };

  const auto readTagOverhead = [](const char *index) {
    isTagOverheadKey = false;
    tagOverhead.reset();
    totals.clear();
    RMCK::ArgvList args(RSDummyContext, "FT.INFO", index);
    EXPECT_EQ(IndexInfoCommand(RSDummyContext, args.data(), args.size()), REDISMODULE_OK);
    return tagOverhead;
  };
  EXPECT_GT(readTagOverhead("info_with_tags").value_or(-1.0), 0.0);
  EXPECT_EQ(totals.at("ram_usage_bytes"), 123 + IndexSpec_collect_tags_overhead(withTags) +
                                              IndexSpec_collect_text_overhead(withTags) +
                                              vectorRam);
  EXPECT_EQ(totals.at("storage_bytes"), 4567);
  EXPECT_EQ(readTagOverhead("info_without_tags"), 0.0);
  EXPECT_EQ(totals.at("ram_usage_bytes"), 123 + IndexSpec_collect_text_overhead(withoutTags));
  EXPECT_EQ(totals.at("storage_bytes"), 4567);
}

// Disk GC reads only the search-thread-gc-* run interval and clean threshold and the
// search-gc-clean-ratio-ppm globals, whatever the policy and the index's values, so those are the
// effective values a disk index reports.
TEST_F(DiskSchemaOpenTest, IndexInfoReportsDiskGCSettings) {
  stubInfoMetrics();
  QueryError err = QueryError_Default();
  IndexSpec *sp = create("info_gc_settings", {"tag", "TAG"}, &err);
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  ASSERT_NE(sp->diskSpec, nullptr);

  Restore globals{RSGlobalConfig.gcConfigParams.gcSettings};
  Restore policy{RSGlobalConfig.gcConfigParams.gcPolicy};
  RSGlobalConfig.gcConfigParams.gcPolicy = GCPolicy_Thread;
  GCSettings &global = RSGlobalConfig.gcConfigParams.gcSettings;
  global.forkGcRunIntervalSec = 20;
  global.forkGcCleanThreshold = 30;
  global.threadGcRunIntervalSec = 40;
  global.threadGcCleanThreshold = 50;
  global.gcCleanRatioPpm = 60;
  global.forkGcCleanRatioPpm = 70;
  sp->gcSettings.overrides[INDEX_GC_FORK_RUN_INTERVAL] = IndexGCOverride{true, 5};
  sp->gcSettings.overrides[INDEX_GC_THREAD_CLEAN_THRESHOLD] = IndexGCOverride{true, 0};

  Restore stringHook{RedisModule_ReplyWithSimpleString};
  Restore integerHook{RedisModule_ReplyWithLongLong};
  Restore nullHook{RedisModule_ReplyWithNull};
  RedisModule_ReplyWithSimpleString = [](RedisModuleCtx *ctx, const char *value) {
    RMCK_GetReplyLog(ctx).emplace_back("string:" + std::string(value));
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithLongLong = [](RedisModuleCtx *ctx, long long value) {
    RMCK_GetReplyLog(ctx).emplace_back("integer:" + std::to_string(value));
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithNull = [](RedisModuleCtx *ctx) {
    RMCK_GetReplyLog(ctx).emplace_back("null");
    return REDISMODULE_OK;
  };

  const auto gcSection = []() {
    auto &reply = RMCK_GetReplyLog(RSDummyContext);
    reply.clear();
    RMCK::ArgvList args(RSDummyContext, "FT.INFO", "info_gc_settings");
    EXPECT_EQ(IndexInfoCommand(RSDummyContext, args.data(), args.size()), REDISMODULE_OK);
    const auto begin = std::find(reply.begin(), reply.end(), "string:gc_settings");
    const auto end = std::find(begin, reply.end(), "string:cursor_stats");
    EXPECT_NE(end, reply.end());
    const std::vector<std::string> section(begin, end);
    reply.clear();
    return section;
  };
  EXPECT_EQ(gcSection(), (std::vector<std::string>{
                             "string:gc_settings",
                             "map:postponed",
                             "string:search-fork-gc-run-interval",
                             "map:postponed",
                             "string:override",
                             "integer:5",
                             "string:effective",
                             "null",
                             "setmap:2",
                             "string:search-thread-gc-run-interval",
                             "map:postponed",
                             "string:override",
                             "null",
                             "string:effective",
                             "integer:40",
                             "setmap:2",
                             "string:search-thread-gc-clean-threshold",
                             "map:postponed",
                             "string:override",
                             "integer:0",
                             "string:effective",
                             "integer:50",
                             "setmap:2",
                             "string:search-gc-clean-ratio-ppm",
                             "map:postponed",
                             "string:override",
                             "null",
                             "string:effective",
                             "integer:60",
                             "setmap:2",
                             "setmap:4",
                         }));

  // The FORK ratio, which disk GC does not read, appears only once the index has a value for it.
  sp->gcSettings.overrides[INDEX_GC_FORK_CLEAN_RATIO] = IndexGCOverride{true, 8};
  const std::vector<std::string> section = gcSection();
  const std::vector<std::string> forkRatio = {
      "string:search-fork-gc-clean-ratio-ppm",
      "map:postponed",
      "string:override",
      "integer:8",
      "string:effective",
      "null",
      "setmap:2",
  };
  EXPECT_NE(std::search(section.begin(), section.end(), forkRatio.begin(), forkRatio.end()),
            section.end());
  EXPECT_EQ(section.back(), "setmap:5");
}

// Distinct values catch replies that read the wrong resource member.
TEST_F(DiskSchemaOpenTest, IndexInfoReportsMissingResources) {
  api.docTable.getMaxDocId = [](RedisSearchDiskIndexSpec *) -> t_docId { return 0; };
  api.metrics.getNumRecords = [](RedisSearchDiskIndexSpec *) -> uint64_t { return 0; };
  api.metrics.getInvertedIndexTotalBlocks = [](RedisSearchDiskIndexSpec *) -> uint64_t {
    return 0;
  };
  api.metrics.getInvertedIndexTotalMemory =
      [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) -> uint64_t { return 0; };
  api.metrics.collectIndexMetrics = [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) -> uint64_t {
    return 0;
  };
  api.metrics.getCfFieldMetrics = [](const RedisSearchDiskIndexSpec *, t_fieldIndex) {
    return PerFieldCfDiskMetrics{};
  };
  api.metrics.collectInfoIndexMetrics = [](RedisSearchDisk *, RedisSearchDiskIndexSpec *) {
    CachedIndexMetrics metrics{};
    metrics.missing = {41, 42};
    return metrics;
  };

  QueryError err = QueryError_Default();
  ASSERT_NE(create("info_missing_resources", {"tag", "TAG"}, &err), nullptr)
      << QueryError_GetUserError(&err);

  Restore stringHook{RedisModule_ReplyWithSimpleString};
  Restore integerHook{RedisModule_ReplyWithLongLong};
  RedisModule_ReplyWithSimpleString = [](RedisModuleCtx *ctx, const char *value) {
    RMCK_GetReplyLog(ctx).emplace_back(value);
    return REDISMODULE_OK;
  };
  RedisModule_ReplyWithLongLong = [](RedisModuleCtx *ctx, long long value) {
    RMCK_GetReplyLog(ctx).push_back(std::to_string(value));
    return REDISMODULE_OK;
  };

  auto &reply = RMCK_GetReplyLog(RSDummyContext);
  reply.clear();
  RMCK::ArgvList args(RSDummyContext, "FT.INFO", "info_missing_resources");
  ASSERT_EQ(IndexInfoCommand(RSDummyContext, args.data(), args.size()), REDISMODULE_OK);
  const std::vector<std::string> expected = {"missing",
                                             "map:postponed",
                                             "write_buffer_ram_bytes",
                                             "41",
                                             "storage_bytes",
                                             "42",
                                             "setmap:2"};
  EXPECT_NE(std::search(reply.begin(), reply.end(), expected.begin(), expected.end()), reply.end())
      << ::testing::PrintToString(reply);
  reply.clear();
}

class DiskTagPersistenceTest : public DiskSchemaOpenTest {
 protected:
  RedisModuleIO *io = nullptr;
  IndexSpec *loaded = nullptr;

  void SetUp() override {
    DiskSchemaOpenTest::SetUp();
    api.basic.indexSpecRdbSave = [](RedisModuleIO *rdb, RedisSearchDiskIndexSpec *) {
      RMCK_SaveUnsigned(rdb, 123);
    };
    api.basic.loadRdbToTempObject = [](RedisModuleIO *rdb) {
      if (RMCK_LoadUnsigned(rdb) != 123 || RMCK_IsIOError(rdb)) {
        return static_cast<RedisSearchDiskRdbState *>(nullptr);
      }
      return reinterpret_cast<RedisSearchDiskRdbState *>(&rdbStateToken);
    };
    io = RMCK_CreateRdbIO();
  }

  IndexSpec *saveSource(int contextFlags = REDISMODULE_CTX_FLAGS_SST_RDB) {
    QueryError err = QueryError_Default();
    IndexSpec *sp = create("tag_sst_counts", {"first", "TAG", "second", "TAG"}, &err);
    EXPECT_NE(sp, nullptr) << QueryError_GetUserError(&err);
    if (!sp) return nullptr;
    const char *tags[] = {"hello", "world", ""};
    TagIndex_Commit(TagIndex_Open(&sp->fields[0]), tags, 3, &sp->stats);
    TagIndex_Commit(TagIndex_Open(&sp->fields[0]), tags, 1, &sp->stats);
    IndexSpec_RdbSave(io, sp, contextFlags);
    return sp;
  }

  void skipRdbString() {
    RedisModule_Free(RMCK_LoadStringBuffer(io, nullptr));
  }

  void skipIndexHeader() {
    io->read_pos = 0;
    skipRdbString();        // Index name
    RMCK_LoadUnsigned(io);  // Index flags
    RMCK_LoadUnsigned(io);  // Number of fields
  }

  // Advance over the schema for one TAG field in this fixture.
  void skipTagFieldSchema() {
    skipRdbString();  // Field name
    if (RMCK_LoadUnsigned(io)) {
      skipRdbString();  // Field path
    }
    RMCK_LoadUnsigned(io);  // Field types
    RMCK_LoadUnsigned(io);  // Field options
    RMCK_LoadSigned(io);    // Sort index
    RMCK_LoadUnsigned(io);  // TAG flags
    skipRdbString();        // TAG separator
  }

  void discardSource() {
    Indexes_RemoveSpecFromGlobals(created.back(), false);
    created.pop_back();
    io->read_pos = 0;
  }

  void load(int version) {
    QueryError err = QueryError_Default();
    loaded = IndexSpec_RdbLoad(io, version, true, &err);
    ASSERT_NE(loaded, nullptr) << QueryError_GetUserError(&err);
    EXPECT_EQ(io->read_pos, io->buffer.size());
  }

  void expectLoadError(int version, const char *message) {
    QueryError err = QueryError_Default();
    loaded = IndexSpec_RdbLoad(io, version, true, &err);
    EXPECT_EQ(loaded, nullptr);
    EXPECT_EQ(QueryError_GetCode(&err), QUERY_ERROR_CODE_PARSE_ARGS);
    EXPECT_NE(std::string(QueryError_GetUserError(&err)).find(message), std::string::npos);
    QueryError_ClearError(&err);
  }

  void TearDown() override {
    if (loaded) {
      if (loaded->diskSpec) SearchDisk_CloseIndexOnMainThread(RSDummyContext, loaded);
      IndexSpec_RdbLoadDiscard(IndexSpec_GetStrongRefUnsafe(loaded));
    }
    RMCK_FreeRdbIO(io);
    DiskSchemaOpenTest::TearDown();
  }
};

TEST_F(DiskTagPersistenceTest, CountsSurviveLoadingAndStorageBinding) {
  auto *source = saveSource();
  ASSERT_NE(source, nullptr);
  const auto savedSpecId = source->specId;
  discardSource();
  load(INDEX_CURRENT_VERSION);
  ASSERT_NE(loaded, nullptr);
  auto *idx = TagIndex_Open(&loaded->fields[0]);
  ASSERT_NE(idx, nullptr);
  EXPECT_TRUE(idx->valuesAreCounts);
  EXPECT_EQ(idx->diskSpec, nullptr);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(TrieMap_Find(idx->values, "hello", 5)), 2u);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(TrieMap_Find(idx->values, "world", 5)), 1u);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(TrieMap_Find(idx->values, "", 0)), 1u);
  EXPECT_EQ(TagIndex_NUniqueValues(TagIndex_Open(&loaded->fields[1])), 0u);
  ASSERT_TRUE(IndexSpec_SSTRdbOpenAndApply(RSDummyContext, loaded));
  EXPECT_EQ(specIdsAtOpen, (std::vector<uint64_t>{savedSpecId, savedSpecId}));
  EXPECT_EQ(TagIndex_Open(&loaded->fields[0]), idx);
  EXPECT_EQ(idx->diskSpec, loaded->diskSpec);
}

TEST_F(DiskTagPersistenceTest, UnboundCountDictionariesCanBeDiscarded) {
  ASSERT_NE(saveSource(), nullptr);
  discardSource();
  load(INDEX_CURRENT_VERSION);
  ASSERT_NE(loaded, nullptr);
  EXPECT_EQ(loaded->diskSpec, nullptr);
}

TEST_F(DiskTagPersistenceTest, RestoredTagQueriesAcceptMultiTermValues) {
  ASSERT_NE(saveSource(), nullptr);
  discardSource();
  load(INDEX_CURRENT_VERSION);
  ASSERT_NE(loaded, nullptr);
  ASSERT_TRUE(IndexSpec_SSTRdbOpenAndApply(RSDummyContext, loaded));
  Restore unstable{RSGlobalConfig.enableUnstableFeatures};
  RSGlobalConfig.enableUnstableFeatures = true;
  RedisSearchCtx sctx = SEARCH_CTX_STATIC(RSDummyContext, loaded);
  QASTCXX ast(sctx);
  for (const char *query :
       {"@first:{hel*}", "@first:{*llo}", "@first:{*ell*}", "@first:{w'hel*'}", "@first:>{a}"}) {
    EXPECT_TRUE(ast.isValidQuery(query, static_cast<QASTValidationFlagsSet>(0)))
        << query << ": " << ast.getError();
  }
  EXPECT_TRUE(ast.isValidQuery("@first:{hello}", static_cast<QASTValidationFlagsSet>(0)));
  EXPECT_TRUE(ast.isValidQuery("@first:{hello|world}", static_cast<QASTValidationFlagsSet>(0)));
}

TEST_F(DiskTagPersistenceTest, SstTagIndexWithoutDictionariesFailsTheSpecLoad) {
  // A plain RDB has the same field records as the SST encoding before TAG dictionaries.
  ASSERT_NE(saveSource(0), nullptr);
  discardSource();
  expectLoadError(INDEX_SST_TAG_VALUES_VERSION - 1, "SST RDB is missing the TAG dictionary");
}

TEST_F(DiskTagPersistenceTest, LegacySstWithoutTagFieldsCanLoad) {
  QueryError err = QueryError_Default();
  IndexSpec *sp = create("legacy_sst_without_tag", {"number", "NUMERIC"}, &err);
  ASSERT_NE(sp, nullptr);
  IndexSpec_RdbSave(io, sp, REDISMODULE_CTX_FLAGS_SST_RDB);
  discardSource();
  load(INDEX_SST_TAG_VALUES_VERSION - 1);
  ASSERT_NE(loaded, nullptr);
  EXPECT_TRUE(IndexSpec_SSTRdbOpenAndApply(RSDummyContext, loaded));
}

TEST_F(DiskTagPersistenceTest, LegacyPlainRdbTagIndexCanLoadWithoutDictionaries) {
  ASSERT_NE(saveSource(0), nullptr);
  discardSource();
  QueryError err = QueryError_Default();
  loaded = IndexSpec_RdbLoad(io, INDEX_SST_TAG_VALUES_VERSION - 1, false, &err);
  ASSERT_NE(loaded, nullptr) << QueryError_GetUserError(&err);
  EXPECT_EQ(TagIndex_Open(&loaded->fields[0]), nullptr);
  EXPECT_EQ(io->read_pos, io->buffer.size());
}

TEST_F(DiskTagPersistenceTest, InvalidSecondDictionaryDiscardsLoadedCountValues) {
  ASSERT_NE(saveSource(), nullptr);
  skipIndexHeader();
  skipTagFieldSchema();
  auto *firstDictionary = TagIndex_RdbLoad(io, 0, false);
  ASSERT_NE(firstDictionary, nullptr);
  TagIndex_Free(firstDictionary);
  skipTagFieldSchema();
  ASSERT_EQ(RMCK_LoadUnsigned(io), 0u);
  io->buffer.resize(io->read_pos - sizeof(uint64_t));
  RMCK_SaveUnsigned(io, 1);  // The second dictionary now claims an entry that is missing.
  discardSource();
  QueryError err = QueryError_Default();
  loaded = IndexSpec_RdbLoad(io, INDEX_CURRENT_VERSION, true, &err);
  EXPECT_EQ(loaded, nullptr);
  QueryError_ClearError(&err);
}

// Drives the end of an SST load for `loaded`, staged as the load leaves it until LOADING_ENDED.
class DiskSstFinishFallbackTest : public DiskSchemaOpenLoadTest {
 protected:
  static inline std::vector<const void *> markedForDeletion;
  // Specs whose SST disk state opens; every other staged spec fails to open.
  static inline std::set<uint64_t> openableIds;
  static inline bool restoreHasOpenFiles = true;
  std::vector<RedisModuleIO *> stagedIos;

  void SetUp() override {
    DiskSchemaOpenLoadTest::SetUp();
    markedForDeletion.clear();
    openableIds.clear();
    restoreHasOpenFiles = true;
    // The replacement spec is deserialized.
    openFromDummyCtx = false;
    api.slotMigration.forEachPendingTrim = [](RedisSearchDiskIndexSpec *,
                                              SearchDiskPendingSlotTrimCallback, void *) {};
    api.basic.reserveRestoreOpenFiles = [](RedisSearchDisk *, size_t) {
      return restoreHasOpenFiles;
    };
    api.index.markToBeDeleted = [](RedisSearchDiskIndexSpec *index) {
      markedForDeletion.push_back(index);
    };
    api.basic.openIndexSpecWithRdbState =
        [](RedisModuleCtx *, RedisSearchDisk *, const HiddenString *, const char *, size_t,
           uint64_t specId, DocumentType, RedisSearchDiskRdbState *, IndexFlags,
           const SearchDiskField *, size_t, const SearchDiskCompactionCallbacks *,
           void *privateData) {
          events.emplace_back("openIndexWithRdbState");
          return openableIds.count(specId)
                     ? reinterpret_cast<RedisSearchDiskIndexSpec *>(privateData)
                     : nullptr;
        };
  }

  void TearDown() override {
    for (auto *staged : stagedIos) RMCK_FreeRdbIO(staged);
    DiskSchemaOpenLoadTest::TearDown();
  }

  void stage() {
    loaded->pendingDiskRdbState = reinterpret_cast<RedisSearchDiskRdbState *>(&rdbStateToken);
    Spec_AddToDict(IndexSpec_GetStrongRefUnsafe(loaded).rm);
  }

  // Stages `loaded` and makes room to load the next spec of the same load. Returns its id.
  uint64_t stageAndKeepLoading() {
    stage();
    const uint64_t specId = loaded->specId;
    stagedIos.push_back(io);
    io = nullptr;
    loaded = nullptr;
    return specId;
  }

  // Finishing releases the staged spec; returns the index then registered under `name`.
  IndexSpec *finish(const char *name) {
    loaded = nullptr;
    Indexes_FinishSSTReplication(RSDummyContext);
    return registered(name);
  }

  IndexSpec *registered(const char *name) {
    auto *sp = static_cast<IndexSpec *>(StrongRef_Get(Indexes_LoadIndexSpecUnsafe(name)));
    if (sp) created.push_back(IndexSpec_GetStrongRefUnsafe(sp));
    return sp;
  }
};

TEST_F(DiskSstFinishFallbackTest, FailedOpenRebuildsTheIndexUnderAFreshId) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("sst_rebuild", {"title", "TEXT", "tags", "TAG"}));
  HiddenString *alias = NewHiddenString("sst_rebuild_alias", strlen("sst_rebuild_alias"), false);
  QueryError err = QueryError_Default();
  ASSERT_EQ(IndexAlias_Add(alias, IndexSpec_GetStrongRefUnsafe(loaded), 0, &err), REDISMODULE_OK);
  HiddenString_Free(alias, false);
  const uint64_t stagedId = loaded->specId;
  stage();
  Restore gcEnabled{RSGlobalConfig.gcConfigParams.enableGC};
  RSGlobalConfig.gcConfigParams.enableGC = true;
  api.docTable.getDeletedIdsCount = [](RedisSearchDiskIndexSpec *) { return uint64_t{0}; };
  static std::vector<const void *> activated;
  activated.clear();
  api.metrics.activateTarget = [](RedisSearchDiskIndexSpec *index) { activated.push_back(index); };

  IndexSpec *rebuilt = finish("sst_rebuild");

  ASSERT_NE(rebuilt, nullptr);
  EXPECT_EQ(events, (std::vector<std::string>{"openIndexWithRdbState", "openIndex"}));
  EXPECT_GT(rebuilt->specId, stagedId);
  EXPECT_EQ(specIdsAtOpen.back(), rebuilt->specId);
  EXPECT_EQ(SpecIdRegistry_Get(stagedId), nullptr);
  EXPECT_EQ(rebuilt->diskSpec, reinterpret_cast<RedisSearchDiskIndexSpec *>(rebuilt));
  EXPECT_EQ(rebuilt->pendingDiskRdbState, nullptr);
  EXPECT_EQ(openCalls.back(), (std::vector<Desc>{{0, INDEXFLD_T_FULLTEXT}, {1, INDEXFLD_T_TAG}}));
  EXPECT_EQ(StrongRef_Get(Indexes_LoadIndexSpecUnsafe("sst_rebuild_alias")), rebuilt);
  EXPECT_NE(rebuilt->gc, nullptr);
  EXPECT_EQ(activated, std::vector<const void *>{rebuilt});
}

TEST_F(DiskSstFinishFallbackTest, FailureAfterTheOpenDeletesTheOpenedIndex) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("sst_rebuild_vector", withVector({"tags", "TAG"}, "v")));
  openableIds.insert(loaded->specId);
  api.vector.createVectorIndex = [](RedisModuleCtx *, RedisSearchDiskIndexSpec *,
                                    const VecSimParamsDisk *) -> void * {
    events.emplace_back("createVector");
    return nullptr;
  };
  const void *staged = loaded;
  stage();

  IndexSpec *rebuilt = finish("sst_rebuild_vector");

  ASSERT_NE(rebuilt, nullptr);
  EXPECT_EQ(events,
            (std::vector<std::string>{"openIndexWithRdbState", "createVector", "openIndex"}));
  EXPECT_EQ(markedForDeletion, std::vector<const void *>{staged});
  EXPECT_EQ(closeOnMainThreadCalls, 1);
}

TEST_F(DiskSstFinishFallbackTest, FailedOpenUnderTheSstFlagDropsTheIndex) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("sst_rebuild_flagged", {"title", "TEXT"}));
  stage();
  Restore flags{RedisModule_GetContextFlags};
  RedisModule_GetContextFlags = [](RedisModuleCtx *) { return REDISMODULE_CTX_FLAGS_SST_RDB; };

  EXPECT_EQ(finish("sst_rebuild_flagged"), nullptr);
  EXPECT_EQ(events, (std::vector<std::string>{"openIndexWithRdbState"}));
}

TEST_F(DiskSstFinishFallbackTest, RebuildsOnlyTheFailedIndexesAfterOpeningTheOthers) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("sst_opens", {"title", "TEXT"}));
  const uint64_t opensId = stageAndKeepLoading();
  openableIds.insert(opensId);
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("sst_fails_a", {"title", "TEXT"}));
  const uint64_t failsAId = stageAndKeepLoading();
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("sst_fails_b", {"tags", "TAG"}));
  const uint64_t failsBId = loaded->specId;
  stage();

  IndexSpec *failsB = finish("sst_fails_b");
  IndexSpec *opens = registered("sst_opens");
  IndexSpec *failsA = registered("sst_fails_a");

  ASSERT_NE(opens, nullptr);
  ASSERT_NE(failsA, nullptr);
  ASSERT_NE(failsB, nullptr);
  // Every staged spec is opened before any replacement, so the walk never visits a replacement.
  EXPECT_EQ(events, (std::vector<std::string>{"openIndexWithRdbState", "openIndexWithRdbState",
                                              "openIndexWithRdbState", "openIndex", "openIndex"}));
  EXPECT_EQ(opens->specId, opensId);
  EXPECT_EQ(opens->diskSpec, reinterpret_cast<RedisSearchDiskIndexSpec *>(opens));
  EXPECT_GT(failsA->specId, std::max(failsAId, failsBId));
  EXPECT_GT(failsB->specId, std::max(failsAId, failsBId));
  EXPECT_NE(failsA->specId, failsB->specId);
  EXPECT_EQ(SpecIdRegistry_Get(failsAId), nullptr);
  EXPECT_EQ(SpecIdRegistry_Get(failsBId), nullptr);
}

TEST_F(DiskSstFinishFallbackTest, RebuildRefusedForOpenFilesDropsTheIndex) {
  ASSERT_NO_FATAL_FAILURE(saveAndLoad("sst_rebuild_refused", {"title", "TEXT"}));
  const uint64_t stagedId = loaded->specId;
  stage();
  restoreHasOpenFiles = false;

  EXPECT_EQ(finish("sst_rebuild_refused"), nullptr);
  EXPECT_EQ(events, (std::vector<std::string>{"openIndexWithRdbState"}));
  EXPECT_EQ(SpecIdRegistry_Get(stagedId), nullptr);
}

TEST(DiskMultiValueSupport, OnlySupportedFieldTypes) {
  EXPECT_TRUE(SearchDisk_SupportsMultiValue(INDEXFLD_T_FULLTEXT));
  EXPECT_TRUE(SearchDisk_SupportsMultiValue(INDEXFLD_T_TAG));
  EXPECT_TRUE(SearchDisk_SupportsMultiValue(INDEXFLD_T_NUMERIC));
  EXPECT_TRUE(SearchDisk_SupportsMultiValue(INDEXFLD_T_GEO));
  EXPECT_TRUE(SearchDisk_SupportsMultiValue(INDEXFLD_T_VECTOR));
  EXPECT_FALSE(SearchDisk_SupportsMultiValue(INDEXFLD_T_GEOMETRY));
}

TEST_F(DiskSchemaOpenTest, CompactionReportsADrainedNestedNumericTerminalToTheCollector) {
  // NESTED needs JSON; only paths are parsed, since nothing here reads a document.
  Restore<decltype(japi)> savedJson{japi};
  Restore<decltype(japi_ver)> savedJsonVersion{japi_ver};
  RedisJSONAPI json = {};
  json.pathParse = [](const char *path, RedisModuleCtx *, RedisModuleString **) -> JSONPath {
    return new std::string(path);
  };
  json.pathParseNoErrorMsg = [](const char *path) -> JSONPath { return new std::string(path); };
  json.pathFree = [](JSONPath path) { delete static_cast<const std::string *>(path); };
  json.pathIsSingle = [](JSONPath) { return 0; };
  json.pathHasDefinedOrder = [](JSONPath) { return 1; };
  japi = &json;
  japi_ver = 10;

  QueryError err = QueryError_Default();
  IndexSpec *sp = create("nested_drained",
                         {"$.items[*]", "AS", "items", "NESTED", "2", "$.color", "AS", "color",
                          "TAG", "$.price", "AS", "price", "NUMERIC"},
                         &err, {"ON", "JSON"});
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  CompoundFieldIndex *index = sp->fields[0].nestedOpts.compoundIndex;
  ASSERT_NE(index, nullptr);

  ASSERT_NE(compactionCallbacks.markNestedNumericTerminalDrained, nullptr);
  void *update = compactionCallbacks.beginUpdate(sp);
  compactionCallbacks.markNestedNumericTerminalDrained(update, 0, 7);
  compactionCallbacks.endUpdate(update);

  NestedNumericDrop *drop = CompoundFieldIndex_BeginNumericDrop(index);
  ASSERT_EQ(NestedNumericDrop_Len(drop), 1u);
  EXPECT_EQ(NestedNumericDrop_Id(drop, 0), 7u);
  EXPECT_EQ(CompoundFieldIndex_FinishNumericDrop(index, drop), 0u);

  // Freed here, while the stub that frees its paths is still installed.
  Indexes_RemoveSpecFromGlobals(created.back(), false);
  created.pop_back();
}

TEST_F(DiskSchemaOpenTest, NestedTagLongerThanTheCountKeyStillReadsDisk) {
  // NESTED needs JSON; only paths are parsed, since nothing here reads a document.
  Restore<decltype(japi)> savedJson{japi};
  Restore<decltype(japi_ver)> savedJsonVersion{japi_ver};
  RedisJSONAPI json = {};
  json.pathParse = [](const char *path, RedisModuleCtx *, RedisModuleString **) -> JSONPath {
    return new std::string(path);
  };
  json.pathParseNoErrorMsg = [](const char *path) -> JSONPath { return new std::string(path); };
  json.pathFree = [](JSONPath path) { delete static_cast<const std::string *>(path); };
  json.pathIsSingle = [](JSONPath) { return 0; };
  json.pathHasDefinedOrder = [](JSONPath) { return 1; };
  japi = &json;
  japi_ver = 10;

  QueryError err = QueryError_Default();
  IndexSpec *sp = create("nested_long_tag",
                         {"$.items[*]", "AS", "items", "NESTED", "2", "$.color", "AS", "color",
                          "TAG", "$.size", "AS", "size", "TAG"},
                         &err, {"ON", "JSON"});
  ASSERT_NE(sp, nullptr) << QueryError_GetUserError(&err);
  CompoundFieldIndex *index = sp->fields[0].nestedOpts.compoundIndex;
  ASSERT_NE(index, nullptr);

  // One document holds (red, s) and (red, a value too long for the count dictionary's key).
  const std::string longValue(size_t{UINT16_MAX} + 1, 'x');
  NestedRows *rows = NestedRows_New(1);
  for (const std::string &size : {std::string("s"), longValue}) {
    NestedRows_PushTagKey(rows, "red", 3);
    NestedRows_FinishTag(rows, size.data(), size.size());
  }
  char stageErr[256] = {0};
  NestedStagedDocument *staged =
      CompoundFieldIndex_StageDocument(index, 1, rows, stageErr, sizeof(stageErr));
  NestedRows_Free(rows);
  ASSERT_NE(staged, nullptr) << stageErr;
  CompoundIndexOutcome outcome{};
  CompoundFieldIndex_ApplyStaged(index, staged, &outcome);
  NestedStagedDocument_Free(staged);

  api.index.createQueryView = [](RedisSearchDiskIndexSpec *index) {
    return reinterpret_cast<RedisSearchDiskQueryView *>(index);
  };
  api.index.freeQueryView = [](RedisSearchDiskQueryView *) {};
  // The value each reader was opened for, past the routing prefix, and its estimate.
  static std::vector<std::pair<size_t, size_t>> opened;
  opened.clear();
  api.index.newNestedTagIterator = [](RedisSearchDiskIndexSpec *, const RSToken *tok, int, int,
                                      t_fieldIndex, size_t, double, size_t numDocs,
                                      RedisSearchDiskQueryView *, QueryError *) -> QueryIterator * {
    opened.emplace_back(tok->len, numDocs);
    return nullptr;
  };

  RedisSearchCtx sctx = SEARCH_CTX_STATIC(RSDummyContext, sp);
  IndexSpec_LockRead(sp);
  const int viewStatus = SearchCtx_OpenDiskQueryView(&sctx, &err);
  IndexSpec_Unlock(sp);
  ASSERT_EQ(viewStatus, REDISMODULE_OK) << QueryError_GetUserError(&err);

  // The routing prefix is the routing value and its separator.
  const size_t prefix = strlen("red") + 1;
  const std::pair<std::string, std::vector<std::pair<size_t, size_t>>> cases[] = {
      {"s", {{prefix + 1, 1}}},
      // Counts 0 although a document holds it: the reader opens, as for a TAG field.
      {longValue, {{prefix + longValue.size(), 0}}},
      // A value no document holds, short enough to be counted, opens nothing.
      {"absent", {}},
  };
  for (const auto &[size, expected] : cases) {
    SCOPED_TRACE(size.size());
    const std::string query = "@items:( @color:{red} @size:{" + size + "} )";
    QASTCXX ast(sctx);
    if (!ast.parse(query.c_str(), 2)) {
      ADD_FAILURE() << ast.getError();
      continue;
    }
    opened.clear();
    iteratorsConfig_init(&ast.config);
    SearchOptionsCXX opts;
    IndexSpec_LockRead(sp);
    QueryIteratorTree *tree = QAST_Iterate(&ast, &opts, &sctx, 0, &err);
    QueryIteratorTree_Free(tree);
    IndexSpec_Unlock(sp);
    EXPECT_EQ(opened, expected);
    QueryError_ClearError(&err);
  }
  SearchCtx_CleanUp(&sctx);

  // Freed here, while the stub that frees its paths is still installed.
  Indexes_RemoveSpecFromGlobals(created.back(), false);
  created.pop_back();
}
