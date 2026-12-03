/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "spec.h"
#include "util/gil_gate.h"

#include <math.h>
#include <limits.h>
#include <sched.h>
#include <string.h>
// __GLIBC__; glibc-only header
#if __has_include(<features.h>)
#include <features.h>  // IWYU pragma: keep
#endif
#include <stdio.h>
#include <strings.h>
#include <sys/param.h>

#include "document.h"
#include "inverted_index_ffi.h"
#include "numeric_range_tree_ffi.h"
#include "composite_index_ffi.h"
#include "rlookup_load_document.h"

#include <ctype.h>
#include <unistd.h>

#include "triemap_ffi.h"
#include "util/logging.h"
#include "util/likely.h"
#include "rmutil/util.h"
#include "rmutil/rm_assert.h"
#include "trie/trie.h"
#include "rmalloc.h"
#include "config.h"
#include "cursor.h"
#include "tag_index.h"
#include "redis_index.h"
#include "indexer.h"
#include "suffix.h"
#include "alias.h"
#include "module.h"
#include "rules.h"
#include "doc_types.h"
#include "doc_id_meta.h"
#include "rdb.h"
#include "commands.h"
#include "obfuscation/obfuscation_api.h"
#include "info/global_stats.h"
#include "debug_commands.h"
#include "info/info_redis/threads/current_thread.h"
#include "util/hash/hash.h"
#include "util/misc.h"
#include "notifications.h"
#include "info/field_spec_info.h"
#include "rs_wall_clock.h"
#include "search_disk.h"
#include "search_disk_utils.h"
#include "iterators_ffi.h"
#include "vecsim/vec_sim.h"
#include "geometry/geometry_types.h"
#include "geometry_index.h"
#include "json.h"
#include "language.h"
#include "obfuscation/hidden.h"
#include "obfuscation/hidden_unicode.h"
#include "query_error_ffi.h"
#include "rejson_api.h"
#include "search_ctx.h"
#include "search_result_rs.h"
#include "thpool/thpool.h"
#include "trie/trie_node.h"
#include "util/strconv.h"
#include "vector_index.h"

///////////////////////////////////////////////////////////////////////////////////////////////

const char *(*IndexAlias_GetUserTableName)(RedisModuleCtx *, const char *) = NULL;

RedisModuleType *IndexSpecType;

// Maximum number of indexes that can be created.
// Can be modified via FT.DEBUG for testing.
uint32_t maxIndexes_g = DEFAULT_MAX_INDEXES;

dict *legacySpecDict;
dict *legacySpecRules;

// Pending or in-progress index drops
uint16_t pendingIndexDropCount_g = 0;

// Global monotonically increasing counter for unique spec incarnation IDs.
// Each new IndexSpec gets the next value, ensuring that even if an index is
// dropped and recreated with the same name, the new incarnation has a different ID.
static uint64_t nextSpecId_g = 1;

Version redisVersion;
Version rlecVersion;
bool isEnterprise = false;
bool isCrdt;
bool isTrimming = false;
bool isFlex = false;

// Default values make no limits.
size_t memoryLimit = -1;
size_t used_memory = 0;

static redisearch_thpool_t *cleanPool = NULL;
static GilGate cleanPoolGilGate = GIL_GATE_INIT;

extern DebugCTX globalDebugCtx;


// Forward declaration for disk validation
inline static bool isSpecOnDiskForValidation(const IndexSpec *sp);

/**
 * Checks if SST persistence is enabled for the given RDB context.
 */
bool CheckRdbSstPersistence(RedisModuleCtx *ctx, const char* prefix) {
  const bool useSst = IS_SST_RDB_IN_PROCESS(ctx);
  RedisModule_Log(ctx, "notice", "%s, SST persistence: %s", prefix, useSst ? "true" : "false");
  return useSst;
}

//---------------------------------------------------------------------------------------------



static void setMemoryInfo(RedisModuleCtx *ctx) {
  #define MIN_NOT_0(a,b) (((a)&&(b))?MIN((a),(b)):MAX((a),(b)))
  RedisModuleServerInfoData *info = RedisModule_GetServerInfo(ctx, "memory");

  size_t maxmemory = RedisModule_ServerInfoGetFieldUnsigned(info, "maxmemory", NULL);
  size_t max_process_mem = RedisModule_ServerInfoGetFieldUnsigned(info, "max_process_mem", NULL); // Enterprise limit
  maxmemory = MIN_NOT_0(maxmemory, max_process_mem);

  size_t total_system_memory = RedisModule_ServerInfoGetFieldUnsigned(info, "total_system_memory", NULL);
  memoryLimit = MIN_NOT_0(maxmemory, total_system_memory);

  used_memory = RedisModule_ServerInfoGetFieldUnsigned(info, "used_memory", NULL);

  RedisModule_FreeServerInfo(ctx, info);
}

/*
 * Get a field spec by field name. Case sensitive!
 * Return the field spec if found, NULL if not.
 * Assuming the spec is properly locked before calling this function.
 */
const FieldSpec *IndexSpec_GetFieldWithLength(const IndexSpec *spec, const char *name, size_t len) {
  for (size_t i = 0; i < spec->numFields; i++) {
    const FieldSpec *fs = spec->fields + i;
    if (!HiddenString_CompareC(fs->fieldName, name, len)) {
      return fs;
    }
  }
  return NULL;
}

const FieldSpec *IndexSpec_GetField(const IndexSpec *spec, const HiddenString *name) {
  for (size_t i = 0; i < spec->numFields; i++) {
    const FieldSpec *fs = spec->fields + i;
    if (!HiddenString_Compare(fs->fieldName, name)) {
      return fs;
    }
  }
  return NULL;
}

// Assuming the spec is properly locked before calling this function.
t_fieldMask IndexSpec_GetFieldBit(IndexSpec *spec, const char *name, size_t len) {
  const FieldSpec *fs = IndexSpec_GetFieldWithLength(spec, name, len);
  if (!fs || !FieldSpec_IsIndexableText(fs)) return 0;

  return FIELD_BIT(fs);
}

// Assuming the spec is properly locked before calling this function.
int IndexSpec_CheckPhoneticEnabled(const IndexSpec *sp, t_fieldMask fm) {
  if (!(sp->flags & Index_HasPhonetic)) {
    return 0;
  }

  if (fm == 0 || fm == RS_FIELDMASK_ALL) {
    // No fields -- implicit phonetic match!
    return 1;
  }

  for (size_t ii = 0; ii < sp->numFields; ++ii) {
    const FieldSpec *fs = sp->fields + ii;
    if (FieldSpec_IsIndexableTextInMask(fs, fm) && FieldSpec_IsPhonetics(fs)) {
      return 1;
    }
  }
  return 0;
}

// Assuming the spec is properly locked before calling this function.
int IndexSpec_CheckAllowSlopAndInorder(const IndexSpec *spec, t_fieldMask fm, QueryError *status) {
  for (size_t ii = 0; ii < spec->numFields; ++ii) {
    const FieldSpec *fs = spec->fields + ii;
    if (FieldSpec_IsIndexableTextInMask(fs, fm) && FieldSpec_IsUndefinedOrder(fs)) {
      QueryError_SetWithUserDataFmt(
          status, QUERY_ERROR_CODE_BAD_ORDER_OPTION,
          "slop/inorder are not supported for field with undefined ordering", " `%s`",
          HiddenString_GetUnsafe(fs->fieldName, NULL));
      return 0;
    }
  }
  return 1;
}

// Assuming the spec is properly locked before calling this function.
const FieldSpec *IndexSpec_GetFieldBySortingIndex(const IndexSpec *sp, uint16_t idx) {
  for (size_t ii = 0; ii < sp->numFields; ++ii) {
    if (sp->fields[ii].options & FieldSpec_Sortable && sp->fields[ii].sortIdx == idx) {
      return sp->fields + ii;
    }
  }
  return NULL;
}

// Assuming the spec is properly locked before calling this function.
const char *IndexSpec_GetFieldNameByBit(const IndexSpec *sp, t_fieldMask id) {
  for (int i = 0; i < sp->numFields; i++) {
    if (FieldSpec_IsIndexableText(&sp->fields[i]) && FIELD_BIT(&sp->fields[i]) == id) {
      return HiddenString_GetUnsafe(sp->fields[i].fieldName, NULL);
    }
  }
  return NULL;
}

// Get the field spec by the field mask.
const FieldSpec *IndexSpec_GetFieldByBit(const IndexSpec *sp, t_fieldMask id) {
  for (int i = 0; i < sp->numFields; i++) {
    if (FieldSpec_IsIndexableText(&sp->fields[i]) && FIELD_BIT(&sp->fields[i]) == id) {
      return &sp->fields[i];
    }
  }
  return NULL;
}

// Get the field specs that match a field mask.
arrayof(FieldSpec *) IndexSpec_GetFieldsByMask(const IndexSpec *sp, t_fieldMask mask) {
  arrayof(FieldSpec *) res = array_new(FieldSpec *, 2);
  for (int i = 0; i < sp->numFields; i++) {
    if (FieldSpec_IsIndexableTextInMask(sp->fields + i, mask)) {
      array_append(res, sp->fields + i);
    }
  }
  return res;
}

//---------------------------------------------------------------------------------------------

// Forward declaration
static StrongRef IndexSpec_ParseFromArgCursor(RedisModuleCtx *ctx, const HiddenString *name,
                                           ArgsCursor *ac_in, QueryError *status);
static void IndexSpec_BindFieldsStorage(IndexSpec *sp);

/*
* Parse an index spec from redis command arguments.
* Returns REDISMODULE_ERR if there's a parsing error.
* The command only receives the relevant part of argv.
*
* The format currently is FT.CREATE {index} [NOOFFSETS] [NOFIELDS] [NOFREQS]
    SCHEMA {field} [TEXT [WEIGHT {weight}]] | [NUMERIC]
*/
StrongRef IndexSpec_ParseRedisArgs(RedisModuleCtx *ctx, const HiddenString *name,
                                    RedisModuleString **argv, int argc, QueryError *status) {
  ArgsCursor ac = {0};
  ArgsCursor_InitRString(&ac, argv, argc);
  // IndexSpec_ParseFromArgCursor returns a valid spec, or sets the error and
  // returns INVALID_STRONG_REF after tearing down its partial state.
  return IndexSpec_ParseFromArgCursor(ctx, name, &ac, status);
}

arrayof(FieldSpec *) getFieldsByType(IndexSpec *spec, FieldType type) {
#define FIELDS_ARRAY_CAP 2
  arrayof(FieldSpec *) fields = array_new(FieldSpec *, FIELDS_ARRAY_CAP);
  for (int i = 0; i < spec->numFields; ++i) {
    if (FIELD_IS(spec->fields + i, type)) {
      array_append(fields, &(spec->fields[i]));
    }
  }
  return fields;
}

/* Check if Redis is currently loading from RDB. Our thread starts before RDB loading is finished */
int isRdbLoading(RedisModuleCtx *ctx) {
  long long isLoading = 0;
  RMUtilInfo *info = RMUtil_GetRedisInfo(ctx);
  if (!info) {
    return 0;
  }

  if (!RMUtilInfo_GetInt(info, "loading", &isLoading)) {
    isLoading = 0;
  }

  RMUtilRedisInfo_Free(info);
  return isLoading == 1;
}

//---------------------------------------------------------------------------------------------

void IndexSpec_LegacyFree(void *spec) {
  // free legacy index do nothing, it will be called only
  // when the index key will be deleted and we keep the legacy
  // index pointer in the legacySpecDict so we will free it when needed
}

static void IndexSpec_TimedOutProc(RedisModuleCtx *ctx, WeakRef w_ref) {
  // we need to delete the spec from the specDict_g, as far as the user see it,
  // this spec was deleted and its memory will be freed in a background thread.

  // attempt to promote the weak ref to a strong ref
  StrongRef spec_ref = WeakRef_Promote(w_ref);
  WeakRef_Release(w_ref);

  IndexSpec *sp = StrongRef_Get(spec_ref);
  if (!sp) {
    // the spec was already deleted, nothing to do here
    return;
  }
  const char* name = IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog);
  RedisModule_Log(RSDummyContext, REDISMODULE_LOGLEVEL_VERBOSE, "Freeing index %s by timer", name);

  sp->isTimerSet = false;
  if (RS_IsMock) {
    IndexSpec_Free(sp);
  } else {
    // called on master shard for temporary indexes and deletes all documents by defaults
    // pass FT.DROPINDEX with "DD" flag to self.
    RedisModuleCallReply *rep = RedisModule_Call(RSDummyContext, CMD_FOR_COORDINATOR(RS_DROP_INDEX_CMD), "cc!", HiddenString_GetUnsafe(sp->specName, NULL), "DD");
    if (rep) {
      RedisModule_FreeCallReply(rep);
    }
  }

  RedisModule_Log(RSDummyContext, REDISMODULE_LOGLEVEL_VERBOSE, "Freeing index '%s' by timer: done", name);
  StrongRef_Release(spec_ref);
}

// Assuming the GIL is held.
// This can be done without locking the spec for write, since the timer is not modified or read by any other thread.
void IndexSpec_SetTimeoutTimer(IndexSpec *sp, WeakRef spec_ref) {
  if (sp->isTimerSet) {
    WeakRef old_timer_ref;
    if (RedisModule_StopTimer(RSDummyContext, sp->timerId, (void **)&old_timer_ref) == REDISMODULE_OK) {
      WeakRef_Release(old_timer_ref);
    }
  }
  sp->timerId = RedisModule_CreateTimer(RSDummyContext, sp->timeout,
                                        (RedisModuleTimerProc)IndexSpec_TimedOutProc, spec_ref.rm);
  sp->isTimerSet = true;
}

// Assuming the spec is properly guarded before calling this function (GIL or write lock).
void IndexSpec_ResetTimeoutTimer(IndexSpec *sp) {
  if (sp->isTimerSet) {
    WeakRef old_timer_ref;
    if (RedisModule_StopTimer(RSDummyContext, sp->timerId, (void **)&old_timer_ref) == REDISMODULE_OK) {
      WeakRef_Release(old_timer_ref);
    }
  }
  sp->timerId = 0;
  sp->isTimerSet = false;
}


//---------------------------------------------------------------------------------------------


size_t IndexSpec_collect_numeric_overhead(IndexSpec *sp) {
  // Traverse the fields and calculates the overhead of the numeric tree index
  size_t overhead = 0;
  for (size_t i = 0; i < sp->numFields; i++) {
    FieldSpec *fs = sp->fields + i;
    if (FIELD_IS(fs, INDEXFLD_T_NUMERIC | INDEXFLD_T_GEO)) {
      NumericRangeTree *rt = openNumericOrGeoIndex(sp, fs, DONT_CREATE_INDEX);
      // Numeric index was not initialized yet
      if (!rt) {
        continue;
      }

      overhead += NumericRangeTree_BaseSize();
    }
  }
  return overhead;
}

size_t IndexSpec_collect_tags_overhead(const IndexSpec *sp) {
  // Traverse the fields and calculates the overhead of the tags
  size_t overhead = 0;
  for (size_t i = 0; i < sp->numFields; i++) {
    FieldSpec *fs = sp->fields + i;
    if (FIELD_IS(fs, INDEXFLD_T_TAG)) {
      overhead += TagIndex_GetOverhead(fs);
    }
  }
  return overhead;
}

size_t IndexSpec_collect_text_overhead(const IndexSpec *sp) {
  // Traverse the fields and calculates the overhead of the text suffixes
  size_t overhead = 0;
  // Collect overhead from sp->terms
  overhead += TrieType_MemUsage(sp->terms);
  // Collect overhead from sp->suffix
  if (sp->suffix) {
    // TODO: Count the values' memory as well
    overhead += TrieType_MemUsage(sp->suffix);
  }
  return overhead;
}

static size_t indexSpecTotalMemUsage(IndexSpec *sp, size_t tags_overhead, size_t text_overhead,
                                     size_t vector_overhead, bool info, size_t disk_memory) {
  size_t res = 0;

  // For disk indexes, add storage + in-memory components.
  if (sp->diskSpec) {
    res += info ? disk_memory : SearchDisk_CollectIndexMetrics(sp->diskSpec);
  }

  res += sp->docs.memsize;
  res += DocTable_DeletedDocsMemoryUsage(&sp->docs);
  res += DocTable_KeyMapMemoryUsage(&sp->docs);
  res += sp->docs.sortablesSize;
  res += text_overhead ? text_overhead :  IndexSpec_collect_text_overhead(sp);
  res += tags_overhead ? tags_overhead : IndexSpec_collect_tags_overhead(sp);
  res += IndexSpec_collect_numeric_overhead(sp);
  res += sp->stats.invertedSize;
  res += sp->stats.offsetVecsSize;
  res += sp->stats.termsSize;
  res += vector_overhead;
  return res;
}

size_t IndexSpec_TotalMemUsage(IndexSpec *sp, size_t tags_overhead, size_t text_overhead,
                               size_t vector_overhead) {
  return indexSpecTotalMemUsage(sp, tags_overhead, text_overhead, vector_overhead, false, 0);
}

size_t IndexSpec_TotalMemUsageForInfo(IndexSpec *sp, size_t vector_overhead, size_t disk_memory) {
  return indexSpecTotalMemUsage(sp, 0, 0, vector_overhead, true, disk_memory);
}

const char *IndexSpec_FormatName(const IndexSpec *sp, bool obfuscate) {
    return obfuscate ? sp->obfuscatedName : HiddenString_GetUnsafe(sp->specName, NULL);
}

char *IndexSpec_FormatObfuscatedName(const HiddenString *specName) {
  Sha1 sha1;
  size_t len;
  const char* value = HiddenString_GetUnsafe(specName, &len);
  Sha1_Compute(value, len, &sha1);
  char buffer[MAX_OBFUSCATED_INDEX_NAME];
  Obfuscate_Index(&sha1, buffer);
  return rm_strdup(buffer);
}

/* Build a new IndexSpec from a redis command, wiring up its GC, cursors and
 * (for temporary indexes) timeout timer.
 *
 * Builds the spec only: it does not publish it into the global registry or start
 * the initial scan. Use Indexes_CreateNewSpec (indexes.h) as the FT.CREATE entry
 * point - it performs the existence/limit checks, registers the spec, and
 * schedules the initial scan around this call. */
// TODO: multithreaded: use global metadata locks to protect global data structures
IndexSpec *IndexSpec_CreateNew(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                               QueryError *status) {
  setMemoryInfo(ctx);
  size_t nameLen;
  const char *rawName = RedisModule_StringPtrLen(argv[1], &nameLen);
  HiddenString *name = NewHiddenString(rawName, nameLen, true);
  // Create the IndexSpec, along with its corresponding weak\strong refs
  StrongRef spec_ref = IndexSpec_ParseRedisArgs(ctx, name, &argv[2], argc - 2, status);
  IndexSpec *sp = StrongRef_Get(spec_ref);
  if (sp == NULL) {
    return NULL;
  }

  // Start the garbage collector
  IndexSpec_StartGC(spec_ref, sp, sp->diskSpec ? GCPolicy_Disk : GCPolicy_Fork);

  // Initialize the spec's cursor-related fields.
  sp->activeCursors = 0;
  sp->activeCoordCursors = 0;

  // set timeout for temporary index on master
  if ((sp->flags & Index_Temporary) && IsMaster()) {
    IndexSpec_SetTimeoutTimer(sp, StrongRef_Demote(spec_ref));
  }

  // (Lazily) Subscribe to keyspace notifications, now that we have at least one
  // spec
  Initialize_KeyspaceNotifications();

  return sp;
}

//---------------------------------------------------------------------------------------------

static bool checkPhoneticAlgorithmAndLang(const char *matcher) {
  if (strlen(matcher) != 5) {
    return false;
  }
  if (matcher[0] != 'd' || matcher[1] != 'm' || matcher[2] != ':') {
    return false;
  }

#define LANGUAGES_SIZE 4
  char *languages[] = {"en", "pt", "fr", "es"};

  bool langauge_found = false;
  for (int i = 0; i < LANGUAGES_SIZE; ++i) {
    if (matcher[3] == languages[i][0] && matcher[4] == languages[i][1]) {
      langauge_found = true;
    }
  }

  return langauge_found;
}

// Tries to get vector data type from ac. This function need to stay updated with
// the supported vector data types list of VecSim.
static int parseVectorField_GetType(ArgsCursor *ac, VecSimType *type) {
  const char *typeStr;
  size_t len;
  int rc;
  if ((rc = AC_GetString(ac, &typeStr, &len, 0)) != AC_OK) {
    return rc;
  }
  // Uncomment these when support for other type is added.
  if (STR_EQCASE(typeStr, len, VECSIM_TYPE_FLOAT32))
    *type = VecSimType_FLOAT32;
  else if (STR_EQCASE(typeStr, len, VECSIM_TYPE_FLOAT64))
    *type = VecSimType_FLOAT64;
  else if (STR_EQCASE(typeStr, len, VECSIM_TYPE_FLOAT16))
    *type = VecSimType_FLOAT16;
  else if (STR_EQCASE(typeStr, len, VECSIM_TYPE_BFLOAT16))
    *type = VecSimType_BFLOAT16;
  else if (STR_EQCASE(typeStr, len, VECSIM_TYPE_UINT8))
    *type = VecSimType_UINT8;
  else if (STR_EQCASE(typeStr, len, VECSIM_TYPE_INT8))
    *type = VecSimType_INT8;
  // else if (STR_EQCASE(typeStr, len, VECSIM_TYPE_INT32))
  //   *type = VecSimType_INT32;
  // else if (STR_EQCASE(typeStr, len, VECSIM_TYPE_INT64))
  //   *type = VecSimType_INT64;
  else
    return AC_ERR_ENOENT;
  return AC_OK;
}

// Tries to get distance metric from ac. This function need to stay updated with
// the supported distance metric functions list of VecSim.
static int parseVectorField_GetMetric(ArgsCursor *ac, VecSimMetric *metric) {
  const char *metricStr;
  int rc;
  if ((rc = AC_GetString(ac, &metricStr, NULL, 0)) != AC_OK) {
    return rc;
  }
  if (!strcasecmp(VECSIM_METRIC_IP, metricStr))
    *metric = VecSimMetric_IP;
  else if (!strcasecmp(VECSIM_METRIC_L2, metricStr))
    *metric = VecSimMetric_L2;
  else if (!strcasecmp(VECSIM_METRIC_COSINE, metricStr))
    *metric = VecSimMetric_Cosine;
  else
    return AC_ERR_ENOENT;
  return AC_OK;
}

static int parseVectorField_GetHnswQuantType(ArgsCursor *ac, VecSimQuantType *quantType) {
  const char *quantTypeStr;
  size_t len;
  int rc;
  if ((rc = AC_GetString(ac, &quantTypeStr, &len, 0)) != AC_OK) {
    return rc;
  }
  if (STR_EQCASE(quantTypeStr, len, VECSIM_SQ8)) {
    *quantType = VecSimQuant_SQ8;
  } else {
    return AC_ERR_ENOENT;
  }
  return AC_OK;
}

// Parsing for Quantization parameter in SVS algorithm
static int parseVectorField_GetQuantBits(ArgsCursor *ac, VecSimSvsQuantBits *quantBits) {
  const char *quantBitsStr;
  size_t len;
  int rc;
  if ((rc = AC_GetString(ac, &quantBitsStr, &len, 0)) != AC_OK) {
    return rc;
  }
  if (STR_EQCASE(quantBitsStr, len, VECSIM_LVQ_8))
    *quantBits = VecSimSvsQuant_8;
  else if (STR_EQCASE(quantBitsStr, len, VECSIM_LVQ_4))
    *quantBits = VecSimSvsQuant_4;
  else if (STR_EQCASE(quantBitsStr, len, VECSIM_LVQ_4X4))
    *quantBits = VecSimSvsQuant_4x4;
  else if (STR_EQCASE(quantBitsStr, len, VECSIM_LVQ_4X8))
    *quantBits = VecSimSvsQuant_4x8;
  else if (STR_EQCASE(quantBitsStr, len, VECSIM_LEANVEC_4X8))
    *quantBits = VecSimSvsQuant_4x8_LeanVec;
  else if (STR_EQCASE(quantBitsStr, len, VECSIM_LEANVEC_8X8))
    *quantBits = VecSimSvsQuant_8x8_LeanVec;
  else
    return AC_ERR_ENOENT;
  return AC_OK;
}

// memoryLimit / 10 - default is 10% of global memory limit
#define ACTUAL_MEMORY_LIMIT ((memoryLimit == 0) ? SIZE_MAX : memoryLimit)
#define BLOCK_MEMORY_LIMIT ((RSGlobalConfig.vssMaxResize) ? RSGlobalConfig.vssMaxResize : ACTUAL_MEMORY_LIMIT / 10)

static int parseVectorField_validate_hnsw(VecSimParams *params, QueryError *status) {
  VecSimParams *primaryParams = params->algo == VecSimAlgo_TIERED
                                    ? params->algoParams.tieredParams.primaryIndexParams
                                    : params;
  HNSWParams *hnswParams = &primaryParams->algoParams.hnswParams;
  size_t blobSize;
  if (!VectorIndex_GetBlobSize(hnswParams->dim, hnswParams->type, &blobSize, status)) {
    return 0;
  }
  const VecSimParams *estimateParams = primaryParams;
  if (hnswParams->quantType == VecSimQuant_SQ8) {
    estimateParams = params;
  }
  // BLOCK_SIZE is deprecated and not respected when set by user as of INDEX_VECSIM_SVS_VAMANA_VERSION.
  size_t elementSize = VecSimIndex_EstimateElementSize(estimateParams);
  // Calculating max block size (in # of vectors), according to memory limits
  size_t maxBlockSize = BLOCK_MEMORY_LIMIT / elementSize;
  hnswParams->blockSize = MIN(DEFAULT_BLOCK_SIZE, maxBlockSize);
  if (hnswParams->blockSize == 0) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, "Vector index element size",
                                  " %zu exceeded maximum size allowed by server limit which is %zu",
                                  elementSize, BLOCK_MEMORY_LIMIT);
    return 0;
  }
  size_t index_size_estimation = VecSimIndex_EstimateInitialSize(estimateParams);
  index_size_estimation += elementSize * hnswParams->blockSize;

  RedisModule_Log(
      RSDummyContext, REDISMODULE_LOGLEVEL_NOTICE,
      "Creating vector index of type HNSW. Required memory for a block of %zu vectors: %zuB",
      hnswParams->blockSize, index_size_estimation);
  return 1;
}

static int parseVectorField_validate_flat(VecSimParams *params, QueryError *status) {
  size_t blobSize;
  if (!VectorIndex_GetBlobSize(params->algoParams.bfParams.dim, params->algoParams.bfParams.type,
                               &blobSize, status)) {
    return 0;
  }
  // BLOCK_SIZE is deprecated and not respected when set by user as of INDEX_VECSIM_SVS_VAMANA_VERSION.
  size_t elementSize = VecSimIndex_EstimateElementSize(params);
  // Calculating max block size (in # of vectors), according to memory limits
  size_t maxBlockSize = BLOCK_MEMORY_LIMIT / elementSize;
  params->algoParams.bfParams.blockSize = MIN(DEFAULT_BLOCK_SIZE, maxBlockSize);
  if (params->algoParams.bfParams.blockSize == 0) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, "Vector index element size",
      " %zu exceeded maximum size allowed by server limit which is %zu", elementSize, maxBlockSize);
    return 0;
  }
  // Calculating index size estimation, after first vector block was allocated.
  size_t index_size_estimation = VecSimIndex_EstimateInitialSize(params);
  index_size_estimation += elementSize * params->algoParams.bfParams.blockSize;

  RedisModule_Log(RSDummyContext, REDISMODULE_LOGLEVEL_NOTICE,
    "Creating vector index of type FLAT. Required memory for a block of %zu vectors: %zuB",
    params->algoParams.bfParams.blockSize, index_size_estimation);
  return 1;
}

static int parseVectorField_validate_svs(VecSimParams *params, QueryError *status) {
  size_t blobSize;
  if (!VectorIndex_GetBlobSize(params->algoParams.svsParams.dim, params->algoParams.svsParams.type,
                               &blobSize, status)) {
    return 0;
  }
  size_t elementSize = VecSimIndex_EstimateElementSize(params);
  // Calculating max block size (in # of vectors), according to memory limits
  size_t maxBlockSize = BLOCK_MEMORY_LIMIT / elementSize;
  // Block size should be min(maxBlockSize, DEFAULT_BLOCK_SIZE)
  params->algoParams.svsParams.blockSize = MIN(DEFAULT_BLOCK_SIZE, maxBlockSize);

  // Calculating index size estimation, after first vector block was allocated.
  size_t index_size_estimation = VecSimIndex_EstimateInitialSize(params);
  index_size_estimation += elementSize * params->algoParams.svsParams.blockSize;
  if (params->algoParams.svsParams.blockSize == 0) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, "Vector index element size",
      " %zu exceeded maximum size allowed by server limit which is %zu", elementSize, maxBlockSize);
    return 0;
  }
  RedisModule_Log(RSDummyContext, REDISMODULE_LOGLEVEL_NOTICE,
    "Creating vector index of type SVS-VAMANA. Required memory for a block of %zu vectors: %zuB",
    params->algoParams.svsParams.blockSize,  index_size_estimation);
  return 1;
}

int VecSimIndex_validate_params(RedisModuleCtx *ctx, VecSimParams *params, QueryError *status) {
  setMemoryInfo(ctx);
  bool valid = false;
  if (VecSimAlgo_HNSWLIB == params->algo) {
    valid = parseVectorField_validate_hnsw(params, status);
  } else if (VecSimAlgo_BF == params->algo) {
    valid = parseVectorField_validate_flat(params, status);
  } else if (VecSimAlgo_SVS == params->algo) {
    valid = parseVectorField_validate_svs(params, status);
  } else if (VecSimAlgo_TIERED == params->algo) {
    if (params->algoParams.tieredParams.primaryIndexParams->algo == VecSimAlgo_HNSWLIB) {
      valid = parseVectorField_validate_hnsw(params, status);
    } else {
      return VecSimIndex_validate_params(ctx, params->algoParams.tieredParams.primaryIndexParams,
                                         status);
    }
  }
  return valid ? REDISMODULE_OK : REDISMODULE_ERR;
}

#define VECSIM_ALGO_PARAM_MSG(algo, param) "vector similarity " algo " index `" param "`"

static int parseVectorField_hnsw(IndexSpec *sp, FieldSpec *fs, ArgsCursor *ac, QueryError *status,
                                 bool *rerank) {
  int rc;
  TieredIndexParams *tieredParams = &fs->vectorOpts.vecSimParams.algoParams.tieredParams;
  HNSWParams *hnswParams = &tieredParams->primaryIndexParams->algoParams.hnswParams;

  // HNSW mandatory params.
  bool mandtype = false;
  bool mandsize = false;
  bool mandmetric = false;
  // Disk-mode mandatory params (tracked here, validated later in parseVectorField)
  bool mandM = false;
  bool mandEfConstruction = false;
  bool mandEfRuntime = false;
  bool rerank_seen = false;
  bool trainingThresholdSet = false;

  // Get number of parameters and create a sub-cursor for them
  size_t expNumParam;
  if ((rc = AC_GetSize(ac, &expNumParam, 0)) != AC_OK) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad arguments", " for vector similarity number of parameters: %s", AC_Strerror(rc));
    return 0;
  }
  // Create a sub-cursor with exactly expNumParam arguments
  ArgsCursor subAc;
  if ((rc = AC_GetSlice(ac, &subAc, expNumParam)) != AC_OK) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad arguments", " for vector similarity: not enough arguments");
    return 0;
  }

  while (!AC_IsAtEnd(&subAc)) {
    if (AC_AdvanceIfMatch(&subAc, VECSIM_TYPE)) {
      if ((rc = parseVectorField_GetType(&subAc, &hnswParams->type)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_HNSW, VECSIM_TYPE), rc);
        return 0;
      }
      mandtype = true;
    } else if (AC_AdvanceIfMatch(&subAc, VECSIM_DIM)) {
      if ((rc = AC_GetSize(&subAc, &hnswParams->dim, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_HNSW, VECSIM_DIM), rc);
        return 0;
      }
      mandsize = true;
    } else if (AC_AdvanceIfMatch(&subAc, VECSIM_DISTANCE_METRIC)) {
      if ((rc = parseVectorField_GetMetric(&subAc, &hnswParams->metric)) != AC_OK) {
        QERR_MKBADARGS_AC(status,  VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_HNSW, VECSIM_DISTANCE_METRIC), rc);
        return 0;
      }
      mandmetric = true;
    } else if (AC_AdvanceIfMatch(&subAc, VECSIM_INITIAL_CAP)) {
      if ((rc = AC_GetSize(&subAc, &hnswParams->initialCapacity, 0)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_HNSW, VECSIM_INITIAL_CAP), rc);
        return 0;
      }
    } else if (AC_AdvanceIfMatch(&subAc, VECSIM_M)) {
      if ((rc = AC_GetSize(&subAc, &hnswParams->M, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_HNSW, VECSIM_M), rc);
        return 0;
      }
      mandM = true;
    } else if (AC_AdvanceIfMatch(&subAc, VECSIM_EFCONSTRUCTION)) {
      if ((rc = AC_GetSize(&subAc, &hnswParams->efConstruction, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_HNSW, VECSIM_EFCONSTRUCTION), rc);
        return 0;
      }
      mandEfConstruction = true;
    } else if (AC_AdvanceIfMatch(&subAc, VECSIM_EFRUNTIME)) {
      if ((rc = AC_GetSize(&subAc, &hnswParams->efRuntime, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_HNSW, VECSIM_EFRUNTIME), rc);
        return 0;
      }
      mandEfRuntime = true;
    } else if (AC_AdvanceIfMatch(&subAc, VECSIM_EPSILON)) {
      if ((rc = AC_GetDouble(&subAc, &hnswParams->epsilon, AC_F_GE0)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_HNSW, VECSIM_EPSILON), rc);
        return 0;
      }
    } else if (AC_AdvanceIfMatch(&subAc, VECSIM_COMPRESSION)) {
      if ((rc = parseVectorField_GetHnswQuantType(&subAc, &hnswParams->quantType)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_HNSW, VECSIM_COMPRESSION),
                          rc);
        return 0;
      }
    } else if (AC_AdvanceIfMatch(&subAc, VECSIM_TRAINING_THRESHOLD)) {
      size_t *threshold = &tieredParams->specificParams.tieredHnswParams.QuantNormalizationSetSize;
      if ((rc = AC_GetSize(&subAc, threshold, 0)) != AC_OK) {
        QERR_MKBADARGS_AC(
            status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_HNSW, VECSIM_TRAINING_THRESHOLD), rc);
        return 0;
      }
      if (*threshold > HNSW_QUANT_MAX_TRAINING_THRESHOLD) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
                                         "TRAINING_THRESHOLD cannot exceed %d",
                                         HNSW_QUANT_MAX_TRAINING_THRESHOLD);
        return 0;
      }
      trainingThresholdSet = true;
    } else if (AC_AdvanceIfMatch(&subAc, VECSIM_RERANK)) {
      if (!isSpecOnDiskForValidation(sp)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_INVAL,
          "RERANK is only supported for disk-based vector indexes");
        return 0;
      }
      if (rerank_seen) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
          "Duplicate RERANK parameter");
        return 0;
      }
      if (AC_IsAtEnd(&subAc)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, VECSIM_RERANK " requires an argument");
        return 0;
      }
      size_t rerank_len;
      const char *rerank_value = AC_GetStringNC(&subAc, &rerank_len);
      if (STR_EQCASE(rerank_value, rerank_len, "TRUE")) {
        *rerank = true;
      } else if (STR_EQCASE(rerank_value, rerank_len, "FALSE")) {
        *rerank = false;
      } else {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
          "Syntax error: RERANK value must be TRUE or FALSE");
        return 0;
      }
      rerank_seen = true;
    } else {
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad arguments for algorithm", " %s: %s", VECSIM_ALGORITHM_HNSW, AC_GetStringNC(&subAc, NULL));
      return 0;
    }
  }
  if (!mandtype) {
    VECSIM_ERR_MANDATORY(status, VECSIM_ALGORITHM_HNSW, VECSIM_TYPE);
    return 0;
  }
  if (!mandsize) {
    VECSIM_ERR_MANDATORY(status, VECSIM_ALGORITHM_HNSW, VECSIM_DIM);
    return 0;
  }
  if (!mandmetric) {
    VECSIM_ERR_MANDATORY(status, VECSIM_ALGORITHM_HNSW, VECSIM_DISTANCE_METRIC);
    return 0;
  }

  if (hnswParams->quantType != VecSimQuant_NONE && hnswParams->type != VecSimType_FLOAT32 &&
      hnswParams->type != VecSimType_FLOAT16) {
    QueryError_SetError(status, QUERY_ERROR_CODE_INVAL,
                        "COMPRESSION is only supported for FLOAT32 and FLOAT16 vector types");
    return 0;
  }
  if (hnswParams->quantType == VecSimQuant_NONE && trainingThresholdSet) {
    QueryError_SetError(status, QUERY_ERROR_CODE_INVAL,
                        "TRAINING_THRESHOLD is irrelevant when compression was not requested");
    return 0;
  }
  if (hnswParams->quantType != VecSimQuant_NONE && !trainingThresholdSet) {
    tieredParams->specificParams.tieredHnswParams.QuantNormalizationSetSize =
        HNSW_QUANT_DEFAULT_TRAINING_THRESHOLD;
  }
  // Disk-mode validation: enforce mandatory parameters
  if (isSpecOnDiskForValidation(sp)) {
    // Keep this admission gate out of shared parameter validation, which also runs on RDB load.
    if (hnswParams->quantType == VecSimQuant_SQ8 && !RSGlobalConfig.diskSq8Enabled) {
      QueryError_SetError(status, QUERY_ERROR_CODE_INVAL,
                          "Disk COMPRESSION SQ8 is disabled; enable search-disk-sq8-enabled "
                          "only after all nodes have upgraded");
      return 0;
    }
    if (hnswParams->type != VecSimType_FLOAT32 && hnswParams->type != VecSimType_FLOAT16 &&
        hnswParams->type != VecSimType_FLOAT64) {
      const char *typeName = VecSimType_ToString(hnswParams->type);
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
        "Disk index does not support %s vector type", typeName);
      return 0;
    }
    if (hnswParams->multi) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
        "Disk index does not support multi-value vectors");
      return 0;
    }
    if (!mandM) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
        "Disk HNSW index requires M parameter");
      return 0;
    }
    if (!mandEfConstruction) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
        "Disk HNSW index requires EF_CONSTRUCTION parameter");
      return 0;
    }
    if (!mandEfRuntime) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
        "Disk HNSW index requires EF_RUNTIME parameter");
      return 0;
    }
    if (!rerank_seen) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
        "Disk HNSW index requires RERANK parameter");
      return 0;
    }
  }

  // Calculating expected blob size of a vector in bytes.
  if (!VectorIndex_GetBlobSize(hnswParams->dim, hnswParams->type, &fs->vectorOpts.expBlobSize,
                               status)) {
    return 0;
  }

  return parseVectorField_validate_hnsw(&fs->vectorOpts.vecSimParams, status);
}

static int parseVectorField_flat(FieldSpec *fs, VecSimParams *params, ArgsCursor *ac, QueryError *status) {
  int rc;

  // BF mandatory params.
  bool mandtype = false;
  bool mandsize = false;
  bool mandmetric = false;

  // Get number of parameters
  size_t expNumParam, numParam = 0;
  if ((rc = AC_GetSize(ac, &expNumParam, 0)) != AC_OK) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad arguments", " for vector similarity number of parameters: %s", AC_Strerror(rc));
    return 0;
  } else if (expNumParam % 2) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad number of arguments for vector similarity index", ": got %d but expected even number as algorithm parameters (should be submitted as named arguments)", expNumParam);
    return 0;
  } else {
    expNumParam /= 2;
  }

  while (expNumParam > numParam && !AC_IsAtEnd(ac)) {
    if (AC_AdvanceIfMatch(ac, VECSIM_TYPE)) {
      if ((rc = parseVectorField_GetType(ac, &params->algoParams.bfParams.type)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_BF, VECSIM_TYPE), rc);
        return 0;
      }
      mandtype = true;
    } else if (AC_AdvanceIfMatch(ac, VECSIM_DIM)) {
      if ((rc = AC_GetSize(ac, &params->algoParams.bfParams.dim, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_BF, VECSIM_DIM), rc);
        return 0;
      }
      mandsize = true;
    } else if (AC_AdvanceIfMatch(ac, VECSIM_DISTANCE_METRIC)) {
      if ((rc = parseVectorField_GetMetric(ac, &params->algoParams.bfParams.metric)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_BF, VECSIM_DISTANCE_METRIC), rc);
        return 0;
      }
      mandmetric = true;
    } else if (AC_AdvanceIfMatch(ac, VECSIM_INITIAL_CAP)) {
      if ((rc = AC_GetSize(ac, &params->algoParams.bfParams.initialCapacity, 0)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_BF, VECSIM_INITIAL_CAP), rc);
        return 0;
      }
    } else if (AC_AdvanceIfMatch(ac, VECSIM_BLOCKSIZE)) {
      if ((rc = AC_GetSize(ac, &params->algoParams.bfParams.blockSize, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_BF, VECSIM_BLOCKSIZE), rc);
        return 0;
      }
    } else {
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad arguments for algorithm", " %s: %s", VECSIM_ALGORITHM_BF, AC_GetStringNC(ac, NULL));
      return 0;
    }
    numParam++;
  }
  if (expNumParam > numParam) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Expected %d parameters but got %d", expNumParam * 2, numParam * 2);
    return 0;
  }
  if (!mandtype) {
    VECSIM_ERR_MANDATORY(status, VECSIM_ALGORITHM_BF, VECSIM_TYPE);
    return 0;
  }
  if (!mandsize) {
    VECSIM_ERR_MANDATORY(status, VECSIM_ALGORITHM_BF, VECSIM_DIM);
    return 0;
  }
  if (!mandmetric) {
    VECSIM_ERR_MANDATORY(status, VECSIM_ALGORITHM_BF, VECSIM_DISTANCE_METRIC);
    return 0;
  }
  // Calculating expected blob size of a vector in bytes.
  if (!VectorIndex_GetBlobSize(params->algoParams.bfParams.dim, params->algoParams.bfParams.type,
                               &fs->vectorOpts.expBlobSize, status)) {
    return 0;
  }

  return parseVectorField_validate_flat(&fs->vectorOpts.vecSimParams, status);
}

static int parseVectorField_svs(FieldSpec *fs, TieredIndexParams *tieredParams, ArgsCursor *ac, QueryError *status) {
  int rc;

  // SVS-VAMANA mandatory params.
  bool mandtype = false;
  bool mandsize = false;
  bool mandmetric = false;

  VecSimParams *params = tieredParams->primaryIndexParams;

  // Get number of parameters
  size_t expNumParam, numParam = 0;
  if ((rc = AC_GetSize(ac, &expNumParam, 0)) != AC_OK) {
    QERR_MKBADARGS_AC(status, "vector similarity number of parameters", rc);
    return 0;
  } else if (expNumParam % 2) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad number of arguments for vector similarity index:", " got %d but expected even number as algorithm parameters (should be submitted as named arguments)", expNumParam);
    return 0;
  } else {
    expNumParam /= 2;
  }

  while (expNumParam > numParam && !AC_IsAtEnd(ac)) {
    if (AC_AdvanceIfMatch(ac, VECSIM_TYPE)) {
      if ((rc = parseVectorField_GetType(ac, &params->algoParams.svsParams.type)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_SVS, VECSIM_TYPE), rc);
        return 0;
      } else if (params->algoParams.svsParams.type != VecSimType_FLOAT16 &&
                 params->algoParams.svsParams.type != VecSimType_FLOAT32){
            QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Not supported data type is given. ", "Expected: FLOAT16, FLOAT32");
            return 0;
      }
      mandtype = true;
    } else if (AC_AdvanceIfMatch(ac, VECSIM_DIM)) {
      if ((rc = AC_GetSize(ac, &params->algoParams.svsParams.dim, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_SVS, VECSIM_DIM), rc);
        return 0;
      }
      mandsize = true;
    } else if (AC_AdvanceIfMatch(ac, VECSIM_DISTANCE_METRIC)) {
      if ((rc = parseVectorField_GetMetric(ac, &params->algoParams.svsParams.metric)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_SVS, VECSIM_DISTANCE_METRIC), rc);
        return 0;
      }
      mandmetric = true;
    } else if (AC_AdvanceIfMatch(ac, VECSIM_GRAPH_DEGREE)) {
      if ((rc = AC_GetSize(ac, &params->algoParams.svsParams.graph_max_degree, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_SVS, VECSIM_GRAPH_DEGREE), rc);
        return 0;
      }
    } else if (AC_AdvanceIfMatch(ac, VECSIM_WINDOW_SIZE)) {
      if ((rc = AC_GetSize(ac, &params->algoParams.svsParams.construction_window_size, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_SVS, VECSIM_WINDOW_SIZE), rc);
        return 0;
      }
    } else if (AC_AdvanceIfMatch(ac, VECSIM_COMPRESSION)) {
      if ((rc = parseVectorField_GetQuantBits(ac, &params->algoParams.svsParams.quantBits)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_SVS, VECSIM_COMPRESSION), rc);
        return 0;
      }
    } else if (AC_AdvanceIfMatch(ac, VECSIM_WSSEARCH)) {
      if ((rc = AC_GetSize(ac, &params->algoParams.svsParams.search_window_size, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_SVS, VECSIM_WSSEARCH), rc);
        return 0;
      }
    } else if (AC_AdvanceIfMatch(ac, VECSIM_EPSILON)) {
      if ((rc = AC_GetDouble(ac, &params->algoParams.svsParams.epsilon, AC_F_GE0)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_SVS, VECSIM_EPSILON), rc);
        return 0;
      }
    } else if (AC_AdvanceIfMatch(ac, VECSIM_REDUCED_DIM)) {
      if ((rc = AC_GetSize(ac, &params->algoParams.svsParams.leanvec_dim, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_SVS, VECSIM_REDUCED_DIM), rc);
        return 0;
      }
    } else if (AC_AdvanceIfMatch(ac, VECSIM_TRAINING_THRESHOLD)) {
      if ((rc = AC_GetSize(ac, &tieredParams->specificParams.tieredSVSParams.trainingTriggerThreshold, AC_F_GE1)) != AC_OK) {
        QERR_MKBADARGS_AC(status, VECSIM_ALGO_PARAM_MSG(VECSIM_ALGORITHM_SVS, VECSIM_TRAINING_THRESHOLD), rc);
        return 0;
      } else if (tieredParams->specificParams.tieredSVSParams.trainingTriggerThreshold < DEFAULT_BLOCK_SIZE) {
           QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid TRAINING_THRESHOLD: cannot be lower than DEFAULT_BLOCK_SIZE ", "(%d)", DEFAULT_BLOCK_SIZE);
          return 0;
      }
    } else {
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad arguments for algorithm", " %s: %s", VECSIM_ALGORITHM_SVS, AC_GetStringNC(ac, NULL));
      return 0;
    }
    numParam++;
  }
  if (expNumParam > numParam) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Expected %d parameters but got %d", expNumParam * 2, numParam * 2);
    return 0;
  }
  if (!mandtype) {
    VECSIM_ERR_MANDATORY(status, VECSIM_ALGORITHM_SVS, VECSIM_TYPE);
    return 0;
  }
  if (!mandsize) {
    VECSIM_ERR_MANDATORY(status, VECSIM_ALGORITHM_SVS, VECSIM_DIM);
    return 0;
  }
  if (!mandmetric) {
    VECSIM_ERR_MANDATORY(status, VECSIM_ALGORITHM_SVS, VECSIM_DISTANCE_METRIC);
    return 0;
  }
  if (params->algoParams.svsParams.quantBits == 0 && tieredParams->specificParams.tieredSVSParams.trainingTriggerThreshold > 0) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "TRAINING_THRESHOLD is irrelevant when compression was not requested");
    return 0;
  }
  if (!VecSim_IsLeanVecCompressionType(params->algoParams.svsParams.quantBits) && params->algoParams.svsParams.leanvec_dim > 0) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "REDUCE is irrelevant when compression is not of type LeanVec");
    return 0;
  }
  // Resolved before validation so the memory estimate sees the real reduced dimension. The floor
  // of 1 keeps DIM 1 from defaulting to a zero-dimensional reduction.
  if (VecSim_IsLeanVecCompressionType(params->algoParams.svsParams.quantBits) &&
      params->algoParams.svsParams.leanvec_dim == 0) {
    params->algoParams.svsParams.leanvec_dim = MAX(1, params->algoParams.svsParams.dim / 2);
  }
  // LeanVec training sizes its projection and buffers by the reduced dimension, and SVS throws
  // (terminating the server) on a reduction it cannot perform. RDB load clamps instead of
  // rejecting, see VecSim_RdbLoad_v4_v5.
  if (params->algoParams.svsParams.leanvec_dim > params->algoParams.svsParams.dim) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "REDUCE cannot be greater than DIM");
    return 0;
  }
  // Calculating expected blob size of a vector in bytes.
  if (!VectorIndex_GetBlobSize(params->algoParams.svsParams.dim, params->algoParams.svsParams.type,
                               &fs->vectorOpts.expBlobSize, status)) {
    return 0;
  }

  return parseVectorField_validate_svs(params, status);
}

// Parse the TEXT-specific options, stopping at the first argument that is not one
static int parseTextFieldOptions(FieldSpec *fs, ArgsCursor *ac, QueryError *status) {
  int rc;
  while (!AC_IsAtEnd(ac)) {
    if (AC_AdvanceIfMatch(ac, SPEC_NOSTEM_STR)) {
      fs->options |= FieldSpec_NoStemming;
      continue;

    } else if (AC_AdvanceIfMatch(ac, SPEC_WEIGHT_STR)) {
      if (AC_IsAtEnd(ac)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, SPEC_WEIGHT_STR " requires an argument");
        return 0;
      }
      double d;
      if ((rc = AC_GetDouble(ac, &d, 0)) != AC_OK) {
        QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad arguments", " for weight: %s", AC_Strerror(rc));
        return 0;
      }
      fs->ftWeight = d;
      continue;

    } else if (AC_AdvanceIfMatch(ac, SPEC_PHONETIC_STR)) {
      if (AC_IsAtEnd(ac)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, SPEC_PHONETIC_STR " requires an argument");
        return 0;
      }

      const char *matcher = AC_GetStringNC(ac, NULL);
      // try and parse the matcher
      // currently we just make sure algorithm is double metaphone (dm)
      // and language is one of the following : English (en), French (fr), Portuguese (pt) and
      // Spanish (es)
      // in the future we will support more algorithms and more languages
      if (!checkPhoneticAlgorithmAndLang(matcher)) {
        QueryError_SetError(
            status, QUERY_ERROR_CODE_INVAL,
            "Matcher Format: <2 chars algorithm>:<2 chars language>. Support algorithms: "
            "double metaphone (dm). Supported languages: English (en), French (fr), "
            "Portuguese (pt) and Spanish (es)");
        return 0;
      }
      fs->options |= FieldSpec_Phonetics;
      continue;
    } else if (AC_AdvanceIfMatch(ac, SPEC_WITHSUFFIXTRIE_STR)) {
      if (!SearchDisk_MarkUnsupportedArgumentIfDiskEnabled(SPEC_WITHSUFFIXTRIE_STR, status)) {
        return 0;
      }
      fs->options |= FieldSpec_WithSuffixTrie;
    } else if (AC_AdvanceIfMatch(ac, SPEC_INDEXEMPTY_STR)) {
      fs->options |= FieldSpec_IndexEmpty;
    } else if (AC_AdvanceIfMatch(ac, SPEC_INDEXMISSING_STR)) {
      fs->options |= FieldSpec_IndexMissing;
    } else {
      break;
    }
  }
  return 1;
}

// Parse the TAG-specific options, stopping at the first argument that is not one
static int parseTagFieldOptions(FieldSpec *fs, ArgsCursor *ac, QueryError *status) {
    int rc = 1;
    while (!AC_IsAtEnd(ac)) {
      if (AC_AdvanceIfMatch(ac, SPEC_TAG_SEPARATOR_STR)) {
        if (AC_IsAtEnd(ac)) {
          QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, SPEC_TAG_SEPARATOR_STR " requires an argument");
          rc = 0;
          break;
        }
        const char *sep = AC_GetStringNC(ac, NULL);
        if (strlen(sep) != 1) {
          QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                "Tag separator must be a single character. Got `%s`", sep);
          rc = 0;
          break;
        }
        fs->tagOpts.tagSep = *sep;
      } else if (AC_AdvanceIfMatch(ac, SPEC_TAG_CASE_SENSITIVE_STR)) {
        fs->tagOpts.tagFlags |= TagField_CaseSensitive;
      } else if (AC_AdvanceIfMatch(ac, SPEC_WITHSUFFIXTRIE_STR)) {
        if (!SearchDisk_MarkUnsupportedArgumentIfDiskEnabled(SPEC_WITHSUFFIXTRIE_STR, status)) {
          return 0;
        }
        fs->options |= FieldSpec_WithSuffixTrie;
      } else if (AC_AdvanceIfMatch(ac, SPEC_INDEXEMPTY_STR)) {
        fs->options |= FieldSpec_IndexEmpty;
      } else if (AC_AdvanceIfMatch(ac, SPEC_INDEXMISSING_STR)) {
        fs->options |= FieldSpec_IndexMissing;
      } else {
        break;
      }
    }

  return rc;
}

// Parse the options specific to the field's type, stopping at the first argument that is not one
static int parseFieldTypeOptions(FieldSpec *fs, ArgsCursor *ac, QueryError *status) {
  if (FIELD_IS(fs, INDEXFLD_T_FULLTEXT)) {
    return parseTextFieldOptions(fs, ac, status);
  }
  if (FIELD_IS(fs, INDEXFLD_T_TAG)) {
    return parseTagFieldOptions(fs, ac, status);
  }
  // NUMERIC, GEO and GEOSHAPE take INDEXMISSING once; a repeat is not an option of the field
  if (!FieldSpec_IndexesMissing(fs) && AC_AdvanceIfMatch(ac, SPEC_INDEXMISSING_STR)) {
    fs->options |= FieldSpec_IndexMissing;
  }
  return 1;
}

// Whether the current argument would start a valid field definition (`name [AS alias] type`),
// judged by the argument after it.
static bool startsFieldDefinition(const ArgsCursor *ac) {
  if (AC_NumRemaining(ac) < 2) {
    return false;
  }
  const char *next = AC_StringArg(ac, ac->offset + 1, NULL);
  static const char *const starts[] = {SPEC_AS_STR,      SPEC_TEXT_STR, SPEC_TAG_STR,
                                       SPEC_NUMERIC_STR, SPEC_GEO_STR,  SPEC_GEOMETRY_STR,
                                       SPEC_VECTOR_STR};
  for (size_t i = 0; i < sizeof(starts) / sizeof(*starts); i++) {
    if (!strcasecmp(next, starts[i])) {
      return true;
    }
  }
  // Types behind ENABLE_UNSTABLE_FEATURES start a field only while it is on: with it off, an
  // argument spelled like one (a field named `nested`) keeps the meaning it had before.
  if (RSGlobalConfig.enableUnstableFeatures) {
    static const char *const unstable[] = {SPEC_SPARSE_VECTOR_STR, SPEC_COMPOSITE_STR,
                                           SPEC_COMPOUND_STR, SPEC_NESTED_STR};
    for (size_t i = 0; i < sizeof(unstable) / sizeof(*unstable); i++) {
      if (!strcasecmp(next, unstable[i])) {
        return true;
      }
    }
  }
  return false;
}

// Field creation already parsed the path; validation only checks its result.
static bool validateJsonFieldPath(const IndexSpec *sp, const FieldSpec *fs, QueryError *status) {
  if (fs->compiledPath) {
    return true;
  }
  JSONParse_error(status, fs->fieldPath, fs->fieldName, sp->specName);
  return false;
}

static int parseVectorField(IndexSpec *sp, StrongRef sp_ref, FieldSpec *fs, ArgsCursor *ac,
                            QueryError *status) {
  // this is a vector field
  // init default type, size, distance metric and algorithm

  fs->types |= INDEXFLD_T_VECTOR;
  sp->flags |= Index_HasVecSim;

  memset(&fs->vectorOpts.vecSimParams, 0, sizeof(VecSimParams));
  memset(&fs->vectorOpts.diskCtx, 0, sizeof(VecSimDiskContext));

  // If the index is on JSON and the given path is dynamic, create a multi-value index.
  bool multi = false;
  if (isSpecJson(sp)) {
    if (!validateJsonFieldPath(sp, fs, status)) {
      return 0;
    }
    multi = !japi->pathIsSingle(fs->compiledPath);
  }

  // parse algorithm
  const char *algStr;
  size_t len;
  int rc;
  int result;
  if ((rc = AC_GetString(ac, &algStr, &len, 0)) != AC_OK) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad arguments", " for vector similarity algorithm: %s", AC_Strerror(rc));
    return 0;
  }
  VecSimLogCtx *logCtx = rm_new(VecSimLogCtx);
  logCtx->index_field_name = HiddenString_GetUnsafe(fs->fieldName, NULL);
  fs->vectorOpts.vecSimParams.logCtx = logCtx;

  if (STR_EQCASE(algStr, len, VECSIM_ALGORITHM_BF)) {
    // Disk mode does not support FLAT algorithm
    if (isSpecOnDiskForValidation(sp)) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
        "Disk index does not support FLAT algorithm");
      rm_free(logCtx);
      fs->vectorOpts.vecSimParams.logCtx = NULL;  // Prevent double-free in cleanup
      return 0;
    }
    fs->vectorOpts.vecSimParams.algo = VecSimAlgo_BF;
    fs->vectorOpts.vecSimParams.algoParams.bfParams.initialCapacity = SIZE_MAX;
    fs->vectorOpts.vecSimParams.algoParams.bfParams.blockSize = 0;
    fs->vectorOpts.vecSimParams.algoParams.bfParams.multi = multi;
    result = parseVectorField_flat(fs, &fs->vectorOpts.vecSimParams, ac, status);
  } else if (STR_EQCASE(algStr, len, VECSIM_ALGORITHM_HNSW)) {
    fs->vectorOpts.vecSimParams.algo = VecSimAlgo_TIERED;
    TieredIndexParams *tieredParams = &fs->vectorOpts.vecSimParams.algoParams.tieredParams;
    VecSim_TieredParams_Init(tieredParams, sp_ref);
    tieredParams->specificParams.tieredHnswParams.swapJobThreshold =
        0;  // Will be set to default value.

    VecSimParams *params = tieredParams->primaryIndexParams;
    params->algo = VecSimAlgo_HNSWLIB;
    params->algoParams.hnswParams.initialCapacity = SIZE_MAX;
    params->algoParams.hnswParams.blockSize = 0;
    params->algoParams.hnswParams.M = HNSW_DEFAULT_M;
    params->algoParams.hnswParams.efConstruction = HNSW_DEFAULT_EF_C;
    params->algoParams.hnswParams.efRuntime = HNSW_DEFAULT_EF_RT;
    params->algoParams.hnswParams.multi = multi;
    params->algoParams.hnswParams.quantType = VecSimQuant_NONE;
    params->algoParams.hnswParams.quantParams = NULL;
    // Point to the same logCtx as the external wrapping VecSimParams object, which is the owner.
    params->logCtx = logCtx;
    bool rerank = false;
    result = parseVectorField_hnsw(sp, fs, ac, status, &rerank);
    // The rest of diskCtx is filled in when the field's storage is opened.
    fs->vectorOpts.diskCtx.rerank = rerank;
  } else if (STR_EQCASE(algStr, len, VECSIM_ALGORITHM_SVS)) {
    // Disk mode does not support SVS algorithm
    if (isSpecOnDiskForValidation(sp)) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
        "Disk index does not support SVS algorithm");
      rm_free(logCtx);
      fs->vectorOpts.vecSimParams.logCtx = NULL;  // Prevent double-free in cleanup
      return 0;
    }
    fs->vectorOpts.vecSimParams.algo = VecSimAlgo_TIERED;
    VecSim_TieredParams_Init(&fs->vectorOpts.vecSimParams.algoParams.tieredParams, sp_ref);

    // primary index params allocated in VecSim_TieredParams_Init()
    TieredIndexParams *params = &fs->vectorOpts.vecSimParams.algoParams.tieredParams;
    // TODO: FT.INFO currently displays index attributes from this struct instead of
    // querying VecSim runtime info. Once vecsim provides runtime info for FT.INFO,
    // remove this duplication and pass 0 to let VecSim apply its own defaults.
    params->specificParams.tieredSVSParams.trainingTriggerThreshold = 0;  // will be set to default value if not specified by user.
    params->primaryIndexParams->algo = VecSimAlgo_SVS;
    params->primaryIndexParams->algoParams.svsParams.quantBits = VecSimSvsQuant_NONE;
    params->primaryIndexParams->algoParams.svsParams.graph_max_degree = SVS_VAMANA_DEFAULT_GRAPH_MAX_DEGREE;
    params->primaryIndexParams->algoParams.svsParams.construction_window_size = SVS_VAMANA_DEFAULT_CONSTRUCTION_WINDOW_SIZE;
    params->primaryIndexParams->algoParams.svsParams.multi = multi;
    // num_threads is deprecated — SVS indexes now share a global thread pool managed
    // via VecSim_UpdateThreadPoolSize(). Leave it at 0 (default) to avoid the deprecation warning.
    params->primaryIndexParams->algoParams.svsParams.leanvec_dim = SVS_VAMANA_DEFAULT_LEANVEC_DIM;
    params->primaryIndexParams->logCtx = logCtx;
    result = parseVectorField_svs(fs, params, ac, status);
    if (!(params->primaryIndexParams->algoParams.svsParams.quantBits == VecSimSvsQuant_NONE)
      && (params->specificParams.tieredSVSParams.trainingTriggerThreshold == 0)) {
        params->specificParams.tieredSVSParams.trainingTriggerThreshold = SVS_VAMANA_DEFAULT_TRAINING_THRESHOLD;
    }

  } else {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad arguments", " for vector similarity algorithm: %s", AC_Strerror(AC_ERR_ENOENT));
    return 0;
  }

  if(result != 0) {
    if (AC_AdvanceIfMatch(ac, SPEC_INDEXMISSING_STR)) {
      fs->options |= FieldSpec_IndexMissing;
    }
    return result;
  } else {
    return 0;
  }
}

// The largest DIM: dimension IDs are u32, so 2^32 of them.
#define SPARSE_VECTOR_MAX_DIM (1ULL << 32)

/* Parse `SPARSEVECTOR <nargs> DIM <n> DISTANCE_METRIC <IP|COSINE> [TYPE FLOAT32]`.
 * Returns 1 on success, 0 on error. */
static int parseSparseVectorField(IndexSpec *sp, FieldSpec *fs, ArgsCursor *ac,
                                  QueryError *status) {
  fs->types |= INDEXFLD_T_SPARSE_VECTOR;
  sp->flags |= Index_HasSparseVec;
  fs->sparseVecOpts.dim = 0;
  fs->sparseVecOpts.metric = SparseMetric_InnerProduct;
  fs->sparseVecOpts.sparseVecIndex = NULL;

  if (isSpecJson(sp) && !validateJsonFieldPath(sp, fs, status)) {
    return 0;
  }

  ArgsCursor attrs = {0};
  int rc = AC_GetVarArgs(ac, &attrs);
  if (rc != AC_OK) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad arguments",
                                  " for sparse vector attributes: %s", AC_Strerror(rc));
    return 0;
  }
  if (attrs.argc % 2) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                        "Bad number of arguments for sparse vector attributes: expected "
                        "attribute-value pairs");
    return 0;
  }

  bool hasDim = false, hasMetric = false;
  while (!AC_IsAtEnd(&attrs)) {
    if (AC_AdvanceIfMatch(&attrs, VECSIM_DIM)) {
      unsigned long long dim;
      if (AC_GetUnsignedLongLong(&attrs, &dim, 0) != AC_OK || dim == 0 ||
          dim > SPARSE_VECTOR_MAX_DIM) {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                            "Bad arguments for sparse vector DIM: expected an integer between 1 "
                            "and 4294967296");
        return 0;
      }
      fs->sparseVecOpts.dim = dim;
      hasDim = true;
    } else if (AC_AdvanceIfMatch(&attrs, VECSIM_DISTANCE_METRIC)) {
      if (AC_AdvanceIfMatch(&attrs, VECSIM_METRIC_IP)) {
        fs->sparseVecOpts.metric = SparseMetric_InnerProduct;
      } else if (AC_AdvanceIfMatch(&attrs, VECSIM_METRIC_COSINE)) {
        fs->sparseVecOpts.metric = SparseMetric_Cosine;
      } else {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                            "Bad arguments for sparse vector DISTANCE_METRIC: expected IP or "
                            "COSINE");
        return 0;
      }
      hasMetric = true;
    } else if (AC_AdvanceIfMatch(&attrs, VECSIM_TYPE)) {
      if (!AC_AdvanceIfMatch(&attrs, VECSIM_TYPE_FLOAT32)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                            "Bad arguments for sparse vector TYPE: expected FLOAT32");
        return 0;
      }
    } else {
      const char *attr = AC_StringArg(&attrs, attrs.offset, NULL);
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                    "Bad arguments for sparse vector", ": unknown attribute `%s`",
                                    attr);
      return 0;
    }
  }

  if (!hasDim) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                        "Missing mandatory parameter: cannot create SPARSEVECTOR index without "
                        "specifying DIM");
    return 0;
  }
  if (!hasMetric) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                        "Missing mandatory parameter: cannot create SPARSEVECTOR index without "
                        "specifying DISTANCE_METRIC");
    return 0;
  }
  return 1;
}

static int parseGeometryField(IndexSpec *sp, FieldSpec *fs, ArgsCursor *ac, QueryError *status) {
  fs->types |= INDEXFLD_T_GEOMETRY;
  sp->flags |= Index_HasGeometry;

    if (AC_AdvanceIfMatch(ac, SPEC_GEOMETRY_FLAT_STR)) {
      fs->geometryOpts.geometryCoords = GEOMETRY_COORDS_Cartesian;
    } else if (AC_AdvanceIfMatch(ac, SPEC_GEOMETRY_SPHERE_STR)) {
      fs->geometryOpts.geometryCoords = GEOMETRY_COORDS_Geographic;
    } else {
      fs->geometryOpts.geometryCoords = GEOMETRY_COORDS_Geographic;
    }

  return 1;
}

/* Check a COMPOSITE definition, from FT.CREATE or from an RDB: the rules every later step relies
 * on. Returns false with a NUL-terminated reason in `err`. */
static bool CompositeDef_Validate(const CompositeDef *def, char *err, size_t errLen) {
#define REJECT(...)                     \
  do {                                  \
    snprintf(err, errLen, __VA_ARGS__); \
    return false;                       \
  } while (0)
  if (def->numAttributes < 2 || def->numAttributes > COMPOSITE_MAX_ATTRIBUTES) {
    REJECT("expected between 1 and %d TAG attributes, then one NUMERIC attribute",
           COMPOSITE_MAX_TAGS);
  }
  unsigned numKeys = 0;
  for (uint8_t i = 0; i < def->numAttributes; i++) {
    const CompositeAttribute *attr = &def->attributes[i];
    if (!attr->name || !*attr->name) {
      REJECT("each attribute needs a name");
    }
    for (uint8_t j = 0; j < i; j++) {
      if (!strcmp(def->attributes[j].name, attr->name)) {
        REJECT("duplicate attribute `%s`", attr->name);
      }
    }
    if (attr->type != INDEXFLD_T_TAG && attr->type != INDEXFLD_T_NUMERIC) {
      REJECT("attribute `%s` must be TAG or NUMERIC", attr->name);
    }
    if (attr->isKey) {
      numKeys++;
      if (attr->path) REJECT("the KEY attribute `%s` has no path", attr->name);
      if (attr->type != INDEXFLD_T_TAG) REJECT("the KEY attribute `%s` must be TAG", attr->name);
    } else if (!attr->path || attr->path[0] != '$') {
      REJECT("attribute `%s` needs a path relative to the record, starting with `$`, or KEY",
             attr->name);
    }
    if (attr->type != INDEXFLD_T_TAG && attr->caseSensitive) {
      REJECT("CASESENSITIVE applies to TAG attributes, not `%s`", attr->name);
    }
    // The shape: TAG attributes, then one NUMERIC one, last.
    bool last = i + 1 == def->numAttributes;
    if (last && attr->type != INDEXFLD_T_NUMERIC) {
      REJECT("the last attribute must be NUMERIC, but `%s` is not", attr->name);
    }
    if (!last && attr->type != INDEXFLD_T_TAG) {
      REJECT("only the last attribute can be NUMERIC, but `%s` is not last", attr->name);
    }
    if (attr->isKey && i != 0) {
      REJECT("the KEY attribute `%s` must be the first attribute", attr->name);
    }
  }
  if (numKeys > 1) {
    REJECT("at most one attribute can be KEY");
  }
  if (def->keyed != (numKeys == 1)) {
    REJECT("inconsistent KEY attribute");
  }
  return true;
#undef REJECT
}

#define COMPOSITE_ERR(...)                                                                \
  do {                                                                                    \
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,                    \
                                  "Bad COMPOSITE definition", ": " __VA_ARGS__);          \
    return 0;                                                                             \
  } while (0)

/* Read one name or path argument: non-empty and free of NUL bytes, which C strings would cut. */
static int getCompositeString(ArgsCursor *ac, const char **out) {
  size_t len;
  return AC_GetString(ac, out, &len, 0) == AC_OK && len > 0 && strlen(*out) == len;
}

/* Options of the top-level types that an attribute does not take; named so the error says why. */
static bool isUnsupportedCompositeOption(const char *arg) {
  static const char *const options[] = {SPEC_SORTABLE_STR,      SPEC_NOINDEX_STR,
                                        SPEC_INDEXMISSING_STR,  SPEC_INDEXEMPTY_STR,
                                        SPEC_TAG_SEPARATOR_STR,     SPEC_WITHSUFFIXTRIE_STR,
                                        SPEC_UNF_STR};
  for (size_t i = 0; i < sizeof(options) / sizeof(*options); i++) {
    if (!strcasecmp(arg, options[i])) return true;
  }
  return false;
}

/* Parse one attribute: `<path>|KEY AS <name> TAG|NUMERIC [CASESENSITIVE]`. */
static int parseCompositeAttribute(ArgsCursor *ac, CompositeAttribute *attr, QueryError *status) {
  const char *path, *name;
  if (!getCompositeString(ac, &path) || !AC_AdvanceIfMatch(ac, SPEC_AS_STR) ||
      !getCompositeString(ac, &name)) {
    COMPOSITE_ERR("expected `<path> AS <name> TAG|NUMERIC` for each attribute, both non-empty");
  }
  attr->name = rm_strdup(name);
  if (!strcasecmp(path, SPEC_COMPOSITE_KEY_STR)) {
    attr->isKey = true;
  } else {
    attr->path = rm_strdup(path);
  }
  if (AC_AdvanceIfMatch(ac, SPEC_TAG_STR)) {
    attr->type = INDEXFLD_T_TAG;
  } else if (AC_AdvanceIfMatch(ac, SPEC_NUMERIC_STR)) {
    attr->type = INDEXFLD_T_NUMERIC;
  } else {
    COMPOSITE_ERR("attribute `%s` must be TAG or NUMERIC", name);
  }
  while (!AC_IsAtEnd(ac)) {
    // Read on any type, so that CompositeDef_Validate can say it applies to TAG only.
    if (AC_AdvanceIfMatch(ac, SPEC_TAG_CASE_SENSITIVE_STR)) {
      if (attr->caseSensitive) COMPOSITE_ERR("CASESENSITIVE given twice for `%s`", name);
      attr->caseSensitive = true;
    } else if (isUnsupportedCompositeOption(AC_StringArg(ac, ac->offset, NULL))) {
      COMPOSITE_ERR("option `%s` is not supported on attribute `%s`; an attribute takes only "
                    "CASESENSITIVE, on TAG",
                    AC_StringArg(ac, ac->offset, NULL), name);
    } else {
      break;
    }
  }
  return 1;
}

/* Parse `COMPOSITE <n> <attribute>...`, check it, and build the field's index. */
static int parseCompositeField(IndexSpec *sp, FieldSpec *fs, ArgsCursor *ac, QueryError *status) {
  // First, so a failed parse frees what was parsed through FieldSpec_Cleanup.
  FieldSpec_InitComposite(fs);
  CompositeDef *def = fs->compositeOpts.def;
  if (!isSpecJson(sp)) {
    COMPOSITE_ERR("COMPOSITE fields are supported only on JSON indexes");
  }
  if (!validateJsonFieldPath(sp, fs, status)) {
    return 0;
  }
  size_t numAttributes;
  if (AC_GetSize(ac, &numAttributes, AC_F_GE1) != AC_OK || numAttributes < 2 ||
      numAttributes > COMPOSITE_MAX_ATTRIBUTES) {
    COMPOSITE_ERR("expected the number of attributes, between 2 and %d: 1 to %d TAG, then 1 "
                  "NUMERIC",
                  COMPOSITE_MAX_ATTRIBUTES, COMPOSITE_MAX_TAGS);
  }
  for (size_t i = 0; i < numAttributes; i++) {
    def->numAttributes = i + 1;
    if (!parseCompositeAttribute(ac, &def->attributes[i], status)) {
      return 0;
    }
    def->keyed |= def->attributes[i].isKey;
  }
  if (!AC_IsAtEnd(ac) && isUnsupportedCompositeOption(AC_StringArg(ac, ac->offset, NULL))) {
    COMPOSITE_ERR("option `%s` is not supported on a COMPOSITE field",
                  AC_StringArg(ac, ac->offset, NULL));
  }

  char err[256];
  if (!CompositeDef_Validate(def, err, sizeof(err))) {
    COMPOSITE_ERR("%s", err);
  }
  if (!FieldSpec_CompileCompositePaths(fs)) {
    COMPOSITE_ERR("an attribute path is not a valid JSONPath");
  }
  if (!FieldSpec_BuildCompositeIndex(fs, err, sizeof(err))) {
    COMPOSITE_ERR("%s", err);
  }
  return 1;
}
#undef COMPOSITE_ERR

/* Parse a field definition from argv, at *offset. We advance offset as we progress.
 *  Returns 1 on successful parse, 0 otherwise */
/* Check a NESTED definition, from FT.CREATE or from an RDB: the rules every later step relies on.
 * Returns false with a NUL-terminated reason in `err`. */
static bool NestedDef_Validate(const NestedDef *def, char *err, size_t errLen) {
#define REJECT(...)                     \
  do {                                  \
    snprintf(err, errLen, __VA_ARGS__); \
    return false;                       \
  } while (0)
  if (def->numSubFields == 0 || def->numSubFields > NESTED_MAX_SUBFIELDS) {
    REJECT("expected between 1 and %d sub-fields", NESTED_MAX_SUBFIELDS);
  }
  uint8_t numKeys = 0;
  for (uint8_t i = 0; i < def->numSubFields; i++) {
    const NestedSubField *sub = &def->subFields[i];
    bool isKey = sub->path && !strcmp(sub->path, SPEC_NESTED_KEY_STR);
    if (!sub->name || !*sub->name || !sub->path || (sub->path[0] != '$' && !isKey)) {
      REJECT(
          "each sub-field needs a name and a path relative to the element, starting with `$`,"
          " or KEY");
    }
    if (isKey && numKeys++) {
      REJECT("at most one sub-field can be KEY");
    }
    if (isKey && sub->type != INDEXFLD_T_TAG) {
      REJECT("the KEY sub-field `%s` must be TAG", sub->name);
    }
    for (uint8_t j = 0; j < i; j++) {
      if (!strcmp(def->subFields[j].name, sub->name)) REJECT("duplicate sub-field `%s`", sub->name);
    }
    if (sub->type != INDEXFLD_T_TAG && sub->type != INDEXFLD_T_NUMERIC) {
      REJECT("sub-field `%s` must be TAG or NUMERIC", sub->name);
    }
    if (sub->type != INDEXFLD_T_TAG && (sub->caseSensitive || sub->maxCardinality)) {
      REJECT("CASESENSITIVE and MAXCARD apply to TAG sub-fields, not `%s`", sub->name);
    }
    if (sub->type != INDEXFLD_T_NUMERIC && sub->hasRange) {
      REJECT("RANGE applies to NUMERIC sub-fields, not `%s`", sub->name);
    }
    if (sub->hasRange && !(sub->rangeMin <= sub->rangeMax)) {
      REJECT("RANGE of `%s` needs two numbers, the first not greater than the second", sub->name);
    }
  }
  if (def->numLevels != def->numSubFields) {
    REJECT("INDEX must list every sub-field exactly once");
  }
  if (def->numLevels < 2) {
    REJECT("INDEX needs at least one routing sub-field before the last one");
  }
  bool used[NESTED_MAX_SUBFIELDS] = {0};
  for (uint8_t i = 0; i < def->numLevels; i++) {
    if (def->levels[i] >= def->numSubFields || used[def->levels[i]]) {
      REJECT("INDEX must list every sub-field exactly once");
    }
    used[def->levels[i]] = true;
    const NestedSubField *sub = &def->subFields[def->levels[i]];
    bool last = i + 1 == def->numLevels;
    // Until garbage collection frees the values deleted or replaced documents held, a limit would
    // keep counting them and reject later updates.
    if (sub->maxCardinality) {
      REJECT("MAXCARD (on `%s`) is not supported yet", sub->name);
    }
    // Routing levels are TAG: a numeric one could neither split nor filter its children, since
    // nothing below it stores its value. RANGE applies only to NUMERIC, so it is last too.
    if (!last && sub->type == INDEXFLD_T_NUMERIC) {
      REJECT("NUMERIC sub-field `%s` must be last in INDEX", sub->name);
    }
  }
  return true;
#undef REJECT
}

/* Derive the KEY flags of a definition `NestedDef_Validate` accepted. */
static void NestedDef_MarkKey(NestedDef *def) {
  def->keyed = false;
  for (uint8_t i = 0; i < def->numSubFields; i++) {
    def->subFields[i].isKey = !strcmp(def->subFields[i].path, SPEC_NESTED_KEY_STR);
    def->keyed |= def->subFields[i].isKey;
  }
}

#define NESTED_ERR(...)                                                                           \
  do {                                                                                            \
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Bad COMPOUND definition", \
                                  ": " __VA_ARGS__);                                              \
    return 0;                                                                                     \
  } while (0)

/* Read one name or path argument: non-empty and free of NUL bytes, which C strings would cut. */
static int getNestedString(ArgsCursor *ac, const char **out) {
  size_t len;
  return AC_GetString(ac, out, &len, 0) == AC_OK && len > 0 && strlen(*out) == len;
}

/* Parse one sub-field: `<path>|KEY AS <name> TAG|NUMERIC [options]`. Its options end at the first
 * argument that is not one of them, the next sub-field's path or `INDEX`. Each option is given at
 * most once. */
static int parseNestedSubField(ArgsCursor *ac, NestedSubField *sub, QueryError *status) {
  const char *path, *name;
  if (!getNestedString(ac, &path) || !AC_AdvanceIfMatch(ac, SPEC_AS_STR) ||
      !getNestedString(ac, &name)) {
    NESTED_ERR("expected `<path> AS <name>` for each sub-field, both non-empty");
  }
  // Stored as written for a path, canonical for KEY, so the RDB keeps it as path text.
  sub->path = rm_strdup(strcasecmp(path, SPEC_NESTED_KEY_STR) ? path : SPEC_NESTED_KEY_STR);
  sub->name = rm_strdup(name);
  if (AC_AdvanceIfMatch(ac, SPEC_TAG_STR)) {
    sub->type = INDEXFLD_T_TAG;
  } else if (AC_AdvanceIfMatch(ac, SPEC_NUMERIC_STR)) {
    sub->type = INDEXFLD_T_NUMERIC;
  } else {
    NESTED_ERR("sub-field `%s` must be TAG or NUMERIC", name);
  }
  bool seenCase = false, seenMaxCard = false, seenRange = false;
  while (!AC_IsAtEnd(ac)) {
    if (sub->type == INDEXFLD_T_TAG && AC_AdvanceIfMatch(ac, SPEC_TAG_CASE_SENSITIVE_STR)) {
      if (seenCase) NESTED_ERR("CASESENSITIVE given twice for `%s`", name);
      seenCase = sub->caseSensitive = true;
    } else if (sub->type == INDEXFLD_T_TAG && AC_AdvanceIfMatch(ac, SPEC_NESTED_MAXCARD_STR)) {
      if (seenMaxCard) NESTED_ERR("MAXCARD given twice for `%s`", name);
      seenMaxCard = true;
      if (AC_GetSize(ac, &sub->maxCardinality, AC_F_GE1) != AC_OK) {
        NESTED_ERR("MAXCARD of `%s` must be a positive integer", name);
      }
    } else if (sub->type == INDEXFLD_T_NUMERIC && AC_AdvanceIfMatch(ac, SPEC_NESTED_RANGE_STR)) {
      if (seenRange) NESTED_ERR("RANGE given twice for `%s`", name);
      seenRange = sub->hasRange = true;
      if (AC_GetDouble(ac, &sub->rangeMin, 0) != AC_OK ||
          AC_GetDouble(ac, &sub->rangeMax, 0) != AC_OK) {
        NESTED_ERR("RANGE of `%s` needs two numbers", name);
      }
    } else {
      break;
    }
  }
  return 1;
}

/* Parse `COMPOUND <n> <sub-field>... [INDEX <n> <name>...]`, check it, and build the field's index.
 * Without INDEX, the sub-fields route in their listed order. */
static int parseNestedField(IndexSpec *sp, FieldSpec *fs, ArgsCursor *ac, QueryError *status) {
  // First, so a failed parse frees what was parsed through FieldSpec_Cleanup.
  FieldSpec_InitNested(fs);
  NestedDef *def = fs->nestedOpts.def;
  if (!isSpecJson(sp)) {
    NESTED_ERR("COMPOUND fields are supported only on JSON indexes");
  }
  if (!validateJsonFieldPath(sp, fs, status)) {
    return 0;
  }
  size_t numSubFields;
  if (AC_GetSize(ac, &numSubFields, AC_F_GE1) != AC_OK || numSubFields > NESTED_MAX_SUBFIELDS) {
    NESTED_ERR("expected the number of sub-fields, between 1 and %d", NESTED_MAX_SUBFIELDS);
  }
  for (size_t i = 0; i < numSubFields; i++) {
    def->numSubFields = i + 1;
    if (!parseNestedSubField(ac, &def->subFields[i], status)) {
      return 0;
    }
  }

  // `INDEX` followed by a number opens the clause; any other `INDEX` is the next field's path.
  ArgsCursor peek = *ac;
  long long ignored;
  bool hasIndex = AC_AdvanceIfMatch(&peek, SPEC_NESTED_INDEX_STR) &&
                  AC_GetLongLong(&peek, &ignored, 0) == AC_OK;
  if (!hasIndex) {
    // The routing order is the listed order, so a NUMERIC sub-field can only be the last.
    for (uint8_t i = 0; i < def->numSubFields; i++) {
      if (def->subFields[i].type == INDEXFLD_T_NUMERIC && i + 1 != def->numSubFields) {
        NESTED_ERR(
            "without INDEX, sub-fields route in their listed order, so the NUMERIC "
            "sub-field `%s` must be listed last",
            def->subFields[i].name);
      }
      def->levels[i] = i;
    }
    def->numLevels = def->numSubFields;
  }
  size_t numLevels = 0;
  if (hasIndex &&
      (!AC_AdvanceIfMatch(ac, SPEC_NESTED_INDEX_STR) ||
       AC_GetSize(ac, &numLevels, AC_F_GE1) != AC_OK || numLevels > NESTED_MAX_SUBFIELDS)) {
    NESTED_ERR("expected `INDEX <n> <sub-field>...` after the sub-fields");
  }
  for (size_t i = 0; i < numLevels; i++) {
    const char *name;
    if (!getNestedString(ac, &name)) {
      NESTED_ERR("expected %zu sub-field names after INDEX", numLevels);
    }
    size_t found = def->numSubFields;
    for (size_t j = 0; j < def->numSubFields; j++) {
      if (!strcmp(def->subFields[j].name, name)) found = j;
    }
    if (found == def->numSubFields) {
      NESTED_ERR("INDEX names an unknown sub-field `%s`", name);
    }
    def->levels[i] = found;
    def->numLevels = i + 1;
  }

  char err[256];
  if (!NestedDef_Validate(def, err, sizeof(err))) {
    NESTED_ERR("%s", err);
  }
  NestedDef_MarkKey(def);
  if (!FieldSpec_CompileNestedPaths(fs)) {
    NESTED_ERR("a sub-field path is not a valid JSONPath");
  }
  if (!FieldSpec_BuildNestedIndex(fs, err, sizeof(err))) {
    NESTED_ERR("%s", err);
  }
  return 1;
}
#undef NESTED_ERR

static int parseFieldSpec(ArgsCursor *ac, IndexSpec *sp, StrongRef sp_ref, FieldSpec *fs, QueryError *status) {
  if (AC_IsAtEnd(ac)) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Field", " `%s` does not have a type", HiddenString_GetUnsafe(fs->fieldName, NULL));
    return 0;
  }

  if (AC_AdvanceIfMatch(ac, SPEC_TEXT_STR)) {  // text field
    fs->types |= INDEXFLD_T_FULLTEXT;
  } else if (AC_AdvanceIfMatch(ac, SPEC_TAG_STR)) {  // tag field
    fs->types |= INDEXFLD_T_TAG;
  } else if (AC_AdvanceIfMatch(ac, SPEC_GEOMETRY_STR)) {  // geometry field
    if (!SearchDisk_MarkUnsupportedFieldIfDiskEnabled(SPEC_GEOMETRY_STR, fs, status)) goto error;
    if (!parseGeometryField(sp, fs, ac, status)) goto error;
  } else if (AC_AdvanceIfMatch(ac, SPEC_VECTOR_STR)) {  // vector field
    if (!parseVectorField(sp, sp_ref, fs, ac, status)) goto error;
    // Skip SORTABLE and NOINDEX options
    return 1;
  } else if (AC_AdvanceIfMatch(ac, SPEC_SPARSE_VECTOR_STR)) {  // sparse vector field
    // FT.CREATE and FT.ALTER both parse fields here; RDB load does not.
    if (!RSGlobalConfig.enableUnstableFeatures) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, SPARSE_VECTOR_UNSTABLE_ERR);
      goto error;
    }
    if (!SearchDisk_MarkUnsupportedFieldIfDiskEnabled(SPEC_SPARSE_VECTOR_STR, fs, status))
      goto error;
    if (!parseSparseVectorField(sp, fs, ac, status)) goto error;
    // Like dense vectors, sparse vectors take no SORTABLE or NOINDEX options.
    return 1;
  } else if (AC_AdvanceIfMatch(ac, SPEC_COMPOSITE_STR)) {  // composite field
    // FT.CREATE and FT.ALTER both parse fields here; RDB load does not.
    if (!RSGlobalConfig.enableUnstableFeatures) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, COMPOSITE_UNSTABLE_ERR);
      goto error;
    }
    if (!SearchDisk_MarkUnsupportedFieldIfDiskEnabled(SPEC_COMPOSITE_STR, fs, status)) goto error;
    if (!parseCompositeField(sp, fs, ac, status)) goto error;
    // Attributes carry their own options; the field takes no SORTABLE or NOINDEX.
    return 1;
  } else if (AC_AdvanceIfMatch(ac, SPEC_COMPOUND_STR) ||
             AC_AdvanceIfMatch(ac, SPEC_NESTED_STR)) {  // compound field
    // FT.CREATE and FT.ALTER both parse fields here; RDB load does not.
    if (!RSGlobalConfig.enableUnstableFeatures) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, NESTED_UNSTABLE_ERR);
      goto error;
    }
    if (!SearchDisk_MarkUnsupportedFieldIfDiskEnabled(SPEC_COMPOUND_STR, fs, status)) goto error;
    if (!parseNestedField(sp, fs, ac, status)) goto error;
    // Sub-fields carry their own options; the field takes no SORTABLE or NOINDEX.
    return 1;
  } else if (AC_AdvanceIfMatch(ac, SPEC_NUMERIC_STR)) {  // numeric field
    fs->types |= INDEXFLD_T_NUMERIC;
  } else if (AC_AdvanceIfMatch(ac, SPEC_GEO_STR)) {  // geo field
    fs->types |= INDEXFLD_T_GEO;
  } else {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid field type for field", " `%s`", HiddenString_GetUnsafe(fs->fieldName, NULL));
    goto error;
  }

  if (!parseFieldTypeOptions(fs, ac, status)) goto error;
  // Type-specific options may also come between or after SORTABLE and NOINDEX. An argument that
  // can start a field definition (followed by AS or a field type) ends this field instead, so a
  // field may be named after an option keyword.
  while (!AC_IsAtEnd(ac)) {
    if (AC_AdvanceIfMatch(ac, SPEC_SORTABLE_STR)) {
      FieldSpec_SetSortable(fs);
      if (AC_AdvanceIfMatch(ac, SPEC_UNF_STR)) {
        fs->options |= FieldSpec_UNF;
      }
    } else if (AC_AdvanceIfMatch(ac, SPEC_NOINDEX_STR)) {
      fs->options |= FieldSpec_NotIndexable;
    } else if (startsFieldDefinition(ac)) {
      break;
    } else {
      size_t offset = ac->offset;
      if (!parseFieldTypeOptions(fs, ac, status)) goto error;
      if (ac->offset == offset) break;
    }
  }
  // Numeric fields and case-sensitive tags are never normalized, so sorting them is implicitly
  // UNF. Decided after all options are parsed, since CASESENSITIVE may follow SORTABLE.
  if (FieldSpec_IsSortable(fs) &&
      (FIELD_IS(fs, INDEXFLD_T_NUMERIC) || TAG_FIELD_IS(fs, TagField_CaseSensitive))) {
    fs->options |= FieldSpec_UNF;
  }
  if (FIELD_IS(fs, INDEXFLD_T_FULLTEXT | INDEXFLD_T_TAG) && !FieldSpec_IndexesEmpty(fs)) {
    sp->flags |= Index_HasNonEmpty;
  }
  // We don't allow both NOINDEX and INDEXMISSING, since the missing values will
  // not contribute and thus this doesn't make sense.
  if (!FieldSpec_IsIndexable(fs) && FieldSpec_IndexesMissing(fs)) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "'Field cannot be defined with both `NOINDEX` and `INDEXMISSING`", " `%s` '", HiddenString_GetUnsafe(fs->fieldName, NULL));
    goto error;
  }
  return 1;

error:
  if (!QueryError_HasError(status)) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Could not parse schema for field", " `%s`", HiddenString_GetUnsafe(fs->fieldName, NULL));
  }
  return 0;
}

// Assuming the spec is properly locked before calling this function.
int IndexSpec_CreateTextId(IndexSpec *sp, t_fieldIndex index) {
  size_t length = array_len(sp->fieldIdToIndex);
  if (length >= SPEC_MAX_FIELD_ID) {
    return -1;
  }

  array_ensure_append_1(sp->fieldIdToIndex, index);
  return length;
}

static IndexSpecCache *IndexSpec_BuildSpecCache(const IndexSpec *spec);

/**
 * Validate the JSONPath of a disk-backed JSON field: it must parse, and it must
 * be single-value unless `SearchDisk_SupportsMultiValue` accepts the field's type.
 * Call after `parseFieldSpec`, which sets the type, and only for a disk index.
 * Returns `true` when the index is not JSON or the field path is valid.
 * On failure, sets `status` with the validation error and returns `false`.
 */
static bool validateDiskJsonPath(const IndexSpec *sp, const FieldSpec *fs, QueryError *status) {
  RS_ASSERT(fs->types);
  RS_ASSERT(isSpecOnDiskForValidation(sp));
  if (!isSpecJson(sp)) {
    return true;
  }

  if (!validateJsonFieldPath(sp, fs, status)) {
    return false;
  }

  if (SearchDisk_SupportsMultiValue(fs->types)) {
    return true;
  }

  bool isSingle = japi->pathIsSingle(fs->compiledPath);
  if (!isSingle) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
                                     "Disk JSON index supports only single-value JSONPath fields");
    return false;
  }

  return true;
}

static bool validateFieldNameAndPath(const char *fieldName, size_t namelen, const char *fieldPath,
                                     size_t pathlen, QueryError *status) {
  // An empty field name is unsupported.
  if (namelen == 0) {
    QueryError_SetError(status, QUERY_ERROR_CODE_INVAL, "Field name cannot be empty");
    return false;
  }
  if (memchr(fieldName, '\0', namelen) != NULL) {
    QueryError_SetError(status, QUERY_ERROR_CODE_INVAL, "Field name cannot contain null bytes");
    return false;
  }
  if (fieldPath && memchr(fieldPath, '\0', pathlen) != NULL) {
    QueryError_SetError(status, QUERY_ERROR_CODE_INVAL, "Field path cannot contain null bytes");
    return false;
  }

  return true;
}

static void IndexSpec_EnsureSuffixForField(IndexSpec *sp, const FieldSpec *fs) {
  if (FieldSpec_IsIndexableText(fs) && FieldSpec_HasSuffixTrie(fs)) {
    sp->suffixMask |= FIELD_BIT(fs);
    sp->flags |= Index_HasSuffixTrie;
    if (!sp->suffix) {
      sp->suffix = NewTrie(suffixTrie_freeCallback, Trie_Sort_Lex);
    }
  }
}

// Records `fs` in IndexSpec.missing.fields. Call once per field, after its
// options are final and the field is guaranteed to stay in the schema.
static void IndexSpec_TrackIndexMissingField(IndexSpec *sp, const FieldSpec *fs) {
  if (FieldSpec_IndexesMissing(fs)) {
    array_append(sp->missing.fields, fs->index);
  }
}

static int validateDiskFloat64Admission(RedisModuleCtx *ctx, const FieldSpec *fs,
                                        QueryError *status) {
  if (!FIELD_IS(fs, INDEXFLD_T_VECTOR) || RSGlobalConfig.diskFloat64Enabled) {
    return 1;
  }

  const VecSimParams *primary =
      fs->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams;
  if (primary->algoParams.hnswParams.type != VecSimType_FLOAT64) {
    return 1;
  }

  if (ctx) {
    const int flags = RedisModule_GetContextFlags(ctx);
    if ((flags & REDISMODULE_CTX_FLAGS_REPLICATED) ||
        (RedisModule_GetClientId && RedisModule_IsAOFClient(RedisModule_GetClientId(ctx)))) {
      return 1;
    }
  }

  QueryError_SetError(status, QUERY_ERROR_CODE_INVAL,
                      "Disk FLOAT64 is disabled; enable search-disk-float64-enabled "
                      "only after all receivers support it");
  return 0;
}

/**
 * Add fields to an existing (or newly created) index. If the addition fails,
 * restore the schema state that was mutated while parsing this field batch.
 */
static int IndexSpec_AddFieldsInternal(IndexSpec *sp, StrongRef spec_ref, RedisModuleCtx *ctx,
                                       ArgsCursor *ac, QueryError *status, int isNew) {
  if (AC_IsAtEnd(ac)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Fields arguments are missing");
    return 0;
  }

  const size_t prevNumFields = sp->numFields;
  const size_t prevSortLen = sp->numSortableFields;
  const uint32_t prevFieldIdToIndexLen = array_len(sp->fieldIdToIndex);
  const IndexFlags prevFlags = sp->flags;
  Trie *prevSuffix = sp->suffix;
  const t_fieldMask prevSuffixMask = sp->suffixMask;

  while (!AC_IsAtEnd(ac)) {
    if (sp->numFields == SPEC_MAX_FIELDS) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, "Schema is limited to %d fields",
                             SPEC_MAX_FIELDS);
      goto reset;
    }

    // Parse path and name of field
    size_t pathlen, namelen;
    const char *fieldPath = AC_GetStringNC(ac, &pathlen);
    const char *fieldName = fieldPath;
    if (AC_AdvanceIfMatch(ac, SPEC_AS_STR)) {
      if (AC_IsAtEnd(ac)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, SPEC_AS_STR " requires an argument");
        goto reset;
      }
      fieldName = AC_GetStringNC(ac, &namelen);
      sp->flags |= Index_HasFieldAlias;
    } else {
      // if `AS` is not used, set the path as name
      namelen = pathlen;
      fieldPath = NULL;
    }

    if (!validateFieldNameAndPath(fieldName, namelen, fieldPath, pathlen, status)) {
      goto reset;
    }

    if (IndexSpec_GetFieldWithLength(sp, fieldName, namelen)) {
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_INVAL, "Duplicate field in schema", " - %s", fieldName);
      goto reset;
    }

    FieldSpec *fs = IndexSpec_CreateField(sp, fieldName, fieldPath);
    if (!fs) {
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, "Schema is currently limited", " to %d fields",
                             sp->numFields);
      goto reset;
    }
    if (!parseFieldSpec(ac, sp, spec_ref, fs, status)) {
      goto reset;
    }

    if (isSpecOnDiskForValidation(sp))
    {
      if (!validateDiskFloat64Admission(ctx, fs, status)) {
        goto reset;
      }
      if (!validateDiskJsonPath(sp, fs, status)) {
        goto reset;
      }
      if (!FIELD_IS(fs, INDEXFLD_T_FULLTEXT) && !FIELD_IS(fs, INDEXFLD_T_VECTOR) && !FIELD_IS(fs, INDEXFLD_T_TAG) && !FIELD_IS(fs, INDEXFLD_T_NUMERIC) && !FIELD_IS(fs, INDEXFLD_T_GEO)) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL, "Disk index does not support non-TEXT/VECTOR/TAG/NUMERIC/GEO fields");
        goto reset;
      }
      if (fs->options & FieldSpec_NotIndexable) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL, "Disk index does not support NOINDEX fields");
        goto reset;
      }
      if (fs->options & FieldSpec_Sortable) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL, "Disk index does not support SORTABLE fields");
        goto reset;
      }
    }

    if (FIELD_IS(fs, INDEXFLD_T_FULLTEXT) && FieldSpec_IsIndexable(fs)) {
      int textId = IndexSpec_CreateTextId(sp, fs->index);
      if (textId < 0) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, "Schema is limited to %d TEXT fields",
                               SPEC_MAX_FIELD_ID);
        goto reset;
      }

      // If we need to store field flags and we have over 32 fields, we need to switch to wide
      // schema encoding
      if (textId >= SPEC_WIDEFIELD_THRESHOLD && (sp->flags & Index_StoreFieldFlags)) {
        if (isNew) {
          sp->flags |= Index_WideSchema;
        } else if ((sp->flags & Index_WideSchema) == 0) {
          QueryError_SetError(
              status, QUERY_ERROR_CODE_LIMIT,
              "Cannot add more fields. Declare index with wide fields to allow adding "
              "unlimited fields");
          goto reset;
        }
      }
      fs->ftId = textId;
      if isSpecJson (sp) {
        if ((sp->flags & Index_HasFieldAlias) && (sp->flags & Index_StoreTermOffsets)) {
          if (!validateJsonFieldPath(sp, fs, status)) {
            goto reset;
          }
          if (japi->pathHasDefinedOrder(fs->compiledPath)) {
            fs->options &= ~FieldSpec_UndefinedOrder;
          } else {
            fs->options |= FieldSpec_UndefinedOrder;
            sp->flags |= Index_HasUndefinedOrder;
          }
        }
      }
    }

    if (FieldSpec_IsSortable(fs)) {
      if (isSpecJson(sp)) {
        // SORTABLE JSON field is always UNF
        fs->options |= FieldSpec_UNF;
      }

      if (fs->options & FieldSpec_Dynamic) {
        QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_BAD_OPTION,
                               "Cannot set dynamic field to sortable - %s", fieldName);
        goto reset;
      }

      fs->sortIdx = sp->numSortableFields++;
      if (fs->sortIdx == -1) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, "Schema is limited to %d Sortable fields",
                               SPEC_MAX_FIELDS);
        goto reset;
      }
    } else {
      fs->sortIdx = -1;
    }
    if (FieldSpec_IsPhonetics(fs)) {
      sp->flags |= Index_HasPhonetic;
    }
    IndexSpec_EnsureSuffixForField(sp, fs);
  }

  // If we successfully modified the schema, we need to update the spec cache
  IndexSpecCache_Decref(sp->spcache);
  sp->spcache = IndexSpec_BuildSpecCache(sp);

  for (size_t ii = prevNumFields; ii < sp->numFields; ++ii) {
    FieldsGlobalStats_UpdateStats(sp->fields + ii, 1);
    IndexSpec_TrackIndexMissingField(sp, sp->fields + ii);
  }

  return 1;

reset:
  // Parsing may fail after appending field specs, consuming TEXT field IDs, or
  // creating suffix-trie state. Restore every snapshot taken before this batch
  // so failed FT.ALTER commands leave the existing schema unchanged.
  for (size_t ii = prevNumFields; ii < sp->numFields; ++ii) {
    IndexError_Clear(sp->fields[ii].indexError);
    FieldSpec_Cleanup(&sp->fields[ii]);
  }

  sp->numFields = prevNumFields;
  sp->numSortableFields = prevSortLen;
  array_set_len(sp->fieldIdToIndex, prevFieldIdToIndexLen);
  if (sp->suffix && sp->suffix != prevSuffix) {
    TrieType_Free(sp->suffix);
  }
  sp->suffix = prevSuffix;
  sp->suffixMask = prevSuffixMask;
  sp->flags = prevFlags;
  return 0;
}

// Assumes the spec is locked for write. Adds the fields only; scheduling the
// post-alter background scan is the caller's job (see CreateIndexAlterCommand in
// module.c).
int IndexSpec_AddFields(StrongRef spec_ref, IndexSpec *sp, RedisModuleCtx *ctx, ArgsCursor *ac,
                        QueryError *status) {
  setMemoryInfo(ctx);

  return IndexSpec_AddFieldsInternal(sp, spec_ref, ctx, ac, status, 0);
}

bool IndexSpec_IsCoherent(IndexSpec *spec, RedisModuleString **prefixes, size_t n_prefixes) {
  if (!spec || !spec->rule) {
    return false;
  }
  arrayof(HiddenUnicodeString*) spec_prefixes = spec->rule->prefixes;
  if (n_prefixes != array_len(spec_prefixes)) {
    return false;
  }

  // Validate that the prefixes in the arguments are the same as the ones in the
  // index (also in the same order)
  for (size_t i = 0; i < n_prefixes; i++) {
    size_t spec_len, arg_len;
    const char *spec_str = HiddenUnicodeString_GetUnsafe(spec_prefixes[i], &spec_len);
    const char *arg = RedisModule_StringPtrLen(prefixes[i], &arg_len);
    if (spec_len != arg_len || memcmp(spec_str, arg, arg_len) != 0) {
      // Unmatching prefixes
      return false;
    }
  }

  return true;
}

inline static bool isSpecOnDisk(const IndexSpec *sp) {
  return SearchDisk_IsEnabled();
}

inline static bool isSpecOnDiskForValidation(const IndexSpec *sp) {
  return SearchDisk_IsEnabledForValidation();
}

static bool containsArgument(const char *arg, const ACArgSpec *argopts) {
  for (int i = 0; argopts[i].name; ++i) {
    if (strcasecmp(arg, argopts[i].name) == 0) {
      return true;
    }
  }
  return false;
}

static void handleBadArguments(const char *badarg, bool unsupportedOption, QueryError *status) {
  if (unsupportedOption) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_FLEX_UNSUPPORTED_FT_CREATE_ARGUMENT,
                                  "Unsupported argument for Flex index:", " `%s`", badarg);
  } else {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_ARG_UNRECOGNIZED, "Unknown argument",
                                  " `%s`", badarg);
  }
}

int IndexSpec_ParseOptions(ArgsCursor *ac, bool flex, IndexSpecOptions *options,
                           QueryError *status) {
  *options = (IndexSpecOptions){.flags = INDEX_DEFAULT_FLAGS, .timeout = -1};
  int dummy;
  size_t dummy2;
  int rc = AC_OK;
  ACArgSpec *errarg = NULL;
  ACArgSpec flex_argopts[] = {
    {.name = "ON", .target = &options->rule.type, .len = &dummy2, .type = AC_ARGTYPE_STRING},
    {.name = "PREFIX", .target = &options->prefixes, .type = AC_ARGTYPE_SUBARGS},
    {.name = "FILTER", .target = &options->rule.filter_exp_str, .len = &dummy2, .type = AC_ARGTYPE_STRING},
    {.name = "LANGUAGE", .target = &options->rule.lang_default, .len = &dummy2, .type = AC_ARGTYPE_STRING},
    {.name = "LANGUAGE_FIELD", .target = &options->rule.lang_field, .len = &dummy2, .type = AC_ARGTYPE_STRING},
    {.name = "SCORE", .target = &options->rule.score_default, .len = &dummy2, .type = AC_ARGTYPE_STRING},
    {.name = "SCORE_FIELD", .target = &options->rule.score_field, .len = &dummy2, .type = AC_ARGTYPE_STRING},
    {.name = SPEC_STOPWORDS_STR, .target = &options->stopwords, .type = AC_ARGTYPE_SUBARGS},
    {AC_MKBITFLAG(SPEC_SKIPINITIALSCAN_STR, &options->flags, Index_SkipInitialScan)},
    {AC_MKUNFLAG(SPEC_NOOFFSETS_STR, &options->flags,
                Index_StoreTermOffsets | Index_StoreByteOffsets)},
    {AC_MKUNFLAG(SPEC_NOFIELDS_STR, &options->flags, Index_StoreFieldFlags)},
    {.name = NULL}
  };
  ACArgSpec non_flex_argopts[] = {
    {AC_MKUNFLAG(SPEC_NOOFFSETS_STR, &options->flags,
                Index_StoreTermOffsets | Index_StoreByteOffsets)},
    {AC_MKUNFLAG(SPEC_NOHL_STR, &options->flags, Index_StoreByteOffsets)},
    {AC_MKUNFLAG(SPEC_NOFIELDS_STR, &options->flags, Index_StoreFieldFlags)},
    {AC_MKUNFLAG(SPEC_NOFREQS_STR, &options->flags, Index_StoreFreqs)},
    {AC_MKBITFLAG(SPEC_SCHEMA_EXPANDABLE_STR, &options->flags, Index_WideSchema)},
    {AC_MKBITFLAG(SPEC_ASYNC_STR, &options->flags, Index_Async)},
    {AC_MKBITFLAG(SPEC_SKIPINITIALSCAN_STR, &options->flags, Index_SkipInitialScan)},

    // For compatibility
    {.name = "NOSCOREIDX", .target = &dummy, .type = AC_ARGTYPE_BOOLFLAG},
    {.name = "ON", .target = &options->rule.type, .len = &dummy2, .type = AC_ARGTYPE_STRING},
    SPEC_FOLLOW_HASH_ARGS_DEF(&options->rule, &options->prefixes)
    {.name = SPEC_TEMPORARY_STR, .target = &options->timeout, .type = AC_ARGTYPE_LLONG},
    {.name = SPEC_STOPWORDS_STR, .target = &options->stopwords, .type = AC_ARGTYPE_SUBARGS},
    {.name = NULL}
  };
  ACArgSpec *argopts = flex ? flex_argopts : non_flex_argopts;
  rc = AC_ParseArgSpec(ac, argopts, &errarg);
  if (rc == AC_ERR_ENOENT && flex) {
    const char *arg;
    AC_GetString(ac, &arg, NULL, AC_F_NOADVANCE);
    options->unsupportedOption = containsArgument(arg, non_flex_argopts);
  }
  if (rc != AC_OK) {
    if (rc != AC_ERR_ENOENT) {
      QERR_MKBADARGS_AC(status, errarg->name, rc);
      return REDISMODULE_ERR;
    }
  }
  if ((options->flags & Index_WideSchema) && !(options->flags & Index_StoreFieldFlags)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_INVAL,
                        SPEC_SCHEMA_EXPANDABLE_STR " cannot be used with " SPEC_NOFIELDS_STR);
    return REDISMODULE_ERR;
  }

  if (options->timeout != -1) {
    options->flags |= Index_Temporary;
  }
  options->timeout *= 1000;  // convert to ms

  return REDISMODULE_OK;
}

static StrongRef IndexSpec_ParseFromArgCursor(RedisModuleCtx *ctx, const HiddenString *name,
                                           ArgsCursor *ac, QueryError *status) {
  IndexSpec *spec = NewIndexSpec(name);
  StrongRef spec_ref = StrongRef_New(spec, (RefManager_Free)IndexSpec_Free);
  spec->own_ref = spec_ref;

  IndexSpec_MakeKeyless(spec);

  IndexSpecOptions options;
  int rc = IndexSpec_ParseOptions(ac, isSpecOnDiskForValidation(spec), &options, status);
  spec->flags = options.flags;
  SchemaRuleArgs *rule_args = &options.rule;
  ArgsCursor *rule_prefixes = &options.prefixes;
  ArgsCursor *acStopwords = &options.stopwords;
  if (rc != REDISMODULE_OK) {
    goto failure;
  }
  if (spec->flags & Index_Temporary) {
    RS_ASSERT(!SearchDisk_IsEnabled());
  }
  spec->timeout = options.timeout;

  if (rule_prefixes->argc > 0) {
    spec->rule = SchemaRule_CreateWithPrefixesAC(rule_args, rule_prefixes, spec_ref, status);
  } else {
    rule_args->nprefixes = 1;
    static const char *empty_prefix[] = {""};
    rule_args->prefixes = empty_prefix;
    spec->rule = SchemaRule_Create(rule_args, spec_ref, status);
  }
  if (!spec->rule) {
    goto failure;
  }

  if (AC_IsInitialized(acStopwords)) {
    if (spec->stopwords) {
      StopWordList_Unref(spec->stopwords);
    }
    spec->stopwords = NewStopWordListAC(acStopwords);
    spec->flags |= Index_HasCustomStopwords;
  }

  if (!AC_AdvanceIfMatch(ac, SPEC_SCHEMA_STR)) {
    if (AC_NumRemaining(ac)) {
      const char *badarg = AC_GetStringNC(ac, NULL);
      handleBadArguments(badarg, options.unsupportedOption, status);
    } else {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "No schema found");
    }
    goto failure;
  }

  if (!IndexSpec_AddFieldsInternal(spec, spec_ref, ctx, ac, status, 1)) {
    goto failure;
  }

  // Store on disk if we're on Flex.
  if (isSpecOnDisk(spec)) {
    RS_ASSERT(disk_db);
    if (!SearchDisk_CanCreateIndex(status)) {
      goto failure;
    }
    spec->diskSpec = SearchDisk_OpenIndex(ctx, spec->specName, spec->obfuscatedName,
                                          spec->rule->type, true, spec, status);
    if (!spec->diskSpec) {
      SearchDisk_ReleaseCreateFailure();
      if (!QueryError_HasError(status)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_DISK_CREATION, "Could not open disk index");
      }
      goto failure;
    }
  }

  if (spec->diskSpec) {
    IndexSpec_BindFieldsStorage(spec);
  }

  if (spec->rule->filter_exp) {
    SchemaRule_FilterFields(spec);
  }

  return spec_ref;

failure:  // Result-like contract: on failure the error is set in `status`, the
          // partially-built spec (never registered) is torn down here, and
          // INVALID_STRONG_REF is returned. On success a valid spec is returned.
  spec->flags &= ~Index_Temporary;
  if (spec->diskSpec) {
    SearchDisk_CloseIndexOnMainThread(ctx, spec);
  }
  IndexSpec_Unlink(spec_ref, false);
  return INVALID_STRONG_REF;
}

StrongRef IndexSpec_ParseC(RedisModuleCtx *ctx, const char *name, const char **argv, int argc, QueryError *status) {
  HiddenString *hidden = NewHiddenString(name, strlen(name), true);
  ArgsCursor ac = {0};
  ArgsCursor_InitCString(&ac, argv, argc);
  // IndexSpec_ParseFromArgCursor returns a valid spec, or sets the error and
  // returns INVALID_STRONG_REF after tearing down its partial state.
  return IndexSpec_ParseFromArgCursor(ctx, hidden, &ac, status);
}

static void RSIndexStats_FromScoringStats(const ScoringIndexStats *scoring, RSIndexStats *stats) {
  stats->numDocs = scoring->numDocuments;
  stats->numTerms = scoring->numTerms;
  stats->avgDocLen = stats->numDocs ? (double)scoring->totalDocsLen / (double)scoring->numDocuments : 0;
}

/* Initialize some index stats that might be useful for scoring functions */
// Assuming the spec is properly locked before calling this function
void IndexSpec_GetStats(IndexSpec *sp, RSIndexStats *stats) {
  RSIndexStats_FromScoringStats(&sp->stats.scoring, stats);
}

size_t IndexSpec_GetIndexErrorCount(const IndexSpec *sp) {
  return IndexError_ErrorCount(&sp->stats.indexError);
}

size_t IndexSpec_TotalBlockCount(const IndexSpec *sp) {
  return sp->diskSpec ? SearchDisk_GetInvertedIndexTotalBlocks(sp->diskSpec)
      : __atomic_load_n(&sp->stats.totalInvertedIndexBlocks, __ATOMIC_RELAXED);
}

// Assuming the spec is properly locked for writing before calling this function.
void IndexSpec_AddTerm(IndexSpec *sp, const char *term, size_t len) {
  // Payload is NULL so TRIE_ERR_PAYLOAD_OVERFLOW cannot occur
  int isNew = Trie_InsertStringBuffer(sp->terms, (char *)term, len, 1, 1, NULL, 1);
  if (isNew == TRIE_OK_NEW) {
    sp->stats.scoring.numTerms++;
    sp->stats.termsSize += len;
  }
}

static void IndexSpecCache_Free(IndexSpecCache *c) {
  for (size_t ii = 0; ii < c->nfields; ++ii) {
    if (c->fields[ii].fieldName != c->fields[ii].fieldPath) {
      HiddenString_Free(c->fields[ii].fieldName, true);
    }
    HiddenString_Free(c->fields[ii].fieldPath, true);
  }
  rm_free(c->fields);
  rm_free(c->lang_field);
  rm_free(c->score_field);
  rm_free(c->payload_field);
  rm_free(c);
}

// The value of the refcount can get to 0 only if the index spec itself does not point to it anymore,
// and at this point the refcount only gets decremented so there is no wory of some thread increasing the
// refcount while we are freeing the cache.
void IndexSpecCache_Decref(IndexSpecCache *c) {
  if (c && !__atomic_sub_fetch(&c->refcount, 1, __ATOMIC_RELAXED)) {
    IndexSpecCache_Free(c);
  }
}

// Copy the rule's special-field names into the cache (a fresh cache holds
// NULLs). The RDB loaders build the cache before the rule loads and call this
// afterwards — the cache is not yet shared at that point, so the patch does
// not violate its published-immutable contract.
static void IndexSpecCache_CopyRuleFields(IndexSpecCache *c, const struct SchemaRule *rule) {
  if (!rule) {
    return;
  }
  c->lang_field = rule->lang_field ? rm_strdup(rule->lang_field) : NULL;
  c->score_field = rule->score_field ? rm_strdup(rule->score_field) : NULL;
  c->payload_field = rule->payload_field ? rm_strdup(rule->payload_field) : NULL;
}

// Assuming the spec is properly locked before calling this function.
static IndexSpecCache *IndexSpec_BuildSpecCache(const IndexSpec *spec) {
  IndexSpecCache *ret = rm_calloc(1, sizeof(*ret));
  IndexSpecCache_CopyRuleFields(ret, spec->rule);
  ret->nfields = spec->numFields;
  ret->fields = rm_malloc(sizeof(*ret->fields) * ret->nfields);
  ret->refcount = 1;
  for (size_t ii = 0; ii < spec->numFields; ++ii) {
    const FieldSpec* fs = spec->fields + ii;
    FieldSpec* field = ret->fields + ii;
    *field = *fs;
    // The live field owns its compiled path for indexing and keeps it across snapshot rebuilds.
    // Query loaders own their compiled paths, so this snapshot needs no indexing handle.
    field->compiledPath = NULL;
    field->fieldName = HiddenString_Duplicate(fs->fieldName);
    // if name & path are pointing to the same string, copy only pointer
    if (fs->fieldName != fs->fieldPath) {
      field->fieldPath = HiddenString_Duplicate(fs->fieldPath);
    } else {
      // use the same pointer for both name and path
      field->fieldPath = field->fieldName;
    }
  }
  return ret;
}

IndexSpecCache *IndexSpec_GetSpecCache(const IndexSpec *spec) {
  RS_LOG_ASSERT(spec->spcache, "Index spec cache is NULL");
  __atomic_fetch_add(&spec->spcache->refcount, 1, __ATOMIC_RELAXED);
  return spec->spcache;
}

void IndexSpec_RefreshSpecCache(IndexSpec *sp) {
  IndexSpecCache_Decref(sp->spcache);
  sp->spcache = IndexSpec_BuildSpecCache(sp);
}

///////////////////////////////////////////////////////////////////////////////////////////////

void CleanPool_ThreadPoolStart() {
  if (!cleanPool) {
    GilGate_Reset(&cleanPoolGilGate);
    // Single-threaded: DiskSlotCleanup_Run relies on it. More threads need a per-index guard there.
    cleanPool = redisearch_thpool_create(1, DEFAULT_HIGH_PRIORITY_BIAS_THRESHOLD, LogCallback, "cleanPool");
  }
}

void CleanPool_ThreadPoolDestroy() {
  if (cleanPool) {
    GilGate_BeginJoin(&cleanPoolGilGate);
    redisearch_thpool_destroy(cleanPool);
    cleanPool = NULL;
  }
}

uint16_t getPendingIndexDrop() {
  return __atomic_load_n(&pendingIndexDropCount_g, __ATOMIC_RELAXED);
}

void addPendingIndexDrop() {
  __atomic_add_fetch(&pendingIndexDropCount_g, 1, __ATOMIC_RELAXED);
}

void removePendingIndexDrop() {
  __atomic_sub_fetch(&pendingIndexDropCount_g, 1, __ATOMIC_RELAXED);
}

int CleanPool_AddWork(void (*work)(void *), void *arg) {
  return redisearch_thpool_add_work(cleanPool, work, arg, THPOOL_PRIORITY_HIGH);
}

void CleanPool_Pause(void) {
  if (cleanPool) redisearch_thpool_pause_threads(cleanPool);
}

void CleanPool_Resume(void) {
  if (cleanPool && redisearch_thpool_paused(cleanPool)) {
    redisearch_thpool_resume_threads(cleanPool);
  }
}

bool CleanPool_IsPaused(void) {
  return cleanPool && redisearch_thpool_paused(cleanPool);
}

void CleanPool_Wait() {
  if (cleanPool) redisearch_thpool_wait(cleanPool);
}

size_t CleanInProgressOrPending() {
  return getPendingIndexDrop();
}

/*
 * Free resources of unlinked index spec
 */
static void IndexSpec_FreeUnlinkedData(IndexSpec *spec) {

  // Free fields data first. For disk-backed vector fields,
  // IndexSpec_PopulateVectorDiskParams stored spec->diskSpec in each field's
  // diskCtx.storage, and FieldSpec_Cleanup routes those vector handles through
  // SearchDisk_FreeVectorIndex; freeing a VecSim disk index after its backing
  // storage handle was closed would be a use-after-free, so this must run
  // before the disk close below.
  if (spec->fields != NULL) {
    for (size_t i = 0; i < spec->numFields; i++) {
      FieldSpec_Cleanup(&spec->fields[i]);
    }
    rm_free(spec->fields);
  }

  // Close the disk index right after the fields are cleaned up, while the rest
  // of the spec's state and locks are still fully alive. Background jobs
  // bound at open time hold this IndexSpec as their private data and may call
  // back into it (IndexSpec_AcquireWriteLock,
  // IndexSpec_DecrementTrieTermCount, ...) while the backend drains them during close.
  //  Closing here — before any of the trie/dict/lock
  // teardown below — keeps every field those callbacks might touch valid.
  if (spec->diskSpec) {
    const bool closed = SearchDisk_CloseIndex(spec->diskSpec);
    spec->diskSpec = NULL;
    if (!closed) {
      // The disk context is gone (shutdown), so the index was leaked instead of closed and its
      // background jobs may still call back into this spec. Leak the spec too; the process is
      // exiting. Assert builds free it anyway so that leak checkers (valgrind, ASan) stay quiet;
      // compactions of a dropped index were already disabled when it was marked for deletion.
#ifndef ENABLE_ASSERT
      return;
#endif
    }
  }
  if (spec->pendingDiskRdbState) {
    SearchDisk_FreeRdbState(spec->pendingDiskRdbState);
    spec->pendingDiskRdbState = NULL;
  }

  // Free all documents metadata
  DocTable_Free(&spec->docs);
  // Free TEXT field trie and inverted indexes
  if (spec->terms) {
    TrieType_Free(spec->terms);
  }
  // Free TEXT TAG NUMERIC VECTOR and GEOSHAPE fields trie and inverted indexes
  if (spec->keysDict) {
    dictRelease(spec->keysDict);
  }
  if (spec->missing.indexes) {
    dictRelease(spec->missing.indexes);
  }
  // Free existing docs inverted index
  if (spec->existingDocs) {
    InvertedIndex_Free(spec->existingDocs);
  }
  // Free synonym data
  if (spec->smap) {
    SynonymMap_Free(spec->smap);
  }
  // Destroy spec rule
  if (spec->rule) {
    SchemaRule_Free(spec->rule);
    spec->rule = NULL;
  }
  // Free fields cache data
  IndexSpecCache_Decref(spec->spcache);
  spec->spcache = NULL;

  array_free(spec->fieldIdToIndex);
  spec->fieldIdToIndex = NULL;
  array_free(spec->missing.fields);
  spec->missing.fields = NULL;

  // Free suffix trie
  if (spec->suffix) {
    TrieType_Free(spec->suffix);
  }

  // Free spec name
  HiddenString_Free(spec->specName, true);
  rm_free(spec->obfuscatedName);

  // Destroy the spec's lock. Safe now: the disk index was already closed above,
  // so no compaction listener can reference these locks.
  pthread_rwlock_destroy(&spec->rwlock);

  // Free spec struct
  rm_free(spec);

  removePendingIndexDrop();
}

#define DOCID_META_PRUNE_GIL_BATCH 20  // keys pruned per GIL hold in IndexSpec_PruneDocIdMeta

static void IndexSpec_PauseDocIdMetaPrune(size_t *releases) {
  if (++(*releases) % RSGlobalConfig.numBGIndexingIterationsBeforeSleep == 0) {
    usleep(RSGlobalConfig.bgIndexingSleepDurationMicroseconds);
  } else {
    sched_yield();
  }
}

static void IndexSpec_PruneDocIdMetaBatch(RedisModuleCtx *ctx, sds *keys, size_t len,
                                          uint64_t specId, bool lockGil) {
  if (len == 0) {
    return;
  }

  if (lockGil) {
    GilGate_Lock(&cleanPoolGilGate, ctx);
  }
  for (size_t i = 0; i < len; ++i) {
    RedisModuleString *keyName = RedisModule_CreateString(ctx, keys[i], sdslen(keys[i]));
    DocIdMeta_Delete(ctx, keyName, specId);
    RedisModule_FreeString(ctx, keyName);
  }
  if (lockGil) {
    GilGate_Unlock(&cleanPoolGilGate, ctx);
  }

  for (size_t i = 0; i < len; ++i) {
    sdsfree(keys[i]);
  }
}

// A KEEPDOCS drop leaves indexed Redis keys alive after the spec is removed from
// the global registries. In memory mode DocIdMeta has no RDB sweep, so this is
// the last point where RediSearch still owns a complete key list: the DocTable is
// intact here and will be freed immediately after teardown. Disk mode skips this
// path because DocIdMeta's RDB save/load cycle filters entries for dropped specs.
//
// The default teardown runs on cleanPool, so it scans DocTable buckets without
// the GIL and opens Redis keys only in bounded GIL-held batches. The synchronous
// _FREE_RESOURCE_ON_THREAD=false path calls this from DropIndexCommand with a
// real command context, so it can use the same batching without extra locks or
// yield pauses. specId is monotonic, so an entry left behind is inert.
static void IndexSpec_PruneDocIdMeta(IndexSpec *sp, RedisModuleCtx *ctx, bool lockGil,
                                     bool pauseBetweenBatches) {
  if (sp->dropMode != IndexDrop_KeepDocs || SearchDisk_IsEnabled()) {
    return;
  }
  sp->dropMode = IndexDrop_None;

  if (sp->docs.size == 0) {
    return;
  }

  DocTable *dt = &sp->docs;
  sds keys[DOCID_META_PRUNE_GIL_BATCH];
  size_t len = 0;
  size_t releases = 0;

  for (size_t i = 0; i < dt->cap; ++i) {
    DMDChain *chain = &dt->buckets[i];
    for (RSDocumentMetadata *dmd = chain->root; dmd != NULL; dmd = dmd->nextInChain) {
      keys[len++] = sdsdup(dmd->keyPtr);
      if (len == DOCID_META_PRUNE_GIL_BATCH) {
        IndexSpec_PruneDocIdMetaBatch(ctx, keys, len, sp->specId, lockGil);
        len = 0;
        if (pauseBetweenBatches) {
          IndexSpec_PauseDocIdMetaPrune(&releases);
        }
      }
    }
  }
  IndexSpec_PruneDocIdMetaBatch(ctx, keys, len, sp->specId, lockGil);
}

void IndexSpec_PruneDocIdMetaOnDrop(RedisModuleCtx *ctx, IndexSpec *sp) {
  IndexSpec_PruneDocIdMeta(sp, ctx, false, false);
}

// cleanPool entry point: prune key metadata before teardown frees the DocTable.
static void IndexSpec_FreeUnlinkedDataBg(void *p) {
  IndexSpec *spec = p;
  IndexSpec_PruneDocIdMeta(spec, RSDummyContext, true, true);
  IndexSpec_FreeUnlinkedData(spec);
}

/*
 * This function unlinks the index spec from any global structures and frees
 * all struct that requires acquiring the GIL.
 * Other resources are freed using IndexSpec_FreeData.
 */
void IndexSpec_Free(IndexSpec *spec) {
  // Stop scanner
  // Scanner has a weak reference to the spec, so at this point it will cancel itself and free
  // next time it will try to acquire the spec.

  // For temporary index
  // This function might be called from any thread, and we cannot deal with timers without the GIL.
  // At this point we should have already stopped the timer.
  RS_ASSERT(!spec->isTimerSet);
  // Stop and destroy garbage collector
  // We can't free it now, because it either runs at the moment or has a timer set which we can't
  // deal with without the GIL.
  // It will free itself when it discovers that the index was freed.
  // On the worst case, it just finishes the current run and will schedule another run soon.
  // In this case the GC will be freed on the next run, in `forkGcRunIntervalSec` seconds.
  if (RS_IsMock && spec->gc) {
    GCContext_StopMock(spec->gc);
  }

  // Free stopwords list (might use global pointer to default list)
  if (spec->stopwords) {
    StopWordList_Unref(spec->stopwords);
    spec->stopwords = NULL;
  }

  IndexError_Clear(spec->stats.indexError);
  if (spec->fields != NULL) {
    for (size_t i = 0; i < spec->numFields; i++) {
      IndexError_Clear((spec->fields[i]).indexError);
    }
  }

  // Free unlinked index spec on a second thread
  if (RSGlobalConfig.freeResourcesThread == false || SearchDisk_IsEnabled()) {
    IndexSpec_FreeUnlinkedData(spec);
  } else {
    redisearch_thpool_add_work(cleanPool, (redisearch_thpool_proc)IndexSpec_FreeUnlinkedDataBg,
                               spec, THPOOL_PRIORITY_HIGH);
  }
}

//---------------------------------------------------------------------------------------------

// Tear down a spec's non-registry global state: aliases, schema prefixes, the
// temporary-index timer, and global field statistics, then consume the strong
// reference it is given. Does NOT remove the spec from the global registry
// (specDict_g/specIdDict_g) - that is owned by indexes.c. Indexes_RemoveSpecFromGlobals
// calls this after deleting the registry entries; the create/parse failure path
// calls it directly (the spec was never registered there).
// Assumes this is called from the main thread with no competing threads.
void IndexSpec_Unlink(StrongRef spec_ref, bool removeActive) {
  IndexSpec *spec = StrongRef_Get(spec_ref);

  if (!spec->isDuplicate) {
    // Remove spec from global aliases list
    IndexSpec_ClearAliases(spec_ref);
  }

  SchemaPrefixes_RemoveSpec(spec_ref);

  // For temporary index
  // We are dropping the index from the mainthread, but the freeing process might happen later from
  // another thread. We cannot deal with timers from other threads, so we need to stop the timer
  // now. We don't need it anymore anyway.
  if (spec->isTimerSet) {
    WeakRef old_timer_ref;
    if (RedisModule_StopTimer(RSDummyContext, spec->timerId, (void **)&old_timer_ref) == REDISMODULE_OK) {
      WeakRef_Release(old_timer_ref);
    }
    spec->isTimerSet = false;
  }

  // Remove spec's fields from global statistics
  for (size_t i = 0; i < spec->numFields; i++) {
    FieldSpec *field = spec->fields + i;
    FieldsGlobalStats_UpdateStats(field, -1);
    FieldsGlobalStats_UpdateIndexError(field->types, -FieldSpec_GetIndexErrorCount(field));
  }

  // Mark there are pending index drops.
  // if ref count is > 1, the actual cleanup will be done only when StrongRefs are released.
  addPendingIndexDrop();

  // Nullify the spec's quick access to the strong ref. (doesn't decrement references count).
  spec->own_ref = (StrongRef){0};

  if (removeActive) {
    // Remove thread from active-threads container
    CurrentThread_ClearIndexSpec();
  }

  // mark the spec as deleted and decrement the ref counts owned by the global dictionaries
  StrongRef_Invalidate(spec_ref);
  StrongRef_Release(spec_ref);
}



//---------------------------------------- atomic updates ---------------------------------------

void IndexSpec_IncrQueryCounter(IndexSpec *sp) {
  __atomic_fetch_add(&sp->queryCounter, 1, __ATOMIC_RELAXED);
}

static void IndexSpec_IncrAdminCounter(IndexSpec *sp) {
  __atomic_fetch_add(&sp->adminCounter, 1, __ATOMIC_RELAXED);
}

long long IndexSpec_GetQueryCounter(const IndexSpec *sp) {
  return __atomic_load_n(&sp->queryCounter, __ATOMIC_RELAXED);
}

long long IndexSpec_GetAdminCounter(const IndexSpec *sp) {
  return __atomic_load_n(&sp->adminCounter, __ATOMIC_RELAXED);
}

///////////////////////////////////////////////////////////////////////////////////////////////

// Per-spec bookkeeping for a spec the registry layer has already resolved
// (Indexes_LoadIndexSpecUnsafeEx owns the specDict_g lookup and calls this):
// bump the classified command counter and refresh the temporary-index timeout timer.
// `spec_ref` must be a valid, non-NULL strong reference. Touches no globals.
void IndexSpec_OnAcquire(StrongRef spec_ref, IndexLoadOptions *options) {
  IndexSpec *sp = StrongRef_Get(spec_ref);

  if (!(options->flags & INDEXSPEC_LOAD_NOCOUNTERINC)) {
    if (options->flags & INDEXSPEC_LOAD_QUERY) {
      IndexSpec_IncrQueryCounter(sp);
    } else {
      IndexSpec_IncrAdminCounter(sp);
    }
  }

  if (!RS_IsMock && (sp->flags & Index_Temporary) && !(options->flags & INDEXSPEC_LOAD_NOTIMERUPDATE)) {
    IndexSpec_SetTimeoutTimer(sp, StrongRef_Demote(spec_ref));
  }
}

StrongRef IndexSpec_GetStrongRefUnsafe(const IndexSpec *spec) {
  return spec->own_ref;
}

static RedisModuleString *fmtRedisNumericIndexKey(const RedisSearchCtx *ctx, const HiddenString *field) {
  return RedisModule_CreateStringPrintf(ctx->redisCtx, "nm:%s/%s", HiddenString_GetUnsafe(ctx->spec->specName, NULL), HiddenString_GetUnsafe(field, NULL));
}
/* Format the key name for a tag index */
static RedisModuleString *TagIndex_FormatName(const IndexSpec *spec, const HiddenString* field) {
  return RedisModule_CreateStringPrintf(RSDummyContext, "tag:%s/%s", HiddenString_GetUnsafe(spec->specName, NULL), HiddenString_GetUnsafe(field, NULL));
}

// Assuming the spec is properly locked before calling this function.
RedisModuleString *IndexSpec_LegacyGetFormattedKey(IndexSpec *sp, const FieldSpec *fs,
                                             FieldType forType) {

  size_t typeix = INDEXTYPE_TO_POS(forType);

  RedisModuleString *ret = NULL;

  RedisSearchCtx sctx = {.redisCtx = RSDummyContext, .spec = sp};
  switch (forType) {
    case INDEXFLD_T_NUMERIC:
    case INDEXFLD_T_GEO:
      ret = fmtRedisNumericIndexKey(&sctx, fs->fieldName);
      break;
    case INDEXFLD_T_TAG:
      ret = TagIndex_FormatName(sctx.spec, fs->fieldName);
      break;
    case INDEXFLD_T_VECTOR:    // Not in legacy
    case INDEXFLD_T_GEOMETRY:  // Not in legacy
    case INDEXFLD_T_FULLTEXT:  // Text fields don't get a per-field index
    default:
      RS_ABORT_ALWAYS("Unsupported field type for legacy formatted key");
      break;
  }
  return ret;
}

// Assuming the spec is properly locked before calling this function.
void IndexSpec_InitializeSynonym(IndexSpec *sp) {
  if (!sp->smap) {
    sp->smap = SynonymMap_New(false);
    sp->flags |= Index_HasSmap;
  }
}

///////////////////////////////////////////////////////////////////////////////////////////////

static void IndexSpec_InitLock(IndexSpec *sp) {
  int res = 0;
  pthread_rwlockattr_t attr;
  res = pthread_rwlockattr_init(&attr);
  RS_ASSERT(res == 0);
#if !defined(__APPLE__) && !defined(__FreeBSD__) && defined(__GLIBC__)
  // Writer-preferring: avoids writer starvation when readers arrive in a
  // steady stream.
  int pref = PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP;
  res = pthread_rwlockattr_setkind_np(&attr, pref);
  RS_ASSERT(res == 0);
#endif

  pthread_rwlock_init(&sp->rwlock, &attr);
}

// Helper function for initializing a field spec
static void initializeFieldSpec(FieldSpec *fs, t_fieldIndex index) {
  fs->index = index;
  fs->indexError = IndexError_Init();
}

// An SST load keeps each key's DocIdMeta, whose entries are keyed by the specIds of
// the process that saved them. The loaded spec must therefore keep its saved specId,
// or its keys' entries would not be found. Moving the counter past the adopted id
// keeps the ids of indexes created later unique.
// Returns false for an id no real save produces: 0 is never assigned, and a counter
// never gets near INT64_MAX. Rejecting larger ids also keeps the counter from wrapping.
static bool adoptSavedSpecId(IndexSpec *sp, uint64_t savedSpecId) {
  if (savedSpecId == 0 || savedSpecId > INT64_MAX) {
    return false;
  }
  sp->specId = savedSpecId;
  if (nextSpecId_g <= savedSpecId) {
    nextSpecId_g = savedSpecId + 1;
  }
  return true;
}

// Helper function for initializing an index spec
// Solves issues where a field is initialized in index creation but not when loading from RDB
static void initializeIndexSpec(IndexSpec *sp, const HiddenString *name, IndexFlags flags,
                                uint16_t numFields) {
  sp->flags = flags;
  sp->numFields = numFields;
  sp->fields = rm_calloc(numFields, sizeof(FieldSpec));
  sp->specName = name;
  sp->obfuscatedName = IndexSpec_FormatObfuscatedName(name);
  // Assign a unique specId from the global counter. This ensures that even if
  // an index is dropped and recreated with the same name, the new incarnation
  // has a different ID. An SST load replaces it with the saved one (see
  // adoptSavedSpecId).
  sp->specId = nextSpecId_g++;
  sp->docs = DocTable_New(INITIAL_DOC_TABLE_SIZE);
  sp->suffix = NULL;
  sp->suffixMask = (t_fieldMask)0;
  sp->keysDict = NULL;
  sp->timeout = 0;
  sp->isTimerSet = false;
  sp->timerId = 0;

  sp->scanner = NULL;
  sp->scan_in_progress = false;
  RS_AtomicBoolStoreRelaxed(&sp->scan_failed_OOM, false);
  sp->scan_failed_OOM_scanned_keys = 0;
  sp->diskSpec = NULL;
  sp->pendingDiskRdbState = NULL;
  sp->diskRegistered = false;
  sp->resume_bg_indexing = false;
  sp->monitorDocumentExpiration = RSGlobalConfig.monitorExpiration;
  sp->monitorFieldExpiration = RSGlobalConfig.monitorExpiration &&
                               RedisModule_HashFieldMinExpire != NULL;
  sp->used_dialects = 0;

  memset(&sp->stats, 0, sizeof(sp->stats));
  sp->stats.indexError = IndexError_Init();

  sp->fieldIdToIndex = array_new(t_fieldIndex, 0);
  sp->missing.fields = array_new(t_fieldIndex, 0);
  sp->terms = NewTrie(NULL, Trie_Sort_Lex);

  IndexSpec_InitLock(sp);
  // First, initialise fields IndexError for every field
  // In the RDB flow if some fields are not loaded correctly, we will free the spec and attempt to cleanup all the fields.
  for (t_fieldIndex i = 0; i < sp->numFields; i++) {
    initializeFieldSpec(sp->fields + i, i);
  }
}

IndexSpec *NewIndexSpec(const HiddenString *name) {
  IndexSpec *sp = rm_calloc(1, sizeof(IndexSpec));
  initializeIndexSpec(sp, name, INDEX_DEFAULT_FLAGS, 0);
  sp->stopwords = DefaultStopWordList();
  return sp;
}

// Assuming the spec is properly locked before calling this function.
FieldSpec *IndexSpec_CreateField(IndexSpec *sp, const char *name, const char *path) {
  FieldSpec* fields = sp->fields;
  fields = rm_realloc(fields, sizeof(*fields) * (sp->numFields + 1));
  RS_LOG_ASSERT_FMT(fields, "Failed to allocate memory for %d fields", sp->numFields + 1);
  sp->fields = fields;
  FieldSpec *fs = sp->fields + sp->numFields;
  memset(fs, 0, sizeof(*fs));
  initializeFieldSpec(fs, sp->numFields);
  ++sp->numFields;
  fs->fieldName = NewHiddenString(name, strlen(name), true);
  fs->fieldPath = (path) ? NewHiddenString(path, strlen(path), true) : fs->fieldName;
  fs->ftId = RS_INVALID_FIELD_ID;
  fs->ftWeight = 1.0;
  fs->sortIdx = -1;
  fs->tagOpts.tagFlags = TAG_FIELD_DEFAULT_FLAGS;
  RS_LOG_ASSERT((sp->rule), "index w/o a rule?");
  switch (sp->rule->type) {
    case DocumentType_Hash:
      fs->tagOpts.tagSep = TAG_FIELD_DEFAULT_HASH_SEP;
      break;
    case DocumentType_Json:
      fs->compiledPath = japi->pathParseNoErrorMsg(HiddenString_GetUnsafe(fs->fieldPath, NULL));
      fs->tagOpts.tagSep = TAG_FIELD_DEFAULT_JSON_SEP;
      break;
    case DocumentType_Unsupported:
      RS_ABORT("shouldn't get here");
      break;
  }
  return fs;
}

void InvIndFreeCb(void *privdata, void *val) {
  InvertedIndex *idx = val;
  InvertedIndex_Free(idx);
}

dictType invIdxDictType = {
  .hashFunction = CharBuf_HashFunction,
  .keyDup = CharBuf_KeyDup,
  .valDup = NULL, // Taking and owning the InvertedIndex pointer
  .keyCompare = CharBuf_KeyCompare,
  .keyDestructor = CharBuf_KeyDestructor,
  .valDestructor = InvIndFreeCb,
};

dictType missingFieldDictType = {
        .hashFunction = hiddenNameHashFunction,
        .keyDup = hiddenNameKeyDup,
        .valDup = NULL,
        .keyCompare = hiddenNameKeyCompare,
        .keyDestructor = hiddenNameKeyDestructor,
        .valDestructor = InvIndFreeCb,
};

// Only used on new specs so it's thread safe
void IndexSpec_MakeKeyless(IndexSpec *sp) {
  sp->keysDict = dictCreate(&invIdxDictType, NULL);
  sp->missing.indexes = dictCreate(&missingFieldDictType, NULL);
}

/* Start the garbage collection loop on the index spec. The GC removes garbage data left on the
 * index after removing documents */
// Only used on new specs so it's thread safe
void IndexSpec_StartGC(StrongRef global, IndexSpec *sp, GCPolicy gcPolicy) {
  RS_LOG_ASSERT(!sp->gc, "GC already exists");
  // we will not create a gc thread on temporary index
  if (RSGlobalConfig.gcConfigParams.enableGC && !(sp->flags & Index_Temporary)) {
    sp->gc = GCContext_CreateGC(global, gcPolicy);
    GCContext_Start(sp->gc);
    if (gcPolicy == GCPolicy_Disk) {
      // The disk GC does not collect from the deleted set either.
      DocTable_StopTrackingDeleted(&sp->docs);
    }

    const char* name = IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog);
    RedisModule_Log(RSDummyContext, "verbose", "Starting GC for %s", name);
    RedisModule_Log(RSDummyContext, "debug", "Starting GC %p for %s", sp->gc, name);
  } else {
    // No cycle will ever prune what it records.
    DocTable_StopTrackingDeleted(&sp->docs);
  }
}

// given a field mask with one bit lit, it returns its offset
int bit(t_fieldMask id) {
  for (int i = 0; i < sizeof(t_fieldMask) * 8; i++) {
    if (((id >> i) & 1) == 1) {
      return i;
    }
  }
  return 0;
}

///////////////////////////////////////////////////////////////////////////////////////////////

// Backwards compat version of load for rdbs with version < 8
static int FieldSpec_RdbLoadCompat8(RedisModuleIO *rdb, FieldSpec *f, int encver) {
  char* name = NULL;
  size_t len = 0;
  LoadStringBufferAlloc_IOErrors(rdb, name, &len, true, goto fail);
  f->fieldName = NewHiddenString(name, len, false);
  // These encodings predate field paths; a field without one uses its name, as elsewhere.
  f->fieldPath = f->fieldName;
  // the old versions encoded the bit id of the field directly
  // we convert that to a power of 2
  if (encver < INDEX_MIN_WIDESCHEMA_VERSION) {
    f->ftId = bit(LoadUnsigned_IOError(rdb, goto fail));
  } else {
    // the new version encodes just the power of 2 of the bit
    f->ftId = LoadUnsigned_IOError(rdb, goto fail);
  }
  f->types = LoadUnsigned_IOError(rdb, goto fail);
  f->ftWeight = LoadDouble_IOError(rdb, goto fail);
  f->tagOpts.tagFlags = TAG_FIELD_DEFAULT_FLAGS;
  f->tagOpts.tagSep = TAG_FIELD_DEFAULT_HASH_SEP;
  if (encver >= 4) {
    f->options = LoadUnsigned_IOError(rdb, goto fail);
    f->sortIdx = LoadSigned_IOError(rdb, goto fail);
  }
  return REDISMODULE_OK;

fail:
  return REDISMODULE_ERR;
}

static void FieldSpec_RdbSave(RedisModuleIO *rdb, FieldSpec *f, int contextFlags,
                              bool saveTagDictionary, bool takeLocks) {
  HiddenString_SaveToRdb(f->fieldName, rdb);
  if (HiddenString_Compare(f->fieldPath, f->fieldName) != 0) {
    RedisModule_SaveUnsigned(rdb, 1);
    HiddenString_SaveToRdb(f->fieldPath, rdb);
  } else {
    RedisModule_SaveUnsigned(rdb, 0);
  }
  RedisModule_SaveUnsigned(rdb, f->types);
  RedisModule_SaveUnsigned(rdb, f->options);
  RedisModule_SaveSigned(rdb, f->sortIdx);
  // Save text specific options
  if (FIELD_IS(f, INDEXFLD_T_FULLTEXT) || (f->options & FieldSpec_Dynamic)) {
    RedisModule_SaveUnsigned(rdb, f->ftId);
    RedisModule_SaveDouble(rdb, f->ftWeight);
  }
  if (FIELD_IS(f, INDEXFLD_T_TAG) || (f->options & FieldSpec_Dynamic)) {
    RedisModule_SaveUnsigned(rdb, f->tagOpts.tagFlags);
    RedisModule_SaveStringBuffer(rdb, &f->tagOpts.tagSep, 1);
  }
  if (FIELD_IS(f, INDEXFLD_T_VECTOR)) {
    RedisModule_SaveUnsigned(rdb, f->vectorOpts.expBlobSize);
    VecSim_RdbSave(rdb, &f->vectorOpts.vecSimParams);
    // RERANK applies to HNSW (TIERED+HNSWLIB) only — BF/SVS streams stay
    // unchanged. The byte is written for every HNSW field regardless of disk
    // mode so the config survives RDB save/load uniformly.
    if (f->vectorOpts.vecSimParams.algo == VecSimAlgo_TIERED &&
        f->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams->algo == VecSimAlgo_HNSWLIB) {
      RedisModule_SaveUnsigned(rdb, f->vectorOpts.diskCtx.rerank ? 1 : 0);
    }
    // Disk-backed vector fields ride their in-memory state inline with the field's RDB encoding so the
    // load path can deserialize it directly into an unbound VecSimIndex and
    // bind storage later. Only emit the payload during SST
    // replication saves — regular RDB save does not include disk state.
    const bool storeDiskRdbData = contextFlags & REDISMODULE_CTX_FLAGS_SST_RDB;
    if (storeDiskRdbData) {
      RS_ASSERT(SearchDisk_IsEnabled());
      RS_ASSERT(f->vectorOpts.diskCtx.storage);

      const bool vecSimWithData =
          f->vectorOpts.vecSimIndex &&
          SearchDisk_VectorIndexHasData(f->vectorOpts.vecSimIndex, takeLocks);
      RedisModule_SaveUnsigned(rdb, vecSimWithData ? 1 : 0);
      if (vecSimWithData) {
        bool ok = SearchDisk_SaveVectorIndexToRDB(f->vectorOpts.vecSimIndex, rdb, takeLocks);
        RS_LOG_ASSERT_ALWAYS(ok, "Failed to stream vector index to RDB");
      }
    }
  }
  if (FIELD_IS(f, INDEXFLD_T_GEOMETRY) || (f->options & FieldSpec_Dynamic)) {
    RedisModule_SaveUnsigned(rdb, f->geometryOpts.geometryCoords);
  }
  if (saveTagDictionary && FIELD_IS(f, INDEXFLD_T_TAG)) {
    TagIndex_RdbSave(rdb, TagIndex_Open(f));
  }
  // Only the attributes: the posting lists are rebuilt from the keyspace on load.
  if (FIELD_IS(f, INDEXFLD_T_SPARSE_VECTOR)) {
    RedisModule_SaveUnsigned(rdb, f->sparseVecOpts.dim);
    RedisModule_SaveUnsigned(rdb, f->sparseVecOpts.metric);
  }
  // Only the definition: the records' tree and dictionaries are rebuilt from the keyspace on load.
  if (FIELD_IS(f, INDEXFLD_T_COMPOSITE)) {
    const CompositeDef *def = f->compositeOpts.def;
    RedisModule_SaveUnsigned(rdb, COMPOSITE_RDB_FORMAT);
    RedisModule_SaveUnsigned(rdb, def->numAttributes);
    for (uint8_t i = 0; i < def->numAttributes; i++) {
      const CompositeAttribute *attr = &def->attributes[i];
      RedisModule_SaveStringBuffer(rdb, attr->name, strlen(attr->name) + 1);
      // The KEY attribute has no path; the empty string stands for it.
      const char *path = attr->isKey ? "" : attr->path;
      RedisModule_SaveStringBuffer(rdb, path, strlen(path) + 1);
      RedisModule_SaveUnsigned(rdb, attr->type);
      RedisModule_SaveUnsigned(rdb, attr->caseSensitive);
      RedisModule_SaveUnsigned(rdb, attr->isKey);
    }
  }
  // Only the definition: the routing levels and terminals are rebuilt from the keyspace on load.
  if (FIELD_IS(f, INDEXFLD_T_NESTED)) {
    RedisModule_SaveUnsigned(rdb, NESTED_RDB_FORMAT);
    RedisModule_SaveUnsigned(rdb, f->nestedOpts.def->numSubFields);
    for (uint8_t i = 0; i < f->nestedOpts.def->numSubFields; i++) {
      const NestedSubField *sub = &f->nestedOpts.def->subFields[i];
      RedisModule_SaveStringBuffer(rdb, sub->name, strlen(sub->name) + 1);
      RedisModule_SaveStringBuffer(rdb, sub->path, strlen(sub->path) + 1);
      RedisModule_SaveUnsigned(rdb, sub->type);
      RedisModule_SaveUnsigned(rdb, sub->caseSensitive);
      RedisModule_SaveUnsigned(rdb, sub->maxCardinality);
      RedisModule_SaveUnsigned(rdb, sub->hasRange);
      RedisModule_SaveDouble(rdb, sub->rangeMin);
      RedisModule_SaveDouble(rdb, sub->rangeMax);
    }
    RedisModule_SaveUnsigned(rdb, f->nestedOpts.def->numLevels);
    for (uint8_t i = 0; i < f->nestedOpts.def->numLevels; i++) {
      RedisModule_SaveUnsigned(rdb, f->nestedOpts.def->levels[i]);
    }
  }
}

/* Load one string written with its NUL terminator, as an `rm_malloc`ed copy, or NULL on error. */
static char *loadFieldDefString(RedisModuleIO *rdb) {
  size_t len = 0;
  char *buf = RedisModule_LoadStringBuffer(rdb, &len);
  if (RedisModule_IsIOError(rdb) || !buf) {
    return NULL;
  }
  // Exactly one NUL, at the end: an embedded one would silently cut the string.
  char *copy = (len > 0 && buf[len - 1] == '\0' && strlen(buf) == len - 1) ? rm_strdup(buf) : NULL;
  RedisModule_Free(buf);
  return copy;
}

/* Load the definition `FieldSpec_RdbSave` writes for a COMPOSITE field, check it, and rebuild its
 * index. Its attribute paths are compiled later, with the field's own path. */
static int loadCompositeField(RedisModuleIO *rdb, FieldSpec *f) {
  uint64_t format = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
  uint64_t numAttributes = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
  if (format != COMPOSITE_RDB_FORMAT || numAttributes == 0 ||
      numAttributes > COMPOSITE_MAX_ATTRIBUTES) {
    RedisModule_LogIOError(rdb, "warning", "Invalid COMPOSITE field: format %llu, %llu attributes",
                           (unsigned long long)format, (unsigned long long)numAttributes);
    return REDISMODULE_ERR;
  }
  CompositeDef *def = f->compositeOpts.def;
  for (uint64_t i = 0; i < numAttributes; i++) {
    CompositeAttribute *attr = &def->attributes[i];
    def->numAttributes = i + 1;
    attr->name = loadFieldDefString(rdb);
    char *path = loadFieldDefString(rdb);
    if (!attr->name || !path) {
      rm_free(path);
      RedisModule_LogIOError(rdb, "warning", "Invalid COMPOSITE attribute name or path");
      return REDISMODULE_ERR;
    }
    uint64_t type = LoadUnsigned_IOError(rdb, rm_free(path); return REDISMODULE_ERR);
    attr->caseSensitive = LoadUnsigned_IOError(rdb, rm_free(path); return REDISMODULE_ERR) != 0;
    attr->isKey = LoadUnsigned_IOError(rdb, rm_free(path); return REDISMODULE_ERR) != 0;
    if (attr->isKey) {
      rm_free(path);
    } else {
      attr->path = path;
    }
    def->keyed |= attr->isKey;
    // Checked by CompositeDef_Validate once it is whole; stored as the loaded value until then.
    attr->type = (FieldType)type;
  }
  char err[256];
  // The same rules FT.CREATE applies: an RDB, or a RESTORE payload, is not trusted further.
  if (!CompositeDef_Validate(def, err, sizeof(err))) {
    RedisModule_LogIOError(rdb, "warning", "Invalid COMPOSITE field: %s", err);
    return REDISMODULE_ERR;
  }
  if (!FieldSpec_BuildCompositeIndex(f, err, sizeof(err))) {
    RedisModule_LogIOError(rdb, "warning", "Invalid COMPOSITE field: %s", err);
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

/* Load the definition `FieldSpec_RdbSave` writes for a NESTED field, check it, and rebuild its
 * index. Its sub-field paths are compiled later, with the field's own path. */
static int loadNestedField(RedisModuleIO *rdb, FieldSpec *f) {
  uint64_t format = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
  uint64_t numSubFields = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
  if (format != NESTED_RDB_FORMAT || numSubFields == 0 || numSubFields > NESTED_MAX_SUBFIELDS) {
    RedisModule_LogIOError(rdb, "warning", "Invalid COMPOUND field: format %llu, %llu sub-fields",
                           (unsigned long long)format, (unsigned long long)numSubFields);
    return REDISMODULE_ERR;
  }
  for (uint64_t i = 0; i < numSubFields; i++) {
    NestedSubField *sub = &f->nestedOpts.def->subFields[i];
    f->nestedOpts.def->numSubFields = i + 1;
    sub->name = loadFieldDefString(rdb);
    sub->path = loadFieldDefString(rdb);
    if (!sub->name || !sub->path) {
      RedisModule_LogIOError(rdb, "warning", "Invalid COMPOUND sub-field name or path");
      return REDISMODULE_ERR;
    }
    uint64_t type = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
    if (type != INDEXFLD_T_TAG && type != INDEXFLD_T_NUMERIC) {
      RedisModule_LogIOError(rdb, "warning", "Invalid COMPOUND sub-field type %llu",
                             (unsigned long long)type);
      return REDISMODULE_ERR;
    }
    sub->type = (FieldType)type;
    sub->caseSensitive = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR) != 0;
    sub->maxCardinality = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
    sub->hasRange = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR) != 0;
    sub->rangeMin = LoadDouble_IOError(rdb, return REDISMODULE_ERR);
    sub->rangeMax = LoadDouble_IOError(rdb, return REDISMODULE_ERR);
  }
  uint64_t numLevels = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
  if (numLevels < 2 || numLevels != numSubFields) {
    RedisModule_LogIOError(rdb, "warning", "Invalid COMPOUND level count %llu",
                           (unsigned long long)numLevels);
    return REDISMODULE_ERR;
  }
  bool used[NESTED_MAX_SUBFIELDS] = {0};
  for (uint64_t i = 0; i < numLevels; i++) {
    uint64_t level = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
    if (level >= numSubFields || used[level]) {
      RedisModule_LogIOError(rdb, "warning", "Invalid COMPOUND level %llu",
                             (unsigned long long)level);
      return REDISMODULE_ERR;
    }
    used[level] = true;
    f->nestedOpts.def->levels[i] = level;
    f->nestedOpts.def->numLevels = i + 1;
  }
  char err[256];
  // The same rules FT.CREATE applies: an RDB, or a RESTORE payload, is not trusted further.
  if (!NestedDef_Validate(f->nestedOpts.def, err, sizeof(err))) {
    RedisModule_LogIOError(rdb, "warning", "Invalid COMPOUND field: %s", err);
    return REDISMODULE_ERR;
  }
  NestedDef_MarkKey(f->nestedOpts.def);
  if (!FieldSpec_BuildNestedIndex(f, err, sizeof(err))) {
    RedisModule_LogIOError(rdb, "warning", "Invalid COMPOUND field: %s", err);
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

static const FieldType fieldTypeMap[] = {[IDXFLD_LEGACY_FULLTEXT] = INDEXFLD_T_FULLTEXT,
                                         [IDXFLD_LEGACY_NUMERIC] = INDEXFLD_T_NUMERIC,
                                         [IDXFLD_LEGACY_GEO] = INDEXFLD_T_GEO,
                                         [IDXFLD_LEGACY_TAG] = INDEXFLD_T_TAG};
                                         // CHECKED: Not related to new data types - legacy code

static int FieldSpec_RdbLoad(RedisModuleIO *rdb, FieldSpec *f, StrongRef sp_ref, int encver,
                             bool useSst, bool loadTagDictionary) {

  f->ftId = RS_INVALID_FIELD_ID;
  // Fall back to legacy encoding if needed
  if (encver < INDEX_MIN_TAGFIELD_VERSION) {
    return FieldSpec_RdbLoadCompat8(rdb, f, encver);
  }

  char* name = NULL;
  size_t len = 0;
  uint64_t types = 0;
  LoadStringBufferAlloc_IOErrors(rdb, name, &len, true, goto fail);
  if (memchr(name, '\0', len)) {
    rm_free(name);
    goto fail;
  }
  f->fieldName = NewHiddenString(name, len, false);
  f->fieldPath = f->fieldName;
  if (encver >= INDEX_JSON_VERSION) {
    if (LoadUnsigned_IOError(rdb, goto fail) == 1) {
      LoadStringBufferAlloc_IOErrors(rdb, name, &len, true, goto fail);
      if (memchr(name, '\0', len)) {
        rm_free(name);
        goto fail;
      }
      f->fieldPath = NewHiddenString(name, len, false);
    }
  }

  types = LoadUnsigned_IOError(rdb, goto fail);
  if (encver < INDEX_MIN_MULTITYPE_VERSION && types > IDXFLD_LEGACY_MAX) {
    goto fail;
  }
  // COMPOSITE and COMPOUND each share the union with the other types' options, so combined with any
  // of them the loaders below would write one type's options over the other's.
  if (types & INDEXFLD_T_COMPOSITE) {
    if (types != INDEXFLD_T_COMPOSITE) {
      RedisModule_LogIOError(rdb, "warning", "COMPOSITE field combined with types %llu",
                             (unsigned long long)types);
      goto fail;
    }
    f->types = 0;
    FieldSpec_InitComposite(f);
  } else if (types & INDEXFLD_T_NESTED) {
    if (types != INDEXFLD_T_NESTED) {
      RedisModule_LogIOError(rdb, "warning", "COMPOUND field combined with types %llu",
                             (unsigned long long)types);
      goto fail;
    }
    f->types = 0;
    FieldSpec_InitNested(f);
  } else {
    f->types = types;
  }
  f->options = LoadUnsigned_IOError(rdb, goto fail);
  f->sortIdx = LoadSigned_IOError(rdb, goto fail);
  if (FIELD_IS(f, INDEXFLD_T_COMPOSITE) && (f->options & FieldSpec_Dynamic)) {
    RedisModule_LogIOError(rdb, "warning", "COMPOSITE field marked dynamic");
    goto fail;
  }
  if (FIELD_IS(f, INDEXFLD_T_NESTED) && (f->options & FieldSpec_Dynamic)) {
    RedisModule_LogIOError(rdb, "warning", "COMPOUND field marked dynamic");
    goto fail;
  }

  if (encver < INDEX_MIN_MULTITYPE_VERSION) {
    f->types = fieldTypeMap[f->types];
  }

  // Load text specific options
  if (FIELD_IS(f, INDEXFLD_T_FULLTEXT) || (f->options & FieldSpec_Dynamic)) {
    f->ftId = LoadUnsigned_IOError(rdb, goto fail);
    f->ftWeight = LoadDouble_IOError(rdb, goto fail);
  }
  // Load tag specific options
  if (FIELD_IS(f, INDEXFLD_T_TAG) || (f->options & FieldSpec_Dynamic)) {
    f->tagOpts.tagFlags = LoadUnsigned_IOError(rdb, goto fail);
    // Load the separator
    size_t l;
    char *s = LoadStringBuffer_IOError(rdb, &l, goto fail);
    RS_LOG_ASSERT(l == 1, "buffer length should be 1");
    f->tagOpts.tagSep = *s;
    RedisModule_Free(s);
  }
  // Load vector specific options
  if (encver >= INDEX_VECSIM_VERSION && FIELD_IS(f, INDEXFLD_T_VECTOR)) {
    if (encver >= INDEX_VECSIM_2_VERSION) {
      f->vectorOpts.expBlobSize = LoadUnsigned_IOError(rdb, goto fail);
    }
    if (encver >= INDEX_HNSW_QUANT_VERSION) {
      if (VecSim_RdbLoad_v5(rdb, &f->vectorOpts.vecSimParams, sp_ref,
                            HiddenString_GetUnsafe(f->fieldName, NULL)) != REDISMODULE_OK) {
        goto fail;
      }
    } else if (encver >= INDEX_VECSIM_SVS_VAMANA_VERSION) {
      if (VecSim_RdbLoad_v4(rdb, &f->vectorOpts.vecSimParams, sp_ref, HiddenString_GetUnsafe(f->fieldName, NULL)) != REDISMODULE_OK) {
        goto fail;
      }
    } else if (encver >= INDEX_VECSIM_TIERED_VERSION) {
      if (VecSim_RdbLoad_v3(rdb, &f->vectorOpts.vecSimParams, sp_ref, HiddenString_GetUnsafe(f->fieldName, NULL)) != REDISMODULE_OK) {
        goto fail;
      }
    } else {
      if (encver >= INDEX_VECSIM_MULTI_VERSION) {
        if (VecSim_RdbLoad_v2(rdb, &f->vectorOpts.vecSimParams) != REDISMODULE_OK) {
          goto fail;
        }
      } else {
        if (VecSim_RdbLoad(rdb, &f->vectorOpts.vecSimParams) != REDISMODULE_OK) {
          goto fail;
        }
      }
      // If we're loading an old (< INDEX_VECSIM_TIERED_VERSION) rdb, we need to convert an HNSW
      // index to a tiered index.
      VecSimLogCtx *logCtx = rm_new(VecSimLogCtx);
      logCtx->index_field_name = HiddenString_GetUnsafe(f->fieldName, NULL);
      f->vectorOpts.vecSimParams.logCtx = logCtx;
      if (f->vectorOpts.vecSimParams.algo == VecSimAlgo_HNSWLIB) {
        VecSimParams hnswParams = f->vectorOpts.vecSimParams;

        f->vectorOpts.vecSimParams.algo = VecSimAlgo_TIERED;
        VecSim_TieredParams_Init(&f->vectorOpts.vecSimParams.algoParams.tieredParams, sp_ref);
        f->vectorOpts.vecSimParams.algoParams.tieredParams.specificParams.tieredHnswParams.swapJobThreshold = 0;
        memcpy(f->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams, &hnswParams, sizeof(VecSimParams));
      }
    }
    // Calculate blob size limitation on lower encvers.
    if (encver < INDEX_VECSIM_2_VERSION) {
      switch (f->vectorOpts.vecSimParams.algo) {
      case VecSimAlgo_HNSWLIB:
        f->vectorOpts.expBlobSize = f->vectorOpts.vecSimParams.algoParams.hnswParams.dim * VecSimType_sizeof(f->vectorOpts.vecSimParams.algoParams.hnswParams.type);
        break;
      case VecSimAlgo_BF:
        f->vectorOpts.expBlobSize = f->vectorOpts.vecSimParams.algoParams.bfParams.dim * VecSimType_sizeof(f->vectorOpts.vecSimParams.algoParams.bfParams.type);
        break;
      case VecSimAlgo_TIERED:
        if (f->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams->algo == VecSimAlgo_HNSWLIB) {
          f->vectorOpts.expBlobSize = f->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams.dim * VecSimType_sizeof(f->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams.type);
        } else if (f->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams->algo == VecSimAlgo_SVS) {
          goto fail;  // svs is not supported in old encvers
        }
        break;
      case VecSimAlgo_SVS:
        goto fail;  // svs is not supported in old encvers
      }
    }
    // RERANK byte was added in INDEX_VECTOR_RERANK_VERSION for every
    // TIERED+HNSWLIB field. Older RDBs and non-HNSW fields default to TRUE.
    if (encver >= INDEX_VECTOR_RERANK_VERSION &&
        f->vectorOpts.vecSimParams.algo == VecSimAlgo_TIERED &&
        f->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams->algo == VecSimAlgo_HNSWLIB) {
      f->vectorOpts.diskCtx.rerank = LoadUnsigned_IOError(rdb, goto fail) != 0;
    } else {
      f->vectorOpts.diskCtx.rerank = true;
    }
    // Disk-backed vector field's in-memory state rides inline with the
    // field's RDB encoding. We deserialize directly into a freshly-created
    // unbound VecSimIndex. The resulting handle is stored on
    // vectorOpts.vecSimIndex immediately; IndexSpec_SSTRdbOpenAndApply
    // binds storage to it.
    //
    if (useSst) {
      RS_ASSERT(SearchDisk_IsEnabled());
      RS_ASSERT(encver >= INDEX_DISK_VERSION);
      const bool vecSimWithData = LoadUnsigned_IOError(rdb, goto fail) != 0;
      if (vecSimWithData) {
        // Populate diskCtx.indexName early so cleanup uses the disk free
        // path. storage is NULL until IndexSpec_SSTRdbOpenAndApply runs
        // PopulateVectorDiskParams (which frees and reallocates indexName
        // before binding storage). diskCtx.rerank was already set above
        // from the persisted byte.
        size_t nameLen = 0;
        const char *namePtr = HiddenString_GetUnsafe(f->fieldName, &nameLen);
        f->vectorOpts.diskCtx.storage = NULL;
        f->vectorOpts.diskCtx.indexName = rm_strndup(namePtr, nameLen);
        f->vectorOpts.diskCtx.indexNameLen = nameLen;

        VecSimParamsDisk paramsDisk = {
            .indexParams = &f->vectorOpts.vecSimParams,
            .diskContext = &f->vectorOpts.diskCtx,
        };
        f->vectorOpts.vecSimIndex = (VecSimIndex *)SearchDisk_CreateUnboundVectorIndex(&paramsDisk);
        if (!f->vectorOpts.vecSimIndex) {
          RedisModule_Log(RSDummyContext, "warning",
                          "Failed to create unbound vector index for RDB load");
          goto fail;
        }
        if (!SearchDisk_LoadVectorIndexFromRDB(f->vectorOpts.vecSimIndex , rdb)) {
          // vecSimIndex (with diskCtx.indexName set) will be torn down by
          // FieldSpec_Cleanup via the disk free path on the abort flow.
          goto fail;
        }
      }
    }
  }

  // Load geometry specific options
  if (FIELD_IS(f, INDEXFLD_T_GEOMETRY) || (f->options & FieldSpec_Dynamic)) {
    if (encver >= INDEX_GEOMETRY_VERSION) {
      uint64_t coords = LoadUnsigned_IOError(rdb, goto fail);
      if (coords >= GEOMETRY_COORDS__NUM) {
        RedisModule_LogIOError(rdb, "warning", "Invalid geometry coordinate system %llu",
                               (unsigned long long)coords);
        goto fail;
      }
      f->geometryOpts.geometryCoords = (GEOMETRY_COORDS)coords;
    } else {
      // In RedisSearch RC (2.8.1 - 2.8.3) we supported default coordinate system which was not written to RDB
      f->geometryOpts.geometryCoords = GEOMETRY_COORDS_Cartesian;
    }
  }
  if (loadTagDictionary && FIELD_IS(f, INDEXFLD_T_TAG)) {
    f->tagOpts.tagIndex = TagIndex_RdbLoad(rdb, f->index, FieldSpec_HasSuffixTrie(f));
    if (!f->tagOpts.tagIndex) goto fail;
  }

  // Load sparse vector attributes.
  if (FIELD_IS(f, INDEXFLD_T_SPARSE_VECTOR)) {
    // No build writes the type bit at an older encoding, so this fires only on a corrupt or
    // foreign file. Rejecting it here beats reading attributes that were never written.
    if (encver < INDEX_SPARSE_VECTOR_VERSION) {
      RedisModule_LogIOError(rdb, "warning", "Sparse vector field in encoding version %d", encver);
      goto fail;
    }
    uint64_t dim = LoadUnsigned_IOError(rdb, goto fail);
    uint64_t metric = LoadUnsigned_IOError(rdb, goto fail);
    if (dim == 0 || dim > (1ULL << 32) ||
        (metric != SparseMetric_InnerProduct && metric != SparseMetric_Cosine)) {
      RedisModule_LogIOError(rdb, "warning",
                             "Invalid sparse vector attributes: dim %llu, metric %llu",
                             (unsigned long long)dim, (unsigned long long)metric);
      goto fail;
    }
    f->sparseVecOpts.dim = dim;
    f->sparseVecOpts.metric = (SparseMetric)metric;
    f->sparseVecOpts.sparseVecIndex = NULL;
  }

  if (FIELD_IS(f, INDEXFLD_T_COMPOSITE)) {
    if (encver < INDEX_COMPOSITE_VERSION) {
      RedisModule_LogIOError(rdb, "warning", "COMPOSITE field in encoding version %d", encver);
      goto fail;
    }
    if (loadCompositeField(rdb, f) != REDISMODULE_OK) goto fail;
  }

  if (FIELD_IS(f, INDEXFLD_T_NESTED)) {
    if (encver < INDEX_NESTED_VERSION) {
      RedisModule_LogIOError(rdb, "warning", "COMPOUND field in encoding version %d", encver);
      goto fail;
    }
    if (loadNestedField(rdb, f) != REDISMODULE_OK) goto fail;
  }

  return REDISMODULE_OK;

fail:
  return REDISMODULE_ERR;
}

static void IndexScoringStats_RdbLoad(RedisModuleIO *rdb, ScoringIndexStats *stats, int encver) {
  stats->numDocuments = RedisModule_LoadUnsigned(rdb);
  stats->numTerms = RedisModule_LoadUnsigned(rdb);
  if (encver >= INDEX_DISK_VERSION) {
    stats->totalDocsLen = RedisModule_LoadUnsigned(rdb);
  } else {
    stats->totalDocsLen = 0;
  }
}

static void IndexScoringStats_RdbSave(RedisModuleIO *rdb, ScoringIndexStats *stats) {
  RedisModule_SaveUnsigned(rdb, stats->numDocuments);
  RedisModule_SaveUnsigned(rdb, stats->numTerms);
  RedisModule_SaveUnsigned(rdb, stats->totalDocsLen);
}

static void IndexStats_RdbLoad(RedisModuleIO *rdb, IndexStats *stats, int encver) {
  IndexScoringStats_RdbLoad(rdb, &stats->scoring, encver);
  stats->numRecords = RedisModule_LoadUnsigned(rdb);
  stats->invertedSize = RedisModule_LoadUnsigned(rdb);
  RedisModule_LoadUnsigned(rdb); // Consume `invertedCap`
  RedisModule_LoadUnsigned(rdb); // Consume `skipIndexesSize`
  RedisModule_LoadUnsigned(rdb); // Consume `scoreIndexesSize`
  stats->offsetVecsSize = RedisModule_LoadUnsigned(rdb);
  stats->offsetVecRecords = RedisModule_LoadUnsigned(rdb);
  stats->termsSize = RedisModule_LoadUnsigned(rdb);
}

///////////////////////////////////////////////////////////////////////////////////////////////


//---------------------------------------------------------------------------------------------

void IndexSpec_AddToInfo(RedisModuleInfoCtx *ctx, IndexSpec *sp, bool obfuscate, bool skip_unsafe_ops,
                         bool globalScanActive) {
  const char* indexName = IndexSpec_FormatName(sp, obfuscate);
  RedisModule_InfoAddSection(ctx, indexName);

  // Index flags
  if (sp->flags & ~(Index_StoreFreqs | Index_StoreFieldFlags | Index_StoreTermOffsets | Index_StoreByteOffsets) || sp->flags & Index_WideSchema) {
    RedisModule_InfoBeginDictField(ctx, "index_options");
    if (!(sp->flags & (Index_StoreFreqs)))
      RedisModule_InfoAddFieldCString(ctx, SPEC_NOFREQS_STR, "ON");
    if (!(sp->flags & (Index_StoreFieldFlags)))
      RedisModule_InfoAddFieldCString(ctx, SPEC_NOFIELDS_STR, "ON");
    if (!(sp->flags & (Index_StoreTermOffsets | Index_StoreByteOffsets)))
      RedisModule_InfoAddFieldCString(ctx, SPEC_NOOFFSETS_STR, "ON");
    if (!(sp->flags & (Index_StoreByteOffsets)))
      RedisModule_InfoAddFieldCString(ctx, SPEC_NOHL_STR, "ON");
    if (sp->flags & Index_WideSchema)
      RedisModule_InfoAddFieldCString(ctx, SPEC_SCHEMA_EXPANDABLE_STR, "ON");
    RedisModule_InfoEndDictField(ctx);
  }

  // Index definition
  RedisModule_InfoBeginDictField(ctx, "index_definition");
  SchemaRule *rule = sp->rule;
  RedisModule_InfoAddFieldCString(ctx, "type", (char*)DocumentType_ToString(rule->type));
  if (rule->filter_exp_str) {
    const char *filter = HiddenString_GetUnsafe(rule->filter_exp_str, NULL);
    if (obfuscate) {
      RedisModule_InfoAddFieldCString(ctx, "filter", Obfuscate_Text(filter));
    } else {
      RedisModule_InfoAddFieldCString(ctx, "filter", filter);
    }
  }
  if (rule->lang_default)
    RedisModule_InfoAddFieldCString(ctx, "default_language", (char*)RSLanguage_ToString(rule->lang_default));
  if (rule->lang_field)
    RedisModule_InfoAddFieldCString(ctx, "language_field", rule->lang_field);
  if (rule->score_default)
    RedisModule_InfoAddFieldDouble(ctx, "default_score", rule->score_default);
  if (rule->score_field)
    RedisModule_InfoAddFieldCString(ctx, "score_field", rule->score_field);
  if (rule->payload_field)
    RedisModule_InfoAddFieldCString(ctx, "payload_field", rule->payload_field);
  // Prefixes
  int num_prefixes = array_len(rule->prefixes);
  if (num_prefixes && !skip_unsafe_ops) {
    const char *first_prefix = HiddenUnicodeString_GetUnsafe(rule->prefixes[0], NULL);
    if (first_prefix && first_prefix[0] != '\0') {
      // Skip when unsafe operations should be avoided (e.g., in signal handler) due to memory allocations
      arrayof(char) prefixes = array_new(char, 512);
      for (int i = 0; i < num_prefixes; ++i) {
        const char *prefix = HiddenUnicodeString_GetUnsafe(rule->prefixes[i], NULL);
        const char *prefix_to_use = obfuscate ? Obfuscate_Prefix(prefix) : prefix;
        prefixes = array_ensure_append_1(prefixes, "\"");
        prefixes = array_ensure_append_n(prefixes, prefix_to_use, strlen(prefix_to_use));
        prefixes = array_ensure_append_n(prefixes, "\",", 2);
      }
      prefixes[array_len(prefixes)-1] = '\0';
      RedisModule_InfoAddFieldCString(ctx, "prefixes", prefixes);
      array_free(prefixes);
    }
  }
  RedisModule_InfoEndDictField(ctx);

  // Attributes
  for (int i = 0; i < sp->numFields; i++) {
    const FieldSpec *fs = sp->fields + i;
    char title[28];
    snprintf(title, sizeof(title), "%s_%d", "field", (i+1));
    RedisModule_InfoBeginDictField(ctx, title);

    // if we can't perform allocation then use a local buffer to format the field name
    if (skip_unsafe_ops) {
      char path[MAX_OBFUSCATED_PATH_NAME];
      char name[MAX_OBFUSCATED_FIELD_NAME];
      Obfuscate_FieldPath(fs->index, path);
      Obfuscate_Field(fs->index, name);
      RedisModule_InfoAddFieldCString(ctx, "identifier", path);
      RedisModule_InfoAddFieldCString(ctx, "attribute", name);
    } else {
      const char *path = FieldSpec_FormatPath(fs, obfuscate);
      const char *name = FieldSpec_FormatName(fs, obfuscate);
      RedisModule_InfoAddFieldCString(ctx, "identifier", path);
      RedisModule_InfoAddFieldCString(ctx, "attribute", name);
      rm_free((void*)path);
      rm_free((void*)name);
    }

    if (fs->options & FieldSpec_Dynamic)
      RedisModule_InfoAddFieldCString(ctx, "type", "<DYNAMIC>");
    else
      RedisModule_InfoAddFieldCString(ctx, "type", (char*)FieldSpec_GetTypeNames(INDEXTYPE_TO_POS(fs->types)));

    if (FIELD_IS(fs, INDEXFLD_T_FULLTEXT))
      RedisModule_InfoAddFieldDouble(ctx,  SPEC_WEIGHT_STR, fs->ftWeight);
    if (FIELD_IS(fs, INDEXFLD_T_TAG)) {
      char buf[4];
      snprintf(buf, sizeof(buf), "\"%c\"", fs->tagOpts.tagSep);
      RedisModule_InfoAddFieldCString(ctx, SPEC_TAG_SEPARATOR_STR, buf);
    }
    if (FieldSpec_IsSortable(fs))
      RedisModule_InfoAddFieldCString(ctx, SPEC_SORTABLE_STR, "ON");
    if (FieldSpec_IsNoStem(fs))
      RedisModule_InfoAddFieldCString(ctx, SPEC_NOSTEM_STR, "ON");
    if (!FieldSpec_IsIndexable(fs))
      RedisModule_InfoAddFieldCString(ctx, SPEC_NOINDEX_STR, "ON");

    RedisModule_InfoEndDictField(ctx);
  }

  // More properties
  RedisModule_InfoAddFieldLongLong(ctx, "number_of_docs", sp->stats.scoring.numDocuments);

  const bool isDisk = sp->diskSpec != NULL;
  size_t num_records = isDisk ? SearchDisk_GetNumRecords(sp->diskSpec) : sp->stats.numRecords;
  size_t inverted_size = isDisk ? SearchDisk_GetInvertedIndexTotalMemory(sp->diskSpec) :
    sp->stats.invertedSize;
  size_t doc_table_size = isDisk ? SearchDisk_GetDocTableTotalMemory(sp->diskSpec) :
    sp->docs.memsize;
  if (!isDisk && !skip_unsafe_ops) {
    // A crash can interrupt a change to the deleted set; inspecting it would reenter Rust.
    doc_table_size += DocTable_DeletedDocsMemoryUsage(&sp->docs);
  }

  RedisModule_InfoBeginDictField(ctx, "index_properties");
  RedisModule_InfoAddFieldULongLong(ctx, "max_doc_id", sp->docs.maxDocId);
  RedisModule_InfoAddFieldLongLong(ctx, "num_terms", sp->stats.scoring.numTerms);
  RedisModule_InfoAddFieldLongLong(ctx, "num_records", num_records);
  RedisModule_InfoEndDictField(ctx);

  RedisModule_InfoBeginDictField(ctx, "index_properties_in_mb");
  RedisModule_InfoAddFieldDouble(ctx, "inverted_size", inverted_size / (float)0x100000);
  if (!skip_unsafe_ops) {
    // Skip when unsafe - calls dictFetchValue which can trigger dict rehashing with rm_free
    RedisModule_InfoAddFieldDouble(ctx, "vector_index_size", IndexSpec_VectorIndexesSize(sp) / (float)0x100000);
  }
  RedisModule_InfoAddFieldDouble(ctx, "offset_vectors_size", sp->stats.offsetVecsSize / (float)0x100000);
  RedisModule_InfoAddFieldDouble(ctx, "doc_table_size", doc_table_size / (float)0x100000);
  RedisModule_InfoAddFieldDouble(ctx, "sortable_values_size", sp->docs.sortablesSize / (float)0x100000);
  if (!skip_unsafe_ops) {
    // A crash can interrupt a map mutation; inspecting its allocation would reenter Rust.
    RedisModule_InfoAddFieldDouble(ctx, "key_table_size", DocTable_KeyMapMemoryUsage(&sp->docs) / (float)0x100000);
    // Skip when unsafe - tag overhead calls dictFetchValue which can trigger dict rehashing with rm_free
    RedisModule_InfoAddFieldDouble(ctx, "tag_overhead_size_mb", IndexSpec_collect_tags_overhead(sp) / (float)0x100000);
    RedisModule_InfoAddFieldDouble(ctx, "text_overhead_size_mb", IndexSpec_collect_text_overhead(sp) / (float)0x100000);
    RedisModule_InfoAddFieldDouble(ctx, "total_index_memory_sz_mb", IndexSpec_TotalMemUsage(sp, 0, 0, 0) / (float)0x100000);
  }
  RedisModule_InfoEndDictField(ctx);

  RedisModule_InfoAddFieldULongLong(ctx, "total_inverted_index_blocks", sp->stats.totalInvertedIndexBlocks);

  RedisModule_InfoBeginDictField(ctx, "index_properties_averages");
  RedisModule_InfoAddFieldDouble(ctx, "records_per_doc_avg",(float)num_records / (float)sp->stats.scoring.numDocuments);
  double bytes_per_record_avg = num_records ?
    (float)inverted_size / (float)num_records : NAN;
  RedisModule_InfoAddFieldDouble(ctx, "bytes_per_record_avg", bytes_per_record_avg);
  // Disk indexes don't track offset record counts/sizes; report NaN so the
  // metrics aren't misread as meaningful zeros.
  size_t offset_vec_records = isDisk ? 0 : sp->stats.offsetVecRecords;
  size_t offset_vecs_size = isDisk ? 0 : sp->stats.offsetVecsSize;
  double offsets_per_term_avg = (isDisk || !num_records) ? NAN :
    (float)offset_vec_records / (float)num_records;
  double offset_bits_per_record_avg = (isDisk || !offset_vec_records) ? NAN :
    (float)CHAR_BIT * (float)offset_vecs_size / (float)offset_vec_records;
  RedisModule_InfoAddFieldDouble(ctx, "offsets_per_term_avg", offsets_per_term_avg);
  RedisModule_InfoAddFieldDouble(ctx, "offset_bits_per_record_avg", offset_bits_per_record_avg);
  RedisModule_InfoEndDictField(ctx);

  RedisModule_InfoBeginDictField(ctx, "index_failures");
  RedisModule_InfoAddFieldLongLong(ctx, "hash_indexing_failures", sp->stats.indexError.error_count);
  RedisModule_InfoAddFieldLongLong(ctx, "indexing", globalScanActive || sp->scan_in_progress);
  RedisModule_InfoEndDictField(ctx);

  // Garbage collector - safe to call, just reads struct fields
  if (sp->gc) {
    GCContext_RenderStatsForInfo(sp->gc, ctx);
  }

  // Cursor stats - safe to call, uses trylock and won't deadlock
  Cursors_RenderStatsForInfo(&g_CursorsList, &g_CursorsListCoord, sp, ctx);

  // Stop words
  if (!skip_unsafe_ops && (sp->flags & Index_HasCustomStopwords)) {
    // Skip when unsafe operations should be avoided - AddStopWordsListToInfo allocates memory
    AddStopWordsListToInfo(ctx, sp->stopwords);
  }
}


///////////////////////////////////////////////////////////////////////////////////////////////

// Point a disk-backed vector field's diskCtx at the open sp->diskSpec.
static void IndexSpec_PopulateVectorDiskParams(IndexSpec *sp, FieldSpec *fs) {
  // Only HNSW indexes support disk mode (tiered with HNSW primary)
  VecSimParams *params = &fs->vectorOpts.vecSimParams;
  RS_ASSERT(params->algo == VecSimAlgo_TIERED);

  VecSimParams *primaryParams = params->algoParams.tieredParams.primaryIndexParams;
  RS_ASSERT(primaryParams && primaryParams->algo == VecSimAlgo_HNSWLIB);

  size_t nameLen;
  const char *namePtr = HiddenString_GetUnsafe(fs->fieldName, &nameLen);

  // Free any existing indexName to avoid memory leak
  if (fs->vectorOpts.diskCtx.indexName) {
    rm_free((void *)fs->vectorOpts.diskCtx.indexName);
  }

  // Preserve rerank set by parseVectorField or FieldSpec_RdbLoad — runtime
  // fields below are repopulated from the freshly opened disk handle.
  const bool rerank = fs->vectorOpts.diskCtx.rerank;
  fs->vectorOpts.diskCtx = (VecSimDiskContext){
      .storage = sp->diskSpec,
      .indexName = rm_strndup(namePtr, nameLen),
      .indexNameLen = nameLen,
      // The disk storage layer keys this field's data by the value it finds
      // here, so it has to stay stable for the life of the index.
      .userData = fs->index,
      .rerank = rerank,
  };
}

// Point each field's in-memory handle (vector diskCtx, TAG disk index) at the
// storage the disk layer opened for it. Call after every sp->diskSpec open.
static void IndexSpec_BindFieldsStorage(IndexSpec *sp) {
  RS_ASSERT(sp->diskSpec);
  for (size_t i = 0; i < sp->numFields; ++i) {
    FieldSpec *fs = sp->fields + i;
    if (FIELD_IS(fs, INDEXFLD_T_VECTOR)) {
      IndexSpec_PopulateVectorDiskParams(sp, fs);
    }
    if (FIELD_IS(fs, INDEXFLD_T_TAG)) {
      TagIndex_Ensure(fs, sp->diskSpec, FieldSpec_HasSuffixTrie(fs));
    }
  }
  IndexSpec_RefreshSpecCache(sp);
}

// Opens sp->diskSpec from
// the pending RDB state, eagerly materializes each disk-backed VecSimIndex,
// and replays the in-memory blob stashed on the matching FieldSpec.
//
// Returns true on success (sp->diskSpec is set and ready to register).
// Returns false if SearchDisk_OpenIndexWithRdbState fails, if a field's
// storage cannot be opened, or if any disk-backed vector field cannot be
// eagerly created. Note that the
// state (sp->pendingDiskRdbState) is consumed by SearchDisk_OpenIndexWithRdbState
// on both success and failure — we null the pointer here unconditionally.
// On the failure path, sp->diskSpec (if already created) is closed by the
// spec destructor; any unapplied per-field blobs and partially-created
// vecSimIndexes are released by FieldSpec_Cleanup when the spec is freed.
bool IndexSpec_SSTRdbOpenAndApply(RedisModuleCtx *ctx, IndexSpec *sp) {
  // The disk layer consumes pendingDiskRdbState by ownership: max_doc_id and
  // deleted_ids are moved into the spec. Per-field vector in-memory state was
  // already deserialized into an unbound VecSimIndex by FieldSpec_RdbLoad and
  // written directly to fs->vectorOpts.vecSimIndex; the loop below either
  // binds SpeedB storage to those handles or, for fields that were empty at
  // save time, falls back to the eager construction path.
  sp->diskSpec = SearchDisk_OpenIndexWithRdbState(ctx, sp->specName, sp->obfuscatedName, sp->rule->type, sp->pendingDiskRdbState, sp);
  sp->pendingDiskRdbState = NULL;  // consumed regardless of result
  if (!sp->diskSpec) {
    return false;
  }

  IndexSpec_BindFieldsStorage(sp);

  // Materialize each disk-backed VecSimIndex up front so the HNSW graph
  // metadata + SQ8 vectors are available to readers immediately after RDB
  // load completes. Two paths:
  //   - vecSimIndex already set: FieldSpec_RdbLoad deserialized the
  //     in-memory state into an unbound index; bind storage in place.
  //   - vecSimIndex NULL: the save side flagged the VecSim as empty;
  //     fall back to today's eager construction.
  for (int i = 0; i < sp->numFields; i++) {
    FieldSpec *fs = &sp->fields[i];
    if (!FIELD_IS(fs, INDEXFLD_T_VECTOR)) continue;
    RS_ASSERT(fs->vectorOpts.diskCtx.storage);

    if (fs->vectorOpts.vecSimIndex) {
      VecSimParamsDisk paramsDisk = {
          .indexParams = &fs->vectorOpts.vecSimParams,
          .diskContext = &fs->vectorOpts.diskCtx,
      };
      if (!SearchDisk_BindVectorIndexStorage(ctx, sp->diskSpec,
                                             fs->vectorOpts.vecSimIndex,
                                             &paramsDisk)) {
        RedisModule_Log(RSDummyContext, "warning",
                        "Failed to bind storage to vector index for field %u; aborting spec load",
                        fs->index);
        return false;
      }
    } else if (!openVectorIndex(ctx, fs, CREATE_INDEX)) {
      // openVectorIndex assigns the result to fs->vectorOpts.vecSimIndex; we
      // only need to check for failure here.
      RedisModule_Log(RSDummyContext, "warning",
                      "Failed to eagerly create disk vector index for field %u during RDB load; aborting spec load",
                      fs->index);
      return false;
    }
  }

  return true;
}

// A new top-level schema-defining member saved here must be mirrored in
// schemaFingerprint.
void IndexSpec_RdbSave(RedisModuleIO *rdb, IndexSpec *sp, int contextFlags) {
  // When saving disk-backed state from the main process, acquire the spec
  // read lock before serializing field state that background workers can mutate.
  // The same lock guards the spec-level disk metadata below.
  // In a forked child the memory is a snapshot and no lock is needed.
  const bool storeDiskRdbData = contextFlags & REDISMODULE_CTX_FLAGS_SST_RDB;
  const bool saveDiskSpec = sp->diskSpec && storeDiskRdbData;
  const bool inMainProcess = !(contextFlags & REDISMODULE_CTX_FLAGS_IS_CHILD);
  const bool needLock = saveDiskSpec && inMainProcess;
  RedisModuleCtx *ctx = RedisModule_GetContextFromIO(rdb);
  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, sp);
  if (needLock) {
    IndexSpec_LockRead(sctx.spec);
  }

  // Save the name plus the null terminator
  HiddenString_SaveToRdb(sp->specName, rdb);
  RedisModule_SaveUnsigned(rdb, (uint64_t)sp->flags);
  RedisModule_SaveUnsigned(rdb, sp->numFields);
  for (int i = 0; i < sp->numFields; i++) {
    FieldSpec_RdbSave(rdb, &sp->fields[i], contextFlags, saveDiskSpec, needLock);
  }

  SchemaRule_RdbSave(sp->rule, rdb);

  // If we have custom stopwords, save them
  if (sp->flags & Index_HasCustomStopwords) {
    StopWordList_RdbSave(rdb, sp->stopwords);
  }

  if (sp->flags & Index_HasSmap) {
    SynonymMap_RdbSave(rdb, sp->smap);
  }

  RedisModule_SaveUnsigned(rdb, sp->timeout);

  if (sp->aliases) {
    RedisModule_SaveUnsigned(rdb, array_len(sp->aliases));
    for (size_t ii = 0; ii < array_len(sp->aliases); ++ii) {
      HiddenString_SaveToRdb(sp->aliases[ii], rdb);
    }
  } else {
    RedisModule_SaveUnsigned(rdb, 0);
  }

  // Disk index
  // Check if we are using SST files with this RDB. If so, we save the disk-related
  // RAM-based data-structures to the RDB. Both save and load paths go through
  // IndexSpecRdbState as the single source of truth for serialization format:
  //
  // We assume symmetry w.r.t this context flag. I.e., If it is not set, we
  // assume it was not set in when the RDB will be loaded as well
  if (saveDiskSpec) {
    RedisModule_SaveUnsigned(rdb, sp->specId);
    // Persist whether the source node was mid background-indexing, so the
    // loading node (replica / hot-restart) can restart the async scan and
    // finish a partially populated index. A scan actively in progress or a
    // previous scan that failed on OOM both leave the index incomplete.
    // See Indexes_FinishSSTReplication.
    RedisModule_SaveUnsigned(
        rdb, (uint64_t)(sp->scan_in_progress || RS_AtomicBoolLoadRelaxed(&sp->scan_failed_OOM)));
    IndexScoringStats_RdbSave(rdb, &sp->stats.scoring);
    TrieType_GenericSave(rdb, sp->terms, false, true);
    SearchDisk_IndexSpecRdbSave(rdb, sp->diskSpec);
  }

  if (needLock) {
    IndexSpec_Unlock(sctx.spec);
  }
}

static void IndexSpec_NormalizeStorageFlagsOnLoad(IndexFlags *flags) {
  if ((*flags & Index_WideSchema) && !(*flags & Index_StoreFieldFlags)) {
    *flags &= ~Index_WideSchema;
    RedisModule_Log(RSDummyContext, "warning", "Ignoring %s because %s is set",
                    SPEC_SCHEMA_EXPANDABLE_STR, SPEC_NOFIELDS_STR);
  }
}

void IndexSpec_RdbLoadDiscard(StrongRef spec_ref) {
  // SchemaRule_RdbLoad and the alias loop publish the spec in the global prefix
  // trie and alias table as non-owning copies of spec_ref. Unregister before the
  // last reference goes, or the next matching write dereferences a freed spec.
  SchemaPrefixes_RemoveSpec(spec_ref);
  IndexSpec_ClearAliases(spec_ref);
  StrongRef_Release(spec_ref);
}

// RDB stores path strings, so recreate runtime handles after the rule identifies JSON fields.
static void compileLoadedJsonPaths(IndexSpec *sp) {
  for (size_t i = 0; i < sp->numFields; ++i) {
    FieldSpec *fs = &sp->fields[i];
    fs->compiledPath = japi->pathParseNoErrorMsg(HiddenString_GetUnsafe(fs->fieldPath, NULL));
    // An attribute path that no longer parses leaves that attribute uncompiled, and documents with
    // the field fail to index, as a field whose own path does not parse does.
    if (FIELD_IS(fs, INDEXFLD_T_COMPOSITE)) {
      FieldSpec_CompileCompositePaths(fs);
    }
    // A sub-field path that no longer parses leaves that sub-field uncompiled, and documents with
    // the field fail to index, as a field whose own path does not parse does.
    if (FIELD_IS(fs, INDEXFLD_T_NESTED)) {
      FieldSpec_CompileNestedPaths(fs);
    }
  }
}

IndexSpec *IndexSpec_RdbLoad(RedisModuleIO *rdb, int encver, bool useSst, QueryError *status) {
  IndexSpec *sp = NULL;
  StrongRef spec_ref = {0};
  IndexFlags flags = 0;
  int16_t numFields = 0;
  uint64_t numFields_u64 = 0;
  size_t narr = 0;
  char *rawName = NULL;
  size_t len = 0;
  HiddenString* specName = NULL;
  RedisModuleCtx* ctx = RedisModule_GetContextFromIO(rdb);
  bool loadDiskSpec = false;
  bool loadTagDictionaries = false;

  rawName = LoadStringBuffer_IOError(rdb, NULL, goto cleanup_no_index);
  len = strlen(rawName);
  specName = NewHiddenString(rawName, len, true);
  RedisModule_Free(rawName);

  flags = (IndexFlags)LoadUnsigned_IOError(rdb, goto cleanup_name);
  if (flags & Index_StoreNumeric) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid index storage flags");
    goto cleanup_name;
  }
  if (encver < INDEX_MIN_NOFREQ_VERSION) {
    flags |= Index_StoreFreqs;
  }
  IndexSpec_NormalizeStorageFlagsOnLoad(&flags);
  numFields_u64 = LoadUnsigned_IOError(rdb, goto cleanup_name);

  if (unlikely(numFields_u64 > SPEC_MAX_FIELDS)) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT,
                           "RDB Load: Schema is limited to %d fields",
                           SPEC_MAX_FIELDS);
    goto cleanup_name;
  }

  // Allocate only once the spec can be fully initialised: IndexSpec_Free relies
  // on the IndexError members that initializeIndexSpec sets up.
  sp = rm_calloc(1, sizeof(IndexSpec));
  spec_ref = StrongRef_New(sp, (RefManager_Free)IndexSpec_Free);
  sp->own_ref = spec_ref;
  initializeIndexSpec(sp, specName, flags, numFields_u64);

  IndexSpec_MakeKeyless(sp);
  RedisModule_Log(RSDummyContext, "notice", useSst ? "Loading RDB for IndexSpec with SST flag": "Loading RDB for IndexSpec without SST flag");
  loadDiskSpec = isSpecOnDisk(sp) && useSst;
  loadTagDictionaries = loadDiskSpec && encver >= INDEX_SST_TAG_VALUES_VERSION;
  for (int i = 0; i < sp->numFields; i++) {
    FieldSpec *fs = sp->fields + i;
    if (FieldSpec_RdbLoad(rdb, fs, spec_ref, encver, useSst, loadTagDictionaries) !=
        REDISMODULE_OK) {
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Failed to load index field", " %d", i);
      goto cleanup;
    }
    if (loadDiskSpec && FIELD_IS(fs, INDEXFLD_T_TAG) && !loadTagDictionaries) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                          "SST RDB is missing the TAG dictionary for a disk index");
      goto cleanup;
    }
    if (fs->ftId != RS_INVALID_FIELD_ID) {
      // Prefer not to rely on the ordering of fields in the RDB file
      *array_ensure_at(&sp->fieldIdToIndex, fs->ftId, t_fieldIndex) = fs->index;
    }
    if (FieldSpec_IsSortable(fs)) {
      sp->numSortableFields++;
    }
    IndexSpec_TrackIndexMissingField(sp, fs);
    IndexSpec_EnsureSuffixForField(sp, fs);
  }
  // After loading all the fields, we can build the spec cache
  sp->spcache = IndexSpec_BuildSpecCache(sp);

  if (SchemaRule_RdbLoad(spec_ref, rdb, encver, status) != REDISMODULE_OK) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Failed to load schema rule");
    goto cleanup;
  }
  if (isSpecJson(sp)) {
    compileLoadedJsonPaths(sp);
  }
  // The cache was built before the rule loaded; fill in its rule names.
  IndexSpecCache_CopyRuleFields(sp->spcache, sp->rule);

  if (sp->flags & Index_HasCustomStopwords) {
    sp->stopwords = StopWordList_RdbLoad(rdb, encver);
    if (sp->stopwords == NULL)
      goto cleanup;
  } else {
    sp->stopwords = DefaultStopWordList();
  }

  if (sp->flags & Index_HasSmap) {
    sp->smap = SynonymMap_RdbLoad(rdb, encver);
    if (sp->smap == NULL)
      goto cleanup;
  }

  sp->timeout = LoadUnsigned_IOError(rdb, goto cleanup);

  narr = LoadUnsigned_IOError(rdb, goto cleanup);
  for (size_t ii = 0; ii < narr; ++ii) {
    // Aux data replayed from several source shards loads the same index repeatedly, and each
    // repeat finds its aliases already registered, so this error path is routine.
    QueryError _status = QueryError_Default();
    char *s = LoadStringBuffer_IOError(rdb, NULL, goto cleanup);
    HiddenString* alias = NewHiddenString(s, strlen(s), false);
    int rc = IndexAlias_Add(alias, spec_ref, 0, &_status);
    HiddenString_Free(alias, false);
    RedisModule_Free(s);
    if (rc != REDISMODULE_OK) {
      RedisModule_Log(RSDummyContext, "notice", "Loading existing alias failed");
    }
    QueryError_ClearError(&_status);
  }

  // NOTE: duplicate detection (a specDict_g read) and the non-SST on-disk index
  // open that depends on it are handled by the registry layer after this returns
  // (see IndexSpec_RdbLoadOpenDisk + the loaders in indexes.c). The SST branch
  // below must run here regardless, since it consumes RDB stream data.
  if (loadDiskSpec) {
    // Load the disk-related index data if we are on disk and the save flow used
    // sst-files. We load it into a temporary in-memory object first, then use it
    // to open the index with the RDB state applied.
    // We must always consume the RDB data to avoid corrupting the stream,
    // even for duplicates. We just won't use it in the duplicate case.
    RS_ASSERT(encver >= INDEX_DISK_VERSION);
    RS_ASSERT(disk_db);
    if (encver >= INDEX_SST_SPEC_ID_VERSION) {
      if (!adoptSavedSpecId(sp, LoadUnsigned_IOError(rdb, goto cleanup))) {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid saved index id");
        goto cleanup;
      }
    } else {
      // Not fatal: the index keeps a fresh id, as before encver 29. The keys' DocIdMeta
      // may then name another index, which a recreated index can still hit if the saving
      // process used its new id, hence the hint to check the count and retry.
      RedisModule_Log(RSDummyContext, "warning",
                      "Index '%s' was loaded from an RDB without its saved index id (encver %d). "
                      "Updates to documents indexed before the load may be counted as new "
                      "documents, and queries that load fields may skip them. To recover, drop "
                      "the index without DD and recreate it. Once it finishes indexing, if "
                      "num_docs is below the number of matching keys, repeat.",
                      IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog), encver);
    }
    // Symmetric with IndexSpec_RdbSave: whether the source node was mid
    // background-indexing. Consumed at Indexes_FinishSSTReplication to restart
    // the async scan and backfill the remaining documents.
    sp->resume_bg_indexing = (bool)LoadUnsigned_IOError(rdb, goto cleanup);
    IndexScoringStats_RdbLoad(rdb, &sp->stats.scoring, encver);
    if (sp->terms) {
      TrieType_Free(sp->terms);
    }
    sp->terms = TrieType_GenericLoad(rdb, false, true, Trie_Sort_Lex);
    if (!sp->terms) {
      goto cleanup;
    }

    // Load disk metadata (max_doc_id, deleted_ids) into the spec. Stashed
    // here directly; consumed at LOADING_ENDED (SST flow) or freed by
    // the spec destructor (duplicate / cleanup / abort).
    sp->pendingDiskRdbState = SearchDisk_LoadRdbToTempObject(rdb);
    if (!sp->pendingDiskRdbState) {
      goto cleanup;
    }
  }

  return sp;

cleanup:
  if (sp->diskSpec) {
    // Idempotent — no-op if the open never registered on this path.
    SearchDisk_CloseIndexOnMainThread(ctx, sp);
  }
  IndexSpec_RdbLoadDiscard(spec_ref);
  goto cleanup_no_index;
cleanup_name:
  // specName is handed to the spec only in initializeIndexSpec.
  HiddenString_Free(specName, true);
cleanup_no_index:
  QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "while reading an index");
  return NULL;
}

// Open the on-disk index for a spec just parsed by IndexSpec_RdbLoad, for the
// non-SST RDB path. No-op for SST loads, memory-only specs, or duplicates -
// `sp->isDuplicate` must already be resolved by the caller (the registry layer).
// Returns REDISMODULE_OK (including the nothing-to-do case) or REDISMODULE_ERR.
int IndexSpec_RdbLoadOpenDisk(RedisModuleCtx *ctx, IndexSpec *sp, bool useSst, QueryError *status) {
  if (isSpecOnDisk(sp) && !useSst && !sp->isDuplicate) {
    // If the regular RDB method is used, just open an Index without any populated data. (Enforce no populated data, restart may come with dirty disk data)
    sp->diskSpec = SearchDisk_OpenIndex(ctx, sp->specName, sp->obfuscatedName, sp->rule->type, true,
                                        sp, status);
    if (!sp->diskSpec) {
      if (!QueryError_HasError(status)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_DISK_CREATION, "Could not open disk index");
      }
      return REDISMODULE_ERR;
    }
    IndexSpec_BindFieldsStorage(sp);
  }
  return REDISMODULE_OK;
}


// The legacy upgrade deletes each spec's key by the name it was saved under, INDEX_SPEC_KEY_FMT in
// db 0. A spec loaded from any other key would stay in the keyspace after the upgrade, holding a
// value that the type's save callback cannot write.
static bool legacySpecKeyIsExpected(RedisModuleIO *rdb, const char *specName) {
  const RedisModuleString *key = RedisModule_GetKeyNameFromIO(rdb);
  if (!key) {
    // Not loaded into the keyspace, so nothing is left behind.
    return true;
  }
  size_t keyLen;
  const char *keyStr = RedisModule_StringPtrLen(key, &keyLen);
  const size_t prefixLen = strlen(INDEX_SPEC_KEY_PREFIX);
  const size_t nameLen = strlen(specName);
  return RedisModule_GetDbIdFromIO(rdb) == 0 && keyLen == prefixLen + nameLen &&
         !memcmp(keyStr, INDEX_SPEC_KEY_PREFIX, prefixLen) &&
         !memcmp(keyStr + prefixLen, specName, nameLen);
}

void *IndexSpec_LegacyRdbLoad(RedisModuleIO *rdb, int encver) {
  if (encver < LEGACY_INDEX_MIN_VERSION || encver > LEGACY_INDEX_MAX_VERSION) {
    return NULL;
  }
  // Upgrading a legacy spec only makes sense while an RDB load is in progress: the upgrade sweep that
  // publishes it runs when the load ends. Outside one - a RESTORE of a legacy payload on a running
  // server, say - refuse, so the caller sees a load failure, which for RESTORE is a command error.
  // The globals alone are not enough: a failed load leaves both allocated.
  if (!g_isLoading || legacySpecRules == NULL || legacySpecDict == NULL) {
    RedisModule_LogIOError(rdb, "warning",
                           "Refusing to load a legacy index outside of an RDB load");
    return NULL;
  }
  RS_LOG_ASSERT(!SearchDisk_IsEnabled(), "Legacy indexes are not supported on disk");
  char *legacyName = RedisModule_LoadStringBuffer(rdb, NULL);
  if (!legacySpecKeyIsExpected(rdb, legacyName)) {
    RedisModule_LogIOError(rdb, "warning",
                           "Refusing a legacy index that is not stored under its index key in db 0");
    RedisModule_Free(legacyName);
    return NULL;
  }

  RedisModuleCtx *ctx = RedisModule_GetContextFromIO(rdb);
  IndexSpec *sp = rm_calloc(1, sizeof(IndexSpec));
  IndexSpec_InitLock(sp);
  StrongRef spec_ref = StrongRef_New(sp, (RefManager_Free)IndexSpec_Free);
  sp->own_ref = spec_ref;

  IndexSpec_MakeKeyless(sp);
  sp->missing.fields = array_new(t_fieldIndex, 0);
  sp->numSortableFields = 0;
  sp->terms = NULL;
  sp->docs = DocTable_New(INITIAL_DOC_TABLE_SIZE);
  // IndexSpec_Free clears it, so it must be valid before the first failed read below.
  sp->stats.indexError = IndexError_Init();

  sp->specName = NewHiddenString(legacyName, strlen(legacyName), true);
  sp->obfuscatedName = IndexSpec_FormatObfuscatedName(sp->specName);
  RedisModule_Free(legacyName);
  sp->flags = (IndexFlags)RedisModule_LoadUnsigned(rdb);
  if (sp->flags & Index_StoreNumeric) {
    RedisModule_LogIOError(rdb, "warning", "RDB Load: Invalid index storage flags");
    StrongRef_Release(spec_ref);
    return NULL;
  }
  if (encver < INDEX_MIN_NOFREQ_VERSION) {
    sp->flags |= Index_StoreFreqs;
  }
  IndexSpec_NormalizeStorageFlagsOnLoad(&sp->flags);

  uint64_t numFields_u64 = RedisModule_LoadUnsigned(rdb);

  if (unlikely(numFields_u64 > SPEC_MAX_FIELDS)) {
    RedisModule_LogIOError(
        rdb, "warning", "RDB Load: Schema is limited to %d fields",
        SPEC_MAX_FIELDS);
    StrongRef_Release(spec_ref);
    return NULL;
  }

  sp->numFields = (uint16_t)numFields_u64;
  sp->fields = rm_calloc(sp->numFields, sizeof(FieldSpec));
  int maxSortIdx = -1;
  for (int i = 0; i < sp->numFields; i++) {
    FieldSpec *fs = sp->fields + i;
    initializeFieldSpec(fs, i);
    if (FieldSpec_RdbLoad(rdb, fs, spec_ref, encver, false, false) != REDISMODULE_OK) {
      StrongRef_Release(spec_ref);
      return NULL;
    }
    if (FieldSpec_IsSortable(fs)) {
      sp->numSortableFields++;
    }
    IndexSpec_TrackIndexMissingField(sp, fs);
  }
  // After loading all the fields, we can build the spec cache
  sp->spcache = IndexSpec_BuildSpecCache(sp);

  IndexStats_RdbLoad(rdb, &sp->stats, encver);

  if (DocTable_LegacyRdbLoad(&sp->docs, rdb, encver) != REDISMODULE_OK) {
    StrongRef_Release(spec_ref);
    return NULL;
  }
  /* For version 3 or up - load the generic trie */
  if (encver >= 3) {
    sp->terms = TrieType_GenericLoad(rdb, false, false, Trie_Sort_Lex);
    if (sp->terms == NULL) {
      StrongRef_Release(spec_ref);
      return NULL;
    }
  } else {
    sp->terms = NewTrie(NULL, Trie_Sort_Lex);
  }

  if (sp->flags & Index_HasCustomStopwords) {
    sp->stopwords = StopWordList_RdbLoad(rdb, encver);
    if (sp->stopwords == NULL) {
      StrongRef_Release(spec_ref);
      return NULL;
    }
  } else {
    sp->stopwords = DefaultStopWordList();
  }

  sp->smap = NULL;
  if (sp->flags & Index_HasSmap) {
    sp->smap = SynonymMap_RdbLoad(rdb, encver);
    if (sp->smap == NULL) {
      StrongRef_Release(spec_ref);
      return NULL;
    }
  }
  if (encver < INDEX_MIN_EXPIRE_VERSION) {
    sp->timeout = -1;
  } else {
    sp->timeout = RedisModule_LoadUnsigned(rdb);
  }

  if (encver >= INDEX_MIN_ALIAS_VERSION) {
    size_t narr = RedisModule_LoadUnsigned(rdb);
    for (size_t ii = 0; ii < narr; ++ii) {
      QueryError status = QueryError_Default();
      size_t dummy;
      char *s = RedisModule_LoadStringBuffer(rdb, &dummy);
      HiddenString* alias = NewHiddenString(s, strlen(s), false);
      int rc = IndexAlias_Add(alias, spec_ref, 0, &status);
      HiddenString_Free(alias, false);
      RedisModule_Free(s);
      RS_ASSERT(rc == REDISMODULE_OK);
      QueryError_ClearError(&status);
    }
  }

  const char *formattedIndexName = IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog);
  SchemaRuleArgs *rule_args = dictFetchValue(legacySpecRules, sp->specName);
  if (!rule_args) {
    RedisModule_LogIOError(rdb, "warning",
                           "Could not find upgrade definition for legacy index '%s'", formattedIndexName);
    IndexSpec_RdbLoadDiscard(spec_ref);
    return NULL;
  }

  QueryError status = QueryError_Default();
  sp->rule = SchemaRule_Create(rule_args, spec_ref, &status);

  dictDelete(legacySpecRules, sp->specName);
  SchemaRuleArgs_Free(rule_args);

  if (!sp->rule) {
    RedisModule_LogIOError(rdb, "warning", "Failed creating rule for legacy index '%s', error='%s'",
                           formattedIndexName, QueryError_GetDisplayableError(&status, RSGlobalConfig.hideUserDataFromLog));
    QueryError_ClearError(&status);
    IndexSpec_RdbLoadDiscard(spec_ref);
    return NULL;
  }
  if (isSpecJson(sp)) {
    compileLoadedJsonPaths(sp);
  }
  // The cache was built before the rule was created; fill in its rule names.
  IndexSpecCache_CopyRuleFields(sp->spcache, sp->rule);

  IndexSpec_StartGC(spec_ref, sp, GCPolicy_Fork);
  // Initialize the spec's cursor-related fields.
  sp->activeCursors = 0;
  sp->activeCoordCursors = 0;

  dictAdd(legacySpecDict, (void*)sp->specName, spec_ref.rm);
  // Subscribe to keyspace notifications
  Initialize_KeyspaceNotifications();
  return spec_ref.rm;
}

void IndexSpec_LegacyRdbSave(RedisModuleIO *rdb, void *value) {
  // we do not save legacy indexes
  return;
}

void IndexSpec_RdbSave_Wrapper(RedisModuleIO *rdb, void *value) {
  RedisModuleCtx *ctx = RedisModule_GetContextFromIO(rdb);
  const int contextFlags = RedisModule_GetContextFlags(ctx);
  IndexSpec_RdbSave(rdb, value, contextFlags);
}

static void fingerprintHiddenString(Sha1Context *hash, const HiddenString *value) {
  Sha1_UpdateU64(hash, value != NULL);
  if (value) {
    size_t len;
    const char *bytes = HiddenString_GetUnsafe(value, &len);
    Sha1_UpdateBuffer(hash, bytes, len);
  }
}

static void fingerprintVectorParams(Sha1Context *hash, const VecSimParams *params) {
  Sha1_UpdateU64(hash, params->algo);
  switch (params->algo) {
    case VecSimAlgo_BF: {
      const BFParams *p = &params->algoParams.bfParams;
      Sha1_UpdateU64(hash, p->type);
      Sha1_UpdateU64(hash, p->dim);
      Sha1_UpdateU64(hash, p->metric);
      Sha1_UpdateU64(hash, p->multi);
      break;
    }
    case VecSimAlgo_TIERED: {
      const TieredIndexParams *p = &params->algoParams.tieredParams;
      RS_ASSERT(p->primaryIndexParams);
      if (p->primaryIndexParams->algo == VecSimAlgo_HNSWLIB) {
        Sha1_UpdateU64(hash, p->specificParams.tieredHnswParams.swapJobThreshold);
        Sha1_UpdateU64(hash, p->specificParams.tieredHnswParams.QuantNormalizationSetSize);
      } else {
        RS_ASSERT(p->primaryIndexParams->algo == VecSimAlgo_SVS);
        Sha1_UpdateU64(hash, p->specificParams.tieredSVSParams.trainingTriggerThreshold);
      }
      fingerprintVectorParams(hash, p->primaryIndexParams);
      break;
    }
    case VecSimAlgo_HNSWLIB: {
      const HNSWParams *p = &params->algoParams.hnswParams;
      Sha1_UpdateU64(hash, p->quantType);
      Sha1_UpdateU64(hash, p->type);
      Sha1_UpdateU64(hash, p->dim);
      Sha1_UpdateU64(hash, p->metric);
      Sha1_UpdateU64(hash, p->multi);
      Sha1_UpdateU64(hash, p->M);
      Sha1_UpdateU64(hash, p->efConstruction);
      Sha1_UpdateU64(hash, p->efRuntime);
      Sha1_UpdateDouble(hash, p->epsilon);
      break;
    }
    case VecSimAlgo_SVS: {
      const SVSParams *p = &params->algoParams.svsParams;
      Sha1_UpdateU64(hash, p->type);
      Sha1_UpdateU64(hash, p->dim);
      Sha1_UpdateU64(hash, p->metric);
      Sha1_UpdateU64(hash, p->multi);
      Sha1_UpdateU64(hash, p->quantBits);
      Sha1_UpdateU64(hash, p->graph_max_degree);
      Sha1_UpdateU64(hash, p->construction_window_size);
      Sha1_UpdateU64(hash, p->leanvec_dim);
      Sha1_UpdateU64(hash, p->search_window_size);
      Sha1_UpdateDouble(hash, p->epsilon);
      break;
    }
  }
}

static void fingerprintField(Sha1Context *hash, const FieldSpec *field, bool isDisk) {
  fingerprintHiddenString(hash, field->fieldName);
  fingerprintHiddenString(hash, field->fieldPath ? field->fieldPath : field->fieldName);
  Sha1_UpdateU64(hash, field->types);
  Sha1_UpdateU64(hash, field->options);
  Sha1_UpdateU64(hash, (uint64_t)(int64_t)field->sortIdx);
  if (FIELD_IS(field, INDEXFLD_T_FULLTEXT) || (field->options & FieldSpec_Dynamic)) {
    Sha1_UpdateU64(hash, field->ftId);
    Sha1_UpdateDouble(hash, field->ftWeight);
  }
  if (FIELD_IS(field, INDEXFLD_T_TAG) || (field->options & FieldSpec_Dynamic)) {
    Sha1_UpdateU64(hash, field->tagOpts.tagFlags);
    Sha1_UpdateU64(hash, (unsigned char)field->tagOpts.tagSep);
  }
  if (FIELD_IS(field, INDEXFLD_T_VECTOR)) {
    Sha1_UpdateU64(hash, field->vectorOpts.expBlobSize);
    fingerprintVectorParams(hash, &field->vectorOpts.vecSimParams);
    if (isDisk && field->vectorOpts.vecSimParams.algo == VecSimAlgo_TIERED &&
        field->vectorOpts.vecSimParams.algoParams.tieredParams.primaryIndexParams->algo ==
            VecSimAlgo_HNSWLIB) {
      Sha1_UpdateU64(hash, field->vectorOpts.diskCtx.rerank);
    }
  }
  if (FIELD_IS(field, INDEXFLD_T_GEOMETRY) || (field->options & FieldSpec_Dynamic)) {
    Sha1_UpdateU64(hash, field->geometryOpts.geometryCoords);
  }
  // Both decide how a query vector is validated and scored, so shards must agree on them.
  if (FIELD_IS(field, INDEXFLD_T_SPARSE_VECTOR)) {
    Sha1_UpdateU64(hash, field->sparseVecOpts.dim);
    Sha1_UpdateU64(hash, field->sparseVecOpts.metric);
  }
  // The attributes and their order decide the key every record is indexed under.
  if (FIELD_IS(field, INDEXFLD_T_COMPOSITE)) {
    const CompositeDef *def = field->compositeOpts.def;
    Sha1_UpdateU64(hash, def->numAttributes);
    for (uint8_t i = 0; i < def->numAttributes; i++) {
      const CompositeAttribute *attr = &def->attributes[i];
      const char *path = attr->isKey ? "" : attr->path;
      Sha1_UpdateU64(hash, strlen(attr->name));
      Sha1_UpdateBuffer(hash, attr->name, strlen(attr->name));
      Sha1_UpdateU64(hash, strlen(path));
      Sha1_UpdateBuffer(hash, path, strlen(path));
      Sha1_UpdateU64(hash, attr->type);
      Sha1_UpdateU64(hash, attr->caseSensitive);
      Sha1_UpdateU64(hash, attr->isKey);
    }
  }
  // The sub-fields and their order decide where every element is indexed.
  if (FIELD_IS(field, INDEXFLD_T_NESTED)) {
    Sha1_UpdateU64(hash, field->nestedOpts.def->numSubFields);
    for (uint8_t i = 0; i < field->nestedOpts.def->numSubFields; i++) {
      const NestedSubField *sub = &field->nestedOpts.def->subFields[i];
      Sha1_UpdateU64(hash, strlen(sub->name));
      Sha1_UpdateBuffer(hash, sub->name, strlen(sub->name));
      Sha1_UpdateU64(hash, strlen(sub->path));
      Sha1_UpdateBuffer(hash, sub->path, strlen(sub->path));
      Sha1_UpdateU64(hash, sub->type);
      Sha1_UpdateU64(hash, sub->caseSensitive);
      Sha1_UpdateU64(hash, sub->maxCardinality);
      Sha1_UpdateU64(hash, sub->hasRange);
      Sha1_UpdateBuffer(hash, (const char *)&sub->rangeMin, sizeof(sub->rangeMin));
      Sha1_UpdateBuffer(hash, (const char *)&sub->rangeMax, sizeof(sub->rangeMax));
    }
    Sha1_UpdateU64(hash, field->nestedOpts.def->numLevels);
    Sha1_UpdateBuffer(hash, (const char *)field->nestedOpts.def->levels,
                      field->nestedOpts.def->numLevels);
  }
}

static void fingerprintRule(Sha1Context *hash, const SchemaRule *rule) {
  Sha1_UpdateU64(hash, rule->type);
  Sha1_UpdateU64(hash, array_len(rule->prefixes));
  for (uint32_t i = 0; i < array_len(rule->prefixes); ++i) {
    size_t len;
    const char *prefix = HiddenUnicodeString_GetUnsafe(rule->prefixes[i], &len);
    Sha1_UpdateBuffer(hash, prefix, len);
  }
  fingerprintHiddenString(hash, rule->filter_exp_str);
  Sha1_UpdateCString(hash, rule->lang_field);
  Sha1_UpdateCString(hash, rule->score_field);
  Sha1_UpdateCString(hash, rule->payload_field);
  Sha1_UpdateDouble(hash, rule->score_default);
  Sha1_UpdateU64(hash, rule->lang_default);
  Sha1_UpdateU64(hash, rule->index_all);
}

// Hash values individually: raw structs contain padding, pointers, and live index state.
static void schemaFingerprint(Sha1Context *hash, const void *value) {
  const IndexSpec *sp = value;
  Sha1_UpdateU64(hash, SCHEMA_FINGERPRINT_VERSION);
  Sha1_UpdateU64(hash, sp->flags & ~Index_HasSmap);
  Sha1_UpdateU64(hash, sp->numFields);
  for (int i = 0; i < sp->numFields; ++i) {
    fingerprintField(hash, &sp->fields[i], sp->diskSpec != NULL);
  }
  fingerprintRule(hash, sp->rule);
  if (sp->flags & Index_HasCustomStopwords) {
    Sha1_UpdateU64(hash, StopWordList_Fingerprint(sp->stopwords));
  }
  Sha1_UpdateU64(hash, sp->smap ? SynonymMap_Fingerprint(sp->smap) : 0);
  if (sp->flags & Index_Temporary) {
    Sha1_UpdateU64(hash, sp->timeout);
  }
}

uint64_t IndexSpec_SchemaFingerprint(const IndexSpec *sp) {
  return Sha1_ComputeValue(schemaFingerprint, sp);
}

/**
 * Convert an IndexSpec to its RDB serialized form, by calling the `IndexSpecType` rdb_save function.
 * Note that the returned RedisModuleString* must be freed by the caller
 * using RedisModule_FreeString
*/
RedisModuleString * IndexSpec_Serialize(IndexSpec *sp) {
  return RedisModule_SaveDataTypeToString(NULL, sp, IndexSpecType);
}

IndexSpec *IndexSpec_Deserialize(const RedisModuleString *serialized, int encver) {
  IndexSpec *sp = RedisModule_LoadDataTypeFromStringEncver(serialized, IndexSpecType, encver);
  if (sp) Initialize_KeyspaceNotifications();
  return sp;
}


int CompareVersions(Version v1, Version v2) {
  if (v1.majorVersion < v2.majorVersion) {
    return -1;
  } else if (v1.majorVersion > v2.majorVersion) {
    return 1;
  }

  if (v1.minorVersion < v2.minorVersion) {
    return -1;
  } else if (v1.minorVersion > v2.minorVersion) {
    return 1;
  }

  if (v1.patchVersion < v2.patchVersion) {
    return -1;
  } else if (v1.patchVersion > v2.patchVersion) {
    return 1;
  }

  return 0;
}


/**
 * Mark each VECTOR or GEOSHAPE field whose value this update may not have touched, so the
 * indexer moves its existing entry onto the new doc-id instead of deleting and re-adding it.
 * GEOSHAPE fields are marked only on an FT.ALTER backfill. `alterAddedFieldsStart` is
 * `RS_INVALID_FIELD_INDEX` except for `IndexSpec_UpdateDocForAlter`.
 */
static void AddDocumentCtx_MarkForRelabel(RSAddDocumentCtx *aCtx, const IndexSpec *spec,
                                          RedisModuleString **changedFields,
                                          size_t numChangedFields,
                                          t_fieldIndex alterAddedFieldsStart) {
  if (!RSGlobalConfig.optimizePartialUpdate) {
    return;
  }
  if (!(spec->flags & (Index_HasVecSim | Index_HasGeometry))) {
    return;
  }

  const Document *doc = aCtx->doc;
  for (size_t ii = 0; ii < doc->numFields; ++ii) {
    const FieldSpec *fs = aCtx->fspecs + ii;
    const FieldType as = doc->fields[ii].indexAs;
    const bool alterGeometry =
        (as & INDEXFLD_T_GEOMETRY) && alterAddedFieldsStart != RS_INVALID_FIELD_INDEX;
    if (!fs->fieldName || !FieldSpec_IsIndexable(fs) ||
        !((as & INDEXFLD_T_VECTOR) || alterGeometry)) {
      continue;
    }
    ChangedFieldInd mark = ChangedFieldInd_Unverified;
    if (alterAddedFieldsStart != RS_INVALID_FIELD_INDEX && fs->index >= alterAddedFieldsStart) {
      // Added by the ALTER, so the old doc-id normally holds no entry to compare or move: insert
      // directly. A write during the scan may have left one there; it is deleted and re-added.
      mark = ChangedFieldInd_VerifiedYes;
    } else if (changedFields) {
      mark = FieldSpec_IsInChangeSet(fs, changedFields, numChangedFields)
                 ? ChangedFieldInd_VerifiedYes  // named in the change set: the value was written
                 : ChangedFieldInd_VerifiedNo;
    }
    if (mark == ChangedFieldInd_VerifiedYes) {
      continue;  // nothing to record: an unmarked field already reads this way
    }
    if (!aCtx->fieldChanges) {
      aCtx->fieldChanges = rm_calloc(spec->numFields, sizeof(*aCtx->fieldChanges));
    }
    aCtx->fieldChanges[fs->index] = mark;
  }
}

static int indexSpecUpdateDoc(IndexSpec *spec, RedisModuleCtx *ctx, RedisModuleString *key,
                              DocumentType type, RedisModuleKey *openKey,
                              RedisModuleString **changedFields, size_t numChangedFields,
                              t_fieldIndex alterAddedFieldsStart) {
  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, spec);

  if (!spec->rule) {
    RedisModule_Log(ctx, "warning", "Index spec '%s': no rule found", IndexSpec_FormatName(spec, RSGlobalConfig.hideUserDataFromLog));
    return REDISMODULE_ERR;
  }

  QueryError status = QueryError_Default();

  if (RS_AtomicBoolLoadRelaxed(&spec->scan_failed_OOM)) {
    QueryError_SetWithoutUserDataFmt(&status, QUERY_ERROR_CODE_INDEX_BG_OOM_FAIL, "Index background scan did not complete due to OOM. New documents will not be indexed.");
    IndexError_AddQueryError(&spec->stats.indexError, &status, key);
    QueryError_ClearError(&status);
    return REDISMODULE_ERR;
  }

  rs_wall_clock startDocTime;
  rs_wall_clock_init(&startDocTime);

  Document doc = {0};
  Document_Init(&doc, key, DEFAULT_SCORE, DEFAULT_LANGUAGE, type);
  // if a key does not exit, is not a hash or has no fields in index schema

  int rv = REDISMODULE_ERR;
  switch (type) {
  case DocumentType_Hash:
    rv = Document_LoadSchemaFieldHash(&doc, &sctx, openKey, &status);
    break;
  case DocumentType_Json:
    rv = Document_LoadSchemaFieldJson(&doc, &sctx, openKey, &status);
    break;
  case DocumentType_Unsupported:
    RS_ABORT("Should receive valid type");
    break;
  }

  if (rv != REDISMODULE_OK) {
    // we already unlocked the spec but we can increase this value atomically
    IndexError_AddQueryError(&spec->stats.indexError, &status, doc.docKey);

    // if a document did not load properly, it is deleted
    // to prevent mismatch of index and hash. Reuse the caller's pinned handle
    // (if any) so a scan-path cleanup does not reopen the key by name — inside
    // the async scan the key is not addressable by name.
    IndexSpec_DeleteDoc(spec, ctx, key, openKey);
    QueryError_ClearError(&status);
    Document_Free(&doc);
    return REDISMODULE_ERR;
  }

  unsigned int numOps = doc.numFields != 0 ? doc.numFields: 1;
  IndexerYieldWhileLoading(ctx, numOps, REDISMODULE_YIELD_FLAG_CLIENTS);
  IndexSpec_LockWrite(sctx.spec);
  IndexSpec_IncrActiveWrites(spec);

  RSAddDocumentCtx *aCtx = NewAddDocumentCtx(spec, &doc, &status);
  aCtx->stateFlags |= ACTX_F_NOFREEDOC;
  // Reuse the caller's open key handle for the DocIdMeta update, if provided.
  aCtx->disk.openKey = openKey;
  AddDocumentCtx_MarkForRelabel(aCtx, spec, changedFields, numChangedFields, alterAddedFieldsStart);
  AddDocumentCtx_Submit(aCtx, &sctx, DOCUMENT_ADD_REPLACE);

  Document_Free(&doc);

  spec->stats.totalIndexTime += rs_wall_clock_elapsed_ns(&startDocTime);
  IndexSpec_DecrActiveWrites(spec);
  IndexSpec_Unlock(sctx.spec);
  return REDISMODULE_OK;
}

int IndexSpec_UpdateDoc(IndexSpec *spec, RedisModuleCtx *ctx, RedisModuleString *key,
                        DocumentType type, RedisModuleKey *openKey,
                        RedisModuleString **changedFields, size_t numChangedFields) {
  return indexSpecUpdateDoc(spec, ctx, key, type, openKey, changedFields, numChangedFields,
                            RS_INVALID_FIELD_INDEX);
}

int IndexSpec_UpdateDocForAlter(IndexSpec *spec, RedisModuleCtx *ctx, RedisModuleString *key,
                                DocumentType type, t_fieldIndex addedFieldsStart) {
  RS_LOG_ASSERT(addedFieldsStart < spec->numFields, "an ALTER adds at least one field");
  return indexSpecUpdateDoc(spec, ctx, key, type, NULL, NULL, 0, addedFieldsStart);
}

// Shared helper: update stats and clean up auxiliary indexes after a document deletion.
// Caller must hold the spec write lock, and notifies the GC itself (see
// IndexSpec_DeleteDocById_Unsafe).
static void indexSpec_OnDocDeleted(IndexSpec *spec, t_docId docId, uint32_t docLen) {
  // Update the stats
  RS_LOG_ASSERT(spec->stats.scoring.totalDocsLen >= docLen, "totalDocsLen is smaller than docLen");
  spec->stats.scoring.totalDocsLen -= docLen;
  RS_LOG_ASSERT(spec->stats.scoring.numDocuments > 0, "numDocuments cannot be negative");
  spec->stats.scoring.numDocuments--;

  IndexSpec_RemoveDocFromMemoryIndexes(spec, docId);
}

void IndexSpec_RemoveDocFromMemoryIndexes(IndexSpec *spec, t_docId docId) {
  // VecSim fields clear deleted data on the fly
  if (spec->flags & Index_HasVecSim) {
    for (int i = 0; i < spec->numFields; ++i) {
      if (spec->fields[i].types == INDEXFLD_T_VECTOR) {
        VecSimIndex *vecsim = openVectorIndex(NULL, spec->fields + i, DONT_CREATE_INDEX);
        if (!vecsim) continue;
        VecSimIndex_DeleteVector(vecsim, docId);
      }
    }
  }

  if (spec->flags & Index_HasGeometry) {
    GeometryIndex_RemoveId(spec, docId);
  }
}

// DocIdMeta access for the delete path. When an already-open, pinned key handle
// is supplied (e.g. from the async scan key callback, where the key is not
// addressable by name), reuse it via the *WithOpenKey variants instead of
// reopening the key by name; otherwise fall back to the name-based variants.
// This mirrors the open-key plumbing on the indexing success path
// (`actxDocIdMetaGet` / `actxDocIdMetaSet`) so both paths treat the same key
// consistently.
static int lookupDocIdMeta(RedisModuleCtx *ctx, RedisModuleString *key,
                           RedisModuleKey *openKey, uint64_t specId, uint64_t *docId,
                           uint32_t *docLen) {
  return openKey ? DocIdMeta_GetEntryWithOpenKey(openKey, specId, docId, docLen)
                 : DocIdMeta_GetEntry(ctx, key, specId, docId, docLen);
}

static int dropDocIdMeta(RedisModuleCtx *ctx, RedisModuleString *key,
                         RedisModuleKey *openKey, uint64_t specId) {
  return openKey ? DocIdMeta_DeleteWithOpenKey(openKey, specId)
                 : DocIdMeta_Delete(ctx, key, specId);
}

// Disk-mode delete. `docLen` is the DocIdMeta length, filled from the row when the metadata
// recorded none; false when nothing was deleted, so nothing is accounted for.
static bool deleteDiskDocument(IndexSpec *spec, const RedisModuleString *key, t_docId docId,
                               uint32_t *docLen) {
  RS_LOG_ASSERT(spec->diskSpec, "disk handle is unexpectedly NULL");
  RS_LOG_ASSERT(key, "the disk delete needs the key to tell a trimmed document from a live one");
  if (*docLen == DOCID_META_DOCLEN_UNKNOWN &&
      !SearchDisk_GetDocumentLength(spec->diskSpec, docId, docLen)) {
    // Stale mapping: the row is gone and was accounted for when it went.
    return false;
  }
  size_t keyLen;
  const char *keyStr = RedisModule_StringPtrLen(key, &keyLen);
  return SearchDisk_DeleteDocumentById(spec->diskSpec, docId, keyStr, keyLen);
}

// Resolve a key -> docId for this spec via DocIdMeta (both modes). 0 if absent.
t_docId IndexSpec_GetDocIdByKeyR(const IndexSpec *sp, RedisModuleCtx *ctx, RedisModuleString *key) {
  uint64_t docId = 0;
  if (DocIdMeta_Get(ctx, key, sp->specId, &docId) != REDISMODULE_OK) {
    return 0;
  }
  return (t_docId)docId;
}

// Borrow the in-memory DMD for a key (memory mode; disk fetches from disk).
// NULL if the key is not indexed.
const RSDocumentMetadata *IndexSpec_BorrowDocByKeyR(IndexSpec *sp, RedisModuleCtx *ctx,
                                                    RedisModuleString *key) {
  t_docId docId = IndexSpec_GetDocIdByKeyR(sp, ctx, key);
  if (docId == 0) {
    return NULL;
  }
  return DocTable_Borrow(&sp->docs, docId);
}

// Logical de-index of a still-existing key that should no longer be indexed
// (filter no longer matches, REPLACE, changed indexed field). Physical key
// removal goes through the DocIdMeta `unlink` callback -> IndexSpec_DeleteDocById.
// Unified across modes: resolve docId via DocIdMeta, delete, drop the mapping.
void IndexSpec_DeleteDoc_Unsafe(IndexSpec *spec, RedisModuleCtx *ctx, RedisModuleString *key,
                                RedisModuleKey *openKey) {
  // Look up the docId and length from the key metadata.
  uint64_t docId = 0;
  uint32_t docLen = DOCID_META_DOCLEN_UNKNOWN;
  if (lookupDocIdMeta(ctx, key, openKey, spec->specId, &docId, &docLen) != REDISMODULE_OK ||
      docId == 0) {
    // Nothing to delete
    return;
  }

  if (SearchDisk_IsEnabled()) {
    if (!deleteDiskDocument(spec, key, docId, &docLen)) {
      // Already removed, or failed to delete
      return;
    }
  } else {
    RSDocumentMetadata *md = DocTable_DeleteById(&spec->docs, (t_docId)docId);
    if (!md) {
      // Nothing to delete
      return;
    }
    docLen = md->docLen;
    DMD_Return(md);
  }

  // Drop the mapping so a surviving-but-de-indexed key isn't left pointing at a
  // deleted docId.
  dropDocIdMeta(ctx, key, openKey, spec->specId);

  indexSpec_OnDocDeleted(spec, docId, docLen);
  if (spec->gc) {
    GCContext_OnDelete(spec->gc);
  }
}

int IndexSpec_DeleteDoc(IndexSpec *spec, RedisModuleCtx *ctx, RedisModuleString *key,
                        RedisModuleKey *openKey) {
  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, spec);

  IndexSpec_IncrActiveWrites(spec);
  IndexSpec_LockWrite(sctx.spec);
  IndexSpec_DeleteDoc_Unsafe(spec, ctx, key, openKey);
  IndexSpec_DecrActiveWrites(spec);
  IndexSpec_Unlock(sctx.spec);

  return REDISMODULE_OK;
}

bool IndexSpec_DeleteDocById_Unsafe(IndexSpec *spec, const RedisModuleString *key, t_docId docId,
                                    uint32_t docLen) {
  if (SearchDisk_IsEnabled()) {
    if (!deleteDiskDocument(spec, key, docId, &docLen)) {
      // Already removed by a slot trim or an earlier delete, or a storage error
      return false;
    }
  } else {
    RSDocumentMetadata *md = DocTable_DeleteById(&spec->docs, docId);
    if (!md) {
      // Document not found in the in-memory table
      return false;
    }
    docLen = md->docLen;
    DMD_Return(md);
  }

  indexSpec_OnDocDeleted(spec, docId, docLen);
  return true;
}

// The de-indexing entry point driven by the DocIdMeta `unlink` callback on physical key removal
// (both modes).
void IndexSpec_DeleteDocById(IndexSpec *spec, const RedisModuleString *key, t_docId docId,
                             uint32_t docLen) {
  IndexSpec_IncrActiveWrites(spec);
  IndexSpec_LockWrite(spec);
  if (IndexSpec_DeleteDocById_Unsafe(spec, key, docId, docLen) && spec->gc) {
    GCContext_OnDelete(spec->gc);
  }
  IndexSpec_DecrActiveWrites(spec);
  IndexSpec_Unlock(spec);
}

///////////////////////////////////////////////////////////////////////////////////////////////













///////////////////////////////////////////////////////////////////////////////////////////////


StrongRef IndexSpecRef_Promote(WeakRef ref) {
  StrongRef strong = WeakRef_Promote(ref);
  IndexSpec *spec = StrongRef_Get(strong);
  if (spec) {
    CurrentThread_SetIndexSpec(strong);
  }
  return strong;
}

void IndexSpecRef_Release(StrongRef ref) {
  CurrentThread_ClearIndexSpec();
  StrongRef_Release(ref);
}

// =============================================================================
// Per-thread spec lock ownership
// =============================================================================

typedef enum {
  SPEC_LOCK_UNSET,
  SPEC_LOCK_READ,
  SPEC_LOCK_WRITE,
} SpecLockState;

// pthread rwlock ownership never follows a request onto another worker.
static _Thread_local struct {
  IndexSpec *spec;
  SpecLockState state;
  bool unlock_suppressed;
} lock_state;

bool IndexSpec_IsLocked(const IndexSpec *sp) {
  return lock_state.spec == sp && lock_state.state != SPEC_LOCK_UNSET;
}

bool IndexSpec_IsReadLocked(const IndexSpec *sp) {
  return lock_state.spec == sp && lock_state.state == SPEC_LOCK_READ;
}

bool IndexSpec_UnlockWillRelease(const IndexSpec *sp) {
  return IndexSpec_IsLocked(sp) && !lock_state.unlock_suppressed;
}

void IndexSpec_AssertLockNotHeld(void) {
  RS_LOG_ASSERT(lock_state.state == SPEC_LOCK_UNSET, "spec lock must not be held");
}

void IndexSpec_LockRead(IndexSpec *sp) {
  RS_ASSERT_ALWAYS(sp && lock_state.state == SPEC_LOCK_UNSET);
  const int rc = pthread_rwlock_rdlock(&sp->rwlock);
  RS_ASSERT_ALWAYS(rc == 0);
  const bool rehashPaused = dictPauseRehashing(sp->keysDict);
  RS_ASSERT_ALWAYS(rehashPaused);
  lock_state.spec = sp;
  lock_state.state = SPEC_LOCK_READ;
}

int IndexSpec_TryLockRead(IndexSpec *sp) {
  RS_ASSERT_ALWAYS(sp && lock_state.state == SPEC_LOCK_UNSET);
  if (pthread_rwlock_tryrdlock(&sp->rwlock) != 0) {
    return REDISMODULE_ERR;
  }
  const bool rehashPaused = dictPauseRehashing(sp->keysDict);
  RS_ASSERT_ALWAYS(rehashPaused);
  lock_state.spec = sp;
  lock_state.state = SPEC_LOCK_READ;
  return REDISMODULE_OK;
}

void IndexSpec_LockWrite(IndexSpec *sp) {
  RS_ASSERT_ALWAYS(sp && lock_state.state == SPEC_LOCK_UNSET);
#ifdef ENABLE_ASSERT
  // Publish before blocking so a worker's sync point can observe a queued writer.
  PendingSpecWriters_Incr();
#endif
  const int rc = pthread_rwlock_wrlock(&sp->rwlock);
  RS_ASSERT_ALWAYS(rc == 0);
#ifdef ENABLE_ASSERT
  PendingSpecWriters_Decr();
#endif
  lock_state.spec = sp;
  lock_state.state = SPEC_LOCK_WRITE;
}

void IndexSpec_SuppressUnlock(IndexSpec *sp) {
  RS_ASSERT_ALWAYS(IndexSpec_IsReadLocked(sp) && !lock_state.unlock_suppressed);
  lock_state.unlock_suppressed = true;
}

void IndexSpec_AllowUnlock(IndexSpec *sp) {
  RS_ASSERT_ALWAYS(IndexSpec_IsReadLocked(sp) && lock_state.unlock_suppressed);
  lock_state.unlock_suppressed = false;
}

void IndexSpec_Unlock(IndexSpec *sp) {
  if (lock_state.state == SPEC_LOCK_UNSET) {
    return;
  }
  RS_ASSERT_ALWAYS(lock_state.spec == sp);
  if (lock_state.unlock_suppressed) {
    return;
  }
  if (lock_state.state == SPEC_LOCK_READ) {
    const bool rehashResumed = dictResumeRehashing(sp->keysDict);
    RS_ASSERT_ALWAYS(rehashResumed);
  }
  const int rc = pthread_rwlock_unlock(&sp->rwlock);
  RS_ASSERT_ALWAYS(rc == 0);
  lock_state.spec = NULL;
  lock_state.state = SPEC_LOCK_UNSET;
}

// Acquire IndexSpec write lock
void IndexSpec_AcquireWriteLock(IndexSpec* sp) {
  IndexSpec_LockWrite(sp);
}

// Release IndexSpec write lock
void IndexSpec_ReleaseWriteLock(IndexSpec* sp) {
  IndexSpec_Unlock(sp);
}


// Update a term's document count in the Serving Trie
// Note: term is NOT null-terminated; term_len specifies the length
// Returns true if the term was completely emptied and deleted from the trie.
bool IndexSpec_DecrementTrieTermCount(IndexSpec* sp, const char* term, size_t term_len,
                                  size_t doc_count_decrement) {
  if (!sp->terms || doc_count_decrement == 0) {
    return false;
  }
  // Decrement the numDocs count for this term in the trie
  // If numDocs reaches 0, the node will be deleted
  TrieDecrResult result = Trie_DecrementNumDocs(sp->terms, term, term_len, doc_count_decrement);
  // Not fatal: a term refused at a full trie node is indexed but was never in the trie, and nothing
  // left in the trie can tell it apart from a term that went missing.
  if (result == TRIE_DECR_NOT_FOUND) {
    RedisModule_Log(RSDummyContext, "warning",
                    "Disk compaction: a term of index '%s' is missing from the terms trie",
                    IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog));
  }
  return result == TRIE_DECR_DELETED;
}

// Update IndexScoringStats based on compaction delta
// Note: num_docs and totalDocsLen are updated at delete time, NOT by GC.
// GC only updates numTerms (when terms become completely empty).
void IndexSpec_DecrementNumTerms(IndexSpec* sp, uint64_t num_terms_removed) {
  if (num_terms_removed == 0) {
    return;
  }

  RS_ASSERT(num_terms_removed <= sp->stats.scoring.numTerms);
  sp->stats.scoring.numTerms -= num_terms_removed;
}
