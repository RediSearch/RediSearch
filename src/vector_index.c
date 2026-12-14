/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "vector_index.h"

#include "info/global_stats.h"

#include <string.h>
// __GLIBC__; glibc-only header
#if __has_include(<features.h>)
#include <features.h>  // IWYU pragma: keep
#endif
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h> // IWYU pragma: keep
#include <strings.h>
#include <time.h>

#include "vecsim/query_results.h"
#include "iterators_ffi.h"
#include "query_param.h"
#include "rdb.h"
#include "util/workers_pool.h"
#include "util/threadpool_api.h"
#include "redis_index.h"
#include "search_disk.h"
#include "config.h"
#include "field.h"
#include "geometry/geometry_types.h"
#include "param.h"
#include "query.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "query_flags.h"
#include "query_request.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "rqe_core.h"
#include "rqe_iterators.h"
#include "search_ctx.h"
#include "search_options.h"
#include "spec.h"
#include "util/arr/arr.h"
#include "util/timeout.h"

#if defined(__x86_64__) && defined(__GLIBC__)
#include <cpuid.h> // IWYU pragma: keep
#define CPUID_AVAILABLE 1
#endif

bool isLVQSupported() {

#if defined(CPUID_AVAILABLE) && BUILD_INTEL_SVS_OPT
  // Check if the machine is Intel based on the CPU vendor.
  unsigned int eax, ebx, ecx, edx;
  char vendor[13];

  // Get vendor string
  __cpuid(0, eax, ebx, ecx, edx);

  // Intel vendor string is "GenuineIntel"
  memcpy(vendor, &ebx, 4);
  memcpy(vendor + 4, &edx, 4);
  memcpy(vendor + 8, &ecx, 4);
  vendor[12] = '\0';

  return strcmp(vendor, "GenuineIntel") == 0;
#endif
  return false; // In which case we know that LVQ not supported.
}
// Contract documented on the declaration in vector_index.h.
// Names for the refusal codes, so a log line reads as the reason rather than as a number.
// A table rather than a switch: the mapping is data, and a `case` per code would leave every
// code a given run does not reach permanently uncovered.
static const char *const relabelCodeNames[] = {
    [VecSimRelabel_OK] = "OK",
    [VecSimRelabel_OldLabelMissing] = "OldLabelMissing",
    [VecSimRelabel_NewLabelTaken] = "NewLabelTaken",
    [VecSimRelabel_SameLabel] = "SameLabel",
    [VecSimRelabel_Unsupported] = "Unsupported",
};

static const char *relabelCodeName(VecSimRelabelCode rc) {
  // Cast before comparing so a negative code wraps into the out-of-range branch rather than
  // indexing behind the table.
  const size_t i = (size_t)rc;
  return i < sizeof(relabelCodeNames) / sizeof(*relabelCodeNames) && relabelCodeNames[i]
             ? relabelCodeNames[i]
             : "unknown";
}

// Test seam, in assert-enabled builds only (ENABLE_ASSERT); see VectorIndex_SetRelabelFnForTests.
#ifdef ENABLE_ASSERT
static VectorIndex_RelabelFn relabelFnForTests = NULL;
void VectorIndex_SetRelabelFnForTests(VectorIndex_RelabelFn fn) {
  relabelFnForTests = fn;
}

static VectorIndex_BasicInfoFn basicInfoFnForTests = NULL;
void VectorIndex_SetBasicInfoFnForTests(VectorIndex_BasicInfoFn fn) {
  basicInfoFnForTests = fn;
}
#endif

bool VectorIndex_RelabelField(VecSimIndex *vecsim, t_docId oldDocId, t_docId newDocId) {
#ifdef ENABLE_ASSERT
  const VecSimRelabelCode rc = relabelFnForTests
                                   ? relabelFnForTests(vecsim, oldDocId, newDocId)
                                   : VecSimIndex_RelabelVector(vecsim, oldDocId, newDocId);
#else
  const VecSimRelabelCode rc = VecSimIndex_RelabelVector(vecsim, oldDocId, newDocId);
#endif
  // `SameLabel` is a success for this caller, not a refusal. Memory mode never hits it
  // (doc-ids are monotonic), but a doc-table that reuses the id on replace would.
  if (rc == VecSimRelabel_OK || rc == VecSimRelabel_SameLabel) {
    FieldsGlobalStats_UpdateFieldDocsRelabeled(INDEXFLD_T_VECTOR, 1);
    return true;
  }

  VecSimIndex_DeleteVector(vecsim, oldDocId);
  // Every refusal is reported, not just the colliding one: a refusal silently costs the
  // caller a delete and a re-add, and until this covered all of them a relabel that never
  // engaged was indistinguishable from one that was never attempted.
  RedisModule_Log(RSDummyContext, rc == VecSimRelabel_NewLabelTaken ? "warning" : "verbose",
                  "Vector relabel %llu -> %llu refused: %s",
                  (unsigned long long)oldDocId, (unsigned long long)newDocId,
                  relabelCodeName(rc));
  return false;
}


VecSimIndex *openVectorIndex(RedisModuleCtx *ctx, FieldSpec *fieldSpec, bool create_if_missing) {
  RS_ASSERT(FIELD_IS(fieldSpec, INDEXFLD_T_VECTOR));
  RS_ASSERT(!create_if_missing || ctx != NULL);

  if (!fieldSpec->vectorOpts.vecSimIndex && create_if_missing) {
    if (fieldSpec->vectorOpts.diskCtx.storage) {
      VecSimParams diskIndexParams = fieldSpec->vectorOpts.vecSimParams;
      TieredIndexParams *tieredParams = &diskIndexParams.algoParams.tieredParams;
      // FieldSpec keeps RAM-shaped tiered parameters for persistence; the disk member differs.
      size_t trainingThreshold =
          tieredParams->specificParams.tieredHnswParams.QuantNormalizationSetSize;
      tieredParams->specificParams.tieredHnswDiskParams.QuantNormalizationSetSize =
          tieredParams->primaryIndexParams->algoParams.hnswParams.quantType == VecSimQuant_SQ8
              ? trainingThreshold
              : 0;
      // Disk path - create disk-based HNSW index
      VecSimParamsDisk diskParams = {
          .indexParams = &diskIndexParams,
          .diskContext = &fieldSpec->vectorOpts.diskCtx,
      };
      fieldSpec->vectorOpts.vecSimIndex =
          SearchDisk_CreateVectorIndex(ctx, fieldSpec->vectorOpts.diskCtx.storage, &diskParams);
    } else {
      // RAM path - use standard VectorSimilarity
      fieldSpec->vectorOpts.vecSimIndex = VecSimIndex_New(&fieldSpec->vectorOpts.vecSimParams);
    }
  }
  return fieldSpec->vectorOpts.vecSimIndex;
}

static bool VectorQuery_HasParam(const VectorQuery *vq, const char *param_name, size_t param_name_len) {
  for (size_t i = 0; i < array_len(vq->params.params); ++i) {
    const VecSimRawParam *param = &vq->params.params[i];
    if (param->nameLen == param_name_len && !strcasecmp(param->name, param_name)) {
      return true;
    }
  }
  return false;
}

static int VectorQuery_ValidateDiskHybridPolicy(const QueryEvalCtx *q, const VectorQuery *vq,
                                                const QueryIterator *child_it) {
  if (!SearchDisk_IsEnabledForValidation() || vq->type != VECSIM_QT_KNN || child_it == NULL) {
    return REDISMODULE_OK;
  }

  if (!VectorQuery_HasParam(vq, VECSIM_HYBRID_POLICY, sizeof(VECSIM_HYBRID_POLICY) - 1)) {
    const char *policy = q->reqFlags & QEXEC_F_IS_HYBRID_VECTOR_AGGREGATE_SUBQUERY
                             ? "FILTER ... POLICY"
                             : "HYBRID_POLICY";
    QueryError_SetWithoutUserDataFmt(
        q->status, QUERY_ERROR_CODE_INVAL,
        "Redis Flex pre-filtered vector queries currently require explicit %s", policy);
    return REDISMODULE_ERR;
  }

  return REDISMODULE_OK;
}

bool VectorIndex_GetBlobSize(size_t dim, VecSimType type, size_t *size, QueryError *status) {
  size_t elementSize = VecSimType_sizeof(type);
  // Leave room for normalization and storage metadata in downstream size calculations.
  if (!elementSize || !dim || dim > SIZE_MAX / 2 / elementSize) {
    QueryError_SetError(status, QUERY_ERROR_CODE_INVAL,
                        "Invalid vector DIM: vector size is too large");
    return false;
  }
  *size = dim * elementSize;
  return true;
}

const char *VectorIndex_InvalidBlobReason(const void *blob, size_t dim, VecSimType type,
                                          VecSimMetric metric) {
  const char *bytes = blob;
  bool allZero = true;
  // Elements are copied out with memcpy because a Redis string gives no alignment guarantee.
  switch (type) {
    case VecSimType_FLOAT32:
      for (size_t i = 0; i < dim; i++) {
        float v;
        memcpy(&v, bytes + i * sizeof(v), sizeof(v));
        if (!isfinite(v)) return VECTOR_NON_FINITE_REASON;
        allZero &= v == 0;
      }
      break;
    case VecSimType_FLOAT64:
      for (size_t i = 0; i < dim; i++) {
        double v;
        memcpy(&v, bytes + i * sizeof(v), sizeof(v));
        if (!isfinite(v)) return VECTOR_NON_FINITE_REASON;
        allZero &= v == 0;
      }
      break;
    case VecSimType_FLOAT16:
    case VecSimType_BFLOAT16: {
      // NaN and infinity have every exponent bit set; zero (of either sign) has no other bit set.
      const uint16_t exponentMask = type == VecSimType_FLOAT16 ? 0x7C00 : 0x7F80;
      for (size_t i = 0; i < dim; i++) {
        uint16_t v;
        memcpy(&v, bytes + i * sizeof(v), sizeof(v));
        if ((v & exponentMask) == exponentMask) return VECTOR_NON_FINITE_REASON;
        allZero &= (v & 0x7FFF) == 0;
      }
      break;
    }
    case VecSimType_INT8:
    case VecSimType_UINT8:
      for (size_t i = 0; i < dim; i++) {
        allZero &= bytes[i] == 0;
      }
      break;
    default:
      return NULL;
  }
  if (metric == VecSimMetric_Cosine && allZero) {
    return VECTOR_ZERO_COSINE_REASON;
  }
  return NULL;
}

// Rejects a query vector that would give every candidate a NaN distance. A vector of the wrong
// size is left to the size check, which reports it.
static bool validateQueryVector(QueryError *status, const FieldSpec *fieldSpec,
                                const VectorQuery *vq) {
  const char *vector;
  size_t vecLen;
  switch (vq->type) {
    case VECSIM_QT_KNN:
      vector = vq->knn.vector;
      vecLen = vq->knn.vecLen;
      break;
    case VECSIM_QT_RANGE:
      vector = vq->range.vector;
      vecLen = vq->range.vecLen;
      break;
    default:
      return true;
  }
  VecSimType type;
  size_t dim;
  VecSimMetric metric;
  VectorField_GetShape(fieldSpec, &type, &dim, &metric);
  if (!vector || vecLen != dim * VecSimType_sizeof(type)) {
    return true;
  }
  const char *reason = VectorIndex_InvalidBlobReason(vector, dim, type, metric);
  if (reason) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_INVAL,
                                     "Error parsing vector similarity query: query vector %s",
                                     reason);
    return false;
  }
  return true;
}

QueryIterator *NewVectorIterator(QueryEvalCtx *q, VectorQuery *vq, QueryIterator *child_it) {
  RedisSearchCtx *ctx = q->sctx;
  // FieldSpec* captured back then could no longer be trusted.
  RS_ASSERT(vq->fieldIndex < ctx->spec->numFields);
  FieldSpec *fieldSpec = ctx->spec->fields + vq->fieldIndex;
  // Validate before opening the index: it does not exist until a first vector is indexed, and
  // whether the query errors must not depend on the data.
  if (!validateQueryVector(q->status, fieldSpec, vq)) {
    return NULL;
  }
  VecSimIndex *vecsim = openVectorIndex(ctx->redisCtx, fieldSpec, DONT_CREATE_INDEX);
  if (!vecsim) {
    return NULL;
  }

#ifdef ENABLE_ASSERT
  VecSimIndexBasicInfo info =
      basicInfoFnForTests ? basicInfoFnForTests(vecsim) : VecSimIndex_BasicInfo(vecsim);
#else
  VecSimIndexBasicInfo info = VecSimIndex_BasicInfo(vecsim);
#endif
  size_t dim = info.dim;
  VecSimType type = info.type;
  size_t blobSize;
  if (!VectorIndex_GetBlobSize(dim, type, &blobSize, q->status)) {
    return NULL;
  }

  VecSimQueryParams qParams = {0};
  FieldFilterContext filterCtx = {.field = {.index_tag = FieldMaskOrIndex_Index, .index = fieldSpec->index}, .predicate = FIELD_EXPIRATION_PREDICATE_DEFAULT};
  switch (vq->type) {
    case VECSIM_QT_KNN: {
      if (blobSize != vq->knn.vecLen) {
        QueryError_SetWithUserDataFmt(
            q->status, QUERY_ERROR_CODE_INVAL,
            "Error parsing vector similarity query: query vector blob size",
            " (%zu) does not match index's expected size (%zu).", vq->knn.vecLen, blobSize);
        return NULL;
      }
      if (VectorQuery_ValidateDiskHybridPolicy(q, vq, child_it) != REDISMODULE_OK) {
        return NULL;
      }
      VecsimQueryType queryType = child_it != NULL ? QUERY_TYPE_HYBRID : QUERY_TYPE_KNN;
      if (VecSim_ResolveQueryParams(vecsim, vq->params.params, array_len(vq->params.params),
                                    &qParams, queryType, q->status) != VecSim_OK)  {
        return NULL;
      }
      // On disk (Flex) HNSW, query-time RERANK is an override only. When the query omits
      // it, fall back to the index's create-time RERANK default
      if (fieldSpec->vectorOpts.diskCtx.indexName != NULL &&
          qParams.hnswDiskRuntimeParams.shouldRerank == VecSimBool_UNSET) {
        qParams.hnswDiskRuntimeParams.shouldRerank =
            fieldSpec->vectorOpts.diskCtx.rerank ? VecSimBool_TRUE : VecSimBool_FALSE;
      }
      if (vq->knn.k > MAX_KNN_K) {
        QueryError_SetWithoutUserDataFmt(q->status, QUERY_ERROR_CODE_INVAL,
                                               "Error parsing vector similarity query: query " VECSIM_KNN_K_TOO_LARGE_ERR_MSG ", must not exceed %zu", MAX_KNN_K);
        return NULL;
      }
      RS_ASSERT(q->sctx->limits);
      // PARAM_VEC borrows the executing AREQ's held argv, released after the iterator tree.
      return NewVectorTopKIterator(vecsim, vq->knn.vector, blobSize, &qParams, vq->knn.k,
                                   q->opts->flags & Search_CanSkipRichResults, child_it,
                                   q->sctx->limits, q->sctx, &filterCtx);
    }
    case VECSIM_QT_RANGE: {
      if (blobSize != vq->range.vecLen) {
        QueryError_SetWithUserDataFmt(
            q->status, QUERY_ERROR_CODE_INVAL,
            "Error parsing vector similarity query: query vector blob size",
            " (%zu) does not match index's expected size (%zu).", vq->range.vecLen, blobSize);
        return NULL;
      }
      if (vq->range.radius < 0) {
        QueryError_SetWithoutUserDataFmt(q->status, QUERY_ERROR_CODE_INVAL,
                               "Error parsing vector similarity query: negative radius"
                               " (%g) given in a range query",
                               vq->range.radius);
        return NULL;
      }
      if (VecSim_ResolveQueryParams(vecsim, vq->params.params, array_len(vq->params.params),
                                    &qParams, QUERY_TYPE_RANGE, q->status) != VecSim_OK)  {
        return NULL;
      }
      RS_ASSERT(q->sctx->limits);
      // Defer the actual range query to the first read, so it runs after the spec lock is
      // released and writes can proceed concurrently.
      return NewLazyVectorRangeIteratorFromParams(
          vecsim, vq->range.vector, vq->range.vecLen, vq->range.radius, qParams, vq->range.order,
          /*yields_metric=*/vq->scoreField != NULL, q->sctx->limits);
    }
  }
  return NULL;
}

int VectorQuery_EvalParams(dict *params, QueryNode *node, unsigned int dialectVersion, QueryError *status) {
  for (size_t i = 0; i < QueryNode_NumParams(node); i++) {
    int res = QueryParam_Resolve(&node->params[i], params, dialectVersion, status);
    if (res < 0) {
      return REDISMODULE_ERR;
    }
  }
  for (size_t i = 0; i < array_len(node->vn.vq->params.params); i++) {
    int res = VectorQuery_ParamResolve(node->vn.vq->params, i, params, status);
    if (res < 0) {
      return REDISMODULE_ERR;
    }
  }
  return REDISMODULE_OK;
}

int VectorQuery_ParamResolve(VectorQueryParams params, size_t index, dict *paramsDict, QueryError *status) {
  if (!params.needResolve[index]) {
    return 0;
  }
  size_t val_len;
  const char *val = Param_DictGet(paramsDict, params.params[index].value, params.params[index].valLen, &val_len, status);
  if (!val) {
    return -1;
  }
  rm_free((char *)params.params[index].value);
  params.params[index].value = rm_strndup(val, val_len);
  params.params[index].valLen = val_len;
  return 1;
}

void VectorQuery_SetField(VectorQuery *vq, const FieldSpec *field) {
  // `field` can be NULL: the v2 grammar only validates/resolves the field when
  // ctx->sctx->spec is set (e.g. a coordinator shard with no local spec), and still
  // calls this setter on the unresolved result.
  vq->fieldIndex = field ? field->index : RS_INVALID_FIELD_INDEX;
}

char *VectorQuery_GetDefaultScoreFieldName(const char *fieldName, size_t fieldNameLen) {
  // Generate default scoreField name using vector field name
  char *scoreFieldName = NULL;
  int n_written = rm_asprintf(&scoreFieldName, "__%.*s_score", (int)fieldNameLen, fieldName);
  RS_ASSERT(n_written != -1);
  return scoreFieldName;
}

void VectorQuery_SetDefaultScoreField(VectorQuery *vq, const char *fieldName, size_t fieldNameLen) {
  // Set default scoreField using vector field name
  char *defaultName = VectorQuery_GetDefaultScoreFieldName(fieldName, fieldNameLen);
  vq->scoreField = defaultName;
}

void VectorQuery_Free(VectorQuery *vq) {
  if (vq->scoreField) rm_free((char *)vq->scoreField);
  switch (vq->type) {
    case VECSIM_QT_KNN: // no need to free the vector as we points to the query dictionary
    case VECSIM_QT_RANGE:
      break;
  }
  for (int i = 0; i < array_len(vq->params.params); i++) {
    rm_free((char *)vq->params.params[i].name);
    rm_free((char *)vq->params.params[i].value);
  }
  array_free(vq->params.params);
  array_free(vq->params.needResolve);
  rm_free(vq);
}

const char *VecSimType_ToString(VecSimType type) {
  switch (type) {
    case VecSimType_FLOAT32: return VECSIM_TYPE_FLOAT32;
    case VecSimType_FLOAT64: return VECSIM_TYPE_FLOAT64;
    case VecSimType_FLOAT16: return VECSIM_TYPE_FLOAT16;
    case VecSimType_BFLOAT16: return VECSIM_TYPE_BFLOAT16;
    case VecSimType_UINT8: return VECSIM_TYPE_UINT8;
    case VecSimType_INT8: return VECSIM_TYPE_INT8;
    case VecSimType_INT32: return VECSIM_TYPE_INT32;
    case VecSimType_INT64: return VECSIM_TYPE_INT64;
  }
  return NULL;
}

size_t VecSimType_sizeof(VecSimType type) {
    switch (type) {
        case VecSimType_FLOAT32: return sizeof(float);
        case VecSimType_FLOAT64: return sizeof(double);
        case VecSimType_FLOAT16: return sizeof(float)/2;
        case VecSimType_BFLOAT16: return sizeof(float)/2;
        case VecSimType_UINT8: return sizeof(uint8_t);
        case VecSimType_INT8: return sizeof(int8_t);
        case VecSimType_INT32: return sizeof(int32_t);
        case VecSimType_INT64: return sizeof(int64_t);
    }
    return 0;
}

const char *VecSimMetric_ToString(VecSimMetric metric) {
  switch (metric) {
    case VecSimMetric_IP: return VECSIM_METRIC_IP;
    case VecSimMetric_L2: return VECSIM_METRIC_L2;
    case VecSimMetric_Cosine: return VECSIM_METRIC_COSINE;
  }
  return NULL;
}

const char *VecSimAlgorithm_ToString(VecSimAlgo algo) {
  switch (algo) {
    case VecSimAlgo_BF: return VECSIM_ALGORITHM_BF;
    case VecSimAlgo_HNSWLIB: return VECSIM_ALGORITHM_HNSW;
    case VecSimAlgo_TIERED: return VECSIM_ALGORITHM_TIERED;
    case VecSimAlgo_SVS: return VECSIM_ALGORITHM_SVS;
  }
  return NULL;
}
const char *VecSimSearchMode_ToString(VecSearchMode vecsimSearchMode) {
    switch (vecsimSearchMode) {
    case EMPTY_MODE:
        return "EMPTY_MODE";
    case STANDARD_KNN:
        return "STANDARD_KNN";
    case HYBRID_ADHOC_BF:
        return "HYBRID_ADHOC_BF";
    case HYBRID_BATCHES:
        return "HYBRID_BATCHES";
    case HYBRID_BATCHES_TO_ADHOC_BF:
        return "HYBRID_BATCHES_TO_ADHOC_BF";
    case RANGE_QUERY:
        return "RANGE_QUERY";
    }
    return NULL;
}

bool VecSim_IsLeanVecCompressionType(VecSimSvsQuantBits quantBits) {
  return quantBits == VecSimSvsQuant_4x8_LeanVec || quantBits == VecSimSvsQuant_8x8_LeanVec;
}

const char *VecSimHnswCompression_ToString(VecSimQuantType quantType) {
  switch (quantType) {
    case VecSimQuant_NONE:
      return VECSIM_NO_COMPRESSION;
    case VecSimQuant_SQ8:
      return VECSIM_SQ8;
    case VecSimQuant_TQ2:
      return VECSIM_TQ2;
    case VecSimQuant_TQ3:
      return VECSIM_TQ3;
  }
  return NULL;
}

const char *VecSimSvsCompression_ToString(VecSimSvsQuantBits quantBits) {
  // If quantBits is not NONE, We need to check if we are running on intel machine,  and if not, we
  // need to fall back to scalar quantization.
  if (quantBits == VecSimSvsQuant_NONE) {
    return VECSIM_NO_COMPRESSION;
  }
  // If we are running on non-intel machine, only scalar quantization is possible.
  if (!isLVQSupported()) {
    return VECSIM_LVQ_SCALAR;
  }
  // Otherwise, we are running on intel machine, and we return the appropriate quantization mode.
  switch (quantBits) {
    case VecSimSvsQuant_4: return VECSIM_LVQ_4;
    case VecSimSvsQuant_8: return VECSIM_LVQ_8;
    case VecSimSvsQuant_4x4: return VECSIM_LVQ_4X4;
    case VecSimSvsQuant_4x8: return VECSIM_LVQ_4X8;
    case VecSimSvsQuant_4x8_LeanVec: return VECSIM_LEANVEC_4X8;
    case VecSimSvsQuant_8x8_LeanVec: return VECSIM_LEANVEC_8X8;
    case VecSimSvsQuant_Scalar: return VECSIM_LVQ_SCALAR;
    default:;
  }
  return "UNKNOWN";
}

const char *VecSimSearchHistory_ToString(VecSimOptionMode option) {
    if (option == VecSimOption_ENABLE)
        return VECSIM_USE_SEARCH_HISTORY_ON;
    else if (option == VecSimOption_DISABLE)
        return VECSIM_USE_SEARCH_HISTORY_OFF;
    else if (option == VecSimOption_AUTO)
        return VECSIM_USE_SEARCH_HISTORY_DEFAULT;
    return NULL;
}

void VecSim_RdbSave(RedisModuleIO *rdb, VecSimParams *vecsimParams) {
  RedisModule_SaveUnsigned(rdb, vecsimParams->algo);

  switch (vecsimParams->algo) {
  case VecSimAlgo_BF:
    RedisModule_SaveUnsigned(rdb, vecsimParams->algoParams.bfParams.type);
    RedisModule_SaveUnsigned(rdb, vecsimParams->algoParams.bfParams.dim);
    RedisModule_SaveUnsigned(rdb, vecsimParams->algoParams.bfParams.metric);
    RedisModule_SaveUnsigned(rdb, vecsimParams->algoParams.bfParams.multi);
    break;
  case VecSimAlgo_TIERED:
    RedisModule_SaveUnsigned(rdb, vecsimParams->algoParams.tieredParams.primaryIndexParams->algo);
    if (vecsimParams->algoParams.tieredParams.primaryIndexParams->algo == VecSimAlgo_HNSWLIB) {
      RedisModule_SaveUnsigned(rdb, vecsimParams->algoParams.tieredParams.specificParams.tieredHnswParams.swapJobThreshold);
      HNSWParams *primaryParams = &vecsimParams->algoParams.tieredParams.primaryIndexParams->algoParams.hnswParams;

      RedisModule_SaveUnsigned(rdb, primaryParams->type);
      RedisModule_SaveUnsigned(rdb, primaryParams->dim);
      RedisModule_SaveUnsigned(rdb, primaryParams->metric);
      RedisModule_SaveUnsigned(rdb, primaryParams->multi);
      RedisModule_SaveUnsigned(rdb, primaryParams->M);
      RedisModule_SaveUnsigned(rdb, primaryParams->efConstruction);
      RedisModule_SaveUnsigned(rdb, primaryParams->efRuntime);
      RedisModule_SaveDouble(rdb, primaryParams->epsilon);
      RedisModule_SaveUnsigned(rdb, primaryParams->quantType);
      RedisModule_SaveUnsigned(rdb, vecsimParams->algoParams.tieredParams.specificParams
                                        .tieredHnswParams.QuantNormalizationSetSize);
    } else if (vecsimParams->algoParams.tieredParams.primaryIndexParams->algo == VecSimAlgo_SVS) {
      RedisModule_SaveUnsigned(rdb, vecsimParams->algoParams.tieredParams.specificParams.tieredSVSParams.trainingTriggerThreshold);
      SVSParams *primaryParams = &vecsimParams->algoParams.tieredParams.primaryIndexParams->algoParams.svsParams;

      RedisModule_SaveUnsigned(rdb, primaryParams->type);
      RedisModule_SaveUnsigned(rdb, primaryParams->dim);
      RedisModule_SaveUnsigned(rdb, primaryParams->metric);
      RedisModule_SaveUnsigned(rdb, primaryParams->multi);
      RedisModule_SaveUnsigned(rdb, primaryParams->quantBits);
      RedisModule_SaveUnsigned(rdb, primaryParams->graph_max_degree);
      RedisModule_SaveUnsigned(rdb, primaryParams->construction_window_size);
      RedisModule_SaveUnsigned(rdb, primaryParams->leanvec_dim);
      RedisModule_SaveUnsigned(rdb, primaryParams->search_window_size);
      RedisModule_SaveDouble(rdb, primaryParams->epsilon);
    }
    break;
  case VecSimAlgo_HNSWLIB:
  case VecSimAlgo_SVS:
    return; // Should not get here anymore.
  }
}

static int VecSimIndex_validate_Rdb_parameters(RedisModuleIO *rdb, VecSimParams *vecsimParams) {
  RedisModuleCtx *ctx = RedisModule_GetContextFromIO(rdb);
  QueryError status = QueryError_Default();
  int rv;

  // Checking if the loaded parameters fits the current server limits.
  rv = VecSimIndex_validate_params(ctx, vecsimParams, &status);
  if (REDISMODULE_OK != rv) {
    RedisModule_LogIOError(rdb, REDISMODULE_LOGLEVEL_WARNING, "ERROR: loading vector index failed! %s", QueryError_GetDisplayableError(&status, RSGlobalConfig.hideUserDataFromLog));
  }
  QueryError_ClearError(&status);
  return rv;
}

static bool isSupportedHnswQuantDataType(VecSimType type) {
  return type == VecSimType_FLOAT32 || type == VecSimType_FLOAT16;
}

static bool isSupportedHnswQuantMetric(VecSimMetric metric) {
  return metric == VecSimMetric_L2 || metric == VecSimMetric_IP || metric == VecSimMetric_Cosine;
}

static bool VecSimHnswQuantParams_AreValid(const HNSWParams *params, size_t trainingThreshold) {
  if (params->quantType == VecSimQuant_NONE) {
    return trainingThreshold == 0;
  }
  if (params->dim == 0 || trainingThreshold > HNSW_QUANT_MAX_TRAINING_THRESHOLD) {
    return false;
  }
  if (params->quantType == VecSimQuant_TQ2 || params->quantType == VecSimQuant_TQ3) {
    return !SearchDisk_IsEnabledForValidation() && params->type == VecSimType_FLOAT32 &&
           (params->metric == VecSimMetric_IP || params->metric == VecSimMetric_Cosine) &&
           params->dim % HNSW_TQ_DIM_MULTIPLE == 0;
  }
  return params->quantType == VecSimQuant_SQ8 && isSupportedHnswQuantDataType(params->type) &&
         isSupportedHnswQuantMetric(params->metric);
}

// Takes the wire value so a value wider than the enum cannot narrow into a valid one.
static bool isValidSvsQuantBits(uint64_t quantBits) {
  switch (quantBits) {
    case VecSimSvsQuant_NONE:
    case VecSimSvsQuant_Scalar:
    case VecSimSvsQuant_4:
    case VecSimSvsQuant_8:
    case VecSimSvsQuant_4x4:
    case VecSimSvsQuant_4x8:
    case VecSimSvsQuant_4x8_LeanVec:
    case VecSimSvsQuant_8x8_LeanVec:
      return true;
  }
  return false;
}

static int VecSim_RdbLoad_v4_v5(RedisModuleIO *rdb, VecSimParams *vecsimParams, StrongRef sp_ref,
                                const char *field_name, bool hasHnswQuantParams) {
  VecSimLogCtx *logCtx = NULL;
  VecSimParams *primaryParams = NULL;

  vecsimParams->algo = LoadUnsigned_IOError(rdb, goto fail);
  logCtx = rm_new(VecSimLogCtx);
  logCtx->index_field_name = field_name;
  vecsimParams->logCtx = logCtx;

  switch (vecsimParams->algo) {
  case VecSimAlgo_BF:
    vecsimParams->algoParams.bfParams.type = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.dim = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.metric = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.multi = LoadUnsigned_IOError(rdb, goto fail);
    break;
  case VecSimAlgo_TIERED:
    VecSim_TieredParams_Init(&vecsimParams->algoParams.tieredParams, sp_ref);
    primaryParams = vecsimParams->algoParams.tieredParams.primaryIndexParams;
    primaryParams->logCtx = vecsimParams->logCtx;
    primaryParams->algo = LoadUnsigned_IOError(rdb, goto fail);

    if (primaryParams->algo == VecSimAlgo_HNSWLIB) {
      vecsimParams->algoParams.tieredParams.specificParams.tieredHnswParams.swapJobThreshold = LoadUnsigned_IOError(rdb, goto fail);

      primaryParams->algoParams.hnswParams.type = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.dim = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.metric = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.multi = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.M = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.efConstruction = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.efRuntime = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.epsilon = LoadDouble_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.quantParams = NULL;
      if (hasHnswQuantParams) {
        uint64_t quantType = LoadUnsigned_IOError(rdb, goto fail);
        uint64_t trainingThreshold = LoadUnsigned_IOError(rdb, goto fail);
        if ((quantType != VecSimQuant_NONE && quantType != VecSimQuant_SQ8 &&
             quantType != VecSimQuant_TQ2 && quantType != VecSimQuant_TQ3) ||
            trainingThreshold > HNSW_QUANT_MAX_TRAINING_THRESHOLD) {
          goto invalidQuantParams;
        }
        primaryParams->algoParams.hnswParams.quantType = quantType;
        vecsimParams->algoParams.tieredParams.specificParams.tieredHnswParams
            .QuantNormalizationSetSize = trainingThreshold;
      } else {
        primaryParams->algoParams.hnswParams.quantType = VecSimQuant_NONE;
        vecsimParams->algoParams.tieredParams.specificParams.tieredHnswParams
            .QuantNormalizationSetSize = 0;
      }
    } else if (primaryParams->algo == VecSimAlgo_SVS) {
      vecsimParams->algoParams.tieredParams.specificParams.tieredSVSParams.trainingTriggerThreshold = LoadUnsigned_IOError(rdb, goto fail);

      primaryParams->algoParams.svsParams.type = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.svsParams.dim = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.svsParams.metric = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.svsParams.multi = LoadUnsigned_IOError(rdb, goto fail);
      uint64_t quantBits = LoadUnsigned_IOError(rdb, goto fail);
      if (!isValidSvsQuantBits(quantBits)) {
        RedisModule_LogIOError(rdb, REDISMODULE_LOGLEVEL_WARNING,
                               "ERROR: loading vector index failed! Invalid SVS compression");
        goto fail;
      }
      primaryParams->algoParams.svsParams.quantBits = quantBits;
      primaryParams->algoParams.svsParams.graph_max_degree = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.svsParams.construction_window_size = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.svsParams.leanvec_dim = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.svsParams.search_window_size = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.svsParams.epsilon = LoadDouble_IOError(rdb, goto fail);
      SVSParams *svsParams = &primaryParams->algoParams.svsParams;
      // Specs saved before FT.CREATE bounded REDUCE can exceed DIM. Rejecting them would fail
      // the whole RDB load, although builds without Intel SVS ignore REDUCE and serve them fine.
      if (VecSim_IsLeanVecCompressionType(svsParams->quantBits) &&
          svsParams->leanvec_dim > svsParams->dim) {
        RedisModule_Log(RSDummyContext, REDISMODULE_LOGLEVEL_WARNING,
                        "vector index '%s' - REDUCE %zu is greater than DIM %zu, using DIM",
                        RSGlobalConfig.hideUserDataFromLog ? "***" : field_name,
                        svsParams->leanvec_dim, svsParams->dim);
        svsParams->leanvec_dim = svsParams->dim;
      }
    } else {
      goto fail; // Unsupported primary algorithm for tiered index
    }
    break;
  case VecSimAlgo_HNSWLIB:
  case VecSimAlgo_SVS:
    goto fail; // We dont expect to see an HNSW/SVS index without a tiered index
  }

  if (primaryParams && primaryParams->algo == VecSimAlgo_HNSWLIB) {
    const HNSWParams *hnswParams = &primaryParams->algoParams.hnswParams;
    size_t trainingThreshold = vecsimParams->algoParams.tieredParams.specificParams.tieredHnswParams
                                   .QuantNormalizationSetSize;
    if (!VecSimHnswQuantParams_AreValid(hnswParams, trainingThreshold)) {
      goto invalidQuantParams;
    }
  }

  return VecSimIndex_validate_Rdb_parameters(rdb, vecsimParams);

invalidQuantParams:
  RedisModule_LogIOError(rdb, REDISMODULE_LOGLEVEL_WARNING,
                         "ERROR: loading vector index failed! Invalid HNSW quantization parameters");
fail:
  return REDISMODULE_ERR;
}

int VecSim_RdbLoad_v4(RedisModuleIO *rdb, VecSimParams *vecsimParams, StrongRef sp_ref,
                      const char *field_name) {
  return VecSim_RdbLoad_v4_v5(rdb, vecsimParams, sp_ref, field_name, false);
}

int VecSim_RdbLoad_v5(RedisModuleIO *rdb, VecSimParams *vecsimParams, StrongRef sp_ref,
                      const char *field_name) {
  return VecSim_RdbLoad_v4_v5(rdb, vecsimParams, sp_ref, field_name, true);
}

int VecSim_RdbLoad_v3(RedisModuleIO *rdb, VecSimParams *vecsimParams, StrongRef sp_ref,
                      const char *field_name) {
  VecSimLogCtx *logCtx = NULL;
  VecSimParams *primaryParams = NULL;

  vecsimParams->algo = LoadUnsigned_IOError(rdb, goto fail);
  logCtx = rm_new(VecSimLogCtx);
  logCtx->index_field_name = field_name;
  vecsimParams->logCtx = logCtx;

  switch (vecsimParams->algo) {
  case VecSimAlgo_BF:
    vecsimParams->algoParams.bfParams.type = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.dim = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.metric = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.multi = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.initialCapacity = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.blockSize = LoadUnsigned_IOError(rdb, goto fail);
    break;
  case VecSimAlgo_TIERED:
    VecSim_TieredParams_Init(&vecsimParams->algoParams.tieredParams, sp_ref);
    primaryParams = vecsimParams->algoParams.tieredParams.primaryIndexParams;
    primaryParams->logCtx = vecsimParams->logCtx;
    primaryParams->algo = LoadUnsigned_IOError(rdb, goto fail);

    if (primaryParams->algo == VecSimAlgo_HNSWLIB) {
      vecsimParams->algoParams.tieredParams.specificParams.tieredHnswParams.swapJobThreshold = LoadUnsigned_IOError(rdb, goto fail);

      primaryParams->algoParams.hnswParams.type = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.dim = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.metric = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.multi = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.initialCapacity = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.M = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.efConstruction = LoadUnsigned_IOError(rdb, goto fail);
      primaryParams->algoParams.hnswParams.efRuntime = LoadUnsigned_IOError(rdb, goto fail);
    } else {
      RS_LOG_ASSERT(primaryParams->algo == VecSimAlgo_HNSWLIB,
              "Tiered index only supports HNSW as primary index in this version");
      goto fail;
    }
    break;
  case VecSimAlgo_HNSWLIB:
  case VecSimAlgo_SVS:
    goto fail; // We dont expect to see an HNSW index without a tiered index or SVS index.
  }

  return VecSimIndex_validate_Rdb_parameters(rdb, vecsimParams);

fail:
  return REDISMODULE_ERR;
}

int VecSim_RdbLoad_v2(RedisModuleIO *rdb, VecSimParams *vecsimParams) {

  vecsimParams->algo = LoadUnsigned_IOError(rdb, goto fail);

  switch (vecsimParams->algo) {
  case VecSimAlgo_BF:
    vecsimParams->algoParams.bfParams.type = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.dim = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.metric = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.multi = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.initialCapacity = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.blockSize = LoadUnsigned_IOError(rdb, goto fail);
    break;
  case VecSimAlgo_HNSWLIB:
    vecsimParams->algoParams.hnswParams.type = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.dim = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.metric = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.multi = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.initialCapacity = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.M = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.efConstruction = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.efRuntime = LoadUnsigned_IOError(rdb, goto fail);
    break;
  case VecSimAlgo_TIERED:
  case VecSimAlgo_SVS:
    goto fail; // Should not get here
  }

  return VecSimIndex_validate_Rdb_parameters(rdb, vecsimParams);

fail:
  return REDISMODULE_ERR;
}

// load for before multi-value vector field was supported
int VecSim_RdbLoad(RedisModuleIO *rdb, VecSimParams *vecsimParams) {

  vecsimParams->algo = LoadUnsigned_IOError(rdb, goto fail);

  switch (vecsimParams->algo) {
  case VecSimAlgo_BF:
    vecsimParams->algoParams.bfParams.type = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.dim = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.metric = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.multi = false;
    vecsimParams->algoParams.bfParams.initialCapacity = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.bfParams.blockSize = LoadUnsigned_IOError(rdb, goto fail);
    break;
  case VecSimAlgo_HNSWLIB:
    vecsimParams->algoParams.hnswParams.type = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.dim = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.metric = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.multi = false;
    vecsimParams->algoParams.hnswParams.initialCapacity = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.M = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.efConstruction = LoadUnsigned_IOError(rdb, goto fail);
    vecsimParams->algoParams.hnswParams.efRuntime = LoadUnsigned_IOError(rdb, goto fail);
    break;
  case VecSimAlgo_TIERED:
  case VecSimAlgo_SVS:
    goto fail; // Should not get here
  }

  return VecSimIndex_validate_Rdb_parameters(rdb, vecsimParams);

fail:
  return REDISMODULE_ERR;
}

void VecSimParams_Cleanup(VecSimParams *params) {
  if (params->algo == VecSimAlgo_TIERED) {
    WeakRef spec_ref = {params->algoParams.tieredParams.jobQueueCtx};
    WeakRef_Release(spec_ref);
    rm_free(params->algoParams.tieredParams.primaryIndexParams);
  }
  // Note that for tiered index, this would free both params->logCtx and
  // params->tieredParams.primaryIndexParams->logCtx that point to the same object.
  rm_free(params->logCtx);
}

// SVS sizes its search buffer from SEARCH_WINDOW_SIZE and SEARCH_BUFFER_CAPACITY, and requires the
// capacity to hold the whole window. The backend enforces that by throwing, which would escape
// through the module's C frames and terminate the server, so the pair is rejected here instead.
// VecSim resolves each of the two parameters in isolation, so this cross-check has no other owner.
static VecSimResolveCode validateSVSRuntimeParams(VecSimIndex *index,
                                                  const VecSimQueryParams *qParams,
                                                  QueryError *status) {
  // svsRuntimeParams shares storage with the other algorithms' runtime params, so the fields below
  // only hold what the SVS resolvers wrote when the index really is SVS. The resolvers gate on the
  // same value (the backend algorithm for a tiered index).
  if (VecSimIndex_BasicInfo(index).algo != VecSimAlgo_SVS) {
    return VecSim_OK;
  }
  size_t windowSize = qParams->svsRuntimeParams.windowSize;
  size_t bufferCapacity = qParams->svsRuntimeParams.bufferCapacity;
  // SVS ignores the capacity unless a window size is given too. Treating zero as unset is safe for
  // any caller: VecSimIndex_ResolveParams memsets the whole VecSimQueryParams before resolving, so
  // an omitted attribute reads as zero regardless of how the caller initialized it.
  if (windowSize == 0 || bufferCapacity == 0 || bufferCapacity >= windowSize) {
    return VecSim_OK;
  }
  // The two values are client-supplied, so they belong in the user-data half of the error, which
  // keeps them out of the log line when hideUserDataFromLog is set.
  QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_BAD_VAL,
                                "Error parsing vector similarity parameters: "
                                "SEARCH_BUFFER_CAPACITY must not be smaller "
                                "than SEARCH_WINDOW_SIZE",
                                " (%zu < %zu)", bufferCapacity, windowSize);
  return VecSimParamResolverErr_BadValue;
}

VecSimResolveCode VecSim_ResolveQueryParams(VecSimIndex *index, VecSimRawParam *params, size_t params_len,
                          VecSimQueryParams *qParams, VecsimQueryType queryType, QueryError *status) {

  const char *vecSimErrMsg = NULL;
  VecSimResolveCode vecSimCode = VecSimIndex_ResolveParams(index, params, params_len, qParams, queryType, &vecSimErrMsg);
  if (vecSimCode == VecSim_OK) {
    return validateSVSRuntimeParams(index, qParams, status);
  }

  QueryErrorCode RSErrorCode;
  switch (vecSimCode) {
    case VecSimParamResolverErr_AlreadySet: {
      RSErrorCode = QUERY_ERROR_CODE_DUP_PARAM;
      break;
    }
    case VecSimParamResolverErr_UnknownParam: {
      RSErrorCode = QUERY_ERROR_CODE_NO_OPTION;
      break;
    }
    case VecSimParamResolverErr_BadValue: {
      RSErrorCode = QUERY_ERROR_CODE_BAD_VAL;
      break;
    }
    case VecSimParamResolverErr_InvalidPolicy_NHybrid: {
      RSErrorCode = QUERY_ERROR_CODE_NON_HYBRID;
      break;
    }
    case VecSimParamResolverErr_InvalidPolicy_NExits: {
      RSErrorCode = QUERY_ERROR_CODE_HYBRID_NON_EXIST;
      break;
    }
    case VecSimParamResolverErr_InvalidPolicy_AdHoc_With_BatchSize: {
      RSErrorCode = QUERY_ERROR_CODE_ADHOC_WITH_BATCH_SIZE;
      break;
    }
    case VecSimParamResolverErr_InvalidPolicy_AdHoc_With_EfRuntime: {
      RSErrorCode = QUERY_ERROR_CODE_ADHOC_WITH_EF_RUNTIME;
      break;
    }
    case VecSimParamResolverErr_InvalidPolicy_NRange: {
      RSErrorCode = QUERY_ERROR_CODE_NON_RANGE;
      break;
    }
    default: {
      RSErrorCode = QUERY_ERROR_CODE_GENERIC;
    }
  }
  const char *default_msg = QueryError_StrerrorDefaultMessage(RSErrorCode);
  if (vecSimErrMsg) {
    // vecSimErrMsg may echo back user-supplied content (e.g. an unknown parameter name), so it
    // goes through the user-data slot rather than the safe/obfuscation-visible message.
    QueryError_SetWithUserDataFmt(status, RSErrorCode, default_msg, " (%s)", vecSimErrMsg);
  } else {
    QueryError_SetWithUserDataFmt(status, RSErrorCode, default_msg,
                                  " (Error parsing vector similarity parameters)");
  }
  return vecSimCode;
}

void VecSim_TieredParams_Init(TieredIndexParams *params, StrongRef sp_ref) {
  // Legacy RDB conversion reuses the non-tiered HNSW union storage.
  *params = (TieredIndexParams){0};
  params->primaryIndexParams = rm_calloc(1, sizeof(VecSimParams));
  // We expect the thread pool to be initialized from the module init function, and to stay constant
  // throughout the lifetime of the module. It can be initialized to NULL.
  params->jobQueue = _workers_thpool;
  params->flatBufferLimit = RSGlobalConfig.tieredVecSimIndexBufferLimit;
  params->jobQueueCtx = StrongRef_Demote(sp_ref).rm;
  params->submitCb = (SubmitCB)ThreadPoolAPI_SubmitIndexJobs;
}

void VecSimLogCallback(void *ctx, const char *level, const char *message) {
  if (ctx == NULL) {
    // Allow global VecSim log (e.g., shared thread pool) — no per-index context.
    RedisModule_Log(RSDummyContext, level, "VecSim: %s", message);
    return;
  }
  VecSimLogCtx *log_ctx = (VecSimLogCtx *)ctx;
  RedisModule_Log(RSDummyContext, level, "vector index '%s' - %s", log_ctx->index_field_name, message);
}

bool VecSim_CallTieredIndexesGC(WeakRef spRef) {
  // Get spec
  StrongRef strong = WeakRef_Promote(spRef);
  IndexSpec *sp = StrongRef_Get(strong);
  if (!sp) {
    // Index was deleted
    return false;
  }
  // Lock the spec for reading
  RedisSearchCtx sctx = SEARCH_CTX_STATIC(NULL, sp);
  IndexSpec_LockRead(sctx.spec);
  // Iterate over the fields and call the GC for each tiered index
  if (sp->flags & Index_HasVecSim) { // Early return if the spec doesn't have vector indexes
    for (size_t ii = 0; ii < sp->numFields; ++ii) {
      if (sp->fields[ii].types & INDEXFLD_T_VECTOR &&
          sp->fields[ii].vectorOpts.vecSimParams.algo == VecSimAlgo_TIERED) {
        // Get the vector index (ctx is NULL because we don't create the index here)
        VecSimIndex *vecsim = openVectorIndex(NULL, sp->fields + ii, DONT_CREATE_INDEX);
        // Call the tiered index GC if the vector index is not empty
        if (vecsim) VecSimTieredIndex_GC(vecsim);
      }
    }
  }
  // Cleanup and return success
  IndexSpec_Unlock(sctx.spec);
  StrongRef_Release(strong);
  return true;
}

void VectorField_GetShape(const FieldSpec *vectorField, VecSimType *type, size_t *dim,
                          VecSimMetric *metric) {
  RS_ASSERT(FIELD_IS(vectorField, INDEXFLD_T_VECTOR))
  const VecSimParams *params = &vectorField->vectorOpts.vecSimParams;
  if (params->algo == VecSimAlgo_TIERED) {
    params = params->algoParams.tieredParams.primaryIndexParams;
  }
  switch (params->algo) {
    case VecSimAlgo_BF:
      *type = params->algoParams.bfParams.type;
      *dim = params->algoParams.bfParams.dim;
      break;
    case VecSimAlgo_HNSWLIB:
      *type = params->algoParams.hnswParams.type;
      *dim = params->algoParams.hnswParams.dim;
      break;
    case VecSimAlgo_SVS:
      *type = params->algoParams.svsParams.type;
      *dim = params->algoParams.svsParams.dim;
      break;
    default:
      RS_ABORT_ALWAYS("Unknown algorithm in vector index");
  }
  *metric = getVecSimMetricFromVectorField(vectorField);
}

VecSimMetric getVecSimMetricFromVectorField(const FieldSpec *vectorField) {
  RS_ASSERT(FIELD_IS(vectorField, INDEXFLD_T_VECTOR))
  VecSimParams vec_params = vectorField->vectorOpts.vecSimParams;

  VecSimAlgo field_algo = vec_params.algo;
  AlgoParams algo_params = vec_params.algoParams;

  switch (field_algo) {
    case VecSimAlgo_TIERED: {
      VecSimParams *primary_params = algo_params.tieredParams.primaryIndexParams;
      if (primary_params->algo == VecSimAlgo_HNSWLIB) {
        HNSWParams hnsw_params = primary_params->algoParams.hnswParams;
        return hnsw_params.metric;
      } else if (primary_params->algo == VecSimAlgo_SVS) {
        SVSParams svs_params = primary_params->algoParams.svsParams;
        return svs_params.metric;
      } else {
        // Unknown primary algorithm in tiered index
        char error_msg[256];
        snprintf(error_msg, sizeof(error_msg), "Unknown primary algorithm in tiered index: %s",
                 VecSimAlgorithm_ToString(primary_params->algo));
        RS_ABORT(error_msg);
      }
      break;
    }
    case VecSimAlgo_BF:
      return algo_params.bfParams.metric;
    default:
      RS_ABORT_ALWAYS("Unknown algorithm in vector index");
  }
  __builtin_unreachable();
}
