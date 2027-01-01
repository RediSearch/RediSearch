/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "parse_hybrid.h"

#include <string.h>
#include <strings.h>
#include <stdint.h>

#include "aggregate/aggregate.h"
#include "obfuscation/hidden.h"
#include "vector_query_utils.h"
#include "vector_index.h"
#include "query_error_ffi.h"
#include "spec.h"
#include "param.h"
#include "rmalloc.h"
#include "config.h"
#include "shard_window_ratio.h"
#include "rmutil/args.h"
#include "rmutil/rm_assert.h"
#include "util/minmax.h"
#include "hybrid/hybrid_request.h"
#include "hybrid/hybrid_search_result.h"
#include "hybrid/parse/hybrid_optional_args.h"
#include "asm_state_machine.h"
#include "hybrid/parse/hybrid_callbacks.h"
#include "util/arg_parser.h"
#include "vecsim/query_results.h"
#include "vecsim/vec_sim_common.h"
#include "document.h"
#include "hiredis/sds.h"
#include "hybrid/hybrid_scoring.h"
#include "query.h"
#include "query_error.h"
#include "query_flags.h"
#include "query_node.h"
#include "query_types.h"
#include "result_processor.h"
#include "result_processor_ffi.h"
#include "search_options.h"
#include "slots_tracker_ffi.h"
#include "util/arr/arr.h"

// Record the sub-request's query argument by its index within the held argv.
// Every parse cursor here walks the container's holds, and each sub's holds
// mirror them index-for-index (all hold the same command argv, in order), so
// a cursor-derived offset addresses the same token in the sub's own holds.
// `queryOffset` is in root-cursor coordinates: for a slice cursor, the
// caller adds the slice's base (the root offset recorded before AC_GetSlice).
static void setSubQueryArg(AREQ *sub, uint32_t queryOffset) {
  RS_ASSERT(queryOffset < sub->base.args.argc);
  sub->base.args.queryOffset = queryOffset;
}

// Helper function to set error message with proper plural vs singular form
static void setExpectedArgumentsError(QueryError *status, unsigned int expected, int provided) {
  const char *verb = (provided == 1) ? "was" : "were";
  QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, "Expected arguments", " %u, but %d %s provided", expected, provided, verb);
}

// Check if we're at the end of arguments in the middle of a clause and set appropriate error for missing argument
static int inline CheckEnd(ArgsCursor *ac, const char *argument, QueryError *status) {
  if (AC_IsAtEnd(ac)) {
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                    "Missing argument value for ", argument);
      return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

static VecSimRawParam createVecSimRawParam(const char *name, size_t nameLen, const char *value, size_t valueLen) {
  return (VecSimRawParam){
    .name = rm_strndup(name, nameLen),
    .nameLen = nameLen,
    .value = rm_strndup(value, valueLen),
    .valLen = valueLen
  };
}

static void addVectorQueryParam(VectorQuery *vq, const char *name, size_t nameLen, const char *value, size_t valueLen) {
  VecSimRawParam rawParam = createVecSimRawParam(name, nameLen, value, valueLen);
  vq->params.params = array_ensure_append_1(vq->params.params, rawParam);
  bool needResolve = false;
  vq->params.needResolve = array_ensure_append_1(vq->params.needResolve, needResolve);
}

static int parseSearchSubquery(ArgsCursor *ac, AREQ *sreq, QueryError *status) {
  if (AC_IsAtEnd(ac)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "No query string provided for SEARCH");
    return REDISMODULE_ERR;
  }

  setSubQueryArg(sreq, (uint32_t)ac->offset);
  AC_Advance(ac);
  RSSearchOptions *searchOpts = &sreq->searchopts;

  // Currently only SCORER is possible in SEARCH. Maybe will add support for SORTBY and others later
  ACArgSpec querySpecs[] = {
    {.name = "SCORER", .type = AC_ARGTYPE_STRING, .target = &searchOpts->scorerName},
    {.name = "YIELD_SCORE_AS", .type = AC_ARGTYPE_STRING, .target = &searchOpts->scoreAlias},
    {NULL}
  };

  // Parse all querySpecs until we hit VSIM, unknown argument, or the end
  while (!AC_IsAtEnd(ac)) {
    ACArgSpec *errSpec = NULL;
    int rv = AC_ParseArgSpec(ac, querySpecs, &errSpec);
    if (rv == AC_OK) {
      continue;
    }

    if (rv != AC_ERR_ENOENT) {
      QERR_MKBADARGS_AC(status, errSpec->name, rv);
      return REDISMODULE_ERR;
    }

    // AC_ERR_ENOENT - check if it's VSIM or just an unknown argument (special error message for DIALECT)
    const char *cur;
    rv = AC_GetString(ac, &cur, NULL, AC_F_NOADVANCE);

    if (rv == AC_OK && !strcasecmp("VSIM", cur)) {
      // Hit VSIM, we're done with search options
      break;
    }
    if (rv == AC_OK && !strcasecmp("DIALECT", cur)) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, DIALECT_ERROR_MSG);
      return REDISMODULE_ERR;
    }

    // Unknown argument that's not VSIM - this is an error
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_ARG_UNRECOGNIZED, "Unknown argument", " `%s` in SEARCH", cur);
    return REDISMODULE_ERR;
  }
  if (searchOpts->scoreAlias) {
    AREQ_AddRequestFlags(sreq, QEXEC_F_SEND_SCORES_AS_FIELD);
  }

  return REDISMODULE_OK;
}

static int parseShardKRatioClause(ArgsCursor *ac, ParsedVectorData *pvd,
                                  QueryError *status) {
  // VSIM @vectorfield vector KNN <nargs> ... SHARD_K_RATIO <ratio>
  //                                          ^
  if (AC_IsAtEnd(ac)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing argument value for SHARD_K_RATIO");
    return REDISMODULE_ERR;
  }

  const char *ratioStr;
  size_t ratioStrLen;
  ratioStr = AC_GetStringNC(ac, &ratioStrLen);
  double shardKRatio;
  if (!validateShardKRatio(ratioStr, &shardKRatio, status)) {
    return REDISMODULE_ERR;
  }

  // Add as QueryAttribute (will be applied to VectorQuery via QueryNode_ApplyAttributes)
  QueryAttribute attr = {
    .name = SHARD_K_RATIO_ATTR,
    .namelen = strlen(SHARD_K_RATIO_ATTR),
    .value = rm_strndup(ratioStr, ratioStrLen),
    .vallen = ratioStrLen
  };
  pvd->attributes = array_ensure_append_1(pvd->attributes, attr);
  return REDISMODULE_OK;
}

static int parseRerankClause(ArgsCursor *ac, VectorQuery *vq, bool *hasRerank, QueryError *status) {
  if (*hasRerank) {
    QueryError_SetError(status, QUERY_ERROR_CODE_DUP_PARAM, "Duplicate RERANK argument");
    return REDISMODULE_ERR;
  }
  if (CheckEnd(ac, "RERANK", status) == REDISMODULE_ERR) {
    return REDISMODULE_ERR;
  }
  size_t valueLen;
  const char *value = AC_GetStringNC(ac, &valueLen);
  addVectorQueryParam(vq, VECSIM_RERANK, sizeof(VECSIM_RERANK) - 1, value, valueLen);
  *hasRerank = true;
  return REDISMODULE_OK;
}

static int parseKNNClause(ArgsCursor *ac, VectorQuery *vq, ParsedVectorData *pvd, QueryError *status) {
  // VSIM @vectorfield vector KNN ...
  //                              ^
  if (AC_IsAtEnd(ac)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing argument count");
    return REDISMODULE_ERR;
  }
  // Try to get number of arguments
  unsigned int argumentCount;
  if (AC_GetUnsigned(ac, &argumentCount, 0) != AC_OK ) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid argument count: expected an unsigned integer");
    return REDISMODULE_ERR;
  } else if (argumentCount == 0 || argumentCount % 2 != 0) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, "Invalid argument count", ": %u (must be a positive even number for key/value pairs)", argumentCount);
    return REDISMODULE_ERR;
  }

  bool hasEF = false;
  bool hasRerank = false;
  bool hasShardKRatio = false;
  RS_ASSERT(pvd->vectorScoreFieldAlias == NULL);

  for (int i=0; i<argumentCount; i+=2) {
    if (AC_IsAtEnd(ac)) {
      setExpectedArgumentsError(status, argumentCount, i);
      return REDISMODULE_ERR;
    }

    if (AC_AdvanceIfMatch(ac, "K")) {
      if (pvd->hasExplicitK) { // codespell:ignore
        QueryError_SetError(status, QUERY_ERROR_CODE_DUP_PARAM, "Duplicate K argument");
        return REDISMODULE_ERR;
      }
      if (CheckEnd(ac, "K", status) == REDISMODULE_ERR) return REDISMODULE_ERR;
      long long kValue;
      if (AC_GetLongLong(ac, &kValue, AC_F_GE1) != AC_OK) {
        QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Invalid K value");
        return REDISMODULE_ERR;
      }
      size_t k = (size_t)kValue;
      if (k > MAX_KNN_K) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT,
          VECSIM_KNN_K_TOO_LARGE_ERR_MSG ", max supported K value is %zu", (size_t)MAX_KNN_K);
        return REDISMODULE_ERR;
      }
      vq->knn.k = k;
      pvd->hasExplicitK = true;

    } else if (AC_AdvanceIfMatch(ac, "EF_RUNTIME")) {
      if (hasEF) {
        QueryError_SetError(status, QUERY_ERROR_CODE_DUP_PARAM, "Duplicate EF_RUNTIME argument");
        return REDISMODULE_ERR;
      }
      if (CheckEnd(ac, "EF_RUNTIME", status) == REDISMODULE_ERR) return REDISMODULE_ERR;
      long long efValue;
      if (AC_GetLongLong(ac, &efValue, AC_F_GE1 | AC_F_NOADVANCE) != AC_OK) {
        QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Invalid EF_RUNTIME value");
        return REDISMODULE_ERR;
      }
      const char *value;
      size_t valueLen;
      value = AC_GetStringNC(ac, &valueLen);
      // Add directly to VectorQuery params
      addVectorQueryParam(vq, VECSIM_EFRUNTIME, strlen(VECSIM_EFRUNTIME), value, valueLen);
      hasEF = true;

    } else if (AC_AdvanceIfMatch(ac, "RERANK")) {
      if (parseRerankClause(ac, vq, &hasRerank, status) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
      }

    } else if (AC_AdvanceIfMatch(ac, "SHARD_K_RATIO")) {
      if (hasShardKRatio) {
        QueryError_SetError(status, QUERY_ERROR_CODE_DUP_PARAM, "Duplicate SHARD_K_RATIO argument");
        return REDISMODULE_ERR;
      }
      if (parseShardKRatioClause(ac, pvd, status) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
      }
      hasShardKRatio = true;

    } else {
      const char *current;
      AC_GetString(ac, &current, NULL, AC_F_NOADVANCE);
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_ARG_UNRECOGNIZED, "Unknown argument", " `%s` in KNN", current);
      return REDISMODULE_ERR;
    }
  }
  if (!pvd->hasExplicitK) { // codespell:ignore
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing required argument K");
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

static int parseRangeClause(ArgsCursor *ac, VectorQuery *vq, ParsedVectorData *pvd, QueryError *status) {
  // VSIM @vectorfield vector RANGE ...
  //                                ^
  if (AC_IsAtEnd(ac)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing argument count");
    return REDISMODULE_ERR;
  }
  // Try to get number of arguments
  unsigned int argumentCount;
  if (AC_GetUnsigned(ac, &argumentCount, 0) != AC_OK ) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid argument count: expected an unsigned integer");
    return REDISMODULE_ERR;
  } else if (argumentCount == 0 || argumentCount % 2 != 0) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, "Invalid argument count", ": %u (must be a positive even number for key/value pairs)", argumentCount);
    return REDISMODULE_ERR;
  }

  bool hasRadius = false;
  bool hasEpsilon = false;
  bool hasRerank = false;
  RS_ASSERT(pvd->vectorScoreFieldAlias == NULL);

  for (int i=0; i<argumentCount; i+=2) {
    if (AC_IsAtEnd(ac)) {
      setExpectedArgumentsError(status, argumentCount, i);
      return REDISMODULE_ERR;
    }

    if (AC_AdvanceIfMatch(ac, "RADIUS")) {
      if (hasRadius) {
        QueryError_SetError(status, QUERY_ERROR_CODE_DUP_PARAM, "Duplicate RADIUS argument");
        return REDISMODULE_ERR;
      }
      if (CheckEnd(ac, "RADIUS", status) == REDISMODULE_ERR) return REDISMODULE_ERR;
      double radiusValue;
      if (AC_GetDouble(ac, &radiusValue, AC_F_GE0) != AC_OK) {
        QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Invalid RADIUS value");
        return REDISMODULE_ERR;
      }
      vq->range.radius = radiusValue;
      hasRadius = true;

    } else if (AC_AdvanceIfMatch(ac, "EPSILON")) {
      if (hasEpsilon) {
        QueryError_SetError(status, QUERY_ERROR_CODE_DUP_PARAM, "Duplicate EPSILON argument");
        return REDISMODULE_ERR;
      }
      if (CheckEnd(ac, "EPSILON", status) == REDISMODULE_ERR) return REDISMODULE_ERR;
      double epsilonValue;
      if (AC_GetDouble(ac, &epsilonValue, AC_F_GE0 | AC_F_NOADVANCE) != AC_OK || epsilonValue == 0.0) {
        QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Invalid EPSILON value");
        return REDISMODULE_ERR;
      }
      const char *value;
      size_t valueLen;
      value = AC_GetStringNC(ac, &valueLen);
      // Add directly to VectorQuery params
      addVectorQueryParam(vq, VECSIM_EPSILON, strlen(VECSIM_EPSILON), value, valueLen);
      hasEpsilon = true;

    } else if (AC_AdvanceIfMatch(ac, "RERANK")) {
      if (parseRerankClause(ac, vq, &hasRerank, status) != REDISMODULE_OK) {
        return REDISMODULE_ERR;
      }

    } else {
      const char *current;
      AC_GetString(ac, &current, NULL, AC_F_NOADVANCE);
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_ARG_UNRECOGNIZED, "Unknown argument", " `%s` in RANGE", current);
      return REDISMODULE_ERR;
    }
  }
  if (!hasRadius) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing required argument RADIUS");
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

static int parseFilterClause(ArgsCursor *ac, AREQ *vreq, ParsedVectorData *pvd, QueryError *status, unsigned long long count) {
  // VSIM @vectorfield vector [KNN/RANGE ...] [FILTER <count> "filter-expression" [POLICY ADHOC/BATCHES] [BATCH_SIZE batch-size-value]]
  //                                                 ^

  ArgsCursor argCursor= {0};
  // The slice's base in root-cursor coordinates (AC_GetSlice anchors the
  // slice at the parent's current offset, then advances the parent).
  const uint32_t sliceBase = (uint32_t)ac->offset;
  int res = AC_GetSlice(ac, &argCursor, count);
  if (res == AC_ERR_NOARG) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, "Not enough arguments", " in %s, specified %llu but provided only %u", "FILTER", count, AC_NumRemaining(ac));
    return REDISMODULE_ERR;
  } else if (res != AC_OK) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_SYNTAX, "Bad arguments", " in %s: %s", "FILTER", AC_Strerror(res));
    return REDISMODULE_ERR;
  }

  // Parse filter-expression (required, positional): becomes the sub-request's
  // query argument.
  if (AC_IsAtEnd(&argCursor)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing filter-expression for FILTER");
    return REDISMODULE_ERR;
  }
  setSubQueryArg(vreq, sliceBase + (uint32_t)argCursor.offset);
  AC_Advance(&argCursor);

  // Use ArgParser for optional POLICY and BATCH_SIZE
  ArgParser *parser = ArgParser_New(&argCursor, "FILTER");
  if (!parser) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Failed to create argument parser for FILTER");
    return REDISMODULE_ERR;
  }

  // Parse POLICY (optional, enum)
  const char *policy = NULL;
  static const char *allowedPolicies[] = {"ADHOC", "BATCHES", NULL};
  ArgParser_AddStringV(parser, "POLICY", "Filter policy",
                      &policy, ARG_OPT_OPTIONAL,
                      ARG_OPT_ALLOWED_VALUES, allowedPolicies,
                      ARG_OPT_CALLBACK, handleFilterPolicy, pvd,
                      ARG_OPT_END);

  // Parse BATCH_SIZE (optional)
  const char *batchSize = NULL;
  ArgParser_AddStringV(parser, "BATCH_SIZE", "Batch size",
                      &batchSize, ARG_OPT_OPTIONAL,
                      ARG_OPT_CALLBACK, handleFilterBatchSize, pvd,
                      ARG_OPT_END);

  ArgParseResult result = ArgParser_Parse(parser);
  if (!result.success) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, ArgParser_GetErrorString(parser));
    ArgParser_Free(parser);
    return REDISMODULE_ERR;
  }

  ArgParser_Free(parser);
  return REDISMODULE_OK;
}

static int parseYieldScoreClause(ArgsCursor *ac, ParsedVectorData *pvd, QueryError *status) {
  // VSIM @vectorfield vector [KNN/RANGE ...] [FILTER ...] YIELD_SCORE_AS <alias>
  //                                                       ^
  if (pvd->vectorScoreFieldAlias != NULL) {
    QueryError_SetError(status, QUERY_ERROR_CODE_DUP_PARAM, "Duplicate YIELD_SCORE_AS argument");
    return REDISMODULE_ERR;
  }
  if (AC_IsAtEnd(ac)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing argument value for YIELD_SCORE_AS");
    return REDISMODULE_ERR;
  }
  const char *value;
  if (AC_GetString(ac, &value, NULL, 0) != AC_OK) {
    QueryError_SetError(status, QUERY_ERROR_CODE_BAD_VAL, "Invalid YIELD_SCORE_AS value");
    return REDISMODULE_ERR;
  }
  // Add as QueryAttribute (for query node processing, not vector-specific)
  QueryAttribute attr = {
    .name = YIELD_DISTANCE_ATTR,
    .namelen = strlen(YIELD_DISTANCE_ATTR),
    .value = rm_strdup(value),
    .vallen = strlen(value)
  };
  pvd->attributes = array_ensure_append_1(pvd->attributes, attr);
  pvd->vectorScoreFieldAlias = rm_strdup(value);

  return REDISMODULE_OK;
}

static int parseVectorSubquery(ArgsCursor *ac, AREQ *vreq, QueryError *status) {
  // Check for required VSIM keyword
  if (!AC_AdvanceIfMatch(ac, "VSIM")) {
    QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "VSIM argument is required");
    return REDISMODULE_ERR;
  }

  // Create ParsedVectorData struct at the beginning for cleaner error handling
  ParsedVectorData *pvd = rm_calloc(1, sizeof(ParsedVectorData));
  pvd->queryNodeFlags = QueryNode_YieldsDistance | QueryNode_HybridVectorSubqueryNode;

  // Allocate VectorQuery directly (params arrays will be created lazily by array_ensure_append_1)
  VectorQuery *vq = rm_calloc(1, sizeof(VectorQuery));
  pvd->query = vq;

  // Parse vector field name and store it for later resolution
  const char *fieldNameWithPrefix;
  size_t fieldNameLen;
  if (AC_GetString(ac, &fieldNameWithPrefix, &fieldNameLen, 0) != AC_OK) {
    QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Missing vector field name");
    goto error;
  }

  // Check if field name starts with @ prefix
  if (fieldNameLen == 0 || fieldNameWithPrefix[0] != '@') {
    QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Missing @ prefix for vector field name");
    goto error;
  }

  // Skip the @ prefix and store the field name
  pvd->fieldName = fieldNameWithPrefix + 1;

  const char *vectorParam;
  size_t vectorParamLen;
  if (AC_GetString(ac, &vectorParam, &vectorParamLen, 0) != AC_OK) {
    QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Missing vector argument");
    goto error;
  }

  if (vectorParam[0] == '$') {
    // PARAMETER CASE: store parameter name for later resolution
    vectorParam++;  // Skip '$'
    vectorParamLen--;  // Adjust length for skipped '$'
    pvd->isParameter = true;
  } else {
    QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Invalid vector argument, expected a parameter name starting with $");
    goto error;
  }

  // Set default KNN values before checking for more arguments
  vq->type = VECSIM_QT_KNN;
  vq->knn.k = HYBRID_DEFAULT_KNN_K;
  vq->knn.order = BY_SCORE;
  pvd->hasExplicitK = false;

  if (AC_IsAtEnd(ac)) goto final;

  // Parse optional KNN or RANGE clause
  if (AC_AdvanceIfMatch(ac, "KNN")) {
    if (parseKNNClause(ac, vq, pvd, status) != REDISMODULE_OK) {
      goto error;
    }
    vq->type = VECSIM_QT_KNN;
    vq->knn.order = BY_SCORE;
  } else if (AC_AdvanceIfMatch(ac, "RANGE")) {
    if (parseRangeClause(ac, vq, pvd, status) != REDISMODULE_OK) {
      goto error;
    }
    vq->type = VECSIM_QT_RANGE;
    // Default to BY_SCORE - the iterator returns results sorted by distance.
    // This will be changed to BY_ID below if an explicit FILTER clause is
    // provided, because filtering requires an intersection iterator that uses
    // SkipTo.
    vq->range.order = BY_SCORE;
  }

  // Check for optional FILTER clause - argument may not be in our scope
  if (AC_AdvanceIfMatch(ac, "FILTER")) {
    unsigned long long count = 0;
    if (AC_IsAtEnd(ac)) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing argument count for FILTER");
      goto error;
    }
    if (AC_GetUnsignedLongLong(ac, &count, 0) != AC_OK) {
      // it's a string, not a number, preserving some degree of backward compatibility
      if (AC_IsAtEnd(ac)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Invalid filter-expression for FILTER");
        goto error;
      }
      setSubQueryArg(vreq, (uint32_t)ac->offset);
      AC_Advance(ac);
    } else if (parseFilterClause(ac, vreq, pvd, status, count) != REDISMODULE_OK) {
      goto error;
    }

    // RANGE queries with explicit FILTER need BY_ID ordering because the filter
    // creates a PHRASE node which uses an intersection iterator with SkipTo.
    // SkipTo requires child iterators to be sorted by document ID.
    if (vq->type == VECSIM_QT_RANGE) {
      vq->range.order = BY_ID;
    }
  }

  // Check for optional YIELD_SCORE_AS detecting duplicate arguments
  while (!AC_IsAtEnd(ac) && AC_AdvanceIfMatch(ac, "YIELD_SCORE_AS")) {
    if (parseYieldScoreClause(ac, pvd, status) != REDISMODULE_OK) {
      goto error;
    }
  }

  if (AC_AdvanceIfMatch(ac, "DIALECT")) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, DIALECT_ERROR_MSG);
    goto error;
  }

final:
  if (vreq->base.args.queryOffset == QUERY_OFFSET_NONE) {
    pvd->skipFilterIntegration = true;
  }

  // Set vector data in VectorQuery based on type (KNN vs RANGE)
  // The type should be set by now from parseKNNClause or parseRangeClause
  switch (vq->type) {
    case VECSIM_QT_KNN:
      vq->knn.vector = (void*)vectorParam;
      vq->knn.vecLen = vectorParamLen;
      vq->knn.shardWindowRatio = DEFAULT_SHARD_WINDOW_RATIO;
      break;
    case VECSIM_QT_RANGE:
      vq->range.vector = (void*)vectorParam;
      vq->range.vecLen = vectorParamLen;
      break;
  }

  // Set default scoreField using vector field name (can be done during parsing)
  VectorQuery_SetDefaultScoreField(vq, pvd->fieldName, strlen(pvd->fieldName));

  // Snapshot the fields used by EXPLAINSCORE wrapper rendering. applyVectorQuery
  // (called later by AREQ_ApplyContext) transfers `vq` ownership into the AST and
  // nulls pvd->query, so the explain plumbing reads from these copies instead.
  pvd->explainQueryType = vq->type;
  if (vq->type == VECSIM_QT_RANGE) {
    pvd->explainRangeRadius = vq->range.radius;
  }
  for (size_t i = 0; i < array_len(vq->params.params); i++) {
    const VecSimRawParam *p = &vq->params.params[i];
    if (p->name && p->nameLen == strlen(VECSIM_EPSILON) &&
        !strncasecmp(p->name, VECSIM_EPSILON, p->nameLen)) {
      pvd->explainRangeEpsilon = rm_malloc(p->valLen + 1);
      memcpy(pvd->explainRangeEpsilon, p->value, p->valLen);
      pvd->explainRangeEpsilon[p->valLen] = '\0';
      break;
    }
  }

  // Store the completed ParsedVectorData in AREQ
  vreq->parsedVectorData = pvd;

  return REDISMODULE_OK;

error:
  ParsedVectorData_Free(pvd);
  return REDISMODULE_ERR;
}

static void copyCursorConfig(CursorConfig *dest, const CursorConfig *src) {
  dest->maxIdle = src->maxIdle;
  dest->chunkSize = src->chunkSize;
}

// Helper function to copy hybrid request configuration to a single subquery
static void copyHybridConfigToSubquery(AREQ *subqueryRequest,
                                      ParseHybridCommandCtx *parsedCmdCtx,
                                      uint32_t mergeReqflags, size_t maxHybridResults,
                                      ProfileOptions profileOptions) {
  // Copy cursor configuration and flags if cursor is enabled
  if (mergeReqflags & QEXEC_F_IS_CURSOR) {
    // We need to turn on the cursor flag so the cursor id will be sent back when reading from the cursor
    subqueryRequest->reqflags |= QEXEC_F_IS_CURSOR;
    // Copy cursor configuration using the helper function
    copyCursorConfig(&subqueryRequest->base.cursorConfig, parsedCmdCtx->cursorConfig);
  }

  // Copy score sending flags if enabled
  if (mergeReqflags & QEXEC_F_SEND_SCORES) {
    subqueryRequest->reqflags |= QEXEC_F_SEND_SCORES;
  }

  // EXPLAINSCORE only makes sense on the text branch: the search scorer is
  // what allocates the per-result RSScoreExplain that the hybrid merger
  // wraps. The vector branch has no equivalent producer.
  if ((mergeReqflags & QEXEC_F_SEND_SCOREEXPLAIN) &&
      (subqueryRequest->reqflags & QEXEC_F_IS_HYBRID_SEARCH_SUBQUERY)) {
    subqueryRequest->reqflags |= QEXEC_F_SEND_SCOREEXPLAIN;
  }

  subqueryRequest->base.reqConfig = *parsedCmdCtx->reqConfig;
  subqueryRequest->base.limits.timeout.config = *parsedCmdCtx->timeoutConfig;

  // Copy max results limits
  subqueryRequest->maxSearchResults = maxHybridResults;
  subqueryRequest->maxAggregateResults = maxHybridResults;

  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(subqueryRequest);
  ApplyProfileOptions(qctx, &subqueryRequest->reqflags, profileOptions);
}

/**
 * Apply KNN K ≤ WINDOW constraint for RRF scoring to prevent wasteful computation.
 *
 * The RRF merger only considers the top WINDOW results from each component,
 * so having KNN K > WINDOW would fetch unnecessary results that won't be used.
 * This constraint is applied after all argument resolution (defaults, explicit values,
 * and LIMIT fallbacks) is complete.
 *
 * @param pvd The parsed vector data containing KNN arguments
 * @param hybridParams The hybrid parameters containing WINDOW settings
 */
static void applyKNNTopKWindowConstraint(ParsedVectorData *pvd,
                                 HybridPipelineParams *hybridParams) {
  // Apply K = min(K, WINDOW)  prevents wasteful computation
  if (pvd && pvd->query->type == VECSIM_QT_KNN) {
    size_t windowValue;
    if (hybridParams->scoringCtx->scoringType == HYBRID_SCORING_RRF) {
      windowValue = hybridParams->scoringCtx->rrfCtx.window;
    } else { // (hybridParams->scoringCtx->scoringType == HYBRID_SCORING_LINEAR) {
      windowValue = hybridParams->scoringCtx->linearCtx.window;
    }
    if (pvd->query->knn.k > windowValue) {
      pvd->query->knn.k = windowValue;
    }
  }
}

// Field names for implicit LOAD step
#define HYBRID_IMPLICIT_KEY_FIELDS "@" UNDERSCORE_KEY, "@" UNDERSCORE_SCORE
#define HYBRID_IMPLICIT_KEY_FIELD_COUNT 2

/**
 * Create implicit LOAD step when no explicit LOAD is specified.
 * Loads `@__key`, and optionally `@__score` when no explicit score alias is set.
 */
static PLN_LoadStep *createImplicitLoadStep(bool includeScore) {
    // Use static arrays for the field names - no memory management needed
    static const char *implicitArgvWithScore[] = {HYBRID_IMPLICIT_KEY_FIELDS};
    static const char *implicitArgvKeyOnly[] = {"@" UNDERSCORE_KEY};

    PLN_LoadStep *implicitLoadStep = rm_calloc(1, sizeof(PLN_LoadStep));

    // Set up base step properties - use standard loadDtor
    implicitLoadStep->base.type = PLN_T_LOAD;
    implicitLoadStep->base.alias = NULL;
    implicitLoadStep->base.flags = PLN_F_IMPLICIT_LOAD;
    implicitLoadStep->base.dtor = loadDtor; // Use standard destructor

    // Create ArgsCursor with static array - no memory management needed
    if (includeScore) {
      ArgsCursor_InitCString(&implicitLoadStep->args, implicitArgvWithScore,
                             HYBRID_IMPLICIT_KEY_FIELD_COUNT);
    } else {
      ArgsCursor_InitCString(&implicitLoadStep->args, implicitArgvKeyOnly, 1);
    }

    // Pre-allocate keys array for the number of fields to load
    implicitLoadStep->nkeys = 0;
    implicitLoadStep->keys = rm_calloc(implicitLoadStep->args.argc, sizeof(RLookupKey*));

    return implicitLoadStep;
}

static bool argMatchesField(const char *arg, size_t len, const char *name, size_t nameLen) {
    if (len > 0 && arg[0] == '@') {
      arg++;
      len--;
    }
    return len == nameLen && memcmp(arg, name, nameLen) == 0;
}

static bool exprReferencesField(const RSExpr *expr, const char *name, size_t nameLen) {
    if (!expr) {
      return false;
    }
    switch (expr->t) {
      case RSExpr_Property:
        return expr->property.key && strlen(expr->property.key) == nameLen &&
               memcmp(expr->property.key, name, nameLen) == 0;
      case RSExpr_Op:
        return exprReferencesField(expr->op.left, name, nameLen) ||
               exprReferencesField(expr->op.right, name, nameLen);
      case RSExpr_Predicate:
        return exprReferencesField(expr->pred.left, name, nameLen) ||
               exprReferencesField(expr->pred.right, name, nameLen);
      case RSExpr_Inverted:
        return exprReferencesField(expr->inverted.child, name, nameLen);
      case RSExpr_Function:
        if (expr->func.args) {
          for (size_t i = 0; i < expr->func.args->len; i++) {
            if (exprReferencesField(expr->func.args->args[i], name, nameLen)) {
              return true;
            }
          }
        }
        return false;
      case RSExpr_Literal:
        return false;
    }
    return false;
}

static bool mapFilterReferencesField(const PLN_MapFilterStep *mstp, const char *name,
                                     size_t nameLen) {
    if (!mstp->expr) {
      return false;
    }
    QueryError parseErr = QueryError_Default();
    RSExpr *parsed = ExprAST_Parse(mstp->expr, &parseErr);
    QueryError_ClearError(&parseErr);
    if (!parsed) {
      return false;
    }
    const bool found = exprReferencesField(parsed, name, nameLen);
    ExprAST_Free(parsed);
    return found;
}

static bool groupStepCollectsAllFields(const PLN_GroupStep *gstp) {
    for (size_t i = 0; i < array_len(gstp->reducers); i++) {
      const PLN_Reducer *pr = &gstp->reducers[i];
      if (!pr->name || strcasecmp(pr->name, "COLLECT") != 0) {
        continue;
      }
      ArgsCursor ac = pr->args;
      while (!AC_IsAtEnd(&ac)) {
        size_t len = 0;
        const char *arg = AC_GetStringNC(&ac, &len);
        if (arg && len == 1 && arg[0] == '*') {
          return true;
        }
      }
    }
    return false;
}

/**
 * Returns true if `stp` reads or overwrites `name`.
 * Checking APPLY's output alias prevents a later LOAD from overwriting `APPLY ... AS <name>`.
 */
static bool stepDependsOnField(const PLN_BaseStep *stp, const char *name, size_t nameLen) {
    switch (stp->type) {
      case PLN_T_APPLY:
        if (stp->alias && strlen(stp->alias) == nameLen &&
            memcmp(stp->alias, name, nameLen) == 0) {
          return true;
        }
        // fallthrough
      case PLN_T_FILTER:
        return mapFilterReferencesField((const PLN_MapFilterStep *)stp, name, nameLen);
      case PLN_T_ARRANGE: {
        const PLN_ArrangeStep *astp = (const PLN_ArrangeStep *)stp;
        for (size_t i = 0; i < array_len(astp->sortKeys); i++) {
          if (astp->sortKeys[i] && strlen(astp->sortKeys[i]) == nameLen &&
              memcmp(astp->sortKeys[i], name, nameLen) == 0) {
            return true;
          }
        }
        return false;
      }
      case PLN_T_GROUP: {
        const PLN_GroupStep *gstp = (const PLN_GroupStep *)stp;
        if (groupStepCollectsAllFields(gstp)) {
          return true;
        }
        arrayof(const char *) props = PLNGroupStep_GetProperties(gstp);
        for (size_t i = 0; i < array_len(props); i++) {
          if (props[i] && argMatchesField(props[i], strlen(props[i]), name, nameLen)) {
            return true;
          }
        }
        for (size_t i = 0; i < array_len(gstp->reducers); i++) {
          const PLN_Reducer *pr = &gstp->reducers[i];
          ArgsCursor ac = pr->args;
          while (!AC_IsAtEnd(&ac)) {
            size_t len = 0;
            const char *arg = AC_GetStringNC(&ac, &len);
            if (arg && argMatchesField(arg, len, name, nameLen)) {
              return true;
            }
          }
        }
        return false;
      }
      default:
        return false;
    }
}

static bool tailPlanReferencesKey(const AGGPlan *tailPlan) {
    for (const DLLIST_node *nn = tailPlan->steps.next; nn != &tailPlan->steps; nn = nn->next) {
      const PLN_BaseStep *stp = DLLIST_ITEM(nn, PLN_BaseStep, llnodePln);
      if (stepDependsOnField(stp, UNDERSCORE_KEY, sizeof(UNDERSCORE_KEY) - 1)) {
        return true;
      }
    }
    return false;
}

static bool stepRequiresLoadAll(const PLN_BaseStep *stp, const IndexSpec *spec) {
    switch (stp->type) {
      case PLN_T_GROUP:
      case PLN_T_APPLY:
      case PLN_T_FILTER:
        return true;
      case PLN_T_ARRANGE: {
        const PLN_ArrangeStep *astp = (const PLN_ArrangeStep *)stp;
        for (size_t i = 0; i < array_len(astp->sortKeys); i++) {
          const char *key = astp->sortKeys[i];
          if (!key) {
            continue;
          }
          if (!spec || !IndexSpec_GetFieldWithLength(spec, key, strlen(key))) {
            return true;
          }
        }
        return false;
      }
      default:
        return false;
    }
}

static bool stepDependsOnLoadStep(const PLN_BaseStep *stp, const PLN_LoadStep *lstp,
                                  const IndexSpec *spec, bool hasScoreAlias) {
    if (stp->type == PLN_T_GROUP) {
      // LOAD cannot execute after GROUPBY (rows are aggregates, not documents).
      return true;
    }
    if (lstp->base.flags & PLN_F_LOAD_ALL) {
      return stepRequiresLoadAll(stp, spec);
    }
    ArgsCursor ac = lstp->args;
    while (!AC_IsAtEnd(&ac)) {
      PLN_LoadArg arg = {0};
      if (PLNLoadStep_NextArg(&ac, false, &arg, NULL) != REDISMODULE_OK) {
        break;
      }
      // `@__score` is written by RPHybridMerger (not RPLoader) when no YIELD_SCORE_AS is set.
      if (!hasScoreAlias &&
          arg.pathLen == sizeof(UNDERSCORE_SCORE) - 1 &&
          memcmp(arg.path, UNDERSCORE_SCORE, arg.pathLen) == 0 &&
          arg.nameLen == sizeof(UNDERSCORE_SCORE) - 1 &&
          memcmp(arg.name, UNDERSCORE_SCORE, arg.nameLen) == 0) {
        continue;
      }
      if (stepDependsOnField(stp, arg.name, arg.nameLen)) {
        return true;
      }
    }
    return false;
}

/**
 * Handle load step placement for hybrid search pipelines.
 *
 * In cluster mode (coordinator + shard), the coordinator has no local keyspace,
 * so every LOAD step is removed from `tailPlan` and cloned onto both the search
 * and vector subquery plans (or an implicit `@__key, @__score` LOAD is added to
 * both subqueries when no explicit LOAD was given).
 *
 * In standalone mode, `tailPlan` has local keyspace access through each merged
 * result's `RSDocumentMetadata`: explicit LOAD steps remain on `tailPlan` at
 * their written positions (running once per merged doc, and after LIMIT when no
 * earlier step depends on their output). If an earlier APPLY/FILTER/SORTBY/GROUPBY
 * depends on (or overwrites) a field produced by a later LOAD, or a LOAD appears
 * after GROUPBY, that LOAD is moved just before the earliest dependent step on
 * `tailPlan` so standalone accepts the same clause orderings as cluster mode.
 * When no explicit LOAD was given, an implicit LOAD is placed on `tailPlan` —
 * after ARRANGE/LIMIT when nothing upstream depends on `@__key`, at the start of
 * `tailPlan` when a step reads/writes `@__key` (or `COLLECT FIELDS *`), or omitted
 * when GROUPBY replaces the output schema without referencing `@__key`.
 *
 * @param tailPlan The tail aggregation plan that may contain load steps
 * @param searchPlan The search subquery aggregation plan
 * @param vectorPlan The vector subquery aggregation plan
 * @param spec Index specification for schema field checks (may be NULL)
 * @param hoistLoadToSubqueries True for coordinator and shard parses; false for standalone
 * @param hasScoreAlias True when COMBINE specified YIELD_SCORE_AS
 */
static void handleLoadStepForHybridPipelines(AGGPlan *tailPlan, AGGPlan *searchPlan,
                                             AGGPlan *vectorPlan, const IndexSpec *spec,
                                             bool hoistLoadToSubqueries, bool hasScoreAlias) {
    if (!hoistLoadToSubqueries) {
      bool foundAnyLoadStep = false;
      for (DLLIST_node *nn = tailPlan->firstStep_s.base.llnodePln.next; nn != &tailPlan->steps; ) {
        DLLIST_node *next = nn->next;
        PLN_BaseStep *stp = DLLIST_ITEM(nn, PLN_BaseStep, llnodePln);
        if (stp->type == PLN_T_LOAD) {
          foundAnyLoadStep = true;
          PLN_LoadStep *lstp = (PLN_LoadStep *)stp;
          PLN_BaseStep *earliestDep = NULL;
          for (DLLIST_node *prev = tailPlan->firstStep_s.base.llnodePln.next; prev != nn;
               prev = prev->next) {
            PLN_BaseStep *cand = DLLIST_ITEM(prev, PLN_BaseStep, llnodePln);
            if (stepDependsOnLoadStep(cand, lstp, spec, hasScoreAlias)) {
              earliestDep = cand;
              break;
            }
          }
          if (earliestDep) {
            PLN_BaseStep *anchor = PLN_PREV_STEP(earliestDep);
            AGPLN_PopStep(&lstp->base);
            AGPLN_AddAfter(tailPlan, anchor, &lstp->base);
          }
        }
        nn = next;
      }
      if (foundAnyLoadStep) {
        return;
      }

      const bool hasGroupBy = AGPLN_FindStep(tailPlan, NULL, NULL, PLN_T_GROUP) != NULL;
      const bool referencesKey = tailPlanReferencesKey(tailPlan);
      if (hasGroupBy && !referencesKey) {
        return;
      }

      PLN_LoadStep *implicitLoad = createImplicitLoadStep(!hasScoreAlias);
      if (hasGroupBy || referencesKey) {
        AGPLN_AddAfter(tailPlan, &tailPlan->firstStep_s.base, &implicitLoad->base);
      } else {
        AGPLN_AddStep(tailPlan, &implicitLoad->base);
      }
      return;
    }

    PLN_LoadStep *loadStep;
    bool foundAnyLoadStep = false;

    // Move all load steps found in the tail plan to the search and vector pipelines
    while ((loadStep = (PLN_LoadStep *)AGPLN_FindStep(tailPlan, NULL, NULL, PLN_T_LOAD)) != NULL) {
        foundAnyLoadStep = true;
        // Pop the load step from the tail plan
        AGPLN_PopStep(&loadStep->base);
        // Clone it to both search and vector pipelines
        AGPLN_AddStep(searchPlan, &PLNLoadStep_Clone(loadStep)->base);
        AGPLN_AddStep(vectorPlan, &PLNLoadStep_Clone(loadStep)->base);
        // Free the source load step
        loadStep->base.dtor(&loadStep->base);
    }

    // If no load steps were found, create an implicit one
    if (!foundAnyLoadStep) {
        loadStep = createImplicitLoadStep(true);
        AGPLN_AddStep(searchPlan, &PLNLoadStep_Clone(loadStep)->base);
        AGPLN_AddStep(vectorPlan, &PLNLoadStep_Clone(loadStep)->base);
        // Free the source load step
        loadStep->base.dtor(&loadStep->base);
    }
}

/**
 * Parse the subqueries count at the beginning of the FT.HYBRID command.
 *
 * Expected position in command:
 *   FT.HYBRID <index> <subqueries_count> SEARCH ...
 *                    ^
 *
 * Currently supports only 2 subqueries. We also support the old format without
 * the subqueries count for backward compatibility:
 *   FT.HYBRID <index> SEARCH <query> VSIM <vector_args>
 *
 * @param ac ArgsCursor for parsing - should be right after the index name
 * @param status Output parameter for error reporting
 * @return true if parsing succeeded, false if an error occurred (error is set in status)
 */
static bool parseSubqueriesCount(ArgsCursor *ac, QueryError *status) {
  if (AC_IsAtEnd(ac)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Missing subqueries count for FT.HYBRID");
    return false;
  }

  unsigned int subqueriesCount = 0;
  bool hasSubqueryCount = AC_GetUnsigned(ac, &subqueriesCount, AC_F_GE1) == AC_OK; // Advances the cursor only if parsing succeeded

  if (hasSubqueryCount) {
    if (subqueriesCount != HYBRID_REQUEST_NUM_SUBQUERIES) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "FT.HYBRID currently supports only two subqueries");
      return false;
    } else if (!AC_AdvanceIfMatch(ac, "SEARCH")) {
      QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "SEARCH keyword is required");
      return false;
    }
  } else if (!AC_AdvanceIfMatch(ac, "SEARCH")) { // Old format: FT.HYBRID <index> <search_query> <vsim_query>
    // error according to the new format
    QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Invalid subqueries count: expected an unsigned integer");
    return false;
  }

  return true;
}

/**
 * Parse FT.HYBRID command arguments and build a complete HybridRequest structure.
 *
 * Expected format: FT.HYBRID <index> SEARCH <query> [SCORER <scorer>] VSIM <vector_args>
 *                  [COMBINE <method> [params]] [aggregation_options]
 *
 * Can be called from the main thread or from a background thread. (Note: access RSGlobalConfig which is not thread safe)
 *
 * @param ctx Redis module context
 * @param ac ArgsCursor for parsing command arguments - should start after the index name
 * @param sctx Search context for the index (takes ownership)
 * @param parsedCmdCtx Parsed command context containing AREQs and pipeline parameters
 * @param status Output parameter for error reporting
 * @param parseMode Execution context (standalone, shard, or coordinator)
 * @return REDISMODULE_OK on success, REDISMODULE_ERR on error
 */
int parseHybridCommand(RedisModuleCtx *ctx, ArgsCursor *ac,
                       RedisSearchCtx *sctx, ParseHybridCommandCtx *parsedCmdCtx,
                       QueryError *status, HybridParseMode parseMode, ProfileOptions profileOptions) {
  REDISMODULE_NOT_USED(ctx);
  const bool internal = (parseMode == HYBRID_PARSE_SHARD);
  const bool hoistLoadToSubqueries = (parseMode != HYBRID_PARSE_STANDALONE);
  HybridPipelineParams *hybridParams = parsedCmdCtx->hybridParams;
  hybridParams->scoringCtx = HybridScoringContext_NewDefault();

  // Individual variables used for parsing the tail of the command
  uint32_t *mergeReqflags = &hybridParams->aggregationParams.common.reqflags;

  // Don't expect any flag to be on yet
  RS_ASSERT(*mergeReqflags == 0);
  ApplyProfileFlags(mergeReqflags, profileOptions);

  // Use default dialect if > 1, otherwise use dialect 2
  if (parsedCmdCtx->reqConfig->dialectVersion < MIN_HYBRID_DIALECT) {
    parsedCmdCtx->reqConfig->dialectVersion = MIN_HYBRID_DIALECT;
  }
  parsedCmdCtx->search->base.reqConfig.dialectVersion = parsedCmdCtx->reqConfig->dialectVersion;
  parsedCmdCtx->vector->base.reqConfig.dialectVersion = parsedCmdCtx->reqConfig->dialectVersion;

  RSSearchOptions mergeSearchopts = {0};
  RSSearchOptions_Init(&mergeSearchopts);
  size_t maxHybridResults = RSGlobalConfig.maxSearchResults;

  AREQ *vectorRequest = parsedCmdCtx->vector;
  AREQ *searchRequest = parsedCmdCtx->search;

  searchRequest->reqflags |= QEXEC_F_IS_HYBRID_SEARCH_SUBQUERY;
  vectorRequest->reqflags |= QEXEC_F_IS_HYBRID_VECTOR_AGGREGATE_SUBQUERY;
  if (internal) {
    searchRequest->reqflags |= QEXEC_F_INTERNAL;
    vectorRequest->reqflags |= QEXEC_F_INTERNAL;
  }

  searchRequest->ast.validationFlags |= QAST_NO_VECTOR;
  vectorRequest->ast.validationFlags |= QAST_NO_WEIGHT | QAST_NO_VECTOR;

  // Slot ranges info for distributed execution
  const RedisModuleSlotRangeArray *requestSlotRanges = NULL;
  uint32_t keySpaceVersion = INVALID_KEYSPACE_VERSION;

  // Declare variables used after goto statements to avoid "jump skips variable initialization" errors
  const char *vectorScoreFieldAlias = NULL;
  PLN_VectorNormalizerStep *vnStep = NULL;
  PLN_ArrangeStep *arrangeStep = NULL;
  AggregationPipelineParams params;
  HybridParseContext hybridParseCtx;

  if (!parseSubqueriesCount(ac, status)) {
    goto error;
  }

  if (parseSearchSubquery(ac, searchRequest, status) != REDISMODULE_OK) {
    goto error;
  }

  if (parseVectorSubquery(ac, vectorRequest, status) != REDISMODULE_OK) {
    goto error;
  }

  hybridParseCtx = (HybridParseContext){
      .status = status,
      .specifiedArgs = 0,
      .hybridScoringCtx = hybridParams->scoringCtx,
      .numSubqueries = HYBRID_REQUEST_NUM_SUBQUERIES,
      .plan = parsedCmdCtx->tailPlan,
      .reqFlags = mergeReqflags,
      .searchopts = &mergeSearchopts,
      .cursorConfig = parsedCmdCtx->cursorConfig,
      .reqConfig = parsedCmdCtx->reqConfig,
      .timeoutConfig = parsedCmdCtx->timeoutConfig,
      .maxResults = &maxHybridResults,
      .querySlots = &requestSlotRanges,
      .keySpaceVersion = &keySpaceVersion,
      .coordDispatchTime = parsedCmdCtx->coordDispatchTime,
  };
  if (HybridParseOptionalArgs(&hybridParseCtx, ac, internal) != REDISMODULE_OK) {
    goto error;
  }

  // No COMBINE clause means the context is the default RRF. Its window never
  // passed through the COMBINE arg parser, so clamp it to the same limit here.
  if (!(hybridParseCtx.specifiedArgs & SPECIFIED_ARG_COMBINE)) {
    RS_ASSERT(hybridParams->scoringCtx->scoringType == HYBRID_SCORING_RRF);
    const size_t maxWindow = MIN(MAX_HYBRID_WINDOW, maxHybridResults);
    if (hybridParams->scoringCtx->rrfCtx.window > maxWindow) {
      hybridParams->scoringCtx->rrfCtx.window = maxWindow;
    }
  }

  // Record whether TIMEOUT was explicitly given, and capture the client's value
  // BEFORE the foreground-timeout cap below, so the coordinator can forward the
  // exact client timeout to shards without re-scanning argv.
  parsedCmdCtx->timeoutSpecified = (hybridParseCtx.specifiedArgs & SPECIFIED_ARG_TIMEOUT) != 0;
  parsedCmdCtx->clientTimeoutMS = parsedCmdCtx->timeoutConfig->queryTimeoutMS;

  // Cap the effective query timeout to search-_max-foreground-timeout-limit
  // when the limit is active. The hybrid request has a timeout configuration
  // that is later copied into both subqueries through copyHybridConfigToSubquery.
  // finishSendChunkReply_hybrid reads the cap flag from the search subquery
  // only, so the flag is set on searchRequest alone.
  if (RSConfig_CapQueryTimeoutToForegroundLimit(&parsedCmdCtx->timeoutConfig->queryTimeoutMS)) {
    searchRequest->stateflags |= QEXEC_S_MAX_TIMEOUT_CAPPED;
  }

  // Set slots info in both subqueries
  if (internal) {
    if (!requestSlotRanges) {
      // Coordinators older than 8.4 do not send a slots specification. Fall back to the
      // current local slots so rolling upgrades across the 8.4 boundary keep working.
      requestSlotRanges = ASM_FallbackToLocalSlots(ctx, &keySpaceVersion);
    }
    vectorRequest->querySlots = SlotRangeArray_Clone(requestSlotRanges);
    vectorRequest->keySpaceVersion = keySpaceVersion;
    if (vectorRequest->keySpaceVersion != INVALID_KEYSPACE_VERSION) {
      ASM_KeySpaceVersionTracker_IncreaseQueryCount(keySpaceVersion);
    }
    searchRequest->querySlots = requestSlotRanges;
    searchRequest->keySpaceVersion = keySpaceVersion;
    if (searchRequest->keySpaceVersion != INVALID_KEYSPACE_VERSION) {
      ASM_KeySpaceVersionTracker_IncreaseQueryCount(keySpaceVersion);
    }
    requestSlotRanges = NULL; // ownership transferred
  }

  // If YIELD_SCORE_AS was specified, use its string (pass ownership from pvd to vnStep),
  // otherwise, store the vector score in a default key.
  if (vectorRequest->parsedVectorData->vectorScoreFieldAlias != NULL) {
    vectorScoreFieldAlias = vectorRequest->parsedVectorData->vectorScoreFieldAlias;
    vectorRequest->parsedVectorData->vectorScoreFieldAlias = NULL;
  } else {
    vectorScoreFieldAlias = VectorQuery_GetDefaultScoreFieldName(
      vectorRequest->parsedVectorData->fieldName,
      strlen(vectorRequest->parsedVectorData->fieldName)
    );
    vectorRequest->parsedVectorData->queryNodeFlags |= QueryNode_HideVectorDistanceField;
  }
  // Store the key string so it could fetch the distance from the RlookupRow
  vnStep = PLNVectorNormalizerStep_New(
    vectorRequest->parsedVectorData->fieldName,
    vectorScoreFieldAlias
  );
  AGPLN_AddStep(&vectorRequest->pipeline.ap, &vnStep->base);

  // Copy hybrid request configuration to each subquery
  copyHybridConfigToSubquery(searchRequest, parsedCmdCtx,
                            *mergeReqflags, maxHybridResults, profileOptions);
  copyHybridConfigToSubquery(vectorRequest, parsedCmdCtx,
                            *mergeReqflags, maxHybridResults, profileOptions);

  // Each subquery frees its own params dict, so one gets a clone and the other takes the original.
  if (mergeSearchopts.params) {
    searchRequest->searchopts.params = Param_DictClone(mergeSearchopts.params);
    vectorRequest->searchopts.params = mergeSearchopts.params;
    mergeSearchopts.params = NULL;
  }

  if ((hybridParseCtx.specifiedArgs & ~SPECIFIED_ARG_COMBINE) != 0) {
    *mergeReqflags |= QEXEC_F_IS_HYBRID_TAIL;

    if (QAST_EvalParams(&vectorRequest->ast, &vectorRequest->searchopts, 2, status) != REDISMODULE_OK) {
      goto error;
    }
  }

  // In the search subquery we want the sorter result processor to be in the upstream of the loader
  // This is because the sorter limits the number of results and can reduce the amount of work the loader needs to do
  // So it is important this is done before we add the load step to the subqueries plan
  arrangeStep = AGPLN_GetOrCreateArrangeStep(&parsedCmdCtx->search->pipeline.ap);
  if (hybridParams->scoringCtx->scoringType == HYBRID_SCORING_RRF) {
    arrangeStep->limit = hybridParams->scoringCtx->rrfCtx.window;
  } else {
    // hybridParams->scoringCtx->scoringType == HYBRID_SCORING_LINEAR
    arrangeStep->limit = hybridParams->scoringCtx->linearCtx.window;
  }

  if (!(*mergeReqflags & QEXEC_F_NO_SORT)) {
    // No NOSORT - add implicit sort-by-score before placing any standalone
    // implicit LOAD so the implicit LOAD runs after ARRANGE/LIMIT when safe.
    AGPLN_GetOrCreateArrangeStep(parsedCmdCtx->tailPlan);
  }

  // Handle load step placement for hybrid pipelines
  handleLoadStepForHybridPipelines(parsedCmdCtx->tailPlan, &searchRequest->pipeline.ap,
                                   &vectorRequest->pipeline.ap, sctx ? sctx->spec : NULL,
                                   hoistLoadToSubqueries, mergeSearchopts.scoreAlias != NULL);

  // Apply KNN K ≤ WINDOW constraint after all argument resolution is complete
  applyKNNTopKWindowConstraint(vectorRequest->parsedVectorData, hybridParams);

  if (hybridParseCtx.nprefixes &&
      !IndexSpec_IsCoherent(parsedCmdCtx->search->sctx->spec, hybridParseCtx.prefixes, hybridParseCtx.nprefixes)) {
    QueryError_SetError(status, QUERY_ERROR_CODE_MISMATCH, NULL);
    goto error;
  }

  // Apply context to each request
  if (AREQ_ApplyContext(searchRequest, searchRequest->sctx, status) != REDISMODULE_OK) {
    AddValidationErrorContext(searchRequest, status);
    goto error;
  }
  if (AREQ_ApplyContext(vectorRequest, vectorRequest->sctx, status) != REDISMODULE_OK) {
    AddValidationErrorContext(vectorRequest, status);
    goto error;
  }

  // Match the subqueries' dialect apiVersion so tail-side JSON loaders and reply
  // serialization stay consistent with shard execution.
  if (sctx) {
    sctx->apiVersion = parsedCmdCtx->reqConfig->dialectVersion;
  }

  // Build here, after AREQ_ApplyContext on both sub-queries: it has resolved the
  // search scorer name, and the vector ParsedVectorData snapshot is still intact
  // (the live VectorQuery is moved into the AST by the same call, so reading it
  // any later would be too late).
  if (*mergeReqflags & QEXEC_F_SEND_SCOREEXPLAIN) {
    hybridParams->explainCtx = HybridExplainContext_Build(searchRequest, vectorRequest);
  }

  // thread safe context
  params = (AggregationPipelineParams){
      .common =
          {
              .sctx = sctx,  // should be a separate context?
              .reqflags = *mergeReqflags | QEXEC_F_IS_HYBRID_TAIL,
              .optimizer = NULL,  // is it?
              .scoreAlias = mergeSearchopts.scoreAlias,
          },
      .outFields = NULL,
      .maxResultsLimit = maxHybridResults,
      .groupByLimits = GroupByLimits_Default(RSGlobalConfig.maxAggregateGroups),
      .language = searchRequest->searchopts.language,
  };

  hybridParams->aggregationParams = params;

  return REDISMODULE_OK;

error:
  if (requestSlotRanges) {
    rm_free((void *)requestSlotRanges);
  }
  if (mergeSearchopts.params) {
    Param_DictFree(mergeSearchopts.params);
  }
  HybridPipelineParams_Cleanup(hybridParams);
  return REDISMODULE_ERR;
}
