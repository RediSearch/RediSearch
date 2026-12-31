/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "coord_module.h"

#include <limits.h>
#include <math.h>
#include <string.h>
#include <strings.h>
#include <sys/param.h>

#include "aggregate/aggregate.h"
#include "aggregate/aggregate_debug.h"
#include "aggregate/reply_empty.h"
#include "asm_state_machine.h"
#include "commands.h"
#include "concurrent_ctx.h"
#include "coord/cluster_spell_check.h"
#include "coord/config.h"
#include "coord/debug_commands.h"
#include "coord/dist_aggregate.h"
#include "coord/dist_search.h"
#include "coord/dist_utils.h"
#include "coord/hybrid/dist_hybrid.h"
#include "coord/info_command.h"
#include "coord/index_list_command.h"
#include "coord/rmr/redis_cluster.h"
#include "coord/rmr/redise.h"
#include "coord/rmr/rmr.h"
#include "coord/search_reducer.h"
#include "fast_float/fast_float_strtod.h"
#include "hybrid/hybrid_debug.h"
#include "hybrid/hybrid_exec.h"
#include "index_shard_module.h"
#include "info/global_stats.h"
#include "info/info_command.h"
#include "module_utils.h"
#include "obfuscation/hidden.h"
#include "query.h"
#include "query_internal.h"
#include "query_memory.h"
#include "query_node.h"
#include "reply.h"
#include "resp3.h"
#include "rmalloc.h"
#include "rmutil/args.h"
#include "rmutil/strings.h"
#include "rmutil/util.h"
#include "triemap_ffi.h"
#include "util/arr/arr.h"
#include "util/dict/dict.h"

#define CEIL_DIV(a, b) ((a + b - 1) / b)

extern size_t NumShards;

static SearchRoles searchRoles;

void Coord_SetSearchRoles(SearchRoles roles) {
  searchRoles = roles;
}

static inline bool SearchCluster_Ready() {
  return NumShards != 0;
}

// Resolve under the GIL. The definition is retained and the local spec reference is borrowed.
static IndexSpecCache *lookupIndexDefinitionAndLocal(const char *indexName, StrongRef *localSpec) {
  if (searchRoles & IndexShardRole) {
    IndexLoadOptions options = {
        .nameC = indexName,
        .flags = INDEXSPEC_LOAD_NOCOUNTERINC | INDEXSPEC_LOAD_NOTIMERUPDATE,
    };
    *localSpec = Indexes_LoadIndexSpecUnsafeEx(&options);
    const IndexSpec *spec = StrongRef_Get(*localSpec);
    return spec && spec->spcache ? IndexSpec_GetSpecCache(spec) : NULL;
  }

  *localSpec = INVALID_STRONG_REF;
  HiddenString *name = NewHiddenString(indexName, strlen(indexName), false);
  IndexSpecCache *definition = Indexes_GetDefinition(name);
  HiddenString_Free(name, false);
  return definition;
}

static void refreshTemporaryIndex(StrongRef spec_ref) {
  const IndexSpec *spec = StrongRef_Get(spec_ref);
  if (spec && (spec->flags & Index_Temporary)) {
    IndexLoadOptions options = {.flags = INDEXSPEC_LOAD_NOCOUNTERINC};
    IndexSpec_OnAcquire(spec_ref, &options);
  }
}

static bool ACLUserMayAccessDefinition(RedisModuleCtx *ctx, const IndexSpecCache *definition) {
  size_t count;
  HiddenUnicodeString *const *prefixes = IndexDefinition_GetPrefixes(definition, &count);
  return ACLUserMayAccessPrefixes(ctx, prefixes, count);
}

/** A dummy command handler, for commands that are disabled when running the module in OSS
 * clusters
 * when it is not an internal OSS build. */
int DisabledCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return RedisModule_ReplyWithError(ctx, "Module Disabled in Open Source Redis");
}

// Proxy coordinator builds retain their existing runtime guard.
static RedisModuleCmdFunc SafeCmd(RedisModuleCmdFunc f) {
#ifdef RS_PROXY_COORDINATOR
  if (RS_IsEnterpriseServer() && !RS_UsesProxyCoordination()) {
    return DisabledCommandHandler;
  }
#endif
  return f;
}

static int RegisterCoordConfigSubCommands(RedisModuleCtx* ctx, RedisModuleCommand *configCommand) {
  RedisModuleCmdFunc func = SafeCmd(ConfigCommand);
  CONFIG_SUBCOMMANDS("FT.CONFIG", func, "readonly");
  return CreateSubCommands(ctx, configCommand, subcommands, sizeof(subcommands) / sizeof(SubCommand));
}

int Coord_RegisterDebugSubcommands(RedisModuleCtx *ctx, RedisModuleCommand *debugCommand) {
  int rc = (searchRoles & IndexShardRole) ? RegisterDebugCommands(debugCommand)
                                        : RegisterDebugCommandsForCoordinator(debugCommand);
  if (rc != REDISMODULE_OK) {
    return rc;
  }
  return RegisterCoordDebugCommands(debugCommand);
}

static void Coord_LoadingEvent(RedisModuleCtx *ctx, RedisModuleEvent event,
                               uint64_t subevent, void *data) {
  switch (subevent) {
    case REDISMODULE_SUBEVENT_LOADING_RDB_START:
    case REDISMODULE_SUBEVENT_LOADING_AOF_START:
    case REDISMODULE_SUBEVENT_LOADING_REPL_START:
      CursorList_Empty(&g_CursorsListCoord);
      // Refresh the query memory limit when Redis enters its loading grace period.
      QueryMemory_UpdateOomThreshold();
      break;
    case REDISMODULE_SUBEVENT_LOADING_ENDED:
    case REDISMODULE_SUBEVENT_LOADING_FAILED:
      QueryMemory_UpdateOomThreshold();
      break;
  }
}

void Coord_RegisterLoadingEvents(RedisModuleCtx *ctx) {
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Loading, Coord_LoadingEvent);
}

// A reducer that just merges N sets of strings by chaining them into one big array with no
// duplicates

int uniqueStringsReducer(struct MRCtx *mc, int count, MRReply **replies) {
  RedisModuleCtx *ctx = MRCtx_GetRedisCtx(mc);
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;

  MRReply *err = NULL;

  TrieMap *dict = NewTrieMap();
  int nArrs = 0;
  // Add all the set elements into the dedup dict
  for (int i = 0; i < count; i++) {
    if (replies[i] && (MRReply_Type(replies[i]) == MR_REPLY_ARRAY
    || MRReply_Type(replies[i]) == MR_REPLY_SET)) {
      nArrs++;
      for (size_t j = 0; j < MRReply_Length(replies[i]); j++) {
        size_t sl = 0;
        const char *s = MRReply_String(MRReply_ArrayElement(replies[i], j), &sl);
        if (s && sl) {
          TrieMap_Add(dict, s, sl, NULL, NULL);
        }
      }
    } else if (MRReply_Type(replies[i]) == MR_REPLY_ERROR && err == NULL) {
      err = replies[i];
    }
  }

  char *s = NULL;
  tm_len_t sl = 0;
  void *p = NULL;
  TrieMapIterator *it = NULL;

  // if there are no values - either reply with an empty set or an error
  if (TrieMap_NUniqueKeys(dict) == 0) {

    if (nArrs > 0) {
      // the sets were empty - return an empty set
      RedisModule_Reply_Set(reply);
      RedisModule_Reply_SetEnd(reply);
    } else {
      RedisModule_ReplyWithError(ctx, err ? MRReply_String(err, NULL) : "Could not perform query");
    }
    goto cleanup;
  }

  // Iterate the dict and reply with all values
  RedisModule_Reply_Set(reply);
    it = TrieMap_Iterate(dict);
    while (TrieMapIterator_Next(it, &s, &sl, &p)) {
      RedisModule_Reply_StringBuffer(reply, s, sl);
    }
    TrieMapIterator_Free(it);
  RedisModule_Reply_SetEnd(reply);

cleanup:
  TrieMap_Free(dict, NULL);
  RedisModule_EndReply(reply);

  return REDISMODULE_OK;
}

// A reducer that just merges N arrays of the same length, selecting the first non NULL reply from
// each

int mergeArraysReducer(struct MRCtx *mc, int count, MRReply **replies) {
  RedisModuleCtx *ctx = MRCtx_GetRedisCtx(mc);
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;

  for (size_t i = 0; i < count; ++i) {
    if (MRReply_Type(replies[i]) == MR_REPLY_ERROR) {
      // we got an error reply, something goes wrong so we return the error to the user.
      int rc = MR_ReplyWithMRReply(reply, replies[i]);
      RedisModule_EndReply(reply);
      return rc;
    }
  }

  int j = 0;
  int stillValid;
  do {
    // the number of still valid arrays in the response
    stillValid = 0;

    for (int i = 0; i < count; i++) {
      // if this is not an array - ignore it
      if (MRReply_Type(replies[i]) != MR_REPLY_ARRAY) continue;
      // if we've overshot the array length - ignore this one
      if (MRReply_Length(replies[i]) <= j) continue;
      // increase the number of valid replies
      stillValid++;

      // get the j element of array i
      MRReply *ele = MRReply_ArrayElement(replies[i], j);
      // if it's a valid response OR this is the last array we are scanning -
      // add this element to the merged array
      if (MRReply_Type(ele) != MR_REPLY_NIL || i + 1 == count) {
        // if this is the first reply - we need to crack open a new array reply
        if (j == 0) {
          RedisModule_Reply_Array(reply);
        }

        MR_ReplyWithMRReply(reply, ele);
        j++;
        break;
      }
    }
  } while (stillValid > 0);

  // j 0 means we could not process a single reply element from any reply
  if (j == 0) {
    int rc = RedisModule_Reply_Error(reply, "Could not process replies");
    RedisModule_EndReply(reply);
    return rc;
  }
  RedisModule_Reply_ArrayEnd(reply);

  RedisModule_EndReply(reply);
  return REDISMODULE_OK;
}

// a reducer that expects "OK" reply for all replies, and stops at the first error and returns it
int allOKReducer(struct MRCtx *mc, int count, MRReply **replies) {
  RedisModuleCtx *ctx = MRCtx_GetRedisCtx(mc);
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  bool isIntegerReply = false, isDoubleReply = false;
  long long integerReply = 0;
  double doubleReply = 0;

  if (count == 0) {
    RedisModule_Reply_Error(reply, "Could not distribute command");
    goto end;
  }
  for (int i = 0; i < count; i++) {
    if (MRReply_Type(replies[i]) == MR_REPLY_ERROR) {
      MR_ReplyWithMRReply(reply, replies[i]);
      goto end;
    }
    if (MRReply_Type(replies[i]) == MR_REPLY_INTEGER) {
      long long n = MRReply_Integer(replies[i]);
      if (!isIntegerReply) {
        integerReply = n;
        isIntegerReply = true;
      } else if (n != integerReply) {
        RedisModule_Reply_SimpleString(reply, "not all results are the same");
        goto end;
      }
    } else if (MRReply_Type(replies[i]) == MR_REPLY_DOUBLE) {
      double n = MRReply_Double(replies[i]);
      if (!isDoubleReply) {
        doubleReply = n;
        isDoubleReply = true;
      } else if (n != doubleReply) {
        RedisModule_Reply_SimpleString(reply, "not all results are the same");
        goto end;
      }
    }
  }

  if (isIntegerReply) {
    RedisModule_Reply_LongLong(reply, integerReply);
  } else if (isDoubleReply) {
    RedisModule_Reply_Double(reply, doubleReply);
  } else {
    RedisModule_Reply_SimpleString(reply, "OK");
  }

end:
  RedisModule_EndReply(reply);
  return REDISMODULE_OK;
}

specialCaseCtx* SpecialCaseCtx_New() {
  specialCaseCtx* ctx = rm_calloc(1, sizeof(specialCaseCtx));
  return ctx;
}

void SpecialCaseCtx_Free(specialCaseCtx* ctx) {
  if (!ctx) return;
  if(ctx->specialCaseType == SPECIAL_CASE_KNN) {
    QueryNode_Free(ctx->knn.queryNode);
  } else if(ctx->specialCaseType == SPECIAL_CASE_SORTBY) {
    rm_free((void*)ctx->sortby.sortKey);
  }
  rm_free(ctx);
}

static searchRequestCtx* searchRequestCtx_New(void) {
  return rm_calloc(1, sizeof(searchRequestCtx));
}

void searchRequestCtx_Free(searchRequestCtx *r) {
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("CoordSearchRequestFree");
#endif
  CoordSearchReducer_Free(r);
  if(r->specialCases) {
    size_t specialCasesLen = array_len(r->specialCases);
    for(size_t i = 0; i< specialCasesLen; i ++) {
      specialCaseCtx* ctx = r->specialCases[i];
      SpecialCaseCtx_Free(ctx);
    }
    array_free(r->specialCases);
  }
  if(r->requiredFields) {
    array_free(r->requiredFields);
  }
  IndexSpecCache_Decref(r->definition);
  if (r->spec_ref.rm) {
    WeakRef_Release(r->spec_ref);
  }
  QueryRequest_Destroy(&r->base);
  if (r->mrctx) {
    MRCtx_DecrRef(r->mrctx);
  }
  rm_free(r);
}


int rscParseProfile(searchRequestCtx *req, RedisModuleString **argv) {
  req->profileArgs = 0;
  if (RMUtil_ArgIndex("FT.PROFILE", argv, 1) != -1) {
    req->profileArgs += 2;
    rs_wall_clock_init(&req->profileClock);
    if (RMUtil_ArgIndex("LIMITED", argv + 3, 1) != -1) {
      req->profileLimited = 1;
      req->profileArgs++;
    }
    if (RMUtil_ArgIndex("QUERY", argv + 3, 2) == -1) {
      return REDISMODULE_ERR;
    }
  }
  return REDISMODULE_OK;
}

void setKNNSpecialCase(searchRequestCtx *req, specialCaseCtx *knn_ctx) {
  if(!req->specialCases) {
    req->specialCases = array_new(specialCaseCtx*, 1);
  }
  array_append(req->specialCases, knn_ctx);
  // Default: No SORTBY is given, or SORTBY is given by other field
  // When first sorting by different field, the topk vectors should be passed to the coordinator heap
  knn_ctx->knn.shouldSort = true;
  // We need to get K results from the shards
  // For example the command request SORTBY text_field LIMIT 2 3
  // In this case the top 5 results relevant for this sort might be the in the last 5 results of the TOPK
  long long requestedResultsCount = req->requestedResultsCount;
  req->requestedResultsCount = MAX(knn_ctx->knn.k, requestedResultsCount);
  if(array_len(req->specialCases) > 1) {
    specialCaseCtx* optionalSortCtx = req->specialCases[0];
    if(optionalSortCtx->specialCaseType == SPECIAL_CASE_SORTBY) {
      if(strcmp(optionalSortCtx->sortby.sortKey, knn_ctx->knn.fieldName) == 0){
        // If SORTBY is done by the vector score field, the coordinator will do it and no special operation is needed.
        knn_ctx->knn.shouldSort = false;
        // The requested results should be at most K
        req->requestedResultsCount = MIN(knn_ctx->knn.k, requestedResultsCount);
      }
    }
  }
}


// Prepare a TOPK special case, return a context with the required KNN fields if query is
// valid and contains KNN section, NULL otherwise (and set proper error in *status* if error
// was found).
specialCaseCtx *prepareOptionalTopKCase(const char *query_string, size_t query_len, dict *params, uint dialectVersion, QueryError *status) {
  QueryNode* queryNode = NULL;
  RedisSearchCtx sctx = {0};
  RSSearchOptions opts = {0};
  opts.params = params;
  QueryParseCtx qpCtx = {.raw = query_string,
                         .len = query_len,
                         .sctx = &sctx,
                         .opts = &opts,
                         .status = status,
#ifdef PARSER_DEBUG
                         .trace_log = NULL
#endif
  };

  // KNN queries are parsed only on dialect versions >=2
  queryNode = RSQuery_ParseRaw_v2(&qpCtx);
  QueryParseCtx_Cleanup(&qpCtx);
  if (QueryError_HasError(status) || queryNode == NULL) {
    // Query parsing failed.
    goto cleanup;
  }
  if (QueryNode_NumParams(queryNode) > 0 && !params) {
    // Query expects params, but no params were given.
    goto cleanup;
  }
  if (QueryNode_NumParams(queryNode) > 0) {
      int ret = QueryNode_EvalParamsCommon(params, queryNode, dialectVersion, status);
      if (ret != REDISMODULE_OK || QueryError_HasError(status)) {
        // Params evaluation failed.
        goto cleanup;
      }
  }

  if (queryNode->type == QN_VECTOR) {
    QueryVectorNode queryVectorNode = queryNode->vn;
    size_t k = queryVectorNode.vq->knn.k;
    if (k > MAX_KNN_K) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, VECSIM_KNN_K_TOO_LARGE_ERR_MSG ", max supported K value is %zu", MAX_KNN_K);
      goto cleanup;
    }
    specialCaseCtx *ctx = SpecialCaseCtx_New();
    ctx->knn.k = k;
    ctx->knn.fieldName = queryNode->opts.distField ? queryNode->opts.distField : queryVectorNode.vq->scoreField;
    ctx->knn.pq = NULL;
    ctx->knn.queryNode = queryNode;  // take ownership
    ctx->specialCaseType = SPECIAL_CASE_KNN;
    return ctx;
  }

cleanup:
  if (queryNode) {
    QueryNode_Free(queryNode);
  }
  return NULL;
}

int rscParseRequest(searchRequestCtx *req, RedisModuleString **argv, int argc, QueryError *status) {
  rs_wall_clock_init(&req->initClock);

  if (rscParseProfile(req, argv) != REDISMODULE_OK) {
    // Missing QUERY keyword is the only error that can occur in rscParseProfile
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "The QUERY keyword is expected");
    return REDISMODULE_ERR;
  }

  int argvOffset = 2 + req->profileArgs;
  if (argvOffset >= argc) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "No query string provided");
    return REDISMODULE_ERR;
  }
  req->base.args.queryOffset = argvOffset++;
  req->limit = 10;
  req->offset = 0;
  req->specialCases = NULL;
  req->requiredFields = NULL;
  req->withSortby = false;
  req->format = QEXEC_FORMAT_DEFAULT;

  // Single-pass argument parsing using ArgsCursor and ACArgSpec
  // This replaces multiple RMUtil_ArgExists/RMUtil_ArgIndex/RMUtil_ParseArgsAfter calls
  // with a single O(n) iteration through the arguments.
  int withScores = 0;
  int withExplainScores = 0;
  int withSortingKeys = 0;
  int noContent = 0;
  int withPayload = 0;
  long long numReturns = -1;  // -1 means RETURN was not specified
  ArgsCursor limitArgs = {0};
  ArgsCursor sortbyArgs = {0};
  ArgsCursor dialectArgs = {0};
  ArgsCursor formatArgs = {0};

  // Note: SORTBY captures only the field name. ASC/DESC is checked separately
  // because it's optional and we don't want to fail if it's missing.
  ACArgSpec specs[] = {
    {.name = "WITHSCORES",    .type = AC_ARGTYPE_BOOLFLAG, .target = &withScores},
    {.name = "EXPLAINSCORE",  .type = AC_ARGTYPE_BOOLFLAG, .target = &withExplainScores},
    {.name = "WITHSORTKEYS",  .type = AC_ARGTYPE_BOOLFLAG, .target = &withSortingKeys},
    {.name = "NOCONTENT",     .type = AC_ARGTYPE_BOOLFLAG, .target = &noContent},
    {.name = "WITHPAYLOADS",  .type = AC_ARGTYPE_BOOLFLAG, .target = &withPayload},
    {.name = "RETURN",        .type = AC_ARGTYPE_LLONG,    .target = &numReturns},
    {.name = "LIMIT",         .type = AC_ARGTYPE_SUBARGS_N, .target = &limitArgs, .slicelen = 2},
    {.name = "SORTBY",        .type = AC_ARGTYPE_SUBARGS_N, .target = &sortbyArgs, .slicelen = 1},
    {.name = "DIALECT",       .type = AC_ARGTYPE_SUBARGS_N, .target = &dialectArgs, .slicelen = 1},
    {.name = "FORMAT",        .type = AC_ARGTYPE_SUBARGS_N, .target = &formatArgs, .slicelen = 1},
    {NULL}  // Sentinel
  };

  ArgsCursor ac;
  ArgsCursor_InitRString(&ac, argv + argvOffset, argc - argvOffset);
  // Parse all known arguments in a single pass. Unknown arguments are skipped.
  // AC_ParseArgSpec returns AC_ERR_ENOENT for unknown args, which we handle by advancing.
  while (!AC_IsAtEnd(&ac)) {
    ACArgSpec *errSpec = NULL;
    int rv = AC_ParseArgSpec(&ac, specs, &errSpec);
    if (rv == AC_ERR_ENOENT) {
      // Unknown argument - skip it and continue
      AC_Advance(&ac);
    } else if (rv != AC_OK) {
      // Parse error (e.g., missing value for an argument)
      if (errSpec && errSpec->name) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Need an argument for %s", errSpec->name);
      } else {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Error parsing arguments");
      }
      return REDISMODULE_ERR;
    }
  }

  // Apply parsed values to request context
  req->withScores = withScores;
  req->withExplainScores = withExplainScores;
  req->withSortingKeys = withSortingKeys;
  req->noContent = noContent;
  req->withPayload = withPayload;

  // if RETURN 0 was specified, treat as NOCONTENT
  if (!req->noContent && numReturns >= 0 && numReturns <= 0) {
    req->noContent = 1;
  }

  // Parse LIMIT offset and count from captured sub-arguments
  if (AC_IsInitialized(&limitArgs) && limitArgs.argc >= 2) {
    AC_GetLongLong(&limitArgs, &req->offset, 0);
    AC_GetLongLong(&limitArgs, &req->limit, 0);
  }
  if (req->limit < 0 || req->offset < 0) {
    // Report the same error the shard's parser (`handleCommonArgs`) produces for a negative
    // LIMIT: it reads the values with AC_GetU64, which rejects negatives as non-numeric. Without
    // setting the error here, `rscParseRequest` returns an error with an empty status and the caller
    // replies success for a malformed command.
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "LIMIT needs two numeric arguments");
    return REDISMODULE_ERR;
  }
  if (req->limit == 0 && req->offset != 0) {
    // `LIMIT <non-zero offset> 0` is rejected here rather than by the shards: the fan-out below
    // only rewrites the shard LIMIT when `limit > 0`, so this combination would otherwise be sent
    // verbatim and each shard would reject it with the same error. Failing on the coordinator keeps
    // the reply identical to standalone (`handleCommonArgs`) without a round trip to the shards.
    QueryError_SetError(status, QUERY_ERROR_CODE_LIMIT,
                        "The `offset` of the LIMIT must be 0 when `num` is 0");
    return REDISMODULE_ERR;
  }
  req->requestedResultsCount = req->limit + req->offset;

  // Handle SORTBY special case
  if (AC_IsInitialized(&sortbyArgs) && sortbyArgs.argc >= 1) {
    req->withSortby = true;
    // Get the sort field name
    const char *sortKey = AC_GetStringNC(&sortbyArgs, NULL);
    if (!sortKey) {
      return REDISMODULE_ERR;
    }
    // Create sortby context
    specialCaseCtx *ctx = SpecialCaseCtx_New();
    ctx->specialCaseType = SPECIAL_CASE_SORTBY;
    ctx->sortby.sortKey = rm_strdup(sortKey);
    ctx->sortby.asc = true;
    req->sortAscending = true;

    // Check for ASC/DESC - the sortbyArgs.objs points to the field name,
    // so the next element (if exists) would be ASC/DESC
    // sortbyArgs.objs[0] is the field, sortbyArgs.objs[1] would be ASC/DESC if present
    // But we only captured 1 arg, so we need to check the original argv
    // The sortbyArgs.objs pointer points into the original argv array
    RedisModuleString **sortbyPtr = (RedisModuleString **)sortbyArgs.objs;
    // Check if there's an argument after the sort field in the original argv
    ptrdiff_t sortFieldIdx = sortbyPtr - argv;
    if (sortFieldIdx + 1 < argc) {
      size_t orderLen;
      const char *order = RedisModule_StringPtrLen(argv[sortFieldIdx + 1], &orderLen);
      if (orderLen == 4 && !strncasecmp(order, "DESC", 4)) {
        ctx->sortby.asc = false;
        req->sortAscending = false;
      }
    }

    if (!req->specialCases) {
      req->specialCases = array_new(specialCaseCtx*, 1);
    }
    array_append(req->specialCases, ctx);
  }

  // Parse DIALECT
  unsigned int dialect = RSGlobalConfig.requestConfigParams.dialectVersion;
  if (AC_IsInitialized(&dialectArgs) && dialectArgs.argc >= 1) {
    if (parseDialect(&dialect, &dialectArgs, status) != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }
  }

  if (dialect >= 2) {
    size_t queryLen;
    const char *query = searchRequestCtx_Query(req, &queryLen);
    // Note: currently there is only one single case. For extending those cases we should use a trie here.
    if (strcasestr(query, "KNN")) {
      dict *params = NULL;
      int paramsOffset = RMUtil_ArgExists("PARAMS", argv, argc, 1);
      if (paramsOffset > 0) {
        ArgsCursor ac;
        ArgsCursor_InitRString(&ac, argv + paramsOffset + 1, argc - (paramsOffset + 1));
        if (parseParams(&params, &ac, status) != REDISMODULE_OK) {
          return REDISMODULE_ERR;
        }
      }
      specialCaseCtx *knnCtx = prepareOptionalTopKCase(query, queryLen, params, dialect, status);
      if (params) {
        Param_DictFree(params);
      }
      if (QueryError_HasError(status)) {
        return REDISMODULE_ERR;
      }
      if (knnCtx != NULL) {
        setKNNSpecialCase(req, knnCtx);
      }
    }
  }

  // Parse FORMAT
  if (AC_IsInitialized(&formatArgs) && formatArgs.argc >= 1) {
    if (parseValueFormat(&req->format, &formatArgs, status) != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }
  }

  // Populate required fields from special cases (for SORTBY, KNN, etc.)
  if (req->specialCases) {
    size_t specialCasesLen = array_len(req->specialCases);
    size_t offset = 0;
    for (size_t i = 0; i < specialCasesLen; i++) {
      specialCaseCtx *ctx = req->specialCases[i];
      switch (ctx->specialCaseType) {
        case SPECIAL_CASE_SORTBY: {
          // Sort by is always the first case.
          RS_ASSERT(i == 0);
          if (req->requiredFields == NULL) {
            req->requiredFields = array_new(const char *, 1);
          }
          array_append(req->requiredFields, ctx->sortby.sortKey);
          // Sortkey is the first required key value to return
          ctx->sortby.offset = 0;
          offset++;
          break;
        }
        case SPECIAL_CASE_KNN: {
          // Before requesting for a new field, see if it is not the sortkey.
          if (!ctx->knn.shouldSort) {
            // We have already requested this field, we will not append it.
            ctx->knn.offset = 0;
            break;
          }
          // Fall back into appending new required field.
          if (req->requiredFields == NULL) {
            req->requiredFields = array_new(const char *, 1);
          }
          array_append(req->requiredFields, ctx->knn.fieldName);
          ctx->knn.offset = offset++;
          break;
        }
        default:
          break;
      }
    }
  }

  return REDISMODULE_OK;
}

static searchRequestCtx *initSearchRequestCtx(RedisModuleString **argv, int argc, int parseArgc,
                                              size_t queryTimeoutMS, QueryError *status) {
  searchRequestCtx *req = searchRequestCtx_New();
  TimeoutConfig timeoutConfig = RSGlobalConfig.timeoutConfigParams;
  timeoutConfig.queryTimeoutMS = (long long)MIN(queryTimeoutMS, (size_t)LLONG_MAX);
  QueryRequest_Init(&req->base, QUERY_REQUEST_KIND_COORD_SEARCH, &RSGlobalConfig.requestConfigParams, &timeoutConfig, argv, argc);
  req->base.args.parseArgc = parseArgc;

  if (rscParseRequest(req, argv, parseArgc, status) != REDISMODULE_OK) {
    searchRequestCtx_Free(req);
    return NULL;
  }

  req->base.async.requiresAggregateResultsSync = timeoutConfig.timeoutPolicy == TimeoutPolicy_ReturnStrict;
  req->serializeInReplyCallback = timeoutConfig.timeoutPolicy == TimeoutPolicy_ReturnStrict;
  return req;
}

static inline bool cannotBlockCtx(RedisModuleCtx *ctx) {
  return RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_DENY_BLOCKING;
}

static inline int ReplyBlockDeny(RedisModuleCtx *ctx, const RedisModuleString *cmd) {
  return RMUtil_ReplyWithErrorFmt(ctx, "Cannot perform `%s`: Cannot block", RedisModule_StringPtrLen(cmd, NULL));
}

// FT._LIST on the coordinator. The no-token form precedes every cluster and
// blocking check: it must keep working inside MULTI/Lua and when the cluster is down.
int IndexListCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc > 2) {
    return RedisModule_WrongArity(ctx);
  }

  if (argc == 2 && !RMUtil_StringEqualsCaseC(argv[1], "WITHCLUSTERSTATE")) {
    return RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_ARG_UNRECOGNIZED));
  }

  if (argc == 1) {
    RedisModule_Reply _reply = RedisModule_NewReply(ctx);
    Indexes_List(&_reply, false);
    return REDISMODULE_OK;
  }

  if (!SearchCluster_Ready()) {
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }

  if (GetNumShards_UnSafe() == 1) {
    return IndexList_ReplySingleShard(ctx);
  }

  if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_SetProtocol(&cmd, ctx);
  MRCommand_SetPrefix(&cmd, "_FT");
  struct MRCtx *mrctx = IndexList_CreateRequest(ctx, GetNumShards_UnSafe());
  MRCtx_AllowPartialFanout(mrctx);
  MR_Fanout(mrctx, IndexListClusterStateReducer, cmd);
  return REDISMODULE_OK;
}

static int genericCallUnderscoreVariant(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  size_t len;
  const char *cmd = RedisModule_StringPtrLen(argv[0], &len);
  RS_ASSERT(!strncasecmp(cmd, "FT.", 3));
  char *localCmd;
  rm_asprintf(&localCmd, "_%.*s", len, cmd);
  /*
   * v - argv input array of RedisModuleString
   * E - return errors as RedisModuleCallReply object (instead of NULL)
   * M - respect OOM
   * 0 - same RESP protocol
   * ! - replicate the command if needed (allows for replication)
   * NOTICE: We don't add the `C` flag, such that the user that runs the internal
   * command is the unrestricted user. Such that it can execute internal commands
   * even if the dispatching user does not have such permissions (we reach here
   * only on OSS with 1 shard due to the mechanism of this function).
   * This is OK because the user already passed the ACL command validation (keys - TBD)
   * before reaching the non-underscored command command-handler.
   */

  RedisModuleCallReply *r = RedisModule_Call(ctx, localCmd, "vEM0!", argv + 1, argc - 1);
  RedisModule_ReplyWithCallReply(ctx, r); // Pass the reply to the client
  rm_free(localCmd);
  RedisModule_FreeCallReply(r);
  return REDISMODULE_OK;
}

/* FT.MGET {idx} {key} ... */
int MGetCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  } else if (!SearchCluster_Ready()) {
    // Check that the cluster state is valid
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }
  RS_AutoMemory(ctx);

  VERIFY_ACL(ctx, argv[1])

  if (NumShards == 1) {
    return genericCallUnderscoreVariant(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_SetProtocol(&cmd, ctx);
  /* Replace our own FT command with _FT. command */
  MRCommand_SetPrefix(&cmd, "_FT");

  struct MRCtx *mrctx = MR_CreateCtx(ctx, 0, NULL, NumShards);
  MR_Fanout(mrctx, mergeArraysReducer, cmd);
  return REDISMODULE_OK;
}

int SpellCheckCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (NumShards == 0) {
    // Cluster state is not ready
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  } else if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  RS_AutoMemory(ctx);

  VERIFY_ACL(ctx, argv[1])

  if (NumShards == 1) {
    return SpellCheckCommand(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_SetProtocol(&cmd, ctx);
  /* Replace our own FT command with _FT. command */
  MRCommand_SetPrefix(&cmd, "_FT");

  MRCommand_Insert(&cmd, 3, "FULLSCOREINFO", sizeof("FULLSCOREINFO") - 1);

  struct MRCtx *mrctx = MR_CreateCtx(ctx, 0, NULL, NumShards);
  MR_Fanout(mrctx, is_resp3(ctx) ? spellCheckReducer_resp3 : spellCheckReducer_resp2, cmd);
  return REDISMODULE_OK;
}

static int MastersFanoutCommandHandler(RedisModuleCtx *ctx,
  RedisModuleString **argv, int argc, int indexNamePos, IndexLoadOptionsFlags lookupFlags) {
  if (argc < 2) {
    return RedisModule_WrongArity(ctx);
  } else if (!SearchCluster_Ready()) {
    // Check that the cluster state is valid
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }
  RS_AutoMemory(ctx);

  // Validate ACL key permissions if needed (for commands that access an index)
  if (indexNamePos != -1) {
    if (indexNamePos >= argc) {
      return RedisModule_WrongArity(ctx);
    }
    VERIFY_ACL_WITH_LOOKUP(ctx, argv[indexNamePos], lookupFlags)
  }

  if (NumShards == 1) {
    // There is only one shard in the cluster. We can handle the command locally.
    return genericCallUnderscoreVariant(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_SetProtocol(&cmd, ctx);
  /* Replace our own FT command with _FT. command */
  MRCommand_SetPrefix(&cmd, "_FT");
  struct MRCtx *mrctx = MR_CreateCtx(ctx, 0, NULL, NumShards);

  MR_Fanout(mrctx, allOKReducer, cmd);
  return REDISMODULE_OK;
}

static int FanoutCommandHandlerWithIndexAtFirstArg(RedisModuleCtx *ctx,
  RedisModuleString **argv, int argc) {
  return MastersFanoutCommandHandler(ctx, argv, argc, 1, 0);
}

// FT.DROPINDEX and FT.DROP: the shard's DropIndexCommand matches the name exactly, so the ACL
// check here must resolve the same index.
static int DropIndexFanoutCommandHandler(RedisModuleCtx *ctx,
  RedisModuleString **argv, int argc) {
  return MastersFanoutCommandHandler(ctx, argv, argc, 1, INDEXSPEC_LOAD_EXACT_NAME);
}

static int FanoutCommandHandlerWithIndexAtSecondArg(RedisModuleCtx *ctx,
  RedisModuleString **argv, int argc) {
  return MastersFanoutCommandHandler(ctx, argv, argc, 2, 0);
}

static int FanoutCommandHandlerIndexless(RedisModuleCtx *ctx,
  RedisModuleString **argv, int argc) {
  return MastersFanoutCommandHandler(ctx, argv, argc, -1, 0);
}

// Forward declaration for initQueryTimeout (defined later in file)
static int initQueryTimeout(size_t *timeout, bool *wasCapped, RedisModuleString **argv, int argc,
                            QueryError *status);

int DistAggregateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return DistAggregateCommandImp(ctx, argv, argc, false);
}

static int distAggregateCommandWithDefinition(RedisModuleCtx *ctx, RedisModuleString **argv,
                                          int argc, bool isDebug,
                                          IndexSpecCache *profileDefinition, StrongRef spec_ref);

int DistAggregateCommandImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug) {
  return distAggregateCommandWithDefinition(ctx, argv, argc, isDebug, NULL, INVALID_STRONG_REF);
}

static int distAggregateCommandWithDefinition(RedisModuleCtx *ctx, RedisModuleString **argv,
                                          int argc, bool isDebug,
                                          IndexSpecCache *profileDefinition, StrongRef spec_ref) {
  // Capture start time for coordinator dispatch time tracking
  rs_wall_clock_ns_t coordInitialTime = rs_wall_clock_now_ns();

  const size_t numShards = GetNumShards_UnSafe();
  if (numShards == 0) {
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  } else if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }

  // Memory guardrail
  if (QueryMemoryGuard(ctx)) {
    // If we are in a single shard cluster, we should fail the query if we are out of memory
    if (RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Fail) {
      QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_OUT_OF_MEMORY, 1, COORD_ERR_WARN);
      return QueryMemoryGuardFailure_WithReply(ctx);
    }
    // Assuming OOM policy is return since we didn't ignore the memory guardrail
    RS_ASSERT(RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Return);
    if (numShards > 1) {
      // Handle OOM policy return in Coord, return empty results
      return coord_aggregate_query_reply_empty(ctx, argv, argc, QUERY_ERROR_CODE_OUT_OF_MEMORY);
    } else {
      // Handle OOM policy return in single-shard, return empty results
      return single_shard_common_query_reply_empty(ctx, argv, argc, 0, QUERY_ERROR_CODE_OUT_OF_MEMORY);
    }
  }

  const char *debugPolicyError = Coord_DebugPolicyError(isDebug && numShards > 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }

  const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
  IndexSpecCache *definition = profileDefinition ? IndexSpecCache_Incref(profileDefinition)
                                                : lookupIndexDefinitionAndLocal(idx, &spec_ref);
  if (!definition) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  // FT.PROFILE has already authorized this definition under the same GIL.
  if (!profileDefinition && !ACLUserMayAccessDefinition(ctx, definition)) {
    IndexSpecCache_Decref(definition);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  // Execution still uses the local spec for drop detection and cursor accounting.
  if (!spec_ref.rm) {
    IndexSpecCache_Decref(definition);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  refreshTemporaryIndex(spec_ref);

  if (numShards == 1) {
    IndexSpecCache_Decref(definition);
    // There is only one shard in the cluster. We can handle the command locally.
    if (isDebug) {
      // argv still contains debug params; the non-debug handler would reject them as unknown args.
      return DEBUG_RSAggregateCommand(ctx, argv, argc);
    }
    return RSAggregateCommand(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    IndexSpecCache_Decref(definition);
    return ReplyBlockDeny(ctx, argv[0]);
  }

  // Early TIMEOUT argument parsing, required for block-client timeout.
  size_t queryTimeoutMS;
  bool timeoutWasCapped;
  QueryError status = QueryError_Default();
  if (initQueryTimeout(&queryTimeoutMS, &timeoutWasCapped, argv, argc, &status) !=
      REDISMODULE_OK) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
    IndexSpecCache_Decref(definition);
    return QueryError_ReplyAndClear(ctx, &status);
  }

  // Allocate the request shell before blocking the client, so the full
  // context is already installed (as the blocked client's
  // privdata) once the client is blocked. Parsing happens on the BG thread.
  AREQ *r;
  if (isDebug) {
    AREQ_Debug *debug_req = AREQ_Debug_New(argv, argc, &status);
    if (!debug_req) {
      // Malformed debug params: reply inline, nothing was dispatched.
      QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
      IndexSpecCache_Decref(definition);
      return QueryError_ReplyAndClear(ctx, &status);
    }
    r = &debug_req->r;
  } else {
    r = AREQ_New(argv, argc);
  }
  // BG parsing borrows the arguments held by the request.

  r->profileClocks.coordStartTime = coordInitialTime;
  return Coord_DispatchAggregate(ctx, r, spec_ref, definition, isDebug, queryTimeoutMS,
                                 timeoutWasCapped);
}

int DistHybridCommandInternal(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                              bool isDebug, bool isProfile) {
  // Capture start time for coordinator dispatch time tracking
  rs_wall_clock_ns_t coordInitialTime = rs_wall_clock_now_ns();

  if (NumShards == 0) {
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  } else if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }

  // Memory guardrail
  if (QueryMemoryGuard(ctx)) {
    // If we are in a single shard cluster, we should fail the query if we are out of memory
    if (RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Fail) {
      QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_OUT_OF_MEMORY, 1, COORD_ERR_WARN);
      return QueryMemoryGuardFailure_WithReply(ctx);
    }
    // Assuming OOM policy is return since we didn't ignore the memory guardrail
    RS_ASSERT(RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Return);
    return common_hybrid_query_reply_empty(ctx, QUERY_ERROR_CODE_OUT_OF_MEMORY, false, isProfile);
  }

  const char *debugPolicyError = Coord_DebugPolicyError(isDebug && NumShards > 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }

  // Prepare the spec ref for the background thread
  const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
  IndexLoadOptions lopts = {.nameC = idx, .flags = INDEXSPEC_LOAD_NOCOUNTERINC};
  StrongRef spec_ref = Indexes_LoadIndexSpecUnsafeEx(&lopts);
  IndexSpec *sp = StrongRef_Get(spec_ref);
  if (!sp) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  // Check ACL permissions
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (NumShards == 1) {
    if (isDebug) {
      // argv still contains debug params; the non-debug handler would reject them as unknown args.
      return DEBUG_hybridCommandHandler(ctx, argv, argc, false);
    }
    return RSClientHybridCommand(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  // Parse timeout from command args
  size_t queryTimeoutMS;
  bool timeoutWasCapped;
  QueryError status = QueryError_Default();
  if (initQueryTimeout(&queryTimeoutMS, &timeoutWasCapped, argv, argc, &status) !=
      REDISMODULE_OK) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
    return QueryError_ReplyAndClear(ctx, &status);
  }

  // Allocate the hybrid request shell before blocking the client, so the full
  // context is already installed (as the blocked
  // client's privdata) once the client is blocked. Parsing happens on the BG
  // thread.
  RedisSearchCtx *sctx = NewSearchCtxCEx(ctx, idx, true, INDEXSPEC_LOAD_NOCOUNTERINC);
  RS_ASSERT(sctx != NULL);  // the index was validated above in the same GIL window
  // Construction holds the arguments on the main thread for BG parsing.
  HybridRequest *hreq = MakeDefaultHybridRequest(sctx, argv, argc);
  hreq->profileClocks.coordStartTime = coordInitialTime;
  return Coord_DispatchHybrid(ctx, hreq, spec_ref, isDebug, queryTimeoutMS, timeoutWasCapped);
}

int DistHybridCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return DistHybridCommandInternal(ctx, argv, argc, false /* isDebug */, false /* isProfile */);
}

typedef enum {
  CURSOR_SUBCMD_READ,
  CURSOR_SUBCMD_DEL,
  CURSOR_SUBCMD_GC,
  CURSOR_SUBCMD_COUNT, // keep last
} CursorSubcommand;

#ifdef ENABLE_ASSERT
static const char *const kCursorSubNames[] = {
    [CURSOR_SUBCMD_READ] = "READ",
    [CURSOR_SUBCMD_DEL]  = "DEL",
    [CURSOR_SUBCMD_GC]   = "GC",
};
static_assert(sizeof(kCursorSubNames) / sizeof(kCursorSubNames[0]) == CURSOR_SUBCMD_COUNT,
              "kCursorSubNames is missing an entry for a CursorSubcommand value");
#endif

static inline int CursorCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                                RedisModuleCmdFunc subcmd, CursorSubcommand sub) {
  if (argc < 4) {
    return RedisModule_WrongArity(ctx);
  } else if (!SearchCluster_Ready()) {
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }

#ifdef ENABLE_ASSERT
  RS_ASSERT(sub < CURSOR_SUBCMD_COUNT);
  RS_ASSERT(strcasecmp(RedisModule_StringPtrLen(argv[1], NULL), kCursorSubNames[sub]) == 0);
#endif

  VERIFY_ACL(ctx, argv[2])

  // Only a multi-shard READ ever blocks (RSCursorReadCommand parses COUNT and
  // takes the cursor on the main thread, then dispatches coordinator-list
  // cursors to the coordinator pool). DEL / GC are cursor-list operations that
  // run entirely on the main thread — freeing a coordinator cursor posts the
  // shards' cleanup to the IO runtime asynchronously — so they are served from
  // any context, like on a single shard.
  if (sub == CURSOR_SUBCMD_READ && NumShards != 1 && cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }
  return subcmd(ctx, argv, argc);
}


#define CURSOR_SUBCOMMAND(name, sub_enum) \
int Cursor##name##Command(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {   \
  return CursorCommand(ctx, argv, argc, RSCursor##name##Command, (sub_enum));          \
}

CURSOR_SUBCOMMAND(Read, CURSOR_SUBCMD_READ)
CURSOR_SUBCOMMAND(Del,  CURSOR_SUBCMD_DEL)
CURSOR_SUBCOMMAND(GC,   CURSOR_SUBCMD_GC)

static int RegisterCoordCursorCommands(RedisModuleCtx* ctx, RedisModuleCommand *cursorCommand) {
  // Cursor subcommands don't operate on Redis keys.
  // The proxy gets key-spec from the RAMP file (pack/ramp-enterprise.yml).
  CommandKeys keys = DEFINE_COMMAND_KEYS(0, 0, 0);
  SubCommand subcommands[] = {
    {.name = "READ",    .fullName = "FT.CURSOR|READ",    .flags = "readonly",
     .handler = SafeCmd(DiskDisabledCmd(CursorReadCommand)),
     .setCommandInfo = SetFtCursorReadInfo, .position = keys},
    {.name = "DEL",     .fullName = "FT.CURSOR|DEL",     .flags = "readonly",
     .handler = SafeCmd(DiskDisabledCmd(CursorDelCommand)),
     .setCommandInfo = SetFtCursorDelInfo, .position = keys},
    {.name = "GC",      .fullName = "FT.CURSOR|GC",      .flags = "readonly",
     .handler = SafeCmd(DiskDisabledCmd(CursorGCCommand)),
     .setCommandInfo = SetDontCacheInfo, .position = keys}
    };
  return CreateSubCommands(ctx, cursorCommand, subcommands, sizeof(subcommands) / sizeof(SubCommand));
}

int TagValsCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  } else if (!SearchCluster_Ready()) {
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }
  RS_AutoMemory(ctx);

  VERIFY_ACL(ctx, argv[1])

  if (NumShards == 1) {
    return genericCallUnderscoreVariant(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_SetProtocol(&cmd, ctx);
  MRCommand_SetPrefix(&cmd, "_FT");

  MR_Fanout(MR_CreateCtx(ctx, 0, NULL, NumShards), uniqueStringsReducer, cmd);
  return REDISMODULE_OK;
}


int InfoCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc != 2) {
    // FT.INFO {index}
    return RedisModule_WrongArity(ctx);
  } else if (!SearchCluster_Ready()) {
    // Check that the cluster state is valid
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }
  RS_AutoMemory(ctx);

  VERIFY_ACL(ctx, argv[1])

  if (NumShards == 1) {
    // There is only one shard in the cluster. We can handle the command locally.
    return IndexInfoCommand(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_AppendLiteral(&cmd, WITH_INDEX_ERROR_TIME);
  MRCommand_SetProtocol(&cmd, ctx);
  MRCommand_SetPrefix(&cmd, "_FT");

  struct MRCtx *mctx = MR_CreateCtx(ctx, 0, NULL, NumShards);
  MR_Fanout(mctx, InfoReplyReducer, cmd);
  return REDISMODULE_OK;
}

// Initialize query timeout from command args or global config.
// Always assigns a non-negative timeout value to *timeout.
// The value is also silently capped to search-_max-foreground-timeout-limit when the limit is
// active. If wasCapped is provided, it records that decision so callers which seed request parsing
// with the effective value can still surface the MAX_TIMEOUT_CAPPED warning.
static int initQueryTimeout(size_t *timeout, bool *wasCapped, RedisModuleString **argv, int argc,
                            QueryError *status) {
  RS_ASSERT(timeout != NULL);

  *timeout = RSGlobalConfig.timeoutConfigParams.queryTimeoutMS;
  if (wasCapped) {
    *wasCapped = false;
  }

  int timeoutArgIdx = RMUtil_ArgIndex("TIMEOUT", argv, argc);
  if (timeoutArgIdx >= 0) {
    timeoutArgIdx++;
    ArgsCursor ac;
    ArgsCursor_InitRString(&ac, argv + timeoutArgIdx, argc - timeoutArgIdx);
    // parseTimeout validates non-negative timeout and returns error if no argument is provided
    if (parseTimeout(timeout, &ac, status) != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }
  }
  long long capped = (*timeout > (size_t)LLONG_MAX) ? LLONG_MAX : (long long)*timeout;
  bool didCap = RSConfig_CapQueryTimeoutToForegroundLimit(&capped);
  *timeout = (size_t)capped;
  if (didCap && wasCapped) {
    *wasCapped = true;
  }
  return REDISMODULE_OK;
}

int DistSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return DistSearchCommandImp(ctx, argv, argc, false);
}

static searchRequestCtx *prepareDistSearchRequest(RedisModuleString **argv, int argc, bool isDebug,
                                                  size_t *queryTimeoutMS, QueryError *status) {
  // Resolve TIMEOUT before the coordinator blocks the client.
  if (initQueryTimeout(queryTimeoutMS, NULL, argv, argc, status) != REDISMODULE_OK) {
    return NULL;
  }

  // For debug commands, parse debug params first to get the correct argc for rscParseRequest.
  // Debug parameters (e.g., TIMEOUT_AFTER_N 100 DEBUG_PARAMS_COUNT 2) are appended at the end
  // and must be excluded from the search query parsing to avoid false keyword matches.
  int parse_argc = argc;
  if (isDebug) {
    AREQ_Debug_params debug_params = parseAggregateDebugParamsCount(argv, argc, status);
    if (QueryError_HasError(status)) {
      return NULL;
    }
    // Calculate base_argc excluding debug params: argc - (debug_params_count + 2)
    // The +2 accounts for "DEBUG_PARAMS_COUNT" and "<count>" arguments
    parse_argc = argc - (debug_params.debug_params_count + 2);
  }

  // Parse before blocking so partial timeout callbacks can always access the request.
  return initSearchRequestCtx(argv, argc, parse_argc, *queryTimeoutMS, status);
}

// Returns false after replying, with the command's return status in replyStatus.
static bool checkDistSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                                   bool isDebug, int *replyStatus) {
  if (NumShards == 0) {
    *replyStatus = RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
    return false;
  } else if (argc < 3) {
    *replyStatus = RedisModule_WrongArity(ctx);
    return false;
  }

  // Memory guardrail
  if (QueryMemoryGuard(ctx)) {
    if (RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Fail) {
      QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_OUT_OF_MEMORY, 1, COORD_ERR_WARN);
      *replyStatus = QueryMemoryGuardFailure_WithReply(ctx);
    } else {
      // Assuming policy is return, since we didn't ignore the memory guardrail
      RS_ASSERT(RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Return);
      if (NumShards > 1) {
        // Handle OOM policy return in Coord, return empty results
        *replyStatus = coord_search_query_reply_empty(ctx, argv, argc, QUERY_ERROR_CODE_OUT_OF_MEMORY);
      } else {
        // Handle OOM policy return in single-shard, return empty results
        *replyStatus = single_shard_common_query_reply_empty(ctx, argv, argc, 0, QUERY_ERROR_CODE_OUT_OF_MEMORY);
      }
    }
    return false;
  }

  const char *debugPolicyError = Coord_DebugPolicyError(isDebug && NumShards > 1);
  if (debugPolicyError) {
    *replyStatus = RedisModule_ReplyWithError(ctx, debugPolicyError);
    return false;
  }
  return true;
}

// The caller owns the authorized definition until dispatch transfers it to the request.
static int runDistSearch(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                         bool isDebug, rs_wall_clock_ns_t coordInitialTime,
                         IndexSpecCache **definition, StrongRef localSpec) {
  refreshTemporaryIndex(localSpec);
  if (NumShards == 1 && localSpec.rm) {
    return isDebug ? DEBUG_RSSearchCommand(ctx, argv, argc) : RSSearchCommand(ctx, argv, argc);
  }
  const char *debugPolicyError = Coord_DebugPolicyError(isDebug && NumShards == 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }
  if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }
  size_t queryTimeoutMS;
  QueryError status = QueryError_Default();
  searchRequestCtx *req = prepareDistSearchRequest(argv, argc, isDebug, &queryTimeoutMS, &status);
  if (!req) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
    return QueryError_ReplyAndClear(ctx, &status);
  }

  req->definition = *definition;
  *definition = NULL;
  if (localSpec.rm) {
    req->spec_ref = StrongRef_Demote(localSpec);
  }
  req->coordStartTime = coordInitialTime;
  return Coord_DispatchSearch(ctx, req, isDebug, queryTimeoutMS);
}

int DistSearchCommandImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug) {
  // Capture start time for coordinator dispatch time tracking
  rs_wall_clock_ns_t coordInitialTime = rs_wall_clock_now_ns();

  int rc;
  if (!checkDistSearchCommand(ctx, argv, argc, isDebug, &rc)) {
    return rc;
  }

  const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
  StrongRef localSpec;
  IndexSpecCache *definition = lookupIndexDefinitionAndLocal(idx, &localSpec);
  if (!definition) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessDefinition(ctx, definition)) {
    IndexSpecCache_Decref(definition);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  rc = runDistSearch(ctx, argv, argc, isDebug, coordInitialTime, &definition, localSpec);
  IndexSpecCache_Decref(definition);
  return rc;
}

int ProfileCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return ProfileCommandHandlerImp(ctx, argv, argc, false);
}

int ProfileCommandHandlerImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug) {
  if (argc < 5) {
    return RedisModule_WrongArity(ctx);
  }

  if (RMUtil_ArgExists("WITHCURSOR", argv, argc, 3)) {
    return RedisModule_ReplyWithError(ctx, "FT.PROFILE does not support cursor");
  }

  const size_t numShards = GetNumShards_UnSafe();
  const char *debugPolicyError = Coord_DebugPolicyError(isDebug && numShards > 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }

  const bool searchProfile = RMUtil_ArgExists("SEARCH", argv, 3, 2);
  const bool aggregateProfile = RMUtil_ArgExists("AGGREGATE", argv, 3, 2);
  if (searchProfile || aggregateProfile) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    StrongRef localSpec;
    IndexSpecCache *definition = lookupIndexDefinitionAndLocal(idx, &localSpec);
    if (!definition) {
      return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
    }
    if (!ACLUserMayAccessDefinition(ctx, definition)) {
      IndexSpecCache_Decref(definition);
      return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
    }
    if (numShards != 1 || !localSpec.rm) {
      int rc;
      if (searchProfile) {
        rs_wall_clock_ns_t coordInitialTime = rs_wall_clock_now_ns();
        if (checkDistSearchCommand(ctx, argv, argc, isDebug, &rc)) {
          rc = runDistSearch(ctx, argv, argc, isDebug, coordInitialTime, &definition, localSpec);
        }
      } else {
        rc = distAggregateCommandWithDefinition(ctx, argv, argc, isDebug, definition, localSpec);
      }
      IndexSpecCache_Decref(definition);
      return rc;
    }
    refreshTemporaryIndex(localSpec);
    IndexSpecCache_Decref(definition);
  } else {
    VERIFY_ACL(ctx, argv[1])
  }

  if (numShards == 1) {
    // There is only one shard in the cluster. We can handle the command locally.
    // We must first check that we don't have a cursor, as the local command handler allows cursors
    // for multi-shard clusters support.
    return RSProfileCommandImp(ctx, argv, argc, isDebug);
  }

  // For HYBRID, always pass false: hybrid uses command-specific debug params
  // (TIMEOUT_AFTER_N_SEARCH, TIMEOUT_AFTER_N_VSIM, TIMEOUT_AFTER_N_TAIL) that
  // differ from profile debug params. Passing isDebug=true would select
  // DEBUG_RSExecDistHybrid, which would fail to parse the profile debug params.
  if (RMUtil_ArgExists("HYBRID", argv, 3, 2)) {
    return DistHybridCommandInternal(ctx, argv, argc, false, true /* isProfile */);
  }
  return RedisModule_ReplyWithError(ctx, "No `SEARCH`, `AGGREGATE`, or `HYBRID` provided");
}

int ClusterInfoCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  MR_uvReplyClusterInfo(ctx);
  return REDISMODULE_OK;
}

// A special command for redis cluster OSS, that refreshes the cluster state
int RefreshClusterCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UpdateTopology(ctx);
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

int SetClusterCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  uint32_t my_shard_idx = UINT32_MAX;
  MRClusterTopology *topo = RedisEnterprise_ParseTopology(ctx, argv, argc, &my_shard_idx);
  // this means a parsing error, the parser already sent the explicit error to the client
  if (!topo) {
    RedisModule_Log(ctx, "warning", "Received invalid cluster topology");
    return REDISMODULE_ERR;
  }

  RedisModule_Log(ctx, "notice", "Received new cluster topology with %u shards", topo->numShards);

  if (my_shard_idx != UINT32_MAX) {
    // Take a reference to our own shard slot ranges (MR_UpdateTopology won't consume it)
    RS_ASSERT(my_shard_idx < topo->numShards);
    const RedisModuleSlotRangeArray *my_slots = topo->shards[my_shard_idx].slotRanges;

    // Store the local shard id
    MR_SetLocalNodeId(topo->shards[my_shard_idx].node.id);

    // send the topology to the cluster
    MR_UpdateTopology(topo, my_slots);

  } else {
    // Valid topology but this node is not part of it.
    // We cannot pass NULL as local slots, so we pass an empty slot array.
    static const RedisModuleSlotRangeArray empty_slots = {0, {{0, 0}}};
    MR_UpdateTopology(topo, &empty_slots);
  }
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/* Perform basic configurations and init all threads and global structures */
int Coord_InitSearchCluster(RedisModuleCtx *ctx, bool isClusterEnabled) {
  RedisModule_Log(ctx, "notice",
                  "Cluster configuration: AUTO partitions, type: %d, coordinator timeout: %dms",
                  clusterConfig.type, clusterConfig.timeoutMS);

  size_t num_connections_per_shard;
  if (clusterConfig.connPerShard) {
    num_connections_per_shard = clusterConfig.connPerShard;
  } else {
    // default
    num_connections_per_shard = RSGlobalConfig.numWorkerThreads + 1;
  }

  size_t num_io_threads = clusterConfig.coordinatorIOThreads;
  size_t conn_pool_size = CEIL_DIV(num_connections_per_shard, num_io_threads);

  MR_Init(num_io_threads, conn_pool_size);
  MR_InitLocalNodeId();

  if (!RS_UsesProxyCoordination()) {
    if (isClusterEnabled) {
      // Start the topology updater and fetch the initial topology. Must come after MR_Init
      // and MR_InitLocalNodeId, as the initial fetch feeds the topology into the MR layer.
      InitRedisTopologyUpdater(ctx);
    } else {
      // We are not in cluster mode. No need to init the topology updater.
      // Set the number of shards to 1 to indicate the topology is "set"
      NumShards = 1;
      // Setting all slots for the case where we send/test internal commands directly from client
      // (potentially with _SLOTS_INFO)
      static const RedisModuleSlotRangeArray all_slots = {1, {{0, 16383}}};
      ASM_StateMachine_SetLocalSlots(&all_slots);
    }
  }

  return REDISMODULE_OK;
}

int Coord_RegisterPublicCommands(RedisModuleCtx *ctx, bool isClusterEnabled) {
  // read commands
  // Commands that don't operate on Redis keys use (0, 0, 0).
  // The proxy gets key-spec from the RAMP file (pack/ramp-enterprise.yml).
  const CommandKeys noKeyArgs = DEFINE_COMMAND_KEYS(0, 0, 0);

  SearchCommand readCommands[] = {
    // read commands
    DEFINE_COMMAND("FT.INFO",       SafeCmd(InfoCommandHandler),       "readonly", SetFtInfoInfo,               SET_COMMAND_INFO,      "",     true, noKeyArgs, false),
    DEFINE_COMMAND(RS_INDEX_LIST_CMD_PUBLIC, SafeCmd(IndexListCommandHandler), "readonly", SetFt_ListInfo,       SET_COMMAND_INFO,      "slow admin", true, noKeyArgs, false),
    DEFINE_COMMAND("FT.SEARCH",     SafeCmd(DistSearchCommand),        "readonly", SetFtSearchInfo,             SET_COMMAND_INFO,      "read", true, noKeyArgs, false),
    DEFINE_COMMAND("FT.AGGREGATE",  SafeCmd(DistAggregateCommand),     "readonly", SetFtAggregateInfo,          SET_COMMAND_INFO,      "read", true, noKeyArgs, false),
    DEFINE_COMMAND("FT.PROFILE",    SafeCmd(ProfileCommandHandler),    "readonly", SetFtProfileInfo,            SET_COMMAND_INFO,      "read", true, noKeyArgs, false),
    DEFINE_COMMAND("FT.SPELLCHECK", SafeCmd(DiskDisabledCmd(SpellCheckCommandHandler)), "readonly", SetFtSpellcheckInfo,         SET_COMMAND_INFO,      "",     true, noKeyArgs, false),
    DEFINE_COMMAND("FT.HYBRID",     SafeCmd(DistHybridCommand), "readonly", SetFtHybridInfo,             SET_COMMAND_INFO,      "read", true, noKeyArgs, false),
    DEFINE_COMMAND("FT.CURSOR",     NULL,                              "readonly", RegisterCoordCursorCommands, SUBSCRIBE_SUBCOMMANDS, "read", true, noKeyArgs, false),
  };
  if (CreateSearchCommands(ctx, readCommands, sizeof(readCommands) / sizeof(SearchCommand)) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }

  // Public metadata fan-out commands when Search handles routing.
  if (!RS_UsesProxyCoordination()) {
    SearchCommand writeCommands[] = {
      DEFINE_COMMAND("FT.CREATE",         SafeCmd(FanoutCommandHandlerIndexless),                  "write deny-oom", SetFtCreateInfo,                SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT._CREATEIFNX",    SafeCmd(FanoutCommandHandlerIndexless),                  "write deny-oom", SetFtCreateInfo,                SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.ALTER",          SafeCmd(DiskDisabledCmd(FanoutCommandHandlerWithIndexAtFirstArg)),        "write deny-oom", SetFtAlterInfo,                 SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT._ALTERIFNX",     SafeCmd(DiskDisabledCmd(FanoutCommandHandlerWithIndexAtFirstArg)),        "write deny-oom", SetFtAlterInfo,                 SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.DROPINDEX",      SafeCmd(DropIndexFanoutCommandHandler),        "write",          SetFtDropindexInfo,             SET_COMMAND_INFO,      "write slow dangerous", true,                noKeyArgs, false),
      // TODO: Either make ALL replication commands internal (such that no need for ACL check), or add ACL check.true
      DEFINE_COMMAND("FT._DROPINDEXIFX",  SafeCmd(FanoutCommandHandlerIndexless),                  "write",          SetFtDropindexInfo,             SET_COMMAND_INFO,      "write slow dangerous", true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.DICTADD",        SafeCmd(DiskDisabledCmd(FanoutCommandHandlerIndexless)),    "write deny-oom", SetFtDictaddInfo,               SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.DICTDEL",        SafeCmd(DiskDisabledCmd(FanoutCommandHandlerIndexless)),    "write",          SetFtDictdelInfo,               SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.ALIASADD",       SafeCmd(FanoutCommandHandlerWithIndexAtSecondArg),       "write deny-oom", SetFtAliasaddInfo,              SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT._ALIASADDIFNX",  SafeCmd(FanoutCommandHandlerIndexless),                  "write deny-oom", SetFtAliasaddInfo,              SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.ALIASDEL",       SafeCmd(FanoutCommandHandlerIndexless),                  "write",          SetFtAliasdelInfo,              SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT._ALIASDELIFX",   SafeCmd(FanoutCommandHandlerIndexless),                  "write",          SetFtAliasdelInfo,              SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.ALIASUPDATE",    SafeCmd(FanoutCommandHandlerWithIndexAtSecondArg),       "write deny-oom", SetFtAliasupdateInfo,           SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.SYNUPDATE",      SafeCmd(DiskDisabledCmd(FanoutCommandHandlerWithIndexAtFirstArg)),        "write deny-oom", SetFtSynupdateInfo,             SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.CONFIG",         NULL,                                                    "readonly",       RegisterCoordConfigSubCommands, SUBSCRIBE_SUBCOMMANDS, "admin",                !isClusterEnabled,   noKeyArgs, false),

      // // Deprecated OSS commands
      DEFINE_COMMAND("FT.DROP",      SafeCmd(DropIndexFanoutCommandHandler), "write", NULL, NONE,    "write slow dangerous", true,          noKeyArgs, false),
      DEFINE_COMMAND("FT._DROPIFX",  SafeCmd(FanoutCommandHandlerIndexless),           "write", NULL, NONE,    "write",                true,          noKeyArgs, false),
    };
    if (CreateSearchCommands(ctx, writeCommands, sizeof(writeCommands) / sizeof(SearchCommand)) != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }
  }

  // cluster set commands
  SearchCommand clusterSetCommands[] = {
    // No-proxy coordination authenticates to CLUSTERSET endpoints with the internal secret.
    // Only internal connections may set that topology.
    DEFINE_COMMAND(REDISEARCH_MODULE_NAME ".CLUSTERSET",     SafeCmd(SetClusterCommand),     RS_IsEnterpriseServer() ? "readonly allow-loading deny-script " CMD_PROXY_FILTERED : "readonly allow-loading deny-script", SetDontCacheInfo, SET_COMMAND_INFO, "", true, noKeyArgs, !RS_UsesProxyCoordination()),
    DEFINE_COMMAND(REDISEARCH_MODULE_NAME ".CLUSTERREFRESH", SafeCmd(RefreshClusterCommand), RS_IsEnterpriseServer() ? "readonly deny-script " CMD_PROXY_FILTERED               : "readonly deny-script",               SetDontCacheInfo, SET_COMMAND_INFO, "", true, noKeyArgs, false),
    DEFINE_COMMAND(REDISEARCH_MODULE_NAME ".CLUSTERINFO",    SafeCmd(ClusterInfoCommand),    RS_IsEnterpriseServer() ? "readonly allow-loading deny-script " CMD_PROXY_FILTERED : "readonly allow-loading deny-script", SetDontCacheInfo, SET_COMMAND_INFO, "", true, noKeyArgs, false),
  };
  if (CreateSearchCommands(ctx, clusterSetCommands, sizeof(clusterSetCommands) / sizeof(SearchCommand)) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }
  // Deprecated commands. Grouped here for easy tracking
  SearchCommand deprecatedCommands[] = {
    DEFINE_COMMAND("FT.MGET",           SafeCmd(DiskDisabledCmd(MGetCommandHandler)),    "readonly", SetDontCacheInfo, SET_COMMAND_INFO, "read",           true, noKeyArgs, false),
    DEFINE_COMMAND("FT.TAGVALS",        SafeCmd(TagValsCommandHandler),                  "readonly", SetFtTagvalsInfo, SET_COMMAND_INFO, "read slow dangerous", true, noKeyArgs, false)
  };
  if (CreateSearchCommands(ctx, deprecatedCommands, sizeof(deprecatedCommands) / sizeof(SearchCommand)) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }

  return REDISMODULE_OK;
}
