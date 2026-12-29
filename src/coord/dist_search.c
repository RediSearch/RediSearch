/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "dist_search.h"

#include <stdio.h>
#include <string.h>
#include <sys/param.h>

#include "aggregate/aggregate_debug.h"
#include "config.h"
#include "concurrent_ctx.h"
#include "coord/search_reducer.h"
#include "info/info_redis/block_client.h"
#include "module.h"
#include "obfuscation/hidden_unicode.h"
#include "query_error_ffi.h"
#include "rmalloc.h"
#include "rmr/command.h"
#include "rmr/rmr.h"
#include "rmutil/util.h"
#include "shard_window_ratio.h"
#include "spec.h"
#include "util/arr/arr.h"

#ifdef ENABLE_ASSERT
#include "../debug_commands.h"
#endif

static void sendRequiredFields(const searchRequestCtx *req, MRCommand *cmd) {
  if(req->requiredFields) {
    MRCommand_AppendLiteral(cmd, "_REQUIRED_FIELDS");
    int numberOfFields = array_len(req->requiredFields);
    char snum[8];
    int len = sprintf(snum, "%d", numberOfFields);
    MRCommand_Append(cmd, snum, len);
    for(size_t i = 0; i < numberOfFields; i++) {
        MRCommand_Append(cmd, req->requiredFields[i], strlen(req->requiredFields[i]));
    }
  }
}

// Use this function to bail out of a query and unblock the client.
// Use only for errors cases that can occur in background threads (e.g., index dropped)
// before the uv-thread has started fanout.
static void bailOut(RedisModuleBlockedClient *bc, QueryError *status) {
  QueryRequest *request = RedisModule_BlockClientGetPrivateData(bc);
  // RETURN-STRICT may own reduction on main; only the result owner can publish an error.
  if (QueryRequest_TryClaimResults(request)) {
    QueryError_CloneFrom(status, &request->reply.err);
    CoordSearchReducer_ReplyFromBackground(QueryRequest_GetSearch(request));
    QueryRequest_SignalResultsComplete(request);
  }
  // Clear the original status after cloning (or if timeout owns reply) to avoid double-free or
  // leaks
  QueryError_ClearError(status);
  if (!QueryRequestLimits_IsBlockedClientTimedOut(&request->limits)) {
    RedisModule_BlockedClientMeasureTimeEnd(bc);
  }
  RedisModule_UnblockClient(bc, request);
}

static int prepareCommand(MRCommand *cmd, const searchRequestCtx *req, RedisModuleString **argv,
                          int argc, QueryError *status) {
  cmd->protocol = MRCtx_GetCommandProtocol(req->mrctx);

  // Handle KNN with shard ratio optimization for both multi-shard and standalone
  if (req->specialCases) {
    for (size_t i = 0; i < array_len(req->specialCases); ++i) {
      if (req->specialCases[i]->specialCaseType == SPECIAL_CASE_KNN) {
        specialCaseCtx* knnCtx = req->specialCases[i];
        KNNVectorQuery *knn_query = &knnCtx->knn.queryNode->vn.vq->knn;
        double ratio = knn_query->shardWindowRatio;

        // Apply optimization only if ratio is valid and < 1.0 (ratio = 1.0 means no optimization)
        if (ratio < MAX_SHARD_WINDOW_RATIO) {
          // Calculate effective K based on deployment mode
          size_t effectiveK = calculateEffectiveK(knn_query->k, ratio, GetNumShards_UnSafe());
          // No modification needed if K values are the same
          if (knn_query->k == effectiveK) break;
          // Modify the command to replace KNN k (shards will ignore $SHARD_K_RATIO)
          modifyKNNCommand(cmd, 2 + req->profileArgs, knn_query->k, effectiveK,
                           knn_query->k_token_pos, knn_query->k_token_len);
        }
        break; // Only handle KNN context
      }
    }
  }

  // replace the LIMIT {offset} {limit} with LIMIT 0 {limit}, because we need all top N to merge
  int limitIndex = RMUtil_ArgExists("LIMIT", argv, argc, 3);
  if (limitIndex && req->limit > 0 && limitIndex < argc - 2) {
    size_t k =0;
    MRCommand_ReplaceArg(cmd, limitIndex + 1, "0", 1);
    char buf[32];
    int bufLen = snprintf(buf, sizeof(buf), "%lld", req->requestedResultsCount);
    MRCommand_ReplaceArg(cmd, limitIndex + 2, buf, bufLen);
  } else if (!limitIndex && req->requestedResultsCount > req->limit) {
    // No LIMIT: shards would stop at the default page size, below K (see setKNNSpecialCase).
    // Capped at MAXSEARCHRESULTS, above which the shards reject the LIMIT.
    long long num = MIN(req->requestedResultsCount, (long long)RSGlobalConfig.maxSearchResults);
    if (num > req->limit) {
      MRCommand_AppendLiteral(cmd, "LIMIT");
      MRCommand_AppendLiteral(cmd, "0");
      char buf[32];
      int bufLen = snprintf(buf, sizeof(buf), "%lld", num);
      MRCommand_Append(cmd, buf, bufLen);
    }
  }

  /* Replace our own FT command with _FT. command */
  if (req->profileArgs == 0) {
    MRCommand_ReplaceArg(cmd, 0, "_FT.SEARCH", sizeof("_FT.SEARCH") - 1);
  } else {
    MRCommand_ReplaceArg(cmd, 0, "_FT.PROFILE", sizeof("_FT.PROFILE") - 1);
  }

  // adding the WITHSCORES option only if there is no SORTBY (hence the score is the default sort key)
  if (!req->withSortby) {
    MRCommand_Insert(cmd, 3 + req->profileArgs, "WITHSCORES", sizeof("WITHSCORES") - 1);
  }

  // Append required fields if any
  sendRequiredFields(req, cmd);

  StrongRef localSpec = INVALID_STRONG_REF;
  if (req->spec_ref.rm) {
    localSpec = IndexSpecRef_Promote(req->spec_ref);
    if (!localSpec.rm) {
      MRCommand_Free(cmd);
      QueryError_SetCode(status, QUERY_ERROR_CODE_DROPPED_BACKGROUND);
      return REDISMODULE_ERR;
    }
  }
  const IndexSpecCache *definition = req->definition;

  uint16_t arg_pos = 3 + req->profileArgs;
  MRCommand_Insert(cmd, arg_pos++, "_INDEX_PREFIXES", sizeof("_INDEX_PREFIXES") - 1);
  char *n_prefixes;
  int string_len = rm_asprintf(&n_prefixes, "%zu", definition->num_prefixes);
  MRCommand_Insert(cmd, arg_pos++, n_prefixes, string_len);
  rm_free(n_prefixes);

  for (size_t i = 0; i < definition->num_prefixes; i++) {
    size_t len;
    const char *prefix = HiddenUnicodeString_GetUnsafe(definition->prefixes[i], &len);
    MRCommand_Insert(cmd, arg_pos++, prefix, len);
  }

  // Prepare command for slot info (Cluster mode)
  MRCommand_PrepareForSlotInfo(cmd, arg_pos);
  arg_pos += 2;

  // Prepare placeholder for dispatch time (will be filled in when sending to shards)
  MRCommand_PrepareForDispatchTime(cmd, arg_pos);
  arg_pos += 2;

  if (localSpec.rm) {
    IndexSpecRef_Release(localSpec);
  }
  return REDISMODULE_OK;
}

static int FlatSearchCommandHandler(searchRequestCtx *req) {
  struct MRCtx *mrctx = req->mrctx;
  RedisModuleBlockedClient *bc = MRCtx_GetBlockedClient(mrctx);
  RedisModuleString **argv = req->base.args.argv;
  int argc = req->base.args.argc;
  QueryError status = QueryError_Default();

  if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    RedisModule_UnblockClient(bc, &req->base);
    return REDISMODULE_OK;
  }
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("BeforeCoordSearchPrepare");
#endif

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);

  // Set coordinator start time for dispatch time tracking
  cmd.coordStartTime = req->coordStartTime;
  int rc = prepareCommand(&cmd, req, argv, argc, &status);
  if (!(rc == REDISMODULE_OK)) {
    bailOut(bc, &status);
    return REDISMODULE_OK;
  }

#ifdef ENABLE_ASSERT
  SyncPoint_Wait("AfterCoordSearchPrepare");
#endif
  if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    MRCommand_Free(&cmd);
    RedisModule_UnblockClient(bc, &req->base);
    return REDISMODULE_OK;
  }

  MRCtx_SetReduceFunction(mrctx, CoordSearchReducer_Schedule);
  MR_FanoutSearch(mrctx, cmd);
  return REDISMODULE_OK;
}

static void DistSearchCommandHandler(void *pd) {
  searchRequestCtx *req = pd;
  struct MRCtx *mrctx = req->mrctx;
  if (req->profileArgs) {
    req->coordQueueTime = rs_wall_clock_now_ns() - req->coordStartTime;
  }
  if (!QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    searchReqCtx_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_PIPELINE);
  }
  FlatSearchCommandHandler(req);
  // Dispatch can unblock the client and free req before this worker returns.
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("CoordSearchWorkerDone");
#endif
  MRCtx_DecrRef(mrctx);
}

static int DEBUG_FlatSearchCommandHandler(searchRequestCtx *req) {
  struct MRCtx *mrctx = req->mrctx;
  RedisModuleBlockedClient *bc = MRCtx_GetBlockedClient(mrctx);
  RedisModuleString **argv = req->base.args.argv;
  int argc = req->base.args.argc;
  QueryError status = QueryError_Default();

  if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    RedisModule_UnblockClient(bc, &req->base);
    return REDISMODULE_OK;
  }
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("BeforeCoordSearchPrepare");
#endif

  // Parse debug params to extract the debug argument count
  AREQ_Debug_params debug_params = parseAggregateDebugParamsCount(argv, argc, &status);

  if (QueryError_HasError(&status)) {
    RS_ASSERT(debug_params.debug_params_count == 0);
    bailOut(bc, &status);
    return REDISMODULE_OK;
  }

  int debug_argv_count = debug_params.debug_params_count + 2;
  int base_argc = argc - debug_argv_count;

  MRCommand cmd = MR_NewCommandFromRedisStrings(base_argc, argv);
  cmd.coordStartTime = req->coordStartTime;
  int rc = prepareCommand(&cmd, req, argv, argc, &status);
  if (!(rc == REDISMODULE_OK)) {
    bailOut(bc, &status);
    return REDISMODULE_OK;
  }

  MRCommand_Insert(&cmd, 0, "_FT.DEBUG", sizeof("_FT.DEBUG") - 1);
  // insert also debug params at the end
  for (size_t i = 0; i < debug_argv_count; i++) {
    size_t n;
    const char *arg = RedisModule_StringPtrLen(debug_params.debug_argv[i], &n);
    MRCommand_Append(&cmd, arg, n);
  }

#ifdef ENABLE_ASSERT
  SyncPoint_Wait("AfterCoordSearchPrepare");
#endif
  if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    MRCommand_Free(&cmd);
    RedisModule_UnblockClient(bc, &req->base);
    return REDISMODULE_OK;
  }

  MRCtx_SetReduceFunction(mrctx, CoordSearchReducer_Schedule);
  MR_FanoutSearch(mrctx, cmd);
  return REDISMODULE_OK;
}

static void DEBUG_DistSearchCommandHandler(void *pd) {
  searchRequestCtx *req = pd;
  struct MRCtx *mrctx = req->mrctx;
  if (req->profileArgs) {
    req->coordQueueTime = rs_wall_clock_now_ns() - req->coordStartTime;
  }
  if (!QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    searchReqCtx_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_PIPELINE);
  }
  DEBUG_FlatSearchCommandHandler(req);
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("CoordSearchWorkerDone");
#endif
  MRCtx_DecrRef(mrctx);
}

typedef RedisModuleCmdFunc BlockedClientTimeoutCB;

// Block client with timeout callback.
// Returns a blocked client with the appropriate timeout from query args or global config.
// The timeout callback is selected based on the timeout policy.
static RedisModuleBlockedClient *DistSearchBlockClientWithTimeout(RedisModuleCtx *ctx,
                                                                  QueryRequest *request,
                                                                  size_t queryTimeout) {
  // Block client with timeout callback - timeout is in milliseconds from query arg or global config
  BlockedClientTimeoutCB timeoutCallback = NULL;

  if (request->limits.timeout.config.timeoutPolicy == TimeoutPolicy_Fail) {
    timeoutCallback = CoordSearchReducer_TimeoutFail;
  } else if (request->limits.timeout.config.timeoutPolicy == TimeoutPolicy_ReturnStrict) {
    timeoutCallback = CoordSearchReducer_TimeoutPartial;
  } else {
    queryTimeout = 0;
  }

  return BlockQueryClientWithTimeout(ctx, request, CoordSearchReducer_Reply, timeoutCallback,
                                     queryTimeout);
}

int Coord_DispatchSearch(RedisModuleCtx *ctx, searchRequestCtx *req, bool isDebug,
                         size_t queryTimeoutMS) {
  void (*dist_callback)(void *) = isDebug ? DEBUG_DistSearchCommandHandler : DistSearchCommandHandler;

  const bool useBlockedClientTimeout = req->base.limits.timeout.config.timeoutPolicy != TimeoutPolicy_Return;
  QueryRequestLimits_BeginCycle(&req->base.limits, useBlockedClientTimeout
                                                         ? QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT
                                                         : QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE);
  req->base.async.requiresAggregateResultsSync = true;

  // MRCtx borrows req, which is owned by the blocked-client cycle.
  // NumShards is used as a hint for reply capacity - unsafe read is fine.
  struct MRCtx *mrctx = MR_CreateCtx(ctx, NULL, req, GetNumShards_UnSafe());
  if (useBlockedClientTimeout) {
    MRCtx_SetAbortFlag(mrctx, QueryRequestLimits_GetBlockedClientFlag(&req->base.limits));
  }

  req->mrctx = mrctx;
  // Block client with the base request available to every search callback.
  RedisModuleBlockedClient *bc = DistSearchBlockClientWithTimeout(ctx, &req->base, queryTimeoutMS);

  // Set the blocked client in MRCtx
  MRCtx_SetBlockedClient(mrctx, bc);

  MRCtx_IncrRef(mrctx);
  ConcurrentSearch_ThreadPoolRun(dist_callback, req);

  return REDISMODULE_OK;
}
