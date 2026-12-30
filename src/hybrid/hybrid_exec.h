/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#ifndef __HYBRID_EXECUTION_H__
#define __HYBRID_EXECUTION_H__

#include "redismodule.h"
#include "hybrid_request.h"
#include "search_ctx.h"
#include "aggregate/aggregate.h"
#include "cursor.h"
#include "profile/options.h"

typedef struct QueryError QueryError;

#ifdef __cplusplus
extern "C" {
#endif

#define SEARCH_SUFFIX "(SEARCH)"
#define VSIM_SUFFIX "(VSIM)"
#define POST_PROCESSING_SUFFIX "(POST PROCESSING)"

/**
 * Main command handler for FT.HYBRID command.
 *
 * Parses command arguments, builds hybrid request structure, constructs execution pipeline,
 * and prepares for hybrid search execution.
 *
 * @param ctx Redis module context
 * @param argv Command arguments array (starting with "FT.HYBRID")
 * @param argc Number of arguments in argv
 * @param internal Whether the request is internal (true - shard in cluster setup, false - Coordinator in cluster setup or standalone)
 * @param profileOptions Profile options for the command
 * @param debugParams Optional debug parameters (NULL for normal execution).
 *                    When non-NULL, debug timeouts are applied after pipeline building.
 *                    Caller retains ownership.
 * @return REDISMODULE_OK on success, REDISMODULE_ERR on error
 */
int hybridCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool internal,
                         ProfileOptions profileOptions, const HybridDebugParams *debugParams);

void HybridRequest_StartCursor(HybridRequest *req, RedisModuleCtx *ctx, arrayof(ResultProcessor*) depleters, QueryError *status, bool coord);

void HybridRequest_Execute(HybridRequest *hreq, RedisModuleCtx *ctx, RedisSearchCtx *sctx);

void sendChunk_hybrid(HybridRequest *hreq, RedisModule_Reply *reply, size_t limit, cachedVars cv);

void sendChunk_ReplyOnly_HybridEmptyResults(RedisModule_Reply *reply, QueryError *err,
                                            const char **suffixes, size_t count, bool capped);

/**
 * Store pipeline results for reply_callback path (FAIL policy with workers).
 * Called after pipeline execution to store results for serialization on the main thread.
 */
void HREQ_StoreResults(HybridRequest *hreq, SearchResult **results, int rc, cachedVars cv);

/**
 * ApplyOomStop for FT.HYBRID: each stopped subquery (its code in subqueriesReturnCodes) goes
 * through ApplyOomStop with its own limits, then the tail's `rc` with the request's, with the
 * error or warning on the tail. Does nothing after a blocked-client timeout, whose reply is the
 * timeout's. Idempotent.
 */
int HybridRequest_ApplyOomStop(HybridRequest *hreq, int rc);

/**
 * Helper for error handling in coordinator HREQ execution.
 * For FAIL policy (deferred reply): stores error for reply_callback to handle.
 * For RETURN policy: replies with error directly.
 */
void HREQ_ReplyOrStoreError(HybridRequest *hreq, RedisModuleCtx *ctx, QueryError *status);

/**
 * Serialize results from stored state (reply_callback path for FAIL policy).
 * Called by DistHybridReplyCallback on the main thread after background thread stored results.
 */
void serializeStoredResults_hybrid(HybridRequest *hreq, RedisModule_Reply *reply);

/**
 * Link RETURN_STRICT safe-loader synchronization contexts into the HYBRID tail
 * and subquery pipelines. Must run before any linked safe loader can execute.
 */
void HybridRequest_LinkReturnStrictSafeLoaderSyncCtx(HybridRequest *hreq);

/**
 * Return true when any HYBRID tail or subquery safe loader is parked at the
 * Redis GIL gate and a RETURN_STRICT timeout callback must preempt instead of
 * waiting while holding the GIL.
 */
bool HybridRequest_TimeoutPreemptSafeLoaderGIL(HybridRequest *hreq);

/**
 * Helper function to get the search context from a hybrid request.
 *
 * @param hreq The hybrid request
 * @return RedisSearchCtx pointer from the hybrid request
 */
static inline RedisSearchCtx *HREQ_SearchCtx(struct HybridRequest *hreq) {
  return hreq->sctx;
}

/**
 * Helper function to get the request flags from a hybrid request.
 *
 * @param hreq The hybrid request
 * @return Request flags from the hybrid request
 */
static inline uint32_t HREQ_RequestFlags(HybridRequest *hreq) {
  return hreq->reqflags;
}

/**
 * Whether this request is the internal one a shard runs for a coordinator. The tail's own flags
 * never carry QEXEC_F_INTERNAL; the subqueries' do.
 */
static inline bool HREQ_IsInternal(const HybridRequest *hreq) {
  return IsInternal(hreq->requests[0]);
}

#ifdef __cplusplus
}
#endif

#endif // __HYBRID_EXECUTION_H__
