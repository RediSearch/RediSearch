/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include "hybrid_exec.h"

#include <time.h>
#include <stdio.h>
#include <string.h>

#include "debug_commands.h"

#include "search_result_ffi.h"
#include "parse_hybrid.h"
#include "hybrid_request.h"
#include "hybrid_executor.h"
#include "aggregate/aggregate_exec_common.h"
#include "redismodule.h"
#include "search_ctx.h"
#include "aggregate/aggregate.h"
#include "query_error_ffi.h"
#include "spec.h"
#include "rmalloc.h"
#include "cursor.h"
#include "score_explain.h"
#include "util/workers.h"
#include "info/global_stats.h"
#include "info/info_redis/block_client.h"
#include "info/info_redis/threads/current_thread.h"
#include "info/info_redis/types/blocked_queries.h"
#include "pipeline/pipeline.h"
#include "result_processor.h"
#include "value_ffi.h"
#include "module.h"
#include "aggregate/reply_empty.h"
#include "profile/profile.h"
#include "search_disk_utils.h"
#include "vecsim/vec_sim_common.h"
#include "aggregate/aggregate_plan.h"
#include "config.h"
#include "query_flags.h"
#include "reply.h"
#include "result_processor_ffi.h"
#include "rlookup.h"
#include "rmutil/args.h"
#include "rmutil/rm_assert.h"
#include "rs_wall_clock.h"
#include "rules.h"
#include "search_result.h"
#include "search_result_rs.h"
#include "thpool/thpool.h"
#include "util/references.h"

typedef uint8_t HybridWarningMask;

enum {
  HYBRID_WARNING_NONE = 0,
  HYBRID_WARNING_TIMEOUT = 1U << 0,
  HYBRID_WARNING_MAX_PREFIX_EXPANSIONS = 1U << 1,
  // Mask used for possible sub-queries and postprocessing
};

static void updateHybridWarningMetrics(HybridWarningMask warnings) {
  if (warnings & HYBRID_WARNING_TIMEOUT) {
    QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_TIMED_OUT, 1, COORD_ERR_WARN);
  }
  if (warnings & HYBRID_WARNING_MAX_PREFIX_EXPANSIONS) {
    QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_REACHED_MAX_PREFIX_EXPANSIONS, 1,
                                           COORD_ERR_WARN);
  }
}

// Send a warning message to the client, optionally appending a suffix to identify the source
static inline void ReplyWarning(RedisModule_Reply *reply, const char *message, const char *suffix) {
  if (suffix) {
    RS_ASSERT(strlen(suffix) > 0);
    char *expanded_warning = NULL;
    rm_asprintf(&expanded_warning, "%s %s", message, suffix);
    RedisModule_Reply_SimpleString(reply, expanded_warning);
    rm_free(expanded_warning);
  } else {
    RedisModule_Reply_SimpleString(reply, message);
  }
}

// Handles query errors and sends warnings to client.
// ignoreTimeout: ignore timeout in tail if there's a timeout in subquery
// suffix: identifies where the error occurred ("SEARCH"/"VSIM"/"POST PROCESSING")
// Returns the category of warning emitted, if any.
static inline HybridWarningMask handleAndReplyWarning(RedisModule_Reply *reply, QueryError *err,
                                                      int returnCode, const char *suffix,
                                                      bool ignoreTimeout) {
  if (returnCode == RS_RESULT_STOPPED && !ignoreTimeout) {
    ReplyWarning(reply, QueryWarning_Strwarning(QUERY_WARNING_CODE_TIMED_OUT), suffix);
    return HYBRID_WARNING_TIMEOUT;
  } else if (returnCode == RS_RESULT_ERROR) {
    // Non-fatal error — convert to warning
    RS_LOG_ASSERT(!QueryError_IsOk(err),
                  "RS_RESULT_ERROR reached the warning path without a QueryError set");
    ReplyWarning(reply, QueryError_GetUserError(err), suffix);
    QueryError_ClearError(err);  // Free allocated message strings
  } else if (QueryError_HasReachedMaxPrefixExpansionsWarning(err)) {
    ReplyWarning(reply, QUERY_WMAXPREFIXEXPANSIONS, suffix);
    return HYBRID_WARNING_MAX_PREFIX_EXPANSIONS;
  }

  return HYBRID_WARNING_NONE;
}

static bool HybridRequest_HasShardTimedOutWarning(const HybridRequest *hreq) {
  for (size_t i = 0; i < hreq->nrequests; ++i) {
    if (hreq->requests[i]->stateflags & QEXEC_S_SHARD_TIMED_OUT_WARNING) {
      return true;
    }
  }
  return false;
}

static bool HybridRequest_HasTimedOutSubquery(const HybridRequest *hreq) {
  for (size_t i = 0; i < hreq->nrequests; ++i) {
    if (hreq->subqueriesReturnCodes[i] == RS_RESULT_STOPPED) {
      return true;
    }
  }
  return false;
}

static int replyForHybridPreExecutionTimeout(RedisModuleCtx *ctx, bool internal,
                                             ProfileOptions profileOptions) {
  const bool isProfile = profileOptions & EXEC_WITH_PROFILE;
  const RSTimeoutPolicy timeoutPolicy = RSGlobalConfig.timeoutConfigParams.timeoutPolicy;
  const bool shouldReplyWithError =
      ShouldReplyWithTimeoutError(RS_RESULT_STOPPED, timeoutPolicy, isProfile);

  if (shouldReplyWithError) {
    QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_TIMED_OUT, 1, !internal);
    return RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_TIMED_OUT));
  }

  return common_hybrid_query_reply_empty(ctx, QUERY_ERROR_CODE_TIMED_OUT, internal, isProfile);
}

// Reply with warnings, adding suffixes to indicate the originating context
// (search/vsim/post-processing)
static HybridWarningMask replyWarningsWithSuffixes(RedisModule_Reply *reply, HybridRequest *hreq,
                                                   QueryProcessingCtx *qctx, int postProcessingRC) {
  HybridWarningMask warnings = HYBRID_WARNING_NONE;

  // Handle warnings from each subquery, adding appropriate suffix
  for (size_t i = 0; i < hreq->nrequests; ++i) {
    QueryError* err = &hreq->requests[i]->base.reply.err;
    const char* suffix = i == 0 ? SEARCH_SUFFIX : VSIM_SUFFIX;
    const int subQueryReturnCode = hreq->subqueriesReturnCodes[i];
    warnings |= handleAndReplyWarning(reply, err, subQueryReturnCode, suffix, false);
  }

  // Handle warnings from post-processing stage
  const bool timeoutInSubquery = warnings & HYBRID_WARNING_TIMEOUT;
  warnings |= handleAndReplyWarning(reply, qctx->err, postProcessingRC, POST_PROCESSING_SUFFIX,
                                    timeoutInSubquery);

  return warnings;
}

static void HREQ_Execute_Callback(blockedClientHybridCtx *BCHCtx);
static void blockedClientHybridCtx_destroy(blockedClientHybridCtx *BCHCtx);

// Serializes a result for the `FT.HYBRID` command.
// The format is consistent, i.e., does not change according to the values of
// the reply, or the RESP protocol used.
static void serializeResult_hybrid(HybridRequest *hreq, RedisModule_Reply *reply, const SearchResult *r,
                              const cachedVars *cv) {
  const uint32_t options = HREQ_RequestFlags(hreq);
  const RSDocumentMetadata *dmd = SearchResult_GetDocumentMetadata(r);
  const RLookup *lk = cv->lastLookup;
  const RLookupRow *rowData = SearchResult_GetRowData(r);
  const bool withFields = !(options & QEXEC_F_SEND_NOFIELDS);
  // Expired rows never get here: the loaders drop them (see loaderResultIsEmittable), which is what lets
  // the field map be declared. One that slipped through would serialize as an empty map, not a stray null.
  RS_ASSERT(!(SearchResult_GetFlags(r) & Result_ExpiredDoc));

  // Fields are entries of the result map itself.
  const size_t fields = withFields ? RedisModule_Reply_RLookupRowLen(lk, rowData, RLOOKUP_F_NOFLAGS, RLOOKUP_F_HIDDEN) : 0;
  RedisModule_Reply_MapWithLen(reply, !!(options & QEXEC_F_SEND_SCORES) + fields); // >result

  // Reply should have the same structure of an FT.AGGREGATE reply

  if (options & QEXEC_F_SEND_SCORES) {
    RedisModule_Reply_SimpleString(reply, "score");
    if (!(options & QEXEC_F_SEND_SCOREEXPLAIN)) {
      // This will become a string in RESP2
      RedisModule_Reply_Double(reply, SearchResult_GetScore(r));
    } else {
      RedisModule_Reply_ArrayWithLen(reply, SCORE_WITH_EXPLAIN_REPLY_LEN);
      RedisModule_Reply_Double(reply, SearchResult_GetScore(r));
      SEReply(reply, SearchResult_GetScoreExplain(r));
    }
  }

  if (withFields) {
    // Excludes hidden fields. Hybrid does not use RETURN fields (it uses
    // LOAD fields), so no flags are required. The schema rule's special
    // fields (score/language/payload) are hidden from creation (see the
    // spec cache's rule names), so this path never touches the spec — it
    // may already be gone by reply time.
    SendReplyFlags flags = (options & QEXEC_F_TYPED) ? SENDREPLY_FLAG_TYPED : 0;
    flags |= (options & QEXEC_FORMAT_EXPAND) ? SENDREPLY_FLAG_EXPAND : 0;

    RedisModule_Reply_RLookupRow(reply, lk, rowData, RLOOKUP_F_NOFLAGS, RLOOKUP_F_HIDDEN, flags, HREQ_SearchCtx(hreq)->apiVersion);
  }
#ifdef ENABLE_ASSERT
  if (!QueryRequest_UsesReplyCallback(&hreq->base) &&
      (hreq->reqflags & QEXEC_F_RUN_IN_BACKGROUND)) {
    SyncPoint_Wait(IsCoordinator(hreq) ? SYNC_POINT_DURING_COORD_BACKGROUND_REPLY_ENCODE
                                       : SYNC_POINT_DURING_BACKGROUND_REPLY_ENCODE);
  }
#endif
}

#ifdef ENABLE_ASSERT
// SyncPoint stop predicate: break out of a sync-point wait when the request
// has timed out (so BG can release as soon as the main-thread timeout callback
// fires) or when a writer is parked on a spec rwlock (mirrors the AGG-side
// predicate at aggregate_exec.c:areq_timeout_or_pending_spec_writers).
static bool hreq_timeout_or_pending_spec_writers(void *arg) {
  HybridRequest *hreq = arg;
  return QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits) ||
         PendingSpecWriters_Get() > 0;
}

static bool hreq_timed_out(void *arg) {
  HybridRequest *hreq = arg;
  return QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits);
}
#endif

void HybridRequest_LinkReturnStrictSafeLoaderSyncCtx(HybridRequest *hreq) {
  // The tail and every subquery pipeline link the top-level request, whose
  // GIL-handshake state is a counter shared by concurrent loaders.
  RPSafeLoader_SetSyncCtx(&hreq->tailPipeline->qctx, &hreq->base);

  for (size_t i = 0; i < hreq->nrequests; i++) {
    AREQ *subquery = hreq->requests[i];
    if (subquery) {
      RPSafeLoader_SetSyncCtx(AREQ_QueryProcessingCtx(subquery), &hreq->base);
    }
  }
}

bool HybridRequest_TimeoutPreemptSafeLoaderGIL(HybridRequest *hreq) {
  // The tail and all subquery safe loaders share the top-level request, so a
  // single check covers every pipeline.
  return QueryRequest_TimeoutPreemptSafeLoaderGIL(&hreq->base);
}

static void startPipelineHybrid(HybridRequest *hreq, ResultProcessor *rp, SearchResult ***results, SearchResult *r, int *rc) {
  CommonPipelineCtx ctx = {
    .limits = &hreq->base.limits,
    .oomPolicy = hreq->base.reqConfig.oomPolicy,
    // Only for AggregateResults' debug pause, which a subquery timeout releases:
    // HybridRequest_PropagateTimeoutToSubqueries marks every subquery AREQ.
    .areq = hreq->requests[SEARCH_INDEX],
  };

#ifdef ENABLE_ASSERT
  // Sync point (debug): pause before the TryClaim race
  SyncPoint_WaitUntil(SYNC_POINT_BEFORE_HYBRID_RESULTS_CLAIM, hreq_timeout_or_pending_spec_writers, hreq);
#endif

  // Bail if the RETURN-STRICT timeout callback already owns the reply.
  // The timeout check MUST come first so it short-circuits the CAS.
  if (HybridRequest_RequiresThreadsSyncResults(hreq) &&
      (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits) ||
       !HybridRequest_TryClaimAggregateResults(hreq))) {
    *rc = RS_RESULT_STOPPED;
    return;
  }

  if (HybridRequest_RequiresThreadsSyncResults(hreq)) {
    HybridRequest_LinkReturnStrictSafeLoaderSyncCtx(hreq);
  }

  startPipelineCommon(&ctx, rp, results, r, rc);

  // Pipeline done without timing out; the caller now enters the reply phase
  // (marker only; never forces a timeout).
  if (*rc != RS_RESULT_STOPPED) {
    HybridRequest_SetExecutionStage(hreq, QUERY_TIMEOUT_STAGE_REPLY);
  }
}

static void finishSendChunk_HREQ(HybridRequest *hreq, SearchResult **results, SearchResult *r,
                                 rs_wall_clock_ns_t duration, bool countQuery) {
  if (results) {
    destroyResults(results);
  } else {
    SearchResult_Destroy(r);
  }

  if (countQuery) {
    uint32_t reqflags = HREQ_RequestFlags(hreq);
    TotalGlobalStats_CountQuery(reqflags, duration);
  }

  // Reset the total results length
  QueryProcessingCtx *qctx = &hreq->tailPipeline->qctx;
  qctx->totalResults = 0;
  qctx->skippedResults = 0;
}

// A subquery checkpoint stopped the request for memory (its own limits carry the stop).
static bool HybridRequest_HasMemoryStoppedSubquery(HybridRequest *hreq) {
  for (size_t i = 0; i < hreq->nrequests; ++i) {
    if (QueryRequestLimits_IsMemoryStopped(&hreq->requests[i]->base.limits)) {
      return true;
    }
  }
  return false;
}

// Under FAIL a soft tail error is not selected as fatal, so it must not mask the OOM failure.
// The tail slot outranks the subquery slots when the fatal error is selected, so an OOM installed
// on it would hide a sibling subquery's fatal error: returns false then, leaving the slot alone.
static bool clearSoftTailErrorForOom(HybridRequest *hreq, QueryError *err) {
  for (size_t i = 0; i < hreq->nrequests; ++i) {
    if (QueryError_HasError(&hreq->requests[i]->base.reply.err)) {
      return false;
    }
  }
  if (!HybridRequest_GetFatalError(hreq)) {
    QueryError_ClearError(err);
  }
  return true;
}

// Maps each stopped subquery's code through ApplyOomStop with that subquery's own limits, which
// carry its stop and its deadline, so the merger's codes, the cursor reply and the inline reply
// agree. Returns RS_RESULT_ERROR on an OOM error (set in `err`), RS_RESULT_STOPPED when a subquery
// still ends on a timeout, and RS_RESULT_EOF otherwise.
static int HybridRequest_ApplySubqueryOomStops(HybridRequest *hreq, QueryError *err) {
  int outcome = RS_RESULT_EOF;
  for (size_t i = 0; i < hreq->nrequests; ++i) {
    if (hreq->subqueriesReturnCodes[i] != RS_RESULT_STOPPED) {
      continue;
    }
    hreq->subqueriesReturnCodes[i] = ApplyOomStop(
        &hreq->requests[i]->base.limits, hreq->base.reqConfig.oomPolicy, err, RS_RESULT_STOPPED);
    if (hreq->subqueriesReturnCodes[i] == RS_RESULT_ERROR) {
      return RS_RESULT_ERROR;
    }
    if (hreq->subqueriesReturnCodes[i] == RS_RESULT_STOPPED) {
      outcome = RS_RESULT_STOPPED;
    }
  }
  return outcome;
}

int HybridRequest_ApplyOomStop(HybridRequest *hreq, int rc) {
  // The timeout callback owns the reply of a blocked-client timeout: no OOM stop, of a subquery or
  // of the tail, relabels it.
  if (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits)) {
    return rc;
  }
  const RSOomPolicy oomPolicy = hreq->base.reqConfig.oomPolicy;
  QueryError *err = hreq->tailPipeline->qctx.err;
  const bool tailStopped =
      rc == RS_RESULT_STOPPED && QueryRequestLimits_IsMemoryStopped(&hreq->base.limits);
  if (oomPolicy == OomPolicy_Fail &&
      (tailStopped || HybridRequest_HasMemoryStoppedSubquery(hreq)) &&
      !clearSoftTailErrorForOom(hreq, err)) {
    // A subquery's fatal error is the reply's error; the OOM must not take the tail slot over it.
    return RS_RESULT_ERROR;
  }
  if (HybridRequest_ApplySubqueryOomStops(hreq, err) == RS_RESULT_ERROR) {
    return RS_RESULT_ERROR;
  }
  for (size_t i = 0; i < hreq->nrequests; ++i) {
    // A subquery stage that kept its rows past the stop may hold no more than the merger's
    // WINDOW takes, so the merger never reads the subquery's stop.
    // A tail stop before the merger runs does not wait for the depleter threads that write it.
    if (RS_AtomicBoolLoadRelaxed(&AREQ_QueryProcessingCtx(hreq->requests[i])->oomCut)) {
      QueryError_SetQueryOOMWarning(err);
    }
  }
  // A tail stage that kept its rows past an OOM stop may fill the pager's LIMIT, so the reply ends
  // before the stop is read; when no later cursor read reports it, the reply is cut.
  const bool lastReply =
      rc == RS_RESULT_EOF || (rc == RS_RESULT_OK && !(hreq->reqflags & QEXEC_F_IS_CURSOR));
  if (lastReply && oomPolicy != OomPolicy_Fail && hreq->tailPipeline->qctx.oomCut) {
    QueryError_SetQueryOOMWarning(err);
  }
  return ApplyOomStop(&hreq->base.limits, oomPolicy, err, rc);
}

static int HREQ_populateReplyWithResults(RedisModule_Reply *reply,
  SearchResult **results, HybridRequest *hreq, cachedVars *cv) {
    // populate the reply with an array containing the serialized results
    int len = array_len(results);
    bool stopped = false;
    array_foreach(results, res, {
      stopped =
          stopped || StoredResults_ShouldStop(&hreq->base.limits, hreq->base.reqConfig.oomPolicy,
                                              hreq->tailPipeline->qctx.err);
      if (!stopped) {
        serializeResult_hybrid(hreq, reply, res, cv);
      }
      SearchResult_Destroy(res);
      rm_free(res);
    });
    array_free(results);
    return len;
}

// Under ON_OOM FAIL a memory stop before the replay of buffered rows is the reply's error, so it is
// checked before the fatal error is selected and the header written. A timeout or an error that
// ended the pipeline owns the reply.
static void stopBeforeReply_hybrid(HybridRequest *hreq, SearchResult **results, int rc) {
  QueryError *err = hreq->tailPipeline->qctx.err;
  if (results && (rc == RS_RESULT_OK || rc == RS_RESULT_EOF) &&
      !HybridRequest_GetFatalError(hreq) &&
      StoredResults_StopBeforeReply(&hreq->base.limits, hreq->base.reqConfig.oomPolicy, err)) {
    // A soft tail error in the slot kept the OOM error out; it is cleared now.
    QueryError_ClearError(err);
    QueryError_SetCode(err, QUERY_ERROR_CODE_OUT_OF_MEMORY);
  }
}

/**
 * Handles error/timeout checking and sends error reply if needed.
 * Returns true if an error was sent (caller should skip to cleanup).
 */
/* Record this hybrid request's blocked-client timeout into the per-stage
 * breakdown, at the stage its execution-phase marker had reached when the deadline
 * fired. Must be called exactly once per blocked-client timeout callback, right
 * after QueryRequestLimits_MarkTimedOut (which freezes the marker). */
static inline void recordHREQTimeoutStage(HybridRequest *hreq, bool isError, bool coord) {
  QueryTimeoutStageStats_Record(HybridRequest_ExecutionStage(hreq), isError, coord);
}

static bool handleSendChunkError_hybrid(HybridRequest *hreq, RedisModule_Reply *reply, const QueryError *err, int rc) {
#ifdef ENABLE_ASSERT
  if (!QueryRequest_UsesReplyCallback(&hreq->base) &&
      (hreq->reqflags & QEXEC_F_RUN_IN_BACKGROUND)) {
    SyncPoint_Wait(IsCoordinator(hreq) ? SYNC_POINT_BEFORE_COORD_BACKGROUND_REPLY_ENCODE
                                       : SYNC_POINT_BEFORE_BACKGROUND_REPLY_ENCODE);
  }
#endif
  // The timeout callback already counted errors for discarded background replies.
  const bool countError = QueryRequest_UsesReplyCallback(&hreq->base) ||
                          !QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits);
  if (err && ShouldReplyWithError(QueryError_GetCode(err), hreq->base.limits.timeout.config.timeoutPolicy, IsProfile(hreq))) {
    if (countError) {
      QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(err), 1, COORD_ERR_WARN);
    }
    RedisModule_Reply_Error(reply, QueryError_GetUserError(err));
    return true;
  } else if (ShouldReplyWithTimeoutError(rc, hreq->base.limits.timeout.config.timeoutPolicy, IsProfile(hreq))) {
    if (countError) {
      QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_TIMED_OUT, 1, COORD_ERR_WARN);
    }
    ReplyWithTimeoutError(reply);
    return true;
  }
  return false;
}

/**
 * Prepares reply structure for hybrid format.
 * Opens the map and adds total_results.
 */
static void prepareSendChunkReply_hybrid(HybridRequest *hreq, RedisModule_Reply *reply,
  QueryProcessingCtx *qctx) {
  // RESP2 appends the profile as a bare trailing element, so the root is a flat array there.
  RedisModule_Reply_MapOrArray(reply);

  // <total_results> - matches minus rows the loader dropped (deleted/re-indexed mid-load).
  RedisModule_ReplyKV_LongLong(reply, "total_results", QITR_ReportedTotal(qctx));

  RedisModule_ReplyKV_Array(reply, "results"); // >results
}

/**
 * Finishes reply structure for hybrid format.
 * Closes results array, adds warnings, execution_time, profile, and closes the map.
 */
static void finishSendChunkReply_hybrid(HybridRequest *hreq, RedisModule_Reply *reply,
  QueryProcessingCtx *qctx, int rc) {
  RedisModule_Reply_ArrayEnd(reply); // >results

  // warnings
  HybridWarningMask warnings = HYBRID_WARNING_NONE;
  RedisModule_ReplyKV_Array(reply, "warnings"); // >warnings
  // bgScanOOM is captured from the spec while a strong reference is held; the
  // reply path must not read the spec — it may outlive the last strong ref.
  if (qctx->bgScanOOM) {
    RedisModule_Reply_SimpleString(reply, QUERY_WINDEXING_FAILURE);
  }
  // Fold subquery-level OOM warning bits (e.g. a shard's cursor-mapping OOM
  // warning folded by rpnet) into the tail error: the OOM warning is
  // query-scoped, not per-subquery, so it is emitted once here.
  bool oomWarning = QueryError_HasQueryOOMWarning(qctx->err);
  for (size_t i = 0; i < hreq->nrequests; ++i) {
    oomWarning = oomWarning || QueryError_HasQueryOOMWarning(&hreq->requests[i]->base.reply.err);
  }
  if (oomWarning) {
    QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_OUT_OF_MEMORY_COORD, 1, COORD_ERR_WARN);
    // Cluster mode only: handled directly here instead of through handleAndReplyWarning()
    // because this warning is not related to subqueries or post-processing terminology
    RedisModule_Reply_SimpleString(reply, QUERY_WOOM_COORD);
  }
  const bool timeoutWarningReplied = QueryError_GetCode(qctx->err) == QUERY_ERROR_CODE_TIMED_OUT;
  if (timeoutWarningReplied) {
    RedisModule_Reply_SimpleString(reply, QueryWarning_Strwarning(QUERY_WARNING_CODE_TIMED_OUT));
    warnings |= HYBRID_WARNING_TIMEOUT;
  }
  if (!timeoutWarningReplied && HybridRequest_HasShardTimedOutWarning(hreq) &&
      !HybridRequest_HasTimedOutSubquery(hreq)) {
    RedisModule_Reply_SimpleString(reply, QueryWarning_Strwarning(QUERY_WARNING_CODE_TIMED_OUT));
    warnings |= HYBRID_WARNING_TIMEOUT;
  }
  // The cap flag is mirrored on both subqueries by parseHybridCommand; checking
  // the search subquery is sufficient.
  const AREQ *searchReq = hreq->requests[SEARCH_INDEX];
  if (searchReq->stateflags & QEXEC_S_MAX_TIMEOUT_CAPPED) {
    RedisModule_Reply_SimpleString(reply, QueryWarning_Strwarning(QUERY_WARNING_CODE_MAX_TIMEOUT_CAPPED));
  }

  warnings |= replyWarningsWithSuffixes(reply, hreq, qctx, rc);
  updateHybridWarningMetrics(warnings);

  RedisModule_Reply_ArrayEnd(reply); // >warnings

  // execution_time
  const rs_wall_clock_ns_t duration = rs_wall_clock_elapsed_ns(&hreq->profileClocks.initClock);
  double executionTime = rs_wall_clock_convert_ns_to_ms_d(duration);
  RedisModule_ReplyKV_Double(reply, "execution_time", executionTime);

  if (IsProfile(hreq)) {
    hreq->profile(reply, hreq);
  }

  RedisModule_Reply_MapOrArrayEnd(reply);
}

/**
 * Serializes results and handles the main reply logic for hybrid.
 * Sets *results to NULL after consuming them, so finishSendChunk_HREQ won't double-free.
 * Returns true if reply was sent, false if error/timeout occurred before replying.
 */
static bool serializeAndReplyResults_hybrid(HybridRequest *hreq, RedisModule_Reply *reply,
                                            ResultProcessor *rp, QueryProcessingCtx *qctx, int rc,
                                            cachedVars *cv, SearchResult *r,
                                            SearchResult ***results, const QueryError *err) {

  // If an error occurred, or a timeout in strict mode - return a simple error
  if (handleSendChunkError_hybrid(hreq, reply, err, rc)) {
    return false;
  }

  prepareSendChunkReply_hybrid(hreq, reply, qctx);

  if (*results != NULL) {
    HREQ_populateReplyWithResults(reply, *results, hreq, cv);
    *results = NULL;  // Results consumed and freed by HREQ_populateReplyWithResults
  } else {
    if (rp->parent->resultLimit && rc == RS_RESULT_OK) {
      serializeResult_hybrid(hreq, reply, r, cv);
    }

    SearchResult_Clear(r);
    if (rc == RS_RESULT_OK && rp->parent->resultLimit) {
      while (--rp->parent->resultLimit && !PipelineRead_ShouldStop(rp->parent, &rc) &&
             (rc = rp->Next(rp, r)) == RS_RESULT_OK) {
        serializeResult_hybrid(hreq, reply, r, cv);
        SearchResult_Clear(r);
      }
      // A stop for OOM in the reply loop keeps the rows already serialized.
      rc = HybridRequest_ApplyOomStop(hreq, rc);
    }
  }

  finishSendChunkReply_hybrid(hreq, reply, qctx, rc);
  return true;
}

#ifdef ENABLE_ASSERT
// Helper function to pause before/after store results for hybrid (for testing timeout during store).
// The pause is gated by the global StoreResultsDebugCtx scope: INTERNAL_ONLY skips
// non-internal (user-facing) HybridRequests, NON_INTERNAL_ONLY skips internal
// (coordinator-dispatched) HybridRequests, and the default (BOTH) applies to all.
static inline void debugPauseStoreResultsHybrid(HybridRequest *hreq, bool before) {
  // Only pause if we are using reply callback (otherwise we don't store results)
  if (!QueryRequest_UsesReplyCallback(&hreq->base)) {
    return;
  }
  bool enabled = before ? StoreResultsDebugCtx_IsPauseBeforeEnabled()
                        : StoreResultsDebugCtx_IsPauseAfterEnabled();
  if (!enabled) return;
  StoreResultsScope scope = StoreResultsDebugCtx_GetScope();
  bool is_internal = IsInternal(hreq);
  if (scope == STORE_RESULTS_SCOPE_INTERNAL_ONLY     && !is_internal) return;
  if (scope == STORE_RESULTS_SCOPE_NON_INTERNAL_ONLY &&  is_internal) return;
  StoreResultsDebugCtx_SetPause(true);
  while (StoreResultsDebugCtx_IsPaused()) {
    // Check if timed out - break to avoid deadlock with timeout callback
    if (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits)) {
      StoreResultsDebugCtx_SetPause(false);
      break;
    }
    usleep(1000);  // Spin-wait with 1ms sleep
  }
}

// Helper function to pause before/after hybrid cursor storage ONLY (separate command)
static inline void debugPauseHybridStoreCursors(HybridRequest *hreq, bool before) {
  bool enabled = before ? HybridStoreCursorsDebugCtx_IsPauseBeforeEnabled()
                        : HybridStoreCursorsDebugCtx_IsPauseAfterEnabled();
  if (enabled) {
    HybridStoreCursorsDebugCtx_SetPause(true);
    while (HybridStoreCursorsDebugCtx_IsPaused()) {
      if (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits)) {
        HybridStoreCursorsDebugCtx_SetPause(false);
        break;
      }
      usleep(1000);
    }
  }
}
#else
static inline void debugPauseStoreResultsHybrid(HybridRequest *hreq, bool before) {
  UNUSED(hreq);
  UNUSED(before);
}
static inline void debugPauseHybridStoreCursors(HybridRequest *hreq, bool before) {
  UNUSED(hreq);
  UNUSED(before);
}
#endif

/**
 * Store pipeline results for reply_callback path (FAIL policy with workers).
 * Called after startPipelineHybrid when using reply_callback mode.
 * Stores results in hreq->base.reply so serializeStoredResults_hybrid can be called
 * from the reply_callback on the main thread.
 *
 * @param hreq The hybrid request
 * @param results Pipeline results (ownership transferred to hreq->base.reply)
 * @param rc Pipeline return code
 * @param cv Cached variables for result serialization
 */
void HREQ_StoreResults(HybridRequest *hreq, SearchResult **results, int rc, cachedVars cv) {
  hreq->base.reply.results = results;
  hreq->base.reply.rc = rc;
  hreq->base.reply.cv = cv;
  hreq->base.reply.hasStoredResults = true;

}

// Callback-based paths store early errors for the main thread.
// Background FAIL replies with the error directly; RETURN may reply empty with a warning.
void HREQ_ReplyOrStoreError(HybridRequest *hreq, RedisModuleCtx *ctx, QueryError *status) {
  if (!QueryRequest_UsesReplyCallback(&hreq->base)) {
    QueryRequest_RecordInlineReply(&hreq->base);
  }
  if (QueryRequest_UsesReplyCallback(&hreq->base)) {
    // Deep copy since QueryError contains heap-allocated strings.
    // reply_callback will clear the stored error after replying.
    QueryError_ClearError(&hreq->base.reply.err);
    QueryError_CloneFrom(status, &hreq->base.reply.err);
    // Clear the original to avoid leaking heap-allocated strings.
    QueryError_ClearError(status);
  } else if (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits)) {
    // The timeout callback already replied and counted the error.
    QueryError_ClearError(status);
  } else if (hreq->base.limits.timeout.config.timeoutPolicy != TimeoutPolicy_Fail &&
             !ShouldReplyWithError(QueryError_GetCode(status),
                                   hreq->base.limits.timeout.config.timeoutPolicy,
                                   IsProfile(hreq))) {
    // Error is a timeout under a non-fail policy, which must not surface as an
    // error: reply an empty result set with the timeout warning instead.
    common_hybrid_query_reply_empty(ctx, QueryError_GetCode(status),
                                    IsInternal(hreq), IsProfile(hreq));
    QueryError_ClearError(status);
  } else {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(status), 1, !HREQ_IsInternal(hreq));
    QueryError_ReplyAndClear(ctx, status);
  }
}

/**
 * Activates the pipeline embedded in `hreq`, and serializes the appropriate
 * response to the client, according to the RESP protocol used (2/3).
 *
 * Note: Currently this is used only by the `FT.HYBRID` command, that does
 * not support cursors, thus this function does not handle
 * those cases. Support should be added as these features are added.
 *
 * Profile data is handled via the hreq->profile callback.
 *
 * @param hreq The hybrid request with built pipeline
 * @param reply Redis module reply object
 * @param limit Maximum number of results to return
 * @param cv Cached variables for result processing
 */
void sendChunk_hybrid(HybridRequest *hreq, RedisModule_Reply *reply, size_t limit, cachedVars cv) {
    SearchResult r = SearchResult_New();
    int rc = RS_RESULT_EOF;
    QueryProcessingCtx *qctx = &hreq->tailPipeline->qctx;
    ResultProcessor *rp = qctx->endProc;
    SearchResult **results = NULL;
    const QueryError *fatalError = NULL;
    bool countQuery = true;

    // Set the chunk size limit for the query
    rp->parent->resultLimit = limit;

    // Check if timed out before executing pipeline
    if (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits)) {
      // Timeout callback already replied - skip to cleanup without replying
      goto done_err;
    }

    startPipelineHybrid(hreq, rp, &results, &r, &rc);
    // A tail stop can skip the merger's wait; subquery errors are read next.
    for (size_t i = 0; i < hreq->nrequests; i++) {
      ResultProcessor *d = AREQ_QueryProcessingCtx(hreq->requests[i])->endProc;
      if (d->type == RP_PROFILE) d = d->upstream;
      if (d->type == RP_SAFE_DEPLETER) RPSafeDepleter_WaitForCompletion(d);
    }
    rc = HybridRequest_ApplyOomStop(hreq, rc);

    // Refresh the background-scan-OOM capture now that the tail pipeline has
    // drained, mirroring the aggregate startPipeline: the reply path reads
    // only the capture, and this is its freshest read under the still-held
    // execution reference.
    {
      RedisSearchCtx *sctx = HREQ_SearchCtx(hreq);
      if (sctx && sctx->spec) {
        qctx->bgScanOOM |= RS_AtomicBoolLoadRelaxed(&sctx->spec->scan_failed_OOM);
      }
    }

    if (QueryRequest_UsesReplyCallback(&hreq->base)) {
      // Store results for reply_callback (includes cv)
      debugPauseStoreResultsHybrid(hreq, true);  // pause before
      HREQ_StoreResults(hreq, results, rc, cv);
      debugPauseStoreResultsHybrid(hreq, false); // pause after

      // Signal completion for main-thread timeout
      if (HybridRequest_RequiresThreadsSyncResults(hreq)) {
        HybridRequest_SignalAggregateResultsComplete(hreq);
      }

      return;
    }

    QueryRequest_RecordInlineReply(&hreq->base);

    stopBeforeReply_hybrid(hreq, results, rc);
    fatalError = HybridRequest_GetFatalError(hreq);
    countQuery = !fatalError || QueryError_GetCode(fatalError) == QUERY_ERROR_CODE_TIMED_OUT;
    serializeAndReplyResults_hybrid(hreq, reply, rp, qctx, rc, &cv, &r, &results, fatalError);
#ifdef ENABLE_ASSERT
    if (hreq->reqflags & QEXEC_F_RUN_IN_BACKGROUND) {
      SyncPoint_Wait(IsCoordinator(hreq) ? SYNC_POINT_AFTER_COORD_BACKGROUND_REPLY_ENCODE
                                         : SYNC_POINT_AFTER_BACKGROUND_REPLY_ENCODE);
    }
#endif

done_err:
  finishSendChunk_HREQ(hreq, results, &r, rs_wall_clock_elapsed_ns(&hreq->profileClocks.initClock),
                       countQuery);
}

/**
 * Serialize results from stored state (reply_callback path for RETURN_STRICT).
 * Called by DistHybridReplyCallback on the main thread after background thread stored results.
 */
void serializeStoredResults_hybrid(HybridRequest *hreq, RedisModule_Reply *reply) {
    QueryProcessingCtx *qctx = &hreq->tailPipeline->qctx;
    ResultProcessor *rp = qctx->endProc;
    ChunkReplyState *stored = &hreq->base.reply;

    // Create a stack-allocated SearchResult for finishSendChunk_HREQ cleanup
    SearchResult r = SearchResult_New();

    // Get stored results and rc
    SearchResult **results = stored->results;
    int rc = stored->rc;
    stopBeforeReply_hybrid(hreq, results, rc);
    const QueryError *fatalError = HybridRequest_GetFatalError(hreq);
    bool countQuery = !fatalError || QueryError_GetCode(fatalError) == QUERY_ERROR_CODE_TIMED_OUT;

    serializeAndReplyResults_hybrid(hreq, reply, rp, qctx, rc, &stored->cv, &r, &results,
                                    fatalError);

    // Clear stored results pointer since ownership was transferred
    stored->results = NULL;
    stored->hasStoredResults = false;

    finishSendChunk_HREQ(hreq, results, &r,
                         rs_wall_clock_elapsed_ns(&hreq->profileClocks.initClock), countQuery);
}

// Simple version of sendChunk_hybrid that returns empty results for hybrid queries.
// Handles RESP3 protocol with map structure including total_results, results, warning, and execution_time.
// Includes OOM warning when QueryError has OOM status.
// Currently used during OOM conditions early bailout and return empty results instead of failing.
// Based on sendChunk_hybrid patterns.
void sendChunk_ReplyOnly_HybridEmptyResults(RedisModule_Reply *reply, QueryError *err,
                                            const char **suffixes, size_t count, bool capped) {
    RedisModule_Reply_Map(reply);

    // total_results
    RedisModule_ReplyKV_LongLong(reply, "total_results", 0);

    // results (empty array)
    RedisModule_ReplyKV_Array(reply, "results");
    RedisModule_Reply_ArrayEnd(reply);

    // warning
    RedisModule_ReplyKV_Array(reply, "warnings");
    if (QueryError_GetCode(err) == QUERY_ERROR_CODE_TIMED_OUT) {
        QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_TIMED_OUT, 1, COORD_ERR_WARN);
        if (capped) {
          RedisModule_Reply_SimpleString(reply, QueryWarning_Strwarning(QUERY_WARNING_CODE_MAX_TIMEOUT_CAPPED));
        }
        const char *warning = QueryWarning_Strwarning(QUERY_WARNING_CODE_TIMED_OUT);
        if (!count) ReplyWarning(reply, warning, NULL);
        for (size_t i = 0; i < count; ++i) ReplyWarning(reply, warning, suffixes[i]);
    } else if (QueryError_HasQueryOOMWarning(err)) {
        QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_OUT_OF_MEMORY_COORD, 1, COORD_ERR_WARN);
        // This function is called by Coordinator or SA
        RedisModule_Reply_SimpleString(reply, QUERY_WOOM_COORD);
    }
    RedisModule_Reply_ArrayEnd(reply);

    // execution_time
    RedisModule_ReplyKV_Double(reply, "execution_time", 0.0);

    RedisModule_Reply_MapEnd(reply);
}

static inline void freeHybridParams(HybridPipelineParams *hybridParams) {
  if (hybridParams == NULL) {
    return;
  }
  HybridPipelineParams_Cleanup(hybridParams);
  rm_free(hybridParams);
}

/**
 * Execute the hybrid search pipeline and send results to the client.
 * This function uses the hybrid-specific result serialization functions.
 * @param hreq The HybridRequest with built pipeline
 * @param ctx Redis module context for sending the reply
 * @param sctx Redis search context
 */
void HybridRequest_Execute(HybridRequest *hreq, RedisModuleCtx *ctx, RedisSearchCtx *sctx) {
    AGGPlan *plan = &hreq->tailPipeline->ap;
    cachedVars cv = {
        .lastLookup = AGPLN_GetLookup(plan, NULL, AGPLN_GETLOOKUP_LAST),
        .lastAstp = AGPLN_GetArrangeStep(plan)
    };

    RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
    sendChunk_hybrid(hreq, reply, UINT64_MAX, cv);
    RedisModule_EndReply(reply);
}

static inline void replyWithCursors(RedisModuleCtx *replyCtx, HybridRequest *hreq,
                                     bool timedOut) {
    RedisModule_Reply _reply = RedisModule_NewReply(replyCtx), *reply = &_reply;
    // Send map of cursor IDs as response
    RedisModule_Reply_Map(reply);
    for (size_t i = 0; i < hreq->nrequests; i++) {
      AREQ *areq = hreq->requests[i];
      if (IsHybridSearchSubquery(areq)) {
        RedisModule_ReplyKV_LongLong(reply, "SEARCH", areq->base.cursorInfo.id);
      } else if (IsHybridVectorSubquery(areq)) {
        RedisModule_ReplyKV_LongLong(reply, "VSIM", areq->base.cursorInfo.id);
      } else {
        RS_ABORT_ALWAYS("Unknown subquery type");
      }
    }
    RedisModule_ReplyKV_Array(reply, "warnings"); // >warnings
    if (timedOut) {
      QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_TIMED_OUT, 1, SHARD_ERR_WARN);
      RedisModule_Reply_SimpleString(reply, QueryWarning_Strwarning(QUERY_WARNING_CODE_TIMED_OUT));
    }
    // The shard wording, which the coordinator maps to ON_OOM.
    if (HybridRequest_HasMemoryStoppedSubquery(hreq)) {
      // One count per stopped subquery, as in the cursor reads, which must not count it again.
      for (size_t i = 0; i < hreq->nrequests; i++) {
        AREQ *areq = hreq->requests[i];
        if (QueryRequestLimits_IsMemoryStopped(&areq->base.limits)) {
          QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_OUT_OF_MEMORY_COORD, 1,
                                                 SHARD_ERR_WARN);
          areq->stateflags |= QEXEC_S_OOM_WARNING_COUNTED;
        }
      }
      RedisModule_Reply_SimpleString(reply, QUERY_WOOM_SHARD);
    }
    for (size_t i = 0; i < hreq->nrequests; i++) {
      QueryError *err = &hreq->requests[i]->base.reply.err;
      if (QueryError_HasReachedMaxPrefixExpansionsWarning(err)) {
        const char *suffix = (i == SEARCH_INDEX) ? SEARCH_SUFFIX : VSIM_SUFFIX;
        char buf[128];
        snprintf(buf, sizeof(buf), "%s %s", QUERY_WMAXPREFIXEXPANSIONS, suffix);
        QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_REACHED_MAX_PREFIX_EXPANSIONS, 1, SHARD_ERR_WARN);
        RedisModule_Reply_SimpleString(reply, buf);
      }
    }
    RedisModule_Reply_ArrayEnd(reply); // ~warnings

    RedisModule_Reply_MapEnd(reply);
    RedisModule_EndReply(reply);
}

// Collect each subquery's end depleter, unwrapping a profile RP. Returns NULL
// with status set when a pipeline's end processor is not the expected type.
static arrayof(ResultProcessor*) collectDepleters(const HybridRequest *req,
                                                  ResultProcessorType expectedType,
                                                  QueryError *status) {
    arrayof(ResultProcessor*) depleters = array_new(ResultProcessor *, req->nrequests);
    for (size_t i = 0; i < req->nrequests; i++) {
      ResultProcessor *depleter = req->requests[i]->pipeline.qctx.endProc;
      if (IsProfile(req) && depleter->type == RP_PROFILE) {
        depleter = depleter->upstream;
      }
      if (depleter->type != expectedType) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_GENERIC,
          "Unexpected depleter type: expected %s, got %s",
          RPTypeToString(expectedType), RPTypeToString(depleter->type));
        array_free(depleters);
        return NULL;
      }
      array_ensure_append_1(depleters, depleter);
    }
    return depleters;
}

// Reserve each subquery's cursor and hand it its sub-request at birth: the
// cursor owns its sub from creation (the container's reference transfers to
// cursor->query), and the container's teardown executes the disposition the
// cycle records — so every failure from here on, including a reservation that
// fails part-way, frees never-published cursors through the same path.
int HybridRequest_ReserveSubCursors(HybridRequest *req, QueryError *status) {
    for (size_t i = 0; i < req->nrequests; i++) {
      AREQ *areq = req->requests[i];
      Cursor *cursor = Cursors_Reserve(getCursorList(false), areq->sctx->spec->own_ref, areq->base.cursorConfig.maxIdle, status);
      if (!cursor) {
        RS_ASSERT(QueryError_HasError(status));
        return REDISMODULE_ERR;
      }
      cursor->queryTimeoutMS = (size_t)areq->base.limits.timeout.config.queryTimeoutMS;
      cursor->queryTimeoutPolicy = areq->base.limits.timeout.config.timeoutPolicy;
      cursor->query = &areq->base;
      areq->base.cursorInfo.id = cursor->id;
      areq->base.cursorInfo.cursor = cursor;
    }
    return REDISMODULE_OK;
}

static int finishCursors(HybridRequest *req, RedisModuleCtx *replyCtx, QueryError *status, int rc) {
    // Refresh the background-scan-OOM capture now that depletion is done: the
    // reply path reads only the capture (see finishSendChunkReply_hybrid), so
    // this is its freshest legal read.
    RedisSearchCtx *hybridSctx = HREQ_SearchCtx(req);
    if (hybridSctx && hybridSctx->spec) {
      req->tailPipeline->qctx.bgScanOOM |=
          RS_AtomicBoolLoadRelaxed(&hybridSctx->spec->scan_failed_OOM);
    }

    // Each stopped subquery follows ApplyOomStop: an OOM error, a timeout, or (EOF) a stop for
    // memory alone, whose warning replyWithCursors adds.
    if (rc == RS_RESULT_STOPPED) {
      rc = HybridRequest_ApplySubqueryOomStops(req, status);
    }
    bool depletionTimedOut = false;
    if (rc != RS_RESULT_OK && rc != RS_RESULT_EOF) {
      if (rc == RS_RESULT_STOPPED && req->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_Return) {
        // RETURN policy: keep cursors with partial results, emit warning in reply
        depletionTimedOut = true;
      } else {
        // Fatal error or FAIL policy
        if (!QueryError_HasError(status)) {
          if (rc == RS_RESULT_STOPPED) {
            QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_TIMED_OUT, "Depleting timed out");
          } else if (HybridRequest_GetError(req, status) == REDISMODULE_OK) {
            // No subquery recorded why it failed.
            QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_GENERIC, "Failed to deplete set of results, rc=%d", rc);
          }
        }
        return REDISMODULE_ERR;
      }
    }

    // Depletion is over, so the buffered rows no longer need the iterators or the snapshot they
    // were read from. Release them now rather than for as long as the cursors stay parked.
    // A depletion that stopped (a timeout or memory pressure) may leave disk reads in flight, which
    // freeing the iterators would wait out before the reply; leave that to the cursor's teardown.
    if (rc == RS_RESULT_OK) {
      HybridRequest_ReleaseDepletedUpstream(req);
    }

    // Only publish cursors after depletion has completed. A timeout that
    // races past this check is benign: the timeout reply exposes no IDs, and
    // the container's teardown frees a timed-out cycle's cursors whatever
    // their disposition.
    if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
      QueryError_SetError(status, QUERY_ERROR_CODE_TIMED_OUT, NULL);
      return REDISMODULE_ERR;
    }
    // Publication: each sub records the pause its container's teardown
    // executes — after the cursor IDs were replied, so the client cannot read
    // a cursor before receiving them (blocked-client callbacks run
    // back-to-back on the main thread).
    for (size_t i = 0; i < req->nrequests; i++) {
      req->requests[i]->base.cursorInfo.disposition = CURSOR_DISPOSITION_PAUSE;
    }
    // Cursors are published: the remaining work is handing off the mapping reply,
    // so a timeout from here on is attributed to the REPLY stage (no-op if the
    // timeout already fired, via the SetExecutionStage freeze).
    HybridRequest_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_REPLY);

    // Pause after publication (hybrid cursors only)
    debugPauseHybridStoreCursors(req, false);

    if (!QueryRequest_UsesReplyCallback(&req->base)) {
      // If we are not using reply callback, we should reply with the cursors here
      QueryRequest_RecordInlineReply(&req->base);
      replyWithCursors(replyCtx, req, depletionTimedOut);
    } // else the reply callback replies

    return REDISMODULE_OK;
}

int HybridRequest_StartCursors(HybridRequest *req, RedisModuleCtx *replyCtx, QueryError *status, bool backgroundDepletion) {
    if (req->nrequests == 0) {
      QueryError_SetError(&req->base.reply.err, QUERY_ERROR_CODE_GENERIC, "No subqueries in hybrid request");
      return REDISMODULE_ERR;
    }
    arrayof(ResultProcessor*) depleters =
        collectDepleters(req, backgroundDepletion ? RP_SAFE_DEPLETER : RP_DEPLETER, status);
    if (!depleters) {
      return REDISMODULE_ERR;
    }

    // Pause before depletion and publication (hybrid cursors only)
    debugPauseHybridStoreCursors(req, true);

    // Check if we timed out before depleting. Error returns leave the
    // sub-cursors unpublished; the container's teardown frees them.
    if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
      array_free(depleters);
      QueryError_SetError(status, QUERY_ERROR_CODE_TIMED_OUT, NULL);
      return REDISMODULE_ERR;
    }

    int rc;
    if (backgroundDepletion) {
      rc = RPSafeDepleter_DepleteAll(depleters, status);
    } else {
      // Foreground depletion for WORKERS == 0
      // Trigger synchronous depletion to read and buffer all results while the spec lock is held.
      rc = RPDepleter_DepleteAll(depleters);
    }
    for (size_t i = 0; i < req->nrequests; i++) {
      req->subqueriesReturnCodes[i] = RPDepleter_GetReturnCode(depleters[i]);
    }
    array_free(depleters);

    return finishCursors(req, replyCtx, status, rc);
}

/*
 * Internal function to build the pipeline and execute the hybrid request.
 * This function is used by both the foreground and background execution paths.
 * @param hreq The HybridRequest to build and execute
 * @param hybridParams The pipeline parameters for building the hybrid request - must be allocated with rm_calloc, freed by this function on success
 * @param ctx Redis module context for sending the reply
 * @param sctx Redis search context
 * @param status Output parameter for error reporting
 * @param internal Whether the request is internal (not exposed to the user)
 * @param depleteInBackground Whether the pipeline should be built for asynchronous depletion
 * @return REDISMODULE_OK on success, REDISMODULE_ERR on error
*/
static int buildPipelineAndExecute(HybridRequest *hreq, HybridPipelineParams *hybridParams,
                                   RedisModuleCtx *ctx, RedisSearchCtx *sctx, QueryError *status,
                                   bool internal, blockedClientHybridCtx *job) {
  const bool depleteInBackground = job != NULL;
  // Build the pipeline and execute
  bool isCursor = hreq->reqflags & QEXEC_F_IS_CURSOR;
  int rc = REDISMODULE_ERR;

  // Start measuring pipeline build time if profiling is enabled
  rs_wall_clock pipelineClock;
  const bool isProfile = hreq->tailPipeline->qctx.isProfile;
  if (isProfile) {
    rs_wall_clock_init(&pipelineClock);
  }

  // In RoR, background depleters take their own read locks after this thread unlocks,
  // bounded to the documents that existed at build time. Synchronous depletion keeps this
  // thread's lock across all subqueries. Disk depletion reads through the per-query view taken
  // during the build and needs no spec lock.
  const bool suppressSubqueryUnlocks = !depleteInBackground && !sctx->spec->diskSpec;
  bool unlockSuppressed = false;

  // QAST_Iterate reads the trie/stats, which GC can mutate concurrently, so the
  // build runs under the read lock.
  IndexSpec_LockRead(sctx->spec);

  // The vector top-k iterator reads the bound when it is created, so set it before the build.
  if (depleteInBackground && !sctx->spec->diskSpec) {
    const t_docId maxDocId = DocTable_GetMaxDocId(&sctx->spec->docs);
    for (size_t i = 0; i < hreq->nrequests; i++) {
      RedisSearchCtx *child = AREQ_SearchCtx(hreq->requests[i]);
      child->maxVisibleDocId = maxDocId;
      child->hasMaxVisibleDocId = true;
    }
  }

  // Internal commands do not have a hybrid merger and only have a depletion pipeline
  if (internal) {
    RS_LOG_ASSERT(isCursor, "Internal hybrid command must be a cursor request from a coordinator");
    isCursor = true;
    if (HybridRequest_BuildDepletionPipeline(hreq, hybridParams, depleteInBackground) !=
        REDISMODULE_OK) {
      goto done;
    }
  } else if (HybridRequest_BuildPipeline(hreq, hybridParams, depleteInBackground, status) != REDISMODULE_OK) {
    goto done;
  }

  if (sctx->spec->diskSpec || depleteInBackground) {
    for (size_t i = 0; i < hreq->nrequests; i++) {
      QITR_SuspendRootIterator(AREQ_QueryProcessingCtx(hreq->requests[i]));
    }
    IndexSpec_Unlock(sctx->spec);
  }

  // Record pipeline build time if profiling is enabled
  if (isProfile) {
    hreq->profileClocks.profilePipelineBuildTime = rs_wall_clock_elapsed_ns(&pipelineClock);
  }

  // Apply debug timeouts after pipeline is built (for _FT.DEBUG FT.HYBRID)
  if (hreq->debugParams && applyHybridDebugTimeout(hreq, hreq->debugParams) != REDISMODULE_OK) {
      QueryError_SetError(status, QUERY_ERROR_CODE_INVAL, "Failed to apply debug timeouts");
      goto done;
  }

  // Carry that one read lock into depletion.
  if (suppressSubqueryUnlocks) {
    IndexSpec_SuppressUnlock(sctx->spec);
    unlockSuppressed = true;
  }

  if (job) {
    job->depleters = collectDepleters(hreq, RP_SAFE_DEPLETER, status);
    if (!job->depleters) goto done;
    if (isCursor) {
      debugPauseHybridStoreCursors(hreq, true);
      if (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits)) {
        QueryError_SetCode(status, QUERY_ERROR_CODE_TIMED_OUT);
        goto done;
      }
    } else {
      if (HybridRequest_RequiresThreadsSyncResults(hreq)) {
        HybridRequest_LinkReturnStrictSafeLoaderSyncCtx(hreq);
      }
    }
    for (size_t i = 0; i < hreq->nrequests; ++i) RPSafeDepleter_PrepareJob(job->depleters[i]);
#ifdef ENABLE_ASSERT
    SyncPoint_WaitUntil(SYNC_POINT_BEFORE_HYBRID_DEPLETION, hreq_timed_out, hreq);
#endif
  } else if (!isCursor) {
    HybridRequest_Execute(hreq, ctx, sctx);
  } else if (HybridRequest_StartCursors(hreq, ctx, status, false) != REDISMODULE_OK) {
    goto done;
  }
  rc = REDISMODULE_OK;

done:
  if (unlockSuppressed) {
    IndexSpec_AllowUnlock(sctx->spec);
  }
  // Idempotent: a no-op if the lock was already released above or by the
  // background handoff.
  IndexSpec_Unlock(sctx->spec);
  if (rc == REDISMODULE_OK) {
    freeHybridParams(hybridParams);
  }
  return rc;
}

// Timeout callback for HybridRequest execution in Run in Threads mode.
// Called on the main thread when the blocking client times out (FAIL policy only).
// The error reply exposes no cursor IDs; any published cursors are dropped by
// the container's teardown, which sees the timedOut flag set here.
static int HybridQueryTimeoutFailCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  HybridRequest *hreq = QueryRequest_GetHybrid(request);

  // Signal timeout to background thread
  QueryRequestLimits_MarkTimedOut(&hreq->base.limits);
  HybridRequest_PropagateTimeoutToSubqueries(hreq);
  const bool coordinator = !HREQ_IsInternal(hreq);
  recordHREQTimeoutStage(hreq, /*isError=*/true, coordinator);

  // Reply with timeout error
  QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_TIMED_OUT, 1, coordinator);
  RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_TIMED_OUT));

  return REDISMODULE_OK;
}

// Timeout callback for standalone FT.HYBRID execution in Run in Threads mode.
// Called on the main thread when the blocking client times out (RETURN-STRICT
// policy only). Hybrid's merger/depleter pipeline is not safely drainable from
// the timeout callback; reply only with either an empty timeout warning or the
// results already stored by the worker.
static int HybridQueryTimeoutReturnStrictCallback(RedisModuleCtx *ctx, RedisModuleString **argv,
                                                  int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  HybridRequest *hreq = QueryRequest_GetHybrid(request);

  // Signal timeout to the worker and to all subquery depleters.
  QueryRequestLimits_MarkTimedOut(&hreq->base.limits);
  HybridRequest_PropagateTimeoutToSubqueries(hreq);
  recordHREQTimeoutStage(hreq, /*isError=*/false, !HREQ_IsInternal(hreq));

  if (HybridRequest_TryClaimAggregateResults(hreq)) {
    // The worker has not reached the tail aggregation phase yet.
    return common_hybrid_query_reply_empty(ctx, QUERY_ERROR_CODE_TIMED_OUT, false,
                                           IsProfile(hreq));
  }

  // Deadlock avoidance: if the worker is parked at the safe-loader GIL gate,
  // waiting here would hold the GIL it needs. Preempt and reply empty; the
  // worker will finish after this callback returns.
  if (HybridRequest_TimeoutPreemptSafeLoaderGIL(hreq)) {
    return common_hybrid_query_reply_empty(ctx, QUERY_ERROR_CODE_TIMED_OUT, false,
                                           IsProfile(hreq));
  }

  HybridRequest_WaitForAggregateResultsComplete(hreq);

  RS_ASSERT(hreq->base.reply.hasStoredResults);

  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  serializeStoredResults_hybrid(hreq, reply);
  RedisModule_EndReply(reply);

  return REDISMODULE_OK;
}

// Timeout callback for HybridRequest execution in Run in Threads mode.
// Called on the main thread when the blocking client times out (RETURN-STRICT policy only).
// A strict timeout drops the cycle's cursors — published or not — and replies
// cursor id 0 for both subqueries, like a timed-out aggregate cursor.
static int HybridQueryCursorTimeoutReturnStrictCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  HybridRequest *hreq = QueryRequest_GetHybrid(request);

  // Signal timeout to background thread
  QueryRequestLimits_MarkTimedOut(&hreq->base.limits);
  HybridRequest_PropagateTimeoutToSubqueries(hreq);
  // Record at the stage the deadline caught the request (REPLY once the cursors
  // were published, QUEUE/PIPELINE before that).
  recordHREQTimeoutStage(hreq, /*isError=*/false, !HREQ_IsInternal(hreq));

  common_hybrid_query_reply_empty(ctx, QUERY_ERROR_CODE_TIMED_OUT, true, IsProfile(hreq));

  return REDISMODULE_OK;
}

// Reply callback for HybridRequest execution in Run in Threads mode (FAIL policy).
// Called on the main thread when the background thread calls UnblockClient.
// For internal hybrid requests (cursor reply)
static int HybridQueryCursorReplyCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  HybridRequest *req = QueryRequest_GetHybrid(request);

  if (QueryError_HasError(&req->base.reply.err)) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&req->base.reply.err), 1, SHARD_ERR_WARN);
    QueryError_ReplyAndClear(ctx, &req->base.reply.err);
    return REDISMODULE_OK;
  }

  // Publication recorded PAUSE on every sub before the BG cycle unblocked;
  // its absence means the cycle failed without storing an error.
  if (req->nrequests == 0 ||
      req->requests[0]->base.cursorInfo.disposition != CURSOR_DISPOSITION_PAUSE) {
    RedisModule_ReplyWithError(ctx, "ERR Internal error: no cursors stored");
    return REDISMODULE_OK;
  }

  // Reply only; the container parks the cursors at its teardown.
  replyWithCursors(ctx, req, false);
  return REDISMODULE_OK;
}

// Reply callback for HybridRequest execution in Run in Threads mode (FAIL policy).
// Called on the main thread when the background thread calls UnblockClient.
// For non-internal hybrid requests (STANDALONE)
static int HybridQueryReplyCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  HybridRequest *req = QueryRequest_GetHybrid(request);

  // Check if results were stored (background thread completed successfully)
  if (!req->base.reply.hasStoredResults) {
    // Background thread didn't store results - some early error occurred.
    if (QueryError_HasError(&req->base.reply.err)) {
      QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&req->base.reply.err), 1, COORD_ERR_WARN);
      QueryError_ReplyAndClear(ctx, &req->base.reply.err);
    } else {
      RedisModule_ReplyWithError(ctx, "Internal error: no results stored");
    }
    return REDISMODULE_OK;
  }

  // Call serializeStoredResults_hybrid to build reply from stored results
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  serializeStoredResults_hybrid(req, reply);
  RedisModule_EndReply(reply);

  return REDISMODULE_OK;

}

// Background execution functions implementation
static blockedClientHybridCtx *blockedClientHybridCtx_New(HybridRequest *hreq,
                                                   HybridPipelineParams *hybridParams,
                                                   RedisModuleBlockedClient *blockedClient,
                                                   StrongRef spec, bool internal) {
  blockedClientHybridCtx *ret = rm_new(blockedClientHybridCtx);
  ret->hreq = hreq;
  ret->blockedClient = blockedClient;
  ret->spec_ref = StrongRef_Demote(spec);
  ret->hybridParams = hybridParams;
  ret->internal = internal;
  ret->runners = RSGlobalConfig.numWorkerThreads;
  ret->depleters = NULL;
  return ret;
}

// Build the pipeline and execute.
// On REDISMODULE_OK the request and hybridParams are consumed; on error the
// caller still owns both.
static int HybridRequest_BuildPipelineAndExecute(HybridRequest *hreq, HybridPipelineParams *hybridParams, RedisModuleCtx *ctx,
                    RedisSearchCtx *sctx, QueryError* status, bool internal) {
  if (RunInThread(ctx)) {
    // Multi-threaded execution path
    StrongRef spec_ref = IndexSpec_GetStrongRefUnsafe(sctx->spec);

    RSTimeoutPolicy timeoutPolicy = hreq->base.limits.timeout.config.timeoutPolicy;
    RedisModuleCmdFunc replyCallback = NULL;
    RedisModuleCmdFunc timeoutCallback = NULL;
    rs_wall_clock_ms_t timeoutMS = 0;

    if (timeoutPolicy != TimeoutPolicy_Return) {
      // Standalone FAIL serializes on the worker while the deadline remains active.
      if (internal || timeoutPolicy == TimeoutPolicy_ReturnStrict) {
        replyCallback = internal ? HybridQueryCursorReplyCallback : HybridQueryReplyCallback;
      }

      timeoutMS = hreq->base.limits.timeout.config.queryTimeoutMS;

      if (timeoutPolicy == TimeoutPolicy_Fail) {
        timeoutCallback = HybridQueryTimeoutFailCallback;
      } else {
        RS_ASSERT(timeoutPolicy == TimeoutPolicy_ReturnStrict);
        timeoutCallback = internal
            ? HybridQueryCursorTimeoutReturnStrictCallback
            : HybridQueryTimeoutReturnStrictCallback;
        hreq->base.async.requiresAggregateResultsSync = true;
      }
    }

    RedisModuleBlockedClient* blockedClient = BlockQueryClientWithTimeout(
        ctx, &hreq->base, replyCallback, timeoutCallback, timeoutMS);

    blockedClientHybridCtx *BCHCtx = blockedClientHybridCtx_New(hreq, hybridParams, blockedClient, spec_ref, internal);

    // Mark the hreq as running in the background
    hreq->reqflags |= QEXEC_F_RUN_IN_BACKGROUND;
    if (hreq->tailPipeline->qctx.isProfile){
      hreq->tailPipeline->qctx.queryGILTime += rs_wall_clock_elapsed_ns(&hreq->profileClocks.initClock);
    }
    // Mark the requests as thread safe, so that the pipeline will be built in a thread safe manner
    for (size_t i = 0; i < hreq->nrequests; i++) {
      AREQ_AddRequestFlags(hreq->requests[i], QEXEC_F_RUN_IN_BACKGROUND);
      AREQ_QueryProcessingCtx(hreq->requests[i])->queryGILTime = hreq->tailPipeline->qctx.queryGILTime;
      // The construction borrow dies with this handler; the BG cycle lends its own.
      AREQ_SearchCtx(hreq->requests[i])->redisCtx = NULL;
    }

    if (Debug_ShouldRejectHybridDispatch() ||
        workersThreadPool_AddWork((redisearch_thpool_proc)HREQ_Execute_Callback, BCHCtx) != 0) {
      RedisModuleCtx *replyCtx = RedisModule_GetThreadSafeContext(blockedClient);
      QueryError_SetError(status, QUERY_ERROR_CODE_GENERIC, "Unable to schedule hybrid query");
      HREQ_ReplyOrStoreError(hreq, replyCtx, status);
      RedisModule_FreeThreadSafeContext(replyCtx);
      blockedClientHybridCtx_destroy(BCHCtx);
    }

    return REDISMODULE_OK;
  } else {
    // Single-threaded execution path
    if (!SearchDisk_MarkUnsupportedArgumentIfDiskEnabled(
            "FT.HYBRID in a context that cannot block (MULTI/EXEC or Lua scripts)", status)) {
      return REDISMODULE_ERR;
    }
    int rc = buildPipelineAndExecute(hreq, hybridParams, ctx, sctx, status, internal, NULL);
    if (rc == REDISMODULE_OK) {
      HybridRequest_Free(hreq);
    }
    return rc;
  }
}

static inline void DefaultCleanup(HybridRequest *hreq) {
  HybridRequest_Free(hreq);
  CurrentThread_ClearIndexSpec();
}

// We only want to free the hybrid params in case an error happened
static inline int CleanupAndReplyStatus(RedisModuleCtx *ctx, HybridRequest *hreq, HybridPipelineParams *hybridParams, QueryError *status, bool internal) {
    freeHybridParams(hybridParams);
    DefaultCleanup(hreq);
    // Update global query errors, this path is only used for SA and internal
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(status), 1, !internal);
    return QueryError_ReplyAndClear(ctx, status);
}

void printHybridProfileCoordinator(RedisModule_Reply *reply, void *ctx) {
  // only print the coordinator if we are not internal
  HybridRequest *hreq = ctx;
  if ((hreq->reqflags & QEXEC_F_INTERNAL) != QEXEC_F_INTERNAL) {
    Profile_PrintHybrid(reply, ctx);
  } else {
    RedisModule_Reply_EmptyMap(reply);
  }
}

// output "SEARCH" and "VSIM" profiles grouped together for standalone mode
// Format: {SEARCH: profile, VSIM: profile} - single shard with both profiles
void printHybridProfileShards(RedisModule_Reply *reply, void *ctx) {
  HybridRequest *hreq = ctx;
  // For standalone mode, output as a single shard map containing both SEARCH
  // and VSIM
  RedisModule_Reply_Map(reply);  // Start shard map
  for (size_t i = 0; i < hreq->nrequests; i++) {
    AREQ *areq = hreq->requests[i];
    const char *subqueryType = "N/A";
    if (AREQ_RequestFlags(areq) & QEXEC_F_IS_HYBRID_SEARCH_SUBQUERY) {
      subqueryType = "SEARCH";
    } else if (AREQ_RequestFlags(areq) & QEXEC_F_IS_HYBRID_VECTOR_AGGREGATE_SUBQUERY) {
      subqueryType = "VSIM";
    }
    RedisModule_Reply_SimpleString(reply, subqueryType);
    Profile_Print(reply, areq);
  }
  RedisModule_Reply_MapEnd(reply);  // End shard map
}

void printHybridProfile(RedisModule_Reply *reply, void *ctx) {
  Profile_PrintInFormat(reply, printHybridProfileShards, ctx, printHybridProfileCoordinator, ctx);
}

static void fallbackToReturnForInlineExecution(HybridRequest *hreq) {
  RS_ASSERT(hreq->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_ReturnStrict);
  hreq->base.limits.timeout.config.timeoutPolicy = TimeoutPolicy_Return;
  hreq->tailPipeline->qctx.timeoutPolicy = TimeoutPolicy_Return;
  for (size_t i = 0; i < hreq->nrequests; i++) {
    AREQ *subquery = hreq->requests[i];
    subquery->base.limits.timeout.config.timeoutPolicy = TimeoutPolicy_Return;
    subquery->pipeline.qctx.timeoutPolicy = TimeoutPolicy_Return;
  }
}

// This function should only be called from the main thread (calling RunInThread() is not thread safe)
// HybridRequest execution flags are not set when this function is called currently
static bool shouldCheckInPipelineTimeoutHybrid(RedisModuleCtx* ctx, HybridRequest *hreq) {
  // We should check for timeout in pipeline only if timeout is > 0
  // and when the policy is RETURN or the policy is FAIL, without workers.
  return hreq->base.limits.timeout.config.queryTimeoutMS > 0 &&
         (hreq->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_Return || !RunInThread(ctx));

}

/**
 * Main command handler for FT.HYBRID command.
 *
 * Parses command arguments, builds hybrid request structure, constructs execution pipeline,
 * and prepares for hybrid search execution.
 *
 * This method does not take ownership of `debugParams`.
 */
int hybridCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool internal,
                         ProfileOptions profileOptions, const HybridDebugParams *debugParams) {
  // Index name is argv[1]
  if (argc < 2) {
    return RedisModule_WrongArity(ctx);
  }

  QueryError status = QueryError_Default();

  // Memory guardrail
  if (QueryMemoryGuard(ctx)) {
    if (RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Fail) {
      QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_OUT_OF_MEMORY, 1, !internal);
      return QueryMemoryGuardFailure_WithReply(ctx);
    }
    // Assuming OOM policy is return since we didn't ignore the memory guardrail
    RS_ASSERT(RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Return);
    return common_hybrid_query_reply_empty(ctx, QUERY_ERROR_CODE_OUT_OF_MEMORY, internal,
                                           profileOptions & EXEC_WITH_PROFILE);
  }

  const char *indexname = RedisModule_StringPtrLen(argv[1], NULL);
  RedisSearchCtx *sctx = NewSearchCtxCEx(ctx, indexname, true, INDEXSPEC_LOAD_QUERY);
  if (!sctx) {
    QueryError_SetWithUserDataFmt(&status, QUERY_ERROR_CODE_NO_INDEX, "Index not found", ": %s", indexname);
    return QueryError_ReplyAndClear(ctx, &status);
  }

  StrongRef spec_ref = IndexSpec_GetStrongRefUnsafe(sctx->spec);
  CurrentThread_SetIndexSpec(spec_ref);

  HybridRequest *hybridRequest = MakeDefaultHybridRequest(sctx, argv, argc);
  hybridRequest->profile = printHybridProfile;
  hybridRequest->tailPipeline->qctx.isProfile = profileOptions & EXEC_WITH_PROFILE;
  if (debugParams) {
    hybridRequest->debugParams = rm_malloc(sizeof(*debugParams));
    *hybridRequest->debugParams = *debugParams;
  }
  ParseHybridCommandCtx cmd = {0};
  cmd.search = hybridRequest->requests[SEARCH_INDEX];
  cmd.vector = hybridRequest->requests[VECTOR_INDEX];
  cmd.reqConfig = &hybridRequest->base.reqConfig;
  cmd.timeoutConfig = &hybridRequest->base.limits.timeout.config;
  cmd.cursorConfig = &hybridRequest->base.cursorConfig;
  cmd.hybridParams = rm_calloc(1, sizeof(HybridPipelineParams));
  cmd.tailPlan = &hybridRequest->tailPipeline->ap;
  cmd.coordDispatchTime = &hybridRequest->profileClocks.coordDispatchTime;

  ArgsCursor ac = {0};
  HybridRequest_InitArgsCursor(hybridRequest, &ac, argc);

  if (parseHybridCommand(ctx, &ac, sctx, &cmd, &status, internal, profileOptions) != REDISMODULE_OK) {
    return CleanupAndReplyStatus(ctx, hybridRequest, cmd.hybridParams, &status, internal);
  }
  hybridRequest->reqflags = cmd.hybridParams->aggregationParams.common.reqflags;

  if (internal) {
    if (TimeoutConfig_ApplyCoordinatorElapsedTime(
            &hybridRequest->base.limits.timeout.config, hybridRequest->profileClocks.coordDispatchTime)) {
      freeHybridParams(cmd.hybridParams);
      DefaultCleanup(hybridRequest);
      return replyForHybridPreExecutionTimeout(ctx, internal, profileOptions);
    }
    // Subqueries must use the container budget after coordinator elapsed time is deducted.
    for (size_t i = 0; i < hybridRequest->nrequests; i++) {
      AREQ *subquery = hybridRequest->requests[i];
      subquery->base.limits.timeout.config.queryTimeoutMS = hybridRequest->base.limits.timeout.config.queryTimeoutMS;
    }
  }

  // Inline shard/standalone execution cannot provide RETURN_STRICT's blocked-client callback.
  // Keep every policy snapshot owned by the hybrid request on this request-local RETURN fallback.
  if (!RunInThread(ctx) && hybridRequest->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_ReturnStrict) {
    fallbackToReturnForInlineExecution(hybridRequest);
  }

  // Check if we should check for timeout in pipeline
  bool checkInPipelineTimeout = shouldCheckInPipelineTimeoutHybrid(ctx, hybridRequest);
  // Select clock deadlines or blocked-client behavior before refreshing the expiration-time
  // snapshots below.
  HybridRequest_BeginTimeoutCycle(
      hybridRequest, checkInPipelineTimeout ? QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE
                                            : QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT);

  // Copy dispatch time to each subquery AREQ for profile printing
  for (size_t i = 0; i < hybridRequest->nrequests; i++) {
    hybridRequest->requests[i]->profileClocks.coordDispatchTime = hybridRequest->profileClocks.coordDispatchTime;
  }

  if (profileOptions != EXEC_NO_FLAGS) {
    hybridRequest->profileClocks.profileParseTime = rs_wall_clock_elapsed_ns(&hybridRequest->profileClocks.initClock);
  }

  // Each subquery has its own search context, whose iterators use this snapshot for TTL checks.
  for (int i = 0; i < hybridRequest->nrequests; i++) {
    AREQ *subquery = hybridRequest->requests[i];
    SearchCtx_UpdateCurrentTime(AREQ_SearchCtx(subquery));
  }

  // WITHCURSOR: reserve each sub's cursor up front, on the main thread —
  // limit failures surface before any background work is dispatched.
  if ((hybridRequest->reqflags & QEXEC_F_IS_CURSOR) &&
      HybridRequest_ReserveSubCursors(hybridRequest, &status) != REDISMODULE_OK) {
    return CleanupAndReplyStatus(ctx, hybridRequest, cmd.hybridParams, &status, internal);
  }

  // Capture before dispatch: on success the request is consumed and must not
  // be read afterwards.
  const unsigned int dialectVersion = hybridRequest->base.reqConfig.dialectVersion;
  IndexSpec *spec = sctx->spec;

  if (HybridRequest_BuildPipelineAndExecute(hybridRequest, cmd.hybridParams, ctx, hybridRequest->sctx, &status, internal) != REDISMODULE_OK) {
    HybridRequest_GetError(hybridRequest, &status);
    HybridRequest_ClearErrors(hybridRequest);
    return CleanupAndReplyStatus(ctx, hybridRequest, cmd.hybridParams, &status, internal);
  }

  // Update dialect statistics only after successful execution
  SET_DIALECT(spec->used_dialects, dialectVersion);
  SET_DIALECT(RSGlobalStats.totalStats.used_dialects, dialectVersion);

  CurrentThread_ClearIndexSpec();
  return REDISMODULE_OK;
}

/**
 * Destroy a blocked client hybrid context and clean up resources.
 *
 * @param BCHCtx The blocked client context to destroy
 */
static void blockedClientHybridCtx_destroy(blockedClientHybridCtx *BCHCtx) {
  freeHybridParams(BCHCtx->hybridParams);
  RedisModule_BlockedClientMeasureTimeEnd(BCHCtx->blockedClient);
  void *privdata = RedisModule_BlockClientGetPrivateData(BCHCtx->blockedClient);
  RedisModule_UnblockClient(BCHCtx->blockedClient, privdata);
  WeakRef_Release(BCHCtx->spec_ref);
  rm_free(BCHCtx);
}

static void finishWorkerCycle(blockedClientHybridCtx *BCHCtx) {
  HybridRequest *hreq = BCHCtx->hreq;
  // Reclaim the cycle's loans on every path — depletion has finished (or never
  // started), and parked subs must not carry a dead ctx into their cursors.
  for (size_t i = 0; i < hreq->nrequests; i++) {
    RedisSearchCtx *subSctx = AREQ_SearchCtx(hreq->requests[i]);
    RedisModule_FreeThreadSafeContext(subSctx->redisCtx);
    subSctx->redisCtx = NULL;
  }

  if (!(hreq->reqflags & QEXEC_F_IS_CURSOR)) HREQ_SearchCtx(hreq)->redisCtx = NULL;
  RedisModule_FreeThreadSafeContext(BCHCtx->replyCtx);
  array_free(BCHCtx->depleters);
  IndexSpecRef_Release(BCHCtx->executionRef);
  // Unblocking the client below may free the request; last touch before destroy.
  IndexSpec_AssertLockNotHeld();
  blockedClientHybridCtx_destroy(BCHCtx);
}

static int submitSearchTicket(void *pool, HybridTicket run, void *ticket) {
  UNUSED(pool);
  return workersThreadPool_AddWork(run, ticket);
}

static void runSearchChild(void *arg, size_t ordinal) {
  blockedClientHybridCtx *job = arg;
  CurrentThread_SetIndexSpec(job->executionRef);
  RPSafeDepleter_RunPreparedJob(job->depleters[ordinal]);
  CurrentThread_ClearIndexSpec();
}

static void finishSearchChildren(void *arg) {
  blockedClientHybridCtx *job = arg;
  HybridRequest *hreq = job->hreq;
  CurrentThread_SetIndexSpec(job->executionRef);
  if (hreq->reqflags & QEXEC_F_IS_CURSOR) {
    QueryError status = QueryError_Default();
    for (size_t i = 0; i < hreq->nrequests; i++) {
      hreq->subqueriesReturnCodes[i] = RPDepleter_GetReturnCode(job->depleters[i]);
    }
    if (finishCursors(hreq, job->replyCtx, &status,
                      RPSafeDepleter_CompletedStatus(job->depleters)) != REDISMODULE_OK) {
      HREQ_ReplyOrStoreError(hreq, job->replyCtx, &status);
    }
  } else {
    HybridRequest_Execute(hreq, job->replyCtx, HREQ_SearchCtx(hreq));
  }
  finishWorkerCycle(job);
}

/**
 * Background execution callback for hybrid requests.
 * This function is called by the worker thread to execute hybrid requests.
 *
 * @param BCHCtx The blocked client context containing the request
 */
static void HREQ_Execute_Callback(blockedClientHybridCtx *BCHCtx) {
  HybridRequest *hreq = BCHCtx->hreq;
  // Picked up from the job queue: a timeout from here on is attributed to PIPELINE
  // (no-op if already timed out while queued, via the SetExecutionStage freeze).
  HybridRequest_SetExecutionStage(hreq, QUERY_TIMEOUT_STAGE_PIPELINE);
  HybridPipelineParams *hybridParams = BCHCtx->hybridParams;
  // The lock state must be clean before the pipeline may take the spec lock.
  IndexSpec_AssertLockNotHeld();
  RedisModuleCtx *outctx = RedisModule_GetThreadSafeContext(BCHCtx->blockedClient);
  QueryError status = QueryError_Default();

  StrongRef execution_ref = IndexSpecRef_Promote(BCHCtx->spec_ref);
  if (!StrongRef_Get(execution_ref)) {
    // The index was dropped while the query was in the job queue.
    // Notify the client that the query was aborted
    QueryError_SetCode(&status, QUERY_ERROR_CODE_DROPPED_BACKGROUND);
    HREQ_ReplyOrStoreError(hreq, outctx, &status);
    RedisModule_FreeThreadSafeContext(outctx);
    blockedClientHybridCtx_destroy(BCHCtx);
    return;
  }

  RedisSearchCtx *sctx = HREQ_SearchCtx(hreq);
  if (!(hreq->reqflags & QEXEC_F_IS_CURSOR)) {
    // Update the main search context with the thread-safe context
    sctx->redisCtx = outctx;
  }

  // Refresh the background-scan-OOM capture under the held execution
  // reference; the reply path reads only the capture.
  hreq->tailPipeline->qctx.bgScanOOM |=
      RS_AtomicBoolLoadRelaxed(&sctx->spec->scan_failed_OOM);

  // Lend each sub a private thread-safe ctx for this cycle: the depleting
  // threads run concurrently, and a loader's GIL lock and key opens go through
  // the sub's own ctx. Reclaimed below once the cycle's pipeline work is done.
  for (size_t i = 0; i < hreq->nrequests; i++) {
    RedisModuleCtx *subctx = RedisModule_GetDetachedThreadSafeContext(outctx);
    RedisModule_SelectDb(subctx, RedisModule_GetSelectedDb(outctx));
    AREQ_SearchCtx(hreq->requests[i])->redisCtx = subctx;
  }

  BCHCtx->executionRef = execution_ref;
  BCHCtx->replyCtx = outctx;
  if (buildPipelineAndExecute(hreq, hybridParams, outctx, sctx, &status, BCHCtx->internal, BCHCtx) == REDISMODULE_OK) {
    // Set hybridParams to NULL so they won't be freed in destroy
    BCHCtx->hybridParams = NULL;
    CurrentThread_ClearIndexSpec();
    HybridExecutor_Run(hreq->nrequests, BCHCtx->runners, submitSearchTicket, NULL, runSearchChild,
                       finishSearchChildren, BCHCtx);
    return;
  } else {
    if (!QueryError_HasError(&status)) {
      // There was an error but it was not set in status, get it from hreq
      HybridRequest_GetError(hreq, &status);
      HybridRequest_ClearErrors(hreq);
    }
    HREQ_ReplyOrStoreError(hreq, outctx, &status);
  }

  finishWorkerCycle(BCHCtx);
}
