/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
 #include "aggregate_exec_common.h"

#ifdef ENABLE_ASSERT
#include "debug_commands.h" // IWYU pragma: keep
#endif

 #include "search_result_ffi.h"
 #include "aggregate.h"
 #include "util/timeout.h"
 #include "rmalloc.h"
#include "query_error_ffi.h"
#include "query_memory.h"
#include "reply.h"
#include "rmutil/rm_assert.h"
#include "util/arr/arr.h"

#ifdef ENABLE_ASSERT
#include <unistd.h>  // usleep, used by debugCheckAndPauseAfterAggregateResult
#endif

 bool hasTimeoutError(QueryError *err) {
   return QueryError_GetCode(err) == QUERY_ERROR_CODE_TIMED_OUT;
 }

 bool ShouldReplyWithError(QueryErrorCode code, RSTimeoutPolicy timeoutPolicy, bool isProfile) {
   return code != QUERY_ERROR_CODE_OK
       && (code != QUERY_ERROR_CODE_TIMED_OUT
           || (code == QUERY_ERROR_CODE_TIMED_OUT
               && timeoutPolicy == TimeoutPolicy_Fail
               && !isProfile));
 }

 bool ShouldReplyWithTimeoutError(int rc, RSTimeoutPolicy timeoutPolicy, bool isProfile) {
   return rc == RS_RESULT_STOPPED
          && timeoutPolicy == TimeoutPolicy_Fail
          && !isProfile;
 }

 void ReplyWithTimeoutError(RedisModule_Reply *reply) {
   RedisModule_Reply_Error(reply, QueryError_Strerror(QUERY_ERROR_CODE_TIMED_OUT));
 }

int ApplyOomStop(const QueryRequestLimits *limits, RSOomPolicy oomPolicy, QueryError *err,
                 int rc) {
  // A blocked-client timeout's callback owns the reply, so it wins over an earlier OOM stop.
  if (rc != RS_RESULT_STOPPED || !QueryRequestLimits_IsMemoryStopped(limits) ||
      QueryRequestLimits_IsBlockedClientTimedOut(limits)) {
    return rc;
  }
  if (oomPolicy == OomPolicy_Fail) {
    QueryError_SetCode(err, QUERY_ERROR_CODE_OUT_OF_MEMORY);
    return RS_RESULT_ERROR;
  }
  QueryError_SetQueryOOMWarning(err);
  // A timeout that also fired outranks the stop: ON_TIMEOUT FAIL replies its error (the OOM
  // warning is then unused) and RETURN replies both warnings, the timeout one derived from rc.
  if (QueryRequestLimits_IsTimedOutExact(limits)) {
    return RS_RESULT_STOPPED;
  }
  // Without a timeout, EOF rather than STOPPED: STOPPED replies as a timeout, and a cursor would
  // read again into the same stop.
  return RS_RESULT_EOF;
}

bool StoredResults_ShouldStop(QueryRequestLimits *limits, RSOomPolicy oomPolicy, QueryError *err) {
  // Under FAIL StoredResults_StopBeforeReply decided and the replay completes. A stop already
  // applied while buffering made the held rows the reply, so only a new one cuts.
  if (oomPolicy == OomPolicy_Fail || QueryRequestLimits_IsBlockedClientTimedOut(limits) ||
      QueryRequestLimits_IsMemoryStopped(limits) || !QueryMemory_Checkpoint(limits)) {
    return false;
  }
  QueryError_SetQueryOOMWarning(err);
  return true;
}

bool StoredResults_StopBeforeReply(QueryRequestLimits *limits, RSOomPolicy oomPolicy,
                                   QueryError *err) {
  // A blocked-client timeout's callback owns the reply, as in ApplyOomStop. A stop requested
  // while buffering was already applied, so only a new one counts here.
  if (oomPolicy != OomPolicy_Fail || QueryRequestLimits_IsBlockedClientTimedOut(limits) ||
      QueryRequestLimits_IsMemoryStopped(limits) || !QueryMemory_CheckpointExact(limits)) {
    return false;
  }
  QueryError_SetCode(err, QUERY_ERROR_CODE_OUT_OF_MEMORY);
  return true;
}

static bool oomStopKeepsBufferedRows(const QueryRequestLimits *limits, RSOomPolicy oomPolicy) {
  return QueryRequestLimits_IsMemoryStopped(limits) && oomPolicy != OomPolicy_Fail &&
         !QueryRequestLimits_IsBlockedClientTimedOut(limits);
}

// Whether an OOM stop taken earlier ends the rows that stages still hold: only while memory is
// over the limit, read afresh since the stop flag stays set.
static bool heldRowsOverLimit(const QueryRequestLimits *limits, RSOomPolicy oomPolicy) {
  return oomStopKeepsBufferedRows(limits, oomPolicy) && QueryMemory_IsOverLimit();
}

bool PipelineRead_ShouldStop(QueryProcessingCtx *qctx, int *rc) {
  QueryRequestLimits *limits = qctx->limits;
  // Read apart from the checkpoint's own load: nothing else sets the request's stop while the
  // reply loop runs.
  const bool stoppedBefore = QueryRequestLimits_IsMemoryStopped(limits);
  if (!QueryMemory_Checkpoint(limits)) {
    return false;
  }
  // Held rows read nothing upstream, so no per-row check there sees a clock deadline: this one
  // ends the drain on it.
  if (stoppedBefore && oomStopKeepsBufferedRows(limits, qctx->oomPolicy) &&
      !QueryRequestLimits_IsTimedOut(limits) && !QueryMemory_IsOverLimit()) {
    RP_EndRowSourceOnStop(qctx);
    return false;
  }
  *rc = RS_RESULT_STOPPED;
  return true;
}

 void destroyResults(SearchResult **results) {
   if (results) {
     for (size_t i = 0; i < array_len(results); i++) {
       SearchResult_Destroy(results[i]);
       rm_free(results[i]);
     }
     array_free(results);
   }
 }

#ifdef ENABLE_ASSERT
// Helper function to check and pause after extracting a result from the
// AggregateResults loop (for testing pipeline state mid-aggregation).
// Self-releases the pause when the request has been marked as timed out by
// the main-thread timeout callback (RETURN-STRICT path): the callback waits
// synchronously for BG to signal completion, so the test cannot send a
// resume command while it is in flight.
static inline void debugCheckAndPauseAfterAggregateResult(AREQ *areq) {
  int pauseAfterN = AggregateResultsDebugCtx_GetPauseAfterN();
  if (pauseAfterN <= AGGREGATE_RESULTS_NO_PAUSE) {
    return;
  }
  AggregateResultsDebugCtx_IncrementResultsCount();
  if (AggregateResultsDebugCtx_GetResultsCount() != pauseAfterN) {
    return;
  }
  // Pause after the Nth result has been extracted (1-based)
  AggregateResultsDebugCtx_SetPause(true);
  while (AggregateResultsDebugCtx_IsPaused()) {
    if (areq && QueryRequestLimits_IsBlockedClientTimedOut(&areq->base.limits)) {
      AggregateResultsDebugCtx_SetPause(false);
      break;
    }
    usleep(1000);  // Spin-wait with 1ms sleep
  }
}
#else
// Compiler eliminates the function completely in release builds - zero overhead
static inline void debugCheckAndPauseAfterAggregateResult(AREQ *areq) {}
#endif

 SearchResult **AggregateResults(ResultProcessor *rp, struct AREQ *areq, int *rc) {
   SearchResult **results = array_new(SearchResult *, 8);
   SearchResult r = SearchResult_New();
   while (rp->parent->resultLimit && (*rc = rp->Next(rp, &r)) == RS_RESULT_OK) {
     // Decrement the result limit, now that we got a valid result.
     rp->parent->resultLimit--;

     // The collected rows outlive the spec lock, so they own their metadata.
     SearchResult_AdmitDocumentMetadata(&r, rp->parent);
     array_append(results, SearchResult_AllocateMove(&r));

     debugCheckAndPauseAfterAggregateResult(areq);

     // clean the search result
     r = SearchResult_New();

     // Honour a main-thread timeout flag at the row boundary: buffering
     // stages (safe loader, sorter yield) can keep emitting from internal
     // buffers without re-touching upstream's per-row timeout check.
     if (QueryRequestLimits_IsBlockedClientTimedOut(rp->parent->limits)) {
       *rc = RS_RESULT_STOPPED;
       break;
     }
     // These rows are what fills memory. Not on the row that fills the limit, which would end a
     // full cursor chunk: startPipelineCommon checks the stop after.
     if (rp->parent->resultLimit && PipelineRead_ShouldStop(rp->parent, rc)) {
       break;
     }
   }

   if (*rc != RS_RESULT_OK) {
     SearchResult_Destroy(&r);
   }

   return results;
 }

 void startPipelineCommon(CommonPipelineCtx *ctx, ResultProcessor *rp, SearchResult ***results, SearchResult *r, int *rc) {
   // The loops check memory only from the second row of a read on, so a read that starts under a
   // standing stop is cut here (a cursor read of one row would otherwise never be).
   const bool cutBeforeFirstRow = heldRowsOverLimit(ctx->limits, ctx->oomPolicy);
   if (ctx->limits->timeout.config.timeoutPolicy != TimeoutPolicy_Return || ctx->oomPolicy == OomPolicy_Fail) {
     // Aggregate all results before populating the response
     if (cutBeforeFirstRow) {
       *results = array_new(SearchResult *, 0);
       *rc = RS_RESULT_STOPPED;
     } else {
       *results = AggregateResults(rp, ctx->areq, rc);
     }
     // Check timeout after aggregation; a memory stop raised while filling the limit ends it the
     // same way, except under ON_OOM RETURN, where the held rows keep coming over the next reads.
     if (QueryRequestLimits_IsTimedOutExact(ctx->limits) ||
         (QueryRequestLimits_IsMemoryStopped(ctx->limits) &&
          !oomStopKeepsBufferedRows(ctx->limits, ctx->oomPolicy))) {
       *rc = RS_RESULT_STOPPED;
     }
   } else {
     // Send the results received from the pipeline as they come (no need to aggregate)
     *rc = cutBeforeFirstRow ? RS_RESULT_STOPPED : rp->Next(rp, r);
   }
 }

 /**
  * True iff draining `endProc->Next` after a RETURN-STRICT timeout produces a
  * valid (possibly empty) partial answer for the request's pipeline.
  *
  * The set of accepted shapes is selected by inspecting the pipeline's root
  * processor type -- specifically whether the root itself buffers results
  * that can be replayed after the upstream pipeline has aborted on TIMEDOUT.
  *
  * Coordinator (root is `RP_NETWORK`): RPNet maintains an internal queue of
  * shard responses received before the timeout, so all three of the
  * following shapes can be drained (top = end of pipeline):
  *   1. RPNet                                         -- bare root.
  *   2. RPPager_Limiter -> RPNet                      -- pager directly above the root.
  *   3. [RPPager_Limiter ->] RPSorter -> ...          -- end is RPSorter (optionally
  *                                                       under a pager); anything
  *                                                       between the sorter and
  *                                                       the root is allowed.
  *
  * Shard (root is `RP_INDEX`): RPIndex pulls fresh from the query iterator
  * on every call and RPPager has no buffer of its own, so shapes (1) and
  * (2) have nothing to harvest -- draining them would re-enter the QI for
  * no useful work. Only shape (3) is accepted: rpsortNext_Yield (the state
  * RPSorter enters on TIMEDOUT) pops from the sorter's heap without
  * re-entering its upstream.
  *
  * Any other root type returns false.
  *
  * Note that even when this returns false, partial results that BG already
  * accumulated in `state.results` *before* the timeout fired (e.g. for a
  * trivial RPIndex -> RPPager pipeline) are still emitted via the buffered
  * results path in `serializeAndReplyResults_*`; that path is independent
  * of this classifier.
  *
  * Profile (`FT.PROFILE`) interleaves an RP_PROFILE wrapper around every RP,
  * so the classifier transparently skips RP_PROFILE wrappers while walking
  * from `endProc`. The root proc type is read from `qctx->rootProc`, which
  * always points at the real root (RP_INDEX / RP_NETWORK) regardless of
  * profiling, and the drain itself walks `endProc->Next` which delegates
  * through the profile wrappers.
  */
 bool pipelineCanYieldPartialResults(AREQ *r) {
   QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(r);
   ResultProcessor *end = qctx->endProc;
   ResultProcessor *root = qctx->rootProc;

   if (!end || !root) {
     return false;
   }

   ResultProcessor *rp = end;
   while (rp->type == RP_PROFILE || rp->type == RP_PAGER_LIMITER ||
          rp->type == RP_VECTOR_NORMALIZER) {
     rp = rp->upstream;
     RS_ASSERT(rp);
   }

   switch (root->type) {
     case RP_INDEX:
       // Shard: RPIndex / RPPager don't buffer; only RPSorter does. Reject
       // shapes (1) and (2) so the drain never re-enters the QI.
       return rp->type == RP_SORTER;
     case RP_NETWORK:
       return rp == root || rp->type == RP_SORTER;
     default:
       return false;
   }
 }

 /**
  * Drain results buffered post-timeout into `req->base.reply.results`.
  * Only safe for pipelines classified as yielding partial results -- caller
  * must gate on `qctx->canYieldPartialResults` and perform any root-specific
  * pre-drain setup (such as flipping RPNet's `drainOnly` mode on the
  * coordinator) before invoking this function.
  *
  * Caller must also have already flipped the request's timeout flag and
  * waited for the BG worker to exit the pipeline (e.g. via
  * AREQ_WaitForAggregateResultsComplete).
  *
  * The pager's internal `remaining` and `qctx->resultLimit` reflect the
  * post-abort budget, so this loop naturally respects the user's LIMIT and
  * terminates at EOF.
  */
 void Pipeline_DrainStoredResultsAfterTimeout(QueryProcessingCtx *qctx, ChunkReplyState *stored) {
   ResultProcessor *endProc = qctx->endProc;
   if (!stored->results) {
     stored->results = array_new(SearchResult *, 8);
   }

   SearchResult r = SearchResult_New();
   while (qctx->resultLimit && endProc->Next(endProc, &r) == RS_RESULT_OK) {
     qctx->resultLimit--;
     // The timeout callback runs without the index lock. Only rows the sorter admitted when it
     // buffered them, and network rows, can be drained here.
     SearchResult_AssertMayOutliveLock(&r);
     array_append(stored->results, SearchResult_AllocateMove(&r));
     r = SearchResult_New();
   }
   SearchResult_Destroy(&r);
 }

 void AREQ_DrainStoredResultsAfterTimeout(AREQ *req) {
   Pipeline_DrainStoredResultsAfterTimeout(AREQ_QueryProcessingCtx(req),
                                           &req->base.reply);
 }
