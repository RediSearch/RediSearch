/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#pragma once
#include "redismodule.h"
#include "result_processor.h"
#include "aggregate.h"  // ChunkReplyState (anonymous-struct typedef, not forward-declarable)

typedef struct QueryError QueryError;

struct AREQ;
struct QueryRequestLimits;

bool hasTimeoutError(QueryError *err);

bool ShouldReplyWithError(QueryErrorCode code, RSTimeoutPolicy timeoutPolicy, bool isProfile);

bool ShouldReplyWithTimeoutError(int rc, RSTimeoutPolicy timeoutPolicy, bool isProfile);

void ReplyWithTimeoutError(RedisModule_Reply *reply);

/**
 * Turns a pipeline that stopped for memory pressure, a RS_RESULT_STOPPED rc
 * with the memory stop requested, into the outcome `oomPolicy` asks
 * for, and returns any other rc unchanged:
 *
 * - OomPolicy_Fail: QUERY_ERROR_CODE_OUT_OF_MEMORY in `err` and RS_RESULT_ERROR.
 *   Only buffering stages can still reply with an error, which is why
 *   startPipelineCommon buffers under FAIL.
 * - Otherwise: the query OOM warning in `err` and RS_RESULT_EOF, so the rows
 *   produced so far are the final, partial result instead of a timeout.
 *   If the request's timeout also fired (QueryRequestLimits_IsTimedOutExact),
 *   RS_RESULT_STOPPED is returned instead, so the timeout outcome is kept: an
 *   error under ON_TIMEOUT FAIL, a warning beside the OOM one otherwise.
 */
int ApplyOomStop(const struct QueryRequestLimits *limits, RSOomPolicy oomPolicy,
                 QueryError *err, int rc);

/**
 * Per-row memory checkpoint for replaying the rows a finished pipeline buffered. On true the
 * caller stops replaying; the query OOM warning is then set in `err`. Never an error: the reply
 * has started. A no-op under ON_OOM FAIL (StoredResults_StopBeforeReply decided), after a
 * blocked-client timeout, and once the request was memory-stopped while buffering.
 */
bool StoredResults_ShouldStop(struct QueryRequestLimits *limits, RSOomPolicy oomPolicy,
                              QueryError *err);

/**
 * Exact memory check under ON_OOM FAIL right before the header of a reply that replays buffered
 * rows: a reply that has started cannot become an error. On a stop `err` gets the OOM error and the
 * replay must not start. Checks nothing under RETURN (StoredResults_ShouldStop cuts per row), nor
 * after a blocked-client timeout, whose callback owns the reply.
 */
bool StoredResults_StopBeforeReply(struct QueryRequestLimits *limits, RSOomPolicy oomPolicy,
                                   QueryError *err);

/**
 * Per-row memory stop check of the loops that read a pipeline's rows (the inline reply loops and
 * AggregateResults), on `qctx`'s limits. The reply grows the client output buffer, which only the
 * memory ratio sees, so this is a reply loop's only memory check. On true `rc` is
 * RS_RESULT_STOPPED, mapped by the caller (ApplyOomStop). An OOM stop under ON_OOM RETURN that an
 * upstream stage took before this call ends the loop only while memory is still over the limit
 * (QueryMemory_IsOverLimit, read per row): once it is back under, the rows the stages already hold
 * still come, `qctx`'s row source is ended (RP_EndRowSourceOnStop), and the clock deadline is read
 * here since those rows read nothing upstream. A stop first found by this call ends the loop.
 */
bool PipelineRead_ShouldStop(struct QueryProcessingCtx *qctx, int *rc);

void destroyResults(SearchResult **results);

/**
 * Buffers the pipeline's rows until EOF, an error, the result limit or a stop. A stop returns the
 * rows buffered so far with RS_RESULT_STOPPED in `rc`. `areq` is only for the debug pause.
 */
SearchResult **AggregateResults(ResultProcessor *rp, struct AREQ *areq, int *rc);

typedef struct CommonPipelineCtx {
  const struct QueryRequestLimits *limits;
  RSOomPolicy oomPolicy;

  // AREQ for the request being executed; its debug pause loop releases itself
  // on the request timeout. A subquery AREQ on hybrid.
  struct AREQ *areq;
} CommonPipelineCtx;

// A deferred key error can still fail the request only while the reply is buffered.
static inline bool Pipeline_BuffersReply(RSTimeoutPolicy timeout, RSOomPolicy oom) {
  return timeout != TimeoutPolicy_Return || oom == OomPolicy_Fail;
}

void startPipelineCommon(CommonPipelineCtx *ctx, ResultProcessor *rp, SearchResult ***results, SearchResult *r, int *rc);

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
 * Profile is excluded: it wraps every RP and is not yet supported under
 * RETURN-STRICT drain.
 */
bool pipelineCanYieldPartialResults(struct AREQ *r);

/**
 * Drain results buffered post-timeout into `stored->results`. Generic
 * primitive shared by AREQ and HybridRequest paths -- callers gate on the
 * appropriate `qctx->canYieldPartialResults` flag and perform any
 * root-specific pre-drain setup (such as flipping RPNet's `drainOnly` mode
 * on the coordinator) before invoking this function.
 *
 * `qctx->resultLimit` (and any RPPager_Limiter's internal `remaining`)
 * reflect the post-abort budget, so this loop naturally respects the
 * user's LIMIT and terminates at EOF.
 */
void Pipeline_DrainStoredResultsAfterTimeout(QueryProcessingCtx *qctx, ChunkReplyState *stored);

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
void AREQ_DrainStoredResultsAfterTimeout(struct AREQ *req);
