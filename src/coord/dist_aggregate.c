/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include <stdbool.h>
#include <stdint.h>
#include <string.h>

#ifdef ENABLE_ASSERT
#include "debug_commands.h" // IWYU pragma: keep
#endif

#include "result_processor.h"
#include "rmr/rmr.h"
#include "rmutil/util.h"
#include "commands.h"
#include "aggregate/aggregate.h"
#include "dist_plan.h"
#include "module.h"
#include "profile/profile.h"
#include "resp3.h"
#include "config.h"
#include "dist_profile.h"
#include "shard_window_ratio.h"
#include "aggregate/aggregate_debug.h"
#include "info/info_redis/threads/current_thread.h"
#include "rpnet.h"
#include "coord/dist_utils.h"
#include "info/global_stats.h"
#include "info/info_redis/block_client.h"
#include "index_acl.h"
#include "indexes.h"
#include "query_memory.h"
#include "search_disk.h"
#include "search_disk_utils.h"
#include "debug_commands.h"
#include "aggregate/reply_empty.h"
#include "aggregate/aggregate_exec_common.h"
#include "cursor.h"
#include "vecsim/vec_sim_common.h"
#include "aggregate/aggregate_plan.h"
#include "concurrent_ctx.h"
#include "obfuscation/hidden_unicode.h"
#include "pipeline/pipeline.h"
#include "profile/options.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "query_flags.h"
#include "query_node.h"
#include "redismodule.h"
#include "reply.h"
#include "result_processor_ffi.h"
#include "rlookup.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "rmr/command.h"
#include "rmr/reply.h"
#include "rmutil/args.h"
#include "rmutil/rm_assert.h"
#include "rs_wall_clock.h"
#include "rules.h"
#include "search_ctx.h"
#include "spec.h"
#include "special_case_ctx.h"
#include "util/arr/arr.h"
#include "util/references.h"
#include "vector_index.h"

#include "coord/query_dispatch.h"

static const RLookupKey *keyForField(RPNet *nc, const char *s) {
  RLOOKUP_FOREACH(kk, nc->lookup, {
    if (!strcmp(RLookupKey_GetName(kk), s)) {
      return kk;
    }
  });

  return NULL;
}

// Context for SHARD_K_RATIO optimization in FT.AGGREGATE.
// Stores information needed to modify the KNN K value in the command
typedef struct {
  size_t queryArgIndex;    // Index of the query argument in the MRCommand
  size_t originalK;        // K value from the parsed query
  double shardWindowRatio; // SHARD_K_RATIO
  size_t kTokenPos;        // Byte offset of K within the query string
  size_t kTokenLen;        // Length of K token in bytes
} AggregateKnnContext;

// Per-iterator context for FT.AGGREGATE, handed to MR_CreateIterator as
// privateData. Holds the running WITHCOUNT total and an optional KNN snapshot
// (for SHARD_K_RATIO).
//
// Ownership: once MR_CreateIterator returns the MRIterator owns this struct and
// frees it via aggregateIteratorContext_Free. The struct in turn owns its
// `knnCtx` allocation, a self-contained scalar snapshot (no borrowed pointers).
//
// `totalResults` is the sum of each shard's reported total_results. It is written
// only on the IO thread (in withCountReplyCb) and read on the coord thread before
// executePlan runs, so no atomics are needed.
//
// `numResponded` counts how many shards have delivered their first response
// (a C_AGG reply via withCountReplyCb, or a no-reply termination via
// withCountErrorCb). Once it reaches the iterator's shard count, the
// WITHCOUNT total is fully known. Written and read only on the IO thread.
//
// `bc`, `areq`, `spec_ref`, and `knnSpecialCtx` carry the deferred-execution
// context on the async WITHCOUNT path. They are set in dispatchAggregateDeferred
// before MR_StartIterator and consumed by executeAggregateDeferred after the
// IO thread posts the handoff. The AREQ's reader ref on the iterator keeps
// iterCtx alive until the cycle's OnFree frees the AREQ (after
// executeAggregateDeferred's unblock). executeAggregateDeferred copies the
// fields to locals up front so it never reads iterCtx after that.
//
// The aggregate-specific callbacks below (withCountReplyCb / withCountErrorCb)
// stay wired for the iterator's lifetime; they branch on cmd->rootCommand to
// tell a shard's first reply (C_AGG) from subsequent cursor-read replies
// (C_READ / C_DEL / C_PROFILE, rewritten by getCursorCommand). When one of the
// dispatch triggers fires (timeout, error reply on a first reply, no-reply
// termination of a first command, or last first-reply arrives), the callback
// calls MRIterator_SwapCallbacks(it, netCursorCallback, NULL) before
// posting executeAggregateDeferred. That swap is the one-shot gate: subsequent
// IO-thread events never re-enter the aggregate callbacks, so dispatch happens
// exactly once and stragglers cannot observe a partially-freed iterCtx.
//
// `spec_ref` is a WeakRef so the IndexSpec is not pinned across the async wait.
// executeAggregateDeferred re-promotes it; if the spec was dropped meanwhile
// (FT.DROPINDEX, RDB load, server reset) it replies with DROPPED_BACKGROUND
// instead.
typedef struct {
  long long totalResults;           // Sum of each shard's WITHCOUNT total_results
  size_t numResponded;              // How many shards delivered their first response
  AggregateKnnContext *knnCtx;      // May be NULL if no KNN optimization needed
  // Deferred-execution fields (always non-NULL on the WITHCOUNT path; iterator
  // is only created via dispatchAggregateDeferred when HasWithCount(areq)):
  RedisModuleBlockedClient *bc;
  AREQ *areq;
  WeakRef spec_ref;                // weak ref; re-promoted in executeAggregateDeferred
  specialCaseCtx *knnSpecialCtx;   // freed by executeAggregateDeferred
} AggregateIteratorContext;

// Free the AggregateIteratorContext. Deferred-execution fields (bc, areq,
// spec_ref, knnSpecialCtx) are owned by executeAggregateDeferred.
static void aggregateIteratorContext_Free(void *ptr) {
  AggregateIteratorContext *ctx = (AggregateIteratorContext *)ptr;
  RS_ASSERT(ctx);
  rm_free(ctx->knnCtx);
  rm_free(ctx);
}

// Command modifier callback for SHARD_K_RATIO optimization in FT.AGGREGATE
// Called from iterStartCb on IO thread before commands are sent to shards.
static void aggregateKnnCommandModifier(MRCommand *cmd, size_t numShards, void *privateData) {
  RS_ASSERT(privateData && cmd);
  AggregateIteratorContext *ctx = (AggregateIteratorContext *)privateData;
  AggregateKnnContext *knnCtx = ctx->knnCtx;
  RS_ASSERT(knnCtx);
  // Only apply optimization for multi-shard deployments with valid ratio
  if (numShards <= 1 || knnCtx->shardWindowRatio >= MAX_SHARD_WINDOW_RATIO) {
    return;
  }
  size_t effectiveK = calculateEffectiveK(knnCtx->originalK, knnCtx->shardWindowRatio, numShards);
  if (effectiveK == knnCtx->originalK) {
    return;
  }

  // Modify the command to replace KNN k
  modifyKNNCommand(cmd, knnCtx->queryArgIndex, knnCtx->originalK, effectiveK,
                   knnCtx->kTokenPos, knnCtx->kTokenLen);
}

static void executeAggregateDeferred(void *arg);  // forward declaration

// Post executeAggregateDeferred to the coordinator pool. Callers are
// responsible for the one-shot gate: before calling this, they swap every
// shard's success callback to netCursorCallback and clear the iterator's
// errorCB (MRIterator_SwapCallbacks), so any straggler IO-thread event
// takes the steady-state path and cannot re-enter the aggregate callbacks
// after the cycle's OnFree has (possibly) freed the AREQ and, through it,
// iterCtx's deferred-execution fields. Runs only on the IO thread.
static void dispatchDeferred(AggregateIteratorContext *iterCtx) {
  RS_ASSERT(iterCtx->bc);
  ConcurrentSearch_ThreadPoolRun(executeAggregateDeferred, iterCtx);
}

// Branch on the inbound command type: initial FT.AGGREGATE commands carry
// C_AGG, subsequent FT.CURSOR READ/DEL/PROFILE commands carry C_READ / C_DEL /
// C_PROFILE (rewritten by getCursorCommand after the first reply is pushed).
// Used by the WITHCOUNT callbacks below to tell a shard's first reply from
// its subsequent cursor-read replies without per-shard state.
static inline bool isFirstShardReply(const MRCommand *cmd) {
  return cmd->rootCommand == C_AGG;
}

// WITHCOUNT success callback. Stays wired for the iterator's lifetime; branches
// on the command type to do WITHCOUNT bookkeeping for each shard's first reply
// and just propagate everything else via netCursorCallback. Dispatches the
// deferred execution when a trigger fires (timeout, error reply on a first
// reply, or last first-reply arrives). The dispatch-time
// MRIterator_SwapCallbacks is the one-shot gate: subsequent IO-thread
// events bypass this callback so dispatch happens exactly once.
static void withCountReplyCb(MRIteratorCallbackCtx *ctx, MRReply *rep) {
  MRCommand *cmd = MRIteratorCallback_GetCommand(ctx);
  if (isFirstShardReply(cmd)) {
    AggregateIteratorContext *iterCtx =
        (AggregateIteratorContext *)MRIteratorCallback_GetPrivateData(ctx);
    MRIterator *it = MRIteratorCallback_GetIterator(ctx);
    bool isError = MRReply_Type(rep) == MR_REPLY_ERROR;
    if (!isError) {
      long long shardTotal;
      if (extractTotalResults(rep, cmd, &shardTotal)) {
        iterCtx->totalResults += shardTotal;
      }
    }
    iterCtx->numResponded++;
    bool timedOut =
        QueryRequestLimits_IsBlockedClientTimedOut(&iterCtx->areq->base.limits);
    if (timedOut || isError || iterCtx->numResponded == MRIterator_GetNumShards(it)) {
      if (timedOut) {
        MRIteratorCallback_SetTimedOut(MRIterator_GetCtx(it));
      }
      MRIterator_SwapCallbacks(it, netCursorCallback, NULL);
      dispatchDeferred(iterCtx);
    }
  }
  netCursorCallback(ctx, rep);
}

// WITHCOUNT no-reply termination callback. Stays wired for the iterator's
// lifetime; branches on the command type. For a shard's first command
// (C_AGG) a no-reply termination is treated like an error reply — count the
// shard, swap CBs, dispatch immediately. For subsequent cursor-read no-reply
// terminations there is nothing aggregate-specific to do; MR's
// mrIteratorCallback_Done handles the normal cleanup.
static void withCountErrorCb(MRIteratorCallbackCtx *ctx) {
  MRCommand *cmd = MRIteratorCallback_GetCommand(ctx);
  if (!isFirstShardReply(cmd)) {
    return;
  }
  AggregateIteratorContext *iterCtx =
      (AggregateIteratorContext *)MRIteratorCallback_GetPrivateData(ctx);
  MRIterator *it = MRIteratorCallback_GetIterator(ctx);
  iterCtx->numResponded++;
  // A lost shard (connection drop / send failure) carries no error to surface and
  // is silently omitted, as in the non-WITHCOUNT path. Unlike an error reply there
  // is nothing to propagate, so do not enter Phase B early: that would swap the
  // remaining shards to netCursorCallback and stop accumulating their totals. Wait
  // for the other shards (or a timeout) so their counts are still summed. On a
  // timeout we must dispatch.
  bool timedOut = QueryRequestLimits_IsBlockedClientTimedOut(&iterCtx->areq->base.limits);
  if (timedOut || iterCtx->numResponded == MRIterator_GetNumShards(it)) {
    if (timedOut) {
      MRIteratorCallback_SetTimedOut(MRIterator_GetCtx(it));
    }
    MRIterator_SwapCallbacks(it, netCursorCallback, NULL);
    dispatchDeferred(iterCtx);
  }
}

void processResultFormat(uint32_t *flags, MRReply *map) {
  // Logic of which format to use is done by the shards
  MRReply *format = MRReply_MapElement(map, "format");
  RS_LOG_ASSERT(format, "missing format specification");
  if (MRReply_StringEquals(format, "EXPAND", false)) {
    *flags |= QEXEC_FORMAT_EXPAND;
  } else {
    *flags &= ~QEXEC_FORMAT_EXPAND;
  }
  *flags &= ~QEXEC_FORMAT_DEFAULT;
}

// Create and register the MRIterator for this RPNet without dispatching its
// fan-out (the caller dispatches via MR_StartIterator). Builds the per-iterator
// context (optional WITHCOUNT barrier and optional KNN snapshot), wires the
// abort-wake channel and FT.DEBUG handle, and points base.Next at rpnetNext.
static void rpnetCreateIterator(RPNet *nc) {
  // Per-iterator context for privateData. Holds the WITHCOUNT running total and
  // an optional KNN snapshot.
  AggregateIteratorContext *iterCtx = rm_calloc(1, sizeof(AggregateIteratorContext));

  // Mark the WITHCOUNT aggregate path so rpnetNext reports the shard-summed total
  // (accumulated on the IO thread into iterCtx->totalResults) instead of counting
  // rows locally.
  if (HasWithCount(nc->areq) && IsAggregate(nc->areq)) {
    nc->withCount = true;
  }

  // Initialize KNN context if SHARD_K_RATIO optimization is needed.
  if (nc->hasKnnContext) {
    AggregateKnnContext *knnCtx = rm_calloc(1, sizeof(AggregateKnnContext));
    knnCtx->queryArgIndex = nc->knnQueryArgIndex;
    knnCtx->originalK = nc->knnOriginalK;
    knnCtx->shardWindowRatio = nc->knnShardWindowRatio;
    knnCtx->kTokenPos = nc->knnKTokenPos;
    knnCtx->kTokenLen = nc->knnKTokenLen;
    iterCtx->knnCtx = knnCtx;
  }

  // Determine if we need the command modifier callback
  MRCommandModifier cmdModifier = iterCtx->knnCtx ? &aggregateKnnCommandModifier : NULL;

  // Use withCountReplyCb / withCountErrorCb only on the WITHCOUNT path: they
  // accumulate each shard's reported total on the first reply and, once the
  // total is known (last first-reply, error, or timeout), dispatch the deferred
  // plan execution. After dispatch they swap themselves out for netCursorCallback
  // so subsequent cursor-read replies take the steady-state path. For all other
  // paths use netCursorCallback directly; the non-WITHCOUNT path does not wait
  // on a per-shard counter and so does not need an errorCB.
  MRIteratorCallback cb = nc->withCount ? withCountReplyCb : netCursorCallback;
  MRIteratorErrorCallback errCb = nc->withCount ? withCountErrorCb : NULL;

  // The iterator takes the command's arguments; rpnet keeps reading only these reply-shape flags.
  const MRCommand replyShape = {
    .protocol = nc->cmd.protocol,
    .forCursor = nc->cmd.forCursor,
    .forProfiling = nc->cmd.forProfiling,
  };
  // The iterator takes ownership of iterCtx and frees it via aggregateIteratorContext_Free.
  MRIterator *it = MR_CreateIteratorTakingCmd(&nc->cmd, &(MRIteratorConfig){
    .successCB = cb,
    .errorCB = errCb,
    .cbPrivateData = iterCtx,
    .cbPrivateDataDestructor = aggregateIteratorContext_Free,
    .commandModifier = cmdModifier,
    .memoryCheckpoint = true,
  });
  nc->cmd = replyShape;

  nc->it = it;
  // Register the iterator's channel so the main-thread timeout callback can wake
  // this reader if it blocks in MRIterator_NextWithTimeout after AREQ timed out.
  // Paired with QueryRequestAsyncState_UnregisterAbortWakeChannel in rpnetFree.
  QueryRequestAsyncState_RegisterAbortWakeChannel(&nc->areq->base.async,
                                                  MRIterator_GetChannel(it));
#ifdef ENABLE_ASSERT
  // Expose the iterator to FT.DEBUG BG_PENDING_REPLIES; cleared in rpnetFree.
  DebugBgIterator_Set(it);
#endif
  nc->base.Next = rpnetNext;
}

static int rpnetNext_Start(ResultProcessor *rp, SearchResult *r) {
  RPNet *nc = (RPNet *)rp;

#ifdef ENABLE_ASSERT
  // Sync point (debug): park BG just before the initial timeout check.
  SyncPoint_WaitUntil(SYNC_POINT_BEFORE_RPNET_START, areq_timed_out, nc->areq);
#endif

  // Check if the request timed out or was stopped before starting the iterator
  if (QueryRequestLimits_IsMemoryStopped(&nc->areq->base.limits) ||
      QueryRequestLimits_IsBlockedClientTimedOut(&nc->areq->base.limits)) {
    return RS_RESULT_STOPPED;
  }

  // Lazy (non-deferred) path: create and immediately dispatch the iterator, then
  // pull the first reply. The async WITHCOUNT path creates the iterator eagerly
  // in RSExecDistAggregate before fanning out, so base.Next is already rpnetNext
  // by the time results are pulled and this function is never reached.
  rpnetCreateIterator(nc);
  MR_StartIterator(nc->it, iterStartCb);
  return rpnetNext(rp, r);
}

// Deferred execution of the distributed FT.AGGREGATE with WITHCOUNT. Runs on a
// worker thread from the coordinator pool after the first-reply collection
// step has gathered each shard's total_results.
static int executePlan(AREQ *r, StrongRef spec_ref, RedisModule_Reply *reply,
                       QueryError *status);

static void executeAggregateDeferred(void *arg) {
  AggregateIteratorContext *iterCtx = (AggregateIteratorContext *)arg;
  AREQ *r = iterCtx->areq;
  RedisModuleBlockedClient *bc = iterCtx->bc;
  WeakRef weak_ref = iterCtx->spec_ref;
  specialCaseCtx *knnCtx = iterCtx->knnSpecialCtx;

  // Re-promote the WeakRef that the dispatcher stashed in iterCtx. The spec may
  // have been dropped while first-reply collection was running (FT.DROPINDEX,
  // RDB load, server reset); in that case we skip plan execution and reply with
  // DROPPED_BACKGROUND so the client doesn't hang on the blocked reply.
  StrongRef spec_ref = IndexSpecRef_Promote(weak_ref);
  IndexSpec *sp = StrongRef_Get(spec_ref);

  // Capture totalResults before executePlan may free AREQ (and with it nc / iterCtx).
  RS_LOG_ASSERT(AREQ_QueryProcessingCtx(r)->rootProc->type == RP_NETWORK,
                "Expected RP_NETWORK root for distributed aggregate");
  RPNet *nc = (RPNet *)AREQ_QueryProcessingCtx(r)->rootProc;
  long long totalResults = iterCtx->totalResults;

  bool timedOut = QueryRequestLimits_IsBlockedClientTimedOut(&r->base.limits);

  if (sp && !timedOut) {
    // Dedicated thread-safe context for this worker, lent to sctx->redisCtx
    // so any pipeline step that reads it sees a live ctx on this thread. The
    // loan ends with this cycle (runCursor returns it for cursors; non-cursor
    // requests are released inside executePlan) and the ctx is freed below.
    RedisModuleCtx *replyCtx = RedisModule_GetThreadSafeContext(bc);
    RS_ASSERT(r->sctx->redisCtx == NULL); // the dispatch returned its loan
    r->sctx->redisCtx = replyCtx;

    RedisModule_Reply _reply = RedisModule_NewReply(replyCtx), *reply = &_reply;
    QueryError *status = &r->base.reply.err;
    QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(r);

    // Copy the WITHCOUNT total (accumulated on the IO thread by withCountReplyCb)
    // into qctx so the result emitter picks it up.
    if (nc->withCount) {
      qctx->totalResults = totalResults;
    }

    // The plan may never read the iterator (LIMIT 0 0), so publish its memory stop here.
    RPNet_MemoryShouldStop(nc);
    // Such a plan ends EOF, which ApplyOomStop leaves as is, so a requested OOM stop puts its
    // warning on the reply here. Under ON_OOM FAIL the buffering pipeline sees the stop and fails.
    if (QueryRequestLimits_IsMemoryStopped(&r->base.limits) &&
        r->base.reqConfig.oomPolicy != OomPolicy_Fail) {
      QueryError_SetQueryOOMWarning(qctx->err);
    }

    if (AREQ_RequestFlags(r) & QEXEC_F_IS_CURSOR) {
      // Cursor path: AREQ_StartCursor stashes the AREQ on the new Cursor and
      // emits the first chunk via runCursor. Not routed through executePlan
      // because the initial dispatch job already returned.
      // Hand over the promoted spec ref so the cursor is counted against this
      // index's coordinator cursor budget (INDEX_CURSOR_LIMIT). Cursors_Reserve
      // demotes it to a weak ref; ownership of `spec_ref` stays here.
      if (AREQ_StartCursor(r, reply, spec_ref, status, true) != REDISMODULE_OK) {
        AREQ_ReplyErrorOrDefer(r, replyCtx);
        // Cursor reservation failed before runCursor could return the loan.
        r->sctx->redisCtx = NULL;
      }
    } else {
      // Converge on the existing non-cursor path.
      // executePlan always returns REDISMODULE_OK in the non-cursor branch.
      executePlan(r, spec_ref, reply, status);
    }
    RedisModule_EndReply(reply);
    RedisModule_FreeThreadSafeContext(replyCtx);
  } else if (!sp && !timedOut) {
    // Spec dropped between first-reply collection and deferred execution. Reply
    // DROPPED_BACKGROUND and release the AREQ so rpnetFree drops the iterator's
    // reader ref.
    RedisModuleCtx *replyCtx = RedisModule_GetThreadSafeContext(bc);
    QueryError_SetCode(&r->base.reply.err, QUERY_ERROR_CODE_DROPPED_BACKGROUND);
    AREQ_ReplyErrorOrDefer(r, replyCtx);
    RedisModule_FreeThreadSafeContext(replyCtx);
  } else {
    // Timeout path skipped executePlan; the unblock below hands the request to
    // OnFree, whose free lets rpnetFree drop the iterator's reader ref.
  }

  if (sp) {
    CurrentThread_ClearIndexSpec();
    IndexSpecRef_Release(spec_ref);
  }
  SpecialCaseCtx_Free(knnCtx);
  WeakRef_Release(weak_ref);
  RedisModule_BlockedClientMeasureTimeEnd(bc);
  void *privdata = RedisModule_BlockClientGetPrivateData(bc);
  RedisModule_UnblockClient(bc, privdata);
}

// Helper to calculate the number of profile arguments
static inline int getProfileArgs(ProfileOptions profileOptions) {
  int profileArgs = 0;
  if (profileOptions != EXEC_NO_FLAGS) {
    profileArgs += 2; // SEARCH/AGGREGATE + QUERY
    if (profileOptions & EXEC_WITH_PROFILE_LIMITED) {
      profileArgs++;
    }
  }
  return profileArgs;
}

// Extract a scalar KNN snapshot for SHARD_K_RATIO optimization if applicable.
// Reads the parsed VectorQuery on the main thread (while specialCaseCtx is
// still alive) and copies the fields the IO-thread command modifier needs
// into outSnapshot. Returns true if the snapshot is populated.
static bool extractKnnOptimizationContext(specialCaseCtx *knnCtx, ProfileOptions profileOptions,
                                          AggregateKnnContext *outSnapshot) {
  RS_ASSERT(outSnapshot != NULL);

  const KNNVectorQuery *knn_query = &knnCtx->knn.queryNode->vn.vq->knn;
  double ratio = knn_query->shardWindowRatio;

  if (ratio >= MAX_SHARD_WINDOW_RATIO) {
    return false;
  }

  int profileArgs = getProfileArgs(profileOptions);
  outSnapshot->queryArgIndex    = 2 + profileArgs;  // Query is at index 2 + profileArgs
  outSnapshot->originalK        = knn_query->k;
  outSnapshot->shardWindowRatio = ratio;
  outSnapshot->kTokenPos        = knn_query->k_token_pos;
  outSnapshot->kTokenLen        = knn_query->k_token_len;
  return true;
}

// Build the distributed MR command for FT.AGGREGATE
static void buildMRCommand(RedisModuleString **argv, int argc, ProfileOptions profileOptions,
                           AREQDIST_UpstreamInfo *us, MRCommand *xcmd, const IndexSpecCache *definition,
                           const RSSearchOptions *searchOpts, QEFlags reqFlags) {
  // We need to prepend the array with the command, index, and query that
  // we want to use. Lengths ride along so binary-capable arguments (the query,
  // user-defined names) reach the shards without strlen truncation.
  const char **tmparr = array_new(const char *, array_len(us->serialized));
  size_t *tmplens = array_new(size_t, array_len(us->serialized));
#define APPEND_ARG(s, l)      \
  do {                        \
    array_append(tmparr, (s)); \
    array_append(tmplens, (l)); \
  } while (0)
// The "" concatenation rejects anything that is not a string literal.
#define APPEND_LITERAL(lit) APPEND_ARG((lit), sizeof("" lit "") - 1)

  size_t index_name_len;
  const char *index_name = RedisModule_StringPtrLen(argv[1], &index_name_len);

  int profileArgs = getProfileArgs(profileOptions);
  if (profileOptions == EXEC_NO_FLAGS) {
    APPEND_LITERAL(RS_AGGREGATE_CMD);                 // Command
    APPEND_ARG(index_name, index_name_len);        // Index name
  } else {
    APPEND_LITERAL(RS_PROFILE_CMD);
    APPEND_ARG(index_name, index_name_len);        // Index name
    APPEND_LITERAL("AGGREGATE");
    if (profileOptions & EXEC_WITH_PROFILE_LIMITED) {
      APPEND_LITERAL("LIMITED");
    }
    APPEND_LITERAL("QUERY");
  }

  size_t query_len;
  const char *query = RedisModule_StringPtrLen(argv[2 + profileArgs], &query_len);
  APPEND_ARG(query, query_len);  // Query
  APPEND_LITERAL("WITHCURSOR");
  // Numeric responses are encoded as simple strings.
  APPEND_LITERAL("_NUM_SSTRING");

  int argOffset = 0;
  // Forward parsed WITHCOUNT / WITHOUTCOUNT flags so shards honor explicit
  // WITHOUTCOUNT under DIALECT < 4 and WITHCOUNT under DIALECT >= 4.
  if (reqFlags & QEXEC_F_HAS_WITHCOUNT) {
    APPEND_LITERAL("WITHCOUNT");
  } else if (reqFlags & QEXEC_OPTIMIZE) {
    APPEND_LITERAL("WITHOUTCOUNT");
  }

  // Add the index prefixes to the command, for validation in the shard
  APPEND_LITERAL("_INDEX_PREFIXES");
  char *n_prefixes;
  int n_prefixes_len = rm_asprintf(&n_prefixes, "%zu", definition->num_prefixes);
  APPEND_ARG(n_prefixes, (size_t)n_prefixes_len);
  for (size_t i = 0; i < definition->num_prefixes; i++) {
    size_t prefix_len;
    const char *prefix = HiddenUnicodeString_GetUnsafe(definition->prefixes[i], &prefix_len);
    APPEND_ARG(prefix, prefix_len);
  }

  // Slots info will be added here
  uint32_t slotsInfoPos = array_len(tmparr);

  argOffset = RMUtil_ArgIndex("DIALECT", argv + 3 + profileArgs, argc - 3 - profileArgs);
  if (argOffset != -1 && argOffset + 3 + 1 + profileArgs < argc) {
    APPEND_LITERAL("DIALECT");
    size_t dialect_len;
    const char *dialect = RedisModule_StringPtrLen(argv[argOffset + 3 + 1 + profileArgs], &dialect_len);
    APPEND_ARG(dialect, dialect_len);
  }

  argOffset = RMUtil_ArgIndex("FORMAT", argv + 3 + profileArgs, argc - 3 - profileArgs);
  if (argOffset != -1 && argOffset + 3 + 1 + profileArgs < argc) {
    APPEND_LITERAL("FORMAT");
    size_t format_len;
    const char *format = RedisModule_StringPtrLen(argv[argOffset + 3 + 1 + profileArgs], &format_len);
    APPEND_ARG(format, format_len);
  }

  argOffset = RMUtil_ArgIndex("SCORER", argv + 3 + profileArgs, argc - 3 - profileArgs);
  if (argOffset != -1 && argOffset + 3 + 1 + profileArgs < argc) {
    APPEND_LITERAL("SCORER");
    size_t scorer_len;
    const char *scorer = RedisModule_StringPtrLen(argv[argOffset + 3 + 1 + profileArgs], &scorer_len);
    APPEND_ARG(scorer, scorer_len);
  }

  if (RMUtil_ArgIndex("ADDSCORES", argv + 3 + profileArgs, argc - 3 - profileArgs) != -1) {
    APPEND_LITERAL("ADDSCORES");
  }

  if (RMUtil_ArgIndex("VERBATIM", argv + 3 + profileArgs, argc - 3 - profileArgs) != -1) {
    APPEND_LITERAL("VERBATIM");
  }

  // Forwarded from the parsed options rather than an argv scan, which would
  // also match an APPLY alias spelled SLOP or INORDER.
  char *slop = NULL;
  if (searchOpts->slop != -1) {
    int slop_len = rm_asprintf(&slop, "%d", searchOpts->slop);
    APPEND_LITERAL("SLOP");
    APPEND_ARG(slop, (size_t)slop_len);
  }
  if (searchOpts->flags & Search_InOrder) {
    APPEND_LITERAL("INORDER");
  }

  for (size_t ii = 0; ii < array_len(us->serialized); ++ii) {
    APPEND_ARG(us->serialized[ii], strlen(us->serialized[ii]));
  }
#undef APPEND_LITERAL
#undef APPEND_ARG

  *xcmd = MR_NewCommandArgvLen(array_len(tmparr), tmparr, tmplens);

  // Prepare command for slot info (Cluster mode)
  MRCommand_PrepareForSlotInfo(xcmd, slotsInfoPos);

  // Prepare placeholder for dispatch time (will be filled in when sending to shards)
  MRCommand_PrepareForDispatchTime(xcmd, xcmd->num);

  // PARAMS was already validated at AREQ_Compile
  int loc = RMUtil_ArgIndex("PARAMS", argv + 3 + profileArgs, argc - 3 - profileArgs);
  if (loc != -1) {
    long long nargs;
    int rc = RedisModule_StringToLongLong(argv[loc + 3 + 1 + profileArgs], &nargs);

    // append params string including PARAMS keyword and nargs
    for (int i = 0; i < nargs + 2; ++i) {
      MRCommand_AppendRstr(xcmd, argv[loc + 3 + i + profileArgs]);
    }
  }

  // check for timeout argument and append it to the command.
  // If TIMEOUT exists, it was already validated at AREQ_Compile.
  int timeout_index = RMUtil_ArgIndex("TIMEOUT", argv + 3 + profileArgs, argc - 4 - profileArgs);
  if (timeout_index != -1) {
    MRCommand_AppendRstr(xcmd, argv[timeout_index + 3 + profileArgs]);
    MRCommand_AppendRstr(xcmd, argv[timeout_index + 4 + profileArgs]);
  }

  // Check for the `BM25STD_TANH_FACTOR` argument
  int bm25std_tanh_factor_index = RMUtil_ArgIndex("BM25STD_TANH_FACTOR", argv + 3 + profileArgs, argc - 4 - profileArgs);
  if (bm25std_tanh_factor_index != -1) {
    MRCommand_AppendRstr(xcmd, argv[bm25std_tanh_factor_index + 3 + profileArgs]);
    MRCommand_AppendRstr(xcmd, argv[bm25std_tanh_factor_index + 4 + profileArgs]);
  }

  MRCommand_SetPrefix(xcmd, "_FT");

  rm_free(n_prefixes);
  rm_free(slop);
  array_free(tmparr);
  array_free(tmplens);
}


static void buildDistRPChain(AREQ *r, MRCommand *xcmd, AREQDIST_UpstreamInfo *us,
                             int (*nextFunc)(ResultProcessor *, SearchResult *),
                             const AggregateKnnContext *knnSnapshot) {
  // Establish our root processor, which is the distributed processor
  RPNet *rpRoot = RPNet_New(xcmd, nextFunc); // This will take ownership of the command
  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(r);
  rpRoot->base.parent = qctx;
  rpRoot->lookup = us->lookup;
  // The dist plan is final: RPNet only appends unseen shard fields to this
  // lookup at execution time; changing an existing key panics in the Rust core.
  RLookup_Seal(rpRoot->lookup);
  rpRoot->areq = r;
  // Only profiled requests pay for the wait/convert/free breakdown (see RPNet::breakdown).
  rpRoot->profileBreakdown = (r->reqflags & QEXEC_F_PROFILE) != 0;

  // Store KNN scalar snapshot for SHARD_K_RATIO optimization (used by
  // rpnetNext_Start to build the iterator-owned AggregateKnnContext)
  if (knnSnapshot) {
    rpRoot->hasKnnContext      = true;
    rpRoot->knnQueryArgIndex   = knnSnapshot->queryArgIndex;
    rpRoot->knnOriginalK       = knnSnapshot->originalK;
    rpRoot->knnShardWindowRatio = knnSnapshot->shardWindowRatio;
    rpRoot->knnKTokenPos       = knnSnapshot->kTokenPos;
    rpRoot->knnKTokenLen       = knnSnapshot->kTokenLen;
  }

  ResultProcessor *rpProfile = NULL;
  if (IsProfile(r)) {
    rpProfile = RPProfile_New(&rpRoot->base, qctx);
  }

  RS_ASSERT(!AREQ_QueryProcessingCtx(r)->rootProc);
  // Get the deepest-most root:
  int found = 0;
  for (ResultProcessor *rp = AREQ_QueryProcessingCtx(r)->endProc; rp; rp = rp->upstream) {
    if (!rp->upstream) {
      rp->upstream = IsProfile(r) ? rpProfile : &rpRoot->base;
      found = 1;
      break;
    }
  }

  // update root and end with RPNet
  qctx->rootProc = &rpRoot->base;
  if (!found) {
    qctx->endProc = &rpRoot->base;
  }

  // allocate memory for replies and update endProc if necessary
  if (IsProfile(r)) {
    // 2 is just a starting size, as we most likely have more than 1 shard
    rpRoot->shardsProfile = array_new(MRReply*, 2);
    if (!found) {
      qctx->endProc = rpProfile;
    }
  }

  AREQ_SetCanYieldPartialResults(r);
}

void PrintShardProfile(RedisModule_Reply *reply, void *ctx);

static bool profileShouldStopCollectingReplies(AREQ *req) {
  // A cancelled FAIL reply is discarded, so there is no need to collect more shard profiles.
  return req->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_Fail &&
         QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits);
}

void printAggProfile(RedisModule_Reply *reply, void *ctx) {
  // profileRP replace netRP as end PR
  AREQ *req = ctx;
  RPNet *rpnet = (RPNet *)AREQ_QueryProcessingCtx(req)->rootProc;
  // STRICT serializes on the main thread after the worker hands off the pipeline.
  // Collect available profiles without waiting for shards that may need this thread.
  if (req->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_ReturnStrict) {
    rpnet->drainOnly = true;
  }
  if (MRIterator_GetPending(rpnet->it) || MRIterator_GetChannelSize(rpnet->it)) {
    // Profile collection is outside the Network processor timer; retain its measured times.
    const rs_wall_clock_ns_t waitTime = rpnet->breakdown.waitTime;
    const rs_wall_clock_ns_t convertTime = rpnet->breakdown.convertTime;
    const rs_wall_clock_ns_t freeTime = rpnet->breakdown.freeTime;
    while (!profileShouldStopCollectingReplies(req)) {
      MRReply_Free(rpnet->current.root);
      RPNet_resetCurrent(rpnet);
      // A memory stop, possibly requested mid-drain, aborts the pop on an empty channel with
      // RS_RESULT_STOPPED forever. Take only what is queued, so the next call ends with EOF.
      if (QueryRequestLimits_IsMemoryStopped(&req->base.limits)) {
        rpnet->drainOnly = true;
      }
      if (getNextReply(rpnet) == RS_RESULT_EOF) {
        break;
      }
    }
    rpnet->breakdown.waitTime = waitTime;
    rpnet->breakdown.convertTime = convertTime;
    rpnet->breakdown.freeTime = freeTime;
  }

  size_t num_shards = MRIterator_GetNumShards(rpnet->it);
  size_t profile_count = array_len(rpnet->shardsProfile);

  PrintShardProfile_ctx sCtx = {
    .count = profile_count,
    .replies = rpnet->shardsProfile,
    .isSearch = false,
  };

  if (profile_count != num_shards) {
    RedisModule_Log(RSDummyContext, "warning", "Profile data received from %zu out of %zu shards",
                    profile_count, num_shards);
  }

  Profile_PrintInFormat(reply, PrintShardProfile, &sCtx, Profile_Print, req);
}

int parseProfileArgs(RedisModuleString **argv, int argc, AREQ *r) {
  // Profile args
  int profileArgs = 0;
  if (RMUtil_ArgIndex("FT.PROFILE", argv, 1) != -1) {
    profileArgs += 2;     // SEARCH/AGGREGATE + QUERY
    AREQ_AddRequestFlags(r, QEXEC_F_PROFILE);
    if (RMUtil_ArgIndex("LIMITED", argv + 3, 1) != -1) {
      profileArgs++;
      AREQ_AddRequestFlags(r, QEXEC_F_PROFILE_LIMITED);
    }
    if (RMUtil_ArgIndex("QUERY", argv + 3, 2) == -1) {
      QueryError_SetError(AREQ_QueryProcessingCtx(r)->err, QUERY_ERROR_CODE_PARSE_ARGS, "The QUERY keyword is expected");
      return -1;
    }
  }
  return profileArgs;
}

static int prepareForExecution(AREQ *r, RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                               const IndexSpecCache *definition, specialCaseCtx **knnCtx_ptr, size_t numShards,
                               QueryError *status) {
  AREQ_AddRequestFlags(r, QEXEC_F_IS_AGGREGATE | QEXEC_F_IS_COORDINATOR);
  rs_wall_clock_init(&r->profileClocks.initClock);

  ProfileOptions profileOptions = EXEC_NO_FLAGS;
  ArgsCursor ac = {0};
  ArgsCursor_InitRString(&ac, argv, argc);

  int rc = ParseProfile(&ac, status, &profileOptions);
  if (rc == REDISMODULE_ERR) return REDISMODULE_ERR;
  ApplyProfileOptions(AREQ_QueryProcessingCtx(r), &r->reqflags, profileOptions);

  // For non-profile commands, skip past command name (FT.AGGREGATE) and index name
  if (profileOptions == EXEC_NO_FLAGS) {
    if (AC_AdvanceBy(&ac, 2) != AC_OK) {
      return REDISMODULE_ERR;
    }
  }

  // Debug dispatch trims the parse extent while retaining its trailing arguments.
  RS_ASSERT((uint32_t)argc == r->base.args.parseArgc);
  rc = AREQ_Compile(r, ctx, ac.offset, SearchDisk_IsEnabledForValidation(), status);
  if (rc != REDISMODULE_OK) return REDISMODULE_ERR;

  // User-facing cursors are unsupported on disk (flex). Reject before fan-out.
  // The coordinator's own shard fan-out (which always adds WITHCURSOR to the
  // shard `_FT.AGGREGATE`) does not pass through here.
  // This rejection is also what keeps `cursorIsDiskBacked` from ever seeing a
  // coordinator cursor: coordinator cursors carry a real spec ref, so without
  // this early bail a flex index would take the disk read path on the coordinator.
  if ((AREQ_RequestFlags(r) & QEXEC_F_IS_CURSOR) &&
      !SearchDisk_MarkUnsupportedArgumentIfDiskEnabled("WITHCURSOR", status)) {
    return REDISMODULE_ERR;
  }

  r->profile = printAggProfile;

  unsigned int dialect = r->base.reqConfig.dialectVersion;
  specialCaseCtx *knnCtx = NULL;

  if(dialect >= 2) {
    // Check if we have KNN in the query string, and if so, parse the query string to see if it is
    // a KNN section in the query. IN that case, we treat this as a SORTBY+LIMIT step.
    size_t queryLen;
    const char *query = AREQ_Query(r, &queryLen);
    if (strcasestr(query, "KNN")) {
      // For distributed aggregation, command type detection is automatic
      knnCtx = prepareOptionalTopKCase(query, queryLen, r->searchopts.params, dialect, status);
      *knnCtx_ptr = knnCtx;
      if (QueryError_HasError(status)) {
        return REDISMODULE_ERR;
      }
      if (knnCtx != NULL) {
        // If we found KNN, add an arange step, so it will be the first step after
        // the root (which is first plan step to be executed after the root).
        AGPLN_AddKNNArrangeStep(AREQ_AGGPlan(r), knnCtx->knn.k, knnCtx->knn.fieldName);
      }
    }
  }

  rc = AGGPLN_Distribute(AREQ_AGGPlan(r), status);
  if (rc != REDISMODULE_OK) return REDISMODULE_ERR;

  // The coordinator merges shard-local groups, so allow one configured cap per shard.
  AggregationPipelineParams aggregationParams = AREQ_MakeAggregationPipelineParams(
      r, GroupByLimits_ForCoordinator(RSGlobalConfig.maxAggregateGroups, numShards));

  AREQDIST_UpstreamInfo us = {NULL};
  rc = AREQ_BuildDistributedPipeline(r, &us, &aggregationParams, status);
  if (rc != REDISMODULE_OK) return REDISMODULE_ERR;

  // Construct the command string
  MRCommand xcmd;
  AggregateKnnContext knnSnapshot;
  bool hasKnnSnapshot = false;
  buildMRCommand(argv, argc, profileOptions, &us, &xcmd, definition, &r->searchopts,
                 AREQ_RequestFlags(r));

  if (knnCtx) {
    hasKnnSnapshot = extractKnnOptimizationContext(knnCtx, profileOptions, &knnSnapshot);
  }

  xcmd.protocol = is_resp3(ctx) ? 3 : 2;
  xcmd.forCursor = AREQ_RequestFlags(r) & QEXEC_F_IS_CURSOR;
  xcmd.forProfiling = IsProfile(r);
  xcmd.rootCommand = C_AGG;  // Response is equivalent to a `CURSOR READ` response
  xcmd.coordStartTime = r->profileClocks.coordStartTime;

  // Build the result processor chain (pass KNN snapshot for SHARD_K_RATIO optimization)
  buildDistRPChain(r, &xcmd, &us, rpnetNext_Start, hasKnnSnapshot ? &knnSnapshot : NULL);

  if (IsProfile(r)) r->profileClocks.profileParseTime = rs_wall_clock_elapsed_ns(&r->profileClocks.initClock);

  // Create the Search context
  r->sctx = rm_new(RedisSearchCtx);
  *r->sctx = SEARCH_CTX_STATIC(ctx, NULL);
  r->sctx->apiVersion = dialect;
  r->sctx->limits = &r->base.limits;
  // r->sctx->expanded should be received from shards

  return REDISMODULE_OK;
}

static int executePlan(AREQ *r, StrongRef spec_ref, RedisModule_Reply *reply,
                       QueryError *status) {
  if (AREQ_RequestFlags(r) & QEXEC_F_IS_CURSOR) {
    // `spec_ref` is the caller's live promotion; Cursors_Reserve only demotes it
    // to a weak ref, so the caller keeps ownership and releases it as before.
    if (AREQ_StartCursor(r, reply, spec_ref, status, true) != REDISMODULE_OK) {
      // Reservation failed before runCursor could return the ctx loan. Reachable
      // now that coordinator cursors are counted: Cursors_Reserve rejects once
      // the index is at INDEX_CURSOR_LIMIT.
      r->sctx->redisCtx = NULL;
      return REDISMODULE_ERR;
    }
  } else {
    sendChunk(r, reply, UINT64_MAX);
  }
  return REDISMODULE_OK;
}

static void DistAggregateCleanups(RedisModuleCtx *ctx, IndexSpec *sp, StrongRef *strong_ref,
                                  specialCaseCtx *knnCtx, AREQ *r, RedisModule_Reply *reply) {

  RS_ASSERT(r != NULL);  // the dispatcher allocates the request shell on the main thread

  // If timeout already occurred, the timeout callback already replied - don't reply again
  if (QueryRequestLimits_IsBlockedClientTimedOut(&r->base.limits)) {
    QueryError_ClearError(&r->base.reply.err);
    goto cleanup;
  }

  AREQ_ReplyErrorOrDefer(r, ctx);

cleanup:
  // Return the ctx loan on every error path — the cycle-owned request outlives
  // the dispatcher's ctx (some paths bail before their own return of the loan,
  // e.g. a dispatchAggregateDeferred failure).
  if (r->sctx) {
    r->sctx->redisCtx = NULL;
  }

  if (sp) {
    IndexSpecRef_Release(*strong_ref);
  }
  SpecialCaseCtx_Free(knnCtx);
  RedisModule_EndReply(reply);
  return;
}

// Eagerly create and start the MR iterator for a WITHCOUNT request, transfer
// ownership of (areq, knnCtx, weak spec ref, blocked client) into the iterator
// context, and return. The pipeline runs later on the coordinator pool via
// executeAggregateDeferred, once withCountReplyCb has summed every shard's
// total_results.
//
// On success: releases strong_ref and ends reply; ownership of r, knnCtx, and
// the dispatcher's weak ref is transferred to iterCtx. On failure: status is
// set and the caller cleans up via DistAggregateCleanups (which still owns r,
// knnCtx, and the refs).
static int dispatchAggregateDeferred(AREQ *r, DistQueryDispatchCtx *dispatch,
                                     specialCaseCtx *knnCtx, StrongRef strong_ref,
                                     RedisModule_Reply *reply, QueryError *status) {
  RS_LOG_ASSERT(AREQ_QueryProcessingCtx(r)->rootProc->type == RP_NETWORK,
                "Expected RP_NETWORK root for distributed aggregate");
  RPNet *nc = (RPNet *)AREQ_QueryProcessingCtx(r)->rootProc;

  rpnetCreateIterator(nc);
  // Wire deferred-execution fields into the iterator's private data before
  // MR_StartIterator so the IO thread sees them when withCountReplyCb fires.
  AggregateIteratorContext *iterCtx =
      (AggregateIteratorContext *)MRIterator_GetPrivateData(nc->it);
  iterCtx->bc = dispatch->bc;
  iterCtx->areq = r;
  // Transfer the dispatcher's WeakRef into iterCtx; executeAggregateDeferred
  // promotes it back to a StrongRef (or treats the spec as dropped).
  iterCtx->spec_ref = dispatch->spec_ref;
  dispatch->spec_ref = (WeakRef){0};
  iterCtx->knnSpecialCtx = knnCtx;

  // Drop the dispatcher's ctx alias; executeAggregateDeferred creates its own
  // thread-safe ctx on the worker thread.
  r->sctx->redisCtx = NULL;
  // Defer the unblock to executeAggregateDeferred.
  dispatch->bc = NULL;
  // Start the fan-out; withCountReplyCb posts executeAggregateDeferred once all
  // shard first-replies are in.
  MR_StartIterator(nc->it, iterStartCb);
  // Release the dispatcher's StrongRef; the spec is no longer pinned across
  // the async wait. executeAggregateDeferred re-promotes iterCtx->spec_ref.
  IndexSpecRef_Release(strong_ref);
  RedisModule_EndReply(reply);
  return REDISMODULE_OK;
}

static void execDistAggregate(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                              DistQueryDispatchCtx *dispatch) {

  // The request shell was allocated on the main thread by the dispatcher and
  // installed as the blocked client's private data. This thread fills it in place.
  QueryRequest *request = dispatch->request;
  AREQ *r = QueryRequest_GetAREQ(request);

  if (QueryRequestLimits_IsBlockedClientTimedOut(&r->base.limits)) {
    // Query timed out while this job was queued; the timeout callback already
    // replied.

    return;
  }
  // Picked up by a coord thread: attribute a timeout from here on to PIPELINE.
  AREQ_SetExecutionStage(r, QUERY_TIMEOUT_STAGE_PIPELINE);

  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;

  QueryError *status = &r->base.reply.err;
  specialCaseCtx *knnCtx = NULL;

  size_t numShards = dispatch->numShards;

  // Check if the index still exists, and promote the ref accordingly
  StrongRef strong_ref = IndexSpecRef_Promote(dispatch->spec_ref);
  IndexSpec *sp = StrongRef_Get(strong_ref);
  if (!sp) {
    QueryError_SetCode(status, QUERY_ERROR_CODE_DROPPED_BACKGROUND);
    goto err;
  }

  if (prepareForExecution(r, ctx, argv, argc, dispatch->definition, &knnCtx, numShards, status) !=
      REDISMODULE_OK) {
    goto err;
  }

  // WITHCOUNT: eagerly create the MR iterator, hand off to deferred execution
  // (runs on the coordinator pool after all shard first-replies have been
  // collected, then converges on executePlan's non-cursor branch). Non-WITHCOUNT
  // requests stay on the synchronous executePlan path below.
  if (HasWithCount(r)) {
    if (dispatchAggregateDeferred(r, dispatch, knnCtx, strong_ref, reply, status) !=
        REDISMODULE_OK) {
      goto err;
    }
    return;
  }

  if (executePlan(r, strong_ref, reply, status) != REDISMODULE_OK) {
    goto err;
  }

  SpecialCaseCtx_Free(knnCtx);

  IndexSpecRef_Release(strong_ref);
  RedisModule_EndReply(reply);
  return;

// See if we can distribute the plan...
err:
  DistAggregateCleanups(ctx, sp, &strong_ref, knnCtx, r, reply);
  return;
}

// Record a timed-out blocked coordinator request into the Redis-INFO per-stage
// breakdown, at the stage the deadline caught it. Called exactly once per
// blocked-client timeout callback, after the timed-out flag froze the marker.
static inline void recordCoordAREQTimeoutStage(AREQ *req, bool isError) {
  QueryTimeoutStageStats_Record(AREQ_ExecutionStage(req), isError, COORD_ERR_WARN);
}

// Timeout callback for Coordinator AREQ execution
// Called on the main thread when the blocking client times out (FAIL policy only).
int DistAggregateTimeoutFailCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);
  AREQ *req = QueryRequest_GetAREQ(request);

  // Signal timeout to the background thread
  QueryRequestLimits_MarkTimedOut(&req->base.limits);

  // Record the per-stage breakdown at the stage the deadline caught the request.
  recordCoordAREQTimeoutStage(req, /*isError=*/true);

  // Wake a worker already blocked on a shard reply so it observes the timeout.
  QueryRequestAsyncState_WakeAbortChannel(&req->base.async);

  // Reply with timeout error
  QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_TIMED_OUT, 1, COORD_ERR_WARN);
  RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_TIMED_OUT));

  return REDISMODULE_OK;
}

// Drain any queued partial results into `base.reply.results` on the main
// thread after the background pipeline has aborted. Flips RPNet to drainOnly
// mode so the post-abort drain only pulls already-buffered shard replies, then
// delegates the actual loop to the shared helper.
static void drainPartialResultsAfterTimeout(AREQ *req) {
  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
  if (!qctx->canYieldPartialResults) {
    return;
  }

  RS_ASSERT(qctx->rootProc->type == RP_NETWORK);
  ((RPNet *)qctx->rootProc)->drainOnly = true;

  AREQ_DrainStoredResultsAfterTimeout(req);
}

// Timeout callback for Coordinator AREQ execution
// Called on the main thread when the blocking client times out (RETURN-STRICT policy only).
static int DistAggregateTimeoutReturnStrictCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);
  AREQ *req = QueryRequest_GetAREQ(request);

  // Signal timeout to the background thread
  QueryRequestLimits_MarkTimedOut(&req->base.limits);

  // Record the per-stage breakdown at the stage the deadline caught the request.
  recordCoordAREQTimeoutStage(req, /*isError=*/false);

  if (AREQ_TryClaimAggregateResults(req)) {
    // We were able to claim the aggregation results.
    // That means that the background thread didn't reach the aggregation phase (startPipelineCommon) yet.
    // Intentionally claim as worker-owned here: query-level coord aggregate timeouts do not use
    // the cursor-read timeout-owner cleanup path, and the worker must still observe a claimed
    // aggregation phase so it stores/signals the timed-out state for partial-result handling.
    // Reply with empty results
    coord_aggregate_query_reply_empty(ctx, argv, argc, QUERY_ERROR_CODE_TIMED_OUT);
    return REDISMODULE_OK;
  }

  // Losing TryClaim means BG owns the claim, it may be blocked in MRIterator_NextWithTimeout.
  // Wake it so it observes the Timeout and exits the pipeline promptly.
  QueryRequestAsyncState_WakeAbortChannel(&req->base.async);

  // Sync with the background thread
  AREQ_WaitForAggregateResultsComplete(req);

  // BG signals only after AREQ_StoreResults
  RS_ASSERT(req->base.reply.hasStoredResults);
  if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
    req->base.reply.rc = RS_RESULT_STOPPED;
  }

  // Harvest any shard replies that landed in the channel before the deadline.
  // No-op for already-complete runs.
  drainPartialResultsAfterTimeout(req);

  AREQ_ReplyWithStoredResults(ctx, req);

  return REDISMODULE_OK;
}

// Main-thread reply callback for coord AREQ (RETURN_STRICT). Reads results
// stored by the BG thread in req->base.reply. NOT called if timeout fired
int DistAggregateReplyCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  RS_ASSERT(request != NULL);
  AREQ *req = QueryRequest_GetAREQ(request);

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

  // Under RETURN-STRICT, a shard's TIMEDOUT warning does not abort the coord
  // pipeline (see processWarningsAndCleanup in src/coord/rpnet.c): RPNet keeps
  // draining the remaining shards and the warning is surfaced via the
  // QEXEC_S_SHARD_TIMED_OUT_WARNING flag. The only RETURN-STRICT path that
  // still produces rc=TIMEDOUT is the coord's own deadline firing, which
  // routes through DistAggregateTimeoutReturnStrictCallback -- not this
  // callback.
  AREQ_ReplyWithStoredResults(ctx, req);

  return REDISMODULE_OK;
}

// Coordinator FT.CURSOR READ timeout callback for the RETURN_STRICT policy.
// Runs on the main thread when the BC times out. Unlike the FT.AGGREGATE
// RETURN_STRICT path, no TryClaim here: BG's existing `(!TryClaim || TimedOut)`
// check at startPipelineCommon handles pipeline-side bails, and pre-pipeline
// bails are signaled via AREQ_ReplyErrorOrDefer. The timer waits and branches
// on `hasStoredResults`.
int DistCursorReadTimeoutReturnStrictCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  RS_ASSERT(request != NULL);
  AREQ *req = QueryRequest_GetAREQ(request);
  QueryRequestLimits_MarkTimedOut(&req->base.limits);

  // Record the per-stage breakdown at the stage the deadline caught the request
  // (QUEUE while BG has not dequeued the read yet).
  recordCoordAREQTimeoutStage(req, /*isError=*/false);

  if (QueryRequest_TryOwnStrictRead(request, QUERY_REQUEST_READ_OWNER_TIMEOUT)) {
    // The BG worker has not dequeued the read job yet. Waiting here would
    // block the main thread on BG progress (deadlock if the pool is
    // paused/saturated); reply with a depleted cursor instead. The worker
    // observes the lost latch at its entry and frees the taken cursor without
    // storing a reply.
    return coord_cursor_read_empty_reply_timeout(ctx, 0);
  }

  // Wake the abort channel — unblocks BG from
  // MRIterator_NextWithTimeout if it's mid-pipeline; no-op otherwise.
  QueryRequestAsyncState_WakeAbortChannel(&req->base.async);

  // BG owns the read: a started RETURN_STRICT read always stores a
  // cursor-shaped reply, signals completion, and parks/frees the cursor.
  AREQ_WaitForAggregateResultsComplete(req);

  if (req->base.reply.hasStoredResults) {
    // Drain anything queued before the deadline, then serialize and dispose
    // the stashed cursor (Pause if more rows remain, Free on EOF) inside
    // AREQ_ReplyWithStoredResults.
    req->base.reply.rc = RS_RESULT_STOPPED;
    drainPartialResultsAfterTimeout(req);
    AREQ_ReplyWithStoredResults(ctx, req);
  } else {
    // Pre-pipeline bail through AREQ_ReplyErrorOrDefer. Reachable on
    // coord+RETURN_STRICT now that coordinator cursors carry a real spec ref:
    // cursorRead bails here when the index was dropped while the cursor idled.
    QueryError *err = &req->base.reply.err;
    RS_ASSERT(QueryError_HasError(err));
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(err), 1, COORD_ERR_WARN);
    QueryError_ReplyAndClear(ctx, err);
  }
  return REDISMODULE_OK;
}

/* ======================= DEBUG ONLY ======================= */
static void DEBUG_execDistAggregate(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                                    DistQueryDispatchCtx *dispatch) {

  // The debug request shell (AREQ_Debug) was allocated on the main thread by
  // the dispatcher and installed as the blocked client's private data.
  QueryRequest *request = dispatch->request;
  AREQ *r = QueryRequest_GetAREQ(request);
  AREQ_Debug *debug_req = (AREQ_Debug *)r;

  if (QueryRequestLimits_IsBlockedClientTimedOut(&r->base.limits)) {
    // Query timed out while this job was queued; the timeout callback already
    // replied.

    return;
  }
  // Picked up by a coord thread: attribute a timeout from here on to PIPELINE.
  AREQ_SetExecutionStage(r, QUERY_TIMEOUT_STAGE_PIPELINE);

  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;

  IndexSpec *sp = NULL;
  specialCaseCtx *knnCtx = NULL;
  AREQ_Debug_params debug_params = {0};
  StrongRef strong_ref = {0};
  int debug_argv_count = 0;
  MRCommand *cmd = NULL;
  size_t numShards = 0;
  RPNet *rpnet = NULL;

  QueryError *status = &r->base.reply.err;

  numShards = dispatch->numShards;
  debug_params = debug_req->debug_params;
  // Check if the index still exists, and promote the ref accordingly
  strong_ref = IndexSpecRef_Promote(dispatch->spec_ref);
  sp = StrongRef_Get(strong_ref);
  if (!sp) {
    QueryError_SetCode(status, QUERY_ERROR_CODE_DROPPED_BACKGROUND);
    goto err;
  }

  debug_argv_count = debug_params.debug_params_count + 2;  // account for `DEBUG_PARAMS_COUNT` `<count>` strings
  if (prepareForExecution(r, ctx, argv, argc - debug_argv_count, dispatch->definition, &knnCtx,
                          numShards, status) != REDISMODULE_OK) {
    goto err;
  }

  // rpnet now owns the command
  rpnet = (RPNet *)AREQ_QueryProcessingCtx(r)->rootProc;
  cmd = &rpnet->cmd;

  MRCommand_Insert(cmd, 0, "_FT.DEBUG", sizeof("_FT.DEBUG") - 1);
  // The _FT.DEBUG prefix shifts every existing argument by one; adjust the
  // saved KNN query argument index so the SHARD_K_RATIO modifier rewrites the
  // right slot.
  if (rpnet->hasKnnContext) rpnet->knnQueryArgIndex += 1;
  // insert also debug params at the end
  for (size_t i = 0; i < debug_argv_count; i++) {
    size_t n;
    const char *arg = RedisModule_StringPtrLen(debug_params.debug_argv[i], &n);
    MRCommand_Append(cmd, arg, n);
  }

  if (parseAndCompileDebug(debug_req, status) != REDISMODULE_OK) {
    goto err;
  }

  // WITHCOUNT follows the same eager-async path as the non-debug entry point.
  if (HasWithCount(r)) {
    if (dispatchAggregateDeferred(r, dispatch, knnCtx, strong_ref, reply, status) !=
        REDISMODULE_OK) {
      goto err;
    }
    return;
  }

  if (executePlan(r, strong_ref, reply, status) != REDISMODULE_OK) {
    goto err;
  }

  SpecialCaseCtx_Free(knnCtx);

  IndexSpecRef_Release(strong_ref);
  RedisModule_EndReply(reply);
  return;

// See if we can distribute the plan...
err:
  DistAggregateCleanups(ctx, sp, &strong_ref, knnCtx, r, reply);
  return;
}

static void runDistAggregate(DistQueryDispatchCtx *dispatch, bool isDebug) {
  QueryRequest *request = dispatch->request;
  RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(dispatch->bc);
  if (isDebug) {
    DEBUG_execDistAggregate(ctx, request->args.argv, request->args.argc, dispatch);
  } else {
    execDistAggregate(ctx, request->args.argv, request->args.argc, dispatch);
  }
  DistQueryDispatchCtx_Finish(dispatch, ctx);
}

static void RSExecDistAggregate(void *arg) {
  runDistAggregate(arg, false);
}

static void DEBUG_RSExecDistAggregate(void *arg) {
  runDistAggregate(arg, true);
}

int DistAggregateCommandImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug) {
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

  // Coord callback
  void (*dist_callback)(void *) = RSExecDistAggregate;

  if (isDebug) {
    dist_callback = DEBUG_RSExecDistAggregate;
  }

  const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
  IndexSpecCache *definition = Coord_LookupIndexDefinition(idx);
  if (!definition) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  // FT.PROFILE has already authorized this definition under the same GIL.
  bool isProfile = RMUtil_ArgIndex("FT.PROFILE", argv, 1) != -1;
  if (!isProfile && !ACLUserMayAccessDefinition(ctx, definition)) {
    IndexSpecCache_Decref(definition);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  // Execution still uses the local spec for drop detection and cursor accounting.
  IndexLoadOptions lopts = {.nameC = idx, .flags = INDEXSPEC_LOAD_NOCOUNTERINC};
  StrongRef spec_ref = Indexes_LoadIndexSpecUnsafeEx(&lopts);
  IndexSpec *sp = StrongRef_Get(spec_ref);
  if (!sp || sp->spcache != definition) {
    IndexSpecCache_Decref(definition);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  if (numShards == 1) {
    IndexSpecCache_Decref(definition);
    // There is only one shard in the cluster. We can handle the command locally.
    if (isDebug) {
      // argv still contains debug params; the non-debug handler would reject them as unknown args.
      return DEBUG_RSAggregateCommand(ctx, argv, argc);
    }
    return RSAggregateCommand(ctx, argv, argc);
  } else if (Coord_CannotBlock(ctx)) {
    IndexSpecCache_Decref(definition);
    return Coord_ReplyBlockDeny(ctx, argv[0]);
  }

  // Early TIMEOUT argument parsing, required for block-client timeout.
  size_t queryTimeoutMS;
  bool timeoutWasCapped;
  QueryError status = QueryError_Default();
  if (Coord_InitQueryTimeout(&queryTimeoutMS, &timeoutWasCapped, argv, argc, &status) !=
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

  // Arm RETURN before dispatch so time spent in the coordinator queue is part of the deadline.
  // Coord_InitQueryTimeout already resolved the command override and foreground cap.
  r->base.limits.timeout.config.queryTimeoutMS = (long long)queryTimeoutMS;
  if (timeoutWasCapped) {
    r->stateflags |= QEXEC_S_MAX_TIMEOUT_CAPPED;
  }
  if (r->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_Return) {
    QueryRequestLimits_BeginCycle(&r->base.limits,
                                   QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE);
  }

  RedisModuleCmdFunc reply_cb = NULL, timeout_cb = NULL;
  rs_wall_clock_ms_t timeout_ms = 0;

  r->profileClocks.coordStartTime = coordInitialTime;

  RSTimeoutPolicy policy = r->base.limits.timeout.config.timeoutPolicy;
  if (policy == TimeoutPolicy_Fail || policy == TimeoutPolicy_ReturnStrict) {
    r->encodeReplyInBackground = policy == TimeoutPolicy_Fail;
    reply_cb = policy == TimeoutPolicy_ReturnStrict ? DistAggregateReplyCallback : NULL;
    timeout_cb = (policy == TimeoutPolicy_Fail) ? DistAggregateTimeoutFailCallback
                                                : DistAggregateTimeoutReturnStrictCallback;
    timeout_ms = queryTimeoutMS;
    if (policy == TimeoutPolicy_ReturnStrict) {
      r->base.async.requiresAggregateResultsSync = true;
    }
  }

  DistQueryDispatchCtx *dispatch = rm_new(DistQueryDispatchCtx);
  *dispatch = (DistQueryDispatchCtx){
      .request = &r->base,
      .spec_ref = StrongRef_Demote(spec_ref),
      .definition = definition,
      .numShards = numShards,
      .bc = BlockQueryClientWithTimeout(ctx, &r->base, reply_cb, timeout_cb, timeout_ms),
  };
  ConcurrentSearch_ThreadPoolRun(dist_callback, dispatch);
  return REDISMODULE_OK;
}
