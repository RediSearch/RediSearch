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
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <sys/param.h>

#ifdef ENABLE_ASSERT
#include "debug_commands.h" // IWYU pragma: keep
#endif

#include "redismodule.h"
#include "value_ffi.h"
#include "search_result_ffi.h"
#include "redisearch.h"
#include "search_ctx.h"
#include "aggregate.h"
#include "aggregate_exec_common.h"
#include "query_memory.h"
#include "cursor.h"
#include "index_result_async_read.h"
#include "concurrent_ctx.h"
#include "rmutil/util.h"
#include "util/timeout.h"
#include "util/workers.h"
#include "score_explain.h"
#include "profile/profile.h"
#include "query_optimizer.h"
#include "resp3.h"
#include "query_error_ffi.h"
#include "query_eval_ffi.h"
#include "info/global_stats.h"
#include "aggregate_debug.h"
#include "info/info_redis/block_client.h"
#include "info/info_redis/types/blocked_queries.h"
#include "info/info_redis/threads/current_thread.h"
#include "hybrid/hybrid_request.h"
#include "module.h"
#include "result_processor.h"
#include "profile/options.h"
#include "reply_empty.h"
#include "search_disk.h"
#include "search_disk_utils.h"
#include "iterators_ffi.h"
#include "vecsim/vec_sim_common.h"
#include "aggregate/aggregate_plan.h"
#include "config.h"
#include "internal_resp_schema.h"
#include "doc_table.h"
#include "inverted_index.h"
#include "query.h"
#include "query_error.h"
#include "query_flags.h"
#include "reply.h"
#include "result_processor_ffi.h"
#include "rlookup.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "rs_wall_clock.h"
#include "rules.h"
#include "search_disk_types.h"
#include "search_options.h"
#include "search_result.h"
#include "search_result_rs.h"
#include "spec.h"
#include "thpool/thpool.h"
#include "util/arr/arr.h"
#include "util/references.h"

// A cursor reply is [results, cursor id].
#define RESULTS_WITH_CURSOR_REPLY_LEN 2

// Multi threading data structure for background query execution.
// This context is created on the main thread and passed to the background worker.
typedef struct {
  AREQ *req;  // Borrowed; the cycle owns the request (see QueryRequest).
  RedisModuleBlockedClient *blockedClient;
  WeakRef spec_ref;
} blockedClientReqCtx;

static void runCursor(RedisModule_Reply *reply, Cursor *cursor, size_t num);
static int prepareExecutionPlan(AREQ *req, QueryError *status);
static int QueryReplyCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);

/**
 * Get the sorting key of the result. This will be the sorting key of the last
 * RLookup registry. Returns NULL if there is no sorting key
 */
static const RSValue *getReplyKey(const RLookupKey *kk, const SearchResult *r) {
  RSSortingVectorSlice sv = RLookupRow_GetSortingVector(SearchResult_GetRowData(r));
  if ((RLookupKey_GetFlags(kk) & RLOOKUP_F_SVSRC) && (sv.len > RLookupKey_GetSvIdx(kk))) {
    return sv.values[RLookupKey_GetSvIdx(kk)];
  } else {
    return RLookupRow_Get(kk, SearchResult_GetRowData(r));
  }
}



// Serialize a double by prepending "#" to the number, so the coordinator/client
// can tell it's a double and not just a numeric string value.
static void reply_sortable_number(RedisModule_Reply *reply, double d) {
  char buf[32];
  int len = snprintf(buf, sizeof(buf), "#%.17g", d);
  // "#" + %.17g is at most 26 bytes; a truncating snprintf would return the
  // untruncated length and over-read below.
  RS_LOG_ASSERT(len > 0 && len < (int)sizeof(buf), "sortable number overflowed its buffer");
  RedisModule_Reply_StringBuffer(reply, buf, len);
}

static void reeval_key(RedisModule_Reply *reply, const RSValue *key) {
  if (!key) {
    RedisModule_Reply_Null(reply);
    return;
  }
  if (RSValue_IsReference(key)) {
    key = RSValue_Dereference(key);
  } else if (RSValue_IsTrio(key)) {
    key = RSValue_Trio_GetLeft(key);
  }

  const char *s = NULL;
  size_t n = 0;
  switch (RSValue_Type(key)) {
    case RSValueType_Number:
      reply_sortable_number(reply, RSValue_Number_Get(key));
      return;
    case RSValueType_String: {
      uint32_t sn = 0;
      s = RSValue_String_Get(key, &sn);
      n = sn;
      break;
    }
    case RSValueType_RedisString:
      s = RedisModule_StringPtrLen(RSValue_RedisString_Get(key), &n);
      break;
    case RSValueType_Null:
    case RSValueType_Undef:
    case RSValueType_Array:
    case RSValueType_Map:
    case RSValueType_Reference:
    case RSValueType_Trio:
      break;
  }
  if (!s) {
    RedisModule_Reply_Null(reply);
    return;
  }

  // Serialize a string by prepending "$" to it, assembled length-aware so
  // embedded NUL bytes survive the round trip.
  RedisModule_Reply_PrefixedStringBuffer(reply, '$', s, n);
}

typedef struct {
  arrayof(const RLookupKey *) keys;
  uint32_t lookupWidth;
  char *presence;  // ASCII mask sent directly as a RESP string for sparse rows.
} RespSchema;

static void respSchemaRefresh(RespSchema *schema, const AREQ *req, const RLookup *lookup) {
  RLookupIterator iterator = RLookup_Iter(lookup);
  uint32_t width = iterator.remaining;
  RS_LOG_ASSERT(width >= schema->lookupWidth, "Internal RESP schema lookup must only append keys");
  if (schema->keys && schema->lookupWidth == width) return;
  if (!schema->keys) schema->keys = array_new(const RLookupKey *, width);
  if (!(AREQ_RequestFlags(req) & QEXEC_F_SEND_NOFIELDS)) {
    uint32_t required = req->outFields.explicitReturn ? RLOOKUP_F_EXPLICITRETURN : 0;
    // Runtime LOAD * only appends lookup keys. Existing positions must stay stable
    // because rows already emitted in this chunk refer to their schema prefix.
    if (schema->lookupWidth) iterator.current += schema->lookupWidth;
    iterator.remaining -= schema->lookupWidth;
    const RLookupKey *key;
    while (RLookupIterator_Next(&iterator, &key)) {
      uint32_t flags = RLookupKey_GetFlags(key);
      if ((flags & RLOOKUP_F_HIDDEN) || (flags & required) != required) continue;
      array_append(schema->keys, key);
    }
  }
  schema->lookupWidth = width;
  schema->presence = rm_realloc(schema->presence, array_len(schema->keys) + 1);
}

static void serializeSchemaResult(AREQ *req, RedisModule_Reply *reply, const SearchResult *r,
                                  const cachedVars *cv, RespSchema *schema) {
  respSchemaRefresh(schema, req, cv->lastLookup);
  size_t width = array_len(schema->keys), present = 0, extent = 0;
  const RLookupRow *row = SearchResult_GetRowData(r);
  for (size_t i = 0; i < width; ++i) {
    bool exists = RLookupRow_Get(schema->keys[i], row) != NULL;
    schema->presence[i] = exists ? '1' : '0';
    if (exists) {
      ++present;
      extent = i + 1;
    }
  }
  RedisModule_Reply_ArrayWithLen(reply, 2);
  // A dense prefix needs no mask: the value count identifies its columns in the final schema.
  if (present == extent)
    RedisModule_Reply_Null(reply);
  else
    RedisModule_Reply_StringBuffer(reply, schema->presence, extent);
  RedisModule_Reply_ArrayWithLen(reply, present);
  SendReplyFlags flags = (AREQ_RequestFlags(req) & QEXEC_F_TYPED) ? SENDREPLY_FLAG_TYPED : 0;
  flags |= (AREQ_RequestFlags(req) & QEXEC_FORMAT_EXPAND) ? SENDREPLY_FLAG_EXPAND : 0;
  for (size_t i = 0; i < extent; ++i) {
    if (schema->presence[i] == '1') {
      RedisModule_Reply_RowValue(reply, RLookupRow_Get(schema->keys[i], row), flags,
                                 AREQ_SearchCtx(req)->apiVersion);
    }
  }
}

static void finishRespSchema(AREQ *req, RedisModule_Reply *reply, const cachedVars *cv,
                             RespSchema *schema) {
  if (!req->internalRespSchema) return;
  RedisModule_Reply_ArrayEnd(reply);  // rows
  // Streaming LOAD * can discover columns in later rows, so send the completed schema last.
  respSchemaRefresh(schema, req, cv->lastLookup);
  RedisModule_Reply_ArrayWithLen(reply, array_len(schema->keys));
  for (size_t i = 0; i < array_len(schema->keys); ++i) {
    const RLookupKey *key = schema->keys[i];
    RedisModule_Reply_StringBuffer(reply, RLookupKey_GetName(key), RLookupKey_GetNameLen(key));
  }
  array_free(schema->keys);
  rm_free(schema->presence);
}

static void serializeLegacyResult(AREQ *req, RedisModule_Reply *reply, const SearchResult *r,
                                  const cachedVars *cv) {
  const uint32_t options = AREQ_RequestFlags(req);
  const RSDocumentMetadata *dmd = SearchResult_GetDocumentMetadata(r);
  bool has_map = RedisModule_IsRESP3(reply);
  // Sortkey is the first required field; when it was already sent, the remaining ones go in their own map.
  const size_t requiredFieldsFrom = options & QEXEC_F_SEND_SORTKEYS ? 1 : 0;
  const size_t requiredFieldsCount = options & QEXEC_F_REQUIRED_FIELDS ? array_len(req->requiredFields) : 0;
  const bool need_map = has_map && requiredFieldsFrom < requiredFieldsCount;

  if ((options & QEXEC_F_IS_SEARCH) && !dmd) {
    // Empty results should not be serialized! We already crashed in development env. In production,
    // log and skip the row -- before opening its map, so the reply stays well-formed.
    RS_LOG_ASSERT(dmd, "Document metadata NULL in result serialization.");
    RedisModule_Log(AREQ_SearchCtx(req)->redisCtx, "warning", "Document metadata NULL in result serialization.");
    return;
  }

  if (has_map) {
    // One entry per section below, plus the trailing "values" placeholder.
    const uint32_t oneEntryEach = QEXEC_F_IS_SEARCH | QEXEC_F_SEND_SCORES | QEXEC_F_SENDRAWIDS | QEXEC_F_SEND_PAYLOADS | QEXEC_F_SEND_SORTKEYS;
    const size_t entries = __builtin_popcount(options & oneEntryEach) + (size_t)need_map + !(options & QEXEC_F_SEND_NOFIELDS) + 1;
    RedisModule_Reply_MapWithLen(reply, entries);
  }

  if (options & QEXEC_F_IS_SEARCH) {
    size_t n;
    const char *s = DMD_KeyPtrLen(dmd, &n);
    if (has_map) {
      RedisModule_ReplyKV_StringBuffer(reply, "id", s, n);
    } else {
      RedisModule_Reply_StringBuffer(reply, s, n);
    }
  }

  if (options & QEXEC_F_SEND_SCORES) {
    if (has_map) {
      RedisModule_Reply_SimpleString(reply, "score");
    }
    if (!(options & QEXEC_F_SEND_SCOREEXPLAIN)) {
      RedisModule_Reply_Double(reply, SearchResult_GetScore(r));
    } else {
      RedisModule_Reply_ArrayWithLen(reply, SCORE_WITH_EXPLAIN_REPLY_LEN);
      RedisModule_Reply_Double(reply, SearchResult_GetScore(r));
      SEReply(reply, SearchResult_GetScoreExplain(r));
    }
  }

  if (options & QEXEC_F_SENDRAWIDS) {
    if (has_map) {
      RedisModule_ReplyKV_LongLong(reply, "id", SearchResult_GetDocId(r));
    } else {
      RedisModule_Reply_LongLong(reply, SearchResult_GetDocId(r));
    }
  }

  if (options & QEXEC_F_SEND_PAYLOADS) {
    if (has_map) {
      RedisModule_Reply_SimpleString(reply, "payload");
    }
    if (dmd && hasPayload(dmd->flags)) {
      RedisModule_Reply_StringBuffer(reply, dmd->payload->data, dmd->payload->len);
    } else {
      RedisModule_Reply_Null(reply);
    }
  }

  // Coordinator only - sortkey will be sent on the required fields.
  // Non Coordinator modes will require this condition.
  if ((options & QEXEC_F_SEND_SORTKEYS)) {
    if (has_map) {
      RedisModule_Reply_SimpleString(reply, "sortkey");
    }
    const RSValue *sortkey = NULL;
    if (cv->lastAstp && cv->lastAstp->sortkeysLK) {
      const RLookupKey *kk = cv->lastAstp->sortkeysLK[0];
      sortkey = getReplyKey(kk, r);
    }
    reeval_key(reply, sortkey);
  }

  // Coordinator only - handle required fields for coordinator request
  if (options & QEXEC_F_REQUIRED_FIELDS) {
    size_t currentField = requiredFieldsFrom;
    if (need_map) {
      RedisModule_ReplyKV_MapWithLen(reply, "required_fields", requiredFieldsCount - currentField); // >required_fields
    }
    for(; currentField < requiredFieldsCount; currentField++) {
      RequiredField *field = &req->requiredFields[currentField];
      if (!field->key) {
        // A name can be unresolvable for early rows and resolve later (loading
        // documents may create keys), so NULL entries are retried per row.
        field->key = RLookup_GetKey_Read(cv->lastLookup, field->name, RLOOKUP_F_NOFLAGS);
      }
      const RLookupKey *rlk = field->key;
      const RSValue *v = rlk ? getReplyKey(rlk, r) : NULL;
      if (RSValue_IsTrio(v)) {
        // For duo value, we use the left value here (not the right value)
        v = RSValue_Trio_GetLeft(v);
      }
      if (need_map) {
        RedisModule_Reply_CString(reply, field->name); // key name
      }
      if (rlk && (RLookupKey_GetFlags(rlk) & RLOOKUP_F_NUMERIC) && v && !RSValue_IsNumber(v) && !RSValue_IsNull(v)) {
        // A numeric field whose row value is not a number (e.g. loaded as a
        // string): coerce and serialize the double directly, with no scratch
        // RSValue.
        double d = 0.0;
        RSValue_ToNumber(v, &d);
        reply_sortable_number(reply, d);
      } else {
        reeval_key(reply, v);
      }
    }
  }

  if (!(options & QEXEC_F_SEND_NOFIELDS)) {
    const RLookup *lk = cv->lastLookup;
    if (has_map) {
      RedisModule_Reply_SimpleString(reply, "extra_attributes");
    }

    // Expired rows never get here: the loaders drop them (see loaderResultIsEmittable), which is what lets
    // the field map be declared. One that slipped through would serialize as an empty map, not a stray null.
    RS_ASSERT(!(SearchResult_GetFlags(r) & Result_ExpiredDoc));
    // Excludes hidden fields and fields not included in RETURN. The schema
    // rule's special fields (score/language/payload) are hidden from
    // creation (see the spec cache's rule names), so this path never touches
    // the spec — it may already be gone by reply time.
    uint32_t requiredFlags = (req->outFields.explicitReturn ? RLOOKUP_F_EXPLICITRETURN : 0);
    SendReplyFlags flags = (options & QEXEC_F_TYPED) ? SENDREPLY_FLAG_TYPED : 0;
    flags |= (options & QEXEC_FORMAT_EXPAND) ? SENDREPLY_FLAG_EXPAND : 0;

    const RLookupRow *rowData = SearchResult_GetRowData(r);
    RedisModule_Reply_MapWithLen(reply, RedisModule_Reply_RLookupRowLen(lk, rowData, requiredFlags, RLOOKUP_F_HIDDEN));
    RedisModule_Reply_RLookupRow(reply, lk, rowData, requiredFlags, RLOOKUP_F_HIDDEN, flags, AREQ_SearchCtx(req)->apiVersion);
  }

  if (has_map) {
    // placeholder for fields_values. (possible optimization)
    RedisModule_Reply_SimpleString(reply, "values");
    RedisModule_Reply_EmptyArray(reply);
  }
}

static void serializeResult(AREQ *req, RedisModule_Reply *reply, const SearchResult *r,
                            const cachedVars *cv, RespSchema *schema) {
  if (req->internalRespSchema)
    serializeSchemaResult(req, reply, r, cv, schema);
  else
    serializeLegacyResult(req, reply, r, cv);

#ifdef ENABLE_ASSERT
  if (req->encodeReplyInBackground) {
    // Pause after a row is encoded; signaling disarms the hook for later rows.
    SyncPoint_Wait(IsCoordinator(req) ? SYNC_POINT_DURING_COORD_BACKGROUND_REPLY_ENCODE
                                      : SYNC_POINT_DURING_BACKGROUND_REPLY_ENCODE);
  }
#endif
}

#ifdef ENABLE_ASSERT
// SyncPoint stop predicate: break out of a sync-point wait when the AREQ has
// been marked as timed out by the main-thread timeout callback.
bool areq_timed_out(void *arg) {
  AREQ *req = arg;
  return QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits);
}

// SyncPoint stop predicate: break out of a sync-point wait when a writer is
// parked on a spec rwlock. Used by MOD-15364 tests to release the BG worker
// from the cleanup sync point without driving the main thread, since the main
// thread is the one blocked on the writer's `pthread_rwlock_wrlock`.
static bool areq_timeout_or_pending_spec_writers(void *arg) {
  AREQ *req = arg;
  return QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits) ||
         PendingSpecWriters_Get() > 0;
}


// Helper function to pause before/after store results (for testing timeout during store).
// The pause is gated by the global StoreResultsDebugCtx scope: INTERNAL_ONLY skips
// non-internal (user-facing) AREQs, NON_INTERNAL_ONLY skips internal (coordinator-
// dispatched) AREQs, and the default (BOTH) applies to all.
static inline void debugPauseStoreResults(AREQ *req, bool before) {
  bool enabled = before ? StoreResultsDebugCtx_IsPauseBeforeEnabled()
                        : StoreResultsDebugCtx_IsPauseAfterEnabled();
  if (!enabled) return;
  StoreResultsScope scope = StoreResultsDebugCtx_GetScope();
  bool is_internal = IsInternal(req);
  if (scope == STORE_RESULTS_SCOPE_INTERNAL_ONLY     && !is_internal) return;
  if (scope == STORE_RESULTS_SCOPE_NON_INTERNAL_ONLY &&  is_internal) return;
  StoreResultsDebugCtx_SetPause(true);
  while (StoreResultsDebugCtx_IsPaused()) {
    // Check if timed out - break to avoid deadlock with timeout callback
    if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
      StoreResultsDebugCtx_SetPause(false);
      break;
    }
    usleep(1000);  // Spin-wait with 1ms sleep
  }
}
#else
// Compiler eliminates the function completely in release builds - zero overhead
static inline void debugPauseStoreResults(AREQ *req, bool before) {
  UNUSED(req);
  UNUSED(before);
}
#endif
static int applyOomStop(AREQ *req, int rc) {
  QueryError *err = AREQ_QueryProcessingCtx(req)->err;
  // A buffering stage that kept its rows past an OOM stop may hold enough of them to fill the
  // reply's limit or a pager's, so the reply ends without reading the stop's RS_RESULT_STOPPED.
  // When no later cursor read reports the stop, the reply is cut.
  const bool lastReply =
      rc == RS_RESULT_EOF || (rc == RS_RESULT_OK && !(AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR));
  // A blocked-client timeout that fired in the meantime owns the reply, as in ApplyOomStop.
  if (lastReply && req->base.reqConfig.oomPolicy != OomPolicy_Fail &&
      AREQ_QueryProcessingCtx(req)->oomCut &&
      !QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    QueryError_SetQueryOOMWarning(err);
  }
  return ApplyOomStop(&req->base.limits, req->base.reqConfig.oomPolicy, err, rc);
}

static void startPipeline(AREQ *req, ResultProcessor *rp, SearchResult ***results, SearchResult *r, int *rc) {
  CommonPipelineCtx ctx = {
    .limits = &req->base.limits,
    .oomPolicy = req->base.reqConfig.oomPolicy,
    .areq = req,
  };

#ifdef ENABLE_ASSERT
  // Sync point (debug): pause before the TryClaim race
  SyncPoint_WaitUntil(SYNC_POINT_BEFORE_AGGREGATE_RESULTS_CLAIM, areq_timeout_or_pending_spec_writers, req);
#endif

  if (AREQ_RequiresThreadsSyncResults(req)) {
    if (!AREQ_TryClaimAggregateResults(req)) {
      // The RETURN_STRICT timeout callback claimed the sync phase first and
      // already owns the reply. The caller must skip stored-result handling and
      // clean up the cursor in runCursor.
      req->base.async.aggregateResultsClaimLost = true;
      *rc = RS_RESULT_STOPPED;
      return;
    }
    if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
      // We claimed the sync phase, but timeout was already signaled. Store a
      // timed-out cursor-shaped reply and wake the timeout callback.
      *rc = RS_RESULT_STOPPED;
      return;
    }
    // We own the production phase: link the sync context into the safe loaders so
    // they perform the GIL deadlock-avoidance handshake with the timeout callback.
    RPSafeLoader_SetSyncCtx(AREQ_QueryProcessingCtx(req), &req->base);
  }

  startPipelineCommon(&ctx, rp, results, r, rc);
  *rc = applyOomStop(req, *rc);

  // Pipeline done without timing out; advance the marker so a timeout from here on
  // is attributed to the REPLY stage.
  if (*rc != RS_RESULT_STOPPED) {
    AREQ_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_REPLY);
  }

  // Refresh the background-scan-OOM capture now that the pipeline has drained:
  // the reply path reads only the capture (it may run after the last strong
  // spec reference is gone), so this is its freshest legal read.
  RedisSearchCtx *sctx = AREQ_SearchCtx(req);
  if (sctx->spec) {
    AREQ_QueryProcessingCtx(req)->bgScanOOM |=
        RS_AtomicBoolLoadRelaxed(&sctx->spec->scan_failed_OOM);
  }
}


/**
 * Store pipeline results for reply_callback path.
 * Called after startPipeline when serialization is deferred to reply_callback.
 * Stores results in req->base.reply so serializeAndReplyResults can be called
 * from the reply_callback on the main thread.
 *
 * @param req The aggregate request
 * @param results Pipeline results (ownership transferred to req->base.reply)
 * @param rc Pipeline return code
 * @param cv Cached variables for result serialization
 * @param limit Original limit passed to sendChunk (for RESP2 resultsLen calculation)
 */
static void AREQ_StoreResults(AREQ *req, SearchResult **results, int rc, cachedVars cv, size_t limit) {
  req->base.reply.results = results;
  req->base.reply.rc = rc;
  req->base.reply.cv = cv;
  req->base.reply.limit = limit;
  req->base.reply.hasStoredResults = true;
}

/**
 * Serializes and frees the buffered `results`. Returns true when memory pressure cut the replay
 * short; the caller must then end a cursor, which would otherwise resume past the rows left out.
 */
static bool populateReplyWithResults(RedisModule_Reply *reply, SearchResult **results, AREQ *req,
                                     cachedVars *cv, RespSchema *schema) {
  bool stopped = false;
  array_foreach(results, res, {
    stopped = stopped || StoredResults_ShouldStop(&req->base.limits, req->base.reqConfig.oomPolicy,
                                                  AREQ_QueryProcessingCtx(req)->err);
    if (!stopped) {
      serializeResult(req, reply, res, cv, schema);
    }
    SearchResult_Destroy(res);
    rm_free(res);
  });
  array_free(results);
  return stopped;
}

static void finishSendChunk(AREQ *req, SearchResult **results, SearchResult *r, bool cursor_done) {
  if (results) {
    destroyResults(results);
  } else if (r) {
    // r can be NULL in the reply_callback path when AREQ_StoreResults is called
    SearchResult_Destroy(r);
  }

  if (cursor_done) {
    req->stateflags |= QEXEC_S_ITERDONE;
  }

  rs_wall_clock_ns_t duration = rs_wall_clock_elapsed_ns(&req->profileClocks.initClock);
  // Accumulate profile time for intermediate cursor reads (final read is added in Profile_Print)
  if (IsProfile(req) && !cursor_done && (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR)) {
    req->profileClocks.profileTotalTime += duration;
  }

  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
  if (QueryError_IsOk(qctx->err) || hasTimeoutError(qctx->err)) {
    TotalGlobalStats_CountQuery(AREQ_RequestFlags(req), duration);
  }

  // Reset the total results length. WITHCOUNT preserves it across cursor
  // reads — the value is the shard-summed total set once at Phase B start,
  // not a per-chunk count, so every FT.CURSOR READ must keep reporting it.
  if (!HasWithCount(req)) {
    qctx->totalResults = 0;
  } else {
    // totalResults survives this reset (WITHCOUNT); fold the dropped rows into it
    // permanently so later cursor reads stay corrected.
    qctx->totalResults = QITR_ReportedTotal(qctx);
  }
  qctx->skippedResults = 0;
  // The slot lives for the request, so warnings must go too or the next cursor read re-emits them
  // (and re-counts them in the warning metrics). TODO(MOD-18840): some warnings are query-scoped
  // (max prefix expansions is raised once, when the iterator tree is built) and could deliberately
  // be kept across cursor reads, the way QEXEC_S_MAX_TIMEOUT_CAPPED is; others (timeouts, shard
  // OOM) are per chunk and must not be.
  QueryError_ClearError(qctx->err);
  QueryError_ClearWarnings(qctx->err);
}

/**
 * State for chunk serialization, shared by RESP2 and RESP3 implementations.
 */
typedef struct {
  SearchResult **results;   // Aggregated results (for ON_TIMEOUT FAIL policy)
  SearchResult *r;          // Current result being processed
  bool cursor_done;         // Whether the cursor is done
} ChunkSerializeState;

/* Record this request's blocked-client timeout into the per-stage breakdown, at
 * the stage its execution-phase marker had reached when the deadline fired. Must be
 * called exactly once per blocked-client timeout callback, right after
 * QueryRequestLimits_MarkTimedOut (which freezes the marker). The breakdown
 * counts timeout callback invocations and is independent of the aggregate
 * error/warning counters
 * (which count user-visible timeout replies, including non-blocked-client ones). */
static inline void recordAREQTimeoutStage(AREQ *req, bool isError) {
  QueryTimeoutStageStats_Record(AREQ_ExecutionStage(req), isError, !IsInternal(req));
}

/**
 * Handles error/timeout checking and sends error reply if needed.
 * Returns true if an error was sent (caller should skip to cleanup).
 * Shared by both RESP2 and RESP3 implementations.
 */
static bool handleSendChunkError(AREQ *req, RedisModule_Reply *reply,
  QueryProcessingCtx *qctx, int rc) {
#ifdef ENABLE_ASSERT
  if (req->encodeReplyInBackground) {
    SyncPoint_Wait(IsCoordinator(req) ? SYNC_POINT_BEFORE_COORD_BACKGROUND_REPLY_ENCODE
                                      : SYNC_POINT_BEFORE_BACKGROUND_REPLY_ENCODE);
  }
#endif
  // The timeout callback already counted errors for discarded background replies.
  const bool countError = !(req->encodeReplyInBackground &&
                            QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits));
  if (ShouldReplyWithError(QueryError_GetCode(qctx->err), req->base.limits.timeout.config.timeoutPolicy, IsProfile(req))) {
    if (countError) {
      QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(qctx->err), 1, !IsInternal(req));
    }
    RedisModule_Reply_Error(reply, QueryError_GetUserError(qctx->err));
    return true;
  } else if (ShouldReplyWithTimeoutError(rc, req->base.limits.timeout.config.timeoutPolicy, IsProfile(req))) {
    if (countError) {
      QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_TIMED_OUT, 1, !IsInternal(req));
    }
    ReplyWithTimeoutError(reply);
    return true;
  }
  return false;
}

static int replyForPreExecutionTimeout(RedisModuleCtx *ctx, RedisModuleString **argv,
                                       int argc, ProfileOptions profileOptions, QueryError *status) {
  const bool isInternal = RedisModule_StringPtrLen(argv[0], NULL)[0] == '_';
  const bool isProfile = profileOptions & EXEC_WITH_PROFILE;
  const RSTimeoutPolicy timeoutPolicy = RSGlobalConfig.timeoutConfigParams.timeoutPolicy;
  const bool shouldReplyWithError =
      ShouldReplyWithTimeoutError(RS_RESULT_STOPPED, timeoutPolicy, isProfile);

  if (shouldReplyWithError) {
    QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_TIMED_OUT, 1, !isInternal);
    QueryError_SetCode(status, QUERY_ERROR_CODE_TIMED_OUT);
    return QueryError_ReplyAndClear(ctx, status);
  }

  return single_shard_common_query_reply_empty(ctx, argv, argc, profileOptions,
                                               QUERY_ERROR_CODE_TIMED_OUT);
}

/**
 * Updates the optimizer and opens the reply wrappers and the results array.
 */
static void prepareSendChunkReply_Resp2(AREQ *req, RedisModule_Reply *reply,
                                        QueryProcessingCtx *qctx) {
  if (IsOptimized(req)) {
    QOptimizer_UpdateTotalResults(req);
  }

  // Upon `FT.PROFILE` commands, embed the response inside another map
  if (IsProfile(req)) {
    Profile_PrepareMapForReply(reply);
  } else if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
    RedisModule_Reply_ArrayWithLen(reply, RESULTS_WITH_CURSOR_REPLY_LEN);
  }

  RedisModule_Reply_Array(reply);
  if (req->internalRespSchema) {
    RedisModule_Reply_CString(reply, INTERNAL_RESP_SCHEMA_TAG);
    RedisModule_Reply_Array(reply);
  }
  // Report matches minus rows the loader dropped (deleted/re-indexed mid-load).
  RedisModule_Reply_LongLong(reply,
      QITR_ReportedTotal(qctx));
}

// A shard's FT.HYBRID counts a memory stop once per subquery: in the reply that hands out its
// cursors, or, when the stop first happens while a cursor is read, in that read. Later reads of the
// cursor report the same stop again.
static inline bool shouldCountOomWarning(AREQ *req) {
  if (!IsInternal(req) || !(IsHybridSearchSubquery(req) || IsHybridVectorSubquery(req))) {
    return true;
  }
  if (req->stateflags & QEXEC_S_OOM_WARNING_COUNTED) {
    return false;
  }
  req->stateflags |= QEXEC_S_OOM_WARNING_COUNTED;
  return true;
}

/**
 * Tracks warnings in global statistics and profile context.
 */
static void trackWarnings_Resp2(AREQ *req, QueryProcessingCtx *qctx, int rc) {
  // The shard-timed-out flag is set by the coord-side RPNet when a shard reply
  // carries a TIMEDOUT warning; the coord pipeline keeps draining other shards
  // and rc stays !=TIMEDOUT, so the flag is the only path through which the
  // user-visible TIMEOUT warning is surfaced in that case.
  bool has_timedout = (rc == RS_RESULT_STOPPED) || hasTimeoutError(qctx->err)
                      || (req->stateflags & QEXEC_S_SHARD_TIMED_OUT_WARNING);
  if (has_timedout) {
    QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_TIMED_OUT, 1, !IsInternal(req));
    ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_TIMEOUT);
  }
  if (QueryError_HasQueryOOMWarning(qctx->err)) {
    if (shouldCountOomWarning(req)) {
      QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_OUT_OF_MEMORY_COORD, 1, !IsInternal(req));
    }
    ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_QUERY_OOM);
  }
  if (QueryError_HasReachedMaxPrefixExpansionsWarning(qctx->err)) {
    QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_REACHED_MAX_PREFIX_EXPANSIONS, 1, !IsInternal(req));
    ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_MAX_PREFIX_EXPANSIONS);
  }
  if (req->stateflags & QEXEC_S_ASM_TRIMMING_DELAY_TIMEOUT) {
    QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_ASM_INACCURATE_RESULTS, 1, !IsInternal(req));
    ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_ASM_INACCURATE_RESULTS);
  }

  if (qctx->bgScanOOM) {
    ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_BG_SCAN_OOM);
  }
}

/**
 * Finishes chunk reply by handling cursor ID and profile info.
 */
static void finishSendChunkReply_Resp2(AREQ *req, RedisModule_Reply *reply, bool cursor_done) {
  if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
    if (cursor_done) {
      RedisModule_Reply_LongLong(reply, 0);
      if (IsProfile(req)) {
        req->profile(reply, req);
      }
    } else {
      RedisModule_Reply_LongLong(reply, req->base.cursorInfo.id);
      if (IsProfile(req)) {
        // If the cursor is still alive, don't print profile info to save bandwidth
        RedisModule_Reply_Null(reply);
      }
    }
    // The plain cursor wrapper is declared and closes with the cursor id; only the profile array is postponed.
    if (IsProfile(req)) {
      RedisModule_Reply_ArrayEnd(reply);
    }
  } else if (IsProfile(req)) {
    req->profile(reply, req);
    RedisModule_Reply_ArrayEnd(reply);
  }
}

static bool shouldSetCursorDone(AREQ *req, int rc) {
  if ((req->stateflags & QEXEC_S_SHARD_TIMED_OUT_WARNING) &&
      req->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_ReturnStrict) {
    return true;
  }

  if (rc == RS_RESULT_OK) {
    return false;
  }

  if (rc == RS_RESULT_STOPPED) {
    switch (req->base.limits.timeout.config.timeoutPolicy) {
      case TimeoutPolicy_Return:
        // A memory stop ends the request even when its outcome is reported as a timeout.
        return QueryRequestLimits_IsMemoryStopped(&req->base.limits);
      case TimeoutPolicy_ReturnStrict:
      case TimeoutPolicy_Fail:
        return true;
    }
  }

  return true;
}

/**
 * Under ON_OOM FAIL a memory stop before replaying buffered rows is the reply's error, so it is
 * checked before the header. A timeout that stopped the pipeline or fired a blocked-client
 * callback owns the reply, so it is not second-guessed here.
 */
static void stopBeforeReply(AREQ *req, QueryProcessingCtx *qctx, const ChunkSerializeState *state,
                            int rc) {
  if (state->results != NULL && !(AREQ_RequestFlags(req) & QEXEC_F_NOROWS) &&
      (rc == RS_RESULT_OK || rc == RS_RESULT_EOF) && !QueryError_HasError(qctx->err)) {
    StoredResults_StopBeforeReply(&req->base.limits, req->base.reqConfig.oomPolicy, qctx->err);
  }
}

/**
 * Serializes results and handles the main reply logic for RESP2.
 * Returns the final rc value and updates state accordingly.
 */
static int serializeAndReplyResults_Resp2(AREQ *req, RedisModule_Reply *reply, ResultProcessor *rp,
  QueryProcessingCtx *qctx, int rc, size_t limit, cachedVars *cv, ChunkSerializeState *state) {

    stopBeforeReply(req, qctx, state, rc);

    // If an error occurred, or a timeout in strict mode - return a simple error
    if (handleSendChunkError(req, reply, qctx, rc)) {
      state->cursor_done = true;
      return rc;
    }

    RespSchema schema = {0};
    prepareSendChunkReply_Resp2(req, reply, qctx);

    // Once we get here, we want to return the results we got from the pipeline (with no error).
    // Rows buffered before a timeout (see startPipelineCommon) are replied, not dropped: under
    // RETURN_STRICT, and on a timeout under RETURN.
    const RSTimeoutPolicy policy_2 = req->base.limits.timeout.config.timeoutPolicy;
    const bool buffered_2 =
        state->results != NULL && (policy_2 == TimeoutPolicy_ReturnStrict ||
                                   (policy_2 == TimeoutPolicy_Return && rc == RS_RESULT_STOPPED));
    if (AREQ_RequestFlags(req) & QEXEC_F_NOROWS ||
        (!buffered_2 && rc != RS_RESULT_OK && rc != RS_RESULT_EOF)) {
      goto done_2;
    }

    // Results buffered by startPipelineCommon
    if (state->results != NULL) {
      state->cursor_done |= populateReplyWithResults(reply, state->results, req, cv, &schema);
      state->results = NULL;
      goto done_2;
    }

    if (rp->parent->resultLimit && rc == RS_RESULT_OK) {
      serializeResult(req, reply, state->r, cv, &schema);
      SearchResult_Clear(state->r);
    } else {
      goto done_2;
    }

    while (--rp->parent->resultLimit && !PipelineRead_ShouldStop(rp->parent, &rc) &&
           (rc = rp->Next(rp, state->r)) == RS_RESULT_OK) {
      serializeResult(req, reply, state->r, cv, &schema);
      SearchResult_Clear(state->r);
    }

done_2:
    // A stop for OOM in the reply loop keeps the rows already serialized.
    rc = applyOomStop(req, rc);
    finishRespSchema(req, reply, cv, &schema);
    RedisModule_Reply_ArrayEnd(reply);    // </results>

    state->cursor_done = state->cursor_done || shouldSetCursorDone(req, rc);

    trackWarnings_Resp2(req, qctx, rc);
    finishSendChunkReply_Resp2(req, reply, state->cursor_done);

    return rc;
}

/* Reply-callback mode: hand the cycle's results to the main thread instead of
 * serializing them into `reply` (or forfeit them to a lost strict claim).
 * The ctx loan is returned before the results are stored and signaled: the
 * strict timeout callback may serialize them on the main thread the moment it
 * wakes, and must not observe this cycle's dying ctx through sctx->redisCtx.
 * The pipeline is done with the ctx once it reaches here. */
static void storeResultsForReplyCallback(AREQ *req, SearchResult *r, SearchResult **results,
                                         int rc, cachedVars cv, size_t limit) {
  if (!req->base.async.aggregateResultsClaimLost) {
    AREQ_SearchCtx(req)->redisCtx = NULL;
    debugPauseStoreResults(req, true);  // pause before
    AREQ_StoreResults(req, results, rc, cv, limit);
    debugPauseStoreResults(req, false); // pause after

    // Signal completion for main-thread timeout
    if (AREQ_RequiresThreadsSyncResults(req)) {
      AREQ_SignalAggregateResultsComplete(req);
    }
  }
  SearchResult_Destroy(r);
}

/**
 * Sends a chunk of <n> rows in the resp2 format
 */
static void sendChunk_Resp2(AREQ *req, RedisModule_Reply *reply, size_t limit,
  cachedVars cv) {
    SearchResult r = SearchResult_New();
    int rc = RS_RESULT_EOF;
    QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
    ResultProcessor *rp = qctx->endProc;

    ChunkSerializeState state = {
      .results = NULL,
      .r = NULL,
      .cursor_done = false
    };

    startPipeline(req, rp, &state.results, &r, &rc);

    if (QueryRequest_UsesReplyCallback(&req->base)) {
      storeResultsForReplyCallback(req, &r, state.results, rc, cv, limit);
      return;
    }

    state.r = &r;

    rc = serializeAndReplyResults_Resp2(req, reply, rp, qctx, rc, limit, &cv, &state);

    finishSendChunk(req, state.results, &r, state.cursor_done);
}

static void _replyWarnings(AREQ *req, RedisModule_Reply *reply, int rc) {
  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
  ProfilePrinterCtx *profileCtx = &req->profileCtx;
  RedisModule_ReplyKV_Array(reply, "warning"); // >warnings
  // bgScanOOM: set from shard replies on the coordinator (RPNet), captured from
  // the spec's scan_failed_OOM on shards while a strong reference is held. The
  // reply path must not read the spec — it may outlive the last strong ref.
  if (qctx->bgScanOOM) {
    RedisModule_Reply_SimpleString(reply, QUERY_WINDEXING_FAILURE);
    ProfileWarnings_Add(&profileCtx->warnings, PROFILE_WARNING_TYPE_BG_SCAN_OOM);
  }
  if (QueryError_HasQueryOOMWarning(qctx->err)) {
    if (shouldCountOomWarning(req)) {
      QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_OUT_OF_MEMORY_COORD, 1, !IsInternal(req));
    }
    // A shard stopped for OOM reports the shard wording, which the coordinator recognizes.
    RedisModule_Reply_SimpleString(reply, IsInternal(req) ? QUERY_WOOM_SHARD : QUERY_WOOM_COORD);
    ProfileWarnings_Add(&profileCtx->warnings, PROFILE_WARNING_TYPE_QUERY_OOM);
  }
  // The shard-timed-out flag is set by the coord-side RPNet when a shard reply
  // carries a TIMEDOUT warning; the coord pipeline keeps draining other shards
  // and rc stays !=TIMEDOUT, so the flag is the only path through which the
  // user-visible TIMEOUT warning is surfaced in that case. A timeout raised while the iterators
  // were built is carried by the status instead (AREQ_EmptyTreeOnBuildTimeout), as the RESP2
  // reply already reads it.
  if (rc == RS_RESULT_STOPPED || hasTimeoutError(qctx->err) ||
      (req->stateflags & QEXEC_S_SHARD_TIMED_OUT_WARNING)) {
    // Track warnings in global statistics
    QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_TIMED_OUT, 1, !IsInternal(req));
    RedisModule_Reply_SimpleString(reply, QueryWarning_Strwarning(QUERY_WARNING_CODE_TIMED_OUT));
    ProfileWarnings_Add(&profileCtx->warnings, PROFILE_WARNING_TYPE_TIMEOUT);
  } else if (rc == RS_RESULT_ERROR) {
    // Non-fatal error
    RS_LOG_ASSERT(!QueryError_IsOk(qctx->err),
                  "RS_RESULT_ERROR reached the warning path without a QueryError set");
    RedisModule_Reply_SimpleString(reply, QueryError_GetUserError(qctx->err));
  }
  if (QueryError_HasReachedMaxPrefixExpansionsWarning(qctx->err)) {
    QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_REACHED_MAX_PREFIX_EXPANSIONS, 1, !IsInternal(req));
    RedisModule_Reply_SimpleString(reply, QUERY_WMAXPREFIXEXPANSIONS);
    ProfileWarnings_Add(&profileCtx->warnings, PROFILE_WARNING_TYPE_MAX_PREFIX_EXPANSIONS);
  }
  if (req->stateflags & QEXEC_S_ASM_TRIMMING_DELAY_TIMEOUT) {
    QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_ASM_INACCURATE_RESULTS, 1, !IsInternal(req));
    RedisModule_Reply_SimpleString(reply, QUERY_ASM_INACCURATE_RESULTS);
    ProfileWarnings_Add(&profileCtx->warnings, PROFILE_WARNING_TYPE_ASM_INACCURATE_RESULTS);
  }
  if (req->stateflags & QEXEC_S_MAX_TIMEOUT_CAPPED) {
    RedisModule_Reply_SimpleString(reply, QueryWarning_Strwarning(QUERY_WARNING_CODE_MAX_TIMEOUT_CAPPED));
  }
  RedisModule_Reply_ArrayEnd(reply); // >warnings
}

/**
 * Prepares reply structure for RESP3 format.
 */
static void prepareSendChunkReply_Resp3(AREQ *req, RedisModule_Reply *reply) {
  if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
    RedisModule_Reply_ArrayWithLen(reply, RESULTS_WITH_CURSOR_REPLY_LEN);
  }

  RedisModule_Reply_Map(reply);

  if (IsProfile(req)) {
    Profile_PrepareMapForReply(reply);
  }

  if (IsOptimized(req)) {
    QOptimizer_UpdateTotalResults(req);
  }

  // <attributes>
  RedisModule_ReplyKV_Array(reply, "attributes");
  RedisModule_Reply_ArrayEnd(reply);

  // <format>
  if (AREQ_RequestFlags(req) & QEXEC_FORMAT_EXPAND) {
    RedisModule_ReplyKV_SimpleString(reply, "format", "EXPAND");
  } else {
    RedisModule_ReplyKV_SimpleString(reply, "format", "STRING");
  }

  // <results>
  RedisModule_ReplyKV_Array(reply, "results");
  if (req->internalRespSchema) {
    RedisModule_Reply_CString(reply, INTERNAL_RESP_SCHEMA_TAG);
    RedisModule_Reply_Array(reply);
  }
}

/**
 * Finishes chunk reply by handling cursor ID and profile info for RESP3.
 */
static void finishSendChunkReply_Resp3(AREQ *req, RedisModule_Reply *reply,
  QueryProcessingCtx *qctx, int rc, bool cursor_done) {
  RedisModule_Reply_ArrayEnd(reply); // >results

  // <total_results> - matches minus rows the loader dropped (deleted/re-indexed mid-load).
  RedisModule_ReplyKV_LongLong(reply, "total_results",
      QITR_ReportedTotal(qctx));

  // <error>
  _replyWarnings(req, reply, rc);

  bool has_timedout = (rc == RS_RESULT_STOPPED) || hasTimeoutError(qctx->err)
                      || (req->stateflags & QEXEC_S_SHARD_TIMED_OUT_WARNING);

  if (IsProfile(req)) {
    if (has_timedout) {
      ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_TIMEOUT);
    }
    RedisModule_Reply_MapEnd(reply); // >Results
    if (!(AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) || cursor_done) {
      req->profile(reply, req);
    }
  }

  RedisModule_Reply_MapEnd(reply);

  if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
    // Closes the declared [results, cursor id] wrapper.
    if (cursor_done) {
      RedisModule_Reply_LongLong(reply, 0);
    } else {
      RedisModule_Reply_LongLong(reply, req->base.cursorInfo.id);
    }
  }
}

/**
 * Serializes results and handles the main reply logic for RESP3.
 * Returns the final rc value and updates state accordingly.
 */
static int serializeAndReplyResults_Resp3(AREQ *req, RedisModule_Reply *reply, ResultProcessor *rp,
  QueryProcessingCtx *qctx, int rc, cachedVars *cv, ChunkSerializeState *state) {

    stopBeforeReply(req, qctx, state, rc);

    // If an error occurred, or a timeout in strict mode - return a simple error
    if (handleSendChunkError(req, reply, qctx, rc)) {
      state->cursor_done = true;
      return rc;
    }

    RespSchema schema = {0};
    prepareSendChunkReply_Resp3(req, reply);

    // Rows buffered before a timeout (see startPipelineCommon) are replied, not dropped: under
    // RETURN_STRICT, and on a timeout under RETURN.
    const RSTimeoutPolicy policy_3 = req->base.limits.timeout.config.timeoutPolicy;
    const bool buffered_3 =
        state->results != NULL && (policy_3 == TimeoutPolicy_ReturnStrict ||
                                   (policy_3 == TimeoutPolicy_Return && rc == RS_RESULT_STOPPED));
    if (AREQ_RequestFlags(req) & QEXEC_F_NOROWS ||
        (!buffered_3 && rc != RS_RESULT_OK && rc != RS_RESULT_EOF)) {
      goto done_3;
    }

    if (state->results != NULL) {
      state->cursor_done |= populateReplyWithResults(reply, state->results, req, cv, &schema);
      state->results = NULL;
    } else {
      if (rp->parent->resultLimit && rc == RS_RESULT_OK) {
        serializeResult(req, reply, state->r, cv, &schema);
      }

      SearchResult_Clear(state->r);
      if (rc != RS_RESULT_OK || !rp->parent->resultLimit) {
        goto done_3;
      }

      while (--rp->parent->resultLimit && !PipelineRead_ShouldStop(rp->parent, &rc) &&
             (rc = rp->Next(rp, state->r)) == RS_RESULT_OK) {
        serializeResult(req, reply, state->r, cv, &schema);
        SearchResult_Clear(state->r);
      }
    }

done_3:
    rc = applyOomStop(req, rc);
    state->cursor_done = state->cursor_done || shouldSetCursorDone(req, rc);

    finishRespSchema(req, reply, cv, &schema);
    finishSendChunkReply_Resp3(req, reply, qctx, rc, state->cursor_done);

    return rc;
}

/**
 * Sends a chunk of <n> rows in the resp3 format
 */
static void sendChunk_Resp3(AREQ *req, RedisModule_Reply *reply, size_t limit,
  cachedVars cv) {
    SearchResult r = SearchResult_New();
    int rc = RS_RESULT_EOF;
    QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
    ResultProcessor *rp = qctx->endProc;

    ChunkSerializeState state = {
      .results = NULL,
      .r = NULL,
    };

    startPipeline(req, rp, &state.results, &r, &rc);

    if (QueryRequest_UsesReplyCallback(&req->base)) {
      storeResultsForReplyCallback(req, &r, state.results, rc, cv, limit);
      return;
    }

    state.r = &r;

    rc = serializeAndReplyResults_Resp3(req, reply, rp, qctx, rc, &cv, &state);

    finishSendChunk(req, state.results, &r, state.cursor_done);
}

/**
 * Sends a chunk of <n> rows, optionally also sending the preamble
 */
void sendChunk(AREQ *req, RedisModule_Reply *reply, size_t limit) {
  if (!QueryRequest_UsesReplyCallback(&req->base)) {
    QueryRequest_RecordInlineReply(&req->base);
  }
  QEFlags reqFlags = AREQ_RequestFlags(req);
  if (!(reqFlags & QEXEC_F_IS_CURSOR) && !(reqFlags & QEXEC_F_IS_SEARCH)) {
    limit = req->maxAggregateResults;
  }
  RedisSearchCtx *sctx = AREQ_SearchCtx(req);
  if (sctx->spec) {
    IndexSpec_IncrActiveQueries(sctx->spec);
  }

  AGGPlan *plan = AREQ_AGGPlan(req);
  cachedVars cv = {
    .lastLookup = AGPLN_GetLookup(plan, NULL, AGPLN_GETLOOKUP_LAST),
    .lastAstp = AGPLN_GetArrangeStep(plan)
  };

  // Set the chunk size limit for the query
  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
  qctx->resultLimit = limit;

  if (reply->resp3) {
    sendChunk_Resp3(req, reply, limit, cv);
  } else {
    sendChunk_Resp2(req, reply, limit, cv);
  }

#ifdef ENABLE_ASSERT
  if (req->encodeReplyInBackground) {
    SyncPoint_Wait(IsCoordinator(req) ? SYNC_POINT_AFTER_COORD_BACKGROUND_REPLY_ENCODE
                                      : SYNC_POINT_AFTER_BACKGROUND_REPLY_ENCODE);
  }
#endif
  if (sctx->spec) {
    IndexSpec_DecrActiveQueries(sctx->spec);
  }

  // sendChunk consumes the cycle's ctx loan: nothing on this thread reads
  // sctx->redisCtx past the pipeline, and the caller may park or free the
  // request right after. (The reply-callback branch already returned the loan
  // before signaling results-complete; this is a no-op there.)
  sctx->redisCtx = NULL;
}

// Simple version of sendChunk that returns empty results for aggregate queries.
// Handles both RESP2 and RESP3 protocols with cursor support.
// Includes OOM warning when QueryError has OOM status.
// Currently used during OOM conditions to return empty results instead of failing.
// Based on sendChunk_Resp2/3 patterns.
 void sendChunk_ReplyOnly_EmptyResults(RedisModuleCtx *ctx, AREQ *req) {
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  QueryError *err = AREQ_QueryProcessingCtx(req)->err;

  if (reply->resp3) {

    if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
      RedisModule_Reply_ArrayWithLen(reply, RESULTS_WITH_CURSOR_REPLY_LEN);
    }
    // RESP3 format - use map structure
    RedisModule_Reply_Map(reply);

    if (IsProfile(req)) {
      Profile_PrepareMapForReply(reply);
    }

    // attributes (field names)
    RedisModule_Reply_SimpleString(reply, "attributes");
    RedisModule_Reply_EmptyArray(reply);

    // <format>
    if (AREQ_RequestFlags(req) & QEXEC_FORMAT_EXPAND) {
      RedisModule_ReplyKV_SimpleString(reply, "format", "EXPAND"); // >format
    } else {
      RedisModule_ReplyKV_SimpleString(reply, "format", "STRING"); // >format
    }

    // results (empty array)
    RedisModule_ReplyKV_Array(reply, "results");
    RedisModule_Reply_ArrayEnd(reply);

    // total_results
    RedisModule_ReplyKV_LongLong(reply, "total_results", 0);

    // warning
    RedisModule_ReplyKV_Array(reply, "warning"); // >warnings
    if (QueryError_GetCode(err) == QUERY_ERROR_CODE_TIMED_OUT) {
      QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_TIMED_OUT, 1, !IsInternal(req));
      RedisModule_Reply_SimpleString(reply, QueryWarning_Strwarning(QUERY_WARNING_CODE_TIMED_OUT));
      ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_TIMEOUT);
    }

    if (QueryError_HasQueryOOMWarning(err)) {
      QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_OUT_OF_MEMORY_SHARD, 1, !IsInternal(req));
      // Shards should use SHARD warning
      // SA and Coordinator should use COORD warning
      const char *warning = !IsInternal(req) ? QUERY_WOOM_COORD : QUERY_WOOM_SHARD;
      RedisModule_Reply_SimpleString(reply, warning);
      ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_QUERY_OOM);
    }

    if (req->stateflags & QEXEC_S_ASM_TRIMMING_DELAY_TIMEOUT) {
      QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_ASM_INACCURATE_RESULTS, 1, !IsInternal(req));
      ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_ASM_INACCURATE_RESULTS);
      RedisModule_Reply_SimpleString(reply, QUERY_ASM_INACCURATE_RESULTS);
    }
    if (req->stateflags & QEXEC_S_MAX_TIMEOUT_CAPPED) {
      RedisModule_Reply_SimpleString(reply, QueryWarning_Strwarning(QUERY_WARNING_CODE_MAX_TIMEOUT_CAPPED));
    }
    RedisModule_Reply_ArrayEnd(reply);

    // Add BG_SCAN_OOM warning to profile context if applicable
    if (AREQ_QueryProcessingCtx(req)->bgScanOOM) {
      ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_BG_SCAN_OOM);
    }

    if (IsProfile(req)) {
      RedisModule_Reply_MapEnd(reply);  // >Results
      req->profile(reply, req);
    }

    RedisModule_Reply_MapEnd(reply);

    if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
      RedisModule_Reply_LongLong(reply, req->base.cursorInfo.id); // closes the declared [results, cursor id] wrapper
    }
  } else {

    // Upon `FT.PROFILE` commands, embed the response inside another map
    if (IsProfile(req)) {
      Profile_PrepareMapForReply(reply);
    } else if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
      RedisModule_Reply_ArrayWithLen(reply, RESULTS_WITH_CURSOR_REPLY_LEN);
    }

    // RESP2 format - use array structure
    RedisModule_Reply_ArrayWithLen(reply, 1);

    // First element is always the total count (0 for empty results), and the only one.
    RedisModule_Reply_LongLong(reply, 0);

    if (QueryError_GetCode(err) == QUERY_ERROR_CODE_TIMED_OUT) {
      QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_TIMED_OUT, 1, !IsInternal(req));
      ProfileWarnings_Add(&AREQ_ProfilePrinterCtx(req)->warnings, PROFILE_WARNING_TYPE_TIMEOUT);
    }

    if (QueryError_HasQueryOOMWarning(err)) {
      QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_OUT_OF_MEMORY_SHARD, 1, !IsInternal(req));
      ProfileWarnings_Add(&AREQ_ProfilePrinterCtx(req)->warnings, PROFILE_WARNING_TYPE_QUERY_OOM);
    }

    // Add BG_SCAN_OOM warning to profile context if applicable
    if (AREQ_QueryProcessingCtx(req)->bgScanOOM) {
      ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_BG_SCAN_OOM);
    }

    if (req->stateflags & QEXEC_S_ASM_TRIMMING_DELAY_TIMEOUT) {
      QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_ASM_INACCURATE_RESULTS, 1, !IsInternal(req));
      ProfileWarnings_Add(&req->profileCtx.warnings, PROFILE_WARNING_TYPE_ASM_INACCURATE_RESULTS);
    }

    if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
      RedisModule_Reply_LongLong(reply, req->base.cursorInfo.id); // closes the declared [results, cursor id] wrapper
      if (IsProfile(req)) {
        req->profile(reply, req);
        RedisModule_Reply_ArrayEnd(reply); // the profile array is postponed
      }
    } else if (IsProfile(req)) {
      req->profile(reply, req);
      RedisModule_Reply_ArrayEnd(reply);
    }
  }
  RedisModule_EndReply(reply);
}

void AREQ_Execute(AREQ *req, RedisModuleCtx *ctx) {
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  sendChunk(req, reply, UINT64_MAX);
  RedisModule_EndReply(reply);
  QITR_SuspendRootIterator(AREQ_QueryProcessingCtx(req));
  IndexSpec_Unlock(AREQ_SearchCtx(req)->spec);
  IndexSpec_AssertLockNotHeld();
}

static blockedClientReqCtx *blockedClientReqCtx_New(AREQ *req,
                                                    RedisModuleBlockedClient *blockedClient, StrongRef spec) {
  blockedClientReqCtx *ret = rm_new(blockedClientReqCtx);
  ret->req = req;
  ret->blockedClient = blockedClient;
  ret->spec_ref = StrongRef_Demote(spec);
  return ret;
}

static AREQ *blockedClientReqCtx_getRequest(const blockedClientReqCtx *BCRctx) {
  return BCRctx->req;
}

// Caller holds the spec read lock; it remains held on both success and failure.
static int prepareExecutionPlanWithKeyMapFallback(AREQ *req, QueryError *status) {
  RedisSearchCtx *sctx = AREQ_SearchCtx(req);
  RedisModuleCtx *outctx = sctx->redisCtx;
  bool keyMapFallback = req->searchopts.inkeys && !sctx->spec->diskSpec &&
                        sctx->spec->docs.keyMapState != DocKeyMap_Ready;
  rs_wall_clock fallbackGILStart;
  if (keyMapFallback) {
    // Main-thread writers acquire the GIL before the spec lock.
    IndexSpec_Unlock(sctx->spec);
    RedisModule_ThreadSafeContextLock(outctx);
    if (IsProfile(req)) rs_wall_clock_init(&fallbackGILStart);
#ifdef ENABLE_ASSERT
    SyncPoint_Wait("KeyMapFallbackGIL");
#endif
    IndexSpec_LockRead(sctx->spec);
  }
  int planStatus = prepareExecutionPlan(req, status);
  if (keyMapFallback) {
    if (IsProfile(req)) {
      AREQ_QueryProcessingCtx(req)->queryGILTime += rs_wall_clock_elapsed_ns(&fallbackGILStart) + 1;
    }
    RedisModule_ThreadSafeContextUnlock(outctx);
  }
  return planStatus;
}

static void blockedClientReqCtx_destroy(blockedClientReqCtx *BCRctx) {
  RedisModule_BlockedClientMeasureTimeEnd(BCRctx->blockedClient);
  void *privdata = RedisModule_BlockClientGetPrivateData(BCRctx->blockedClient);
  RedisModule_UnblockClient(BCRctx->blockedClient, privdata);

  WeakRef_Release(BCRctx->spec_ref);
  rm_free(BCRctx);
}

// The cycle failed before producing results; its error is in req->base.reply.err. With a reply
// callback the main thread replies it from there, otherwise reply it right here.
void AREQ_ReplyErrorOrDefer(AREQ *req, RedisModuleCtx *ctx) {
  QueryError *err = &req->base.reply.err;
  RS_ASSERT(QueryError_HasError(err));
  if (QueryRequest_UsesReplyCallback(&req->base)) {
    // Defensive: wake any RETURN_STRICT timer waiting on aggregateResultsDone.
    // No current coord caller reaches here while a timer is waiting; kept as a
    // forward-compat invariant for future error paths. No-op for FAIL callers.
    if (AREQ_RequiresThreadsSyncResults(req)) {
      AREQ_SignalAggregateResultsComplete(req);
    }
  } else if (req->encodeReplyInBackground &&
             QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    // The timeout callback already replied and counted the error.
    QueryError_ClearError(err);
  } else {
    QueryRequest_RecordInlineReply(&req->base);
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(err), 1, !IsInternal(req));
    QueryError_ReplyAndClear(ctx, err);
  }
}

void AREQ_Execute_Callback(blockedClientReqCtx *BCRctx) {
  AREQ *req = blockedClientReqCtx_getRequest(BCRctx);
  // The lock state must be clean from the previous cycle before this one may take it.
  IndexSpec_AssertLockNotHeld();

  // Check if timed out while in the job queue.
  if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    // Timeout callback already replied.
    blockedClientReqCtx_destroy(BCRctx);
    return;
  }

  // Picked up from the job queue: a timeout from here on is attributed to PIPELINE.
  AREQ_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_PIPELINE);

  if (IsProfile(req)) {
    req->profileClocks.profileQueueTime = rs_wall_clock_elapsed_ns(&req->profileClocks.initClock);
  }

  RedisModuleCtx *outctx = RedisModule_GetThreadSafeContext(BCRctx->blockedClient);
  QueryError *status = &req->base.reply.err;

  StrongRef execution_ref = IndexSpecRef_Promote(BCRctx->spec_ref);
  if (!StrongRef_Get(execution_ref)) {
    // The index was dropped while the query was in the job queue.
    QueryError_SetCode(status, QUERY_ERROR_CODE_DROPPED_BACKGROUND);
    AREQ_ReplyErrorOrDefer(req, outctx);
    RedisModule_FreeThreadSafeContext(outctx);
    blockedClientReqCtx_destroy(BCRctx);
    return;
  }

  // Lend this cycle's ctx to the sctx; returned before outctx is freed below
  // (sendChunk consumes it; the error path returns it by hand), never read
  // between cycles.
  RedisSearchCtx *sctx = AREQ_SearchCtx(req);
  RS_ASSERT(sctx->redisCtx == NULL); // the dispatch returned the handler's loan
  sctx->redisCtx = outctx;

#ifdef ENABLE_ASSERT
  // Sync point (debug): pause before acquiring the spec read lock.
  // Unlike BeforeFirstRead, this does NOT hold any lock, so the main thread
  // can still acquire the spec write lock (e.g. for HSET / indexing).
  SyncPoint_Wait(SYNC_POINT_BEFORE_SPEC_LOCK);
#endif

  // Lock spec. Should be released on the BG thread by every downstream path.
  IndexSpec_LockRead(sctx->spec);
  int planStatus = prepareExecutionPlanWithKeyMapFallback(req, status);
  if (planStatus != REDISMODULE_OK) {
    IndexSpec_Unlock(sctx->spec);
    goto error;
  }

  // For disk indexes, release the spec lock immediately after iterator creation.
  // This is fine, since the disk iterators read through the storage layer's per-query
  // view rather than the in-memory index, which lets the main thread write while the
  // query iterates over disk data. `diskQueryView` is guaranteed non-NULL here for
  // disk-backed indexes (`prepareExecutionPlan` bails out if SearchDisk_CreateQueryView
  // fails), so this check distinguishes disk indexes (view present, can unlock) from
  // RAM-only ones (keep lock).
  // NOTE: Revisit as more index types are supported.
  if (sctx->diskQueryView) {
    IndexSpec_Unlock(sctx->spec);
  }

#ifdef ENABLE_ASSERT
  // Sync point (debug): pause after iterators are created and the query view is open.
  // For disk indexes, the lock is already released at this point.
  // For RAM indexes, the lock is still held.
  SyncPoint_Wait(SYNC_POINT_AFTER_ITERATOR_CREATE);
#endif

  if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
    RedisModule_Reply _reply = RedisModule_NewReply(outctx), *reply = &_reply;
    int rc = AREQ_StartCursor(req, reply, execution_ref, status, false);
    RedisModule_EndReply(reply);
    if (rc != REDISMODULE_OK) {
      // Cursor reservation failed before runCursor could release the lock.
      IndexSpec_Unlock(sctx->spec);
      goto error;
    }
  } else {
    AREQ_Execute(req, outctx);
  }

  goto cleanup;

error:
  AREQ_ReplyErrorOrDefer(req, outctx);
  // Return the ctx loan before `cleanup` frees outctx; the request may outlive
  // this cycle through the reply callback's reference.
  sctx->redisCtx = NULL;
  // Both jumps here explicitly unlocked.
  IndexSpec_AssertLockNotHeld();

cleanup:
  RedisModule_FreeThreadSafeContext(outctx);
#ifdef ENABLE_ASSERT
  // Sync point (debug): the worker is done with the query and about to release its reference to
  // the spec, which is the last one if the index was dropped meanwhile. Worker-only: the request
  // itself is freed on other threads too.
  SyncPoint_Wait(SYNC_POINT_BEFORE_AREQ_SPEC_RELEASE);
#endif
  // Freeing the pool waits for its reads, so it is freed once the client is unblocked, while
  // the spec reference still keeps the index open.
  RedisSearchDiskAsyncReadPool asyncPool = SearchCtx_TakeAsyncPool(sctx);
  blockedClientReqCtx_destroy(BCRctx);
  IndexResultAsyncRead_DrainAndFreePool(asyncPool);
  IndexSpecRef_Release(execution_ref);
}

// Memory checkpoint once the query is built, which also covers the wait for a worker. FT.EXPLAIN
// builds a plan it never runs, so it is exempt.
static int checkBuildMemory(AREQ *req, QueryError *status) {
  if (!IsSearch(req) && !IsAggregate(req)) {
    return REDISMODULE_OK;
  }
  return QueryMemory_CheckBeforeExecution(&req->base.limits, req->base.reqConfig.oomPolicy, status);
}

// Assumes the spec is guarded by its own lock (for read), such that races with
// main-thread/GC updates are avoided.
static int prepareExecutionPlan(AREQ *req, QueryError *status) {
  int rc = REDISMODULE_ERR;
  RedisSearchCtx *sctx = AREQ_SearchCtx(req);
  RSSearchOptions *opts = &req->searchopts;
  QueryAST *ast = &req->ast;

  // Open the per-query disk read view here, under the spec read lock the caller is holding,
  // so it is opened against the same index state as the in-memory trie/stats that
  // QAST_Iterate is about to consult for term expansion and IDF/doc-count lookups.
  // For disk-backed indexes this MUST succeed: we cannot safely degrade to reads without a
  // view because the cursor read path drops the spec lock between chunks.
  if (SearchCtx_OpenDiskQueryView(sctx, status) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }

  // Refresh the expiration-time snapshot before building the iterator tree.
  // TODO: this should be done in `AREQ_execute`, but some of the iterators needs the timeout's
  // value and some of the execution begins in `QAST_Iterate`.
  // Setting the timeout context should be done in the same thread that executes the query.
  SearchCtx_UpdateCurrentTime(sctx);

  // Run optimizer analysis under the spec read lock so data-dependent guards (such as JSON
  // non-scalar / multivalue checks) match the exact index state that `QAST_Iterate` and
  // `QueryIteratorTree_Optimize` execute against.
  if (IsOptimized(req)) {
    QOptimizer_Parse(req);
    QOptimizer_QueryNodes(&ast->root, req->optimizer);
  }

  req->iteratorTree = QAST_Iterate(ast, opts, sctx, AREQ_RequestFlags(req), status);
  bool timedOutWhileBuilding = AREQ_EmptyTreeOnBuildTimeout(req, status);

  // check possible optimization after creation of QueryIterator tree
  if (IsOptimized(req)) {
    QueryIteratorTree *boundaryTree = NULL;
    if (req->optimizer->boundaryNode && !timedOutWhileBuilding && !QueryError_HasError(status)) {
      QueryNode *savedRoot = ast->root;
      ast->root = req->optimizer->boundaryNode;
      boundaryTree = QAST_Iterate(ast, opts, sctx, AREQ_RequestFlags(req), status);
      ast->root = savedRoot;
      if (AREQ_EmptyTreeOnBuildTimeout(req, status)) {
        timedOutWhileBuilding = true;
        QueryIteratorTree_Free(boundaryTree);
        boundaryTree = NULL;
      } else if (QueryError_HasError(status)) {
        QueryIteratorTree_Free(boundaryTree);
        return REDISMODULE_ERR;
      }
    }
    if (!QueryIteratorTree_Optimize(req->iteratorTree, req->optimizer, ast->root, boundaryTree,
                                    sctx, status)) {
      return REDISMODULE_ERR;
    }
  }

  // FT.PROFILE's reply is produced by sendChunk, which reports a timeout as a
  // Warning rather than an error; skip the hard-fail here and let it handle it.
  if (req->base.limits.timeout.kind == QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE &&
      req->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_Fail && !IsProfile(req)) {
    if (QueryRequestLimits_IsTimedOutExact(&req->base.limits)) {
      QueryError_SetCode(status, QUERY_ERROR_CODE_TIMED_OUT);
    }
  }

  if (QueryError_HasError(status)) {
    return REDISMODULE_ERR;
  }

  if (IsProfile(req)) {
    // Add a Profile iterators before every iterator in the tree
    QueryIteratorTree_Profile(req->iteratorTree);
  }

  rs_wall_clock parseClock;
  bool is_profile = IsProfile(req);
  if (is_profile) {
    rs_wall_clock_init(&parseClock);
    // Calculate the time elapsed for profileParseTime by using the initialized parseClock
    // Subtract queue time since initClock includes time spent waiting in the queue
    req->profileClocks.profileParseTime = rs_wall_clock_diff_ns(&req->profileClocks.initClock, &parseClock) - req->profileClocks.profileQueueTime;
  }

  rc = AREQ_BuildPipeline(req, status);

  if (is_profile) {
    req->profileClocks.profilePipelineBuildTime = rs_wall_clock_elapsed_ns(&parseClock);
  }

  if (rc == REDISMODULE_OK && checkBuildMemory(req, status) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }
  // A build checkpoint that stopped the query under ON_OOM RETURN leaves the pipeline to run:
  // its row source, built only now, must end at its first read.
  if (rc == REDISMODULE_OK && QueryRequestLimits_IsMemoryStopped(&req->base.limits)) {
    RP_EndRowSourceOnStop(AREQ_QueryProcessingCtx(req));
  }

  if (IsDebug(req)) {
    rc = parseAndCompileDebug((AREQ_Debug *)req, status);
    if (rc != REDISMODULE_OK) {
      return rc;
    }
  }

  if (rc == REDISMODULE_OK && timedOutWhileBuilding) {
    QueryError_SetCode(status, QUERY_ERROR_CODE_TIMED_OUT);
  }
  return rc;
}

static int buildRequest(RedisModuleCtx *ctx, int type, QueryError *status, AREQ **r) {
  int rc = REDISMODULE_ERR;
  const char *indexname = RedisModule_StringPtrLen((*r)->base.args.argv[1], NULL);
  RedisSearchCtx *sctx = NULL;

  if (type == COMMAND_SEARCH) {
    AREQ_AddRequestFlags(*r, QEXEC_F_IS_SEARCH);
  }
  else if (type == COMMAND_AGGREGATE) {
    AREQ_AddRequestFlags(*r, QEXEC_F_IS_AGGREGATE);
  }

  AREQ_AddRequestFlags(*r, QEXEC_FORMAT_DEFAULT);

  if (AREQ_Compile(*r, ctx, 2 /* past the command and index names */,
                   SearchDisk_IsEnabledForValidation(), status) != REDISMODULE_OK) {
    RS_LOG_ASSERT(QueryError_HasError(status), "Query has error");
    goto done;
  }

  (*r)->protocol = is_resp3(ctx) ? 3 : 2;

  // Prepare the query.. this is where the context is applied.
  sctx = NewSearchCtxCEx(ctx, indexname, true,
                         type == COMMAND_EXPLAIN ? 0 : INDEXSPEC_LOAD_QUERY);
  if (!sctx) {
    QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_NO_INDEX, "Index not found", ": %s", indexname);
    goto done;
  }

  CurrentThread_SetIndexSpec(sctx->spec->own_ref);

  rc = AREQ_ApplyContext(*r, sctx, status);
  // ctx is always assigned after ApplyContext
  if (rc != REDISMODULE_OK) {
    CurrentThread_ClearIndexSpec();
    RS_LOG_ASSERT(QueryError_HasError(status), "Query has error");
  }

done:
  if (rc != REDISMODULE_OK && *r) {
    AREQ_Free(*r);
    *r = NULL;
  }
  return rc;
}

static int prepareRequest(AREQ **r_ptr, RedisModuleCtx *ctx, CommandType type, ProfileOptions profileOptions, QueryError *status) {
  AREQ *r = *r_ptr;
  // If we got here, we know the command name (the first held argument) is a
  // valid registered command. If it starts with an underscore, it is an
  // internal command.
  if (RedisModule_StringPtrLen(r->base.args.argv[0], NULL)[0] == '_') {
    AREQ_AddRequestFlags(r, QEXEC_F_INTERNAL);
  }

  ApplyProfileOptions(AREQ_QueryProcessingCtx(r), &r->reqflags, profileOptions);

  if (!IsInternal(r) || IsProfile(r)) {
    // We currently don't need to measure the time for internal and non-profile commands
    rs_wall_clock_init(&r->profileClocks.initClock);
    rs_wall_clock_init(&AREQ_QueryProcessingCtx(r)->initTime);
  }

  // This function also builds the RedisSearchCtx
  // It will search for the spec according to the name given in the argv array,
  // and ensure the spec is valid.
  if (buildRequest(ctx, type, status, r_ptr) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }

  SET_DIALECT(AREQ_SearchCtx(r)->spec->used_dialects, r->base.reqConfig.dialectVersion);
  SET_DIALECT(RSGlobalStats.totalStats.used_dialects, r->base.reqConfig.dialectVersion);

  return REDISMODULE_OK;
}

// Timeout callback for AREQ execution in Run in Threads mode.
// Called on the main thread when the blocking client times out (for FAIL policy only).
// Simply sets the timeout flag and replies with error - no synchronization needed:
// a worker either defers to the reply callback, or encodes into the blocked client's
// reply buffer, which Redis discards once this callback has replied.
static int QueryTimeoutFailCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  AREQ *req = QueryRequest_GetAREQ(request);
  // Signal timeout to background thread (will notice and skip storing results)
  QueryRequestLimits_MarkTimedOut(&req->base.limits);
  recordAREQTimeoutStage(req, /*isError=*/true);

  // Reply with timeout error
  QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_TIMED_OUT, 1, !IsInternal(req));
  RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_TIMED_OUT));

  return REDISMODULE_OK;
}

void AREQ_SetCanYieldPartialResults(AREQ *req) {
  AREQ_QueryProcessingCtx(req)->canYieldPartialResults =
      pipelineCanYieldPartialResults(req);
}

#ifdef ENABLE_ASSERT
// Whether `req` is a hybrid subquery whose upstream was released after depletion, leaving its
// depleter as the only processor.
static bool isReleasedHybridDepleter(AREQ *req) {
  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
  ResultProcessor *root = qctx->rootProc;
  RedisSearchCtx *sctx = AREQ_SearchCtx(req);
  return (IsHybridSearchSubquery(req) || IsHybridVectorSubquery(req)) &&
         (root->type == RP_DEPLETER || root->type == RP_SAFE_DEPLETER) && root == qctx->endProc &&
         !root->upstream && sctx->spec->diskSpec && !sctx->diskQueryView;
}
#endif

// Drain any queued partial results into `base.reply.results` on the main
// thread after the background pipeline has aborted. Shard pipelines need no
// root-specific pre-drain setup (unlike the coordinator's RPNet drainOnly
// flip), so this just gates and delegates the actual loop to the shared helper.
static void drainPartialResultsAfterTimeout(AREQ *req) {
  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
  if (!qctx->canYieldPartialResults) {
    return;
  }

  // The only non-index root is a depleted disk hybrid subquery whose upstream was released by
  // HybridRequest_ReleaseDepletedUpstream: its depleter is then the whole pipeline and its
  // snapshot reference is gone. The drain only reads from `endProc`, so it needs no iterator.
  RS_ASSERT(qctx->rootProc->type == RP_INDEX || isReleasedHybridDepleter(req));

  AREQ_DrainStoredResultsAfterTimeout(req);
}

// Timeout callback for AREQ execution in Run in Threads mode.
// Called on the main thread when the blocking client times out (RETURN-STRICT
// policy only). Coordinates with the BG worker via the AREQ aggregate-results
// claim/signal handshake:
//   - SetTimedOut so any RP polling the request timeout bails on its next read.
//   - TryClaim wins iff BG has not yet entered the aggregation phase (it
//     bails in startPipeline). In that case we own the reply and emit empty.
//   - Otherwise BG owns the buffer; wait for it to finish AREQ_StoreResults,
//     then drain anything still buffered (RPSorter heap) and reply.
static int QueryTimeoutReturnStrictCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  AREQ *req = QueryRequest_GetAREQ(request);

  // Signal timeout to background thread
  QueryRequestLimits_MarkTimedOut(&req->base.limits);
  recordAREQTimeoutStage(req, /*isError=*/false);

  if (AREQ_TryClaimAggregateResults(req)) {
    // We were able to claim the aggregation results.
    // That means that the background thread didn't reach the aggregation phase (startPipelineCommon) yet.
    // Reply with empty results
    single_shard_common_query_reply_empty(ctx, argv, argc, 0, QUERY_ERROR_CODE_TIMED_OUT);
    return REDISMODULE_OK;
  }

  // Deadlock avoidance: if the BG worker is parked at the safe-loader GIL gate,
  // Wait would deadlock (it needs the GIL we hold). Preempt it and reply empty;
  // the worker finishes once we release the GIL. See aggregate.h.
  if (QueryRequest_TimeoutPreemptSafeLoaderGIL(&req->base)) {
    single_shard_common_query_reply_empty(ctx, argv, argc, 0, QUERY_ERROR_CODE_TIMED_OUT);
    return REDISMODULE_OK;
  }

  // Sync with the background thread
  AREQ_WaitForAggregateResultsComplete(req);

  // BG signals only after AREQ_StoreResults
  RS_ASSERT(req->base.reply.hasStoredResults);
  if (AREQ_RequestFlags(req) & QEXEC_F_IS_CURSOR) {
    req->base.reply.rc = RS_RESULT_STOPPED;
  }

  // Drain any results buffered post-timeout (e.g. RPSorter heap).
  // No-op for shapes that already accumulated their rows in state.results.
  drainPartialResultsAfterTimeout(req);

  AREQ_ReplyWithStoredResults(ctx, req);

  return REDISMODULE_OK;
}

// Reply with stored results from Coord/Shard reply callback (called on main thread).
void AREQ_ReplyWithStoredResults(RedisModuleCtx *ctx, AREQ *req) {
  // Use stored state directly - no need to recompute cv, it was stored by AREQ_StoreResults
  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
  ResultProcessor *rp = qctx->endProc;
  ChunkReplyState *stored = &req->base.reply;

  // Build ChunkSerializeState from stored results. RETURN_STRICT timeout paths
  // deplete cursor replies during serialization so the caller cannot keep
  // pulling from an incomplete query.
  ChunkSerializeState state = {
    .results = stored->results,
    .r = NULL,
    .cursor_done = false
  };
  int rc = stored->rc;

  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;

  // Call serializeAndReplyResults like the normal sendChunk path
  if (reply->resp3) {
    rc = serializeAndReplyResults_Resp3(req, reply, rp, qctx, rc, &stored->cv, &state);
  } else {
    rc = serializeAndReplyResults_Resp2(req, reply, rp, qctx, rc, stored->limit, &stored->cv, &state);
  }

  RedisModule_EndReply(reply);

  // Clear stored results pointer since ownership was transferred to state
  stored->results = NULL;
  stored->hasStoredResults = false;

  // finishSendChunk handles cleanup and stats, and sets QEXEC_S_ITERDONE if cursor is done
  finishSendChunk(req, state.results, NULL, state.cursor_done);

  // Record the cursor resolution now that QEXEC_S_ITERDONE is known (set by
  // finishSendChunk above).
  if (req->base.cursorInfo.cursor) {
    AREQ_CursorEndOfCycle(req, req->base.cursorInfo.cursor, req->stateflags & QEXEC_S_ITERDONE);
  }
}

// Reply callback for AREQ paths that defer serialization to the main thread.
// Called on the main thread when the background thread calls UnblockClient.
// The background thread stored results in req->base.reply, which we use to build the reply.
// Note: This callback is NOT called if timeout fired first (bc->client becomes NULL).
static int QueryReplyCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  AREQ *req = QueryRequest_GetAREQ(request);

  // Check if results were stored (background thread completed successfully)
  if (!req->base.reply.hasStoredResults) {
    // Background thread didn't store results - some early error occurred.
    // Use the stored error if available, otherwise generic error.
    if (QueryError_HasError(&req->base.reply.err)) {
      QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&req->base.reply.err), 1, !IsInternal(req));
      QueryError_ReplyAndClear(ctx, &req->base.reply.err);
    } else {
      RedisModule_ReplyWithError(ctx, "ERR Internal error: no results stored");
    }
    return REDISMODULE_OK;
  }

  AREQ_ReplyWithStoredResults(ctx, req);

  return REDISMODULE_OK;
}

// Shard FT.CURSOR READ FAIL-path timeout callback. Mirrors
// QueryTimeoutFailCallback but runs a cursor cycle.
// Can be consolidated with QueryTimeoutFailCallback - See MOD-15038.
static int CursorReadTimeoutFailCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  AREQ *req = QueryRequest_GetAREQ(request);
  // Signal timeout to background thread so it skips storing results.
  QueryRequestLimits_MarkTimedOut(&req->base.limits);
  recordAREQTimeoutStage(req, /*isError=*/true);

  QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_TIMED_OUT, 1, !IsInternal(req));
  RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_TIMED_OUT));

  return REDISMODULE_OK;
}

static int CursorReadTimeoutReturnStrictCallback(RedisModuleCtx *ctx, RedisModuleString **argv,
                                                 int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  AREQ *req = QueryRequest_GetAREQ(request);
  QueryRequestLimits_MarkTimedOut(&req->base.limits);
  recordAREQTimeoutStage(req, /*isError=*/false);

  if (AREQ_TryClaimAggregateResults(req)) {
    // The worker has not entered the stored-results phase yet. Reply in the
    // normal RETURN_STRICT cursor shape, depleted: once a cursor read times out
    // under RETURN_STRICT, the caller must not continue pulling from it.
    return cursor_read_empty_reply_timeout(ctx, 0, IsInternal(req));
  }

  // Deadlock avoidance: if the BG worker is parked at the safe-loader GIL gate,
  // Wait would deadlock (it needs the GIL we hold). Preempt it and reply with an
  // exhausted cursor (id 0); the worker finishes once we release the GIL.
  if (QueryRequest_TimeoutPreemptSafeLoaderGIL(&req->base)) {
    return cursor_read_empty_reply_timeout(ctx, 0, IsInternal(req));
  }

  // The worker owns the stored-results phase. Wait for it to store a
  // cursor-shaped reply and park/free the cursor before replying.
  AREQ_WaitForAggregateResultsComplete(req);

  if (req->base.reply.hasStoredResults) {
    req->base.reply.rc = RS_RESULT_STOPPED;
    drainPartialResultsAfterTimeout(req);
    AREQ_ReplyWithStoredResults(ctx, req);
  } else if (QueryError_HasError(&req->base.reply.err)) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&req->base.reply.err), 1, !IsInternal(req));
    QueryError_ReplyAndClear(ctx, &req->base.reply.err);
  } else {
    RedisModule_ReplyWithError(ctx, "ERR Internal error: no results stored");
  }
  return REDISMODULE_OK;
}

// Shard FT.CURSOR READ callback for paths that defer serialization.
// Mirrors QueryReplyCallback. Not invoked if the timeout fired first.
// Can be consolidated with QueryReplyCallback - See MOD-15038.
static int CursorReadReplyCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);

  AREQ *req = QueryRequest_GetAREQ(request);

  if (!req->base.reply.hasStoredResults) {
    // Background thread didn't store results - some early error occurred.
    if (QueryError_HasError(&req->base.reply.err)) {
      QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&req->base.reply.err), 1, !IsInternal(req));
      QueryError_ReplyAndClear(ctx, &req->base.reply.err);
    } else {
      RedisModule_ReplyWithError(ctx, "ERR Internal error: no results stored");
    }
    return REDISMODULE_OK;
  }

  AREQ_ReplyWithStoredResults(ctx, req);

  return REDISMODULE_OK;
}

// FT.SEARCH SORTBY on a schema field puts the async loader in the pipeline:
// the arrange step loads any sort key missing from the lookup, and flex has
// no SORTABLE fields to make one unnecessary. Vector-distance keys are
// written into the lookup by the iterator, and count-only searches
// short-circuit the arrange step with a counter — neither loads.
static bool searchSortbyNeedsLoader(AREQ *r, const IndexSpec *spec) {
  if (IsCount(r)) {
    return false;
  }
  PLN_ArrangeStep *arng = AGPLN_GetArrangeStep(AREQ_AGGPlan(r));
  if (!arng) {
    return false;
  }
  for (size_t i = 0; i < array_len(arng->sortKeys); i++) {
    const char *key = arng->sortKeys[i];
    if (IndexSpec_GetFieldWithLength(spec, key, strlen(key))) {
      return true;
    }
  }
  return false;
}

// Whether `qn` or any node below it searches a FLAT vector field. The caller has established that the
// index is a disk index, where a FLAT field is always a disk FLAT field.
static bool queryHasFlatVectorNode(const QueryNode *qn, const IndexSpec *spec) {
  if (!qn) {
    return false;
  }
  if (qn->type == QN_VECTOR) {
    const t_fieldIndex ix = qn->vn.vq->fieldIndex;
    if (ix != RS_INVALID_FIELD_INDEX && ix < spec->numFields &&
        spec->fields[ix].vectorOpts.vecSimParams.algo == VecSimAlgo_BF) {
      return true;
    }
  }
  for (size_t i = 0; i < QueryNode_NumChildren(qn); i++) {
    if (queryHasFlatVectorNode(qn->children[i], spec)) {
      return true;
    }
  }
  return false;
}

/**
 * Reject disk (flex) requests whose pipeline would carry the async loader when
 * execution is about to happen inline on the main thread: the loader blocks on
 * prefetch completions delivered by the main thread, so inline execution would
 * deadlock. Aggregations nearly always load fields, so all of them are
 * rejected (a predictable error beats a plan-shape-dependent one); searches
 * load fields unless NOCONTENT / RETURN 0 was given without a schema-field
 * SORTBY, so those stay usable in MULTI/Lua.
 *
 * Returns REDISMODULE_ERR with `status` set (thread-local spec cleared) when
 * the request must be rejected, REDISMODULE_OK otherwise.
 */
static int rejectDiskLoaderInlineExecution(AREQ *r, const RedisSearchCtx *sctx,
                                           QueryError *status) {
  if (!sctx->spec || !sctx->spec->diskSpec) {
    return REDISMODULE_OK;
  }
  const char *error = NULL;
  if (IsAggregate(r)) {
    error = "FT.AGGREGATE in a context that cannot block (MULTI/EXEC or Lua "
            "scripts) is not supported in Redis Flex";
  } else if (IsSearch(r) && searchSortbyNeedsLoader(r, sctx->spec)) {
    // Precedes the field-return check: NOCONTENT/RETURN 0 is not a sufficient
    // workaround when a sort key still has to load.
    error = "FT.SEARCH with SORTBY on a schema field in a context that cannot "
            "block (MULTI/EXEC or Lua scripts) is not supported in Redis Flex";
  } else if (IsSearch(r) &&
             (!(AREQ_RequestFlags(r) & QEXEC_F_SEND_NOFIELDS) ||
              AGPLN_FindStep(AREQ_AGGPlan(r), NULL, NULL, PLN_T_LOAD))) {
    // Field return or an explicit LOAD step both put the async loader in the
    // pipeline (NOCONTENT/RETURN 0 alone does not).
    error = "FT.SEARCH with field return in a context that cannot block "
            "(MULTI/EXEC or Lua scripts) is not supported in Redis Flex; "
            "use NOCONTENT or RETURN 0";
  }
  if (error) {
    QueryError_SetError(status, QUERY_ERROR_CODE_FLEX_UNSUPPORTED_ARGUMENT, error);
    CurrentThread_ClearIndexSpec();
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

/**
 * Reject a request that searches a disk FLAT vector field (KNN, RANGE or hybrid, with or without
 * NOCONTENT) when execution is about to happen inline on the main thread: FLAT scans every
 * vector, which is a device read the main thread must not wait on, and a hybrid query repeats the
 * scan.
 *
 * Keyed on validation mode, not on `diskSpec`, so simulated Flex (which has no disk spec but
 * mirrors Flex's admission rules) rejects the same requests as Flex.
 *
 * Returns REDISMODULE_ERR with `status` set (thread-local spec cleared) when the request must be
 * rejected, REDISMODULE_OK otherwise.
 */
static int rejectDiskFlatInlineExecution(AREQ *r, const RedisSearchCtx *sctx, QueryError *status) {
  if (!sctx->spec || !SearchDisk_IsEnabledForValidation() ||
      !queryHasFlatVectorNode(r->ast.root, sctx->spec)) {
    return REDISMODULE_OK;
  }
  QueryError_SetError(status, QUERY_ERROR_CODE_FLEX_UNSUPPORTED_ARGUMENT,
                      IsAggregate(r)
                          ? "FT.AGGREGATE on a disk FLAT vector field in a context that cannot "
                            "block (MULTI/EXEC or Lua scripts) is not supported in Redis Flex: "
                            "disk FLAT vector queries need worker execution"
                          : "FT.SEARCH on a disk FLAT vector field in a context that cannot "
                            "block (MULTI/EXEC or Lua scripts) is not supported in Redis Flex: "
                            "disk FLAT vector queries need worker execution");
  CurrentThread_ClearIndexSpec();
  return REDISMODULE_ERR;
}

static int buildPipelineAndExecute(AREQ *r, RedisModuleCtx *ctx, QueryError *status) {
  RedisSearchCtx *sctx = AREQ_SearchCtx(r);
  const bool runInThread = RunInThread(ctx);
  const RSTimeoutPolicy policy = r->base.limits.timeout.config.timeoutPolicy;
  // RETURN is detected by the pipeline. FAIL and RETURN_STRICT use the
  // blocked-client callback when execution runs in the background.
  const QueryRequestTimeoutKind timeoutKind =
      runInThread && policy != TimeoutPolicy_Return
          ? QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT
          : QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE;
  QueryRequestLimits_BeginCycle(&r->base.limits, timeoutKind);

  // Select the callback-free FAIL worker path for this dispatch.
  r->encodeReplyInBackground = false;
  if (runInThread) {
    r->encodeReplyInBackground = policy == TimeoutPolicy_Fail && !IsCoordinator(r) &&
                                 !IsHybrid(r) && (IsSearch(r) || IsAggregate(r));
    StrongRef spec_ref = IndexSpec_GetStrongRefUnsafe(sctx->spec);

    RedisModuleCmdFunc replyCallback = NULL;
    RedisModuleCmdFunc timeoutCallback = NULL;
    rs_wall_clock_ms_t timeoutMS = 0;

    // Determine timeout and reply callbacks based on policy.
    if (policy != TimeoutPolicy_Return) {
      if (policy == TimeoutPolicy_Fail) {
        timeoutCallback = QueryTimeoutFailCallback;
      } else {
        r->base.async.requiresAggregateResultsSync = true;
        timeoutCallback = QueryTimeoutReturnStrictCallback;
      }
      replyCallback = r->encodeReplyInBackground ? NULL : QueryReplyCallback;
      timeoutMS = r->base.limits.timeout.config.queryTimeoutMS;
    }

    RedisModuleBlockedClient* blockedClient = BlockQueryClientWithTimeout(
        ctx, &r->base, replyCallback, timeoutCallback, timeoutMS);
    blockedClientReqCtx *BCRctx = blockedClientReqCtx_New(r, blockedClient, spec_ref);
    // Mark the request as thread safe, so that the pipeline will be built in a thread safe manner
    AREQ_AddRequestFlags(r, QEXEC_F_RUN_IN_BACKGROUND);
    if (AREQ_QueryProcessingCtx(r)->isProfile ){
      // Add 1ns as epsilon value so we can verify that the GIL time is greater than 0.
      AREQ_QueryProcessingCtx(r)->queryGILTime += rs_wall_clock_elapsed_ns(&(AREQ_QueryProcessingCtx(r)->initTime)) + 1;
    }
    // The sctx borrowed this handler's ctx at construction (buildRequest); the
    // loan ends here. AREQ_Execute_Callback lends the worker's ctx at pickup.
    sctx->redisCtx = NULL;
    const int rc = workersThreadPool_AddWork((redisearch_thpool_proc)AREQ_Execute_Callback, BCRctx);
    RS_ASSERT(rc == 0);
  } else {
    // RunInThread is false either when WORKERS is 0 or when the client cannot
    // be blocked (MULTI/EXEC, Lua). Flex enforces WORKERS > 0, so a disk
    // request reaching this inline branch is always a non-blockable client —
    // which still happens: any FT.AGGREGATE inside MULTI/EXEC lands here.
    if (rejectDiskLoaderInlineExecution(r, sctx, status) != REDISMODULE_OK ||
        rejectDiskFlatInlineExecution(r, sctx, status) != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }

    // Take a read lock on the spec (to avoid conflicts with the GC).
    // Every execution or error path releases on this thread.
    IndexSpec_LockRead(sctx->spec);

    if (prepareExecutionPlan(r, status) != REDISMODULE_OK) {
      IndexSpec_Unlock(sctx->spec);
      CurrentThread_ClearIndexSpec();
      return REDISMODULE_ERR;
    }

    // For disk indexes, release the spec lock immediately after iterator creation.
    // This is fine, since the disk iterators read through the storage layer's per-query
    // view rather than the in-memory index, which lets the main thread write while the
    // query iterates over disk data. `diskQueryView` is guaranteed non-NULL here for
    // disk-backed indexes (`prepareExecutionPlan` bails out if SearchDisk_CreateQueryView
    // fails), so this check distinguishes disk indexes (view present, can unlock) from
    // RAM-only ones (keep lock).
    // NOTE: Revisit as more index types are supported.
    if (sctx->diskQueryView) {
      IndexSpec_Unlock(sctx->spec);
    }

    if (AREQ_RequestFlags(r) & QEXEC_F_IS_CURSOR) {
      // Since we are still in the main thread, and we already validated the
      // spec'c existence, it is safe to directly get the strong reference from the spec
      // found in buildRequest
      StrongRef spec_ref = IndexSpec_GetStrongRefUnsafe(sctx->spec);
      RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
      int rc = AREQ_StartCursor(r, reply, spec_ref, status, false);
      RedisModule_EndReply(reply);
      if (rc != REDISMODULE_OK) {
        IndexSpec_Unlock(sctx->spec);
        CurrentThread_ClearIndexSpec();
        return REDISMODULE_ERR;
      }
    } else {
      AREQ_Execute(r, ctx);
      AREQ_Free(r);
    }
  }

  CurrentThread_ClearIndexSpec();
  return REDISMODULE_OK;
}

/**
 * Reject a user-facing cursor aggregation on disk (flex). The public/internal
 * split keys on the command's leading underscore: internal "_FT.*" dispatch
 * (the coordinator's WITHCURSOR fan-out, including its debug variant) must
 * pass. On rejection, the thread-local spec installed by prepareRequest is
 * cleared; callers bail through their shared error path (goto error).
 */
static int rejectUserCursorOnDisk(RedisModuleString **argv, const AREQ *r, CommandType type,
                                  QueryError *status) {
  if (type == COMMAND_AGGREGATE && (AREQ_RequestFlags(r) & QEXEC_F_IS_CURSOR) &&
      *RedisModule_StringPtrLen(argv[0], NULL) != '_' &&
      !SearchDisk_MarkUnsupportedArgumentIfDiskEnabled("WITHCURSOR", status)) {
    CurrentThread_ClearIndexSpec();
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

/**
 * @param profileOptions is a bitmask of EXEC_* flags defined in ProfileOptions enum.
 */
int execCommandCommon(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                             CommandType type, ProfileOptions profileOptions) {
  // Index name is argv[1]
  if (argc < 2) {
    return RedisModule_WrongArity(ctx);
  }

  QueryError status = QueryError_Default();

  // Memory guardrail
  if (QueryMemoryGuard(ctx)) {
    if (RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Fail) {
      QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_OUT_OF_MEMORY, 1, GetNumShards_UnSafe() == 1);
      return QueryMemoryGuardFailure_WithReply(ctx);
    }
    // Assuming OOM policy is return since we didn't ignore the memory guardrail
    RS_ASSERT(RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Return);
    return single_shard_common_query_reply_empty(ctx, argv, argc, profileOptions, QUERY_ERROR_CODE_OUT_OF_MEMORY);
  }

  AREQ *r = AREQ_New(argv, argc);

  if (prepareRequest(&r, ctx, type, profileOptions, &status) != REDISMODULE_OK) {
    RS_ASSERT(r == NULL);
    if (QueryError_GetCode(&status) == QUERY_ERROR_CODE_TIMED_OUT) {
      return replyForPreExecutionTimeout(ctx, argv, argc, profileOptions, &status);
    }
    goto error;
  }

  // From here on the request owns the error slot: warnings raised while building the plan (e.g.
  // max prefix expansions) must reach the reply through the pipeline's qctx->err.
  if (rejectUserCursorOnDisk(argv, r, type, &r->base.reply.err) != REDISMODULE_OK) {
    goto error;
  }

  if (buildPipelineAndExecute(r, ctx, &r->base.reply.err) != REDISMODULE_OK) {
    goto error;
  }

  return REDISMODULE_OK;

error: {
  // Before the request exists (or once prepareRequest freed it) the error is in `status`;
  // afterwards it lives in the request's slot, which must be replied before the request is freed.
  QueryError *failure = r ? &r->base.reply.err : &status;
  // Update global query errors statistics
  // If num shards == 1 we are in SA, and we count it as a coord error
  QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(failure), 1, GetNumShards_UnSafe() == 1);
  int rc = QueryError_ReplyAndClear(ctx, failure);
  if (r) {
    AREQ_Free(r);
  }
  return rc;
}
}

int RSExecuteAggregateOrSearch(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, CommandType type, ProfileOptions profileOptions) {
  return execCommandCommon(ctx, argv, argc, type, profileOptions);
}

char *RS_GetExplainOutput(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                          QueryError *status) {
  AREQ *r = AREQ_New(argv, argc);
  if (buildRequest(ctx, COMMAND_EXPLAIN, status, &r) != REDISMODULE_OK) {
    return NULL;
  }
  RedisSearchCtx *sctx = AREQ_SearchCtx(r);
  // EXPLAIN always builds the plan inline, so it cannot use the blocked-client
  // callback required by RETURN_STRICT.
  if (r->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_ReturnStrict) {
    r->base.limits.timeout.config.timeoutPolicy = TimeoutPolicy_Return;
  }
  // Take a read lock on the spec (to avoid conflicts with the GC).
  // Released here before the request is freed.
  QueryRequestLimits_BeginCycle(&r->base.limits,
                                 QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE);
  IndexSpec_LockRead(sctx->spec);
  if (prepareExecutionPlan(r, status) != REDISMODULE_OK) {
    IndexSpec_Unlock(sctx->spec);
    AREQ_Free(r);
    CurrentThread_ClearIndexSpec();
    return NULL;
  }
  char *ret = QAST_DumpExplain(&r->ast, sctx->spec);
  IndexSpec_Unlock(sctx->spec);
  AREQ_Free(r);
  CurrentThread_ClearIndexSpec();
  return ret;
}

// Assumes that the cursor has a strong ref to the relevant spec and that it is already locked.
int AREQ_StartCursor(AREQ *r, RedisModule_Reply *reply, StrongRef spec_ref, QueryError *err, bool coord) {
  Cursor *cursor = Cursors_Reserve(getCursorList(coord), spec_ref, r->base.cursorConfig.maxIdle, err);
  if (cursor == NULL) {
    return REDISMODULE_ERR;
  }
  cursor->query = &r->base;
  // Cache timeout config on the Cursor so subsequent FT.CURSOR READs use the
  // values from the originating FT.AGGREGATE, regardless of any later
  // `search-on-timeout` config change. Written before the first Cursor_Pause.
  cursor->queryTimeoutMS = (size_t)r->base.limits.timeout.config.queryTimeoutMS;
  cursor->queryTimeoutPolicy = r->base.limits.timeout.config.timeoutPolicy;
  r->base.cursorInfo.id = cursor->id;
  r->base.cursorInfo.cursor = cursor;
  runCursor(reply, cursor, 0);
  return REDISMODULE_OK;
}

void AREQ_CursorEndOfCycle(AREQ *req, Cursor *cursor, bool free_it) {
  if (req->base.blockedClientCycleActive) {
    RS_ASSERT(req->base.cursorInfo.cursor == cursor);
    req->base.cursorInfo.disposition =
        free_it ? CURSOR_DISPOSITION_FREE : CURSOR_DISPOSITION_PAUSE;
  } else if (free_it) {
    Cursor_Free(cursor);
  } else {
    Cursor_Pause(cursor);
  }
}

// Assumes that the cursor has a strong ref to the relevant spec and that it is already locked.
static void runCursor(RedisModule_Reply *reply, Cursor *cursor, size_t num) {
  AREQ *req = Cursor_AREQ(cursor);
  AREQ_ProfilePrinterCtx(req)->cursor_reads++;
  // Expiration uses a real-clock snapshot independently of the selected timeout source.
  SearchCtx_UpdateCurrentTime(AREQ_SearchCtx(req));

  if (!num) {
    num = req->base.cursorConfig.chunkSize;
    if (!num) {
      num = RSGlobalConfig.cursorConfigParams.chunkSize;
    }
  }
  req->base.cursorConfig.chunkSize = num;

#ifdef ENABLE_ASSERT
  // Debug: pin the cursor-read worker before sendChunk so tests can fire the
  // blocked-client timeout (FAIL) or the coord-side blocked-client timeout
  // (RETURN/RETURN_STRICT, where the shard never sets AREQ timedOut itself
  // and the test signals the sync point to release the worker).
  SyncPoint_WaitUntil(SYNC_POINT_BEFORE_CURSOR_READ_SEND_CHUNK,
                      areq_timed_out, req);
#endif

  sendChunk(req, reply, num);
  QITR_SuspendRootIterator(AREQ_QueryProcessingCtx(req));
  IndexSpec_Unlock(AREQ_SearchCtx(req)->spec);  // Verify that we release the spec lock
  // Below this point the cursor (and with it `req`) may be freed, paused, or
  // handed off, so the lock must be released here, on this worker thread.
  IndexSpec_AssertLockNotHeld();

  // With a reply callback, resolving the cursor is the main thread's job.
  if (!QueryRequest_UsesReplyCallback(&req->base)) {
    AREQ_CursorEndOfCycle(req, cursor, req->stateflags & QEXEC_S_ITERDONE);
  }
}

static QueryProcessingCtx *prepareForCursorRead(Cursor *cursor, bool *hasLoader, bool *initClock, QEFlags *reqFlags) {
  AREQ *req = Cursor_AREQ(cursor);
  RS_ASSERT(req != NULL);
  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(req);
  AREQ_RemoveRequestFlags(req, QEXEC_F_IS_AGGREGATE); // Second read was not triggered by FT.AGGREGATE
  *reqFlags = AREQ_RequestFlags(req);
  *hasLoader = HasLoader(req);
  *initClock = IsProfile(req) || !IsInternal(req);
  return qctx;
}

static void cursorRead(RedisModuleCtx *ctx, Cursor *cursor, size_t count, bool bg) {
  QEFlags reqFlags = 0;
  bool hasLoader = false;
  bool initClock = false;
  AREQ *req = Cursor_AREQ(cursor);
  RS_LOG_ASSERT(req, "cursorRead reached with no cursor-carried AREQ");
  QueryError *status = &req->base.reply.err;
  QueryProcessingCtx *qctx = prepareForCursorRead(cursor, &hasLoader, &initClock, &reqFlags);
  StrongRef execution_ref;
  bool has_spec = cursor_HasSpecWeakRef(cursor);
  // If the cursor is associated with a spec, e.g a coordinator ctx.
  if (has_spec) {
    execution_ref = IndexSpecRef_Promote(cursor->spec_ref);
    IndexSpec *execution_spec = StrongRef_Get(execution_ref);
    if (!execution_spec) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_DROPPED_BACKGROUND,
                                       "The index was dropped while the cursor was idle");
      // Reply before disposing: the cursor may hold the only request ref, so
      // freeing first would UAF the QueryRequest reply-mode read inside
      // AREQ_ReplyErrorOrDefer.
      AREQ_ReplyErrorOrDefer(req, ctx);
      AREQ_CursorEndOfCycle(req, cursor, true);
      return;
    }

    if (!IsInternal(req)) {
      IndexSpec_IncrQueryCounter(execution_spec);
    }

    if (hasLoader) { // Quick check if the cursor has loaders.
      bool isSetForBackground = reqFlags & QEXEC_F_RUN_IN_BACKGROUND;
      if (bg && !isSetForBackground) {
        // Reset loaders to run in background
        SetLoadersForBG(AREQ_QueryProcessingCtx(req));
        // Mark the request as set to run in background
        AREQ_AddRequestFlags(req, QEXEC_F_RUN_IN_BACKGROUND);
      } else if (!bg && isSetForBackground) {
        // Reset loaders to run in main thread
        SetLoadersForMainThread(AREQ_QueryProcessingCtx(req));
        // Mark the request as set to run in main thread
        AREQ_RemoveRequestFlags(req, QEXEC_F_RUN_IN_BACKGROUND);
      }
    }
  }

  if (initClock) {
    rs_wall_clock_init(&req->profileClocks.initClock); // Reset the clock for the current cursor read
  }

  if (req) {
    // Lend this read's ctx to the sctx for the cycle (loader GIL lock and
    // keyspace loads read it); runCursor returns the loan before the cycle
    // ends.
    RS_ASSERT(AREQ_SearchCtx(req)->redisCtx == NULL); // parked with no loan
    AREQ_SearchCtx(req)->redisCtx = ctx;
    RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
    runCursor(reply, cursor, count);
    RedisModule_EndReply(reply);
  } else {
    // TODO: run hybrid cursor - this needs to be implemented for the coordinator
  }
  if (has_spec) {
    IndexSpecRef_Release(execution_ref);
  }
}

typedef struct {
  RedisModuleBlockedClient *bc;
  Cursor *cursor;
  size_t count;
} CursorReadCtx;

static void cursorRead_ctx(CursorReadCtx *cr_ctx) {
  // Keeps the index open until the read's async pool is freed, after the client is unblocked.
  StrongRef index_ref = {0};
  if (cursor_HasSpecWeakRef(cr_ctx->cursor)) {
    index_ref = WeakRef_Promote(cr_ctx->cursor->spec_ref);
  }
  RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(cr_ctx->bc);
  // Optimization (mirrors AREQ_Execute_Callback): if the timer fired while
  // we were queued, FAIL already replied and can close the cursor immediately.
  // RETURN_STRICT still runs the read so it can store a cursor-shaped timeout
  // reply and park/free the cursor before the timeout callback replies.
  AREQ *req = Cursor_AREQ(cr_ctx->cursor);
  RS_ASSERT(req);
  // Picked up from the job queue: a timeout from here on is attributed to PIPELINE
  // (no-op if already timed out while queued, via the SetExecutionStage freeze).
  AREQ_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_PIPELINE);
  // A paused cursor must have released the spec lock at the end of the
  // previous read cycle.
  IndexSpec_AssertLockNotHeld();
  if (!QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits) ||
      AREQ_RequiresThreadsSyncResults(req)) {
    cursorRead(ctx, cr_ctx->cursor, cr_ctx->count, true);
  } else {
    AREQ_CursorEndOfCycle(req, cr_ctx->cursor, true);
  }
  RedisModule_FreeThreadSafeContext(ctx);
  // The cycle only recorded the cursor's disposition, so the request outlives the unblock.
  RedisSearchDiskAsyncReadPool asyncPool =
      StrongRef_Get(index_ref) ? SearchCtx_TakeAsyncPool(AREQ_SearchCtx(req)) : NULL;
  RedisModule_BlockedClientMeasureTimeEnd(cr_ctx->bc);
  void *privdata = RedisModule_BlockClientGetPrivateData(cr_ctx->bc);
  RedisModule_UnblockClient(cr_ctx->bc, privdata);
  rm_free(cr_ctx);
  IndexResultAsyncRead_DrainAndFreePool(asyncPool);
  if (index_ref.rm) {
    StrongRef_Release(index_ref);
  }
}

/* Coordinator blocking FT.CURSOR READ job (every timeout policy). Mirrors
 * cursorRead_ctx, plus the RETURN_STRICT owner latch: the cursor was taken on
 * the main thread at dispatch, so the timeout callback can win the race for
 * the read before this job is dequeued. RETURN cycles have no timer and
 * always run the read, replying inline through the thread-safe ctx. */
static void coordCursorRead_ctx(void *p) {
  CursorReadCtx *cr_ctx = p;
  RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(cr_ctx->bc);
  Cursor *cursor = cr_ctx->cursor;
  AREQ *req = Cursor_AREQ(cursor);
  RS_ASSERT(req);
  // Picked up from the job queue: a timeout from here on is attributed to
  // PIPELINE (no-op if already timed out while queued, via the freeze).
  AREQ_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_PIPELINE);
  // The per-read RETURN_STRICT reset already ran on the main thread at dispatch.
  if (AREQ_RequiresThreadsSyncResults(req) &&
      !QueryRequest_TryOwnStrictRead(&req->base, QUERY_REQUEST_READ_OWNER_BG)) {
    // RETURN_STRICT: the timeout callback fired before this job was dequeued,
    // won the owner latch, and already replied with a depleted cursor. Free
    // the taken cursor; store nothing (nobody is waiting).
    AREQ_CursorEndOfCycle(req, cursor, true);
  } else if (!QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits) ||
             AREQ_RequiresThreadsSyncResults(req)) {
    // RETURN (no timer) always runs the read and replies inline through the
    // thread-safe ctx; FAIL bails and drops the cursor if the timer already
    // replied; RETURN_STRICT (latch won) always runs the read so it can store
    // a cursor-shaped reply, signal a waiting timeout callback, and park/free
    // the cursor.
    cursorRead(ctx, cursor, cr_ctx->count, false);
  } else {
    AREQ_CursorEndOfCycle(req, cursor, true);
  }
  RedisModule_FreeThreadSafeContext(ctx);
  RedisModule_BlockedClientMeasureTimeEnd(cr_ctx->bc);
  void *privdata = RedisModule_BlockClientGetPrivateData(cr_ctx->bc);
  RedisModule_UnblockClient(cr_ctx->bc, privdata);
  rm_free(cr_ctx);
}

/* Block the client with the taken cursor's request as private data and dispatch a
 * slim coordCursorRead_ctx job to the coordinator pool. RETURN_STRICT passes
 * reply/timeout callbacks and a timer; FAIL passes a timeout callback and a
 * timer, and RETURN passes none: for both the BG job replies inline through a
 * thread-safe ctx. */
static int cursorReadDispatchTaken(RedisModuleCtx *ctx, Cursor *cursor, long long count,
                                   RedisModuleCmdFunc reply_cb, RedisModuleCmdFunc timeout_cb,
                                   rs_wall_clock_ms_t timeout_ms) {
  AREQ *req = Cursor_AREQ(cursor);
  RS_ASSERT(req);
  RedisModuleBlockedClient *bc =
      BlockCursorClientWithTimeout(ctx, cursor, &req->base, reply_cb, timeout_cb, timeout_ms);
  CursorReadCtx *cr_ctx = rm_new(CursorReadCtx);
  cr_ctx->bc = bc;
  cr_ctx->cursor = cursor;
  cr_ctx->count = count;
  ConcurrentSearch_ThreadPoolRun(coordCursorRead_ctx, cr_ctx);
  return REDISMODULE_OK;
}

/**
 * Check whether a shard cursor's index is disk (flex) backed. The AREQ's
 * sctx->spec is a raw pointer that dangles if the index was dropped while the
 * cursor was idle, so the spec is inspected through the cursor's weak ref.
 * Returns false when the index is gone — callers fall through and cursorRead
 * replies with the canonical "index was dropped" error.
 */
static bool cursorIsDiskBacked(const Cursor *cursor) {
  if (!cursor_HasSpecWeakRef(cursor)) {
    return false;
  }
  StrongRef check_ref = IndexSpecRef_Promote(cursor->spec_ref);
  const IndexSpec *liveSpec = StrongRef_Get(check_ref);
  if (!liveSpec) {
    return false;
  }
  const bool isDisk = liveSpec->diskSpec != NULL;
  IndexSpecRef_Release(check_ref);
  return isDisk;
}

static void setCursorRequestTimeoutPolicy(AREQ *req, RSTimeoutPolicy policy) {
  req->base.limits.timeout.config.timeoutPolicy = policy;
  req->pipeline.qctx.timeoutPolicy = policy;
}

static void restoreCursorTimeoutConfig(const Cursor *cursor, AREQ *req) {
  RS_ASSERT(cursor->queryTimeoutMS <= LLONG_MAX);
  const long long cursorTimeoutMS = (long long)cursor->queryTimeoutMS;
  const bool restorePolicy = req->base.limits.timeout.config.timeoutPolicy != cursor->queryTimeoutPolicy;
  const bool restoreTimeout = req->base.limits.timeout.config.queryTimeoutMS != cursorTimeoutMS;
  if (!restorePolicy && !restoreTimeout) {
    return;
  }

  if (restorePolicy) {
    RS_ASSERT(cursor->queryTimeoutPolicy == TimeoutPolicy_ReturnStrict);
    RS_ASSERT(req->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_Return);
    setCursorRequestTimeoutPolicy(req, cursor->queryTimeoutPolicy);
    req->base.async.requiresAggregateResultsSync = true;
  }

  req->base.limits.timeout.config.queryTimeoutMS = cursorTimeoutMS;
}

static void fallbackCursorToReturn(const Cursor *cursor, AREQ *req) {
  RS_ASSERT(req->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_ReturnStrict);
  RS_ASSERT(cursor->queryTimeoutPolicy == TimeoutPolicy_ReturnStrict);

  setCursorRequestTimeoutPolicy(req, TimeoutPolicy_Return);

  // Inline execution has no blocked-client timeout callback, so the
  // RETURN_STRICT result-claim and safe-loader handshakes must no longer run.
  req->base.async.requiresAggregateResultsSync = false;
  RS_AtomicBoolStoreRelaxed(&req->base.async.aggregatingResults, false);
  req->base.async.aggregateResultsClaimLost = false;
  pthread_mutex_lock(&req->base.async.aggregateResultsLock);
  req->base.async.aggregateResultsDone = false;
  req->base.async.safeLoadersHoldingGIL = 0;
  pthread_mutex_unlock(&req->base.async.aggregateResultsLock);
  RPSafeLoader_SetSyncCtx(AREQ_QueryProcessingCtx(req), NULL);
}

// Coordinator blocked-client callbacks (coord/dist_aggregate.c), used when the
// taken cursor is a coordinator (RPNet) cursor.
int DistAggregateReplyCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int DistAggregateTimeoutFailCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int DistCursorReadTimeoutReturnStrictCallback(RedisModuleCtx *ctx, RedisModuleString **argv,
                                              int argc);

/**
 * FT.CURSOR READ {index} {CID} {COUNT} [MAXIDLE]
 *
 * The single READ handler for every flow: COUNT is parsed and the cursor taken
 * on the main thread, then coordinator-list cursors dispatch a slim read job
 * to the coordinator pool, shard cursors block and dispatch to the workers
 * pool, and non-blockable / workers-off contexts read inline.
 */
int RSCursorReadCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc < 4) {
    return RedisModule_WrongArity(ctx);
  }

  long long cid;
  if (RedisModule_StringToLongLong(argv[3], &cid) != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "Bad cursor ID");
  }

  long long count = 0;
  if (argc > 5) {
    // e.g. 'COUNT <timeout>'
    // Verify that the 4'th argument is `COUNT`.
    const char *count_str = RedisModule_StringPtrLen(argv[4], NULL);
    if (strcasecmp(count_str, "count") != 0) {
      return RedisModule_ReplyWithErrorFormat(ctx, "Unknown argument `%s`", count_str);
    }

    if (RedisModule_StringToLongLong(argv[5], &count) != REDISMODULE_OK) {
      const char *bad = RedisModule_StringPtrLen(argv[5], NULL);
      return RedisModule_ReplyWithErrorFormat(ctx, "Bad value for COUNT: `%s`", bad);
    }
  }

  Cursor *cursor = Cursors_TakeForExecution(GetGlobalCursor(cid), cid);
  if (cursor == NULL) {
    return RedisModule_ReplyWithErrorFormat(ctx, "Cursor not found, id: %lld", cid);
  }

  AREQ *cursor_req = Cursor_AREQ(cursor);
  if (cursor_req) {
    // Inline reads may temporarily cap or change the timeout configuration. Restore the cursor's
    // sticky values before choosing how to execute the next read.
    restoreCursorTimeoutConfig(cursor, cursor_req);

    // Apply the foreground cap before BeginCycle derives this read's clock deadline.
    if (RSConfig_CapQueryTimeoutToForegroundLimit(&cursor_req->base.limits.timeout.config.queryTimeoutMS)) {
      cursor_req->stateflags |= QEXEC_S_MAX_TIMEOUT_CAPPED;
    }

    // A cursor can alternate between workers and inline execution across READs.
    // Do not retain the previous dispatch's encoding choice or infer its origin
    // from IsAggregate: that flag is cleared when a cursor is resumed.
    cursor_req->encodeReplyInBackground = false;
  }

  if (CURSOR_IS_COORD(cursor->id) &&
      !(RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_DENY_BLOCKING)) {
    // Coordinator cursor: the read pulls from the shards over the network, so
    // it is always dispatched to the coordinator pool, independent of the
    // WORKERS config. The cursor always carries its request — the only cursors
    // without one (single-cursor hybrid) are not user-reachable.
    AREQ *req = Cursor_AREQ(cursor);
    RS_ASSERT(req != NULL);
    req->encodeReplyInBackground = cursor->queryTimeoutPolicy == TimeoutPolicy_Fail;
    RedisModuleCmdFunc replyCallback = NULL;
    RedisModuleCmdFunc timeoutCallback = NULL;
    rs_wall_clock_ms_t timeoutMS = 0;
    if (cursor->queryTimeoutPolicy != TimeoutPolicy_Return) {
      // Apply the foreground cap to the blocked-client timer budget. The
      // cursor cached its queryTimeoutMS at WITHCURSOR time; tightening
      // search-_max-foreground-timeout-limit (or disabling workers) between
      // cursor open and this READ must shrink both the execution deadline
      // (capped in runCursor) and the coordinator-side timer here.
      long long capped = cursor->queryTimeoutMS > (size_t)LLONG_MAX
                           ? LLONG_MAX
                           : (long long)cursor->queryTimeoutMS;
      if (RSConfig_CapQueryTimeoutToForegroundLimit(&capped)) {
        RedisModule_Log(ctx, "verbose",
          "FT.CURSOR READ: coordinator blocked-client timer capped by "
          "_MAX_FOREGROUND_TIMEOUT_LIMIT (from %zu ms to %lld ms)",
          cursor->queryTimeoutMS, capped);
      }
      replyCallback = req->encodeReplyInBackground ? NULL : DistAggregateReplyCallback;
      timeoutCallback = (cursor->queryTimeoutPolicy == TimeoutPolicy_Fail)
          ? DistAggregateTimeoutFailCallback
          : DistCursorReadTimeoutReturnStrictCallback;
      timeoutMS = (rs_wall_clock_ms_t)capped;
    }
    QueryRequestLimits_BeginCycle(&req->base.limits, timeoutCallback
                                                         ? QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT
                                                         : QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE);
    // Reused cursor AREQ: a prior read left the marker at PIPELINE/REPLY, so
    // reset it to QUEUE after selecting the new cycle's source; the BG job
    // advances it back to PIPELINE at pickup. A timed-out RETURN_STRICT read
    // depletes its cursor, so the freeze cannot swallow this store on a live cursor.
    AREQ_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_QUEUE);
    return cursorReadDispatchTaken(ctx, cursor, count, replyCallback, timeoutCallback, timeoutMS);
  }

  if (RunInThread(ctx)) {
    // Shard/standalone path: block and dispatch to worker. Non-RETURN policies arm
    // the blocked-client timer with reply/timeout callbacks.
    AREQ *req = Cursor_AREQ(cursor);
    RS_ASSERT(req != NULL);
    // FAIL reads serialize on the worker while the blocked-client deadline remains active.
    req->encodeReplyInBackground = cursor->queryTimeoutPolicy == TimeoutPolicy_Fail &&
                                   !CURSOR_IS_COORD(cursor->id) && !IsCoordinator(req);
    RedisModuleCmdFunc replyCallback = NULL;
    RedisModuleCmdFunc timeoutCallback = NULL;
    rs_wall_clock_ms_t timeoutMS = 0;
    if (cursor->queryTimeoutPolicy != TimeoutPolicy_Return) {
      // Cursor cache is the snapshot frozen at AREQ_StartCursor; must agree with the request timeout configuration.
      RS_ASSERT(cursor->queryTimeoutMS == (size_t)req->base.limits.timeout.config.queryTimeoutMS);
      RS_ASSERT(cursor->queryTimeoutPolicy == req->base.limits.timeout.config.timeoutPolicy);
      if (cursor->queryTimeoutPolicy == TimeoutPolicy_ReturnStrict) {
        // Shard/standalone RETURN_STRICT cursor reads bypass coordCursorReadReturnStrict,
        // so opt into the same per-read worker/timeout claim handshake here.
        // BeginCycle performs the per-read reset.
        req->base.async.requiresAggregateResultsSync = true;
      }
      replyCallback = req->encodeReplyInBackground ? NULL : CursorReadReplyCallback;
      timeoutCallback =
          cursor->queryTimeoutPolicy == TimeoutPolicy_Fail ? CursorReadTimeoutFailCallback
                                                           : CursorReadTimeoutReturnStrictCallback;
      timeoutMS = (rs_wall_clock_ms_t)cursor->queryTimeoutMS;
    }
    QueryRequestLimits_BeginCycle(&req->base.limits, timeoutCallback
                                                         ? QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT
                                                         : QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE);
    // Reused cursor AREQ: a prior read left the marker at PIPELINE/REPLY, so
    // reset it to QUEUE after selecting the new cycle's source; cursorRead_ctx
    // advances it back to PIPELINE at pickup. A timed-out RETURN_STRICT read
    // depletes its cursor, so the freeze cannot swallow this store on a live cursor.
    AREQ_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_QUEUE);
    CursorReadCtx *cr_ctx = rm_new(CursorReadCtx);
    cr_ctx->bc = BlockCursorClientWithTimeout(ctx, cursor, &req->base, replyCallback,
                                              timeoutCallback, timeoutMS);
    cr_ctx->cursor = cursor;
    cr_ctx->count = count;
    workersThreadPool_AddWork((redisearch_thpool_proc)cursorRead_ctx, cr_ctx);
  } else {
    // Inline path: workers disabled, or a context that cannot block
    // (MULTI/EXEC, Lua).

    // Disk (flex) shard cursors must not resume inline: the async-loader
    // pipeline blocks on prefetch completions delivered by the main thread, so
    // a main-thread read would deadlock.
    if (Cursor_AREQ(cursor) && cursorIsDiskBacked(cursor)) {
      // Keep the cursor valid for a later blockable read; only this read is
      // rejected.
      Cursor_Pause(cursor);
      return RedisModule_ReplyWithError(
          ctx,
          "Cursor READ in a context that cannot block (MULTI/EXEC or Lua scripts) is not "
          "supported in Redis Flex");
    }

    AREQ *inline_req = Cursor_AREQ(cursor);
    if (inline_req) {
      if (inline_req->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_ReturnStrict) {
        fallbackCursorToReturn(cursor, inline_req);
      }
      QueryRequestLimits_BeginCycle(&inline_req->base.limits,
                                     QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE);
    }
    cursorRead(ctx, cursor, count, false);
  }

  return REDISMODULE_OK;
}

/**
 * FT.CURSOR PROFILE {index} {CID}
 */
int RSCursorProfileCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc < 4) {
    return RedisModule_WrongArity(ctx);
  }

  long long cid;
  if (RedisModule_StringToLongLong(argv[3], &cid) != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "Bad cursor ID");
  }

  // Return profile
  Cursor *cursor = Cursors_TakeForExecution(GetGlobalCursor(cid), cid);
  if (cursor == NULL) {
    return RedisModule_ReplyWithErrorFormat(ctx, "Cursor not found, id: %d", cid);
  }

  AREQ *req = Cursor_AREQ(cursor);
  if (!IsProfile(req)) {
    Cursor_Pause(cursor); // Pause the cursor again since we are not going to use it, but it's still valid.
    return RedisModule_ReplyWithErrorFormat(ctx, "cursor request is not profile, id: %d", cid);
  }
  // Only internal shard profiling cursors reach here: public
  // `FT.PROFILE ... WITHCURSOR` is rejected before a cursor is created, and such a
  // cursor always carries the spec ref that the promotion below needs.
  RS_ASSERT(cursor_HasSpecWeakRef(cursor));
  // Check if the spec is still valid. The promotion pins the spec until the
  // release below; `spec` is valid exactly within that window.
  StrongRef execution_ref = IndexSpecRef_Promote(cursor->spec_ref);
  IndexSpec *spec = StrongRef_Get(execution_ref);
  if (!spec) {
    // The index was dropped while the cursor was idle.
    // Notify the client that the query was aborted.
    RedisModule_ReplyWithError(ctx, "The index was dropped while the cursor was idle");
  } else {
    // Refresh the background-scan-OOM capture under the held execution
    // reference; the reply path reads only the capture.
    AREQ_QueryProcessingCtx(req)->bgScanOOM |=
        RS_AtomicBoolLoadRelaxed(&spec->scan_failed_OOM);
    // Cursor is freed below; signal cursor exhaustion to the client.
    req->base.cursorInfo.id = 0;
    sendChunk_ReplyOnly_EmptyResults(ctx, req);
    IndexSpecRef_Release(execution_ref);
  }

  // Free the cursor
  Cursor_Free(cursor);

  return REDISMODULE_OK;
}

/**
 * FT.CURSOR DEL {index} {CID}
 */
int RSCursorDelCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc < 4) {
    return RedisModule_WrongArity(ctx);
  }

  long long cid;
  if (RedisModule_StringToLongLong(argv[3], &cid) != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "Bad cursor ID");
  }
  int rc = Cursors_Purge(GetGlobalCursor(cid), cid);
  if (rc != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "Cursor does not exist");
  } else {
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
}

/**
 * FT.CURSOR GC {index}
 */
int RSCursorGCCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }

  // Collect idle cursors from both local and coord lists
  int ret_local = Cursors_CollectIdle(&g_CursorsList);
  int ret_coord = Cursors_CollectIdle(&g_CursorsListCoord);

  // `Cursors_CollectIdle` returns -1 if no cursors were expired (quick check),
  // otherwise it returns the number of collected cursors (which can be 0, if there were no idle+expired cursors).
  // We want to return -1 only if both lists returned -1, otherwise we sum the non-negative results.
  int ret;
  if (ret_local < 0 && ret_coord < 0) {
    ret = -1;
  } else if (ret_local < 0) {
    ret = ret_coord;
  } else if (ret_coord < 0) {
    ret = ret_local;
  } else {
    ret = ret_local + ret_coord;
  }

  return RedisModule_ReplyWithLongLong(ctx, ret);
}

/* ======================= DEBUG ONLY ======================= */

// FT.DEBUG FT.AGGREGATE idx * <DEBUG_TYPE> <DEBUG_TYPE_ARGS> <DEBUG_TYPE> <DEBUG_TYPE_ARGS> ... DEBUG_PARAMS_COUNT 2
// Example:
// FT.AGGREGATE idx * TIMEOUT_AFTER_N 3 DEBUG_PARAMS_COUNT 2
int DEBUG_execCommandCommon(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                             CommandType type, ProfileOptions profileOptions) {
  // Index name is argv[1]
  if (argc < 2) {
    return RedisModule_WrongArity(ctx);
  }

  QueryError status = QueryError_Default();

  AREQ *r = NULL;
  AREQ_Debug_params debug_params = {0};
  int debug_argv_count = 0;
  // debug_req and &debug_req->r are allocated in the same memory block, so it will be freed
  // when AREQ_Free is called
  AREQ_Debug *debug_req = AREQ_Debug_New(argv, argc, &status);
  if (!debug_req) {
    goto error;
  }
  r = &debug_req->r;
  debug_params = debug_req->debug_params;

  debug_argv_count = debug_params.debug_params_count + 2;  // account for `DEBUG_PARAMS_COUNT` `<count>` strings
  // Parsing stops before the debug params: the constructor set the request's
  // `parseArgc` below the debug tail (the holds still cover the full argv).

  if (prepareRequest(&r, ctx, type, profileOptions, &status) != REDISMODULE_OK) {
    RS_ASSERT(r == NULL);
    if (QueryError_GetCode(&status) == QUERY_ERROR_CODE_TIMED_OUT) {
      return replyForPreExecutionTimeout(ctx, argv, argc - debug_argv_count, profileOptions, &status);
    }
    goto error;
  }

  // From here on the request owns the error slot: warnings raised while building the plan (e.g.
  // max prefix expansions) must reach the reply through the pipeline's qctx->err.
  if (rejectUserCursorOnDisk(argv, r, type, &r->base.reply.err) != REDISMODULE_OK) {
    goto error;
  }

  if (buildPipelineAndExecute(r, ctx, &r->base.reply.err) != REDISMODULE_OK) {
    goto error;
  }

  return REDISMODULE_OK;

error: {
  QueryError *failure = r ? &r->base.reply.err : &status;
  int rc = QueryError_ReplyAndClear(ctx, failure);
  if (r) {
    AREQ_Free(r);
  }
  return rc;
}
}

/**DEBUG COMMANDS - not for production! */
int DEBUG_RSAggregateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  ProfileOptions profileOptions = EXEC_DEBUG;
  return DEBUG_execCommandCommon(ctx, argv, argc, COMMAND_AGGREGATE, profileOptions);
}

int DEBUG_RSSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  ProfileOptions profileOptions = EXEC_DEBUG;
  return DEBUG_execCommandCommon(ctx, argv, argc, COMMAND_SEARCH, profileOptions);
}
