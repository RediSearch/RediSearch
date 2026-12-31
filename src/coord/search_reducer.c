/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include "search_reducer.h"
#include "result_processor.h"
#include "search_result_ffi.h"
#include "aggregate/aggregate.h"
#include "aggregate/aggregate_debug.h"
#include "aggregate/aggregate_exec_common.h"
#include "concurrent_ctx.h"
#include "debug_commands.h"
#include "dist_profile.h"
#include "fast_float/fast_float_strtod.h"
#include "info/global_stats.h"
#include "query_error_ffi.h"
#include "query_memory.h"
#include "reply.h"
#include "resp3.h"
#include "rmr/reply.h"
#include "util/arr/arr.h"
#include <math.h>
#include <string.h>
#ifdef ENABLE_ASSERT
#include <unistd.h>
#endif

typedef struct {
  char *id;
  size_t idLen;
  double score;
  MRReply *explainScores;
  MRReply *fields;
  MRReply *payload;
  const char *sortKey;
  size_t sortKeyLen;
  double sortKeyNum;
} searchResult;

typedef struct {
  int step;  // offset for next reply
  int score;
  int firstField;
  int payload;
  int sortKey;
} searchReplyOffsets;

typedef struct searchReducerCtx {
  MRReply *fieldNames;
  MRReply *lastError;
  searchRequestCtx *searchCtx;
  size_t totalReplies;
  bool errorOccurred;
  searchReplyOffsets offsets;

  specialCaseCtx *reduceSpecialCaseCtxKnn;
  specialCaseCtx *reduceSpecialCaseCtxSortby;

  // Bit per QueryWarningCode seen in the shards' replies.
  uint32_t warningCodes;
  // First shard warning that has no code (e.g. an indexing failure), relayed verbatim. Points into
  // a reply that outlives the reducer.
  MRReply *uncodedWarning;

  // Whether merging checks memory per row (mergeRowShouldStop).
  bool rowStopChecks;
  QueryProcessingCtx qctx;
  RLookup lookup;
  const RLookupKey *sortKeys[2];
  const RLookupKey *knnKeys[2];
  arrayof(SearchResult *) results;
  MRReply **replies;
  bool stoppedBeforeReducing;
} searchReducerCtx;

// Per merged row, so one large shard reply cannot run far past the limit before the reducer's
// read after that reply.
static bool mergeRowShouldStop(searchReducerCtx *rCtx) {
  return rCtx->rowStopChecks && QueryMemory_Checkpoint(&rCtx->searchCtx->base.limits);
}

static int searchResultReducer(searchRequestCtx *req, int count, MRReply **replies,
                               bool fromTimeout);

void CoordSearchReducer_Free(searchRequestCtx *r) {
  searchReducerCtx *rctx = r->rctx;
  if (rctx) {
    QITR_FreeChain(&rctx->qctx);
    RLookup_Cleanup(&rctx->lookup);
    if (rctx->results) {
      for (size_t i = 0; i < array_len(rctx->results); ++i) {
        SearchResult_Destroy(rctx->results[i]);
        rm_free(rctx->results[i]);
      }
      array_free(rctx->results);
    }
    rm_free(rctx);
  }
}

searchResult *newResult_resp2(searchResult *cached, MRReply *arr, size_t j,
                              searchReplyOffsets *offsets, int explainScores) {
  int scoreOffset = offsets->score;
  int fieldsOffset = offsets->firstField;
  int payloadOffset = offsets->payload;
  int sortKeyOffset = offsets->sortKey;
  searchResult *res = cached ? cached : rm_malloc(sizeof *res);
  res->sortKey = NULL;
  res->sortKeyNum = HUGE_VAL;
  if (MRReply_Type(MRReply_ArrayElement(arr, j)) != MR_REPLY_STRING) {
    res->id = NULL;
    return res;
  }
  res->id = (char *)MRReply_String(MRReply_ArrayElement(arr, j), &res->idLen);
  if (!res->id) {
    return res;
  }
  // parse score
  if (explainScores) {
    MRReply *scoreReply = MRReply_ArrayElement(arr, j + scoreOffset);
    if (MRReply_Type(scoreReply) != MR_REPLY_ARRAY) {
      res->id = NULL;
      return res;
    }
    if (MRReply_Length(scoreReply) != 2) {
      res->id = NULL;
      return res;
    }
    if (!MRReply_ToDouble(MRReply_ArrayElement(scoreReply, 0), &res->score)) {
      res->id = NULL;
      return res;
    }
    res->explainScores = MRReply_ArrayElement(scoreReply, 1);
    // Parse scores only if they were are part of the shard's response.
  } else if (scoreOffset > 0 &&
             !MRReply_ToDouble(MRReply_ArrayElement(arr, j + scoreOffset), &res->score)) {
    res->id = NULL;
    return res;
  }
  // get fields
  res->fields = fieldsOffset > 0 ? MRReply_ArrayElement(arr, j + fieldsOffset) : NULL;
  // get payloads
  res->payload = payloadOffset > 0 ? MRReply_ArrayElement(arr, j + payloadOffset) : NULL;
  if (sortKeyOffset > 0) {
    res->sortKey = MRReply_String(MRReply_ArrayElement(arr, j + sortKeyOffset), &res->sortKeyLen);
  }
  if (res->sortKey) {
    if (res->sortKey[0] == '#') {
      char *endptr;
      res->sortKeyNum = fast_float_strtod(res->sortKey + 1, &endptr);
      RS_ASSERT(endptr == res->sortKey + res->sortKeyLen);
    }
  }
  return res;
}

searchResult *newResult_resp3(searchResult *cached, MRReply *results, size_t j,
                              searchReplyOffsets *offsets, bool explainScores,
                              specialCaseCtx *reduceSpecialCaseCtxSortBy) {
  searchResult *res = cached ? cached : rm_malloc(sizeof *res);
  res->sortKey = NULL;
  res->sortKeyNum = HUGE_VAL;

  MRReply *result_j = MRReply_ArrayElement(results, j);
  if (MRReply_Type(result_j) != MR_REPLY_MAP) {
    res->id = NULL;
    return res;
  }

  MRReply *result_id = MRReply_MapElement(result_j, "id");
  if (!result_id || MRReply_Type(result_id) != MR_REPLY_STRING) {
    // We crash in development env, and return NULL (such that an error is raised)
    // in production.
    RS_LOG_ASSERT_FMT(false, "Expected id %zu to exist, and be a string", j);
    res->id = NULL;
    return res;
  }
  res->id = (char *)MRReply_String(result_id, &res->idLen);
  if (!res->id) {
    return res;
  }

  // parse score
  MRReply *score = MRReply_MapElement(result_j, "score");
  if (explainScores) {
    RS_ASSERT(score && MRReply_Length(score) == SCORE_WITH_EXPLAIN_REPLY_LEN);
    if (MRReply_Type(score) != MR_REPLY_ARRAY) {
      res->id = NULL;
      return res;
    }
    if (!MRReply_ToDouble(MRReply_ArrayElement(score, 0), &res->score)) {
      res->id = NULL;
      return res;
    }
    res->explainScores = MRReply_ArrayElement(score, 1);

  } else if (offsets->score > 0 && !MRReply_ToDouble(score, &res->score)) {
    res->id = NULL;
    return res;
  }

  // get fields
  res->fields = MRReply_MapElement(result_j, "extra_attributes");

  // get payloads
  res->payload = MRReply_MapElement(result_j, "payload");

  if (offsets->sortKey > 0) {
    MRReply *sortkey = NULL;
    if (reduceSpecialCaseCtxSortBy) {
      MRReply *require_fields = MRReply_MapElement(result_j, "required_fields");
      if (require_fields) {
        sortkey = MRReply_MapElement(require_fields, reduceSpecialCaseCtxSortBy->sortby.sortKey);
      }
    }
    if (!sortkey) {
      // If sortkey is the only special case, it will not be in the required_fields map
      sortkey = MRReply_MapElement(result_j, "sortkey");
    }
    if (!sortkey) {
      // Fail if sortkey is required but not found
      res->id = NULL;
      return res;
    }
    if (sortkey) {
      res->sortKey = MRReply_String(sortkey, &res->sortKeyLen);
      if (res->sortKey) {
        if (res->sortKey[0] == '#') {
          char *endptr;
          res->sortKeyNum = fast_float_strtod(res->sortKey + 1, &endptr);
          RS_ASSERT(endptr == res->sortKey + res->sortKeyLen);
        }
      }
    }
  }

  return res;
}

static void getReplyOffsets(const searchRequestCtx *ctx, searchReplyOffsets *offsets) {

  /**
   * Reply format
   *
   * ID
   * SCORE         ---| optional - only if WITHSCORES was given, or SORTBY section was not given.
   * Payload
   * Sort field    ---|
   * ...              | special cases - SORTBY, TOPK. Sort key is always first for backwards
   * compatibility.
   * ...           ---|
   * First field
   *
   *
   */

  if (ctx->withScores || !ctx->withSortby) {
    offsets->step = 3;  // 1 for key, 1 for score, 1 for fields
    offsets->score = 1;
    offsets->firstField = 2;
  } else {
    offsets->score = -1;
    offsets->step = 2;  // 1 for key, 1 for fields
    offsets->firstField = 1;
  }
  offsets->payload = -1;
  offsets->sortKey = -1;

  if (ctx->withPayload) {  // save an extra step for payloads
    offsets->step++;
    offsets->payload = offsets->firstField;
    offsets->firstField++;
  }

  // Update the offsets for the special case after determining score, payload, field.
  size_t specialCaseStartOffset = offsets->firstField;
  size_t specialCasesMaxOffset = 0;
  if (ctx->specialCases) {
    size_t nSpecialCases = array_len(ctx->specialCases);
    for (size_t i = 0; i < nSpecialCases; i++) {
      switch (ctx->specialCases[i]->specialCaseType) {
        case SPECIAL_CASE_KNN: {
          ctx->specialCases[i]->knn.offset += specialCaseStartOffset;
          specialCasesMaxOffset = MAX(specialCasesMaxOffset, ctx->specialCases[i]->knn.offset);
          break;
        }
        case SPECIAL_CASE_SORTBY: {
          ctx->specialCases[i]->sortby.offset += specialCaseStartOffset;
          offsets->sortKey = ctx->specialCases[i]->sortby.offset;
          specialCasesMaxOffset = MAX(specialCasesMaxOffset, ctx->specialCases[i]->sortby.offset);
          break;
        }
        case SPECIAL_CASE_NONE:
        default:
          break;
      }
    }
  }

  if (specialCasesMaxOffset > 0) {
    offsets->firstField = specialCasesMaxOffset + 1;
    offsets->step = offsets->firstField + 1;
  } else if (ctx->withSortingKeys) {
    offsets->step++;
    offsets->sortKey = offsets->firstField++;
  }

  // nocontent - one less field, and the offset is -1 to avoid parsing it
  if (ctx->noContent) {
    offsets->step--;
    offsets->firstField = -1;
  }
}

static double parseNumeric(const char *str) {
  RS_ASSERT(str[0] == '#');
  char *eptr;
  double d = fast_float_strtod(str + 1, &eptr);
  RS_ASSERT(eptr != str + 1 && *eptr == 0);
  return d;
}

static void collectShardWarnings(searchReducerCtx *rCtx, MRReply *warnings) {
  const size_t len = MRReply_Length(warnings);
  for (size_t i = 0; i < len; ++i) {
    MRReply *warning = MRReply_ArrayElement(warnings, i);
    const QueryWarningCode code =
        QueryWarningCode_GetCodeFromMessage(MRReply_String(warning, NULL));
    if (code != QUERY_WARNING_CODE_OK) {
      rCtx->warningCodes |= 1u << code;
    } else if (!rCtx->uncodedWarning) {
      rCtx->uncodedWarning = warning;
    }
  }
}

#ifdef ENABLE_ASSERT
// Helper function to check and pause before reducing a result (for testing coordinator timeout
// during reduce)
static void debugCheckAndPauseBeforeReduce(searchReducerCtx *rCtx) {
  int currentCount = CoordReduceDebugCtx_GetReduceCount();
  int pauseBeforeN = CoordReduceDebugCtx_GetPauseBeforeN();
  if (pauseBeforeN > 0 && currentCount == pauseBeforeN - 1) {
    // Pause before the Nth result (1-based index)
    CoordReduceDebugCtx_SetPause(true);
    while (CoordReduceDebugCtx_IsPaused()) {
      // Check if timed out - break to avoid deadlock with timeout callback
      // (timeout callback waits for reducer to complete, but we're paused)
      if (QueryRequestLimits_IsBlockedClientTimedOut(&rCtx->searchCtx->base.limits)) {
        CoordReduceDebugCtx_SetPause(false);
        break;
      }
      usleep(1000);  // Spin-wait with 1ms sleep
    }
  }
}
#endif

/* MRCtx owns the immutable reply backing until request cleanup. A coordinator
 * docId is a (reply index, row ordinal) locator, never a local document-table id.
 * This keeps payloads, explanations and nested RESP values lossless without
 * copying every candidate's output fields into a second representation. */
typedef struct {
  ResultProcessor base;
  searchReducerCtx *ctx;
  uint32_t count;
  uint32_t shard;
  size_t row;
  MRReply *current;
  bool fromTimeout;
} RPSearchReply;

static MRReply *searchReplyBody(const searchRequestCtx *req, MRReply *reply) {
  if (!reply || MRReply_Type(reply) == MR_REPLY_ERROR || !req->profileArgs) return reply;
  return MRCtx_GetCommandProtocol(req->mrctx) == 3 ? MRReply_MapElement(reply, "Results")
                                                   : MRReply_ArrayElement(reply, 0);
}

static void searchResultView(searchReducerCtx *ctx, const SearchResult *row, searchResult *view) {
  uint64_t locator = SearchResult_GetDocId(row);
  MRReply *body = searchReplyBody(ctx->searchCtx, ctx->replies[locator >> 32]);
  uint32_t offset = (uint32_t)locator;
  *view = (searchResult){0};
  if (MRReply_Type(body) == MR_REPLY_MAP) {
    newResult_resp3(view, MRReply_MapElement(body, "results"), offset, &ctx->offsets,
                    ctx->searchCtx->withExplainScores, ctx->reduceSpecialCaseCtxSortby);
  } else {
    newResult_resp2(view, body, 1 + (size_t)offset * ctx->offsets.step, &ctx->offsets,
                    ctx->searchCtx->withExplainScores);
  }
}

static bool needsKnnSelection(const searchReducerCtx *ctx) {
  return ctx->reduceSpecialCaseCtxKnn && ctx->reduceSpecialCaseCtxKnn->knn.shouldSort;
}

static bool searchRowDistance(searchReducerCtx *ctx, const SearchResult *row,
                              const searchResult *view, double *distance) {
  uint64_t locator = SearchResult_GetDocId(row);
  MRReply *body = searchReplyBody(ctx->searchCtx, ctx->replies[locator >> 32]);
  MRReply *value;
  knnContext *knn = &ctx->reduceSpecialCaseCtxKnn->knn;
  // WITHSORTKEYS can move the shared distance field out of required_fields.
  // The normal sort-key decoder already handles both wire representations.
  if (ctx->reduceSpecialCaseCtxSortby && view->sortKey &&
      !strcmp(ctx->reduceSpecialCaseCtxSortby->sortby.sortKey, knn->fieldName)) {
    *distance = view->sortKeyNum;
    return true;
  }
  if (MRReply_Type(body) == MR_REPLY_MAP) {
    MRReply *fields = MRReply_MapElement(
        MRReply_ArrayElement(MRReply_MapElement(body, "results"), (uint32_t)locator),
        "required_fields");
    if (!fields || !(value = MRReply_MapElement(fields, knn->fieldName))) return false;
  } else {
    value =
        MRReply_ArrayElement(body, 1 + (size_t)(uint32_t)locator * ctx->offsets.step + knn->offset);
  }
  RS_ASSERT(value && MRReply_Type(value) == MR_REPLY_STRING);
  *distance = parseNumeric(MRReply_String(value, NULL));
  return true;
}

// Whether merging replies should end, on a blocked-client timeout or on memory, read once per
// reply merged but the last: after it serializeSearchReply reads for ON_OOM FAIL, and under RETURN
// the reply loops cut by their own reads. A stop requested before reducing (by the fan-out)
// already discarded the replies that landed after it, so the ones kept are merged. The timeout
// callback owns the reply, so a fired blocked-client timeout does not stop its own merge and
// memory is not read again, but a memory stop requested meanwhile still does: it must not leave
// the main thread merging every queued shard reply.
static inline bool replyMergeShouldStop(searchRequestCtx *req, bool stoppedBeforeReducing,
                                        bool lastReply, bool fromTimeout) {
  QueryRequestLimits *limits = &req->base.limits;
  if (fromTimeout) {
    return !stoppedBeforeReducing && QueryRequestLimits_IsMemoryStopped(limits);
  }
  return QueryRequestLimits_IsBlockedClientTimedOut(limits) ||
         (!stoppedBeforeReducing && !lastReply && QueryMemory_CheckpointExact(limits));
}

static int searchReplyNext(ResultProcessor *base, SearchResult *row) {
  RPSearchReply *source = (RPSearchReply *)base;
  searchReducerCtx *ctx = source->ctx;
  while (source->shard < source->count) {
    {
      if (!source->current) {
        if (ctx->searchCtx->profileArgs &&
            MRReply_Type(ctx->replies[source->shard]) == MR_REPLY_ERROR) {
          ++source->shard;
          continue;
        }
        MRReply *body = searchReplyBody(ctx->searchCtx, ctx->replies[source->shard]);
        if (!body || MRReply_Type(body) == MR_REPLY_ERROR ||
            (MRReply_Type(body) != MR_REPLY_MAP &&
             (MRReply_Type(body) != MR_REPLY_ARRAY || !MRReply_Length(body)))) {
          goto next_shard;
        }
        source->current = body;
        if (MRReply_Type(body) == MR_REPLY_MAP) {
          MRReply *warning = MRReply_MapElement(body, "warning");
          RS_LOG_ASSERT(warning && MRReply_Type(warning) == MR_REPLY_ARRAY,
                        "invalid warning record");
          collectShardWarnings(ctx, warning);
          MRReply *total = MRReply_MapElement(body, "total_results");
          if ((!total && !needsKnnSelection(ctx)) || !MRReply_MapElement(body, "results")) {
            ctx->errorOccurred = true;
            goto next_shard;
          }
          if (!needsKnnSelection(ctx)) ctx->totalReplies += MRReply_Integer(total);
          source->row = 0;
        } else {
          if (!needsKnnSelection(ctx))
            ctx->totalReplies += MRReply_Integer(MRReply_ArrayElement(body, 0));
          source->row = 0;
        }
      }
      MRReply *body = source->current;
      bool resp3 = MRReply_Type(body) == MR_REPLY_MAP;
      MRReply *rows = resp3 ? MRReply_MapElement(body, "results") : body;
      RS_ASSERT(MRReply_Type(rows) == MR_REPLY_ARRAY);
      size_t len = MRReply_Length(rows);
      size_t step = resp3 ? 1 : ctx->offsets.step;
      size_t offset = resp3 ? source->row : 1 + source->row * step;
      if (offset < len) {
        if (mergeRowShouldStop(ctx)) return RS_RESULT_EOF;
        // Shard row counts are bounded by MAX_SEARCH_REQUEST_RESULTS.
        if (source->row > UINT32_MAX) {
          ctx->errorOccurred = true;
          goto next_shard;
        }
        if (step > len - offset) {
          ctx->errorOccurred = true;
          goto next_shard;
        }
        SearchResult_SetDocId(row, ((uint64_t)source->shard << 32) | source->row++);
        searchResult view;
        searchResultView(ctx, row, &view);
#ifdef ENABLE_ASSERT
        debugCheckAndPauseBeforeReduce(ctx);
#endif
        if (!view.id) {
          ctx->errorOccurred = true;
          if (needsKnnSelection(ctx)) goto next_shard;
          continue;
        }
        RLookupRow *values = SearchResult_GetRowDataMut(row);
        if (needsKnnSelection(ctx)) {
          double distance;
          if (!searchRowDistance(ctx, row, &view, &distance)) {
            ctx->errorOccurred = true;
            goto next_shard;
          }
          RLookup_WriteOwnKey(ctx->knnKeys[0], values, RSValue_NewNumber(distance));
          ctx->totalReplies = MIN(ctx->reduceSpecialCaseCtxKnn->knn.k, ctx->totalReplies + 1);
        }
        // Reply backing outlives the lookup values, including rows buffered by either sorter.
        RLookup_WriteOwnKey(ctx->sortKeys[1], values,
                            RSValue_NewBorrowedString(view.id, view.idLen));
        if (view.sortKey) {
          // Even an empty string has a '$' prefix on the wire.
          if (!view.sortKeyLen) return searchReplyParseError(ctx);
          RS_ASSERT(view.sortKey[0] == '#' || view.sortKey[0] == '$');
          RSValue *sortValue = view.sortKey[0] == '#' ? RSValue_NewNumber(view.sortKeyNum)
                                                      : RSValue_NewBorrowedString(
                                                            view.sortKey + 1, view.sortKeyLen - 1);
          RLookup_WriteOwnKey(ctx->sortKeys[0], values, sortValue);
        }
        SearchResult_SetScore(row, view.score);
#ifdef ENABLE_ASSERT
        CoordReduceDebugCtx_IncrementReduceCount();
#endif
        return RS_RESULT_OK;
      }
      if (resp3) processResultFormat(&ctx->searchCtx->format, body);
    }
  next_shard:
    source->current = NULL;
    ++source->shard;
    if (replyMergeShouldStop(ctx->searchCtx, ctx->stoppedBeforeReducing,
                             source->shard == source->count, source->fromTimeout)) {
      return RS_RESULT_EOF;
    }
  }
  return RS_RESULT_EOF;
}

static void searchReplyFree(ResultProcessor *base) {
  rm_free(base);
}

static void reduceSearchPipeline(searchReducerCtx *ctx, int count, MRReply **replies,
                                 bool fromTimeout) {
  ctx->replies = replies;
  ctx->qctx.err = &ctx->searchCtx->base.reply.err;
  ctx->qctx.timeoutPolicy = ctx->searchCtx->base.limits.timeout.config.timeoutPolicy;
  ctx->qctx.resultLimit = UINT32_MAX;
  ctx->qctx.skipIndexResultDeepCopy = true;
  RPSearchReply *source = rm_calloc(1, sizeof(*source));
  source->base =
      (ResultProcessor){.Next = searchReplyNext, .Free = searchReplyFree, .type = RP_SEARCH_REPLY};
  source->ctx = ctx;
  RS_LOG_ASSERT(count >= 0, "Shard reply count must be nonnegative");
  source->count = (uint32_t)count;
  source->fromTimeout = fromTimeout;
  QITR_PushRP(&ctx->qctx, &source->base);
  ctx->sortKeys[0] = RLookup_GetKey_Write(&ctx->lookup, "sortkey", RLOOKUP_F_NOFLAGS);
  ctx->sortKeys[1] = RLookup_GetKey_Write(&ctx->lookup, "document_key", RLOOKUP_F_NOFLAGS);
  if (needsKnnSelection(ctx)) {
    ctx->knnKeys[0] = RLookup_GetKey_Write(&ctx->lookup, "distance", RLOOKUP_F_NOFLAGS);
    ctx->knnKeys[1] = ctx->sortKeys[1];
    QITR_PushRP(&ctx->qctx,
                RPSorter_NewByFields(ctx->reduceSpecialCaseCtxKnn->knn.k, ctx->knnKeys, 2, 3));
  }
  ResultProcessor *sorter =
      ctx->searchCtx->withSortby
          ? RPSorter_NewByFields(ctx->searchCtx->requestedResultsCount, ctx->sortKeys, 2,
                                 ctx->searchCtx->sortAscending ? 3 : 0)
          : RPSorter_NewByScore(ctx->searchCtx->requestedResultsCount, ctx->sortKeys[1], false);
  QITR_PushRP(&ctx->qctx, sorter);
  if (ctx->searchCtx->limit != 0) {
    QITR_PushRP(&ctx->qctx, RPPager_New(ctx->searchCtx->offset, ctx->searchCtx->limit));
  }
  QueryRequest_SetEndProcRef(&ctx->searchCtx->base, &ctx->qctx.endProc);
  ctx->results = array_new(SearchResult *, 8);
  SearchResult row = SearchResult_New();
  // A count-only request still consumes envelopes but has no candidates to sort.
  ResultProcessor *end = ctx->qctx.endProc;
  if (ctx->searchCtx->limit == 0) end = ctx->qctx.rootProc;
  while (end->Next(end, &row) == RS_RESULT_OK) {
    if (ctx->searchCtx->limit != 0) {
      array_append(ctx->results, SearchResult_AllocateMove(&row));
      row = SearchResult_New();
    } else {
      SearchResult_Clear(&row);
    }
  }
  SearchResult_Destroy(&row);
  if (ctx->reduceSpecialCaseCtxKnn) {
    ctx->totalReplies = MIN(ctx->reduceSpecialCaseCtxKnn->knn.k, ctx->totalReplies);
  }
}

static inline QueryTimeoutStage searchReqCtx_GetExecutionStage(searchRequestCtx *req) {
  return (QueryTimeoutStage)QueryRequest_GetExecutionPhase(&req->base);
}

// Record an FT.SEARCH-coordinator per-stage timeout, reading the search request's
// own marker (QUEUE -> PIPELINE at dequeue -> REPLY after reduction). Coord side.
static inline void recordSearchTimeoutStage(searchRequestCtx *req, bool isError) {
  QueryTimeoutStage stage = req ? searchReqCtx_GetExecutionStage(req) : QUERY_TIMEOUT_STAGE_QUEUE;
  QueryTimeoutStageStats_Record(stage, isError, COORD_ERR_WARN);
}

static void sendSearchResults(RedisModule_Reply *reply, searchReducerCtx *rCtx) {
  searchRequestCtx *req = rCtx->searchCtx;

  // Number of results to actually return
  size_t num = req->offset + req->limit;

  // A stop requested while reducing is replied as the OOM warning. Under ON_OOM FAIL the stop is
  // an error: serializeSearchReply fails it before the first byte, and a timeout callback that owns
  // the reply keeps the timeout outcome. The reply loops below can only cut it further.
  req->queryOOM |= QueryRequestLimits_IsMemoryStopped(&req->base.limits) &&
                   req->base.reqConfig.oomPolicy != OomPolicy_Fail;

  size_t qlen = rCtx->results ? array_len(rCtx->results) : 0;
  size_t pos = qlen;
  size_t first = 0;

  searchResult **results = rm_malloc(sizeof(*results) * qlen);
  for (size_t i = 0; i < qlen; ++i) {
    results[i] = rm_calloc(1, sizeof(*results[i]));
    searchResultView(rCtx, rCtx->results[i], results[i]);
  }

  //-------------------------------------------------------------------------------------------
  // RESP2 is a flat array: total, then each result's fields in sequence.
  RedisModule_Reply_MapOrArray(reply);
  if (reply->resp3)  // RESP3
  {
    RedisModule_Reply_SimpleString(reply, "attributes");
    if (rCtx->fieldNames) {
      MR_ReplyWithMRReply(reply, rCtx->fieldNames);
    } else {
      RedisModule_Reply_EmptyArray(reply);
    }

    RedisModule_ReplyKV_LongLong(reply, "total_results", rCtx->totalReplies);

    if (rCtx->searchCtx->format & QEXEC_FORMAT_EXPAND) {
      RedisModule_ReplyKV_SimpleString(reply, "format", "EXPAND");  // >format
    } else {
      RedisModule_ReplyKV_SimpleString(reply, "format", "STRING");  // >format
    }

    RedisModule_ReplyKV_Array(reply, "results");  // >results

#ifdef ENABLE_ASSERT
    if (!req->serializeInReplyCallback) SyncPoint_Wait("CoordSearchReplyStarted");
#endif

    // id, the optional sections below, and the trailing "values" placeholder.
    const size_t entries = 2 + req->withScores + req->withPayload +
                           (req->withSortingKeys && req->withSortby) + !req->noContent;
    for (size_t i = first; i < qlen && i < num; ++i) {
      if (StoredResults_ShouldStop(&req->base.limits, req->base.reqConfig.oomPolicy,
                                   &req->base.reply.err)) {
        req->queryOOM = true;
        break;
      }
      RedisModule_Reply_MapWithLen(reply, entries);  // >> result
      searchResult *res = results[i];

      RedisModule_ReplyKV_StringBuffer(reply, "id", res->id, res->idLen);

      if (req->withScores) {
        RedisModule_Reply_SimpleString(reply, "score");

        if (req->withExplainScores) {
          RedisModule_Reply_ArrayWithLen(reply, SCORE_WITH_EXPLAIN_REPLY_LEN);
          RedisModule_Reply_Double(reply, res->score);
          MR_ReplyWithMRReply(reply, res->explainScores);
        } else {
          RedisModule_Reply_Double(reply, res->score);
        }
      }

      if (req->withPayload) {
        RedisModule_Reply_SimpleString(reply, "payload");
        MR_ReplyWithMRReply(reply, res->payload);
      }

      if (req->withSortingKeys && req->withSortby) {
        RedisModule_Reply_SimpleString(reply, "sortkey");
        if (res->sortKey) {
          RedisModule_Reply_StringBuffer(reply, res->sortKey, res->sortKeyLen);
        } else {
          RedisModule_Reply_Null(reply);
        }
      }
      if (!req->noContent) {
        RedisModule_ReplyKV_MRReply(reply, "extra_attributes", res->fields);  // >> extra_attributes
      }

      RedisModule_Reply_SimpleString(reply, "values");
      RedisModule_Reply_EmptyArray(reply);
    }

    RedisModule_Reply_ArrayEnd(reply);  // >results

    // After the results, so a reply cut short for memory still carries its warning.
    // The shards' uncoded warning, then their codes and the timeout, each once in code order, then
    // the coordinator's own OOM.
    uint32_t bits = rCtx->warningCodes;
    if (req->timedOut && ((!bits && !rCtx->uncodedWarning) ||
                          QueryRequestLimits_IsMemoryStopped(&req->base.limits))) {
      bits |= 1u << QUERY_WARNING_CODE_TIMED_OUT;
    }
    RedisModule_Reply_SimpleString(reply, "warning");  // >warning
    RedisModule_Reply_ArrayWithLen(
        reply, !!rCtx->uncodedWarning + __builtin_popcount(bits) + req->queryOOM);
    if (rCtx->uncodedWarning) MR_ReplyWithMRReply(reply, rCtx->uncodedWarning);
    for (; bits; bits &= bits - 1) {
      const QueryWarningCode code = __builtin_ctz(bits);
      QueryWarningsGlobalStats_UpdateWarning(code, 1, COORD_ERR_WARN);
      RedisModule_Reply_SimpleString(reply, QueryWarning_Strwarning(code));
    }
    if (req->queryOOM) {
      QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_OUT_OF_MEMORY_COORD, 1,
                                             COORD_ERR_WARN);
      RedisModule_Reply_SimpleString(reply, QUERY_WOOM_COORD);
    }
  }
  //-------------------------------------------------------------------------------------------
  else  // RESP2
  {
    RedisModule_Reply_LongLong(reply, rCtx->totalReplies);

#ifdef ENABLE_ASSERT
    if (!req->serializeInReplyCallback) SyncPoint_Wait("CoordSearchReplyStarted");
#endif

    for (pos = first; pos < qlen && pos < num; pos++) {
      if (StoredResults_ShouldStop(&req->base.limits, req->base.reqConfig.oomPolicy,
                                   &req->base.reply.err)) {
        req->queryOOM = true;
        break;
      }
      searchResult *res = results[pos];
      RedisModule_Reply_StringBuffer(reply, res->id, res->idLen);
      if (req->withScores) {
        if (req->withExplainScores) {
          RedisModule_Reply_ArrayWithLen(reply, SCORE_WITH_EXPLAIN_REPLY_LEN);
          RedisModule_Reply_Double(reply, res->score);
          MR_ReplyWithMRReply(reply, res->explainScores);
        } else {
          RedisModule_Reply_Double(reply, res->score);
        }
      }
      if (req->withPayload) {
        MR_ReplyWithMRReply(reply, res->payload);
      }
      if (req->withSortingKeys && req->withSortby) {
        if (res->sortKey) {
          RedisModule_Reply_StringBuffer(reply, res->sortKey, res->sortKeyLen);
        } else {
          RedisModule_Reply_Null(reply);
        }
      }
      if (!req->noContent) {
        MR_ReplyWithMRReply(reply, res->fields);
      }
    }
  }
  RedisModule_Reply_MapOrArrayEnd(reply);

  // RESP3 counted it with its warning section; RESP2 replies no warning but the stop still counts.
  if (req->queryOOM && !reply->resp3) {
    QueryWarningsGlobalStats_UpdateWarning(QUERY_WARNING_CODE_OUT_OF_MEMORY_COORD, 1,
                                           COORD_ERR_WARN);
  }
  //-------------------------------------------------------------------------------------------

  // Free the sorted results
  for (pos = 0; pos < qlen; pos++) {
    rm_free(results[pos]);
  }
  rm_free(results);
}

struct PrintCoordProfile_ctx {
  rs_wall_clock *totalTime;
  rs_wall_clock_ns_t postProcessTime;
  rs_wall_clock_ns_t coordQueueTime;  // Time spent waiting in coordinator thread pool queue
};
static void profileSearchReplyCoordinator(RedisModule_Reply *reply, void *ctx) {
  struct PrintCoordProfile_ctx *pCtx = ctx;
  RedisModule_Reply_Map(reply);
  RedisModule_ReplyKV_Double(
      reply, "Total Coordinator time",
      rs_wall_clock_convert_ns_to_ms_d(rs_wall_clock_elapsed_ns(pCtx->totalTime)));
  RedisModule_ReplyKV_Double(
      reply, "Post Processing time",
      rs_wall_clock_convert_ns_to_ms_d(rs_wall_clock_now_ns() - pCtx->postProcessTime));
  RedisModule_ReplyKV_Double(reply, "Coordinator queue time",
                             rs_wall_clock_convert_ns_to_ms_d(pCtx->coordQueueTime));
  RedisModule_Reply_MapEnd(reply);
}

static void profileSearchReply(RedisModule_Reply *reply, searchReducerCtx *rCtx, int count,
                               MRReply **replies, rs_wall_clock *totalTime,
                               rs_wall_clock_ns_t postProcessTime) {
  bool has_map = RedisModule_IsRESP3(reply);
  RedisModule_Reply_MapOrArray(reply);  // root; RESP2: results, then the profile sections
  if (has_map) {
    RedisModule_Reply_SimpleString(reply, "Results");  // >results
  }
  sendSearchResults(reply, rCtx);

  // print profile of shards & coordinator
  PrintShardProfile_ctx shardsCtx = {
      .count = count,
      .replies = replies,
      .isSearch = true,
  };
  struct PrintCoordProfile_ctx coordCtx = {
      .totalTime = totalTime,
      .postProcessTime = postProcessTime,
      .coordQueueTime = rCtx->searchCtx->coordQueueTime,
  };
  Profile_PrintInFormat(reply, PrintShardProfile, &shardsCtx, profileSearchReplyCoordinator,
                        &coordCtx);

  RedisModule_Reply_MapOrArrayEnd(reply);  // >root
}

void sendSearchResults_EmptyResults(RedisModule_Reply *reply, searchRequestCtx *req) {
  searchReducerCtx ctx = {.searchCtx = req};
  if (req->profileArgs > 0) {
    profileSearchReply(reply, &ctx, 0, NULL, &req->profileClock, rs_wall_clock_now_ns());
  } else {
    sendSearchResults(reply, &ctx);
  }
}

// Replies with the request's stored error, or with its reduced results, which it consumes.
// The error stays stored for the reply callback's accounting.
// ctx must target the client or its blocked-client reply buffer.
static void serializeSearchReply(RedisModuleCtx *ctx, searchRequestCtx *req) {
  struct MRCtx *mrctx = req->mrctx;
  QueryError *err = &req->base.reply.err;
  if (QueryError_HasError(err)) {
    RedisModule_ReplyWithError(ctx, QueryError_GetUserError(err));
    return;
  }
  if (MRCtx_GetNumReplied(mrctx) == 0 && !req->rctx) {
    // Can happen in a topology error, before or after we sent the command to the cluster
    RedisModule_ReplyWithError(ctx, "Could not send query to cluster");
    return;
  }
  // ON_OOM FAIL cannot fail once the first reply byte is out, so this is its last chance: it
  // fails a stop requested while reducing, and pressure that began since.
  if (req->base.reqConfig.oomPolicy == OomPolicy_Fail &&
      QueryMemory_CheckBeforeExecution(&req->base.limits, OomPolicy_Fail, err) ==
          REDISMODULE_ERR) {
    RedisModule_ReplyWithError(ctx, QueryError_GetUserError(err));
    return;
  }

  searchReducerCtx *rCtx = req->rctx;
  // Without replies only a fan-out stop gets here, and it left the reducer initialized
  RS_ASSERT(rCtx);

  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  // A worker context opened after the client left reports RESP2 whatever the command used,
  // while the shard replies and the blocked client's reply buffer keep the dispatch protocol.
  reply->resp3 = MRCtx_GetCommandProtocol(mrctx) == 3;
  if (!rCtx->results) {
    // A fan-out stop that discarded every reply left nothing to merge.
    sendSearchResults_EmptyResults(reply, req);
  } else if (req->profileArgs > 0) {
    profileSearchReply(reply, rCtx, MRCtx_GetNumReplied(mrctx), MRCtx_GetReplies(mrctx),
                       &req->profileClock, rs_wall_clock_now_ns());
  } else {
    sendSearchResults(reply, rCtx);
  }
  RedisModule_EndReply(reply);
}

void CoordSearchReducer_ReplyFromBackground(searchRequestCtx *req) {
  if (req->serializeInReplyCallback ||
      QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    return;
  }
  RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(MRCtx_GetBlockedClient(req->mrctx));
  serializeSearchReply(ctx, req);
  RedisModule_FreeThreadSafeContext(ctx);
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("CoordSearchReplySerialized");
#endif
}

static void searchResultReducer_wrapper(void *mc_v) {
  struct MRCtx *mc = mc_v;
  searchRequestCtx *req = MRCtx_GetPrivData(mc);
  searchResultReducer(req, MRCtx_GetNumReplied(mc), MRCtx_GetReplies(mc), false);
  // The worker owns blocked-client completion even when timeout owns the reply.
  RedisModule_UnblockClient(MRCtx_GetBlockedClient(mc), &req->base);
  MRCtx_DecrRef(mc);
}

int CoordSearchReducer_Schedule(struct MRCtx *mc, int count, MRReply **replies) {
  MRCtx_IncrRef(mc);
  ConcurrentSearch_ThreadPoolRun(searchResultReducer_wrapper, mc);
  return REDISMODULE_OK;
}

static bool should_return_error(const searchRequestCtx *req, QueryErrorCode errCode) {
  // Check if this is a timeout error with non-fail policy
  if (errCode == QUERY_ERROR_CODE_TIMED_OUT) {
    return req->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_Fail;
  }
  // Check if this is an OOM error with non-fail policy
  if (errCode == QUERY_ERROR_CODE_OUT_OF_MEMORY) {
    return req->base.reqConfig.oomPolicy == OomPolicy_Fail;
  }

  // For any other error, return it
  return true;
}

static int searchResultReducer(searchRequestCtx *req, int count, MRReply **replies,
                               bool fromTimeout) {
  RedisModuleBlockedClient *bc = NULL;
  searchReducerCtx *rCtx = NULL;
  MRReply *returnedReply = NULL;
  QueryErrorCode returnedCode = QUERY_ERROR_CODE_OK;
  // A stop requested before reducing (in the fan-out) leaves the replies kept so far to merge.
  const bool stoppedBeforeReducing = QueryRequestLimits_IsMemoryStopped(&req->base.limits);

#ifdef ENABLE_ASSERT
  if (!fromTimeout) SyncPoint_Wait("BeforeCoordReducerClaim");
#endif
  // If called from timeout callback, we already own reducing (claimed before calling).
  bool ownsReducing = fromTimeout || QueryRequest_TryClaimResults(&req->base);
  if (!ownsReducing) {
    return REDISMODULE_OK;
  }

#ifdef ENABLE_ASSERT
  if (!fromTimeout) SyncPoint_Wait("CoordSearchReducerClaimed");
  // Debug-only hook to pause after claiming reducing but before reducer setup.
  // This lets tests force the timeout race where the background reducer exits
  // before initializing req->rctx.
  if (CoordReduceDebugCtx_GetPauseBeforeN() == COORD_REDUCE_PAUSE_BEFORE_REDUCER_INIT) {
    CoordReduceDebugCtx_SetPause(true);
    while (CoordReduceDebugCtx_IsPaused()) {
      if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
        CoordReduceDebugCtx_SetPause(false);
        break;
      }
      usleep(1000);  // Spin-wait with 1ms sleep
    }
  }
#endif

  // No reduction is needed if the timeout callback already replied.
  if (!fromTimeout && QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    goto cleanup;
  }

  bc = MRCtx_GetBlockedClient(req->mrctx);

  rCtx = rm_calloc(1, sizeof(searchReducerCtx));
  rCtx->lookup = RLookup_New();

  // Save the reducer state in the request so it is available to the
  // blocked-client reply callback after the normal unblock path.
  req->rctx = rCtx;
  // Set searchCtx early so it's available even if we bail out early
  rCtx->searchCtx = req;
  // The timeout callback's reducer merges what landed; a fan-out stop already kept only the
  // replies to merge.
  rCtx->stoppedBeforeReducing = stoppedBeforeReducing;
  rCtx->rowStopChecks = !fromTimeout && !stoppedBeforeReducing;

  // A fan-out stop that discarded every reply has nothing to merge; serializeSearchReply replies
  // empty.
  if (!fromTimeout && stoppedBeforeReducing && count == 0) {
    goto cleanup;
  }

  // got no replies
  if (!fromTimeout && (count == 0 || req->limit < 0)) {
    QueryError_SetError(&req->base.reply.err, QUERY_ERROR_CODE_GENERIC,
                        "Could not send query to cluster");
    goto cleanup;
  }

  // Traverse the replies, check for early bail-out which we want for all errors
  // but timeout+non-strict timeout policy. Every reply is scanned: among the errors that must be
  // returned the first wins, except that an OOM error replaces a timeout one.
  for (int i = 0; i < count; i++) {
    MRReply *curr_rep = replies[i];
    if (MRReply_Type(curr_rep) == MR_REPLY_ERROR) {
      rCtx->errorOccurred = true;
      rCtx->lastError = curr_rep;
      const char *errStr = MRReply_String(curr_rep, NULL);
      QueryErrorCode errCode = QueryError_GetCodeFromMessage(errStr);
      if (should_return_error(req, errCode) &&
          (!returnedReply || (returnedCode == QUERY_ERROR_CODE_TIMED_OUT &&
                              errCode == QUERY_ERROR_CODE_OUT_OF_MEMORY))) {
        returnedReply = curr_rep;
        returnedCode = errCode;
      }
    }
  }
  if (returnedReply) {
    // Shard reply already contains the prefixed error string — set directly.
    rCtx->lastError = returnedReply;
    QueryError_SetCode(&req->base.reply.err, returnedCode);
    QueryError_SetDetail(&req->base.reply.err, MRReply_String(returnedReply, NULL));
    goto cleanup;
  }

  // Get reply offsets
  getReplyOffsets(rCtx->searchCtx, &rCtx->offsets);

  if (req->specialCases) {
    for (size_t i = 0; i < array_len(req->specialCases); ++i) {
      specialCaseCtx *special = req->specialCases[i];
      if (special->specialCaseType == SPECIAL_CASE_KNN)
        rCtx->reduceSpecialCaseCtxKnn = special;
      else if (special->specialCaseType == SPECIAL_CASE_SORTBY)
        rCtx->reduceSpecialCaseCtxSortby = special;
    }
  }
  reduceSearchPipeline(rCtx, count, replies, fromTimeout);
  if (!fromTimeout && QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    goto cleanup;
  }

#ifdef ENABLE_ASSERT
  // Handle N=-1: pause after the last result is reduced
  if (CoordReduceDebugCtx_GetPauseBeforeN() == COORD_REDUCE_PAUSE_AFTER_LAST_RESULT) {
    CoordReduceDebugCtx_SetPause(true);
    while (CoordReduceDebugCtx_IsPaused()) {
      // Check if timed out - break to avoid deadlock with timeout callback
      if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
        CoordReduceDebugCtx_SetPause(false);
        break;
      }
      usleep(1000);  // Spin-wait with 1ms sleep
    }
  }
#endif

  if (rCtx->errorOccurred && !rCtx->lastError) {
    QueryError_SetError(&req->base.reply.err, QUERY_ERROR_CODE_GENERIC,
                        "could not parse redisearch results");
    goto cleanup;
  }

cleanup:
  // Reduction/post-processing done, about to hand off the reply: advance the marker
  // so a timeout from here on is attributed to REPLY (frozen once already timed out).
  if (!QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    searchReqCtx_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_REPLY);
  }

  if (!fromTimeout) {
    CoordSearchReducer_ReplyFromBackground(req);
  }

  if (bc && !fromTimeout && !QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    RedisModule_BlockedClientMeasureTimeEnd(bc);
  }
  QueryRequest_SignalResultsComplete(&req->base);

  return REDISMODULE_OK;
}

// Reply callback for distributed search.
// Called on the main thread when the client is unblocked.
// QueryRequest_OnFree ends the blocked-client cycle after this callback.
int CoordSearchReducer_Reply(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);
  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  if (request) {
    searchRequestCtx *req = QueryRequest_GetSearch(request);
    struct MRCtx *mrctx = req->mrctx;

    if (req->serializeInReplyCallback) {
      serializeSearchReply(ctx, req);
    }

    if (QueryError_HasError(&request->reply.err)) {
      // Track error in global statistics
      QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&request->reply.err), 1,
                                         COORD_ERR_WARN);
      QueryError_ClearError(&request->reply.err);
      return REDISMODULE_OK;
    }

    if (MRCtx_GetNumReplied(mrctx) == 0 && !req->rctx) {
      // Zero-send fanout unblocks directly, without a worker to encode the error.
      if (!req->serializeInReplyCallback) {
        RedisModule_ReplyWithError(ctx, "Could not send query to cluster");
      }
      return REDISMODULE_OK;
    }

    rs_wall_clock_ns_t duration = rs_wall_clock_elapsed_ns(&req->initClock);
    TotalGlobalStats_CountQuery(QEXEC_F_IS_SEARCH, duration);
  }
  return REDISMODULE_OK;
}

// Timeout callback for FT.SEARCH in coordinator mode.
// Called on the main thread when the blocking client times out.
// For FAIL policy
int CoordSearchReducer_TimeoutFail(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  if (request) {
    searchRequestCtx *req = QueryRequest_GetSearch(request);
    QueryRequestLimits_MarkTimedOut(&req->base.limits);
    recordSearchTimeoutStage(req, /*isError=*/true);
  }

  QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_TIMED_OUT, 1, COORD_ERR_WARN);
  RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_TIMED_OUT));

  return REDISMODULE_OK;
}

// Timeout callback for FT.SEARCH in coordinator mode.
// Called on the main thread when the blocking client times out.
// Used for RETURN-STRICT policy - returns partial results using the blocked client timeout
// mechanism instead of error
int CoordSearchReducer_TimeoutPartial(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  if (!request) {
    // This shouldn't happen but handle gracefully
    return RedisModule_ReplyWithError(ctx, "ERR timeout with no context");
  }

  searchRequestCtx *req = QueryRequest_GetSearch(request);
  struct MRCtx *mrctx = req->mrctx;

  // Signal timeout to stop accepting new replies in searchFanoutCallback
  QueryRequestLimits_MarkTimedOut(&req->base.limits);

  recordSearchTimeoutStage(req, /*isError=*/false);

  // Try to claim reducing - if we get it, run reducer on main thread
  // If we don't get it, reducer is already running (or bailout claimed it) - wait for it
  if (QueryRequest_TryClaimResults(&req->base)) {
    // We claimed reducing - run reducer on main thread with current replies
    searchResultReducer(req, MRCtx_GetNumReplied(mrctx), MRCtx_GetReplies(mrctx), true);
  } else {
    // Reducer already running or bailout claimed it - wait for completion
    QueryRequest_WaitForResultsComplete(&req->base);

    // A background reducer may have claimed reducing, observed the timeout,
    // and exited before initializing req->rctx. In that case adopt the
    // timeout-owned reduction path now that the competing reducer has finished.
    if (!QueryError_HasError(&request->reply.err) && req->rctx == NULL) {
      searchResultReducer(req, MRCtx_GetNumReplied(mrctx), MRCtx_GetReplies(mrctx), true);
    }
  }

  // Check if bailout set an error (e.g., index dropped before fanout)
  // In this case, reply with the error instead of partial results
  if (QueryError_HasError(&request->reply.err)) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&request->reply.err), 1, COORD_ERR_WARN);
    QueryError_ReplyAndClear(ctx, &request->reply.err);
    return REDISMODULE_OK;
  }

  // Reply with results from reducer
  searchReducerCtx *rCtx = req->rctx;
  // rCtx must be set - either we ran the reducer or waited for it to complete
  RS_ASSERT(rCtx);
  req->timedOut = true;

  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  if (!rCtx->results) {
    // A fan-out stop that discarded every reply left nothing to merge.
    sendSearchResults_EmptyResults(reply, req);
  } else if (req->profileArgs > 0) {
    profileSearchReply(reply, rCtx, MRCtx_GetNumReplied(mrctx), MRCtx_GetReplies(mrctx),
                       &req->profileClock, rs_wall_clock_now_ns());
  } else {
    sendSearchResults(reply, rCtx);
  }
  RedisModule_EndReply(reply);

  return REDISMODULE_OK;
}
