/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "hybrid/hybrid_request.h"
#include "config.h"
#include "query_memory.h"
#include <stdatomic.h>
#include <stdint.h>
#include <string.h>
#include <strings.h>

#include "pipeline/pipeline.h"
#include "pipeline/pipeline_construction.h"
#include "rlookup.h"
#include "hybrid/hybrid_scoring.h"
#include "hybrid/hybrid_lookup_context.h"
#include "hybrid/hybrid_search_result.h"
#include "document.h"
#include "aggregate/aggregate_plan.h"
#include "aggregate/aggregate.h"
#include "rmutil/args.h"
#include "query_error_ffi.h"
#include "search_ctx.h"
#include "query_eval_ffi.h"
#include "spec.h"
#include "cursor.h"
#include "module.h"
#include "profile/profile.h"
#include "iterators_ffi.h"
#include "obfuscation/hidden.h"
#include "query_error.h"
#include "result_processor_ffi.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "rs_wall_clock.h"
#include "shard_window_ratio.h"

#ifdef __cplusplus
extern "C" {
#endif

void HybridRequest_ReleaseDepletedUpstream(HybridRequest *req) {
  // Profile output reads per-processor stats from the whole chain until the reply is sent.
  if (IsProfile(req)) {
    return;
  }
  for (size_t i = 0; i < req->nrequests; i++) {
    AREQ *areq = req->requests[i];
    RedisSearchCtx *sctx = AREQ_SearchCtx(areq);
    if (!sctx->diskQueryView) {
      continue;
    }
    QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(areq);
    ResultProcessor *depleter = qctx->endProc;
    RS_ASSERT(depleter && (depleter->type == RP_DEPLETER || depleter->type == RP_SAFE_DEPLETER));

    // Free from the depleter upstream, as QITR_FreeChain does: the iterators and the async read
    // pool they feed must be gone before the view they read through is released.
    ResultProcessor *rp = depleter->upstream;
    while (rp) {
      ResultProcessor *next = rp->upstream;
      rp->Free(rp);
      rp = next;
    }
    depleter->upstream = NULL;
    qctx->rootProc = depleter;
    SearchCtx_CleanUp(sctx);
  }
}

int HybridRequest_BuildDepletionPipeline(HybridRequest *req, const HybridPipelineParams *params,
                                         bool depleteInBackground) {
    // Create synchronization context for coordinating depleter processors
    // This ensures thread-safe access when multiple depleters read from their pipelines
    StrongRef sync_ref = {0};
    int rc = REDISMODULE_OK;
    if (depleteInBackground) {
      sync_ref = DepleterSync_New(req->nrequests);
    }

    // Each subquery opens its own disk read view below. They observe the same state only because
    // the caller holds one spec read lock across this whole loop, so no write can land between
    // two subqueries' views.
    RS_ASSERT(!req->sctx->spec->diskSpec || IndexSpec_IsReadLocked(req->sctx->spec));

    // Build individual pipelines for each search request
    for (size_t i = 0; i < req->nrequests; i++) {
        AREQ *areq = req->requests[i];

        const bool isProfile = IsProfile(areq);
        if (isProfile) {
          // Set initClock right before parsing this specific subquery
          rs_wall_clock_init(&areq->profileClocks.initClock);
        }

        // Open the per-subquery disk read view against the same index state as the
        // in-memory trie/stats that QAST_Iterate is about to consult. Callers hold the spec
        // read lock at this point (matching AREQ_Execute_Callback / HREQ_Execute_Callback).
        // Aborts the hybrid pipeline if any subquery on a disk index can't open its
        // read view: reading without one is unsafe because the parent unlock is
        // unconditional and subsequent depleter / cursor reads run without the spec lock.
        if (SearchCtx_OpenDiskQueryView(AREQ_SearchCtx(areq), &areq->base.reply.err) != REDISMODULE_OK) {
            rc = REDISMODULE_ERR;
            break;
        }

        // Parse subquery: Convert AST to iterator tree
        areq->iteratorTree = QAST_Iterate(&areq->ast, &areq->searchopts, AREQ_SearchCtx(areq),
                                          areq->reqflags, &areq->base.reply.err);
        const bool timedOutWhileBuilding =
            AREQ_EmptyTreeOnBuildTimeout(areq, &areq->base.reply.err);
        rs_wall_clock parseClock;
        if (isProfile) {
          // Add a Profile iterators before every iterator in the tree
          QueryIteratorTree_Profile(areq->iteratorTree);
          // Initialize parseClock after adding profile iterators, we want that to be accounted in the parsing timing
          rs_wall_clock_init(&parseClock);
          // Calculate the time elapsed for subquery parsing (AST to iterator + profile setup)
          areq->profileClocks.profileParseTime = rs_wall_clock_diff_ns(&areq->profileClocks.initClock, &parseClock);
        }

        // Build the complete pipeline for this individual search request
        // This includes indexing (search/scoring) and any request-specific aggregation
        rc = AREQ_BuildPipeline(areq, &areq->base.reply.err);
        if (isProfile) {
          areq->profileClocks.profilePipelineBuildTime = rs_wall_clock_elapsed_ns(&parseClock);
        }
        if (rc == REDISMODULE_OK) {
          rc = QueryMemory_CheckBeforeExecution(&areq->base.limits, areq->base.reqConfig.oomPolicy,
                                                &areq->base.reply.err);
        }
        if (rc != REDISMODULE_OK) {
            break;
        }
        if (timedOutWhileBuilding) {
            QueryError_SetCode(&areq->base.reply.err, QUERY_ERROR_CODE_TIMED_OUT);
        }
        // A subquery stopped at build under ON_OOM RETURN reads no row: its depleter, which may
        // run on another thread, starts only after this.
        if (QueryRequestLimits_IsMemoryStopped(&areq->base.limits)) {
          RP_EndRowSourceOnStop(AREQ_QueryProcessingCtx(areq));
        }

        // Obtain the query processing context for the current AREQ
        QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(areq);
        // Each subquery yields at most WINDOW results to the merger.
        qctx->resultLimit = HybridScoringContext_GetWindow(params->scoringCtx);
        if (depleteInBackground) {
          // Create a safe depleter processor to extract results from this pipeline
          // The safe depleter will feed results to the hybrid merger
          RedisSearchCtx *depletingThread = AREQ_SearchCtx(areq);
          ResultProcessor *depleter = RPSafeDepleter_New(StrongRef_Clone(sync_ref), depletingThread, depleterPool);
          QITR_PushRP(qctx, depleter);
        } else {
          // Create a depleter processor for foreground depletion (WORKERS == 0)
          // This depletes all results synchronously on the main thread while
          // the spec lock is held, preventing crashes when the index is
          // modified between cursor creation and first read.
          ResultProcessor *depleter = RPDepleter_New();
          QITR_PushRP(qctx, depleter);
        }
        if (isProfile) {
          // Wrap the depleter with a Profile RP to match the expected end processor type
          ResultProcessor *profileRP = RPProfile_New(qctx->endProc, qctx);
          QITR_PushRP(qctx, profileRP);
        }
    }
    if (depleteInBackground) {
      // Release the sync reference as depleters now hold their own references
      StrongRef_Release(sync_ref);
    }
    return rc;
}

const RLookupKey *OpenMergeScoreKey(RLookup *tailLookup, const char *scoreAlias, QueryError *status) {
    const RLookupKey *scoreKey = NULL;
    if (scoreAlias) {
      scoreKey = RLookup_GetKey_Write(tailLookup, scoreAlias, RLOOKUP_F_NOFLAGS);
      if (!scoreKey) {
        QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_DUP_FIELD, "Could not create score alias, name already exists in query", ", score alias: %s", scoreAlias);
        return NULL;
      }
    } else {
      scoreKey = RLookup_GetKey_Read(tailLookup, UNDERSCORE_SCORE, RLOOKUP_F_NOFLAGS);
    }
    return scoreKey;
}

void HybridRequest_SynchronizeLookupKeys(HybridRequest *req) {
  RLookup *tailLookup = AGPLN_GetLookup(&req->tailPipeline->ap, NULL, AGPLN_GETLOOKUP_FIRST);
  // Add keys from all source lookups to create unified schema
  for (size_t i = 0; i < req->nrequests; i++) {
    RLookup *srcLookup = AGPLN_GetLookup(AREQ_AGGPlan(req->requests[i]), NULL, AGPLN_GETLOOKUP_FIRST);
    RS_ASSERT(srcLookup);
    RLookup_AddKeysFrom(srcLookup, tailLookup, RLOOKUP_F_NOFLAGS);
  }
}

void HybridPipelineParams_Cleanup(HybridPipelineParams *params) {
    if (!params) {
        return;
    }
    if (params->scoringCtx) {
        HybridScoringContext_Free(params->scoringCtx);
        params->scoringCtx = NULL;
    }
    if (params->explainCtx) {
        HybridExplainContext_Free(params->explainCtx);
        params->explainCtx = NULL;
    }
}

int HybridRequest_BuildMergePipeline(HybridRequest *req, const RLookupKey *scoreKey, HybridPipelineParams *params, QueryError *status) {
    // Array to collect upstream from each individual request pipeline
    arrayof(ResultProcessor*) upstreams = array_new(ResultProcessor *, req->nrequests);
    for (size_t i = 0; i < req->nrequests; i++) {
        AREQ *areq = req->requests[i];
        // In profile mode, the end processor must be RP_PROFILE (which wraps the depleter)
        if (IsProfile(req) && areq->pipeline.qctx.endProc->type != RP_PROFILE) {
            QueryError_SetWithoutUserDataFmt(
                status,
                QUERY_ERROR_CODE_GENERIC,
                "Expected %s processor at end of pipeline, found %s",
                RPTypeToString(RP_PROFILE),
                RPTypeToString(areq->pipeline.qctx.endProc->type));
            array_free(upstreams);
            return REDISMODULE_ERR;
        }
        // In non-profile mode, the end processor is either RP_SAFE_DEPLETER (background)
        // or RP_DEPLETER (foreground). Both implement the same Next interface.
        array_ensure_append_1(upstreams, areq->pipeline.qctx.endProc);
    }

    // the doc key is only relevant in coordinator mode, in standalone we can simply use the dmd
    // HybridRequest_SynchronizeLookupKeys copied all the rlookup keys from the upstreams to the tail lookup
    // we open the docKey as hidden in case the user didn't request it, if it already exists it will stay as it was
    // if it didn't then it will be marked as unresolved
    RLookup *tailLookup = AGPLN_GetLookup(&req->tailPipeline->ap, NULL, AGPLN_GETLOOKUP_FIRST);
    const RLookupKey *docKey = RLookup_GetKey_Read(tailLookup, UNDERSCORE_KEY, RLOOKUP_F_HIDDEN);
    // Pass whether LOAD * is active so RLookupRow_WriteFieldsFrom knows whether
    // to create missing keys
    bool createMissingKeys = (req->reqflags & QEXEC_AGG_LOAD_ALL) != 0;
    HybridLookupContext *lookupCtx = HybridLookupContext_New(req->requests, tailLookup, createMissingKeys);
    HybridExplainContext *explainCtx = params->explainCtx;
    params->explainCtx = NULL; // ownership transferred to merger (built in parseHybridCommand)
    ResultProcessor *merger = RPHybridMerger_New(params->aggregationParams.common.sctx,
                                                 params->scoringCtx, upstreams, req->nrequests,
                                                 docKey, scoreKey, req->subqueriesReturnCodes, lookupCtx,
                                                 explainCtx);
    params->scoringCtx = NULL; // ownership transferred to merger
    QITR_PushRP(&req->tailPipeline->qctx, merger);
    // Build the aggregation part of the tail pipeline for final result processing
    // This handles sorting, filtering, field loading, and output formatting of merged results
    // Skip the index-result copy unless the tail needs it. The tail misses this baseline
    // by skipping Pipeline_BuildQueryPart; BuildAggregationPart flips it back on as needed.
    req->tailPipeline->qctx.skipIndexResultDeepCopy =
        !QEFlags_RequireIndexResultsDownstream(params->aggregationParams.common.reqflags);

    uint32_t stateFlags = 0;
    int rc = Pipeline_BuildAggregationPart(req->tailPipeline, &params->aggregationParams, &stateFlags, status);

    // The tail's matched_terms()/highlighting reads each row's RSIndexResult, but the
    // per-subquery depleters were built earlier with their own skipIndexResultDeepCopy
    // decision and would drop the borrow before the merged row reaches the tail. The
    // flag is read at execution time, so forcing the subqueries to preserve the borrow
    // now reaches those depleters. Only ever force the copy on, never off, so a subquery
    // that independently needs the index result downstream is left untouched.
    if (rc == REDISMODULE_OK && !req->tailPipeline->qctx.skipIndexResultDeepCopy) {
      for (size_t i = 0; i < req->nrequests; i++) {
        req->requests[i]->pipeline.qctx.skipIndexResultDeepCopy = false;
      }
    }
    if (rc == REDISMODULE_OK) {
      // The tail is final: at execution time the merger and loaders may only
      // append keys to its lookups; changing an existing key panics in the
      // Rust core. Seal both ends of the tail plan (they differ when the tail
      // has its own GROUP BY).
      RLookup_Seal(tailLookup);
      RLookup *lastLookup = AGPLN_GetLookup(&req->tailPipeline->ap, NULL, AGPLN_GETLOOKUP_LAST);
      if (lastLookup && lastLookup != tailLookup) {
        RLookup_Seal(lastLookup);
      }
    }
    return rc;
}

int HybridRequest_BuildPipeline(HybridRequest *req, HybridPipelineParams *params, bool depleteInBackground, QueryError *status) {
    // Build the depletion pipeline for extracting results from individual search requests
    if (HybridRequest_BuildDepletionPipeline(req, params, depleteInBackground) != REDISMODULE_OK) {
      for (size_t i = 0; i < req->nrequests; i++) {
        QueryError *subErr = &req->requests[i]->base.reply.err;
        if (QueryError_HasError(subErr)) {
          QueryError_CloneFrom(subErr, status);
          break;
        }
      }
      if (!QueryError_HasError(status)) {
        QueryError_SetError(status, QUERY_ERROR_CODE_GENERIC, "Failed to build hybrid pipeline");
      }
      return REDISMODULE_ERR;
    }
    RLookup *tailLookup = AGPLN_GetLookup(&req->tailPipeline->ap, NULL, AGPLN_GETLOOKUP_FIRST);
    // Init lookup since we dont call buildQueryPart
    RLookup_SetCache(tailLookup, IndexSpec_GetSpecCache(req->sctx->spec));

    // Add keys from all source lookups to create unified schema before opening
    // the score key.
    // Skip for 'LOAD *' - keys are created dynamically during loading and will
    // be synchronized lazily in RLookupRow_WriteFieldsFrom when first needed.
    if (!(req->reqflags & QEXEC_AGG_LOAD_ALL)) {
      HybridRequest_SynchronizeLookupKeys(req);
    }

    const RLookupKey *scoreKey = OpenMergeScoreKey(tailLookup, params->aggregationParams.common.scoreAlias, status);
    if (QueryError_HasError(status)) {
      return REDISMODULE_ERR;
    }

    // Build the merge pipeline for combining and processing results from the depletion pipeline
    return HybridRequest_BuildMergePipeline(req, scoreKey, params, status);
}

/**
 * Create a new HybridRequest that manages multiple search requests for hybrid search.
 * This function initializes the hybrid request structure and sets up the tail pipeline
 * that will be used to merge and process results from all individual search requests.
 *
 * @param sctx The search context for the hybrid request.
 * @param requests Array of AREQ pointers representing individual search requests, the hybrid request will take ownership of the array
 * @param nrequests Number of requests in the array
 * @return Newly allocated HybridRequest, or NULL on failure
 */
/**
 * Initialize an already-allocated (zeroed) HybridRequest.
 * Used when the HybridRequest is reachable from another owner (e.g. the blocked-client cycle).
 *
 * @param hybridReq Pointer to zeroed HybridRequest to initialize
 * @param sctx The search context for the hybrid request
 * @param requests Array of AREQ pointers, the hybrid request takes ownership
 * @param nrequests Number of requests in the array
 */
void HybridRequest_Init(HybridRequest *hybridReq, RedisSearchCtx *sctx, AREQ **requests, size_t nrequests, RedisModuleString **argv, uint32_t argc) {
    RS_ASSERT(sctx);
    QueryRequest_Init(&hybridReq->base, QUERY_REQUEST_KIND_HYBRID, &RSGlobalConfig.requestConfigParams,
                      &RSGlobalConfig.timeoutConfigParams, argv, argc);
    hybridReq->requests = requests;
    hybridReq->nrequests = nrequests;
    // Until parsing finds each VSIM arm's field type, the arms are taken to be the first
    // `nrequests` slots: SEARCH and a dense VSIM for the default two.
    RS_ASSERT(nrequests <= HYBRID_NUM_ARM_SLOTS);
    hybridReq->armMask = (HybridArmMask)((1u << nrequests) - 1);
    hybridReq->sctx = sctx;
    hybridReq->sctx->limits = &hybridReq->base.limits;
    hybridReq->kArgIndex = -1;
    rs_wall_clock now = {0};
    rs_wall_clock_init(&now);

    // Initialize return codes array for tracking subqueries final states
    hybridReq->subqueriesReturnCodes = rm_calloc(nrequests, sizeof(RPStatus));

    // Initialize the tail pipeline that will merge results from all requests
    hybridReq->tailPipeline = rm_calloc(1, sizeof(Pipeline));
    AGPLN_Init(&hybridReq->tailPipeline->ap);
    Pipeline_Initialize(hybridReq->tailPipeline, &hybridReq->base);
    QueryRequest_SetEndProcRef(&hybridReq->base, &hybridReq->tailPipeline->qctx.endProc);
    // Capture the background-scan-OOM warning flag while the spec is guaranteed
    // alive (main-thread command handling). The reply path reads only this
    // capture — it may run after the last strong spec reference was released.
    if (sctx && sctx->spec) {
      hybridReq->tailPipeline->qctx.bgScanOOM |=
          RS_AtomicBoolLoadRelaxed(&sctx->spec->scan_failed_OOM);
    }

    // Initialize pipelines for each individual request
    for (size_t i = 0; i < nrequests; i++) {
        initializeAREQ(requests[i]);
        Pipeline_Initialize(&requests[i]->pipeline, &requests[i]->base);
    }
    hybridReq->profileClocks.initClock = now;

}

void HybridRequest_BeginTimeoutCycle(HybridRequest *req, QueryRequestTimeoutKind kind) {
    QueryRequestLimits_BeginCycle(&req->base.limits, kind);
    for (size_t i = 0; i < req->nrequests; i++) {
        QueryRequestLimits_BeginCycle(&req->requests[i]->base.limits, kind);
    }
}

HybridRequest *HybridRequest_New(RedisSearchCtx *sctx, AREQ **requests, size_t nrequests, RedisModuleString **argv, uint32_t argc) {
    // The requests hold the full command; each sub takes its own holds — a
    // sub's borrows can outlive the container.
    HybridRequest *hybridReq = rm_calloc(1, sizeof(*hybridReq));
    HybridRequest_Init(hybridReq, sctx, requests, nrequests, argv, argc);
    return hybridReq;
}

void HybridRequest_InitArgsCursor(HybridRequest *req, ArgsCursor *ac, uint32_t argc) {
  // argc bounds the parse; the holds may cover a superset (debug flows).
  RS_ASSERT(argc <= req->base.args.argc);
  // The cursor covers the whole held command, pre-advanced past the command
  // and index names: recorded positions (sub queryOffsets, syntax-error
  // offsets) are relative to the full command.
  ArgsCursor_InitRString(ac, req->base.args.argv, (int)argc);
  AC_AdvanceBy(ac, argc > 2 ? 2 : argc);
}

/**
 * Free a HybridRequest and all its associated resources.
 * This function properly cleans up all individual AREQ requests, the tail pipeline,
 * error arrays, and the HybridRequest structure itself.
 *
 * @param req The HybridRequest to free
 */
void HybridRequest_Free(HybridRequest *req) {
    if (!req) return;

    // Cycle-end disposition of the sub-cursors: the container dies on the
    // main thread at the end of the initial cursor cycle, and each sub-cursor
    // has owned its sub since reservation, so execute the disposition the
    // cycle recorded — pause published cursors for reads, free the rest
    // (never published, or published in a cycle whose timeout reply exposed
    // no IDs). Subs without a cursor are the container's to release: AREQ_Free
    // tears down the pipeline (and its disk-iterator borrows) before
    // releasing the sctx and its diskQueryView, and the subs own no
    // RedisModuleCtx — each cycle lends and reclaims its own.
    const bool timedOut =
        QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits);
    // Spares past nrequests never got a cursor, so they take the AREQ_Free branch.
    for (size_t i = 0; i < array_len(req->requests); i++) {
      AREQ *sub = req->requests[i];
      struct Cursor *cursor = sub->base.cursorInfo.cursor;
      if (cursor) {
        // A parked sub never touches a ctx again; drop any foreground-cycle
        // borrow before the cursor takes over.
        AREQ_SearchCtx(sub)->redisCtx = NULL;
        const bool free_it =
            sub->base.cursorInfo.disposition != CURSOR_DISPOSITION_PAUSE || timedOut;
        sub->base.cursorInfo.cursor = NULL;
        sub->base.cursorInfo.disposition = CURSOR_DISPOSITION_FREE;
        AREQ_CursorEndOfCycle(sub, cursor, free_it);
      } else {
        AREQ_Free(sub);
      }
    }
    array_free(req->requests);
    if (req->armLabels) {
      array_free_ex(req->armLabels, rm_free(*(char **)ptr));
    }

    rm_free(req->subqueriesReturnCodes);
    req->subqueriesReturnCodes = NULL;

    // Free the tail search context
    if (req->sctx) {
      SearchCtx_Free(req->sctx);
    }

    // Free the tail pipeline
    if (req->tailPipeline) {
      Pipeline_Clean(req->tailPipeline);
      rm_free(req->tailPipeline);
      req->tailPipeline = NULL;
    }

    rm_free(req->debugParams);

    QueryRequest_Destroy(&req->base);

    rm_free(req);
}


static bool isSoftTailPipelineErrorCode(QueryErrorCode code) {
    return code == QUERY_ERROR_CODE_NO_PROP_VAL;
}

/* Borrow the first fatal error. Soft tail errors stay in the request for warning serialization. */
QueryError *HybridRequest_GetFatalError(HybridRequest *hreq) {
  if (!hreq) return NULL;

  QueryError *tailErr = &hreq->base.reply.err;
  if (QueryError_HasError(tailErr) && !isSoftTailPipelineErrorCode(QueryError_GetCode(tailErr))) {
    return tailErr;
  }

  for (size_t i = 0; i < hreq->nrequests; i++) {
    QueryError *subErr = &hreq->requests[i]->base.reply.err;
    if (QueryError_HasError(subErr)) return subErr;
  }

  return NULL;
}

/* Copy the selected error for callers that outlive or clear the request. */
int HybridRequest_GetError(HybridRequest *hreq, QueryError *status) {
  if (!hreq || !status) return REDISMODULE_ERR;
  QueryError *err = HybridRequest_GetFatalError(hreq);
  if (!err) return REDISMODULE_OK;
  QueryError_CloneFrom(err, status);
  return REDISMODULE_ERR;
}

void HybridRequest_ClearErrors(HybridRequest *req) {
  QueryError_ClearError(&req->base.reply.err);
  for (size_t i = 0; i < req->nrequests; i++) {
    QueryError_ClearError(&req->requests[i]->base.reply.err);
  }
}

// How many sub-requests to allocate before parsing, which may run off the main thread and so
// cannot create one. Every arm starts with a SEARCH or VSIM keyword, so counting them can only
// over-count (the word as a query or value), never under-count. Without unstable features a
// query has exactly the two arms of the stable syntax.
static size_t armsToAllocate(RedisModuleString **argv, uint32_t argc) {
  if (!RSGlobalConfig.enableUnstableFeatures) {
    return HYBRID_REQUEST_NUM_SUBQUERIES;
  }
  size_t keywords = 0;
  for (uint32_t i = 2; i < argc; i++) {
    const char *arg = RedisModule_StringPtrLen(argv[i], NULL);
    if (!strcasecmp(arg, "SEARCH") || !strcasecmp(arg, "VSIM")) {
      keywords++;
    }
  }
  if (keywords < HYBRID_REQUEST_NUM_SUBQUERIES) {
    return HYBRID_REQUEST_NUM_SUBQUERIES;
  }
  return keywords < HYBRID_NUM_ARM_SLOTS ? keywords : HYBRID_NUM_ARM_SLOTS;
}

HybridRequest *MakeDefaultHybridRequest(RedisSearchCtx *sctx, RedisModuleString **argv, uint32_t argc) {
  extern size_t NumShards;  // Declared in module.c
  const char *indexName = HiddenString_GetUnsafe(sctx->spec->specName, NULL);
  const size_t numArms = armsToAllocate(argv, argc);
  arrayof(AREQ*) requests = array_new(AREQ*, numArms);
  for (size_t i = 0; i < numArms; i++) {
    AREQ *arm = AREQ_New(argv, argc);
    // The subs borrow the handler's ctx, like the tail: whoever runs a cycle
    // lends each sub a ctx valid for that cycle and reclaims it at cycle end
    // (a background cycle's depleting threads each need a private one).
    arm->sctx = NewSearchCtxCEx(sctx->redisCtx, indexName, true, INDEXSPEC_LOAD_NOCOUNTERINC);
    requests = array_ensure_append_1(requests, arm);
  }
  return HybridRequest_New(sctx, requests, array_len(requests), argv, argc);
}

const char *HybridRequest_ArmLabel(const HybridRequest *req, size_t position) {
  RS_ASSERT(position < req->nrequests);
  if (req->armLabels) {
    return req->armLabels[position];
  }
  // Before parsing settles the arms, and for requests built without parsing.
  return IsHybridSearchSubquery(req->requests[position]) ? "SEARCH" : "VSIM";
}

char *HybridRequest_ArmSuffix(const HybridRequest *req, size_t position) {
  char *suffix = NULL;
  rm_asprintf(&suffix, "(%s)", HybridRequest_ArmLabel(req, position));
  return suffix;
}

void HybridRequest_SetArms(HybridRequest *req, AREQ **arms, size_t numArms, HybridArmMask mask) {
  RS_ASSERT(numArms == HybridArmMask_Count(mask) && numArms <= array_len(req->requests));
  // Move the arms to the front, keeping every other sub-request as a spare behind them.
  for (size_t i = 0; i < numArms; i++) {
    for (size_t j = i; j < array_len(req->requests); j++) {
      if (req->requests[j] == arms[i]) {
        AREQ *tmp = req->requests[i];
        req->requests[i] = req->requests[j];
        req->requests[j] = tmp;
        break;
      }
    }
    RS_ASSERT(req->requests[i] == arms[i]);
  }
  req->nrequests = numArms;
  req->armMask = mask;

  const size_t numVsim = numArms - HybridArmMask_Has(mask, SEARCH_INDEX);
  req->armLabels = array_new(char *, numArms);
  for (size_t i = 0; i < numArms; i++) {
    char *label;
    if (HybridArmMask_SlotAt(mask, i) == SEARCH_INDEX) {
      label = rm_strdup("SEARCH");
    } else if (numVsim == 1) {
      label = rm_strdup("VSIM");
    } else {
      rm_asprintf(&label, "VSIM @%s", arms[i]->parsedVectorData->fieldName);
    }
    array_append(req->armLabels, label);
  }
}

void AddValidationErrorContext(AREQ *req, QueryError *status) {
  if (QueryError_IsOk(status)) {
    return;
  }

  QEFlags reqFlags = AREQ_RequestFlags(req);

  // Check if this is a hybrid subquery
  bool isHybridVectorSubquery = reqFlags & QEXEC_F_IS_HYBRID_VECTOR_AGGREGATE_SUBQUERY;
  bool isHybridSearchSubquery = reqFlags & QEXEC_F_IS_HYBRID_SEARCH_SUBQUERY;

  RS_ASSERT (isHybridVectorSubquery ^ isHybridSearchSubquery);
  QueryErrorCode currentCode = QueryError_GetCode(status);

  if (currentCode == QUERY_ERROR_CODE_VECTOR_NOT_ALLOWED) {
    // Enhance generic vector error with hybrid context
    QueryError_ClearError(status);
    if (isHybridVectorSubquery) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_VECTOR_NOT_ALLOWED,
                                       "Vector expressions are not allowed in FT.HYBRID VSIM FILTER");
    } else if (isHybridSearchSubquery) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_VECTOR_NOT_ALLOWED,
                                       "Vector expressions are not allowed in FT.HYBRID SEARCH");
    } // won't reach here
  } else if (currentCode == QUERY_ERROR_CODE_WEIGHT_NOT_ALLOWED) {
    // Enhance generic weight error with hybrid context
    if (isHybridVectorSubquery) {
      QueryError_ClearError(status);
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_WEIGHT_NOT_ALLOWED,
                                       "Weight attributes are not allowed in FT.HYBRID VSIM FILTER");
    }
  }
}

void HybridRequest_PropagateTimeoutToSubqueries(HybridRequest *req) {
  // Propagate to each subquery AREQ so its RPNet wait observes the abort.
  // Without this the BG worker can stay parked on the channel even after the
  // hybrid-level flag is set.
  for (size_t i = 0; i < req->nrequests; i++) {
    if (req->requests[i]) {
      QueryRequestLimits_MarkTimedOut(&req->requests[i]->base.limits);
    }
  }
}

void HybridRequest_WakeAbortChannels(HybridRequest *req) {
  if (!req) {
    return;
  }
  QueryRequestAsyncState_WakeAbortChannel(&req->base.async);
  for (size_t i = 0; i < req->nrequests; i++) {
    if (req->requests[i]) {
      QueryRequestAsyncState_WakeAbortChannel(&req->requests[i]->base.async);
    }
  }
}

bool HybridRequest_TryClaimAggregateResults(HybridRequest *req) {
  bool expected = false;
  return atomic_compare_exchange_strong_explicit(&req->base.async.aggregatingResults, &expected,
                                                 true, memory_order_relaxed,
                                                 memory_order_relaxed);
}

void HybridRequest_SignalAggregateResultsComplete(HybridRequest *req) {
  pthread_mutex_lock(&req->base.async.aggregateResultsLock);
  req->base.async.aggregateResultsDone = true;
  pthread_cond_broadcast(&req->base.async.aggregateResultsCond);
  pthread_mutex_unlock(&req->base.async.aggregateResultsLock);
}

void HybridRequest_WaitForAggregateResultsComplete(HybridRequest *req) {
  pthread_mutex_lock(&req->base.async.aggregateResultsLock);
  while (!req->base.async.aggregateResultsDone) {
    pthread_cond_wait(&req->base.async.aggregateResultsCond,
                      &req->base.async.aggregateResultsLock);
  }
  pthread_mutex_unlock(&req->base.async.aggregateResultsLock);
}

#ifdef __cplusplus
}
#endif
