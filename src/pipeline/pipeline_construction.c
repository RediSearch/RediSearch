/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "pipeline/pipeline_construction.h"

#include <string.h>
#include <strings.h>
#include <sys/param.h>

#include "query_optimizer.h"
#include "vector_normalization.h"
#include "vector_index.h"
#include "iterators_ffi.h"
#include "query_eval_ffi.h"
#include "util/misc.h"
#include "search_disk.h"
#include "vecsim/vec_sim_common.h"
#include "aggregate/aggregate.h"
#include "aggregate/expr/expression.h"
#include "config.h"
#include "document.h"
#include "extension.h"
#include "field_spec.h"
#include "profile/profile.h"
#include "query.h"
#include "index_loading.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "query_flags.h"
#include "query_types.h"
#include "redisearch.h"
#include "redismodule.h"
#include "result_processor.h"
#include "result_processor_ffi.h"
#include "rlookup.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "rmutil/args.h"
#include "rmutil/rm_assert.h"
#include "score_explain.h"
#include "search_ctx.h"
#include "search_options.h"
#include "spec.h"
#include "util/arr/arr.h"
#include "util/dllist.h"

#ifdef __cplusplus
extern "C" {
#endif

static ResultProcessor *buildGroupRP(PLN_GroupStep *gstp, RLookup *srclookup,
                                     const RLookupKey ***loadKeys, uint32_t reqflags,
                                     GroupByLimits groupByLimits,
                                     QueryError *err) {
  arrayof(const char*) properties = PLNGroupStep_GetProperties(gstp);
  size_t nproperties = array_len(properties);
  // The property count is client-controlled, so keep these off the stack.
  const RLookupKey **srckeys = rm_malloc(2 * nproperties * sizeof(*srckeys));
  const RLookupKey **dstkeys = srckeys + nproperties;
  ResultProcessor *rp = NULL;
  Grouper *grp = NULL;
  for (size_t ii = 0; ii < nproperties; ++ii) {
    const char *fldname = properties[ii] + 1;  // account for the @-
    size_t fldname_len = strlen(fldname);
    srckeys[ii] = RLookup_GetKey_ReadEx(srclookup, fldname, fldname_len, RLOOKUP_F_NOFLAGS);
    if (!srckeys[ii]) {
      if (loadKeys) {
        // We failed to get the key for reading, so we know getting it for loading will succeed.
        srckeys[ii] = RLookup_GetKey_LoadEx(srclookup, fldname, fldname_len, fldname, RLOOKUP_F_NOFLAGS);
      }
      // We currently allow implicit loading only for known fields from the schema.
      // If we can't load keys, or the key we loaded is not in the schema, we fail.
      if (!srckeys[ii] || !(RLookupKey_GetFlags(srckeys[ii]) & RLOOKUP_F_SCHEMASRC)) {
        QueryError_SetWithUserDataFmt(err, QUERY_ERROR_CODE_NO_PROP_KEY, "No such property", " `%s`", fldname);
        goto cleanup;
      }
      *loadKeys = array_ensure_append_1(*loadKeys, srckeys[ii]);
    }
    dstkeys[ii] = RLookup_GetKey_WriteEx(&gstp->lookup, fldname, fldname_len, RLOOKUP_F_NOFLAGS);
    if (!dstkeys[ii]) {
      QueryError_SetWithUserDataFmt(err, QUERY_ERROR_CODE_DUP_FIELD, "Property", " `%s` specified more than once", fldname);
      goto cleanup;
    }
  }

  grp = Grouper_New(srckeys, dstkeys, nproperties, groupByLimits);

  for (size_t ii = 0, nreducers = array_len(gstp->reducers); ii < nreducers; ++ii) {
    // Build the actual reducer
    PLN_Reducer *pr = gstp->reducers + ii;
    const RLookupKey *input_key = NULL;
    if (pr->inputAlias) {
      input_key = RLookup_GetKey_Read(srclookup, pr->inputAlias, RLOOKUP_F_HIDDEN);
      if (!input_key) {
        QueryError_SetWithUserDataFmt(err, QUERY_ERROR_CODE_NO_PROP_KEY,
                                      "Property not loaded nor in pipeline", ": `%s`",
                                      pr->inputAlias);
        goto cleanup;
      }
    }
    ReducerOptions options = REDUCEROPTS_INIT(pr->name, &pr->args, srclookup, loadKeys, err,
                                              gstp->strictPrefix, pr->isLocal, input_key,
                                              reqflags);
    ReducerFactory ff = RDCR_GetFactory(pr->name);
    if (!ff) {
      // No such reducer!
      QueryError_SetWithUserDataFmt(err, QUERY_ERROR_CODE_NO_REDUCER, "No such reducer", ": %s", pr->name);
      goto cleanup;
    }
    Reducer *rr = ff(&options);
    if (!rr) {
      goto cleanup;
    }

    // Set the destination key for the grouper!
    uint32_t flags = pr->isHidden ? RLOOKUP_F_HIDDEN : RLOOKUP_F_NOFLAGS;
    RLookupKey *dstkey = RLookup_GetKey_Write(&gstp->lookup, pr->alias, flags);
    // Adding the reducer before validating the key, so we free the reducer if the key is invalid
    Grouper_AddReducer(grp, rr, dstkey);
    if (!dstkey) {
      QueryError_SetWithUserDataFmt(err, QUERY_ERROR_CODE_DUP_FIELD, "Property", " `%s` specified more than once", pr->alias);
      goto cleanup;
    }
  }

  rp = Grouper_GetRP(grp);

cleanup:
  if (!rp && grp) {
    Grouper_Free(grp);
  }
  rm_free(srckeys);
  return rp;
}

/** Pushes a processor up the stack. Returns the newly pushed processor
 * @param req the request
 * @param rp the processor to push
 * @param rpUpstream previous processor (used as source for rp)
 * @return the processor passed in `rp`.
 */
static ResultProcessor *pushRP(QueryProcessingCtx *ctx, ResultProcessor *rp, ResultProcessor *rpUpstream) {
  rp->upstream = rpUpstream;
  rp->parent = ctx;
  ctx->endProc = rp;
  return rp;
}

/**
 * Build the loader RP that fills lookup rows from the keyspace: the disk async
 * loader for disk-backed (flex) specs (HASH and JSON), RPLoader otherwise.
 * Construction is infallible for both (never returns NULL; allocation aborts
 * on OOM). NULL-safe on sctx/spec: coordinator pipelines run with a spec-less
 * search context and always get RPLoader. `forceLoad` only applies to RPLoader
 * (a JSON-dialect concern; the async loader owns its JSON handling
 * internally).
 */
static ResultProcessor *getLoaderRP(RedisSearchCtx *sctx, uint32_t reqflags, RLookup *lk,
                                    const RLookupKey **keys, size_t nkeys, bool forceLoad,
                                    uint32_t *outStateFlags) {
  if (sctx && sctx->spec && sctx->spec->diskSpec) {
    // The async loader sets QEXEC_S_HAS_LOAD in outStateFlags itself, like
    // RPLoader_New.
    ResultProcessor *rp =
        SearchDisk_NewAsyncLoaderResultProcessor(sctx, reqflags, lk, keys, nkeys, outStateFlags);
    RS_LOG_ASSERT(rp, "newAsyncLoaderResultProcessor failed");
    return rp;
  }
  return RPLoader_New(sctx, reqflags, lk, keys, nkeys, forceLoad, outStateFlags);
}

static ResultProcessor *getGroupRP(Pipeline *pipeline, const AggregationPipelineParams *params, PLN_GroupStep *gstp, ResultProcessor *rpUpstream,
                                   QueryError *status, bool forceLoad, uint32_t *outStateFlags) {
  RLookup *lookup = AGPLN_GetLookup(&pipeline->ap, &gstp->base, AGPLN_GETLOOKUP_PREV);
  RLookup *firstLk = AGPLN_GetLookup(&pipeline->ap, &gstp->base, AGPLN_GETLOOKUP_FIRST); // first lookup can load fields from redis
  const RLookupKey **loadKeys = NULL;
  ResultProcessor *groupRP = buildGroupRP(
      gstp, lookup, (firstLk == lookup && RLookup_HasIndexSpecCache(firstLk)) ? &loadKeys : NULL,
      params->common.reqflags, params->groupByLimits, status);

  if (!groupRP) {
    array_free(loadKeys);
    return NULL;
  }

  // See if we need a LOADER group here...?
  if (loadKeys) {
    ResultProcessor *rpLoader =
        getLoaderRP(params->common.sctx, params->common.reqflags, firstLk, loadKeys,
                    array_len(loadKeys), forceLoad, outStateFlags);
    array_free(loadKeys);
    rpUpstream = pushRP(&pipeline->qctx, rpLoader, rpUpstream);
  }

  // Reducers and implicit loaders have resolved their inputs. Later stages use
  // the group's output lookup, so the input keys must now remain append-only.
  RLookup_Seal(lookup);
  return pushRP(&pipeline->qctx, groupRP, rpUpstream);
}

static ResultProcessor *getYieldedValuesLoaderRP(RedisSearchCtx *sctx, const QueryAST *ast,
                                                 RLookup *rl, QueryError *status) {
  YieldRequest *requests = ast->yieldRequests;
  const bool loadsTags = ast->root && IndexLoading_TreeLoadsTag(ast->root);
  const RLookupKey **keys = loadsTags ? rm_calloc(array_len(requests), sizeof(*keys)) : NULL;
  uint32_t *numTagReaders =
      loadsTags ? rm_calloc(array_len(requests), sizeof(*numTagReaders)) : NULL;
  ResultProcessor *rp = NULL;
  for (size_t i = 0; i < array_len(requests); i++) {
    const char *name = requests[i].key_name;
    size_t name_len = strlen(name);
    if (IndexSpec_GetFieldWithLength(sctx->spec, name, name_len)) {
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_INDEX_EXISTS, "Property", " `%s` already exists in schema", name);
      goto cleanup;
    }
    // Set HIDDEN flag for internal yielded values
    uint32_t flags = requests[i].isInternal ? RLOOKUP_F_HIDDEN : RLOOKUP_F_NOFLAGS;

    RLookupKey *key = RLookup_GetKey_WriteEx(rl, name, name_len, flags);
    if (!key) {
      QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_DUP_FIELD, "Property", " `%s` specified more than once", name);
      goto cleanup;
    }
    if (keys) {
      keys[i] = key;
      numTagReaders[i] = requests[i].numTagReaders;
    }

    // In some cases the iterator that requested the additional field can be NULL (if some other iterator knows early
    // that it has no results), but we still want the rest of the pipeline to know about the additional field name,
    // because there is no syntax error and the sorter should be able to "sort" by this field.
    // If there is a handle to the node's RLookupKey, write the address if the handle is still valid.
    if (requests[i].key_handle && requests[i].key_handle->is_valid) {
      *requests[i].key_handle->key_ptr = key;
    }
  }
  rp = RPYieldedValuesLoader_New(keys, numTagReaders, keys ? array_len(requests) : 0);

cleanup:
  rm_free(keys);
  rm_free(numTagReaders);
  return rp;
}

// Whether the shards order rows by the case-folded sorting-vector value of this sort key, while
// the coordinator would see the raw document string: an unresolved key (the shards load it for
// us) whose field is a non-UNF sortable TEXT or TAG field. An explicitly loaded or computed key
// is not unresolved, and standalone orders it by its raw value too, so it must stay unfolded.
static bool sortKeyNeedsFold(const AggregationPipelineParams *params, const RLookupKey *key) {
  if (!params->coordSpec || !IsCoordinator(&params->common) || !IsAggregate(&params->common) ||
      IsHybrid(&params->common)) {
    return false;
  }
  if (!(RLookupKey_GetFlags(key) & RLOOKUP_F_UNRESOLVED)) {
    return false;
  }
  const FieldSpec *fs = IndexSpec_GetFieldWithLength(params->coordSpec, RLookupKey_GetName(key),
                                                     RLookupKey_GetNameLen(key));
  return fs && FieldSpec_IsSortable(fs) && !FieldSpec_IsUnf(fs) &&
         (FIELD_IS(fs, INDEXFLD_T_FULLTEXT) || FIELD_IS(fs, INDEXFLD_T_TAG));
}

// Returns true if the pipeline requires an arrange step.
// True for Hybrid where we did not run the optimization or when the optimizer
// decided we need an arrange step.
// This is always true for FT.AGGREGATE + WITHCOUNT, because the optimizer does
// not run and the type is Q_OPT_UNDECIDED)
static bool PipelineRequiresArrange(const AggregationPipelineParams *params) {
  bool result = false;
  result = IsHybrid(&params->common) ||
          (params->common.optimizer->type != Q_OPT_NO_SORTER);
  return result;
}

// Whether a step of `plan` before `stp` can write `key`, named `name`, into the rows: a LOAD of it
// or of every field, or an APPLY that takes its name. Only the scorer may write the score a field
// sorter publishes as the threshold.
static bool earlierStepWritesKey(const AGGPlan *plan, const PLN_BaseStep *stp,
                                 const RLookupKey *key, const char *name) {
  // A distributed plan has no root step, so the list's own head also ends the walk.
  for (const PLN_BaseStep *prev = PLN_PREV_STEP(stp);
       &prev->llnodePln != &plan->steps && prev->type != PLN_T_ROOT; prev = PLN_PREV_STEP(prev)) {
    if (prev->type == PLN_T_LOAD) {
      const PLN_LoadStep *load = (const PLN_LoadStep *)prev;
      if (prev->flags & PLN_F_LOAD_ALL) {
        return true;
      }
      for (size_t i = 0; i < load->nkeys; i++) {
        if (load->keys[i] == key) {
          return true;
        }
      }
    } else if (prev->type == PLN_T_APPLY && prev->alias && !strcmp(prev->alias, name)) {
      return true;
    }
  }
  return false;
}

// The coordinator's RPNet preloads the shard-summed WITHCOUNT total, which a stopped depleter
// rebases (see RPDepleter_SetTotalPreloaded).
static ResultProcessor *newDepleter(const AggregationPipelineParams *params) {
  ResultProcessor *rp = RPDepleter_New();
  if (IsCoordinator(&params->common) && IsAggregate(&params->common) &&
      HasWithCount(&params->common)) {
    RPDepleter_SetTotalPreloaded(rp);
  }
  return rp;
}

static ResultProcessor *getArrangeRP(Pipeline *pipeline, const AggregationPipelineParams *params, const PLN_BaseStep *stp,
                                     QueryError *status, ResultProcessor *up, bool forceLoad, uint32_t *outStateFlags) {
  ResultProcessor *rp = NULL;
  PLN_ArrangeStep astp_s = {.base = {.type = PLN_T_ARRANGE}};
  PLN_ArrangeStep *astp = (PLN_ArrangeStep *)stp;
  IndexSpec *spec = params->common.sctx ? params->common.sctx->spec : NULL; // check for sctx?
  // Store and count keys that require loading from Redis.
  const RLookupKey **loadKeys = NULL;
  // Sort keys the coordinator orders by a folded copy: the raw keys, and the hidden keys that
  // receive the copies.
  const RLookupKey **foldSrc = NULL;
  const RLookupKey **foldDst = NULL;

  if (!astp) {
    astp = &astp_s;
  }

  size_t maxResults = astp->offset + astp->limit;
  if (!maxResults) {
    maxResults = DEFAULT_LIMIT;
  }

  // TODO: unify if when req holds only maxResults according to the query type.
  //(SEARCH / AGGREGATE)
  maxResults = MIN(maxResults, params->maxResultsLimit);

  if (IsCount(&params->common) || !maxResults) {
    rp = RPCounter_New();
    up = pushRP(&pipeline->qctx, rp, up);
    return up;
  }

  bool RPDepleterAdded = false;
  bool RPPagerAdded = false;

  if (PipelineRequiresArrange(params)) {
    if (array_len(astp->sortKeys)) {
      size_t nkeys = array_len(astp->sortKeys);
      astp->sortkeysLK = rm_malloc(sizeof(*astp->sortKeys) * nkeys);

      const RLookupKey **sortkeys = astp->sortkeysLK;

      RLookup *lk = AGPLN_GetLookup(&pipeline->ap, stp, AGPLN_GETLOOKUP_PREV);

      for (size_t ii = 0; ii < nkeys; ++ii) {
        const char *keystr = astp->sortKeys[ii];
        RLookupKey *sortkey = RLookup_GetKey_Read(lk, keystr, RLOOKUP_F_NOFLAGS);
        if (!sortkey) {
          // if the key is not sortable, and also not loaded by another result processor,
          // add it to the loadkeys list.
          // We failed to get the key for reading, so we can't fail to get it for loading.
          sortkey = RLookup_GetKey_Load(lk, keystr, keystr, RLOOKUP_F_NOFLAGS);
          // We currently allow implicit loading only for known fields from the schema.
          // If the key we loaded is not in the schema, we fail.
          if (!sortkey || !(RLookupKey_GetFlags(sortkey) & RLOOKUP_F_SCHEMASRC)) {
            QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_NO_PROP_KEY, "Property", " `%s` not loaded nor in schema", keystr);
            goto end;
          }
          *array_ensure_tail(&loadKeys, const RLookupKey *) = sortkey;
        }
        if (sortKeyNeedsFold(params, sortkey)) {
          // Ordering by the raw key would disagree with the shards, which cut their MAX rows by
          // the folded value. Order by a hidden folded copy; the output keeps the raw value.
          const RLookupKey *foldKey = NULL;
          // The same field sorted twice reuses its copy.
          for (size_t jj = 0; jj < array_len(foldSrc); ++jj) {
            if (foldSrc[jj] == sortkey) foldKey = foldDst[jj];
          }
          if (!foldKey) {
            char *foldName;
            rm_asprintf(&foldName, "__sortkey_fold:%s", keystr);
            // A key of that name that this loop did not create belongs to the query (an alias
            // or loaded field): Write fails and the key stays unfolded rather than borrow it.
            foldKey = RLookup_GetKey_Write(lk, foldName, RLOOKUP_F_HIDDEN | RLOOKUP_F_NAMEALLOC);
            rm_free(foldName);
            if (foldKey) {
              *array_ensure_tail(&foldSrc, const RLookupKey *) = sortkey;
              *array_ensure_tail(&foldDst, const RLookupKey *) = foldKey;
            }
          }
          if (foldKey) sortkey = (RLookupKey *)foldKey;
        }
        sortkeys[ii] = sortkey;
      }
      if (foldSrc) {
        // Unresolved keys arrive from the shards, not from a loader, so the fold needs no
        // loader upstream of it.
        up = pushRP(&pipeline->qctx, RPSortKeyFold_New(foldSrc, foldDst, array_len(foldSrc)), up);
      }
      if (loadKeys) {
        // If we have keys to load, add a loader step.
        ResultProcessor *rpLoader =
            getLoaderRP(params->common.sctx, params->common.reqflags, lk, loadKeys,
                        array_len(loadKeys), forceLoad, outStateFlags);
        up = pushRP(&pipeline->qctx, rpLoader, up);
      }
      rp = RPSorter_NewByFields(maxResults, sortkeys, nkeys, astp->sortAscMap);
      // A descending sort on the score alone is a sort by score: the sorter can publish its
      // heap minimum as the threshold, and confirms the key is the scorer's once the chain is
      // complete. Not on the coordinator, whose rows come from the shards rather than from
      // iterators, nor with WITHCOUNT, whose total must count every match.
      if (params->diskScoreSkippingQuery && !IsCoordinator(&params->common) &&
          !HasWithCount(&params->common) && nkeys == 1 && !SORTASCMAP_GETASC(astp->sortAscMap, 0) &&
          !earlierStepWritesKey(&pipeline->ap, stp, sortkeys[0], astp->sortKeys[0])) {
        RPSorter_PublishScoreFieldThreshold(rp, sortkeys[0]);
      }
      up = pushRP(&pipeline->qctx, rp, up);

    } else if (IsHybrid(&params->common) ||
              (IsSearch(&params->common) && !IsOptimized(&params->common)) ||
              HasScorer(&params->common)) {
      // No sort? then it must be sort by score, which is the default.
      // In optimize mode, add sorter for queries with a scorer.
      // Resolve the score-tie-break field if one was requested.
      const RLookupKey *scoreTieBreakKey = NULL;
      if (astp->scoreTieBreakField) {
        RLookup *lk = AGPLN_GetLookup(&pipeline->ap, stp, AGPLN_GETLOOKUP_PREV);
        scoreTieBreakKey = RLookup_GetKey_Read(lk, astp->scoreTieBreakField, RLOOKUP_F_HIDDEN);
      }
      // WITHCOUNT's total must count every match, so it publishes no threshold.
      rp = RPSorter_NewByScore(maxResults, scoreTieBreakKey,
                               params->diskScoreSkippingQuery && !HasWithCount(&params->common));
      up = pushRP(&pipeline->qctx, rp, up);
    }
  }

  if (astp->offset || (astp->limit && !rp)) {
    if (HasDepleter(&params->common)) {
      rp = newDepleter(params);
      up = pushRP(&pipeline->qctx, rp, up);
      RPDepleterAdded = true;
    }

    rp = RPPager_New(astp->offset, astp->limit);
    up = pushRP(&pipeline->qctx, rp, up);
    RPPagerAdded = true;
  } else if (IsSearch(&params->common) && IsOptimized(&params->common) && !rp) {
    rp = RPPager_New(0, maxResults);
    up = pushRP(&pipeline->qctx, rp, up);
    RPPagerAdded = true;
  }

  if (HasDepleter(&params->common)) { // We need to add a RPDepleter
    if (!RPDepleterAdded) {
      rp = newDepleter(params);
      up = pushRP(&pipeline->qctx, rp, up);
      RPDepleterAdded = true;
    }

    // Add Limiter at the coordinator when a depleter is required:
    // 1. If there is no SORTBY, otherwise, the LIMIT is managed by the sorter.
    // 2. If there is a SORTBY, but with offset, the sorter can't handle the offset.
    if (((astp->isLimited && !IsInternal(&params->common)) &&
      ((!HasSortBy(&params->common) || HasSortBy(&params->common) && astp->offset )))) {
      if (!RPPagerAdded) {
        rp = RPPager_New(astp->offset, astp->limit);
        up = pushRP(&pipeline->qctx, rp, up);
        RPPagerAdded = true;
      }
    }
  }

end:
  array_free(loadKeys);
  array_free(foldSrc);
  array_free(foldDst);
  return rp;
}

// Assumes that the spec is locked
static ResultProcessor *getScorerRP(Pipeline *pipeline, RLookup *rl, const RLookupKey *scoreKey, const QueryPipelineParams *params) {
  const char *scorer = params->scorerName;
  if (!scorer) {
    scorer = RSGlobalConfig.defaultScorer;
  }
  RS_LOG_ASSERT(scorer, "No scorer name");
  ScoringFunctionArgs scargs = {0};
  if (params->common.reqflags & QEXEC_F_SEND_SCOREEXPLAIN) {
    scargs.scrExp = rm_calloc(1, sizeof(RSScoreExplain));
  }
  if (!strcmp(scorer, BM25_STD_NORMALIZED_TANH_SCORER_NAME)) {
    // Add the tanh factor to the scoring function args
    scargs.tanhFactor = params->reqConfig->BM25STD_TanhFactor;
  }
  ExtScoringFunctionCtx *fns = Extensions_GetScoringFunction(&scargs, scorer);
  RS_LOG_ASSERT(fns, "Extensions_GetScoringFunction failed");
  IndexSpec_GetStats(params->common.sctx->spec, &scargs.indexStats);
  scargs.qdata = params->ast->udata;
  scargs.qdatalen = params->ast->udatalen;
  ResultProcessor *rp = RPScorer_New(fns, &scargs, scoreKey);
  return rp;
}

bool hasQuerySortby(const AGGPlan *pln) {
  const PLN_BaseStep *bstp = AGPLN_FindStep(pln, NULL, NULL, PLN_T_GROUP);
  const PLN_ArrangeStep *arng = (PLN_ArrangeStep *)AGPLN_FindStep(pln, NULL, bstp, PLN_T_ARRANGE);
  return arng && array_len(arng->sortKeys);
}

static int processLoadStepArgs(PLN_LoadStep *loadStep, RLookup *lookup, uint32_t loadFlags,
                               QueryError *status) {
  if (!loadStep || !lookup) {
    return REDISMODULE_ERR;
  }

  // Use the original ArgsCursor directly
  ArgsCursor *ac = &loadStep->args;

    // Process all arguments in the ArgsCursor
  while (!AC_IsAtEnd(ac)) {
    size_t name_len;
    const char *name, *path = AC_GetStringNC(ac, &name_len);

    // Handle path prefix (@)
    path = ExtractKeyName(path, &name_len, status, loadStep->strictPrefix, "LOAD");
    if (!path) {
      return REDISMODULE_ERR;
    }

    // Check for AS alias
    if (AC_AdvanceIfMatch(ac, SPEC_AS_STR)) {
      int rv = AC_GetString(ac, &name, &name_len, 0);
      if (rv != AC_OK) {
        if (status) {
          QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "LOAD path AS name - must be accompanied with NAME");
        }
        return REDISMODULE_ERR;
      } else if (!strcasecmp(name, SPEC_AS_STR)) {
        if (status) {
          QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Alias for LOAD cannot be `AS`");
        }
        return REDISMODULE_ERR;
      }
    } else {
      // Set the name to the path. name_len is already the length of the path.
      name = path;
    }

    // Create the RLookupKey
    RLookupKey *kk = RLookup_GetKey_LoadEx(lookup, name, name_len, path, loadFlags);
    // We only get a NULL return if the key already exists, which means
    // that we don't need to retrieve it again.
    if (kk && loadStep->nkeys < loadStep->args.argc) {
      loadStep->keys[loadStep->nkeys++] = kk;
    }
  }

  return REDISMODULE_OK;
}

ResultProcessor *processLoadStep(PLN_LoadStep *loadStep, RLookup *lookup,
                                RedisSearchCtx *sctx, uint32_t reqflags, uint32_t loadFlags,
                                bool forceLoad, uint32_t *outStateFlags, QueryError *status) {
  if (!loadStep || !lookup || !sctx) {
    return NULL;
  }

  // Process the LOAD step arguments to populate keys array
  if (processLoadStepArgs(loadStep, lookup, loadFlags, status) != REDISMODULE_OK) {
    return NULL;
  }

  if (loadStep->nkeys || loadStep->base.flags & PLN_F_LOAD_ALL) {
    ResultProcessor *rp = getLoaderRP(sctx, reqflags, lookup, loadStep->keys, loadStep->nkeys,
                                      forceLoad, outStateFlags);

    if (isSpecJson(sctx->spec) && !sctx->spec->diskSpec) {
      // On JSON (in-memory), load all gets the serialized value of the doc, and
      // doesn't make the fields available. The disk async loader owns the
      // RLOOKUP_OPT_ALLLOADED decision internally.
      RLookup_DisableOptions(lookup, RLOOKUP_OPT_ALLLOADED);
    }

    return rp;
  }

  return NULL;
}

#define PUSH_RP()                                      \
  rpUpstream = pushRP(&pipeline->qctx, rp, rpUpstream); \
  rp = NULL;

/**
 * Builds the document search and scoring pipeline that executes queries against the index.
 * This creates the initial pipeline components that find matching documents and calculate
 * their relevance scores, providing the foundation for subsequent aggregation and filtering stages.
 */
void Pipeline_BuildQueryPart(Pipeline *pipeline, QueryPipelineParams *params, QueryError *status) {
  IndexSpecCache *cache = IndexSpec_GetSpecCache(params->common.sctx->spec);
  RS_LOG_ASSERT(cache, "IndexSpec_GetSpecCache failed")
  RLookup *first = AGPLN_GetLookup(&pipeline->ap, NULL, AGPLN_GETLOOKUP_FIRST);

  RLookup_SetCache(first, cache);

  // Initialize the buffering policy from request flags. Highlighting needs the
  // index result downstream; score-returning requests stay on the conservative
  // copy path to preserve existing rich-result behavior. matched_terms() is
  // detected later while building APPLY/FILTER steps and may force copying even
  // without scores. The query and output parts share this qctx, so setting it
  // here covers the whole pipeline.
  pipeline->qctx.skipIndexResultDeepCopy =
      !QEFlags_RequireIndexResultsDownstream(params->common.reqflags);

  RS_ASSERT(params->iteratorTree);
  // A hybrid subquery that ends early is merged as empty and successful.
  ResultProcessor *rp = QueryIteratorTree_IntoResultProcessor(
      params->iteratorTree, params->querySlots, params->keySpaceVersion, params->common.sctx,
      params->common.reqflags & QEXEC_F_PROFILE,
      IsHybridSearchSubquery(&params->common) || IsHybridVectorSubquery(&params->common));
  // Ownership of the iterator tree and the slot ranges is now with the pipeline.
  params->iteratorTree = NULL;
  params->querySlots = NULL;
  ResultProcessor *rpUpstream = NULL;
  pipeline->qctx.rootProc = pipeline->qctx.endProc = rp;
  PUSH_RP();
  RPQueryIterator_ConfigureAsyncIO(rpUpstream);

  // Load the values the iterators yielded into each row, under their RLookup keys.
  // We need this RP only if yieldRequests is not empty.
  if (params->ast->yieldRequests) {
    rp = getYieldedValuesLoaderRP(params->common.sctx, params->ast, first, status);
    if (!rp) {
      return;
    }
    PUSH_RP();
  }

  /** Create a scorer if:
   *  * WITHSCORES/ADDSCORES is defined
   *  * there is no subsequent sorter within this grouping */
  const int reqflags = params->common.reqflags;

  // Check if scores are explicitly requested (WITHSCORES/ADDSCORES)
  const bool scoresExplicitlyRequested = (reqflags & (QEXEC_F_SEND_SCORES | QEXEC_F_SEND_SCORES_AS_FIELD));

  // Check if this is a search or hybrid search subquery that returns rows
  const bool isSearchReturningRows = (IsSearch(&params->common) || IsHybridSearchSubquery(&params->common)) &&
                               !(reqflags & QEXEC_F_NOROWS);

  // Check if scoring is needed based on optimization settings or sorting requirements
  bool scoringNeeded = false;
  if (isSearchReturningRows) {
    if (reqflags & QEXEC_OPTIMIZE) {
      // When optimized, check if optimizer has a scorer
      scoringNeeded = (params->common.optimizer->scorerType != SCORER_TYPE_NONE);
    } else {
      // When not optimized, check if there's no explicit sorting (which would handle scoring)
      scoringNeeded = !hasQuerySortby(&pipeline->ap);
    }
  }

  if (scoresExplicitlyRequested || (isSearchReturningRows && scoringNeeded)) {
    const RLookupKey *scoreKey = NULL;
    if (HasScoreInPipeline(&params->common)) {
      if (params->common.scoreAlias) {
        scoreKey = RLookup_GetKey_Write(first, params->common.scoreAlias, RLOOKUP_F_NOFLAGS);
        if (!scoreKey) {
          QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_DUP_FIELD, "Could not create score alias, name already exists in query", "%s", params->common.scoreAlias);
          return;
        }
      } else {
        scoreKey = RLookup_GetKey_Write(first, UNDERSCORE_SCORE, RLOOKUP_F_OVERRIDE);
      }
    }

    rp = getScorerRP(pipeline, first, scoreKey, params);
    PUSH_RP();
    const char *scorerName = params->scorerName;
    if (scorerName && !strcmp(scorerName, BM25_STD_NORMALIZED_MAX_SCORER_NAME)) {
      rp = RPMaxScoreNormalizer_New(scoreKey);
      PUSH_RP();
    }
  }
}

/**
 * This handles the RETURN and SUMMARIZE keywords, which operate on the result
 * which is about to be returned. It is only used in FT.SEARCH mode
 */
int buildOutputPipeline(Pipeline *pipeline, const AggregationPipelineParams* params, uint32_t loadFlags, QueryError *status, bool forceLoad, uint32_t *outStateFlags) {
  AGGPlan *pln = &pipeline->ap;
  ResultProcessor *rp = NULL, *rpUpstream = pipeline->qctx.endProc;

  RLookup *lookup = AGPLN_GetLookup(pln, NULL, AGPLN_GETLOOKUP_LAST);
  // Add a LOAD step...
  const RLookupKey **loadkeys = NULL;
  if (params->outFields->explicitReturn) {
    // Go through all the fields and ensure that each one exists in the lookup stage
    loadFlags |= RLOOKUP_F_EXPLICITRETURN;
    for (size_t ii = 0; ii < params->outFields->numFields; ++ii) {
      const ReturnedField *rf = params->outFields->fields + ii;
      RLookupKey *lk = RLookup_GetKey_Load(lookup, rf->name, rf->path, loadFlags);
      if (lk) {
        *array_ensure_tail(&loadkeys, const RLookupKey *) = lk;
      }
    }
  }

  // If we have explicit return and some of the keys' values are missing,
  // or if we don't have explicit return, meaning we use LOAD ALL
  if (loadkeys || !params->outFields->explicitReturn) {
    RedisSearchCtx *sctx = params->common.sctx;
    rp = getLoaderRP(sctx, params->common.reqflags, lookup, loadkeys, array_len(loadkeys),
                     forceLoad, outStateFlags);
    if (isSpecJson(sctx->spec) && !sctx->spec->diskSpec) {
      // On JSON (in-memory), load all gets the serialized value of the doc, and
      // doesn't make the fields available. The disk async loader owns the
      // RLOOKUP_OPT_ALLLOADED decision internally.
      RLookup_DisableOptions(lookup, RLOOKUP_OPT_ALLLOADED);
    }
    array_free(loadkeys);
    PUSH_RP();
  }

  if (params->common.reqflags & QEXEC_F_SEND_HIGHLIGHT) {
    RLookup *lookup = AGPLN_GetLookup(pln, NULL, AGPLN_GETLOOKUP_LAST);
    for (size_t ii = 0; ii < params->outFields->numFields; ++ii) {
      ReturnedField *ff = params->outFields->fields + ii;
      if (params->outFields->defaultField.mode == SummarizeMode_None && ff->mode == SummarizeMode_None) {
        // Ignore - this is a field for `RETURN`, not `SUMMARIZE`
        // (Default mode is not any of the summarize modes, and also there is no mode explicitly specified for this field)
        continue;
      }
      RLookupKey *kk = RLookup_GetKey_Read(lookup, ff->name, RLOOKUP_F_NOFLAGS);
      if (!kk) {
        QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_NO_PROP_KEY, "No such property", " `%s`", ff->name);
        goto error;
      } else if (!(RLookupKey_GetFlags(kk) & RLOOKUP_F_SCHEMASRC)) {
        QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_INVAL, "Property", " `%s` is not in schema", ff->name);
        goto error;
      }
      ff->lookupKey = kk;
    }
    rp = RPHighlighter_New(params->language, params->outFields, lookup,
                           isSpecJson(params->common.sctx->spec));
    PUSH_RP();
  }

  return REDISMODULE_OK;
error:
  return REDISMODULE_ERR;
}

// Whether `expr` (or any sub-expression) calls a function that reads the
// result's RSIndexResult. matched_terms() is currently the only such function;
// an APPLY/FILTER using it after a buffering step needs the index result kept
// alive, so the buffering RP must deep-copy rather than drop the borrow.
static bool exprReadsIndexResult(const RSExpr *expr) {
  if (!expr) return false;
  switch (expr->t) {
    case RSExpr_Function:
      if (expr->func.name && !strcasecmp(expr->func.name, "matched_terms")) {
        return true;
      }
      if (expr->func.args) {
        for (size_t i = 0; i < expr->func.args->len; i++) {
          if (exprReadsIndexResult(expr->func.args->args[i])) return true;
        }
      }
      return false;
    case RSExpr_Op:
      return exprReadsIndexResult(expr->op.left) || exprReadsIndexResult(expr->op.right);
    case RSExpr_Predicate:
      return exprReadsIndexResult(expr->pred.left) || exprReadsIndexResult(expr->pred.right);
    case RSExpr_Inverted:
      return exprReadsIndexResult(expr->inverted.child);
    case RSExpr_Literal:
    case RSExpr_Property:
      return false;
  }
  return false;
}

int Pipeline_BuildAggregationPart(Pipeline *pipeline, const AggregationPipelineParams *params, uint32_t *outStateFlags, QueryError *status) {
  AGGPlan *pln = &pipeline->ap;
  ResultProcessor *rp = NULL, *rpUpstream = pipeline->qctx.endProc;
  RedisSearchCtx *sctx = params->common.sctx;
  int requestFlags = params->common.reqflags;

  // If we have a JSON spec, and an "old" API version (DIALECT < 3), we don't store all the data of a multi-value field
  // in the SV as we want to return it, so we need to load and override all requested return fields that are SV source.
  bool forceLoad = sctx && isSpecJson(sctx->spec) && (sctx->apiVersion < APIVERSION_RETURN_MULTI_CMP_FIRST);
  uint32_t loadFlags = forceLoad ? RLOOKUP_F_FORCELOAD : RLOOKUP_F_NOFLAGS;

  // Whether we've applied a SORTBY yet..
  int hasArrange = 0;

  for (const DLLIST_node *nn = pln->steps.next; nn != &pln->steps; nn = nn->next) {
    const PLN_BaseStep *stp = DLLIST_ITEM(nn, PLN_BaseStep, llnodePln);

    switch (stp->type) {
      case PLN_T_GROUP: {
        // Adds group result processor and loader if needed.
        rpUpstream = getGroupRP(pipeline, params, (PLN_GroupStep *)stp, rpUpstream, status, forceLoad, outStateFlags);
        if (!rpUpstream) {
          goto error;
        }
        break;
      }

      case PLN_T_ARRANGE: {
        rp = getArrangeRP(pipeline, params, stp, status, rpUpstream, forceLoad, outStateFlags);
        if (!rp) {
          goto error;
        }
        hasArrange = 1;
        rpUpstream = rp;

        break;
      }

      case PLN_T_APPLY:
      case PLN_T_FILTER: {
        PLN_MapFilterStep *mstp = (PLN_MapFilterStep *)stp;
        mstp->parsedExpr = ExprAST_Parse(mstp->expr, status);
        if (!mstp->parsedExpr) {
          goto error;
        }

        // matched_terms() reads the result's index result; if any APPLY/FILTER
        // needs it, buffering RPs must deep-copy it rather than drop the borrow.
        if (exprReadsIndexResult(mstp->parsedExpr)) {
          pipeline->qctx.skipIndexResultDeepCopy = false;
        }

        // Ensure the lookups can actually find what they need
        RLookup *curLookup = AGPLN_GetLookup(pln, stp, AGPLN_GETLOOKUP_PREV);
        if (ExprAST_GetLookupKeys(mstp->parsedExpr, curLookup, status) == EXPR_EVAL_ERR) {
          goto error;
        }

        if (stp->type == PLN_T_APPLY) {
          uint32_t flags = mstp->noOverride ? RLOOKUP_F_NOFLAGS : RLOOKUP_F_OVERRIDE;
          RLookupKey *dstkey = RLookup_GetKey_Write(curLookup, stp->alias, flags);
          if (!dstkey) {
            // Can only happen if we're in noOverride mode
            QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_DUP_FIELD, "Property", " `%s` specified more than once", stp->alias);
            goto error;
          }
          rp = RPEvaluator_NewProjector(mstp->parsedExpr, curLookup, dstkey);
        } else {
          rp = RPEvaluator_NewFilter(mstp->parsedExpr, curLookup);
        }
        PUSH_RP();
        break;
      }

      case PLN_T_LOAD: {
        PLN_LoadStep *lstp = (PLN_LoadStep *)stp;
        RLookup *curLookup = AGPLN_GetLookup(pln, stp, AGPLN_GETLOOKUP_PREV);
        RLookup *rootLookup = AGPLN_GetLookup(pln, NULL, AGPLN_GETLOOKUP_FIRST);
        if (curLookup != rootLookup) {
          QueryError_SetError(status, QUERY_ERROR_CODE_INVAL,
                              "LOAD cannot be applied after projectors or reducers");
          goto error;
        }

        // Process the complete LOAD step
        rp = processLoadStep(lstp, curLookup, params->common.sctx, params->common.reqflags,
                            loadFlags, forceLoad, outStateFlags, status);
        if (QueryError_HasError(status)) {
          return REDISMODULE_ERR;
        }
        if (rp) {
          PUSH_RP();
        }
        break;
      }

      case PLN_T_VECTOR_NORMALIZER: {
        PLN_VectorNormalizerStep *vnStep = (PLN_VectorNormalizerStep *)stp;

        // Resolve vector field to get distance metric
        const FieldSpec *vectorField = IndexSpec_GetFieldWithLength(params->common.sctx->spec,
                                                                     vnStep->vectorFieldName,
                                                                     strlen(vnStep->vectorFieldName));
        if (!vectorField || !FIELD_IS(vectorField, INDEXFLD_T_VECTOR)) {
          QueryError_SetError(status, QUERY_ERROR_CODE_SYNTAX, "Invalid vector field for normalization");
          goto error;
        }

        // Extract distance metric from vector field
        VecSimMetric metric = getVecSimMetricFromVectorField(vectorField);

        // Get appropriate normalization function
        VectorNormFunction normFunc = getVectorNormalizationFunction(metric);

        // Get score key for writing normalized scores
        RLookup *curLookup = AGPLN_GetLookup(pln, stp, AGPLN_GETLOOKUP_PREV);
        RS_ASSERT(curLookup);
        const RLookupKey *scoreKey = RLookup_GetKey_Read(curLookup, vnStep->distanceFieldAlias, RLOOKUP_F_NOFLAGS);
        // Create vector normalizer result processor
        rp = RPVectorNormalizer_New(normFunc, scoreKey);
        PUSH_RP();
        break;
      }

      case PLN_T_ROOT:
        // Placeholder step for initial lookup
        break;
      case PLN_T_DISTRIBUTE:
        // This is the root already
        break;
      case PLN_T_INVALID:
      case PLN_T__MAX:
        // not handled yet
        RS_ABORT("Oops");
        break;
    }
  }

  // If no LIMIT or SORT has been applied, do it somewhere here so we don't
  // return the entire matching result set!
  if (!hasArrange &&
        (IsSearch(&params->common) || IsHybridSearchSubquery(&params->common) ||
        (IsAggregate(&params->common) && HasDepleter(&params->common)))) {
    rp = getArrangeRP(pipeline, params, NULL, status, rpUpstream, forceLoad, outStateFlags);
    if (!rp) {
      goto error;
    }
    rpUpstream = rp;
  }

  // If this is an FT.SEARCH command which requires returning of some of the
  // document fields, handle those options in this function
  if ((requestFlags & QEXEC_F_IS_SEARCH) && !(requestFlags & QEXEC_F_SEND_NOFIELDS)) {
    if (buildOutputPipeline(pipeline, params, loadFlags, status, forceLoad, outStateFlags) != REDISMODULE_OK) {
      goto error;
    }
  }

  // In profile mode, we need to add RP_Profile before each RP
  if ((requestFlags & QEXEC_F_PROFILE) && pipeline->qctx.endProc) {
    Profile_AddRPs(&pipeline->qctx);
  }

  //pipeline->stateflags |= outStateflags;
  return REDISMODULE_OK;
error:
  return REDISMODULE_ERR;
}

#ifdef __cplusplus
}
#endif
