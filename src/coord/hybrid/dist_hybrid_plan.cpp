/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "dist_hybrid_plan.h"

#include <stddef.h>
#include <stdio.h>
#include <string.h>
#include <string>
#include <vector>

#include "hybrid/hybrid_lookup_context.h"
#include "hybrid/hybrid_request.h"
#include "concurrent_ctx.h"
#include "aggregate/aggregate.h"
#include "aggregate/aggregate_plan.h"
#include "dist_plan.h"
#include "profile/profile.h"
#include "query_error_ffi.h"
#include "query_flags.h"
#include "redismodule.h"
#include "result_processor.h"
#include "result_processor_ffi.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "search_ctx.h"
#include "spec.h"
#include "util/references.h"


static void pushResultProcessor(QueryProcessingCtx *qctx, ResultProcessor *rp) {
  rp->upstream = qctx->endProc;
  rp->parent = qctx;
  qctx->endProc = rp;
}

// should make sure the product of AREQ_BuildPipeline would result in rpSorter only (can set up the aggplan to be a sorter only)
int HybridRequest_BuildDistributedDepletionPipeline(HybridRequest *req,
                                                    const HybridPipelineParams *params) {
  // Create synchronization context for coordinating depleter processors
  StrongRef sync_ref = DepleterSync_New(req->nrequests);

  // Build individual pipelines for each search request
  for (size_t i = 0; i < req->nrequests; i++) {
      AREQ *areq = req->requests[i];

      AREQ_AddRequestFlags(areq, QEXEC_F_IS_COORDINATOR);

      int rc = AREQ_BuildPipeline(areq, &areq->base.reply.err);
      if (rc != REDISMODULE_OK) {
          StrongRef_Release(sync_ref);
          return REDISMODULE_ERR;
      }

      // Obtain the query processing context for the current AREQ
      QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(areq);
      // Each subquery yields at most WINDOW results to the merger.
      qctx->resultLimit = HybridScoringContext_GetWindow(params->scoringCtx);
      // Create a depleter processor to extract results from this pipeline
      // The depleter will feed results to the hybrid merger
      RedisSearchCtx *depletingThread = AREQ_SearchCtx(areq);
      ResultProcessor *depleter = RPSafeDepleter_New(StrongRef_Clone(sync_ref), depletingThread,
                                                     ConcurrentSearch_GetPool());
      pushResultProcessor(qctx, depleter);
      if (qctx->isProfile) {
        pushResultProcessor(qctx, RPProfile_New(qctx->endProc, qctx));
      }
  }

  // Release the sync reference as depleters now hold their own references
  StrongRef_Release(sync_ref);
  return REDISMODULE_OK;
}

struct SerializedLoadKey {
  const RLookupKey *key;
  std::string wireAlias;
};

static void serializeUnresolvedKeys(arrayof(char*) *target,
                                    const std::vector<SerializedLoadKey> &keys) {
  if (!keys.empty()) {
    size_t tokenCount = 0;
    for (const auto &entry : keys) {
      tokenCount += entry.wireAlias.empty() ? 1 : 3;
    }
    array_append(*target, rm_strndup("LOAD", 4));
    char *buffer;
    rm_asprintf(&buffer, "%lu", (unsigned long)tokenCount);
    array_append(*target, buffer);
    for (const auto &entry : keys) {
      const RLookupKey *kk = entry.key;
      // json paths should be serialized as is to avoid weird names
      if (RLookupKey_GetName(kk)[0] == '$') {
        buffer = rm_strndup(RLookupKey_GetName(kk), RLookupKey_GetNameLen(kk));
      } else {
        rm_asprintf(&buffer, "@%.*s", (int)RLookupKey_GetNameLen(kk), RLookupKey_GetName(kk));
      }
      array_append(*target, buffer);
      if (!entry.wireAlias.empty()) {
        array_append(*target, rm_strndup("AS", 2));
        array_append(*target, rm_strndup(entry.wireAlias.c_str(), entry.wireAlias.size()));
      }
    }
  }
}

static std::string allocHiddenWireAlias(const RLookup *tailLookup, size_t &counter) {
  for (;;) {
    char buf[64];
    int len = snprintf(buf, sizeof(buf), "__rs_hybrid_hidden_%zu", counter++);
    if (RLookup_FindFieldInSpecCache(tailLookup, buf) != NULL) {
      continue;
    }
    bool exists = false;
    RLOOKUP_FOREACH(existing, tailLookup, {
      const char *ename = RLookupKey_GetName(existing);
      const size_t elen = RLookupKey_GetNameLen(existing);
      if (elen == (size_t)len && memcmp(ename, buf, elen) == 0) {
        exists = true;
        break;
      }
    });
    if (!exists) {
      return std::string(buf, (size_t)len);
    }
  }
}

static bool isSchemaSpecialField(const IndexSpecCache *cache, const char *name, size_t nameLen) {
  if (!cache) {
    return false;
  }
  const char *specials[3] = {cache->lang_field, cache->score_field, cache->payload_field};
  for (const char *sp : specials) {
    if (sp && strlen(sp) == nameLen && memcmp(sp, name, nameLen) == 0) {
      return true;
    }
  }
  return false;
}

arrayof(char*) HybridRequest_BuildDistributedPipeline(HybridRequest *hreq,
    HybridPipelineParams *hybridParams,
    RLookup **lookups,
    QueryError *status) {
    // The score alias for text is not part of a step to be distributed at this present time
    // We need to open the alias in the distributed lookup
    AREQ *searchReq = hreq->requests[SEARCH_INDEX];
    if (searchReq->searchopts.scoreAlias) {
      auto dstp = (PLN_DistributeStep *)AGPLN_FindStep(AREQ_AGGPlan(searchReq), NULL, NULL, PLN_T_DISTRIBUTE);
      RLookup_GetKey_Write(&dstp->lk, searchReq->searchopts.scoreAlias, RLOOKUP_F_NOFLAGS);
    }

    RLookup *tailLookup = AGPLN_GetLookup(HybridRequest_TailAGGPlan(hreq), NULL, AGPLN_GETLOOKUP_FIRST);
    // Keep the spec cache attached for schema-special field hiding
    // (hidden_if_schema_special) and thread-safe field metadata lookups below.
    // Acquire the spec read lock around snapshotting the cache so concurrent
    // FT.ALTER cannot replace sp->spcache while we read it.
    bool isJson = false;
    const IndexSpecCache *specCache = NULL;
    if (hreq->sctx && hreq->sctx->spec) {
      const bool alreadyLocked = IndexSpec_IsLocked(hreq->sctx->spec);
      if (!alreadyLocked) {
        IndexSpec_LockRead(hreq->sctx->spec);
      }
      isJson = isSpecJson(hreq->sctx->spec);
      IndexSpecCache *ownedCache = IndexSpec_GetSpecCache(hreq->sctx->spec);
      specCache = ownedCache;
      RLookup_SetCache(tailLookup, ownedCache);
      if (!alreadyLocked) {
        IndexSpec_Unlock(hreq->sctx->spec);
      }
    }

    int rc = HybridRequest_BuildDistributedDepletionPipeline(hreq, hybridParams);
    if (rc != REDISMODULE_OK) {
      // The error is set at either the tail or the subqueries error array
      // need to copy it to the status so it will be visible to the user
      HybridRequest_GetError(hreq, status);
      HybridRequest_ClearErrors(hreq);
      return NULL;
    }

    // Add keys from all source lookups to create unified schema before opening
    // the score key.
    // Skip for 'LOAD *' - keys are created dynamically during loading and will
    // be synchronized lazily in RLookupRow_WriteFieldsFrom when first needed.
    if (!(hreq->reqflags & QEXEC_AGG_LOAD_ALL)) {
      HybridRequest_SynchronizeLookupKeys(hreq);
    }

    // Open the key outside the RLOOKUP_OPT_ALLOWUNRESOLVED scope so it won't be marked as unresolved
    const RLookupKey *scoreKey = OpenMergeScoreKey(tailLookup, hybridParams->aggregationParams.common.scoreAlias, status);
    if (QueryError_HasError(status)) {
      return NULL;
    }

    RLookup_EnableOptions(tailLookup, RLOOKUP_OPT_ALLOWUNRESOLVED);
    rc = HybridRequest_BuildMergePipeline(hreq, scoreKey, hybridParams, status);
    RLookup_DisableOptions(tailLookup, RLOOKUP_OPT_ALLOWUNRESOLVED);

    if (rc != REDISMODULE_OK) {
      return NULL;
    }

    // On HASH with `LOAD *`, shards run HGETALL and return physical hash field
    // names — excluding `__key`, schema aliases whose fieldPath differs from
    // their fieldName, and schema-special hidden fields. On JSON with `LOAD *`,
    // shards only return `$`, so unresolved fields still need an explicit LOAD.
    const bool loadAllOnHash = (hreq->reqflags & QEXEC_AGG_LOAD_ALL) && !isJson;
    HybridLookupContext *lookupCtx =
        RPHybridMerger_GetLookupCtx(hreq->tailPipeline->qctx.rootProc);

    struct PendingImplicitField {
      HybridImplicitSortableField info;
      std::string wireAlias;
    };

    std::vector<const RLookupKey *> unresolvedKeys;
    std::vector<SerializedLoadKey> keysToSerialize;
    std::vector<PendingImplicitField> pendingImplicitFields;
    size_t hiddenAliasCounter = 0;

    RLOOKUP_FOREACH(kk, tailLookup, {
      if (RLookupKey_GetFlags(kk) & RLOOKUP_F_UNRESOLVED) {
        unresolvedKeys.push_back(kk);
        const char *name = RLookupKey_GetName(kk);
        const size_t nameLen = RLookupKey_GetNameLen(kk);
        const FieldSpec *fs = RLookup_FindFieldInSpecCache(tailLookup, name);
        const bool isUnderscoreKey =
            nameLen == sizeof(UNDERSCORE_KEY) - 1 && memcmp(name, UNDERSCORE_KEY, nameLen) == 0;
        const bool isSchemaSpecial = isSchemaSpecialField(specCache, name, nameLen);
        bool isAliasedSchemaField = false;
        if (fs && fs->fieldPath) {
          size_t pathLen = 0;
          const char *path = HiddenString_GetUnsafe(fs->fieldPath, &pathLen);
          isAliasedSchemaField = (pathLen != nameLen || memcmp(path, name, nameLen) != 0);
        }
        const bool needsExplicitLoad =
            !loadAllOnHash || isUnderscoreKey || isAliasedSchemaField || isSchemaSpecial;
        if (needsExplicitLoad) {
          std::string wireAlias;
          if (isSchemaSpecial && lookupCtx) {
            // Shards exclude schema-special RLOOKUP_F_HIDDEN keys when
            // serializing rows. Transport the field via a temporary non-hidden
            // `LOAD ... AS` alias and move it back into the hidden key in
            // mergeSearchResults.
            wireAlias = allocHiddenWireAlias(tailLookup, hiddenAliasCounter);
          }
          keysToSerialize.push_back({kk, wireAlias});

          const bool isSortable = fs && FieldSpec_IsSortable(fs);
          if (lookupCtx && (isSortable || isSchemaSpecial)) {
            HybridImplicitSortableField info = {};
            info.key = kk;
            info.wireKey = NULL;
            info.isSortable = isSortable;
            if (isSortable) {
              info.coerceNumeric = FIELD_IS(fs, INDEXFLD_T_NUMERIC);
              info.normalizeCase = !FieldSpec_IsUnf(fs);
              info.unwrapJsonNumericArray = isJson && FIELD_IS(fs, INDEXFLD_T_NUMERIC);
              info.unwrapJsonTextArray =
                  isJson && FIELD_IS(fs, INDEXFLD_T_TAG | INDEXFLD_T_FULLTEXT | INDEXFLD_T_GEO);
              info.convertJsonBoolTag = isJson && FIELD_IS(fs, INDEXFLD_T_TAG);
            }
            pendingImplicitFields.push_back({info, wireAlias});
          }
        }
      }
    });

    // Mutate tailLookup only after RLOOKUP_FOREACH finishes iterating it.
    std::vector<std::string> hiddenWireAliases;
    for (auto &pending : pendingImplicitFields) {
      if (!pending.wireAlias.empty()) {
        pending.info.wireKey = RLookup_GetKey_Write(
            tailLookup, pending.wireAlias.c_str(), RLOOKUP_F_HIDDEN | RLOOKUP_F_NAMEALLOC);
        RS_ASSERT(pending.info.wireKey);
        hiddenWireAliases.push_back(pending.wireAlias);
      }
      HybridLookupContext_AddImplicitSortableField(lookupCtx, &pending.info);
    }

    arrayof(char*) serialized = NULL;
    for (int i = 0; i < hreq->nrequests; i++) {
      AREQ *areq = hreq->requests[i];
      auto dstp = (PLN_DistributeStep *)AGPLN_FindStep(AREQ_AGGPlan(areq), NULL, NULL, PLN_T_DISTRIBUTE);
      RS_ASSERT(dstp);
      for (const RLookupKey *kk : unresolvedKeys) {
        if (isSchemaSpecialField(specCache, RLookupKey_GetName(kk), RLookupKey_GetNameLen(kk))) {
          // Schema-special hidden fields arrive under their temporary wire alias instead.
          continue;
        }
        // Add the unresolved keys to the upstream lookup since they will arrive from shards
        RLookup_GetKey_Write(&dstp->lk, RLookupKey_GetName(kk), RLookupKey_GetFlags(kk) & ~RLOOKUP_F_UNRESOLVED);
      }
      for (const std::string &wireAlias : hiddenWireAliases) {
        RLookup_GetKey_Write(&dstp->lk, wireAlias.c_str(), RLOOKUP_F_NAMEALLOC);
      }
      serializeUnresolvedKeys(&dstp->serialized, keysToSerialize);
      lookups[i] = &dstp->lk;
      serialized = dstp->serialized;
    }
    return serialized;
}
