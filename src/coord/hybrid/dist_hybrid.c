/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "dist_hybrid.h"

#include <limits.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <sys/param.h>

#ifdef ENABLE_ASSERT
#include "debug_commands.h" // IWYU pragma: keep
#endif

#include "hybrid/hybrid_request.h"
#include "hybrid/hybrid_exec.h"
#include "hybrid/hybrid_debug.h"
#include "hybrid/dist_hybrid_plan.h"
#include "hybrid/parse_hybrid.h"
#include "dist_plan.h"
#include "dist_utils.h"
#include "rmutil/util.h"
#include "rpnet.h"
#include "hybrid_cursor_mappings.h"
#include "info/global_stats.h"
#include "profile/profile.h"
#include "dist_profile.h"
#include "config.h"
#include "coord/config.h"
#include "hybrid/hybrid_executor.h"
#include "thpool/thpool.h"
#include "debug_commands.h"
#include "result_processor.h"
#include "concurrent_ctx.h"
#include "document.h"
#include "info/info_redis/threads/current_thread.h"
#include "aggregate/reply_empty.h"
#include "aggregate/aggregate_exec_common.h"
#include "vecsim/vec_sim_common.h"
#include "aggregate/aggregate.h"
#include "aggregate/aggregate_plan.h"
#include "obfuscation/hidden_unicode.h"
#include "param.h"
#include "pipeline/pipeline.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "query_flags.h"
#include "query_node.h"
#include "query_types.h"
#include "reply.h"
#include "result_processor_ffi.h"
#include "rlookup.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "rmr/reply.h"
#include "rmutil/args.h"
#include "rmutil/rm_assert.h"
#include "rs_wall_clock.h"
#include "rules.h"
#include "search_ctx.h"
#include "util/references.h"
#include "util/timeout.h"
#include "vector_index.h"

#include "coord/query_dispatch.h"

// We mainly need the resp protocol to be three in order to easily extract the "score" key from the response
#define HYBRID_RESP_PROTOCOL_VERSION 3

// Scratch buffer for formatting one numeric argument before appending it to an
// MRCommand. 25 is the exact minimum: the widest output below, plus its NUL.
//   %.17g  -DBL_MAX   "-1.7976931348623157e+308"  24  RRF CONSTANT, LINEAR ALPHA/BETA
//   %lld   INT64_MIN  "-9223372036854775808"      20  TIMEOUT
//   %zu    SIZE_MAX   "18446744073709551615"      20  WINDOW
//   %lu    ULONG_MAX  "18446744073709551615"      20  PARAMS count
//   %d     (literal)  "8"                          1  COMBINE argument count
#define HYBRID_NUM_BUF_SIZE 25

/**
 * Appends all SEARCH-related arguments to MR command.
 * This includes SEARCH keyword, query, and optional SCORER and YIELD_SCORE_AS parameters
 * that come immediately after the query in sequence.
 *
 * @param xcmd - destination MR command to append arguments to
 * @param argv - source command arguments array
 * @param argc - total argument count
 * @param searchOffset - offset where SEARCH keyword appears
 */
static void MRCommand_appendSearch(MRCommand *xcmd, RedisModuleString **argv, int argc, int searchOffset) {
  // Add SEARCH keyword and query
  MRCommand_AppendRstr(xcmd, argv[searchOffset]);     // SEARCH
  MRCommand_AppendRstr(xcmd, argv[searchOffset + 1]); // query

  // Process optional parameters sequentially right after the query
  int currentOffset = searchOffset + 2; // Start after SEARCH "query"

  // Process SCORER and YIELD_SCORE_AS in any order, but they must be sequential
  while (currentOffset < argc) {
    const char *argStr = RedisModule_StringPtrLen(argv[currentOffset], NULL);

    if (strcmp(argStr, "SCORER") == 0 && currentOffset < argc - 1) {
      // Found SCORER - append it and its argument
      MRCommand_AppendRstr(xcmd, argv[currentOffset]);     // SCORER
      MRCommand_AppendRstr(xcmd, argv[currentOffset + 1]); // scorer name
      currentOffset += 2;
    } else if (strcmp(argStr, "YIELD_SCORE_AS") == 0 && currentOffset < argc - 1) {
      // Found YIELD_SCORE_AS - append it and its argument
      MRCommand_AppendRstr(xcmd, argv[currentOffset]);     // YIELD_SCORE_AS
      MRCommand_AppendRstr(xcmd, argv[currentOffset + 1]); // score alias
      currentOffset += 2;
    } else {
      // Not a SEARCH parameter - we've reached the end of SEARCH section
      break;
    }
  }
}

/**
 * Appends VSIM FILTER arguments to MR command.
 * This includes FILTER keyword, filter expression, and optional POLICY and BATCH_SIZE parameters.
 *
 * @param xcmd - destination MR command to append arguments to
 * @param argv - source command arguments array
 * @param argc - total argument count
 * @param actualFilterOffset - offset where FILTER keyword appears
 * @return number of tokens parsed/appended
 */
static int MRCommand_appendVsimFilter(MRCommand *xcmd, RedisModuleString **argv, int argc,
                                      int actualFilterOffset) {
  // This is a VSIM FILTER - append it to the command
  // Format: FILTER [count] <expression>...
  // If count is present, append FILTER, count, and the next count tokens
  // If count is not present, append FILTER and the filter-expression

  MRCommand_AppendRstr(xcmd, argv[actualFilterOffset]);     // FILTER keyword

  // Check if the next token is an unsigned integer (count)
  if (actualFilterOffset + 1 >= argc) {
    return 1; // Only FILTER keyword, no more tokens
  }

  unsigned long long count = 0;
  int isCount = (RedisModule_StringToULongLong(argv[actualFilterOffset + 1], &count) == REDISMODULE_OK);

  if (isCount) {
    // Format: FILTER count <expression>... (count tokens)
    MRCommand_AppendRstr(xcmd, argv[actualFilterOffset + 1]); // count
    int tokensAppended = 2; // FILTER + count

    // Append the next count tokens
    for (unsigned long long i = 0; i < count && actualFilterOffset + tokensAppended < argc; i++) {
      MRCommand_AppendRstr(xcmd, argv[actualFilterOffset + tokensAppended]);
      tokensAppended++;
    }
    return tokensAppended;
  } else {
    // Format: FILTER <filter-expression>, for backward compatibility
    MRCommand_AppendRstr(xcmd, argv[actualFilterOffset + 1]); // filter expression
    return 2; // FILTER + filter-expression
  }
}

/**
 * Appends all VSIM-related arguments to MR command.
 * This includes VSIM keyword, field, vector, KNN/RANGE method, and VSIM FILTER
 * if present.
 *
 * SHARD_K_RATIO is only valid for KNN queries, but this is validated during
 * parsing - no validation is done here.
 *
 * @param xcmd - destination MR command to append arguments to
 * @param argv - source command arguments array
 * @param argc - total argument count
 * @param vsimOffset - offset where VSIM keyword appears
 * @param knnParams - resolved KNN K forwarding params, or NULL.
 * @param kArgIndex - output parameter for the index of the K value argument in
 *        the built command (set to -1 if no KNN K argument found).
 *        Must not be NULL.
 */
static void MRCommand_appendVsim(MRCommand *xcmd, RedisModuleString **argv,
                                 int argc, int vsimOffset,
                                 const HybridKnnWireParams *knnParams,
                                 int *kArgIndex) {
  RS_LOG_ASSERT(kArgIndex, "kArgIndex must not be NULL");

  const bool forwardResolvedKnnK = knnParams && knnParams->forwardResolvedKnnK;
  const size_t resolvedKnnK = forwardResolvedKnnK ? knnParams->resolvedKnnK : 0;
  // Enforce the HybridKnnWireParams invariant: shards reject "K 0".
  RS_LOG_ASSERT(!forwardResolvedKnnK || resolvedKnnK >= 1,
                "resolvedKnnK must be >= 1 when forwardResolvedKnnK is set");

  // Initialize output parameter
  *kArgIndex = -1;

  // Add VSIM keyword and field
  MRCommand_AppendRstr(xcmd, argv[vsimOffset]);     // VSIM
  MRCommand_AppendRstr(xcmd, argv[vsimOffset + 1]); // field

  // Add vector data (handle parameter placeholders vs raw data)
  size_t paramLen;
  const char *paramStr = RedisModule_StringPtrLen(argv[vsimOffset + 2], &paramLen);
  if (paramLen > 0 && paramStr[0] == '$') {
    // It's a parameter placeholder - forward as is
    MRCommand_AppendRstr(xcmd, argv[vsimOffset + 2]);
  } else {
    // It's raw data - forward as binary
    MRCommand_Append(xcmd, paramStr, paramLen);
  }

  // Find and add KNN/RANGE method and its arguments
  long long methodNargs = 0;
  int vectorMethodOffset = -1;

  int argOffset = RMUtil_ArgIndex("KNN", argv + vsimOffset, argc - vsimOffset);
  if (argOffset == -1) {
    argOffset = RMUtil_ArgIndex("RANGE", argv + vsimOffset, argc - vsimOffset);
  }

  if (argOffset != -1) {
    vectorMethodOffset = argOffset + vsimOffset;
    if (vectorMethodOffset < argc - 2) {
      RedisModule_StringToLongLong(argv[vectorMethodOffset + 1], &methodNargs);

      // Append method name (KNN/RANGE) and argument count
      MRCommand_AppendRstr(xcmd, argv[vectorMethodOffset]);     // KNN or RANGE
      MRCommand_AppendRstr(xcmd, argv[vectorMethodOffset + 1]); // argument count

      // Append method arguments
      // Format for KNN: KNN <count> K <value> [EF_RUNTIME <value>]...
      for (int i = 2; i < methodNargs + 2; ++i) {
        size_t argLen;
        const char *argStr = RedisModule_StringPtrLen(argv[vectorMethodOffset + i], &argLen);
        bool kFound = (argLen == 1 && strncasecmp(argStr, "K", 1) == 0);

        if (*kArgIndex == -1 && kFound && i + 1 < methodNargs + 2) {
          // Found K keyword - append it and record position of the K value
          MRCommand_AppendRstr(xcmd, argv[vectorMethodOffset + i]);  // K keyword
          ++i;  // Move to K value
          *kArgIndex = xcmd->num;  // Record position where K value will be appended
          if (forwardResolvedKnnK) {
            // Forward the resolved (capped) K, not the client's raw token,
            // so an old shard can't exceed the fusion window.
            char kBuf[32];
            size_t kLen = snprintf(kBuf, sizeof(kBuf), "%zu", resolvedKnnK);
            MRCommand_Append(xcmd, kBuf, kLen);
          } else {
            MRCommand_AppendRstr(xcmd, argv[vectorMethodOffset + i]);  // K value
          }
        } else {
          // Regular argument - append as-is
          MRCommand_AppendRstr(xcmd, argv[vectorMethodOffset + i]);
        }
      }
    }
  }

  // Bare VSIM (no KNN/RANGE clause) defaults to KNN; synthesize a minimal
  // clause so an old shard's own default K can't exceed the window either.
  if (forwardResolvedKnnK && vectorMethodOffset == -1) {
    RS_LOG_ASSERT(*kArgIndex == -1, "kArgIndex must be unset before synthesis");
    char kBuf[32];
    size_t kLen = snprintf(kBuf, sizeof(kBuf), "%zu", resolvedKnnK);
    MRCommand_Append(xcmd, "KNN", 3);
    MRCommand_Append(xcmd, "2", 1);
    MRCommand_Append(xcmd, "K", 1);
    *kArgIndex = xcmd->num;
    MRCommand_Append(xcmd, kBuf, kLen);
  }

  // Add VSIM FILTER if present at expected position
  // Format: VSIM <field> <vector> [KNN/RANGE <count> <args...>] [FILTER <expression> [[POLICY ADHOC/BATCHES] [BATCH_SIZE <value>]]]
  int expectedFilterOffset = vsimOffset + 3; // VSIM + field + vector
  if (vectorMethodOffset != -1) {
    expectedFilterOffset += 2 + methodNargs; // method + count + args
  }

  int actualFilterOffset = RMUtil_ArgIndex("FILTER", argv + vsimOffset, argc - vsimOffset);
  actualFilterOffset = actualFilterOffset != -1 ? actualFilterOffset + vsimOffset : -1;
  int tokensAppended = 0;

  if (actualFilterOffset == expectedFilterOffset && actualFilterOffset < argc - 1) {
    tokensAppended = MRCommand_appendVsimFilter(xcmd, argv, argc, actualFilterOffset);
  }

  // Add YIELD_SCORE_AS if present
  // Format: ... [FILTER count <expression> [[POLICY ADHOC/BATCHES] [BATCH_SIZE <value>]]] YIELD_SCORE_AS <alias>
  int yieldScoreOffset = RMUtil_ArgIndex("YIELD_SCORE_AS", argv + vsimOffset, argc - vsimOffset);
  yieldScoreOffset = yieldScoreOffset != -1 ? yieldScoreOffset + vsimOffset : -1;

  // Calculate expected position: base it on actualFilterOffset (zero-based from FILTER) if present, otherwise expectedFilterOffset
  int expectedYieldScoreOffset = (actualFilterOffset == expectedFilterOffset)
                                  ? actualFilterOffset + tokensAppended
                                  : expectedFilterOffset;

  if (yieldScoreOffset == expectedYieldScoreOffset && yieldScoreOffset < argc - 1) {
    // This is a VSIM YIELD_SCORE_AS - append it to the command
    MRCommand_AppendRstr(xcmd, argv[yieldScoreOffset]);     // YIELD_SCORE_AS keyword
    MRCommand_AppendRstr(xcmd, argv[yieldScoreOffset + 1]); // score alias
  }
}

// Append a reconstructed, old-shard-compatible COMBINE clause built from the
// coordinator's resolved scoring parameters. All scoring arguments are emitted
// explicitly with a positive, even argument count and YIELD_SCORE_AS (when
// present) counted inside the block, so shards of any version parse it and never
// fall back on their own (possibly different) defaults. Fusion runs on the
// coordinator, so RRF WEIGHTS are not forwarded, and two LINEAR WEIGHTS go out as
// ALPHA and BETA: a shard without WEIGHTS support accepts both.
static void MRCommand_appendCombine(MRCommand *xcmd, const HybridShardWireParams *wp) {
  const HybridCombineWireParams *cp = &wp->combine;
  RS_ASSERT(cp != NULL);
  if (!cp->scoringCtx) {
    return;
  }
  const HybridScoringContext *sc = cp->scoringCtx;
  const bool hasAlias = cp->scoreAlias != NULL;
  const size_t window = HybridScoringContext_GetWindow(sc);
  const bool hasWindow = window > 0;
  char numBuf[HYBRID_NUM_BUF_SIZE];
  const size_t numBufSize = sizeof(numBuf);
  int n;

  MRCommand_AppendLiteral(xcmd, "COMBINE");
  if (sc->scoringType == HYBRID_SCORING_RRF) {
    // COMBINE RRF <count> CONSTANT <c> [WINDOW <w>] [YIELD_SCORE_AS <alias>]
    n = snprintf(numBuf, numBufSize, "%d", 2 + (hasWindow ? 2 : 0) + (hasAlias ? 2 : 0));
    MRCommand_AppendLiteral(xcmd, "RRF");
    MRCommand_Append(xcmd, numBuf, n);
    MRCommand_AppendLiteral(xcmd, "CONSTANT");
    n = snprintf(numBuf, numBufSize, "%.17g", sc->rrfCtx.constant);
    MRCommand_Append(xcmd, numBuf, n);
  } else if ((wp->numArms && !wp->arms[0].isSearch) ||
             sc->linearCtx.numWeights != HYBRID_REQUEST_NUM_SUBQUERIES) {
    // COMBINE LINEAR <count> WEIGHTS <n> <w1> ... <wn> WINDOW <w> [YIELD_SCORE_AS <alias>]
    // Only a query with other than two subqueries has other than two weights, and only a
    // shard that parses such a query reads this.
    const size_t numWeights = sc->linearCtx.numWeights;
    n = snprintf(numBuf, numBufSize, "%zu", numWeights + 2 + (hasWindow ? 2 : 0) + (hasAlias ? 2 : 0));
    MRCommand_AppendLiteral(xcmd, "LINEAR");
    MRCommand_Append(xcmd, numBuf, n);
    MRCommand_AppendLiteral(xcmd, "WEIGHTS");
    n = snprintf(numBuf, numBufSize, "%zu", numWeights);
    MRCommand_Append(xcmd, numBuf, n);
    for (size_t i = 0; i < numWeights; i++) {
      n = snprintf(numBuf, numBufSize, "%.17g", sc->linearCtx.linearWeights[i]);
      MRCommand_Append(xcmd, numBuf, n);
    }
  } else {
    // COMBINE LINEAR <count> ALPHA <a> BETA <b> [WINDOW <w>] [YIELD_SCORE_AS <alias>]
    n = snprintf(numBuf, numBufSize, "%d", 4 + (hasWindow ? 2 : 0) + (hasAlias ? 2 : 0));
    MRCommand_AppendLiteral(xcmd, "LINEAR");
    MRCommand_Append(xcmd, numBuf, n);
    MRCommand_AppendLiteral(xcmd, "ALPHA");
    n = snprintf(numBuf, numBufSize, "%.17g", sc->linearCtx.linearWeights[0]);
    MRCommand_Append(xcmd, numBuf, n);
    MRCommand_AppendLiteral(xcmd, "BETA");
    n = snprintf(numBuf, numBufSize, "%.17g", sc->linearCtx.linearWeights[1]);
    MRCommand_Append(xcmd, numBuf, n);
  }
  if (hasWindow) {
    MRCommand_AppendLiteral(xcmd, "WINDOW");
    n = snprintf(numBuf, numBufSize, "%zu", window);
    MRCommand_Append(xcmd, numBuf, n);
  }
  if (hasAlias) {
    MRCommand_AppendLiteral(xcmd, "YIELD_SCORE_AS");
    MRCommand_Append(xcmd, cp->scoreAlias, strlen(cp->scoreAlias));
  }
}

HybridKnnWireParams HybridKnnWireParams_Resolve(const AREQ *vectorRequest) {
  const VectorQuery *vq = (vectorRequest->ast.root && vectorRequest->ast.root->type == QN_VECTOR)
                      ? vectorRequest->ast.root->vn.vq : NULL;
  // A resolved K of 0 (e.g. MAXSEARCHRESULTS 0) isn't wire-representable
  // (shards reject "K 0"), so nothing gets forwarded in that case.
  const bool forwardResolvedKnnK = vq && vq->type == VECSIM_QT_KNN && vq->knn.k > 0;
  return (HybridKnnWireParams){
      .forwardResolvedKnnK = forwardResolvedKnnK,
      .resolvedKnnK = forwardResolvedKnnK ? vq->knn.k : 0,
  };
}

/**
 * Reconstructs the PARAMS clause from the resolved parameter dictionary rather
 * than re-scanning argv for the "PARAMS" keyword. The emitted order is the
 * dict-iteration order, which is not necessarily the client's original argument
 * order; this is safe because parameters are referenced by name.
 *
 * @param xcmd - destination MR command to append arguments to
 * @param params - resolved parameter dictionary (key: name, value: RedisModuleString)
 */
static void MRCommand_appendParams(MRCommand *xcmd, dict *params) {
  if (!params) {
    return;
  }
  unsigned long n = dictSize(params);
  if (n == 0) {
    return;
  }
  char numBuf[HYBRID_NUM_BUF_SIZE];
  MRCommand_Append(xcmd, "PARAMS", strlen("PARAMS"));
  int len = snprintf(numBuf, sizeof(numBuf), "%lu", n * 2);
  MRCommand_Append(xcmd, numBuf, len);

  dictIterator *it = dictGetIterator(params);
  const dictEntry *entry;
  while ((entry = dictNext(it))) {
    const CharBuf *name = dictGetKey(entry);
    MRCommand_Append(xcmd, name->buf, name->len);
    const RedisModuleString *value = dictGetVal(entry);
    size_t valueLen;
    const char *valueData = RedisModule_StringPtrLen(value, &valueLen);
    MRCommand_Append(xcmd, valueData, valueLen);
  }
  dictReleaseIterator(it);
}

void HybridShardWireParams_SetArms(HybridShardWireParams *params, const HybridRequest *hreq) {
  params->numArms = hreq->nrequests;
  for (size_t i = 0; i < hreq->nrequests; i++) {
    const AREQ *arm = hreq->requests[i];
    if (IsHybridSearchSubquery(arm)) {
      params->arms[i].isSearch = true;
      params->arms[i].offset = arm->base.args.queryOffset - 1;
      params->arms[i].endOffset = hreq->requests[i + 1]->parsedVectorData->argOffset;
    } else {
      const ParsedVectorData *pvd = arm->parsedVectorData;
      params->arms[i].knn = HybridKnnWireParams_Resolve(arm);
      params->arms[i].offset = pvd->argOffset;
      params->arms[i].endOffset = pvd->endOffset;
      params->arms[i].kOffset = pvd->kOffset;
    }
  }
}

void HybridRequest_buildMRCommand(RedisModuleString **argv, int argc,
                                  const HybridShardWireParams *shardWireParams,
                                  MRCommand *xcmd,
                                  arrayof(char *) serialized, IndexSpec *sp, int outKIndices[HYBRID_MAX_SUBQUERIES]) {
  RS_ASSERT(shardWireParams != NULL);
  RS_ASSERT(outKIndices != NULL);
  size_t index_name_len;
  const char *index_name = RedisModule_StringPtrLen(argv[1], &index_name_len);

  int cmdArgCount = 2;
  const char *cmdArgs[5] = {"_FT.HYBRID", index_name};
  size_t cmdLens[5] = {sizeof("_FT.HYBRID") - 1, index_name_len};

  if (shardWireParams->profileOptions != EXEC_NO_FLAGS) {
    cmdArgs[0] = "_FT.PROFILE";
    cmdLens[0] = sizeof("_FT.PROFILE") - 1;
    cmdArgs[cmdArgCount] = "HYBRID";
    cmdLens[cmdArgCount++] = sizeof("HYBRID") - 1;
    if (shardWireParams->profileOptions & EXEC_WITH_PROFILE_LIMITED) {
      cmdArgs[cmdArgCount] = "LIMITED";
      cmdLens[cmdArgCount++] = sizeof("LIMITED") - 1;
    }
    cmdArgs[cmdArgCount] = "QUERY";
    cmdLens[cmdArgCount++] = sizeof("QUERY") - 1;
  }
  *xcmd = MR_NewCommandArgvLen(cmdArgCount, cmdArgs, cmdLens);

  // Apply the window cap per clause here. Further shard scaling is deferred to
  // the command modifier callback (HybridKnnCommandModifier) which runs on the
  // IO thread with access to the actual topology/numShards.
  const size_t numArms = shardWireParams->numArms;
  RS_LOG_ASSERT(numArms <= HYBRID_MAX_SUBQUERIES, "a request has at most one arm per slot");
  if (numArms == 0) {
    // Add all SEARCH-related arguments (SEARCH, query, optional SCORER, YIELD_SCORE_AS)
    MRCommand_appendSearch(xcmd, argv, argc, RMUtil_ArgIndex("SEARCH", argv, argc));
    // Add all VSIM-related arguments (VSIM, field, vector, methods, filter)
    MRCommand_appendVsim(xcmd, argv, argc, RMUtil_ArgIndex("VSIM", argv, argc), &shardWireParams->knn, &outKIndices[1]);
  } else {
    // SEARCH then one VSIM goes out in the count-less form every shard version parses; any
    // other set of arms needs the count, which only a shard with N-arm support accepts.
    const bool stable =
        numArms == HYBRID_REQUEST_NUM_SUBQUERIES && shardWireParams->arms[0].isSearch;
    if (!stable) {
      char numBuf[HYBRID_NUM_BUF_SIZE];
      int n = snprintf(numBuf, sizeof(numBuf), "%zu", numArms);
      MRCommand_Append(xcmd, numBuf, n);
    }
    for (size_t i = 0; i < numArms; i++) {
      outKIndices[i] = -1;
      const HybridKnnWireParams *knn = &shardWireParams->arms[i].knn;
      const unsigned start = shardWireParams->arms[i].offset;
      const unsigned kOffset = shardWireParams->arms[i].kOffset;
      for (unsigned j = start; j < shardWireParams->arms[i].endOffset; j++) {
        if (j == kOffset) outKIndices[i] = xcmd->num;
        if (j != kOffset || !knn->forwardResolvedKnnK) {
          MRCommand_AppendRstr(xcmd, argv[j]);
        }
        // A bare VSIM needs the capped default K before FILTER or YIELD_SCORE_AS.
        if (!knn->forwardResolvedKnnK || (j != kOffset && (kOffset || j != start + 2))) {
          continue;
        }
        if (!kOffset) {
          MRCommand_AppendLiteral(xcmd, "KNN");
          MRCommand_AppendLiteral(xcmd, "2");
          MRCommand_AppendLiteral(xcmd, "K");
          outKIndices[i] = xcmd->num;
        }
        char kBuf[32];
        int n = snprintf(kBuf, sizeof(kBuf), "%zu", knn->resolvedKnnK);
        MRCommand_Append(xcmd, kBuf, n);
      }
    }
  }

  // Always reconstruct and forward the coordinator's resolved COMBINE clause
  // (in the legacy counted form).
  // Forwarding it unconditionally - even when the client omitted COMBINE and
  // the coordinator filled in defaults - pins every shard to identical fusion
  // parameters (constant/weights/window), so hybrid results stay consistent
  // across shards of different versions during a rolling upgrade rather than
  // each shard falling back on its own (possibly changed) defaults. This also
  // normalizes the positional YIELD_SCORE_AS form and a zero argument count
  // into the counted form that all shard versions accept.
  MRCommand_appendCombine(xcmd, shardWireParams);

  if (serialized) {
    for (size_t ii = 0; ii < array_len(serialized); ++ii) {
      const char *token = serialized[ii];
      MRCommand_Append(xcmd, token, strlen(token));
    }
  }

  // Reconstruct the PARAMS clause from the resolved parameter dictionary.
  MRCommand_appendParams(xcmd, shardWireParams->params);

  // Forward the client's query timeout when TIMEOUT was set.
  if (shardWireParams->forwardTimeout) {
    char numBuf[HYBRID_NUM_BUF_SIZE];
    MRCommand_Append(xcmd, "TIMEOUT", strlen("TIMEOUT"));
    int len = snprintf(numBuf, sizeof(numBuf), "%lld", shardWireParams->timeoutMS);
    MRCommand_Append(xcmd, numBuf, len);
  }

  // Forward EXPLAINSCORE so the shard's text scorer produces an RSScoreExplain
  // tree and the shard's merger wraps it.
  if (shardWireParams->sendExplainScore) {
    MRCommand_AppendLiteral(xcmd, "EXPLAINSCORE");
  }

  // Add WITHCURSOR
  MRCommand_AppendLiteral(xcmd, "WITHCURSOR");

  MRCommand_AppendLiteral(xcmd, "WITHSCORES");
  // Numeric responses are encoded as simple strings.
  MRCommand_AppendLiteral(xcmd, "_NUM_SSTRING");

  // Prepare command for slot info (Cluster mode)
  MRCommand_PrepareForSlotInfo(xcmd, xcmd->num);

  // Prepare placeholder for dispatch time (will be filled in when sending to shards)
  MRCommand_PrepareForDispatchTime(xcmd, xcmd->num);

  if (sp && sp->rule && sp->rule->prefixes && array_len(sp->rule->prefixes) > 0) {
    MRCommand_AppendLiteral(xcmd, "_INDEX_PREFIXES");
    arrayof(HiddenUnicodeString*) prefixes = sp->rule->prefixes;
    char *n_prefixes;
    int n_prefixes_len = rm_asprintf(&n_prefixes, "%u", array_len(prefixes));
    MRCommand_Append(xcmd, n_prefixes, n_prefixes_len);
    rm_free(n_prefixes);

    for (uint32_t i = 0; i < array_len(prefixes); i++) {
      size_t len;
      const char* prefix = HiddenUnicodeString_GetUnsafe(prefixes[i], &len);
      MRCommand_Append(xcmd, prefix, len);
    }
  }
}

// The RPNet takes over `cmd`'s allocations; `*cmd` is left empty.
static void HybridRequest_buildDistRPChain(AREQ *r, MRCommand *cmd,
                          RLookup *lookup,
                          int (*nextFunc)(ResultProcessor *, SearchResult *)) {
  // Establish our root processor, which is the distributed processor
  RPNet *rpRoot = RPNet_New(cmd, nextFunc);
  *cmd = (MRCommand){0};

  QueryProcessingCtx *qctx = AREQ_QueryProcessingCtx(r);
  rpRoot->base.parent = qctx;
  rpRoot->lookup = lookup;
  // The dist plan is final: RPNet only appends unseen shard fields to this
  // lookup at execution time; changing an existing key panics in the Rust core.
  RLookup_Seal(rpRoot->lookup);
  rpRoot->areq = r;

  ResultProcessor *rpProfile = NULL;
  if (IsProfile(r)) {
    rpProfile = RPProfile_New(&rpRoot->base, qctx);
  }

  // RS_ASSERT(!AREQ_QueryProcessingCtx(r)->rootProc);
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
}

// Each arm's coordinator sorter keeps what the merger can use of the shards' merged replies.
static void setupCoordinatorArrangeSteps(HybridRequest *hreq, HybridPipelineParams *hybridParams) {
  const bool isRRF = hybridParams->scoringCtx->scoringType == HYBRID_SCORING_RRF;
  const size_t window =
      isRRF ? hybridParams->scoringCtx->rrfCtx.window : hybridParams->scoringCtx->linearCtx.window;

  // RRF scores a doc by its rank, so tied branch scores need a tiebreaker; otherwise their order
  // follows non-deterministic shard arrival order. Break ties by `__key` (multi-shard path only).
  const char *scoreTieBreakField = isRRF ? UNDERSCORE_KEY : NULL;

  for (size_t i = 0; i < hreq->nrequests; i++) {
    AREQ *arm = hreq->requests[i];
    PLN_ArrangeStep *arrangeStep = AGPLN_GetOrCreateArrangeStep(AREQ_AGGPlan(arm));
    arrangeStep->scoreTieBreakField = scoreTieBreakField;
    arrangeStep->limit = window;
    if (IsHybridSearchSubquery(arm)) {
      continue;
    }
    // A VSIM arm: a KNN arm returns at most K per shard, and the merged top K is exact, so the
    // sorter keeps min(window, K). A RANGE arm keeps the window.
    const ParsedVectorData *pvd = arm->parsedVectorData;
    if (pvd->explainQueryType == VECSIM_QT_KNN) {
      arrangeStep->limit = MIN(window, pvd->knnK);
    }
  }
}

// Helper function to extract shard profile from a reply based on protocol version
static MRReply *extractShardProfile(MRReply *current, bool resp3) {
  // RPNet collects complete shard profiles or errors; timeouts can shorten the list.
  RS_LOG_ASSERT(current, "Collected shard profile must not be NULL");
  if (MRReply_Type(current) == MR_REPLY_ERROR) {
    return current;
  }
  MRReply *shards;
  if (resp3) {
    // RESP3: profile -> Shards -> [shard_profile]
    RS_LOG_ASSERT(MRReply_Type(current) == MR_REPLY_MAP && MRReply_Length(current) >= 2 &&
                      MRReply_Length(current) % 2 == 0,
                  "RESP3 profile must be a nonempty map");
    shards = MRReply_MapElement(current, PROFILE_SHARDS_STR);
  } else {
    // RESP2: ["Shards", shards_array, ...] -> shards_array[0] is the shard profile
    RS_LOG_ASSERT(MRReply_Type(current) == MR_REPLY_ARRAY && MRReply_Length(current) >= 2,
                  "RESP2 profile must contain the Shards key and array");
    shards = MRReply_ArrayElement(current, 1);
  }
  RS_LOG_ASSERT(shards && MRReply_Type(shards) == MR_REPLY_ARRAY && MRReply_Length(shards) > 0,
                "Shards must contain a shard profile");
  MRReply *profile = MRReply_ArrayElement(shards, 0);
  RS_LOG_ASSERT(profile && MRReply_Length(profile) >= 2 && MRReply_Length(profile) % 2 == 0,
                "Shard profile must contain key-value pairs");
  if (!resp3) {
    // Convert to map for easier access (modifies in place)
    MRReply_ArrayToMap(profile);
  }
  RS_LOG_ASSERT(MRReply_Type(profile) == MR_REPLY_MAP, "Shard profile must be a map");
  return profile;
}

// Helper function to extract Shard ID MRReply from a shard profile
// Returns the MRReply for the Shard ID value (for use with MR_ReplyWithMRReply)
static MRReply *extractShardIdReply(MRReply *shardProfile) {
  if (!shardProfile || MRReply_Type(shardProfile) == MR_REPLY_ERROR) {
    return NULL;
  }
  return MRReply_MapElement(shardProfile, "Shard ID");
}

// Helper function to print a profile map excluding the "Shard ID" field
static void printProfileExcludingShardId(RedisModule_Reply *reply, MRReply *profile) {
  if (MRReply_Type(profile) == MR_REPLY_ERROR) {
    MR_ReplyWithMRReply(reply, profile);
    return;
  }

  // Profile should be a map at this point
  RedisModule_Reply_Map(reply);
  size_t len = MRReply_Length(profile);
  // Iterate through key-value pairs (len is total elements, so len/2 pairs)
  for (size_t i = 0; i < len; i += 2) {
    MRReply *key = MRReply_ArrayElement(profile, i);
    MRReply *value = MRReply_ArrayElement(profile, i + 1);

    // Skip "Shard ID" field
    if (MRReply_StringEquals(key, "Shard ID", 1)) {
      continue;
    }

    // Print key and value
    MR_ReplyWithMRReply(reply, key);
    MR_ReplyWithMRReply(reply, value);
  }
  RedisModule_Reply_MapEnd(reply);
}

typedef struct {
  const char *shardId;
  MRReply *profile;
  size_t arm;
} ArmProfile;

static int compareArmProfiles(const void *left, const void *right) {
  const ArmProfile *a = left, *b = right;
  const int order = strcmp(a->shardId, b->shardId);
  return order ? order : (int)a->arm - (int)b->arm;
}

static void printSearchVsimProfiles(RedisModule_Reply *reply, HybridRequest *hreq) {
  // New format: group by shard with Shard ID printed once per shard
  // [{"Shard ID": "id", "SEARCH": profile (without Shard ID), "VSIM": profile (without Shard ID)},
  // ...]

  // Get RPNets for SEARCH and VSIM requests
  AREQ *searchAreq = hreq->requests[0];
  AREQ *vsimAreq = hreq->requests[1];
  RPNet *searchRpnet = (RPNet *)AREQ_QueryProcessingCtx(searchAreq)->rootProc;
  RPNet *vsimRpnet = (RPNet *)AREQ_QueryProcessingCtx(vsimAreq)->rootProc;

  size_t searchCount = array_len(searchRpnet->shardsProfile);
  size_t vsimCount = array_len(vsimRpnet->shardsProfile);

  // The subqueries collect profiles independently; a timeout can leave either list shorter.
  // Decode using each shard command's protocol, which can differ from the client's protocol.
  for (size_t i = 0; i < MAX(searchCount, vsimCount); i++) {
    MRReply *searchProfile = i < searchCount ? extractShardProfile(searchRpnet->shardsProfile[i],
                                                                   searchRpnet->cmd.protocol == 3)
                                             : NULL;
    MRReply *vsimProfile = i < vsimCount ? extractShardProfile(vsimRpnet->shardsProfile[i],
                                                               vsimRpnet->cmd.protocol == 3)
                                         : NULL;
    RedisModule_Reply_Map(reply);  // Start shard map

    // Use the available profile when SEARCH is missing or contains an error.
    MRReply *shardIdReply = extractShardIdReply(searchProfile);
    if (!shardIdReply) {
      shardIdReply = extractShardIdReply(vsimProfile);
    }
    RedisModule_Reply_SimpleString(reply, "Shard ID");
    MR_ReplyWithMRReply(reply, shardIdReply);

    // Print SEARCH profile for this shard (excluding Shard ID)
    if (searchProfile) {
      RedisModule_Reply_SimpleString(reply, "SEARCH");
      printProfileExcludingShardId(reply, searchProfile);
    }

    // Print VSIM profile for this shard (excluding Shard ID)
    if (vsimProfile) {
      RedisModule_Reply_SimpleString(reply, "VSIM");
      printProfileExcludingShardId(reply, vsimProfile);
    }

    RedisModule_Reply_MapEnd(reply);  // End shard map
  }
}

void printShardsHybridProfile(RedisModule_Reply *reply, void *ctx) {
  HybridRequest *hreq = ctx;
  // Preserve the original pairing and error shape even when a profile has no shard ID.
  if (IsHybridSearchSubquery(hreq->requests[0])) {
    printSearchVsimProfiles(reply, hreq);
    return;
  }
  arrayof(ArmProfile) profiles = array_new(ArmProfile, hreq->nrequests);
  for (size_t arm = 0; arm < hreq->nrequests; arm++) {
    RPNet *rp = (RPNet *)AREQ_QueryProcessingCtx(hreq->requests[arm])->rootProc;
    if (!rp || !rp->shardsProfile) continue;
    for (size_t i = 0; i < array_len(rp->shardsProfile); i++) {
      MRReply *profile = extractShardProfile(rp->shardsProfile[i], rp->cmd.protocol == 3);
      if (!profile) continue;
      MRReply *id = extractShardIdReply(profile);
      ArmProfile entry = {
          .shardId = id ? MRReply_String(id, NULL) : "", .profile = profile, .arm = arm};
      profiles = array_ensure_append_1(profiles, entry);
    }
  }
  // Cursor streams can finish in a different shard order for every arm.
  qsort(profiles, array_len(profiles), sizeof(*profiles), compareArmProfiles);
  for (size_t i = 0; i < array_len(profiles);) {
    const char *id = profiles[i].shardId;
    RedisModule_Reply_Map(reply);
    RedisModule_Reply_SimpleString(reply, "Shard ID");
    MR_ReplyWithMRReply(reply, extractShardIdReply(profiles[i].profile));
    do {
      RedisModule_Reply_SimpleString(reply, HybridRequest_ArmLabel(hreq, profiles[i].arm));
      printProfileExcludingShardId(reply, profiles[i].profile);
      i++;
    } while (*id && i < array_len(profiles) && !strcmp(id, profiles[i].shardId));
    RedisModule_Reply_MapEnd(reply);
  }
  array_free(profiles);
}

// Callback to print subquery result processors for the coordinator profile
static void printDistHybridSubqueryRPs(RedisModule_Reply *reply, void *ctx) {
  HybridRequest *hreq = ctx;
  bool profile_verbose = hreq->base.reqConfig.printProfileClock;

  // Print subqueries result processors
  // (SEARCH and VSIM pipelines in coordinator)
  RedisModule_ReplyKV_Map(reply, "Subqueries result processors profile");

  for (size_t i = 0; i < hreq->nrequests; i++) {
    AREQ *areq = hreq->requests[i];
    const char *subqueryType = HybridRequest_ArmLabel(hreq, i);

    ResultProcessor *rp = AREQ_QueryProcessingCtx(areq)->endProc;
    RedisModule_ReplyKV_Array(reply, subqueryType);
    Profile_PrintResultProcessors(reply, rp, profile_verbose);
    RedisModule_Reply_ArrayEnd(reply);
  }

  RedisModule_Reply_MapEnd(reply);
}

// Coordinator profile printer that includes subquery result processors
static void printDistHybridCoordinatorProfile(RedisModule_Reply *reply,
                                              void *ctx) {
  Profile_PrintHybridExtra(reply, ctx, printDistHybridSubqueryRPs, ctx);
}

void printDistHybridProfile(RedisModule_Reply *reply, void *ctx) {
  Profile_PrintInFormat(reply, printShardsHybridProfile, ctx,
                        printDistHybridCoordinatorProfile, ctx);
}

static int HybridRequest_prepareForExecution(HybridRequest *hreq,
        RedisModuleCtx *ctx, RedisModuleString **argv, int argc, IndexSpec *sp,
        size_t numShards, QueryError *status,
        const HybridDebugParams *debugParams) {

    hreq->profile = printDistHybridProfile;

    // Parse the hybrid command (equivalent to AREQ_Compile)
    HybridPipelineParams hybridParams = {0};
    ParseHybridCommandCtx cmd = {0};
    cmd.hreq = hreq;
    cmd.cursorConfig = &hreq->base.cursorConfig;
    cmd.hybridParams = &hybridParams;
    cmd.tailPlan = &hreq->tailPipeline->ap;
    cmd.reqConfig = &hreq->base.reqConfig;
    cmd.timeoutConfig = &hreq->base.limits.timeout.config;
    cmd.coordDispatchTime = &hreq->profileClocks.coordDispatchTime;

    // Only detects the profile prefix; nothing borrows from the job's argv here.
    ArgsCursor profileAc = {0};
    ArgsCursor_InitRString(&profileAc, argv, argc);
    ProfileOptions profileOptions = EXEC_NO_FLAGS;
    int rc = ParseProfile(&profileAc, status, &profileOptions);
    if (rc == REDISMODULE_ERR) return REDISMODULE_ERR;

    // Parsing borrows the request-owned argument strings.
    ArgsCursor ac = {0};
    HybridRequest_InitArgsCursor(hreq, &ac, argc);

    if (profileOptions != EXEC_NO_FLAGS) {
        // Skip the tokens ParseProfile consumed beyond command + index.
        AC_AdvanceBy(&ac, profileAc.offset - 2);
    }

    hreq->tailPipeline->qctx.isProfile = profileOptions != EXEC_NO_FLAGS;
    rc = parseHybridCommand(ctx, &ac, hreq->sctx, &cmd, status, false, profileOptions);
    // we only need parse the combine and what comes after it
    // we can manually create the subqueries pipelines (depleter -> sorter(window)-> RPNet(shared dispatcher ))
    if (rc != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }

    rs_wall_clock parseClock;
    if (profileOptions != EXEC_NO_FLAGS) {
      // Initialize parseClock after parsing is done, we want that to be accounted in the parsing timing
      rs_wall_clock_init(&parseClock);
      // Calculate the time elapsed for profileParseTime by using the initialized parseClock
      hreq->profileClocks.profileParseTime = rs_wall_clock_diff_ns(&hreq->profileClocks.initClock, &parseClock);
    }

    // The distributed pipeline and its reply run on coordinator workers.
    hreq->reqflags = (QEFlags)hybridParams.aggregationParams.common.reqflags |
                     QEXEC_F_IS_COORDINATOR | QEXEC_F_RUN_IN_BACKGROUND;

    for (size_t i = 0; i < hreq->nrequests; i++) {
        AREQ *areq = hreq->requests[i];
        if (AGGPLN_Distribute(AREQ_AGGPlan(areq), status) != REDISMODULE_OK) {
            HybridPipelineParams_Cleanup(&hybridParams);
            return REDISMODULE_ERR;
        }
    }
    // apply the sorting changes after the distribute phase
    setupCoordinatorArrangeSteps(hreq, &hybridParams);
    RLookup *lookups[HYBRID_MAX_SUBQUERIES] = {0};

    // Capture the parsed state forwarded to the shards, used to build the
    // per-shard command below. This must happen here, before
    // BuildDistributedPipeline hands scoringCtx ownership to the merger and nulls
    // the local pointer: `combine` reconstructs an old-shard-compatible COMBINE
    // clause from it. The scoring context object itself is kept alive by the
    // merger, so borrowing it here is safe.
    HybridShardWireParams shardWireParams = {
        .profileOptions = profileOptions,
        .sendExplainScore = (hreq->reqflags & QEXEC_F_SEND_SCOREEXPLAIN) != 0,
        .combine = {.scoringCtx = hybridParams.scoringCtx,
                    .scoreAlias = hybridParams.aggregationParams.common.scoreAlias},
        // Every arm holds a copy of the same PARAMS.
        .params = hreq->requests[0]->searchopts.params,
        .forwardTimeout = cmd.timeoutSpecified,
        .timeoutMS = cmd.clientTimeoutMS,
    };
    HybridShardWireParams_SetArms(&shardWireParams, hreq);

    arrayof(char*) serialized = HybridRequest_BuildDistributedPipeline(hreq, &hybridParams, lookups, status);
    if (!serialized) {
      HybridPipelineParams_Cleanup(&hybridParams);
      return REDISMODULE_ERR;
    }

    // Construct the command string.
    MRCommand xcmd;
    HybridRequest_buildMRCommand(argv, argc, &shardWireParams, &xcmd, serialized, sp,
                                 hreq->kArgIndices);

    xcmd.protocol = HYBRID_RESP_PROTOCOL_VERSION;
    xcmd.forCursor = hreq->reqflags & QEXEC_F_IS_CURSOR;
    xcmd.forProfiling = profileOptions != EXEC_NO_FLAGS;
    xcmd.rootCommand = C_READ;
    xcmd.coordStartTime = hreq->profileClocks.coordStartTime;

    // For debug commands, wrap the shard command with _FT.DEBUG prefix and
    // append the debug parameters so the shard-side debug handler can apply them.
    if (debugParams) {
      MRCommand_Insert(&xcmd, 0, "_FT.DEBUG", sizeof("_FT.DEBUG") - 1);
      // The _FT.DEBUG prefix shifts every existing argument by one; adjust the
      // saved K argument index so the SHARD_K_RATIO modifier rewrites the right
      // slot.
      for (size_t i = 0; i < hreq->nrequests; i++) {
        if (hreq->kArgIndices[i] >= 0) hreq->kArgIndices[i]++;
      }
      int debug_argv_count = (int)debugParams->debug_params_count + 2;
      for (int i = 0; i < debug_argv_count; i++) {
        size_t n;
        const char *arg = RedisModule_StringPtrLen(debugParams->debug_argv[i], &n);
        MRCommand_Append(&xcmd, arg, n);
      }
    }

    // The RPNets consume cursor-read streams whose iterators are created and
    // wired by HybridRequest_prepareCursors below. The first arm's RPNet carries the
    // fan-out command until then; the other RPNets' commands are only ever the
    // cursor-read template, so they start empty.
    HybridRequest_buildDistRPChain(hreq->requests[0], &xcmd, lookups[0], rpnetNext);
    for (size_t i = 1; i < hreq->nrequests; i++) {
      MRCommand readCmd = {0};
      HybridRequest_buildDistRPChain(hreq->requests[i], &readCmd, lookups[i], rpnetNext);
    }

    if (profileOptions != EXEC_NO_FLAGS) {
      rs_wall_clock pipelineClock;
      rs_wall_clock_init(&pipelineClock);
      // Calculate the time elapsed for profileParseTime by using the initialized parseClock
      hreq->profileClocks.profilePipelineBuildTime = rs_wall_clock_diff_ns(&parseClock, &pipelineClock);
    }

    return REDISMODULE_OK;
}

// Wire one subquery's RPNet to its (still inert) cursor-read iterator: the
// RPNet owns the reader reference and consumes the iterator's channel from the
// depleter thread, exactly like the aggregate RPNet does.
static void wireReadIterator(RPNet *nc, MRIterator *it, MRCommand *readTemplate) {
  MRCommand_Free(&nc->cmd);
  nc->cmd = *readTemplate;  // take ownership of the template's allocations
  nc->it = it;
  RS_ASSERT(IsHybridSearchSubquery(nc->areq) || IsHybridVectorSubquery(nc->areq));
  nc->hybridSubquery =
      IsHybridSearchSubquery(nc->areq) ? RPNET_HYBRID_SEARCH : RPNET_HYBRID_VSIM;
  // Register the iterator's channel so the main-thread timeout callback can
  // wake a blocked reader after flipping AREQ's `timedOut` flag. Paired with
  // QueryRequestAsyncState_UnregisterAbortWakeChannel in rpnetFree.
  QueryRequestAsyncState_RegisterAbortWakeChannel(&nc->areq->base.async, MRIterator_GetChannel(it));
#ifdef ENABLE_ASSERT
  DebugBgIterator_Set(it);
#endif
}

// Dispatch the arming fan-out for the hybrid request. Non-blocking: sibling
// iterators are bound to one IO runtime — one inert cursor-read iterator per
// subquery, owned by its RPNet, and the `_FT.HYBRID`
// fan-out whose reply callback arms each shard's reads the moment that shard
// publishes its cursor ids (see hybridArmingCallback). Every published shard
// cursor id thus lives in a live iterator command from the moment the
// coordinator learns it, so an abort at any point is cleaned up by the
// standard rmr teardown instead of leaving cursors parked shard-side
// (MOD-17913).
static int HybridRequest_prepareCursors(HybridRequest *hreq, QueryError *status) {

  // Get each arm's RPNet from its query context
  const size_t numArms = hreq->nrequests;
  RS_LOG_ASSERT(numArms > 0 && numArms <= HYBRID_MAX_SUBQUERIES, "invalid hybrid subquery count");
  RPNet *rpnets[HYBRID_MAX_SUBQUERIES] = {0};
  for (size_t i = 0; i < numArms; i++) {
    rpnets[i] = (RPNet *)AREQ_QueryProcessingCtx(hreq->requests[i])->rootProc;
  }

    // The _FT.HYBRID fan-out command (set during prepareForExecution).
    MRCommand *xcmd = &rpnets[0]->cmd;
    xcmd->coordStartTime = hreq->profileClocks.coordStartTime;

    // Per-shard cursor-read placeholder: the arming callback plants each
    // shard's cursor id over the trailing 0. Same index-name argument as the
    // fan-out carries (for _FT.DEBUG-wrapped fan-outs this is the wrapped
    // command's arg 1, which the shard-side cursor commands ignore beyond
    // arity/ACL — preserved from the previous read-dispatch behavior).
    size_t idxLen;
    const char *idx = MRCommand_ArgStringPtrLen(xcmd, 1, &idxLen);
    const char *argv[4] = {"_FT.CURSOR", "READ", idx, "0"};
    const size_t lens[4] = {sizeof("_FT.CURSOR") - 1, sizeof("READ") - 1, idxLen, 1};
    MRCommand readTemplate = MR_NewCommandArgvLen(4, argv, lens);
    readTemplate.rootCommand = C_READ;
    readTemplate.protocol = HYBRID_RESP_PROTOCOL_VERSION;
    readTemplate.forProfiling = IsProfile(hreq->requests[0]);

    HybridArmingCtx *armingCtx = rm_calloc(1, sizeof(*armingCtx));
    armingCtx->numArms = numArms;
    for (size_t i = 0; i < numArms; i++) {
      if (hreq->kArgIndices[i] < 0) continue;
      const VectorQuery *vq = hreq->requests[i]->ast.root->vn.vq;
      armingCtx->knn[armingCtx->numKnn++] =
          (HybridKnnContext){.originalK = vq->knn.k,
                             .shardWindowRatio = vq->knn.shardWindowRatio,
                             .kArgIndex = hreq->kArgIndices[i]};
    }
    IORuntimeCtx *ioRuntime = NULL;
    for (size_t i = 0; i < numArms; i++) {
      armingCtx->its[i] = MR_CreateIterator(&readTemplate, &(MRIteratorConfig){
                                                               .successCB = netCursorCallback,
                                                               .ioRuntime = ioRuntime,
                                                           });
      ioRuntime = MRIterator_GetIORuntime(armingCtx->its[i]);
      armingCtx->suffixes[i] = HybridRequest_ArmSuffix(hreq, i);
    }

    MRIterator *hybridIt = MR_CreateIteratorTakingCmd(
        xcmd, &(MRIteratorConfig){
                  .successCB = hybridArmingCallback,
                  .errorCB = hybridArmingErrorCallback,
                  .cbPrivateData = armingCtx,
                  .cbPrivateDataDestructor = HybridArmingCtx_Free,
                  .commandModifier = armingCtx->numKnn ? HybridKnnCommandModifier : NULL,
                  .ioRuntime = ioRuntime,
              });

    // Hand the read iterators (and read-shaped commands) to their RPNets
    // before anything is scheduled, so no reply can beat the wiring. The
    // first arm's iterator is wired last so FT.DEBUG BG_PENDING_REPLIES (a single
    // global handle, last-set wins) observes the subquery-0 stream, which is
    // what the choreographed timeout tests gate on.
    for (size_t i = numArms; i-- > 1;) {
      MRCommand armTemplate = MRCommand_Copy(&readTemplate);
      wireReadIterator(rpnets[i], armingCtx->its[i], &armTemplate);
    }
    wireReadIterator(rpnets[0], armingCtx->its[0], &readTemplate);

    // One start job for all the iterators (hybridArmingStartCb expands the
    // read placeholders and dispatches the fan-out): a single topology
    // snapshot, so per-shard indices agree across the iterators and every read
    // iterator is expanded before any mapping reply can be processed.
    MR_StartIterator(hybridIt, hybridArmingStartCb);
    // The fan-out's reader side is unused (its callbacks never queue replies);
    // the IO-thread writers drive it to completion and free it.
    MRIterator_Release(hybridIt);

    return REDISMODULE_OK;
}

// Heap context for HybridDispatchCtx_Tail. Handed off from the dispatcher
// coord-pool worker to the tail continuation, which runs after depleter jobs
// are submitted so the merger can make progress.

typedef struct {
    HybridRequest *hreq;
    StrongRef indexSpecRef;
    RedisModuleBlockedClient *bc;
} HybridDispatchCtx;

static void HybridDispatchCtx_Free(HybridDispatchCtx *dispatch) {
    StrongRef indexSpecRef = dispatch->indexSpecRef;
    RedisModuleBlockedClient *bc = dispatch->bc;

    rm_free(dispatch);
    // The dispatcher thread already called CurrentThread_ClearIndexSpec() after
    // transferring strong_ref ownership here, so only release the strong ref.
    StrongRef_Release(indexSpecRef);

    RedisModule_BlockedClientMeasureTimeEnd(bc);
    void *privdata = RedisModule_BlockClientGetPrivateData(bc);
    RedisModule_UnblockClient(bc, privdata);
}

// Locate the RPSafeDepleter in the i-th subquery's pipeline. The depleter is
// always present (built by HybridRequest_BuildDepletionPipeline) but its
// position relative to endProc may vary, so walk upstream until we find it.
static ResultProcessor *findSafeDepleter(const HybridRequest *hreq, size_t i) {
    ResultProcessor *rp = AREQ_QueryProcessingCtx(hreq->requests[i])->endProc;
    while (rp && rp->type != RP_SAFE_DEPLETER) {
        rp = rp->upstream;
    }
    RS_ASSERT(rp);
    return rp;
}

static int submitCoordinatorTicket(void *pool, HybridTicket run, void *ticket) {
  return redisearch_thpool_add_work(pool, run, ticket, THPOOL_PRIORITY_HIGH);
}

static void runCoordinatorChild(void *arg, size_t ordinal) {
  HybridDispatchCtx *dispatch = arg;
  CurrentThread_SetIndexSpec(dispatch->indexSpecRef);
  HybridRequest *hreq = dispatch->hreq;
#ifdef ENABLE_ASSERT
  if (ordinal == 1) SyncPoint_Wait("BeforeSecondHybridProducer");
#endif
  RPSafeDepleter_RunPreparedJob(findSafeDepleter(hreq, ordinal));
  if (HybridRequest_RequiresThreadsSyncResults(hreq)) {
    RS_AtomicUintFetchAndRelaxed(&hreq->pendingProducers, ~(1u << ordinal));
  }
  CurrentThread_ClearIndexSpec();
}

static void HybridDispatchCtx_Tail(void *arg) {
    HybridDispatchCtx *dispatch = (HybridDispatchCtx *)arg;
    HybridRequest *hreq = dispatch->hreq;

    CurrentThread_SetIndexSpec(dispatch->indexSpecRef);

#ifdef ENABLE_ASSERT
    SyncPoint_Wait(SYNC_POINT_AFTER_SCHEDULE_DEPLETERS);
#endif
    if (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits)) {
        CurrentThread_ClearIndexSpec();
        HybridDispatchCtx_Free(dispatch);
        return;
    }

    // Dedicated thread-safe ctx for this worker. Aliased into sctx->redisCtx
    // so pipeline RPs that read it (e.g. document loading in a tail LOAD step)
    // see a live ctx on this thread — mirrors the shard background worker
    // pattern in hybrid_exec.c.
    RedisModuleCtx *replyCtx = RedisModule_GetThreadSafeContext(dispatch->bc);
    hreq->sctx->redisCtx = replyCtx;
    RedisModule_Reply _reply = RedisModule_NewReply(replyCtx);
    RedisModule_Reply *reply = &_reply;

    AGGPlan *plan = &hreq->tailPipeline->ap;
    cachedVars cv = {
        .lastLookup = AGPLN_GetLookup(plan, NULL, AGPLN_GETLOOKUP_LAST),
        .lastAstp = AGPLN_GetArrangeStep(plan)
    };
    sendChunk_hybrid(hreq, reply, UINT64_MAX, cv);
    RedisModule_EndReply(reply);
    // Drop the alias before freeing replyCtx so the hreq teardown below can't
    // see a dangling pointer if SearchCtx ever starts reading sctx->redisCtx.
    hreq->sctx->redisCtx = NULL;
    RedisModule_FreeThreadSafeContext(replyCtx);

    CurrentThread_ClearIndexSpec();
    HybridDispatchCtx_Free(dispatch);
}

// Hand off dispatcher-owned state (hreq, indexSpecRef, BC) to a heap dispatch
// ctx and run the producers before the tail. Caller must not touch the moved
// resources after this returns.
//
// The request owns argv independently of the dispatcher's RedisModuleCtx.
// The tail installs its own replyCtx into hreq->sctx->redisCtx.
//
// `dispatcherStatus` may carry non-fatal warning bits stamped during dispatch.
// We forward them onto hreq->base.reply.err so finishSendChunkReply_hybrid
// emits them; bits are independent of the error code, so
// HybridRequest_GetError stays non-fatal.
static void scheduleHybridTail(HybridRequest *hreq, StrongRef indexSpecRef,
                               DistQueryDispatchCtx *job, const QueryError *dispatcherStatus) {
  HybridDispatchCtx *dispatch = rm_new(HybridDispatchCtx);
  *dispatch = (HybridDispatchCtx){
      .hreq = hreq,
      .indexSpecRef = indexSpecRef,
      .bc = job->bc,
  };

  // Forward warnings out of the dispatcher's stack QueryError before it dies.
  if (QueryError_HasQueryOOMWarning(dispatcherStatus)) {
    QueryError_SetQueryOOMWarning(&hreq->base.reply.err);
  }

  // Drop the alias to the dispatcher's ctx before the coordinator worker frees it.
  hreq->sctx->redisCtx = NULL;

  // Tail needs the BC for replyCtx; defer unblock to HybridDispatchCtx_Free.
  job->bc = NULL;

  for (size_t i = 0; i < hreq->nrequests; ++i) {
    RPSafeDepleter_PrepareJob(findSafeDepleter(hreq, i));
  }
  CurrentThread_ClearIndexSpec();
  if (HybridRequest_RequiresThreadsSyncResults(hreq)) {
    RS_ASSERT_ALWAYS(hreq->nrequests < sizeof(unsigned) * CHAR_BIT);
    atomic_store_explicit(&hreq->pendingProducers, (1u << hreq->nrequests) - 1, memory_order_release);
  }
  HybridExecutor_Run(hreq->nrequests, clusterConfig.coordinatorPoolSize, submitCoordinatorTicket,
                     ConcurrentSearch_GetPool(), runCoordinatorChild, HybridDispatchCtx_Tail, dispatch);
}

static void DistHybridCleanups(RedisModuleCtx *ctx, IndexSpec *sp, StrongRef *strong_ref,
                               HybridRequest *hreq, QueryError *status) {

  RS_ASSERT(hreq != NULL);  // the dispatcher allocates the request shell on the main thread

  // If timeout already occurred, the timeout callback already replied - don't reply again
  if (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits)) {
    if (QueryError_HasError(status)) {
      QueryError_ClearError(status);
    }
    goto cleanup;
  }

  HREQ_ReplyOrStoreError(hreq, ctx, status);

cleanup:

  if (sp) {
    IndexSpecRef_Release(*strong_ref);
  }
}

static void execDistHybrid(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                           DistQueryDispatchCtx *dispatch) {

  // The hybrid request shell was allocated on the main thread by the
  // dispatcher and installed as the blocked client's private data.
  QueryRequest *request = dispatch->request;
  HybridRequest *hreq = QueryRequest_GetHybrid(request);
  // The tail sctx's redisCtx was cleared at dispatch (it aliased the main
  // thread's command ctx); re-point it at this thread's ctx before any use.
  hreq->sctx->redisCtx = ctx;

  if (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits)) {
    // Query timed out while this job was queued; the timeout callback
    // already replied.

    return;
  }
  // Picked up by a coord thread: attribute a timeout from here on to PIPELINE.
  HybridRequest_SetExecutionStage(hreq, QUERY_TIMEOUT_STAGE_PIPELINE);

  QueryError status = QueryError_Default();

#ifdef ENABLE_ASSERT
    SyncPoint_Wait(SYNC_POINT_BEFORE_DIST_HYBRID_PROMOTE);
#endif

    // Check if the index still exists, and promote the ref accordingly
    StrongRef strong_ref = IndexSpecRef_Promote(dispatch->spec_ref);
    IndexSpec *sp = StrongRef_Get(strong_ref);
    if (!sp) {
        QueryError_SetCode(&status, QUERY_ERROR_CODE_DROPPED_BACKGROUND);
        DistHybridCleanups(ctx, sp, &strong_ref, hreq, &status);
        return;
    }

    // Refresh the background-scan-OOM capture under the held execution
    // reference; the reply path reads only the capture.
    hreq->tailPipeline->qctx.bgScanOOM |= RS_AtomicBoolLoadRelaxed(&sp->scan_failed_OOM);
    size_t numShards = dispatch->numShards;

    if (HybridRequest_prepareForExecution(hreq, ctx, argv, argc, sp, numShards, &status, NULL) != REDISMODULE_OK) {
      DistHybridCleanups(ctx, sp, &strong_ref, hreq, &status);
      return;
    }

    if (HybridRequest_prepareCursors(hreq, &status) != REDISMODULE_OK) {
      DistHybridCleanups(ctx, sp, &strong_ref, hreq, &status);
      return;
    }

    if (HybridRequest_RequiresThreadsSyncResults(hreq)) {
        HybridRequest_LinkReturnStrictSafeLoaderSyncCtx(hreq);
    }

    scheduleHybridTail(hreq, strong_ref, dispatch, &status);
}

static void DEBUG_execDistHybrid(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                                 DistQueryDispatchCtx *dispatch) {

  // See RSExecDistHybrid: the shell comes from the main thread.
  QueryRequest *request = dispatch->request;
  HybridRequest *hreq = QueryRequest_GetHybrid(request);
  hreq->sctx->redisCtx = ctx;

  if (QueryRequestLimits_IsBlockedClientTimedOut(&hreq->base.limits)) {
    // Timed out while queued; the timeout callback already replied.

    return;
  }
  // Picked up by a coord thread: attribute a timeout from here on to PIPELINE.
  HybridRequest_SetExecutionStage(hreq, QUERY_TIMEOUT_STAGE_PIPELINE);

  QueryError status = QueryError_Default();

  // Parse debug params from the end of argv
  HybridDebugParams debugParams = parseHybridDebugParamsCount(argv, argc, &status);
  if (QueryError_HasError(&status)) {
    DistHybridCleanups(ctx, NULL, NULL, hreq, &status);
    return;
  }
  if (parseHybridDebugParams(&debugParams, &status) != REDISMODULE_OK) {
    DistHybridCleanups(ctx, NULL, NULL, hreq, &status);
    return;
  }

  // Strip debug params from argc for parsing
  int stripped_argc = argc - (int)debugParams.debug_params_count - 2;

  StrongRef strong_ref = IndexSpecRef_Promote(dispatch->spec_ref);
  IndexSpec *sp = StrongRef_Get(strong_ref);
  if (!sp) {
    QueryError_SetCode(&status, QUERY_ERROR_CODE_DROPPED_BACKGROUND);
    DistHybridCleanups(ctx, sp, &strong_ref, hreq, &status);
    return;
  }

  // Refresh the background-scan-OOM capture under the held execution
  // reference; the reply path reads only the capture.
  hreq->tailPipeline->qctx.bgScanOOM |= RS_AtomicBoolLoadRelaxed(&sp->scan_failed_OOM);

  size_t numShards = dispatch->numShards;

  // Use stripped_argc so parsing doesn't see debug params;
  // pass debugParams so the MR command gets _FT.DEBUG prefix + debug args.
  if (HybridRequest_prepareForExecution(hreq, ctx, argv, stripped_argc, sp, numShards, &status,
                                        &debugParams) != REDISMODULE_OK) {
    DistHybridCleanups(ctx, sp, &strong_ref, hreq, &status);
    return;
  }

  // The tail (merge) pipeline runs only on the coordinator, so the tail debug
  // timeout takes effect here.
  if (debugParams.tail_timeout_count > 0 && hreq->tailPipeline) {
    PipelineAddTimeoutAfterCount(&hreq->tailPipeline->qctx, hreq->sctx,
                                 debugParams.tail_timeout_count);
  }

  if (HybridRequest_prepareCursors(hreq, &status) != REDISMODULE_OK) {
    DistHybridCleanups(ctx, sp, &strong_ref, hreq, &status);
    return;
  }

  if (HybridRequest_RequiresThreadsSyncResults(hreq)) {
    HybridRequest_LinkReturnStrictSafeLoaderSyncCtx(hreq);
  }

  scheduleHybridTail(hreq, strong_ref, dispatch, &status);
}

// Record a timed-out blocked hybrid request into the Redis-INFO per-stage
// breakdown, at the stage the deadline caught it. Called exactly once per
// blocked-client timeout callback, after the timed-out flag froze the marker.
static inline void recordCoordHybridTimeoutStage(HybridRequest *hreq, bool isError) {
  QueryTimeoutStageStats_Record(HybridRequest_ExecutionStage(hreq), isError, COORD_ERR_WARN);
}

// Timeout callback for Coordinator HybridRequest execution
// Called on the main thread when the blocking client times out (FAIL policy only).
int DistHybridTimeoutFailCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);
  HybridRequest *hreq = QueryRequest_GetHybrid(request);

  // Signal timeout to the background thread
  QueryRequestLimits_MarkTimedOut(&hreq->base.limits);
  HybridRequest_PropagateTimeoutToSubqueries(hreq);

  // Record the per-stage breakdown at the stage the deadline caught the request.
  recordCoordHybridTimeoutStage(hreq, /*isError=*/true);

  // The BG dispatcher may be parked in the cursor-setup wait; wake it so it
  // exits, even though this callback replies the error itself.
  HybridRequest_WakeAbortChannels(hreq);

  // Reply with timeout error
  QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_TIMED_OUT, 1, COORD_ERR_WARN);
  RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_TIMED_OUT));

  return REDISMODULE_OK;
}

// Timeout callback for Coordinator HybridRequest execution
// Called on the main thread when the blocking client times out (RETURN-STRICT policy only).
int DistHybridTimeoutReturnStrictCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  // Installed by BeginCycle on the main thread before the command returned,
  // so no callback can observe missing privdata.
  RS_ASSERT(request != NULL);
  HybridRequest *hreq = QueryRequest_GetHybrid(request);

  // A producer can return as soon as cancellation is signalled.
  unsigned pending = atomic_load_explicit(&hreq->pendingProducers, memory_order_acquire);
  // Signal timeout to the background thread
  QueryRequestLimits_MarkTimedOut(&hreq->base.limits);
  HybridRequest_PropagateTimeoutToSubqueries(hreq);

  // Record the per-stage breakdown at the stage the deadline caught the request.
  recordCoordHybridTimeoutStage(hreq, /*isError=*/false);

  HybridRequest_WakeAbortChannels(hreq);

  if (HybridRequest_TryClaimAggregateResults(hreq)) {
    // We were able to claim the aggregation results.
    // That means that the background thread didn't reach the aggregation phase
    // (startPipelineCommon) yet. Reply with empty results. coord_hybrid_query_reply_empty
    // derives isProfile from the command so the profile envelope is preserved for
    // FT.PROFILE ... HYBRID even on this fast path.
    const char *suffixes[HYBRID_MAX_SUBQUERIES];
    size_t count = 0;
    for (size_t i = 0; pending; ++i, pending >>= 1) {
      if (pending & 1u) suffixes[count++] = HybridRequest_ArmSuffix(hreq, i);
    }
    coord_hybrid_query_reply_empty(ctx, argv, argc, QUERY_ERROR_CODE_TIMED_OUT, suffixes, count,
                                   count && hreq->coordTimeoutCapped);
    return REDISMODULE_OK;
  }

  if (HybridRequest_TimeoutPreemptSafeLoaderGIL(hreq)) {
    coord_hybrid_query_reply_empty(ctx, argv, argc, QUERY_ERROR_CODE_TIMED_OUT, NULL, 0, false);
    return REDISMODULE_OK;
  }

  // Losing TryClaim means BG owns the claim; wait for it to finish writing
  // `base.reply` (the abort-channel wakes above let it exit promptly).
  HybridRequest_WaitForAggregateResultsComplete(hreq);

  // The coordinator hybrid pipeline is not drainable: the tail merger and the
  // per-subquery depleters run on separate coord-pool threads, so a main-thread
  // drain would re-enter live upstream processors. Reply only with whatever the
  // tail already accumulated into `base.reply.results` before the deadline.
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  serializeStoredResults_hybrid(hreq, reply);
  RedisModule_EndReply(reply);

  return REDISMODULE_OK;
}

// Reply callback for Coordinator HybridRequest execution (RETURN_STRICT policy).
// Called on the main thread when the background thread calls UnblockClient.
// The background thread stored results in hreq->base.reply, which we use to build the reply.
// Note: This callback is NOT called if timeout fired first (bc->client becomes NULL).
int DistHybridReplyCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argv);
  UNUSED(argc);

  QueryRequest *request = RedisModule_GetBlockedClientPrivateData(ctx);
  RS_ASSERT(request != NULL);
  HybridRequest *hreq = QueryRequest_GetHybrid(request);

  // Check if results were stored (background thread completed successfully)
  if (!hreq->base.reply.hasStoredResults) {
    // Background thread didn't store results - some early error occurred.
    if (QueryError_HasError(&hreq->base.reply.err)) {
      QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&hreq->base.reply.err), 1, COORD_ERR_WARN);
      QueryError_ReplyAndClear(ctx, &hreq->base.reply.err);
    } else {
      RedisModule_ReplyWithError(ctx, "Internal error: no results stored");
    }
    return REDISMODULE_OK;
  }

  // Call serializeStoredResults_hybrid to build reply from stored results
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  serializeStoredResults_hybrid(hreq, reply);
  RedisModule_EndReply(reply);

  return REDISMODULE_OK;
}

static void runDistHybrid(DistQueryDispatchCtx *dispatch, bool isDebug) {
  QueryRequest *request = dispatch->request;
  RedisModuleCtx *ctx = RedisModule_GetThreadSafeContext(dispatch->bc);
  if (isDebug) {
    DEBUG_execDistHybrid(ctx, request->args.argv, request->args.argc, dispatch);
  } else {
    execDistHybrid(ctx, request->args.argv, request->args.argc, dispatch);
  }
  if (dispatch->bc) {
    QueryRequest_GetHybrid(request)->sctx->redisCtx = NULL;
  }
  DistQueryDispatchCtx_Finish(dispatch, ctx);
}

void RSExecDistHybrid(void *arg) {
  runDistHybrid(arg, false);
}

void DEBUG_RSExecDistHybrid(void *arg) {
  runDistHybrid(arg, true);
}
