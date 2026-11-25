/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

#include "rmr/command.h"
#include "profile/options.h"
#include "vector_index.h"
#include "hybrid/hybrid_scoring.h"
#include "hybrid/hybrid_arm.h"

// Resolved COMBINE parameters captured on the coordinator, used to reconstruct
// an old-shard-compatible COMBINE clause on the wire (see HybridRequest_buildMRCommand).
typedef struct {
  // Resolved scoring parameters. Borrowed, not owned: points at the request's
  // HybridScoringContext, which the merger keeps alive past command building.
  const HybridScoringContext *scoringCtx;
  // YIELD_SCORE_AS alias for the combined score, or NULL. Carried alongside
  // scoringCtx because HybridScoringContext has no alias field.
  const char *scoreAlias;
} HybridCombineWireParams;

// Resolved KNN K forwarding params for the per-shard VSIM clause.
typedef struct {
  // Forward resolvedKnnK instead of the client's raw K token. False for RANGE
  // queries or an unrepresentable K of 0.
  bool forwardResolvedKnnK;
  // Resolved K to forward; meaningful only when forwardResolvedKnnK is true
  // (guaranteed >= 1 in that case).
  size_t resolvedKnnK;
} HybridKnnWireParams;

typedef struct AREQ AREQ;

// Resolve the KNN K forwarding params for a parsed dense vector subquery, or NULL when the
// request has no dense VSIM arm (nothing is forwarded then).
HybridKnnWireParams HybridKnnWireParams_Resolve(const AREQ *vectorRequest);

void RSExecDistHybrid(void *arg);
void DEBUG_RSExecDistHybrid(void *arg);

int DistHybridTimeoutFailCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int DistHybridTimeoutReturnStrictCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int DistHybridReplyCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);

struct dict;  // forward decl (see util/dict/dict.h): the resolved PARAMS dict

// Coordinator-resolved state that HybridRequest_buildMRCommand forwards to the
// shards.
typedef struct {
  ProfileOptions profileOptions;
  bool sendExplainScore;
  HybridCombineWireParams combine;
  HybridKnnWireParams knn;
  // Resolved parameter dictionary, or NULL when the client supplied no PARAMS.
  struct dict *params;
  // TIMEOUT forwarding: when forwardTimeout is true, TIMEOUT <timeoutMS> is
  // appended.
  bool forwardTimeout;
  long long timeoutMS;
  // The arms to copy from argv, in command order. With none, the first SEARCH and the first
  // VSIM are copied, which is the whole of the stable two-arm syntax.
  struct {
    uint32_t offset;  // index in argv of the arm's SEARCH or VSIM keyword
    size_t slotPosition;  // the arm's position in slot order, where its weight is
    bool isSearch;
    bool isDense;     // a VSIM arm on a VECTOR field, the only kind SHARD_K_RATIO applies to
  } arms[HYBRID_NUM_ARM_SLOTS];
  size_t numArms;
} HybridShardWireParams;

// Builds the per-shard MR command from the coordinator's parsed hybrid request.
// The function transforms
//   FT.HYBRID index SEARCH query VSIM field vector
// into
//   _FT.HYBRID index SEARCH query VSIM field vector WITHCURSOR _NUM_SSTRING
//   _INDEX_PREFIXES ...
// and stores the index of the K value argument in the MRCommand (via
// outKArgIndex) for later modification by the command modifier callback in the
// SHARD_K_RATIO optimization.
//
// argv/argc are the raw client command; `shardWireParams` (required, non-NULL) carries the
// parsed state to forward. DIALECT is never forwarded (FT.HYBRID rejects it at
// parse time).
void HybridRequest_buildMRCommand(RedisModuleString **argv, int argc,
                                  const HybridShardWireParams *shardWireParams, MRCommand *xcmd,
                                  arrayof(char *) serialized, IndexSpec *sp, int *outKArgIndex);

#ifdef __cplusplus
}
#endif
