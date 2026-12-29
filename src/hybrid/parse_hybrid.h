/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#ifndef PARSE_HYBRID_H
#define PARSE_HYBRID_H

#include <stdint.h>

#include "redismodule.h"

#include "aggregate/aggregate.h"
#include "pipeline/pipeline.h"
#include "search_ctx.h"
#include "hybrid_request.h"
#include "hybrid_scoring.h"
#include "rs_wall_clock.h"
#include "profile/options.h"

#ifdef __cplusplus
extern "C" {
#endif


#define HYBRID_DEFAULT_KNN_K 10

typedef enum {
    HYBRID_PARSE_STANDALONE = 0,
    HYBRID_PARSE_SHARD,
    HYBRID_PARSE_COORDINATOR,
} HybridParseMode;

typedef struct ParseHybridCommandCtx {
    AREQ *search;
    AREQ *vector;
    AGGPlan *tailPlan;
    HybridPipelineParams* hybridParams;
    RequestConfig* reqConfig;
    TimeoutConfig *timeoutConfig;
    CursorConfig* cursorConfig;
    rs_wall_clock_ns_t *coordDispatchTime; // Coordinator dispatch time for internal commands

    // Whether the client explicitly supplied TIMEOUT, and the value it gave.
    bool timeoutSpecified;
    long long clientTimeoutMS;
} ParseHybridCommandCtx;

// Function for parsing hybrid command arguments - exposed for testing
int parseHybridCommand(RedisModuleCtx *ctx, ArgsCursor *ac,
                       RedisSearchCtx *sctx, ParseHybridCommandCtx *parsedCmdCtx,
                       QueryError *status, HybridParseMode parseMode, ProfileOptions profileOptions);

#ifdef __cplusplus
}
#endif

#endif //PARSE_HYBRID_H
