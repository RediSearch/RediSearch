/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#ifndef COORD_DIST_AGGREGATE_H__
#define COORD_DIST_AGGREGATE_H__

#include "index_definition.h"
#include "redismodule.h"
#include "util/references.h"

typedef struct AREQ AREQ;

// Transfers the prepared request and retained definition to the coordinator.
int Coord_DispatchAggregate(RedisModuleCtx *ctx, AREQ *r, StrongRef spec_ref,
                            IndexSpecCache *definition, IndexDefEntry *definitionEntry,
                            bool isDebug, size_t queryTimeoutMS, bool timeoutWasCapped);

#endif
