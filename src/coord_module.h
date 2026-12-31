/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include "module.h"

int Coord_InitSearchCluster(RedisModuleCtx *ctx, bool isClusterEnabled);
int Coord_RegisterPublicCommands(RedisModuleCtx *ctx, bool isClusterEnabled);
void Coord_RegisterLoadingEvents(RedisModuleCtx *ctx);

searchRequestCtx *prepareDistSearchRequest(RedisModuleString **argv, int argc, bool isDebug,
                                          size_t *queryTimeoutMS, QueryError *status);
