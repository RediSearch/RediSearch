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

void Coord_SetSearchRoles(SearchRoles roles);
int Coord_InitSearchCluster(RedisModuleCtx *ctx, bool isClusterEnabled);
int Coord_RegisterPublicCommands(RedisModuleCtx *ctx, bool isClusterEnabled);
void Coord_RegisterLoadingEvents(RedisModuleCtx *ctx);

// A supplied definition must already be authorized under the GIL.
int Coord_DistAggregateCommandImpl(RedisModuleCtx *ctx, RedisModuleString **argv,
                                   int argc, bool isDebug,
                                   IndexSpecCache *profileDefinition, StrongRef spec_ref);
