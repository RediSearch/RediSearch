/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#ifndef COORD_DIST_SEARCH_H__
#define COORD_DIST_SEARCH_H__

#include "module.h"

// Transfers the prepared request to the blocked-client cycle.
int Coord_DispatchSearch(RedisModuleCtx *ctx, searchRequestCtx *req, bool isDebug,
                         size_t queryTimeoutMS);

#endif
