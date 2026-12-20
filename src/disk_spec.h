/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#pragma once

#include "redismodule.h"
#include "spec.h"

#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Point each field's in-memory handle at the storage the disk layer opened for it: a vector
 * field's diskCtx (storage, index name, field index) and a TAG field's disk index. Then refresh
 * the spec cache. Call after every sp->diskSpec open; sp->diskSpec must be set.
 */
void DiskSpec_BindFieldsStorage(IndexSpec *sp);

// Replica-side SST replication completion.
//
// Upon SST and RDB replication ending, complete the binding
void Indexes_FinishSSTReplication(RedisModuleCtx *ctx);

// Replica-side SST replication abort.
//
// Tear down everything staged by a failed load on Flex. Frees any pending disk
// RDB state, closes any opened-but-unregistered disk specs, and unregisters +
// closes any specs that had already been registered. Removes the affected
// specs from specDict_g. `useSst` is whether the load reused the on-disk index
// files; otherwise the files of the indexes it opened are deleted. Called by
// DiskEvents_LoadingFailed on REDISMODULE_SUBEVENT_LOADING_FAILED.
void Indexes_AbortSSTReplicationLoading(RedisModuleCtx *ctx, bool useSst);

#ifdef __cplusplus
}
#endif
