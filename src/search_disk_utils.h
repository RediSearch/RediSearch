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
#include <stddef.h>
#include "field_spec.h"
#include "redismodule.h"

typedef struct QueryError QueryError;

/**
 * Start of every error that rejects a feature on a disk index; the rejected
 * feature follows after one space. Use it for every such message, so they stay
 * aligned.
 */
#define SEARCH_DISK_UNSUPPORTED_PREFIX "Disk index does not support"

/**
 * Set `status` to `SEARCH_DISK_UNSUPPORTED_PREFIX <feature>` with `code`,
 * whether or not disk mode is enabled. `feature` is not user data.
 */
void SearchDisk_SetUnsupportedError(QueryError *status, QueryErrorCode code, const char *feature);

/**
 * Reply with the raw (code-less) error `SEARCH_DISK_UNSUPPORTED_PREFIX <feature>`,
 * whether or not disk mode is enabled.
 */
int SearchDisk_ReplyWithUnsupported(RedisModuleCtx *ctx, const char *feature);

/**
 * Reject a field type on a disk index.
 *
 * @param fieldTypeStr Field type string (e.g., "GEOSHAPE")
 * @param fs Field specification
 * @param status Set to `SEARCH_FLEX_UNSUPPORTED_FIELD` when rejected
 * @return true if the field type is supported, false otherwise
 */
bool SearchDisk_MarkUnsupportedFieldIfDiskEnabled(const char *fieldTypeStr, const FieldSpec *fs, QueryError *status);

/**
 * Reject an argument or feature on a disk index.
 *
 * @param argName Argument or feature (e.g., "HIGHLIGHT", "WITHSUFFIXTRIE")
 * @param status Set to `SEARCH_FLEX_UNSUPPORTED_ARGUMENT` when rejected
 * @return true if the argument is supported, false otherwise
 */
bool SearchDisk_MarkUnsupportedArgumentIfDiskEnabled(const char *argName, QueryError *status);
