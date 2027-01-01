/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "search_disk_utils.h"

#include "search_disk.h"
#include "document.h"
#include "inverted_index.h"
#include "query_error_ffi.h"

void SearchDisk_SetUnsupportedError(QueryError *status, QueryErrorCode code, const char *feature) {
  QueryError_SetWithoutUserDataFmt(status, code, SEARCH_DISK_UNSUPPORTED_PREFIX " %s", feature);
}

int SearchDisk_ReplyWithUnsupported(RedisModuleCtx *ctx, const char *feature) {
  return RedisModule_ReplyWithErrorFormat(ctx, SEARCH_DISK_UNSUPPORTED_PREFIX " %s", feature);
}

bool SearchDisk_MarkUnsupportedFieldIfDiskEnabled(const char *fieldTypeStr, const FieldSpec *fs, QueryError *status) {
  if (SearchDisk_IsEnabledForValidation()) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_FLEX_UNSUPPORTED_FIELD,
                                     SEARCH_DISK_UNSUPPORTED_PREFIX " %s fields", fieldTypeStr);
    return false;
  }
  return true;
}

bool SearchDisk_MarkUnsupportedArgumentIfDiskEnabled(const char *argName, QueryError *status) {
  if (SearchDisk_IsEnabledForValidation()) {
    SearchDisk_SetUnsupportedError(status, QUERY_ERROR_CODE_FLEX_UNSUPPORTED_ARGUMENT, argName);
    return false;
  }
  return true;
}
