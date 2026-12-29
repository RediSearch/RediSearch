/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#ifndef INDEX_ACL_H__
#define INDEX_ACL_H__

#include "index_definition.h"
#include "indexes.h"
#include "module.h"
#include "query_error_ffi.h"
#include "redismodule.h"
#include "spec.h"

bool ACLUserMayAccessIndex(RedisModuleCtx *ctx, IndexSpec *sp);
bool ACLUserMayAccessDefinition(RedisModuleCtx *ctx, const IndexSpecCache *definition);

#define VERIFY_ACL(ctx, idxR) VERIFY_ACL_WITH_LOOKUP(ctx, idxR, 0)
#define VERIFY_ACL_WITH_LOOKUP(ctx, idxR, lookupFlags)                                            \
  do {                                                                                                      \
    const char *idxName = RedisModule_StringPtrLen(idxR, NULL);                                             \
    IndexLoadOptions lopts =                                                                                \
      {.nameR = idxR,                                                                                       \
       .flags = INDEXSPEC_LOAD_NOCOUNTERINC | INDEXSPEC_LOAD_KEY_RSTRING | (lookupFlags)};                  \
    StrongRef spec_ref = Indexes_LoadIndexSpecUnsafeEx(&lopts);                                                    \
    IndexSpec *sp = StrongRef_Get(spec_ref);                                                                \
    if (!sp) {                                                                                              \
      return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idxName); \
    }                                                                                                       \
    if (!ACLUserMayAccessIndex(ctx, sp)) {                                                                  \
      return RedisModule_ReplyWithError(ctx, NOPERM_ERR);                                                   \
    }                                                                                                       \
  } while(0);

#endif
