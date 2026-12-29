/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include <string.h>
#include "../coord/rmr/rmr.h"
#include "rpnet.h"
#include "aggregate/internal_resp_schema.h"
#include "index_definition.h"
#include "query_error.h"
#include "util/references.h"

#define CURSOR_EOF 0

#ifdef __cplusplus
extern "C" {
#endif

// The tag occupies a slot which is an integer in legacy RESP2 replies or a
// result map in RESP3, so user field names cannot collide with it.
static inline bool isRespSchemaReply(const MRReply *rows) {
  if (!rows || MRReply_Type(rows) != MR_REPLY_ARRAY || !MRReply_Length(rows)) return false;
  const MRReply *tag = MRReply_ArrayElement(rows, 0);
  if (!tag || (MRReply_Type(tag) != MR_REPLY_STRING && MRReply_Type(tag) != MR_REPLY_STATUS))
    return false;
  size_t len;
  const char *value = MRReply_String(tag, &len);
  return len == sizeof(INTERNAL_RESP_SCHEMA_TAG) - 1 &&
         !memcmp(value, INTERNAL_RESP_SCHEMA_TAG, len);
}

// Returns a retained definition. The caller holds the Redis GIL.
IndexSpecCache *Coord_LookupIndexDefinition(const char *indexName);
StrongRef Coord_LookupMatchingLocalIndex(const char *indexName, const IndexSpecCache *definition);
bool Coord_CannotBlock(RedisModuleCtx *ctx);
int Coord_ReplyBlockDeny(RedisModuleCtx *ctx, const RedisModuleString *cmd);
const char *Coord_DebugPolicyError(bool isDebug);
int Coord_InitQueryTimeout(size_t *timeout, bool *wasCapped, RedisModuleString **argv, int argc,
                           QueryError *status);

// Cursor callback for network responses: re-dispatches cursor reads, handles
// errors, and pushes replies onto the iterator channel.
void netCursorCallback(MRIteratorCallbackCtx *ctx, MRReply *rep);

// A shard reply that reports an OOM: an OOM error, a hybrid mapping-stage shard OOM warning
// string, or a RESP3 reply whose warnings hold the shard OOM warning. RESP2 replies carry no
// warnings.
bool ShardReply_ReportsOom(const MRCommand *cmd, MRReply *rep);

// Helper function to extract total_results from a shard reply.
// Returns true if total_results was found, false otherwise.
bool extractTotalResults(MRReply *rep, MRCommand *cmd, long long *out_total);

#ifdef __cplusplus
}
#endif
