/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "dist_profile.h"

#include "../profile/profile.h"
#include "dist_utils.h"
#include "index_acl.h"
#include "module.h"
#include "profile/options.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "redismodule.h"
#include "rmutil/util.h"

int ParseProfile(ArgsCursor *ac, QueryError *status, ProfileOptions *options) {
  // Profile args
  *options = EXEC_NO_FLAGS;
  if (AC_AdvanceIfMatch(ac, "FT.PROFILE")) {
    *options |= EXEC_WITH_PROFILE;
    // advance past index name and command type
    if (AC_AdvanceBy(ac, 2) != AC_OK) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "No index name and/or command type provided");
      return REDISMODULE_ERR;
    }
    if (AC_AdvanceIfMatch(ac, "LIMITED")) {
        *options |= EXEC_WITH_PROFILE_LIMITED;
    }
    if (!AC_AdvanceIfMatch(ac, "QUERY")) {
      QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "The QUERY keyword is expected");
      return REDISMODULE_ERR;
    }
  }
  // For non-profile commands, caller is responsible for advancing past command
  // name and index
  return REDISMODULE_OK;
}

/**
 * This function is used to print profiles received from the shards.
 * It is used by both SEARCH and AGGREGATE.
 */
static void PrintShardProfile_resp2(RedisModule_Reply *reply, int count, MRReply **replies, bool isSearch) {
  // On FT.SEARCH, `replies` is an array of replies from the shards.
  // On FT.AGGREGATE, `replies` is already the profile part only
  for (int i = 0; i < count; ++i) {
    MRReply *current = replies[i];
    // Check if reply is error
    if (MRReply_Type(current) == MR_REPLY_ERROR) {
      MR_ReplyWithMRReply(reply, current);
      continue;
    }
    if (isSearch) {
      // On FT.SEARCH, extract the profile information from the reply. (should be the second element)
      current = MRReply_ArrayElement(current, 1);
    }
    MRReply *shards_array_profile = MRReply_ArrayElement(current, 1);
    MRReply *shard_profile = MRReply_ArrayElement(shards_array_profile, 0);
    MR_ReplyWithMRReply(reply, shard_profile);
  }
}

static void PrintShardProfile_resp3(RedisModule_Reply *reply, int count, MRReply **replies, bool isSearch) {
  for (int i = 0; i < count; ++i) {
    MRReply *current = replies[i];
    // Check if reply is error
    if (MRReply_Type(current) == MR_REPLY_ERROR) {
      MR_ReplyWithMRReply(reply, current);
      continue;
    }
    if (isSearch) { // On aggregate commands, we get the profile info directly.
      current = MRReply_MapElement(current, PROFILE_STR);
    }
    MRReply *shards = MRReply_MapElement(current, PROFILE_SHARDS_STR);
    MRReply *shard = MRReply_ArrayElement(shards, 0);

    MR_ReplyWithMRReply(reply, shard);
  }
}

void PrintShardProfile(RedisModule_Reply *reply, void *ctx) {
  PrintShardProfile_ctx *pCtx = ctx;
  if (reply->resp3) {
    PrintShardProfile_resp3(reply, pCtx->count, pCtx->replies, pCtx->isSearch);
  } else {
    PrintShardProfile_resp2(reply, pCtx->count, pCtx->replies, pCtx->isSearch);
  }
}

int ProfileCommandHandlerImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug) {
  if (argc < 5) {
    return RedisModule_WrongArity(ctx);
  }

  if (RMUtil_ArgExists("WITHCURSOR", argv, argc, 3)) {
    return RedisModule_ReplyWithError(ctx, "FT.PROFILE does not support cursor");
  }

  const size_t numShards = GetNumShards_UnSafe();
  const char *debugPolicyError = Coord_DebugPolicyError(isDebug && numShards > 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }

  const bool searchProfile = RMUtil_ArgExists("SEARCH", argv, 3, 2);
  const bool aggregateProfile = RMUtil_ArgExists("AGGREGATE", argv, 3, 2);
  if (searchProfile || aggregateProfile) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    IndexSpecCache *definition = Coord_LookupIndexDefinition(idx);
    if (!definition) {
      return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
    }
    bool allowed = ACLUserMayAccessDefinition(ctx, definition);
    const bool useLocal = allowed && numShards == 1 && Coord_LookupMatchingLocalIndex(idx, definition).rm;
    IndexSpecCache_Decref(definition);
    if (!allowed) {
      return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
    }
    if (!useLocal) {
      if (searchProfile) {
        return DistSearchCommandImp(ctx, argv, argc, isDebug);
      }
      return DistAggregateCommandImp(ctx, argv, argc, isDebug);
    }
  } else {
    VERIFY_ACL(ctx, argv[1])
  }

  if (numShards == 1) {
    // There is only one shard in the cluster. We can handle the command locally.
    // We must first check that we don't have a cursor, as the local command handler allows cursors
    // for multi-shard clusters support.
    return RSProfileCommandImp(ctx, argv, argc, isDebug);
  }

  // For HYBRID, always pass false: hybrid uses command-specific debug params
  // (TIMEOUT_AFTER_N_SEARCH, TIMEOUT_AFTER_N_VSIM, TIMEOUT_AFTER_N_TAIL) that
  // differ from profile debug params. Passing isDebug=true would select
  // DEBUG_RSExecDistHybrid, which would fail to parse the profile debug params.
  if (RMUtil_ArgExists("HYBRID", argv, 3, 2)) {
    return DistHybridCommandInternal(ctx, argv, argc, false, true /* isProfile */);
  }
  return RedisModule_ReplyWithError(ctx, "No `SEARCH`, `AGGREGATE`, or `HYBRID` provided");
}
