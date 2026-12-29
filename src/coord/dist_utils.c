/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "dist_utils.h"

#include <limits.h>
#include <stdio.h>
#include <string.h>

#include "aggregate/aggregate.h"
#include "config.h"
#include "indexes.h"
#include "obfuscation/hidden.h"
#include "rmutil/args.h"
#include "rmutil/util.h"
#include "util/misc.h"
#include "util/strconv.h"
#include "hiredis/read.h"
#include "module.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "redismodule.h"
#include "rmr/rmr.h"
#include "rmutil/rm_assert.h"
#include "query_memory.h"
#include "debug_commands.h"

static bool getCursorCommand(long long cursorId, MRCommand *cmd, MRIteratorCtx *ctx, bool stopRead);

// Helper function to extract total_results from a shard reply
// Returns true if total_results was found, false otherwise
bool extractTotalResults(MRReply *rep, MRCommand *cmd, long long *out_total) {
  if (cmd->protocol == 3) {
    // RESP3: [map, cursor]
    MRReply *meta = MRReply_ArrayElement(rep, 0);

    // Handle profiling: results are nested under "results" key
    if (cmd->forProfiling) {
      meta = MRReply_MapElement(meta, "results");
    }

    // Extract total_results from metadata
    if (meta) {
      MRReply *totalReply = MRReply_MapElement(meta, "total_results");
      if (totalReply && MRReply_Type(totalReply) == MR_REPLY_INTEGER) {
        *out_total = MRReply_Integer(totalReply);
        return true;
      }
    }
  } else {
    // RESP2: [results, cursor] or [results, cursor, profile]
    MRReply *results = MRReply_ArrayElement(rep, 0);
    if (isRespSchemaReply(results)) results = MRReply_ArrayElement(results, 1);
    if (results && MRReply_Type(results) == MR_REPLY_ARRAY && MRReply_Length(results) > 0) {
      // First element is total_results
      MRReply *totalReply = MRReply_ArrayElement(results, 0);
      if (totalReply && MRReply_ToInteger(totalReply, out_total)) {
        return true;
      }
    }
  }

  return false;
}

bool ShardReply_ReportsOom(const MRCommand *cmd, MRReply *rep) {
  if (MRReply_Type(rep) == MR_REPLY_ERROR) {
    return QueryError_GetCodeFromMessage(MRReply_String(rep, NULL)) ==
           QUERY_ERROR_CODE_OUT_OF_MEMORY;
  }
  if (MRReply_Type(rep) == MR_REPLY_STRING || MRReply_Type(rep) == MR_REPLY_STATUS) {
    const char *str = MRReply_String(rep, NULL);
    return str && !strcmp(str, QUERY_WOOM_SHARD);
  }
  if (cmd->protocol != 3 || MRReply_Type(rep) != MR_REPLY_ARRAY) {
    return false;
  }
  MRReply *meta = MRReply_ArrayElement(rep, 0);
  if (meta && cmd->forProfiling && MRReply_Type(meta) == MR_REPLY_MAP) {
    meta = MRReply_MapElement(meta, "results");  // profile has an extra level
  }
  MRReply *warnings =
      meta && MRReply_Type(meta) == MR_REPLY_MAP ? MRReply_MapElement(meta, "warning") : NULL;
  const size_t len = warnings ? MRReply_Length(warnings) : 0;
  for (size_t i = 0; i < len; i++) {
    const char *str = MRReply_String(MRReply_ArrayElement(warnings, i), NULL);
    if (str && !strcmp(str, QUERY_WOOM_SHARD)) {
      return true;
    }
  }
  return false;
}

// Cursor callback for network responses.
// Handles DEL commands, error replies, reply structure assertions,
// cursor continuation, and reply fan-in to the channel.
void netCursorCallback(MRIteratorCallbackCtx *ctx, MRReply *rep) {
  MRCommand *cmd = MRIteratorCallback_GetCommand(ctx);

  // If the root command of this reply is a DEL command, we don't want to
  // propagate it up the chain to the client
  if (cmd->rootCommand == C_DEL) {
    // Discard the response, and return REDIS_OK
    MRIteratorCallback_Done(ctx, MRReply_Type(rep) == MR_REPLY_ERROR);
    MRReply_Free(rep);
    return;
  }

  // Check if an error returned from the shard
  if (MRReply_Type(rep) == MR_REPLY_ERROR) {
    const char* error = MRReply_String(rep, NULL);
    RedisModule_Log(RSDummyContext, "notice", "Coordinator got an error '%.*s' from a shard", GetRedisErrorCodeLength(error), error);
    RedisModule_Log(RSDummyContext, "verbose", "Shard error: %s", error);
    // Before the push, so a reader that pops this reply sees the count.
    if (ShardReply_ReportsOom(cmd, rep))
      MRIterator_CountShardOomReply(MRIteratorCallback_GetIterator(ctx));
    MRIteratorCallback_AddReply(ctx, rep); // to be picked up by getNextReply
    MRIteratorCallback_Done(ctx, 1);
    return;
  }

  // Normal reply from the shard.
  // In any case, the cursor id is the second element in the reply
  RS_ASSERT(MRReply_Type(MRReply_ArrayElement(rep, 1)) == MR_REPLY_INTEGER);
  long long cursorId = MRReply_Integer(MRReply_ArrayElement(rep, 1));

  // Assert that the reply is in the expected format.
#ifdef ENABLE_ASSERT
  if (cmd->protocol == 3) {
    // RESP3 reply structure:
    // [map, cursor] - map contains the results, cursor is the next cursor id
    RS_ASSERT(MRReply_Type(rep) == MR_REPLY_ARRAY);
    RS_ASSERT(MRReply_Length(rep) == 2);
    RS_ASSERT(MRReply_Type(MRReply_ArrayElement(rep, 0)) == MR_REPLY_MAP);
    RS_ASSERT(MRReply_Type(MRReply_ArrayElement(rep, 1)) == MR_REPLY_INTEGER);
    MRReply *map = MRReply_ArrayElement(rep, 0);
    MRReply *Results = MRReply_MapElement(map, "Results");

    if (cmd->forProfiling) {
      // If the command is for profiling, the map at index 0 contains 2 elements:
      // 1. "results" - the results of the command
      // 2. "Profile" - the profile reply, if this is the last reply from this shard
      // If this is the last reply from this shard, the profile reply should set, otherwise it should be NULL
      RS_ASSERT(Results != NULL); // Query reply, nested
      RS_ASSERT(MRReply_Type(Results) == MR_REPLY_MAP);
      RS_ASSERT(MRReply_MapElement(Results, "results") != NULL); // Actual reply results
      if (cursorId == CURSOR_EOF) {
        RS_ASSERT(MRReply_Length(map) == 4); // 2 elements in the map, key and value
        RS_ASSERT(MRReply_MapElement(map, "Profile") != NULL);
        RS_ASSERT(MRReply_Type(MRReply_MapElement(map, "Profile")) == MR_REPLY_MAP);
      } else {
        RS_ASSERT(MRReply_Length(map) == 2); // 1 element in the map, key and value
        RS_ASSERT(MRReply_MapElement(map, "Profile") == NULL); // No profile reply, as this is not the last reply from this shard
      }
    } else {
      // If the command is not for profiling, the map at index 0 is the query reply
      // and contains the results of the command, and additional metadata.
      RS_ASSERT(Results != NULL);
    }
  } else {
    // RESP2 reply structure:
    // [results, cursor] or [results, cursor, profile]
    // results is an array of results, cursor is the next cursor id, and profile is
    // an optional profile reply (if the command was for profiling).
    if (cmd->forProfiling) {
      // If the command is for profiling, the reply should contain 3 elements:
      // [results, cursor, profile]
      RS_ASSERT(MRReply_Length(rep) == 3);
      RS_ASSERT(MRReply_Type(MRReply_ArrayElement(rep, 0)) == MR_REPLY_ARRAY);
      RS_ASSERT(MRReply_Type(MRReply_ArrayElement(rep, 1)) == MR_REPLY_INTEGER);
      // If this is the last reply from this shard, the profile reply should be set, otherwise it should be NULL
      if (cursorId == CURSOR_EOF) {
        RS_ASSERT(MRReply_Type(MRReply_ArrayElement(rep, 2)) == MR_REPLY_ARRAY);
      } else {
        RS_ASSERT(MRReply_Type(MRReply_ArrayElement(rep, 2)) == MR_REPLY_NIL);
      }
    } else {
      // If the command is not for profiling, the reply should contain 2 elements:
      // [results, cursor]
      RS_ASSERT(MRReply_Length(rep) == 2);
      RS_ASSERT(MRReply_Type(MRReply_ArrayElement(rep, 0)) == MR_REPLY_ARRAY);
      RS_ASSERT(MRReply_Type(MRReply_ArrayElement(rep, 1)) == MR_REPLY_INTEGER);
    }
  }
#endif // Reply structure assertions

  // Check if the shard returned a timeout warning (for profiling commands with RESP3)
  bool shardTimedOut = false;
  if (cmd->forProfiling && cmd->protocol == 3) {
    RS_LOG_ASSERT(!cmd->forCursor, "Profiling is not supported on a cursor command");
    MRReply *meta = MRReply_ArrayElement(rep, 0);
    meta = MRReply_MapElement(meta, "results");  // profile has an extra level

    // Check if we got timeout
    MRReply *warning = MRReply_MapElement(meta, "warning");
    // Iterate over all warnings in the array and check for timeout
    for (size_t i = 0; i < MRReply_Length(warning); i++) {
      const char *warning_str = MRReply_String(MRReply_ArrayElement(warning, i), NULL);
      if (!strcmp(warning_str, QueryWarning_Strwarning(QUERY_WARNING_CODE_TIMED_OUT))) {
        // When a shard returns timeout on RETURN policy, the profile is not returned.
        // We capture this locally and pass it to getCursorCommand to avoid a race
        // condition with the coordinator thread that might reset the shared timedOut flag.
        shardTimedOut = true;
      }
    }
  }

  // Without a cursor every reply is resent at once, so replies pile up in the channel while the
  // reader is slower than the shards: read memory once per reply, and on pressure stop resending.
  // This reply is kept; the reader stops its request.
  MRIteratorCtx *itCtx = MRIteratorCallback_GetCtx(ctx);
  if (cursorId != CURSOR_EOF && !cmd->forCursor && !cmd->forProfiling &&
      MRIteratorCallback_HasMemoryCheckpoint(ctx) && !MRIteratorCallback_GetTimedOut(itCtx) &&
      !MRIterator_IsMemoryStopped(MRIteratorCallback_GetIterator(ctx))) {
#ifdef ENABLE_ASSERT
    SyncPoint_Wait(SYNC_POINT_BEFORE_CURSOR_RESEND_CHECKPOINT);
#endif
    if (QueryMemory_CheckpointExact(NULL)) {
      MRIteratorCallback_SetMemoryStopped(ctx);
    }
  }

  // Before the push, as for an error reply.
  if (ShardReply_ReportsOom(cmd, rep)) MRIterator_CountShardOomReply(MRIteratorCallback_GetIterator(ctx));
  // Push the reply down the chain, to be picked up by getNextReply
  MRIteratorCallback_AddReply(ctx, rep); // take ownership of the reply

  // rewrite and resend the cursor command if needed
  // should only be determined based on the cursor and not on the set of results we get
  if (!getCursorCommand(
          cursorId, cmd, MRIteratorCallback_GetCtx(ctx),
          shardTimedOut || MRIterator_IsMemoryStopped(MRIteratorCallback_GetIterator(ctx)))) {
    MRIteratorCallback_Done(ctx, 0);
  } else if (cmd->forCursor) {
    MRIteratorCallback_ProcessDone(ctx);
  } else if (MRIteratorCallback_ResendCommand(ctx) == REDIS_ERR) {
    MRIteratorCallback_Done(ctx, 1);
  }
}

// Get cursor command using a cursor id and an existing aggregate command
// Returns true if the cursor is not done (i.e., not depleted)
static bool getCursorCommand(long long cursorId, MRCommand *cmd, MRIteratorCtx *ctx,
                             bool stopRead) {
  if (cursorId == CURSOR_EOF) {
    // Cursor was set to 0, end of reply chain. cmd->depleted will be set in `MRIteratorCallback_Done`.
    return false;
  }

  RS_LOG_ASSERT(cmd->num >= 2, "Invalid command?!");

  // Delete instead of read when the coordinator timed out, or the caller saw a shard timeout or a
  // memory stop (`stopRead`)
  bool timedout = MRIteratorCallback_GetTimedOut(ctx) || stopRead;

  if (cmd->rootCommand == C_AGG) {
    char buf[24]; // enough digits for a long long
    int bufLen = snprintf(buf, sizeof(buf), "%lld", cursorId);
    // AGGREGATE commands has the index name at position 1
    size_t idxLen;
    const char *idx = MRCommand_ArgStringPtrLen(cmd, 1, &idxLen);
    const char *subcommand;
    size_t subcommandLen;
    MRRootCommand root;
    // If we timed out and not in cursor mode, we want to send the shard a DEL
    // command instead of a READ command (here we know it has more results)
    if (timedout && cmd->forProfiling) {
      // Internally we delete the cursor
      subcommand = "PROFILE";
      subcommandLen = sizeof("PROFILE") - 1;
      root = C_PROFILE;
    } else if (timedout && !cmd->forCursor) {
      subcommand = "DEL";
      subcommandLen = sizeof("DEL") - 1;
      root = C_DEL;
    } else {
      subcommand = "READ";
      subcommandLen = sizeof("READ") - 1;
      root = C_READ;
    }
    const char *argv[4] = {"_FT.CURSOR", subcommand, idx, buf};
    const size_t lens[4] = {sizeof("_FT.CURSOR") - 1, subcommandLen, idxLen, (size_t)bufLen};
    MRCommand newCmd = MR_NewCommandArgvLen(4, argv, lens);
    newCmd.rootCommand = root;

    newCmd.targetShard = cmd->targetShard;
    cmd->targetShard = NULL; // transfer ownership
    newCmd.protocol = cmd->protocol;
    newCmd.forCursor = cmd->forCursor;
    newCmd.forProfiling = cmd->forProfiling;
    MRCommand_Free(cmd);
    *cmd = newCmd;

  } else {
    // The previous command was a _FT.CURSOR READ command, so we may not need to change anything.
    RS_LOG_ASSERT(cmd->rootCommand == C_READ, "calling `getCursorCommand` after a DEL command");
    RS_ASSERT(cmd->num == 4);
    RS_ASSERT(STR_EQ(cmd->strs[0], cmd->lens[0], "_FT.CURSOR"));
    RS_ASSERT(STR_EQ(cmd->strs[1], cmd->lens[1], "READ"));
    RS_ASSERT(atoll(cmd->strs[3]) == cursorId);

    if (timedout) {
      // If we timed out and it's a profile command, we want to get the profile data
      if (cmd->forProfiling) {
        RS_LOG_ASSERT(!cmd->forCursor, "profile is not supported on a cursor command");
        MRCommand_ReplaceArg(cmd, 1, "PROFILE", sizeof("PROFILE") - 1);
        cmd->rootCommand = C_PROFILE;
      } else if (!cmd->forCursor) {
        // If we timed out and not in cursor mode, we want to send the shard a DEL
        // command instead of a READ command (here we know it has more results)
        MRCommand_ReplaceArg(cmd, 1, "DEL", 3);
        cmd->rootCommand = C_DEL;
      }
    }
  }

  return true;
}

IndexSpecCache *Coord_LookupIndexDefinition(const char *indexName) {
  HiddenString *name = NewHiddenString(indexName, strlen(indexName), false);
  IndexSpecCache *definition = Indexes_GetDefinition(name);
  HiddenString_Free(name, false);
  return definition;
}

StrongRef Coord_LookupMatchingLocalIndex(const char *indexName, const IndexSpecCache *definition) {
  IndexLoadOptions options = {
      .nameC = indexName,
      .flags = INDEXSPEC_LOAD_NOCOUNTERINC | INDEXSPEC_LOAD_NOTIMERUPDATE,
  };
  StrongRef spec_ref = Indexes_LoadIndexSpecUnsafeEx(&options);
  IndexSpec *local = StrongRef_Get(spec_ref);
  if (!local || local->spcache != definition) {
    return INVALID_STRONG_REF;
  }
  // Preserve the temporary index's foreground refresh before waiting for fan-out.
  if (local->flags & Index_Temporary) {
    options.flags &= ~INDEXSPEC_LOAD_NOTIMERUPDATE;
    IndexSpec_OnAcquire(spec_ref, &options);
  }
  return spec_ref;
}

bool Coord_CannotBlock(RedisModuleCtx *ctx) {
  return RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_DENY_BLOCKING;
}

int Coord_ReplyBlockDeny(RedisModuleCtx *ctx, const RedisModuleString *cmd) {
  return RMUtil_ReplyWithErrorFmt(ctx, "Cannot perform `%s`: Cannot block", RedisModule_StringPtrLen(cmd, NULL));
}

const char *Coord_DebugPolicyError(bool isDebug) {
  if (isDebug && RSGlobalConfig.timeoutConfigParams.timeoutPolicy != TimeoutPolicy_Return) {
    return "_FT.DEBUG for Coordinator is only supported with ON_TIMEOUT RETURN";
  }
  return NULL;
}

// Initialize query timeout from command args or global config.
// Always assigns a non-negative timeout value to *timeout.
// The value is also silently capped to search-_max-foreground-timeout-limit when the limit is
// active. If wasCapped is provided, it records that decision so callers which seed request parsing
// with the effective value can still surface the MAX_TIMEOUT_CAPPED warning.
int Coord_InitQueryTimeout(size_t *timeout, bool *wasCapped, RedisModuleString **argv, int argc,
                           QueryError *status) {
  RS_ASSERT(timeout != NULL);

  *timeout = RSGlobalConfig.timeoutConfigParams.queryTimeoutMS;
  if (wasCapped) {
    *wasCapped = false;
  }

  int timeoutArgIdx = RMUtil_ArgIndex("TIMEOUT", argv, argc);
  if (timeoutArgIdx >= 0) {
    timeoutArgIdx++;
    ArgsCursor ac;
    ArgsCursor_InitRString(&ac, argv + timeoutArgIdx, argc - timeoutArgIdx);
    // parseTimeout validates non-negative timeout and returns error if no argument is provided
    if (parseTimeout(timeout, &ac, status) != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }
  }
  long long capped = (*timeout > (size_t)LLONG_MAX) ? LLONG_MAX : (long long)*timeout;
  bool didCap = RSConfig_CapQueryTimeoutToForegroundLimit(&capped);
  *timeout = (size_t)capped;
  if (didCap && wasCapped) {
    *wasCapped = true;
  }
  return REDISMODULE_OK;
}
