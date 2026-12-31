/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "module_utils.h"

#include <errno.h>
#include <limits.h>

#include "aggregate/aggregate.h"
#include "commands.h"
#include "config.h"
#include "obfuscation/hidden.h"
#include "obfuscation/hidden_unicode.h"
#include "query_memory.h"
#include "reply.h"
#include "rmalloc.h"
#include "rmutil/args.h"
#include "rmutil/util.h"
#include "rules.h"
#include "search_disk.h"
#include "spec.h"
#include "util/arr/arr.h"
#include "util/redis_mem_info.h"

extern size_t NumShards;

bool RS_IsEnterpriseServer(void) {
  return isEnterprise;
}

size_t GetNumShards_UnSafe() {
  return NumShards;
}

// Returns true if the current context has permission to execute debug commands
// See redis docs regarding `enable-debug-command` for more information
// Falls back to true when the redis version is below the one we started
// supporting this feature
bool debugCommandsEnabled(RedisModuleCtx *ctx) {
  int flags = RedisModule_GetContextFlags(ctx);
  int allFlags = RedisModule_GetContextFlagsAll();
  return (!(allFlags & REDISMODULE_CTX_FLAGS_DEBUG_ENABLED)) || (flags & REDISMODULE_CTX_FLAGS_DEBUG_ENABLED);
}

bool ACLUserMayAccessPrefixes(RedisModuleCtx *ctx,
                                    HiddenUnicodeString *const *prefixes, size_t numPrefixes) {
  if (RedisModule_ACLCheckKeyPrefixPermissions == NULL) {
    // API not supported -> allow access (ACL will not be enforced).
    return true;
  }
  RedisModuleString *user_name = RedisModule_GetCurrentUserName(ctx);

  if (!user_name) {
    // In Redis, the "master" client (such as replication or internal server
    // operations) may not have an associated user, and
    // RedisModule_GetCurrentUserName will return NULL in such cases.
    // We thus allow full access to the super-user.
    return true;
  }

  RedisModuleUser *user = RedisModule_GetModuleUserFromUserName(user_name);

  if (!user) {
    RedisModule_Log(ctx, "warning", "No user found for current client");
    RedisModule_FreeString(ctx, user_name);
    return false;
  }

  bool ret = true;
  RedisModuleString *prefix;
  for (size_t i = 0; i < numPrefixes; i++) {
    prefix = HiddenUnicodeString_CreateRedisModuleString(prefixes[i], ctx);
    if (RedisModule_ACLCheckKeyPrefixPermissions(user, prefix, REDISMODULE_CMD_KEY_ACCESS) != REDISMODULE_OK) {
      ret = false;
      RedisModule_FreeString(ctx, prefix);
      break;
    }
    RedisModule_FreeString(ctx, prefix);
  }

  RedisModule_FreeModuleUser(user);
  RedisModule_FreeString(ctx, user_name);
  return ret;
}

bool ACLUserMayAccessIndex(RedisModuleCtx *ctx, IndexSpec *sp) {
  return ACLUserMayAccessPrefixes(ctx, sp->rule->prefixes, array_len(sp->rule->prefixes));
}

// OOM check with heuristics
// TODO: add heuristics
// Assumes the GIL is held by the caller
static inline bool estimateOOM(void) {
  const float forcedRatio = QueryMemory_GetForcedRatio();
  if (forcedRatio >= 0) {
    return QueryMemory_RatioIsOom(forcedRatio);
  }
  // Queries build their results in RAM, and this is the ratio the in-query checkpoints read.
  return QueryMemory_RatioIsOom(RedisMemory_GetUsedMemoryRatioEstimate());
}

// OOM guardrail for queries function
// Such as DistSearchCommand/DistAggregateCommand and hybridCommandHandler
// Assumes the GIL is held by the caller
// Returns true if the query should be aborted due to OOM
bool QueryMemoryGuard(RedisModuleCtx *ctx) {
  // Check OOM if OOM policy is not ignore
  if (RSGlobalConfig.requestConfigParams.oomPolicy != OomPolicy_Ignore) {
    // No need to hold the GIL since we are not in a background thread
    return estimateOOM();
  }
  return false;
}

int QueryMemoryGuardFailure_WithReply(RedisModuleCtx *ctx) {
  RedisModule_Log(ctx, "notice", "Not enough memory available to execute the query");
  return RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_OUT_OF_MEMORY));
}

static SearchRoles searchRoles;

void ModuleUtils_SetSearchRoles(SearchRoles roles) {
  searchRoles = roles;
}

// Resolve under the GIL. The definition is retained and the local spec reference is borrowed.
IndexSpecCache *lookupIndexDefinitionAndLocal(const char *indexName, StrongRef *localSpec) {
  if (searchRoles & IndexShardRole) {
    IndexLoadOptions options = {
        .nameC = indexName,
        .flags = INDEXSPEC_LOAD_NOCOUNTERINC | INDEXSPEC_LOAD_NOTIMERUPDATE,
    };
    *localSpec = Indexes_LoadIndexSpecUnsafeEx(&options);
    const IndexSpec *spec = StrongRef_Get(*localSpec);
    return spec && spec->spcache ? IndexSpec_GetSpecCache(spec) : NULL;
  }

  *localSpec = INVALID_STRONG_REF;
  HiddenString *name = NewHiddenString(indexName, strlen(indexName), false);
  IndexSpecCache *definition = Indexes_GetDefinition(name);
  HiddenString_Free(name, false);
  return definition;
}

void refreshTemporaryIndex(StrongRef spec_ref) {
  const IndexSpec *spec = StrongRef_Get(spec_ref);
  if (spec && (spec->flags & Index_Temporary)) {
    IndexLoadOptions options = {.flags = INDEXSPEC_LOAD_NOCOUNTERINC};
    IndexSpec_OnAcquire(spec_ref, &options);
  }
}

bool ACLUserMayAccessDefinition(RedisModuleCtx *ctx, const IndexSpecCache *definition) {
  size_t count;
  HiddenUnicodeString *const *prefixes = IndexDefinition_GetPrefixes(definition, &count);
  return ACLUserMayAccessPrefixes(ctx, prefixes, count);
}

int ReplyBlockDeny(RedisModuleCtx *ctx, const RedisModuleString *cmd) {
  return RMUtil_ReplyWithErrorFmt(ctx, "Cannot perform `%s`: Cannot block", RedisModule_StringPtrLen(cmd, NULL));
}

// Initialize query timeout from command args or global config.
// Always assigns a non-negative timeout value to *timeout.
// The value is also silently capped to search-_max-foreground-timeout-limit when the limit is
// active. If wasCapped is provided, it records that decision so callers which seed request parsing
// with the effective value can still surface the MAX_TIMEOUT_CAPPED warning.
int initQueryTimeout(size_t *timeout, bool *wasCapped, RedisModuleString **argv, int argc,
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

int ConfigCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  // Not bound to a specific index, so...
  QueryError status = QueryError_Default();

  // CONFIG <GET|SET> <NAME> [value]
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }

  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;

  const char *action = RedisModule_StringPtrLen(argv[1], NULL);
  const char *name = RedisModule_StringPtrLen(argv[2], NULL);
  if (!strcasecmp(action, "GET")) {
    LogWarningDeprecatedFTConfig(ctx, "GET", name);
    RSConfig_DumpProto(&RSGlobalConfig, &RSGlobalConfigOptions, name, reply, false);
  } else if (!strcasecmp(action, "HELP")) {
    RSConfig_DumpProto(&RSGlobalConfig, &RSGlobalConfigOptions, name, reply, true);
  } else if (!strcasecmp(action, "SET")) {
    LogWarningDeprecatedFTConfig(ctx, "SET", name);
    size_t offset = 3;  // Might be == argc. SetOption deals with it.
    int rc = RSConfig_SetOption(&RSGlobalConfig, &RSGlobalConfigOptions, name, argv, argc,
                                &offset, &status);
    if (rc == REDISMODULE_ERR) {
      RedisModule_Reply_QueryError(reply, &status);
      QueryError_ClearError(&status);
      RedisModule_EndReply(reply);
      return REDISMODULE_OK;
    }
    if (offset != argc) {
      RedisModule_Reply_SimpleString(reply, "EXCESSARGS");
    } else {
      RedisModule_Log(ctx, "notice", "Successfully changed configuration for `%s`", name);
      RedisModule_Reply_SimpleString(reply, "OK");
    }
  } else {
    RedisModule_Reply_SimpleString(reply, "No such configuration action");
  }

  RedisModule_EndReply(reply);
  return REDISMODULE_OK;
}

int SetDontCacheInfo(RedisModuleCommand *cmd) {
  const RedisModuleCommandInfo info = {
    .version = REDISMODULE_COMMAND_INFO_VERSION,
    .tips = "dont_cache",
  };
  return RedisModule_SetCommandInfo(cmd, &info);
}

int CreateSubCommands(RedisModuleCtx* ctx, RedisModuleCommand *command, const SubCommand* subcommands, size_t count) {
  for (size_t i = 0; i < count; i++) {
    const SubCommand* subcommand = &subcommands[i];
    if (RedisModule_CreateSubcommand(command, subcommand->name, subcommand->handler, subcommand->flags, subcommand->position.firstkey, subcommand->position.lastkey, subcommand->position.keystep) == REDISMODULE_ERR) {
      RedisModule_Log(ctx, "warning", "Could not create subcommand %s, flags: %s", subcommand->fullName, subcommand->flags); \
      return REDISMODULE_ERR;
    }
    RedisModuleCommand *subCommand = RedisModule_GetCommand(ctx, subcommand->fullName);
    if (!subCommand) {
      RedisModule_Log(ctx, "warning", "Could not find subcommand %s", subcommand->fullName);
      return REDISMODULE_ERR;
    }
    if (subcommand->setCommandInfo && subcommand->setCommandInfo(subCommand) != REDISMODULE_OK) {
      RedisModule_Log(ctx, "warning", "Could not set command info for subcommand %s", subcommand->fullName);
      return REDISMODULE_ERR;
    }
  }
  return REDISMODULE_OK;
}

// Creates a command and registers it to its corresponding ACL categories
// Also sets the command info if setCommandInfo is not NULL
static RedisModuleCommand *CreateCommandWithAcl(RedisModuleCtx *ctx, const char *name, RedisModuleCmdFunc handler,
                                                const char *flags, CommandKeys position, const char *aclCategories, bool internalCommand) {
  char *categories = NULL;
  char *internalFlags = NULL;
  RedisModuleCommand *command = NULL;
  if (internalCommand) {
    // Do not register to ANY ACL command category
    categories = "";
    // We don't want the user running internal commands. For that, we mark the
    // command internal without a proxy, or exclude it from the proxy otherwise.
    if (RS_UsesProxyCoordination()) {
        rm_asprintf(&internalFlags, "%s %s", flags, CMD_PROXY_FILTERED);
    } else {
        rm_asprintf(&internalFlags, "%s %s", flags, CMD_INTERNAL);
    }
  } else {
    // Flags are not enhanced.
    internalFlags = (char *)flags;
    // Register non-internal commands to the `search` ACL category.
    rm_asprintf(&categories, strcmp(aclCategories, "") != 0 ? "%s %s" : "%.0s%s", aclCategories, SEARCH_ACL_CATEGORY);
  }

  if (RedisModule_CreateCommand(ctx, name, handler, internalFlags, position.firstkey, position.lastkey, position.keystep) == REDISMODULE_ERR) {
    RedisModule_Log(ctx, "warning", "Could not create command: %s", name);
    goto cleanup;
  }

  command = RedisModule_GetCommand(ctx, name);
  if (!command) {
    RedisModule_Log(ctx, "warning", "Could not find command: %s", name);
    goto cleanup;
  }

  if (RedisModule_SetCommandACLCategories(command, categories) == REDISMODULE_ERR) {
    RedisModule_Log(ctx, "warning", "Failed to set ACL categories for command: %s. Got error code: %d", name, errno);
    command = NULL;
  }

cleanup:
  // Free allocated memory for categories (only if not internal command)
  if (!internalCommand) {
    rm_free(categories);
  } else if (internalFlags) {
    rm_free(internalFlags);
  }

  return command;
}

int CreateSearchCommand(RedisModuleCtx *ctx, const SearchCommand *details) {
  RedisModule_Log(ctx, "verbose", "Command %s, flags: %s, register: %d", details->name, details->flags, (int)details->shouldRegister);
  if (!details->shouldRegister) {
    return REDISMODULE_OK;
  }

  RedisModuleCommand *cmd = CreateCommandWithAcl(ctx, details->name, details->handler, details->flags, details->position, details->aclCategories, details->internal);
  if (!cmd) {
    return REDISMODULE_ERR;
  }
  switch(details->selectedCallbackType) {
    case SET_COMMAND_INFO:
        if (details->callback.setCommandInfo(cmd) != REDISMODULE_OK) {
            RedisModule_Log(ctx, "warning", "Could not set command info for command %s", details->name);
            return REDISMODULE_ERR;
        }
        break;
    case SUBSCRIBE_SUBCOMMANDS:
        if (details->callback.subscribeSubCommands(ctx, cmd) != REDISMODULE_OK) {
            RedisModule_Log(ctx, "warning", "Could not subscribe subcommands for command %s", details->name);
            return REDISMODULE_ERR;
        }
        break;
    case NONE:
      RS_LOG_ASSERT_FMT(!details->callback.ptr, "Command registration callback was specified but the type of callback was not set for: %s", details->name);
      break;
  }
  return REDISMODULE_OK;
}

static int DiskDisabledCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argc);
  const char *command = RedisModule_StringPtrLen(argv[0], NULL);
  return RedisModule_ReplyWithErrorFormat(ctx, "%s is not supported in Redis Flex", command);
}

RedisModuleCmdFunc DiskDisabledCmd(RedisModuleCmdFunc f) {
  if (SearchDisk_IsEnabledForValidation()) {
    return &DiskDisabledCommandHandler;
  }
  return f;
}

int CreateSearchCommands(RedisModuleCtx *ctx, const SearchCommand *commands, size_t count) {
  for (size_t i = 0; i < count; i++) {
    const SearchCommand *command = &commands[i];
    if (CreateSearchCommand(ctx, command) != REDISMODULE_OK) {
      RedisModule_Log(ctx, "warning", "Could not create search command %s", command->name);
      return REDISMODULE_ERR;
    }
  }
  return REDISMODULE_OK;
}
