/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include "command_info/command_info.h"
#include "indexes.h"
#include "module.h"

#define RM_TRY_F(f, ...)                                                       \
  if (f(__VA_ARGS__) == REDISMODULE_ERR) {                                     \
    RedisModule_Log(ctx, "warning", "Could not run " #f "(" #__VA_ARGS__ ")"); \
    return REDISMODULE_ERR;                                                    \
  } else {                                                                     \
    RedisModule_Log(ctx, "verbose", "Successfully executed " #f);              \
  }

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

typedef struct {
  int firstkey, lastkey, keystep;
} CommandKeys;

typedef enum {
  NONE,
  SET_COMMAND_INFO,
  SUBSCRIBE_SUBCOMMANDS
} SelectedCallbackType;

typedef int (*SetCommandInfo)(RedisModuleCommand *);
typedef int (*SubscribeSubCommands)(RedisModuleCtx *, RedisModuleCommand *);

typedef union {
  void *ptr;
  SetCommandInfo setCommandInfo;
  SubscribeSubCommands subscribeSubCommands;
} MutuallyExclusiveCommandCallbacks;

typedef struct {
  const char *name;
  const char *flags;
  // if false, the command will not be registered as a module command
  bool shouldRegister;
  const char *aclCategories;
  RedisModuleCmdFunc handler;
  MutuallyExclusiveCommandCallbacks callback;
  SelectedCallbackType selectedCallbackType;
  CommandKeys position;
  // if true, the command will be registered as an internal command
  bool internal;
} SearchCommand;

typedef struct {
  const char *name;
  const char *fullName;
  const char *flags;
  RedisModuleCmdFunc handler;
  SetCommandInfo setCommandInfo;
  CommandKeys position;
} SubCommand;

#define CONFIG_SUBCOMMANDS(command_, func_, readonly_)                                                                                                                           \
  SubCommand subcommands[] = {                                                                                                                                      \
    {.name = "GET", .fullName = command_ "|GET", .flags = readonly_, .handler = func_, .setCommandInfo = SetFtConfigGetInfo, .position = {0, 0, 0}},    \
    {.name = "SET", .fullName = command_ "|SET", .flags = "write", .handler = func_, .setCommandInfo = SetFtConfigSetInfo, .position = {0, 0, 0}},       \
    {.name = "HELP", .fullName = command_ "|HELP", .flags = readonly_, .handler = func_, .setCommandInfo = SetFtConfigHelpInfo, .position = {0, 0, 0}}, \
  }

#define DEFINE_COMMAND_KEYS(firstkey_, lastkey_, keystep_) \
  (CommandKeys){.firstkey = firstkey_, .lastkey = lastkey_, .keystep = keystep_}

#define DEFINE_COMMAND(name_, func_, flags_, callback_, callback_type_, acl_, register_condition_, keys_, internal_) \
  { .name = name_, .flags = flags_, .shouldRegister = register_condition_,                                \
    .aclCategories = acl_, .handler = func_, .callback.ptr = callback_,                                   \
    .selectedCallbackType = callback_type_,                                                               \
    .position = keys_, .internal = internal_ }

bool ACLUserMayAccessPrefixes(RedisModuleCtx *ctx, HiddenUnicodeString *const *prefixes,
                             size_t numPrefixes);
bool ACLUserMayAccessIndex(RedisModuleCtx *ctx, IndexSpec *sp);
bool ACLUserMayAccessDefinition(RedisModuleCtx *ctx, const IndexSpecCache *definition);

// Resolve under the GIL. The returned definition is owned. The local spec and optional
// coordinator-only entry are borrowed while the GIL is held.
IndexSpecCache *lookupIndexDefinitionAndLocal(const char *indexName, SearchRoles roles,
                                              StrongRef *localSpec, IndexDefEntry **entry);
void refreshTemporaryIndex(StrongRef spec_ref);

static inline bool cannotBlockCtx(RedisModuleCtx *ctx) {
  return RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_DENY_BLOCKING;
}

int ReplyBlockDeny(RedisModuleCtx *ctx, const RedisModuleString *cmd);
int initQueryTimeout(size_t *timeout, bool *wasCapped, RedisModuleString **argv, int argc,
                     QueryError *status);

int ConfigCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int SetDontCacheInfo(RedisModuleCommand *cmd);
int CreateSubCommands(RedisModuleCtx *ctx, RedisModuleCommand *command,
                      const SubCommand *subcommands, size_t count);
int CreateSearchCommand(RedisModuleCtx *ctx, const SearchCommand *details);
int CreateSearchCommands(RedisModuleCtx *ctx, const SearchCommand *commands, size_t count);
RedisModuleCmdFunc DiskDisabledCmd(RedisModuleCmdFunc handler);
