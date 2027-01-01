/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include <limits.h>
#include <stdio.h>
#include <string.h>
#include <sys/param.h>
#include <errno.h>
#include <math.h>
#include <pthread.h>
#include <stddef.h>
#include <stdlib.h>
#include <strings.h>

#include "commands.h"
#include "command_info/command_info.h"
#include "document.h"
#include "doc_id_meta.h"
#include "query.h"
#include "redis_index.h"
#include "redismodule.h"
#include "rmutil/strings.h"
#include "rmutil/util.h"
#include "spec.h"
#include "slot_cleanup.h"
#include "indexes.h"
#include "indexes_scan.h"
#include "util/workers.h"
#include "util/references.h"
#include "config.h"
#include "aggregate/aggregate.h"
#include "aggregate/aggregate_debug.h"
#include "aggregate/reply_empty.h"
#include "resp3.h"
#include "rmalloc.h"
#include "cursor.h"
#include "debug_commands.h"
#include "dictionary.h"
#include "suggest.h"
#include "alias.h"
#include "module.h"
#include "index_shard_module.h"
#include "module_utils.h"
#include "coord_module.h"
#include "query_memory.h"
#include "info/info_command.h"
#include "query_error_ffi.h"
#include "coord/rmr/rmr.h"
#include "coord/cluster_spell_check.h"
#include "coord/config.h"
#include "coord/dist_aggregate.h"
#include "coord/dist_search.h"
#include "coord/dist_utils.h"
#include "coord/hybrid/dist_hybrid.h"
#include "coord/debug_commands.h"
#include "uv.h"
#include "info/global_stats.h"
#include "hybrid/hybrid_debug.h"
#include "hybrid/hybrid_exec.h"
#include "info/info_redis/block_client.h"
#include "info/info_redis/threads/current_thread.h"
#include "info/info_redis/threads/main_thread.h"
#include "search_disk.h"
#include "search_disk_utils.h"
#include "gc/disk_gc.h"
#include "rs_wall_clock.h"
#include "module_init_ffi.h"
#include "asm_state_machine.h"
#include "vecsim/vec_sim_common.h"
#include "aggregate/functions/function.h"
#include "concurrent_ctx.h"
#include "doc_table.h"
#include "extension.h"
#include "field_spec.h"
#include "gc/gc.h"
#include "util/strconv.h"
#include "hiredis/alloc.h"
#include "indexes_scanner.h"
#include "info/index_error.h"
#include "obfuscation/hidden.h"
#include "param.h"
#include "query_flags.h"
#include "query_internal.h"
#include "query_node.h"
#include "query_param.h"
#include "query_types.h"
#include "rmutil/rm_assert.h"
#include "rules.h"
#include "search_ctx.h"
#include "search_options.h"
#include "slots_tracker_ffi.h"
#include "spell_check.h"
#include "stopwords.h"
#include "trie/levenshtein.h"
#include "trie/trie.h"
#include "util/arr/arr.h"
#include "util/dict/dict.h"
#include "util/heap.h"
#include "util/khash.h"
#include "util/mempool/mempool.h"
#include "vector_index.h"
#include "version.h"

extern RSConfig RSGlobalConfig;

extern RedisModuleCtx *RSDummyContext;

// This map is used to track the number of queries that are using a specific version of the key space. This is needed to
// determine when it's safe to trim slots after a migration is complete.
khash_t(query_key_space_version_tracker) *query_key_space_version_map = NULL;
uint32_t key_space_version = INVALID_KEYSPACE_VERSION;
pthread_mutex_t query_version_tracker_mutex;
#if ASM_SANITIZER_ENABLED
arrayof(int*) asm_sanitizer_allocs;
#endif

// Dedicated pool for RPSafeDepleter jobs, so they never contend with the
// `_workers_thpool` queue — e.g. submitting a job after `WORKERS` was set to 0.
redisearch_thpool_t *depleterPool = NULL;

// Number of shards in the cluster. Hint we can read and modify from the main thread
size_t NumShards = 0;

static SearchRoles searchRoles;

// Strings returned by CONFIG GET functions
RedisModuleString *config_ext_load = NULL;
RedisModuleString *config_friso_ini = NULL;
RedisModuleString *config_default_scorer = NULL;

int SpellCheckCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {

#define DICT_INITIAL_SIZE 5
#define DEFAULT_LEV_DISTANCE 1

  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }

  int argvOffset = 3;
  unsigned int dialect = RSGlobalConfig.requestConfigParams.dialectVersion;
  int dialectArgIndex = RMUtil_ArgExists("DIALECT", argv, argc, argvOffset);
  if(dialectArgIndex > 0) {
    dialectArgIndex++;
    ArgsCursor ac;
    ArgsCursor_InitRString(&ac, argv+dialectArgIndex, argc-dialectArgIndex);
    QueryError status = QueryError_Default();
    if(parseDialect(&dialect, &ac, &status) != REDISMODULE_OK) {
      RedisModule_ReplyWithError(ctx, QueryError_GetUserError(&status));
      QueryError_ClearError(&status);
      return REDISMODULE_OK;
    }
  }

  RedisSearchCtx *sctx =
      NewSearchCtxCEx(ctx, RedisModule_StringPtrLen(argv[1], NULL), true, INDEXSPEC_LOAD_QUERY);
  if (sctx == NULL) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  CurrentThread_SetIndexSpec(sctx->spec->own_ref);
  QueryError status = QueryError_Default();
  size_t len = 0;
  const char *rawQuery = RedisModule_StringPtrLen(argv[2], &len);
  const char **includeDict = NULL, **excludeDict = NULL;
  RSSearchOptions opts = {0};
  QueryAST qast = {0};
  int distanceArgPos = 0;
  long long distance = DEFAULT_LEV_DISTANCE;
  int termsArgPos = argvOffset;
  bool fullScoreInfo = false;
  SpellCheckCtx scCtx;

  // Parse PARAMS if present
  int paramsArgIndex = RMUtil_ArgExists("PARAMS", argv, argc, argvOffset);
  if (paramsArgIndex > 0) {
    ArgsCursor ac;
    ArgsCursor_InitRString(&ac, argv + paramsArgIndex + 1, argc - paramsArgIndex - 1);
    if (parseParams(&opts.params, &ac, &status) != REDISMODULE_OK) {
      RedisModule_ReplyWithError(ctx, QueryError_GetUserError(&status));
      goto end;
    }
  }

  if (QAST_Parse(&qast, sctx, &opts, rawQuery, len, dialect, &status) != REDISMODULE_OK) {
    RedisModule_ReplyWithError(ctx, QueryError_GetUserError(&status));
    goto end;
  }

  // Evaluate parameters in the parsed query AST
  if (QAST_EvalParams(&qast, &opts, dialect, &status) != REDISMODULE_OK) {
    RedisModule_ReplyWithError(ctx, QueryError_GetUserError(&status));
    goto end;
  }

  // Terms shorter than MINPREFIX are rejected up front, before any reply is started.
  if (SpellCheck_ValidateTermLengths(&qast, RSGlobalConfig.iteratorsConfigParams.minTermPrefix,
                                     &status) != REDISMODULE_OK) {
    RedisModule_ReplyWithError(ctx, QueryError_GetUserError(&status));
    goto end;
  }

  includeDict = array_new(const char *, DICT_INITIAL_SIZE);
  excludeDict = array_new(const char *, DICT_INITIAL_SIZE);

  if ((distanceArgPos = RMUtil_ArgExists("DISTANCE", argv, argc, argvOffset))) {
    if (distanceArgPos + 1 >= argc) {
      RedisModule_ReplyWithError(ctx, "DISTANCE arg is given but no DISTANCE comes after");
      goto end;
    }
    if (RedisModule_StringToLongLong(argv[distanceArgPos + 1], &distance) != REDISMODULE_OK ||
        distance < 1 || distance > MAX_LEV_DISTANCE) {
      RedisModule_ReplyWithError(
          ctx, "bad distance given, distance must be a natural number between 1 to " STRINGIFY(
                   MAX_LEV_DISTANCE));
      goto end;
    }
  }  // LCOV_EXCL_LINE

  while ((termsArgPos = RMUtil_ArgExists("TERMS", argv, argc, termsArgPos))) {
    if (termsArgPos + 2 >= argc) {
      RedisModule_ReplyWithError(ctx, "TERM arg is given but no TERM params comes after");
      goto end;
    }
    const char *operation = RedisModule_StringPtrLen(argv[termsArgPos + 1], NULL);
    const char *dictName = RedisModule_StringPtrLen(argv[termsArgPos + 2], NULL);
    if (strcasecmp(operation, "INCLUDE") == 0) {
      array_append(includeDict, (char *)dictName);
    } else if (strcasecmp(operation, "EXCLUDE") == 0) {
      array_append(excludeDict, (char *)dictName);
    } else {
      RedisModule_ReplyWithError(ctx, "bad format, exclude/include operation was not given");
      goto end;
    }
    ++termsArgPos;
  }

  SET_DIALECT(sctx->spec->used_dialects, dialect);
  SET_DIALECT(RSGlobalStats.totalStats.used_dialects, dialect);

  if (RMUtil_ArgExists("FULLSCOREINFO", argv, argc, argvOffset)) {
    fullScoreInfo = true;
  }

  scCtx = (SpellCheckCtx){.sctx = sctx,
                          .includeDict = includeDict,
                          .excludeDict = excludeDict,
                          .distance = distance,
                          .fullScoreInfo = fullScoreInfo};

  SpellCheck_Reply(&scCtx, &qast);

end:
  QueryError_ClearError(&status);
  if (opts.params) {
    Param_DictFree(opts.params);
  }
  if (includeDict != NULL) {
    array_free(includeDict);
  }
  if (excludeDict != NULL) {
    array_free(excludeDict);
  }
  QAST_Destroy(&qast);
  CurrentThread_ClearIndexSpec();
  SearchCtx_Free(sctx);
  return REDISMODULE_OK;
}

int RSSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return RSExecuteAggregateOrSearch(ctx, argv, argc, COMMAND_SEARCH, EXEC_NO_FLAGS);
}

Version supportedVersion = {
    .majorVersion = 8,
    .minorVersion = 9,
    .patchVersion = 241,
};

static void GetRedisVersion(RedisModuleCtx *ctx) {
  RedisModuleCallReply *reply = RedisModule_Call(ctx, "info", "c", "server");
  if (!reply) {
    // could not get version, it can only happened when running the tests.
    // set redis version to supported version.
    redisVersion = supportedVersion;
    return;
  }
  RS_ASSERT(RedisModule_CallReplyType(reply) == REDISMODULE_REPLY_STRING);
  size_t len;
  const char *replyStr = RedisModule_CallReplyStringPtr(reply, &len);

  int n = sscanf(replyStr, "# Server\nredis_version:%d.%d.%d", &redisVersion.majorVersion,
                 &redisVersion.minorVersion, &redisVersion.patchVersion);

  RS_ASSERT(n == 3);

  rlecVersion.majorVersion = -1;
  rlecVersion.minorVersion = -1;
  rlecVersion.patchVersion = -1;
  rlecVersion.buildVersion = -1;
  const char *enterpriseStr = strstr(replyStr, "rlec_version:");
  // Enterprise Redis has the rlec_version field in INFO output, OSS Redis does not.
  // The field may have a version string (e.g., "7.4.0-1") or just "-" if not configured.
  isEnterprise = (enterpriseStr != NULL);
  if (enterpriseStr) {
    n = sscanf(enterpriseStr, "rlec_version:%d.%d.%d-%d", &rlecVersion.majorVersion,
               &rlecVersion.minorVersion, &rlecVersion.patchVersion, &rlecVersion.buildVersion);
    if (n != 4) {
      RedisModule_Log(ctx, "warning", "Could not extract enterprise version");
    }
  }

  RedisModule_FreeCallReply(reply);

  isCrdt = true;
  reply = RedisModule_Call(ctx, "CRDT.CONFIG", "cc", "GET", "active-gc");
  if (!reply || RedisModule_CallReplyType(reply) == REDISMODULE_REPLY_ERROR) {
    isCrdt = false;
  }

  if (reply) {
    RedisModule_FreeCallReply(reply);
  }

  isFlex = SearchDisk_CheckEnableConfiguration(ctx);
}

void GetFormattedRedisVersion(char *buf, size_t len) {
    snprintf(buf, len, "%d.%d.%d - %s",
             redisVersion.majorVersion, redisVersion.minorVersion, redisVersion.patchVersion,
             RS_IsEnterpriseServer() ? (isCrdt ? "enterprise-crdt" : "enterprise") : "oss");
}

void GetFormattedRedisEnterpriseVersion(char *buf, size_t len) {
    snprintf(buf, len, "%d.%d.%d-%d",
             rlecVersion.majorVersion, rlecVersion.minorVersion, rlecVersion.patchVersion,
             rlecVersion.buildVersion);
}

int IsMaster() {
  if (RedisModule_GetContextFlags(RSDummyContext) & REDISMODULE_CTX_FLAGS_MASTER) {
    return 1;
  } else {
    return 0;
  }
}

int CheckSupportedVestion() {
  if (CompareVersions(redisVersion, supportedVersion) < 0) {
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

#define RS_READ_ONLY_FLAGS_DEFAULT RS_IsEnterpriseServer() ? "readonly " CMD_PROXY_FILTERED : "readonly"
static int RegisterConfigSubCommands(RedisModuleCtx* ctx, RedisModuleCommand *configCommand) {
  CONFIG_SUBCOMMANDS(RS_CONFIG, ConfigCommand, RS_READ_ONLY_FLAGS_DEFAULT);
  return CreateSubCommands(ctx, configCommand, subcommands, sizeof(subcommands) / sizeof(SubCommand));
}

static int RegisterAllDebugCommands(RedisModuleCtx* ctx, RedisModuleCommand *debugCommand) {
  int rc = RegisterDebugCommands(debugCommand);
  if (rc != REDISMODULE_OK) {
    return rc;
  }
  return RegisterCoordDebugCommands(debugCommand);
}

static int RegisterCoordinatorOnlyDebugCommands(RedisModuleCtx *ctx, RedisModuleCommand *debugCommand) {
  int rc = RegisterDebugCommandsForCoordinator(debugCommand);
  if (rc != REDISMODULE_OK) {
    return rc;
  }
  return RegisterCoordDebugCommands(debugCommand);
}

int RSClientHybridCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return hybridCommandHandler(ctx, argv, argc, false, EXEC_NO_FLAGS, NULL);
}

#define PROFILE_1ST_PARAM 2

RedisModuleString **_profileArgsDup(RedisModuleString **argv, int argc, int params) {
  RedisModuleString **newArgv = rm_malloc(sizeof(*newArgv) * (argc- params));
  // copy cmd & index
  memcpy(newArgv, argv, PROFILE_1ST_PARAM * sizeof(*newArgv));
  // copy non-profile commands
  memcpy(newArgv + PROFILE_1ST_PARAM, argv + PROFILE_1ST_PARAM + params,
         (argc - PROFILE_1ST_PARAM - params) * sizeof(*newArgv));
  return newArgv;
}

// Forward declaration, taken from aggregate/aggregate_exec.c
int DEBUG_execCommandCommon(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                             CommandType type, ProfileOptions profileOptions);
int execCommandCommon(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                             CommandType type, ProfileOptions profileOptions);

int RSProfileCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return RSProfileCommandImp(ctx, argv, argc, false);
}

int RSProfileCommandImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug) {
  if (argc < 5) {
    return RedisModule_WrongArity(ctx);
  }

  CommandType cmdType;
  int curArg = PROFILE_1ST_PARAM;
  int withProfile = EXEC_WITH_PROFILE;
  execCommandCommonHandler execCommandHandlerFunc = execCommandCommon;

  // Check if this is a debug command
  if (isDebug) {
    execCommandHandlerFunc = DEBUG_execCommandCommon;
    withProfile |= EXEC_DEBUG;
  }

  // Check the command type
  const char *cmd = RedisModule_StringPtrLen(argv[curArg++], NULL);
  if (strcasecmp(cmd, "SEARCH") == 0) {
    cmdType = COMMAND_SEARCH;
  } else if (strcasecmp(cmd, "AGGREGATE") == 0) {
    cmdType = COMMAND_AGGREGATE;
  } else if (strcasecmp(cmd, "HYBRID") == 0) {
    cmdType = COMMAND_HYBRID;
  } else {
    RedisModule_ReplyWithError(ctx, "No `SEARCH`, `AGGREGATE`, or `HYBRID` provided");
    return REDISMODULE_OK;
  }

  cmd = RedisModule_StringPtrLen(argv[curArg++], NULL);
  if (strcasecmp(cmd, "LIMITED") == 0) {
    withProfile |= EXEC_WITH_PROFILE_LIMITED;
    cmd = RedisModule_StringPtrLen(argv[curArg++], NULL);
  }

  if (strcasecmp(cmd, "QUERY") != 0) {
    RedisModule_ReplyWithError(ctx, "The QUERY keyword is expected");
    return REDISMODULE_OK;
  }

  int newArgc = argc - curArg + PROFILE_1ST_PARAM;
  RedisModuleString **newArgv = _profileArgsDup(argv, argc, curArg - PROFILE_1ST_PARAM);

  if (cmdType == COMMAND_HYBRID) {
    RedisModuleString *command = argv[0];
    bool internal = RedisModule_StringPtrLen(command, NULL)[0] == '_'; // _FT.PROFILE or FT.PROFILE
    hybridCommandHandler(ctx, newArgv, newArgc, internal, withProfile, NULL);
  } else {
    // RSExecuteAggregateOrSearch(ctx, newArgv, newArgc, cmdType, withProfile);
    execCommandHandlerFunc(ctx, newArgv, newArgc, cmdType, withProfile);
  }

  rm_free(newArgv);
  return REDISMODULE_OK;
}

int RediSearch_InitModuleInternal(RedisModuleCtx *ctx, SearchRoles roles) {
  const bool indexerEnabled = roles & IndexShardRole;
  GetRedisVersion(ctx);

  // Prepare thread local storage for storing active queries/cursors
  int error = MainThread_InitBlockedQueries();
  if (error) {
    RedisModule_Log(ctx, "warning", "Failed to initialize thread local data, error: %d", error);
    return REDISMODULE_ERR;
  }

  char ver[64];
  GetFormattedRedisVersion(ver, sizeof(ver));
  RedisModule_Log(ctx, "notice", "Redis version found by RedisSearch : %s", ver);
  if (RS_IsEnterpriseServer()) {
    GetFormattedRedisEnterpriseVersion(ver, sizeof(ver));
    RedisModule_Log(ctx, "notice", "Redis Enterprise version found by RedisSearch : %s", ver);
  }

  if (CheckSupportedVestion() != REDISMODULE_OK) {
    RedisModule_Log(ctx, "warning",
                    "Redis version is too old, please upgrade to redis %d.%d.%d and above.",
                    supportedVersion.majorVersion, supportedVersion.minorVersion,
                    supportedVersion.patchVersion);

    // On memory sanity check do not failed the start
    // because our redis version there is old.
    if (!getenv("RS_GLOBAL_DTORS")) {
      return REDISMODULE_ERR;
    }
  }

  if (RediSearch_Init(ctx, roles) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }
  searchRoles = roles;

  // register trie-dictionary type
  RM_TRY_F(DictRegister, ctx);

  // register the trie type (half-legacy, still used by `FT.SUG*` commands)
  RM_TRY_F(TrieType_Register, ctx);

  if (indexerEnabled) {
    if (IndexShard_RegisterTypesAndLoadingEvents(ctx) != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }
  } else {
    Coord_RegisterLoadingEvents(ctx);
  }

  // Create the `search` ACL command category
  if (RedisModule_AddACLCategory(ctx, SEARCH_ACL_CATEGORY) == REDISMODULE_ERR) {
    RedisModule_Log(ctx, "warning", "Could not add " SEARCH_ACL_CATEGORY " ACL category, errno: %d\n", errno);
    return REDISMODULE_ERR;
  }

  const CommandKeys indexOnlyCmdArgs = DEFINE_COMMAND_KEYS(0, 0, 0);
  const CommandKeys indexDocCmdArgs = DEFINE_COMMAND_KEYS(2, 2, 1);
  const CommandKeys indexSugCmdArgs = DEFINE_COMMAND_KEYS(1, 1, 1);

  // With a proxy, local receivers use FT names; otherwise Search exposes FT fan-out
  // commands and uses _FT names for local receivers.
  const bool enterprise = RS_IsEnterpriseServer();
  const bool proxy_coord = RS_UsesProxyCoordination();

  SearchCommand commands[] = {
    // on enterprise cluster we need to keep the _ft.safeadd/_ft.del command
    // to be able to replicate from an old RediSearch version.
    // If this is the light version then the _ft.safeadd/_ft.del does not exist
    // and we will get the normal ft.safeadd/ft.del command.
    DEFINE_COMMAND(RS_ADD_CMD,            DiskDisabledCmd(RSAddDocumentCommand), "write deny-oom",  NULL, NONE, "write",       indexerEnabled,                 indexDocCmdArgs, false),
    DEFINE_COMMAND(RS_DEL_CMD,            DiskDisabledCmd(DeleteCommand),        "write",           NULL, NONE, "write",       indexerEnabled,                 indexDocCmdArgs, false),
    DEFINE_COMMAND(RS_SAFEADD_CMD,        DiskDisabledCmd(RSAddDocumentCommand), "write deny-oom",  NULL, NONE, "write",       indexerEnabled,                 indexDocCmdArgs, false),
    DEFINE_COMMAND(LEGACY_RS_SAFEADD_CMD, DiskDisabledCmd(RSAddDocumentCommand), "write deny-oom",  NULL, NONE, "write",       indexerEnabled && enterprise,       indexDocCmdArgs, true),
    DEFINE_COMMAND(LEGACY_RS_DEL_CMD,     DiskDisabledCmd(DeleteCommand),        "write",           NULL, NONE, "write",       indexerEnabled && enterprise,       indexDocCmdArgs, true),

    // Local metadata receivers; public fan-out commands are registered separately.
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_CREATE_CMD),         CreateIndexCommand,            "write deny-oom",   NULL,                         NONE,                   "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_CREATE_IF_NX_CMD),   CreateIndexIfNotExistsCommand, "write deny-oom",   NULL,                         NONE,                   "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_RESTORE_IF_NX),      NULL,                          "write",            RegisterRestoreIfNxCommands,  SUBSCRIBE_SUBCOMMANDS,  "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_SYNUPDATE_CMD),      DiskDisabledCmd(SynUpdateCommand),              "write deny-oom",   SetFtSynupdateInfo,           SET_COMMAND_INFO,       "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_ALTER_CMD),          DiskDisabledCmd(AlterIndexCommand),             "write deny-oom",   SetFtAlterInfo,               SET_COMMAND_INFO,       "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_ALTER_IF_NX_CMD),    DiskDisabledCmd(AlterIndexIfNXCommand),             "write deny-oom",   SetFtAlterInfo,               SET_COMMAND_INFO,       "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_DICT_ADD),           DiskDisabledCmd(DictAddCommand),  "write deny-oom",   SetFtDictaddInfo,             SET_COMMAND_INFO,       "",  true, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_DICT_DEL),           DiskDisabledCmd(DictDelCommand),  "write",            SetFtDictdelInfo,             SET_COMMAND_INFO,       "",  true, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_ALIASADD),           AliasAddCommand,               "write deny-oom",   SetFtAliasaddInfo,            SET_COMMAND_INFO,       "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_ALIASADD_IF_NX),     AliasAddCommandIfNX,           "write deny-oom",   SetFtAliasaddInfo,            SET_COMMAND_INFO,       "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_ALIASUPDATE),        AliasUpdateCommand,            "write deny-oom",   SetFtAliasupdateInfo,         SET_COMMAND_INFO,       "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_ALIASDEL),           AliasDelCommand,               "write",            SetFtAliasdelInfo,            SET_COMMAND_INFO,       "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_ALIASDEL_IF_X),      AliasDelIfExCommand,           "write",            SetFtAliasdelInfo,            SET_COMMAND_INFO,       "",  indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(RS_ALIASLIST_CMD,                   AliasListCommand,              "readonly",         SetFtAliaslistInfo,           SET_COMMAND_INFO,       "",  indexerEnabled, indexOnlyCmdArgs, false),

    // Suggestion commands key specs should be 1, 1, 1
    DEFINE_COMMAND(RS_SUGADD_CMD,     DiskDisabledCmd(RSSuggestAddCommand), "write deny-oom", SetFtSugaddInfo, SET_COMMAND_INFO, "write", true, indexSugCmdArgs, false),
    DEFINE_COMMAND(RS_SUGGET_CMD,     DiskDisabledCmd(RSSuggestGetCommand), "readonly",       SetFtSuggetInfo, SET_COMMAND_INFO, "read",  true, indexSugCmdArgs, false),
    DEFINE_COMMAND(RS_SUGDEL_CMD,     DiskDisabledCmd(RSSuggestDelCommand), "write",          SetFtSugdelInfo, SET_COMMAND_INFO, "write", true, indexSugCmdArgs, false),
    DEFINE_COMMAND(RS_SUGLEN_CMD,     DiskDisabledCmd(RSSuggestLenCommand), "readonly",       SetFtSuglenInfo, SET_COMMAND_INFO, "read",  true, indexSugCmdArgs, false),
    // Local commands
    DEFINE_COMMAND(RS_EXPLAIN_CMD,    QueryExplainCommand,    "readonly",       SetFtExplainInfo,    SET_COMMAND_INFO, "",           indexerEnabled, indexOnlyCmdArgs, false),
    DEFINE_COMMAND(RS_EXPLAINCLI_CMD, QueryExplainCLICommand, "readonly",       SetFtExplaincliInfo, SET_COMMAND_INFO, "",           indexerEnabled, indexOnlyCmdArgs, false),
    DEFINE_COMMAND(RS_DICT_DUMP,      DiskDisabledCmd(DictDumpCommand), "readonly",       SetFtDictdumpInfo,   SET_COMMAND_INFO, "",           true, indexOnlyCmdArgs, false),
    DEFINE_COMMAND(RS_SYNDUMP_CMD,    DiskDisabledCmd(SynDumpCommand),         "readonly",       SetFtSyndumpInfo,    SET_COMMAND_INFO, "",           indexerEnabled, indexOnlyCmdArgs, false),
    DEFINE_COMMAND(RS_INDEX_LIST_CMD_INTERNAL, IndexListInternal, "readonly",   SetDontCacheInfo,    SET_COMMAND_INFO, "",           indexerEnabled, indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_SYNADD_CMD,     DiskDisabledCmd(SynAddCommand),          "write deny-oom", NULL,                NONE,             "",           indexerEnabled, indexOnlyCmdArgs, false),
    // read only commands
    DEFINE_COMMAND(RS_INFO_CMD,      IndexInfoCommand,         "readonly"                , SetDontCacheInfo,          SET_COMMAND_INFO,      "",                     indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_SEARCH_CMD,    RSSearchCommand,          "readonly"                , SetFtSearchInfo,           SET_COMMAND_INFO,      "",                     indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_GET_CMD,       DiskDisabledCmd(GetSingleDocumentCommand), "readonly"                , SetDontCacheInfo,          SET_COMMAND_INFO,      "read",                 indexerEnabled,             indexDocCmdArgs,  false),
    DEFINE_COMMAND(RS_HYBRID_CMD,    RSShardedHybridCommand,   "readonly"                , SetFtHybridInfo,           SET_COMMAND_INFO,      "",                     indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_AGGREGATE_CMD, RSAggregateCommand,       "readonly"                , SetFtAggregateInfo,        SET_COMMAND_INFO,      "read",                 indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_PROFILE_CMD,   RSProfileCommand,         "readonly"                , SetFtProfileInfo,          SET_COMMAND_INFO,      "read",                 indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_MGET_CMD,      DiskDisabledCmd(GetDocumentsCommand),      "readonly"                , SetDontCacheInfo,          SET_COMMAND_INFO,      "read",                 indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_TAGVALS_CMD,   TagValsCommand,                            "readonly"                , SetFtTagvalsInfo,          SET_COMMAND_INFO,      "read slow dangerous",  indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_CURSOR_CMD,    NULL,                     "readonly"                , IndexShard_RegisterCursorCommands,    SUBSCRIBE_SUBCOMMANDS, "read",                 indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_DEBUG,         NULL,                     RS_READ_ONLY_FLAGS_DEFAULT, indexerEnabled ? RegisterAllDebugCommands : RegisterCoordinatorOnlyDebugCommands,  SUBSCRIBE_SUBCOMMANDS, "admin slow dangerous",                true,             indexOnlyCmdArgs, false),
    DEFINE_COMMAND(RS_SPELL_CHECK,   DiskDisabledCmd(SpellCheckCommand),        "readonly"                , SetFtSpellcheckInfo,       SET_COMMAND_INFO,      "",                     indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_CONFIG,        NULL,                     RS_READ_ONLY_FLAGS_DEFAULT, RegisterConfigSubCommands, SUBSCRIBE_SUBCOMMANDS, "admin",                true,             indexOnlyCmdArgs, false),
  };

  if (CreateSearchCommands(ctx, commands, sizeof(commands) / sizeof(commands[0])) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }
  if (indexerEnabled) {
    return IndexShard_RegisterDropCommands(ctx, proxy_coord);
  }

  return REDISMODULE_OK;
}

extern dict *legacySpecDict, *legacySpecRules;

void RediSearch_CleanupModule(RedisModuleCtx *ctx) {
  static int invoked = 0;
  if (invoked || !RS_Initialized) {
    return;
  }
  invoked = 1;

  const bool indexerInitialized = specDict_g != NULL;
  if (indexerInitialized && SearchDisk_IsEnabled()) {
    SlotCleanup_StopDiskJobs();
  }
  SearchDisk_StopMetrics();

  // First free all indexes
  if (specDict_g) {
    Indexes_Free(ctx, specDict_g, false);
    dictRelease(specDict_g);
    specDict_g = NULL;
  } else {
    Indexes_ClearDefinitions();
    CursorList_Empty(&g_CursorsListCoord);
  }

  // Let the workers finish BEFORE we call CursorList_Destroy, since it frees a global
  // data structure that is accessed upon releasing the spec (and running thread might hold
  // a reference to the spec bat this time).
  // A paused pool (a debug state) would never drain, and destroying it waits for its jobs.
  if (workerThreadPool_isPaused()) workersThreadPool_resume();
  workersThreadPool_Drain(RSDummyContext, 0);
  workersThreadPool_Destroy();

  if (legacySpecDict) {
    dictRelease(legacySpecDict);
    legacySpecDict = NULL;
  }
  LegacySchemaRulesArgs_Free(RSDummyContext);

  // free thread pools
  GC_ThreadPoolDestroy();
  // Destroy the disk GC lock now that the GC pool is gone (no GC thread can take it).
  if (indexerInitialized) {
    DiskGC_Cleanup();
  }
  // Reindex backfills may release the last spec reference into the cleanup pool.
  ReindexPool_ThreadPoolDestroy();
  CleanPool_ThreadPoolDestroy();
  ConcurrentSearch_ThreadPoolDestroy();
  // Index destructors and background work may still need the disk context until pools drain.
  SearchDisk_Close(ctx);

  // Only after every pool whose cycles register in BlockedQueries has stopped
  // (the workers pool above and the coordinator pool just now): no new cycle
  // can link in after this point, so the unlink-only unwind leaves the
  // registry permanently empty for MainThread_DestroyBlockedQueries below.
  BlockedQueries_UnwindCycles();
  MR_FreeCluster();

  MainThread_DestroyBlockedQueries();

  // free global structures
  Extensions_Free();
  StopWordList_FreeGlobals();
  FunctionRegistry_Free();
  mempool_free_global();
  IndexAlias_DestroyGlobal(&AliasTable_g);
  freeGlobalAddStrings();
  SchemaPrefixes_Free(SchemaPrefixes_g);
  ASM_StateMachine_End();
  // GeometryApi_Free();

  Dictionary_Free();

  IndexError_GlobalCleanup();
}

int SpellCheckCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (NumShards == 0) {
    // Cluster state is not ready
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  } else if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  RS_AutoMemory(ctx);

  VERIFY_ACL(ctx, argv[1])

  if (NumShards == 1) {
    return SpellCheckCommand(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_SetProtocol(&cmd, ctx);
  /* Replace our own FT command with _FT. command */
  MRCommand_SetPrefix(&cmd, "_FT");

  MRCommand_Insert(&cmd, 3, "FULLSCOREINFO", sizeof("FULLSCOREINFO") - 1);

  struct MRCtx *mrctx = MR_CreateCtx(ctx, 0, NULL, NumShards);
  MR_Fanout(mrctx, is_resp3(ctx) ? spellCheckReducer_resp3 : spellCheckReducer_resp2, cmd);
  return REDISMODULE_OK;
}

int DistAggregateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return DistAggregateCommandImpl(ctx, argv, argc, false, NULL, INVALID_STRONG_REF, NULL);
}

int DistAggregateCommandImpl(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug,
                             IndexSpecCache *profileDefinition, StrongRef spec_ref,
                             IndexDefEntry *definitionEntry) {
  // Capture start time for coordinator dispatch time tracking
  rs_wall_clock_ns_t coordInitialTime = rs_wall_clock_now_ns();

  const size_t numShards = GetNumShards_UnSafe();
  if (numShards == 0) {
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  } else if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }

  const bool localSingleShard = numShards == 1 && (searchRoles & IndexShardRole);
  if (localSingleShard && isDebug && !profileDefinition) {
    return DEBUG_RSAggregateCommand(ctx, argv, argc);
  }

  // Memory guardrail
  if (QueryMemoryGuard(ctx)) {
    // If we are in a single shard cluster, we should fail the query if we are out of memory
    if (RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Fail) {
      QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_OUT_OF_MEMORY, 1, COORD_ERR_WARN);
      return QueryMemoryGuardFailure_WithReply(ctx);
    }
    // Assuming OOM policy is return since we didn't ignore the memory guardrail
    RS_ASSERT(RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Return);
    if (!localSingleShard) {
      // Handle OOM policy return in Coord, return empty results
      return coord_aggregate_query_reply_empty(ctx, argv, argc, QUERY_ERROR_CODE_OUT_OF_MEMORY);
    } else {
      // Handle OOM policy return in single-shard, return empty results
      return single_shard_common_query_reply_empty(ctx, argv, argc, 0, QUERY_ERROR_CODE_OUT_OF_MEMORY);
    }
  }

  const char *debugPolicyError = Coord_DebugPolicyError(isDebug && !localSingleShard);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }

  const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
  IndexSpecCache *definition =
      profileDefinition
          ? IndexSpecCache_Incref(profileDefinition)
          : lookupIndexDefinitionAndLocal(idx, searchRoles, &spec_ref, &definitionEntry);
  if (!definition) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  // FT.PROFILE has already authorized this definition under the same GIL.
  if (!profileDefinition && !ACLUserMayAccessDefinition(ctx, definition)) {
    IndexSpecCache_Decref(definition);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  refreshTemporaryIndex(spec_ref);

  if (localSingleShard) {
    IndexSpecCache_Decref(definition);
    // There is only one shard in the cluster. We can handle the command locally.
    if (isDebug) {
      // argv still contains debug params; the non-debug handler would reject them as unknown args.
      return DEBUG_RSAggregateCommand(ctx, argv, argc);
    }
    return RSAggregateCommand(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    IndexSpecCache_Decref(definition);
    return ReplyBlockDeny(ctx, argv[0]);
  }

  // Early TIMEOUT argument parsing, required for block-client timeout.
  size_t queryTimeoutMS;
  bool timeoutWasCapped;
  QueryError status = QueryError_Default();
  if (initQueryTimeout(&queryTimeoutMS, &timeoutWasCapped, argv, argc, &status) !=
      REDISMODULE_OK) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
    IndexSpecCache_Decref(definition);
    return QueryError_ReplyAndClear(ctx, &status);
  }

  // Allocate the request shell before blocking the client, so the full
  // context is already installed (as the blocked client's
  // privdata) once the client is blocked. Parsing happens on the BG thread.
  AREQ *r;
  if (isDebug) {
    AREQ_Debug *debug_req = AREQ_Debug_New(argv, argc, &status);
    if (!debug_req) {
      // Malformed debug params: reply inline, nothing was dispatched.
      QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
      IndexSpecCache_Decref(definition);
      return QueryError_ReplyAndClear(ctx, &status);
    }
    r = &debug_req->r;
  } else {
    r = AREQ_New(argv, argc);
  }
  // BG parsing borrows the arguments held by the request.

  r->profileClocks.coordStartTime = coordInitialTime;
  return Coord_DispatchAggregate(ctx, r, spec_ref, definition, definitionEntry, isDebug,
                                 queryTimeoutMS, timeoutWasCapped);
}

int DistHybridCommandInternal(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                              bool isDebug, bool isProfile) {
  // Capture start time for coordinator dispatch time tracking
  rs_wall_clock_ns_t coordInitialTime = rs_wall_clock_now_ns();

  if (NumShards == 0) {
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  } else if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }

  // Memory guardrail
  if (QueryMemoryGuard(ctx)) {
    // If we are in a single shard cluster, we should fail the query if we are out of memory
    if (RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Fail) {
      QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_OUT_OF_MEMORY, 1, COORD_ERR_WARN);
      return QueryMemoryGuardFailure_WithReply(ctx);
    }
    // Assuming OOM policy is return since we didn't ignore the memory guardrail
    RS_ASSERT(RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Return);
    return common_hybrid_query_reply_empty(ctx, QUERY_ERROR_CODE_OUT_OF_MEMORY, false, isProfile);
  }

  const char *debugPolicyError = Coord_DebugPolicyError(isDebug && NumShards > 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }

  // Prepare the spec ref for the background thread
  const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
  IndexLoadOptions lopts = {.nameC = idx, .flags = INDEXSPEC_LOAD_NOCOUNTERINC};
  StrongRef spec_ref = Indexes_LoadIndexSpecUnsafeEx(&lopts);
  IndexSpec *sp = StrongRef_Get(spec_ref);
  if (!sp) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  // Check ACL permissions
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (NumShards == 1) {
    if (isDebug) {
      // argv still contains debug params; the non-debug handler would reject them as unknown args.
      return DEBUG_hybridCommandHandler(ctx, argv, argc, false);
    }
    return RSClientHybridCommand(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  // Parse timeout from command args
  size_t queryTimeoutMS;
  bool timeoutWasCapped;
  QueryError status = QueryError_Default();
  if (initQueryTimeout(&queryTimeoutMS, &timeoutWasCapped, argv, argc, &status) !=
      REDISMODULE_OK) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
    return QueryError_ReplyAndClear(ctx, &status);
  }

  // Allocate the hybrid request shell before blocking the client, so the full
  // context is already installed (as the blocked
  // client's privdata) once the client is blocked. Parsing happens on the BG
  // thread.
  RedisSearchCtx *sctx = NewSearchCtxCEx(ctx, idx, true, INDEXSPEC_LOAD_NOCOUNTERINC);
  RS_ASSERT(sctx != NULL);  // the index was validated above in the same GIL window
  // Construction holds the arguments on the main thread for BG parsing.
  HybridRequest *hreq = MakeDefaultHybridRequest(sctx, argv, argc);
  hreq->profileClocks.coordStartTime = coordInitialTime;
  return Coord_DispatchHybrid(ctx, hreq, spec_ref, isDebug, queryTimeoutMS, timeoutWasCapped);
}

int DistHybridCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return DistHybridCommandInternal(ctx, argv, argc, false /* isDebug */, false /* isProfile */);
}

int DistSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return DistSearchCommandImp(ctx, argv, argc, false);
}

// Returns false after replying, with the command's return status in replyStatus.
static bool checkDistSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                                   bool isDebug, int *replyStatus) {
  if (NumShards == 0) {
    *replyStatus = RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
    return false;
  } else if (argc < 3) {
    *replyStatus = RedisModule_WrongArity(ctx);
    return false;
  }

  // Memory guardrail
  if (QueryMemoryGuard(ctx)) {
    if (RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Fail) {
      QueryErrorsGlobalStats_UpdateError(QUERY_ERROR_CODE_OUT_OF_MEMORY, 1, COORD_ERR_WARN);
      *replyStatus = QueryMemoryGuardFailure_WithReply(ctx);
    } else {
      // Assuming policy is return, since we didn't ignore the memory guardrail
      RS_ASSERT(RSGlobalConfig.requestConfigParams.oomPolicy == OomPolicy_Return);
      if (NumShards > 1) {
        // Handle OOM policy return in Coord, return empty results
        *replyStatus = coord_search_query_reply_empty(ctx, argv, argc, QUERY_ERROR_CODE_OUT_OF_MEMORY);
      } else {
        // Handle OOM policy return in single-shard, return empty results
        *replyStatus = single_shard_common_query_reply_empty(ctx, argv, argc, 0, QUERY_ERROR_CODE_OUT_OF_MEMORY);
      }
    }
    return false;
  }

  const char *debugPolicyError = Coord_DebugPolicyError(isDebug && NumShards > 1);
  if (debugPolicyError) {
    *replyStatus = RedisModule_ReplyWithError(ctx, debugPolicyError);
    return false;
  }
  return true;
}

// The caller owns the authorized definition until dispatch transfers it to the request.
static int runDistSearch(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug,
                         rs_wall_clock_ns_t coordInitialTime, IndexSpecCache **definition,
                         StrongRef localSpec, IndexDefEntry *definitionEntry) {
  refreshTemporaryIndex(localSpec);
  if (NumShards == 1 && localSpec.rm) {
    return isDebug ? DEBUG_RSSearchCommand(ctx, argv, argc) : RSSearchCommand(ctx, argv, argc);
  }
  const char *debugPolicyError = Coord_DebugPolicyError(isDebug && NumShards == 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }
  if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }
  size_t queryTimeoutMS;
  QueryError status = QueryError_Default();
  searchRequestCtx *req = prepareDistSearchRequest(argv, argc, isDebug, &queryTimeoutMS, &status);
  if (!req) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
    return QueryError_ReplyAndClear(ctx, &status);
  }

  req->definition = *definition;
  *definition = NULL;
  if (localSpec.rm) {
    req->spec_ref = StrongRef_Demote(localSpec);
  } else {
    req->definitionEntry = IndexDefEntry_Retain(definitionEntry);
  }
  req->coordStartTime = coordInitialTime;
  return Coord_DispatchSearch(ctx, req, isDebug, queryTimeoutMS);
}

int DistSearchCommandImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug) {
  // Capture start time for coordinator dispatch time tracking
  rs_wall_clock_ns_t coordInitialTime = rs_wall_clock_now_ns();

  int rc;
  if (!checkDistSearchCommand(ctx, argv, argc, isDebug, &rc)) {
    return rc;
  }

  const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
  StrongRef localSpec;
  IndexDefEntry *definitionEntry;
  IndexSpecCache *definition =
      lookupIndexDefinitionAndLocal(idx, searchRoles, &localSpec, &definitionEntry);
  if (!definition) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessDefinition(ctx, definition)) {
    IndexSpecCache_Decref(definition);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  rc = runDistSearch(ctx, argv, argc, isDebug, coordInitialTime, &definition, localSpec,
                     definitionEntry);
  IndexSpecCache_Decref(definition);
  return rc;
}

int ProfileCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return ProfileCommandHandlerImp(ctx, argv, argc, false);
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
    StrongRef localSpec;
    IndexDefEntry *definitionEntry;
    IndexSpecCache *definition =
        lookupIndexDefinitionAndLocal(idx, searchRoles, &localSpec, &definitionEntry);
    if (!definition) {
      return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
    }
    if (!ACLUserMayAccessDefinition(ctx, definition)) {
      IndexSpecCache_Decref(definition);
      return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
    }
    if (numShards != 1 || !localSpec.rm) {
      int rc;
      if (searchProfile) {
        rs_wall_clock_ns_t coordInitialTime = rs_wall_clock_now_ns();
        if (checkDistSearchCommand(ctx, argv, argc, isDebug, &rc)) {
          rc = runDistSearch(ctx, argv, argc, isDebug, coordInitialTime, &definition, localSpec,
                             definitionEntry);
        }
      } else {
        rc = DistAggregateCommandImpl(ctx, argv, argc, isDebug, definition, localSpec,
                                      definitionEntry);
      }
      IndexSpecCache_Decref(definition);
      return rc;
    }
    refreshTemporaryIndex(localSpec);
    IndexSpecCache_Decref(definition);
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

/**
 * A wrapper function to override hiredis allocators with redis allocators.
 * It should be called after RedisModule_Init.
 */
void setHiredisAllocators(){
  hiredisAllocFuncs ha = {
    .mallocFn = rm_malloc,
    .callocFn = rm_calloc,
    .reallocFn = rm_realloc,
    .strdupFn = rm_strdup,
    .freeFn = rm_free,
  };

  hiredisSetAllocators(&ha);
}

void Coordinator_ShutdownEvent(RedisModuleCtx *ctx, RedisModuleEvent eid, uint64_t subevent, void *data) {
  RedisModule_Log(ctx, "notice", "%s", "Begin releasing RediSearch resources on shutdown");
  RediSearch_CleanupModule(ctx);
  RedisModule_Log(ctx, "notice", "%s", "End releasing RediSearch resources");
}

void Initialize_CoordKeyspaceNotifications(RedisModuleCtx *ctx) {
  // To be called after `Initialize_ServerEventNotifications` as callbacks are overridden.
  if (RedisModule_SubscribeToServerEvent && getenv("RS_GLOBAL_DTORS")) {
    // clear resources when the server exits
    // used only with sanitizer or valgrind
    RedisModule_Log(ctx, "notice", "%s", "Subscribe to clear resources on shutdown");
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Shutdown, Coordinator_ShutdownEvent);
  }
}

static bool checkClusterEnabled(RedisModuleCtx *ctx) {
  return getRedisConfigBool(ctx, "cluster-enabled", false);
}

static int RediSearch_InitModuleConfig(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, int isClusterEnabled) {
  // register the module configuration with redis, use loaded values from command line as defaults
  if (RegisterModuleConfig_Local(ctx) == REDISMODULE_ERR) {
    RedisModule_Log(ctx, "warning", "Error registering module configuration");
    return REDISMODULE_ERR;
  }
  if (isClusterEnabled || RS_UsesProxyCoordination()) {
    // Register module configuration parameters for cluster
    RM_TRY_F(RegisterClusterModuleConfig, ctx);
  }

  // Load default values
  RM_TRY_F(RedisModule_LoadDefaultConfigs, ctx);

  char *err = NULL;
  // Read module configuration from module ARGS
  if (ReadConfig(argv, argc, &err) == REDISMODULE_ERR) {
    RedisModule_Log(ctx, "warning", "Invalid Configurations: %s", err);
    rm_free(err);
    return REDISMODULE_ERR;
  }
  // Apply configuration redis has loaded from the configuration file
  // Some numeric config setters check this to fall back instead of erroring, since erroring
  // here would abort module init. RedisModule_OnLoad also runs for MODULE LOAD/LOADEX against an
  // already-running server, so gate the fallback on actual server startup rather than on
  // RedisModule_LoadConfigs running - otherwise a runtime module load would get the same silent
  // substitution CONFIG SET is meant to reject.
  const bool atStartup = RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_SERVER_STARTUP;
  RSConfig_SetLoadingStartupConfig(atStartup);
  int loadConfigsRC = RedisModule_LoadConfigs(ctx);
  RSConfig_SetLoadingStartupConfig(false);
  if (loadConfigsRC == REDISMODULE_ERR) {
    RedisModule_Log(ctx, "warning", "Could not run RedisModule_LoadConfigs(ctx)");
    return REDISMODULE_ERR;
  }
  QueryMemory_UpdateOomThreshold();
  return REDISMODULE_OK;
}

int __attribute__((visibility("default")))
RedisModule_OnLoad(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {

  if (RedisModule_Init(ctx, REDISEARCH_MODULE_NAME, REDISEARCH_MODULE_VERSION,
                       REDISMODULE_APIVER_1) == REDISMODULE_ERR) {
    return REDISMODULE_ERR;
  }

  RedisModuleString *logLevel = getRedisConfigValue(ctx, "loglevel");
  RS_ASSERT(logLevel);
  TracingRedisModule_Init(ctx, RedisModule_StringPtrLen(logLevel, NULL));
  RedisModule_FreeString(ctx, logLevel);
  RustPanicHook_Init();

  setHiredisAllocators();
  uv_replace_allocator(rm_malloc, rm_realloc, rm_calloc, rm_free);

  if (!RSDummyContext) {
    RSDummyContext = RedisModule_GetDetachedThreadSafeContext(ctx);
  }

  GetRedisVersion(ctx);

  // Chain the config into RediSearch's global config and set the default values
  clusterConfig = DEFAULT_CLUSTER_CONFIG;
  RSConfigOptions_AddConfigs(&RSGlobalConfigOptions, GetClusterConfigOptions());
  ClusterConfig_RegisterTriggers();

  const SearchRoles roles = SearchCombinedRoles;

  // Disk-based indexes cannot be enabled after server startup
  if ((roles & IndexShardRole) && SearchDisk_IsEnabled() &&
      !(RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_SERVER_STARTUP)) {
    RedisModule_Log(ctx, "warning", "Cannot load module with disk indexes after server startup");
    return REDISMODULE_ERR;
  }

  // Check if we are actually in cluster mode
  const bool isClusterEnabled = checkClusterEnabled(ctx);

  // The legacy UPGRADE_INDEX module argument stores its rules during config parsing.
  if (roles & IndexShardRole) {
    legacySpecRules = dictCreate(&dictTypeHeapHiddenStrings, NULL);
  }

  if (RediSearch_InitModuleConfig(ctx, argv, argc, isClusterEnabled) == REDISMODULE_ERR) {
    return REDISMODULE_ERR;
  }

  if ((roles & IndexShardRole) && !DocIdMeta_Init(ctx)) {
    return REDISMODULE_ERR;
  }

  if (RediSearch_InitModuleInternal(ctx, roles) == REDISMODULE_ERR) {
    RedisModule_Log(ctx, "warning", "Could not init search library...");
    return REDISMODULE_ERR;
  }

  // Init the global cluster structs
  if (Coord_InitSearchCluster(ctx, isClusterEnabled) == REDISMODULE_ERR) {
    RedisModule_Log(ctx, "warning", "Could not init MR search cluster");
    return REDISMODULE_ERR;
  }

  if (roles & SearchCoordinatorRole) {
    ConcurrentSearch_CreatePool(clusterConfig.coordinatorPoolSize);
  }

  Initialize_CoordKeyspaceNotifications(ctx);

  if (RedisModule_ACLCheckKeyPrefixPermissions == NULL) {
    // Running against a Redis version that does not support module ACL protection
    RedisModule_Log(ctx, "warning", "Redis version does not support ACL API necessary for index protection");
  }

  return Coord_RegisterPublicCommands(ctx, isClusterEnabled);
}

int RedisModule_OnUnload(RedisModuleCtx *ctx) {
  if (config_ext_load) {
    RedisModule_FreeString(ctx, config_ext_load);
    config_ext_load = NULL;
  }
  if (config_friso_ini) {
    RedisModule_FreeString(ctx, config_friso_ini);
    config_friso_ini = NULL;
  }
  if (config_default_scorer) {
    RedisModule_FreeString(ctx, config_default_scorer);
    config_default_scorer = NULL;
  }
  if (RSGlobalConfig.extLoad) {
    rm_free((void *)RSGlobalConfig.extLoad);
    RSGlobalConfig.extLoad = NULL;
  }
  if (RSGlobalConfig.frisoIni) {
    rm_free((void *)RSGlobalConfig.frisoIni);
    RSGlobalConfig.frisoIni = NULL;
  }
  if (RSGlobalConfig.defaultScorer) {
    rm_free((void *)RSGlobalConfig.defaultScorer);
    RSGlobalConfig.defaultScorer = NULL;
  }

  SearchDisk_Close(ctx);

  return REDISMODULE_OK;
}
