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
#include "coord/config.h"
#include "coord/debug_commands.h"
#include "uv.h"
#include "info/global_stats.h"
#include "info/info_redis/block_client.h"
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
#include "query_types.h"
#include "rmutil/rm_assert.h"
#include "rules.h"
#include "search_ctx.h"
#include "search_options.h"
#include "slots_tracker_ffi.h"
#include "stopwords.h"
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

size_t GetNumShards_UnSafe() {
  return NumShards;
}

// Strings returned by CONFIG GET functions
RedisModuleString *config_ext_load = NULL;
RedisModuleString *config_friso_ini = NULL;
RedisModuleString *config_default_scorer = NULL;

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

bool RS_IsEnterpriseServer(void) {
  return isEnterprise;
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
  Coord_SetSearchRoles(roles);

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
