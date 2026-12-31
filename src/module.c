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

#include "triemap_ffi.h"
#include "commands.h"
#include "command_info/command_info.h"
#include "document.h"
#include "tag_index.h"
#include "doc_id_meta.h"
#include "query.h"
#include "redis_index.h"
#include "redismodule.h"
#include "rmutil/strings.h"
#include "rmutil/util.h"
#include "rmutil/args.h"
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
#include "spell_check.h"
#include "trie/levenshtein.h"
#include "query_param.h"
#include "dictionary.h"
#include "suggest.h"
#include "alias.h"
#include "module.h"
#include "query_memory.h"
#include "info/info_command.h"
#include "reply.h"
#include "resp3.h"
#include "query_error_ffi.h"
#include "coord/rmr/rmr.h"
#include "shard_window_ratio.h"
#include "coord/rmr/reply.h"
#include "coord/rmr/redis_cluster.h"
#include "coord/rmr/redise.h"
#include "coord/config.h"
#include "coord/debug_commands.h"
#include "uv.h"
#include "profile/profile.h"
#include "profile/options.h"
#include "coord/dist_profile.h"
#include "coord/cluster_spell_check.h"
#include "coord/info_command.h"
#include "coord/index_list_command.h"
#include "info/global_stats.h"
#include "fast_float/fast_float_strtod.h"
#include "aggregate/aggregate_debug.h"
#include "info/info_redis/block_client.h"
#include "info/info_redis/threads/current_thread.h"
#include "info/info_redis/threads/main_thread.h"
#include "legacy_types.h"
#include "search_disk.h"
#include "search_disk_utils.h"
#include "gc/disk_gc.h"
#include "rs_wall_clock.h"
#include "hybrid/hybrid_exec.h"
#include "hybrid/hybrid_debug.h"
#include "coord/hybrid/dist_hybrid.h"
#include "util/redis_mem_info.h"
#include "notifications.h"
#include "aggregate/reply_empty.h"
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
#include "obfuscation/hidden_unicode.h"
#include "param.h"
#include "query_flags.h"
#include "query_internal.h"
#include "query_node.h"
#include "query_types.h"
#include "rmr/cluster_topology.h"
#include "rmr/command.h"
#include "rmutil/rm_assert.h"
#include "rules.h"
#include "search_ctx.h"
#include "search_options.h"
#include "slots_tracker_ffi.h"
#include "special_case_ctx.h"
#include "stopwords.h"
#include "synonym_map.h"
#include "trie/trie.h"
#include "util/arr/arr.h"
#include "util/dict/dict.h"
#include "util/heap.h"
#include "util/khash.h"
#include "util/mempool/mempool.h"
#include "vector_index.h"
#include "version.h"

#include "coord/query_dispatch.h"
#include "coord/search_reducer.h"
struct MRCtx;
#ifdef ENABLE_ASSERT
#include <unistd.h>  // for usleep in coordinator reduce pause
#endif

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

#define CEIL_DIV(a, b) ((a + b - 1) / b)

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

/* ======================= DEBUG ONLY DECLARATIONS ======================= */
static void DEBUG_DistSearchCommandHandler(void* pd);
/* ======================= DEBUG ONLY DECLARATIONS ======================= */

static inline bool SearchCluster_Ready() {
  return NumShards != 0;
}

size_t GetNumShards_UnSafe() {
  return NumShards;
}

static bool ACLUserMayAccessPrefixes(RedisModuleCtx *ctx,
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

// Resolve under the GIL. The definition is retained and the local spec reference is borrowed.
static IndexSpecCache *lookupIndexDefinitionAndLocal(const char *indexName, StrongRef *localSpec) {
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

static void refreshTemporaryIndex(StrongRef spec_ref) {
  const IndexSpec *spec = StrongRef_Get(spec_ref);
  if (spec && (spec->flags & Index_Temporary)) {
    IndexLoadOptions options = {.flags = INDEXSPEC_LOAD_NOCOUNTERINC};
    IndexSpec_OnAcquire(spec_ref, &options);
  }
}

bool ACLUserMayAccessIndex(RedisModuleCtx *ctx, IndexSpec *sp) {
  return ACLUserMayAccessPrefixes(ctx, sp->rule->prefixes, array_len(sp->rule->prefixes));
}

static bool ACLUserMayAccessDefinition(RedisModuleCtx *ctx, const IndexSpecCache *definition) {
  size_t count;
  HiddenUnicodeString *const *prefixes = IndexDefinition_GetPrefixes(definition, &count);
  return ACLUserMayAccessPrefixes(ctx, prefixes, count);
}

// Validates ACL key-space permissions w.r.t the given index spec for Redis
// Enterprise environments only.
static inline bool checkEnterpriseACL(RedisModuleCtx *ctx, IndexSpec *sp) {
  return !RS_IsEnterpriseServer() || ACLUserMayAccessIndex(ctx, sp);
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

// Returns true if the current context has permission to execute debug commands
// See redis docs regarding `enable-debug-command` for more information
// Falls back to true when the redis version is below the one we started
// supporting this feature
bool debugCommandsEnabled(RedisModuleCtx *ctx) {
  int flags = RedisModule_GetContextFlags(ctx);
  int allFlags = RedisModule_GetContextFlagsAll();
  return (!(allFlags & REDISMODULE_CTX_FLAGS_DEBUG_ENABLED)) || (flags & REDISMODULE_CTX_FLAGS_DEBUG_ENABLED);
}

/* FT.MGET {index} {key} ...
 * Get document(s) by their id.
 * Currentlt it just performs HGETALL, but it's a future proof alternative allowing us to later on
 * replace the internal representation of the documents.
 *
 * If referred docs are missing or not HASH keys, we simply reply with Null, but the result will
 * be an array the same size of the ids list
 */
int GetDocumentsCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  RS_ASSERT(!SearchDisk_IsEnabled());
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }

  RedisSearchCtx *sctx = NewSearchCtx(ctx, argv[1], true);
  if (sctx == NULL) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  CurrentThread_SetIndexSpec(sctx->spec->own_ref);

  RedisModule_ReplyWithArray(ctx, argc - 2);
  for (size_t i = 2; i < argc; i++) {
    if (IndexSpec_GetDocIdByKeyR(sctx->spec, ctx, argv[i]) == 0) {
      // Document does not exist in index; even though it exists in keyspace
      RedisModule_ReplyWithNull(ctx);
      continue;
    }
    Document_ReplyAllFields(ctx, sctx->spec, argv[i]);
  }

  CurrentThread_ClearIndexSpec();

  SearchCtx_Free(sctx);

  return REDISMODULE_OK;
}

/* FT.GET {index} {key} ...
 * Get a single document by their id.
 * Currentlt it just performs HGETALL, but it's a future proof alternative allowing us to later on
 * replace the internal representation of the documents.
 *
 * If referred docs are missing or not HASH keys, we simply reply with Null
 */
int GetSingleDocumentCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  RS_ASSERT(!SearchDisk_IsEnabled());
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }

  RedisSearchCtx *sctx = NewSearchCtx(ctx, argv[1], true);
  if (sctx == NULL) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  if (!ACLUserMayAccessIndex(ctx, sctx->spec)) {
    SearchCtx_Free(sctx);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  CurrentThread_SetIndexSpec(sctx->spec->own_ref);
  if (IndexSpec_GetDocIdByKeyR(sctx->spec, ctx, argv[2]) == 0) {
    RedisModule_ReplyWithNull(ctx);
  } else {
    Document_ReplyAllFields(ctx, sctx->spec, argv[2]);
  }
  SearchCtx_Free(sctx);
  CurrentThread_ClearIndexSpec();
  return REDISMODULE_OK;
}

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

char *RS_GetExplainOutput(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                          QueryError *status);

static int queryExplainCommon(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                              int newlinesAsElements) {
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  }
  VERIFY_ACL(ctx, argv[1])

  QueryError status = QueryError_Default();
  char *explainRoot = RS_GetExplainOutput(ctx, argv, argc, &status);
  if (!explainRoot) {
    return QueryError_ReplyAndClear(ctx, &status);
  }
  if (newlinesAsElements) {
    size_t numElems = 0;
    RedisModule_ReplyWithArray(ctx, REDISMODULE_POSTPONED_ARRAY_LEN);
    char *explain = explainRoot;
    char *curLine = NULL;
    while ((curLine = strsep(&explain, "\n")) != NULL) {
      char *line = isUnsafeForSimpleString(curLine) ? escapeSimpleString(curLine): curLine;
      RedisModule_ReplyWithSimpleString(ctx, line);
      if (line != curLine) rm_free(line);
      numElems++;
    }
    RedisModule_ReplySetArrayLength(ctx, numElems);
  } else {
    RedisModule_ReplyWithStringBuffer(ctx, explainRoot, strlen(explainRoot));
  }

  rm_free(explainRoot);
  return REDISMODULE_OK;
}

/* FT.EXPLAIN {index_name} {query} */
int QueryExplainCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return queryExplainCommon(ctx, argv, argc, 0);
}
int QueryExplainCLICommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return queryExplainCommon(ctx, argv, argc, 1);
}

int RSExecuteAggregateOrSearch(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, CommandType type, ProfileOptions profileOptions);
int RSAggregateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return RSExecuteAggregateOrSearch(ctx, argv, argc, COMMAND_AGGREGATE, EXEC_NO_FLAGS);
}
int RSSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return RSExecuteAggregateOrSearch(ctx, argv, argc, COMMAND_SEARCH, EXEC_NO_FLAGS);
}
int RSCursorCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);

/* FT.DEL {index} {doc_id}
 *  Delete a document from the index. Returns 1 if the document was in the index, or 0 if not.
 *
 *  **NOTE**: This does not actually delete the document from the index, just marks it as deleted
 *  If DD (Delete Document) is set, we also delete the document.
 *  Since v2.0, document is deleted by default.
 */
int DeleteCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  // allow 'DD' for back support and ignore it.
  if (argc < 3 || argc > 4) return RedisModule_WrongArity(ctx);
  StrongRef ref = Indexes_LoadIndexSpecUnsafe(RedisModule_StringPtrLen(argv[1], NULL));
  IndexSpec *sp = StrongRef_Get(ref);
  if (sp == NULL) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  // Validate ACL permission to the index
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  CurrentThread_SetIndexSpec(ref);

  RedisModuleCallReply *rep = NULL;
  RedisModuleString *doc_id = argv[2];
  rep = RedisModule_Call(ctx, "DEL", "!s", doc_id);
  if (rep == NULL || RedisModule_CallReplyType(rep) != REDISMODULE_REPLY_INTEGER ||
      RedisModule_CallReplyInteger(rep) != 1) {
    RedisModule_ReplyWithLongLong(ctx, 0);
  } else {
    RedisModule_ReplyWithLongLong(ctx, 1);
  }

  if (rep) {
    RedisModule_FreeCallReply(rep);
  }

  CurrentThread_ClearIndexSpec();

  return REDISMODULE_OK;
}

static inline void ReplyWithQueryErrorNoDetail(RedisModuleCtx *ctx, QueryErrorCode code,
  const char *message) {
  QueryError status = QueryError_Default();
  QueryError_SetError(&status, code, message);
  (void)QueryError_ReplyAndClear(ctx, &status);
}

/* FT.TAGVALS {idx} {field}
 * Return all the values of a tag field.
 * There is no sorting or paging, so be careful with high-cradinality tag fields */
int TagValsCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  // at least one field, and number of field/text args must be even
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }

  RedisSearchCtx *sctx = NewSearchCtx(ctx, argv[1], true);
  if (sctx == NULL) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  CurrentThread_SetIndexSpec(sctx->spec->own_ref);

  size_t len = 0;
  const char *field = RedisModule_StringPtrLen(argv[2], &len);
  const FieldSpec *fs = IndexSpec_GetFieldWithLength(sctx->spec, field, len);
  const bool onDisk = sctx->spec->diskSpec != NULL;
  TagIndex *idx;

  if (!fs) {
    ReplyWithQueryErrorNoDetail(ctx, QUERY_ERROR_CODE_BAD_ATTR, "No such field");
    goto cleanup;
  }
  if (!FIELD_IS(fs, INDEXFLD_T_TAG)) {
    ReplyWithQueryErrorNoDetail(ctx, QUERY_ERROR_CODE_BAD_ATTR, "Not a tag field");
    goto cleanup;
  }

  if (onDisk) {
    IndexSpec_LockRead(sctx->spec);
  }

  idx = TagIndex_Open(fs);
  if (!idx) {
    RedisModule_ReplyWithSet(ctx, 0);
  } else {
    TagIndex_SerializeValues(idx, ctx);
  }
  if (onDisk) {
    IndexSpec_Unlock(sctx->spec);
  }

cleanup:
  CurrentThread_ClearIndexSpec();
  SearchCtx_Free(sctx);
  return REDISMODULE_OK;
}
/*
## FT.CREATE {index} [NOOFFSETS] [NOFIELDS]
    SCHEMA {field} [TEXT [NOSTEM] [WEIGHT {weight}]] | [NUMERIC] ...

Creates an index with the given spec. The index name will be used in all the
key
names
so keep it short!

### Parameters:

    - index: the index name to create. If it exists the old spec will be
overwritten

    - NOOFFSETS: If set, we do not store term offsets for documents (saves memory, does not allow
      exact searches)

    - NOFIELDS: If set, we do not store field bits for each term. Saves memory, does not allow
      filtering by specific fields.

    - SCHEMA: After the SCHEMA keyword we define the index fields. They can be either numeric or
      textual.
      For textual fields we optionally specify a weight. The default weight is 1.0
      The weight is a double, but does not need to be normalized.

### Returns:

    OK or an error
*/
int CreateIndexCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  // at least one field, the SCHEMA keyword, and number of field/text args must be even
  if (argc < 5) {
    return RedisModule_WrongArity(ctx);
  }

  if (RedisModule_GetSelectedDb(ctx) != 0) {
    return RedisModule_ReplyWithError(ctx, "Cannot create index on db != 0");
  }
  QueryError status = QueryError_Default();

  IndexSpec *sp = Indexes_CreateNewSpec(ctx, argv, argc, &status);
  if (sp == NULL) {
    RedisModule_ReplyWithError(ctx, QueryError_GetUserError(&status));
    QueryError_ClearError(&status);
    return REDISMODULE_OK;
  }

  // Log successful index creation
  RedisModule_Log(ctx, "notice", "Successfully created index %s",
                  IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog));

  /*
   * We replicate CreateIfNotExists command for replica of support.
   * On replica of the destination will get the ft.create command from
   * all the src shards and not need to recreate it.
   */
  RedisModule_Replicate(ctx, CMD_FOR_COORDINATOR(RS_CREATE_IF_NX_CMD), "v", argv + 1, (size_t)argc - 1);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

int CreateIndexIfNotExistsCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  // at least one field, the SCHEMA keyword, and number of field/text args must be even
  if (argc < 5) {
    return RedisModule_WrongArity(ctx);
  }

  const char *rawSpecName = RedisModule_StringPtrLen(argv[1], NULL);
  HiddenString *specName = NewHiddenString(rawSpecName, strlen(rawSpecName), false);
  const bool found = dictFetchValue(specDict_g, specName);
  HiddenString_Free(specName, false);
  if (found) {
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }

  return CreateIndexCommand(ctx, argv, argc);
}

static void DropIndex_ReplicateDropIfExists(RedisModuleCtx *ctx, RedisModuleString *indexName) {
  const char *cmd = CMD_FOR_COORDINATOR(RS_DROP_INDEX_IF_X_CMD);
  RedisModule_Replicate(ctx, cmd, "sc", indexName, "_FORCEKEEPDOCS");
}

static void DropIndex_UnlinkDocumentKeys(RedisModuleCtx *ctx, DocTable *dt) {
  DOCTABLE_FOREACH(dt, Redis_UnlinkKey(ctx, dmd->keyPtr, sdslen(dmd->keyPtr)));
}

/*
 * FT.DROP <index> [KEEPDOCS]
 * FT.DROPINDEX <index> [DD]
 * Deletes index and possibly all the keys associated with the index.
 * If no other data is on the redis instance, this is equivalent to FLUSHDB,
 * apart from the fact that the index specification is not deleted.
 *
 * FT.DROP, deletes all keys by default. If KEEPDOCS exists, we do not delete the actual docs
 * FT.DROPINDEX, keeps all keys by default. If DD exists, we delete the actual docs
 */
int DropIndexCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  // at least one field, and number of field/text args must be even
  if (argc < 2 || argc > 3) {
    return RedisModule_WrongArity(ctx);
  }

  const char* spec_name = RedisModule_StringPtrLen(argv[1], NULL);
  IndexLoadOptions loadOpts = {.nameR = argv[1],
                               .flags = INDEXSPEC_LOAD_KEY_RSTRING | INDEXSPEC_LOAD_EXACT_NAME};
  StrongRef global_ref = Indexes_LoadIndexSpecUnsafeEx(&loadOpts);
  IndexSpec *sp = StrongRef_Get(global_ref);
  if (!sp) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), spec_name);
  }

  if (!checkEnterpriseACL(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  bool dropCommand = RMUtil_StringEqualsCaseC(argv[0], RS_DROP_CMD_PUBLIC) ||
               RMUtil_StringEqualsCaseC(argv[0], RS_DROP_CMD_INTERNAL);
  // FT.DROP deletes the documents by default (KEEPDOCS opts out); FT.DROPINDEX
  // keeps them by default (DD opts in).
  IndexDropMode dropMode = dropCommand ? IndexDrop_DeleteDocs : IndexDrop_KeepDocs;
  if (SearchDisk_IsEnabledForValidation() && dropCommand) {
    return RedisModule_ReplyWithError(ctx, "FT.DROP is not supported in Redis Flex");
  }
  if (argc == 3){
    if (RMUtil_StringEqualsCaseC(argv[2], "_FORCEKEEPDOCS")) {
      dropMode = IndexDrop_KeepDocs;
    } else if (dropCommand && RMUtil_StringEqualsCaseC(argv[2], "KEEPDOCS")) {
      dropMode = IndexDrop_KeepDocs;
    } else if (!dropCommand && RMUtil_StringEqualsCaseC(argv[2], "DD")) {
      dropMode = IndexDrop_DeleteDocs;
      if (SearchDisk_IsEnabledForValidation()) {
        return RedisModule_ReplyWithError(ctx, "DD is not supported in Redis Flex");
      }
    } else {
      return RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_ARG_UNRECOGNIZED));
    }
  }

  RS_ASSERT(!(dropMode == IndexDrop_DeleteDocs && SearchDisk_IsEnabledForValidation()));

  CurrentThread_SetIndexSpec(global_ref);

  // Save the index name for logging (before the index is freed)
  char *indexName = rm_strdup(IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog));

  SearchDisk_CloseSpec(ctx, sp, true);

  // A temporary index takes its documents with it regardless of the argument.
  if (sp->flags & Index_Temporary) {
    dropMode = IndexDrop_DeleteDocs;
  }
  sp->dropMode = dropMode;

  DropIndex_ReplicateDropIfExists(ctx, argv[1]);

  if (sp->dropMode == IndexDrop_DeleteDocs) {
    // We take a strong reference to the index, so it will not be freed
    // and we can still use it's doc table to delete the keys.
    StrongRef own_ref = StrongRef_Clone(global_ref);
    // We remove the index from the globals first, so it will not be found by the
    // delete key notification callbacks.
    Indexes_RemoveSpecFromGlobals(global_ref, false);

    DropIndex_UnlinkDocumentKeys(ctx, &sp->docs);

    // Return call's references
    CurrentThread_ClearIndexSpec();
    StrongRef_Release(own_ref);
  } else {
    // Without the free-resources thread the spec is freed inline on an unknown
    // thread, so prune here while we still hold a command context.
    if (!RSGlobalConfig.freeResourcesThread) {
      IndexSpec_PruneDocIdMetaOnDrop(ctx, sp);
    }
    Indexes_RemoveSpecFromGlobals(global_ref, true);
  }

  // Log index deletion
  RedisModule_Log(ctx, "notice", "Successfully dropped index %s", indexName);
  rm_free(indexName);

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

int DropIfExistsIndexCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  // at least one field, and number of field/text args must be even
  if (argc < 2 || argc > 3) {
    return RedisModule_WrongArity(ctx);
  }

  // Exact, like DropIndexCommand: this is how a drop replicates, so a replica must remove the same
  // index the primary did.
  IndexLoadOptions loadOpts = {.nameR = argv[1],
                               .flags = INDEXSPEC_LOAD_KEY_RSTRING | INDEXSPEC_LOAD_EXACT_NAME};
  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&loadOpts);
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }

  if (!checkEnterpriseACL(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  RedisModuleString *oldCommand = argv[0];
  if (RMUtil_StringEqualsCaseC(argv[0], CMD_FOR_COORDINATOR(RS_DROP_IF_X_CMD))) {
    const char *dropCmd = CMD_FOR_COORDINATOR(RS_DROP_CMD);
    argv[0] = RedisModule_CreateString(ctx, dropCmd, strlen(dropCmd));
  } else {
    const char *dropIndexCmd = CMD_FOR_COORDINATOR(RS_DROP_INDEX_CMD);
    argv[0] = RedisModule_CreateString(ctx, dropIndexCmd, strlen(dropIndexCmd));
  }
  int ret = DropIndexCommand(ctx, argv, argc);
  RedisModule_FreeString(ctx, argv[0]);
  argv[0] = oldCommand;
  return ret;
}

/**
 * FT.SYNADD <index> <term1> <term2> ...
 *
 * Add a synonym group to the given index. The synonym data structure is compose of synonyms
 * groups. Each Synonym group has a unique id. The SYNADD command creates a new synonym group with
 * the given terms and return its id.
 */
int SynAddCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  RedisModule_ReplyWithError(ctx, "No longer supported, use FT.SYNUPDATE");
  return REDISMODULE_OK;
}

/**
 * FT.SYNUPDATE <index> <group id> [SKIPINITIALSCAN] <term1> <term2> ...
 *
 * Update an already existing synonym group with the given terms.
 * It can be used only to add new terms to a synonym group.
 * Returns `OK` on success.
 */
int SynUpdateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc < 4) return RedisModule_WrongArity(ctx);

  const char *id = RedisModule_StringPtrLen(argv[2], NULL);

  StrongRef ref = Indexes_LoadIndexSpecUnsafe(RedisModule_StringPtrLen(argv[1], NULL));
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  if (!checkEnterpriseACL(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  CurrentThread_SetIndexSpec(ref);

  bool initialScan = true;
  int offset = 3;
  int loc = RMUtil_ArgIndex(SPEC_SKIPINITIALSCAN_STR, &argv[3], 1);
  if (loc == 0) {  // if doesn't exist, `-1` is returned
    initialScan = false;
    offset = 4;
  }

  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, sp);
  IndexSpec_LockWrite(sctx.spec);

  IndexSpec_InitializeSynonym(sp);

  SynonymMapResult ret = SynonymMap_UpdateRedisStr(sp->smap, argv + offset, argc - offset, id);
  if (ret == SYNONYM_MAP_ERR_MAX_TERMS) {
    IndexSpec_Unlock(sctx.spec);
    CurrentThread_ClearIndexSpec();
    return RedisModule_ReplyWithError(ctx, "Maximum synonym terms limit reached");
  } else if (ret == SYNONYM_MAP_ERR_MAX_GROUP_IDS) {
    IndexSpec_Unlock(sctx.spec);
    CurrentThread_ClearIndexSpec();
    return RedisModule_ReplyWithError(ctx, "Maximum group IDs per term limit reached");
  }

  if (initialScan) {
    IndexSpec_ScanAndReindex(ctx, ref);
  }

  IndexSpec_Unlock(sctx.spec);
  CurrentThread_ClearIndexSpec();

  RedisModule_ReplyWithSimpleString(ctx, "OK");

  RedisModule_ReplicateVerbatim(ctx);
  return REDISMODULE_OK;
}

/**
 * FT.SYNDUMP <index>
 *
 * Dump the synonym data structure in the following format:
 *    - term1
 *        - id1
 *        - id2
 *    - term2
 *        - id3
 *    - term3
 *        - id4
 */
int SynDumpCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc != 2) return RedisModule_WrongArity(ctx);

  const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
  StrongRef ref = Indexes_LoadIndexSpecUnsafe(idx);
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  // Verify ACL keys permission
  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  if (!sp->smap) {
    return RedisModule_ReplyWithMap(ctx, 0);
  }

  CurrentThread_SetIndexSpec(ref);

  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, sp);
  IndexSpec_LockRead(sctx.spec);

  size_t size;
  TermData **terms_data = SynonymMap_DumpAllTerms(sp->smap, &size);

  RedisModule_ReplyWithMap(ctx, size);

  for (int i = 0; i < size; ++i) {
    TermData *t_data = terms_data[i];
    RedisModule_ReplyWithStringBuffer(ctx, t_data->term, strlen(t_data->term));
    RedisModule_ReplyWithArray(ctx, array_len(t_data->groupIds));
    for (size_t j = 0; j < array_len(t_data->groupIds); ++j) {
      // do not return the ~
      RedisModule_ReplyWithStringBuffer(ctx, t_data->groupIds[j] + 1,
                                        strlen(t_data->groupIds[j] + 1));
    }
  }

  IndexSpec_Unlock(sctx.spec);
  CurrentThread_ClearIndexSpec();

  rm_free(terms_data);
  return REDISMODULE_OK;
}

// FT.ALTER <index> CONFIG SET <name> <value|DEFAULT> ..., with `ac` past CONFIG. Replicated as
// _FT._ALTERIFNX like SCHEMA ADD; applying it again, or DEFAULT again, leaves the same values,
// so it needs no IFNX probe.
static int alterIndexConfig(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, ArgsCursor *ac,
                            IndexSpec *sp) {
  if (!AC_AdvanceIfMatch(ac, "SET")) {
    return RedisModule_ReplyWithError(ctx, "CONFIG must be followed by SET");
  }
  if (sp->flags & Index_Temporary) {
    return RedisModule_ReplyWithError(ctx, "CONFIG SET is not supported on TEMPORARY indexes");
  }
  QueryError status = QueryError_Default();
  bool setsRunInterval = false;
  if (IndexGCSettings_ParseSet(ac, &sp->gcSettings, &setsRunInterval, &status) != REDISMODULE_OK) {
    return QueryError_ReplyAndClear(ctx, &status);
  }
  // A node started with search-no-gc has no GC context; it keeps the value for when the index
  // reaches a node that collects.
  if (setsRunInterval) {
    GCContext_OnIntervalChanged(sp->gc);
  }

  RedisModule_Log(ctx, "notice", "Successfully altered the config of index %s",
                  IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog));
  RedisModule_Replicate(ctx, CMD_FOR_COORDINATOR(RS_ALTER_IF_NX_CMD), "v", argv + 1,
                        (size_t)argc - 1);
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

static int AlterIndexInternalCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                                     bool ifnx) {
  ArgsCursor ac = {0};
  ArgsCursor_InitRString(&ac, argv + 1, argc - 1);

  // Need at least <cmd> <index> <subcommand> <args...>

  if (argc < 5) {
    return RedisModule_WrongArity(ctx);
  }
  QueryError status = QueryError_Default();

  const char *ixname = AC_GetStringNC(&ac, NULL);
  StrongRef ref = Indexes_LoadIndexSpecUnsafe(ixname);
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), ixname);
  }

  if (!checkEnterpriseACL(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, sp);

  bool initialScan = true;
  if (AC_AdvanceIfMatch(&ac, SPEC_SKIPINITIALSCAN_STR)) {
    initialScan = false;
  }

  // Before the IFNX probe below, which reads the next word as a field name.
  if (AC_AdvanceIfMatch(&ac, "CONFIG")) {
    if (!initialScan) {
      return RedisModule_ReplyWithError(ctx, SPEC_SKIPINITIALSCAN_STR " does not apply to CONFIG");
    }
    return alterIndexConfig(ctx, argv, argc, &ac, sp);
  }

  if (!AC_AdvanceIfMatch(&ac, "SCHEMA")) {
    return RedisModule_ReplyWithError(ctx, "ALTER must be followed by SCHEMA or CONFIG");
  }

  if (!AC_AdvanceIfMatch(&ac, "ADD")) {
    return RedisModule_ReplyWithError(ctx, "Unknown action passed to ALTER SCHEMA");
  }

  if (!AC_NumRemaining(&ac)) {
    return RedisModule_ReplyWithError(ctx, "No fields provided");
  }

  CurrentThread_SetIndexSpec(ref);

  if (ifnx) {
    const char *fieldName;
    size_t fieldNameSize;

    AC_GetString(&ac, &fieldName, &fieldNameSize, AC_F_NOADVANCE);
    IndexSpec_LockRead(sctx.spec);
    const FieldSpec *field_exists = IndexSpec_GetFieldWithLength(sp, fieldName, fieldNameSize);
    IndexSpec_Unlock(sctx.spec);

    if (field_exists) {
      RedisModule_Replicate(ctx, CMD_FOR_COORDINATOR(RS_ALTER_IF_NX_CMD), "v", argv + 1, (size_t)argc - 1);
      CurrentThread_ClearIndexSpec();
      return RedisModule_ReplyWithSimpleString(ctx, "OK");
    }
  }
  IndexSpec_LockWrite(sctx.spec);
  const t_fieldIndex addedFieldsStart = sp->numFields;
  int addFieldsOk = IndexSpec_AddFields(ref, sp, ctx, &ac, &status);

  // if adding the fields has failed we return without updating statistics.
  if (QueryError_HasError(&status)) {
    IndexSpec_Unlock(sctx.spec);
    CurrentThread_ClearIndexSpec();
    return QueryError_ReplyAndClear(ctx, &status);
  }

  if (addFieldsOk && initialScan) {
    IndexSpec_ScanAndReindexForAlter(ctx, ref, addedFieldsStart);
  }

  IndexSpec_Unlock(sctx.spec);
  CurrentThread_ClearIndexSpec();

  // Log successful index alteration
  RedisModule_Log(ctx, "notice", "Successfully altered index %s",
                  IndexSpec_FormatName(sp, RSGlobalConfig.hideUserDataFromLog));

  RedisModule_Replicate(ctx, CMD_FOR_COORDINATOR(RS_ALTER_IF_NX_CMD), "v", argv + 1, (size_t)argc - 1);
  return RedisModule_ReplyWithSimpleString(ctx, "OK");

}

/* FT.ALTER */
int AlterIndexIfNXCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return AlterIndexInternalCommand(ctx, argv, argc, true);
}

int AlterIndexCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return AlterIndexInternalCommand(ctx, argv, argc, false);
}

static int aliasAddCommon(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                          QueryError *error, bool skipIfExists) {
  size_t length = 0;
  const char *rawAlias = RedisModule_StringPtrLen(argv[1], &length);
  // Alias lookups take the name as a C string, so an alias holding a NUL could never be reached.
  // Older versions accepted such aliases, so a replay of their FT.ALIASADD must still succeed.
  if (memchr(rawAlias, '\0', length) && !IsReplayedCommand(ctx)) {
    QueryError_SetError(error, QUERY_ERROR_CODE_PARSE_ARGS, "Alias must not contain NUL bytes");
    return REDISMODULE_ERR;
  }
  ArgsCursor ac = {0};
  ArgsCursor_InitRString(&ac, argv + 1, argc - 1);
  IndexLoadOptions loadOpts = {
      .nameR = argv[2],
      .flags = INDEXSPEC_LOAD_NOALIAS | INDEXSPEC_LOAD_KEY_RSTRING};
  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&loadOpts);
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    QueryError_SetError(error, QUERY_ERROR_CODE_NO_INDEX, "Unknown index name (or name is an alias itself)");
    return REDISMODULE_ERR;
  }

  if (!checkEnterpriseACL(ctx, sp)) {
    QueryError_SetError(error, QUERY_ERROR_CODE_GENERIC, NOPERM_ERR);
    return REDISMODULE_ERR;
  }

  CurrentThread_SetIndexSpec(ref);

  HiddenString *alias = NewHiddenString(rawAlias, length, false);
  if (dictFetchValue(specDict_g, alias)) {
    HiddenString_Free(alias, false);
    QueryError_SetCode(error, QUERY_ERROR_CODE_ALIAS_CONFLICT);
    CurrentThread_ClearIndexSpec();
    return REDISMODULE_ERR;
  }
  StrongRef alias_ref = IndexAlias_Get(alias);
  int rc = REDISMODULE_OK;
  if (!skipIfExists || !StrongRef_Equals(alias_ref, ref)) {
    rc = IndexAlias_Add(alias, ref, 0, error);
  }
  HiddenString_Free(alias, false);
  CurrentThread_ClearIndexSpec();
  return rc;
}

static int AliasAddCommandCommon(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                                 bool ifNx) {
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }
  QueryError e = QueryError_Default();
  if (aliasAddCommon(ctx, argv, argc, &e, ifNx) != REDISMODULE_OK) {
    return QueryError_ReplyAndClear(ctx, &e);
  } else {
    RedisModule_Replicate(ctx, CMD_FOR_COORDINATOR(RS_ALIASADD_IF_NX), "v", argv + 1, (size_t)argc - 1);
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
}

static int AliasAddCommandIfNX(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return AliasAddCommandCommon(ctx, argv, argc, true);
}

// FT.ALIASADD <NAME> <TARGET>
static int AliasAddCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return AliasAddCommandCommon(ctx, argv, argc, false);
}

static int AliasDelCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }
  IndexLoadOptions lOpts = {.nameR = argv[1],
                            .flags = INDEXSPEC_LOAD_KEY_RSTRING | INDEXSPEC_LOAD_EXACT_NAME};
  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&lOpts);
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    return RedisModule_ReplyWithError(ctx, "Alias does not exist");
  }

  // On Enterprise, we validate ACL permission to the index
  if (!checkEnterpriseACL(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  CurrentThread_SetIndexSpec(ref);

  size_t length = 0;
  const char *rawAlias = RedisModule_StringPtrLen(argv[1], &length);
  HiddenString *alias = NewHiddenString(rawAlias, length, false);
  QueryError status = QueryError_Default();
  const int rc = IndexAlias_Del(alias, ref, 0, &status);
  HiddenString_Free(alias, false);
  if (rc != REDISMODULE_OK) {
    CurrentThread_ClearIndexSpec();
    return QueryError_ReplyAndClear(ctx, &status);
  } else {
    RedisModule_Replicate(ctx, CMD_FOR_COORDINATOR(RS_ALIASDEL_IF_X), "v", argv + 1, (size_t)argc - 1);
    CurrentThread_ClearIndexSpec();
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
}

static int AliasDelIfExCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }
  IndexLoadOptions lOpts = {.nameR = argv[1],
                            .flags = INDEXSPEC_LOAD_KEY_RSTRING | INDEXSPEC_LOAD_EXACT_NAME};
  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&lOpts);
  if (!StrongRef_Get(ref)) {
    return RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
  return AliasDelCommand(ctx, argv, argc);
}

static int AliasUpdateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc != 3) {
    return RedisModule_WrongArity(ctx);
  }

  QueryError status = QueryError_Default();
  IndexLoadOptions lOpts = {.nameR = argv[1],
                            .flags = INDEXSPEC_LOAD_KEY_RSTRING | INDEXSPEC_LOAD_EXACT_NAME};
  StrongRef Orig_ref = Indexes_LoadIndexSpecUnsafeEx(&lOpts);
  IndexSpec *spOrig = StrongRef_Get(Orig_ref);
  size_t length = 0;
  const char* rawAlias = RedisModule_StringPtrLen(argv[1], &length);
  HiddenString *alias = NewHiddenString(rawAlias, length, false);
  if (spOrig) {
    // On Enterprise, we validate ACL permission to the index
    if (!checkEnterpriseACL(ctx, spOrig)) {
      HiddenString_Free(alias, false);
      return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
    }
    CurrentThread_SetIndexSpec(Orig_ref);
    if (IndexAlias_Del(alias, Orig_ref, 0, &status) != REDISMODULE_OK) {
      HiddenString_Free(alias, false);
      CurrentThread_ClearIndexSpec();
      return QueryError_ReplyAndClear(ctx, &status);
    }
    CurrentThread_ClearIndexSpec();
  }
  int rc = 0;
  if (aliasAddCommon(ctx, argv, argc, &status, false) != REDISMODULE_OK) {
    // Add back the previous index. This shouldn't fail
    if (spOrig) {
      QueryError e2 = QueryError_Default();
      IndexAlias_Add(alias, Orig_ref, 0, &e2);
      QueryError_ClearError(&e2);
    }
    rc = QueryError_ReplyAndClear(ctx, &status);
  } else {
    RedisModule_ReplicateVerbatim(ctx);
    rc = RedisModule_ReplyWithSimpleString(ctx, "OK");
  }
  HiddenString_Free(alias, false);
  return rc;
}

// FT.ALIASLIST <index>
// Returns all aliases for the given index.
// Only accepts index names, not aliases (INDEXSPEC_LOAD_NOALIAS).
int AliasListCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc != 2) {
    return RedisModule_WrongArity(ctx);
  }

  IndexLoadOptions lOpts = {.nameR = argv[1],
                            .flags = INDEXSPEC_LOAD_NOALIAS | INDEXSPEC_LOAD_KEY_RSTRING};
  StrongRef ref = Indexes_LoadIndexSpecUnsafeEx(&lOpts);
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  if (!ACLUserMayAccessIndex(ctx, sp)) {
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  CurrentThread_SetIndexSpec(sp->own_ref);

  size_t count = array_len(sp->aliases);
  RedisModule_ReplyWithSet(ctx, count);
  for (size_t i = 0; i < count; i++) {
    size_t len;
    const char *alias = HiddenString_GetUnsafe(sp->aliases[i], &len);
    RedisModule_ReplyWithStringBuffer(ctx, alias, len);
  }

  CurrentThread_ClearIndexSpec();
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

// Shard-side _FT._LIST; WITHCLUSTERSTATE replies the diagnostic payload the reducer consumes.
int IndexListInternal(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc > 2) {
    return RedisModule_WrongArity(ctx);
  }

  if (argc < 2) {
    RedisModule_Reply _reply = RedisModule_NewReply(ctx);
    Indexes_List(&_reply, false);
    return REDISMODULE_OK;
  }

  // argc == 2
  if (!RMUtil_StringEqualsCaseC(argv[1], "WITHCLUSTERSTATE")) {
    return RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_ARG_UNRECOGNIZED));
  }

  return IndexList_ReplyLocalPayload(ctx);
}

// Restore an index schema from the given string.
// Currently behaves as FT._CREATEIFNX (No error if index exists).
// FT._RESTOREIFNX SCHEMA {encode version} {schema string}
int RestoreSchema(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc != 4) {
    return RedisModule_WrongArity(ctx);
  }

  long long encodeVersion;
  if (RedisModule_StringToLongLong(argv[2], &encodeVersion) != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "ERRBADVAL Invalid encoding version");
  }

  IndexSpec *sp = IndexSpec_Deserialize(argv[3], encodeVersion);
  int rc = Indexes_StoreSpecAfterRdbLoad(sp);

  if (rc != REDISMODULE_OK) {
    return RedisModule_ReplyWithError(ctx, "ERRBADVAL Failed to deserialize schema");
  }

  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

int RegisterRestoreIfNxCommands(RedisModuleCtx *ctx, RedisModuleCommand *restoreCmd) {
  int rc;

  const char *schema_flags = RS_UsesProxyCoordination() ? "write "CMD_PROXY_FILTERED : "write "CMD_INTERNAL;
  rc = RedisModule_CreateSubcommand(restoreCmd, "SCHEMA", RestoreSchema, schema_flags, 0, 0, 0);
  if (rc != REDISMODULE_OK) return rc;

  return REDISMODULE_OK;
}

#define RM_TRY_F(f, ...)                                                       \
  if (f(__VA_ARGS__) == REDISMODULE_ERR) {                                     \
    RedisModule_Log(ctx, "warning", "Could not run " #f "(" #__VA_ARGS__ ")"); \
    return REDISMODULE_ERR;                                                    \
  } else {                                                                     \
    RedisModule_Log(ctx, "verbose", "Successfully executed " #f);              \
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

bool RS_IsEnterpriseServer(void) {
  return isEnterprise;
}

int CheckSupportedVestion() {
  if (CompareVersions(redisVersion, supportedVersion) < 0) {
    return REDISMODULE_ERR;
  }
  return REDISMODULE_OK;
}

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

static int SetDontCacheInfo(RedisModuleCommand *cmd) {
  const RedisModuleCommandInfo info = {
    .version = REDISMODULE_COMMAND_INFO_VERSION,
    .tips = "dont_cache",
  };
  return RedisModule_SetCommandInfo(cmd, &info);
}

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

static int CreateSearchCommand(RedisModuleCtx *ctx, const SearchCommand *details) {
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

/** A dummy command handler, for commands that are disabled when running the module in OSS
 * clusters
 * when it is not an internal OSS build. */
int DisabledCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return RedisModule_ReplyWithError(ctx, "Module Disabled in Open Source Redis");
}

// Proxy coordinator builds retain their existing runtime guard.
static RedisModuleCmdFunc SafeCmd(RedisModuleCmdFunc f) {
#ifdef RS_PROXY_COORDINATOR
  if (RS_IsEnterpriseServer() && !RS_UsesProxyCoordination()) {
    return DisabledCommandHandler;
  }
#endif
  return f;
}

static int DiskDisabledCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UNUSED(argc);
  const char *command = RedisModule_StringPtrLen(argv[0], NULL);
  return RedisModule_ReplyWithErrorFormat(ctx, "%s is not supported in Redis Flex", command);
}

static RedisModuleCmdFunc DiskDisabledCmd(RedisModuleCmdFunc f) {
  if (SearchDisk_IsEnabledForValidation()) {
    return &DiskDisabledCommandHandler;
  }
  return f;
}

#define CONFIG_SUBCOMMANDS(command_, func_, readonly_)                                                                                                                           \
  SubCommand subcommands[] = {                                                                                                                                      \
    {.name = "GET", .fullName = command_ "|GET", .flags = readonly_, .handler = func_, .setCommandInfo = SetFtConfigGetInfo, .position = {0, 0, 0}},    \
    {.name = "SET", .fullName = command_ "|SET", .flags = "write", .handler = func_, .setCommandInfo = SetFtConfigSetInfo, .position = {0, 0, 0}},       \
    {.name = "HELP", .fullName = command_ "|HELP", .flags = readonly_, .handler = func_, .setCommandInfo = SetFtConfigHelpInfo, .position = {0, 0, 0}}, \
  }

#define RS_READ_ONLY_FLAGS_DEFAULT RS_IsEnterpriseServer() ? "readonly " CMD_PROXY_FILTERED : "readonly"
static int RegisterConfigSubCommands(RedisModuleCtx* ctx, RedisModuleCommand *configCommand) {
  CONFIG_SUBCOMMANDS(RS_CONFIG, ConfigCommand, RS_READ_ONLY_FLAGS_DEFAULT);
  return CreateSubCommands(ctx, configCommand, subcommands, sizeof(subcommands) / sizeof(SubCommand));
}

static int RegisterCoordConfigSubCommands(RedisModuleCtx* ctx, RedisModuleCommand *configCommand) {
  RedisModuleCmdFunc func = SafeCmd(ConfigCommand);
  CONFIG_SUBCOMMANDS("FT.CONFIG", func, "readonly");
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

static int RegisterCursorCommands(RedisModuleCtx* ctx, RedisModuleCommand *cursorCommand);

static int CreateSearchCommands(RedisModuleCtx *ctx, const SearchCommand *commands, size_t count) {
  for (size_t i = 0; i < count; i++) {
    const SearchCommand *command = &commands[i];
    if (CreateSearchCommand(ctx, command) != REDISMODULE_OK) {
      RedisModule_Log(ctx, "warning", "Could not create search command %s", command->name);
      return REDISMODULE_ERR;
    }
  }
  return REDISMODULE_OK;
}

#define DEFINE_COMMAND_KEYS(firstkey_, lastkey_, keystep_) \
  (CommandKeys){.firstkey = firstkey_, .lastkey = lastkey_, .keystep = keystep_}

#define DEFINE_COMMAND(name_, func_, flags_, callback_, callback_type_, acl_, register_condition_, keys_, internal_) \
  { .name = name_, .flags = flags_, .shouldRegister = register_condition_,                                \
    .aclCategories = acl_, .handler = func_, .callback.ptr = callback_,                                   \
    .selectedCallbackType = callback_type_,                                                               \
    .position = keys_, .internal = internal_ }

// Helper function to register commands that write arbitrary keys
// Attempt to use an additional flag `touches-arbitrary-keys` and if this fails, falls back to the original flags.
static int CreateArbitraryWriteSearchCommands(RedisModuleCtx *ctx, const SearchCommand *commands, size_t count) {
  for (size_t i = 0; i < count; i++) {
    const SearchCommand *command = &commands[i];
    if (!command->shouldRegister) {
      continue;
    }

    // First try with touches-arbitrary-keys flag
    char flagsWithArbitrary[256];
    snprintf(flagsWithArbitrary, sizeof(flagsWithArbitrary), "%s touches-arbitrary-keys", command->flags);

    SearchCommand modifiedCommand = *command;
    modifiedCommand.flags = flagsWithArbitrary;

    if (CreateSearchCommand(ctx, &modifiedCommand) == REDISMODULE_OK) {
      continue; // Success with touches-arbitrary-keys
    }

    // Fallback: try with original flags
    if (CreateSearchCommand(ctx, command) != REDISMODULE_OK) {
      RedisModule_Log(ctx, "warning", "Could not create search command %s", command->name);
      return REDISMODULE_ERR;
    }
    RedisModule_Log(ctx, "notice", "Registered command %s with fallback flags: %s", command->name, command->flags);
  }
  return REDISMODULE_OK;
}

int RSShardedHybridCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
return hybridCommandHandler(ctx, argv, argc, true, EXEC_NO_FLAGS, NULL);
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

static void coordinatorLoadingEvent(RedisModuleCtx *ctx, RedisModuleEvent event,
                                    uint64_t subevent, void *data) {
  switch (subevent) {
    case REDISMODULE_SUBEVENT_LOADING_RDB_START:
    case REDISMODULE_SUBEVENT_LOADING_AOF_START:
    case REDISMODULE_SUBEVENT_LOADING_REPL_START:
      CursorList_Empty(&g_CursorsListCoord);
      // Refresh the query memory limit when Redis enters its loading grace period.
      QueryMemory_UpdateOomThreshold();
      break;
    case REDISMODULE_SUBEVENT_LOADING_ENDED:
    case REDISMODULE_SUBEVENT_LOADING_FAILED:
      QueryMemory_UpdateOomThreshold();
      break;
  }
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
    RM_TRY_F(Indexes_RegisterType, ctx);
    RM_TRY_F(RegisterLegacyTypes, ctx);
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Loading, RDB_LoadingEvent);
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_LoadingProgress, LoadingProgressCallback);
  } else {
    RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Loading, coordinatorLoadingEvent);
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
    DEFINE_COMMAND(RS_CURSOR_CMD,    NULL,                     "readonly"                , RegisterCursorCommands,    SUBSCRIBE_SUBCOMMANDS, "read",                 indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_DEBUG,         NULL,                     RS_READ_ONLY_FLAGS_DEFAULT, indexerEnabled ? RegisterAllDebugCommands : RegisterCoordinatorOnlyDebugCommands,  SUBSCRIBE_SUBCOMMANDS, "admin slow dangerous",                true,             indexOnlyCmdArgs, false),
    DEFINE_COMMAND(RS_SPELL_CHECK,   DiskDisabledCmd(SpellCheckCommand),        "readonly"                , SetFtSpellcheckInfo,       SET_COMMAND_INFO,      "",                     indexerEnabled,             indexOnlyCmdArgs, true),
    DEFINE_COMMAND(RS_CONFIG,        NULL,                     RS_READ_ONLY_FLAGS_DEFAULT, RegisterConfigSubCommands, SUBSCRIBE_SUBCOMMANDS, "admin",                true,             indexOnlyCmdArgs, false),
  };

  if (CreateSearchCommands(ctx, commands, sizeof(commands) / sizeof(commands[0])) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }
  // Special cases: Register drop commands which write to arbitrary keys
  SearchCommand arbitraryWriteCommands[] = {
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_DROP_CMD),            DropIndexCommand,         "write", NULL,                NONE,             "write slow dangerous", indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_DROP_INDEX_CMD),      DropIndexCommand,         "write", SetFtDropindexInfo,  SET_COMMAND_INFO, "write slow dangerous", indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_DROP_IF_X_CMD),       DropIfExistsIndexCommand, "write", NULL,                NONE,             "write slow dangerous", indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_DROP_INDEX_IF_X_CMD), DropIfExistsIndexCommand, "write", NULL,                NONE,             "write slow dangerous", indexerEnabled, indexOnlyCmdArgs, !proxy_coord),
  };

  if (CreateArbitraryWriteSearchCommands(ctx, arbitraryWriteCommands, sizeof(arbitraryWriteCommands) / sizeof(arbitraryWriteCommands[0])) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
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

// A reducer that just merges N sets of strings by chaining them into one big array with no
// duplicates

int uniqueStringsReducer(struct MRCtx *mc, int count, MRReply **replies) {
  RedisModuleCtx *ctx = MRCtx_GetRedisCtx(mc);
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;

  MRReply *err = NULL;

  TrieMap *dict = NewTrieMap();
  int nArrs = 0;
  // Add all the set elements into the dedup dict
  for (int i = 0; i < count; i++) {
    if (replies[i] && (MRReply_Type(replies[i]) == MR_REPLY_ARRAY
    || MRReply_Type(replies[i]) == MR_REPLY_SET)) {
      nArrs++;
      for (size_t j = 0; j < MRReply_Length(replies[i]); j++) {
        size_t sl = 0;
        const char *s = MRReply_String(MRReply_ArrayElement(replies[i], j), &sl);
        if (s && sl) {
          TrieMap_Add(dict, s, sl, NULL, NULL);
        }
      }
    } else if (MRReply_Type(replies[i]) == MR_REPLY_ERROR && err == NULL) {
      err = replies[i];
    }
  }

  char *s = NULL;
  tm_len_t sl = 0;
  void *p = NULL;
  TrieMapIterator *it = NULL;

  // if there are no values - either reply with an empty set or an error
  if (TrieMap_NUniqueKeys(dict) == 0) {

    if (nArrs > 0) {
      // the sets were empty - return an empty set
      RedisModule_Reply_Set(reply);
      RedisModule_Reply_SetEnd(reply);
    } else {
      RedisModule_ReplyWithError(ctx, err ? MRReply_String(err, NULL) : "Could not perform query");
    }
    goto cleanup;
  }

  // Iterate the dict and reply with all values
  RedisModule_Reply_Set(reply);
    it = TrieMap_Iterate(dict);
    while (TrieMapIterator_Next(it, &s, &sl, &p)) {
      RedisModule_Reply_StringBuffer(reply, s, sl);
    }
    TrieMapIterator_Free(it);
  RedisModule_Reply_SetEnd(reply);

cleanup:
  TrieMap_Free(dict, NULL);
  RedisModule_EndReply(reply);

  return REDISMODULE_OK;
}

// A reducer that just merges N arrays of the same length, selecting the first non NULL reply from
// each

int mergeArraysReducer(struct MRCtx *mc, int count, MRReply **replies) {
  RedisModuleCtx *ctx = MRCtx_GetRedisCtx(mc);
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;

  for (size_t i = 0; i < count; ++i) {
    if (MRReply_Type(replies[i]) == MR_REPLY_ERROR) {
      // we got an error reply, something goes wrong so we return the error to the user.
      int rc = MR_ReplyWithMRReply(reply, replies[i]);
      RedisModule_EndReply(reply);
      return rc;
    }
  }

  int j = 0;
  int stillValid;
  do {
    // the number of still valid arrays in the response
    stillValid = 0;

    for (int i = 0; i < count; i++) {
      // if this is not an array - ignore it
      if (MRReply_Type(replies[i]) != MR_REPLY_ARRAY) continue;
      // if we've overshot the array length - ignore this one
      if (MRReply_Length(replies[i]) <= j) continue;
      // increase the number of valid replies
      stillValid++;

      // get the j element of array i
      MRReply *ele = MRReply_ArrayElement(replies[i], j);
      // if it's a valid response OR this is the last array we are scanning -
      // add this element to the merged array
      if (MRReply_Type(ele) != MR_REPLY_NIL || i + 1 == count) {
        // if this is the first reply - we need to crack open a new array reply
        if (j == 0) {
          RedisModule_Reply_Array(reply);
        }

        MR_ReplyWithMRReply(reply, ele);
        j++;
        break;
      }
    }
  } while (stillValid > 0);

  // j 0 means we could not process a single reply element from any reply
  if (j == 0) {
    int rc = RedisModule_Reply_Error(reply, "Could not process replies");
    RedisModule_EndReply(reply);
    return rc;
  }
  RedisModule_Reply_ArrayEnd(reply);

  RedisModule_EndReply(reply);
  return REDISMODULE_OK;
}

// a reducer that expects "OK" reply for all replies, and stops at the first error and returns it
int allOKReducer(struct MRCtx *mc, int count, MRReply **replies) {
  RedisModuleCtx *ctx = MRCtx_GetRedisCtx(mc);
  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  bool isIntegerReply = false, isDoubleReply = false;
  long long integerReply = 0;
  double doubleReply = 0;

  if (count == 0) {
    RedisModule_Reply_Error(reply, "Could not distribute command");
    goto end;
  }
  for (int i = 0; i < count; i++) {
    if (MRReply_Type(replies[i]) == MR_REPLY_ERROR) {
      MR_ReplyWithMRReply(reply, replies[i]);
      goto end;
    }
    if (MRReply_Type(replies[i]) == MR_REPLY_INTEGER) {
      long long n = MRReply_Integer(replies[i]);
      if (!isIntegerReply) {
        integerReply = n;
        isIntegerReply = true;
      } else if (n != integerReply) {
        RedisModule_Reply_SimpleString(reply, "not all results are the same");
        goto end;
      }
    } else if (MRReply_Type(replies[i]) == MR_REPLY_DOUBLE) {
      double n = MRReply_Double(replies[i]);
      if (!isDoubleReply) {
        doubleReply = n;
        isDoubleReply = true;
      } else if (n != doubleReply) {
        RedisModule_Reply_SimpleString(reply, "not all results are the same");
        goto end;
      }
    }
  }

  if (isIntegerReply) {
    RedisModule_Reply_LongLong(reply, integerReply);
  } else if (isDoubleReply) {
    RedisModule_Reply_Double(reply, doubleReply);
  } else {
    RedisModule_Reply_SimpleString(reply, "OK");
  }

end:
  RedisModule_EndReply(reply);
  return REDISMODULE_OK;
}

specialCaseCtx* SpecialCaseCtx_New() {
  specialCaseCtx* ctx = rm_calloc(1, sizeof(specialCaseCtx));
  return ctx;
}

void SpecialCaseCtx_Free(specialCaseCtx* ctx) {
  if (!ctx) return;
  if(ctx->specialCaseType == SPECIAL_CASE_KNN) {
    QueryNode_Free(ctx->knn.queryNode);
  } else if(ctx->specialCaseType == SPECIAL_CASE_SORTBY) {
    rm_free((void*)ctx->sortby.sortKey);
  }
  rm_free(ctx);
}

static searchRequestCtx* searchRequestCtx_New(void) {
  return rm_calloc(1, sizeof(searchRequestCtx));
}

void searchRequestCtx_Free(searchRequestCtx *r) {
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("CoordSearchRequestFree");
#endif
  CoordSearchReducer_Free(r);
  if(r->specialCases) {
    size_t specialCasesLen = array_len(r->specialCases);
    for(size_t i = 0; i< specialCasesLen; i ++) {
      specialCaseCtx* ctx = r->specialCases[i];
      SpecialCaseCtx_Free(ctx);
    }
    array_free(r->specialCases);
  }
  if(r->requiredFields) {
    array_free(r->requiredFields);
  }
  IndexSpecCache_Decref(r->definition);
  if (r->spec_ref.rm) {
    WeakRef_Release(r->spec_ref);
  }
  QueryRequest_Destroy(&r->base);
  if (r->mrctx) {
    MRCtx_DecrRef(r->mrctx);
  }
  rm_free(r);
}


int rscParseProfile(searchRequestCtx *req, RedisModuleString **argv) {
  req->profileArgs = 0;
  if (RMUtil_ArgIndex("FT.PROFILE", argv, 1) != -1) {
    req->profileArgs += 2;
    rs_wall_clock_init(&req->profileClock);
    if (RMUtil_ArgIndex("LIMITED", argv + 3, 1) != -1) {
      req->profileLimited = 1;
      req->profileArgs++;
    }
    if (RMUtil_ArgIndex("QUERY", argv + 3, 2) == -1) {
      return REDISMODULE_ERR;
    }
  }
  return REDISMODULE_OK;
}

void setKNNSpecialCase(searchRequestCtx *req, specialCaseCtx *knn_ctx) {
  if(!req->specialCases) {
    req->specialCases = array_new(specialCaseCtx*, 1);
  }
  array_append(req->specialCases, knn_ctx);
  // Default: No SORTBY is given, or SORTBY is given by other field
  // When first sorting by different field, the topk vectors should be passed to the coordinator heap
  knn_ctx->knn.shouldSort = true;
  // We need to get K results from the shards
  // For example the command request SORTBY text_field LIMIT 2 3
  // In this case the top 5 results relevant for this sort might be the in the last 5 results of the TOPK
  long long requestedResultsCount = req->requestedResultsCount;
  req->requestedResultsCount = MAX(knn_ctx->knn.k, requestedResultsCount);
  if(array_len(req->specialCases) > 1) {
    specialCaseCtx* optionalSortCtx = req->specialCases[0];
    if(optionalSortCtx->specialCaseType == SPECIAL_CASE_SORTBY) {
      if(strcmp(optionalSortCtx->sortby.sortKey, knn_ctx->knn.fieldName) == 0){
        // If SORTBY is done by the vector score field, the coordinator will do it and no special operation is needed.
        knn_ctx->knn.shouldSort = false;
        // The requested results should be at most K
        req->requestedResultsCount = MIN(knn_ctx->knn.k, requestedResultsCount);
      }
    }
  }
}


// Prepare a TOPK special case, return a context with the required KNN fields if query is
// valid and contains KNN section, NULL otherwise (and set proper error in *status* if error
// was found).
specialCaseCtx *prepareOptionalTopKCase(const char *query_string, size_t query_len, dict *params, uint dialectVersion, QueryError *status) {
  QueryNode* queryNode = NULL;
  RedisSearchCtx sctx = {0};
  RSSearchOptions opts = {0};
  opts.params = params;
  QueryParseCtx qpCtx = {.raw = query_string,
                         .len = query_len,
                         .sctx = &sctx,
                         .opts = &opts,
                         .status = status,
#ifdef PARSER_DEBUG
                         .trace_log = NULL
#endif
  };

  // KNN queries are parsed only on dialect versions >=2
  queryNode = RSQuery_ParseRaw_v2(&qpCtx);
  QueryParseCtx_Cleanup(&qpCtx);
  if (QueryError_HasError(status) || queryNode == NULL) {
    // Query parsing failed.
    goto cleanup;
  }
  if (QueryNode_NumParams(queryNode) > 0 && !params) {
    // Query expects params, but no params were given.
    goto cleanup;
  }
  if (QueryNode_NumParams(queryNode) > 0) {
      int ret = QueryNode_EvalParamsCommon(params, queryNode, dialectVersion, status);
      if (ret != REDISMODULE_OK || QueryError_HasError(status)) {
        // Params evaluation failed.
        goto cleanup;
      }
  }

  if (queryNode->type == QN_VECTOR) {
    QueryVectorNode queryVectorNode = queryNode->vn;
    size_t k = queryVectorNode.vq->knn.k;
    if (k > MAX_KNN_K) {
      QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_LIMIT, VECSIM_KNN_K_TOO_LARGE_ERR_MSG ", max supported K value is %zu", MAX_KNN_K);
      goto cleanup;
    }
    specialCaseCtx *ctx = SpecialCaseCtx_New();
    ctx->knn.k = k;
    ctx->knn.fieldName = queryNode->opts.distField ? queryNode->opts.distField : queryVectorNode.vq->scoreField;
    ctx->knn.pq = NULL;
    ctx->knn.queryNode = queryNode;  // take ownership
    ctx->specialCaseType = SPECIAL_CASE_KNN;
    return ctx;
  }

cleanup:
  if (queryNode) {
    QueryNode_Free(queryNode);
  }
  return NULL;
}

int rscParseRequest(searchRequestCtx *req, RedisModuleString **argv, int argc, QueryError *status) {
  rs_wall_clock_init(&req->initClock);

  if (rscParseProfile(req, argv) != REDISMODULE_OK) {
    // Missing QUERY keyword is the only error that can occur in rscParseProfile
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "The QUERY keyword is expected");
    return REDISMODULE_ERR;
  }

  int argvOffset = 2 + req->profileArgs;
  if (argvOffset >= argc) {
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "No query string provided");
    return REDISMODULE_ERR;
  }
  req->base.args.queryOffset = argvOffset++;
  req->limit = 10;
  req->offset = 0;
  req->specialCases = NULL;
  req->requiredFields = NULL;
  req->withSortby = false;
  req->format = QEXEC_FORMAT_DEFAULT;

  // Single-pass argument parsing using ArgsCursor and ACArgSpec
  // This replaces multiple RMUtil_ArgExists/RMUtil_ArgIndex/RMUtil_ParseArgsAfter calls
  // with a single O(n) iteration through the arguments.
  int withScores = 0;
  int withExplainScores = 0;
  int withSortingKeys = 0;
  int noContent = 0;
  int withPayload = 0;
  long long numReturns = -1;  // -1 means RETURN was not specified
  ArgsCursor limitArgs = {0};
  ArgsCursor sortbyArgs = {0};
  ArgsCursor dialectArgs = {0};
  ArgsCursor formatArgs = {0};

  // Note: SORTBY captures only the field name. ASC/DESC is checked separately
  // because it's optional and we don't want to fail if it's missing.
  ACArgSpec specs[] = {
    {.name = "WITHSCORES",    .type = AC_ARGTYPE_BOOLFLAG, .target = &withScores},
    {.name = "EXPLAINSCORE",  .type = AC_ARGTYPE_BOOLFLAG, .target = &withExplainScores},
    {.name = "WITHSORTKEYS",  .type = AC_ARGTYPE_BOOLFLAG, .target = &withSortingKeys},
    {.name = "NOCONTENT",     .type = AC_ARGTYPE_BOOLFLAG, .target = &noContent},
    {.name = "WITHPAYLOADS",  .type = AC_ARGTYPE_BOOLFLAG, .target = &withPayload},
    {.name = "RETURN",        .type = AC_ARGTYPE_LLONG,    .target = &numReturns},
    {.name = "LIMIT",         .type = AC_ARGTYPE_SUBARGS_N, .target = &limitArgs, .slicelen = 2},
    {.name = "SORTBY",        .type = AC_ARGTYPE_SUBARGS_N, .target = &sortbyArgs, .slicelen = 1},
    {.name = "DIALECT",       .type = AC_ARGTYPE_SUBARGS_N, .target = &dialectArgs, .slicelen = 1},
    {.name = "FORMAT",        .type = AC_ARGTYPE_SUBARGS_N, .target = &formatArgs, .slicelen = 1},
    {NULL}  // Sentinel
  };

  ArgsCursor ac;
  ArgsCursor_InitRString(&ac, argv + argvOffset, argc - argvOffset);
  // Parse all known arguments in a single pass. Unknown arguments are skipped.
  // AC_ParseArgSpec returns AC_ERR_ENOENT for unknown args, which we handle by advancing.
  while (!AC_IsAtEnd(&ac)) {
    ACArgSpec *errSpec = NULL;
    int rv = AC_ParseArgSpec(&ac, specs, &errSpec);
    if (rv == AC_ERR_ENOENT) {
      // Unknown argument - skip it and continue
      AC_Advance(&ac);
    } else if (rv != AC_OK) {
      // Parse error (e.g., missing value for an argument)
      if (errSpec && errSpec->name) {
        QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS, "Need an argument for %s", errSpec->name);
      } else {
        QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "Error parsing arguments");
      }
      return REDISMODULE_ERR;
    }
  }

  // Apply parsed values to request context
  req->withScores = withScores;
  req->withExplainScores = withExplainScores;
  req->withSortingKeys = withSortingKeys;
  req->noContent = noContent;
  req->withPayload = withPayload;

  // if RETURN 0 was specified, treat as NOCONTENT
  if (!req->noContent && numReturns >= 0 && numReturns <= 0) {
    req->noContent = 1;
  }

  // Parse LIMIT offset and count from captured sub-arguments
  if (AC_IsInitialized(&limitArgs) && limitArgs.argc >= 2) {
    AC_GetLongLong(&limitArgs, &req->offset, 0);
    AC_GetLongLong(&limitArgs, &req->limit, 0);
  }
  if (req->limit < 0 || req->offset < 0) {
    // Report the same error the shard's parser (`handleCommonArgs`) produces for a negative
    // LIMIT: it reads the values with AC_GetU64, which rejects negatives as non-numeric. Without
    // setting the error here, `rscParseRequest` returns an error with an empty status and the caller
    // replies success for a malformed command.
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS, "LIMIT needs two numeric arguments");
    return REDISMODULE_ERR;
  }
  if (req->limit == 0 && req->offset != 0) {
    // `LIMIT <non-zero offset> 0` is rejected here rather than by the shards: the fan-out below
    // only rewrites the shard LIMIT when `limit > 0`, so this combination would otherwise be sent
    // verbatim and each shard would reject it with the same error. Failing on the coordinator keeps
    // the reply identical to standalone (`handleCommonArgs`) without a round trip to the shards.
    QueryError_SetError(status, QUERY_ERROR_CODE_LIMIT,
                        "The `offset` of the LIMIT must be 0 when `num` is 0");
    return REDISMODULE_ERR;
  }
  req->requestedResultsCount = req->limit + req->offset;

  // Handle SORTBY special case
  if (AC_IsInitialized(&sortbyArgs) && sortbyArgs.argc >= 1) {
    req->withSortby = true;
    // Get the sort field name
    const char *sortKey = AC_GetStringNC(&sortbyArgs, NULL);
    if (!sortKey) {
      return REDISMODULE_ERR;
    }
    // Create sortby context
    specialCaseCtx *ctx = SpecialCaseCtx_New();
    ctx->specialCaseType = SPECIAL_CASE_SORTBY;
    ctx->sortby.sortKey = rm_strdup(sortKey);
    ctx->sortby.asc = true;
    req->sortAscending = true;

    // Check for ASC/DESC - the sortbyArgs.objs points to the field name,
    // so the next element (if exists) would be ASC/DESC
    // sortbyArgs.objs[0] is the field, sortbyArgs.objs[1] would be ASC/DESC if present
    // But we only captured 1 arg, so we need to check the original argv
    // The sortbyArgs.objs pointer points into the original argv array
    RedisModuleString **sortbyPtr = (RedisModuleString **)sortbyArgs.objs;
    // Check if there's an argument after the sort field in the original argv
    ptrdiff_t sortFieldIdx = sortbyPtr - argv;
    if (sortFieldIdx + 1 < argc) {
      size_t orderLen;
      const char *order = RedisModule_StringPtrLen(argv[sortFieldIdx + 1], &orderLen);
      if (orderLen == 4 && !strncasecmp(order, "DESC", 4)) {
        ctx->sortby.asc = false;
        req->sortAscending = false;
      }
    }

    if (!req->specialCases) {
      req->specialCases = array_new(specialCaseCtx*, 1);
    }
    array_append(req->specialCases, ctx);
  }

  // Parse DIALECT
  unsigned int dialect = RSGlobalConfig.requestConfigParams.dialectVersion;
  if (AC_IsInitialized(&dialectArgs) && dialectArgs.argc >= 1) {
    if (parseDialect(&dialect, &dialectArgs, status) != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }
  }

  if (dialect >= 2) {
    size_t queryLen;
    const char *query = searchRequestCtx_Query(req, &queryLen);
    // Note: currently there is only one single case. For extending those cases we should use a trie here.
    if (strcasestr(query, "KNN")) {
      dict *params = NULL;
      int paramsOffset = RMUtil_ArgExists("PARAMS", argv, argc, 1);
      if (paramsOffset > 0) {
        ArgsCursor ac;
        ArgsCursor_InitRString(&ac, argv + paramsOffset + 1, argc - (paramsOffset + 1));
        if (parseParams(&params, &ac, status) != REDISMODULE_OK) {
          return REDISMODULE_ERR;
        }
      }
      specialCaseCtx *knnCtx = prepareOptionalTopKCase(query, queryLen, params, dialect, status);
      if (params) {
        Param_DictFree(params);
      }
      if (QueryError_HasError(status)) {
        return REDISMODULE_ERR;
      }
      if (knnCtx != NULL) {
        setKNNSpecialCase(req, knnCtx);
      }
    }
  }

  // Parse FORMAT
  if (AC_IsInitialized(&formatArgs) && formatArgs.argc >= 1) {
    if (parseValueFormat(&req->format, &formatArgs, status) != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }
  }

  // Populate required fields from special cases (for SORTBY, KNN, etc.)
  if (req->specialCases) {
    size_t specialCasesLen = array_len(req->specialCases);
    size_t offset = 0;
    for (size_t i = 0; i < specialCasesLen; i++) {
      specialCaseCtx *ctx = req->specialCases[i];
      switch (ctx->specialCaseType) {
        case SPECIAL_CASE_SORTBY: {
          // Sort by is always the first case.
          RS_ASSERT(i == 0);
          if (req->requiredFields == NULL) {
            req->requiredFields = array_new(const char *, 1);
          }
          array_append(req->requiredFields, ctx->sortby.sortKey);
          // Sortkey is the first required key value to return
          ctx->sortby.offset = 0;
          offset++;
          break;
        }
        case SPECIAL_CASE_KNN: {
          // Before requesting for a new field, see if it is not the sortkey.
          if (!ctx->knn.shouldSort) {
            // We have already requested this field, we will not append it.
            ctx->knn.offset = 0;
            break;
          }
          // Fall back into appending new required field.
          if (req->requiredFields == NULL) {
            req->requiredFields = array_new(const char *, 1);
          }
          array_append(req->requiredFields, ctx->knn.fieldName);
          ctx->knn.offset = offset++;
          break;
        }
        default:
          break;
      }
    }
  }

  return REDISMODULE_OK;
}

static searchRequestCtx *initSearchRequestCtx(RedisModuleString **argv, int argc, int parseArgc,
                                              size_t queryTimeoutMS, QueryError *status) {
  searchRequestCtx *req = searchRequestCtx_New();
  TimeoutConfig timeoutConfig = RSGlobalConfig.timeoutConfigParams;
  timeoutConfig.queryTimeoutMS = (long long)MIN(queryTimeoutMS, (size_t)LLONG_MAX);
  QueryRequest_Init(&req->base, QUERY_REQUEST_KIND_COORD_SEARCH, &RSGlobalConfig.requestConfigParams, &timeoutConfig, argv, argc);
  req->base.args.parseArgc = parseArgc;

  if (rscParseRequest(req, argv, parseArgc, status) != REDISMODULE_OK) {
    searchRequestCtx_Free(req);
    return NULL;
  }

  req->base.async.requiresAggregateResultsSync = timeoutConfig.timeoutPolicy == TimeoutPolicy_ReturnStrict;
  req->serializeInReplyCallback = timeoutConfig.timeoutPolicy == TimeoutPolicy_ReturnStrict;
  return req;
}

static inline bool cannotBlockCtx(RedisModuleCtx *ctx) {
  return RedisModule_GetContextFlags(ctx) & REDISMODULE_CTX_FLAGS_DENY_BLOCKING;
}

static inline int ReplyBlockDeny(RedisModuleCtx *ctx, const RedisModuleString *cmd) {
  return RMUtil_ReplyWithErrorFmt(ctx, "Cannot perform `%s`: Cannot block", RedisModule_StringPtrLen(cmd, NULL));
}

// FT._LIST on the coordinator. The no-token form precedes every cluster and
// blocking check: it must keep working inside MULTI/Lua and when the cluster is down.
int IndexListCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc > 2) {
    return RedisModule_WrongArity(ctx);
  }

  if (argc == 2 && !RMUtil_StringEqualsCaseC(argv[1], "WITHCLUSTERSTATE")) {
    return RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_ARG_UNRECOGNIZED));
  }

  if (argc == 1) {
    RedisModule_Reply _reply = RedisModule_NewReply(ctx);
    Indexes_List(&_reply, false);
    return REDISMODULE_OK;
  }

  if (!SearchCluster_Ready()) {
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }

  if (GetNumShards_UnSafe() == 1) {
    return IndexList_ReplySingleShard(ctx);
  }

  if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_SetProtocol(&cmd, ctx);
  MRCommand_SetPrefix(&cmd, "_FT");
  struct MRCtx *mrctx = IndexList_CreateRequest(ctx, GetNumShards_UnSafe());
  MRCtx_AllowPartialFanout(mrctx);
  MR_Fanout(mrctx, IndexListClusterStateReducer, cmd);
  return REDISMODULE_OK;
}

static int genericCallUnderscoreVariant(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  size_t len;
  const char *cmd = RedisModule_StringPtrLen(argv[0], &len);
  RS_ASSERT(!strncasecmp(cmd, "FT.", 3));
  char *localCmd;
  rm_asprintf(&localCmd, "_%.*s", len, cmd);
  /*
   * v - argv input array of RedisModuleString
   * E - return errors as RedisModuleCallReply object (instead of NULL)
   * M - respect OOM
   * 0 - same RESP protocol
   * ! - replicate the command if needed (allows for replication)
   * NOTICE: We don't add the `C` flag, such that the user that runs the internal
   * command is the unrestricted user. Such that it can execute internal commands
   * even if the dispatching user does not have such permissions (we reach here
   * only on OSS with 1 shard due to the mechanism of this function).
   * This is OK because the user already passed the ACL command validation (keys - TBD)
   * before reaching the non-underscored command command-handler.
   */

  RedisModuleCallReply *r = RedisModule_Call(ctx, localCmd, "vEM0!", argv + 1, argc - 1);
  RedisModule_ReplyWithCallReply(ctx, r); // Pass the reply to the client
  rm_free(localCmd);
  RedisModule_FreeCallReply(r);
  return REDISMODULE_OK;
}

/* FT.MGET {idx} {key} ... */
int MGetCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  } else if (!SearchCluster_Ready()) {
    // Check that the cluster state is valid
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }
  RS_AutoMemory(ctx);

  VERIFY_ACL(ctx, argv[1])

  if (NumShards == 1) {
    return genericCallUnderscoreVariant(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_SetProtocol(&cmd, ctx);
  /* Replace our own FT command with _FT. command */
  MRCommand_SetPrefix(&cmd, "_FT");

  struct MRCtx *mrctx = MR_CreateCtx(ctx, 0, NULL, NumShards);
  MR_Fanout(mrctx, mergeArraysReducer, cmd);
  return REDISMODULE_OK;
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

static int MastersFanoutCommandHandler(RedisModuleCtx *ctx,
  RedisModuleString **argv, int argc, int indexNamePos, IndexLoadOptionsFlags lookupFlags) {
  if (argc < 2) {
    return RedisModule_WrongArity(ctx);
  } else if (!SearchCluster_Ready()) {
    // Check that the cluster state is valid
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }
  RS_AutoMemory(ctx);

  // Validate ACL key permissions if needed (for commands that access an index)
  if (indexNamePos != -1) {
    if (indexNamePos >= argc) {
      return RedisModule_WrongArity(ctx);
    }
    VERIFY_ACL_WITH_LOOKUP(ctx, argv[indexNamePos], lookupFlags)
  }

  if (NumShards == 1) {
    // There is only one shard in the cluster. We can handle the command locally.
    return genericCallUnderscoreVariant(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_SetProtocol(&cmd, ctx);
  /* Replace our own FT command with _FT. command */
  MRCommand_SetPrefix(&cmd, "_FT");
  struct MRCtx *mrctx = MR_CreateCtx(ctx, 0, NULL, NumShards);

  MR_Fanout(mrctx, allOKReducer, cmd);
  return REDISMODULE_OK;
}

static int FanoutCommandHandlerWithIndexAtFirstArg(RedisModuleCtx *ctx,
  RedisModuleString **argv, int argc) {
  return MastersFanoutCommandHandler(ctx, argv, argc, 1, 0);
}

// FT.DROPINDEX and FT.DROP: the shard's DropIndexCommand matches the name exactly, so the ACL
// check here must resolve the same index.
static int DropIndexFanoutCommandHandler(RedisModuleCtx *ctx,
  RedisModuleString **argv, int argc) {
  return MastersFanoutCommandHandler(ctx, argv, argc, 1, INDEXSPEC_LOAD_EXACT_NAME);
}

static int FanoutCommandHandlerWithIndexAtSecondArg(RedisModuleCtx *ctx,
  RedisModuleString **argv, int argc) {
  return MastersFanoutCommandHandler(ctx, argv, argc, 2, 0);
}

static int FanoutCommandHandlerIndexless(RedisModuleCtx *ctx,
  RedisModuleString **argv, int argc) {
  return MastersFanoutCommandHandler(ctx, argv, argc, -1, 0);
}

void RSExecDistAggregate(void *arg);
int RSAggregateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);

int DistAggregateReplyCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int DistAggregateTimeoutFailCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);
int DistAggregateTimeoutReturnStrictCallback(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);

// Forward declaration for initQueryTimeout (defined later in file)
static int initQueryTimeout(size_t *timeout, bool *wasCapped, RedisModuleString **argv, int argc,
                            QueryError *status);

static const char *coordinatorDebugPolicyError(bool isDebug) {
  if (isDebug && RSGlobalConfig.timeoutConfigParams.timeoutPolicy != TimeoutPolicy_Return) {
    return "_FT.DEBUG for Coordinator is only supported with ON_TIMEOUT RETURN";
  }
  return NULL;
}

/** Debug */
void DEBUG_RSExecDistAggregate(void *arg);

int DistAggregateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return DistAggregateCommandImp(ctx, argv, argc, false);
}

static int distAggregateCommandWithDefinition(RedisModuleCtx *ctx, RedisModuleString **argv,
                                          int argc, bool isDebug,
                                          IndexSpecCache *profileDefinition, StrongRef spec_ref);

int DistAggregateCommandImp(RedisModuleCtx *ctx, RedisModuleString **argv, int argc, bool isDebug) {
  return distAggregateCommandWithDefinition(ctx, argv, argc, isDebug, NULL, INVALID_STRONG_REF);
}

static int distAggregateCommandWithDefinition(RedisModuleCtx *ctx, RedisModuleString **argv,
                                          int argc, bool isDebug,
                                          IndexSpecCache *profileDefinition, StrongRef spec_ref) {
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
    if (NumShards > 1) {
      // Handle OOM policy return in Coord, return empty results
      return coord_aggregate_query_reply_empty(ctx, argv, argc, QUERY_ERROR_CODE_OUT_OF_MEMORY);
    } else {
      // Handle OOM policy return in single-shard, return empty results
      return single_shard_common_query_reply_empty(ctx, argv, argc, 0, QUERY_ERROR_CODE_OUT_OF_MEMORY);
    }
  }

  const char *debugPolicyError = coordinatorDebugPolicyError(isDebug && NumShards > 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }

  // Coord callback
  void (*dist_callback)(void *) = RSExecDistAggregate;

  if (isDebug) {
    dist_callback = DEBUG_RSExecDistAggregate;
  }

  const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
  IndexSpecCache *definition = profileDefinition ? IndexSpecCache_Incref(profileDefinition)
                                                : lookupIndexDefinitionAndLocal(idx, &spec_ref);
  if (!definition) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }

  // FT.PROFILE has already authorized this definition under the same GIL.
  if (!profileDefinition && !ACLUserMayAccessDefinition(ctx, definition)) {
    IndexSpecCache_Decref(definition);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  // Execution still uses the local spec for drop detection and cursor accounting.
  if (!spec_ref.rm) {
    IndexSpecCache_Decref(definition);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  refreshTemporaryIndex(spec_ref);

  if (NumShards == 1) {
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

  // Arm RETURN before dispatch so time spent in the coordinator queue is part of the deadline.
  // initQueryTimeout already resolved the command override and foreground cap.
  r->base.limits.timeout.config.queryTimeoutMS = (long long)queryTimeoutMS;
  if (timeoutWasCapped) {
    r->stateflags |= QEXEC_S_MAX_TIMEOUT_CAPPED;
  }
  if (r->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_Return) {
    QueryRequestLimits_BeginCycle(&r->base.limits,
                                   QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE);
  }

  RedisModuleCmdFunc reply_cb = NULL, timeout_cb = NULL;
  rs_wall_clock_ms_t timeout_ms = 0;

  r->profileClocks.coordStartTime = coordInitialTime;

  RSTimeoutPolicy policy = r->base.limits.timeout.config.timeoutPolicy;
  if (policy == TimeoutPolicy_Fail || policy == TimeoutPolicy_ReturnStrict) {
    r->encodeReplyInBackground = policy == TimeoutPolicy_Fail;
    reply_cb = policy == TimeoutPolicy_ReturnStrict ? DistAggregateReplyCallback : NULL;
    timeout_cb = (policy == TimeoutPolicy_Fail) ? DistAggregateTimeoutFailCallback
                                                : DistAggregateTimeoutReturnStrictCallback;
    timeout_ms = queryTimeoutMS;
    if (policy == TimeoutPolicy_ReturnStrict) {
      r->base.async.requiresAggregateResultsSync = true;
    }
  }

  DistQueryDispatchCtx *dispatch = rm_new(DistQueryDispatchCtx);
  *dispatch = (DistQueryDispatchCtx){
      .request = &r->base,
      .spec_ref = StrongRef_Demote(spec_ref),
      .definition = definition,
      .numShards = NumShards,
      .bc = BlockQueryClientWithTimeout(ctx, &r->base, reply_cb, timeout_cb, timeout_ms),
  };
  ConcurrentSearch_ThreadPoolRun(dist_callback, dispatch);
  return REDISMODULE_OK;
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

  const char *debugPolicyError = coordinatorDebugPolicyError(isDebug && NumShards > 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }

  // Coord callback
  void (*dist_callback)(void *) = RSExecDistHybrid;
  if (isDebug) {
    dist_callback = DEBUG_RSExecDistHybrid;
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
  // Arm RETURN before dispatch so time spent in the coordinator queue is part of the deadline.
  // initQueryTimeout already resolved the command override and foreground cap.
  hreq->base.limits.timeout.config.queryTimeoutMS = (long long)queryTimeoutMS;
  if (timeoutWasCapped) {
    hreq->requests[SEARCH_INDEX]->stateflags |= QEXEC_S_MAX_TIMEOUT_CAPPED;
  }
  for (size_t i = 0; i < hreq->nrequests; i++) {
    AREQ *subquery = hreq->requests[i];
    subquery->base.limits.timeout.config.queryTimeoutMS = hreq->base.limits.timeout.config.queryTimeoutMS;
  }
  if (hreq->base.limits.timeout.config.timeoutPolicy == TimeoutPolicy_Return) {
    HybridRequest_BeginTimeoutCycle(hreq, QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE);
  }
  // The tail and sub sctxs aliased this handler's ctx, which dies when the
  // handler returns. The BG executor re-points the tail at its own thread-safe
  // ctx; the coordinator pipelines (RPNet chains) never read a sub's ctx.
  sctx->redisCtx = NULL;
  for (size_t i = 0; i < hreq->nrequests; i++) {
    AREQ_SearchCtx(hreq->requests[i])->redisCtx = NULL;
  }

  RSTimeoutPolicy policy = hreq->base.limits.timeout.config.timeoutPolicy;
  hreq->base.async.requiresAggregateResultsSync = (policy == TimeoutPolicy_ReturnStrict);

  RedisModuleCmdFunc reply_cb = NULL, timeout_cb = NULL;
  rs_wall_clock_ms_t timeout_ms = 0;

  hreq->profileClocks.coordStartTime = coordInitialTime;

  if (policy != TimeoutPolicy_Return) {
    reply_cb = policy == TimeoutPolicy_ReturnStrict ? DistHybridReplyCallback : NULL;
    timeout_cb = (policy == TimeoutPolicy_Fail) ? DistHybridTimeoutFailCallback
                                                : DistHybridTimeoutReturnStrictCallback;
    timeout_ms = queryTimeoutMS;
  }

  DistQueryDispatchCtx *dispatch = rm_new(DistQueryDispatchCtx);
  *dispatch = (DistQueryDispatchCtx){
      .request = &hreq->base,
      .spec_ref = StrongRef_Demote(spec_ref),
      .numShards = NumShards,
      .bc = BlockQueryClientWithTimeout(ctx, &hreq->base, reply_cb, timeout_cb, timeout_ms),
  };
  ConcurrentSearch_ThreadPoolRun(dist_callback, dispatch);
  return REDISMODULE_OK;
}

int DistHybridCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return DistHybridCommandInternal(ctx, argv, argc, false /* isDebug */, false /* isProfile */);
}

typedef enum {
  CURSOR_SUBCMD_READ,
  CURSOR_SUBCMD_DEL,
  CURSOR_SUBCMD_GC,
  CURSOR_SUBCMD_COUNT, // keep last
} CursorSubcommand;

#ifdef ENABLE_ASSERT
static const char *const kCursorSubNames[] = {
    [CURSOR_SUBCMD_READ] = "READ",
    [CURSOR_SUBCMD_DEL]  = "DEL",
    [CURSOR_SUBCMD_GC]   = "GC",
};
static_assert(sizeof(kCursorSubNames) / sizeof(kCursorSubNames[0]) == CURSOR_SUBCMD_COUNT,
              "kCursorSubNames is missing an entry for a CursorSubcommand value");
#endif

static inline int CursorCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                                RedisModuleCmdFunc subcmd, CursorSubcommand sub) {
  if (argc < 4) {
    return RedisModule_WrongArity(ctx);
  } else if (!SearchCluster_Ready()) {
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }

#ifdef ENABLE_ASSERT
  RS_ASSERT(sub < CURSOR_SUBCMD_COUNT);
  RS_ASSERT(strcasecmp(RedisModule_StringPtrLen(argv[1], NULL), kCursorSubNames[sub]) == 0);
#endif

  VERIFY_ACL(ctx, argv[2])

  // Only a multi-shard READ ever blocks (RSCursorReadCommand parses COUNT and
  // takes the cursor on the main thread, then dispatches coordinator-list
  // cursors to the coordinator pool). DEL / GC are cursor-list operations that
  // run entirely on the main thread — freeing a coordinator cursor posts the
  // shards' cleanup to the IO runtime asynchronously — so they are served from
  // any context, like on a single shard.
  if (sub == CURSOR_SUBCMD_READ && NumShards != 1 && cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }
  return subcmd(ctx, argv, argc);
}


#define CURSOR_SUBCOMMAND(name, sub_enum) \
int Cursor##name##Command(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {   \
  return CursorCommand(ctx, argv, argc, RSCursor##name##Command, (sub_enum));          \
}

CURSOR_SUBCOMMAND(Read, CURSOR_SUBCMD_READ)
CURSOR_SUBCOMMAND(Del,  CURSOR_SUBCMD_DEL)
CURSOR_SUBCOMMAND(GC,   CURSOR_SUBCMD_GC)

// This function sits next to RegisterCoordCursorCommands function
// RegisterCoordCursorCommands currently has too many dependencies to be easily moved up where CreateSubCommands is defined
static int RegisterCursorCommands(RedisModuleCtx* ctx, RedisModuleCommand *cursorCommand) {
  CommandKeys keys = DEFINE_COMMAND_KEYS(0, 0, 0);
  // Internal cursor subcommands stay enabled on disk (flex): the coordinator's
  // aggregate fan-out creates shard cursors and drains them via _FT.CURSOR.
  // User-facing cursors are rejected at the public boundary (WITHCURSOR
  // rejection + RegisterCoordCursorCommands).
  SubCommand subcommands[] = {
    {.name = "READ",    .fullName = RS_CURSOR_CMD "|READ",    .flags = "readonly",
     .handler = RSCursorReadCommand,
     .setCommandInfo = SetFtCursorReadInfo, .position = keys},
    {.name = "DEL",     .fullName = RS_CURSOR_CMD "|DEL",     .flags = "readonly",
     .handler = RSCursorDelCommand,
     .setCommandInfo = SetFtCursorDelInfo, .position = keys},
    {.name = "PROFILE", .fullName = RS_CURSOR_CMD "|PROFILE", .flags = "readonly",
     .handler = RSCursorProfileCommand,
     .setCommandInfo = SetDontCacheInfo, .position = keys},
    {.name = "GC",      .fullName = RS_CURSOR_CMD "|GC",      .flags = "readonly",
     .handler = RSCursorGCCommand,
     .setCommandInfo = SetDontCacheInfo, .position = keys}
    };

  return CreateSubCommands(ctx, cursorCommand, subcommands, sizeof(subcommands) / sizeof(SubCommand));
}

static int RegisterCoordCursorCommands(RedisModuleCtx* ctx, RedisModuleCommand *cursorCommand) {
  // Cursor subcommands don't operate on Redis keys.
  // The proxy gets key-spec from the RAMP file (pack/ramp-enterprise.yml).
  CommandKeys keys = DEFINE_COMMAND_KEYS(0, 0, 0);
  SubCommand subcommands[] = {
    {.name = "READ",    .fullName = "FT.CURSOR|READ",    .flags = "readonly",
     .handler = SafeCmd(DiskDisabledCmd(CursorReadCommand)),
     .setCommandInfo = SetFtCursorReadInfo, .position = keys},
    {.name = "DEL",     .fullName = "FT.CURSOR|DEL",     .flags = "readonly",
     .handler = SafeCmd(DiskDisabledCmd(CursorDelCommand)),
     .setCommandInfo = SetFtCursorDelInfo, .position = keys},
    {.name = "GC",      .fullName = "FT.CURSOR|GC",      .flags = "readonly",
     .handler = SafeCmd(DiskDisabledCmd(CursorGCCommand)),
     .setCommandInfo = SetDontCacheInfo, .position = keys}
    };
  return CreateSubCommands(ctx, cursorCommand, subcommands, sizeof(subcommands) / sizeof(SubCommand));
}

int TagValsCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc < 3) {
    return RedisModule_WrongArity(ctx);
  } else if (!SearchCluster_Ready()) {
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }
  RS_AutoMemory(ctx);

  VERIFY_ACL(ctx, argv[1])

  if (NumShards == 1) {
    return genericCallUnderscoreVariant(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_SetProtocol(&cmd, ctx);
  MRCommand_SetPrefix(&cmd, "_FT");

  MR_Fanout(MR_CreateCtx(ctx, 0, NULL, NumShards), uniqueStringsReducer, cmd);
  return REDISMODULE_OK;
}


int InfoCommandHandler(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc != 2) {
    // FT.INFO {index}
    return RedisModule_WrongArity(ctx);
  } else if (!SearchCluster_Ready()) {
    // Check that the cluster state is valid
    return RedisModule_ReplyWithError(ctx, CLUSTERDOWN_ERR);
  }
  RS_AutoMemory(ctx);

  VERIFY_ACL(ctx, argv[1])

  if (NumShards == 1) {
    // There is only one shard in the cluster. We can handle the command locally.
    return IndexInfoCommand(ctx, argv, argc);
  } else if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);
  MRCommand_AppendLiteral(&cmd, WITH_INDEX_ERROR_TIME);
  MRCommand_SetProtocol(&cmd, ctx);
  MRCommand_SetPrefix(&cmd, "_FT");

  struct MRCtx *mctx = MR_CreateCtx(ctx, 0, NULL, NumShards);
  MR_Fanout(mctx, InfoReplyReducer, cmd);
  return REDISMODULE_OK;
}

void sendRequiredFields(const searchRequestCtx *req, MRCommand *cmd) {
  if(req->requiredFields) {
    MRCommand_AppendLiteral(cmd, "_REQUIRED_FIELDS");
    int numberOfFields = array_len(req->requiredFields);
    char snum[8];
    int len = sprintf(snum, "%d", numberOfFields);
    MRCommand_Append(cmd, snum, len);
    for(size_t i = 0; i < numberOfFields; i++) {
        MRCommand_Append(cmd, req->requiredFields[i], strlen(req->requiredFields[i]));
    }
  }
}

// Use this function to bail out of a query and unblock the client.
// Use only for errors cases that can occur in background threads (e.g., index dropped)
// before the uv-thread has started fanout.
static void bailOut(RedisModuleBlockedClient *bc, QueryError *status) {
  QueryRequest *request = RedisModule_BlockClientGetPrivateData(bc);
  // RETURN-STRICT may own reduction on main; only the result owner can publish an error.
  if (QueryRequest_TryClaimResults(request)) {
    QueryError_CloneFrom(status, &request->reply.err);
    CoordSearchReducer_ReplyFromBackground(QueryRequest_GetSearch(request));
    QueryRequest_SignalResultsComplete(request);
  }
  // Clear the original status after cloning (or if timeout owns reply) to avoid double-free or
  // leaks
  QueryError_ClearError(status);
  if (!QueryRequestLimits_IsBlockedClientTimedOut(&request->limits)) {
    RedisModule_BlockedClientMeasureTimeEnd(bc);
  }
  RedisModule_UnblockClient(bc, request);
}

static int prepareCommand(MRCommand *cmd, const searchRequestCtx *req, RedisModuleString **argv,
                          int argc, QueryError *status) {
  cmd->protocol = MRCtx_GetCommandProtocol(req->mrctx);

  // Handle KNN with shard ratio optimization for both multi-shard and standalone
  if (req->specialCases) {
    for (size_t i = 0; i < array_len(req->specialCases); ++i) {
      if (req->specialCases[i]->specialCaseType == SPECIAL_CASE_KNN) {
        specialCaseCtx* knnCtx = req->specialCases[i];
        KNNVectorQuery *knn_query = &knnCtx->knn.queryNode->vn.vq->knn;
        double ratio = knn_query->shardWindowRatio;

        // Apply optimization only if ratio is valid and < 1.0 (ratio = 1.0 means no optimization)
        if (ratio < MAX_SHARD_WINDOW_RATIO) {
          // Calculate effective K based on deployment mode
          size_t effectiveK = calculateEffectiveK(knn_query->k, ratio, NumShards);
          // No modification needed if K values are the same
          if (knn_query->k == effectiveK) break;
          // Modify the command to replace KNN k (shards will ignore $SHARD_K_RATIO)
          modifyKNNCommand(cmd, 2 + req->profileArgs, knn_query->k, effectiveK,
                           knn_query->k_token_pos, knn_query->k_token_len);
        }
        break; // Only handle KNN context
      }
    }
  }

  // replace the LIMIT {offset} {limit} with LIMIT 0 {limit}, because we need all top N to merge
  int limitIndex = RMUtil_ArgExists("LIMIT", argv, argc, 3);
  if (limitIndex && req->limit > 0 && limitIndex < argc - 2) {
    size_t k =0;
    MRCommand_ReplaceArg(cmd, limitIndex + 1, "0", 1);
    char buf[32];
    int bufLen = snprintf(buf, sizeof(buf), "%lld", req->requestedResultsCount);
    MRCommand_ReplaceArg(cmd, limitIndex + 2, buf, bufLen);
  } else if (!limitIndex && req->requestedResultsCount > req->limit) {
    // No LIMIT: shards would stop at the default page size, below K (see setKNNSpecialCase).
    // Capped at MAXSEARCHRESULTS, above which the shards reject the LIMIT.
    long long num = MIN(req->requestedResultsCount, (long long)RSGlobalConfig.maxSearchResults);
    if (num > req->limit) {
      MRCommand_AppendLiteral(cmd, "LIMIT");
      MRCommand_AppendLiteral(cmd, "0");
      char buf[32];
      int bufLen = snprintf(buf, sizeof(buf), "%lld", num);
      MRCommand_Append(cmd, buf, bufLen);
    }
  }

  /* Replace our own FT command with _FT. command */
  if (req->profileArgs == 0) {
    MRCommand_ReplaceArg(cmd, 0, "_FT.SEARCH", sizeof("_FT.SEARCH") - 1);
  } else {
    MRCommand_ReplaceArg(cmd, 0, "_FT.PROFILE", sizeof("_FT.PROFILE") - 1);
  }

  // adding the WITHSCORES option only if there is no SORTBY (hence the score is the default sort key)
  if (!req->withSortby) {
    MRCommand_Insert(cmd, 3 + req->profileArgs, "WITHSCORES", sizeof("WITHSCORES") - 1);
  }

  // Append required fields if any
  sendRequiredFields(req, cmd);

  StrongRef localSpec = INVALID_STRONG_REF;
  if (req->spec_ref.rm) {
    localSpec = IndexSpecRef_Promote(req->spec_ref);
    if (!localSpec.rm) {
      MRCommand_Free(cmd);
      QueryError_SetCode(status, QUERY_ERROR_CODE_DROPPED_BACKGROUND);
      return REDISMODULE_ERR;
    }
  }
  size_t count;
  HiddenUnicodeString *const *prefixes = IndexDefinition_GetPrefixes(req->definition, &count);
  uint32_t arg_pos = MRCommand_InsertIndexPrefixes(cmd, 3 + req->profileArgs, prefixes, count);

  // Prepare command for slot info (Cluster mode)
  MRCommand_PrepareForSlotInfo(cmd, arg_pos);
  arg_pos += 2;

  // Prepare placeholder for dispatch time (will be filled in when sending to shards)
  MRCommand_PrepareForDispatchTime(cmd, arg_pos);
  arg_pos += 2;

  if (localSpec.rm) {
    IndexSpecRef_Release(localSpec);
  }
  return REDISMODULE_OK;
}

static int FlatSearchCommandHandler(searchRequestCtx *req) {
  struct MRCtx *mrctx = req->mrctx;
  RedisModuleBlockedClient *bc = MRCtx_GetBlockedClient(mrctx);
  RedisModuleString **argv = req->base.args.argv;
  int argc = req->base.args.argc;
  QueryError status = QueryError_Default();

  if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    RedisModule_UnblockClient(bc, &req->base);
    return REDISMODULE_OK;
  }
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("BeforeCoordSearchPrepare");
#endif

  MRCommand cmd = MR_NewCommandFromRedisStrings(argc, argv);

  // Set coordinator start time for dispatch time tracking
  cmd.coordStartTime = req->coordStartTime;
  int rc = prepareCommand(&cmd, req, argv, argc, &status);
  if (!(rc == REDISMODULE_OK)) {
    bailOut(bc, &status);
    return REDISMODULE_OK;
  }

#ifdef ENABLE_ASSERT
  SyncPoint_Wait("AfterCoordSearchPrepare");
#endif
  if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    MRCommand_Free(&cmd);
    RedisModule_UnblockClient(bc, &req->base);
    return REDISMODULE_OK;
  }

  MRCtx_SetReduceFunction(mrctx, CoordSearchReducer_Schedule);
  MR_FanoutSearch(mrctx, cmd);
  return REDISMODULE_OK;
}

static void DistSearchCommandHandler(void *pd) {
  searchRequestCtx *req = pd;
  struct MRCtx *mrctx = req->mrctx;
  if (req->profileArgs) {
    req->coordQueueTime = rs_wall_clock_now_ns() - req->coordStartTime;
  }
  if (!QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    searchReqCtx_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_PIPELINE);
  }
  FlatSearchCommandHandler(req);
  // Dispatch can unblock the client and free req before this worker returns.
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("CoordSearchWorkerDone");
#endif
  MRCtx_DecrRef(mrctx);
}

typedef RedisModuleCmdFunc BlockedClientTimeoutCB;

// Initialize query timeout from command args or global config.
// Always assigns a non-negative timeout value to *timeout.
// The value is also silently capped to search-_max-foreground-timeout-limit when the limit is
// active. If wasCapped is provided, it records that decision so callers which seed request parsing
// with the effective value can still surface the MAX_TIMEOUT_CAPPED warning.
static int initQueryTimeout(size_t *timeout, bool *wasCapped, RedisModuleString **argv, int argc,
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

// Block client with timeout callback.
// Returns a blocked client with the appropriate timeout from query args or global config.
// The timeout callback is selected based on the timeout policy.
static RedisModuleBlockedClient *DistSearchBlockClientWithTimeout(RedisModuleCtx *ctx,
                                                                  QueryRequest *request,
                                                                  size_t queryTimeout) {
  // Block client with timeout callback - timeout is in milliseconds from query arg or global config
  BlockedClientTimeoutCB timeoutCallback = NULL;

  if (request->limits.timeout.config.timeoutPolicy == TimeoutPolicy_Fail) {
    timeoutCallback = CoordSearchReducer_TimeoutFail;
  } else if (request->limits.timeout.config.timeoutPolicy == TimeoutPolicy_ReturnStrict) {
    timeoutCallback = CoordSearchReducer_TimeoutPartial;
  } else {
    queryTimeout = 0;
  }

  return BlockQueryClientWithTimeout(ctx, request, CoordSearchReducer_Reply, timeoutCallback,
                                     queryTimeout);
}

int RSSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);

int DistSearchCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return DistSearchCommandImp(ctx, argv, argc, false);
}

static int dispatchDistSearch(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                              bool isDebug, rs_wall_clock_ns_t coordInitialTime,
                              IndexSpecCache **definition, StrongRef localSpec) {
  void (*dist_callback)(void *) = isDebug ? DEBUG_DistSearchCommandHandler : DistSearchCommandHandler;

  // Early TIMEOUT argument parsing, required for DistSearchBlockClientWithTimeout.
  size_t queryTimeoutMS;
  QueryError status = QueryError_Default();
  if (initQueryTimeout(&queryTimeoutMS, NULL, argv, argc, &status) != REDISMODULE_OK) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
    return QueryError_ReplyAndClear(ctx, &status);
  }

  // For debug commands, parse debug params first to get the correct argc for rscParseRequest.
  // Debug parameters (e.g., TIMEOUT_AFTER_N 100 DEBUG_PARAMS_COUNT 2) are appended at the end
  // and must be excluded from the search query parsing to avoid false keyword matches.
  int parse_argc = argc;
  if (isDebug) {
    AREQ_Debug_params debug_params = parseAggregateDebugParamsCount(argv, argc, &status);
    if (QueryError_HasError(&status)) {
      QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
      return QueryError_ReplyAndClear(ctx, &status);
    }
    // Calculate base_argc excluding debug params: argc - (debug_params_count + 2)
    // The +2 accounts for "DEBUG_PARAMS_COUNT" and "<count>" arguments
    parse_argc = argc - (debug_params.debug_params_count + 2);
  }

  // Parse before blocking so partial timeout callbacks can always access the request.
  searchRequestCtx *req = initSearchRequestCtx(argv, argc, parse_argc, queryTimeoutMS, &status);
  if (!req) {
    QueryErrorsGlobalStats_UpdateError(QueryError_GetCode(&status), 1, COORD_ERR_WARN);
    return QueryError_ReplyAndClear(ctx, &status);
  }

  req->definition = *definition;
  *definition = NULL;
  if (localSpec.rm) {
    req->spec_ref = StrongRef_Demote(localSpec);
  }
  req->coordStartTime = coordInitialTime;
  const bool useBlockedClientTimeout = req->base.limits.timeout.config.timeoutPolicy != TimeoutPolicy_Return;
  QueryRequestLimits_BeginCycle(&req->base.limits, useBlockedClientTimeout
                                                         ? QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT
                                                         : QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE);
  req->base.async.requiresAggregateResultsSync = true;

  // MRCtx borrows req, which is owned by the blocked-client cycle.
  // NumShards is used as a hint for reply capacity - unsafe read is fine.
  struct MRCtx *mrctx = MR_CreateCtx(ctx, NULL, req, NumShards);
  if (useBlockedClientTimeout) {
    MRCtx_SetAbortFlag(mrctx, QueryRequestLimits_GetBlockedClientFlag(&req->base.limits));
  }

  req->mrctx = mrctx;
  // Block client with the base request available to every search callback.
  RedisModuleBlockedClient *bc = DistSearchBlockClientWithTimeout(ctx, &req->base, queryTimeoutMS);

  // Set the blocked client in MRCtx
  MRCtx_SetBlockedClient(mrctx, bc);

  MRCtx_IncrRef(mrctx);
  ConcurrentSearch_ThreadPoolRun(dist_callback, req);

  return REDISMODULE_OK;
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

  const char *debugPolicyError = coordinatorDebugPolicyError(isDebug && NumShards > 1);
  if (debugPolicyError) {
    *replyStatus = RedisModule_ReplyWithError(ctx, debugPolicyError);
    return false;
  }
  return true;
}

// The caller owns the authorized definition until dispatch transfers it to the request.
static int runDistSearch(RedisModuleCtx *ctx, RedisModuleString **argv, int argc,
                         bool isDebug, rs_wall_clock_ns_t coordInitialTime,
                         IndexSpecCache **definition, StrongRef localSpec) {
  refreshTemporaryIndex(localSpec);
  if (NumShards == 1 && localSpec.rm) {
    return isDebug ? DEBUG_RSSearchCommand(ctx, argv, argc) : RSSearchCommand(ctx, argv, argc);
  }
  const char *debugPolicyError = coordinatorDebugPolicyError(isDebug && NumShards == 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }
  if (cannotBlockCtx(ctx)) {
    return ReplyBlockDeny(ctx, argv[0]);
  }
  return dispatchDistSearch(ctx, argv, argc, isDebug, coordInitialTime, definition, localSpec);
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
  IndexSpecCache *definition = lookupIndexDefinitionAndLocal(idx, &localSpec);
  if (!definition) {
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  if (!ACLUserMayAccessDefinition(ctx, definition)) {
    IndexSpecCache_Decref(definition);
    return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
  }

  rc = runDistSearch(ctx, argv, argc, isDebug, coordInitialTime, &definition, localSpec);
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

  const char *debugPolicyError = coordinatorDebugPolicyError(isDebug && NumShards > 1);
  if (debugPolicyError) {
    return RedisModule_ReplyWithError(ctx, debugPolicyError);
  }

  const bool searchProfile = RMUtil_ArgExists("SEARCH", argv, 3, 2);
  const bool aggregateProfile = RMUtil_ArgExists("AGGREGATE", argv, 3, 2);
  if (searchProfile || aggregateProfile) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    StrongRef localSpec;
    IndexSpecCache *definition = lookupIndexDefinitionAndLocal(idx, &localSpec);
    if (!definition) {
      return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
    }
    if (!ACLUserMayAccessDefinition(ctx, definition)) {
      IndexSpecCache_Decref(definition);
      return RedisModule_ReplyWithError(ctx, NOPERM_ERR);
    }
    if (NumShards != 1 || !localSpec.rm) {
      int rc;
      if (searchProfile) {
        rs_wall_clock_ns_t coordInitialTime = rs_wall_clock_now_ns();
        if (checkDistSearchCommand(ctx, argv, argc, isDebug, &rc)) {
          rc = runDistSearch(ctx, argv, argc, isDebug, coordInitialTime, &definition, localSpec);
        }
      } else {
        rc = distAggregateCommandWithDefinition(ctx, argv, argc, isDebug, definition, localSpec);
      }
      IndexSpecCache_Decref(definition);
      return rc;
    }
    refreshTemporaryIndex(localSpec);
    IndexSpecCache_Decref(definition);
  } else {
    VERIFY_ACL(ctx, argv[1])
  }

  if (NumShards == 1) {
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

int ClusterInfoCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  MR_uvReplyClusterInfo(ctx);
  return REDISMODULE_OK;
}

// A special command for redis cluster OSS, that refreshes the cluster state
int RefreshClusterCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  UpdateTopology(ctx);
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

int SetClusterCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  uint32_t my_shard_idx = UINT32_MAX;
  MRClusterTopology *topo = RedisEnterprise_ParseTopology(ctx, argv, argc, &my_shard_idx);
  // this means a parsing error, the parser already sent the explicit error to the client
  if (!topo) {
    RedisModule_Log(ctx, "warning", "Received invalid cluster topology");
    return REDISMODULE_ERR;
  }

  RedisModule_Log(ctx, "notice", "Received new cluster topology with %u shards", topo->numShards);

  if (my_shard_idx != UINT32_MAX) {
    // Take a reference to our own shard slot ranges (MR_UpdateTopology won't consume it)
    RS_ASSERT(my_shard_idx < topo->numShards);
    const RedisModuleSlotRangeArray *my_slots = topo->shards[my_shard_idx].slotRanges;

    // Store the local shard id
    MR_SetLocalNodeId(topo->shards[my_shard_idx].node.id);

    // send the topology to the cluster
    MR_UpdateTopology(topo, my_slots);

  } else {
    // Valid topology but this node is not part of it.
    // We cannot pass NULL as local slots, so we pass an empty slot array.
    static const RedisModuleSlotRangeArray empty_slots = {0, {{0, 0}}};
    MR_UpdateTopology(topo, &empty_slots);
  }
  return RedisModule_ReplyWithSimpleString(ctx, "OK");
}

/* Perform basic configurations and init all threads and global structures */
static int initSearchCluster(RedisModuleCtx *ctx, bool isClusterEnabled) {
  RedisModule_Log(ctx, "notice",
                  "Cluster configuration: AUTO partitions, type: %d, coordinator timeout: %dms",
                  clusterConfig.type, clusterConfig.timeoutMS);

  size_t num_connections_per_shard;
  if (clusterConfig.connPerShard) {
    num_connections_per_shard = clusterConfig.connPerShard;
  } else {
    // default
    num_connections_per_shard = RSGlobalConfig.numWorkerThreads + 1;
  }

  size_t num_io_threads = clusterConfig.coordinatorIOThreads;
  size_t conn_pool_size = CEIL_DIV(num_connections_per_shard, num_io_threads);

  MR_Init(num_io_threads, conn_pool_size);
  MR_InitLocalNodeId();

  if (!RS_UsesProxyCoordination()) {
    if (isClusterEnabled) {
      // Start the topology updater and fetch the initial topology. Must come after MR_Init
      // and MR_InitLocalNodeId, as the initial fetch feeds the topology into the MR layer.
      InitRedisTopologyUpdater(ctx);
    } else {
      // We are not in cluster mode. No need to init the topology updater.
      // Set the number of shards to 1 to indicate the topology is "set"
      NumShards = 1;
      // Setting all slots for the case where we send/test internal commands directly from client
      // (potentially with _SLOTS_INFO)
      static const RedisModuleSlotRangeArray all_slots = {1, {{0, 16383}}};
      ASM_StateMachine_SetLocalSlots(&all_slots);
    }
  }

  return REDISMODULE_OK;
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

int ConfigCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc);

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

static int registerPublicCommands(RedisModuleCtx *ctx, bool isClusterEnabled);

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
  if (initSearchCluster(ctx, isClusterEnabled) == REDISMODULE_ERR) {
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

  return registerPublicCommands(ctx, isClusterEnabled);
}

static int registerPublicCommands(RedisModuleCtx *ctx, bool isClusterEnabled) {
  // read commands
  // Commands that don't operate on Redis keys use (0, 0, 0).
  // The proxy gets key-spec from the RAMP file (pack/ramp-enterprise.yml).
  const CommandKeys noKeyArgs = DEFINE_COMMAND_KEYS(0, 0, 0);

  SearchCommand readCommands[] = {
    // read commands
    DEFINE_COMMAND("FT.INFO",       SafeCmd(InfoCommandHandler),       "readonly", SetFtInfoInfo,               SET_COMMAND_INFO,      "",     true, noKeyArgs, false),
    DEFINE_COMMAND(RS_INDEX_LIST_CMD_PUBLIC, SafeCmd(IndexListCommandHandler), "readonly", SetFt_ListInfo,       SET_COMMAND_INFO,      "slow admin", true, noKeyArgs, false),
    DEFINE_COMMAND("FT.SEARCH",     SafeCmd(DistSearchCommand),        "readonly", SetFtSearchInfo,             SET_COMMAND_INFO,      "read", true, noKeyArgs, false),
    DEFINE_COMMAND("FT.AGGREGATE",  SafeCmd(DistAggregateCommand),     "readonly", SetFtAggregateInfo,          SET_COMMAND_INFO,      "read", true, noKeyArgs, false),
    DEFINE_COMMAND("FT.PROFILE",    SafeCmd(ProfileCommandHandler),    "readonly", SetFtProfileInfo,            SET_COMMAND_INFO,      "read", true, noKeyArgs, false),
    DEFINE_COMMAND("FT.SPELLCHECK", SafeCmd(DiskDisabledCmd(SpellCheckCommandHandler)), "readonly", SetFtSpellcheckInfo,         SET_COMMAND_INFO,      "",     true, noKeyArgs, false),
    DEFINE_COMMAND("FT.HYBRID",     SafeCmd(DistHybridCommand), "readonly", SetFtHybridInfo,             SET_COMMAND_INFO,      "read", true, noKeyArgs, false),
    DEFINE_COMMAND("FT.CURSOR",     NULL,                              "readonly", RegisterCoordCursorCommands, SUBSCRIBE_SUBCOMMANDS, "read", true, noKeyArgs, false),
  };
  if (CreateSearchCommands(ctx, readCommands, sizeof(readCommands) / sizeof(SearchCommand)) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }

  // Public metadata fan-out commands when Search handles routing.
  if (!RS_UsesProxyCoordination()) {
    SearchCommand writeCommands[] = {
      DEFINE_COMMAND("FT.CREATE",         SafeCmd(FanoutCommandHandlerIndexless),                  "write deny-oom", SetFtCreateInfo,                SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT._CREATEIFNX",    SafeCmd(FanoutCommandHandlerIndexless),                  "write deny-oom", SetFtCreateInfo,                SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.ALTER",          SafeCmd(DiskDisabledCmd(FanoutCommandHandlerWithIndexAtFirstArg)),        "write deny-oom", SetFtAlterInfo,                 SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT._ALTERIFNX",     SafeCmd(DiskDisabledCmd(FanoutCommandHandlerWithIndexAtFirstArg)),        "write deny-oom", SetFtAlterInfo,                 SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.DROPINDEX",      SafeCmd(DropIndexFanoutCommandHandler),        "write",          SetFtDropindexInfo,             SET_COMMAND_INFO,      "write slow dangerous", true,                noKeyArgs, false),
      // TODO: Either make ALL replication commands internal (such that no need for ACL check), or add ACL check.true
      DEFINE_COMMAND("FT._DROPINDEXIFX",  SafeCmd(FanoutCommandHandlerIndexless),                  "write",          SetFtDropindexInfo,             SET_COMMAND_INFO,      "write slow dangerous", true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.DICTADD",        SafeCmd(DiskDisabledCmd(FanoutCommandHandlerIndexless)),    "write deny-oom", SetFtDictaddInfo,               SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.DICTDEL",        SafeCmd(DiskDisabledCmd(FanoutCommandHandlerIndexless)),    "write",          SetFtDictdelInfo,               SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.ALIASADD",       SafeCmd(FanoutCommandHandlerWithIndexAtSecondArg),       "write deny-oom", SetFtAliasaddInfo,              SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT._ALIASADDIFNX",  SafeCmd(FanoutCommandHandlerIndexless),                  "write deny-oom", SetFtAliasaddInfo,              SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.ALIASDEL",       SafeCmd(FanoutCommandHandlerIndexless),                  "write",          SetFtAliasdelInfo,              SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT._ALIASDELIFX",   SafeCmd(FanoutCommandHandlerIndexless),                  "write",          SetFtAliasdelInfo,              SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.ALIASUPDATE",    SafeCmd(FanoutCommandHandlerWithIndexAtSecondArg),       "write deny-oom", SetFtAliasupdateInfo,           SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.SYNUPDATE",      SafeCmd(DiskDisabledCmd(FanoutCommandHandlerWithIndexAtFirstArg)),        "write deny-oom", SetFtSynupdateInfo,             SET_COMMAND_INFO,      "",                     true,                noKeyArgs, false),
      DEFINE_COMMAND("FT.CONFIG",         NULL,                                                    "readonly",       RegisterCoordConfigSubCommands, SUBSCRIBE_SUBCOMMANDS, "admin",                !isClusterEnabled,   noKeyArgs, false),

      // // Deprecated OSS commands
      DEFINE_COMMAND("FT.DROP",      SafeCmd(DropIndexFanoutCommandHandler), "write", NULL, NONE,    "write slow dangerous", true,          noKeyArgs, false),
      DEFINE_COMMAND("FT._DROPIFX",  SafeCmd(FanoutCommandHandlerIndexless),           "write", NULL, NONE,    "write",                true,          noKeyArgs, false),
    };
    if (CreateSearchCommands(ctx, writeCommands, sizeof(writeCommands) / sizeof(SearchCommand)) != REDISMODULE_OK) {
      return REDISMODULE_ERR;
    }
  }

  // cluster set commands
  SearchCommand clusterSetCommands[] = {
    // No-proxy coordination authenticates to CLUSTERSET endpoints with the internal secret.
    // Only internal connections may set that topology.
    DEFINE_COMMAND(REDISEARCH_MODULE_NAME ".CLUSTERSET",     SafeCmd(SetClusterCommand),     RS_IsEnterpriseServer() ? "readonly allow-loading deny-script " CMD_PROXY_FILTERED : "readonly allow-loading deny-script", SetDontCacheInfo, SET_COMMAND_INFO, "", true, noKeyArgs, !RS_UsesProxyCoordination()),
    DEFINE_COMMAND(REDISEARCH_MODULE_NAME ".CLUSTERREFRESH", SafeCmd(RefreshClusterCommand), RS_IsEnterpriseServer() ? "readonly deny-script " CMD_PROXY_FILTERED               : "readonly deny-script",               SetDontCacheInfo, SET_COMMAND_INFO, "", true, noKeyArgs, false),
    DEFINE_COMMAND(REDISEARCH_MODULE_NAME ".CLUSTERINFO",    SafeCmd(ClusterInfoCommand),    RS_IsEnterpriseServer() ? "readonly allow-loading deny-script " CMD_PROXY_FILTERED : "readonly allow-loading deny-script", SetDontCacheInfo, SET_COMMAND_INFO, "", true, noKeyArgs, false),
  };
  if (CreateSearchCommands(ctx, clusterSetCommands, sizeof(clusterSetCommands) / sizeof(SearchCommand)) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }
  // Deprecated commands. Grouped here for easy tracking
  SearchCommand deprecatedCommands[] = {
    DEFINE_COMMAND("FT.MGET",           SafeCmd(DiskDisabledCmd(MGetCommandHandler)),    "readonly", SetDontCacheInfo, SET_COMMAND_INFO, "read",           true, noKeyArgs, false),
    DEFINE_COMMAND("FT.TAGVALS",        SafeCmd(TagValsCommandHandler),                  "readonly", SetFtTagvalsInfo, SET_COMMAND_INFO, "read slow dangerous", true, noKeyArgs, false)
  };
  if (CreateSearchCommands(ctx, deprecatedCommands, sizeof(deprecatedCommands) / sizeof(SearchCommand)) != REDISMODULE_OK) {
    return REDISMODULE_ERR;
  }

  return REDISMODULE_OK;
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
/* ======================= DEBUG ONLY ======================= */

static int DEBUG_FlatSearchCommandHandler(searchRequestCtx *req) {
  struct MRCtx *mrctx = req->mrctx;
  RedisModuleBlockedClient *bc = MRCtx_GetBlockedClient(mrctx);
  RedisModuleString **argv = req->base.args.argv;
  int argc = req->base.args.argc;
  QueryError status = QueryError_Default();

  if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    RedisModule_UnblockClient(bc, &req->base);
    return REDISMODULE_OK;
  }
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("BeforeCoordSearchPrepare");
#endif

  // Parse debug params to extract the debug argument count
  AREQ_Debug_params debug_params = parseAggregateDebugParamsCount(argv, argc, &status);

  if (QueryError_HasError(&status)) {
    RS_ASSERT(debug_params.debug_params_count == 0);
    bailOut(bc, &status);
    return REDISMODULE_OK;
  }

  int debug_argv_count = debug_params.debug_params_count + 2;
  int base_argc = argc - debug_argv_count;

  MRCommand cmd = MR_NewCommandFromRedisStrings(base_argc, argv);
  cmd.coordStartTime = req->coordStartTime;
  int rc = prepareCommand(&cmd, req, argv, argc, &status);
  if (!(rc == REDISMODULE_OK)) {
    bailOut(bc, &status);
    return REDISMODULE_OK;
  }

  MRCommand_Insert(&cmd, 0, "_FT.DEBUG", sizeof("_FT.DEBUG") - 1);
  // insert also debug params at the end
  for (size_t i = 0; i < debug_argv_count; i++) {
    size_t n;
    const char *arg = RedisModule_StringPtrLen(debug_params.debug_argv[i], &n);
    MRCommand_Append(&cmd, arg, n);
  }

#ifdef ENABLE_ASSERT
  SyncPoint_Wait("AfterCoordSearchPrepare");
#endif
  if (QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    MRCommand_Free(&cmd);
    RedisModule_UnblockClient(bc, &req->base);
    return REDISMODULE_OK;
  }

  MRCtx_SetReduceFunction(mrctx, CoordSearchReducer_Schedule);
  MR_FanoutSearch(mrctx, cmd);
  return REDISMODULE_OK;
}

static void DEBUG_DistSearchCommandHandler(void *pd) {
  searchRequestCtx *req = pd;
  struct MRCtx *mrctx = req->mrctx;
  if (req->profileArgs) {
    req->coordQueueTime = rs_wall_clock_now_ns() - req->coordStartTime;
  }
  if (!QueryRequestLimits_IsBlockedClientTimedOut(&req->base.limits)) {
    searchReqCtx_SetExecutionStage(req, QUERY_TIMEOUT_STAGE_PIPELINE);
  }
  DEBUG_FlatSearchCommandHandler(req);
#ifdef ENABLE_ASSERT
  SyncPoint_Wait("CoordSearchWorkerDone");
#endif
  MRCtx_DecrRef(mrctx);
}
