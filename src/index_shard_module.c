/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#include "index_shard_module.h"

#include <stdio.h>
#include <string.h>
#include <strings.h>

#include "aggregate/aggregate.h"
#include "aggregate/aggregate_debug.h"
#include "alias.h"
#include "commands.h"
#include "coord/index_list_command.h"
#include "cursor.h"
#include "doc_table.h"
#include "document.h"
#include "gc/gc.h"
#include "gc/index_gc_settings.h"
#include "hybrid/hybrid_exec.h"
#include "indexes.h"
#include "indexes_scan.h"
#include "info/info_redis/threads/current_thread.h"
#include "legacy_types.h"
#include "module_utils.h"
#include "notifications.h"
#include "obfuscation/hidden.h"
#include "profile/options.h"
#include "query_error_ffi.h"
#include "query_internal.h"
#include "query_param.h"
#include "redis_index.h"
#include "reply.h"
#include "resp3.h"
#include "rmalloc.h"
#include "rmutil/args.h"
#include "rmutil/strings.h"
#include "rmutil/util.h"
#include "rules.h"
#include "search_disk.h"
#include "spell_check.h"
#include "synonym_map.h"
#include "tag_index.h"
#include "trie/levenshtein.h"
#include "triemap_ffi.h"
#include "util/arr/arr.h"
#include "util/references.h"

// Validates ACL key-space permissions w.r.t the given index spec for Redis
// Enterprise environments only.
static inline bool checkEnterpriseACL(RedisModuleCtx *ctx, IndexSpec *sp) {
  return !RS_IsEnterpriseServer() || ACLUserMayAccessIndex(ctx, sp);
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

int AliasAddCommandIfNX(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return AliasAddCommandCommon(ctx, argv, argc, true);
}

// FT.ALIASADD <NAME> <TARGET>
int AliasAddCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  return AliasAddCommandCommon(ctx, argv, argc, false);
}

int AliasDelCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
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

int AliasDelIfExCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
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

int AliasUpdateCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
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

int IndexShard_RegisterCursorCommands(RedisModuleCtx* ctx, RedisModuleCommand *cursorCommand) {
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

int IndexShard_RegisterTypesAndLoadingEvents(RedisModuleCtx *ctx) {
  RM_TRY_F(Indexes_RegisterType, ctx);
  RM_TRY_F(RegisterLegacyTypes, ctx);
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_Loading, RDB_LoadingEvent);
  RedisModule_SubscribeToServerEvent(ctx, RedisModuleEvent_LoadingProgress, LoadingProgressCallback);
  return REDISMODULE_OK;
}

int IndexShard_RegisterDropCommands(RedisModuleCtx *ctx, bool proxy_coord) {
  const CommandKeys indexOnlyCmdArgs = DEFINE_COMMAND_KEYS(0, 0, 0);
  // Special cases: Register drop commands which write to arbitrary keys
  SearchCommand arbitraryWriteCommands[] = {
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_DROP_CMD),            DropIndexCommand,         "write", NULL,                NONE,             "write slow dangerous", true, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_DROP_INDEX_CMD),      DropIndexCommand,         "write", SetFtDropindexInfo,  SET_COMMAND_INFO, "write slow dangerous", true, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_DROP_IF_X_CMD),       DropIfExistsIndexCommand, "write", NULL,                NONE,             "write slow dangerous", true, indexOnlyCmdArgs, !proxy_coord),
    DEFINE_COMMAND(CMD_FOR_COORDINATOR(RS_DROP_INDEX_IF_X_CMD), DropIfExistsIndexCommand, "write", NULL,                NONE,             "write slow dangerous", true, indexOnlyCmdArgs, !proxy_coord),
  };

  return CreateArbitraryWriteSearchCommands(ctx, arbitraryWriteCommands,
                                            sizeof(arbitraryWriteCommands) / sizeof(arbitraryWriteCommands[0]));
}
