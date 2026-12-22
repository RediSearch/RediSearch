/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "rules.h"

#include <stdint.h>
#include <string.h>
#include <strings.h>

#include "triemap_ffi.h"
#include "aggregate/expr/expression.h"
#include "aggregate/expr/exprast.h"
#include "document.h"
#include "json.h"
#include "rdb.h"
#include "fast_float/fast_float_strtod.h"
#include "util/likely.h"
#include "spec.h"
#include "rmutil/rm_assert.h"
#include "doc_table.h"
#include "inverted_index.h"
#include "query_error_ffi.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "search_ctx.h"
#include "util/dict/dict.h"
#include "value_ffi.h"
#include "obfuscation/obfuscation_api.h"


TrieMap *SchemaPrefixes_g = NULL;

///////////////////////////////////////////////////////////////////////////////////////////////

const char *DocumentType_ToString(DocumentType type) {
  switch (type) {
    case DocumentType_Hash:
      return "HASH";
    case DocumentType_Json:
      return "JSON";
    case DocumentType_Unsupported:
    default:
      return "";
  }
}

int DocumentType_Parse(const char *type_str, DocumentType *type, QueryError *status) {
  if (!type_str || !strcasecmp(type_str, RULE_TYPE_HASH)) {
    *type = DocumentType_Hash;
    return REDISMODULE_OK;
  } else if (japi && !strcasecmp(type_str, RULE_TYPE_JSON)) {
    *type = DocumentType_Json;
    return REDISMODULE_OK;
  }
  QueryError_SetWithUserDataFmt(status, QUERY_ERROR_CODE_ADD_ARGS, "Invalid rule type", ": %s", type_str);
  return REDISMODULE_ERR;
}

///////////////////////////////////////////////////////////////////////////////////////////////

void SchemaRuleArgs_Free(SchemaRuleArgs *rule_args) {
  // free rule_args
  if (!rule_args) return;
#define FREE_IF_NEEDED(arg) \
  if (arg) rm_free(arg)
  FREE_IF_NEEDED(rule_args->filter_exp_str);
  FREE_IF_NEEDED(rule_args->lang_default);
  FREE_IF_NEEDED(rule_args->lang_field);
  FREE_IF_NEEDED(rule_args->payload_field);
  FREE_IF_NEEDED(rule_args->score_default);
  FREE_IF_NEEDED(rule_args->score_field);
  FREE_IF_NEEDED((char *)rule_args->type);
  for (size_t i = 0; i < rule_args->nprefixes; ++i) {
    rm_free((char *)rule_args->prefixes[i]);
  }
  rm_free(rule_args->prefixes);
  rm_free(rule_args);
}

void LegacySchemaRulesArgs_Free(RedisModuleCtx *ctx) {
  if (!legacySpecRules) return;
  dictIterator *iter = dictGetIterator(legacySpecRules);
  dictEntry *entry = NULL;
  size_t upgradeFailures = 0;
  while ((entry = dictNext(iter))) {
    SchemaRuleArgs *rule_args = dictGetVal(entry);
    SchemaRuleArgs_Free(rule_args);
    ++upgradeFailures;
  }
  if (upgradeFailures) {
    RedisModule_Log(ctx, "warning", "Indexes were defined for upgrade but failed to find %zu of them", upgradeFailures);
  }
  dictReleaseIterator(iter);
  dictEmpty(legacySpecRules, NULL);
  dictRelease(legacySpecRules);
  legacySpecRules = NULL;
}

// Shared body for SchemaRule_Create / SchemaRule_CreateWithPrefixesAC. The
// prefix list is taken from `prefixes_ac` if non-NULL, otherwise from
// `args->prefixes` (count `args->nprefixes`). The cursor, if used, is consumed.
static SchemaRule *SchemaRule_CreateInternal(SchemaRuleArgs *args, ArgsCursor *prefixes_ac,
                                             StrongRef ref, QueryError *status) {
  SchemaRule *rule = rm_calloc(1, sizeof(*rule));

  if (DocumentType_Parse(args->type, &rule->type, status) == REDISMODULE_ERR) {
    goto error;
  }

  rule->filter_exp_str = args->filter_exp_str ? NewHiddenString(args->filter_exp_str, strlen(args->filter_exp_str), true) : NULL;
  rule->lang_field = args->lang_field ? rm_strdup(args->lang_field) : NULL;
  rule->score_field = args->score_field ? rm_strdup(args->score_field) : NULL;
  rule->payload_field = args->payload_field ? rm_strdup(args->payload_field) : NULL;
  if (rule->type == DocumentType_Json) {
    if (rule->lang_field) {
      rule->compiled_lang_path = japi->pathParseNoErrorMsg(rule->lang_field);
    }
    if (rule->score_field) {
      rule->compiled_score_path = japi->pathParseNoErrorMsg(rule->score_field);
    }
  }

  if (args->score_default) {
    double score;
    char *endptr = {0};
    score = fast_float_strtod(args->score_default, &endptr);
    if (args->score_default == endptr || score < 0 || score > 1) {
      QueryError_SetError(status, QUERY_ERROR_CODE_ADD_ARGS, "Invalid score");
      goto error;
    }
    rule->score_default = score;
  } else {
    rule->score_default = DEFAULT_SCORE;
  }

  if (args->lang_default) {
    RSLanguage lang = RSLanguage_Find(args->lang_default, strlen(args->lang_default));
    if (lang == RS_LANG_UNSUPPORTED) {
      QueryError_SetError(status, QUERY_ERROR_CODE_ADD_ARGS, "Invalid language");
      goto error;
    }
    rule->lang_default = lang;
  } else {
    rule->lang_default = DEFAULT_LANGUAGE;
  }

  if (prefixes_ac) {
    size_t nprefixes = AC_NumRemaining(prefixes_ac);
    if (unlikely(nprefixes > MAX_SCHEMA_PREFIXES)) {
      QueryError_SetWithoutUserDataFmt(
          status, QUERY_ERROR_CODE_LIMIT,
          "Number of prefixes (%zu) exceeds maximum allowed (%d)",
          nprefixes, MAX_SCHEMA_PREFIXES);
      goto error;
    }
    rule->prefixes = array_new(HiddenUnicodeString*, nprefixes);
    for (size_t i = 0; i < nprefixes; ++i) {
      size_t prefix_len = 0;
      const char *prefix = AC_GetStringNC(prefixes_ac, &prefix_len);
      array_append(rule->prefixes, NewHiddenUnicodeStringWithLen(prefix, prefix_len));
    }
  } else {
    if (unlikely(args->nprefixes > MAX_SCHEMA_PREFIXES)) {
      QueryError_SetWithoutUserDataFmt(
          status, QUERY_ERROR_CODE_LIMIT,
          "Number of prefixes (%d) exceeds maximum allowed (%d)",
          args->nprefixes, MAX_SCHEMA_PREFIXES);
      goto error;
    }
    rule->prefixes = array_new(HiddenUnicodeString*, args->nprefixes);
    for (int i = 0; i < args->nprefixes; ++i) {
      HiddenUnicodeString *prefix =
          args->prefix_lens
              ? NewHiddenUnicodeStringWithLen(args->prefixes[i], args->prefix_lens[i])
              : NewHiddenUnicodeString(args->prefixes[i]);
      array_append(rule->prefixes, prefix);
    }
  }

  if (rule->filter_exp_str) {
    rule->filter_exp = ExprAST_Parse(rule->filter_exp_str, status);
    if (!rule->filter_exp) {
      QueryError_SetError(status, QUERY_ERROR_CODE_ADD_ARGS, "Invalid expression");
      goto error;
    }
  }

  if (args->index_all) {
    // Validate the arg (if it's not ENABLE or DISABLE -> throw an error)
    if (!strcasecmp(args->index_all, "enable")) {
      rule->index_all = true;
    } else if (!strcasecmp(args->index_all, "disable")) {
      rule->index_all = false;
    } else {
      QueryError_SetError(status, QUERY_ERROR_CODE_ADD_ARGS, "Invalid argument for `INDEXALL`, use ENABLE/DISABLE");
      goto error;
    }
  }

  for (int i = 0; i < array_len(rule->prefixes); ++i) {
    SchemaPrefixes_Add(rule->prefixes[i], ref);
  }

  return rule;

error:
  SchemaRule_Free(rule);
  return NULL;
}

SchemaRule *SchemaRule_Create(SchemaRuleArgs *args, StrongRef ref, QueryError *status) {
  return SchemaRule_CreateInternal(args, NULL, ref, status);
}

SchemaRule *SchemaRule_CreateWithPrefixesAC(SchemaRuleArgs *args, ArgsCursor *prefixes_ac,
                                            StrongRef ref, QueryError *status) {
  return SchemaRule_CreateInternal(args, prefixes_ac, ref, status);
}

/*.
 * RSExpr_GetProperties receives from the rule filter a list off all fields within it.
 *
 * The fields within the list are compared to the list of fieldSpecs and find
 * the index for each field.
 *
 * At documentation, the field index is used to load required fields instead of
 * expensive comparisons.
 */
void SchemaRule_FilterFields(IndexSpec *spec) {
  char **properties = array_new(char *, 8);
  SchemaRule *rule = spec->rule;
  RSExpr_GetProperties(rule->filter_exp, &properties);
  int propLen = array_len(properties);
  if (array_len(properties) > 0) {
    rule->filter_fields = properties;
    rule->filter_fields_index = rm_calloc(propLen, sizeof(int));
    for (int i = 0; i < propLen; ++i) {
      for (int j = 0; j < spec->numFields; ++j) {
        // a match. save the field index for fast access
        FieldSpec *fs = spec->fields + j;
        const char* property = properties[i];
        size_t length = strlen(property);
        if (!HiddenString_CompareC(fs->fieldName, property, length)
            || !HiddenString_CompareC(fs->fieldPath, property, length)) {
          rule->filter_fields_index[i] = j;
          break;
        }
        // no match was found we will load the field by the name provided.
        rule->filter_fields_index[i] = -1;
      }
    }
  } else {
    array_free(properties);
  }
}

void SchemaRule_Free(SchemaRule *rule) {
  if (rule->compiled_lang_path) {
    japi->pathFree(rule->compiled_lang_path);
  }
  if (rule->compiled_score_path) {
    japi->pathFree(rule->compiled_score_path);
  }
  rm_free((void *)rule->lang_field);
  rm_free((void *)rule->score_field);
  rm_free((void *)rule->payload_field);
  if (rule->filter_exp_str) {
    HiddenString_Free(rule->filter_exp_str, true);
  }
  if (rule->filter_exp) {
    ExprAST_Free((RSExpr *)rule->filter_exp);
  }
  array_free_ex(rule->prefixes, HiddenUnicodeString_Free(*(HiddenUnicodeString**)ptr));
  array_free_ex(rule->filter_fields, rm_free(*(char **)ptr));
  rm_free(rule->filter_fields_index);
  rm_free((void *)rule);
}

//---------------------------------------------------------------------------------------------

static SchemaPrefixNode *SchemaPrefixNode_Create(const char *prefix, StrongRef ref) {
  SchemaPrefixNode *node = rm_calloc(1, sizeof(*node));
  node->prefix = rm_strdup(prefix);
  node->index_specs = array_new(StrongRef, 1);
  array_append(node->index_specs, ref);
  return node;
}

static void SchemaPrefixNode_Free(SchemaPrefixNode *node) {
  array_free(node->index_specs);
  rm_free(node->prefix);
  rm_free(node);
}

//---------------------------------------------------------------------------------------------

RSLanguage SchemaRule_HashLang(RedisModuleCtx *rctx, const SchemaRule *rule, RedisModuleKey *key,
                               const char *kname) {
  RSLanguage lang = rule->lang_default;
  RedisModuleString *lang_rms = NULL;
  int rv = REDISMODULE_ERR;
  size_t len = 0;
  const char *lang_s = NULL;

  if (!rule->lang_field) {
    goto done;
  }
  rv = RedisModule_HashGet(key, REDISMODULE_HASH_CFIELDS, rule->lang_field, &lang_rms, NULL);
  if (rv != REDISMODULE_OK) {
    goto done;
  }
  if (lang_rms == NULL) {
    goto done;
  }
  lang_s = RedisModule_StringPtrLen(lang_rms, &len);
  lang = RSLanguage_Find(lang_s, len);
  if (lang == RS_LANG_UNSUPPORTED) {
    const bool hide = RSGlobalConfig.hideUserDataFromLog;
    RedisModule_Log(rctx, "warning", "invalid language for key %s",
                    hide ? Obfuscate_Key(kname) : kname);
    lang = rule->lang_default;
  }
done:
  if (lang_rms) {
    RedisModule_FreeString(rctx, lang_rms);
  }
  return lang;
}

RSLanguage SchemaRule_JsonLang(RedisModuleCtx *ctx, const SchemaRule *rule, RedisJSON jsonRoot,
                               const char *kname) {
  int rv = REDISMODULE_ERR;
  JSONResultsIterator jsonIter = NULL;
  RSLanguage lang = rule->lang_default;
  const char *langStr = NULL;
  size_t len = 0;
  RedisJSON langJson = NULL;

  if (!rule->lang_field) {
    goto done;
  }

  RS_ASSERT(japi);
  if (!japi) {
    goto done;
  }

  jsonIter = JSON_GetWithCompiledPath(jsonRoot, rule->compiled_lang_path);
  if (!jsonIter) {
    goto done;
  }

  langJson = japi->next(jsonIter);
  if (!langJson || japi->getString(langJson, &langStr, &len) != REDISMODULE_OK) {
    const bool hide = RSGlobalConfig.hideUserDataFromLog;
    RedisModule_Log(ctx, "warning", "invalid field %s for key %s: not a string",
                    hide ? "LANGUAGE_FIELD" : rule->lang_field,
                    hide ? Obfuscate_Key(kname) : kname);
    goto done;
  }

  lang = RSLanguage_Find(langStr, len);
  if (lang == RS_LANG_UNSUPPORTED) {
    const bool hide = RSGlobalConfig.hideUserDataFromLog;
    RedisModule_Log(ctx, "warning", "invalid language for key %s",
                    hide ? Obfuscate_Key(kname) : kname);
    lang = rule->lang_default;
    goto done;
  }

done:
  if (jsonIter) {
    japi->freeIter(jsonIter);
  }
  return lang;
}

double SchemaRule_HashScore(RedisModuleCtx *rctx, const SchemaRule *rule, RedisModuleKey *key,
                            const char *kname) {
  double score = rule->score_default;
  RedisModuleString *score_rms = NULL;
  int rv = REDISMODULE_ERR;

  if (!rule->score_field) {
    goto done;
  }
  rv = RedisModule_HashGet(key, REDISMODULE_HASH_CFIELDS, rule->score_field, &score_rms, NULL);
  if (rv != REDISMODULE_OK) {
    goto done;
  }
  // score of 1.0 is not saved in hash
  if (score_rms == NULL) {
    goto done;
  }

  rv = RedisModule_StringToDouble(score_rms, &score);
  if (rv != REDISMODULE_OK) {
    const bool hide = RSGlobalConfig.hideUserDataFromLog;
    RedisModule_Log(rctx, "warning", "invalid score for key %s",
                    hide ? Obfuscate_Key(kname) : kname);
    score = rule->score_default;
  }
done:
  if (score_rms) {
    RedisModule_FreeString(rctx, score_rms);
  }
  return score;
}

double SchemaRule_JsonScore(RedisModuleCtx *ctx, const SchemaRule *rule, RedisJSON jsonRoot,
                            const char *kname) {
  double score = rule->score_default;
  JSONResultsIterator jsonIter = NULL;
  RedisJSON scoreJson = NULL;

  if (!rule->score_field) {
    goto done;
  }

  RS_ASSERT(japi);
  if (!japi) {
    goto done;
  }

  jsonIter = JSON_GetWithCompiledPath(jsonRoot, rule->compiled_score_path);
  if (jsonIter == NULL) {
    goto done;
  }

  scoreJson = japi->next(jsonIter);
  if (!scoreJson || japi->getDouble(scoreJson, &score) != REDISMODULE_OK) {
    const bool hide = RSGlobalConfig.hideUserDataFromLog;
    RedisModule_Log(ctx, "warning", "invalid field %s for key %s",
                    hide ? "SCORE_FIELD" : rule->score_field, hide ? Obfuscate_Key(kname) : kname);
  }

done:
  if (jsonIter) {
    japi->freeIter(jsonIter);
  }
  return score;
}

RedisModuleString *SchemaRule_HashPayload(RedisModuleCtx *rctx, const SchemaRule *rule,
                                          RedisModuleKey *key, const char *kname) {
  RedisModuleString *payload_rms = NULL;
  if (!rule->payload_field) {
    return NULL;
  }
  const char *payload_field = rule->payload_field ? rule->payload_field : UNDERSCORE_PAYLOAD;
  int rv = RedisModule_HashGet(key, REDISMODULE_HASH_CFIELDS, payload_field, &payload_rms, NULL);
  if (rv != REDISMODULE_OK) {
    if (payload_rms != NULL) RedisModule_FreeString(rctx, payload_rms);
    return NULL;
  }
  return payload_rms;
}

//---------------------------------------------------------------------------------------------

// The rule's type, filter and field names are saved with their terminating NUL (see
// SchemaRule_RdbSave) and used as C strings. Returns NULL on a short read or a malformed string.
static char *loadRuleString(RedisModuleIO *rdb, QueryError *status) {
  size_t len = 0;
  char *s = LoadStringBuffer_IOError(rdb, &len, return NULL);
  if (!savedCStringLength(s, &len)) {
    RedisModule_Free(s);
    QueryError_SetError(status, QUERY_ERROR_CODE_PARSE_ARGS,
                        "Schema rule string is not NUL-terminated");
    return NULL;
  }
  return s;
}

int SchemaRule_RdbLoad(StrongRef ref, RedisModuleIO *rdb, int encver, QueryError *status) {
  SchemaRuleArgs args = {0};
  size_t len;
#define RULEARGS_INITIAL_NUM_PREFIXES_ON_STACK 32
  char *prefixes[RULEARGS_INITIAL_NUM_PREFIXES_ON_STACK];
  size_t prefix_lens_on_stack[RULEARGS_INITIAL_NUM_PREFIXES_ON_STACK];
  size_t *prefix_lens = NULL;
  uint64_t exist = 0;
  uint64_t nprefixes_u64 = 0;
  double score_default = 0.0;
  uint64_t lang_default_u64 = DEFAULT_LANGUAGE;
  bool index_all = false;
  SchemaRule *rule = NULL;
  IndexSpec *sp = NULL;

  int ret = REDISMODULE_OK;
  args.type = loadRuleString(rdb, status);
  if (!args.type) {
    ret = REDISMODULE_ERR;
    goto cleanup;
  }

  nprefixes_u64 = LoadUnsigned_IOError(rdb, goto cleanup);

  RS_ASSERT(MAX_SCHEMA_PREFIXES <= UINT32_MAX);
  if (unlikely(nprefixes_u64 > MAX_SCHEMA_PREFIXES)) {
    QueryError_SetWithoutUserDataFmt(
        status, QUERY_ERROR_CODE_LIMIT,
        "RDB Load: Number of prefixes (%llu) exceeds maximum allowed (%d)",
        (unsigned long long)nprefixes_u64, MAX_SCHEMA_PREFIXES);
    ret = REDISMODULE_ERR;
    goto cleanup;
  }
  args.nprefixes = (unsigned int)nprefixes_u64;
  if (args.nprefixes <= RULEARGS_INITIAL_NUM_PREFIXES_ON_STACK) {
    args.prefixes = (const char **)prefixes;
    memset(args.prefixes, 0, args.nprefixes * sizeof(*args.prefixes));
    prefix_lens = prefix_lens_on_stack;
  } else {
    args.prefixes = rm_calloc(args.nprefixes, sizeof(*args.prefixes));
    prefix_lens = rm_calloc(args.nprefixes, sizeof(*prefix_lens));
  }
  args.prefix_lens = prefix_lens;

  // Prefixes may contain NUL bytes (FT.CREATE is binary-safe), so keep the
  // serialized length rather than relying on strlen.
  for (size_t i = 0; i < args.nprefixes; ++i) {
    args.prefixes[i] = LoadStringBuffer_IOError(rdb, &len, goto cleanup);
    // The saver appends a terminating NUL that is not part of the prefix.
    if (len > 0 && args.prefixes[i][len - 1] == '\0') {
      --len;
    }
    prefix_lens[i] = len;
  }

  exist = LoadUnsigned_IOError(rdb, goto cleanup);
  if (exist) {
    args.filter_exp_str = loadRuleString(rdb, status);
    if (!args.filter_exp_str) {
      ret = REDISMODULE_ERR;
      goto cleanup;
    }
  }
  exist = LoadUnsigned_IOError(rdb, goto cleanup);
  if (exist) {
    args.lang_field = loadRuleString(rdb, status);
    if (!args.lang_field) {
      ret = REDISMODULE_ERR;
      goto cleanup;
    }
  }
  exist = LoadUnsigned_IOError(rdb, goto cleanup);
  if (exist) {
    args.score_field = loadRuleString(rdb, status);
    if (!args.score_field) {
      ret = REDISMODULE_ERR;
      goto cleanup;
    }
  }
  exist = LoadUnsigned_IOError(rdb, goto cleanup);
  if (exist) {
    args.payload_field = loadRuleString(rdb, status);
    if (!args.payload_field) {
      ret = REDISMODULE_ERR;
      goto cleanup;
    }
  }
  score_default = LoadDouble_IOError(rdb, goto cleanup);
  lang_default_u64 = LoadUnsigned_IOError(rdb, goto cleanup);
  if (lang_default_u64 >= RS_LANG_UNSUPPORTED) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_PARSE_ARGS,
                                     "RDB Load: Invalid default language (%llu)",
                                     (unsigned long long)lang_default_u64);
    ret = REDISMODULE_ERR;
    goto cleanup;
  }
  if (encver >= INDEX_INDEXALL_VERSION) {
    index_all = LoadUnsigned_IOError(rdb, goto cleanup);
  }

  rule = SchemaRule_Create(&args, ref, status);
  if (!rule) {
    ret = REDISMODULE_ERR;
    goto cleanup;
  }
  rule->score_default = score_default;
  rule->lang_default = (RSLanguage)lang_default_u64;
  rule->index_all = index_all;

  // No need to validate the reference here, since we are loading it from the RDB
  sp = StrongRef_Get(ref);
  sp->rule = rule;
  SchemaRule_FilterFields(sp);

cleanup:
  if (args.type) {
    RedisModule_Free((char *)args.type);
  }
  for (size_t i = 0; i < args.nprefixes; ++i) {
    if (args.prefixes[i]) {
      RedisModule_Free((char *)args.prefixes[i]);
    }
  }
  if (args.nprefixes > RULEARGS_INITIAL_NUM_PREFIXES_ON_STACK) {
    rm_free(args.prefixes);
    rm_free(prefix_lens);
  }
  if (args.filter_exp_str) {
    RedisModule_Free(args.filter_exp_str);
  }
  if (args.lang_field) {
    RedisModule_Free(args.lang_field);
  }
  if (args.score_field) {
    RedisModule_Free(args.score_field);
  }
  if (args.payload_field) {
    RedisModule_Free(args.payload_field);
  }
  if (!RedisModule_IsIOError(rdb))
    return ret;
  return REDISMODULE_ERR;
}

void SchemaRule_RdbSave(SchemaRule *rule, RedisModuleIO *rdb) {
  // the +1 is so we will save the \0
  const char *ruleTypeStr = DocumentType_ToString(rule->type);
  RedisModule_SaveStringBuffer(rdb, ruleTypeStr, strlen(ruleTypeStr) + 1);
  RedisModule_SaveUnsigned(rdb, array_len(rule->prefixes));
  for (size_t i = 0; i < array_len(rule->prefixes); ++i) {
    HiddenUnicodeString_SaveToRdb(rule->prefixes[i], rdb);
  }
  if (rule->filter_exp_str) {
    RedisModule_SaveUnsigned(rdb, 1);
    HiddenString_SaveToRdb(rule->filter_exp_str, rdb);
  } else {
    RedisModule_SaveUnsigned(rdb, 0);
  }
  if (rule->lang_field) {
    RedisModule_SaveUnsigned(rdb, 1);
    RedisModule_SaveStringBuffer(rdb, rule->lang_field, strlen(rule->lang_field) + 1);
  } else {
    RedisModule_SaveUnsigned(rdb, 0);
  }
  if (rule->score_field) {
    RedisModule_SaveUnsigned(rdb, 1);
    RedisModule_SaveStringBuffer(rdb, rule->score_field, strlen(rule->score_field) + 1);
  } else {
    RedisModule_SaveUnsigned(rdb, 0);
  }
  if (rule->payload_field) {
    RedisModule_SaveUnsigned(rdb, 1);
    RedisModule_SaveStringBuffer(rdb, rule->payload_field, strlen(rule->payload_field) + 1);
  } else {
    RedisModule_SaveUnsigned(rdb, 0);
  }
  RedisModule_SaveDouble(rdb, rule->score_default);
  RedisModule_SaveUnsigned(rdb, rule->lang_default);
  RedisModule_SaveUnsigned(rdb, rule->index_all);
}

bool SchemaRule_FilterPasses(EvalCtx *r, RSExpr *filter_exp) {
  return EvalCtx_EvalExpr(r, filter_exp) == EXPR_EVAL_OK &&
         RSValue_BoolTest(r->res);
}

bool SchemaRule_ShouldIndex(struct IndexSpec *sp, RedisModuleString *keyname, DocumentType type,
                            RedisModuleKey *openKey) {
  // check type
  if (type != sp->rule->type) {
    return false;
  }

  size_t keyLen = 0;
  const char *keyCstr = RedisModule_StringPtrLen(keyname, &keyLen);

  // check prefixes (always found for an index with no prefixes)
  bool match = false;
  HiddenUnicodeString **prefixes = sp->rule->prefixes;
  for (int i = 0; i < array_len(prefixes); ++i) {
    // Keys and prefixes are binary and may contain NUL bytes, so compare lengths and bytes.
    size_t length = 0;
    const char* prefix = HiddenUnicodeString_GetUnsafe(prefixes[i], &length);
    if (length <= keyLen && !memcmp(keyCstr, prefix, length)) {
      match = true;
      break;
    }
  }
  if (!match) {
    return false;
  }

  // check filters
  bool ret = true;
  SchemaRule *rule = sp->rule;
  if (rule->filter_exp) {
    EvalCtx *r = EvalCtx_Create(EVAL_MODE_INDEX);

    RedisSearchCtx sctx = { .redisCtx = RSDummyContext };
    QueryError status = QueryError_Default();
    RLookup_LoadRuleFields(&sctx, &r->lk, &r->row, sp, keyCstr, openKey, &status);
    QueryError_ClearError(&status); // TODO: report errors

    ret = SchemaRule_FilterPasses(r, rule->filter_exp);
    EvalCtx_Destroy(r);
  }

  return ret;
}


///////////////////////////////////////////////////////////////////////////////////////////////

void SchemaPrefixes_Create() {
  if (!SchemaPrefixes_g) {
    SchemaPrefixes_g = NewTrieMap();
  }
}

static void freePrefixNode(void *ctx) {
  SchemaPrefixNode_Free(ctx);
}

void SchemaPrefixes_Free(TrieMap *t) {
  TrieMap_Free(t, freePrefixNode);
}

void SchemaPrefixes_Add(HiddenUnicodeString *prefix, StrongRef ref) {
  size_t len = 0;
  const char *prefix_cstr = HiddenUnicodeString_GetUnsafe(prefix, &len);
  void *p = TrieMap_Find(SchemaPrefixes_g, prefix_cstr, len);
  if (p == TRIEMAP_NOTFOUND) {
    SchemaPrefixNode *node = SchemaPrefixNode_Create(prefix_cstr, ref);
    TrieMap_Add(SchemaPrefixes_g, prefix_cstr, len, node, NULL);
  } else {
    SchemaPrefixNode *node = (SchemaPrefixNode *)p;
    array_append(node->index_specs, ref);
  }
}

void SchemaPrefixes_RemoveSpec(StrongRef ref) {
  IndexSpec *spec = StrongRef_Get(ref);
  if (!spec || !spec->rule || !spec->rule->prefixes) return;

  arrayof(HiddenUnicodeString *) prefixes = spec->rule->prefixes;
  for (int i = 0; i < array_len(prefixes); ++i) {
    // retrieve list of specs matching the prefix
    size_t len = 0;
    const char* prefix = HiddenUnicodeString_GetUnsafe(prefixes[i], &len);
    SchemaPrefixNode *node = TrieMap_Find(SchemaPrefixes_g, prefix, len);
    if (node == TRIEMAP_NOTFOUND) {
      continue;
    }
    // iterate over specs list and remove
    for (int j = 0; j < array_len(node->index_specs); ++j) {
      if (StrongRef_Equals(node->index_specs[j], ref)) {
        array_del_fast(node->index_specs, j);
        if (array_len(node->index_specs) == 0) {
          // if all specs were deleted, remove the node
          TrieMap_Delete(SchemaPrefixes_g, prefix, len, (freeCB)SchemaPrefixNode_Free);
        }
        break;
      }
    }
  }
}

///////////////////////////////////////////////////////////////////////////////////////////////
