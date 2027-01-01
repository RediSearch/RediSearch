/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "field_spec.h"
#include "json.h"

#include <sys/param.h>

#include "rmalloc.h"
#include "rmutil/rm_assert.h"
#include "vector_index.h"
#include "geometry/geometry_api.h"
#include "tag_index.h"
#include "numeric_range_tree_ffi.h"
#include "sparse_vector_index_ffi.h"
#include "compound_field_index_ffi.h"
#include "nested_field.h"
#include "rdb.h"
#include "info/global_stats.h"
#include "obfuscation/obfuscation_api.h"
#include "search_disk.h"
#include "inverted_index.h"
#include "reply.h"
#include "search_disk_types.h"
#include "spec.h"

void FieldSpec_Cleanup(FieldSpec* fs) {
  if (fs->compiledPath) {
    japi->pathFree(fs->compiledPath);
    fs->compiledPath = NULL;
  }
  // if `AS` was not used, name and path are pointing at the same string
  if (fs->fieldPath && fs->fieldName != fs->fieldPath) {
    HiddenString_Free(fs->fieldPath, true);
  }
  fs->fieldPath = NULL;
  if (fs->fieldName) {
    HiddenString_Free(fs->fieldName, true);
    fs->fieldName = NULL;
  }

  if (FIELD_IS(fs, INDEXFLD_T_VECTOR)) {
    VecSimParams_Cleanup(&fs->vectorOpts.vecSimParams);
    if (fs->vectorOpts.vecSimIndex) {
      // diskCtx.indexName is set for every disk-backed field (when its
      // storage is opened, or earlier by FieldSpec_RdbLoad) and stays
      // set even before storage is bound. Use it as the disk-vs-RAM
      // discriminator so an empty-but-unbound vector index loaded from RDB
      // is still torn down via the disk path.
      if (fs->vectorOpts.diskCtx.indexName) {
        SearchDisk_FreeVectorIndex(fs->vectorOpts.vecSimIndex);
      } else {
        VecSimIndex_Free(fs->vectorOpts.vecSimIndex);
      }
      fs->vectorOpts.vecSimIndex = NULL;
    }
    if (fs->vectorOpts.diskCtx.indexName) {
      rm_free((void *)fs->vectorOpts.diskCtx.indexName);
      fs->vectorOpts.diskCtx.indexName = NULL;
    }
  }
  if (FIELD_IS(fs, INDEXFLD_T_GEOMETRY)) {
    if (fs->geometryOpts.geometryIndex) {
      GeometryApi_Get(fs->geometryOpts.geometryIndex)->freeIndex(fs->geometryOpts.geometryIndex);
      fs->geometryOpts.geometryIndex = NULL;
    }
  }
  if (FIELD_IS(fs, INDEXFLD_T_TAG)) {
    if (fs->tagOpts.tagIndex) {
      TagIndex_Free(fs->tagOpts.tagIndex);
      fs->tagOpts.tagIndex = NULL;
    }
  }
  if (FIELD_IS(fs, INDEXFLD_T_NUMERIC | INDEXFLD_T_GEO)) {
    if (fs->tree) {
      NumericRangeTree_Free(fs->tree);
      fs->tree = NULL;
    }
  }
  if (FIELD_IS(fs, INDEXFLD_T_SPARSE_VECTOR)) {
    SparseVectorIndex_Free(fs->sparseVecOpts.sparseVecIndex);
    fs->sparseVecOpts.sparseVecIndex = NULL;
  }
  if (FIELD_IS(fs, INDEXFLD_T_NESTED)) {
    CompoundFieldIndex_Free(fs->nestedOpts.compoundIndex);
    fs->nestedOpts.compoundIndex = NULL;
    NestedDef *def = fs->nestedOpts.def;
    for (uint8_t i = 0; def && i < def->numSubFields; i++) {
      NestedSubField *sub = &def->subFields[i];
      if (sub->compiledPath) {
        japi->pathFree(sub->compiledPath);
      }
      rm_free(sub->name);
      rm_free(sub->path);
    }
    rm_free(def);
    fs->nestedOpts.def = NULL;
  }
}

void FieldSpec_InitNested(FieldSpec *fs) {
  // Field creation writes TAG defaults into the shared union; overwrite them before anything
  // can fail and reach FieldSpec_Cleanup.
  fs->nestedOpts.def = rm_calloc(1, sizeof(*fs->nestedOpts.def));
  fs->nestedOpts.compoundIndex = NULL;
  fs->types |= INDEXFLD_T_NESTED;
}

bool NestedDef_IsKeyed(const NestedDef *def) {
  for (uint8_t i = 0; i < def->numSubFields; i++) {
    if (def->subFields[i].source == NestedSource_Key) {
      return true;
    }
  }
  return false;
}

size_t FieldSpec_NestedNumLevels(const FieldSpec *fs) {
  RS_ASSERT(FIELD_IS(fs, INDEXFLD_T_NESTED));
  const NestedDef *def = fs->nestedOpts.def;
  RS_ASSERT(def->numSubFields >= NESTED_MIN_SUBFIELDS);
  // Every sub-field but the last routes, on a TAG value; the last is the terminal.
  return def->numSubFields - 1;
}

NestedTerminalKind FieldSpec_NestedTerminalKind(const FieldSpec *fs) {
  const NestedDef *def = fs->nestedOpts.def;
  const NestedSubField *terminal = &def->subFields[FieldSpec_NestedNumLevels(fs)];
  return terminal->type == INDEXFLD_T_TAG ? NestedTerminalKind_Tag : NestedTerminalKind_Numeric;
}

bool FieldSpec_BuildCompoundIndex(FieldSpec *fs, char *err, size_t errLen) {
  struct CompoundFieldIndex *index =
      CompoundFieldIndex_New(FieldSpec_NestedNumLevels(fs), FieldSpec_NestedTerminalKind(fs),
                      RSGlobalConfig.numericCompress, SearchDisk_IsEnabled(), err, errLen);
  if (!index) {
    return false;
  }
  CompoundFieldIndex_Free(fs->nestedOpts.compoundIndex);
  fs->nestedOpts.compoundIndex = index;
  return true;
}

typedef struct {
  RedisModuleIO *rdb;
  const struct CompoundFieldIndex *index;
  // Whether each terminal keeps the value counts of a disk tag terminal, saved after its path.
  bool tagCounts;
} NestedTerminalSaver;

/* True when the terminals of `index` keep the value counts of disk tag terminals. */
static bool nestedTerminalsKeepTagCounts(const FieldSpec *fs,
                                         const struct CompoundFieldIndex *index) {
  return CompoundFieldIndex_IsOnDisk(index) &&
         FieldSpec_NestedTerminalKind(fs) == NestedTerminalKind_Tag;
}

/* Save one terminal of a NESTED field: its id, then its routing values, then a disk tag
 * terminal's value counts. */
static void saveNestedTerminal(void *ctx, uint64_t id, const char *const *keys,
                                 const size_t *keyLens, size_t numKeys) {
  NestedTerminalSaver *saver = ctx;
  RedisModule_SaveUnsigned(saver->rdb, id);
  for (size_t i = 0; i < numKeys; i++) {
    RedisModule_SaveStringBuffer(saver->rdb, keys[i], keyLens[i]);
  }
  if (saver->tagCounts) {
    CompoundFieldIndex_RdbSaveTagCounts(saver->index, keys, keyLens, numKeys, saver->rdb);
  }
}

void FieldSpec_RdbSaveNestedTerminals(RedisModuleIO *rdb, const FieldSpec *fs) {
  RS_ASSERT(FIELD_IS(fs, INDEXFLD_T_NESTED));
  const struct CompoundFieldIndex *index = fs->nestedOpts.compoundIndex;
  NestedTerminalSaver saver = {
      .rdb = rdb, .index = index, .tagCounts = nestedTerminalsKeepTagCounts(fs, index)};
  RedisModule_SaveUnsigned(rdb, CompoundFieldIndex_NumTerminals(index));
  CompoundFieldIndex_ForEachTerminalById(index, saveNestedTerminal, &saver);
  RedisModule_SaveUnsigned(rdb, CompoundFieldIndex_NextTerminalId(index));
}

int FieldSpec_RdbLoadNestedTerminals(RedisModuleIO *rdb, FieldSpec *fs) {
  RS_ASSERT(FIELD_IS(fs, INDEXFLD_T_NESTED));
  struct CompoundFieldIndex *index = fs->nestedOpts.compoundIndex;
  const size_t numKeys = FieldSpec_NestedNumLevels(fs);
  const char *keys[NESTED_MAX_SUBFIELDS - 1] = {0};
  size_t keyLens[NESTED_MAX_SUBFIELDS - 1] = {0};
  char err[256];
  int rc = REDISMODULE_ERR;
  // The routing values of the terminal being read, to free on every path out.
  size_t loaded = 0;
  // Declared before the first jump to cleanup, which must not skip an initialization.
  uint64_t id, next;
  bool ok;
  const bool tagCounts = nestedTerminalsKeepTagCounts(fs, index);

  uint64_t numTerminals = LoadUnsigned_IOError(rdb, return REDISMODULE_ERR);
  for (uint64_t t = 0; t < numTerminals; t++) {
    id = LoadUnsigned_IOError(rdb, goto cleanup);
    for (loaded = 0; loaded < numKeys;) {
      keys[loaded] = RedisModule_LoadStringBuffer(rdb, &keyLens[loaded]);
      if (!keys[loaded]) goto cleanup;
      // Counted before the error check, so a buffer returned with an error is freed too.
      loaded++;
      if (RedisModule_IsIOError(rdb)) goto cleanup;
    }
    ok = CompoundFieldIndex_RestoreTerminal(index, keys, keyLens, numKeys, id, err, sizeof(err)) &&
         (!tagCounts || CompoundFieldIndex_RdbLoadTagCounts(index, keys, keyLens, numKeys, rdb,
                                                            err, sizeof(err)));
    for (size_t i = 0; i < loaded; i++) {
      RedisModule_Free((char *)keys[i]);
    }
    loaded = 0;
    if (!ok) {
      RedisModule_LogIOError(rdb, "warning", "Invalid NESTED terminal: %s", err);
      goto cleanup;
    }
  }
  next = LoadUnsigned_IOError(rdb, goto cleanup);
  if (!CompoundFieldIndex_RestoreNextTerminalId(index, next, err, sizeof(err))) {
    RedisModule_LogIOError(rdb, "warning", "Invalid NESTED terminal id: %s", err);
    goto cleanup;
  }
  rc = REDISMODULE_OK;

cleanup:
  for (size_t i = 0; i < loaded; i++) {
    RedisModule_Free((char *)keys[i]);
  }
  return rc;
}

bool FieldSpec_CompileNestedPaths(FieldSpec *fs) {
  RS_ASSERT(FIELD_IS(fs, INDEXFLD_T_NESTED));
  for (uint8_t i = 0; i < fs->nestedOpts.def->numSubFields; i++) {
    NestedSubField *sub = &fs->nestedOpts.def->subFields[i];
    if (sub->source == NestedSource_Path && !sub->compiledPath) {
      sub->compiledPath = japi->pathParseNoErrorMsg(sub->path);
      if (!sub->compiledPath) {
        return false;
      }
    }
  }
  return true;
}

struct SparseVectorIndex *FieldSpec_OpenSparseVectorIndex(FieldSpec *fs, bool create_if_missing) {
  RS_ASSERT(FIELD_IS(fs, INDEXFLD_T_SPARSE_VECTOR));
  if (!fs->sparseVecOpts.sparseVecIndex && create_if_missing) {
    fs->sparseVecOpts.sparseVecIndex =
        SparseVectorIndex_New(fs->sparseVecOpts.dim, fs->sparseVecOpts.metric);
  }
  return fs->sparseVecOpts.sparseVecIndex;
}

void FieldSpec_SetSortable(FieldSpec* fs) {
  RS_LOG_ASSERT(!(fs->options & FieldSpec_Dynamic), "dynamic fields cannot be sortable");
  fs->options |= FieldSpec_Sortable;
}

const char *FieldSpec_GetTypeNames(int idx) {
  switch (idx) {
  case IXFLDPOS_FULLTEXT:      return SPEC_TEXT_STR;
  case IXFLDPOS_TAG:           return SPEC_TAG_STR;
  case IXFLDPOS_NUMERIC:       return SPEC_NUMERIC_STR;
  case IXFLDPOS_GEO:           return SPEC_GEO_STR;
  case IXFLDPOS_VECTOR:        return SPEC_VECTOR_STR;
  case IXFLDPOS_GEOMETRY:      return SPEC_GEOMETRY_STR;
  case IXFLDPOS_SPARSE_VECTOR: return SPEC_SPARSE_VECTOR_STR;
  case IXFLDPOS_NESTED:
    return SPEC_NESTED_STR;

  default:
    RS_ABORT_ALWAYS("oops");
  }
}

/**
 * True iff `changedFields` names the document field `fs` is fed from
 * */
bool FieldSpec_IsInChangeSet(const FieldSpec *fs, RedisModuleString **changedFields,
                             size_t numChangedFields) {
  if (!changedFields) {
    return false;
  }
  for (size_t i = 0; i < numChangedFields; ++i) {
    size_t length = 0;
    const char *field = RedisModule_StringPtrLen(changedFields[i], &length);
    if (FieldSpec_PathEquals(fs, field, length)) {
      return true;
    }
  }
  return false;
}

void FieldSpec_AddError(FieldSpec *fs, ConstErrorMessage withoutUserData, ConstErrorMessage withUserData, RedisModuleString *key) {
  IndexError_AddError(&fs->indexError, withoutUserData, withUserData, key);
  FieldsGlobalStats_UpdateIndexError(fs->types, 1);
}

size_t FieldSpec_GetIndexErrorCount(const FieldSpec *fs) {
  return IndexError_ErrorCount(&fs->indexError);
}

static char *FormatFieldNameOrPath(t_uniqueId fieldId, HiddenString* name, void (*callback)(t_uniqueId, char*), bool obfuscate) {
  char obfuscated[MAX(MAX_OBFUSCATED_FIELD_NAME, MAX_OBFUSCATED_PATH_NAME)];
  const char* value = obfuscated;
  if (obfuscate) {
    callback(fieldId, obfuscated);
  } else {
    value = HiddenString_GetUnsafe(name, NULL);
  }
  if (isUnsafeForSimpleString(value)) {
    return escapeSimpleString(value);
  } else {
    return rm_strdup(value);
  }
}

char *FieldSpec_FormatName(const FieldSpec *fs, bool obfuscate) {
  return FormatFieldNameOrPath(fs->index, fs->fieldName, Obfuscate_Field, obfuscate);
}

char *FieldSpec_FormatPath(const FieldSpec *fs, bool obfuscate) {
  return FormatFieldNameOrPath(fs->index, fs->fieldPath, Obfuscate_FieldPath, obfuscate);
}
