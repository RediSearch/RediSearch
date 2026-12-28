/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include "index_definition.h"

#include "rmalloc.h"
#include "util/dict.h"

struct IndexDefRegistry {
  dict *by_name;
};

static void copyFieldDefinition(FieldSpec *dst, const FieldSpec *src) {
  dst->fieldName = HiddenString_Duplicate(src->fieldName);
  dst->fieldPath =
      src->fieldPath == src->fieldName ? dst->fieldName : HiddenString_Duplicate(src->fieldPath);
  dst->types = src->types;
  dst->options = src->options;
  dst->sortIdx = src->sortIdx;
  dst->index = src->index;
  dst->ftWeight = src->ftWeight;
  dst->ftId = src->ftId;

  if (FIELD_IS(src, INDEXFLD_T_VECTOR)) {
    const VecSimParams *params = &src->vectorOpts.vecSimParams;
    if (params->algo == VecSimAlgo_TIERED) {
      params = params->algoParams.tieredParams.primaryIndexParams;
    }
    dst->vectorOpts.vecSimParams = *params;
    dst->vectorOpts.vecSimParams.logCtx = NULL;
    if (params->algo == VecSimAlgo_HNSWLIB) {
      dst->vectorOpts.vecSimParams.algoParams.hnswParams.quantParams = NULL;
    }
    dst->vectorOpts.expBlobSize = src->vectorOpts.expBlobSize;
  } else if (FIELD_IS(src, INDEXFLD_T_TAG)) {
    dst->tagOpts.tagFlags = src->tagOpts.tagFlags;
    dst->tagOpts.tagSep = src->tagOpts.tagSep;
  } else if (FIELD_IS(src, INDEXFLD_T_GEOMETRY)) {
    dst->geometryOpts.geometryCoords = src->geometryOpts.geometryCoords;
  } else if (FIELD_IS(src, INDEXFLD_T_SPARSE_VECTOR)) {
    dst->sparseVecOpts.dim = src->sparseVecOpts.dim;
    dst->sparseVecOpts.metric = src->sparseVecOpts.metric;
  } else if (FIELD_IS(src, INDEXFLD_T_NESTED)) {
    const NestedDef *source = src->nestedOpts.def;
    NestedDef *def = rm_calloc(1, sizeof(*def));
    def->numSubFields = source->numSubFields;
    for (size_t i = 0; i < source->numSubFields; ++i) {
      def->subFields[i] = source->subFields[i];
      def->subFields[i].name = rm_strdup(source->subFields[i].name);
      def->subFields[i].path =
          source->subFields[i].path ? rm_strdup(source->subFields[i].path) : NULL;
      def->subFields[i].compiledPath = NULL;
    }
    dst->nestedOpts.def = def;
  }
}

IndexSpecCache *IndexDefinition_New(const IndexDefinitionParams *params) {
  IndexSpecCache *cache = rm_calloc(1, sizeof(*cache));
  cache->refcount = 1;
  cache->name = HiddenString_Duplicate(params->name);
  cache->generation = params->generation;
  cache->schema_version = params->schema_version;
  cache->flags = params->flags;
  cache->document_type = params->document_type;
  cache->lang_field = params->lang_field ? rm_strdup(params->lang_field) : NULL;
  cache->score_field = params->score_field ? rm_strdup(params->score_field) : NULL;
  cache->payload_field = params->payload_field ? rm_strdup(params->payload_field) : NULL;
  cache->num_prefixes = params->num_prefixes;
  cache->prefixes = rm_calloc(params->num_prefixes, sizeof(*cache->prefixes));
  for (size_t i = 0; i < params->num_prefixes; ++i) {
    size_t len;
    const char *prefix = HiddenUnicodeString_GetUnsafe(params->prefixes[i], &len);
    cache->prefixes[i] = NewHiddenUnicodeStringWithLen(prefix, len);
  }
  cache->nfields = params->nfields;
  cache->fields = rm_calloc(params->nfields, sizeof(*cache->fields));
  for (size_t i = 0; i < params->nfields; ++i) {
    copyFieldDefinition(&cache->fields[i], &params->fields[i]);
  }
  return cache;
}

IndexSpecCache *IndexSpecCache_Incref(IndexSpecCache *cache) {
  if (cache) {
    __atomic_fetch_add(&cache->refcount, 1, __ATOMIC_RELAXED);
  }
  return cache;
}

void IndexSpecCache_Decref(IndexSpecCache *cache) {
  if (!cache || __atomic_sub_fetch(&cache->refcount, 1, __ATOMIC_ACQ_REL)) {
    return;
  }
  for (size_t i = 0; i < cache->nfields; ++i) {
    FieldSpec *field = &cache->fields[i];
    if (field->fieldName != field->fieldPath) {
      HiddenString_Free(field->fieldName, true);
    }
    HiddenString_Free(field->fieldPath, true);
    // Schema-only caches created by the Rust lookup wrapper do not own nested definitions.
    if (cache->name && FIELD_IS(field, INDEXFLD_T_NESTED)) {
      NestedDef *def = field->nestedOpts.def;
      for (size_t j = 0; j < def->numSubFields; ++j) {
        rm_free(def->subFields[j].name);
        rm_free(def->subFields[j].path);
      }
      rm_free(def);
    }
  }
  for (size_t i = 0; i < cache->num_prefixes; ++i) {
    HiddenUnicodeString_Free(cache->prefixes[i]);
  }
  if (cache->name) {
    HiddenString_Free(cache->name, true);
  }
  rm_free(cache->prefixes);
  rm_free(cache->fields);
  rm_free(cache->lang_field);
  rm_free(cache->score_field);
  rm_free(cache->payload_field);
  rm_free(cache);
}

IndexDefRegistry *IndexDefRegistry_New(void) {
  IndexDefRegistry *definitions = rm_malloc(sizeof(*definitions));
  definitions->by_name = dictCreate(&dictTypeHeapHiddenStrings, NULL);
  return definitions;
}

void IndexDefRegistry_Free(IndexDefRegistry *definitions) {
  dictIterator *iter = dictGetIterator(definitions->by_name);
  dictEntry *entry;
  while ((entry = dictNext(iter))) {
    IndexSpecCache_Decref(dictGetVal(entry));
  }
  dictReleaseIterator(iter);
  dictRelease(definitions->by_name);
  rm_free(definitions);
}

bool IndexDefRegistry_Load(IndexDefRegistry *definitions, IndexSpecCache *definition,
                           const HiddenString *const *aliases, size_t num_aliases) {
  dict *by_name = definitions->by_name;
  if (dictAdd(by_name, (void *)definition->name, definition) != DICT_OK) {
    return false;
  }
  for (size_t i = 0; i < num_aliases; ++i) {
    if (dictAdd(by_name, (void *)aliases[i], definition) != DICT_OK) {
      for (size_t j = 0; j < i; ++j) {
        dictDelete(by_name, aliases[j]);
      }
      dictDelete(by_name, definition->name);
      return false;
    }
  }
  __atomic_fetch_add(&definition->refcount, 1 + num_aliases, __ATOMIC_RELAXED);
  return true;
}

IndexSpecCache *IndexDefRegistry_Get(const IndexDefRegistry *definitions,
                                     const HiddenString *name) {
  return IndexSpecCache_Incref(dictFetchValue(definitions->by_name, name));
}
