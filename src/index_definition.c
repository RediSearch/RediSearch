/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#include "index_definition.h"

#include <string.h>

#include "query_error_ffi.h"
#include "rmalloc.h"
#include "util/arr/arr.h"
#include "util/dict.h"

// Both dictionaries point to this entry, so an alias follows definition replacements.
struct IndexDefEntry {
  IndexSpecCache *definition;  // One reference owned by the entry.
  // Borrowed keys let removal unlink this index's aliases directly.
  arrayof(const HiddenString *) aliases;
  size_t refcount;
  bool dropped;
  size_t activeCoordCursors;  // Guarded by the coordinator cursor list lock.
};

struct IndexDefRegistry {
  // A canonical name can shadow an alias. Removing that name reveals the alias again.
  dict *by_name;
  dict *by_alias;
};

// Copy schema metadata into a zero-initialized field so the definition can outlive
// the storage, compiled paths, and indexing state attached to the source.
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
  cache->owns_nested_defs = true;
  cache->name = HiddenString_Duplicate(params->name);
  cache->generation = params->generation;
  cache->schema_version = params->schema_version;
  // The synonym map belongs to the live index and can be added without a schema change.
  cache->flags = params->flags & ~Index_HasSmap;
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

HiddenUnicodeString *const *IndexDefinition_GetPrefixes(const IndexSpecCache *definition,
                                                        size_t *count) {
  *count = definition->num_prefixes;
  return definition->prefixes;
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
    if (cache->owns_nested_defs && FIELD_IS(field, INDEXFLD_T_NESTED)) {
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
  IndexDefRegistry *registry = rm_malloc(sizeof(*registry));
  registry->by_name = dictCreate(&dictTypeHeapHiddenStrings, NULL);
  registry->by_alias = dictCreate(&dictTypeHeapHiddenStrings, NULL);
  return registry;
}

IndexDefEntry *IndexDefEntry_Retain(IndexDefEntry *entry) {
  __atomic_fetch_add(&entry->refcount, 1, __ATOMIC_RELAXED);
  return entry;
}

void IndexDefEntry_Release(IndexDefEntry *entry) {
  if (entry && __atomic_sub_fetch(&entry->refcount, 1, __ATOMIC_ACQ_REL) == 0) {
    rm_free(entry);
  }
}

bool IndexDefEntry_IsDropped(const IndexDefEntry *entry) {
  return entry && __atomic_load_n(&entry->dropped, __ATOMIC_ACQUIRE);
}

size_t *IndexDefEntry_ActiveCoordCursors(IndexDefEntry *entry) {
  return &entry->activeCoordCursors;
}

bool IndexDefEntry_MatchesMissingError(const IndexDefEntry *entry, const char *message) {
  if (!message || !IndexDefEntry_IsDropped(entry)) {
    return false;
  }
  const char *prefix = QueryError_StrerrorPrefix(QUERY_ERROR_CODE_NO_INDEX);
  return strncmp(message, prefix, strlen(prefix)) == 0;
}

static void dropEntry(IndexDefEntry *entry) {
  __atomic_store_n(&entry->dropped, true, __ATOMIC_RELEASE);
  IndexSpecCache_Decref(entry->definition);
  array_free(entry->aliases);
  IndexDefEntry_Release(entry);
}

void IndexDefRegistry_Free(IndexDefRegistry *registry) {
  dictIterator *iter = dictGetIterator(registry->by_name);
  dictEntry *entry;
  while ((entry = dictNext(iter))) {
    dropEntry(dictGetVal(entry));
  }
  dictReleaseIterator(iter);
  dictRelease(registry->by_alias);
  dictRelease(registry->by_name);
  rm_free(registry);
}

bool IndexDefRegistry_IsEmpty(const IndexDefRegistry *registry) {
  return dictSize(registry->by_name) == 0;
}

bool IndexDefRegistry_AddAlias(IndexDefRegistry *registry, const HiddenString *name,
                               const HiddenString *alias) {
  IndexDefEntry *entry = dictFetchValue(registry->by_name, name);
  if (!entry) {
    return false;
  }
  dictEntry *alias_entry = dictAddRaw(registry->by_alias, (void *)alias, NULL);
  if (!alias_entry) {
    return false;
  }
  dictSetVal(registry->by_alias, alias_entry, entry);
  entry->aliases = array_ensure_append_1(entry->aliases, dictGetKey(alias_entry));
  return true;
}

void IndexDefRegistry_RemoveAlias(IndexDefRegistry *registry, const HiddenString *alias) {
  dictEntry *alias_entry = dictFind(registry->by_alias, alias);
  if (!alias_entry) {
    return;
  }
  IndexDefEntry *entry = dictGetVal(alias_entry);
  const HiddenString *key = dictGetKey(alias_entry);
  for (size_t i = 0; i < array_len(entry->aliases); ++i) {
    if (entry->aliases[i] == key) {
      entry->aliases = array_del_fast(entry->aliases, i);
      break;
    }
  }
  dictDelete(registry->by_alias, alias);
}

bool IndexDefRegistry_Load(IndexDefRegistry *registry, IndexSpecCache *definition,
                           const HiddenString *const *aliases, size_t num_aliases) {
  dictEntry *slot = dictAddRaw(registry->by_name, definition->name, NULL);
  if (!slot) {
    return false;
  }
  IndexDefEntry *entry = rm_calloc(1, sizeof(*entry));
  entry->definition = IndexSpecCache_Incref(definition);
  entry->refcount = 1;
  dictSetVal(registry->by_name, slot, entry);
  for (size_t i = 0; i < num_aliases; ++i) {
    if (!IndexDefRegistry_AddAlias(registry, definition->name, aliases[i])) {
      IndexDefRegistry_Remove(registry, definition->name);
      return false;
    }
  }
  return true;
}

void IndexDefRegistry_Remove(IndexDefRegistry *registry, const HiddenString *name) {
  IndexDefEntry *entry = dictFetchValue(registry->by_name, name);
  if (!entry) {
    return;
  }
  for (size_t i = 0; i < array_len(entry->aliases); ++i) {
    dictDelete(registry->by_alias, entry->aliases[i]);
  }
  dictDelete(registry->by_name, name);
  dropEntry(entry);
}

bool IndexDefRegistry_Replace(IndexDefRegistry *registry, IndexSpecCache *definition) {
  IndexDefEntry *entry = dictFetchValue(registry->by_name, definition->name);
  if (!entry || entry->definition->generation != definition->generation) {
    return false;
  }
  // Release only the registry's reference. Readers can still hold the old definition.
  IndexSpecCache *previous = entry->definition;
  entry->definition = IndexSpecCache_Incref(definition);
  IndexSpecCache_Decref(previous);
  return true;
}

IndexSpecCache *IndexDefRegistry_Get(const IndexDefRegistry *registry, const HiddenString *name,
                                     IndexDefEntry **entry) {
  IndexDefEntry *found = dictFetchValue(registry->by_name, name);
  if (!found) {
    found = dictFetchValue(registry->by_alias, name);
  }
  if (entry) {
    *entry = found;
  }
  return found ? IndexSpecCache_Incref(found->definition) : NULL;
}
