/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#pragma once

#include "field_spec.h"
#include "index_flags.h"
#include "obfuscation/hidden_unicode.h"
#include "redisearch.h"

#ifdef __cplusplus
extern "C" {
#endif

// Immutable definition shared by the indexer and coordinator. A retained reference remains
// readable after a schema change or after its index is removed.
typedef struct IndexSpecCache {
  FieldSpec *fields;
  size_t nfields;
  size_t refcount;
  char *lang_field;
  char *score_field;
  char *payload_field;
  HiddenString *name;
  uint64_t generation;
  uint64_t schema_version;
  IndexFlags flags;
  DocumentType document_type;
  HiddenUnicodeString **prefixes;
  size_t num_prefixes;
  bool owns_nested_defs;
} IndexSpecCache;

typedef struct {
  const HiddenString *name;
  uint64_t generation;
  uint64_t schema_version;
  IndexFlags flags;
  DocumentType document_type;
  const FieldSpec *fields;
  size_t nfields;
  HiddenUnicodeString *const *prefixes;
  size_t num_prefixes;
  const char *lang_field;
  const char *score_field;
  const char *payload_field;
} IndexDefinitionParams;

// Copy parsed metadata into a definition with one owning reference. Prefix order and byte
// lengths are preserved. The caller retains ownership of all inputs.
IndexSpecCache *IndexDefinition_New(const IndexDefinitionParams *params);

// Returns a read-only view of the ordered prefixes and writes their count. The array and its
// entries are borrowed from the retained definition.
HiddenUnicodeString *const *IndexDefinition_GetPrefixes(const IndexSpecCache *definition,
                                                        size_t *count);

IndexSpecCache *IndexSpecCache_Incref(IndexSpecCache *cache);
void IndexSpecCache_Decref(IndexSpecCache *cache);

// The registry retains immutable index definitions. Serialize registry access on the owning
// thread or under the caller's lock. A retained definition can be read outside that lock.
typedef struct IndexDefRegistry IndexDefRegistry;
typedef struct IndexDefEntry IndexDefEntry;

IndexDefRegistry *IndexDefRegistry_New(void);
void IndexDefRegistry_Free(IndexDefRegistry *registry);
bool IndexDefRegistry_IsEmpty(const IndexDefRegistry *registry);

// Register a definition and its aliases as one operation. Returns false on a duplicate
// canonical name or duplicate alias and leaves the registry unchanged.
bool IndexDefRegistry_Load(IndexDefRegistry *registry, IndexSpecCache *definition,
                           const HiddenString *const *aliases, size_t num_aliases);

// Install a new definition for an existing index incarnation, preserving its aliases.
// Readers holding the previous definition can continue using it.
bool IndexDefRegistry_Replace(IndexDefRegistry *registry, IndexSpecCache *definition);
void IndexDefRegistry_Remove(IndexDefRegistry *registry, const HiddenString *name);
bool IndexDefRegistry_AddAlias(IndexDefRegistry *registry, const HiddenString *name,
                               const HiddenString *alias);
void IndexDefRegistry_RemoveAlias(IndexDefRegistry *registry, const HiddenString *alias);

// Returns an owning definition reference. Canonical names take precedence over aliases.
// If entry is supplied, it receives a borrowed entry valid under the registry's lock.
IndexSpecCache *IndexDefRegistry_Get(const IndexDefRegistry *registry, const HiddenString *name,
                                     IndexDefEntry **entry);

// Retain a borrowed entry under the registry's lock. Schema replacements preserve the entry.
IndexDefEntry *IndexDefEntry_Retain(IndexDefEntry *entry);
// These operations are safe outside the registry lock. NULL represents no tracked entry.
bool IndexDefEntry_IsDropped(const IndexDefEntry *entry);
// The returned counter is guarded by the coordinator cursor list lock.
size_t *IndexDefEntry_ActiveCoordCursors(IndexDefEntry *entry);
// A missing-index shard error represents a drop only when the original entry is gone.
bool IndexDefEntry_MatchesMissingError(const IndexDefEntry *entry, const char *message);
void IndexDefEntry_Release(IndexDefEntry *entry);

#ifdef __cplusplus
}
#endif
