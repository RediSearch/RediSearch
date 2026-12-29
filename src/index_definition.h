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
IndexSpecCache *IndexSpecCache_Incref(IndexSpecCache *cache);
void IndexSpecCache_Decref(IndexSpecCache *cache);

// The registry retains immutable index definitions. Serialize registry access on the owning
// thread or under the caller's lock. A retained definition can be read outside that lock.
typedef struct IndexDefRegistry IndexDefRegistry;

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

typedef struct IndexDefinitionRegistration IndexDefinitionRegistration;

// A retained revision and a reference to its registration. Replacing the
// revision keeps a registration live, while dropping and recreating the index
// invalidates the old registration even if the canonical name is reused.
typedef struct {
  IndexSpecCache *definition;
  IndexDefinitionRegistration *registration;
} IndexDefinitionRef;

IndexDefinitionRef IndexDefRegistry_Acquire(const IndexDefRegistry *registry,
                                           const HiddenString *name);
bool IndexDefinitionRef_IsRegistered(const IndexDefinitionRef *ref);
void IndexDefinitionRef_Release(IndexDefinitionRef *ref);

// Returns an owning reference. Canonical names take precedence over aliases.
IndexSpecCache *IndexDefRegistry_Get(const IndexDefRegistry *registry, const HiddenString *name);

#ifdef __cplusplus
}
#endif
