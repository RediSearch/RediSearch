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

typedef struct IndexDefinitions IndexDefinitions;

// Local metadata registry for a coordinator that has no index storage. Serialize access to
// the registry on the owning thread or under the caller's lock.
IndexDefinitions *IndexDefinitions_New(void);
void IndexDefinitions_Free(IndexDefinitions *definitions);

// Register a definition and its aliases as one operation. Returns false on a name or alias
// collision and leaves the registry unchanged. The registry retains its own references.
bool IndexDefinitions_Load(IndexDefinitions *definitions, IndexSpecCache *definition,
                           const HiddenString *const *aliases, size_t num_aliases);

// Returns an owning reference, or NULL when the name or alias is unknown.
IndexSpecCache *IndexDefinitions_Get(const IndexDefinitions *definitions, const HiddenString *name);

#ifdef __cplusplus
}
#endif
