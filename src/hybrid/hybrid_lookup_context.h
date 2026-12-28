/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#ifndef __HYBRID_LOOKUP_CONTEXT_H__
#define __HYBRID_LOOKUP_CONTEXT_H__

#include "rlookup.h"
#include "util/arr/arr.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct AREQ AREQ;

/**
 * Metadata for an unresolved field that the coordinator implicitly requested
 * from shards via LOAD (because coordinator rows have no local sorting vector,
 * or because a schema-special hidden field had to be transported under a
 * temporary non-hidden wire alias). Used by mergeSearchResults to move hidden
 * wire values back into their hidden keys and match standalone sorting-vector
 * semantics (null filtering, non-UNF case folding, JSON array unwrapping, and
 * JSON boolean TAG conversion).
 */
typedef struct {
  const RLookupKey *key;
  const RLookupKey *wireKey;
  bool isSortable;
  bool coerceNumeric;
  bool normalizeCase;
  bool unwrapJsonNumericArray;
  bool unwrapJsonTextArray;
  bool convertJsonBoolTag;
} HybridImplicitSortableField;

/**
 * HybridLookupContext structure that provides RLookup context for field merging.
 * Contains source lookups from each upstream and the unified destination lookup.
 *
 * This structure is used to facilitate proper field mapping and data writing
 * between different search result sources (search index vs vector index) in
 * hybrid search operations.
 */
typedef struct {
  arrayof(const RLookup*) sourceLookups;  // Source lookups from each request
  RLookup *tailLookup;                    // Unified destination lookup
  bool createMissingKeys;                 // If true, create keys that don't exist in destination (LOAD * behavior)
  arrayof(HybridImplicitSortableField) implicitSortableFields;  // Coordinator-only; NULL in standalone
} HybridLookupContext;

/**
 * Initialize unified lookup schema and hybrid lookup context for field merging.
 *
 * @param requests Array of AREQ pointers containing source lookups (non-null)
 * @param tailLookup The destination lookup to populate with unified schema (non-null)
 * @param createMissingKeys If true, create keys in destination that don't exist (LOAD * behavior)
 * @return HybridLookupContext* to an initialized HybridLookupContext
 */
HybridLookupContext* HybridLookupContext_New(arrayof(AREQ*) requests, RLookup *tailLookup, bool createMissingKeys);

void HybridLookupContext_AddImplicitSortableField(HybridLookupContext *lookupCtx,
                                                  const HybridImplicitSortableField *field);

void HybridLookupContext_Free(HybridLookupContext *lookupCtx);

#ifdef __cplusplus
}
#endif

#endif // __HYBRID_LOOKUP_CONTEXT_H__
