/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef __DOC_TABLE_H__
#define __DOC_TABLE_H__
#include <stdlib.h>
#include <string.h>
#include "redismodule.h"
#include "redisearch.h"
#include "sorting_vector.h"
#include "hiredis/sds.h"
#include "rmutil/rm_assert.h"
#include "ttl_table.h"
#include "slots_tracker_ffi.h"
typedef struct DocKeyMap DocKeyMap;
// Defined in doc_pages_ffi.h.
struct DocPageStore;

#ifdef __cplusplus
extern "C" {
#endif
// Retrieves the pointer and length for the document's key.
static inline const char *DMD_KeyPtrLen(const RSDocumentMetadata *dmd, size_t *len) {
  if (len) {
    *len = sdslen(dmd->keyPtr);
  }
  return dmd->keyPtr;
}

// Convenience function to create a RedisModuleString from the document's key
static inline RedisModuleString *DMD_CreateKeyString(const RSDocumentMetadata *dmd,
                                                     RedisModuleCtx *ctx) {
  return RedisModule_CreateString(ctx, dmd->keyPtr, sdslen(dmd->keyPtr));
}

/* The DocTable is a simple mapping between incremental ids and the original document key and
 * metadata. It is also responsible for storing the id incrementor for the index and assigning
 * new
 * incremental ids to inserted keys.
 *
 * In-memory indexes also maintain a key -> docId map protected by the spec lock.
 * Redis key metadata (doc_id_meta.{h,c}) remains available to its other consumers.
 *
 * NOTE: Currently there is no deduplication on the table so we do not prevent dual insertion of
 * the
 * same key. This may result in document duplication in results  */

typedef struct {
  RSDocumentMetadata *root;
} DMDChain;

// A slot deletion that was announced but not yet applied. Docs it covers stay in the table
// until the cleanup task removes them, and are hidden from readers meanwhile. Each request
// keeps its own `maxDocId`: docs added after the announcement carry a larger id and must
// survive, so overlapping requests cannot be merged into one node.
typedef struct PendingSlotDeletion {
  RedisModuleSlotRangeArray *slots;
  t_docId maxDocId;
  struct PendingSlotDeletion *next;
} PendingSlotDeletion;

typedef enum {
  DocKeyMap_Inactive,
  DocKeyMap_Building,
  DocKeyMap_Ready,
} DocKeyMapState;

typedef struct {
  size_t size;
  t_docId maxSize;          // the maximum size this table is allowed to grow to
  t_docId maxDocId;         // the maximum docId assigned
  size_t cap;               // current capacity of buckets
  size_t memsize;           // total memory size occupied by the table
  size_t sortablesSize;     // total memory size occupied by the sortables

  DMDChain *buckets;
  // Allocated on first INKEYS use; disk indexes never activate it.
  DocKeyMap *keyMap;
  DocKeyMapState keyMapState;
  // Holds field-level expirations only; created lazily on the first HEXPIRE
  // and destroyed when the last entry is removed. Iterators use a NULL check
  // on this pointer as their HFE gate, so a NULL `ttl` means no doc in this
  // index has ever had (or still has) a field-level expiration.
  TimeToLiveTable* ttl;
  // Owned by the table. Nodes are never moved, so a cleanup task can hold a node pointer
  // while it holds a reference to the owning spec.
  PendingSlotDeletion *pendingSlotDeletions;
  // IDs removed from the table whose index entries the in-process GC has not collected yet;
  // owned by the table, fed under the spec write lock. NULL unless the table was created to
  // track deletions (the THREAD GC policy). See `deleted_docs_ffi.h`.
  struct DeletedDocs *deletedDocs;
  // A copy of every live document's score, `docLen`, `maxTermFreq` and whether it has a
  // document-level expiration, by docId, for the RAM query root. The metadata stays the source of
  // truth: every writer of those fields, and every insert and delete, updates the copy under the
  // spec write lock (`DocTable_SyncScalars`), except the expiration flag, which EXPIRE and PERSIST
  // set under the read lock. Allocated with the table and freed only with it, so a query's
  // `DocPagesCurrentPage` never outlives it while the query holds the spec lock.
  struct DocPageStore *pages;
} DocTable;

#define DOCTABLE_FOREACH(dt, code)                                           \
  for (size_t i = 0; i < dt->cap; ++i) {                                     \
    DMDChain *chain = &dt->buckets[i];                                       \
    for (RSDocumentMetadata *dmd = chain->root; dmd != NULL; dmd = dmd->nextInChain) {           \
      code;                                                                  \
    }                                                                        \
  }

/* Creates a new DocTable with a given capacity. `track_deleted` gives it a `deletedDocs` set. */
DocTable NewDocTable(size_t cap, size_t max_size, bool track_deleted);

/* Free the `deletedDocs` set, if any, and record no further deletions. */
void DocTable_StopTrackingDeleted(DocTable *t);

typedef enum {
  DocKeyMapActivation_Unchanged,
  DocKeyMapActivation_Ready,
  DocKeyMapActivation_NeedsBackfill,
} DocKeyMapActivation;

/* Caller holds the spec write lock and has checked storage-mode eligibility. */
DocKeyMapActivation DocTable_StartKeyMap(DocTable *t);
// Task-owned and zero-initialized. Only next is retained across batch boundaries.
typedef struct {
  RSDocumentMetadata *next;
  uint32_t bucket;
  uint32_t endBucket;
  bool initialized;
} DocTableKeyMapIterator;

/* Caller holds the spec write lock. Visits at most budget documents/empty buckets.
 * Returns true when the map is ready. Use one iterator for the entire build. */
bool DocTable_BuildKeyMapBatch(DocTable *t, DocTableKeyMapIterator *iter, size_t budget);

/* Release a parked DMD on completion or cancellation, including after the table is freed. */
void DocTable_KeyMapIteratorReleaseNext(DocTableKeyMapIterator *iter);

/* Caller holds the spec read or write lock and keyMap is ready. */
t_docId DocTable_GetIdByKey(const DocTable *t, const char *key, size_t len);

/* Match a visible document key. Caller holds the spec read or write lock, pinning the DMD and its
 * key. */
bool DocTable_KeyEquals(const DocTable *t, t_docId id, const char *key, size_t len);

/* Key-map allocation, including unused capacity; zero when disabled. */
size_t DocTable_KeyMapMemoryUsage(const DocTable *t);

/* The page store's allocation; the copy of the scalars is part of the table's footprint. */
size_t DocTable_PagesMemoryUsage(const DocTable *t);

/* An estimate of the `deletedDocs` set's memory; zero when the table tracks no deletions. */
size_t DocTable_DeletedDocsMemoryUsage(const DocTable *t);

#define DocTable_New(cap) \
  NewDocTable(cap, RSGlobalConfig.maxDocTableSize, RSGlobalConfig.gcConfigParams.gcPolicy == GCPolicy_Thread)

// Initial number of slots in a spec's document table
#define INITIAL_DOC_TABLE_SIZE 1000

/* The bucket holding `docId`: ids from maxSize on share buckets, chained by `docId % maxSize`. */
static inline uint32_t DocTable_GetBucket(const DocTable *t, t_docId docId) {
  return docId < t->maxSize ? docId : docId % t->maxSize;
}

/* Whether `docId` is an id this table has assigned; says nothing about whether it is still live. */
static inline int DocTable_ValidateDocId(const DocTable *t, t_docId docId) {
  return docId != 0 && docId <= t->maxDocId;
}

/* Get a reference to the metadata for a doc Id from the DocTable.
 * Returns NULL if docId is not inside the table or is hidden by a pending slot deletion */
const RSDocumentMetadata *DocTable_Borrow(const DocTable *t, t_docId docId);

/* The metadata of a live, visible document without taking a reference, or NULL: missing, deleted
 * or covered by a pending slot deletion. Valid only while the caller holds the spec lock. */
RSDocumentMetadata *DocTable_GetVisible(const DocTable *t, t_docId docId);

/* Whether DocTable_Borrow would return metadata, without acquiring a reference.
 * Caller holds the spec read or write lock. */
bool DocTable_IsVisible(const DocTable *t, t_docId docId);

/* Hint that `docId` will be borrowed soon: starts loading the head of its bucket's chain into
 * the cache, so the cache miss overlaps with work on earlier docs. Changes no state, and does
 * nothing for an id outside the table. Caller holds the spec lock, as for DocTable_Borrow. */
static inline void DocTable_Prefetch(const DocTable *t, t_docId docId) {
  if (!DocTable_ValidateDocId(t, docId)) {
    return;
  }
  const uint32_t bucketIndex = DocTable_GetBucket(t, docId);
  if (bucketIndex >= t->cap) {
    return;
  }
  const RSDocumentMetadata *head = t->buckets[bucketIndex].root;
  if (head) {
    __builtin_prefetch(head);
  }
}

/* Put a new document into the table, assign it an incremental id and store the metadata in the
 * table.
 *
 * NOTE: Currently there is no deduplication on the table so we do not prevent dual insertion of the
 * same key. This may result in document duplication in results  */
RSDocumentMetadata *DocTable_Put(DocTable *t, const char *s, size_t n, double score,
                                 RSDocumentFlags flags, const char *payload, size_t payloadSize,
                                 DocumentType type);

/* Get the "real" external key for an incremental i
 * If the document ID is not in the table, the returned key's `str` member will
 * be NULL
 */
sds DocTable_GetKey(const DocTable *t, t_docId docId, size_t *n);

// Caller holds the spec write lock. Returns 0 for NULL metadata/data or a DMD allocated
// without Document_HasPayloadSlot; otherwise copies the payload and returns 1.
int DocTable_SetPayload(DocTable *t, RSDocumentMetadata *dmd, const char *data, size_t len);

// Caller holds the spec write lock. Removes the payload while retaining its reserved slot.
void DocTable_ClearPayload(DocTable *t, RSDocumentMetadata *dmd);

// Whether the doc is physically in the table. Unlike DocTable_Borrow it ignores pending slot
// deletions: GC and the indexer must keep treating those docs as present until the cleanup task
// deletes them through the regular delete path.
bool DocTable_Exists(const DocTable *t, t_docId docId);

typedef void (*DocTable_LiveIdCallback)(void *ctx, t_docId docId);
typedef bool (*DocTable_LiveIdVisitor)(void *ctx, t_docId docId);

/* Call `cb` once for every docId DocTable_Exists reports, in no particular order. */
void DocTable_ForEachLiveId(const DocTable *t, DocTable_LiveIdCallback cb, void *ctx);

/* Call `cb` for each docId DocTable_Exists reports until `cb` returns false. */
void DocTable_ForEachLiveIdUntil(const DocTable *t, DocTable_LiveIdVisitor cb, void *ctx);

/* Set the sorting vector for a document. If the vector is NULL we mark the doc as not having a
 * vector. Returns 1 on success, 0 if the document does not exist. No further validation is done */
int DocTable_SetSortingVector(DocTable *t, RSDocumentMetadata *dmd, RSSortingVector v);

/* Set the offset vector for a document. This contains the byte offsets of each token found in
 * the document. This is used for highlighting
 */
void DocTable_SetByteOffsets(RSDocumentMetadata *dmd, RSByteOffsets *offsets);

void DocTable_UpdateExpiration(DocTable *t, RSDocumentMetadata* dmd, t_expirationTimePoint ttl, FieldExpirations allFieldSorted);

// Sets only the doc-level TTL on `dmd` (relaxed atomic store on
// `expirationTimeNs`) without touching the per-field TTL table, and the
// matching expiration flag of its row in `t->pages`. Safe to call under the
// spec read lock: the only mutations are the atomic store, paired with the
// relaxed atomic load in DocTable_IsDocExpired, and the flag, which
// DocPages_SetExpiration flips with a relaxed atomic. Used by the
// EXPIRE/PERSIST keyspace-notification fast path, which must leave HFE
// state intact.
void DocTable_SetDocExpiration(const DocTable *t, RSDocumentMetadata *dmd,
                               t_expirationTimePoint ttl);

// Replaces the per-field expiration entry for `dmd` without touching
// `dmd->expirationTimeNs`. Takes ownership of `sortedFieldWithExpiration`:
// a NULL or empty array clears the entry and destroys the TTL table when
// no other doc still has an entry; otherwise it replaces the entry. Caller
// must hold the spec write lock.
void DocTable_UpdateFieldExpiration(DocTable *t, RSDocumentMetadata *dmd,
                                    FieldExpirations sortedFieldWithExpiration);

// Takes ownership of the FieldExpirations at `*src`, resets `*src` to the
// empty sentinel, and returns the moved value. Safe to call on an already-empty
// sentinel.
static inline FieldExpirations DocTable_TakeFieldExpirations(FieldExpirations *src) {
  FieldExpirations result = *src;
  *src = FieldExpirations_Empty();
  return result;
}

bool DocTable_IsDocExpired(DocTable* t, const RSDocumentMetadata* dmd, struct timespec* expirationPoint);

// Copy the score, `docLen` and `maxTermFreq` of `dmd`, and whether it has a document-level
// expiration, to its row in `t->pages`. Call it after writing any of them on a live document.
// Caller holds the spec write lock.
void DocTable_SyncScalars(DocTable *t, const RSDocumentMetadata *dmd);

// Clear all expiration data from this doc table.
// Resets `expirationTimeNs` on every DMD and destroys the TTL table.
// Must be called with the index write lock held.
void DocTable_ClearExpirationData(DocTable *t);

// Will return true if the document passed the predicate
// default predicate - one of the fields did not yet expire -> entry is still valid
// missing predicate - one of the fields did expire -> entry is valid in the context of missing
static inline bool DocTable_CheckFieldExpirationPredicate(const DocTable *t, t_docId docId, t_fieldIndex field, enum FieldExpirationPredicate predicate, const struct timespec* expirationPoint) {
  if (!t->ttl) return true;
  return TimeToLiveTable_FieldSatisfiesPredicate(t->ttl, docId, field, predicate, expirationPoint);
}
// Same as above, but for a field mask. `wide` selects the wide-schema (more
// than 32 fields) bit width; pass false for narrow schemas.
static inline bool DocTable_CheckFieldMaskExpirationPredicate(const DocTable *t, t_docId docId, t_fieldMask fieldMask, enum FieldExpirationPredicate predicate, const struct timespec* expirationPoint, const t_fieldIndex* ftIdToFieldIndex, bool wide) {
  if (!t->ttl) return true;
  return TimeToLiveTable_FieldMaskSatisfiesPredicate(t->ttl, docId, fieldMask, predicate, expirationPoint, ftIdToFieldIndex, wide);
}

// Borrowed read of the field-expiration array for `docId`. Returns an empty
// slice (`{NULL, 0}`) if this index has never registered any field-level
// TTLs (`t->ttl == NULL`) or if `docId` has no field-level entry. See
// TimeToLiveTable_GetFieldExpirations for lifetime / aliasing rules.
static inline struct FieldExpirationSlice DocTable_GetFieldExpirations(const DocTable *t, t_docId docId) {
  if (!t->ttl) return FieldExpirationsSlice_Empty();
  return TimeToLiveTable_GetFieldExpirations(t->ttl, docId);
}

// Returns true if `docId` has a field-level expiration registered for the field
// at the given spec field index.
static inline bool DocTable_FieldHasExpiration(const DocTable *t, t_docId docId,
                                               t_fieldIndex fieldIndex) {
  const struct FieldExpirationSlice fes = DocTable_GetFieldExpirations(t, docId);
  for (size_t i = 0; i < fes.len; ++i) {
    if (fes.ptr[i].index == fieldIndex) {
      return true;
    }
  }
  return false;
}


/* Free the table and all the keys of documents */
void DocTable_Free(DocTable *t);

/* Remove a document by its internal docId (unified unlink-driven delete path).
 * Ownership of the returned DMD moves to the caller, or NULL if not present. */
RSDocumentMetadata *DocTable_DeleteById(DocTable *t, t_docId docId);

/* Update the stored key of a document (by docId) after a RENAME; the key -> docId
 * mapping is untouched (it rides with the Redis key metadata). No-op if absent. */
void DocTable_SetKeyById(DocTable *t, t_docId docId, const char *key, size_t len);

// Hide every doc currently in `slots` (id <= the table's current maxDocId) from readers until
// the returned node is removed. `slots` is copied. Caller holds the spec write lock.
PendingSlotDeletion *DocTable_AddPendingDeletion(DocTable *t,
                                                 const RedisModuleSlotRangeArray *slots);

// Register a storage-owned cutoff, including when restoring an unfinished disk cleanup.
// `slots` is copied. Caller holds the spec write lock.
PendingSlotDeletion *DocTable_AddPendingDeletionWithCutoff(DocTable *t,
                                                           const RedisModuleSlotRangeArray *slots,
                                                           t_docId maxDocId);

// Unlink and free a node returned by DocTable_AddPendingDeletion. Caller holds the spec write lock.
void DocTable_RemovePendingDeletion(DocTable *t, PendingSlotDeletion *pending);

// `size` counts one more than the docs held: NewDocTable starts it at 1.
static inline bool DocTable_IsEmpty(const DocTable *t) {
  return t->size <= 1;
}

// Match a slot and document ID against the cutoff captured at registration.
static inline bool PendingSlotDeletion_CoversId(const PendingSlotDeletion *pending, t_docId docId,
                                                uint16_t slot) {
  return docId <= pending->maxDocId && SlotRangeArray_ContainsSlot(pending->slots, slot);
}

static inline bool PendingSlotDeletion_Covers(const PendingSlotDeletion *pending,
                                              const RSDocumentMetadata *dmd) {
  return PendingSlotDeletion_CoversId(pending, dmd->id, dmd->slot);
}

static inline bool DocTable_HasPendingDeletions(const DocTable *t) {
  return t->pendingSlotDeletions != NULL;
}

bool DocTable_IsDocPendingDeletion(const DocTable *t, const RSDocumentMetadata *dmd);

// Caller holds the spec lock. Disk callers derive `slot` from the already loaded key.
bool DocTable_IsDocPendingDeletionForSlot(const DocTable *t, t_docId docId, uint16_t slot);

/* increasing the ref count of the given dmd */
/*
 * This macro is atomic and fits for single writer and multiple readers as it is used only
 * after we locked the index spec (R/W) and we either have a writer alone or multiple readers.
 */
#define DMD_Incref(md)                                                        \
  ({                                                                          \
    uint16_t count = __atomic_fetch_add(&md->ref_count, 1, __ATOMIC_RELAXED); \
    RS_LOG_ASSERT(count < (1 << 16) - 1, "overflow of dmd ref_count");        \
  })

/* don't use this function directly. Use DMD_Return */
void DMD_Free(const RSDocumentMetadata *);

/** Read the source type without borrowing an optional payload slot. */
DocumentType DMD_GetType(const RSDocumentMetadata *md);

// Release publishes completed readers to the metadata writer's acquire uniqueness check;
// acquire also orders the final free after earlier owners' accesses.
static inline void DMD_Return(const RSDocumentMetadata *cdmd) {
  RSDocumentMetadata *dmd = (RSDocumentMetadata *)cdmd;
  if (dmd && !__atomic_sub_fetch(&dmd->ref_count, 1, __ATOMIC_RELEASE)) {
    __atomic_thread_fence(__ATOMIC_ACQUIRE);
    DMD_Free(dmd);
  }
}

/* Load the doc table from RDB. This is used for legacy RDB load only.
 * Returns REDISMODULE_OK on success, REDISMODULE_ERR on allocation failure.
 *
 * The loaded table only lives until loading ends: Indexes_UpgradeLegacyIndexes then drops the
 * legacy index keys, replaces this table with a new one and the index is rebuilt from the
 * keyspace. Nothing loaded here, deleted docs and their postings included, ever reaches the GC,
 * so it needs no record of them. Queries are refused while loading, so the loaded documents get
 * no rows in `pages`: the replacement table fills its own as the keyspace is indexed again.
 */
int DocTable_LegacyRdbLoad(DocTable *t, RedisModuleIO *rdb, int encver);

t_docId DocTable_GetMaxDocId(const DocTable *t);

#ifdef __cplusplus
}
#endif
#endif
