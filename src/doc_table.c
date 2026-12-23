/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "doc_table.h"
#include "byte_offsets_ffi.h"
#include "doc_key_map_ffi.h"
#include "deleted_docs_ffi.h"
#include "rmutil/rm_assert.h"

#include <sys/param.h>
#include <string.h>

#include "redismodule.h"
#include "sorting_vector_ffi.h"
#include "rmalloc.h"
#include "dense_numeric/columns.h"
#include "spec.h"
#include "config.h"
#include "rules.h"
#include "search_disk.h"

struct timespec;

static inline uint16_t keySlot(const char *key, size_t len) {
  return (uint16_t)RedisModule_ClusterKeySlotC(key, len);
}

/* Creates a new DocTable with a given capacity */
DocTable NewDocTable(size_t cap, size_t max_size, bool track_deleted) {
  DocTable ret = {
      .size = 1,
      .cap = cap,
      .maxDocId = 0,
      .memsize = 0,
      .sortablesSize = 0,
      .maxSize = max_size,
      .deletedDocs = track_deleted ? DeletedDocs_New() : NULL,
  };
  ret.buckets = rm_calloc(cap, sizeof(*ret.buckets));
  ret.memsize = cap * sizeof(*ret.buckets) + sizeof(DocTable);
  return ret;
}

static RSDocumentMetadata *DocTable_GetOwn(const DocTable *t, t_docId docId) {
  if (!DocTable_ValidateDocId(t, docId)) {
    return NULL;
  }
  uint32_t bucketIndex = DocTable_GetBucket(t, docId);
  if (bucketIndex >= t->cap) {
    return NULL;
  }
  // While we iterate over the chain, we have locked the index spec (R/W), so we either a writer alone or
  // multiple readers. In any case, we can safely iterate over the chain without a lock and
  // increment the ref count of the document metadata when we find it.
  DMDChain *dmdChain = &t->buckets[bucketIndex];
  for (RSDocumentMetadata *dmd = dmdChain->root; dmd != NULL; dmd = dmd->nextInChain) {
    if (dmd->id == docId) {
      return (dmd->flags & Document_Deleted) ? NULL : dmd;
    }
  }
  return NULL;
}

// Like `DocTable_GetOwn` but also removes the dmd from the doc table
static RSDocumentMetadata *DocTable_DmdUnchain(DocTable *t, t_docId docId) {
  RS_ASSERT(DocTable_ValidateDocId(t, docId));
  uint32_t bucketIndex = DocTable_GetBucket(t, docId);
  if (bucketIndex >= t->cap) {
    return NULL;
  }
  DMDChain *dmdChain = &t->buckets[bucketIndex];
  RSDocumentMetadata **prev_next = &dmdChain->root;
  for (RSDocumentMetadata *md = dmdChain->root; md != NULL; md = md->nextInChain) {
    if (md->id == docId) {
      *prev_next = md->nextInChain;
      md->nextInChain = NULL;
      return md;
    }
    prev_next = &md->nextInChain;
  }
  return NULL;
}

static RSDocumentMetadata *DocTable_GetVisible(const DocTable *t, t_docId docId) {
  RSDocumentMetadata *dmd = DocTable_GetOwn(t, docId);
  if (dmd && DocTable_HasPendingDeletions(t) && DocTable_IsDocPendingDeletion(t, dmd)) {
    return NULL;
  }
  return dmd;
}

// The table owns its metadata until unlink. This reverse directory lets deletion
// move the last row into a hole and fix the moved document in constant time.
struct DenseRows {
  DenseNumericColumns *columns;
  RSDocumentMetadata **owners;
  size_t capacity;
};

// Loaders can borrow the entire metadata struct after releasing the spec lock.
// Keep the mutable row outside that borrow, including for documents without a payload.
static size_t metadataSize(const DocTable *t, RSDocumentFlags flags) {
  if (t->dense) return sizeof(RSDocumentMetadata) + sizeof(size_t);
  return sizeof(RSDocumentMetadata) - ((flags & Document_HasPayloadSlot) ? 0 : sizeof(RSPayload *));
}

static void setDenseRow(RSDocumentMetadata *md, size_t row) {
  memcpy(md + 1, &row, sizeof(row));
}

static size_t getDenseRow(const RSDocumentMetadata *md) {
  size_t row;
  memcpy(&row, md + 1, sizeof(row));
  return row;
}

static void *denseAlloc(void *ctx, size_t bytes) {
  return rm_malloc(bytes);
}

static void denseFree(void *ctx, void *p) {
  rm_free(p);
}

bool DocTable_EnableDense(DocTable *t, size_t fieldCount) {
  RS_ASSERT(DocTable_IsEmpty(t));
  if (t->dense) {
    if (t->dense->columns && DenseNumericColumns_FieldCount(t->dense->columns) == fieldCount) {
      return false;
    }
    // ALTER can extend the schema after the last document leaves. At zero
    // rows every field can start complete again. Keep the owner directory.
    DenseNumericColumns_Free(t->dense->columns);
    __atomic_store_n(&t->denseTrimPending, false, __ATOMIC_RELAXED);
  } else {
    t->dense = rm_calloc(1, sizeof(*t->dense));
  }
  t->dense->columns = DenseNumericColumns_New(
      (DenseNumericAllocator){.allocate = denseAlloc, .deallocate = denseFree}, fieldCount);
  return t->dense->columns != NULL;
}

// Keep the disabled table marker so a later write cannot silently re-enable a
// column with only a suffix of the documents.
static void dropDenseColumns(DocTable *t) {
  struct DenseRows *d = t->dense;
  DenseNumericColumns_Free(d->columns);
  rm_free(d->owners);
  *d = (struct DenseRows){0};
}

void DocTable_RegisterDense(DocTable *t, size_t field) {
  if (t->dense->columns && !DenseNumericColumns_Register(t->dense->columns, field)) {
    dropDenseColumns(t);
  }
}

static bool reserveDenseRows(DocTable *t, size_t rows) {
  struct DenseRows *d = t->dense;
  if (!d || !d->columns || rows > SIZE_MAX / sizeof(*d->owners)) {
    return false;
  }
  if (rows > d->capacity) {
    size_t next = d->capacity ? d->capacity * 2 : DENSE_NUMERIC_BLOCK_SIZE;
    if (next < rows || next > SIZE_MAX / sizeof(*d->owners)) next = rows;
    RSDocumentMetadata **owners = rm_realloc(d->owners, next * sizeof(*owners));
    if (!owners) return false;
    d->owners = owners;
    d->capacity = next;
  }
  return DenseNumericColumns_Reserve(d->columns, rows);
}

bool DocTable_ReserveDense(DocTable *t, size_t rows) {
  if (!reserveDenseRows(t, rows)) return false;
  // A bulk load can stop before filling its reservation, even without any deletion.
  if (rows > DenseNumericColumns_Size(t->dense->columns)) {
    __atomic_store_n(&t->denseTrimPending, true, __ATOMIC_RELAXED);
  }
  return true;
}

static void appendDenseRow(DocTable *t, RSDocumentMetadata *md) {
  struct DenseRows *d = t->dense;
  const size_t row = DenseNumericColumns_Size(d->columns);
  if ((row == d->capacity && !reserveDenseRows(t, row + 1)) ||
      !DenseNumericColumns_AppendMissing(d->columns)) {
    dropDenseColumns(t);
    return;
  }
  setDenseRow(md, row);
  d->owners[row] = md;
}

static void eraseDenseRow(DocTable *t, RSDocumentMetadata *md) {
  struct DenseRows *d = t->dense;
  const size_t row = getDenseRow(md);
  if (row >= DenseNumericColumns_Size(d->columns) || d->owners[row] != md ||
      !DenseNumericColumns_Erase(d->columns, row)) {
    dropDenseColumns(t);
    return;
  }
  const size_t last = DenseNumericColumns_Size(d->columns);
  if (row != last) {
    d->owners[row] = d->owners[last];
    setDenseRow(d->owners[row], row);
  }
  d->owners[last] = NULL;
  if (last % DENSE_NUMERIC_BLOCK_SIZE == 0) {
    __atomic_store_n(&t->denseTrimPending, true, __ATOMIC_RELAXED);
  }
}

bool DocTable_DenseTrimPending(const DocTable *t) {
  return __atomic_load_n(&t->denseTrimPending, __ATOMIC_RELAXED);
}

size_t DocTable_TrimDense(DocTable *t) {
  // A later insert may already have reused some or all of the empty blocks.
  __atomic_store_n(&t->denseTrimPending, false, __ATOMIC_RELAXED);
  return t->dense && t->dense->columns ? DenseNumericColumns_Trim(t->dense->columns) : 0;
}

void DocTable_SetDense(DocTable *t, size_t row, size_t field, double value) {
  // Fields added after the table was populated have no complete column.
  if (t->dense && t->dense->columns) {
    DenseNumericColumns_Write(t->dense->columns, field, row, value);
  }
}

const DenseNumericColumn *DocTable_DenseColumn(const DocTable *t, size_t field) {
  const struct DenseRows *d = t->dense;
  if (!d || !d->columns || DenseNumericColumns_Size(d->columns) != t->size - 1) {
    return NULL;
  }
  return DenseNumericColumns_Find(d->columns, field);
}

size_t DocTable_DenseRow(const DocTable *t, t_docId id) {
  if (!t->dense || !t->dense->columns) return SIZE_MAX;
  const RSDocumentMetadata *md = DocTable_GetVisible(t, id);
  return md ? getDenseRow(md) : SIZE_MAX;
}

size_t DocTable_DenseMemoryUsage(const DocTable *t) {
  const struct DenseRows *d = t->dense;
  return d ? sizeof(*d) + d->capacity * sizeof(*d->owners) +
                 DenseNumericColumns_MemoryUsage(d->columns)
           : 0;
}

bool DocTable_IsVisible(const DocTable *t, t_docId docId) {
  return DocTable_GetVisible(t, docId) != NULL;
}

const RSDocumentMetadata *DocTable_Borrow(const DocTable *t, t_docId docId) {
  RSDocumentMetadata *dmd = DocTable_GetVisible(t, docId);
  if (dmd) {
    DMD_Incref(dmd);
  }
  return dmd;
}

bool DocTable_Exists(const DocTable *t, t_docId docId) {
  if (!docId || docId > t->maxDocId) {
    return false;
  }
  uint32_t ix = DocTable_GetBucket(t, docId);
  if (ix >= t->cap) {
    return false;
  }
  RS_ASSERT(t->buckets);
  const DMDChain *chain = t->buckets + ix;
  for (const RSDocumentMetadata *md = chain->root; md != NULL; md = md->nextInChain) {
    if (md->id == docId) {
      return !(md->flags & Document_Deleted);
    }
  }
  return false;
}

// Whether `md`, reached by walking the buckets, is a doc DocTable_Exists reports.
static inline bool isLiveDmd(const DocTable *t, const RSDocumentMetadata *md) {
  return md->id && md->id <= t->maxDocId && !(md->flags & Document_Deleted);
}

void DocTable_ForEachLiveId(const DocTable *t, DocTable_LiveIdCallback cb, void *ctx) {
  for (size_t i = 0; i < t->cap; ++i) {
    for (const RSDocumentMetadata *md = t->buckets[i].root; md != NULL; md = md->nextInChain) {
      if (isLiveDmd(t, md)) {
        cb(ctx, md->id);
      }
    }
  }
}

DocKeyMapActivation DocTable_StartKeyMap(DocTable *t) {
  if (t->keyMapState != DocKeyMap_Inactive) return DocKeyMapActivation_Unchanged;
  t->keyMap = DocKeyMap_New();
  t->keyMapState = DocTable_IsEmpty(t) ? DocKeyMap_Ready : DocKeyMap_Building;
  return t->keyMapState == DocKeyMap_Ready ? DocKeyMapActivation_Ready
                                           : DocKeyMapActivation_NeedsBackfill;
}

void DocTable_KeyMapIteratorReleaseNext(DocTableKeyMapIterator *iter) {
  DMD_Return(iter->next);
  iter->next = NULL;
}

bool DocTable_BuildKeyMapBatch(DocTable *t, DocTableKeyMapIterator *iter, size_t budget) {
  RS_ASSERT(t->keyMapState != DocKeyMap_Inactive);
  if (t->keyMapState == DocKeyMap_Ready) return true;
  if (!budget) return false;
  if (!iter->initialized) {
    iter->endBucket = t->cap;
    iter->initialized = true;
    // Reserve on the background thread, before backfill can cause large rehashes.
    DocKeyMap_EnsureCapacity(t->keyMap, t->size - 1);
  }

  RSDocumentMetadata *dmd = iter->next;
  // Unlinking clears nextInChain. A retained deleted DMD stays alive, but cannot
  // lead us to the remaining entries; restarting is safe because insertion is idempotent.
  if (!dmd || (dmd->flags & Document_Deleted)) {
    dmd = t->buckets[iter->bucket].root;
  }
  DocTable_KeyMapIteratorReleaseNext(iter);
  // The spec lock pins the chain throughout the batch; only the yield needs a borrow.
  while (iter->bucket < iter->endBucket && budget > 0) {
    --budget;
    if (dmd) {
      DocKeyMap_InsertIfAbsent(t->keyMap, (const uint8_t *)dmd->keyPtr, sdslen(dmd->keyPtr), dmd->id);
      dmd = dmd->nextInChain;
    }
    if (!dmd) {
      ++iter->bucket;
      if (iter->bucket < iter->endBucket) {
        dmd = t->buckets[iter->bucket].root;
      }
    }
  }
  if (iter->bucket == iter->endBucket) {
    t->keyMapState = DocKeyMap_Ready;
    return true;
  }
  if (dmd) {
    DMD_Incref(dmd);
    iter->next = dmd;
  }
  return false;
}

static inline void DocTable_Set(DocTable *t, t_docId docId, RSDocumentMetadata *dmd) {
  uint32_t bucket = DocTable_GetBucket(t, docId);
  if (bucket >= t->cap && t->cap < t->maxSize) {
    /* We have to grow the array capacity.
     * We only grow till we reach maxSize, then we starts to add the dmds to
     * the already existing chains.
     */
    size_t oldcap = t->cap;
    // We grow by half of the current capacity with maximum of 1m
    t->cap += 1 + (t->cap ? MIN(t->cap / 2, 1024 * 1024) : 1);
    t->cap = MIN(t->cap, t->maxSize);  // make sure we do not excised maxSize
    t->cap = MAX(t->cap, bucket + 1);  // docs[bucket] needs to be valid, so t->cap > bucket
    t->buckets = rm_realloc(t->buckets, t->cap * sizeof(DMDChain));
    t->memsize += (t->cap - oldcap) * sizeof(DMDChain);

    // We clear new extra allocation to Null all list pointers
    size_t memsetSize = (t->cap - oldcap) * sizeof(DMDChain);

    // Log DocTable capacity growth to help diagnose cases where a small number of documents
    // combined with frequent updates cause disproportionate memory usage.
    // This allows us to confirm if unexpected memory spikes are due to capacity increases.
    // Note: We do not shrink the DocTable to avoid the cost of rehashing.
    // To adjust its size, lower the search-max-doctablesize configuration value.
    RedisModule_Log(RSDummyContext, "notice", "DocTable capacity increase from %zu to %zu", oldcap, t->cap);

    memset(&t->buckets[oldcap], 0, memsetSize);
  }

  DMDChain *chain = &t->buckets[bucket];
  dmd->ref_count = 1; // Index reference

  // Adding the dmd to the chain
  dmd->nextInChain = chain->root;
  chain->root = dmd;
  if (t->keyMap) {
    DocKeyMap_Insert(t->keyMap, (const uint8_t *)dmd->keyPtr, sdslen(dmd->keyPtr), docId);
  }
}

int DocTable_SetPayload(DocTable *t, RSDocumentMetadata *dmd, const char *data, size_t len) {
  /* Get the metadata */
  if (!dmd || !data || !(dmd->flags & Document_HasPayloadSlot)) {
    return 0;
  }

  /* If we already have metadata - clean up the old data */
  if (hasPayload(dmd->flags)) {
    /* Free the old payload */
    if (dmd->payload->data) {
      rm_free((void *)dmd->payload->data);
    }
    t->memsize -= dmd->payload->len;
  } else {
    dmd->payload = rm_malloc(sizeof(RSPayload));
    t->memsize += sizeof(RSPayload);
  }
  /* Copy it... */
  dmd->payload->data = rm_calloc(1, len + 1);
  dmd->payload->len = len;
  memcpy(dmd->payload->data, data, len);

  dmd->flags |= Document_HasPayload;
  t->memsize += len;
  return 1;
}

void DocTable_ClearPayload(DocTable *t, RSDocumentMetadata *dmd) {
  if (!dmd || !hasPayload(dmd->flags)) {
    return;
  }
  t->memsize -= sizeof(RSPayload) + dmd->payload->len;
  rm_free(dmd->payload->data);
  rm_free(dmd->payload);
  dmd->payload = NULL;
  dmd->flags &= ~Document_HasPayload;
}

/* Set the sorting vector for a document. If the vector is empty we mark the doc as not having a
 * vector. Returns 1 on success, 0 if the document does not exist. No further validation is done
 */
int DocTable_SetSortingVector(DocTable *t, RSDocumentMetadata *dmd, RSSortingVector v) {
  if (!dmd) {
    return 0;
  }

  RS_LOG_ASSERT(RSSortingVector_Length(&v), "Sorting vector does not exist");  // tested in assignDocId()

  /* Set the new vector and the flags accordingly */
  dmd->sortVector = v;
  dmd->flags |= Document_HasSortVector;
  t->sortablesSize += RSSortingVector_GetMemorySize(&dmd->sortVector);

  return 1;
}

void DocTable_SetByteOffsets(RSDocumentMetadata *dmd, RSByteOffsets *v) {
  if (!dmd) {
    return;
  }

  dmd->byteOffsets = v;
  dmd->flags |= Document_HasOffsetVector;
}

// Pack a t_expirationTimePoint into nanoseconds since the epoch, preserving
// the {0,0} "no expiration" sentinel as 0 so callers can use a single scalar
// compare on the result-processor hot path.
//
// `t_expirationTimePoint` is a POSIX `struct timespec` (IEEE Std 1003.1), which
// is the OS-level resolution ceiling: `tv_nsec` is in [0, 999999999], and any
// finer-grained clock would require a different type. `int64_t` of nanoseconds
// covers ~292 years from the epoch (year 2262), far beyond any TTL Redis can
// produce — `RM_GetAbsExpire` and `RM_HashFieldMinExpire` both return an
// `mstime_t` (signed milliseconds since epoch), which we expand into a
// `timespec` in `document_basic.c::timespecFromMilliseconds` before reaching
// here. The debug assert traps any future caller that violates the timespec
// invariant.
static inline int64_t expirationTimePointToNs(t_expirationTimePoint t) {
  RS_LOG_ASSERT(t.tv_nsec >= 0 && t.tv_nsec < 1000000000L,
                "tv_nsec out of POSIX timespec range");
  return (int64_t)t.tv_sec * 1000000000LL + (int64_t)t.tv_nsec;
}

void DocTable_SetDocExpiration(RSDocumentMetadata *dmd, t_expirationTimePoint ttl) {
  __atomic_store_n(&dmd->expirationTimeNs, expirationTimePointToNs(ttl), __ATOMIC_RELAXED);
}

// Sets the doc-level TTL on the DMD and delegates the per-field entry to
// DocTable_UpdateFieldExpiration. The doc-level TTL is inlined on the DMD so
// the result-processor can skip the TTL-table lookup; the table itself stays
// strictly an HFE store, which lets iterators use `t->ttl == NULL` as their
// per-spec gate. Takes ownership of `sortedFieldWithExpiration`.
void DocTable_UpdateExpiration(DocTable *t, RSDocumentMetadata* dmd, t_expirationTimePoint ttl, FieldExpirations sortedFieldWithExpiration) {
  DocTable_SetDocExpiration(dmd, ttl);
  DocTable_UpdateFieldExpiration(t, dmd, sortedFieldWithExpiration);
}

void DocTable_UpdateFieldExpiration(DocTable *t, RSDocumentMetadata *dmd,
                                    FieldExpirations sortedFieldWithExpiration) {
  // Drop any prior entry before reinserting; TimeToLiveTable_Add asserts on
  // duplicate ids. Remove is a no-op when the docId is not registered.
  if (t->ttl) {
    TimeToLiveTable_Remove(t->ttl, dmd->id);
  }
  if (FieldExpirations_Len(&sortedFieldWithExpiration) > 0) {
    TimeToLiveTable_VerifyInit(&t->ttl, t->maxSize);
    TimeToLiveTable_Add(t->ttl, dmd->id, sortedFieldWithExpiration);
  } else {
    FieldExpirations_Free(&sortedFieldWithExpiration);
    if (t->ttl && TimeToLiveTable_IsEmpty(t->ttl)) {
      TimeToLiveTable_Destroy(&t->ttl);
    }
  }
}

bool DocTable_IsDocExpired(DocTable* t, const RSDocumentMetadata* dmd, struct timespec* expirationPoint) {
  // Relaxed atomic load: pairs with the relaxed store in DocTable_UpdateExpiration
  // so reader/writer concurrency under the spec read lock is well-defined under
  // the C abstract machine. Ordering relative to other index mutations is not
  // required — the value is a self-contained timestamp compared against `now`.
  int64_t exp = __atomic_load_n(&dmd->expirationTimeNs, __ATOMIC_RELAXED);
  if (exp == 0) {
    return false;
  }
  return exp <= expirationTimePointToNs(*expirationPoint);
}

void DocTable_ClearExpirationData(DocTable *t) {
  // Walk every DMD: doc-level TTL lives inline on the DMD (not in the TTL
  // table), and field-level TTL is only present for docs that are also in
  // the table. Either may be set, so a single sweep over all DMDs is the
  // simplest correct path. Caller holds the write lock (see header), but use
  // the relaxed atomic store to match the access pattern everywhere else.
  DOCTABLE_FOREACH(t, __atomic_store_n(&dmd->expirationTimeNs, 0, __ATOMIC_RELAXED));
  TimeToLiveTable_Destroy(&t->ttl);
}

/* Put a new document into the table with a fresh incremental id. The key -> docId
 * mapping is published separately by the caller via DocIdMeta; there is no key-based
 * dedup here, so callers must detect an existing document before calling. */
RSDocumentMetadata *DocTable_Put(DocTable *t, const char *s, size_t n, double score,
                                 RSDocumentFlags flags, const char *payload, size_t payloadSize,
                                 DocumentType type) {

  t_docId docId = ++t->maxDocId;

  if (payload && payloadSize) {
    flags |= Document_HasPayload | Document_HasPayloadSlot;
  }
  size_t bytes = metadataSize(t, flags);
  RSDocumentMetadata *dmd = rm_calloc(1, bytes);
  t->memsize += bytes;

  sds keyPtr = sdsnewlen(s, n);
  dmd->keyPtr = keyPtr;
  dmd->slot = keySlot(s, n);
  dmd->score = score;
  dmd->flags = flags;
  dmd->maxTermFreq = 1;
  dmd->id = docId;
  dmd->sortVector = RSSortingVector_Empty();
  dmd->type = type;

  if (hasPayload(flags)) {
    /* Copy the payload since it's probably an input string not retained */
    RSPayload *dpl = rm_malloc(sizeof(RSPayload));
    dpl->data = rm_calloc(1, payloadSize + 1);
    memcpy(dpl->data, payload, payloadSize);
    dpl->len = payloadSize;
    t->memsize += payloadSize + sizeof(RSPayload);

    dmd->payload = dpl;
  }

  DocTable_Set(t, docId, dmd);
  if (t->dense && t->dense->columns) {
    appendDenseRow(t, dmd);
  }
  ++t->size;
  t->memsize += sdsAllocSize(keyPtr);
  DMD_Incref(dmd); // Reference for the caller
  return dmd;
}

/*
 * Get the "real" external key for an incremental id. Returns NULL if docId is not in the table.
 * The returned string is allocated on the heap and must be freed by the caller.
 */
sds DocTable_GetKey(const DocTable *t, t_docId docId, size_t *lenp) {
  size_t len_s = 0;
  if (!lenp) {
    lenp = &len_s;
  }

  const RSDocumentMetadata *dmd = DocTable_Borrow(t, docId);
  if (!dmd) {
    *lenp = 0;
    return NULL;
  }
  sds key = sdsdup(dmd->keyPtr);
  DMD_Return(dmd);
  *lenp = sdslen(key);
  return key;
}

void DMD_Free(const RSDocumentMetadata *cmd) {
  RSDocumentMetadata * md = (RSDocumentMetadata *)cmd;
  if (hasPayload(md->flags)) {
    rm_free(md->payload->data);
    rm_free(md->payload);
    md->flags &= ~Document_HasPayload;
    md->payload = NULL;
  }
  if (RSSortingVector_Length(&md->sortVector)) {
    RSSortingVector_ClearAndDeAlloc(&md->sortVector);
    md->flags &= ~Document_HasSortVector;
  }
  if (md->byteOffsets) {
    RSByteOffsets_Free(md->byteOffsets);
    md->byteOffsets = NULL;
    md->flags &= ~Document_HasOffsetVector;
  }
  sdsfree(md->keyPtr);
  rm_free(md);
}

void DocTable_StopTrackingDeleted(DocTable *t) {
  DeletedDocs_Free(t->deletedDocs);
  t->deletedDocs = NULL;
}

void DocTable_Free(DocTable *t) {
  if (t->dense) {
    dropDenseColumns(t);
    rm_free(t->dense);
    t->dense = NULL;
  }
  DeletedDocs_Free(t->deletedDocs);
  for (int i = 0; i < t->cap; ++i) {
    DMDChain *chain = &t->buckets[i];
    RSDocumentMetadata *md, *next;
    md = chain->root;
    while (md) {
      next = md->nextInChain;
      DMD_Return(md);
      md = next;
    }
  }
  rm_free(t->buckets);
  DocKeyMap_Free(t->keyMap);
  t->keyMap = NULL;
  t->keyMapState = DocKeyMap_Inactive;
  TimeToLiveTable_Destroy(&t->ttl);
  while (t->pendingSlotDeletions) {
    DocTable_RemovePendingDeletion(t, t->pendingSlotDeletions);
  }
}

// Remove a document from the table by its internal docId (unified unlink-driven
// delete path). Ownership of the returned DMD moves to the caller; NULL if absent.
RSDocumentMetadata *DocTable_DeleteById(DocTable *t, t_docId docId) {
  if (!docId || docId > t->maxDocId) {
    return NULL;
  }

  RSDocumentMetadata *md = DocTable_DmdUnchain(t, docId);
  if (!md) {
    return NULL;
  }
  if (t->dense && t->dense->columns) {
    eraseDenseRow(t, md);
  }
  if (t->deletedDocs) {
    DeletedDocs_Record(t->deletedDocs, docId);
  }

  if (t->keyMap) {
    bool removed = DocKeyMap_Remove(t->keyMap, (const uint8_t *)md->keyPtr, sdslen(md->keyPtr), docId);
    RS_LOG_ASSERT(removed || t->keyMapState == DocKeyMap_Building,
                  "missing key map entry for deleted document");
  }

  // Drop the doc's per-field TTL entry, if any, and tear down the table
  // once the last entry is gone so iterators can use the NULL gate again.
  if (t->ttl) {
    TimeToLiveTable_Remove(t->ttl, md->id);
    if (TimeToLiveTable_IsEmpty(t->ttl)) {
      TimeToLiveTable_Destroy(&t->ttl);
    }
  }

  // Assuming we already locked the spec for write, and we don't have multiple writers,
  // all the next operations don't need to be atomic
  md->flags |= Document_Deleted;

  t->memsize -= sdsAllocSize(md->keyPtr);
  t->memsize -= metadataSize(t, md->flags);
  if (hasPayload(md->flags)) {
    t->memsize -= md->payload->len + sizeof(RSPayload);
  }
  if (RSSortingVector_Length(&md->sortVector)) {
    t->sortablesSize -= RSSortingVector_GetMemorySize(&md->sortVector);
  }

  --t->size;
  // Move ownership of the metadata to the caller, without changing the ref count
  return md;
}

// Not thread safe. Assumes the caller has locked the spec for write.
// Update the stored key of an existing document (by docId) after a RENAME. The
// key -> docId mapping is untouched (it rides with the Redis key metadata).
void DocTable_SetKeyById(DocTable *t, t_docId docId, const char *to_str, size_t to_len) {
  RSDocumentMetadata *dmd = DocTable_GetOwn(t, docId);
  if (!dmd) {
    return;
  }
  if (t->keyMap) {
    bool removed = DocKeyMap_Remove(t->keyMap, (const uint8_t *)dmd->keyPtr, sdslen(dmd->keyPtr), docId);
    RS_LOG_ASSERT(removed || t->keyMapState == DocKeyMap_Building,
                  "missing key map entry for renamed document");
  }
  t->memsize -= sdsAllocSize(dmd->keyPtr);
  sdsfree(dmd->keyPtr);
  dmd->keyPtr = sdsnewlen(to_str, to_len);
  dmd->slot = keySlot(to_str, to_len);
  if (t->keyMap) {
    DocKeyMap_Insert(t->keyMap, (const uint8_t *)to_str, to_len, docId);
  }
  t->memsize += sdsAllocSize(dmd->keyPtr);
}

int DocTable_LegacyRdbLoad(DocTable *t, RedisModuleIO *rdb, int encver) {
  long long deletedElements = 0;
  t->size = RedisModule_LoadUnsigned(rdb);
  t->maxDocId = RedisModule_LoadUnsigned(rdb);
  if (encver >= INDEX_MIN_COMPACTED_DOCTABLE_VERSION) {
    t->maxSize = RedisModule_LoadUnsigned(rdb);
  } else {
    t->maxSize = MIN(RSGlobalConfig.maxDocTableSize, t->maxDocId);
  }

  if (t->size > 1 && t->maxSize == 0) {
    RedisModule_LogIOError(rdb, "warning",
                           "DocTable_LegacyRdbLoad: non-empty table has zero capacity");
    return REDISMODULE_ERR;
  }

  if (t->maxDocId > t->maxSize) {
    /**
     * If the maximum doc id is greater than the maximum cap size
     * then it means there is a possibility that any index under maxId can
     * be accessed. However, it is possible that this bucket does not have
     * any documents inside it (and thus might not be populated below), but
     * could still be accessed for simple queries (e.g. get, exist). Ensure
     * we don't have to rely on Set/Put to ensure the doc table array.
     */
    t->memsize -= t->cap * sizeof(DMDChain);
    t->cap = t->maxSize;
    rm_free(t->buckets);
    t->buckets = NULL;
    size_t alloc_size;
    if (__builtin_mul_overflow(t->cap, sizeof(DMDChain), &alloc_size)) {
      RedisModule_LogIOError(rdb, "warning", "DocTable_LegacyRdbLoad: allocation overflow");
      t->cap = 0;
      return REDISMODULE_ERR;
    }
    t->buckets = rm_calloc(t->cap, sizeof(*t->buckets));
    t->memsize += t->cap * sizeof(DMDChain);
  }

  for (size_t i = 1; i < t->size; i++) {
    size_t len;

    RSDocumentMetadata *dmd = rm_calloc(1, sizeof(RSDocumentMetadata));
    char *tmpPtr = RedisModule_LoadStringBuffer(rdb, &len);
    if (encver < INDEX_MIN_BINKEYS_VERSION) {
      // Previous versions would encode the NUL byte
      len--;
    }
    dmd->id = encver < INDEX_MIN_COMPACTED_DOCTABLE_VERSION ? i : RedisModule_LoadUnsigned(rdb);
    dmd->keyPtr = sdsnewlen(tmpPtr, len);
    dmd->slot = keySlot(tmpPtr, len);
    RedisModule_Free(tmpPtr);

    dmd->flags = RedisModule_LoadUnsigned(rdb) | Document_HasPayloadSlot;
    dmd->maxTermFreq = 1;
    dmd->docLen = 1;
    if (encver > 1) {
      dmd->maxTermFreq = RedisModule_LoadUnsigned(rdb);
    }
    if (encver >= INDEX_MIN_DOCLEN_VERSION) {
      dmd->docLen = RedisModule_LoadUnsigned(rdb);
    } else {
      // In older versions, default the docLen to maxTermFreq to avoid division by zero.
      dmd->docLen = dmd->maxTermFreq;
    }

    dmd->score = RedisModule_LoadFloat(rdb);
    // read payload if set
    if (hasPayload(dmd->flags)) {
      dmd->payload = NULL;
      if (!(dmd->flags & Document_Deleted)) {
        dmd->payload = rm_malloc(sizeof(RSPayload));
        dmd->payload->data = RedisModule_LoadStringBuffer(rdb, &dmd->payload->len);
        char *buf = rm_malloc(dmd->payload->len);
        memcpy(buf, dmd->payload->data, dmd->payload->len);
        RedisModule_Free(dmd->payload->data);
        dmd->payload->data = buf;
        dmd->payload->len--;
        t->memsize += dmd->payload->len + sizeof(RSPayload);
      } else {
        // A deleted doc's payload is not loaded, so its flag must not tell DMD_Free there is one.
        dmd->flags &= ~Document_HasPayload;
        if (encver == INDEX_MIN_EXPIRE_VERSION) {
          RedisModule_Free(RedisModule_LoadStringBuffer(rdb, NULL));  // throw this string to garbage
        }
      }
    }
    dmd->sortVector = RSSortingVector_Empty();
    if (dmd->flags & Document_HasSortVector) {
      dmd->sortVector = RSSortingVector_LegacyRdbLoad(rdb);
      // A failed read leaves the stream unusable; the reads below would consume garbage.
      if (RedisModule_IsIOError(rdb)) {
        RedisModule_LogIOError(rdb, "warning",
                               "DocTable_LegacyRdbLoad: IO error while loading document %zu", i);
        DMD_Free(dmd);
        return REDISMODULE_ERR;
      }
      t->sortablesSize += RSSortingVector_GetMemorySize(&dmd->sortVector);
    }

    if (dmd->flags & Document_HasOffsetVector) {
      size_t nTmp = 0;
      char *tmp = RedisModule_LoadStringBuffer(rdb, &nTmp);
      dmd->byteOffsets = LoadByteOffsets(tmp, nTmp);
      RedisModule_Free(tmp);
      if (!dmd->byteOffsets) {
        RedisModule_LogIOError(rdb, "warning",
                               "DocTable_LegacyRdbLoad: truncated byte offsets for doc id %llu",
                               (unsigned long long)dmd->id);
        DMD_Free(dmd);
        return REDISMODULE_ERR;
      }
    }

    if (dmd->flags & Document_Deleted) {
      ++deletedElements;
      DMD_Free(dmd);
    } else {
      DocTable_Set(t, dmd->id, dmd);
      t->memsize += sizeof(RSDocumentMetadata) + len;
    }
  }
  t->size -= deletedElements;
  return REDISMODULE_OK;
}

t_docId DocTable_GetMaxDocId(const DocTable *t) {
  return t->maxDocId;
}

PendingSlotDeletion *DocTable_AddPendingDeletion(DocTable *t,
                                                 const RedisModuleSlotRangeArray *slots) {
  return DocTable_AddPendingDeletionWithCutoff(t, slots, t->maxDocId);
}

PendingSlotDeletion *DocTable_AddPendingDeletionWithCutoff(DocTable *t,
                                                           const RedisModuleSlotRangeArray *slots,
                                                           t_docId maxDocId) {
  PendingSlotDeletion *pending = rm_malloc(sizeof(*pending));
  pending->slots = SlotRangeArray_Clone(slots);
  pending->maxDocId = maxDocId;
  pending->next = t->pendingSlotDeletions;
  t->pendingSlotDeletions = pending;
  t->memsize += sizeof(*pending) + SlotRangeArray_SizeOf(slots->num_ranges);
  return pending;
}

void DocTable_RemovePendingDeletion(DocTable *t, PendingSlotDeletion *pending) {
  PendingSlotDeletion **link = &t->pendingSlotDeletions;
  while (*link != pending) {
    RS_LOG_ASSERT(*link, "pending slot deletion is not in this table");
    link = &(*link)->next;
  }
  *link = pending->next;
  t->memsize -= sizeof(*pending) + SlotRangeArray_SizeOf(pending->slots->num_ranges);
  rm_free(pending->slots);
  rm_free(pending);
}

bool DocTable_IsDocPendingDeletion(const DocTable *t, const RSDocumentMetadata *dmd) {
  return DocTable_IsDocPendingDeletionForSlot(t, dmd->id, dmd->slot);
}

bool DocTable_IsDocPendingDeletionForSlot(const DocTable *t, t_docId docId, uint16_t slot) {
  for (const PendingSlotDeletion *p = t->pendingSlotDeletions; p; p = p->next) {
    if (PendingSlotDeletion_CoversId(p, docId, slot)) {
      return true;
    }
  }
  return false;
}

// The spec lock pins the DMD and its key; no refcount change is needed for comparison.
typedef struct {
  const DocTable *table;
  const char *key;
  size_t len;
} DocKeyLookup;

bool DocTable_KeyEquals(const DocTable *t, t_docId id, const char *key, size_t len) {
  const RSDocumentMetadata *dmd = DocTable_GetOwn(t, id);
  return dmd && sdslen(dmd->keyPtr) == len && memcmp(dmd->keyPtr, key, len) == 0 &&
         (!DocTable_HasPendingDeletions(t) || !DocTable_IsDocPendingDeletion(t, dmd));
}

static bool docKeyMatches(const void *ctx, uint64_t id) {
  const DocKeyLookup *lookup = ctx;
  return DocTable_KeyEquals(lookup->table, id, lookup->key, lookup->len);
}

t_docId DocTable_GetIdByKey(const DocTable *t, const char *key, size_t len) {
  RS_ASSERT(t->keyMapState == DocKeyMap_Ready);
  DocKeyLookup lookup = {.table = t, .key = key, .len = len};
  return DocKeyMap_GetId(t->keyMap, (const uint8_t *)key, len, &lookup, docKeyMatches);
}

size_t DocTable_KeyMapMemoryUsage(const DocTable *t) {
  return DocKeyMap_MemoryUsage(t->keyMap);
}

size_t DocTable_DeletedDocsMemoryUsage(const DocTable *t) {
  return t->deletedDocs ? DeletedDocs_MemoryUsage(t->deletedDocs) : 0;
}
