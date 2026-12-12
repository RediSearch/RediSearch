/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "indexer.h"

#include "disk_indexer.h"
#include "indexer_internal.h"

#include "forward_index.h"
#include "inverted_index.h"
#include "inverted_index_ffi.h"
#include "sorting_vector_ffi.h"
#include "vector_index.h"
#include "vector_compare/vector_compare.h"
#include "redis_index.h"
#include "suffix.h"
#include "config.h"
#include "rmutil/rm_assert.h"
#include "phonetic_manager.h"
#include "redismodule.h"
#include "debug_commands.h"
#include "search_disk.h"
#include "info/global_stats.h"
#include "gc/gc.h"
#include "doc_id_meta.h"
#include "yielded_values_ffi.h"
#include "module.h"
#include "util/workers.h"
#include "vecsim/vec_sim.h"
#include "byte_offsets_ffi.h"
#include "doc_table.h"
#include "geometry_index.h"
#include "geometry/geometry_api.h"
#include "index_result_rs.h"
#include "info/index_error.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "redisearch.h"
#include "rqe_core.h"
#include "rules.h"
#include "search_result_rs.h"
#include "spec.h"
#include "stemmer.h"
#include "synonym_map.h"
#include "ttl_table.h"
#include "ttl_table_rs.h"
#include "util/dict/dict.h"
#include "varint_ffi.h"

extern RedisModuleCtx *RSDummyContext;

#include <unistd.h>
#include <stdint.h>
#include <string.h>

static void writeIndexEntry(IndexSpec *spec, InvertedIndex *idx, ForwardIndexEntry *entry,
                            bool hasFieldExpiration) {
  AddRecordOutcome r = InvertedIndex_WriteForwardIndexEntry(idx, entry, hasFieldExpiration);

  // Update index statistics:

  // Number of additional bytes
  spec->stats.invertedSize += r.mem_growth;
  IndexStats_BlockCountAdd(&spec->stats, r.blocks_added);
  // Number of records
  spec->stats.numRecords++;

  /* Record the space saved for offset vectors */
  if (spec->flags & Index_StoreTermOffsets) {
    spec->stats.offsetVecsSize += VVW_GetByteLength(entry->vw);
    spec->stats.offsetVecRecords += VVW_GetCount(entry->vw);
  }
}

// Build the mask of this document's TEXT fields that carry a field-level
// expiration, in FIELD_BIT space (the same space as ForwardIndexEntry.fieldMask).
// Only text fields participate in term field masks — non-text fields have no
// `ftId` — so a term posting's inline expiration bit is set iff its field mask
// intersects this mask.
static t_fieldMask docExpiringTextFieldMask(const IndexSpec *spec, t_docId docId) {
  const struct FieldExpirationSlice fes = DocTable_GetFieldExpirations(&spec->docs, docId);
  t_fieldMask mask = 0;
  for (size_t i = 0; i < fes.len; ++i) {
    const FieldSpec *fs = &spec->fields[fes.ptr[i].index];
    if (FieldSpec_IsIndexableText(fs)) {
      mask |= FIELD_BIT(fs);
    }
  }
  return mask;
}

/**
 * Memory-mode full-text indexing: in a single pass over the forward index,
 * write each term's posting into the inverted index and apply the matching
 * trie / suffix-trie / stats bookkeeping inline. There is no commit fence in
 * memory mode, so writes and the matching bookkeeping happen together — a
 * later field's failure cannot orphan this work.
 *
 * `IndexSpec_AddTerm` is gated by the master MOD-4140 perf rule: only the
 * first occurrence of a term in the spec triggers the term-trie update. See
 * MOD-15846 for the downstream `numDocs` / IDF impact and the planned fix.
 * `addSuffixTrie` is gated independently by `entryWantsSuffixTrie` and runs
 * regardless of whether the term is new — matches master behavior.
 */
static void indexText(RSAddDocumentCtx *aCtx, RedisSearchCtx *ctx) {
  RS_LOG_ASSERT(ctx, "ctx should not be NULL");
  IndexSpec *spec = ctx->spec;
  // Text fields carrying a field-level expiration for this document; a posting's
  // inline expiration bit is set when its field mask overlaps this one. Read back
  // from the doc table because `assignDocId` moved `doc->fieldExpirations` there.
  const t_fieldMask expiringTextFields = docExpiringTextFieldMask(spec, aCtx->doc->docId);
  size_t prevNumTerms = spec->stats.scoring.numTerms;
  ForwardIndexIterator it = ForwardIndex_Iterate(aCtx->fwIdx);
  for (ForwardIndexEntry *entry = ForwardIndexIterator_Next(&it); entry;
       entry = ForwardIndexIterator_Next(&it)) {
    bool isNew;
    InvertedIndex *invidx = Redis_OpenInvertedIndex(spec, entry->term, entry->len, 1, &isNew);
    if (invidx) {
      entry->docId = aCtx->doc->docId;
      RS_LOG_ASSERT(entry->docId, "docId should not be 0");
      writeIndexEntry(spec, invidx, entry, (entry->fieldMask & expiringTextFields) != 0);
    }
    if (isNew && strlen(entry->term) != 0) {
      IndexSpec_AddTerm(spec, entry->term, entry->len);
    }
    if (entryWantsSuffixTrie(spec, entry)) {
      addSuffixTrie(spec->suffix, entry->term, entry->len);
    }
  }
  FieldsGlobalStats_UpdateFieldDocsIndexed(INDEXFLD_T_FULLTEXT, spec->stats.scoring.numTerms - prevNumTerms);
}

/**
 * This update's value for schema field `f_idx`, or NULL when this version of the document
 * carries none.
 *
 * `VectorIndex_RemoveOrKeepId` and `GeometryIndex_RemoveOrKeepId` walk the schema while the
 * preprocessed values are indexed by document field, so the mapping is resolved here.
 */
static const FieldIndexerData *fieldValue(const RSAddDocumentCtx *aCtx,
                                                  const t_fieldIndex f_idx) {
  const Document *doc = aCtx->doc;
  for (size_t ii = 0; ii < doc->numFields; ++ii) {
    const FieldSpec *fs = aCtx->fspecs + ii;
    if (!fs->fieldName || fs->index != f_idx) continue;
    const FieldIndexerData *fdata = aCtx->fdatas + ii;
    return fdata->isNull ? NULL : fdata;
  }
  return NULL;
}

/**
 * Checks verification indicator or compare the actual data.
 * An unverified mark (no change set: JSON, a background scan, a server without subkey
 * notifications) is resolved by asking the index whether it already holds the value about to
 * be written.
 */
static bool checkVectorChanged(const RSAddDocumentCtx *aCtx, const FieldSpec *fs, VecSimIndex *vecsim,
                                t_docId oldDocId) {
  const ChangedFieldInd mark = AddDocumentCtx_FieldChange(aCtx, fs->index);
  if (mark == ChangedFieldInd_VerifiedYes) {
    return false;
  }

  if (fs->vectorOpts.diskCtx.indexName && fs->vectorOpts.vecSimParams.algo == VecSimAlgo_BF) {
    // Disk FLAT cannot relabel, and comparing stored vectors would read SpeedB on the main thread.
    aCtx->fieldChanges[fs->index] = ChangedFieldInd_VerifiedYes;
    return false;
  }

  const FieldIndexerData *fdata = fieldValue(aCtx, fs->index);
  if (fdata &&
      (mark == ChangedFieldInd_VerifiedNo ||
       VectorIndex_HoldsVectors(vecsim, oldDocId, fdata->vector, fdata->numVec))) {
    aCtx->fieldChanges[fs->index] = ChangedFieldInd_VerifiedNo;
    return true;
  }
  aCtx->fieldChanges[fs->index] = ChangedFieldInd_VerifiedYes;
  return false;
}

/**
 * Either Drop the replaced document's entry from every VECTOR field of `spec`, or keep it
 * to be moved onto the document's new doc-id — only to be relabled
 */
static void VectorIndex_RemoveOrKeepId(const IndexSpec *spec, t_docId oldDocId,
                                      const RSAddDocumentCtx *aCtx) {
  for (int i = 0; i < spec->numFields; ++i) {
    FieldSpec *fs = &spec->fields[i];
    if (fs->types != INDEXFLD_T_VECTOR) continue;
    // ctx is NULL because we don't create the index here
    VecSimIndex *vecsim = openVectorIndex(NULL, fs, DONT_CREATE_INDEX);
    if (!vecsim) {
      // No index yet, so continue as usual (i.e. "changed" )
      if (aCtx && aCtx->fieldChanges) aCtx->fieldChanges[fs->index] = ChangedFieldInd_VerifiedYes;
      continue;
    }
    if (checkVectorChanged(aCtx, fs, vecsim, oldDocId)) continue;
    VecSimIndex_DeleteVector(vecsim, oldDocId);
  }
}

/**
 * Whether GEOSHAPE field `fs`'s old entry can be moved. An unverified mark is resolved by
 * comparing the stored shape with the new value.
 */
static bool checkGeometryUnchanged(const RSAddDocumentCtx *aCtx, const FieldSpec *fs,
                                   const GeometryIndex *idx, t_docId oldDocId) {
  const ChangedFieldInd mark = AddDocumentCtx_FieldChange(aCtx, fs->index);
  if (mark == ChangedFieldInd_VerifiedYes) {
    return false;
  }
  const FieldIndexerData *fdata = fieldValue(aCtx, fs->index);
  if (fdata && !fdata->isMulti && fdata->format == GEOMETRY_FORMAT_WKT && fdata->str &&
      (mark == ChangedFieldInd_VerifiedNo ||
       GeometryIndex_HoldsGeom(idx, oldDocId, fdata->format, fdata->str, fdata->strlen))) {
    aCtx->fieldChanges[fs->index] = ChangedFieldInd_VerifiedNo;
    return true;
  }
  aCtx->fieldChanges[fs->index] = ChangedFieldInd_VerifiedYes;
  return false;
}

/**
 * Drop the replaced document's entry from every GEOSHAPE field of `spec`, or keep it for
 * `geometryIndexer` to move.
 */
static void GeometryIndex_RemoveOrKeepId(const IndexSpec *spec, t_docId oldDocId,
                                         const RSAddDocumentCtx *aCtx) {
  for (int i = 0; i < spec->numFields; ++i) {
    FieldSpec *fs = &spec->fields[i];
    if (!(fs->types & INDEXFLD_T_GEOMETRY)) continue;
    GeometryIndex *idx = OpenGeometryIndex(fs, DONT_CREATE_INDEX);
    if (!idx) {
      if (aCtx && aCtx->fieldChanges) aCtx->fieldChanges[fs->index] = ChangedFieldInd_VerifiedYes;
      continue;
    }
    if (checkGeometryUnchanged(aCtx, fs, idx, oldDocId)) continue;
    GeometryApi_Get(idx)->delGeom(idx, oldDocId);
  }
}

// Contract documented on the declaration in indexer_internal.h.
void Indexer_HandleReplacedDocVectorAndGeometry(const IndexSpec *spec, t_docId oldDocId,
                                                const RSAddDocumentCtx *aCtx) {
  if (spec->flags & Index_HasVecSim) {
    VectorIndex_RemoveOrKeepId(spec, oldDocId, aCtx);
  }
  if (spec->flags & Index_HasGeometry) {
    GeometryIndex_RemoveOrKeepId(spec, oldDocId, aCtx);
  }
}

// Contract documented on the declaration in indexer_internal.h.
void Indexer_RemoveOldDocStats(IndexSpec *spec, uint32_t oldDocLen) {
  RS_LOG_ASSERT(spec->stats.scoring.numDocuments > 0, "numDocuments cannot be negative");
  --spec->stats.scoring.numDocuments;
  RS_LOG_ASSERT(spec->stats.scoring.totalDocsLen >= oldDocLen,
                "totalDocsLen is smaller than oldDocLen");
  spec->stats.scoring.totalDocsLen -= oldDocLen;
}

// Contract documented on the declaration in indexer_internal.h.
void Indexer_AddNewDocStats(IndexSpec *spec, uint32_t newDocLen) {
  ++spec->stats.scoring.numDocuments;
  spec->stats.scoring.totalDocsLen += newDocLen;
}

// DocIdMeta access from the indexing pipeline. When the add-document context
// carries an already-open key handle (supplied by callers that hold the key
// open and pinned, e.g. the async scan key callback), these reuse it via the
// *WithKey variants instead of reopening the key by name; otherwise they fall
// back to the name-based variants, which open and close the key themselves.
static int actxDocIdMetaGet(RSAddDocumentCtx *aCtx, RedisSearchCtx *ctx, uint64_t *docId) {
  return aCtx->disk.openKey
             ? DocIdMeta_GetWithOpenKey(aCtx->disk.openKey, ctx->spec->specId, docId)
             : DocIdMeta_Get(ctx->redisCtx, aCtx->doc->docKey, ctx->spec->specId, docId);
}

static int actxDocIdMetaSet(RSAddDocumentCtx *aCtx, RedisSearchCtx *ctx, uint64_t docId,
                            uint32_t docLen) {
  return aCtx->disk.openKey
             ? DocIdMeta_SetWithOpenKey(aCtx->disk.openKey, ctx->spec->specId, docId, docLen)
             : DocIdMeta_Set(ctx->redisCtx, aCtx->doc->docKey, ctx->spec->specId, docId, docLen);
}

/** Assigns a document ID to a single document. Handles only the RAM index.
 *  The key -> docId mapping is stored on the Redis key via DocIdMeta (unified
 *  with disk mode); the in-memory DocTable only maps docId -> DMD. */
static RSDocumentMetadata *newDocumentId(RedisSearchCtx *sctx, RSAddDocumentCtx *aCtx,
                                          int replace, bool *updated) {
  IndexSpec *spec = sctx->spec;
  DocTable *table = &spec->docs;
  Document *doc = aCtx->doc;

  // Existing key -> docId mapping (memory-mode analogue of the disk oldDocId
  // lookup in DiskIndexer_StageDocument).
  uint64_t oldDocId = 0;
  actxDocIdMetaGet(aCtx, sctx, &oldDocId);
  aCtx->oldDocId = oldDocId;

  if (oldDocId) {
    if (replace) {
      // Drop the previous version + its stats/aux indexes; the mapping is
      // overwritten by the actxDocIdMetaSet below.
      RSDocumentMetadata *old = DocTable_DeleteById(table, oldDocId);
      if (old) {
        Indexer_RemoveOldDocStats(spec, old->docLen);
        Indexer_HandleReplacedDocVectorAndGeometry(spec, old->id, aCtx);
        *updated = true;
        DMD_Return(old);
      }
    } else {
      // Already indexed, not a REPLACE: return the existing DMD (former
      // DocTable_Put dedup). Fall through only if the mapping is stale.
      RSDocumentMetadata *existing = (RSDocumentMetadata *)DocTable_Borrow(table, oldDocId);
      if (existing) {
        doc->docId = existing->id;
        return existing;
      }
    }
  }

  size_t n;
  const char *s = RedisModule_StringPtrLen(doc->docKey, &n);
  RSDocumentFlags flags = aCtx->docFlags;
  if (spec->rule && spec->rule->payload_field) {
    // Reserve capacity now: adding a payload later must not require moving the DMD.
    flags |= Document_HasPayloadSlot;
  }
  RSDocumentMetadata *dmd =
      DocTable_Put(table, s, n, doc->score, flags, doc->payload, doc->payloadSize, doc->type);
  if (dmd) {
    doc->docId = dmd->id;
    // Publish the key -> docId mapping. Crash on failure (matches the disk
    // post-commit policy) rather than leave a DMD with no mapping.
    int rc = actxDocIdMetaSet(aCtx, sctx, dmd->id, aCtx->fwIdx->totalFreq);
    RS_LOG_ASSERT_ALWAYS(rc == REDISMODULE_OK,
                         "DocIdMeta_Set failed while indexing in memory mode");
  }

  return dmd;
}

/**
 * Assigns the document its ID. On failure the document is marked as errored.
 *
 * Disk mode delegates to `DiskIndexer_StageDocument`; memory mode assigns the
 * doc-id and applies all RAM mutations inline here.
 *
 * This function also sets the document's sorting vector, if present.
 */
static void assignDocId(RSAddDocumentCtx *aCtx, RedisSearchCtx *ctx) {
  IndexSpec *spec = ctx->spec;
  RS_ASSERT(aCtx->doc);
  RS_LOG_ASSERT(!aCtx->doc->docId, "docId must be 0");
  if (SearchDisk_IsEnabled()) {
    DiskIndexer_StageDocument(aCtx, ctx);
  } else {
    bool updated = false;
    RSDocumentMetadata *md = newDocumentId(ctx, aCtx,
                                            aCtx->options & DOCUMENT_ADD_REPLACE, &updated);
    if (!md) {
      aCtx->stateFlags |= ACTX_F_ERRORED;
      return;
    }

    md->maxTermFreq = aCtx->fwIdx->maxTermFreq;
    md->docLen = aCtx->fwIdx->totalFreq;
    Indexer_AddNewDocStats(spec, md->docLen);

    if (RSSortingVector_Length(&aCtx->sv)) {
      DocTable_SetSortingVector(&spec->docs, md, aCtx->sv);
      aCtx->sv = RSSortingVector_Empty();
    }

    if (aCtx->byteOffsets) {
      DocTable_SetByteOffsets(md, ByteOffsetWriter_Move(&aCtx->offsetsWriter, aCtx->byteOffsets));
      aCtx->byteOffsets = NULL;
    }
    Document* doc = aCtx->doc;
    const bool hasExpiration = doc->docExpirationTime.tv_sec || doc->docExpirationTime.tv_nsec || FieldExpirations_Len(&doc->fieldExpirations) > 0;
    if (hasExpiration) {
      DocTable_UpdateExpiration(&ctx->spec->docs, md, doc->docExpirationTime,
                                DocTable_TakeFieldExpirations(&doc->fieldExpirations));
    }
    DMD_Return(md);

    handle_gc(spec, updated);
  }
}

/**
 * Delete the old-doc VecSim or geometry entry of every VECTOR or GEOSHAPE field, from
 * `fromField` onward, that was marked to keep for the relabel. Called when that applier is not
 * going to run this pass due to error path
 */
static void revertPendingRelabels(RSAddDocumentCtx *aCtx, const IndexSpec *spec,
                                         size_t fromField) {
  if (!aCtx->fieldChanges || !aCtx->oldDocId) return;
  const Document *doc = aCtx->doc;
  for (size_t ii = fromField; ii < doc->numFields; ++ii) {
    const FieldSpec *fs = aCtx->fspecs + ii;
    const bool isVector = fs->types == INDEXFLD_T_VECTOR;
    const bool isGeometry = fs->types & INDEXFLD_T_GEOMETRY;
    if (!(isVector || isGeometry) || aCtx->fieldChanges[fs->index] != ChangedFieldInd_VerifiedNo) {
      continue;
    }
    if (isVector) {
      // ctx is NULL because we don't create the index here, matching `VectorIndex_RemoveOrKeepId`.
      VecSimIndex *vecsim = openVectorIndex(NULL, &spec->fields[fs->index], DONT_CREATE_INDEX);
      if (vecsim) {
        VecSimIndex_DeleteVector(vecsim, aCtx->oldDocId);
      }
    } else {
      GeometryIndex *idx = OpenGeometryIndex(&spec->fields[fs->index], DONT_CREATE_INDEX);
      if (idx) {
        GeometryApi_Get(idx)->delGeom(idx, aCtx->oldDocId);
      }
    }
    aCtx->fieldChanges[fs->index] = ChangedFieldInd_VerifiedYes;
  }
}

// Fields indexed per hold of the spec write lock while a new key is indexed. Releasing the lock
// lets queries run between batches; batching keeps the unlock/relock cost small.
#define FIELDS_PER_WRITE_LOCK_HOLD 10

// Releases and retakes the spec write lock every FIELDS_PER_WRITE_LOCK_HOLD fields, so a wide
// document does not block queries for its whole indexing. Only used for a key with no previous
// version: while the lock is released, queries discard the document as partially indexed (see
// IndexSpec_GetPartiallyIndexedDocId), and an overwritten key would then be missing from results
// altogether, its old version already retired by assignDocId.
typedef struct {
  bool enabled;
  uint32_t fieldsSinceRelock;
} WriteLockYield;

#ifdef ENABLE_ASSERT
static bool readLockTakenSince(void *arg) {
  return SpecReadLocks_Get() != *(const uint32_t *)arg;
}
#endif

static void WriteLockYield_Account(WriteLockYield *yield, IndexSpec *spec, uint32_t numFields) {
  if (!yield->enabled) {
    return;
  }
  yield->fieldsSinceRelock += numFields;
  if (yield->fieldsSinceRelock < FIELDS_PER_WRITE_LOCK_HOLD) {
    return;
  }
  yield->fieldsSinceRelock = 0;
  // The GIL stays held, so no other indexing or schema change runs meanwhile; only lock-taking
  // threads (queries, GC, slot cleanup) can. Nothing that points into the spec is kept across
  // this gap: later fields look the document up again by its doc-id.
  IndexSpec_Unlock(spec);
#ifdef ENABLE_ASSERT
  if (SyncPoint_IsArmed(SYNC_POINT_INDEXER_WRITE_LOCK_GAP)) {
    uint32_t readLocksBefore = SpecReadLocks_Get();
    SyncPoint_Signal(SYNC_POINT_BEFORE_SPEC_LOCK);
    SyncPoint_WaitUntil(SYNC_POINT_INDEXER_WRITE_LOCK_GAP, readLockTakenSince, &readLocksBefore);
    SyncPoint_Signal(SYNC_POINT_INDEXER_WRITE_LOCK_GAP);
  }
#endif
  IndexSpec_LockWrite(spec);
}

// Number of document fields `indexText` writes, which it does in one pass.
static uint32_t numTextFields(const RSAddDocumentCtx *aCtx) {
  uint32_t n = 0;
  for (size_t ii = 0; ii < aCtx->doc->numFields; ++ii) {
    const FieldSpec *fs = aCtx->fspecs + ii;
    if (fs->fieldName && (fs->types & INDEXFLD_T_FULLTEXT) && FieldSpec_IsIndexable(fs)) {
      ++n;
    }
  }
  return n;
}

/**
 * Memory-mode non-fulltext indexing: loop over indexable fields, calling
 * `IndexerBulkAdd` (writes inline) followed by `IndexerBulkApply` (in-memory
 * bookkeeping) per field. The apply runs as part of the same iteration so
 * that a later field's failure cannot orphan earlier fields' bookkeeping.
 *
 * On the first add failure, marks `ACTX_F_ERRORED` and bails. Earlier fields
 * stay fully applied; later fields are skipped entirely -- including their
 * appliers, so any pending relabel from `ii` onward is abandoned
 * instead of left stranded
 */
static void bulkIndexFields(RSAddDocumentCtx *aCtx, RedisSearchCtx *sctx, WriteLockYield *yield) {
  if (aCtx->stateFlags & ACTX_F_ERRORED) {
    revertPendingRelabels(aCtx, sctx->spec, 0);
    return;
  }

  const Document *doc = aCtx->doc;
  for (size_t ii = 0; ii < doc->numFields; ++ii) {
    const FieldSpec *fs = aCtx->fspecs + ii;
    FieldIndexerData *fdata = aCtx->fdatas + ii;
    if (fs->types == INDEXFLD_T_FULLTEXT || !FieldSpec_IsIndexable(fs) || fdata->isNull) {
      continue;
    }
    if (IndexerBulkAdd(aCtx, sctx, doc->fields + ii, fs, fdata, &aCtx->status) != 0) {
      IndexError_AddQueryError(&aCtx->spec->stats.indexError, &aCtx->status, doc->docKey);
      FieldSpec_AddQueryError(&aCtx->spec->fields[fs->index], &aCtx->status, doc->docKey);
      QueryError_ClearError(&aCtx->status);
      aCtx->stateFlags |= ACTX_F_ERRORED;
      revertPendingRelabels(aCtx, sctx->spec, ii);
      return;
    }
    IndexerBulkApply(aCtx, doc->fields + ii, fs, fdata);
    WriteLockYield_Account(yield, sctx->spec, 1);
  }
}

static void reopenCb(void *arg) {}

// Compute absent fields from the cached INDEXMISSING field indexes.
// Expiration handling stays in the RAM caller.
dict *Indexer_GetDocumentMissingFields(const IndexSpec *spec, const Document *doc) {
  if (!IndexSpec_HasIndexMissing(spec)) return NULL;

  // Set of INDEXMISSING fields, seeded from the spec and narrowed below to the
  // ones this document lacks. Keyed by field name so document fields can be
  // removed without knowing their index in the schema.
  dict *df_fields_dict = dictCreate(&dictTypeHeapHiddenStrings, NULL);
  array_foreach(spec->missing.fields, fieldIndex, {
    FieldSpec *fs = spec->fields + fieldIndex;
    dictAdd(df_fields_dict, (void*)fs->fieldName, fs);
  });

  // remove fields that are in the document
  for (uint32_t j = 0; j < doc->numFields; j++) {
    dictDelete(df_fields_dict, (void*)doc->fields[j].docFieldName);
  }

  return df_fields_dict;
}

// Adds missing and present-but-expiring fields to the RAM missing-docs indexes.
static void writeMissingFieldDocs(RSAddDocumentCtx *aCtx, RedisSearchCtx *sctx,
                                  struct FieldExpirationSlice sortedFieldWithExpiration) {
  IndexSpec *spec = sctx->spec;
  dict *df_fields_dict = Indexer_GetDocumentMissingFields(spec, aCtx->doc);
  if (!df_fields_dict) return;

  // add indexmissing fields that are in the document but are marked to be expired at some point
  for (size_t sortedIndex = 0; sortedIndex < sortedFieldWithExpiration.len; sortedIndex++) {
    const FieldExpiration* fe = &sortedFieldWithExpiration.ptr[sortedIndex];
    FieldSpec* fs = spec->fields + fe->index;
    if (!FieldSpec_IndexesMissing(fs)) {
      continue;
    }
    dictAdd(df_fields_dict, (void*)fs->fieldName, fs);
  }

  // go over all the potentially missing fields and index the document in the matching inverted index
  dictIterator* iter = dictGetIterator(df_fields_dict);
  for (dictEntry *entry = dictNext(iter); entry; entry = dictNext(iter)) {
    const FieldSpec *fs = dictGetVal(entry);
    InvertedIndex *iiMissingDocs = dictFetchValue(spec->missing.indexes, fs->fieldName);
    if (iiMissingDocs == NULL) {
      size_t index_size;
      iiMissingDocs = NewInvertedIndex(Index_DocIdsOnly, &index_size);
      aCtx->spec->stats.invertedSize += index_size;
      dictAdd(spec->missing.indexes, (void*)fs->fieldName, iiMissingDocs);
      // Complete any rehashing this insert started, else later reads on different
      // threads could end up mutating the dict simultaneously, corrupting it.
      //
      // Cheap because this dict contains just IndexSpec's INDEXMISSING fields.
      //
      // dictRehash migrates a bounded number of buckets per call and returns
      // non-zero while more remain, so loop until it reports done.
      while (dictRehash(spec->missing.indexes, 100)) {
      }
    }
    // Add docId to inverted index
    t_docId docId = aCtx->doc->docId;
    RSIndexResult rec = {.data.tag = RSResultData_Virtual, .docId = docId, .freq = 0,
                         .yieldedValues = YieldedValues_New()};
    AddRecordOutcome r = InvertedIndex_WriteEntryGeneric(iiMissingDocs, &rec);
    aCtx->spec->stats.invertedSize += r.mem_growth;
    IndexStats_BlockCountAdd(&aCtx->spec->stats, r.blocks_added);
  }
  dictReleaseIterator(iter);
  dictRelease(df_fields_dict);
}

// Index the doc in the existing docs inverted index
static void writeExistingDocs(RSAddDocumentCtx *aCtx, RedisSearchCtx *sctx) {
  if (!sctx->spec->rule || !sctx->spec->rule->index_all) {
    return;
  }
  if (!sctx->spec->existingDocs) {
    // Create the inverted index if it doesn't exist
    size_t index_size;
    aCtx->spec->existingDocs = NewInvertedIndex(Index_DocIdsOnly, &index_size);
    aCtx->spec->stats.invertedSize += index_size;
  }

  t_docId docId = aCtx->doc->docId;
  RSIndexResult rec = {.data.tag = RSResultData_Virtual, .docId = docId, .freq = 0,
                       .yieldedValues = YieldedValues_New()};
  AddRecordOutcome r = InvertedIndex_WriteEntryGeneric(sctx->spec->existingDocs, &rec);
  aCtx->spec->stats.invertedSize += r.mem_growth;
  IndexStats_BlockCountAdd(&aCtx->spec->stats, r.blocks_added);
}

/**
 * Memory-mode per-document pipeline. No commit fence and no deferred bookkeeping:
 * each field's write and its matching in-memory bookkeeping run as a single
 * atomic chunk (see `indexText` and `bulkIndexFields`). A later field's
 * failure cannot orphan an earlier field's writes.
 *
 * Doc-table scoring-stat deltas + GC are applied inline in `assignDocId`, so
 * there is no `applyDocTable` step here.
 */
static void indexDocumentMemory(RSAddDocumentCtx *aCtx, RedisSearchCtx *ctx) {
  IndexSpec *spec = ctx->spec;
  const t_docId docId = aCtx->doc->docId;
  WriteLockYield yield = {
      .enabled = docId && !aCtx->oldDocId && !(aCtx->stateFlags & ACTX_F_ERRORED) &&
                 aCtx->doc->numFields > FIELDS_PER_WRITE_LOCK_HOLD,
  };
  if (yield.enabled) {
    RS_LOG_ASSERT(!IndexSpec_GetPartiallyIndexedDocId(spec),
                  "indexing holds the GIL, so only one document is partially indexed");
    IndexSpec_SetPartiallyIndexedDocId(spec, docId);
  }

  if (aCtx->fwIdx && !(aCtx->stateFlags & ACTX_F_ERRORED)) {
    indexText(aCtx, ctx);
    WriteLockYield_Account(&yield, spec, numTextFields(aCtx));
  }
  bulkIndexFields(aCtx, ctx, &yield);
  writeExistingDocs(aCtx, ctx);
  // Read only now: the slice points into the doc table's expiration storage, which may move
  // while the write lock is released between fields. `assignDocId` already moved
  // `doc->fieldExpirations` there on success; on failure it stays on `doc` for `Document_Free`.
  struct FieldExpirationSlice fes = DocTable_GetFieldExpirations(&spec->docs, docId);
  writeMissingFieldDocs(aCtx, ctx, fes);

  if (yield.enabled) {
    IndexSpec_SetPartiallyIndexedDocId(spec, 0);
  }
}

/**
 * Per-document indexing entry point. Performs the shared prelude (doc-id
 * assignment, field-expiration setup) and dispatches to the
 * mode-specific pipeline.
 */
static void Indexer_Process(RSAddDocumentCtx *aCtx) {
  RedisSearchCtx ctx = *aCtx->sctx;

  RS_LOG_ASSERT(!(aCtx->stateFlags & ACTX_F_ERRORED), "document reached the indexer already errored");

  if (!ctx.spec) {
    QueryError_SetCode(&aCtx->status, QUERY_ERROR_CODE_NO_INDEX);
    aCtx->stateFlags |= ACTX_F_ERRORED;
    return;
  }

  assignDocId(aCtx, &ctx);

  if (SearchDisk_IsEnabled()) {
    DiskIndexer_IndexDocument(aCtx, &ctx);
  } else {
    indexDocumentMemory(aCtx, &ctx);
  }
}

int IndexDocument(RSAddDocumentCtx *aCtx) {
  Indexer_Process(aCtx);
  AddDocumentCtx_Finish(aCtx);
  return 0;
}

bool g_isLoading = false;

#define RDB_LOAD_THROTTLE_BACKOFF_US 1000

/**
 * Yield to Redis after a certain number of operations during indexing.
 * This helps keep Redis responsive during long indexing operations.
 * @param ctx The Redis context
 * @param numOps Tue number of operations to count in the counter before considering RSGlobalConfig.indexerYieldEveryOpsWhileLoading. These are related to the number of fields in the document
 * @param flags The flags to pass to RedisModule_Yield
 */
void IndexerYieldWhileLoading(RedisModuleCtx *ctx, unsigned int numOps, int flags) {
  static size_t opCounter = 0;

  if (!g_isLoading) {
    return;
  }

  // If server is loading, Yield to Redis if the number of operations is greater than the yieldEveryOps
  opCounter += numOps;
  if (opCounter >= RSGlobalConfig.indexerYieldEveryOpsWhileLoading) {
    opCounter = opCounter % RSGlobalConfig.indexerYieldEveryOpsWhileLoading;
    IncrementLoadYieldCounter(); // Track that we called yield
    unsigned int sleepMicros = GetIndexerSleepBeforeYieldMicros();
    if (sleepMicros > 0) {
      usleep(sleepMicros);
    }
    RedisModule_Yield(ctx, flags, NULL);
  }

  // If server is loading, Yield to Redis if Vector write is throttling.
  if (SearchDisk_IsEnabled() && !IS_SST_RDB_LOADING(ctx) &&
      workersThreadPool_NumThreads() > 0 && SearchDisk_IsVectorWriteThrottling()) {
    RedisModule_Log(ctx, "debug",
                    "RDB load: vector flat buffer full; backing off the rebuild");
    while (SearchDisk_IsVectorWriteThrottling()) {
      usleep(RDB_LOAD_THROTTLE_BACKOFF_US);
      RedisModule_Yield(ctx, flags, NULL);
    }
    RedisModule_Log(ctx, "debug", "RDB load: vector flat buffer throttle cleared; resuming");
  }
}
