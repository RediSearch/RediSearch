/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include <util/minmax_heap.h>
#include <limits.h>
#include <math.h>
#include <stdatomic.h>
#include <pthread.h>
#include <unistd.h>
#include <time.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <sys/param.h>

#include "aggregate/aggregate.h"
#include "types_ffi.h"
#include "query_term_ffi.h"
#include "value_ffi.h"
#include "result_processor.h"
#include "extension.h"
#include "ext/bm25_std.h"
#include "result_processor_ffi.h"
#include "sorting_vector_ffi.h"
#include "rlookup.h"
#include "rlookup_ffi.h"
#include "rmutil/rm_assert.h"
#include "util/timeout.h"
#include "query_memory.h"

#include "iterators_ffi.h"
#include "yielded_values_ffi.h"
#include "rs_wall_clock.h"
#include "util/references.h"
#include "hybrid/hybrid_scoring.h"
#include "hybrid/hybrid_search_result.h"
#include "config.h"
#include "module.h"
#include "search_disk.h"
#include "debug_commands.h"
#include "search_result.h"
#include "search_result_ffi.h"
#include "redisearch.h"
#include "reply.h"
#include "asm_state_machine.h"
#include "index_result_async_read.h"
#include "doc_table.h"
#include "doc_pages_ffi.h"
#include "document.h"
#include "hiredis/sds.h"
#include "buffer/buffer.h"
#include "index_result_rs.h"
#include "profile/profile.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "query_flags.h"
#include "rmalloc.h"
#include "rqe_core.h"
#include "score_explain.h"
#include "search_disk_types.h"
#include "search_result_rs.h"
#include "shard_window_ratio.h"
#include "slots_tracker_ffi.h"
#include "spec.h"
#include "util/dict/dict.h"
#include "util/dllist.h"

#ifdef ENABLE_ASSERT
static bool blockedClientTimedOut(void *arg) {
  const QueryRequestLimits *timeout = arg;
  return QueryRequestLimits_IsBlockedClientTimedOut(timeout);
}
#endif

// Timeout for async disk poll when iterator is at EOF (in milliseconds)
// When the iterator is exhausted, we wait for pending async reads to complete
#define ASYNC_POLL_TIMEOUT_AT_EOF_MS 1000

// Poll timeout when the pipeline is saturated (in milliseconds). Short because it
// only bounds an idle wait before looping back to re-check the query timeout.
#define ASYNC_POLL_TIMEOUT_SATURATED_MS 2

// How many docIds ahead of the current one the wildcard scan prefetches metadata. Far enough
// for the cache miss to finish before the doc is reached; measured on the asm sortby benchmarks.
#define WILDCARD_DMD_PREFETCH_DISTANCE 16

// The metadata size above which a wildcard scan prefetches: a core's L2 cache on current server
// CPUs. Smaller metadata stays in L2 across queries, so a prefetch has no miss to hide and only
// adds work to every row.
#define WILDCARD_DMD_PREFETCH_MIN_BYTES (2 * 1024 * 1024)

/*******************************************************************************************************************
 *  Base Result Processor - this processor is the topmost processor of every processing chain.
 *
 * It takes the raw index results from the index, and builds the search result to be sent
 * downstream.
 *******************************************************************************************************************/

/**
 * Release the spec read lock, suspending `it` first if the lock is really released: an iterator
 * whose lock stays held (never taken on disk, or suppressed by a hybrid scope) is not revalidated
 * before its next read, so it must stay active.
 */
static int UnlockSpec_and_ReturnRPResult(QueryIterator *it, RedisSearchCtx *sctx,
                                         int result_status) {
  RS_ASSERT(it != NULL);
  if (IndexSpec_UnlockWillRelease(sctx->spec)) {
    it->Suspend(it);
  }
  IndexSpec_Unlock(sctx->spec);
  return result_status;
}

// Which candidates of a RAM index the root may hand on as ID-only rows, decided as the pipeline is
// built (see `QITR_NoteProcessor`).
typedef enum {
  // No stage after the root has decided yet. Reads as `RootRows_Metadata`: the reply serializer,
  // which reads the metadata of every row it gets, is not a processor and never decides.
  RootRows_Undecided = 0,
  // Every candidate reads its metadata, as the root did before the page store.
  RootRows_Metadata,
  // A candidate the page store answers for leaves the root ID-only. The first stage that is not
  // transparent completes rows (`SearchResult_AdmitDocumentMetadata`) or discards them.
  RootRows_IdOnly,
} RootRows;

typedef struct {
  ResultProcessor base;
  QueryIterator *iterator;
  RedisSearchCtx *sctx;
  const RedisModuleSlotRangeArray *querySlots;  // Query slots info, may be used for filtering
  uint32_t keySpaceVersion;                     // version of the Keyspace slot ranges used for filtering
  // Prefetch the metadata of the docIds just ahead: set for a scan visiting every docId in
  // ascending order over a doc table too big to stay cached.
  bool prefetchDmd;
  bool failOnRevalidateAbort;
  // Whether reads take the pipeline's `minCompetitiveScore`: set when the root reports bounds.
  bool readsScoreThreshold;
  // The request's `search-_doc-table-hot-bypass`, taken on the main thread when the request was
  // created: without it `rows` stays `RootRows_Metadata`.
  bool hotBypass;
  RootRows rows;
  // The metadata view of a hot-only scorer between the root and the first stage that completes
  // rows, or NULL. The root writes the id and scalars of each ID-only row it hands on into it.
  RSDocumentMetadata *scorerView;
  // The page of the last candidate looked up in the page store. A loop-carried shortcut past the
  // store's directory, zeroed whenever the root takes the spec lock.
  DocPagesCurrentPage currentPage;
  // Rows handed on ID-only so far, and how many of them were already added to the process-wide
  // `hotBypassRows`. Plain fields: the root is used by one thread at a time.
  uint64_t idOnlyRows;
  uint64_t idOnlyRowsReported;

  // Async disk I/O state (only used when async disk I/O is enabled)
  IndexResultAsyncReadState async;
#ifdef ENABLE_ASSERT
  bool firstRead;  // Debug only: tracks if this is the first read for sync point testing
#endif
} RPQueryIterator;

// Rows every root has handed on ID-only, summed when a root reaches EOF or is freed. Observable
// through `FT.DEBUG HOT_BYPASS_ROWS`, so tests can tell the page store served a query.
static _Atomic uint64_t hotBypassRows;

#ifdef ENABLE_ASSERT
static _Atomic uint64_t textDrains;
static _Atomic uint64_t textSkipped;

uint64_t RPQueryIterator_DebugTextDrains(void) {
  return atomic_load_explicit(&textDrains, memory_order_relaxed);
}

uint64_t RPQueryIterator_DebugTextSkipped(void) {
  return atomic_load_explicit(&textSkipped, memory_order_relaxed);
}
#endif

uint64_t RPQueryIterator_HotBypassRows(void) {
  return atomic_load_explicit(&hotBypassRows, memory_order_relaxed);
}

static void reportIdOnlyRows(RPQueryIterator *self) {
  if (self->idOnlyRows != self->idOnlyRowsReported) {
    atomic_fetch_add_explicit(&hotBypassRows, self->idOnlyRows - self->idOnlyRowsReported,
                              memory_order_relaxed);
    self->idOnlyRowsReported = self->idOnlyRows;
  }
}

typedef struct {
  RPQueryIterator base;
  uint64_t deletedCandidatesDiscarded;
  uint64_t candidatesNotDiscarded;
} RPQueryIteratorProfiled;

// Next wrappers pass a constant isProfiled. Forced inlining lets optimized
// builds eliminate profiling checks and counters from ordinary queries.
static inline __attribute__((always_inline)) void recordCandidate(RPQueryIterator *self,
                                                                  bool deleted, bool isProfiled) {
  if (isProfiled) {
    RPQueryIteratorProfiled *profiled = (RPQueryIteratorProfiled *)self;
    if (deleted) {
      profiled->deletedCandidatesDiscarded++;
    } else {
      profiled->candidatesNotDiscarded++;
    }
  }
}

/**
 * How far below the threshold, relative to it, `CurrentMaxScore` may round. A composite's bound
 * is a float sum of its children's, which the iterator that kept a document may fold in another
 * order than `CurrentMaxScore` does, so the two can differ by a few ulps per child. This allows
 * thousands of them, while a real bound error is many orders of magnitude larger.
 */
#define SCORE_BOUND_ROUNDING 1e-12

/**
 * Advance `it`. `withThreshold` is a constant at every call site: without it this is the plain
 * `Read` the query has always made.
 *
 * With it, the threshold is `qctx->minCompetitiveScore`, read on every call because the score
 * sorter raises it between pulls; until it is positive there is none. Every candidate read with a
 * threshold is already competitive: `ReadWithThreshold` never yields a document whose
 * `CurrentMaxScore` is below it, so this only asserts it, up to rounding. Documents the iterators
 * skip are never seen here and are not counted in `totalResults`.
 */
static inline __attribute__((always_inline)) IteratorStatus
readCandidate(QueryIterator *it, bool withThreshold, const QueryProcessingCtx *qctx) {
  if (!withThreshold) {
    return it->Read(it);
  }
  // Also false for NaN.
  const double minCompetitiveScore = qctx->minCompetitiveScore;
  if (!(minCompetitiveScore > 0)) {
    return it->Read(it);
  }
  const IteratorStatus rc = it->ReadWithThreshold(it, minCompetitiveScore);
#ifdef ENABLE_ASSERT
  if (rc == ITERATOR_OK) {
    const double bound = it->CurrentMaxScore(it);
    if (!(bound >= minCompetitiveScore)) {
      RedisModule_Log(RSDummyContext, "warning",
                      "Doc %llu read under threshold %.17g (%a) has bound %.17g (%a)",
                      (unsigned long long)it->lastDocId, minCompetitiveScore, minCompetitiveScore,
                      bound, bound);
    }
    RS_ASSERT(bound >= minCompetitiveScore * (1 - SCORE_BOUND_ROUNDING));
  }
#endif
  // TODO(MOD-21193): once the metadata of a candidate is read, compare its exact score with the
  // threshold to count reads caused by bound quantization.
  return rc;
}

void QITR_SuspendRootIterator(QueryProcessingCtx *qctx) {
  if (!qctx->rootProc || qctx->rootProc->type != RP_INDEX) {
    return;
  }
  RPQueryIterator *root = (RPQueryIterator *)qctx->rootProc;
  // A disk spec may still hold the lock it was built under, but its iterators read through the
  // query view and are never revalidated, so suspending them would leave them unreadable.
  if (root->sctx->spec->diskSpec) {
    return;
  }
  // See `UnlockSpec_and_ReturnRPResult`.
  if (!IndexSpec_UnlockWillRelease(root->sctx->spec)) {
    return;
  }
  root->iterator->Suspend(root->iterator);
}

// Whether a candidate's slot must be checked against its metadata's key or cached slot (see
// `validateDmdSlot`): during trimming, and once the query's slot ranges changed.
static inline bool slotCheckNeedsMetadata(const RPQueryIterator *self) {
  return (isTrimming && RedisModule_ShardingGetKeySlot) ||
         (self->querySlots &&
          __atomic_load_n(&key_space_version, __ATOMIC_RELAXED) != self->keySpaceVersion);
}

// Write the id and scalars of the row the root hands on into a hot-only scorer's view.
static inline void fillScorerView(RSDocumentMetadata *view, t_docId id, const DocScalars *scalars) {
  view->id = id;
  view->score = scalars->score;
  view->docLen = scalars->doc_len;
  view->maxTermFreq = scalars->max_term_freq;
}

// Read RAM metadata for candidates whose visibility the page store alone cannot decide.
// The reference remains borrowed until a processor admits the row under this same lock.
static inline __attribute__((always_inline)) const RSDocumentMetadata *visibleRamMetadata(
    RPQueryIterator *self, t_docId id, bool isProfiled) {
  RedisSearchCtx *sctx = self->sctx;
  DocTable *docs = &sctx->spec->docs;
  const RSDocumentMetadata *dmd = DocTable_GetVisible(docs, id);
  // Expiration and visibility do not affect the profiled deletion count.
  recordCandidate(self, !dmd, isProfiled);
  if (!dmd || DocTable_IsDocExpired(docs, dmd, &sctx->currentTime) ||
      !SearchCtx_IsDocVisible(sctx, dmd->id)) {
    return NULL;
  }
  return dmd;
}

/****
 * getDocumentMetadata - get the document metadata for the current document from the iterator.
 * If the document is deleted or expired, return false.
 * If the document is not deleted or expired, return true.
 * If the document is not deleted or expired, and dmd is not NULL, set *dmd to the document
 * metadata. A disk document is a new allocation the caller owns one reference to; a RAM
 * document is borrowed under the spec read lock and carries no reference. A RAM document the
 * page store answers for sets *dmd to NULL: its row leaves the root ID-only.
 * @param spec The index spec
 * @param docs The document table
 * @param sctx The search context
 * @param it The query iterator
 * @param prefetchDmd Whether to prefetch the metadata of the docIds just ahead of `it`
 * @param dmd The document metadata pointer to set
 * @param self The owning query iterator processor
 * @param isProfiled Whether to record candidate counts for this query
 * @return true if the document is not deleted or expired, false otherwise.
 */
static inline __attribute__((always_inline)) bool getDocumentMetadata(
    IndexSpec *spec, DocTable *docs, RedisSearchCtx *sctx, const QueryIterator *it,
    bool prefetchDmd, const RSDocumentMetadata **dmd, RPQueryIterator *self, bool isProfiled) {
  if (spec->diskSpec) {
    RSDocumentMetadata *diskDmd = (RSDocumentMetadata *)rm_calloc(1, sizeof(RSDocumentMetadata));
    diskDmd->sortVector = RSSortingVector_Empty();
    diskDmd->ref_count = 1;
    // Start from checking the deleted-ids (in memory), then perform IO
    const bool deleted = SearchDisk_DocIdDeleted(spec->diskSpec, it->current->docId);
    recordCandidate(self, deleted, isProfiled);
    DiskReadFailureReason failureReason = DISK_READ_ERROR;
    const bool foundDocument =
        !deleted && SearchDisk_GetDocumentMetadata(spec->diskSpec, sctx, it->current->docId,
                                                   diskDmd, &sctx->currentTime, &failureReason);
    if (!foundDocument) {
      DMD_Return(diskDmd);
      return false;
    }
    *dmd = diskDmd;
  } else {
    // Only the disk path attaches metadata to an index result, and it has its own branch above.
    RS_LOG_ASSERT(!it->current->dmd, "a RAM index result carries no document metadata");
    if (!SearchCtx_IsDocVisible(sctx, it->lastDocId)) {
      return false;
    }
    // The page store has a row for each document in the table and nothing else, so it answers
    // whether a document is live. It does not know about pending slot deletions, slots or
    // deadlines: those candidates read their metadata below.
    if (self->rows == RootRows_IdOnly && !DocTable_HasPendingDeletions(docs) &&
        !slotCheckNeedsMetadata(self)) {
      DocScalars scalars;
      const bool live =
          DocPages_GetOnPage(docs->pages, &self->currentPage, it->lastDocId, &scalars);
      if (!live) {
        recordCandidate(self, true, isProfiled);
        return false;
      }
      if (scalars.expiration == DocExpiration_None) {
        recordCandidate(self, false, isProfiled);
        if (self->scorerView) {
          fillScorerView(self->scorerView, it->lastDocId, &scalars);
        }
        *dmd = NULL;
        return true;
      }
      // The deadline is in the metadata.
    }
    // In a wildcard scan the ids just ahead are the next rows. Prefetching their metadata
    // overlaps the cache misses of consecutive rows, which otherwise stall the scan one after
    // another.
    if (prefetchDmd) {
      DocTable_Prefetch(docs, it->lastDocId + WILDCARD_DMD_PREFETCH_DISTANCE);
    }
    *dmd = visibleRamMetadata(self, it->lastDocId, isProfiled);
    return *dmd != NULL;
  }
  return true;
}

/**
 * Refill the IndexResult queue from the iterator.
 * Fills up to current capacity, doesn't grow the queue.
 * Returns RS_RESULT_OK on success, RS_RESULT_STOPPED on timeout.
 */
static inline __attribute__((always_inline)) int refillQueueUsingIterator(RPQueryIterator *self,
                                                                          bool withThreshold,
                                                                          bool isProfiled) {
  QueryIterator *it = self->iterator;
  RedisSearchCtx *sctx = self->sctx;

  // Don't refill if iterator is done
  if (it->atEOF) {
    return RS_RESULT_OK;
  }

  // Fill the queue up to max capacity
  while (self->async.iteratorResultCount < self->async.queueSize && !it->atEOF) {
    if (QueryRequestLimits_IsTimedOut(sctx->limits)) {
      return RS_RESULT_STOPPED;
    }

    IteratorStatus rc = readCandidate(it, withThreshold, self->base.parent);
    if (rc == ITERATOR_EOF) {
      break;
    } else if (rc == ITERATOR_STOPPED) {
      return RS_RESULT_STOPPED;
    }

    // Skip deleted documents (in-memory check, no IO)
    t_docId docId = it->current->docId;
    const bool deleted = SearchDisk_DocIdDeleted(sctx->spec->diskSpec, docId);
    recordCandidate(self, deleted, isProfiled);
    if (deleted) {
      continue;
    }

    // Deep copy the IndexResult since iterator reuses the same pointer
    // The copy will be freed after the async read completes and result is consumed
    RSIndexResult *copy = IndexResult_DeepCopy(it->current);

    // Allocate a new node and add it to the list
    IndexResultNode *node = rm_calloc(1, sizeof(*node));
    node->result = copy;
    dllist_append(&self->async.iteratorResults, &node->node);
    self->async.iteratorResultCount++;
  }

  return RS_RESULT_OK;
}

/**
 * Release a candidate the root fetched but does not hand on. Disk metadata is a fresh allocation
 * the root owns; RAM metadata is borrowed and needs no release.
 */
static inline void rootReleaseCandidate(const IndexSpec *spec, const RSDocumentMetadata *dmd) {
  if (spec->diskSpec) {
    DMD_Return(dmd);
  }
}

/**
 * Validate DMD against sharding/slot filters.
 * Returns true if DMD is valid, false if it should be skipped.
 */
static bool validateDmdSlot(const RPQueryIterator *self, const RSDocumentMetadata *dmd) {
  // Defensive check: if keyPtr is NULL (allocation failure in disk API), skip this document
  if (!dmd->keyPtr) {
    return false;
  }

  // Check trimming (sharding migration)
  if (isTrimming && RedisModule_ShardingGetKeySlot) {
    RedisModuleString *key = RedisModule_CreateString(NULL, dmd->keyPtr, sdslen(dmd->keyPtr));
    int slot = RedisModule_ShardingGetKeySlot(key);
    RedisModule_FreeString(NULL, key);
    int firstSlot, lastSlot;
    RedisModule_ShardingGetSlotRange(&firstSlot, &lastSlot);
    if (firstSlot > slot || lastSlot < slot) {
      return false;
    }
  }

  // Check query slots (internal command filtering)
  if (self->querySlots && (__atomic_load_n(&key_space_version, __ATOMIC_RELAXED) != self->keySpaceVersion)) {
    // Disk DMDs do not carry the slot (see SearchDisk_GetDocumentMetadata), so hash their key.
    const uint16_t slot = self->sctx->spec->diskSpec ? RedisModule_ClusterKeySlotC(dmd->keyPtr, sdslen(dmd->keyPtr)) : dmd->slot;
    if (!SlotRangeArray_ContainsSlot(self->querySlots, slot)) {
      return false;
    }
  }

  return true;
}

/**
 * Set the search result data from a DMD and IndexResult. `owned` says the caller hands over one
 * reference to `dmd` (disk metadata); otherwise `dmd` is borrowed under the spec read lock.
 */
static void setSearchResult(ResultProcessor *base, SearchResult *res, RSIndexResult *indexResult,
                            const RSDocumentMetadata *dmd, bool owned) {
  RS_LOG_ASSERT(SearchResult_GetDocumentMetadata(res) == NULL, "SearchResult already has associated document metadata");
  base->parent->totalResults++;
  SearchResult_SetDocId(res, dmd->id);
  SearchResult_SetBorrowedIndexResult(res, indexResult);
  SearchResult_SetScore(res, 0);
  if (owned) {
    SearchResult_SetDocumentMetadata(res, dmd);
  } else {
    SearchResult_SetUnownedDocumentMetadata(res, dmd);
  }
  RLookupRow_SetSortingVector(SearchResult_GetRowDataMut(res), &dmd->sortVector);
}

// Account for a committed prefix of visible rows answered by the page store.
static inline void countIdOnlyRows(RPQueryIterator *root, uint32_t count) {
  root->base.parent->totalResults += count;
  root->idOnlyRows += count;
}

/**
 * Fill a row the page store answered for: its id and index result, and no metadata yet. The first
 * stage that keeps or completes the row fetches it (`SearchResult_AdmitDocumentMetadata`).
 */
static void setIdOnlySearchResult(SearchResult *res, RSIndexResult *indexResult, t_docId id) {
  RS_LOG_ASSERT(SearchResult_GetDocumentMetadata(res) == NULL,
                "SearchResult already has associated document metadata");
  SearchResult_SetDocId(res, id);
  SearchResult_SetBorrowedIndexResult(res, indexResult);
  SearchResult_SetScore(res, 0);
  SearchResult_SetIdOnlyDocumentMetadata(res);
}

/**
 * Fetch the metadata of an ID-only row and set its sorting vector, as `setSearchResult` does for
 * a row whose metadata the root read. The row came from the RAM root of `qctx` under the spec lock
 * this thread still holds, and the page store and the table change together under the write lock,
 * so the document is still visible.
 */
static void completeIdOnlyRow(SearchResult *res, const QueryProcessingCtx *qctx) {
  RS_LOG_ASSERT(qctx && qctx->rootProc && qctx->rootProc->type == RP_INDEX,
                "an ID-only row comes from an index root");
  RS_LOG_ASSERT(IndexSpec_ThreadHoldsLock(), "ID-only row completed without the spec lock");
  const RPQueryIterator *root = (const RPQueryIterator *)qctx->rootProc;
  const RSDocumentMetadata *dmd =
      DocTable_GetVisible(&root->sctx->spec->docs, SearchResult_GetDocId(res));
  RS_LOG_ASSERT(dmd, "a document the page store holds is visible in the document table");
  SearchResult_SetUnownedDocumentMetadata(res, dmd);
  RLookupRow_SetSortingVector(SearchResult_GetRowDataMut(res), &dmd->sortVector);
}

void SearchResult_AdmitDocumentMetadata(SearchResult *res, const QueryProcessingCtx *qctx) {
  if (SearchResult_DocumentMetadataIsIdOnly(res)) {
    completeIdOnlyRow(res, qctx);
  }
  if (!SearchResult_DocumentMetadataIsUnowned(res)) {
    return;
  }
  // The pointer is valid only while the spec read lock that produced the row is held.
  RS_LOG_ASSERT(IndexSpec_ThreadHoldsLock(), "document metadata admitted without the spec lock");
  SearchResult_AdmitUnownedDocumentMetadata(res);
}

/**
 * Every processor retaining a row across Next or unlock must call this first: it admits the row's
 * document metadata (see the ownership invariant in search_result.h).
 * Prepare a result's borrowed RSIndexResult before a buffering RP stores the
 * result across an iterator advance.
 *
 * The borrow points into the source iterator's `it->current` slot, which the
 * next Read() overwrites. Unless the pipeline has opted into skipping the copy
 * (`qctx.skipIndexResultDeepCopy`, set only after request flags and parsed
 * APPLY/FILTER expressions show that preserving the index result is not
 * required), promote the borrow to an owned deep copy. Otherwise drop the borrow
 * so the buffered result never retains a dangling pointer, without paying for
 * the copy.
 */
static inline void SearchResult_BufferIndexResult(ResultProcessor *rp, SearchResult *res) {
  // The row outlives the spec read lock, and its metadata was only borrowed under it, or not read
  // yet: take the reference the row keeps from here on.
  SearchResult_AdmitDocumentMetadata(res, rp->parent);
  if (rp->parent->skipIndexResultDeepCopy) {
    SearchResult_SetBorrowedIndexResult(res, NULL);
  } else {
    SearchResult_DeepCopyAndOwnIndexResult(res);
  }
}

/*
 * The timeout policy a buffering processor applies when its upstream stops (RS_RESULT_STOPPED).
 * A stop for memory pressure follows ON_OOM instead of ON_TIMEOUT: FAIL returns the stop, RETURN
 * hands the buffered rows downstream right away under every timeout policy, since no timeout
 * callback waits to drain them. The stage that replies maps the stop to the ON_OOM outcome.
 */
static RSTimeoutPolicy RP_StopPolicy(const ResultProcessor *rp) {
  const QueryProcessingCtx *qctx = rp->parent;
  // A blocked-client timeout's callback owns the reply and waits for this worker, so it wins over
  // an earlier OOM stop, as in AggregateResults.
  if (qctx->limits && QueryRequestLimits_IsMemoryStopped(qctx->limits) &&
      !QueryRequestLimits_IsBlockedClientTimedOut(qctx->limits)) {
    return qctx->oomPolicy == OomPolicy_Fail ? TimeoutPolicy_Fail : TimeoutPolicy_Return;
  }
  return qctx->timeoutPolicy;
}

// Records that a buffering processor keeps its rows past a memory stop, for the reply's warning.
static void RP_HoldStop(const ResultProcessor *rp) {
  if (rp->parent->limits && QueryRequestLimits_IsMemoryStopped(rp->parent->limits)) {
    // A subquery stage runs on a depleter thread while the tail may read the flag.
    RS_AtomicBoolStoreRelaxed(&rp->parent->oomCut, true);
  }
}

bool RP_FillShouldStop(ResultProcessor *rp) {
  if (!rp->parent->limits || !QueryMemory_Checkpoint(rp->parent->limits)) {
    return false;
  }
  RP_EndRowSourceOnStop(rp->parent);
  return RP_StopPolicy(rp) != TimeoutPolicy_Return;
}

bool RP_FillShouldCut(ResultProcessor *rp) {
  const QueryRequestLimits *limits = rp->parent->limits;
  // The stop lasts the whole request, so one already requested belongs to an upstream stage that
  // holds rows past it.
  const bool heldUpstream = limits && QueryRequestLimits_IsMemoryStopped(limits);
  if (RP_FillShouldStop(rp)) {
    return true;
  }
  // The checkpoint's stop under RETURN is on a stage that holds no rows upstream of it unless
  // one was already stopped, so a fresh stop here is this processor's own.
  return !heldUpstream && limits && QueryRequestLimits_IsMemoryStopped(limits);
}

typedef enum {
  REVALIDATE_CONTINUE,         // Proceed with a normal read
  REVALIDATE_VALIDATE_CURRENT, // The iterator moved: use its current result before reading again
  REVALIDATE_TIMEDOUT,         // The deadline expired mid-revalidation: report a timeout
  REVALIDATE_ABORTED,          // The index changed under the iterator: it now reads as exhausted
} RevalidateOutcome;

/**
 * Handle initial spec lock and iterator revalidation.
 *
 * On VALIDATE_ABORTED and VALIDATE_TIMEOUT alike the iterator is unusable and gets replaced by an
 * empty one, so the pipeline stays safe if it reads again. The two part ways in what the caller
 * reports: an abort lets the query end as if the index were exhausted, while a timeout means the
 * results are partial and must be returned as `RS_RESULT_STOPPED`.
 *
 * * For disk indexes, we skip the lock acquisition because:
 * 1. All in-memory structure accesses (terms Trie, suffix Trie, stats) happen
 *    during QAST_Iterate() which already runs under the read-lock.
 * 2. Disk iterators read through the storage layer's per-query view, which keeps
 *    disk reads consistent without holding the lock.
 * 3. This avoids blocking the main thread during disk IO operations.
 */
static RevalidateOutcome handleSpecLockAndRevalidate(RPQueryIterator *self) {
  RedisSearchCtx *sctx = self->sctx;

  // For disk indexes, return immediately, since we don't need to acquire the
  // lock, nor to revalidate the iterators.
  if (sctx->spec->diskSpec) {
    return REVALIDATE_CONTINUE;
  }

  QueryIterator *it = self->iterator;

  // This thread has held the lock since the iterators were built or last
  // revalidated, so neither acquisition nor revalidation is needed.
  if (IndexSpec_IsLocked(sctx->spec)) {
    return REVALIDATE_CONTINUE;
  }

  IndexSpec_LockRead(sctx->spec);
  // Writers may have changed or replaced the page store since this root last held the lock.
  self->currentPage = (DocPagesCurrentPage){0};

  ValidateStatus rc = it->Revalidate(it, sctx->spec);

  if (rc == VALIDATE_ABORTED || rc == VALIDATE_TIMEOUT) {
    self->iterator->Free(self->iterator);
    self->iterator = NewEmptyIterator();
    return rc == VALIDATE_TIMEOUT ? REVALIDATE_TIMEDOUT : REVALIDATE_ABORTED;
  } else if (rc == VALIDATE_MOVED && !it->atEOF) {
    return REVALIDATE_VALIDATE_CURRENT;
  }

  return REVALIDATE_CONTINUE;
}

// Synchronize once after any revalidation and before either kind of read.
static inline void beforeFirstRead(RPQueryIterator *self) {
#ifdef ENABLE_ASSERT
  if (self->firstRead) {
    self->firstRead = false;
    // RETURN_STRICT can interrupt a parked worker through the blocked-client flag.
    SyncPoint_WaitUntil(SYNC_POINT_BEFORE_FIRST_READ, blockedClientTimedOut, self->sctx->limits);
  }
#endif
}

/* Next implementation for sync disk and regular (in-memory) flow */
static inline __attribute__((always_inline)) int rpQueryItNextImpl(ResultProcessor *base,
                                                                   SearchResult *res,
                                                                   bool withThreshold,
                                                                   bool isProfiled) {
  RPQueryIterator *self = (RPQueryIterator *)base;
  QueryIterator *it = self->iterator;
  RedisSearchCtx *sctx = self->sctx;
  IndexSpec *spec = sctx->spec;
  const RSDocumentMetadata *dmd;
  // Handle spec lock and revalidation
  RevalidateOutcome revalidateOutcome = handleSpecLockAndRevalidate(self);
  if (revalidateOutcome == REVALIDATE_TIMEDOUT) {
    // A timed-out revalidation replaced (and freed) the iterator `it` still points to.
    return UnlockSpec_and_ReturnRPResult(self->iterator, sctx, RS_RESULT_STOPPED);
  }
  if (revalidateOutcome == REVALIDATE_ABORTED && self->failOnRevalidateAbort) {
    QueryError_SetWithoutUserDataFmt(base->parent->err, QUERY_ERROR_CODE_SAFE_DEPLETER_FAILURE,
                                     "Index changed before the query started; retry");
    return UnlockSpec_and_ReturnRPResult(self->iterator, sctx, RS_RESULT_ERROR);
  }
  bool needToValidateCurrent = (revalidateOutcome == REVALIDATE_VALIDATE_CURRENT);

  // Always update it after revalidation as iterator may have been replaced
  it = self->iterator;

  beforeFirstRead(self);

  while (1) {
    if (QueryRequestLimits_IsTimedOut(sctx->limits)) {
      return UnlockSpec_and_ReturnRPResult(it, sctx, RS_RESULT_STOPPED);
    }

    if (!needToValidateCurrent) {
      IteratorStatus rc = readCandidate(it, withThreshold, base->parent);
      switch (rc) {
        case ITERATOR_EOF:
          reportIdOnlyRows(self);
          return UnlockSpec_and_ReturnRPResult(it, sctx, RS_RESULT_EOF);
        case ITERATOR_STOPPED:
          return UnlockSpec_and_ReturnRPResult(it, sctx, RS_RESULT_STOPPED);
        default:
          RS_ASSERT(rc == ITERATOR_OK);
      }
    }

    // validate current result only once
    needToValidateCurrent = false;

    // Get document metadata (either from disk or in-memory DocTable)
    if (!getDocumentMetadata(spec, &spec->docs, sctx, it, self->prefetchDmd, &dmd, self,
                             isProfiled)) {
      continue;
    }

    if (!dmd) {
      countIdOnlyRows(self, 1);
      setIdOnlySearchResult(res, it->current, it->lastDocId);
      return RS_RESULT_OK;
    }

    if (!validateDmdSlot(self, dmd)) {
      rootReleaseCandidate(spec, dmd);
      continue;
    }

    setSearchResult(base, res, it->current, dmd, /*owned=*/spec->diskSpec != NULL);
    return RS_RESULT_OK;
  }
}

/* Next implementation for async disk flow with two-level buffering */
static inline __attribute__((always_inline)) int rpQueryItNextAsyncDiskImpl(ResultProcessor *base,
                                                                            SearchResult *res,
                                                                            bool withThreshold,
                                                                            bool isProfiled) {
  RPQueryIterator *self = (RPQueryIterator *)base;
  QueryIterator *it = self->iterator;
  RedisSearchCtx *sctx = self->sctx;

  // Handle spec lock and revalidation.
  // Neither outcome is reachable today: this processor is only installed for disk specs, and those
  // return before revalidating at all. A moved iterator would need no special handling here anyway,
  // but the timeout is answered defensively, so that a disk spec which one day does revalidate
  // reports the timeout instead of reading past it as end-of-results.
  if (handleSpecLockAndRevalidate(self) == REVALIDATE_TIMEDOUT) {
    // A timed-out revalidation replaced (and freed) the iterator `it` still points to.
    return UnlockSpec_and_ReturnRPResult(self->iterator, sctx, RS_RESULT_STOPPED);
  }

  // Always update it after revalidation as iterator may have been replaced
  it = self->iterator;

  beforeFirstRead(self);

  while (1) {
    if (QueryRequestLimits_IsTimedOut(sctx->limits)) {
      return UnlockSpec_and_ReturnRPResult(it, sctx, RS_RESULT_STOPPED);
    }

    // Free the previous deep-copied IndexResult if any
    // (it was consumed by the parent result processor in the previous call)
    if (self->async.lastReturnedIndexResult) {
      IndexResult_Free(self->async.lastReturnedIndexResult);
      self->async.lastReturnedIndexResult = NULL;
    }

    // Step 1: Refill the IndexResult queue if needed (cheap iterator reads)
    int refillResult = refillQueueUsingIterator(self, withThreshold, isProfiled);
    if (refillResult == RS_RESULT_STOPPED) {
      return UnlockSpec_and_ReturnRPResult(it, sctx, RS_RESULT_STOPPED);
    }

    // Step 1b: Submit any queued results to async pool (keep pipeline full)
    const uint16_t submitted = IndexResultAsyncRead_RefillPool(&self->async);

    // Step 2: Try to serve a ready result if we have one
    RSIndexResult *indexResult = IndexResultAsyncRead_PopReadyResult(&self->async);
    if (indexResult) {
      RS_ASSERT(indexResult->dmd);  // DMD should be populated

      if (!validateDmdSlot(self, indexResult->dmd)) {
        DMD_Return(indexResult->dmd);
        // Free the deep-copied IndexResult since we're not using it
        IndexResult_Free(indexResult);
        continue;
      }
      setSearchResult(base, res, indexResult, indexResult->dmd, /*owned=*/true);
      // Track this IndexResult so we can free it on the next call
      self->async.lastReturnedIndexResult = indexResult;
      return RS_RESULT_OK;
    }

    // Step 3: No ready results - poll for more
    int index_poll_timeout_ms = 0;
    if (it->atEOF) {
      index_poll_timeout_ms = ASYNC_POLL_TIMEOUT_AT_EOF_MS;
    } else if (submitted == 0 && !DLLIST_IS_EMPTY(&self->async.pendingResults)) {
      // Pool saturated: nothing left to submit, so a non-blocking poll would spin
      // until a completion lands instead of making progress.
      index_poll_timeout_ms = ASYNC_POLL_TIMEOUT_SATURATED_MS;
    }
    const size_t pendingCount = IndexResultAsyncRead_Poll(
        &self->async, index_poll_timeout_ms, &sctx->currentTime);

    // The loop-head check amortizes clock samples across iterations,
    // which is too coarse once an iteration can sleep. Re-check unthrottled after a
    // blocking poll.
    if (index_poll_timeout_ms > 0 && QueryRequestLimits_IsTimedOutExact(sctx->limits)) {
      return UnlockSpec_and_ReturnRPResult(it, sctx, RS_RESULT_STOPPED);
    }

    // Step 4: Check if we're completely done
    if (IndexResultAsyncRead_IsIterationComplete(&self->async, it->atEOF, pendingCount)) {
      return UnlockSpec_and_ReturnRPResult(it, sctx, RS_RESULT_EOF);
    }

    // Loop back to serve results (I/O for next batch is already running)
  }
}

static int rpQueryItNext(ResultProcessor *base, SearchResult *res) {
  return rpQueryItNextImpl(base, res, false, false);
}

static int rpQueryItNextProfiled(ResultProcessor *base, SearchResult *res) {
  return rpQueryItNextImpl(base, res, false, true);
}

static int rpQueryItNextAsyncDisk(ResultProcessor *base, SearchResult *res) {
  return rpQueryItNextAsyncDiskImpl(base, res, false, false);
}

static int rpQueryItNextAsyncDiskProfiled(ResultProcessor *base, SearchResult *res) {
  return rpQueryItNextAsyncDiskImpl(base, res, false, true);
}

static int rpQueryItNextWithThreshold(ResultProcessor *base, SearchResult *res) {
  return rpQueryItNextImpl(base, res, true, false);
}

static int rpQueryItNextWithThresholdProfiled(ResultProcessor *base, SearchResult *res) {
  return rpQueryItNextImpl(base, res, true, true);
}

static int rpQueryItNextAsyncDiskWithThreshold(ResultProcessor *base, SearchResult *res) {
  return rpQueryItNextAsyncDiskImpl(base, res, true, false);
}

static int rpQueryItNextAsyncDiskWithThresholdProfiled(ResultProcessor *base, SearchResult *res) {
  return rpQueryItNextAsyncDiskImpl(base, res, true, true);
}

static void rpQueryItFree(ResultProcessor *iter) {
  RPQueryIterator *self = (RPQueryIterator *)iter;
  reportIdOnlyRows(self);
  self->iterator->Free(self->iterator);
  rm_free((void *)self->querySlots);

  // Free async disk I/O state
  IndexResultAsyncRead_Free(&self->async);

  rm_free(iter);
}

ResultProcessor *RPQueryIterator_New(QueryIterator *root,
                                     const RedisModuleSlotRangeArray *querySlots,
                                     uint32_t keySpaceVersion, RedisSearchCtx *sctx,
                                     bool isProfiled, bool denseAscendingScan,
                                     bool failOnRevalidateAbort) {
  RS_ASSERT(root != NULL);
  RS_ASSERT(sctx && sctx->limits);
  RPQueryIterator *ret = rm_calloc(1, isProfiled ? sizeof(RPQueryIteratorProfiled) : sizeof(*ret));
  ret->iterator = root;
  ret->querySlots = querySlots;
  ret->keySpaceVersion = keySpaceVersion;
  ret->failOnRevalidateAbort = failOnRevalidateAbort;
  // Other iterators skip ids, so the ids just ahead are not their next rows. Decided once: a
  // cursor keeps the choice while the table grows or shrinks between reads.
  ret->prefetchDmd = denseAscendingScan && !sctx->spec->diskSpec &&
                     sctx->spec->docs.size * sizeof(RSDocumentMetadata) >
                         WILDCARD_DMD_PREFETCH_MIN_BYTES;
  ret->base.Free = rpQueryItFree;
  ret->sctx = sctx;
  ret->base.type = RP_INDEX;
#ifdef ENABLE_ASSERT
  ret->firstRead = true;
#endif

  // Read both sizes once per query so the pool and queue sizes stay paired.
  const uint16_t asyncPoolSize = (uint16_t)RSGlobalConfig.diskAsyncReadPoolSize;
  const uint16_t asyncQueueFactor = (uint16_t)RSGlobalConfig.diskAsyncReadQueueFactor;
  RS_ASSERT(asyncQueueFactor >= 1);
  const uint16_t asyncQueueSize = asyncPoolSize * asyncQueueFactor;

  // Initialize async read state
  IndexResultAsyncRead_Init(&ret->async, asyncPoolSize, asyncQueueSize);

  // A threshold only helps a tree that can bound its candidates. `ReportsScoreBounds` is fixed
  // once the tree is built, so decide here rather than walking the tree on every pull; without
  // bounds, reads never look at `minCompetitiveScore`. The one later root swap, to an empty
  // iterator on a revalidate abort, is harmless on the threshold path: it reads plainly.
  ret->readsScoreThreshold = root->ReportsScoreBounds(root);
  if (ret->readsScoreThreshold) {
    ret->base.Next = isProfiled ? rpQueryItNextWithThresholdProfiled : rpQueryItNextWithThreshold;
  } else {
    ret->base.Next = isProfiled ? rpQueryItNextProfiled : rpQueryItNext;
  }
  return &ret->base;
}

void RPQueryIterator_ConfigureAsyncIO(ResultProcessor *rp) {
  RS_ASSERT(rp->type == RP_INDEX && rp->parent);
  RPQueryIterator *self = (RPQueryIterator *)rp;
  RS_ASSERT(!self->async.asyncPool);
  RedisSearchCtx *sctx = self->sctx;
  if (!sctx->spec->diskSpec || !SearchDisk_IsAsyncIOSupported() ||
      !SearchDisk_GetAsyncIOEnabled()) {
    return;
  }

  RedisSearchDiskAsyncReadPool pool = SearchDisk_CreateAsyncReadPool(
      sctx->spec->diskSpec, sctx, self->async.poolSize, rp->parent->isProfile);
  if (pool) {
    IndexResultAsyncRead_SetupAsyncPool(&self->async, pool);
    if (self->readsScoreThreshold) {
      rp->Next = rp->parent->isProfile ? rpQueryItNextAsyncDiskWithThresholdProfiled
                                       : rpQueryItNextAsyncDiskWithThreshold;
    } else {
      rp->Next = rp->parent->isProfile ? rpQueryItNextAsyncDiskProfiled : rpQueryItNextAsyncDisk;
    }
  }
}

bool RPQueryIterator_GetAsyncWaitTime(ResultProcessor *rp, uint64_t *out_ns) {
  RS_ASSERT(rp->type == RP_INDEX && rp->parent && rp->parent->isProfile);
  RPQueryIterator *self = (RPQueryIterator *)rp;
  if (!self->async.asyncPool) return false;
  *out_ns = SearchDisk_AsyncReadPool_GetAsyncWaitTime(self->async.asyncPool);
  return true;
}

void RPQueryIterator_GetCandidateCounts(ResultProcessor *rp, uint64_t *discarded,
                                        uint64_t *notDiscarded) {
  RS_ASSERT(rp->type == RP_INDEX && rp->parent && rp->parent->isProfile);
  const RPQueryIteratorProfiled *self = (RPQueryIteratorProfiled *)rp;
  *discarded = self->deletedCandidatesDiscarded;
  *notDiscarded = self->candidatesNotDiscarded;
}

static int rpQueryItNext_Stopped(ResultProcessor *base, SearchResult *res) {
  (void)res;
  RPQueryIterator *self = (RPQueryIterator *)base;
  return UnlockSpec_and_ReturnRPResult(self->iterator, self->sctx, RS_RESULT_STOPPED);
}

void RP_EndRowSourceOnStop(QueryProcessingCtx *qctx) {
  ResultProcessor *root = qctx->rootProc;
  if (!root || root->type != RP_INDEX || root->Next == rpQueryItNext_Stopped) {
    return;
  }
  root->Next = rpQueryItNext_Stopped;
}

QueryIterator *QITR_GetRootFilter(QueryProcessingCtx *it) {
  /* On coordinator, the root result processor will be a network result processor and we should ignore it */
  if (it->rootProc && it->rootProc->type == RP_INDEX) {
    return ((RPQueryIterator *)it->rootProc)->iterator;
  }
  return NULL;
}

void RPQueryIterator_SetHotBypass(ResultProcessor *rp, bool enabled) {
  RS_ASSERT(rp->type == RP_INDEX && rp->Free == rpQueryItFree);
  RPQueryIterator *self = (RPQueryIterator *)rp;
  self->hotBypass = enabled && !self->sctx->spec->diskSpec;
}

void QITR_PushRP(QueryProcessingCtx *it, ResultProcessor *rp) {
  rp->parent = it;
  QITR_NoteProcessor(it, rp);
  if (!it->rootProc) {
    it->endProc = it->rootProc = rp;
    rp->upstream = NULL;
    return;
  }
  rp->upstream = it->endProc;
  it->endProc = rp;
}

void QITR_FreeChain(QueryProcessingCtx *qitr) {
  ResultProcessor *rp = qitr->endProc;
  while (rp) {
    ResultProcessor *next = rp->upstream;
    rp->Free(rp);
    rp = next;
  }
}

/*******************************************************************************************************************
 *  Scoring Processor
 *
 * It takes results from upstream, and using a scoring function applies the score to each one.
 *
 * It may not be invoked if we are working in SORTBY mode (or later on in aggregations)
 *******************************************************************************************************************/

typedef struct {
  ResultProcessor base;
  RSScoringFunction scorer;
  RSFreeFunction scorerFree;
  ScoringFunctionArgs scorerCtx;
  const RLookupKey *scoreKey;
  // The scorer reads only the id, score, docLen and maxTermFreq of its metadata.
  bool hotOnly;
  // What a hot-only scorer reads for an ID-only row: the root writes those four fields for each
  // such row it hands on (see `QITR_NoteProcessor`). The other fields are never read.
  RSDocumentMetadata hotView;
} RPScorer;

static int rpscoreNext(ResultProcessor *base, SearchResult *res) {
  int rc;
  RPScorer *self = (RPScorer *)base;

  do {
    rc = base->upstream->Next(base->upstream, res);
    if (rc != RS_RESULT_OK) {
      return rc;
    }

    const RSDocumentMetadata *dmd;
    if (SearchResult_DocumentMetadataIsIdOnly(res)) {
      // Only transparent stages separate this scorer from the root, so the view holds this row.
      RS_LOG_ASSERT(self->hotOnly && self->hotView.id == SearchResult_GetDocId(res),
                    "an ID-only row reaches a scorer through its view");
      dmd = &self->hotView;
    } else {
      dmd = SearchResult_GetDocumentMetadata(res);
    }
    // Apply the scoring function
    SearchResult_SetScore(res, self->scorer(&self->scorerCtx, SearchResult_GetIndexResult(res), dmd,
                                            base->parent->minScore));
    if (self->scorerCtx.scrExp) {
      SearchResult_SetScoreExplain(res, (RSScoreExplain *)self->scorerCtx.scrExp);
      self->scorerCtx.scrExp = rm_calloc(1, sizeof(RSScoreExplain));
    }
    // If we got the special score RS_SCORE_FILTEROUT - disregard the result and decrease the total
    // number of results (it's been increased by the upstream processor)
    if (SearchResult_GetScore(res) == RS_SCORE_FILTEROUT) {
      base->parent->totalResults--;
      SearchResult_Clear(res);
      // continue and loop to the next result, since this is excluded by the
      // scorer.
      continue;
    }
    if (self->scoreKey) {
      RLookup_WriteOwnKey(self->scoreKey, SearchResult_GetRowDataMut(res), RSValue_NewNumber(SearchResult_GetScore(res)));
    }

    break;
  } while (1);

  return rc;
}

/* Free impl. for scorer - frees up the scorer privdata if needed */
static void rpscoreFree(ResultProcessor *rp) {
  RPScorer *self = (RPScorer *)rp;
  if (self->scorerFree) {
    self->scorerFree(self->scorerCtx.extdata);
  }
  rm_free(self->scorerCtx.scrExp);
  self->scorerCtx.scrExp = NULL;
  rm_free(self);
}

/* Create a new scorer by name. If the name is not found in the scorer registry, we use the default
 * scorer */
ResultProcessor *RPScorer_New(const ExtScoringFunctionCtx *funcs,
                              const ScoringFunctionArgs *fnargs,
                              const RLookupKey *rlk) {
  RPScorer *ret = rm_calloc(1, sizeof(*ret));
  ret->scorer = funcs->sf;
  ret->hotOnly = funcs->hotOnly;
#ifdef ENABLE_ASSERT
  // A hot-only scorer that reads another field of its view gets garbage, and faults on a pointer.
  memset(&ret->hotView, 0xA5, sizeof(ret->hotView));
#endif
  ret->scorerFree = funcs->ff;
  ret->scorerCtx = *fnargs;
  ret->scoreKey = rlk;
  ret->base.Next = rpscoreNext;
  ret->base.Free = rpscoreFree;
  ret->base.type = RP_SCORER;
  return &ret->base;
}

/*******************************************************************************************************************
 *  Yielded Values Loader Result Processor
 *
 * It takes results from upstream (should be Index iterator or close; before any RP that need these field),
 * and writes the values their iterators yielded into the row, under each value's key. A TAG
 * clause's value is its reader's query term instead, read off the hit tree: see
 * `RSQueryTerm::yield_target`.
 *******************************************************************************************************************/

// The values a TAG clause loads, one per tag reader it tried to open, indexed by
// `YieldTarget::tag_term_value_idx`. Sized once, when the loader is built, by the clause's
// `YieldRequest.numTagReaders` (the iterator tree, so every reader, is built before the pipeline);
// each value is built the first time a row carries that reader's term and shared by every later
// row, so the copies are bounded by the clause's readers, not by the rows.
typedef struct {
  RSValue **values;
  size_t len;
} TagTermValues;

typedef struct {
  ResultProcessor base;
  // The key of every yield request's value, by yield request index.
  const RLookupKey **keys;
  // Scratch for the marked terms of the current row, by yield request index; cleared every row.
  const RSQueryTerm **rowTerms;
  // The values of each TAG clause's terms, by yield request index.
  TagTermValues *tagTermValues;
  // The number of the query's yield requests, every one counted (NUMERIC `$yield_value_as` and
  // vector distances included); the entries of those that are not TAG clauses stay empty in `rowTerms`
  // and `tagTermValues`. 0 when no TAG clause loads its value.
  size_t numYielded;
} RPYieldedValuesLoader;

/* The value of `term`, which carries a yield target, built on first use; NULL when its index is
 * out of the clause's range, which only a reader breaking the yield-target contract produces. */
static RSValue *TagTermValues_Get(TagTermValues *tagTermValues, const RSQueryTerm *term) {
  const int tagTermValueIdx = QueryTerm_GetYieldTagTermValueIdx(term);
  if (tagTermValueIdx < 0 || (size_t)tagTermValueIdx >= tagTermValues->len) {
    RS_LOG_ASSERT(0, "a tag term value index is below its clause's reader count");
    return NULL;
  }
  const size_t idx = (size_t)tagTermValueIdx;
  if (!tagTermValues->values[idx]) {
    size_t len;
    const char *str = QueryTerm_GetStrAndLen(term, &len);
    tagTermValues->values[idx] = RSValue_NewCopiedString(str, len);
  } else {
#ifdef ENABLE_ASSERT
    // A reader that breaks the yield-target contract (e.g. a disk iterator giving every term the
    // same index) would silently load another reader's tag.
    size_t len, cachedLen;
    const char *str = QueryTerm_GetStrAndLen(term, &len);
    const char *cached = RSValue_StringPtrLen(tagTermValues->values[idx], &cachedLen);
    RS_LOG_ASSERT(cachedLen == len && !memcmp(cached, str, len),
                  "a yield target names one tag for the whole query");
#endif
  }
  return tagTermValues->values[idx];
}

static int rpYieldedValuesLoaderNext(ResultProcessor *base, SearchResult *res) {
  int rc;

  rc = base->upstream->Next(base->upstream, res);
  if (rc != RS_RESULT_OK) {
    return rc;
  }

  YieldedValuesSlice slice =
      YieldedValues_AsSlice(&SearchResult_GetIndexResult(res)->yieldedValues);
  for (size_t i = 0; i < slice.len; i++) {
    RLookup_WriteOwnKey(slice.data[i].key, SearchResult_GetRowDataMut(res), RSValue_NewNumber(slice.data[i].value));
  }

  RPYieldedValuesLoader *self = (RPYieldedValuesLoader *)base;
  if (self->numYielded) {
    memset(self->rowTerms, 0, self->numYielded * sizeof(*self->rowTerms));
    IndexResult_CollectLoadedTerms(SearchResult_GetIndexResult(res), self->rowTerms,
                                   self->numYielded);
    for (size_t i = 0; i < self->numYielded; i++) {
      if (!self->rowTerms[i]) {
        continue;
      }
      RSValue *value = TagTermValues_Get(&self->tagTermValues[i], self->rowTerms[i]);
      if (!value) {
        continue;
      }
      // The row takes the reference it is given; the loader keeps its own.
      RLookup_WriteOwnKey(self->keys[i], SearchResult_GetRowDataMut(res), RSValue_IncrRef(value));
    }
  }

  return rc;
}

/* Free implementation for RPYieldedValuesLoader */
static void rpYieldedValuesLoaderFree(ResultProcessor *rp) {
  RPYieldedValuesLoader *self = (RPYieldedValuesLoader *)rp;
  for (size_t i = 0; i < self->numYielded; i++) {
    for (size_t j = 0; j < self->tagTermValues[i].len; j++) {
      if (self->tagTermValues[i].values[j]) {
        RSValue_DecrRef(self->tagTermValues[i].values[j]);
      }
    }
    rm_free(self->tagTermValues[i].values);
  }
  rm_free(self->keys);
  rm_free(self->rowTerms);
  rm_free(self->tagTermValues);
  rm_free(self);
}

ResultProcessor *RPYieldedValuesLoader_New(const RLookupKey **keys, const uint32_t *numTagReaders,
                                           size_t numYielded) {
  RPYieldedValuesLoader *ret = rm_calloc(1, sizeof(*ret));
  if (numYielded) {
    ret->keys = rm_malloc(numYielded * sizeof(*keys));
    memcpy(ret->keys, keys, numYielded * sizeof(*keys));
    ret->rowTerms = rm_calloc(numYielded, sizeof(*ret->rowTerms));
    ret->tagTermValues = rm_calloc(numYielded, sizeof(*ret->tagTermValues));
    for (size_t i = 0; i < numYielded; i++) {
      if (numTagReaders[i]) {
        ret->tagTermValues[i].values = rm_calloc(numTagReaders[i], sizeof(RSValue *));
        ret->tagTermValues[i].len = numTagReaders[i];
      }
    }
    ret->numYielded = numYielded;
  }
  ret->base.Next = rpYieldedValuesLoaderNext;
  ret->base.Free = rpYieldedValuesLoaderFree;
  ret->base.type = RP_YIELDED_VALUES_LOADER;
  return &ret->base;
}

/*******************************************************************************************************************
 *  Sorting Processor
 *
 * This is where things become a bit complex...
 *
 * The sorter takes scored results from the scorer (or in the case of SORTBY, the raw results), and
 * maintains a heap of the top N results.
 *
 * The heap owns each admitted row, including the index result tree when required downstream.
 * Once the input ends, the sorter yields results by popping from the top of the heap.
 *
 * Note: We use a min-max heap to simplify maintaining a max heap where we can pop from the bottom
 * while finding the top N results
 *******************************************************************************************************************/

typedef int (*RPSorterCompareFunc)(const void *e1, const void *e2, const void *udata);

// Whether a score sorter publishes its heap minimum as `minCompetitiveScore` once the heap is full.
typedef enum {
  // Not a score sorter, the kill switch is off, or the chain cannot keep the threshold.
  ScoreThreshold_Off = 0,
  // Decided on the first full heap, once the pipeline is complete (profile processors included).
  ScoreThreshold_Undecided,
  ScoreThreshold_Publish,
} ScoreThresholdMode;

typedef struct {
  ResultProcessor base;

  // The heap. We use a min-max heap here
  mm_heap_t *pq;

  // How many results the heap keeps. The heap's capacity may start below this bound and grows on
  // insert, so it is not the bound.
  size_t maxResults;

  // the compare function for the heap. We use it to test if a result needs to be added to the heap
  RPSorterCompareFunc cmp;

  // private data for the compare function
  void *cmpCtx;

  // pooled result - we recycle it to avoid allocations
  SearchResult *pooledResult;

  struct {
    const RLookupKey **keys;
    size_t nkeys;
    uint64_t ascendMap;
  } fieldcmp;

  // When set, score ties are broken by this key's value instead of the doc id.
  const RLookupKey *scoreTieBreakKey;

  ScoreThresholdMode scoreThreshold;

  // For a field sorter whose only, descending key is the score the scorer writes, that key: the
  // heap is then ordered by the score, so its minimum is a threshold too.
  const RLookupKey *scoreFieldKey;

  // Streaming standalone searches must retain a timeout even when the pager fills.
  bool preserveTimeout;
  // Yield the stop after the last buffered row.
  bool stopped;
} RPSorter;

/* Yield - pops the current top result from the heap */
static int rpsortNext_Yield(ResultProcessor *rp, SearchResult *r) {
  RPSorter *self = (RPSorter *)rp;
  SearchResult *cur_best = mmh_pop_max(self->pq);

  if (cur_best) {
    SearchResult_Override(r, cur_best);
    rm_free(cur_best);
    return RS_RESULT_OK;
  }
  int ret = self->stopped ? RS_RESULT_STOPPED : RS_RESULT_EOF;
  self->stopped = false;
  return ret;
}

static void rpsortFree(ResultProcessor *rp) {
  RPSorter *self = (RPSorter *)rp;

  SearchResult_Destroy(self->pooledResult);
  rm_free(self->pooledResult);

  // calling mmh_free will free all the remaining results in the heap, if any
  mmh_free(self->pq);
  rm_free(rp);
}

#define RESULT_QUEUED RS_RESULT_MAX + 1

// The heap fill stopped: upstream timed out, or the query was asked to stop.
static int rpsortNext_Stopped(ResultProcessor *rp, SearchResult *r) {
  RPSorter *self = (RPSorter *)rp;
  RSTimeoutPolicy policy = RP_StopPolicy(rp);

  if (policy == TimeoutPolicy_Fail) {
    return RS_RESULT_STOPPED;
  }
  // Both Return and ReturnStrict switch to Yield mode (so subsequent Next
  // calls pop the buffered, sorted prefix from the heap). They differ in
  // who drives that draining: Return surfaces a row inline now, while
  // ReturnStrict returns STOPPED immediately so the BG unwinds promptly,
  // and the main-thread drain pops the heap.
  rp->Next = rpsortNext_Yield;
  if (policy == TimeoutPolicy_Return) {
    self->stopped = true;
    RP_HoldStop(rp);
    // A full pager returns EOF before reading the deferred stop. Check the deadline even
    // on a memory stop so the reply can report both warnings.
    if (self->preserveTimeout && QueryRequestLimits_IsTimedOutExact(rp->parent->limits)) {
      QueryError_SetCode(rp->parent->err, QUERY_ERROR_CODE_TIMED_OUT);
    }
    return rpsortNext_Yield(rp, r);
  }
  return RS_RESULT_STOPPED;
}

/**
 * Whether the score sorter's heap minimum stays a valid threshold below `rp`: a candidate whose
 * score bound is below it could not have produced a row that enters the heap. True for a processor
 * that yields each row from one upstream row and never raises its score.
 */
static bool keepsScoreThreshold(const ResultProcessor *rp) {
  switch (rp->type) {
    // Scores each row from its own candidate, which is what the candidate's bound bounds.
    case RP_SCORER:
    // Add fields to rows or drop them; the score is the upstream one.
    case RP_YIELDED_VALUES_LOADER:
    case RP_PROJECTOR:
    case RP_FILTER:
    case RP_LOADER:
    case RP_SAFE_LOADER:
    case RP_KEY_NAME_LOADER:
    case RP_DISK_ASYNC_LOADER:
    // Time or interrupt the chain without touching rows.
    case RP_PROFILE:
    case RP_TIMEOUT:
    case RP_PAUSE:
    case RP_CRASH:
    case RP_CRASH_IN_RUST:
      return true;
    // The rest rescale scores (normalizers), merge or replace rows (group, hybrid merger, sorter),
    // or are not expected below a score sorter. A new type stays here until shown safe.
    default:
      return false;
  }
}

/**
 * Whether the chain from `rp` ends at an index processor that reads the sorter's heap minimum,
 * through processors that keep it valid. A RAM root reports no bounds, so its index processor
 * never reads it and the sorter does not publish it at all.
 */
static bool chainKeepsScoreThreshold(const ResultProcessor *rp, const RLookupKey *scoreFieldKey) {
  // A field sorter's key must be the one the scorer in the chain writes.
  bool sortedByScore = !scoreFieldKey;
  for (; rp && rp->type != RP_INDEX; rp = rp->upstream) {
    if (!keepsScoreThreshold(rp)) {
      return false;
    }
    if (rp->type == RP_SCORER && ((const RPScorer *)rp)->scoreKey == scoreFieldKey) {
      sortedByScore = true;
    }
  }
  return sortedByScore && rp && ((const RPQueryIterator *)rp)->readsScoreThreshold;
}

/**
 * Pull the next result from upstream into the pooled result. Once a score heap is full, nothing
 * scoring below its minimum can enter it, so that minimum becomes the pipeline's
 * `minCompetitiveScore` before the pull. The heap minimum only rises, so the value never loosens.
 */
static inline int pullCandidate(RPSorter *self) {
  ResultProcessor *upstream = self->base.upstream;
  if (self->scoreThreshold != ScoreThreshold_Off && self->pq->count == self->maxResults) {
    if (self->scoreThreshold == ScoreThreshold_Undecided) {
      self->scoreThreshold =
          chainKeepsScoreThreshold(upstream, self->scoreFieldKey) ? ScoreThreshold_Publish
                                                                  : ScoreThreshold_Off;
    }
    if (self->scoreThreshold == ScoreThreshold_Publish) {
      self->base.parent->minCompetitiveScore = SearchResult_GetScore(mmh_peek_min(self->pq));
    }
  }
  return upstream->Next(upstream, self->pooledResult);
}

// Consume the pooled candidate, taking ownership only if it enters the heap.
// A true result ends accumulation immediately. RETURN may also end the row source.
static inline bool rpsortAdmit(RPSorter *self) {
  ResultProcessor *rp = &self->base;

  // If the queue is not full - we just push the result into it
  if (self->pq->count < self->maxResults) {

    // Admit the metadata and resolve any borrow of the iterator's current slot.
    SearchResult_BufferIndexResult(rp, self->pooledResult);
    mmh_insert(self->pq, self->pooledResult);
    if (SearchResult_GetScore(self->pooledResult) < rp->parent->minScore) {
      rp->parent->minScore = SearchResult_GetScore(self->pooledResult);
    }
    // we need to allocate a new result for the next iteration
    self->pooledResult = rm_calloc(1, sizeof(*self->pooledResult));
    *self->pooledResult = SearchResult_New();
    // The heap grows only here; once full, each row replaces one it holds.
    return RP_FillShouldStop(rp);
  } else {
    // find the min result
    SearchResult *minh = mmh_peek_min(self->pq);

    // update the min score. Irrelevant to SORTBY mode but hardly costs anything...
    if (SearchResult_GetScore(minh) > rp->parent->minScore) {
      rp->parent->minScore = SearchResult_GetScore(minh);
    }

    // if needed - pop it and insert a new result
    if (self->cmp(self->pooledResult, minh, self->cmpCtx) > 0) {
      // Preserve or drop the borrowed RSIndexResult before the SearchResult
      // enters the heap; see the matching insert path above for the rationale.
      SearchResult_BufferIndexResult(rp, self->pooledResult);
      self->pooledResult = mmh_exchange_min(self->pq, self->pooledResult);
    }
    // clear the result in preparation for the next iteration
    SearchResult_Clear(self->pooledResult);
  }
  return false;
}

// Ordinary pull loop, including every plan declined before a native read.
static int rpsortFillScalar(RPSorter *self) {
  int rc;
  while ((rc = pullCandidate(self)) == RS_RESULT_OK) {
    if (rpsortAdmit(self)) {
      return RS_RESULT_STOPPED;
    }
  }
  return rc;
}

// Run a complete fill with the upstream limit lifted, then apply the common stop and yield policy.
static inline int rpsortAccumulate(ResultProcessor *rp, SearchResult *r, int (*fill)(RPSorter *)) {
  uint32_t chunkLimit = rp->parent->resultLimit;
  rp->parent->resultLimit = UINT32_MAX; // we want to accumulate all results
  int rc = fill((RPSorter *)rp);
  if (rc == RS_RESULT_EOF) {
    rp->Next = rpsortNext_Yield;
    rc = rpsortNext_Yield(rp, r);
  } else if (rc == RS_RESULT_STOPPED) {
    rc = rpsortNext_Stopped(rp, r);
  }
  rp->parent->resultLimit = chunkLimit; // restore the limit
  return rc;
}

static int rpsortNext_Accum(ResultProcessor *rp, SearchResult *r) {
  return rpsortAccumulate(rp, r, rpsortFillScalar);
}

_Static_assert(TEXT_BATCH_IDS == 4 * DOC_PAGES_PAGE_IDS, "one text window spans four pages");

// Owned by the sorter for one synchronous drain under the root's spec read lock.
typedef struct {
  RPQueryIterator *root;
  RPSorter *sorter;
  double avgDocLen;
#ifdef ENABLE_ASSERT
  uint64_t skipped;
#endif
} TextCollector;

// The reader already amortizes polls across physical postings, including field misses.
// Never advance the memory checkpoint counter here. Heap growth owns those checks.
static bool textShouldStop(void *ctx) {
  const TextCollector *collector = ctx;
  return QueryRequestLimits_ShouldStopExact(collector->root->sctx->limits);
}

// Only present terms have initialized frequencies. A zero-frequency posting still matches.
static inline double textScore(const TextBatchView *batch, const TextBatchOrder *order,
                               size_t offset, int docLen, double avgDocLen) {
  const uint64_t bit = UINT64_C(1) << (offset % 64);
  double score = 0;
  for (size_t i = 0; i < order->len; ++i) {
    RS_ASSERT(order->slots[i] < batch->num_terms);
    const TextBatchTerm *term = &batch->terms[order->slots[i]];
    if ((term->mask[offset / 64] & bit) && term->freq[offset]) {
      score += BM25Std_TermScore(1, term->bm25_idf, term->freq[offset], docLen, avgDocLen);
    }
  }
  return score;
}

// Count and score one bounded prefix. Until the heap fills each admission can interrupt the
// drain. Afterwards a whole word commits together when its live bits establish visibility.
static bool textVisit(void *ctx, const TextBatchView *batch, double *nextFloor) {
  TextCollector *collector = ctx;
  RPQueryIterator *root = collector->root;
  RPSorter *sorter = collector->sorter;
  const DocPageStore *pages = root->sctx->spec->docs.pages;
  const TextBatchOrder *order = batch->orders;

  for (size_t page = 0; page < TEXT_BATCH_IDS; page += DOC_PAGES_PAGE_IDS) {
    const DocPageLiveMask live = DocPages_LiveMask(pages, batch->start + page);
    for (size_t word = 0; word < DOC_PAGES_PAGE_IDS / 64; ++word) {
      const size_t base = page + word * 64;
      uint64_t bits = live.words[word] & batch->mask[base / 64];
      // Poll once even if the whole window was deleted, and again for each occupied word.
      if ((!base || bits) && textShouldStop(ctx)) {
        return false;
      }
      if (!bits) {
        continue;
      }

      // Pending deletions and field expirations require a write lock. A document TTL can
      // change under our read lock, so a word with possible deadlines checks individual rows.
      const bool counted = sorter->pq->count == sorter->maxResults &&
                           !slotCheckNeedsMetadata(root) && !DocPages_HasExpirations(pages);
      if (counted) {
        // Count every visible hit before applying the previous window's score floor.
        const uint32_t visible = __builtin_popcountll(bits);
        countIdOnlyRows(root, visible);
        bits &= batch->competitive[base / 64];
#ifdef ENABLE_ASSERT
        collector->skipped += visible - __builtin_popcountll(bits);
#endif
      }
      while (bits) {
        if (!counted && textShouldStop(ctx)) {
          return false;
        }
        const size_t offset = base + __builtin_ctzll(bits);
        const t_docId id = batch->start + offset;
        bits &= bits - 1;

        DocScalars scalars;
        const bool found = DocPages_GetOnPage(pages, &root->currentPage, id, &scalars);
        RS_LOG_ASSERT_ALWAYS(found, "the spec read lock pins every row in the live mask");
        RS_ASSERT(scalars.score == 1 && scalars.doc_len <= INT_MAX);
        SearchResult *res = sorter->pooledResult;
        if (!counted &&
            (scalars.expiration != DocExpiration_None || slotCheckNeedsMetadata(root))) {
          const RSDocumentMetadata *dmd = visibleRamMetadata(root, id, false);
          if (!dmd || !validateDmdSlot(root, dmd)) {
            continue;
          }
          setSearchResult(&root->base, res, NULL, dmd, false);
        } else {
          if (!counted) {
            countIdOnlyRows(root, 1);
          }
          setIdOnlySearchResult(res, NULL, id);
        }

        // The scalar union swaps exhausted children out after their last accepted posting,
        // even when that posting was invisible or skipped. Use the span covering this ID.
        while (id > order->through) {
          ++order;
          RS_ASSERT(order < batch->orders + batch->num_orders);
        }
        SearchResult_SetScore(
            res, textScore(batch, order, offset, (int)scalars.doc_len, collector->avgDocLen));
        // Under ON_OOM RETURN the checkpoint ends the root but lets the sorter yield.
        // Stop before committing another row, without invoking the root inside the loan.
        if (rpsortAdmit(sorter) || root->base.Next == rpQueryItNext_Stopped) {
          return false;
        }
      }
    }
  }
  // The heap minimum can only rise once full. minScore can lag the last replacement.
  if (sorter->pq->count == sorter->maxResults) {
    *nextFloor = SearchResult_GetScore(mmh_peek_min(sorter->pq));
  }
  return true;
}

// A failed drain cannot resume its scalar iterator, even when a later timeout attempts a drain.
static int rpsortNext_TextError(ResultProcessor *rp, SearchResult *res) {
  (void)rp;
  (void)res;
  return RS_RESULT_ERROR;
}

// Finish a committed drain after Rust releases its borrows. Only EOF and a policy-controlled
// stop may yield buffered rows. A decode failure ends this sorter even on subsequent pulls.
int RPSorter_FinishTextDrain(ResultProcessor *sorter, TextBatchStatus status) {
  QueryProcessingCtx *qctx = sorter->parent;
  RPQueryIterator *root = (RPQueryIterator *)qctx->rootProc;
  reportIdOnlyRows(root);
  int rc;
  if (status == TextBatchStatus_Eof) {
    rc = RS_RESULT_EOF;
  } else if (status == TextBatchStatus_Stopped) {
    sorter->Next = rpsortNext_Stopped;
    rc = RS_RESULT_STOPPED;
  } else {
    RS_ASSERT(status == TextBatchStatus_IoError);
    sorter->Next = rpsortNext_TextError;
    QueryError_SetError(qctx->err, QUERY_ERROR_CODE_GENERIC, "Failed to decode text postings");
    rc = RS_RESULT_ERROR;
  }
  return UnlockSpec_and_ReturnRPResult(root->iterator, root->sctx, rc);
}

// Bind before the first read. A stopped root, a lock transition (including revalidation), or a
// declined projection stays with the ordinary root, which owns all revalidation outcomes.
static int rpsortFillText(RPSorter *self) {
  // A decline is final for this pipeline, even if a scalar pull pauses.
  self->base.Next = rpsortNext_Accum;
  RPQueryIterator *root = (RPQueryIterator *)self->base.parent->rootProc;
  RedisSearchCtx *sctx = root->sctx;
  if (root->base.Next != rpQueryItNext || !IndexSpec_IsReadLocked(sctx->spec) ||
      !IndexSpec_UnlockWillRelease(sctx->spec)) {
    return rpsortFillScalar(self);
  }

  beforeFirstRead(root);
  const RPScorer *scorer = (const RPScorer *)self->base.upstream;
  TextCollector collector = {
      .root = root,
      .sorter = self,
      .avgDocLen = scorer->scorerCtx.indexStats.avgDocLen,
  };
  // The original read lock pins the postings through both callbacks. Other readers may
  // still update spec counters, so Rust borrows only the tree and its leaf data.
  // Neither callback changes the tree, releases the lock or retains a window.
  const TextBatchStatus status = QueryIterator_DrainText(root->iterator, BM25Std_Saturation(),
                                                         &collector, textShouldStop, textVisit);
  if (status == TextBatchStatus_Declined) {
    return rpsortFillScalar(self);
  }

#ifdef ENABLE_ASSERT
  atomic_fetch_add_explicit(&textDrains, 1, memory_order_relaxed);
  atomic_fetch_add_explicit(&textSkipped, collector.skipped, memory_order_relaxed);
#endif
  return RPSorter_FinishTextDrain(&self->base, status);
}

static int rpsortNext_Text(ResultProcessor *rp, SearchResult *r) {
  return rpsortAccumulate(rp, r, rpsortFillText);
}

/* Compare results for the heap by score */
static inline int cmpByScore(const void *e1, const void *e2, const void *udata) {
  const RPSorter *self = udata;
  const SearchResult *h1 = e1, *h2 = e2;

  if (SearchResult_GetScore(h1) < SearchResult_GetScore(h2)) {
    return -1;
  } else if (SearchResult_GetScore(h1) > SearchResult_GetScore(h2)) {
    return 1;
  }
  // Tie-break via the by-fields comparator over the key (ascendMap=1 -> ascending key,
  // lower-doc-id-first, matching the no-key path below).
  if (self->scoreTieBreakKey) {
    QueryError *qerr = (self->base.parent) ? self->base.parent->err : NULL;
    return SearchResult_CmpByFields(&self->scoreTieBreakKey, 1, h1, h2, /*ascendMap=*/1, qerr);
  }
  return SearchResult_GetDocId(h1) > SearchResult_GetDocId(h2) ? -1 : 1;
}

/* Compare results for the heap by sorting key.
 *
 * The field comparison loop lives in Rust (RLookupRow_CmpByFields) to avoid
 * per-key FFI crossings for RLookupRow_Get. This wrapper handles the qerr
 * setup and docid tiebreak. */
static int cmpByFields(const void *e1, const void *e2, const void *udata) {
  const RPSorter *self = udata;
  const SearchResult *h1 = e1, *h2 = e2;

  QueryError *qerr = NULL;
  if (self && self->base.parent && self->base.parent->err) {
    qerr = self->base.parent->err;
  }

  return SearchResult_CmpByFields(
      self->fieldcmp.keys, self->fieldcmp.nkeys,
      h1, h2, self->fieldcmp.ascendMap, qerr);
}

// Whether the sorter reads a row's sortables before it keeps the row: its keys or its score
// tie-break key come from the sorting vector.
static bool sorterReadsSortingVector(const ResultProcessor *rp) {
  const RPSorter *self = (const RPSorter *)rp;
  if (self->scoreTieBreakKey && (RLookupKey_GetFlags(self->scoreTieBreakKey) & RLOOKUP_F_SVSRC)) {
    return true;
  }
  for (size_t i = 0; i < self->fieldcmp.nkeys; ++i) {
    if (RLookupKey_GetFlags(self->fieldcmp.keys[i]) & RLOOKUP_F_SVSRC) {
      return true;
    }
  }
  return false;
}

void QITR_NoteProcessor(QueryProcessingCtx *it, ResultProcessor *rp) {
  // A generic row source can carry the zero-valued RP_INDEX tag: check the constructor too.
  if (!it->rootProc || rp == it->rootProc || it->rootProc->type != RP_INDEX ||
      it->rootProc->Free != rpQueryItFree) {
    return;
  }
  RPQueryIterator *root = (RPQueryIterator *)it->rootProc;
  if (root->rows != RootRows_Undecided) {
    return;
  }
  if (!root->hotBypass) {
    root->rows = RootRows_Metadata;
    return;
  }
  switch (rp->type) {
    case RP_YIELDED_VALUES_LOADER:
    case RP_PAGER_LIMITER:
    case RP_PROFILE:
      // Transparent: hand each row on as it comes.
      return;
    case RP_SCORER:
      if (rp->Free == rpscoreFree && ((RPScorer *)rp)->hotOnly) {
        root->scorerView = &((RPScorer *)rp)->hotView;
        return;
      }
      root->rows = RootRows_Metadata;
      return;
    case RP_SORTER:
      root->rows = rp->Free == rpsortFree && !sorterReadsSortingVector(rp) ? RootRows_IdOnly
                                                                           : RootRows_Metadata;
      return;
    case RP_MAX_SCORE_NORMALIZER:
    case RP_SAFE_DEPLETER:
    case RP_DEPLETER:
      // Complete each row they keep, in `SearchResult_BufferIndexResult`.
    case RP_COUNTER:
      // Discards every row.
      root->rows = RootRows_IdOnly;
      return;
    case RP_LOADER:
    case RP_SAFE_LOADER:
    case RP_KEY_NAME_LOADER:
    case RP_HIGHLIGHTER:
    default:
      root->rows = RootRows_Metadata;
      return;
  }
}

// Caps the up-front heap allocation: `maxresults` comes from the user's LIMIT or SORTBY MAX and
// may be orders of magnitude larger than the number of matching documents.
#define SORTER_HEAP_INITIAL_CAPACITY 1024

static void srDtor(void *p) {
  if (p) {
    SearchResult_Destroy(p);
    rm_free(p);
  }
}

ResultProcessor *RPSorter_NewByFields(size_t maxresults, const RLookupKey **keys, size_t nkeys, uint64_t ascmap) {

  RPSorter *ret = rm_calloc(1, sizeof(*ret));
  ret->cmp = nkeys ? cmpByFields : cmpByScore;
  ret->cmpCtx = ret;
  ret->fieldcmp.ascendMap = ascmap;
  ret->fieldcmp.keys = keys;
  ret->fieldcmp.nkeys = nkeys;

  ret->maxResults = maxresults;
  ret->pq = mmh_init_with_size(MIN(maxresults, SORTER_HEAP_INITIAL_CAPACITY), ret->cmp, ret->cmpCtx,
                               srDtor);
  ret->pooledResult = rm_calloc(1, sizeof(*ret->pooledResult));
  *ret->pooledResult = SearchResult_New();
  ret->base.Next = rpsortNext_Accum;
  ret->base.Free = rpsortFree;
  ret->base.type = RP_SORTER;
  return &ret->base;
}

void RPSorter_PublishScoreFieldThreshold(ResultProcessor *rp, const RLookupKey *scoreKey) {
  RS_ASSERT(rp->type == RP_SORTER);
  RPSorter *self = (RPSorter *)rp;
  RS_ASSERT(self->fieldcmp.nkeys == 1 && self->fieldcmp.keys[0] == scoreKey &&
            !SORTASCMAP_GETASC(self->fieldcmp.ascendMap, 0));
  self->scoreFieldKey = scoreKey;
  self->scoreThreshold = ScoreThreshold_Undecided;
}

ResultProcessor *RPSorter_NewByScore(size_t maxresults, const RLookupKey *scoreTieBreakKey,
                                     bool scoreSkipping) {
  ResultProcessor *rp = RPSorter_NewByFields(maxresults, NULL, 0, 0);
  ((RPSorter *)rp)->scoreTieBreakKey = scoreTieBreakKey;
  ((RPSorter *)rp)->scoreThreshold = scoreSkipping ? ScoreThreshold_Undecided : ScoreThreshold_Off;
  return rp;
}

/*******************************************************************************************************************
 *  Paging Processor
 *
 * The sorter builds a heap of size N, but the pager is responsible for taking result
 * FIRST...FIRST+NUM from it.
 *
 * For example, if we want to get results 40-50, we build a heap of size 50 on the sorter, and
 *the pager is responsible for discarding the first 40 results and returning just 10
 *
 * They are separated so that later on we can cache the sorter's heap, and continue paging it
 * without re-executing the entire query
 *******************************************************************************************************************/

typedef struct {
  ResultProcessor base;
  uint32_t offset;
  uint32_t remaining;
} RPPager;

static int rppagerNext_Limit(ResultProcessor *base, SearchResult *r) {
  RPPager *self = (RPPager *)base;

  // If we've reached LIMIT:
  if (!self->remaining) {
    return RS_RESULT_EOF;
  }

  int ret = base->upstream->Next(base->upstream, r);
  // Account for the result only if we got one.
  if (ret == RS_RESULT_OK) self->remaining--;
  return ret;
}

static int rppagerNext_Skip(ResultProcessor *base, SearchResult *r) {
  RPPager *self = (RPPager *)base;

  // Currently a pager is never called more than offset+limit times.
  // We limit the entire pipeline to offset+limit (upstream and downstream).
  uint32_t limit = MIN(self->remaining, base->parent->resultLimit);
  // Save the previous limit, so that it will seem untouched to the downstream
  uint32_t downstreamLimit = base->parent->resultLimit;
  base->parent->resultLimit = self->offset + limit;

  // If we've not reached the offset
  while (self->offset) {
    int rc = base->upstream->Next(base->upstream, r);
    if (rc != RS_RESULT_OK) {
      return rc;
    }
    base->parent->resultLimit--;
    self->offset--;
    SearchResult_Clear(r);
  }

  base->parent->resultLimit = downstreamLimit;

  base->Next = rppagerNext_Limit; // switch to second phase
  return base->Next(base, r);
}

static void rppagerFree(ResultProcessor *base) {
  rm_free(base);
}

/* Create a new pager. The offset and limit are taken from the user request */
ResultProcessor *RPPager_New(size_t offset, size_t limit) {
  RPPager *ret = rm_calloc(1, sizeof(*ret));
  ret->offset = offset;
  ret->remaining = limit;

  ret->base.type = RP_PAGER_LIMITER;
  ret->base.Next = rppagerNext_Skip;
  ret->base.Free = rppagerFree;

  return &ret->base;
}

////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////
/// Value Loader                                                             ///
////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////

typedef struct {
  ResultProcessor base;
  RLookup *lk;
  RedisSearchCtx *sctx;
  const RLookupKey **keys;
  size_t nkeys;
  bool load_all;
  bool forceLoad;
  // Per-key load profiling buffer (nkeys entries), allocated only for
  // `FT.PROFILE ... LOAD`; NULL otherwise. Populated by the Rust loader.
  LoadFieldProfile *profileFields;
  // Owned format-specific cache; NULL for whole-document HASH loading.
  struct LoaderCache *cache;
  QueryError status;
} RPLoader;

/***
 * isDocumentStillValid - check if the document is still valid for loading.
 * @param r The search result
 * @return true if the document is still valid, false otherwise.
 */

static bool isDocumentStillValid(SearchResult *r) {
  const RSDocumentMetadata *dmd = SearchResult_GetDocumentMetadata(r);
  if (dmd->flags & (Document_FailedToOpen | Document_Deleted)) {
    SearchResult_SetFlags(r, SearchResult_GetFlags(r) | Result_ExpiredDoc);
    return false;
  }
  return true;
}

static void rpLoader_loadDocument(RPLoader *self, SearchResult *r) {
  // If the document was modified or deleted, we don't load it, and we need to mark
  // the result as expired.
  if (!isDocumentStillValid(r)) {
    return;
  }

  const RSDocumentMetadata *dmd = SearchResult_GetDocumentMetadata(r);

  int ret;
  if (self->load_all) {
    LoadAllKeysOptions opts = {
        .sctx = self->sctx,
        .dmd = dmd,
        .force_string = true,
        .status = &self->status,
        .cache = self->cache,
    };
    ret = RLookup_LoadDocumentAll(self->lk, SearchResult_GetRowDataMut(r), &opts);
  } else {
    LoadIndividualKeysOptions opts = {
        .sctx = self->sctx,
        .dmd = dmd,
        .keys = self->keys,
        .nkeys = self->nkeys,
        .force_string = true,
        .force_load = self->forceLoad,
        .cached_only = false,
        .status = &self->status,
        .profile_fields = self->profileFields,
        .cache = self->cache,
    };
    ret = RLookup_LoadDocumentIndividual(self->lk, SearchResult_GetRowDataMut(r), &opts);
  }

  // if loading the document has failed, we keep the row as it was.
  // Error code and message are ignored.
  if (ret != REDISMODULE_OK) {
    // mark the document as "failed to open" for later loaders or other threads (optimization)
    ((RSDocumentMetadata *)(SearchResult_GetDocumentMetadata(r)))->flags |= Document_FailedToOpen;
    // The result contains an expired document.
    SearchResult_SetFlags(r, SearchResult_GetFlags(r) | Result_ExpiredDoc);
    QueryError_ClearError(&self->status);
  }
}

// Whether a loaded result can be serialized to the client. A result flagged
// Result_ExpiredDoc carries no fields - its document was deleted or re-indexed between
// the iterator yielding it and the safe loader loading it (the safe loader releases the
// spec read lock to take the GIL, so a concurrent re-index can pop the doc's metadata in
// that window). Both loaders drop such results right after loading (see rploaderNext and
// rpSafeLoader_Load); the plain loader runs with Redis locked throughout and rarely sees
// them. This is the invariant the serializers assert: no flagged row reaches them, so the
// field map is always declared. Should one slip through in a release build, it serializes
// as an empty field map, not as a stray null that would break the declared length.
static inline bool loaderResultIsEmittable(const SearchResult *r) {
  return !(SearchResult_GetFlags(r) & Result_ExpiredDoc);
}

// Drop a row a loader could not emit (its document was deleted, re-indexed, or expired
// between matching and load). Count it against the reported total (which is
// totalResults - skippedResults; see QueryProcessingCtx::skippedResults for why we bump
// a separate counter rather than decrementing totalResults) and fully release the
// partially-loaded row, re-initializing the slot to an empty result. SearchResult_Destroy
// (not just _Clear) frees the RLookupRow dynamic storage too: the safe loader leaves
// dropped buffer slots as tombstones that its yield phase skips and that are later
// overwritten by the next accumulate cycle or bulk-freed with no per-slot destroy, so a
// mere Clear would leak that storage. SearchResult_New nulls the document metadata, so the
// emptied slot still reads as a tombstone; the plain loader reuses it for the next row.
static inline void loaderDropResult(ResultProcessor *base, SearchResult *r) {
  base->parent->skippedResults++;
  SearchResult_Destroy(r);
  *r = SearchResult_New();
}

static int rploaderNext(ResultProcessor *base, SearchResult *r) {
  RPLoader *lc = (RPLoader *)base;
  int rc;
  while ((rc = base->upstream->Next(base->upstream, r)) == RS_RESULT_OK) {
    rpLoader_loadDocument(lc, r);
    if (loaderResultIsEmittable(r)) {
      return RS_RESULT_OK;
    }
    // Deleted/expired/failed-to-open between matching and load: drop it rather than
    // emit a nil field-array. The emptied slot is reused for the next upstream row.
    loaderDropResult(base, r);
  }
  return rc;
}

static void rploaderFreeInternal(ResultProcessor *base) {
  RPLoader *lc = (RPLoader *)base;
  QueryError_ClearError(&lc->status);
  rm_free(lc->keys);
  rm_free(lc->profileFields);
  LoaderCache_Free(lc->cache);
}

static void rploaderFree(ResultProcessor *base) {
  rploaderFreeInternal(base);
  rm_free(base);
}

static void rploaderNew_setLoadOpts(RPLoader *self, RedisSearchCtx *sctx, RLookup *lk,
                                    const RLookupKey **keys, size_t nkeys, bool forceLoad,
                                    bool withProfile) {
  self->sctx = sctx;
  self->forceLoad = forceLoad;
  if (nkeys) {
    self->keys = rm_malloc(sizeof(*keys) * nkeys);
    memcpy(self->keys, keys, sizeof(*keys) * nkeys);
    self->nkeys = nkeys;
    if (withProfile) {
      self->profileFields = rm_calloc(nkeys, sizeof(*self->profileFields));
    }
    self->load_all = false;
  } else {
    self->load_all = true;
    RLookup_EnableOptions(lk, RLOOKUP_OPT_ALLLOADED);  // TODO: turn on only for HASH specs
  }

  DocumentType type = sctx && sctx->spec ? sctx->spec->rule->type : DocumentType_Hash;
  self->cache = LoaderCache_New(type, self->keys, self->nkeys);
  self->lk = lk;
}

static ResultProcessor *RPPlainLoader_New(RedisSearchCtx *sctx, RLookup *lk,
                                          const RLookupKey **keys, size_t nkeys, bool forceLoad,
                                          bool withProfile) {
  RPLoader *self = rm_calloc(1, sizeof(*self));

  rploaderNew_setLoadOpts(self, sctx, lk, keys, nkeys, forceLoad, withProfile);

  self->base.Next = rploaderNext;
  self->base.Free = rploaderFree;
  self->base.type = RP_LOADER;
  return &self->base;
}

/*******************************************************************************************************************
 *  Safe Loader Results Processor
 *
 * This component should be added to the query's execution pipeline INSTEAD OF a loader, if a loader is needed.
 *
 * The RP has few phases:
 * 1. Buffering phase - the RP will buffer the results from the upstream.
 * 2. Loading phase:
 *   a. Verify that the spec is unlocked, and lock the Redis keyspace.
 *   b. Load the needed data for each buffered result.
 *   c. Unlock the Redis keyspace.
 * 3. Yielding phase - the RP will yield the buffered results.
 *******************************************************************************************************************/

#define DEFAULT_BUFFER_BLOCK_SIZE 1024

typedef struct RPSafeLoader {
  // Loading context
  RPLoader base_loader;

  // Buffer management
  SearchResult **BufferBlocks;
  size_t buffer_results_count;

  // Results iterator
  size_t curr_result_index;

  // Last buffered result code. To know weather to return OK or EOF.
  char last_buffered_rc;

  // If true, the loader will become a plain loader after the buffer is empty.
  // Used when changing the MT mode through a cursor execution session (e.g. FT.CURSOR READ)
  bool becomePlainLoader;

  // Search context
  RedisSearchCtx *sctx;

  // Request sync context; non-NULL only for RETURN_STRICT requests that use the
  // aggregate-results sync. When set, the loader performs the GIL deadlock-
  // avoidance handshake around the GIL (see aggregate.h).
  QueryRequest *request;
} RPSafeLoader;

/************************* Safe Loader private functions *************************/

static void SetResult(SearchResult *buffered_result, SearchResult *result_output) {
  // Move ownership from the buffer slot into result_output, dropping result_output's
  // old resources (RLookupRow, owned _index_result) in the process.
  SearchResult_Override(result_output, buffered_result);
  // Reinitialize the now-consumed buffer slot so rpSafeLoaderFree (or any future
  // traversal) never sees a dangling owned _index_result pointer there.
  *buffered_result = SearchResult_New();
}

static SearchResult *GetResultsBlock(RPSafeLoader *self, size_t idx) {
  // Get a pointer to the block at the given index
  SearchResult **ret = array_ensure_at(&self->BufferBlocks, idx, SearchResult*);

  // If the block is not allocated, allocate it
  if (!*ret) {
    *ret = array_new(SearchResult, DEFAULT_BUFFER_BLOCK_SIZE);
  }

  return *ret;

}

// If @param currBlock is full we add a new block and return it, otherwise returns @param CurrBlock.
static SearchResult *InsertResult(RPSafeLoader *self, SearchResult *resToBuffer, SearchResult *currBlock) {
  size_t idx_in_curr_block = self->buffer_results_count % DEFAULT_BUFFER_BLOCK_SIZE;
  // if the block is full, allocate a new one
  if (idx_in_curr_block == 0) {
    // get the curr block, allocate new block if needed
    currBlock = GetResultsBlock(self, self->buffer_results_count / DEFAULT_BUFFER_BLOCK_SIZE);
  }
  // append the result to the current block at rp->curr_idx_at_block
  // this operation takes ownership of the result's allocated data
  currBlock[idx_in_curr_block] = *resToBuffer;
  ++self->buffer_results_count;
  return currBlock;
}

static bool IsBufferEmpty(RPSafeLoader *self) {
  return self->buffer_results_count == 0;
}

static SearchResult *GetNextResult(RPSafeLoader *self) {
  size_t curr_elem_index = self->curr_result_index;

  // if we reached to the end of the buffer return NULL
  if (curr_elem_index >= self->buffer_results_count) {
    return NULL;
  }

  // get current block
  SearchResult *curr_block = self->BufferBlocks[curr_elem_index / DEFAULT_BUFFER_BLOCK_SIZE];

  // get the result in the block
  SearchResult* ret = curr_block + (curr_elem_index % DEFAULT_BUFFER_BLOCK_SIZE);

  // Increase result's index
  ++self->curr_result_index;

  // return result
  return ret;
}

static int rpSafeLoaderNext_Accumulate(ResultProcessor *rp, SearchResult *res);  // Forward declaration

static int rpSafeLoader_ResetAndReturnLastCode(RPSafeLoader *self, SearchResult *res) {
  // Reset the next function, in case we are in cursor mode
  if (self->becomePlainLoader) {
    self->base_loader.base.Next = rploaderNext;
  } else {
    self->base_loader.base.Next = rpSafeLoaderNext_Accumulate;
  }
  self->buffer_results_count = 0;
  self->curr_result_index = 0;

  int rc = self->last_buffered_rc;
  self->last_buffered_rc = RS_RESULT_OK;
  // We CANNOT return `RS_RESULT_OK` HERE, since it will be interpreted as a
  // success while no population of the result was done.
  // So if the last rc was `RS_RESULT_OK`, we need to continue activating the
  // pipeline.
  if (rc == RS_RESULT_OK) {
    return self->base_loader.base.Next(&self->base_loader.base, res);
  }
  return rc;
}

/*********************************************************************************/

// Destroys the buffered rows from `end` on, which were never loaded, and ends the buffer there.
static void rpSafeLoader_TruncateBuffer(RPSafeLoader *self, size_t end) {
  self->curr_result_index = end;
  SearchResult *res;
  while ((res = GetNextResult(self))) {
    SearchResult_Destroy(res);
  }
  self->buffer_results_count = end;
}

// Whether the load ends before the next buffered row. Once a stop is requested the checkpoint is
// true on every call, so memory is re-read instead: rows load while it is under the limit and the
// rest are cut, since wide fields can multiply what stopped the query. This holds for rows an
// upstream stage held past the stop too: the cut rows are a suffix, so the reply stays a prefix.
static bool rpSafeLoader_ShouldCut(QueryRequestLimits *limits) {
  if (!limits) {
    return false;
  }
  return QueryRequestLimits_IsMemoryStopped(limits) ? QueryMemory_IsOverLimit()
                                                    : QueryMemory_Checkpoint(limits);
}

static void rpSafeLoader_Load(RPSafeLoader *self) {
  SearchResult *curr_res;
  // The pipeline's request limits, NULL for a pipeline built without a request.
  QueryRequestLimits *limits = self->base_loader.base.parent->limits;

  // iterate the buffer.
  // TODO: implement `GetNextResult` that gets the current block to save calculation time.
  while ((curr_res = GetNextResult(self))) {
    // A timeout never cuts the load: its callback waits for this worker.
    if (rpSafeLoader_ShouldCut(limits)) {
      // Rows load in order, so the loaded prefix ends here: the yield phase hands it out, then
      // ends on the stop. The rest still matched the query, so they are not counted as skipped.
      self->last_buffered_rc = RS_RESULT_STOPPED;
      RP_HoldStop(&self->base_loader.base);
      rpSafeLoader_TruncateBuffer(self, self->curr_result_index - 1);
      break;
    }
    rpLoader_loadDocument(&self->base_loader, curr_res);
    if (!loaderResultIsEmittable(curr_res)) {
      // The document was deleted/re-indexed between buffering and load (the safe loader
      // released the read lock to take the GIL). Drop it: loaderDropResult counts it as
      // skipped and re-initializes the slot to an empty tombstone (null metadata), which
      // the yield phase skips and rpSafeLoaderFree can destroy safely.
      loaderDropResult(&self->base_loader.base, curr_res);
    }
  }

  // Reset the iterator
  self->curr_result_index = 0;
}

static int rpSafeLoaderNext_Yield(ResultProcessor *rp, SearchResult *result_output) {
  RPSafeLoader *self = (RPSafeLoader *)rp;
  SearchResult *curr_res;

  while ((curr_res = GetNextResult(self))) {
    // rpSafeLoader_Load emptied the slots of documents invalidated mid-query (and
    // counted them in skippedResults). A tombstone owns nothing, so skip it with no
    // cleanup; a live buffered result always carries document metadata.
    if (SearchResult_GetDocumentMetadata(curr_res) == NULL) {
      continue;
    }
    SetResult(curr_res, result_output);
    return RS_RESULT_OK;
  }
  return rpSafeLoader_ResetAndReturnLastCode(self, result_output);
}

/*********************************************************************************/

static int rpSafeLoaderNext_Accumulate(ResultProcessor *rp, SearchResult *res) {
  RPSafeLoader *self = (RPSafeLoader *)rp;

  // Keep fetching results from the upstream result processor until EOF is reached
  RedisSearchCtx *sctx = self->sctx;
  // A zero result limit (WINDOW resolved to 0 under MAXSEARCHRESULTS 0) reads nothing.
  int result_status = RS_RESULT_EOF;
  uint32_t bufferLimit = rp->parent->resultLimit;
  SearchResult resToBuffer = SearchResult_New();
  SearchResult *currBlock = NULL;
  QueryRequestLimits *limits = rp->parent->limits;
  // Whether this loader's own checkpoint raised the stop, as opposed to an upstream stage that
  // holds its rows past a stop and yields them over several reads.
  bool ownStop = false;
  // Get the next result and save it in the buffer
  while (rp->parent->resultLimit && ((result_status = rp->upstream->Next(rp->upstream, &resToBuffer)) == RS_RESULT_OK)) {
    // Decrease the result limit after getting a result from the upstream
    rp->parent->resultLimit--;
    // Buffered SearchResults outlive the source iterator's `it->current` slot;
    // preserve any borrowed RSIndexResult as an owned copy when something
    // downstream needs it, otherwise drop the borrow before storing.
    SearchResult_BufferIndexResult(rp, &resToBuffer);
    // Buffer the result.
    currBlock = InsertResult(self, &resToBuffer, currBlock);

    resToBuffer = SearchResult_New();
    const bool heldUpstream = limits && QueryRequestLimits_IsMemoryStopped(limits);
    const bool fillStopped = RP_FillShouldStop(rp);
    ownStop |= !heldUpstream && limits && QueryRequestLimits_IsMemoryStopped(limits);
    if (fillStopped) {
      result_status = RS_RESULT_STOPPED;
      break;
    }
  }
  SearchResult_Destroy(&resToBuffer);
  rp->parent->resultLimit = bufferLimit; // Restore the result limit
  // A stop requested by this loader's checkpoint under a RETURN stop policy still ends the query
  // after this buffer. A stop held upstream ends it when that stage runs out of rows,
  // or earlier when rpSafeLoader_Load finds memory still over the limit.
  if (result_status == RS_RESULT_OK && ownStop) {
    result_status = RS_RESULT_STOPPED;
  }

  // If we exit the loop because we got an error, or we have zero result, return without locking Redis.
  if ((result_status != RS_RESULT_EOF && result_status != RS_RESULT_OK &&
       !(result_status == RS_RESULT_STOPPED && RP_StopPolicy(rp) == TimeoutPolicy_Return)) ||
      IsBufferEmpty(self)) {
    return result_status;
  }
  // save the last buffered result code to return when we done yielding the buffered results.
  self->last_buffered_rc = result_status;
  RP_HoldStop(rp);

  // Now we have the data of all documents that pass the query filters,
  // let's lock Redis to provide safe access to Redis keyspace

#ifdef ENABLE_ASSERT
  for (size_t i = 0; i < self->buffer_results_count; i++) {
    SearchResult_AssertMayOutliveLock(
        &self->BufferBlocks[i / DEFAULT_BUFFER_BLOCK_SIZE][i % DEFAULT_BUFFER_BLOCK_SIZE]);
  }
#endif
  QITR_SuspendRootIterator(rp->parent);
  // First, we verify that we unlocked the spec before we lock Redis.
  IndexSpec_Unlock(sctx->spec);

  bool isQueryProfile = rp->parent->isProfile;
  rs_wall_clock rpStartTime;
  if (isQueryProfile) rs_wall_clock_init(&rpStartTime);

#ifdef ENABLE_ASSERT
  // Sync point: pause after buffering, before taking the GIL.
  // Interruptible so a fired timeout callback can release the worker.
  SyncPoint_WaitUntil(SYNC_POINT_BEFORE_SAFE_LOADER_GIL_LOCK, blockedClientTimedOut,
                      sctx->limits);
#endif

  // Deadlock-avoidance handshake (request non-NULL only for RETURN_STRICT). Mark
  // that we are about to take the GIL so the timeout callback can preempt us; if
  // it already timed out, bail instead of blocking. See aggregate.h.
  if (self->request && !QueryRequest_SafeLoaderEnterGIL(self->request)) {
    return RS_RESULT_STOPPED;
  }

#ifdef ENABLE_ASSERT
  // Sync point: pause holding the GIL gate (safeLoadersHoldingGIL > 0),
  // before the Redis lock, so a timeout callback observes it and preempts.
  SyncPoint_WaitUntil(SYNC_POINT_AFTER_SAFE_LOADER_GIL_HANDSHAKE, blockedClientTimedOut,
                      sctx->limits);
#endif

  // Then, lock Redis to guarantee safe access to Redis keyspace
  RedisModule_ThreadSafeContextLock(sctx->redisCtx);

  rpSafeLoader_Load(self);

  // Clear the GIL-gate handshake flag while we still hold the Redis lock. The
  // timeout callback only runs on the main thread while it holds the GIL, so it
  // cannot observe the flag during this window; clearing before the unlock
  // closes the race where a timeout landing in the unlock->clear gap sees a
  // stale safeLoadersHoldingGIL count and preempts, dropping already-loaded
  // results. See aggregate.h.
  if (self->request) {
    QueryRequest_SafeLoaderExitGIL(self->request);
  }

  // Done loading. Unlock Redis
  RedisModule_ThreadSafeContextUnlock(sctx->redisCtx);

#ifdef ENABLE_ASSERT
  // Sync point: pause after clearing the flag and unlocking Redis. The
  // flag is already false, so a timeout callback waits for results, not preempts.
  SyncPoint_WaitUntil(SYNC_POINT_BEFORE_SAFE_LOADER_EXIT_GIL, blockedClientTimedOut,
                      sctx->limits);
#endif

  if (isQueryProfile) {
    // Add 1ns as epsilon value so we can verify that the GIL time is greater than 0.
    rs_wall_clock_ns_t GILTime = rs_wall_clock_elapsed_ns(&rpStartTime) + 1;
    // GIL time is time passed since rpStartTime combined with the time we already accumulated in the rp->queryGILTime
    rp->parent->queryGILTime += GILTime;
    // Add the loader's GIL time to the query's GIL time
    rp->rpGILTime += GILTime;
  }

  // Move to the yielding phase
  rp->Next = rpSafeLoaderNext_Yield;
  return rp->Next(rp, res);
}

static void rpSafeLoaderFree(ResultProcessor *base) {
  RPSafeLoader *sl = (RPSafeLoader *)base;

  // Free leftover results in the buffer (if any)
  SearchResult *cur;
  while ((cur = GetNextResult(sl))) {
    SearchResult_Destroy(cur);
  }

  // Free buffer memory blocks
  array_foreach(sl->BufferBlocks, SearchResultsBlock, array_free(SearchResultsBlock));
  array_free(sl->BufferBlocks);

  rploaderFreeInternal(base);

  rm_free(sl);
}

static ResultProcessor *RPSafeLoader_New(RedisSearchCtx *sctx, RLookup *lk,
                                         const RLookupKey **keys, size_t nkeys, bool forceLoad,
                                         bool withProfile) {
  RPSafeLoader *sl = rm_calloc(1, sizeof(*sl));

  rploaderNew_setLoadOpts(&sl->base_loader, sctx, lk, keys, nkeys, forceLoad, withProfile);

  sl->BufferBlocks = NULL;
  sl->buffer_results_count = 0;
  sl->curr_result_index = 0;

  sl->last_buffered_rc = RS_RESULT_OK;
  sl->sctx = sctx;
  sl->request = NULL;

  sl->base_loader.base.Next = rpSafeLoaderNext_Accumulate;
  sl->base_loader.base.Free = rpSafeLoaderFree;
  sl->base_loader.base.type = RP_SAFE_LOADER;
  return &sl->base_loader.base;
}

/*********************************************************************************/

typedef struct {
  ResultProcessor base;
  const RLookupKey *out;
} RPKeyNameLoader;

static inline void RPKeyNameLoader_Free(ResultProcessor *self) {
  rm_free(self);
}

static int RPKeyNameLoader_Next(ResultProcessor *base, SearchResult *res) {
  int rc = base->upstream->Next(base->upstream, res);
  if (RS_RESULT_OK == rc) {
    RPKeyNameLoader *nl = (RPKeyNameLoader *)base;
    size_t keyLen = sdslen(SearchResult_GetDocumentMetadata(res)->keyPtr); // keyPtr is an sds
    RS_ASSERT(keyLen <= UINT32_MAX);
    RLookup_WriteOwnKey(nl->out, SearchResult_GetRowDataMut(res), RSValue_NewCopiedString(SearchResult_GetDocumentMetadata(res)->keyPtr, keyLen));
  }
  return rc;
}

static ResultProcessor *RPKeyNameLoader_New(const RLookupKey *key) {
  RPKeyNameLoader *rp = rm_calloc(1, sizeof(*rp));
  rp->out = key;

  ResultProcessor *base = &rp->base;
  base->Free = RPKeyNameLoader_Free;
  base->Next = RPKeyNameLoader_Next;
  base->type = RP_KEY_NAME_LOADER;
  return base;
}

/*********************************************************************************/

ResultProcessor *RPLoader_New(RedisSearchCtx *sctx, uint32_t reqflags, RLookup *lk, const RLookupKey **keys, size_t nkeys, bool forceLoad, uint32_t *outStateflags) {
  RS_LOG_ASSERT(!(SearchDisk_IsEnabledForValidation() && sctx && sctx->spec && sctx->spec->diskSpec),
                "RPLoader should not be created for disk indexes");
  if (RSGlobalConfig.enableUnstableFeatures) {
    if (nkeys == 1 && !strcmp(RLookupKey_GetPath(keys[0]), UNDERSCORE_KEY)) {
      // Return a thin RP that doesn't actually loads anything or access to the key space
      // Returning without turning on the `QEXEC_S_HAS_LOAD` flag
      return RPKeyNameLoader_New(keys[0]);
    }
  }
  *outStateflags |= QEXEC_S_HAS_LOAD;
  const bool withProfile = reqflags & QEXEC_F_PROFILE;
  if (reqflags & QEXEC_F_RUN_IN_BACKGROUND) {
    // Assumes that Redis is *NOT* locked while executing the loader
    return RPSafeLoader_New(sctx, lk, keys, nkeys, forceLoad, withProfile);
  } else {
    // Assumes that Redis *IS* locked while executing the loader
    return RPPlainLoader_New(sctx, lk, keys, nkeys, forceLoad, withProfile);
  }
}

void QITR_ConfigureStandaloneSearch(QueryProcessingCtx *qctx, uint32_t reqflags) {
  // A later cursor read can consume the deferred stop. Reporting it now would warn twice.
  if (!(reqflags & QEXEC_F_IS_SEARCH) || (reqflags & QEXEC_F_IS_CURSOR) || qctx->isProfile) {
    return;
  }

  // Streaming replies skip the deadline check after aggregation. Both scalar and batched
  // score sorters can fill a page from a partial heap.
  ResultProcessor *rp = qctx->endProc;
  while (rp && rp->type != RP_SORTER) {
    rp = rp->upstream;
  }
  if (!rp || rp->Free != rpsortFree || rp->Next != rpsortNext_Accum) {
    return;
  }
  RPSorter *sorter = (RPSorter *)rp;
  if (sorter->cmp != cmpByScore) {
    return;
  }
  sorter->preserveTimeout =
      qctx->timeoutPolicy == TimeoutPolicy_Return && qctx->oomPolicy != OomPolicy_Fail;

  // Plain WITHSCORES needs only the numeric score. All other rich-result consumers keep the
  // ordinary chain, including any processor that reads the hit tree after scoring.
  const uint32_t supported = QEXEC_F_IS_SEARCH | QEXEC_F_SEND_SCORES | QEXEC_F_SEND_NOFIELDS |
                             QEXEC_F_RUN_IN_BACKGROUND | QEXEC_F_HAS_WITHCOUNT | QEXEC_OPTIMIZE |
                             QEXEC_FORMAT_DEFAULT | QEXEC_FORMAT_EXPAND;
  if ((reqflags & ~supported) || sorter->scoreTieBreakKey || !sorter->maxResults ||
      sorter->maxResults > SORTER_HEAP_INITIAL_CAPACITY) {
    return;
  }
  // RP_INDEX has value zero. Verify the actual constructor and read callback before casting.
  ResultProcessor *source = qctx->rootProc;
  if (!source || source->type != RP_INDEX || source->Free != rpQueryItFree ||
      source->Next != rpQueryItNext) {
    return;
  }
  const RPQueryIterator *root = (RPQueryIterator *)source;
  const QueryIterator *it = root->iterator;
  if (!root->hotBypass || root->rows != RootRows_IdOnly || root->querySlots ||
      root->sctx->maxVisibleDocId || it->type != UNION_ITERATOR || !it->ProjectBatch || it->atEOF ||
      it->lastDocId) {
    return;
  }

  // Leave the final loader and pager in place. The only input to the score sorter must be the
  // built-in scorer directly above the root, excluding normalizers and yielded-value loaders.
  rp = qctx->endProc;
  if (rp && ((rp->type == RP_LOADER && rp->Free == rploaderFree && rp->Next == rploaderNext) ||
             (rp->type == RP_SAFE_LOADER && rp->Free == rpSafeLoaderFree &&
              rp->Next == rpSafeLoaderNext_Accumulate))) {
    rp = rp->upstream;
  }
  if (rp && rp->type == RP_PAGER_LIMITER && rp->Free == rppagerFree &&
      rp->Next == rppagerNext_Skip) {
    rp = rp->upstream;
  }
  if (rp != &sorter->base) {
    return;
  }
  rp = rp->upstream;
  if (!rp || rp->type != RP_SCORER || rp->Free != rpscoreFree || rp->Next != rpscoreNext ||
      rp->upstream != source) {
    return;
  }
  const RPScorer *scorer = (const RPScorer *)rp;
  const ScoringFunctionArgs *args = &scorer->scorerCtx;
  if (scorer->scorer != BM25Std_Score || scorer->scoreKey || args->scrExp || args->qdata ||
      !args->indexStats.numDocs || !(args->indexStats.avgDocLen > 0) ||
      !isfinite(args->indexStats.avgDocLen)) {
    return;
  }

  // The flat union caches the sum of its leaf estimates. Avoid allocating per-leaf windows
  // for fewer than a page of postings or growing a large heap in the collector.
  RS_ASSERT(IndexSpec_IsReadLocked(root->sctx->spec));
  const DocTable *docs = &root->sctx->spec->docs;
  if (it->NumEstimated(it) < DOC_PAGES_PAGE_IDS || docs->ttl ||
      DocTable_HasPendingDeletions(docs) || slotCheckNeedsMetadata(root) ||
      !DocPages_CanBatch(docs->pages) || DocPages_HasExpirations(docs->pages)) {
    return;
  }
  sorter->base.Next = rpsortNext_Text;
}

static const RPLoader *RPLoader_GetProfileSource(const ResultProcessor *base) {
  RS_LOG_ASSERT(base->type == RP_LOADER || base->type == RP_SAFE_LOADER,
                "RPLoader profile requested for non-loader RP");
  if (base->type == RP_SAFE_LOADER) {
    return &((const RPSafeLoader *)base)->base_loader;
  }
  return (const RPLoader *)base;
}

void RPLoader_ReplyProfileFields(RedisModule_Reply *reply, const ResultProcessor *base) {
  const RPLoader *loader = RPLoader_GetProfileSource(base);
  if (loader->nkeys == 0) {
    return;
  }

  const LoadFieldProfile *fields = loader->profileFields;
  RS_LOG_ASSERT(fields, "profileFields must exist for explicit LOAD profile");

  RedisModule_ReplyKV_Array(reply, "Field loads profile");
  for (size_t ii = 0; ii < loader->nkeys; ++ii) {
    const RLookupKey *key = loader->keys[ii];
    const LoadFieldProfile *field = &fields[ii];
    const char *fieldName = RLookupKey_GetPath(key);
    if (!fieldName) {
      fieldName = RLookupKey_GetName(key);
    }
    if (!fieldName) {
      fieldName = "";
    }

    RedisModule_Reply_Map(reply);
    RedisModule_ReplyKV_StringBuffer(reply, "Field", fieldName, strlen(fieldName));
    RedisModule_ReplyKV_Double(reply, "Time",
                               rs_wall_clock_convert_ns_to_ms_d(field->load_time_ns));
    RedisModule_ReplyKV_LongLong(reply, "Results processed", field->load_count);
    RedisModule_Reply_MapEnd(reply);
  }
  RedisModule_Reply_ArrayEnd(reply);
}

// Consumes the input loader and returns a new safe loader that wraps it.
static ResultProcessor *RPSafeLoader_New_FromPlainLoader(RPLoader *loader) {
  RPSafeLoader *sl = rm_new(RPSafeLoader);

  // Copy the loader, move ownership of the keys
  sl->base_loader = *loader;
  sl->sctx = loader->sctx;
  rm_free(loader);

  // Reset the loader's buffer and state
  sl->BufferBlocks = NULL;
  sl->buffer_results_count = 0;
  sl->curr_result_index = 0;

  sl->last_buffered_rc = RS_RESULT_OK;
  sl->request = NULL;

  sl->base_loader.base.Next = rpSafeLoaderNext_Accumulate;
  sl->base_loader.base.Free = rpSafeLoaderFree;
  sl->base_loader.base.type = RP_SAFE_LOADER;
  return &sl->base_loader.base;
}

void SetLoadersForBG(QueryProcessingCtx *qctx) {
  ResultProcessor *cur = qctx->endProc;
  ResultProcessor dummyHead = { .upstream = cur };
  ResultProcessor *downstream = &dummyHead;
  while (cur) {
    if (cur->type == RP_LOADER) {
      cur = RPSafeLoader_New_FromPlainLoader((RPLoader *)cur);
      downstream->upstream = cur;
    } else if (cur->type == RP_SAFE_LOADER) {
      // If the pipeline was originally built with a safe loader and later got set to run on
      // the main thread, we keep the safe loader and only change the next function.
      // Now we need to change the next function back to the safe loader's next function.
      RS_ASSERT(cur->Next == rploaderNext);
      cur->Next = rpSafeLoaderNext_Accumulate;
      ((RPSafeLoader *)cur)->becomePlainLoader = false;
    }
    downstream = cur;
    cur = cur->upstream;
  }
  // Update the endProc to the new head in case it was changed
  qctx->endProc = dummyHead.upstream;
}

// Link the request sync context into every RP_SAFE_LOADER (and disk RP_DISK_ASYNC_LOADER) in the
// pipeline so they can perform the RETURN_STRICT GIL deadlock-avoidance handshake. Called on
// the BG worker for requests that use the aggregate-results sync protocol.
//
// The disk async loader (Rust `redisearch_disk` crate) uses the same handshake via
// `SearchDisk_AsyncLoader_SetSyncCtx` (see aggregate.h).
void RPSafeLoader_SetSyncCtx(QueryProcessingCtx *qctx, QueryRequest *request) {
  ResultProcessor *rp = qctx->endProc;
  while (rp) {
    if (rp->type == RP_SAFE_LOADER) {
      ((RPSafeLoader *)rp)->request = request;
    } else if (rp->type == RP_DISK_ASYNC_LOADER) {
      SearchDisk_AsyncLoader_SetSyncCtx(rp, request);
    }
    rp = rp->upstream;
  }
}

void SetLoadersForMainThread(QueryProcessingCtx *qctx) {
  ResultProcessor *rp = qctx->endProc;
  while (rp) {
    if (rp->type == RP_SAFE_LOADER) {
      // If the `Next` function is `rpSafeLoaderNext_Accumulate`, it means that the loader didn't
      // buffer any result yet (or was reset), so we can safely change it to `rploaderNext`.
      // Otherwise, we keep the `Next` function as is (rpSafeLoaderNext_Yield) and set the flag
      // `becomePlainLoader` to true, so the loader will become a plain loader after the buffer is
      // empty.
      if (rp->Next == rpSafeLoaderNext_Accumulate) {
        rp->Next = rploaderNext;
      }
      ((RPSafeLoader *)rp)->becomePlainLoader = true;
    }
    rp = rp->upstream;
  }
}

/*********************************************************************************/

static char *RPTypeLookup[RP_MAX] = {"Index",   "Loader",    "Threadsafe-Loader", "Scorer",
                                     "Sorter",  "Counter",   "Pager/Limiter",     "Highlighter",
                                     "Grouper", "Projector", "Filter",            "Profile",
                                     "Network", "Metrics Applier", "Key Name Loader", "Score Max Normalizer",
                                     "Vector Normalizer", "Hybrid Merger", "Threadsafe-Depleter", "Depleter",
                                     "Disk Async Loader"};

const char *RPTypeToString(ResultProcessorType type) {
  RS_LOG_ASSERT(type >= 0 && type < RP_MAX, "enum is out of range");
  return RPTypeLookup[type];
}

ResultProcessorType StringToRPType(const char *str) {
  for (int i = 0; i < RP_MAX; i++) {
    if (!strcmp(str, RPTypeLookup[i])) {
      return i;
    }
  }
  return RP_MAX;
}

////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////
/// Profile RP                                                               ///
////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////

typedef struct {
  ResultProcessor base;
  rs_wall_clock_ns_t profileTime;
  uint64_t profileCount;
} RPProfile;

static int rpprofileNext(ResultProcessor *base, SearchResult *r) {
  RPProfile *self = (RPProfile *)base;

  rs_wall_clock start;
  rs_wall_clock_init(&start);
  int rc = base->upstream->Next(base->upstream, r);
  self->profileTime += rs_wall_clock_elapsed_ns(&start);
  self->profileCount++;
  return rc;
}

static void rpProfileFree(ResultProcessor *base) {
  RPProfile *rp = (RPProfile *)base;
  rm_free(rp);
}

ResultProcessor *RPProfile_New(ResultProcessor *rp, QueryProcessingCtx *qctx) {
  RPProfile *rpp = rm_calloc(1, sizeof(*rpp));

  rpp->profileCount = 0;
  rpp->base.upstream = rp;
  rpp->base.parent = qctx;
  rpp->base.Next = rpprofileNext;
  rpp->base.Free = rpProfileFree;
  rpp->base.type = RP_PROFILE;

  return &rpp->base;
}

rs_wall_clock_ns_t RPProfile_GetTime(ResultProcessor *rp) {
  if (rp->upstream && rp->upstream->type == RP_SAFE_DEPLETER) {
    return RPSafeDepleter_GetDepletionTime(rp->upstream);
  } else if (rp->upstream && rp->upstream->type == RP_DEPLETER) {
    return RPDepleter_GetDepletionTime(rp->upstream);
  } else {
    return ((RPProfile *)rp)->profileTime;
  }
}

uint64_t RPProfile_GetCount(ResultProcessor *rp) {
  RPProfile *self = (RPProfile *)rp;
  return self->profileCount;
}

void RPProfile_IncrementCount(ResultProcessor *rp) {
  RPProfile *self = (RPProfile *)rp;
  self->profileCount++;
}

void Profile_AddRPs(QueryProcessingCtx *qctx) {
  ResultProcessor *cur = qctx->endProc = RPProfile_New(qctx->endProc, qctx);
  while (cur && cur->upstream) {
    cur = cur->upstream;
    if (cur->upstream) {  // Only add profile RP if there's another RP upstream
      cur->upstream = RPProfile_New(cur->upstream, qctx);
      cur = cur->upstream;
    }
  }
}

 /*******************************************************************************************************************
   *  Max Score Normalizer Result Processor
   *
   * This result processor normalizes the scores of search results using division by
   * the max score. It gathers all results from the upstream processor, finds the
   * maximum score, and divides each score by the maximum. This ensures that all scores
   * fall within the range [0, 1].
   *
   * The processor works in two phases:
   * 1. Accumulation: Gather all results from upstream and find the max score.
   * 2. Yield: Normalize each result's score by division with the max score, then pass
   *    it downstream.
  *******************************************************************************************************************/
 typedef struct {
   ResultProcessor base;
   // Stores the max value found (if needed in the future)
   double maxValue;
   const RLookupKey *scoreKey;
   SearchResult *pooledResult;
   arrayof(SearchResult *) pool;
   bool stopped;
 } RPMaxScoreNormalizer;


 static void RPMaxScoreNormalizer_Free(ResultProcessor *base) {
   RPMaxScoreNormalizer *self = (RPMaxScoreNormalizer *)base;
   array_free_ex(self->pool, srDtor(*(char **)ptr));
   srDtor(self->pooledResult);
   rm_free(self);
 }

 static int RPMaxScoreNormalizer_Yield(ResultProcessor *rp, SearchResult *r){
   RPMaxScoreNormalizer* self = (RPMaxScoreNormalizer*)rp;
   size_t length = array_len(self->pool);
   if (length == 0) {
    // We've already yielded all results, return EOF
    int ret = self->stopped ? RS_RESULT_STOPPED : RS_RESULT_EOF;
    self->stopped = false;
    return ret;
   }
  SearchResult *poppedResult = array_pop(self->pool);
  SearchResult_Override(r, poppedResult);
  rm_free(poppedResult);
  double oldScore = SearchResult_GetScore(r);
  if (self->maxValue != 0) {
    SearchResult_SetScore(r, SearchResult_GetScore(r) / self->maxValue);
  }
  if (self->scoreKey) {
    RLookup_WriteOwnKey(self->scoreKey, SearchResult_GetRowDataMut(r), RSValue_NewNumber(SearchResult_GetScore(r)));
  }
  EXPLAIN(SearchResult_GetScoreExplainMut(r),
        "Final BM25STD.NORM: %.2f = Original Score: %.2f / Max Score: %.2f",
        SearchResult_GetScore(r), oldScore, self->maxValue);
  return RS_RESULT_OK;
 }

 // The accumulation stopped: under RETURN the pooled rows are normalized by the max seen so far.
 static int RPMaxScoreNormalizer_Stopped(ResultProcessor *rp, SearchResult *r) {
   if (RP_StopPolicy(rp) != TimeoutPolicy_Return) {
     return RS_RESULT_STOPPED;
   }
   ((RPMaxScoreNormalizer *)rp)->stopped = true;
   RP_HoldStop(rp);
   rp->Next = RPMaxScoreNormalizer_Yield;
   return rp->Next(rp, r);
 }

static int RPMaxScoreNormalizerNext_innerLoop(ResultProcessor *rp, SearchResult *r) {
  RPMaxScoreNormalizer *self = (RPMaxScoreNormalizer *)rp;
  // get the next result from upstream. `self->pooledResult` is expected to be empty and allocated.
  int rc = rp->upstream->Next(rp->upstream, self->pooledResult);
  // if our upstream has finished - just change the state to not accumulating, and yield
  if (rc == RS_RESULT_EOF) {
    rp->Next = RPMaxScoreNormalizer_Yield;
    return rp->Next(rp, r);
  } else if (rc == RS_RESULT_STOPPED) {
    return RPMaxScoreNormalizer_Stopped(rp, r);
  } else if (rc != RS_RESULT_OK) {
    return rc;
  }

  self->maxValue = MAX(self->maxValue, SearchResult_GetScore(self->pooledResult));
  // The pooled result outlives the upstream iterator's `it->current` slot;
  // preserve or drop the borrowed RSIndexResult before storing in the pool.
  SearchResult_BufferIndexResult(rp, self->pooledResult);
  array_ensure_append_1(self->pool, self->pooledResult);

  // we need to allocate a new result for the next iteration
  self->pooledResult = rm_calloc(1, sizeof(*self->pooledResult));
  *self->pooledResult = SearchResult_New();
  if (RP_FillShouldStop(rp)) {
    return RPMaxScoreNormalizer_Stopped(rp, r);
  }
  return RESULT_QUEUED;
}

static int RPMaxScoreNormalizer_Accum(ResultProcessor *rp, SearchResult *r) {
  RPMaxScoreNormalizer *self = (RPMaxScoreNormalizer *)rp;
  uint32_t chunkLimit = rp->parent->resultLimit;
  rp->parent->resultLimit = UINT32_MAX; // we want to accumulate all results
  int rc;
  while ((rc = RPMaxScoreNormalizerNext_innerLoop(rp, r)) == RESULT_QUEUED) {};
  rp->parent->resultLimit = chunkLimit; // restore the limit
  return rc;
}

 /* Create a new Max Collector processor */
 ResultProcessor *RPMaxScoreNormalizer_New(const RLookupKey *rlk) {
  RPMaxScoreNormalizer *ret = rm_calloc(1, sizeof(*ret));
  ret->pooledResult = rm_calloc(1, sizeof(*ret->pooledResult));
  *ret->pooledResult = SearchResult_New();
  ret->pool = array_new(SearchResult*, 0);
  ret->base.Next = RPMaxScoreNormalizer_Accum;
  ret->base.Free = RPMaxScoreNormalizer_Free;
  ret->base.type = RP_MAX_SCORE_NORMALIZER;
  ret->scoreKey = rlk;
  return &ret->base;
}

/*******************************************************************************************************************
 *  Vector Normalizer Result Processor
 *
 * Normalizes vector distance scores using a provided normalization function.
 * Processes results immediately without accumulation, unlike RPMaxScoreNormalizer.
 * The normalization function is provided during construction by pipeline construction logic.
 *******************************************************************************************************************/

typedef struct {
  ResultProcessor base;
  VectorNormFunction normFunc;
  const RLookupKey *scoreKey;   // score field
} RPVectorNormalizer;

static int RPVectorNormalizer_Next(ResultProcessor *rp, SearchResult *r) {
  RPVectorNormalizer *self = (RPVectorNormalizer *)rp;

  // Get next result from upstream
  int rc = rp->upstream->Next(rp->upstream, r);
  if (rc != RS_RESULT_OK) {
    return rc;
  }

  // Apply normalization to the score
  double normalizedScore = 0.0;
  RSValue *distanceValue = RLookupRow_Get(self->scoreKey, SearchResult_GetRowData(r));
  if (distanceValue) {
    double originalScore = 0.0;
    if (RSValue_ToNumber(distanceValue, &originalScore)) {
      normalizedScore = self->normFunc(originalScore);
    }
  }
  SearchResult_SetScore(r, normalizedScore);

  // Update distance field
  if (self->scoreKey) {
    RLookup_WriteOwnKey(self->scoreKey, SearchResult_GetRowDataMut(r), RSValue_NewNumber(normalizedScore));
  }
  return RS_RESULT_OK;
}

static void RPVectorNormalizer_Free(ResultProcessor *rp) {
  RPVectorNormalizer *self = (RPVectorNormalizer *)rp;
  rm_free(self);
}

/* Create a new Vector Normalizer processor */
ResultProcessor *RPVectorNormalizer_New(VectorNormFunction normFunc, const RLookupKey *scoreKey) {
  RPVectorNormalizer *ret = rm_calloc(1, sizeof(*ret));

  ret->normFunc = normFunc;
  ret->base.Next = RPVectorNormalizer_Next;
  ret->base.Free = RPVectorNormalizer_Free;
  ret->base.type = RP_VECTOR_NORMALIZER;
  ret->scoreKey = scoreKey;

  return &ret->base;
}

/*******************************************************************************************************************
 *  Safe Depleter Result Processor
 *
 *  The RPSafeDepleter result processor offloads the task of consuming all results from
 *  its upstream processor into a background thread, storing them in an internal
 *  array. The launcher resolves every depleter's fate before its first Next()
 *  call: it schedules the background job (in bulk via RPSafeDepleter_DepleteAll,
 *  or one at a time via RPSafeDepleter_StartDepletion) or marks the depleter
 *  timed out (RPSafeDepleter_MarkTimedOut). While the background thread is
 *  running, calls to Next() wait on a shared condition variable and return
 *  RS_RESULT_DEPLETING. The thread can be awakened either by its own depleting
 *  thread completing or by another RPSafeDepleter's thread signaling completion.
 *  Once depleting is complete for this processor, Next() yields results one by
 *  one from the internal array, and finally returns the last return code from
 *  the upstream.
 *  NOTE: Currently the recommended number of upstreams is 2. Using more may
 *  induce performance issues, until a more robust mechanism is implemented.
 *******************************************************************************************************************/

typedef struct {
  ResultProcessor base;                // Base result processor struct
  // Used only on the depleting thread (the sub-pipeline runs there, and so
  // does its locking); the Next-calling thread needs no context of its own —
  // launch and timeout decisions belong to the launcher.
  RedisSearchCtx *depletingThreadCtx;  // Upstream Search context - used by the depleting thread
  arrayof(SearchResult *) results;     // Array of pointers to SearchResult, filled by the depleting thread
  bool done_depleting;                 // Set to `true` when depleting is finished (under lock)
  size_t cur_idx;                      // Current index for yielding results
  RPStatus last_rc;                    // Last return code from upstream
  // True iff a background depletion job has been submitted to the pool and
  // will eventually call SignalDone(). Flips false->true exactly once, in
  // RPSafeDepleter_StartDepletionThread; MarkTimedOut leaves it false.
  // Read-only after the launcher's decision until Free().
  //
  // Drives WaitForCompletion: false means "nothing to wait for, return"; true
  // means "block on done_depleting".
  bool depletion_scheduled;
  StrongRef sync_ref;                  // Reference to shared synchronization object (DepleterSync)
  rs_wall_clock_ns_t depletionTime;    // Time spent depleting in the background thread (nanoseconds)
  redisearch_thpool_t *pool;           // Thread pool used for depletion jobs
} RPSafeDepleter;

/*
 * Shared synchronization object for all RPSafeDepleter instances of a pipeline:
 * the pipeline thread should wake up once ANY depleter finishes depleting.
 */
typedef struct {
  pthread_cond_t cond;
  pthread_mutex_t mutex;
  uint32_t num_depleters;  // Number of depleters to sync
} DepleterSync;

// Free function for DepleterSync
static void DepleterSync_Free(void *obj) {
  DepleterSync *sync = (DepleterSync *)obj;
  pthread_cond_destroy(&sync->cond);
  pthread_mutex_destroy(&sync->mutex);
  rm_free(sync);
}

// Create a new shared sync object for a pipeline
StrongRef DepleterSync_New(uint32_t num_depleters) {
  DepleterSync *sync = rm_calloc(1, sizeof(DepleterSync));
  pthread_cond_init(&sync->cond, NULL);
  pthread_mutex_init(&sync->mutex, NULL);
  sync->num_depleters = num_depleters;
  return StrongRef_New(sync, DepleterSync_Free);
}

/**
 * Clear RPSafeDepleter results array
 */
static void RPSafeDepleter_ClearResults(RPSafeDepleter *self) {
  array_free_ex(self->results, srDtor(*(SearchResult**)ptr));
  self->results = array_new(SearchResult*, 0);
  self->cur_idx = 0;
}

/**
 * Signal that depleting is done for this RPSafeDepleter.
 * Sets done_depleting to true and broadcasts to hybrid merger and waiting depleters.
 * Must be called when the depleter has finished processing (successfully or with error).
 */
static inline void RPSafeDepleter_SignalDone(RPSafeDepleter *self, DepleterSync *sync) {
  pthread_mutex_lock(&sync->mutex);
  self->done_depleting = true;
  pthread_cond_broadcast(&sync->cond);
  pthread_mutex_unlock(&sync->mutex);
}

/**
 * Destructor
 */
static void RPSafeDepleter_Free(ResultProcessor *base) {
  RPSafeDepleter *self = (RPSafeDepleter *)base;
  array_free_ex(self->results, srDtor(*(SearchResult**)ptr));
  StrongRef_Release(self->sync_ref);
  rm_free(self);
}

/**
 * Get the depletion time for RPSafeDepleter.
 * This is the time spent in the background thread depleting upstream results.
 */
rs_wall_clock_ns_t RPSafeDepleter_GetDepletionTime(const ResultProcessor *base) {
  const RPSafeDepleter *self = (const RPSafeDepleter *)base;
  return self->depletionTime;
}

// Helper function for RPSafeDepleter_Deplete that does the actual work of depleting
static void RPSafeDepleter_DepleteFromUpstream(RPSafeDepleter *self) {
  RPStatus rc;

  // Deplete the pipeline into the `self->results` array. The sub-pipeline's
  // query iterator takes the spec read lock on this thread, like any query.
  SearchResult *r = rm_calloc(1, sizeof(*r));
  *r = SearchResult_New();
  while ((rc = self->base.upstream->Next(self->base.upstream, r)) == RS_RESULT_OK) {
    // Buffered SearchResults outlive the source iterator's `it->current`
    // slot; preserve or drop the borrowed RSIndexResult before buffering.
    SearchResult_BufferIndexResult(&self->base, r);
    array_append(self->results, r);
    r = rm_calloc(1, sizeof(*r));
    *r = SearchResult_New();
    // Check memory, and end at once on a stop whose policy discards the rows (an OOM stop under
    // ON_OOM FAIL). Under a RETURN policy the upstream ends the rows. The blocked-client flag is
    // read here because a filled sorter yields from its heap without checking it, and the
    // timeout callback waits for this drain; the wall-clock deadline is the upstream's own check.
    if (RP_FillShouldStop(&self->base) ||
        QueryRequestLimits_IsBlockedClientTimedOut(self->depletingThreadCtx->limits)) {
      rc = RS_RESULT_STOPPED;
      break;
    }
  }
  // A non-OK upstream may still have written to `r` (e.g. a Counter fills and
  // clears it, which keeps the row's capacity), so destroy rather than just free.
  SearchResult_Destroy(r);
  rm_free(r);

  // Save the last return code from the upstream.
  self->last_rc = rc;
  if (rc == RS_RESULT_STOPPED) {
    // A blocked-client timeout wins over an OOM stop, so it records no OOM cut.
    if (!QueryRequestLimits_IsBlockedClientTimedOut(self->depletingThreadCtx->limits)) {
      RP_HoldStop(&self->base);
    }
  }

  // A stop (a timeout or an OOM stop) under a FAIL policy replies no rows, so clear them now
  if (rc == RS_RESULT_STOPPED && RP_StopPolicy(&self->base) == TimeoutPolicy_Fail) {
    RPSafeDepleter_ClearResults(self);
  }

#ifdef ENABLE_ASSERT
  array_foreach(self->results, row, SearchResult_AssertMayOutliveLock(row));
#endif
  // A sub-pipeline that stops before its query iterator reaches EOF leaves the
  // iterator's read lock held on this pool thread.
  QITR_SuspendRootIterator(self->base.parent);
  IndexSpec_Unlock(self->depletingThreadCtx->spec);
}

/**
 * Background thread function: consumes all results from upstream and stores them in the results array.
 *
 * Checks for timeout before starting execution and, while depleting, polls the
 * blocked-client timeout flag each iteration (the wall-clock deadline is still
 * handled by the upstream's own checks) so the background thread exits promptly.
 * Signals completion by setting done_depleting to `true` and broadcasting to condition variable.
 */
static void RPSafeDepleter_Deplete(void *arg) {
  IndexSpec_AssertLockNotHeld();
  RPSafeDepleter *self = (RPSafeDepleter *)arg;
  DepleterSync *sync = (DepleterSync *)StrongRef_Get(self->sync_ref);

  // Start timing the depletion
  rs_wall_clock depletionStart;
  rs_wall_clock_init(&depletionStart);

  // Check if a timeout or a memory stop already fired before starting execution.
  QueryRequestLimits *limits = self->depletingThreadCtx->limits;
  bool stopped = QueryRequestLimits_ShouldStopExact(limits);
  if (!stopped) {
    RPSafeDepleter_DepleteFromUpstream(self);
  } else {
    // Stopped before starting - no need to do any work
    self->last_rc = RS_RESULT_STOPPED;
  }

  // Record the depletion time
  self->depletionTime = rs_wall_clock_elapsed_ns(&depletionStart);

  IndexSpec_AssertLockNotHeld();
  // Signal completion
  RPSafeDepleter_SignalDone(self, sync);
}

/**
 * Next function for RPSafeDepleter.
 */
static int RPSafeDepleter_Next_Yield(ResultProcessor *base, SearchResult *r) {
  RPSafeDepleter *self = (RPSafeDepleter *)base;

  // Depleting thread is done, it's safe to return the results.
  if (self->cur_idx == array_len(self->results)) {
    // We've reached the end of the array, return the last code from the upstream.
    int rc = self->last_rc;
    self->last_rc = RS_RESULT_EOF;
    return rc;
  }
  // Return the next result in the array.
  SearchResult *current = self->results[self->cur_idx];
  SearchResult_Override(r, current);    // Copy result data to output
  rm_free(current);
  self->results[self->cur_idx] = NULL;
  self->cur_idx++;
  return RS_RESULT_OK;
}

// Adds a depletion job to the configured thread pool.
// Sets `depletion_scheduled = true` before submitting so the flag is visible
// even if the BG worker preempts us and completes immediately after submit.
static inline void RPSafeDepleter_StartDepletionThread(RPSafeDepleter *self) {
  RS_ASSERT(!self->depletion_scheduled);
  self->depletion_scheduled = true;
  int rc = redisearch_thpool_add_work(self->pool, RPSafeDepleter_Deplete, self, THPOOL_PRIORITY_HIGH);
  RS_ASSERT_ALWAYS(rc == 0);
}

// Must be called after sync->mutex was locked by the thread
static inline int RPSafeDepleter_WaitForDepletionToComplete(RPSafeDepleter *self, DepleterSync *sync) {
  // Check if depleting is already done.
  // We do this while holding the mutex so that we don't miss a signal.
  if (self->done_depleting == true) {
    self->base.Next = RPSafeDepleter_Next_Yield;
    return RS_RESULT_OK;
  }

  // Wait on condition variable for any safe depleter to signal completion
  pthread_cond_wait(&sync->cond, &sync->mutex);

  // Check if our specific thread is done after being woken up
  if (self->done_depleting == true) {
    // Our thread is done, switch to yield mode
    self->base.Next = RPSafeDepleter_Next_Yield;
    return RS_RESULT_OK;
  }

  // Our thread is not done yet, but another safe depleter signaled completion
  // Return DEPLETING so downstream can check other safe depleters
  return RS_RESULT_DEPLETING;
}

/**
 * Next function for RPSafeDepleter.
 * Waits on the shared condition variable for any safe depleter to complete.
 * When woken up, checks if this safe depleter is done. If so, switches to yield mode.
 * If not, returns `RS_RESULT_DEPLETING` to allow downstream to check other safe depleters.
 */
static int RPSafeDepleter_Next_Dispatch(ResultProcessor *base, SearchResult *r) {
  RPSafeDepleter *self = (RPSafeDepleter *)base;
  // The launcher's decision (schedule or mark timed out) precedes any Next
  // call; waiting on an unscheduled depleter would block forever on a
  // completion signal no BG worker will ever send.
  RS_ASSERT(self->depletion_scheduled);

  DepleterSync *sync = (DepleterSync *)StrongRef_Get(self->sync_ref);
  pthread_mutex_lock(&sync->mutex);
  const int rc = RPSafeDepleter_WaitForDepletionToComplete(self, sync);
  pthread_mutex_unlock(&sync->mutex);
  if (rc == RS_RESULT_OK) {
    return base->Next(base, r);
  }
  return rc;
}

/**
 * Constructs a new RPSafeDepleter processor. Consumes the StrongRef given.
 * The pool argument selects which thread pool depletion jobs are submitted to.
 */
ResultProcessor *RPSafeDepleter_New(StrongRef sync_ref, RedisSearchCtx *depletingThreadCtx, redisearch_thpool_t *pool) {
  RS_ASSERT(depletingThreadCtx && depletingThreadCtx->limits);
  RPSafeDepleter *ret = rm_calloc(1, sizeof(*ret));
  ret->results = array_new(SearchResult*, 0);
  ret->base.Next = RPSafeDepleter_Next_Dispatch;
  ret->base.Free = RPSafeDepleter_Free;
  ret->base.type = RP_SAFE_DEPLETER;
  ret->sync_ref = sync_ref;
  ret->depletingThreadCtx = depletingThreadCtx;
  ret->depletionTime = 0;  // Initialize depletion time to 0
  ret->pool = pool;
  // Make sure the sync reference is valid
  RS_LOG_ASSERT(StrongRef_Get(sync_ref), "Invalid sync reference");
  RS_LOG_ASSERT(pool, "Invalid thread pool");
  return &ret->base;
}

void RPSafeDepleter_StartDepletion(ResultProcessor *base) {
  RS_ASSERT(base->type == RP_SAFE_DEPLETER);
  RPSafeDepleter_StartDepletionThread((RPSafeDepleter *)base);
}

void RPSafeDepleter_MarkTimedOut(ResultProcessor *base) {
  RS_ASSERT(base->type == RP_SAFE_DEPLETER);
  RPSafeDepleter *self = (RPSafeDepleter *)base;
  RS_ASSERT(!self->depletion_scheduled);
  // depletion_scheduled stays false: WaitForCompletion has no signal to wait
  // for, and Next yields RS_RESULT_STOPPED immediately.
  self->last_rc = RS_RESULT_STOPPED;
  base->Next = RPSafeDepleter_Next_Yield;
}

void RPSafeDepleter_WaitForCompletion(ResultProcessor *base) {
  RS_ASSERT(base->type == RP_SAFE_DEPLETER);
  const RPSafeDepleter *self = (RPSafeDepleter *)base;
  // No BG depletion job in flight: nothing to wait for.
  if (!self->depletion_scheduled) {
    return;
  }
  DepleterSync *sync = (DepleterSync *)StrongRef_Get(self->sync_ref);
  RS_ASSERT(sync);
  pthread_mutex_lock(&sync->mutex);
  while (!self->done_depleting) {
    // Broadcast wakes us up on every depleter's completion; loop until ours
    // is the one that finished.
    pthread_cond_wait(&sync->cond, &sync->mutex);
  }
  pthread_mutex_unlock(&sync->mutex);
}

static inline bool verifyInvariants(arrayof(ResultProcessor*) safeDepleters, DepleterSync** outSync) {
  DepleterSync *sync = NULL;
  size_t count = array_len(safeDepleters);
  for (size_t i = 0; i < count; i++) {
    RPSafeDepleter *safeDepleter = (RPSafeDepleter*)safeDepleters[i];
    DepleterSync *depleterSync = (DepleterSync *)StrongRef_Get(safeDepleter->sync_ref);
    if (sync && sync != depleterSync) {
      return false;
    }
    // Bulk launch requires all depleters to be in the fresh unscheduled state —
    // no Next call yet, no prior StartDepletion call.
    if (safeDepleter->depletion_scheduled) {
      return false;
    }
    sync = depleterSync;
  }
  if (sync->num_depleters != count) {
    return false;
  }
  *outSync = sync;
  return true;
}

// Block until every safe depleter in the group has finished depleting (its BG
// job has run to completion, successfully or not). Safe to call in any state —
// already-consumed and never-consumed depleters alike — and after it returns,
// no background thread touches the group's buffers. There is no timeout
// handling here: each depleter observes its own deadline and stops on its own.
void RPSafeDepleter_JoinAll(arrayof(ResultProcessor*) safeDepleters) {
  const size_t count = array_len(safeDepleters);
  if (count == 0) {
    return;
  }
  DepleterSync *sync = (DepleterSync *)StrongRef_Get(((RPSafeDepleter *)safeDepleters[0])->sync_ref);
  pthread_mutex_lock(&sync->mutex);
  for (size_t i = 0; i < count; i++) {
    RPSafeDepleter *safeDepleter = (RPSafeDepleter*)safeDepleters[i];
    // done_depleting is monotonic and set under the mutex, so waiting on the
    // shared cond until it flips cannot miss the signal.
    while (!safeDepleter->done_depleting) {
      pthread_cond_wait(&sync->cond, &sync->mutex);
    }
  }
  pthread_mutex_unlock(&sync->mutex);
}

/*
* Launch the safe depleters group, without waiting for depletion to finish:
* 0. Some sanity checks, will return an error if it detected an invalid state
* 1. It will start a thread for every safe depleter
* On RS_RESULT_OK, depletion is still in flight; each depleter's Next waits
* for its own completion, so consumers observe results in completion order.
*/
int RPSafeDepleter_StartAll(arrayof(ResultProcessor*) safeDepleters, QueryError *status) {
  // The caller waits for the depleters, which may wait for a pool thread, a
  // spec lock and the GIL. Holding the spec lock across that wait lets a writer
  // that holds the GIL close a cycle.
  IndexSpec_AssertLockNotHeld();
  DepleterSync *sync = NULL;
  // Verify we are in a sane state before starting the depletion process
  if (!verifyInvariants(safeDepleters, &sync)) {
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_SAFE_DEPLETER_FAILURE, "Failed to start background depletion");
    return RS_RESULT_ERROR;
  }

  // TODO: Check timeout before attempting to start threads
  // This would lead to returning an error from one of the shards, maybe failing the entire command
  // (which is not the expected behavior when ON_TIMEOUT is set to RETURN)

  const size_t count = array_len(safeDepleters);
  // Start all depleting threads. StartDepletionThread flips
  // depletion_scheduled to true for each.
  for (size_t i = 0; i < count; i++) {
    RPSafeDepleter* safeDepleter = (RPSafeDepleter*)safeDepleters[i];
    RPSafeDepleter_StartDepletionThread(safeDepleter);
  }

  return RS_RESULT_OK;
}

/*
* RPSafeDepleter_StartAll, then wait for the depletion to complete in all the
* safe depleters. The function returns only after all the depletion threads
* finished running; errors take priority over timeouts in the aggregated
* return code.
*/
int RPSafeDepleter_DepleteAll(arrayof(ResultProcessor*) safeDepleters, QueryError *status) {
  int rc = RPSafeDepleter_StartAll(safeDepleters, status);
  if (rc != RS_RESULT_OK) {
    return rc;
  }

  RPSafeDepleter_JoinAll(safeDepleters);

  // Check each depleter's final status for errors or timeouts.
  // Errors take priority over timeouts.
  const size_t count = array_len(safeDepleters);
  bool anyTimedOut = false;
  for (size_t i = 0; i < count; i++) {
    const RPSafeDepleter *safeDepleter = (RPSafeDepleter *)safeDepleters[i];
    if (safeDepleter->last_rc == RS_RESULT_ERROR) {
      return RS_RESULT_ERROR;
    } else if (safeDepleter->last_rc == RS_RESULT_STOPPED) {
      anyTimedOut = true;
    }
  }

  if (anyTimedOut) {
    return RS_RESULT_STOPPED;
  }

  return RS_RESULT_OK;
}

// Wrapper for HybridSearchResult destructor to match dictionary value destructor signature
static void hybridSearchResultValueDestructor(void *privdata, void *obj) {
  HybridSearchResult_Free((HybridSearchResult*)obj);
}

// Binary-safe document key -> HybridSearchResult mapping
dictType dictTypeHybridSearchResult = {
    .hashFunction = rstringHashFunction,
    .keyDup = rstringKeyDup,
    .valDup = NULL,
    .keyCompare = rstringKeyCompare,
    .keyDestructor = stringsKeyDestructor,
    .valDestructor = hybridSearchResultValueDestructor,
};

 /*******************************************************************************************************************
  *  Hybrid Merger Result Processor
  *
  * This result processor merges results from two upstream processors using a hybrid scoring function.
  * It takes results from both upstreams and applies the provided function to combine their scores.
  *******************************************************************************************************************/
 typedef struct {
 ResultProcessor base;
 RedisSearchCtx *sctx;

 HybridScoringContext *hybridScoringCtx;  // Store by pointer - RPHybridMerger is responsible for freeing it
 ResultProcessor **upstreams;     // Dynamic array of upstream processors
 size_t numUpstreams;             // Number of upstream processors
 dict *hybridResults;             // keyPtr -> HybridSearchResult mapping
 dictIterator *iterator;          // Iterator for yielding results
 const RLookupKey *scoreKey;      // Key for writing score as field when YIELD_SCORE_AS is specified
 const RLookupKey *docKey;        // Key for reading document key when dmd is not available
 RPStatus* upstreamReturnCodes;   // Final return codes from each upstream
 HybridLookupContext *lookupCtx;  // Lookup context for field merging
 HybridExplainContext *explainCtx; // EXPLAINSCORE wrapper context; NULL ⇒ no wrapping

} RPHybridMerger;

/* Generic helper function to check if any upstream has a specific return code */
static bool RPHybridMerger_HasReturnCode(const RPHybridMerger *self, int returnCode) {
  for (size_t i = 0; i < self->numUpstreams; i++) {
    if (self->upstreamReturnCodes[i] == returnCode) {
      return true;
    }
  }
  return false;
}

/* Whether an upstream ended on a stop that is not a memory stop: ApplyOomStop maps a memory stop,
 * so it is not reported as a timeout. */
static bool RPHybridMerger_TimedOut(const RPHybridMerger *self) {
  for (size_t i = 0; i < self->numUpstreams; i++) {
    const QueryProcessingCtx *parent = self->upstreams[i]->parent;
    if (self->upstreamReturnCodes[i] == RS_RESULT_STOPPED &&
        (!parent || !parent->limits || !QueryRequestLimits_IsMemoryStopped(parent->limits))) {
      return true;
    }
  }
  return false;
}

/* Helper function to check if any upstream errored */
static inline bool RPHybridMerger_Error(const RPHybridMerger *self) {
  return RPHybridMerger_HasReturnCode(self, RS_RESULT_ERROR);
}

/* Whether a stop ends the query without yielding: each stopped upstream applies its own
 * subquery's stop policy, so an OOM stop there follows ON_OOM. */
static bool RPHybridMerger_StopFails(const RPHybridMerger *self) {
  for (size_t i = 0; i < self->numUpstreams; i++) {
    // An upstream outside a pipeline (unit tests) applies the tail's policy.
    const ResultProcessor *upstream = self->upstreams[i]->parent ? self->upstreams[i] : &self->base;
    if (self->upstreamReturnCodes[i] == RS_RESULT_STOPPED &&
        RP_StopPolicy(upstream) == TimeoutPolicy_Fail) {
      return true;
    }
  }
  return false;
}

/* Helper function to store a result from an upstream into the hybrid merger's dictionary
  * @param r - the result to store
  * @param hybridResults - the dictionary to store the result in
  * @param upstreamIndex - the index of the upstream that provided the result
  * @param numUpstreams - the number of upstreams
  * @param score - used to override the result's score
 */
static bool hybridMergerStoreUpstreamResult(RPHybridMerger *self, SearchResult *r,
                                            size_t upstreamIndex, double score) {
  RLookupRow translated = RLookupRow_New();
  RLookupRow_WriteFieldsFrom(SearchResult_GetRowData(r),
                             self->lookupCtx->sourceLookups[upstreamIndex], &translated,
                             self->lookupCtx->tailLookup, self->lookupCtx->createMissingKeys);
  RLookupRow_Reset(SearchResult_GetRowDataMut(r));
  SearchResult_SetRowData(r, translated);

  const RSDocumentMetadata *dmd = SearchResult_GetDocumentMetadata(r);
  RString key;
  if (dmd && dmd->keyPtr) {
    key.s = DMD_KeyPtrLen(dmd, &key.n);
  } else {
    if (!self->docKey) {
      return false;
    }
    RSValue *docKeyValue = RLookupRow_Get(self->docKey, SearchResult_GetRowData(r));
    if (!docKeyValue) {
      return false;
    }
    key.s = RSValue_StringPtrLen(docKeyValue, &key.n);
    if (!key.s) {
      return false;
    }
  }

  HybridSearchResult *hybridResult = dictFetchValue(self->hybridResults, &key);
  if (!hybridResult) {
    hybridResult = HybridSearchResult_New(self->numUpstreams);
    dictAdd(self->hybridResults, &key, hybridResult);
  }

  SearchResult_SetScore(r, score);
  // The merger holds `r` in its dictionary across further upstream Reads;
  // preserve or drop the borrowed RSIndexResult so it does not dangle.
  SearchResult_BufferIndexResult(&self->base, r);
  HybridSearchResult_StoreResult(hybridResult, r, upstreamIndex);
  return true;
}

 /* Helper function to consume results from a single upstream */
 static int hybridMergerConsumeFromUpstream(RPHybridMerger *self, size_t maxResults, size_t upstreamIndex) {
   size_t consumed = 0;
   int rc = RS_RESULT_OK;
   SearchResult *r = rm_calloc(1, sizeof(*r));
   *r = SearchResult_New();
   ResultProcessor *upstream = self->upstreams[upstreamIndex];
   while (consumed < maxResults && (rc = upstream->Next(upstream, r)) == RS_RESULT_OK) {
       // A depleter yields its first row only after it finished, so ending the merge here leaves
       // no depleter thread running; the rest of the window is freed with the depleters.
       if (QueryMemory_Checkpoint(self->sctx->limits)) {
         break;
       }
       double score = SearchResult_GetScore(r);
       consumed++;
       if (self->hybridScoringCtx->scoringType == HYBRID_SCORING_RRF) {
         score = consumed;
       }
       if (hybridMergerStoreUpstreamResult(self, r, upstreamIndex, score)) {
         r = rm_calloc(1, sizeof(*r));
         *r = SearchResult_New();
       } else {
         SearchResult_Clear(r);
         --consumed; // avoid wrong rank in RRF
       }
   }
   // A cleared row keeps its capacity.
   SearchResult_Destroy(r);
   rm_free(r);
   return rc;
 }

 /* Yield phase - iterate through results and apply hybrid scoring */
static int RPHybridMerger_Yield(ResultProcessor *rp, SearchResult *r) {
  RPHybridMerger *self = (RPHybridMerger *)rp;

  RS_ASSERT(self->iterator);
  // Get next entry from iterator
  dictEntry *entry = dictNext(self->iterator);
  if (!entry) {
    // No more results to yield
    int ret = RPHybridMerger_TimedOut(self) ? RS_RESULT_STOPPED : RS_RESULT_EOF;
    return ret;
  } else if (QueryRequestLimits_IsMemoryStopped(self->sctx->limits) ||
             QueryRequestLimits_IsTimedOut(self->sctx->limits)) {
    // Stopped (a timeout or an OOM stop) before we could yield all results
    return RS_RESULT_STOPPED;
  }

  // Get the key and value before removing the entry
  void *key = dictGetKey(entry);
  HybridSearchResult *hybridResult = (HybridSearchResult*)dictGetVal(entry);
  RS_ASSERT(hybridResult);

  SearchResult *mergedResult = mergeSearchResults(hybridResult, self->hybridScoringCtx, self->lookupCtx, self->explainCtx);
  if (!mergedResult) {
    QueryError_SetError(rp->parent->err, QUERY_ERROR_CODE_GENERIC,
                        "Failed to merge hybrid subquery results");
    return RS_RESULT_ERROR;
  }

  // Override the output result with merged data
  SearchResult_Override(r, mergedResult);
  rm_free(mergedResult);

  // Add score as field if scoreKey is provided
  if (self->scoreKey) {
    RLookup_WriteOwnKey(self->scoreKey, SearchResult_GetRowDataMut(r), RSValue_NewNumber(SearchResult_GetScore(r)));
  }

  return RS_RESULT_OK;
 }

 /* Accumulation phase - consume window results from all upstreams */
 static int RPHybridMerger_Accum(ResultProcessor *rp, SearchResult *r) {
  RPHybridMerger *self = (RPHybridMerger *)rp;

  size_t window;
  if (self->hybridScoringCtx->scoringType == HYBRID_SCORING_RRF) {
    window = self->hybridScoringCtx->rrfCtx.window;
  } else {
    window = self->hybridScoringCtx->linearCtx.window;
  }

  bool *consumed = rm_calloc(self->numUpstreams, sizeof(bool));
  size_t numConsumed = 0;
  // Continuously try to consume from upstreams until all are consumed
  while (numConsumed < self->numUpstreams) {
    for (size_t i = 0; i < self->numUpstreams; i++) {
      if (consumed[i]) {
        continue;
      }
      int rc = hybridMergerConsumeFromUpstream(self, window, i);

      if (rc == RS_RESULT_DEPLETING) {
        // Upstream is still active but not ready to provide results. Skip to the next.
        continue;
      }

      // Store the final return code for this upstream
      self->upstreamReturnCodes[i] = rc;
      // Currently continues processing other upstreams.
      // No need for a timeout mechanism to stop its spawned thread before completion
      // assuming other threads would time out within the same timeout-counter interval
      consumed[i] = true;
      numConsumed++;
    }
  }

  // Free the consumed tracking array
  rm_free(consumed);

  if (RPHybridMerger_Error(self)) {
    return RS_RESULT_ERROR;
  } else if (RPHybridMerger_StopFails(self)) {
    // An upstream stopped (a timeout or an OOM stop) under a FAIL policy: end without yielding
    return RS_RESULT_STOPPED;
  }

  const bool memStopped = QueryRequestLimits_IsMemoryStopped(self->sctx->limits);
  if (memStopped) {
    // Fusing part of the window is not a prefix of the full result: the merge replies no rows,
    // and its entries are freed now.
    dictEmpty(self->hybridResults, NULL);
  }

  // Initialize iterator for yield phase
  self->iterator = dictGetIterator(self->hybridResults);

  // Update total results to reflect the number of unique documents we'll yield
  rp->parent->totalResults = dictSize(self->hybridResults);
  // Merged-doc count excludes upstream loader drops; clear the skip correction
  // (same invariant as the grouper).
  rp->parent->skippedResults = 0;

  // Switch to yield phase
  rp->Next = RPHybridMerger_Yield;
  // The stop ended the merge, an empty one included, so Yield's end of merge must not turn a stop
  // that lands after the last row into the reply's outcome.
  return memStopped ? RS_RESULT_STOPPED : rp->Next(rp, r);
 }

 /* Free function for RPHybridMerger */
 static void RPHybridMerger_Free(ResultProcessor *rp) {
   RPHybridMerger *self = (RPHybridMerger *)rp;

   // Free the iterator
   if (self->iterator) {
    dictReleaseIterator(self->iterator);
   }

   HybridScoringContext_Free(self->hybridScoringCtx);

   // Free the hybrid results dictionary (HybridSearchResult values automatically freed by destructor)
   dictRelease(self->hybridResults);

   // Free the upstreams array, the upstreams themselves are freed by the pipeline(e.g as a result of AREQ_Free)
   array_free(self->upstreams);

   // Free lookup context if it exists
   if (self->lookupCtx) {
     HybridLookupContext_Free(self->lookupCtx);
   }

   if (self->explainCtx) {
     HybridExplainContext_Free(self->explainCtx);
   }

   // Free the processor itself
   rm_free(self);
 }

 const RLookupKey *RPHybridMerger_GetScoreKey(ResultProcessor *rp) {
   if (!rp || rp->type != RP_HYBRID_MERGER) {
     return NULL;
   }
   RPHybridMerger *self = (RPHybridMerger *)rp;
   return self->scoreKey;
 }

 /* Create a new Hybrid Merger processor */
ResultProcessor *RPHybridMerger_New(RedisSearchCtx *sctx,
                                    HybridScoringContext *hybridScoringCtx,
                                    ResultProcessor **upstreams,
                                    size_t numUpstreams,
                                    const RLookupKey *docKey,
                                    const RLookupKey *scoreKey,
                                    RPStatus *subqueriesReturnCodes,
                                    HybridLookupContext *lookupCtx,
                                    HybridExplainContext *explainCtx) {
  RPHybridMerger *ret = rm_calloc(1, sizeof(*ret));

  RS_ASSERT(sctx && sctx->limits);
  ret->sctx = sctx;
  RS_ASSERT(numUpstreams > 0);
  ret->numUpstreams = numUpstreams;

  // Store the context by pointer - RPHybridMerger takes ownership and is responsible for freeing it
  RS_ASSERT(hybridScoringCtx);
  ret->hybridScoringCtx = hybridScoringCtx;

  // Store the scoreKey for writing scores as fields when YIELD_SCORE_AS is specified or __score otherwise
  ret->scoreKey = scoreKey;

  ret->docKey = docKey;

  ret->explainCtx = explainCtx;

  // Store reference to the hybrid request's subqueries return codes array
  RS_ASSERT(subqueriesReturnCodes);
  ret->upstreamReturnCodes = subqueriesReturnCodes;

  // Store lookup context for field merging (takes ownership)
  ret->lookupCtx = lookupCtx;

   // Since we're storing by pointer, the caller is responsible for memory management
   ret->upstreams = upstreams;
   ret->hybridResults = dictCreate(&dictTypeHybridSearchResult, NULL);

   size_t window;
   if (hybridScoringCtx->scoringType == HYBRID_SCORING_RRF) {
     window = hybridScoringCtx->rrfCtx.window;
   } else {
     window = hybridScoringCtx->linearCtx.window;
   }
   // WINDOW bounds consumption, not the number of documents that actually exist. Limit eager
   // allocation and let the dictionary grow as results arrive. Check before multiplying to avoid
   // overflow when computing the initial capacity.
   const size_t maxPresize = 65536;
   size_t initialSize = window > maxPresize / numUpstreams ? maxPresize : window * numUpstreams;
   dictExpand(ret->hybridResults, initialSize);

   ret->iterator = NULL;

   ret->base.type = RP_HYBRID_MERGER;
   ret->base.Next = RPHybridMerger_Accum;
   ret->base.Free = RPHybridMerger_Free;

   return &ret->base;
 }

 /*******************************************************************************************************************
 *  Debug only result processors
 *
 * *******************************************************************************************************************/

// Insert the result processor between the last result processor and its downstream result processor
static void addResultProcessor(QueryProcessingCtx *qctx, ResultProcessor *rp) {
  RS_ASSERT(qctx);
  RS_ASSERT(qctx->endProc);
  RS_ASSERT(rp);

  ResultProcessor *cur = qctx->endProc;
  ResultProcessor dummyHead = { .upstream = cur };
  ResultProcessor *downstream = &dummyHead;

  // Search for the last result processor
  while (cur) {
    if (!cur->upstream) {
      rp->parent = qctx;
      downstream->upstream = rp;
      rp->upstream = cur;
      break;
    }
    downstream = cur;
    cur = cur->upstream;
  }
  // Update the endProc to the new head in case it was changed
  qctx->endProc = dummyHead.upstream;
}

// Insert the result processor before the first occurrence of a specific RP type in the upstream
static bool addResultProcessorBeforeType(QueryProcessingCtx *qctx, ResultProcessor *rp, ResultProcessorType target_type) {
  ResultProcessor *cur = qctx->endProc;
  ResultProcessor *downstream = NULL;

  // Search for the target result processor type
  while (cur) {
    // Change downstream -> cur(type) -> cur->upstream
    // To: downstream -> rp -> cur(type) -> cur->upstream

    if (cur->type == target_type) {
      rp->parent = qctx;
      rp->upstream = cur;
      // Checking edge case: we are the first RP in the stream
      if (cur == qctx->endProc) {
        qctx->endProc = rp;
      } else {
        downstream->upstream = rp;
      }
      return true;
    }

    downstream = cur;
    cur = cur->upstream;
  }

  return false;
}

// Insert the result processor after the first occurrence of a specific RP type in the upstream
// Cannot be the last RP in the stream
static bool addResultProcessorAfterType(QueryProcessingCtx *qctx, ResultProcessor *rp, ResultProcessorType target_type) {
  ResultProcessor *cur = qctx->endProc;
  ResultProcessor *downstream = cur;

  bool found = false;

  // Search for the target result processor type
  while (cur) {
    // Change downstream -> cur(type) -> cur->upstream
    // To: downstream -> cur(type) -> rp-> cur->upstream
    if (cur->type == target_type) {
      if (!cur->upstream) {
        return false;
      }
      rp->upstream = cur->upstream;
      cur->upstream = rp;
      rp->parent = qctx;
      return true;
    }
    downstream = cur;
    cur = cur->upstream;
  }

  return false;
}

/*******************************************************************************************************************
 *  Timeout Processor - DEBUG ONLY
 *
 * returns timeout after N results, N >= 0.
 * If N is larger than the actual results, EOF is returned.
 *******************************************************************************************************************/

typedef struct {
  ResultProcessor base;
  uint32_t count;
  uint32_t remaining;
  RedisSearchCtx *sctx;
  bool clockOnly;
} RPTimeoutAfterCount;

static ResultProcessor *RPTimeoutAfterCount_New(size_t count, RedisSearchCtx *sctx,
                                                bool clockOnly);

static void RPTimeoutAfterCount_EnsureClock(RedisSearchCtx *sctx) {
  QueryRequestLimits *timeout = sctx->limits;
  if (timeout->timeout.kind == QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE) {
    return;
  }

  // TIMEOUT_AFTER_N simulates the legacy in-pipeline clock timeout even when
  // the request's configured production timeout is disabled or a cursor cycle reset it.
  *QueryRequestLimits_GetClockDeadlineForUpdate(timeout) = (struct timespec) {
    .tv_sec = (time_t)INT64_MAX,
  };
  timeout->timeout.source.clock.counter = 0;
}

/** For debugging purposes
 * Will add a result processor that will return timeout according to the results count specified.
 * @param results_count: number of results to return. should be greater equal 0.
 * The result processor will also change the query timing so further checks down the pipeline will also result in timeout.
 */
void PipelineAddTimeoutAfterCount(QueryProcessingCtx *qctx, RedisSearchCtx *sctx, size_t results_count) {
  ResultProcessor *RPTimeoutAfterCount = RPTimeoutAfterCount_New(results_count, sctx, false);
  addResultProcessor(qctx, RPTimeoutAfterCount);
}

void PipelineAddTimeoutAfterCountClock(QueryProcessingCtx *qctx, RedisSearchCtx *sctx, size_t results_count) {
  RPTimeoutAfterCount_EnsureClock(sctx);
  ResultProcessor *RPTimeoutAfterCount = RPTimeoutAfterCount_New(results_count, sctx, true);
  addResultProcessor(qctx, RPTimeoutAfterCount);
}

static void RPTimeoutAfterCount_SimulateTimeout(RedisSearchCtx *sctx) {
    QueryRequestLimits *timeout = sctx->limits;
    if (timeout->timeout.kind == QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT) {
      QueryRequestLimits_MarkTimedOut(timeout);
    } else {
      // Set the clock deadline to now for the RP up the chain to handle.
      struct timespec now;
      clock_gettime(CLOCK_MONOTONIC_RAW, &now);
      *QueryRequestLimits_GetClockDeadlineForUpdate(timeout) = now;
      // Force the next amortized caller to observe the simulated clock timeout.
      timeout->timeout.source.clock.counter = QUERY_REQUEST_TIMEOUT_COUNTER_LIMIT - 1;
    }
}

static int RPTimeoutAfterCount_Next(ResultProcessor *base, SearchResult *r) {
  RPTimeoutAfterCount *self = (RPTimeoutAfterCount *)base;
  if (self->clockOnly) {
    RPTimeoutAfterCount_EnsureClock(self->sctx);
  }

  // If we've reached COUNT:
  if (!self->remaining) {
    QueryRequestLimits *timeout = self->sctx->limits;
    QueryRequestTimeoutKind previousKind = timeout->timeout.kind;
    struct timespec previousDeadline = {0};
    uint8_t previousCounter = 0;
    bool previousBlockedClientTimedOut = false;
    if (previousKind == QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE) {
      previousDeadline = *QueryRequestLimits_GetClockDeadline(timeout);
      previousCounter = timeout->timeout.source.clock.counter;
    } else if (previousKind == QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT) {
      previousBlockedClientTimedOut =
          RS_AtomicBoolLoadRelaxed(QueryRequestLimits_GetBlockedClientFlag(timeout));
    }
    RPTimeoutAfterCount_SimulateTimeout(self->sctx);

    int rc = base->upstream->Next(base->upstream, r);
    if (rc == RS_RESULT_STOPPED) {
      // reset the counter for the next run in cursor mode
      self->remaining = self->count;
    }

    // Do not affect timeout checks after this Next call; restore the source and its value.
    if (previousKind == QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE) {
      *QueryRequestLimits_GetClockDeadlineForUpdate(timeout) = previousDeadline;
      timeout->timeout.source.clock.counter = previousCounter;
    } else if (previousKind == QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT) {
      RS_AtomicBoolStoreRelaxed(QueryRequestLimits_GetBlockedClientFlag(timeout),
                                previousBlockedClientTimedOut);
    } else {
      QueryRequestLimits_Reset(timeout);
    }
    return rc;
  }

  self->remaining--;
  return base->upstream->Next(base->upstream, r);
}

static void RPTimeoutAfterCount_Free(ResultProcessor *base) {
  rm_free(base);
}

static ResultProcessor *RPTimeoutAfterCount_New(size_t count, RedisSearchCtx *sctx,
                                                bool clockOnly) {
  RPTimeoutAfterCount *ret = rm_calloc(1, sizeof(RPTimeoutAfterCount));
  ret->count = count;
  ret->remaining = count;
  ret->sctx = sctx;
  ret->clockOnly = clockOnly;
  ret->base.type = RP_TIMEOUT;
  ret->base.Next = RPTimeoutAfterCount_Next;
  ret->base.Free = RPTimeoutAfterCount_Free;

  return &ret->base;
}

typedef struct {
  ResultProcessor base;
} RPCrash;

static void RPCrash_Free(ResultProcessor *base) {
  rm_free(base);
}

static int RPCrash_Next(ResultProcessor *base, SearchResult *r) {
  RPCrash *self = (RPCrash *)base;
  abort();
  return base->upstream->Next(base->upstream, r);
}

static int RPCrash_NextInRust(ResultProcessor *base, SearchResult *r) {
  RPCrash *self = (RPCrash *)base;
  CrashInRust();
  return base->upstream->Next(base->upstream, r);
}

ResultProcessor *RPCrash_New(enum CrashLocation location) {
  RPCrash *ret = rm_calloc(1, sizeof(RPCrash));
  switch (location) {
    case CRASH_IN_C:
      ret->base.type = RP_CRASH;
      ret->base.Next = RPCrash_Next;
      ret->base.Free = RPCrash_Free;
      return &ret->base;
    case CRASH_IN_RUST:
      ret->base.type = RP_CRASH_IN_RUST;
      ret->base.Next = RPCrash_NextInRust;
      ret->base.Free = RPCrash_Free;
      return &ret->base;
    default:
        rm_free(ret);
        RedisModule_Log(RSDummyContext, "warning", "Invalid CrashLocation enum value");
        abort();
  }
}

void PipelineAddCrash(struct AREQ *r, enum CrashLocation location) {
  ResultProcessor *crash = RPCrash_New(location);
  addResultProcessor(AREQ_QueryProcessingCtx(r), crash);
}

/*******************************************************************************************************************
 *  Pause Processor - DEBUG ONLY
 *
 * Pauses the query after N results, N >= 0.
 *******************************************************************************************************************/
typedef struct {
  ResultProcessor base;
  uint32_t count;
  uint32_t remaining;
} RPPauseAfterCount;

bool PipelineAddPauseRPcount(QueryProcessingCtx *qctx, size_t results_count, bool before, ResultProcessorType rp_type, QueryError *status) {
  ResultProcessor *RPPauseAfterCount = RPPauseAfterCount_New(results_count);

  if (!RPPauseAfterCount) {
    // Set query error
    QueryError_SetError(status, QUERY_ERROR_CODE_GENERIC, "Failed to create pause RP or another debug RP is already set");
    return false;
  }

  bool success = false;
  if (before) {
    success = addResultProcessorBeforeType(qctx, RPPauseAfterCount, rp_type);
  } else {
    success = addResultProcessorAfterType(qctx, RPPauseAfterCount, rp_type);
  }
  // Free if failed
  if (!success) {
    RPPauseAfterCount->Free(RPPauseAfterCount);
    QueryError_SetWithoutUserDataFmt(status, QUERY_ERROR_CODE_GENERIC, "%s RP type not found in stream or tried to insert after last RP", RPTypeToString(rp_type));
  }
  return success;

}

static void RPPauseAfterCount_Pause(RPPauseAfterCount *self) {

  QueryDebugCtx_SetPause(true);
  while (QueryDebugCtx_IsPaused()) { // volatile variable
    usleep(1000);
  }
}

static int RPPauseAfterCount_Next(ResultProcessor *base, SearchResult *r) {
  RPPauseAfterCount *self = (RPPauseAfterCount *)base;

  // If we've reached COUNT:
  if (!self->remaining) {
    RPPauseAfterCount_Pause(self);
  }

  self->remaining--;
  return base->upstream->Next(base->upstream, r);
}

static void RPPauseAfterCount_Free(ResultProcessor *base) {
  RS_LOG_ASSERT(QueryDebugCtx_GetDebugRP() == base, "Freed debug RP tried to change DebugCTX debugRP but it's not the current debug RP");
  rm_free(base);
  QueryDebugCtx_SetDebugRP(NULL);
}

ResultProcessor *RPPauseAfterCount_New(size_t count) {

  // Validate no other debug RP is set
  // If so, don't set it and return NULL
  if (QueryDebugCtx_HasDebugRP()) {
    return NULL;
  }

  RPPauseAfterCount *ret = rm_calloc(1, sizeof(RPPauseAfterCount));
  ret->count = count;
  ret->remaining = count;
  ret->base.type = RP_PAUSE;
  ret->base.Next = RPPauseAfterCount_Next;
  ret->base.Free = RPPauseAfterCount_Free;

  QueryDebugCtx_SetDebugRP(&ret->base);

  return &ret->base;
}

/*******************************************************************************************************************
 *  Depleter Result Processor
 *
 *  The RPDepleter result processor consumes all results from its upstream
 *  processor synchronously, storing them in an internal array. It then yields
 *  results one by one from this array. This processor is designed for use cases
 *  where background processing is not needed or not desired.
 *******************************************************************************************************************/
typedef struct {
  ResultProcessor base;            // Base result processor struct
  arrayof(SearchResult *) results; // Array of pointers to SearchResult
  size_t cur_idx;                  // Current index for yielding results
  RPStatus last_rc;                // Last return code from upstream
  uint32_t depleted_results;       // Total number of results depleted
  rs_wall_clock_ns_t depletionTime; // Time spent depleting upstream results
  bool totalPreloaded;              // See RPDepleter_SetTotalPreloaded
} RPDepleter;

/**
 * Synchronous depletion function: consumes all results from upstream and stores
 * them in the results array.
 */
static void RPDepleter_Deplete(RPDepleter *self) {
  RPStatus rc;
  SearchResult *r = rm_calloc(1, sizeof(*r));
  *r = SearchResult_New();

  // Track depletion time for profiling
  rs_wall_clock start;
  rs_wall_clock_init(&start);

  // Deplete all results from upstream
  bool ownStop = false;
  while ((rc = self->base.upstream->Next(self->base.upstream, r)) == RS_RESULT_OK) {
    // A row read after this stage's own stop was cut: an upstream stage that holds rows (a safe
    // loader) keeps replaying them, and only a read that finds EOF means nothing was lost.
    if (ownStop) {
      rc = RS_RESULT_STOPPED;
      break;
    }
    // Buffered SearchResults outlive the source iterator's `it->current`
    // slot; preserve or drop the borrowed RSIndexResult before buffering.
    SearchResult_BufferIndexResult(&self->base, r);
    array_append(self->results, r);
    r = rm_calloc(1, sizeof(*r));
    *r = SearchResult_New();
    self->depleted_results++;
    const QueryRequestLimits *limits = self->base.parent->limits;
    const bool heldUpstream = limits && QueryRequestLimits_IsMemoryStopped(limits);
    if (RP_FillShouldStop(&self->base)) {
      rc = RS_RESULT_STOPPED;
      break;
    }
    ownStop = !heldUpstream && limits && QueryRequestLimits_IsMemoryStopped(limits);
  }
  if (rc == RS_RESULT_STOPPED) {
    RP_HoldStop(&self->base);
    // A memory stop ends the read for good, so a preloaded total (coordinator WITHCOUNT) is
    // rebased on the rows held here. A blocked-client timeout owns the reply and keeps the total.
    const QueryRequestLimits *limits = self->base.parent->limits;
    if (self->totalPreloaded && limits && QueryRequestLimits_IsMemoryStopped(limits) &&
        !QueryRequestLimits_IsBlockedClientTimedOut(limits)) {
      self->base.parent->totalResults = self->depleted_results;
    }
  }

  // Record depletion time
  self->depletionTime = rs_wall_clock_elapsed_ns(&start);

  SearchResult_Destroy(r);
  rm_free(r);
  self->last_rc = rc;
}

/**
 * Yield function for RPDepleter - returns results one by one from the
 * internal array
 */
static int RPDepleter_Next_Yield(ResultProcessor *base, SearchResult *r) {
  RPDepleter *self = (RPDepleter *)base;

  // Check if we've yielded all results
  if (self->cur_idx >= array_len(self->results)) {
    // Return the last code from upstream (EOF or TIMEDOUT)
    int ret = self->last_rc;
    self->last_rc = RS_RESULT_EOF;
    return ret;
  }

  // Return the next result from the array
  SearchResult *current = self->results[self->cur_idx];
  SearchResult_Override(r, current);
  rm_free(current);
  self->results[self->cur_idx] = NULL;
  self->cur_idx++;
  return RS_RESULT_OK;
}

/**
 * Next function for RPDepleter.
 */
static int RPDepleter_Next_Accumulate(ResultProcessor *base, SearchResult *r) {
  RPDepleter *self = (RPDepleter *)base;

  // Call the sync depletion function directly
  RPDepleter_Deplete(self);

  // Only a RETURN stop policy yields buffered results on a stop; FAIL and
  // RETURN-STRICT propagate TIMEDOUT immediately since the buffer will be
  // discarded by the serializer anyway.
  if (self->last_rc == RS_RESULT_STOPPED && RP_StopPolicy(base) != TimeoutPolicy_Return) {
    self->last_rc = RS_RESULT_EOF;
    return RS_RESULT_STOPPED;
  }

  // Switch to yield mode
  self->base.Next = RPDepleter_Next_Yield;

  // Now yield the first result
  return RPDepleter_Next_Yield(base, r);
}

/**
 * Destructor for RPDepleter
 */
static void RPDepleter_Free(ResultProcessor *base) {
  RPDepleter *self = (RPDepleter *)base;
  array_free_ex(self->results, srDtor(*(SearchResult**)ptr));
  rm_free(self);
}

ResultProcessor *RPDepleter_New() {
  RPDepleter *ret = rm_calloc(1, sizeof(*ret));
  ret->results = array_new(SearchResult*, 0);
  ret->base.Next = RPDepleter_Next_Accumulate;
  ret->base.Free = RPDepleter_Free;
  ret->base.type = RP_DEPLETER;
  ret->depleted_results = 0;
  return &ret->base;
}

void RPDepleter_SetTotalPreloaded(ResultProcessor *base) {
  ((RPDepleter *)base)->totalPreloaded = true;
}

void RPDepleter_StartDepletion(ResultProcessor *base) {
  RPDepleter *self = (RPDepleter *)base;

  // Deplete all results from upstream
  RPDepleter_Deplete(self);

  // Switch to yield mode so subsequent Next() calls return buffered results
  self->base.Next = RPDepleter_Next_Yield;
}

rs_wall_clock_ns_t RPDepleter_GetDepletionTime(const ResultProcessor *base) {
  const RPDepleter *self = (const RPDepleter *)base;
  return self->depletionTime;
}

RPStatus RPDepleter_GetReturnCode(const ResultProcessor *depleter) {
  RS_ASSERT(depleter->type == RP_DEPLETER || depleter->type == RP_SAFE_DEPLETER);
  return depleter->type == RP_DEPLETER ? ((const RPDepleter *)depleter)->last_rc
                                       : ((const RPSafeDepleter *)depleter)->last_rc;
}

int RPDepleter_DepleteAll(arrayof(ResultProcessor*) depleters) {
  bool anyTimedOut = false;
  for (size_t i = 0; i < array_len(depleters); i++) {
    RS_ASSERT(depleters[i]->type == RP_DEPLETER);
    RPDepleter_StartDepletion(depleters[i]);
    const RPDepleter *depleter = (const RPDepleter *)depleters[i];
    if (depleter->last_rc == RS_RESULT_ERROR) {
      return RS_RESULT_ERROR;
    } else if (depleter->last_rc == RS_RESULT_STOPPED) {
      anyTimedOut = true;
    }
  }
  return anyTimedOut ? RS_RESULT_STOPPED : RS_RESULT_OK;
}
