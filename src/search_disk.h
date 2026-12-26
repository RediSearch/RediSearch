/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

#pragma once

#include "search_disk_types.h"
#include "spec.h"
#include "document.h"
#include "iterators/iterator_api.h"
#include "redismodule.h"

#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

__attribute__((weak))
bool SearchDisk_HasAPI();

__attribute__((weak))
RedisSearchDiskAPI *SearchDisk_GetAPI();

__attribute__((weak))
void SearchDisk_SetAPI();

extern RedisSearchDisk *disk_db;

/**
 * @brief Initialize the search disk module
 *
 * @param ctx Redis module context
 * @return true if successful, false otherwise
 */
bool SearchDisk_Initialize(RedisModuleCtx *ctx);

/**
 * @brief Check if SearchDisk Is initialized and their APIs can be called
 *
 * @return true if it has been initialized
 */
bool SearchDisk_IsInitialized();

/**
 * @brief Register BigModule callbacks for disk usage reporting
 *
 * Registers a getDiskUsage callback with Redis that iterates over all
 * disk-based indexes and returns the total disk usage.
 *
 * @param ctx Redis module context for BigModule APIs
 * @return true if registration succeeded, false otherwise
 */
bool SearchDisk_RegisterBigModuleCallbacks(RedisModuleCtx *ctx);

/**
 * @brief Close the search disk module
 */
void SearchDisk_StopMetrics(void);
void SearchDisk_Close(RedisModuleCtx *ctx);

/**
 * @brief Update the log obfuscation setting for the search disk module
 */
void SearchDisk_UpdateLogObfuscation();

// Basic API wrappers

/**
 * @brief Return whether one more disk index fits the write-buffer budget and the open-files
 * reservation.
 *
 * Applies only to new index creation. On success, charges the index against the open-files
 * reservation immediately; call SearchDisk_ReleaseCreateFailure if the index does not end up
 * opening.
 *
 * @param status Receives the reason creation was rejected.
 */
bool SearchDisk_CanCreateIndex(QueryError *status);

/** Check memory and reserve FD headroom before opening or staging an RDB-restored disk index. */
bool SearchDisk_CanRestoreIndex(QueryError *status);

/**
 * @brief Undo the FD charge SearchDisk_CanCreateIndex applied, after a create attempt that it
 * admitted subsequently failed to open.
 */
void SearchDisk_ReleaseCreateFailure(void);

/**
 * @brief Open an index, **Important** must be called once and only once for every index
 * @param ctx Redis module context for BigModule APIs
 * @param indexName Name of the index to open
 * @param obfuscatedName Obfuscated name of the index (for logging)
 * @param type Document type
 * @param deleteBeforeOpen If true, delete any existing data before opening (used when loading
 *        without SST persistence to ensure stale data is cleared)
 * @param c_index_spec Pointer to the C IndexSpec used as private callback data for
 *        compaction. Must outlive the returned RedisSearchDiskIndexSpec.
 * @param status Receives the disk layer's reason when the open fails and it has one; left
 *        clear otherwise. May be NULL.
 * @return Pointer to the index, or NULL if it does not exist
 */
RedisSearchDiskIndexSpec *SearchDisk_OpenIndex(RedisModuleCtx *ctx, const HiddenString *indexName,
                                               const char *obfuscatedName, DocumentType type,
                                               bool deleteBeforeOpen, IndexSpec *c_index_spec,
                                               QueryError *status);

/**
 * @brief Mark an index for deletion, the index will be deleted from the disk only after SearchDisk_CloseIndex is called
 *
 * @param index Pointer to the index
 */
void SearchDisk_MarkIndexForDeletion(RedisSearchDiskIndexSpec *index);

/**
 * @brief Main-thread half of closing the spec's disk index.
 *
 * Performs every teardown step that needs the Redis module API (today: unregister
 * the database from BigModule). Must be called from the main thread with a valid
 * RedisModuleCtx, and must precede SearchDisk_CloseIndex. The split exists because
 * SearchDisk_CloseIndex may run on a background thread (StrongRef destructor) and
 * cannot make Redis module API calls from there.
 *
 * Idempotent: a no-op when the spec has no diskSpec or has already been
 * closed-on-main-thread.
 *
 * @param ctx Redis module context (required, must be valid)
 * @param spec IndexSpec whose diskSpec should be torn down on the main thread
 *             (must have a non-NULL diskSpec)
 */
void SearchDisk_CloseIndexOnMainThread(RedisModuleCtx *ctx, IndexSpec *spec);

/**
 * @brief Close one spec's disk side on the main thread, and optionally mark it for deletion,
 * before the spec is removed from the globals.
 *
 * The main-thread teardown must precede the close that IndexSpec_FreeUnlinkedData performs,
 * which can run on a background thread when the last StrongRef drops. Idempotent, and a no-op
 * for a spec with no disk side, so callers need no Flex check.
 *
 * @param ctx Redis module context
 * @param spec IndexSpec to close (may have no diskSpec)
 * @param markForDeletion If true, also mark the disk index for deletion after closing
 */
void SearchDisk_CloseSpec(RedisModuleCtx *ctx, IndexSpec *spec, bool markForDeletion);

/**
 * @brief Close an index, **Important** must be called once and only once for every index
 *
 * Safe to call from any thread, including after the disk context was closed at shutdown: the last
 * reference of a dropped index can be released by a worker that outlives it. In that case the index
 * is not closed and, if it was marked for deletion, its files are not destroyed. The leftover is
 * reclaimed by the startup cleanup of the storage (or, after a hot restart, as an unclaimed
 * database), not by this call.
 *
 * @param index Pointer to the index to close
 * @return true if the index was closed; false if the disk context was already closed, in which
 *         case the index handle is leaked and everything it may reference, such as the owning
 *         IndexSpec, must stay allocated
 */
bool SearchDisk_CloseIndex(RedisSearchDiskIndexSpec *index);

/**
 * @brief Save the disk-related data of the index to the rdb file
 *
 * Per-field vector blobs are saved inline by FieldSpec_RdbSave and are NOT
 * part of this payload.
 *
 * @param rdb Redis module rdb file
 * @param index Pointer to the index
 */
void SearchDisk_IndexSpecRdbSave(RedisModuleIO *rdb, RedisSearchDiskIndexSpec *index);

/**
 * @brief Load disk-related RDB data into a temporary in-memory object.
 *
 * Called during RDB load when the IndexSpec cannot be created yet (e.g., during replication
 * before SST files arrive). The returned state is consumed by ownership in
 * SearchDisk_OpenIndexWithRdbState, or freed on abort paths with
 * SearchDisk_FreeRdbState.
 *
 * Per-field vector blobs are NOT carried here — they ride inline with each
 * field's own RDB encoding (FieldSpec_RdbLoad).
 *
 * @param rdb Redis module rdb file
 * @return Pointer to the temporary RDB state, or NULL on error
 */
RedisSearchDiskRdbState* SearchDisk_LoadRdbToTempObject(RedisModuleIO *rdb);

/**
 * @brief Create an IndexSpec from a previously loaded RDB state.
 *
 * Called after SST files are ready (e.g., after FULL_REPLICATION_FINISHED event).
 *
 * Consumes `rdbState` unconditionally — the state is freed by this call
 * regardless of whether IndexSpec creation succeeds or fails. The caller
 * MUST null its pointer after this call, on both paths.
 *
 * @param ctx Redis module context for BigModule APIs
 * @param indexName Name of the index
 * @param obfuscatedName Obfuscated name of the index (for logging)
 * @param type Document type for this index
 * @param rdbState Temporary RDB state from SearchDisk_LoadRdbToTempObject (will be consumed)
 * @param c_index_spec Pointer to the C IndexSpec used as private callback data for
 *        compaction. Must outlive the returned RedisSearchDiskIndexSpec.
 * @return Pointer to the created IndexSpec, or NULL on error
 */
RedisSearchDiskIndexSpec* SearchDisk_OpenIndexWithRdbState(RedisModuleCtx *ctx,
                                                            const HiddenString *indexName,
                                                            const char *obfuscatedName,
                                                            DocumentType type,
                                                            RedisSearchDiskRdbState *rdbState,
                                                            IndexSpec *c_index_spec);

/**
 * @brief Free a temporary RDB state object.
 *
 * Use on abort paths where SearchDisk_OpenIndexWithRdbState was never called.
 *
 * @param rdbState The state to free (may be NULL)
 */
void SearchDisk_FreeRdbState(RedisSearchDiskRdbState *rdbState);

/**
 * @brief Build the disk async-loader result processor for a HASH FT.SEARCH.
 *
 * Wraps the disk API so pipeline code never reaches into `disk->basic` directly.
 * Only call when the disk API is registered (i.e. on a disk-backed spec). Like
 * RPLoader_New, construction is infallible: it never returns NULL (allocation
 * aborts on OOM); disk-read failures surface later, at RP execution.
 *
 * @param sctx          Search context (owns the spec and the disk handle)
 * @param reqflags      Request flags (QEXEC_F_*)
 * @param lk            Lookup the loaded fields are written into
 * @param keys          Keys to load; NULL with nkeys 0 means "load all"
 * @param nkeys         Number of entries in `keys`
 * @param outStateFlags Out: OR'd with QEXEC_S_HAS_LOAD when loading is scheduled
 * @return A valid ResultProcessor (never NULL)
 */
ResultProcessor *SearchDisk_NewAsyncLoaderResultProcessor(RedisSearchCtx *sctx, uint32_t reqflags,
                                                          RLookup *lk, const RLookupKey **keys,
                                                          size_t nkeys, uint32_t *outStateFlags);

/**
 * @brief Hand the disk async-loader result processor its request sync context, so it can run
 * the same RETURN_STRICT GIL handshake as RP_SAFE_LOADER (see aggregate.h). Called from
 * `RPSafeLoader_SetSyncCtx`'s pipeline walk when it reaches an `RP_DISK_ASYNC_LOADER` node.
 *
 * @param rp  The disk async-loader ResultProcessor, from SearchDisk_NewAsyncLoaderResultProcessor
 * @param request `QueryRequest *`, or NULL to clear
 */
void SearchDisk_AsyncLoader_SetSyncCtx(ResultProcessor *rp, QueryRequest *request);

/** See BasicDiskAPI.asyncLoaderGetAsyncWaitTime. */
uint64_t SearchDisk_AsyncLoader_GetAsyncWaitTime(ResultProcessor *rp);

// Index API wrappers

/**
 * @brief Index a term for fulltext search
 *
 * @param index Pointer to the index
 * @param term Term to associate the document with
 * @param termLen Length of the term
 * @param docId Document ID to index
 * @param fieldMask Field mask indicating which fields are present
 * @param freq Frequency of the term in the document
 * @param docStats Statistics of the document being indexed
 * @param offsets Pointer to varint-encoded term offset data (can be NULL)
 * @param offsetsLen Length of the offsets data in bytes
 * @return true if successful, false otherwise
 */
bool SearchDisk_IndexTerm(RedisSearchDiskIndexSpec *index, SearchDiskWriteBatchHandle *batch,
                          const char *term, size_t termLen, t_docId docId, t_fieldMask fieldMask,
                          uint32_t freq, SearchDiskDocStats docStats, const uint8_t *offsets,
                          size_t offsetsLen);

/**
 * @brief The index's maximum document score; see `IndexDiskAPI.maxDocScore`.
 *
 * @param index Pointer to the index
 */
double SearchDisk_GetMaxDocScore(RedisSearchDiskIndexSpec *index);

/**
 * @brief Index multiple tag values for a document
 *
 * @param ctx Redis module context for BigModule APIs
 * @param index Pointer to the index
 * @param batch Open write batch the tag writes are staged into
 * @param values Array of tag values to associate the document with
 * @param numValues Number of tag values in the array
 * @param docId Document ID to index
 * @param fieldIndex Field index for the tag field
 * @return true if successful, false otherwise
 */
bool SearchDisk_IndexTags(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index, SearchDiskWriteBatchHandle *batch, const char **values, size_t numValues, t_docId docId, t_fieldIndex fieldIndex);

/** Stage absent INDEXMISSING fields in the document batch; false requires aborting it.
 * The field-index array is borrowed only for the call. See IndexDiskAPI.indexMissingFields. */
bool SearchDisk_IndexMissingFields(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                                   SearchDiskWriteBatchHandle *batch, const t_fieldIndex *fields,
                                   size_t numFields, t_docId docId);

/** Open missing postings through sctx's query read view. See IndexDiskAPI.newMissingIterator. */
QueryIterator *SearchDisk_NewMissingIterator(RedisSearchDiskIndexSpec *index,
                                             const RedisSearchCtx *sctx, t_fieldIndex fieldIndex,
                                             QueryError *status);

/**
 * @brief Stage every numeric value of a document's field on a write batch.
 *
 * The contract, including what a `false` return leaves staged, is
 * `IndexDiskAPI.indexNumerics`. The writes are not durable until `batch` is
 * committed via `SearchDisk_CommitWriteBatch`.
 */
bool SearchDisk_IndexNumerics(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                              SearchDiskWriteBatchHandle *batch, const double *values,
                              size_t numValues, t_docId docId, t_fieldIndex fieldIndex,
                              FieldType fieldType);

/** Stage a document's keys for one tag terminal of a NESTED field of `levels` levels; false
 * requires aborting the batch. See IndexDiskAPI.indexTagsWithLengths. */
bool SearchDisk_IndexTagsWithLengths(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                                     SearchDiskWriteBatchHandle *batch, const char *const *values,
                                     const size_t *lengths, size_t numValues, t_docId docId,
                                     t_fieldIndex fieldIndex, size_t levels);

/** Stage a document's values for one numeric terminal of a NESTED field; false requires
 * aborting the batch. See IndexDiskAPI.indexNestedNumerics. */
bool SearchDisk_IndexNestedNumerics(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                                      SearchDiskWriteBatchHandle *batch, const double *values,
                                      size_t numValues, t_docId docId, t_fieldIndex fieldIndex,
                                      uint64_t terminalId);

/** Free a numeric terminal's storage once GC has removed its last posting; true when it has
 * none. Disk GC thread only, without the spec lock. See IndexDiskAPI.dropNestedNumericTerminal. */
bool SearchDisk_DropNestedNumericTerminal(RedisSearchDiskIndexSpec *index,
                                            t_fieldIndex fieldIndex, uint64_t terminalId);

/**
 * @brief Open a new write batch bound to the given disk index.
 *
 * The returned batch accumulates `SearchDisk_IndexTerm` / `SearchDisk_IndexTags` /
 * `SearchDisk_PutDocument` writes until the caller commits it (via
 * `SearchDisk_CommitWriteBatch`) or aborts it (via `SearchDisk_AbortWriteBatch`).
 * The handle remains valid after commit/abort and must eventually be released
 * via `SearchDisk_FreeWriteBatch`. The batch must not outlive `index` and must
 * not be used from multiple threads.
 *
 * @param index Pointer to the disk index this batch will write to
 * @return Pointer to the new batch, or NULL on error
 */
SearchDiskWriteBatchHandle *SearchDisk_CreateWriteBatch(RedisSearchDiskIndexSpec *index);

/**
 * @brief Atomically commit all writes staged on `batch`.
 *
 * Leaves `batch` valid and empty. The caller still owns the handle and must
 * release it via `SearchDisk_FreeWriteBatch`.
 *
 * @param batch Pointer returned by `SearchDisk_CreateWriteBatch`
 * @return true on success, false on error
 */
bool SearchDisk_CommitWriteBatch(SearchDiskWriteBatchHandle *batch);

/**
 * @brief Discard all writes staged on `batch` without touching the database.
 *
 * Leaves `batch` valid and empty. The caller still owns the handle and must
 * release it via `SearchDisk_FreeWriteBatch`.
 *
 * @param batch Pointer returned by `SearchDisk_CreateWriteBatch`
 */
void SearchDisk_AbortWriteBatch(SearchDiskWriteBatchHandle *batch);

/**
 * @brief Release the heap allocation backing `batch`.
 *
 * Null-safe: passing NULL is a no-op so callers can invoke this unconditionally
 * from cleanup paths (e.g. `AddDocumentCtx_Free`). Any writes staged on `batch`
 * that were not previously committed are discarded.
 *
 * @param batch Pointer returned by `SearchDisk_CreateWriteBatch`, or NULL
 */
void SearchDisk_FreeWriteBatch(SearchDiskWriteBatchHandle *batch);

/**
 * @brief Delete a document by its doc ID directly, removing it from the doc table and marking its ID as deleted
 *
 * Used by the metadata unlink callback where the docId is already known.
 * Parameters and result are those of `IndexDiskAPI.deleteDocumentById`.
 */
bool SearchDisk_DeleteDocumentById(RedisSearchDiskIndexSpec *handle, t_docId docId, const char *key, size_t keyLen);

/**
 * @brief Read a document's length from its doc-table row
 *
 * Parameters and result are those of `IndexDiskAPI.getDocumentLength`.
 */
bool SearchDisk_GetDocumentLength(RedisSearchDiskIndexSpec *handle, t_docId docId, uint32_t *docLen);

/**
 * @brief Run a GC compaction cycle on the disk index
 *
 * Synchronously runs a full compaction on the inverted index column family,
 * removing entries for deleted documents. The in-memory delta is applied via
 * the compaction callback table that was bound to the IndexSpec at open time;
 * those callbacks take the IndexSpec write lock around the update window.
 *
 * MUST NOT be called while background work is paused
 * (SearchDisk_IsBackgroundWorkPaused): the compaction flushes the memtable
 * first with wait=true, and that flush can only be scheduled once background
 * work resumes.
 *
 * On return, `stats` is populated with per-cycle counters
 * (see `DiskGCRunStats` in `search_disk_types.h`). Caller MUST zero-initialize
 * `stats` before the call. See `DiskGCRunResult` for recoverable failure handling.
 *
 * @param index Pointer to the disk index
 * @param stats Caller-allocated, zero-initialized stats out-parameter
 *              (MUST NOT be NULL; RS_ASSERT)
 */
DiskGCRunResult SearchDisk_RunGC(RedisSearchDiskIndexSpec *index, DiskGCRunStats *stats);

/** See IndexDiskAPI.gcL0Pressure. */
bool SearchDisk_GCL0Pressure(RedisSearchDiskIndexSpec *index);

/**
 * @brief Create an IndexIterator for a term in the inverted index
 *
 * This function creates a full IndexIterator that wraps the disk API and can be used
 * in RediSearch query execution pipelines. It allocates the RSQueryTerm internally
 * and handles cleanup on failure. The per-query read view is taken from `sctx->diskQueryView`
 * (which must be non-NULL), so every iterator created during one query shares it without
 * having to thread it through each call site.
 *
 * @param index Pointer to the index
 * @param sctx Search context whose `diskQueryView` field carries the query's read view. The
 *             `diskQueryView` field is required to be non-NULL.
 * @param tok Pointer to the token (contains term string) (token information is copied into the term, caller keeps ownership of the token)
 * @param tokenId Token ID for the term
 * @param fieldMask Field mask indicating which fields are present
 * @param weight Weight for the term (used in scoring)
 * @param numDocs The term's document count from the terms trie, reported as the iterator's estimate
 * @param idf Inverse document frequency for the term
 * @param bm25_idf BM25 inverse document frequency for the term
 * @param needsOffsets Whether the query needs term offset data (for scoring or phrase matching)
 * @param status QueryError to populate with the cause when creation fails (may be NULL)
 * @return Pointer to the IndexIterator, or NULL on error
 */
QueryIterator* SearchDisk_NewTermIterator(RedisSearchDiskIndexSpec *index, const RedisSearchCtx *sctx, RSToken *tok, int tokenId, t_fieldMask fieldMask, double weight, size_t numDocs, double idf, double bm25_idf, bool needsOffsets, QueryError *status);

/**
 * @brief Create a tag IndexIterator for a specific tag value
 *
 * This function creates a tag IndexIterator that wraps the disk API and can be used
 * in RediSearch query execution pipelines. The per-query read view is taken from
 * `sctx->diskQueryView` (which must be non-NULL).
 *
 * @param index Pointer to the index
 * @param sctx Search context whose `diskQueryView` field carries the query's read view. The
 *             `diskQueryView` field is required to be non-NULL.
 * @param tok Pointer to the token (contains tag value string)
 * @param yieldRequestIdx, yieldTagTermValueIdx Yield target of a `$yield_value_as` clause's
 *        reader, or -1
 *        and 0 (see `IndexDiskAPI.newTagIterator` for what the iterator must do with it)
 * @param fieldIndex Field index for the tag field
 * @param weight Weight for the term (used in scoring)
 * @param status QueryError to populate with the cause when creation fails (may be NULL)
 * @return Pointer to the IndexIterator, or NULL on error
 */
QueryIterator* SearchDisk_NewTagIterator(RedisSearchDiskIndexSpec *index, const RedisSearchCtx *sctx, const RSToken *tok, int yieldRequestIdx, int yieldTagTermValueIdx, t_fieldIndex fieldIndex, double weight, size_t numDocs, QueryError *status);

/** Open one tag terminal of a NESTED field of `levels` levels through sctx's query read view;
 * `tok` is the terminal's full key. See IndexDiskAPI.newNestedTagIterator. */
QueryIterator *SearchDisk_NewNestedTagIterator(RedisSearchDiskIndexSpec *index,
                                                 const RedisSearchCtx *sctx, const RSToken *tok,
                                                 int yieldRequestIdx, int yieldTagTermValueIdx,
                                                 t_fieldIndex fieldIndex, size_t levels,
                                                 double weight, size_t numDocs,
                                                 QueryError *status);

/**
 * @brief Open a per-query read view of this index.
 *
 * The returned handle is stored on the query's search context and passed to the
 * iterator-creation and metadata-read wrappers, so they all agree on which documents the
 * query can see. Must be released by `SearchDisk_FreeQueryView` according to the lifetime
 * contract in `IndexDiskAPI.createQueryView`.
 *
 * @param index Pointer to the index spec
 * @return View handle, or NULL on error
 */
RedisSearchDiskQueryView* SearchDisk_CreateQueryView(RedisSearchDiskIndexSpec *index);

/**
 * @brief Release a read view previously returned by `SearchDisk_CreateQueryView`.
 *
 * Safe to call with NULL (no-op). After this call, the handle must not be used.
 *
 * @param view View handle returned by `SearchDisk_CreateQueryView`
 */
void SearchDisk_FreeQueryView(RedisSearchDiskQueryView *view);

/**
 * @brief Number of read views opened by `SearchDisk_CreateQueryView` and not yet released
 * by `SearchDisk_FreeQueryView`, across all indexes.
 */
size_t SearchDisk_GetLiveQueryViewCount(void);

// DocTable API wrappers

/**
 * @brief Add a new document to the table, and delete the previously existing
 * document associated with the key.
 *
 * @param handle Handle to the document table
 * @param key Document key
 * @param keyLen Length of the document key
 * @param score Document score (used for ranking)
 * @param flags Document flags
 * @param maxTermFreq Maximum frequency of any single term in the document
 * @param totalFreq Total frequency of the document
 * @param oldLen Pointer to an integer to store the length of the replaced document
 * @param documentTtl Document expiration time (must be positive if Document_HasExpiration flag is set; must be 0 and is ignored if the flag is not set)
 * @param oldDocId In/out old ID from DocIdMeta; cleared when its row is known to be gone
 * @param knownOldLen The old document's length from DocIdMeta, or DOCID_META_DOCLEN_UNKNOWN;
 *        see `DocTableDiskAPI.putDocument`
 * @return New document ID, or 0 on error
 */
t_docId SearchDisk_PutDocument(RedisSearchDiskIndexSpec *handle, SearchDiskWriteBatchHandle *batch, const char *key, size_t keyLen, float score, uint32_t flags, uint32_t maxTermFreq, uint32_t totalFreq, uint32_t *oldLen, t_expirationTimePoint documentTtl, t_docId *oldDocId, uint32_t knownOldLen);

/**
 * @brief Get document metadata by document ID
 *
 * Reads through the query's read view stored on `sctx` (if any), so the documents
 * observed here are the ones the iterators built from the same `sctx` can return.
 * An `sctx` that has not opened a view, or `sctx == NULL`, reads outside any query
 * (debug commands and other out-of-query paths).
 *
 * @param handle Handle to the document table
 * @param sctx Search context whose `diskQueryView` carries the query's read view (may be NULL).
 * @param docId Document ID
 * @param dmd Pointer to the document metadata structure to populate
 * @param current_time Current time for expiration check.
 * @param failure_reason Optional output written when the read fails.
 * @return true if found and not expired, false if not found, expired, or on error
 */
bool SearchDisk_GetDocumentMetadata(RedisSearchDiskIndexSpec *handle, const RedisSearchCtx *sctx, t_docId docId, RSDocumentMetadata *dmd, struct timespec *current_time, DiskReadFailureReason *failure_reason);

/**
 * @brief Check if a document ID is deleted
 *
 * The storage layer tracks deletions outside the per-query read view, so this
 * check always reflects the current state; it cannot be pinned to a query's
 * `sctx->diskQueryView`.
 *
 * @param handle Handle to the document table
 * @param docId Document ID
 * @return true if deleted, false if not deleted or on error
 */
bool SearchDisk_DocIdDeleted(RedisSearchDiskIndexSpec *handle, t_docId docId);

/**
 * @brief Get the maximum document ID of the index (next to be assigned)
 *
 * @param handle Handle to the document table
 * @return The maximum document ID, or 0 if the index is empty
 */
t_docId SearchDisk_GetMaxDocId(RedisSearchDiskIndexSpec *handle);

/**
 * @brief Get the count of deleted document IDs
 *
 * @param handle Handle to the document table
 * @return The number of deleted document IDs
 */
uint64_t SearchDisk_GetDeletedIdsCount(RedisSearchDiskIndexSpec *handle);

/**
 * @brief Get all deleted document IDs
 *
 * Fills the provided buffer with deleted document IDs. The caller must ensure
 * the buffer is large enough to hold all deleted IDs (use SearchDisk_GetDeletedIdsCount first).
 *
 * @param handle Handle to the document table
 * @param buffer Buffer to fill with deleted document IDs
 * @param buffer_size Size of the buffer (number of t_docId elements)
 * @return The number of IDs written to the buffer
 */
size_t SearchDisk_GetDeletedIds(RedisSearchDiskIndexSpec *handle, t_docId *buffer, size_t buffer_size);

/**
 * @brief Debug: dump a numeric field's in-memory bucket routing map as JSON.
 *
 * @return sds JSON string (release with sdsfree), or NULL when the field has
 *         no numeric index on this handle.
 */
char *SearchDisk_DebugDumpNumericBucketMap(RedisSearchDiskIndexSpec *handle, t_fieldIndex fieldIndex);

/**
 * @brief Debug: storage-engine stats text of a disk index, for FT.DEBUG DISK_STATS.
 *
 * @param withStatistics Also append the sections shared by every index (block cache and
 *        statistics enabled by search-_disk-statistics)
 * @return sds text (release with sdsfree), or NULL if it could not be produced
 */
char *SearchDisk_DebugDiskStats(RedisSearchDiskIndexSpec *handle, bool withStatistics);

/**
 * @brief Replace the key name in document metadata for a given document ID
 *
 * Used when a Redis key is renamed - updates the document metadata to reflect
 * the new key name while keeping the same document ID and all other metadata
 * unchanged.
 *
 * @param handle Handle to the document table
 * @param docId Document ID whose key should be replaced
 * @param newKey New key name
 * @param newKeyLen Length of the new key
 * @return true if the document was found and updated, false if not found or on error
 */
bool SearchDisk_ReplaceKey(RedisSearchDiskIndexSpec *handle, t_docId docId, const char *newKey, size_t newKeyLen);

// Async Read Pool API

/**
 * @brief Create an async read pool for batched document metadata reads
 *
 * Reads through the query's read view stored on `sctx` (if any), so every read issued
 * through this pool observes the documents the iterators built from the same `sctx`
 * can return. Pass `sctx == NULL` to read outside any query.
 *
 * @param handle Handle to the index
 * @param sctx Search context whose `diskQueryView` carries the pool's read view (may be NULL).
 *             The view must outlive the pool.
 * @param max_concurrent Maximum number of concurrent pending reads
 * @param isProfiled Enable completion-wait timing for FT.PROFILE
 * @return Opaque handle to the pool, or NULL on error
 */
RedisSearchDiskAsyncReadPool SearchDisk_CreateAsyncReadPool(RedisSearchDiskIndexSpec *handle, const RedisSearchCtx *sctx, uint16_t max_concurrent, bool isProfiled);

/**
 * @brief Add an async read request to the pool
 *
 * @param pool Pool handle from SearchDisk_CreateAsyncReadPool
 * @param docId Document ID to read
 * @param user_data Generic user data to associate with this read (returned in AsyncReadResult)
 * @return true if added, false if pool is at capacity
 */
bool SearchDisk_AddAsyncRead(RedisSearchDiskAsyncReadPool pool, t_docId docId, uint64_t user_data);

/**
 * @brief Poll the pool for ready results
 *
 * Returns two arrays: successful reads with DMDs, and failed reads with their reasons.
 *
 * @param pool Pool handle
 * @param timeout_ms 0 for non-blocking, >0 to wait
 * @param results Buffer to fill with successful AsyncReadResult structures
 * @param results_capacity Size of results buffer
 * @param failed_reads Buffer to fill with failed request identifiers and reasons
 * @param expiration_point Current time for expiration check.
 * @return Number of pending reads after the poll
 */
uint16_t SearchDisk_PollAsyncReads(RedisSearchDiskAsyncReadPool pool, uint32_t timeout_ms, arrayof(AsyncReadResult) results, arrayof(AsyncReadFailure) failed_reads, const t_expirationTimePoint *expiration_point);

/** See DocTableDiskAPI.asyncReadPoolGetAsyncWaitTime. */
uint64_t SearchDisk_AsyncReadPool_GetAsyncWaitTime(RedisSearchDiskAsyncReadPool pool);

/**
 * @brief Free the async read pool
 *
 * @param pool Pool handle
 */
void SearchDisk_FreeAsyncReadPool(RedisSearchDiskAsyncReadPool pool);

/**
 * @brief Check if async I/O is supported by the underlying storage engine
 *
 * This checks whether the disk backend has async I/O capability.
 * Note: This does NOT check the global async I/O enabled flag - use
 * SearchDisk_GetAsyncIOEnabled() for that. Both must be true for async I/O to be used.
 *
 * @return true if the disk backend supports async I/O operations, false otherwise
 */
bool SearchDisk_IsAsyncIOSupported();

/**
 * @brief Reads the backend's async I/O support into the copy SearchDisk_IsAsyncIOSupported returns.
 *
 * Done once when the disk context opens (SearchDisk_Initialize), since the backend fixes the
 * answer then, and workers must not pass the context to the backend while shutdown may free it.
 * Tests that install their own context and backend call it after doing so, and again after
 * removing them.
 */
void SearchDisk_CacheAsyncIOSupport();

/**
 * @brief Enable or disable async I/O globally
 *
 * This allows runtime control of async I/O behavior for testing and debugging.
 * Note: This only affects new queries; existing queries continue with their
 * original configuration.
 *
 * @param enabled true to enable async I/O, false to disable
 */
void SearchDisk_SetAsyncIOEnabled(bool enabled);

/**
 * @brief Get the current async I/O enabled state
 *
 * @return true if async I/O is enabled, false otherwise
 */
bool SearchDisk_GetAsyncIOEnabled();

/**
 * @brief Check if the search disk module is enabled from configuration
 *
 * @param ctx Redis module context for BigModule APIs
 * @return true if enabled, false otherwise
 */
bool SearchDisk_CheckEnableConfiguration(RedisModuleCtx *ctx);

/**
 * @brief Check if the search disk module is enabled
 *
 * @return true if enabled, false otherwise
 */
bool SearchDisk_IsEnabled();

/**
 * @brief Check if the search disk module is enabled for validation.
 * This is different because it allows to override a configuration to
 * test some validations done only with SearchDisk
 *
 * @return true if enabled, false otherwise
 */
bool SearchDisk_IsEnabledForValidation();

/**
 * @brief Check if a disk JSON index supports multi-value fields of the given type:
 * dynamic JSONPaths and JSON arrays at a single path.
 *
 * For VECTOR, an array at a single path is one vector; a dynamic path supplies
 * multiple vectors.
 *
 * @param types The field's type
 * @return true if multi-value is supported for the type, false otherwise
 */
bool SearchDisk_SupportsMultiValue(FieldType types);

/**
 * @brief Report whether disk vector indexes are currently throttling writers.
 *
 * A disk tiered vector index raises the Redis client-postpone throttle when its flat buffer
 * fills, but that only gates client commands. The async reindex scan bypasses command
 * dispatch, so it consults this between batches to apply the same back-pressure to itself.
 *
 * @return true if one or more indexes are currently throttling.
 */
bool SearchDisk_IsVectorWriteThrottling(void);

// Vector API wrappers

/**
 * @brief Report whether the disk engine can create vector fields with this quantization.
 *
 * True when no engine is loaded, since validation-only mode creates no disk index.
 *
 * @param quantType Requested HNSW quantization
 * @return true if a new disk vector field may use quantType
 */
bool SearchDisk_SupportsVectorQuantization(VecSimQuantType quantType);

/**
 * @brief Create a disk-based vector index
 *
 * Creates an HNSW index that stores vectors on disk. The returned handle
 * is a VecSimIndex* that can be used with all standard VecSimIndex_*
 * functions (AddVector, TopKQuery, etc.) due to polymorphism.
 *
 * @param ctx Redis module context for BigModule APIs
 * @param index Pointer to the index spec
 * @param params Vector index parameters
 * @return VecSimIndex* handle, or NULL on error
 */
void* SearchDisk_CreateVectorIndex(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index, const VecSimParamsDisk *params);

/**
 * @brief Free a disk-based vector index
 *
 * @param vecIndex The vector index handle returned by SearchDisk_CreateVectorIndex
 */
void SearchDisk_FreeVectorIndex(void *vecIndex);

/**
 * @brief Check whether a disk vector index contains data.
 *
 * @param vecIndex VecSimIndex* handle
 * @param takeLocks Whether to synchronize with concurrent index mutations
 * @return true when the index contains data, false otherwise
 */
bool SearchDisk_VectorIndexHasData(void *vecIndex, bool takeLocks);

/**
 * @brief Stream the in-memory state of a quiesced VecSimIndex* directly into
 *        the field's RedisModuleIO RDB stream.
 *
 * Drives the vecsim_disk serialization callbacks straight against
 * RedisModuleIO without buffering the payload in a heap-allocated blob.
 *
 * @param vecIndex VecSimIndex* handle
 * @param rdb RedisModuleIO stream to write into
 * @param takeLocks Whether to synchronize with concurrent index mutations
 * @return true on success, false otherwise
 */
bool SearchDisk_SaveVectorIndexToRDB(void *vecIndex, RedisModuleIO *rdb, bool takeLocks);

/**
 * @brief Create a VecSimIndex with no SpeedB storage bound.
 *
 * The returned handle holds in-memory graph state only and is NOT connected
 * to a column family. It can accept SearchDisk_LoadVectorIndexFromRDB but
 * MUST NOT be queried or have vectors added until
 * SearchDisk_BindVectorIndexStorage has been called on it.
 *
 * @param params Vector index parameters
 * @return VecSimIndex* handle, or NULL on error
 */
void* SearchDisk_CreateUnboundVectorIndex(const VecSimParamsDisk *params);

/**
 * @brief Stream the in-memory state for a VecSimIndex* directly from a
 *        RedisModuleIO RDB stream into a previously unbound index.
 *
 * @param vecIndex Unbound VecSimIndex* from SearchDisk_CreateUnboundVectorIndex
 * @param rdb RedisModuleIO stream to read from
 * @return true on success, false otherwise
 */
bool SearchDisk_LoadVectorIndexFromRDB(void *vecIndex, RedisModuleIO *rdb);

/**
 * @brief Attach SpeedB storage to a previously unbound VecSimIndex.
 *
 * Creates and registers the field's column family if needed, then binds the
 * resulting storage handles to `vecIndex`. After a successful return the
 * index can be queried and mutated.
 *
 * @param ctx Redis module context for BigModule APIs
 * @param index Pointer to the index spec (provides storage context)
 * @param vecIndex Handle returned by SearchDisk_CreateUnboundVectorIndex
 * @param params Vector index parameters (used to look up the field name)
 * @return true on success, false on storage setup failure
 */
bool SearchDisk_BindVectorIndexStorage(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                                       void *vecIndex, const VecSimParamsDisk *params);

// Metrics API wrappers

/*
 * FT.INFO disk usage:
 * 1) SearchDisk_CollectIndexMetrics(index)
 * 2) Read the per-component getters below
 */

void SearchDisk_ActivateUsage(IndexSpec *spec);
CachedIndexMetrics SearchDisk_CollectInfoIndexMetrics(RedisSearchDiskIndexSpec *index);

/**
 * @brief Collect metrics for an index and store them in the disk context
 *
 * Collects metrics for both doc_table and inverted_index column families
 * and stores them in an internal map keyed by the index pointer.
 *
 * @param index Pointer to the index spec
 * @return The total memory used by this index's disk components
 */
uint64_t SearchDisk_CollectIndexMetrics(RedisSearchDiskIndexSpec *index);

/**
 * @brief Get doc table memory for a disk index
 *
 * Returns disk-side doc table memory in bytes from the latest collected snapshot.
 * Does not include RAM-only accounting from non-disk paths.
 * Call SearchDisk_CollectIndexMetrics(index) before this getter.
 * Requires initialized SearchDisk and non-null index (RS_ASSERT).
 *
 * @param index Pointer to the disk index spec
 * @return Doc table memory in bytes
 */
uint64_t SearchDisk_GetDocTableTotalMemory(RedisSearchDiskIndexSpec* index);

/**
 * @brief Get inverted index memory for a disk index
 *
 * Returns disk-side inverted index memory in bytes from the latest collected snapshot.
 * Does not include RAM-only accounting from non-disk paths.
 * Call SearchDisk_CollectIndexMetrics(index) before this getter.
 * Requires initialized SearchDisk and non-null index (RS_ASSERT).
 *
 * @param index Pointer to the disk index spec
 * @return Inverted index memory in bytes
 */
uint64_t SearchDisk_GetInvertedIndexTotalMemory(RedisSearchDiskIndexSpec* index);

/**
 * @brief Get the disk-owned total number of records for a disk index
 *
 * Returns the disk-side num_records counter used by FT.INFO.
 * Requires initialized SearchDisk and non-null index (RS_ASSERT).
 *
 * @param index Pointer to the disk index spec
 * @return Number of records in the index
 */
uint64_t SearchDisk_GetNumRecords(RedisSearchDiskIndexSpec* index);

/**
 * @brief Get the absolute total number of inverted-index blocks for a disk index
 *
 * Returns the current absolute block count across the index's inverted-index storage
 * (text + tag), reported by FT.INFO as `total_inverted_index_blocks`. The value is
 * read on demand and does not require a prior SearchDisk_CollectIndexMetrics call.
 * Requires initialized SearchDisk and non-null index (RS_ASSERT).
 *
 * @param index Pointer to the disk index spec
 * @return Total number of inverted-index blocks owned by the index
 */
uint64_t SearchDisk_GetInvertedIndexTotalBlocks(RedisSearchDiskIndexSpec* index);

/**
 * @brief Output aggregated disk metrics to Redis INFO
 *
 * Iterates over all collected index metrics, aggregates them, and outputs
 * to the Redis INFO context.
 *
 * @param ctx Redis module info context
 */
void SearchDisk_OutputInfoMetrics(RedisModuleInfoCtx *ctx, const IndexInfoTotals *totals);

/**
 * @brief Get per-field disk metrics for a TEXT field.
 *
 * Text fields share the single `fulltext` column family, so per-field byte
 * usage is attributed from each posting's field mask. The field is identified
 * by its bit position in the mask (`FieldSpec.ftId`).
 *
 * Requires initialized SearchDisk and non-null index (RS_ASSERT); the disk API
 * is always present for a disk-backed index. The returned struct's `available`
 * flag is a data-level signal: false for an unknown bit or when no counters
 * exist for the field.
 *
 * @param index Pointer to the disk index spec
 * @param ftId  Text field id — the field's bit position in the field mask
 * @return Per-field text byte metrics; `available` is false when no data exists
 */
PerFieldTextDiskMetrics SearchDisk_GetTextFieldMetrics(const RedisSearchDiskIndexSpec* index,
                                                       t_fieldId ftId);

/**
 * @brief Get per-field disk metrics for a TAG or NUMERIC field.
 *
 * These field types each own a dedicated column family named with the field's
 * unique `fieldIndex`; the metrics are read from that CF.
 *
 * Requires initialized SearchDisk and non-null index (RS_ASSERT); the disk API
 * is always present for a disk-backed index. The returned struct's `available`
 * flag is a data-level signal: false for an unknown index, an unsupported field
 * type, or when no CF data exists.
 *
 * @param index      Pointer to the disk index spec
 * @param fieldIndex Unique field index identifying the field's column family
 * @return Per-field column-family metrics; `available` is false when no data exists
 */
PerFieldCfDiskMetrics SearchDisk_GetCfFieldMetrics(const RedisSearchDiskIndexSpec* index,
                                                   t_fieldIndex fieldIndex);

/**
 * @brief Get the total disk usage for a disk index
 *
 * Returns the sum of live SST file sizes across all column families.
 *
 * @param index Pointer to the disk index spec
 * @return Total disk usage in bytes
 */
uint64_t SearchDisk_GetDiskUsage(RedisSearchDiskIndexSpec* index);

/**
 * @brief Flush all memtables to disk (SST files)
 *
 * Forces all in-memory data to be written to SST files on disk.
 * Useful for testing to ensure disk usage metrics are accurate.
 *
 * @param index Pointer to the disk index spec
 */
void SearchDisk_Flush(RedisSearchDiskIndexSpec* index);

/**
 * @brief Seal all memtables and schedule a flush without waiting for it.
 *
 * Rolls every column family's active memtable into an immutable one and
 * schedules a flush, returning immediately instead of blocking until the data
 * reaches L0 (unlike SearchDisk_Flush). Test-support primitive: paired with a
 * paused background worker it lets flush-state INFO metrics be observed
 * deterministically. A blocking flush would deadlock against a paused worker.
 *
 * @param index Pointer to the disk index spec
 */
void SearchDisk_FlushNoWait(RedisSearchDiskIndexSpec* index);

/**
 * @brief Debug only: see `compactNonGcStorage` in search_disk_api.h.
 */
bool SearchDisk_CompactNonGcStorage(RedisSearchDiskIndexSpec* index);

/**
 * @brief Pause background flush and compaction work on the index's database.
 *
 * Reference-counted: each call must be balanced by
 * SearchDisk_ContinueBackgroundWork. Blocks until in-flight background jobs
 * drain. Test-support primitive used with SearchDisk_FlushNoWait to observe
 * flush-state INFO metrics deterministically. While paused, neither
 * SearchDisk_Flush nor SearchDisk_RunGC may be issued — both wait on the
 * parked worker.
 *
 * @param index Pointer to the disk index spec
 */
void SearchDisk_PauseBackgroundWork(RedisSearchDiskIndexSpec* index);

/**
 * @brief Resume background work paused by SearchDisk_PauseBackgroundWork.
 *
 * @param index Pointer to the disk index spec
 */
void SearchDisk_ContinueBackgroundWork(RedisSearchDiskIndexSpec* index);

/**
 * @brief Whether background work is currently paused on the index's database.
 *
 * @param index Pointer to the disk index spec
 * @return true if background work is paused
 */
bool SearchDisk_IsBackgroundWorkPaused(RedisSearchDiskIndexSpec* index);

/**
 * @brief Open the consistency window on a single index.
 *
 * Disables and cancels manual compactions and closes the numeric consistency gate; does not
 * flush - the caller does that under the vector consistency lock. Idempotent within a cycle.
 * Takes no IndexSpec lock: running on the main thread is what keeps writes out.
 *
 * @param sp Pointer to the IndexSpec (must have a non-NULL diskSpec)
 */
void SearchDisk_OpenConsistencyWindow(IndexSpec *sp);

/**
 * @brief Close the consistency window on a single index, re-enabling compactions.
 *
 * Replaces the former PostFork/ReplicationAbort/HotRestartSaveEnded trio. Tolerates a
 * window that was never opened, so the abort paths need no special case. Pass
 * reopenNumericGate=false on a successful hot restart, where the gate must stay closed
 * through process exit.
 *
 * @param sp Pointer to the IndexSpec
 * @param reopenNumericGate Whether to reopen the numeric consistency gate
 */
void SearchDisk_CloseConsistencyWindow(IndexSpec *sp, bool reopenNumericGate);

/**
 * @brief Update the memory limit used to derive Search disk resource limits.
 *
 * @param memoryLimitBytes Current bigredis-max-ram value in bytes
 */
void SearchDisk_UpdateMemoryLimit(size_t memoryLimitBytes);

/**
 * @brief Update the Search disk resource limits to the current search-disk-buffer-cache-percentage.
 *
 * Call only when SearchDisk_IsInitialized().
 *
 * @param reason Set to a static string that gives the reason, when the result is false
 * @return false if the registered disk indexes do not fit the new maximum memory, or if the disk
 *         backend rejected the value. The limits are then unchanged.
 */
bool SearchDisk_UpdateBufferCachePercentage(const char **reason);

// VecSimDisk's global consistency lock. Declared here to avoid pulling in the full
// vecsim header (which depends on C++ types); resolved at link time.
extern void VecSimDisk_AcquireConsistencyLock(void);
extern void VecSimDisk_ReleaseConsistencyLock(void);

// ---------------------------------------------------------------------------
// Fork × compaction debug coordinator (FT.DEBUG REPL_COMPACTION_COORDINATOR)
// Implemented Rust-side (or stubbed in search_disk.c). See redisearch_disk/src/compaction/debug.rs
// for semantics. Site values must match `compaction::Site`.
// ---------------------------------------------------------------------------

// Lifecycle rendezvous sites; mirrors the Rust `compaction::Site` repr(i32).
typedef enum {
  SEARCH_DISK_SITE_COMPACTION_BEGIN = 0,
  SEARCH_DISK_SITE_COMPACTION_COMPLETED = 1,
  // The cycle's first index_spec_open_consistency_window, before
  // disable_compactions() (main thread); cross-wake source for releasing a
  // compaction the window is about to block on.
  SEARCH_DISK_SITE_CONSISTENCY_WINDOW_OPEN = 2,
  // A numeric split between its Step B scan and its Step C+D commit (GC
  // thread) — the mid-flight, nothing-committed point.
  SEARCH_DISK_SITE_NUMERIC_SPLIT_PRE_COMMIT = 3,
  // index_spec_open_consistency_window right after the consistency gate of the
  // numeric index closes (main thread); cross-wake source for
  // deterministically deferring a held split.
  SEARCH_DISK_SITE_NUMERIC_GATE_CLOSED = 4,
} SearchDiskCompactionSite;

/**
 * @brief Arms or disarms a single-shot pause at `site`.
 *
 * When armed, the next time that lifecycle site is reached its thread parks
 * until released (by a cross-wake, an explicit release, or a bounded
 * backstop timeout). The arm is consumed by the parked thread.
 */
void SearchDisk_DebugCoordinatorArmPause(int site, bool armed);

/**
 * @brief Configures a cross-wake: reaching `trigger` releases `target`.
 *
 * This is what breaks the replication-vs-compaction deadlock — a main-thread
 * site (e.g. CONSISTENCY_WINDOW_OPEN) can release a background compaction it is
 * about to block on. A `target` of -1 clears the link.
 */
void SearchDisk_DebugCoordinatorSetWake(int trigger, int target);

/**
 * @brief Releases a parked site (or pre-arms a release for the next park).
 *
 * Safe to call when nothing is parked. Used for RDB-only replication, where
 * the main thread is never blocked so a plain release works.
 */
void SearchDisk_DebugCoordinatorRelease(int site);

/**
 * @brief Returns how many times `site` has been reached since the last reset.
 */
unsigned int SearchDisk_DebugCoordinatorReached(int site);


/**
 * @brief Resets the coordinator.
 *
 * Clears arrivals, arming, and cross-wakes, and frees any parked waiter.
 * Intended for test teardown so a stuck pause can't poison the next test.
 */
void SearchDisk_DebugResetCompactionController(void);

// These wrappers follow the thread, locking and persistence contract in SlotMigrationAPI.
bool SearchDisk_RegisterSlotTrim(RedisSearchDiskIndexSpec *index, const SearchDiskSlotRange *ranges,
                                 size_t numRanges, t_docId *maxDocId);
void SearchDisk_ForEachPendingSlotTrim(RedisSearchDiskIndexSpec *index,
                                       SearchDiskPendingSlotTrimCallback callback, void *ctx);
SearchDiskSlotTrimResult SearchDisk_RunSlotTrimBatch(
    RedisSearchDiskIndexSpec *index, SearchDiskWriteBatchHandle *batch,
    const SearchDiskSlotRange *ranges, size_t numRanges, t_docId maxDocId,
    size_t maxScanned, SearchDiskSlotTrimCallback callback, void *ctx);
#ifdef __cplusplus
}
#endif
