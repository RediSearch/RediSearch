/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#pragma once

#include "redismodule.h"
#include "redisearch.h"
#include "doc_id_meta.h"
#include "field_spec.h"
#include "index_flags.h"
#include "vecsim/vec_sim_common.h"

#ifdef __cplusplus
extern "C" {
#endif

// Forward declarations to avoid circular dependencies
typedef struct QueryIterator QueryIterator;
typedef struct NumericFilter NumericFilter;
typedef struct QueryError QueryError;
// Forward declarations for the async field loader fn-ptr below. These are
// compatible redeclarations of the canonical typedefs (result_processor.h,
// search_ctx.h, rlookup.h) and avoid pulling those headers in here.
typedef struct ResultProcessor ResultProcessor;
typedef struct RedisSearchCtx RedisSearchCtx;
typedef struct RLookup RLookup;
typedef struct RLookupKey RLookupKey;

// Forward declaration for HiddenString
typedef struct HiddenString HiddenString;

// Forward declaration for the RETURN_STRICT GIL handshake context (aggregate.h).
typedef struct QueryRequest QueryRequest;

// Helper opaque types for the disk API
typedef const void* RedisSearchDisk;
typedef const void* RedisSearchDiskIndexSpec;
typedef const void* RedisSearchDiskInvertedIndex;
typedef const void* RedisSearchDiskIterator;
typedef void* RedisSearchDiskAsyncReadPool;
// Opaque handle to a temporary RDB state object.
//
// Per-field vector in-memory state is NOT carried here — it rides inline
// with each field's own RDB encoding (FieldSpec_RdbSave / FieldSpec_RdbLoad)
// and is deserialized directly into an unbound VecSimIndex written to
// fs->vectorOpts.vecSimIndex; storage is bound to that handle in place at
// LOADING_ENDED.
typedef const void* RedisSearchDiskRdbState;
// Opaque handle for a per-query read view of a disk index.
//
// Created via `IndexDiskAPI.createQueryView` while the spec read lock is held, released via
// `IndexDiskAPI.freeQueryView`. Pass the same handle to `newTermIterator` / `newTagIterator`
// / `newMissingIterator`, to the Rust-side numeric/wildcard iterator entry points and to the
// document-metadata reads of one query. The storage layer defines what the view admits:
// documents whose indexing committed after the view was opened stay invisible to every
// reader that carries the handle, while deletions are tracked outside the view and always
// reflect the current state. The handle must outlive every iterator and in-flight read
// created from it, and must not outlive the originating index spec.
typedef const void* RedisSearchDiskQueryView;

// Opaque handle for the underlying storage-layer write batch.
//
// Allocated and freed by the storage implementation behind this API; the only
// C-visible operations are the create / commit / abort / stage entry points on
// `IndexDiskAPI` and `DocTableDiskAPI`. C-side callers pass the handle through
// the thin wrappers in `search_disk.h` (`SearchDisk_CreateWriteBatch`,
// `SearchDisk_CommitWriteBatch`, `SearchDisk_AbortWriteBatch`, etc.).
typedef struct SearchDiskWriteBatchHandle SearchDiskWriteBatchHandle;

// Inclusive Redis Cluster slot interval.
typedef struct SearchDiskSlotRange {
  uint16_t start;
  uint16_t end;
} SearchDiskSlotRange;

typedef enum {
  SEARCH_DISK_TRIM_RETRY,
  SEARCH_DISK_TRIM_MORE,
  SEARCH_DISK_TRIM_FINISHED,
} SearchDiskSlotTrimResult;

// Commit the staged write batch under the spec write lock and checkpoint gate,
// then finish memory-index updates and accounting before returning success.
// Reject before commit by aborting the batch; never free it inside the callback.
typedef bool (*SearchDiskSlotTrimCallback)(void *ctx, const t_docId *ids, size_t numIds,
                                           uint64_t totalDocLen,
                                           SearchDiskWriteBatchHandle *batch, bool exhausted);

// RAM-only enumeration. The ranges are borrowed for the duration of the callback.
typedef void (*SearchDiskPendingSlotTrimCallback)(void *ctx, const SearchDiskSlotRange *ranges,
                                                  size_t numRanges, t_docId maxDocId);

// Callback function to allocate memory for the key in the scope of the search module memory
typedef char* (*AllocateKeyCallback)(const void*, size_t len);

// Callback function to allocate a new RSDocumentMetadata with ref_count=1 and keyPtr set
typedef RSDocumentMetadata* (*AllocateDMDCallback)(const void* key_data, size_t key_len);

// Callback functions for applying text and tag compaction delta updates.
// The C side owns private_data/update_ctx semantics; Rust treats them as opaque.
//
// Lifecycle, per bounded apply chunk, in calling order:
//
//   beginUpdate(private_data) -> update_ctx    // once before delta apply
//   decrementTrieTermCount(update_ctx, ...)    // 0..N times
//   decrementNumTerms(update_ctx, ...)         // 0 or 1 time
//   decrementTagValueCount(update_ctx, ...)    // 0..N times
//   endUpdate(update_ctx)                      // once after delta apply
//
// `beginUpdate` / `endUpdate` bracket just the delta-apply window and are
// intended for fine-grained protection (e.g. the IndexSpec wrlock around the
// trie/numTerms updates).
typedef struct SearchDiskCompactionCallbacks {
  // Opens an update session and returns opaque update context.
  // Implementations may acquire internal locks here.
  void *(*beginUpdate)(void *private_data);

  // Decrement term doc count in the serving trie.
  bool (*decrementTrieTermCount)(
      void *update_ctx,
      const char *term,
      size_t term_len,
      size_t doc_count_decrement);

  // Decrement numTerms in scoring stats.
  void (*decrementNumTerms)(void *update_ctx, uint64_t num_terms_removed);

  // Subtract removed postings from a disk TAG value; returns true if it became empty.
  bool (*decrementTagValueCount)(void *update_ctx, t_fieldIndex field_index, const char *tag,
                                 size_t tag_len, size_t count);

  // Closes an update session.
  // Implementations may release internal locks here.
  void (*endUpdate)(void *update_ctx);
} SearchDiskCompactionCallbacks;

typedef enum DiskReadFailureReason {
  DISK_READ_NOT_FOUND,
  DISK_READ_EXPIRED,
  DISK_READ_DELETED,
  DISK_READ_ERROR,
} DiskReadFailureReason;

typedef struct AsyncReadFailure {
  uint64_t user_data;
  DiskReadFailureReason reason;
} AsyncReadFailure;

// Result of polling the async read pool
typedef struct AsyncPollResult {
  uint16_t ready_count;   // Number of successful reads in results buffer
  uint16_t failed_count;  // Number of failed reads in failed_reads buffer
  uint16_t pending_count; // Number of reads still in flight
} AsyncPollResult;

// Result structure containing both DMD and user data (for successful reads only)
typedef struct AsyncReadResult {
  RSDocumentMetadata *dmd;  // Pointer to allocated DMD (caller must free with DMD_Return)
  uint64_t user_data;       // Generic user data passed to addAsyncRead (e.g., index, pointer, flags)
} AsyncReadResult;

typedef enum {
  DISK_GC_RUN_OK = 0,
  // Pending changes remain eligible for retry.
  DISK_GC_RUN_RETRY_REQUIRED,
} DiskGCRunResult;

// Stats reported by a single GC attempt, including a retry outcome.
//
// Populated by `IndexDiskAPI::runGC`: the caller zero-initializes the struct
// and the callee fills the fields it knows about.
typedef struct DiskGCRunStats {
  // Number of deleted-ID markers retired; zero when the attempt requires retry.
  size_t num_cleaned_docs;
  // Bytes freed by the compaction (storage layer's view). Signed because
  // future compaction strategies (e.g. block splitting) may transiently
  // allocate more than they free; matches the `InfoGCStats::totalCollectedBytes`
  // convention.
  ssize_t bytes_collected;
  // Wall-clock duration of this compaction cycle, in milliseconds, measured by
  // the disk implementation. Keeping it in this struct lets every per-cycle
  // counter be populated in one place on the disk side.
  size_t cycle_time_ms;
} DiskGCRunStats;

typedef struct SearchDiskResourceConfig {
  size_t memoryLimitBytes;
  size_t maxMemoryPercentage;
  size_t sstReaderPoolSize;
} SearchDiskResourceConfig;

/**
 * Statistics of the document being indexed, passed with each of its terms so the
 * disk index can bound the score of the term's postings without reading the doc
 * table. The same values `putDocument` stores for the document.
 */
typedef struct SearchDiskDocStats {
  float score;           // Document score
  uint32_t maxTermFreq;  // Maximum frequency of any single term in the document
  uint32_t docLen;       // Sum of the frequencies of all terms in the document
} SearchDiskDocStats;

/** A schema field borrowed by the index-open APIs. */
typedef struct SearchDiskField {
  t_fieldIndex fieldIndex;
  FieldType types;
  bool indexMissing;
  /** Borrowed nonempty UTF-8 field name and vector parameters; VECTOR fields only. */
  const char *fieldName;
  size_t fieldNameLen;
  const VecSimParams *vectorParams;
} SearchDiskField;

typedef struct BasicDiskAPI {
  /**
   * @brief Open the disk storage context
   * @param ctx Redis module context
   * @param resourceConfig Resource limits. The maximum-memory percentage of the memory limit
   *        is one budget: the shared cache capacity, to which the shared WBM charges the
   *        write buffers.
   * @param logObfuscation true to enable obfuscation, false to disable
   * @param dropReadCache When true, hints the OS to evict pages after reading
   * @param useDirectReads When true, opens files with O_DIRECT to bypass the OS page cache
   * @param enableStatistics When true, every index database shares one storage-engine
   *        statistics object, reported by `MetricsDiskAPI::debugDiskStats`
   * @return Pointer to the disk context, or NULL on error
   */
  RedisSearchDisk *(*open)(RedisModuleCtx *ctx, const SearchDiskResourceConfig *resourceConfig,
                           bool logObfuscation, bool dropReadCache, bool useDirectReads,
                           bool enableStatistics);
  void (*close)(RedisModuleCtx *ctx, RedisSearchDisk *disk);

  /**
   * @brief Enable or disable obfuscation of index names and field names in Disk log output
   * @param disk Pointer to the disk
   * @param enable true to enable obfuscation, false to disable
   */
  void (*setLogObfuscation)(RedisSearchDisk *disk, bool enable);

  /**
   * @brief Open an index spec and its schema-declared storage.
   * @param ctx Redis module context for BigModule APIs (required for getting DB path)
   * @param disk Pointer to the disk
   * @param indexName Name of the index
   * @param obfuscatedName Obfuscated name of the index (for logging)
   * @param obfuscatedNameLen Length of the obfuscated name
   * @param specId Index incarnation ID used to derive the storage path
   * @param type Document type
   * @param deleteBeforeOpen If true, delete any existing data before opening
   * @param flags The index's `IndexSpec::flags`. Selects which per-posting data TEXT
   *              postings store (`Index_StoreTermOffsets`, `Index_StoreFieldFlags`),
   *              whether term blocks keep score bounds (`Index_DiskScoreSkipping`), and
   *              the doc-table layout (`Index_DiskDocTableRamSlim`).
   *              A backend must reject a requested storage mode it cannot support.
   * @param fields Borrowed schema declarations, used to open CFs with their final options.
   * @param numFields Number of declarations in fields.
   * @param callbacks Callback table for applying compaction delta updates during GC.
   *                  Bound to the IndexSpec for its lifetime; must outlive the IndexSpec.
   * @param private_data Opaque pointer passed back into every callback. Bound to the
   *                     IndexSpec for its lifetime.
   * @param status Receives the reason when the open fails and the disk layer can state it
   *               without exposing server internals (e.g. an index name it cannot use);
   *               left clear otherwise, so the caller supplies a generic message. May be
   *               NULL.
   * @return Pointer to the index spec, or NULL on error
   *
   * @note This both opens the database and registers it with Redis BigModule APIs.
   *       Registration is atomic with creation; there is no separate register step.
   */
  RedisSearchDiskIndexSpec *(*openIndexSpec)(
      RedisModuleCtx *ctx, RedisSearchDisk *disk, const HiddenString *indexName,
      const char *obfuscatedName, size_t obfuscatedNameLen, uint64_t specId,
      DocumentType type, bool deleteBeforeOpen, IndexFlags flags, const SearchDiskField *fields,
      size_t numFields,
      const SearchDiskCompactionCallbacks *callbacks, void *private_data, QueryError *status);
  /**
   * @brief Close an index spec
   * @param disk Pointer to the disk context (for cleanup of index metrics)
   * @param index Pointer to the index spec
   *
   * @note This closes the database but performs no Redis module API calls, so it is safe
   *       to run on a background thread. The matching main-thread teardown
   *       (BigUnregisterDb) is performed by closeIndexOnMainThread, which must be called
   *       before this on the main thread.
   */
  void (*closeIndexSpec)(RedisSearchDisk *disk, RedisSearchDiskIndexSpec *index);
  /**
   * @brief Main-thread half of closing an index: performs every teardown step that needs
   *        the Redis module API (today: BigUnregisterDb).
   * @param ctx Redis module context (required, must be valid)
   * @param index Pointer to the index spec
   *
   * @note Must be called from the main thread with a valid RedisModuleCtx, and must
   *       precede closeIndexSpec. The split exists because closeIndexSpec may run on
   *       a background thread (the StrongRef destructor) and cannot make Redis module
   *       API calls from there.
   */
  void (*closeIndexOnMainThread)(RedisModuleCtx *ctx, RedisSearchDisk *disk, RedisSearchDiskIndexSpec *index);
  /**
   * @brief Save the index spec's disk-related state to RDB.
   *
   * Writes the IndexSpec's partial RDB state. Per-field vector blobs are written inline with each
   * field's own RDB encoding by FieldSpec_RdbSave on the C side — they are
   * NOT part of this payload.
   *
   * @param rdb RedisModuleIO RDB save stream
   * @param index Pointer to the index spec
   */
  void (*indexSpecRdbSave)(RedisModuleIO *rdb, RedisSearchDiskIndexSpec *index);

  /**
   * @brief Check if async I/O is supported by the underlying storage engine
   * @param disk Pointer to the disk
   * @return true if async I/O operations are available, false otherwise
   */
  bool (*isAsyncIOSupported)(RedisSearchDisk *disk);

  /**
   * @brief Set throttle callbacks for vector disk tiered indexes to pause/resume CMD_DENYOOM commands.
   * @param enable Callback to pause CMD_DENYOOM commands (wraps RedisModule_EnablePostponeClients)
   * @param disable Callback to resume CMD_DENYOOM commands (wraps RedisModule_DisablePostponeClients)
   */
  void (*setThrottleCallbacks)(ThrottleCB enable, ThrottleCB disable);

  /**
   * @brief Load the spec's disk-related RDB data into a temporary in-memory object.
   *
   * Called during RDB load when the IndexSpec cannot be created yet (e.g., during replication
   * before SST files arrive). The returned state is consumed by ownership in
   * openIndexSpecWithRdbState, or freed on abort paths with freeRdbState.
   *
   * Per-field vector in-memory state is NOT carried here — it rides inline
   * with each field's own RDB encoding (FieldSpec_RdbLoad) and is
   * deserialized directly into an unbound VecSimIndex written to
   * fs->vectorOpts.vecSimIndex.
   *
   * @param rdb The RedisModuleIO handle for RDB operations
   * @return Pointer to the temporary RDB state, or NULL on error
   */
  RedisSearchDiskRdbState *(*loadRdbToTempObject)(RedisModuleIO *rdb);

  /**
   * @brief Create an IndexSpec from a previously loaded RDB state.
   *
   * Called after SST files are ready (e.g., after FULL_REPLICATION_FINISHED event).
   *
   * Consumes `rdbState` unconditionally — the state is freed by this call
   * regardless of whether IndexSpec creation succeeds or fails. The caller
   * MUST null its pointer after this call, on both paths.
   * The caller has restored the dictionaries for all disk TAG fields.
   *
   * @param disk Pointer to the disk context
   * @param indexName Name of the index
   * @param obfuscatedName Obfuscated name of the index (for logging)
   * @param obfuscatedNameLen Length of the obfuscated name
   * @param specId Index incarnation ID used to derive the storage path
   * @param type Document type for this index
   * @param rdbState Temporary RDB state from loadRdbToTempObject (will be consumed)
   * @param flags The index's `IndexSpec::flags`, as for openIndexSpec.
   * @param fields Borrowed schema declarations, used to open CFs with their final options.
   * @param numFields Number of declarations in fields.
   * @param callbacks Callback table for applying compaction delta updates during GC.
   *                  Bound to the IndexSpec for its lifetime; must outlive the IndexSpec.
   * @param private_data Opaque pointer passed back into every callback. Bound to the
   *                     IndexSpec for its lifetime.
   * @return Pointer to the created IndexSpec, or NULL on error
   */
  RedisSearchDiskIndexSpec *(*openIndexSpecWithRdbState)(
      RedisModuleCtx *ctx, RedisSearchDisk *disk, const HiddenString *indexName,
      const char *obfuscatedName, size_t obfuscatedNameLen, uint64_t specId,
      DocumentType type, RedisSearchDiskRdbState *rdbState, IndexFlags flags,
      const SearchDiskField *fields, size_t numFields, const SearchDiskCompactionCallbacks *callbacks, void *private_data);

  /**
   * @brief Free a temporary RDB state object.
   *
   * Use on abort paths where openIndexSpecWithRdbState was never called (that
   * function already consumes the state on both success and failure).
   *
   * @param rdbState The state to free (may be NULL)
   */
  void (*freeRdbState)(RedisSearchDiskRdbState *rdbState);

  /**
   * @brief Update the memory limit and derived resource capacities.
   *
   * @param disk Pointer to the disk context
   * @param memoryLimitBytes Current bigredis-max-ram value in bytes
   * @param maxMemoryPercentage Current search-disk-cache-limit-percentage value
   * @return true if all derived capacities were applied. false if the values were rejected, in
   *         which case no capacity changed.
   */
  bool (*updateMemoryLimit)(RedisSearchDisk *disk, size_t memoryLimitBytes,
                            size_t maxMemoryPercentage);

  /**
   * @brief Charge one index against the open-files reservation, requesting more
   * of the process's RLIMIT_NOFILE headroom from Redis if the current grant is insufficient.
   *
   * Real admission check: used only for new-index creation, from SearchDisk_CanCreateIndex.
   * On refusal, no usage is charged. On success, release via releaseOpenFiles if the index
   * is not actually opened (e.g. a later step in the same creation fails).
   *
   * @param disk Pointer to the disk context
   * @return true if the reservation was granted
   */
  bool (*reserveOpenFiles)(RedisSearchDisk *disk);

  /**
   * @brief Undo a reserveOpenFiles charge that was never matched by an opened index.
   *
   * @param disk Pointer to the disk context
   */
  void (*releaseOpenFiles)(RedisSearchDisk *disk);

  /**
   * Reserve FD headroom for unopened RDB indexes in addition to live disk handles.
   * Does not charge an index or leave a pending create reservation. Successful opens
   * charge the reservation themselves; an aborted load leaves reusable headroom.
   * Must run on the main thread before SST loading is committed.
   */
  bool (*reserveRestoreOpenFiles)(RedisSearchDisk *disk, size_t unopenedIndexCount);

  /**
   * Create a result processor that loads document fields from disk asynchronously.
   *
   * Drop-in replacement for RPLoader_New: the pipeline calls this instead of
   * RPLoader_New whenever the spec is disk-backed. The returned ResultProcessor
   * must set QEXEC_S_HAS_LOAD in *outStateFlags when it will load fields,
   * mirroring RPLoader_New, so downstream cursor handling (HasLoader) treats it
   * as a loader.
   *
   * @param sctx          Search context (owns the spec and the disk handle)
   * @param reqflags      Request flags (QEXEC_F_*)
   * @param lk            Lookup the loaded fields are written into
   * @param keys          Keys to load; NULL with nkeys 0 to load all fields
   * @param nkeys         Number of entries in `keys`
   * @param outStateFlags Out: OR'd with QEXEC_S_HAS_LOAD when loading is scheduled
   * @return A valid ResultProcessor. Like RPLoader_New, construction is infallible:
   *         allocation goes through the module allocator (aborts on OOM), so this
   *         must not return NULL. Disk-read failures surface later, at RP execution.
   */
  ResultProcessor *(*newAsyncLoaderResultProcessor)(RedisSearchCtx *sctx, uint32_t reqflags,
                                                    RLookup *lk, const RLookupKey **keys,
                                                    size_t nkeys, uint32_t *outStateFlags);

  /**
   * Hand the disk async-loader result processor its request sync context, so it can perform
   * the same RETURN_STRICT GIL deadlock-avoidance handshake as RP_SAFE_LOADER (see
   * `QueryRequest_SafeLoaderEnterGIL` / `ExitGIL` in aggregate.h).
   *
   * @param rp  The disk async-loader ResultProcessor, previously returned by
   *            `newAsyncLoaderResultProcessor`.
   * @param request `QueryRequest *`, or NULL to clear.
   */
  void (*asyncLoaderSetSyncCtx)(ResultProcessor *rp, QueryRequest *request);

  /**
   * Accumulated document-field completion-wait time in nanoseconds; zero if profiling is disabled.
   * rp must be a live processor returned by newAsyncLoaderResultProcessor, with no concurrent mutation.
   * Keep this field last in BasicDiskAPI (C and Rust build this struct together).
   */
  uint64_t (*asyncLoaderGetAsyncWaitTime)(ResultProcessor *rp);
} BasicDiskAPI;

typedef struct IndexDiskAPI {
  /**
   * @brief Request the index to be deleted, once closeIndexSpec is called the index will be deleted from the disk.
   *
   * @param index Pointer to the index
   */
  void (*markToBeDeleted)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Opens a new write batch bound to the given index.
   *
   * The returned batch accumulates `indexTerm` / `indexTags` / `putDocument` writes
   * until the caller commits it (via `commitWriteBatch`) or aborts it (via
   * `abortWriteBatch`). The handle remains valid after commit/abort and must
   * eventually be released via `freeWriteBatch`. The batch must not outlive `index`.
   *
   * @param index Pointer to the index this batch will write to
   * @return Pointer to the new batch, or NULL if the index pointer is invalid
   */
  SearchDiskWriteBatchHandle *(*createWriteBatch)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Atomically commits all writes staged on `batch` to the database.
   *
   * Leaves `batch` valid and empty; a subsequent commit/abort is a no-op. The
   * caller still owns the handle and must release it via `freeWriteBatch`.
   *
   * @param batch Pointer to the batch returned by `createWriteBatch`
   * @return true if the commit succeeded, false otherwise
   */
  bool (*commitWriteBatch)(SearchDiskWriteBatchHandle *batch);

  /**
   * @brief Discards all writes staged on `batch` without touching the database.
   *
   * Leaves `batch` valid and empty. The caller still owns the handle and must
   * release it via `freeWriteBatch`.
   *
   * @param batch Pointer to the batch returned by `createWriteBatch`
   */
  void (*abortWriteBatch)(SearchDiskWriteBatchHandle *batch);

  /**
   * @brief Releases the heap allocation backing `batch`.
   *
   * Null-safe: passing NULL is a no-op so callers can invoke this
   * unconditionally from cleanup paths. Staged writes that were never committed
   * are discarded.
   *
   * @param batch Pointer to the batch returned by `createWriteBatch`, or NULL
   */
  void (*freeWriteBatch)(SearchDiskWriteBatchHandle *batch);

  /**
   * @brief Indexes a term for fulltext search
   *
   * Stages an inverted-index write for the specified term into `batch`. The
   * write is not visible to the database until the batch is committed via
   * `commitWriteBatch`. Used for fulltext field indexing.
   *
   * Callers must check the return value — a `false` indicates the implementation
   * rejected this particular term (e.g. invalid UTF-8) and skipped staging it.
   * Other staged writes on the same batch are unaffected.
   *
   * @param index Pointer to the index
   * @param batch Open write batch to append the write to (must have been returned by
   * `createWriteBatch(index)`)
   * @param term Term to associate the document with
   * @param termLen Length of the term
   * @param docId Document ID to index
   * @param fieldMask Field mask indicating which fields are present in the document
   * @param freq Frequency of the term in the document
   * @param docStats Statistics of the document being indexed
   * @param offsets Pointer to varint-encoded term offset data (can be NULL)
   * @param offsetsLen Length of the offsets data in bytes
   * @return true if the write was staged successfully, false if the input was rejected
   */
  bool (*indexTerm)(RedisSearchDiskIndexSpec *index, SearchDiskWriteBatchHandle *batch,
                    const char *term, size_t termLen, t_docId docId, t_fieldMask fieldMask,
                    uint32_t freq, SearchDiskDocStats docStats, const uint8_t *offsets,
                    size_t offsetsLen);

  /**
   * @brief Indexes multiple tag values for a document
   *
   * Stages inverted-index writes for each tag value into `batch`. The writes are
   * not visible to the database until the batch is committed via `commitWriteBatch`.
   * Used for tag field indexing. Creates a new column family if this is the first
   * time indexing this tag field, and registers it with Redis BigModule.
   *
   * On a partial failure (e.g. a rejected tag value), the call short-circuits
   * and returns `false`. Tags already staged in this call remain on the batch;
   * the caller is expected to surface the failure to its add-document context
   * so the batch is later aborted by the OSS indexing flow.
   *
   * @param ctx Redis module context for BigModule APIs (used to register new CFs)
   * @param index Pointer to the index
   * @param batch Open write batch to append the writes to (must have been returned by `createWriteBatch(index)`)
   * @param values Array of tag values to associate the document with.
   *               NOTE: The array may contain NULL entries (e.g., from tokenization).
   *               Implementations must check for NULL before dereferencing each entry.
   * @param numValues Number of tag values in the array
   * @param docId Document ID to index
   * @param fieldIndex Field index for the tag field
   * @return true if all writes were staged successfully, false if any value was rejected
   */
  bool (*indexTags)(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index, SearchDiskWriteBatchHandle *batch, const char **values, size_t numValues, t_docId docId, t_fieldIndex fieldIndex);

  /**
   * @brief Stages every numeric value of a document's field on a write batch.
   *
   * Called once per field: with one value for a single-value field, or with
   * every value a multi-value JSON field yields. The values may come in any
   * order and may repeat; a document matches a range if any of them falls in
   * it, and repeated values count once. The writes are not durable until the
   * batch is committed via `commitWriteBatch`.
   *
   * Creates a new column family the first time `fieldIndex` is indexed and
   * registers it with Redis BigModule via `ctx`, matching the tag-indexing
   * lifecycle — so dynamically-added CFs are visible to checkpoint/SST
   * replication without waiting for a reopen.
   *
   * GEO fields stage their geohashes through this call too; `fieldType` tells
   * the storage layer which of the two the field is, so it can keep their
   * postings apart without consulting the schema.
   *
   * On `false` (a NaN value, more values than one entry can hold, or a
   * `fieldType` other than NUMERIC or GEO), nothing from this call is staged,
   * but earlier fields of the document may be; the caller is expected to
   * surface the failure so the OSS indexing flow aborts the batch.
   *
   * @param ctx Redis module context for BigModule APIs (used to register new CFs)
   * @param index Pointer to the index
   * @param batch Open write batch to append the writes to (must have been returned by `createWriteBatch(index)`)
   * @param values The field's numeric values, or a GEO field's geohashes. May be NULL only when `numValues` is 0.
   * @param numValues Number of values in the array; 0 stages nothing and returns true
   * @param docId Document ID to index
   * @param fieldIndex Field index for the numeric or GEO field
   * @param fieldType `INDEXFLD_T_NUMERIC` or `INDEXFLD_T_GEO`
   * @return true if the writes were staged successfully, false if the input was rejected
   */
  bool (*indexNumerics)(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index, SearchDiskWriteBatchHandle *batch, const double *values, size_t numValues, t_docId docId, t_fieldIndex fieldIndex, FieldType fieldType);

  /**
   * @brief Deletes a document by its doc ID directly, removing it from the doc table and marking its ID as deleted
   *
   * Used by the metadata unlink callback where the docId is already known
   * (no key-to-docId lookup needed).
   *
   * The row is not read: the caller holds the document's length (DocIdMeta, or
   * `getDocumentLength` for metadata written before lengths were recorded) and accounts for it
   * only when this returns true.
   *
   * @param handle Handle to the document table
   * @param docId Document ID to delete
   * @param key The key that maps to `docId`; its slot tells a document a slot trim already
   *        removed from a live one.
   * @param keyLen Length of `key` in bytes
   * @return true if the document was deleted; false if it was already removed (a deletion
   *         marker or a slot trim) or on a storage error
   */
  bool (*deleteDocumentById)(RedisSearchDiskIndexSpec* handle, t_docId docId, const char *key, size_t keyLen);

  /**
   * @brief Reads a document's length from its doc-table row (a synchronous disk read)
   *
   * Only for key metadata that recorded no length (DOCID_META_DOCLEN_UNKNOWN); every other
   * path takes the length from DocIdMeta.
   *
   * @param handle Handle to the document table
   * @param docId Document ID to read
   * @param docLen Receives the length when the row exists
   * @return true if the row exists, false if it does not or on a storage error
   */
  bool (*getDocumentLength)(RedisSearchDiskIndexSpec* handle, t_docId docId, uint32_t *docLen);

   /**
   * @brief Creates a new iterator for the inverted index
   *
   * @param index Pointer to the index
   * @param term Pointer to the query term (contains term string, idf, bm25_idf)
   * @param fieldMask Field mask indicating which fields are present in the document
   * @param weight Weight for the iterator (used in scoring)
   * @param numDocs The term's document count from the terms trie, reported as the iterator's estimate
   * @param needsOffsets Whether the query needs term offset data (for scoring or phrase matching)
   * @param view Required per-query read view. Must have been returned by
   *                 `createQueryView(index)` and must remain valid until the returned iterator is freed.
   * @param status QueryError to populate with the cause when creation fails (may be NULL)
   * @return Pointer to the created iterator, or NULL if creation failed
   */
  QueryIterator *(*newTermIterator)(RedisSearchDiskIndexSpec* index, RSQueryTerm* term, t_fieldMask fieldMask, double weight, size_t numDocs, bool needsOffsets, RedisSearchDiskQueryView *view, QueryError* status);

  /**
   * @brief Creates a new iterator for a tag index
   *
   * @param index Pointer to the index
   * @param tok Pointer to the token (contains tag string and length)
   * @param fieldIndex Field index for the tag field
   * @param weight Weight for the iterator (used in scoring)
   * @param numDocs The tag's document count from the TAG trie, reported as the iterator's estimate
   * @param view Required per-query read view. Must have been returned by
   *                 `createQueryView(index)` and must remain valid until the returned iterator is freed.
   * @param status QueryError to populate with the cause when creation fails (may be NULL)
   * @return Pointer to the created iterator, or NULL if creation failed
   */
  QueryIterator *(*newTagIterator)(RedisSearchDiskIndexSpec* index, const RSToken* tok, t_fieldIndex fieldIndex, double weight, size_t numDocs, RedisSearchDiskQueryView *view, QueryError* status);

  /**
   * @brief Open a per-query read view of this index.
   *
   * The returned handle is passed to `newTermIterator`, `newTagIterator`,
   * `newMissingIterator`, the Rust-side numeric/wildcard iterator entry points and the
   * document-metadata reads of one query, so they all agree on which documents the query
   * can see (see `RedisSearchDiskQueryView`). Call it while holding the spec read lock and
   * open the query's iterators before releasing it, so the view and the iterators match
   * the in-memory index state the query planner consults. The handle must remain alive
   * until its iterators and outstanding metadata reads have finished.
   *
   * @param index Pointer to the index spec
   * @return View handle, or NULL on error (e.g. index is NULL)
   */
  RedisSearchDiskQueryView *(*createQueryView)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Release a read view previously returned by `createQueryView`.
   *
   * Safe to call with NULL (no-op). After this call, the handle must not be used.
   *
   * @param view View handle returned by `createQueryView`
   */
  void (*freeQueryView)(RedisSearchDiskQueryView *view);

  /**
   * @brief Run a GC compaction cycle on the disk index.
   *
   * Synchronously runs a full compaction on the inverted index column family,
   * removing entries for deleted documents. The in-memory delta is applied via
   * the `SearchDiskCompactionCallbacks` table bound to the IndexSpec at
   * openIndexSpec time.
   *
   * On every normal return, `stats` is populated with per-attempt counters
   * (see `DiskGCRunStats`). Caller MUST zero-initialize `stats` before the
   * call. See `DiskGCRunResult` for recoverable failure handling.
   *
   * @param index Pointer to the disk index
   * @param stats Caller-allocated, zero-initialized stats out-parameter
   *              (MUST NOT be NULL)
   */
  DiskGCRunResult (*runGC)(RedisSearchDiskIndexSpec *index, DiskGCRunStats *stats);

  /**
   * @brief Get the total disk usage for this index.
   *
   * @param index Pointer to the disk index
   * @return Total disk usage in bytes
   */
  uint64_t (*getDiskUsage)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Flush all to disk
   *
   * Forces all memory to be flushed to disk
   *
   * @param index Pointer to the disk index
   */
  void (*flush)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Schedule a flush to disk without waiting for it
   *
   * Unlike `flush`, returns immediately instead of blocking until the flush
   * completes.
   *
   * @param index Pointer to the disk index
   */
  void (*flushNoWait)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Debug only: fully compact the disk storage that `runGC` does not
   *
   * Backs FT.DEBUG GC_FORCEINVOKE ... COMPACT_ALL. Blocks until done.
   *
   * @param index Pointer to the disk index
   * @return true on success, false if the compaction was cancelled (e.g. inside
   *         a consistency window). A failed compaction aborts the process, as in
   *         `runGC`.
   */
  bool (*compactNonGcStorage)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Pause background flush and compaction work on the index's database.
   *
   * Reference-counted: each call must be balanced by continueBackgroundWork.
   * Blocks until in-flight background jobs drain, after which no new
   * flush/compaction is scheduled until resumed. Test-support primitive used
   * with flushNoWait to observe flush-state INFO metrics deterministically.
   *
   * @param index Pointer to the disk index
   */
  void (*pauseBackgroundWork)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Resume background work paused by pauseBackgroundWork.
   *
   * @param index Pointer to the disk index
   */
  void (*continueBackgroundWork)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Whether background work is currently paused on the index's database.
   *
   * Lets callers refuse a blocking flush while paused (which would deadlock).
   *
   * @param index Pointer to the disk index
   * @return true if background work is paused
   */
  bool (*isBackgroundWorkPaused)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Open a consistency window on one index. Main thread; no IndexSpec lock held.
   *
   * Replaces the former preCheckpoint/preFork pair. Called exactly once per window, at the
   * point that starts it (SST PRE_CHECKPOINT, or a foreground hot-restart save) - and for a
   * spec created while a window is already open, when it is created. PRE_FORK does not call
   * this: it inherits the window and only re-flushes under the vector lock. The caller owns
   * that pairing, so this needs no idempotence of its own.
   *
   * Must disable and cancel manual compactions, and close the numeric consistency gate.
   * Must NOT flush: the caller flushes separately via `flush`, after taking the vector
   * consistency lock, so vector-job writes are excluded from the snapshot too. Cancelling
   * compactions here is what lets the caller's disk-GC drain finish promptly. Both effects
   * last until closeConsistencyWindow.
   *
   * POST_CHECKPOINT has no matching disk hook - OSS handles it on its own.
   *
   * @param index Pointer to the disk index spec
   */
  void (*openConsistencyWindow)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Close the consistency window on one index.
   *
   * Replaces the former postFork/replicationAbort/hotRestartSaveEnded trio. Called exactly
   * once per window that was opened - at POST_FORK, at ABORT from anywhere in the cycle, or
   * at the end of a foreground save, whichever comes first.
   *
   * Always re-enables compactions. Reopens the numeric consistency gate only when
   * `reopenNumericGate` is true - a successful hot restart passes false, because the
   * process exits shortly and reopening would let a deferred split finalize after the RDB
   * serialized its pre-finalize state.
   *
   * @param index Pointer to the disk index spec
   * @param reopenNumericGate Whether to reopen the numeric consistency gate
   */
  void (*closeConsistencyWindow)(RedisSearchDiskIndexSpec *index, bool reopenNumericGate);

  /**
   * @brief Debug: dump a numeric field's in-memory bucket routing map.
   *
   * Writes a JSON array describing every bucket of the field's map (max
   * value, state, entry count) into memory obtained from `allocate`, so the
   * caller owns the result through its own allocator. Returns NULL when the
   * field has no numeric index on this handle.
   *
   * @param index Pointer to the disk index spec
   * @param fieldIndex The numeric field's index
   * @param allocate Copying allocator for the returned string (e.g. sdsnewlen)
   */
  char *(*debugDumpNumericBucketMap)(RedisSearchDiskIndexSpec *index, t_fieldIndex fieldIndex, AllocateKeyCallback allocate);

  /**
   * Stage doc-ids-only postings for INDEXMISSING fields absent from a document.
   * `fields` contains `numFields` global schema field indexes and is borrowed
   * only for this call. No field-expiration state is passed to disk.
   * `batch` must belong to `index`. On false, the caller must abort the batch,
   * including any missing postings already staged. These postings must never
   * increment num_records. Shared missing storage must already be initialized.
   */
  bool (*indexMissingFields)(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                             SearchDiskWriteBatchHandle *batch, const t_fieldIndex *fields,
                             size_t numFields, t_docId docId);

  /**
   * Open the missing postings for a global schema field index through the query's
   * read view (from createQueryView(index), valid until the iterator is freed).
   * An unwritten field produces an empty iterator. On failure, return NULL and
   * populate status. The iterator reports InvIdxMissing / MISSING in profiles.
   */
  QueryIterator *(*newMissingIterator)(RedisSearchDiskIndexSpec *index, t_fieldIndex fieldIndex,
                                       RedisSearchDiskQueryView *view, QueryError *status);

  /** GC worker only. Reports whether a column family compacted by runGC has
   * reached the backend's L0 file threshold.
   */
  bool (*gcL0Pressure)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief At least the score of every document visible to a `RedisSearchDiskQueryView`
   * opened before the call, NaN never: +inf when the index cannot tell. Score skipping bounds
   * the leaves whose contribution is a fixed fraction of the document's score with it, so a
   * query reads it after opening its view. Never decreases while the index is open, so the
   * value stays valid for the whole query. No I/O.
   */
  double (*maxDocScore)(RedisSearchDiskIndexSpec *index);
} IndexDiskAPI;

/** Disk index operations supporting slot migration. */
typedef struct SlotMigrationAPI {
  // Main thread, under the spec write lock; no I/O. Capture a stable maxDocId and
  // register logical intent keyed by normalized ranges and cutoff. Retain ranges, cutoff and
  // progress across supported recovery, including before the first batch. Called at the trim
  // notification after ownership transfer and earlier writes have drained.
  // Registration immediately hides covered IDs at query metadata delivery.
  // Valid normalized ranges must register successfully; false denotes a contract failure.
  // Existing documents must not change slots while cleanup is pending.
  // This API does not control Redis migration admission.
  bool (*registerTrim)(RedisSearchDiskIndexSpec *index, const SearchDiskSlotRange *ranges,
                       size_t numRanges, t_docId *maxDocId);
  // Main thread, under the spec write lock; no I/O. Enumerate restored logical
  // jobs after restore so Search can schedule unfinished cleanup. The backend restores visibility.
  void (*forEachPendingTrim)(RedisSearchDiskIndexSpec *index,
                             SearchDiskPendingSlotTrimCallback callback, void *ctx);
  // Serialize complete read/commit turns per index on the cleanup worker.
  // The caller owns an open, empty batch for this index through the entire call.
  // Stages deletions and commit hooks before invoking the callback.
  // Worker only, without GIL/spec lock. Scan at most maxScanned membership records,
  // counting skipped IDs too. Resume after the last applied batch even if GC has
  // reclaimed its records. Invoke callback at most once, including an empty batch
  // to commit progress or completion. Only successful commit publishes deletion markers and progress.
  // FINISHED requires successful application of the final exhausted batch.
  // RETRY denotes a stale scan, storage failure or declined callback; caller-contract
  // violations are fatal. maxScanned must be positive and the ranges/cutoff job must be pending.
  SearchDiskSlotTrimResult (*runTrimBatch)(RedisSearchDiskIndexSpec *index,
                                           SearchDiskWriteBatchHandle *batch,
                                           const SearchDiskSlotRange *ranges, size_t numRanges,
                                           t_docId maxDocId, size_t maxScanned,
                                           SearchDiskSlotTrimCallback callback, void *ctx);
} SlotMigrationAPI;

typedef struct DocTableDiskAPI {
  /**
   * @brief Stages a new document insert into `batch`.
   *
   * Assigns a new document ID and stages the document metadata write on `batch`. If
   * `oldDocId` is provided (non-zero), staging also queues deletion of the old
   * doc-table entry, and the old doc is marked deleted in the in-memory bitmap only
   * once the batch commits successfully.
   *
   * The new document ID is assigned synchronously and returned; even if the batch is
   * later aborted, the ID is not reused.
   *
   * Returns 0 on failure (input rejected, internal staging error). The caller
   * is expected to mark the add-document context errored so the batch is later
   * aborted by the OSS indexing flow.
   *
   * @param handle Handle to the document table
   * @param batch Open write batch to append the write to (must have been returned by `createWriteBatch(handle)`)
   * @param key Document key
   * @param keyLen Length of the document key
   * @param score Document score (for ranking)
   * @param flags Document flags
   * @param maxTermFreq Maximum frequency of any single term in the document
   * @param docLen Sum of the frequencies of all terms in the document
   * @param oldLen Pointer to an integer to store the length of the replaced document:
   *        `knownOldLen` when known, otherwise the old row's value (0 for a new document)
   * @param documentTtl Document expiration time (must be positive if Document_HasExpiration flag is set; must be 0 and is ignored if the flag is not set)
   * @param oldDocId In/out old ID from DocIdMeta. Cleared when the old row is known to be gone:
   *        read from the doc table when `knownOldLen` is unknown, otherwise inferred from the
   *        in-memory deletion markers and the slot trims the index remembers.
   * @param knownOldLen The old document's length as recorded in DocIdMeta, or
   *        DOCID_META_DOCLEN_UNKNOWN. When known, the old doc-table row is not read.
   * @return New document ID, or 0 on error
   */
  t_docId (*putDocument)(RedisSearchDiskIndexSpec* handle, SearchDiskWriteBatchHandle *batch, const char* key, size_t keyLen, float score, uint32_t flags, uint32_t maxTermFreq, uint32_t docLen, uint32_t *oldLen, t_expirationTimePoint documentTtl, t_docId *oldDocId, uint32_t knownOldLen);

  /**
   * @brief Returns whether the docId is in the deleted set
   *
   * The storage layer tracks deletions outside the per-query read view, so this
   * check always reflects the current state; there is no view parameter.
   *
   * @param handle Handle to the document table
   * @param docId Document ID to check
   * @return true if deleted, false if not deleted or on error
   */
  bool (*isDocIdDeleted)(RedisSearchDiskIndexSpec* handle, t_docId docId);

  /**
   * @brief Gets document metadata by document ID
   *
   * @param handle Handle to the document table
   * @param docId Document ID
   * @param dmd Pointer to the document metadata structure to populate
   * @param allocate_key Callback to allocate memory for the key
   * @param expiration_point Current time for expiration check, or NULL to skip expiration check.
   * @param view Optional per-query read view, or NULL to read outside any query.
   *                 When non-NULL, must have been returned by `IndexDiskAPI.createQueryView(index)`
   *                 (where `index` is the same index this `handle` belongs to) and must remain
   *                 valid for the duration of this call.
   * @param failure_reason Required output written when the read fails.
   * @return true if found and visible, false if missing, expired, deleted, or on error
   */
  bool (*getDocumentMetadata)(RedisSearchDiskIndexSpec* handle, t_docId docId, RSDocumentMetadata* dmd, AllocateKeyCallback allocate_key, const t_expirationTimePoint* expiration_point, RedisSearchDiskQueryView *view, DiskReadFailureReason *failure_reason);

  /**
   * @brief Gets the maximum document ID assigned in the index
   *
   * @param handle Handle to the document table
   * @return The maximum document ID, or 0 if the index is empty
   */
  t_docId (*getMaxDocId)(RedisSearchDiskIndexSpec* handle);

  /**
   * @brief Gets the count of deleted document IDs
   *
   * @param handle Handle to the document table
   * @return The number of deleted document IDs
   */
  uint64_t (*getDeletedIdsCount)(RedisSearchDiskIndexSpec* handle);

  /**
   * @brief Gets all deleted document IDs (used for debugging)
   *
   * Fills the provided buffer with deleted document IDs. The caller must ensure
   * the buffer is large enough to hold all deleted IDs (use getDeletedIdsCount first).
   *
   * @param handle Handle to the document table
   * @param buffer Buffer to fill with deleted document IDs
   * @param buffer_size Size of the buffer (number of t_docId elements)
   * @return The number of IDs written to the buffer
   */
  size_t (*getDeletedIds)(RedisSearchDiskIndexSpec* handle, t_docId* buffer, size_t buffer_size);

  /**
   * @brief Creates an async read pool for batched document metadata reads
   *
   * The pool allows adding async read requests up to a maximum concurrency limit,
   * and polling for completed results. This enables I/O parallelism for query processing.
   *
   * Every read issued through this pool (via `addAsyncRead` / `pollAsyncReads`) observes
   * the documents the iterators built from the same `view` can return.
   *
   * The view must outlive every async read issued through the pool, not just the pool
   * handle itself: the storage layer may hold on to it until the I/O completion fires,
   * and `freeAsyncReadPool` does not cancel or wait for in-flight reads. The caller must
   * therefore drain the pool (poll until pending == 0) before calling `freeAsyncReadPool`,
   * so the view stays valid until every in-flight callback has run.
   *
   * @param handle Handle to the index
   * @param max_concurrent Maximum number of concurrent pending reads
   * @param isProfiled Select completion-wait measurement at pool creation
   * @param view Per-query read view the pool reads through. Must have been returned by
   *                 `IndexDiskAPI.createQueryView(index)` (where `index` is the same index
   *                 this `handle` belongs to) and must remain valid for the lifetime of
   *                 every in-flight read, as described above. A NULL handle is rejected:
   *                 the function returns NULL and no pool is created (the caller is expected
   *                 to fall back to synchronous reads).
   * @return Opaque handle to the pool, or NULL on error or when `view` is NULL. Must be
   *         freed with freeAsyncReadPool.
   */
  RedisSearchDiskAsyncReadPool (*createAsyncReadPool)(RedisSearchDiskIndexSpec* handle, uint16_t max_concurrent, RedisSearchDiskQueryView *view, bool isProfiled);

  /**
   * @brief Adds an async read request to the pool for the given document ID
   *
   * @param pool Pool handle from createAsyncReadPool
   * @param docId Document ID to read
   * @param user_data Generic user data to associate with this read (returned in AsyncReadResult)
   * @return true if the request was added, false if the pool is at capacity
   */
  bool (*addAsyncRead)(RedisSearchDiskAsyncReadPool pool, t_docId docId, uint64_t user_data);

  /**
   * @brief Polls the pool for ready results
   *
   * Checks for completed async reads and fills two buffers:
   * - results: successful reads with valid DMDs
   * - failed_reads: request identifiers and reasons for unsuccessful reads
   *
   * Both buffers are required and must have capacity > 0. Polling stops when either buffer
   * is full, so callers should size buffers appropriately for their use case.
   *
   * @param pool Pool handle from createAsyncReadPool
   * @param timeout_ms 0 for non-blocking, >0 to wait up to that many milliseconds
   * @param results Buffer to fill with successful AsyncReadResult structures (DMD + user_data)
   * @param results_capacity Size of the results buffer (must be > 0)
   * @param failed_reads Buffer of failed request identifiers and reasons
   * @param failed_capacity Size of the failed_reads buffer (must be > 0)
   * @param expiration_point Current time for expiration check.
   * @param allocate_dmd Callback to allocate a new RSDocumentMetadata with ref_count=1 and keyPtr
   * @return AsyncPollResult with counts of ready, failed, and pending reads
   */
  AsyncPollResult (*pollAsyncReads)(RedisSearchDiskAsyncReadPool pool, uint32_t timeout_ms,
                                    AsyncReadResult* results, uint16_t results_capacity,
                                    AsyncReadFailure* failed_reads, uint16_t failed_capacity,
                                    t_expirationTimePoint expiration_point,
                                    AllocateDMDCallback allocate_dmd);

  /**
   * @brief Frees the async read pool.
   *
   * Does NOT cancel or wait for in-flight reads (see `createAsyncReadPool`): the
   * caller must have drained the pool (polled until pending == 0) before calling
   * this, or otherwise guaranteed the read view outlives every in-flight read.
   *
   * @param pool Pool handle from createAsyncReadPool
   */
  void (*freeAsyncReadPool)(RedisSearchDiskAsyncReadPool pool);

  /**
   * @brief Replaces the key name in document metadata for a given document ID
   *
   * Used when a Redis key is renamed - updates the document metadata to reflect
   * the new key name while keeping the same document ID and all other metadata
   * (score, flags, expiration, etc.) unchanged.
   *
   * @param handle Handle to the document table
   * @param docId Document ID whose key should be replaced
   * @param newKey New key name
   * @param newKeyLen Length of the new key
   * @return true if the document was found and updated, false if not found or on error
   */
  bool (*replaceKey)(RedisSearchDiskIndexSpec* handle, t_docId docId, const char* newKey, size_t newKeyLen);
  /**
   * Return accumulated query-worker wait time for async document metadata reads, in nanoseconds.
   * Requires a live, non-NULL pool created with isProfiled=true and no concurrent mutation.
   */
  uint64_t (*asyncReadPoolGetAsyncWaitTime)(RedisSearchDiskAsyncReadPool pool);

  /**
   * Returns whether resident metadata answers admission for docId. When it does,
   * visible specifies whether the row exists. Pass a zero-initialized dmd for
   * scalar admission. Pin its key for resolveDocumentKeys only when a consumer
   * will need it. A visibility-only caller passes NULL dmd and pinKey=false.
   * The callback writes scalars only, and leaves dmd untouched unless it returns a visible row.
   */
  bool (*getResidentMetadata)(RedisSearchDiskIndexSpec* index, RedisSearchDiskQueryView* view,
                             t_docId docId, const t_expirationTimePoint* now, bool pinKey,
                             RSDocumentMetadata* dmd, bool* visible);

  /** Resolves the keys of admitted rows using their binding in view, on a query worker.
   *  Any keys installed before a failure still belong to their caller-owned rows. */
  bool (*resolveDocumentKeys)(RedisSearchDiskIndexSpec* index, RedisSearchDiskQueryView* view,
                              RSDocumentMetadata* const* rows, size_t count,
                              AllocateKeyCallback allocateKey);
} DocTableDiskAPI;

typedef struct VectorDiskAPI {
  /**
   * @brief Creates a disk-based vector index.
   *
   * The returned handle is a VecSimIndex* that can be used with all standard
   * VecSimIndex_* functions (AddVector, TopKQuery, etc.) due to polymorphism.
   *
   * @param ctx Redis module context for BigModule APIs
   * @param index Pointer to the index spec (provides storage context)
   * @param params Vector index parameters
   * @return VecSimIndex* handle, or NULL on error
   */
  void* (*createVectorIndex)(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec* index, const VecSimParamsDisk* params);

  /**
   * @brief Frees a disk-based vector index.
   *
   * @param vecIndex The vector index handle returned by createVectorIndex
   */
  void (*freeVectorIndex)(void* vecIndex);

  /**
   * @brief Check whether a disk vector index contains data.
   *
   * @param vecIndex VecSimIndex* handle for the field
   * @param takeLocks Whether to synchronize with concurrent index mutations
   * @return true when the index contains data, false otherwise
   */
  bool (*vectorIndexHasData)(void *vecIndex, bool takeLocks);

  /**
   * @brief Stream the in-memory state of a quiesced VecSimIndex* directly
   *        into a RedisModuleIO RDB stream.
   *
   * The HNSW graph metadata and SQ8 vectors are written through the RDB
   * callbacks one scalar/buffer at a time, with no intermediate Vec<u8>
   * buffering. Caller must ensure the index is quiesced for the duration of
   * the call.
   *
   * @param vecIndex VecSimIndex* handle for the field
   * @param rdb RedisModuleIO stream to write into
   * @param takeLocks Whether to synchronize with concurrent index mutations
   * @return true on success, false on serialization failure
   */
  bool (*saveVectorIndexToRDB)(void *vecIndex, RedisModuleIO *rdb, bool takeLocks);

  /**
   * @brief Create a VecSimIndex without any SpeedB storage bound.
   *
   * The returned handle holds in-memory graph state only and is NOT
   * connected to a column family. It can accept loadVectorIndexFromRDB
   * but MUST NOT be queried or have vectors added until
   * bindVectorIndexStorage has been called on it.
   *
   * @param params Vector index parameters
   * @return VecSimIndex* handle, or NULL on error
   */
  void* (*createUnboundVectorIndex)(const VecSimParamsDisk *params);

  /**
   * @brief Stream the in-memory state for a VecSimIndex* directly from a
   *        RedisModuleIO RDB stream into a previously unbound index.
   *
   * The target must be a handle returned by createUnboundVectorIndex that
   * has not yet been deserialized into.
   *
   * @param vecIndex Unbound VecSimIndex* to populate
   * @param rdb RedisModuleIO stream to read from
   * @return true on success, false on truncation or deserialization failure
   */
  bool (*loadVectorIndexFromRDB)(void *vecIndex, RedisModuleIO *rdb);

  /**
   * @brief Attach SpeedB storage to a previously unbound VecSimIndex, making
   *        it fully usable.
   *
   * Creates and registers the field's column family if it does not already
   * exist on the index spec, then binds the resulting storage handles to
   * `vecIndex`. After a successful return, the index can be queried and
   * mutated just like one produced by createVectorIndex.
   *
   * @param ctx Redis module context for BigModule APIs
   * @param index Pointer to the index spec (provides storage context)
   * @param vecIndex Handle returned by createUnboundVectorIndex
   * @param params Vector index parameters (used to look up the field name)
   * @return true on success, false on storage setup failure
   */
  bool (*bindVectorIndexStorage)(RedisModuleCtx *ctx, RedisSearchDiskIndexSpec *index,
                                  void *vecIndex, const VecSimParamsDisk *params);
} VectorDiskAPI;

/**
 * @brief Per-field disk metrics for a TEXT field.
 *
 * All text fields share the single `fulltext` column family, so per-field byte
 * usage cannot be read from a dedicated CF. Instead it is attributed from the
 * `field_mask` carried inside each posting: bytes are bucketed as `exclusive`
 * (posting belongs to a single field) or `shared` (posting belongs to two or
 * more fields, charged in full to every participating field). These counters
 * are maintained on the disk side (write/GC/RDB).
 *
 * Bytes are *logical* serialized posting bytes, not physical SST bytes, and are
 * eventually consistent: deletes are reflected once GC compacts the affected
 * postings, not at delete time.
 */
typedef struct PerFieldTextDiskMetrics {
  bool available;            // false for an unknown ftId or when counters are unavailable
  uint64_t exclusive_bytes;  // logical posting bytes charged solely to this field
  uint64_t shared_bytes;     // logical posting bytes for postings shared with other fields
} PerFieldTextDiskMetrics;

/**
 * @brief Per-field disk metrics for a TAG, NUMERIC, or GEO field.
 *
 * Each of these field types owns its own column family (`tag_<index>`,
 * `numeric_<index>`, `geo_<index>`), so per-field metrics are read directly
 * from that field's CF. No new counters are maintained for this type; the
 * values come from the storage layer's per-CF statistics on demand.
 */
typedef struct PerFieldCfDiskMetrics {
  bool available;              // false when the field has no CF or data is unavailable
  uint64_t total_bytes;        // field's byte footprint: estimated live (uncompacted) size of its CF
  uint64_t estimate_num_keys;  // estimated number of keys in the field's CF
} PerFieldCfDiskMetrics;

typedef struct TagResourceMetrics {
  uint64_t memtable_bytes;
  uint64_t storage_bytes;
} TagResourceMetrics;

typedef struct TextResourceMetrics {
  uint64_t memtable_bytes;
  uint64_t storage_bytes;
} TextResourceMetrics;

typedef struct DocTableResourceMetrics {
  uint64_t memtable_bytes;
  uint64_t storage_bytes;
  uint64_t resident_metadata_bytes;  // Module heap owned by the RAM_SLIM doc table.
  uint64_t resident_documents;      // Live metadata rows in that table.
} DocTableResourceMetrics;

typedef struct MissingResourceMetrics {
  uint64_t memtable_bytes;
  uint64_t storage_bytes;
} MissingResourceMetrics;

typedef struct NumericResourceMetrics {
  uint64_t memtable_bytes;
  uint64_t storage_bytes;
} NumericResourceMetrics;

typedef struct GeoResourceMetrics {
  uint64_t memtable_bytes;
  uint64_t storage_bytes;
} GeoResourceMetrics;

typedef struct VectorResourceMetrics {
  uint64_t memtable_bytes;
  uint64_t storage_bytes;
} VectorResourceMetrics;

/* Numeric cached values; reading these never collects native properties. */
typedef struct CachedIndexMetrics {
  uint64_t memory;
  uint64_t disk_usage;
  uint64_t blocks;
  TextResourceMetrics text;
  TagResourceMetrics tag;
  DocTableResourceMetrics doc_table;
  MissingResourceMetrics missing;
  NumericResourceMetrics numeric;
  GeoResourceMetrics geo;
  VectorResourceMetrics vector;
} CachedIndexMetrics;

/* Search-owned totals across local indexes for INFO output. */
typedef struct IndexInfoTotals {
  uint64_t text_ram_metadata_bytes;
  uint64_t tag_ram_metadata_bytes;
  uint64_t num_docs;
  VecSimMemoryBreakdown vector_ram;
} IndexInfoTotals;

typedef struct MetricsDiskAPI {
  /* Stop and join collection before index teardown; idempotent, main thread only. */
  void (*stopMetrics)(RedisSearchDisk *disk);
  void (*activateTarget)(RedisSearchDiskIndexSpec *index);
  uint64_t (*getCachedTotalDiskUsage)(RedisSearchDisk *disk);
  /**
   * @brief Stage cached index metrics for INFO and return resource totals.
   *
   * Does not collect native storage properties.
   *
   * @param disk Pointer to the disk context
   * @param index Pointer to the index spec
   * @return Cached resource totals for the index
   */
  CachedIndexMetrics (*collectInfoIndexMetrics)(RedisSearchDisk *disk, RedisSearchDiskIndexSpec *index);
  /**
   * @brief Collect metrics for an index and store them in the disk context
   *
   * Collects metrics for both doc_table and inverted_index column families
   * and stores them in an internal map keyed by the index pointer.
   *
   * @param disk Pointer to the disk context
   * @param index Pointer to the index spec
   * @return The total memory used by this index's disk components (for accumulation into total_mem)
   */
  uint64_t (*collectIndexMetrics)(RedisSearchDisk *disk, RedisSearchDiskIndexSpec *index);

  /**
   * @brief Get total doc table memory for a specific index
   *
   * Returns disk-side doc table memory in bytes from the latest collected snapshot.
   * Does not include RAM-only accounting from non-disk paths.
   *
   * @param disk Pointer to the disk context
   * @param index Pointer to the index spec
   * @return Doc table memory in bytes
   */
  uint64_t (*getDocTableTotalMemory)(RedisSearchDisk *disk, RedisSearchDiskIndexSpec *index);

  /**
   * @brief Get total inverted index memory for a specific index
   *
   * Returns disk-side inverted index memory in bytes from the latest collected snapshot.
   * This value includes both text and tag inverted indexes.
   * Does not include RAM-only accounting from non-disk paths.
   *
   * @param disk Pointer to the disk context
   * @param index Pointer to the index spec
   * @return Inverted index memory in bytes
   */
  uint64_t (*getInvertedIndexTotalMemory)(RedisSearchDisk *disk, RedisSearchDiskIndexSpec *index);

  /**
   * @brief Get the disk-owned total number of records for a specific index
   *
   * Returns the disk-side num_records counter used by FT.INFO.
   *
   * @param index Pointer to the index spec
   * @return Number of records in the index
   */
  uint64_t (*getNumRecords)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Get the absolute total number of inverted-index blocks for a specific index
   *
   * Returns the current absolute block count across the index's inverted-index storage
   * (text + tag), reported by FT.INFO as `total_inverted_index_blocks`. The value is read
   * on demand and does not require a prior `collectIndexMetrics` snapshot.
   *
   * @param index Pointer to the index spec
   * @return Total number of inverted-index blocks owned by the index
   */
  uint64_t (*getInvertedIndexTotalBlocks)(RedisSearchDiskIndexSpec *index);

  /**
   * @brief Output aggregated disk metrics to Redis INFO
   *
   * Iterates over all collected index metrics, aggregates them, and outputs
   * to the Redis INFO context using RedisModule_Info* functions. The caller has
   * already selected and opened the disk section; this function only emits fields.
   *
   * @param disk Pointer to the disk context
   * @param ctx Redis module info context
   * @param totals Non-null Search-owned totals, borrowed only for this call
   */
  void (*outputInfoMetrics)(RedisSearchDisk *disk, RedisModuleInfoCtx *ctx,
                            const IndexInfoTotals *totals);

  /**
   * @brief Get per-field disk metrics for a TEXT field.
   *
   * Text fields share the single `fulltext` column family; the field is
   * identified by its bit position in the field mask (`FieldSpec.ftId`), which
   * is how the disk-side exclusive/shared byte counters are keyed.
   *
   * Data-only: performs no Redis reply formatting. Returns `{ .available =
   * false }` for an unknown bit or when the counters are not available, without
   * crashing.
   *
   * @param index Pointer to the index spec
   * @param ftId  Text field id — the field's bit position in the field mask
   * @return Per-field text byte metrics
   */
  PerFieldTextDiskMetrics (*getTextFieldMetrics)(const RedisSearchDiskIndexSpec *index,
                                                 t_fieldId ftId);

  /**
   * @brief Get per-field disk metrics for a TAG, NUMERIC, or GEO field.
   *
   * These field types each own their own column family (`tag_<index>`,
   * `numeric_<index>`, `geo_<index>`), named with the field's unique `fieldIndex`. The disk
   * side resolves the field's CF from `fieldIndex` and reads its per-CF
   * statistics.
   *
   * Data-only: performs no Redis reply formatting. Returns `{ .available =
   * false }` for an unknown index, an unsupported field type, or when no CF
   * data is available, without crashing.
   *
   * @param index      Pointer to the index spec
   * @param fieldIndex Unique field index identifying the field's column family
   * @return Per-field column-family metrics
   */
  PerFieldCfDiskMetrics (*getCfFieldMetrics)(const RedisSearchDiskIndexSpec *index,
                                             t_fieldIndex fieldIndex);

  /**
   * @brief Debug: storage-engine level and block-cache stats for every column family of
   *        `index`, as text.
   *
   * With `withStatistics`, also appends the shared block-cache and statistics sections,
   * which cover every index; statistics are reported as disabled unless enabled in `open`.
   *
   * @return Text allocated via `allocate`, or NULL if it could not be produced
   */
  char *(*debugDiskStats)(RedisSearchDisk *disk, RedisSearchDiskIndexSpec *index,
                          bool withStatistics, AllocateKeyCallback allocate);
} MetricsDiskAPI;

typedef struct RedisSearchDiskAPI {
  BasicDiskAPI basic;
  IndexDiskAPI index;
  DocTableDiskAPI docTable;
  VectorDiskAPI vector;
  MetricsDiskAPI metrics;
  SlotMigrationAPI slotMigration;
} RedisSearchDiskAPI;

// Forward declarations from vecsim_disk's global consistency lock. Declared
// here to avoid pulling in the full vecsim header (which depends on C++
// types); resolved at link time.
extern void VecSimDisk_AcquireConsistencyLock(void);
extern void VecSimDisk_ReleaseConsistencyLock(void);

// ---------------------------------------------------------------------------
// Fork × compaction debug coordinator (FT.DEBUG REPL_COMPACTION_COORDINATOR)
//
// Implemented on the Rust side in `redisearch_disk::compaction::debug`. Each
// lifecycle site (compaction begin/completed, consistency_window_open; `int`
// values matching `compaction::Site`) calls `reach` when it executes. A test can:
//   - `ArmPause(site, true)`  park a site when it is next reached.
//   - `SetWake(trigger, target)`  release `target` when `trigger` is reached
//       (the cross-wake that lets a main-thread site unblock a parked
//       background compaction; target -1 clears the link).
//   - `Release(site)`  release a parked site out-of-band.
//   - `Reached(site)`  read the arrival count.
// A rendezvous whose two ends are this side and the disk layer uses a named
// `_FT.DEBUG SYNC_POINT` instead - both sides can reach the same name directly.
//   - `ResetCompactionController()`  clear all state and free waiters.
// All entry points are no-ops if nothing is armed and are safe to call from
// arbitrary threads.
// ---------------------------------------------------------------------------
extern void SearchDisk_DebugCoordinatorArmPause(int site, bool armed);
extern void SearchDisk_DebugCoordinatorSetWake(int trigger, int target);
extern void SearchDisk_DebugCoordinatorRelease(int site);
extern unsigned int SearchDisk_DebugCoordinatorReached(int site);
extern void SearchDisk_DebugResetCompactionController(void);

#ifdef __cplusplus
}
#endif
