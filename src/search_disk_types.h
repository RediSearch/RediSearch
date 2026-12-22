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

// The disk storage vtable. Defined in `search_disk_api.h`; callers outside the dispatch layer
// only ever hold a pointer to it.
typedef struct RedisSearchDiskAPI RedisSearchDiskAPI;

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
  uint64_t active_memtable_bytes;
  uint64_t immutable_memtable_count;
  uint64_t immutable_memtable_entry_count;
  uint64_t flush_pending_column_family_count;
  uint64_t live_version_count;
  uint64_t compaction_cycles_total;
  uint64_t compaction_duration_ms_total;
} TagResourceMetrics;

typedef struct TextResourceMetrics {
  uint64_t memtable_bytes;
  uint64_t storage_bytes;
  uint64_t active_memtable_bytes;
  uint64_t immutable_memtable_count;
  uint64_t immutable_memtable_entry_count;
  uint64_t flush_pending_column_family_count;
  uint64_t live_version_count;
  uint64_t compaction_cycles_total;
  uint64_t compaction_duration_ms_total;
} TextResourceMetrics;

typedef struct DocTableResourceMetrics {
  uint64_t memtable_bytes;
  uint64_t storage_bytes;
  uint64_t deleted_ids_count;
  uint64_t resident_metadata_bytes;  // Module heap owned by the resident doc table.
  uint64_t resident_documents;       // Live metadata rows in that table.
} DocTableResourceMetrics;

/* In the MISSING metrics, the `compaction_*` counters cover explicit full-column-family
 * compactions that have returned, failed ones included. They are kept in RAM, so they restart
 * from zero when the index is reopened. */
typedef struct MissingResourceMetrics {
  uint64_t memtable_bytes;
  uint64_t storage_bytes;
  uint64_t active_memtable_bytes;
  uint64_t immutable_memtable_count;
  uint64_t immutable_memtable_entry_count;
  uint64_t flush_pending_column_family_count;
  uint64_t live_version_count;
  uint64_t compaction_cycles_total;
  uint64_t compaction_duration_ms_total;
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
  uint64_t active_memtable_bytes;
  uint64_t immutable_memtable_count;
  uint64_t immutable_memtable_entry_count;
  uint64_t flush_pending_column_family_count;
  uint64_t live_version_count;
} VectorResourceMetrics;

/* Numeric cached values; reading these never collects native properties. */
typedef struct CachedIndexMetrics {
  uint64_t memory;
  /* Memtables and estimated SST-reader RAM, excluding SST storage and cache. */
  uint64_t ram_usage_bytes;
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
  uint64_t pending_gc_task_count;
} IndexInfoTotals;


#ifdef __cplusplus
}
#endif
