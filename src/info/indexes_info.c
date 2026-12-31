/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "indexes_info.h"

#include <string.h>  // Add this for strerror
#include <pthread.h>
#include <stdbool.h>

#include "spec.h"
#include "search_disk.h"
#include "indexes.h"
#include "field_spec_info.h"
#include "vecsim/vec_sim.h"
#include "config.h"
#include "info/vector_index_stats.h"
#include "redismodule.h"
#include "rmutil/rm_assert.h"
#include "util/dict/dict.h"
#include "util/references.h"

// Assuming the GIL is held by the caller
TotalIndexesInfo IndexesInfo_TotalInfo() {
  TotalIndexesInfo info = {0};
  if (!specDict_g) {
    return info;
  }
  info.min_mem = -1;  // Initialize to max value
  // Since we are holding the GIL, we know the BG indexer is not currently running, but it might
  // have been running before we acquired the GIL.
  // We will set this flag to true if we find any index with a scan in progress, and then
  // count it ONCE in the total_active_write_threads. Assumes there is only one BG indexer thread.
  bool BGIndexerInProgress = false;
  // Traverse `specDict_g`, and aggregate indices statistics
  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry;
  while ((entry = dictNext(iter))) {
    StrongRef ref = dictGetRef(entry);
    IndexSpec *sp = (IndexSpec *)StrongRef_Get(ref);
    if (!sp) {
      continue;
    }
    IndexSpec_LockRead(sp);

    // Vector indexes stats
    VectorIndexStats vec_info = IndexSpec_GetVectorIndexesStats(sp);
    info.fields_stats.total_vector_idx_mem += vec_info.memory;
    info.fields_stats.total_mark_deleted_vectors += vec_info.marked_deleted;
    info.fields_stats.total_direct_hnsw_insertions += vec_info.direct_hnsw_insertions;
    info.fields_stats.total_flat_buffer_size += vec_info.flat_buffer_size;

    SparseVectorIndexStats sparse_info = IndexSpec_GetSparseVectorIndexesStats(sp);
    info.fields_stats.total_sparse_vector_idx_mem += sparse_info.memory;
    info.fields_stats.total_sparse_vector_dimensions += sparse_info.num_dimensions;
    info.fields_stats.total_sparse_vector_records += sparse_info.num_records;

    size_t tags_overhead = IndexSpec_collect_tags_overhead(sp);
    size_t text_overhead = IndexSpec_collect_text_overhead(sp);
    bool cachedDisk = sp->diskSpec != NULL;
    CachedIndexMetrics diskMetrics = {0};
    if (cachedDisk) {
      diskMetrics = SearchDisk_CollectInfoIndexMetrics(sp->diskSpec);
      uint64_t ram = diskMetrics.ram_usage_bytes + text_overhead + tags_overhead + vec_info.memory;
      info.disk_resources.ram_bytes += ram;
      if (ram > info.disk_resources.largest_ram_bytes) {
        info.disk_resources.largest_ram_bytes = ram;
      }
      if (diskMetrics.disk_usage > info.disk_resources.largest_storage_bytes) {
        info.disk_resources.largest_storage_bytes = diskMetrics.disk_usage;
      }
      info.text_ram_metadata_bytes += text_overhead;
      info.tag_ram_metadata_bytes += tags_overhead;
      info.disk_vector_ram.frontend_ram_bytes += vec_info.ram.frontend_ram_bytes;
      info.disk_vector_ram.backend_ram_bytes += vec_info.ram.backend_ram_bytes;
      info.disk_vector_ram.management_ram_bytes += vec_info.ram.management_ram_bytes;
    }
    size_t cur_mem = IndexSpec_TotalMemUsageForInfo(sp, tags_overhead, text_overhead,
                                                    vec_info.memory, diskMetrics.memory);
    size_t prev_total_mem = info.total_mem;
    info.total_mem += cur_mem;

    info.indexing_time += sp->stats.totalIndexTime;

    if (sp->gc) {
      InfoGCStats gcStats;
      GCContext_GetStats(sp->gc, &gcStats);
      InfoGCStats_Add(&info.gc_stats, &gcStats);
      // One queued run per index at most, so counting indexes counts tasks.
      if (sp->gc->diskGC && GCContext_HasQueuedTask(sp->gc)) {
        info.pending_gc_task_count++;
      }
    }

    // Index
    size_t activeQueries = IndexSpec_GetActiveQueries(sp);
    size_t activeWrites = IndexSpec_GetActiveWrites(sp);
    const bool scanning = sp->scanner != NULL;
    if (activeQueries) info.num_active_indexes_querying++;
    if (activeWrites || scanning) info.num_active_indexes_indexing++;
    if (activeQueries || activeWrites || scanning) info.num_active_indexes++;
    info.total_active_queries += activeQueries;
    info.total_active_write_threads += activeWrites;
    BGIndexerInProgress |= scanning;
    info.total_num_docs_in_indexes += sp->stats.scoring.numDocuments;
    info.total_inverted_index_blocks +=
        cachedDisk ? diskMetrics.blocks : IndexSpec_TotalBlockCount(sp);

    // Index errors metrics
    size_t index_error_count = IndexSpec_GetIndexErrorCount(sp);
    info.indexing_failures += index_error_count;
    if (info.max_indexing_failures < index_error_count) {
      info.max_indexing_failures = index_error_count;
    }
    info.background_indexing_failures_OOM += RS_AtomicBoolLoadRelaxed(&sp->scan_failed_OOM);
    size_t total_index_mem = info.total_mem - prev_total_mem;

    // Update min_mem and max_mem with total memory including disk storage
    if (info.min_mem > total_index_mem) info.min_mem = total_index_mem;
    if (info.max_mem < total_index_mem) info.max_mem = total_index_mem;

    IndexSpec_Unlock(sp);
  }
  dictReleaseIterator(iter);
  if (info.min_mem == -1) info.min_mem = 0;                    // No index found
  if (BGIndexerInProgress) info.total_active_write_threads++;  // BG indexer is currently active

  // Process-wide vector memory not tied to any specific spec (e.g. the shared SVS
  // thread pool singleton).
  size_t shared_vector_mem = VecSim_GetSharedMemory();
  info.fields_stats.total_vector_idx_mem += shared_vector_mem;
  info.total_mem += shared_vector_mem;
  return info;
}
