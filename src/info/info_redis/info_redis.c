/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "info_redis.h"

#include <inttypes.h>
#include <stdbool.h>
#include <stdio.h>

#include "module.h"
#include "version.h"
#include "info/global_stats.h"
#include "cursor.h"
#include "info/indexes_info.h"
#include "util/units.h"
#include "module_init_ffi.h"
#include "info/info_redis/types/blocked_queries.h"
#include "info/info_redis/block_client.h"
#include "info/info_redis/threads/current_thread.h"
#include "obfuscation/obfuscation_api.h"
#include "query_request.h"
#include "info/info_redis/threads/main_thread.h"
#include "search_disk.h"
#include "disk_asm_import_rebuild.h"
#include "spec.h"
#include "indexes.h"
#include "indexes_scanner.h"
#include "config.h"
#include "field_spec.h"
#include "gc/gc.h"
#include "info/info_redis/types/spec_info.h"
#include "rmutil/rm_assert.h"
#include "rs_wall_clock.h"
#include "util/dllist.h"
#include "util/references.h"

/* ========================== PROTOTYPES ============================ */
// Fields statistics
static inline void AddToInfo_Fields(RedisModuleInfoCtx *ctx);

// General sections info
static inline void AddToInfo_Indexes(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info);
static inline void AddToInfo_IndexesEmpty(RedisModuleInfoCtx *ctx);
static inline void AddToInfo_Memory(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info);
static inline void AddToInfo_VectorIndex(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info);
static inline void AddToInfo_Cursors(RedisModuleInfoCtx *ctx);
static inline void AddToInfo_GC(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info);
static inline void AddToInfo_Queries(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info);
static inline void AddToInfo_ErrorsAndWarnings(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info);
static inline void AddToInfo_MultiThreading(RedisModuleInfoCtx *ctx);
static inline void AddToInfo_Dialects(RedisModuleInfoCtx *ctx);
static inline void AddToInfo_RSConfig(RedisModuleInfoCtx *ctx);
static inline void AddToInfo_BlockedQueries(RedisModuleInfoCtx *ctx);
static inline void AddToInfo_CurrentThread(RedisModuleInfoCtx *ctx);
static inline void AddToInfo_CoordinatorErrorsAndWarnings(RedisModuleInfoCtx *ctx);
/* ========================== MAIN FUNC ============================ */

// Collection also primes the Enterprise disk metrics, so disk-only requests need it too.
static bool AddSectionWithIndexStats(RedisModuleInfoCtx *ctx, const char *section,
                                     TotalIndexesInfo *info, bool *collected,
                                     bool for_crash_report) {
  // Aggregate collection takes spec and vector locks, which the interrupted thread may own.
  // Crash reports use the lock-free per-index snapshot in AddToInfo_CurrentThread instead.
  if (for_crash_report) {
    return false;
  }
  if (RedisModule_InfoAddSection(ctx, section) == REDISMODULE_ERR) {
    return false;
  }
  if (!*collected) {
    *info = IndexesInfo_TotalInfo();
    *collected = true;
  }
  return true;
}

void RS_moduleInfoFunc(RedisModuleInfoCtx *ctx, int for_crash_report) {
  // Module version
  RedisModule_InfoAddSection(ctx, "version");
  char ver[64];
  // RediSearch version
  snprintf(ver, sizeof(ver), "%d.%d.%d", REDISEARCH_VERSION_MAJOR, REDISEARCH_VERSION_MINOR,
          REDISEARCH_VERSION_PATCH);
  RedisModule_InfoAddFieldCString(ctx, "version", ver);
  // Redis version
  GetFormattedRedisVersion(ver, sizeof(ver));
  RedisModule_InfoAddFieldCString(ctx, "redis_version", ver);
  // Redis Enterprise version
  if (RS_IsEnterpriseServer()) {
    GetFormattedRedisEnterpriseVersion(ver, sizeof(ver));
    RedisModule_InfoAddFieldCString(ctx, "redis_enterprise_version", ver);
  }

  // On normal INFO runs, optionally suppress RediSearch metrics when there are no indexes.
  // (We never suppress crash-report info.)
  if (!for_crash_report && !RSGlobalConfig.infoEmitOnZeroIndexes && Indexes_Count() == 0) {
    // Still emit the number of indexes and runtime configuration so operators can understand
    // why metrics are suppressed.
    AddToInfo_IndexesEmpty(ctx);
    if (RedisModule_InfoAddSection(ctx, "runtime_configurations") == REDISMODULE_OK) {
      AddToInfo_RSConfig(ctx);
    }
    return;
  }

  TotalIndexesInfo total_info;
  bool collected = false;

  if (AddSectionWithIndexStats(ctx, "indexes", &total_info, &collected, for_crash_report)) {
    AddToInfo_Indexes(ctx, &total_info);
  }
  if (RedisModule_InfoAddSection(ctx, "fields_statistics") == REDISMODULE_OK) {
    AddToInfo_Fields(ctx);
  }
  if (AddSectionWithIndexStats(ctx, "memory", &total_info, &collected, for_crash_report)) {
    AddToInfo_Memory(ctx, &total_info);
  }
  if (AddSectionWithIndexStats(ctx, "vector_index", &total_info, &collected, for_crash_report)) {
    AddToInfo_VectorIndex(ctx, &total_info);
  }
  if (RedisModule_InfoAddSection(ctx, "cursors") == REDISMODULE_OK) {
    AddToInfo_Cursors(ctx);
  }
  if (AddSectionWithIndexStats(ctx, "garbage_collector", &total_info, &collected,
                               for_crash_report)) {
    AddToInfo_GC(ctx, &total_info);
  }
  if (AddSectionWithIndexStats(ctx, "queries", &total_info, &collected, for_crash_report)) {
    AddToInfo_Queries(ctx, &total_info);
  }
  if (AddSectionWithIndexStats(ctx, "warnings_and_errors", &total_info, &collected,
                               for_crash_report)) {
    AddToInfo_ErrorsAndWarnings(ctx, &total_info);
  }
  if (RedisModule_InfoAddSection(ctx, "coordinator_warnings_and_errors") == REDISMODULE_OK) {
    AddToInfo_CoordinatorErrorsAndWarnings(ctx);
  }
  if (RedisModule_InfoAddSection(ctx, "multi_threading") == REDISMODULE_OK) {
    AddToInfo_MultiThreading(ctx);
  }
  if (RedisModule_InfoAddSection(ctx, "dialect_statistics") == REDISMODULE_OK) {
    AddToInfo_Dialects(ctx);
  }
  if (RedisModule_InfoAddSection(ctx, "runtime_configurations") == REDISMODULE_OK) {
    AddToInfo_RSConfig(ctx);
  }

  if (SearchDisk_IsEnabled() &&
      AddSectionWithIndexStats(ctx, "disk", &total_info, &collected, for_crash_report)) {
    RS_ASSERT(SearchDisk_IsInitialized());
    const IndexInfoTotals totals = {
        .text_ram_metadata_bytes = total_info.text_ram_metadata_bytes,
        .tag_ram_metadata_bytes = total_info.tag_ram_metadata_bytes,
        .num_docs = total_info.total_num_docs_in_indexes,
        .vector_ram = total_info.disk_vector_ram,
        .pending_gc_task_count = total_info.pending_gc_task_count,
    };
    SearchDisk_OutputInfoMetrics(ctx, &totals);
  }
  if (SearchDisk_IsEnabled() && RedisModule_InfoAddSection(ctx, "disk_asm_import") == REDISMODULE_OK) {
    DiskASM_ImportRebuild_AddInfo(ctx);
  }

  // Active operations
  if (for_crash_report) {
    AddToInfo_CurrentThread(ctx);
    AddToInfo_BlockedQueries(ctx);
    AddToInfo_RustBacktrace(ctx);
  }
}

/* ========================== IMP ============================ */

// Assuming that the GIL is already acquired
void AddToInfo_Fields(RedisModuleInfoCtx *ctx) {

  if (RSGlobalStats.fieldsStats.numTextFields > 0) {
    RedisModule_InfoBeginDictField(ctx, "fields_text");
    RedisModule_InfoAddFieldLongLong(ctx, "Text", RSGlobalStats.fieldsStats.numTextFields);
    if (RSGlobalStats.fieldsStats.numTextFieldsSortable > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "Sortable",
                                       RSGlobalStats.fieldsStats.numTextFieldsSortable);
    if (RSGlobalStats.fieldsStats.numTextFieldsNoIndex > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "NoIndex",
                                       RSGlobalStats.fieldsStats.numTextFieldsNoIndex);
    RedisModule_InfoAddFieldLongLong(ctx, "IndexErrors",
                                     FieldsGlobalStats_GetIndexErrorCount(INDEXFLD_T_FULLTEXT));
    RedisModule_InfoEndDictField(ctx);
  }

  if (RSGlobalStats.fieldsStats.numNumericFields > 0) {
    RedisModule_InfoBeginDictField(ctx, "fields_numeric");
    RedisModule_InfoAddFieldLongLong(ctx, "Numeric", RSGlobalStats.fieldsStats.numNumericFields);
    if (RSGlobalStats.fieldsStats.numNumericFieldsSortable > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "Sortable",
                                       RSGlobalStats.fieldsStats.numNumericFieldsSortable);
    if (RSGlobalStats.fieldsStats.numNumericFieldsNoIndex > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "NoIndex",
                                       RSGlobalStats.fieldsStats.numNumericFieldsNoIndex);
    RedisModule_InfoAddFieldLongLong(ctx, "IndexErrors",
                                     FieldsGlobalStats_GetIndexErrorCount(INDEXFLD_T_NUMERIC));
    RedisModule_InfoEndDictField(ctx);
  }

  if (RSGlobalStats.fieldsStats.numTagFields > 0) {
    RedisModule_InfoBeginDictField(ctx, "fields_tag");
    RedisModule_InfoAddFieldLongLong(ctx, "Tag", RSGlobalStats.fieldsStats.numTagFields);
    if (RSGlobalStats.fieldsStats.numTagFieldsSortable > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "Sortable",
                                       RSGlobalStats.fieldsStats.numTagFieldsSortable);
    if (RSGlobalStats.fieldsStats.numTagFieldsNoIndex > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "NoIndex",
                                       RSGlobalStats.fieldsStats.numTagFieldsNoIndex);
    if (RSGlobalStats.fieldsStats.numTagFieldsCaseSensitive > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "CaseSensitive",
                                       RSGlobalStats.fieldsStats.numTagFieldsCaseSensitive);
    RedisModule_InfoAddFieldLongLong(ctx, "IndexErrors",
                                     FieldsGlobalStats_GetIndexErrorCount(INDEXFLD_T_TAG));
    RedisModule_InfoEndDictField(ctx);
  }

  if (RSGlobalStats.fieldsStats.numGeoFields > 0) {
    RedisModule_InfoBeginDictField(ctx, "fields_geo");
    RedisModule_InfoAddFieldLongLong(ctx, "Geo", RSGlobalStats.fieldsStats.numGeoFields);
    if (RSGlobalStats.fieldsStats.numGeoFieldsSortable > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "Sortable",
                                       RSGlobalStats.fieldsStats.numGeoFieldsSortable);
    if (RSGlobalStats.fieldsStats.numGeoFieldsNoIndex > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "NoIndex",
                                       RSGlobalStats.fieldsStats.numGeoFieldsNoIndex);
    RedisModule_InfoAddFieldLongLong(ctx, "IndexErrors",
                                     FieldsGlobalStats_GetIndexErrorCount(INDEXFLD_T_GEO));
    RedisModule_InfoEndDictField(ctx);
  }

  if (RSGlobalStats.fieldsStats.numVectorFields > 0) {
    RedisModule_InfoBeginDictField(ctx, "fields_vector");
    RedisModule_InfoAddFieldLongLong(ctx, "Vector", RSGlobalStats.fieldsStats.numVectorFields);
    if (RSGlobalStats.fieldsStats.numVectorFieldsFlat > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "Flat", RSGlobalStats.fieldsStats.numVectorFieldsFlat);
    if (RSGlobalStats.fieldsStats.numVectorFieldsHNSW > 0) {
      RedisModule_InfoAddFieldLongLong(ctx, "HNSW", RSGlobalStats.fieldsStats.numVectorFieldsHNSW);
      if (RSGlobalStats.fieldsStats.numVectorFieldsHNSWCompressed > 0)
        RedisModule_InfoAddFieldLongLong(ctx, "HNSW_Compressed",
                                         RSGlobalStats.fieldsStats.numVectorFieldsHNSWCompressed);
    }
    if (RSGlobalStats.fieldsStats.numVectorFieldsSvsVamana > 0) {
      RedisModule_InfoAddFieldLongLong(ctx, "SVS_VAMANA",
                                       RSGlobalStats.fieldsStats.numVectorFieldsSvsVamana);
      if (RSGlobalStats.fieldsStats.numVectorFieldsSvsVamanaCompressed > 0)
        RedisModule_InfoAddFieldLongLong(ctx, "SVS_VAMANA_Compressed",
                                         RSGlobalStats.fieldsStats.numVectorFieldsSvsVamanaCompressed);
    }
    RedisModule_InfoAddFieldLongLong(ctx, "IndexErrors",
                                     FieldsGlobalStats_GetIndexErrorCount(INDEXFLD_T_VECTOR));
    RedisModule_InfoEndDictField(ctx);
  }

  if (RSGlobalStats.fieldsStats.numGeometryFields > 0) {
    RedisModule_InfoBeginDictField(ctx, "fields_geoshape");
    RedisModule_InfoAddFieldLongLong(ctx, "Geoshape", RSGlobalStats.fieldsStats.numGeometryFields);
    if (RSGlobalStats.fieldsStats.numGeometryFieldsSortable > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "Sortable",
                                       RSGlobalStats.fieldsStats.numGeometryFieldsSortable);
    if (RSGlobalStats.fieldsStats.numGeometryFieldsNoIndex > 0)
      RedisModule_InfoAddFieldLongLong(ctx, "NoIndex",
                                       RSGlobalStats.fieldsStats.numGeometryFieldsNoIndex);
    RedisModule_InfoAddFieldLongLong(ctx, "IndexErrors",
                                     FieldsGlobalStats_GetIndexErrorCount(INDEXFLD_T_GEOMETRY));
    RedisModule_InfoEndDictField(ctx);
  }

  if (RSGlobalStats.fieldsStats.numSparseVectorFields > 0) {
    RedisModule_InfoBeginDictField(ctx, "fields_sparse_vector");
    RedisModule_InfoAddFieldLongLong(ctx, "SparseVector",
                                     RSGlobalStats.fieldsStats.numSparseVectorFields);
    RedisModule_InfoAddFieldLongLong(
        ctx, "IndexErrors", FieldsGlobalStats_GetIndexErrorCount(INDEXFLD_T_SPARSE_VECTOR));
    RedisModule_InfoEndDictField(ctx);
  }
  // Total number of indexing operations by each field type, doc can be counted multiple times if it has multiple fields of the same type.
  RedisModule_InfoAddFieldLongLong(ctx, "total_indexing_ops_text_fields",
                                  RSGlobalStats.fieldsStats.textTotalDocsIndexed);
  RedisModule_InfoAddFieldLongLong(ctx, "total_indexing_ops_tag_fields",
                                  RSGlobalStats.fieldsStats.tagTotalDocsIndexed);
  RedisModule_InfoAddFieldLongLong(ctx, "total_indexing_ops_numeric_fields",
                                  RSGlobalStats.fieldsStats.numericTotalDocsIndexed);
  RedisModule_InfoAddFieldLongLong(ctx, "total_indexing_ops_geo_fields",
                                  RSGlobalStats.fieldsStats.geoTotalDocsIndexed);
  RedisModule_InfoAddFieldLongLong(ctx, "total_indexing_ops_geoshape_fields",
                                  RSGlobalStats.fieldsStats.geometryTotalDocsIndexed);
  RedisModule_InfoAddFieldLongLong(ctx, "total_indexing_ops_vector_fields",
                                  RSGlobalStats.fieldsStats.vectorTotalDocsIndexed);
  RedisModule_InfoAddFieldLongLong(ctx, "total_relabel_ops_vector_fields",
                                  RSGlobalStats.fieldsStats.vectorTotalDocsRelabeled);
  // Reported only while a sparse field exists, like `fields_sparse_vector`, so INFO is unchanged
  // for anyone not using the unstable feature (SPARSE_VECTOR_UNSTABLE_ERR).
  if (RSGlobalStats.fieldsStats.numSparseVectorFields > 0) {
    RedisModule_InfoAddFieldLongLong(ctx, "total_indexing_ops_sparse_vector_fields",
                                     RSGlobalStats.fieldsStats.sparseVectorTotalDocsIndexed);
  }
}

void AddToInfo_Indexes(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info) {
  RedisModule_InfoAddFieldULongLong(ctx, "number_of_indexes", Indexes_Count());
  RedisModule_InfoAddFieldULongLong(ctx, "number_of_active_indexes", total_info->num_active_indexes);
  RedisModule_InfoAddFieldULongLong(ctx, "number_of_active_indexes_running_queries", total_info->num_active_indexes_querying);
  RedisModule_InfoAddFieldULongLong(ctx, "number_of_active_indexes_indexing",
                                    total_info->num_active_indexes_indexing);
  RedisModule_InfoAddFieldULongLong(ctx, "total_active_write_threads",
                                    total_info->total_active_write_threads);
  RedisModule_InfoAddFieldDouble(ctx, "total_indexing_time",
                                 rs_wall_clock_convert_ns_to_ms_d(total_info->indexing_time));
  RedisModule_InfoAddFieldULongLong(ctx, "total_num_docs_in_indexes",
                                    total_info->total_num_docs_in_indexes);
  RedisModule_InfoAddFieldULongLong(ctx, "total_inverted_index_blocks",
                                    total_info->total_inverted_index_blocks);
}

static inline void AddToInfo_IndexesEmpty(RedisModuleInfoCtx *ctx) {
  RedisModule_InfoAddSection(ctx, "indexes");
  RedisModule_InfoAddFieldULongLong(ctx, "number_of_indexes", 0);
  RedisModule_InfoAddFieldULongLong(ctx, "number_of_active_indexes", 0);
  RedisModule_InfoAddFieldULongLong(ctx, "number_of_active_indexes_running_queries", 0);
  RedisModule_InfoAddFieldULongLong(ctx, "number_of_active_indexes_indexing", 0);
  RedisModule_InfoAddFieldULongLong(ctx, "total_active_write_threads", 0);
  RedisModule_InfoAddFieldDouble(ctx, "total_indexing_time", 0);
  RedisModule_InfoAddFieldULongLong(ctx, "total_num_docs_in_indexes", 0);
  RedisModule_InfoAddFieldULongLong(ctx, "total_inverted_index_blocks", 0);
}

void AddToInfo_Memory(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info) {

  if (SearchDisk_IsEnabled()) {
    RedisModule_InfoAddFieldULongLong(ctx, "indexes_ram_bytes", total_info->disk_resources.ram_bytes);
    RedisModule_InfoAddFieldULongLong(ctx, "largest_index_ram_bytes",
                                    total_info->disk_resources.largest_ram_bytes);
    RedisModule_InfoAddFieldULongLong(ctx, "largest_index_storage_bytes",
                                    total_info->disk_resources.largest_storage_bytes);
  }

  // Total
  RedisModule_InfoAddFieldULongLong(ctx, "used_memory_indexes", total_info->total_mem);
  RedisModule_InfoAddFieldDouble(ctx, "used_memory_indexes_human", MEMORY_MB(total_info->total_mem));
  // Min
  RedisModule_InfoAddFieldULongLong(ctx, "smallest_memory_index", total_info->min_mem);
  RedisModule_InfoAddFieldDouble(ctx, "smallest_memory_index_human", MEMORY_MB(total_info->min_mem));
  // Max
  RedisModule_InfoAddFieldULongLong(ctx, "largest_memory_index", total_info->max_mem);
  RedisModule_InfoAddFieldDouble(ctx, "largest_memory_index_human", MEMORY_MB(total_info->max_mem));
}

void AddToInfo_VectorIndex(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info) {

  RedisModule_InfoAddFieldULongLong(ctx, "used_memory_vector_index", total_info->fields_stats.total_vector_idx_mem);
  RedisModule_InfoAddFieldULongLong(ctx, "hnsw_direct_main_thread_insertions", total_info->fields_stats.total_direct_hnsw_insertions);
  RedisModule_InfoAddFieldULongLong(ctx, "tiered_index_frontend_buffer_size", total_info->fields_stats.total_flat_buffer_size);
  // Reported only while a sparse field exists; see `total_indexing_ops_sparse_vector_fields`.
  if (RSGlobalStats.fieldsStats.numSparseVectorFields > 0) {
    // Sparse posting lists are inverted indexes, so this is also part of `used_memory_indexes`.
    RedisModule_InfoAddFieldULongLong(ctx, "used_memory_sparse_vector_index",
                                      total_info->fields_stats.total_sparse_vector_idx_mem);
    RedisModule_InfoAddFieldULongLong(ctx, "sparse_vector_dimensions",
                                      total_info->fields_stats.total_sparse_vector_dimensions);
    RedisModule_InfoAddFieldULongLong(ctx, "sparse_vector_records",
                                      total_info->fields_stats.total_sparse_vector_records);
  }
}

void AddToInfo_Cursors(RedisModuleInfoCtx *ctx) {
  CursorsInfoStats cursorsStats = Cursors_GetInfoStats();
  RedisModule_InfoAddFieldLongLong(ctx, "global_idle_user", cursorsStats.total_idle_user);
  RedisModule_InfoAddFieldLongLong(ctx, "global_idle_internal", cursorsStats.total_idle_internal);
  RedisModule_InfoAddFieldLongLong(ctx, "global_total_user", cursorsStats.total_user);
  RedisModule_InfoAddFieldLongLong(ctx, "global_total_internal", cursorsStats.total_internal);
}

void AddToInfo_GC(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info) {
  InfoGCStats stats = total_info->gc_stats;
  RedisModule_InfoAddFieldLongLong(ctx, "gc_bytes_collected", stats.totalCollectedBytes);
  RedisModule_InfoAddFieldULongLong(ctx, "gc_total_cycles", stats.totalCycles);
  RedisModule_InfoAddFieldULongLong(ctx, "gc_total_ms_run", stats.totalTime);
  RedisModule_InfoAddFieldULongLong(ctx, "gc_total_docs_not_collected", IndexesGlobalStats_GetLogicallyDeletedDocs());
  RedisModule_InfoAddFieldULongLong(ctx, "gc_marked_deleted_vectors", total_info->fields_stats.total_mark_deleted_vectors);
}

void AddToInfo_Queries(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info) {
  QueriesGlobalStats stats = TotalGlobalStats_GetQueryStats();
  RedisModule_InfoAddFieldULongLong(ctx, "total_queries_processed", stats.total_queries_processed);
  RedisModule_InfoAddFieldULongLong(ctx, "total_query_commands", stats.total_query_commands);
  RedisModule_InfoAddFieldULongLong(ctx, "total_query_execution_time_ms", stats.total_query_execution_time);
  RedisModule_InfoAddFieldULongLong(ctx, "total_active_queries", total_info->total_active_queries);
  double total_coord_dispatch_time_ms_d = rs_wall_clock_convert_ns_to_ms_d(stats.total_coord_dispatch_time);
  RedisModule_InfoAddFieldDouble(ctx, "total_coord_dispatch_time_ms", total_coord_dispatch_time_ms_d);
}

void AddToInfo_ErrorsAndWarnings(RedisModuleInfoCtx *ctx, TotalIndexesInfo *total_info) {
  RedisModule_InfoAddFieldULongLong(ctx, "errors_indexing_failures", total_info->indexing_failures);
  // highest number of failures out of all specs
  RedisModule_InfoAddFieldULongLong(ctx, "errors_for_index_with_max_failures", total_info->max_indexing_failures);
  RedisModule_InfoAddFieldULongLong(ctx, "OOM_indexing_failures_indexes_count", total_info->background_indexing_failures_OOM);
  // Queries errors and warnings
  QueriesGlobalStats stats = TotalGlobalStats_GetQueryStats();
  // Shard errors and warnings
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_errors_syntax", stats.shard_errors.syntax);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_errors_arguments", stats.shard_errors.arguments);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_errors_timeout", stats.shard_errors.timeout);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_errors_timeout_while_queued", stats.shard_errors.timeout_by_stage.queue);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_errors_timeout_while_executing", stats.shard_errors.timeout_by_stage.pipeline);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_errors_timeout_while_replying", stats.shard_errors.timeout_by_stage.reply);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_warnings_timeout", stats.shard_warnings.timeout);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_warnings_timeout_while_queued", stats.shard_warnings.timeout_by_stage.queue);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_warnings_timeout_while_executing", stats.shard_warnings.timeout_by_stage.pipeline);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_warnings_timeout_while_replying", stats.shard_warnings.timeout_by_stage.reply);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_errors_oom", stats.shard_errors.oom);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_errors_unavailable_slots", stats.shard_errors.unavailableSlots);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_warnings_oom", stats.shard_warnings.oom);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_warnings_max_prefix_expansions", stats.shard_warnings.maxPrefixExpansion);
  RedisModule_InfoAddFieldULongLong(ctx, "shard_total_query_warnings_asm_inaccurate_results", stats.shard_warnings.asm_inaccuracy);
}

void AddToInfo_CoordinatorErrorsAndWarnings(RedisModuleInfoCtx *ctx) {
  QueriesGlobalStats stats = TotalGlobalStats_GetQueryStats();
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_errors_syntax", stats.coord_errors.syntax);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_errors_arguments", stats.coord_errors.arguments);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_errors_timeout", stats.coord_errors.timeout);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_errors_timeout_while_queued", stats.coord_errors.timeout_by_stage.queue);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_errors_timeout_while_executing", stats.coord_errors.timeout_by_stage.pipeline);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_errors_timeout_while_replying", stats.coord_errors.timeout_by_stage.reply);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_warnings_timeout", stats.coord_warnings.timeout);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_warnings_timeout_while_queued", stats.coord_warnings.timeout_by_stage.queue);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_warnings_timeout_while_executing", stats.coord_warnings.timeout_by_stage.pipeline);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_warnings_timeout_while_replying", stats.coord_warnings.timeout_by_stage.reply);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_errors_oom", stats.coord_errors.oom);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_errors_unavailable_slots", stats.coord_errors.unavailableSlots);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_warnings_oom", stats.coord_warnings.oom);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_warnings_max_prefix_expansions", stats.coord_warnings.maxPrefixExpansion);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_total_query_warnings_asm_inaccurate_results", stats.coord_warnings.asm_inaccuracy);
}

void AddToInfo_MultiThreading(RedisModuleInfoCtx *ctx) {
  MultiThreadingStats stats = GlobalStats_GetMultiThreadingStats();
  RedisModule_InfoAddFieldULongLong(ctx, "uv_threads_running_queries", stats.uv_threads_running_queries);
  RedisModule_InfoAddFieldULongLong(ctx, "uv_threads_running_topology_update", stats.uv_threads_running_topology_update);
  RedisModule_InfoAddFieldULongLong(ctx, "active_worker_threads", stats.active_worker_threads);
  RedisModule_InfoAddFieldULongLong(ctx, "active_coord_threads", stats.active_coord_threads);
  RedisModule_InfoAddFieldULongLong(ctx, "workers_low_priority_pending_jobs", stats.workers_low_priority_pending_jobs);
  RedisModule_InfoAddFieldULongLong(ctx, "workers_high_priority_pending_jobs", stats.workers_high_priority_pending_jobs);
  RedisModule_InfoAddFieldULongLong(ctx, "workers_admin_priority_pending_jobs", stats.workers_admin_priority_pending_jobs);
  RedisModule_InfoAddFieldULongLong(ctx, "coord_high_priority_pending_jobs", stats.coord_high_priority_pending_jobs);
}

void AddToInfo_Dialects(RedisModuleInfoCtx *ctx) {
  for (int dialect = MIN_DIALECT_VERSION; dialect <= MAX_DIALECT_VERSION; ++dialect) {
    char field[16] = {0};
    snprintf(field, sizeof field, "dialect_%d", dialect);
    // extract the d'th bit of the dialects bitfield.
    RedisModule_InfoAddFieldULongLong(ctx, field, GET_DIALECT(RSGlobalStats.totalStats.used_dialects, dialect));
  }
}

void AddToInfo_RSConfig(RedisModuleInfoCtx *ctx) {

  if (RSGlobalConfig.extLoad != NULL) {
    RedisModule_InfoAddFieldCString(ctx, "extension_load", (char *)RSGlobalConfig.extLoad);
  }
  if (RSGlobalConfig.frisoIni != NULL) {
    RedisModule_InfoAddFieldCString(ctx, "friso_ini", (char *)RSGlobalConfig.frisoIni);
  }
  if (RSGlobalConfig.defaultScorer != NULL) {
    RedisModule_InfoAddFieldCString(ctx, "default_scorer", (char *)RSGlobalConfig.defaultScorer);
  }
  RedisModule_InfoAddFieldCString(ctx, "enableGC",
                                  RSGlobalConfig.gcConfigParams.enableGC ? "ON" : "OFF");
  RedisModule_InfoAddFieldLongLong(ctx, "minimal_term_prefix",
                                   RSGlobalConfig.iteratorsConfigParams.minTermPrefix);
  RedisModule_InfoAddFieldLongLong(ctx, "minimal_stem_length",
                                   RSGlobalConfig.iteratorsConfigParams.minStemLength);
  RedisModule_InfoAddFieldLongLong(ctx, "maximal_prefix_expansions",
                                   RSGlobalConfig.iteratorsConfigParams.maxPrefixExpansions);
  RedisModule_InfoAddFieldLongLong(ctx, "query_timeout_ms", RSGlobalConfig.timeoutConfigParams.queryTimeoutMS);
  RedisModule_InfoAddFieldCString(ctx, "timeout_policy", TimeoutPolicy_ToString(RSGlobalConfig.timeoutConfigParams.timeoutPolicy));
  RedisModule_InfoAddFieldCString(ctx, "oom_policy",
                                  (char *)OomPolicy_ToString(RSGlobalConfig.requestConfigParams.oomPolicy));
  RedisModule_InfoAddFieldLongLong(ctx, "cursor_read_size", RSGlobalConfig.cursorConfigParams.chunkSize);
  RedisModule_InfoAddFieldLongLong(ctx, "cursor_max_idle_time", RSGlobalConfig.cursorConfigParams.maxIdle);

  RedisModule_InfoAddFieldLongLong(ctx, "max_doc_table_size", RSGlobalConfig.maxDocTableSize);
  RedisModule_InfoAddFieldLongLong(ctx, "max_search_results", RSGlobalConfig.maxSearchResults);
  RedisModule_InfoAddFieldLongLong(ctx, "max_aggregate_results",
                                   RSGlobalConfig.maxAggregateResults);
  RedisModule_InfoAddFieldLongLong(ctx, "max_aggregate_groups",
                                   RSGlobalConfig.maxAggregateGroups);
  RedisModule_InfoAddFieldLongLong(ctx, "gc_scan_size", RSGlobalConfig.gcConfigParams.gcScanSize);
  RedisModule_InfoAddFieldLongLong(ctx, "min_phonetic_term_length",
                                   RSGlobalConfig.minPhoneticTermLen);
  RedisModule_InfoAddFieldLongLong(ctx, "bm25std_tanh_factor",
                                   RSGlobalConfig.requestConfigParams.BM25STD_TanhFactor);

  RedisModule_InfoAddFieldCString(ctx, "info_on_zero_indexes",
                                  RSGlobalConfig.infoEmitOnZeroIndexes ? "ON" : "OFF");
}

// IF the crashing thread worked on a spec, output the spec name and info
void AddToInfo_CurrentThread(RedisModuleInfoCtx *ctx) {
  SpecInfo *specInfo = CurrentThread_TryGetSpecInfo();
  RedisModule_InfoAddSection(ctx, "current_thread");
  if (!specInfo) {
    return;
  }
  if (specInfo) {
    StrongRef strong = WeakRef_Promote(specInfo->specRef);
    IndexSpec *spec = StrongRef_Get(strong);

    // Gives us a sense of how long this thread was active on this index before we crashed.
    // Note: This duration includes the entire lifetime from when the thread started working
    // on the index until the crash report is generated, including signal handling time.
    rs_wall_clock_ns_t duration = rs_wall_clock_elapsed_ns(&specInfo->runningTime);
    RedisModule_InfoAddFieldULongLong(ctx, "run_time_ns", duration);

    // spec can be null if the spec was deleted,
    // e.g in gc thread: it manages to take a strong ref but the invalidation flag was later turned on and no more strong refs can be taken
    if (!spec) {
      RedisModule_InfoAddFieldCString(ctx, "index", specInfo->specName ? specInfo->specName : "n/a");
    } else {
      // Output FT.INFO in a crash-safe manner (no allocations, no locks)
      // This includes the index name, so no need to output it separately
      IndexSpec_AddToInfo(ctx, spec, RSGlobalConfig.hideUserDataFromLog, true, !!global_spec_scanner);
    }
  }
}

static void AddQueriesToInfo(RedisModuleInfoCtx *ctx, BlockedQueries* activeQueries) {
  if (!activeQueries) {
    // we are not the main thread, simply return
    return;
  }
  // Assumes no other thread is currently accessing the active-threads container
  DLLIST_FOREACH(node, &(activeQueries->queries)) {
    QueryRequest *at = DLLIST_ITEM(node, QueryRequest, registryInfo.node);
    char buffer[MAX_OBFUSCATED_INDEX_NAME];
    RedisModule_InfoBeginDictField(ctx, QueryRequest_ReportIndexName(at, buffer));
    RedisModule_InfoAddFieldULongLong(ctx, "started_at", (unsigned long long)at->registryInfo.cycle_start);
    RedisModule_InfoEndDictField(ctx);
  }
}

static void AddCursorsToInfo(RedisModuleInfoCtx *ctx, BlockedQueries* activeQueries) {
  if (!activeQueries) {
    // we are not the main thread, simply return
    return;
  }
  DLLIST_FOREACH(node, &(activeQueries->cursors)) {
    QueryRequest *at = DLLIST_ITEM(node, QueryRequest, registryInfo.node);
    char buffer[21]; // 20 is the max length of a uint64_t
    snprintf(buffer, sizeof(buffer), "%" PRIu64, at->cursorInfo.id);
    RedisModule_InfoBeginDictField(ctx, buffer);
    char nameBuffer[MAX_OBFUSCATED_INDEX_NAME];
    RedisModule_InfoAddFieldCString(ctx, "index", QueryRequest_ReportIndexName(at, nameBuffer));
    RedisModule_InfoAddFieldULongLong(ctx, "started_at", at->registryInfo.cycle_start);
    RedisModule_InfoEndDictField(ctx);
  }
}

// if the main thread crashed, output the blocked queries and blocked cursors
// useful in case the watchdog killed the process - which lead to the main thread handling the signal
void AddToInfo_BlockedQueries(RedisModuleInfoCtx *ctx) {
  BlockedQueries *blockedQueries = MainThread_GetBlockedQueries();
  RedisModule_InfoAddSection(ctx, "blocked_queries");
  // If we are not the main thread then do not output the current queries
  AddQueriesToInfo(ctx, blockedQueries);

  RedisModule_InfoAddSection(ctx, "blocked_cursors");
  // Assumes no other thread is currently accessing the active-threads container
  AddCursorsToInfo(ctx, blockedQueries);
}
