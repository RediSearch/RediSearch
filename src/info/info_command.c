/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "compound_field_index_ffi.h"
#include <math.h>
#include <limits.h>
#include <stdbool.h>
#include <string.h>
#include <strings.h>

#include "triemap_ffi.h"
#include "spec.h"
#include "indexes.h"
#include "indexes_scanner.h"
#include "vector_index.h"
#include "cursor.h"
#include "geometry/geometry_api.h"
#include "geometry_index.h"
#include "redismodule.h"
#include "module.h"
#include "reply_macros.h"
#include "info/global_stats.h"
#include "field_spec_info.h"
#include "info/info_redis/threads/current_thread.h"
#include "obfuscation/obfuscation_api.h"
#include "query_error_ffi.h"
#include "search_disk.h"
#include "vecsim/vec_sim.h"
#include "vecsim/vec_sim_common.h"
#include "field_spec.h"
#include "gc/gc.h"
#include "geometry/geometry_types.h"
#include "info/index_error.h"
#include "language.h"
#include "obfuscation/hidden.h"
#include "obfuscation/hidden_unicode.h"
#include "query_error.h"
#include "redis_index.h"
#include "reply.h"
#include "result_processor.h"
#include "rmalloc.h"
#include "rqe_core.h"
#include "rs_wall_clock.h"
#include "rules.h"
#include "search_ctx.h"
#include "stopwords.h"
#include "util/arr/arr.h"
#include "util/dict/dict.h"
#include "util/references.h"

static void renderIndexOptions(RedisModule_Reply *reply, const IndexSpec *sp) {

#define ADD_NEGATIVE_OPTION(flag, str)               \
  do {                                               \
    if (!(sp->flags & (flag))) {                     \
      RedisModule_Reply_SimpleString(reply, (str));  \
    }                                                \
  } while (0)

  RedisModule_ReplyKV_Array(reply, "index_options");
  ADD_NEGATIVE_OPTION(Index_StoreFreqs, SPEC_NOFREQS_STR);
  ADD_NEGATIVE_OPTION(Index_StoreFieldFlags, SPEC_NOFIELDS_STR);
  ADD_NEGATIVE_OPTION((Index_StoreTermOffsets|Index_StoreByteOffsets), SPEC_NOOFFSETS_STR);
  ADD_NEGATIVE_OPTION(Index_StoreByteOffsets, SPEC_NOHL_STR);
  if (sp->flags & Index_WideSchema) {
    RedisModule_Reply_SimpleString(reply, SPEC_SCHEMA_EXPANDABLE_STR);
  }
  RedisModule_Reply_ArrayEnd(reply);
}

static void renderIndexDefinitions(RedisModule_Reply *reply, const IndexSpec *sp, bool obfuscate) {
  SchemaRule *rule = sp->rule;

  RedisModule_ReplyKV_Map(reply, "index_definition"); // index_definition

  REPLY_KVSTR("key_type", DocumentType_ToString(rule->type));

  int num_prefixes = array_len(rule->prefixes);
  if (num_prefixes) {
    RedisModule_ReplyKV_Array(reply, "prefixes");
    for (int i = 0; i < num_prefixes; ++i) {
      const char* prefix = HiddenUnicodeString_GetUnsafe(rule->prefixes[i], NULL);
      if (obfuscate) {
        REPLY_SIMPLE_SAFE(Obfuscate_Text(prefix));
      } else {
        REPLY_SIMPLE_SAFE(prefix);
      }
    }
    RedisModule_Reply_ArrayEnd(reply);
  }

  if (rule->filter_exp_str) {
    const char *filter = HiddenString_GetUnsafe(rule->filter_exp_str, NULL);
    if (obfuscate) {
      REPLY_KVSTR_SAFE("filter", Obfuscate_Text(filter));
    } else {
      REPLY_KVSTR_SAFE("filter", filter);
    }
  }

  if (rule->lang_default) {
    REPLY_KVSTR("default_language", RSLanguage_ToString(rule->lang_default));
  }

  if (rule->lang_field) {
    REPLY_KVSTR_SAFE("language_field", rule->lang_field);
  }

  if (rule->score_default) {
    REPLY_KVNUM("default_score", rule->score_default);
  }

  if (rule->score_field) {
    REPLY_KVSTR_SAFE("score_field", rule->score_field);
  }

  if (rule->payload_field) {
    REPLY_KVSTR_SAFE("payload_field", rule->payload_field);
  }

  if (rule->index_all) {
    REPLY_KVSTR_SAFE("indexes_all", "true");
  } else {
    REPLY_KVSTR_SAFE("indexes_all", "false");
  }

  RedisModule_Reply_MapEnd(reply); // index_definition
}

/* A COMPOUND sub-field's name or path for FT.INFO, escaped for a simple string as top-level names
 * are. Obfuscated when asked as `<prefix>@<field>.<position>`, so it never reads as a top-level
 * field's `<prefix>@<field>`. Free with `rm_free`. */
static char *CompoundSubField_Format(const char *value, const FieldSpec *fs, uint8_t position,
                                   const char *prefix, bool obfuscate) {
  char obfuscated[64];
  if (obfuscate) {
    snprintf(obfuscated, sizeof(obfuscated), "%s@%u.%u", prefix, (unsigned)fs->index,
             (unsigned)position);
    value = obfuscated;
  }
  return isUnsafeForSimpleString(value) ? escapeSimpleString(value) : rm_strdup(value);
}

void fillReplyWithIndexInfo(RedisSearchCtx* sctx, RedisModule_Reply *reply, bool obfuscate, bool withTimes) {
  const bool has_map = RedisModule_IsRESP3(reply);

  RedisModule_Reply_Map(reply); // top

  // Safe to access the spec directly since it is was already validated as a strong reference by the caller
  const IndexSpec *sp = sctx->spec;

  // Lock the spec
  IndexSpec_LockRead(sctx->spec);

  IndexSpec *specForOpeningIndexes = sctx->spec;
  const char* specName = IndexSpec_FormatName(sp, obfuscate);
  REPLY_KVSTR_SAFE("index_name", specName);

  renderIndexOptions(reply, sp);
  renderIndexDefinitions(reply, sp, obfuscate);

  RedisModule_ReplyKV_Array(reply, "attributes"); // >attributes
  size_t geom_idx_sz = 0;


  for (int i = 0; i < sp->numFields; i++) {
    RedisModule_Reply_MapOrArray(reply); // >>field: RESP2 appends the flags as bare strings

    const FieldSpec *fs = &sp->fields[i];
    char *path = FieldSpec_FormatPath(fs, obfuscate);
    char *name = FieldSpec_FormatName(fs, obfuscate);
    REPLY_KVSTR("identifier", path);
    REPLY_KVSTR("attribute", name);
    rm_free(path);
    rm_free(name);

    // RediSearch_api - No coverage
    if (fs->options & FieldSpec_Dynamic) {
      REPLY_KVSTR("type", "<DYNAMIC>");
      size_t ntypes = 0;

      RedisModule_ReplyKV_Array(reply, "types"); // >>>types
      for (size_t jj = 0; jj < INDEXFLD_NUM_TYPES; ++jj) {
        if (FIELD_IS(fs, INDEXTYPE_FROM_POS(jj))) {
          ntypes++;
          RedisModule_Reply_SimpleString(reply, FieldSpec_GetTypeNames(jj));
        }
      }
      RedisModule_Reply_ArrayEnd(reply); // >>>types
    } else {
      REPLY_KVSTR("type", FieldSpec_GetTypeNames(INDEXTYPE_TO_POS(fs->types)));
    }

    if (FIELD_IS(fs, INDEXFLD_T_FULLTEXT)) {
      REPLY_KVNUM(SPEC_WEIGHT_STR, fs->ftWeight);
    }

    bool reply_SPEC_TAG_CASE_SENSITIVE_STR = false;
    if (FIELD_IS(fs, INDEXFLD_T_TAG)) {
      char buf[2] = {fs->tagOpts.tagSep, 0}; // Convert the separator to a C string
      REPLY_KVSTR_SAFE(SPEC_TAG_SEPARATOR_STR, buf);

      if (fs->tagOpts.tagFlags & TagField_CaseSensitive) {
        reply_SPEC_TAG_CASE_SENSITIVE_STR = true;
      }
    }

    if (FIELD_IS(fs, INDEXFLD_T_GEOMETRY)) {
      REPLY_KVSTR("coord_system", GeometryCoordsToName(fs->geometryOpts.geometryCoords));
      // Cast is safe: OpenGeometryIndex only mutates fs when create_if_missing is true.
      const GeometryIndex *idx = OpenGeometryIndex((FieldSpec *)fs, DONT_CREATE_INDEX);
      if (idx) {
        const GeometryApi *api = GeometryApi_Get(idx);
        geom_idx_sz += api->report(idx);
      }
    }

    if (FIELD_IS(fs, INDEXFLD_T_SPARSE_VECTOR)) {
      REPLY_KVSTR("data_type", "FLOAT32");
      REPLY_KVINT("dim", fs->sparseVecOpts.dim);
      REPLY_KVSTR("distance_metric",
                  fs->sparseVecOpts.metric == SparseMetric_Cosine ? "COSINE" : "IP");
    }

    if (FIELD_IS(fs, INDEXFLD_T_COMPOUND)) {
      REPLY_KVARRAY("sub_fields");
      for (uint8_t s = 0; s < fs->compoundOpts.def->numSubFields; s++) {
        const CompoundSubField *sub = &fs->compoundOpts.def->subFields[s];
        RedisModule_Reply_Map(reply);
        char *path = CompoundSubField_Format(sub->path, fs, s, "FieldPath", obfuscate);
        char *subName = CompoundSubField_Format(sub->name, fs, s, "Field", obfuscate);
        REPLY_KVSTR("identifier", path);
        REPLY_KVSTR("attribute", subName);
        rm_free(path);
        rm_free(subName);
        REPLY_KVSTR("type", sub->type == INDEXFLD_T_TAG ? SPEC_TAG_STR : SPEC_NUMERIC_STR);
        if (sub->caseSensitive) {
          REPLY_KVSTR("case_sensitive", "true");
        }
        if (sub->maxCardinality) {
          REPLY_KVINT("max_cardinality", sub->maxCardinality);
        }
        if (sub->hasRange) {
          REPLY_KVNUM("range_min", sub->rangeMin);
          REPLY_KVNUM("range_max", sub->rangeMax);
        }
        REPLY_MAP_END;
      }
      REPLY_ARRAY_END;
      REPLY_KVARRAY("index");
      for (uint8_t l = 0; l < fs->compoundOpts.def->numLevels; l++) {
        uint8_t level = fs->compoundOpts.def->levels[l];
        char *levelName = CompoundSubField_Format(fs->compoundOpts.def->subFields[level].name, fs,
                                                level, "Field", obfuscate);
        RedisModule_Reply_SimpleString(reply, levelName);
        rm_free(levelName);
      }
      REPLY_ARRAY_END;
      REPLY_KVINT("terminals", fs->compoundOpts.compoundIndex
                                   ? CompoundFieldIndex_NumTerminals(fs->compoundOpts.compoundIndex)
                                   : 0);
    }

    if (FIELD_IS(fs, INDEXFLD_T_VECTOR)) {
      VecSimParams vec_params = fs->vectorOpts.vecSimParams;
      VecSimAlgo field_algo = vec_params.algo;
      AlgoParams algo_params = vec_params.algoParams;

      if (field_algo == VecSimAlgo_TIERED) {
        VecSimParams *primary_params = algo_params.tieredParams.primaryIndexParams;
        if (primary_params->algo == VecSimAlgo_HNSWLIB) {
          REPLY_KVSTR("algorithm", VecSimAlgorithm_ToString(primary_params->algo));
          HNSWParams hnsw_params = primary_params->algoParams.hnswParams;
          REPLY_KVSTR("data_type", VecSimType_ToString(hnsw_params.type));
          REPLY_KVINT("dim", hnsw_params.dim);
          REPLY_KVSTR("distance_metric", VecSimMetric_ToString(hnsw_params.metric));
          REPLY_KVINT("M", hnsw_params.M);
          REPLY_KVINT("ef_construction", hnsw_params.efConstruction);
          REPLY_KVINT("ef_runtime", hnsw_params.efRuntime);
          if (hnsw_params.quantType != VecSimQuant_NONE) {
            REPLY_KVSTR("compression", VecSimHnswCompression_ToString(hnsw_params.quantType));
            REPLY_KVINT(
                "training_threshold",
                algo_params.tieredParams.specificParams.tieredHnswParams.QuantNormalizationSetSize);
          }
          REPLY_KVNUM("alpha", hnsw_params.alpha);
          if (fs->vectorOpts.diskCtx.indexName) {
            REPLY_KVSTR("rerank", fs->vectorOpts.diskCtx.rerank ? "true" : "false");
          }
        } else if (primary_params->algo == VecSimAlgo_SVS) {
          REPLY_KVSTR("algorithm", VecSimAlgorithm_ToString(primary_params->algo));
          SVSParams svs_params = primary_params->algoParams.svsParams;
          REPLY_KVSTR("data_type", VecSimType_ToString(svs_params.type));
          REPLY_KVINT("dim", svs_params.dim);
          REPLY_KVSTR("distance_metric", VecSimMetric_ToString(svs_params.metric));
          REPLY_KVINT("graph_max_degree", svs_params.graph_max_degree);
          REPLY_KVINT("construction_window_size", svs_params.construction_window_size);
          REPLY_KVSTR("compression", VecSimSvsCompression_ToString(svs_params.quantBits));
          if (svs_params.quantBits != VecSimSvsQuant_NONE) {
            REPLY_KVINT("training_threshold", algo_params.tieredParams.specificParams.tieredSVSParams.trainingTriggerThreshold);
            if (isLVQSupported() && VecSim_IsLeanVecCompressionType(svs_params.quantBits)) {
              REPLY_KVINT("reduced_dim", svs_params.leanvec_dim);
            }
          }
        }
      } else if (field_algo == VecSimAlgo_BF) {
        REPLY_KVSTR("algorithm", VecSimAlgorithm_ToString(field_algo));
        REPLY_KVSTR("data_type", VecSimType_ToString(algo_params.bfParams.type));
        REPLY_KVINT("dim", algo_params.bfParams.dim);
        REPLY_KVSTR("distance_metric", VecSimMetric_ToString(algo_params.bfParams.metric));
      }
    }
    if (has_map) {
      RedisModule_ReplyKV_Array(reply, "flags"); // >>>flags
    }

    if (reply_SPEC_TAG_CASE_SENSITIVE_STR) {
        RedisModule_Reply_SimpleString(reply, SPEC_TAG_CASE_SENSITIVE_STR);
    }
    if (FieldSpec_IsSortable(fs)) {
      RedisModule_Reply_SimpleString(reply, SPEC_SORTABLE_STR);
    }
    if (FieldSpec_IsUnf(fs)) {
      RedisModule_Reply_SimpleString(reply, SPEC_UNF_STR);
    }
    if (FieldSpec_IsNoStem(fs)) {
      RedisModule_Reply_SimpleString(reply, SPEC_NOSTEM_STR);
    }
    if (!FieldSpec_IsIndexable(fs)) {
      RedisModule_Reply_SimpleString(reply, SPEC_NOINDEX_STR);
    }
    if (FieldSpec_HasSuffixTrie(fs)) {
      RedisModule_Reply_SimpleString(reply, SPEC_WITHSUFFIXTRIE_STR);
    }
    if (FieldSpec_IndexesEmpty(fs)) {
      RedisModule_Reply_SimpleString(reply, SPEC_INDEXEMPTY_STR);
    }
    if (FieldSpec_IndexesMissing(fs)) {
      RedisModule_Reply_SimpleString(reply, SPEC_INDEXMISSING_STR);
    }

    if (has_map) {
      RedisModule_Reply_ArrayEnd(reply); // >>>flags
    }
    RedisModule_Reply_MapOrArrayEnd(reply); // >>field
  }

  RedisModule_Reply_ArrayEnd(reply);  // >attributes

  const bool isDisk = sp->diskSpec != NULL;
  REPLY_KVINT("num_docs", sp->stats.scoring.numDocuments);
  t_docId maxDocId = isDisk ? SearchDisk_GetMaxDocId(sp->diskSpec) : sp->docs.maxDocId;
  REPLY_KVINT("max_doc_id", maxDocId);
  REPLY_KVINT("num_terms", sp->stats.scoring.numTerms);

  size_t num_records = isDisk ? SearchDisk_GetNumRecords(sp->diskSpec) : sp->stats.numRecords;
  // Vector indexes (e.g. HNSW) remain in memory even when the rest of the
  // index is stored on disk, so their memory must always be reported.
  // VecSim_GetSharedMemory() returns process-wide vector-related allocations not
  // tied to any single index (e.g. the shared SVS thread pool singleton).
  VectorIndexStats vector_stats = IndexSpec_GetVectorIndexesStats(specForOpeningIndexes);
  size_t vector_indexes_size = vector_stats.memory + VecSim_GetSharedMemory();
  // FT.INFO reports the per-spec block count. `INFO modules` aggregates the same per-spec
  // counter across all specs in `IndexesInfo_TotalInfo`.
  size_t total_ii_blocks = IndexSpec_TotalBlockCount(sp);
  size_t offset_vecs_size = isDisk ? 0 : sp->stats.offsetVecsSize;
  // Legacy disk size fields are compatibility placeholders. The doc_table map
  // reports the actual memtable and storage usage separately.
  size_t doc_table_size = isDisk ? 0 : sp->docs.memsize + DocTable_DeletedDocsMemoryUsage(&sp->docs);
  size_t sortables_size = isDisk ? 0 : sp->docs.sortablesSize;
  size_t key_table_size = isDisk ? 0 : DocTable_KeyMapMemoryUsage(&sp->docs);
  size_t tags_overhead = IndexSpec_collect_tags_overhead(sp);
  size_t text_overhead = IndexSpec_collect_text_overhead(sp);
  size_t total_memory = IndexSpec_TotalMemUsage(specForOpeningIndexes, tags_overhead, text_overhead,
                                                vector_indexes_size);
  size_t inverted_size =
      isDisk ? SearchDisk_GetInvertedIndexTotalMemory(sp->diskSpec) : sp->stats.invertedSize;
  size_t geoshapes_size = isDisk ? 0 : geom_idx_sz;
  size_t offset_vec_records = isDisk ? 0 : sp->stats.offsetVecRecords;

  REPLY_KVINT("num_records", num_records);
  // The flag is only ever set on disk indexes, so only they report it.
  if (isDisk) {
    REPLY_KVINT("disk_score_skipping", !!(sp->flags & Index_DiskScoreSkipping));
  }
  REPLY_KVNUM("inverted_sz_mb", inverted_size / (float)0x100000);
  REPLY_KVNUM("vector_index_sz_mb", vector_indexes_size / (float)0x100000);
  REPLY_KVINT("total_inverted_index_blocks", total_ii_blocks);
  REPLY_KVNUM("offset_vectors_sz_mb", offset_vecs_size / (float)0x100000);
  REPLY_KVNUM("doc_table_size_mb", doc_table_size / (float)0x100000);
  REPLY_KVNUM("sortable_values_size_mb", sortables_size / (float)0x100000);
  REPLY_KVNUM("key_table_size_mb", key_table_size / (float)0x100000);
  REPLY_KVNUM("tag_overhead_sz_mb", tags_overhead / (float)0x100000);
  REPLY_KVNUM("text_overhead_sz_mb", text_overhead / (float)0x100000);
  REPLY_KVNUM("total_index_memory_sz_mb", total_memory / (float)0x100000);
  REPLY_KVNUM("geoshapes_sz_mb", geoshapes_size / (float)0x100000);
  REPLY_KVNUM("records_per_doc_avg",
              (float)num_records / (float)sp->stats.scoring.numDocuments);
  double bytes_per_record_avg = num_records ?
    (float)inverted_size / (float)num_records : NAN;
  REPLY_KVNUM("bytes_per_record_avg",
              bytes_per_record_avg);
  // Disk indexes don't track offset record counts; report NaN rather than 0
  // (which would falsely imply the metric is meaningful).
  double offsets_per_term_avg = (isDisk || !num_records) ? NAN :
    (float)offset_vec_records / (float)num_records;
  REPLY_KVNUM("offsets_per_term_avg", offsets_per_term_avg);
  double offset_bits_per_record_avg = (isDisk || !offset_vec_records) ? NAN :
    (float)CHAR_BIT * (float)offset_vecs_size / (float)offset_vec_records;
  REPLY_KVNUM("offset_bits_per_record_avg", offset_bits_per_record_avg);
  // TODO: remove this once "hash_indexing_failures" is deprecated
  // Legacy for not breaking changes
  REPLY_KVINT("hash_indexing_failures", sp->stats.indexError.error_count);
  REPLY_KVNUM("total_indexing_time", rs_wall_clock_convert_ns_to_ms_d(sp->stats.totalIndexTime));
  REPLY_KVINT("indexing", !!global_spec_scanner || sp->scan_in_progress);

  IndexesScanner *scanner = global_spec_scanner ? global_spec_scanner : sp->scanner;
  double percent_indexed = IndexesScanner_IndexedPercent(sctx->redisCtx, scanner, sp);
  REPLY_KVNUM("percent_indexed", percent_indexed);

  REPLY_KVINT("number_of_uses", IndexSpec_GetQueryCounter(sp));
  REPLY_KVINT("number_of_admin_ops", IndexSpec_GetAdminCounter(sp));

  REPLY_KVINT("cleaning", CleanInProgressOrPending());

  if (sp->gc) {
    RedisModule_ReplyKV_Map(reply, "gc_stats");
    GCContext_RenderStats(sp->gc, reply);
    RedisModule_Reply_MapEnd(reply);
  }

  Cursors_RenderStats(&g_CursorsList, &g_CursorsListCoord, sp, reply);

  CachedIndexMetrics resources = {0};
  if (isDisk) {
    resources = SearchDisk_CollectInfoIndexMetrics(sp->diskSpec);
  }
  SparseVectorIndexStats sparse_stats = {0};
  if (sp->flags & Index_HasSparseVec) {
    sparse_stats = IndexSpec_GetSparseVectorIndexesStats(sp);
  }

  // Unlock spec
  IndexSpec_Unlock(sctx->spec);

  if (sp->flags & Index_HasCustomStopwords) {
    RedisModule_Reply_SimpleString(reply, "stopwords_list");
    ReplyWithStopWordsList(reply->ctx, sp->stopwords);
    // The Rust function emits the array directly through ctx, bypassing the reply wrapper.
    RedisModule_Reply_ExternalElement(reply);
  }

  REPLY_KVMAP("dialect_stats");
  for (int dialect = MIN_DIALECT_VERSION; dialect <= MAX_DIALECT_VERSION; ++dialect) {
    char *dialect_i;
    rm_asprintf(&dialect_i, "dialect_%d", dialect);
    REPLY_KVINT(dialect_i, GET_DIALECT(sp->used_dialects, dialect));
    rm_free(dialect_i);
  }
  REPLY_MAP_END;

  // Global index error stats
  RedisModule_Reply_SimpleString(reply, IndexError_ObjectName);
  IndexError_Reply(&sp->stats.indexError, reply, withTimes, obfuscate, INDEX_ERROR_WITH_OOM_STATUS);

  REPLY_KVARRAY("field statistics"); // Field statistics
  for (int i = 0; i < sp->numFields; i++) {
    FieldSpec *fs = &sp->fields[i];
    FieldSpecInfo info = FieldSpec_GetInfo(sp, fs, obfuscate);
    FieldSpecInfo_Reply(&info, reply, withTimes, obfuscate);
    FieldSpecInfo_Clear(&info);
  }
  REPLY_ARRAY_END; // >Field statistics

  // Only indexes with a sparse field report it, so FT.INFO of every other index is unchanged
  // while the feature is unstable (SPARSE_VECTOR_UNSTABLE_ERR). Already counted in
  // `inverted_sz_mb`: sparse posting lists are inverted indexes.
  if (sp->flags & Index_HasSparseVec) {
    REPLY_KVNUM("sparse_vector_index_sz_mb",
                sparse_stats.memory / (float)0x100000);
  }
  if (isDisk) {
    TextResourceMetrics text = resources.text;
    REPLY_KVMAP("column_families");
    REPLY_KVMAP("text");
    REPLY_KVINT("memtable_bytes", text.memtable_bytes);
    REPLY_KVINT("storage_bytes", text.storage_bytes);
    REPLY_KVINT("active_memtable_bytes", text.active_memtable_bytes);
    REPLY_KVINT("immutable_memtable_count", text.immutable_memtable_count);
    REPLY_KVINT("immutable_memtable_entry_count", text.immutable_memtable_entry_count);
    REPLY_KVINT("flush_pending_column_family_count", text.flush_pending_column_family_count);
    REPLY_KVINT("live_version_count", text.live_version_count);
    REPLY_KVINT("compaction_cycles_total", text.compaction_cycles_total);
    REPLY_KVINT("compaction_duration_ms_total", text.compaction_duration_ms_total);
    REPLY_MAP_END;
    REPLY_KVMAP("doc_table");
    REPLY_KVINT("memtable_bytes", resources.doc_table.memtable_bytes);
    REPLY_KVINT("storage_bytes", resources.doc_table.storage_bytes);
    REPLY_KVINT("deleted_ids_count", resources.doc_table.deleted_ids_count);
    REPLY_MAP_END;
    REPLY_KVMAP("missing");
    REPLY_KVINT("memtable_bytes", resources.missing.memtable_bytes);
    REPLY_KVINT("storage_bytes", resources.missing.storage_bytes);
    REPLY_KVINT("active_memtable_bytes", resources.missing.active_memtable_bytes);
    REPLY_KVINT("immutable_memtable_count", resources.missing.immutable_memtable_count);
    REPLY_KVINT("immutable_memtable_entry_count", resources.missing.immutable_memtable_entry_count);
    REPLY_KVINT("flush_pending_column_family_count",
                resources.missing.flush_pending_column_family_count);
    REPLY_KVINT("live_version_count", resources.missing.live_version_count);
    REPLY_KVINT("compaction_cycles_total", resources.missing.compaction_cycles_total);
    REPLY_KVINT("compaction_duration_ms_total", resources.missing.compaction_duration_ms_total);
    REPLY_MAP_END;
    REPLY_KVMAP("tag");
    REPLY_KVINT("memtable_bytes", resources.tag.memtable_bytes);
    REPLY_KVINT("storage_bytes", resources.tag.storage_bytes);
    REPLY_KVINT("active_memtable_bytes", resources.tag.active_memtable_bytes);
    REPLY_KVINT("immutable_memtable_count", resources.tag.immutable_memtable_count);
    REPLY_KVINT("immutable_memtable_entry_count", resources.tag.immutable_memtable_entry_count);
    REPLY_KVINT("flush_pending_column_family_count",
                resources.tag.flush_pending_column_family_count);
    REPLY_KVINT("live_version_count", resources.tag.live_version_count);
    REPLY_KVINT("compaction_cycles_total", resources.tag.compaction_cycles_total);
    REPLY_KVINT("compaction_duration_ms_total", resources.tag.compaction_duration_ms_total);
    REPLY_MAP_END;
    REPLY_KVMAP("numeric");
    REPLY_KVINT("memtable_bytes", resources.numeric.memtable_bytes);
    REPLY_KVINT("storage_bytes", resources.numeric.storage_bytes);
    REPLY_MAP_END;
    REPLY_KVMAP("geo");
    REPLY_KVINT("memtable_bytes", resources.geo.memtable_bytes);
    REPLY_KVINT("storage_bytes", resources.geo.storage_bytes);
    REPLY_MAP_END;
    REPLY_KVMAP("vector");
    REPLY_KVINT("frontend_ram_bytes", vector_stats.ram.frontend_ram_bytes);
    REPLY_KVINT("backend_ram_bytes", vector_stats.ram.backend_ram_bytes);
    REPLY_KVINT("management_ram_bytes", vector_stats.ram.management_ram_bytes);
    REPLY_KVINT("memtable_bytes", resources.vector.memtable_bytes);
    REPLY_KVINT("storage_bytes", resources.vector.storage_bytes);
    REPLY_KVINT("active_memtable_bytes", resources.vector.active_memtable_bytes);
    REPLY_KVINT("immutable_memtable_count", resources.vector.immutable_memtable_count);
    REPLY_KVINT("immutable_memtable_entry_count", resources.vector.immutable_memtable_entry_count);
    REPLY_KVINT("flush_pending_column_family_count",
                resources.vector.flush_pending_column_family_count);
    REPLY_KVINT("live_version_count", resources.vector.live_version_count);
    REPLY_MAP_END;
    REPLY_MAP_END;
  }

  RedisModule_Reply_MapEnd(reply); // top
}

/* FT.INFO {index}
 *  Provide info and stats about an index
 */
int IndexInfoCommand(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (argc < 2) return RedisModule_WrongArity(ctx);

  StrongRef ref = Indexes_LoadIndexSpecUnsafe(RedisModule_StringPtrLen(argv[1], NULL));
  IndexSpec *sp = StrongRef_Get(ref);
  if (!sp) {
    const char *idx = RedisModule_StringPtrLen(argv[1], NULL);
    return RedisModule_ReplyWithErrorFormat(ctx, "%s: %s", QueryError_Strerror(QUERY_ERROR_CODE_NO_INDEX), idx);
  }
  CurrentThread_SetIndexSpec(sp->own_ref);
  const bool with_times = (argc > 2 && !strcmp(RedisModule_StringPtrLen(argv[2], NULL), WITH_INDEX_ERROR_TIME));
  RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, sp);
  RedisModule_Reply _reply = RedisModule_NewReply(ctx);
  fillReplyWithIndexInfo(&sctx, &_reply, false, with_times);
  RedisModule_EndReply(&_reply);
  CurrentThread_ClearIndexSpec();
  return REDISMODULE_OK;
}

// Lookup indexes based on am obfuscated name in O(n) time
// Output the info for all the indexes whose obfuscated name matches
// This function might use an optimization at a later date to not run in O(n) time
int IndexObfuscatedInfo(RedisModuleCtx *ctx, RedisModuleString **argv, int argc) {
  if (!debugCommandsEnabled(ctx)) {
    return RedisModule_ReplyWithError(ctx, NODEBUG_ERR);
  }
  if (argc < 3) return RedisModule_WrongArity(ctx);
  const char *nameOrAll = RedisModule_StringPtrLen(argv[2], NULL);
  const bool everything = !strcasecmp(nameOrAll, "ALL");
  dictIterator *iter = dictGetIterator(specDict_g);
  dictEntry *entry = NULL;
  bool found = false;
  RedisModule_Reply _reply = RedisModule_NewReply(ctx);
  RedisModule_Reply_Array(&_reply);
  while ((entry = dictNext(iter))) {
    StrongRef ref = dictGetRef(entry);
    IndexSpec *sp = StrongRef_Get(ref);
    if (sp && (everything || !strcasecmp(sp->obfuscatedName, nameOrAll))) {
      CurrentThread_SetIndexSpec(sp->own_ref);
      RedisSearchCtx sctx = SEARCH_CTX_STATIC(ctx, sp);
      fillReplyWithIndexInfo(&sctx, &_reply, true, true);
      CurrentThread_ClearIndexSpec();
      found = true;
    } else if (found) {
      // we are out of the bucket for the obfuscated name, can do this small optimization
      break;
    }
  }
  RedisModule_Reply_ArrayEnd(&_reply);
  RedisModule_EndReply(&_reply);
  dictReleaseIterator(iter);
  if (!found) {
    return RedisModule_ReplyWithError(ctx, "Unknown obfuscated index name");
  }
  return REDISMODULE_OK;
}
