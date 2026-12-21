/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#include "info_command.h"

#include <math.h>
#include <stdbool.h>
#include <string.h>

#include "info/field_spec_info.h"
#include "../src/reply_macros.h"
#include "info/index_error.h"
#include "module.h"
#include "query_error.h"
#include "query_error_ffi.h"
#include "redismodule.h"
#include "reply.h"
#include "rlookup_ffi.h"
#include "rmalloc.h"
#include "rmr/rmr.h"
#include "rmutil/rm_assert.h"
#include "util/arr/arr.h"
#include "util/units.h"

struct MRCtx;

// Type of field returned in INFO
typedef enum {
  InfoField_WholeSum,
  InfoField_DoubleSum,
  InfoField_DoubleAverage,
  InfoField_Max,
  InfoField_EmitDouble,
} InfoFieldType;

// Field specification
typedef struct {
  const char *name;
  InfoFieldType type;
} InfoFieldSpec;

static InfoFieldSpec toplevelSpecs_g[] = {
    {.name = "num_docs", .type = InfoField_WholeSum},
    {.name = "max_doc_id", .type = InfoField_Max},
    {.name = "num_terms", .type = InfoField_WholeSum},
    {.name = "num_records", .type = InfoField_WholeSum},
    // Disk indexes only; 1 if any shard's index keeps per-block score bounds.
    {.name = "disk_score_skipping", .type = InfoField_Max},
    {.name = "inverted_sz_mb", .type = InfoField_DoubleSum},
    {.name = "total_inverted_index_blocks", .type = InfoField_WholeSum},
    {.name = "vector_index_sz_mb", .type = InfoField_DoubleSum},
    {.name = "offset_vectors_sz_mb", .type = InfoField_DoubleSum},
    {.name = "doc_table_size_mb", .type = InfoField_DoubleSum},
    {.name = "sortable_values_size_mb", .type = InfoField_DoubleSum},
    {.name = "key_table_size_mb", .type = InfoField_DoubleSum},
    {.name = "tag_overhead_sz_mb", .type = InfoField_DoubleSum},
    {.name = "text_overhead_sz_mb", .type = InfoField_DoubleSum},
    {.name = "total_index_memory_sz_mb", .type = InfoField_DoubleSum},
    {.name = "geoshapes_sz_mb", .type = InfoField_DoubleSum},
    {.name = "records_per_doc_avg", .type = InfoField_EmitDouble},
    {.name = "bytes_per_record_avg", .type = InfoField_EmitDouble},
    {.name = "offsets_per_term_avg", .type = InfoField_DoubleAverage},
    {.name = "offset_bits_per_record_avg", .type = InfoField_DoubleAverage},
    {.name = "indexing", .type = InfoField_WholeSum},
    {.name = "percent_indexed", .type = InfoField_DoubleAverage},
    {.name = "hash_indexing_failures", .type = InfoField_WholeSum},
    {.name = "number_of_uses", .type = InfoField_Max},
    {.name = "number_of_admin_ops", .type = InfoField_Max},
    {.name = "cleaning", .type = InfoField_WholeSum},
    {.name = "total_indexing_time", .type = InfoField_DoubleSum},
    {.name = "sparse_vector_index_sz_mb", .type = InfoField_DoubleSum},
};

static InfoFieldSpec docTableSpecs[] = {
    {.name = "memtable_bytes", .type = InfoField_WholeSum},
    {.name = "storage_bytes", .type = InfoField_WholeSum},
    {.name = "deleted_ids_count", .type = InfoField_WholeSum},
    {.name = "resident_metadata_bytes", .type = InfoField_WholeSum},
    {.name = "resident_documents", .type = InfoField_WholeSum},
};

static InfoFieldSpec textResourceSpecs[] = {
    {.name = "memtable_bytes", .type = InfoField_WholeSum},
    {.name = "storage_bytes", .type = InfoField_WholeSum},
    {.name = "active_memtable_bytes", .type = InfoField_WholeSum},
    {.name = "immutable_memtable_count", .type = InfoField_WholeSum},
    {.name = "immutable_memtable_entry_count", .type = InfoField_WholeSum},
    {.name = "flush_pending_column_family_count", .type = InfoField_WholeSum},
    {.name = "live_version_count", .type = InfoField_WholeSum},
    {.name = "compaction_cycles_total", .type = InfoField_WholeSum},
    {.name = "compaction_duration_ms_total", .type = InfoField_WholeSum},
};

static InfoFieldSpec tagResourceSpecs[] = {
    {.name = "memtable_bytes", .type = InfoField_WholeSum},
    {.name = "storage_bytes", .type = InfoField_WholeSum},
    {.name = "active_memtable_bytes", .type = InfoField_WholeSum},
    {.name = "immutable_memtable_count", .type = InfoField_WholeSum},
    {.name = "immutable_memtable_entry_count", .type = InfoField_WholeSum},
    {.name = "flush_pending_column_family_count", .type = InfoField_WholeSum},
    {.name = "live_version_count", .type = InfoField_WholeSum},
    {.name = "compaction_cycles_total", .type = InfoField_WholeSum},
    {.name = "compaction_duration_ms_total", .type = InfoField_WholeSum},
};

static InfoFieldSpec storageResourceSpecs[] = {
    {.name = "memtable_bytes", .type = InfoField_WholeSum},
    {.name = "storage_bytes", .type = InfoField_WholeSum},
};

static InfoFieldSpec missingResourceSpecs[] = {
    {.name = "memtable_bytes", .type = InfoField_WholeSum},
    {.name = "storage_bytes", .type = InfoField_WholeSum},
    {.name = "active_memtable_bytes", .type = InfoField_WholeSum},
    {.name = "immutable_memtable_count", .type = InfoField_WholeSum},
    {.name = "immutable_memtable_entry_count", .type = InfoField_WholeSum},
    {.name = "flush_pending_column_family_count", .type = InfoField_WholeSum},
    {.name = "live_version_count", .type = InfoField_WholeSum},
    {.name = "compaction_cycles_total", .type = InfoField_WholeSum},
    {.name = "compaction_duration_ms_total", .type = InfoField_WholeSum},
};

static InfoFieldSpec vectorResourceSpecs[] = {
    {.name = "frontend_ram_bytes", .type = InfoField_WholeSum},
    {.name = "backend_ram_bytes", .type = InfoField_WholeSum},
    {.name = "management_ram_bytes", .type = InfoField_WholeSum},
    {.name = "memtable_bytes", .type = InfoField_WholeSum},
    {.name = "storage_bytes", .type = InfoField_WholeSum},
    {.name = "active_memtable_bytes", .type = InfoField_WholeSum},
    {.name = "immutable_memtable_count", .type = InfoField_WholeSum},
    {.name = "immutable_memtable_entry_count", .type = InfoField_WholeSum},
    {.name = "flush_pending_column_family_count", .type = InfoField_WholeSum},
    {.name = "live_version_count", .type = InfoField_WholeSum},
};

static InfoFieldSpec gcSpecs[] = {
    {.name = "bytes_collected", .type = InfoField_WholeSum},
    {.name = "total_ms_run", .type = InfoField_WholeSum},
    {.name = "total_cycles", .type = InfoField_WholeSum},
    {.name = "average_cycle_time_ms", .type = InfoField_DoubleAverage},
    {.name = "last_run_time_ms", .type = InfoField_Max},
    {.name = "gc_numeric_trees_missed", .type = InfoField_WholeSum},
    {.name = "gc_blocks_denied", .type = InfoField_WholeSum}};

static InfoFieldSpec cursorSpecs[] = {
    {.name = "global_idle", .type = InfoField_WholeSum},
    {.name = "global_total", .type = InfoField_WholeSum},
    {.name = "index_capacity", .type = InfoField_WholeSum},
    {.name = "index_total", .type = InfoField_WholeSum},
    {.name = "index_total_internal", .type = InfoField_WholeSum},
};

static InfoFieldSpec dialectSpecs[] = {
    {.name = "dialect_1", .type = InfoField_Max},
    {.name = "dialect_2", .type = InfoField_Max},
    {.name = "dialect_3", .type = InfoField_Max},
    {.name = "dialect_4", .type = InfoField_Max},
};

#define ARRAY_SIZE(arr) (sizeof(arr) / sizeof(*arr))
#define NUM_FIELDS_SPEC (ARRAY_SIZE(toplevelSpecs_g))
#define NUM_GC_FIELDS_SPEC (ARRAY_SIZE(gcSpecs))
#define NUM_CURSOR_FIELDS_SPEC (ARRAY_SIZE(cursorSpecs))
#define NUM_DIALECT_FIELDS_SPEC (ARRAY_SIZE(dialectSpecs))

// Variant value type
typedef struct {
  int isSet;
  union {
    size_t total_l;
    double total_d;
    struct {
      double sum;
      double count;
    } avg;
    struct {
      char *str;
      size_t len;
    } str;
  } u;
} InfoValue;

// State object for parsing and replying INFO
typedef struct {
  const char *indexName;
  size_t indexNameLen;
  MRReply *indexDef;
  MRReply *indexSchema;
  MRReply *indexOptions;
  InfoValue toplevelValues[NUM_FIELDS_SPEC];
  AggregatedFieldSpecInfo *fieldSpecInfo_arr;
  IndexError indexError;
  InfoValue gcValues[NUM_GC_FIELDS_SPEC];
  InfoValue cursorValues[NUM_CURSOR_FIELDS_SPEC];
  MRReply *stopWordList;
  InfoValue dialectValues[NUM_DIALECT_FIELDS_SPEC];
  InfoValue textResources[ARRAY_SIZE(textResourceSpecs)];
  InfoValue tagResources[ARRAY_SIZE(tagResourceSpecs)];
  InfoValue missingResources[ARRAY_SIZE(missingResourceSpecs)];
  InfoValue numericResources[ARRAY_SIZE(storageResourceSpecs)];
  InfoValue geoResources[ARRAY_SIZE(storageResourceSpecs)];
  InfoValue vectorResources[ARRAY_SIZE(vectorResourceSpecs)];
  InfoValue docTable[ARRAY_SIZE(docTableSpecs)];
} InfoFields;

/**
 * Read a single KV array (i.e. array with alternating key-value entries)
 * - array is the source array type
 * - dsts is the destination
 * - specs describes the destination types and corresponding field names
 * - numFields - the number of specs and dsts
 * - onlyScalars - because special handling is done in toplevel mode
 */
static void processKvArray(InfoFields *fields, MRReply *array, InfoValue *dsts,
                           InfoFieldSpec *specs, size_t numFields, int onlyScalars, QueryError *error);

/** Reply with a KV array, the values are emitted per name and type */
static void replyKvArray(RedisModule_Reply *reply, InfoFields *fields, InfoValue *values,
                         InfoFieldSpec *specs, size_t numFields);

// Writes field data to the target
static void convertField(InfoValue *dst, MRReply *src, InfoFieldType type) {
  switch (type) {
    case InfoField_WholeSum: {
      long long tmp;
      MRReply_ToInteger(src, &tmp);
      dst->u.total_l += tmp;
      break;
    }
    case InfoField_EmitDouble:
      return;
    case InfoField_DoubleSum: {
      double d;
      MRReply_ToDouble(src, &d);
      dst->u.total_d += d;
      break;
    }
    case InfoField_DoubleAverage: {
      dst->u.avg.count++;
      double d;
      MRReply_ToDouble(src, &d);
      dst->u.avg.sum += d;
      break;
    }
    case InfoField_Max: {
      long long newVal;
      MRReply_ToInteger(src, &newVal);
      if (dst->u.total_l < newVal) {
        dst->u.total_l = newVal;
      }
      break;
    }
  }
  dst->isSet = 1;
}

static const char *fieldSchemaType(const MRReply *indexSchema, size_t fieldIndex) {
  if (!indexSchema || fieldIndex >= MRReply_Length(indexSchema)) {
    return NULL;
  }
  const MRReply *schema = MRReply_ArrayElement(indexSchema, fieldIndex);
  // RESP2 schema entries can end with bare flags, so preserve their array format.
  for (size_t i = 0; i + 1 < MRReply_Length(schema); i += 2) {
    if (MRReply_StringEquals(MRReply_ArrayElement(schema, i), "type", false)) {
      return MRReply_String(MRReply_ArrayElement(schema, i + 1), NULL);
    }
  }
  return NULL;
}

// Extract an array of FieldSpecInfo from MRReply
void handleFieldStatistics(InfoFields *fields, MRReply *src, QueryError *error) {
  // Input validations
  RS_ASSERT(src && fields);
  RS_ASSERT(MRReply_Type(src) == MR_REPLY_ARRAY);

  size_t len = MRReply_Length(src);
  if (!fields->fieldSpecInfo_arr) {
    // Lazy initialization
    fields->fieldSpecInfo_arr = array_newlen(AggregatedFieldSpecInfo, len);
    for (size_t i = 0; i < len; i++) {
      fields->fieldSpecInfo_arr[i] = AggregatedFieldSpecInfo_Init();
    }
  }

  // Something went wrong (number of fields mismatch)
  if (array_len(fields->fieldSpecInfo_arr) != len) {
    QueryError_SetError(error, QUERY_ERROR_CODE_BAD_VAL, INCONSISTENT_INDEX_STATE);
    return;
  }

  for (size_t i = 0; i < len; i++) {
    MRReply *serializedFieldSpecInfo = MRReply_ArrayElement(src, i);
    AggregatedFieldSpecInfo fieldSpecInfo = AggregatedFieldSpecInfo_Deserialize(serializedFieldSpecInfo);
    const char *type = fieldSchemaType(fields->indexSchema, i);
    if (type && strcmp(type, "VECTOR") == 0) {
      FieldSpecStats_DeserializeVectorMetrics(&fieldSpecInfo.stats, serializedFieldSpecInfo);
    } else if (type && strcmp(type, "SPARSEVECTOR") == 0) {
      FieldSpecStats_DeserializeSparseVectorMetrics(&fieldSpecInfo.stats, serializedFieldSpecInfo);
    }
    AggregatedFieldSpecInfo_Combine(&fields->fieldSpecInfo_arr[i], &fieldSpecInfo);
    AggregatedFieldSpecInfo_Clear(&fieldSpecInfo); // Free Resources
  }
}

static void handleIndexError(InfoFields *fields, MRReply *src) {
  // Check if indexError is initialized
  if (!IndexError_LastError(&fields->indexError)) {
    fields->indexError = IndexError_Init();
  }
  IndexError indexError = IndexError_Deserialize(src, INDEX_ERROR_WITH_OOM_STATUS);
  IndexError_Combine(&fields->indexError, &indexError);
  IndexError_Clear(indexError); // Free Resources
}

struct InfoFieldTypeAndValue {
  InfoValue *value;
  InfoFieldType type;
};

static struct InfoFieldTypeAndValue findInfoTypeAndValue(InfoValue *values, InfoFieldSpec *specs, size_t numFields, const char *name) {
  struct InfoFieldTypeAndValue result = {.value = NULL, .type = InfoField_WholeSum};
  for (size_t ii = 0; ii < numFields; ++ii) {
    if (!strcmp(specs[ii].name, name)) {
      result.value = values + ii;
      result.type = specs[ii].type;
      return result;
    }
  }
  return result;
}

// Recompute the average cycle time based on total cycles and total ms run
static void recomputeAverageCycleTimeMs(InfoValue* gcValues, InfoFieldSpec* gcSpecs, size_t numFields) {
  struct InfoFieldTypeAndValue avg_cycle_time_ms = findInfoTypeAndValue(gcValues, gcSpecs, numFields, "average_cycle_time_ms");
  if (!avg_cycle_time_ms.value) {
    return;
  }
  avg_cycle_time_ms.value->isSet = 0;

  struct InfoFieldTypeAndValue total_cycles = findInfoTypeAndValue(gcValues, gcSpecs, numFields, "total_cycles");
  struct InfoFieldTypeAndValue total_ms = findInfoTypeAndValue(gcValues, gcSpecs, numFields, "total_ms_run");
  if (total_cycles.value && total_ms.value && avg_cycle_time_ms.type == InfoField_DoubleAverage) {
    avg_cycle_time_ms.value->u.avg.count = total_cycles.value->u.total_l;
    avg_cycle_time_ms.value->u.avg.sum = total_ms.value->u.total_l;
    avg_cycle_time_ms.value->isSet = 1;
  }
}

// Handle fields which aren't InfoValue types
static void handleSpecialField(InfoFields *fields, const char *name, MRReply *value, QueryError *error) {
  if (!strcmp(name, "index_name")) {
    if (fields->indexName) {
      return;
    }
    fields->indexName = MRReply_String(value, &fields->indexNameLen);
  } else if (!strcmp(name, "attributes")) {
    if (!fields->indexSchema) {
      fields->indexSchema = value;
    }
  } else if (!strcmp(name, "index_definition")) {
    if (!fields->indexDef) {
      fields->indexDef = value;
    }
  } else if (!strcmp(name, "index_options")) {
    if (!fields->indexOptions) {
      fields->indexOptions = value;
    }
  } else if (!strcmp(name, "stopwords_list")) {
    if (!fields->stopWordList) {
      fields->stopWordList = value;
    }
  } else if (!strcmp(name, "column_families")) {
    if (MRReply_Type(value) == MR_REPLY_ARRAY || MRReply_Type(value) == MR_REPLY_MAP) {
      for (size_t i = 0; i + 1 < MRReply_Length(value); i += 2) {
        const char *group = MRReply_String(MRReply_ArrayElement(value, i), NULL);
        if (group && !strcmp(group, "doc_table")) {
          processKvArray(fields, MRReply_ArrayElement(value, i + 1), fields->docTable,
                         docTableSpecs, ARRAY_SIZE(docTableSpecs), 1, error);
        } else if (group && !strcmp(group, "text")) {
          processKvArray(fields, MRReply_ArrayElement(value, i + 1), fields->textResources,
                         textResourceSpecs, ARRAY_SIZE(textResourceSpecs), 1, error);
        } else if (group && !strcmp(group, "tag")) {
          processKvArray(fields, MRReply_ArrayElement(value, i + 1), fields->tagResources,
                         tagResourceSpecs, ARRAY_SIZE(tagResourceSpecs), 1, error);
        } else if (group && !strcmp(group, "missing")) {
          processKvArray(fields, MRReply_ArrayElement(value, i + 1), fields->missingResources,
                         missingResourceSpecs, ARRAY_SIZE(missingResourceSpecs), 1, error);
        } else if (group && !strcmp(group, "geo")) {
          processKvArray(fields, MRReply_ArrayElement(value, i + 1), fields->geoResources,
                         storageResourceSpecs, ARRAY_SIZE(storageResourceSpecs), 1, error);
        } else if (group && !strcmp(group, "numeric")) {
          processKvArray(fields, MRReply_ArrayElement(value, i + 1), fields->numericResources,
                         storageResourceSpecs, ARRAY_SIZE(storageResourceSpecs), 1, error);
        } else if (group && !strcmp(group, "vector")) {
          processKvArray(fields, MRReply_ArrayElement(value, i + 1), fields->vectorResources,
                         vectorResourceSpecs, ARRAY_SIZE(vectorResourceSpecs), 1, error);
        }
      }
    }
  } else if (!strcmp(name, "gc_stats")) {
    processKvArray(fields, value, fields->gcValues, gcSpecs, NUM_GC_FIELDS_SPEC, 1, error);
    recomputeAverageCycleTimeMs(fields->gcValues, gcSpecs, NUM_GC_FIELDS_SPEC);
  } else if (!strcmp(name, "cursor_stats")) {
    processKvArray(fields, value, fields->cursorValues, cursorSpecs, NUM_CURSOR_FIELDS_SPEC, 1, error);
  } else if (!strcmp(name, "dialect_stats")) {
    processKvArray(fields, value, fields->dialectValues, dialectSpecs, NUM_DIALECT_FIELDS_SPEC, 1, error);
  } else if (!strcmp(name, "field statistics")) {
    handleFieldStatistics(fields, value, error);
  } else if (!strcmp(name, IndexError_ObjectName)) {
    handleIndexError(fields, value);
  }
}

static void processKvArray(InfoFields *fields, MRReply *array, InfoValue *dsts, InfoFieldSpec *specs,
                           size_t numFields, int onlyScalarValues, QueryError *error) {
  if (MRReply_Type(array) != MR_REPLY_ARRAY && MRReply_Type(array) != MR_REPLY_MAP) {
    return;
  }
  size_t numElems = MRReply_Length(array);
  if (numElems % 2 != 0) {
    return;
  }

  for (size_t ii = 0; ii < numElems; ii += 2) {
    // @@ MapElementByIndex
    MRReply *value = MRReply_ArrayElement(array, ii + 1);
    const char *s = MRReply_String(MRReply_ArrayElement(array, ii), NULL);
    struct InfoFieldTypeAndValue field = findInfoTypeAndValue(dsts, specs, numFields, s);
    if (field.value) {
      convertField(field.value, value, field.type);
    } else if (!onlyScalarValues) {
      handleSpecialField(fields, s, value, error);
      if (QueryError_HasError(error)) {
        break;
      }
    }
  }
}

static void cleanInfoReply(InfoFields *fields) {
  if (fields->fieldSpecInfo_arr) {
    // Clear the info fields
    for (size_t i = 0; i < array_len(fields->fieldSpecInfo_arr); i++) {
      AggregatedFieldSpecInfo_Clear(&fields->fieldSpecInfo_arr[i]);
    }
    array_free(fields->fieldSpecInfo_arr);
    fields->fieldSpecInfo_arr = NULL;
  }
  IndexError_Clear(fields->indexError);
}

static void replyKvArray(RedisModule_Reply *reply, InfoFields *fields, InfoValue *values,
                           InfoFieldSpec *specs, size_t numSpecs) {
  for (size_t ii = 0; ii < numSpecs; ++ii) {
    InfoValue *source = values + ii;
    if (!source->isSet) {
      continue;
    }

    const char *key = specs[ii].name;

    int type = specs[ii].type;
    if (type == InfoField_WholeSum || type == InfoField_Max) {
      RedisModule_ReplyKV_LongLong(reply, key, source->u.total_l);
    } else if (type == InfoField_DoubleSum || type == InfoField_EmitDouble) {
      RedisModule_ReplyKV_Double(reply, key, source->u.total_d);
    } else if (type == InfoField_DoubleAverage) {
      if (source->u.avg.count) {
        RedisModule_ReplyKV_Double(reply, key, source->u.avg.sum / source->u.avg.count);
      } else {
        RedisModule_ReplyKV_Double(reply, key, 0);
      }
    } else {
      RedisModule_ReplyKV_Null(reply, key);
    }
  }
}

static void computeIndexAverages(InfoFields *fields) {
  InfoValue *values = fields->toplevelValues;
  const InfoValue *docs =
      findInfoTypeAndValue(values, toplevelSpecs_g, NUM_FIELDS_SPEC, "num_docs").value;
  const InfoValue *records =
      findInfoTypeAndValue(values, toplevelSpecs_g, NUM_FIELDS_SPEC, "num_records").value;
  const InfoValue *size =
      findInfoTypeAndValue(values, toplevelSpecs_g, NUM_FIELDS_SPEC, "inverted_sz_mb").value;

  if (records && docs && records->isSet && docs->isSet) {
    double average = docs->u.total_l ? (double)records->u.total_l / docs->u.total_l : NAN;
    InfoValue *value = findInfoTypeAndValue(values, toplevelSpecs_g, NUM_FIELDS_SPEC,
                                           "records_per_doc_avg").value;
    *value = (InfoValue){.isSet = 1, .u.total_d = average};
  }
  if (size && records && size->isSet && records->isSet) {
    double average = records->u.total_l ? MB_TO_BYTES(size->u.total_d / records->u.total_l) : NAN;
    InfoValue *value = findInfoTypeAndValue(values, toplevelSpecs_g, NUM_FIELDS_SPEC,
                                           "bytes_per_record_avg").value;
    *value = (InfoValue){.isSet = 1, .u.total_d = average};
  }
}

static void generateFieldsReply(InfoFields *fields, RedisModule_Reply *reply, bool obfuscate) {
  RedisModule_Reply_Map(reply);

  // Respond with the name, schema, and options
  if (fields->indexName) {
    REPLY_KVSTR_SAFE("index_name", fields->indexName);
  }

  if (fields->indexOptions) {
    RedisModule_ReplyKV_MRReply(reply, "index_options", fields->indexOptions);
  }

  if (fields->indexDef) {
    RedisModule_ReplyKV_MRReply(reply, "index_definition", fields->indexDef);
  }

  if (fields->indexSchema) {
    RedisModule_ReplyKV_MRReply(reply, "attributes", fields->indexSchema);
  }

  RedisModule_ReplyKV_Map(reply, "gc_stats");
  replyKvArray(reply, fields, fields->gcValues, gcSpecs, NUM_GC_FIELDS_SPEC);
  RedisModule_Reply_MapEnd(reply);

  RedisModule_ReplyKV_Map(reply, "cursor_stats");
  replyKvArray(reply, fields, fields->cursorValues, cursorSpecs, NUM_CURSOR_FIELDS_SPEC);
  RedisModule_Reply_MapEnd(reply);

  if (fields->stopWordList) {
    RedisModule_ReplyKV_MRReply(reply, "stopwords_list", fields->stopWordList);
  }

  RedisModule_ReplyKV_Map(reply, "dialect_stats");
  replyKvArray(reply, fields, fields->dialectValues, dialectSpecs, NUM_DIALECT_FIELDS_SPEC);
  RedisModule_Reply_MapEnd(reply);

  computeIndexAverages(fields);
  replyKvArray(reply, fields, fields->toplevelValues, toplevelSpecs_g, NUM_FIELDS_SPEC);

  // Global index error stats
  RedisModule_Reply_SimpleString(reply, IndexError_ObjectName);
  IndexError_Reply(&fields->indexError, reply, 0, obfuscate, INDEX_ERROR_WITH_OOM_STATUS);

  if (fields->fieldSpecInfo_arr) {
    RedisModule_ReplyKV_Array(reply, "field statistics"); //Field statistics
    for (size_t i = 0; i < array_len(fields->fieldSpecInfo_arr); ++i) {
      AggregatedFieldSpecInfo_Reply(&fields->fieldSpecInfo_arr[i], reply, 0, obfuscate);
    }
    RedisModule_Reply_ArrayEnd(reply); // >Field statistics
  }

  if (fields->textResources[0].isSet || fields->docTable[0].isSet ||
      fields->missingResources[0].isSet || fields->tagResources[0].isSet ||
      fields->numericResources[0].isSet || fields->geoResources[0].isSet ||
      fields->vectorResources[0].isSet) {
    RedisModule_ReplyKV_Map(reply, "column_families");
    if (fields->textResources[0].isSet) {
      RedisModule_ReplyKV_Map(reply, "text");
      replyKvArray(reply, fields, fields->textResources, textResourceSpecs,
                   ARRAY_SIZE(textResourceSpecs));
      RedisModule_Reply_MapEnd(reply);
    }
    if (fields->docTable[0].isSet) {
      RedisModule_ReplyKV_Map(reply, "doc_table");
      replyKvArray(reply, fields, fields->docTable, docTableSpecs, ARRAY_SIZE(docTableSpecs));
      RedisModule_Reply_MapEnd(reply);
    }
    if (fields->missingResources[0].isSet) {
      RedisModule_ReplyKV_Map(reply, "missing");
      replyKvArray(reply, fields, fields->missingResources, missingResourceSpecs,
                   ARRAY_SIZE(missingResourceSpecs));
      RedisModule_Reply_MapEnd(reply);
    }
    if (fields->tagResources[0].isSet) {
      RedisModule_ReplyKV_Map(reply, "tag");
      replyKvArray(reply, fields, fields->tagResources, tagResourceSpecs,
                   ARRAY_SIZE(tagResourceSpecs));
      RedisModule_Reply_MapEnd(reply);
    }
    if (fields->numericResources[0].isSet) {
      RedisModule_ReplyKV_Map(reply, "numeric");
      replyKvArray(reply, fields, fields->numericResources, storageResourceSpecs,
                   ARRAY_SIZE(storageResourceSpecs));
      RedisModule_Reply_MapEnd(reply);
    }
    if (fields->geoResources[0].isSet) {
      RedisModule_ReplyKV_Map(reply, "geo");
      replyKvArray(reply, fields, fields->geoResources, storageResourceSpecs,
                   ARRAY_SIZE(storageResourceSpecs));
      RedisModule_Reply_MapEnd(reply);
    }
    if (fields->vectorResources[0].isSet) {
      RedisModule_ReplyKV_Map(reply, "vector");
      replyKvArray(reply, fields, fields->vectorResources, vectorResourceSpecs,
                   ARRAY_SIZE(vectorResourceSpecs));
      RedisModule_Reply_MapEnd(reply);
    }
    RedisModule_Reply_MapEnd(reply);
  }

  RedisModule_Reply_MapEnd(reply);
}

int InfoReplyReducer(struct MRCtx *mc, int count, MRReply **replies) {
  // Summarize all aggregate replies
  InfoFields fields = { .indexError = IndexError_Init() };
  MRReply *firstError = NULL;
  RedisModuleCtx *ctx = MRCtx_GetRedisCtx(mc);

  if (count == 0) {
    return RedisModule_ReplyWithError(ctx, QueryError_Strerror(QUERY_ERROR_CODE_CLUSTER_NO_RESPONSES));
  }

  RedisModule_Reply _reply = RedisModule_NewReply(ctx), *reply = &_reply;
  QueryError error = QueryError_Default();

  for (size_t ii = 0; ii < count && !firstError; ++ii) {
    int type = MRReply_Type(replies[ii]);
    if (type == MR_REPLY_ERROR) {
      firstError = replies[ii];
      continue;
    }

    if (type != MR_REPLY_ARRAY && type != MR_REPLY_MAP) {
      continue;  // Ooops!
    }

    size_t numElems = MRReply_Length(replies[ii]);
    RS_ASSERT(numElems % 2 == 0);
    processKvArray(&fields, replies[ii], fields.toplevelValues, toplevelSpecs_g, NUM_FIELDS_SPEC, 0, &error);
    if (QueryError_HasError(&error)) {
      break;
    }
  }

  // Now we've received all the replies.
  if (firstError) {
    // Reply with error
    MR_ReplyWithMRReply(reply, firstError);
  } else if (QueryError_HasError(&error)) {
    // Reply with error
    RedisModule_Reply_Error(reply, QueryError_GetUserError(&error));
  } else {
    generateFieldsReply(&fields, reply, false);
  }

  QueryError_ClearError(&error);
  cleanInfoReply(&fields);
  RedisModule_EndReply(reply);
  return REDISMODULE_OK;
}
