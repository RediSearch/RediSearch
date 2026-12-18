/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use build_utils::{repository_root, rerun_if_c_changes};

/// One C header bindgen consumes, plus the FFI symbols Rust code reaches
/// for from that file. The build script verifies at startup that every
/// listed symbol appears in the file at `path` — typos and upstream renames
/// fail the build with a clear error instead of leaking into bindings.
struct HeaderAllowlist {
    /// Repository-relative path, e.g. `src/buffer/buffer.h`.
    path: &'static str,
    fns: &'static [&'static str],
    types: &'static [&'static str],
    vars: &'static [&'static str],
}

/// Bindgen inputs. Each entry both feeds clang and constrains which symbols
/// bindgen emits. Sorted alphabetically by `path` for easy scanning.
const HEADERS: &[HeaderAllowlist] = &[
    HeaderAllowlist {
        path: "deps/cndict/cndict_data.h",
        fns: &["ChineseDictConfigure"],
        types: &[],
        vars: &[
            "ChineseDict",
            "ChineseDictCompressedLength",
            "ChineseDictFullLength",
        ],
    },
    HeaderAllowlist {
        path: "deps/friso/friso.h",
        fns: &[
            "friso_dic_new",
            "friso_dic_free",
            "friso_dic_add_with_fre",
            "friso_dic_get",
            "friso_all_dic_size",
            "friso_new",
            "friso_free",
            "friso_new_config",
            "friso_init_from_ifile",
            "friso_new_task",
            "friso_free_task",
            "friso_set_text",
        ],
        types: &["friso_dic_t"],
        vars: &["__FRISO_LEXICON_LENGTH__"],
    },
    HeaderAllowlist {
        path: "deps/friso/friso_API.h",
        fns: &["new_array_list_with_opacity", "array_list_add"],
        types: &[],
        vars: &[],
    },
    // The C reference implementation for the Chinese tokenizer benchmark.
    HeaderAllowlist {
        path: "src/tokenize_cn.h",
        fns: &["NewChineseTokenizer"],
        types: &[],
        vars: &[],
    },
    // `c_entrypoint/tokenize_ffi`: pools of reusable tokenizers.
    HeaderAllowlist {
        path: "src/util/mempool/mempool.h",
        fns: &["mempool_get", "mempool_release", "mempool_test_set_global"],
        types: &["mempool_t", "mempool_options"],
        vars: &[],
    },
    // `c_wrappers/vecsim`: query replies and their iterators.
    HeaderAllowlist {
        path: "src/vecsim/query_results.h",
        fns: &[
            "VecSimBatchIterator_Free",
            "VecSimBatchIterator_HasNext",
            "VecSimBatchIterator_Next",
            "VecSimQueryReply_Free",
            "VecSimQueryReply_GetCode",
            "VecSimQueryReply_GetIterator",
            "VecSimQueryReply_IteratorFree",
            "VecSimQueryReply_IteratorNext",
            "VecSimQueryReply_Len",
            "VecSimQueryResult_GetId",
            "VecSimQueryResult_GetScore",
        ],
        types: &[
            "VecSimQueryReply",
            "VecSimQueryReply_Code",
            "VecSimQueryReply_Iterator",
            "VecSimQueryReply_Order",
        ],
        vars: &[],
    },
    // `c_wrappers/vecsim`: index handle + adhoc-BF / batch-iterator entry points.
    HeaderAllowlist {
        path: "src/vecsim/vec_sim.h",
        fns: &[
            "VecSimBatchIterator_New",
            "VecSimIndex_AddVector",
            "VecSimIndex_AdhocBfCtx_Free",
            "VecSimIndex_AdhocBfCtx_GetDistanceFrom",
            "VecSimIndex_AdhocBfCtx_GetExactDistances",
            "VecSimIndex_AdhocBfCtx_New",
            "VecSimIndex_BasicInfo",
            "VecSimIndex_Free",
            "VecSimIndex_GetDistanceFrom_Unsafe",
            "VecSimIndex_IndexSize",
            "VecSimIndex_New",
            "VecSimIndex_PreferAdHocSearchOverBatch",
            "VecSimIndex_RangeQuery",
            "VecSimIndex_TopKQuery",
            "VecSimParams_GetQueryBlobSize",
            "VecSimTieredIndex_AcquireSharedLocks",
            "VecSimTieredIndex_ReleaseSharedLocks",
            "VecSim_Normalize",
        ],
        types: &["VecSimBatchIterator", "VecSimIndex"],
        vars: &[],
    },
    // RSE: `ThrottleCB` and `VecSimParamsDisk` are consumed by the disk
    // vector-index API exposed through `src/search_disk_api.h` / `src/search_disk_types.h`.
    HeaderAllowlist {
        path: "src/vecsim/vec_sim_common.h",
        fns: &[],
        types: &[
            "ThrottleCB",
            "VecSimIndexBasicInfo",
            "VecSimParamsDisk",
            "VecSimQueryParams",
        ],
        vars: &[],
    },
    HeaderAllowlist {
        path: "deps/hiredis/sds.h",
        fns: &["sdscatlen", "sdsnewlen", "sdsfree"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "deps/phonetics/double_metaphone.h",
        fns: &["DoubleMetaphone", "DoubleMetaphone_Free"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "deps/rmutil/args.h",
        fns: &[
            "AC_GetStringNC",
            "AC_GetString",
            "AC_GetDouble",
            "AC_Advance",
        ],
        types: &["ArgsCursor", "ACType", "ACStatus"],
        vars: &["AC_F_NOADVANCE"],
    },
    HeaderAllowlist {
        path: "deps/snowball/include/libstemmer.h",
        fns: &[
            "sb_stemmer_new",
            "sb_stemmer_delete",
            "sb_stemmer_stem",
            "sb_stemmer_length",
        ],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/aggregate/aggregate.h",
        fns: &[],
        types: &[
            // Disk async loader checks QEXEC_S_HAS_LOAD to decide whether to
            // set the LOAD flag on a new pipeline.
            "QEStateFlags",
        ],
        vars: &["QEXEC_S_HAS_LOAD"],
    },
    HeaderAllowlist {
        path: "src/aggregate/reducer.h",
        fns: &[],
        types: &["Reducer", "ReducerOptions"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/buffer/buffer.h",
        fns: &["Buffer_Free", "Buffer_Grow"],
        types: &["BufferReader", "BufferWriter"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/config.h",
        fns: &[],
        types: &[],
        vars: &["RM_SCAN_KEY_API_FIX", "RSGlobalConfig"],
    },
    HeaderAllowlist {
        path: "src/doc_id_meta.h",
        fns: &["DocIdMeta_Get"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/doc_table.h",
        fns: &[
            "DMD_Free",
            "DocTable_AddPendingDeletion",
            "DocTable_BuildKeyMapBatch",
            "DocTable_DeleteById",
            "DocTable_Exists",
            "DocTable_ForEachLiveId",
            "DocTable_Free",
            "DocTable_IsVisible",
            "DocTable_KeyEquals",
            "DocTable_Put",
            "DocTable_StartKeyMap",
            "NewDocTable",
        ],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/gc/index_gc.h",
        fns: &[],
        types: &["IndexGC"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/forward_index.h",
        fns: &["InvertedIndex_WriteForwardIndexEntry"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/geometry/geometry_api.h",
        fns: &["GeometryApi_Get"],
        types: &["GeometryApi"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/geometry_index.h",
        fns: &["OpenGeometryIndex"],
        types: &["GeometryQuery"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/indexes.h",
        fns: &[
            "Indexes_Init",
            "Indexes_RemoveSpecFromGlobals",
            "Spec_AddToDict",
        ],
        types: &[],
        vars: &["specDict_g", "specIdDict_g"],
    },
    HeaderAllowlist {
        path: "src/info/index_error.h",
        fns: &["IndexError_GlobalCleanup"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/iterators/vector_top_k.h",
        fns: &[
            "RS_VecSimCheckMemory",
            "RS_VecSimCheckMemoryEvery",
            "RS_VecSimCheckTimeout",
        ],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/iterators/iterator_api.h",
        fns: &[],
        types: &["QueryIterator"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/json.h",
        fns: &["JSON_GetJsonFromHandle"],
        types: &[],
        vars: &["RedisJSONAPI_MIN_API_VER", "japi", "japi_ver"],
    },
    HeaderAllowlist {
        path: "src/obfuscation/hidden.h",
        fns: &[
            "HiddenString_CompareC",
            "HiddenString_Free",
            "HiddenString_GetUnsafe",
            "NewHiddenString",
        ],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/obfuscation/obfuscation_api.h",
        fns: &["Obfuscate_Number", "Obfuscate_Text"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/query.h",
        fns: &["QueryIterator_IsBlockedClientTimedOut"],
        types: &["QueryAST"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/query_ctx.h",
        fns: &[],
        types: &["QueryEvalCtx"],
        vars: &[],
    },
    // Iterator and query-evaluation tests fake memory pressure and trigger a memory stop.
    HeaderAllowlist {
        path: "src/query_memory.h",
        fns: &[
            "QueryMemory_GetCheckpointCalls",
            "QueryMemory_ResetFakePressure",
            "QueryMemory_SetForcedRatio",
            "QueryMemory_SetPressureAtCall",
        ],
        types: &[],
        vars: &["QUERY_MEMORY_RATIO_READ_INTERVAL"],
    },
    HeaderAllowlist {
        path: "src/query_node.h",
        fns: &[],
        types: &[
            "QueryFuzzyNode",
            "QueryGeofilterNode",
            "QueryGeometryNode",
            "QueryIdFilterNode",
            "QueryMissingNode",
            "QueryNullNode",
            "QueryNumericNode",
            "QueryPhraseNode",
            "QueryPrefixNode",
            "QuerySparseVectorNode",
            "QueryTagNode",
            "QueryTokenNode",
            "QueryVectorNode",
            "QueryVerbatimNode",
            "RSQueryNode",
        ],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/query_optimizer.h",
        fns: &[],
        types: &["QOptimizer"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/redis_index.h",
        fns: &["Redis_OpenInvertedIndex", "Redis_OpenReaderIndex"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/redisearch.h",
        fns: &[],
        types: &["RSToken"],
        vars: &["BAD_POINTER_ADDR"],
    },
    HeaderAllowlist {
        path: "src/extension.h",
        fns: &[
            "Extension_Load",
            "Extensions_Free",
            "Extensions_GetScoringFunction",
            "Extensions_Init",
        ],
        types: &["ExtScoringFunctionCtx"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/ext/default.h",
        fns: &["DefaultExtensionInit"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/doc_id_meta.h",
        fns: &["DocIdMeta_Get"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/result_processor.h",
        fns: &["RPProfile_IncrementCount", "RPQueryIterator_New"],
        types: &["RPStatus"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/rlookup_load_document.h",
        fns: &["sdslen_rust"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/rules.h",
        fns: &["SchemaPrefixes_Free"],
        types: &[],
        vars: &["SchemaPrefixes_g"],
    },
    HeaderAllowlist {
        path: "src/score_explain.h",
        fns: &["SEDestroy"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/search_ctx.h",
        fns: &["NewSearchCtxC", "SearchCtx_Free"],
        types: &[],
        vars: &["APIVERSION_RETURN_MULTI_CMP_FIRST"],
    },
    HeaderAllowlist {
        path: "src/search_disk.h",
        fns: &[
            "SearchDisk_GetMaxDocId",
            "SearchDisk_GetMaxDocScore",
            "SearchDisk_DocIdDeleted",
        ],
        types: &[],
        vars: &[],
    },
    // RSE: the disk API passes DocIdMeta's "length unknown" marker through to the Rust side.
    HeaderAllowlist {
        path: "src/doc_id_meta.h",
        fns: &[],
        types: &[],
        vars: &["DOCID_META_DOCLEN_UNKNOWN"],
    },
    // RSE: the disk API vtable structs live in this header and are consumed by
    // `redisearch_disk` to bridge from C into the Rust storage layer. None of
    // these symbols are referenced by RediSearch itself.
    HeaderAllowlist {
        path: "src/search_disk_api.h",
        fns: &[],
        types: &[
            "BasicDiskAPI",
            "DocTableDiskAPI",
            "IndexDiskAPI",
            "SlotMigrationAPI",
            "MetricsDiskAPI",
            "RedisSearchDiskAPI",
            "VectorDiskAPI",
        ],
        vars: &[],
    },
    // RSE: handles, callbacks and plain structs shared between the vtable and
    // its C callers, split out of `search_disk_api.h`. Consumed by
    // `redisearch_disk`.
    HeaderAllowlist {
        path: "src/search_disk_types.h",
        fns: &[],
        types: &[
            "AllocateDMDCallback",
            "AllocateKeyCallback",
            "AsyncPollResult",
            "AsyncReadResult",
            "AsyncReadFailure",
            "DiskReadFailureReason",
            // RETURN_STRICT GIL handshake context.
            "QueryRequest",
            "DiskGCRunResult",
            "IndexInfoTotals",
            "RedisSearchDisk",
            "RedisSearchDiskAsyncReadPool",
            "RedisSearchDiskRdbState",
            "RedisSearchDiskQueryView",
            "SearchDiskCompactionCallbacks",
            "SearchDiskWriteBatchHandle",
        ],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/search_options.h",
        fns: &[],
        types: &["RSSearchFlags"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/spec.h",
        fns: &[
            "IndexSpec_AcquireWriteLock",
            "IndexSpec_AddTerm",
            "IndexSpec_CreateField",
            "IndexSpec_DecrementNumTerms",
            "IndexSpec_DecrementTrieTermCount",
            "IndexSpec_GetFieldWithLength",
            "IndexSpec_GetStats",
            "IndexSpec_LockRead",
            "IndexSpec_ParseC",
            "IndexSpec_ReleaseWriteLock",
            "IndexSpec_Unlock",
            "IndexSpecCache_Decref",
            "IndexSpecRef_Promote",
            "IndexSpecRef_Release",
        ],
        types: &["CharBuf"],
        vars: &["invIdxDictType", "isCrdt", "missingFieldDictType"],
    },
    HeaderAllowlist {
        path: "src/suffix.h",
        fns: &[
            "Suffix_IterateContains",
            "Suffix_IterateWildcard",
            "addSuffixTrie",
            "addSuffixTrieMap",
            "deleteSuffixTrie",
            "suffixTrie_freeCallback",
        ],
        types: &["SuffixCtx", "SuffixType"],
        vars: &["SUFFIX_STARRED_ANCHOR_PENALTY"],
    },
    HeaderAllowlist {
        path: "src/util/hash/hash.h",
        fns: &["Sha1_ComputeValue", "Sha1_UpdateU64", "Sha1_UpdateBuffer"],
        types: &["Sha1Context"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/tag_index.h",
        fns: &[
            "NewTagIndex",
            "TagIndex_Commit",
            "TagIndex_DeleteTagSuffix",
            "TagIndex_DeleteTagValue",
            "TagIndex_Ensure",
            "TagIndex_Free",
            "TagIndex_GetSuffixMatches",
            "TagIndex_GetSuffixWildcardMatches",
            "TagIndex_HasSuffix",
            "TagIndex_Index",
            "TagIndex_OpenIndex",
            "TagIndex_OpenReader",
        ],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/redisearch_rs/headers/triemap_ffi.h",
        fns: &[
            "TrieMap_Iterate",
            "TrieMapIterator_Free",
            "TrieMapIterator_Next",
        ],
        types: &["TrieMapIterator"],
        vars: &["TRIEMAP_NOTFOUND"],
    },
    HeaderAllowlist {
        path: "src/trie/levenshtein.h",
        fns: &[],
        types: &["TrieMatchMode"],
        vars: &["MAX_LEV_DISTANCE"],
    },
    HeaderAllowlist {
        path: "src/trie/rune_util.h",
        fns: &[
            "runesToStr",
            "runesToStrInto",
            "strToLowerRunes",
            "strToRunes",
        ],
        types: &["rune"],
        vars: &["MAX_RUNE_STR_LEN", "RUNE_MAX_UTF8_LEN"],
    },
    HeaderAllowlist {
        path: "src/trie/trie.h",
        fns: &[
            "NewTrie",
            "Trie_DecrementNumDocs",
            "Trie_Delete",
            "Trie_GetNode",
            "Trie_InsertStringBuffer",
            "Trie_IterateAll",
            "Trie_IterateContains",
            "Trie_IterateFuzzy",
            "Trie_IterateWildcard",
            "Trie_VisitAfter",
            "TrieType_Free",
        ],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/trie/trie_node.h",
        fns: &["TrieIterator_Free", "TrieIterator_Next", "TrieNode_NumDocs"],
        types: &[
            "TrieIterator",
            "TrieRangeCallback",
            "TrieSuffixCallback",
            "TrieVisitCallback",
        ],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/trie/trie_node.h",
        fns: &[],
        types: &[],
        vars: &["TRIE_INITIAL_STRING_LEN", "TRIE_MAX_PREFIX"],
    },
    HeaderAllowlist {
        path: "src/util/arr/arr.h",
        fns: &[
            "array_ensure_append_n_func",
            "array_free",
            "array_len_func",
            "array_new_sz",
        ],
        types: &["array_hdr_t"],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/util/dict/dict.h",
        fns: &[
            "dictIterator",
            "RS_dictAdd",
            "RS_dictAddRaw",
            "RS_dictCreate",
            "RS_dictDelete",
            "RS_dictFetchValue",
            "RS_dictGetIterator",
            "RS_dictGetSafeIterator",
            "RS_dictNext",
            "RS_dictRelease",
            "RS_dictReleaseIterator",
        ],
        types: &["dictType"],
        vars: &["DICT_OK", "dictTypeHeapHiddenStrings"],
    },
    HeaderAllowlist {
        path: "src/util/references.h",
        fns: &["StrongRef_Get"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/util/strconv.h",
        fns: &["nu_utf8_read_fn", "nu_utf8_write_fn", "unicode_tolower_fn"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/util/timeout.h",
        fns: &[],
        types: &[],
        vars: &["TIMEOUT_COUNTER_LIMIT"],
    },
    HeaderAllowlist {
        path: "src/vector_index.h",
        fns: &["NewVectorIterator", "VecSimSearchMode_ToString"],
        types: &[],
        vars: &[],
    },
    HeaderAllowlist {
        path: "src/wildcard/wildcard.h",
        fns: &["Wildcard_RemoveEscape", "Wildcard_MatchChar"],
        types: &[],
        vars: &[],
    },
    // `vector_score_source` passes the request-owned `QueryRequestLimits` directly to VecSim.
    HeaderAllowlist {
        path: "src/util/timeout.h",
        fns: &[],
        types: &["QueryRequestLimits"],
        vars: &[],
    },
    // Lets a Rust expansion observe a blocked-client cancellation, which publishes a
    // flag rather than a clock deadline and so is invisible to a deadline-driven walk.
    HeaderAllowlist {
        path: "src/query_request.h",
        fns: &[
            "QueryRequestLimits_IsBlockedClientTimedOut",
            "QueryRequestLimits_ShouldStopExact",
        ],
        types: &[],
        vars: &["QUERY_REQUEST_TIMEOUT_COUNTER_LIMIT"],
    },
    HeaderAllowlist {
        path: "src/query_memory.h",
        fns: &["QueryMemory_CheckpointExtern"],
        types: &[],
        vars: &[],
    },
    // `VecSimSearchMode` (+ `_ToString`) labels the top-k query strategy
    // chosen for `vector_top_k` hybrid iteration.
    HeaderAllowlist {
        path: "src/vector_index.h",
        fns: &["VecSimSearchMode_ToString"],
        types: &["VecSimSearchMode"],
        vars: &[],
    },
];

/// Generated headers (from `src/redisearch_rs/headers/`) that bindgen is allowed
/// to consume transitively. Every entry is an explicit decision: each new entry
/// re-introduces an edge from a bindgen-input C header to cheadergen output,
/// which means a malformed regeneration of that file will wedge the build.
/// Prefer adding a forward declaration in the C header instead — see e.g.
/// `src/redis_index.h` for `InvertedIndex` or `src/spec.h` for `QueryError`.
const PERMITTED_GENERATED_HEADERS: &[&str] = &[
    // Fundamental type aliases (t_docId, t_fieldIndex, t_fieldMask) used
    // across both C code and Rust-generated headers. Bindgen emits these
    // as `pub type t_docId = u64` etc.; user code should import the
    // canonical names (`DocId`, `FieldIndex`, `FieldMask`) from `rqe_core`.
    "rqe_core.h",
    // `DocumentType` is used as a bitfield in `RSDocumentMetadata`
    // (src/redisearch.h) — the full enum definition is required.
    "document_rs.h",
    // `redisearch.h` exposes the offset iterator's callback layout to C callers.
    "offset_vector_ffi.h",
    // `FieldExpirationPredicate` is taken by value in TTL table function
    // signatures (src/ttl_table.h).
    "field.h",
    // `SparseMetric` is stored by value in `FieldSpec.sparseVecOpts`
    // (src/field_spec.h) — the full enum definition is required.
    "sparse_vector_index.h",
    // `src/forward_index.h` returns `AddRecordOutcome` by value.
    "inverted_index.h",
    // Required by `inverted_index.h`.
    "index_result_rs.h",
    // Carries `QueryError`'s actual struct body (kept separate from
    // `query_error_ffi.h` only because cheadergen emits the type and the
    // function surface in two files).
    "query_error.h",
    // `Document` and `RSSearchOptions` embed the language enum by value.
    "language.h",
    // `src/redisearch.h` and `src/tokenize.h` include it for `Stemmer` and `STEM_PREFIX`.
    "stemmer.h",
    // `search_options.h` supplies the filter declarations to the v1 query parser.
    "numeric_filter_ffi.h",
    // `QEFlags` is included by `src/aggregate/aggregate.h`.
    "query_flags.h",
    // `QueryNodeType` is taken by value in `src/query_node.h`. `src/ext/default.h`
    // also includes it for the scorer- and expander-name macros
    // (`BM25_STD_SCORER_NAME`, `DEFAULT_EXPANDER_NAME`, ...), whose single source
    // of truth is the Rust `query_types` crate.
    "query_types.h",
    // `search_options.h` uses the generated GEO filter layouts.
    "geo_ffi.h",
    // `src/field_spec.h`, `src/info/index_error.h`, and `src/util/timeout.h`
    // contain `static inline` functions calling `QueryError_GetDisplayableError`
    // / `QueryError_SetCode` etc., so they need the function declarations.
    "query_error_ffi.h",
    // `QEFlags` and the `QEFlag_*` named constants are required by
    // `src/aggregate/aggregate.h`.
    "query_flags.h",
    // `QueryProcessingCtx` is embedded by value in `src/pipeline/pipeline.h`
    // and `src/aggregate/aggregate.h`. Brings `rs_wall_clock.h` into bindgen's
    // closure too, which is needed by `ffi::QueryProcessingCtx` (defined in
    // `ffi/src/lib.rs`).
    "result_processor_ffi.h",
    // `RSValueType` and friends are required by `src/aggregate/aggregate.h`.
    "value_ffi.h",
    // `enum IteratorType` is used by value in `src/iterators/iterator_api.h`.
    "rqe_iterator_type.h",
    // `IteratorsConfig` is embedded by value in `RSGlobalConfig` (src/config.h).
    "rqe_iterators.h",
    // `QueryIteratorTree` is referenced by `AREQ` (src/aggregate/aggregate.h)
    // and `QueryPipelineParams` (src/pipeline/pipeline.h).
    "query_eval.h",
    // `src/rlookup.h` has `static inline` accessors that dereference
    // `RLookupKey` / `RLookupIterator` fields, so the full struct bodies in
    // these three are required. (`rlookup_ffi.h` includes `search_result_rs.h`
    // which in turn includes `rlookup.h`.)
    "rlookup.h",
    "rlookup_ffi.h",
    "search_result_rs.h",
    // `RSSortingVector` (a typedef of `ThinVec_SharedValue__u64`) is embedded
    // by value in `RSDocumentMetadata` (src/redisearch.h).
    "sorting_vector.h",
    // `src/search_result.h` includes this for the `IndexResult_DeepCopy`
    // declaration used by the inline `SearchResult_TakeOwnedIndexResult`.
    "types_ffi.h",
    // TAG GC walks the C TagIndex values trie directly.
    "triemap_ffi.h",
    // The generated `tokenize.h` includes the stopword list declarations.
    "stopwords.h",
    // `forward_index.h` exposes Token to callers that build it by value.
    "tokenize.h",
    // `aggregate.h` includes `value_ffi.h`.
    "value_ffi.h",
    // The forward index includes the varint writer declarations.
    "varint_ffi.h",
    // `src/doc_table.h` calls `SlotRangeArray_ContainsSlot` from a static inline accessor.
    "slots_tracker_ffi.h",
];

/// Types defined in Rust (re-exported from their owning crate in
/// `ffi/src/lib.rs`). Blocklisted so bindgen doesn't emit a conflicting
/// opaque stub when it sees a forward reference.
const BLOCKLIST_TYPES: &[&str] = &[
    "IteratorType",
    "pthread_rwlock_t", // defined directly in `ffi/src/lib.rs`
    "QueryNodeType",
    "QASTValidationFlagsSet",
    "QueryNodeOptions",
    "QueryProcessingCtx", // defined directly in `ffi/src/lib.rs`
    "RedisModuleString",
    "RSQueryTerm",
    "RSTokenFlags",
];

/// cheadergen-produced headers whose types are provided from the owning
/// Rust crate via `pub use` in `ffi/src/lib.rs`, not from bindgen's output.
const BLOCKLIST_FILES: &[&str] = &[
    ".*/document_rs.h",
    ".*/numeric_range_tree.h",
    ".*/query_types.h",
    ".*/query_term.h",
    ".*/query_term_ffi.h",
    ".*/rqe_iterator_type.h",
    ".*/redismodule.h",
];

fn main() {
    let root =
        repository_root().expect("Could not find repository root for static library linking");
    let src = root.join("src");
    let deps = root.join("deps");
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());

    // On non-macOS platforms the default linker rejects undefined symbols.
    // Several symbols exposed by the C code aren't actually invoked from our
    // benchmarks; relax the check so we don't have to ship dummy definitions.
    if env::var("CARGO_CFG_TARGET_OS").unwrap() != "macos" {
        println!("cargo:rustc-link-arg=-Wl,--unresolved-symbols=ignore-in-object-files");
    }

    // Stage permitted generated headers into an OUT_DIR subdirectory and put
    // only that subdirectory on bindgen's clang include path. Generated
    // headers not on the allowlist are unreachable from bindgen, so a
    // malformed regeneration of an unlisted header cannot wedge the build.
    let permitted_dir = out_dir.join("permitted_generated_headers");
    fs::create_dir_all(&permitted_dir).expect("create permitted_generated_headers");
    let cheadergen_dir = src.join("redisearch_rs").join("headers");
    for hdr in PERMITTED_GENERATED_HEADERS {
        let src_path = cheadergen_dir.join(hdr);
        let dst_path = permitted_dir.join(hdr);
        fs::copy(&src_path, &dst_path).unwrap_or_else(|e| {
            panic!("copy {} -> {}: {e}", src_path.display(), dst_path.display())
        });
        println!("cargo:rerun-if-changed={}", src_path.display());
    }

    let includes = [
        src.clone(),
        deps.clone(),
        permitted_dir.clone(),
        src.join("inverted_index"),
        src.join("buffer"),
        src.join("ttl_table"),
        src.join("trie"),
        deps.join("rmalloc"),
    ];

    let mut bindings = bindgen::Builder::default();
    for entry in HEADERS {
        let abs = root.join(entry.path);
        verify_symbols(&abs, entry);
        bindings = bindings.header(abs.display().to_string());
        println!("cargo:rerun-if-changed={}", abs.display());

        for func in entry.fns {
            bindings = bindings.allowlist_function(func);
        }
        for ty in entry.types {
            bindings = bindings.allowlist_type(ty);
        }
        for var in entry.vars {
            bindings = bindings.allowlist_var(var);
        }
    }
    for include in &includes {
        bindings = bindings.clang_arg(format!("-I{}", include.display()));
        // Don't watch the staged copies under OUT_DIR: the build script writes
        // them itself, so their mtimes will always be post-date cargo's fingerprint
        // reference and would force a rebuild on every invocation. The source
        // generated headers are already watched above.
        if include != &permitted_dir {
            let _ = rerun_if_c_changes(include);
        }
    }
    // `_GNU_SOURCE` makes `<stdio.h>` declare `asprintf`/`vasprintf`, which
    // `deps/rmalloc/rmalloc.h` uses.
    bindings = bindings.clang_arg("-D_GNU_SOURCE");
    println!("cargo::rerun-if-env-changed=REDISJSON_LEGACY_API");
    let legacy_api = env::var("REDISJSON_LEGACY_API").unwrap_or_else(|_| "0".into());
    assert!(
        matches!(legacy_api.as_str(), "0" | "1"),
        "REDISJSON_LEGACY_API must be 0 or 1"
    );
    bindings = bindings.clang_arg(format!("-DREDISJSON_LEGACY_API={legacy_api}"));

    for ty in BLOCKLIST_TYPES {
        bindings = bindings.blocklist_type(ty);
    }
    for file in BLOCKLIST_FILES {
        bindings = bindings.blocklist_file(file);
    }

    bindings
        .generate()
        .expect("Unable to generate bindings")
        .write_to_file(out_dir.join("bindings.rs"))
        .expect("Couldn't write bindings!");
}

/// Verify that every symbol claimed in `entry` actually appears (as a
/// whole identifier) in the file at `abs`. Catches typos and upstream
/// renames at `cargo build` time.
fn verify_symbols(abs: &Path, entry: &HeaderAllowlist) {
    let content = fs::read_to_string(abs)
        .unwrap_or_else(|e| panic!("ffi build.rs: read {}: {e}", abs.display()));
    let check = |sym: &str, kind: &str| {
        if !contains_word(&content, sym) {
            panic!(
                "ffi build.rs: {kind} `{sym}` claimed to be in `{}` but not found",
                entry.path,
            );
        }
    };
    for f in entry.fns {
        check(f, "function");
    }
    for t in entry.types {
        check(t, "type");
    }
    for v in entry.vars {
        check(v, "variable");
    }
}

/// True when `sym` appears in `haystack` surrounded by non-identifier
/// characters (so `Buffer` doesn't match inside `BufferReader`).
fn contains_word(haystack: &str, sym: &str) -> bool {
    let bytes = haystack.as_bytes();
    let mut start = 0;
    while let Some(idx) = haystack[start..].find(sym) {
        let pos = start + idx;
        let end = pos + sym.len();
        let left_ok = pos == 0 || !is_ident_byte(bytes[pos - 1]);
        let right_ok = end == bytes.len() || !is_ident_byte(bytes[end]);
        if left_ok && right_ok {
            return true;
        }
        start = pos + 1;
    }
    false
}

const fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}
