/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! `redisearch_rs` is the entrypoint for all the modules, on the C side, who need to consume functionality
//! that's implemented in Rust.
//!
//! It exposes an FFI module for each workspace crate that must be consumed (directly) by the C code.

/// Registers the Redis module allocator as the global allocator for the application.
///
/// [`OverAligned`](over_aligned_alloc::OverAligned) serves the layouts the Redis
/// allocator cannot align on its own.
#[cfg(not(feature = "mock_allocator"))]
#[global_allocator]
static REDIS_MODULE_ALLOCATOR: over_aligned_alloc::OverAligned<redis_module::alloc::RedisAlloc> =
    over_aligned_alloc::OverAligned(redis_module::alloc::RedisAlloc);

pub use byte_offsets_ffi as byte_offsets;
pub use cndict_loader_ffi as cndict_loader;
pub use compound_field_index_ffi as compound_field_index;
pub use deleted_docs_ffi as deleted_docs;
pub use doc_key_map_ffi as doc_key_map;
pub use doc_pages_ffi as doc_pages;
pub use fnv_ffi as fnv;
pub use geo_ffi as geo;
pub use index_gc_ffi as index_gc;
pub use inverted_index_ffi as inverted_index;
pub use iterators_ffi as iterators;
pub use language_ffi as language;
pub use module_init_ffi as tracing_redismodule;
pub use numeric_filter_ffi as numeric_filter;
pub use numeric_range_tree_ffi as numeric_range_tree;
pub use offset_vector_ffi as offset_vector;
pub use phonetic_manager_ffi as phonetic_manager;
pub use quantile_ffi as quantile;
pub use query_error_ffi as query_error;
pub use query_eval_ffi as query_eval;
pub use query_term_ffi as query_term;
pub use reducers_ffi as reducers;
pub use result_processor_ffi as result_processor;
pub use rlookup_ffi as rlookup;
pub use search_result_ffi as search_result;
pub use slots_tracker_ffi as slots_tracker;
pub use sorting_vector_ffi as sorting_vector;
pub use sparse_vector_index_ffi as sparse_vector_index;
pub use spec_id_registry_ffi as spec_id_registry;
pub use spellcheck_dictionary_ffi as spellcheck_dictionary;
pub use stemmer_ffi as stemmer;
pub use stopwords_ffi as stopwords;
pub use string_utils_ffi as string_utils;
pub use term_dictionary_ffi as term_dictionary;
pub use term_suffix_index_ffi as term_suffix_index;
pub use tokenize_ffi as tokenize;
pub use toksep_ffi as toksep;
pub use trie_rdb_ffi as trie_rdb;
pub use triemap_ffi as triemap;
pub use ttl_table_ffi as ttl_table;
pub use types_ffi as types;
pub use value_ffi as value;
pub use varint_ffi as varint;
pub use yielded_values_ffi as yielded_values;

include!(concat!(env!("OUT_DIR"), "/link_guard.rs"));
