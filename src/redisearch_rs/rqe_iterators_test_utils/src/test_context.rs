/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Test context for creating search contexts with proper FFI setup.

use std::{
    alloc::{Layout, alloc_zeroed, dealloc},
    cell::OnceCell,
    ffi::CString,
    num::NonZeroUsize,
    ptr::{self, NonNull},
    sync::{
        Mutex, Once,
        atomic::{AtomicU64, Ordering},
    },
};

use dict::{Dict, MissingFieldDictType};
use ffi::{IndexFlags, IndexFlags_Index_WideSchema};
use hidden_string::HiddenString;
use inverted_index::opaque::InvertedIndex;
use rqe_core::{DocId, FieldMask};
use slots_tracker::{SlotRange, SlotRangeArray};

/// Global counter for generating unique index names across tests.
static INDEX_COUNTER: AtomicU64 = AtomicU64::new(0);

/// How the doc ids of the inverted index built by [`TestContext::tag_with_encoding`]
/// are encoded.
#[derive(Clone, Copy, Debug)]
pub enum DocIdEncoding {
    /// Variable-length deltas ([`DocIdsOnly`](inverted_index::doc_ids_only::DocIdsOnly)).
    Varint,
    /// Fixed-width ids ([`RawDocIdsOnly`](inverted_index::raw_doc_ids_only::RawDocIdsOnly)).
    Raw,
}

/// Mutex to serialize TestContext creation and cleanup.
///
/// The C code's global state is not thread-safe. When tests run in parallel with `cargo test`,
/// concurrent TestContext creation or cleanup can corrupt this global state, causing segfaults
/// or panics. This mutex ensures only one TestContext is created or destroyed at a time.
static CONTEXT_MUTEX: Mutex<()> = Mutex::new(());

/// Ensures global C state initialization happens exactly once.
static INIT_ONCE: Once = Once::new();

/// Generate a unique index name to avoid conflicts when tests run in parallel.
fn unique_index_name(prefix: &str) -> String {
    let id = INDEX_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}_{id}")
}
use field::FieldMaskOrIndex;
use index_result::RSIndexResult;
use numeric_range_tree::{NumericIndex, NumericRangeTree};
use query_error::QueryError;
use rqe_iterators::IteratorsConfig;
use ttl_table::FieldExpirations;

/// Wrapper around RedisModuleCtx ensuring its resources are properly cleaned up.
struct ModuleCtx {
    ctx: ptr::NonNull<redis_module::RedisModuleCtx>,
}

impl ModuleCtx {
    fn new() -> Self {
        // The ffi calls we call here relies on the Redis module API being initialized.
        redis_mock::init_redis_module_mock();

        let ctx = unsafe {
            let get_thread_safe_context = redis_module::RedisModule_GetThreadSafeContext
                .expect("RedisModule_GetThreadSafeContext not implemented");
            get_thread_safe_context(ptr::null_mut())
        };

        // Initialize global C state exactly once to avoid corruption when
        // multiple TestContexts are created across parallel tests.
        INIT_ONCE.call_once(|| unsafe {
            ffi::Indexes_Init(ctx);
        });

        Self {
            ctx: ptr::NonNull::new(ctx).expect("Failed to create ModuleCtx"),
        }
    }

    const fn as_ptr(&self) -> *mut redis_module::RedisModuleCtx {
        self.ctx.as_ptr()
    }
}

impl Drop for ModuleCtx {
    fn drop(&mut self) {
        unsafe {
            let free_thread_safe_context = redis_module::RedisModule_FreeThreadSafeContext
                .expect("RedisModule_FreeThreadSafeContext not implemented");
            free_thread_safe_context(self.ctx.as_ptr());
        }
    }
}

/// Search context created using ffi calls to be able to test revalidation.
pub struct TestContext {
    _ctx: ModuleCtx,
    pub sctx: ptr::NonNull<ffi::RedisSearchCtx>,
    pub spec: *mut ffi::IndexSpec,

    /// Owns the timeout installed into `sctx` by [`set_search_time`](Self::set_search_time).
    timeout: Option<Box<ffi::QueryRequestLimits>>,

    /// Lazily-allocated [`QueryEvalCtx`](ffi::QueryEvalCtx) (plus the backing
    /// structs its pointer fields require), created on the first
    /// [`qctx`](TestContext::qctx) call and freed on drop. Mirrors
    /// [`MockContext::qctx`](crate::MockContext::qctx).
    qctx: OnceCell<QctxAlloc>,

    inner: TestContextInner,
}

enum TestContextInner {
    Numeric {
        field_spec: ptr::NonNull<ffi::FieldSpec>,
        numeric_range_tree: ptr::NonNull<NumericRangeTree>,
    },
    Term {
        field_spec: ptr::NonNull<ffi::FieldSpec>,
        inverted_index: ptr::NonNull<ffi::InvertedIndex>,
    },
    Wildcard {
        inverted_index: ptr::NonNull<ffi::InvertedIndex>,
    },
    Missing {
        field_spec: ptr::NonNull<ffi::FieldSpec>,
        inverted_index: ptr::NonNull<ffi::InvertedIndex>,
    },
    Tag {
        field_spec: ptr::NonNull<ffi::FieldSpec>,
        tag_index: ptr::NonNull<ffi::TagIndex>,
        inverted_index: ptr::NonNull<ffi::InvertedIndex>,
    },
    Geometry {
        field_spec: ptr::NonNull<ffi::FieldSpec>,
    },
    /// A text field whose terms trie and per-term inverted indexes are populated
    /// for prefix/suffix/contains expansion tests. The inverted indexes live in
    /// the spec's keysDict and are freed with the spec.
    Prefix {
        field_spec: ptr::NonNull<ffi::FieldSpec>,
    },
}

/// Create a spec and search context from the given schema and index name.
fn create_spec_sctx(
    ctx: &ModuleCtx,
    schema: &str,
    index_name: &str,
) -> (*mut ffi::IndexSpec, ptr::NonNull<ffi::RedisSearchCtx>) {
    let args = schema
        .split(" ")
        .map(|s| CString::new(s).expect("Failed to create CString"))
        .collect::<Vec<_>>();
    let mut args_ptr = args.iter().map(|s| s.as_ptr()).collect::<Vec<_>>();

    let index_name = CString::new(index_name).unwrap();
    let mut query_error = QueryError::default();

    let spec_ref = unsafe {
        ffi::IndexSpec_ParseC(
            ctx.as_ptr(),
            index_name.as_ptr(),
            args_ptr.as_mut_ptr(),
            args_ptr.len() as i32,
            &mut query_error as *mut QueryError as _,
        )
    };
    assert!(query_error.is_ok());

    let spec = unsafe { ffi::StrongRef_Get(spec_ref) as *mut ffi::IndexSpec };
    let spec = ptr::NonNull::new(spec).expect("IndexSpec should not be null");

    // Add the spec to the global dictionary so it can be found by name
    unsafe {
        ffi::Spec_AddToDict(spec.as_ref().own_ref.rm);
    }

    // Create RedisSearchCtx
    let sctx = unsafe { ffi::NewSearchCtxC(ctx.as_ptr(), index_name.as_ptr(), false) };
    let sctx = ptr::NonNull::new(sctx).expect("RedisSearchCtx should not be null");

    (spec.as_ptr(), sctx)
}

impl TestContext {
    /// Returns a read guard for the spec.
    ///
    /// Returns `ManuallyDrop<IndexSpecReadGuard>` since tests don't use real locks
    /// and don't need/want the drop behavior.
    ///
    /// This is for test-only use. Tests don't use real locks, so this creates
    /// a guard without actually acquiring a lock. All safety requirements are
    /// upheld internally - the spec is valid and accessible without a lock in
    /// test contexts.
    pub fn spec_read(&self) -> std::mem::ManuallyDrop<index_spec::IndexSpecReadGuard<'_>> {
        // SAFETY: The underlying spec exists and is valid. In test contexts,
        // no lock is needed for safe access.
        unsafe { index_spec::IndexSpecReadGuard::from_locked(&*self.spec) }
    }

    /// Returns a write guard for the spec.
    ///
    /// Returns `ManuallyDrop<IndexSpecWriteGuard>` since tests don't use real locks
    /// and don't need/want the drop behavior.
    ///
    /// This is for test-only use for simulating spec mutations (e.g., garbage
    /// collection). Tests don't use real locks, so this creates a guard without
    /// actually acquiring a lock. All safety requirements are upheld internally.
    ///
    /// **Note:** While this provides mutable access to the spec, it's the test's
    /// responsibility to ensure this is used appropriately (e.g., not while other
    /// references are actively being used).
    pub fn spec_write(&self) -> std::mem::ManuallyDrop<index_spec::IndexSpecWriteGuard<'_>> {
        // SAFETY: The underlying spec exists and is valid. In test contexts,
        // no lock is needed. Caller guarantees exclusive access.
        unsafe { index_spec::IndexSpecWriteGuard::from_locked_mut(&mut *self.spec) }
    }

    /// Get a [`QueryEvalCtx`](ffi::QueryEvalCtx) wrapping this context's `sctx`.
    ///
    /// The `QueryEvalCtx` is lazily allocated on the first call and freed when
    /// the [`TestContext`] is dropped. Besides the real `sctx` and `docTable`,
    /// every pointer field that the `QueryEvalContext::new` safety contract
    /// requires to be non-null (`opts`, `status`, `yieldRequestsP`, `config`)
    /// is backed by a valid, owned allocation, so the returned context is sound
    /// to wrap even for evaluation paths that read those fields.
    pub fn qctx(&self) -> ptr::NonNull<ffi::QueryEvalCtx> {
        let alloc = self.qctx.get_or_init(|| {
            // SAFETY: every allocation below is zeroed (a valid bit pattern for
            // the C POD structs) or initialised from a valid Rust value, and is
            // non-null-checked. The resulting pointers are owned by the returned
            // `QctxAlloc` and released in its `Drop`.
            unsafe {
                let qctx =
                    alloc_zeroed(Layout::new::<ffi::QueryEvalCtx>()).cast::<ffi::QueryEvalCtx>();
                assert!(!qctx.is_null(), "allocation failed");

                // An all-zeros `RSSearchOptions` is a valid (default) value.
                let opts = alloc_zeroed(Layout::new::<ffi::RSSearchOptions>())
                    .cast::<ffi::RSSearchOptions>();
                assert!(!opts.is_null(), "allocation failed");

                let status = Box::into_raw(Box::new(QueryError::default()));
                // A valid pointer to an empty (null) `YieldRequest` list head.
                // Evaluating a node that yields a value grows the list in
                // place; `QctxAlloc`'s teardown reclaims whatever it left.
                let yield_requests_p =
                    Box::into_raw(Box::new(ptr::null_mut::<rlookup::YieldRequest<'static>>()));
                let config = Box::into_raw(Box::new(IteratorsConfig::default()));

                // `sctx` and `spec.docs` are real and outlive the
                // `QueryEvalCtx` (both are dropped after this bundle), so
                // storing pointers to them here is sound.
                (*qctx).sctx = self.sctx.as_ptr();
                (*qctx).docTable = ptr::addr_of_mut!((*self.spec).docs);
                (*qctx).opts = opts;
                (*qctx).status = status
                    .cast::<query_error::opaque::OpaqueQueryError>()
                    .cast::<ffi::QueryError>();
                (*qctx).yieldRequestsP = yield_requests_p.cast();
                (*qctx).config = config.cast();

                QctxAlloc {
                    qctx,
                    opts,
                    status,
                    yield_requests_p,
                    config,
                }
            }
        });
        ptr::NonNull::new(alloc.qctx).expect("QueryEvalCtx should not be null")
    }

    /// Insert a document with the given key into the spec's [`DocTable`](ffi::DocTable)
    /// and return the document ID assigned to it.
    ///
    /// This populates the same `DocTable` that [`qctx`](TestContext::qctx) exposes
    /// via `docTable` (a docId -> DMD store), assigning a fresh incremental docId.
    /// Key -> docId resolution lives in Redis key metadata, not in the DocTable.
    pub fn add_document(&self, key: &str) -> DocId {
        // SAFETY: `self.spec` is a valid, exclusively-owned `IndexSpec`, so
        // `&spec.docs` is a valid `DocTable`. The key bytes outlive the call,
        // and a NULL payload tells `DocTable_Put` there is no payload.
        let dmd = unsafe {
            ffi::DocTable_Put(
                std::ptr::addr_of_mut!((*self.spec).docs),
                key.as_ptr().cast(),
                key.len(),
                1.0,
                0,
                std::ptr::null(),
                0,
                document::DocumentType::Hash,
            )
        };
        assert!(!dmd.is_null(), "DocTable_Put returned null");
        // SAFETY: `DocTable_Put` returns a valid, non-null `RSDocumentMetadata`.
        let id = unsafe { (*dmd).id };

        // `DocTable_Put` returns the DMD with an extra reference for the caller
        // on top of the DocTable's own reference. Release it here so the DMD is
        // freed by `DocTable_Free` during teardown rather than leaking. The
        // DocTable keeps its own reference, so this never drops the last one;
        // the document is single-threaded here, so a plain decrement is enough.
        // SAFETY: `dmd` is the valid, non-null DMD just returned above.
        unsafe { (*dmd).ref_count -= 1 };

        id
    }

    /// Remove `doc_id` from the spec's [`DocTable`](ffi::DocTable), but not
    /// from the inverted indexes.
    ///
    /// # Panics
    ///
    /// Panics if the doc table holds no document `doc_id`.
    pub fn delete_document(&self, doc_id: DocId) {
        // SAFETY: `self.spec` is a valid, exclusively-owned `IndexSpec`, so
        // `&spec.docs` is a valid `DocTable`.
        let removed =
            unsafe { ffi::DocTable_DeleteById(ptr::addr_of_mut!((*self.spec).docs), doc_id) };
        let removed = NonNull::new(removed).expect("the document is in the doc table");
        // SAFETY: `DocTable_DeleteById` hands over the last reference.
        unsafe { ffi::DMD_Free(removed.as_ptr()) };
    }

    /// Add a pending slot deletion for `range`, hiding the documents the
    /// spec's [`DocTable`](ffi::DocTable) holds in those slots. Documents added
    /// afterwards stay visible.
    pub fn add_pending_slot_deletion(&self, range: SlotRange) {
        /// A [`SlotRangeArray`] with its one flexible-array element.
        #[repr(C)]
        struct SingleSlotRangeArray {
            header: SlotRangeArray,
            range: SlotRange,
        }

        let slots = SingleSlotRangeArray {
            header: SlotRangeArray {
                num_ranges: 1,
                ranges: [],
            },
            range,
        };
        // SAFETY: `self.spec` is a valid, exclusively-owned `IndexSpec`, so
        // `&spec.docs` is a valid `DocTable`. The call copies `slots`, and the
        // doc table frees the returned node.
        unsafe {
            ffi::DocTable_AddPendingDeletion(
                ptr::addr_of_mut!((*self.spec).docs),
                (&raw const slots).cast(),
            )
        };
    }

    /// Whether the spec's [`DocTable`](ffi::DocTable) holds `doc_id` and no
    /// pending slot deletion hides it.
    pub fn is_visible(&self, doc_id: DocId) -> bool {
        // SAFETY: `self.spec` is a valid `IndexSpec`, so `&spec.docs` is a
        // valid `DocTable`.
        unsafe { ffi::DocTable_IsVisible(ptr::addr_of!((*self.spec).docs), doc_id) }
    }

    /// Create a new [`TestContext`] with a numeric inverted index having the given records.
    ///
    /// # Arguments
    /// * `records` - An iterator over the records to be indexed.
    /// * `multi` - Whether each record should be added twice.
    pub fn numeric<I>(records: I, multi: bool) -> Self
    where
        I: Iterator<Item = RSIndexResult<'static>>,
    {
        // Serialize TestContext creation to avoid concurrent access to C global state
        let _lock = CONTEXT_MUTEX.lock().unwrap();

        let ctx = ModuleCtx::new();
        // Create IndexSpec for NUMERIC field with unique name to avoid parallel test conflicts
        let index_name = unique_index_name("numeric_idx");
        let (spec, sctx) = create_spec_sctx(&ctx, "SCHEMA num_field NUMERIC", &index_name);

        // We need to properly set up the numeric range tree
        // so that NumericCheckAbort can find it and check revision IDs
        let field_name = CString::new("num_field").unwrap();
        let fs = unsafe {
            ffi::IndexSpec_GetFieldWithLength(
                spec,
                field_name.as_ptr(),
                field_name.as_bytes().len(),
            )
        };
        let mut fs = ptr::NonNull::new(fs as _).expect("FieldSpec should not be null");

        // Create the numeric range tree through the proper API
        let numeric_range_tree = unsafe {
            rqe_iterators::open_numeric_or_geo_index(&mut *spec, fs.as_mut(), true, true)
        }
        .expect("NumericRangeTree should not be None");

        // Add numeric data to the range tree
        for record in records {
            let record_val = record.as_numeric().unwrap();
            numeric_range_tree.add(record.doc_id as DocId, record_val, false, false, 0);

            if multi {
                numeric_range_tree.add(record.doc_id as DocId, record_val, false, true, 0);
            }
        }

        Self {
            _ctx: ctx,
            sctx,
            spec,
            timeout: None,
            qctx: OnceCell::new(),
            inner: TestContextInner::Numeric {
                field_spec: fs,
                numeric_range_tree: NonNull::from_mut(numeric_range_tree),
            },
        }
    }

    /// Create a new [`TestContext`] with a GEO field backed by a numeric range
    /// tree holding the given `(doc_id, lon, lat)` points.
    ///
    /// Geo fields are stored as sorted numeric geohash scores, so each point is
    /// encoded to its geohash score before being indexed.
    ///
    /// # Arguments
    /// * `points` - An iterator over `(doc_id, lon, lat)` points to be indexed.
    ///
    /// # Panics
    /// Panics if any point's coordinates are outside WGS-84 bounds.
    pub fn geo<I>(points: I) -> Self
    where
        I: Iterator<Item = (DocId, f64, f64)>,
    {
        // Serialize TestContext creation to avoid concurrent access to C global state
        let _lock = CONTEXT_MUTEX.lock().unwrap();

        let ctx = ModuleCtx::new();
        // Create IndexSpec for a GEO field with a unique name to avoid parallel
        // test conflicts.
        let index_name = unique_index_name("geo_idx");
        let (spec, sctx) = create_spec_sctx(&ctx, "SCHEMA geo_field GEO", &index_name);

        let field_name = CString::new("geo_field").unwrap();
        // SAFETY: `spec` is a valid, non-null `IndexSpec` just returned by
        // `create_spec_sctx`, and `field_name` is a valid NUL-terminated string
        // whose byte length matches the pointer passed alongside it.
        let fs = unsafe {
            ffi::IndexSpec_GetFieldWithLength(
                spec,
                field_name.as_ptr(),
                field_name.as_bytes().len(),
            )
        };
        let mut fs = ptr::NonNull::new(fs as _).expect("FieldSpec should not be null");

        // Geo fields share the numeric range-tree storage; open it and add the
        // geohash-encoded scores.
        // SAFETY: `spec` is a valid, non-null `IndexSpec` and `fs` is a valid,
        // non-null `FieldSpec` for the geo field just looked up above.
        let numeric_range_tree = unsafe {
            rqe_iterators::open_numeric_or_geo_index(&mut *spec, fs.as_mut(), true, true)
        }
        .expect("NumericRangeTree should not be None");

        for (doc_id, lon, lat) in points {
            let coords = geo::hash::WGS84Coordinates::from_f64(lon, lat)
                .expect("TestContext::geo given out-of-WGS84-bounds coordinates");
            let score = geo::hash::encode_wgs84(coords, geo::hash::GEO_STEP_MAX).bits as f64;
            numeric_range_tree.add(doc_id, score, false, false, 0);
        }

        Self {
            _ctx: ctx,
            sctx,
            spec,
            timeout: None,
            qctx: OnceCell::new(),
            // A geo field is backed by the numeric range tree, so it reuses the
            // `Numeric` inner variant rather than needing a dedicated one.
            inner: TestContextInner::Numeric {
                field_spec: fs,
                numeric_range_tree: NonNull::from_mut(numeric_range_tree),
            },
        }
    }

    /// Create a new [`TestContext`] with an empty GEOSHAPE (flat) field.
    ///
    /// The underlying R-tree index is created lazily on first query, so no
    /// document setup is needed to exercise query evaluation: a valid query
    /// against the empty index yields an empty iterator, while a malformed
    /// geometry string surfaces a query error.
    pub fn geometry() -> Self {
        // Serialize TestContext creation to avoid concurrent access to C global state
        let _lock = CONTEXT_MUTEX.lock().unwrap();

        let ctx = ModuleCtx::new();
        let index_name = unique_index_name("geometry_idx");
        let (spec, sctx) = create_spec_sctx(&ctx, "SCHEMA geom GEOSHAPE FLAT", &index_name);

        let field_name = CString::new("geom").unwrap();
        // SAFETY: `spec` is a valid, non-null `IndexSpec` just returned by
        // `create_spec_sctx`, and `field_name` is a valid NUL-terminated string
        // whose byte length matches the pointer passed alongside it.
        let fs = unsafe {
            ffi::IndexSpec_GetFieldWithLength(
                spec,
                field_name.as_ptr(),
                field_name.as_bytes().len(),
            )
        };
        let field_spec = ptr::NonNull::new(fs as _).expect("FieldSpec should not be null");

        Self {
            _ctx: ctx,
            sctx,
            spec,
            timeout: None,
            qctx: OnceCell::new(),
            inner: TestContextInner::Geometry { field_spec },
        }
    }

    /// Create a new [`TestContext`] with a term inverted index having the given records.
    ///
    /// # Arguments
    /// * `flags` - The index flags to use for the inverted index. If `IndexFlags_Index_WideSchema`
    ///   is set, the spec will be created with MAXTEXTFIELDS option.
    /// * `records` - An iterator over the records to be indexed.
    /// * `multi` - Whether each record should be added twice.
    pub fn term<I>(flags: IndexFlags, records: I, multi: bool) -> Self
    where
        I: Iterator<Item = RSIndexResult<'static>>,
    {
        // Serialize TestContext creation to avoid concurrent access to C global state
        let _lock = CONTEXT_MUTEX.lock().unwrap();

        let ctx = ModuleCtx::new();

        // Use MAXTEXTFIELDS option if wide schema is requested
        let schema = if (flags & IndexFlags_Index_WideSchema) != 0 {
            "MAXTEXTFIELDS SCHEMA text_field TEXT"
        } else {
            "SCHEMA text_field TEXT"
        };
        // Use unique index name to avoid conflicts when tests run in parallel
        let index_name = unique_index_name("term_idx");
        let (spec, sctx) = create_spec_sctx(&ctx, schema, &index_name);

        // Get the field spec for the text field
        let field_name = CString::new("text_field").unwrap();
        let fs = unsafe {
            ffi::IndexSpec_GetFieldWithLength(
                spec,
                field_name.as_ptr(),
                field_name.as_bytes().len(),
            )
        };
        let field_spec = ptr::NonNull::new(fs as _).expect("FieldSpec should not be null");

        // Get the term inverted index from the spec using Redis_OpenInvertedIndex.
        // This creates the index and adds it to the spec's keysDict properly.
        let term = CString::new("term").unwrap();
        let mut is_new = false;
        let inverted_index = unsafe {
            ffi::Redis_OpenInvertedIndex(
                spec,
                term.as_ptr(),
                term.as_bytes().len(),
                true, // write mode
                &mut is_new,
            )
        };
        let inverted_index =
            ptr::NonNull::new(inverted_index).expect("InvertedIndex should not be null");

        // Populate with the records
        for record in records {
            Self::write_forward_index_entry(inverted_index.as_ptr(), &record, &term);
            if multi {
                Self::write_forward_index_entry(inverted_index.as_ptr(), &record, &term);
            }
        }

        Self {
            _ctx: ctx,
            sctx,
            spec,
            timeout: None,
            qctx: OnceCell::new(),
            inner: TestContextInner::Term {
                field_spec,
                inverted_index,
            },
        }
    }

    /// Create a [`TestContext`] whose terms trie and per-term inverted indexes
    /// are populated for prefix/suffix/contains expansion tests.
    ///
    /// Each `(term, records)` pair inserts `term` into the spec's terms trie —
    /// so trie iteration can discover it — and creates an inverted index keyed by
    /// `term`, populated with `records`. The inverted indexes live in the spec's
    /// keysDict and are freed with the spec on drop.
    ///
    /// A term is anything that converts to a byte string, not just a `str`: the
    /// trie decodes it without validating, so a term key can hold bytes UTF-8
    /// forbids — notably the three-byte form of a lone surrogate, which is what
    /// a non-BMP codepoint truncated to a rune round-trips to. Pass a `&[u8]` to
    /// index such a term.
    ///
    /// When `with_suffix_trie` is set, the text field is declared
    /// `WITHSUFFIXTRIE` and each term is also inserted into the spec's suffix
    /// trie, exercising the suffix-trie expansion path instead of the brute-force
    /// terms-trie scan.
    ///
    /// The empty term is a special case, and is faithful to the indexer: neither
    /// trie takes a zero-length key — the terms trie refuses one and the suffix
    /// trie is gated against it — so an empty term contributes only its inverted
    /// index, exactly as an `INDEXEMPTY` field's empty value does.
    pub fn prefix<T, S>(terms: T, with_suffix_trie: bool) -> Self
    where
        T: IntoIterator<Item = (S, Vec<RSIndexResult<'static>>)>,
        S: Into<Vec<u8>>,
    {
        // Serialize TestContext creation to avoid concurrent access to C global state
        let _lock = CONTEXT_MUTEX.lock().unwrap();

        let ctx = ModuleCtx::new();
        let index_name = unique_index_name("prefix_idx");
        let schema = if with_suffix_trie {
            "SCHEMA text_field TEXT WITHSUFFIXTRIE"
        } else {
            "SCHEMA text_field TEXT"
        };
        let (spec, sctx) = create_spec_sctx(&ctx, schema, &index_name);

        let field_name = CString::new("text_field").unwrap();
        // SAFETY: `spec` is a valid, non-null `IndexSpec` just returned by
        // `create_spec_sctx`, and `field_name` is a valid NUL-terminated string
        // whose byte length matches the pointer passed alongside it.
        let fs = unsafe {
            ffi::IndexSpec_GetFieldWithLength(
                spec,
                field_name.as_ptr(),
                field_name.as_bytes().len(),
            )
        };
        let field_spec = ptr::NonNull::new(fs as _).expect("FieldSpec should not be null");

        for (term, records) in terms {
            let cterm = CString::new(term).expect("term must not contain a NUL byte");
            // Insert into the terms trie so trie iteration discovers this term.
            // SAFETY: `spec` is a valid, non-null `IndexSpec` whose terms trie
            // `create_spec_sctx` initialised, and `cterm` is a valid
            // NUL-terminated string whose byte length is passed alongside it.
            unsafe {
                ffi::IndexSpec_AddTerm(spec, cterm.as_ptr(), cterm.as_bytes().len());
            }
            // Mirror the indexer by also feeding the suffix trie when enabled —
            // including its gate against the empty term, which `addSuffixTrie`
            // asserts on.
            if with_suffix_trie && !cterm.as_bytes().is_empty() {
                // SAFETY: `spec` is a valid, non-null `IndexSpec` just returned
                // by `create_spec_sctx`.
                let suffix = unsafe { (*spec).suffix };
                assert!(
                    !suffix.is_null(),
                    "WITHSUFFIXTRIE spec must have a suffix trie"
                );
                // SAFETY: a `WITHSUFFIXTRIE` field makes `spec.suffix` a valid
                // suffix `Trie`, checked non-null above; `cterm` is a valid
                // NUL-terminated term whose byte length is passed alongside it.
                unsafe {
                    ffi::addSuffixTrie(suffix, cterm.as_ptr(), cterm.to_bytes().len() as u32);
                }
            }
            // Create and register the term's inverted index in the spec's keysDict.
            let mut is_new = false;
            // SAFETY: `spec` is a valid, non-null `IndexSpec`; `cterm` is a valid
            // NUL-terminated term whose byte length is passed alongside it; and
            // `is_new` is a live `bool` the call writes through.
            let ii = unsafe {
                ffi::Redis_OpenInvertedIndex(
                    spec,
                    cterm.as_ptr(),
                    cterm.as_bytes().len(),
                    true, // write mode
                    &mut is_new,
                )
            };
            let ii = ptr::NonNull::new(ii).expect("InvertedIndex should not be null");
            for record in records {
                Self::write_forward_index_entry(ii.as_ptr(), &record, &cterm);
            }
        }

        Self {
            _ctx: ctx,
            sctx,
            spec,
            timeout: None,
            qctx: OnceCell::new(),
            inner: TestContextInner::Prefix { field_spec },
        }
    }

    /// Create a new [`TestContext`] with a doc-ids-only inverted index for wildcard queries.
    ///
    /// # Arguments
    /// * `doc_ids` - An iterator over the document IDs to be indexed.
    pub fn wildcard<I>(doc_ids: I) -> Self
    where
        I: Iterator<Item = u64>,
    {
        // Serialize TestContext creation to avoid concurrent access to C global state
        let _lock = CONTEXT_MUTEX.lock().unwrap();

        let ctx = ModuleCtx::new();
        // Create IndexSpec with unique name to avoid parallel test conflicts
        let index_name = unique_index_name("wildcard_idx");
        let (spec, sctx) = create_spec_sctx(&ctx, "SCHEMA text_field TEXT", &index_name);

        let mut memsize = 0;
        let ii_ptr = inverted_index_ffi::NewInvertedIndex_Ex(
            ffi::IndexFlags_Index_DocIdsOnly,
            false,
            false,
            &mut memsize,
        );
        let ii = ptr::NonNull::new(ii_ptr.cast()).expect("Failed to create InvertedIndex");

        // Populate with virtual records for each document ID
        for doc_id in doc_ids {
            let record: RSIndexResult = RSIndexResult::build_virt().doc_id(doc_id).build();
            // SAFETY: ii is a valid pointer created via NewInvertedIndex_Ex
            unsafe {
                inverted_index_ffi::InvertedIndex_WriteEntryGeneric(
                    ii_ptr,
                    &record as *const _ as *mut _,
                );
            }
        }

        // Set spec.existingDocs so Wildcard's revalidation can find the index
        // during revalidation (it compares spec.existingDocs with the reader's index).
        unsafe {
            (&mut *spec).existingDocs = ii_ptr.cast();
        }

        Self {
            _ctx: ctx,
            sctx,
            spec,
            timeout: None,
            qctx: OnceCell::new(),
            inner: TestContextInner::Wildcard { inverted_index: ii },
        }
    }

    /// Create a new [`TestContext`] with a doc-ids-only inverted index for missing-field queries.
    ///
    /// # Arguments
    /// * `doc_ids` - An iterator over the document IDs to be indexed (documents missing the field).
    pub fn missing<I>(doc_ids: I) -> Self
    where
        I: Iterator<Item = u64>,
    {
        // Serialize TestContext creation to avoid concurrent access to C global state
        let _lock = CONTEXT_MUTEX.lock().unwrap();

        let ctx = ModuleCtx::new();
        // Create IndexSpec with unique name to avoid parallel test conflicts
        let index_name = unique_index_name("missing_idx");
        let (spec, sctx) = create_spec_sctx(&ctx, "SCHEMA text_field TEXT", &index_name);

        // Get the field spec for the text field
        let field_name = std::ffi::CString::new("text_field").unwrap();
        let fs = unsafe {
            ffi::IndexSpec_GetFieldWithLength(
                spec,
                field_name.as_ptr(),
                field_name.as_bytes().len(),
            )
        };
        let field_spec: ptr::NonNull<ffi::FieldSpec> =
            ptr::NonNull::new(fs as _).expect("FieldSpec should not be null");

        // Create a DocIdsOnly inverted index for the missing field
        let mut memsize = 0;
        let ii_ptr = inverted_index_ffi::NewInvertedIndex_Ex(
            ffi::IndexFlags_Index_DocIdsOnly,
            false,
            false,
            &mut memsize,
        );
        let ii = ptr::NonNull::new(ii_ptr.cast()).expect("Failed to create InvertedIndex");

        // Populate with virtual records for each document ID
        for doc_id in doc_ids {
            let record: RSIndexResult = RSIndexResult::build_virt().doc_id(doc_id).build();
            // SAFETY: ii is a valid pointer created via NewInvertedIndex_Ex
            unsafe {
                inverted_index_ffi::InvertedIndex_WriteEntryGeneric(
                    ii_ptr,
                    &record as *const _ as *mut _,
                );
            }
        }

        // Add the inverted index to the spec's missing.indexes, keyed by the
        // field's fieldName, through the safe `Dict` wrapper rather than the raw
        // C API.
        unsafe {
            let field_name_key = (*field_spec.as_ptr()).fieldName;
            // SAFETY: field_name_key is the field spec's own live HiddenString.
            let key = HiddenString::from_raw(field_name_key);
            // SAFETY: ii_ptr was returned by NewInvertedIndex_Ex; missingFieldDictType's
            // valDestructor already reconstructs a removed entry's value the same way
            // (see MissingFieldDictType's safety comment), so this just makes that
            // ownership explicit for the insert below instead of leaving it implicit
            // in the raw pointer handed to `RS_dictAdd`.
            let value = Box::from_raw(ii_ptr.cast::<InvertedIndex>());
            // SAFETY: `spec`'s missing.indexes was created with missingFieldDictType,
            // matching MissingFieldDictType, and nothing else accesses it concurrently
            // (CONTEXT_MUTEX is held for the whole constructor).
            let dict = Dict::<MissingFieldDictType>::from_raw_mut((&*spec).missing.indexes);
            dict.try_insert(key, value)
                .unwrap_or_else(|_| panic!("dict key should not already exist"));
        }

        Self {
            _ctx: ctx,
            sctx,
            spec,
            timeout: None,
            qctx: OnceCell::new(),
            inner: TestContextInner::Missing {
                field_spec,
                inverted_index: ii,
            },
        }
    }

    /// Create a new [`TestContext`] with a tag inverted index for tag queries.
    ///
    /// Creates a TAG field, a `TagIndex` with a TrieMap, and adds a doc-ids-only
    /// inverted index under the key `"test_tag"`.
    ///
    /// # Arguments
    /// * `doc_ids` - An iterator over the document IDs to be indexed.
    pub fn tag<I>(doc_ids: I) -> Self
    where
        I: Iterator<Item = u64>,
    {
        Self::tag_with_encoding(doc_ids, DocIdEncoding::Varint)
    }

    /// Like [`TestContext::tag`], with the tag's inverted index using `encoding`.
    pub fn tag_with_encoding<I>(doc_ids: I, encoding: DocIdEncoding) -> Self
    where
        I: Iterator<Item = u64>,
    {
        // Serialize TestContext creation to avoid concurrent access to C global state
        let _lock = CONTEXT_MUTEX.lock().unwrap();

        let ctx = ModuleCtx::new();
        // Create IndexSpec with TAG field and unique name
        let index_name = unique_index_name("tag_idx");
        let (spec, sctx) = create_spec_sctx(&ctx, "SCHEMA tag_field TAG", &index_name);

        // Get the field spec for the tag field
        let field_name = CString::new("tag_field").unwrap();
        let fs = unsafe {
            ffi::IndexSpec_GetFieldWithLength(
                spec,
                field_name.as_ptr(),
                field_name.as_bytes().len(),
            )
        };
        let field_spec: ptr::NonNull<ffi::FieldSpec> =
            ptr::NonNull::new(fs as _).expect("FieldSpec should not be null");

        // Create TagIndex via the C API (uses Redis allocator for proper cleanup)
        let tag_index_raw =
            unsafe { ffi::TagIndex_Ensure(field_spec.as_ptr(), ptr::null_mut(), false) };
        let tag_index = ptr::NonNull::new(tag_index_raw).expect("TagIndex should not be null");

        // Create the tag inverted index for "test_tag" via TagIndex_OpenIndex
        // (CREATE_INDEX = 1 creates a new doc-ids-only inverted index in the TrieMap).
        // It takes the encoding from the global config, so that is set for this one
        // call only; holding `CONTEXT_MUTEX` keeps other contexts from observing it.
        let tag_key = CString::new("test_tag").unwrap();
        let mut sz: usize = 0;
        // SAFETY: `CONTEXT_MUTEX` serialises access to the C globals.
        let default_raw_encoding = unsafe { ffi::RSGlobalConfig.invertedIndexRawDocidEncoding };
        // SAFETY: as above.
        unsafe {
            ffi::RSGlobalConfig.invertedIndexRawDocidEncoding =
                matches!(encoding, DocIdEncoding::Raw);
        }
        let ii_ptr = unsafe {
            ffi::TagIndex_OpenIndex(
                tag_index_raw,
                tag_key.as_ptr(),
                tag_key.as_bytes().len(),
                1, // CREATE_INDEX
                &mut sz,
            )
        };
        // SAFETY: as above.
        unsafe { ffi::RSGlobalConfig.invertedIndexRawDocidEncoding = default_raw_encoding };
        assert!(!ii_ptr.is_null(), "TagIndex_OpenIndex returned null");
        let ii = ptr::NonNull::new(ii_ptr.cast()).expect("InvertedIndex should not be null");
        // SAFETY: `TagIndex_OpenIndex` delegates to `NewInvertedIndex_Ex`, so the
        // pointer is a valid opaque `InvertedIndex` owned by the tag index.
        let created = unsafe { ii_ptr.cast::<InvertedIndex>().as_ref() }
            .expect("InvertedIndex should not be null");
        assert!(
            matches!(
                (encoding, created),
                (DocIdEncoding::Varint, InvertedIndex::DocIdsOnly(_))
                    | (DocIdEncoding::Raw, InvertedIndex::RawDocIdsOnly(_))
            ),
            "the tag index was not created with the {encoding:?} encoding"
        );

        // Populate with virtual records for each document ID.
        // TagIndex_OpenIndex internally calls NewInvertedIndex_Ex, so the
        // pointer is actually a Rust opaque InvertedIndex despite the C type.
        let ii_opaque: *mut inverted_index::opaque::InvertedIndex = ii_ptr.cast();
        for doc_id in doc_ids {
            let record: RSIndexResult = RSIndexResult::build_virt().doc_id(doc_id).build();
            // SAFETY: ii_opaque is a valid pointer created via TagIndex_OpenIndex
            // which delegates to NewInvertedIndex_Ex (Rust FFI).
            unsafe {
                inverted_index_ffi::InvertedIndex_WriteEntryGeneric(
                    ii_opaque,
                    &record as *const _ as *mut _,
                );
            }
        }

        Self {
            _ctx: ctx,
            sctx,
            spec,
            timeout: None,
            qctx: OnceCell::new(),
            inner: TestContextInner::Tag {
                field_spec,
                tag_index,
                inverted_index: ii,
            },
        }
    }

    /// Write a record to an inverted index using the ForwardIndexEntry FFI.
    fn write_forward_index_entry(
        idx: *mut ffi::InvertedIndex,
        record: &RSIndexResult,
        term: &std::ffi::CStr,
    ) {
        // Create VarintVectorWriter for offsets
        let vw = varint_ffi::NewVarintVectorWriter(16);
        assert!(!vw.is_null(), "VectorWriter should not be null");

        // Write offset data - write 10 offset values [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
        // to match what the tests expect
        for i in 0..10u32 {
            // SAFETY: `vw` comes from `NewVarintVectorWriter` and is exclusively owned here.
            unsafe { varint_ffi::VVW_Write(vw, i) };
        }

        // Create ForwardIndexEntry
        let mut entry = ffi::ForwardIndexEntry {
            next: ptr::null_mut(),
            docId: record.doc_id,
            freq: record.freq,
            __bindgen_padding_0: 0,
            fieldMask: record.field_mask,
            term: term.as_ptr(),
            len: term.to_bytes().len() as u32,
            hash: 0,
            vw: vw.cast(), // Cast varint::VectorWriter* to ffi::VarintVectorWriter*
            staged: false,
        };

        // Write the entry to the inverted index
        unsafe {
            ffi::InvertedIndex_WriteForwardIndexEntry(idx, &mut entry, false);
        }

        // SAFETY: `vw` comes from `NewVarintVectorWriter`, is exclusively owned here,
        // and is not used again.
        unsafe { varint_ffi::VVW_Free(vw) };
    }

    /// Get the numeric range tree for this context.
    /// Panics if this is not a numeric context.
    pub fn numeric_range_tree(&self) -> ptr::NonNull<numeric_range_tree::NumericRangeTree> {
        match self.inner {
            TestContextInner::Numeric {
                numeric_range_tree, ..
            } => numeric_range_tree,
            _ => panic!("TestContext is not a Numeric context"),
        }
    }

    /// Get a reference to the numeric range tree for this context.
    /// Panics if this is not a numeric context.
    pub fn numeric_range_tree_ref(&self) -> &numeric_range_tree::NumericRangeTree {
        unsafe { self.numeric_range_tree().as_ref() }
    }

    /// Get a mutable reference to the numeric range tree for this context.
    /// Panics if this is not a numeric context.
    #[expect(clippy::mut_from_ref)]
    pub fn numeric_range_tree_mut(&self) -> &mut numeric_range_tree::NumericRangeTree {
        unsafe { self.numeric_range_tree().as_mut() }
    }

    /// Get the field spec for this context.
    /// Panics if this is a Wildcard context (which has no field spec).
    pub const fn field_spec(&self) -> &ffi::FieldSpec {
        match self.inner {
            TestContextInner::Numeric { field_spec, .. }
            | TestContextInner::Term { field_spec, .. }
            | TestContextInner::Missing { field_spec, .. }
            | TestContextInner::Tag { field_spec, .. }
            | TestContextInner::Geometry { field_spec, .. }
            | TestContextInner::Prefix { field_spec, .. } => unsafe { field_spec.as_ref() },
            TestContextInner::Wildcard { .. } => panic!("Wildcard context has no field spec"),
        }
    }

    /// Adds a second field to this context's spec, named by the exact bytes in `name`
    /// (which need not be valid UTF-8, NUL-free, or NUL-terminated - unlike
    /// `IndexSpec_CreateField`'s own `name` parameter, sized by `strlen`). Growing the
    /// spec's field array can relocate it (see MOD-18356), so this also refreshes this
    /// context's own cached field-spec pointer - the field it already held, always at
    /// index 0 since fields are only ever appended - before returning the newly added
    /// one. Callers still need to set any type-specific fields (e.g. vector params) on
    /// the returned `FieldSpec` themselves.
    pub fn add_field(&mut self, name: &[u8]) -> ptr::NonNull<ffi::FieldSpec> {
        // A short, valid placeholder: `IndexSpec_CreateField` needs a NUL-terminated C
        // name to size its own internal `HiddenString`. Everything that name produces is
        // overwritten below with `name`'s exact bytes via an explicit length instead of
        // `strlen` - the two cases (an embedded NUL, or a name that isn't NUL-terminated
        // at all) this method exists to support.
        let placeholder = c"placeholder_field_name";
        // SAFETY: `self.spec` is a valid, exclusively-owned `IndexSpec` with a rule (every
        // `TestContext` constructor sets one via `IndexSpec_ParseC`); `placeholder` is a
        // valid, NUL-terminated C string; a null `path` gives the field no separate path.
        let fs =
            unsafe { ffi::IndexSpec_CreateField(self.spec, placeholder.as_ptr(), ptr::null()) };
        let fs = ptr::NonNull::new(fs).expect("IndexSpec_CreateField should not return null");

        // SAFETY: `IndexSpec_CreateField` always sets `fieldName` (and `fieldPath`, to the
        // same pointer, since `path` was null above) to a fresh `HiddenString` it derived
        // from `placeholder`; nothing else has observed or cloned it yet, so freeing it
        // here is exclusive to this call.
        unsafe { ffi::HiddenString_Free((*fs.as_ptr()).fieldName, true) };

        // SAFETY: `name` is valid for `name.len()` bytes for the duration of this call.
        // `takeOwnership = true` makes the `HiddenString` copy those bytes rather than
        // borrow them, so it stays valid independent of `name`'s lifetime.
        let hidden = unsafe { ffi::NewHiddenString(name.as_ptr().cast(), name.len(), true) };
        // SAFETY: `fs` is the field this call just created and returns; nothing else can
        // have taken a reference to it yet.
        unsafe {
            (*fs.as_ptr()).fieldName = hidden;
            (*fs.as_ptr()).fieldPath = hidden;
        }

        // SAFETY: `self.spec` is valid, and just grew by one field via
        // `IndexSpec_CreateField` above, which always keeps `fields` non-null.
        let refreshed_first_field = unsafe { ptr::NonNull::new((*self.spec).fields).unwrap() };
        match &mut self.inner {
            TestContextInner::Numeric { field_spec, .. }
            | TestContextInner::Term { field_spec, .. }
            | TestContextInner::Missing { field_spec, .. }
            | TestContextInner::Tag { field_spec, .. }
            | TestContextInner::Geometry { field_spec, .. }
            | TestContextInner::Prefix { field_spec, .. } => *field_spec = refreshed_first_field,
            TestContextInner::Wildcard { .. } => {}
        }

        fs
    }

    /// Get the term inverted index for this context (non-wide schema).
    /// Panics if this is not a term context or if it uses wide schema.
    pub fn term_inverted_index(
        &self,
    ) -> &inverted_index::FieldMaskTrackingIndex<inverted_index::full::Full> {
        match &self.inner {
            TestContextInner::Term { inverted_index, .. } => {
                // SAFETY: inverted_index is a valid pointer created via Redis_OpenInvertedIndex
                // and the FFI InvertedIndex type is a repr(C) enum that wraps the same data.
                let ii: *const inverted_index_ffi::InvertedIndex = inverted_index.as_ptr().cast();
                use inverted_index::{full::Full, opaque::OpaqueEncoding};
                Full::from_opaque(unsafe { &*ii })
            }
            _ => panic!("TestContext is not a Term context"),
        }
    }

    /// Get a mutable reference to the opaque term inverted index for this context.
    /// Panics if this is not a term context.
    #[expect(clippy::mut_from_ref)] // need to get a mut for the revalidate_after_document_deleted test
    pub fn term_inverted_index_mut(&self) -> &mut inverted_index_ffi::InvertedIndex {
        match &self.inner {
            TestContextInner::Term { inverted_index, .. } => {
                // SAFETY: inverted_index is a valid pointer created via Redis_OpenInvertedIndex
                // and the FFI InvertedIndex type is a repr(C) enum that wraps the same data.
                let ii: *mut inverted_index_ffi::InvertedIndex = inverted_index.as_ptr().cast();
                unsafe { &mut *ii }
            }
            _ => panic!("TestContext is not a Term context"),
        }
    }

    /// Get the term inverted index for this context (wide schema).
    /// Panics if this is not a term context or if it doesn't use wide schema.
    pub fn term_inverted_index_wide(
        &self,
    ) -> &inverted_index::FieldMaskTrackingIndex<inverted_index::full::FullWide> {
        match &self.inner {
            TestContextInner::Term { inverted_index, .. } => {
                // SAFETY: inverted_index is a valid pointer created via Redis_OpenInvertedIndex
                // and the FFI InvertedIndex type is a repr(C) enum that wraps the same data.
                let ii: *const inverted_index_ffi::InvertedIndex = inverted_index.as_ptr().cast();
                use inverted_index::{full::FullWide, opaque::OpaqueEncoding};
                FullWide::from_opaque(unsafe { &*ii })
            }
            _ => panic!("TestContext is not a Term context"),
        }
    }

    /// Returns the bitmask for the test's full-text field.
    ///
    /// The `ftId` is the full-text field ID, distinct from the general `index` field.
    /// Use this when filtering term records by field or marking field expiration.
    pub const fn text_field_bit(&self) -> FieldMask {
        1 << self.field_spec().ftId
    }

    /// Get the wildcard (doc-ids-only) inverted index for this context.
    /// Returns a reference to the FFI inverted index wrapper.
    /// Panics if this is not a wildcard context.
    #[expect(clippy::mut_from_ref)] // need to get a mut for the revalidate_after_document_deleted test
    pub fn wildcard_inverted_index(&self) -> &mut inverted_index_ffi::InvertedIndex {
        match &self.inner {
            TestContextInner::Wildcard { inverted_index } => {
                // SAFETY: inverted_index is a valid pointer created via NewInvertedIndex_Ex
                let ii: *mut inverted_index_ffi::InvertedIndex = inverted_index.as_ptr().cast();
                unsafe { &mut *ii }
            }
            _ => panic!("TestContext is not a Wildcard context"),
        }
    }

    /// Get a raw pointer to the wildcard inverted index suitable for FFI.
    /// Panics if this is not a wildcard context.
    pub fn wildcard_index_ptr(&self) -> *const ffi::InvertedIndex {
        match &self.inner {
            TestContextInner::Wildcard { inverted_index } => inverted_index.as_ptr(),
            _ => panic!("TestContext is not a Wildcard context"),
        }
    }

    /// Get the missing-field (doc-ids-only) inverted index for this context.
    /// Returns a reference to the FFI inverted index wrapper.
    /// Panics if this is not a missing context.
    #[expect(clippy::mut_from_ref)] // need to get a mut for the revalidate_after_document_deleted test
    pub fn missing_inverted_index(&self) -> &mut inverted_index_ffi::InvertedIndex {
        match &self.inner {
            TestContextInner::Missing { inverted_index, .. } => {
                // SAFETY: inverted_index is a valid pointer created via NewInvertedIndex_Ex
                let ii: *mut inverted_index_ffi::InvertedIndex = inverted_index.as_ptr().cast();
                unsafe { &mut *ii }
            }
            _ => panic!("TestContext is not a Missing context"),
        }
    }

    /// Get the tag (doc-ids-only) inverted index for this context.
    /// Returns a reference to the FFI inverted index wrapper.
    /// Panics if this is not a tag context.
    #[expect(clippy::mut_from_ref)] // need to get a mut for the revalidate_after_document_deleted test
    pub fn tag_inverted_index(&self) -> &mut inverted_index_ffi::InvertedIndex {
        match &self.inner {
            TestContextInner::Tag { inverted_index, .. } => {
                // SAFETY: inverted_index is a valid pointer created via NewInvertedIndex_Ex
                let ii: *mut inverted_index_ffi::InvertedIndex = inverted_index.as_ptr().cast();
                unsafe { &mut *ii }
            }
            _ => panic!("TestContext is not a Tag context"),
        }
    }

    /// Get a raw pointer to the tag inverted index suitable for FFI.
    /// Panics if this is not a tag context.
    pub fn tag_index_ptr(&self) -> *const ffi::InvertedIndex {
        match &self.inner {
            TestContextInner::Tag { inverted_index, .. } => inverted_index.as_ptr(),
            _ => panic!("TestContext is not a Tag context"),
        }
    }

    /// Get the tag index for this context.
    /// Panics if this is not a tag context.
    pub fn tag_index(&self) -> ptr::NonNull<ffi::TagIndex> {
        match self.inner {
            TestContextInner::Tag { tag_index, .. } => tag_index,
            _ => panic!("TestContext is not a Tag context"),
        }
    }

    /// The node holding the range [`Self::numeric_inverted_index`] returns.
    fn numeric_leaf(&self) -> numeric_range_tree::NodeIndex {
        self.numeric_range_tree_ref()
            .indexed_iter()
            .find_map(|(index, node)| (node.has_range() && node.is_leaf()).then_some(index))
            .expect("There must be at least one leaf!")
    }

    /// Get the ffi inverted index for this context.
    pub fn numeric_inverted_index(&self) -> &mut NumericIndex {
        let index = self.numeric_leaf();
        self.numeric_range_tree_mut()
            .node_mut(index)
            .range_mut()
            .unwrap()
            .entries_mut()
    }

    /// Locates [`Self::numeric_inverted_index`] in the context's tree, for an
    /// iterator reading it to revalidate against: pair it only with a reader over
    /// that index.
    pub fn numeric_range_source(&self) -> rqe_iterators::RangeSource {
        // SAFETY: the tree is owned by the context's field spec, which outlives
        // the iterators tests build from it; the pointer is the one the context
        // keeps, not one derived from a reference to the tree; and tests only
        // write to the tree while those iterators are parked.
        unsafe { rqe_iterators::RangeSource::new(self.numeric_range_tree(), self.numeric_leaf()) }
    }

    /// Initialize the TTL table if not already initialized.
    fn verify_ttl_init(&mut self) {
        let mut guard = self.spec_write();
        guard.set_monitor_document_expiration(true);
        guard.set_monitor_field_expiration(true);

        // `IndexSpecWriteGuard::doc_table()` returns a *copy* of the document
        // table, so initializing `ttl` through it would leave the spec's real
        // table untouched (and a later `TimeToLiveTable_Add` would dereference a
        // NULL `ttl`). Borrow the spec's actual table through the guard instead,
        // which keeps the guard as the sole mutable path to the spec.
        let docs = guard.doc_table_mut();

        // Already initialized
        if !docs.ttl.is_null() {
            return;
        }

        let ttl = &mut docs.ttl;

        let max_size = NonZeroUsize::new(docs.maxSize as usize)
            .expect("doc table maxSize must be non-zero to initialize the TTL table");
        let time_to_live_table = Box::into_raw(Box::new(ttl_table::TimeToLiveTable::new(max_size)));
        *ttl = time_to_live_table as *mut ffi::TimeToLiveTable;
    }

    /// Add a TTL entry for the given field in the given document.
    fn ttl_add(
        &mut self,
        doc_id: DocId,
        field: FieldMaskOrIndex,
        expiration: ffi::t_expirationTimePoint,
    ) {
        use ttl_table::FieldExpiration;

        self.verify_ttl_init();

        let fe = match field {
            FieldMaskOrIndex::Index(index) => {
                // Single field by index
                let mut fe = FieldExpirations::new();
                fe.push(FieldExpiration {
                    index,
                    point: expiration,
                });
                fe
            }
            FieldMaskOrIndex::Mask(mask) => {
                // Multiple fields by mask - count bits to determine array size
                let count = mask.count_ones();
                let mut fe = FieldExpirations::with_capacity(count as usize);

                let mut value = mask;
                while value != 0 {
                    let index = value.trailing_zeros();
                    fe.push(FieldExpiration {
                        index: index as u16,
                        point: expiration,
                    });
                    value &= value - 1;
                }
                fe
            }
        };

        let mut guard = self.spec_write();
        let ttl = guard.doc_table_mut().ttl as *mut ttl_table::TimeToLiveTable;

        // Safety: we initialized it above
        let ttl = unsafe { &mut *ttl };

        ttl.add(doc_id, fe);
    }

    /// Replace the [`IteratorsConfig`] that [`qctx`](TestContext::qctx) exposes
    /// as `QueryEvalCtx.config`.
    ///
    /// Allocates the `QueryEvalCtx` if it does not exist yet, so a later call
    /// to [`qctx`](TestContext::qctx) returns one already carrying the override.
    pub fn set_iterators_config(&mut self, config: IteratorsConfig) {
        // Ensure the `QueryEvalCtx` (and its `config` allocation) exists before
        // overwriting it.
        self.qctx();
        let alloc = self.qctx.get_mut().expect("qctx() just initialised this");
        // SAFETY: `alloc.config` was allocated by `Box::into_raw` in `qctx()`
        // and is exclusively owned by this `TestContext`.
        unsafe { *alloc.config = config };
    }

    /// Set the request deadline, or leave timeout checks unarmed when `skip_checks` is true.
    ///
    /// `timeout` is an absolute `CLOCK_MONOTONIC_RAW` deadline, matching
    /// `updateTime` and `TimedOut`. `{0, 0}` disables it only for the Rust
    /// trie-iterator timeout probe (what these tests exercise) — `TimedOut`
    /// and [`duration_from_redis_timespec`](rqe_iterators::utils::duration_from_redis_timespec)
    /// read it as already expired instead, since their "no timeout" sentinel
    /// is a value near `time_t::MAX`. `skip_checks` maps the removed
    /// `skipTimeoutChecks` state to an unarmed request timeout.
    pub fn set_search_time(&mut self, timeout: ffi::timespec, skip_checks: bool) {
        let request_timeout = self.timeout.get_or_insert_with(|| {
            // SAFETY: all-zero is the valid UNARMED representation. The active kind
            // and clock fields are initialized below before exposure through `sctx`.
            Box::new(unsafe { std::mem::zeroed::<ffi::QueryRequestLimits>() })
        });

        request_timeout.timeout.kind = if skip_checks {
            ffi::QueryRequestTimeoutKind_QUERY_REQUEST_TIMEOUT_UNARMED
        } else {
            ffi::QueryRequestTimeoutKind_QUERY_REQUEST_TIMEOUT_CLOCK_DEADLINE
        };

        // SAFETY: `request_timeout` and `self.sctx` are exclusively owned by this
        // context. When armed, `kind` selects the union's `clock` member. The boxed
        // timeout remains at a stable address until after `sctx` is freed.
        unsafe {
            if !skip_checks {
                request_timeout.timeout.source.clock.deadline = timeout;
                request_timeout.timeout.source.clock.counter = 0;
            }
            self.sctx.as_mut().limits = request_timeout.as_mut();
        }
    }

    /// Arm a blocked-client cycle whose cancellation marker is already
    /// published, which is what `buildPipelineAndExecute` selects for a
    /// background query under `ON_TIMEOUT FAIL` or `RETURN_STRICT`.
    ///
    /// Such a cycle carries no deadline, so a reader of the clock deadline sees
    /// nothing to enforce and only the marker says the client is gone.
    pub fn set_blocked_client_cancelled(&mut self) {
        let request_timeout = self.timeout.get_or_insert_with(|| {
            // SAFETY: all-zero is the valid UNARMED representation. The active kind
            // and the marker are initialized below before exposure through `sctx`.
            Box::new(unsafe { std::mem::zeroed::<ffi::QueryRequestLimits>() })
        });

        request_timeout.timeout.kind =
            ffi::QueryRequestTimeoutKind_QUERY_REQUEST_TIMEOUT_BLOCKED_CLIENT;

        // SAFETY: `request_timeout` and `self.sctx` are exclusively owned by this
        // context, and `kind` selects the union's marker member. The boxed limits
        // remain at a stable address until after `sctx` is freed.
        unsafe {
            request_timeout.timeout.source.blockedClientTimedOut = true;
            self.sctx.as_mut().limits = request_timeout.as_mut();
        }
    }

    /// Mark the given field of the given documents as expired.
    ///
    /// Sets the field expiration time to the past and the current query time
    /// to the future, so expiration checks will consider these fields expired.
    pub fn mark_index_expired(&mut self, ids: Vec<DocId>, field: FieldMaskOrIndex) {
        // Expiration time in the past
        let expiration = ffi::t_expirationTimePoint {
            tv_sec: 1,
            tv_nsec: 1,
        };

        for id in ids {
            self.ttl_add(id, field, expiration);
        }

        // Set the current time to the future so expiration checks see these as expired
        // SAFETY: self.sctx is a valid pointer created via NewSearchCtxC
        unsafe {
            self.sctx.as_mut().currentTime = ffi::t_expirationTimePoint {
                tv_sec: 100,
                tv_nsec: 100,
            };
        }
    }
}

/// Owns the lazily-built [`QueryEvalCtx`](ffi::QueryEvalCtx) returned by
/// [`TestContext::qctx`] together with the auxiliary structs its pointer fields
/// reference.
///
/// The `QueryEvalContext::new` safety contract requires every pointer field of
/// the `QueryEvalCtx` to be valid and non-null, so the fields that the
/// [`TestContext`]'s real `sctx`/`spec` don't already provide (`opts`,
/// `status`, `yieldRequestsP`, `config`) get their own backing allocations
/// here. All of them are released when the bundle is dropped.
struct QctxAlloc {
    qctx: *mut ffi::QueryEvalCtx,
    opts: *mut ffi::RSSearchOptions,
    status: *mut QueryError,
    yield_requests_p: *mut *mut rlookup::YieldRequest<'static>,
    config: *mut IteratorsConfig,
}

impl Drop for QctxAlloc {
    fn drop(&mut self) {
        // SAFETY: each pointer was allocated in `TestContext::qctx` with the
        // layout used here and is exclusively owned by this bundle. The `sctx`
        // and `docTable` pointers stored inside `*qctx` are not freed here; they
        // are owned by the `TestContext`.
        unsafe {
            drop(Box::from_raw(self.config));
            // The list itself belongs to whatever was evaluated through this
            // context, not to the allocation above: a node that yields a value
            // appends an entry, and an iterator that was actually built leaves
            // an owned key handle on it. Both are reclaimed here, as the query
            // AST's teardown does in production.
            let head = *self.yield_requests_p;
            if !head.is_null() {
                for i in 0..ffi::array_len_func(head.cast()) as usize {
                    let handle = (*head.add(i)).key_handle;
                    if !handle.is_null() {
                        // SAFETY: 1. This entry owns the live mock allocation for its key handle.
                        redis_mock::allocator::free_shim(handle.cast());
                    }
                }
                ffi::array_free(head.cast());
            }
            drop(Box::from_raw(self.yield_requests_p));
            drop(Box::from_raw(self.status));
            dealloc(self.opts.cast(), Layout::new::<ffi::RSSearchOptions>());
            dealloc(self.qctx.cast(), Layout::new::<ffi::QueryEvalCtx>());
        }
    }
}

impl Drop for TestContext {
    fn drop(&mut self) {
        // Serialize cleanup to avoid concurrent access to C global state.
        // This matches the lock acquired during creation.
        let _lock = CONTEXT_MUTEX.lock().unwrap();

        // The lazily-allocated `QueryEvalCtx` and its backing structs are freed
        // by `QctxAlloc`'s `Drop` when the `qctx` `OnceCell` is dropped after
        // this method returns; that is pure-Rust deallocation needing no lock.

        // Note: the wildcard inverted index is freed by IndexSpec_RemoveFromGlobals
        // below, via spec->existingDocs. No explicit free needed here.

        unsafe {
            ffi::SearchCtx_Free(self.sctx.as_ptr());
        }

        unsafe {
            // Use the main thread to free resources
            ffi::RSGlobalConfig.freeResourcesThread = false;
        }

        // Remove spec from globals (this may free associated indices)
        let guard = self.spec_read();
        unsafe {
            ffi::Indexes_RemoveSpecFromGlobals(guard.own_ref(), false);
        }
    }
}

/// Run `f` holding the lock the [`TestContext`] constructors take around C
/// global state, for a test that builds C structures of its own — an
/// [`ffi::TagIndex`] whose id comes from a plain non-atomic global, say.
///
/// The lock is not reentrant: call this *after* the constructor has
/// returned, never around one — and never let `f` own and drop a
/// [`TestContext`], whose [`Drop`] takes this same lock and would
/// self-deadlock the calling thread rather than merely fail.
pub fn with_c_globals_locked<T>(f: impl FnOnce() -> T) -> T {
    let lock = CONTEXT_MUTEX.lock().unwrap();
    let res = f();
    drop(lock);
    res
}

/// Guard object that manages globally allocated resources.
/// Uses libc::atexit to register a cleanup function that releases globally allocated resources
/// when the process exits, ensuring it's called exactly once after all tests complete.
pub struct GlobalGuard;

impl Default for GlobalGuard {
    // atexit() is only available on Linux.
    // This means means global resources are not cleaned up on non-Linux platforms.
    // It's not that bad as those are tests and the real goal here is to detect actual memory leaks
    // using Valgrind which is only available on Linux as well.
    #[cfg(target_os = "linux")]
    fn default() -> Self {
        use std::sync::atomic::{AtomicBool, Ordering};

        static REGISTERED: AtomicBool = AtomicBool::new(false);

        // Register cleanup function exactly once using atexit
        if !REGISTERED.swap(true, Ordering::SeqCst) {
            extern "C" fn cleanup() {
                unsafe {
                    // specDict_g is allocated when calling Indexes_Init()
                    if !ffi::specDict_g.is_null() {
                        ffi::RS_dictRelease(ffi::specDict_g);
                    }
                }

                unsafe {
                    // specIdDict_g is allocated when calling Indexes_Init()
                    if !ffi::specIdDict_g.is_null() {
                        ffi::RS_dictRelease(ffi::specIdDict_g);
                    }
                }

                unsafe {
                    // SchemaPrefixes_g is allocated when calling Indexes_Init()
                    if !ffi::SchemaPrefixes_g.is_null() {
                        ffi::SchemaPrefixes_Free(ffi::SchemaPrefixes_g);
                    }
                }

                unsafe {
                    // DefaultStopWordList is allocated when calling IndexSpec_ParseC()
                    stopwords_ffi::StopWordList_FreeGlobals();
                }

                // NA_rstr (the IndexError default key) is lazily allocated the
                // first time a spec's IndexError is initialized.
                //
                // SAFETY: `IndexError_GlobalCleanup` takes no arguments and
                // internally null-checks `NA_rstr`, so it is sound to call whether
                // or not a spec was ever created, and is idempotent. It runs at
                // process exit, after every `TestContext` has been dropped, so
                // nothing else references the string.
                unsafe {
                    ffi::IndexError_GlobalCleanup();
                }
            }

            unsafe {
                libc::atexit(cleanup);
            }
        }

        Self
    }

    #[cfg(not(target_os = "linux"))]
    fn default() -> Self {
        Self {}
    }
}
