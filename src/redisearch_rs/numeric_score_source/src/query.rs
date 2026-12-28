/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Build a [`NumericTopKIterator`] for a query, over an in-memory or an on-disk
//! index, and lower it to an owning [`CRQEIterator`] handle.

use std::{
    cmp::Ordering,
    ffi::c_void,
    ptr::NonNull,
    sync::{Arc, OnceLock},
};

use document_metadata::OwnedDocumentMetadata;
use ffi::{
    DocTable, DocTable_Borrow, DocTable_ForEachLiveIdUntil, DocTable_IsVisible, RedisSearchCtx,
};
use field::FieldFilterContext;
use inverted_index::NumericFilter;
use rqe_core::{DocId, FieldIndex};
use rqe_iterators::{
    Empty, FieldExpirationChecker,
    c2rust::CRQEIterator,
    interop::RQEIteratorWrapper,
    interop::patch_vtable,
    utils::{AnyTimeoutContext, CANDIDATE_TIMEOUT_CHECK_GRANULARITY},
};
use search_disk::SearchDiskHandle;
use sorting_vector::RSSortingVector;
use top_k::ScoreOrdering;
use value::Value;

use crate::{
    DiskRangeIndex, DocValidity, HeapReserveError, NumericOptimizerMode, NumericOrder,
    NumericRangeIndex, NumericTopKIterator, TieBreakComparator, UnscoredLiveDocsFn,
    new_numeric_top_k_over, new_numeric_top_k_with_order, range_iterator::NumericTreeRef,
};

/// Multi-key sorting and missing-value parameters for
/// [`new_numeric_top_k_query_iterator_with_sort`].
#[derive(Debug, Clone, Copy, Default)]
pub struct NumericTopKSortSpec<'a> {
    /// Bitmask of sort directions (bit 0 = primary numeric key, bit `i + 1` =
    /// tie-break key `i`; set = ASC, clear = DESC), matching `PLN_ArrangeStep::sortAscMap`.
    pub sort_asc_map: u64,
    /// Sorting-vector slot indices for the keys following the primary numeric key.
    pub tie_break_sort_idx: &'a [i16],
    /// When `true` (unbounded whole-field walk), fill remaining heap slots with
    /// matching documents that lack a value for the primary numeric sort field.
    pub collect_missing: bool,
}

/// Breaks ties on the primary numeric key by reading secondary `SORTABLE` keys
/// from each document's [`RSSortingVector`] in the index's [`DocTable`].
#[derive(Clone)]
struct DocTableTieBreaker {
    docs: *const DocTable,
    sort_asc_map: u64,
    tie_break_keys: Option<Arc<[i16]>>,
}

// SAFETY: `docs` points to the index's `DocTable`, which is accessed only under
// the index spec read lock during collection (`RawTopK` invariant 3 keeps the
// heap empty outside collection).
unsafe impl Send for DocTableTieBreaker {}

impl DocTableTieBreaker {
    fn sort_key_value(dmd: &OwnedDocumentMetadata, sort_idx: i16) -> Option<&Value> {
        let idx = usize::try_from(sort_idx).ok()?;
        // SAFETY: `dmd.sortVector` is initialized within `dmd`, and `ffi::RSSortingVector`
        // and `sorting_vector::RSSortingVector` have identical layout (the C type is generated
        // from the Rust type).
        let sv = unsafe {
            (&raw const dmd.sortVector)
                .cast::<RSSortingVector>()
                .as_ref()
        }
        .expect("dmd.sortVector is non-null");
        let val = sv.get(idx)?;
        if matches!(&**val, Value::Null) {
            None
        } else {
            Some(&**val)
        }
    }
}

impl TieBreakComparator for DocTableTieBreaker {
    fn cmp_tie_break(&self, a: DocId, b: DocId) -> Ordering {
        let Some(ref keys) = self.tie_break_keys else {
            return Ordering::Equal;
        };
        // SAFETY: `self.docs` is valid for the lifetime of the iterator and
        // `cmp_tie_break` is only called during collection under the read lock.
        let dmd_a = NonNull::new(unsafe { DocTable_Borrow(self.docs, a) }.cast_mut()).map(|p| {
            // SAFETY: `DocTable_Borrow` returned a live owned borrow of a document metadata
            // entry, which `OwnedDocumentMetadata` releases on drop.
            unsafe { OwnedDocumentMetadata::from_raw(p) }
        });
        // SAFETY: `self.docs` is valid for the lifetime of the iterator and
        // `cmp_tie_break` is only called during collection under the read lock.
        let dmd_b = NonNull::new(unsafe { DocTable_Borrow(self.docs, b) }.cast_mut()).map(|p| {
            // SAFETY: `DocTable_Borrow` returned a live owned borrow of a document metadata
            // entry, which `OwnedDocumentMetadata` releases on drop.
            unsafe { OwnedDocumentMetadata::from_raw(p) }
        });

        for (i, &sort_idx) in keys.iter().enumerate() {
            let val_a = dmd_a
                .as_ref()
                .and_then(|d| Self::sort_key_value(d, sort_idx));
            let val_b = dmd_b
                .as_ref()
                .and_then(|d| Self::sort_key_value(d, sort_idx));
            match (val_a, val_b) {
                (None, None) => continue,
                (Some(_), None) => return Ordering::Less,
                (None, Some(_)) => return Ordering::Greater,
                (Some(va), Some(vb)) => {
                    // `resolveTieBreakKeys` excludes non-scalar JSON tie-break keys, so every
                    // tie-break slot holds homogeneous scalar values and cannot trigger a
                    // number-to-string conversion error.
                    let ord = value::comparison::compare_with_query_error(va, vb, None);
                    if ord != Ordering::Equal {
                        let ascending = (self.sort_asc_map & (1u64 << (i + 1))) != 0;
                        return if ascending { ord } else { ord.reverse() };
                    }
                }
            }
        }
        Ordering::Equal
    }
}

/// Build the numeric top-k iterator for a query on `sctx`'s index, and lower it
/// to an owning [`CRQEIterator`] handle.
///
/// Wraps [`crate::new_numeric_top_k`], skipping documents the doc table hides,
/// checking `field_filter` for expired values and reading the query deadline
/// from `sctx`. Reduces to [`Empty`] when `k == 0` or `child` can never match.
/// The returned iterator has no `SkipTo` callback.
///
/// # Errors
///
/// Returns [`HeapReserveError`], holding `child`, when the heap's initial
/// reservation fails.
///
/// # Safety
///
/// 1. `sctx` is [valid] for a [`RedisSearchCtx`] with a [valid] `spec`, both
///    outliving the returned iterator at a stable address. The request timeout
///    reached through `sctx.limits` must also remain valid at a stable address
///    until the iterator is dropped. Timeout source changes and deadline writes
///    may happen only between probes; only the blocked-client flag may change
///    concurrently.
/// 2. `tree` outlives the returned iterator.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[expect(clippy::too_many_arguments, reason = "one parameter per query input")]
pub unsafe fn new_numeric_top_k_query_iterator<'index>(
    sctx: NonNull<RedisSearchCtx>,
    tree: NumericTreeRef<'index>,
    filter: NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    child: Option<CRQEIterator>,
    field_filter: FieldFilterContext,
) -> Result<CRQEIterator, HeapReserveError> {
    let sort_spec = NumericTopKSortSpec {
        sort_asc_map: u64::from(filter.ascending),
        tie_break_sort_idx: &[],
        collect_missing: false,
    };
    // SAFETY: 1. by 1. 2. by 2.
    unsafe {
        new_numeric_top_k_query_iterator_with_sort(
            sctx,
            tree,
            filter,
            k,
            num_docs,
            mode,
            child,
            field_filter,
            &sort_spec,
        )
    }
}

/// Like [`new_numeric_top_k_query_iterator`], with multi-key tie-break
/// comparators and optional missing-value collection configured by `sort_spec`.
///
/// # Errors
///
/// Returns [`HeapReserveError`], holding `child`, when the heap's initial
/// reservation fails.
///
/// # Safety
///
/// 1. `sctx` satisfies precondition 1 of [`new_numeric_top_k_query_iterator`].
/// 2. `tree` satisfies precondition 2 of [`new_numeric_top_k_query_iterator`].
#[expect(clippy::too_many_arguments, reason = "one parameter per query input")]
pub unsafe fn new_numeric_top_k_query_iterator_with_sort<'index>(
    sctx: NonNull<RedisSearchCtx>,
    tree: NumericTreeRef<'index>,
    filter: NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    child: Option<CRQEIterator>,
    field_filter: FieldFilterContext,
    sort_spec: &NumericTopKSortSpec<'_>,
) -> Result<CRQEIterator, HeapReserveError> {
    // The sort field is a single index, never a mask: no wide-schema flag.
    // SAFETY: guaranteed by 1.
    let expiration = unsafe { FieldExpirationChecker::new(sctx, field_filter, 0) };
    // SAFETY: guaranteed by 1.
    let timeout =
        unsafe { AnyTimeoutContext::from_sctx(sctx, CANDIDATE_TIMEOUT_CHECK_GRANULARITY) };

    // SAFETY: guaranteed by 1.
    let spec = unsafe { sctx.as_ref() }.spec;
    debug_assert!(!spec.is_null(), "sctx.spec must be non-null");
    // SAFETY: guaranteed by 1.
    let docs = unsafe { &raw const (*spec).docs };
    // SAFETY: 1 keeps the doc table valid for the iterator's lifetime.
    let validity = move |doc_id| unsafe { DocTable_IsVisible(docs, doc_id) };

    let tie_break_keys = (!sort_spec.tie_break_sort_idx.is_empty())
        .then(|| Arc::<[i16]>::from(sort_spec.tie_break_sort_idx));
    let num_tie_break_keys = tie_break_keys.as_ref().map_or(0, |keys| keys.len());
    let last_ascending = (sort_spec.sort_asc_map & (1u64 << num_tie_break_keys)) != 0;
    let order = NumericOrder::with_tie_break(
        filter.ascending,
        last_ascending,
        DocTableTieBreaker {
            docs,
            sort_asc_map: sort_spec.sort_asc_map,
            tie_break_keys,
        },
    );
    let unscored_live_docs = sort_spec.collect_missing.then(|| {
        let f: UnscoredLiveDocsFn = Box::new(move |heap_count, visit| {
            // SAFETY: 1 keeps `docs` valid for the iterator's lifetime under the spec read lock.
            // `DocTable.size` is 1-based (`NewDocTable` starts it at 1), so live count is `size - 1`.
            let live_docs = unsafe { (*docs).size }.saturating_sub(1);
            if heap_count >= live_docs {
                return;
            }
            struct VisitCtx<'a> {
                visit: &'a mut dyn FnMut(DocId) -> bool,
            }
            unsafe extern "C" fn on_live_doc(ctx: *mut c_void, doc_id: DocId) -> bool {
                // SAFETY: `ctx` points to `VisitCtx` on the stack of `DocTable_ForEachLiveIdUntil`.
                let state = unsafe { &mut *ctx.cast::<VisitCtx<'_>>() };
                (state.visit)(doc_id)
            }
            let mut ctx = VisitCtx { visit };
            // SAFETY: `docs` is valid under the read lock; `on_live_doc` only touches `ctx`.
            unsafe {
                DocTable_ForEachLiveIdUntil(
                    docs,
                    Some(on_live_doc),
                    (&raw mut ctx).cast::<c_void>(),
                );
            }
        });
        f
    });

    let reduced = new_numeric_top_k_with_order(
        tree,
        filter,
        k,
        num_docs,
        mode,
        order,
        unscored_live_docs,
        validity,
        expiration,
        timeout,
        child,
    )?;
    Ok(box_reduced(reduced))
}

/// Error of [`new_disk_numeric_top_k_query_iterator`].
pub enum DiskNumericTopKError {
    /// The disk backend could not provide the sort field's ranges.
    Ranges {
        /// Why the backend failed.
        message: String,
        /// The filter child, handed back untouched.
        child: Option<CRQEIterator>,
    },
    /// The heap's initial reservation failed.
    HeapReserve(HeapReserveError),
}

impl DiskNumericTopKError {
    /// The filter child, handed back untouched.
    pub fn into_child(self) -> Option<CRQEIterator> {
        match self {
            Self::Ranges { child, .. } => child,
            Self::HeapReserve(err) => err.child,
        }
    }
}

/// The query inputs needed by the disk backend to build numeric top-k.
pub struct DiskNumericTopKRequest {
    /// The query context, including the disk index and its read view.
    pub sctx: NonNull<RedisSearchCtx>,
    /// The sort field, direction, and optional range restriction.
    pub filter: NumericFilter,
    /// Maximum number of documents to retain.
    pub k: usize,
    /// Number of documents in the index, used by the score source.
    pub num_docs: usize,
    /// Strategy selected by the query optimizer.
    pub mode: NumericOptimizerMode,
    /// The filter iterator, if the plan needs one.
    pub child: Option<CRQEIterator>,
    /// The expiration predicate for the sort field.
    pub field_filter: FieldFilterContext,
}

impl DiskNumericTopKRequest {
    /// Build the query iterator over a backend's numeric ranges and visibility predicate.
    ///
    /// The range provider must use [`Self::filter`], including its field, bounds and sort direction.
    ///
    /// # Errors
    /// Returns [`HeapReserveError`], with the original filter child, if the heap allocation fails.
    ///
    /// # Safety
    /// The caller must satisfy the preconditions of [`new_disk_numeric_top_k_query_iterator`].
    /// All data borrowed by `ranges` or `validity` must remain valid until the returned
    /// [`CRQEIterator`] is dropped, because that handle erases their Rust lifetimes.
    /// Both inputs must be safe to use after releasing the spec read lock. The ranges must
    /// use the query's disk read view and honor [`rqe_iterators::RQEIterator::Suspended`]
    /// when the query suspends across lock releases. Both inputs must also be safe to
    /// resume, use and drop if the query moves to another worker after suspension.
    pub unsafe fn build<'index>(
        self,
        ranges: impl NumericRangeIndex<'index> + 'index,
        validity: impl DocValidity + 'index,
    ) -> Result<CRQEIterator, HeapReserveError> {
        // The sort field is a single index, never a mask.
        // SAFETY: the request's context and timeout outlive the iterator by the caller's contract.
        let expiration = unsafe { FieldExpirationChecker::new(self.sctx, self.field_filter, 0) };
        // SAFETY: same context and timeout lifetime as above.
        let timeout =
            unsafe { AnyTimeoutContext::from_sctx(self.sctx, CANDIDATE_TIMEOUT_CHECK_GRANULARITY) };
        let reduced = new_numeric_top_k_over(
            ranges,
            self.k,
            self.num_docs,
            self.mode,
            validity,
            expiration,
            timeout,
            self.child,
        )?;
        Ok(box_reduced(reduced))
    }
}

/// A constructor registered by the disk backend. Its caller satisfies the safety contract of
/// [`new_disk_numeric_top_k_query_iterator`]. On failure it returns the original filter child.
pub type DiskNumericTopKFactory =
    unsafe fn(DiskNumericTopKRequest) -> Result<CRQEIterator, DiskNumericTopKError>;

static DISK_NUMERIC_TOP_K_FACTORY: OnceLock<DiskNumericTopKFactory> = OnceLock::new();

/// Install the disk backend's constructor during module initialization.
///
/// # Panics
/// Panics if a constructor is already registered.
///
/// # Safety
/// For every request that satisfies [`new_disk_numeric_top_k_query_iterator`]'s preconditions,
/// `factory` must return an iterator valid through its destruction or return the original
/// filter child in the error. The returned iterator must satisfy the suspension and worker
/// migration requirements of [`DiskNumericTopKRequest::build`]. Calls to `factory` can run
/// concurrently on different workers. It must open readers without performing disk I/O under
/// the spec read lock.
pub unsafe fn register_disk_numeric_top_k_factory(factory: DiskNumericTopKFactory) {
    DISK_NUMERIC_TOP_K_FACTORY
        .set(factory)
        .expect("the disk numeric top-k factory can only be registered once");
}

/// Build numeric top-k for a disk-backed query.
///
/// When a backend registered a [`DiskNumericTopKFactory`], it supplies the ranges and visibility.
/// Otherwise use the [`rqe_iterators::SearchEnterpriseIterators`] range provider.
///
/// # Errors
/// Returns [`DiskNumericTopKError`], holding `child`, when the backend cannot provide the
/// field's ranges or the heap's initial reservation fails.
///
/// # Safety
/// `sctx` satisfies precondition 1 of [`new_numeric_top_k_query_iterator`]. Its disk spec and
/// query view must be non-null and outlive the returned iterator. Call while holding the index
/// spec read lock. When using the fallback, satisfy the exclusivity and registration requirements
/// of [`SearchDiskHandle::numeric_ranges`] for the lifetime of the returned iterator.
pub unsafe fn new_disk_numeric_top_k_query_iterator(
    sctx: NonNull<RedisSearchCtx>,
    filter: NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    child: Option<CRQEIterator>,
    field_filter: FieldFilterContext,
) -> Result<CRQEIterator, DiskNumericTopKError> {
    let request = DiskNumericTopKRequest {
        sctx,
        filter,
        k,
        num_docs,
        mode,
        child,
        field_filter,
    };
    if let Some(factory) = DISK_NUMERIC_TOP_K_FACTORY.get() {
        // SAFETY: the caller meets the registered factory's context and read-lock requirements.
        return unsafe { factory(request) };
    }

    // SAFETY: the caller guarantees the context and its spec are live.
    let sctx_ref = unsafe { sctx.as_ref() };
    // SAFETY: the caller guarantees a live spec under its read lock.
    let disk_spec = unsafe { (*sctx_ref.spec).diskSpec };
    let view = NonNull::new(sctx_ref.diskQueryView).expect("sctx.diskQueryView is non-null");
    let field_index: FieldIndex = filter.field_index;

    // SAFETY: the caller guarantees the disk spec outlives any returned iterator.
    let disk = unsafe { SearchDiskHandle::new(disk_spec) }.expect("sctx.spec.diskSpec is non-null");
    // SAFETY: the caller holds the spec read lock and guarantees the disk spec and view lifetimes.
    let ranges = match unsafe { disk.numeric_ranges(field_index, &filter, view) } {
        Ok(ranges) => DiskRangeIndex::new(ranges),
        Err(err) => {
            return Err(DiskNumericTopKError::Ranges {
                message: err.to_string(),
                child: request.child,
            });
        }
    };

    // SAFETY: the caller keeps the disk spec live. The deletion probe uses an opaque handle
    // and does not create another Rust reference to the spec borrowed by the range provider.
    let deletions =
        unsafe { SearchDiskHandle::new(disk_spec) }.expect("sctx.spec.diskSpec is non-null");
    let validity = move |doc_id| !deletions.doc_id_deleted(doc_id);
    // SAFETY: the caller guarantees the context, timeout, disk spec and query view lifetimes.
    unsafe { request.build(ranges, validity) }.map_err(DiskNumericTopKError::HeapReserve)
}

/// Box a reduced numeric top-k into an owning [`CRQEIterator`] handle with its
/// `SkipTo` callback unset.
fn box_reduced<'index, V: DocValidity, R: NumericRangeIndex<'index>, O: ScoreOrdering>(
    reduced: Option<
        NumericTopKIterator<
            'index,
            V,
            FieldExpirationChecker,
            AnyTimeoutContext,
            CRQEIterator,
            R,
            O,
        >,
    >,
) -> CRQEIterator {
    let Some(it) = reduced else {
        return CRQEIterator::from_rust_leaf(Empty);
    };
    let ptr = if it.child().is_some() {
        // `ProfileChildren` lets `FT.PROFILE` recurse into the filter subtree.
        RQEIteratorWrapper::boxed_new_compound(it)
    } else {
        RQEIteratorWrapper::boxed_new(it)
    };
    // Top-k yields in score order, so it cannot seek by doc id.
    // SAFETY: 1. `ptr` comes from an `RQEIteratorWrapper` constructor.
    // 2. It has no other alias.
    unsafe { patch_vtable(ptr, |h| h.SkipTo = None) };
    // SAFETY: 1. and 2. `ptr` comes from an `RQEIteratorWrapper` constructor
    // and nothing else owns it. 3. and 4. The constructor installed every
    // required callback; `SkipTo` is optional.
    unsafe { CRQEIterator::new(ptr) }
}
