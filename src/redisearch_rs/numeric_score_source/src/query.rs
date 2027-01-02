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

use std::{cmp::Ordering, ffi::c_void, ptr::NonNull, sync::Arc};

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
    DiskRangeIndex, DocValidity, HeapReserveError, NoTieBreak, NumericOptimizerMode, NumericOrder,
    NumericRangeBound, NumericRangeIndex, NumericTopKIterator, TieBreakComparator,
    UnscoredLiveDocsFn, new_numeric_top_k_over_with_order, new_numeric_top_k_with_order,
    range_iterator::NumericTreeRef,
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
            None,
        )
    }
}

/// Like [`new_numeric_top_k_query_iterator`], with multi-key tie-break
/// comparators, optional missing-value collection configured by `sort_spec`,
/// and an optional lifted keyset-union filter.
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
    union_filter: Option<(Box<[NumericRangeBound]>, Option<CRQEIterator>)>,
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
        union_filter,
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

/// [`new_numeric_top_k_query_iterator`] for an index backed by search-on-disk,
/// reading the sort field through
/// [`SearchEnterpriseIterators::numeric_ranges_on_disk`](rqe_iterators::SearchEnterpriseIterators::numeric_ranges_on_disk).
///
/// The sort field is `filter.field_index`. Deletions are checked against the
/// disk index's deletion set rather than the doc table, which a disk index does
/// not fill: the disk readers still yield deleted documents until GC reclaims
/// them.
///
/// # Errors
///
/// Returns [`DiskNumericTopKError`], holding `child`, when the disk backend
/// cannot provide the field's ranges or the heap's initial reservation fails.
///
/// # Safety
///
/// 1. `sctx` satisfies precondition 1 of [`new_numeric_top_k_query_iterator`],
///    with a non-null `spec.diskSpec` and `diskQueryView` that stay valid for
///    the returned iterator's lifetime, and no other live Rust reference to the
///    disk spec.
pub unsafe fn new_disk_numeric_top_k_query_iterator(
    sctx: NonNull<RedisSearchCtx>,
    filter: NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    child: Option<CRQEIterator>,
    field_filter: FieldFilterContext,
) -> Result<CRQEIterator, DiskNumericTopKError> {
    // SAFETY: 1. by 1.
    unsafe {
        new_disk_numeric_top_k_query_iterator_with_union(
            sctx,
            filter,
            k,
            num_docs,
            mode,
            child,
            field_filter,
            None,
        )
    }
}

/// Like [`new_disk_numeric_top_k_query_iterator`], with an optional lifted
/// keyset-union filter.
///
/// # Errors
///
/// Returns [`DiskNumericTopKError`], holding `child`, when the disk backend
/// cannot provide the field's ranges or the heap's initial reservation fails.
///
/// # Safety
///
/// 1. `sctx` satisfies precondition 1 of [`new_disk_numeric_top_k_query_iterator`].
#[expect(clippy::too_many_arguments, reason = "one parameter per query input")]
pub unsafe fn new_disk_numeric_top_k_query_iterator_with_union(
    sctx: NonNull<RedisSearchCtx>,
    filter: NumericFilter,
    k: usize,
    num_docs: usize,
    mode: NumericOptimizerMode,
    child: Option<CRQEIterator>,
    field_filter: FieldFilterContext,
    union_filter: Option<(Box<[NumericRangeBound]>, Option<CRQEIterator>)>,
) -> Result<CRQEIterator, DiskNumericTopKError> {
    // SAFETY: guaranteed by 1.
    let sctx_ref = unsafe { sctx.as_ref() };
    debug_assert!(!sctx_ref.spec.is_null(), "sctx.spec must be non-null");
    // SAFETY: guaranteed by 1.
    let disk_spec = unsafe { (*sctx_ref.spec).diskSpec };
    let view = NonNull::new(sctx_ref.diskQueryView).expect("sctx.diskQueryView must be non-null");
    let field_index: FieldIndex = filter.field_index;

    // SAFETY: guaranteed by 1.
    let disk = unsafe { SearchDiskHandle::new(disk_spec) }.expect("sctx.spec.diskSpec is non-null");
    // SAFETY: guaranteed by 1; a disk-backed spec always has the enterprise
    // iterators registered.
    let ranges = match unsafe { disk.numeric_ranges(field_index, &filter, view) } {
        Ok(ranges) => DiskRangeIndex::new(ranges),
        Err(err) => {
            return Err(DiskNumericTopKError::Ranges {
                message: err.to_string(),
                child,
            });
        }
    };

    // The sort field is a single index, never a mask: no wide-schema flag.
    // SAFETY: guaranteed by 1.
    let expiration = unsafe { FieldExpirationChecker::new(sctx, field_filter, 0) };
    // SAFETY: guaranteed by 1.
    let timeout =
        unsafe { AnyTimeoutContext::from_sctx(sctx, CANDIDATE_TIMEOUT_CHECK_GRANULARITY) };
    // SAFETY: valid for the iterator's lifetime by 1. This handle aliases the
    // `&mut` the provider holds, as every disk iterator of one query aliases the
    // others' over the same spec: it is an opaque C handle that Rust never reads
    // or writes through, and only C dereferences it.
    let deletions =
        unsafe { SearchDiskHandle::new(disk_spec) }.expect("sctx.spec.diskSpec is non-null");
    let validity = move |doc_id| !deletions.doc_id_deleted(doc_id);

    let reduced = new_numeric_top_k_over_with_order(
        ranges,
        k,
        num_docs,
        mode,
        NumericOrder::<NoTieBreak>::single_key(filter.ascending),
        None,
        union_filter,
        validity,
        expiration,
        timeout,
        child,
    )
    .map_err(DiskNumericTopKError::HeapReserve)?;
    Ok(box_reduced(reduced))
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
    unsafe {
        patch_vtable(ptr, |h| {
            h.SkipTo = None;
            h.SkipToWithThreshold = None;
        })
    };
    // SAFETY: 1. and 2. `ptr` comes from an `RQEIteratorWrapper` constructor
    // and nothing else owns it. 3. and 4. The constructor installed every
    // required callback; `SkipTo` is optional.
    unsafe { CRQEIterator::new(ptr) }
}
