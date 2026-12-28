/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`new_numeric_top_k_query_iterator`] against a real doc table and numeric
//! range tree.
//!
//! Disabled under Miri, which cannot execute the C library `TestContext`
//! calls into.
#![cfg(not(miri))]

use field::{FieldExpirationPredicate, FieldFilterContext, FieldMaskOrIndex};
use index_result::RSIndexResult;
use inverted_index::NumericFilter;
use numeric_score_source::{
    DiskRangeIndex, NumericOptimizerMode, new_numeric_top_k_query_iterator,
    query::{
        DiskNumericTopKError, DiskNumericTopKRequest, new_disk_numeric_top_k_query_iterator,
        register_disk_numeric_top_k_factory,
    },
    range_iterator::NumericTreeRef,
};
use rqe_core::DocId;
use rqe_iterators::{
    Empty, IteratorType, RQEIterator, RQEIteratorError, c2rust::CRQEIterator,
    id_list::IdListSorted, utils::CANDIDATE_TIMEOUT_CHECK_GRANULARITY,
};
use rqe_iterators_test_utils::{GlobalGuard, TestContext};
use slots_tracker::SlotRange;

use super::disk::MockDiskRanges;

/// The cluster slot of the `{a}` hash tag.
const SLOT_A: u16 = 15495;

/// A numeric index with a document for each doc table visibility state.
struct VisibilityFixture {
    _guard: GlobalGuard,
    context: TestContext,
    /// In slot A, added before the slot's pending deletion: hidden.
    hidden: DocId,
    /// In another slot: visible.
    other_slot: DocId,
    /// In slot A, added after the slot's pending deletion: visible.
    new_in_slot: DocId,
    /// Deleted from the doc table, but still in the numeric index.
    deleted: DocId,
}

impl VisibilityFixture {
    fn new() -> Self {
        let _guard = GlobalGuard::default();
        // The ids the documents get, in the order they are added below.
        let (hidden, other_slot, new_in_slot, deleted) = (1, 2, 3, 4);
        let records = [
            (hidden, 1.0),
            (other_slot, 3.0),
            (new_in_slot, 2.0),
            (deleted, 0.0),
        ]
        .into_iter()
        .map(|(id, value)| RSIndexResult::build_numeric(value).doc_id(id).build());
        let context = TestContext::numeric(records, false);

        assert_eq!(context.add_document("{a}old"), hidden);
        assert_eq!(context.add_document("{b}live"), other_slot);
        context.add_pending_slot_deletion(SlotRange {
            start: SLOT_A,
            end: SLOT_A,
        });
        assert_eq!(context.add_document("{a}new"), new_in_slot);
        assert_eq!(context.add_document("{b}deleted"), deleted);
        context.delete_document(deleted);

        let fixture = Self {
            _guard,
            context,
            hidden,
            other_slot,
            new_in_slot,
            deleted,
        };
        assert!(!fixture.context.is_visible(fixture.hidden));
        assert!(fixture.context.is_visible(fixture.other_slot));
        assert!(fixture.context.is_visible(fixture.new_in_slot));
        assert!(!fixture.context.is_visible(fixture.deleted));
        fixture
    }

    /// [`top_k`] over the fixture's three indexed documents.
    fn top_k(&self, k: usize, child: Option<CRQEIterator>) -> CRQEIterator {
        top_k(&self.context, 3, k, child)
    }

    /// A sorted id list over the hidden, other-slot and deleted documents.
    fn id_list_child(&self) -> CRQEIterator {
        let ids = vec![self.hidden, self.other_slot, self.deleted];
        CRQEIterator::from_rust_leaf(IdListSorted::new(ids))
    }
}

/// Build an ascending numeric top-k over the whole field of `context`, which
/// holds `num_docs` documents, keeping the first `k` that `child` matches.
fn top_k(
    context: &TestContext,
    num_docs: usize,
    k: usize,
    child: Option<CRQEIterator>,
) -> CRQEIterator {
    let field_index = context.field_spec().index;
    let filter = NumericFilter {
        min: f64::NEG_INFINITY,
        max: f64::INFINITY,
        min_inclusive: true,
        max_inclusive: true,
        ascending: true,
        field_index,
        ..Default::default()
    };
    let field_filter = FieldFilterContext {
        field: FieldMaskOrIndex::Index(field_index),
        predicate: FieldExpirationPredicate::Default,
    };
    // SAFETY: 1. The test context owns the tree, at a stable address, and it
    // outlives the iterator. 2. `numeric_range_tree` copies the owner's
    // pointer. 3. Nothing mutates the tree while the test reads it.
    let tree = unsafe { NumericTreeRef::from_raw(context.numeric_range_tree()) };
    // SAFETY: 1. The test context owns the search context, its spec and its
    // request timeout, which outlive the iterator unchanged. 2. As above.
    unsafe {
        new_numeric_top_k_query_iterator(
            context.sctx,
            tree,
            filter,
            k,
            num_docs,
            NumericOptimizerMode::PartialRange,
            child,
            field_filter,
        )
    }
    .expect("the heap is reserved")
}

/// Read every document `it` yields.
fn read_all(it: &mut CRQEIterator) -> Vec<DocId> {
    let mut ids = Vec::new();
    while let Some(result) = it.read().expect("the read succeeds") {
        ids.push(result.doc_id);
    }
    ids
}

#[test]
fn unfiltered_skips_documents_the_doc_table_hides() {
    let fixture = VisibilityFixture::new();
    let mut it = fixture.top_k(2, None);
    assert_eq!(it.type_, IteratorType::Optimus);
    assert!(it.SkipTo.is_none());
    // Only a filter child gives the profiler a subtree to recurse into.
    assert!(it.ProfileChildren.is_none());
    assert_eq!(read_all(&mut it), [fixture.new_in_slot, fixture.other_slot]);
}

#[test]
fn filtered_skips_documents_the_doc_table_hides_when_profiled() {
    let fixture = VisibilityFixture::new();
    let it = fixture.top_k(1, Some(fixture.id_list_child()));
    assert_eq!(it.type_, IteratorType::Optimus);
    assert!(it.SkipTo.is_none());

    assert!(
        it.ProfileChildren.is_some(),
        "the filter child can be profiled"
    );
    let mut it = it.profile_children();
    assert!(it.ProfileChildren.is_none());
    assert!(it.SkipTo.is_none());
    assert_eq!(read_all(&mut it), [fixture.other_slot]);
}

#[test]
fn reductions_to_empty_yield_nothing() {
    let fixture = VisibilityFixture::new();

    let mut it = fixture.top_k(1, Some(CRQEIterator::from_rust_leaf(Empty)));
    assert_eq!(it.type_, IteratorType::Empty);
    assert!(read_all(&mut it).is_empty());

    let mut it = fixture.top_k(0, Some(fixture.id_list_child()));
    assert_eq!(it.type_, IteratorType::Empty);
    assert!(read_all(&mut it).is_empty());
}

#[test]
fn huge_k_skips_documents_the_doc_table_hides() {
    let fixture = VisibilityFixture::new();
    let mut it = fixture.top_k(usize::MAX, Some(fixture.id_list_child()));
    assert_eq!(it.type_, IteratorType::Optimus);
    assert_eq!(read_all(&mut it), [fixture.other_slot]);
}

#[test]
fn expired_sort_field_values_take_no_top_k_slot() {
    let mut fixture = VisibilityFixture::new();
    let field_index = fixture.context.field_spec().index;
    fixture.context.mark_index_expired(
        vec![fixture.new_in_slot],
        FieldMaskOrIndex::Index(field_index),
    );
    let mut it = fixture.top_k(2, None);
    assert_eq!(read_all(&mut it), [fixture.other_slot]);
}

#[test]
fn an_expired_request_deadline_stops_the_scan() {
    let _guard = GlobalGuard::default();
    // Enough candidates for the scan to reach a deadline probe.
    let num_docs = u64::from(CANDIDATE_TIMEOUT_CHECK_GRANULARITY) * 3;
    let records =
        (1..=num_docs).map(|id| RSIndexResult::build_numeric(id as f64).doc_id(id).build());
    let mut context = TestContext::numeric(records, false);
    for id in 1..=num_docs {
        assert_eq!(context.add_document(&format!("doc{id}")), id);
    }
    // A deadline long past on the monotonic clock.
    context.set_search_time(
        ffi::timespec {
            tv_sec: 1,
            tv_nsec: 0,
        },
        false,
    );

    let mut it = top_k(&context, num_docs as usize, num_docs as usize, None);
    let mut read = 0;
    let stopped = loop {
        match it.read() {
            Ok(Some(_)) => read += 1,
            Ok(None) => break false,
            Err(RQEIteratorError::Stopped) => break true,
            Err(err) => panic!("unexpected error {err}"),
        }
    };
    assert!(
        stopped,
        "the scan ignored the deadline after {read} documents"
    );
    assert!(read < num_docs);
}

#[test]
fn registered_disk_factory_builds_top_k_and_returns_the_child_on_error() {
    unsafe fn factory(
        request: DiskNumericTopKRequest,
    ) -> Result<CRQEIterator, DiskNumericTopKError> {
        if request.k == 3 {
            return Err(DiskNumericTopKError::Ranges {
                message: "ranges unavailable".to_owned(),
                child: request.child,
            });
        }

        let entries = [(1, 6.0), (2, 5.0), (3, 2.0), (4, 4.0), (5, 8.0)];
        let (ranges, _) = MockDiskRanges::new(&entries, 2, request.filter);
        // SAFETY: the request context outlives the returned iterator. The ranges own their
        // entries, share no state outside the iterator, and need no index lock.
        unsafe { request.build(DiskRangeIndex::new(Box::new(ranges)), |doc_id| doc_id != 1) }
            .map_err(DiskNumericTopKError::HeapReserve)
    }

    let _guard = GlobalGuard::default();
    // SAFETY: the factory only uses owned range data and returns the original child on failure.
    unsafe { register_disk_numeric_top_k_factory(factory) };
    let context = TestContext::numeric(std::iter::empty(), false);
    let mut disk_spec: ffi::RedisSearchDiskIndexSpec = std::ptr::null();
    let mut view: ffi::RedisSearchDiskQueryView = std::ptr::null();
    let sctx = context.sctx.as_ptr();
    // SAFETY: the test exclusively owns its context and spec. The factory never reads these
    // opaque handles, which stay live until both calls and the successful iterator are done.
    unsafe {
        (*(*sctx).spec).diskSpec = &raw mut disk_spec;
        (*sctx).diskQueryView = &raw mut view;
    }
    let filter = NumericFilter {
        min: 3.0,
        max: 6.0,
        min_inclusive: true,
        max_inclusive: true,
        ascending: false,
        field_index: context.field_spec().index,
        ..NumericFilter::default()
    };
    let field_filter = FieldFilterContext {
        field: FieldMaskOrIndex::Index(filter.field_index),
        predicate: FieldExpirationPredicate::Default,
    };
    let build = |k, child| {
        // SAFETY: the context, disk spec and view stay live until the result is dropped.
        // The context is exclusive to the test and the factory does not use the opaque handles.
        unsafe {
            new_disk_numeric_top_k_query_iterator(
                context.sctx,
                filter,
                k,
                5,
                NumericOptimizerMode::PartialRange,
                child,
                field_filter,
            )
        }
    };
    let child = || CRQEIterator::from_rust_leaf(IdListSorted::new(vec![1, 2, 3, 4, 5]));
    let Ok(mut top_k) = build(1, Some(child())) else {
        panic!("the backend builds the top-k iterator");
    };
    // The highest value in range is deleted, so the next highest visible document wins.
    assert_eq!(read_all(&mut top_k), [2]);
    drop(top_k);

    let child = child();
    let child_ptr = child.as_raw();
    let Err(DiskNumericTopKError::Ranges { message, child }) = build(3, Some(child)) else {
        panic!("the backend's range error must be returned");
    };
    assert_eq!(message, "ranges unavailable");
    assert_eq!(
        child.expect("the original child is returned").as_raw(),
        child_ptr
    );
    // SAFETY: the test exclusively owns the context and both iterators have been dropped.
    unsafe {
        (*(*sctx).spec).diskSpec = std::ptr::null_mut();
        (*sctx).diskQueryView = std::ptr::null_mut();
    }
}
