/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`QueryIteratorTree::optimize`] on a disk spec, in a test binary of its own
//! because it registers a global [`SearchEnterpriseIterators`] provider.
//!
//! Disabled under Miri: [`TestContext`] calls into the C library, which Miri
//! cannot execute.
#![cfg(not(miri))]
#![expect(
    dead_code,
    reason = "only part of the shared optimizer fixture is used here"
)]

use std::{cell::RefCell, ptr::NonNull};

use rqe_core::FieldIndex;
use rqe_iterators::{
    IteratorType, QueryError, SEARCH_ENTERPRISE_ITERATORS, SearchEnterpriseIterators,
    TermScoringContext, TypeErasedRQEIterator,
    disk_numeric_ranges::{DiskNumericRange, DiskNumericRanges},
    id_list::IdListSorted,
    score_batch::ScoreBatch,
};

redis_mock::mock_or_stub_missing_redis_c_symbols!();
extern crate redisearch_rs;

include!("integration/optimizer_fixture.rs");

/// A second numeric field, to sort by a field the query does not filter.
const OTHER_FIELD: &[u8] = b"other_num_field";

thread_local! {
    /// The filters [`MockDiskIterators::numeric_ranges_on_disk`] was called
    /// with on this thread.
    static OPENED_FOR: RefCell<Vec<NumericFilter>> = const { RefCell::new(Vec::new()) };
    /// The filters [`MockDiskIterators::new_numeric_on_disk`] built a leaf for
    /// on this thread.
    static LEAVES_FOR: RefCell<Vec<NumericFilter>> = const { RefCell::new(Vec::new()) };
    /// Whether [`MockDiskIterators::numeric_ranges_on_disk`] fails on this
    /// thread.
    static FAIL: RefCell<bool> = const { RefCell::new(false) };
}

/// The error [`MockDiskIterators::numeric_ranges_on_disk`] fails with.
const PROVIDER_ERROR: &str = "the mock provider fails";

/// The docs the query's numeric node yields on disk.
const DISK_NUMERIC_LEAF: [rqe_core::DocId; 3] = [1, 2, 3];

/// Builds the query's numeric node as an id list, and records what it and
/// [`SearchEnterpriseIterators::numeric_ranges_on_disk`] are opened for.
/// Optimizing reads no range, and the fixture builds no other node.
struct MockDiskIterators;

impl SearchEnterpriseIterators for MockDiskIterators {
    fn new_wildcard_on_disk<'index>(
        &self,
        _index: &'index mut ffi::RedisSearchDiskIndexSpec,
        _weight: f64,
        _view: NonNull<ffi::RedisSearchDiskQueryView>,
        _status: Option<&mut QueryError>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>> {
        unreachable!()
    }

    fn new_term_on_disk_with_offsets<'index>(
        &self,
        _index: &'index mut ffi::RedisSearchDiskIndexSpec,
        _query_term: Box<query_term::RSQueryTerm>,
        _field_mask: inverted_index::FieldMask,
        _scoring: TermScoringContext,
        _num_docs: usize,
        _view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>> {
        unreachable!()
    }

    fn new_term_on_disk_without_offsets<'index>(
        &self,
        _index: &'index mut ffi::RedisSearchDiskIndexSpec,
        _query_term: Box<query_term::RSQueryTerm>,
        _field_mask: inverted_index::FieldMask,
        _scoring: TermScoringContext,
        _num_docs: usize,
        _view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>> {
        unreachable!()
    }

    fn new_tag_on_disk<'index>(
        &self,
        _index: &'index mut ffi::RedisSearchDiskIndexSpec,
        _token: &ffi::RSToken,
        _yield_target: Option<query_term::YieldTarget>,
        _field_index: FieldIndex,
        _weight: f64,
        _num_docs: usize,
        _view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>> {
        unreachable!()
    }

    fn new_missing_on_disk<'index>(
        &self,
        _index: &'index mut ffi::RedisSearchDiskIndexSpec,
        _field_index: FieldIndex,
        _view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>> {
        unreachable!()
    }

    fn new_numeric_on_disk<'index>(
        &self,
        _index: &'index mut ffi::RedisSearchDiskIndexSpec,
        filter: &NumericFilter,
        _field_index: FieldIndex,
        _view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>> {
        LEAVES_FOR.with_borrow_mut(|leaves| leaves.push(*filter));
        Ok(TypeErasedRQEIterator::boxed(IdListSorted::new(
            DISK_NUMERIC_LEAF.to_vec(),
        )))
    }

    fn new_geo_on_disk<'index>(
        &self,
        _index: &'index mut ffi::RedisSearchDiskIndexSpec,
        _gf: &'index mut ffi::GeoFilter,
        _field_index: ffi::t_fieldIndex,
        _view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>> {
        unreachable!()
    }

    fn numeric_ranges_on_disk<'index>(
        &self,
        _index: &'index mut ffi::RedisSearchDiskIndexSpec,
        _field_index: FieldIndex,
        filter: &NumericFilter,
        _view: NonNull<ffi::RedisSearchDiskQueryView>,
    ) -> Result<Box<dyn DiskNumericRanges<'index> + 'index>, Box<dyn std::error::Error>> {
        OPENED_FOR.with_borrow_mut(|opened| opened.push(*filter));
        if FAIL.with_borrow(|fail| *fail) {
            return Err(PROVIDER_ERROR.into());
        }
        Ok(Box::new(NoRanges(*filter)))
    }
}

/// A provider with no ranges, so no batch is ever opened.
struct NoRanges(NumericFilter);

impl<'index> DiskNumericRanges<'index> for NoRanges {
    fn filter(&self) -> &NumericFilter {
        &self.0
    }

    fn find(&mut self) -> Vec<DiskNumericRange> {
        Vec::new()
    }

    fn has_multivalued_docs(&self) -> bool {
        false
    }

    fn open(
        &mut self,
        _ranges: &[DiskNumericRange],
    ) -> Result<Box<dyn ScoreBatch + 'index>, Box<dyn std::error::Error>> {
        unreachable!("building the top-k reads no range")
    }

    fn revision(&self) -> u64 {
        0
    }

    fn deleted_at_open(&self, _doc_id: DocId) -> bool {
        false
    }
}

/// What optimizing a disk spec's tree produced.
struct DiskOptimization {
    outcome: Result<(), OptimizeError>,
    root_type: IteratorType,
    /// The profile type of the numeric top-k's filter child, if the root is a
    /// top-k with one.
    child_type: Option<String>,
    /// The filters the provider was opened with.
    opened_for: Vec<NumericFilter>,
    /// The filters the query's numeric leaves were built for.
    leaves_for: Vec<NumericFilter>,
}

impl OptimizerFixture {
    /// Make the spec disk-backed, build and optimize its tree for `sort_by`,
    /// and report what the optimizer built.
    fn optimize_on_disk(&mut self, sort_by: NumericSortBy<'_>, fail: bool) -> DiskOptimization {
        SEARCH_ENTERPRISE_ITERATORS.get_or_init(|| Box::new(MockDiskIterators));
        OPENED_FOR.with_borrow_mut(Vec::clear);
        LEAVES_FOR.with_borrow_mut(Vec::clear);
        FAIL.with_borrow_mut(|f| *f = fail);

        // Never dereferenced: the mock provider ignores the spec and the view.
        let mut disk_spec: ffi::RedisSearchDiskIndexSpec = std::ptr::null();
        let mut sctx = self.context.sctx;
        // SAFETY: the test context owns a valid search context and spec, and
        // nothing else accesses them during the test.
        let (sctx_mut, spec) = unsafe {
            let sctx_mut = sctx.as_mut();
            let spec = sctx_mut.spec;
            (sctx_mut, spec)
        };
        // SAFETY: as above.
        unsafe { (*spec).diskSpec = &mut disk_spec };
        sctx_mut.diskQueryView = NonNull::dangling().as_ptr();

        let (outcome, tree) = self.try_optimize(Strategy::PartialRange(sort_by), 10);
        let root = tree.root_ptr();
        // SAFETY: the tree owns its root, which is live.
        let root_type = unsafe { root.as_ref() }.type_;
        let child_type = (root_type == IteratorType::Optimus)
            .then(|| child_type_of_top_k(root))
            .flatten();
        drop(tree);

        // SAFETY: as above; the tree, and the top-k with its handles, are gone.
        unsafe { (*spec).diskSpec = std::ptr::null_mut() };
        // SAFETY: as above.
        unsafe { sctx.as_mut() }.diskQueryView = std::ptr::null_mut();
        DiskOptimization {
            outcome: outcome.map(drop),
            root_type,
            child_type,
            opened_for: OPENED_FOR.with_borrow(Clone::clone),
            leaves_for: LEAVES_FOR.with_borrow(Clone::clone),
        }
    }
}

/// The profile type of the numeric top-k `root`'s filter child, if it has one.
fn child_type_of_top_k(root: NonNull<ffi::QueryIterator>) -> Option<String> {
    use redis_mock::reply::ReplyValue;
    let profile = rqe_iterators_test_utils::capture_profile(|map, ctx| {
        // SAFETY: `root` is a live iterator the tree owns, built by an
        // `RQEIteratorWrapper` constructor, which populates `PrintProfile`.
        unsafe { rqe_iterators::c2rust::call_print_profile(root, map, ctx) }
    });
    let ReplyValue::Map(entries) = profile else {
        panic!("a profile is a map, got {profile:?}");
    };
    let child = entries
        .into_iter()
        .find_map(|(key, value)| match (key, value) {
            (ReplyValue::SimpleString(key), ReplyValue::Map(child)) if key == "Child iterator" => {
                Some(child)
            }
            _ => None,
        })?;
    child
        .into_iter()
        .find_map(|(key, value)| match (key, value) {
            (ReplyValue::SimpleString(key), ReplyValue::SimpleString(ty)) if key == "Type" => {
                Some(ty)
            }
            _ => None,
        })
}

#[test]
fn a_sort_field_range_becomes_the_disk_top_k_range() {
    for (sort_by, ascending) in [(ascending(None), true), (descending(None), false)] {
        let mut fixture = OptimizerFixture::new(1000, QueryNodeType::Numeric);
        let query_range = fixture.filter(10.0, 20.0);
        fixture
            .node
            .set_numeric_filter(&*query_range as *const NumericFilter as *mut NumericFilter);

        let optimized = fixture.optimize_on_disk(sort_by, false);
        optimized.outcome.expect("the optimizer builds the top-k");
        assert_eq!(optimized.root_type, IteratorType::Optimus);
        assert_eq!(
            optimized.child_type, None,
            "the query's range is the top-k's own"
        );
        let [opened] = optimized.opened_for[..] else {
            panic!(
                "the provider is opened once, got {:?}",
                optimized.opened_for
            );
        };
        assert_eq!((opened.min, opened.max), (10.0, 20.0));
        assert_eq!(opened.ascending, ascending);
    }
}

#[test]
fn a_range_on_another_field_stays_the_disk_top_k_filter() {
    let mut fixture = OptimizerFixture::new(1000, QueryNodeType::Numeric);
    let query_range = fixture.filter(10.0, 20.0);
    fixture
        .node
        .set_numeric_filter(&*query_range as *const NumericFilter as *mut NumericFilter);
    let other = fixture.context.add_field(OTHER_FIELD);
    // SAFETY: the field was just added, and nothing else accesses it yet.
    let other = unsafe { other.as_ptr().as_mut() }.expect("non-null");
    other.set_types(ffi::FieldType_INDEXFLD_T_NUMERIC);
    let other_index = other.index;
    let sort_by = NumericSortBy {
        field_name: OTHER_FIELD,
        ..ascending(None)
    };

    let optimized = fixture.optimize_on_disk(sort_by, false);
    optimized.outcome.expect("the optimizer builds the top-k");
    assert_eq!(optimized.root_type, IteratorType::Optimus);
    // The child is the query's own leaf, over its range of the queried field.
    assert_eq!(optimized.child_type.as_deref(), Some("ID-LIST-SORTED"));
    let [leaf] = optimized.leaves_for[..] else {
        panic!("one numeric leaf is built, got {:?}", optimized.leaves_for);
    };
    assert_eq!(leaf.field_index, query_range.field_index);
    assert_eq!((leaf.min, leaf.max), (10.0, 20.0));
    let [opened] = optimized.opened_for[..] else {
        panic!(
            "the provider is opened once, got {:?}",
            optimized.opened_for
        );
    };
    assert_eq!(opened.field_index, other_index);
    assert_eq!((opened.min, opened.max), (f64::NEG_INFINITY, f64::INFINITY));
}

#[test]
fn a_provider_error_leaves_the_root_in_place() {
    for query_field_is_the_sort_field in [true, false] {
        let mut fixture = OptimizerFixture::new(1000, QueryNodeType::Numeric);
        let sort_by = if query_field_is_the_sort_field {
            ascending(None)
        } else {
            let other = fixture.context.add_field(OTHER_FIELD);
            // SAFETY: the field was just added, and nothing else accesses it yet.
            let other = unsafe { other.as_ptr().as_mut() }.expect("non-null");
            other.set_types(ffi::FieldType_INDEXFLD_T_NUMERIC);
            NumericSortBy {
                field_name: OTHER_FIELD,
                ..ascending(None)
            }
        };
        let optimized = fixture.optimize_on_disk(sort_by, true);
        let Err(OptimizeError::DiskRanges(message)) = optimized.outcome else {
            panic!(
                "the provider error is reported, got {:?}",
                optimized.outcome
            );
        };
        assert_eq!(message, PROVIDER_ERROR);
        assert_eq!(optimized.root_type, IteratorType::IdListSorted);
    }
}
