/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`ConstantBound`] reports one bound for every document and ends a thresholded read it cannot
//! reach.

use rqe_core::DocId;
use rqe_iterators::{
    ConstantBound, Intersection, RQEIterator, RQEIteratorError, RQESuspendedIterator,
    ResumeOutcome, SkipToOutcome, TypeErasedRQEIterator, UnionFullFlat,
    c2rust::CRQEIterator,
    id_list::IdListSorted,
    interop::{RQEIteratorWrapper, patch_vtable},
    score_bound::{BlockBound, MinCompetitiveScore},
};
use rqe_iterators_test_utils::{
    ContractChecker, MockContext, ResumeOutcomeExt, revalidate_via_resume,
};

use crate::utils::{
    Mock, MockIteratorError, MockResumeResult,
    blocked::{Block, Blocked, drain_above},
};

fn threshold(value: f64) -> MinCompetitiveScore {
    MinCompetitiveScore::new(value).expect("a positive threshold")
}

fn constant(
    ids: &[DocId],
    max_score: f64,
) -> ContractChecker<ConstantBound<IdListSorted<'static>>> {
    ContractChecker::new(ConstantBound::new(
        IdListSorted::new(ids.to_vec()),
        max_score,
    ))
}

fn read_all<'index>(it: &mut impl RQEIterator<'index>) -> Vec<DocId> {
    std::iter::from_fn(|| it.read().expect("read failed").map(|r| r.doc_id)).collect()
}

#[test]
fn reports_its_bound_while_positioned() {
    let mut it = constant(&[3, 7], 1.5);
    assert!(it.reports_score_bounds());
    assert_eq!(
        it.current_block_bound(),
        None,
        "not positioned before the first read"
    );

    it.read().expect("read failed").expect("a document");
    assert_eq!(it.current_max_score(), 1.5);
    assert_eq!(
        it.current_block_bound(),
        Some(BlockBound {
            last_doc_id: DocId::MAX,
            max_score: 1.5,
        }),
    );

    assert_eq!(read_all(&mut it), [7]);
    assert_eq!(it.current_block_bound(), None, "not positioned at EOF");
}

#[test]
fn plain_reads_and_skips_pass_through() {
    let mut it = constant(&[2, 4, 6, 8], 1.0);
    assert_eq!(it.num_estimated(), 4);
    it.skip_to(5).expect("skip failed").expect("a document");
    assert_eq!(it.last_doc_id(), 6);
    assert_eq!(read_all(&mut it), [8]);
    it.rewind();
    assert_eq!(read_all(&mut it), [2, 4, 6, 8]);
}

#[test]
fn thresholded_read_that_the_bound_reaches_is_a_plain_read() {
    let mut it = constant(&[1, 2, 3], 2.0);
    assert_eq!(drain_above(&mut it, threshold(2.0)), [1, 2, 3]);
}

#[test]
fn thresholded_read_below_the_bound_ends_the_iterator_until_rewind() {
    let mut it = constant(&[1, 2, 3], 0.5);
    it.read().expect("read failed").expect("a document");

    assert_eq!(drain_above(&mut it, threshold(1.0)), Vec::<DocId>::new());
    assert!(it.at_eof());
    assert!(it.read().expect("read failed").is_none());
    assert!(it.skip_to(3).expect("skip failed").is_none());

    it.rewind();
    assert_eq!(read_all(&mut it), [1, 2, 3]);
}

#[test]
fn a_zero_bound_ends_any_thresholded_read() {
    let mut it = constant(&[1, 2], 0.0);
    assert_eq!(
        drain_above(&mut it, threshold(f64::MIN_POSITIVE)),
        Vec::<DocId>::new()
    );
}

/// The composite case the wrapper exists for: a term bounded per block, intersected with a
/// filter that adds the same amount to every document.
#[test]
fn intersection_skips_the_windows_the_constant_cannot_lift_over_the_threshold() {
    let term = Blocked::new(vec![
        Block::uniform([1, 2, 3], 0.5),
        Block::uniform([4, 5, 6], 2.0),
        Block::uniform([7, 8, 9], 0.5),
    ]);
    let log = term.log();
    let filter = ConstantBound::new(IdListSorted::new((1..=9).collect::<Vec<_>>()), 1.0);
    let mut it = ContractChecker::new(Intersection::new(
        vec![
            TypeErasedRQEIterator::boxed(term),
            TypeErasedRQEIterator::boxed(filter),
        ],
        1.0,
        false,
    ));

    assert_eq!(drain_above(&mut it, threshold(2.0)), [4, 5, 6]);
    // The weak term blocks plus the filter's 1.0 stay below 2.0, so the intersection jumps out
    // of each of them past the document it landed on.
    let visited = &log.borrow().visited;
    assert!(
        ![3, 8, 9].iter().any(|doc| visited.contains(doc)),
        "visited {visited:?}"
    );
}

#[test]
fn union_sums_the_constant_only_on_documents_it_holds() {
    let mut it = UnionFullFlat::new(vec![
        TypeErasedRQEIterator::boxed(ConstantBound::new(IdListSorted::new(vec![1, 2]), 1.0)),
        TypeErasedRQEIterator::boxed(ConstantBound::new(IdListSorted::new(vec![2]), 3.0)),
    ]);
    it.read().expect("read failed").expect("a document");
    assert_eq!(it.current_max_score(), 1.0);
    it.read().expect("read failed").expect("a document");
    assert_eq!(it.current_max_score(), 4.0);
}

#[test]
#[should_panic(expected = "a constant bound must be at least 0")]
fn a_negative_bound_is_rejected() {
    ConstantBound::new(IdListSorted::new(vec![1]), -1.0);
}

#[test]
#[should_panic(expected = "a constant bound must be at least 0")]
fn a_nan_bound_is_rejected() {
    ConstantBound::new(IdListSorted::new(vec![1]), f64::NAN);
}

/// Suspend and resume keep the wrapper's allocation, and with it `inner`, which holds its result
/// inline: the type-erased resume asserts it, and a parent's pointer into that result survives.
#[test]
fn suspend_and_resume_keep_the_iterator_in_place() {
    let mock_ctx = MockContext::new(0, 0);
    let guard = mock_ctx.spec_read();
    let mut it =
        TypeErasedRQEIterator::boxed(ConstantBound::new(IdListSorted::new(vec![3, 7]), 1.5));
    it.read().expect("read failed").expect("a document");
    let result_before: *const _ = it.current().expect("positioned");

    let mut it = revalidate_via_resume(it, &guard)
        .expect("resume failed")
        .expect_ok();
    let result_after: *const _ = it.current().expect("still positioned");
    assert_eq!(result_after, result_before);
    assert_eq!(it.last_doc_id(), 3);
    assert_eq!(it.current_max_score(), 1.5);
    assert_eq!(it.read().expect("read failed").map(|r| r.doc_id), Some(7));
}

#[test]
fn resume_forwards_a_moved_inner() {
    let mock_ctx = MockContext::new(0, 0);
    let guard = mock_ctx.spec_read();
    let inner = Mock::new([1, 2, 3]);
    inner.data().set_resume_result(MockResumeResult::Move);
    let it = Box::new(ConstantBound::new(inner, 1.0));

    let outcome = it.suspend().resume(&guard).expect("resume failed");
    assert!(matches!(outcome, ResumeOutcome::Moved(_)));
}

#[test]
fn resume_forwards_an_aborted_inner() {
    let mock_ctx = MockContext::new(0, 0);
    let guard = mock_ctx.spec_read();
    let inner = Mock::new([1, 2, 3]);
    let mut data = inner.data();
    data.set_resume_result(MockResumeResult::Abort);
    let it = Box::new(ConstantBound::new(inner, 1.0));

    let outcome = it.suspend().resume(&guard).expect("resume failed");
    assert!(matches!(outcome, ResumeOutcome::Aborted));
    assert_eq!(
        data.suspended_drop_count(),
        1,
        "the consumed inner is dropped once"
    );
}

#[test]
fn resume_forwards_an_inner_error() {
    let mock_ctx = MockContext::new(0, 0);
    let guard = mock_ctx.spec_read();
    let inner = Mock::new([1, 2, 3]);
    let mut data = inner.data();
    data.set_error_on_resume(Some(MockIteratorError::TimeoutError(None)));
    let it = Box::new(ConstantBound::new(inner, 1.0));

    let result = it.suspend().resume(&guard);
    assert!(matches!(result, Err(RQEIteratorError::Stopped)));
    assert_eq!(
        data.suspended_drop_count(),
        1,
        "the consumed inner is dropped once"
    );
}

/// A constant-bound leaf lowered to the C ABI, as the query evaluator hands it to a composite.
fn wrapped(ids: &[DocId], max_score: f64) -> CRQEIterator {
    CRQEIterator::from_rust_leaf(ConstantBound::new(
        IdListSorted::new(ids.to_vec()),
        max_score,
    ))
}

/// The same leaf behind a C header that sets neither score-bound hook added last, as a
/// zero-initialised C iterator does.
fn wrapped_without_hooks(ids: &[DocId], max_score: f64) -> CRQEIterator {
    let ptr = RQEIteratorWrapper::boxed_new(ConstantBound::new(
        IdListSorted::new(ids.to_vec()),
        max_score,
    ));
    // SAFETY: `ptr` was just produced by a wrapper constructor and is not aliased.
    unsafe {
        patch_vtable(ptr, |h| {
            h.BoundIsConstant = None;
            h.SkipToWithThreshold = None;
        })
    };
    // SAFETY: `boxed_new` returns a uniquely-owned header with every required callback set, and
    // both callbacks cleared above are optional.
    unsafe { CRQEIterator::new(ptr) }
}

/// An intersection over children the query evaluator lowered to the C ABI still takes the
/// constant-bound path: the wrapper forwards the hook that says so.
#[test]
fn an_intersection_of_wrapped_constant_leaves_has_a_constant_bound() {
    let direct = Intersection::new(
        vec![
            ConstantBound::new(IdListSorted::new(vec![1, 2, 3]), 1.0),
            ConstantBound::new(IdListSorted::new(vec![2, 3]), 2.0),
        ],
        1.0,
        false,
    );
    let through_wrapper = Intersection::new(
        vec![wrapped(&[1, 2, 3], 1.0), wrapped(&[2, 3], 2.0)],
        1.0,
        false,
    );
    assert!(direct.bound_is_constant());
    assert!(through_wrapper.bound_is_constant());
}

#[test]
fn a_c_header_without_the_constant_bound_hook_reports_none() {
    assert!(wrapped(&[1], 1.0).bound_is_constant());
    assert!(!wrapped_without_hooks(&[1], 1.0).bound_is_constant());
}

/// The wrapper forwards a thresholded skip, so a leaf whose bound cannot reach the threshold
/// stops where it stands. Without the hook the default skips onto the document first.
#[test]
fn a_wrapped_leaf_drops_a_skip_it_cannot_reach_without_moving() {
    let mut it = wrapped(&[2, 5, 9], 1.0);
    assert!(
        it.skip_to_with_threshold(5, threshold(2.0))
            .expect("skip failed")
            .is_none()
    );
    assert!(it.at_eof());
    assert_eq!(
        it.last_doc_id(),
        0,
        "the leaf moved before dropping the skip"
    );

    let mut it = wrapped_without_hooks(&[2, 5, 9], 1.0);
    assert!(
        it.skip_to_with_threshold(5, threshold(2.0))
            .expect("skip failed")
            .is_none()
    );
    assert!(it.at_eof());
}

#[test]
fn a_wrapped_leaf_lands_on_a_skip_it_can_reach() {
    for mut it in [
        wrapped(&[2, 5, 9], 3.0),
        wrapped_without_hooks(&[2, 5, 9], 3.0),
    ] {
        match it.skip_to_with_threshold(5, threshold(2.0)) {
            Ok(Some(SkipToOutcome::Found(result))) => assert_eq!(result.doc_id, 5),
            _ => panic!("expected to land on 5"),
        }
        match it.skip_to_with_threshold(6, threshold(2.0)) {
            Ok(Some(SkipToOutcome::NotFound(result))) => assert_eq!(result.doc_id, 9),
            _ => panic!("expected to land past 6, on 9"),
        }
    }
}

/// End to end: the wrapped intersection yields what the direct one does under a threshold, and
/// nothing once its summed bound cannot reach it.
#[test]
fn a_wrapped_constant_intersection_reads_like_the_direct_one() {
    let children = |wrap: bool| -> Vec<TypeErasedRQEIterator<'static>> {
        let leaves = [(vec![1, 2, 3, 4], 1.0), (vec![2, 4, 6], 2.0)];
        leaves
            .into_iter()
            .map(|(ids, bound)| {
                if wrap {
                    TypeErasedRQEIterator::boxed(wrapped(&ids, bound))
                } else {
                    TypeErasedRQEIterator::boxed(ConstantBound::new(IdListSorted::new(ids), bound))
                }
            })
            .collect()
    };
    for theta in [2.5, 3.5] {
        let expected = if theta < 3.0 { vec![2, 4] } else { vec![] };
        for wrap in [false, true] {
            let mut it = ContractChecker::new(Intersection::new(children(wrap), 1.0, false));
            assert_eq!(
                drain_above(&mut it, threshold(theta)),
                expected,
                "theta {theta}, wrapped {wrap}"
            );
        }
    }
}
