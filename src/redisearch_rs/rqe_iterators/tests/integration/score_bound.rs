/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Composition of [`RQEIterator::current_max_score`] across composite iterators, and the
//! forwarding of the other score-bound hooks through wrappers, over [`Blocked`] leaves.

use rqe_core::DocId;
use rqe_iterators::{
    Intersection, RQEIterator, SkipToOutcome, TypeErasedRQEIterator, UnionFullFlat, UnionFullHeap,
    UnionQuickFlat,
    c2rust::CRQEIterator,
    id_list::IdListSorted,
    interop::RQEIteratorWrapper,
    maybe_empty::MaybeEmpty,
    not::Not,
    optional::Optional,
    profile::Profile,
    score_bound::{BlockBound, MinCompetitiveScore},
    utils::NoTimeoutChecker,
};

use crate::utils::blocked::{Block, Blocked, drain_above};

type DynIterator = TypeErasedRQEIterator<'static>;

/// The threshold `value`, which the test knows to be positive.
fn min_score(value: f64) -> MinCompetitiveScore {
    MinCompetitiveScore::new(value).expect("a positive threshold")
}

fn read_doc<'index>(it: &mut impl RQEIterator<'index>) -> DocId {
    it.read()
        .expect("read failed")
        .expect("unexpected EOF")
        .doc_id
}

#[test]
fn leaves_report_no_bound_by_default() {
    let mut it = IdListSorted::new(vec![1, 2]);
    read_doc(&mut it);
    assert!(!it.reports_score_bounds());
    assert_eq!(it.current_max_score(), f64::INFINITY);
    assert_eq!(it.current_block_bound(), None);
}

/// A composite reports bounds only when every child does.
#[test]
fn reports_score_bounds_composes() {
    let term = || -> DynIterator { TypeErasedRQEIterator::boxed(Blocked::single([1], 1.0)) };
    let plain = || -> DynIterator { TypeErasedRQEIterator::boxed(IdListSorted::new(vec![1])) };

    assert!(Intersection::new(vec![term(), term()], 1.0, false).reports_score_bounds());
    assert!(!Intersection::new(vec![term(), plain()], 1.0, false).reports_score_bounds());
    assert!(!Intersection::<DynIterator>::new(vec![], 1.0, false).reports_score_bounds());

    assert!(UnionFullFlat::new(vec![term(), term()]).reports_score_bounds());
    assert!(UnionFullHeap::new(vec![term(), term()]).reports_score_bounds());
    assert!(UnionQuickFlat::new(vec![term(), term()]).reports_score_bounds());
    assert!(!UnionFullFlat::new(vec![term(), plain()]).reports_score_bounds());
    assert!(!UnionFullHeap::new(vec![plain(), term()]).reports_score_bounds());
    assert!(!UnionFullFlat::<DynIterator>::new(vec![]).reports_score_bounds());

    let not = Not::new(Blocked::single([1], 1.0), 5, 1.0, NoTimeoutChecker);
    assert!(!not.reports_score_bounds());
    let optional = Optional::new(5, 1.0, Blocked::single([1], 1.0));
    assert!(!optional.reports_score_bounds());

    // Wrappers, type erasure included, pass the answer through.
    let erased = TypeErasedRQEIterator::boxed(Blocked::single([1], 1.0));
    assert!(Profile::new(MaybeEmpty::new(erased)).reports_score_bounds());
    let erased = TypeErasedRQEIterator::boxed(IdListSorted::new(vec![1]));
    assert!(!Profile::new(MaybeEmpty::new(erased)).reports_score_bounds());
}

#[test]
fn intersection_sums_children() {
    let mut it = Intersection::new(
        vec![
            Blocked::single([1, 2, 3], 1.5),
            Blocked::single([2, 3], 2.0),
        ],
        1.0,
        false,
    );
    assert_eq!(read_doc(&mut it), 2);
    assert_eq!(it.current_max_score(), 3.5);
}

#[test]
fn intersection_with_unbounded_child_is_unbounded() {
    let mut it = Intersection::new(
        vec![
            Blocked::single([1, 2], 1.5),
            Blocked::single([2], f64::INFINITY),
        ],
        1.0,
        false,
    );
    read_doc(&mut it);
    assert_eq!(it.current_max_score(), f64::INFINITY);
}

#[test]
fn weight_scales_up_but_never_down() {
    let children = || vec![Blocked::single([1], 1.0), Blocked::single([1], 2.0)];

    let mut heavy = Intersection::new(children(), 2.0, false);
    read_doc(&mut heavy);
    assert_eq!(heavy.current_max_score(), 6.0);

    // DOCSCORE ignores the weight, so a weight below 1 must not shrink the bound.
    let mut light = Intersection::new(children(), 0.5, false);
    read_doc(&mut light);
    assert_eq!(light.current_max_score(), 3.0);

    let mut union = UnionFullFlat::new(children());
    union.current().expect("unread union holds a result").weight = 2.0;
    read_doc(&mut union);
    assert_eq!(union.current_max_score(), 6.0);
}

/// Every union variant sums only the children positioned on the current document.
#[test]
fn union_sums_children_on_current_doc() {
    fn check<'index, I: RQEIterator<'index>>(mut it: I, on_shared_doc: impl Fn(f64) -> bool) {
        // Children: a = {1, 3} bound 1, b = {2, 3} bound 2, c = {3} bound 4.
        assert_eq!(read_doc(&mut it), 1);
        assert_eq!(it.current_max_score(), 1.0);
        assert_eq!(read_doc(&mut it), 2);
        assert_eq!(it.current_max_score(), 2.0);
        assert_eq!(read_doc(&mut it), 3);
        let bound = it.current_max_score();
        assert!(on_shared_doc(bound), "bound {bound} on the shared document");
    }
    let children = || {
        vec![
            Blocked::single([1, 3], 1.0),
            Blocked::single([2, 3], 2.0),
            Blocked::single([3], 4.0),
        ]
    };
    check(UnionFullFlat::new(children()), |bound| bound == 7.0);
    check(UnionFullHeap::new(children()), |bound| bound == 7.0);
    // A quick-exit union stops at the first child on the document and leaves the others behind,
    // so only that child is in its result. The bound covers at least that child.
    check(UnionQuickFlat::new(children()), |bound| {
        (1.0..=7.0).contains(&bound)
    });
}

#[test]
fn not_and_optional_report_no_bound() {
    let mut not = Not::new(Blocked::single([2], 1.0), 5, 1.0, NoTimeoutChecker);
    read_doc(&mut not);
    assert_eq!(not.current_max_score(), f64::INFINITY);

    let mut optional = Optional::new(5, 1.0, Blocked::single([1], 1.0));
    assert_eq!(read_doc(&mut optional), 1);
    assert_eq!(optional.current_max_score(), f64::INFINITY);

    // An intersection with a NOT or optional child can no longer be bounded.
    let mut and_not = Intersection::new(
        vec![
            TypeErasedRQEIterator::boxed(Blocked::single([1, 3], 1.0)),
            TypeErasedRQEIterator::boxed(Not::new(
                Blocked::single([2], 1.0),
                5,
                1.0,
                NoTimeoutChecker,
            )),
        ],
        1.0,
        false,
    );
    read_doc(&mut and_not);
    assert_eq!(and_not.current_max_score(), f64::INFINITY);
}

#[test]
fn default_read_with_threshold_is_read() {
    let ids = vec![1, 4, 9];
    let mut plain = IdListSorted::new(ids.clone());
    let mut thresholded = IdListSorted::new(ids);
    loop {
        let expected = plain.read().expect("read failed").map(|r| r.doc_id);
        let actual = thresholded
            .read_with_threshold(min_score(f64::MAX))
            .expect("read failed")
            .map(|r| r.doc_id);
        assert_eq!(actual, expected);
        if expected.is_none() {
            break;
        }
    }
}

/// An intersection child is moved with the threshold less what its siblings can add at most.
#[test]
fn intersection_children_get_the_residual_threshold() {
    let strong = Blocked::new(vec![Block::tight(&[(1, 1.0), (2, 3.0)])]).with_list_bound(1.0);
    let weak = Blocked::new(vec![Block::tight(&[(1, 1.0), (2, 1.0)])]).with_list_bound(0.0);
    let (strong_log, weak_log) = (strong.log(), weak.log());
    let mut and = Intersection::new(vec![strong, weak], 1.0, false);
    let doc = and
        .read_with_threshold(min_score(3.0))
        .expect("read failed")
        .map(|r| r.doc_id);
    assert_eq!(doc, Some(2));
    // 3 less the weak child's list bound of 1; the strong one's is 3 plus a slack of 1.
    assert_eq!(strong_log.borrow().last_threshold, Some(min_score(2.0)));
    // 3 less the strong child's list bound of 4 leaves nothing to pass over by.
    assert_eq!(weak_log.borrow().last_threshold, None);
}

/// An intersection keeps its children's residual thresholds between calls under the same
/// threshold, and works them out again when the threshold changes or a rewind lets it fall.
#[test]
fn intersection_residuals_follow_the_threshold() {
    let children = || {
        let strong =
            Blocked::new(vec![Block::tight(&[(1, 1.0), (2, 3.0), (3, 2.0)])]).with_list_bound(0.0);
        let weak =
            Blocked::new(vec![Block::tight(&[(1, 1.0), (2, 1.0), (3, 1.0)])]).with_list_bound(0.0);
        (strong, weak)
    };
    let (strong, weak) = children();
    let strong_log = strong.log();
    let mut and = Intersection::new(vec![strong, weak], 1.0, false);

    // 2 less the weak child's list bound of 1.
    let doc = and
        .read_with_threshold(min_score(2.0))
        .expect("read failed")
        .map(|r| r.doc_id);
    assert_eq!(doc, Some(1));
    assert_eq!(strong_log.borrow().last_threshold, Some(min_score(1.0)));

    // A raised threshold raises the residual: 3.5 less 1.
    let doc = and
        .read_with_threshold(min_score(3.5))
        .expect("read failed")
        .map(|r| r.doc_id);
    assert_eq!(doc, Some(2));
    assert_eq!(strong_log.borrow().last_threshold, Some(min_score(2.5)));

    // After a rewind a lower threshold must not reuse the higher residual, which would drop the
    // third document: its sum of 3 reaches 3 but its strong score of 2 not 2.5.
    and.rewind();
    let rewound = drain_above(&mut and, min_score(3.0));
    assert_eq!(strong_log.borrow().last_threshold, Some(min_score(2.0)));

    let (strong, weak) = children();
    let mut fresh = Intersection::new(vec![strong, weak], 1.0, false);
    assert_eq!(rewound, drain_above(&mut fresh, min_score(3.0)));
    assert!(
        rewound.contains(&3),
        "{rewound:?} misses the third document"
    );
}

/// A union child that can reach the threshold on its own is read as usual.
#[test]
fn union_children_that_reach_the_threshold_alone_get_plain_reads() {
    let leaf = Blocked::single([3], 1.0).with_list_bound(0.0);
    let log = leaf.log();
    let mut or = UnionFullFlat::new(vec![leaf]);
    let doc = or
        .read_with_threshold(min_score(0.5))
        .expect("read failed")
        .map(|r| r.doc_id);
    assert_eq!(doc, Some(3));
    assert_eq!(log.borrow().thresholded_reads, 0);
    assert_eq!(log.borrow().last_threshold, None);
}

#[test]
fn wrappers_forward_every_hook() {
    // A block maximum above the document bound tells the two hooks apart.
    let leaf = Blocked::new(vec![Block::loose(&[(1, 2.5), (2, 2.5)], 3.0)]);
    let log = leaf.log();

    // Type erasure sits between the leaf and the wrappers, as in a query tree.
    let mut it = Profile::new(MaybeEmpty::new(TypeErasedRQEIterator::boxed(leaf)));
    assert!(it.reports_score_bounds());
    let doc = it
        .read_with_threshold(min_score(1.25))
        .expect("read failed")
        .map(|r| r.doc_id);
    assert_eq!(doc, Some(1));
    assert_eq!(log.borrow().last_threshold, Some(min_score(1.25)));
    assert_eq!(it.current_max_score(), 2.5);
    assert_eq!(
        it.current_block_bound(),
        Some(BlockBound {
            last_doc_id: 2,
            max_score: 3.0,
        })
    );
    // A thresholded read is still a read for the profile.
    assert_eq!(it.counters().read, 1);
}

/// Six documents in three blocks: under a threshold of 2 the middle block is jumped whole, and
/// documents 2 and 5 are stepped over inside blocks that are kept.
fn three_blocks() -> Blocked<'static> {
    Blocked::new(vec![
        Block::tight(&[(1, 5.0), (2, 1.0)]),
        Block::tight(&[(3, 0.5)]),
        Block::tight(&[(4, 3.0), (5, 0.1), (6, 2.0)]),
    ])
}

/// A thresholded leaf reached through the C vtable and a profile wrapper, as a query root is,
/// yields only the competitive documents and positions on no other.
#[test]
fn thresholded_leaf_through_the_c_abi() {
    let leaf = three_blocks();
    let log = leaf.log();
    let raw = RQEIteratorWrapper::boxed_new(leaf);
    // SAFETY: `boxed_new` returns a valid, owning header with every callback populated.
    let child = unsafe { CRQEIterator::new(raw) };
    let mut root = Profile::new(child);
    assert!(root.reports_score_bounds());
    assert_eq!(drain_above(&mut root, min_score(2.0)), vec![1, 4, 6]);
    // Three thresholded reads and the one that hit EOF.
    assert_eq!(root.counters().read, 4);
    assert_eq!(log.borrow().visited, vec![1, 4, 6]);
}

/// Only a positive threshold can drop a candidate, so it is the only one there is.
#[test]
fn only_positive_thresholds_exist() {
    for value in [0.0, -0.0, -1.0, f64::NEG_INFINITY, f64::NAN] {
        assert_eq!(MinCompetitiveScore::new(value), None, "{value}");
    }
    for value in [f64::MIN_POSITIVE, 1.25, f64::INFINITY] {
        assert_eq!(
            MinCompetitiveScore::new(value).map(MinCompetitiveScore::get),
            Some(value)
        );
    }
}

/// A C caller that passes a threshold that cannot drop anything gets the plain read it asks for,
/// and one that can is handed on as is.
#[test]
fn c_threshold_that_cannot_drop_is_a_plain_read() {
    let leaf = Blocked::single(1..=5, 2.0);
    let log = leaf.log();
    let raw = RQEIteratorWrapper::boxed_new(leaf);
    // SAFETY: `boxed_new` populates every callback.
    let read_with_threshold = unsafe { raw.as_ref() }
        .ReadWithThreshold
        .expect("set by boxed_new");
    for value in [0.0, -1.0, f64::NEG_INFINITY, f64::NAN] {
        // SAFETY: `raw` is a valid, uniquely-owned header.
        let status = unsafe { read_with_threshold(raw.as_ptr(), value) };
        assert_eq!(status, ffi::IteratorStatus_ITERATOR_OK, "{value}");
        assert_eq!(log.borrow().thresholded_reads, 0, "{value}");
        assert_eq!(log.borrow().last_threshold, None, "{value}");
    }
    // SAFETY: As above.
    let status = unsafe { read_with_threshold(raw.as_ptr(), 1.5) };
    assert_eq!(status, ffi::IteratorStatus_ITERATOR_OK);
    assert_eq!(log.borrow().last_threshold, Some(min_score(1.5)));
    // SAFETY: `raw` is still a valid, uniquely-owned header; this takes ownership to free it.
    let it = unsafe { CRQEIterator::new(raw) };
    assert_eq!(it.last_doc_id(), 5);
}

/****************************** skip_to_with_threshold ******************************/

/// A leaf over 3 (score 4), 5 (score 1) and 7 (score 4), each in its own block.
fn spaced_blocks() -> Blocked<'static> {
    Blocked::new(vec![
        Block::uniform([3], 4.0),
        Block::uniform([5], 1.0),
        Block::uniform([7], 4.0),
    ])
}

fn skip_with_threshold<'index>(
    it: &mut impl RQEIterator<'index>,
    doc_id: DocId,
    theta: f64,
) -> Option<(bool, DocId)> {
    it.skip_to_with_threshold(doc_id, min_score(theta))
        .expect("skip failed")
        .map(|outcome| match outcome {
            SkipToOutcome::Found(r) => (true, r.doc_id),
            SkipToOutcome::NotFound(r) => (false, r.doc_id),
        })
}

#[test]
fn a_thresholded_skip_onto_a_competitive_document_finds_it() {
    assert_eq!(
        skip_with_threshold(&mut spaced_blocks(), 3, 2.0),
        Some((true, 3))
    );
}

#[test]
fn a_thresholded_skip_onto_a_dropped_document_lands_on_a_later_one() {
    assert_eq!(
        skip_with_threshold(&mut spaced_blocks(), 5, 2.0),
        Some((false, 7))
    );
}

#[test]
fn a_thresholded_skip_that_drops_the_rest_of_the_list_ends_the_iterator() {
    let mut it = spaced_blocks();
    assert_eq!(skip_with_threshold(&mut it, 5, 5.0), None);
    assert!(it.at_eof());
}
