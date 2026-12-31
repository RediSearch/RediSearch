/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`RQEIterator::max_score`], and what the composites skip with it, over [`Blocked`] leaves.

use std::{cell::RefCell, rc::Rc};

use query_types::QueryNodeType;
use rqe_core::DocId;
use rqe_iterators::{
    Intersection, RQEIterator, RQESuspendedIterator, ResumeOutcome, TypeErasedRQEIterator,
    UnionFullFlat, UnionFullHeap,
    c2rust::CRQEIterator,
    interop::{RQEIteratorWrapper, patch_vtable},
    score_bound::{BoundComposition, MinCompetitiveScore},
    union_opaque::build_union,
};

use rqe_iterators_test_utils::MockContext;

use crate::utils::blocked::{Block, Blocked, BlockedLog, drain_above};

type Log = Rc<RefCell<BlockedLog>>;
type DynIterator = TypeErasedRQEIterator<'static>;

fn min_competitive(theta: f64) -> MinCompetitiveScore {
    MinCompetitiveScore::new(theta).expect("a positive threshold")
}

/// A leaf over `blocks` whose list bound is its largest block maximum.
fn leaf(blocks: Vec<Block>) -> (Blocked<'static>, Log) {
    let leaf = Blocked::new(blocks).with_list_bound(0.0);
    let log = leaf.log();
    (leaf, log)
}

fn visited(log: &Log) -> Vec<DocId> {
    log.borrow().visited.clone()
}

fn ids(range: std::ops::RangeInclusive<DocId>) -> Vec<DocId> {
    range.collect()
}

/// Blocks of four documents each over `range`, every document scoring `score`.
fn blocks_of_four(range: std::ops::RangeInclusive<DocId>, score: f64) -> Vec<Block> {
    range
        .collect::<Vec<_>>()
        .chunks(4)
        .map(|chunk| Block::uniform(chunk.iter().copied(), score))
        .collect()
}

/// A full union over `children`, of the variant `name` names.
struct FullUnion {
    name: &'static str,
    build: fn(Vec<Blocked<'static>>) -> DynIterator,
}

const FULL_UNIONS: &[FullUnion] = &[
    FullUnion {
        name: "full flat",
        build: |children| TypeErasedRQEIterator::boxed(UnionFullFlat::new(children)),
    },
    FullUnion {
        name: "full heap",
        build: |children| TypeErasedRQEIterator::boxed(UnionFullHeap::new(children)),
    },
    FullUnion {
        name: "opaque, through the C ABI",
        build: opaque_union,
    },
];

fn opaque_union(children: Vec<Blocked<'static>>) -> DynIterator {
    let children = children
        .into_iter()
        .map(CRQEIterator::from_rust_leaf)
        .collect();
    let header = build_union(
        children,
        false,
        usize::MAX,
        QueryNodeType::Union,
        1.0,
        BoundComposition::Conservative,
    );
    // SAFETY: `build_union` returns a uniquely-owned header with every required callback set.
    TypeErasedRQEIterator::boxed(unsafe { CRQEIterator::new(header) })
}

/****************************** the bound ******************************/

#[test]
fn a_leaf_without_a_list_bound_reports_none() {
    let leaf = Blocked::new(vec![Block::uniform(1..=4, 1.0)]);
    assert_eq!(leaf.max_score(), f64::INFINITY);
}

#[test]
fn composites_fold_their_childrens_list_bounds_as_their_composition_does() {
    let pair = || {
        [
            leaf(vec![Block::uniform(1..=4, 2.0)]).0,
            leaf(vec![Block::uniform(1..=4, 3.0)]).0,
        ]
    };
    let and = |composition| {
        Intersection::new(pair().into(), 1.0, false)
            .with_bound_composition(composition)
            .max_score()
    };
    assert_eq!(and(BoundComposition::Conservative), 5.0);
    assert_eq!(and(BoundComposition::WeightedSum), 5.0);
    assert_eq!(and(BoundComposition::DocumentScore), 2.0);

    let or = |composition| {
        UnionFullHeap::new(pair().into())
            .with_bound_composition(composition)
            .max_score()
    };
    assert_eq!(or(BoundComposition::Conservative), 5.0);
    assert_eq!(or(BoundComposition::DocumentScore), 3.0);

    for case in FULL_UNIONS {
        assert_eq!(
            (case.build)(pair().into()).max_score(),
            5.0,
            "{}",
            case.name
        );
    }
}

/// A C header may leave `MaxScore` NULL, as zero-initialised headers do; its list bound is then
/// unknown, so a union over it keeps every document that child yields.
#[test]
fn a_c_header_without_the_list_bound_callback_reports_none() {
    let c_leaf_without_list_bound = |leaf: Blocked<'static>| {
        let ptr = RQEIteratorWrapper::boxed_new(leaf);
        // SAFETY: `ptr` was just produced by a wrapper constructor and is not aliased.
        unsafe { patch_vtable(ptr, |h| h.MaxScore = None) };
        // SAFETY: `boxed_new` returns a uniquely-owned header with every required callback
        // set, and `MaxScore` is optional.
        unsafe { CRQEIterator::new(ptr) }
    };
    let strong = || leaf(vec![Block::uniform(1..=4, 3.0)]).0;
    assert_eq!(
        c_leaf_without_list_bound(strong()).max_score(),
        f64::INFINITY
    );

    let children = || {
        let weak = CRQEIterator::from_rust_leaf(leaf(vec![Block::uniform(5..=8, 1.0)]).0);
        vec![c_leaf_without_list_bound(strong()), weak]
    };
    let theta = min_competitive(2.0);
    assert_eq!(
        drain_above(&mut UnionFullFlat::new(children()), theta),
        ids(1..=4)
    );
    assert_eq!(
        drain_above(&mut UnionFullHeap::new(children()), theta),
        ids(1..=4)
    );
}

#[test]
fn a_composite_with_a_child_without_a_list_bound_reports_none() {
    let children = vec![
        leaf(vec![Block::uniform(1..=4, 2.0)]).0,
        Blocked::new(vec![Block::uniform(1..=4, 3.0)]),
    ];
    assert_eq!(
        Intersection::new(children, 1.0, false).max_score(),
        f64::INFINITY
    );
}

/// A union asked for its list bound on every thresholded read keeps it rather than asking each
/// child again, so a drain asks each child a few times, not once per document.
#[test]
fn a_union_asks_its_children_for_their_list_bounds_a_few_times_per_drain() {
    const CHILDREN: DocId = 64;
    for case in FULL_UNIONS {
        let (children, logs): (Vec<_>, Vec<_>) = (1..=CHILDREN)
            .map(|doc| leaf(vec![Block::uniform([doc], 1.0)]))
            .unzip();
        let mut it = (case.build)(children);
        assert_eq!(
            drain_above(&mut it, min_competitive(0.5)),
            ids(1..=CHILDREN),
            "{}",
            case.name
        );
        let most = logs.iter().map(|log| log.borrow().list_bound_reads).max();
        // A few times per halving of the live children: each fold the union keeps is taken again
        // then. A union that asked on every read would ask about once per document.
        let few = 3 * CHILDREN.ilog2() as usize;
        assert!(
            most <= Some(few),
            "{}: a child was asked {most:?} times",
            case.name
        );
    }
}

/// An intersection works out its children's residual thresholds once per thresholded read, not
/// on every child move, so each child is asked for its list bound a few times per read rather
/// than once per move of any sibling.
#[test]
fn an_intersection_asks_its_children_for_their_list_bounds_a_few_times_per_read() {
    const CHILDREN: usize = 8;
    const DOCS: DocId = 50;
    let (children, logs): (Vec<_>, Vec<_>) = (0..CHILDREN)
        .map(|_| leaf(vec![Block::uniform(1..=DOCS, 1.0)]))
        .unzip();
    let mut it = Intersection::new(children, 1.0, false);
    assert_eq!(drain_above(&mut it, min_competitive(0.5)), ids(1..=DOCS));
    // The read that ends the drain asks too.
    let reads = DOCS as usize + 1;
    let most = logs.iter().map(|log| log.borrow().list_bound_reads).max();
    assert!(
        most <= Some(3 * reads),
        "a child was asked {most:?} times over {reads} reads"
    );
}

#[test]
fn a_union_keeps_its_list_bound_until_half_its_children_end() {
    for case in FULL_UNIONS {
        let (a, _) = leaf(vec![Block::uniform([1], 3.0)]);
        let (b, _) = leaf(vec![Block::uniform(1..=2, 1.0)]);
        let (c, _) = leaf(vec![Block::uniform(1..=4, 1.0)]);
        let mut it = (case.build)(vec![a, b, c]);
        it.read().unwrap();
        assert_eq!(it.max_score(), 5.0, "{}", case.name);
        // Moving past 1 runs `a` off its end, but two of the three children folded are still
        // live, so the bound kept, which still counts `a`, stands.
        it.read().unwrap();
        assert_eq!(it.max_score(), 5.0, "{}", case.name);
        // Moving past 2 runs `b` off its end too, leaving one of three: the union refolds.
        it.read().unwrap();
        assert_eq!(it.max_score(), 1.0, "{}", case.name);
    }
}

/// A full union, of the variant `name` names, over children of any kind.
struct NestingUnion {
    name: &'static str,
    build: fn(Vec<DynIterator>) -> DynIterator,
}

const NESTING_UNIONS: &[NestingUnion] = &[
    NestingUnion {
        name: "full flat",
        build: |children| TypeErasedRQEIterator::boxed(UnionFullFlat::new(children)),
    },
    NestingUnion {
        name: "full heap",
        build: |children| TypeErasedRQEIterator::boxed(UnionFullHeap::new(children)),
    },
];

#[test]
fn a_rewound_union_forgets_the_list_bound_it_kept() {
    for case in NESTING_UNIONS {
        // `inner`'s bound falls once its strong child `a` ends, and rises again when the outer
        // union rewinds it.
        let (a, _) = leaf(vec![Block::uniform([1], 5.0)]);
        let (b, _) = leaf(vec![Block::uniform(1..=8, 1.0)]);
        let inner = (case.build)(vec![
            TypeErasedRQEIterator::boxed(a),
            TypeErasedRQEIterator::boxed(b),
        ]);
        let (c, _) = leaf(vec![Block::uniform(1..=8, 1.0)]);
        let mut it = (case.build)(vec![inner, TypeErasedRQEIterator::boxed(c)]);

        // Moving past 1 runs `a` off its end before the outer union first folds its bound.
        it.read().unwrap();
        it.read().unwrap();
        assert_eq!(it.max_score(), 2.0, "{}", case.name);

        it.rewind();
        assert_eq!(it.max_score(), 7.0, "{}", case.name);
        assert_eq!(
            drain_above(&mut it, min_competitive(3.0)),
            [1],
            "{}",
            case.name
        );
    }
}

#[test]
fn a_resumed_union_forgets_the_list_bound_it_kept() {
    let ctx = MockContext::new(0, 0);
    let guard = ctx.spec_read();
    for case in FULL_UNIONS {
        // `d` stands for a disk reader that, reopened, finds a document written while it was
        // suspended: 6, which only the bound after the resume covers.
        let d = Blocked::new(vec![Block::uniform(1..=4, 1.0), Block::uniform([6], 5.0)])
            .with_list_bound(0.0)
            .with_list_bound_until_resume(1.0);
        let (c, _) = leaf(vec![Block::uniform(1..=8, 1.0)]);
        let mut it = Box::new((case.build)(vec![d, c]));

        it.read().unwrap();
        assert_eq!(it.max_score(), 2.0, "{}", case.name);

        let ResumeOutcome::Ok(mut it) = it.suspend().resume(&guard).expect("resume failed") else {
            panic!("{}: expected an Ok resume", case.name);
        };
        assert_eq!(it.max_score(), 6.0, "{}", case.name);
        assert_eq!(
            drain_above(&mut *it, min_competitive(3.0)),
            [6],
            "{}",
            case.name
        );
    }
}

/// A MaxScore walk that fails after moving a child leaves the union on the document it last
/// yielded, with only a weak child still standing on it. A resume settles the union there,
/// backed by that child, and the drain goes on without repeating or losing a document.
#[test]
fn a_union_resumed_after_a_failed_max_score_walk_keeps_its_drain() {
    let ctx = MockContext::new(0, 0);
    let guard = ctx.spec_read();
    let theta = min_competitive(3.0);
    for case in FULL_UNIONS {
        // Under 3 `weak` is weak and `strong` essential; both match 1 and 3.
        let (strong, _) = leaf(vec![Block::uniform([1, 3], 5.0)]);
        let (weak, weak_log) = leaf(vec![Block::uniform([1, 3], 1.0)]);
        let mut it = Box::new((case.build)(vec![strong, weak]));
        let first = it
            .read_with_threshold(theta)
            .expect("read failed")
            .map(|r| r.doc_id);
        assert_eq!(first, Some(1), "{}", case.name);

        // The walk moves `strong` onto 3, then fails moving `weak`, which stays on 1.
        weak_log.borrow_mut().fail_next_skip = true;
        assert!(it.read_with_threshold(theta).is_err(), "{}", case.name);
        assert_eq!(visited(&weak_log), [1], "{}", case.name);

        let ResumeOutcome::Ok(mut it) = it.suspend().resume(&guard).expect("resume failed") else {
            panic!("{}: the union should stay on document 1", case.name);
        };
        let current = it.current().map(|r| r.doc_id);
        assert_eq!(current, Some(1), "{}", case.name);
        assert_eq!(drain_above(&mut *it, theta), [3], "{}", case.name);
    }
}

/// A flat union swaps its last live child into the slot of one that ran out. While enough children
/// stay live it keeps its MaxScore lanes, pointed at the children's new slots, so the child moved
/// into the slot moves with its own residual threshold, not with that of the child that left.
#[test]
fn a_flat_union_keeps_each_childs_residual_after_a_slot_swap() {
    // Under 8, `first` and `third` are weak and `second` essential. `first` runs out on the
    // first read, so `third` takes its slot 0 while two of the three children are still live.
    // `third`'s residual is 8 minus the other list bounds, 1 and 6: 1. Every later move of
    // `third` is onto the next document, a thresholded read that records it.
    let (first, _) = leaf(vec![Block::uniform([1], 1.0)]);
    let (second, _) = leaf(vec![Block::uniform(2..=20, 6.0)]);
    let (third, third_log) = leaf(vec![Block::uniform(1..=20, 3.0)]);
    let mut it = UnionFullFlat::new(vec![first, second, third]);
    let theta = min_competitive(8.0);

    let first_doc = it
        .read_with_threshold(theta)
        .expect("read failed")
        .map(|r| r.doc_id);
    assert_eq!(first_doc, Some(2));
    third_log.borrow_mut().last_threshold = None;

    // Every document from 2 on, where `second` and `third` both score, reaches 8.
    let rest: Vec<DocId> = (3..=20).collect();
    assert_eq!(drain_above(&mut it, theta), rest);
    assert_eq!(
        third_log.borrow().last_threshold,
        Some(min_competitive(1.0))
    );
}

/****************************** lagging children ******************************/

#[test]
fn intersection_rejects_a_target_by_a_lagging_childs_list_bound() {
    // `rare` leads. `common` is behind every target it proposes, in a block that ends before it,
    // so only its list bound covers the target: at 5 and 15 that rules the target out.
    let rare = || Block::tight(&[(5, 1.0), (15, 1.0), (25, 3.0)]);
    let (a, _) = leaf(vec![rare()]);
    let (b, b_log) = leaf(blocks_of_four(1..=30, 1.0));
    let mut it = Intersection::new(vec![a, b], 1.0, false);
    assert_eq!(drain_above(&mut it, min_competitive(3.5)), [25]);
    assert_eq!(visited(&b_log), [25]);

    // Without a list bound, `common` is moved onto every target to learn its bound.
    let a = Blocked::new(vec![rare()]);
    let b = Blocked::new(blocks_of_four(1..=30, 1.0));
    let b_log = b.log();
    let mut it = Intersection::new(vec![a, b], 1.0, false);
    assert_eq!(drain_above(&mut it, min_competitive(3.5)), [25]);
    assert_eq!(visited(&b_log), [5, 15, 25]);
}

#[test]
fn full_unions_pivot_past_an_earlier_block_end_by_its_childs_list_bound() {
    for case in FULL_UNIONS {
        // Before 15 only `a` can match, and its list bound alone cannot reach 3, so `a` is weak
        // and is first moved onto `b`'s first document, past the end of its own first block.
        let (a, a_log) = leaf(blocks_of_four(1..=20, 1.0));
        let (b, _) = leaf(vec![Block::uniform(15..=20, 2.5)]);
        let mut it = (case.build)(vec![a, b]);

        assert_eq!(
            drain_above(&mut it, min_competitive(3.0)),
            ids(15..=20),
            "{}",
            case.name
        );
        assert_eq!(visited(&a_log), ids(15..=20), "{}", case.name);
    }
}

#[test]
fn full_unions_stop_at_an_earlier_block_end_when_its_list_bound_reaches() {
    for case in FULL_UNIONS {
        // `a`'s list bound is its strong second block: past the end of its first one, `a` alone
        // may reach 3.
        let (a, a_log) = leaf(vec![
            Block::uniform(1..=5, 1.0),
            Block::uniform(6..=20, 3.0),
        ]);
        let (b, _) = leaf(vec![Block::uniform(12..=20, 2.5)]);
        let mut it = (case.build)(vec![a, b]);

        assert_eq!(
            drain_above(&mut it, min_competitive(3.0)),
            ids(6..=20),
            "{}",
            case.name
        );
        let mut expected = vec![1];
        expected.extend(6..=20);
        assert_eq!(visited(&a_log), expected, "{}", case.name);
    }
}

/****************************** early exit ******************************/

#[test]
fn intersection_ends_without_reading_when_its_list_bound_is_below_the_threshold() {
    let (a, a_log) = leaf(vec![Block::uniform(1..=4, 1.0)]);
    let (b, b_log) = leaf(vec![Block::uniform(1..=4, 1.0)]);
    let mut it = Intersection::new(vec![a, b], 1.0, false);
    assert_eq!(
        drain_above(&mut it, min_competitive(2.5)),
        Vec::<DocId>::new()
    );
    assert!(it.at_eof());
    assert_eq!(a_log.borrow().reads + a_log.borrow().skip_tos, 0);
    assert_eq!(b_log.borrow().reads + b_log.borrow().skip_tos, 0);
}

#[test]
fn intersection_keeps_reading_when_its_list_bound_equals_the_threshold() {
    let (a, _) = leaf(vec![Block::uniform(1..=4, 1.0)]);
    let (b, _) = leaf(vec![Block::uniform(1..=4, 1.0)]);
    let mut it = Intersection::new(vec![a, b], 1.0, false);
    assert_eq!(drain_above(&mut it, min_competitive(2.0)), ids(1..=4));
}

#[test]
fn full_unions_end_without_reading_when_their_list_bound_is_below_the_threshold() {
    for case in FULL_UNIONS {
        let (a, a_log) = leaf(vec![Block::uniform(1..=4, 1.0)]);
        let (b, b_log) = leaf(vec![Block::uniform(1..=4, 1.0)]);
        let mut it = (case.build)(vec![a, b]);
        assert_eq!(
            drain_above(&mut it, min_competitive(2.5)),
            Vec::<DocId>::new(),
            "{}",
            case.name
        );
        assert!(it.at_eof(), "{}", case.name);
        assert!(visited(&a_log).is_empty(), "{}", case.name);
        assert!(visited(&b_log).is_empty(), "{}", case.name);

        let (a, _) = leaf(vec![Block::uniform(1..=4, 1.0)]);
        let (b, _) = leaf(vec![Block::uniform(1..=4, 1.0)]);
        let mut it = (case.build)(vec![a, b]);
        assert_eq!(
            drain_above(&mut it, min_competitive(2.0)),
            ids(1..=4),
            "{}",
            case.name
        );
    }
}

#[test]
fn full_unions_end_once_the_children_left_cannot_reach_the_threshold() {
    for case in FULL_UNIONS {
        // Once the strong `a` runs out, `b` alone cannot reach 3.5: the union ends instead of
        // walking `b` to its end.
        let (a, _) = leaf(vec![Block::uniform(1..=5, 3.0)]);
        let (b, b_log) = leaf(vec![Block::uniform(1..=50, 1.0)]);
        let mut it = (case.build)(vec![a, b]);
        assert_eq!(
            drain_above(&mut it, min_competitive(3.5)),
            ids(1..=5),
            "{}",
            case.name
        );
        assert!(it.at_eof(), "{}", case.name);
        // `b` cannot reach 3.5 alone, so it never moves past the last document `a` proposes.
        assert_eq!(visited(&b_log), ids(1..=5), "{}", case.name);
    }
}

/****************************** MaxScore ******************************/

#[test]
fn full_unions_leave_weak_children_behind_a_candidate_the_others_rule_out() {
    for case in FULL_UNIONS {
        // `weak` cannot reach 3 alone. Document 10 cannot reach it either, `strong` scoring 1
        // there, so `weak` is only moved onto document 20.
        let (strong, _) = leaf(vec![Block::tight(&[(10, 1.0), (20, 5.0)])]);
        let (weak, weak_log) = leaf(vec![Block::uniform(1..=30, 1.0)]);
        let mut it = (case.build)(vec![strong, weak]);
        let doc = it
            .read_with_threshold(min_competitive(3.0))
            .expect("read failed")
            .map(|r| r.doc_id);
        assert_eq!(doc, Some(20), "{}", case.name);
        assert_eq!(visited(&weak_log), [20], "{}", case.name);
    }
}

#[test]
fn full_unions_split_their_children_afresh_as_the_threshold_rises() {
    for case in FULL_UNIONS {
        let (strong, _) = leaf(vec![Block::tight(&[(1, 4.0), (10, 4.0)])]);
        let (middle, middle_log) = leaf(vec![Block::tight(&[
            (1, 2.0),
            (2, 2.0),
            (3, 2.0),
            (11, 2.0),
        ])]);
        let (low, _) = leaf(vec![Block::tight(&[(1, 2.0), (12, 2.0)])]);
        let mut it = (case.build)(vec![strong, middle, low]);
        let mut read = |theta| {
            it.read_with_threshold(min_competitive(theta))
                .expect("read failed")
                .map(|r| r.doc_id)
        };
        // Under 3 only one of the two children bounded by 2 is weak; under 5 both are, so
        // `middle` proposes no candidate and its documents 2 and 3 are never visited.
        assert_eq!(read(3.0), Some(1), "{}", case.name);
        assert_eq!(read(5.0), None, "{}", case.name);
        assert_eq!(visited(&middle_log), [1, 11], "{}", case.name);
    }
}
