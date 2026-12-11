/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The query deadline in [`RQEIterator::read_with_threshold`] of the composites: a thresholded
//! read can pass over many documents in one call, so it stops at the deadline and resumes where
//! it stood.

use proptest::prelude::*;
use query_types::QueryNodeType;
use rqe_core::DocId;
use rqe_iterators::{
    Intersection, RQEIterator, RQEIteratorError, SkipToOutcome, TypeErasedRQEIterator,
    UnionFullFlat, UnionFullHeap, UnionQuickFlat, UnionQuickHeap,
    c2rust::CRQEIterator,
    score_bound::MinCompetitiveScore,
    union_opaque::build_union,
    utils::{NoTimeoutChecker, TimeoutContext},
};
use rqe_iterators_test_utils::{ContractChecker, MockContext};

use crate::{
    timeout_context::set_deadline,
    utils::blocked::{Block, Blocked, drain_above, tree},
};

/// More stops than any test drain needs; reaching it means retried calls are not progressing.
const MAX_STOPS: usize = 10_000;

/// A deadline that passes at its `after`-th check.
pub(crate) struct ExpiresAfter {
    checks: u32,
    after: u32,
}

impl ExpiresAfter {
    pub(crate) const fn new(after: u32) -> Self {
        Self { checks: 0, after }
    }
}

impl TimeoutContext for ExpiresAfter {
    fn check_timeout(&mut self) -> Result<(), RQEIteratorError> {
        self.checks += 1;
        if self.checks >= self.after {
            Err(RQEIteratorError::Stopped)
        } else {
            Ok(())
        }
    }

    fn reset_counter(&mut self) {}
}

/// Drains `it` as [`drain_above`] does, except that every call gets a deadline passing at its
/// `after`-th check, and a stopped call is retried, as the next cursor read would. Returns the
/// documents and how many calls stopped.
pub(crate) fn drain_with_stops<'index>(
    it: &mut impl RQEIterator<'index>,
    min_competitive_score: MinCompetitiveScore,
    after: u32,
) -> (Vec<DocId>, usize) {
    let (mut docs, mut stops) = (Vec::new(), 0);
    loop {
        match it.read_with_threshold(min_competitive_score, &mut ExpiresAfter::new(after)) {
            Ok(Some(r)) => docs.push(r.doc_id),
            Ok(None) => return (docs, stops),
            Err(RQEIteratorError::Stopped) => {
                stops += 1;
                // Each stopped call must still move something on, or the retries never end.
                assert!(
                    stops <= MAX_STOPS,
                    "{stops} stops: a stopped call made no progress"
                );
            }
            Err(error) => panic!("read failed: {error:?}"),
        }
    }
}

fn min_competitive(theta: f64) -> MinCompetitiveScore {
    MinCompetitiveScore::new(theta).expect("a positive threshold")
}

/// One weak child far ahead, and one with two weak blocks before a strong one.
fn union_children() -> Vec<Blocked<'static>> {
    vec![
        Blocked::new(vec![Block::uniform([40], 0.0)]),
        Blocked::new(vec![
            Block::uniform(1..=4, 1.0),
            Block::uniform(5..=8, 1.0),
            Block::uniform(9..=12, 4.0),
        ]),
    ]
}

type UnionBuilder = fn(Vec<Blocked<'static>>) -> TypeErasedRQEIterator<'static>;

const UNIONS: [(&str, UnionBuilder); 4] = [
    ("full flat", |c| {
        TypeErasedRQEIterator::boxed(UnionFullFlat::new(c))
    }),
    ("full heap", |c| {
        TypeErasedRQEIterator::boxed(UnionFullHeap::new(c))
    }),
    ("quick flat", |c| {
        TypeErasedRQEIterator::boxed(UnionQuickFlat::new(c))
    }),
    ("quick heap", |c| {
        TypeErasedRQEIterator::boxed(UnionQuickHeap::new(c))
    }),
];

/// The deadline as the index result processor hands it on: through `ReadWithThreshold` with the
/// query's request limits, on a root that is profiled or not. The weak blocks outnumber the
/// steps between two clock reads, so the expired deadline is seen.
#[test]
#[cfg_attr(miri, ignore = "miri has no clock_gettime(CLOCK_MONOTONIC_RAW)")]
fn an_expired_request_deadline_stops_a_thresholded_read_through_the_c_api() {
    let ctx = MockContext::new(100, 10);
    set_deadline(&ctx, -1);
    // SAFETY: the mock owns a valid search context for as long as it lives.
    let limits = unsafe { (*ctx.sctx().as_ptr()).limits };
    for profiled in [false, true] {
        let weak = Blocked::new((1..=300).map(|doc| Block::uniform([doc], 1.0)).collect());
        let far = Blocked::new(vec![Block::uniform([1000], 0.0)]);
        let children = vec![far, weak]
            .into_iter()
            .map(CRQEIterator::from_rust_leaf)
            .collect();
        let raw = build_union(
            children,
            false,
            0,
            QueryNodeType::Union,
            1.0,
            rqe_iterators::score_bound::BoundComposition::Conservative,
        );
        // SAFETY: `build_union` returns a uniquely-owned header with every callback set.
        let root = unsafe { CRQEIterator::new(raw) };
        let root = if profiled { root.into_profiled() } else { root };
        let header = root.as_raw();
        // SAFETY: the header is valid while `root` lives, and every callback is set.
        let read = unsafe { header.as_ref() }
            .ReadWithThreshold
            .expect("set by build_union");
        // SAFETY: `header` is valid and owned by `root`; `limits` outlives the call.
        let status = unsafe { read(header.as_ptr(), 3.0, limits) };
        assert_eq!(
            status,
            ffi::IteratorStatus_ITERATOR_STOPPED,
            "profiled: {profiled}"
        );
        // SAFETY: as above.
        assert!(!unsafe { header.as_ref() }.atEOF, "profiled: {profiled}");
    }
}

#[test]
fn a_union_stops_at_the_deadline_and_resumes_where_it_stood() {
    for (name, build) in UNIONS {
        let mut it = build(union_children());
        let stopped = it.read_with_threshold(min_competitive(3.0), &mut ExpiresAfter::new(1));
        assert!(
            matches!(stopped, Err(RQEIteratorError::Stopped)),
            "{name}: {stopped:?}"
        );
        assert!(!it.at_eof(), "{name}: a stop does not end the union");

        let (docs, stops) = drain_with_stops(&mut it, min_competitive(3.0), 2);
        assert_eq!(docs, (9..=12).collect::<Vec<_>>(), "{name}");
        assert!(stops > 0, "{name}: the weak blocks take more than one step");
    }
}

/// The first document both children hold is competitive, and the deadline passes before the
/// intersection has decided it: the next read must still yield it.
#[test]
fn an_intersection_resumes_on_the_target_it_stopped_at() {
    let children = vec![
        Blocked::new(vec![Block::uniform(1..=4, 5.0)]),
        Blocked::new(vec![Block::uniform(1..=4, 5.0)]),
    ];
    let mut it = Intersection::new(children, 1.0, false);
    let stopped = it.read_with_threshold(min_competitive(3.0), &mut ExpiresAfter::new(1));
    assert!(matches!(stopped, Err(RQEIteratorError::Stopped)));

    let doc = it
        .read_with_threshold(min_competitive(3.0), &mut NoTimeoutChecker)
        .expect("read failed")
        .map(|r| r.doc_id);
    assert_eq!(doc, Some(1));
}

/// After a stop, a `skip_to` to a document before the pending target must not seek the child that
/// already stands on it backwards.
#[test]
fn a_skip_to_after_a_stop_aligns_from_the_pending_target() {
    let children = (0..2)
        .map(|_| ContractChecker::new(Blocked::new(vec![Block::uniform(10..=12, 5.0)])))
        .collect();
    let mut it = Intersection::new(children, 1.0, false);
    let stopped = it.read_with_threshold(min_competitive(3.0), &mut ExpiresAfter::new(1));
    assert!(matches!(stopped, Err(RQEIteratorError::Stopped)));

    match it.skip_to(5).expect("skip_to failed") {
        Some(SkipToOutcome::NotFound(r)) => assert_eq!(r.doc_id, 10),
        other => panic!("expected to land on 10, not found: {other:?}"),
    }
}

#[test]
fn an_intersection_drained_with_stops_yields_what_an_unstopped_drain_does() {
    let children = || {
        vec![
            Blocked::new(vec![
                Block::uniform(1..=10, 1.0),
                Block::uniform(11..=20, 3.0),
            ]),
            Blocked::new(vec![Block::uniform(1..=20, 1.0)]),
        ]
    };
    let mut it = Intersection::new(children(), 1.0, false);
    let (docs, stops) = drain_with_stops(&mut it, min_competitive(3.0), 2);
    assert!(stops > 0);
    assert_eq!(
        docs,
        drain_above(
            &mut Intersection::new(children(), 1.0, false),
            min_competitive(3.0)
        )
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// However often the deadline stops a thresholded read, resuming it yields the documents an
    /// unstopped drain does.
    #[test]
    #[cfg_attr(miri, ignore = "Hundreds of random trees: too slow under Miri")]
    fn stopping_and_resuming_keeps_every_competitive_document(
        tree in tree(40, 30, true),
        theta in 0.5f64..8.0,
        after in 2u32..=4,
    ) {
        let min = min_competitive(theta);
        let unstopped = drain_above(&mut tree.build(&mut Vec::new()), min);
        let (stopped, _) = drain_with_stops(&mut tree.build(&mut Vec::new()), min, after);
        prop_assert_eq!(stopped, unstopped);
    }
}

/// A MaxScore walk that stops after moving the child its last document stood on leaves the union
/// on that document with no child backing it; suspending and resuming it there must still keep
/// the documents left.
#[test]
fn a_union_suspended_after_a_stopped_max_score_walk_resumes_its_drain() {
    use rqe_iterators::{RQESuspendedIterator, ResumeOutcome};

    macro_rules! check {
        ($union:ident) => {{
            let strong = Blocked::new(vec![Block::uniform(1..=2, 5.0)]).with_list_bound(0.0);
            let weak = Blocked::new(vec![Block::uniform([10], 1.0)]).with_list_bound(0.0);
            let mut union = Box::new($union::new(vec![strong, weak]));
            let theta = min_competitive(3.0);
            let name = stringify!($union);

            let first = union
                .read_with_threshold(theta, &mut NoTimeoutChecker)
                .unwrap();
            assert_eq!(first.map(|r| r.doc_id), Some(1), "{name}");
            // The walk moves the strong child onto 2 before its first deadline check.
            let stopped = union.read_with_threshold(theta, &mut ExpiresAfter::new(1));
            assert!(matches!(stopped, Err(RQEIteratorError::Stopped)), "{name}");

            let mock_ctx = MockContext::new(0, 0);
            let guard = mock_ctx.spec_read();
            // A union that moved on resume stands on a document it has not yielded yet, which
            // the caller emits in place of a read.
            let (mut resumed, mut docs) =
                match union.suspend().resume(&guard).expect("resume failed") {
                    ResumeOutcome::Ok(it) => (it, vec![]),
                    ResumeOutcome::Moved(mut it) => {
                        let doc = it.current().expect("a moved union stands on a document");
                        let doc = doc.doc_id;
                        (it, vec![doc])
                    }
                    ResumeOutcome::Aborted => panic!("{name}: resume aborted the union"),
                };
            docs.extend(drain_above(&mut *resumed, theta));
            assert_eq!(docs, vec![2], "{name}");
        }};
    }
    check!(UnionFullFlat);
    check!(UnionFullHeap);
}
