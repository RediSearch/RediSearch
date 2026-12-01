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
use rqe_core::DocId;
use rqe_iterators::{
    Intersection, RQEIterator, RQEIteratorError, UnionFullFlat, UnionFullHeap, UnionQuickFlat,
    UnionQuickHeap,
    score_bound::MinCompetitiveScore,
    utils::{NoTimeoutChecker, TimeoutContext},
};

use crate::utils::blocked::{Block, Blocked, drain_above, tree};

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
            Err(RQEIteratorError::Stopped) => stops += 1,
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

type UnionBuilder = fn(Vec<Blocked<'static>>) -> Box<dyn RQEIterator<'static>>;

const UNIONS: [(&str, UnionBuilder); 4] = [
    ("full flat", |c| Box::new(UnionFullFlat::new(c))),
    ("full heap", |c| Box::new(UnionFullHeap::new(c))),
    ("quick flat", |c| Box::new(UnionQuickFlat::new(c))),
    ("quick heap", |c| Box::new(UnionQuickHeap::new(c))),
];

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
