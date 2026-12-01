/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The leaf iterator of a NESTED field's tuple range tree: the numeric leaf iterator over
//! tuple records, read through a per-level filter.

use std::ops::Bound;
use std::ptr::NonNull;

use inverted_index::{BranchMatch, FilterTupleReader, LevelMatch, TupleFilter};
use numeric_range_tree::{TupleKey, TupleRangeTree, scan_key_index_gc};
use rqe_core::{DocId, RS_FIELDMASK_ALL};
use rqe_iterators::{
    NoOpChecker, RQEIterator, RangeSource, ResumeOutcome, SkipToOutcome, TupleLeaf,
    TypeErasedRQEIterator,
};
use rqe_iterators_test_utils::{MockContext, ResumeOutcomeExt, revalidate_via_resume};

/// A two-level key: `(color, size, value)`.
const fn key(color: u32, size: u32, value: f64) -> TupleKey {
    TupleKey {
        levels: [color, size, 0, 0],
        value,
    }
}

/// A tree owning documents `1..=n`, document `d` holding `(d % 3 + 1, d % 2 + 1, d)`, with
/// few enough keys to stay one leaf.
struct Fixture {
    tree: NonNull<TupleRangeTree>,
}

impl Fixture {
    fn new(n: DocId) -> Self {
        let mut tree = Box::new(TupleRangeTree::with_compression(false));
        for d in 1..=n {
            tree.add(
                d,
                key((d % 3 + 1) as u32, (d % 2 + 1) as u32, 7.0),
                false,
                true,
                0,
            );
        }
        Self {
            tree: NonNull::from(Box::leak(tree)),
        }
    }

    fn tree(&self) -> &TupleRangeTree {
        // SAFETY: the fixture owns the tree; nothing writes it during this borrow.
        unsafe { self.tree.as_ref() }
    }

    fn tree_mut(&self) -> &mut TupleRangeTree {
        // SAFETY: the fixture owns the tree; tests only write it while iterators are
        // suspended, as the revalidation protocol requires.
        unsafe { &mut *self.tree.as_ptr() }
    }

    /// A leaf iterator over the root, keeping color `color`, or every key.
    fn leaf(&self, color: Option<u32>) -> TupleLeaf<'_> {
        let filter = color.map(|c| {
            TupleFilter::new([BranchMatch {
                levels: [
                    LevelMatch::set([c], false),
                    LevelMatch::Any,
                    LevelMatch::Any,
                    LevelMatch::Any,
                ],
                start: Bound::Unbounded,
                end: Bound::Unbounded,
            }])
        });
        let node = self.tree().root_index();
        let range = self.tree().node(node).range().unwrap();
        let reader = FilterTupleReader::new(filter, range.key_reader());
        // SAFETY: the source locates the range the reader reads, and the fixture's tree
        // pointer is the owner's.
        unsafe {
            TupleLeaf::new(
                reader,
                NoOpChecker,
                Some(RangeSource::new(self.tree, node)),
                None,
                None,
            )
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // SAFETY: leaked in `new`, freed once.
        drop(unsafe { Box::from_raw(self.tree.as_ptr()) });
    }
}

fn read_all(it: &mut dyn RQEIterator<'_>) -> Vec<DocId> {
    let mut ids = Vec::new();
    while let Some(r) = it.read().unwrap() {
        assert_eq!(
            r.field_mask, RS_FIELDMASK_ALL,
            "a query sees a numeric result"
        );
        assert_eq!(r.as_numeric(), Some(7.0), "the matched record's value");
        ids.push(r.doc_id);
    }
    ids
}

#[test]
fn a_filtered_leaf_returns_its_keys_as_numeric_results() {
    let f = Fixture::new(30);
    assert_eq!(f.tree().num_leaves(), 1);
    assert_eq!(read_all(&mut f.leaf(None)), (1..=30).collect::<Vec<_>>());
    // Color 1 is `d % 3 == 0`.
    assert_eq!(
        read_all(&mut f.leaf(Some(1))),
        (3..=30).step_by(3).collect::<Vec<_>>()
    );
}

#[test]
fn skip_to_lands_on_the_next_kept_document() {
    let f = Fixture::new(30);
    let mut it = f.leaf(Some(1));
    match it.skip_to(6).unwrap() {
        Some(SkipToOutcome::Found(r)) => assert_eq!(r.doc_id, 6),
        other => panic!("expected 6, got {other:?}"),
    }
    match it.skip_to(7).unwrap() {
        Some(SkipToOutcome::NotFound(r)) => {
            assert_eq!(r.doc_id, 9);
            assert_eq!(r.field_mask, RS_FIELDMASK_ALL);
        }
        other => panic!("expected 9, got {other:?}"),
    }
    assert!(it.skip_to(31).unwrap().is_none());
    assert!(it.at_eof());
}

#[test]
fn a_suspended_read_resumes_after_a_gc_and_aborts_after_a_split() {
    let ctx = MockContext::new(0, 0);
    let f = Fixture::new(30);
    let mut it = TypeErasedRQEIterator::new(Box::new(f.leaf(Some(1))));
    let first = it.read().unwrap().unwrap().doc_id;
    assert_eq!(first, 3);

    // Collect documents 6..=12 while the reader is parked.
    let live = |d: DocId| !(6..=12).contains(&d);
    let root = f.tree().root_index();
    let entries = f.tree().node(root).range().unwrap().entries();
    let delta = scan_key_index_gc::<TupleKey>(entries, live, true, |_, _| {})
        .unwrap()
        .unwrap();
    let revision = f.tree().revision_id();
    f.tree_mut().apply_gc_to_node(root, delta).unwrap();
    assert_eq!(f.tree().revision_id(), revision, "GC alone keeps the shape");

    let guard = ctx.spec_read();
    let mut it = match revalidate_via_resume(it, &guard).unwrap() {
        ResumeOutcome::Ok(it) | ResumeOutcome::Moved(it) => it,
        ResumeOutcome::Aborted => panic!("an unchanged shape keeps the reader"),
    };
    let rest = read_all(&mut it);
    assert_eq!(rest, vec![15, 18, 21, 24, 27, 30]);

    // A split while parked changes the revision: the reader cannot trust its range.
    it.rewind();
    let mut it = revalidate_via_resume(it, &guard).unwrap().expect_ok();
    assert!(it.read().unwrap().is_some());
    for d in 31..=400 {
        f.tree_mut().add(d, key(1, 1, d as f64), false, true, 0);
    }
    assert!(f.tree().num_leaves() > 1);
    assert!(matches!(
        revalidate_via_resume(it, &guard).unwrap(),
        ResumeOutcome::Aborted
    ));
}
