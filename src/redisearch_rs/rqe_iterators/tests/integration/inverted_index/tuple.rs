/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The leaf iterator of a tuple range tree: the numeric leaf iterator over tuple records,
//! read through a per-slot filter.

use std::ptr::NonNull;

use inverted_index::codec::tuple::{KeyShape, Slot, SlotKind};
use inverted_index::{BranchMatch, FilterTupleReader, SlotMatch, TupleFilter};
use numeric_range_tree::{TupleKey, TupleRangeTree, scan_key_index_gc};
use query_types::QueryNodeType;
use rqe_core::{DocId, RS_FIELDMASK_ALL};
use rqe_iterators::{
    NoOpChecker, RQEIterator, RangeSource, ResumeOutcome, SkipToOutcome, TupleLeaf,
    TypeErasedRQEIterator, c2rust::CRQEIterator, index_load::IndexLoad, union_opaque::build_union,
};
use rqe_iterators_test_utils::{MockContext, ResumeOutcomeExt, revalidate_via_resume};

use crate::index_load::{FakeKey, bind, fake_key_ptr, sole_metric};

/// A key of `(color, size, value)`.
fn key(color: u32, size: u32, value: f64) -> TupleKey {
    TupleKey::new(&[Slot::Tag(color), Slot::Tag(size), Slot::Numeric(value)]).unwrap()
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

    /// Run `write` on the tree. The borrow ends with the call, so no `&mut` to the tree can
    /// outlive the write and alias a later [`Self::tree`] borrow.
    fn write<R>(&self, write: impl FnOnce(&mut TupleRangeTree) -> R) -> R {
        // SAFETY: the fixture owns the tree; tests only write it while iterators are
        // suspended, as the revalidation protocol requires.
        write(unsafe { &mut *self.tree.as_ptr() })
    }

    /// The tree of the given records: each document under each of its keys.
    fn with_records(records: &[(DocId, TupleKey)]) -> Self {
        let mut tree = Box::new(TupleRangeTree::with_compression(false));
        for &(d, k) in records {
            tree.add(d, k, false, true, 0);
        }
        Self {
            tree: NonNull::from(Box::leak(tree)),
        }
    }

    /// A leaf iterator over the root, keeping color `color`, or every key.
    fn leaf(&self, color: Option<u32>) -> TupleLeaf<'_> {
        self.leaf_of_colors(color.as_slice())
    }

    /// A leaf iterator over the root, keeping the colors `colors`, or every key if none.
    fn leaf_of_colors(&self, colors: &[u32]) -> TupleLeaf<'_> {
        let filter = (!colors.is_empty()).then(|| {
            let shape = KeyShape::new(&[SlotKind::Tag, SlotKind::Tag, SlotKind::Numeric]).unwrap();
            TupleFilter::new(
                shape,
                [BranchMatch {
                    slots: vec![
                        SlotMatch::points(colors.iter().map(|&c| u64::from(c))),
                        SlotMatch::ANY,
                        SlotMatch::ANY,
                    ]
                    .into_boxed_slice(),
                }],
            )
            .unwrap()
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
    f.write(|tree| tree.apply_gc_to_node(root, delta)).unwrap();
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
    f.write(|tree| {
        for d in 31..=400 {
            tree.add(d, key(1, 1, d as f64), false, true, 0);
        }
    });
    assert!(f.tree().num_leaves() > 1);
    assert!(matches!(
        revalidate_via_resume(it, &guard).unwrap(),
        ResumeOutcome::Aborted
    ));
}

#[test]
fn a_document_under_several_keys_is_read_through_the_filter_per_record() {
    let f = several_keys_fixture();
    let read = |it: &mut TupleLeaf<'_>| {
        let mut out = Vec::new();
        while let Some(r) = it.read().unwrap() {
            out.push((r.doc_id, r.as_numeric().unwrap()));
        }
        out
    };

    // Only the second record of 5 is color 2, and it is the one returned.
    assert_eq!(read(&mut f.leaf(Some(2))), vec![(5, 20.0), (8, 80.0)]);
    assert_eq!(read(&mut f.leaf(Some(1))), vec![(3, 30.0), (5, 10.0)]);
    // Both records of 5 match: the document is still returned once.
    assert_eq!(
        read(&mut f.leaf_of_colors(&[1, 2])),
        vec![(3, 30.0), (5, 10.0), (8, 80.0)]
    );

    // The seek lands on 5's first record, which color 2 rejects, and falls through to the
    // second.
    let mut it = f.leaf(Some(2));
    match it.skip_to(5).unwrap() {
        Some(SkipToOutcome::Found(r)) => {
            assert_eq!(r.doc_id, 5);
            assert_eq!(r.as_numeric(), Some(20.0));
        }
        other => panic!("expected 5, got {other:?}"),
    }
}

/// Document 5 under two colors with different values, 3 and 8 under one each.
fn several_keys_fixture() -> Fixture {
    Fixture::with_records(&[
        (3, key(1, 1, 30.0)),
        (5, key(1, 1, 10.0)),
        (5, key(2, 1, 20.0)),
        (8, key(2, 1, 80.0)),
    ])
}

/// Read `it` to the end, as `(document, loaded value)` pairs, checking each hit carries
/// exactly the one metric under `key`.
fn read_loaded<'index>(it: &mut dyn RQEIterator<'index>, key: &FakeKey) -> Vec<(DocId, f64)> {
    let mut out = Vec::new();
    while let Some(r) = it.read().unwrap() {
        let (metric_key, value) = sole_metric(r);
        assert_eq!(metric_key, fake_key_ptr(key));
        out.push((r.doc_id, value));
    }
    out
}

/// `$as` on a COMPOSITE condition loads the NUMERIC attribute of the record the hit matched,
/// which a tuple record carries as its value rather than in its key.
#[test]
fn index_loading_attaches_the_matched_records_number() {
    let f = several_keys_fixture();
    for (color, expected) in [(1, [(3, 30.0), (5, 10.0)]), (2, [(5, 20.0), (8, 80.0)])] {
        let mut key = FakeKey::new();
        let mut it = IndexLoad::new(f.leaf(Some(color)));
        bind(&mut it, &mut key);
        assert_eq!(read_loaded(&mut it, &key), expected, "color {color}");
    }
}

/// A document matched by several records, in one leaf or across the leaves of a union, is
/// returned once with the value of one of them.
#[test]
fn index_loading_a_document_with_several_matching_records_loads_one_of_them() {
    let f = several_keys_fixture();

    let mut key = FakeKey::new();
    let mut it = IndexLoad::new(f.leaf_of_colors(&[1, 2]));
    bind(&mut it, &mut key);
    let loaded = read_loaded(&mut it, &key);
    assert_eq!(
        loaded.iter().map(|&(d, _)| d).collect::<Vec<_>>(),
        [3, 5, 8]
    );
    assert!([10.0, 20.0].contains(&loaded[1].1), "{loaded:?}");

    // The shape `build_tuple_iterator` returns for a range over several leaves.
    let leaves = vec![
        CRQEIterator::from_rust_leaf(f.leaf(Some(1))),
        CRQEIterator::from_rust_leaf(f.leaf(Some(2))),
    ];
    let union = build_union(leaves, true, 20, QueryNodeType::Numeric, 1.0);
    let mut key = FakeKey::new();
    // SAFETY: `build_union` returns a valid, owning iterator handle.
    let mut it = IndexLoad::new(unsafe { CRQEIterator::new(union) });
    bind(&mut it, &mut key);
    let loaded = read_loaded(&mut it, &key);
    assert_eq!(
        loaded.iter().map(|&(d, _)| d).collect::<Vec<_>>(),
        [3, 5, 8]
    );
    assert_eq!((loaded[0].1, loaded[2].1), (30.0, 80.0));
    assert!([10.0, 20.0].contains(&loaded[1].1), "{loaded:?}");
}
