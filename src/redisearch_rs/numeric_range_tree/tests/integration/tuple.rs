/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The tree keyed by packed [`TupleKey`]s: the same splitting, querying and collection as a
//! NUMERIC field's tree, on keys compared slot by slot.

use index_result::RSIndexResult;
use inverted_index::IndexReader as _;
use inverted_index::codec::tuple::{Slot, SlotKind, Tuple};
use numeric_range_tree::{RangeKey, RangeWindow, TupleKey, TupleRangeTree, scan_key_index_gc};
use rqe_core::DocId;

/// A key of two TAG slots and a NUMERIC one.
fn key(a: u32, b: u32, value: f64) -> TupleKey {
    TupleKey::new(&[Slot::Tag(a), Slot::Tag(b), Slot::Numeric(value)]).unwrap()
}

/// Every key the leaves hold, in leaf order, with each leaf's bounds checked to hold them.
fn keys_by_leaf(tree: &TupleRangeTree) -> Vec<Vec<TupleKey>> {
    let mut out = Vec::new();
    for node in tree.iter() {
        if !node.is_leaf() {
            continue;
        }
        let range = node.range().unwrap();
        let mut reader = range.key_reader();
        let mut result = RSIndexResult::build_numeric(0.0).build();
        let mut keys = Vec::new();
        while reader.next_record(&mut result).unwrap() {
            let k = Tuple::key_of(&result);
            assert_eq!(
                k.first_numeric().unwrap_or(0.0),
                result.as_numeric().unwrap()
            );
            assert!(range.min_val() <= k && k <= range.max_val());
            keys.push(k);
        }
        out.push(keys);
    }
    out
}

#[test]
fn keys_split_level_by_level_and_leaves_are_disjoint_in_key_order() {
    let mut tree = TupleRangeTree::with_compression(false);
    let mut doc: DocId = 0;
    for a in 1..=20 {
        for b in 1..=5 {
            for v in 0..20 {
                doc += 1;
                tree.add(doc, key(a, b, f64::from(v)), false, false, 0);
            }
        }
    }
    assert!(tree.num_leaves() > 4);
    assert_eq!(tree.num_entries(), 2000);
    // Pre-order from the right: reverse it to compare leaves left to right.
    let mut leaves = keys_by_leaf(&tree);
    leaves.reverse();
    let bounds: Vec<_> = leaves
        .iter()
        .filter(|l| !l.is_empty())
        .map(|l| {
            let min = *l.iter().min().unwrap();
            let max = *l.iter().max().unwrap();
            (min, max)
        })
        .collect();
    for w in bounds.windows(2) {
        assert!(w[0].1 < w[1].0, "leaves overlap: {w:?}");
    }
}

#[test]
fn a_median_equal_to_the_minimum_moves_up_one_ulp() {
    let mut tree = TupleRangeTree::with_compression(false);
    // Two keys, so cardinality never splits; size overflow does, at a median equal to the
    // smaller key.
    for d in 1..=11_000 {
        let k = if d <= 10_000 {
            key(1, 1, 5.0)
        } else {
            key(1, 2, 5.0)
        };
        tree.add(d, k, false, false, 0);
    }
    assert_eq!(tree.num_leaves(), 2);
    assert_eq!(tree.root().split_value(), Some(key(1, 1, 5.0f64.next_up())));
    let leaves = keys_by_leaf(&tree);
    assert!(
        leaves
            .iter()
            .any(|l| l.len() == 10_000 && l.iter().all(|k| *k == key(1, 1, 5.0)))
    );
}

#[test]
fn a_median_at_infinity_splits_below_the_next_key() {
    let mut tree = TupleRangeTree::with_compression(false);
    for d in 1..=11_000 {
        let k = if d <= 10_000 {
            key(1, 1, f64::INFINITY)
        } else {
            key(2, 1, f64::NEG_INFINITY)
        };
        tree.add(d, k, false, false, 0);
    }
    assert_eq!(tree.num_leaves(), 2);
    // The packed key plus one: past `+inf`, below every key of the next second slot.
    let split = tree.root().split_value().unwrap();
    assert_eq!(split, key(1, 1, f64::INFINITY).next_up());
    assert!(key(1, 1, f64::INFINITY) < split && split < key(1, 2, f64::NEG_INFINITY));
    for leaf in keys_by_leaf(&tree) {
        assert!(!leaf.is_empty(), "both sides of the split hold a key");
    }
}

#[test]
fn many_documents_on_one_key_stay_in_one_leaf() {
    let mut tree = TupleRangeTree::with_compression(false);
    for d in 1..=30_000 {
        tree.add(d, key(3, 3, 1.0), false, false, 0);
    }
    assert_eq!(tree.num_leaves(), 1);
    assert_eq!(tree.root().range().unwrap().cardinality(), 1);
}

#[test]
fn cardinality_counts_keys_that_differ_only_by_level() {
    let mut tree = TupleRangeTree::with_compression(false);
    for d in 1..=10 {
        tree.add(d, key(1, d as u32, 0.0), false, false, 0);
    }
    let card = tree.root().range().unwrap().cardinality();
    // A 64-register estimate: about 13% off either way.
    assert!((7..=13).contains(&card), "{card}");
}

#[test]
fn different_prefixes_share_a_leaf_and_find_it_once_each() {
    let mut tree = TupleRangeTree::with_compression(false);
    for d in 1..=8 {
        tree.add(d, key(d as u32, 1, 0.0), false, false, 0);
    }
    assert_eq!(tree.num_leaves(), 1);
    let root = tree.root_index();
    for a in [2, 5] {
        let nodes = tree.find_key_nodes(
            key(a, 0, f64::NEG_INFINITY),
            key(a, u32::MAX, f64::INFINITY),
            true,
            RangeWindow::UNBOUNDED,
        );
        assert_eq!(nodes, vec![root]);
    }
    // A prefix past every key finds nothing.
    assert!(
        tree.find_key_nodes(
            key(9, 0, f64::NEG_INFINITY),
            key(9, u32::MAX, f64::INFINITY),
            true,
            RangeWindow::UNBOUNDED,
        )
        .is_empty()
    );
}

#[test]
fn gc_reclaims_the_records_of_gone_documents() {
    let mut tree = TupleRangeTree::with_compression(false);
    for d in 1..=500 {
        tree.add(d, key((d % 7 + 1) as u32, 1, d as f64), false, false, 0);
    }
    let before = tree.num_entries();
    let live = |d: DocId| d % 4 != 0;
    let nodes: Vec<_> = tree.indexed_post_order_iter().map(|(n, _)| n).collect();
    let deltas: Vec<_> = nodes
        .iter()
        .filter_map(|&n| {
            let range = tree.node(n).range()?;
            scan_key_index_gc::<TupleKey>(range.entries(), live, tree.node(n).is_leaf(), |_, _| {})
                .unwrap()
                .map(|d| (n, d))
        })
        .collect();
    for (n, d) in deltas {
        tree.apply_gc_to_node(n, d).unwrap();
    }
    assert_eq!(tree.num_entries(), before - 125);
    let left: usize = keys_by_leaf(&tree).iter().map(Vec::len).sum();
    assert_eq!(left, 375);
}

/// A shape's keys: `n` distinct keys whose slots vary in every position.
fn keys_of_shape(kinds: &[SlotKind], n: u32) -> Vec<TupleKey> {
    (0..n)
        .map(|i| {
            let slots: Vec<_> = kinds
                .iter()
                .enumerate()
                .map(|(pos, kind)| {
                    // Each position changes at a different rate, so the key order is not the
                    // insertion order.
                    let v = (i / (1 + pos as u32 * 3)) % 40;
                    match kind {
                        SlotKind::Tag => Slot::Tag(v * 7 + pos as u32),
                        SlotKind::Numeric => {
                            Slot::Numeric(f64::from(v) - 20.5 + f64::from(i) / 1e4)
                        }
                    }
                })
                .collect();
            TupleKey::new(&slots).unwrap()
        })
        .collect()
}

#[test]
fn every_shape_splits_into_disjoint_leaves() {
    use SlotKind::{Numeric as N, Tag as T};
    for kinds in [
        &[T, N][..],
        &[N, N],
        &[N, T],
        &[T, T, N],
        &[T],
        &[T, N, T, N],
    ] {
        let mut tree = TupleRangeTree::with_compression(false);
        let keys = keys_of_shape(kinds, 6_000);
        for (d, k) in keys.iter().enumerate() {
            tree.add(d as DocId + 1, *k, false, false, 0);
        }
        assert_eq!(tree.num_entries(), keys.len());
        let mut leaves = keys_by_leaf(&tree);
        leaves.reverse();
        let bounds: Vec<_> = leaves
            .iter()
            .filter(|l| !l.is_empty())
            .map(|l| (*l.iter().min().unwrap(), *l.iter().max().unwrap()))
            .collect();
        // A shape with a single TAG slot has too few distinct keys to split.
        if kinds != [T] {
            assert!(bounds.len() > 1, "{kinds:?} never split");
        }
        for w in bounds.windows(2) {
            assert!(w[0].1 < w[1].0, "{kinds:?}: leaves overlap: {w:?}");
        }
    }
}

#[test]
fn a_median_equal_to_the_minimum_moves_to_the_next_key_in_every_shape() {
    use SlotKind::{Numeric as N, Tag as T};
    for kinds in [&[N, T][..], &[N, N], &[T, N], &[T, T]] {
        let make = |second: u32| {
            let slots: Vec<_> = kinds
                .iter()
                .enumerate()
                .map(|(i, k)| match (k, i) {
                    (T, 0) => Slot::Tag(1),
                    (T, _) => Slot::Tag(second),
                    (N, 0) => Slot::Numeric(5.0),
                    (N, _) => Slot::Numeric(f64::from(second)),
                })
                .collect();
            TupleKey::new(&slots).unwrap()
        };
        let mut tree = TupleRangeTree::with_compression(false);
        for d in 1..=11_000 {
            tree.add(
                d,
                if d <= 10_000 { make(1) } else { make(2) },
                false,
                false,
                0,
            );
        }
        assert_eq!(tree.num_leaves(), 2, "{kinds:?}");
        assert_eq!(
            tree.root().split_value(),
            Some(make(1).next_up()),
            "{kinds:?}"
        );
        let leaves = keys_by_leaf(&tree);
        assert!(
            leaves
                .iter()
                .any(|l| l.len() == 10_000 && l.iter().all(|k| *k == make(1)))
        );
    }
}

#[test]
fn zeros_and_infinities_keep_their_order() {
    // A zero in the first NUMERIC slot is stored as `+0`, as a NUMERIC field's is; one in a
    // later slot keeps its sign.
    let wide = |a: f64, b: f64| TupleKey::new(&[Slot::Numeric(a), Slot::Numeric(b)]).unwrap();
    let mut tree = TupleRangeTree::with_compression(false);
    let values = [f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY];
    for (d, v) in values.iter().enumerate() {
        tree.add(d as DocId + 1, wide(0.0, *v), false, false, 0);
    }
    tree.add(7, wide(-0.0, 5.0), false, false, 0);
    let mut read: Vec<_> = keys_by_leaf(&tree).into_iter().flatten().collect();
    read.sort();
    let mut expected: Vec<_> = values.iter().map(|v| wide(0.0, *v)).collect();
    expected.push(wide(0.0, 5.0));
    expected.sort();
    assert_eq!(read, expected);
    assert!(wide(0.0, -0.0) < wide(0.0, 0.0));
}

#[test]
fn the_keys_of_a_block_are_visited_in_order() {
    let mut tree = TupleRangeTree::with_compression(false);
    let keys: Vec<_> = (1..=10)
        .map(|d| key(d % 3, d % 5, f64::from(d) * -1.5))
        .collect();
    for (d, k) in keys.iter().enumerate() {
        tree.add(d as DocId + 1, *k, false, false, 0);
    }
    assert_eq!(tree.num_leaves(), 1);
    let range = tree.root().range().unwrap();
    let mut seen = Vec::new();
    range
        .entries()
        .for_each_key_in_block(0, |k| seen.push(k))
        .unwrap();
    assert_eq!(seen, keys);
}

/// `count` keys of series `(a, 1)`, numbers `0..count`.
fn series(a: u32, count: u32) -> Vec<TupleKey> {
    (0..count).map(|v| key(a, 1, f64::from(v))).collect()
}

/// The lowest key of series `(a, 1)`.
fn floor(a: u32) -> TupleKey {
    key(a, 1, 0.0).series_floor().unwrap()
}

#[test]
fn a_series_floor_sorts_below_its_series_and_above_the_ones_before() {
    let f = floor(2);
    assert!(key(1, 9, f64::INFINITY) < f);
    assert!(f < key(2, 1, f64::NEG_INFINITY));
    assert_eq!(key(2, 1, 7.0).series_floor(), Some(f));
    assert_eq!(f.series_floor(), Some(f));
}

#[test]
fn only_leading_tag_slots_make_a_series() {
    let numeric_first = TupleKey::new(&[Slot::Numeric(1.0), Slot::Tag(1)]).unwrap();
    let tags_only = TupleKey::new(&[Slot::Tag(1), Slot::Tag(2)]).unwrap();
    assert_eq!(numeric_first.series_floor(), None);
    assert_eq!(tags_only.series_floor(), None);
}

#[test]
fn a_split_moves_from_the_median_to_the_series_boundary() {
    // The median falls inside series 2, which starts at 30 of 100 keys.
    let mut keys = [series(1, 30), series(2, 70)].concat();
    keys.reverse();
    assert_eq!(TupleKey::split_point(&mut keys), floor(2));
}

#[test]
fn a_split_takes_the_series_boundary_nearest_the_median() {
    // The median's series spans 30..60 of 100 keys: its end is nearer than its start.
    let mut keys = [series(1, 30), series(2, 30), series(3, 40)].concat();
    assert_eq!(TupleKey::split_point(&mut keys), floor(3));
    // And its start, when that is nearer.
    let mut keys = [series(1, 45), series(2, 30), series(3, 25)].concat();
    assert_eq!(TupleKey::split_point(&mut keys), floor(2));
}

#[test]
fn a_series_filling_the_leaf_splits_at_the_median() {
    let mut keys = series(1, 100);
    assert_eq!(TupleKey::split_point(&mut keys), key(1, 1, 50.0));
}

#[test]
fn a_series_boundary_too_far_from_the_median_is_ignored() {
    let n = 100;
    let sliver = (n / numeric_range_tree::tuple::SERIES_SPLIT_MIN_SHARE - 1) as u32;
    let mut keys = [series(1, sliver), series(2, n as u32 - sliver)].concat();
    assert_eq!(
        TupleKey::split_point(&mut keys),
        key(2, 1, f64::from(50 - sliver))
    );
    // At the bound, the boundary is taken.
    let share = sliver + 1;
    let mut keys = [series(1, share), series(2, n as u32 - share)].concat();
    assert_eq!(TupleKey::split_point(&mut keys), floor(2));
}

#[test]
fn a_shape_without_a_series_splits_at_the_median() {
    let mut keys: Vec<_> = (0..100u32)
        .map(|v| TupleKey::new(&[Slot::Numeric(f64::from(v)), Slot::Tag(v % 3)]).unwrap())
        .collect();
    let median = keys[50];
    assert_eq!(TupleKey::split_point(&mut keys), median);
}

#[test]
fn a_numeric_split_stays_at_the_median() {
    let mut values: Vec<f64> = (0..101).rev().map(f64::from).collect();
    assert_eq!(<f64 as RangeKey>::split_point(&mut values), 50.0);
}

#[test]
fn a_leaf_splits_between_series_and_each_child_holds_whole_series() {
    let mut tree = TupleRangeTree::with_compression(false);
    // Few distinct keys, so the size overflow splits the leaf once, at the last add. The
    // median falls inside series 2, whose start is nearer than its end.
    let records = [(1, 3500), (2, 4000), (3, 2501)];
    let mut doc: DocId = 0;
    for (a, count) in records {
        for i in 0..count {
            doc += 1;
            tree.add(doc, key(a, 1, f64::from(i % 2)), false, false, 0);
        }
    }
    assert_eq!(tree.num_leaves(), 2);
    assert_eq!(tree.root().split_value(), Some(floor(2)));
    let mut leaves = keys_by_leaf(&tree);
    leaves.reverse();
    assert_eq!(leaves[0].len(), 3500);
    assert!(leaves[0].iter().all(|k| k.slot(0) == Slot::Tag(1)));
    assert!(leaves[1].iter().all(|k| k.slot(0) != Slot::Tag(1)));
}
