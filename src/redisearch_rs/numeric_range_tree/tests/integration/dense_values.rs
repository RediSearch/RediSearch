/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use numeric_range_tree::{MAX_DENSE_DOC_ID, NumericRangeTree};
use rstest::rstest;

#[rstest]
fn gc_releases_only_empty_chunks(#[values(64, 128, 256, 512, 1024, 4096)] width: usize) {
    let mut tree = NumericRangeTree::new(false);
    for id in [1, width - 1, width, width * 4 + 1] {
        tree.add(id as u64, id as f64, false, false, 0);
    }
    let column = tree
        .dense_values(width, |_| true, || true, || true)
        .unwrap();
    assert!(column.get(width * 2).is_nan());
    assert!(column.get(width * 7).is_nan());
    drop(column);
    let initial = tree.dense_stats().unwrap();
    tree.invalidate_dense(1);
    tree.invalidate_dense(1);
    tree.invalidate_dense(width as u64);
    assert_eq!(tree.dense_stats().unwrap(), initial);
    tree.reclaim_dense();
    tree.reclaim_dense();
    assert_eq!(
        tree.dense_stats().unwrap(),
        (width, 2, initial.2 - width * 8)
    );
    let values = tree
        .dense_values(width, |_| panic!("unexpected rebuild"), || true, || true)
        .unwrap();
    assert!(values.get(1).is_nan());
    assert!(values.get(width).is_nan());
    assert_eq!(values.get(width - 1), (width - 1) as f64);
    assert_eq!(values.get(width * 4 + 1), (width * 4 + 1) as f64);
}

#[test]
fn append_before_gc_keeps_the_tail() {
    let mut tree = NumericRangeTree::new(false);
    tree.add(1, 5., false, false, 0);
    drop(tree.dense_values(64, |_| true, || true, || true).unwrap());
    tree.invalidate_dense(1);
    tree.add(2, -1., false, false, 0);
    tree.reclaim_dense();
    let values = tree
        .dense_values(64, |_| panic!("unexpected rebuild"), || true, || true)
        .unwrap();
    assert_eq!(values.get(2), -1.);
    assert!(values.get(1).is_nan());
}

#[test]
fn parked_snapshot_is_immutable_and_rebuild_excludes_dead_postings() {
    let mut tree = NumericRangeTree::new(false);
    tree.add(1, 10., false, false, 0);
    tree.add(2, 20., false, false, 0);
    let old = tree.dense_values(64, |_| true, || true, || true).unwrap();
    tree.invalidate_dense(1);
    assert!(tree.dense_stats().is_none());
    assert_eq!(old.get(1), 10.);
    let new = tree
        .dense_values(64, |id| id != 1, || true, || true)
        .unwrap();
    assert!(new.get(1).is_nan());
    assert_eq!(new.get(2), 20.);
}

#[test]
fn failed_builds_publish_no_partial_column() {
    let mut tree = NumericRangeTree::new(false);
    tree.add(1, 5., false, false, 0);
    assert!(tree.dense_values(65, |_| true, || true, || true).is_none());
    assert!(tree.dense_values(64, |_| true, || true, || false).is_none());
    assert!(tree.dense_values(64, |_| true, || false, || true).is_none());
    tree.add((MAX_DENSE_DOC_ID + 1) as u64, 10., false, false, 0);
    assert!(tree.dense_values(64, |_| true, || true, || true).is_none());
    assert!(tree.dense_stats().is_none());
}
