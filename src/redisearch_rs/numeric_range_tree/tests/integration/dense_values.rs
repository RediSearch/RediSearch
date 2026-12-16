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
    let mut tree = NumericRangeTree::new_dense(false, width);
    for id in [1, width - 1, width, width * 4 + 1] {
        tree.add(id as u64, id as f64, false, false, 0);
    }
    let initial = tree.dense_stats().unwrap();
    assert_eq!(initial.1, 3);
    assert!(tree.dense_values().unwrap().read().get(width * 2).is_nan());
    tree.invalidate_dense(1);
    tree.invalidate_dense(1);
    tree.invalidate_dense(width as u64);
    assert_eq!(tree.dense_stats().unwrap(), initial);
    let before = tree.mem_usage();
    tree.reclaim_dense();
    tree.reclaim_dense();
    assert_eq!(before - tree.mem_usage(), width * 8);
    assert_eq!(
        tree.dense_stats().unwrap(),
        (width, 2, initial.2 - width * 8)
    );
    let column = tree.dense_values().unwrap();
    let values = column.read();
    assert!(values.get(1).is_nan());
    assert!(values.get(width).is_nan());
    assert_eq!(values.get(width - 1), (width - 1) as f64);
    assert_eq!(values.get(width * 4 + 1), (width * 4 + 1) as f64);
}

#[test]
fn plain_fields_never_create_a_column_on_read() {
    let mut tree = NumericRangeTree::new(false);
    tree.add(1, 1.0, false, false, 0);
    assert!(tree.dense_values().is_none());
    assert!(tree.dense_stats().is_none());
}

#[test]
fn append_before_gc_keeps_the_tail() {
    let mut tree = NumericRangeTree::new_dense(false, 64);
    tree.add(1, 5.0, false, false, 0);
    tree.invalidate_dense(1);
    tree.add(2, -1.0, false, false, 0);
    tree.reclaim_dense();
    let column = tree.dense_values().unwrap();
    let values = column.read();
    assert_eq!(values.get(2), -1.0);
    assert!(values.get(1).is_nan());
}

#[test]
fn parked_handle_allows_indexing_and_collection() {
    let mut tree = NumericRangeTree::new_dense(false, 64);
    tree.add(1, 10.0, false, false, 0);
    let reader = tree.dense_values().unwrap();
    tree.invalidate_dense(1);
    tree.add(65, 20.0, false, false, 0);
    tree.reclaim_dense();
    assert_eq!(tree.dense_stats().unwrap().1, 1);
    assert!(reader.read().get(1).is_nan());
    assert_eq!(reader.read().get(65), 20.0);
}

#[test]
fn repeated_id_disables_dense_for_multivalued_documents() {
    let mut tree = NumericRangeTree::new_dense(false, 64);
    tree.add(1, 1.0, false, true, 0);
    tree.add(1, 2.0, false, true, 0);
    tree.add(2, 3.0, false, false, 0);
    assert!(tree.dense_values().is_none());
    assert_eq!(tree.num_entries(), 3);
}

#[test]
fn oversized_doc_id_releases_the_column() {
    let mut tree = NumericRangeTree::new_dense(false, 64);
    tree.add(1, 5.0, false, false, 0);
    tree.add((MAX_DENSE_DOC_ID + 1) as u64, 10.0, false, false, 0);
    assert!(tree.dense_stats().is_none());
}

#[test]
fn disabling_dense_on_schema_transition_does_not_restart_it() {
    let mut tree = NumericRangeTree::new_dense(false, 64);
    tree.add(1, 7.0, false, false, 0);
    let parked = tree.dense_values().unwrap();
    tree.disable_dense();
    tree.add(2, 8.0, false, false, 0);
    assert_eq!(tree.dense_bytes(), 0);
    assert!(tree.dense_values().is_none());
    let previous = parked.read();
    assert_eq!(previous.get(1), 7.0);
    assert!(previous.get(2).is_nan());
}
