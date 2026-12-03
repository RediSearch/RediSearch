/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Collecting the records of deleted documents, and the counts kept beside the tree.

use std::collections::HashMap;

use crate::util::{Numeric, Tag, entries, tag};
use composite_index::{CompositeIndex, NodeGc, Record, Value, scan_node};
use inverted_index::DocLiveness;
use inverted_index::codec::tuple::Slot;
use numeric_range_tree::NodeIndex;
use rqe_core::DocId;

/// `(metric, period) -> value`.
fn observations() -> CompositeIndex {
    CompositeIndex::new(&[Tag, Tag, Numeric], false).unwrap()
}

fn num(value: f64) -> Value<'static> {
    Value::Numeric(value)
}

fn put(index: &mut CompositeIndex, doc: DocId, records: &[Record<'_>]) {
    index.index_document(doc, records).unwrap();
}

/// The scan of every node of the tree that has something to collect.
fn scan_all(index: &CompositeIndex, exists: impl DocLiveness + Copy) -> Vec<(NodeIndex, NodeGc)> {
    index
        .tree()
        .indexed_post_order_iter()
        .filter_map(|(idx, node)| {
            let range = node.range()?;
            let gc = scan_node(range.entries(), exists, node.is_leaf()).unwrap()?;
            Some((idx, gc))
        })
        .collect()
}

fn apply_all(
    index: &mut CompositeIndex,
    scans: Vec<(NodeIndex, NodeGc)>,
    rescan_with: Option<&dyn DocLiveness>,
) {
    for (idx, gc) in scans {
        index.apply_node_gc(idx, gc, rescan_with).unwrap();
    }
}

/// The records each ordinal of attribute `attribute` has in the tree.
fn truth(index: &CompositeIndex, attribute: usize) -> HashMap<u32, u64> {
    let mut counts = HashMap::new();
    for (_, key) in entries(index) {
        let Slot::Tag(ordinal) = key.slot(attribute) else {
            unreachable!("a TAG attribute");
        };
        *counts.entry(ordinal).or_insert(0) += 1;
    }
    counts
}

/// The counts of the dictionary of `attribute` are the records the tree holds, value by value.
fn assert_counts_are_the_trees(index: &CompositeIndex, attribute: usize, values: &[&str]) {
    let dictionary = index.dictionary(attribute).unwrap();
    let truth = truth(index, attribute);
    for value in values {
        let ordinal = dictionary.get(value.as_bytes()).unwrap();
        assert_eq!(
            dictionary.records_of(value.as_bytes()),
            truth.get(&ordinal).copied().unwrap_or(0),
            "{value}"
        );
    }
    assert_eq!(dictionary.live_values(), truth.len());
}

#[test]
fn a_series_left_without_records_stops_being_counted_and_keeps_its_ordinal() {
    let mut index = observations();
    put(
        &mut index,
        1,
        &[
            &[tag("a"), tag("x"), num(1.0)],
            &[tag("b"), tag("x"), num(2.0)],
        ],
    );
    put(&mut index, 2, &[&[tag("a"), tag("y"), num(3.0)]]);
    put(&mut index, 3, &[&[tag("b"), tag("x"), num(4.0)]]);
    assert_eq!(index.stats().distinct_prefixes, 3);
    assert_eq!(index.dictionary(0).unwrap().live_values(), 2);

    // Documents 1 and 2 are gone: `a` loses both its records, `b` one of its two.
    let exists = |id: DocId| id == 3;
    let scans = scan_all(&index, exists);
    apply_all(&mut index, scans, None);

    assert_eq!(index.num_records(), 1);
    assert_eq!(index.counted_records(), 1);
    let stats = index.stats();
    assert_eq!(stats.records, 1);
    assert_eq!(stats.distinct_prefixes, 1);
    let metric = index.dictionary(0).unwrap();
    assert_eq!(metric.live_values(), 1);
    assert_eq!(metric.records_of(b"a"), 0);
    assert_eq!(metric.records_of(b"b"), 1);
    assert_eq!(index.dictionary(1).unwrap().live_values(), 1);
    assert_counts_are_the_trees(&index, 0, &["a", "b"]);
    assert_counts_are_the_trees(&index, 1, &["x", "y"]);

    // The value is still known: a query for it finds nothing, and a document that brings it
    // back gets its own ordinal again. No other value was given it.
    assert_eq!(metric.get(b"a"), Some(1));
    put(&mut index, 4, &[&[tag("c"), tag("x"), num(5.0)]]);
    put(&mut index, 5, &[&[tag("a"), tag("x"), num(6.0)]]);
    let metric = index.dictionary(0).unwrap();
    assert_eq!(metric.get(b"c"), Some(3));
    assert_eq!(metric.get(b"a"), Some(1));
    assert_eq!(metric.live_values(), 3);
    assert_eq!(index.stats().distinct_prefixes, 3);
}

#[test]
fn a_collection_of_a_split_tree_keeps_every_count_equal_to_the_trees() {
    let metrics = ["m0", "m1", "m2"];
    let periods = ["p0", "p1", "p2", "p3", "p4", "p5", "p6"];
    let mut index = observations();
    for doc in 1..=3000u64 {
        let metric = metrics[(doc % 3) as usize];
        let period = periods[(doc % 7) as usize];
        // Many distinct numbers, so that the tree splits.
        put(
            &mut index,
            doc,
            &[&[tag(metric), tag(period), num((doc % 700) as f64)]],
        );
    }
    assert!(index.tree().num_leaves() > 1, "the tree must have split");
    assert_eq!(index.counted_records(), 3000);

    // `m0` goes away entirely, as does every fifth document of the others.
    let exists = |id: DocId| !id.is_multiple_of(3) && !id.is_multiple_of(5);
    let scans = scan_all(&index, exists);
    assert!(scans.len() > 1);
    apply_all(&mut index, scans, None);

    let expected = (1..=3000u64).filter(|id| exists(*id)).count();
    assert_eq!(index.num_records(), expected);
    assert_eq!(index.counted_records(), expected as u64);
    assert_eq!(index.dictionary(0).unwrap().live_values(), 2);
    assert_eq!(index.dictionary(0).unwrap().records_of(b"m0"), 0);
    assert_counts_are_the_trees(&index, 0, &metrics);
    assert_counts_are_the_trees(&index, 1, &periods);
    // A series is `(metric, period)`: of the 21 there were, the 14 of `m1` and `m2` remain.
    assert_eq!(index.stats().distinct_prefixes, 14);

    // Nothing left to collect.
    assert!(scan_all(&index, exists).is_empty());
}

#[test]
fn a_last_block_that_grew_since_the_scan_stays_counted_until_a_scan_collects_it() {
    let mut index = observations();
    put(&mut index, 1, &[&[tag("a"), tag("x"), num(1.0)]]);
    put(&mut index, 2, &[&[tag("a"), tag("x"), num(2.0)]]);

    let exists = |id: DocId| id > 2;
    let scans = scan_all(&index, exists);
    // A document written after the scan grows the only block, which is also the last.
    put(&mut index, 3, &[&[tag("b"), tag("x"), num(3.0)]]);
    apply_all(&mut index, scans, None);

    // Denied: the records are still in the tree, and still counted.
    assert_eq!(index.num_records(), 3);
    assert_eq!(index.counted_records(), 3);
    assert_counts_are_the_trees(&index, 0, &["a", "b"]);

    // The next scan collects them, and the counts follow.
    let scans = scan_all(&index, exists);
    apply_all(&mut index, scans, None);
    assert_eq!(index.num_records(), 1);
    assert_eq!(index.counted_records(), 1);
    assert_eq!(index.dictionary(0).unwrap().records_of(b"a"), 0);
    assert_counts_are_the_trees(&index, 0, &["a", "b"]);
}

#[test]
fn a_rescanned_last_block_is_never_counted_below_the_trees_records() {
    let mut index = observations();
    put(&mut index, 1, &[&[tag("a"), tag("x"), num(1.0)]]);
    put(&mut index, 2, &[&[tag("a"), tag("x"), num(2.0)]]);

    let exists = |id: DocId| id > 2;
    let scans = scan_all(&index, exists);
    put(&mut index, 3, &[&[tag("b"), tag("x"), num(3.0)]]);
    // The apply rescans the grown block with `exists`, so it removes records the scan
    // never counted.
    apply_all(&mut index, scans, Some(&exists));

    assert_eq!(index.num_records(), 1);
    assert!(
        index.counted_records() >= index.num_records() as u64,
        "a count may be too high, never too low"
    );
    let metric = index.dictionary(0).unwrap();
    assert!(metric.records_of(b"b") >= 1);
    // A later scan finds nothing to subtract again.
    assert!(scan_all(&index, exists).is_empty());
}

#[test]
fn a_collection_of_everything_leaves_no_series() {
    let mut index = observations();
    put(&mut index, 1, &[&[tag("a"), tag("x"), num(1.0)]]);
    let exists = |_: DocId| false;
    let scans = scan_all(&index, exists);
    apply_all(&mut index, scans, None);
    assert_eq!(index.counted_records(), 0);
    assert_eq!(index.stats().distinct_prefixes, 0);
    assert_eq!(index.dictionary(0).unwrap().live_values(), 0);
    assert_eq!(index.dictionary(0).unwrap().len(), 1);
}
