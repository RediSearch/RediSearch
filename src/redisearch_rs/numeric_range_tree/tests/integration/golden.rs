/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Golden tests pinning the exact bytes a NUMERIC field's tree stores.
//!
//! The digests were taken from the tree before it became generic over its key, so
//! a change to the encoding, the split points or the tree shape of an ordinary
//! numeric field fails here.

use numeric_range_tree::{NumericIndex, NumericRangeNode, NumericRangeTree};

/// Values covering every numeric representation: tiny and wide integers of both
/// signs, f32-exact and f64-only floats, a value float compression rounds, and
/// both infinities.
fn value(doc: u64, nth: u64) -> f64 {
    match (doc + nth) % 9 {
        0 => (doc % 8) as f64,
        1 => 1000.0 + doc as f64,
        2 => -(doc as f64),
        3 => doc as f64 * 0.1,
        4 => 1e300 / (doc as f64),
        5 => f64::INFINITY,
        6 => f64::NEG_INFINITY,
        7 => 0.5 + doc as f64,
        _ => std::f64::consts::PI * doc as f64,
    }
}

fn build(docs: u64, values_per_doc: u64, compress: bool) -> NumericRangeTree {
    let mut tree = NumericRangeTree::new(compress);
    for doc in 1..=docs {
        for nth in 0..values_per_doc {
            tree.add(doc, value(doc, nth), false, values_per_doc > 1, 0);
        }
    }
    tree
}

/// Every node in pre-order: its split value, and its range's blocks byte for byte.
fn tree_bytes(tree: &NumericRangeTree) -> Vec<u8> {
    let mut out = Vec::new();
    for node in tree.iter() {
        match node {
            NumericRangeNode::Internal(_) => {
                out.push(b'I');
                out.extend(node.split_value().unwrap().to_le_bytes());
            }
            NumericRangeNode::Leaf(_) => out.push(b'L'),
        }
        let Some(range) = node.range() else { continue };
        out.extend(range.min_val().to_le_bytes());
        out.extend(range.max_val().to_le_bytes());
        out.extend((range.cardinality() as u64).to_le_bytes());
        let mut push_blocks = |n: usize, block: &dyn Fn(usize) -> inverted_index::IndexBlock| {
            for i in 0..n {
                let b = block(i);
                out.extend(b.first_block_id().to_le_bytes());
                out.extend(b.last_block_id().to_le_bytes());
                out.extend(b.num_entries().to_le_bytes());
                out.extend(b.data());
            }
        };
        match range.entries() {
            NumericIndex::Uncompressed(idx) => push_blocks(idx.number_of_blocks(), &|i| {
                idx.block_ref(i).unwrap().clone()
            }),
            NumericIndex::Compressed(idx) => push_blocks(idx.number_of_blocks(), &|i| {
                idx.block_ref(i).unwrap().clone()
            }),
        }
    }
    out
}

/// FNV-1a, enough to pin a byte stream.
fn digest(bytes: &[u8]) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{}:{h:016x}", bytes.len())
}

#[track_caller]
fn check(docs: u64, values_per_doc: u64, compress: bool, expected: &str) {
    let tree = build(docs, values_per_doc, compress);
    assert_eq!(
        digest(&tree_bytes(&tree)),
        expected,
        "docs={docs} values_per_doc={values_per_doc} compress={compress} leaves={}",
        tree.num_leaves()
    );
}

#[test]
fn single_leaf_blocks_are_unchanged() {
    check(12, 1, false, "106:7819047095d88c9b");
    check(12, 1, true, "94:1e3c5684d7473a08");
}

#[test]
fn multi_value_single_leaf_blocks_are_unchanged() {
    check(5, 3, false, "104:ffcd73faa732df60");
    check(5, 3, true, "100:9533922eda8af95d");
}

#[test]
fn split_trees_are_unchanged() {
    check(3000, 1, false, "15990:5083e1c158d01103");
    check(3000, 1, true, "14198:62a5919bac4326e0");
}

#[test]
fn multi_value_split_trees_are_unchanged() {
    check(2000, 3, false, "31366:831f0672f4004d5e");
    check(2000, 3, true, "27760:6953ba82a6fe829d");
}
