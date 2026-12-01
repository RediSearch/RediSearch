/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use index_result::RSIndexResult;
use inverted_index::{FilterTupleReader, IndexReader as _};
use nested_index::query::Branch;
use nested_index::{Element, FloatCompression, NestedIndex, TagLevel, TerminalKind, TerminalValue};
use rqe_core::DocId;
use tag_index::Tag;
use timeout::NoTimeoutChecker;

pub const fn tag(value: &str) -> &[u8] {
    value.as_bytes()
}

pub fn tag_value(value: &str) -> TerminalValue<'_> {
    TerminalValue::Tag(Tag::new(value.as_bytes()).unwrap())
}

/// Two tag levels, `color` then `size`, over a numeric `price` terminal.
pub fn priced(max_sizes: Option<usize>) -> NestedIndex {
    let size = match max_sizes {
        Some(max) => TagLevel::with_max_cardinality(NonZeroUsize::new(max).unwrap()),
        None => TagLevel::new(),
    };
    NestedIndex::new(
        vec![TagLevel::new(), size],
        TerminalKind::Numeric(FloatCompression::Off),
    )
    .unwrap()
}

/// A `color` tag level over a tag `material` terminal.
pub fn materials() -> NestedIndex {
    NestedIndex::new(vec![TagLevel::new()], TerminalKind::Tag).unwrap()
}

/// An element `(color, size) → price` of a [`priced`] index.
pub struct Item {
    pub path: [&'static [u8]; 2],
    pub price: f64,
}

pub const fn item(color: &'static str, size: &'static str, price: f64) -> Item {
    Item {
        path: [tag(color), tag(size)],
        price,
    }
}

pub fn elements(items: &[Item]) -> Vec<Element<'_>> {
    items
        .iter()
        .map(|item| Element {
            path: &item.path,
            value: TerminalValue::Numeric(item.price),
        })
        .collect()
}

/// The documents `branches` match, each with the value of the first matching record read, by
/// planning the leaves and reading them as a query does, without the union.
pub fn read(index: &NestedIndex, branches: &[Branch<'_>]) -> BTreeMap<DocId, f64> {
    let plan = index
        .plan_leaves(branches, usize::MAX, &mut NoTimeoutChecker)
        .unwrap();
    let mut out = BTreeMap::new();
    for (node, filter) in plan.leaves {
        let range = index.tree().node(node).range().unwrap();
        let mut reader = FilterTupleReader::new(filter, range.key_reader());
        let mut result = RSIndexResult::build_numeric(0.0).build();
        while reader.next_record(&mut result).unwrap() {
            assert_eq!(
                result.field_mask,
                rqe_core::RS_FIELDMASK_ALL,
                "a query sees plain numeric results"
            );
            out.entry(result.doc_id)
                .or_insert_with(|| result.as_numeric().unwrap());
        }
    }
    out
}

/// One fork-style GC cycle: scan every node of the live tree for the documents `live`
/// rejects, then apply each delta and trim empty leaves.
pub fn collect(index: &mut NestedIndex, live: impl Fn(DocId) -> bool + Copy) {
    let nodes: Vec<_> = index
        .tree()
        .indexed_post_order_iter()
        .map(|(n, _)| n)
        .collect();
    let deltas: Vec<_> = nodes
        .into_iter()
        .filter_map(|n| index.scan_node(n, live))
        .collect();
    for delta in deltas {
        index.apply_node(delta, None).unwrap();
    }
    index.compact_if_sparse();
}
