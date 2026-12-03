/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use composite_index::{CompositeIndex, SlotKind, Value};
use index_result::RSIndexResult;
use inverted_index::IndexReader as _;
use inverted_index::codec::tuple::{Slot, Tuple};
use numeric_range_tree::TupleKey;
use rqe_core::DocId;

pub use SlotKind::{Numeric, Tag};

pub fn tag(value: &str) -> Value<'_> {
    Value::Tag(value.as_bytes())
}

/// Every `(document, key)` the tree's leaves hold, sorted.
pub fn entries(index: &CompositeIndex) -> Vec<(DocId, TupleKey)> {
    let mut out = Vec::new();
    for node in index.tree().iter() {
        if !node.is_leaf() {
            continue;
        }
        let mut reader = node.range().unwrap().key_reader();
        let mut result = RSIndexResult::build_numeric(0.0).build();
        while reader.next_record(&mut result).unwrap() {
            out.push((result.doc_id, Tuple::key_of(&result)));
        }
    }
    out.sort();
    out
}

/// The key `slots` make.
pub fn key(slots: &[Slot]) -> TupleKey {
    TupleKey::new(slots).unwrap()
}
