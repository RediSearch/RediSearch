/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Garbage collection of a COMPOSITE field.
//!
//! The field's tree is the generic range tree, so a node is scanned and its delta applied
//! by the tree's own code: [`scan_node`] and [`CompositeIndex::apply_node_gc`](crate::CompositeIndex::apply_node_gc) add to that
//! the counts the field keeps beside the tree, the records of each combination of TAG
//! values and of each TAG value, which a plain tree has no use for.

use std::collections::HashMap;
use std::io;

use inverted_index::DocLiveness;
use inverted_index::codec::tuple::{KeyShape, Slot};
use numeric_range_tree::{KeyIndex, KeyNodeGcDelta, TupleIndex, TupleKey, scan_key_index_gc};
use serde::{Deserialize, Serialize};

/// The TAG attributes of a record, as ordinals, and `0` for a NUMERIC attribute: the part
/// of a key that names the series it belongs to.
pub type Prefix = [u32; KeyShape::MAX_SLOTS];

/// The [`Prefix`] of `key`.
pub fn prefix_of(key: TupleKey) -> Prefix {
    let mut prefix = [0; KeyShape::MAX_SLOTS];
    for (attribute, ordinal) in prefix.iter_mut().enumerate().take(key.shape().len()) {
        if let Slot::Tag(tag) = key.slot(attribute) {
            *ordinal = tag;
        }
    }
    prefix
}

/// The records a scan found gone from a node, counted by [`Prefix`].
///
/// The records of the node's last block are counted apart, because the apply keeps that
/// block when it grew since the scan; see [`CompositeIndex::apply_node_gc`](crate::CompositeIndex::apply_node_gc).
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemovedRecords {
    /// The records of every block but the last.
    pub settled: Vec<(Prefix, u64)>,
    /// The records of the last block.
    pub last_block: Vec<(Prefix, u64)>,
}

impl RemovedRecords {
    /// The number of records counted outside the last block.
    pub fn settled_total(&self) -> u64 {
        self.settled.iter().map(|(_, n)| n).sum()
    }

    /// The number of records counted in the last block.
    pub fn last_block_total(&self) -> u64 {
        self.last_block.iter().map(|(_, n)| n).sum()
    }
}

/// What a scan of one node of a COMPOSITE field's tree found.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct NodeGc {
    /// The tree's own delta for the node.
    pub delta: KeyNodeGcDelta<TupleKey>,
    /// The records the delta removes, for the field's counts.
    pub removed: RemovedRecords,
}

/// Scan the records of one node, `entries`, for those of documents `live` says are gone.
///
/// Returns `Ok(None)` when no document was deleted from the range, and the error when the
/// range would not decode. `scanned_leaf` is whether the range belongs to a leaf.
pub fn scan_node(
    entries: &TupleIndex,
    live: impl DocLiveness + Copy,
    scanned_leaf: bool,
) -> io::Result<Option<NodeGc>> {
    let Some(delta) = scan_key_index_gc::<TupleKey>(entries, live, scanned_leaf, |_, _| {})? else {
        return Ok(None);
    };

    // The scan hands out the records that survive; the ones to count are the others, so
    // the node is read once more. Only nodes with something to collect get here.
    let last_block = entries.num_blocks().saturating_sub(1);
    let mut settled = HashMap::new();
    let mut last = HashMap::new();
    for block in 0..entries.num_blocks() {
        let counts = if block == last_block {
            &mut last
        } else {
            &mut settled
        };
        entries.for_each_entry_in_block(block, |doc_id, key| {
            if !live.exists(doc_id) {
                *counts.entry(prefix_of(key)).or_insert(0) += 1;
            }
        })?;
    }
    let sorted = |counts: HashMap<Prefix, u64>| {
        let mut counts: Vec<_> = counts.into_iter().collect();
        counts.sort_unstable();
        counts
    };
    Ok(Some(NodeGc {
        delta,
        removed: RemovedRecords {
            settled: sorted(settled),
            last_block: sorted(last),
        },
    }))
}
