/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Garbage collection of a NESTED field's tree.
//!
//! The records go exactly as a NUMERIC field's do: a scan of each node produces a
//! [`KeyNodeGcDelta`], and applying it rewrites the node's blocks and resets its
//! cardinality and bounds ([`TupleRangeTree::apply_gc_to_node_with`]). What a NESTED
//! field adds is the count of records per level value and per routing path, so that a
//! value or a path no record uses any more leaves its dictionary. The scan counts, per
//! key prefix, the records it finds dead, apart for the leaf's last block, whose removal
//! an apply may deny or redo; the apply counts what its redo removed itself.
//!
//! [`TupleRangeTree::apply_gc_to_node_with`]: numeric_range_tree::RangeTree::apply_gc_to_node_with

use std::collections::BTreeMap;
use std::ops::RangeInclusive;

use inverted_index::codec::tuple::KeyShape;
use inverted_index::{DocLiveness, IndexReader as _};
use numeric_range_tree::{
    CompactIfSparseResult, KeyIndex, KeyNodeGcDelta, NodeIndex, RangeKey as _, SingleNodeGcResult,
    TupleIndex, TupleKey, scan_key_index_gc,
};
use rqe_core::DocId;
use serde::{Deserialize, Serialize};

use crate::NestedIndex;

/// Records per key, its level ordinals only.
type PathCounts = BTreeMap<[u32; KeyShape::MAX_TAGS], u32>;

/// The GC delta of one node of a NESTED field's tree.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct NestedNodeDelta {
    /// The node's arena position.
    pub position: u32,
    /// The node's arena generation.
    pub generation: u32,
    /// The tree's delta for the node.
    pub delta: KeyNodeGcDelta<TupleKey>,
    /// Records the scan found dead per key's level ordinals, outside the last block.
    removed_before_last_block: Vec<([u32; KeyShape::MAX_TAGS], u32)>,
    /// Records the scan found dead per key's level ordinals, in the last block.
    removed_in_last_block: Vec<([u32; KeyShape::MAX_TAGS], u32)>,
}

impl NestedNodeDelta {
    /// The node the delta is for.
    pub const fn node(&self) -> NodeIndex {
        NodeIndex::from_raw_parts(self.position, self.generation)
    }
}

/// A private copy of one node's records, taken under the read lock and scanned
/// without it.
pub struct NestedNodeSnapshot {
    position: u32,
    generation: u32,
    leaf: bool,
    index: TupleIndex,
}

impl NestedNodeSnapshot {
    /// The document IDs the copy spans.
    pub fn doc_id_range(&self) -> Option<RangeInclusive<DocId>> {
        self.index.doc_id_range()
    }

    /// The document IDs the copy's last block spans.
    pub fn last_block_doc_id_range(&self) -> Option<RangeInclusive<DocId>> {
        self.index.last_block_doc_id_range()
    }

    /// Scan the copy for the records of documents `live` says are gone.
    pub fn scan(self, live: impl DocLiveness) -> std::io::Result<Option<NestedNodeDelta>> {
        scan_index(&self.index, live, self.leaf, self.position, self.generation)
    }
}

/// Scan `index` for dead records, counting them per path when it belongs to a leaf.
fn scan_index(
    index: &TupleIndex,
    live: impl DocLiveness,
    leaf: bool,
    position: u32,
    generation: u32,
) -> std::io::Result<Option<NestedNodeDelta>> {
    let mut survivors = [PathCounts::new(), PathCounts::new()];
    let Some(delta) = scan_key_index_gc::<TupleKey>(index, live, leaf, |key, in_last_block| {
        if leaf {
            *survivors[usize::from(in_last_block)]
                .entry(key.tags())
                .or_default() += 1;
        }
    })?
    else {
        return Ok(None);
    };
    let (mut before_last, mut in_last) = (Vec::new(), Vec::new());
    // Only leaves count: an internal node's retained range copies its leaves' records.
    if leaf {
        let mut all = [PathCounts::new(), PathCounts::new()];
        let blocks = KeyIndex::num_blocks(index);
        for block in 0..blocks {
            let slot = &mut all[usize::from(block + 1 == blocks)];
            index.for_each_key_in_block(block, |key| *slot.entry(key.tags()).or_default() += 1)?;
        }
        before_last = removed(&all[0], &survivors[0]);
        in_last = removed(&all[1], &survivors[1]);
    }
    Ok(Some(NestedNodeDelta {
        position,
        generation,
        delta,
        removed_before_last_block: before_last,
        removed_in_last_block: in_last,
    }))
}

/// The counts of `all` that `survivors` does not account for.
fn removed(all: &PathCounts, survivors: &PathCounts) -> Vec<([u32; KeyShape::MAX_TAGS], u32)> {
    all.iter()
        .filter_map(|(&path, &n)| {
            let gone = n - survivors.get(&path).copied().unwrap_or(0);
            (gone > 0).then_some((path, gone))
        })
        .collect()
}

/// The records per path in `index` from document `from` on.
fn count_from(index: &TupleIndex, from: DocId) -> PathCounts {
    let mut counts = PathCounts::new();
    let mut reader = KeyIndex::reader(index);
    if reader.skip_to(from) {
        let mut result = TupleIndex::base_result();
        while reader.next_record(&mut result).unwrap_or(false) {
            // The skip lands on the start of the block holding `from`.
            if result.doc_id >= from {
                // SAFETY: decoded by a reader of a `TupleIndex`.
                let key = unsafe { TupleKey::from_result(&result) };
                *counts.entry(key.tags()).or_default() += 1;
            }
        }
    }
    counts
}

impl NestedIndex {
    /// Scan node `node_idx` of the live tree, as a forked child does.
    pub fn scan_node(
        &self,
        node_idx: NodeIndex,
        live: impl DocLiveness,
    ) -> Option<NestedNodeDelta> {
        let node = self.tree.try_node(node_idx)?;
        scan_index(
            node.range()?.entries(),
            live,
            node.is_leaf(),
            node_idx.position(),
            node_idx.generation(),
        )
        .ok()
        .flatten()
    }

    /// Copy node `node_idx`'s records for a scan without the lock, as the in-process
    /// collector does. `None` when the node is gone or nothing in it can be dead.
    pub fn snapshot_node(
        &self,
        node_idx: NodeIndex,
        live: &impl DocLiveness,
    ) -> Option<NestedNodeSnapshot> {
        let node = self.tree.try_node(node_idx)?;
        let index = KeyIndex::gc_snapshot(node.range()?.entries(), live)?;
        Some(NestedNodeSnapshot {
            position: node_idx.position(),
            generation: node_idx.generation(),
            leaf: node.is_leaf(),
            index,
        })
    }

    /// Apply `delta` to its node, and take the records it removed off their paths.
    ///
    /// `live` lets the apply rescan a last block that grew since the scan rather than skip
    /// it; see [`TupleRangeTree::apply_gc_to_node_with`]. `None` when the node is gone.
    ///
    /// [`TupleRangeTree::apply_gc_to_node_with`]: numeric_range_tree::RangeTree::apply_gc_to_node_with
    pub fn apply_node(
        &mut self,
        delta: NestedNodeDelta,
        live: Option<&dyn DocLiveness>,
    ) -> Option<SingleNodeGcResult> {
        let node_idx = delta.node();
        let node = self.tree.try_node(node_idx)?;
        let leaf = node.is_leaf();
        // What the last block and anything added since hold, should the apply rescan it.
        let tail = if leaf {
            let entries = node.range()?.entries();
            KeyIndex::block_first_id(entries, delta.delta.delta.last_block_idx())
                .map(|from| (from, count_from(entries, from)))
        } else {
            None
        };
        let NestedNodeDelta {
            delta: tree_delta,
            removed_before_last_block,
            removed_in_last_block,
            ..
        } = delta;
        let result = self
            .tree
            .apply_gc_to_node_with(node_idx, tree_delta, live)?;
        let info = result.index_gc_info;
        if !leaf || info.entries_removed == 0 {
            return Some(result);
        }

        let mut gone: PathCounts = removed_before_last_block.into_iter().collect();
        if info.rescanned_last_block {
            if let Some((from, before)) = &tail {
                let entries = self
                    .tree
                    .node(node_idx)
                    .range()
                    .expect("a leaf keeps its range")
                    .entries();
                let after = count_from(entries, *from);
                for (path, n) in removed(before, &after) {
                    *gone.entry(path).or_default() += n;
                }
            }
        } else if !info.ignored_last_block {
            for (path, n) in removed_in_last_block {
                *gone.entry(path).or_default() += n;
            }
        }

        let counted: usize = gone.values().map(|&n| n as usize).sum();
        if counted == info.entries_removed {
            for (levels, n) in gone {
                self.forget_records(levels, n);
            }
        } else {
            // The apply removed something the scan did not foresee. Never expected, but a
            // wrong count would keep a path forever or drop a live one, so count afresh.
            debug_assert!(
                false,
                "GC removed {} records but counted {counted} per path",
                info.entries_removed
            );
            self.recount_paths();
        }
        Some(result)
    }

    /// Take `n` records with the level ordinals `levels` off the dictionaries and paths.
    fn forget_records(&mut self, levels: [u32; KeyShape::MAX_TAGS], n: u32) {
        for (i, d) in self.dictionaries.iter_mut().enumerate() {
            d.remove_records(levels[i], n);
        }
        let path = self.routing_path(levels);
        self.paths.remove_records(path, n);
    }

    /// Recount the records of every value and path from the tree's leaves.
    fn recount_paths(&mut self) {
        self.dictionaries
            .iter_mut()
            .for_each(crate::levels::LevelDictionary::reset_records);
        self.paths.clear();
        let mut counts = PathCounts::new();
        for node in self.tree.iter() {
            if node.is_leaf()
                && let Some(range) = node.range()
            {
                for (path, n) in count_from(range.entries(), 0) {
                    *counts.entry(path).or_default() += n;
                }
            }
        }
        for (levels, n) in counts {
            for (i, d) in self.dictionaries.iter_mut().enumerate() {
                d.add_records(levels[i], n);
            }
            let path = self.routing_path(levels);
            self.paths.add_records(path, n);
        }
        self.dictionaries
            .iter_mut()
            .for_each(crate::levels::LevelDictionary::drop_unused);
    }

    /// Trim the tree's empty leaves once at least half are empty, as for a NUMERIC field.
    pub fn compact_if_sparse(&mut self) -> CompactIfSparseResult {
        self.tree.compact_if_sparse()
    }
}
