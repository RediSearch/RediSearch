/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Maintenance: garbage collection, trimming, and compaction.
//!
//! This module implements the tree's maintenance operations that run outside
//! the normal insert/query hot paths. It handles applying GC deltas from
//! child processes, trimming empty leaves, and compacting the node slab.

use std::collections::HashMap;

use index_result::RSIndexResult;
use inverted_index::{GcApplyInfo, GcScanDelta};
use serde::{Deserialize, Serialize};

use super::{RangeTree, TrimEmptyLeavesResult};
use crate::arena::{NodeArena, NodeIndex};
use crate::key::{KeyIndex, RangeKey};
use crate::node::RangeNode;
use crate::range::{Hll, KeyBounds, KeyHll};

/// GC delta data for a single node, as computed by the child process.
///
/// Contains the inverted index GC delta plus the HyperLogLog registers and
/// value bounds of the surviving entries, captured during the scan. One
/// [`NodeGcDelta`] is produced per DFS node that had GC work.
///
/// The registers and bounds come in two versions because the parent drops the
/// scan's result for the last block if that block changed since the fork.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct KeyNodeGcDelta<K: RangeKey> {
    /// The inverted index GC scan delta.
    pub delta: GcScanDelta,
    /// HLL registers including the last scanned block's cardinality.
    #[serde(with = "serde_bytes")]
    pub registers_with_last_block: [u8; Hll::size()],
    /// HLL registers excluding the last scanned block's cardinality.
    #[serde(with = "serde_bytes")]
    pub registers_without_last_block: [u8; Hll::size()],
    /// Bounds of the surviving entries, including the last scanned block.
    pub bounds_with_last_block: KeyBounds<K>,
    /// Bounds of the surviving entries, excluding the last scanned block.
    pub bounds_without_last_block: KeyBounds<K>,
    /// Whether the scanned node was a leaf. One that has split by the apply keeps its
    /// range as an internal node, so its delta is denied; see
    /// [`RangeTree::apply_gc_to_node_with`].
    pub scanned_leaf: bool,
}

/// The GC delta of a node of a NUMERIC field's tree.
pub type NodeGcDelta = KeyNodeGcDelta<f64>;

/// Result of applying GC to a single node.
///
/// Returned by [`RangeTree::apply_gc_to_node`].
#[derive(Debug, Clone, Copy, Default)]
#[repr(C)]
pub struct SingleNodeGcResult {
    /// Information about the outcome of garbage collection on
    /// the inverted index stored within this node.
    pub index_gc_info: GcApplyInfo,
    /// Whether this node became empty after GC.
    pub became_empty: bool,
}

/// Returned by [`RangeTree::compact_if_sparse`].
#[derive(Debug, Clone, Copy, Default)]
#[repr(C)]
pub struct CompactIfSparseResult {
    /// The change in the tree's inverted index memory usage, in bytes.
    /// Positive values indicate growth, negative values indicate shrinkage.
    /// This tracks only inverted index memory, not node/range struct overhead.
    pub inverted_index_size_delta: i64,
    /// The change in the tree's node memory usage, in bytes.
    /// Positive values indicate growth, negative values indicate shrinkage.
    pub node_size_delta: i64,
    /// Net change in inverted-index block count across all dropped leaves. Always non-positive
    /// (trimming only removes blocks).
    pub block_count_delta: i32,
}

impl<K: RangeKey> RangeNode<K> {
    /// Scan a single node's inverted index for GC work.
    ///
    /// Scan the inverted index associated with its range for deleted
    /// documents, and computes HLL registers for cardinality re-estimation.
    ///
    /// Returns `Some(NodeGcDelta)` if the node had GC work, `None` otherwise
    /// (the node has no range, no documents were deleted, or the range would not
    /// decode; the next cycle tries again).
    pub fn scan_gc(
        &self,
        doc_exists: impl inverted_index::DocLiveness,
    ) -> Option<KeyNodeGcDelta<K>> {
        scan_key_index_gc::<K>(
            self.range()?.entries(),
            doc_exists,
            self.is_leaf(),
            |_, _| {},
        )
        .ok()
        .flatten()
    }
}

impl<K: RangeKey> RangeTree<K> {
    /// Apply a GC delta to a single node by index.
    ///
    /// Looks up the node in the arena, applies the delta to its range's
    /// inverted index, resets cardinality via HLL, and updates tree-level
    /// stats (`num_entries`, `inverted_indexes_size`, `empty_leaves`).
    ///
    /// Returns per-node GC statistics, if there is a node with the given index.
    /// Returns `None` if there isn't one.
    pub fn apply_gc_to_node(
        &mut self,
        node_idx: NodeIndex,
        delta: KeyNodeGcDelta<K>,
    ) -> Option<SingleNodeGcResult> {
        self.apply_gc_to_node_with(node_idx, delta, None)
    }

    /// [`Self::apply_gc_to_node`], but a leaf's last block that grew since the scan is
    /// rescanned with `live` instead of its delta being denied; see
    /// [`InvertedIndex::apply_gc_with`](inverted_index::InvertedIndex::apply_gc_with). The
    /// delta's cardinality registers and bounds describe the last block as it was scanned,
    /// so after a rescan they are taken without it and the block is folded back in from
    /// the index, the way a denied block is.
    ///
    /// Only leaves are rescanned. An internal node's retained range must cover its
    /// children's values, and GC applies children before parents to keep it so; a node
    /// that was a leaf when listed and split since has children holding copies of the
    /// entries a rescan would remove, so its grown block is denied and the next cycle,
    /// which lists the children, collects them first.
    pub fn apply_gc_to_node_with(
        &mut self,
        node_idx: NodeIndex,
        delta: KeyNodeGcDelta<K>,
        live: Option<&dyn inverted_index::DocLiveness>,
    ) -> Option<SingleNodeGcResult> {
        // The bounds an internal node must keep whatever its delta removes: its
        // children may hold entries that were split into them after the scan.
        let children_bounds = match self.nodes.get(node_idx)? {
            RangeNode::Internal(internal) => {
                let mut bounds = self.subtree_bounds(internal.left_index());
                bounds.merge(self.subtree_bounds(internal.right_index()));
                Some(bounds)
            }
            RangeNode::Leaf(_) => None,
        };
        let node = self.nodes.get_mut(node_idx)?;
        let is_leaf = node.is_leaf();
        // A leaf that split since its scan copied its entries, the ones the delta removes
        // included, into children applied after it; removing them here could tighten the
        // bounds this node must keep over its children. A delta whose last block did not
        // change would not be denied below, so it is denied whole; the next cycle lists
        // the children and collects them first.
        if delta.scanned_leaf && !is_leaf {
            return Some(SingleNodeGcResult {
                index_gc_info: GcApplyInfo {
                    ignored_last_block: true,
                    ..GcApplyInfo::default()
                },
                became_empty: false,
            });
        }

        let Some(range) = node.range_mut() else {
            return Some(SingleNodeGcResult::default());
        };
        let was_empty = KeyIndex::num_docs(range.entries()) == 0;

        let n_current_blocks = range.entries().num_blocks();
        let last_block_idx_when_forked = delta.delta.last_block_idx();
        debug_assert!(
            n_current_blocks > last_block_idx_when_forked,
            "GC is the only routine that can remove blocks. The number of blocks should never decrease between two GC runs."
        );
        // Where the entries the scan did not account for start, taken before the
        // apply can remove blocks: the scanned last block when the apply leaves it
        // out of the scan's statistics, otherwise the first block added since.
        let scanned_last_block_start = range.entries().block_first_id(last_block_idx_when_forked);
        let new_blocks_start = range
            .entries()
            .block_first_id(last_block_idx_when_forked + 1);

        // Apply GC delta to the index.
        let live = if is_leaf { live } else { None };
        let info: GcApplyInfo = range.entries_mut().apply_gc_with(delta.delta, live);

        let without_last_block = info.ignored_last_block || info.rescanned_last_block;
        range.reset_stats_after_gc(
            without_last_block,
            if without_last_block {
                scanned_last_block_start
            } else {
                new_blocks_start
            },
            (
                &delta.registers_with_last_block,
                &delta.registers_without_last_block,
            ),
            (
                delta.bounds_with_last_block,
                delta.bounds_without_last_block,
            ),
        );
        if let Some(children_bounds) = children_bounds {
            range.cover(children_bounds);
        }

        // Track empty ranges (only count leaves, and only on transition to empty).
        let is_now_empty = KeyIndex::num_docs(range.entries()) == 0;
        let became_empty = !was_empty && is_now_empty;
        if is_leaf && became_empty {
            self.stats.empty_leaves += 1;
        }

        // Update tree-level stats.
        // We only update num_entries for leaves to avoid double-counting:
        // when max_depth_range > 0, internal nodes retain ranges with duplicate
        // entries, so decrementing for every node would over-subtract.
        if is_leaf {
            self.stats.num_entries -= info.entries_removed;
        }
        if info.bytes_freed > info.bytes_allocated {
            self.stats.inverted_indexes_size -= info.bytes_freed - info.bytes_allocated;
        } else {
            self.stats.inverted_indexes_size += info.bytes_allocated - info.bytes_freed;
        }

        #[cfg(all(feature = "unittest", debug_assertions, not(miri)))]
        self.check_tree_invariants();

        Some(SingleNodeGcResult {
            index_gc_info: info,
            became_empty,
        })
    }

    /// Bounds covering every value in the subtree at `node_idx`: a node's own
    /// range covers its subtree, so the walk stops at the first one.
    fn subtree_bounds(&self, node_idx: NodeIndex) -> KeyBounds<K> {
        match self.node(node_idx) {
            RangeNode::Internal(internal) if internal.range.is_none() => {
                let mut bounds = self.subtree_bounds(internal.left_index());
                bounds.merge(self.subtree_bounds(internal.right_index()));
                bounds
            }
            node => node.range().map_or(KeyBounds::EMPTY, |range| KeyBounds {
                min: range.min_val(),
                max: range.max_val(),
            }),
        }
    }

    /// Returns `true` if the tree has enough empty leaves to warrant compaction.
    ///
    /// The threshold is: at least half the leaves are empty.
    pub const fn is_sparse(&self) -> bool {
        self.stats.empty_leaves.get() * 2 >= self.stats.num_leaves.get()
    }

    /// Conditionally trim empty leaves and compact the node slab.
    ///
    /// Checks if the number of empty leaves exceeds half the total number of
    /// leaves. If so, trims empty leaves and compacts the slab to reclaim freed
    /// slots, and returns the number of bytes freed. Returns 0 if no trimming
    /// was needed.
    pub fn compact_if_sparse(&mut self) -> CompactIfSparseResult {
        // Early return if no empty leaves, or fewer than half are empty.
        if !self.is_sparse() {
            return CompactIfSparseResult::default();
        }

        let rv = self._trim_empty_leaves();
        let slab_freed = self.compact_slab();
        // Compaction can move every node even when trimming changed nothing: the
        // slab is shrunk to fit, which reallocates it whenever it has spare
        // capacity, so the revision must change as `revision_id` documents. Nodes
        // move exactly when the slab frees memory — spare capacity or holes are
        // what compaction reclaims.
        if !rv.changed && slab_freed > 0 {
            self.revision_id = self.revision_id.wrapping_add(1);
        }
        CompactIfSparseResult {
            inverted_index_size_delta: rv.size_delta,
            node_size_delta: -(slab_freed as i64),
            block_count_delta: rv.block_count_delta,
        }
    }

    /// Compact the node slab so that live entries are contiguous,
    /// allowing the allocator to reclaim trailing free slots.
    fn compact_slab(&mut self) -> usize {
        let mem_usage_before = self.nodes.mem_usage();

        let n_holes = self.nodes.capacity() - self.nodes.len();
        let mut remap = HashMap::with_capacity(n_holes as usize);

        self.nodes.compact(|_, from, to| {
            remap.insert(from, to);
            true
        });

        if !remap.is_empty() {
            // At this point, parent->children edges may be invalid.
            // We need to update them to reflect the new indices.
            if let Some(&new_idx) = remap.get(&self.root) {
                self.root = new_idx;
            }
            for (_, node) in self.nodes.iter_mut() {
                if let RangeNode::Internal(internal) = node {
                    if let Some(&new_idx) = remap.get(&internal.left) {
                        internal.left = new_idx;
                    }
                    if let Some(&new_idx) = remap.get(&internal.right) {
                        internal.right = new_idx;
                    }
                }
            }
        }

        mem_usage_before
            .checked_sub(self.nodes.mem_usage())
            .expect("Underflow!")
    }

    /// Trim empty leaves from the tree (garbage collection).
    ///
    /// Removes leaf nodes that have no documents and prunes the tree structure
    /// accordingly. Returns information about what changed.
    pub fn trim_empty_leaves(&mut self) -> TrimEmptyLeavesResult {
        #[cfg(all(feature = "unittest", debug_assertions, not(miri)))]
        let (stats_before, revision_id_before) = (self.stats, self.revision_id);

        let result = self._trim_empty_leaves();

        #[cfg(all(feature = "unittest", debug_assertions, not(miri)))]
        {
            self.check_trim_delta_invariants(stats_before, revision_id_before, &result);
            self.check_tree_invariants();

            assert_eq!(
                stats_before.num_entries, self.stats.num_entries,
                "num_entries should be unchanged after trimming: before={}, after={}",
                stats_before.num_entries, self.stats.num_entries,
            );
        }
        result
    }

    fn _trim_empty_leaves(&mut self) -> TrimEmptyLeavesResult {
        let mut rv = TrimEmptyLeavesResult::default();
        Self::remove_empty_children(&mut self.nodes, self.root, &mut rv);

        if rv.changed {
            // Update tree statistics
            self.revision_id = self.revision_id.wrapping_add(1);
            self.stats.num_ranges = self
                .stats
                .num_ranges
                .apply_delta(rv.num_ranges_delta as i64);
            self.stats.empty_leaves = self
                .stats
                .empty_leaves
                .apply_delta(rv.num_leaves_delta as i64);
            self.stats.num_leaves = self
                .stats
                .num_leaves
                .apply_delta(rv.num_leaves_delta as i64);
            self.stats.inverted_indexes_size =
                self.stats.inverted_indexes_size.apply_delta(rv.size_delta);
        }

        rv
    }

    /// Recursively remove empty children from a node.
    /// Returns true if this node is empty, false otherwise.
    fn remove_empty_children(
        nodes: &mut NodeArena<K>,
        node_idx: NodeIndex,
        rv: &mut TrimEmptyLeavesResult,
    ) -> bool {
        let Some((left_idx, right_idx)) = nodes[node_idx].child_indices() else {
            // Leaf node — empty if there are no docs.
            return nodes[node_idx].range().is_some_and(|r| r.num_docs() == 0);
        };

        // Internal node: recursively check children
        let right_empty = Self::remove_empty_children(nodes, right_idx, rv);
        let left_empty = Self::remove_empty_children(nodes, left_idx, rv);

        // If both children are not empty, just balance if needed and update depth.
        if !right_empty && !left_empty {
            if rv.changed {
                let br = Self::balance_node(nodes, node_idx);
                rv.size_delta += br.size_delta;
                rv.num_ranges_delta += br.num_ranges_delta;
                rv.block_count_delta += br.block_count_delta;
                if let RangeNode::Internal(internal) = &mut nodes[node_idx] {
                    internal.max_depth = br.new_depth;
                }
            }
            return false;
        }

        // Check if this node has data we need to keep
        if nodes[node_idx].range().is_some_and(|r| r.num_docs() != 0) {
            // This node has surviving entries but some children are empty.
            // In practice this is unreachable: GC scans and applies deltas
            // to every node (leaves and retained internal ranges) before
            // trim runs, so if both children are empty the parent's range
            // will also be empty. Keep the subtree as-is for safety.
            return false;
        }

        // At least one child is empty, and this node has no data worth keeping.
        rv.changed = true;

        // Free this node's range if any
        if let Some(r) = nodes[node_idx].take_range() {
            rv.size_delta -= r.memory_usage() as i64;
            rv.num_ranges_delta -= 1;
            rv.block_count_delta -= r.entries().num_blocks() as i32;
        }

        if right_empty {
            // Right is empty, keep left as the replacement.
            // Free the right subtree.
            Self::free_subtree(nodes, right_idx, rv);
            // Move the left node's data into the current slot and remove the left slot.
            let left_data = nodes.remove(left_idx);
            nodes[node_idx] = left_data;
        } else {
            // Left is empty, keep right as the replacement.
            // Free the left subtree.
            Self::free_subtree(nodes, left_idx, rv);
            // Move the right node's data into the current slot and remove the right slot.
            let right_data = nodes.remove(right_idx);
            nodes[node_idx] = right_data;
        }

        // We promoted the non-empty child (or an arbitrary one if both
        // are empty). This node is empty only if both children were.
        right_empty && left_empty
    }

    /// Free an entire subtree, removing all slots from the slab.
    fn free_subtree(nodes: &mut NodeArena<K>, node_idx: NodeIndex, rv: &mut TrimEmptyLeavesResult) {
        // Read child indices before removing, to avoid borrow issues.
        let children = nodes[node_idx].child_indices();

        match &nodes[node_idx] {
            RangeNode::Leaf(leaf) => {
                rv.num_leaves_delta -= 1;
                rv.size_delta -= leaf.range.memory_usage() as i64;
                rv.num_ranges_delta -= 1;
                rv.block_count_delta -= leaf.range.entries().num_blocks() as i32;
            }
            RangeNode::Internal(internal) => {
                if let Some(range) = internal.range.as_ref() {
                    rv.size_delta -= range.memory_usage() as i64;
                    rv.num_ranges_delta -= 1;
                    rv.block_count_delta -= range.entries().num_blocks() as i32;
                }
            }
        }

        if let Some((left, right)) = children {
            Self::free_subtree(nodes, left, rv);
            Self::free_subtree(nodes, right, rv);
        }

        nodes.remove(node_idx);
    }
}

/// The GC scan of one range's entries: the inverted-index delta plus the HLL
/// registers and value bounds of the surviving entries, with and without the
/// last block, so the node's cardinality can be reset whichever way the apply
/// treats that block. Runs on the live index or on a full copy of it taken with
/// [`NumericIndex::gc_snapshot`](crate::NumericIndex::gc_snapshot).
///
/// Returns `Ok(None)` when no document was deleted from the range, and the error
/// when the range would not decode, so the caller can tell the two apart.
/// `scanned_leaf` is whether the range belongs to a leaf.
pub fn scan_range_index_gc(
    entries: &crate::NumericIndex,
    doc_exists: impl inverted_index::DocLiveness,
    scanned_leaf: bool,
) -> std::io::Result<Option<NodeGcDelta>> {
    scan_key_index_gc::<f64>(entries, doc_exists, scanned_leaf, |_, _| {})
}

/// [`scan_range_index_gc`] for a range keyed by any `K`, also handing each surviving
/// entry's key to `on_survivor`, with whether it sits in the last block, for an
/// owner that keeps its own statistics over the keys.
pub fn scan_key_index_gc<K: RangeKey>(
    entries: &K::Index,
    doc_exists: impl inverted_index::DocLiveness,
    scanned_leaf: bool,
    mut on_survivor: impl FnMut(K, bool),
) -> std::io::Result<Option<KeyNodeGcDelta<K>>> {
    // The logical index of the last block — used inside the repair closure to route
    // each entry's HLL contribution into the correct accumulator. Comparing by
    // logical index instead of pointer equality is robust to future changes that
    // produce blocks via owned snapshots (where block addresses can shift).
    let last_block_idx = entries.num_blocks().saturating_sub(1);

    // HLL tracking for cardinality (re)estimation.
    //
    // `majority_hll` accumulates all blocks except the last one.
    // `last_block_hll` accumulates only the last block.
    let mut majority_hll = KeyHll::<K>::new();
    let mut last_block_hll = KeyHll::<K>::new();
    let mut majority_bounds = KeyBounds::<K>::EMPTY;
    let mut last_block_bounds = KeyBounds::<K>::EMPTY;

    let mut repair_fn = |res: &RSIndexResult, ctx: &inverted_index::RepairContext<'_>| {
        // SAFETY: `res` was decoded from `K::Index`. Scanned straight out of the
        // index, so already in stored form.
        let value = unsafe { K::from_result(res) };
        let in_last_block = ctx.block_idx == last_block_idx;
        let (hll, bounds) = if in_last_block {
            (&mut last_block_hll, &mut last_block_bounds)
        } else {
            (&mut majority_hll, &mut majority_bounds)
        };
        hll.add(&value.hll_item());
        bounds.include(value);
        on_survivor(value, in_last_block);
    };

    let Some(delta) = entries.scan_gc(doc_exists, Some(&mut repair_fn))? else {
        return Ok(None);
    };

    // Merge majority into last_block to get the "with last block" statistics.
    last_block_hll.merge(&majority_hll);
    last_block_bounds.merge(majority_bounds);

    Ok(Some(KeyNodeGcDelta {
        delta,
        registers_with_last_block: *last_block_hll.registers(),
        registers_without_last_block: *majority_hll.registers(),
        bounds_with_last_block: last_block_bounds,
        bounds_without_last_block: majority_bounds,
        scanned_leaf,
    }))
}
