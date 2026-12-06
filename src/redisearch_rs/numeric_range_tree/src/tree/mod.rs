/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Numeric range tree implementation.
//!
//! This module contains the core tree structure and algorithms for the numeric
//! range tree, including insertion, splitting, balancing, and range queries.
//!
//! The implementation is split into sub-modules by concern:
//! - [`insert`]: Write path (add, split, balance)
//! - [`find`]: Read path (range queries)
//! - [`gc`][]: Maintenance (garbage collection, trimming, compaction)

mod find;
mod gc;
mod insert;
#[cfg(all(feature = "unittest", debug_assertions, not(miri)))]
mod invariants;
mod util;

pub(crate) use util::CheckedCount;

pub use gc::{
    CompactIfSparseResult, KeyNodeGcDelta, NodeGcDelta, SingleNodeGcResult, scan_key_index_gc,
    scan_range_index_gc,
};

use rqe_core::DocId;

use crate::arena::{NodeArena, NodeIndex};
use crate::key::RangeKey;
use crate::node::RangeNode;
use crate::unique_id::TreeUniqueId;

/// Result of adding a value to the tree.
///
/// This captures the changes that occurred during the add operation,
/// including memory growth and structural changes. The delta fields use
/// signed types to support both growth (positive) and shrinkage (negative)
/// during operations like trimming empty leaves.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct AddResult {
    /// The change in the tree's inverted index memory usage, in bytes.
    /// Positive values indicate growth, negative values indicate shrinkage.
    /// This tracks only inverted index memory, not node/range struct overhead.
    pub size_delta: i64,
    /// The net change in the number of records (document, value entries).
    /// When splitting, this counts re-added entries to child ranges.
    /// When trimming, this is negative for removed entries.
    pub num_records_delta: i32,
    /// Whether the tree structure changed (splits or rotations occurred).
    /// When true, the tree's `revision_id` should be incremented to
    /// invalidate any concurrent iterators.
    pub changed: bool,
    /// The net change in the number of ranges (nodes with inverted indexes).
    /// Splitting a leaf adds one or two new ranges. Trimming removes ranges.
    pub num_ranges_delta: i32,
    /// The net change in the number of leaf nodes.
    /// Splitting a leaf adds one new leaf. Trimming decreases this.
    pub num_leaves_delta: i32,
    /// The net change in the number of inverted-index blocks across all leaves touched by
    /// this add. Block growth (writes spilling into a new block, new leaves created by a
    /// split) contributes positively; range removals during rebalancing (`remove_range`,
    /// rotations dropping an internal node's retained range) contribute negatively.
    pub block_count_delta: i32,
}

/// Result of trimming empty leaves from the tree.
///
/// Similar to [`AddResult`] but without `num_records_delta`, since trimming
/// only removes empty nodes and does not change the number of entries
/// (entries are removed by GC before trimming).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct TrimEmptyLeavesResult {
    /// The change in the tree's inverted index memory usage, in bytes.
    /// Positive values indicate growth, negative values indicate shrinkage.
    pub size_delta: i64,
    /// Whether the tree structure changed (nodes were removed or rotated).
    /// When true, the tree's `revision_id` should be incremented to
    /// invalidate any concurrent iterators.
    pub changed: bool,
    /// The net change in the number of ranges (nodes with inverted indexes).
    pub num_ranges_delta: i32,
    /// The net change in the number of leaf nodes.
    pub num_leaves_delta: i32,
    /// Net change in inverted-index block count across all dropped leaves. Always non-positive
    /// (trimming only removes blocks).
    pub block_count_delta: i32,
}

/// Aggregate statistics for a [`RangeTree`].
///
/// Tracks counts of ranges, leaves, entries, memory usage, and
/// empty leaves. Updated incrementally during insertions, splits,
/// GC, and trimming.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct TreeStats {
    /// Total number of ranges (nodes with inverted indexes).
    pub num_ranges: CheckedCount,
    /// Total number of leaf nodes.
    pub num_leaves: CheckedCount,
    /// Total number of (document, value) entries.
    pub num_entries: CheckedCount,
    /// Total memory used by inverted indexes in bytes.
    pub inverted_indexes_size: CheckedCount,
    /// Number of empty leaves (for GC tracking).
    pub empty_leaves: CheckedCount,
}

/// A numeric range tree for efficient range queries over numeric values.
///
/// The tree organizes documents by their numeric field values into a balanced
/// binary tree of ranges. Each leaf node contains a range of values, and
/// internal nodes may optionally retain their ranges for query efficiency.
///
/// # Arena Storage
///
/// All nodes are stored in a [`NodeArena`]. Children are referenced by
/// [`NodeIndex`] instead of `Box<RangeNode>`. This provides better
/// cache locality, eliminates per-node heap allocation overhead, and makes
/// pruning cheaper (index swaps and a single `realloc` rather than a dealloc
/// for every deleted node).
///
/// # Splitting Strategy
///
/// Nodes split based on two conditions:
///
/// - **Cardinality threshold**: When the HyperLogLog-estimated cardinality exceeds
///   a depth-dependent limit. The threshold is [`MINIMUM_RANGE_CARDINALITY`] at depth 0,
///   growing by a factor of [`CARDINALITY_GROWTH_FACTOR`] per depth level until capped
///   at [`MAXIMUM_RANGE_CARDINALITY`].
///
/// - **Size overflow**: When entry count exceeds [`MAXIMUM_RANGE_SIZE`] and
///   cardinality > 1. This handles cases where many documents share few values.
///   The cardinality check prevents splitting single-value ranges indefinitely.
///
/// # Balancing
///
/// The tree uses AVL-like single rotations when depth imbalance exceeds
/// [`MAXIMUM_DEPTH_IMBALANCE`].
#[derive(Debug)]
pub struct RangeTree<K: RangeKey> {
    /// The root node index.
    root: NodeIndex,
    /// Arena holding all tree nodes.
    nodes: NodeArena<K>,
    /// Aggregate statistics for the tree.
    stats: TreeStats,
    /// The last document ID added to the tree.
    last_doc_id: DocId,
    /// Whether any document has been indexed under more than one value, as a
    /// multivalue field does. See [`has_multivalued_docs`](Self::has_multivalued_docs).
    has_multivalued_docs: bool,
    /// Revision ID, incremented when the tree structure changes (splits/rotations)
    /// and whenever nodes move in memory (slab compaction). While it is
    /// unchanged, every [`NodeIndex`] resolves to the same node, at the same
    /// address.
    ///
    /// Anything holding on to a node or range across a release of the lock that
    /// guards the tree — a parked iterator, say — must compare it against a
    /// snapshot taken when it started, and stop using what it holds if it changed.
    revision_id: u32,
    /// Unique identifier for this tree instance.
    unique_id: TreeUniqueId,
    /// Whether to use float compression for numeric values.
    compress_floats: bool,
}

/// Minimum cardinality before considering splitting (at depth 0).
///
/// At depth 0, we require at least this many distinct values before splitting.
/// This prevents excessive splitting for low-cardinality fields.
pub const MINIMUM_RANGE_CARDINALITY: usize = 16;

/// Maximum cardinality threshold for splitting.
///
/// Once the split threshold reaches this value, it stays constant regardless
/// of depth. This caps the maximum number of distinct values in any leaf range.
pub const MAXIMUM_RANGE_CARDINALITY: usize = 2500;

/// Maximum number of entries in a range before forcing a split (if cardinality > 1).
///
/// Even if cardinality is below the threshold, we split if a range accumulates
/// too many entries. This handles cases where many documents share few values.
/// The cardinality > 1 check prevents splitting single-value ranges indefinitely.
pub const MAXIMUM_RANGE_SIZE: usize = 10000;

/// Maximum depth imbalance before rebalancing.
///
/// We use AVL-like rotations when one subtree's depth exceeds the other by
/// more than this value.
pub const MAXIMUM_DEPTH_IMBALANCE: u32 = 2;

/// Cardinality growth factor per depth level.
///
/// The split cardinality threshold multiplies by this factor for each depth
/// level, capped at [`MAXIMUM_RANGE_CARDINALITY`].
pub const CARDINALITY_GROWTH_FACTOR: usize = 4;

/// The range tree of a NUMERIC or GEO field: a [`RangeTree`] keyed by [`f64`](prim@f64).
///
/// A wrapper rather than a type alias so that C keeps seeing the opaque
/// `struct NumericRangeTree` it always has: a generic instantiation would be named
/// after the generic in the generated headers. It dereferences to the generic tree,
/// which has every method, so it costs nothing at run time.
#[derive(Debug, Default)]
// `repr(C)` puts the one field at offset zero, so a pointer to the wrapper is a pointer to
// the generic tree; `repr(transparent)` would make the headers name the generic instead.
#[repr(C)]
#[cheadergen::config(opaque)]
pub struct NumericRangeTree(RangeTree<f64>);

impl std::ops::Deref for NumericRangeTree {
    type Target = RangeTree<f64>;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for NumericRangeTree {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<'a> IntoIterator for &'a NumericRangeTree {
    type Item = &'a crate::NumericRangeNode;
    type IntoIter = crate::ReversePreOrderDfsIterator<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl NumericRangeTree {
    /// See the module-level [`MINIMUM_RANGE_CARDINALITY`].
    pub const MINIMUM_RANGE_CARDINALITY: usize = MINIMUM_RANGE_CARDINALITY;
    /// See the module-level [`MAXIMUM_RANGE_CARDINALITY`].
    pub const MAXIMUM_RANGE_CARDINALITY: usize = MAXIMUM_RANGE_CARDINALITY;
    /// See the module-level [`MAXIMUM_RANGE_SIZE`].
    pub const MAXIMUM_RANGE_SIZE: usize = MAXIMUM_RANGE_SIZE;
    /// See the module-level [`MAXIMUM_DEPTH_IMBALANCE`].
    pub const MAXIMUM_DEPTH_IMBALANCE: u32 = MAXIMUM_DEPTH_IMBALANCE;
    /// See the module-level [`CARDINALITY_GROWTH_FACTOR`].
    pub const CARDINALITY_GROWTH_FACTOR: usize = CARDINALITY_GROWTH_FACTOR;

    /// Create a new empty numeric range tree.
    ///
    /// If `compress_floats` is true, the tree will use float compression.
    /// Check out [`NumericFloatCompression`][`inverted_index::numeric::NumericFloatCompression`] for more information.
    pub fn new(compress_floats: bool) -> Self {
        Self(RangeTree::with_compression(compress_floats))
    }

    /// The generic tree this one is.
    pub const fn as_range_tree(&self) -> &RangeTree<f64> {
        &self.0
    }

    // The `&mut self` entry points, forwarded so that a call may borrow the tree for its
    // arguments too (`tree.apply_gc_to_node(tree.root_index(), ..)`), which a call through
    // `DerefMut` does not allow.

    /// See [`RangeTree::add`].
    #[inline(always)]
    pub fn add(
        &mut self,
        doc_id: DocId,
        value: f64,
        has_field_expiration: bool,
        is_multivalued: bool,
        max_depth_range: usize,
    ) -> AddResult {
        self.0.add(
            doc_id,
            value,
            has_field_expiration,
            is_multivalued,
            max_depth_range,
        )
    }

    /// See [`RangeTree::apply_gc_to_node`].
    #[inline(always)]
    pub fn apply_gc_to_node(
        &mut self,
        node_idx: NodeIndex,
        delta: NodeGcDelta,
    ) -> Option<SingleNodeGcResult> {
        self.0.apply_gc_to_node(node_idx, delta)
    }

    /// See [`RangeTree::apply_gc_to_node_with`].
    #[inline(always)]
    pub fn apply_gc_to_node_with(
        &mut self,
        node_idx: NodeIndex,
        delta: NodeGcDelta,
        live: Option<&dyn inverted_index::DocLiveness>,
    ) -> Option<SingleNodeGcResult> {
        self.0.apply_gc_to_node_with(node_idx, delta, live)
    }

    /// See [`RangeTree::revision_id`].
    #[inline(always)]
    pub const fn revision_id(&self) -> u32 {
        self.0.revision_id()
    }

    /// See [`RangeTree::unique_id`].
    #[inline(always)]
    pub const fn unique_id(&self) -> TreeUniqueId {
        self.0.unique_id()
    }

    /// See [`RangeTree::find`].
    #[inline(always)]
    pub fn find<'a>(
        &'a self,
        filter: &inverted_index::NumericFilter,
    ) -> Vec<&'a crate::NumericRange> {
        self.0.find(filter)
    }

    /// See [`RangeTree::compact_if_sparse`].
    ///
    /// Deliberately not `#[inline]`: a plain NUMERIC tree compacts through this one
    /// instantiation of the generic, compiled here with the crate's own optimization
    /// settings, the way the pre-generic code was, instead of being re-instantiated
    /// (and laid out differently) in every caller.
    #[inline(never)]
    pub fn compact_if_sparse(&mut self) -> CompactIfSparseResult {
        self.0.compact_if_sparse()
    }

    /// See [`RangeTree::node_mut`].
    #[inline(always)]
    pub fn node_mut(&mut self, idx: NodeIndex) -> &mut crate::NumericRangeNode {
        self.0.node_mut(idx)
    }
}

impl<K: RangeKey> RangeTree<K> {
    /// Create a new empty tree keyed by `K`, storing values with float compression
    /// if `compress_floats`. [`NumericRangeTree::new`] is this for [`f64`](prim@f64) keys.
    pub fn with_compression(compress_floats: bool) -> Self {
        let mut nodes = NodeArena::new();
        let root_node = RangeNode::<K>::new_leaf(compress_floats);
        let inverted_indexes_size = root_node.range().map(|r| r.memory_usage()).unwrap_or(0);
        let root_index = nodes.insert(root_node);

        Self {
            root: root_index,
            nodes,
            stats: TreeStats {
                num_ranges: CheckedCount::new(1),
                num_leaves: CheckedCount::new(1),
                num_entries: CheckedCount::new(0),
                inverted_indexes_size: CheckedCount::new(inverted_indexes_size),
                empty_leaves: CheckedCount::new(1),
            },
            last_doc_id: 0,
            has_multivalued_docs: false,
            revision_id: 0,
            unique_id: TreeUniqueId::next(),
            compress_floats,
        }
    }

    /// Resolve a [`NodeIndex`] to a shared reference to the node.
    pub fn node(&self, idx: NodeIndex) -> &RangeNode<K> {
        &self.nodes[idx]
    }

    /// Resolve a [`NodeIndex`] that may be stale to a shared reference to the node.
    ///
    /// Returns `None` when the node was removed since `idx` was taken, so a
    /// caller holding an index across a lock release can tell instead of
    /// panicking like [`Self::node`].
    pub fn try_node(&self, idx: NodeIndex) -> Option<&RangeNode<K>> {
        self.nodes.get(idx)
    }

    /// Resolve a [`NodeIndex`] to a mutable reference to the node.
    pub fn node_mut(&mut self, idx: NodeIndex) -> &mut RangeNode<K> {
        &mut self.nodes[idx]
    }

    /// Get a reference to the root node.
    pub fn root(&self) -> &RangeNode<K> {
        &self.nodes[self.root]
    }

    /// Get the root node index.
    pub const fn root_index(&self) -> NodeIndex {
        self.root
    }

    /// Whether any document has been indexed under more than one value.
    ///
    /// Ranges are value-disjoint, so a document with a single value occurs in
    /// exactly one range. Only when this is `true` can a document be reached
    /// twice by a value-ordered scan and need de-duplicating.
    ///
    /// The flag is never cleared, even once the documents that set it are
    /// removed, so `true` may over-report: de-duplication can be redundant,
    /// but is never skipped when needed.
    pub const fn has_multivalued_docs(&self) -> bool {
        self.has_multivalued_docs
    }

    /// Get the total number of ranges in the tree.
    pub const fn num_ranges(&self) -> usize {
        self.stats.num_ranges.get()
    }

    /// Get the total number of leaf nodes in the tree.
    pub const fn num_leaves(&self) -> usize {
        self.stats.num_leaves.get()
    }

    /// Get the total number of entries in the tree.
    pub const fn num_entries(&self) -> usize {
        self.stats.num_entries.get()
    }

    /// Get the total memory used by inverted indexes in bytes.
    pub const fn inverted_indexes_size(&self) -> usize {
        self.stats.inverted_indexes_size.get()
    }

    /// Get the last document ID added to the tree.
    pub const fn last_doc_id(&self) -> DocId {
        self.last_doc_id
    }

    /// Get the revision ID of the tree.
    pub const fn revision_id(&self) -> u32 {
        self.revision_id
    }

    /// Increment the revision ID.
    ///
    /// This method is never needed in production code: the tree
    /// revision ID is automatically incremented when the tree structure changes.
    ///
    /// This method is provided primarily for testing purposes—e.g. to force the invalidation
    /// of an iterator built on top of this tree in GC tests.
    pub const fn increment_revision(&mut self) -> u32 {
        self.revision_id = self.revision_id.wrapping_add(1);
        self.revision_id
    }

    /// Get the unique identifier for this tree.
    pub const fn unique_id(&self) -> TreeUniqueId {
        self.unique_id
    }

    /// Get the number of empty leaves (for GC tracking).
    pub const fn empty_leaves(&self) -> usize {
        self.stats.empty_leaves.get()
    }

    /// Returns an iterator over all nodes in the tree (depth-first traversal).
    pub fn iter(&self) -> crate::ReversePreOrderDfsIterator<'_, K> {
        crate::ReversePreOrderDfsIterator::new(self)
    }

    /// Returns an iterator over all nodes in the tree, alongside their indices (depth-first traversal).
    pub fn indexed_iter(&self) -> crate::IndexedReversePreOrderDfsIterator<'_, K> {
        crate::IndexedReversePreOrderDfsIterator::new(self)
    }

    /// Returns an iterator over all nodes in the tree, alongside their indices, that
    /// yields each node after its descendants.
    pub fn indexed_post_order_iter(&self) -> crate::IndexedPostOrderDfsIterator<'_, K> {
        crate::IndexedPostOrderDfsIterator::new(self)
    }

    /// Calculate the total memory usage of the tree, in bytes.
    pub const fn mem_usage(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.stats.inverted_indexes_size.get()
            + self.nodes.mem_usage()
    }
}

impl<K: RangeKey> Default for RangeTree<K> {
    fn default() -> Self {
        Self::with_compression(false)
    }
}
