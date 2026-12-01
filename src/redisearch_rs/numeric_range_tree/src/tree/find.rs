/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Read path: range queries.
//!
//! This module implements the tree's range query operations. Given a
//! [`NumericFilter`], it traverses the tree to find all matching ranges,
//! using containment checks to prune subtrees and avoid unnecessary descent.

use inverted_index::NumericFilter;

use super::RangeTree;
use crate::NumericRange;
use crate::arena::{NodeArena, NodeIndex};
use crate::key::RangeKey;
use crate::node::RangeNode;
use crate::window::RangeWindow;

impl RangeTree<f64> {
    /// Find all numeric ranges that match the given filter.
    ///
    /// Returns a vector of references to ranges that overlap with the filter's
    /// min/max bounds. The ranges are returned in order based on the filter's
    /// ascending/descending preference, and are pairwise disjoint.
    ///
    /// # Optimization Goal
    ///
    /// We try to minimize the number of ranges returned, as each range will
    /// later need to be unioned during query iteration. When a node's range
    /// is completely contained within the filter bounds, we return that single
    /// range instead of descending to its children—this is why internal nodes
    /// retain their ranges up to `max_depth_range`.
    pub fn find<'a>(&'a self, filter: &NumericFilter) -> Vec<&'a NumericRange> {
        self.find_windowed(filter, RangeWindow::UNBOUNDED)
    }

    /// Like [`find`](Self::find), but returns only the ranges covering `window`.
    ///
    /// Ranges are returned whole, so the result overshoots the window's bounds.
    pub fn find_windowed<'a>(
        &'a self,
        filter: &NumericFilter,
        window: RangeWindow,
    ) -> Vec<&'a NumericRange> {
        let ranges: Vec<_> = self
            .find_windowed_nodes(filter, window)
            .into_iter()
            .map(|idx| self.nodes[idx].range().expect("found nodes hold a range"))
            .collect();

        #[cfg(all(feature = "unittest", debug_assertions, not(miri)))]
        self.check_find_invariants(&ranges, filter, window);

        ranges
    }

    /// Like [`find_windowed`](Self::find_windowed), but returns the nodes holding
    /// the ranges, so a caller can [resolve](Self::node) a range again later. A
    /// [`NodeIndex`] keeps resolving to the same range for as long as the tree's
    /// [`revision_id`](Self::revision_id) is unchanged.
    pub fn find_windowed_nodes(
        &self,
        filter: &NumericFilter,
        window: RangeWindow,
    ) -> Vec<NodeIndex> {
        let mut found = Vec::with_capacity(8);
        let mut cursor = WindowCursor::new(window);

        Self::recursive_find_ranges(&mut found, &self.nodes, self.root, filter, &mut cursor);

        found
    }
}

impl<K: RangeKey> RangeTree<K> {
    /// The nodes whose ranges hold the keys in `min..=max`, in key order
    /// (`ascending`) or reverse key order, admitted through `window`.
    ///
    /// [`RangeTree::find_windowed_nodes`] is this for a NUMERIC field's filter;
    /// see it for what the nodes hold and how `window` admits them.
    pub fn find_key_nodes(
        &self,
        min: K,
        max: K,
        ascending: bool,
        window: RangeWindow,
    ) -> Vec<NodeIndex> {
        let mut found = Vec::with_capacity(8);
        let mut cursor = WindowCursor::new(window);
        let filter = KeyFilter {
            min,
            max,
            ascending,
        };

        Self::recursive_find_ranges(&mut found, &self.nodes, self.root, &filter, &mut cursor);

        found
    }
}

impl<K: RangeKey> RangeTree<K> {
    /// Recursively find ranges that match the filter.
    ///
    /// # Containment vs Overlap
    ///
    /// - **Contained**: If the node's range is completely within [min, max],
    ///   add it and stop descending. The range covers all values we need from
    ///   this subtree.
    /// - **Overlaps**: If the range partially overlaps [min, max], we must
    ///   descend into children (for internal nodes) or add the range (for leaves)
    ///   since it contains some—but not all—of the values we need.
    /// - **No overlap**: Skip this subtree entirely.
    ///
    /// # Traversal Order
    ///
    /// Children are visited in ascending or descending order based on `filter.ascending`.
    /// This ensures ranges are returned in the correct order for sorted iteration.
    fn recursive_find_ranges<F: FindBounds<K>>(
        found: &mut Vec<NodeIndex>,
        nodes: &NodeArena<K>,
        node_idx: NodeIndex,
        filter: &F,
        cursor: &mut WindowCursor,
    ) {
        if cursor.is_covered() {
            return;
        }

        let node = &nodes[node_idx];
        let min = filter.min();
        let max = filter.max();

        if let Some(range) = node.range() {
            let num_docs = range.num_docs();
            if num_docs == 0 {
                // We don't care about empty ranges.
                return;
            }
            let contained = range.contained_in(min, max);
            let overlaps = range.overlaps(min, max);

            // If the range is completely contained in the search bounds, add it
            if contained {
                if cursor.admit(num_docs as usize) {
                    found.push(node_idx);
                }
                return;
            }

            // No overlap at all - nothing to do
            if !overlaps {
                return;
            }
        }

        match node {
            RangeNode::Internal(internal) => {
                if filter.ascending() {
                    // Ascending: left first, then right
                    if min <= internal.value {
                        Self::recursive_find_ranges(
                            found,
                            nodes,
                            internal.left_index(),
                            filter,
                            cursor,
                        );
                    }
                    if max >= internal.value {
                        Self::recursive_find_ranges(
                            found,
                            nodes,
                            internal.right_index(),
                            filter,
                            cursor,
                        );
                    }
                } else {
                    // Descending: right first, then left
                    if max >= internal.value {
                        Self::recursive_find_ranges(
                            found,
                            nodes,
                            internal.right_index(),
                            filter,
                            cursor,
                        );
                    }
                    if min <= internal.value {
                        Self::recursive_find_ranges(
                            found,
                            nodes,
                            internal.left_index(),
                            filter,
                            cursor,
                        );
                    }
                }
            }
            RangeNode::Leaf(leaf) => {
                // This range only overlaps the filter, so an unknown number of its
                // documents sit outside it. Counting them all could cover `limit` on
                // the very first range, ending the traversal before a single match is
                // collected. `1` — the smallest count that still admits the range —
                // errs the other way, returning too many ranges rather than too few.
                let num_docs = if cursor.at_window_start() {
                    1
                } else {
                    leaf.range.num_docs() as usize
                };
                if cursor.admit(num_docs) {
                    found.push(node_idx);
                }
            }
        }
    }
}

/// Position of a traversal within its [`RangeWindow`].
///
/// Counts the documents passed so far and decides from that which ranges to
/// keep. An unbounded window keeps every range and counts nothing.
/// The keys a find descends to: `min..=max`, in the given order.
struct KeyFilter<K> {
    min: K,
    max: K,
    ascending: bool,
}

/// What a find reads from its filter. A NUMERIC field's [`NumericFilter`] is read as is,
/// so its find walks the tree exactly as before the tree was generic.
trait FindBounds<K> {
    fn min(&self) -> K;
    fn max(&self) -> K;
    fn ascending(&self) -> bool;
}

impl<K: RangeKey> FindBounds<K> for KeyFilter<K> {
    #[inline(always)]
    fn min(&self) -> K {
        self.min
    }
    #[inline(always)]
    fn max(&self) -> K {
        self.max
    }
    #[inline(always)]
    fn ascending(&self) -> bool {
        self.ascending
    }
}

impl FindBounds<f64> for NumericFilter {
    #[inline(always)]
    fn min(&self) -> f64 {
        self.min
    }
    #[inline(always)]
    fn max(&self) -> f64 {
        self.max
    }
    #[inline(always)]
    fn ascending(&self) -> bool {
        self.ascending
    }
}

struct WindowCursor {
    window: RangeWindow,
    /// Documents passed so far.
    total: usize,
}

impl WindowCursor {
    const fn new(window: RangeWindow) -> Self {
        Self { window, total: 0 }
    }

    /// Whether the end of the window is reached and the traversal can stop.
    const fn is_covered(&self) -> bool {
        self.window.limit > 0 && self.total >= self.window.offset.saturating_add(self.window.limit)
    }

    /// Whether the next range counted will be the first one kept.
    const fn at_window_start(&self) -> bool {
        self.total == 0 && self.window.offset == 0
    }

    /// Count a range's documents, returning whether the range sits past `offset`
    /// and must be kept.
    const fn admit(&mut self, num_docs: usize) -> bool {
        if !self.window.is_bounded() {
            return true;
        }
        self.total += num_docs;
        self.total > self.window.offset
    }
}
