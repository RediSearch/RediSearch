/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Iterator for traversing the numeric range tree.
//!
//! Provides a depth-first traversal over all nodes in the tree, useful for
//! operations like serialization, debugging, or collecting statistics.

use crate::arena::NodeIndex;
use crate::key::RangeKey;
use crate::node::RangeNode;
use crate::tree::RangeTree;

/// An iterator that performs a depth-first traversal of the numeric range tree.
///
/// This iterator visits all nodes in the tree, yielding each node exactly once.
/// The traversal is done iteratively using an explicit stack to avoid recursion,
/// which is important for deeply nested trees that might overflow the call stack.
///
/// # Traversal Order
///
/// Nodes are visited in reverse pre-order (parent -> right child -> left child).
#[derive(Debug)]
pub struct ReversePreOrderDfsIterator<'a, K: RangeKey = f64> {
    /// Reference to the tree (used to resolve node indices).
    tree: &'a RangeTree<K>,
    /// Stack of node indices to visit. Nodes are pushed right-first so left is
    /// processed first (LIFO order).
    stack: Vec<NodeIndex>,
}

impl<'a, K: RangeKey> ReversePreOrderDfsIterator<'a, K> {
    /// Create a new iterator starting from the root of the given tree.
    pub fn new(tree: &'a RangeTree<K>) -> Self {
        Self::from_node(tree, tree.root_index())
    }

    /// Create a new iterator starting from the given node index in the tree.
    fn from_node(tree: &'a RangeTree<K>, node_idx: NodeIndex) -> Self {
        let mut stack = Vec::with_capacity(tree.node(node_idx).max_depth() as usize + 1);
        stack.push(node_idx);
        Self { tree, stack }
    }
}

impl<'a, K: RangeKey> Iterator for ReversePreOrderDfsIterator<'a, K> {
    type Item = &'a RangeNode<K>;

    fn next(&mut self) -> Option<Self::Item> {
        let node_idx = self.stack.pop()?;
        let node = self.tree.node(node_idx);

        if let RangeNode::Internal(internal) = node {
            // Push children onto stack (left first so right is processed first)
            self.stack.push(internal.left_index());
            self.stack.push(internal.right_index());
        }

        Some(node)
    }
}

impl<'a, K: RangeKey> IntoIterator for &'a RangeTree<K> {
    type Item = &'a RangeNode<K>;
    type IntoIter = ReversePreOrderDfsIterator<'a, K>;

    fn into_iter(self) -> Self::IntoIter {
        ReversePreOrderDfsIterator::new(self)
    }
}

/// Same iteration logic as [`ReversePreOrderDfsIterator`], but it yields indices alongside each node.
#[derive(Debug)]
pub struct IndexedReversePreOrderDfsIterator<'a, K: RangeKey = f64> {
    /// Reference to the tree (used to resolve node indices).
    tree: &'a RangeTree<K>,
    /// Stack of node indices to visit. Nodes are pushed right-first so left is
    /// processed first (LIFO order).
    stack: Vec<NodeIndex>,
}

impl<'a, K: RangeKey> IndexedReversePreOrderDfsIterator<'a, K> {
    /// Create a new iterator starting from the root of the given tree.
    pub fn new(tree: &'a RangeTree<K>) -> Self {
        Self::from_node(tree, tree.root_index())
    }

    /// Create a new iterator starting from the given node index in the tree.
    fn from_node(tree: &'a RangeTree<K>, node_idx: NodeIndex) -> Self {
        let mut stack = Vec::with_capacity(tree.node(node_idx).max_depth() as usize + 1);
        stack.push(node_idx);
        Self { tree, stack }
    }
}

impl<'a, K: RangeKey> Iterator for IndexedReversePreOrderDfsIterator<'a, K> {
    type Item = (NodeIndex, &'a RangeNode<K>);

    fn next(&mut self) -> Option<Self::Item> {
        let node_idx = self.stack.pop()?;
        let node = self.tree.node(node_idx);

        if let RangeNode::Internal(internal) = node {
            // Push children onto stack (left first so right is processed first)
            self.stack.push(internal.left_index());
            self.stack.push(internal.right_index());
        }

        Some((node_idx, node))
    }
}

/// An iterator that yields every node of the tree, alongside its index, after all
/// of its descendants (post-order: left subtree, right subtree, parent).
///
/// Fork GC emits node deltas in this order so that a node's range is updated only
/// after the ranges of its children, which it must keep covering.
#[derive(Debug)]
pub struct IndexedPostOrderDfsIterator<'a, K: RangeKey = f64> {
    /// Reference to the tree (used to resolve node indices).
    tree: &'a RangeTree<K>,
    /// Stack of node indices, each flagged with whether its children were pushed.
    stack: Vec<(NodeIndex, bool)>,
}

impl<'a, K: RangeKey> IndexedPostOrderDfsIterator<'a, K> {
    /// Create a new iterator starting from the root of the given tree.
    pub fn new(tree: &'a RangeTree<K>) -> Self {
        let root = tree.root_index();
        let mut stack = Vec::with_capacity(2 * (tree.node(root).max_depth() as usize + 1));
        stack.push((root, false));
        Self { tree, stack }
    }
}

impl<'a, K: RangeKey> Iterator for IndexedPostOrderDfsIterator<'a, K> {
    type Item = (NodeIndex, &'a RangeNode<K>);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (node_idx, expanded) = self.stack.pop()?;
            let node = self.tree.node(node_idx);
            match node {
                RangeNode::Internal(internal) if !expanded => {
                    self.stack.push((node_idx, true));
                    self.stack.push((internal.right_index(), false));
                    self.stack.push((internal.left_index(), false));
                }
                _ => return Some((node_idx, node)),
            }
        }
    }
}
