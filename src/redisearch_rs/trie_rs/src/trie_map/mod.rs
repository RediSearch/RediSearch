/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The byte-keyed trie map: [`TrieMap`] and its iterators.

pub mod iter;
mod node;
mod utils;

use crate::automaton::{Automaton, wildcard::WildcardNfa};
use crate::trie_map::{
    iter::{
        AutomatonIter, ContainsIter, IntoValues, Iter, LendingIter, PatternLendingIter,
        PatternMode, PrefixesIter, RangeFilter, RangeIter, Values, WildcardBackend,
        WildcardFilterIter, WildcardIter, filter::VisitAll,
    },
    node::Node,
    utils::strip_prefix,
};
use lending_iterator::LendingIterator;
use rqe_wildcard::WildcardPattern;
use std::fmt;

#[derive(Clone)]
/// A trie data structure that maps keys of type `&[u8]` to values.
pub struct TrieMap<Data> {
    /// The root node of the trie.
    root: Option<Node<Data>>,
    /// The number of unique keys stored in this map.
    n_unique_keys: usize,
    /// The memory usage of the whole trie map, in bytes.
    memory_usage: usize,
}

impl<Data> TrieMap<Data> {
    /// Create a new (empty) [`TrieMap`].
    ///
    /// # Allocations
    ///
    /// No allocation is performed on creation.
    /// Memory is allocated only when the first insertion occurs.
    pub const fn new() -> Self {
        Self {
            root: None,
            n_unique_keys: 0,
            memory_usage: std::mem::size_of::<Self>(),
        }
    }

    /// Insert a key-value pair into the trie.
    ///
    /// Returns the previous value associated with the key if it was present.
    pub fn insert(&mut self, key: &[u8], data: Data) -> Option<Data> {
        let mut old_data = None;
        self.insert_with(key, |curr_data| {
            old_data = curr_data;
            data
        });
        old_data
    }

    /// Remove an entry from the trie.
    ///
    /// Returns the value associated with the key if it was present.
    pub fn remove(&mut self, key: &[u8]) -> Option<Data> {
        let root = self.root.as_mut()?;

        // The key is not in the trie if the root's label is not a
        // prefix of the key.
        let suffix = strip_prefix(key, root.label())?;

        // If the root turns out to be the node that needs removal,
        // we check whether it has any children. If it doesn't, we can
        // simply remove the root node. If it does, we remove the root's
        // data and attempt to merge the children.
        let data = if suffix.is_empty() {
            if root.n_children() == 0 {
                let data = self.root.take().and_then(|mut n| n.data_mut().take());
                // The map is now empty, so we can reset the memory usage.
                self.memory_usage = std::mem::size_of::<Self>();
                data
            } else {
                let data = root.data_mut().take();
                root.merge_child_if_possible(&mut self.memory_usage);
                data
            }
        } else {
            // The node we need to remove is deeper in the trie.
            let data = root.remove_descendant(suffix, &mut self.memory_usage);
            if root.data().is_none() && root.n_children() == 0 {
                self.memory_usage -= root.mem_usage();
                self.root = None;
            } else {
                root.merge_child_if_possible(&mut self.memory_usage);
            }
            data
        };
        if data.is_some() {
            self.n_unique_keys -= 1;
        }
        data
    }

    /// Get a reference to the value associated with a key.
    ///
    /// Returns `None` if there is no entry for the key.
    pub fn find(&self, key: &[u8]) -> Option<&Data> {
        self.root.as_ref().and_then(|n| n.find(key))
    }

    /// Get a mutable reference to the value associated with a key.
    ///
    /// Returns `None` if there is no entry for the key.
    pub fn find_mut(&mut self, key: &[u8]) -> Option<&mut Data> {
        self.root.as_mut().and_then(|n| n.find_mut(key))
    }

    /// Get a mutable reference to the value associated with a key, inserting the value `f` returns
    /// if the key is absent. `f` runs before the trie changes, so a panicking `f` leaves it as it
    /// was.
    ///
    /// Returns the value and whether it was inserted. A key already present costs one walk, as
    /// [`TrieMap::find_mut`] does.
    pub fn get_or_insert_with(
        &mut self,
        key: &[u8],
        f: impl FnOnce() -> Data,
    ) -> (&mut Data, bool) {
        if let Some(data) = self.find_mut(key) {
            let data: *mut Data = data;
            // SAFETY: `data` comes from a live `&mut` borrow of `self` that ends here, and is
            // handed back with the lifetime of that same borrow; nothing else touches `self` in
            // between. The detour only works around the borrow checker rejecting a conditional
            // return of a borrow (NLL problem case #3).
            return (unsafe { &mut *data }, false);
        }
        let data = f();
        self.insert(key, data);
        let data = self.find_mut(key).expect("the key was inserted just above");
        (data, true)
    }

    /// Get a reference to the subtree associated with a key prefix.
    /// Returns `None` if the key prefix is not present.
    fn find_root_for_prefix(&self, key: &[u8]) -> Option<(&Node<Data>, Vec<u8>)> {
        self.root.as_ref().and_then(|n| n.find_root_for_prefix(key))
    }

    /// Insert an entry into the trie.
    ///
    /// The value is obtained by calling the provided callback function.
    /// If the key already exists, the existing value is passed to the callback,
    /// otherwise `f(None)` is inserted.
    ///
    /// Returns `true` if the key was newly inserted, `false` if it was
    /// already present.
    pub fn insert_with<F>(&mut self, key: &[u8], f: F) -> bool
    where
        F: FnOnce(Option<Data>) -> Data,
    {
        let mut has_cardinality_increased = false;
        let wrapped_f = |old_data: Option<Data>| {
            if old_data.is_none() {
                has_cardinality_increased = true;
            }
            f(old_data)
        };
        match &mut self.root {
            None => {
                let data = wrapped_f(None);
                let (root, memory_usage) = Node::new_path(key, Some(data));
                self.memory_usage += memory_usage;
                self.root = Some(root);
            }
            Some(root) => root.insert_or_replace_with(key, wrapped_f, &mut self.memory_usage),
        }

        if has_cardinality_increased {
            self.n_unique_keys += 1;
        }
        has_cardinality_increased
    }

    #[cfg(feature = "test_utils")]
    /// Get the memory usage of the trie in bytes.
    /// Includes the memory usage of the root node on the stack.
    ///
    /// # Performance
    ///
    /// Complexity is O(n), where n is the number of nodes in the trie, since
    /// the method performs a recursive traversal of the trie.
    ///
    /// This method is primarily provided to verify that the memory usage
    /// reported by [`Self::mem_usage`] is accurate.
    pub fn recursive_mem_usage(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .root
                .as_ref()
                .map(|r| r.recursive_sub_tree_mem_usage())
                .unwrap_or(0)
    }

    /// Get the memory usage of the trie in bytes.
    /// Includes the memory usage of the root node on the stack.
    ///
    /// # Performance
    ///
    /// Complexity is O(1), since it returns the memory usage
    /// that's cached in the root node.
    /// That usage is updated every time a new node is added or removed.
    pub const fn mem_usage(&self) -> usize {
        self.memory_usage
    }

    /// The number of unique keys stored in this map.
    pub const fn n_unique_keys(&self) -> usize {
        self.n_unique_keys
    }

    /// Compute the number of nodes in the trie.
    pub fn n_nodes(&self) -> usize {
        match &self.root {
            Some(r) => 1 + r.n_descendants(),
            None => 0,
        }
    }

    /// Iterate over the entries, in lexicographical key order.
    pub fn iter(&self) -> Iter<'_, Data, VisitAll> {
        Iter::new(self.root.as_ref(), vec![])
    }

    /// Iterate over all trie entries whose key is a prefix of `target`.
    pub const fn prefixes_iter<'tm, 't>(
        &'tm self,
        target: &'t [u8],
    ) -> PrefixesIter<'tm, 't, Data> {
        PrefixesIter::new(self.root.as_ref(), target)
    }

    /// Filter-based wildcard iterator. Internal — the only public
    /// wildcard entry point is [`Self::wildcard_iter`], which routes
    /// here for patterns past 127 atoms.
    pub(crate) fn wildcard_filter_iter<'tm, 'p>(
        &'tm self,
        pattern: WildcardPattern<'p>,
    ) -> WildcardFilterIter<'tm, 'p, Data> {
        WildcardFilterIter::new(self.root.as_ref(), pattern)
    }

    /// Iterate over all trie entries whose key matches the specified pattern,
    /// auto-selecting the most efficient backend for the pattern's atom
    /// count.
    pub fn wildcard_iter<'tm, 'p>(
        &'tm self,
        pattern: WildcardPattern<'p>,
    ) -> WildcardIter<'tm, 'p, Data> {
        // The NFA arms only borrow `pattern` to compile into a
        // `Vec<Atom>`; the filter arm needs to own it. Taking the
        // pattern by value lets the filter arm move it in for free
        // while the NFA arms simply drop it on return.
        match WildcardBackend::for_pattern(&pattern) {
            WildcardBackend::U64 => {
                WildcardIter::U64(self.automaton_iter(WildcardNfa::<u64>::compile(&pattern)))
            }
            WildcardBackend::U128 => {
                WildcardIter::U128(self.automaton_iter(WildcardNfa::<u128>::compile(&pattern)))
            }
            WildcardBackend::Filter => WildcardIter::Filter(self.wildcard_filter_iter(pattern)),
        }
    }

    /// Iterate over the entries accepted by `automaton`, in lexicographical
    /// key order. See [`Automaton`] for the state-machine contract and
    /// [`AutomatonIter`] for the traversal it drives.
    ///
    /// If the automaton reports a [literal prefix](Automaton::literal_prefix),
    /// the traversal jumps straight to the subtree containing every key with
    /// that prefix instead of descending from the root.
    pub fn automaton_iter<A: Automaton>(&self, automaton: A) -> AutomatonIter<'_, Data, A> {
        let Some(root) = self.root.as_ref() else {
            return AutomatonIter::empty(automaton);
        };
        match automaton.literal_prefix() {
            Some(prefix) => match root.find_root_for_prefix(prefix) {
                Some((subroot, subroot_prefix)) => {
                    AutomatonIter::new(Some(subroot), subroot_prefix, automaton)
                }
                None => AutomatonIter::empty(automaton),
            },
            None => AutomatonIter::new(Some(root), Vec::new(), automaton),
        }
    }

    /// Iterate over the entries that start with the given prefix, in lexicographical key order.
    pub fn prefixed_iter(&self, prefix: &[u8]) -> Iter<'_, Data, VisitAll> {
        match self.find_root_for_prefix(prefix) {
            Some((subroot, subroot_prefix)) => Iter::new(Some(subroot), subroot_prefix),
            None => Iter::empty(),
        }
    }

    /// Iterate over the entries, borrowing the current key from the iterator, in lexicographical key order.
    pub fn lending_iter(&self) -> LendingIter<'_, Data, VisitAll> {
        self.iter().into()
    }

    /// Iterates over the entries between the specified `min` and `max`, in lexicographical order.
    pub fn range_iter<'tm, 'f>(&'tm self, filter: RangeFilter<'f>) -> RangeIter<'tm, 'f, Data> {
        RangeIter::new(self.root.as_ref(), filter)
    }

    /// Iterate over the entries that contain the target fragment, in lexicographical key order.
    ///
    /// The iterator borrows `target`; call
    /// [`ContainsIter::into_owned`] to detach it from that borrow.
    pub fn contains_iter<'tm, 't>(&'tm self, target: &'t [u8]) -> ContainsIter<'tm, 't, Data> {
        ContainsIter::new(self.root.as_ref(), target)
    }

    /// Iterate over the entries that start with the given prefix, borrowing the current key from the iterator,
    /// in lexicographical key order.
    pub fn prefixed_lending_iter(&self, prefix: &[u8]) -> LendingIter<'_, Data, VisitAll> {
        self.prefixed_iter(prefix).into()
    }

    /// Iterate over the entries whose key matches `pattern` under the given [`PatternMode`],
    /// borrowing the current key from the iterator, in lexicographical key order.
    pub fn pattern_lending_iter<'trie, 'pattern>(
        &'trie self,
        pattern: &'pattern [u8],
        mode: PatternMode,
    ) -> PatternLendingIter<'trie, 'pattern, Data> {
        PatternLendingIter::new(self, pattern, mode)
    }

    /// Iterate over references to the values stored in this trie, in lexicographical key order.
    ///
    /// It won't yield the corresponding keys.
    pub fn values(&self) -> Values<'_, Data> {
        Values::new(self.root.as_ref())
    }

    /// Iterate over the values stored in this trie, in lexicographical key order.
    ///
    /// It won't yield the corresponding keys.
    pub fn into_values(self) -> IntoValues<Data> {
        IntoValues::new(self.root)
    }

    /// Iterate over the values of the entries that start with the given prefix, in lexicographical key order.
    ///
    /// It won't yield the corresponding keys.
    pub fn prefixed_values(&self, prefix: &[u8]) -> Values<'_, Data> {
        match self.find_root_for_prefix(prefix) {
            Some((root, _)) => Values::new(Some(root)),
            None => Values::new(None),
        }
    }
}

impl<Data: PartialEq> PartialEq for TrieMap<Data> {
    fn eq(&self, other: &Self) -> bool {
        if self.n_unique_keys != other.n_unique_keys {
            return false;
        }
        let mut left = self.lending_iter();
        let mut right = other.lending_iter();
        loop {
            match (left.next(), right.next()) {
                (None, None) => return true,
                (Some(left), Some(right)) if left == right => {}
                _ => return false,
            }
        }
    }
}

impl<Data: Eq> Eq for TrieMap<Data> {}

impl<Data> Default for TrieMap<Data> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Data: fmt::Debug> fmt::Debug for TrieMap<Data> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.root {
            Some(r) => r.fmt(f),
            None => f.write_str("(empty)"),
        }
    }
}
