/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    num::NonZeroUsize,
    ops::ControlFlow,
};

use lending_iterator::LendingIterator;
use timeout::{TimeoutCheckResult, TimeoutChecker};
use trie_rs::TrieMap;
use trie_rs::iter::{RangeBoundary, RangeFilter};

use crate::{CardinalityExceeded, CollectError, Constraint, SchemaError, TagLevel};

/// The most routing levels a [`CompoundIndex`] accepts.
///
/// Together with the terminal attribute, an index covers at most one more attribute than this.
/// The bound keeps the recursion of a walk shallow and the fan-out of a query predictable.
pub const MAX_LEVELS: usize = 3;

/// The routing levels of a compound index, with a terminal of type `T` at the end of each path.
///
/// See the [crate documentation](crate) for what a path means. Terminals are created on first
/// insert, by [`CompoundIndex::get_or_insert_with`].
///
/// The trie of routing levels orders the terminals for walks. Inserts find a terminal through
/// [`CompoundIndex::by_path`] instead, one hash lookup rather than a trie walk per level.
pub struct CompoundIndex<T> {
    levels: Box<[TagLevel]>,
    root: Node,
    /// The terminals, indexed by the slot a [`Node::Terminal`] holds. `None` marks a free slot.
    slots: Vec<Option<T>>,
    free_slots: Vec<Slot>,
    /// The slot of every terminal, keyed by its path as [`encode_path`] writes it. Holds exactly
    /// the paths the trie holds.
    by_path: HashMap<Box<[u8]>, Slot, ahash::RandomState>,
    /// Scratch space for [`encode_path`], kept to save an allocation per insert.
    key_buf: Vec<u8>,
    num_terminals: usize,
}

/// The index of a terminal in [`CompoundIndex::slots`].
type Slot = usize;

/// A node at some depth of the index. Nodes above the last level are [`Node::Inner`], with their
/// children keyed by tag value. Nodes at depth [`CompoundIndex::levels`]`.len()` are
/// [`Node::Terminal`].
enum Node {
    Inner(TrieMap<Box<Node>>),
    Terminal(Slot),
}

const INVARIANT: &str = "a node's kind matches its depth, and every path has one key per level";
const SLOT_INVARIANT: &str = "a terminal node's slot holds a terminal";

/// The terminal in `slot`.
fn terminal<T>(slots: &[Option<T>], slot: Slot) -> &T {
    slots[slot].as_ref().expect(SLOT_INVARIANT)
}

/// Writes `path` to `buf` as the key of [`CompoundIndex::by_path`]: each value but the last after
/// its length, so distinct paths of one index get distinct keys.
fn encode_path(buf: &mut Vec<u8>, path: &[impl AsRef<[u8]>]) {
    buf.clear();
    let (last, init) = path.split_last().expect("a path has at least one value");
    for value in init {
        let value = value.as_ref();
        buf.extend_from_slice(&value.len().to_le_bytes());
        buf.extend_from_slice(value);
    }
    buf.extend_from_slice(last.as_ref());
}

impl Node {
    /// The children of an inner node. Only called on nodes above the terminal depth.
    fn children(&self) -> &TrieMap<Box<Self>> {
        match self {
            Self::Inner(children) => children,
            Self::Terminal(_) => unreachable!("{INVARIANT}"),
        }
    }

    /// The child keyed by `value`, if it exists.
    fn child(&self, value: &[u8]) -> Option<&Self> {
        self.children().find(value).map(|child| &**child)
    }
}

impl<T> CompoundIndex<T> {
    /// An empty index with the given routing levels, outermost first.
    pub fn new(levels: Vec<TagLevel>) -> Result<Self, SchemaError> {
        if levels.is_empty() {
            return Err(SchemaError::NoLevels);
        }
        if levels.len() > MAX_LEVELS {
            return Err(SchemaError::TooManyLevels {
                max: MAX_LEVELS,
                got: levels.len(),
            });
        }
        Ok(Self {
            levels: levels.into_boxed_slice(),
            root: Node::Inner(TrieMap::new()),
            slots: Vec::new(),
            free_slots: Vec::new(),
            by_path: HashMap::default(),
            key_buf: Vec::new(),
            num_terminals: 0,
        })
    }

    /// The routing levels, outermost first.
    pub fn levels(&self) -> &[TagLevel] {
        &self.levels
    }

    /// The number of terminals, which is the number of distinct paths inserted and not removed.
    pub const fn num_terminals(&self) -> usize {
        self.num_terminals
    }

    /// Whether the index holds no terminal.
    pub const fn is_empty(&self) -> bool {
        self.num_terminals == 0
    }

    /// The terminal at the end of `path`, if that path was inserted.
    ///
    /// # Panics
    ///
    /// If `path` does not have one value per level.
    pub fn get(&self, path: &[&[u8]]) -> Option<&T> {
        self.assert_path(path);
        self.find(path)
    }

    /// The terminal at the end of `path`, created with `init` if the path is new: the route step
    /// of [route, then post](crate#route-then-post).
    ///
    /// Creating the path adds every missing node on the way. The cardinality limits are checked
    /// before anything is added, so an error leaves the index unchanged.
    ///
    /// # Panics
    ///
    /// If `path` does not have one value per level.
    ///
    /// # Examples
    ///
    /// ```
    /// use compound_index::{CompoundIndex, TagLevel};
    ///
    /// // Terminals are doc-id lists; levels are `color`, then `size`.
    /// let mut index: CompoundIndex<Vec<u32>> =
    ///     CompoundIndex::new(vec![TagLevel::new(), TagLevel::new()]).unwrap();
    /// let path: [&[u8]; 2] = [b"red", b"M"];
    ///
    /// // Route, then post.
    /// index.get_or_insert_with(&path, Vec::new).unwrap().push(7);
    /// // Same path, so the same terminal: `init` does not run again.
    /// index.get_or_insert_with(&path, Vec::new).unwrap().push(9);
    ///
    /// assert_eq!(index.get(&path), Some(&vec![7, 9]));
    /// assert_eq!(index.num_terminals(), 1);
    /// ```
    pub fn get_or_insert_with(
        &mut self,
        path: &[&[u8]],
        init: impl FnOnce() -> T,
    ) -> Result<&mut T, CardinalityExceeded> {
        self.assert_path(path);
        // The same check as `check_paths`, so a batch it accepts always inserts here.
        if let Some(exceeded) = self.exceeded_cardinality(&[path]) {
            return Err(exceeded);
        }
        encode_path(&mut self.key_buf, path);
        let slot = match self.by_path.get(&self.key_buf[..]) {
            Some(&slot) => slot,
            None => self.insert_path(path, init()),
        };
        Ok(self.slots[slot].as_mut().expect(SLOT_INVARIANT))
    }

    /// Adds the new `path` to the trie and [`CompoundIndex::by_path`], whose key for it is in
    /// [`CompoundIndex::key_buf`], with `terminal` at its end. Returns the terminal's slot.
    fn insert_path(&mut self, path: &[&[u8]], terminal: T) -> Slot {
        let slot = match self.free_slots.pop() {
            Some(slot) => {
                self.slots[slot] = Some(terminal);
                slot
            }
            None => {
                self.slots.push(Some(terminal));
                self.slots.len() - 1
            }
        };
        // The first missing level gets the whole rest of the path as one branch.
        let mut node = &mut self.root;
        for (depth, value) in path.iter().enumerate() {
            let Node::Inner(children) = node else {
                unreachable!("{INVARIANT}");
            };
            let (child, _) = children
                .get_or_insert_with(value, || Box::new(new_branch(&path[depth + 1..], slot)));
            node = &mut **child;
        }
        debug_assert!(
            matches!(node, Node::Terminal(at) if *at == slot),
            "a path missing from by_path is missing from the trie"
        );
        self.by_path.insert(Box::from(&self.key_buf[..]), slot);
        self.num_terminals += 1;
        slot
    }

    /// Checks that every path of `paths` can be inserted together, without inserting anything.
    ///
    /// Each path passing [`CompoundIndex::get_or_insert_with`]'s checks on its own is not
    /// enough for a batch: two new values under the same parent may each fit a cardinality limit
    /// alone and break it together. This counts the new children every parent would receive from
    /// the whole batch, including parents the batch itself creates. When it returns `Ok`, inserting
    /// every path, in any order, succeeds. A caller indexing all the elements of one document calls
    /// it first, so a document is indexed whole or not at all.
    ///
    /// Without any cardinality limit the tree is not read: the outcome depends on the levels
    /// alone, so it holds whatever has been inserted.
    ///
    /// # Panics
    ///
    /// If a path does not have one value per level.
    pub fn check_paths(&self, paths: &[&[&[u8]]]) -> Result<(), CardinalityExceeded> {
        for path in paths {
            self.assert_path(path);
        }
        self.exceeded_cardinality(paths).map_or(Ok(()), Err)
    }

    /// The terminals whose path satisfies every constraint, one constraint per level.
    ///
    /// Terminals come out in byte order of their path. Each terminal is returned at most once.
    /// The walk never returns a partial result: it fails with [`CollectError::TooManyTerminals`]
    /// as soon as it would return more than `max_terminals`, and with [`CollectError::TimedOut`]
    /// as soon as `timeout` reports a timeout.
    ///
    /// `max_terminals` bounds the result, so the memory of whatever the caller opens per terminal.
    /// It does not bound the work: a level the query leaves open is entered through every child,
    /// even when nothing matches below it. `timeout` bounds that, and is checked once per child
    /// the walk considers: every node entered, and every tag value looked up or skipped without
    /// entering a node.
    ///
    /// # Panics
    ///
    /// If `constraints` does not have one constraint per level.
    pub fn collect_terminals<'s>(
        &'s self,
        constraints: &[Constraint<'_>],
        max_terminals: usize,
        timeout: &mut impl TimeoutChecker,
    ) -> Result<Vec<&'s T>, CollectError> {
        assert_eq!(
            constraints.len(),
            self.levels.len(),
            "a walk takes one constraint per level"
        );
        let mut walk = Walk {
            max_terminals,
            timeout,
            slots: &self.slots,
            out: Vec::new(),
        };
        walk.visit(&self.root, constraints)?;
        Ok(walk.out)
    }

    /// Calls `f` with every terminal and its path, in byte order of the path.
    pub fn for_each_terminal(&self, mut f: impl FnMut(&[Vec<u8>], &T)) {
        fn walk<T>(
            node: &Node,
            slots: &[Option<T>],
            path: &mut Vec<Vec<u8>>,
            f: &mut impl FnMut(&[Vec<u8>], &T),
        ) {
            match node {
                Node::Terminal(slot) => f(path, terminal(slots, *slot)),
                Node::Inner(children) => {
                    for (value, child) in children.iter() {
                        path.push(value);
                        walk(child, slots, path, f);
                        path.pop();
                    }
                }
            }
        }
        walk(
            &self.root,
            &self.slots,
            &mut Vec::with_capacity(self.levels.len()),
            &mut f,
        );
    }

    /// Calls `f` with each terminal after `after` and its path, in the order of
    /// [`CompoundIndex::for_each_terminal`], until `f` breaks. With `after`, the walk seeks to it
    /// rather than visiting the terminals before it, so a caller can resume a walk across lock
    /// releases from the last path it saw, even if that terminal is gone since.
    pub fn for_each_terminal_after(
        &self,
        after: Option<&[Vec<u8>]>,
        mut f: impl FnMut(&[Vec<u8>], &T) -> ControlFlow<()>,
    ) {
        fn walk<T>(
            node: &Node,
            slots: &[Option<T>],
            path: &mut Vec<Vec<u8>>,
            after: Option<&[Vec<u8>]>,
            f: &mut impl FnMut(&[Vec<u8>], &T) -> ControlFlow<()>,
        ) -> ControlFlow<()> {
            // `after` still holds the steps below `node` of the path to resume after, as long as
            // the walk is on that path; once it leaves it, every terminal comes after.
            let (start, rest) = match after.and_then(<[Vec<u8>]>::split_first) {
                Some((first, rest)) => (Some(first.as_slice()), rest),
                None => (None, &[][..]),
            };
            match node {
                // The terminal resumed after is skipped.
                Node::Terminal(_) if after.is_some() => ControlFlow::Continue(()),
                Node::Terminal(slot) => f(path, terminal(slots, *slot)),
                Node::Inner(children) => {
                    let filter = RangeFilter {
                        min: start.map(|value| RangeBoundary {
                            value,
                            is_included: true,
                        }),
                        max: None,
                    };
                    for (value, child) in children.range_iter(filter) {
                        let below = (start == Some(value.as_slice())).then_some(rest);
                        path.push(value);
                        let flow = walk(child, slots, path, below, f);
                        path.pop();
                        flow?;
                    }
                    ControlFlow::Continue(())
                }
            }
        }
        let _ = walk(
            &self.root,
            &self.slots,
            &mut Vec::with_capacity(self.levels.len()),
            after,
            &mut f,
        );
    }

    /// The terminal at the end of `path`, as [`CompoundIndex::for_each_terminal`] reported it,
    /// if it is still there. Unlike [`CompoundIndex::get`], a path of another length finds
    /// nothing, since a reported path may outlive the terminal it named.
    pub fn terminal_at(&self, path: &[impl AsRef<[u8]>]) -> Option<&T> {
        let slot = self.slot_at(path)?;
        Some(terminal(&self.slots, slot))
    }

    /// [`CompoundIndex::terminal_at`], for writing.
    pub fn terminal_at_mut(&mut self, path: &[impl AsRef<[u8]>]) -> Option<&mut T> {
        let slot = self.slot_at(path)?;
        Some(self.slots[slot].as_mut().expect(SLOT_INVARIANT))
    }

    /// The slot of the terminal at `path`, found as [`CompoundIndex::terminal_at`] finds it.
    fn slot_at(&self, path: &[impl AsRef<[u8]>]) -> Option<Slot> {
        let mut node = &self.root;
        for value in path {
            let Node::Inner(children) = node else {
                return None;
            };
            node = children.find(value.as_ref())?;
        }
        match node {
            Node::Terminal(slot) => Some(*slot),
            Node::Inner(_) => None,
        }
    }

    /// Removes the terminal at `path` if `remove` says so, and the nodes it leaves without
    /// children, without walking the other terminals. Returns whether it removed one: `false`
    /// when no terminal is at `path`, or `remove` kept it.
    pub fn remove_terminal_if(
        &mut self,
        path: &[impl AsRef<[u8]>],
        remove: impl FnOnce(&mut T) -> bool,
    ) -> bool {
        let Node::Inner(children) = &mut self.root else {
            unreachable!("{INVARIANT}");
        };
        let slots = &mut self.slots;
        let removed = remove_from(children, path, |slot| {
            remove(slots[slot].as_mut().expect(SLOT_INVARIANT))
        });
        let Some(slot) = removed else {
            return false;
        };
        self.slots[slot] = None;
        self.free_slots.push(slot);
        encode_path(&mut self.key_buf, path);
        let unmapped = self.by_path.remove(&self.key_buf[..]);
        debug_assert_eq!(
            unmapped,
            Some(slot),
            "by_path holds the paths the trie holds"
        );
        self.num_terminals -= 1;
        true
    }

    /// A path of another length would stop above the terminals or run past them, so it is a
    /// caller's bug rather than data to reject.
    fn assert_path(&self, path: &[&[u8]]) {
        assert_eq!(
            path.len(),
            self.levels.len(),
            "a path has one value per level"
        );
    }

    /// The terminal at the end of `path`, if that path was inserted.
    fn find(&self, path: &[&[u8]]) -> Option<&T> {
        let mut node = &self.root;
        for value in path {
            node = node.child(value)?;
        }
        match node {
            Node::Terminal(slot) => Some(terminal(&self.slots, *slot)),
            Node::Inner(_) => unreachable!("{INVARIANT}"),
        }
    }

    /// The level and its limit, if inserting every path of `paths` would give a node more
    /// children than that level's cardinality limit. The one write-side check:
    /// [`CompoundIndex::check_paths`] runs it on a batch and
    /// [`CompoundIndex::get_or_insert_with`] on its single path, so they cannot disagree.
    fn exceeded_cardinality(&self, paths: &[&[&[u8]]]) -> Option<CardinalityExceeded> {
        // `check_paths` promises not to read the tree when no level has a limit.
        if (0..self.levels.len()).all(|level| self.max_cardinality(level).is_none()) {
            return None;
        }
        // A parent on a level with a limit → its existing children and the new ones the batch
        // adds. A level without a limit accepts any child, so it is not tracked.
        let mut new_children: BTreeMap<&[&[u8]], NewChildren<'_>> = BTreeMap::new();
        for path in paths {
            // `None` once the walk has left the existing nodes: everything below is new.
            let mut node = Some(&self.root);
            for (depth, value) in path.iter().enumerate() {
                let parent = node;
                node = parent.and_then(|parent| parent.child(value));
                if node.is_none() && self.max_cardinality(depth).is_some() {
                    new_children
                        .entry(&path[..depth])
                        .or_insert_with(|| {
                            let existing =
                                parent.map_or(0, |parent| parent.children().n_unique_keys());
                            (existing, BTreeSet::new())
                        })
                        .1
                        .insert(value);
                }
            }
        }
        for (parent, (existing, added)) in &new_children {
            let level = parent.len();
            let max = self
                .max_cardinality(level)
                .expect("only levels with a limit are tracked");
            if existing + added.len() > max.get() {
                return Some(CardinalityExceeded {
                    level,
                    max: max.get(),
                });
            }
        }
        None
    }

    /// The cardinality limit of the level at `level_index`, if it has one.
    fn max_cardinality(&self, level_index: usize) -> Option<NonZeroUsize> {
        self.levels[level_index].max_cardinality()
    }
}

/// A parent's existing number of children, and the new values a batch adds under it.
type NewChildren<'k> = (usize, BTreeSet<&'k [u8]>);

/// The state of one [`CompoundIndex::collect_terminals`] walk.
struct Walk<'s, 't, T, C> {
    max_terminals: usize,
    timeout: &'t mut C,
    slots: &'s [Option<T>],
    out: Vec<&'s T>,
}

impl<'s, T, C: TimeoutChecker> Walk<'s, '_, T, C> {
    /// Counts one child considered against the timeout. A tag value that matches no child, or a
    /// child a negation skips, costs a check as an entered node does, so a walk that enters
    /// nothing still checks once per candidate.
    fn consider(&mut self) -> Result<(), CollectError> {
        match self.timeout.check_timeout() {
            TimeoutCheckResult::TimedOut => Err(CollectError::TimedOut),
            TimeoutCheckResult::Ok => Ok(()),
        }
    }

    /// Visits a child, after checking the timeout. The root is visited without a check, so
    /// every node entered below it, terminals included, costs one check.
    fn enter(&mut self, node: &'s Node, rest: &[Constraint<'_>]) -> Result<(), CollectError> {
        self.consider()?;
        self.visit(node, rest)
    }

    fn visit(
        &mut self,
        node: &'s Node,
        constraints: &[Constraint<'_>],
    ) -> Result<(), CollectError> {
        let children = match node {
            Node::Terminal(slot) => {
                if self.out.len() == self.max_terminals {
                    return Err(CollectError::TooManyTerminals {
                        max: self.max_terminals,
                    });
                }
                self.out.push(terminal(self.slots, *slot));
                return Ok(());
            }
            Node::Inner(children) => children,
        };
        let (constraint, rest) = constraints.split_first().expect(INVARIANT);
        match constraint {
            Constraint::Any => {
                for child in children.values() {
                    self.enter(child, rest)?;
                }
            }
            Constraint::TagIn(values) => {
                for value in values.values() {
                    match children.find(value) {
                        Some(child) => self.enter(child, rest)?,
                        None => self.consider()?,
                    }
                }
            }
            Constraint::TagNotIn(values) => {
                // Borrows each key instead of copying it, as `TrieMap::iter` would.
                let mut entries = children.lending_iter();
                while let Some((value, child)) = entries.next() {
                    if values.contains(value) {
                        self.consider()?;
                    } else {
                        self.enter(child, rest)?;
                    }
                }
            }
            Constraint::TagPrefix(prefix) => {
                for child in children.prefixed_values(prefix) {
                    self.enter(child, rest)?;
                }
            }
        }
        Ok(())
    }
}

/// The nodes of a new branch: the terminal in `slot` below one inner node per value of `rest`.
fn new_branch(rest: &[&[u8]], slot: Slot) -> Node {
    rest.iter()
        .rev()
        .fold(Node::Terminal(slot), |below, value| {
            let mut children = TrieMap::new();
            children.insert(value, Box::new(below));
            Node::Inner(children)
        })
}

/// [`CompoundIndex::remove_terminal_if`] below `children`, `path` starting at their level:
/// `remove` gets the terminal's slot. Returns the slot of the terminal it removed from the trie.
fn remove_from(
    children: &mut TrieMap<Box<Node>>,
    path: &[impl AsRef<[u8]>],
    remove: impl FnOnce(Slot) -> bool,
) -> Option<Slot> {
    let (value, rest) = path.split_first()?;
    let value = value.as_ref();
    let child = children.find_mut(value)?;
    let (slot, drop_child) = match &mut **child {
        Node::Terminal(slot) if rest.is_empty() => {
            if !remove(*slot) {
                return None;
            }
            (*slot, true)
        }
        Node::Inner(grandchildren) if !rest.is_empty() => {
            let slot = remove_from(grandchildren, rest, remove)?;
            (slot, grandchildren.n_unique_keys() == 0)
        }
        _ => return None,
    };
    if drop_child {
        children.remove(value);
    }
    Some(slot)
}
