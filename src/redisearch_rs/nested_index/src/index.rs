/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Bound;
use std::ptr::NonNull;

use inverted_index::{BranchMatch, LevelMatch, TupleFilter, TupleIntervals};
use numeric_range_tree::{NodeIndex, RangeWindow, TupleKey, TupleRangeTree};
use rqe_core::DocId;
use timeout::{TimeoutCheckResult, TimeoutChecker};

use crate::levels::{LevelDictionary, PathTable, RoutingPath};
use crate::query::{Branch, TerminalFilter};
use crate::{CollectError, Constraint, MAX_LEVELS, SchemaError, TagLevel};
use crate::{FloatCompression, IndexError, TerminalKind, TerminalValue};

/// One element of a document, as the index stores it.
#[derive(Debug, Clone, Copy)]
pub struct Element<'a> {
    /// The element's tag values on the routing levels, one per level, already normalised by the
    /// caller (case folding).
    pub path: &'a [&'a [u8]],
    /// The element's value for the last attribute.
    pub value: TerminalValue<'a>,
}

/// What indexing one document changed, in the units a top-level field reports to the spec's
/// statistics, so the caller folds it in the same way.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexDelta {
    /// Routing paths that gained their first record.
    pub new_terminals: usize,
    /// The change in the number of records, as a NUMERIC field's tree reports it.
    pub records: i64,
    /// The change in bytes of the tree's inverted indexes.
    pub size_delta: i64,
    /// The change in the number of inverted-index blocks.
    pub block_delta: i64,
}

/// The leaves a query reads: each leaf node once, with the keys to keep from it.
#[derive(Debug, Default)]
pub struct LeafPlan {
    /// The leaves, each with `None` when every key in it is selected.
    pub leaves: Vec<(NodeIndex, Option<TupleFilter>)>,
    /// Whether a terminal prefix matched more values than the expansion limit, so
    /// some were left out.
    pub truncated: bool,
}

/// The most key ranges one branch expands its constrained levels into. A branch past it is
/// rejected rather than read record by record.
pub const MAX_RANGES_PER_BRANCH: usize = 4096;

/// The index of a NESTED field: one [`TupleRangeTree`] for the whole field, and one
/// dictionary per tag level.
///
/// Each element is indexed under the composite key `(o1, [o2, [o3,]] number)`: the ordinal of
/// its value on every routing level, then its NUMERIC terminal's number. A TAG terminal is one
/// more level, and every key of such an index holds the number `0`. Keys compare level by
/// level, so the elements whose leading levels are fixed form one key range.
///
/// Retiring a document leaves its records in the tree, as for every other index: queries skip
/// it through the document table, and garbage collection removes the records and forgets the
/// values and paths no record uses any more (see [`crate::gc`]).
#[derive(Debug)]
pub struct NestedIndex {
    pub(crate) tree: TupleRangeTree,
    /// One per key level: the routing levels, then a TAG terminal.
    pub(crate) dictionaries: Vec<LevelDictionary>,
    /// The routing paths records are indexed under.
    pub(crate) paths: PathTable,
    levels: Vec<TagLevel>,
    terminal_kind: TerminalKind,
}

impl NestedIndex {
    pub fn new(levels: Vec<TagLevel>, terminal_kind: TerminalKind) -> Result<Self, SchemaError> {
        if levels.is_empty() {
            return Err(SchemaError::NoLevels);
        }
        if levels.len() > MAX_LEVELS {
            return Err(SchemaError::TooManyLevels {
                got: levels.len(),
                max: MAX_LEVELS,
            });
        }
        let compress = matches!(terminal_kind, TerminalKind::Numeric(FloatCompression::On));
        let key_levels = levels.len() + usize::from(matches!(terminal_kind, TerminalKind::Tag));
        debug_assert!(key_levels <= TupleKey::LEVELS);
        Ok(Self {
            tree: TupleRangeTree::with_compression(compress),
            dictionaries: (0..key_levels)
                .map(|_| LevelDictionary::default())
                .collect(),
            paths: PathTable::default(),
            levels,
            terminal_kind,
        })
    }

    pub const fn num_routing_levels(&self) -> usize {
        self.levels.len()
    }

    /// The number of routing paths that hold records.
    pub fn num_paths(&self) -> usize {
        self.paths.len()
    }

    pub const fn terminal_kind(&self) -> TerminalKind {
        self.terminal_kind
    }

    /// The number of records the tree holds, retired documents' included until collected.
    pub const fn num_records(&self) -> usize {
        self.tree.num_entries()
    }

    /// The number of distinct values level `level` holds records under.
    pub fn num_values(&self, level: usize) -> usize {
        self.dictionaries[level].len()
    }

    /// The field's tree.
    pub const fn tree(&self) -> &TupleRangeTree {
        &self.tree
    }

    /// The field's tree, as a pointer derived from `index` without a reference, for an
    /// iterator that keeps it across lock releases.
    pub const fn tree_ptr(index: NonNull<Self>) -> NonNull<TupleRangeTree> {
        // SAFETY: a place projection from a non-null pointer to a field of the pointee: no
        // reference is created.
        let tree = unsafe { &raw mut (*index.as_ptr()).tree };
        // SAFETY: a field of a non-null pointee is at a non-null address.
        unsafe { NonNull::new_unchecked(tree) }
    }

    /// Bytes the field uses: the tree, the dictionaries and the path table.
    pub fn memory_usage(&self) -> usize {
        self.tree.mem_usage()
            + self
                .dictionaries
                .iter()
                .map(LevelDictionary::memory_usage)
                .sum::<usize>()
            + self.paths.memory_usage()
    }

    /// The routing part of `levels`, the terminal level zeroed.
    pub(crate) fn routing_path(&self, levels: [u32; TupleKey::LEVELS]) -> RoutingPath {
        let mut path = levels;
        path[self.levels.len()..].iter_mut().for_each(|o| *o = 0);
        path
    }

    /// Validate all rows before committing any insertion.
    pub fn check_document(&self, elements: &[Element<'_>]) -> Result<(), IndexError> {
        for (i, element) in elements.iter().enumerate() {
            assert_eq!(element.path.len(), self.levels.len());
            if !self.terminal_kind.accepts(&element.value) {
                return Err(IndexError::ValueMismatch { element: i });
            }
            if let TerminalValue::Numeric(value) = element.value
                && value.is_nan()
            {
                return Err(IndexError::NotANumber { element: i });
            }
        }
        // Every new value of a level takes the next ordinal: a document whose new values would
        // not fit is rejected before anything is written.
        for (level, dictionary) in self.dictionaries.iter().enumerate() {
            let new: BTreeSet<&[u8]> = elements
                .iter()
                .map(|e| match (level < e.path.len(), e.value) {
                    (true, _) => e.path[level],
                    (false, TerminalValue::Tag(t)) => t.as_bytes(),
                    (false, TerminalValue::Numeric(_)) => {
                        unreachable!("only a TAG terminal is a key level")
                    }
                })
                .filter(|value| dictionary.get(value).is_none())
                .collect();
            if !dictionary.has_room_for(new.len()) {
                return Err(IndexError::TooManyValues { level });
            }
        }
        for (level, definition) in self.levels.iter().enumerate() {
            let Some(max) = definition.max_cardinality() else {
                continue;
            };
            let mut additions = BTreeMap::<&[&[u8]], BTreeSet<&[u8]>>::new();
            for e in elements {
                additions
                    .entry(&e.path[..level])
                    .or_default()
                    .insert(e.path[level]);
            }
            for (parent, children) in additions {
                // Children already indexed under the parent, if every parent value is known.
                let parent_ordinals: Option<Vec<u32>> = parent
                    .iter()
                    .zip(&self.dictionaries)
                    .map(|(value, d)| d.get(value))
                    .collect();
                let mut existing: BTreeSet<u32> = parent_ordinals
                    .map(|p| self.paths.children(&p, max.get() + 1))
                    .unwrap_or_default()
                    .into_iter()
                    .collect();
                let mut new = 0;
                for child in children {
                    match self.dictionaries[level].get(child) {
                        Some(ordinal) => {
                            existing.insert(ordinal);
                        }
                        None => new += 1,
                    }
                }
                if existing.len() + new > max.get() {
                    return Err(IndexError::CardinalityExceeded {
                        level,
                        max: max.get(),
                    });
                }
            }
        }
        Ok(())
    }

    pub fn index_document(
        &mut self,
        doc: DocId,
        elements: &[Element<'_>],
    ) -> Result<IndexDelta, IndexError> {
        self.check_document(elements)?;
        let prior_paths = self.num_paths();
        let mut keys = Vec::with_capacity(elements.len());
        for e in elements {
            let mut levels = [0; TupleKey::LEVELS];
            let terminal = match e.value {
                TerminalValue::Tag(t) => Some(t.as_bytes()),
                TerminalValue::Numeric(_) => None,
            };
            for (i, value) in e.path.iter().copied().chain(terminal).enumerate() {
                let Some(ordinal) = self.dictionaries[i].intern(value) else {
                    self.dictionaries
                        .iter_mut()
                        .for_each(LevelDictionary::drop_unused);
                    return Err(IndexError::TooManyValues { level: i });
                };
                levels[i] = ordinal;
            }
            let value = match e.value {
                TerminalValue::Numeric(n) => n,
                TerminalValue::Tag(_) => 0.0,
            };
            keys.push(TupleKey { levels, value });
        }
        // One record per distinct key: an element repeated in a document adds nothing.
        keys.sort_unstable_by(TupleKey::cmp_total);
        keys.dedup_by(|a, b| a.cmp_total(b).is_eq());

        let mut delta = IndexDelta::default();
        for key in keys {
            // Never retained on internal nodes: they would copy every record once more per level.
            let rv = self.tree.add(doc, key, false, true, 0);
            if rv.num_records_delta == 0 {
                // An out-of-order document ID, which the tree skips.
                continue;
            }
            for (i, d) in self.dictionaries.iter_mut().enumerate() {
                d.add_records(key.levels[i], 1);
            }
            self.paths.add_records(self.routing_path(key.levels), 1);
            delta.records += i64::from(rv.num_records_delta);
            delta.size_delta += rv.size_delta;
            delta.block_delta += i64::from(rv.block_count_delta);
        }
        // Values interned for elements the tree skipped hold no record.
        if delta.records == 0 && !elements.is_empty() {
            self.dictionaries
                .iter_mut()
                .for_each(LevelDictionary::drop_unused);
        }
        delta.new_terminals = self.num_paths().saturating_sub(prior_paths);
        Ok(delta)
    }

    /// The leaves the `branches` of a group read, each once, with the keys to keep from it.
    ///
    /// Each branch resolves its condition on every level to a set of ordinals through that
    /// level's dictionary. Its leading levels with a set expand into key ranges, one per
    /// combination of their ordinals; a branch whose remaining levels and value are unconstrained
    /// selects those ranges exactly, and any other is also checked record by record. The ranges
    /// of every branch are merged, so a leaf several reach is read once, and a leaf an exact range
    /// covers whole is read without a check.
    pub fn plan_leaves(
        &self,
        branches: &[Branch<'_>],
        max_prefix_expansions: usize,
        timeout: &mut impl TimeoutChecker,
    ) -> Result<LeafPlan, CollectError> {
        let mut ranges = Vec::new();
        let mut exact = Vec::new();
        let mut matches = Vec::new();
        let mut truncated = false;
        for branch in branches {
            if matches!(timeout.check_timeout(), TimeoutCheckResult::TimedOut) {
                return Err(CollectError::TimedOut);
            }
            truncated |= self.plan_branch(
                branch,
                max_prefix_expansions,
                &mut ranges,
                &mut exact,
                &mut matches,
            )?;
        }
        let ranges = TupleIntervals::new(ranges);
        let exact = TupleIntervals::new(exact);
        let filter = TupleFilter::new(matches);
        let mut seen = HashSet::new();
        let mut leaves = Vec::new();
        for &(start, end) in ranges.intervals() {
            if matches!(timeout.check_timeout(), TimeoutCheckResult::TimedOut) {
                return Err(CollectError::TimedOut);
            }
            let min = match start {
                Bound::Included(k) | Bound::Excluded(k) => k,
                Bound::Unbounded => TupleKey::MIN,
            };
            let max = match end {
                Bound::Included(k) | Bound::Excluded(k) => k,
                Bound::Unbounded => TupleKey::MAX,
            };
            for node in self
                .tree
                .find_key_nodes(min, max, true, RangeWindow::UNBOUNDED)
            {
                if !seen.insert(node) {
                    continue;
                }
                let range = self
                    .tree
                    .node(node)
                    .range()
                    .expect("found nodes hold a range");
                let keep =
                    (!exact.covers(range.min_val(), range.max_val())).then(|| filter.clone());
                leaves.push((node, keep));
            }
        }
        Ok(LeafPlan { leaves, truncated })
    }

    /// Add `branch`'s key ranges to `ranges`, those it selects exactly to `exact` too, and its
    /// record check to `matches`. Returns whether a terminal prefix was cut at
    /// `max_prefix_expansions`.
    fn plan_branch(
        &self,
        branch: &Branch<'_>,
        max_prefix_expansions: usize,
        ranges: &mut Vec<(Bound<TupleKey>, Bound<TupleKey>)>,
        exact: &mut Vec<(Bound<TupleKey>, Bound<TupleKey>)>,
        matches: &mut Vec<BranchMatch>,
    ) -> Result<bool, CollectError> {
        let (start, end, terminal) = match (&branch.terminal, self.terminal_kind) {
            (TerminalFilter::Tag(c), TerminalKind::Tag) => {
                (Bound::Unbounded, Bound::Unbounded, Some(c))
            }
            (TerminalFilter::Numeric { start, end }, TerminalKind::Numeric(_)) => {
                if [start, end]
                    .into_iter()
                    .any(|b| matches!(b, Bound::Included(n) | Bound::Excluded(n) if n.is_nan()))
                {
                    return Err(CollectError::InvalidBranch);
                }
                (*start, *end, None)
            }
            _ => return Err(CollectError::InvalidBranch),
        };
        if branch.routing.len() != self.levels.len() {
            return Err(CollectError::InvalidBranch);
        }
        let constraints: Vec<&Constraint<'_>> = branch.routing.iter().chain(terminal).collect();
        let used = constraints.len();
        // The key orders the levels: a condition on a level after an open one would read the
        // whole field, so it is rejected before anything is resolved, whatever the data holds.
        if let Some(free) = constraints
            .iter()
            .position(|c| matches!(c, Constraint::Any))
            && let Some(level) = constraints[free..]
                .iter()
                .position(|c| !matches!(c, Constraint::Any))
        {
            return Err(CollectError::LaterLevelOnly {
                level: free + level,
                free,
            });
        }
        let mut truncated = false;
        let mut levels: [LevelMatch; TupleKey::LEVELS] = Default::default();
        for (i, constraint) in constraints.iter().enumerate() {
            // Only a terminal prefix counts toward the expansion limit, as on a TAG field.
            let limit = if i + 1 == used && terminal.is_some() {
                max_prefix_expansions
            } else {
                usize::MAX
            };
            let (resolved, cut) = self.dictionaries[i].resolve(constraint, limit);
            truncated |= cut;
            if matches!(&resolved, LevelMatch::In(set) if set.is_empty()) {
                // A value the field never indexed: the branch matches nothing.
                return Ok(truncated);
            }
            levels[i] = resolved;
        }

        // Every constrained level leads and resolved to a set: one key range per combination.
        let mut leading = 0;
        let mut combinations = 1usize;
        while leading < used {
            let LevelMatch::In(set) = &levels[leading] else {
                break;
            };
            combinations = combinations
                .checked_mul(set.len())
                .filter(|&n| n <= MAX_RANGES_PER_BRANCH)
                .ok_or(CollectError::TooManyRanges {
                    max: MAX_RANGES_PER_BRANCH,
                })?;
            leading += 1;
        }
        debug_assert!(
            levels[leading..used]
                .iter()
                .all(|l| matches!(l, LevelMatch::Any)),
            "the levels after the constrained ones are open"
        );
        // A value range is the only condition left to check per record, within the ranges.
        let is_exact =
            leading == used || matches!((start, end), (Bound::Unbounded, Bound::Unbounded));

        let mut prefixes: Vec<[u32; TupleKey::LEVELS]> = vec![[0; TupleKey::LEVELS]];
        for (i, level) in levels.iter().enumerate().take(leading) {
            let LevelMatch::In(set) = level else {
                unreachable!("leading levels hold sets")
            };
            prefixes = prefixes
                .into_iter()
                .flat_map(|p| {
                    set.iter().map(move |&o| {
                        let mut q = p;
                        q[i] = o;
                        q
                    })
                })
                .collect();
        }
        for prefix in prefixes {
            let range = if leading == 0 {
                (Bound::Unbounded, Bound::Unbounded)
            } else if leading == used {
                // Every level fixed: the value range of one key prefix.
                let key = |value| TupleKey {
                    levels: prefix,
                    value,
                };
                let lower = match start {
                    Bound::Included(v) => Bound::Included(key(v)),
                    Bound::Excluded(v) => Bound::Excluded(key(v)),
                    Bound::Unbounded => Bound::Included(key(f64::NEG_INFINITY)),
                };
                let upper = match end {
                    Bound::Included(v) => Bound::Included(key(v)),
                    Bound::Excluded(v) => Bound::Excluded(key(v)),
                    Bound::Unbounded => Bound::Included(key(f64::INFINITY)),
                };
                (lower, upper)
            } else {
                // Every key starting with the leading levels.
                let mut upper = prefix;
                upper[leading..].iter_mut().for_each(|o| *o = u32::MAX);
                (
                    Bound::Included(TupleKey {
                        levels: prefix,
                        value: f64::NEG_INFINITY,
                    }),
                    Bound::Included(TupleKey {
                        levels: upper,
                        value: f64::INFINITY,
                    }),
                )
            };
            ranges.push(range);
            if is_exact {
                exact.push(range);
            }
        }
        matches.push(BranchMatch { levels, start, end });
        Ok(truncated)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index_with_room(max: u32) -> NestedIndex {
        let mut index = NestedIndex::new(
            vec![TagLevel::new()],
            TerminalKind::Numeric(FloatCompression::Off),
        )
        .unwrap();
        index.dictionaries[0] = LevelDictionary::with_max_ordinal(max);
        index
    }

    fn doc(index: &mut NestedIndex, doc: DocId, tags: &[&str]) -> Result<IndexDelta, IndexError> {
        let paths: Vec<[&[u8]; 1]> = tags.iter().map(|t| [t.as_bytes()]).collect();
        let elements: Vec<Element<'_>> = paths
            .iter()
            .map(|path| Element {
                path,
                value: TerminalValue::Numeric(1.0),
            })
            .collect();
        index.index_document(doc, &elements)
    }

    #[test]
    fn a_document_needing_more_ordinals_than_are_left_is_rejected_whole() {
        let mut index = index_with_room(3);
        doc(&mut index, 1, &["a", "b"]).unwrap();
        // Two new values, one ordinal left: nothing of the document is indexed.
        assert_eq!(
            doc(&mut index, 2, &["a", "c", "d"]),
            Err(IndexError::TooManyValues { level: 0 })
        );
        assert_eq!(index.num_records(), 2);
        assert_eq!(index.num_values(0), 2);
        // Known values still index, and so does one new value that fits.
        doc(&mut index, 3, &["a", "b", "c"]).unwrap();
        assert_eq!(index.num_records(), 5);
        assert_eq!(
            doc(&mut index, 4, &["e"]),
            Err(IndexError::TooManyValues { level: 0 })
        );
    }
}
