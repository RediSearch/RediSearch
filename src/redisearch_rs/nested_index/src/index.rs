/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use crate::{CollectError, Constraint, MAX_LEVELS, SchemaError, TagLevel};
use numeric_range_tree::NumericIndex;
use ordered_tuple_index::{
    Collected, GcCursor, KeyView, Kind, Liveness, NumericRange, RunDelta, Snapshot, Stream,
    StreamBuilder, TupleIndex, Value, read_tag,
};
use rqe_core::DocId;
use timeout::{TimeoutCheckResult, TimeoutChecker};

use crate::query::{Branch, TerminalFilter};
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
    /// Terminals created, one per new path.
    pub new_terminals: usize,
    /// New distinct (tuple, document) pairs.
    pub records: i64,
    /// Encoded tuple payload bytes, excluding allocator and tree-node overhead.
    pub size_delta: i64,
    /// This backend does not allocate RediSearch posting-list blocks.
    pub block_delta: i64,
}

/// A NESTED field owns one ordered index, independent of the number of tag paths.
pub struct NestedIndex {
    tuples: TupleIndex,
    levels: Vec<TagLevel>,
    terminal_kind: TerminalKind,
    // Only populated for schemas that explicitly bound a prefix's cardinality.
    // Unbounded schemas read their distinct path count directly from the tuple interner.
    paths: Option<BTreeMap<Vec<Vec<u8>>, usize>>,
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
        let mut schema = vec![Kind::Tag; levels.len()];
        schema.push(match terminal_kind {
            TerminalKind::Numeric(_) => Kind::Numeric,
            TerminalKind::Tag => Kind::Tag,
        });
        Ok(Self {
            tuples: TupleIndex::new(schema).expect("nonempty schema"),
            paths: levels
                .iter()
                .any(|l| l.max_cardinality().is_some())
                .then(BTreeMap::new),
            levels,
            terminal_kind,
        })
    }

    pub const fn num_routing_levels(&self) -> usize {
        self.levels.len()
    }
    pub fn num_paths(&self) -> usize {
        self.tuples.num_prefixes()
    }
    pub const fn terminal_kind(&self) -> TerminalKind {
        self.terminal_kind
    }
    pub const fn num_records(&self) -> usize {
        self.tuples.len()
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
        for (level, definition) in self.levels.iter().enumerate() {
            let Some(max) = definition.max_cardinality() else {
                continue;
            };
            let mut additions = BTreeMap::<Vec<Vec<u8>>, BTreeSet<&[u8]>>::new();
            for e in elements {
                let parent = e.path[..level].iter().map(|v| v.to_vec()).collect();
                additions.entry(parent).or_default().insert(e.path[level]);
            }
            for (parent, mut children) in additions {
                for (path, _) in self
                    .paths
                    .as_ref()
                    .expect("schema has cardinality limits")
                    .range(parent.clone()..)
                {
                    if !path.starts_with(&parent) {
                        break;
                    }
                    children.insert(&path[level]);
                    if children.len() > max.get() {
                        break;
                    }
                }
                if children.len() > max.get() {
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
        let mut delta = IndexDelta::default();
        let prior_paths = self.num_paths();
        let mut row = Vec::with_capacity(self.levels.len() + 1);
        for e in elements {
            row.clear();
            row.extend(e.path.iter().map(|tag| Value::Tag(tag)));
            row.push(match (self.terminal_kind, e.value) {
                (TerminalKind::Numeric(mode), TerminalValue::Numeric(n)) => {
                    // Compare the same rounded value a regular numeric index would store.
                    Value::Numeric(
                        NumericIndex::prepare_for(mode == FloatCompression::On, n)
                            .stored_value()
                            .get(),
                    )
                }
                (_, TerminalValue::Tag(t)) => Value::Tag(t.as_bytes()),
                _ => unreachable!("document was validated"),
            });
            if let Some(bytes) = self.tuples.insert(doc, &row).expect("validated tuple") {
                if let Some(paths) = &mut self.paths {
                    *paths
                        .entry(e.path.iter().map(|tag| tag.to_vec()).collect())
                        .or_default() += 1;
                }
                delta.records += 1;
                delta.size_delta += bytes as i64;
            }
        }
        delta.new_terminals = self.num_paths() - prior_paths;
        Ok(delta)
    }

    /// Take a [`Snapshot`] of every posting list after `cursor` that may hold a document `live`
    /// reports gone, as [`TupleIndex::snapshot_after`] does. This is the part of a garbage
    /// collection cycle that runs under the read lock.
    pub fn snapshot_after(
        &self,
        cursor: &mut GcCursor,
        live: &impl Liveness,
        should_stop: impl FnMut() -> bool,
        found: &mut Vec<Snapshot>,
    ) -> bool {
        self.tuples.snapshot_after(cursor, live, should_stop, found)
    }

    /// Remove the pairs a scan found dead, unless their leaves changed since. Retiring a document
    /// only marks it gone, so this is what returns its pairs, its distinct paths and its share of
    /// the statistics.
    pub fn apply_gc(&mut self, delta: &RunDelta) -> Collected {
        let collected = self.tuples.apply(delta);
        forget_paths(
            &mut self.paths,
            self.levels.len(),
            &delta.prefix,
            collected.pairs,
        );
        collected
    }

    /// Scan for the pairs of documents `live` reports gone and remove them, in one call.
    pub fn collect_garbage(&mut self, live: &impl Liveness) -> Collected {
        let levels = self.levels.len();
        let paths = &mut self.paths;
        self.tuples.collect_garbage_with(live, |delta, collected| {
            forget_paths(paths, levels, &delta.prefix, collected.pairs);
        })
    }

    /// Add the postings `branch` matches to `builder`, and return whether a prefix on the
    /// terminal reached `max_prefix_expansions` distinct values first.
    ///
    /// Seeks past the leading levels with a single tag value, then checks the remaining routing
    /// predicates once per selected key. The numeric terminal range selects whole leaves, which
    /// a [`Stream`] reads lazily. The deadline is checked once per key, not per posting.
    pub fn select(
        &self,
        branch: &Branch<'_>,
        builder: &mut StreamBuilder,
        max_prefix_expansions: usize,
        timeout: &mut impl TimeoutChecker,
    ) -> Result<bool, CollectError> {
        let range = match (&branch.terminal, self.terminal_kind) {
            (TerminalFilter::Tag(_), TerminalKind::Tag) => NumericRange::ALL,
            (TerminalFilter::Numeric { start, end }, TerminalKind::Numeric(_)) => {
                NumericRange::new(*start, *end).map_err(|_| CollectError::InvalidBranch)?
            }
            _ => return Err(CollectError::InvalidBranch),
        };
        if branch.routing.len() != self.levels.len() {
            return Err(CollectError::InvalidBranch);
        }
        let mut prefix = Vec::new();
        for constraint in &branch.routing {
            match constraint {
                Constraint::TagIn(set) if set.values().len() == 1 => {
                    prefix.push(Value::Tag(set.values()[0]))
                }
                _ => break,
            }
        }
        if prefix.len() == self.levels.len()
            && let TerminalFilter::Tag(Constraint::TagIn(set)) = &branch.terminal
            && set.values().len() == 1
        {
            prefix.push(Value::Tag(set.values()[0]));
        }
        let terminal_prefix = matches!(
            branch.terminal,
            TerminalFilter::Tag(Constraint::TagPrefix(_))
        );
        let mut remaining = max_prefix_expansions;

        let complete = prefix.len() > self.levels.len()
            || (prefix.len() == self.levels.len()
                && matches!(branch.terminal, TerminalFilter::Numeric { .. }));
        for group in self
            .tuples
            .groups(&prefix, Bound::Unbounded, Bound::Unbounded)
            .map_err(|_| CollectError::InvalidBranch)?
        {
            if matches!(timeout.check_timeout(), TimeoutCheckResult::TimedOut) {
                return Err(CollectError::TimedOut);
            }
            if !complete && !matches_key(branch, group.key()) {
                continue;
            }
            if terminal_prefix {
                if remaining == 0 {
                    return Ok(true);
                }
                remaining -= 1;
            }
            group.add_to(builder, range);
        }
        Ok(false)
    }

    /// Select every branch into one [`Stream`]: the union of their matches, in document order.
    /// Also returns whether a terminal prefix reached `max_prefix_expansions`.
    pub fn open(
        &self,
        branches: &[Branch<'_>],
        max_prefix_expansions: usize,
        timeout: &mut impl TimeoutChecker,
    ) -> Result<(Stream, bool), CollectError> {
        let mut builder = StreamBuilder::new();
        let mut truncated = false;
        for branch in branches {
            truncated |= self.select(branch, &mut builder, max_prefix_expansions, timeout)?;
        }
        Ok((builder.build(), truncated))
    }

    /// The documents `branch` matches, as [`select`](Self::select) finds them.
    pub fn collect_docs(
        &self,
        branch: &Branch<'_>,
        docs: &mut BTreeSet<DocId>,
        max_prefix_expansions: usize,
        timeout: &mut impl TimeoutChecker,
    ) -> Result<bool, CollectError> {
        let (mut stream, truncated) =
            self.open(std::slice::from_ref(branch), max_prefix_expansions, timeout)?;
        docs.extend(std::iter::from_fn(|| stream.next()));
        Ok(truncated)
    }

    /// Keep one numeric value from an observation that actually matched this branch.
    /// A parent may match several observations or several disjuncts.
    pub fn collect_values(
        &self,
        branch: &Branch<'_>,
        values: &mut BTreeMap<DocId, f64>,
        max_prefix_expansions: usize,
        timeout: &mut impl TimeoutChecker,
    ) -> Result<bool, CollectError> {
        if !matches!(self.terminal_kind, TerminalKind::Numeric(_)) {
            return Err(CollectError::InvalidBranch);
        }
        let (mut stream, truncated) =
            self.open(std::slice::from_ref(branch), max_prefix_expansions, timeout)?;
        while let Some(doc) = stream.next() {
            values
                .entry(doc)
                .or_insert_with(|| stream.value().expect("a numeric terminal"));
        }
        Ok(truncated)
    }
}

/// Drop `pairs` observations of the path in `prefix` from the bounded-cardinality count, and the
/// path itself when none are left.
fn forget_paths(
    paths: &mut Option<BTreeMap<Vec<Vec<u8>>, usize>>,
    levels: usize,
    prefix: &[u8],
    pairs: usize,
) {
    let Some(paths) = paths else {
        return;
    };
    if pairs == 0 {
        return;
    }
    let mut rest = prefix;
    let path: Vec<_> = (0..levels)
        .map(|_| {
            let (tag, tail) = read_tag(rest).expect("encoded path");
            rest = tail;
            tag.into_owned()
        })
        .collect();
    let count = paths.get_mut(&path).expect("indexed path");
    *count -= pairs;
    if *count == 0 {
        paths.remove(&path);
    }
}

fn matches_tag(c: &Constraint<'_>, tag: &[u8]) -> bool {
    match c {
        Constraint::Any => true,
        Constraint::TagIn(set) => set.contains(tag),
        Constraint::TagNotIn(set) => !set.contains(tag),
        Constraint::TagPrefix(prefix) => tag.starts_with(prefix),
    }
}

/// Whether `key`, a prefix and for a tag terminal its final tag, satisfies the branch's routing
/// and tag terminal predicates. A numeric terminal range is applied to the key's postings.
fn matches_key(branch: &Branch<'_>, key: KeyView<'_>) -> bool {
    let mut rest = key.prefix;
    for c in &branch.routing {
        let (tag, suffix) = read_tag(rest).expect("encoded routing tag");
        if !matches_tag(c, &tag) {
            return false;
        }
        rest = suffix;
    }
    match &branch.terminal {
        TerminalFilter::Tag(c) => {
            matches_tag(c, &read_tag(key.suffix).expect("encoded final tag").0)
        }
        TerminalFilter::Numeric { .. } => true,
    }
}
