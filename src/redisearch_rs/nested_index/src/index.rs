/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Bound, RangeBounds};

use crate::{CollectError, Constraint, MAX_LEVELS, SchemaError, TagLevel};
use numeric_range_tree::NumericIndex;
use ordered_tuple_index::{Kind, TupleIndex, Value, read_numeric, read_tag};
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
    /// New or retired distinct (tuple, document) pairs.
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
    // Counts distinct live pairs per complete tag path for FT.INFO and MAXCARD.
    paths: BTreeMap<Vec<Vec<u8>>, usize>,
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
            levels,
            terminal_kind,
            paths: BTreeMap::new(),
        })
    }

    pub const fn num_routing_levels(&self) -> usize {
        self.levels.len()
    }
    pub fn num_paths(&self) -> usize {
        self.paths.len()
    }
    pub const fn terminal_kind(&self) -> TerminalKind {
        self.terminal_kind
    }
    pub fn num_records(&self) -> usize {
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
                for (path, _) in self.paths.range(parent.clone()..) {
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
                let count = self
                    .paths
                    .entry(e.path.iter().map(|tag| tag.to_vec()).collect())
                    .or_default();
                delta.new_terminals += usize::from(*count == 0);
                *count += 1;
                delta.records += 1;
                delta.size_delta += bytes as i64;
            }
        }
        Ok(delta)
    }

    /// Reclaim every pair for a retired document. IDs are not reused by RediSearch.
    pub fn remove_document(&mut self, doc: DocId) -> IndexDelta {
        let mut delta = IndexDelta::default();
        self.tuples.remove_document(doc, |key| {
            let mut rest = key;
            let path: Vec<_> = (0..self.levels.len())
                .map(|_| {
                    let (tag, tail) = read_tag(rest).expect("encoded path");
                    rest = tail;
                    tag.into_owned()
                })
                .collect();
            let count = self.paths.get_mut(&path).expect("indexed path");
            *count -= 1;
            if *count == 0 {
                self.paths.remove(&path);
            }
            delta.records -= 1;
            delta.size_delta -= key.len() as i64;
        });
        delta
    }

    /// Seek past constrained leading components, checking the remaining predicates on
    /// each tuple in that interval. Terminal prefix expansions count distinct tuples.
    pub fn collect_docs(
        &self,
        branch: &Branch<'_>,
        docs: &mut BTreeSet<DocId>,
        max_prefix_expansions: usize,
        timeout: &mut impl TimeoutChecker,
    ) -> Result<bool, CollectError> {
        let valid_terminal = match (&branch.terminal, self.terminal_kind) {
            (TerminalFilter::Tag(_), TerminalKind::Tag) => true,
            (TerminalFilter::Numeric { start, end }, TerminalKind::Numeric(_)) => ![start, end]
                .into_iter()
                .any(|b| matches!(b, Bound::Included(n) | Bound::Excluded(n) if n.is_nan())),
            _ => false,
        };
        if branch.routing.len() != self.levels.len() || !valid_terminal {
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
        let mut lower = Bound::Unbounded;
        let mut upper = Bound::Unbounded;
        if prefix.len() == self.levels.len() {
            match &branch.terminal {
                TerminalFilter::Numeric { start, end } => {
                    lower = start.map(Value::Numeric);
                    upper = end.map(Value::Numeric);
                }
                TerminalFilter::Tag(Constraint::TagIn(set)) if set.values().len() == 1 => {
                    prefix.push(Value::Tag(set.values()[0]));
                }
                _ => {}
            }
        }
        let terminal_prefix = matches!(
            branch.terminal,
            TerminalFilter::Tag(Constraint::TagPrefix(_))
        );
        let mut remaining = max_prefix_expansions;
        let mut previous_key = None;
        let complete = prefix.len() > self.levels.len()
            || (prefix.len() == self.levels.len()
                && matches!(branch.terminal, TerminalFilter::Numeric { .. }));
        for (key, doc) in self
            .tuples
            .records(&prefix, lower, upper)
            .map_err(|_| CollectError::InvalidBranch)?
        {
            if matches!(timeout.check_timeout(), TimeoutCheckResult::TimedOut) {
                return Err(CollectError::TimedOut);
            }
            if !complete && !matches_row(branch, key) {
                continue;
            }
            if terminal_prefix && previous_key != Some(key) {
                if remaining == 0 {
                    return Ok(true);
                }
                previous_key = Some(key);
                remaining -= 1;
            }
            docs.insert(doc);
        }
        Ok(false)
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

fn matches_row(branch: &Branch<'_>, mut key: &[u8]) -> bool {
    for c in &branch.routing {
        let (tag, suffix) = read_tag(key).expect("encoded routing tag");
        if !matches_tag(c, &tag) {
            return false;
        }
        key = suffix;
    }
    match &branch.terminal {
        TerminalFilter::Tag(c) => matches_tag(c, &read_tag(key).expect("encoded final tag").0),
        TerminalFilter::Numeric { start, end } => {
            (*start, *end).contains(&read_numeric(key).expect("encoded final number"))
        }
    }
}
