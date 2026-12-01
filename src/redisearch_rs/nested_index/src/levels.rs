/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The dictionaries of a NESTED field: one per tag level, interning each value of the
//! level to an ordinal, and the table of routing paths the field holds records under.
//!
//! Ordinals start at `1`, as [`TupleKey`](numeric_range_tree::TupleKey) requires of a used
//! level, are handed out in increasing order and are never reused. A suspended reader
//! filters records by the ordinals its query resolved; reusing the ordinal of a value that
//! emptied for a new value would make that reader return the new value's records.

use std::collections::BTreeMap;
use std::ops::Bound;

use inverted_index::LevelMatch;
use numeric_range_tree::TupleKey;

use crate::Constraint;

/// The ordinals of one tag level.
#[derive(Debug)]
pub(crate) struct LevelDictionary {
    /// Value to ordinal, in byte order, so a prefix is one range.
    by_value: BTreeMap<Box<[u8]>, u32>,
    /// Indexed by `ordinal - 1`: the value while records use it, `None` after.
    values: Vec<Option<Box<[u8]>>>,
    /// Indexed by `ordinal - 1`: how many records use it.
    records: Vec<u32>,
    /// The largest ordinal the dictionary hands out: [`u32::MAX`], lowered by tests.
    max_ordinal: u32,
}

impl Default for LevelDictionary {
    fn default() -> Self {
        Self {
            by_value: BTreeMap::new(),
            values: Vec::new(),
            records: Vec::new(),
            max_ordinal: u32::MAX,
        }
    }
}

impl LevelDictionary {
    /// The number of values records use.
    pub(crate) fn len(&self) -> usize {
        self.by_value.len()
    }

    /// The ordinal of `value`, if records use it.
    pub(crate) fn get(&self, value: &[u8]) -> Option<u32> {
        self.by_value.get(value).copied()
    }

    /// Whether `n` more values can be interned before the ordinals run out.
    pub(crate) const fn has_room_for(&self, n: usize) -> bool {
        self.values.len().saturating_add(n) <= self.max_ordinal as usize
    }

    /// A dictionary that hands out ordinals up to `max` only, to reach exhaustion in tests.
    #[cfg(test)]
    pub(crate) fn with_max_ordinal(max: u32) -> Self {
        Self {
            max_ordinal: max,
            ..Self::default()
        }
    }

    /// The ordinal of `value`, interning it if it is new. `None` once every ordinal has been
    /// handed out.
    pub(crate) fn intern(&mut self, value: &[u8]) -> Option<u32> {
        if let Some(&ordinal) = self.by_value.get(value) {
            return Some(ordinal);
        }
        if !self.has_room_for(1) {
            return None;
        }
        let ordinal = u32::try_from(self.values.len() + 1).ok()?;
        let value: Box<[u8]> = value.into();
        self.values.push(Some(value.clone()));
        self.records.push(0);
        self.by_value.insert(value, ordinal);
        Some(ordinal)
    }

    /// Count `n` more records using `ordinal`.
    pub(crate) fn add_records(&mut self, ordinal: u32, n: u32) {
        self.records[ordinal as usize - 1] += n;
    }

    /// Count `n` fewer records using `ordinal`, forgetting its value once none does.
    pub(crate) fn remove_records(&mut self, ordinal: u32, n: u32) {
        let slot = ordinal as usize - 1;
        let count = &mut self.records[slot];
        debug_assert!(
            *count >= n,
            "ordinal {ordinal} has {count} records, not {n}"
        );
        *count = count.saturating_sub(n);
        if *count == 0
            && let Some(value) = self.values[slot].take()
        {
            self.by_value.remove(&value);
        }
    }

    /// Forget every record count, before a full recount.
    pub(crate) fn reset_records(&mut self) {
        self.records.iter_mut().for_each(|c| *c = 0);
    }

    /// Forget the values no record uses.
    pub(crate) fn drop_unused(&mut self) {
        for slot in 0..self.values.len() {
            if self.records[slot] == 0
                && let Some(value) = self.values[slot].take()
            {
                self.by_value.remove(&value);
            }
        }
    }

    /// What `constraint` allows on this level, as ordinals, and whether a prefix had to be
    /// cut at `max_expansions` values.
    pub(crate) fn resolve(
        &self,
        constraint: &Constraint<'_>,
        max_expansions: usize,
    ) -> (LevelMatch, bool) {
        let set =
            |values: &[&[u8]]| -> Vec<u32> { values.iter().filter_map(|v| self.get(v)).collect() };
        match constraint {
            Constraint::Any => (LevelMatch::Any, false),
            Constraint::TagIn(values) => (LevelMatch::set(set(values.values()), false), false),
            Constraint::TagNotIn(values) => {
                // Every value but those: a set of ordinals, so that it expands into key ranges.
                let excluded = set(values.values());
                let kept = self
                    .by_value
                    .values()
                    .copied()
                    .filter(|o| !excluded.contains(o));
                (LevelMatch::set(kept, false), false)
            }
            Constraint::TagPrefix(prefix) => {
                let mut matched = self
                    .by_value
                    .range::<[u8], _>((Bound::Included(*prefix), Bound::Unbounded))
                    .take_while(|(value, _)| value.starts_with(prefix))
                    .map(|(_, &ordinal)| ordinal);
                let kept: Vec<u32> = matched.by_ref().take(max_expansions).collect();
                let cut = matched.next().is_some();
                (LevelMatch::set(kept, false), cut)
            }
        }
    }

    /// Heap and inline bytes the dictionary uses, approximately.
    pub(crate) fn memory_usage(&self) -> usize {
        let value_bytes: usize = self.by_value.keys().map(|v| v.len()).sum();
        let entry = std::mem::size_of::<Box<[u8]>>() + std::mem::size_of::<u32>();
        2 * value_bytes
            + self.by_value.len() * entry
            + self.values.capacity() * std::mem::size_of::<Option<Box<[u8]>>>()
            + self.records.capacity() * std::mem::size_of::<u32>()
    }
}

/// The routing ordinals of a key, the terminal level zeroed: the key of [`PathTable`].
pub(crate) type RoutingPath = [u32; TupleKey::LEVELS];

/// The routing paths a NESTED field holds records under, with their record counts, in key
/// order, so the children of a parent path are one range.
#[derive(Debug, Default)]
pub(crate) struct PathTable(BTreeMap<RoutingPath, u32>);

impl PathTable {
    /// The number of paths.
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// Count `n` more records under `path`.
    pub(crate) fn add_records(&mut self, path: RoutingPath, n: u32) {
        *self.0.entry(path).or_default() += n;
    }

    /// Count `n` fewer records under `path`, dropping it once it holds none.
    pub(crate) fn remove_records(&mut self, path: RoutingPath, n: u32) {
        if let Some(count) = self.0.get_mut(&path) {
            debug_assert!(*count >= n, "path {path:?} holds {count} records, not {n}");
            *count = count.saturating_sub(n);
            if *count == 0 {
                self.0.remove(&path);
            }
        }
    }

    /// Forget every path, before a full recount.
    pub(crate) fn clear(&mut self) {
        self.0.clear();
    }

    /// The distinct ordinals on level `parent.len()` among the paths starting with
    /// `parent`, at most `limit` of them, found by seeking from one to the next.
    pub(crate) fn children(&self, parent: &[u32], limit: usize) -> Vec<u32> {
        let level = parent.len();
        let mut lower = [0; TupleKey::LEVELS];
        lower[..level].copy_from_slice(parent);
        let mut out = Vec::new();
        while out.len() < limit {
            let Some((path, _)) = self.0.range(lower..).next() else {
                break;
            };
            if path[..level] != *parent {
                break;
            }
            let child = path[level];
            out.push(child);
            let Some(next) = child.checked_add(1) else {
                break;
            };
            lower[level] = next;
            lower[level + 1..].iter_mut().for_each(|o| *o = 0);
        }
        out
    }

    /// Heap and inline bytes the table uses, approximately.
    pub(crate) fn memory_usage(&self) -> usize {
        // A B-tree node is about two thirds full on average.
        self.0.len() * (std::mem::size_of::<RoutingPath>() + std::mem::size_of::<u32>()) * 3 / 2
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TagSet;

    fn dict(values: &[&str]) -> LevelDictionary {
        let mut d = LevelDictionary::default();
        for v in values {
            let o = d.intern(v.as_bytes()).unwrap();
            d.add_records(o, 1);
        }
        d
    }

    #[test]
    fn ordinals_start_at_one_and_are_never_reused() {
        let mut d = dict(&["red", "blue"]);
        assert_eq!(d.get(b"red"), Some(1));
        assert_eq!(d.get(b"blue"), Some(2));
        d.remove_records(1, 1);
        assert_eq!(d.get(b"red"), None);
        assert_eq!(d.len(), 1);
        assert_eq!(d.intern(b"red"), Some(3));
    }

    #[test]
    fn a_full_dictionary_hands_out_no_more_ordinals() {
        let mut d = LevelDictionary::with_max_ordinal(2);
        assert_eq!(d.intern(b"a"), Some(1));
        assert!(d.has_room_for(1));
        assert_eq!(d.intern(b"b"), Some(2));
        assert!(!d.has_room_for(1));
        assert_eq!(d.intern(b"c"), None);
        // A known value still resolves.
        assert_eq!(d.intern(b"a"), Some(1));
    }

    #[test]
    fn constraints_resolve_to_ordinal_sets() {
        let d = dict(&["red", "rose", "ruby", "blue", "re"]);
        let set = |v: &[&'static str]| TagSet::new(v.iter().map(|s| s.as_bytes()));
        assert_eq!(d.resolve(&Constraint::Any, 9).0, LevelMatch::Any);
        assert_eq!(
            d.resolve(&Constraint::TagIn(set(&["ruby", "nope", "red"])), 9)
                .0,
            LevelMatch::set([1, 3], false)
        );
        assert_eq!(
            d.resolve(&Constraint::TagNotIn(set(&["blue"])), 9).0,
            LevelMatch::set([1, 2, 3, 5], false)
        );
        assert_eq!(
            d.resolve(&Constraint::TagPrefix(b"r"), 9),
            (LevelMatch::set([1, 2, 3, 5], false), false)
        );
        // `re` and `red`, the first two in byte order; the cut is reported.
        assert_eq!(
            d.resolve(&Constraint::TagPrefix(b"re"), 2),
            (LevelMatch::set([5, 1], false), false)
        );
        assert_eq!(
            d.resolve(&Constraint::TagPrefix(b"r"), 2),
            (LevelMatch::set([5, 1], false), true)
        );
    }

    #[test]
    fn children_are_distinct_and_bounded() {
        let mut t = PathTable::default();
        for p in [
            [1, 1, 0, 0],
            [1, 2, 0, 0],
            [1, 2, 5, 0],
            [2, 1, 0, 0],
            [3, 9, 9, 0],
        ] {
            t.add_records(p, 1);
        }
        assert_eq!(t.children(&[], 10), vec![1, 2, 3]);
        assert_eq!(t.children(&[1], 10), vec![1, 2]);
        assert_eq!(t.children(&[1, 2], 10), vec![0, 5]);
        assert_eq!(t.children(&[], 2), vec![1, 2]);
        t.remove_records([2, 1, 0, 0], 1);
        assert_eq!(t.children(&[], 10), vec![1, 3]);
        assert_eq!(t.len(), 4);
    }
}
