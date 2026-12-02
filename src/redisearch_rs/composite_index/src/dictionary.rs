/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::BTreeMap;

/// The ordinals of one TAG attribute: each value its records use, mapped to the number its
/// key slot holds.
///
/// Ordinals start at `1`, are handed out in increasing order and are never reused, even for
/// a value no record uses any more. A reader suspended between two lock acquisitions
/// filters records by the ordinals its query resolved; handing a value's ordinal to another
/// value would make that reader return the other value's records.
///
/// The dictionary also counts the records each value has, so that garbage collection can
/// tell a value no record uses any more. Such a value keeps its entry, and so its ordinal:
/// dropping the mapping would need a way from an ordinal back to its value, and would only
/// save the value's bytes, while a value that comes back reuses its own ordinal, which no
/// other value ever holds. A query for it finds no record either way.
#[derive(Debug)]
pub struct Dictionary {
    /// Value to ordinal, in byte order, so that the values with a given prefix are one range.
    by_value: BTreeMap<Box<[u8]>, u32>,
    /// The records of each value, at the position of its ordinal less one: ordinals are
    /// handed out in order, so this holds one count per ordinal issued.
    records: Vec<u64>,
    /// The values with at least one record.
    live: usize,
    /// How many ordinals have been handed out. The next one is `issued + 1`.
    issued: u32,
    /// The largest ordinal the dictionary hands out: [`u32::MAX`], lowered by tests.
    max_ordinal: u32,
}

impl Default for Dictionary {
    fn default() -> Self {
        Self {
            by_value: BTreeMap::new(),
            records: Vec::new(),
            live: 0,
            issued: 0,
            max_ordinal: u32::MAX,
        }
    }
}

impl Dictionary {
    /// A dictionary that hands out ordinals up to `max` only, to reach exhaustion without
    /// interning billions of values.
    #[cfg(any(test, feature = "unittest"))]
    pub fn with_max_ordinal(max: u32) -> Self {
        Self {
            max_ordinal: max,
            ..Self::default()
        }
    }

    /// The number of distinct values interned.
    pub fn len(&self) -> usize {
        self.by_value.len()
    }

    /// The number of values with at least one record.
    pub const fn live_values(&self) -> usize {
        self.live
    }

    /// The number of records of `value`, `0` for one that was never interned.
    pub fn records_of(&self, value: &[u8]) -> u64 {
        self.get(value)
            .map_or(0, |ordinal| self.records[ordinal as usize - 1])
    }

    /// Count `n` more records for the value of `ordinal`.
    ///
    /// # Panics
    ///
    /// When `ordinal` was not handed out by this dictionary.
    pub fn add_records(&mut self, ordinal: u32, n: u64) {
        let count = &mut self.records[ordinal as usize - 1];
        if *count == 0 && n > 0 {
            self.live += 1;
        }
        *count += n;
    }

    /// Count `n` fewer records for the value of `ordinal`, as garbage collection removed
    /// them. A count never goes below zero: removing more than the dictionary counted
    /// leaves the value without records rather than failing a collection.
    ///
    /// Does nothing for an ordinal this dictionary did not hand out, which a delta from
    /// another incarnation of the field could carry.
    pub fn remove_records(&mut self, ordinal: u32, n: u64) {
        let Some(count) = (ordinal as usize)
            .checked_sub(1)
            .and_then(|i| self.records.get_mut(i))
        else {
            return;
        };
        if *count == 0 {
            return;
        }
        *count = count.saturating_sub(n);
        if *count == 0 {
            self.live -= 1;
        }
    }

    /// Whether no value has been interned.
    pub fn is_empty(&self) -> bool {
        self.by_value.is_empty()
    }

    /// The ordinal of `value`, if it has been interned.
    pub fn get(&self, value: &[u8]) -> Option<u32> {
        self.by_value.get(value).copied()
    }

    /// Whether `n` more values can be interned before the ordinals run out.
    pub fn has_room_for(&self, n: usize) -> bool {
        u64::from(self.issued).saturating_add(n as u64) <= u64::from(self.max_ordinal)
    }

    /// The ordinal of `value`, interning it under the next ordinal if it is new. `None`
    /// once every ordinal has been handed out.
    pub fn intern(&mut self, value: &[u8]) -> Option<u32> {
        if let Some(&ordinal) = self.by_value.get(value) {
            return Some(ordinal);
        }
        if !self.has_room_for(1) {
            return None;
        }
        self.issued += 1;
        self.records.push(0);
        self.by_value.insert(value.into(), self.issued);
        Some(self.issued)
    }

    /// Heap and inline bytes the dictionary uses, approximately.
    pub fn memory_usage(&self) -> usize {
        let value_bytes: usize = self.by_value.keys().map(|v| v.len()).sum();
        let entry = std::mem::size_of::<Box<[u8]>>() + std::mem::size_of::<u32>();
        std::mem::size_of::<Self>()
            + value_bytes
            + self.by_value.len() * entry
            + self.records.capacity() * std::mem::size_of::<u64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinals_start_at_one_and_follow_first_use() {
        let mut dictionary = Dictionary::default();
        assert_eq!(dictionary.intern(b"b"), Some(1));
        assert_eq!(dictionary.intern(b"a"), Some(2));
        assert_eq!(
            dictionary.intern(b"b"),
            Some(1),
            "a known value keeps its ordinal"
        );
        assert_eq!(dictionary.get(b"a"), Some(2));
        assert_eq!(dictionary.get(b"c"), None);
        assert_eq!(dictionary.len(), 2);
    }

    #[test]
    fn the_empty_value_is_a_value() {
        let mut dictionary = Dictionary::default();
        assert_eq!(dictionary.intern(b""), Some(1));
        assert_eq!(dictionary.get(b""), Some(1));
    }

    #[test]
    fn no_ordinal_is_handed_out_past_the_maximum() {
        let mut dictionary = Dictionary::with_max_ordinal(2);
        assert!(dictionary.has_room_for(2));
        assert!(!dictionary.has_room_for(3));
        assert_eq!(dictionary.intern(b"a"), Some(1));
        assert_eq!(dictionary.intern(b"b"), Some(2));
        assert!(dictionary.has_room_for(0));
        assert!(!dictionary.has_room_for(1));
        assert_eq!(dictionary.intern(b"c"), None);
        // A known value needs no ordinal.
        assert_eq!(dictionary.intern(b"a"), Some(1));
    }

    #[test]
    fn a_value_without_records_keeps_its_ordinal() {
        let mut dictionary = Dictionary::default();
        let a = dictionary.intern(b"a").unwrap();
        let b = dictionary.intern(b"b").unwrap();
        assert_eq!(dictionary.live_values(), 0, "interning counts no record");
        dictionary.add_records(a, 2);
        dictionary.add_records(b, 1);
        assert_eq!(dictionary.live_values(), 2);
        assert_eq!(dictionary.records_of(b"a"), 2);

        dictionary.remove_records(a, 1);
        assert_eq!(dictionary.live_values(), 2);
        dictionary.remove_records(a, 1);
        dictionary.remove_records(a, 5);
        assert_eq!(dictionary.live_values(), 1, "a count stops at zero");
        assert_eq!(dictionary.records_of(b"a"), 0);
        assert_eq!(
            dictionary.get(b"a"),
            Some(a),
            "the ordinal stays with the value"
        );
        assert_eq!(dictionary.len(), 2);

        // The ordinal is never handed to another value, and the value gets it back.
        assert_eq!(dictionary.intern(b"c"), Some(3));
        assert_eq!(dictionary.intern(b"a"), Some(a));
        dictionary.add_records(a, 1);
        assert_eq!(dictionary.live_values(), 2);
        // An ordinal that was never issued is ignored.
        dictionary.remove_records(99, 1);
        dictionary.remove_records(0, 1);
        assert_eq!(dictionary.live_values(), 2);
    }

    #[test]
    fn the_last_u32_ordinal_is_usable() {
        let mut dictionary = Dictionary::default();
        dictionary.issued = u32::MAX - 1;
        assert_eq!(dictionary.intern(b"last"), Some(u32::MAX));
        assert_eq!(dictionary.intern(b"more"), None);
    }
}
