/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use ahash::RandomState;
use hashbrown::HashTable;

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
/// dropping it would only save the value's bytes, while a value that comes back reuses its
/// own ordinal, which no other value ever holds. A query for it finds no record either way.
#[derive(Debug)]
pub struct Dictionary {
    /// The bytes of every value, in the order of their ordinals: one allocation, where a
    /// box per value would cost a pointer and an allocation each.
    bytes: Vec<u8>,
    /// Where the value of each ordinal ends in `bytes`, at the position of the ordinal less
    /// one: ordinals are handed out in order, so this holds one end per ordinal issued.
    ends: Vec<usize>,
    /// The ordinals, keyed by the hash of their value.
    by_value: HashTable<u32>,
    hasher: RandomState,
    /// The records of each value, at the position of its ordinal less one.
    records: Vec<u64>,
    /// The values with at least one record.
    live: usize,
    /// The largest ordinal the dictionary hands out: [`u32::MAX`], lowered by tests.
    max_ordinal: u32,
}

impl Default for Dictionary {
    fn default() -> Self {
        Self {
            bytes: Vec::new(),
            ends: Vec::new(),
            by_value: HashTable::new(),
            hasher: RandomState::new(),
            records: Vec::new(),
            live: 0,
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
    pub const fn len(&self) -> usize {
        self.ends.len()
    }

    /// How many ordinals have been handed out. The next one is this plus one.
    const fn issued(&self) -> u32 {
        // `ends` holds one end per ordinal, and ordinals are `u32`s.
        self.ends.len() as u32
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
    pub const fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// The ordinal of `value`, if it has been interned.
    pub fn get(&self, value: &[u8]) -> Option<u32> {
        let hash = self.hasher.hash_one(value);
        self.by_value
            .find(hash, |&ordinal| {
                value_of(&self.bytes, &self.ends, ordinal) == value
            })
            .copied()
    }

    /// The ordinal the next new value gets, past [`u32::MAX`] once none is left.
    pub fn next_ordinal(&self) -> u64 {
        u64::from(self.issued()) + 1
    }

    /// Whether `n` more values can be interned before the ordinals run out.
    pub fn has_room_for(&self, n: usize) -> bool {
        u64::from(self.issued()).saturating_add(n as u64) <= u64::from(self.max_ordinal)
    }

    /// The ordinal of `value`, interning it under the next ordinal if it is new. `None`
    /// once every ordinal has been handed out.
    pub fn intern(&mut self, value: &[u8]) -> Option<u32> {
        if let Some(ordinal) = self.get(value) {
            return Some(ordinal);
        }
        if !self.has_room_for(1) {
            return None;
        }
        Some(self.insert_new(value))
    }

    /// Intern `value`, which must not be interned yet, under the next ordinal, and return
    /// it.
    ///
    /// # Panics
    ///
    /// When no ordinal is left; see [`Dictionary::has_room_for`].
    pub fn insert_new(&mut self, value: &[u8]) -> u32 {
        assert!(self.has_room_for(1), "no ordinal is left");
        debug_assert!(self.get(value).is_none(), "the value is interned already");
        let Self {
            bytes,
            ends,
            by_value,
            hasher,
            ..
        } = self;
        let hash = hasher.hash_one(value);
        bytes.extend_from_slice(value);
        ends.push(bytes.len());
        let ordinal = ends.len() as u32;
        by_value.insert_unique(hash, ordinal, |&o| {
            hasher.hash_one(value_of(bytes, ends, o))
        });
        self.records.push(0);
        ordinal
    }

    /// Heap and inline bytes the dictionary uses, approximately.
    pub fn memory_usage(&self) -> usize {
        // A table slot is the ordinal and one control byte.
        let slot = std::mem::size_of::<u32>() + 1;
        std::mem::size_of::<Self>()
            + self.bytes.capacity()
            + self.ends.capacity() * std::mem::size_of::<usize>()
            + self.by_value.capacity() * slot
            + self.records.capacity() * std::mem::size_of::<u64>()
    }
}

/// The value of `ordinal`, one [`Dictionary`] handed out, in the dictionary's `bytes` and
/// `ends`.
fn value_of<'a>(bytes: &'a [u8], ends: &[usize], ordinal: u32) -> &'a [u8] {
    let i = ordinal as usize - 1;
    let start = if i == 0 { 0 } else { ends[i - 1] };
    &bytes[start..ends[i]]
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
    fn values_stored_side_by_side_stay_apart() {
        let mut dictionary = Dictionary::default();
        for value in [&b"a"[..], b"", b"b", b"ab", b"ba"] {
            dictionary.intern(value);
        }
        assert_eq!(dictionary.get(b"ab"), Some(4));
        assert_eq!(dictionary.get(b"ba"), Some(5));
        assert_eq!(dictionary.get(b""), Some(2));
        assert_eq!(dictionary.get(b"aba"), None);
        assert_eq!(dictionary.get(b"bab"), None);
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
    fn room_counts_every_ordinal_up_to_the_last_u32() {
        let mut dictionary = Dictionary::default();
        dictionary.intern(b"a");
        dictionary.intern(b"b");
        let left = usize::try_from(u32::MAX - 2).unwrap();
        assert!(dictionary.has_room_for(left));
        assert!(!dictionary.has_room_for(left + 1));
    }
}
