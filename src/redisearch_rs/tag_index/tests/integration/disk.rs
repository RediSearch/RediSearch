/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{num::NonZeroUsize, ptr::NonNull};

use tag_index::{IterMode, OnDiskMode, SuffixQuery, TagIndex};
use trie_rdb::{
    RdbError,
    test_utils::{MockRdbIO, Op},
};

use crate::util::as_tag;

type DiskIndex = TagIndex<OnDiskMode>;

fn dictionary() -> DiskIndex {
    DiskIndex::new(NonNull::dangling(), 0, true)
}

fn wire(entries: &[(&[u8], u64)]) -> Vec<Op> {
    let mut ops = vec![Op::U64(entries.len() as u64)];
    for &(framed_key, count) in entries {
        ops.extend([Op::Bytes(framed_key.to_vec()), Op::F64(0.0), Op::U64(count)]);
    }
    ops
}

fn load(ops: Vec<Op>, with_suffix: bool) -> Result<DiskIndex, RdbError> {
    DiskIndex::rdb_load(&mut MockRdbIO::from_ops(ops), with_suffix)
}

fn save(index: Option<&DiskIndex>) -> Vec<Op> {
    let mut io = MockRdbIO::default();
    DiskIndex::rdb_save(index, &mut io);
    io.ops
}

#[test]
fn last_decrement_removes_the_tag_and_its_suffixes() {
    let mut index = dictionary();
    index.commit_staged(&[as_tag(b"zoo")]);
    let initial_usage = index.mem_usage();
    let tag = as_tag(b"cat");
    let query = SuffixQuery::Suffix(as_tag(b"at"));
    assert_eq!(index.count_hint(b"cat"), 0);
    assert_eq!(index.commit_staged(&[tag]), 1);
    index.commit_staged(&[tag]);
    assert_eq!(index.count_hint(b"cat"), 2);
    assert!(index.mem_usage() > initial_usage);
    assert!(!index.decrement_count(tag, NonZeroUsize::MIN));
    assert_eq!(index.count_hint(b"cat"), 1);
    assert_eq!(index.suffix_expand(query, None).next(), Some(c"cat"));
    assert!(index.decrement_count(tag, NonZeroUsize::MIN));
    assert_eq!(index.n_tags(), 1);
    assert!(index.suffix_expand(query, None).next().is_none());
    assert_eq!(index.mem_usage(), initial_usage);
}

#[test]
fn removing_a_tag_preserves_other_suffix_members() {
    let mut index = dictionary();
    let eat = as_tag(b"eat");
    index.commit_staged(&[as_tag(b"beat"), eat, as_tag(b"heat")]);
    assert!(index.decrement_count(eat, NonZeroUsize::MIN));
    let remaining: Vec<_> = index
        .suffix_expand(SuffixQuery::Suffix(eat), None)
        .collect();
    assert_eq!(remaining, [c"beat", c"heat"]);
}

#[test]
fn restored_counts_and_suffixes_are_available_before_binding() {
    let ops = wire(&[(b"two words\0", 7)]);
    let mut index = load(ops.clone(), true).unwrap();
    assert_eq!(index.disk_binding(), None);
    assert!(index.mem_usage() > load(ops, false).unwrap().mem_usage());
    let query = SuffixQuery::Suffix(as_tag(b"words"));
    assert_eq!(index.suffix_expand(query, None).next(), Some(c"two words"));
    let mut it = index.value_iter_filtered(as_tag(b"two"), IterMode::Prefix);
    let (tag, count) = it.advance().unwrap();
    assert_eq!((tag.as_bytes(), count.get()), (b"two words".as_slice(), 7));
    assert!(it.advance().is_none());
    assert_eq!(index.count_hint(b"two words"), 7);
    let spec = NonNull::dangling();
    for field in [2, 3] {
        index.bind_disk(spec, field);
    }
    assert_eq!(index.disk_binding(), Some((spec, 3)));
}

#[test]
fn disk_dictionary_uses_existing_wire_fields() {
    let mut index = dictionary();
    assert_eq!(save(None), [Op::U64(0)]);
    assert_eq!(save(Some(&index)), [Op::U64(0)]);
    index.commit_staged(&[as_tag(b"\xff"), as_tag(b"")]);
    index.commit_staged(&[as_tag(b"\xff")]);
    assert_eq!(save(Some(&index)), wire(&[(b"\0", 1), (b"\xff\0", 2)]));
}

#[test]
fn oversized_disk_tags_count_as_postings_only() {
    let mut index = dictionary();
    let key = vec![b'x'; usize::from(u16::MAX) + 2];
    let oversized = as_tag(&key);
    assert_eq!(index.commit_staged(&[oversized]), 1);
    assert_eq!((index.n_tags(), index.count_hint(&key)), (0, 0));
    assert!(!index.decrement_count(oversized, NonZeroUsize::MIN));
}

#[test]
fn disk_dictionary_round_trips_the_longest_legacy_key() {
    let mut key = vec![b'x'; usize::from(u16::MAX)];
    key.push(0);
    let expected = wire(&[(&key, u64::from(u32::MAX))]);
    let mut index = load(expected.clone(), false).unwrap();
    assert_eq!(save(Some(&index)), expected);
    let tag = as_tag(key.strip_suffix(&[0]).unwrap());
    assert!(index.decrement_count(tag, NonZeroUsize::new(u32::MAX as usize).unwrap()));
}

#[test]
fn disk_dictionary_rejects_interior_nul_keys() {
    let result = load(wire(&[(b"a\0b\0", 1)]), true);
    assert_eq!(result.err(), Some(RdbError::InvalidEntry));
}

#[test]
fn disk_dictionary_rejects_malformed_entries_and_failed_reads() {
    let mut oversized = vec![b'x'; usize::from(u16::MAX) + 1];
    oversized.push(0);
    let error = |key: &[u8], count| load(wire(&[(key, count)]), true).err();
    assert_eq!(error(b"tag", 1), Some(RdbError::MissingTrailingNul));
    assert_eq!(error(b"tag\0", 0), Some(RdbError::InvalidEntry));
    assert_eq!(error(&oversized, 1), Some(RdbError::InvalidEntry));
    let mut io = MockRdbIO::from_ops(wire(&[(b"tag\0", 1), (b"other\0", 2)])).fail_after(6);
    assert_eq!(DiskIndex::rdb_load(&mut io, true).err(), Some(RdbError::Io));
}

// Proptest's random source is not supported by the Miri configuration.
#[cfg(not(miri))]
proptest::proptest! {
    #[test]
    fn disk_counts_round_trip_in_lexicographical_order(
        entries in proptest::collection::btree_map(
            proptest::collection::vec(1u8..=16, 0..12), 1usize..=5, 0..24),
        last_byte in 1u8..=16,
    ) {
        let mut index = dictionary();
        for (key, &count) in &entries {
            for _ in 0..count {
                index.commit_staged(&[as_tag(key)]);
            }
        }
        let loaded = load(save(Some(&index)), true).unwrap();
        let suffix = [last_byte];
        let query = SuffixQuery::Suffix(as_tag(&suffix));
        proptest::prop_assert_eq!(loaded.suffix_expand(query, None).collect::<Vec<_>>(), index.suffix_expand(query, None).collect::<Vec<_>>());
        proptest::prop_assert_eq!(loaded.n_tags(), entries.len());
        let mut iter = loaded.value_iter();
        for (key, count) in entries {
            let (tag, actual) = iter.advance().unwrap();
            proptest::prop_assert_eq!((tag.as_bytes(), actual.get()), (key.as_slice(), count));
        }
        proptest::prop_assert!(iter.advance().is_none());
    }
}
