/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

mod iter;

use std::{ffi::c_void, ptr::NonNull};
use trie_rs::TrieMap;

/// Forwards to `insta::assert_debug_snapshot!`,
/// but is disabled in Miri, as snapshot testing
/// involves file I/O, which is not supported in Miri.
macro_rules! assert_debug_snapshot {
    ($($arg:tt)*) => {
        #[cfg(not(miri))]
        insta::assert_debug_snapshot!($($arg)*);
    };
}

#[test]
fn test_counters_on_empty_tries() {
    let trie = TrieMap::<u64>::new();
    assert_eq!(trie.n_nodes(), 0);
    assert_eq!(trie.n_unique_keys(), 0);
}

#[test]
fn test_trie_child_additions() {
    // A minimal case identified by `arbitrary` that used to cause
    // an invalid reference to uninitialized data (UB!).
    let mut trie = TrieMap::new();
    trie.insert(b"notcxw", 0);
    assert_debug_snapshot!(trie, @r#""notcxw" (0)"#);
    trie.insert(b"ul", 1);
    assert_debug_snapshot!(trie, @r#"
    "" (-)
      ↳n–––"notcxw" (0)
      ↳u–––"ul" (1)
    "#);
    trie.insert(b"vsvaah", 2);
    assert_debug_snapshot!(trie, @r#"
    "" (-)
      ↳n–––"notcxw" (0)
      ↳u–––"ul" (1)
      ↳v–––"vsvaah" (2)
    "#);
    trie.insert(b"kunjrn", 3);
    assert_debug_snapshot!(trie, @r#"
    "" (-)
      ↳k–––"kunjrn" (3)
      ↳n–––"notcxw" (0)
      ↳u–––"ul" (1)
      ↳v–––"vsvaah" (2)
    "#);
}

#[derive(Clone, Copy)]
enum LongKeyOperation {
    Iterate,
    Clone,
    Remove,
}

fn assert_long_key_operations(length: usize, prefill: Option<&[u8]>, operation: LongKeyOperation) {
    let mut trie = TrieMap::new();
    if let Some(key) = prefill {
        trie.insert(key, 0);
    }
    let key = vec![b'a'; length];
    let mut neighbour = key.clone();
    neighbour[length / 2] = b'b';
    let prefix = &key[..length / 2];
    assert_eq!(trie.insert(&key, 1), None);
    assert_eq!(trie.insert(&neighbour, 2), None);
    assert_eq!(trie.insert(prefix, 3), None);
    assert_eq!(trie.find(&key), Some(&1));
    assert_eq!(trie.find(&neighbour), Some(&2));
    assert_eq!(trie.find(prefix), Some(&3));
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());
    match operation {
        LongKeyOperation::Remove => {
            assert_eq!(trie.remove(prefix), Some(3));
            assert_eq!(trie.remove(&neighbour), Some(2));
            assert_eq!(trie.find(&key), Some(&1));
            assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());
            assert_eq!(trie.remove(&key), Some(1));
            if let Some(key) = prefill {
                assert_eq!(trie.remove(key), Some(0));
            }
            assert_eq!(trie.n_unique_keys(), 0);
            assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());
        }
        LongKeyOperation::Iterate | LongKeyOperation::Clone => {
            let trie = match operation {
                LongKeyOperation::Clone => trie.clone(),
                _ => trie,
            };
            let mut expected = vec![
                (key.clone(), 1),
                (neighbour.clone(), 2),
                (prefix.to_vec(), 3),
            ];
            if let Some(key) = prefill {
                expected.push((key.to_vec(), 0));
            }
            expected.sort();
            assert_eq!(
                trie.iter().map(|(k, v)| (k, *v)).collect::<Vec<_>>(),
                expected
            );
        }
    }
}

macro_rules! long_key_tests {
    ($module:ident, $length:expr) => {
        mod $module {
            use super::{LongKeyOperation, assert_long_key_operations};

            macro_rules! prefill_tests {
                ($name:ident, $prefill:expr) => {
                    mod $name {
                        use super::*;
                        #[test]
                        fn iteration() {
                            assert_long_key_operations(
                                $length,
                                $prefill,
                                LongKeyOperation::Iterate,
                            );
                        }
                        #[test]
                        fn cloning() {
                            assert_long_key_operations($length, $prefill, LongKeyOperation::Clone);
                        }
                        #[test]
                        fn removal() {
                            assert_long_key_operations($length, $prefill, LongKeyOperation::Remove);
                        }
                    }
                };
            }
            prefill_tests!(empty_trie, None);
            prefill_tests!(unrelated_prefix, Some(b"unrelated"));
            prefill_tests!(shared_prefix, Some(b"aab"));
        }
    };
}

long_key_tests!(long_keys_at_label_limit, u16::MAX as usize);
long_key_tests!(long_keys_past_label_limit, u16::MAX as usize + 1);
long_key_tests!(long_keys_observed_gc_length, 65541);
long_key_tests!(long_keys_multiple_chunks, 2 * u16::MAX as usize + 1);

#[test]
fn long_key_equality_ignores_insertion_history() {
    let key = vec![b'a'; u16::MAX as usize + 1];
    let mut direct = TrieMap::new();
    direct.insert(&key, 1);
    let mut split = TrieMap::new();
    split.insert(b"a", 0);
    split.insert(&key, 1);
    assert_eq!(split.remove(b"a"), Some(0));
    assert_eq!(direct, split);
    assert_eq!(split, direct);
    split.insert(&key, 2);
    assert_ne!(direct, split);
}

#[test]
fn equality_compares_keys_values_and_cardinality() {
    let mut left = TrieMap::new();
    let mut right = TrieMap::new();
    assert_eq!(left, right);
    left.insert(b"a", 1);
    assert_ne!(left, right);
    right.insert(b"b", 1);
    assert_ne!(left, right);
    right.remove(b"b");
    right.insert(b"a", 2);
    assert_ne!(left, right);
    right.insert(b"a", 1);
    assert_eq!(left, right);
}

fn nonuniform_long_key() -> Vec<u8> {
    let pattern: Vec<u8> = (0..251).collect();
    let length = 2 * u16::MAX as usize;
    let mut key = pattern.repeat(length.div_ceil(pattern.len()));
    key.truncate(length);
    key
}

#[test]
fn long_key_insert_with_replaces_value() {
    let key = nonuniform_long_key();
    let mut trie = TrieMap::new();
    trie.insert(&key, 7);
    let memory = trie.mem_usage();
    trie.insert_with(&key, |previous| {
        assert_eq!(previous, Some(7));
        9
    });
    assert_eq!(trie.find(&key), Some(&9));
    assert_eq!(trie.n_unique_keys(), 1);
    assert_eq!(trie.mem_usage(), memory);
    assert_eq!(trie.iter().next(), Some((key, &9)));
}

#[test]
fn get_or_insert_with_inserts_once() {
    let mut trie = TrieMap::new();
    trie.insert(b"bike", 1);

    let (value, inserted) = trie.get_or_insert_with(b"bi", || 2);
    assert_eq!((*value, inserted), (2, true));
    *value += 10;

    let (value, inserted) = trie.get_or_insert_with(b"bi", || unreachable!("bi is present"));
    assert_eq!((*value, inserted), (12, false));
    let (value, inserted) = trie.get_or_insert_with(b"bike", || unreachable!("bike is present"));
    assert_eq!((*value, inserted), (1, false));

    assert_eq!(trie.n_unique_keys(), 2);
    assert_eq!(trie.find(b"bi"), Some(&12));
}

fn assert_chunk_boundary(offset: usize) {
    let key = nonuniform_long_key();
    let mut neighbor = key.clone();
    neighbor[offset] ^= 0xff;
    let prefix = &key[..offset];
    let mut trie = TrieMap::new();
    trie.insert(&key, 1);
    trie.insert(prefix, 2);
    trie.insert(&neighbor, 3);
    assert_eq!(trie.find(&key), Some(&1));
    assert_eq!(trie.find(prefix), Some(&2));
    assert_eq!(trie.find(&neighbor), Some(&3));
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());
    assert_eq!(trie.remove(prefix), Some(2));
    assert_eq!(trie.remove(&neighbor), Some(3));
    assert_eq!(trie.find(&key), Some(&1));
}

#[test]
fn long_key_before_chunk_boundary() {
    assert_chunk_boundary(u16::MAX as usize - 1);
}

#[test]
fn long_key_at_chunk_boundary() {
    assert_chunk_boundary(u16::MAX as usize);
}

#[test]
fn long_key_after_chunk_boundary() {
    assert_chunk_boundary(u16::MAX as usize + 1);
}

#[test]
fn removing_long_keys_reclaims_empty_chunks() {
    for length in [u16::MAX as usize + 1, 2 * u16::MAX as usize + 1] {
        for survivor in [None, Some(b"unrelated".as_slice()), Some(b"a".as_slice())] {
            let mut trie = TrieMap::new();
            let empty_memory = trie.mem_usage();
            if let Some(key) = survivor {
                trie.insert(key, 0);
            }
            let baseline_memory = trie.mem_usage();

            for byte in b'b'..=b'd' {
                let mut key = vec![byte; length];
                key[0] = b'a';
                assert_eq!(trie.insert(&key, 1), None);
                assert_eq!(trie.remove(&key), Some(1));
                assert_eq!(trie.remove(&key), None);
                assert_eq!(trie.mem_usage(), baseline_memory);
                assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());
                assert_eq!(trie.n_unique_keys(), usize::from(survivor.is_some()));
                if let Some(key) = survivor {
                    assert_eq!(trie.find(key), Some(&0));
                    assert_eq!(trie.iter().collect::<Vec<_>>(), vec![(key.to_vec(), &0)]);
                } else {
                    assert_eq!(trie.iter().next(), None);
                }
            }

            if let Some(key) = survivor {
                assert_eq!(trie.remove(key), Some(0));
            }
            assert_eq!(trie.mem_usage(), empty_memory);
        }
    }
}

#[test]
fn compaction_counts_accept_a_key_longer_than_one_node_label() {
    let key = vec![b'x'; 65541];
    let mut counts = trie_rs::TrieCount::new();
    counts.increment(&key, 1);
    counts.increment(&key, 2);
    counts.increment(b"short", 4);
    assert_eq!(counts.get(&key), Some(3));
    assert_eq!(counts.n_unique_keys(), 2);
    assert_eq!(
        counts.iter().collect::<Vec<_>>(),
        vec![(b"short".to_vec(), 4), (key, 3)]
    );
}

#[test]
fn test_trie_insertions() {
    let mut trie = TrieMap::new();
    trie.insert(b"bike", 0);
    assert_debug_snapshot!(trie, @r#""bike" (0)"#);
    assert_eq!(trie.find(b"bike"), Some(&0));
    assert_eq!(trie.find(b"cool"), None);
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());

    trie.insert(b"biker", 1);
    assert_debug_snapshot!(trie, @r#"
    "bike" (0)
      ↳r–––"r" (1)
    "#);
    assert_eq!(trie.find(b"bike"), Some(&0));
    assert_eq!(trie.find(b"biker"), Some(&1));
    assert_eq!(trie.find(b"cool"), None);
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());

    trie.insert(b"bis", 2);
    assert_debug_snapshot!(trie, @r#"
    "bi" (-)
      ↳k–––"ke" (0)
            ↳r–––"r" (1)
      ↳s–––"s" (2)
    "#);
    assert_eq!(trie.find(b"bike"), Some(&0));
    assert_eq!(trie.find(b"biker"), Some(&1));
    assert_eq!(trie.find(b"bis"), Some(&2));
    assert_eq!(trie.find(b"cool"), None);
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());

    trie.insert(b"cool", 3);
    assert_debug_snapshot!(trie, @r#"
    "" (-)
      ↳b–––"bi" (-)
            ↳k–––"ke" (0)
                  ↳r–––"r" (1)
            ↳s–––"s" (2)
      ↳c–––"cool" (3)
    "#);
    assert_eq!(trie.find(b"bike"), Some(&0));
    assert_eq!(trie.find(b"biker"), Some(&1));
    assert_eq!(trie.find(b"bis"), Some(&2));
    assert_eq!(trie.find(b"cool"), Some(&3));
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());

    trie.insert(b"bi", 4);
    assert_debug_snapshot!(trie, @r#"
    "" (-)
      ↳b–––"bi" (4)
            ↳k–––"ke" (0)
                  ↳r–––"r" (1)
            ↳s–––"s" (2)
      ↳c–––"cool" (3)
    "#);
    assert_eq!(trie.find(b"bike"), Some(&0));
    assert_eq!(trie.find(b"biker"), Some(&1));
    assert_eq!(trie.find(b"bis"), Some(&2));
    assert_eq!(trie.find(b"cool"), Some(&3));
    assert_eq!(trie.find(b"bi"), Some(&4));
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());

    assert_eq!(trie.n_nodes(), 6);

    assert_eq!(trie.remove(b"cool"), Some(3));
    assert_debug_snapshot!(trie, @r#"
    "bi" (4)
      ↳k–––"ke" (0)
            ↳r–––"r" (1)
      ↳s–––"s" (2)
    "#);
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());

    assert_eq!(trie.remove(b"cool"), None);
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());

    assert_eq!(trie.remove(b"bike"), Some(0));
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());
    assert_debug_snapshot!(trie, @r#"
    "bi" (4)
      ↳k–––"ker" (1)
      ↳s–––"s" (2)
    "#);

    assert_eq!(trie.remove(b"bike"), None);
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());

    assert_eq!(trie.remove(b"biker"), Some(1));
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());
    assert_debug_snapshot!(trie, @r#"
    "bi" (4)
      ↳s–––"s" (2)
    "#);

    assert_eq!(trie.remove(b"biker"), None);
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());

    assert_eq!(trie.remove(b"bi"), Some(4));
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());
    assert_debug_snapshot!(trie, @r#""bis" (2)"#);

    assert_eq!(trie.remove(b"bi"), None);
    assert_eq!(trie.mem_usage(), trie.recursive_mem_usage());
}

#[test]
/// Tests what happens when the label you want
/// to insert is already present.
fn test_trie_replace() {
    let mut trie = TrieMap::new();
    trie.insert(b";", 256);
    assert_debug_snapshot!(trie, @r#"";" (256)"#);

    trie.insert(b";", 0);
    assert_debug_snapshot!(trie, @r#"";" (0)"#);
}

#[test]
/// Tests what happens when the data attached to nodes
/// has a non-trivial `Drop` implementation.
fn test_trie_with_non_copy_data() {
    let mut trie = TrieMap::new();
    trie.insert(b";", NonNull::<c_void>::dangling());
    assert_debug_snapshot!(trie, @r#"";" (0x1)"#);
}

#[test]
/// Verify that the cloned trie has an independent identical
/// copy of the data—i.e. no double-free on drop.
fn test_trie_clone() {
    let mut trie = TrieMap::new();
    trie.insert(b";", NonNull::<c_void>::dangling());
    trie.insert(b";hey", NonNull::<c_void>::dangling());
    assert_debug_snapshot!(trie, @r#"
    ";" (0x1)
      ↳h–––"hey" (0x1)
    "#);
    let cloned = trie.clone();
    assert_debug_snapshot!(cloned, @r#"
    ";" (0x1)
      ↳h–––"hey" (0x1)
    "#);
    assert_eq!(trie, cloned);
}

#[test]
/// Tests whether the trie merges nodes
/// correctly upon removal of entries.
fn test_trie_merge() {
    let mut trie = TrieMap::new();
    trie.insert(b"a", 0);
    assert_debug_snapshot!(trie, @r#""a" (0)"#);

    trie.insert(b"ab", 1);
    assert_debug_snapshot!(trie, @r#"
    "a" (0)
      ↳b–––"b" (1)
    "#);

    trie.insert(b"abcd", 2);
    assert_debug_snapshot!(trie, @r#"
    "a" (0)
      ↳b–––"b" (1)
            ↳c–––"cd" (2)
    "#);

    assert_eq!(trie.remove(b"ab"), Some(1));
    assert_debug_snapshot!(trie, @r#"
    "a" (0)
      ↳b–––"bcd" (2)
    "#);

    trie.insert(b"abce", 3);
    assert_debug_snapshot!(trie, @r#"
    "a" (0)
      ↳b–––"bc" (-)
            ↳d–––"d" (2)
            ↳e–––"e" (3)
    "#);

    assert_eq!(trie.remove(b"abcd"), Some(2));
    assert_debug_snapshot!(trie, @r#"
    "a" (0)
      ↳b–––"bce" (3)
    "#);
}

#[derive(proptest_derive::Arbitrary, Debug)]
#[cfg(not(miri))]
/// Enum representing operations that can be performed on a trie.
/// Used for in the proptest below.
enum TrieOperation<Data> {
    Insert(
        #[proptest(strategy = "proptest::collection::vec(97u8..122, 0..10)")] Vec<u8>,
        Data,
    ),
    Remove(#[proptest(strategy = "proptest::collection::vec(97u8..122, 0..10)")] Vec<u8>),
}

// Disable the proptest when testing with Miri,
// as proptest accesses the file system, which is not supported Miri
#[cfg(not(miri))]
proptest::proptest! {
    #[test]
    /// Check whether the trie behaves like a [`std::collections::BTreeMap<Vec<c_char>, _>`]
    /// when inserting and removing elements. We can use the `proptest` crate to generate random
    /// operations and check that the trie behaves identically to the `BTreeMap`.
    fn sanity_check(ops: Vec<TrieOperation<i32>>) {
        let mut triemap = TrieMap::new();
        let mut btreemap = std::collections::BTreeMap::new();

        for op in ops {
            match op {
                TrieOperation::Insert(k, v) => {
                    triemap.insert(&k, v);
                    btreemap.insert(k, v);
                }
                TrieOperation::Remove(k) => {
                    triemap.remove(&k);
                    btreemap.remove(&k);
                },
            }
            assert_eq!(triemap.n_unique_keys(), triemap.iter().count());
            assert_eq!(triemap.mem_usage(), triemap.recursive_mem_usage());
        }

        let trie_entries = triemap.iter().collect::<Vec<_>>();
        let hash_entries = btreemap.iter().map(|(label, data)| (label.clone(), data)).collect::<Vec<_>>();
        assert_eq!(trie_entries, hash_entries, "TrieMap and BTreeMap should report the same entries");
        assert_eq!(triemap.n_unique_keys(), trie_entries.len());
    }
}

/// Every byte value, as the label of a single-byte key.
fn every_byte() -> impl DoubleEndedIterator<Item = u8> {
    u8::MIN..=u8::MAX
}

#[test]
fn a_node_can_have_a_child_for_every_byte_value() {
    let mut trie = TrieMap::new();
    for byte in every_byte() {
        trie.insert(&[byte], byte);
    }

    assert_eq!(trie.n_unique_keys(), 256);
    for byte in every_byte() {
        assert_eq!(trie.find(&[byte]), Some(&byte));
    }
}

#[test]
fn a_full_node_supports_inserting_in_the_middle_descending_and_removing() {
    let mut trie = TrieMap::new();
    // Descending order puts every new child at the front, so each insertion
    // shifts all the existing children, the last one going from 255 to 256.
    for byte in every_byte().rev() {
        trie.insert(&[byte], byte);
    }
    // A key below one child of the full root, past its first byte.
    trie.insert(b"\x80x", 0);

    let mut expected: Vec<(Vec<u8>, u8)> = every_byte().map(|b| (vec![b], b)).collect();
    expected.insert(0x81, (b"\x80x".to_vec(), 0));
    assert_eq!(
        trie.iter().map(|(k, v)| (k, *v)).collect::<Vec<_>>(),
        expected,
        "iteration must visit every child of the full root in byte order",
    );

    assert_eq!(trie.remove(b"\x80x"), Some(0));
    for byte in every_byte() {
        assert_eq!(trie.remove(&[byte]), Some(byte));
    }
    assert_eq!(trie.n_unique_keys(), 0);
    assert_eq!(trie.n_nodes(), 0);
}

#[test]
fn a_full_node_survives_its_label_being_split() {
    let mut trie = TrieMap::new();
    // A node labelled "ax" with a child for every byte value.
    for byte in every_byte() {
        trie.insert(&[b'a', b'x', byte], byte);
    }
    // Splitting "ax" into "a" -> "x" moves the full set of children into the
    // new "x" node.
    trie.insert(b"a", 0);

    assert_eq!(trie.n_unique_keys(), 257);
    assert_eq!(trie.find(b"a"), Some(&0));
    for byte in every_byte() {
        assert_eq!(trie.find(&[b'a', b'x', byte]), Some(&byte));
    }
}
