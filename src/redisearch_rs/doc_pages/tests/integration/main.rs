/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use doc_pages::Store;

/// Seal a full first page and keep the next one partially populated.
fn sealed() -> Store<u64> {
    let mut store = Store::new();
    for id in 1..=257 {
        assert!(store.insert(id, id));
    }
    store
}

#[test]
fn full_page_lookup_tracks_holes_and_refilled_offsets() {
    let mut store = sealed();
    for id in 1..=256 {
        assert_eq!(store.get(id), Some(&id));
    }
    for id in [1, 64, 65, 128, 129, 192, 193, 256] {
        assert_eq!(store.remove(id), Some(id));
        assert_eq!(store.get(id), None);
        assert!(store.insert(id, id + 1000));
        assert_eq!(store.get(id), Some(&(id + 1000)));
    }
}

#[test]
fn a_direct_page_stays_direct_until_packing_saves_a_class() {
    let mut store = sealed();
    for id in 1..=31 {
        assert_eq!(store.remove(id), Some(id));
    }
    assert_eq!(store.stats().direct_pages, 1);
    assert_eq!(store.page_info(1).unwrap().capacity, 256);
    assert_eq!(store.remove(32), Some(32));
    assert_eq!(store.stats().direct_pages, 0);
    assert_eq!(store.page_info(1).unwrap().capacity, 224);

    // A packed page closes each gap at once and shrinks at class boundaries.
    assert_eq!(store.remove(64), Some(64));
    assert!(!store.contains(64));
    assert!(store.contains(65));
    assert_eq!(store.get(64), None);
    assert_eq!(store.get(65), Some(&65));
    for id in 65..=95 {
        assert_eq!(store.remove(id), Some(id));
    }
    assert_eq!(store.page_info(1).unwrap().capacity, 192);
    assert_eq!(store.get(96), Some(&96));
}

#[cfg(target_pointer_width = "64")]
#[test]
fn a_page_between_two_others_costs_only_its_payload() {
    let mut store = Store::new();
    // The leaf already holds a descriptor for the page between these two.
    assert!(store.insert(1, [1_u64; 2]));
    assert!(store.insert(513, [513; 2]));
    let before = store.stats();
    assert!(store.insert(257, [257; 2]));
    let after = store.stats();
    let payload = after.payload_bytes - before.payload_bytes;
    assert_eq!(after.bytes - before.bytes, payload);
}

#[cfg(target_pointer_width = "64")]
#[test]
fn the_first_page_of_a_new_leaf_costs_a_descriptor_and_an_array_entry() {
    let mut store = Store::new();
    assert!(store.insert(1, [1_u64; 2]));
    let before = store.stats();
    assert!(store.insert((1 << 16) + 1, [2; 2]));
    let after = store.stats();
    let payload = after.payload_bytes - before.payload_bytes;
    // One 64-byte descriptor, and the array doubles from one 32-byte entry to two.
    assert_eq!(after.bytes - before.bytes, payload + 64 + 32);
}

#[test]
fn tiny_hot_tail_reclaims_slots_before_sealing() {
    let mut store = Store::new();
    for id in 1..=255 {
        store.insert(id, id);
    }
    for id in 1..255 {
        store.remove(id);
    }
    assert_eq!(store.page_info(255).unwrap().capacity, 2);
    store.insert(256, 256);
    assert_eq!(store.get(255), Some(&255));
    assert_eq!(store.get(256), Some(&256));
}

#[test]
fn alternating_deletes_and_appends_reuse_the_tail_allocation_class() {
    let mut store = Store::new();
    for id in 1..=8 {
        store.insert(id, id);
    }
    for id in 9..=256 {
        assert_eq!(store.remove(id - 8), Some(id - 8));
        store.insert(id, id);
        assert_eq!(store.page_info(id).unwrap().capacity, 8);
    }
    for id in 249..=256 {
        assert_eq!(store.get(id), Some(&id));
    }
}

#[test]
fn sparse_tail_expands_into_its_original_offsets_when_sealed() {
    let mut store = Store::new();
    for id in 20..=256 {
        store.insert(id, id);
    }
    store.remove(100);
    store.insert(257, 257);
    assert_eq!(store.stats().direct_pages, 1);
    let mut visited = 0;
    store.visit(|row| {
        *row += 1;
        visited += 1;
    });
    assert_eq!(visited, 237);
    assert_eq!(store.get(19), None);
    assert_eq!(store.get(100), None);
    assert_eq!(store.get(101), Some(&102));
    assert_eq!(store.get(256), Some(&257));
}

#[test]
fn pinned_survivors_in_far_apart_leaves_keep_distinct_addresses() {
    let mut store = Store::new();
    let keys = [1, (1 << 24) + 1, 2, 65_536, 65_537];
    for id in keys {
        assert!(store.insert(id, id));
    }
    assert_eq!(store.stats().span_leaves, 257);
    assert_eq!(store.get(u64::MAX - 1), None);
    assert!(!store.contains(0));
    assert!(!store.contains(1 << 40));
    assert!(!store.insert(0, 0));
    assert!(store.page_info(0).is_none());
    assert_eq!(store.remove(0), None);
    store.visit(|row| *row -= 1);
    for id in keys {
        assert!(store.page_info(id).is_some());
        assert!(store.contains(id));
        assert_eq!(store.remove(id), Some(id - 1));
        assert!(!store.contains(id));
        assert_eq!(store.get(id), None);
    }
    assert!(store.is_empty());
    assert_eq!(store.stats().leaves, 0);
    assert_eq!(store.stats().payload_bytes, 0);
}

#[test]
fn missing_middle_leaves_and_earlier_builder_inserts_preserve_live_values() {
    let mut store = Store::new();
    for id in [1000, 10, 200_000, 70_000] {
        store.insert(id, id);
    }
    assert!(store.get(150_000).is_none());
    assert!(store.remove(70_000).is_some());
    assert_eq!(store.get(70_000), None);
    assert!(!store.insert(1000, 1));
    assert_eq!(store.get(1000), Some(&1000));
    assert_eq!(store.get(10), Some(&10));
    assert_eq!(store.get(200_000), Some(&200_000));
}

#[cfg(not(miri))]
mod randomized {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    /// One change to a store and its model.
    #[derive(Debug, Clone)]
    enum Op {
        /// Insert an ID with a value.
        Insert(u64, u64),
        /// Overwrite the value of an ID through [Store::get_mut].
        Update(u64, u64),
        /// Remove an ID.
        Remove(u64),
        /// Add a delta to every live value through [Store::visit].
        AddToAll(u64),
    }

    /// IDs from a few regions: the first pages, the edge between two leaves,
    /// and a leaf far away, so changes fill pages, leave holes and stretch the
    /// leaf array.
    fn id() -> impl Strategy<Value = u64> {
        prop_oneof![
            0u64..600,
            (1u64 << 16) - 300..(1 << 16) + 300,
            (40u64 << 16)..(40 << 16) + 520,
        ]
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => (id(), any::<u32>()).prop_map(|(id, v)| Op::Insert(id, u64::from(v))),
            1 => (id(), any::<u32>()).prop_map(|(id, v)| Op::Update(id, u64::from(v))),
            3 => id().prop_map(Op::Remove),
            1 => (1u64..4).prop_map(Op::AddToAll),
        ]
    }

    /// Apply `op` to both and check the result each returns.
    fn apply(
        store: &mut Store<u64>,
        model: &mut BTreeMap<u64, u64>,
        op: &Op,
    ) -> Result<(), TestCaseError> {
        match *op {
            Op::Insert(id, value) => {
                let absent = id != 0 && !model.contains_key(&id);
                prop_assert_eq!(store.insert(id, value), absent);
                if absent {
                    model.insert(id, value);
                }
            }
            Op::Update(id, value) => {
                let row = store.get_mut(id);
                prop_assert_eq!(row.is_some(), model.contains_key(&id));
                if let Some(row) = row {
                    *row = value;
                    model.insert(id, value);
                }
            }
            Op::Remove(id) => prop_assert_eq!(store.remove(id), model.remove(&id)),
            Op::AddToAll(delta) => {
                store.visit(|row| *row += delta);
                model.values_mut().for_each(|row| *row += delta);
            }
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn random_changes_match_a_map_of_the_live_ids(
            ops in prop::collection::vec(op(), 1..250),
        ) {
            let mut store = Store::new();
            let mut model = BTreeMap::new();
            for op in &ops {
                apply(&mut store, &mut model, op)?;
                let stats = store.stats();
                prop_assert_eq!(stats.records, model.len());
                prop_assert_eq!(store.len(), model.len());
                // The running byte count agrees with a recount of every allocation.
                prop_assert_eq!(stats.bytes, store.bytes());
                for (&id, value) in &model {
                    prop_assert_eq!(store.get(id), Some(value));
                }
            }
            // Probe every ID of every region, live or not.
            let regions = (0..600)
                .chain((1 << 16) - 300..(1 << 16) + 300)
                .chain((40 << 16)..(40 << 16) + 520);
            for id in regions {
                prop_assert_eq!(store.contains(id), model.contains_key(&id));
                prop_assert_eq!(store.get(id), model.get(&id));
            }
        }

        #[test]
        fn removing_every_row_frees_every_allocation(
            ops in prop::collection::vec(op(), 1..250),
        ) {
            let mut store = Store::new();
            let mut model = BTreeMap::new();
            for op in &ops {
                apply(&mut store, &mut model, op)?;
            }
            for id in model.keys() {
                prop_assert!(store.remove(*id).is_some());
            }
            prop_assert!(store.is_empty());
            prop_assert_eq!(store.bytes(), Store::<u64>::new().bytes());
        }
    }
}

/// A few rows spread over a wide span keep every leaf of it in the array.
#[test]
fn a_wide_sparse_span_keeps_every_leaf_in_the_array() {
    let mut store = Store::new();
    for leaf in [0_u64, 254, 255] {
        for page in [0_u64, 254, 255] {
            let id = (leaf << 16) + (page << 8) + 1;
            assert!(store.insert(id, id));
            assert_eq!(store.get(id), Some(&id));
        }
    }
    let stats = store.stats();
    assert_eq!(stats.span_leaves, 256, "{stats:?}");
    assert_eq!(stats.leaves, 3, "{stats:?}");
    for leaf in [0_u64, 254, 255] {
        for page in [0_u64, 254, 255] {
            let id = (leaf << 16) + (page << 8) + 1;
            assert_eq!(store.get(id), Some(&id));
            assert_eq!(store.get(id + 1), None);
        }
    }
}

/// Hot keys rewritten many times leave a long run of drained leaves behind
/// the cold ones. The array covers them all.
#[cfg(not(miri))]
#[test]
fn skewed_rewrites_keep_the_cold_leaves_in_the_array() {
    let mut store = Store::new();
    let cold = 3 << 16;
    for id in 1..=cold {
        assert!(store.insert(id, id));
    }
    let mut hot: Vec<u64> = (cold + 1..=cold + 1000).collect();
    for &id in &hot {
        assert!(store.insert(id, id));
    }
    let mut next = cold + 1001;
    for _ in 0..300 {
        for id in hot.iter_mut() {
            assert_eq!(store.remove(*id), Some(*id));
            assert!(store.insert(next, next));
            *id = next;
            // Each new copy starts a page, so the drained span grows fast.
            next += 256;
        }
    }
    let stats = store.stats();
    assert!(stats.span_leaves > 1000, "{stats:?}");
    for id in (1..=cold).step_by(97) {
        assert_eq!(store.get(id), Some(&id));
    }
}

/// Deleting most rows evenly keeps every leaf in the array.
#[cfg(not(miri))]
#[test]
fn a_mass_deletion_keeps_the_array() {
    let mut store = Store::new();
    let span = 8 << 16;
    for id in 1..=span {
        assert!(store.insert(id, id));
    }
    for id in 1..=span {
        if id % 32 != 0 {
            assert_eq!(store.remove(id), Some(id));
        }
    }
    let stats = store.stats();
    assert_eq!(stats.span_leaves, 8, "{stats:?}");
    assert_eq!(stats.records, span as usize / 32);
    for id in (32..=span).step_by(32) {
        assert_eq!(store.get(id), Some(&id));
        assert_eq!(store.get(id - 1), None);
    }
}

#[test]
fn the_last_row_of_one_leaf_and_the_first_of_the_next_stay_distinct() {
    let last_of_first = 1_u64 << 16;
    let first_of_next = last_of_first + 1;
    let newest = (1_u64 << 24) + 1;
    let mut store = Store::new();
    for id in [last_of_first, first_of_next, newest] {
        assert!(store.insert(id, id));
    }
    for id in [last_of_first, first_of_next, newest] {
        assert!(store.contains(id));
        assert_eq!(store.get(id), Some(&id));
    }
    assert_eq!(store.remove(last_of_first), Some(last_of_first));
    assert!(!store.contains(last_of_first));
    assert_eq!(store.get(first_of_next), Some(&first_of_next));
}

/// One old row pins the start of the array while new IDs extend its end, and
/// the array gives the drained span back once that row goes.
#[test]
fn a_pinned_oldest_row_keeps_the_span_until_it_goes() {
    let mut store = Store::new();
    assert!(store.insert(1, 1));
    let mut id = 2;
    for _ in 0..64 {
        assert!(store.insert(id, id));
        assert_eq!(store.remove(id), Some(id));
        id += 1 << 16;
    }
    assert!(store.insert(id, id));
    assert_eq!(store.stats().span_leaves, 65);
    assert_eq!(store.stats().leaves, 2);
    assert_eq!(store.remove(1), Some(1));
    assert_eq!(store.stats().span_leaves, 1);
    assert_eq!(store.get(id), Some(&id));
}

/// Retiring an interior leaf must preserve both neighbors.
#[test]
fn singletons_survive_out_of_order_retirement() {
    let mut store = Store::new();
    let ids: Vec<_> = (0..1024_u64).map(|n| (n << 16) + 1).collect();
    for &id in &ids {
        assert!(store.insert(id, id));
    }
    for index in (1..767).step_by(2).rev() {
        let id = ids[index];
        assert_eq!(store.remove(id), Some(id));
        assert_eq!(store.get(id), None);
        for &neighbor in &[ids[index - 1], ids[index + 1]] {
            assert_eq!(store.get(neighbor), Some(&neighbor));
        }
    }
}
