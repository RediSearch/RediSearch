/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use doc_pages::{PAGE_IDS, Store};

mod accounting;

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

/// Sealing a tail whose allocation already has room for every offset spreads
/// its rows in place, without a new allocation.
#[test]
fn sealing_a_page_with_room_for_every_offset_keeps_its_allocation() {
    for step in [0_u64, 100, 10] {
        let mut store = Store::new();
        for id in 1..=256 {
            assert!(store.insert(id, id));
        }
        let removed = |id: u64| step != 0 && id.is_multiple_of(step);
        for id in (1..=256).filter(|&id| removed(id)) {
            assert_eq!(store.remove(id), Some(id));
        }
        let live = store.len();
        let before = store.page_info(1).unwrap();
        assert_eq!(before.capacity, 256, "step {step}");
        assert_eq!(store.stats().direct_pages, 0);
        assert!(store.insert(257, 257));
        let after = store.page_info(1).unwrap();
        assert_eq!(after.rows, before.rows, "step {step}: the allocation moved");
        assert_eq!(store.stats().direct_pages, 1, "step {step}");
        assert_eq!(store.len(), live + 1);
        for id in 1..=256 {
            let expected = (!removed(id)).then_some(id);
            assert_eq!(store.get(id), expected.as_ref(), "step {step} id {id}");
        }
    }
}

/// A page returns a row only for a live ID, on every kind of page.
#[test]
fn a_page_lends_no_row_for_an_id_that_is_not_live() {
    let mut store = Store::new();
    // A packed page, which holds only the live rows: 2, 3 and 200.
    for id in [2, 3, 200] {
        assert!(store.insert(id, id));
    }
    let packed = store.page(2).unwrap();
    for id in 1..=PAGE_IDS as u64 {
        let live = [2, 3, 200].contains(&id);
        assert_eq!(packed.row(id), live.then_some(&id), "packed, id {id}");
        assert_eq!(packed.full_row(id), None, "packed, id {id}");
    }

    // A direct page that is not full: a row for every offset, a few dead.
    let mut store = Store::new();
    for id in 1..=257 {
        assert!(store.insert(id, id));
    }
    for id in [5, 100, 256] {
        assert_eq!(store.remove(id), Some(id));
    }
    assert_eq!(store.stats().direct_pages, 1);
    let direct = store.page(1).unwrap();
    for id in 1..=PAGE_IDS as u64 {
        let live = ![5, 100, 256].contains(&id);
        assert_eq!(direct.row(id), live.then_some(&id), "direct, id {id}");
        assert_eq!(direct.full_row(id), None, "direct, id {id}");
    }

    // A full page.
    assert!(store.insert(5, 5));
    assert!(store.insert(100, 100));
    assert!(store.insert(256, 256));
    let full = store.page(1).unwrap();
    for id in 1..=PAGE_IDS as u64 {
        assert_eq!(full.row(id), Some(&id), "full, id {id}");
        assert_eq!(full.full_row(id), Some(&id), "full, id {id}");
    }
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
    use doc_pages::Stats;
    use proptest::prelude::*;
    use proptest::test_runner::TestRunner;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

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
        /// Insert `len` consecutive IDs from `from`, so that a page fills
        /// and, once a later ID arrives, is sealed direct.
        Fill(u64, u16),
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
            1 => (id(), 200u16..520).prop_map(|(from, len)| Op::Fill(from, len)),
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
            Op::Fill(from, len) => {
                for id in from..from + u64::from(len) {
                    apply(store, model, &Op::Insert(id, id))?;
                }
            }
        }
        Ok(())
    }

    /// Check a store against its model: counts, the byte total against a
    /// recount of every page, and every live value.
    fn check(store: &Store<u64>, model: &BTreeMap<u64, u64>) -> Result<Stats, TestCaseError> {
        let stats = store.stats();
        prop_assert_eq!(stats.records, model.len());
        prop_assert_eq!(store.len(), model.len());
        prop_assert_eq!(stats.bytes, store.bytes());
        for (&id, value) in model {
            prop_assert_eq!(store.get(id), Some(value));
        }
        Ok(stats)
    }

    /// The running byte count matches a full recount after every change,
    /// including while direct and full pages exist, and the run does reach
    /// both kinds of page.
    #[test]
    fn random_changes_match_a_map_of_the_live_ids() {
        let direct = AtomicUsize::new(0);
        let full = AtomicUsize::new(0);
        let mut runner = TestRunner::default();
        runner
            .run(&prop::collection::vec(op(), 1..250), |ops| {
                let mut store = Store::new();
                let mut model = BTreeMap::new();
                for op in &ops {
                    apply(&mut store, &mut model, op)?;
                    let stats = check(&store, &model)?;
                    direct.fetch_add(stats.direct_pages, Ordering::Relaxed);
                    full.fetch_add(stats.full_pages, Ordering::Relaxed);
                }
                let regions = (0..600)
                    .chain((1 << 16) - 300..(1 << 16) + 300)
                    .chain((40 << 16)..(40 << 16) + 520);
                for id in regions {
                    let live = model.contains_key(&id);
                    prop_assert_eq!(store.contains(id), live);
                    prop_assert_eq!(store.get(id), model.get(&id));
                    if let Some(page) = store.page(id) {
                        let offset = (id - 1) as usize % PAGE_IDS;
                        let word = page.live_mask()[offset / 64];
                        prop_assert_eq!(word & (1 << (offset % 64)) != 0, live);
                    }
                }
                Ok(())
            })
            .expect("a random run matches its model");
        assert!(
            direct.load(Ordering::Relaxed) > 0,
            "no direct page was reached"
        );
        assert!(full.load(Ordering::Relaxed) > 0, "no full page was reached");
    }

    /// Apply `op` to the store alone, with no model, so that the allocator's
    /// count around it is the store's.
    fn apply_to_store(store: &mut Store<u64>, op: &Op) {
        match *op {
            Op::Insert(id, value) => {
                store.insert(id, value);
            }
            Op::Update(id, value) => {
                if let Some(row) = store.get_mut(id) {
                    *row = value;
                }
            }
            Op::Remove(id) => {
                store.remove(id);
            }
            Op::AddToAll(delta) => store.visit(|row| *row += delta),
            Op::Fill(from, len) => {
                for id in from..from + u64::from(len) {
                    store.insert(id, id);
                }
            }
        }
    }

    proptest! {
        /// [Store::bytes] is what the allocator was asked for, after every
        /// change.
        #[test]
        fn bytes_match_the_allocator_after_every_change(
            ops in prop::collection::vec(op(), 1..250),
        ) {
            let mut store = Store::new();
            let mut heap = 0_isize;
            for op in &ops {
                let before = accounting::live();
                apply_to_store(&mut store, op);
                heap += accounting::live() - before;
                let heap_bytes = usize::try_from(heap).expect("the store allocated");
                prop_assert_eq!(store.bytes(), size_of::<Store<u64>>() + heap_bytes);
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
