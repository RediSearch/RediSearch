/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::ffi::CStr;
use std::io::Cursor;
use std::mem::{self, ManuallyDrop};
use std::ptr::NonNull;

use field_spec::{FieldSpecBuilder, FieldSpecType, FieldSpecTypes};
use index_gc::scanners::numeric::{
    NumericField, NumericNodeDelta, collect_numeric, handle_numeric_with, numeric_tree_keys,
    scan_numeric_node, snapshot_numeric_node,
};
use index_gc::spec_access::SpecWriteAccess;
use index_gc::{GcApplyStats, GcError, HandleOutcome};
use index_spec::{IndexSpecReadGuard, IndexSpecWriteGuard};
use numeric_range_tree::test_utils::{
    ENTRIES_PER_BLOCK, SPLIT_TRIGGER, build_single_leaf_tree, build_tree, build_tree_at_split_edge,
};
use numeric_range_tree::{NodeIndex, NumericRangeTree};

// Link both Rust-provided and C-provided symbols
extern crate redisearch_rs;
use index_gc::fork::wire::{deserialize, serialize};
use rqe_core::FieldIndex;
// Provide Redis allocator shims so the C dict functions can allocate memory.
redis_mock::mock_or_stub_missing_redis_c_symbols!();

/// An `IndexSpec` owning the field array and numeric trees it points at.
///
/// The spec's `docs` (DocTable) is left zeroed, so `DocTable_Exists` returns
/// `false` for every doc ID — every recorded doc is treated as deleted, which
/// makes each populated tree produce a GC delta.
struct TestSpec {
    spec: ffi::IndexSpec,
    // Keeps the heap buffer `spec.fields` points at alive, and owns the
    // `HiddenString` each field name/path points at (freed in `Drop`).
    field_specs: Vec<ffi::FieldSpec>,
    // Owns the trees the field specs point at; each `Box` is a fixed heap
    // allocation, so the raw pointers stored in `fs.tree` stay valid as more
    // trees are pushed.
    #[expect(
        clippy::vec_box,
        reason = "the field specs retain pointers to individually pinned tree allocations"
    )]
    trees: Vec<Box<NumericRangeTree>>,
    fail_lock_on_attempt: Option<usize>,
    lock_attempts: usize,
}

impl TestSpec {
    /// Build an `IndexSpec` whose fields have the given name, type, and optional numeric tree.
    fn create(fields: Vec<(&CStr, FieldSpecTypes, Option<NumericRangeTree>)>) -> TestSpec {
        let mut trees = Vec::new();
        let mut field_specs = Vec::new();
        for (name, types, tree) in fields {
            let mut fs = FieldSpecBuilder::new(name).with_types(types).finish();
            if let Some(tree) = tree {
                let mut boxed = Box::new(tree);
                fs.tree = NonNull::from(&mut *boxed)
                    .cast::<ffi::NumericRangeTree>()
                    .as_ptr();
                trees.push(boxed);
            }
            field_specs.push(fs);
        }

        // SAFETY: a zeroed IndexSpec is valid for the read-only field access the
        // collect path performs; `fields`/`numFields` are set to a valid array below.
        let mut spec: ffi::IndexSpec = unsafe { mem::zeroed() };

        // The Vec's heap buffer stays put when `field_specs` is moved into the
        // struct, so this pointer remains valid for the lifetime of `TestSpec`.
        spec.fields = field_specs.as_mut_ptr();
        spec.numFields = field_specs.len() as u16;

        // The full handler updates these counters after applying deltas. Give
        // the synthetic spec enough indexed records and bytes for removals.
        spec.stats.numRecords = 1_000_000;
        spec.stats.invertedSize = 1_000_000;

        TestSpec {
            spec,
            field_specs,
            trees,
            lock_attempts: 0,
            fail_lock_on_attempt: None,
        }
    }

    /// Borrow the spec as a read guard, as the collect path receives it.
    const fn read_guard(&self) -> ManuallyDrop<IndexSpecReadGuard<'_>> {
        // SAFETY: `spec` is a valid IndexSpec that outlives the guard, and this
        // single-threaded test never mutates it while the guard is held.
        unsafe { IndexSpecReadGuard::from_locked(&self.spec) }
    }
}

impl SpecWriteAccess for TestSpec {
    fn with_write<T>(
        &mut self,
        apply: impl FnOnce(&mut IndexSpecWriteGuard<'_>) -> Result<T, GcError>,
    ) -> Result<T, GcError> {
        self.lock_attempts += 1;
        if self.fail_lock_on_attempt == Some(self.lock_attempts) {
            return Err(GcError::SpecDeleted);
        }
        // SAFETY: this test accessor has exclusive access to `self.spec`.
        // `ManuallyDrop` prevents releasing a lock that the test did not acquire.
        let mut guard = unsafe { IndexSpecWriteGuard::from_locked_mut(&mut self.spec) };
        apply(&mut guard)
    }
}

impl Drop for TestSpec {
    fn drop(&mut self) {
        // Free the `HiddenString` allocated by `NewHiddenString` for each field.
        // `FieldSpecBuilder::new` sets `fieldName == fieldPath` (a single
        // allocation, taking ownership of the name), so free it exactly once per
        // field. Leaking it instead makes the tests hang under LeakSanitizer.
        for fs in &self.field_specs {
            // SAFETY: `fieldName` was created by `NewHiddenString(.., true)` and
            // equals `fieldPath`, so this frees the one owned allocation once.
            unsafe { ffi::HiddenString_Free(fs.fieldName, true) };
        }
    }
}

/// A single decoded field from the wire: header + node entries.
struct DecodedField {
    field_index: FieldIndex,
    unique_id: u32,
    entries: Vec<NumericNodeDelta>,
}

fn build_two_leaf_tree_with_gc_work() -> NumericRangeTree {
    let (mut tree, split_doc) = build_tree_at_split_edge();
    tree.add(split_doc, split_doc as f64, false, false, 0);
    assert_eq!(tree.num_leaves(), 2);
    tree
}

/// Read one field and its node stream, or `None` at the end of the field stream.
fn read_field(cursor: &mut Cursor<&Vec<u8>>) -> Option<DecodedField> {
    match deserialize::<Option<NumericField>>(&mut *cursor, "test message").unwrap() {
        None => None,
        Some(NumericField {
            field_index,
            unique_id,
        }) => {
            let mut entries = Vec::new();
            while let Some(node) =
                deserialize::<Option<NumericNodeDelta>>(&mut *cursor, "test message").unwrap()
            {
                entries.push(node);
            }
            Some(DecodedField {
                field_index,
                unique_id,
                entries,
            })
        }
    }
}

/// Decode the full `collect_numeric` output into a list of fields, asserting
/// the stream is fully consumed at the global terminator.
fn decode_fields(buf: &Vec<u8>) -> Vec<DecodedField> {
    let mut cursor = Cursor::new(buf);
    let mut fields = Vec::new();
    while let Some(field) = read_field(&mut cursor) {
        fields.push(field);
    }
    assert_eq!(
        cursor.position(),
        buf.len() as u64,
        "trailing bytes after the global terminator"
    );
    fields
}

/// Collect a complete numeric stream from `test`.
fn collect_stream(test: &TestSpec) -> Vec<u8> {
    let mut buf = Vec::new();
    collect_numeric(&mut buf, &test.read_guard(), |id| {
        test.read_guard().doc_exists(id)
    })
    .unwrap();
    buf
}

/// Encode one field and the outer stream terminator.
fn encode_field(field: DecodedField) -> Vec<u8> {
    let mut buf = Vec::new();
    serialize(
        &mut buf,
        Some(NumericField {
            field_index: field.field_index,
            unique_id: field.unique_id,
        }),
    )
    .unwrap();
    for entry in field.entries {
        serialize(&mut buf, Some(entry)).unwrap();
    }
    serialize(&mut buf, Option::<NumericNodeDelta>::None).unwrap();
    serialize(&mut buf, Option::<NumericField>::None).unwrap();
    buf
}

/// A spec with no fields writes only the global terminator.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn no_fields_writes_only_terminator() {
    let test = TestSpec::create(vec![]);

    let mut buf = Vec::new();
    collect_numeric(&mut buf, &test.read_guard(), |id| {
        test.read_guard().doc_exists(id)
    })
    .unwrap();

    assert!(decode_fields(&buf).is_empty());
}

/// A numeric field whose tree was never initialised (null `tree`) is skipped.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn field_without_tree_is_skipped() {
    let test = TestSpec::create(vec![(c"price", FieldSpecType::Numeric.into(), None)]);

    let mut buf = Vec::new();
    collect_numeric(&mut buf, &test.read_guard(), |id| {
        test.read_guard().doc_exists(id)
    })
    .unwrap();

    assert!(decode_fields(&buf).is_empty());
}

/// A field that is neither NUMERIC nor GEO is skipped even if it has a tree.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn non_numeric_field_is_skipped() {
    let test = TestSpec::create(vec![(
        c"body",
        FieldSpecType::Fulltext.into(),
        Some(build_single_leaf_tree(2)),
    )]);

    let mut buf = Vec::new();
    collect_numeric(&mut buf, &test.read_guard(), |id| {
        test.read_guard().doc_exists(id)
    })
    .unwrap();

    assert!(decode_fields(&buf).is_empty());
}

/// A numeric field with deleted docs writes a header (name + unique id) and one
/// node delta per tree node before the terminators.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn numeric_field_writes_header_and_node_deltas() {
    // A tree split into two leaves, so the field emits two node deltas. Built with
    // `max_depth_range == 0`, the internal node keeps no range, leaving exactly the
    // two leaves with GC work once every doc is deleted.
    let tree = build_two_leaf_tree_with_gc_work();

    let test = TestSpec::create(vec![(c"price", FieldSpecType::Numeric.into(), Some(tree))]);

    let expected_unique_id = u32::from(test.trees[0].unique_id());

    let mut buf = Vec::new();
    collect_numeric(&mut buf, &test.read_guard(), |id| {
        test.read_guard().doc_exists(id)
    })
    .unwrap();

    let fields = decode_fields(&buf);
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].field_index, 0);
    assert_eq!(fields[0].unique_id, expected_unique_id);
    // Both leaves have GC work, so the field's node stream carries two entries.
    assert_eq!(fields[0].entries.len(), 2);
}

/// NUMERIC and GEO fields are both collected, each with its own header and
/// terminated node stream, in field-array order.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn numeric_and_geo_fields_are_both_collected() {
    let test = TestSpec::create(vec![
        (
            c"price",
            FieldSpecType::Numeric.into(),
            Some(build_single_leaf_tree(2)),
        ),
        (
            c"location",
            FieldSpecType::Geo.into(),
            Some(build_single_leaf_tree(2)),
        ),
    ]);

    let mut buf = Vec::new();
    collect_numeric(&mut buf, &test.read_guard(), |id| {
        test.read_guard().doc_exists(id)
    })
    .unwrap();

    let fields = decode_fields(&buf);
    let indexes: Vec<_> = fields.iter().map(|f| f.field_index).collect();
    assert_eq!(indexes, [0, 1]);
    for field in &fields {
        assert_eq!(field.entries.len(), 1);
    }
}

/// The node-stream handler rejects a record of the wrong shape.
#[test]
fn handle_numeric_with_rejects_a_wrongly_shaped_node_record() {
    let mut buf = Vec::new();
    serialize(
        &mut buf,
        Some(NumericField {
            field_index: 0,
            unique_id: 0,
        }),
    )
    .unwrap();
    serialize(&mut buf, Some(0u32)).unwrap();
    let mut test = TestSpec::create(vec![]);
    let mut stats = GcApplyStats::default();

    let error =
        handle_numeric_with(&mut Cursor::new(buf), &mut test, &mut stats, false).unwrap_err();
    let GcError::Codec { msg, source } = error else {
        panic!("expected a codec error, got {error:?}");
    };
    assert_eq!(msg, "decoding numeric node");
    assert!(!source.to_string().is_empty());
    assert_eq!(test.lock_attempts, 0);
}

/// The node-stream handler preserves MessagePack decoding failures.
#[test]
fn handle_numeric_with_preserves_deserialization_error() {
    let invalid_message_pack = [0xc1];
    let mut buf = Vec::new();
    serialize(
        &mut buf,
        Some(NumericField {
            field_index: 0,
            unique_id: 0,
        }),
    )
    .unwrap();
    index_gc::Frame::data(&invalid_message_pack)
        .encode(&mut buf)
        .unwrap();
    let mut test = TestSpec::create(vec![]);
    let mut stats = GcApplyStats::default();

    let error =
        handle_numeric_with(&mut Cursor::new(buf), &mut test, &mut stats, false).unwrap_err();
    assert!(matches!(
        error,
        GcError::Codec {
            msg: "decoding numeric node",
            ..
        }
    ));
    assert_eq!(test.lock_attempts, 0);
}

/// With trimming requested, the handler applies every node under its own lock
/// and then compacts the tree, dropping the emptied leaves and their blocks.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn handle_numeric_with_applies_field_stream_and_compacts() {
    let mut test = TestSpec::create(vec![(
        c"price",
        FieldSpecType::Numeric.into(),
        Some(build_two_leaf_tree_with_gc_work()),
    )]);
    let mut cursor = Cursor::new(collect_stream(&test));

    let mut stats = GcApplyStats::default();
    let outcome = handle_numeric_with(&mut cursor, &mut test, &mut stats, true).unwrap();

    assert_eq!(outcome, HandleOutcome::Collected);
    assert_eq!(
        test.lock_attempts, 3,
        "two node applications plus final compaction"
    );
    // Every doc is deleted, so both leaves empty out and the tree becomes
    // sparse, and compaction collapses it back to a single leaf. Note that
    // this contributes nothing to `block_count_delta`: the node-level GC has
    // already freed the blocks of the leaf being dropped.
    assert_eq!(test.trees[0].num_leaves(), 1);

    let mut stats = GcApplyStats::default();
    let outcome = handle_numeric_with(&mut cursor, &mut test, &mut stats, true).unwrap();
    assert_eq!(outcome, HandleOutcome::Done);
    assert_eq!(stats, GcApplyStats::default());
    assert_eq!(
        test.lock_attempts, 3,
        "the global terminator does not acquire the spec"
    );
}

/// Statistics from already-applied nodes survive a later failed weak-reference
/// promotion, allowing the production adapter to merge partial progress.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn handle_numeric_with_preserves_progress_when_spec_is_deleted() {
    let mut test = TestSpec::create(vec![(
        c"price",
        FieldSpecType::Numeric.into(),
        Some(build_two_leaf_tree_with_gc_work()),
    )]);
    let mut buf = Vec::new();
    collect_numeric(&mut buf, &test.read_guard(), |id| {
        test.read_guard().doc_exists(id)
    })
    .unwrap();
    test.fail_lock_on_attempt = Some(2);

    let mut stats = GcApplyStats::default();
    let error =
        handle_numeric_with(&mut Cursor::new(buf), &mut test, &mut stats, false).unwrap_err();

    assert!(matches!(error, GcError::SpecDeleted));
    assert_eq!(test.lock_attempts, 2);
    assert!(
        stats.bytes_collected > stats.bytes_allocated,
        "the first node's statistics remain available to the adapter"
    );
}

/// A spec deleted between the last node and the compaction pass is reported as
/// such, leaving the tree untrimmed.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn handle_numeric_with_reports_spec_deleted_during_compaction() {
    let mut test = TestSpec::create(vec![(
        c"price",
        FieldSpecType::Numeric.into(),
        Some(build_two_leaf_tree_with_gc_work()),
    )]);
    let buf = collect_stream(&test);
    // The first two writes apply the nodes; the third is the compaction pass.
    test.fail_lock_on_attempt = Some(3);

    let mut stats = GcApplyStats::default();
    let error =
        handle_numeric_with(&mut Cursor::new(buf), &mut test, &mut stats, true).unwrap_err();

    assert!(matches!(error, GcError::SpecDeleted));
    assert_eq!(test.lock_attempts, 3);
    assert!(
        stats.bytes_collected > 0,
        "both nodes were applied before the failure"
    );
    assert_eq!(
        test.trees[0].num_leaves(),
        2,
        "compaction never ran, so no leaf was trimmed"
    );
}

/// End-to-end: collect the delta for a numeric field whose docs are all
/// deleted, then apply it back to the same tree and confirm GC freed bytes
/// and that the stream ends at the global terminator.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn roundtrip_applies_gc_to_tree() {
    let mut test = TestSpec::create(vec![
        (c"body", FieldSpecType::Fulltext.into(), None),
        (
            c"price",
            FieldSpecType::Numeric.into(),
            Some(build_single_leaf_tree(3)),
        ),
    ]);

    // Child side: collect the field's deltas into a buffer.
    let mut buf = Vec::new();
    {
        let guard = test.read_guard();
        collect_numeric(&mut buf, &guard, |id| guard.doc_exists(id)).unwrap();
    }

    let entries_before = test.trees[0].num_entries();

    // Parent side: apply the field through the same handler used by the FFI adapter.
    let mut cursor = Cursor::new(&buf);
    let mut stats = GcApplyStats::default();
    let outcome = handle_numeric_with(&mut cursor, &mut test, &mut stats, false).unwrap();

    assert_eq!(outcome, HandleOutcome::Collected);
    assert_eq!(test.lock_attempts, 1, "compaction was disabled");
    assert!(stats.bytes_collected > 0);
    assert!(test.trees[0].num_entries() < entries_before);

    assert_eq!(
        handle_numeric_with(&mut cursor, &mut test, &mut GcApplyStats::default(), false).unwrap(),
        HandleOutcome::Done
    );
}

#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn roundtrip_clears_retained_internal_ranges_children_first() {
    let tree = build_tree(SPLIT_TRIGGER * 2, false, 2);
    assert!(!tree.root().is_leaf());
    assert!(tree.root().range().is_some());
    let expected_order: Vec<_> = tree
        .indexed_post_order_iter()
        .map(|(idx, _)| (idx.position(), idx.generation()))
        .collect();
    let mut test = TestSpec::create(vec![(c"price", FieldSpecType::Numeric.into(), Some(tree))]);
    let buf = collect_stream(&test);
    let fields = decode_fields(&buf);
    let actual_order: Vec<_> = fields[0]
        .entries
        .iter()
        .map(|entry| (entry.position, entry.generation))
        .collect();
    assert_eq!(actual_order, expected_order);

    let mut cursor = Cursor::new(&buf);
    let mut stats = GcApplyStats::default();
    assert_eq!(
        handle_numeric_with(&mut cursor, &mut test, &mut stats, false).unwrap(),
        HandleOutcome::Collected
    );
    assert_eq!(test.trees[0].num_entries(), 0);
    assert!(stats.bytes_collected > 0);
    assert_eq!(
        handle_numeric_with(&mut cursor, &mut test, &mut stats, false).unwrap(),
        HandleOutcome::Done
    );
    assert_eq!(cursor.position(), buf.len() as u64);
}

/// A stale arena index is counted as a miss rather than failing the field stream.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn handle_numeric_with_counts_stale_node_as_missed() {
    let mut test = TestSpec::create(vec![(
        c"price",
        FieldSpecType::Numeric.into(),
        Some(build_single_leaf_tree(2)),
    )]);
    let mut field = decode_fields(&collect_stream(&test)).pop().unwrap();
    field.entries[0].generation = field.entries[0].generation.wrapping_add(1);

    let entries_before = test.trees[0].num_entries();
    let mut stats = GcApplyStats::default();
    let outcome = handle_numeric_with(
        &mut Cursor::new(encode_field(field)),
        &mut test,
        &mut stats,
        false,
    )
    .unwrap();

    assert_eq!(outcome, HandleOutcome::Collected);
    assert_eq!(stats.numeric_nodes_missed, 1);
    assert_eq!(test.trees[0].num_entries(), entries_before);
}

/// Statistics from an applied node survive a truncated later entry.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn handle_numeric_with_preserves_progress_on_truncated_stream() {
    let mut test = TestSpec::create(vec![(
        c"price",
        FieldSpecType::Numeric.into(),
        Some(build_two_leaf_tree_with_gc_work()),
    )]);
    let mut field = decode_fields(&collect_stream(&test)).pop().unwrap();
    let second = field.entries.pop().unwrap();
    let first = field.entries.pop().unwrap();

    let mut buf = Vec::new();
    serialize(
        &mut buf,
        Some(NumericField {
            field_index: field.field_index,
            unique_id: field.unique_id,
        }),
    )
    .unwrap();
    serialize(&mut buf, Some(first)).unwrap();
    let mut second_bytes = Vec::new();
    serialize(&mut second_bytes, Some(second)).unwrap();
    buf.extend_from_slice(&second_bytes[..1]);

    let mut stats = GcApplyStats::default();
    let error =
        handle_numeric_with(&mut Cursor::new(buf), &mut test, &mut stats, false).unwrap_err();

    let GcError::Codec { msg, source } = error else {
        panic!("expected a codec error, got {error:?}");
    };
    assert_eq!(msg, "decoding numeric node");
    assert!(!source.to_string().is_empty());
    assert!(stats.bytes_collected > stats.bytes_allocated);
}

/// An initialised tree without GC work emits a field with an empty node stream.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn handle_numeric_with_accepts_empty_node_stream_without_locking_spec() {
    let mut test = TestSpec::create(vec![(
        c"price",
        FieldSpecType::Numeric.into(),
        Some(NumericRangeTree::new(false)),
    )]);
    let buf = collect_stream(&test);
    let fields = decode_fields(&buf);
    assert_eq!(fields.len(), 1);
    assert!(fields[0].entries.is_empty());

    let mut stats = GcApplyStats::default();
    let outcome = handle_numeric_with(&mut Cursor::new(buf), &mut test, &mut stats, true).unwrap();

    assert_eq!(outcome, HandleOutcome::Collected);
    assert_eq!(test.lock_attempts, 0);
    assert_eq!(stats, GcApplyStats::default());
}

#[cfg(not(miri))]
mod round_trip {
    use super::*;
    use inverted_index::GcScanDelta;
    use numeric_range_tree::{Hll, NodeGcDelta, ValueBounds};
    use proptest::prelude::*;

    proptest! {
        /// A `NumericNodeDelta` survives a MessagePack round trip unchanged.
        #[test]
        fn numeric_node_delta_round_trips(
            position in any::<u32>(),
            generation in any::<u32>(),
            registers_with_last_block in any::<[u8; Hll::size()]>(),
            registers_without_last_block in any::<[u8; Hll::size()]>(),
            // NaN would fail the equality check on its own.
            bounds in prop::array::uniform4(any::<f64>().prop_filter("not NaN", |v| !v.is_nan())),
        ) {
            let node = NumericNodeDelta {
                position,
                generation,
                delta: NodeGcDelta {
                    delta: GcScanDelta::empty_for_testing(),
                    registers_with_last_block,
                    registers_without_last_block,
                    bounds_with_last_block: ValueBounds { min: bounds[0], max: bounds[1] },
                    bounds_without_last_block: ValueBounds { min: bounds[2], max: bounds[3] },
                    scanned_leaf: true,
                },
            };

            let mut buf = Vec::new();
            serialize(&mut buf, Some(&node))
                .unwrap();

            let mut cursor = Cursor::new(&buf);
            let decoded = deserialize::<Option<NumericNodeDelta>>(&mut cursor, "test message")
                .unwrap()
                .expect("a node record");

            prop_assert_eq!(decoded.position, position);
            prop_assert_eq!(decoded.generation, generation);
            prop_assert_eq!(decoded.delta.delta, GcScanDelta::empty_for_testing());
            prop_assert_eq!(decoded.delta.registers_with_last_block, registers_with_last_block);
            prop_assert_eq!(
                decoded.delta.registers_without_last_block,
                registers_without_last_block
            );
            prop_assert_eq!(decoded.delta.bounds_with_last_block, node.delta.bounds_with_last_block);
            prop_assert_eq!(decoded.delta.bounds_without_last_block, node.delta.bounds_without_last_block);
            prop_assert_eq!(cursor.position(), buf.len() as u64, "decode left trailing bytes");
        }
    }
}

struct CountingIo<T> {
    inner: T,
    calls: usize,
}

impl<T: std::io::Write> std::io::Write for CountingIo<T> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.calls += 1;
        self.inner.write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl<T: std::io::Read> std::io::Read for CountingIo<T> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        self.calls += 1;
        self.inner.read(bytes)
    }
}

#[test]
fn repaired_numeric_nodes_use_bulk_io() {
    let counts = if cfg!(miri) { [64, 128] } else { [64, 4096] };
    for count in counts {
        let tree = build_single_leaf_tree(count);
        let (index, node) = tree.indexed_iter().next().unwrap();
        let entry = NumericNodeDelta {
            position: index.position(),
            generation: index.generation(),
            delta: node.scan_gc(&|id| id % 2 == 0).unwrap(),
        };
        let mut writer = CountingIo {
            inner: Vec::new(),
            calls: 0,
        };
        serialize(&mut writer, Some(&entry)).unwrap();
        assert_eq!(
            writer.calls, 1,
            "the message and its terminator go out together"
        );

        let mut reader = CountingIo {
            inner: writer.inner.as_slice(),
            calls: 0,
        };
        let decoded = deserialize::<Option<NumericNodeDelta>>(&mut reader, "numeric node").unwrap();
        assert_eq!(decoded, Some(entry));
        assert_eq!(
            reader.calls, 2,
            "one read for the header, one for the payload"
        );
        assert!(reader.inner.is_empty());
    }
}

/// `numeric_tree_keys` lists every node of every initialised NUMERIC or GEO
/// tree, children before parents, and scanning those nodes yields the node
/// deltas `collect_numeric` sends, in the same order.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn scanning_listed_numeric_nodes_matches_the_collected_stream() {
    let test = TestSpec::create(vec![
        (
            c"price",
            FieldSpecType::Numeric.into(),
            Some(build_two_leaf_tree_with_gc_work()),
        ),
        (c"no_tree", FieldSpecType::Numeric.into(), None),
        (c"other", FieldSpecType::Tag.into(), None),
    ]);
    let guard = test.read_guard();

    let keys = numeric_tree_keys(&guard);
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].id.field_index, 0);
    assert_eq!(keys[0].id.unique_id, u32::from(test.trees[0].unique_id()));
    let expected_nodes: Vec<_> = test.trees[0]
        .indexed_post_order_iter()
        .map(|(node_idx, _)| node_idx)
        .collect();
    assert_eq!(keys[0].nodes, expected_nodes);

    let scanned: Vec<_> = keys[0]
        .nodes
        .iter()
        .filter_map(|&node_idx| {
            scan_numeric_node(&guard, &keys[0].id, node_idx, |id| guard.doc_exists(id))
        })
        .collect();

    let mut buf = Vec::new();
    collect_numeric(&mut buf, &guard, |id| guard.doc_exists(id)).unwrap();
    let fields = decode_fields(&buf);
    assert_eq!(scanned, fields[0].entries);
}

/// A key taken before the field's tree was replaced scans to nothing.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn scan_numeric_node_returns_none_for_a_replaced_tree() {
    let test = TestSpec::create(vec![(
        c"price",
        FieldSpecType::Numeric.into(),
        Some(build_single_leaf_tree(2)),
    )]);
    let guard = test.read_guard();

    let mut key = numeric_tree_keys(&guard).remove(0);
    key.id.unique_id = key.id.unique_id.wrapping_add(1);
    let node_idx = key.nodes[0];
    assert!(scan_numeric_node(&guard, &key.id, node_idx, |id| guard.doc_exists(id)).is_none());
}

/// A node index whose generation no longer matches (the node was removed and
/// its slot reused) scans to nothing instead of panicking.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn scan_numeric_node_returns_none_for_a_removed_node() {
    let test = TestSpec::create(vec![(
        c"price",
        FieldSpecType::Numeric.into(),
        Some(build_single_leaf_tree(2)),
    )]);
    let guard = test.read_guard();

    let key = numeric_tree_keys(&guard).remove(0);
    let live = key.nodes[0];
    let stale = NodeIndex::from_raw_parts(live.position(), live.generation().wrapping_add(1));
    assert!(test.trees[0].try_node(stale).is_none());
    assert!(scan_numeric_node(&guard, &key.id, stale, |id| guard.doc_exists(id)).is_none());
    assert!(scan_numeric_node(&guard, &key.id, live, |id| guard.doc_exists(id)).is_some());
}

/// A node snapshot scans to the same delta as the live node, spans the node's doc
/// IDs, and is not taken for a replaced tree.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn a_node_snapshot_scans_like_the_live_node() {
    // More docs than one block holds, so the last block's span is a strict tail.
    let docs = ENTRIES_PER_BLOCK + 2;
    let test = TestSpec::create(vec![(
        c"price",
        FieldSpecType::Numeric.into(),
        Some(build_single_leaf_tree(docs)),
    )]);
    let guard = test.read_guard();
    let mut key = numeric_tree_keys(&guard).remove(0);
    let node_idx = key.nodes[0];
    let exists = |id: u64| id != 3;

    let live = scan_numeric_node(&guard, &key.id, node_idx, exists).expect("doc 3 is gone");
    let scanned = snapshot_numeric_node(&guard, &key.id, node_idx, &exists)
        .expect("doc 3 is gone")
        .scan(exists)
        .unwrap()
        .expect("doc 3 is gone");
    assert_eq!(scanned.node, live);
    assert_eq!(scanned.doc_id_range, Some(1..=docs));
    assert_eq!(
        scanned.last_block_doc_id_range,
        Some(ENTRIES_PER_BLOCK + 1..=docs)
    );

    key.id.unique_id = key.id.unique_id.wrapping_add(1);
    assert!(snapshot_numeric_node(&guard, &key.id, node_idx, &exists).is_none());
}

/// Sum of the inverted index sizes of every range in `tree`, read from the ranges
/// themselves rather than from the tree's memoized counter.
fn actual_inverted_size(tree: &NumericRangeTree) -> usize {
    tree.iter()
        .filter_map(|node| node.range())
        .map(|range| range.memory_usage())
        .sum()
}

/// [`GcApplyStats::apply`] moves the spec's `invertedSize` by
/// `bytes_allocated - bytes_collected`, so that difference must equal how much
/// the tree's inverted indexes actually changed. Half the docs survive, so
/// blocks are rewritten and `bytes_allocated` takes part.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn applied_byte_stats_match_the_tree_size_change() {
    const NUM_DOCS: u64 = SPLIT_TRIGGER * 4;
    let mut test = TestSpec::create(vec![(
        c"price",
        FieldSpecType::Numeric.into(),
        Some(build_tree(NUM_DOCS, false, 0)),
    )]);
    let size_before = actual_inverted_size(&test.trees[0]);
    let entries_before = test.trees[0].num_entries();

    let mut buf = Vec::new();
    {
        let guard = test.read_guard();
        // Even doc ids survive, odd ones are deleted.
        collect_numeric(&mut buf, &guard, |id: u64| id % 2 == 0).unwrap();
    }

    let mut cursor = Cursor::new(&buf);
    let mut stats = GcApplyStats::default();
    let outcome = handle_numeric_with(&mut cursor, &mut test, &mut stats, true).unwrap();
    assert_eq!(outcome, HandleOutcome::Collected);

    let size_after = actual_inverted_size(&test.trees[0]);
    assert!(
        stats.bytes_allocated > 0,
        "rewritten blocks should allocate, or this test cannot tell bytes_allocated apart"
    );
    assert_eq!(
        size_before + stats.bytes_allocated,
        size_after + stats.bytes_collected,
        "reported bytes must match the change in the ranges' inverted index sizes \
         (before {size_before}, after {size_after}, {stats:?})"
    );
    assert_eq!(
        stats.records_removed,
        entries_before - test.trees[0].num_entries(),
        "records_removed must match the change in the tree's entries"
    );
}

/// The scanner must answer existence from `docs`: the fixture's document table
/// is empty, so a scanner that looked docs up itself would collect them all.
#[test]
#[cfg_attr(miri, ignore = "calls C functions DocTable_Exists / NewHiddenString")]
fn docs_live_in_the_snapshot_are_kept() {
    let tree = build_two_leaf_tree_with_gc_work();
    let test = TestSpec::create(vec![(c"price", FieldSpecType::Numeric.into(), Some(tree))]);
    let guard = test.read_guard();
    let mut buf = Vec::new();
    collect_numeric(&mut buf, &guard, |_| true).unwrap();

    let fields = decode_fields(&buf);
    assert_eq!(fields.len(), 1);
    assert!(fields[0].entries.is_empty());
}

/// FNV-1a, enough to pin a byte stream.
fn digest(bytes: &[u8]) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{}:{h:016x}", bytes.len())
}

/// A multi-leaf tree with float values, half of whose documents a GC removes.
fn build_golden_tree(compress: bool) -> NumericRangeTree {
    let mut tree = NumericRangeTree::new(compress);
    for doc in 1..=3000u64 {
        tree.add(doc, (doc % 700) as f64 * 1.25 - 40.0, false, false, 0);
    }
    tree
}

/// The fork-GC stream a child writes for a numeric field, and the tree the parent
/// is left with after applying it, are pinned byte for byte. The digests were taken
/// before the tree became generic over its key.
#[test]
#[cfg_attr(miri, ignore = "calls C functions NewHiddenString")]
fn fork_gc_stream_and_result_are_unchanged() {
    for (compress, expected_stream, expected_after) in [
        (false, "13692:f667f8c1fa21e5ca", "256:4a10e11307fabf25"),
        (true, "13692:f667f8c1fa21e5ca", "256:4a10e11307fabf25"),
    ] {
        let mut test = TestSpec::create(vec![(
            c"price",
            FieldSpecType::Numeric.into(),
            Some(build_golden_tree(compress)),
        )]);
        let mut buf = Vec::new();
        collect_numeric(&mut buf, &test.read_guard(), |id: u64| id % 3 != 0).unwrap();
        // The stream names the tree by its unique ID, which counts every tree the process
        // created before; pin the bytes with it zeroed, re-encoded exactly as it is sent.
        let mut fields = decode_fields(&buf);
        assert_eq!(fields.len(), 1);
        let mut field = fields.pop().unwrap();
        field.unique_id = 0;
        let canonical = encode_field(field);

        let mut stats = GcApplyStats::default();
        let outcome =
            handle_numeric_with(&mut Cursor::new(&buf), &mut test, &mut stats, true).unwrap();
        assert_eq!(outcome, HandleOutcome::Collected);

        let tree = &test.trees[0];
        let mut after = Vec::new();
        for node in tree.iter() {
            after.extend(node.split_value().unwrap_or(f64::NAN).to_le_bytes());
            if let Some(range) = node.range() {
                after.extend(range.min_val().to_le_bytes());
                after.extend(range.max_val().to_le_bytes());
                after.extend((range.cardinality() as u64).to_le_bytes());
                after.extend((range.num_entries() as u64).to_le_bytes());
                after.extend(range.memory_usage().to_le_bytes());
            }
        }
        after.extend((tree.num_entries() as u64).to_le_bytes());
        after.extend((tree.num_leaves() as u64).to_le_bytes());
        after.extend(tree.inverted_indexes_size().to_le_bytes());
        after.extend(stats.records_removed.to_le_bytes());
        after.extend(stats.bytes_collected.to_le_bytes());
        assert_eq!(
            (digest(&canonical).as_str(), digest(&after).as_str()),
            (expected_stream, expected_after),
            "compress={compress}"
        );
    }
}
