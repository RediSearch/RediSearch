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

use composite_index::{CompositeIndex, SlotKind, Value};
use field_spec::{FieldSpecBuilder, FieldSpecType};
use index_gc::fork::wire::{deserialize, serialize};
use index_gc::scanners::composite::{
    CompositeField, CompositeNodeDelta, collect_composite, handle_composite_with,
};
use index_gc::spec_access::SpecWriteAccess;
use index_gc::{GcApplyStats, GcError, HandleOutcome};
use index_spec::{IndexSpecReadGuard, IndexSpecWriteGuard};
use rqe_core::DocId;

// Link both Rust-provided and C-provided symbols
extern crate redisearch_rs;
// Provide Redis allocator shims so the C dict functions can allocate memory.
redis_mock::mock_or_stub_missing_redis_c_symbols!();

const METRICS: [&str; 3] = ["m0", "m1", "m2"];

/// An `IndexSpec` with one COMPOSITE field per index given, and one NUMERIC field without a
/// tree if asked.
struct TestSpec {
    spec: ffi::IndexSpec,
    field_specs: Vec<ffi::FieldSpec>,
    /// The indexes the field specs point at, each in its own allocation.
    #[expect(
        clippy::vec_box,
        reason = "the field specs retain pointers to individually pinned allocations"
    )]
    indexes: Vec<Box<CompositeIndex>>,
}

impl TestSpec {
    fn create(indexes: Vec<CompositeIndex>) -> Self {
        let mut field_specs = Vec::new();
        let mut boxed = Vec::new();
        for (i, index) in indexes.into_iter().enumerate() {
            let name: &CStr = [c"obs0", c"obs1"][i];
            let mut fs = FieldSpecBuilder::new(name)
                .with_types(FieldSpecType::Composite.into())
                .finish();
            let mut index = Box::new(index);
            fs.__bindgen_anon_1.compositeOpts.compositeIndex =
                std::ptr::from_mut(&mut *index).cast();
            boxed.push(index);
            field_specs.push(fs);
        }
        // SAFETY: a zeroed IndexSpec is valid for the read-only field access the collect
        // path performs; `fields`/`numFields` are set to a valid array below.
        let mut spec: ffi::IndexSpec = unsafe { mem::zeroed() };
        spec.fields = field_specs.as_mut_ptr();
        spec.numFields = field_specs.len() as u16;
        spec.stats.numRecords = 1_000_000;
        spec.stats.invertedSize = 1_000_000;
        Self {
            spec,
            field_specs,
            indexes: boxed,
        }
    }

    const fn read_guard(&self) -> ManuallyDrop<IndexSpecReadGuard<'_>> {
        // SAFETY: `spec` is valid and outlives the guard; the test does not mutate it
        // while the guard is held.
        unsafe { IndexSpecReadGuard::from_locked(&self.spec) }
    }
}

impl SpecWriteAccess for TestSpec {
    fn with_write<T>(
        &mut self,
        apply: impl FnOnce(&mut IndexSpecWriteGuard<'_>) -> Result<T, GcError>,
    ) -> Result<T, GcError> {
        // SAFETY: this test accessor has exclusive access to `self.spec`.
        let mut guard = unsafe { IndexSpecWriteGuard::from_locked_mut(&mut self.spec) };
        apply(&mut guard)
    }
}

impl Drop for TestSpec {
    fn drop(&mut self) {
        for fs in &self.field_specs {
            // SAFETY: `fieldName` was created by `NewHiddenString(.., true)` and equals
            // `fieldPath`, so this frees the one owned allocation once.
            unsafe { ffi::HiddenString_Free(fs.fieldName, true) };
        }
    }
}

/// `(metric, period) -> value`, with `docs` documents of one record each, over many numbers
/// so that the tree splits.
fn observations(docs: u64) -> CompositeIndex {
    let mut index =
        CompositeIndex::new(&[SlotKind::Tag, SlotKind::Tag, SlotKind::Numeric], false).unwrap();
    for doc in 1..=docs {
        let metric = METRICS[(doc % 3) as usize];
        let period = format!("p{}", doc % 7);
        index
            .index_document(
                doc,
                &[&[
                    Value::Tag(metric.as_bytes()),
                    Value::Tag(period.as_bytes()),
                    Value::Numeric((doc % 700) as f64),
                ]],
            )
            .unwrap();
    }
    index
}

fn collect(test: &TestSpec, exists: impl Fn(DocId) -> bool + Copy) -> Vec<u8> {
    let mut buf = Vec::new();
    collect_composite(&mut buf, &test.read_guard(), exists).unwrap();
    buf
}

#[test]
fn a_spec_without_composite_fields_sends_only_the_terminator() {
    let test = TestSpec::create(vec![]);
    let buf = collect(&test, |_| false);

    let mut expected = Vec::new();
    serialize(&mut expected, None::<CompositeField>).unwrap();
    assert_eq!(buf, expected);
}

#[test]
fn a_fields_deltas_follow_its_header_and_end_with_a_terminator() {
    let test = TestSpec::create(vec![observations(3000)]);
    let buf = collect(&test, |id| id % 3 != 0);

    let mut cursor = Cursor::new(&buf);
    let field = deserialize::<Option<CompositeField>>(&mut cursor, "test")
        .unwrap()
        .expect("a header");
    assert_eq!(usize::from(field.field_index), 0);
    assert_eq!(
        field.unique_id,
        u32::from(test.indexes[0].tree().unique_id())
    );
    let mut nodes = 0;
    while let Some(node) = deserialize::<Option<CompositeNodeDelta>>(&mut cursor, "test").unwrap() {
        assert!(node.gc.removed.settled_total() + node.gc.removed.last_block_total() > 0);
        nodes += 1;
    }
    assert!(nodes > 1, "a split tree has a delta per leaf");
    assert!(
        deserialize::<Option<CompositeField>>(&mut cursor, "test")
            .unwrap()
            .is_none()
    );
    assert_eq!(cursor.position(), buf.len() as u64);
}

#[test]
fn applying_a_stream_collects_the_records_and_their_counts() {
    let mut test = TestSpec::create(vec![observations(3000), observations(30)]);
    let exists = |id: DocId| !id.is_multiple_of(3) && !id.is_multiple_of(5);
    let buf = collect(&test, exists);

    let mut reader = Cursor::new(&buf);
    let mut stats = GcApplyStats::default();
    for _ in 0..2 {
        assert_eq!(
            handle_composite_with(&mut reader, &mut test, &mut stats, true).unwrap(),
            HandleOutcome::Collected
        );
    }
    assert_eq!(
        handle_composite_with(&mut reader, &mut test, &mut stats, true).unwrap(),
        HandleOutcome::Done
    );

    let survivors = |docs: u64| (1..=docs).filter(|id| exists(*id)).count();
    for (index, docs) in test.indexes.iter().zip([3000, 30]) {
        assert_eq!(index.num_records(), survivors(docs));
        assert_eq!(index.counted_records(), survivors(docs) as u64);
        // `m0` held only documents divisible by three.
        assert_eq!(index.dictionary(0).unwrap().live_values(), 2);
    }
    assert_eq!(
        stats.records_removed,
        3000 - survivors(3000) + 30 - survivors(30)
    );
}

#[test]
fn a_stream_for_a_replaced_index_is_refused() {
    let mut test = TestSpec::create(vec![observations(300)]);
    let buf = collect(&test, |_| false);

    // The field now holds another index, as after the field was rebuilt.
    *test.indexes[0] = observations(300);

    let mut stats = GcApplyStats::default();
    let result = handle_composite_with(&mut Cursor::new(&buf), &mut test, &mut stats, true);
    assert!(matches!(result, Err(GcError::TargetGone(_))), "{result:?}");
    assert_eq!(test.indexes[0].num_records(), 300);
    assert_eq!(test.indexes[0].counted_records(), 300);
}
