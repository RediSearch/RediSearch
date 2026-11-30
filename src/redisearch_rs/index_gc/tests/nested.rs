/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Tests for the NESTED GC scanner: what the fork child writes, how the parent applies it, and a
//! full thread GC cycle.

// Every test builds a synthetic spec, which needs C functions miri cannot run.
#![cfg(not(miri))]

use std::ffi::CStr;
use std::io::Cursor;
use std::mem::{self, ManuallyDrop};

use deleted_docs::DeletedDocs;
use dict::{KeysDictType, MissingFieldDictType, OwnedDict};
use field_spec::{FieldSpecBuilder, FieldSpecType};
use index_gc::fork::wire::deserialize;
use index_gc::scanners::nested::{
    NestedBatch, NestedCursor, apply_nested_batch, collect_nested, scan_nested_after,
};
use index_gc::spec_access::SpecWriteAccess;
use index_gc::stats::GcStatsSink;
use index_gc::thread::{SpecLockAccess, run_cycle};
use index_gc::{GcApplyStats, GcError};
use index_spec::{IndexSpecReadGuard, IndexSpecWriteGuard};
use inverted_index::DocId;
use nested_index::{Element, FloatCompression, NestedIndex, TagLevel, TerminalKind, TerminalValue};

// Link both Rust-provided and C-provided symbols
extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

/// Documents `1..=DOCS` hold one element per color of `COLORS`, with the document's number as
/// the price, so every color's posting list holds every document.
const DOCS: u64 = 3000;
const COLORS: [&[u8]; 3] = [b"red", b"green", b"blue"];

fn new_index() -> NestedIndex {
    NestedIndex::new(
        vec![TagLevel::new()],
        TerminalKind::Numeric(FloatCompression::Off),
    )
    .unwrap()
}

/// Index document `doc` into `index`, returning the bytes indexing reported.
fn add(index: &mut NestedIndex, doc: DocId, colors: &[&[u8]]) -> i64 {
    let paths: Vec<[&[u8]; 1]> = colors.iter().map(|c| [*c]).collect();
    let elements: Vec<Element<'_>> = paths
        .iter()
        .map(|path| Element {
            path,
            value: TerminalValue::Numeric(doc as f64),
        })
        .collect();
    index.index_document(doc, &elements).unwrap().size_delta
}

/// A spec whose fields are NESTED fields (or, for `None`, a TAG field with no index).
struct TestSpec {
    spec: ffi::IndexSpec,
    field_specs: Vec<ffi::FieldSpec>,
    _keys_dict: OwnedDict<KeysDictType>,
    _missing_dict: OwnedDict<MissingFieldDictType>,
    /// The bytes indexing reported for each NESTED field.
    indexed_bytes: Vec<i64>,
}

impl TestSpec {
    /// Each `Some(docs)` field indexes the documents `1..=docs`; `gone` are the deleted
    /// documents the thread GC consults.
    fn create(fields: &[Option<u64>], gone: &[DocId]) -> Self {
        let mut indexed_bytes = Vec::new();
        let mut field_specs: Vec<ffi::FieldSpec> = fields
            .iter()
            .enumerate()
            .map(|(i, docs)| {
                let name: &'static CStr = [c"a", c"b", c"c"][i];
                let Some(docs) = docs else {
                    return FieldSpecBuilder::new(name)
                        .with_types(FieldSpecType::Tag.into())
                        .finish();
                };
                let mut fs = FieldSpecBuilder::new(name)
                    .with_types(FieldSpecType::Nested.into())
                    .finish();
                let mut index = new_index();
                let mut bytes = 0;
                for doc in 1..=*docs {
                    bytes += add(&mut index, doc, &COLORS);
                }
                indexed_bytes.push(bytes);
                fs.__bindgen_anon_1.nestedOpts.nestedIndex = Box::into_raw(Box::new(index)).cast();
                fs
            })
            .collect();

        // SAFETY: a zeroed IndexSpec is valid for what the scanners read; the fields, dicts,
        // terms trie and deleted set are set below.
        let mut spec: ffi::IndexSpec = unsafe { mem::zeroed() };
        spec.fields = field_specs.as_mut_ptr();
        spec.numFields = field_specs.len() as u16;
        // Applying subtracts from these counters.
        spec.stats.numRecords = 1_000_000_000;
        spec.stats.invertedSize = 1_000_000_000;
        let keys_dict = OwnedDict::<KeysDictType>::create();
        let missing_dict = OwnedDict::<MissingFieldDictType>::create();
        spec.keysDict = keys_dict.as_mut_ptr();
        spec.missing.indexes = missing_dict.as_mut_ptr();
        // SAFETY: `NewTrie` returns a fresh, valid, empty terms trie.
        spec.terms = unsafe { ffi::NewTrie(None, ffi::TrieSortMode_Trie_Sort_Lex) };
        spec.docs.deletedDocs =
            Box::into_raw(Box::new(DeletedDocs::from_ids(gone.iter().copied()))).cast();

        Self {
            spec,
            field_specs,
            _keys_dict: keys_dict,
            _missing_dict: missing_dict,
            indexed_bytes,
        }
    }

    fn index(&self, field: usize) -> &NestedIndex {
        // SAFETY: `create` made every field it is asked about a NESTED field.
        let ptr = unsafe {
            self.field_specs[field]
                .__bindgen_anon_1
                .nestedOpts
                .nestedIndex
        };
        // SAFETY: `create` stored a boxed index in every NESTED field.
        unsafe { &*ptr.cast::<NestedIndex>() }
    }

    fn index_mut(&mut self, field: usize) -> &mut NestedIndex {
        // SAFETY: as in `index`.
        let ptr = unsafe {
            self.field_specs[field]
                .__bindgen_anon_1
                .nestedOpts
                .nestedIndex
        };
        // SAFETY: as in `index`, and the fixture is borrowed exclusively.
        unsafe { &mut *ptr.cast::<NestedIndex>() }
    }

    fn read_guard(&self) -> ManuallyDrop<IndexSpecReadGuard<'_>> {
        // SAFETY: `spec` outlives the guard, and the single-threaded test does not mutate it
        // while the guard is held.
        unsafe { IndexSpecReadGuard::from_locked(&self.spec) }
    }

    fn write_guard(&mut self) -> ManuallyDrop<IndexSpecWriteGuard<'_>> {
        // SAFETY: the test owns the fixture exclusively.
        unsafe { IndexSpecWriteGuard::from_locked_mut(&mut self.spec) }
    }

    /// The fork child's output, decoded the way the parent decodes it.
    fn collect(&self, gone: impl Fn(DocId) -> bool) -> Vec<NestedBatch> {
        let mut buf = Vec::new();
        collect_nested(&mut buf, &self.read_guard(), |id: DocId| !gone(id)).unwrap();
        let mut cursor = Cursor::new(&buf);
        let mut batches = Vec::new();
        while let Some(batch) =
            deserialize::<Option<NestedBatch>>(&mut cursor, "decoding nested batch").unwrap()
        {
            batches.push(batch);
        }
        assert_eq!(
            cursor.position(),
            buf.len() as u64,
            "bytes after the end marker"
        );
        batches
    }
}

impl SpecWriteAccess for TestSpec {
    fn with_write<T>(
        &mut self,
        apply: impl FnOnce(&mut IndexSpecWriteGuard<'_>) -> Result<T, GcError>,
    ) -> Result<T, GcError> {
        apply(&mut self.write_guard())
    }
}

impl SpecLockAccess for TestSpec {
    fn with_read<T>(
        &mut self,
        scan: impl FnOnce(&IndexSpecReadGuard<'_>) -> T,
    ) -> Result<T, GcError> {
        Ok(scan(&self.read_guard()))
    }
}

impl Drop for TestSpec {
    fn drop(&mut self) {
        // SAFETY: `create` made this trie and boxed this set; nothing else frees them.
        unsafe { ffi::TrieType_Free(self.spec.terms.cast()) };
        // SAFETY: as above.
        unsafe {
            drop(Box::from_raw(
                self.spec.docs.deletedDocs.cast::<DeletedDocs>(),
            ))
        };
        for fs in &self.field_specs {
            let is_nested = fs.types() & ffi::FieldType_INDEXFLD_T_NESTED != 0;
            // SAFETY: read only for NESTED fields, whose active member it is.
            let index = if is_nested {
                unsafe { fs.__bindgen_anon_1.nestedOpts.nestedIndex }
            } else {
                std::ptr::null_mut()
            };
            if !index.is_null() {
                // SAFETY: `create` boxed this index.
                drop(unsafe { Box::from_raw(index.cast::<NestedIndex>()) });
            }
            // SAFETY: `FieldSpecBuilder::new` made one owned name per field.
            unsafe { ffi::HiddenString_Free(fs.fieldName, true) };
        }
    }
}

#[derive(Default)]
struct Recorder(GcApplyStats);

impl GcStatsSink for Recorder {
    fn record(&mut self, stats: &GcApplyStats) {
        self.0.record(*stats);
    }
}

#[test]
fn nothing_gone_writes_only_the_end_marker() {
    let test = TestSpec::create(&[None, Some(DOCS)], &[]);
    assert!(test.collect(|_| false).is_empty());
}

#[test]
fn every_dead_pair_travels_with_its_field() {
    let test = TestSpec::create(&[None, Some(DOCS), Some(10)], &[]);
    let batches = test.collect(|doc| doc % 4 == 0);
    assert!(batches.iter().all(|b| matches!(b.field_index, 1 | 2)));
    let dead_in = |field| -> usize {
        batches
            .iter()
            .filter(|b| b.field_index == field)
            .flat_map(|b| &b.deltas)
            .map(|d| d.num_dead())
            .sum()
    };
    assert_eq!(dead_in(1), COLORS.len() * (DOCS as usize / 4));
    assert_eq!(dead_in(2), COLORS.len() * 2);
}

#[test]
fn applying_reports_the_records_and_bytes_indexing_counted() {
    let mut test = TestSpec::create(&[Some(DOCS)], &[]);
    let paths = test.index(0).num_paths();
    let mut total = GcApplyStats::default();
    for batch in test.collect(|_| true) {
        total.record(apply_nested_batch(batch, &mut test.write_guard()).unwrap());
    }
    assert_eq!(total.records_removed, COLORS.len() * DOCS as usize);
    assert_eq!(total.bytes_collected as i64, test.indexed_bytes[0]);
    assert_eq!((total.blocks_denied, total.block_count_delta), (0, 0));
    assert_eq!(test.index(0).num_records(), 0);
    assert_eq!(paths, COLORS.len());
    assert_eq!(test.index(0).num_paths(), 0, "emptied prefixes are dropped");
}

#[test]
fn a_leaf_that_changed_since_the_scan_is_counted_denied() {
    let mut test = TestSpec::create(&[Some(DOCS)], &[]);
    let batches = test.collect(|doc| doc % 5 == 0);
    // Collection by another cycle in between rewrites the leaves the scan read.
    test.index_mut(0).collect_garbage(&|doc: u64| doc % 5 != 1);
    let records = test.index(0).num_records();
    let mut denied = 0;
    for batch in batches {
        let stats = apply_nested_batch(batch, &mut test.write_guard()).unwrap();
        assert_eq!(stats.records_removed, 0);
        denied += stats.blocks_denied;
    }
    assert!(denied > 0);
    assert_eq!(test.index(0).num_records(), records);
}

#[test]
fn a_message_for_a_field_that_is_not_nested_is_rejected() {
    let mut test = TestSpec::create(&[None, Some(DOCS)], &[]);
    let mut batch = test.collect(|doc| doc == 1).remove(0);
    batch.field_index = 0;
    assert!(matches!(
        apply_nested_batch(batch, &mut test.write_guard()),
        Err(GcError::TargetGone(_))
    ));
}

#[test]
fn the_thread_walk_resumes_after_the_last_prefix_it_visited() {
    let test = TestSpec::create(&[Some(10), None, Some(10)], &[]);
    let live = |id: DocId| id != 2;
    let mut cursor = NestedCursor::default();
    let mut found = Vec::new();
    let mut rounds = 0;
    // Stop after every prefix: two fields of three prefixes each.
    while scan_nested_after(&test.read_guard(), &mut cursor, live, || true, &mut found) {
        rounds += 1;
    }
    assert!(rounds > 1, "the walk stopped between prefixes");
    let entries: Vec<_> = found
        .into_iter()
        .map(|s| s.scan(live).expect("every list holds document 2"))
        .map(|e| (e.field_index, e.delta.prefix))
        .collect();
    assert_eq!(entries.len(), 6);
    assert_eq!(entries.iter().filter(|(f, _)| *f == 0).count(), 3);
    assert_eq!(entries.iter().filter(|(f, _)| *f == 2).count(), 3);
    assert!(
        entries.windows(2).all(|w| w[0] < w[1]),
        "field, then key order"
    );
}

#[test]
fn a_thread_gc_cycle_collects_every_nested_field_and_prunes_the_ids() {
    let gone: Vec<DocId> = (1..=DOCS).filter(|d| d % 3 == 0).collect();
    let mut test = TestSpec::create(&[Some(DOCS), None, Some(DOCS)], &gone);
    let mut recorder = Recorder::default();
    let report = run_cycle(&mut test, &mut recorder, true).unwrap();
    for field in [0, 2] {
        let index = test.index(field);
        assert_eq!(
            index.num_records(),
            COLORS.len() * (DOCS as usize - gone.len()),
            "field {field}"
        );
        assert_eq!(index.num_paths(), COLORS.len());
    }
    assert_eq!(recorder.0.records_removed, 2 * COLORS.len() * gone.len());
    assert_eq!(recorder.0.blocks_denied, 0);
    assert_eq!(report.retained, 0);
    assert_eq!(report.pruned, gone.len() as u64);
}

/// A spec that lets another cycle's collection run between a cycle's scan and its apply, by
/// collecting `also_gone` from field 0 right after the `nth` read hold.
struct Interfered {
    test: TestSpec,
    nth: usize,
    reads: usize,
    also_gone: fn(DocId) -> bool,
}

impl SpecWriteAccess for Interfered {
    fn with_write<T>(
        &mut self,
        apply: impl FnOnce(&mut IndexSpecWriteGuard<'_>) -> Result<T, GcError>,
    ) -> Result<T, GcError> {
        self.test.with_write(apply)
    }
}

impl SpecLockAccess for Interfered {
    fn with_read<T>(
        &mut self,
        scan: impl FnOnce(&IndexSpecReadGuard<'_>) -> T,
    ) -> Result<T, GcError> {
        let scanned = self.test.with_read(scan)?;
        self.reads += 1;
        if self.reads == self.nth {
            let gone = self.also_gone;
            self.test
                .index_mut(0)
                .collect_garbage(&|doc: u64| !gone(doc));
        }
        Ok(scanned)
    }
}

#[test]
fn a_thread_cycle_keeps_the_ids_of_leaves_that_changed_before_their_apply() {
    let gone: Vec<DocId> = (1..=DOCS).filter(|d| d % 3 == 0).collect();
    // The deleted set, then terms, numeric trees, tags and sparse vectors take one hold each on
    // a spec with none of them, so the NESTED scan's first hold is the sixth.
    let mut spec = Interfered {
        test: TestSpec::create(&[Some(DOCS)], &gone),
        nth: 6,
        reads: 0,
        also_gone: |doc| doc % 6 == 0,
    };
    let mut recorder = Recorder::default();
    let report = run_cycle(&mut spec, &mut recorder, true).unwrap();
    assert!(recorder.0.blocks_denied > 0, "the leaves were rewritten");
    assert_eq!(report.pruned, 0);
    assert_eq!(report.retained, gone.len() as u64);
    // What the interfering collection took was the only thing removed.
    assert_eq!(
        spec.test.index(0).num_records(),
        COLORS.len() * (DOCS as usize - DOCS as usize / 6)
    );

    // Nothing interferes with the next cycle, which finds what was left and prunes every ID.
    spec.nth = usize::MAX;
    let mut recorder = Recorder::default();
    let report = run_cycle(&mut spec, &mut recorder, true).unwrap();
    assert_eq!(recorder.0.blocks_denied, 0);
    assert_eq!(report.retained, 0);
    assert_eq!(report.pruned, gone.len() as u64);
    assert_eq!(
        spec.test.index(0).num_records(),
        COLORS.len() * (DOCS as usize - gone.len())
    );
}
