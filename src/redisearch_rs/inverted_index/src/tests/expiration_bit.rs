/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Tests for the per-entry field-expiration bit, which is kept in the index's
//! per-block bitsets ([`InvertedIndex::expiration`], indexed by block and entry
//! ordinal) rather than inside the encoded entry. These tests exercise the
//! storage/round-trip layer directly by setting the bit on each record, so they
//! are agnostic to how producers derive it; they check that reads (sequential and
//! seek) and GC re-encoding recover the right bit per entry.

use crate::codec::{
    doc_ids_only::DocIdsOnly, fields_only::FieldsOnly, numeric::Numeric,
    raw_doc_ids_only::RawDocIdsOnly,
};
use crate::{IndexReader, InvertedIndex, RepairContext, index::ExpirationBits};
use ffi::{
    IndexFlags_Index_DocIdsOnly, IndexFlags_Index_StoreFieldFlags, IndexFlags_Index_StoreNumeric,
};
use index_result::RSIndexResult;
use pretty_assertions::assert_eq;
use rqe_core::DocId;

#[test]
fn bitset_set_and_get() {
    let mut bits = ExpirationBits::new();
    assert!(!bits.contains(0));
    assert!(bits.is_empty());
    bits.insert(3);
    bits.insert(10);
    assert!(!bits.is_empty());
    for ordinal in 0..16u16 {
        assert_eq!(
            bits.contains(ordinal),
            ordinal == 3 || ordinal == 10,
            "ordinal {ordinal}"
        );
    }
    // Ordinals beyond the grown bitset read as false.
    assert!(!bits.contains(1000));
}

/// A prefix keeps exactly the ordinals below its length, and allocates nothing when none is left.
#[test]
fn bitset_prefix() {
    let mut bits = ExpirationBits::new();
    for ordinal in [3, 10, 15, 16] {
        bits.insert(ordinal);
    }
    let held = |set: &ExpirationBits| (0..32u16).filter(|&o| set.contains(o)).collect::<Vec<_>>();
    assert_eq!(held(&bits.prefix(17)), vec![3, 10, 15, 16]);
    assert_eq!(held(&bits.prefix(16)), vec![3, 10, 15]);
    assert_eq!(held(&bits.prefix(11)), vec![3, 10]);
    assert_eq!(held(&bits.prefix(10)), vec![3]);
    assert_eq!(held(&bits.prefix(100)), vec![3, 10, 15, 16]);
    for entries in [0, 3] {
        let prefix = bits.prefix(entries);
        assert!(prefix.is_empty(), "prefix({entries})");
        assert_eq!(prefix.mem_usage(), 0, "prefix({entries})");
    }

    // A set shorter than the cut keeps every bit it has: its last byte lies wholly below it.
    let mut short = ExpirationBits::new();
    for ordinal in [3, 5] {
        short.insert(ordinal);
    }
    for entries in [16, 20] {
        assert_eq!(
            held(&short.prefix(entries)),
            vec![3, 5],
            "prefix({entries})"
        );
    }
}

/// An index whose entries never carry a field-level expiration never allocates the per-block
/// bitsets, whatever its number of blocks.
#[test]
fn no_expiration_allocates_nothing() {
    let mut ii = InvertedIndex::<Numeric>::new(IndexFlags_Index_StoreNumeric);
    let per_block = DocId::from(<Numeric as crate::Encoder>::RECOMMENDED_BLOCK_ENTRIES);
    for doc_id in 1..=3 * per_block {
        ii.add_record(&numeric(doc_id, false)).unwrap();
    }
    assert_eq!(ii.number_of_blocks(), 3);
    assert!(ii.expiration.is_empty());
    assert_eq!(ii.expiration_mem_usage(), 0);
}

/// The first entry with an expiration creates a bitset slot for every block, including the
/// earlier ones, and the growth it reports matches the index's memory usage.
#[test]
fn first_expiration_covers_earlier_blocks() {
    let mut ii = InvertedIndex::<Numeric>::new(IndexFlags_Index_StoreNumeric);
    let per_block = DocId::from(<Numeric as crate::Encoder>::RECOMMENDED_BLOCK_ENTRIES);
    let mut reported = ii.memory_usage();
    for doc_id in 1..=2 * per_block + 1 {
        let outcome = ii
            .add_record(&numeric(doc_id, doc_id == 2 * per_block + 1))
            .unwrap();
        reported += outcome.mem_growth as usize;
    }
    assert_eq!(ii.number_of_blocks(), 3);
    assert_eq!(ii.expiration.len(), 3);
    assert!(ii.expiration[..2].iter().all(ExpirationBits::is_empty));
    assert!(ii.expiration_bit(2, 0));
    assert_eq!(reported, ii.memory_usage());

    // Blocks added after that get a slot too.
    for doc_id in 2 * per_block + 2..=3 * per_block + 1 {
        reported += ii.add_record(&numeric(doc_id, false)).unwrap().mem_growth as usize;
    }
    assert_eq!(ii.number_of_blocks(), 4);
    assert_eq!(ii.expiration.len(), 4);
    assert_eq!(reported, ii.memory_usage());
}

/// Add records with the given (doc_id, has_expiration) and assert a sequential
/// read recovers both, for an encoder built from `build`.
fn assert_sequential_roundtrip<E: crate::Encoder + crate::Decoder>(
    flags: ffi::IndexFlags,
    entries: &[(DocId, bool)],
    build: impl Fn(DocId, bool) -> RSIndexResult<'static>,
) {
    let mut ii = InvertedIndex::<E>::new(flags);
    for &(doc_id, has_exp) in entries {
        ii.add_record(&build(doc_id, has_exp)).unwrap();
    }

    let mut reader = ii.reader();
    let mut result = build(0, false);
    for &(doc_id, has_exp) in entries {
        assert!(reader.next_record(&mut result).unwrap());
        assert_eq!(result.doc_id, doc_id);
        assert_eq!(
            result.has_field_expiration, has_exp,
            "expiration bit mismatch for doc {doc_id}"
        );
    }
    assert!(!reader.next_record(&mut result).unwrap());
}

#[test]
fn doc_ids_only_roundtrips_expiration_bit() {
    assert_sequential_roundtrip::<DocIdsOnly>(
        IndexFlags_Index_DocIdsOnly,
        &[(10, false), (11, true), (20, false), (21, true), (22, true)],
        |doc_id, has_exp| {
            RSIndexResult::build_virt()
                .doc_id(doc_id)
                .has_field_expiration(has_exp)
                .build()
        },
    );
}

#[test]
fn fields_only_roundtrips_expiration_bit() {
    assert_sequential_roundtrip::<FieldsOnly>(
        IndexFlags_Index_StoreFieldFlags,
        &[(5, true), (6, false), (100, true), (101, false)],
        |doc_id, has_exp| {
            RSIndexResult::build_term()
                .doc_id(doc_id)
                .field_mask(0b1)
                .has_field_expiration(has_exp)
                .build()
        },
    );
}

#[test]
fn numeric_roundtrips_expiration_bit() {
    assert_sequential_roundtrip::<Numeric>(
        IndexFlags_Index_StoreNumeric,
        &[(1, false), (2, true), (3, true), (50, false)],
        |doc_id, has_exp| {
            RSIndexResult::build_numeric(1.5)
                .doc_id(doc_id)
                .has_field_expiration(has_exp)
                .build()
        },
    );
}

#[test]
fn raw_doc_ids_only_roundtrips_and_seeks_with_expiration_bit() {
    // RawDocIdsOnly is the fixed-stride tag encoding whose `seek` does a binary
    // search; the reader must map the search's landed ordinal back to the bitset.
    let entries: &[(DocId, bool)] = &[
        (10, false),
        (12, true),
        (15, false),
        (18, true),
        (21, true),
        (30, false),
    ];
    assert_sequential_roundtrip::<RawDocIdsOnly>(
        IndexFlags_Index_DocIdsOnly,
        entries,
        |doc_id, has_exp| {
            RSIndexResult::build_virt()
                .doc_id(doc_id)
                .has_field_expiration(has_exp)
                .build()
        },
    );

    let mut ii = InvertedIndex::<RawDocIdsOnly>::new(IndexFlags_Index_DocIdsOnly);
    for &(doc_id, has_exp) in entries {
        let rec = RSIndexResult::build_virt()
            .doc_id(doc_id)
            .has_field_expiration(has_exp)
            .build();
        ii.add_record(&rec).unwrap();
    }
    for &(target, expected_doc, expected_exp) in &[
        (18u64, 18u64, true),
        (15, 15, false),
        (21, 21, true),
        (29, 30, false),
    ] {
        let mut reader = ii.reader();
        let mut result = RSIndexResult::build_virt().build();
        assert!(reader.seek_record(target, &mut result).unwrap());
        assert_eq!(result.doc_id, expected_doc, "seek({target}) doc id");
        assert_eq!(
            result.has_field_expiration, expected_exp,
            "seek({target}) expiration bit"
        );
    }
}

#[test]
fn expiration_bit_survives_block_split_on_delta_overflow() {
    // A delta that does not fit the encoder forces a new block, where the record
    // becomes the block's first entry (ordinal 0). Its expiration bit must be set
    // in the new block's bitset.
    let mut ii = InvertedIndex::<FieldsOnly>::new(IndexFlags_Index_StoreFieldFlags);
    ii.add_record(
        &RSIndexResult::build_term()
            .doc_id(1)
            .field_mask(0b1)
            .build(),
    )
    .unwrap();

    let big_doc_id: DocId = (1u64 << 32) + 5;
    let second = RSIndexResult::build_term()
        .doc_id(big_doc_id)
        .field_mask(0b1)
        .has_field_expiration(true)
        .build();
    ii.add_record(&second).unwrap();

    let mut reader = ii.reader();
    let mut result = RSIndexResult::build_term().build();

    assert!(reader.next_record(&mut result).unwrap());
    assert_eq!(result.doc_id, 1);
    assert!(!result.has_field_expiration);

    assert!(reader.next_record(&mut result).unwrap());
    assert_eq!(result.doc_id, big_doc_id);
    assert!(
        result.has_field_expiration,
        "expiration bit must survive the block split onto the new block's first entry"
    );
}

#[test]
fn expiration_bit_survives_gc() {
    // GC re-encodes surviving entries into fresh blocks; the per-entry bit must be
    // carried across the rebuild.
    let mut ii = InvertedIndex::<DocIdsOnly>::new(IndexFlags_Index_DocIdsOnly);
    let entries: &[(DocId, bool)] = &[
        (10, false),
        (11, true),
        (12, false),
        (13, true),
        (14, true),
        (15, false),
    ];
    for &(doc_id, has_exp) in entries {
        let rec = RSIndexResult::build_virt()
            .doc_id(doc_id)
            .has_field_expiration(has_exp)
            .build();
        ii.add_record(&rec).unwrap();
    }

    // Drop the even doc ids; keep 11(true), 13(true), 15(false).
    let delta = ii
        .scan_gc(
            |doc_id| doc_id % 2 == 1,
            None::<fn(&RSIndexResult, &RepairContext<'_>)>,
        )
        .expect("scan_gc ok")
        .expect("scan_gc found entries to remove");
    ii.apply_gc(delta);

    let mut reader = ii.reader();
    let mut result = RSIndexResult::build_virt().build();
    for &(doc_id, has_exp) in &[(11u64, true), (13, true), (15, false)] {
        assert!(reader.next_record(&mut result).unwrap());
        assert_eq!(result.doc_id, doc_id);
        assert_eq!(
            result.has_field_expiration, has_exp,
            "GC must preserve the expiration bit for doc {doc_id}"
        );
    }
    assert!(!reader.next_record(&mut result).unwrap());
}

#[test]
fn expiration_bits_survive_in_the_copied_prefix() {
    // The entries before the first dead one are copied as bytes rather than
    // re-encoded, so their bits must be copied too, at the same ordinals.
    let mut ii = InvertedIndex::<DocIdsOnly>::new(IndexFlags_Index_DocIdsOnly);
    let entries: &[(DocId, bool)] = &[
        (10, true),
        (11, false),
        (12, true),
        (13, false),
        (14, true),
        (15, false),
    ];
    for &(doc_id, has_exp) in entries {
        let rec = RSIndexResult::build_virt()
            .doc_id(doc_id)
            .has_field_expiration(has_exp)
            .build();
        ii.add_record(&rec).unwrap();
    }

    // Only 13 is gone: 10, 11 and 12 form the copied prefix, 14 and 15 follow it.
    let delta = ii
        .scan_gc(
            |doc_id| doc_id != 13,
            None::<fn(&RSIndexResult, &RepairContext<'_>)>,
        )
        .expect("scan_gc ok")
        .expect("scan_gc found an entry to remove");
    ii.apply_gc(delta);

    let mut reader = ii.reader();
    let mut result = RSIndexResult::build_virt().build();
    for &(doc_id, has_exp) in &[
        (10u64, true),
        (11, false),
        (12, true),
        (14, true),
        (15, false),
    ] {
        assert!(reader.next_record(&mut result).unwrap());
        assert_eq!(result.doc_id, doc_id);
        assert_eq!(
            result.has_field_expiration, has_exp,
            "GC must preserve the expiration bit for doc {doc_id}"
        );
    }
    assert!(!reader.next_record(&mut result).unwrap());
}

/// A scan of a GC snapshot carries the bits onto the survivors too, both the ones copied
/// before the first dead entry and the ones re-encoded after it.
#[test]
fn expiration_bit_survives_a_snapshot_scan() {
    let mut ii = InvertedIndex::<DocIdsOnly>::new(IndexFlags_Index_DocIdsOnly);
    let entries: &[(DocId, bool)] = &[(10, true), (11, false), (12, true), (13, true), (14, true)];
    for &(doc_id, has_exp) in entries {
        let rec = RSIndexResult::build_virt()
            .doc_id(doc_id)
            .has_field_expiration(has_exp)
            .build();
        ii.add_record(&rec).unwrap();
    }

    let live = |doc_id: DocId| doc_id != 13;
    let snapshot = ii
        .gc_snapshot(&live, crate::GcSnapshotScope::DirtyBlocks)
        .expect("doc 13 is gone");
    let delta = snapshot
        .scan_gc(live, None::<fn(&RSIndexResult, &RepairContext<'_>)>)
        .expect("scan_gc ok")
        .expect("scan_gc found entries to remove");
    ii.apply_gc(delta);

    let mut reader = ii.reader();
    let mut result = RSIndexResult::build_virt().build();
    for &(doc_id, has_exp) in &[(10u64, true), (11, false), (12, true), (14, true)] {
        assert!(reader.next_record(&mut result).unwrap());
        assert_eq!(result.doc_id, doc_id);
        assert_eq!(result.has_field_expiration, has_exp, "doc {doc_id}");
    }
    assert!(!reader.next_record(&mut result).unwrap());
}

/// Compacting a run of under-filled blocks keeps the bit of every entry it merges.
#[test]
fn expiration_bit_survives_block_compaction() {
    // `Dummy`'s small blocks keep the test quick under Miri; the bits live on the index,
    // not in the encoding, so the codec does not matter here.
    let mut ii = InvertedIndex::<super::Dummy>::new(IndexFlags_Index_DocIdsOnly);
    let per_block = DocId::from(<super::Dummy as crate::Encoder>::RECOMMENDED_BLOCK_ENTRIES);
    let has_exp = |doc_id: DocId| doc_id % per_block == 0;
    for doc_id in 1..=3 * per_block {
        let rec = RSIndexResult::build_virt()
            .doc_id(doc_id)
            .has_field_expiration(has_exp(doc_id))
            .build();
        ii.add_record(&rec).unwrap();
    }
    assert_eq!(ii.number_of_blocks(), 3);

    // The first two blocks keep one entry each, which fit one block; the one with the
    // bit moves to a new ordinal there.
    let live = |doc_id: DocId| doc_id == 1 || doc_id >= 2 * per_block;
    // The first cycle removes the dead entries block by block; the next packs the two
    // blocks it left under-filled.
    for _ in 0..2 {
        let delta = ii
            .scan_gc(live, None::<fn(&RSIndexResult, &RepairContext<'_>)>)
            .expect("scan_gc ok")
            .expect("scan_gc found work");
        ii.apply_gc(delta);
    }
    assert_eq!(
        ii.number_of_blocks(),
        2,
        "the first two blocks were compacted"
    );

    let mut reader = ii.reader();
    let mut result = RSIndexResult::build_virt().build();
    for doc_id in (1..=3 * per_block).filter(|&doc_id| live(doc_id)) {
        assert!(reader.next_record(&mut result).unwrap());
        assert_eq!(result.doc_id, doc_id);
        assert_eq!(result.has_field_expiration, has_exp(doc_id), "doc {doc_id}");
    }
    assert!(!reader.next_record(&mut result).unwrap());
}

/// Numeric record for `doc_id` with the given field-expiration bit.
fn numeric(doc_id: DocId, has_exp: bool) -> RSIndexResult<'static> {
    RSIndexResult::build_numeric(1.5)
        .doc_id(doc_id)
        .has_field_expiration(has_exp)
        .build()
}

/// Seeking within and across blocks reports each entry's bit whether or not its block has a
/// bitset, including blocks entered without one.
#[test]
fn numeric_seek_reports_expiration_bit_across_blocks() {
    let mut ii = InvertedIndex::<Numeric>::new(IndexFlags_Index_StoreNumeric);
    // Miri uses fewer full blocks; only the upper half needs expiration bitsets.
    let blocks = if cfg!(miri) { 4 } else { 6 };
    let per_block = DocId::from(<Numeric as crate::Encoder>::RECOMMENDED_BLOCK_ENTRIES);
    let last = blocks as DocId * per_block;
    let has_exp = |doc_id: DocId| doc_id > last / 2 && doc_id.is_multiple_of(3);
    for doc_id in 1..=last {
        ii.add_record(&numeric(doc_id, has_exp(doc_id))).unwrap();
    }
    assert_eq!(ii.number_of_blocks(), blocks);
    for i in 0..ii.number_of_blocks() {
        assert_eq!(
            ii.expiration[i].mem_usage() > 0,
            i >= blocks / 2,
            "bitset presence of block {i}"
        );
    }

    // Seeks within a block and into the next one, then the entry after each. The last doc is
    // included so the end of the index is checked too.
    let mut reader = ii.reader();
    let mut result = numeric(0, false);
    // Miri's smaller fixture would otherwise consume the final doc before the final seek.
    let end = if cfg!(miri) { last - 2 } else { last };
    for target in (1..=end).step_by(7).chain([last]) {
        assert!(reader.seek_record(target, &mut result).unwrap());
        assert_eq!(
            (result.doc_id, result.has_field_expiration),
            (target, has_exp(target)),
            "seek({target})"
        );
        if target < last {
            assert!(reader.next_record(&mut result).unwrap());
            assert_eq!(
                (result.doc_id, result.has_field_expiration),
                (target + 1, has_exp(target + 1)),
                "next after {target}"
            );
        } else {
            assert!(!reader.next_record(&mut result).unwrap(), "end of index");
        }
    }

    // Seeks that skip several blocks at once, through the binary search over block bounds.
    let mut reader = ii.reader();
    for target in [1, last / 2 + per_block + per_block / 2, last - 1] {
        assert!(reader.seek_record(target, &mut result).unwrap());
        assert_eq!(
            (result.doc_id, result.has_field_expiration),
            (target, has_exp(target)),
            "multi-block seek({target})"
        );
    }
}

/// GC keeps each untouched block's bitset aligned with its block when an earlier block is
/// deleted, reports the bitsets' heap change, and frees them once no entry with an expiration
/// survives.
#[test]
fn gc_realigns_and_drops_bitsets() {
    let mut ii = InvertedIndex::<Numeric>::new(IndexFlags_Index_StoreNumeric);
    let per_block = DocId::from(<Numeric as crate::Encoder>::RECOMMENDED_BLOCK_ENTRIES);
    // Three full blocks; only the last block's even docs have a TTL.
    let has_exp = |doc_id: DocId| doc_id > 2 * per_block && doc_id.is_multiple_of(2);
    for doc_id in 1..=3 * per_block {
        ii.add_record(&numeric(doc_id, has_exp(doc_id))).unwrap();
    }
    assert_eq!(ii.number_of_blocks(), 3);

    let gc = |ii: &mut InvertedIndex<Numeric>, exists: &dyn Fn(DocId) -> bool| {
        let before = ii.memory_usage();
        let delta = ii
            .scan_gc(exists, None::<fn(&RSIndexResult, &RepairContext<'_>)>)
            .unwrap()
            .expect("something to collect");
        let info = ii.apply_gc(delta);
        assert_eq!(
            before + info.bytes_allocated - info.bytes_freed,
            ii.memory_usage()
        );
    };

    // Delete the whole first block: the TTL block moves from index 2 to 1.
    gc(&mut ii, &|doc_id| doc_id > per_block);
    assert_eq!(ii.number_of_blocks(), 2);
    assert_eq!(ii.expiration.len(), 2);
    {
        let mut reader = ii.reader();
        let mut result = numeric(0, false);
        for doc_id in per_block + 1..=3 * per_block {
            assert!(reader.next_record(&mut result).unwrap());
            assert_eq!(
                (result.doc_id, result.has_field_expiration),
                (doc_id, has_exp(doc_id))
            );
        }
    }

    // Delete every doc with a TTL: the bitsets go away entirely.
    gc(&mut ii, &|doc_id| !has_exp(doc_id));
    assert!(ii.expiration.is_empty());
    assert_eq!(ii.expiration_mem_usage(), 0);
}

/// Scan, then write more records before applying, as the fork GC does when the parent keeps
/// indexing during the scan. Checks the memory accounting and every entry's bit after the apply.
fn gc_with_writes_after_scan(
    ii: &mut InvertedIndex<Numeric>,
    exists: impl Fn(DocId) -> bool,
    after_scan: &[(DocId, bool)],
) -> crate::GcApplyInfo {
    let delta = ii
        .scan_gc(&exists, None::<fn(&RSIndexResult, &RepairContext<'_>)>)
        .unwrap()
        .expect("something to collect");
    for &(doc_id, has_exp) in after_scan {
        ii.add_record(&numeric(doc_id, has_exp)).unwrap();
    }
    let before = ii.memory_usage();
    let info = ii.apply_gc(delta);
    assert_eq!(
        before + info.bytes_allocated - info.bytes_freed,
        ii.memory_usage()
    );
    assert!(ii.expiration.is_empty() || ii.expiration.len() == ii.number_of_blocks());
    info
}

/// A write into the last block after the scan makes GC skip that block's repair; the block
/// keeps its bitset, including the bit of the entry written after the scan.
#[test]
fn gc_keeps_bitset_of_last_block_written_after_scan() {
    let mut ii = InvertedIndex::<Numeric>::new(IndexFlags_Index_StoreNumeric);
    let per_block = DocId::from(<Numeric as crate::Encoder>::RECOMMENDED_BLOCK_ENTRIES);
    // One full block and a half-full last block, every third doc with a TTL.
    let last = per_block + per_block / 2;
    let has_exp = |doc_id: DocId| doc_id.is_multiple_of(3);
    for doc_id in 1..=last {
        ii.add_record(&numeric(doc_id, has_exp(doc_id))).unwrap();
    }
    assert_eq!(ii.number_of_blocks(), 2);

    // Collect even docs from both blocks, then append a doc with a TTL to the last block.
    let exists = |doc_id: DocId| doc_id % 2 == 1 || doc_id > last;
    let info = gc_with_writes_after_scan(&mut ii, exists, &[(last + 1, true)]);
    assert!(info.ignored_last_block);
    assert_eq!(ii.number_of_blocks(), 2);

    let mut reader = ii.reader();
    let mut result = numeric(0, false);
    let survivors = (1..=per_block)
        .filter(|&d| exists(d))
        .map(|d| (d, has_exp(d)))
        .chain((per_block + 1..=last).map(|d| (d, has_exp(d))))
        .chain([(last + 1, true)]);
    for expected in survivors {
        assert!(reader.next_record(&mut result).unwrap());
        assert_eq!((result.doc_id, result.has_field_expiration), expected);
    }
    assert!(!reader.next_record(&mut result).unwrap());
}

/// Blocks appended after the scan keep their bitsets, aligned with their blocks, while an
/// earlier block is deleted.
#[test]
fn gc_keeps_bitsets_of_blocks_appended_after_scan() {
    let mut ii = InvertedIndex::<Numeric>::new(IndexFlags_Index_StoreNumeric);
    let n = DocId::from(<Numeric as crate::Encoder>::RECOMMENDED_BLOCK_ENTRIES);
    // Miri opens sparse blocks via numeric delta overflow instead of filling them.
    let (per_block, stride) = if cfg!(miri) {
        (4, (1 << 56) + 4)
    } else {
        (n, n)
    };
    let docs = |block: DocId| (1..=per_block).map(move |id| block * stride + id);
    let has_exp = |doc_id: DocId| doc_id.is_multiple_of(3);
    for doc_id in (0..2).flat_map(docs) {
        ii.add_record(&numeric(doc_id, has_exp(doc_id))).unwrap();
    }
    assert_eq!(ii.number_of_blocks(), 2);

    let after_scan: Vec<_> = (2..4).flat_map(docs).map(|d| (d, has_exp(d))).collect();
    let info = gc_with_writes_after_scan(&mut ii, |doc_id| doc_id > per_block, &after_scan);
    assert!(!info.ignored_last_block);
    assert_eq!(ii.number_of_blocks(), 3);

    let mut reader = ii.reader();
    let mut result = numeric(0, false);
    for doc_id in (1..4).flat_map(docs) {
        assert!(reader.next_record(&mut result).unwrap());
        assert_eq!(
            (result.doc_id, result.has_field_expiration),
            (doc_id, has_exp(doc_id))
        );
    }
    assert!(!reader.next_record(&mut result).unwrap());
}

/// The first entry with an expiration lands in a block opened because its delta overflowed
/// the encoder, and the reported growth still matches the index's memory usage.
#[test]
fn expiration_mem_growth_on_delta_overflow_split() {
    let mut ii = InvertedIndex::<FieldsOnly>::new(IndexFlags_Index_StoreFieldFlags);
    let mut reported = ii.memory_usage();
    let records = [(1, false), ((1 << 32) + 5, true), ((1 << 33) + 10, true)];
    for (doc_id, has_exp) in records {
        let record = RSIndexResult::build_term()
            .doc_id(doc_id)
            .field_mask(0b1)
            .has_field_expiration(has_exp)
            .build();
        reported += ii.add_record(&record).unwrap().mem_growth as usize;
        assert_eq!(reported, ii.memory_usage(), "after doc {doc_id}");
    }
    assert_eq!(ii.number_of_blocks(), 3);
    assert_eq!(ii.expiration.len(), 3);
    assert!(ii.expiration[0].is_empty());
    assert!(ii.expiration_bit(1, 0));
    assert!(ii.expiration_bit(2, 0));
}

/// One block whose survivors no longer fit a single block once the entry between them is
/// collected: `b - a` and `c - b` fit the encoder's `u32` delta, `c - a` does not.
const SPLIT_DOCS: [(DocId, bool); 4] = [
    (1, true),
    ((1 << 31) + 1, false),
    ((1 << 32) + 1, true),
    ((1 << 32) + 2, false),
];

fn split_on_gc_index() -> InvertedIndex<FieldsOnly> {
    let mut ii = InvertedIndex::<FieldsOnly>::new(IndexFlags_Index_StoreFieldFlags);
    for (doc_id, has_exp) in SPLIT_DOCS {
        let record = RSIndexResult::build_term()
            .doc_id(doc_id)
            .field_mask(0b1)
            .has_field_expiration(has_exp)
            .build();
        ii.add_record(&record).unwrap();
    }
    assert_eq!(ii.number_of_blocks(), 1);
    ii
}

fn split_on_gc_scan(ii: &InvertedIndex<FieldsOnly>) -> crate::GcScanDelta {
    ii.scan_gc(
        |doc_id| doc_id != SPLIT_DOCS[1].0,
        None::<fn(&RSIndexResult, &RepairContext<'_>)>,
    )
    .unwrap()
    .expect("something to collect")
}

/// A repair that splits one block into several carries a bitset per new block, and applying
/// it keeps each survivor's bit.
#[test]
fn gc_replace_with_several_blocks_carries_their_bitsets() {
    let mut ii = split_on_gc_index();
    let delta = split_on_gc_scan(&ii);
    let [block_delta] = delta.deltas.as_slice() else {
        panic!("expected one block repair, got {:?}", delta.deltas);
    };
    let crate::gc::RepairType::Replace { blocks, .. } = &block_delta.repair else {
        panic!("expected a Replace, got {:?}", block_delta.repair);
    };
    let [(_, first_bits), (_, second_bits)] = blocks.as_slice() else {
        panic!("expected two new blocks, got {blocks:?}");
    };
    assert!(first_bits.contains(0));
    assert!(second_bits.contains(0) && !second_bits.contains(1));

    let before = ii.memory_usage();
    let info = ii.apply_gc(delta);
    assert_eq!(
        before + info.bytes_allocated - info.bytes_freed,
        ii.memory_usage()
    );
    assert_eq!(ii.number_of_blocks(), 2);
    assert_eq!(ii.expiration.len(), 2);

    let mut reader = ii.reader();
    let mut result = RSIndexResult::build_term().build();
    for (doc_id, has_exp) in [SPLIT_DOCS[0], SPLIT_DOCS[2], SPLIT_DOCS[3]] {
        assert!(reader.next_record(&mut result).unwrap());
        assert_eq!(
            (result.doc_id, result.has_field_expiration),
            (doc_id, has_exp)
        );
    }
    assert!(!reader.next_record(&mut result).unwrap());
}

/// The fork GC ships the scan's delta from the child to the parent with MessagePack, so the
/// bitsets of a `Replace` must survive the round trip.
#[test]
fn gc_delta_with_bitsets_roundtrips_through_messagepack() {
    use serde::{Deserialize, Serialize};

    let ii = split_on_gc_index();
    let delta = split_on_gc_scan(&ii);
    let mut bytes = Vec::new();
    delta
        .serialize(&mut rmp_serde::Serializer::new(&mut bytes))
        .unwrap();
    let decoded =
        crate::GcScanDelta::deserialize(&mut rmp_serde::Deserializer::new(bytes.as_slice()))
            .unwrap();
    assert_eq!(decoded, delta);
}
