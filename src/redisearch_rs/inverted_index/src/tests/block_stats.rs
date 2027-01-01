/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Tests for the per-block [`BlockStats`] that term postings written with [`DocStats`] keep:
//! that they cover every entry of their block on append, after a GC cycle under either policy
//! (the fork child's scan of the index, or the thread GC's scan of a snapshot), and after
//! writes that land between a scan and its apply; and that a reader passes over exactly the
//! blocks whose bound cannot reach a threshold.

use ffi::IndexFlags_Index_DocIdsOnly;
use index_result::RSIndexResult;
use pretty_assertions::assert_eq;
use query_types::scorers::BuiltInScorer;
use rqe_core::DocId;
use term_score_bound::TermBound;

use super::Dummy;
use crate::{
    BlockStats, DocStats, GcScanDelta, GcSnapshotScope, IndexReader, InvertedIndex, RepairContext,
    score_bound::{MinCompetitiveScore, TermBlockScoring},
};

/// Entries per block of [`Dummy`].
const PER_BLOCK: DocId = <Dummy as crate::Encoder>::RECOMMENDED_BLOCK_ENTRIES as DocId;

/// What doc `doc_id` was written with: a frequency, and statistics that differ per document
/// in every field.
fn posting(doc_id: DocId) -> (u32, DocStats) {
    let freq = (doc_id % 5 + 1) as u32;
    let doc = DocStats {
        doc_len: (doc_id * 7 % 11 + 10) as u32,
        max_term_freq: (doc_id * 3 % 7 + 5) as u32,
        score: (doc_id % 4) as f32 + 0.5,
    };
    (freq, doc)
}

fn write(ii: &mut InvertedIndex<Dummy>, doc_id: DocId, freq: u32, doc: &DocStats) {
    let rec = RSIndexResult::build_virt()
        .doc_id(doc_id)
        .frequency(freq)
        .build();
    ii.add_term_record(&rec, doc).unwrap();
}

/// An index holding docs `ids`, each written with [`posting`].
fn index_of(ids: impl IntoIterator<Item = DocId>) -> InvertedIndex<Dummy> {
    let mut ii = InvertedIndex::<Dummy>::new(IndexFlags_Index_DocIdsOnly);
    for doc_id in ids {
        let (freq, doc) = posting(doc_id);
        write(&mut ii, doc_id, freq, &doc);
    }
    ii
}

/// The tightest stats over docs `ids`.
fn exact(ids: impl IntoIterator<Item = DocId>) -> BlockStats {
    let mut stats = BlockStats::EMPTY;
    for doc_id in ids {
        let (freq, doc) = posting(doc_id);
        stats.include(freq, &doc);
    }
    stats
}

/// The doc IDs block `i` holds.
fn block_ids(ii: &InvertedIndex<Dummy>, i: usize) -> Vec<DocId> {
    let mut reader = ii.reader();
    let mut result = RSIndexResult::build_virt().build();
    let block = ii.block_ref(i).expect("the block exists");
    let mut ids = Vec::new();
    while reader.next_record(&mut result).unwrap() {
        if (block.first_doc_id..=block.last_doc_id).contains(&result.doc_id) {
            ids.push(result.doc_id);
        }
    }
    ids
}

/// Whether `stats` bound every doc of `ids`: the extremes hold each one's.
fn covers(stats: &BlockStats, ids: &[DocId]) -> bool {
    ids.iter().all(|&doc_id| {
        let (freq, doc) = posting(doc_id);
        freq <= stats.max_freq
            && doc.doc_len >= stats.min_doc_len
            && doc.max_term_freq >= stats.min_max_term_freq
            && doc.score <= stats.max_doc_score
    })
}

/// How a GC cycle scans the index: the fork child scans the index itself; the thread GC
/// copies the blocks under the read lock and scans the copy without it, then applies with
/// the liveness it scanned with, rescanning a last block that grew since.
#[derive(Debug, Clone, Copy)]
enum Policy {
    Fork,
    Thread,
}

const POLICIES: [Policy; 2] = [Policy::Fork, Policy::Thread];

fn scan(ii: &InvertedIndex<Dummy>, live: &impl Fn(DocId) -> bool, policy: Policy) -> GcScanDelta {
    let no_repair = None::<fn(&RSIndexResult, &RepairContext<'_>)>;
    match policy {
        Policy::Fork => ii.scan_gc(live, no_repair),
        Policy::Thread => ii
            .gc_snapshot(live, GcSnapshotScope::DirtyBlocks)
            .expect("something to collect")
            .scan_gc(live, no_repair),
    }
    .expect("scan_gc ok")
    .expect("scan_gc found work")
}

fn apply(
    ii: &mut InvertedIndex<Dummy>,
    delta: GcScanDelta,
    live: &impl Fn(DocId) -> bool,
    policy: Policy,
) -> crate::GcApplyInfo {
    match policy {
        Policy::Fork => ii.apply_gc(delta),
        Policy::Thread => ii.apply_gc_with(delta, Some(live as &dyn crate::DocLiveness)),
    }
}

#[test]
fn stats_are_the_extremes_of_their_blocks_entries() {
    let ii = index_of(1..=3 * PER_BLOCK + 1);
    assert_eq!(ii.number_of_blocks(), 4);
    for i in 0..ii.number_of_blocks() {
        assert_eq!(ii.block_stats(i), exact(block_ids(&ii, i)), "block {i}");
    }
}

#[test]
fn a_block_that_takes_a_posting_without_stats_knows_nothing_of_its_scores() {
    let mut ii = index_of(1..=PER_BLOCK + 1);
    ii.add_record(&RSIndexResult::build_virt().doc_id(PER_BLOCK + 2).build())
        .unwrap();
    assert_eq!(ii.block_stats(0), exact(1..=PER_BLOCK));
    assert_eq!(ii.block_stats(1), BlockStats::UNKNOWN);
}

#[test]
fn a_nan_score_bounds_as_infinity() {
    let mut ii = InvertedIndex::<Dummy>::new(IndexFlags_Index_DocIdsOnly);
    let doc = DocStats {
        doc_len: 3,
        max_term_freq: 2,
        score: f32::NAN,
    };
    write(&mut ii, 1, 1, &doc);
    write(&mut ii, 2, 1, &DocStats { score: 1.0, ..doc });
    assert_eq!(ii.block_stats(0).max_doc_score, f32::INFINITY);
}

#[test]
fn an_index_without_stats_keeps_no_side_array() {
    let mut ii = InvertedIndex::<Dummy>::new(IndexFlags_Index_DocIdsOnly);
    for doc_id in 1..=2 * PER_BLOCK {
        ii.add_record(&RSIndexResult::build_virt().doc_id(doc_id).build())
            .unwrap();
    }
    assert!(ii.extras.is_empty());
    assert_eq!(ii.extras_mem_usage(), 0);
}

/// A repaired block keeps the stats of the block it replaces, which cover its survivors, and
/// the blocks the cycle leaves alone keep theirs.
#[test]
fn gc_carries_the_stats_of_a_repaired_block_onto_its_survivors() {
    for policy in POLICIES {
        let mut ii = index_of(1..=3 * PER_BLOCK);
        let before: Vec<_> = (0..3).map(|i| ii.block_stats(i)).collect();
        // Collect one entry of the middle block.
        let live = |doc_id: DocId| doc_id != PER_BLOCK + 2;
        let delta = scan(&ii, &live, policy);
        apply(&mut ii, delta, &live, policy);

        assert_eq!(ii.number_of_blocks(), 3, "{policy:?}");
        for i in 0..3 {
            assert_eq!(ii.block_stats(i), before[i], "{policy:?} block {i}");
            assert!(covers(&ii.block_stats(i), &block_ids(&ii, i)), "{policy:?}");
        }
    }
}

/// Compacting a run of under-filled blocks gives the packed block the merged stats of the
/// run.
#[test]
fn gc_gives_a_compacted_block_the_merged_stats_of_its_run() {
    for policy in POLICIES {
        let mut ii = index_of(1..=3 * PER_BLOCK);
        let run = ii.block_stats(0).merge(ii.block_stats(1));
        // The first two blocks keep one entry each, which fit one block.
        let live = |doc_id: DocId| doc_id == 1 || doc_id >= 2 * PER_BLOCK;
        // The first cycle removes the dead entries block by block; the next packs the two
        // blocks it left under-filled.
        for _ in 0..2 {
            let delta = scan(&ii, &live, policy);
            apply(&mut ii, delta, &live, policy);
        }
        assert_eq!(ii.number_of_blocks(), 2, "{policy:?}");
        assert_eq!(ii.block_stats(0), run, "{policy:?}");
        assert!(covers(&ii.block_stats(0), &block_ids(&ii, 0)), "{policy:?}");
    }
}

/// A posting written into the last block between the scan and the apply raises the block's
/// stats, and they still cover it after the apply: the fork parent leaves the block as it is,
/// and the thread GC rescans it in place.
#[test]
fn gc_keeps_the_stats_of_a_last_block_written_after_the_scan() {
    for policy in POLICIES {
        let mut ii = index_of(1..=PER_BLOCK + 1);
        let live = |doc_id: DocId| doc_id != 1 && doc_id != PER_BLOCK + 1;
        let delta = scan(&ii, &live, policy);

        // Above every stat of the scanned entries.
        let late = DocStats {
            doc_len: 1,
            max_term_freq: 1,
            score: 100.0,
        };
        write(&mut ii, PER_BLOCK + 2, 50, &late);
        let info = apply(&mut ii, delta, &live, policy);

        match policy {
            Policy::Fork => assert!(info.ignored_last_block),
            Policy::Thread => assert!(info.rescanned_last_block),
        }
        let last = ii.number_of_blocks() - 1;
        let stats = ii.block_stats(last);
        assert_eq!(stats.max_freq, 50, "{policy:?}");
        assert_eq!(stats.max_doc_score, 100.0, "{policy:?}");
        assert_eq!(stats.min_doc_len, 1, "{policy:?}");
    }
}

/// Bounds blocks by DOCSCORE, whose bound of a block is its highest doc score.
fn docscore_scoring(list_bound: f64) -> TermBlockScoring {
    let bound = TermBound::new(BuiltInScorer::DocScore, 1.0, 1.0, 1.0).expect("usable");
    TermBlockScoring::new(bound, list_bound, 0.0)
}

/// An index of four blocks, the second and fourth scoring high.
fn hot_and_cold_blocks() -> InvertedIndex<Dummy> {
    let mut ii = InvertedIndex::<Dummy>::new(IndexFlags_Index_DocIdsOnly);
    for doc_id in 1..=4 * PER_BLOCK {
        let block = (doc_id - 1) / PER_BLOCK;
        let score = if block % 2 == 1 { 10.0 } else { 1.0 };
        let doc = DocStats {
            doc_len: 1,
            max_term_freq: 1,
            score,
        };
        write(&mut ii, doc_id, 1, &doc);
    }
    ii
}

fn ids_of_block(block: DocId) -> impl Iterator<Item = DocId> {
    block * PER_BLOCK + 1..=(block + 1) * PER_BLOCK
}

#[test]
fn a_thresholded_read_passes_over_exactly_the_blocks_that_cannot_reach_it() {
    let ii = hot_and_cold_blocks();
    let mut reader = ii.reader();
    reader.set_block_scoring(docscore_scoring(10.0));
    assert!(reader.reports_score_bounds());
    assert_eq!(reader.max_score(), 10.0);

    let min = MinCompetitiveScore::new(5.0).unwrap();
    let mut result = RSIndexResult::build_virt().build();
    let mut read = Vec::new();
    while reader.next_record_with_threshold(&mut result, min).unwrap() {
        assert_eq!(reader.current_record_max_score(), 10.0);
        read.push(result.doc_id);
    }
    let hot: Vec<_> = ids_of_block(1).chain(ids_of_block(3)).collect();
    assert_eq!(read, hot);
}

#[test]
fn a_thresholded_seek_passes_over_the_targets_block_when_it_cannot_reach_it() {
    let ii = hot_and_cold_blocks();
    let mut reader = ii.reader();
    reader.set_block_scoring(docscore_scoring(10.0));
    let min = MinCompetitiveScore::new(5.0).unwrap();
    let mut result = RSIndexResult::build_virt().build();

    // Into a cold block: lands on the next hot one.
    assert!(
        reader
            .seek_record_with_threshold(2 * PER_BLOCK + 1, &mut result, min)
            .unwrap()
    );
    assert_eq!(result.doc_id, 3 * PER_BLOCK + 1);
    let bound = reader.current_block_bound().expect("positioned");
    assert_eq!(bound.last_doc_id, 4 * PER_BLOCK);
    assert_eq!(bound.max_score, 10.0);

    // Into a hot block: lands on the target.
    let mut reader = ii.reader();
    reader.set_block_scoring(docscore_scoring(10.0));
    assert!(
        reader
            .seek_record_with_threshold(PER_BLOCK + 2, &mut result, min)
            .unwrap()
    );
    assert_eq!(result.doc_id, PER_BLOCK + 2);
}

/// A block's bound is never above the list's, and a score raised in place lifts the bound of
/// every block to it.
#[test]
fn a_block_bound_is_capped_by_the_list_and_raised_by_in_place_scores() {
    let ii = hot_and_cold_blocks();
    let bound = TermBound::new(BuiltInScorer::DocScore, 1.0, 1.0, 1.0).expect("usable");
    let mut reader = ii.reader();
    reader.set_block_scoring(TermBlockScoring::new(bound, 8.0, 4.0));
    let mut result = RSIndexResult::build_virt().build();
    assert!(reader.next_record(&mut result).unwrap());
    // A cold block, raised to 4.
    assert_eq!(reader.current_record_max_score(), 4.0);
    assert!(reader.seek_record(PER_BLOCK + 1, &mut result).unwrap());
    // A hot block, capped at 8.
    assert_eq!(reader.current_record_max_score(), 8.0);
}

#[test]
fn a_reader_reports_no_bound_before_it_reads_or_without_scoring() {
    let ii = hot_and_cold_blocks();
    let mut reader = ii.reader();
    assert!(!reader.reports_score_bounds());
    reader.set_block_scoring(docscore_scoring(10.0));
    assert_eq!(reader.current_block_bound(), None);
    assert_eq!(reader.current_record_max_score(), f64::INFINITY);
}

/// Entries appended to a last block the reader passed over without decoding are read with the
/// right base: the reader stands as if it had read the block's last entry.
#[test]
fn entries_appended_to_a_skipped_last_block_decode_from_its_last_entry() {
    let mut ii = InvertedIndex::<Dummy>::new(IndexFlags_Index_DocIdsOnly);
    let cold = DocStats {
        doc_len: 1,
        max_term_freq: 1,
        score: 1.0,
    };
    write(&mut ii, 1, 1, &cold);
    write(&mut ii, 2, 1, &cold);
    let min = MinCompetitiveScore::new(5.0).unwrap();
    let mut result = RSIndexResult::build_virt().build();
    {
        let mut reader = ii.reader();
        reader.set_block_scoring(docscore_scoring(10.0));
        assert!(!reader.next_record_with_threshold(&mut result, min).unwrap());
        // Stands after the block's last entry, as a plain read to the end would.
        let mut plain = ii.reader();
        while plain.next_record(&mut result).unwrap() {}
        assert_eq!(
            (reader.last_doc_id, reader.entry_in_block),
            (plain.last_doc_id, plain.entry_in_block)
        );
    }
}

/// The `maxTermFreq` of every doc of [`freqs_index`].
const FREQS_MAX_TERM_FREQ: u32 = 10;

/// An index of term postings that decode their frequency, one block of docs `1..=count`, with
/// `freq(doc_id)` and the same doc statistics for every doc.
fn freqs_index(
    count: DocId,
    freq: impl Fn(DocId) -> u32,
) -> InvertedIndex<crate::freqs_only::FreqsOnly> {
    let mut ii =
        InvertedIndex::<crate::freqs_only::FreqsOnly>::new(ffi::IndexFlags_Index_StoreFreqs);
    let doc = DocStats {
        doc_len: 100,
        max_term_freq: FREQS_MAX_TERM_FREQ,
        score: 1.0,
    };
    for doc_id in 1..=count {
        let rec = RSIndexResult::build_virt()
            .doc_id(doc_id)
            .frequency(freq(doc_id))
            .build();
        ii.add_term_record(&rec, &doc).unwrap();
    }
    assert_eq!(ii.number_of_blocks(), 1);
    ii
}

/// Bounds postings by `TFIDF` with an idf and weight of 1: with every doc's `maxTermFreq` at
/// [`FREQS_MAX_TERM_FREQ`], a posting with frequency `f` is bounded by `f / 10`.
fn tfidf_scoring() -> TermBlockScoring {
    let bound = TermBound::new(BuiltInScorer::TfIdf, 1.0, 1.0, 1.0).expect("usable");
    TermBlockScoring::new(bound, f64::INFINITY, 0.0)
}

/// Every tenth doc has frequency 8, the others 1.
fn strong_every_tenth(doc_id: DocId) -> u32 {
    if doc_id.is_multiple_of(10) { 8 } else { 1 }
}

#[test]
fn a_thresholded_read_passes_over_the_postings_of_a_competitive_block_that_cannot_reach_it() {
    let ii = freqs_index(50, strong_every_tenth);
    let mut reader = ii.reader();
    reader.set_block_scoring(tfidf_scoring());

    let min = MinCompetitiveScore::new(0.5).unwrap();
    let mut result = RSIndexResult::build_virt().build();
    let mut read = Vec::new();
    while reader.next_record_with_threshold(&mut result, min).unwrap() {
        // Each record is bounded by its own frequency, its block by the highest.
        assert_eq!(reader.current_record_max_score(), 0.8);
        assert_eq!(reader.current_block_bound().unwrap().max_score, 0.8);
        read.push(result.doc_id);
    }
    assert_eq!(read, [10, 20, 30, 40, 50]);

    // A plain read reports each record's own bound.
    let mut reader = ii.reader();
    reader.set_block_scoring(tfidf_scoring());
    assert!(reader.next_record(&mut result).unwrap());
    assert_eq!(reader.current_record_max_score(), 0.1);
}

#[test]
fn a_thresholded_seek_onto_a_posting_that_cannot_reach_it_lands_on_the_next_that_can() {
    let ii = freqs_index(50, strong_every_tenth);
    let mut reader = ii.reader();
    reader.set_block_scoring(tfidf_scoring());
    let min = MinCompetitiveScore::new(0.5).unwrap();
    let mut result = RSIndexResult::build_virt().build();

    assert!(
        reader
            .seek_record_with_threshold(11, &mut result, min)
            .unwrap()
    );
    assert_eq!(result.doc_id, 20);
    assert!(
        reader
            .seek_record_with_threshold(30, &mut result, min)
            .unwrap()
    );
    assert_eq!(result.doc_id, 30);
}

/// The bound a reader keeps for its block is dropped once a write appends to the block, so a
/// posting appended while the reader is parked is covered by the block bound reported after.
#[test]
#[cfg_attr(miri, ignore = "the memory hack below raises error in miri")]
fn a_kept_block_bound_covers_a_posting_appended_to_the_block() {
    let mut ii = freqs_index(2, |_| 1);
    // Spare capacity up front, so the append below cannot move the buffer.
    crate::test_utils::reserve_block_buffer(&mut ii, 0, 128);

    // SAFETY: mirrors a suspended cursor — the reader is parked and untouched while the index is
    // written to. The write only appends into the block's spare capacity, leaving the
    // `InvertedIndex` itself in place.
    let ii_ptr = &raw mut ii;

    let mut reader = ii.reader();
    reader.set_block_scoring(tfidf_scoring());
    let min = MinCompetitiveScore::new(0.05).unwrap();
    let mut result = RSIndexResult::build_virt().build();
    assert!(reader.next_record_with_threshold(&mut result, min).unwrap());
    assert_eq!(reader.current_block_bound().unwrap().max_score, 0.1);

    let doc = DocStats {
        doc_len: 100,
        max_term_freq: FREQS_MAX_TERM_FREQ,
        score: 1.0,
    };
    let rec = RSIndexResult::build_virt().doc_id(3).frequency(9).build();
    // SAFETY: see the `ii_ptr` construction above.
    unsafe { (*ii_ptr).add_term_record(&rec, &doc).unwrap() };

    assert_eq!(reader.current_block_bound().unwrap().max_score, 0.9);
}
