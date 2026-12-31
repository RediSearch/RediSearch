/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Consume borrowed text windows through the C collector interface.

use std::{ffi::c_void, slice};

use ffi::{
    IndexFlags_Index_StoreFieldFlags, IndexFlags_Index_StoreFreqs,
    IndexFlags_Index_StoreTermOffsets,
};
use index_result::{RSOffsetSlice, RSQueryTerm, RSTermRecord};
use inverted_index::{
    FilterMaskReader, InvertedIndex, WINDOW_WORDS,
    full::Full,
    test_utils::{TestTermRecord, overwrite_block_buffer},
};
use iterators_ffi::text_batch::{
    QueryIterator_DrainText, TEXT_BATCH_IDS, TextBatchStatus, TextBatchView,
};
use query_types::QueryNodeType;
use rqe_core::DocId;
use rqe_iterators::{
    NoOpChecker, RQEIterator, Term, c2rust::CRQEIterator, score_bound::BoundComposition,
    text_batch::MAX_TERMS, union_opaque::build_union,
};
use rqe_iterators_test_utils::MockContext;

extern crate redisearch_rs;
redis_mock::mock_or_stub_missing_redis_c_symbols!();

const WIDTH: DocId = TEXT_BATCH_IDS as DocId;

/// Encode postings in the field selected by the collector fixture.
fn index(rows: impl IntoIterator<Item = (DocId, u32)>) -> InvertedIndex<Full> {
    let mut index = InvertedIndex::new(
        IndexFlags_Index_StoreFieldFlags
            | IndexFlags_Index_StoreFreqs
            | IndexFlags_Index_StoreTermOffsets,
    );
    for (id, freq) in rows {
        index
            .add_record(&TestTermRecord::new(id, 1, freq, &[]).record)
            .unwrap();
    }
    index
}

/// Which callback interrupts the drain.
#[derive(Default)]
enum Stop {
    /// Consume every window.
    #[default]
    Never,
    /// Fail the first poll, before a window is delivered.
    OnPoll,
    /// Stop on the first poll after a successful visit.
    AfterFirstWindow,
    /// Stop as soon as a window is delivered.
    OnVisit,
}

/// A candidate and its contributing slots, frequencies and IDFs in addition order.
type Row = (DocId, Vec<(u8, u32, f64)>);

/// The caller owns the observed values after all window pointers have expired.
#[derive(Default)]
struct Collector {
    /// Policy for the two callbacks.
    stop: Stop,
    /// Scores to return from successive visits. Leave the output untouched once exhausted.
    floors: Vec<f64>,
    /// Number of times the reader checked for cancellation.
    polls: usize,
    /// Base of each delivered window.
    starts: Vec<DocId>,
    /// All candidates decoded from the view.
    rows: Vec<Row>,
    /// Candidates selected for scoring by the separate competitive mask.
    competitive: Vec<DocId>,
}

/// Check the pointer conditions visible to the test callbacks.
#[track_caller]
fn debug_assert_pointer<T>(ptr: *const T) {
    debug_assert!(!ptr.is_null() && ptr.is_aligned());
}

/// Record a reader poll.
///
/// # Safety
///
/// 1. `ctx` points to an initialized, aligned [`Collector`] [valid] for exclusive access.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe extern "C" fn should_stop(ctx: *mut c_void) -> bool {
    debug_assert_pointer(ctx.cast::<Collector>());
    // SAFETY: 1. Only this callback holds the caller's collector during this poll.
    let collector = unsafe { ctx.cast::<Collector>().as_mut() }.unwrap();
    collector.polls += 1;
    match collector.stop {
        Stop::OnPoll => true,
        Stop::AfterFirstWindow => !collector.starts.is_empty(),
        Stop::Never | Stop::OnVisit => false,
    }
}

/// Interpret the masks and inclusive contributor spans as a C scorer would.
///
/// # Safety
///
/// 1. `ctx` meets [`should_stop`]'s requirements.
/// 2. `view` and its arrays are [valid], aligned, initialized and shared for this call,
///    with lengths and slot indices as specified by [`TextBatchView`].
/// 3. `next_floor` is aligned and [valid] for an exclusive write of one [`f64`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe extern "C" fn visit(
    ctx: *mut c_void,
    view: *const TextBatchView,
    next_floor: *mut f64,
) -> bool {
    debug_assert_pointer(ctx.cast::<Collector>());
    debug_assert_pointer(view);
    // SAFETY: 1. The caller's collector is exclusively lent to this visit.
    let collector = unsafe { ctx.cast::<Collector>().as_mut() }.unwrap();
    // SAFETY: 2. This shared borrow ends before the next read can reuse the window.
    let view = unsafe { view.as_ref() }.unwrap();
    if let Some(&floor) = collector.floors.get(collector.starts.len()) {
        debug_assert_pointer(next_floor);
        // SAFETY: 3. The drain lends this visit its own exclusive output slot.
        unsafe { next_floor.write(floor) };
    }
    collector.starts.push(view.start);
    debug_assert_pointer(view.mask);
    // SAFETY: 2. The union mask spans one complete window.
    let mask = unsafe { slice::from_raw_parts(view.mask, WINDOW_WORDS) };
    debug_assert_pointer(view.competitive);
    // SAFETY: 2. The competitive mask spans the same window as the union mask.
    let competitive = unsafe { slice::from_raw_parts(view.competitive, WINDOW_WORDS) };
    debug_assert_pointer(view.terms);
    // SAFETY: 2. Each descriptor count covers an initialized, contiguous prefix.
    let terms = unsafe { slice::from_raw_parts(view.terms, view.num_terms) };
    debug_assert_pointer(view.orders);
    // SAFETY: 2. The order descriptors have their own contiguous prefix for this window.
    let orders = unsafe { slice::from_raw_parts(view.orders, view.num_orders) };
    for (word, &bits) in mask.iter().enumerate() {
        let mut bits = bits;
        while bits != 0 {
            let bit = bits.trailing_zeros();
            bits &= bits - 1;
            let offset = word * u64::BITS as usize + bit as usize;
            let id = view.start + offset as DocId;
            if competitive[word] & (1 << bit) != 0 {
                collector.competitive.push(id);
            }
            let order = orders.iter().find(|order| id <= order.through).unwrap();
            debug_assert_pointer(order.slots);
            // SAFETY: 2. The order owns this initialized prefix for the duration of the visit.
            let slots = unsafe { slice::from_raw_parts(order.slots, order.len) };
            let mut contributors = Vec::new();
            for &slot in slots {
                let term = &terms[usize::from(slot)];
                debug_assert_pointer(term.mask);
                // SAFETY: 2. Every term mask has the same word count as the union mask.
                let membership = unsafe { term.mask.wrapping_add(word).read() };
                if membership & (1 << bit) != 0 {
                    debug_assert_pointer(term.freq);
                    // SAFETY: 2. The set bit identifies an initialized frequency in this window.
                    let freq = unsafe { term.freq.wrapping_add(offset).read() };
                    contributors.push((slot, freq, term.bm25_idf));
                }
            }
            collector.rows.push((id, contributors));
        }
    }
    !matches!(collector.stop, Stop::OnVisit)
}

/// Run a real wrapped union with independently chosen stored IDFs.
fn drain(leaves: &[(&InvertedIndex<Full>, f64)], stop: Stop) -> (TextBatchStatus, Collector) {
    drain_with_floors(leaves, stop, 2.0, &[])
}

/// Supply the scorer's saturation and the heap floor to publish at each visit.
fn drain_with_floors(
    leaves: &[(&InvertedIndex<Full>, f64)],
    stop: Stop,
    saturation: f32,
    floors: &[f64],
) -> (TextBatchStatus, Collector) {
    let ctx = MockContext::new(0, 8);
    let children = leaves
        .iter()
        .enumerate()
        .map(|(slot, &(index, idf))| {
            let query = || RSQueryTerm::new("word", slot as i32, 0);
            let reader = FilterMaskReader::new(1, index.reader());
            // SAFETY: 1–2. The mock owns the initialized context and its spec until the tree drops.
            let mut leaf = unsafe { Term::new(reader, ctx.sctx(), query(), 1.0, NoOpChecker) };
            // Construction computes local statistics. Install the stored value the bridge must use.
            let mut stored = query();
            stored.set_bm25_idf(idf);
            *leaf.current().unwrap().as_term_mut().unwrap() =
                RSTermRecord::with_term(stored, RSOffsetSlice::empty());
            CRQEIterator::from_rust_leaf(leaf)
        })
        .collect();
    let raw = build_union(
        children,
        false,
        MAX_TERMS,
        QueryNodeType::Union,
        1.0,
        BoundComposition::Conservative,
    );
    // SAFETY: 1–2. The fresh wrapper transfers sole ownership to this handle.
    // 3–4. All callbacks are those installed by the wrapper constructors.
    let root = unsafe { CRQEIterator::new(raw) };
    let mut collector = Collector {
        stop,
        floors: floors.to_vec(),
        ..Collector::default()
    };
    // SAFETY: 1. The root and children retain the original whole-allocation pointers.
    // 2–3. The single-threaded mock models the uninterrupted lock. The indexes and
    // context outlive the tree, and neither callback touches them or the tree.
    // 4. Both callbacks operate serially on this separate local. Only the visitor writes
    // the floor, and it retains only owned values.
    let status = unsafe {
        QueryIterator_DrainText(
            root.as_raw().as_ptr(),
            saturation,
            (&raw mut collector).cast(),
            should_stop,
            visit,
        )
    };
    assert_eq!(root.lastDocId, 0);
    (status, collector)
}

#[test]
fn a_published_floor_filters_scoring_for_one_window_without_losing_matches() {
    let common = index([(1, 1), (WIDTH + 1, 1), (2 * WIDTH + 1, 1)]);
    let strong = index([(2, 100), (2 * WIDTH, 100)]);
    // At this saturation only the strong term can reach four. The second visit
    // leaves its output untouched, so the last window must admit the common term.
    let (status, collector) =
        drain_with_floors(&[(&common, 1.0), (&strong, 1.5)], Stop::Never, 3.0, &[4.0]);
    assert_eq!(status, TextBatchStatus::Eof);
    let ids: Vec<_> = collector.rows.iter().map(|row| row.0).collect();
    assert_eq!(ids, [1, 2, WIDTH + 1, 2 * WIDTH, 2 * WIDTH + 1]);
    assert_eq!(collector.competitive, [1, 2, 2 * WIDTH, 2 * WIDTH + 1]);
}

#[test]
fn invalid_saturation_declines_without_polling() {
    let postings = index([(1, 2)]);
    let (status, collector) = drain_with_floors(&[(&postings, 1.0); 2], Stop::Never, f32::NAN, &[]);
    assert_eq!(status, TextBatchStatus::Declined);
    assert_eq!(collector.polls, 0);
    assert!(collector.starts.is_empty());
}

#[test]
fn the_final_window_preserves_contributors_after_a_mid_window_retirement() {
    let short = index([(1, 0)]);
    let long = index([(1, 5), (WIDTH, 7), (WIDTH + 2, 11)]);
    let (status, collector) = drain(
        &[(&short, 6.25), (&long, f64::MIN_POSITIVE), (&long, 256.0)],
        Stop::Never,
    );
    assert_eq!(status, TextBatchStatus::Eof);
    assert_eq!(collector.starts, [1, WIDTH + 1]);
    assert_eq!(
        collector.rows,
        [
            (
                1,
                vec![(0, 0, 6.25), (1, 5, f64::MIN_POSITIVE), (2, 5, 256.0)]
            ),
            (WIDTH, vec![(2, 7, 256.0), (1, 7, f64::MIN_POSITIVE)]),
            (WIDTH + 2, vec![(2, 11, 256.0), (1, 11, f64::MIN_POSITIVE)]),
        ]
    );
}

#[test]
fn field_filtered_postings_reach_eof_without_visiting_a_window() {
    let mut postings = index([]);
    // Both leaves select field mask 1, but the posting belongs only to mask 2.
    postings
        .add_record(&TestTermRecord::new(1, 2, 3, &[]).record)
        .unwrap();
    let (status, collector) = drain(&[(&postings, 1.0); 2], Stop::Never);
    assert_eq!(status, TextBatchStatus::Eof);
    assert!(collector.polls > 0);
    assert!(collector.starts.is_empty());
}

#[test]
fn a_single_surviving_term_declines_without_polling() {
    let postings = index([(1, 2)]);
    let (status, collector) = drain(&[(&postings, 1.0)], Stop::Never);
    assert_eq!(status, TextBatchStatus::Declined);
    assert_eq!(collector.polls, 0);
    assert!(collector.starts.is_empty());
}

#[test]
fn an_invalid_stored_idf_declines_before_the_first_read() {
    let postings = index([(1, 2)]);
    for (case, idf) in [
        ("NaN", f64::NAN),
        ("positive infinity", f64::INFINITY),
        ("negative infinity", f64::NEG_INFINITY),
        ("negative", -1.0),
        ("zero", 0.0),
        ("subnormal", f64::MIN_POSITIVE.next_down()),
        ("above the scoring bound", 256.0_f64.next_up()),
    ] {
        let (status, collector) = drain(&[(&postings, 1.0), (&postings, idf)], Stop::Never);
        assert_eq!(status, TextBatchStatus::Declined, "{case}");
        assert_eq!(collector.polls, 0, "{case}");
        assert!(collector.starts.is_empty(), "{case}");
    }
}

#[test]
fn a_stop_before_the_first_read_is_terminal() {
    let postings = index([(1, 2)]);
    let (status, collector) = drain(&[(&postings, 1.0); 2], Stop::OnPoll);
    assert_eq!(status, TextBatchStatus::Stopped);
    assert_eq!(collector.polls, 1);
    assert!(collector.starts.is_empty());
}

#[test]
fn a_stop_between_windows_preserves_the_first_window_exactly_once() {
    let first = index((1..=64).map(|id| (id, 1)));
    let next = index([(WIDTH + 1, 1)]);
    let (status, collector) = drain(&[(&first, 1.0), (&next, 2.0)], Stop::AfterFirstWindow);
    assert_eq!(status, TextBatchStatus::Stopped);
    assert_eq!(collector.starts, [1]);
    let ids: Vec<_> = collector.rows.iter().map(|row| row.0).collect();
    assert_eq!(ids, (1..=64).collect::<Vec<DocId>>());
}

#[test]
fn the_visitor_can_stop_even_when_the_reader_reports_eof() {
    let postings = index([(1, 2)]);
    let (status, collector) = drain(&[(&postings, 1.0); 2], Stop::OnVisit);
    assert_eq!(status, TextBatchStatus::Stopped);
    assert_eq!(collector.starts, [1]);
}

#[test]
fn a_decode_error_keeps_only_completed_windows() {
    let mut bad = index([(1, 8), (WIDTH + 2, 9), (1 << 40, 8)]);
    overwrite_block_buffer(&mut bad, 1, &[0xff]);
    let good = index([(2, 7), (WIDTH + 1, 5)]);
    let (status, collector) = drain(&[(&good, 1.5), (&bad, 2.0)], Stop::Never);
    assert_eq!(status, TextBatchStatus::IoError);
    assert_eq!(collector.starts, [1]);
    assert_eq!(
        collector.rows,
        [(1, vec![(1, 8, 2.0)]), (2, vec![(0, 7, 1.5)])]
    );
}
