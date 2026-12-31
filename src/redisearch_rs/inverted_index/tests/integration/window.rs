/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{cell::Cell, io::ErrorKind};

use ffi::{
    IndexFlags_Index_StoreFieldFlags, IndexFlags_Index_StoreFreqs,
    IndexFlags_Index_StoreTermOffsets, QUERY_REQUEST_TIMEOUT_COUNTER_LIMIT,
};
use index_result::RSIndexResult;
use inverted_index::{
    DocId, FieldMask, FilterMaskReader, IndexReader, InvertedIndex, TermReader, WINDOW_SIZE,
    WINDOW_WORDS,
    full::{Full, FullWide},
    test_utils::{TestTermRecord, overwrite_block_buffer},
};

const FLAGS: ffi::IndexFlags = IndexFlags_Index_StoreFieldFlags
    | IndexFlags_Index_StoreFreqs
    | IndexFlags_Index_StoreTermOffsets;
const WIDTH: DocId = WINDOW_SIZE as DocId;

/// Build real postings with the given IDs, fields and frequencies.
fn index(rows: impl IntoIterator<Item = (DocId, FieldMask, u32)>) -> InvertedIndex<Full> {
    let mut index = InvertedIndex::new(FLAGS);
    for (id, fields, freq) in rows {
        let record = TestTermRecord::new(id, fields, freq, &[]);
        index.add_record(&record.record).unwrap();
    }
    index
}

/// Flatten only members, checking each window's end marker against the scalar stream.
fn compare_with_scalar(index: &InvertedIndex<Full>, fields: FieldMask) -> Vec<(DocId, u32)> {
    let mut scalar = FilterMaskReader::new(fields, index.reader());
    let mut result = RSIndexResult::build_term().build();
    let mut expected = Vec::new();
    while scalar.next_record(&mut result).unwrap() {
        expected.push((result.doc_id, result.freq));
    }

    let source = FilterMaskReader::new(fields, index.reader());
    let mut reader = source.full_window_reader().unwrap();
    assert_eq!(reader.last_block_doc_id(), index.last_doc_id());
    let mut mask = [u64::MAX; WINDOW_WORDS];
    let mut frequencies = [u32::MAX; WINDOW_SIZE];
    let mut actual = Vec::new();
    let mut previous = 0;
    while let Some(start) = reader.next_window_start(&mut || false).unwrap() {
        assert!(start > previous);
        previous = start;
        let last = reader
            .read_window(start, &mut mask, &mut frequencies, &mut || false)
            .unwrap();
        let before = actual.len();
        for (word, mut bits) in mask.into_iter().enumerate() {
            while bits != 0 {
                let slot = word * u64::BITS as usize + bits.trailing_zeros() as usize;
                actual.push((start + slot as DocId, frequencies[slot]));
                bits &= bits - 1;
            }
        }
        assert!(actual.len() > before);
        let end = (actual.len() == expected.len()).then(|| expected.last().unwrap().0);
        assert_eq!(last, end);
    }
    assert_eq!(actual, expected);
    actual
}

#[test]
fn zero_frequency_is_present_even_before_a_filtered_suffix() {
    let index = index([
        (1, 0, 9),
        (64, 1, 0),
        (65, 3, 256),
        (WIDTH, 1, u32::MAX),
        (WIDTH + 1, 2, 4),
        (WIDTH + 2, 1, 0),
        (DocId::MAX, 2, 17),
    ]);
    assert_eq!(
        compare_with_scalar(&index, 1),
        [(64, 0), (65, 256), (WIDTH, u32::MAX), (WIDTH + 2, 0)]
    );
    assert_eq!(
        compare_with_scalar(&index, 2),
        [(65, 256), (WIDTH + 1, 4), (DocId::MAX, 17)]
    );
    assert!(compare_with_scalar(&index, 1 << 32).is_empty());
}

#[cfg(not(miri))]
mod generated {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn masks_and_frequencies_follow_scalar_reads(
            requested in prop_oneof![0u32..8, Just(1u32 << 31), any::<u32>()],
            rows in prop::collection::vec((
                prop_oneof![8 => 1u64..32, 1 => 256u64..65537, 1 => Just(1u64 << 32)],
                prop_oneof![0u32..8, any::<u32>()],
                prop_oneof![0u32..8, any::<u32>()],
                prop_oneof![0usize..8, 256usize..300],
            ), 0..220),
        ) {
            let mut index = InvertedIndex::new(FLAGS);
            let mut id = 0;
            let offsets = [1; 300];
            for (gap, fields, freq, len) in rows {
                id += gap;
                let record = TestTermRecord::new(id, fields.into(), freq, &offsets[..len]);
                index.add_record(&record.record).unwrap();
            }
            compare_with_scalar(&index, requested.into());
        }
    }
}

#[test]
fn binding_requires_a_fresh_filtered_full_reader() {
    let index = index([(1, 1, 2), (DocId::MAX, 1, 4)]);
    assert!(index.reader().full_window_reader().is_none());
    let wide = InvertedIndex::<FullWide>::new(FLAGS);
    assert!(
        FilterMaskReader::new(1, wide.reader())
            .full_window_reader()
            .is_none()
    );

    let mut source = FilterMaskReader::new(1, index.reader());
    assert!(source.full_window_reader().is_some());
    let mut result = RSIndexResult::build_term().build();
    assert!(source.next_record(&mut result).unwrap());
    assert_eq!(result.doc_id, 1);
    assert!(source.full_window_reader().is_none());
    source.reset();
    assert!(source.skip_to(DocId::MAX));
    assert!(source.full_window_reader().is_none());
    source.reset();
    assert!(source.full_window_reader().is_some());
    index.gc_marker_inc();
    assert!(source.full_window_reader().is_none());
}

#[test]
fn earlier_windows_leave_a_sparse_match_pending() {
    let index = index([(1, 2, 7), (WIDTH * 5, 1, 9)]);
    let source = FilterMaskReader::new(1, index.reader());
    let mut reader = source.full_window_reader().unwrap();
    let mut mask = [u64::MAX; WINDOW_WORDS];
    let mut frequencies = [0; WINDOW_SIZE];
    let occupied = WIDTH * 4 + 1;
    assert_eq!(
        reader.next_window_start(&mut || false).unwrap(),
        Some(occupied)
    );
    for start in [1, WIDTH + 1, WIDTH * 3 + 1] {
        assert_eq!(
            reader
                .read_window(start, &mut mask, &mut frequencies, &mut || false)
                .unwrap(),
            None
        );
        assert_eq!(mask, [0; WINDOW_WORDS]);
    }
    assert_eq!(
        reader
            .read_window(occupied, &mut mask, &mut frequencies, &mut || false)
            .unwrap(),
        Some(WIDTH * 5)
    );
    assert_eq!(mask[WINDOW_WORDS - 1], 1 << 63);
    assert_eq!(frequencies[WINDOW_SIZE - 1], 9);
    assert_eq!(
        reader
            .read_window(occupied + WIDTH, &mut mask, &mut frequencies, &mut || false)
            .unwrap(),
        None
    );
    assert_eq!(mask, [0; WINDOW_WORDS]);
}

#[test]
fn reads_reject_misalignment_and_skipping_an_unread_match() {
    let index = index([(2, 1, 1)]);
    let source = FilterMaskReader::new(1, index.reader());
    for (case, start) in [("zero", 0), ("unaligned", 2), ("skips a match", WIDTH + 1)] {
        let mut reader = source.full_window_reader().unwrap();
        let error = reader
            .read_window(
                start,
                &mut [0; WINDOW_WORDS],
                &mut [0; WINDOW_SIZE],
                &mut || false,
            )
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{case}");
    }
}

#[test]
fn peeking_and_reading_share_one_physical_posting_budget() {
    let interval = DocId::from(QUERY_REQUEST_TIMEOUT_COUNTER_LIMIT);
    let second = interval.next_multiple_of(WIDTH) + 1;
    // Lookahead into the second window consumes the last posting in the first budget.
    let index = index(
        [(1, 1, 1)]
            .into_iter()
            .chain((2..interval).map(|id| (id, 2, 1)))
            .chain([(second, 1, 2), (second + 1, 1, 3)]),
    );
    let source = FilterMaskReader::new(1, index.reader());
    let mut reader = source.full_window_reader().unwrap();
    let mut mask = [0; WINDOW_WORDS];
    let mut frequencies = [0; WINDOW_SIZE];
    let polls = Cell::new(0);
    let mut stop = || {
        polls.set(polls.get() + 1);
        polls.get() == 2
    };

    assert_eq!(reader.next_window_start(&mut stop).unwrap(), Some(1));
    assert_eq!(polls.get(), 1);
    assert_eq!(
        reader
            .read_window(1, &mut mask, &mut frequencies, &mut stop)
            .unwrap(),
        None
    );
    assert_eq!(reader.next_window_start(&mut stop).unwrap(), Some(second));
    assert_eq!(polls.get(), 1);
    let error = reader
        .read_window(second, &mut mask, &mut frequencies, &mut stop)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Interrupted);
    assert_eq!(polls.get(), 2);
}

#[test]
fn a_short_block_moves_the_next_poll_inside_its_successor() {
    let interval = DocId::from(QUERY_REQUEST_TIMEOUT_COUNTER_LIMIT);
    // The gap forces a split. Peeking leaves two matches in the block but only one decode
    // before the next poll, so filling the window has to stop within the same block.
    let start = 1 + (1_u64 << 32);
    let first_match = start + interval - 3;
    let matches = [(first_match, 0), (first_match + 1, 3), (first_match + 2, 4)];
    let index = index(
        [(1, 2, 1)]
            .into_iter()
            .chain((start..first_match).map(|id| (id, 2, 1)))
            .chain(matches.map(|(id, freq)| (id, 1, freq))),
    );
    assert_eq!(index.number_of_blocks(), 2);
    assert_eq!(index.block_ref(1).unwrap().first_block_id(), start);
    assert_eq!(compare_with_scalar(&index, 1), matches);

    let source = FilterMaskReader::new(1, index.reader());
    let mut reader = source.full_window_reader().unwrap();
    let mut polls = 0;
    let mut stop = || {
        polls += 1;
        polls == 2
    };

    assert_eq!(reader.next_window_start(&mut stop).unwrap(), Some(start));
    let error = reader
        .read_window(
            start,
            &mut [0; WINDOW_WORDS],
            &mut [0; WINDOW_SIZE],
            &mut stop,
        )
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Interrupted);
    assert_eq!(polls, 2);
    assert_eq!(reader.next_window_start(&mut || false).unwrap(), None);
}

#[test]
fn cancellation_reaches_the_middle_of_a_filtered_run() {
    let interval = DocId::from(QUERY_REQUEST_TIMEOUT_COUNTER_LIMIT);
    let index = index(
        (1..=2 * interval)
            .map(|id| (id, 2, 1))
            .chain([(2 * interval + 1, 1, 1)]),
    );
    let source = FilterMaskReader::new(1, index.reader());
    let mut uninterrupted = source.full_window_reader().unwrap();
    let mut polls = 0;
    assert!(
        uninterrupted
            .next_window_start(&mut || {
                polls += 1;
                false
            })
            .unwrap()
            .is_some()
    );
    assert_eq!(polls, 3);

    let mut reader = source.full_window_reader().unwrap();
    let mut polls = 0;
    let error = reader
        .next_window_start(&mut || {
            polls += 1;
            polls == 2
        })
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Interrupted);
    assert_eq!(reader.next_window_start(&mut || false).unwrap(), None);
}

#[test]
fn a_bad_offset_in_a_later_block_fails_only_the_unfinished_window() {
    let mut index = index([(1, 1, 8), (WIDTH + 1, 1, 3), (DocId::MAX, 2, 9)]);
    overwrite_block_buffer(&mut index, 1, &[0, 0, 9, 2, 1]);
    let source = FilterMaskReader::new(1, index.reader());
    let mut reader = source.full_window_reader().unwrap();
    let mut mask = [0; WINDOW_WORDS];
    let mut frequencies = [0; WINDOW_SIZE];
    assert_eq!(
        reader
            .read_window(1, &mut mask, &mut frequencies, &mut || false)
            .unwrap(),
        None
    );
    assert_eq!((mask[0], frequencies[0]), (1, 8));
    let error = reader
        .read_window(WIDTH + 1, &mut mask, &mut frequencies, &mut || false)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
}

#[test]
fn lookahead_at_a_block_end_checks_for_trailing_bytes_before_returning() {
    let mut index = index([(1, 1, 8), (WIDTH + 1, 1, 3)]);
    let mut bytes = index.block_ref(0).unwrap().data().to_vec();
    bytes.push(0);
    overwrite_block_buffer(&mut index, 0, &bytes);
    let source = FilterMaskReader::new(1, index.reader());
    let mut reader = source.full_window_reader().unwrap();

    let error = reader
        .read_window(
            1,
            &mut [0; WINDOW_WORDS],
            &mut [0; WINDOW_SIZE],
            &mut || false,
        )
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(reader.next_window_start(&mut || false).unwrap(), None);
}

#[test]
fn malformed_postings_are_errors_even_if_their_fields_are_absent() {
    let zero_id = index([(0, 1, 5)]);
    let source = FilterMaskReader::new(0, zero_id.reader());
    let mut reader = source.full_window_reader().unwrap();
    assert_eq!(
        reader.next_window_start(&mut || false).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    let mut index = index([(DocId::MAX - 1, 1, 5), (DocId::MAX, 1, 6)]);
    for (case, bytes, kind) in [
        ("empty block", &[][..], ErrorKind::UnexpectedEof),
        ("truncated tuple", &[0xff, 0, 1], ErrorKind::UnexpectedEof),
        (
            "oversized offsets",
            &[0xc0, 0, 1, 1, 255, 255, 255, 255],
            ErrorKind::UnexpectedEof,
        ),
        (
            "nonzero initial delta",
            &[0, 1, 1, 1, 0],
            ErrorKind::InvalidData,
        ),
        ("missing posting", &[0, 0, 1, 1, 0], ErrorKind::InvalidData),
        (
            "duplicate",
            &[0, 0, 1, 1, 0, 0, 0, 1, 1, 0],
            ErrorKind::InvalidData,
        ),
        (
            "overflow",
            &[0, 0, 1, 1, 0, 0, 2, 1, 1, 0],
            ErrorKind::InvalidData,
        ),
        (
            "trailing bytes",
            &[0, 0, 1, 1, 0, 0, 1, 1, 1, 0, 0],
            ErrorKind::InvalidData,
        ),
    ] {
        overwrite_block_buffer(&mut index, 0, bytes);
        let source = FilterMaskReader::new(0, index.reader());
        let mut reader = source.full_window_reader().unwrap();
        assert_eq!(
            reader.next_window_start(&mut || false).unwrap_err().kind(),
            kind,
            "{case}"
        );
    }
}
