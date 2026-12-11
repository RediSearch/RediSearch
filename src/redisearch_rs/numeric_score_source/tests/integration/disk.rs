/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Tests for the numeric top-k over [`DiskRangeIndex`], driven by a mock
//! [`DiskNumericRanges`] provider.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::rc::Rc;

use index_result::RSIndexResult;
use inverted_index::NumericFilter;
use numeric_range_tree::{RangeCoverage, RangeWindow};
use numeric_score_source::{
    DiskRangeIndex, NumericRangeIndex, NumericScoreSource, new_numeric_top_k_filtered,
    new_numeric_top_k_unfiltered,
};
use redis_reply::MapBuilder;
use rqe_core::DocId;
use rqe_iterator_type::IteratorType;
use rqe_iterators::{
    Empty, IdList, RQEIterator, RQEIteratorError, SkipToOutcome, TypeErasedRQEIterator,
    disk_numeric_ranges::{DiskNumericRange, DiskNumericRanges},
    profile_print::{ProfilePrint, ProfilePrintCtx},
};

/// A disk numeric field as value-ordered, disjoint buckets of `(doc_id, value)`
/// entries, counting how many buckets readers were opened over.
struct MockDiskRanges {
    buckets: Vec<Vec<(DocId, f64)>>,
    filter: NumericFilter,
    multivalued: bool,
    opened_buckets: Rc<Cell<usize>>,
}

impl MockDiskRanges {
    /// Split `entries` into buckets of `bucket_size` consecutive values, opened
    /// for `filter`.
    fn new(
        entries: &[(DocId, f64)],
        bucket_size: usize,
        filter: NumericFilter,
    ) -> (Self, Rc<Cell<usize>>) {
        let mut sorted = entries.to_vec();
        sorted.sort_by(|a, b| a.1.total_cmp(&b.1));
        let mut docs = BTreeMap::<DocId, usize>::new();
        for &(doc_id, _) in entries {
            *docs.entry(doc_id).or_default() += 1;
        }
        let opened_buckets = Rc::new(Cell::new(0));
        let ranges = Self {
            buckets: sorted.chunks(bucket_size).map(<[_]>::to_vec).collect(),
            filter,
            multivalued: docs.values().any(|&n| n > 1),
            opened_buckets: Rc::clone(&opened_buckets),
        };
        (ranges, opened_buckets)
    }

    fn admits(filter: &NumericFilter, value: f64) -> bool {
        let above = if filter.min_inclusive {
            value >= filter.min
        } else {
            value > filter.min
        };
        let below = if filter.max_inclusive {
            value <= filter.max
        } else {
            value < filter.max
        };
        above && below
    }
}

impl<'index> DiskNumericRanges<'index> for MockDiskRanges {
    fn filter(&self) -> &NumericFilter {
        &self.filter
    }

    fn find(&mut self) -> Vec<DiskNumericRange> {
        let filter = &self.filter;
        let mut found: Vec<DiskNumericRange> = self
            .buckets
            .iter()
            .enumerate()
            .filter(|(_, bucket)| bucket.iter().any(|&(_, v)| Self::admits(filter, v)))
            .map(|(id, bucket)| DiskNumericRange {
                id: id as u64,
                num_docs: bucket.len(),
                coverage: match bucket
                    .iter()
                    .filter(|&&(_, v)| Self::admits(filter, v))
                    .count()
                {
                    n if n == bucket.len() => RangeCoverage::Whole,
                    n => RangeCoverage::Partial {
                        matching_docs: Some(n),
                    },
                },
            })
            .collect();
        if !filter.ascending {
            found.reverse();
        }
        found
    }

    fn has_multivalued_docs(&self) -> bool {
        self.multivalued
    }

    fn open(
        &mut self,
        ranges: &[DiskNumericRange],
    ) -> Result<TypeErasedRQEIterator<'index>, Box<dyn std::error::Error>> {
        self.opened_buckets
            .set(self.opened_buckets.get() + ranges.len());
        let filter = &self.filter;
        let pick: fn(f64, f64) -> f64 = if filter.ascending { f64::min } else { f64::max };
        let mut best = BTreeMap::<DocId, f64>::new();
        for range in ranges {
            for &(doc_id, value) in &self.buckets[range.id as usize] {
                if Self::admits(filter, value) {
                    best.entry(doc_id)
                        .and_modify(|b| *b = pick(*b, value))
                        .or_insert(value);
                }
            }
        }
        Ok(TypeErasedRQEIterator::boxed(VecNumeric::new(
            best.into_iter().collect(),
        )))
    }

    fn revision(&self) -> u64 {
        0
    }
}

/// A doc-id-ordered iterator over fixed `(doc_id, value)` numeric records.
struct VecNumeric<'index> {
    records: Vec<(DocId, f64)>,
    pos: usize,
    result: RSIndexResult<'index>,
    at_eof: bool,
}

impl<'index> VecNumeric<'index> {
    fn new(records: Vec<(DocId, f64)>) -> Self {
        Self {
            records,
            pos: 0,
            result: RSIndexResult::build_numeric(0.0).build(),
            at_eof: false,
        }
    }

    fn load(&mut self) -> Option<&mut RSIndexResult<'index>> {
        let Some(&(doc_id, value)) = self.records.get(self.pos) else {
            self.at_eof = true;
            return None;
        };
        self.pos += 1;
        self.result = RSIndexResult::build_numeric(value).doc_id(doc_id).build();
        Some(&mut self.result)
    }
}

impl<'index> RQEIterator<'index> for VecNumeric<'index> {
    type Suspended = Empty;

    fn suspend(self: Box<Self>) -> Box<Self::Suspended> {
        unreachable!("disk readers are never suspended")
    }

    fn current(&mut self) -> Option<&mut RSIndexResult<'index>> {
        Some(&mut self.result)
    }

    fn read(&mut self) -> Result<Option<&mut RSIndexResult<'index>>, RQEIteratorError> {
        Ok(self.load())
    }

    fn skip_to(
        &mut self,
        doc_id: DocId,
    ) -> Result<Option<SkipToOutcome<'_, 'index>>, RQEIteratorError> {
        while self
            .records
            .get(self.pos)
            .is_some_and(|&(id, _)| id < doc_id)
        {
            self.pos += 1;
        }
        Ok(self.load().map(|result| {
            if result.doc_id == doc_id {
                SkipToOutcome::Found(result)
            } else {
                SkipToOutcome::NotFound(result)
            }
        }))
    }

    fn rewind(&mut self) {
        self.pos = 0;
        self.at_eof = false;
        self.result = RSIndexResult::build_numeric(0.0).build();
    }

    fn num_estimated(&self) -> usize {
        self.records.len()
    }

    fn last_doc_id(&self) -> DocId {
        self.result.doc_id
    }

    fn at_eof(&self) -> bool {
        self.at_eof
    }

    fn type_(&self) -> IteratorType {
        IteratorType::Mock
    }

    fn intersection_sort_weight(&self, _prioritize_union_children: bool) -> f64 {
        1.0
    }
}

impl ProfilePrint for VecNumeric<'_> {
    fn print_profile(&self, map: &mut MapBuilder<'_>, _ctx: &mut ProfilePrintCtx<'_>) {
        map.kv_simple_string(c"Type", c"MOCK");
    }
}

fn full_range(ascending: bool) -> NumericFilter {
    NumericFilter {
        min: f64::NEG_INFINITY,
        max: f64::INFINITY,
        min_inclusive: true,
        max_inclusive: true,
        ascending,
        ..NumericFilter::default()
    }
}

/// The top `k` of `entries` restricted to `child` (all docs when `None`), each
/// doc scored by its best value.
fn brute_force(
    entries: &[(DocId, f64)],
    child: Option<&[DocId]>,
    k: usize,
    ascending: bool,
) -> Vec<(DocId, f64)> {
    let pick: fn(f64, f64) -> f64 = if ascending { f64::min } else { f64::max };
    let mut best = BTreeMap::<DocId, f64>::new();
    for &(doc_id, value) in entries {
        if child.is_none_or(|ids| ids.contains(&doc_id)) {
            best.entry(doc_id)
                .and_modify(|b| *b = pick(*b, value))
                .or_insert(value);
        }
    }
    let mut all: Vec<_> = best.into_iter().collect();
    all.sort_by(|a, b| {
        let by_value = if ascending {
            a.1.total_cmp(&b.1)
        } else {
            b.1.total_cmp(&a.1)
        };
        by_value.then(a.0.cmp(&b.0))
    });
    all.truncate(k);
    all
}

fn drain(it: &mut impl RQEIterator<'static>) -> Vec<(DocId, f64)> {
    let mut got = Vec::new();
    while let Some(result) = it.read().unwrap() {
        got.push((result.doc_id, result.as_numeric().expect("numeric result")));
    }
    got
}

/// One value per doc, in a value order unrelated to doc-id order.
fn shuffled_entries(n: u64) -> Vec<(DocId, f64)> {
    (1..=n).map(|id| (id, ((id * 37) % n) as f64)).collect()
}

fn sorted_by_doc(mut v: Vec<(DocId, f64)>) -> Vec<(DocId, f64)> {
    v.sort_by_key(|&(id, _)| id);
    v
}

#[test]
#[cfg_attr(miri, ignore = "Too slow to run under miri")]
fn unfiltered_disk_top_k_returns_the_best_values_and_stops_early() {
    let entries = shuffled_entries(1000);
    for ascending in [true, false] {
        let (ranges, opened) = MockDiskRanges::new(&entries, 10, full_range(ascending));
        let source = NumericScoreSource::unfiltered_over(DiskRangeIndex::new(Box::new(ranges)));
        let k = 20;
        let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(k).unwrap());

        let got = drain(&mut it);
        assert_eq!(
            sorted_by_doc(got),
            sorted_by_doc(brute_force(&entries, None, k, ascending)),
            "ascending: {ascending}"
        );
        assert!(
            opened.get() < 100,
            "read {} of 100 buckets, ascending: {ascending}",
            opened.get()
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Too slow to run under miri")]
fn filtered_disk_top_k_widens_past_a_sparse_first_window() {
    let entries = shuffled_entries(1000);
    // Every 25th doc: a 4% child, sparse enough that the first window misses k.
    let child_ids: Vec<DocId> = (1..=1000).filter(|id| id % 25 == 0).collect();
    for ascending in [true, false] {
        let (ranges, _) = MockDiskRanges::new(&entries, 10, full_range(ascending));
        let window = RangeWindow {
            offset: 0,
            limit: 100,
        };
        let source =
            NumericScoreSource::filtered_over(DiskRangeIndex::new(Box::new(ranges)), window, 1000);
        let k = 15;
        let mut it = new_numeric_top_k_filtered(
            source,
            IdList::<true>::new(child_ids.clone()),
            NonZeroUsize::new(k).unwrap(),
        );

        assert_eq!(
            sorted_by_doc(drain(&mut it)),
            sorted_by_doc(brute_force(&entries, Some(&child_ids), k, ascending)),
            "ascending: {ascending}"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Too slow to run under miri")]
fn multivalue_disk_doc_is_scored_once_on_its_best_value() {
    // Doc 1 holds the best and the worst value, landing in the first and last
    // bucket, so the retained set has to keep its later occurrence out.
    let mut entries = shuffled_entries(100);
    entries.push((1, -1.0));
    entries.push((1, 1000.0));
    for ascending in [true, false] {
        let (ranges, _) = MockDiskRanges::new(&entries, 5, full_range(ascending));
        let source = NumericScoreSource::unfiltered_over(DiskRangeIndex::new(Box::new(ranges)))
            .with_range_batch_size(1);
        let k = 10;
        let mut it = new_numeric_top_k_unfiltered(source, NonZeroUsize::new(k).unwrap());

        let got = drain(&mut it);
        assert_eq!(
            got.iter().filter(|(id, _)| *id == 1).count(),
            1,
            "ascending: {ascending}"
        );
        assert_eq!(
            sorted_by_doc(got),
            sorted_by_doc(brute_force(&entries, None, k, ascending)),
            "ascending: {ascending}"
        );
    }
}

/// Docs `0..100` with `doc = value`, in buckets of ten consecutive values,
/// opened for `filter`.
fn ten_buckets(filter: NumericFilter) -> DiskRangeIndex<'static> {
    let entries: Vec<(DocId, f64)> = (0..100).map(|id| (id, id as f64)).collect();
    DiskRangeIndex::new(Box::new(MockDiskRanges::new(&entries, 10, filter).0))
}

fn window_ids(index: &mut DiskRangeIndex<'_>, window: RangeWindow) -> Vec<u64> {
    index
        .find_windowed(window)
        .into_iter()
        .map(|range| range.id)
        .collect()
}

#[test]
fn a_partially_covered_first_range_counts_its_estimated_matches() {
    let window = RangeWindow {
        offset: 0,
        limit: 10,
    };
    let partial = NumericFilter {
        min: 5.0,
        ..full_range(true)
    };
    // Bucket 0 holds only five matches, so the window also takes bucket 1.
    assert_eq!(window_ids(&mut ten_buckets(partial), window), [0, 1]);
    let full = full_range(true);
    assert_eq!(window_ids(&mut ten_buckets(full), window), [0]);
    // Its estimated five matches do cover a window of five.
    let small = RangeWindow {
        offset: 0,
        limit: 5,
    };
    assert_eq!(window_ids(&mut ten_buckets(partial), small), [0]);
}

#[test]
fn successive_windows_tile_the_ranges() {
    for ascending in [true, false] {
        let filter = full_range(ascending);
        let mut index = ten_buckets(filter);
        let mut tiled = Vec::new();
        for offset in (0..100).step_by(30) {
            let window = RangeWindow { offset, limit: 30 };
            tiled.extend(window_ids(&mut index, window));
        }
        let mut all = window_ids(&mut index, RangeWindow::UNBOUNDED);
        assert_eq!(tiled, all, "ascending: {ascending}");
        all.sort_unstable();
        assert_eq!(all, (0..10).collect::<Vec<_>>());
    }
}

#[test]
#[cfg_attr(miri, ignore = "Too slow to run under miri")]
fn filtered_retries_past_a_partially_covered_first_range_miss_and_repeat_nothing() {
    let entries = shuffled_entries(1000);
    // Every 25th doc: a 4% child, so a small first window takes several retries.
    // Plus docs in both halves of each cut bucket: values 7 and 8 (ascending)
    // and 992 and 993 (descending) are in range, while 2 and 3, and 997 and 998,
    // are not.
    let cut_bucket_ids = [784, 811, 189, 216, 919, 946, 54, 81];
    let child_ids: Vec<DocId> = (1..=1000)
        .filter(|id| id % 25 == 0 || cut_bucket_ids.contains(id))
        .collect();
    // Each filter cuts the first bucket in sort order in half.
    for filter in [
        NumericFilter {
            min: 4.5,
            ..full_range(true)
        },
        NumericFilter {
            max: 994.5,
            ..full_range(false)
        },
    ] {
        let in_range: Vec<(DocId, f64)> = entries
            .iter()
            .copied()
            .filter(|&(_, value)| MockDiskRanges::admits(&filter, value))
            .collect();
        for limit in [5, 20] {
            let (ranges, _) = MockDiskRanges::new(&entries, 10, filter);
            let window = RangeWindow { offset: 0, limit };
            let source = NumericScoreSource::filtered_over(
                DiskRangeIndex::new(Box::new(ranges)),
                window,
                in_range.len(),
            );
            let k = 15;
            let mut it = new_numeric_top_k_filtered(
                source,
                IdList::<true>::new(child_ids.clone()),
                NonZeroUsize::new(k).unwrap(),
            );

            assert_eq!(
                sorted_by_doc(drain(&mut it)),
                sorted_by_doc(brute_force(
                    &in_range,
                    Some(&child_ids),
                    k,
                    filter.ascending
                )),
                "ascending: {}, limit: {limit}",
                filter.ascending
            );
        }
    }
}
