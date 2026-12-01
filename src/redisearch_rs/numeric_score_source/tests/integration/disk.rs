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
use index_spec::IndexSpecReadGuard;
use inverted_index::NumericFilter;
use numeric_range_tree::RangeWindow;
use numeric_score_source::{
    DiskRangeIndex, NumericScoreSource, new_numeric_top_k_filtered, new_numeric_top_k_unfiltered,
};
use redis_reply::MapBuilder;
use rqe_core::DocId;
use rqe_iterator_type::IteratorType;
use rqe_iterators::{
    IdList, RQEIterator, RQEIteratorError, RQEIteratorPrintable, RQEValidateStatus, SkipToOutcome,
    disk_numeric_ranges::{DiskNumericRange, DiskNumericRanges},
    profile_print::{ProfilePrint, ProfilePrintCtx},
};

/// A disk numeric field as value-ordered, disjoint buckets of `(doc_id, value)`
/// entries, counting how many buckets readers were opened over.
struct MockDiskRanges {
    buckets: Vec<Vec<(DocId, f64)>>,
    multivalued: bool,
    opened_buckets: Rc<Cell<usize>>,
}

impl MockDiskRanges {
    /// Split `entries` into buckets of `bucket_size` consecutive values.
    fn new(entries: &[(DocId, f64)], bucket_size: usize) -> (Self, Rc<Cell<usize>>) {
        let mut sorted = entries.to_vec();
        sorted.sort_by(|a, b| a.1.total_cmp(&b.1));
        let mut docs = BTreeMap::<DocId, usize>::new();
        for &(doc_id, _) in entries {
            *docs.entry(doc_id).or_default() += 1;
        }
        let opened_buckets = Rc::new(Cell::new(0));
        let ranges = Self {
            buckets: sorted.chunks(bucket_size).map(<[_]>::to_vec).collect(),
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
    fn find_windowed(
        &mut self,
        filter: &NumericFilter,
        window: RangeWindow,
    ) -> Vec<DiskNumericRange> {
        let mut order: Vec<usize> = (0..self.buckets.len())
            .filter(|&i| {
                self.buckets[i]
                    .iter()
                    .any(|&(_, v)| Self::admits(filter, v))
            })
            .collect();
        if !filter.ascending {
            order.reverse();
        }
        // `NumericRangeTree::find_windowed` semantics: count ranges in order,
        // keep those ending past `offset`, stop once `offset + limit` are counted.
        let mut total = 0;
        let mut found = Vec::new();
        for id in order {
            if window.limit != 0 && total >= window.offset.saturating_add(window.limit) {
                break;
            }
            let num_docs = self.buckets[id].len();
            total += num_docs;
            if total > window.offset {
                found.push(DiskNumericRange {
                    id: id as u64,
                    num_docs,
                });
            }
        }
        found
    }

    fn has_multivalued_docs(&self) -> bool {
        self.multivalued
    }

    fn open(
        &mut self,
        ranges: &[DiskNumericRange],
        filter: &NumericFilter,
    ) -> Result<Box<dyn RQEIteratorPrintable<'index> + 'index>, Box<dyn std::error::Error>> {
        self.opened_buckets
            .set(self.opened_buckets.get() + ranges.len());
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
        Ok(Box::new(VecNumeric::new(best.into_iter().collect())))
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

    fn revalidate(
        &mut self,
        _spec: &IndexSpecReadGuard,
    ) -> Result<RQEValidateStatus<'_, 'index>, RQEIteratorError> {
        Ok(RQEValidateStatus::Ok)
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
        let (ranges, opened) = MockDiskRanges::new(&entries, 10);
        let source = NumericScoreSource::unfiltered_over(
            DiskRangeIndex::new(Box::new(ranges)),
            full_range(ascending),
        );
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
        let (ranges, _) = MockDiskRanges::new(&entries, 10);
        let window = RangeWindow {
            offset: 0,
            limit: 100,
        };
        let source = NumericScoreSource::filtered_over(
            DiskRangeIndex::new(Box::new(ranges)),
            full_range(ascending),
            window,
            1000,
        );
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
        let (ranges, _) = MockDiskRanges::new(&entries, 5);
        let source = NumericScoreSource::unfiltered_over(
            DiskRangeIndex::new(Box::new(ranges)),
            full_range(ascending),
        )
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
