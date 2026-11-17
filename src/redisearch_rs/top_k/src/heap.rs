/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! A fixed-capacity heap that retains the top-k scored documents.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, TryReserveError};
use std::num::NonZeroUsize;

use index_result::RSIndexResult;
use rqe_core::DocId;

use crate::order::{Ascending, ScoreOrdering};

/// A (doc_id, score) pair stored in the heap.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScoredResult {
    /// Document identifier.
    pub doc_id: DocId,
    /// Score for the document (lower or higher is "better" depending on the comparator).
    pub score: f64,
}

/// Outcome of [`TopKHeap::push_with_record_lazy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Offer {
    Rejected,
    Inserted { evicted: Option<DocId> },
}

/// A drained heap element: the [`ScoredResult`] used for ordering plus the
/// optional child record captured at match time.
///
/// Filtered modes ([`Batches`](crate::TopKMode::Batches),
/// [`AdhocBF`](crate::TopKMode::AdhocBF)) attach the child's `RSIndexResult` so
/// the yield phase can return it directly — without re-walking the child, which
/// would otherwise inflate the child's profiled read counts. The unfiltered
/// path leaves `record` as `None` and rebuilds results from the source.
pub struct HeapResult<'index> {
    /// The doc id and score that determined heap placement.
    pub scored: ScoredResult,
    /// The child's record captured when the document matched, if any.
    pub record: Option<RSIndexResult<'index>>,
}

impl<'index, O: ScoreOrdering> From<HeapEntry<'index, O>> for HeapResult<'index> {
    fn from(value: HeapEntry<'index, O>) -> Self {
        HeapResult {
            scored: value.result,
            record: value.record,
        }
    }
}

/// Wraps a [`ScoredResult`] so that [`BinaryHeap`] (a max-heap) keeps the *worst*
/// element at the top, making it cheap to evict.
///
/// "Worst" is defined by the [`TopKHeap`]'s comparator:
///
/// - `compare(a, b) == Less`  → `a` is **better** than `b`.
/// - `compare(a, b) == Greater` → `a` is **worse** than `b` (= heap-max, evicted first).
///
/// Ties on score are broken by doc id: the lower doc id is **better**.
struct HeapEntry<'index, O: ScoreOrdering> {
    result: ScoredResult,
    /// The child's record captured at match time, carried alongside the score
    /// so it survives eviction and rides into the drained output.
    record: Option<RSIndexResult<'index>>,
    /// Score ordering, carried so [`Ord`] can be implemented without extra state.
    order: O,
}

impl<O: ScoreOrdering> PartialEq for HeapEntry<'_, O> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<O: ScoreOrdering> Eq for HeapEntry<'_, O> {}

impl<O: ScoreOrdering> PartialOrd for HeapEntry<'_, O> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<O: ScoreOrdering> Ord for HeapEntry<'_, O> {
    fn cmp(&self, other: &Self) -> Ordering {
        // We want the worst element at the top of the heap so eviction is O(log k).
        // `compare(self, other) == Greater` means self is worse.
        let score_ord = self.order.compare(self.result.score, other.result.score);
        match score_ord {
            Ordering::Less => Ordering::Less,
            Ordering::Greater => Ordering::Greater,
            // Tie on score: higher doc_id is worse (evicted first) → Greater
            Ordering::Equal => self.result.doc_id.cmp(&other.result.doc_id),
        }
    }
}

/// The most slots [`TopKHeap::new`] reserves up front; past it the heap grows as it fills, never
/// beyond its capacity.
///
/// The capacity is caller input that can far exceed the candidates: a KNN query's K is bounded
/// only by the parser's `MAX_KNN_K`. Reserving it whole costs every slot before the first result
/// arrives, and a K beyond available memory aborts the allocation.
const INITIAL_CAPACITY_CAP: usize = 1024;

/// A fixed-capacity heap that retains the k best-scored documents.
///
/// Internally a max-heap whose root is the *worst* of the retained elements,
/// making insertion and eviction O(log k).
///
/// # Comparator convention
///
/// `compare(a, b)` must return:
/// - [`Ordering::Less`]    if score `a` is **better** than score `b`
/// - [`Ordering::Greater`] if score `a` is **worse**  than score `b`
/// - [`Ordering::Equal`]   if the scores are equally good
///
/// For ascending order (lower score = better, e.g. vector distance):
/// `compare = |a, b| a.partial_cmp(&b).unwrap_or(Ordering::Equal)`
///
/// For descending order (higher score = better, e.g. numeric SORTBY):
/// `compare = |a, b| b.partial_cmp(&a).unwrap_or(Ordering::Equal)`
pub struct TopKHeap<'index, O: ScoreOrdering = Ascending> {
    inner: BinaryHeap<HeapEntry<'index, O>>,
    capacity: NonZeroUsize,
    order: O,
}

impl<'index, O: ScoreOrdering> TopKHeap<'index, O> {
    /// Creates a new heap that holds at most `capacity` elements,
    /// using `order` to determine which score is better.
    pub fn new(capacity: NonZeroUsize, order: O) -> Self {
        Self {
            inner: BinaryHeap::with_capacity(capacity.get().min(INITIAL_CAPACITY_CAP)),
            capacity,
            order,
        }
    }

    /// Like [`new`](Self::new), but returns an error instead of panicking
    /// when the initial storage cannot be reserved.
    pub fn try_new(capacity: NonZeroUsize, order: O) -> Result<Self, TryReserveError> {
        let mut inner = BinaryHeap::new();
        inner.try_reserve_exact(capacity.get().min(INITIAL_CAPACITY_CAP))?;
        Ok(Self {
            inner,
            capacity,
            order,
        })
    }

    /// Returns the maximum number of elements the heap retains.
    pub const fn capacity(&self) -> NonZeroUsize {
        self.capacity
    }

    /// Returns the ordering that ranks the heap's scores.
    pub const fn order(&self) -> O {
        self.order
    }

    /// Returns the number of elements currently in the heap.
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Returns `true` if the heap contains no elements.
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Returns `true` if the heap has reached its capacity.
    pub fn is_full(&self) -> bool {
        self.inner.len() >= self.capacity.get()
    }

    /// Returns the worst element currently retained (the one that would be evicted next),
    /// without removing it.
    pub fn peek_worst(&self) -> Option<ScoredResult> {
        self.inner.peek().map(|e| e.result)
    }

    /// Attempts to insert `(doc_id, score)` into the heap.
    ///
    /// - If the heap is not full, the element is always inserted.
    /// - If the heap is full and the new element is **better** than the current worst,
    ///   the worst is evicted and the new element takes its place.
    /// - Otherwise the element is discarded.
    ///
    /// Returns `true` if the element was inserted.
    pub fn push(&mut self, doc_id: DocId, score: f64) -> bool {
        self.push_with_record(doc_id, score, None)
    }

    /// Like [`push`](Self::push), but also stores `record` — the child's result
    /// captured at match time — alongside the score so the yield phase can
    /// return it without re-walking the child.
    ///
    /// If the element is discarded (heap full and not better than the worst),
    /// `record` is dropped.
    pub fn push_with_record(
        &mut self,
        doc_id: DocId,
        score: f64,
        record: Option<RSIndexResult<'index>>,
    ) -> bool {
        matches!(
            self.push_with_record_lazy(doc_id, score, move || record),
            Offer::Inserted { .. }
        )
    }

    /// Like [`push_with_record`](Self::push_with_record), but the record is
    /// produced by `make_record` only when the element is actually retained.
    ///
    /// Use this when building the record is expensive (e.g. a deep copy): the
    /// closure is not called for an element the heap discards, so a rejected
    /// candidate costs only the score comparison.
    #[inline]
    pub fn push_with_record_lazy(
        &mut self,
        doc_id: DocId,
        score: f64,
        make_record: impl FnOnce() -> Option<RSIndexResult<'index>>,
    ) -> Offer {
        let result = ScoredResult { doc_id, score };
        if self.is_full()
            && self
                .inner
                .peek()
                .is_some_and(|worst| !self.is_better(result, worst))
        {
            return Offer::Rejected;
        }
        Offer::Inserted {
            evicted: self.insert_retained(result, make_record),
        }
    }

    /// Whether `candidate` outranks `worst` under [`HeapEntry`]'s ordering, and
    /// so displaces it from a full heap.
    ///
    /// An exact match (same score and doc id) does not outrank it, so the heap
    /// never holds a duplicate.
    fn is_better(&self, candidate: ScoredResult, worst: &HeapEntry<'index, O>) -> bool {
        let probe = HeapEntry {
            result: candidate,
            record: None,
            order: self.order,
        };
        probe < *worst
    }

    /// Inserts `result`, which [`push_with_record_lazy`](Self::push_with_record_lazy)
    /// accepted, evicting and returning the worst element's doc id when the heap
    /// is full.
    ///
    /// Kept out of line so the rejection test inlines into scan loops on its own.
    #[inline(never)]
    fn insert_retained(
        &mut self,
        result: ScoredResult,
        make_record: impl FnOnce() -> Option<RSIndexResult<'index>>,
    ) -> Option<DocId> {
        let entry = HeapEntry {
            result,
            record: make_record(),
            order: self.order,
        };
        if self.is_full() {
            let mut worst = self
                .inner
                .peek_mut()
                .expect("a full heap has capacity > 0 and so holds a worst element");
            let evicted = worst.result.doc_id;
            *worst = entry;
            Some(evicted)
        } else {
            if self.inner.len() == self.inner.capacity() {
                // Double as `push` would, but clamped so a full heap holds exactly `capacity`.
                let room = self.capacity.get() - self.inner.len();
                self.inner.reserve_exact(self.inner.len().clamp(1, room));
            }
            self.inner.push(entry);
            None
        }
    }

    /// Removes and returns the worst element currently retained.
    pub fn pop_worst(&mut self) -> Option<ScoredResult> {
        self.inner.pop().map(|e| e.result)
    }

    /// Replaces the heap's contents with `results`, heapifying instead of n insertions.
    ///
    /// The caller must guarantee `results` holds at most `capacity` elements;
    /// unlike [`push`](Self::push) this performs no eviction, so any excess
    /// would silently exceed capacity.
    pub fn rebuild_from(&mut self, results: impl IntoIterator<Item = HeapResult<'index>>) {
        let order = self.order;
        self.inner = results
            .into_iter()
            .map(|r| HeapEntry {
                result: r.scored,
                record: r.record,
                order,
            })
            .collect();
        debug_assert!(self.inner.len() <= self.capacity.get());
    }

    /// Recomputes the scores of all retained elements through `rescore` and
    /// restores heap order, reusing the heap's storage.
    ///
    /// `rescore` sees the elements in unspecified order and may overwrite
    /// their scores freely; doc ids it changes are ignored.
    pub fn rescore(&mut self, rescore: impl FnOnce(&mut [ScoredResult])) {
        let mut entries = std::mem::take(&mut self.inner).into_vec();
        let mut scored: Vec<ScoredResult> = entries.iter().map(|e| e.result).collect();
        rescore(&mut scored);
        // `rescore` only rewrites scores in place (doc ids stay put), so the
        // scored slice stays index-aligned with `entries` and each stored
        // record can be re-paired with its updated score below.
        for (entry, scored) in entries.iter_mut().zip(scored) {
            entry.result.score = scored.score;
        }
        // Restore heap order under the (possibly) new scores, carrying each
        // entry's captured record along. The count never exceeded k, so
        // every entry is retained and a bulk rebuild needs no eviction.
        self.inner = BinaryHeap::from(entries);
    }

    /// Removes all elements, keeping the storage or reserving the initial
    /// storage again if [`drain_sorted`](Self::drain_sorted) took it.
    pub fn clear(&mut self) {
        self.inner.clear();
        self.inner.reserve_exact(self.capacity.get().min(INITIAL_CAPACITY_CAP));
    }

    /// Drains all elements in unspecified order, leaving the heap empty but reusable.
    ///
    /// Unlike [`drain_sorted`](Self::drain_sorted) this borrows the heap, so the
    /// caller can rescore the drained entries and push them back.
    pub fn drain_unsorted(
        &mut self,
    ) -> impl Iterator<Item = HeapResult<'index>> + use<'index, '_, O> {
        self.inner.drain().map(HeapResult::from)
    }

    /// Drains all elements and returns them sorted best-first.
    ///
    /// The returned vector takes over the heap's storage, so the heap is left
    /// empty without storage until [`clear`](Self::clear) reserves it again.
    pub fn drain_sorted(&mut self) -> Vec<HeapResult<'index>> {
        // BinaryHeap::into_sorted_vec() returns elements in ascending Ord order.
        // In our Ord impl "better" == "Less", so ascending == best-first already.
        std::mem::take(&mut self.inner)
            .into_sorted_vec()
            .into_iter()
            .map(HeapResult::from)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use itertools::Itertools;

    use super::*;
    use crate::order::Descending;

    fn non_zero_capacity(capacity: usize) -> NonZeroUsize {
        NonZeroUsize::new(capacity).unwrap()
    }

    /// Ascending comparator: lower score is better (e.g. vector distance).
    /// Descending comparator: higher score is better (e.g. numeric SORTBY).
    #[test]
    fn heap_fewer_than_k_preserves_all() {
        let mut heap = TopKHeap::new(non_zero_capacity(5), Ascending);
        heap.push(1, 3.0);
        heap.push(2, 1.0);
        heap.push(3, 2.0);

        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();

        assert_eq!(results.len(), 3);
        assert_eq!(results[0].score, 1.0);
        assert_eq!(results[1].score, 2.0);
        assert_eq!(results[2].score, 3.0);
    }

    #[test]
    fn heap_evicts_worst_when_full_asc() {
        let mut heap = TopKHeap::new(non_zero_capacity(3), Ascending);
        heap.push(1, 5.0);
        heap.push(2, 3.0);
        heap.push(3, 4.0);

        // Better score evicts the current worst (5.0)
        let inserted = heap.push(4, 2.0);
        assert!(inserted);
        assert_eq!(heap.len(), 3);

        // Worse score is rejected without changing the heap
        let not_inserted = heap.push(5, 6.0);
        assert!(!not_inserted);

        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();
        let scores: Vec<f64> = results.iter().map(|r| r.score).collect();
        assert_eq!(scores, vec![2.0, 3.0, 4.0]);
    }

    #[test]
    fn push_reports_the_evicted_doc() {
        let mut heap = TopKHeap::new(non_zero_capacity(1), Ascending);
        heap.push(1, 5.0);
        let offer = heap.push_with_record_lazy(2, 3.0, || None);
        assert_eq!(offer, Offer::Inserted { evicted: Some(1) });
    }

    #[test]
    fn heap_evicts_worst_when_full_desc() {
        let mut heap = TopKHeap::new(non_zero_capacity(3), Descending);
        heap.push(1, 1.0);
        heap.push(2, 3.0);
        heap.push(3, 2.0);

        // Better score (higher in DESC) evicts the current worst (1.0)
        let inserted = heap.push(4, 4.0);
        assert!(inserted);

        // Worse score (lower in DESC) is rejected
        let not_inserted = heap.push(5, 0.5);
        assert!(!not_inserted);

        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();
        let scores: Vec<f64> = results.iter().map(|r| r.score).collect();
        assert_eq!(scores, vec![4.0, 3.0, 2.0]);
    }

    #[test]
    fn heap_capacity_one_keeps_best_asc() {
        let mut heap = TopKHeap::new(non_zero_capacity(1), Ascending);
        heap.push(1, 5.0);
        heap.push(2, 3.0);
        heap.push(3, 4.0);

        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].score, 3.0);
        assert_eq!(results[0].doc_id, 2);
    }

    #[test]
    fn heap_tie_breaking_keeps_lower_doc_id() {
        let mut heap = TopKHeap::new(non_zero_capacity(2), Ascending);
        heap.push(10, 1.0);
        heap.push(5, 1.0);
        heap.push(3, 1.0); // third tied entry evicts doc_id 10 (highest loses the tie)

        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();
        let ids: Vec<DocId> = results.iter().map(|r| r.doc_id).collect();

        assert!(ids.contains(&3));
        assert!(ids.contains(&5));
        assert!(!ids.contains(&10));
    }

    #[test]
    fn heap_exact_duplicate_not_inserted_when_full() {
        let mut heap = TopKHeap::new(non_zero_capacity(2), Ascending);
        heap.push(1, 1.0);
        heap.push(2, 2.0);

        let inserted = heap.push(2, 2.0);

        assert!(!inserted);
        assert_eq!(heap.len(), 2);
        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();
        assert_eq!(results.len(), 2);
        assert_eq!(results.iter().filter(|r| r.doc_id == 2).count(), 1);
    }

    #[test]
    fn heap_tie_breaking_keeps_lower_doc_id_desc() {
        let mut heap = TopKHeap::new(non_zero_capacity(2), Descending);
        heap.push(10, 1.0);
        heap.push(5, 1.0);
        heap.push(3, 1.0); // third tied entry evicts doc_id 10 (highest loses the tie, regardless of sort direction)

        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();
        let ids: Vec<DocId> = results.iter().map(|r| r.doc_id).collect();

        assert!(ids.contains(&3));
        assert!(ids.contains(&5));
        assert!(!ids.contains(&10));
    }

    #[test]
    fn heap_tiebreak_desc_evicts_higher_doc_id() {
        let mut heap = TopKHeap::new(non_zero_capacity(2), Descending);
        heap.push(5, 1.0);
        heap.push(10, 1.0);
        heap.push(3, 1.0);

        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();
        let ids: Vec<DocId> = results.iter().map(|r| r.doc_id).collect();

        assert!(ids.contains(&5));
        assert!(!ids.contains(&10));
        assert!(ids.contains(&3));
    }

    #[test]
    fn heap_tiebreak_asc_evicts_higher_doc_id() {
        let mut heap = TopKHeap::new(non_zero_capacity(2), Ascending);
        heap.push(5, 1.0);
        heap.push(10, 1.0);
        heap.push(3, 1.0);

        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();
        let ids: Vec<DocId> = results.iter().map(|r| r.doc_id).collect();

        assert!(ids.contains(&5));
        assert!(!ids.contains(&10));
        assert!(ids.contains(&3));
    }

    #[test]
    fn heap_peek_worst_returns_eviction_candidate() {
        let mut heap = TopKHeap::new(non_zero_capacity(3), Ascending);
        heap.push(1, 2.0);
        heap.push(2, 5.0);
        heap.push(3, 3.0);

        assert_eq!(heap.peek_worst().unwrap().score, 5.0);
    }

    #[test]
    fn drain_sorted_best_first_asc() {
        let mut heap = TopKHeap::new(non_zero_capacity(4), Ascending);
        for (id, score) in [(1, 4.0), (2, 1.0), (3, 3.0), (4, 2.0)] {
            heap.push(id, score);
        }

        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();

        let scores: Vec<f64> = results.iter().map(|r| r.score).collect();
        assert_eq!(scores, vec![1.0, 2.0, 3.0, 4.0]);
    }

    #[test]
    fn drain_sorted_best_first_desc() {
        let mut heap = TopKHeap::new(non_zero_capacity(4), Descending);
        for (id, score) in [(1, 4.0), (2, 1.0), (3, 3.0), (4, 2.0)] {
            heap.push(id, score);
        }

        let results = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored)
            .collect_vec();

        let scores: Vec<f64> = results.iter().map(|r| r.score).collect();
        assert_eq!(scores, vec![4.0, 3.0, 2.0, 1.0]);
    }

    #[test]
    fn pop_worst_removes_eviction_candidate_asc() {
        let mut heap = TopKHeap::new(non_zero_capacity(3), Ascending);
        heap.push(1, 2.0);
        heap.push(2, 5.0);
        heap.push(3, 3.0);

        let worst = heap.pop_worst().unwrap();

        assert_eq!(worst.score, 5.0);
        assert_eq!(worst.doc_id, 2);
        assert_eq!(heap.len(), 2);
    }

    #[test]
    fn pop_worst_removes_eviction_candidate_desc() {
        let mut heap = TopKHeap::new(non_zero_capacity(3), Descending);
        heap.push(1, 4.0);
        heap.push(2, 1.0);
        heap.push(3, 2.0);

        let worst = heap.pop_worst().unwrap();

        assert_eq!(worst.score, 1.0);
        assert_eq!(worst.doc_id, 2);
        assert_eq!(heap.len(), 2);
    }

    #[test]
    fn pop_worst_on_empty_returns_none() {
        let mut heap = TopKHeap::new(non_zero_capacity(3), Ascending);
        assert!(heap.pop_worst().is_none());
    }

    #[test]
    fn peek_worst_on_empty_returns_none() {
        let heap = TopKHeap::new(non_zero_capacity(3), Ascending);
        assert!(heap.peek_worst().is_none());
    }

    #[test]
    fn pop_worst_allows_reinsertion() {
        let mut heap = TopKHeap::new(non_zero_capacity(2), Ascending);
        heap.push(1, 3.0);
        heap.push(2, 1.0);
        heap.pop_worst();

        let inserted = heap.push(3, 2.5);

        assert!(inserted);
        assert_eq!(heap.len(), 2);
    }

    #[test]
    fn rescore_reorders_by_new_scores_and_keeps_doc_ids() {
        let mut heap = TopKHeap::new(non_zero_capacity(3), Ascending);
        heap.push(1, 1.0);
        heap.push(2, 2.0);
        heap.push(3, 3.0);

        heap.rescore(|scored| {
            for r in scored {
                r.score = 10.0 - r.score;
                r.doc_id += 100;
            }
        });

        let sorted: Vec<(DocId, f64)> = heap
            .drain_sorted()
            .iter()
            .map(|r| (r.scored.doc_id, r.scored.score))
            .collect();
        assert_eq!(sorted, vec![(3, 7.0), (2, 8.0), (1, 9.0)]);
    }

    #[test]
    fn drain_sorted_then_clear_reuses_heap() {
        let mut heap = TopKHeap::new(non_zero_capacity(2), Ascending);
        heap.push(1, 2.0);
        heap.push(2, 1.0);
        assert_eq!(heap.drain_sorted().len(), 2);
        assert!(heap.is_empty());

        heap.clear();
        heap.push(3, 4.0);
        heap.push(4, 3.0);
        heap.push(5, 5.0);
        let ids: Vec<DocId> = heap
            .drain_sorted()
            .iter()
            .map(|r| r.scored.doc_id)
            .collect();
        assert_eq!(ids, vec![4, 3]);
    }

    #[test]
    fn drain_unsorted_empties_heap_and_returns_all() {
        let mut heap = TopKHeap::new(non_zero_capacity(3), Ascending);
        heap.push(1, 2.0);
        heap.push(2, 5.0);
        heap.push(3, 3.0);

        let mut drained: Vec<ScoredResult> = heap.drain_unsorted().map(|r| r.scored).collect();
        assert_eq!(drained.len(), 3);
        assert!(heap.is_empty(), "drain_unsorted must leave the heap empty");

        // Order is unspecified; sort by doc_id to check membership.
        drained.sort_by_key(|r| r.doc_id);
        let scores: Vec<f64> = drained.iter().map(|r| r.score).collect();
        assert_eq!(scores, vec![2.0, 5.0, 3.0]);

        // The heap stays reusable: re-pushing rebuilds order.
        for r in drained {
            heap.push(r.doc_id, r.score);
        }
        let sorted: Vec<ScoredResult> = heap.drain_sorted().into_iter().map(|r| r.scored).collect();
        assert_eq!(sorted[0].score, 2.0);
        assert_eq!(sorted[2].score, 5.0);
    }

    #[test]
    fn new_reserves_at_most_the_cap() {
        let heap = TopKHeap::<Ascending>::new(non_zero_capacity(10), Ascending);
        assert!(heap.inner.capacity() >= 10);

        // A capacity at the allocation limit reserves only the cap.
        let heap = TopKHeap::<Ascending>::new(NonZeroUsize::MAX, Ascending);
        assert!(heap.inner.capacity() >= INITIAL_CAPACITY_CAP);
        assert!(heap.inner.capacity() < 2 * INITIAL_CAPACITY_CAP);
        assert!(heap.is_empty());
        assert!(!heap.is_full());
    }

    #[test]
    fn heap_with_k_above_the_cap_keeps_every_candidate_until_full() {
        let k = INITIAL_CAPACITY_CAP + 10;
        let mut heap = TopKHeap::new(non_zero_capacity(k), Ascending);
        // Two candidates beyond K, pushed worst first, so the two worst are evicted.
        for doc_id in (1..=k as DocId + 2).rev() {
            heap.push(doc_id, doc_id as f64);
        }
        assert!(heap.is_full());
        assert_eq!(heap.len(), k);
        // Growth stops at the capacity rather than at the next doubling.
        assert!(heap.inner.capacity() < 2 * INITIAL_CAPACITY_CAP);

        let ids = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored.doc_id)
            .collect_vec();
        assert_eq!(ids, (1..=k as DocId).collect_vec());
    }

    #[test]
    #[cfg_attr(miri, ignore = "too slow under Miri; the native run covers it")]
    fn heap_with_k_far_above_the_cap_grows_repeatedly_and_keeps_every_candidate() {
        let k = 4 * INITIAL_CAPACITY_CAP + 7;
        let mut heap = TopKHeap::new(non_zero_capacity(k), Ascending);
        // Capacities seen along the way, without repeats. Bounds below avoid
        // depending on the allocator's exact rounding.
        let mut capacities = vec![heap.inner.capacity()];
        // Three candidates beyond K, pushed worst first, so the three worst are evicted.
        for doc_id in (1..=k as DocId + 3).rev() {
            heap.push(doc_id, doc_id as f64);
            let capacity = heap.inner.capacity();
            assert!(capacity >= heap.len());
            if capacities.last() != Some(&capacity) {
                capacities.push(capacity);
            }
        }
        assert_eq!(heap.len(), k);
        assert!(
            capacities.len() >= 3,
            "reaching K takes at least two growth steps: {capacities:?}"
        );
        assert!(
            capacities.iter().any(|&c| c > 2 * INITIAL_CAPACITY_CAP),
            "capacity must grow past twice the cap before reaching K: {capacities:?}"
        );
        assert!(heap.inner.capacity() < 2 * k);

        let ids = heap
            .drain_sorted()
            .into_iter()
            .map(|r| r.scored.doc_id)
            .collect_vec();
        assert_eq!(ids, (1..=k as DocId).collect_vec());
    }

    #[test]
    fn heap_is_empty_and_is_full() {
        let mut heap = TopKHeap::new(non_zero_capacity(2), Ascending);
        assert!(heap.is_empty());
        assert!(!heap.is_full());

        heap.push(1, 1.0);
        assert!(!heap.is_empty());
        assert!(!heap.is_full());

        heap.push(2, 2.0);
        assert!(!heap.is_empty());
        assert!(heap.is_full());
    }
}
