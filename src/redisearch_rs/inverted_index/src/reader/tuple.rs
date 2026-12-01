/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Reading [tuple records](crate::codec::tuple) for a query.

use std::ops::Bound;
use std::sync::Arc;

use super::{
    IndexReader, NumericReader, RefreshOutcome, ReseatIndex, ResumableReader, SuspendableReader,
};
use crate::codec::tuple::{Tuple, TupleKey};
use ffi::IndexFlags;
use index_result::RSIndexResult;
use rqe_core::DocId;

/// A set of [`TupleKey`] intervals, each end inclusive, exclusive or unbounded.
///
/// Kept sorted by start and with no two intervals overlapping or touching, so a key
/// is checked with one binary search. [`TupleIntervals::new`] establishes that.
#[derive(Debug, Clone, PartialEq)]
pub struct TupleIntervals(Box<[(Bound<TupleKey>, Bound<TupleKey>)]>);

impl TupleIntervals {
    /// The union of `intervals`, in any order. Empty intervals are dropped.
    pub fn new(intervals: impl IntoIterator<Item = (Bound<TupleKey>, Bound<TupleKey>)>) -> Self {
        let mut intervals: Vec<_> = intervals
            .into_iter()
            .filter(|&(start, end)| !is_empty(start, end))
            .collect();
        intervals.sort_by(|a, b| cmp_start(a.0, b.0));
        let mut merged: Vec<(Bound<TupleKey>, Bound<TupleKey>)> =
            Vec::with_capacity(intervals.len());
        for (start, end) in intervals {
            if let Some(last) = merged.last_mut()
                && !starts_after(start, last.1)
            {
                if cmp_end(end, last.1).is_gt() {
                    last.1 = end;
                }
                continue;
            }
            merged.push((start, end));
        }
        Self(merged.into_boxed_slice())
    }

    /// The intervals, sorted, disjoint and not touching.
    pub fn intervals(&self) -> &[(Bound<TupleKey>, Bound<TupleKey>)] {
        &self.0
    }

    /// Whether `key` lies in one of the intervals.
    #[inline]
    pub fn contains(&self, key: TupleKey) -> bool {
        // The last interval starting at or before `key` is the only one that can hold it.
        let after = self.0.partition_point(|&(start, _)| !after_key(start, key));
        after > 0 && !before_key(self.0[after - 1].1, key)
    }

    /// The intervals that hold a key in `min..=max`: what a reader of a leaf whose
    /// keys lie there needs to check.
    pub fn restrict(&self, min: TupleKey, max: TupleKey) -> Self {
        Self(
            self.0
                .iter()
                .filter(|&&(start, end)| !after_key(start, max) && !before_key(end, min))
                .copied()
                .collect(),
        )
    }

    /// Whether every key in `min..=max` lies in one interval, so no record between
    /// them needs checking.
    pub fn covers(&self, min: TupleKey, max: TupleKey) -> bool {
        let after = self.0.partition_point(|&(start, _)| !after_key(start, min));
        after > 0 && !before_key(self.0[after - 1].1, max)
    }
}

/// Whether `start` excludes `key`, lying above it.
fn after_key(start: Bound<TupleKey>, key: TupleKey) -> bool {
    match start {
        Bound::Unbounded => false,
        Bound::Included(s) => s > key,
        Bound::Excluded(s) => s >= key,
    }
}

/// Whether `end` excludes `key`, lying below it.
fn before_key(end: Bound<TupleKey>, key: TupleKey) -> bool {
    match end {
        Bound::Unbounded => false,
        Bound::Included(e) => e < key,
        Bound::Excluded(e) => e <= key,
    }
}

/// Whether no key lies between `start` and `end`.
///
/// Conservative for an interval between two adjacent keys with both ends excluded:
/// nothing lies there, but it is kept, and matches nothing.
fn is_empty(start: Bound<TupleKey>, end: Bound<TupleKey>) -> bool {
    match (start, end) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
        (Bound::Included(s), Bound::Included(e)) => s > e,
        (Bound::Included(s) | Bound::Excluded(s), Bound::Included(e) | Bound::Excluded(e)) => {
            s >= e
        }
    }
}

/// Orders two starts by the smallest key each admits.
fn cmp_start(a: Bound<TupleKey>, b: Bound<TupleKey>) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (Bound::Unbounded, Bound::Unbounded) => Ordering::Equal,
        (Bound::Unbounded, _) => Ordering::Less,
        (_, Bound::Unbounded) => Ordering::Greater,
        (Bound::Included(x), Bound::Included(y)) | (Bound::Excluded(x), Bound::Excluded(y)) => {
            x.cmp_total(&y)
        }
        (Bound::Included(x), Bound::Excluded(y)) => x.cmp_total(&y).then(Ordering::Less),
        (Bound::Excluded(x), Bound::Included(y)) => x.cmp_total(&y).then(Ordering::Greater),
    }
}

/// Orders two ends by the largest key each admits.
fn cmp_end(a: Bound<TupleKey>, b: Bound<TupleKey>) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (Bound::Unbounded, Bound::Unbounded) => Ordering::Equal,
        (Bound::Unbounded, _) => Ordering::Greater,
        (_, Bound::Unbounded) => Ordering::Less,
        (Bound::Included(x), Bound::Included(y)) | (Bound::Excluded(x), Bound::Excluded(y)) => {
            x.cmp_total(&y)
        }
        (Bound::Included(x), Bound::Excluded(y)) => x.cmp_total(&y).then(Ordering::Greater),
        (Bound::Excluded(x), Bound::Included(y)) => x.cmp_total(&y).then(Ordering::Less),
    }
}

/// Whether an interval starting at `start` begins strictly after one ending at `end`
/// with a gap between them, so the two cannot be merged into one.
fn starts_after(start: Bound<TupleKey>, end: Bound<TupleKey>) -> bool {
    match (start, end) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
        // An interval ending at `+inf` and one starting at the key right after it, such as
        // two consecutive ordinals' whole ranges: no key lies between them.
        (Bound::Included(s), Bound::Included(e))
            if e.value == f64::INFINITY && e.next_up().cmp_total(&s).is_eq() =>
        {
            false
        }
        // `..=e` and `s..` touch at `s == e`; `..e` and `e..` touch too.
        (Bound::Included(s), Bound::Included(e)) | (Bound::Excluded(s), Bound::Included(e)) => {
            s > e
        }
        (Bound::Included(s), Bound::Excluded(e)) => s > e,
        // `..e` and `(e..`: `e` itself is in neither.
        (Bound::Excluded(s), Bound::Excluded(e)) => s >= e,
    }
}

/// What one level of a key must hold for a [`TupleFilter`] branch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum LevelMatch {
    /// Any ordinal.
    #[default]
    Any,
    /// One of the ordinals, sorted and without repeats.
    In(Box<[u32]>),
    /// None of the ordinals, sorted and without repeats.
    NotIn(Box<[u32]>),
}

impl LevelMatch {
    /// The set of `ordinals`, in any order, or its complement when `negated`.
    pub fn set(ordinals: impl IntoIterator<Item = u32>, negated: bool) -> Self {
        let mut ordinals: Vec<u32> = ordinals.into_iter().collect();
        ordinals.sort_unstable();
        ordinals.dedup();
        if negated {
            Self::NotIn(ordinals.into_boxed_slice())
        } else {
            Self::In(ordinals.into_boxed_slice())
        }
    }

    #[inline]
    fn holds(&self, ordinal: u32) -> bool {
        match self {
            Self::Any => true,
            Self::In(set) => set.binary_search(&ordinal).is_ok(),
            Self::NotIn(set) => set.binary_search(&ordinal).is_err(),
        }
    }
}

/// One alternative of a [`TupleFilter`]: a condition per level and a range on the value.
#[derive(Debug, Clone, PartialEq)]
pub struct BranchMatch {
    /// The condition on each level, first level first.
    pub levels: [LevelMatch; TupleKey::LEVELS],
    /// The lower end of the value.
    pub start: Bound<f64>,
    /// The upper end of the value.
    pub end: Bound<f64>,
}

impl BranchMatch {
    #[inline]
    fn holds(&self, key: TupleKey) -> bool {
        let value_ok = (match self.start {
            Bound::Unbounded => true,
            Bound::Included(s) => key.value >= s,
            Bound::Excluded(s) => key.value > s,
        }) && (match self.end {
            Bound::Unbounded => true,
            Bound::Included(e) => key.value <= e,
            Bound::Excluded(e) => key.value < e,
        });
        value_ok
            && self
                .levels
                .iter()
                .zip(key.levels)
                .all(|(level, ordinal)| level.holds(ordinal))
    }
}

/// The keys a query keeps from a leaf it reaches only in part: those some branch holds.
///
/// Shared by every leaf of one query, so cloning it is cheap.
#[derive(Debug, Clone, PartialEq)]
pub struct TupleFilter(Arc<[BranchMatch]>);

impl TupleFilter {
    /// The keys some of `branches` hold.
    pub fn new(branches: impl IntoIterator<Item = BranchMatch>) -> Self {
        Self(branches.into_iter().collect())
    }

    /// The branches.
    pub fn branches(&self) -> &[BranchMatch] {
        &self.0
    }

    /// Whether some branch holds `key`.
    #[inline]
    pub fn contains(&self, key: TupleKey) -> bool {
        self.0.iter().any(|b| b.holds(key))
    }
}

/// A reader over [tuple records](crate::codec::tuple) for a query: it returns the
/// records whose key the [`TupleFilter`] holds, or every record without one, and
/// returns them as plain numeric results.
///
/// Every tuple reader that hands results to a query goes through this one: it is
/// what restores the [`field_mask`](RSIndexResult::field_mask) the decoder borrows for
/// the level ordinals.
///
/// # Invariants
///
/// 1. **Layout compatibility across modes.** As for
///    [`FilterNumericReader`](super::FilterNumericReader): `#[repr(C)]`, and `IR` is
///    its only mode-dependent field. Enforced by the `const _` proof below.
#[repr(C)]
pub struct FilterTupleReader<IR> {
    /// The keys to return, or `None` for all of them.
    filter: Option<TupleFilter>,

    /// The reader the records come from.
    inner: IR,
}

const _: () = {
    use crate::RawIndexReaderCore;
    use ref_mode::{Active, Suspended};
    use std::mem::{align_of, offset_of, size_of};
    type A = FilterTupleReader<RawIndexReaderCore<Active<'static>, Tuple>>;
    type S = FilterTupleReader<RawIndexReaderCore<Suspended, Tuple>>;
    assert!(offset_of!(A, filter) == offset_of!(S, filter));
    assert!(offset_of!(A, inner) == offset_of!(S, inner));
    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

impl<IR> FilterTupleReader<IR> {
    /// Return the records of `inner` whose key `filter` holds, or all of them.
    pub const fn new(filter: Option<TupleFilter>, inner: IR) -> Self {
        Self { filter, inner }
    }

    /// The keys this reader returns, or `None` for all of them.
    pub const fn filter(&self) -> Option<&TupleFilter> {
        self.filter.as_ref()
    }

    /// Whether the record just decoded into `result` is one to return.
    #[inline(always)]
    fn accept(&self, result: &mut RSIndexResult<'_>) -> bool {
        let levels = Tuple::levels_of(result);
        // Back to what a numeric result carries, before anyone else sees it.
        Tuple::restore_mask(result);
        let Some(filter) = &self.filter else {
            return true;
        };
        // SAFETY: tuple records decode into numeric results.
        let value = unsafe { result.as_numeric_unchecked() };
        filter.contains(TupleKey { levels, value })
    }
}

// SAFETY: layout compatibility is invariant 1 on `FilterTupleReader`.
unsafe impl<IR: SuspendableReader> SuspendableReader for FilterTupleReader<IR> {
    type Suspended = FilterTupleReader<IR::Suspended>;
}

impl<I: ?Sized, IR: ReseatIndex<I>> ReseatIndex<I> for FilterTupleReader<IR> {
    unsafe fn reseat(&mut self, index: std::ptr::NonNull<I>) {
        // SAFETY: the caller upholds the trait's contract, which forwards as is.
        unsafe { self.inner.reseat(index) }
    }
}

// SAFETY: layout compatibility is invariant 1 on `FilterTupleReader`.
unsafe impl<RS: ResumableReader> ResumableReader for FilterTupleReader<RS>
where
    for<'a> FilterTupleReader<RS::Resumed<'a>>: IndexReader<'a>,
{
    type Resumed<'a> = FilterTupleReader<RS::Resumed<'a>>;

    unsafe fn refresh_pointers(&mut self) -> RefreshOutcome {
        // SAFETY: our caller upholds the read-lock obligation, forwarded unchanged.
        unsafe { self.inner.refresh_pointers() }
    }
}

impl<'index, IR: NumericReader<'index>> IndexReader<'index> for FilterTupleReader<IR> {
    /// # Safety
    ///
    /// 1. `result.is_numeric()` must be true when this function is called.
    #[inline(always)]
    fn next_record(&mut self, result: &mut RSIndexResult<'index>) -> std::io::Result<bool> {
        loop {
            if !self.inner.next_record(result)? {
                return Ok(false);
            }
            if self.accept(result) {
                return Ok(true);
            }
        }
    }

    /// # Safety
    ///
    /// 1. `result.is_numeric()` must be true when this function is called.
    #[inline(always)]
    fn seek_record(
        &mut self,
        doc_id: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<bool> {
        if !self.inner.seek_record(doc_id, result)? {
            return Ok(false);
        }
        if self.accept(result) {
            Ok(true)
        } else {
            self.next_record(result)
        }
    }

    fn skip_to(&mut self, doc_id: DocId) -> bool {
        self.inner.skip_to(doc_id)
    }

    fn reset(&mut self) {
        self.inner.reset();
    }

    fn unique_docs(&self) -> u64 {
        self.inner.unique_docs()
    }

    fn has_duplicates(&self) -> bool {
        self.inner.has_duplicates()
    }

    fn flags(&self) -> IndexFlags {
        self.inner.flags()
    }

    fn needs_revalidation(&self) -> bool {
        self.inner.needs_revalidation()
    }
}

impl<'index, IR: NumericReader<'index>> NumericReader<'index> for FilterTupleReader<IR> {}

#[cfg(test)]
mod tests {
    use super::*;

    const fn key(path: u32, value: f64) -> TupleKey {
        TupleKey {
            levels: [path, 0, 0, 0],
            value,
        }
    }

    #[test]
    fn every_bound_combination_is_honoured() {
        use Bound::*;
        let cases = [
            (
                (Included(key(1, 2.0)), Included(key(1, 4.0))),
                [false, true, true, true, false],
            ),
            (
                (Excluded(key(1, 2.0)), Included(key(1, 4.0))),
                [false, false, true, true, false],
            ),
            (
                (Included(key(1, 2.0)), Excluded(key(1, 4.0))),
                [false, true, true, false, false],
            ),
            (
                (Excluded(key(1, 2.0)), Excluded(key(1, 4.0))),
                [false, false, true, false, false],
            ),
            (
                (Unbounded, Included(key(1, 4.0))),
                [true, true, true, true, false],
            ),
            (
                (Excluded(key(1, 2.0)), Unbounded),
                [false, false, true, true, true],
            ),
        ];
        let probes = [
            key(1, 1.0),
            key(1, 2.0),
            key(1, 3.0),
            key(1, 4.0),
            key(1, 5.0),
        ];
        for (interval, expected) in cases {
            let filter = TupleIntervals::new([interval]);
            for (probe, expected) in probes.iter().zip(expected) {
                assert_eq!(
                    filter.contains(*probe),
                    expected,
                    "{interval:?} on {probe:?}"
                );
            }
        }
    }

    #[test]
    fn intervals_on_other_paths_do_not_leak() {
        use Bound::*;
        let filter = TupleIntervals::new([
            (
                Included(key(3, f64::NEG_INFINITY)),
                Included(key(3, f64::INFINITY)),
            ),
            (Included(key(7, 0.0)), Excluded(key(7, 10.0))),
        ]);
        assert!(filter.contains(key(3, -1e300)));
        assert!(!filter.contains(key(2, 5.0)));
        assert!(!filter.contains(key(4, 5.0)));
        assert!(filter.contains(key(7, 9.0)));
        assert!(!filter.contains(key(7, 10.0)));
        assert!(filter.covers(key(3, 1.0), key(3, 2.0)));
        assert!(!filter.covers(key(3, 1.0), key(7, 2.0)));
    }

    #[test]
    fn overlapping_and_touching_intervals_merge() {
        use Bound::*;
        let filter = TupleIntervals::new([
            (Included(key(1, 5.0)), Included(key(1, 9.0))),
            (Included(key(1, 0.0)), Excluded(key(1, 5.0))),
            (Excluded(key(1, 9.0)), Included(key(1, 12.0))),
            (Excluded(key(1, 20.0)), Excluded(key(1, 20.0))),
        ]);
        assert_eq!(
            filter.intervals(),
            &[(Included(key(1, 0.0)), Included(key(1, 12.0)))][..]
        );
        // `(e..` after `..e)` leaves `e` out, so the two stay apart.
        let apart = TupleIntervals::new([
            (Unbounded, Excluded(key(1, 5.0))),
            (Excluded(key(1, 5.0)), Unbounded),
        ]);
        assert_eq!(apart.intervals().len(), 2);
        // Whole ranges of consecutive ordinals form one interval.
        let paths = TupleIntervals::new((4..7).map(|p| {
            (
                Included(key(p, f64::NEG_INFINITY)),
                Included(key(p, f64::INFINITY)),
            )
        }));
        assert_eq!(
            paths.intervals(),
            &[(
                Included(key(4, f64::NEG_INFINITY)),
                Included(key(6, f64::INFINITY))
            )][..]
        );
        assert!(paths.covers(key(4, 1.0), key(6, 2.0)));
        assert_eq!(
            filter.restrict(key(1, 13.0), key(2, 0.0)).intervals(),
            &[][..] as &[(Bound<TupleKey>, Bound<TupleKey>)]
        );
        assert!(!apart.contains(key(1, 5.0)));
        assert!(apart.contains(key(1, 4.0)) && apart.contains(key(1, 6.0)));
    }

    #[test]
    fn a_filter_checks_every_level_and_the_value() {
        use Bound::*;
        let filter = TupleFilter::new([
            BranchMatch {
                levels: [
                    LevelMatch::Any,
                    LevelMatch::set([2, 3], false),
                    LevelMatch::Any,
                    LevelMatch::Any,
                ],
                start: Included(1.0),
                end: Excluded(5.0),
            },
            BranchMatch {
                levels: [
                    LevelMatch::set([7], false),
                    LevelMatch::set([2], true),
                    LevelMatch::Any,
                    LevelMatch::Any,
                ],
                start: Unbounded,
                end: Unbounded,
            },
        ]);
        let k = |a, b, v| TupleKey {
            levels: [a, b, 0, 0],
            value: v,
        };
        assert!(filter.contains(k(1, 2, 1.0)));
        assert!(!filter.contains(k(1, 2, 5.0)));
        assert!(!filter.contains(k(1, 4, 2.0)));
        assert!(filter.contains(k(7, 4, -100.0)));
        assert!(!filter.contains(k(7, 2, -100.0)));
        assert!(filter.contains(k(7, 3, 2.0)));
    }
}
