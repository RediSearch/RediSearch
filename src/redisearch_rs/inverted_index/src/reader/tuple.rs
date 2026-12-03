/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Reading [tuple records](crate::codec::tuple) for a query.
//!
//! Both structures here work on packed keys only: [`TupleIntervals`] compares whole keys,
//! and [`TupleFilter`] compares the integer each slot of a key holds. Neither knows what a
//! slot means; the planner that builds them does.

use std::sync::Arc;

use super::{
    IndexReader, NumericReader, RefreshOutcome, ReseatIndex, ResumableReader, SuspendableReader,
};
use crate::codec::tuple::{KeyError, KeyShape, Tuple, TupleKey};
use ffi::IndexFlags;
use index_result::RSIndexResult;
use rqe_core::DocId;

/// A set of closed [`TupleKey`] intervals `[start, end]`.
///
/// Kept sorted and with no two intervals overlapping or adjacent, so a key is checked with one
/// binary search. [`TupleIntervals::new`] establishes that.
#[derive(Debug, Clone, PartialEq)]
pub struct TupleIntervals(Box<[(TupleKey, TupleKey)]>);

impl TupleIntervals {
    /// The union of `intervals`, in any order. Empty intervals are dropped.
    pub fn new(intervals: impl IntoIterator<Item = (TupleKey, TupleKey)>) -> Self {
        let mut intervals: Vec<_> = intervals.into_iter().filter(|(s, e)| s <= e).collect();
        intervals.sort_unstable();
        let mut merged: Vec<(TupleKey, TupleKey)> = Vec::with_capacity(intervals.len());
        for (start, end) in intervals {
            if let Some(last) = merged.last_mut()
                && (start <= last.1 || start == last.1.next_up())
            {
                last.1 = last.1.max(end);
                continue;
            }
            merged.push((start, end));
        }
        Self(merged.into_boxed_slice())
    }

    /// The intervals, sorted, disjoint and not adjacent.
    pub fn intervals(&self) -> &[(TupleKey, TupleKey)] {
        &self.0
    }

    /// Whether `key` lies in one of the intervals.
    pub fn contains(&self, key: TupleKey) -> bool {
        self.covers(key, key)
    }

    /// Whether every key in `min..=max` lies in one interval.
    pub fn covers(&self, min: TupleKey, max: TupleKey) -> bool {
        let after = self.0.partition_point(|&(start, _)| start <= min);
        after > 0 && max <= self.0[after - 1].1
    }
}

/// The integers one slot of a key may hold for a [`TupleFilter`] branch: `None` for any,
/// otherwise closed ranges, sorted and disjoint.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlotMatch(Option<Box<[(u64, u64)]>>);

impl SlotMatch {
    /// Any integer.
    pub const ANY: Self = Self(None);

    /// The integers in `ranges`, closed, in any order. Empty ranges are dropped.
    pub fn ranges(ranges: impl IntoIterator<Item = (u64, u64)>) -> Self {
        let mut ranges: Vec<_> = ranges.into_iter().filter(|(lo, hi)| lo <= hi).collect();
        ranges.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
        for (lo, hi) in ranges {
            if let Some(last) = merged.last_mut()
                && lo <= last.1.saturating_add(1)
            {
                last.1 = last.1.max(hi);
                continue;
            }
            merged.push((lo, hi));
        }
        Self(Some(merged.into_boxed_slice()))
    }

    /// The integers of `points`.
    pub fn points(points: impl IntoIterator<Item = u64>) -> Self {
        Self::ranges(points.into_iter().map(|p| (p, p)))
    }

    /// Whether any integer is allowed.
    pub const fn is_any(&self) -> bool {
        self.0.is_none()
    }

    /// Whether no integer is allowed.
    pub fn is_empty(&self) -> bool {
        self.0.as_ref().is_some_and(|r| r.is_empty())
    }

    #[inline]
    fn holds(&self, slot: u64) -> bool {
        let Some(ranges) = &self.0 else {
            return true;
        };
        let after = ranges.partition_point(|&(lo, _)| lo <= slot);
        after > 0 && slot <= ranges[after - 1].1
    }
}

/// One alternative of a [`TupleFilter`]: what each slot of a key may hold, in key order.
#[derive(Debug, Clone, PartialEq)]
pub struct BranchMatch {
    /// One condition per slot of the keys it filters, in key order, as many as the
    /// [`KeyShape`] of the [`TupleFilter`] it joins has slots. For a TAG slot the integers
    /// are ordinals, for a NUMERIC one [`encode_f64`](crate::codec::tuple::encode_f64)
    /// encodings.
    pub slots: Box<[SlotMatch]>,
}

impl BranchMatch {
    /// Whether `key` is held, which needs a key of the shape [`TupleFilter::new`] checked
    /// this branch against.
    #[inline]
    fn holds(&self, key: &TupleKey) -> bool {
        debug_assert_eq!(self.slots.len(), key.shape().len());
        self.slots
            .iter()
            .enumerate()
            .all(|(i, slot)| slot.holds(key.raw(i)))
    }
}

/// The keys a query keeps from a leaf it reaches only in part: those some branch holds.
///
/// Shared by every leaf of one query, so cloning it is cheap.
#[derive(Debug, Clone, PartialEq)]
pub struct TupleFilter {
    shape: KeyShape,
    branches: Arc<[BranchMatch]>,
}

impl TupleFilter {
    /// The keys of `shape` some of `branches` hold.
    ///
    /// # Errors
    ///
    /// [`KeyError::Mismatch`] when a branch does not have one condition per slot of `shape`,
    /// which a read could not tell apart from a match, or abort on.
    pub fn new(
        shape: KeyShape,
        branches: impl IntoIterator<Item = BranchMatch>,
    ) -> Result<Self, KeyError> {
        let branches: Arc<[BranchMatch]> = branches.into_iter().collect();
        if branches.iter().any(|b| b.slots.len() != shape.len()) {
            return Err(KeyError::Mismatch);
        }
        Ok(Self { shape, branches })
    }

    /// The shape of the keys this filter reads.
    pub const fn shape(&self) -> KeyShape {
        self.shape
    }

    /// The branches.
    pub fn branches(&self) -> &[BranchMatch] {
        &self.branches
    }

    /// Whether some branch holds `key`, a key of [`TupleFilter::shape`].
    #[inline]
    pub fn contains(&self, key: TupleKey) -> bool {
        debug_assert_eq!(key.shape(), self.shape);
        self.branches.iter().any(|b| b.holds(&key))
    }
}

/// A reader over [tuple records](crate::codec::tuple) for a query: it returns the
/// records whose key the [`TupleFilter`] holds, or every record without one, and
/// returns them as plain numeric results.
///
/// The results carry their packed key in the numeric payload, where nothing a query does
/// with a numeric result reads it.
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
    fn accept(&self, result: &RSIndexResult<'_>) -> bool {
        let Some(filter) = &self.filter else {
            return true;
        };
        filter.contains(Tuple::key_of(result))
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
    /// `result` must hold a [`RawResultData::Numeric`](index_result::RawResultData::Numeric)
    /// result: any other kind, a `Metric` or a `SparseScore` included, is an
    /// [`InvalidInput`](std::io::ErrorKind::InvalidInput) error.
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

    /// `result` must hold a [`RawResultData::Numeric`](index_result::RawResultData::Numeric)
    /// result: any other kind, a `Metric` or a `SparseScore` included, is an
    /// [`InvalidInput`](std::io::ErrorKind::InvalidInput) error.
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
    use crate::codec::tuple::{KeyShape, Slot, SlotKind, encode_f64};

    /// A key of `(tag, tag, number)`.
    fn key(a: u32, b: u32, value: f64) -> TupleKey {
        TupleKey::new(&[Slot::Tag(a), Slot::Tag(b), Slot::Numeric(value)]).unwrap()
    }

    fn shape() -> KeyShape {
        KeyShape::new(&[SlotKind::Tag, SlotKind::Tag, SlotKind::Numeric]).unwrap()
    }

    fn whole(a: u32) -> (TupleKey, TupleKey) {
        (
            TupleKey::from_raw(shape(), &[u64::from(a), 0, 0]).unwrap(),
            TupleKey::from_raw(shape(), &[u64::from(a), u64::from(u32::MAX), u64::MAX]).unwrap(),
        )
    }

    #[test]
    fn intervals_merge_when_they_overlap_or_touch() {
        let set = TupleIntervals::new([whole(6), whole(4), whole(5), whole(9)]);
        assert_eq!(set.intervals(), &[(whole(4).0, whole(6).1), whole(9)][..]);
        assert!(set.covers(key(4, 1, -3.0), key(6, 7, 3.0)));
        assert!(!set.covers(key(6, 7, 3.0), key(9, 1, 0.0)));
        assert!(set.contains(key(9, 1, 0.0)));
        assert!(!set.contains(key(7, 1, 0.0)));
    }

    #[test]
    fn every_bound_combination_of_a_value_range_is_honoured() {
        // Exclusive ends are closed ranges one encoding inside.
        let lo = encode_f64(2.0);
        let hi = encode_f64(4.0);
        let cases = [
            ((lo, hi), [false, true, true, true, false]),
            ((lo + 1, hi), [false, false, true, true, false]),
            ((lo, hi - 1), [false, true, true, false, false]),
            ((lo + 1, hi - 1), [false, false, true, false, false]),
            ((0, hi), [true, true, true, true, false]),
            ((lo + 1, u64::MAX), [false, false, true, true, true]),
        ];
        for ((a, b), expected) in cases {
            let filter = TupleFilter::new(
                shape(),
                [BranchMatch {
                    slots: vec![
                        SlotMatch::points([1]),
                        SlotMatch::ANY,
                        SlotMatch::ranges([(a, b)]),
                    ]
                    .into_boxed_slice(),
                }],
            )
            .unwrap();
            for (v, expected) in [1.0, 2.0, 3.0, 4.0, 5.0].into_iter().zip(expected) {
                assert_eq!(filter.contains(key(1, 7, v)), expected, "{v} in [{a}, {b}]");
                assert!(!filter.contains(key(2, 7, v)));
            }
        }
    }

    #[test]
    fn a_filter_checks_every_slot() {
        let filter = TupleFilter::new(
            shape(),
            [
                BranchMatch {
                    slots: vec![
                        SlotMatch::ANY,
                        SlotMatch::points([2, 3]),
                        SlotMatch::ranges([(encode_f64(1.0), encode_f64(5.0) - 1)]),
                    ]
                    .into_boxed_slice(),
                },
                BranchMatch {
                    slots: vec![SlotMatch::points([7]), SlotMatch::ANY, SlotMatch::ANY]
                        .into_boxed_slice(),
                },
            ],
        )
        .unwrap();
        assert!(filter.contains(key(1, 2, 1.0)));
        assert!(!filter.contains(key(1, 2, 5.0)));
        assert!(!filter.contains(key(1, 4, 2.0)));
        assert!(filter.contains(key(7, 4, -100.0)));
    }

    #[test]
    fn a_filter_follows_the_shape_of_the_key() {
        // A NUMERIC slot first, then a TAG one.
        let shape = KeyShape::new(&[SlotKind::Numeric, SlotKind::Tag]).unwrap();
        let k = |v: f64, t: u32| TupleKey::new(&[Slot::Numeric(v), Slot::Tag(t)]).unwrap();
        assert_eq!(k(1.0, 1).shape(), shape);
        let filter = TupleFilter::new(
            shape,
            [BranchMatch {
                slots: vec![
                    SlotMatch::ranges([(encode_f64(-1.0), encode_f64(1.0))]),
                    SlotMatch::points([4]),
                ]
                .into_boxed_slice(),
            }],
        )
        .unwrap();
        assert!(filter.contains(k(-0.5, 4)));
        assert!(filter.contains(k(1.0, 4)));
        assert!(!filter.contains(k(1.5, 4)));
        assert!(!filter.contains(k(0.0, 5)));
    }

    #[test]
    fn a_branch_must_have_one_condition_per_slot() {
        let branch = |n: usize| BranchMatch {
            slots: vec![SlotMatch::ANY; n].into_boxed_slice(),
        };
        // `shape()` has three slots.
        for n in [0, 2, 4] {
            assert_eq!(
                TupleFilter::new(shape(), [branch(3), branch(n)]),
                Err(KeyError::Mismatch),
                "{n} slots"
            );
        }
        assert!(TupleFilter::new(shape(), [branch(3)]).is_ok());
        assert!(TupleFilter::new(shape(), []).is_ok());
    }

    #[test]
    fn slot_ranges_merge() {
        let m = SlotMatch::points([3, 1, 2, 9]);
        assert_eq!(m, SlotMatch(Some(vec![(1, 3), (9, 9)].into_boxed_slice())));
        assert!(m.holds(2) && !m.holds(4) && m.holds(9));
        assert!(SlotMatch::points([]).is_empty());
    }
}
