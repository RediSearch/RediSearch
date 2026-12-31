/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! One page: the rows of up to [PAGE_IDS] consecutive IDs and their live mask.

use crate::{PAGE_IDS, PAGE_WORDS};
#[cfg(doc)]
use crate::{Store, page_number};

/// One bit per offset in a page.
#[derive(Clone, Copy, Default)]
struct Mask([u64; PAGE_WORDS]);

impl Mask {
    /// The word and the bit of an offset.
    const fn bit(offset: u8) -> (usize, u64) {
        ((offset / 64) as usize, 1 << (offset % 64))
    }

    /// Whether the offset is in the mask.
    #[inline]
    fn contains(&self, offset: u8) -> bool {
        let (word, bit) = Self::bit(offset);
        self.0.get(word).expect("an offset's word is in the mask") & bit != 0
    }

    /// Add the offset to the mask.
    fn set(&mut self, offset: u8) {
        let (word, bit) = Self::bit(offset);
        *self
            .0
            .get_mut(word)
            .expect("an offset's word is in the mask") |= bit;
    }

    /// Remove the offset from the mask.
    fn clear(&mut self, offset: u8) {
        let (word, bit) = Self::bit(offset);
        *self
            .0
            .get_mut(word)
            .expect("an offset's word is in the mask") &= !bit;
    }

    /// How many offsets in the mask are below `offset`.
    fn rank(&self, offset: u8) -> usize {
        let (word, bit) = Self::bit(offset);
        let (below, rest) = self.0.split_at(word);
        let previous = below.iter().map(|w| w.count_ones()).sum::<u32>();
        let current = rest.first().expect("an offset's word is in the mask") & (bit - 1);
        (previous + current.count_ones()) as usize
    }

    /// The offsets in the mask, in ascending order.
    fn offsets(self) -> impl Iterator<Item = u8> {
        self.0.into_iter().enumerate().flat_map(|(i, mut word)| {
            std::iter::from_fn(move || {
                if word == 0 {
                    return None;
                }
                let offset = i as u8 * 64 + word.trailing_zeros() as u8;
                word &= word - 1;
                Some(offset)
            })
        })
    }
}

/// Where a page keeps the row of a live offset.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Addressing {
    /// One row for every offset, live or not: a live offset's row is at the
    /// offset itself.
    Direct,
    /// One row for every live offset, in offset order: a live offset's row is
    /// at its rank in the live mask.
    Packed,
}

/// The capacity, in rows, of a packed page holding `n` rows: `n` rounded up
/// to one of four classes per doubling, so a page reallocates rarely and wastes
/// at most a quarter of its rows.
const fn capacity(n: usize) -> usize {
    if n <= 4 {
        return n;
    }
    let step = n.next_power_of_two() / 8;
    n.div_ceil(step) * step
}

/// The rows of up to [PAGE_IDS] consecutive IDs, with the mask of the live ones.
///
/// This struct is the page's descriptor and sits by value in its leaf: on
/// 64-bit targets it is 64 bytes, one cache line. The rows are its only
/// allocation.
///
/// A packed page holds only its live rows, so it never keeps a stale row. A
/// direct page holds a row for every offset and leaves a dead offset's row at
/// its default value.
///
/// [Store::page] lends a page for repeated lookups with [Self::row].
pub struct Page<T> {
    /// The rows, as [Self::addressing] lays them out.
    rows: Vec<T>,
    /// The offsets that hold a row.
    live: Mask,
    /// Number of live offsets.
    count: u16,
    /// Where the row of a live offset is.
    addressing: Addressing,
}

impl<T: Default> Page<T> {
    /// An empty packed page, which allocates nothing.
    pub(crate) const fn new() -> Self {
        Self {
            rows: Vec::new(),
            live: Mask([0; PAGE_WORDS]),
            count: 0,
            addressing: Addressing::Packed,
        }
    }

    /// The index in [Self::rows] of a live offset.
    fn slot(&self, offset: u8) -> usize {
        match self.addressing {
            Addressing::Direct => usize::from(offset),
            Addressing::Packed => self.live.rank(offset),
        }
    }

    /// Whether the offset holds a row.
    #[inline]
    pub(crate) fn contains(&self, offset: u8) -> bool {
        self.live.contains(offset)
    }

    /// Copy the live offsets in ID order. The low bit of the first word
    /// represents the first ID in the page, even when the rows are packed.
    #[inline]
    pub const fn live_mask(&self) -> [u64; PAGE_WORDS] {
        self.live.0
    }

    /// The row of a live offset.
    ///
    /// A direct read is inline; a packed page's rank is an out-of-line call,
    /// so that a caller inlining this keeps the direct read small.
    #[inline]
    pub(crate) fn get(&self, offset: u8) -> Option<&T> {
        // A full page has no holes, so its rows are at their offsets under
        // either addressing.
        if self.len() == PAGE_IDS {
            return self.rows.get(usize::from(offset));
        }
        if !self.contains(offset) {
            return None;
        }
        match self.addressing {
            Addressing::Direct => self.rows.get(usize::from(offset)),
            Addressing::Packed => self.get_packed(offset),
        }
    }

    /// The row of `id`, if it has one. `id` is an ID this page covers, one
    /// with the same [page_number]; for an ID of another page this reads the
    /// row at the same offset in this page.
    #[inline]
    pub fn row(&self, id: u64) -> Option<&T> {
        // The offset is the low byte of `id - 1`. ID 0 is in no page.
        self.get(id.wrapping_sub(1) as u8)
    }

    /// The row of `id` when this page is full, where every offset has its row
    /// at its own index. `None` means only that the page is not full, so the
    /// caller falls back to [Self::row], not that `id` has no row.
    ///
    /// This is the smallest inlinable read, for callers whose inlining budget
    /// is tight: no liveness test and no out-of-line call.
    #[inline]
    pub fn full_row(&self, id: u64) -> Option<&T> {
        if self.len() == PAGE_IDS {
            self.rows.get(usize::from(id.wrapping_sub(1) as u8))
        } else {
            None
        }
    }

    /// [Self::get] of a live offset on a packed page that is not full.
    ///
    /// Out of line to keep the inlined direct read small, but not cold:
    /// packed pages are common, as every index's tail page and most pages
    /// after churn, so their reads must not be laid out or predicted as
    /// unlikely.
    #[inline(never)]
    fn get_packed(&self, offset: u8) -> Option<&T> {
        self.rows.get(self.live.rank(offset))
    }

    /// The row of a live offset, for an exclusive update.
    pub(crate) fn get_mut(&mut self, offset: u8) -> Option<&mut T> {
        if !self.contains(offset) {
            return None;
        }
        let slot = self.slot(offset);
        self.rows.get_mut(slot)
    }

    /// Apply `f` to every live row.
    pub(crate) fn visit(&mut self, f: &mut impl FnMut(&mut T)) {
        for offset in self.live.offsets() {
            f(self.get_mut(offset).expect("a live offset has a row"));
        }
    }

    /// Number of live rows.
    pub(crate) const fn len(&self) -> usize {
        self.count as usize
    }

    /// Whether the page has no live rows.
    pub(crate) const fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Allocated rows.
    pub(crate) const fn capacity(&self) -> usize {
        self.rows.capacity()
    }

    /// Start of the rows' allocation.
    pub(crate) const fn rows_ptr(&self) -> *const T {
        self.rows.as_ptr()
    }

    /// Whether the page is [Addressing::Direct].
    pub(crate) fn direct(&self) -> bool {
        self.addressing == Addressing::Direct
    }

    /// Allocated row bytes.
    pub(crate) const fn payload_bytes(&self) -> usize {
        size_of::<T>() * self.capacity()
    }

    /// Reallocate a packed page's rows to `target` rows.
    fn shrink(&mut self, target: usize) {
        debug_assert!(!self.direct() && target >= self.len());
        self.rows.shrink_to(target);
    }

    /// Turn a direct page into a packed one of `target` rows, keeping only the
    /// live rows.
    fn pack(&mut self, target: usize) {
        debug_assert!(self.direct());
        let old = std::mem::take(&mut self.rows);
        let mut rows = Vec::with_capacity(target);
        for (offset, row) in (0..=u8::MAX).zip(old) {
            if self.live.contains(offset) {
                rows.push(row);
            }
        }
        debug_assert_eq!(rows.len(), self.len());
        self.rows = rows;
        self.addressing = Addressing::Packed;
    }

    /// Turn a packed page into a direct one, with a row for every offset.
    ///
    /// A page whose allocation already has room for [PAGE_IDS] rows, which a
    /// packed page of more than 224 rows always has, is spread out in place:
    /// the allocation is the same one, so sealing it costs no allocation.
    fn spread(&mut self) {
        debug_assert!(!self.direct());
        if self.capacity() < PAGE_IDS {
            let mut direct = Vec::with_capacity(PAGE_IDS);
            direct.resize_with(PAGE_IDS, T::default);
            let rows = std::mem::take(&mut self.rows);
            for (offset, row) in self.live.offsets().zip(rows) {
                *direct
                    .get_mut(usize::from(offset))
                    .expect("a direct page has a row per offset") = row;
            }
            self.rows = direct;
        } else {
            self.rows.resize_with(PAGE_IDS, T::default);
            // Move the live rows to their offsets from the last one down. A
            // row only moves to a higher index, to a slot that holds a filler
            // or a row that has already moved, so no live row is overwritten.
            let mut rank = self.len();
            for offset in (0..=u8::MAX).rev() {
                if self.live.contains(offset) {
                    rank -= 1;
                    self.rows.swap(rank, usize::from(offset));
                }
            }
        }
        self.addressing = Addressing::Direct;
    }

    /// Settle a page that no longer receives appends, because an ID in a later
    /// page arrived: it becomes direct if its live rows need the full width,
    /// and otherwise gives back the capacity its class does not need.
    pub(crate) fn seal(&mut self) {
        if self.direct() {
            return;
        }
        let target = capacity(self.len());
        if target == PAGE_IDS {
            self.spread();
        } else if target < self.capacity() {
            self.shrink(target);
        }
    }

    /// Add the row of a dead offset. Return false, and change nothing, if the
    /// offset is live.
    pub(crate) fn insert(&mut self, offset: u8, value: T) -> bool {
        if self.live.contains(offset) {
            return false;
        }
        if self.direct() {
            *self
                .rows
                .get_mut(usize::from(offset))
                .expect("a direct page has a row per offset") = value;
        } else {
            let slot = self.live.rank(offset);
            if self.rows.len() == self.rows.capacity() {
                let additional = capacity(self.rows.len() + 1) - self.rows.len();
                self.rows.reserve_exact(additional);
            }
            self.rows.insert(slot, value);
        }
        self.live.set(offset);
        self.count += 1;
        true
    }

    /// Remove and return the row of a live offset. `tail` says whether the page
    /// still receives appends.
    ///
    /// A packed page closes the gap at once and shrinks at class boundaries. A
    /// direct page becomes packed once its live rows fit a smaller class.
    pub(crate) fn remove(&mut self, offset: u8, tail: bool) -> Option<T> {
        if !self.contains(offset) {
            return None;
        }
        let slot = self.slot(offset);
        self.live.clear(offset);
        self.count -= 1;
        if self.direct() {
            let row = std::mem::take(
                self.rows
                    .get_mut(slot)
                    .expect("a direct page has a row per offset"),
            );
            let target = capacity(self.len());
            if !self.is_empty() && target < PAGE_IDS {
                self.pack(target);
            }
            return Some(row);
        }
        let row = self.rows.remove(slot);
        if self.is_empty() {
            return Some(row);
        }
        // The tail grows again, so it keeps room for appends and does not
        // bounce between two classes when deletes and appends alternate.
        let target = if tail {
            if self.len() * 4 > self.capacity() {
                return Some(row);
            }
            capacity(self.len() * 2)
        } else {
            capacity(self.len())
        };
        if target < self.capacity() {
            self.shrink(target);
        }
        Some(row)
    }
}
