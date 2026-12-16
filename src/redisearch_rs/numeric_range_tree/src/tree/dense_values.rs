/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::sync::{
    Arc, RwLock, RwLockReadGuard,
    atomic::{AtomicUsize, Ordering},
};

use rqe_core::DocId;

use super::NumericRangeTree;

// Bound retained payloads across all trees, including snapshots parked in cursors.
// Reject unbounded directories even for fields with only a handful of values.
const MAX_BYTES: usize = 32 << 20;
/// Limit both directory growth and linear scans across deleted IDs.
pub const MAX_DENSE_DOC_ID: usize = 8_000_000;
static RESERVED: AtomicUsize = AtomicUsize::new(0);

fn reserve(bytes: usize) -> bool {
    RESERVED
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            n.checked_add(bytes).filter(|&total| total <= MAX_BYTES)
        })
        .is_ok()
}

#[derive(Debug)]
struct Chunk {
    values: Box<[f64]>,
    live: usize,
}

/// Fixed-width pages indexed by document ID. A missing page or NaN slot never matches.
#[derive(Debug)]
pub struct DenseValues {
    chunks: Vec<Option<Chunk>>,
    shift: u32,
    mask: usize,
    allocated: usize,
    has_empty: bool,
}

impl DenseValues {
    fn new(width: usize) -> Option<Self> {
        if !(64..=4096).contains(&width) || !width.is_power_of_two() {
            return None;
        }
        Some(Self {
            chunks: Vec::new(),
            shift: width.trailing_zeros(),
            mask: width - 1,
            allocated: 0,
            has_empty: false,
        })
    }

    /// Returns NaN for missing and retired slots, including an absent tail.
    #[inline]
    pub fn get(&self, id: usize) -> f64 {
        self.chunks
            .get(id >> self.shift)
            .and_then(Option::as_ref)
            .map_or(f64::NAN, |chunk| chunk.values[id & self.mask])
    }

    const fn bytes(&self) -> usize {
        self.chunks.capacity() * size_of::<Option<Chunk>>()
            + self.allocated * (self.mask + 1) * size_of::<f64>()
    }

    fn insert(&mut self, id: usize, value: f64, can_grow: &mut impl FnMut() -> bool) -> Option<()> {
        if id == 0 || id > MAX_DENSE_DOC_ID || value.is_nan() {
            return None;
        }
        let page = id >> self.shift;
        if page >= self.chunks.len() {
            let old = self.chunks.capacity();
            if page >= old {
                let target = (page + 1).max(4).max(old * 2);
                if !can_grow() || !reserve((target - old) * size_of::<Option<Chunk>>()) {
                    return None;
                }
                self.chunks.reserve_exact(target - self.chunks.len());
                // Account for any extra capacity returned by the allocator.
                let extra = (self.chunks.capacity() - target) * size_of::<Option<Chunk>>();
                RESERVED.fetch_add(extra, Ordering::Relaxed);
            }
            self.chunks.resize_with(page + 1, || None);
        }
        let cell = &mut self.chunks[page];
        if cell.is_none() {
            let width = self.mask + 1;
            if !can_grow() || !reserve(width * size_of::<f64>()) {
                return None;
            }
            *cell = Some(Chunk {
                values: vec![f64::NAN; width].into_boxed_slice(),
                live: 0,
            });
            self.allocated += 1;
            // A page or directory expansion can itself cross the memory limit.
            if !can_grow() {
                return None;
            }
        }
        let chunk = cell.as_mut()?;
        let slot = &mut chunk.values[id & self.mask];
        if !slot.is_nan() {
            return None;
        }
        *slot = value;
        chunk.live += 1;
        Some(())
    }

    fn retire(&mut self, id: usize) {
        if let Some(Some(chunk)) = self.chunks.get_mut(id >> self.shift) {
            let value = &mut chunk.values[id & self.mask];
            if !value.is_nan() {
                *value = f64::NAN;
                chunk.live -= 1;
                self.has_empty |= chunk.live == 0;
            }
        }
    }

    fn reclaim(&mut self) {
        if !self.has_empty {
            return;
        }
        let before = self.allocated;
        for slot in &mut self.chunks {
            if slot.as_ref().is_some_and(|c| c.live == 0) {
                *slot = None;
                self.allocated -= 1;
            }
        }
        RESERVED.fetch_sub(
            (before - self.allocated) * (self.mask + 1) * size_of::<f64>(),
            Ordering::Relaxed,
        );
        self.has_empty = false;
    }
}

impl Drop for DenseValues {
    fn drop(&mut self) {
        RESERVED.fetch_sub(self.bytes(), Ordering::Relaxed);
    }
}

/// One shared column per indexed field. Cursors may retain the handle across
/// yields, but only live scans hold read guards. This lets writes and GC update
/// the same chunks while a cursor is parked.
#[derive(Debug)]
pub struct DenseColumn(RwLock<DenseValues>);

impl DenseColumn {
    /// Acquire one guard for the entire scan, never across a cursor yield.
    pub fn read(&self) -> RwLockReadGuard<'_, DenseValues> {
        self.0.read().expect("poisoned dense column")
    }

    fn update<T>(column: &mut Arc<Self>, f: impl FnOnce(&mut DenseValues) -> T) -> T {
        // Most writes have no parked readers. Avoid taking a lock in that case.
        if let Some(unique) = Arc::get_mut(column) {
            f(unique.0.get_mut().expect("poisoned dense column"))
        } else {
            f(&mut column.0.write().expect("poisoned dense column"))
        }
    }
}

impl NumericRangeTree {
    /// Reproduce the numeric posting's value, including this tree's compression mode.
    pub fn dense_stored_value(&self, value: f64) -> f64 {
        crate::NumericIndex::prepare_for(self.compress_floats, value)
            .stored_value()
            .get()
    }

    /// Charge a vector-owned block to the same budget as document-ordered columns.
    pub fn reserve_dense_block(bytes: usize) -> bool {
        reserve(bytes)
    }

    /// Return the charge for a previously reserved vector block.
    pub fn release_dense_block(bytes: usize) {
        RESERVED.fetch_sub(bytes, Ordering::Relaxed);
    }

    /// Create the column before the first posting. A column may never be started
    /// on a populated tree because that would silently omit existing records.
    pub fn new_dense(compress_floats: bool, width: usize) -> Self {
        let mut tree = Self::new(compress_floats);
        tree.dense =
            DenseValues::new(width).map(|values| Arc::new(DenseColumn(RwLock::new(values))));
        tree
    }

    /// Query planning only borrows an existing column. It never scans postings
    /// or allocates chunks.
    pub fn dense_values(&self) -> Option<Arc<DenseColumn>> {
        self.dense.as_ref().map(Arc::clone)
    }

    // Coverage is all or nothing. Once a write cannot be represented, the tree
    // uses postings until reindexed. Never restart from a partial suffix.
    pub(super) fn update_dense(&mut self, id: DocId, value: f64) {
        let Some(values) = self.dense.as_mut() else {
            return;
        };
        if self.has_multivalued_docs
            || id > MAX_DENSE_DOC_ID as u64
            || DenseColumn::update(values, |column| {
                column.insert(id as usize, value, &mut || {
                    // SAFETY: the helper reads only worker-safe memory estimates.
                    unsafe { ffi::RSConfig_DenseNumericKnnCanCache() }
                })
            })
            .is_none()
        {
            self.dense = None;
        }
    }

    /// Stop maintaining a document-ordered column after adding a FLAT index.
    /// A parked reader may retain the allocation until it releases its handle.
    pub fn disable_dense(&mut self) {
        self.dense = None;
    }

    /// Retire the old ID even when the KNN query optimization is disabled.
    pub fn invalidate_dense(&mut self, id: DocId) {
        if let Some(values) = &mut self.dense {
            DenseColumn::update(values, |column| column.retire(id as usize));
        }
    }

    /// Sweep empty chunks under the GC apply write lock.
    pub fn reclaim_dense(&mut self) {
        if let Some(values) = &mut self.dense {
            DenseColumn::update(values, DenseValues::reclaim);
        }
    }

    /// Directory and value blocks charged to this tree. VecSim owns FLAT columns.
    pub fn dense_bytes(&self) -> usize {
        self.dense_stats().map_or(0, |(_, _, bytes)| bytes)
    }

    /// Width, resident chunks and reserved bytes for NUMIDX_SUMMARY.
    pub fn dense_stats(&self) -> Option<(usize, usize, usize)> {
        let column = self.dense.as_ref()?.read();
        Some((column.mask + 1, column.allocated, column.bytes()))
    }
}
