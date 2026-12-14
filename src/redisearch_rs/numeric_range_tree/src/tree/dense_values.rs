/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use index_result::RSIndexResult;
use inverted_index::IndexReader;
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

impl NumericRangeTree {
    /// Build once, under the query's read lock. Stale postings may outlive a
    /// deletion until GC, so only copy IDs still present in the doc table.
    pub fn dense_values(
        &self,
        width: usize,
        mut exists: impl FnMut(DocId) -> bool,
        mut can_continue: impl FnMut() -> bool,
        mut can_cache: impl FnMut() -> bool,
    ) -> Option<Arc<DenseValues>> {
        if self.has_multivalued_docs || self.last_doc_id > MAX_DENSE_DOC_ID as u64 {
            return None;
        }
        let mut cache = self.dense.try_lock().ok()?;
        if let Some(values) = cache.as_ref() {
            return Some(Arc::clone(values));
        }
        if !can_cache() {
            return None;
        }
        let mut column = DenseValues::new(width)?;
        let mut record = RSIndexResult::build_numeric(0.0).build();
        for node in self.iter().filter(|node| node.is_leaf()) {
            let mut reader = node.range()?.reader();
            while reader.next_record(&mut record).ok()? {
                if !can_continue() {
                    return None;
                }
                if exists(record.doc_id) {
                    column.insert(record.doc_id as usize, record.as_numeric()?, &mut can_cache)?;
                }
            }
        }
        if !can_cache() {
            return None;
        }
        let values = Arc::new(column);
        *cache = Some(Arc::clone(&values));
        Some(values)
    }

    // A suspended cursor can own an old snapshot after releasing the spec lock.
    // In that case detach the cache. Never mutate the snapshot or clone all pages.
    pub(super) fn update_dense(&mut self, id: DocId, value: f64) {
        let Ok(cache) = self.dense.get_mut() else {
            return;
        };
        let Some(values) = cache.as_mut() else { return };
        if self.has_multivalued_docs
            || id > MAX_DENSE_DOC_ID as u64
            || Arc::get_mut(values)
                .and_then(|column| {
                    column.insert(id as usize, value, &mut || {
                        // SAFETY: worker-safe configuration and memory-pressure reads.
                        unsafe { ffi::RSConfig_DenseNumericKnnCanCache() }
                    })
                })
                .is_none()
        {
            *cache = None;
        }
    }

    /// Invalidate a replaced or deleted document before any new query can see it.
    pub fn invalidate_dense(&mut self, id: DocId) {
        let Ok(cache) = self.dense.get_mut() else {
            return;
        };
        if let Some(values) = cache {
            if let Some(column) = Arc::get_mut(values) {
                column.retire(id as usize);
            } else {
                *cache = None;
            }
        }
    }

    /// Called under the GC apply write lock. Retirements after the scan are
    /// already visible, and newly appended entries keep a tail chunk alive.
    pub fn reclaim_dense(&mut self) {
        if let Ok(Some(values)) = self.dense.get_mut()
            && let Some(column) = Arc::get_mut(values)
        {
            column.reclaim();
        }
    }

    /// Width, resident chunks and reserved bytes for NUMIDX_SUMMARY.
    pub fn dense_stats(&self) -> Option<(usize, usize, usize)> {
        let cache = self.dense.try_lock().ok()?;
        let column = cache.as_ref()?;
        Some((column.mask + 1, column.allocated, column.bytes()))
    }
}
