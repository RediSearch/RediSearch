/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Lend complete text windows to a synchronous C collector under its spec read lock.

use std::{ffi::c_void, ptr::NonNull};

use ffi::QueryIterator;
use rqe_core::DocId;
use rqe_iterators::{
    BatchEnd, BatchReader, RQEIteratorError,
    score_bound::{Bm25Filter, MinCompetitiveScore},
    text_batch::{MAX_TERMS, TextBatch, TextDrain},
};

/// Number of possible document IDs in each mask and frequency array.
#[cheadergen::config(export)]
pub const TEXT_BATCH_IDS: usize = inverted_index::WINDOW_SIZE;

/// One query branch, including a separate slot for each repeated term.
#[repr(C)]
#[derive(Clone, Copy, Default)]
#[cheadergen::config(export)]
pub struct TextBatchTerm {
    /// Membership bits in the same order as [`TextBatchView::mask`].
    pub mask: *const u64,
    /// Frequency at each set bit, possibly zero. Other entries can be stale.
    pub freq: *const u32,
    /// Inverse document frequency stored on the evaluated term.
    pub bm25_idf: f64,
}

/// Active branches in scalar addition order until one or more branches retire.
#[repr(C)]
#[derive(Clone, Copy, Default)]
#[cheadergen::config(export)]
pub struct TextBatchOrder {
    /// Last document ID covered by this order, inclusive.
    pub through: DocId,
    /// Indices into [`TextBatchView::terms`]. Include only terms whose mask contains the ID.
    pub slots: *const u8,
    /// Number of entries in [`Self::slots`].
    pub len: usize,
}

/// A complete window. All pointers are read-only and expire when the visitor returns.
#[repr(C)]
#[cheadergen::config(export)]
pub struct TextBatchView {
    /// One-based ID at bit zero of the first mask word.
    pub start: DocId,
    /// Union of the term masks, [`TEXT_BATCH_IDS`] bits in low-to-high order within each word.
    pub mask: *const u64,
    /// Bits worth scoring in the same layout as [`Self::mask`]. Intersect with visible
    /// matches only after counting them. Without a usable floor every bit is set.
    pub competitive: *const u64,
    /// Contributions in stable branch order across every window.
    pub terms: *const TextBatchTerm,
    /// Number of entries in [`Self::terms`].
    pub num_terms: usize,
    /// Use the first order whose [`TextBatchOrder::through`] covers the candidate.
    pub orders: *const TextBatchOrder,
    /// Number of entries in [`Self::orders`].
    pub num_orders: usize,
}

/// Only [`Self::Declined`] allows ordinary iteration to begin.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cheadergen::config(export, prefix_with_name)]
pub enum TextBatchStatus {
    /// The tree or scoring inputs were ineligible. No read or callback ran.
    Declined,
    /// All complete windows were delivered.
    Eof,
    /// A request limit or the visitor stopped the drain.
    Stopped,
    /// Decoding failed. Discard the unfinished window and report a query error.
    IoError,
}

/// Drain an evaluated text union without advancing its scalar cursor.
/// A true `should_stop` or false `visit` ends the drain, even on the last window.
/// Wrappers that change read semantics must clear `ProjectBatch` before binding.
///
/// Pass the BM25STD scorer's binary32 `k1 + 1` as `saturation`. The first window
/// keeps every match. Each visit receives a fresh zero in `next_floor`. Only a
/// full heap may write its minimum score there for the following window.
///
/// # Safety
///
/// 1. `root` and all C descendants are non-null pointers to [valid], aligned, initialized
///    [`QueryIterator`] headers. Each projection hook is null or the original hook for that wrapper.
///    Pass the original pointers with provenance over each entire allocation, never
///    pointers derived from references to just the headers. See [`TextDrain::bind_raw`].
/// 2. The caller holds the original spec read lock continuously from iterator
///    construction until this call returns, including during both callbacks.
/// 3. The entire tree, its callbacks and the postings and context data borrowed from
///    each leaf stay [valid], shared and unchanged until return. No iterator reads,
///    suspension or destruction may intervene, including from a callback.
/// 4. Both callbacks are non-null, [ABI-compatible] and callable synchronously with
///    `ctx` throughout. The context is [valid] for each callback's accesses, disjoint
///    from the borrowed data for writes. Neither callback may reenter the drain,
///    unwind, mutate a view or retain any borrowed pointers after it returns.
///    Only `visit` may access `next_floor`, exclusively during that call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
/// [ABI-compatible]: https://doc.rust-lang.org/std/primitive.fn.html#abi-compatibility
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryIterator_DrainText(
    root: *const QueryIterator,
    saturation: f32,
    ctx: *mut c_void,
    should_stop: unsafe extern "C" fn(ctx: *mut c_void) -> bool,
    visit: unsafe extern "C" fn(
        ctx: *mut c_void,
        window: *const TextBatchView,
        next_floor: *mut f64,
    ) -> bool,
) -> TextBatchStatus {
    let root = NonNull::new(root.cast_mut()).expect("the collector has a root iterator");
    let mut poll = || {
        // SAFETY: Calls are serial and pass the original context without borrowing it (4).
        unsafe { should_stop(ctx) }
    };
    // SAFETY: 1. The original root and child pointers cover their full wrappers
    // and each projection hook belongs to its wrapper (1).
    // 2. The borrow of this local poll ends before returning to the lock owner.
    // Both callbacks preserve the pinned tree and borrowed leaf data (2–4).
    let Some(mut drain) = (unsafe { TextDrain::bind_raw(root, &mut poll) }) else {
        return TextBatchStatus::Declined;
    };
    let Some(mut filter) = Bm25Filter::new(drain.bm25_idfs(), saturation) else {
        return TextBatchStatus::Declined;
    };

    let mut floor = 0.0;
    let mut batch = TextBatch::default();
    let mut terms = [TextBatchTerm::default(); MAX_TERMS];
    // Every change of order retires at least one term.
    let mut orders = [TextBatchOrder::default(); MAX_TERMS];
    loop {
        let end = drain.read_batch(&mut batch);
        // EOF may accompany the last complete window.
        if let Some(window) = batch.window() {
            let terms = &mut terms[..window.terms().len()];
            for (slot, term) in terms.iter_mut().zip(window.terms()) {
                *slot = TextBatchTerm {
                    mask: term.mask.as_ptr(),
                    freq: term.freq.as_ptr(),
                    bm25_idf: term.bm25_idf,
                };
            }
            let orders = &mut orders[..window.orders().len()];
            for (span, order) in orders.iter_mut().zip(window.orders()) {
                *span = TextBatchOrder {
                    through: order.through,
                    slots: order.slots().as_ptr(),
                    len: order.slots().len(),
                };
            }
            let competitive = filter.competitive(window.terms(), MinCompetitiveScore::new(floor));
            let view = TextBatchView {
                start: window.start(),
                mask: window.mask().as_ptr(),
                competitive: competitive.as_ptr(),
                terms: terms.as_ptr(),
                num_terms: terms.len(),
                orders: orders.as_ptr(),
                num_orders: orders.len(),
            };
            let mut next_floor = 0.0;
            // SAFETY: The descriptors, window and competitive mask outlive the visit.
            // Only this callback can access the fresh floor, no poll overlaps it and
            // the visitor retains no pointers (4).
            if !unsafe { visit(ctx, &view, &raw mut next_floor) } {
                return TextBatchStatus::Stopped;
            }
            floor = next_floor;
        }
        match end {
            BatchEnd::More => {}
            BatchEnd::Eof => return TextBatchStatus::Eof,
            BatchEnd::Failed(RQEIteratorError::Stopped) => return TextBatchStatus::Stopped,
            BatchEnd::Failed(RQEIteratorError::IoError(_)) => return TextBatchStatus::IoError,
        }
    }
}
