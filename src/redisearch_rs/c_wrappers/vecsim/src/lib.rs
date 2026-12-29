/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Safe wrappers around the `VecSim*` C API exposed by `src/vecsim`.
//!
//! The wrappers cover the surface needed by the top-K hybrid query source and
//! the lazy range iterator: single-shot top-K and range queries, batch
//! iteration, and the two adhoc-BF execution paths (RAM with tiered-index
//! shared locks, disk with a preprocessed `VecSimAdhocBfCtx`). Each owned
//! VecSim handle becomes a Rust struct that frees the handle in `Drop`, and
//! the lock ordering between a `VecSimQueryReply` and its iterator is encoded
//! in [`ReplyResults`].
//!
//! The non-owning [`IndexRef`] is the entry point; everything else is
//! produced from it.

mod batch;
mod index;
mod params;
mod reply;

pub use batch::BatchIterator;
pub use index::{AdhocBfCtx, IndexRef, QueryVector, SharedLockGuard};
pub use params::{QueryError, ReplyOrder};
pub use reply::{QueryReply, ReplyResults};

/// Bridge a synchronous label test to VecSim.
///
/// # Safety
/// 1. The context points to the uniquely borrowed closure of type F for the call.
/// 2. The closure must not unwind or reenter the index.
unsafe extern "C" fn invoke_label_predicate<F: FnMut(usize) -> bool>(
    context: *mut std::ffi::c_void,
    label: usize,
) -> bool {
    let ptr = context.cast::<F>();
    debug_assert!(!ptr.is_null(), "label predicate must be non-null");
    debug_assert!(ptr.is_aligned(), "label predicate must be aligned");
    // SAFETY: (1) pins this exact closure for the serial, non-reentrant call (2).
    let matches = unsafe { ptr.as_mut() }.expect("VecSim must return the borrowed predicate");
    matches(label)
}
