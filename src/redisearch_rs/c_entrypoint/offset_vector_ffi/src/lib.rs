/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C callback interface for iterating the offsets of a search result.

#![warn(
    clippy::unwrap_used,
    clippy::dbg_macro,
    clippy::todo,
    clippy::unimplemented,
    clippy::print_stdout,
    clippy::panic,
    clippy::unnecessary_safety_comment,
    clippy::ptr_as_ptr,
    clippy::borrow_as_ptr,
    clippy::ref_as_ptr,
    clippy::indexing_slicing
)]

use std::{ffi::c_void, ptr};

use index_result::{OffsetIterator, RSIndexResult};
use query_term::RSQueryTerm;

/// Sentinel returned by the C callback when no more offsets remain.
#[cheadergen::config(export)]
pub const RS_OFFSETVECTOR_EOF: u32 = u32::MAX;

/// A borrowed offset stream with an owned callback context.
#[repr(C)]
#[expect(non_snake_case, reason = "field names are part of the C interface")]
pub struct RSOffsetIterator {
    /// Context to pass to the callbacks. Release it exactly once via [`Self::Free`].
    pub ctx: *mut c_void,
    /// Read the next offset or return [`RS_OFFSETVECTOR_EOF`]. The term output may be NULL.
    pub Next: unsafe extern "C" fn(ctx: *mut c_void, term: *mut *const RSQueryTerm) -> u32,
    /// Release the context without taking ownership of the result or its terms.
    pub Free: unsafe extern "C" fn(ctx: *mut c_void),
}

/// Start iterating the offsets of a result.
///
/// # Safety
/// 1. `r` must be non-null, aligned, and [valid] for shared access until the
///    iterator is freed. Its children, offset buffers and query terms must remain
///    live and must not be mutated for that duration either.
/// 2. Pass the original context to each callback. Serialize all callback calls,
///    release the context exactly once with the free callback, and never use it afterward.
/// 3. A non-null output passed to the next callback must be aligned, [valid] for a
///    pointer write, and must not alias the input data or context. The caller does
///    not acquire ownership of the returned term.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSIndexResult_IterateOffsets(r: *const RSIndexResult) -> RSOffsetIterator {
    // SAFETY: 1. The caller keeps the result and all borrowed data live and immutable until Free.
    let result = unsafe { r.as_ref() }.expect("the result pointer must not be NULL");
    RSOffsetIterator {
        ctx: Box::into_raw(Box::new(OffsetIterator::new(result))).cast(),
        Next: next,
        Free: free,
    }
}

/// Read one match, leaving the optional output untouched at EOF.
///
/// # Safety
/// 1. Follow the callback context and result contract of [`RSIndexResult_IterateOffsets`].
/// 2. Follow its term output contract.
unsafe extern "C" fn next(ctx: *mut c_void, term: *mut *const RSQueryTerm) -> u32 {
    // SAFETY: 1. The original context points to a live, exclusively accessed Box allocation.
    let iter = unsafe { ctx.cast::<OffsetIterator<'_>>().as_mut() }
        .expect("the context pointer must not be NULL");
    let Some(matched) = iter.next() else {
        return RS_OFFSETVECTOR_EOF;
    };
    if !term.is_null() {
        // SAFETY: 2. The output is writable and disjoint, and need not be initialized.
        unsafe { term.write(matched.term.map_or(ptr::null(), ptr::from_ref)) };
    }
    matched.position
}

/// Drop the owned iterator without dropping its borrowed result.
///
/// # Safety
/// 1. Follow the callback context and result contract of [`RSIndexResult_IterateOffsets`].
unsafe extern "C" fn free(ctx: *mut c_void) {
    assert!(!ctx.is_null(), "the context pointer must not be NULL");
    // SAFETY: 1. This is the original Box allocation and its only release.
    drop(unsafe { Box::from_raw(ctx.cast::<OffsetIterator<'_>>()) });
}
