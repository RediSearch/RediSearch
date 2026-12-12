/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C bindings for bounded-byte [`phonetic_manager`] expansion.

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

use phonetic_manager::{expand_both, expand_primary};
use std::{
    ffi::{CStr, c_char},
    ptr, slice,
};

/// C export of [`phonetic_manager::PHONETIC_PREFIX`].
#[cheadergen::config(export)]
pub const PHONETIC_PREFIX: u8 = phonetic_manager::PHONETIC_PREFIX;

#[track_caller]
fn debug_assert_valid_input(term: *const c_char, len: usize) {
    debug_assert!(!term.is_null(), "term must be non-null");
    debug_assert!(len <= isize::MAX as usize, "len must not exceed isize::MAX");
}

/// Writes the primary and secondary phonetic codes of the `len` bytes at `term`, as
/// [`phonetic_manager::expand_both`] returns them, into the non-null output slots.
///
/// A slot receives null when `term` has no such code. Otherwise it receives an independently
/// owned, NUL-terminated copy of the code, which the caller must free exactly once with
/// `rm_free`.
///
/// # Safety
/// 1. `term` must be non-null and [valid] for reading `len` initialized bytes, with
///    `len <= isize::MAX`, for the duration of this call.
/// 2. Either output slot may be null to omit its code; otherwise it must be aligned and [valid]
///    for writing one pointer, disjoint from the other slot and `term`, and exclusively
///    accessible during this call.
/// 3. The Redis allocator must be initialized.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn PhoneticManager_ExpandPhonetics(
    term: *const c_char,
    len: usize,
    primary: *mut *mut c_char,
    secondary: *mut *mut c_char,
) {
    debug_assert_valid_input(term, len);
    // SAFETY: 1, 2. The bounded input is readable and disjoint from the output slots.
    let input = unsafe { slice::from_raw_parts(term.cast::<u8>(), len) };
    if secondary.is_null() {
        // SAFETY: 1. By this function's 2, the primary slot is null or valid and exclusive.
        unsafe { write_code(primary, expand_primary(input)) };
    } else {
        // The backend has no secondary-only request, so a null primary slot still computes it.
        let codes = expand_both(input);
        for (slot, code) in [(primary, codes.primary), (secondary, codes.secondary)] {
            // SAFETY: 1. By this function's 2, each slot is null or valid and exclusive.
            unsafe { write_code(slot, code) };
        }
    }
}

/// Transfers `code` to C through `slot`, writing null when there is no code, or drops it when
/// `slot` is null.
///
/// # Safety
/// 1. `slot` is null, or aligned, [valid] for writing one pointer and exclusively accessible.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe fn write_code(slot: *mut *mut c_char, code: Option<Box<CStr>>) {
    if slot.is_null() {
        return;
    }
    // Byte-aligned CString allocations go straight through the Redis global allocator
    // (no over-alignment header), so rm_free can release the transferred base pointer.
    let code = code.map_or(ptr::null_mut(), |code| code.into_c_string().into_raw());
    // SAFETY: 1. The slot is non-null, so it is valid for this write.
    unsafe { slot.write(code) };
}
