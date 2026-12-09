/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C entrypoint for the embedded Chinese dictionary loader.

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

use std::ffi::c_int;

/// Load built-in records into a caller-owned Friso dictionary.
/// Return zero on success or one if the compiled data cannot be decoded.
///
/// # Safety
/// 1. `dictionary` must be non-null, aligned and [valid], returned by friso_dic_new,
///    initialized and exclusively accessible for this call. The caller retains
///    ownership and must keep it alive until return.
/// 2. The Redis allocator must be initialized and available during this call.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ChineseDictLoad(dictionary: ffi::friso_dic_t) -> c_int {
    // SAFETY: 1, 2. This function's caller supplies the live, exclusive dictionary
    // and initialized allocator; loading borrows it only until this call returns.
    c_int::from(unsafe { friso::load_builtin_into(dictionary) }.is_err())
}
