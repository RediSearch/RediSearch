/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! C bindings for [`stemmer::SnowballStemmer`].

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

use language_ffi::RSLanguage;
use std::{
    ffi::{c_char, c_int, c_void},
    ptr, slice,
};
use stemmer::SnowballStemmer;

/// C export of [`stemmer::STEM_PREFIX`].
#[cheadergen::config(export)]
pub const STEM_PREFIX: u8 = stemmer::STEM_PREFIX;

/// Available indexing stemmer implementations.
#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cheadergen::config(export)]
pub enum StemmerType {
    /// The vendored Snowball algorithms.
    SnowballStemmer,
}

/// A stemmer and its callbacks. Release it through its `Free` callback, never a C allocator.
#[repr(C)]
#[expect(non_snake_case)]
#[cheadergen::config(export)]
pub struct Stemmer {
    /// Exclusively owned backend and output storage.
    pub ctx: *mut c_void,
    /// Returned bytes remain readable until the next call or destruction.
    pub Stem: Option<
        unsafe extern "C" fn(*mut c_void, *const c_char, usize, *mut usize) -> *const c_char,
    >,
    /// Consumes this owner and its context exactly once.
    pub Free: Option<unsafe extern "C" fn(*mut Stemmer)>,
    /// Language used to construct the backend.
    pub language: RSLanguage,
    /// Backend implementation.
    pub r#type: StemmerType,
}

impl Stemmer {
    /// Borrow the backend, invalidating any previously returned stem bytes.
    ///
    /// # Safety
    /// 1. This owner was returned by [`NewStemmer`] and its context has not been freed
    ///    or modified outside the stemmer callbacks. Its backend is exclusively accessible.
    pub const unsafe fn native(&mut self) -> &mut SnowballStemmer {
        // SAFETY: 1. The constructor allocated this context with the backend's type.
        unsafe { self.ctx.cast::<SnowballStemmer>().as_mut() }.expect("non-null context")
    }
}

#[track_caller]
fn debug_assert_non_null<T>(pointer: *mut T) -> *mut T {
    debug_assert!(!pointer.is_null());
    pointer
}

/// Create a caller-owned stemmer, or return null when the language has no algorithm.
#[unsafe(no_mangle)]
pub extern "C" fn NewStemmer(r#type: StemmerType, language: RSLanguage) -> *mut Stemmer {
    let Some(snowball) = language.language().and_then(SnowballStemmer::new) else {
        return ptr::null_mut();
    };
    let ctx = Box::new(snowball);
    Box::into_raw(Box::new(Stemmer {
        ctx: Box::into_raw(ctx).cast(),
        Stem: Some(stem),
        Free: Some(free),
        language,
        r#type,
    }))
}

/// Return nonzero when the stemmer was created for the requested type and language, so it can
/// be reused; zero when the caller must free it and create another.
///
/// # Safety
/// 1. `stemmer` must point to a valid stemmer that `NewStemmer` returned and that has not been
///    freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ResetStemmer(
    stemmer: *const Stemmer,
    r#type: StemmerType,
    language: RSLanguage,
) -> c_int {
    // SAFETY: 1. The caller supplies a live stemmer.
    let owner = unsafe { stemmer.as_ref() }.expect("non-null stemmer");
    (owner.r#type == r#type && owner.language == language).into()
}

/// Writes the expansion length, without its NUL terminator, to `outlen` and returns the
/// expansion, or returns null without writing when there is no expansion or `word`
/// cannot be stemmed.
///
/// # Safety
/// 1. `ctx` must point to a [valid], exclusively accessible [`SnowballStemmer`] from
///    [`NewStemmer`].
/// 2. `word` must be non-null and [valid] for reading `len` initialized bytes.
/// 3. `outlen` must be [valid] for writing one aligned length, disjoint from `word` and `ctx`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
unsafe extern "C" fn stem(
    ctx: *mut c_void,
    word: *const c_char,
    len: usize,
    outlen: *mut usize,
) -> *const c_char {
    // SAFETY: 1. NewStemmer created this exclusively accessible context.
    let stemmer = unsafe { ctx.cast::<SnowballStemmer>().as_mut() }.expect("non-null context");
    let word = debug_assert_non_null(word.cast_mut());
    let outlen = debug_assert_non_null(outlen);
    // SAFETY: 2. The caller provides `len` initialized bytes at `word`.
    let word = unsafe { slice::from_raw_parts(word.cast::<u8>(), len) };
    let Ok(Some(expansion)) = stemmer.stem(word) else {
        return ptr::null();
    };
    // SAFETY: 3. The output is writable and aliases neither the expansion nor the input.
    unsafe { outlen.write(expansion.as_bytes().len()) };
    expansion.as_bytes_with_nul().as_ptr().cast()
}

/// # Safety
/// 1. `stemmer` must be a live owner from [`NewStemmer`], exclusively transferred to this call.
///    Neither the owner nor its returned bytes may be used afterwards.
unsafe extern "C" fn free(stemmer: *mut Stemmer) {
    // SAFETY: 1. NewStemmer allocated this owner with Box::into_raw; ownership is transferred once.
    let owner = unsafe { Box::from_raw(debug_assert_non_null(stemmer)) };
    // SAFETY: 1. The owner holds the unique context allocated with Box::into_raw.
    drop(unsafe { Box::from_raw(owner.ctx.cast::<SnowballStemmer>()) });
}
