/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! FFI bridge for [`query_term::RSQueryTerm`].
//!
//! Provides the C-callable constructors ([`NewQueryTerm`],
//! [`NewQueryTermWithYieldTarget`]) and accessors, and
//! generates the `query_term_ffi.h` header via cheadergen.

use std::ffi::c_int;

use query_term::{RSQueryTerm, YieldTarget};

/// Allocate a new [`RSQueryTerm`] from an [`RSToken`](ffi::RSToken).
///
/// The term string is copied into a Rust-owned `NulTerminatedBytes` allocation.
/// Bytes are stored as-is without any UTF-8 conversion.
///
/// # Safety
///
/// - `tok` must point to a valid `RSToken` and cannot be NULL.
/// - `tok->str` may be NULL, in which case the resulting term will have a
///   NULL `str` field.
/// - If not NULL, `tok->str` must be a valid byte slice of `tok->len` bytes.
/// - The returned pointer is a [`Box`] allocation whose ownership must be
///   handed to a Rust consumer (e.g. an iterator), which drops it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewQueryTerm(tok: *const ffi::RSToken, id: c_int) -> *mut RSQueryTerm {
    // SAFETY: the caller upholds this function's contract, which is the one
    // `NewQueryTermWithYieldTarget` requires of `tok`.
    unsafe { NewQueryTermWithYieldTarget(tok, id, -1, 0) }
}

/// Like [`NewQueryTerm`], for the query term of a tag reader whose clause
/// loads the tag it matched (`$yield_value_as`): `yield_request_idx` and `yield_tag_term_value_idx`
/// are the [`YieldTarget`]'s fields of the same names, and a negative
/// `yield_request_idx` means none. See [`RSQueryTerm::yield_target`].
///
/// # Safety
///
/// As for [`NewQueryTerm`]. A term with a yield target must have a string:
/// `tok->str` must not be NULL when `yield_request_idx` is non-negative, and
/// `yield_tag_term_value_idx` must then be non-negative too.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NewQueryTermWithYieldTarget(
    tok: *const ffi::RSToken,
    id: c_int,
    yield_request_idx: c_int,
    yield_tag_term_value_idx: c_int,
) -> *mut RSQueryTerm {
    debug_assert!(!tok.is_null(), "tok cannot be NULL");

    // SAFETY: caller guarantees `tok` is a valid, non-null `RSToken`.
    let tok = unsafe { &*tok };
    let yield_target = u32::try_from(yield_request_idx)
        .ok()
        .map(|yield_request_idx| YieldTarget {
            yield_request_idx,
            tag_term_value_idx: u32::try_from(yield_tag_term_value_idx)
                .expect("a tag term value index is non-negative"),
        });

    let tok_str = tok.str_;
    let tok_len = tok.len;
    let tok_flags = tok.flags();

    if tok_str.is_null() {
        debug_assert!(
            yield_target.is_none(),
            "a term whose string is loaded must have one"
        );
        return Box::into_raw(RSQueryTerm::new_null_str(id, tok_flags));
    }

    // SAFETY: caller guarantees `tok_str` is valid for `tok_len` bytes.
    let slice = unsafe { std::slice::from_raw_parts(tok_str as *const u8, tok_len) };
    Box::into_raw(RSQueryTerm::new_bytes_with_yield_target(
        slice,
        id,
        tok_flags,
        yield_target,
    ))
}

/// Get the [`YieldTarget::tag_term_value_idx`] of a query term, or -1 when it has no
/// [yield target](RSQueryTerm::yield_target).
///
/// # Safety
///
/// `term` must be a valid, non-null pointer to an [`RSQueryTerm`] previously
/// allocated by [`NewQueryTerm`] or [`NewQueryTermWithYieldTarget`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryTerm_GetYieldTagTermValueIdx(term: *const RSQueryTerm) -> c_int {
    debug_assert!(!term.is_null(), "term cannot be NULL");
    // SAFETY: caller guarantees `term` is valid and non-null.
    let target = unsafe { (*term).yield_target() };
    target.map_or(-1, |target| {
        c_int::try_from(target.tag_term_value_idx).expect("a tag term value index fits a C `int`")
    })
}

/// Get the IDF (inverse document frequency) value from a query term.
///
/// # Safety
///
/// `term` must be a valid, non-null pointer to an [`RSQueryTerm`] previously
/// allocated by [`NewQueryTerm`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryTerm_GetIDF(term: *const RSQueryTerm) -> f64 {
    debug_assert!(!term.is_null(), "term cannot be NULL");
    // SAFETY: caller guarantees `term` is valid and non-null
    unsafe { (*term).idf() }
}

/// Get the BM25 IDF value from a query term.
///
/// # Safety
///
/// `term` must be a valid, non-null pointer to an [`RSQueryTerm`] previously
/// allocated by [`NewQueryTerm`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryTerm_GetBM25_IDF(term: *const RSQueryTerm) -> f64 {
    debug_assert!(!term.is_null(), "term cannot be NULL");
    // SAFETY: caller guarantees `term` is valid and non-null
    unsafe { (*term).bm25_idf() }
}

/// Set both IDF values (TF-IDF and BM25) on a query term.
///
/// This is a convenience function for setting both values at once.
///
/// # Safety
///
/// `term` must be a valid, non-null pointer to an [`RSQueryTerm`] previously
/// allocated by [`NewQueryTerm`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryTerm_SetIDFs(term: *mut RSQueryTerm, idf: f64, bm25_idf: f64) {
    debug_assert!(!term.is_null(), "term cannot be NULL");
    // SAFETY: caller guarantees `term` is valid and non-null
    unsafe { (*term).set_idf(idf) };
    // SAFETY: caller guarantees `term` is valid and non-null
    unsafe { (*term).set_bm25_idf(bm25_idf) };
}

/// Get the term ID.
///
/// Each term in the query gets an incremental ID assigned during parsing.
///
/// # Safety
///
/// `term` must be a valid, non-null pointer to an [`RSQueryTerm`] previously
/// allocated by [`NewQueryTerm`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryTerm_GetID(term: *const RSQueryTerm) -> c_int {
    debug_assert!(!term.is_null(), "term cannot be NULL");
    // SAFETY: caller guarantees `term` is valid and non-null
    unsafe { (*term).id() }
}

/// Get the term string length in bytes.
///
/// # Safety
///
/// `term` must be a valid, non-null pointer to an [`RSQueryTerm`] previously
/// allocated by [`NewQueryTerm`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryTerm_GetLen(term: *const RSQueryTerm) -> usize {
    debug_assert!(!term.is_null(), "term cannot be NULL");
    // SAFETY: caller guarantees `term` is valid and non-null
    unsafe { (*term).len() }
}

/// Get both the string pointer and length from a query term.
///
/// This is useful for C code that needs to work with the byte slice directly.
///
/// # Safety
///
/// - `term` must be valid and non-null
/// - `out_len` must be a valid pointer to write the length to
#[unsafe(no_mangle)]
pub unsafe extern "C" fn QueryTerm_GetStrAndLen(
    term: *const RSQueryTerm,
    out_len: *mut usize,
) -> *const std::ffi::c_char {
    debug_assert!(!term.is_null(), "term cannot be NULL");
    debug_assert!(!out_len.is_null(), "out_len cannot be NULL");
    // SAFETY: caller guarantees `term` is valid and non-null
    match unsafe { (*term).as_bytes() } {
        Some(bytes) => {
            // SAFETY: caller guarantees `out_len` is valid and writable
            unsafe { *out_len = bytes.len() };
            bytes.as_ptr().cast()
        }
        None => {
            // SAFETY: caller guarantees `out_len` is valid and writable
            unsafe { *out_len = 0 };
            std::ptr::null()
        }
    }
}
