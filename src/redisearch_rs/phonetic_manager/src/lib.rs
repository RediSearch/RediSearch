/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Bounded-byte phonetic expansion using the vendored Double Metaphone algorithm.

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

use std::ffi::CStr;

mod backend;

pub use backend::{expand_both, expand_primary};

/// Distinguishes phonetic terms from literal indexed terms.
pub const PHONETIC_PREFIX: u8 = b'<';

/// The independently owned codes [`expand_both`] returns, each [`None`] if the input has none.
#[derive(Debug, PartialEq, Eq)]
pub struct PhoneticCodes {
    /// The most likely pronunciation, the only code used during indexing and query expansion.
    pub primary: Option<Box<CStr>>,
    /// An alternative pronunciation, which may have the same bytes as
    /// [`primary`](Self::primary).
    pub secondary: Option<Box<CStr>>,
}
