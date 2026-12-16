/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! FFI bindings for the Numeric Range Tree.
//!
//! This crate provides C-callable functions to interact with the Rust
//! [`numeric_range_tree`] implementation.
//!
//! The `FT.DEBUG` introspection replies live in [`debug`].
//!
//! # Tree ownership
//!
//! This crate does not create trees. `rqe_iterators::open_numeric_or_geo_index`
//! allocates each [`NumericRangeTree`] as a [`Box`] and stores it on the field
//! spec; C reaches it through `openNumericOrGeoIndex` in `iterators_ffi`.
//! [`NumericRangeTree_Free`] relies on that allocation.

#![expect(
    non_snake_case,
    reason = "exported C symbols and their parameters keep the names C code uses"
)]

pub mod debug;

pub use debug::*;
use numeric_range_tree::AddResult;
use numeric_range_tree::TrimEmptyLeavesResult;

use rqe_core::DocId;
use std::ffi::c_int;

// Re-export core types directly — they are opaque to C code (accessed via pointers).
pub use numeric_range_tree::NumericRangeTree;

// ============================================================================
// Core lifecycle functions
// ============================================================================

/// Add a (docId, value) pair to the tree.
///
/// If `isMulti` is non-zero, duplicate document IDs are allowed.
/// `maxDepthRange` specifies the maximum depth at which to retain ranges on inner nodes.
///
/// Returns information about what changed during the add operation.
///
/// # Safety
///
/// 1. `t` must point to a valid [`NumericRangeTree`] and cannot be NULL.
/// 2. The caller must have unique access to `t`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn _NumericRangeTree_Add(
    t: *mut NumericRangeTree,
    doc_id: DocId,
    value: f64,
    has_field_expiration: bool,
    isMulti: c_int,
    maxDepthRange: usize,
) -> AddResult {
    debug_assert!(!t.is_null(), "t cannot be NULL");

    // SAFETY: 1, 2.
    let tree = unsafe { &mut *t };

    tree.add(
        doc_id,
        value,
        has_field_expiration,
        isMulti != 0,
        maxDepthRange,
    )
}

/// Get the numeric value visible to the postings reader.
///
/// # Safety
/// 1. `tree` must refer to a live numeric tree under the index lock.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NumericRangeTree_DenseStoredValue(
    tree: *const NumericRangeTree,
    value: f64,
) -> f64 {
    debug_assert!(!tree.is_null());
    // SAFETY: guaranteed by 1.
    unsafe { &*tree }.dense_stored_value(value)
}

/// Reserve space for a block of vector-aligned values.
#[unsafe(no_mangle)]
pub extern "C" fn NumericRangeTree_ReserveDenseBlock(bytes: usize) -> bool {
    NumericRangeTree::reserve_dense_block(bytes)
}

/// Release a previous reservation when the corresponding block is freed.
#[unsafe(no_mangle)]
pub extern "C" fn NumericRangeTree_ReleaseDenseBlock(bytes: usize) {
    NumericRangeTree::release_dense_block(bytes);
}

/// Free a [`NumericRangeTree`] and all its contents.
///
/// # Safety
///
/// 1. `t` must be NULL (in which case this is a no-op), or a tree obtained
///    from `openNumericOrGeoIndex`, which allocates it as a [`Box`].
/// 2. After calling this function, `t` must not be used again, and nothing
///    may still borrow from the tree.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NumericRangeTree_Free(t: *mut NumericRangeTree) {
    if t.is_null() {
        return;
    }

    // SAFETY: 1 (`t` is non-null here, so it came from `Box::into_raw`), 2.
    // Reconstructing the Box will free the memory when it's dropped.
    unsafe {
        let _ = Box::from_raw(t);
    };
}

/// Trim empty leaves from the tree (garbage collection).
///
/// Removes leaf nodes that have no documents and prunes the tree structure
/// accordingly.
///
/// # Safety
///
/// 1. `t` must point to a valid [`NumericRangeTree`] and cannot be NULL.
/// 2. The caller must have unique access to `t`: nothing may borrow from the
///    tree while this function runs.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NumericRangeTree_TrimEmptyLeaves(
    t: *mut NumericRangeTree,
) -> TrimEmptyLeavesResult {
    debug_assert!(!t.is_null(), "t cannot be NULL");

    // SAFETY: 1, 2.
    let tree = unsafe { &mut *t };

    tree.trim_empty_leaves()
}

// ============================================================================
// Size constants for memory overhead calculations
// ============================================================================

/// Get the base size of a NumericRangeTree struct (not including contents).
///
/// This is used for memory overhead calculations.
#[unsafe(no_mangle)]
pub const extern "C" fn NumericRangeTree_BaseSize() -> usize {
    std::mem::size_of::<NumericRangeTree>()
}

/// Return the bytes in the tree-owned dense directory and value blocks.
///
/// # Safety
/// 1. The caller must hold a valid, shared reference to the numeric tree.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NumericRangeTree_DenseBytes(tree: *const NumericRangeTree) -> usize {
    debug_assert!(!tree.is_null());
    // SAFETY: guaranteed by 1.
    unsafe { &*tree }.dense_bytes()
}

/// Stop writing a document-ordered column when the schema switches to FLAT.
///
/// # Safety
/// 1. The caller must hold exclusive access to a valid numeric tree.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NumericRangeTree_DisableDense(tree: *mut NumericRangeTree) {
    debug_assert!(!tree.is_null());
    // SAFETY: guaranteed by 1.
    unsafe { &mut *tree }.disable_dense();
}

/// Retire an old document from a previously materialized numeric column.
///
/// # Safety
///
/// The caller holds the spec write lock and has exclusive access to the tree.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn NumericRangeTree_InvalidateDense(t: *mut NumericRangeTree, id: DocId) {
    // SAFETY: the spec write lock excludes concurrent tree access.
    if let Some(tree) = unsafe { t.as_mut() } {
        tree.invalidate_dense(id);
    }
}
