/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Expiration checking strategies for inverted index iterators.
//!
//! This module provides different strategies for checking if documents have expired.

use std::ptr::NonNull;

use ffi::{IndexFlags_Index_WideSchema, RedisSearchCtx};
use field::{FieldExpirationPredicate, FieldFilterContext, FieldMaskOrIndex};
use index_result::RSIndexResult;
use rqe_core::RS_INVALID_FIELD_INDEX;

/// Trait for checking if a document has expired.
///
/// This trait allows different expiration checking strategies to be used
/// with the inverted index iterator.
pub trait ExpirationChecker {
    /// Returns `true` if expiration checking is enabled for this checker.
    ///
    /// This is used to determine whether to use the fast path (no expiration checks)
    /// or the slow path (with expiration checks) in the iterator.
    fn has_expiration(&self) -> bool;

    /// Returns `true` if the document in the result is expired.
    fn is_expired(&self, result: &RSIndexResult) -> bool;

    /// As [`is_expired`](Self::is_expired), for callers whose `result` carries an authoritative
    /// [`has_field_expiration`](RSIndexResult::has_field_expiration): the bit must have been
    /// decoded from the same posting that this checker's field filter describes.
    ///
    /// Only the inverted-index reader can promise that. Every other producer builds results
    /// without the bit, or has its results checked against a different field than the one they
    /// were read from, so the default implementation ignores the bit and runs the full check.
    fn is_expired_trusting_inline_bit(&self, result: &RSIndexResult) -> bool {
        self.is_expired(result)
    }
}

/// A no-op expiration checker that never considers documents expired.
///
/// This is a zero-sized type that can be used when expiration checking is not needed.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoOpChecker;

impl ExpirationChecker for NoOpChecker {
    #[inline(always)]
    fn has_expiration(&self) -> bool {
        false
    }

    #[inline(always)]
    fn is_expired(&self, _result: &RSIndexResult) -> bool {
        false
    }
}

/// Field-level expiration checker using TTL table.
///
/// This checker uses the in-memory TTL table to determine if a document's field has expired.
#[derive(Clone, Copy)]
pub struct FieldExpirationChecker {
    /// The search context used to check for expiration.
    sctx: NonNull<RedisSearchCtx>,
    /// The context for the field/s filter, used to determine if the field/s is/are expired.
    filter_ctx: FieldFilterContext,
    /// Whether the inverted index uses wide schema (more than 32 fields).
    /// Derived from the reader flags at construction time.
    is_wide_schema: bool,
}

impl FieldExpirationChecker {
    /// Table belonging to the active query. Dereferencing this pointer requires
    /// the caller to hold the corresponding index lock.
    pub fn doc_table_ptr(&self) -> *const ffi::DocTable {
        // SAFETY: Self::new conditions 1 + 3 keep the context valid.
        let spec = unsafe { (*self.sctx.as_ptr()).spec };
        // SAFETY: Self::new conditions 2 + 3 keep the spec valid. This only
        // forms the address of the table without borrowing its contents.
        unsafe { &raw const (*spec).docs }
    }

    /// Creates a new field-level expiration checker.
    ///
    /// # Safety
    ///
    /// The caller must ensure that:
    /// 1. `sctx` is a valid pointer to a [`RedisSearchCtx`].
    /// 2. `sctx.spec` is a valid pointer to an [`IndexSpec`](ffi::IndexSpec).
    /// 3. Both pointers remain valid for the lifetime of this checker.
    pub const unsafe fn new(
        sctx: NonNull<RedisSearchCtx>,
        filter_ctx: FieldFilterContext,
        reader_flags: ffi::IndexFlags,
    ) -> Self {
        let is_wide_schema = (reader_flags & IndexFlags_Index_WideSchema) != 0;
        Self {
            sctx,
            filter_ctx,
            is_wide_schema,
        }
    }
}

impl ExpirationChecker for FieldExpirationChecker {
    fn has_expiration(&self) -> bool {
        // SAFETY: Guaranteed by the safety contract of `new`.
        let sctx = unsafe { self.sctx.as_ref() };
        // SAFETY: Guaranteed by the safety contract of `new`.
        let spec = unsafe { &(*sctx.spec) };

        // The TTL table holds field-level (HEXPIRE) entries only and is
        // destroyed once the last one leaves the index, so a NULL `ttl`
        // pointer is a sufficient and tight gate by itself: it means no doc
        // in this spec currently has a field-level expiration.
        if spec.docs.ttl.is_null() {
            return false;
        }

        // Check if the specific field/fieldMask has expiration
        // For masks, expiration is always enabled
        // For indices, expiration is only enabled if the index is valid
        match self.filter_ctx.field {
            FieldMaskOrIndex::Mask(_) => true,
            FieldMaskOrIndex::Index(index) => index != RS_INVALID_FIELD_INDEX,
        }
    }

    fn is_expired(&self, result: &RSIndexResult) -> bool {
        // SAFETY: Guaranteed by the safety contract of `new`.
        let sctx = unsafe { self.sctx.as_ref() };
        // SAFETY: Guaranteed by the safety contract of `new`.
        let spec = unsafe { &(*sctx.spec) };

        // The TTL table may transition from non-NULL to NULL mid-query when the
        // last HFE doc is removed via `DocTable_DeleteById` (with the spec lock briefly
        // released around an iterator yield). The InvIndIterator caches its
        // `read_impl`/`skip_to_impl` function pointers at construction based on
        // `has_expiration()` and does not refresh them in `revalidate()`, so we
        // can be entered here with a now-NULL `ttl`. Mirror the C-side guard in
        // `DocTable_CheckFieldExpirationPredicate` and treat that as "not
        // expired" — passing NULL into the FFI verifier would deref it.
        if spec.docs.ttl.is_null() {
            return false;
        }

        let current_time = &sctx.currentTime;
        let doc_id = result.doc_id;

        let ttl = spec.docs.ttl as *const ttl_table::TimeToLiveTable;
        // SAFETY:
        // - The safety contract of `new` guarantees that the ttl pointer is valid.
        // - We just allocated `current_time` on the stack so its pointer is valid.
        let ttl = unsafe { &*ttl };

        match self.filter_ctx.field {
            FieldMaskOrIndex::Index(index) => !ttl.field_satisfies_predicate(
                doc_id,
                index,
                self.filter_ctx.predicate,
                current_time,
            ),
            FieldMaskOrIndex::Mask(mask) => {
                let field_mask = result.field_mask & mask;

                let ft_id_to_field_index = spec.fieldIdToIndex;
                // SAFETY: `fieldIdToIndex` is always initialized with `array_new()` at spec creation
                let len = unsafe { ffi::array_len_func(ft_id_to_field_index as ffi::array_t) };

                // SAFETY:
                // - `ft_id_to_field_index` is a valid, heap-allocated pointer to `len` contiguous `u16`
                //   elements;
                // - The pointer is properly aligned for `u16`.
                // - The field schema is not modified during query execution.
                // - The slice does not outlive.
                let ft_id_to_field_index =
                    unsafe { std::slice::from_raw_parts(ft_id_to_field_index, len as usize) };

                !ttl.field_mask_satisfies_predicate(
                    doc_id,
                    field_mask,
                    self.filter_ctx.predicate,
                    current_time,
                    ft_id_to_field_index,
                    self.is_wide_schema,
                )
            }
        }
    }

    fn is_expired_trusting_inline_bit(&self, result: &RSIndexResult) -> bool {
        // A clear bit means none of the posting's fields hold a TTL for this document, and a
        // query's matched fields are a subset of the posting's, so the full check would report
        // the document as valid anyway.
        //
        // Restricted to the `Default` predicate. `Missing` (`ismissing`) reads a per-field
        // missing-docs index whose postings do not carry the bit, and its semantics differ for
        // documents that *do* have a TTL entry, so a clear bit would not imply "valid" there.
        if self.filter_ctx.predicate == FieldExpirationPredicate::Default
            && !result.has_field_expiration
        {
            return false;
        }

        self.is_expired(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A checker that expires everything and does not override the inline-bit variant,
    /// standing in for any producer other than the inverted-index reader.
    struct ExpiresEverything;

    impl ExpirationChecker for ExpiresEverything {
        fn has_expiration(&self) -> bool {
            true
        }

        fn is_expired(&self, _result: &RSIndexResult) -> bool {
            true
        }
    }

    /// The inline bit is only meaningful to the reader that decoded it. Producers that build
    /// results themselves leave it clear, so the default must ignore it and run the full check
    /// rather than reading "clear" as "nothing can be expired".
    #[test]
    fn default_inline_bit_variant_ignores_a_clear_bit() {
        let result = RSIndexResult::build_virt().build();
        assert!(
            !result.has_field_expiration,
            "a freshly built result should have no inline bit"
        );

        assert!(ExpiresEverything.is_expired_trusting_inline_bit(&result));
    }
}
