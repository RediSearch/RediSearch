/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Bind a scalar KNN filter once while the index is locked.

use crate::{
    QueryEvalContext, QueryNodeRef,
    numeric_predicate::{BoundNumericPredicate, NumericValues},
};
use dense_numeric::{ColumnId, DenseStore};
use field_spec::{FieldSpec, FieldSpecType};
use std::ptr::NonNull;

impl NumericValues for DenseStore {
    type Column = ColumnId;

    fn column(&self, field: usize) -> Option<ColumnId> {
        self.column(field)
    }

    #[inline]
    fn row(&self, id: u64) -> Option<impl Fn(ColumnId) -> f64 + '_> {
        let row = self.row(id)?;
        Some(move |column| row.get(column))
    }
}

/// The query borrows the provider only until the iterator releases its index handles.
pub(crate) struct DocumentPredicate<P: NumericValues> {
    /// Never dereferenced during destruction or after suspension.
    values: NonNull<P>,
    /// Owned ranges and provider-specific keys, independent of the parser.
    filter: BoundNumericPredicate<P::Column>,
}

// SAFETY: Only shared reads of the store are allowed under the request's
// spec lock. Suspension discards the callback before the lock is released.
unsafe impl Send for DocumentPredicate<DenseStore> {}

impl DocumentPredicate<DenseStore> {
    /// Borrow the store only for complete scalar filters with no yielded values.
    pub(crate) fn prepare(
        ctx: &QueryEvalContext,
        node: &QueryNodeRef,
        vq: &ffi::VectorQuery,
    ) -> Option<Self> {
        if vq.type_ != ffi::VectorQueryType_VECSIM_QT_KNN
            || ctx.opts().flags & ffi::RSSearchFlags_Search_CanSkipRichResults == 0
            || !ctx.spec().diskSpec.is_null()
            || crate::index_load::subtree_loads(node)
        {
            return None;
        }
        // SAFETY: The type check above selects the KNN union member.
        if !(1..=128).contains(&unsafe { vq.__bindgen_anon_1.knn.k }) {
            return None;
        }

        let store = dense_for_read(ctx)?;
        Self::bind(ctx, node, store)
    }
}

/// The document table declines reads during field expiration or slot cleanup.
fn dense_for_read(ctx: &QueryEvalContext) -> Option<&DenseStore> {
    // SAFETY: The request holds the spec read lock. The C accessor returns
    // the native Rust store owned by this table or null when postings are required.
    let store = unsafe { ffi::DocTable_DenseForRead(ctx.doc_table()) };
    // SAFETY: The lock pins the store for the duration of the context borrow.
    unsafe { store.cast::<DenseStore>().as_ref() }
}

impl<P: NumericValues> DocumentPredicate<P> {
    /// Restrict the general predicate API to single-valued numeric KNN inputs.
    fn bind(ctx: &QueryEvalContext, node: &QueryNodeRef, values: &P) -> Option<Self> {
        let spec = ctx.spec();
        let filter = BoundNumericPredicate::from_node(node, |field| {
            if field >= spec.numFields as usize {
                return None;
            }
            // SAFETY: The field ordinal is within the locked schema array.
            let ptr = unsafe { spec.fields.add(field) };
            // SAFETY: (1) The element is initialized. (2) The spec lock pins
            // its field name and path buffers through this borrow.
            let fs = unsafe { FieldSpec::from_raw(ptr) };
            if !fs.types().contains(FieldSpecType::Numeric) || fs.tree()?.has_multivalued_docs() {
                return None;
            }
            values.column(field)
        })?;
        Some(Self {
            values: NonNull::from(values),
            filter,
        })
    }

    /// Check an external label with a single provider row lookup.
    ///
    /// # Safety
    /// 1. The original provider and its column bindings must remain alive
    ///    and unchanged under the spec read lock acquired before preparation.
    #[inline]
    pub(crate) unsafe fn matches(&self, id: usize) -> bool {
        // SAFETY: (1) pins the provider and all data behind its column keys.
        let values = unsafe { self.values.as_ref() };
        self.filter.matches(values, id as u64)
    }
}

#[cfg(all(test, not(miri)))]
mod tests {
    use super::{QueryEvalContext, dense_for_read};
    use index_result::RSIndexResult;
    use rqe_iterators_test_utils::{GlobalGuard, TestContext};
    use slots_tracker::SlotRange;

    #[test]
    fn pending_slot_cleanup_requires_postings_even_when_numeric_values_match() {
        let _guard: GlobalGuard = Default::default();
        let records = (1..=2).map(|id| RSIndexResult::build_numeric(7.0).doc_id(id).build());
        let context = TestContext::numeric(records, false);
        // SAFETY: The fixture owns this live document table and has no outstanding readers.
        let table = unsafe { context.qctx().as_ref() }.docTable;
        // SAFETY: The fixture owns the table exclusively and field zero is in the schema.
        unsafe { ffi::DocTable_RegisterDense(table, 0, 1) };
        let hidden = context.add_document("{a}old");
        let visible = context.add_document("{b}live");
        let needs_filter = || {
            // SAFETY: (1, 2) the fixture owns the context and its backing
            // allocations. (3) Each borrow ends before mutation. (4) No KNN
            // query blobs are used when checking table visibility.
            let ctx = unsafe { QueryEvalContext::new(context.qctx()) };
            dense_for_read(&ctx).is_none()
        };
        assert!(!needs_filter());
        // Hash tag {a} maps to cluster slot 15495.
        context.add_pending_slot_deletion(SlotRange {
            start: 15495,
            end: 15495,
        });
        assert!(!context.is_visible(hidden));
        assert!(context.is_visible(visible));
        assert!(needs_filter());
    }
}
