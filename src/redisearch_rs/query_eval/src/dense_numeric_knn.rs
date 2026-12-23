/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! A query-local view of document columns, independent of any vector index.

use crate::{
    QueryEvalContext, QueryNodeRef,
    numeric_predicate::{NumericPredicate, NumericRange, SimplePredicate},
};
use dense_numeric::DenseNumericColumn;
use field_spec::{FieldSpec, FieldSpecType};
use std::ptr::NonNull;

/// A borrowed handle to the Rust column returned through the document table.
type Column = NonNull<DenseNumericColumn>;

/// Column bindings in the order expected by the resolved predicate.
enum Bound {
    /// One numeric range.
    Single(NumericRange, Column),
    /// Two ranges and whether their combination is a union.
    Pair(NumericRange, Column, NumericRange, Column, bool),
    /// A Boolean expression and one column per distinct field.
    Complex(NumericPredicate, Vec<Column>),
}

/// A source that may resume discards these bindings before unlocking.
/// Dropping an unused plan never dereferences the borrowed pointers.
pub(crate) struct DocumentPredicate {
    /// Resolves a VecSim label to the current compact row.
    docs: *const ffi::DocTable,
    /// Immutable until suspension releases these handles.
    bound: Bound,
}

// SAFETY: The raw pointers are immutable under the request's spec read lock.
// Suspension drops the bindings before a writer can invalidate them.
// Destruction alone never reads through either pointer.
unsafe impl Send for DocumentPredicate {}

impl DocumentPredicate {
    /// Posting iterators enforce field expiry and slot cleanup visibility.
    fn needs_visibility_filter(docs: &ffi::DocTable) -> bool {
        !docs.ttl.is_null() || !docs.pendingSlotDeletions.is_null()
    }

    /// Bind only a complete, scalar filter that yields no additional values.
    pub(crate) fn prepare(
        ctx: &QueryEvalContext,
        node: &QueryNodeRef,
        vq: &ffi::VectorQuery,
    ) -> Option<Self> {
        let spec = ctx.spec();
        if vq.type_ != ffi::VectorQueryType_VECSIM_QT_KNN
            || ctx.opts().flags & ffi::RSSearchFlags_Search_CanSkipRichResults == 0
            || !spec.diskSpec.is_null()
            || ctx.doc_table().dense.is_null()
            || Self::needs_visibility_filter(ctx.doc_table())
            || crate::index_load::subtree_loads(node)
        {
            return None;
        }
        // SAFETY: The query type check establishes the active KNN variant.
        if !(1..=128).contains(&unsafe { vq.__bindgen_anon_1.knn.k }) {
            return None;
        }

        let docs = ctx.doc_table();
        let bind = |field: usize| {
            if field >= spec.numFields as usize {
                return None;
            }
            // SAFETY: (1) The checked ordinal addresses an initialized field.
            // (2) The spec lock also pins the field name and path buffers.
            let fs = unsafe { FieldSpec::from_raw(spec.fields.add(field)) };
            if !fs.types().contains(FieldSpecType::Numeric)
                || !fs.is_dense()
                || fs.tree()?.has_multivalued_docs()
            {
                return None;
            }
            // SAFETY: The spec lock pins the table and complete column through each call.
            let column = unsafe { ffi::DocTable_DenseColumn(docs, field) };
            // The opaque C handle comes from DenseNumericColumns_Find, which
            // returns the address of the store's native Rust column.
            NonNull::new(column.cast_mut().cast::<DenseNumericColumn>())
        };
        let bound = match SimplePredicate::from_node(node) {
            Some(SimplePredicate::Single(a)) => Bound::Single(a, bind(a.field)?),
            Some(SimplePredicate::And(a, b)) => {
                Bound::Pair(a, bind(a.field)?, b, bind(b.field)?, false)
            }
            Some(SimplePredicate::Or(a, b)) => {
                Bound::Pair(a, bind(a.field)?, b, bind(b.field)?, true)
            }
            None => {
                let predicate = NumericPredicate::from_node(node)?;
                let columns = predicate
                    .fields()
                    .iter()
                    .copied()
                    .map(bind)
                    .collect::<Option<Vec<_>>>()?;
                Bound::Complex(predicate, columns)
            }
        };
        Some(Self { docs, bound })
    }

    /// Check one external label against the current row.
    ///
    /// # Safety
    /// 1. The same spec read lock as at preparation must still protect the table,
    ///    schema and all column handles. No mutation may intervene.
    pub(crate) unsafe fn matches(&self, id: usize) -> bool {
        let id = id as ffi::t_docId;
        // SAFETY: (1) pins the document table while resolving the label.
        let row = unsafe { ffi::DocTable_DenseRow(self.docs, id) };
        // A live document indexed before the first DENSE field has no row.
        // It can still match NOT. A deleted label must never match, even under NOT.
        if row == usize::MAX {
            // SAFETY: (1) protects the same table for the visibility check.
            if !unsafe { ffi::DocTable_IsVisible(self.docs, id) } {
                return false;
            }
        }
        let read = |column: Column| {
            if row == usize::MAX {
                return f64::NAN;
            }
            // SAFETY: (1) pins the bound Rust column and the live row that
            // DocTable_DenseRow just resolved for all registered columns.
            unsafe { column.as_ref() }.get(row)
        };
        match &self.bound {
            Bound::Single(a, x) => a.matches(read(*x)),
            Bound::Pair(a, x, b, y, union) => {
                let first = read(*x);
                let hit = a.matches(first);
                if hit == *union {
                    hit
                } else {
                    b.matches(if x == y { first } else { read(*y) })
                }
            }
            Bound::Complex(predicate, columns) => {
                predicate.matches(|ordinal| {
                    let column = columns.get(ordinal).expect("every predicate field is bound");
                    read(*column)
                })
            }
        }
    }
}

#[cfg(all(test, not(miri)))]
mod tests {
    use super::{DocumentPredicate, QueryEvalContext};
    use index_result::RSIndexResult;
    use rqe_iterators_test_utils::{GlobalGuard, TestContext};
    use slots_tracker::SlotRange;

    #[test]
    fn pending_slot_cleanup_requires_postings_even_when_numeric_values_match() {
        let _guard = GlobalGuard::default();
        let records = (1..=2).map(|id| RSIndexResult::build_numeric(7.0).doc_id(id).build());
        let context = TestContext::numeric(records, false);
        let hidden = context.add_document("{a}old");
        let visible = context.add_document("{b}live");
        let needs_filter = || {
            // SAFETY: (1, 2) the fixture owns the context and its backing
            // allocations. (3) Each borrow ends before mutation. (4) No KNN
            // query blobs are used when checking table visibility.
            let ctx = unsafe { QueryEvalContext::new(context.qctx()) };
            DocumentPredicate::needs_visibility_filter(ctx.doc_table())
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
