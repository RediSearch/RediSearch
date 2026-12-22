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
use field_spec::{FieldSpec, FieldSpecType};
use std::ffi::c_void;

type Column = *const c_void;

enum Bound {
    Single(NumericRange, Column),
    Pair(NumericRange, Column, NumericRange, Column, bool),
    Complex(NumericPredicate, Vec<Column>),
}

/// The owning source drops this plan before releasing the spec lock.
pub(crate) struct BatchPredicate {
    docs: *const ffi::DocTable,
    bound: Bound,
}

// SAFETY: The raw pointers are immutable under the request's spec read lock.
// The request discards all bindings before yielding that lock to a writer.
unsafe impl Send for BatchPredicate {}

impl BatchPredicate {
    pub(crate) fn prepare(
        ctx: &QueryEvalContext,
        node: &QueryNodeRef,
        vq: &ffi::VectorQuery,
    ) -> Option<Self> {
        let spec = ctx.spec();
        if !spec.hasDenseNumeric
            || vq.type_ != ffi::VectorQueryType_VECSIM_QT_KNN
            || ctx.opts().flags & ffi::RSSearchFlags_Search_CanSkipRichResults == 0
            || !spec.diskSpec.is_null()
            || !ctx.doc_table().ttl.is_null()
            || !ctx.doc_table().pendingSlotDeletions.is_null()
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
            // SAFETY: The checked index and spec lock pin the initialized schema field.
            let fs = unsafe { FieldSpec::from_raw(spec.fields.add(field)) };
            if !fs.types().contains(FieldSpecType::Numeric)
                || !fs.is_dense()
                || fs.tree()?.has_multivalued_docs()
            {
                return None;
            }
            // SAFETY: The spec lock pins the table and complete column through each call.
            let column = unsafe { ffi::DocTable_DenseColumn(docs, field) };
            (!column.is_null()).then_some(column)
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

    /// Check one external document ID. The graph never needs a row or a column pointer.
    pub(crate) fn matches(&self, id: usize) -> bool {
        // SAFETY: The source retains these bindings only with the spec locked.
        let row = unsafe { ffi::DocTable_DenseRow(self.docs, id as _) };
        if row == usize::MAX {
            return false;
        }
        let read = |column| {
            // SAFETY: The visible row belongs to every complete column bound above.
            unsafe { ffi::DocTable_DenseValue(column, row) }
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
                predicate.matches(|ordinal| read(columns[ordinal]))
            }
        }
    }
}
