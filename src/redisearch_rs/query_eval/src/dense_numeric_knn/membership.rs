/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Stateless membership for a fully covered numeric KNN child.
//!
//! Copy only the Boolean structure and resolved scalar bounds. Query nodes
//! borrow the parser's allocations and cannot be kept across worker handoff.

use super::{QueryNode, QueryNodeRef, numeric_field};
use inverted_index::NumericFilter;
use std::{ffi::c_void, sync::Arc};

enum Expression {
    Range(ffi::VecSimNumericRange),
    All(Vec<Self>),
    Any(Vec<Self>),
    Not(Box<Self>),
}

impl Expression {
    fn prepare(node: &QueryNodeRef, fields: &mut Vec<usize>) -> Option<Self> {
        let children = |fields: &mut Vec<usize>| {
            node.children()
                .map(|n| Self::prepare(&n, fields))
                .collect::<Option<Vec<_>>>()
        };
        match node.as_enum() {
            QueryNode::Numeric { nf } if nf.is_numeric_filter() => {
                let field = nf.field_index as usize;
                let ordinal = fields.iter().position(|&f| f == field).unwrap_or_else(|| {
                    fields.push(field);
                    fields.len() - 1
                });
                Some(Self::Range(ffi::VecSimNumericRange {
                    field: ordinal,
                    min: nf.min,
                    max: nf.max,
                    includeMin: nf.min_inclusive,
                    includeMax: nf.max_inclusive,
                }))
            }
            QueryNode::Phrase { exact: false } if node.num_children() > 0 => {
                Some(Self::All(children(fields)?))
            }
            QueryNode::Union if node.num_children() > 0 => Some(Self::Any(children(fields)?)),
            QueryNode::Not if node.num_children() == 1 => {
                Some(Self::Not(Box::new(Self::prepare(&node.child(0), fields)?)))
            }
            _ => None,
        }
    }

    fn matches(&self, value: &impl Fn(usize) -> f64) -> bool {
        match self {
            Self::Range(bounds) => NumericFilter {
                min: bounds.min,
                max: bounds.max,
                min_inclusive: bounds.includeMin,
                max_inclusive: bounds.includeMax,
                ..Default::default()
            }
            .value_in_range(value(bounds.field)),
            Self::All(nodes) => nodes.iter().all(|n| n.matches(value)),
            Self::Any(nodes) => nodes.iter().any(|n| n.matches(value)),
            // An absent value fails a range, but can satisfy its negation.
            Self::Not(node) => !node.matches(value),
        }
    }
}

struct Membership {
    root: Expression,
    fields: Vec<usize>,
}

unsafe extern "C" fn matches_slot(
    context: *const c_void,
    columns: *const *const c_void,
    slot: usize,
    read: ffi::VecSimNumericRead,
) -> bool {
    // SAFETY: The score source pins this immutable allocation while any
    // iterator can call us. VecSim supplies one column per registered field
    // in the original order under the corresponding tier's read guard.
    let plan = unsafe { &*context.cast::<Membership>() };
    let read = read.expect("VecSim must provide the column accessor");
    plan.root.matches(&|ordinal| {
        // SAFETY: Every ordinal was assigned in prepare and is in bounds.
        let column = unsafe { *columns.wrapping_add(ordinal) };
        // SAFETY: Coverage was checked for this tier and slot. No pointer escapes.
        unsafe { read(column, slot) }
    })
}

pub(crate) struct SlotPlan {
    descriptor: ffi::VecSimFlatFilter,
    owner: Option<Arc<Membership>>,
}

impl SlotPlan {
    pub(super) const fn inline(descriptor: ffi::VecSimFlatFilter) -> Self {
        Self {
            descriptor,
            owner: None,
        }
    }

    pub(super) fn from_tree(spec: &ffi::IndexSpec, node: &QueryNodeRef) -> Option<Self> {
        let mut fields = Vec::new();
        let root = Expression::prepare(node, &mut fields)?;
        for &field in &fields {
            if numeric_field(spec, field)?.tree()?.has_multivalued_docs() {
                return None;
            }
        }
        let owner = Arc::new(Membership { root, fields });
        let unused = ffi::VecSimNumericRange {
            field: 0,
            min: 0.,
            max: 0.,
            includeMin: false,
            includeMax: false,
        };
        let descriptor = ffi::VecSimFlatFilter {
            first: unused,
            second: unused,
            hasSecond: false,
            isUnion: false,
            context: Arc::as_ptr(&owner).cast(),
            fields: owner.fields.as_ptr(),
            fieldCount: owner.fields.len(),
            test: Some(matches_slot),
        };
        Some(Self {
            descriptor,
            owner: Some(owner),
        })
    }

    pub(crate) fn inline_filter(&self) -> Option<&ffi::VecSimFlatFilter> {
        self.owner.is_none().then_some(&self.descriptor)
    }

    /// # Safety
    /// The active header and label bound must satisfy
    /// [`vector_score_source::interop::set_slot_filter`].
    pub(crate) unsafe fn install(
        self,
        header: std::ptr::NonNull<ffi::QueryIterator>,
        bound: usize,
    ) -> bool {
        // SAFETY: The caller guarantees the locked wrapper and label bound.
        // The only non-inline descriptor points into the allocation moved
        // with it. Neither the field order nor the expression can change.
        unsafe {
            vector_score_source::interop::set_slot_filter(
                header,
                self.descriptor,
                bound,
                self.owner.map(|x| x as Arc<dyn Send + Sync>),
            )
        }
    }
}
