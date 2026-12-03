/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Planning a `@field[tag]…:[min max]` condition: the leaves of the tree to read, and the
//! records to keep from each.

use inverted_index::codec::tuple::{Slot, SlotKind, encode_f64};
use inverted_index::{BranchMatch, SlotMatch, TupleFilter};
use numeric_range_tree::{NodeIndex, RangeWindow, TupleKey};

use crate::CompositeIndex;

/// The numbers a condition accepts, as a NUMERIC range states them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NumberRange {
    /// The lower bound.
    pub min: f64,
    /// Whether `min` itself is accepted.
    pub min_inclusive: bool,
    /// The upper bound.
    pub max: f64,
    /// Whether `max` itself is accepted.
    pub max_inclusive: bool,
}

impl NumberRange {
    /// The same range as closed bounds on numbers the index can store, or `None` if no
    /// number is in it.
    ///
    /// An exclusive bound moves to the next number inward. `-0.0` becomes `0.0`, the one
    /// zero a key holds.
    fn closed(self) -> Option<(f64, f64)> {
        if self.min.is_nan() || self.max.is_nan() {
            return None;
        }
        let min = match (self.min_inclusive, self.min) {
            (true, min) => min,
            (false, f64::INFINITY) => return None,
            (false, min) => min.next_up(),
        };
        let max = match (self.max_inclusive, self.max) {
            (true, max) => max,
            (false, f64::NEG_INFINITY) => return None,
            (false, max) => max.next_down(),
        };
        let (min, max) = (min + 0.0, max + 0.0);
        (min <= max).then_some((min, max))
    }
}

/// Why a condition cannot be planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    /// The condition names a number of TAG values other than the field's TAG attributes.
    #[error("expected {expected} TAG value(s), got {got}")]
    TagCount {
        /// The field's TAG attributes.
        expected: usize,
        /// The values the condition gave.
        got: usize,
    },
}

/// One leaf to read: the node holding it, and the records to keep from it, or `None` to
/// keep every record of the leaf.
pub type LeafPlan = (NodeIndex, Option<TupleFilter>);

impl CompositeIndex {
    /// The leaves that hold the records whose TAG attributes equal `tags`, in schema order
    /// and as the index stores them (case-folded, unescaped), and whose NUMERIC attribute is
    /// in `range`.
    ///
    /// The records are one key range: `(tags…, min)` to `(tags…, max)`. A leaf that range
    /// covers only in part comes with the filter that keeps its records.
    ///
    /// The plan is empty when a value is not in its attribute's dictionary, or when no number
    /// is in `range`.
    ///
    /// # Errors
    ///
    /// When `tags` does not give one value per TAG attribute.
    pub fn plan_range(
        &self,
        tags: &[&[u8]],
        range: NumberRange,
    ) -> Result<Vec<LeafPlan>, PlanError> {
        let shape = self.shape();
        let expected = shape.kinds().filter(|k| *k == SlotKind::Tag).count();
        if tags.len() != expected {
            return Err(PlanError::TagCount {
                expected,
                got: tags.len(),
            });
        }
        let Some((min, max)) = range.closed() else {
            return Ok(Vec::new());
        };

        let mut tags = tags.iter();
        let mut low = Vec::with_capacity(shape.len());
        let mut high = Vec::with_capacity(shape.len());
        let mut slots = Vec::with_capacity(shape.len());
        for (attribute, kind) in shape.kinds().enumerate() {
            match kind {
                SlotKind::Tag => {
                    let value = tags.next().expect("one value per TAG attribute, checked");
                    let ordinal = self
                        .dictionary(attribute)
                        .and_then(|dictionary| dictionary.get(value));
                    let Some(ordinal) = ordinal else {
                        return Ok(Vec::new());
                    };
                    low.push(Slot::Tag(ordinal));
                    high.push(Slot::Tag(ordinal));
                    slots.push(SlotMatch::points([u64::from(ordinal)]));
                }
                SlotKind::Numeric => {
                    low.push(Slot::Numeric(min));
                    high.push(Slot::Numeric(max));
                    slots.push(SlotMatch::ranges([(encode_f64(min), encode_f64(max))]));
                }
            }
        }
        let (Ok(low), Ok(high)) = (TupleKey::new(&low), TupleKey::new(&high)) else {
            unreachable!("the slots are those of the field's own key shape");
        };
        let Ok(filter) = TupleFilter::new(
            shape,
            [BranchMatch {
                slots: slots.into_boxed_slice(),
            }],
        ) else {
            unreachable!("one slot condition per slot of the field's own key shape");
        };

        Ok(self
            .tree()
            .find_key_nodes(low, high, true, RangeWindow::UNBOUNDED)
            .into_iter()
            .map(|node| {
                let range = self
                    .tree()
                    .node(node)
                    .range()
                    .expect("found nodes hold a range");
                let covered = range.contained_in(low, high);
                (node, (!covered).then(|| filter.clone()))
            })
            .collect())
    }
}
