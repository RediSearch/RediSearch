/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Owned scalar predicates derived from the resolved numeric query subtree.
//!
//! Query nodes borrow the request. Copy the resolved scalar bounds and Boolean
//! structure so a predicate can be kept without retaining any parser pointers.

use inverted_index::NumericFilter;

use crate::{QueryNode, QueryNodeRef};

/// A single numeric test. No reference to an index, parser or value store.
#[derive(Clone, Copy, Debug)]
pub struct NumericRange {
    /// Index in the schema, or the ordinal assigned by a compiled expression.
    pub field: usize,
    /// Lower bound.
    pub min: f64,
    /// Upper bound.
    pub max: f64,
    /// Whether equality at the lower bound matches.
    pub include_min: bool,
    /// Whether equality at the upper bound matches.
    pub include_max: bool,
}

impl NumericRange {
    fn leaf(node: &QueryNodeRef) -> Option<Self> {
        match node.as_enum() {
            QueryNode::Numeric { nf } if nf.is_numeric_filter() => Some(Self {
                field: nf.field_index as usize,
                min: nf.min,
                max: nf.max,
                include_min: nf.min_inclusive,
                include_max: nf.max_inclusive,
            }),
            _ => None,
        }
    }

    pub(crate) fn matches(&self, value: f64) -> bool {
        NumericFilter {
            min: self.min,
            max: self.max,
            min_inclusive: self.include_min,
            max_inclusive: self.include_max,
            ..Default::default()
        }
        .value_in_range(value)
    }
}

/// Shapes callers can evaluate without allocating a tree. Fields are schema indices.
pub enum SimplePredicate {
    /// One range.
    Single(NumericRange),
    /// Both ranges must match.
    And(NumericRange, NumericRange),
    /// At least one range must match.
    Or(NumericRange, NumericRange),
}

impl SimplePredicate {
    /// Return a complete single or two-range predicate when possible.
    pub fn from_node(node: &QueryNodeRef) -> Option<Self> {
        let combine = match node.as_enum() {
            QueryNode::Phrase { exact: false } if node.num_children() == 2 => Self::And,
            QueryNode::Union if node.num_children() == 2 => Self::Or,
            _ => return NumericRange::leaf(node).map(Self::Single),
        };
        Some(combine(
            NumericRange::leaf(&node.child(0))?,
            NumericRange::leaf(&node.child(1))?,
        ))
    }
}

enum Expression {
    Range(NumericRange),
    All(Vec<Self>),
    Any(Vec<Self>),
    Not(Box<Self>),
}

impl Expression {
    fn prepare(node: &QueryNodeRef, fields: &mut Vec<usize>) -> Option<Self> {
        if let Some(mut range) = NumericRange::leaf(node) {
            let field = range.field;
            range.field = fields.iter().position(|&f| f == field).unwrap_or_else(|| {
                fields.push(field);
                fields.len() - 1
            });
            return Some(Self::Range(range));
        }
        let children = |fields: &mut Vec<usize>| {
            node.children()
                .map(|n| Self::prepare(&n, fields))
                .collect::<Option<Vec<_>>>()
        };
        match node.as_enum() {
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
            Self::Range(range) => range.matches(value(range.field)),
            Self::All(nodes) => nodes.iter().all(|n| n.matches(value)),
            Self::Any(nodes) => nodes.iter().any(|n| n.matches(value)),
            Self::Not(node) => !node.matches(value),
        }
    }
}

/// An all-or-nothing numeric expression with a stable list of distinct fields.
pub struct NumericPredicate {
    root: Expression,
    fields: Vec<usize>,
}

impl NumericPredicate {
    /// Unsupported children reject the whole expression, including under OR or NOT.
    pub fn from_node(node: &QueryNodeRef) -> Option<Self> {
        let mut fields = Vec::new();
        let root = Expression::prepare(node, &mut fields)?;
        Some(Self { root, fields })
    }

    /// Distinct schema indices in first-use order.
    pub fn fields(&self) -> &[usize] {
        &self.fields
    }

    /// Read a scalar by its ordinal in [Self::fields]. Return NaN for a missing
    /// value so that the range fails before any enclosing negation is applied.
    pub fn matches(&self, value: impl Fn(usize) -> f64) -> bool {
        self.root.matches(&value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(field: usize) -> Expression {
        Expression::Range(NumericRange {
            field,
            min: -1.,
            max: 2.,
            include_min: false,
            include_max: true,
        })
    }

    #[test]
    fn preserves_bounds_and_negates_missing_values() {
        let predicate = NumericPredicate {
            fields: vec![7, 13, 18],
            root: Expression::All(vec![
                range(0),
                Expression::Any(vec![range(1), Expression::Not(Box::new(range(2)))]),
            ]),
        };
        assert_eq!(predicate.fields(), &[7, 13, 18]);
        assert!(predicate.matches(|i| [2., f64::NAN, f64::NAN][i]));
        assert!(predicate.matches(|i| [2., 1., 2.][i]));
        assert!(!predicate.matches(|i| [-1., 1., f64::NAN][i]));
        assert!(!predicate.matches(|i| [2., f64::NAN, 2.][i]));
    }

    #[test]
    fn stops_after_the_first_matching_branch() {
        let predicate = NumericPredicate {
            fields: vec![1, 2],
            root: Expression::Any(vec![range(0), range(1)]),
        };
        assert!(predicate.matches(|i| [1.][i]));
    }
}
