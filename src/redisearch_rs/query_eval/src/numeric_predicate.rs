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

    fn matches(&self, value: f64) -> bool {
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

/// Read one live document at a time. The provider picks its own column keys
/// and row representation. A key must remain stable while a predicate is bound.
pub trait NumericValues {
    /// A resolved field, such as a column handle or a sorting-vector slot.
    type Column: Copy;

    /// Resolve a schema field once. Return [None] to decline the whole filter.
    fn column(&self, field: usize) -> Option<Self::Column>;

    /// Return [None] for a document that must never match, even under negation.
    /// A live row returns [f64::NAN] for each missing numeric value.
    fn row(&self, id: u64) -> Option<impl Fn(Self::Column) -> f64 + '_>;
}

/// A scalar filter with its schema fields resolved against a [NumericValues] provider.
/// Single ranges and pairs need no expression tree or heap allocation.
pub struct BoundNumericPredicate<C>(Bound<C>);

/// Column keys follow the order of the corresponding ranges or expression ordinals.
enum Bound<C> {
    /// A single comparison.
    Single(NumericRange, C),
    /// A conjunction or disjunction. Stop when the first result equals the last flag.
    Pair(NumericRange, C, NumericRange, C, bool),
    /// Nested expressions have one column per distinct field.
    Complex(NumericPredicate, Vec<C>),
}

impl<C: Copy> BoundNumericPredicate<C> {
    /// Resolve every field before accepting the filter. Callers can reject
    /// ineligible fields in `bind` before looking up the provider's column.
    pub fn from_node(node: &QueryNodeRef, bind: impl Fn(usize) -> Option<C>) -> Option<Self> {
        let pair = |a: NumericRange, b: NumericRange, union| {
            let x = bind(a.field)?;
            let y = if a.field == b.field {
                x
            } else {
                bind(b.field)?
            };
            Some(Bound::Pair(a, x, b, y, union))
        };
        let bound = match SimplePredicate::from_node(node) {
            Some(SimplePredicate::Single(a)) => Bound::Single(a, bind(a.field)?),
            Some(SimplePredicate::And(a, b)) => pair(a, b, false)?,
            Some(SimplePredicate::Or(a, b)) => pair(a, b, true)?,
            None => {
                let expression = NumericPredicate::from_node(node)?;
                let columns = expression
                    .fields()
                    .iter()
                    .copied()
                    .map(bind)
                    .collect::<Option<_>>()?;
                Bound::Complex(expression, columns)
            }
        };
        Some(Self(bound))
    }

    /// Resolve the document once using the provider that supplied the column keys.
    #[inline]
    pub fn matches(&self, values: &impl NumericValues<Column = C>, id: u64) -> bool {
        let Some(read) = values.row(id) else {
            return false;
        };
        match &self.0 {
            Bound::Single(a, x) => a.matches(read(*x)),
            Bound::Pair(a, x, b, y, union) => {
                let first = read(*x);
                let hit = a.matches(first);
                if hit == *union {
                    hit
                } else {
                    b.matches(if a.field == b.field { first } else { read(*y) })
                }
            }
            Bound::Complex(expression, columns) => expression.matches(|ordinal| {
                read(
                    *columns
                        .get(ordinal)
                        .expect("every predicate field is bound"),
                )
            }),
        }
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
