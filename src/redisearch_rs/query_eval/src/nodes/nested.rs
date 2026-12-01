/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Evaluation of `QN_NESTED` query nodes: a `@field:( … )` group on a NESTED field.
//!
//! Each disjunct scans the shared tuple index under the spec read lock. Matching IDs from
//! every branch are merged before constructing an owned, sorted ID-list iterator. The iterator
//! retains no references to tuple keys or nodes when a cursor releases the lock.

use std::ops::Bound;
use std::ptr::NonNull;

use ::query::{QueryNode, WildcardMode};
use inverted_index::NumericFilter;
use nested_index::query::{Clause, Expr, PlanError, Predicate, plan};
use nested_index::{CollectError, LeafPlan, NestedIndex};
use query_error::QueryErrorCode;
use query_types::QueryNodeType;
use rqe_core::FieldIndex;
use rqe_iterators::build_tuple_iterator;
use rqe_iterators::utils::{NoTimeoutChecker, TimeoutChecker, TimeoutContextRequest};

use crate::{Config, Evaluated, QueryEvalContext, QueryNodeMut};

/// Why a group could not be evaluated.
#[derive(Debug, thiserror::Error)]
enum GroupError {
    /// A clause the group does not answer, which the parser only lets through without a spec.
    #[error(
        "only TAG and NUMERIC conditions on the group's sub-fields, with AND, OR and NOT, are \
         supported inside a NESTED group"
    )]
    Unsupported,
    #[error("NESTED numeric range bounds cannot be NaN")]
    InvalidNumericBound,
    /// The inner expression could not be planned.
    #[error("NESTED group: {0}")]
    Plan(#[from] PlanError),
    #[error("NESTED group: {0}")]
    Scan(#[from] CollectError),
    /// A condition on an attribute the index orders after one the group leaves open.
    #[error(
        "NESTED group: a condition on `{attribute}` needs a condition on `{first}`, which INDEX \
         orders before it. Put the constrained attribute first in INDEX, or combine the \
         attributes into one TAG"
    )]
    LaterLevelOnly {
        /// The constrained attribute.
        attribute: String,
        /// The first earlier attribute without a condition.
        first: String,
    },
}

impl GroupError {
    const fn code(&self) -> QueryErrorCode {
        match self {
            Self::Plan(PlanError::TooManyBranches { .. }) => QueryErrorCode::Limit,
            Self::Unsupported | Self::InvalidNumericBound | Self::Plan(_) => QueryErrorCode::Syntax,
            Self::Scan(CollectError::TimedOut) => QueryErrorCode::TimedOut,
            Self::Scan(CollectError::TooManyRanges { .. }) => QueryErrorCode::Limit,
            Self::Scan(CollectError::InvalidBranch | CollectError::LaterLevelOnly { .. })
            | Self::LaterLevelOnly { .. } => QueryErrorCode::Syntax,
        }
    }
}

/// Evaluate one NESTED group: the union of the field's tree leaves its conditions reach.
///
/// The group's conditions resolve to key intervals of the field's
/// [`TupleRangeTree`](numeric_range_tree::TupleRangeTree), and each leaf they reach is read
/// by the same leaf iterator as a NUMERIC range, through a filter for a leaf they cover only
/// in part. A `$as` alias loads the value of the first matching record the iterator meets,
/// through the same decorator as a NUMERIC clause's.
pub(crate) fn eval<'index>(
    ctx: &'index mut QueryEvalContext,
    mut node: QueryNodeMut<'_>,
    field_index: FieldIndex,
    config: Config,
) -> Option<Evaluated<'index>> {
    let request = crate::index_load::reserve(ctx, &node)?;
    let spec = ctx.spec();
    assert!(
        field_index < spec.numFields,
        "field_index must be within the spec's current field count"
    );
    // SAFETY: `field_index` is within `spec.numFields` (checked above), so this
    // stays within the bounds of the `numFields`-sized array `spec.fields` points to.
    let field_ptr = NonNull::new(unsafe { spec.fields.add(field_index as usize) })
        .expect("a spec with fields has a field array");
    // SAFETY: `field_ptr` points into the live spec's field array, which the
    // query's spec read lock keeps alive and unmodified throughout evaluation.
    // Going through the raw pointer detaches the borrow from `ctx`.
    let field = unsafe { field_ptr.as_ref() };
    // The parser only builds a group on a NESTED field.
    assert!(
        field.types() & ffi::FieldType_INDEXFLD_T_NESTED != 0,
        "a nested node must reference a NESTED field"
    );
    // SAFETY: the field is NESTED, so `nestedOpts` is the active union member.
    let opts = unsafe { &field.__bindgen_anon_1.nestedOpts };
    let def = NonNull::new(opts.def).expect("a NESTED field has its definition");
    // SAFETY: the definition is built with the field and freed with it, so it lives as long as
    // the spec the query holds.
    let def = unsafe { def.as_ref() };
    // A field whose index could not be built matches nothing.
    let index_ptr = NonNull::new(opts.nestedIndex.cast::<NestedIndex>())?;
    // SAFETY: the index belongs to the field; the query's spec read lock keeps it
    // alive and excludes writers during evaluation.
    let index = unsafe { index_ptr.as_ref() };

    let planned = match NonNull::new(ctx.sctx().limits) {
        Some(limits) => {
            // SAFETY: the request owns its limits at a stable address and outlives evaluation.
            // The checker is dropped when `plan_group` returns, before the request can start
            // another execution cycle, so no source change or deadline write overlaps a probe.
            let mut timeout =
                unsafe { TimeoutContextRequest::new(limits, WALK_TIMEOUT_GRANULARITY) };
            plan_group(index, def, &mut node, config, &mut timeout)
        }
        None => plan_group(index, def, &mut node, config, &mut NoTimeoutChecker),
    };
    let plan = match planned {
        Ok(plan) => plan,
        Err(err) => {
            ctx.status().set_error(err.code(), &err.to_string());
            return None;
        }
    };
    if plan.truncated {
        ctx.status()
            .warnings_mut()
            .set_reached_max_prefix_expansions();
    }
    // The tree as its owner holds it, never through a reference a writer's `&mut` would
    // invalidate, as the leaf iterators' revalidation requires.
    let tree = NestedIndex::tree_ptr(index_ptr);
    // SAFETY: (1) the field owns the index, so the tree lives as long as the spec, and the
    // revalidation protocol only lets the tree be written while the iterators are parked across
    // a lock release; `tree` comes from the owner's pointer. (2) The plan's nodes were found in
    // this tree under the same read lock.
    let it = unsafe {
        build_tuple_iterator(
            tree,
            plan.leaves,
            config.min_union_iter_heap,
            node.opts().weight,
        )
    }?;
    // JSON nested fields have no per-field TTL. The ordinary result processor checks the
    // parent metadata for deletion and expiration when it consumes each ID.
    Some(crate::index_load::decorate(
        ctx,
        request,
        Evaluated::RustCompound(it),
    ))
}

/// Number of dictionary paths visited between reads of the request clock.
const WALK_TIMEOUT_GRANULARITY: u32 = 100;

/// Translate the group under `node` and plan the leaves it reads.
fn plan_group(
    index: &NestedIndex,
    def: &ffi::NestedDef,
    node: &mut QueryNodeMut<'_>,
    config: Config,
    timeout: &mut impl TimeoutChecker,
) -> Result<LeafPlan, GroupError> {
    debug_assert_eq!(node.num_children(), 1, "a group has one inner expression");
    let inner = translate(node.child_mut(0), def, config.min_term_prefix as usize)?;
    let branches = plan(index, &inner.borrowed(), config.nested_limits.max_branches)?;
    index
        .plan_leaves(&branches, config.max_prefix_expansions, timeout)
        .map_err(|e| match e {
            CollectError::LaterLevelOnly { level, free } => GroupError::LaterLevelOnly {
                attribute: level_name(def, level),
                first: level_name(def, free),
            },
            e => GroupError::Scan(e),
        })
}

/// The name of the attribute on level `level` of `INDEX`.
fn level_name(def: &ffi::NestedDef, level: usize) -> String {
    let sub_field = def.levels[level];
    let name = def.subFields[usize::from(sub_field)].name;
    if name.is_null() {
        return format!("#{}", level + 1);
    }
    // SAFETY: a sub-field's name is a NUL-terminated string the definition owns, and the
    // definition outlives the query.
    unsafe { std::ffi::CStr::from_ptr(name) }
        .to_string_lossy()
        .into_owned()
}

/// A group's inner expression, with its tag values copied out of the query nodes.
///
/// The values cannot be borrowed instead: a payload read from a [`QueryNodeMut`] borrows that
/// node's view, which lives only while its parent is reborrowed for it, so no borrow outlives the
/// walk on to the next sibling.
enum Owned {
    Tags {
        level: usize,
        values: Vec<Vec<u8>>,
    },
    Prefix {
        level: usize,
        prefix: Vec<u8>,
    },
    Range {
        level: usize,
        start: Bound<f64>,
        end: Bound<f64>,
    },
    And(Vec<Owned>),
    Or(Vec<Owned>),
    Not(Box<Owned>),
}

impl Owned {
    fn borrowed(&self) -> Expr<'_> {
        let clause = |level: usize, predicate| Expr::Clause(Clause { level, predicate });
        match self {
            Self::Tags { level, values } => clause(
                *level,
                Predicate::TagIn(values.iter().map(Vec::as_slice).collect()),
            ),
            Self::Prefix { level, prefix } => clause(*level, Predicate::TagPrefix(prefix)),
            Self::Range { level, start, end } => clause(
                *level,
                Predicate::Range {
                    start: *start,
                    end: *end,
                },
            ),
            Self::And(children) => Expr::And(children.iter().map(Self::borrowed).collect()),
            Self::Or(children) => Expr::Or(children.iter().map(Self::borrowed).collect()),
            Self::Not(child) => Expr::Not(Box::new(child.borrowed())),
        }
    }
}

/// The level of `INDEX` that sub-field `sub_field` is.
fn level_of(def: &ffi::NestedDef, sub_field: u8) -> Result<usize, GroupError> {
    def.levels[..usize::from(def.numLevels)]
        .iter()
        .position(|&level| level == sub_field)
        .ok_or(GroupError::Unsupported)
}

/// The lower end of a numeric filter: unbounded only for an included `-inf`, which every value
/// is above. An excluded `-inf` still leaves out an element whose value is `-inf`.
fn start_of(nf: &NumericFilter) -> Bound<f64> {
    match (nf.min == f64::NEG_INFINITY, nf.min_inclusive) {
        (true, true) => Bound::Unbounded,
        (_, true) => Bound::Included(nf.min),
        (_, false) => Bound::Excluded(nf.min),
    }
}

/// The upper end of a numeric filter, as in [`start_of`].
fn end_of(nf: &NumericFilter) -> Bound<f64> {
    match (nf.max == f64::INFINITY, nf.max_inclusive) {
        (true, true) => Bound::Unbounded,
        (_, true) => Bound::Included(nf.max),
        (_, false) => Bound::Excluded(nf.max),
    }
}

/// Translates the inner expression of a group, normalising its tag values as the sub-fields
/// store them.
///
/// A prefix shorter than `min_term_prefix` matches nothing, as a top-level tag prefix does.
fn translate(
    mut node: QueryNodeMut<'_>,
    def: &ffi::NestedDef,
    min_term_prefix: usize,
) -> Result<Owned, GroupError> {
    enum Kind {
        And,
        Or,
        Not,
        Nothing,
        Tag(u8),
        Range(u8, Bound<f64>, Bound<f64>),
    }
    let kind = match node.as_enum() {
        QueryNode::Phrase { exact: false } => Kind::And,
        QueryNode::Union => Kind::Or,
        QueryNode::Not => Kind::Not,
        // A clause that is only stopwords.
        QueryNode::Null => Kind::Nothing,
        QueryNode::Tag {
            sub_field: Some(sub_field),
            ..
        } => Kind::Tag(sub_field),
        QueryNode::Numeric {
            nf,
            sub_field: Some(sub_field),
        } if nf.is_numeric_filter() => {
            if nf.min.is_nan() || nf.max.is_nan() {
                return Err(GroupError::InvalidNumericBound);
            }
            Kind::Range(sub_field, start_of(nf), end_of(nf))
        }
        _ => return Err(GroupError::Unsupported),
    };
    let children = |node: &mut QueryNodeMut<'_>| -> Result<Vec<Owned>, GroupError> {
        (0..node.num_children())
            .map(|i| translate(node.child_mut(i), def, min_term_prefix))
            .collect()
    };
    Ok(match kind {
        Kind::And => Owned::And(children(&mut node)?),
        Kind::Or => Owned::Or(children(&mut node)?),
        Kind::Not => Owned::Not(Box::new(
            children(&mut node)?
                .pop()
                .expect("a NOT node has one child"),
        )),
        Kind::Nothing => Owned::Or(Vec::new()),
        Kind::Range(sub_field, start, end) => Owned::Range {
            level: level_of(def, sub_field)?,
            start,
            end,
        },
        Kind::Tag(sub_field) => {
            let level = level_of(def, sub_field)?;
            let case_sensitive = def.subFields[usize::from(sub_field)].caseSensitive;
            let mut values = Vec::new();
            let mut alternatives = Vec::new();
            for i in 0..node.num_children() {
                let mut child = node.child_mut(i);
                match child.node_type() {
                    QueryNodeType::Token => {
                        // SAFETY: invariant (5) of `QueryNodeMut::new` extends the token string
                        // requirements to the token children of a tag node.
                        let mut tok = unsafe { child.token_node_mut() }
                            .expect("a tag token child must carry a token");
                        // SAFETY: invariant (5) of `QueryNodeMut::new` puts this token in the
                        // module allocator whenever the sub-field is case-insensitive.
                        unsafe { tok.normalize_tag(case_sensitive) };
                        values.push(token_bytes(&tok.as_ref())?);
                    }
                    QueryNodeType::Phrase => {
                        // `{multi word}`: one value, its words joined by a space.
                        let mut value = Vec::new();
                        for j in 0..child.num_children() {
                            let mut term = child.child_mut(j);
                            // SAFETY: as for a token child, invariant (5) of
                            // `QueryNodeMut::new` covers a tag phrase's terms.
                            let mut tok =
                                unsafe { term.token_node_mut() }.ok_or(GroupError::Unsupported)?;
                            // SAFETY: as above.
                            unsafe { tok.normalize_tag(case_sensitive) };
                            if j != 0 {
                                value.push(b' ');
                            }
                            value.extend(token_bytes(&tok.as_ref())?);
                        }
                        values.push(value);
                    }
                    QueryNodeType::Prefix => {
                        let mode = match child.as_enum() {
                            QueryNode::Prefix { mode, .. } => mode,
                            _ => unreachable!("the node type is Prefix"),
                        };
                        if !matches!(mode, WildcardMode::Prefix) {
                            return Err(GroupError::Unsupported);
                        }
                        let mut tok = child
                            .token_mut()
                            .expect("a tag prefix child must carry a token");
                        // SAFETY: invariant (5) of `QueryNodeMut::new`, as for a token child.
                        unsafe { tok.normalize_tag(case_sensitive) };
                        let tok = tok.as_ref();
                        if tok.len() >= min_term_prefix {
                            alternatives.push(Owned::Prefix {
                                level,
                                prefix: token_bytes(&tok)?,
                            });
                        }
                    }
                    _ => return Err(GroupError::Unsupported),
                }
            }
            if !values.is_empty() {
                alternatives.push(Owned::Tags { level, values });
            }
            // With every prefix too short and no value, the empty OR: nothing.
            if alternatives.len() == 1 {
                alternatives.pop().expect("one alternative")
            } else {
                Owned::Or(alternatives)
            }
        }
    })
}

fn token_bytes<const NUL_TERMINATED: bool>(
    tok: &rs_token::RSTokenRef<'_, NUL_TERMINATED>,
) -> Result<Vec<u8>, GroupError> {
    tok.as_bytes()
        .map(<[u8]>::to_vec)
        .ok_or(GroupError::Unsupported)
}
