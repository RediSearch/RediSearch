/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Relations between search results that must hold whatever the data:
//!
//! - equivalence: the same query on the same index returns the same result;
//! - twin: the same query on two indexes with equal [`Key`]s does too;
//! - partition: `q p` and `q -p` add up to `q`.
//!
//! Results are compared only within one comparison window, which opens at a
//! settle that completed and closes at the next step that can change
//! results; no such step may run while either search is in flight. `DEBUG
//! RELOAD` must not change results, but the index is rebuilding afterwards,
//! so a window opens only at the next settle. Unless a query that times out
//! fails, a slow search returns partial results, so no rule applies; nor
//! does one after a configuration parameter the model does not follow was
//! set, such as the default dialect.

use std::collections::BTreeSet;
use std::hash::{DefaultHasher, Hash, Hasher};

use procfuzz::system::{Notes, Step, in_completion_order};
use procfuzz_redis::resp::{Bytes, Value};

use crate::RediSearch;
use crate::effect::Effect;
use crate::op::{Action, Op, Query, QueryOptions};
use crate::state::{Key, comparable};

/// RediSearch's default stopwords.
const STOPWORDS: [&str; 33] = [
    "a", "is", "the", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into",
    "it", "no", "not", "of", "on", "or", "such", "that", "their", "then", "there", "these", "they",
    "this", "to", "was", "will", "with",
];

struct SearchResult<'a> {
    /// The step it is the reply of.
    at: usize,
    window: u32,
    index: &'a Bytes,
    key: Option<Key>,
    query: &'a Query,
    options: &'a QueryOptions,
    total: i64,
    /// Present when the reply listed every match.
    keys: Option<BTreeSet<Bytes>>,
}

/// A rule a run broke: its finding's key, and the steps whose replies broke
/// it.
pub struct Broken {
    pub key: String,
    pub steps: Compared,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compared {
    /// Two searches that must return the same documents.
    Same(usize, usize),
    /// `q`, `q p`, and `q -p`, whose totals must add up.
    Partition {
        whole: usize,
        part: usize,
        rest: usize,
    },
}

pub fn check(model: &RediSearch, ops: &[Op], steps: &[Step<Value>], notes: &mut Notes) {
    in_completion_order(model, ops, steps, |at, state| {
        let Action::Query {
            index,
            query,
            options,
        } = &ops[at].action
        else {
            return;
        };
        let Some(schema) = state.indexes.get(index).and_then(Option::as_ref) else {
            return;
        };
        let Some((total, _)) = steps[at].reply.as_ref().and_then(search_result) else {
            return;
        };
        let mut hash = DefaultHasher::new();
        (
            std::mem::discriminant(query),
            matches!(query, Query::Prefix { field: Some(_), .. }),
            has_prefix(query),
            schema.on,
            options.dialect.unwrap_or(1).min(4),
            total.clamp(0, 2),
        )
            .hash(&mut hash);
        notes.saw("search", hash.finish());
    });
    let broken = comparisons(model, ops, steps, |rule, query, total| {
        let mut hash = DefaultHasher::new();
        key(rule, query).hash(&mut hash);
        total.clamp(0, 2).hash(&mut hash);
        notes.saw("oracle", hash.finish());
    });
    for broken in broken {
        notes.fail("logic", broken.key);
    }
}

/// Every rule the run broke.
pub fn broken(model: &RediSearch, ops: &[Op], steps: &[Step<Value>]) -> Vec<Broken> {
    comparisons(model, ops, steps, |_, _, _| {})
}

fn comparisons(
    model: &RediSearch,
    ops: &[Op],
    steps: &[Step<Value>],
    mut checked: impl FnMut(&str, &Query, i64),
) -> Vec<Broken> {
    let mut broken = Vec::new();
    let results = comparable_results(model, ops, steps);
    for result in &results {
        checked("ready", result.query, result.total);
    }
    for (i, a) in results.iter().enumerate() {
        for b in &results[i + 1..] {
            if a.window != b.window || a.query != b.query || a.options != b.options {
                continue;
            }
            let rule = if a.index == b.index {
                "equivalence"
            } else if a.key.is_some() && a.key == b.key {
                "twin"
            } else {
                continue;
            };
            checked(rule, a.query, a.total);
            let keys_differ = matches!((&a.keys, &b.keys), (Some(x), Some(y)) if x != y);
            if a.total != b.total || keys_differ {
                broken.push(Broken {
                    key: key(rule, a.query),
                    steps: Compared::Same(a.at, b.at),
                });
            }
        }
    }
    for whole in &results {
        let parts: Vec<(&Query, bool, &SearchResult)> = results
            .iter()
            .filter(|r| {
                r.window == whole.window && r.index == whole.index && r.options == whole.options
            })
            .filter_map(|r| {
                let (rest, part, negated) = split(r.query)?;
                (rest == whole.query).then_some((part, negated, r))
            })
            .collect();
        for &(part, _, with) in parts.iter().filter(|(_, negated, _)| !negated) {
            let checkable = !vanishes(whole.query)
                && !vanishes(part)
                && known_fields(whole.query, &whole.key)
                && known_fields(part, &whole.key);
            let complement = parts.iter().find(|(p, negated, _)| *negated && *p == part);
            if checkable && let Some(&(_, _, without)) = complement {
                checked("partition", whole.query, whole.total);
                if with.total + without.total != whole.total {
                    broken.push(Broken {
                        key: key("partition", whole.query),
                        steps: Compared::Partition {
                            whole: whole.at,
                            part: with.at,
                            rest: without.at,
                        },
                    });
                }
            }
        }
    }
    broken
}

/// `q p` is `(q, p, false)` and `q -p` is `(q, p, true)`; a lone `p` or `-p`
/// splits `*`.
fn split(query: &Query) -> Option<(&Query, &Query, bool)> {
    const ALL: &Query = &Query::All;
    let (rest, part) = match query {
        Query::And(children) => match children.as_slice() {
            [rest, part] => (rest, part),
            _ => return None,
        },
        part => (ALL, part),
    };
    Some(match part {
        Query::Not(p) => (rest, &**p, true),
        p => (rest, p, false),
    })
}

/// Names the query's structure without its values, so one bug reached
/// through different terms keeps one finding.
fn key(rule: &str, query: &Query) -> String {
    fn shape(query: &Query) -> String {
        let group = |name, children: &[Query]| {
            let inner: Vec<String> = children.iter().map(shape).collect();
            format!("{name}({})", inner.join(","))
        };
        match query {
            Query::All => "all".into(),
            Query::Term(_) => "term".into(),
            Query::InField { .. } => "in_field".into(),
            Query::Prefix { field: Some(_), .. } => "field_prefix".into(),
            Query::Prefix { field: None, .. } => "prefix".into(),
            Query::Tag { .. } => "tag".into(),
            Query::Range { .. } => "range".into(),
            Query::And(children) => group("and", children),
            Query::Or(children) => group("or", children),
            Query::Not(child) => format!("not({})", shape(child)),
            Query::Knn { filter, .. } => format!("knn({})", shape(filter)),
        }
    }
    format!("{rule}:{}", shape(query))
}

fn has_prefix(query: &Query) -> bool {
    match query {
        Query::Prefix { .. } => true,
        Query::And(children) | Query::Or(children) => children.iter().any(has_prefix),
        Query::Not(child) | Query::Knn { filter: child, .. } => has_prefix(child),
        _ => false,
    }
}

/// Whether a term can drop out of its group: an empty term, a stopword, or
/// one the tokenizer splits. Then `q p` and `q -p` are both `q`.
fn vanishes(query: &Query) -> bool {
    match query {
        Query::Term(term) | Query::InField { term, .. } => {
            let term = term.as_slice();
            term.is_empty()
                || term
                    .iter()
                    .any(|&b| b.is_ascii() && !(b.is_ascii_alphanumeric() || b == b'_'))
                || STOPWORDS
                    .iter()
                    .any(|w| term.eq_ignore_ascii_case(w.as_bytes()))
        }
        Query::Prefix { .. } => true,
        Query::And(children) | Query::Or(children) => children.iter().any(vanishes),
        Query::Not(child) | Query::Knn { filter: child, .. } => vanishes(child),
        Query::All | Query::Tag { .. } | Query::Range { .. } => false,
    }
}

/// Dialect 1 drops a clause on an unknown field instead of failing.
fn known_fields(query: &Query, key: &Option<Key>) -> bool {
    let Some((_, _, fields)) = key else {
        return false;
    };
    let known = |field: &Bytes| fields.iter().any(|(name, _)| name == field);
    match query {
        Query::InField { field, .. } | Query::Tag { field, .. } | Query::Range { field, .. } => {
            known(field)
        }
        Query::Prefix { field, .. } => field.as_ref().is_none_or(known),
        Query::Knn { filter, field, .. } => known(field) && known_fields(filter, key),
        Query::And(children) | Query::Or(children) => {
            children.iter().all(|child| known_fields(child, key))
        }
        Query::Not(child) => known_fields(child, key),
        Query::All | Query::Term(_) => true,
    }
}

/// Exact `FT.SEARCH` results inside a comparison window, each with the key
/// of its index as the commands the server accepted left it. None under the
/// default timeout policy, which returns partial results.
fn comparable_results<'a>(
    model: &RediSearch,
    ops: &'a [Op],
    steps: &[Step<Value>],
) -> Vec<SearchResult<'a>> {
    // A step that never completed may still have changed results.
    let effects: Vec<Effect> = ops
        .iter()
        .zip(steps)
        .map(|(op, step)| match op.action {
            Action::Settle => Effect::Reads,
            _ if step.done.is_none() => Effect::Writes,
            ref action => action.effect(),
        })
        .collect();
    let mut window = 0;
    let mut open = false;
    let mut results = Vec::new();
    in_completion_order(model, ops, steps, |at, state| {
        let step = &steps[at];
        match (&ops[at].action, effects[at]) {
            (Action::Settle, _) => open = true,
            (_, Effect::Reads) => {}
            (_, Effect::Rebuilds) => open = false,
            (_, Effect::Writes) => {
                window += 1;
                open = false;
            }
        }
        let done = step.done.expect("completed");
        // A write may run any time between its send and its reply.
        let undisturbed = steps.iter().zip(&effects).all(|(other, effect)| {
            *effect == Effect::Reads
                || other.sent >= done
                || other.done.is_some_and(|other_done| other_done <= step.sent)
        });
        if let Action::Query {
            index,
            query,
            options,
        } = &ops[at].action
            && state.exact()
            && open
            && undisturbed
            && comparable(query, options)
            && let Some((total, keys)) = step.reply.as_ref().and_then(search_result)
        {
            results.push(SearchResult {
                at,
                window,
                index,
                key: state.key(index),
                query,
                options,
                total,
                keys,
            });
        }
    });
    results
}

/// `FT.SEARCH` replies `[total, key, fields?, key, fields?, …]`.
fn search_result(reply: &Value) -> Option<(i64, Option<BTreeSet<Bytes>>)> {
    let Value::Array(items) = reply else {
        return None;
    };
    let (Value::Int(total), rest) = items.split_first()? else {
        return None;
    };
    let keys: BTreeSet<Bytes> = rest
        .iter()
        .filter_map(|item| match item {
            Value::Bulk(key) => Some(key.clone()),
            _ => None,
        })
        .collect();
    let complete = usize::try_from(*total).is_ok_and(|total| total == keys.len());
    Some((*total, complete.then_some(keys)))
}
