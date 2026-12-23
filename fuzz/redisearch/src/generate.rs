/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Ops that make sense after what the ops before them set up. Every name an
//! op uses, such as an index or a cursor slot, comes from the state.

use procfuzz::draw::Draw;
use procfuzz::model::Made;
use procfuzz_redis::resp::{Argv, Bytes, argv};

use crate::effect::DEBUG;
use crate::op::{
    Action, Algorithm, Bound, CursorSlot, DataType, Field, FieldKind, Metric, Op, Query,
    QueryOptions, key, number, value, vector, word, write,
};
use crate::state::{Schema, Search, State};

const CONNS: u64 = 3;
const CURSOR_SLOTS: u64 = 2;
const MOST_CURSOR_COUNT: u64 = 10;
const MOST_POPULATE_BITS: u64 = 9;
/// Lists every match of a comparable search.
const COMPARABLE_LIMIT: u32 = 1000;
const VECTOR_DIMS: [u16; 3] = [2, 4, 8];
const KEYS: u64 = 16;
const QUERY_DEPTH: u32 = 2;
const INDEXES: [&str; 3] = ["i0", "i1", "i2"];
const HASH_PREFIXES: [&str; 2] = ["d0:", "d1:"];
const JSON_PREFIXES: [&str; 2] = ["j0:", "j1:"];
const FIELDS: [&str; 5] = ["f0", "f1", "f2", "f3", "f4"];
const PREFIX_WORDS: [&str; 9] = [
    "hell",
    "hello",
    "world",
    "running",
    "runs",
    "red",
    "green",
    "blue",
    "日本語",
];
const SETTINGS: [[&str; 2]; 4] = [
    ["search-on-timeout", "fail"],
    ["search-on-timeout", "return"],
    ["search-workers", "0"],
    ["search-workers", "2"],
];
/// Hooks into background work; `{index}` stands for the index.
const HOOKS: [&[&str]; 5] = [
    &[DEBUG, "GC_FORCEINVOKE", "{index}"],
    &[DEBUG, "GC_STOP_SCHEDULE", "{index}"],
    &[DEBUG, "BG_SCAN_CONTROLLER", "SET_PAUSE_BEFORE_SCAN", "true"],
    &[DEBUG, "BG_SCAN_CONTROLLER", "SET_BG_INDEX_RESUME"],
    &["DEBUG", "RELOAD"],
];

pub fn next(state: &State, draw: &mut Draw) -> Op {
    // The logic rules need a query that times out to fail.
    if !state.fails_on_timeout && draw.one_in(4) {
        return Op::new(Action::command(&[
            "CONFIG",
            "SET",
            SETTINGS[0][0],
            SETTINGS[0][1],
        ]));
    }
    if state.paused && draw.one_in(3) {
        return Op::new(Action::command(&[DEBUG, "WORKERS", "RESUME"]));
    }
    if let Some(comparable) = &state.comparable
        && let Some(schema) = state
            .indexes
            .get(&comparable.index)
            .and_then(Option::as_ref)
        && draw.one_in(2)
    {
        return Op::new(related(state, comparable, schema, draw));
    }
    let indexes: Vec<(&Bytes, &Schema)> = state
        .indexes
        .iter()
        .filter_map(|(name, schema)| schema.as_ref().map(|schema| (name, schema)))
        .collect();
    let Some(&(name, schema)) = draw.pick(&indexes) else {
        return Op::new(create(state, draw));
    };
    let action = match draw.below(21) {
        0 => Action::Settle,
        1..=6 => write_key(state, schema, draw),
        7 => Action::Populate {
            on: schema.on,
            prefix: schema.prefix.clone(),
            fields: schema.fields.clone(),
            n: 1 << draw.below(MOST_POPULATE_BITS + 1) | u32::from(draw.one_in(2)),
            seed: draw.below(u64::MAX),
        },
        8..=11 => {
            let options = if draw.one_in(2) {
                comparable_options(draw)
            } else {
                options(draw)
            };
            Action::Query {
                index: name.clone(),
                query: query(schema, draw, QUERY_DEPTH),
                options,
            }
        }
        12 => aggregate(name, schema, state.paused, draw),
        13 => {
            let slots: Vec<u8> = state.cursors.keys().copied().collect();
            match draw.pick(&slots).copied() {
                Some(slot) if draw.one_in(5) => Action::CursorDel { slot },
                Some(slot) => Action::CursorRead {
                    slot,
                    count: draw
                        .one_in(2)
                        .then(|| small(draw.between(1, MOST_CURSOR_COUNT))),
                },
                None => aggregate(name, schema, state.paused, draw),
            }
        }
        14 => {
            let key = key(&schema.prefix, key_number(state, &schema.prefix, draw));
            Action::Command {
                argv: vec!["DEL".into(), key],
            }
        }
        15 => create(state, draw),
        16 => {
            let mut drop = vec!["FT.DROPINDEX".into(), name.clone()];
            if draw.one_in(2) {
                drop.push("DD".into());
            }
            Action::Command { argv: drop }
        }
        17 if !state.workers_off && !state.paused => Action::command(&[DEBUG, "WORKERS", "PAUSE"]),
        17 => {
            let unused = FIELDS
                .iter()
                .find(|&&f| schema.fields.iter().all(|s| s.name != f.into()));
            Action::Alter {
                index: name.clone(),
                on: schema.on,
                field: field(unused.unwrap_or(&FIELDS[0]), draw),
            }
        }
        18 => {
            let [name, value] = SETTINGS[draw.index(SETTINGS.len())];
            Action::command(&["CONFIG", "SET", name, value])
        }
        _ => {
            let hook = HOOKS[draw.index(HOOKS.len())];
            let argv = hook
                .iter()
                .map(|&word| match word {
                    "{index}" => name.clone(),
                    word => word.into(),
                })
                .collect();
            Action::Command { argv }
        }
    };
    let searches = matches!(action, Action::Query { .. } | Action::Aggregate { .. });
    let conn = if draw.one_in(2) {
        tiny(draw.below(CONNS))
    } else {
        0
    };
    Op {
        conn,
        // A search waits on paused workers, so awaiting it would stall the
        // program.
        defer: (searches && state.paused) || draw.one_in(8),
        action,
    }
}

/// Change a value in a recorded command while preserving its names and grammar.
pub fn edit_command(op: &Op, donor: &[Made<Op>], draw: &mut Draw) -> Option<Op> {
    let Action::Command { argv } = &op.action else {
        return None;
    };
    let name = String::from_utf8_lossy(argv.first()?.as_slice()).to_ascii_uppercase();
    let mut slots = Vec::new();
    let after = |keyword: &[u8]| {
        argv.iter()
            .position(|arg| arg.as_slice().eq_ignore_ascii_case(keyword))
            .map(|at| at + 1)
            .filter(|&at| at < argv.len())
    };
    match name.as_str() {
        "FT.HYBRID" => {
            for keyword in [b"SEARCH".as_slice(), b"KNN", b"K"] {
                if let Some(at) = after(keyword) {
                    slots.push((at, keyword != b"SEARCH"));
                }
            }
        }
        "FT.PROFILE" => slots.extend(after(b"QUERY").map(|at| (at, false))),
        "FT.SEARCH" | "FT.AGGREGATE" | "FT.SPELLCHECK" | "FT.SUGGET" | "FT.SUGDEL" => {
            if argv.len() > 2 {
                slots.push((2, false));
            }
        }
        "FT.SUGADD" if argv.len() > 3 => slots.extend([(2, false), (3, true)]),
        "FT.SYNUPDATE" => {
            slots.extend((3..argv.len()).map(|at| (at, false)));
        }
        "FT.DICTADD" => slots.extend((2..argv.len()).map(|at| (at, false))),
        "HSET" => {
            slots.extend(
                (3..argv.len())
                    .step_by(2)
                    .filter(|&at| {
                        argv[at]
                            .as_slice()
                            .iter()
                            .all(|b| b.is_ascii_graphic() || *b == b' ')
                    })
                    .map(|at| {
                        let numeric = std::str::from_utf8(argv[at].as_slice())
                            .ok()
                            .is_some_and(|value| value.parse::<f64>().is_ok());
                        (at, numeric)
                    }),
            );
        }
        _ => return None,
    }
    let &(at, numeric) = draw.pick(&slots)?;
    let prefix = argv[at].as_slice().len() > 1 && argv[at].as_slice().ends_with(b"*");
    let field_prefix = argv[at]
        .as_slice()
        .starts_with(b"@")
        .then(|| argv[at].as_slice())
        .and_then(|query| query.iter().position(|&b| b == b':').map(|i| &query[..=i]));
    let alternatives: Vec<&Bytes> = donor
        .iter()
        .filter_map(|made| match &made.op.action {
            Action::Command { argv: other }
                if other
                    .first()
                    .is_some_and(|verb| verb.as_slice().eq_ignore_ascii_case(name.as_bytes()))
                    && (at == 2 || other.get(at - 1) == argv.get(at - 1)) =>
            {
                other.get(at)
            }
            _ => None,
        })
        .filter(|value| {
            **value != argv[at]
                && (!prefix
                    || (value.as_slice().ends_with(b"*")
                        && field_prefix.is_none_or(|field| value.as_slice().starts_with(field))))
                && (!numeric
                    || std::str::from_utf8(value.as_slice())
                        .ok()
                        .is_some_and(|value| value.parse::<f64>().is_ok()))
        })
        .collect();
    let replacement = if draw.one_in(2) {
        draw.pick(&alternatives).copied().cloned()
    } else {
        None
    };
    let replacement = replacement.unwrap_or_else(|| {
        if numeric {
            draw.between(1, 10).to_string().into()
        } else if prefix {
            let mut term = prefix_term(draw);
            term.0.push(b'*');
            if let Some(field) = field_prefix {
                let mut query = field.to_vec();
                query.extend_from_slice(term.as_slice());
                Bytes(query)
            } else {
                term
            }
        } else {
            word(draw)
        }
    });
    let mut changed = op.clone();
    let Action::Command { argv } = &mut changed.action else {
        unreachable!("recorded command")
    };
    argv[at] = replacement;
    Some(changed)
}

/// A search the logic rules can relate to the last comparable one: the same
/// query again, on the same index or a twin, with a part added, or its
/// complement; or something that should not change its results.
fn related(state: &State, last: &Search, schema: &Schema, draw: &mut Draw) -> Action {
    let search = |index: &Bytes, query: Query| Action::Query {
        index: index.clone(),
        query,
        options: last.options.clone(),
    };
    match draw.below(6) {
        0 => search(&last.index, last.query.clone()),
        1 => search(
            state.twin(&last.index).unwrap_or(&last.index),
            last.query.clone(),
        ),
        2 if last.query != Query::All => search(&last.index, complement(&last.query)),
        2 | 3 => {
            let part = query(schema, draw, 0);
            let refined = match &last.query {
                Query::All => part,
                query => Query::And(vec![query.clone(), part]),
            };
            search(&last.index, refined)
        }
        4 => Action::Settle,
        _ => {
            let mut gc = argv(&[DEBUG, "GC_FORCEINVOKE"]);
            gc.push(last.index.clone());
            Action::Command { argv: gc }
        }
    }
}

/// `q -p` for `q p`, and `-q` for a lone `q`: with the original, either
/// splits what is left without the part.
fn complement(query: &Query) -> Query {
    let negate = |query: &Query| match query {
        Query::Not(inner) => (**inner).clone(),
        query => Query::Not(Box::new(query.clone())),
    };
    match query {
        Query::And(children) if children.len() == 2 => {
            Query::And(vec![children[0].clone(), negate(&children[1])])
        }
        query => negate(query),
    }
}

/// A new index, or a third of the time a twin of an existing one with
/// `SORTABLE` drawn afresh.
fn create(state: &State, draw: &mut Draw) -> Action {
    let unused: Vec<&str> = INDEXES
        .iter()
        .copied()
        .filter(|&name| !state.indexes.contains_key(&name.into()))
        .collect();
    let index: Bytes = (*draw.pick(&unused).unwrap_or_else(|| &INDEXES[0])).into();
    let schemas: Vec<&Schema> = state.indexes.values().filter_map(Option::as_ref).collect();
    if let Some(original) = draw.pick(&schemas)
        && draw.one_in(3)
    {
        return Action::Create {
            index,
            on: original.on,
            prefix: original.prefix.clone(),
            fields: original
                .fields
                .iter()
                .map(|f| Field {
                    sortable: sortable(&f.kind, draw),
                    ..f.clone()
                })
                .collect(),
        };
    }
    let (on, prefixes) = if draw.one_in(3) {
        (DataType::Json, JSON_PREFIXES)
    } else {
        (DataType::Hash, HASH_PREFIXES)
    };
    let prefix = prefixes[draw.index(prefixes.len())].into();
    let mut names = FIELDS.to_vec();
    let count = draw.between(1, 4);
    let fields = (0..count)
        .map(|_| {
            let name = names.remove(draw.index(names.len()));
            field(name, draw)
        })
        .collect();
    Action::Create {
        index,
        on,
        prefix,
        fields,
    }
}

fn field(name: &str, draw: &mut Draw) -> Field {
    let kind = match draw.below(5) {
        0 => FieldKind::Text,
        1 => FieldKind::Numeric,
        2 => FieldKind::Tag,
        3 => FieldKind::Geo,
        _ => FieldKind::Vector {
            algorithm: [Algorithm::Flat, Algorithm::Hnsw][draw.index(2)],
            dim: VECTOR_DIMS[draw.index(VECTOR_DIMS.len())],
            metric: [Metric::L2, Metric::Ip, Metric::Cosine][draw.index(3)],
        },
    };
    Field {
        name: name.into(),
        sortable: sortable(&kind, draw),
        kind,
    }
}

fn sortable(kind: &FieldKind, draw: &mut Draw) -> bool {
    matches!(kind, FieldKind::Text | FieldKind::Numeric | FieldKind::Tag) && draw.one_in(4)
}

fn aggregate(index: &Bytes, schema: &Schema, paused: bool, draw: &mut Draw) -> Action {
    Action::Aggregate {
        index: index.clone(),
        query: query(schema, draw, QUERY_DEPTH),
        pipeline: pipeline(schema, draw),
        cursor: (!paused && draw.one_in(3)).then(|| CursorSlot {
            slot: tiny(draw.below(CURSOR_SLOTS)),
            count: small(draw.between(1, MOST_CURSOR_COUNT)),
        }),
    }
}

/// Aggregation steps in a fixed order. After `GROUPBY` only its key and
/// `count` remain to sort by.
fn pipeline(schema: &Schema, draw: &mut Draw) -> Argv {
    let reference = |field: &Field| format!("@{}", String::from_utf8_lossy(field.name.as_slice()));
    let any = draw.pick(&schema.fields).map(reference);
    let numeric: Vec<&Field> = schema
        .fields
        .iter()
        .filter(|f| f.kind == FieldKind::Numeric)
        .collect();
    let numeric = draw.pick(&numeric).map(|field| reference(field));
    let mut steps = Vec::new();
    if let Some(numeric) = &numeric {
        if draw.one_in(3) {
            steps.extend(argv(&["APPLY", &format!("{numeric} * 2"), "AS", "doubled"]));
        }
        if draw.one_in(3) {
            let bound = number(draw);
            steps.extend(argv(&["FILTER", &format!("{numeric} > {bound}")]));
        }
    }
    let mut sort_key = any.clone();
    if let Some(any) = &any
        && draw.one_in(3)
    {
        steps.extend(argv(&["GROUPBY", "1", any, "REDUCE", "COUNT", "0", "AS"]));
        steps.push("count".into());
        sort_key = Some("@count".into());
    }
    if let Some(sort_key) = sort_key
        && draw.one_in(3)
    {
        let order = if draw.one_in(2) { "DESC" } else { "ASC" };
        steps.extend(argv(&["SORTBY", "2", &sort_key, order]));
    }
    if draw.one_in(3) {
        steps.extend(argv(&["LIMIT", "0", &draw.between(1, 19).to_string()]));
    }
    steps
}

/// A write to one key that sets at least one field.
fn write_key(state: &State, schema: &Schema, draw: &mut Draw) -> Action {
    let key = key(&schema.prefix, key_number(state, &schema.prefix, draw));
    let mut values = Vec::new();
    for field in &schema.fields {
        if values.is_empty() || !draw.one_in(4) {
            values.push((field, value(&field.kind, draw)));
        }
    }
    Action::Command {
        argv: write(schema.on, key, &values),
    }
}

/// Prefer small keys, but occasionally target the full attempted Populate range.
fn key_number(state: &State, prefix: &Bytes, draw: &mut Draw) -> u32 {
    let n = u64::from(state.populate_ranges.get(prefix).copied().unwrap_or(0)).max(KEYS);
    let range = if n > KEYS && draw.one_in(4) { n } else { KEYS };
    small(draw.below(range))
}

/// `All` and KNN are valid at the root, not inside a group.
fn query(schema: &Schema, draw: &mut Draw, depth: u32) -> Query {
    let field = |kind: FieldKind, draw: &mut Draw| {
        let fields: Vec<&Field> = schema.fields.iter().filter(|f| f.kind == kind).collect();
        draw.pick(&fields).map(|f| f.name.clone())
    };
    let vector_fields: Vec<_> = schema
        .fields
        .iter()
        .filter_map(|f| match f.kind {
            FieldKind::Vector { dim, .. } => Some((&f.name, dim)),
            _ => None,
        })
        .collect();
    if depth == QUERY_DEPTH && !vector_fields.is_empty() && draw.one_in(3) {
        let &(field, dim) = draw.pick(&vector_fields).expect("nonempty vector fields");
        let filter = if draw.one_in(2) {
            query(schema, draw, depth - 1)
        } else {
            Query::All
        };
        return Query::Knn {
            filter: Box::new(filter),
            field: field.clone(),
            k: small(draw.between(1, 10)),
            vector: vector(dim, draw),
        };
    }
    let choices = if depth == 0 { 6 } else { 9 };
    match draw.below(choices) {
        0 if depth == QUERY_DEPTH => Query::All,
        2 => match field(FieldKind::Text, draw) {
            Some(field) => Query::InField {
                field,
                term: word(draw),
            },
            None => Query::Term(word(draw)),
        },
        3 => match field(FieldKind::Tag, draw) {
            Some(field) => Query::Tag {
                field,
                values: (0..draw.between(1, 2)).map(|_| word(draw)).collect(),
            },
            None => Query::Term(word(draw)),
        },
        4 => match field(FieldKind::Numeric, draw) {
            Some(field) => Query::Range {
                field,
                min: bound(draw),
                max: bound(draw),
            },
            None => Query::Term(word(draw)),
        },
        5 => Query::Prefix {
            field: field(FieldKind::Text, draw).filter(|_| draw.one_in(2)),
            term: prefix_term(draw),
        },
        6 | 7 => {
            let children = (0..draw.between(2, 3))
                .map(|_| query(schema, draw, depth - 1))
                .collect();
            if draw.one_in(2) {
                Query::Or(children)
            } else {
                Query::And(children)
            }
        }
        8 => Query::Not(Box::new(query(schema, draw, depth - 1))),
        _ => Query::Term(word(draw)),
    }
}

fn prefix_term(draw: &mut Draw) -> Bytes {
    if draw.one_in(8) {
        return "zzq".into();
    }
    let word = draw.pick(&PREFIX_WORDS).expect("never empty");
    let chars = word.chars().count();
    let length = match draw.below(6) {
        0 => 1,
        1 => 2,
        2 => 3,
        3 => 4,
        4 => chars.saturating_sub(1),
        _ => chars,
    };
    word.chars().take(length).collect::<String>().into()
}

fn bound(draw: &mut Draw) -> Bound {
    match draw.below(3) {
        0 => Bound::Unbounded,
        1 => Bound::Inclusive(number(draw)),
        _ => Bound::Exclusive(number(draw)),
    }
}

fn options(draw: &mut Draw) -> QueryOptions {
    QueryOptions {
        no_content: draw.one_in(2),
        limit: draw
            .one_in(4)
            .then(|| (small(draw.below(10)), small(draw.between(1, 19)))),
        dialect: draw
            .one_in(2)
            .then(|| u8::try_from(draw.between(1, 4)).expect("small")),
    }
}

/// Options under which a search lists every match.
fn comparable_options(draw: &mut Draw) -> QueryOptions {
    QueryOptions {
        no_content: true,
        limit: Some((0, COMPARABLE_LIMIT)),
        dialect: draw.one_in(2).then_some(2),
    }
}

fn small(value: u64) -> u32 {
    u32::try_from(value).expect("small")
}

fn tiny(value: u64) -> u8 {
    u8::try_from(value).expect("tiny")
}
