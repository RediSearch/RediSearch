/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// The QN_NESTED fixture, textually included by `integration/nested.rs` and by
// `nested_memory_pressure.rs`, a test binary of its own.

use std::ffi::{CStr, CString};
use std::ptr;

use compound_field_index::{
    CompoundFieldIndex, Element, FloatCompression, IndexParams, Tag, TagLevel, TerminalKind,
    TerminalValue,
};
use index_result::{RSIndexResult, RawAggregateResult};
use inverted_index::NumericFilter;
use query::mock::{MockQueryNode, TokenNodeType};
use query_error::QueryErrorCode;
use query_eval::{Config, EvalResult, QueryEvalContext, QueryNodeMut, eval_node};
use query_flags::{QEFlag, QEFlags};
use query_types::QueryNodeType;
use rqe_core::{DocId, FieldIndex};
use rqe_iterators::RQEIterator;
use rqe_iterators_test_utils::{
    ContractChecker, GlobalGuard, TestContext, assert_current_contract,
};

/// A sub-field of the fixture's NESTED field.
struct SubField {
    name: &'static CStr,
    numeric: bool,
}

const COLOR: SubField = SubField {
    name: c"color",
    numeric: false,
};
const SIZE: SubField = SubField {
    name: c"size",
    numeric: false,
};
const PRICE: SubField = SubField {
    name: c"price",
    numeric: true,
};
const MATERIAL: SubField = SubField {
    name: c"material",
    numeric: false,
};

/// One element: its routing keys, then its terminal value.
enum Value {
    Tag(String),
    Number(f64),
}

/// A spec with one NESTED field, `items`, whose index holds `docs`.
struct NestedFixture {
    _guard: GlobalGuard,
    /// Declared before the [`TestContext`] it borrows from, so it drops first.
    ctx: QueryEvalContext,
    /// Owns the spec; its teardown frees the field's definition and index, as
    /// `FieldSpec_Cleanup` does for any NESTED field.
    context: TestContext,
    field_index: FieldIndex,
}

impl NestedFixture {
    /// `sub_fields` in `INDEX` order: every one but the last routes on a tag level.
    #[expect(
        clippy::multiple_unsafe_ops_per_block,
        reason = "one SAFETY argument covers building the C field by hand"
    )]
    fn new(sub_fields: &[SubField], docs: &[(DocId, Vec<Vec<Value>>)]) -> Self {
        let _guard = GlobalGuard::default();
        let mut context = TestContext::tag(std::iter::empty());
        let field = context.add_field(b"items");

        let (routing, terminal) = sub_fields.split_at(sub_fields.len() - 1);
        let kind = if terminal[0].numeric {
            TerminalKind::Numeric(FloatCompression::Off)
        } else {
            TerminalKind::Tag
        };
        let levels = routing.iter().map(|_| TagLevel::new()).collect();
        let mut index = CompoundFieldIndex::new(levels, kind).unwrap();
        for (doc_id, elements) in docs {
            let keys: Vec<Vec<&[u8]>> = elements
                .iter()
                .map(|values| {
                    values[..values.len() - 1]
                        .iter()
                        .map(|value| match value {
                            Value::Tag(tag) => tag.as_bytes(),
                            Value::Number(_) => unreachable!("routing values are tags"),
                        })
                        .collect()
                })
                .collect();
            let elements: Vec<Element<'_>> = elements
                .iter()
                .zip(&keys)
                .map(|(values, path)| Element {
                    path,
                    value: match values.last().unwrap() {
                        Value::Tag(tag) => TerminalValue::Tag(Tag::new(tag.as_bytes()).unwrap()),
                        Value::Number(n) => TerminalValue::Numeric(*n),
                    },
                })
                .collect();
            index
                .index_document(
                    *doc_id,
                    &elements,
                    IndexParams {
                        max_depth_range: 0,
                        tag_encoding: tag_index::DocIdEncoding::Varint,
                    },
                )
                .unwrap();
        }

        // SAFETY: the allocators are installed by the test harness. The definition is
        // allocated as `FieldSpec_InitNested` allocates it, and its strings as the parser's,
        // because the spec's teardown frees them with the module allocator.
        unsafe {
            let calloc = redis_module::RedisModule_Calloc.unwrap();
            let strdup = redis_module::RedisModule_Strdup.unwrap();
            let def = calloc(1, size_of::<ffi::NestedDef>()).cast::<ffi::NestedDef>();
            assert!(!def.is_null());
            for (i, sub) in sub_fields.iter().enumerate() {
                let path = CString::new(format!("$.{}", sub.name.to_str().unwrap())).unwrap();
                let slot = &mut (*def).subFields[i];
                slot.name = strdup(sub.name.as_ptr());
                slot.path = strdup(path.as_ptr());
                slot.type_ = if sub.numeric {
                    ffi::FieldType_INDEXFLD_T_NUMERIC
                } else {
                    ffi::FieldType_INDEXFLD_T_TAG
                };
            }
            (*def).numSubFields = sub_fields.len() as u8;

            let fs = &mut *field.as_ptr();
            fs.set_types(ffi::FieldType_INDEXFLD_T_NESTED);
            // Both members are written: field creation left TAG defaults in the union.
            fs.__bindgen_anon_1.nestedOpts.def = def;
            fs.__bindgen_anon_1.nestedOpts.compoundIndex =
                Box::into_raw(Box::new(index)).cast::<ffi::CompoundFieldIndex>();
        }
        // SAFETY: `field` was just added to the spec and is not borrowed elsewhere.
        let field_index = unsafe { field.as_ref() }.index;
        // SAFETY: `context.qctx()` is a valid, exclusively-owned `QueryEvalCtx`.
        let ctx = unsafe { QueryEvalContext::new(context.qctx()) };
        Self {
            _guard,
            ctx,
            context,
            field_index,
        }
    }

    /// `color` and `size` tags routing to numeric `price` terminals.
    fn priced(docs: &[(DocId, Vec<Vec<Value>>)]) -> Self {
        Self::new(&[COLOR, SIZE, PRICE], docs)
    }

    /// Arms the request timeout with a deadline already in the past.
    fn expire_deadline(&mut self) {
        self.context.set_search_time(EXPIRED_DEADLINE, false);
    }

    /// The doc ids `group` matches, or `None` when evaluation yields no iterator.
    fn eval(&mut self, group: &mut Query) -> Option<Vec<DocId>> {
        self.eval_with(group, Config::default())
    }

    /// As [`eval`](Self::eval), under `config`.
    fn eval_with(&mut self, group: &mut Query, config: Config) -> Option<Vec<DocId>> {
        // SAFETY: the root and every node under it are live and owned by `group`, which is
        // borrowed exclusively for the call; tag tokens are allocated as the parser allocates
        // them (`MockQueryNode::with_redis_token`).
        let node = unsafe { QueryNodeMut::new(group.root()) };
        let evaluated = eval_node(&mut self.ctx, node, config)?;
        let mut it: ContractChecker<EvalResult<'_>> = ContractChecker::new(evaluated.into_boxed());
        assert_current_contract(&mut it);
        it.rewind();
        let mut ids = Vec::new();
        while let Some(result) = it.read().expect("read must not fail") {
            ids.push(result.doc_id);
        }
        Some(ids)
    }

    /// The number of documents `group`'s iterators estimate they hold, summed over the readers it
    /// opened: a terminal opened twice counts twice.
    fn num_estimated(&mut self, group: &mut Query) -> usize {
        self.num_estimated_with(group, Config::default())
    }

    /// As [`num_estimated`](Self::num_estimated), under `config`.
    fn num_estimated_with(&mut self, group: &mut Query, config: Config) -> usize {
        // SAFETY: as in `eval_with`.
        let node = unsafe { QueryNodeMut::new(group.root()) };
        let evaluated = eval_node(&mut self.ctx, node, config).expect("a match");
        evaluated.into_boxed().num_estimated()
    }

    /// Marks the request with `flag`, as the request that runs the query would.
    fn set_request_flag(&mut self, flag: QEFlag) {
        // SAFETY: `context.qctx()` is a valid, exclusively-owned `QueryEvalCtx`, and nothing is
        // evaluating.
        unsafe { (*self.context.qctx().as_ptr()).reqFlags |= QEFlags::from(flag).bits() };
    }

    /// The weights of the leaf records of each result `group` yields: a union result's child
    /// records, or the result itself when it is not an aggregate.
    fn eval_leaf_weights(&mut self, group: &mut Query) -> Vec<f64> {
        // SAFETY: as in `eval_with`.
        let node = unsafe { QueryNodeMut::new(group.root()) };
        let evaluated = eval_node(&mut self.ctx, node, Config::default()).expect("a match");
        let mut it = evaluated.into_boxed();
        let mut weights = Vec::new();
        while let Some(result) = it.read().expect("read must not fail") {
            weights.extend(leaf_weights(result));
        }
        weights
    }

    /// The error evaluating `group` set, after asserting it yields no iterator.
    fn error(&mut self, group: &mut Query) -> (QueryErrorCode, String) {
        self.error_with(group, Config::default())
    }

    /// As [`error`](Self::error), under `config`.
    fn error_with(&mut self, group: &mut Query, config: Config) -> (QueryErrorCode, String) {
        assert!(
            self.eval_with(group, config).is_none(),
            "an erroneous group yields no iterator"
        );
        let status = self.ctx.status();
        (
            status.code(),
            status
                .private_message()
                .map(|m| m.to_string_lossy().into_owned())
                .unwrap_or_default(),
        )
    }
}

fn leaf_weights(result: &RSIndexResult<'_>) -> Vec<f64> {
    match result.as_aggregate() {
        None => vec![result.weight],
        Some(RawAggregateResult::Borrowed(borrowed)) => {
            borrowed.records().iter().map(|r| r.get().weight).collect()
        }
        Some(RawAggregateResult::Owned(owned)) => {
            owned.records().iter().map(|r| r.weight).collect()
        }
    }
}

fn tags(values: &[&str]) -> Vec<Value> {
    values.iter().map(|v| Value::Tag(v.to_string())).collect()
}

fn priced(color: &str, size: &str, price: f64) -> Vec<Value> {
    vec![
        Value::Tag(color.to_string()),
        Value::Tag(size.to_string()),
        Value::Number(price),
    ]
}

/// A query tree of mock nodes, kept alive together since parents point at children.
#[derive(Default)]
struct Query {
    nodes: Vec<MockQueryNode>,
    #[expect(
        clippy::vec_box,
        reason = "the nodes point at the filters, which must not move as the vector grows"
    )]
    filters: Vec<Box<NumericFilter>>,
}

impl Query {
    fn push(&mut self, node: MockQueryNode) -> *mut ffi::RSQueryNode {
        let ptr = node.as_ptr();
        self.nodes.push(node);
        ptr
    }

    fn root(&self) -> ptr::NonNull<ffi::RSQueryNode> {
        self.nodes.last().expect("a query has a root").as_non_null()
    }

    fn token(&mut self, value: &str) -> *mut ffi::RSQueryNode {
        self.push(MockQueryNode::with_redis_token(TokenNodeType::Token, value))
    }

    /// `@<sub>:{<children>}` inside a group on `field`.
    fn tag(
        &mut self,
        field: FieldIndex,
        sub: u8,
        children: &[*mut ffi::RSQueryNode],
    ) -> *mut ffi::RSQueryNode {
        let mut node = MockQueryNode::new(QueryNodeType::Tag);
        node.set_tag_field_index(field);
        node.set_sub_field(sub);
        node.set_children(children);
        self.push(node)
    }

    fn tag_values(&mut self, field: FieldIndex, sub: u8, values: &[&str]) -> *mut ffi::RSQueryNode {
        let children: Vec<_> = values.iter().map(|v| self.token(v)).collect();
        self.tag(field, sub, &children)
    }

    fn affix(&mut self, value: &str, prefix: bool, suffix: bool) -> *mut ffi::RSQueryNode {
        let mut node = MockQueryNode::with_redis_token(TokenNodeType::Prefix, value);
        node.set_prefix_mode(prefix, suffix);
        self.push(node)
    }

    /// `@<sub>:[min max]`, both ends included.
    fn range(&mut self, field: FieldIndex, sub: u8, min: f64, max: f64) -> *mut ffi::RSQueryNode {
        self.range_with(field, sub, (min, true), (max, true))
    }

    /// `@<sub>:[min max]`, each end given with whether it is included.
    fn range_with(
        &mut self,
        field: FieldIndex,
        sub: u8,
        (min, min_inclusive): (f64, bool),
        (max, max_inclusive): (f64, bool),
    ) -> *mut ffi::RSQueryNode {
        let mut filter = Box::new(NumericFilter {
            min,
            max,
            min_inclusive,
            max_inclusive,
            field_index: field,
            ..Default::default()
        });
        let mut node = MockQueryNode::new(QueryNodeType::Numeric);
        node.set_numeric_filter(&mut *filter as *mut NumericFilter);
        node.set_sub_field(sub);
        self.filters.push(filter);
        self.push(node)
    }

    fn combine(
        &mut self,
        type_: QueryNodeType,
        children: &[*mut ffi::RSQueryNode],
    ) -> *mut ffi::RSQueryNode {
        let mut node = MockQueryNode::new(type_);
        node.set_children(children);
        self.push(node)
    }

    /// The group `@items:( <inner> )`, which becomes the root.
    fn group(&mut self, field: FieldIndex, inner: *mut ffi::RSQueryNode) {
        let mut node = MockQueryNode::new(QueryNodeType::Nested);
        node.set_compound_field_index(field);
        node.set_children(&[inner]);
        self.push(node);
    }
}

/// doc 1: red M at 10, blue L at 50. doc 2: red L at 50, blue M at 10.
fn paired() -> Vec<(DocId, Vec<Vec<Value>>)> {
    vec![
        (1, vec![priced("red", "m", 10.0), priced("blue", "l", 50.0)]),
        (2, vec![priced("red", "l", 50.0), priced("blue", "m", 10.0)]),
    ]
}

/// A `CLOCK_MONOTONIC_RAW` deadline one second after boot: in the past for any process that can
/// run this test.
const EXPIRED_DEADLINE: ffi::timespec = ffi::timespec {
    tv_sec: 1,
    tv_nsec: 0,
};
