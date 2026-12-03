/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Safe wrapper around [`ffi::RSQueryNode`].

use std::{
    ffi::{CStr, c_char},
    marker::PhantomData,
    ops::{Bound, Deref},
    ptr::NonNull,
};

use inverted_index::NumericFilter;
use query_types::{QueryNodeOptions, QueryNodeType};
use rqe_core::{DocId, FieldMask};
use rs_token::{RSTokenMut, RSTokenRef, RSTokenRefNulTerminated};

/// The wildcard expansion mode for a [`QueryNode::Prefix`] node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WildcardMode {
    /// Prefix match only (e.g. `hel*`).
    Prefix,
    /// Suffix match only (e.g. `*llo`).
    Suffix,
    /// Contains match — both prefix and suffix (e.g. `*ell*`).
    Contains,
}

impl WildcardMode {
    /// The human-readable label for this mode, as surfaced in user-facing
    /// messages (e.g. the "query string is too long" error).
    pub const fn type_str(self) -> &'static str {
        match self {
            Self::Prefix => "PREFIX",
            Self::Suffix => "SUFFIX",
            Self::Contains => "INFIX",
        }
    }
}

/// Typed view of a query-node's per-type payload.
///
/// Produced by [`QueryNodeRef::as_enum`].  Each variant that carries a
/// type-specific payload exposes the fields of the corresponding C union
/// member directly.  Variants whose C structs contain only a dummy field
/// (`Union`, `Not`, `Optional`, `Wildcard`, `Null`) are unit variants —
/// their semantics come entirely from the shared header and child list.
///
/// Fields that embed an [`ffi::RSToken`] are exposed as [`Copy`] [`RSTokenRef`]
/// handles because the token struct contains bitfields that cannot be cleanly
/// inlined.
pub enum QueryNode<'a> {
    /// A list of child nodes with intersection semantics, or a literal phrase
    /// when the children are token nodes.
    Phrase {
        /// Whether the phrase requires an exact match (quoted string).
        exact: bool,
    },
    /// Logical OR over its children — matches any document matched by at
    /// least one child.  Synonym expansions are represented as unions of
    /// token nodes.
    Union,
    /// A terminal, single-term node.
    Token {
        /// The token string, length, and associated metadata (stemming,
        /// phonetic flags, etc.). Not guaranteed to be NUL-terminated: an
        /// expanded token may come from the length-delimited `ExpandToken` API.
        tok: RSTokenRef<'a>,
    },
    /// A numeric range filter.
    Numeric {
        /// The numeric filter describing the range bounds and target field.
        nf: &'a NumericFilter,
        /// Under a [`Nested`](Self::Nested) node, where the filter's field is the NESTED
        /// field: the sub-field read, as a position in its definition. [`None`] elsewhere.
        sub_field: Option<u8>,
    },
    /// Logical negation — excludes documents matched by its single child.
    Not,
    /// Optional match — boosts score when the child matches but does not
    /// exclude non-matching documents.
    Optional,
    /// A geographic radius filter.
    Geo {
        /// The geo filter describing the centre point, radius, and unit.
        gf: *mut ffi::GeoFilter,
    },
    /// A geometry (WKT) containment/intersection filter.
    Geometry {
        /// The geometry query describing the shape and spatial predicate.
        geomq: *mut ffi::GeometryQuery,
    },
    /// A prefix (and/or suffix) wildcard expansion node.
    Prefix {
        /// The base token to expand.
        tok: RSTokenRefNulTerminated<'a>,
        /// The wildcard mode for this prefix node.
        mode: WildcardMode,
    },
    /// A filter by explicit document key names.
    Ids {
        /// The key names to match against: `RedisModuleString`s borrowed
        /// from storage owned by the request (its held argv).
        keys: &'a [*mut redis_module::raw::RedisModuleString],
        /// IDs resolved from [`keys`](Self::Ids::keys) before evaluation, or
        /// [`None`] when evaluation must resolve through the lookup map.
        doc_ids: Option<&'a [DocId]>,
    },
    /// Matches every document in the index (the `*` query).
    Wildcard,
    /// A tag-field exact-match node.
    Tag {
        /// Stable index of the tag field being queried, into `IndexSpec.fields`.
        /// Re-derive the `FieldSpec` from this against the spec held at
        /// evaluation time, rather than caching a pointer from parse time,
        /// which may already be freed by then.
        field_index: rqe_core::FieldIndex,
        /// Under a [`Nested`](Self::Nested) node, as for [`Numeric`](Self::Numeric).
        sub_field: Option<u8>,
    },
    /// A fuzzy (Levenshtein distance) match node.
    Fuzzy {
        /// The base token to fuzzy-match.
        tok: RSTokenRefNulTerminated<'a>,
        /// Maximum edit distance (1, 2, or 3).
        max_dist: i32,
    },
    /// A lexicographic range on a tag field.
    LexRange {
        /// Start of the range, or [`Bound::Unbounded`] for no lower limit.
        begin: Bound<&'a CStr>,
        /// End of the range, or [`Bound::Unbounded`] for no upper limit.
        end: Bound<&'a CStr>,
    },
    /// A vector similarity search node.
    Vector {
        /// The vector query parameters (field, blob, algorithm, K, etc.).
        vq: *mut ffi::VectorQuery,
    },
    /// A verbatim wildcard-pattern query (e.g. `w'hel*o'`).
    WildcardQuery {
        /// The raw pattern token.
        tok: RSTokenRefNulTerminated<'a>,
    },
    /// A null/no-op node produced when the query contains only stopwords.
    Null,
    /// An `ismissing(@field)` predicate — matches documents where the field
    /// has no value.
    Missing {
        /// Stable index of the field being tested, into `IndexSpec.fields`.
        /// Re-derive the `FieldSpec` from this against the spec held at
        /// evaluation time, rather than caching a pointer from parse time,
        /// which may already be freed by then.
        field_index: rqe_core::FieldIndex,
    },
    /// A `@field:[SPARSE $q]` sparse vector query.
    SparseVector {
        /// Stable index of the sparse vector field, into `IndexSpec.fields`.
        /// Re-derive the `FieldSpec` from this at evaluation time, as for
        /// [`Missing`](Self::Missing).
        field_index: rqe_core::FieldIndex,
        /// The query vector in its binary encoding.
        blob: &'a [u8],
    },
    /// A `@field[tag]…:[min max]` condition on a COMPOSITE field.
    Composite {
        /// The numeric range; its `field_index` is the COMPOSITE field's stable index
        /// into `IndexSpec.fields`.
        nf: &'a NumericFilter,
        /// The bracket values, in schema order: typed (still escaped) or resolved from
        /// a parameter.
        tags: &'a [ffi::QueryCompositeTag],
    },
    /// A `@field:( … )` group on a NESTED field. Its single child is the inner expression,
    /// whose [`Tag`](Self::Tag) and [`Numeric`](Self::Numeric) leaves read the field's
    /// sub-fields.
    Nested {
        /// Stable index of the NESTED field, into `IndexSpec.fields`, as for
        /// [`Missing`](Self::Missing).
        field_index: rqe_core::FieldIndex,
    },
}

/// The sub-field a tag or numeric node reads, from its C `subField`, which is `NESTED_NO_SUB_FIELD`
/// (`UINT8_MAX`) outside a NESTED group.
const fn sub_field(raw: u8) -> Option<u8> {
    if raw == u8::MAX { None } else { Some(raw) }
}

/// Safe read-only wrapper around a [`ffi::RSQueryNode`] pointer.
///
/// [`ffi::RSQueryNode`] is a tagged union: a shared header (`type_`, `opts`,
/// `children`, `params`) followed by a per-type payload accessed through the
/// anonymous union.  This wrapper exposes the common header fields directly
/// and provides typed accessors for each union variant, gated by the node
/// type.
///
/// All accessors here are read-only. Mutation goes through an exclusive
/// [`QueryNodeMut`], which is where a caller asserts exclusive access once and
/// then hands it down the subtree.
///
/// # Ownership
///
/// `QueryNodeRef` does **not** own the node — it is a borrowed view.
/// The underlying [`ffi::RSQueryNode`] (and its children) are owned by the
/// C `QueryAST` and freed when the AST is dropped.
///
/// `#[repr(transparent)]` so a [`QueryNodeMut`] (also transparent over the same
/// pointer) can expose itself as a `&QueryNodeRef` via [`AsRef`].
#[repr(transparent)]
pub struct QueryNodeRef(NonNull<ffi::RSQueryNode>);

impl QueryNodeRef {
    /// Wrap a raw [`NonNull`] pointer to a [`ffi::RSQueryNode`].
    ///
    /// # Safety
    ///
    /// 1. `ptr` must point to a [valid], properly initialised
    ///    [`ffi::RSQueryNode`].
    /// 2. The caller must have shared access to the pointee for the lifetime
    ///    of the returned [`QueryNodeRef`].
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub const unsafe fn new(ptr: NonNull<ffi::RSQueryNode>) -> Self {
        Self(ptr)
    }

    /// Shared reference to the underlying [`ffi::RSQueryNode`].
    const fn as_ffi_ref(&self) -> &ffi::RSQueryNode {
        // SAFETY: invariant (1) of `new`.
        unsafe { self.0.as_ref() }
    }

    /// The raw [`NonNull`] pointer to the underlying [`ffi::RSQueryNode`].
    pub const fn as_non_null(&self) -> NonNull<ffi::RSQueryNode> {
        self.0
    }

    /// The discriminant that selects which union variant is active.
    pub const fn node_type(&self) -> QueryNodeType {
        self.as_ffi_ref().type_
    }

    /// The shared options header (field mask, weight, slop, flags, …).
    pub const fn opts(&self) -> &QueryNodeOptions {
        &self.as_ffi_ref().opts
    }

    /// The number of child nodes.
    ///
    /// Returns 0 when the `children` pointer is null (leaf nodes).
    pub fn num_children(&self) -> usize {
        children_len(self.as_ffi_ref())
    }

    /// Return the child at `index` as a new [`QueryNodeRef`].
    ///
    /// # Panics
    ///
    /// Panics if `index >= self.num_children()`.
    pub fn child(&self, index: usize) -> QueryNodeRef {
        // SAFETY: `child_ptr` yields a valid, non-null child node pointer, and
        // having (at least) shared access to this node we also have shared
        // access to its children — invariants (1) and (2) of `new`.
        unsafe { QueryNodeRef::new(child_ptr(self.as_ffi_ref(), index)) }
    }

    /// Iterator over all children as [`QueryNodeRef`]s.
    pub fn children(&self) -> impl Iterator<Item = QueryNodeRef> + '_ {
        (0..self.num_children()).map(|i| self.child(i))
    }

    /// Convert the C tagged union into a [`QueryNode`] enum.
    ///
    /// Every payload borrowed out of the node — token handles, slices, nested
    /// references — carries the `&self` borrow, so the node stays shared-borrowed
    /// for as long as any of them is in use. A caller holding a
    /// [`QueryNodeMut`] therefore cannot mutate the node, or hand it to the C
    /// evaluator, while a payload from a previous `as_enum` is still live: the
    /// borrow checker rejects it.
    pub fn as_enum(&self) -> QueryNode<'_> {
        let inner = self.as_ffi_ref();
        // Each arm has its own `unsafe` block so that every union access
        // is individually justified, satisfying `multiple_unsafe_ops_per_block`.
        //
        // Obtain a raw pointer to the union once; each arm casts it to the
        // active variant type.  This avoids `__BindgenUnionField::as_ref()`
        // which uses `transmute` from a ZST reference — UB under Stacked
        // Borrows (and flagged by miri).
        let union_ptr = &raw const inner.__bindgen_anon_1;

        // SAFETY (all arms): the caller (transitively, invariant 1 of `new`)
        // guarantees the node is properly initialised, so `type_` matches the
        // active union variant and the cast is sound.
        match inner.type_ {
            QueryNodeType::Phrase => {
                // SAFETY: `type_` is `Phrase`, so the union holds a `QueryPhraseNode`.
                let pn = unsafe { &*union_ptr.cast::<ffi::QueryPhraseNode>() };
                QueryNode::Phrase {
                    exact: pn.exact != 0,
                }
            }
            QueryNodeType::Union => QueryNode::Union,
            QueryNodeType::Token => QueryNode::Token {
                // SAFETY: `type_` is `Token`, so the union holds an `RSToken` whose
                // `str_`/`len` describe a valid byte range, unmutated for the
                // `&self` borrow the handle carries — satisfying `from_ffi`. Token
                // strings may come from the length-delimited `ExpandToken` API, so
                // no NUL-termination.
                tok: unsafe { RSTokenRef::from_ffi(union_ptr.cast::<ffi::RSToken>()) },
            },
            QueryNodeType::Numeric => {
                // SAFETY: `type_` is `Numeric`, so the union holds a `QueryNumericNode`.
                // `nn.nf` is always non-null for a well-formed numeric node
                // (set by `NewNumericNode` or the search-options path).
                // `ffi::NumericFilter` and `NumericFilter` have identical
                // `#[repr(C)]` layout (the former is cheadergen output of the
                // latter).
                let nn = unsafe { &*union_ptr.cast::<ffi::QueryNumericNode>() };
                QueryNode::Numeric {
                    // SAFETY: `nn.nf` points to a valid `NumericFilter` with matching `#[repr(C)]` layout.
                    nf: unsafe { &*nn.nf.cast::<NumericFilter>() },
                    sub_field: sub_field(nn.subField),
                }
            }
            QueryNodeType::Not => QueryNode::Not,
            QueryNodeType::Optional => QueryNode::Optional,
            QueryNodeType::Geo => {
                // SAFETY: `type_` is `Geo`, so the union holds a `QueryGeofilterNode`.
                let gn = unsafe { &*union_ptr.cast::<ffi::QueryGeofilterNode>() };
                QueryNode::Geo { gf: gn.gf }
            }
            QueryNodeType::Geometry => {
                // SAFETY: `type_` is `Geometry`, so the union holds a `QueryGeometryNode`.
                let gmn = unsafe { &*union_ptr.cast::<ffi::QueryGeometryNode>() };
                QueryNode::Geometry { geomq: gmn.geomq }
            }
            QueryNodeType::Prefix => {
                // SAFETY: `type_` is `Prefix`, so the union holds a `QueryPrefixNode`.
                let pfx = unsafe { &*union_ptr.cast::<ffi::QueryPrefixNode>() };
                QueryNode::Prefix {
                    // SAFETY: `pfx.tok` is a valid, NUL-terminated query-node token
                    // owned by the node and unmutated for the `&self` borrow the
                    // handle carries, as `from_nul_terminated_ffi` requires.
                    tok: unsafe {
                        RSTokenRefNulTerminated::from_nul_terminated_ffi(&raw const pfx.tok)
                    },
                    mode: match (pfx.prefix, pfx.suffix) {
                        (true, false) => WildcardMode::Prefix,
                        (false, true) => WildcardMode::Suffix,
                        (true, true) => WildcardMode::Contains,
                        (false, false) => {
                            unreachable!("QN_PREFIX node with neither prefix nor suffix set")
                        }
                    },
                }
            }
            QueryNodeType::Ids => {
                // SAFETY: `type_` is `Ids`, so the union holds a `QueryIdFilterNode`.
                let fn_ = unsafe { &*union_ptr.cast::<ffi::QueryIdFilterNode>() };
                let len = fn_.len;
                QueryNode::Ids {
                    keys: if fn_.keys.is_null() {
                        &[]
                    } else {
                        // SAFETY: invariant (1) of `new` guarantees `keys` is a
                        // valid pointer to `len` string pointers when non-null.
                        unsafe { std::slice::from_raw_parts(fn_.keys, len) }
                    },
                    doc_ids: if fn_.docIds.is_null() {
                        None
                    } else {
                        // SAFETY: invariant (1) of `new` guarantees `docIds`,
                        // when non-null, points to `len` valid `DocId` values.
                        Some(unsafe { std::slice::from_raw_parts(fn_.docIds, len) })
                    },
                }
            }
            QueryNodeType::Wildcard => QueryNode::Wildcard,
            QueryNodeType::Tag => {
                // SAFETY: `type_` is `Tag`, so the union holds a `QueryTagNode`.
                let tag = unsafe { &*union_ptr.cast::<ffi::QueryTagNode>() };
                QueryNode::Tag {
                    field_index: tag.fieldIndex,
                    sub_field: sub_field(tag.subField),
                }
            }
            QueryNodeType::Fuzzy => {
                // SAFETY: `type_` is `Fuzzy`, so the union holds a `QueryFuzzyNode`.
                let fz = unsafe { &*union_ptr.cast::<ffi::QueryFuzzyNode>() };
                QueryNode::Fuzzy {
                    // SAFETY: `fz.tok` is a valid, NUL-terminated query-node token
                    // owned by the node and unmutated for the `&self` borrow the
                    // handle carries, as `from_nul_terminated_ffi` requires.
                    tok: unsafe {
                        RSTokenRefNulTerminated::from_nul_terminated_ffi(&raw const fz.tok)
                    },
                    max_dist: fz.maxDist,
                }
            }
            QueryNodeType::Vector => {
                // SAFETY: `type_` is `Vector`, so the union holds a `QueryVectorNode`.
                let vn = unsafe { &*union_ptr.cast::<ffi::QueryVectorNode>() };
                QueryNode::Vector { vq: vn.vq }
            }
            QueryNodeType::WildcardQuery => {
                // SAFETY: `type_` is `WildcardQuery`, so the union holds a `QueryVerbatimNode`.
                let verb = unsafe { &*union_ptr.cast::<ffi::QueryVerbatimNode>() };
                QueryNode::WildcardQuery {
                    // SAFETY: `verb.tok` is a valid, NUL-terminated query-node token
                    // owned by the node and unmutated for the `&self` borrow the
                    // handle carries, as `from_nul_terminated_ffi` requires.
                    tok: unsafe {
                        RSTokenRefNulTerminated::from_nul_terminated_ffi(&raw const verb.tok)
                    },
                }
            }
            QueryNodeType::Null => QueryNode::Null,
            QueryNodeType::Missing => {
                // SAFETY: `type_` is `Missing`, so the union holds a `QueryMissingNode`.
                let miss = unsafe { &*union_ptr.cast::<ffi::QueryMissingNode>() };
                QueryNode::Missing {
                    field_index: miss.fieldIndex,
                }
            }
            QueryNodeType::Composite => {
                // SAFETY: `type_` is `Composite`, so the union holds a `QueryCompositeNode`.
                let cn = unsafe { &*union_ptr.cast::<ffi::QueryCompositeNode>() };
                QueryNode::Composite {
                    // SAFETY: `cn.nf` is always non-null for a composite node (set by
                    // `NewCompositeNode_WithParams`), and `NumericFilter` has the layout of
                    // the C one, as for the numeric node.
                    nf: unsafe { &*cn.nf.cast::<NumericFilter>() },
                    tags: if cn.tags.is_null() {
                        &[]
                    } else {
                        // SAFETY: a non-null `tags` holds `numTags` entries owned by the
                        // node, unmutated for the `&self` borrow.
                        unsafe { std::slice::from_raw_parts(cn.tags, cn.numTags.into()) }
                    },
                }
            }
            QueryNodeType::SparseVector => {
                // SAFETY: `type_` is `SparseVector`, so the union holds a `QuerySparseVectorNode`.
                let svn = unsafe { &*union_ptr.cast::<ffi::QuerySparseVectorNode>() };
                QueryNode::SparseVector {
                    field_index: svn.fieldIndex,
                    blob: if svn.blob.is_null() {
                        &[]
                    } else {
                        // SAFETY: a non-null `blob` is the resolved query
                        // parameter, `blobLen` bytes long and borrowed from the
                        // request's PARAMS, which outlive the AST and so this
                        // node's borrow.
                        unsafe { std::slice::from_raw_parts(svn.blob.cast::<u8>(), svn.blobLen) }
                    },
                }
            }
            QueryNodeType::LexRange => {
                // SAFETY: `type_` is `LexRange`, so the union holds a `QueryLexRangeNode`.
                let lxrng = unsafe { &*union_ptr.cast::<ffi::QueryLexRangeNode>() };
                // Each bound is a NUL-terminated string written once when the node
                // is built or its query parameter resolved, and never rewritten, so
                // it stays valid for the node's borrow.
                //
                // SAFETY: per the paragraph above.
                let begin = unsafe { char_ptr_to_bound(lxrng.begin, lxrng.includeBegin) };
                // SAFETY: per the paragraph above.
                let end = unsafe { char_ptr_to_bound(lxrng.end, lxrng.includeEnd) };
                QueryNode::LexRange { begin, end }
            }
            QueryNodeType::Nested => {
                // SAFETY: `type_` is `Nested`, so the union holds a `QueryNestedNode`.
                let nested = unsafe { &*union_ptr.cast::<ffi::QueryNestedNode>() };
                QueryNode::Nested {
                    field_index: nested.fieldIndex,
                }
            }
            QueryNodeType::Max => {
                unreachable!("Max is a sentinel, not a real node type")
            }
        }
    }
}

/// Exclusive, mutable view of a [`ffi::RSQueryNode`] subtree.
///
/// Obtained from [`new`](Self::new), whose `unsafe` contract establishes
/// exclusive access to the node and its descendants. Given that invariant, the
/// mutating API here is **safe**: [`and_field_mask`](Self::and_field_mask) takes
/// `&mut self`, and [`child_mut`](Self::child_mut) reborrows `&mut self`, so the
/// borrow checker guarantees that while a child view is live the parent (and any
/// sibling view) cannot be read or mutated — no two live wrappers ever alias the
/// same node. The exclusivity asserted once at [`new`](Self::new) thus
/// propagates down the subtree without any further `unsafe`.
///
/// Crucially, it also propagates to everything *read out of* the node. A payload
/// borrowed via [`as_enum`](QueryNodeRef::as_enum) — a token handle, an id slice
/// — carries a shared reborrow of this view, so while such a payload is live the
/// `&mut self` methods are unreachable and the view cannot be moved (e.g. handed
/// to the C evaluator, which rewrites tokens in place).
///
/// The lifetime `'node` ties the view to the borrowed node so it cannot outlive
/// it.
///
/// Read-only access goes through [`Deref`]: all of [`QueryNodeRef`]'s shared
/// accessors (`opts`, `num_children`, …) are reachable on a [`QueryNodeMut`]
/// without re-implementation.
///
/// `#[repr(transparent)]` over the node pointer (the [`PhantomData`] is a ZST),
/// matching [`QueryNodeRef`]'s layout so the [`Deref`] view can reinterpret a
/// `&QueryNodeMut` as a borrowed `&QueryNodeRef`.
#[repr(transparent)]
pub struct QueryNodeMut<'node>(
    NonNull<ffi::RSQueryNode>,
    PhantomData<&'node mut ffi::RSQueryNode>,
);

impl QueryNodeMut<'_> {
    /// Wrap a raw [`NonNull`] pointer to a [`ffi::RSQueryNode`] as an exclusive
    /// view of that node and its descendants.
    ///
    /// This is the **single** point where exclusive access to an AST subtree is
    /// asserted. Everything below it — mutation, child traversal, and the borrows
    /// handed out by [`as_enum`](QueryNodeRef::as_enum) — is then checked by the
    /// borrow checker, so no further `unsafe` assertion about aliasing is needed
    /// anywhere in the subtree walk.
    ///
    /// # Safety
    ///
    /// 1. `ptr` must point to a [valid], properly initialised
    ///    [`ffi::RSQueryNode`].
    /// 2. The caller must have **exclusive** access to that node and all of its
    ///    descendants for the lifetime of the returned view: for as long as it —
    ///    or anything reborrowed from it via [`child_mut`](Self::child_mut) — is
    ///    live, no other [`QueryNodeRef`]/[`QueryNodeMut`] wrapping a node in this
    ///    subtree may be used, and neither may any reference or handle obtained
    ///    from one. This is not enforceable by the borrow checker because
    ///    wrappers to the same node can be minted from safe code (e.g.
    ///    [`child`](QueryNodeRef::child)) and because C holds its own pointers
    ///    into the AST; upholding it is the caller's responsibility.
    /// 3. That exclusivity extends to a token's separately allocated string, not
    ///    just to the node structs: a rewrite such as the ones
    ///    [`token_mut`](Self::token_mut) exposes writes to a buffer the node only
    ///    points at, so nothing else in the subtree's lifetime may read or write
    ///    those bytes either.
    /// 4. The token of every node [`token_mut`](Self::token_mut) hands one out for
    ///    must meet the string requirements of
    ///    [`RSTokenMut::from_nul_terminated_ffi`]. Both shapes the parser produces
    ///    do: a query literal is copied into an explicitly terminated allocation,
    ///    and a query parameter into a zeroed one a byte longer than its value.
    /// 5. Every token under a [`QueryNodeType::Tag`] node, [`QueryNodeType::Token`]
    ///    ones included, must meet the same string requirements, and on a
    ///    case-insensitive field those of [`RSTokenMut::normalize_tag`]. The
    ///    parser allocates every token that way, and query expansion leaves tag
    ///    subtrees alone.
    /// 6. Every [`QueryNodeType::Ids`] node without pre-resolved document IDs
    ///    must borrow non-null, live Redis strings in its key array. The request
    ///    retains those strings for the entire evaluation.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub const unsafe fn new(ptr: NonNull<ffi::RSQueryNode>) -> Self {
        Self(ptr, PhantomData)
    }

    /// Borrow this node's token for in-place rewriting, or `None` when the node
    /// carries no rewritable one.
    ///
    /// The returned handle borrows `*self`, so the node cannot be read or mutated
    /// while it is live, and it is the only way to reach the token — which is what
    /// [`RSTokenMut`]'s constructor demands, established here by the borrow checker
    /// rather than by a second `unsafe` assertion.
    ///
    /// The token's string requirements come from invariant (4) of
    /// [`QueryNodeMut::new`]; its exclusivity, from invariant (3).
    ///
    /// # Which nodes carry one
    ///
    /// The prefix, fuzzy and wildcard-query payloads each begin with a token, and
    /// this is the accessor for all three: gating one method on three discriminants
    /// keeps a caller from having to know which payload struct it is reading
    /// through. Every other node type yields `None`.
    ///
    /// [`QueryNodeType::Token`] is deliberately not among them, even though its
    /// payload *is* a token: an expanded one may borrow a length-delimited string
    /// that is neither NUL-terminated nor writable, so it cannot satisfy invariant
    /// (4). That is also why [`QueryNode::Token`] alone carries an [`RSTokenRef`]
    /// with no NUL-termination typestate. A caller that can vouch for the string
    /// uses [`token_node_mut`](Self::token_node_mut) instead.
    ///
    /// The check is not optional — the payload is a union, so handing out a token
    /// from a variant carrying none would reinterpret unrelated bytes as one, and
    /// it has to live here because a token pointer carries no evidence of which
    /// variant produced it. Reporting it as `None` rather than a panic is what lets
    /// a caller check the node type exactly once.
    pub fn token_mut(&mut self) -> Option<RSTokenMut<'_>> {
        // As in `and_field_mask`, `&mut self` plus invariant (2) of
        // `QueryNodeMut::new` rule out any aliasing wrapper or reference — here
        // including the token's separately allocated string, per invariant (3).
        // Everything below goes through raw pointers, never forming an
        // intermediate reference to the node.
        //
        // SAFETY: the node is valid, so a raw pointer to its payload union is in
        // bounds.
        let union_ptr = unsafe { &raw mut (*self.0.as_ptr()).__bindgen_anon_1 };

        // Each arm addresses the `tok` field of the payload the discriminant named,
        // rather than casting straight to a token because all three happen to start
        // with one.
        let tok = match self.as_ref().node_type() {
            // SAFETY: `type_` is `Prefix`, so the union's active member is a
            // `QueryPrefixNode`, whose `tok` field this addresses.
            QueryNodeType::Prefix => unsafe {
                &raw mut (*union_ptr.cast::<ffi::QueryPrefixNode>()).tok
            },
            // SAFETY: `type_` is `Fuzzy`, so the union's active member is a
            // `QueryFuzzyNode`, whose `tok` field this addresses.
            QueryNodeType::Fuzzy => unsafe {
                &raw mut (*union_ptr.cast::<ffi::QueryFuzzyNode>()).tok
            },
            // SAFETY: `type_` is `WildcardQuery`, so the union's active member is a
            // `QueryVerbatimNode`, whose `tok` field this addresses.
            QueryNodeType::WildcardQuery => unsafe {
                &raw mut (*union_ptr.cast::<ffi::QueryVerbatimNode>()).tok
            },
            _ => return None,
        };

        // SAFETY: `tok` addresses the node's valid token, exclusively owned for the
        // returned handle's lifetime by the borrow of `*self`, and its string meets
        // the constructor's requirements per invariant (4).
        Some(unsafe { RSTokenMut::from_nul_terminated_ffi(tok) })
    }

    /// [`token_mut`](Self::token_mut) for the [`QueryNodeType::Token`] nodes it
    /// declines, `None` for any other node type.
    ///
    /// # Safety
    ///
    /// A [`QueryNodeType::Token`] node's string must meet the requirements of
    /// [`RSTokenMut::from_nul_terminated_ffi`].
    pub unsafe fn token_node_mut(&mut self) -> Option<RSTokenMut<'_>> {
        if self.as_ref().node_type() != QueryNodeType::Token {
            return None;
        }

        // SAFETY: the node is valid, so a raw pointer to its payload union is in
        // bounds.
        let union_ptr = unsafe { &raw mut (*self.0.as_ptr()).__bindgen_anon_1 };
        // `type_` is `Token`, so the union's active member is a `QueryTokenNode`,
        // which is itself the token.
        let token_node = union_ptr.cast::<ffi::QueryTokenNode>();
        let tok: *mut ffi::RSToken = token_node;
        // SAFETY: as in `token_mut`, with this method's contract in place of
        // invariant (4).
        Some(unsafe { RSTokenMut::from_nul_terminated_ffi(tok) })
    }

    /// Intersect `mask` into this node's [field mask](QueryNodeOptions::field_mask).
    pub fn and_field_mask(&mut self, mask: FieldMask) {
        // `&mut self` plus the exclusive-access invariant of
        // [`QueryNodeMut::new`] guarantee no other wrapper or reference
        // aliases this node, so the read-modify-write below cannot race or
        // alias a live reference.
        //
        // SAFETY: the node is valid, so a raw pointer to its `opts` field is in
        // bounds; the update goes through the raw pointer without forming an
        // intermediate reference.
        let opts = unsafe { &raw mut (*self.0.as_ptr()).opts };
        // SAFETY: as above — `opts` points to a valid, exclusively-owned
        // `QueryNodeOptions`.
        unsafe { (*opts).field_mask &= mask };
    }

    /// Take the node's [distance field](QueryNodeOptions::dist_field), leaving
    /// it null.
    ///
    /// Ownership of the string transfers to the caller: the node no longer
    /// frees it when it is destroyed, so whatever the caller moves it onto must.
    /// It comes from the module allocator, so releasing it means `rm_free` —
    /// either directly, or by handing it to a C field whose owner frees it that
    /// way. Passing it to [`CString::from_raw`](std::ffi::CString::from_raw)
    /// would release it through Rust's global allocator instead.
    ///
    /// Returns null when the node names no distance field.
    #[must_use = "the node no longer frees the returned string; dropping it here leaks it"]
    pub fn take_dist_field(&mut self) -> *mut c_char {
        // SAFETY: the node is valid, so a raw pointer to its `dist_field` is in
        // bounds; `&mut self` plus the exclusive-access invariant of
        // [`QueryNodeMut::new`] guarantee nothing else aliases it, so the
        // read-then-clear below cannot race.
        let dist_field = unsafe { &raw mut (*self.0.as_ptr()).opts.dist_field };
        // SAFETY: as above — `dist_field` points to an initialized, exclusively
        // owned pointer, and the swap goes through the raw pointer without
        // forming an intermediate reference.
        unsafe { std::ptr::replace(dist_field, std::ptr::null_mut()) }
    }

    /// Reborrow the child at `index` as an exclusive [`QueryNodeMut`].
    ///
    /// The returned view borrows `*self`, so the parent cannot be read or
    /// mutated while it is live. Exclusivity therefore propagates down the
    /// subtree by construction — no further `unsafe` assertion is required.
    ///
    /// # Panics
    ///
    /// Panics if `index >= self.num_children()`.
    pub fn child_mut(&mut self, index: usize) -> QueryNodeMut<'_> {
        // The returned view's lifetime is tied to `&mut self` by the signature,
        // so the parent stays exclusively borrowed while the child is live even
        // though `child_ptr` itself only reads.
        QueryNodeMut(child_ptr(self.as_ref().as_ffi_ref(), index), PhantomData)
    }
}

impl Deref for QueryNodeMut<'_> {
    type Target = QueryNodeRef;

    /// A shared [`QueryNodeRef`] view of this node, for handing to read-only
    /// evaluation once any mutation through this view is complete. Every
    /// shared-view method of [`QueryNodeRef`] (e.g.
    /// [`opts`](QueryNodeRef::opts), [`num_children`](QueryNodeRef::num_children))
    /// is therefore reachable on a [`QueryNodeMut`] without re-implementation.
    ///
    /// The returned reference borrows `*self`, so a read view (or anything
    /// derived from it, e.g. via [`opts`](QueryNodeRef::opts)) cannot be held
    /// across — and therefore cannot alias — a mutation through this
    /// [`QueryNodeMut`]: while the `&QueryNodeRef` is live, `self` is
    /// shared-borrowed and the `&mut self` methods are unreachable.
    fn deref(&self) -> &QueryNodeRef {
        // SAFETY: `QueryNodeMut` and `QueryNodeRef` are both
        // `#[repr(transparent)]` over `NonNull<ffi::RSQueryNode>`, so they share
        // an identical layout and a `&QueryNodeMut` can be reinterpreted as a
        // `&QueryNodeRef`. The shared borrow of `self` is carried into the
        // returned reference's lifetime.
        unsafe { &*(self as *const Self as *const QueryNodeRef) }
    }
}

impl AsRef<QueryNodeRef> for QueryNodeMut<'_> {
    fn as_ref(&self) -> &QueryNodeRef {
        self
    }
}

/// The number of children of `node` (0 when the `children` pointer is null).
fn children_len(node: &ffi::RSQueryNode) -> usize {
    let children = node.children;
    if children.is_null() {
        return 0;
    }
    // SAFETY: `children` is a non-null `array_*`-managed pointer.
    unsafe { ffi::array_len_func(children.cast()) as usize }
}

/// Pointer to `node`'s child at `index`.
///
/// # Panics
///
/// Panics if `index >= children_len(node)`.
fn child_ptr(node: &ffi::RSQueryNode, index: usize) -> NonNull<ffi::RSQueryNode> {
    let n = children_len(node);
    assert!(index < n, "index {index} out of bounds (num_children: {n})");
    // SAFETY: `children` is non-null (`n > 0`) and `index < n`, so `add` stays
    // within the `array_*` allocation.
    let slot = unsafe { node.children.add(index) };
    // SAFETY: the slot is within bounds; dereference yields a valid child
    // pointer.
    let child = unsafe { *slot };
    // SAFETY: all children in the AST are valid, non-null nodes.
    unsafe { NonNull::new_unchecked(child) }
}

/// Read one side of a lex range: a null pointer is an unbounded side, and a
/// non-null one is a bound whose inclusivity `inclusive` carries.
///
/// # Safety
///
/// A non-null `ptr` must point to a NUL-terminated string that stays valid and
/// unmutated for `'a`.
const unsafe fn char_ptr_to_bound<'a>(ptr: *mut c_char, inclusive: bool) -> Bound<&'a CStr> {
    if ptr.is_null() {
        return Bound::Unbounded;
    }
    // SAFETY: guaranteed by the caller.
    let s = unsafe { CStr::from_ptr(ptr) };
    if inclusive {
        Bound::Included(s)
    } else {
        Bound::Excluded(s)
    }
}
