/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Lightweight mock for [`ffi::RSQueryNode`] that avoids linking any C code
//! beyond the `array_*` helpers needed for children arrays.

use std::{
    alloc::{Layout, alloc_zeroed, dealloc},
    ffi::c_char,
    ptr::NonNull,
};

use inverted_index::NumericFilter;
use query_types::{QueryNodeOptions, QueryNodeType};
use rqe_core::DocId;

/// Owns a heap-allocated [`ffi::RSQueryNode`].
///
/// Uses raw pointers for storage to avoid Stacked Borrows violations (see
/// `rqe_iterators_test_utils::MockContext` for the rationale).
///
/// Auxiliary allocations (e.g. a dummy `FieldSpec`) are kept alive via
/// `_aux` and freed on drop.
pub struct MockQueryNode {
    node: *mut ffi::RSQueryNode,
    /// Auxiliary heap allocations that must outlive the node.
    _aux: Vec<AuxAlloc>,
    /// Whether the node's token buffer belongs to the Redis allocator, as
    /// [`with_redis_token`](MockQueryNode::with_redis_token) leaves it. Drop
    /// then frees whatever the token addresses *at that point*, which is not
    /// necessarily the buffer that constructor allocated.
    redis_allocated_token: bool,
}

/// A type-erased heap allocation freed on drop.
struct AuxAlloc {
    ptr: *mut u8,
    layout: Layout,
}

impl Drop for AuxAlloc {
    fn drop(&mut self) {
        // SAFETY: `ptr` was allocated with `alloc_zeroed` using `layout`.
        unsafe { dealloc(self.ptr, self.layout) }
    }
}

/// Allocate a writable, NUL-terminated copy of `content` on the heap.
///
/// The allocation spans one byte more than `content`: the copy, then the
/// terminator an in-place token rewrite reads past the end and re-writes at the
/// shortened end. Allocated raw rather than as a [`Vec`] so the pointer handed to
/// the node has provenance over the whole buffer, matching how the node itself is
/// stored (see [`MockQueryNode`]).
///
/// The returned [`AuxAlloc`] both keeps the allocation alive and addresses it,
/// through its [`ptr`](AuxAlloc::ptr).
fn alloc_token_aux(content: &[u8]) -> AuxAlloc {
    let layout = Layout::array::<c_char>(content.len() + 1).expect("token layout must be valid");
    // SAFETY: the layout is never zero-sized — the terminator alone accounts for a
    // byte — and zeroing it leaves that terminator in place.
    let ptr = unsafe { alloc_zeroed(layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` owns `content.len() + 1` writable bytes and cannot overlap a
    // caller's slice, so the copy fits and leaves the zeroed final byte untouched.
    unsafe { std::ptr::copy_nonoverlapping(content.as_ptr(), ptr, content.len()) };
    AuxAlloc { ptr, layout }
}

/// A [`QueryNodeType`] whose union payload begins with an [`ffi::RSToken`].
///
/// These four are exactly the node types [`MockQueryNode::with_token`] accepts:
/// [`Token`](QueryNodeType::Token)'s payload *is* a token, and the prefix, fuzzy
/// and verbatim payloads each start with one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenNodeType {
    Token,
    Prefix,
    Fuzzy,
    WildcardQuery,
}

impl From<TokenNodeType> for QueryNodeType {
    fn from(type_: TokenNodeType) -> Self {
        match type_ {
            TokenNodeType::Token => Self::Token,
            TokenNodeType::Prefix => Self::Prefix,
            TokenNodeType::Fuzzy => Self::Fuzzy,
            TokenNodeType::WildcardQuery => Self::WildcardQuery,
        }
    }
}

impl Drop for MockQueryNode {
    fn drop(&mut self) {
        // SAFETY: `self.node` is a valid, owned allocation. If `children` is
        // non-null it was allocated via `array_new_sz` and must be freed with
        // `array_free`.
        //
        // `redis_allocated_token` is set only by `with_redis_token`, which requires a
        // token-carrying `type_` and never changes after construction, so
        // whenever it is true the union's active member is (or begins with)
        // an `RSToken` here too -- the same invariant that constructor's own
        // SAFETY comment establishes at construction time. `tok.str_` is
        // whatever that field addresses now, not necessarily the buffer
        // `with_redis_token` allocated: a callee such as `RSTokenMut::normalize_tag` may
        // have freed that one and written back a replacement, but only ever
        // one it obtained from the same `RedisModule_Alloc`/`RedisModule_Free`
        // pair -- so at most one live Redis-allocator allocation is addressed
        // here, never a dangling or already-freed pointer. `RedisModule_Free`
        // is installed by the same test harness `with_redis_token` relies on
        // to install `RedisModule_Alloc`.
        unsafe {
            if self.redis_allocated_token {
                let tok = &*(&raw const (*self.node).__bindgen_anon_1).cast::<ffi::RSToken>();
                if !tok.str_.is_null() {
                    let rm_free =
                        redis_module::RedisModule_Free.expect("Redis allocator not available");
                    rm_free(tok.str_.cast::<std::ffi::c_void>());
                }
            }
            // A group's evaluation hands the node the numeric filters it builds, which the node
            // frees, as `QueryNode_Free` does.
            if (*self.node).type_ == QueryNodeType::Nested {
                let nested =
                    &*(&raw const (*self.node).__bindgen_anon_1).cast::<ffi::QueryNestedNode>();
                if !nested.filters.is_null() {
                    for i in 0..ffi::array_len_func(nested.filters.cast()) {
                        // Allocated as `NewNumericFilter` allocates, a `Box`.
                        let filter = (*nested.filters.add(i as usize)).cast::<NumericFilter>();
                        drop(Box::from_raw(filter));
                    }
                    ffi::array_free(nested.filters.cast());
                }
            }
            let children = (*self.node).children;
            if !children.is_null() {
                ffi::array_free(children.cast());
            }
            dealloc(self.node.cast(), Layout::new::<ffi::RSQueryNode>());
        }
    }
}

impl MockQueryNode {
    pub fn new(type_: QueryNodeType) -> Self {
        // SAFETY: zeroed allocation is valid for `RSQueryNode` (all-zeros is a
        // valid bit pattern for the C struct); pointer is non-null-checked.
        unsafe {
            let node = alloc_zeroed(Layout::new::<ffi::RSQueryNode>()).cast::<ffi::RSQueryNode>();
            assert!(!node.is_null());
            (*node).type_ = type_;
            // Outside a NESTED group, as `NewTagNode` and `NewNumericNode` build them.
            let union_ptr = &raw mut (*node).__bindgen_anon_1;
            match type_ {
                QueryNodeType::Tag => (*union_ptr.cast::<ffi::QueryTagNode>()).subField = u8::MAX,
                QueryNodeType::Numeric => {
                    (*union_ptr.cast::<ffi::QueryNumericNode>()).subField = u8::MAX;
                }
                _ => {}
            }

            Self {
                node,
                _aux: Vec::new(),
                redis_allocated_token: false,
            }
        }
    }

    pub fn as_non_null(&self) -> NonNull<ffi::RSQueryNode> {
        NonNull::new(self.node).expect("node should not be null")
    }

    pub fn as_ptr(&self) -> *mut ffi::RSQueryNode {
        self.node
    }

    pub fn opts_mut(&mut self) -> &mut QueryNodeOptions {
        // SAFETY: `self.node` is a valid, exclusively-owned allocation.
        unsafe { &mut (*self.node).opts }
    }

    /// Panic in debug builds unless the node carries `type_`.
    ///
    /// Each setter below writes through one variant of the node's payload union,
    /// which is the active one only for the matching node type. Writing through
    /// the wrong one is a type confusion that surfaces far from the setter, and
    /// the node knows its own type — so the setters check it here rather than
    /// leave it to the caller.
    fn debug_assert_type(&self, type_: QueryNodeType) {
        // SAFETY: `self.node` is a valid, exclusively-owned allocation.
        debug_assert_eq!(unsafe { (*self.node).type_ }, type_);
    }

    /// Set the `nf` field of the numeric-node union variant.
    pub fn set_numeric_filter(&mut self, nf: *mut NumericFilter) {
        self.debug_assert_type(QueryNodeType::Numeric);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // Numeric, per the assertion above, so the `nn` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            (*union_ptr.cast::<ffi::QueryNumericNode>()).nf = nf.cast();
        }
    }

    /// Set the `gf` field of the geo-node union variant.
    pub fn set_geo_filter(&mut self, gf: *mut ffi::GeoFilter) {
        self.debug_assert_type(QueryNodeType::Geo);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // Geo, per the assertion above, so the `gn` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            (*union_ptr.cast::<ffi::QueryGeofilterNode>()).gf = gf;
        }
    }

    /// Set the `geomq` field of the geometry-node union variant.
    ///
    /// The caller must keep `geomq` (and the [`ffi::FieldSpec`] it points at)
    /// valid for as long as the node is used.
    pub fn set_geometry(&mut self, geomq: *mut ffi::GeometryQuery) {
        self.debug_assert_type(QueryNodeType::Geometry);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // Geometry, per the assertion above, so the `gmn` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            (*union_ptr.cast::<ffi::QueryGeometryNode>()).geomq = geomq;
        }
    }

    /// Set the `vq` field of the vector-node union variant.
    ///
    /// `vq` (and the [`ffi::FieldSpec`] it names) must outlive this
    /// [`MockQueryNode`]: evaluation reads the field name out of it to derive the
    /// default score field, and may take ownership of the node's distance field
    /// by storing it in `vq.scoreField`.
    pub fn set_vector_query(&mut self, vq: *mut ffi::VectorQuery) {
        self.debug_assert_type(QueryNodeType::Vector);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // Vector, per the assertion above, so the `vn` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            (*union_ptr.cast::<ffi::QueryVectorNode>()).vq = vq;
        }
    }

    /// Set the `svn` variant of a sparse-vector node: the field it queries and
    /// the query vector, in the HASH value encoding.
    ///
    /// `blob` must outlive this [`MockQueryNode`]: the node borrows it, as it
    /// borrows the request's PARAMS in production.
    pub fn set_sparse_vector(&mut self, field_index: ffi::t_fieldIndex, blob: &[u8]) {
        self.debug_assert_type(QueryNodeType::SparseVector);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // SparseVector, per the assertion above, so the `svn` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            let svn = &mut *union_ptr.cast::<ffi::QuerySparseVectorNode>();
            svn.fieldIndex = field_index;
            svn.blob = blob.as_ptr().cast();
            svn.blobLen = blob.len();
        }
    }

    /// Set the `prefix` and `suffix` fields of the prefix-node union variant.
    pub fn set_prefix_mode(&mut self, prefix: bool, suffix: bool) {
        self.debug_assert_type(QueryNodeType::Prefix);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // Prefix, per the assertion above, so the `pfx` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            let pfx = &mut *union_ptr.cast::<ffi::QueryPrefixNode>();
            pfx.prefix = prefix;
            pfx.suffix = suffix;
        }
    }

    /// Set the `maxDist` field of the fuzzy-node union variant: the maximum
    /// Levenshtein distance between the query token and a term it expands to.
    ///
    /// Zero-initialising the node leaves this at 0, which would only ever match
    /// the token itself, so a fuzzy test must set it explicitly.
    pub fn set_fuzzy_max_dist(&mut self, max_dist: i32) {
        self.debug_assert_type(QueryNodeType::Fuzzy);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // Fuzzy, per the assertion above, so the `fz` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            (*union_ptr.cast::<ffi::QueryFuzzyNode>()).maxDist = max_dist;
        }
    }

    /// Set the bounds of the lex-range-node union variant.
    ///
    /// A null pointer leaves that side unbounded, which zero-initialising the
    /// node already does, so only a bounded side needs setting.
    pub fn set_lex_range(
        &mut self,
        begin: *mut std::ffi::c_char,
        include_begin: bool,
        end: *mut std::ffi::c_char,
        include_end: bool,
    ) {
        self.debug_assert_type(QueryNodeType::LexRange);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // LexRange, per the assertion above, so the `lxrng` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            let lxrng = &mut *union_ptr.cast::<ffi::QueryLexRangeNode>();
            lxrng.begin = begin;
            lxrng.includeBegin = include_begin;
            lxrng.end = end;
            lxrng.includeEnd = include_end;
        }
    }

    /// Set the `exact` field of the phrase-node union variant.
    pub fn set_phrase_exact(&mut self, exact: i32) {
        self.debug_assert_type(QueryNodeType::Phrase);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // Phrase, per the assertion above, so the `pn` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            (*union_ptr.cast::<ffi::QueryPhraseNode>()).exact = exact;
        }
    }

    /// Build a token-carrying node whose [`ffi::RSToken`] addresses a writable,
    /// NUL-terminated copy of `content` that the node owns.
    ///
    /// A query-node token is not read-only — evaluation rewrites some in place —
    /// so a mock token needs backing that is writable, terminated one byte past
    /// its content, and alive for as long as the node. Rather than leave those to
    /// a caller's `unsafe` promise, this owns the buffer and copies into it, and
    /// takes a [`TokenNodeType`] so the payload it writes through is the active
    /// union variant by construction. That is the whole of what
    /// [`QueryNodeMut::token_mut`] needs from a node, discharged by the types.
    ///
    /// `content` is the string *without* a terminator, and is taken as bytes
    /// rather than a [`CStr`](std::ffi::CStr) because a token is binary data: an
    /// interior NUL is legal content, and merely ends the string as far as C is
    /// concerned.
    ///
    /// The token's `flags`/`expanded` bitfields keep their zeroed defaults.
    ///
    /// [`QueryNodeMut::token_mut`]: crate::QueryNodeMut::token_mut
    pub fn with_token(type_: TokenNodeType, content: impl AsRef<[u8]>) -> Self {
        let content = content.as_ref();
        let alloc = alloc_token_aux(content);
        let str_ = alloc.ptr.cast::<c_char>();
        let mut this = Self::new(type_.into());
        this._aux.push(alloc);

        // SAFETY: `self.node` is valid and exclusively owned, and `type_` is a
        // token-carrying type, so the union's active member either is an `RSToken`
        // or begins with one.
        unsafe {
            let union_ptr = &raw mut (*this.node).__bindgen_anon_1;
            let tok = &mut *union_ptr.cast::<ffi::RSToken>();
            tok.str_ = str_;
            tok.len = content.len();
        }

        this
    }

    /// Like [`with_token`](MockQueryNode::with_token), but the token buffer is
    /// allocated with `RedisModule_Alloc` instead of the Rust global allocator,
    /// so a callee may legitimately `rm_free` it and hand back a replacement.
    ///
    /// This exists for the query paths that rewrite the token they are given:
    /// lowercasing a tag token whose lowered form outgrows its buffer frees the
    /// original and rewrites the token's pointer and length. Drop therefore
    /// frees whatever the token addresses *at drop time* — not the buffer
    /// allocated here — which is correct whether or not the callee replaced it,
    /// since both buffers come from the same allocator. The buffer is not
    /// tracked in `_aux`, which frees with the Rust allocator.
    ///
    /// Prefer [`with_token`](MockQueryNode::with_token): this constructor is
    /// only sound for callees documented to own the buffer, and it cannot run
    /// under Miri, which does not support the `RedisModule_Alloc` extern.
    pub fn with_redis_token(type_: TokenNodeType, content: impl AsRef<[u8]>) -> Self {
        let content = content.as_ref();
        // SAFETY: the allocator externs are installed by the test harness, which
        // is the only context this `unittest`-gated module is compiled into.
        let rm_alloc =
            unsafe { redis_module::RedisModule_Alloc.expect("Redis allocator not available") };
        // The terminator the escape-removal rewrite writes past the shortened
        // end accounts for the extra byte, as it does in `alloc_token_aux`.
        // SAFETY: the length is non-zero — the terminator alone accounts for a
        // byte — and the allocator is installed, per the call above.
        let buf = unsafe { rm_alloc(content.len() + 1) }.cast::<u8>();
        assert!(!buf.is_null());
        // SAFETY: `buf` owns `content.len() + 1` writable bytes and cannot
        // overlap the caller's slice, so the copy fits and leaves the final byte
        // for the terminator written below.
        unsafe {
            std::ptr::copy_nonoverlapping(content.as_ptr(), buf, content.len());
            buf.add(content.len()).write(0);
        }

        let mut this = Self::new(type_.into());
        this.redis_allocated_token = true;

        // SAFETY: `this.node` is valid and exclusively owned, and `type_` is a
        // token-carrying type, so the union's active member either is an
        // `RSToken` or begins with one.
        unsafe {
            let union_ptr = &raw mut (*this.node).__bindgen_anon_1;
            let tok = &mut *union_ptr.cast::<ffi::RSToken>();
            tok.str_ = buf.cast::<c_char>();
            tok.len = content.len();
        }

        this
    }

    /// Allocate a children array and populate it with the given child pointers.
    pub fn set_children(&mut self, children: &[*mut ffi::RSQueryNode]) {
        // SAFETY: `array_new_sz` allocates a tracked array with the given
        // length; `copy_nonoverlapping` fills the data region. `self.node` is
        // valid and exclusively owned.
        unsafe {
            let arr = ffi::array_new_sz(
                std::mem::size_of::<*mut ffi::RSQueryNode>() as u16,
                0,
                children.len() as u32,
            )
            .cast::<*mut ffi::RSQueryNode>();
            assert!(!arr.is_null());
            std::ptr::copy_nonoverlapping(children.as_ptr(), arr, children.len());
            (*self.node).children = arr;
        }
    }

    /// Set the fields of the IDs-node union variant.
    ///
    /// `keys` and `doc_ids` must outlive this `MockQueryNode`.
    pub fn set_ids(
        &mut self,
        keys: *mut *mut redis_module::raw::RedisModuleString,
        doc_ids: *mut DocId,
        len: usize,
    ) {
        // SAFETY: `self.node` is valid and exclusively owned; the caller
        // guarantees the node type is Ids so the `fn` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            let ids = &mut *union_ptr.cast::<ffi::QueryIdFilterNode>();
            ids.keys = keys;
            ids.docIds = doc_ids;
            ids.len = len;
        }
    }

    /// Set the missing-node union variant's `fieldIndex`, mirroring
    /// `NewMissingNode` (`query.c`).
    pub fn set_missing_field_index(&mut self, field_index: rqe_core::FieldIndex) {
        self.debug_assert_type(QueryNodeType::Missing);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // Missing, per the assertion above, so the `miss` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            (*union_ptr.cast::<ffi::QueryMissingNode>()).fieldIndex = field_index;
        }
    }

    /// Set the nested-node union variant's `fieldIndex`, mirroring `NewNestedNode`
    /// (`query.c`).
    pub fn set_compound_field_index(&mut self, field_index: rqe_core::FieldIndex) {
        self.debug_assert_type(QueryNodeType::Nested);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // Nested, per the assertion above, so the `nested` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            (*union_ptr.cast::<ffi::QueryNestedNode>()).fieldIndex = field_index;
        }
    }

    /// Set the sub-field a tag or numeric node reads under a nested node, as the
    /// parser does inside a `@field:( … )` group.
    pub fn set_sub_field(&mut self, sub_field: u8) {
        // SAFETY: `self.node` is valid and exclusively owned; the match picks the
        // union variant active for the node's type.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            match (*self.node).type_ {
                QueryNodeType::Tag => (*union_ptr.cast::<ffi::QueryTagNode>()).subField = sub_field,
                QueryNodeType::Numeric => {
                    (*union_ptr.cast::<ffi::QueryNumericNode>()).subField = sub_field;
                }
                other => panic!("a {other} node reads no sub-field"),
            }
        }
    }

    /// Set the tag-node union variant's `fieldIndex`, mirroring `NewTagNode`
    /// (`query.c`).
    pub fn set_tag_field_index(&mut self, field_index: rqe_core::FieldIndex) {
        self.debug_assert_type(QueryNodeType::Tag);
        // SAFETY: `self.node` is valid and exclusively owned; the node type is
        // Tag, per the assertion above, so the `tag` variant is active.
        unsafe {
            let union_ptr = &raw mut (*self.node).__bindgen_anon_1;
            (*union_ptr.cast::<ffi::QueryTagNode>()).fieldIndex = field_index;
        }
    }
}
