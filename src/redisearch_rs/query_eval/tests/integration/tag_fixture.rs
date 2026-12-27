/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

// The QN_TAG fixture, textually included by `integration/tag.rs` and by
// `tag_memory_pressure.rs`, a test binary of its own.

use std::{
    ffi::{CStr, CString},
    ptr,
};

use index_result::{RSIndexResult, RawAggregateResult};
use query::mock::{MockQueryNode, TokenNodeType};
use query_eval::{Config, EvalResult, QueryEvalContext, QueryNode, QueryNodeMut, QueryNodeRef, eval_node};
use query_flags::{QEFlag, QEFlags};
use query_types::{QueryNodeFlags, QueryNodeType};
use rqe_core::DocId;
use rqe_iterators::{IteratorsConfig, RQEIterator};
use rqe_iterators_test_utils::{
    ContractChecker, GlobalGuard, TestContext, assert_current_contract, with_c_globals_locked,
};

/// A tag value and the documents indexed under it. Owned rather than
/// `&'static`, because the cap and timeout fixtures generate their value sets.
type Indexed = (Vec<u8>, Vec<DocId>);

/// The tag values the fixture indexes. Byte strings throughout: a tag value is
/// binary data, and only a value no `str` can hold tests that it is treated so.
const TAG_APPLE: &[u8] = b"apple"; // docs 1, 2
const TAG_APRICOT: &[u8] = b"apricot"; // docs 2, 3 -- doc 2 is the overlap
const TAG_BANANA: &[u8] = b"banana"; // docs 3, 4
const TAG_PHRASE: &[u8] = b"red apple"; // doc 5 -- the phrase-join target
const TAG_BINARY: &[u8] = b"caf\xff"; // doc 6 -- 0xff appears in no UTF-8 sequence; codespell:ignore caf
const TAG_NUL: &[u8] = b"ab\0cd"; // doc 7
const TAG_FIELD_NAME: &[u8] = b"tag_field";
const TAG_NUL_HEAD: &[u8] = b"ab"; // doc 8 -- what a truncated lookup of TAG_NUL hits
const TAG_NUL_PHRASE_JOINED: &[u8] = b"ab x"; // doc 9 -- what a strlen-based join would build from TAG_NUL
const TAG_NUL_PHRASE_WHOLE: &[u8] = b"ab\0cd x"; // doc 10 -- what the length-based join builds
// doc 11 -- the value production indexes for an empty tag field, and the only
// one the empty wildcard pattern can reach.
const TAG_EMPTY: &[u8] = b"";
// doc 12 -- a literal `*` in a value; matched by the wildcard `b*t`, since `*`
// matches a `*`.
const TAG_STAR: &[u8] = b"b*t";
// doc 13 -- matched by the wildcard `b*t` and by nothing that read the `*` as a
// literal.
const TAG_BAT: &[u8] = b"bat";
// doc 14 -- a second value under the suffix key `na`, so one key's term list
// outlives the cap.
const TAG_SULTANA: &[u8] = b"sultana";
// doc 15 -- lowering `CAFÉ` re-encodes to the same 5 bytes, so the token
// buffer is rewritten in place rather than replaced.
const TAG_CAFE: &[u8] = "café".as_bytes();
// doc 16 -- `İ` (U+0130, 2 bytes) lowers to `i` + U+0307 (3 bytes), so the
// result outgrows its buffer and `normalize_tag` replaces it.
const TAG_DOTTED: &[u8] = "i\u{307}stanbul".as_bytes();
// doc 17 -- an ASCII control byte, not a letter, so a case-insensitive lookup
// takes `unicode_tolower`'s in-place fast path rather than the reallocating
// slow path a non-ASCII byte like `TAG_BINARY` forces.
const TAG_BINARY_ASCII: &[u8] = b"caf\x01"; // codespell:ignore caf
// no documents -- shares the `ap` prefix, and is skipped by every expansion
// that finds it.
const TAG_NO_DOCS: &[u8] = b"apogee";

/// How many generated values the timeout tests index. Comfortably more than the
/// 100 traversal steps between two clock probes (see [`Timeout`]), so an
/// expired deadline is certain to cut the scan short and equally certain not
/// to cut it to nothing.
const TIMEOUT_VALUES: u32 = 500;

/// A node weight that is neither the unit weight a per-expansion reader
/// carries nor the zero that selects `quickExit`, so a test reading a weight
/// back can tell all three apart.
const NODE_WEIGHT: f64 = 5.0;

/// A `CLOCK_MONOTONIC_RAW` deadline one second after boot: in the past for any
/// process that can run this test.
const EXPIRED_DEADLINE: ffi::timespec = ffi::timespec {
    tv_sec: 1,
    tv_nsec: 0,
};

/// Adapt byte literals to owned [`Indexed`] pairs, so a test can keep writing
/// its value set inline.
fn values(pairs: &[(&[u8], &[DocId])]) -> Vec<Indexed> {
    pairs
        .iter()
        .map(|(value, docs)| (value.to_vec(), docs.to_vec()))
        .collect()
}

/// The default value set: [`TAG_APPLE`], [`TAG_APRICOT`], [`TAG_BANANA`] and
/// [`TAG_PHRASE`] -- so a pattern matching everything yields `[1, 2, 3, 4,
/// 5]`. Every other constant belongs to the tests that name it.
fn fruit() -> Vec<Indexed> {
    values(&[
        (TAG_APPLE, &[1, 2]),
        (TAG_APRICOT, &[2, 3]),
        (TAG_BANANA, &[3, 4]),
        (TAG_PHRASE, &[5]),
    ])
}

/// `count` values `az0000`, `az0001`, ... each holding one document, ids
/// starting at `first_doc_id`. Used where a scan has to be long enough to be
/// capped or to reach a clock probe; see the timeout granularity note on
/// [`Timeout`].
fn generated(count: u32, first_doc_id: DocId) -> Vec<Indexed> {
    (0..count)
        .map(|i| {
            (
                format!("az{i:06}").into_bytes(),
                vec![first_doc_id + DocId::from(i)],
            )
        })
        .collect()
}

/// What kind of tag field the node names -- which decides whether evaluation
/// gets past its first line, and which expansions consult a suffix trie.
enum TagField {
    /// A tag field with a populated index and no suffix trie, as a field
    /// created without `WITHSUFFIXTRIE` has.
    Indexed,
    /// A tag field carrying both halves of `WITHSUFFIXTRIE`: the
    /// `FieldSpec_WithSuffixTrie` option and the `TagIndex.suffix` trie itself
    /// -- production always sets them together, so the fixture does too.
    IndexedWithSuffixTrie,
    /// A tag field whose index was never created, as a field no document has
    /// ever been written to leaves it.
    NoIndex,
}

/// A child of the tag node, one variant per node type a tag node admits.
enum Child {
    /// A plain `@tag:{value}` term.
    Token(&'static [u8]),
    /// A `@tag:{pat*}` expansion. `prefix`/`suffix` are the anchoring flags the
    /// parser sets from where the `*`s sit: `suffix` off is `TM_PREFIX_MODE`
    /// (`pat*`), `suffix` alone is `TM_SUFFIX_MODE` (`*pat`), and both is
    /// `TM_CONTAINS_MODE` (`*pat*`) -- both off is not a state the parser can
    /// produce. On a [`TagField::IndexedWithSuffixTrie`] field the two
    /// `suffix`-anchored modes take the suffix-trie walk instead.
    Prefix {
        pattern: &'static [u8],
        prefix: bool,
        suffix: bool,
    },
    /// A `@tag:{w'pat'}` wildcard expansion.
    WildcardQuery(&'static [u8]),
    /// A `@tag:{multi word value}` phrase, whose children are always tokens.
    Phrase(&'static [&'static [u8]]),
    /// A `@tag:>{bound}` range, and its `>=`, `<` and `<=` spellings. Each side
    /// is `None` when unbounded, otherwise the bound and whether it is included:
    /// `>` is an excluded `begin`, `<=` an included `end`.
    LexRange {
        begin: Option<(&'static [u8], bool)>,
        end: Option<(&'static [u8], bool)>,
    },
}

/// What deadline the search context carries while the node is evaluated.
///
/// `trie_rs`' `IteratorTimeoutState` probes the clock once per 100 traversal
/// advances, so a deadline in the past does not truncate a small scan at all
/// -- the timeout tests index [`TIMEOUT_VALUES`] generated values instead and
/// assert the expansion is *strictly smaller* than the untimed one and
/// non-empty, rather than an exact doc set.
enum Timeout {
    /// `sctx->time.timeout` left at `{0, 0}`, which the trie iterator reads as
    /// no deadline at all -- the production default in these fixtures.
    NoTimeout,
    /// [`EXPIRED_DEADLINE`], with timeout checks enabled: the scan stops at
    /// the first clock probe past it.
    Expired,
    /// [`EXPIRED_DEADLINE`] with `skipTimeoutChecks` set, which stops the
    /// evaluator installing it on the trie iterator at all.
    ExpiredButSkipped,
    /// A blocked-client cycle whose cancellation marker is already published.
    /// It carries no deadline, so a walk that only reads the clock deadline
    /// sees nothing to enforce.
    BlockedClientCancelled,
}

/// The two request flags tag evaluation reads as "this is a hybrid
/// subquery". They are alternatives, never both set at once.
enum Hybrid {
    /// `QEXEC_F_IS_HYBRID_SEARCH_SUBQUERY`.
    SearchSubquery,
    /// `QEXEC_F_IS_HYBRID_VECTOR_AGGREGATE_SUBQUERY`.
    VectorAggregateSubquery,
}

/// How to build a [`TagFixture`]. Each test sets only the knob it exercises
/// and leaves the rest at [`TagOptions::default`].
struct TagOptions {
    /// The tag values indexed before the node is evaluated. See [`fruit`] for
    /// the default set.
    values: Vec<Indexed>,
    /// The kind of tag field the node names; see [`TagField`].
    field: TagField,
    /// Sets `TagField_CaseSensitive` on the field, which decides whether the
    /// query token is lowercased -- and, for a value carrying a NUL, whether
    /// the lookup keeps its full length.
    case_sensitive: bool,
    /// The node's children, one [`Child`] per `@tag:{...}` term the query
    /// parser would build.
    children: Vec<Child>,
    /// The node's weight, which reaches the child readers, the union above
    /// them, and the `quickExit` decision.
    weight: f64,
    /// Drives `quickExit` through `q->inNotSubTree` rather than a zero weight.
    in_not_sub_tree: bool,
    /// Which hybrid subquery flag to set on the request, if any. Either one
    /// zeroes the weight child readers are opened with, leaving the node's
    /// own weight -- and so the union's weight and `quickExit` -- alone.
    /// `None` leaves the request non-hybrid.
    hybrid: Option<Hybrid>,
    /// Overrides `QueryEvalCtx.config->maxPrefixExpansions`, the cap on how
    /// many readers one expansion opens. `None` leaves the production
    /// default. This is *not* [`Config::max_prefix_expansions`]: `q->config` is
    /// the FFI [`IteratorsConfig`] [`TestContext`] allocates, never the
    /// [`Config`] threaded into [`eval_node`].
    max_prefix_expansions: Option<u32>,
    /// Overrides `QueryEvalCtx.config->minTermPrefix`. `None` leaves the
    /// production default of 2.
    min_term_prefix: Option<u32>,
    /// What deadline `sctx->time` carries.
    timeout: Timeout,
    /// Which documents get their posting written with `hasFieldExpiration`
    /// set. A posting written with it unset skips the expiration check
    /// unconditionally, regardless of what
    /// [`TestContext::mark_index_expired`] later marks.
    ///
    /// The field's own `t_fieldIndex` is not a knob here: it comes from
    /// wherever [`TagFixture`] actually adds the field to its spec (via
    /// [`TestContext::add_field`]), which for every field but `context`'s own
    /// unused one is never `0` -- so a port that hardcodes field index `0`
    /// when checking a record's expiration state, instead of using the
    /// node's real one, fails the same way whatever that real index turns
    /// out to be.
    field_expiration_docs: &'static [DocId],
    /// The `$yield_value_as` alias the node loads its matched tag under, if any.
    alias: Option<&'static CStr>,
}

// Hand-written, *not* derived: a derived `Default` would give `weight: 0.0` --
// one of `quickExit`'s two disjuncts -- and an empty value set, so every test
// that left them alone would silently take the quick-exit path and find
// nothing.
impl Default for TagOptions {
    fn default() -> Self {
        Self {
            values: fruit(), // NOT `Vec::new()`
            field: TagField::Indexed,
            case_sensitive: false,
            children: Vec::new(),
            weight: 1.0, // NOT `0.0` -- see above
            in_not_sub_tree: false,
            hybrid: None,
            max_prefix_expansions: None,
            min_term_prefix: None,
            timeout: Timeout::NoTimeout,
            field_expiration_docs: &[],
            alias: None,
        }
    }
}

/// Populate `idx` with `values`, and its suffix trie too when `with_suffix` --
/// via the same `TagIndex_Index` (posting write) + `TagIndex_Commit`
/// (trie-value insert and, when `idx` has one, suffix trie) phases real
/// document indexing uses.
///
/// `TagIndex_Index`/`TagIndex_Commit` take `const char **` and measure each
/// value with `strlen`, so a value carrying an embedded NUL can't be
/// represented through them -- matching production, which is `strlen`-based
/// the same way, so no document write could produce such a value either.
/// Those values fall back to [`index_value_raw`], purely so the
/// query-evaluation tests can still probe that index state.
fn index_values(
    idx: *mut ffi::TagIndex,
    values: &[Indexed],
    with_suffix: bool,
    field_expiration_docs: &[DocId],
) {
    debug_assert!(!idx.is_null(), "idx must not be null");

    // Discarded: only `TagIndex_Index`/`TagIndex_Commit`'s effect on `idx`
    // matters here, never the accounting they report back through `stats`.
    // SAFETY: an all-zero bit pattern is a valid `IndexStats` -- every field
    // is a plain integer, pointer, or `struct timespec`, none of which need
    // anything beyond zero-initialisation, and nothing here ever calls
    // `IndexError_AddError`/`_Clear` on it to exercise the one field
    // (`indexError`) that owns heap allocations.
    let mut stats: ffi::IndexStats = unsafe { std::mem::zeroed() };

    for (value, doc_ids) in values {
        let Ok(cvalue) = CString::new(value.as_slice()) else {
            index_value_raw(idx, value, doc_ids, with_suffix, field_expiration_docs);
            continue;
        };
        let mut value_ptr = cvalue.as_ptr();
        for &doc_id in doc_ids {
            let index_ctx = ffi::TagIndexIndexCtx {
                batch: ptr::null_mut(),
                values: &mut value_ptr,
                n: 1,
                docId: doc_id,
                hasFieldExpiration: field_expiration_docs.contains(&doc_id),
                stats: &mut stats,
            };
            // SAFETY: `idx` is a valid, non-null `TagIndex` just created by
            // `TagIndex_Ensure`; `index_ctx.values` points at one live,
            // NUL-terminated string for the call's duration; `ctx` (the first
            // argument) is read only in disk mode, and `idx` was created with
            // a null `diskSpec` above.
            let indexed = unsafe { ffi::TagIndex_Index(ptr::null_mut(), idx, &index_ctx) };
            debug_assert!(indexed, "memory-mode TagIndex_Index is infallible");
            // SAFETY: same valid `idx`; `value_ptr` is the same live,
            // NUL-terminated string just indexed above; `stats` is
            // exclusively owned for the call's duration.
            unsafe { ffi::TagIndex_Commit(idx, &mut value_ptr, 1, &mut stats) };
        }
        if doc_ids.is_empty() {
            // No document ties this value to the index, so the loop above
            // never ran -- but the value must still be enumerable with a
            // NULL-reader, mirroring a value whose last document was GC'd
            // away while its trie entries linger (`TagIndex_OpenReader`'s
            // `NumDocs == 0` check is what a real reader relies on).
            //
            // `TagIndex_Commit` alone won't do it: in memory mode it never
            // touches `idx->values` (gated on `idx->diskSpec`), so a
            // brute-force scan would never see this value as a candidate.
            // Opening an empty inverted index first -- the same call
            // `TagIndex_Index` makes minus the posting -- puts it in
            // `idx->values` too, giving both enumerations below a
            // readerless value to skip.
            let mut sz: usize = 0;
            // SAFETY: `idx` is a valid, non-null `TagIndex` just created by
            // `TagIndex_Ensure`, and `value_ptr` is a live, NUL-terminated
            // string for the call's duration.
            let ii_ptr =
                unsafe { ffi::TagIndex_OpenIndex(idx, value_ptr, value.len(), 1, &mut sz) };
            assert!(!ii_ptr.is_null(), "TagIndex_OpenIndex returned null");
            // SAFETY: same valid `idx`; `value_ptr` is the same live,
            // NUL-terminated string just opened above; `stats` is
            // exclusively owned for the call's duration.
            unsafe { ffi::TagIndex_Commit(idx, &mut value_ptr, 1, &mut stats) };
        }
    }
}

/// Populate `idx` for one value that [`index_values`] cannot route through
/// `TagIndex_Index`/`TagIndex_Commit` because it contains an embedded NUL.
fn index_value_raw(
    idx: *mut ffi::TagIndex,
    value: &[u8],
    doc_ids: &[DocId],
    with_suffix: bool,
    field_expiration_docs: &[DocId],
) {
    debug_assert!(!idx.is_null(), "idx must not be null");

    let mut sz: usize = 0;
    // SAFETY: `idx` is a valid, non-null `TagIndex` just created by
    // `TagIndex_Ensure`, and `value` is a live byte slice for the
    // duration of the call.
    let ii_ptr = unsafe {
        ffi::TagIndex_OpenIndex(
            idx,
            value.as_ptr().cast(),
            value.len(),
            1, // CREATE_INDEX
            &mut sz,
        )
    };
    assert!(!ii_ptr.is_null(), "TagIndex_OpenIndex returned null");
    // `TagIndex_OpenIndex` calls `NewInvertedIndex_Ex` internally, so despite
    // the C type this is actually a Rust opaque `InvertedIndex`, as
    // `TestContext::tag` also relies on.
    let ii_opaque: *mut inverted_index::opaque::InvertedIndex = ii_ptr.cast();
    for &doc_id in doc_ids {
        let record: RSIndexResult = RSIndexResult::build_virt()
            .doc_id(doc_id)
            .has_field_expiration(field_expiration_docs.contains(&doc_id))
            .build();
        // SAFETY: `ii_opaque` is the valid pointer just obtained above.
        unsafe {
            inverted_index_ffi::InvertedIndex_WriteEntryGeneric(ii_opaque, &record);
        }
    }
    if with_suffix && !value.is_empty() {
        // SAFETY: `idx` is a valid `TagIndex` created with
        // `withSuffix = true`, so `idx.suffix` is a valid suffix
        // `TrieMap`.
        let suffix = unsafe { (*idx).suffix };
        // SAFETY: `suffix` is the valid suffix `TrieMap` just read above.
        unsafe {
            ffi::addSuffixTrieMap(suffix, value.as_ptr().cast(), value.len() as u32);
        }
    }
}

/// Build the [`MockQueryNode`] for one [`Child`], pushing any nested nodes it
/// must keep alive (a [`Child::Phrase`]'s own token children) onto
/// `grandchildren`.
///
/// Every token comes from [`MockQueryNode::with_redis_token`], as invariant (5)
/// of [`QueryNodeMut::new`] requires.
fn build_child(
    child: &Child,
    grandchildren: &mut Vec<MockQueryNode>,
    bounds: &mut Vec<CString>,
) -> MockQueryNode {
    match *child {
        Child::Token(value) => MockQueryNode::with_redis_token(TokenNodeType::Token, value),
        Child::Prefix {
            pattern,
            prefix,
            suffix,
        } => {
            let mut node = MockQueryNode::with_redis_token(TokenNodeType::Prefix, pattern);
            node.set_prefix_mode(prefix, suffix);
            node
        }
        Child::WildcardQuery(pattern) => {
            MockQueryNode::with_redis_token(TokenNodeType::WildcardQuery, pattern)
        }
        Child::Phrase(tokens) => {
            let mut node = MockQueryNode::new(QueryNodeType::Phrase);
            let mut ptrs = Vec::new();
            for &token in tokens {
                let child = MockQueryNode::with_redis_token(TokenNodeType::Token, token);
                ptrs.push(child.as_ptr());
                grandchildren.push(child);
            }
            node.set_children(&ptrs);
            node
        }
        Child::LexRange { begin, end } => {
            // The node reads each bound as a NUL-terminated string and never
            // rewrites it, so `bounds` owns them for as long as the node lives.
            let mut keep = |side: Option<(&'static [u8], bool)>| match side {
                None => (std::ptr::null_mut(), false),
                Some((value, included)) => {
                    let value = CString::new(value).expect("a test bound holds no interior NUL");
                    let ptr = value.as_ptr().cast_mut();
                    bounds.push(value);
                    (ptr, included)
                }
            };
            let (begin_ptr, include_begin) = keep(begin);
            let (end_ptr, include_end) = keep(end);
            let mut node = MockQueryNode::new(QueryNodeType::LexRange);
            node.set_lex_range(begin_ptr, include_begin, end_ptr, include_end);
            node
        }
    }
}

/// One document an iterator yielded, with what the result says about it.
#[derive(Debug, PartialEq)]
struct Match {
    doc_id: DocId,
    /// The weight of the result itself -- what it means depends on what the
    /// node built, which is exactly what the hybrid tests turn on:
    ///
    /// - a multi-child node's union carries `qn->opts.weight` verbatim, so
    ///   this stays the node weight even under a hybrid request;
    /// - a single-child node returns its child's own iterator, so this is the
    ///   *effective* weight -- a hybrid request zeroes it, and an expansion's
    ///   sub-union carries it while its per-expansion readers carry 1.
    weight: f64,
    /// The weights of the result's child records, in order, if it is an
    /// aggregate -- a union result's are the child iterators' current
    /// results.
    ///
    /// Empty for every bare `InvIdxTag` reader: a leaf carries no child
    /// records, so it's distinguishable from a one-record aggregate, which
    /// matters because a union reduction that returns a lone surviving child
    /// bare is one of the behaviours pinned here.
    ///
    /// The length also captures the arity `quickExit` is observed by: a
    /// quick-exit union stops at the first matching child, so this holds one
    /// entry however many children match.
    records: Vec<f64>,
}

/// The weights of `result`'s child records, or the empty vector if it is not
/// an aggregate. See [`Match::records`].
fn record_weights(result: &RSIndexResult<'_>) -> Vec<f64> {
    match result.as_aggregate() {
        None => Vec::new(),
        Some(RawAggregateResult::Borrowed(borrowed)) => {
            borrowed.records().iter().map(|r| r.get().weight).collect()
        }
        Some(RawAggregateResult::Owned(owned)) => {
            owned.records().iter().map(|r| r.weight).collect()
        }
    }
}

/// Check `it` against the iterator contract, then rewind it and replay it
/// into the documents it yields.
///
/// The contract check holds the C iterator to the same rules a ported Rust
/// one will have to meet. It rewinds only *between* its two passes and
/// leaves the iterator at EOF, so `drain` rewinds again before the replay --
/// otherwise the replay reads an exhausted iterator and every result is
/// empty.
fn drain(it: &mut ContractChecker<EvalResult<'_>>) -> Vec<Match> {
    assert_current_contract(it);
    it.rewind();

    let mut matches = Vec::new();
    while let Some(result) = it.read().expect("read must not fail while draining") {
        matches.push(Match {
            doc_id: result.doc_id,
            weight: result.weight,
            records: record_weights(result),
        });
    }
    matches
}

/// The doc ids of `drain(it)`, for the many tests that assert nothing else.
fn drain_doc_ids(it: &mut ContractChecker<EvalResult<'_>>) -> Vec<DocId> {
    drain(it).into_iter().map(|m| m.doc_id).collect()
}

/// Owns everything a `QN_TAG` evaluation borrows or mutates.
struct TagFixture {
    /// Registers the process-exit cleanup of the global spec dictionaries
    /// shared by every [`TestContext`]. Carried purely for that side effect.
    _guard: GlobalGuard,
    /// The evaluation context under test; also carries the query status,
    /// where the warning assertions read the node's effects.
    ///
    /// Declared before the [`TestContext`] it borrows from, so it is the
    /// first of the two to drop.
    ctx: QueryEvalContext,
    /// Owns the `sctx`, the `DocTable` and the `QueryEvalCtx` that `ctx`
    /// wraps, and the field the node names (added via
    /// [`TestContext::add_field`], so evaluation re-deriving the field
    /// through `IndexSpec.fields` -- rather than trusting the node's own
    /// `fs` pointer, see MOD-18356 -- finds it there).
    _context: TestContext,
    /// The `QN_TAG` node under evaluation.
    node: MockQueryNode,
    /// The node's children, and the phrase children's own token nodes, kept
    /// alive because the node holds raw pointers to them.
    _children: Vec<MockQueryNode>,
    /// The lex-range children's bound strings, kept alive for the same reason.
    _bounds: Vec<CString>,
    /// The field spec the node names, added to `_context`'s spec by [`new`](Self::new).
    /// For every [`TagField`] but [`TagField::NoIndex`] its `tagOpts.tagIndex`
    /// is a `TagIndex` this fixture created; `_context`'s own teardown frees
    /// it (`FieldSpec_Cleanup`, since the field is now really part of its
    /// spec), so nothing here does.
    field_spec: ptr::NonNull<ffi::FieldSpec>,
}

impl TagFixture {
    fn new(opts: TagOptions) -> Self {
        let _guard = GlobalGuard::default();

        let mut context = TestContext::tag(std::iter::empty());

        if opts.max_prefix_expansions.is_some() || opts.min_term_prefix.is_some() {
            let mut config = IteratorsConfig::default();
            if let Some(max) = opts.max_prefix_expansions {
                config.max_prefix_expansions = max;
            }
            if let Some(min) = opts.min_term_prefix {
                config.min_term_prefix = min;
            }
            context.set_iterators_config(config);
        }
        match opts.timeout {
            Timeout::NoTimeout => {}
            Timeout::Expired => context.set_search_time(EXPIRED_DEADLINE, false),
            Timeout::ExpiredButSkipped => context.set_search_time(EXPIRED_DEADLINE, true),
            Timeout::BlockedClientCancelled => context.set_blocked_client_cancelled(),
        }

        // Genuinely added to `context`'s spec, not a standalone allocation:
        // evaluation re-derives the field via `node.fieldIndex` into
        // `ctx.spec().fields` rather than trusting the node's own `fs` pointer
        // directly (MOD-18356), so the field has to actually live there for
        // that re-derivation to find it.
        let field_spec = context.add_field(TAG_FIELD_NAME);
        // SAFETY: `field_spec` was just added above and is exclusively ours to
        // set up before anything else can observe it.
        let field_spec_mut = unsafe { field_spec.as_ptr().as_mut() }.expect("non-null");
        field_spec_mut.set_types(ffi::FieldType_INDEXFLD_T_TAG);
        let with_suffix = matches!(opts.field, TagField::IndexedWithSuffixTrie);
        if with_suffix {
            field_spec_mut.set_options(ffi::FieldSpecOptions_FieldSpec_WithSuffixTrie);
        }
        if opts.case_sensitive {
            // SAFETY: `field_spec_mut` is exclusively ours, and the field is a
            // tag field per `set_types` above, so `tagOpts` is the active
            // union member.
            unsafe {
                field_spec_mut
                    .__bindgen_anon_1
                    .tagOpts
                    .set_tagFlags(ffi::TagFieldFlags_TagField_CaseSensitive);
            }
        }

        if !matches!(opts.field, TagField::NoIndex) {
            // `TagIndex_Ensure` assigns the new index's id from `tag_index.c`'s
            // static, non-atomic `tagUniqueId` counter, so concurrent test
            // threads must serialize around it. `context` already took and
            // released this same lock in its own constructor, so re-taking it
            // here (around index creation and population) is safe, not a
            // self-deadlock.
            with_c_globals_locked(|| {
                // `TagIndex_Ensure` also writes the index it creates into
                // `field_spec.tagOpts.tagIndex`, not just its return value.
                //
                // SAFETY: `field_spec_mut` is exclusively ours and outlives the
                // index built from it (freed with `_context`'s own spec
                // teardown, since the field is really part of it).
                let idx =
                    unsafe { ffi::TagIndex_Ensure(field_spec_mut, ptr::null_mut(), with_suffix) };
                assert!(!idx.is_null(), "TagIndex_Ensure returned null");
                index_values(idx, &opts.values, with_suffix, opts.field_expiration_docs);
            });
        }

        if let Some(hybrid) = opts.hybrid {
            let flag = match hybrid {
                Hybrid::SearchSubquery => QEFlag::IsHybridSearchSubquery,
                Hybrid::VectorAggregateSubquery => QEFlag::IsHybridVectorAggregateSubquery,
            };
            // SAFETY: `context.qctx()` is a valid, exclusively-owned
            // `QueryEvalCtx`.
            unsafe {
                (*context.qctx().as_ptr()).reqFlags |= QEFlags::from(flag).bits();
            }
            // A hybrid subquery's expansions run the memory checkpoint, which needs the request's
            // limits; an unarmed timeout attaches them without a deadline.
            if matches!(opts.timeout, Timeout::NoTimeout) {
                context.set_search_time(
                    ffi::timespec {
                        tv_sec: 0,
                        tv_nsec: 0,
                    },
                    true,
                );
            }
        }

        // SAFETY: `context.qctx()` returns a valid, exclusively-owned
        // `QueryEvalCtx` (with real `status`, `config` and yield-request
        // head), upholding the `QueryEvalContext::new` invariants.
        let mut ctx = unsafe { QueryEvalContext::new(context.qctx()) };
        if opts.in_not_sub_tree {
            ctx.set_in_not_sub_tree(true);
        }

        let mut grandchildren = Vec::new();
        let mut bounds = Vec::new();
        let mut children: Vec<MockQueryNode> = opts
            .children
            .iter()
            .map(|child| build_child(child, &mut grandchildren, &mut bounds))
            .collect();
        let child_ptrs: Vec<*mut ffi::RSQueryNode> =
            children.iter().map(MockQueryNode::as_ptr).collect();
        children.append(&mut grandchildren);

        let mut node = MockQueryNode::new(QueryNodeType::Tag);
        node.opts_mut().weight = opts.weight;
        // SAFETY: `field_spec` is valid and non-null.
        let field_index = unsafe { field_spec.as_ref() }.index;
        node.set_tag_field_index(field_index);
        node.set_children(&child_ptrs);
        if let Some(alias) = opts.alias {
            // The evaluator only borrows the alias, which is `'static`.
            node.opts_mut().dist_field = alias.as_ptr().cast_mut();
            node.opts_mut().flags |= QueryNodeFlags::LoadsValueAs;
        }

        Self {
            _guard,
            ctx,
            _context: context,
            node,
            _children: children,
            _bounds: bounds,
            field_spec,
        }
    }

    /// The field's real `t_fieldIndex` in `_context`'s spec, as
    /// [`TestContext::add_field`] assigned it in [`new`](Self::new). Never
    /// `0`, since `_context`'s own (unused) tag field always occupies that
    /// slot first.
    const fn field_index(&self) -> ffi::t_fieldIndex {
        // SAFETY: `field_spec` is exclusively ours and was fully initialised
        // in `new`.
        unsafe { self.field_spec.as_ref() }.index
    }

    fn request_memory_stop(&mut self) {
        self._context.set_search_time(EXPIRED_DEADLINE, true);
        // SAFETY: set_search_time installed live, exclusively owned limits with
        // the timeout unarmed. No evaluator can read the flag during setup.
        unsafe {
            (*self._context.sctx.as_mut().limits).memory.stopped = true;
        }
    }

    /// Evaluate the node, wrapping whatever it yields in a contract checker.
    ///
    /// Returns `None` when evaluation yields no iterator. The checker owns
    /// the iterator, frees it on drop, and borrows the fixture for as long as
    /// it lives -- so a test reading the query status must drop it first.
    fn eval(&mut self) -> Option<ContractChecker<EvalResult<'_>>> {
        // SAFETY: `self.node` is a valid, live `RSQueryNode`, exclusively borrowed
        // for the call. Its children come from `build_child`, which satisfies
        // invariants (3)-(5).
        let node_ref = unsafe { QueryNodeMut::new(self.node.as_non_null()) };
        let evaluated = eval_node(&mut self.ctx, node_ref, Config::default())?;
        Some(ContractChecker::new(evaluated.into_boxed()))
    }

    /// Evaluate the node, asserting it yielded no iterator at all -- which is
    /// not the same as yielding an empty one.
    fn eval_yielding_nothing(&mut self) {
        assert!(
            self.eval().is_none(),
            "expected evaluation to yield no iterator at all"
        );
    }

    /// Each child's value as evaluation left it in the node, which is what
    /// `FT.EXPLAIN` prints; a phrase's terms are joined by a space.
    fn child_values(&mut self) -> Vec<Vec<u8>> {
        fn token_value(node: &QueryNodeRef) -> Vec<u8> {
            match node.as_enum() {
                QueryNode::Token { tok } => tok.as_bytes().unwrap_or_default().to_vec(),
                QueryNode::Prefix { tok, .. } | QueryNode::WildcardQuery { tok } => {
                    tok.as_bytes().unwrap_or_default().to_vec()
                }
                _ => unreachable!("only token-carrying children are read"),
            }
        }

        // SAFETY: as in `eval`, and no iterator from an earlier evaluation is
        // live, since each borrows the fixture.
        let node = unsafe { QueryNodeMut::new(self.node.as_non_null()) };
        node.children()
            .map(|child| match child.as_enum() {
                QueryNode::Phrase { .. } => child
                    .children()
                    .map(|term| token_value(&term))
                    .collect::<Vec<_>>()
                    .join(&b' '),
                _ => token_value(&child),
            })
            .collect()
    }

    /// Whether `QueryError_SetReachedMaxPrefixExpansionsWarning` fired during
    /// the last evaluation.
    fn reached_max_prefix_expansions(&mut self) -> bool {
        self.ctx.status().warnings().reached_max_prefix_expansions()
    }
}

impl Drop for TagFixture {
    fn drop(&mut self) {
        // The fixture's `TagIndex` (which takes the per-value inverted indexes
        // and the suffix trie with it) is not freed here: it hangs off the
        // tag field this fixture added to `_context`'s spec (see
        // `TestContext::add_field`), so `_context`'s own teardown
        // (`FieldSpec_Cleanup`, via its `Drop`, which runs after this method
        // returns) frees it exactly once.
    }
}
