/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! QN_TAG → tag field matching.
//!
//! Each child -- a token, a prefix or wildcard pattern, or a phrase -- is
//! resolved against the tag index for the field it names, honouring case
//! sensitivity, the suffix trie, an expansion cap and the query deadline. The
//! per-child readers are then unioned, with weight and quick-exit threaded
//! through -- zeroed for a hybrid subquery.
//!
//! [`TagOptions`] holds every knob the tests vary; each field says what it
//! controls and why it is worth covering.
//!
//! Disabled under Miri: [`TestContext`] calls into the C library, which Miri
//! cannot execute.
#![cfg(not(miri))]

use std::{
    ffi::{CStr, CString},
    ptr,
};

use field::FieldMaskOrIndex;
use index_result::{RSIndexResult, RawAggregateResult, YieldedData};
use query::mock::{MockQueryNode, TokenNodeType};
use query_eval::{Config, EvalResult, QueryEvalContext, QueryNodeMut, eval_node};
use query_flags::{QEFlag, QEFlags};
use query_types::{QueryNodeFlags, QueryNodeType};
use rqe_core::DocId;
use rqe_iterators::{IteratorType, IteratorsConfig, RQEIterator, RQEValidateStatus};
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
const TAG_BINARY: &[u8] = b"caf\xff"; // doc 6 -- 0xff appears in no UTF-8 sequence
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
const TAG_BINARY_ASCII: &[u8] = b"caf\x01";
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
    /// The `$as` alias the node loads its matched tag under, if any.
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
            // The evaluator only reads the alias; it is `'static`.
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

// ---------------------------------------------------------------------------
// Index, children and union shape
// ---------------------------------------------------------------------------

/// `apple`, `apricot`, `banana`, `red apple` is the indexed order, so a bound
/// of `banana` sits between `apricot` and `banana` itself.
#[test]
fn eval_tag_lex_range_excludes_an_excluded_bound() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: Some((TAG_APRICOT, false)),
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("banana and red apple are above apricot");
    // `banana` is docs 3 and 4, `red apple` doc 5.
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4, 5]);
}

#[test]
fn eval_tag_lex_range_includes_an_included_bound() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: Some((TAG_APRICOT, true)),
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apricot and above are in range");
    assert_eq!(drain_doc_ids(&mut it), vec![2, 3, 4, 5]);
}

#[test]
fn eval_tag_lex_range_bounds_the_upper_side() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: None,
            end: Some((TAG_APRICOT, false)),
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is below apricot");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
}

/// Both sides bounded is what two intersected clauses reduce to per child.
#[test]
fn eval_tag_lex_range_bounds_both_sides() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: Some((TAG_APPLE, false)),
            end: Some((TAG_BANANA, true)),
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apricot and banana are in range");
    assert_eq!(drain_doc_ids(&mut it), vec![2, 3, 4]);
}

/// An unbounded range covers every value, the empty one included.
#[test]
fn eval_tag_lex_range_unbounded_covers_every_value() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("every value is in range");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3, 4, 5]);
}

/// A bound is compared against the values as they were indexed, so on a
/// case-insensitive field it is folded the same way they were.
#[test]
fn eval_tag_lex_range_folds_the_bound_when_the_field_does() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::LexRange {
            begin: Some((b"APRICOT", true)),
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("APRICOT folds to apricot");
    assert_eq!(drain_doc_ids(&mut it), vec![2, 3, 4, 5]);
}

/// With `CASESENSITIVE` the bound keeps its case, and ASCII uppercase sorts
/// below every lowercase value, so an upper bound of `APRICOT` excludes them
/// all. The range still builds a union, an empty one, as a prefix that matches
/// nothing does.
#[test]
fn eval_tag_lex_range_keeps_the_bound_case_when_the_field_does() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::LexRange {
            begin: None,
            end: Some((b"APRICOT", true)),
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("an empty range is still a union");
    assert_eq!(
        drain_doc_ids(&mut it),
        Vec::<DocId>::new(),
        "an uppercase bound sorts below every indexed value"
    );
}

/// An escaped separator is part of the bound, as it is part of a tag token.
#[test]
fn eval_tag_lex_range_unescapes_the_bound() {
    let mut fixture = TagFixture::new(TagOptions {
        values: values(&[(b"red apple", &[1]), (b"zebra", &[2])]),
        children: vec![Child::LexRange {
            begin: Some((b"red\\ apple", true)),
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the bound unescapes to `red apple`, which is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
}

/// The cap bounds how many readers one range opens, and the truncation is
/// reported rather than silently dropping values.
#[test]
fn eval_tag_lex_range_stops_at_the_expansion_cap() {
    let mut fixture = TagFixture::new(TagOptions {
        max_prefix_expansions: Some(2),
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the first two values are admitted");
    // `apple` (docs 1, 2) and `apricot` (docs 2, 3) are the two lowest values.
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3]);
    drop(it);
    assert!(
        fixture.reached_max_prefix_expansions(),
        "a capped range must say so"
    );
}

#[test]
fn eval_tag_without_a_tag_index_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::NoIndex,
        children: vec![Child::Token(TAG_APPLE)],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_with_one_child_returns_its_reader_unwrapped() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE)],
        weight: NODE_WEIGHT,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is indexed");
    let matches = drain(&mut it);
    drop(it);

    assert_eq!(
        matches,
        vec![
            Match {
                doc_id: 1,
                weight: NODE_WEIGHT,
                records: vec![],
            },
            Match {
                doc_id: 2,
                weight: NODE_WEIGHT,
                records: vec![],
            },
        ],
        "a leaf reader, not a one-record aggregate"
    );
}

#[test]
fn eval_tag_with_one_absent_child_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"durian")],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_unions_its_children() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_BANANA)],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3, 4]);
}

#[test]
fn eval_tag_union_drops_a_child_value_that_is_not_indexed() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(b"durian")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is indexed");
    let matches = drain(&mut it);
    drop(it);
    assert!(
        matches.iter().all(|m| m.records.is_empty()),
        "the union must reduce to the bare surviving reader"
    );
    assert_eq!(
        matches.into_iter().map(|m| m.doc_id).collect::<Vec<_>>(),
        vec![1, 2]
    );
}

#[test]
fn eval_tag_union_of_absent_values_is_empty() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"durian"), Child::Token(b"elderberry")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the union reduces to Empty, not to None");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_union_composes_an_expansion_with_a_sibling_token() {
    // The prefix expansion is a nested union (matching `apple` and
    // `apricot`) sitting as one child of the outer tag union alongside the
    // plain `banana` token -- a shape no other test builds. Doc 3 is where
    // that nesting is observable: it's the only document both outer-union
    // children reach (`apricot`, inside the expansion, and `banana`
    // directly), so its record count depends on the expansion sub-union
    // being composed into the outer union rather than flattened, dropped,
    // or double-counted.
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![
            Child::Prefix {
                pattern: b"ap",
                prefix: true,
                suffix: false,
            },
            Child::Token(TAG_BANANA),
        ],
        weight: NODE_WEIGHT,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple, apricot and banana all match");
    let matches = drain(&mut it);
    drop(it);
    assert_eq!(
        matches.iter().map(|m| m.doc_id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    for m in &matches {
        assert_eq!(
            m.weight, NODE_WEIGHT,
            "doc {}: the outer union's weight",
            m.doc_id
        );
    }
    let record_counts: Vec<usize> = matches.iter().map(|m| m.records.len()).collect();
    assert_eq!(
        record_counts,
        vec![1, 1, 2, 1],
        "only doc 3 (apricot, inside the expansion, and banana directly) is \
         reached by both outer-union children"
    );
    let doc3 = matches.iter().find(|m| m.doc_id == 3).unwrap();
    assert_eq!(
        doc3.records,
        vec![NODE_WEIGHT, NODE_WEIGHT],
        "the expansion sub-union reports its own (node) weight as one of the \
         outer union's records here, same as the plain banana reader"
    );
}

// ---------------------------------------------------------------------------
// `quickExit` and weight
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_full_union_reports_every_matching_child() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: 1.0,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(doc2.records.len(), 2, "quickExit must be off");
}

#[test]
fn eval_tag_zero_weight_takes_quick_exit() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: 0.0,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(doc2.records.len(), 1, "a zero weight must select quickExit");
}

#[test]
fn eval_tag_in_a_not_subtree_takes_quick_exit() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: NODE_WEIGHT,
        in_not_sub_tree: true,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(
        doc2.records.len(),
        1,
        "inNotSubTree must select quickExit too"
    );
}

#[test]
fn eval_tag_union_carries_the_node_weight() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: NODE_WEIGHT,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(doc2.weight, NODE_WEIGHT, "the union's own weight");
    assert_eq!(
        doc2.records,
        vec![NODE_WEIGHT, NODE_WEIGHT],
        "each child reader's weight"
    );
}

#[test]
fn eval_tag_hybrid_search_subquery_opens_its_readers_with_zero_weight() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: NODE_WEIGHT,
        hybrid: Some(Hybrid::SearchSubquery),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(
        doc2.records,
        vec![0.0, 0.0],
        "the zeroing is readable nowhere else"
    );
    assert_eq!(
        doc2.weight, NODE_WEIGHT,
        "NewUnionIterator keeps opts.weight"
    );
    assert_eq!(doc2.records.len(), 2, "quickExit must read opts.weight too");
}

#[test]
fn eval_tag_hybrid_vector_aggregate_subquery_opens_its_readers_with_zero_weight() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        weight: NODE_WEIGHT,
        hybrid: Some(Hybrid::VectorAggregateSubquery),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both values are indexed");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(doc2.records, vec![0.0, 0.0]);
    assert_eq!(doc2.weight, NODE_WEIGHT);
    assert_eq!(doc2.records.len(), 2);
}

#[test]
fn eval_tag_hybrid_single_child_reader_carries_zero_weight() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE)],
        weight: NODE_WEIGHT,
        hybrid: Some(Hybrid::SearchSubquery),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is indexed");
    let matches = drain(&mut it);
    drop(it);
    assert!(
        matches
            .iter()
            .all(|m| m.weight == 0.0 && m.records.is_empty())
    );
}

#[test]
fn eval_tag_hybrid_prefix_expansion_zeroes_the_sub_union_not_its_readers() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        weight: NODE_WEIGHT,
        hybrid: Some(Hybrid::SearchSubquery),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot match");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(
        doc2.weight, 0.0,
        "a hybrid subquery zeroes the weight of the prefix expansion, \
         which becomes the expansion sub-union's own weight"
    );
    assert_eq!(
        doc2.records,
        vec![1.0],
        "each per-term reader inside the expansion is opened with a hard-coded \
         weight of 1, never `weight`/`effective_weight`, so hybrid zeroing never \
         reaches it"
    );
}

// ---------------------------------------------------------------------------
// Child node types
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_prefix_child_expands_to_every_matching_value() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        weight: NODE_WEIGHT,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot match");
    let matches = drain(&mut it);
    drop(it);
    assert_eq!(
        matches.iter().map(|m| m.doc_id).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(doc2.weight, NODE_WEIGHT, "the expansion sub-union's weight");
    assert_eq!(
        doc2.records,
        vec![1.0],
        "per-expansion readers carry unit weight"
    );
}

#[test]
fn eval_tag_prefix_child_expansions_quick_exit() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot match");
    let matches = drain(&mut it);
    drop(it);
    let doc2 = matches.iter().find(|m| m.doc_id == 2).unwrap();
    assert_eq!(
        doc2.records.len(),
        1,
        "the expansion union is built with quickExit hard-coded true"
    );
}

#[test]
fn eval_tag_prefix_expansion_reader_revalidates_against_the_matched_value() {
    // The prefix expansion must open the reader on the concrete
    // trie-matched value (`apple`), not the query pattern (`ap`): `apple` is
    // the only value in `idx->values`, so a reader bound to the pattern
    // instead would fail to find itself and abort on the very first
    // revalidate -- no GC-style perturbation needed; draining and rewinding
    // alone (as the other expansion tests do) would never catch it.
    let mut fixture = TagFixture::new(TagOptions {
        values: values(&[(TAG_APPLE, &[1, 2])]),
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let spec = fixture._context.spec_read();
    // `TagFixture::eval` inlined by hand: it takes `&mut self` wholesale,
    // which would conflict with `spec`'s borrow of `fixture._context` above,
    // even though the two never touch the same field.
    // SAFETY: `fixture.node` is a valid, live `RSQueryNode`, exclusively borrowed
    // for the call. Its only child comes from `build_child`, which satisfies
    // invariants (3)-(5).
    let node_ref = unsafe { QueryNodeMut::new(fixture.node.as_non_null()) };
    let evaluated =
        eval_node(&mut fixture.ctx, node_ref, Config::default()).expect("apple matches");
    let mut it = ContractChecker::new(evaluated.into_boxed());
    let status = it.revalidate(&spec).expect("revalidate must not error");
    assert_eq!(
        status,
        RQEValidateStatus::Ok,
        "the reader must still find itself under the concrete matched value"
    );
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
}

#[test]
fn eval_tag_prefix_child_in_suffix_mode_matches_the_value_ending() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"na",
            prefix: false,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("banana ends in na");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_prefix_child_in_contains_mode_matches_anywhere() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"an",
            prefix: true,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("banana contains an");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_prefix_child_shorter_than_the_minimum_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"a",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_prefix_child_honours_a_raised_minimum() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        min_term_prefix: Some(3),
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_prefix_child_checks_the_minimum_after_escape_removal() {
    // `normalize_tag`'s escape removal runs before the length is
    // compared against `minTermPrefix`, so the two-byte raw pattern `\*`
    // normalizes to the one-byte literal `*` first. A port that compared the
    // raw (pre-escape) length instead would wrongly let this expand.
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"\\*",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_prefix_child_skips_a_value_with_no_documents() {
    let mut values = fruit();
    values.push((TAG_NO_DOCS.to_vec(), vec![]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot still match");
    let matches = drain(&mut it);
    drop(it);
    assert_eq!(
        matches.iter().map(|m| m.doc_id).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(
        matches
            .iter()
            .find(|m| m.doc_id == 2)
            .unwrap()
            .records
            .len(),
        1,
        "the NULL reader for apogee must be skipped, not admitted"
    );
}

#[test]
fn eval_tag_wildcard_child_matches_by_pattern() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"ba*na")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("banana matches");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_wildcard_child_below_the_minimum_yields_nothing() {
    // Held to the same minimum as the prefix child `{a*}`. The count runs after
    // escape removal, so `a\*` is the one-literal `a*`.
    for pattern in [&b"a*"[..], b"*a*", b"?*a", br"a\*"] {
        let mut fixture = TagFixture::new(TagOptions {
            children: vec![Child::WildcardQuery(pattern)],
            ..TagOptions::default()
        });
        fixture.eval_yielding_nothing();
    }
}

#[test]
fn eval_tag_wildcard_child_honours_a_raised_minimum() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"ap*")],
        min_term_prefix: Some(3),
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();

    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"apr*")],
        min_term_prefix: Some(3),
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("three literal bytes reach a minimum of three");
    assert_eq!(drain_doc_ids(&mut it), vec![2, 3]);
}

#[test]
fn eval_tag_wildcard_child_without_a_literal_or_a_star_ignores_the_minimum() {
    let cases: [(&[u8], Vec<DocId>); 3] = [
        (b"*", vec![1, 2, 3, 4, 5]),
        (b"?*", vec![1, 2, 3, 4, 5]),
        (b"appl?", vec![1, 2]),
    ];
    for (pattern, expected) in cases {
        let mut fixture = TagFixture::new(TagOptions {
            children: vec![Child::WildcardQuery(pattern)],
            min_term_prefix: Some(10),
            ..TagOptions::default()
        });
        let mut it = fixture
            .eval()
            .expect("the minimum does not apply to this pattern");
        assert_eq!(
            drain_doc_ids(&mut it),
            expected,
            "{}",
            String::from_utf8_lossy(pattern)
        );
    }
}

#[test]
fn eval_tag_wildcard_child_skips_a_value_with_no_documents() {
    let mut values = fruit();
    values.push((TAG_NO_DOCS.to_vec(), vec![]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"ap*")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot still match");
    let matches = drain(&mut it);
    drop(it);
    assert_eq!(
        matches.iter().map(|m| m.doc_id).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(
        matches
            .iter()
            .find(|m| m.doc_id == 2)
            .unwrap()
            .records
            .len(),
        1,
        "the NULL reader for apogee must be skipped, not admitted -- and the \
         expansion union built with quickExit hard-coded true"
    );
}

#[test]
fn eval_tag_token_child_matches_the_empty_value() {
    // `@tag:{""}` -- an exact, zero-length token, not the wildcard `*`
    // pattern the test below covers -- must reach the same `TagIndex_OpenReader`
    // call with `n->tn.len == 0` and find the empty value's own reader.
    let mut values = fruit();
    values.push((TAG_EMPTY.to_vec(), vec![11]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token(b"")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the empty value is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![11]);
}

#[test]
fn eval_tag_wildcard_child_with_an_empty_pattern_matches_the_empty_value() {
    let mut values = fruit();
    values.push((TAG_EMPTY.to_vec(), vec![11]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the empty value is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![11]);
}

#[test]
fn eval_tag_wildcard_child_with_an_empty_pattern_and_no_empty_value_is_empty() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the short-circuit reader is NULL, yielding an empty union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_phrase_child_joins_its_tokens_with_a_space() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Phrase(&[b"red", b"apple"])],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("\"red apple\" is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![5]);
}

#[test]
fn eval_tag_phrase_child_keeps_a_token_past_a_nul() {
    let values = values(&[(TAG_NUL_PHRASE_JOINED, &[9]), (TAG_NUL_PHRASE_WHOLE, &[10])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        case_sensitive: true,
        children: vec![Child::Phrase(&[TAG_NUL, b"x"])],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the whole join is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![10]);
}

#[test]
fn eval_tag_phrase_child_treats_an_empty_token_as_a_zero_length_word() {
    let values = values(&[(b"foo ", &[1]), (b"foo", &[2])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Phrase(&[b"foo", b""])],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("\"foo \" is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![1]);
}

// ---------------------------------------------------------------------------
// Escapes, case and binary values
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_token_child_drops_an_escaping_backslash() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"red\\ apple")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the unescaped token matches");
    assert_eq!(drain_doc_ids(&mut it), vec![5]);
}

#[test]
fn eval_tag_case_sensitive_field_still_drops_an_escaping_backslash() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::Token(b"red\\ apple")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the escape loop runs ahead of the case-sensitivity check");
    assert_eq!(drain_doc_ids(&mut it), vec![5]);
}

#[test]
fn eval_tag_prefix_child_drops_an_escaping_backslash() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"red\\ ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the scan is anchored on \"red ap\"");
    assert_eq!(drain_doc_ids(&mut it), vec![5]);
}

#[test]
fn eval_tag_wildcard_child_escape_is_eaten_before_remove_escape() {
    let values = values(&[(TAG_STAR, &[12]), (TAG_BAT, &[13])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"b\\*t")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the pattern matches as the wildcard b*t");
    assert_eq!(drain_doc_ids(&mut it), vec![12, 13]);
}

#[test]
fn eval_tag_wildcard_child_double_escape_is_the_same_wildcard() {
    let values = values(&[(TAG_STAR, &[12]), (TAG_BAT, &[13])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"b\\\\*t")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the doubly-escaped pattern is byte-identical");
    assert_eq!(drain_doc_ids(&mut it), vec![12, 13]);
}

#[test]
fn eval_tag_wildcard_child_of_a_lone_backslash_matches_the_empty_value() {
    let mut values = fruit();
    values.push((TAG_EMPTY.to_vec(), vec![11]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"\\")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the backslash is consumed, leaving the empty pattern");
    assert_eq!(drain_doc_ids(&mut it), vec![11]);
}

#[test]
fn eval_tag_wildcard_child_does_not_match_empty_tag_for_a_leading_nul() {
    let mut fixture = TagFixture::new(TagOptions {
        values: values(&[(TAG_EMPTY, &[11])]),
        case_sensitive: true,
        children: vec![Child::WildcardQuery(b"\0ab*")],
        ..TagOptions::default()
    });

    let mut it = fixture.eval().expect("the binary pattern yields a union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_lowercases_the_query_on_a_case_insensitive_field() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"APPLE")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the lowered token matches");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
}

// `normalize_tag` is called once per branch, not once ahead of the dispatch:
// the prefix and wildcard expansions each call it on their own pattern, and
// the phrase case calls it on each child before the join.
// [`eval_tag_lowercases_the_query_on_a_case_insensitive_field`] above only
// exercises the `Token` branch's call -- every other pattern used
// so far is already lowercase, so a port that dropped lowering from one of
// the other three would still pass unnoticed. The three tests below give
// each branch a query that only matches if its own lowering runs, plus a
// case-sensitive control confirming the same query is rejected otherwise.

#[test]
fn eval_tag_prefix_child_lowercases_the_pattern_on_a_case_insensitive_field() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"AP",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the lowered pattern matches apple and apricot");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3]);
}

#[test]
fn eval_tag_prefix_child_case_sensitive_field_keeps_the_pattern_case() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::Prefix {
            pattern: b"AP",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    // Unlike a token or phrase lookup, the brute-force scan always wraps its
    // matches in a union, so zero matches is `Some(empty)`, not `None`.
    let mut it = fixture
        .eval()
        .expect("the unlowered pattern still builds an (empty) union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_wildcard_child_lowercases_the_pattern_on_a_case_insensitive_field() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"BA*NA")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the lowered pattern matches banana");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_wildcard_child_case_sensitive_field_keeps_the_pattern_case() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::WildcardQuery(b"BA*NA")],
        ..TagOptions::default()
    });
    // Same reasoning as the prefix control above: the wildcard expansion
    // always wraps its matches in a union, so zero matches is `Some(empty)`.
    let mut it = fixture
        .eval()
        .expect("the unlowered pattern still builds an (empty) union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_phrase_child_lowercases_its_tokens_on_a_case_insensitive_field() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Phrase(&[b"RED", b"APPLE"])],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("each token is lowered before the join, matching \"red apple\"");
    assert_eq!(drain_doc_ids(&mut it), vec![5]);
}

#[test]
fn eval_tag_phrase_child_case_sensitive_field_keeps_its_tokens_case() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::Phrase(&[b"RED", b"APPLE"])],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_multibyte_query_lowered_in_place() {
    let mut values = fruit();
    values.push((TAG_CAFE.to_vec(), vec![15]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token("CAFÉ".as_bytes())],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the re-encoded bytes are written back into the token's buffer");
    assert_eq!(drain_doc_ids(&mut it), vec![15]);
}

#[test]
fn eval_tag_multibyte_query_lowered_into_a_longer_buffer() {
    let mut values = fruit();
    values.push((TAG_DOTTED.to_vec(), vec![16]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token("İSTANBUL".as_bytes())],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the lookup must use the replacement buffer normalize_tag installs");
    assert_eq!(drain_doc_ids(&mut it), vec![16]);
}

#[test]
fn eval_tag_case_sensitive_field_keeps_the_query_case() {
    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::Token(b"APPLE")],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();

    let mut fixture = TagFixture::new(TagOptions {
        case_sensitive: true,
        children: vec![Child::Token(TAG_APPLE)],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the matching case matches");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
}

#[test]
fn eval_tag_case_sensitive_field_matches_a_binary_value() {
    let values = values(&[(TAG_BINARY, &[6])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        case_sensitive: true,
        children: vec![Child::Token(TAG_BINARY)],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("no lowering step runs, so 0xff reaches the lookup verbatim");
    assert_eq!(drain_doc_ids(&mut it), vec![6]);
}

#[test]
fn eval_tag_case_insensitive_field_matches_a_binary_value() {
    let mut values = fruit();
    values.push((TAG_BINARY_ASCII.to_vec(), vec![17]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token(b"CAF\x01")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the control byte is not a letter, so lowering leaves it untouched");
    assert_eq!(drain_doc_ids(&mut it), vec![17]);
}

#[test]
fn eval_tag_case_insensitive_field_keeps_a_dangling_utf8_lead_byte() {
    // 0xff declares a 4-byte sequence the token ends before completing, so
    // lowering cannot decode it without reading past the allocation. It is
    // copied through verbatim instead, while the bytes before it are still
    // lowered.
    let values = values(&[(TAG_BINARY, &[6])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token(b"CAF\xff")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the lowered prefix plus the untouched 0xff is the indexed value");
    assert_eq!(drain_doc_ids(&mut it), vec![6]);
}

#[test]
fn eval_tag_lookup_stops_at_a_nul_on_a_case_insensitive_field() {
    let values = values(&[(TAG_NUL, &[7]), (TAG_NUL_HEAD, &[8])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Token(TAG_NUL)],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the length was cut at the NUL, matching the head value");
    assert_eq!(drain_doc_ids(&mut it), vec![8]);
}

#[test]
fn eval_tag_case_sensitive_field_matches_past_a_nul() {
    let values = values(&[(TAG_NUL, &[7]), (TAG_NUL_HEAD, &[8])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        case_sensitive: true,
        children: vec![Child::Token(TAG_NUL)],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the full length survives");
    assert_eq!(drain_doc_ids(&mut it), vec![7]);
}

// ---------------------------------------------------------------------------
// Suffix trie
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_prefix_child_ignores_the_suffix_trie_when_prefix_anchored() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("!pfx.suffix short-circuits the withSuffixTrie test");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3]);
}

#[test]
fn eval_tag_prefix_child_in_suffix_mode_uses_the_suffix_trie() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"na",
            prefix: false,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the suffix trie agrees with the brute-force scan");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_prefix_child_in_contains_mode_uses_the_suffix_trie() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"an",
            prefix: true,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("prefix=true walks every suffix starting with an");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_suffix_trie_miss_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"zz",
            prefix: false,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_suffix_trie_contains_miss_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"zz",
            prefix: true,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

#[test]
fn eval_tag_prefix_child_via_suffix_trie_skips_a_value_with_no_documents() {
    let mut values = fruit();
    values.push((TAG_NO_DOCS.to_vec(), vec![]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"ee",
            prefix: false,
            suffix: true,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("apogee is in the suffix trie, but its reader is NULL");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_wildcard_child_uses_the_suffix_trie() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"ba*na")],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("TagIndex_HasSuffix is enough");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
}

#[test]
fn eval_tag_wildcard_child_with_no_usable_token_falls_back_to_brute_force() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"*")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("BAD_POINTER falls back to the brute-force scan");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3, 4, 5]);
}

#[test]
fn eval_tag_wildcard_child_via_suffix_trie_skips_a_value_with_no_documents() {
    let mut values = fruit();
    values.push((TAG_NO_DOCS.to_vec(), vec![]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"*ogee")],
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("apogee's reader is NULL, so an empty union comes back");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_wildcard_child_suffix_trie_miss_yields_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"zz*qq")],
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
}

// ---------------------------------------------------------------------------
// Expansion cap
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_prefix_expansion_stops_at_the_cap() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("one reader is opened");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
    drop(it);
    assert!(fixture.reached_max_prefix_expansions());
}

#[test]
fn eval_tag_prefix_expansion_at_the_cap_warns_only_if_more_remained() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(2),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both matches are opened");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "no value may remain once the scan is exactly exhausted at the cap"
    );
}

#[test]
fn eval_tag_prefix_expansion_skips_a_readerless_term_without_spending_the_cap() {
    // `apogee` sorts before `apple` and carries no documents; the
    // brute-force scan skips a value that opens no reader without counting it
    // against the cap, so the cap slot goes to `apple` instead -- and since
    // nothing else matches, the scan exhausts rather than stopping
    // at the cap, so no warning fires either.
    let values = values(&[(TAG_APPLE, &[1, 2]), (TAG_NO_DOCS, &[])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "the readerless apogee term must not spend the cap slot apple needs"
    );
}

#[test]
fn eval_tag_prefix_expansion_cap_grows_the_iterator_array() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(20, 100),
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(20),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("all 20 generated values match");
    let ids = drain_doc_ids(&mut it);
    drop(it);
    assert_eq!(ids.len(), 20);
    assert!(!fixture.reached_max_prefix_expansions());
}

#[test]
fn eval_tag_suffix_trie_expansion_stops_at_the_cap() {
    // The cap in the prefix expansion's suffix-trie branch counts
    // admitted *terms*, not matched doc ids, so doc count and term count
    // must not be conflated. `GetList_SuffixTrieMap` does not pin which of
    // the shared "na" node's two terms (`TAG_BANANA`, `TAG_SULTANA`) the cap
    // admits, so both get exactly one doc here, keeping `ids.len() == 1`
    // true however the pick falls -- while `TAG_BANANA`'s standalone "nana"
    // node is still left over to make the warning fire.
    let values = values(&[(TAG_BANANA, &[3]), (TAG_SULTANA, &[14])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"na",
            prefix: true,
            suffix: true,
        }],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("one of the two na values matches");
    let ids = drain_doc_ids(&mut it);
    drop(it);
    assert_eq!(ids.len(), 1, "the cap fires from the inner loop");
    assert!(fixture.reached_max_prefix_expansions());
}

#[test]
fn eval_tag_suffix_trie_expansion_at_the_cap_exits_silently() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"na",
            prefix: true,
            suffix: true,
        }],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("banana matches on an");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "the inner list is exhausted before the cap can be re-tested"
    );
}

#[test]
fn eval_tag_wildcard_expansion_stops_at_the_cap() {
    // The brute-force loop iterates the values trie in sorted order and caps
    // the number of admitted *terms*, not matched doc ids. `b"aa"` sorts
    // before [`TAG_BANANA`], so it's the one term the cap admits; the
    // default fruit set would instead admit `TAG_APPLE`, which carries two
    // docs and would make `ids.len()` 2, not 1.
    let mut fixture = TagFixture::new(TagOptions {
        values: values(&[(b"aa", &[7]), (TAG_BANANA, &[3, 4])]),
        children: vec![Child::WildcardQuery(b"*a*")],
        max_prefix_expansions: Some(1),
        min_term_prefix: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("at least one value matches");
    let ids = drain_doc_ids(&mut it);
    drop(it);
    assert_eq!(ids, vec![7], "the cap admits only the first trie match");
    assert!(fixture.reached_max_prefix_expansions());
}

#[test]
fn eval_tag_wildcard_expansion_at_the_cap_warns_only_if_more_remained() {
    // `ap*` matches exactly `TAG_APPLE` and `TAG_APRICOT` -- unlike the
    // truncating case above, the values scan runs dry *before* the cap is
    // re-tested, so no warning fires even though the scan ended exactly at
    // the cap.
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::WildcardQuery(b"ap*")],
        max_prefix_expansions: Some(2),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("both matches are opened");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2, 3]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "no value may remain once the scan is exactly exhausted at the cap"
    );
}

#[test]
fn eval_tag_wildcard_expansion_skips_a_readerless_term_without_spending_the_cap() {
    // Same reasoning as the prefix version above: `apogee` sorts before
    // `apple`, has no documents, and is skipped by `if (!ret) continue;`
    // without spending the cap slot `apple` needs.
    let values = values(&[(TAG_APPLE, &[1, 2]), (TAG_NO_DOCS, &[])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"ap*")],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![1, 2]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "the readerless apogee term must not spend the cap slot apple needs"
    );
}

#[test]
fn eval_tag_wildcard_suffix_trie_expansion_stops_at_the_cap() {
    // Both `TAG_SULTANA` and `TAG_BANANA` share the "ana" suffix-trie node
    // matched by `*an*`; `_getWildcardArray`'s own (off-by-one) cap check
    // lets both through into its result array, but the node's own
    // expansion cap then admits only the array's
    // first term as a reader. Which term comes first is an insertion-order
    // detail `_getWildcardArray` doesn't pin, so both get exactly one doc:
    // whichever the cap admits, `ids.len()` stays 1, pinning "one term
    // admitted" rather than an incidental doc count from one specific pick.
    let mut fixture = TagFixture::new(TagOptions {
        values: values(&[(TAG_SULTANA, &[14]), (TAG_BANANA, &[3])]),
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"*an*")],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("at least one value matches");
    let ids = drain_doc_ids(&mut it);
    drop(it);
    assert_eq!(ids.len(), 1);
    assert!(fixture.reached_max_prefix_expansions());
}

#[test]
fn eval_tag_wildcard_suffix_trie_expansion_at_the_cap_warns_only_if_more_remained() {
    // `*banana*` has exactly one suffix-trie match -- unlike `*apple*`,
    // which would also match [`TAG_PHRASE`] via the shared "apple" suffix
    // node -- so `_getWildcardArray`'s own (off-by-one) cap check never
    // comes into play. Consuming the array stops once it is exhausted, and
    // the cap is only re-tested before admitting another term, so the scan
    // ending exactly at the cap sets no warning here either, mirroring the
    // brute-force controls above.
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"*banana*")],
        max_prefix_expansions: Some(1),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("banana matches");
    assert_eq!(drain_doc_ids(&mut it), vec![3, 4]);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "the array is exhausted before the cap can be re-tested"
    );
}

#[test]
fn eval_tag_expansion_under_the_cap_sets_no_warning() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot match");
    drain(&mut it);
    drop(it);
    assert!(!fixture.reached_max_prefix_expansions());
}

// ---------------------------------------------------------------------------
// Timeouts
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_prefix_expansion_stops_at_the_deadline() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the scan starts before it times out");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!((ids.len() as u32) < TIMEOUT_VALUES);
}

#[test]
fn eval_tag_prefix_expansion_that_times_out_reports_nothing() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the scan starts before it times out");
    drain(&mut it);
    drop(it);
    assert!(
        !fixture.reached_max_prefix_expansions(),
        "a truncated expansion sets no warning"
    );
    assert!(fixture.ctx.status().is_ok());
}

#[test]
fn eval_tag_prefix_expansion_ignores_the_deadline_when_checks_are_skipped() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::ExpiredButSkipped,
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("skipTimeoutChecks disables the deadline");
    assert_eq!(drain_doc_ids(&mut it).len(), TIMEOUT_VALUES as usize);
}

#[test]
fn eval_tag_wildcard_expansion_stops_at_the_deadline() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::WildcardQuery(b"az*")],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the scan starts before it times out");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!((ids.len() as u32) < TIMEOUT_VALUES);
}

#[test]
fn eval_tag_suffix_trie_expansion_stops_at_the_deadline() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: true,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the walk starts before it times out");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!((ids.len() as u32) < TIMEOUT_VALUES);
}

#[test]
fn eval_tag_wildcard_suffix_trie_expansion_stops_at_the_deadline() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        field: TagField::IndexedWithSuffixTrie,
        children: vec![Child::WildcardQuery(b"az*")],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the scan starts before it times out");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!((ids.len() as u32) < TIMEOUT_VALUES);
}

#[test]
fn eval_tag_exact_suffix_bucket_stops_opening_readers_when_requested() {
    const TAGS: u32 = 220;
    let make_fixture = |timeout| {
        let mut values = generated(TAGS, 100);
        for (tag, _) in &mut values {
            tag.extend_from_slice(b"end");
        }
        TagFixture::new(TagOptions {
            values,
            field: TagField::IndexedWithSuffixTrie,
            children: vec![Child::Prefix {
                pattern: b"end",
                prefix: false,
                suffix: true,
            }],
            max_prefix_expansions: Some(TAGS + 1),
            timeout,
            ..TagOptions::default()
        })
    };

    let mut active = make_fixture(Timeout::NoTimeout);
    let baseline = drain_doc_ids(&mut active.eval().unwrap());
    assert_eq!(baseline.len(), TAGS as usize);

    let mut cancelled = make_fixture(Timeout::BlockedClientCancelled);
    let mut memory_stopped = make_fixture(Timeout::NoTimeout);
    memory_stopped.request_memory_stop();
    for fixture in [&mut cancelled, &mut memory_stopped] {
        let ids = drain_doc_ids(&mut fixture.eval().unwrap());
        assert!(!ids.is_empty());
        assert!(ids.len() < baseline.len());
    }
}

#[test]
fn eval_tag_lex_range_walk_stops_at_the_deadline() {
    // The cap counts readers opened, not values visited, so it cannot bound a
    // walk on its own: a value whose reader does not open leaves the count
    // where it was. The deadline is what ends such a walk.
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::Expired,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("the walk starts before it times out");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!((ids.len() as u32) < TIMEOUT_VALUES);
}

#[test]
fn eval_tag_lex_range_walk_ignores_the_deadline_when_checks_are_skipped() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::ExpiredButSkipped,
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("skipTimeoutChecks disables the deadline");
    assert_eq!(drain_doc_ids(&mut it).len(), TIMEOUT_VALUES as usize);
}

#[test]
fn eval_tag_lex_range_walk_stops_when_the_blocked_client_is_cancelled() {
    // A background query under `ON_TIMEOUT FAIL` or `RETURN_STRICT` runs a
    // blocked-client cycle, which publishes a marker instead of a deadline. The
    // trie iterator has no deadline to enforce in that case, so the walk has to
    // observe the marker itself or it keeps opening readers -- and keeps the
    // spec read lock -- after the client is gone.
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::BlockedClientCancelled,
        ..TagOptions::default()
    });
    let mut it = fixture
        .eval()
        .expect("the walk starts before it observes the marker");
    let ids = drain_doc_ids(&mut it);
    assert!(!ids.is_empty());
    assert!(
        (ids.len() as u32) < TIMEOUT_VALUES,
        "the walk opened {} of {TIMEOUT_VALUES} readers",
        ids.len()
    );
}

#[test]
fn eval_tag_wildcard_scan_stops_before_a_late_match_when_cancelled() {
    let mut values = generated(TIMEOUT_VALUES, 100);
    values.push((b"zz-late".to_vec(), vec![1]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"*late")],
        timeout: Timeout::BlockedClientCancelled,
        ..TagOptions::default()
    });

    let mut it = fixture.eval().expect("wildcard expansion yields a union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_does_not_evaluate_short_alternatives_when_cancelled() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![
            Child::Prefix {
                pattern: b"ap",
                prefix: true,
                suffix: false,
            },
            Child::Prefix {
                pattern: b"ba",
                prefix: true,
                suffix: false,
            },
        ],
        timeout: Timeout::BlockedClientCancelled,
        ..TagOptions::default()
    });

    let mut it = fixture.eval().expect("a TAG expression yields a union");
    assert!(drain_doc_ids(&mut it).is_empty());
}

#[test]
fn eval_tag_wildcard_scan_stops_before_a_late_match_on_memory_stop() {
    let make_fixture = || {
        let mut values = generated(TIMEOUT_VALUES, 100);
        values.push((b"zz-late".to_vec(), vec![1]));
        TagFixture::new(TagOptions {
            values,
            children: vec![Child::WildcardQuery(b"*late")],
            ..TagOptions::default()
        })
    };

    let mut active = make_fixture();
    assert_eq!(drain_doc_ids(&mut active.eval().unwrap()), vec![1]);

    let mut stopped = make_fixture();
    stopped.request_memory_stop();
    assert!(drain_doc_ids(&mut stopped.eval().unwrap()).is_empty());
}

#[test]
fn eval_tag_lex_range_walk_stops_on_memory_stop() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::LexRange {
            begin: None,
            end: None,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        ..TagOptions::default()
    });

    fixture.request_memory_stop();
    let ids = drain_doc_ids(&mut fixture.eval().unwrap());
    assert!(ids.len() < TIMEOUT_VALUES as usize);
}

#[test]
fn eval_tag_skips_exact_alternatives_on_memory_stop() {
    let make_fixture = || {
        TagFixture::new(TagOptions {
            children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_BANANA)],
            ..TagOptions::default()
        })
    };

    let mut active = make_fixture();
    assert_eq!(drain_doc_ids(&mut active.eval().unwrap()), vec![1, 2, 3, 4]);

    let mut stopped = make_fixture();
    stopped.request_memory_stop();
    assert!(drain_doc_ids(&mut stopped.eval().unwrap()).is_empty());
}

#[test]
fn eval_tag_expansion_without_a_deadline_is_complete() {
    let mut fixture = TagFixture::new(TagOptions {
        values: generated(TIMEOUT_VALUES, 100),
        children: vec![Child::Prefix {
            pattern: b"az",
            prefix: true,
            suffix: false,
        }],
        max_prefix_expansions: Some(TIMEOUT_VALUES + 1),
        timeout: Timeout::NoTimeout,
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("every generated value matches");
    assert_eq!(drain_doc_ids(&mut it).len(), TIMEOUT_VALUES as usize);
}

// ---------------------------------------------------------------------------
// Field expiration
// ---------------------------------------------------------------------------

#[test]
fn eval_tag_reader_filters_an_expired_field() {
    // Both docs carry a real (non-default) field index -- the fixture's field
    // is never index 0, see `TagFixture::field_index` -- and a posting
    // written with `hasFieldExpiration` set, so a port that omits `fs->index`
    // when opening the reader, or checks the wrong field's expiration state,
    // would see no expired field here at all -- only doc 1 is actually
    // marked expired, and only it must be filtered.
    let values = values(&[(TAG_APPLE, &[1, 2])]);
    let mut fixture = TagFixture::new(TagOptions {
        values,
        field_expiration_docs: &[1, 2],
        children: vec![Child::Token(TAG_APPLE)],
        ..TagOptions::default()
    });
    let field_index = fixture.field_index();
    fixture
        ._context
        .mark_index_expired(vec![1], FieldMaskOrIndex::Index(field_index));
    let mut it = fixture.eval().expect("apple is indexed");
    assert_eq!(drain_doc_ids(&mut it), vec![2]);
}

// ---------------------------------------------------------------------------
// Index loading (`$as`)
// ---------------------------------------------------------------------------

const ALIAS: &CStr = c"v";

/// A stand-in for the key pipeline construction resolves for the alias: index
/// loading only stores a reference to it, never reads it.
struct FakeKey(Box<ffi::RLookupKey>);

impl FakeKey {
    fn new() -> Self {
        // SAFETY: `RLookupKey` is a plain C struct, for which all-zero is a
        // valid value (null pointers, zero indices and flags).
        Self(Box::new(unsafe { std::mem::zeroed() }))
    }

    fn as_ptr<'index>(&mut self) -> *mut rlookup::RLookupKey<'index> {
        (&raw mut *self.0).cast()
    }

    fn as_yielded_key(&self) -> *const ffi::RLookupKey {
        &raw const *self.0
    }
}

/// The key handles of the yield requests of the query `qctx` belongs to,
/// read through the C context, which an iterator borrowing the fixture
/// leaves free.
fn request_handles(
    qctx: ptr::NonNull<ffi::QueryEvalCtx>,
) -> Vec<*mut rlookup::RLookupKeyHandle<'static>> {
    // SAFETY: `qctx` is the fixture's live, fully initialised context. The
    // wrapper only reads the request array, which nothing appends to while it
    // is read.
    let view = unsafe { QueryEvalContext::new(qctx) };
    view.yield_requests()
        .iter()
        .map(|request| request.key_handle.cast())
        .collect()
}

/// Write `key` into the slot the one reserved request is bound to, as
/// pipeline construction does.
fn bind_alias_key(qctx: ptr::NonNull<ffi::QueryEvalCtx>, key: &mut FakeKey) {
    let handles = request_handles(qctx);
    assert_eq!(handles.len(), 1, "the clause reserves one request");
    let handle = handles[0];
    assert!(
        !handle.is_null(),
        "the decorator must be bound to the request"
    );
    // SAFETY: the handle is the request's, bound to the live decorator's slot.
    unsafe { *(*handle).key_ptr = key.as_ptr() };
}

/// Every document `it` yields, with the tags it loaded under `key`: one per
/// matching tag reader, all of which the yielded values loader writes to the one
/// field, the last one winning.
fn drain_tags(
    it: &mut ContractChecker<EvalResult<'_>>,
    key: &FakeKey,
) -> Vec<(DocId, Vec<Vec<u8>>)> {
    let key = key.as_yielded_key();
    let mut loaded = Vec::new();
    while let Some(result) = it.read().expect("read must not fail while draining") {
        let tags = result
            .yielded_values()
            .iter()
            .map(|entry| {
                assert!(ptr::eq(entry.key().expect("a keyed value"), key));
                let YieldedData::String(tag) = entry.value() else {
                    panic!("doc {} loaded {:?}", result.doc_id, entry.value());
                };
                tag.as_bytes().to_vec()
            })
            .collect::<Vec<_>>();
        assert!(!tags.is_empty(), "doc {} loads its tag", result.doc_id);
        loaded.push((result.doc_id, tags));
    }
    loaded
}

#[test]
fn eval_tag_with_alias_loads_each_documents_tag() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_BANANA)],
        alias: Some(ALIAS),
        ..TagOptions::default()
    });
    let qctx = fixture._context.qctx();
    let mut key = FakeKey::new();
    let mut it = fixture.eval().expect("apple and banana have documents");
    assert_eq!(it.type_(), IteratorType::Union);
    bind_alias_key(qctx, &mut key);
    assert_eq!(
        drain_tags(&mut it, &key),
        vec![
            (1, vec![TAG_APPLE.to_vec()]),
            (2, vec![TAG_APPLE.to_vec()]),
            (3, vec![TAG_BANANA.to_vec()]),
            (4, vec![TAG_BANANA.to_vec()]),
        ]
    );
    drop(it);
    let handle = request_handles(qctx)[0];
    // SAFETY: non-null, checked when bound; the handle is owned by the
    // request array.
    assert!(
        !unsafe { (*handle).is_valid },
        "freeing the decorators must invalidate their handle"
    );
}

/// A pattern loads the full indexed value that matched. A document under two
/// matching values carries one or both, as the expansion's union yields them,
/// all under the one key.
#[test]
fn eval_tag_with_alias_on_a_prefix_loads_the_value_that_matched() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Prefix {
            pattern: b"ap",
            prefix: true,
            suffix: false,
        }],
        alias: Some(ALIAS),
        ..TagOptions::default()
    });
    let qctx = fixture._context.qctx();
    let mut key = FakeKey::new();
    let mut it = fixture.eval().expect("apple and apricot match");
    bind_alias_key(qctx, &mut key);
    let loaded = drain_tags(&mut it, &key);
    assert_eq!(loaded.len(), 3, "{loaded:?}");
    assert_eq!(loaded[0], (1, vec![TAG_APPLE.to_vec()]));
    assert_eq!(loaded[1].0, 2);
    assert!(
        loaded[1]
            .1
            .iter()
            .all(|tag| [TAG_APPLE, TAG_APRICOT].contains(&tag.as_slice())),
        "{loaded:?}"
    );
    assert_eq!(loaded[2], (3, vec![TAG_APRICOT.to_vec()]));
}

/// The value loaded is the tag as the index holds it: case-folded on a
/// field without `CASESENSITIVE`. A single-child clause is its decorated
/// reader.
#[test]
fn eval_tag_with_alias_loads_the_case_folded_value() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(b"APPLE")],
        alias: Some(ALIAS),
        ..TagOptions::default()
    });
    let qctx = fixture._context.qctx();
    let mut key = FakeKey::new();
    let mut it = fixture.eval().expect("apple has documents");
    assert_eq!(it.type_(), IteratorType::InvIdxTag);
    bind_alias_key(qctx, &mut key);
    assert_eq!(
        drain_tags(&mut it, &key),
        vec![(1, vec![TAG_APPLE.to_vec()]), (2, vec![TAG_APPLE.to_vec()])]
    );
}

/// The empty wildcard pattern reads the empty value, and loads it.
#[test]
fn eval_tag_with_alias_on_an_empty_wildcard_loads_the_empty_value() {
    let mut values = fruit();
    values.push((TAG_EMPTY.to_vec(), vec![11]));
    let mut fixture = TagFixture::new(TagOptions {
        values,
        children: vec![Child::WildcardQuery(b"")],
        alias: Some(ALIAS),
        ..TagOptions::default()
    });
    let qctx = fixture._context.qctx();
    let mut key = FakeKey::new();
    let mut it = fixture.eval().expect("the empty value is indexed");
    bind_alias_key(qctx, &mut key);
    assert_eq!(drain_tags(&mut it, &key), vec![(11, vec![Vec::new()])]);
}

/// Until pipeline construction binds the key, no value reaches a hit: the
/// yielded values loader writes every value through its key.
#[test]
fn eval_tag_with_alias_attaches_nothing_before_the_key_is_bound() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE), Child::Token(TAG_APRICOT)],
        alias: Some(ALIAS),
        ..TagOptions::default()
    });
    let mut it = fixture.eval().expect("apple and apricot have documents");
    while let Some(result) = it.read().expect("read must not fail while draining") {
        assert!(
            result.yielded_values().is_empty(),
            "doc {} carries a yielded value",
            result.doc_id
        );
    }
}

#[test]
fn eval_tag_with_alias_under_not_is_rejected() {
    let mut fixture = TagFixture::new(TagOptions {
        children: vec![Child::Token(TAG_APPLE)],
        alias: Some(ALIAS),
        in_not_sub_tree: true,
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
    assert_eq!(
        fixture.ctx.status().code(),
        query_error::QueryErrorCode::BadAttr
    );
    assert!(fixture.ctx.yield_requests().is_empty());
}

/// The alias is reserved even when the field has no index to read, so the
/// pipeline knows it.
#[test]
fn eval_tag_with_alias_on_an_unindexed_field_reserves_the_alias() {
    let mut fixture = TagFixture::new(TagOptions {
        field: TagField::NoIndex,
        children: vec![Child::Token(TAG_APPLE)],
        alias: Some(ALIAS),
        ..TagOptions::default()
    });
    fixture.eval_yielding_nothing();
    let requests = fixture.ctx.yield_requests();
    assert_eq!(requests.len(), 1);
    // SAFETY: the request names the fixture's `'static` alias.
    assert_eq!(unsafe { CStr::from_ptr(requests[0].key_name) }, ALIAS);
    assert!(requests[0].key_handle.is_null());
}
