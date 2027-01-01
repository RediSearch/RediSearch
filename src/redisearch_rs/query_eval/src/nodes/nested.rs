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
//! The group's inner expression is translated into a [`compound_field_index::query::Expr`], planned into
//! branches, and each branch walks the field's routing levels. The conditions of every branch that
//! reaches a terminal are gathered first, and the terminal is then opened once, over the union of
//! those conditions. The group is the UNION of the iterators of all its terminals. A document
//! matches when one of its elements matches the whole expression; see
//! `docs/design/compound-index.md`, §5.

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::ops::Bound;
use std::ptr::{self, NonNull};

use ::query::{QueryNode, WildcardMode};
use compound_field_index::query::{
    Branch, Clause, Expr, PlanError, Predicate, Range, TerminalFilter, merge_ranges, plan,
};
use compound_field_index::{CollectError, CompoundFieldIndex, Constraint, PostingsRef, Terminal};
use field::{FieldExpirationPredicate, FieldFilterContext, FieldMaskOrIndex};
use inverted_index::NumericFilter;
use query_error::QueryErrorCode;
use query_flags::QEFlag;
use query_types::QueryNodeType;
use rqe_core::FieldIndex;
use rqe_iterators::utils::{
    NoTimeoutChecker, TimeoutCheckResult, TimeoutChecker, TimeoutContextRequest,
};
use rqe_iterators::{
    NumericIteratorVariant, c2rust::CRQEIterator, interop::RQEIteratorWrapper,
    union_opaque::build_union,
};
use search_disk::SearchDiskHandle;
use tag_index::{IterMode, Tag, TagIndex, TagIndexMode, TrieLookup};

use crate::{
    Config, Evaluated, QueryEvalContext, QueryNodeMut, expansion::memory_stop, index_load,
};

/// Why a group could not be evaluated.
#[derive(Debug, thiserror::Error)]
enum GroupError {
    /// A clause the group does not answer, which the parser only lets through without a spec.
    #[error(
        "only TAG and NUMERIC conditions on the group's sub-fields, with AND, OR and NOT, are \
         supported inside a NESTED group"
    )]
    Unsupported,
    /// The inner expression could not be planned.
    #[error("NESTED group: {0}")]
    Plan(#[from] PlanError),
    /// An alternative's walk failed, or the request timed out while the group opened its
    /// readers.
    #[error("NESTED group: {0}")]
    Walk(CollectError),
    /// The disk index could not open a terminal's reader.
    #[error("NESTED group: {0}")]
    Disk(String),
}

impl GroupError {
    const fn code(&self) -> QueryErrorCode {
        match self {
            Self::Plan(PlanError::TooManyBranches { .. }) => QueryErrorCode::Limit,
            Self::Unsupported | Self::Plan(_) => QueryErrorCode::Syntax,
            // The group opens nothing rather than the terminals reached so far; the request then
            // answers as for any timeout before the first read (`AREQ_EmptyTreeOnBuildTimeout`).
            Self::Walk(CollectError::TimedOut) => QueryErrorCode::TimedOut,
            Self::Walk(_) => QueryErrorCode::Limit,
            Self::Disk(_) => QueryErrorCode::DiskIteratorCreation,
        }
    }
}

/// `QN_NESTED` — the UNION of the iterators of every terminal the group's alternatives reach.
pub(crate) fn eval<'index>(
    ctx: &'index mut QueryEvalContext,
    mut node: QueryNodeMut<'_>,
    field_index: FieldIndex,
    config: Config,
) -> Option<Evaluated<'index>> {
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
    // Reserved before anything can find the group empty, so the pipeline learns the alias even
    // when nothing matches. The parser admits `$yield_value_as` only on a group whose terminal is
    // NUMERIC.
    let load = index_load::reserve_alias_request(ctx, &node)?;
    // A field whose index could not be built matches nothing.
    let index = NonNull::new(opts.compoundIndex.cast::<CompoundFieldIndex>())?;
    // SAFETY: the index belongs to the field; the query's spec read lock keeps it
    // alive and excludes writers during evaluation.
    let index = unsafe { index.as_ref() };

    let sctx = NonNull::new(ctx.sctx_ptr().cast_mut()).expect("a query has a search context");
    let composition = crate::bound_composition(ctx, config);
    // A hybrid request scores its search subquery without tag scores, as a TAG field's readers.
    let tag_weight = if ctx
        .req_flags()
        .intersects(QEFlag::IsHybridSearchSubquery | QEFlag::IsHybridVectorAggregateSubquery)
    {
        0.0
    } else {
        1.0
    };
    let opened = match NonNull::new(ctx.sctx().limits) {
        Some(limits) => {
            // SAFETY: the request owns its limits at a stable address and outlives evaluation.
            // The checker is dropped when `open` returns, before the request can start another
            // execution cycle, so no source change or deadline write overlaps a probe.
            let mut timeout =
                unsafe { TimeoutContextRequest::new(limits, WALK_TIMEOUT_GRANULARITY) };
            open(
                index,
                def,
                &mut node,
                sctx,
                field_index,
                config,
                tag_weight,
                &mut timeout,
                &mut || memory_stop(ctx),
            )
        }
        // Without request limits there is no deadline and no memory checkpoint.
        None => open(
            index,
            def,
            &mut node,
            sctx,
            field_index,
            config,
            tag_weight,
            &mut NoTimeoutChecker,
            &mut || false,
        ),
    };
    match opened {
        Ok(readers) => {
            if readers.reached_max_prefix_expansions {
                ctx.status()
                    .warnings_mut()
                    .set_reached_max_prefix_expansions();
            }
            if readers.out.is_empty() {
                return None;
            }
            let weight = node.opts().weight;
            let iter = build_union(
                readers.out,
                true,
                config.min_union_iter_heap,
                QueryNodeType::Nested,
                weight,
                composition,
            );
            // Every reader under a numeric group reads its terminal's values, so each hit carries
            // the value of an element that matched the whole group. As for a NUMERIC clause, a
            // document with several matching elements yields any one of them.
            Some(index_load::wrap_in_value_loader(
                ctx,
                load,
                Evaluated::RustCompound(iter),
            ))
        }
        Err(err) => {
            ctx.status().set_error(err.code(), &err.to_string());
            None
        }
    }
}

/// How many nodes a routing walk enters between two reads of the clock, as the trie walks of
/// prefix expansion do.
const WALK_TIMEOUT_GRANULARITY: u32 = 100;

/// The iterators of every terminal the group `node` reaches. `timeout` is shared by all the
/// group's alternatives: by their routing walks, and by the readers they open on the terminals.
/// `memory_stop` is the request's memory checkpoint, read before each reader is opened. Once it
/// stops the request, the group opens no more readers and returns those it has, as a top-level
/// tag expansion does; the build checkpoint then answers with the ON_OOM policy.
///
/// Each iterator holds its terminal's [`Terminal::alive`] token and checks it before reading the
/// terminal again, as the collector frees terminals it empties.
#[expect(clippy::too_many_arguments)]
fn open(
    index: &CompoundFieldIndex,
    def: &ffi::NestedDef,
    node: &mut QueryNodeMut<'_>,
    sctx: NonNull<ffi::RedisSearchCtx>,
    field_index: FieldIndex,
    config: Config,
    tag_weight: f64,
    timeout: &mut impl TimeoutChecker,
    memory_stop: &mut impl FnMut() -> bool,
) -> Result<Readers, GroupError> {
    debug_assert_eq!(node.num_children(), 1, "a group has one inner expression");
    let inner = translate(node.child_mut(0), def, config.min_term_prefix as usize)?;
    let branches = plan(index, &inner.borrowed(), config.max_nested_branches)?;

    let node_ptr = node.as_non_null();
    let pending = gather(index, &branches, timeout)?;

    // SAFETY: the search context is live for the query.
    let sctx_ref = unsafe { sctx.as_ref() };
    // SAFETY: 1. a non-null `spec` points to the context's spec, which outlives the query;
    // 2. the query's spec read lock keeps it unwritten while this reads it.
    let disk_spec = unsafe { sctx_ref.spec.as_ref() }
        .expect("a search context names its spec")
        .diskSpec;
    let disk = NonNull::new(disk_spec).map(|disk_spec| DiskReaders {
        disk_spec,
        view: NonNull::new(sctx_ref.diskQueryView).expect("a disk-backed query takes a disk view"),
        // A disk key holds every routing value and the tag.
        key_levels: index.routing().levels().len() + 1,
    });
    let mut readers = Readers {
        out: Vec::new(),
        sctx,
        disk,
        field_index,
        tag_weight,
        reached_max_prefix_expansions: false,
        filters: Vec::new(),
    };
    // Indexed by a branch's position in `branches`, as `gather` records it.
    let mut expansions_left = vec![config.max_prefix_expansions; branches.len()];
    for terminal in &pending {
        // SAFETY: `node_ptr` is the live group node under evaluation, part of the request's AST,
        // which outlives every iterator the request opens.
        let opened = unsafe {
            readers.open_terminal(
                terminal,
                &mut expansions_left,
                node_ptr,
                timeout,
                memory_stop,
            )
        }?;
        if opened == Opened::MemoryStopped {
            break;
        }
    }
    Ok(readers)
}

/// The terminals the `branches` reach, each once, in the order they were first reached, with the
/// condition every branch that reaches it puts on it.
///
/// A terminal is identified only by its routing path. A numeric terminal collects the range of each
/// branch that reaches it, merged by [`merge_ranges`] once every branch has been walked. A tag
/// terminal collects each branch's constraint together with the branch's index, skipping a repeat
/// of a constraint already collected, except for a prefix: it is capped per branch, so the same
/// prefix of two branches stays two sources.
///
/// `timeout` bounds the routing walks, which have no cap on the terminals they return.
fn gather<'a>(
    index: &'a CompoundFieldIndex,
    branches: &'a [Branch<'a>],
    timeout: &mut impl TimeoutChecker,
) -> Result<Vec<Pending<'a>>, GroupError> {
    let mut pending: Vec<Pending<'a>> = Vec::new();
    #[expect(
        clippy::mutable_key_type,
        reason = "`ByAddress` hashes and compares only the address, never the interior-mutable terminal"
    )]
    let mut position: HashMap<ByAddress<'a>, usize> = HashMap::new();
    for (branch_index, branch) in branches.iter().enumerate() {
        // No cap on terminals: the request's timeout bounds the walk.
        let terminals = index
            .routing()
            .collect_terminals(&branch.routing, usize::MAX, timeout)
            .map_err(GroupError::Walk)?;
        for terminal in terminals {
            let slot = *position.entry(ByAddress(terminal)).or_insert_with(|| {
                let conditions = match &branch.terminal {
                    TerminalFilter::Numeric { .. } => Conditions::Numeric(Vec::new()),
                    TerminalFilter::Tag(_) => Conditions::Tag(Vec::new()),
                };
                pending.push(Pending {
                    terminal,
                    conditions,
                });
                pending.len() - 1
            });
            match (&mut pending[slot].conditions, &branch.terminal) {
                (Conditions::Numeric(ranges), TerminalFilter::Numeric { start, end }) => {
                    ranges.push((*start, *end));
                }
                (Conditions::Tag(tags), TerminalFilter::Tag(constraint)) => {
                    let repeated = !matches!(constraint, Constraint::TagPrefix(_))
                        && tags.iter().any(|(_, seen)| *seen == constraint);
                    if !repeated {
                        tags.push((branch_index, constraint));
                    }
                }
                _ => unreachable!(
                    "every terminal of an index has its kind, and the planner rejects a group \
                     whose conditions do not match it"
                ),
            }
        }
    }
    for pending in &mut pending {
        if let Conditions::Numeric(ranges) = &mut pending.conditions {
            merge_ranges(ranges);
        }
    }
    Ok(pending)
}

/// A terminal compared by its address, which identifies its routing path: the routing tree
/// holds one terminal per path. The borrow keeps the tree from changing while the key lives.
#[derive(Clone, Copy)]
struct ByAddress<'a>(&'a Terminal);

impl PartialEq for ByAddress<'_> {
    fn eq(&self, other: &Self) -> bool {
        ptr::eq(self.0, other.0)
    }
}

impl Eq for ByAddress<'_> {}

impl Hash for ByAddress<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        ptr::hash(self.0, state)
    }
}

/// A terminal some branch reaches, with what the branches that reach it ask of it.
struct Pending<'a> {
    /// The terminal, which the routing path alone identifies.
    terminal: &'a Terminal,
    /// What the branches that reach the terminal ask of it, of the terminal's kind.
    conditions: Conditions<'a>,
}

/// What the branches that reach a terminal ask of it.
enum Conditions<'a> {
    /// The disjoint ranges of a numeric terminal, merged from the range of each branch that
    /// reaches it.
    Numeric(Vec<Range>),
    /// The conditions on a tag terminal, each with the index of the branch it came from.
    Tag(Vec<(usize, &'a Constraint<'a>)>),
}

/// Whether a terminal opened all its readers, or stopped for memory pressure.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Opened {
    All,
    MemoryStopped,
}

/// Fails the group once the request has timed out.
fn check_deadline(timeout: &mut impl TimeoutChecker) -> Result<(), GroupError> {
    match timeout.check_timeout() {
        TimeoutCheckResult::TimedOut => Err(GroupError::Walk(CollectError::TimedOut)),
        TimeoutCheckResult::Ok => Ok(()),
    }
}

/// What a group needs to open a disk index's readers.
struct DiskReaders {
    disk_spec: NonNull<ffi::RedisSearchDiskIndexSpec>,
    view: NonNull<ffi::RedisSearchDiskQueryView>,
    /// The levels of a tag terminal's disk key, as `newNestedTagIterator` checks them.
    key_levels: usize,
}

/// The iterators a group opens, one per numeric range or tag value of each terminal reached.
struct Readers {
    out: Vec<CRQEIterator>,
    sctx: NonNull<ffi::RedisSearchCtx>,
    /// Set when the spec keeps its postings on disk.
    disk: Option<DiskReaders>,
    field_index: FieldIndex,
    /// The weight of a tag terminal's readers: 0 in a hybrid request, which leaves tags out of
    /// its scores.
    tag_weight: f64,
    /// Set once a prefix stopped at [`Config::max_prefix_expansions`].
    reached_max_prefix_expansions: bool,
    /// The filters made so far, which the numeric terminals with the same range share.
    filters: Vec<(Range, NonNull<NumericFilter>)>,
}

impl Readers {
    /// Opens the iterators of everything the branches ask of `pending`'s terminal, once: through
    /// [`Readers::open_numeric`] for a numeric terminal's ranges, through [`Readers::open_tags`]
    /// for a tag terminal's conditions.
    ///
    /// # Safety
    ///
    /// 1. `node` is the live `QN_NESTED` node under evaluation, part of an AST that outlives
    ///    every iterator opened here.
    unsafe fn open_terminal(
        &mut self,
        pending: &Pending<'_>,
        expansions_left: &mut [usize],
        node: NonNull<ffi::RSQueryNode>,
        timeout: &mut impl TimeoutChecker,
        memory_stop: &mut impl FnMut() -> bool,
    ) -> Result<Opened, GroupError> {
        let terminal = pending.terminal;
        match &pending.conditions {
            Conditions::Numeric(ranges) => {
                // SAFETY: guaranteed by 1.
                unsafe { self.open_numeric(terminal, ranges, node, timeout, memory_stop) }
            }
            Conditions::Tag(tags) => {
                self.open_tags(terminal, tags, expansions_left, timeout, memory_stop)
            }
        }
    }

    /// Opens the iterators of a numeric terminal, one per range of `ranges`, which [`gather`]
    /// merged where the branches' ranges overlap or leave no value between them.
    ///
    /// The deadline is checked for every range opened, and the memory checkpoint is read before
    /// each one.
    ///
    /// # Safety
    ///
    /// 1. `node` is the live `QN_NESTED` node under evaluation, part of an AST that outlives
    ///    every iterator opened here.
    unsafe fn open_numeric(
        &mut self,
        terminal: &Terminal,
        ranges: &[Range],
        node: NonNull<ffi::RSQueryNode>,
        timeout: &mut impl TimeoutChecker,
        memory_stop: &mut impl FnMut() -> bool,
    ) -> Result<Opened, GroupError> {
        for &range in ranges {
            check_deadline(timeout)?;
            if memory_stop() {
                return Ok(Opened::MemoryStopped);
            }
            // SAFETY: guaranteed by 1.
            let filter = unsafe { self.numeric_filter(range, node) };
            if terminal.is_on_disk() {
                self.open_disk_numeric(terminal, filter)?;
                continue;
            }
            let tree = terminal
                .numeric_ptr()
                .expect("a numeric terminal has a numeric tree");
            let field_ctx = self.field_ctx();
            // SAFETY: 1. the search context and its spec outlive the query's
            // iterators. 2. `field_ctx` names the field by index. 3. `tree` is the
            // owner's pointer to the terminal's tree (`Terminal::numeric_ptr`). It lives
            // until the collector drops the terminal, which revokes the terminal's token
            // first, so the iterators stop reading it; writers take the spec write lock,
            // which the query releases only while its iterators are parked, revalidating
            // them after.
            let variants = unsafe {
                NumericIteratorVariant::from_tree_with_owner(
                    tree,
                    Some(terminal.alive().clone()),
                    self.sctx,
                    filter,
                    &field_ctx,
                    None,
                )
            };
            for variant in variants {
                self.out.push(CRQEIterator::from_rust_leaf(variant));
            }
        }
        Ok(Opened::All)
    }

    /// Opens the iterators of a tag terminal for each distinct value the `conditions` the branches
    /// put on it admit. `expansions_left` holds, per branch, the readers its prefix may still open
    /// across all its terminals, as [`Config::max_prefix_expansions`] caps a top-level tag prefix.
    ///
    /// The deadline is checked for every tag value considered, including a value a negation skips
    /// or another condition already opened, so a walk over a large terminal stops at the deadline
    /// as the routing walk does. The memory checkpoint is read before each reader is opened.
    fn open_tags(
        &mut self,
        terminal: &Terminal,
        conditions: &[(usize, &Constraint<'_>)],
        expansions_left: &mut [usize],
        timeout: &mut impl TimeoutChecker,
        memory_stop: &mut impl FnMut() -> bool,
    ) -> Result<Opened, GroupError> {
        match terminal.postings() {
            PostingsRef::Tag(tags) => self.select_tags(
                tags,
                conditions,
                expansions_left,
                timeout,
                memory_stop,
                |readers, tag| {
                    readers.open_tag(terminal, tag);
                    Ok(())
                },
            ),
            PostingsRef::TagOnDisk(tags) => {
                let prefix = terminal
                    .disk_key_prefix()
                    .expect("a disk tag terminal has a key prefix");
                self.select_tags(
                    tags,
                    conditions,
                    expansions_left,
                    timeout,
                    memory_stop,
                    |readers, tag| {
                        readers.open_disk_tag(prefix, tag.as_bytes(), tags.count(tag.as_bytes()))
                    },
                )
            }
            PostingsRef::Numeric(_) | PostingsRef::NumericOnDisk => {
                unreachable!("tag conditions are gathered only on a tag terminal")
            }
        }
    }

    /// Opens, through `open`, each distinct value of `tags` that the `conditions` admit, as
    /// [`Readers::open_tags`] describes, for a terminal kept in RAM or on disk alike.
    fn select_tags<M: TagIndexMode>(
        &mut self,
        tags: &TagIndex<M>,
        conditions: &[(usize, &Constraint<'_>)],
        expansions_left: &mut [usize],
        timeout: &mut impl TimeoutChecker,
        memory_stop: &mut impl FnMut() -> bool,
        mut open: impl FnMut(&mut Self, Tag<'_>) -> Result<(), GroupError>,
    ) -> Result<Opened, GroupError> {
        // The values already opened, kept only when several conditions could admit one value.
        let mut opened: Option<HashSet<Vec<u8>>> = (conditions.len() > 1).then(HashSet::new);
        let mut is_new = |tag: Tag<'_>| match &mut opened {
            Some(opened) => opened.insert(tag.as_bytes().to_vec()),
            None => true,
        };
        for &(branch, constraint) in conditions {
            match constraint {
                Constraint::TagIn(values) => {
                    // A value with a NUL byte is never indexed.
                    for tag in values.values().iter().filter_map(|value| Tag::new(value)) {
                        check_deadline(timeout)?;
                        if !is_new(tag) {
                            continue;
                        }
                        if memory_stop() {
                            return Ok(Opened::MemoryStopped);
                        }
                        open(self, tag)?;
                    }
                }
                Constraint::Any | Constraint::TagNotIn(_) => {
                    let excluded = match constraint {
                        Constraint::Any => None,
                        Constraint::TagNotIn(excluded) => Some(excluded),
                        Constraint::TagIn(_) | Constraint::TagPrefix(_) => {
                            unreachable!("the enclosing arm holds only `Any` and `TagNotIn`")
                        }
                    };
                    let mut it = tags.value_iter();
                    while let Some((tag, _)) = it.advance() {
                        check_deadline(timeout)?;
                        if excluded.is_some_and(|excluded| excluded.contains(tag.as_bytes())) {
                            continue;
                        }
                        if !is_new(tag) {
                            continue;
                        }
                        if memory_stop() {
                            return Ok(Opened::MemoryStopped);
                        }
                        open(self, tag)?;
                    }
                }
                Constraint::TagPrefix(prefix) => {
                    let Some(prefix) = Tag::new(prefix) else {
                        continue;
                    };
                    let mut it = tags.value_iter_filtered(prefix, IterMode::Prefix);
                    while let Some((tag, _)) = it.advance() {
                        check_deadline(timeout)?;
                        if expansions_left[branch] == 0 {
                            self.reached_max_prefix_expansions = true;
                            break;
                        }
                        expansions_left[branch] -= 1;
                        if !is_new(tag) {
                            continue;
                        }
                        if memory_stop() {
                            return Ok(Opened::MemoryStopped);
                        }
                        open(self, tag)?;
                    }
                }
            }
        }
        Ok(Opened::All)
    }

    /// Opens the disk reader of a numeric terminal of a disk index.
    fn open_disk_numeric(
        &mut self,
        terminal: &Terminal,
        filter: &NumericFilter,
    ) -> Result<(), GroupError> {
        let disk = self
            .disk
            .as_ref()
            .expect("a disk terminal lives in a disk spec");
        // SAFETY: the spec's disk index lives as long as the query.
        let handle = unsafe { SearchDiskHandle::new(disk.disk_spec.as_ptr()) }
            .expect("the disk spec is non-null");
        // SAFETY: the disk index and the query's view outlive the iterator, the enterprise
        // iterators are registered for a disk spec, and evaluation runs on one thread. `filter`
        // lives with the group's node, which outlives the request's iterators.
        let it = unsafe {
            handle.new_nested_numeric_iterator(
                filter,
                self.field_index,
                terminal.id().get(),
                disk.view,
            )
        }
        .map_err(|err| GroupError::Disk(err.to_string()))?;
        let ptr = RQEIteratorWrapper::boxed_new(it);
        // SAFETY: `ptr` is a valid, owning C `QueryIterator`.
        self.out.push(unsafe { CRQEIterator::new(ptr) });
        Ok(())
    }

    /// Opens the disk reader of `value` of the tag terminal whose keys start with `prefix`, if
    /// any document may hold it: `count` documents, as the terminal counts them.
    ///
    /// The count dictionary cannot key a value longer than [`u16::MAX`] bytes, so such a value
    /// counts 0 yet may be on disk. As for a TAG field, its reader opens with that estimate.
    fn open_disk_tag(
        &mut self,
        prefix: &[u8],
        value: &[u8],
        count: usize,
    ) -> Result<(), GroupError> {
        if count == 0 && u16::try_from(value.len()).is_ok() {
            return Ok(());
        }
        let disk = self
            .disk
            .as_ref()
            .expect("a disk terminal lives in a disk spec");
        let mut key = Vec::with_capacity(prefix.len() + value.len());
        key.extend_from_slice(prefix);
        key.extend_from_slice(value);
        // SAFETY: `RSToken` is plain data whose all-zero pattern is valid: no flags.
        let mut tok: ffi::RSToken = unsafe { std::mem::zeroed() };
        tok.str_ = key.as_ptr().cast_mut().cast();
        tok.len = key.len();
        // SAFETY: the disk index, the search context and its query view outlive the iterator;
        // `tok` names `key`, which the call copies and does not keep. A group yields no tag
        // values, so the reader carries no yield target.
        let reader = unsafe {
            ffi::SearchDisk_NewNestedTagIterator(
                disk.disk_spec.as_ptr(),
                self.sctx.as_ptr(),
                &tok,
                -1,
                0,
                self.field_index,
                disk.key_levels,
                self.tag_weight,
                count,
                std::ptr::null_mut(),
            )
        };
        let reader = NonNull::new(reader).ok_or_else(|| {
            GroupError::Disk("could not open a tag terminal of the disk index".to_owned())
        })?;
        // SAFETY: `SearchDisk_NewNestedTagIterator` returns an owning query iterator with all
        // the callbacks `CRQEIterator` requires.
        self.out.push(unsafe { CRQEIterator::new(reader) });
        Ok(())
    }

    /// Opens the reader of one value of a tag terminal, if any document holds it.
    fn open_tag(&mut self, terminal: &Terminal, tag: Tag<'_>) {
        let tags = terminal.tag().expect("the index's terminals are all tag");
        let tags_ptr = terminal
            .tag_ptr()
            .expect("the index's terminals are all tag");
        // SAFETY: 1. `tags_ptr` is the owner's pointer to the terminal's index
        // (`Terminal::tag_ptr`). 2. It stays valid until the collector drops the terminal, which
        // revokes the token the lookup holds first, after which the lookup no longer reads it.
        // 3. The index is mutated only under the spec write lock, which the query releases only
        // while its iterators are parked, revalidating them after.
        let lookup = unsafe { TrieLookup::new(tags_ptr) }.with_owner(terminal.alive().clone());
        // SAFETY: 1. `tags` lives until the lookup's token is revoked, as for `tags_ptr` above,
        // and is mutated only under the revalidation protocol. 2. The search context and its
        // spec outlive the query's iterators. 3. `lookup` resolves `tags`, the index behind
        // `tags_ptr`.
        let reader = unsafe {
            tags.open_reader(
                self.sctx,
                tag,
                None,
                self.tag_weight,
                self.field_index,
                lookup,
            )
        };
        if let Some(reader) = reader {
            self.out.push(CRQEIterator::from_rust_leaf(reader));
        }
    }

    const fn field_ctx(&self) -> FieldFilterContext {
        FieldFilterContext {
            field: FieldMaskOrIndex::Index(self.field_index),
            predicate: FieldExpirationPredicate::Default,
        }
    }

    /// A filter for a numeric terminal's range, handed to the group's node, which frees it with
    /// the AST. Terminals opened over the same range share one filter.
    ///
    /// # Safety
    ///
    /// 1. `node` is the live `QN_NESTED` node under evaluation.
    /// 2. The returned filter is not used once the AST holding `node` is freed.
    unsafe fn numeric_filter<'ast>(
        &mut self,
        (start, end): Range,
        node: NonNull<ffi::RSQueryNode>,
    ) -> &'ast NumericFilter {
        if let Some((_, filter)) = self
            .filters
            .iter()
            .find(|(range, _)| *range == (start, end))
        {
            // SAFETY: the filter is owned by the node, which 1. keeps alive; 2. bounds the
            // reference by. It is never written again.
            return unsafe { filter.as_ref() };
        }
        let (min, min_inclusive) = match start {
            Bound::Included(v) => (v, true),
            Bound::Excluded(v) => (v, false),
            Bound::Unbounded => (f64::NEG_INFINITY, true),
        };
        let (max, max_inclusive) = match end {
            Bound::Included(v) => (v, true),
            Bound::Excluded(v) => (v, false),
            Bound::Unbounded => (f64::INFINITY, true),
        };
        // Allocated as `NewNumericFilter` allocates, so `NumericFilter_Free` frees it with the node.
        let filter = Box::into_raw(Box::new(NumericFilter {
            min,
            max,
            min_inclusive,
            max_inclusive,
            ascending: true,
            field_index: self.field_index,
            geo_filter: ptr::null(),
            ..NumericFilter::default()
        }));
        // SAFETY: guaranteed by 1; the node takes ownership of the filter.
        unsafe { ffi::QueryNestedNode_AddFilter(node.as_ptr(), filter.cast()) };
        let filter = NonNull::new(filter).expect("`Box::into_raw` is never null");
        self.filters.push(((start, end), filter));
        // SAFETY: `filter` came from `Box::into_raw`, so it is valid and aligned. It lives as long
        // as the AST, which 2. bounds the reference by, and is never written again.
        unsafe { filter.as_ref() }
    }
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

/// The level sub-field `sub_field` is on: sub-fields route in the order listed, so its position,
/// with the last sub-field the terminal.
fn level_of(def: &ffi::NestedDef, sub_field: u8) -> Result<usize, GroupError> {
    if sub_field < def.numSubFields {
        Ok(usize::from(sub_field))
    } else {
        Err(GroupError::Unsupported)
    }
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
        } if nf.is_numeric_filter() => Kind::Range(sub_field, start_of(nf), end_of(nf)),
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
