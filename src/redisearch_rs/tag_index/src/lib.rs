/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`TagIndex`] is an index that indexes textual tags for documents.
//!
//! It supports two storage modes, carried in the type — `TagIndex<`[`InMemoryMode`]`>`
//! or `TagIndex<`[`OnDiskMode`]`>`. Each
//! mode specifies what the values trie holds, and a method that only makes
//! sense in one mode lives in that mode's `impl` block.
//!
//! - **Memory mode** keeps the per-tag posting lists (document ids) inline in
//!   the values trie.
//! - **Disk mode** keeps the postings on disk behind the
//!   `RSE` API; the values trie holds a document count for each tag.
//!
//! ## Tag bytes
//!
//! Tag values are [`Tag`], which carries exactly one guarantee: no
//! *interior* (or trailing) NUL byte. [`Tag::new`] enforces it; [`Tag::new_unchecked`]
//! trusts the caller instead.
//!
//! The terms yielded by [`TagIndex::suffix_expand`] are [`CStr`], borrowed from a
//! NUL-terminated allocation whose pointer is directly usable as a C `char *`.
//! [`TagSuffixIndex`] owns that allocation and documents where the terminator
//! comes from.
//!
//! [`TagIndex`] uses the same indexes as the full text but in a simpler manner. In fact:
//!
//! 1. An entire tag index resides in a single redis key, and doesn't have a key per term
//!
//! 2. We do not perform stemming on tags
//!
//! 3. The tokenization is simpler: The user can determine a separator (default to comma `,`),
//!    and we do whitespace trimming at the end of tags. Thus, tags can contain spaces (in the middle),
//!    punctuation marks, accents, etc. The only two transformations we perform are
//!    lower-casing (not unicode sensitive as of now), and whitespace trimming.
//!
//! 4. Tags cannot be found from a general full-text search. i.e. if a document has a field called "tags"
//!    with the values "foo" and "bar", searching for "foo" or "bar" without a special
//!    tag modifier (see below) will not return the document.
//!
//! 5. The index is much simpler and more compressed: We do not store frequencies, offset vectors of field flags.
//!    The index contains only document ids encoded as delta. This means that an entry in a tag index is usually one or two bytes long.
//!    This makes them very memory efficient and fast.
//!
//!
//! ## Creating a tag field
//!
//! Tag fields can be added to the schema in `FT.CREATE` with the following syntax:
//! ```text
//! FT.CREATE ... SCHEMA ... {field_name} TAG [SEPARATOR {sep}]
//! ```
//! `SEPARATOR` defaults to a comma (`,`), and can be any printable ascii character.  For example:
//! ```text
//! FT.CREATE idx SCHEMA tags TAG SEPARATOR ";"
//! ```
//!
//! An unlimited number of tag fields can be created per document, as long as the overall number of
//! fields is under 1024.
//!
//! ### Suffix and contains matching
//!
//! By default a tag query matches a tag either exactly (`@tags:{foo}`) or by
//! prefix (`@tags:{foo*}`, every tag starting with `foo`). Two more wildcard
//! forms are supported:
//!
//! - **Suffix** — `@tags:{*foo}` matches every tag that *ends* with `foo`.
//! - **Contains** (infix) — `@tags:{*foo*}` matches every tag that *contains* `foo`.
//!
//! A trie resolves a prefix quickly by walking down to the prefix node, but it
//! cannot do the same for a suffix or an infix without scanning every tag. To
//! make those queries efficient, the field can be created with a *suffix trie*:
//! ```text
//! FT.CREATE idx SCHEMA tags TAG WITHSUFFIXTRIE
//! ```
//! The suffix trie indexes *every suffix* of each tag, so a `*foo` / `*foo*`
//! query becomes a plain prefix lookup on the suffix trie (see
//! [`TagSuffixIndex`]).
//!
//! NB: suffix and contains queries also work without `WITHSUFFIXTRIE`, but they
//! fall back to a brute-force scan of the whole tag trie.
//!
//! ## Querying Tag Fields
//!
//! As mentioned above, just searching for a tag without any modifiers will not retrieve documents
//! containing it.
//! The syntax for matching tags in a query is as follows (the curly braces are part of the syntax in
//! this case):
//! ```text
//! @<field_name>:{ <tag> | <tag> | ...}
//! ```
//!  e.g.
//! ```text
//! @tags:{hello world | foo bar}
//! ```
//!  **IMPORTANT**: When specifying multiple tags in the same tag clause, the semantic meaning is a
//!    **UNION** of the documents containing any of the tags (as in an SQL `WHERE IN` clause).
//!    If you need to intersect tags, you should repeat several tag clauses.
//!    For example:
//! ```text
//! FT.SEARCH idx "@tags:{hello | world}"
//! ```
//! Will return documents containing either hello or world (or both). But:
//! ```text
//! FT.SEARCH idx "@tags:{hello} @tags:{world}"
//! ```
//! Will return documents containing **both tags**.
//!
//! Notice that since tags can contain spaces (the separator by default is a comma), so can tags in
//! the query.
//!
//! However, if a tag contains stopwords (for example, the tag `to be or not to be` will cause a
//! syntax error),
//! you can alternatively escape the spaces inside the tags to avoid syntax errors. In redis-cli and
//! some clients, a second escaping is needed:
//!
//! ```text
//! 127.0.0.1:6379> FT.SEARCH idx "@tags:{to\\ be\\ or\\ not\\ to\\ be}"
//! ```
//!

mod disk;
mod gc;
mod iter;
mod preprocess;
mod suffix;
mod unique_id;

pub use disk::OnDiskMode;
pub use gc::{
    RemovedTagValue, TagGcOutcome, TagGcScan, TagSnapshotWalk, TagValueGcDelta, TagValueSnapshot,
};
pub use iter::{IterMode, MemTagIndexIterator, SuffixEntryIterator, TagIndexIterator};
pub use preprocess::{PreprocessOptions, preprocess};

// Force-link the umbrella `redisearch_rs` crate so its `#[used]` symbol table keeps the
// Rust FFI functions that the linked C code (`libredisearch_c_bundle`) calls back into, and
// stub any remaining Redis module C symbols the tests pull in. Without the `extern crate`
// reference the umbrella rlib is dropped as unused and those symbols go undefined at link
// time.
#[cfg(test)]
extern crate redisearch_rs;

#[cfg(test)]
redis_mock::mock_or_stub_missing_redis_c_symbols!();

use std::ffi::CStr;
use std::ptr::NonNull;
use std::time::Instant;

use ffi::{IndexFlags_Index_DocIdsOnly, RedisSearchCtx, t_fieldIndex, timespec};
use field::{FieldExpirationPredicate, FieldFilterContext, FieldMaskOrIndex};
use index_result::RSIndexResult;
use inverted_index::{
    DocId, IndexReader, InvertedIndex, doc_ids_only::DocIdsOnly,
    opaque::InvertedIndex as PostingList, raw_doc_ids_only::RawDocIdsOnly,
};
use lending_iterator::LendingIterator as _;
use query_term::{RSQueryTerm, YieldTarget};
use rqe_iterators::{
    AliveToken, FieldExpirationChecker, TypeErasedRQEIterator,
    inverted_index::{Tag as TagIterator, TagLookup},
    utils::duration_from_redis_timespec,
};
use rqe_wildcard::{MatchOutcome, WildcardPattern};
pub(crate) use suffix::{SuffixData, TagSuffixIndex};
use trie_rs::TrieMap;
pub use unique_id::TagUniqueId;

/// A tag value: borrowed bytes guaranteed to contain no interior (neither trailing) NUL byte — see
/// the crate-level "Tag bytes" docs for exactly what that does and doesn't cover.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tag<'a>(&'a [u8]);

impl<'a> Tag<'a> {
    /// `None` if `bytes` contains an interior NUL byte.
    pub fn new(bytes: &'a [u8]) -> Option<Self> {
        (!bytes.contains(&0)).then_some(Self(bytes))
    }

    /// Builds a [`Tag`] without checking for an interior or trailing NUL byte.
    ///
    /// # Safety
    ///
    /// `bytes` must contain no interior or trailing NUL byte.
    pub unsafe fn new_unchecked(bytes: &'a [u8]) -> Self {
        debug_assert!(
            !bytes.contains(&0),
            "bytes must contain no interior NUL byte"
        );
        Self(bytes)
    }

    /// The underlying NUL-free bytes.
    pub const fn as_bytes(self) -> &'a [u8] {
        self.0
    }

    /// Pointer to the underlying NUL-free bytes.
    pub const fn as_ptr(self) -> *const u8 {
        self.0.as_ptr()
    }
}

mod sealed {
    pub trait Sealed {}
}

/// The way a [`TagIndex`] stores its postings, as a type.
///
/// This trait is sealed — only [`InMemoryMode`] and [`OnDiskMode`] implement it.
pub trait TagIndexMode: sealed::Sealed {
    /// Payload stored for each tag in the dictionary.
    type Value;
}

/// Postings (doc_ids) kept in memory.
pub struct InMemoryMode;

/// Encoding to use when allocating a new posting list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocIdEncoding {
    /// Variable-length document IDs.
    Varint,
    /// Fixed-width document IDs.
    Raw,
}

impl sealed::Sealed for InMemoryMode {}
impl TagIndexMode for InMemoryMode {
    // Revalidation needs a stable address even when the dictionary restructures.
    type Value = Box<PostingList>;
}

impl sealed::Sealed for OnDiskMode {}
impl TagIndexMode for OnDiskMode {
    type Value = usize;
}

/// See the [crate documentation](self) for an overview.
pub struct TagIndex<M: TagIndexMode> {
    /// Unique id generated at creation time.
    unique_id: TagUniqueId,

    /// Suffix index, present only for fields created `WITHSUFFIXTRIE`.
    suffix: Option<TagSuffixIndex>,

    values: TrieMap<M::Value>,
}

/// Deltas produced by writing a document's tag postings, to fold into the
/// spec statistics.
#[derive(Debug, Clone, Copy, Default)]
pub struct WritePostingsDelta {
    /// Bytes by which the inverted-index memory grew.
    pub size_delta: usize,
    /// Number of new (tag, doc) postings written by the in-memory path — see
    /// [`index`](TagIndex::index) for exactly what counts as "new".
    pub num_records: u32,
    /// Number of inverted-index blocks allocated.
    pub blocks_added: u32,
}

impl<M: TagIndexMode> TagIndex<M> {
    /// Create an empty index, optionally with a suffix trie for `WITHSUFFIXTRIE`.
    pub fn new(with_suffix: bool) -> Self {
        Self::with_values(with_suffix, TrieMap::new())
    }

    /// The part of construction every mode's constructor shares.
    fn with_values(with_suffix: bool, values: TrieMap<M::Value>) -> Self {
        Self {
            unique_id: TagUniqueId::next(),
            suffix: with_suffix.then(TagSuffixIndex::new),
            values,
        }
    }

    /// How many distinct tags the index holds.
    pub const fn n_tags(&self) -> usize {
        self.values.n_unique_keys()
    }

    /// Dictionary and suffix bytes, excluding the postings.
    pub const fn mem_usage(&self) -> usize {
        self.values.mem_usage() + self.suffix_mem_usage()
    }

    /// The unique id generated when this index was created.
    pub const fn id(&self) -> TagUniqueId {
        self.unique_id
    }

    /// Returns `true` if suffix search is supported
    pub const fn has_suffix(&self) -> bool {
        self.suffix.is_some()
    }

    /// Bytes the [suffix index](TagSuffixIndex) occupies, or `0` when the index was
    /// created without `WITHSUFFIXTRIE`.
    const fn suffix_mem_usage(&self) -> usize {
        match &self.suffix {
            Some(suffix) => suffix.mem_usage(),
            None => 0,
        }
    }

    /// Register `tags` in the [suffix index](TagSuffixIndex), when enabled.
    fn add_tags_to_suffix(&mut self, tags: &[Tag<'_>]) {
        let Some(suffix) = &mut self.suffix else {
            return;
        };
        for tag in tags {
            suffix.add(*tag);
        }
    }

    /// Drop a dictionary entry and its suffix memberships.
    pub fn remove_value(&mut self, tag: &[u8]) -> bool {
        if self.values.remove(dictionary_key(tag)).is_none() {
            return false;
        }
        if let Some(suffix) = &mut self.suffix {
            suffix.remove(tag);
        }
        true
    }

    /// Expand a [`SuffixQuery`] against the [suffix index](TagSuffixIndex) into
    /// the concrete tag terms it matches, yielded lazily.
    ///
    /// The two walking forms are bounded by `timeout`: the trie iterator stops at
    /// the deadline (see [`expansion_deadline`]), so the caller keeps the matches
    /// found so far.
    ///
    /// # Panics
    /// Panics if this index was created without `WITHSUFFIXTRIE`.
    pub fn suffix_expand<'a>(
        &'a self,
        query: SuffixQuery<'a>,
        timeout: Option<timespec>,
    ) -> Box<dyn Iterator<Item = &'a CStr> + 'a> {
        self.suffix_expand_until(query, timeout, None)
    }

    /// Like [`Self::suffix_expand`], with an additional stop predicate for trie walks
    /// and wildcard candidate scans. An exact suffix lookup is not a walk.
    ///
    /// # Panics
    /// Panics if this index was created without `WITHSUFFIXTRIE`.
    pub fn suffix_expand_until<'a>(
        &'a self,
        query: SuffixQuery<'a>,
        timeout: Option<timespec>,
        stop: Option<&'a (dyn Fn() -> bool + Sync)>,
    ) -> Box<dyn Iterator<Item = &'a CStr> + 'a> {
        let suffix = self.suffix.as_ref().expect("suffix trie must exist");
        let deadline = expansion_deadline(timeout);

        let (key, mode, wildcard) = match query {
            SuffixQuery::Suffix(tag) => {
                return Box::new(
                    suffix
                        .find(tag.as_bytes())
                        .into_iter()
                        .flat_map(SuffixData::members),
                );
            }
            SuffixQuery::Contains(tag) => (tag.as_bytes(), IterMode::Prefix, None),
            SuffixQuery::Wildcard {
                pattern,
                max_prefix_expansions,
            } => (
                pattern.sub,
                IterMode::Wildcard,
                Some((pattern.full, max_prefix_expansions)),
            ),
        };
        let mut entries = suffix.pattern_iter(key, mode);
        entries.set_timeout(deadline);
        if let Some(stop) = stop {
            entries.set_stop_check(stop);
        }
        let candidates = std::iter::from_fn(move || entries.next().map(|(_, data)| data))
            .flat_map(SuffixData::members);
        let Some((full, cap)) = wildcard else {
            return Box::new(candidates);
        };
        let full = WildcardPattern::parse_without_escapes(full);
        Box::new(
            candidates
                .enumerate()
                .take_while(move |(i, _)| {
                    // The trie can't check limits while we drain a single bucket.
                    !(i + 1).is_multiple_of(ffi::QUERY_REQUEST_TIMEOUT_COUNTER_LIMIT as usize)
                        || stop.is_none_or(|stop| !stop())
                })
                .map(|(_, term)| term)
                .filter(move |term| full.matches(term.to_bytes()) == MatchOutcome::Match)
                .take((cap as usize).saturating_add(1)),
        )
    }
}

impl TagIndex<InMemoryMode> {
    /// Index `doc_id` under each tag in `tags`, writing the postings inline into
    /// the per-tag inverted index. The caller must follow up with
    /// [`commit`](Self::commit) on the same `tags` to complete the document
    /// write (it registers them in the suffix index, when enabled).
    ///
    /// Returns the [`WritePostingsDelta`] the caller folds into the spec
    /// statistics (records, memory, blocks).
    /// `num_records` counts a (tag, doc) posting as new only when it makes the tag's
    /// posting list grow by a document, so a value repeated within this document's
    /// own multi-value tags is counted once.
    ///
    /// `has_field_expiration` records whether this document carries a TTL on the
    /// field being indexed. It is stored per posting as
    /// [`RSIndexResult::has_field_expiration`] and gates the TTL re-check
    /// performed on read.
    ///
    /// `doc_id` should be greater than or equal to every `doc_id` already passed to `index` for
    /// this [`TagIndex`]. See [`InvertedIndex::add_record`] for more information.
    /// `encoding` applies to newly allocated posting lists only.
    pub fn index(
        &mut self,
        tags: &[Tag<'_>],
        doc_id: DocId,
        has_field_expiration: bool,
        encoding: DocIdEncoding,
    ) -> WritePostingsDelta {
        let mut delta = WritePostingsDelta::default();

        let record = RSIndexResult::build_virt()
            .doc_id(doc_id)
            .has_field_expiration(has_field_expiration)
            .build();
        for tag in tags {
            let key = dictionary_key(tag.as_bytes());
            self.values.insert_with(key, |slot| {
                let mut ii = slot.unwrap_or_else(|| {
                    let flags = IndexFlags_Index_DocIdsOnly;
                    let ii = match encoding {
                        DocIdEncoding::Raw => PostingList::RawDocIdsOnly(InvertedIndex::new(flags)),
                        DocIdEncoding::Varint => PostingList::DocIdsOnly(InvertedIndex::new(flags)),
                    };
                    delta.size_delta += ii.memory_usage();
                    Box::new(ii)
                });

                let docs_before = ii.unique_docs();
                let outcome = inverted_index::ii_dispatch!(ii.as_mut(), add_record, &record)
                    .expect("in-memory tag inverted index write cannot fail");
                // Count a record only when a new unique document was appended; a
                // duplicate doc id (e.g. a tag repeated in a multi-value field) is
                // skipped by `add_record` and must not be counted.
                if ii.unique_docs() > docs_before {
                    delta.num_records += 1;
                }
                delta.blocks_added += outcome.blocks_added;
                delta.size_delta += outcome.mem_growth as usize;

                ii
            });
        }

        delta
    }

    /// Apply the per-tag metadata updates after the indexing phase of a document
    /// write: register the tags in the [suffix index](TagSuffixIndex), when enabled.
    ///
    /// Returns the number of records to fold into the spec statistics, always `0`:
    /// the postings were written, and counted, by [`index`](Self::index).
    pub fn commit(&mut self, tags: &[Tag<'_>]) -> u32 {
        self.add_tags_to_suffix(tags);
        0
    }

    /// Create an iterator over the documents matching `tag`, resolved in the values
    /// trie, or `None` when the tag is absent or holds no documents.
    ///
    /// `yield_target` is built into the reader's query term (see
    /// [`RSQueryTerm::yield_target`]), which every hit's term record carries.
    ///
    /// # Safety
    /// 1. `self` must outlive the returned iterator, or, with a lookup built
    ///    [`with_owner`](TrieLookup::with_owner), live until that token is revoked; and must not
    ///    be mutated while the iterator is in use except under the standard revalidation
    ///    protocol.
    /// 2. `sctx` and `sctx.spec` must be valid and outlive the returned iterator.
    /// 3. `lookup` must resolve `self`, checked by a `debug_assert!` below.
    pub unsafe fn open_reader(
        &self,
        sctx: NonNull<RedisSearchCtx>,
        tag: Tag<'_>,
        yield_target: Option<YieldTarget>,
        weight: f64,
        field_index: t_fieldIndex,
        lookup: TrieLookup,
    ) -> Option<TypeErasedRQEIterator<'_>> {
        debug_assert!(std::ptr::eq(lookup.index.as_ptr().cast_const(), self));
        let ii = self.find_value(tag.as_bytes())?;
        if ii.unique_docs() == 0 {
            return None;
        }
        let term = RSQueryTerm::new_bytes_with_yield_target(tag.as_bytes(), 0, 0, yield_target);
        let filter_ctx = FieldFilterContext {
            field: FieldMaskOrIndex::Index(field_index),
            predicate: FieldExpirationPredicate::Default,
        };
        macro_rules! open {
            ($ii:expr) => {{
                let reader = $ii.reader();
                let checker =
                    // SAFETY: 2. keeps the search context valid for the checker.
                    unsafe { FieldExpirationChecker::new(sctx, filter_ctx, reader.flags()) };
                // SAFETY: 2. covers the context. By 3., lookup resolves this posting list.
                let it = unsafe { TagIterator::new(reader, sctx, lookup, term, weight, checker) };
                Some(TypeErasedRQEIterator::new(Box::new(it)))
            }};
        }
        match ii {
            PostingList::DocIdsOnly(ii) => open!(ii),
            PostingList::RawDocIdsOnly(ii) => open!(ii),
            _ => None,
        }
    }

    /// Get the posting list for `tag`, if it exists.
    pub fn find_value(&self, tag: &[u8]) -> Option<&PostingList> {
        self.values.find(dictionary_key(tag)).map(Box::as_ref)
    }

    /// Borrow a posting list exclusively for GC.
    pub fn find_value_mut(&mut self, tag: &[u8]) -> Option<&mut PostingList> {
        self.values.find_mut(dictionary_key(tag)).map(Box::as_mut)
    }

    /// Whether `key` is registered in the [suffix index](TagSuffixIndex), as a full tag term
    /// or as a suffix of one. `false` when suffix indexing is disabled.
    #[cfg(feature = "unittest")]
    pub fn suffix_contains(&self, key: &[u8]) -> bool {
        self.suffix
            .as_ref()
            .is_some_and(|suffix| suffix.find(key).is_some())
    }
}

pub(crate) fn expansion_deadline(timeout: Option<timespec>) -> Option<Instant> {
    let remaining = timeout.and_then(duration_from_redis_timespec)?;
    Some(Instant::now() + remaining)
}

/// [`TagLookup`] over this crate's typed values trie, used by the iterators
/// returned from [`TagIndex::open_reader`] to detect during revalidation that
/// the garbage collector removed or replaced a tag's inverted index.
///
/// Only a memory-mode index has an in-memory posting list to re-resolve a tag to.
pub struct TrieLookup {
    index: NonNull<TagIndex<InMemoryMode>>,
    /// Set when the index's owner may free the index itself; see [`TrieLookup::with_owner`].
    owner: Option<AliveToken>,
}

impl TrieLookup {
    /// Create a lookup over the given [`TagIndex`].
    ///
    /// # Safety
    ///
    /// 1. `idx` must be the pointer the index's owner holds — the one the
    ///    collector is handed to reach the same index, and **not** a pointer
    ///    derived from a `&TagIndex` or a `&mut TagIndex` to not break the
    ///    borrowing rules. Passing `idx` itself keeps the alternation
    ///    raw → `&mut` → raw, which is permitted.
    ///
    /// 2. `idx` must stay valid for this lookup and any iterator holding it.
    ///
    /// 3. The index may only be mutated while the lookup is alive under the
    ///    standard revalidation protocol.
    pub const unsafe fn new(idx: NonNull<TagIndex<InMemoryMode>>) -> Self {
        Self {
            index: idx,
            owner: None,
        }
    }

    /// The same lookup, for an index whose owner may free it: [`TagLookup::find`] checks
    /// `owner` before reading the index, and finds nothing once it is revoked, which aborts
    /// the iterator.
    ///
    /// This lifts 2. of [`TrieLookup::new`] once `owner` is revoked; until then the index
    /// must stay valid.
    pub fn with_owner(self, owner: AliveToken) -> Self {
        Self {
            owner: Some(owner),
            ..self
        }
    }
}

// The legacy dictionary takes a 16-bit length. Disk posting I/O still uses the full tag.
fn dictionary_key(tag: &[u8]) -> &[u8] {
    &tag[..usize::from(tag.len() as u16)]
}

macro_rules! impl_lookup {
    ($encoding:ident) => {
        impl TagLookup<$encoding> for TrieLookup {
            fn find(&self, tag: &[u8]) -> Option<&InvertedIndex<$encoding>> {
                // The index may be freed once its owner revoked the token, so that is
                // checked first.
                if self.owner.as_ref().is_some_and(|owner| !owner.is_alive()) {
                    return None;
                }
                // SAFETY: the owning pointer is live under the revalidation protocol.
                match unsafe { self.index.as_ref() }.find_value(tag)? {
                    PostingList::$encoding(ii) => Some(ii),
                    _ => None,
                }
            }
        }
    };
}

impl_lookup!(DocIdsOnly);
impl_lookup!(RawDocIdsOnly);

/// A wildcard pattern prepared for a suffix-trie lookup: the most selective
/// literal token, expanded into the anchor sub-pattern used to walk the trie.
#[derive(Debug)]
pub struct SuffixWildcardPattern<'p> {
    full: &'p [u8],
    /// Anchor used as-is by the escape-aware trie walker.
    sub: &'p [u8],
}

/// The pattern has no literal token usable as a suffix-trie anchor: every byte is
/// a `*`, or the pattern is empty. The caller must fall back to a
/// brute-force scan of the whole tag trie.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoAnchorToken;

impl<'p> SuffixWildcardPattern<'p> {
    /// Prepare `pattern` for a suffix-trie lookup, choosing the most selective
    /// literal token as the anchor. Returns [`NoAnchorToken`] when there is no
    /// usable literal token.
    ///
    /// `pattern` has already been normalized and unescaped by TAG evaluation.
    /// Unlike the trie walk, the legacy full recheck treats remaining backslashes
    /// as literal bytes.
    pub fn new(pattern: &'p [u8]) -> Result<Self, NoAnchorToken> {
        let sub = choose_anchor(pattern).ok_or(NoAnchorToken)?;
        Ok(Self { full: pattern, sub })
    }
}

/// Which query form [`TagIndex::suffix_expand`] expands, carrying the bytes it
/// expands.
#[derive(Debug, Clone, Copy)]
pub enum SuffixQuery<'a> {
    /// Suffix query `*foo`: exact lookup of the suffix-trie node `foo`, returning
    /// every term that node belongs to.
    Suffix(Tag<'a>),
    /// Contains query `*foo*`: prefix-iterate every suffix-trie node whose key
    /// starts with `foo`, unioning the terms they belong to.
    Contains(Tag<'a>),
    /// Wildcard query (`*` and `?` metacharacters): walk the suffix trie with the
    /// pattern's anchor sub-pattern, then re-check the whole pattern against each
    /// candidate term.
    Wildcard {
        /// The prepared pattern, owning the bytes the expansion borrows.
        ///
        /// A pattern with no usable anchor token (`*`, `**`, or empty) is rejected
        /// up front by [`SuffixWildcardPattern::new`], so an expansion always has
        /// a valid anchor and an empty result means the anchor matched no term.
        pattern: &'a SuffixWildcardPattern<'a>,
        /// Cap on the *matched* terms, overshot by one: the count is checked
        /// before each match is yielded. [`u64::MAX`] is the no-cap sentinel.
        max_prefix_expansions: u64,
    },
}

/// Penalty applied when an anchor token is immediately followed by `*`:
/// iterating all of a node's children is expensive.
const SUFFIX_STARRED_ANCHOR_PENALTY: i32 = ffi::SUFFIX_STARRED_ANCHOR_PENALTY as i32;

/// Score byte runs as before the port; later runs win ties.
fn choose_anchor(pattern: &[u8]) -> Option<&[u8]> {
    pattern
        .split_inclusive(|&byte| byte == b'*')
        .filter(|run| *run != b"*")
        .enumerate()
        .max_by_key(|(ordinal, run)| {
            let questions = run.iter().filter(|&&byte| byte == b'?').count();
            let starred = run.ends_with(b"*");
            (ordinal + run.len() - questions - usize::from(starred)) as i32
                - i32::from(starred) * SUFFIX_STARRED_ANCHOR_PENALTY
        })
        .map(|(_, run)| run)
}

#[cfg(test)]
mod choose_token_tests {
    use super::*;

    /// Which literal token anchors the suffix-trie walk, for each rule of
    /// [`choose_anchor`]'s selectivity scoring. A wrong choice can be invisible in the
    /// matched terms — only in how much of the trie is walked — so these are the
    /// only assertions that can catch a regression in it.
    ///
    /// The score is `len + token_index`, minus
    /// [`SUFFIX_STARRED_ANCHOR_PENALTY`] when the token is immediately followed
    /// by `*`, minus one per `?` inside it; ties go to the later token.
    #[test]
    fn anchor_token_follows_the_selectivity_scoring() {
        let cases: &[(&[u8], &[u8])] = &[
            (b"hello", b"hello"),
            (b"*llo", b"llo"),
            (b"he*", b"he*"),
            (b"abcdef*ghi", b"ghi"),
            (b"abcdefghij*xyz", b"abcdefghij*"),
            (b"ab??????ij*xyz", b"xyz"),
            (b"abcdefg*z", b"z"),
            // The byte chooser scores both metacharacters even after a backslash.
            (br"*foo\**", br"foo\*"),
            (br"abcdefg\?h*xyz", b"xyz"),
            (b"abcdefg?h*xyz", b"xyz"),
            (b"**abcd**", b"abcd*"),
            (b"ab**cd", b"cd"),
            (b"ab*cd*ef", b"ef"),
            (b"a*b*cd*ef*ghij", b"ghij"),
            (b"ab*cd*longestmiddle*ef", b"longestmiddle*"),
            (b"???", b"???"),
            (br"abc*\", br"\"),
        ];
        for &(pattern, expected) in cases {
            assert_eq!(
                SuffixWildcardPattern::new(pattern).unwrap().sub,
                expected,
                "{pattern:?}"
            );
        }
    }

    #[test]
    #[cfg(not(miri))] // The reference matcher is native C.
    fn full_wildcard_recheck_matches_c() {
        for (pattern, key) in [
            (c"*foo\\bar*", c"foobar"),
            (c"*foo\\bar*", c"xfoobar-foo\\bar"),
            (c"abc*\\", c"abc"),
            (c"abc*\\", c"abc\\"),
            (c"a\\?b", c"a\\zb"),
            (c"a\\?b", c"a?b"),
            (c"*??*b", c"aab"),
            (c"*??*b", c"ab"),
            (c"?*?a*", c"baa"),
            (c"a*aa", c"aaaa"),
            (c"a*aa", c""),
            (c"?\\?", c"\xff\\\xfe"),
        ] {
            let full = WildcardPattern::parse_without_escapes(pattern.to_bytes());
            // SAFETY: Both C strings provide the supplied lengths and their trailing NULs.
            let expected = unsafe {
                ffi::Wildcard_MatchChar(
                    pattern.as_ptr(),
                    pattern.count_bytes(),
                    key.as_ptr(),
                    key.count_bytes(),
                )
            };
            assert_eq!(
                full.matches(key.to_bytes()) == MatchOutcome::Match,
                expected == 0,
                "{pattern:?} vs {key:?}"
            );
        }
    }
}

/// [`expansion_deadline`]'s opt-out and elapsed-deadline behavior — a
/// `pub(crate)` internal. The public-API timeout behavior of the wildcard and
/// contains expansions (partial results on an elapsed deadline, full results
/// with none) is covered by the `tag_index` crate's integration tests.
#[cfg(test)]
mod expansion_deadline_tests {
    use super::*;

    /// A deadline that has already elapsed. Any `CLOCK_MONOTONIC_RAW` value one
    /// second after boot is in the past on a running system, so
    /// `duration_from_redis_timespec` maps it to a zero remaining budget.
    fn expired() -> timespec {
        timespec {
            tv_sec: 1,
            tv_nsec: 0,
        }
    }

    #[test]
    fn expansion_deadline_opts_out_when_no_timeout() {
        // `None` is the `skipTimeoutChecks` path (set at the FFI boundary): it
        // must leave the walk unbounded. The Redis `time_t::MAX` "no timeout"
        // sentinel maps to `None` too, but that mapping lives in
        // `duration_from_redis_timespec` and is covered by its own crate tests.
        assert!(expansion_deadline(None).is_none());
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn expansion_deadline_of_an_elapsed_timeout_is_already_past() {
        let deadline = expansion_deadline(Some(expired())).expect("a real deadline");
        assert!(
            deadline <= Instant::now(),
            "an elapsed deadline must stop the walk on its first clock probe"
        );
    }
}

#[cfg(test)]
mod mem_usage_tests {
    use super::*;

    #[test]
    fn mem_usage_adds_the_suffix_trie_exactly_once() {
        let tags: Vec<Tag<'_>> = [b"hello".as_slice(), b"world"]
            .iter()
            .map(|t| Tag::new(t).expect("test literal is NUL-free"))
            .collect();

        // Both indexes are indexed *and* committed, so the values trie is non-empty on
        // each side: were it missing from one of the two sums, the delta would not match.
        let mut with_suffix = TagIndex::<InMemoryMode>::new(true);
        with_suffix.index(&tags, 1, false, DocIdEncoding::Varint);
        with_suffix.commit(&tags);

        let mut without_suffix = TagIndex::<InMemoryMode>::new(false);
        without_suffix.index(&tags, 1, false, DocIdEncoding::Varint);
        without_suffix.commit(&tags);

        let mut suffix_alone = TagSuffixIndex::new();
        for tag in &tags {
            suffix_alone.add(*tag);
        }

        assert_eq!(
            with_suffix.mem_usage() - without_suffix.mem_usage(),
            suffix_alone.mem_usage(),
            "the suffix trie must contribute its bytes once, and the suffix flag must \
             leave the values trie untouched"
        );
    }
}
