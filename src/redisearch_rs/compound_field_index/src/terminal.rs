/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::fmt;
use std::ptr::NonNull;

use numeric_range_tree::NumericRangeTree;
use rqe_iterators::AliveToken;
use tag_index::{InMemoryMode, OnDiskMode, Tag, TagIndex};

use crate::{Element, IndexError};

/// Whether a numeric terminal stores its values with float compression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FloatCompression {
    /// Values are stored as given.
    Off,
    /// Values that fit are stored in a smaller representation. See
    /// [`NumericRangeTree::new`].
    On,
}

/// The kind of every [`Terminal`] of a [`CompoundFieldIndex`](crate::CompoundFieldIndex), set by the type of the
/// last attribute in `INDEX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalKind {
    /// The last attribute is NUMERIC.
    Numeric(FloatCompression),
    /// The last attribute is TAG.
    Tag,
}

impl TerminalKind {
    /// Whether `value` has the type a terminal of this kind stores.
    pub const fn accepts(&self, value: &TerminalValue<'_>) -> bool {
        matches!(
            (self, value),
            (Self::Numeric(_), TerminalValue::Numeric(_)) | (Self::Tag, TerminalValue::Tag(_))
        )
    }

    /// Checks every element of a document without writing anything: each element's value must
    /// have this kind's type and not be NaN.
    ///
    /// [`CompoundFieldIndex::index_document`](crate::CompoundFieldIndex::index_document) runs the same checks.
    /// They need only the terminal kind, never the index itself, so a caller can run them before
    /// it holds the index, and the outcome holds whatever is indexed in between. A caller that
    /// must reject a document before writing its other fields calls this first.
    pub fn check_elements(&self, elements: &[Element<'_>]) -> Result<(), IndexError> {
        for (position, element) in elements.iter().enumerate() {
            if !self.accepts(&element.value) {
                return Err(IndexError::ValueMismatch { element: position });
            }
            if let TerminalValue::Numeric(value) = element.value
                && value.is_nan()
            {
                return Err(IndexError::NotANumber { element: position });
            }
        }
        Ok(())
    }
}

/// Where an index keeps its terminals' postings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Storage {
    /// In RAM, in the terminals themselves.
    Memory,
    /// In a disk index, under each terminal's key. A numeric terminal's postings are keyed by
    /// its [`TerminalId`], a tag terminal's by its [`Terminal::disk_key_prefix`] and value. RAM
    /// keeps only a tag terminal's value counts, as for a TAG field on disk.
    Disk,
}

/// The postings at the end of one path: the elements whose routing values are exactly that path.
///
/// A numeric terminal holds the [`NumericRangeTree`] a top-level NUMERIC field uses, so the
/// numeric iterators that read those fields read it unchanged. A tag terminal holds a
/// [`TagIndex`].
///
/// The terminal owns its tree or tag index through the pointer [`Box::into_raw`] returned, as a
/// FieldSpec owns a top-level field's. Iterators that outlive a lock release need that owner's
/// pointer, not one derived from a reference, since a writer's `&mut` would invalidate the latter;
/// [`Terminal::numeric_ptr`] and [`Terminal::tag_ptr`] hand it out.
///
/// A garbage collector drops a terminal left without postings, so such an iterator also holds a
/// clone of the terminal's [`AliveToken`], which the terminal revokes before freeing its
/// postings.
pub struct Terminal {
    postings: Postings,
    alive: AliveToken,
    id: TerminalId,
}

/// A terminal's identity within its [`CompoundFieldIndex`](crate::CompoundFieldIndex), stable
/// for the terminal's life and never given to another terminal of the same index, even after
/// this one is dropped.
///
/// A disk index keys the postings of a numeric terminal by its id, so a terminal created after
/// another was dropped never reads what is left of the dropped one's postings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TerminalId(u64);

impl TerminalId {
    /// The id with the given value, as saved by [`TerminalId::get`].
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The id's value.
    pub const fn get(self) -> u64 {
        self.0
    }
}

enum Postings {
    Numeric(NonNull<NumericRangeTree>),
    Tag(NonNull<TagIndex<InMemoryMode>>),
    /// The disk index holds the values, keyed by the terminal's id.
    NumericOnDisk,
    /// The disk index holds the postings; RAM keeps each value's document count.
    TagOnDisk(DiskTags),
}

/// A disk tag terminal's RAM state.
struct DiskTags {
    counts: TagIndex<OnDiskMode>,
    /// The terminal's routing values, each followed by `0x00`: a value appended makes its key.
    key_prefix: Box<[u8]>,
}

/// A terminal's postings, borrowed for reading; see [`Terminal::postings`].
pub enum PostingsRef<'a> {
    /// The tree of a numeric terminal.
    Numeric(&'a NumericRangeTree),
    /// The tag index of a tag terminal.
    Tag(&'a TagIndex<InMemoryMode>),
    /// A numeric terminal of a disk index, which holds its values.
    NumericOnDisk,
    /// The value counts of a tag terminal of a disk index, which holds its postings.
    TagOnDisk(&'a TagIndex<OnDiskMode>),
}

/// A terminal's postings, borrowed for writing; see [`Terminal::postings_mut`].
pub enum PostingsMut<'a> {
    /// The tree of a numeric terminal.
    Numeric(&'a mut NumericRangeTree),
    /// The tag index of a tag terminal.
    Tag(&'a mut TagIndex<InMemoryMode>),
    /// A numeric terminal of a disk index, which holds its values.
    NumericOnDisk,
    /// The value counts of a tag terminal of a disk index, which holds its postings.
    TagOnDisk(&'a mut TagIndex<OnDiskMode>),
}

impl Terminal {
    /// An empty terminal of the given kind, with the given id, at `path`, keeping its postings
    /// in `storage`.
    pub(crate) fn new(
        kind: TerminalKind,
        id: TerminalId,
        storage: Storage,
        path: &[impl AsRef<[u8]>],
    ) -> Self {
        let postings = match (storage, kind) {
            (Storage::Disk, TerminalKind::Numeric(_)) => Postings::NumericOnDisk,
            (Storage::Disk, TerminalKind::Tag) => Postings::TagOnDisk(DiskTags {
                counts: TagIndex::new(false),
                key_prefix: key_prefix(path),
            }),
            (Storage::Memory, TerminalKind::Numeric(compression)) => {
                let tree = NumericRangeTree::new(matches!(compression, FloatCompression::On));
                Postings::Numeric(owned(tree))
            }
            // No suffix trie: NESTED sub-fields reject WITHSUFFIXTRIE.
            (Storage::Memory, TerminalKind::Tag) => {
                let tags = TagIndex::<InMemoryMode>::new(false);
                Postings::Tag(owned(tags))
            }
        };
        Self {
            postings,
            alive: AliveToken::new(),
            id,
        }
    }

    /// The terminal's id.
    pub const fn id(&self) -> TerminalId {
        self.id
    }

    /// The token the terminal revokes when it is dropped, for the iterators reading its
    /// postings through [`Terminal::numeric_ptr`] or [`Terminal::tag_ptr`].
    pub const fn alive(&self) -> &AliveToken {
        &self.alive
    }

    /// The tree of a numeric terminal.
    pub const fn numeric(&self) -> Option<&NumericRangeTree> {
        match self.postings {
            // SAFETY: the tree is live while the terminal is, and written only through
            // `postings_mut`, which borrows the terminal mutably.
            Postings::Numeric(tree) => Some(unsafe { tree.as_ref() }),
            _ => None,
        }
    }

    /// The tag index of a tag terminal.
    pub const fn tag(&self) -> Option<&TagIndex<InMemoryMode>> {
        match self.postings {
            // SAFETY: as in `numeric`.
            Postings::Tag(tags) => Some(unsafe { tags.as_ref() }),
            _ => None,
        }
    }

    /// The value counts of a tag terminal of a disk index.
    pub const fn disk_tags(&self) -> Option<&TagIndex<OnDiskMode>> {
        match &self.postings {
            Postings::TagOnDisk(tags) => Some(&tags.counts),
            _ => None,
        }
    }

    /// A disk tag terminal's routing values, each followed by `0x00`: the key of its value `v`
    /// in the disk index is this prefix followed by `v`.
    pub fn disk_key_prefix(&self) -> Option<&[u8]> {
        match &self.postings {
            Postings::TagOnDisk(tags) => Some(&tags.key_prefix),
            _ => None,
        }
    }

    /// Whether a disk index holds the terminal's postings.
    pub const fn is_on_disk(&self) -> bool {
        matches!(
            self.postings,
            Postings::NumericOnDisk | Postings::TagOnDisk(_)
        )
    }

    /// The owner's pointer to a numeric terminal's tree, as the numeric iterators' `RangeSource`
    /// requires. It stays valid until the terminal is dropped, which revokes
    /// [`Terminal::alive`] first.
    pub const fn numeric_ptr(&self) -> Option<NonNull<NumericRangeTree>> {
        match self.postings {
            Postings::Numeric(tree) => Some(tree),
            _ => None,
        }
    }

    /// The owner's pointer to a tag terminal's index, as
    /// [`TrieLookup::new`](tag_index::TrieLookup::new) requires. It stays valid until the
    /// terminal is dropped, which revokes [`Terminal::alive`] first.
    pub const fn tag_ptr(&self) -> Option<NonNull<TagIndex<InMemoryMode>>> {
        match self.postings {
            Postings::Tag(tags) => Some(tags),
            _ => None,
        }
    }

    /// The tree of a numeric terminal, for a test to write to.
    #[cfg(feature = "unittest")]
    pub const fn numeric_mut(&mut self) -> Option<&mut NumericRangeTree> {
        match self.postings_mut() {
            PostingsMut::Numeric(tree) => Some(tree),
            _ => None,
        }
    }

    /// The tag index of a tag terminal, for a test to write to.
    #[cfg(feature = "unittest")]
    pub const fn tag_mut(&mut self) -> Option<&mut TagIndex<InMemoryMode>> {
        match self.postings_mut() {
            PostingsMut::Tag(tags) => Some(tags),
            _ => None,
        }
    }

    /// Whether the terminal holds no records: no range of a numeric terminal's tree holds an
    /// entry (inner ranges included, as records count them), or a tag terminal holds no value.
    ///
    /// Always false for a numeric terminal of a disk index: only the disk index knows its values,
    /// and its compaction reports the terminal once they are gone; see
    /// [`CompoundFieldIndex::mark_numeric_terminal_drained`](crate::CompoundFieldIndex::mark_numeric_terminal_drained).
    pub fn is_empty(&self) -> bool {
        match self.postings() {
            PostingsRef::Numeric(tree) => tree
                .iter()
                .filter_map(|node| node.range())
                .all(|range| range.num_entries() == 0),
            PostingsRef::Tag(tags) => tags.n_tags() == 0,
            PostingsRef::NumericOnDisk => false,
            PostingsRef::TagOnDisk(tags) => tags.n_tags() == 0,
        }
    }

    /// The bytes the terminal's postings hold, as indexing counted them in
    /// [`IndexDelta::size_delta`](crate::IndexDelta::size_delta): none for a terminal of a disk
    /// index.
    pub fn postings_size(&self) -> usize {
        match self.postings() {
            PostingsRef::NumericOnDisk | PostingsRef::TagOnDisk(_) => 0,
            PostingsRef::Numeric(tree) => tree.inverted_indexes_size(),
            PostingsRef::Tag(tags) => {
                let mut bytes = 0;
                let mut it = tags.value_iter();
                while let Some((_, list)) = it.advance() {
                    bytes += list.memory_usage();
                }
                bytes
            }
        }
    }

    /// The posting-list blocks the terminal holds, as indexing counted them in
    /// [`IndexDelta::block_delta`](crate::IndexDelta::block_delta): none for a terminal of a disk
    /// index.
    pub fn num_blocks(&self) -> usize {
        match self.postings() {
            PostingsRef::NumericOnDisk | PostingsRef::TagOnDisk(_) => 0,
            PostingsRef::Numeric(tree) => tree
                .iter()
                .filter_map(|node| node.range())
                .map(|range| range.entries().num_blocks())
                .sum(),
            PostingsRef::Tag(tags) => {
                let mut blocks = 0;
                let mut it = tags.value_iter();
                while let Some((_, list)) = it.advance() {
                    blocks += list.number_of_blocks();
                }
                blocks
            }
        }
    }

    /// The postings, for reading.
    pub const fn postings(&self) -> PostingsRef<'_> {
        match &self.postings {
            // SAFETY: as in `numeric`.
            Postings::Numeric(tree) => PostingsRef::Numeric(unsafe { tree.as_ref() }),
            // SAFETY: as in `tag`.
            Postings::Tag(tags) => PostingsRef::Tag(unsafe { tags.as_ref() }),
            Postings::NumericOnDisk => PostingsRef::NumericOnDisk,
            Postings::TagOnDisk(tags) => PostingsRef::TagOnDisk(&tags.counts),
        }
    }

    /// The postings, for writing. Outside this crate a terminal is only borrowed mutably within
    /// [`CompoundFieldIndex::collect_terminal`](crate::CompoundFieldIndex::collect_terminal) and
    /// [`CompoundFieldIndex::finish_collection`](crate::CompoundFieldIndex::finish_collection), which keep the
    /// index's records counted.
    pub const fn postings_mut(&mut self) -> PostingsMut<'_> {
        match &mut self.postings {
            // SAFETY: the terminal is borrowed mutably, so nothing else reaches the tree through
            // it; the owner's pointer is reborrowed, raw → `&mut` → raw.
            Postings::Numeric(tree) => PostingsMut::Numeric(unsafe { tree.as_mut() }),
            // SAFETY: as above.
            Postings::Tag(tags) => PostingsMut::Tag(unsafe { tags.as_mut() }),
            Postings::NumericOnDisk => PostingsMut::NumericOnDisk,
            Postings::TagOnDisk(tags) => PostingsMut::TagOnDisk(&mut tags.counts),
        }
    }

    /// The terminal's overhead, excluding its postings, as `FT.INFO` reports overhead for a
    /// top-level field of the same type: the tree struct for a numeric terminal, the value trie
    /// for a tag terminal. Postings are counted separately, through [`IndexDelta::size_delta`];
    /// summing both never counts a byte twice. A disk numeric terminal keeps nothing in RAM
    /// here; a disk tag terminal keeps its count trie and key prefix.
    ///
    /// [`IndexDelta::size_delta`]: crate::IndexDelta::size_delta
    pub fn mem_usage(&self) -> usize {
        match &self.postings {
            Postings::Numeric(_) => size_of::<NumericRangeTree>(),
            // SAFETY: as in `tag`.
            Postings::Tag(tags) => unsafe { tags.as_ref() }.mem_usage(),
            Postings::NumericOnDisk => 0,
            Postings::TagOnDisk(tags) => tags.counts.mem_usage() + tags.key_prefix.len(),
        }
    }
}

/// `path`'s values, each followed by `0x00`.
fn key_prefix(path: &[impl AsRef<[u8]>]) -> Box<[u8]> {
    let mut prefix = Vec::with_capacity(path.iter().map(|value| value.as_ref().len() + 1).sum());
    for value in path {
        prefix.extend_from_slice(value.as_ref());
        prefix.push(0);
    }
    prefix.into_boxed_slice()
}

/// `value` on the heap, owned through the pointer [`Box::into_raw`] returns.
fn owned<T>(value: T) -> NonNull<T> {
    NonNull::new(Box::into_raw(Box::new(value))).expect("a box pointer is never null")
}

impl Drop for Terminal {
    fn drop(&mut self) {
        // Before the postings go, so an iterator holding the token never reads them again.
        self.alive.revoke();
        match self.postings {
            // SAFETY: the pointer came from `Box::into_raw` in `Terminal::new` and is freed once,
            // here.
            Postings::Numeric(tree) => drop(unsafe { Box::from_raw(tree.as_ptr()) }),
            // SAFETY: as above.
            Postings::Tag(tags) => drop(unsafe { Box::from_raw(tags.as_ptr()) }),
            Postings::NumericOnDisk | Postings::TagOnDisk(_) => {}
        }
    }
}

impl fmt::Debug for Terminal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.postings {
            Postings::NumericOnDisk => f.debug_struct("NumericOnDisk").finish(),
            Postings::TagOnDisk(tags) => f
                .debug_struct("TagOnDisk")
                .field("values", &tags.counts.n_tags())
                .finish(),
            Postings::Numeric(tree) => {
                // SAFETY: as in `Terminal::numeric`.
                let tree = unsafe { tree.as_ref() };
                f.debug_struct("Numeric")
                    .field("entries", &tree.num_entries())
                    .field("ranges", &tree.num_ranges())
                    .finish()
            }
            Postings::Tag(tags) => {
                // SAFETY: as in `Terminal::tag`.
                let tags = unsafe { tags.as_ref() };
                f.debug_struct("Tag")
                    .field("values", &tags.n_tags())
                    .finish()
            }
        }
    }
}

/// One element's value for the last attribute, the one its terminal stores.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TerminalValue<'a> {
    /// The value for a NUMERIC terminal.
    Numeric(f64),
    /// The value for a TAG terminal, already normalised by the caller.
    Tag(Tag<'a>),
}
