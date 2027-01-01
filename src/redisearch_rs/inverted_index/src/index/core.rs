/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use serde::{Deserialize, Serialize};
use std::{
    marker::PhantomData,
    ops::RangeInclusive,
    sync::atomic::{self, AtomicU32},
};
use thin_vec::ThinVec;

use super::{BlockExtras, BlockStats, DocStats, unique_id::IndexUniqueId};
use crate::{
    BlockCapacity, Encoder, IdDelta,
    controlled_cursor::ControlledCursor,
    debug::{BlockSummary, Summary},
    numeric::{NumericEncoder, PreparedValue},
};
use ffi::{IndexFlags, IndexFlags_Index_HasMultiValue};
use index_result::RSIndexResult;
use rqe_core::DocId;

/// An inverted index is a data structure that maps terms to their occurrences in documents. It is
/// used to efficiently search for documents that contain specific terms.
#[derive(Debug)]
pub struct InvertedIndex<E> {
    /// The blocks of the index. Each block contains a set of entries for a specific range of
    /// document IDs. The entries and blocks themselves are ordered by document ID, so the first
    /// block contains entries for the lowest document IDs, and the last block contains entries for
    /// the highest document IDs.
    pub(crate) blocks: ThinVec<IndexBlock, BlockCapacity>,

    /// Number of unique documents in the index. This is not the total number of entries, but rather the
    /// number of unique documents that have been indexed.
    pub(crate) n_unique_docs: u32,

    /// The flags of this index. This is used to determine the type of index and how it should be
    /// handled.
    pub(crate) flags: IndexFlags,

    /// A marker used by the garbage collector to determine if the index has been modified since
    /// the last GC pass. This is used to reset a reader if the index has been modified.
    pub(crate) gc_marker: AtomicU32,

    /// A unique identifier for this index instance, assigned at construction time from a global
    /// monotonic counter. Used together with pointer comparison to detect the ABA problem: when
    /// an index is freed and a new one is allocated at the same address, the unique ID will
    /// differ, allowing cursors to detect the replacement.
    unique_id: IndexUniqueId,

    /// What each block keeps outside [`IndexBlock`]: `extras[i]` covers `blocks[i]`, with the
    /// block's entries that belong to a field with a field-level expiration and the extremes
    /// its term scores depend on. Empty — and unallocated — until the first block with either,
    /// so indexes with neither pay only this field's stack size. Kept outside [`IndexBlock`] so
    /// the block's size and layout stay as they were.
    ///
    /// Invariant: empty, or exactly as long as `blocks`. [`Self::push_block`] is the only place
    /// either grows, and blocks leave only with their extras, through [`Self::take_block`] and
    /// [`Self::take_blocks`].
    pub(crate) extras: ThinVec<BlockExtras, BlockCapacity>,

    /// The encoder to use when adding new entries to the index
    pub(crate) _encoder: PhantomData<E>,
}

/// Outcome of [`InvertedIndex::add_record`]: how the index grew during the write.
#[derive(Debug, Default, Clone, Copy, Eq, PartialEq)]
#[repr(C)]
pub struct AddRecordOutcome {
    /// Number of bytes the inverted index's memory usage grew by.
    pub mem_growth: u32,
    /// Number of new index blocks this write created.
    pub blocks_added: u32,
}

/// Each `IndexBlock` contains a set of entries for a specific range of document IDs. The entries
/// are ordered by document ID, so the first entry in the block has the lowest document ID, and the
/// last entry has the highest document ID. The block also contains a buffer that is used to
/// store the encoded entries. The buffer is dynamically resized as needed when new entries are
/// added to the block.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct IndexBlock {
    /// The first document ID in this block. This is used to determine the range of document IDs
    /// that this block covers.
    pub(crate) first_doc_id: DocId,

    /// The last document ID in this block. This is used to determine the range of document IDs
    /// that this block covers.
    pub(crate) last_doc_id: DocId,

    /// The total number of non-unique entries in this block
    pub(crate) num_entries: u16,

    /// The encoded entries in this block
    pub(crate) buffer: Vec<u8>,
}

// MOD-20225: growing the block past this measurably slows queries that never read it. Keep
// per-block extras in a side structure such as `InvertedIndex::extras` instead.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<IndexBlock>() == 48);

impl IndexBlock {
    pub(crate) const STACK_SIZE: usize = std::mem::size_of::<Self>();

    /// Whether the block carries its entries, as opposed to a dataless snapshot copy that
    /// kept only its bounds and count. See [`InvertedIndex::gc_snapshot`].
    pub(crate) const fn has_data(&self) -> bool {
        !self.buffer.is_empty() || self.num_entries == 0
    }

    /// Make a new index block with primed with the initial doc ID. The next entry written into
    /// the block should be for this doc ID else the block will contain incoherent data.
    pub(crate) const fn new(doc_id: DocId) -> Self {
        Self {
            first_doc_id: doc_id,
            last_doc_id: doc_id,
            num_entries: 0,
            buffer: Vec::new(),
        }
    }

    /// Get the memory usage of this block, including the stack size and the capacity of the
    /// bytes buffer.
    pub const fn mem_usage(&self) -> usize {
        Self::STACK_SIZE + self.buffer.capacity()
    }

    /// Get the first document ID in this block. This is only needed for some C tests.
    pub const fn first_block_id(&self) -> DocId {
        self.first_doc_id
    }

    /// Get the last document ID in the block. This is only needed for some C tests.
    pub const fn last_block_id(&self) -> DocId {
        self.last_doc_id
    }

    /// Get the number of entries in this block. This is only needed for some C tests.
    pub const fn num_entries(&self) -> u16 {
        self.num_entries
    }

    /// Get a reference to the encoded data in this block. This is only needed for some C tests.
    pub fn data(&self) -> &[u8] {
        &self.buffer
    }

    pub(crate) const fn writer(&mut self) -> ControlledCursor<'_> {
        ControlledCursor::new(&mut self.buffer)
    }
}

impl<E: Encoder> InvertedIndex<E> {
    /// Create a new inverted index with the given encoder. The encoder is used to write new
    /// entries to the index.
    pub fn new(flags: IndexFlags) -> Self {
        Self {
            blocks: Default::default(),
            n_unique_docs: 0,
            flags,
            gc_marker: AtomicU32::new(0),
            unique_id: IndexUniqueId::next(),
            extras: ThinVec::new(),
            _encoder: Default::default(),
        }
    }

    /// Create a new inverted index from the given blocks and encoder. The blocks are expected to not
    /// contain duplicate entries and be ordered by document ID.
    #[cfg(test)]
    pub(crate) fn from_blocks(
        flags: IndexFlags,
        blocks: ThinVec<IndexBlock, BlockCapacity>,
    ) -> Self {
        debug_assert!(!blocks.is_empty());
        debug_assert!(
            blocks.is_sorted_by(|a, b| a.last_doc_id < b.first_doc_id),
            "blocks must be sorted and not overlap"
        );
        debug_assert!(
            blocks.iter().all(|b| b.first_doc_id <= b.last_doc_id),
            "blocks must have valid ranges"
        );

        let n_unique_docs = blocks.iter().map(|b| b.num_entries as u32).sum();

        Self {
            blocks,
            n_unique_docs,
            flags,
            gc_marker: AtomicU32::new(0),
            unique_id: IndexUniqueId::next(),
            extras: ThinVec::new(),
            _encoder: Default::default(),
        }
    }

    /// Whether two consecutive blocks before the last would fit one block together:
    /// a header-only test for leftovers of earlier cycles, so a GC pass is worth it
    /// even when nothing is gone.
    pub fn has_compactable_run(&self) -> bool {
        (0..self.blocks.len()).any(|i| self.packs_with_next(i))
    }

    /// Whether block `i` and the one after it, both before the last, fit one block
    /// together. A run the GC packs is a chain of such pairs, so a block that packs with
    /// neither neighbour never joins one.
    fn packs_with_next(&self, i: usize) -> bool {
        let next_idx = i + 1;
        // The last block never joins a run: writers append to it, and the apply's
        // staleness check names it by position.
        if next_idx + 1 >= self.blocks.len() {
            return false;
        }
        let left = &self.blocks[i];
        let right = &self.blocks[next_idx];
        let combined_entries = u32::from(left.num_entries) + u32::from(right.num_entries);

        combined_entries <= u32::from(E::RECOMMENDED_BLOCK_ENTRIES)
            && Self::spans_one_block(left.first_doc_id, right.last_doc_id)
    }

    /// How many consecutive blocks from `i` the GC packs into one: the longest run before
    /// the last block, every one of them `usable`, whose entries fit one block. The scan
    /// and [`Self::gc_snapshot`] both walk the blocks with it, so the snapshot copies
    /// exactly the runs the scan packs. Below 2 when block `i` starts no run.
    pub(crate) fn compaction_run(&self, i: usize, usable: impl Fn(&IndexBlock) -> bool) -> usize {
        let last_idx = self.blocks.len().saturating_sub(1);
        let limit = u32::from(E::RECOMMENDED_BLOCK_ENTRIES);
        let mut total = 0;
        let mut run = 0;
        while i + run < last_idx && usable(&self.blocks[i + run]) {
            let block = &self.blocks[i + run];
            let next = total + u32::from(block.num_entries);
            if next > limit
                || !Self::spans_one_block(self.blocks[i].first_doc_id, block.last_doc_id)
            {
                break;
            }
            total = next;
            run += 1;
        }
        run
    }

    /// Whether entries from `first` to `last` can share one block: every delta between
    /// them fits the codec's, whichever base it takes. A run spanning more would split
    /// back into as many blocks, so packing it would never shrink it.
    pub(crate) fn spans_one_block(first: DocId, last: DocId) -> bool {
        E::Delta::from_u64(last - first).is_some()
    }

    /// A private copy of the blocks a GC scan has to decode, for scanning without a lock.
    ///
    /// With [`GcSnapshotScope::DirtyBlocks`](crate::GcSnapshotScope::DirtyBlocks), blocks
    /// whose doc-ID range holds nothing `live` reports gone keep their bounds and entry
    /// count but no data, so a scan of the copy skips them as it would skip the originals,
    /// and a repair never touches them. The blocks of a run the scan will pack (see
    /// [`Self::compaction_run`]) are copied regardless. Returns `None` when no block needs
    /// a look. Scan the copy with the same `live`: another source may find a dataless block dirty and leave
    /// its entries uncollected for this cycle.
    pub fn gc_snapshot(
        &self,
        live: &impl crate::DocLiveness,
        scope: crate::GcSnapshotScope,
    ) -> Option<Self> {
        let span = self.doc_id_range()?;
        if !live.any_gone(*span.start(), *span.end()) && !self.has_compactable_run() {
            return None;
        }
        let mut copy = Self {
            blocks: ThinVec::with_capacity(self.blocks.len()),
            n_unique_docs: self.n_unique_docs,
            flags: self.flags,
            gc_marker: AtomicU32::new(self.gc_marker()),
            unique_id: self.unique_id,
            extras: ThinVec::new(),
            _encoder: Default::default(),
        };
        let mut i = 0;
        while i < self.blocks.len() {
            // Copying a run lets the scan compact it even where nothing is gone.
            let run = match scope {
                crate::GcSnapshotScope::AllBlocks => 1,
                crate::GcSnapshotScope::DirtyBlocks => self.compaction_run(i, |_| true).max(1),
            };
            for j in i..i + run {
                let b = &self.blocks[j];
                if scope == crate::GcSnapshotScope::AllBlocks
                    || run > 1
                    || live.any_gone(b.first_doc_id, b.last_doc_id)
                {
                    // The extras go with the block: a repair carries the bits onto the
                    // survivors.
                    let extras = self.extras.get(j).cloned().unwrap_or_default();
                    copy.push_block(b.clone(), extras);
                } else {
                    let hollow = IndexBlock {
                        first_doc_id: b.first_doc_id,
                        last_doc_id: b.last_doc_id,
                        num_entries: b.num_entries,
                        buffer: Vec::new(),
                    };
                    copy.push_block(hollow, BlockExtras::default());
                }
            }
            i += run;
        }
        Some(copy)
    }

    /// The doc IDs the index spans, from its first block's first to its last block's last;
    /// `None` for an index without blocks.
    pub fn doc_id_range(&self) -> Option<RangeInclusive<DocId>> {
        Some(self.blocks.first()?.first_doc_id..=self.blocks.last()?.last_doc_id)
    }

    /// The doc IDs the last block spans; `None` for an index without blocks.
    pub fn last_block_doc_id_range(&self) -> Option<RangeInclusive<DocId>> {
        let last = self.blocks.last()?;
        Some(last.first_doc_id..=last.last_doc_id)
    }

    /// The memory size of the index in bytes.
    pub fn memory_usage(&self) -> usize {
        let blocks_heap = self.blocks.mem_usage();
        let blocks_buffers: usize = self.blocks.iter().map(|b| b.buffer.capacity()).sum();
        let stack = std::mem::size_of::<Self>();

        blocks_heap + blocks_buffers + self.extras_mem_usage() + stack
    }

    /// Heap bytes held by [`Self::extras`], including each block's bitset.
    pub(crate) fn extras_mem_usage(&self) -> usize {
        self.extras.mem_usage()
            + self
                .extras
                .iter()
                .map(BlockExtras::mem_usage)
                .sum::<usize>()
    }

    /// Whether entry `ordinal` (its 0-based position within block `block_idx`) belongs to a
    /// document with a field-level expiration.
    #[inline(always)]
    pub(crate) fn expiration_bit(&self, block_idx: usize, ordinal: u16) -> bool {
        self.extras
            .get(block_idx)
            .is_some_and(|extras| extras.expiration.contains(ordinal))
    }

    /// The extremes block `block_idx`'s term scores depend on; [`BlockStats::UNKNOWN`] when
    /// its entries were written without [`DocStats`].
    #[inline(always)]
    pub fn block_stats(&self, block_idx: usize) -> BlockStats {
        self.extras
            .get(block_idx)
            .map_or(BlockStats::UNKNOWN, |extras| extras.stats)
    }

    /// Add a new record to the index. Returns an [`AddRecordOutcome`] reporting how many bytes
    /// the index's memory usage grew by and how many new index blocks the write created (0 in
    /// the common case, up to 2 when a new block was needed for the encoded delta and/or the
    /// previous block was full). Callers that maintain a per-spec block counter should add
    /// `outcome.blocks_added` to it.
    ///
    /// It is expected that the document ID of the record is greater than or equal to the last
    /// document ID in the index.
    pub fn add_record(&mut self, record: &RSIndexResult) -> std::io::Result<AddRecordOutcome> {
        self.add_entry(
            record.doc_id,
            record.has_field_expiration,
            None,
            |writer, delta| E::encode(writer, delta, record),
        )
    }

    /// [`Self::add_record`] for a term posting of a document with statistics `doc`: the block
    /// it lands in widens its [`BlockStats`] to cover it, so readers can bound the block's
    /// scores. A block that also takes a posting through [`Self::add_record`] knows nothing
    /// about its scores from then on.
    pub fn add_term_record(
        &mut self,
        record: &RSIndexResult,
        doc: &DocStats,
    ) -> std::io::Result<AddRecordOutcome> {
        self.add_entry(
            record.doc_id,
            record.has_field_expiration,
            Some((record.freq, doc)),
            |writer, delta| E::encode(writer, delta, record),
        )
    }

    /// Add an entry for `doc_id`, letting `encode` write the payload.
    ///
    /// Everything an add does apart from writing the payload depends only on the
    /// document ID and field-expiration bit, so callers holding something other than
    /// an [`RSIndexResult`] — see [`Self::add_prepared_record`] — reuse all of it.
    fn add_entry<F>(
        &mut self,
        doc_id: DocId,
        has_field_expiration: bool,
        term_stats: Option<(u32, &DocStats)>,
        encode: F,
    ) -> std::io::Result<AddRecordOutcome>
    where
        F: FnOnce(ControlledCursor<'_>, E::Delta) -> std::io::Result<usize>,
    {
        let same_doc = match (
            E::ALLOW_DUPLICATES,
            self.last_doc_id().map(|d| d == doc_id).unwrap_or_default(),
        ) {
            (true, true) => true,
            (false, true) => {
                // Even though we might allow duplicate document IDs, this encoder does not allow
                // it since it will contain redundant information. Therefore, we are skipping this
                // record.
                return Ok(AddRecordOutcome::default());
            }
            (_, false) => false,
        };

        let blocks_before = self.blocks.len();

        // We take ownership of the block since we are going to keep using self. So we can't have a
        // mutable reference to the block we are working with at the same time.
        let (mut block, mut extras) = self.take_block(doc_id, same_doc);
        let mut mem_growth = 0;

        let delta_base = E::delta_base(&block);
        debug_assert!(
            doc_id >= delta_base,
            "documents should be encoded in the order of their IDs"
        );
        let delta = doc_id.wrapping_sub(delta_base);

        let delta = match E::Delta::from_u64(delta) {
            Some(delta) => delta,
            None => {
                // The delta is too large for this encoder. We need to create a new block.
                // Since the new block is empty, we'll start with `delta` equal to 0.
                let new_block = IndexBlock::new(doc_id);

                // We won't use the block so make sure to put it back
                mem_growth += self.add_block(block, std::mem::take(&mut extras));
                block = new_block;

                E::Delta::zero()
            }
        };

        let buf_cap = block.buffer.capacity();
        let writer = block.writer();
        let _bytes_written = encode(writer, delta)?;

        // We don't use `_bytes_written` returned by the encoder to determine by how much memory
        // grew because the buffer might have had enough capacity for the bytes in the encoding.
        // Instead we took the capacity of the buffer before the write and now check by how much it
        // has increased (if any).
        let buf_growth = block.buffer.capacity() - buf_cap;

        // The codec does not carry the field-expiration flag: it goes into the block's bitset,
        // at the entry's ordinal within the block — the current `num_entries`, before the bump
        // below.
        let buf_growth = if has_field_expiration {
            let bits_before = extras.expiration.mem_usage();
            extras.expiration.insert(block.num_entries);
            buf_growth + extras.expiration.mem_usage() - bits_before
        } else {
            buf_growth
        };

        extras.stats = match term_stats {
            Some((freq, doc)) => {
                let mut stats = if block.num_entries == 0 {
                    BlockStats::EMPTY
                } else {
                    extras.stats
                };
                stats.include(freq, doc);
                stats
            }
            None => BlockStats::UNKNOWN,
        };

        debug_assert!(block.num_entries.saturating_add(1) < u16::MAX);
        block.num_entries += 1;
        block.last_doc_id = doc_id;

        // We took ownership of the block so put it back
        mem_growth += self.add_block(block, extras);

        if !same_doc {
            self.n_unique_docs += 1;
        } else {
            self.flags |= IndexFlags_Index_HasMultiValue;
        }

        let total_mem_growth = buf_growth + mem_growth;
        // A single add_record can grow memory by at most one block-buffer doubling plus the
        // overhead of inserting one new block into the `blocks` ThinVec — comfortably below 4 GiB.
        debug_assert!(
            total_mem_growth <= u32::MAX as usize,
            "AddRecordOutcome::mem_growth overflowed u32 ({total_mem_growth} bytes in one add)"
        );
        Ok(AddRecordOutcome {
            mem_growth: total_mem_growth as u32,
            blocks_added: (self.blocks.len() - blocks_before) as u32,
        })
    }

    /// Returns the last document ID in the index, if any.
    pub fn last_doc_id(&self) -> Option<DocId> {
        self.blocks.last().map(|b| b.last_doc_id)
    }

    /// Take a block that can be written to, with its extras.
    fn take_block(&mut self, doc_id: DocId, same_doc: bool) -> (IndexBlock, BlockExtras) {
        if self.blocks.is_empty()
            || (
                // If the block is full
                !same_doc
                    && self
                        .blocks
                        .last()
                        .expect("we just confirmed there are blocks")
                        .num_entries
                        >= E::RECOMMENDED_BLOCK_ENTRIES
            )
        {
            (IndexBlock::new(doc_id), BlockExtras::default())
        } else {
            let block = self
                .blocks
                .pop()
                .expect("to get the last block since we know there is one");
            (block, self.extras.pop().unwrap_or_default())
        }
    }

    /// Move every block out of the index, in order, each with its extras.
    pub(crate) fn take_blocks(
        &mut self,
    ) -> impl Iterator<Item = (IndexBlock, BlockExtras)> + use<E> {
        let mut extras = std::mem::take(&mut self.extras).into_iter();
        std::mem::take(&mut self.blocks)
            .into_iter()
            .map(move |block| (block, extras.next().unwrap_or_default()))
    }

    /// Add a block back to the index. This allows us to control the growth strategy used by the
    /// `blocks` vector.
    ///
    /// It returns how many bytes have been added to the size of the heap allocations backing the
    /// blocks vector and [`Self::extras`].
    fn add_block(&mut self, block: IndexBlock, extras: BlockExtras) -> usize {
        let had_allocated = self.blocks.has_allocated();
        let mem_growth = if self.blocks.len() == self.blocks.capacity() {
            self.blocks.reserve_exact(1);

            if had_allocated {
                IndexBlock::STACK_SIZE
            } else {
                // Nothing is allocated until the first block is added.
                // When that happens, the heap allocation has to grow by the size of the block
                // as well as the size of the thin vector head (i.e. length and capacity).
                self.blocks.mem_usage()
            }
        } else {
            0
        };

        mem_growth + self.push_block(block, extras)
    }

    /// Append `block` with its `extras`. Returns how many bytes [`Self::extras`]'s own
    /// allocation grew by; the growth of `blocks` and of the bitset in `extras` is the caller's
    /// to count.
    pub(crate) fn push_block(&mut self, block: IndexBlock, extras: BlockExtras) -> usize {
        self.blocks.push(block);
        if self.extras.is_empty() && extras.is_default() {
            return 0;
        }
        let before = self.extras.mem_usage();
        // The first extras that say something create the array, with default extras for the
        // blocks before it. Grow exactly, as `Self::add_block` grows `blocks`: an index with
        // extras pays a second reallocation per new block, but holds no spare slots.
        let missing = self.blocks.len() - self.extras.len();
        self.extras.reserve_exact(missing);
        self.extras
            .extend(std::iter::repeat_with(BlockExtras::default).take(missing - 1));
        self.extras.push(extras);
        self.extras.mem_usage() - before
    }

    /// Returns the number of unique documents in the index.
    pub const fn unique_docs(&self) -> u32 {
        self.n_unique_docs
    }

    /// Returns the flags of this index.
    pub const fn flags(&self) -> IndexFlags {
        self.flags
    }

    /// Return the debug summary for this inverted index.
    pub fn summary(&self) -> Summary {
        Summary {
            number_of_docs: self.n_unique_docs,
            number_of_entries: self.n_unique_docs as usize,
            last_doc_id: self.last_doc_id().unwrap_or(0),
            flags: self.flags as _,
            number_of_blocks: self.blocks.len(),
            block_efficiency: 0.0,
            has_efficiency: false,
        }
    }

    /// Return basic information about the blocks in this inverted index.
    pub fn blocks_summary(&self) -> Vec<BlockSummary> {
        self.blocks
            .iter()
            .map(|b| BlockSummary {
                first_doc_id: b.first_doc_id,
                last_doc_id: b.last_doc_id,
                number_of_entries: b.num_entries,
            })
            .collect()
    }

    /// Returns the number of blocks in this index.
    pub fn number_of_blocks(&self) -> usize {
        self.blocks.len()
    }

    /// Get a reference to the block at the given index, if it exists. This is only used by some C tests.
    pub fn block_ref(&self, index: usize) -> Option<&IndexBlock> {
        self.blocks.get(index)
    }

    /// Get the current GC marker of this index. This is only used by the some C tests.
    pub fn gc_marker(&self) -> u32 {
        self.gc_marker.load(atomic::Ordering::Relaxed)
    }

    /// Increment the GC marker of this index. This is only used by the some C tests.
    pub fn gc_marker_inc(&self) {
        self.gc_marker.fetch_add(1, atomic::Ordering::Relaxed);
    }

    /// Returns the unique identifier for this index instance. This ID is assigned once at
    /// construction time and never changes. Used to detect the ABA problem in cursor
    /// revalidation.
    pub const fn unique_id(&self) -> IndexUniqueId {
        self.unique_id
    }
}

impl<E: NumericEncoder> InvertedIndex<E> {
    /// Add an entry whose representation the caller already obtained from
    /// [`NumericEncoder::prepare`].
    ///
    /// Equivalent to [`Self::add_record`] with a numeric record holding the same
    /// document ID, value, and field-expiration bit — same bytes, same outcome —
    /// without classifying the value a second time or building an [`RSIndexResult`]
    /// to carry it.
    pub fn add_prepared_record(
        &mut self,
        doc_id: DocId,
        prepared: PreparedValue,
        has_field_expiration: bool,
    ) -> std::io::Result<AddRecordOutcome> {
        self.add_entry(doc_id, has_field_expiration, None, |writer, delta| {
            E::encode_prepared(writer, delta, prepared)
        })
    }
}
