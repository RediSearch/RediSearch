/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::{io::Cursor, marker::PhantomData, ptr::NonNull, sync::atomic};

use ref_mode::{Active, Ref, SharedPtr, Suspended};

use super::{
    IndexReader, NumericReader, PointsToOpaqueIndex, RefreshOutcome, ReseatIndex, ResumableReader,
    SuspendableReader, TermReader,
};
use crate::{
    DecodedBy, Decoder, Encoder, HasInnerIndex, InvertedIndex, NumericDecoder, TermDecoder,
    index::unique_id::IndexUniqueId,
    opaque::OpaqueEncoding,
    score_bound::{BlockBound, BlockScores, MinCompetitiveScore, TermBlockScoring, can_drop},
};
use ffi::{IndexFlags, IndexFlags_Index_HasMultiValue};
use index_result::RSIndexResult;
use rqe_core::DocId;

/// Reader that is able to read the records from an [`InvertedIndex`].
///
/// Parameterised over a [`Ref`] mode:
///
/// - With [`Active<'index>`], the pointers in this struct are real `&'index` references
///   into the index and the [`IndexReader`] trait is implemented — see
///   [`IndexReaderCore`] for that instantiation.
/// - With [`Suspended`], the pointers are inert raw
///   pointers — the struct is a passive carrier across a lock release/reacquire
///   cycle. It will be re-promoted to [`Active`] under the read lock before any
///   reading happens.
///
/// # Invariants
///
/// 1. **Layout compatibility across modes.** The [`Active`] and [`Suspended`]
///    instantiations are layout-identical — same size, alignment, and per-field
///    offsets — so a `Box` of one may be reinterpreted as a `Box` of the other.
///    This is what the [`SuspendableReader`]/[`ResumableReader`] contract this
///    type satisfies requires. It holds because `Rf` flows only through the
///    `#[repr(transparent)]`-over-`NonNull` [`SharedPtr`] fields (`ii`, `buf`)
///    and the struct is `#[repr(C)]`. Mechanically enforced by the `const _`
///    proof below.
#[repr(C)]
pub struct RawIndexReaderCore<Rf: Ref, E> {
    /// The inverted index that is being read from.
    pub(crate) ii: SharedPtr<Rf, InvertedIndex<E>>,

    /// The buffer of the current block. In [`Active`] mode this is a real
    /// `&'index [u8]` into the block buffer; in [`Suspended`]
    /// mode it is a raw pointer that may be stale and is refreshed when
    /// re-promoting to [`Active`].
    buf: SharedPtr<Rf, [u8]>,

    /// The current read position into [`Self::buf`].
    buf_pos: u64,

    /// The index of the current block in the `blocks` vector. This is used to keep track of
    /// which block we are currently reading from, especially when the current buffer is empty and we
    /// need to move to the next block.
    pub(crate) current_block_idx: usize,

    /// The last document ID that was read from the index. This is used to determine the base
    /// document ID for delta calculations.
    pub(crate) last_doc_id: DocId,

    /// The ordinal (0-based position) within the current block of the *next* entry to be decoded.
    /// Used to index the index's per-block `expiration` bitsets so each decoded result carries its
    /// document-level field-expiration flag. Reset to 0 whenever the current block changes.
    pub(crate) entry_in_block: u16,

    /// The marker of the inverted index when this reader last read from it. This is used to
    /// detect if the index has been modified since the last read, in which case the reader
    /// should be reset.
    pub(crate) gc_marker: u32,

    /// The unique ID of the inverted index when this reader was created. Used together with
    /// pointer comparison in [`Self::points_to_ii`] to detect the ABA problem: if the original
    /// index is freed and a new one is allocated at the same address, the unique IDs will differ.
    ii_unique_id: IndexUniqueId,

    /// How the scores of each block and posting are bounded, for a reader over term postings
    /// whose query skips by score; `None` reports no bounds. Boxed so that the readers that do
    /// not score, which are most of them, carry one pointer rather than the block's kept
    /// scores. It names no `Rf` type, so both modes lay it out alike.
    scoring: Option<Box<ReaderScoring>>,

    /// The frequency of the record last read, which bounds it more tightly than its block's
    /// highest. Stored on every read, scoring or not, so that reads do not branch on it.
    last_freq: u32,

    /// Keeps `E` in the type signature even though it only appears through `ii`.
    _phantom: PhantomData<E>,
}

/// Alias for an [`Active`] [`RawIndexReaderCore`] — the only instantiation
/// that can actually read records from the underlying index.
pub type IndexReaderCore<'index, E> = RawIndexReaderCore<Active<'index>, E>;

// Compile-time proof of invariant 1 on `RawIndexReaderCore`: its `Active` and
// `Suspended` instantiations are layout-identical. `E` is fixed to a concrete
// encoding — it does not participate in the `Rf`-dependent layout (it appears
// only inside the `SharedPtr` pointee type and a `PhantomData`).
const _: () = {
    use std::mem::{align_of, offset_of, size_of};
    type A = RawIndexReaderCore<Active<'static>, crate::codec::doc_ids_only::DocIdsOnly>;
    type S = RawIndexReaderCore<Suspended, crate::codec::doc_ids_only::DocIdsOnly>;
    assert!(offset_of!(A, ii) == offset_of!(S, ii));
    assert!(offset_of!(A, buf) == offset_of!(S, buf));
    assert!(offset_of!(A, buf_pos) == offset_of!(S, buf_pos));
    assert!(offset_of!(A, current_block_idx) == offset_of!(S, current_block_idx));
    assert!(offset_of!(A, last_doc_id) == offset_of!(S, last_doc_id));
    assert!(offset_of!(A, gc_marker) == offset_of!(S, gc_marker));
    assert!(offset_of!(A, ii_unique_id) == offset_of!(S, ii_unique_id));
    assert!(offset_of!(A, scoring) == offset_of!(S, scoring));
    assert!(offset_of!(A, last_freq) == offset_of!(S, last_freq));
    assert!(size_of::<A>() == size_of::<S>());
    assert!(align_of::<A>() == align_of::<S>());
};

/// A reader's [`TermBlockScoring`], with the scores of the block it last bounded.
#[derive(Debug, Clone, Copy)]
struct ReaderScoring {
    terms: TermBlockScoring,
    /// The scores of the block last bounded, kept so that a reader and the iterators above it
    /// ask for the same block's bounds without recomputing them; `None` until a block is.
    block: Option<ScoredBlock>,
}

/// The [`BlockScores`] of one block, with what identifies the block they were computed for.
#[derive(Debug, Clone, Copy)]
struct ScoredBlock {
    /// The block's position in the index.
    idx: usize,
    /// The block's entry count when its scores were computed. Writes append to the last block
    /// while the reader is suspended, raising its stats without moving the GC marker; they
    /// also raise the count, which tells the scores are stale.
    num_entries: u16,
    scores: BlockScores,
}

impl<Rf: Ref, E: Encoder> RawIndexReaderCore<Rf, E> {
    /// Check if this reader is reading from the given index by comparing both their pointers and
    /// unique IDs. The dual check prevents the ABA problem: if the original index is freed and a
    /// new one is allocated at the same address, the unique IDs will differ.
    ///
    /// Reads only the raw `ii` pointer and the cached `ii_unique_id` — it never
    /// dereferences the index — so leaves can call it on their suspended form,
    /// before deciding whether to [reseat](Self::reseat_index) the reader.
    pub fn points_to_ii(&self, index: &InvertedIndex<E>) -> bool {
        std::ptr::eq(self.ii.as_raw(), index) && self.ii_unique_id == index.unique_id()
    }

    /// Adopt `ii`'s provenance for this reader's index pointer.
    ///
    /// The pointer [`new`](RawIndexReaderCore::new) installs descends from the
    /// `&InvertedIndex` it is handed. Any `&mut` taken on that index afterwards —
    /// by a writer appending to it or by a garbage-collection pass — invalidates
    /// the derivation while leaving the address and unique id alone, so reading
    /// through it is undefined behaviour even though
    /// [`points_to_ii`](RawIndexReaderCore::points_to_ii) still answers `true`.
    /// Revalidation re-resolves the index through its owner anyway in order to
    /// *ask* that question; this installs the answer's fresh derivation, so every
    /// later read goes through a live one.
    ///
    /// Laundering, not a swap: `ii` must be the index the reader already reads.
    /// [`swap_index`](RawIndexReaderCore::swap_index) is the latter.
    ///
    /// # Safety
    ///
    /// 1. `ii` must point to the index this reader already reads, as
    ///    [`points_to_ii`](RawIndexReaderCore::points_to_ii) defines it.
    /// 2. `ii` must have been derived after the last write to the index, typically
    ///    by resolving it again through its owner. A pointer obtained before that
    ///    write — the reader's own included — does not qualify.
    /// 3. From this call until the reader is next suspended across a lock release,
    ///    or dropped, the index must stay allocated, must not be written to, and
    ///    no `&mut` to it may exist. A write after that point must be followed by
    ///    another reseat before the reader reads again. On an [`Active`] reader
    ///    this is what stands in for the `'index` lifetime of the reference
    ///    installed.
    pub unsafe fn reseat_index(&mut self, ii: NonNull<InvertedIndex<E>>) {
        debug_assert!(
            // SAFETY: 3. makes `ii` valid for reads.
            self.points_to_ii(unsafe { ii.as_ref() }),
            "reseat must not move the reader to a different index"
        );

        // SAFETY: 3. upholds the `Active` invariant for as long as the reader reads
        // through the pointer. Unlike the one `new` installs, it stays valid: by 2.
        // `ii` postdates the last write, so it is not an heir of a pointer a write
        // invalidated.
        self.ii = unsafe { SharedPtr::from_non_null_unchecked(ii) };
    }
}

/// `IndexReaderCore<Active<'a>, E>` suspends to `IndexReaderCore<Suspended, E>`.
///
/// SAFETY: the layout compatibility this trait requires is invariant 1 on
/// [`RawIndexReaderCore`], enforced by the `const _` proof there.
unsafe impl<'a, E> SuspendableReader for RawIndexReaderCore<Active<'a>, E> {
    type Suspended = RawIndexReaderCore<Suspended, E>;
}

/// Inverse of the above: `RawIndexReaderCore<Suspended, E>` resumes to
/// `IndexReaderCore<Active<'a>, E>` at any index lifetime `'a`.
///
/// SAFETY: layout compatibility is invariant 1 on [`RawIndexReaderCore`]
/// (const proof there).
unsafe impl<E: 'static> ResumableReader for RawIndexReaderCore<Suspended, E>
where
    for<'a> RawIndexReaderCore<Active<'a>, E>: IndexReader<'a>,
{
    type Resumed<'a> = RawIndexReaderCore<Active<'a>, E>;

    unsafe fn refresh_pointers(&mut self) -> RefreshOutcome {
        // The `InvertedIndex` that `self.ii` points to is owned by the spec; its
        // address is stable for the spec's lifetime (GC mutates it in place
        // rather than replacing the struct). We reach its fields through a raw
        // pointer, borrowing a single field at a time, rather than forming a
        // `&InvertedIndex` over the whole struct.
        let ii = self.ii.as_raw();

        // SAFETY: this fn's contract (see [`ResumableReader::refresh_pointers`])
        // guarantees no concurrent writer/GC mutates or aliases the index for the
        // call's duration, so reading the atomic `gc_marker` field is a
        // data-race-free shared access; the borrow is scoped to that field and
        // does not escape.
        let current_gc = unsafe { (*ii).gc_marker.load(atomic::Ordering::Relaxed) };
        if current_gc != self.gc_marker {
            // GC ran while we were suspended. The cached block offset is
            // stale; refreshing the buffer pointer alone would not be
            // enough, and would in fact mislead the caller into thinking
            // the offset is still valid. Leave `self.buf` as it is (its
            // value is about to be overwritten by `rewind` on the active
            // side) and report that a re-seek is needed.
            return RefreshOutcome::NeedsReseek;
        }

        // SAFETY: as above — the contract excludes any concurrent aliasing
        // writer, so borrowing only the `blocks` field for the buffer refresh is
        // sound.
        let blocks = unsafe { &(*ii).blocks };
        if !blocks.is_empty() && self.current_block_idx < blocks.len() {
            let current_block = &blocks[self.current_block_idx];
            let new_slice = current_block.buffer.as_slice();

            // Compare the current block buffer's base address against the one we
            // cached. Reading the address of `self.buf` does *not* dereference it
            // — its pointee may be dangling; we only inspect the pointer value.
            let old_base = self.buf.as_raw().cast::<u8>();
            let new_base = new_slice.as_ptr();

            if !std::ptr::eq(old_base, new_base) {
                // The block buffer was reallocated to a different address by a
                // non-GC operation (e.g. an append that outgrew its allocation)
                // without bumping the GC marker. Comparing addresses is ABA-safe
                // here for the reason given in [`IndexReader::needs_revalidation`]:
                // only an append can free and reallocate a buffer without moving
                // the marker, and an append cannot leave the length where it was.
                //
                // Refreshing only `self.buf` would
                // leave the iterator's cached `result` holding an `RSOffsetSlice`
                // that still borrows the *old*, now-freed allocation — a
                // use-after-free the moment a caller reads `current()` / iterates
                // offsets after resume. Force a re-seek so the active side rewinds
                // and re-decodes the current document, rebuilding every borrowed
                // slice against the live buffer.
                return RefreshOutcome::NeedsReseek;
            } else {
                // Same base address: the allocation did not move (an in-place realloc
                // preserves the bytes the offset slice borrows, and blocks only grow
                // by appending), so the cached result stays valid. Refresh the
                // pointer's provenance to the live slice.
                let new_buf: NonNull<[u8]> = NonNull::from(new_slice);
                self.buf = SharedPtr::from_non_null(new_buf);
            }
        }

        RefreshOutcome::Ok
    }
}

// Automatically implemented if the IndexReaderCore uses a NumericDecoder.
impl<'index, E: DecodedBy<Decoder = D> + 'index, D: Decoder + NumericDecoder> NumericReader<'index>
    for RawIndexReaderCore<Active<'index>, E>
{
}

/// Resolve an opaque [`InvertedIndex`](crate::opaque::InvertedIndex) and compare
/// it against this reader's own `ii` pointer, via
/// [`E::from_opaque`](crate::DecodedBy) and
/// [`points_to_ii`](RawIndexReaderCore::points_to_ii). Implemented for every `Rf`
/// so leaves (`Term`) can call it on their suspended form, before reseating.
impl<Rf: Ref, E: DecodedBy<Decoder = D> + OpaqueEncoding, D: Decoder + TermDecoder>
    PointsToOpaqueIndex for RawIndexReaderCore<Rf, E>
where
    E::Storage: HasInnerIndex<E>,
{
    fn points_to_the_same_opaque_index(&self, opaque: &crate::opaque::InvertedIndex) -> bool {
        let storage = E::from_opaque(opaque);
        let ii = storage.inner_index();
        self.points_to_ii(ii)
    }
}

/// Resolves the opaque index to the typed one it holds, as
/// [`PointsToOpaqueIndex`] does, and reseats on that.
impl<Rf: Ref, E: DecodedBy<Decoder = D> + OpaqueEncoding, D: Decoder + TermDecoder>
    ReseatIndex<crate::opaque::InvertedIndex> for RawIndexReaderCore<Rf, E>
where
    E::Storage: HasInnerIndex<E>,
{
    unsafe fn reseat(&mut self, index: NonNull<crate::opaque::InvertedIndex>) {
        // SAFETY: the trait's contract makes `index` valid for reads.
        let ii = E::from_opaque(unsafe { index.as_ref() }).inner_index();
        // SAFETY: derived from `index`, so it inherits the requirements the caller
        // upholds for it.
        unsafe { self.reseat_index(NonNull::from(ii)) }
    }
}

/// Automatically implemented if the IndexReaderCore uses a TermDecoder.
/// The [`PointsToOpaqueIndex`] supertrait is satisfied via the impl above.
impl<'index, E: DecodedBy<Decoder = D> + OpaqueEncoding + 'index, D: Decoder + TermDecoder>
    TermReader<'index> for RawIndexReaderCore<Active<'index>, E>
where
    E::Storage: HasInnerIndex<E>,
{
}

impl<'index, E: DecodedBy<Decoder = D> + 'index, D: Decoder> IndexReader<'index>
    for RawIndexReaderCore<Active<'index>, E>
{
    #[inline(always)]
    fn next_record(&mut self, result: &mut RSIndexResult<'index>) -> std::io::Result<bool> {
        if !self.ensure_entry_left() {
            // No more blocks to read from
            return Ok(false);
        }

        let ii = self.ii.get();
        let block = &ii.blocks[self.current_block_idx];
        let base = D::base_id(block, self.last_doc_id);
        let mut cursor = Cursor::new(self.buf.get());
        cursor.set_position(self.buf_pos);
        D::decode(&mut cursor, base, result)?;
        self.buf_pos = cursor.position();

        // The codec does not carry the field-expiration flag; it lives in the
        // index's per-block bitsets, indexed by block and entry ordinal.
        result.has_field_expiration =
            ii.expiration_bit(self.current_block_idx, self.entry_in_block);
        self.entry_in_block += 1;

        self.last_doc_id = result.doc_id;
        self.last_freq = result.freq;

        Ok(true)
    }

    #[inline(always)]
    fn seek_record(
        &mut self,
        doc_id: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<bool> {
        if !self.skip_to(doc_id) {
            return Ok(false);
        }

        let ii = self.ii.get();
        let base = D::base_id(&ii.blocks[self.current_block_idx], self.last_doc_id);
        let mut cursor = Cursor::new(self.buf.get());
        cursor.set_position(self.buf_pos);
        let skipped = D::seek(&mut cursor, base, doc_id, result)?;
        self.buf_pos = cursor.position();

        match skipped {
            Some(skipped) => {
                self.entry_in_block += skipped;
                result.has_field_expiration =
                    ii.expiration_bit(self.current_block_idx, self.entry_in_block);
                self.entry_in_block += 1;
                self.last_doc_id = result.doc_id;
                self.last_freq = result.freq;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    #[inline(always)]
    fn skip_to(&mut self, doc_id: DocId) -> bool {
        let ii = self.ii.get();
        if ii.blocks.is_empty() {
            return false;
        }

        if ii.blocks[self.current_block_idx].last_doc_id >= doc_id {
            // We are already in the correct block
            return true;
        }

        // SAFETY: it is safe to unwrap because we checked that the blocks are not empty when
        // creating the reader.
        if ii.blocks.last().unwrap().last_doc_id < doc_id {
            // The document ID is greater than the last document ID in the index
            return false;
        }

        // Check if the very next block is correct before doing a binary search. This is a small
        // optimization for the common case where we are skipping to the next block.
        let search_start = self.current_block_idx + 1;
        if let Some(next_block) = ii.blocks.get(search_start)
            && next_block.last_doc_id >= doc_id
        {
            self.set_current_block(search_start);
            return true;
        }

        // Binary search to find the correct block index
        let relative_idx = ii.blocks[search_start..]
            .binary_search_by_key(&doc_id, |b| b.last_doc_id)
            .unwrap_or_else(|insertion_point| insertion_point);

        self.set_current_block(search_start + relative_idx);

        true
    }

    fn reset(&mut self) {
        // A GC pass may have rewritten the blocks, so positions no longer name the same ones.
        self.forget_scored_block();
        let ii = self.ii.get();
        if !ii.blocks.is_empty() {
            self.set_current_block(0);
        } else {
            self.buf = SharedPtr::from_ref(&[]);
            self.buf_pos = 0;
            self.last_doc_id = 0;
        }

        self.gc_marker = self.ii.get().gc_marker.load(atomic::Ordering::Relaxed);
    }

    fn unique_docs(&self) -> u64 {
        self.ii.get().unique_docs() as u64
    }

    fn has_duplicates(&self) -> bool {
        self.ii.get().flags() & IndexFlags_Index_HasMultiValue > 0
    }

    fn flags(&self) -> IndexFlags {
        self.ii.get().flags()
    }

    fn reports_score_bounds(&self) -> bool {
        self.scoring.is_some() && !self.has_duplicates()
    }

    fn current_record_max_score(&self) -> f64 {
        match &self.scoring {
            Some(scoring) if self.is_positioned() => scoring
                .terms
                .posting_bound(&self.block_scores(scoring), self.last_freq),
            _ => f64::INFINITY,
        }
    }

    fn current_block_bound(&self) -> Option<BlockBound> {
        let scoring = self.scoring.as_ref()?;
        if !self.is_positioned() {
            return None;
        }
        Some(BlockBound {
            last_doc_id: self.ii.get().blocks[self.current_block_idx].last_doc_id,
            max_score: self.block_scores(scoring).bound(),
        })
    }

    fn max_score(&self) -> f64 {
        self.scoring
            .as_ref()
            .map_or(f64::INFINITY, |scoring| scoring.terms.list_bound())
    }

    fn next_record_with_threshold(
        &mut self,
        result: &mut RSIndexResult<'index>,
        min_competitive_score: MinCompetitiveScore,
    ) -> std::io::Result<bool> {
        let Some(terms) = self.scoring.as_ref().map(|scoring| scoring.terms) else {
            // No bounds: no record can be dropped.
            return self.next_record(result);
        };
        loop {
            if !self.ensure_entry_left() {
                return Ok(false);
            }
            let block = self.score_current_block();
            if can_drop(block.bound(), min_competitive_score) {
                self.skip_rest_of_block();
                continue;
            }
            // The block can reach the threshold: pass over its postings that cannot.
            loop {
                if !self.next_record(result)? {
                    return Ok(false);
                }
                if !can_drop(
                    terms.posting_bound(&block, result.freq),
                    min_competitive_score,
                ) {
                    return Ok(true);
                }
                if self.at_end_of_block() {
                    break;
                }
            }
        }
    }

    fn seek_record_with_threshold(
        &mut self,
        doc_id: DocId,
        result: &mut RSIndexResult<'index>,
        min_competitive_score: MinCompetitiveScore,
    ) -> std::io::Result<bool> {
        let Some(terms) = self.scoring.as_ref().map(|scoring| scoring.terms) else {
            return self.seek_record(doc_id, result);
        };
        if !self.skip_to(doc_id) {
            return Ok(false);
        }
        // The block holding `doc_id` is passed over undecoded when it cannot reach the
        // threshold, and so is the record found when it cannot.
        let block = self.score_current_block();
        if can_drop(block.bound(), min_competitive_score) {
            self.skip_rest_of_block();
            return self.next_record_with_threshold(result, min_competitive_score);
        }
        if !self.seek_record(doc_id, result)? {
            return Ok(false);
        }
        if can_drop(
            terms.posting_bound(&block, result.freq),
            min_competitive_score,
        ) {
            return self.next_record_with_threshold(result, min_competitive_score);
        }
        Ok(true)
    }

    fn needs_revalidation(&self) -> bool {
        let ii = self.ii.get();
        if self.gc_marker != ii.gc_marker.load(atomic::Ordering::Relaxed) {
            return true;
        }

        // Appending to a block reallocates its buffer without bumping `gc_marker`, and either
        // outcome invalidates what this reader cached. A moved buffer leaves the cached pointer
        // dangling. A buffer grown in place keeps the pointer good but makes the cached length
        // short, which would end the read at the old end of the block and drop the appended
        // entries. Both are reported so the caller re-seeks, which repairs either.
        //
        // Only the cached pointer's address and length are read, never the pointee, which is
        // what makes this safe to ask while the buffer it describes may already be freed.
        //
        // ABA-safe, and it is the length rather than the address that makes it so. Exactly two
        // things write a block's buffer: GC repair, which bumps `gc_marker` as the last step of
        // every pass, and appends, which start writing at `buffer.len()` and so only ever grow it.
        // Freeing and reallocating the buffer therefore takes an append, which lengthens it
        // whatever address the allocator hands back, and shortening it back takes a repair, which
        // moves the marker. An unchanged marker, address and length together mean the block has
        // not been written since the reader cached it.
        let Some(block) = ii.blocks.get(self.current_block_idx) else {
            // Nothing cached to go stale: an empty index leaves the reader on the empty slice,
            // and blocks only ever disappear by GC, which the marker above already caught.
            return false;
        };

        let cached = self.buf.as_raw();
        let live: *const [u8] = block.buffer.as_slice();
        !std::ptr::addr_eq(cached, live) || cached.len() != live.len()
    }
}

impl<'index, E: DecodedBy<Decoder = D> + 'index, D: Decoder> RawIndexReaderCore<Active<'index>, E> {
    /// Create a new index reader that reads from the given [`InvertedIndex`].
    ///
    /// # Panic
    /// This function will panic if the inverted index is empty.
    pub(crate) fn new(ii: &'index InvertedIndex<E>) -> Self {
        let (buf, last_doc_id) = if let Some(first_block) = ii.blocks.first() {
            (
                SharedPtr::from_ref(first_block.buffer.as_slice()),
                first_block.first_doc_id,
            )
        } else {
            (SharedPtr::from_ref(&[][..]), 0)
        };

        Self {
            ii: SharedPtr::from_ref(ii),
            buf,
            buf_pos: 0,
            current_block_idx: 0,
            last_doc_id,
            entry_in_block: 0,
            gc_marker: ii.gc_marker.load(atomic::Ordering::Relaxed),
            ii_unique_id: ii.unique_id(),
            scoring: None,
            last_freq: 0,
            _phantom: PhantomData,
        }
    }

    /// Bound the scores of each block and posting with `scoring`, so the reader reports score
    /// bounds and its thresholded reads pass over whole blocks and single postings. For a
    /// reader over term postings only, and before it first reads.
    pub fn set_block_scoring(&mut self, scoring: TermBlockScoring) {
        self.scoring = Some(Box::new(ReaderScoring {
            terms: scoring,
            block: None,
        }));
    }

    /// The scores of the current block: the ones kept when they are the current block's and
    /// no write has appended to it since, else computed afresh.
    #[inline]
    fn block_scores(&self, scoring: &ReaderScoring) -> BlockScores {
        self.scored_block(scoring).scores
    }

    /// [`Self::block_scores`], with what identifies the block.
    #[inline]
    fn scored_block(&self, scoring: &ReaderScoring) -> ScoredBlock {
        let idx = self.current_block_idx;
        let ii = self.ii.get();
        let num_entries = ii.blocks[idx].num_entries;
        match scoring.block {
            Some(kept) if kept.idx == idx && kept.num_entries == num_entries => kept,
            _ => ScoredBlock {
                idx,
                num_entries,
                scores: scoring.terms.block_scores(&ii.block_stats(idx)),
            },
        }
    }

    /// [`Self::block_scores`] for a reader that scores, keeping them for the reads and
    /// iterators that ask again while the reader stays in the block.
    #[inline]
    fn score_current_block(&mut self) -> BlockScores {
        let scoring = self
            .scoring
            .as_ref()
            .expect("only a reader that scores bounds its blocks");
        let scored = self.scored_block(scoring);
        if let Some(scoring) = &mut self.scoring {
            scoring.block = Some(scored);
        }
        scored.scores
    }

    /// Drop the kept block scores, for when block positions may name other blocks.
    #[inline]
    fn forget_scored_block(&mut self) {
        if let Some(scoring) = &mut self.scoring {
            scoring.block = None;
        }
    }

    /// Whether the reader stands after a record it read: the record whose block the score
    /// hooks report on.
    #[inline]
    const fn is_positioned(&self) -> bool {
        self.entry_in_block > 0
    }

    /// Pass over what is left of the current block without decoding it. Leaves the reader as
    /// if it had read the block's last entry, so that entries a write appends to the block
    /// later are decoded against the right base and ordinal.
    #[inline]
    fn skip_rest_of_block(&mut self) {
        let block = &self.ii.get().blocks[self.current_block_idx];
        self.buf_pos = self.buf.get().len() as u64;
        self.last_doc_id = block.last_doc_id;
        self.entry_in_block = block.num_entries;
    }

    /// Whether the reader has read every entry of the current block it holds.
    #[inline]
    const fn at_end_of_block(&self) -> bool {
        (self.buf.get().len() as u64) <= self.buf_pos
    }

    /// Move to the next block when the current one has no entry left to read. False at the
    /// end of the index.
    #[inline]
    fn ensure_entry_left(&mut self) -> bool {
        if self.at_end_of_block() {
            if self.current_block_idx + 1 >= self.ii.get().blocks.len() {
                return false;
            }
            self.set_current_block(self.current_block_idx + 1);
        }
        true
    }

    /// Swap the inverted index of the reader with the supplied index. This is only used by the C
    /// tests to trigger a revalidation.
    pub fn swap_index(&mut self, index: &mut &'index InvertedIndex<E>) {
        let current = self.ii.get();
        let new_ii = std::mem::replace(index, current);
        self.ii = SharedPtr::from_ref(new_ii);
        self.ii_unique_id = new_ii.unique_id();
        self.forget_scored_block();
    }

    /// Get the internal index of the reader. This is only used by some C tests.
    pub const fn internal_index(&self) -> &InvertedIndex<E> {
        self.ii.get()
    }

    /// Set the current active block to the given index
    #[inline(always)]
    fn set_current_block(&mut self, index: usize) {
        let ii = self.ii.get();
        debug_assert!(index < ii.blocks.len(), "block index should stay in bounds");

        self.current_block_idx = index;
        let current_block = &ii.blocks[self.current_block_idx];
        self.last_doc_id = current_block.first_doc_id;
        self.buf = SharedPtr::from_ref(current_block.buffer.as_slice());
        self.buf_pos = 0;
        self.entry_in_block = 0;
    }
}

impl<E: Encoder + DecodedBy> InvertedIndex<E> {
    /// Create a new [`IndexReader`] for this inverted index.
    pub fn reader(&self) -> IndexReaderCore<'_, E> {
        IndexReaderCore::new(self)
    }
}
