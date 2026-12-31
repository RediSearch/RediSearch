/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

mod core;
mod field_mask;
mod geo;
mod numeric;

use ffi::IndexFlags;
use index_result::RSIndexResult;
use rqe_core::{DocId, FieldMask};

use crate::score_bound::{BlockBound, MinCompetitiveScore, can_drop};

pub use self::core::{IndexReaderCore, RawIndexReaderCore};
pub use field_mask::FilterMaskReader;
pub use geo::FilterGeoReader;
pub use numeric::{FilterNumericReader, NumericFilter};

/// Outcome of [`ResumableReader::refresh_pointers`].
///
/// Communicates to the iterator's `resume` body whether the reader's
/// cached buffer pointer was successfully refreshed in place, or whether
/// a garbage-collection cycle invalidated the position and the iterator
/// must rewind + re-seek after being promoted back to [`Active`](ref_mode::Active).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshOutcome {
    /// The buffer pointer was refreshed without intervening GC. The
    /// reader's position is still valid; the caller can cast Suspended →
    /// Active and resume reading at the same offset.
    Ok,
    /// Either GC ran while suspended, or the current block buffer was
    /// relocated by a non-GC reallocation (an append that outgrew its
    /// allocation). Either way the cached block offset — and any
    /// `RSOffsetSlice` the iterator's result borrows from that buffer — is no
    /// longer valid. The caller must promote to Active, rewind, and re-seek to
    /// the last document it returned before suspending, which re-decodes the
    /// current document and rebuilds every borrowed slice against the live
    /// buffer.
    NeedsReseek,
}

/// A reader is something which knows how to read / decode the records from an [`InvertedIndex`](crate::InvertedIndex).
pub trait IndexReader<'index> {
    /// Read the next record from the index into `result`. If there are no more records to read,
    /// then `false` is returned.
    fn next_record(&mut self, result: &mut RSIndexResult<'index>) -> std::io::Result<bool>;

    /// Seek to the first record whose ID is higher or equal to the given document ID and put it
    /// on `recult`. If the end of the index is reached before finding the document ID, then `false`
    /// is returned.
    fn seek_record(
        &mut self,
        doc_id: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<bool>;

    /// Skip forward to the block containing the given document ID. Returns false if the end of the
    /// index was reached and true otherwise.
    fn skip_to(&mut self, doc_id: DocId) -> bool;

    /// Reset the reader to the beginning of the index.
    fn reset(&mut self);

    /// Return the number of unique documents in the underlying index.
    fn unique_docs(&self) -> u64;

    /// Returns true if the underlying index has duplicate document IDs.
    fn has_duplicates(&self) -> bool;

    /// Get the flags of the underlying index
    fn flags(&self) -> IndexFlags;

    /// Check whether the underlying index changed under this reader in a way that invalidates
    /// where it stands: a GC cycle shifting entries, or a write reallocating the block buffer it
    /// is reading. The reader must then be reset and re-seeked before it reads again — re-pointing
    /// the cached buffer is not a substitute, see [`ResumableReader::refresh_pointers`] for why.
    fn needs_revalidation(&self) -> bool;

    /**************** score bounds ****************/

    /// Whether [`current_record_max_score`](Self::current_record_max_score) can ever be finite.
    ///
    /// Fixed when the reader is built. An iterator over this reader reports score bounds exactly
    /// when this holds. A reader that reports them has no
    /// [duplicates](Self::has_duplicates): dropping a document's first record would let it be
    /// yielded through a later one, scored differently.
    fn reports_score_bounds(&self) -> bool {
        false
    }

    /// Upper bound on the final score, under the query's scorer, of the record last read into
    /// the caller's result, or [`f64::INFINITY`] when unknown or when no record has been read.
    ///
    /// Must not cost I/O, and must never be less than the score the scorer would compute.
    fn current_record_max_score(&self) -> f64 {
        f64::INFINITY
    }

    /// Bound on the scores of the record last read and of every record after it up to the end of
    /// the storage block holding it, or `None` when the reader has no block to report or is not
    /// positioned on a record.
    ///
    /// Must not cost I/O.
    fn current_block_bound(&self) -> Option<BlockBound> {
        None
    }

    /// Upper bound on the final score of the record last read and of every one the reader can
    /// still return, or [`f64::INFINITY`] when unknown.
    ///
    /// Holds whether or not the reader is positioned, never rises until the reader is reset or
    /// revalidated, and must not cost I/O.
    fn max_score(&self) -> f64 {
        f64::INFINITY
    }

    /// [`next_record`](Self::next_record), except that records whose
    /// [`current_record_max_score`](Self::current_record_max_score) is below
    /// `min_competitive_score` ([`can_drop`]) are passed over without being returned.
    ///
    /// Never passes over a record that could reach `min_competitive_score`, and never returns one
    /// that cannot. The default decodes each record and drops it from its own bound; a reader
    /// that knows its storage blocks overrides it to pass over a whole block from the block's
    /// bound.
    fn next_record_with_threshold(
        &mut self,
        result: &mut RSIndexResult<'index>,
        min_competitive_score: MinCompetitiveScore,
    ) -> std::io::Result<bool> {
        while self.next_record(result)? {
            if !can_drop(self.current_record_max_score(), min_competitive_score) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// [`seek_record`](Self::seek_record), except that records at or above `doc_id` whose
    /// [`current_record_max_score`](Self::current_record_max_score) is below
    /// `min_competitive_score` ([`can_drop`]) are passed over without being returned, as
    /// [`next_record_with_threshold`](Self::next_record_with_threshold) passes them.
    ///
    /// The default seeks, then reads on with the threshold when the record it lands on cannot
    /// reach it. A reader that knows its storage blocks overrides it to pass over the block
    /// holding `doc_id` from the block's bound, without decoding it.
    fn seek_record_with_threshold(
        &mut self,
        doc_id: DocId,
        result: &mut RSIndexResult<'index>,
        min_competitive_score: MinCompetitiveScore,
    ) -> std::io::Result<bool> {
        if !self.seek_record(doc_id, result)? {
            return Ok(false);
        }
        if !can_drop(self.current_record_max_score(), min_competitive_score) {
            return Ok(true);
        }
        self.next_record_with_threshold(result, min_competitive_score)
    }
}

/// Type-level mapping from an Active reader to its Suspended counterpart.
///
/// Each reader type that contains [`ref_mode::Active`] somewhere in its type
/// parameters declares its matching `Suspended` shape via this trait. The
/// suspend/resume work in `rqe_iterators` uses it to express the `Suspended`
/// associated type of an iterator generically, e.g.
/// `InvIndIterator<Active<'a>, R, E>` has
/// `Suspended = InvIndIterator<Suspended, R::Suspended, E>` for any
/// `R: SuspendableReader`.
///
/// The whole-allocation reinterpretation between the two layouts happens at the
/// iterator level (the inverted-index iterator's `suspend`/`resume` in the
/// `rqe_iterators` crate); this trait is the type-level half of that mechanism.
///
/// # Safety
///
/// Implementers must guarantee that `Self` and [`Self::Suspended`] are
/// **layout-compatible**: identical size and alignment, with every field at the
/// same offset, so a `Box<Self>` may be reinterpreted as a `Box<Self::Suspended>`
/// via a same-allocation pointer cast. The inverted-index iterator relies on this
/// to move between [`Active`](ref_mode::Active) and [`Suspended`](ref_mode::Suspended)
/// modes without reallocating (which would dangle external pointers into the
/// iterator interior). The idiomatic way to satisfy this is to make both types
/// the *same* `#[repr(C)]` generic differing only in the [`Ref`](ref_mode::Ref) mode, whose only
/// mode-dependent fields are `#[repr(transparent)]`-over-`NonNull`
/// [`SharedPtr`](ref_mode::SharedPtr)s — those have identical layout in every mode.
pub unsafe trait SuspendableReader {
    /// The matching reader type carrying [`ref_mode::Suspended`] instead of
    /// [`ref_mode::Active`].
    type Suspended;
}

/// Inverse of [`SuspendableReader`]: type-level mapping from a Suspended
/// reader to its Active counterpart at a given index lifetime.
///
/// Together with [`SuspendableReader`], implementers of this trait form a
/// bijection between Active and Suspended reader types — used by the
/// `RQESuspendedIterator` impl on the suspended side of inverted-index
/// iterators (in `rqe_iterators`) to express the [`Resumed`](Self::Resumed)
/// associated type generically.
///
/// The `'static` bound reflects that a suspended reader carries no live
/// references into the index.
///
/// # Safety
///
/// Implementers must guarantee that `Self` and [`Self::Resumed`] (for every
/// lifetime `'a`) are **layout-compatible** in the sense described on
/// [`SuspendableReader`] — this is the inverse direction of the same
/// same-allocation reinterpretation the iterator performs on resume.
pub unsafe trait ResumableReader: 'static {
    /// The matching active reader type, parameterised by the index
    /// lifetime under which the suspended reader is being resumed.
    type Resumed<'a>: IndexReader<'a> + SuspendableReader<Suspended = Self> + 'a;

    /// Refresh any reader-internal pointers that may have been invalidated
    /// while suspended, *without* leaving the [`Suspended`](ref_mode::Suspended)
    /// type-state.
    ///
    /// Returns whether the iterator's last-known position is still usable
    /// after the refresh, or whether garbage collection ran and the caller
    /// must rewind + re-seek after promoting back to [`Active`](ref_mode::Active).
    ///
    /// # Why this method exists on the suspended side
    ///
    /// The active form of a reader holds `SharedPtr<Active<'a>, [u8]>`
    /// fields whose `'a` validity guarantee may have been broken by a GC
    /// cycle that reallocated the underlying block buffer. Promoting
    /// Suspended → Active *before* refreshing those pointers is a
    /// validity hazard: any code path inside the refresh that materializes
    /// a `&'a [u8]` borrow from the stale field (even through
    /// [`SharedPtr::get`](ref_mode::SharedPtr::get)) is UB.
    ///
    /// Doing the refresh on the suspended form sidesteps this entirely:
    /// `SharedPtr<Suspended, _>` exposes no safe deref, so the refresh
    /// has to either write a fresh pointer directly or upgrade fields
    /// one at a time under a documented invariant. Only after every
    /// `Rf`-dependent field has been refreshed does the iterator perform
    /// the whole-box `Box<Suspended> → Box<Active<'a>>` cast.
    ///
    /// # Safety
    ///
    /// For the duration of the call the caller must guarantee that no concurrent
    /// writer or GC cycle mutates, relocates, or frees the pointed-to inverted
    /// index — i.e. access to it is effectively unique (or shared read-only with
    /// no aliasing writer). The implementation reads the index's GC marker and
    /// block buffers through the reader's stored raw index pointer; a concurrent
    /// mutation would be a data race. This trait does not depend on `index_spec`,
    /// so the obligation is expressed as `unsafe` rather than by threading a guard
    /// type. In practice the sole caller — `RQESuspendedIterator::resume` (in
    /// `rqe_iterators`) — satisfies it by holding the [`IndexSpec`](ffi::IndexSpec)
    /// read lock (witnessed by its `&IndexSpecReadGuard` parameter), which excludes
    /// writers and GC for the duration of the call.
    unsafe fn refresh_pointers(&mut self) -> RefreshOutcome;
}

/// Marker trait for readers producing numeric values.
pub trait NumericReader<'index>: IndexReader<'index> {}

/// Check whether a reader is linked to the same
/// [`InvertedIndex`](crate::opaque::InvertedIndex) as an externally-held
/// opaque pointer.
///
/// Extracted from [`TermReader`] so it can be implemented for both the
/// [`Active`](ref_mode::Active) and [`Suspended`](ref_mode::Suspended) reader
/// forms; leaves (`Term`, FFI enums) call it on their suspended form during
/// `RQESuspendedIterator::resume`, before [reseating](ReseatIndex) the reader.
pub trait PointsToOpaqueIndex {
    /// Check if this reader's underlying index points to the same one
    /// contained in the given opaque [`InvertedIndex`](crate::opaque::InvertedIndex).
    fn points_to_the_same_opaque_index(&self, opaque: &crate::opaque::InvertedIndex) -> bool;
}

/// A reader that can [reseat](RawIndexReaderCore::reseat_index) itself on a
/// freshly resolved pointer to the index it already reads, `I` being the form in
/// which that index's owner hands it out.
///
/// Implemented for both the [`Active`](ref_mode::Active) and
/// [`Suspended`](ref_mode::Suspended) reader forms, and forwarded by the filtering
/// wrappers, so a leaf can reseat whichever reader it holds before revalidating
/// or resuming it.
pub trait ReseatIndex<I: ?Sized> {
    /// Reseat this reader's index pointer on `index`.
    ///
    /// # Safety
    ///
    /// The requirements of [`RawIndexReaderCore::reseat_index`], applied to the
    /// [`InvertedIndex`](crate::InvertedIndex) that `index` holds.
    unsafe fn reseat(&mut self, index: std::ptr::NonNull<I>);
}

/// Trait for readers producing term values.
pub trait TermReader<'index>:
    IndexReader<'index> + PointsToOpaqueIndex + ReseatIndex<crate::opaque::InvertedIndex>
{
}

/// Filter to apply when reading from an index. Entries which don't match the filter will not be
/// returned by the reader.
#[cheadergen::config(prefix_with_name, rename = "IndexDecoderCtx")]
#[repr(u8)]
#[derive(Debug)]
pub enum ReadFilter<'numeric_filter> {
    /// No filter, all entries are accepted
    None,

    /// Accepts entries matching this field mask
    FieldMask(FieldMask),

    /// Accepts entries matching this numeric filter
    Numeric(&'numeric_filter NumericFilter),
}
