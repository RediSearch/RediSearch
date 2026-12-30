/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use enumflags2::{BitFlags, bitflags};
use index_result::RSIndexResult;
use rlookup::RLookupRow;
use rqe_core::DocId;
use std::ptr::NonNull;

pub use document_metadata::RowDmdState;
use document_metadata::{DocumentMetadata, OwnedDocumentMetadata, RowDocumentMetadata};

#[bitflags]
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq)]
pub enum SearchResultFlag {
    ExpiredDoc = 1 << 0,
    /// `_index_result` owns its `RSIndexResult` allocation (created via
    /// `IndexResult_DeepCopy` or equivalent). When set, `clear()` reconstitutes
    /// the `Box` and drops it. When unset, `_index_result` is a borrow into an
    /// iterator-owned slot and must not be freed here.
    OwnsIndexResult = 1 << 1,
}

pub type SearchResultFlags = enumflags2::BitFlags<SearchResultFlag>;

/// SearchResult - the object all the processing chain is working on.
/// It holds the [`RSIndexResult`] which is what the index scan brought - scores, vectors, flags, etc,
/// and a list of fields loaded by the chain
#[derive(Debug)]
#[repr(C)]
pub struct SearchResult<'index> {
    _doc_id: DocId,
    // not all results have score - TBD
    _score: f64,

    /// Raw pointer to the [`ffi::RSScoreExplain`].
    ///
    /// # Safety
    ///
    /// The pointer must be a [valid] pointer to a [`ffi::RSScoreExplain`] and must
    /// **stay** valid for the entire lifetime of the returned [`SearchResult`].
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    // TODO resolve ownership (this is heap-allocated but owned by this search result??)
    _score_explain: Option<NonNull<ffi::RSScoreExplain>>,

    /// The metadata of the row as one tagged word: none, ID-only, unowned or owned.
    /// Only an owned pointer holds a reference; see [`RowDocumentMetadata`].
    _document_metadata: RowDocumentMetadata,

    // index result should cover what you need for highlighting,
    // but we will add a method to duplicate index results to make
    // them thread safe
    _index_result: Option<&'index RSIndexResult<'index>>,

    // Row data. Use RLookup_* functions to access
    _row_data: RLookupRow<'index>,

    _flags: SearchResultFlags,
}

impl Drop for SearchResult<'_> {
    fn drop(&mut self) {
        self.clear_before_row();
        self._row_data.reset_dyn_values();
        self._row_data.set_sorting_vector(None);

        // Keep the row-before-DMD destruction order of the old C implementation.
        self._document_metadata.clear();
    }
}

impl Default for SearchResult<'_> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'index> SearchResult<'index> {
    pub const fn new() -> Self {
        Self {
            _doc_id: 0,
            _score: 0.0,
            _score_explain: None,
            _document_metadata: RowDocumentMetadata::none(),
            _index_result: None,
            _row_data: RLookupRow::new(),
            _flags: SearchResultFlags::from_bits_truncate_c(0, BitFlags::CONST_TOKEN),
        }
    }

    fn clear_index_result(&mut self) {
        // If we own the index_result, reclaim and drop the Box.
        if self._flags.contains(SearchResultFlag::OwnsIndexResult)
            && let Some(ir) = self._index_result.take()
        {
            // SAFETY: `OwnsIndexResult` is set iff `_index_result` was populated from a `Box<RSIndexResult>`.
            // Reconstituting and dropping the box reverses that allocation.
            // The reference is unaliased because the SearchResult is the unique holder while the flag is set.
            drop(unsafe { Box::from_raw(std::ptr::from_ref(ir).cast_mut()) });
        }
        self._index_result = None;
        self._flags.remove(SearchResultFlag::OwnsIndexResult);
    }

    fn clear_before_row(&mut self) {
        self._score = 0.0;

        if let Some(score_explain) = self._score_explain.take() {
            // Safety: the caller of `SearchResult::set_score_explain` promised the pointer is a valid pointer to a `RSScoreExplain`
            unsafe {
                ffi::SEDestroy(score_explain.as_ptr());
            }
        }

        self.clear_index_result();
        self._flags = SearchResultFlags::empty();
    }

    /// Clears the search result, removing all values from the [`RLookupRow`][ffi::RLookupRow].
    /// This has no effect on the allocated capacity of the lookup row.
    #[inline]
    pub fn clear(&mut self) {
        self.clear_before_row();
        self._row_data.wipe();

        // explicitly drop the DMD here to make clear we maintain the
        // same "drop order" as the old C implementation had.
        self._document_metadata.clear();
    }

    /// Sets the document ID of this search result.
    pub const fn doc_id(&self) -> DocId {
        self._doc_id
    }

    /// Sets the document ID of this search result.
    pub const fn set_doc_id(&mut self, doc_id: DocId) {
        self._doc_id = doc_id;
    }

    /// Returns the score of this search result.
    pub const fn score(&self) -> f64 {
        self._score
    }

    /// Sets the score of this search result.
    pub const fn set_score(&mut self, score: f64) {
        self._score = score;
    }

    /// Returns an immutable reference to the [`ffi::RSScoreExplain`] associated with this search result.
    pub fn score_explain(&self) -> Option<&ffi::RSScoreExplain> {
        self._score_explain.map(|s| {
            // Safety: we expect the RSScoreExplain pointer to be valid (see SearchResult::set_score_explain)
            unsafe { s.as_ref() }
        })
    }

    /// Returns an immutable reference to the [`ffi::RSScoreExplain`] associated with this search result.
    pub fn score_explain_mut(&mut self) -> Option<&mut ffi::RSScoreExplain> {
        self._score_explain.map(|mut s| {
            // Safety: we expect the RSScoreExplain pointer to be valid (see SearchResult::set_score_explain)
            unsafe { s.as_mut() }
        })
    }

    /// Sets the [`ffi::RSScoreExplain`] associated with this search result.
    ///
    /// # Safety
    ///
    /// 1. `index_result` must be a [valid] pointer to a [`ffi::RSScoreExplain`] if non-null.
    /// 2. `index_result` must be [valid] for the entire lifetime of `self`.
    ///
    /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
    pub const unsafe fn set_score_explain(
        &mut self,
        score_explain: Option<NonNull<ffi::RSScoreExplain>>,
    ) {
        self._score_explain = score_explain;
    }

    /// Returns the state of the metadata of this search result.
    ///
    /// # Safety
    ///
    /// 1. If the metadata is unowned, the spec lock that produced this row must still be held for
    ///    as long as the returned value is used. An unowned or ID-only row never crosses a
    ///    release of that lock: it is admitted or cleared first.
    pub unsafe fn document_metadata_state(&self) -> RowDmdState<'_> {
        // SAFETY: ensured by caller (1.)
        unsafe { self._document_metadata.state() }
    }

    /// Returns an immutable reference to the [`DocumentMetadata`] associated with this search
    /// result, whether the row owns it or borrows it. `None` for a row with no metadata and for an
    /// ID-only row.
    ///
    /// # Safety
    ///
    /// 1. If the metadata is unowned, the spec lock that produced this row must still be held for
    ///    as long as the returned reference is used. An unowned or ID-only row never crosses a
    ///    release of that lock: it is admitted or cleared first.
    /// 2. Reading the key of the returned metadata needs the spec lock or the GIL, owned or not.
    pub unsafe fn document_metadata(&self) -> Option<&DocumentMetadata> {
        // SAFETY: ensured by caller (1.)
        match unsafe { self._document_metadata.state() } {
            RowDmdState::Owned(dmd) | RowDmdState::Unowned(dmd) => Some(dmd),
            RowDmdState::None | RowDmdState::IdOnly => None,
        }
    }

    /// Sets the [`DocumentMetadata`] associated with this search result, which the row owns one
    /// reference to.
    pub fn set_document_metadata(&mut self, document_metadata: Option<OwnedDocumentMetadata>) {
        self._document_metadata.set_owned(document_metadata);
    }

    /// Takes a reference to unowned metadata so the row owns it and may outlive the spec lock; a
    /// no-op for a row that owns its metadata or has none.
    ///
    /// # Safety
    ///
    /// 1. If the metadata is unowned, the spec lock that produced this row must still be held. An
    ///    unowned or ID-only row never crosses a release of that lock without being admitted or
    ///    cleared first.
    pub unsafe fn admit_document_metadata(&mut self) {
        // SAFETY: ensured by caller (1.)
        unsafe { self._document_metadata.admit() };
    }

    /// Returns an immutable reference to the [`ffi::RSIndexResult`] associated with this search result.
    pub const fn index_result(&self) -> Option<&RSIndexResult<'index>> {
        self._index_result
    }

    /// Sets the [`ffi::RSIndexResult`] associated with this search result.
    pub const fn set_index_result(&mut self, index_result: Option<&'index RSIndexResult<'index>>) {
        self._index_result = index_result;
    }

    /// Prepare the index result for buffering across an upstream iterator advance.
    ///
    /// Borrowed index results point into iterator-owned storage. A buffering result processor must
    /// either deep-copy that tree before the next iterator advance, or drop the borrow if downstream
    /// processors do not need matched-term/highlighter data.
    pub fn buffer_index_result(&mut self, skip_deep_copy: bool) {
        if skip_deep_copy {
            self.clear_index_result();
            return;
        }
        if self._flags.contains(SearchResultFlag::OwnsIndexResult) {
            return;
        }
        let Some(index_result) = self._index_result else {
            return;
        };

        let owned = Box::leak(Box::new(index_result.to_owned()));
        self._index_result = Some(owned);
        self._flags.insert(SearchResultFlag::OwnsIndexResult);
    }

    /// Returns an immutable reference to the [`RLookupRow`][ffi::RLookupRow] of this search result.
    pub const fn row_data(&self) -> &RLookupRow<'index> {
        &self._row_data
    }

    /// Returns a mutable reference to the [`RLookupRow`][ffi::RLookupRow] of this search result.
    pub const fn row_data_mut(&mut self) -> &mut RLookupRow<'index> {
        &mut self._row_data
    }

    /// Returns the [`SearchResultFlags`] of this search result.
    pub const fn flags(&self) -> SearchResultFlags {
        self._flags
    }

    /// Sets the [`SearchResultFlags`] of this search result.
    pub const fn set_flags(&mut self, flags: SearchResultFlags) {
        self._flags = flags;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffer_index_result_drops_borrow_when_copy_is_skipped() {
        let index_result = RSIndexResult::build_numeric(3.0).doc_id(7).build();
        let mut result = SearchResult::new();
        result.set_index_result(Some(&index_result));

        result.buffer_index_result(true);

        assert!(result.index_result().is_none());
        assert!(!result.flags().contains(SearchResultFlag::OwnsIndexResult));
    }

    #[test]
    fn buffer_index_result_owns_copy_when_downstream_needs_it() {
        let index_result = RSIndexResult::build_numeric(3.0).doc_id(7).build();
        let mut result = SearchResult::new();
        result.set_index_result(Some(&index_result));

        result.buffer_index_result(false);

        let buffered = result.index_result().expect("index result should be kept");
        assert!(!std::ptr::addr_eq(buffered, &index_result));
        assert_eq!(buffered.doc_id, index_result.doc_id);
        assert!(result.flags().contains(SearchResultFlag::OwnsIndexResult));
    }
}
