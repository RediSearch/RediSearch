/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Caller-owned output for [`BatchReader::read_batch`].

use rqe_core::DocId;

use crate::{RQEIterator, RQEIteratorError};

/// A source of bounded reads in the representation selected by the caller.
pub trait BatchReader<Output> {
    /// Replace `output` with the next prefix of matches, up to its capacity.
    ///
    /// Consume the prefix even on [`BatchEnd::Eof`] or [`BatchEnd::Failed`].
    /// A short read alone says nothing about completion.
    fn read_batch(&mut self, output: &mut Output) -> BatchEnd;
}

impl<'index, I: RQEIterator<'index> + ?Sized> BatchReader<MatchBatch<'_>> for I {
    #[inline]
    fn read_batch(&mut self, output: &mut MatchBatch<'_>) -> BatchEnd {
        self.read_ids(output)
    }
}

/// Why a [bounded read](BatchReader::read_batch) ended.
#[derive(Debug)]
#[must_use = "even a nonempty batch can end in an error"]
pub enum BatchEnd {
    /// The read produced at least one match. The next read may find no matches.
    More,
    /// The iterator ran past its last result.
    Eof,
    /// The iterator stopped or failed after producing the prefix.
    Failed(RQEIteratorError),
}

/// Reusable document ID storage for [`BatchReader::read_batch`].
pub struct MatchBatch<'a> {
    /// Space for at least one match, borrowed from the caller.
    slots: &'a mut [DocId],
    /// Number of slots written by the most recent read.
    len: usize,
}

impl<'a> MatchBatch<'a> {
    /// Start with an empty prefix. Returns [`None`] for empty storage.
    pub const fn new(slots: &'a mut [DocId]) -> Option<Self> {
        if slots.is_empty() {
            return None;
        }
        Some(Self { slots, len: 0 })
    }

    /// Maximum number of matches per read.
    pub const fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// Only the IDs produced by the most recent read.
    pub fn ids(&self) -> &[DocId] {
        &self.slots[..self.len]
    }

    /// Replace the prefix with as many IDs from `source` as fit.
    pub fn copy_prefix(&mut self, source: &[DocId]) {
        self.len = self.capacity().min(source.len());
        self.slots[..self.len].copy_from_slice(&source[..self.len]);
    }

    /// Replace the prefix one ID at a time, stopping at capacity, EOF or the first error.
    pub(crate) fn fill_with(
        &mut self,
        mut next: impl FnMut() -> Result<Option<DocId>, RQEIteratorError>,
    ) -> BatchEnd {
        self.len = 0;
        for slot in &mut *self.slots {
            match next() {
                Ok(Some(id)) => *slot = id,
                Ok(None) => return BatchEnd::Eof,
                Err(error) => return BatchEnd::Failed(error),
            }
            self.len += 1;
        }
        BatchEnd::More
    }
}
