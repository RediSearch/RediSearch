/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`VecSimScoreBatch`] — a [`ScoreBatch`] over a single VecSim query reply.

use rqe_core::DocId;
use rqe_iterators::RQEIteratorError;
use top_k::ScoreBatch;
use vecsim::ReplyResults;

/// Adapts [`ReplyResults`] to the [`ScoreBatch`] interface.
///
/// The batch yields every reply entry, expired documents included; expiration
/// is checked at yield time by the wrapping iterator (see
/// [`VectorScoreSource::is_expired`](crate::VectorScoreSource)).
pub struct VecSimScoreBatch {
    results: ReplyResults,
    /// Doc id [`next`](ScoreBatch::next) skips, or 0. See [`with_cap`](Self::with_cap).
    skipped_doc_id: DocId,
    /// How many more entries [`next`](ScoreBatch::next) may yield.
    remaining: usize,
}

impl VecSimScoreBatch {
    pub(crate) fn new(results: ReplyResults) -> Self {
        Self {
            results,
            skipped_doc_id: 0,
            remaining: usize::MAX,
        }
    }

    /// A batch that skips `skipped_doc_id` and yields at most `cap` of the other entries, for a
    /// reply that was asked for one result more than needed in case it holds `skipped_doc_id`.
    pub(crate) fn with_cap(results: ReplyResults, skipped_doc_id: DocId, cap: usize) -> Self {
        Self {
            results,
            skipped_doc_id,
            remaining: cap,
        }
    }
}

impl ScoreBatch for VecSimScoreBatch {
    fn next(&mut self) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        loop {
            if self.remaining == 0 {
                return Ok(None);
            }
            let Some((doc_id, score)) = self.results.next() else {
                return Ok(None);
            };
            if self.skipped_doc_id != 0 && doc_id == self.skipped_doc_id {
                continue;
            }
            self.remaining -= 1;
            return Ok(Some((doc_id, score)));
        }
    }

    fn skip_to(&mut self, target: DocId) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        Ok(self.results.skip_to(target))
    }
}
