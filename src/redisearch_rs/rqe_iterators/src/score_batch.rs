/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! [`ScoreBatch`] — a doc-id-ordered run of scored documents, as a top-k
//! iterator reads it.

use rqe_core::DocId;

#[cfg(doc)]
use crate::RQEIterator;
use crate::RQEIteratorError;

/// A forward iterator over a single batch of `(doc_id, score)` pairs.
///
/// Doc IDs within a batch must be **strictly increasing**.
///
/// A batch that returns `Err` is spent: it may have consumed entries it did not
/// yield, so it must be dropped rather than read again.
pub trait ScoreBatch {
    /// Advance to the next `(doc_id, score)` pair.
    ///
    /// Returns `Ok(None)` when the batch is exhausted.
    fn next(&mut self) -> Result<Option<(DocId, f64)>, RQEIteratorError>;

    /// Skip forward to the first pair whose `doc_id >= target`.
    ///
    /// `target` must be past the last yielded doc id, as with
    /// [`RQEIterator::skip_to`]. Returns `Ok(None)` if no such pair exists in
    /// this batch.
    fn skip_to(&mut self, target: DocId) -> Result<Option<(DocId, f64)>, RQEIteratorError>;
}

impl<B: ScoreBatch + ?Sized> ScoreBatch for Box<B> {
    fn next(&mut self) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        (**self).next()
    }

    fn skip_to(&mut self, target: DocId) -> Result<Option<(DocId, f64)>, RQEIteratorError> {
        (**self).skip_to(target)
    }
}
