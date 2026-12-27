/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use rqe_core::DocId;

/// Why [`CompoundFieldIndex::index_document`](crate::CompoundFieldIndex::index_document) rejected a document.
/// A rejected document leaves the index unchanged.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IndexError {
    /// An element's terminal value is numeric for a TAG terminal, or the reverse.
    #[error("element {element} has a value of the wrong type for this index")]
    ValueMismatch {
        /// The position of the element in the document.
        element: usize,
    },
    /// An element's numeric terminal value is NaN.
    #[error("element {element} has a NaN value")]
    NotANumber {
        /// The position of the element in the document.
        element: usize,
    },
    /// The document's id is not greater than the id of a document indexed before it.
    #[error("document id {doc_id} does not follow the last indexed id {last}")]
    DocIdNotIncreasing {
        /// The rejected document's id.
        doc_id: DocId,
        /// The id of the last document indexed.
        last: DocId,
    },
}
