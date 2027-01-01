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
    /// An element's routing value holds a NUL byte, which separates the values of a disk key.
    #[error("element {element} has a routing value holding a NUL byte, which a disk key cannot")]
    NulInRoutingValue {
        /// The element's position in the document.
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

/// Why [`CompoundFieldIndex::restore_terminal`](crate::CompoundFieldIndex::restore_terminal) or
/// [`CompoundFieldIndex::restore_next_terminal_id`](crate::CompoundFieldIndex::restore_next_terminal_id)
/// rejected saved state. Saved state comes from an RDB or a RESTORE payload, so it is checked
/// rather than trusted.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RestoreError {
    /// The path does not have one value per routing level.
    #[error("a terminal path has {found} values, but the index has {expected} levels")]
    WrongDepth {
        /// The number of routing levels.
        expected: usize,
        /// The number of values in the path.
        found: usize,
    },
    /// Two terminals have the same path.
    #[error("two terminals have the same path")]
    DuplicatePath,
    /// A terminal's id is not above every id restored or assigned before. Saved terminals come
    /// in increasing order of id, so this also catches an id used twice.
    #[error("terminal id {id} is below {next_free}, the next free id")]
    IdNotIncreasing {
        /// The rejected id.
        id: u64,
        /// The lowest id still free.
        next_free: u64,
    },
    /// A terminal id is the largest `u64`, which ingest never gives out: it leaves no id after it.
    #[error("terminal id {id} is out of range")]
    IdOutOfRange {
        /// The rejected id.
        id: u64,
    },
    /// Saved tag counts name a path with no terminal.
    #[error("saved tag counts name a path with no terminal")]
    NoSuchTerminal,
    /// Saved tag counts name a terminal that keeps none: a numeric one, or one held in RAM.
    #[error("saved tag counts name a terminal that keeps no counts")]
    NotADiskTagTerminal,
    /// A terminal's tag counts were saved twice.
    #[error("a terminal's tag counts were saved twice")]
    CountsAlreadyRestored,
    /// The saved next id is below an id already in use, so it would be given out again.
    #[error("the next terminal id {next} is below {next_free}, the next free id")]
    NextIdBehind {
        /// The saved next id.
        next: u64,
        /// The lowest id still free.
        next_free: u64,
    },
}
