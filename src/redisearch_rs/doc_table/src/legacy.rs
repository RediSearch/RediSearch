/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The read-only, pre-2.0 document table format.

use std::{alloc::Layout, io};

use document_metadata::OwnedByteOffsets;
use rdb_io::RdbIO;
use rqe_core::DocId;
use sorting_vector::RSSortingVector;
use thiserror::Error;

use crate::RecordFlags;

/// First format with a saved ID for each record and a saved bucket limit.
const COMPACTED: i32 = 12;
/// First format with the saved token count of each document.
const DOC_LEN: i32 = 9;
/// First format with an unterminated key string.
const BINARY_KEYS: i32 = 10;
/// The format that persisted a payload even on a deleted record.
const DELETED_PAYLOAD: i32 = 13;

/// Failure while restoring the temporary table used during legacy index upgrade.
#[derive(Debug, Error)]
pub enum LegacyLoadError {
    /// A table with records must have at least one bucket.
    #[error("non-empty table has zero capacity")]
    ZeroCapacity,
    /// The saved dimensions cannot be represented as an allocation.
    #[error("allocation overflow")]
    AllocationOverflow,
    /// A header read failed.
    #[error("IO error while loading table header")]
    HeaderIo(#[source] io::Error),
    /// A record read failed, including an empty buffer where a terminator is required.
    #[error("IO error while loading document {index}")]
    RecordIo {
        /// One-based position of the record in the RDB.
        index: u64,
        /// Failed read.
        #[source]
        source: io::Error,
    },
    /// The record's saved byte offsets are missing or truncated.
    #[error("truncated byte offsets for doc id {0}")]
    TruncatedOffsets(DocId),
}

/// Dimensions of the table saved in the RDB or derived from the runtime limit.
pub(crate) struct Header {
    /// The document count includes the unused ID zero.
    pub(crate) count: u64,
    /// Highest ID assigned to a document, including removed documents.
    pub(crate) max_id: DocId,
    /// Bucket limit before IDs start sharing buckets.
    pub(crate) max_size: usize,
}

impl Header {
    /// Reads and validates the dimensions before allocating buckets.
    pub(crate) fn read(
        io: &mut impl RdbIO,
        encoding: i32,
        max_configured: usize,
    ) -> Result<Self, LegacyLoadError> {
        let count = io.read_u64().map_err(LegacyLoadError::HeaderIo)?;
        let max_id = io.read_u64().map_err(LegacyLoadError::HeaderIo)?;
        let max_size = if encoding >= COMPACTED {
            io.read_u64().map_err(LegacyLoadError::HeaderIo)?
        } else {
            max_id.min(max_configured as u64)
        };
        let max_size =
            usize::try_from(max_size).map_err(|_| LegacyLoadError::AllocationOverflow)?;
        if count > 1 && max_size == 0 {
            return Err(LegacyLoadError::ZeroCapacity);
        }
        // A later put needs a next ID and a bucket array that fits in memory.
        if max_id == DocId::MAX || Layout::array::<usize>(max_size).is_err() {
            return Err(LegacyLoadError::AllocationOverflow);
        }
        Ok(Self {
            count,
            max_id,
            max_size,
        })
    }
}

/// Fully decoded metadata. No allocator-specific metadata exists until this can be installed.
pub(crate) struct Record {
    /// The record's internal ID.
    pub(crate) id: DocId,
    /// Binary key with any saved terminator removed.
    pub(crate) key: Vec<u8>,
    /// Document metadata flags saved alongside the record.
    pub(crate) flags: RecordFlags,
    /// Largest frequency of a term in the document.
    pub(crate) max_term_frequency: u32,
    /// Number of tokens in the document.
    pub(crate) doc_len: u32,
    /// Document's user-assigned score.
    pub(crate) score: f32,
    /// User payload excluding the saved terminator.
    pub(crate) payload: Option<Vec<u8>>,
    /// Decoded values for sort keys.
    pub(crate) sorting_vector: RSSortingVector,
    /// Decoded offsets for highlighting.
    pub(crate) byte_offsets: Option<OwnedByteOffsets>,
}

impl Record {
    /// Consumes the entire record, including the fields of a record marked deleted.
    pub(crate) fn read(
        io: &mut impl RdbIO,
        encoding: i32,
        index: u64,
    ) -> Result<Self, LegacyLoadError> {
        let io_error = |source| LegacyLoadError::RecordIo { index, source };
        let mut key = io.read_buffer().map_err(io_error)?;
        if encoding < BINARY_KEYS {
            strip_saved_terminator(&mut key).map_err(io_error)?;
        }
        let id = if encoding < COMPACTED {
            index
        } else {
            io.read_u64().map_err(io_error)?
        };
        let flags = RecordFlags::from_bits_retain(io.read_u64().map_err(io_error)? as u8)
            | RecordFlags::PAYLOAD_SLOT;
        let max_term_frequency = if encoding > 1 {
            io.read_u64().map_err(io_error)? as u32
        } else {
            1
        };
        let doc_len = if encoding >= DOC_LEN {
            io.read_u64().map_err(io_error)? as u32
        } else {
            max_term_frequency
        };
        let score = io.read_f32().map_err(io_error)?;
        let payload = if !flags.contains(RecordFlags::HAS_PAYLOAD) {
            None
        } else if flags.contains(RecordFlags::DELETED) {
            if encoding == DELETED_PAYLOAD {
                io.read_buffer().map_err(io_error)?;
            }
            None
        } else {
            let mut payload = io.read_buffer().map_err(io_error)?;
            strip_saved_terminator(&mut payload).map_err(io_error)?;
            Some(payload)
        };
        let sorting_vector = if flags.contains(RecordFlags::HAS_SORT_VECTOR) {
            RSSortingVector::load_legacy_rdb(io).map_err(io_error)?
        } else {
            RSSortingVector::empty()
        };
        let byte_offsets = if flags.contains(RecordFlags::HAS_OFFSETS) {
            let buffer = io
                .read_buffer()
                .map_err(|_| LegacyLoadError::TruncatedOffsets(id))?;
            Some(OwnedByteOffsets::load(&buffer).ok_or(LegacyLoadError::TruncatedOffsets(id))?)
        } else {
            None
        };
        Ok(Self {
            id,
            key,
            flags,
            max_term_frequency,
            doc_len,
            score,
            payload,
            sorting_vector,
            byte_offsets,
        })
    }
}

/// Drops the trailing byte from a string saved with its terminator.
fn strip_saved_terminator(buffer: &mut Vec<u8>) -> io::Result<()> {
    buffer
        .pop()
        .map(|_| ())
        .ok_or(io::ErrorKind::UnexpectedEof.into())
}
