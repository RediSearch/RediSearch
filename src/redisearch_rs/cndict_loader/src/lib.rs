/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Decode the embedded Chinese dictionary without retaining its expanded storage.

#![warn(
    clippy::unwrap_used,
    clippy::dbg_macro,
    clippy::todo,
    clippy::unimplemented,
    clippy::print_stdout,
    clippy::panic,
    clippy::unnecessary_safety_comment,
    clippy::ptr_as_ptr,
    clippy::borrow_as_ptr,
    clippy::ref_as_ptr,
    clippy::indexing_slicing
)]

use std::ffi::CStr;

const HAS_SYNONYMS: u8 = 0x20;
const HAS_FREQUENCY: u8 = 0x40;
const LEXICON_MASK: u8 = 0x1f;

/// A dictionary record borrowing the expanded bytes during a [`load`] callback.
#[derive(Debug)]
pub struct Record<'expanded> {
    /// Low five bits of the record header, identifying the Friso lexicon.
    pub lexicon: u8,
    /// The term, without any UTF-8 requirement.
    pub term: &'expanded CStr,
    /// Ordered synonyms; empty when absent or when the encoded count is zero.
    pub synonyms: Vec<&'expanded CStr>,
    /// Term frequency; zero when absent.
    pub frequency: u32,
}

/// Failure to decode an embedded dictionary.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum LoadError {
    /// A version header or record ends before a required field.
    #[error("truncated Chinese dictionary")]
    Truncated,
    /// The dictionary uses an unsupported format version.
    #[error("unsupported Chinese dictionary version {0}")]
    Version(u32),
    /// The zlib stream is invalid or exceeds the expanded-size bound.
    #[error("failed to decompress the Chinese dictionary")]
    Decompression,
}

/// Decode a version-zero dictionary and deliver its records in encoded order.
///
/// `input` contains a big-endian version followed by a zlib stream. Expansion
/// is bounded by `maximum_expanded_length`. Records borrow temporary storage;
/// callbacks must copy any bytes they retain. A later error does not undo
/// callbacks already made.
///
/// # Errors
/// Returns [`LoadError`] for unsupported versions, invalid compressed data or
/// incomplete records.
pub fn load(
    mut input: &[u8],
    maximum_expanded_length: usize,
    mut add: impl FnMut(Record<'_>),
) -> Result<(), LoadError> {
    let version = u32::from_be_bytes(read(&mut input)?);
    if version != 0 {
        return Err(LoadError::Version(version));
    }
    let expanded =
        miniz_oxide::inflate::decompress_to_vec_zlib_with_limit(input, maximum_expanded_length)
            .map_err(|_| LoadError::Decompression)?;
    let mut remaining = expanded.as_slice();
    while !remaining.is_empty() {
        let [flags] = read(&mut remaining)?;
        let term = read_string(&mut remaining)?;
        let count = if flags & HAS_SYNONYMS != 0 {
            u16::from_be_bytes(read(&mut remaining)?)
        } else {
            0
        };
        let synonyms = (0..count)
            .map(|_| read_string(&mut remaining))
            .collect::<Result<_, _>>()?;
        let frequency = if flags & HAS_FREQUENCY != 0 {
            u32::from_be_bytes(read(&mut remaining)?)
        } else {
            0
        };
        add(Record {
            lexicon: flags & LEXICON_MASK,
            term,
            synonyms,
            frequency,
        });
    }
    Ok(())
}

/// Consume a fixed-width field, including unaligned integer encodings.
fn read<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], LoadError> {
    let (bytes, rest) = input.split_first_chunk::<N>().ok_or(LoadError::Truncated)?;
    *input = rest;
    Ok(*bytes)
}

/// Consume one complete string, leaving its terminator inside the borrowed view.
fn read_string<'expanded>(input: &mut &'expanded [u8]) -> Result<&'expanded CStr, LoadError> {
    let term = CStr::from_bytes_until_nul(input).map_err(|_| LoadError::Truncated)?;
    *input = input.split_at(term.to_bytes_with_nul().len()).1;
    Ok(term)
}
