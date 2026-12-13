/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Per-field token positions mapped to delta-encoded byte offsets for highlighting.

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

use std::io::Read;
use thin_vec::MediumThinVec;
use varint::VectorWriter;

/// A field's inclusive token range, with one stored byte offset per position.
struct Field {
    /// The field's identifier in the index schema.
    id: u16,
    /// The first token position in the document.
    first: u32,
    /// The number of token positions in the field.
    count: u32,
}

/// Collects field ranges before attaching the document's encoded offsets.
#[derive(Default)]
pub struct ByteOffsetsBuilder {
    /// Field ranges in encoding order.
    fields: MediumThinVec<Field>,
}

impl ByteOffsetsBuilder {
    /// Append a field starting at token position `first` with `count` stored offsets.
    pub fn add_field(&mut self, id: u16, first: u32, count: u32) {
        self.fields.push(Field { id, first, count });
    }

    /// Finish the map, taking the encoded bytes from the [`VectorWriter`] without copying.
    pub fn finish(mut self, mut writer: VectorWriter) -> ByteOffsets {
        self.fields.shrink_to_fit();
        ByteOffsets {
            fields: self.fields,
            bytes: std::mem::take(writer.bytes_mut()),
        }
    }
}

/// The byte offsets used to highlight a document.
pub struct ByteOffsets {
    /// Field ranges in encoding order, with length and capacity stored in their allocation.
    fields: MediumThinVec<Field>,
    /// A single delta-encoded stream. The delta base carries across field boundaries.
    bytes: Vec<u8>,
}

/// A failure to load a legacy byte-offset record.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// The record ended before its declared fields or byte data.
    #[error("truncated byte offsets")]
    Truncated,
}

use LoadError::Truncated;

impl ByteOffsets {
    /// Load a legacy record, ignoring trailing bytes.
    ///
    /// The format is a byte field count, records of a byte identifier and two big-endian
    /// token positions, then a big-endian byte length and the encoded data.
    ///
    /// # Errors
    /// Returns [`LoadError::Truncated`] if the record ends before its declared fields or data.
    #[inline]
    pub fn load(input: &[u8]) -> Result<Self, LoadError> {
        const FIELD_RECORD_LEN: usize = 1 + 2 * size_of::<u32>();
        let (&count, rest) = input.split_first().ok_or(Truncated)?;
        let (fields, rest) = rest
            .split_at_checked(usize::from(count) * FIELD_RECORD_LEN)
            .ok_or(Truncated)?;
        let (len, rest) = rest.split_first_chunk::<4>().ok_or(Truncated)?;
        let bytes = rest
            .get(..u32::from_be_bytes(*len) as usize)
            .ok_or(Truncated)?;
        let mut decoded = MediumThinVec::with_capacity(usize::from(count));
        for &[id, a, b, c, d, e, f, g, h] in fields.as_chunks::<FIELD_RECORD_LEN>().0 {
            let first = u32::from_be_bytes([a, b, c, d]);
            let last = u32::from_be_bytes([e, f, g, h]);
            decoded.push(Field {
                id: u16::from(id),
                first,
                count: last.wrapping_sub(first).wrapping_add(1),
            });
        }
        Ok(Self {
            fields: decoded,
            bytes: bytes.to_vec(),
        })
    }

    /// Select the first field with `id`, skipping offsets stored by earlier fields.
    /// Returns [`None`] if no field has that identifier.
    pub fn iter(&self, id: u16) -> Option<OffsetIterator<'_>> {
        let mut skip = 0u32;
        let field = self.fields.iter().find(|field| {
            if field.id == id {
                true
            } else {
                skip = skip.wrapping_add(field.count);
                false
            }
        })?;
        let mut bytes = self.bytes.as_slice();
        let mut last = 0u32;
        for _ in 0..skip {
            let Some(value) = read_offset(&mut bytes, last) else {
                break;
            };
            last = value;
        }
        Some(OffsetIterator {
            bytes,
            last,
            position: field.first.wrapping_sub(1),
            end: field.first.wrapping_add(field.count).wrapping_sub(1),
        })
    }
}

/// Decode at most the five bytes needed by a u32, using a wider accumulator so malformed
/// input cannot overflow the varint decoder. Exhaust the stream on malformed input.
fn read_offset(bytes: &mut &[u8], last: u32) -> Option<u32> {
    let Ok(delta) = varint::read::<u64, _>(&mut bytes.take(5)) else {
        *bytes = &[];
        return None;
    };
    Some(last.wrapping_add(delta as u32))
}

/// A borrowed field cursor that yields absolute byte offsets in the document.
/// Exhaustion preserves the position of the first EOF.
pub struct OffsetIterator<'offsets> {
    /// Unread bytes in the document stream, which may extend beyond the selected field.
    bytes: &'offsets [u8],
    /// The base byte offset for decoding the next delta, or zero at the start of the stream.
    last: u32,
    /// The current token position, as returned by [`Self::position`].
    position: u32,
    /// The inclusive last token position of the selected field.
    end: u32,
}

impl OffsetIterator<'_> {
    /// Current token position. Before the first offset, this precedes the field's start.
    /// On EOF it advances once if bytes remain, otherwise it stays unchanged.
    pub const fn position(&self) -> u32 {
        self.position
    }
}

impl Iterator for OffsetIterator<'_> {
    type Item = u32;

    fn next(&mut self) -> Option<Self::Item> {
        if self.bytes.is_empty() {
            return None;
        }
        self.position = self.position.wrapping_add(1);
        if self.position > self.end {
            self.bytes = &[];
            return None;
        }
        self.last = read_offset(&mut self.bytes, self.last)?;
        Some(self.last)
    }
}

impl std::iter::FusedIterator for OffsetIterator<'_> {}
