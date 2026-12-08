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
use varint::VectorWriter;

/// A field's inclusive range of token positions, one stored byte offset per position.
/// An empty field ends immediately before its first position, with wrapping arithmetic.
pub struct Field {
    id: u16,
    first: u32,
    last: u32,
}

impl Field {
    /// The first token position, including for an empty field.
    pub const fn first_position(&self) -> u32 {
        self.first
    }

    /// The last token position, or the position preceding an empty field.
    pub const fn last_position(&self) -> u32 {
        self.last
    }

    /// Finish the field after its tokens have been written.
    pub const fn set_last_position(&mut self, position: u32) {
        self.last = position;
    }
}

/// A document's fields and their concatenated encoded byte offsets.
#[derive(Default)]
pub struct ByteOffsets {
    fields: Vec<Field>,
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
    /// Create an empty document offset map.
    pub const fn new() -> Self {
        Self {
            fields: Vec::new(),
            bytes: Vec::new(),
        }
    }

    /// Reserve space for at least `count` fields in total.
    pub fn reserve_fields(&mut self, count: usize) {
        self.fields.reserve(count.saturating_sub(self.fields.len()));
    }

    /// Append an empty field.
    /// Finish it with [`Field::set_last_position`] after writing its offsets.
    pub fn add_field(&mut self, id: u16, first: u32) -> &mut Field {
        self.fields.push(Field {
            id,
            first,
            last: first.wrapping_sub(1),
        });
        self.fields.last_mut().expect("a field was just appended")
    }

    /// Transfer the [`Writer`]'s bytes, preserving its count and delta accumulator.
    pub fn take_writer(&mut self, writer: &mut Writer) {
        self.bytes = std::mem::take(writer.0.bytes_mut());
    }

    /// Load a legacy record, ignoring trailing bytes.
    ///
    /// The format is a byte field count, records of a byte identifier and two big-endian
    /// token positions, then a big-endian byte length and the encoded data.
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
        Ok(Self {
            fields: fields
                .as_chunks::<FIELD_RECORD_LEN>()
                .0
                .iter()
                .map(|&[id, a, b, c, d, e, f, g, h]| Field {
                    id: u16::from(id),
                    first: u32::from_be_bytes([a, b, c, d]),
                    last: u32::from_be_bytes([e, f, g, h]),
                })
                .collect(),
            bytes: bytes.to_vec(),
        })
    }

    /// Select the first field with `id`, skipping offsets stored by earlier fields.
    pub fn iter(&self, id: u16) -> Option<OffsetIterator<'_>> {
        let mut skip = 0u32;
        let field = self.fields.iter().find(|field| {
            if field.id == id {
                true
            } else {
                skip = skip.wrapping_add(field.last.wrapping_sub(field.first).wrapping_add(1));
                false
            }
        })?;
        let mut bytes = self.bytes.as_slice();
        let mut last = 0u32;
        for _ in 0..skip {
            let Some(value) = read_offset(&mut bytes, last) else {
                bytes = &[];
                break;
            };
            last = value;
        }
        Some(OffsetIterator {
            bytes,
            last,
            position: field.first.wrapping_sub(1),
            end: field.last,
        })
    }
}

/// Decode at most the five bytes needed by a u32, using a wider accumulator so malformed
/// input cannot overflow the varint decoder before its length bound takes effect.
fn read_offset(bytes: &mut &[u8], last: u32) -> Option<u32> {
    let delta = varint::read::<u64, _>(&mut bytes.take(5)).ok()?;
    Some(last.wrapping_add(delta as u32))
}

/// A borrowed field cursor. Exhaustion preserves the position of the first EOF.
pub struct OffsetIterator<'offsets> {
    bytes: &'offsets [u8],
    last: u32,
    position: u32,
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
        match read_offset(&mut self.bytes, self.last) {
            Some(value) => {
                self.last = value;
                Some(value)
            }
            None => {
                self.bytes = &[];
                None
            }
        }
    }
}

impl std::iter::FusedIterator for OffsetIterator<'_> {}

/// Delta-encodes byte offsets across all fields of a document.
pub struct Writer(VectorWriter);

impl Writer {
    /// Create a writer with room for a small initial offset stream.
    pub fn new() -> Self {
        Self(VectorWriter::new(16))
    }

    /// Append an offset, wrapping the delta when a new field restarts at a smaller offset.
    pub fn write(&mut self, value: u32) {
        self.0.write(value).expect("writing to a Vec cannot fail");
    }

    /// Number of offsets written, modulo the token-position width.
    pub const fn count(&self) -> u32 {
        self.0.count() as u32
    }
}

impl Default for Writer {
    fn default() -> Self {
        Self::new()
    }
}
