/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Records keyed by a composite tuple: a document ID, one ordinal per tag level, and a
//! number.
//!
//! A record is a [numeric record](super::numeric) followed by the key's level ordinals as
//! unsigned LEB128 varints:
//!
//! ```text
//! ┌────────┬─────────────┬─────────────┬──────────────────────┬───────────────────┐
//! │ Header │ Delta       │ Value       │ (o1 << 2) | (n - 1)  │ o2 … on           │
//! │ 1 byte │ (0-7 bytes) │ (0-8 bytes) │ varint, 1-5 bytes    │ varints, 1-5 each │
//! └────────┴─────────────┴─────────────┴──────────────────────┴───────────────────┘
//! ```
//!
//! The first three sections are byte for byte what [`Numeric`]
//! writes for the same delta and value, so the value keeps the compact numeric
//! representation, and a compression decision made by
//! [`NumericEncoder::prepare`] carries over. `n` is the number of levels the key uses:
//! ordinals start at `1`, unused trailing levels hold `0` and are not written, and `n - 1`
//! rides in the low two bits of the first ordinal's varint, so a one-level key with a small
//! ordinal costs one byte.
//!
//! # Where decoded ordinals go
//!
//! A decoded record is a numeric [`RSIndexResult`] holding the value. The ordinals travel
//! in the result's [`field_mask`](RSIndexResult::field_mask), one per 32 bits, which a
//! numeric result otherwise leaves at [`RS_FIELDMASK_ALL`]. They are what the garbage
//! collector re-encodes surviving records from, and what the range tree reads keys back
//! from when it splits a leaf. A reader that hands results to a query must restore the
//! mask before the result leaves it; [`FilterTupleReader`](crate::reader::FilterTupleReader)
//! does. Nothing else in the result's layout changes.

use std::io::{Cursor, Read, Seek, Write};

use rqe_core::{DocId, FieldMask, RS_FIELDMASK_ALL};

use super::numeric::{Numeric, NumericDelta, NumericEncoder, PreparedValue};
use crate::{Decoder, Encoder, NumericDecoder};
use index_result::RSIndexResult;

// Four 32-bit ordinals travel in the field mask, which is 128 bits wide on the 64-bit
// targets the module is built for.
const _: () = assert!(
    FieldMask::BITS as usize >= 32 * TupleKey::LEVELS,
    "tuple keys need a 128-bit field mask to carry their ordinals"
);

/// The key of a tuple record: one ordinal per tag level, compared level by level, then a
/// number, like a multi-column index key.
///
/// A key uses its first one to [`TupleKey::LEVELS`] levels; ordinals of used levels are at
/// least `1`, and the levels after them hold `0`. Fixing the leading levels therefore selects
/// one contiguous key range. Values are never NaN, which keeps the derived order total.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
pub struct TupleKey {
    /// The level ordinals, first level first.
    pub levels: [u32; TupleKey::LEVELS],
    /// The number the record holds, in stored form.
    pub value: f64,
}

impl TupleKey {
    /// The most levels a key has: three routing levels and a TAG terminal.
    pub const LEVELS: usize = 4;

    /// The key no other key sorts below.
    pub const MIN: Self = Self {
        levels: [0; Self::LEVELS],
        value: f64::NEG_INFINITY,
    };

    /// The key no other key sorts above.
    pub const MAX: Self = Self {
        levels: [u32::MAX; Self::LEVELS],
        value: f64::INFINITY,
    };

    /// A total order agreeing with the derived one wherever that is defined.
    pub fn cmp_total(&self, other: &Self) -> std::cmp::Ordering {
        self.levels
            .cmp(&other.levels)
            .then_with(|| self.value.total_cmp(&other.value))
    }

    /// The smallest key above `self`.
    ///
    /// The value moves up one ULP ([`f64::next_up`]). Only a value of `+inf`, which has no
    /// next value, carries into the levels: the last used level's ordinal is incremented and
    /// the value restarts at `-inf`, carrying further left past an ordinal of [`u32::MAX`].
    /// The largest key is its own successor. Every key of one tree uses the same levels, so
    /// no key of the tree falls between `self` and the carried key.
    pub fn next_up(self) -> Self {
        if self.value != f64::INFINITY {
            return Self {
                levels: self.levels,
                value: self.value.next_up(),
            };
        }
        let mut levels = self.levels;
        let used = self.used_levels();
        for level in levels[..used].iter_mut().rev() {
            if *level < u32::MAX {
                *level += 1;
                return Self {
                    levels,
                    value: f64::NEG_INFINITY,
                };
            }
            *level = 0;
        }
        Self::MAX
    }

    /// The number of levels the key uses: one past the last nonzero ordinal, at least one.
    pub fn used_levels(&self) -> usize {
        self.levels
            .iter()
            .rposition(|&o| o != 0)
            .map_or(1, |last| last + 1)
    }

    /// The ordinals packed into a field mask, as [`Tuple`] records carry them.
    pub const fn pack_levels(levels: [u32; Self::LEVELS]) -> FieldMask {
        let mut mask: FieldMask = 0;
        let mut i = 0;
        while i < Self::LEVELS {
            mask |= (levels[i] as FieldMask) << (32 * i);
            i += 1;
        }
        mask
    }

    /// The ordinals [`TupleKey::pack_levels`] packed.
    pub const fn unpack_levels(mask: FieldMask) -> [u32; Self::LEVELS] {
        let mut levels = [0; Self::LEVELS];
        let mut i = 0;
        while i < Self::LEVELS {
            levels[i] = (mask >> (32 * i)) as u32;
            i += 1;
        }
        levels
    }
}

/// The encoder and decoder of tuple records. See the [module docs](self).
#[derive(Debug)]
pub struct Tuple;

impl Tuple {
    /// Write a record whose value representation was decided up front, by
    /// [`NumericEncoder::prepare`].
    pub fn encode_prepared<W: Write + Seek>(
        mut writer: W,
        delta: NumericDelta,
        levels: [u32; TupleKey::LEVELS],
        prepared: PreparedValue,
    ) -> std::io::Result<usize> {
        // The numeric codec writes the first three sections, unchanged.
        let written = Numeric::encode_prepared(&mut writer, delta, prepared)?;
        Ok(written + write_levels(&mut writer, levels)?)
    }

    /// The level ordinals [`Decoder::decode`] left in `result`.
    pub const fn levels_of(result: &RSIndexResult<'_>) -> [u32; TupleKey::LEVELS] {
        TupleKey::unpack_levels(result.field_mask)
    }

    /// Put back the field mask [`Decoder::decode`] borrowed for the ordinals.
    pub const fn restore_mask(result: &mut RSIndexResult<'_>) {
        result.field_mask = RS_FIELDMASK_ALL;
    }

    /// Visit the levels of every record of `block`, in order.
    ///
    /// For callers that need to tell records apart by the block they sit in, which an
    /// [`IndexReader`](crate::IndexReader) does not expose.
    pub fn for_each_in_block(
        block: &crate::IndexBlock,
        mut visit: impl FnMut([u32; TupleKey::LEVELS]),
    ) -> std::io::Result<()> {
        let mut cursor = Cursor::new(block.data());
        let mut result = Self::base_result();
        let mut base = block.first_block_id();
        for _ in 0..block.num_entries() {
            Self::decode(&mut cursor, base, &mut result)?;
            base = result.doc_id;
            visit(Self::levels_of(&result));
        }
        Ok(())
    }
}

/// Write `value` as an unsigned LEB128 varint.
fn write_varint<W: Write>(writer: &mut W, mut value: u64) -> std::io::Result<usize> {
    let mut buf = [0u8; 10];
    let mut len = 0;
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            buf[len] = byte;
            len += 1;
            break;
        }
        buf[len] = byte | 0x80;
        len += 1;
    }
    writer.write_all(&buf[..len])?;
    Ok(len)
}

/// Read an unsigned LEB128 varint of at most `max_bytes` bytes.
#[inline(always)]
fn read_varint<R: Read>(reader: &mut R, max_bytes: usize) -> std::io::Result<u64> {
    let mut value: u64 = 0;
    for i in 0..max_bytes {
        let mut byte = [0u8; 1];
        reader.read_exact(&mut byte)?;
        value |= u64::from(byte[0] & 0x7f) << (7 * i);
        if byte[0] & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "a tuple level ordinal is longer than its varint allows",
    ))
}

/// Write the used levels of `levels`, as the [module docs](self) lay them out.
fn write_levels<W: Write>(
    writer: &mut W,
    levels: [u32; TupleKey::LEVELS],
) -> std::io::Result<usize> {
    let used = TupleKey { levels, value: 0.0 }.used_levels();
    let mut written = write_varint(writer, (u64::from(levels[0]) << 2) | (used as u64 - 1))?;
    for &ordinal in &levels[1..used] {
        written += write_varint(writer, u64::from(ordinal))?;
    }
    Ok(written)
}

/// Read what [`write_levels`] wrote.
#[inline(always)]
fn read_levels<R: Read>(reader: &mut R) -> std::io::Result<[u32; TupleKey::LEVELS]> {
    let invalid = || {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "a tuple level ordinal exceeds a u32",
        )
    };
    let first = read_varint(reader, 5)?;
    let used = (first & 0b11) as usize + 1;
    let mut levels = [0; TupleKey::LEVELS];
    levels[0] = u32::try_from(first >> 2).map_err(|_| invalid())?;
    for level in &mut levels[1..used] {
        *level = u32::try_from(read_varint(reader, 5)?).map_err(|_| invalid())?;
    }
    Ok(levels)
}

impl Encoder for Tuple {
    type Delta = NumericDelta;

    // A document holds one record per key it was indexed under.
    const ALLOW_DUPLICATES: bool = true;

    /// Re-encode a record decoded from a tuple index, as garbage collection does.
    ///
    /// The value is written without float compression: a decoded value is already
    /// in stored form, and an exactly representable `f32` is written as one either
    /// way, so the bytes match the original record's.
    fn encode<W: Write + Seek>(
        writer: W,
        delta: Self::Delta,
        record: &RSIndexResult,
    ) -> std::io::Result<usize> {
        let value = record
            .as_numeric()
            .expect("tuple encoder will only be called for numeric records");
        Self::encode_prepared(
            writer,
            delta,
            Self::levels_of(record),
            Numeric::prepare(value),
        )
    }
}

impl Decoder for Tuple {
    /// Decode a tuple record. See the [module docs](self) for where the ordinals go.
    ///
    /// # Safety
    ///
    /// 1. `result.is_numeric()` must be true to ensure `result` is holding numeric data.
    #[inline(always)]
    fn decode<'index>(
        cursor: &mut Cursor<&'index [u8]>,
        base: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<()> {
        <Numeric as Decoder>::decode(cursor, base, result)?;
        result.field_mask = TupleKey::pack_levels(read_levels(cursor)?);
        Ok(())
    }

    fn base_result<'index>() -> RSIndexResult<'index> {
        RSIndexResult::build_numeric(0.0).build()
    }
}

impl NumericDecoder for Tuple {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::IdDelta as _;

    const fn key(levels: [u32; 4], value: f64) -> TupleKey {
        TupleKey { levels, value }
    }

    #[test]
    fn levels_round_trip_with_only_the_used_ones_written() {
        for (levels, bytes) in [
            ([1, 0, 0, 0], 1),
            ([31, 0, 0, 0], 1),
            ([32, 0, 0, 0], 2),
            ([5, 7, 0, 0], 2),
            ([5, 7, 300, 0], 4),
            ([1, 2, 3, 4], 4),
            ([u32::MAX, u32::MAX, u32::MAX, u32::MAX], 20),
        ] {
            let mut buf = Vec::new();
            assert_eq!(write_levels(&mut buf, levels).unwrap(), bytes, "{levels:?}");
            assert_eq!(buf.len(), bytes);
            assert_eq!(read_levels(&mut Cursor::new(&buf[..])).unwrap(), levels);
        }
    }

    #[test]
    fn record_round_trips_and_extends_the_numeric_layout() {
        for (levels, value) in [
            ([1, 0, 0, 0], 0.0),
            ([3, 9, 0, 0], 5.0),
            ([300, 2, 7, 0], -2.5),
            ([70_000, 1, 1, 1], 1e300),
            ([9, 0, 0, 0], f64::INFINITY),
        ] {
            let prepared = Numeric::prepare(value);
            let mut tuple = Cursor::new(Vec::new());
            Tuple::encode_prepared(
                &mut tuple,
                NumericDelta::from_u64(7).unwrap(),
                levels,
                prepared,
            )
            .unwrap();
            let mut numeric = Cursor::new(Vec::new());
            Numeric::encode_prepared(&mut numeric, NumericDelta::from_u64(7).unwrap(), prepared)
                .unwrap();
            let (tuple, numeric) = (tuple.into_inner(), numeric.into_inner());
            assert!(tuple.starts_with(&numeric));

            let mut result = Tuple::base_result();
            Tuple::decode(&mut Cursor::new(&tuple[..]), 10, &mut result).unwrap();
            assert_eq!(result.doc_id, 17);
            assert_eq!(Tuple::levels_of(&result), levels);
            assert_eq!(result.as_numeric(), Some(value));
            Tuple::restore_mask(&mut result);
            assert_eq!(result.field_mask, RS_FIELDMASK_ALL);
        }
    }

    #[test]
    fn keys_order_level_by_level_then_by_value() {
        let mut keys = vec![
            key([2, 1, 0, 0], -5.0),
            key([1, 3, 0, 0], 9.0),
            key([1, 2, 0, 0], 100.0),
            key([1, 2, 0, 0], -1.0),
            key([2, 0, 0, 0], 1.0),
        ];
        keys.sort_by(TupleKey::cmp_total);
        assert_eq!(
            keys,
            vec![
                key([1, 2, 0, 0], -1.0),
                key([1, 2, 0, 0], 100.0),
                key([1, 3, 0, 0], 9.0),
                key([2, 0, 0, 0], 1.0),
                key([2, 1, 0, 0], -5.0),
            ]
        );
        for w in keys.windows(2) {
            assert!(w[0] < w[1]);
        }
    }

    #[test]
    fn next_up_moves_the_value_one_ulp() {
        let k = key([4, 2, 0, 0], 1.0);
        assert_eq!(k.next_up(), key([4, 2, 0, 0], 1.0f64.next_up()));
        assert_eq!(
            key([4, 2, 0, 0], f64::NEG_INFINITY).next_up(),
            key([4, 2, 0, 0], f64::MIN)
        );
        assert!(k < k.next_up());
    }

    #[test]
    fn next_up_of_infinity_carries_into_the_levels() {
        assert_eq!(
            key([4, 2, 0, 0], f64::INFINITY).next_up(),
            key([4, 3, 0, 0], f64::NEG_INFINITY)
        );
        assert_eq!(
            key([4, u32::MAX, u32::MAX, u32::MAX], f64::INFINITY).next_up(),
            key([5, 0, 0, 0], f64::NEG_INFINITY)
        );
        assert_eq!(TupleKey::MAX.next_up(), TupleKey::MAX);
        // Every key with the same leading levels sorts below the carried key.
        let carried = key([4, 2, 0, 0], f64::INFINITY).next_up();
        assert!(key([4, 2, 0, 0], f64::INFINITY) < carried);
        assert!(carried <= key([4, 3, 0, 0], f64::NEG_INFINITY));
        assert_eq!(
            key([4, u32::MAX, 0, 0], f64::INFINITY).next_up(),
            key([5, 0, 0, 0], f64::NEG_INFINITY)
        );
    }
}
