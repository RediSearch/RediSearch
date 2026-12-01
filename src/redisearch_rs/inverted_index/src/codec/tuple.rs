/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Records keyed by a packed, order-preserving tuple key.
//!
//! # The packed key
//!
//! A NESTED field's key is the concatenation, in `INDEX` order, of one fixed-width slot per
//! level, encoded so that comparing the bytes compares the values:
//!
//! * a TAG slot is the value's dictionary ordinal, 4 bytes big-endian;
//! * a NUMERIC slot is the number, 8 bytes big-endian, with every bit flipped for a
//!   negative number and only the sign bit flipped otherwise.
//!
//! A [`TupleKey`] holds the bytes right-aligned in 160 bits, so comparing two keys of one
//! field is an integer comparison, and the next key is the key plus one: on a NUMERIC slot
//! that is the next number up, and past the largest encoding it carries into the slot before.
//! The tree and the results treat a key as opaque; only the field's [`KeyShape`] says which
//! slots it has.
//!
//! # The record
//!
//! A record is a [numeric record](super::numeric) of the NUMERIC slot's value (`0` without
//! one), byte for byte what [`Numeric`] writes, followed by the TAG ordinals as unsigned LEB128
//! varints:
//!
//! ```text
//! ┌────────┬─────────────┬─────────────┬───────────────────────────────┬──────────────┐
//! │ Header │ Delta       │ Value       │ (o1 << 3) | (num << 2) | (n-1)│ o2 … on      │
//! │ 1 byte │ (0-7 bytes) │ (0-8 bytes) │ varint                        │ varints      │
//! └────────┴─────────────┴─────────────┴───────────────────────────────┴──────────────┘
//! ```
//!
//! `n` is the number of TAG slots and `num` whether a NUMERIC slot ends the key, so the
//! record rebuilds its key without the schema. The value keeps the compact numeric
//! representation, and a compression decision made by [`NumericEncoder::prepare`] carries
//! over. A decoded record is a numeric [`RSIndexResult`] holding the value, its packed key in
//! the numeric payload's [`tuple_key`](index_result::NumericRecord::tuple_key); nothing else
//! of the result differs from a numeric record's.

use std::io::{Cursor, Read, Seek, Write};

use rqe_core::DocId;

use super::numeric::{Numeric, NumericDelta, NumericEncoder, PreparedValue};
use crate::{Decoder, Encoder, NumericDecoder};
use index_result::{NumericRecord, RSIndexResult};

/// The slots of a field's packed key: how many TAG slots, and whether a NUMERIC slot ends it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct KeyShape {
    tags: u8,
    numeric: bool,
}

impl KeyShape {
    /// The most TAG slots a key has: three routing levels and a TAG terminal.
    pub const MAX_TAGS: usize = 4;

    /// The most bytes a packed key takes: three TAG slots and a NUMERIC one.
    pub const MAX_BYTES: usize = 20;

    /// The shape of `tags` TAG slots, then a NUMERIC slot if `numeric`.
    ///
    /// # Panics
    ///
    /// When the key would have no TAG slot or not fit [`KeyShape::MAX_BYTES`].
    pub const fn new(tags: usize, numeric: bool) -> Self {
        assert!(
            tags >= 1 && tags <= Self::MAX_TAGS,
            "a key has one to four TAG slots"
        );
        let shape = Self {
            tags: tags as u8,
            numeric,
        };
        assert!(shape.bytes() <= Self::MAX_BYTES, "the key fits in 160 bits");
        shape
    }

    /// The number of TAG slots.
    pub const fn tags(self) -> usize {
        self.tags as usize
    }

    /// Whether a NUMERIC slot ends the key.
    pub const fn numeric(self) -> bool {
        self.numeric
    }

    /// The bytes the key takes.
    pub const fn bytes(self) -> usize {
        4 * self.tags as usize + if self.numeric { 8 } else { 0 }
    }

    /// The bit offset, from the end, of TAG slot `i`.
    const fn tag_shift(self, i: usize) -> u32 {
        (8 * (self.bytes() - 4 * i - 4)) as u32
    }
}

/// The order-preserving 64-bit encoding of a number: comparing encodings compares numbers.
pub const fn encode_f64(value: f64) -> u64 {
    let bits = value.to_bits();
    if bits >> 63 == 1 {
        !bits
    } else {
        bits ^ (1 << 63)
    }
}

/// The number [`encode_f64`] encoded.
pub const fn decode_f64(encoded: u64) -> f64 {
    f64::from_bits(if encoded >> 63 == 1 {
        encoded ^ (1 << 63)
    } else {
        !encoded
    })
}

/// A packed key: the slot bytes right-aligned in 160 bits, high part first.
///
/// Ordered as the bytes are, which for the keys of one field (one [`KeyShape`]) is the order
/// of their slots, level by level. The shape compares last and is the same for every key of a
/// tree, so it never decides an order between them.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct TupleKey {
    hi: u128,
    lo: u32,
    shape: KeyShape,
}

impl TupleKey {
    /// The key no other key sorts below.
    pub const MIN: Self = Self {
        hi: 0,
        lo: 0,
        shape: KeyShape {
            tags: 0,
            numeric: false,
        },
    };

    /// The key no other key sorts above.
    pub const MAX: Self = Self {
        hi: u128::MAX,
        lo: u32::MAX,
        shape: KeyShape {
            tags: u8::MAX,
            numeric: true,
        },
    };

    /// The key of shape `shape` with TAG slots `tags` and, when the shape has one, NUMERIC
    /// slot `value`.
    pub fn new(shape: KeyShape, tags: &[u32], value: f64) -> Self {
        Self::from_raw(shape, tags, shape.numeric.then(|| encode_f64(value)))
    }

    /// The key of shape `shape` with TAG slots `tags` and, when the shape has one, the encoded
    /// NUMERIC slot `numeric` (as [`encode_f64`] makes it, or a bound of one).
    pub fn from_raw(shape: KeyShape, tags: &[u32], numeric: Option<u64>) -> Self {
        debug_assert_eq!(tags.len(), shape.tags());
        let mut n: (u128, u32) = (0, 0);
        for (i, &t) in tags.iter().enumerate() {
            n = or_shifted(n, u128::from(t), shape.tag_shift(i));
        }
        if shape.numeric {
            n = or_shifted(n, u128::from(numeric.unwrap_or(0)), 0);
        }
        Self {
            hi: n.0,
            lo: n.1,
            shape,
        }
    }

    /// The shape of the key.
    pub const fn shape(self) -> KeyShape {
        self.shape
    }

    /// TAG slot `i`.
    pub const fn tag(self, i: usize) -> u32 {
        bits(self.hi, self.lo, self.shape.tag_shift(i), 32) as u32
    }

    /// Every TAG slot, then zeros up to [`KeyShape::MAX_TAGS`].
    pub fn tags(self) -> [u32; KeyShape::MAX_TAGS] {
        let mut out = [0; KeyShape::MAX_TAGS];
        for (i, t) in out.iter_mut().enumerate().take(self.shape.tags()) {
            *t = self.tag(i);
        }
        out
    }

    /// The encoded NUMERIC slot, if the shape has one.
    pub const fn numeric_raw(self) -> Option<u64> {
        if self.shape.numeric {
            Some(bits(self.hi, self.lo, 0, 64) as u64)
        } else {
            None
        }
    }

    /// The number in the NUMERIC slot, if the shape has one.
    pub const fn value(self) -> Option<f64> {
        match self.numeric_raw() {
            Some(raw) => Some(decode_f64(raw)),
            None => None,
        }
    }

    /// The key with NUMERIC slot `value`; the key itself without one.
    pub fn with_value(self, value: f64) -> Self {
        if !self.shape.numeric {
            return self;
        }
        let encoded = u128::from(encode_f64(value));
        // The low 64 bits are `lo` and the bottom 32 bits of `hi`.
        Self {
            hi: (self.hi & !u128::from(u32::MAX)) | (encoded >> 32),
            lo: encoded as u32,
            shape: self.shape,
        }
    }

    /// The next key up: the key plus one, carrying across slots. The largest key is its own
    /// successor.
    pub const fn next_up(self) -> Self {
        let (lo, carry) = self.lo.overflowing_add(1);
        if !carry {
            return Self { lo, ..self };
        }
        match self.hi.checked_add(1) {
            Some(hi) => Self { hi, lo, ..self },
            None => self,
        }
    }

    /// A total order agreeing with the derived one.
    pub fn cmp_total(&self, other: &Self) -> std::cmp::Ordering {
        self.cmp(other)
    }

    /// The key's bytes in a result's opaque key slot: the 20 packed bytes, then the shape.
    pub const fn to_result_bytes(self) -> [u8; NumericRecord::TUPLE_KEY_BYTES] {
        let mut out = [0u8; NumericRecord::TUPLE_KEY_BYTES];
        let hi = self.hi.to_be_bytes();
        let lo = self.lo.to_be_bytes();
        let mut i = 0;
        while i < 16 {
            out[i] = hi[i];
            i += 1;
        }
        while i < 20 {
            out[i] = lo[i - 16];
            i += 1;
        }
        out[20] = self.shape.tags;
        out[21] = self.shape.numeric as u8;
        out
    }

    /// The key [`TupleKey::to_result_bytes`] wrote.
    pub fn from_result_bytes(bytes: &[u8; NumericRecord::TUPLE_KEY_BYTES]) -> Self {
        let mut hi = [0u8; 16];
        hi.copy_from_slice(&bytes[..16]);
        let mut lo = [0u8; 4];
        lo.copy_from_slice(&bytes[16..20]);
        Self {
            hi: u128::from_be_bytes(hi),
            lo: u32::from_be_bytes(lo),
            shape: KeyShape {
                tags: bytes[20],
                numeric: bytes[21] != 0,
            },
        }
    }
}

/// `(hi, lo)` with `value << shift` or-ed in, where `(hi, lo)` is a 160-bit number.
const fn or_shifted(n: (u128, u32), value: u128, shift: u32) -> (u128, u32) {
    // `value` is at most 64 bits wide and `shift` at most 128, so `lo` takes the bits below
    // 32 and `hi` the rest.
    let lo_bits = if shift >= 32 {
        0
    } else {
        (value << shift) as u32
    };
    let hi_bits = if shift >= 32 {
        value << (shift - 32)
    } else {
        value >> (32 - shift)
    };
    (n.0 | hi_bits, n.1 | lo_bits)
}

/// `width` bits of the 160-bit number `(hi, lo)`, starting `shift` bits from the bottom.
const fn bits(hi: u128, lo: u32, shift: u32, width: u32) -> u128 {
    let mask = if width >= 128 {
        u128::MAX
    } else {
        (1u128 << width) - 1
    };
    let v = if shift >= 32 {
        hi >> (shift - 32)
    } else {
        (hi << (32 - shift)) | ((lo as u128) >> shift)
    };
    v & mask
}

/// The encoder and decoder of tuple records. See the [module docs](self).
#[derive(Debug)]
pub struct Tuple;

impl Tuple {
    /// Write a record for `key`, whose NUMERIC slot's representation `prepared` decided
    /// (that of `0` without one).
    pub fn encode_prepared<W: Write + Seek>(
        mut writer: W,
        delta: NumericDelta,
        key: TupleKey,
        prepared: PreparedValue,
    ) -> std::io::Result<usize> {
        // The numeric codec writes the first three sections, unchanged.
        let written = Numeric::encode_prepared(&mut writer, delta, prepared)?;
        Ok(written + write_tags(&mut writer, key)?)
    }

    /// The key [`Decoder::decode`] left in `result`.
    pub fn key_of(result: &RSIndexResult<'_>) -> TupleKey {
        TupleKey::from_result_bytes(
            result
                .tuple_key()
                .expect("tuple records decode into numeric results"),
        )
    }

    /// Visit the key of every record of `block`, in order.
    ///
    /// For callers that need to tell records apart by the block they sit in, which an
    /// [`IndexReader`](crate::IndexReader) does not expose.
    pub fn for_each_in_block(
        block: &crate::IndexBlock,
        mut visit: impl FnMut(TupleKey),
    ) -> std::io::Result<()> {
        let mut cursor = Cursor::new(block.data());
        let mut result = Self::base_result();
        let mut base = block.first_block_id();
        for _ in 0..block.num_entries() {
            Self::decode(&mut cursor, base, &mut result)?;
            base = result.doc_id;
            visit(Self::key_of(&result));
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
    Err(invalid("a tuple TAG slot is longer than its varint allows"))
}

fn invalid(message: &'static str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message)
}

/// Write the shape and TAG slots of `key`, as the [module docs](self) lay them out.
fn write_tags<W: Write>(writer: &mut W, key: TupleKey) -> std::io::Result<usize> {
    let shape = key.shape();
    let first = (u64::from(key.tag(0)) << 3)
        | (u64::from(shape.numeric()) << 2)
        | (shape.tags() as u64 - 1);
    let mut written = write_varint(writer, first)?;
    for i in 1..shape.tags() {
        written += write_varint(writer, u64::from(key.tag(i)))?;
    }
    Ok(written)
}

/// Read the shape and TAG slots [`write_tags`] wrote.
#[inline(always)]
fn read_tags<R: Read>(reader: &mut R) -> std::io::Result<(KeyShape, [u32; KeyShape::MAX_TAGS])> {
    let first = read_varint(reader, 5)?;
    let shape = KeyShape {
        tags: (first & 0b11) as u8 + 1,
        numeric: first & 0b100 != 0,
    };
    let mut tags = [0; KeyShape::MAX_TAGS];
    tags[0] = u32::try_from(first >> 3).map_err(|_| invalid("a tuple TAG slot exceeds a u32"))?;
    for t in &mut tags[1..shape.tags()] {
        *t = u32::try_from(read_varint(reader, 5)?)
            .map_err(|_| invalid("a tuple TAG slot exceeds a u32"))?;
    }
    Ok((shape, tags))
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
        Self::encode_prepared(writer, delta, Self::key_of(record), Numeric::prepare(value))
    }
}

impl Decoder for Tuple {
    /// Decode a tuple record. See the [module docs](self) for where the key goes.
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
        let (shape, tags) = read_tags(cursor)?;
        // SAFETY: the numeric decode above keeps `result` numeric (1.).
        let value = unsafe { result.as_numeric_unchecked() };
        let key = TupleKey::new(shape, &tags[..shape.tags()], value);
        // SAFETY: as above.
        unsafe { *result.tuple_key_unchecked_mut() = key.to_result_bytes() };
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

    const TWO_TAGS: KeyShape = KeyShape::new(2, true);

    fn key(a: u32, b: u32, value: f64) -> TupleKey {
        TupleKey::new(TWO_TAGS, &[a, b], value)
    }

    #[test]
    fn the_float_encoding_preserves_order() {
        let mut values = vec![
            f64::NEG_INFINITY,
            -1e300,
            -2.5,
            -f64::MIN_POSITIVE,
            0.0,
            f64::MIN_POSITIVE,
            1.0,
            1e300,
            f64::INFINITY,
        ];
        values.sort_by(f64::total_cmp);
        for w in values.windows(2) {
            assert!(encode_f64(w[0]) < encode_f64(w[1]), "{w:?}");
        }
        for v in values {
            assert_eq!(decode_f64(encode_f64(v)), v);
        }
    }

    #[test]
    fn slots_round_trip_for_every_shape() {
        for tags in 1..=4 {
            for numeric in [false, true] {
                if 4 * tags + 8 * usize::from(numeric) > KeyShape::MAX_BYTES {
                    continue;
                }
                let shape = KeyShape::new(tags, numeric);
                let ords: Vec<u32> = (0..tags as u32).map(|i| u32::MAX - i * 977).collect();
                let k = TupleKey::new(shape, &ords, -7.25);
                assert_eq!(&k.tags()[..tags], &ords[..]);
                assert_eq!(k.value(), numeric.then_some(-7.25));
                assert_eq!(k.with_value(3.0).value(), numeric.then_some(3.0));
                assert_eq!(&k.with_value(3.0).tags()[..tags], &ords[..]);
                assert_eq!(TupleKey::from_result_bytes(&k.to_result_bytes()), k);
            }
        }
    }

    #[test]
    fn keys_order_slot_by_slot() {
        let mut keys = vec![
            key(2, 1, -5.0),
            key(1, 3, 9.0),
            key(1, 2, 100.0),
            key(1, 2, -1.0),
            key(2, 1, f64::NEG_INFINITY),
        ];
        keys.sort();
        assert_eq!(
            keys,
            vec![
                key(1, 2, -1.0),
                key(1, 2, 100.0),
                key(1, 3, 9.0),
                key(2, 1, f64::NEG_INFINITY),
                key(2, 1, -5.0),
            ]
        );
        // Three TAG slots and a number take 20 bytes, past a u128.
        let wide = KeyShape::new(3, true);
        let a = TupleKey::new(wide, &[1, 9, 9], 1e9);
        let b = TupleKey::new(wide, &[2, 0, 0], -1e9);
        assert!(a < b);
    }

    #[test]
    fn next_up_on_the_number_is_one_ulp() {
        for v in [-3.5, -0.5, 0.0, 1.0, 5.0, 1e300] {
            assert_eq!(key(4, 2, v).next_up(), key(4, 2, v.next_up()), "{v}");
        }
        assert_eq!(key(4, 2, f64::NEG_INFINITY).next_up(), key(4, 2, f64::MIN));
    }

    #[test]
    fn next_up_past_the_slot_carries_into_the_previous_one() {
        // Past the largest encoding of the NUMERIC slot, the TAG slot before it moves up.
        let top = TupleKey::from_raw(TWO_TAGS, &[4, 2], Some(u64::MAX));
        assert_eq!(
            top.next_up(),
            TupleKey::from_raw(TWO_TAGS, &[4, 3], Some(0))
        );
        // Between `+inf` and the carry lie only NaN encodings, which no key holds.
        let inf = key(4, 2, f64::INFINITY);
        assert!(inf < inf.next_up() && inf.next_up() < key(4, 3, f64::NEG_INFINITY));
        let tag_only = KeyShape::new(2, false);
        let k = TupleKey::new(tag_only, &[4, u32::MAX], 0.0);
        assert_eq!(k.next_up(), TupleKey::new(tag_only, &[5, 0], 0.0));
        assert_eq!(TupleKey::MAX.next_up(), TupleKey::MAX);
    }

    #[test]
    fn record_round_trips_and_extends_the_numeric_layout() {
        for (shape, tags, value) in [
            (KeyShape::new(1, true), vec![1], 0.0),
            (KeyShape::new(2, true), vec![3, 9], 5.0),
            (KeyShape::new(3, true), vec![300, 2, 7], -2.5),
            (KeyShape::new(4, false), vec![70_000, 1, 1, 1], 0.0),
            (KeyShape::new(1, true), vec![9], f64::INFINITY),
        ] {
            let k = TupleKey::new(shape, &tags, value);
            let prepared = Numeric::prepare(value);
            let mut tuple = Cursor::new(Vec::new());
            Tuple::encode_prepared(&mut tuple, NumericDelta::from_u64(7).unwrap(), k, prepared)
                .unwrap();
            let mut numeric = Cursor::new(Vec::new());
            Numeric::encode_prepared(&mut numeric, NumericDelta::from_u64(7).unwrap(), prepared)
                .unwrap();
            let (tuple, numeric) = (tuple.into_inner(), numeric.into_inner());
            assert!(tuple.starts_with(&numeric));

            let mut result = Tuple::base_result();
            Tuple::decode(&mut Cursor::new(&tuple[..]), 10, &mut result).unwrap();
            assert_eq!(result.doc_id, 17);
            assert_eq!(Tuple::key_of(&result), k);
            assert_eq!(result.as_numeric(), Some(value));
            assert_eq!(
                result.field_mask,
                rqe_core::RS_FIELDMASK_ALL,
                "the mask is untouched"
            );
        }
    }
}
