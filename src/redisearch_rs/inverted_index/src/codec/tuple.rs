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
//! A key is an ordered list of slots, each a [`SlotKind`], fixed for a field: any order and
//! mix of TAG and NUMERIC slots, at least one, at most [`TupleKey::BYTES`] bytes in all.
//! The slots' encodings are concatenated, first slot first, and the unused trailing bytes
//! are zero:
//!
//! * a TAG slot is the value's dictionary ordinal, 4 bytes big-endian;
//! * a NUMERIC slot is the number, 8 bytes big-endian, with every bit flipped for a
//!   negative number and only the sign bit flipped otherwise (see [`encode_f64`]).
//!
//! Comparing the bytes of two keys of one [`KeyShape`] compares their slots one after the
//! other. A [`TupleKey`] is those bytes plus the shape, compared in that order, and the
//! shape is the same for every key of a tree, so it never decides an order between them.
//!
//! # The record
//!
//! A record starts with a [numeric record](super::numeric) of the first NUMERIC slot's
//! value (`0` without one), byte for byte what [`Numeric`] writes, so the compact numeric
//! representation, and any compression decision [`NumericEncoder::prepare`] made, carry
//! over. The rest of the key follows:
//!
//! ```text
//! ┌────────┬─────────────┬─────────────┬────────┬──────────────┬─────────────────────┐
//! │ Header │ Delta       │ Value       │ Shape  │ TAG ordinals │ Further NUMERIC     │
//! │ 1 byte │ (0-7 bytes) │ (0-8 bytes) │ 1 byte │ varints      │ slots, 8 bytes each │
//! └────────┴─────────────┴─────────────┴────────┴──────────────┴─────────────────────┘
//! ```
//!
//! The shape byte is [`KeyShape::code`], so a record rebuilds its key without the schema.
//! The TAG ordinals are unsigned LEB128 varints, in slot order. A NUMERIC slot after the
//! first is its 8 key bytes as they are, which is lossless and needs no representation
//! choice.
//!
//! A decoded record is a numeric [`RSIndexResult`] holding the first number and the packed
//! key in the numeric payload ([`NumericRecord`]), and the key's [`KeyShape::code`] beside
//! it; nothing else of the result differs from a numeric record's. The first NUMERIC slot's
//! bytes are left zero in that payload: the number lives in the result's value only, so a
//! consumer that changes it, as numeric code may, cannot leave a stale copy behind.
//! [`Tuple::key_of`] rebuilds the whole key from both.

use std::fmt;
use std::io::{Cursor, Read, Seek, Write};

use rqe_core::DocId;

use super::numeric::{
    Numeric, NumericDelta, NumericEncoder, NumericFloatCompression, PreparedValue,
};
use crate::{Decoder, Encoder, NumericDecoder};
use index_result::{NumericRecord, RSIndexResult};

/// What a slot of a tuple key holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SlotKind {
    /// A dictionary ordinal.
    Tag,
    /// A number.
    Numeric,
}

impl SlotKind {
    /// The bytes a slot of this kind takes in a key.
    pub const fn width(self) -> usize {
        match self {
            Self::Tag => 4,
            Self::Numeric => 8,
        }
    }
}

/// The value of one slot of a tuple key.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Slot {
    /// A dictionary ordinal.
    Tag(u32),
    /// A number, which must not be NaN.
    Numeric(f64),
}

impl Slot {
    /// The kind of this slot.
    pub const fn kind(self) -> SlotKind {
        match self {
            Self::Tag(_) => SlotKind::Tag,
            Self::Numeric(_) => SlotKind::Numeric,
        }
    }
}

/// Why a [`KeyShape`] or a [`TupleKey`] could not be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyError {
    /// A key has at least one slot.
    NoSlots,
    /// The slots do not fit [`TupleKey::BYTES`].
    TooLong,
    /// A NUMERIC slot cannot hold NaN, which has no place in an order.
    Nan,
    /// The values are not one per slot of the shape.
    Mismatch,
    /// A TAG slot holds a `u32`.
    TagTooLarge,
}

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NoSlots => "a tuple key has at least one slot",
            Self::TooLong => "the slots of a tuple key take more bytes than it holds",
            Self::Nan => "a NUMERIC slot of a tuple key cannot be NaN",
            Self::Mismatch => "the values are not one per slot of the shape",
            Self::TagTooLarge => "a TAG slot of a tuple key holds a u32",
        })
    }
}

impl std::error::Error for KeyError {}

/// The slot kinds of a field's tuple key, in key order.
///
/// Held as a [code](KeyShape::code): a leading `1` bit, then one bit per slot, first slot
/// first, set for a NUMERIC slot. Every shape fits a byte, since a key of at most
/// [`TupleKey::BYTES`] bytes has at most [`KeyShape::MAX_SLOTS`] slots.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct KeyShape(u8);

impl KeyShape {
    /// The most slots a key has: all of them TAG slots.
    pub const MAX_SLOTS: usize = TupleKey::BYTES / SlotKind::Tag.width();

    /// The shape of `kinds`, in key order.
    pub fn new(kinds: &[SlotKind]) -> Result<Self, KeyError> {
        if kinds.is_empty() {
            return Err(KeyError::NoSlots);
        }
        let bytes: usize = kinds.iter().map(|k| k.width()).sum();
        if bytes > TupleKey::BYTES {
            return Err(KeyError::TooLong);
        }
        // `bytes` caps the slots at `MAX_SLOTS`, so the code fits a byte.
        let code = kinds.iter().fold(1u8, |code, &kind| {
            (code << 1) | u8::from(kind == SlotKind::Numeric)
        });
        Ok(Self(code))
    }

    /// The code of this shape: what a record stores to rebuild its key.
    pub const fn code(self) -> u8 {
        self.0
    }

    /// The shape of `code`, if `code` is the code of one.
    pub fn from_code(code: u8) -> Option<Self> {
        let shape = Self(code);
        let len = shape.len();
        ((1..=Self::MAX_SLOTS).contains(&len) && shape.bytes() <= TupleKey::BYTES).then_some(shape)
    }

    /// The number of slots.
    pub const fn len(self) -> usize {
        if self.0 == 0 {
            return 0;
        }
        // The leading `1` bit marks where the slots start.
        (u8::BITS - 1 - self.0.leading_zeros()) as usize
    }

    /// Whether there is no slot. A shape [`KeyShape::new`] returns has one; the shape of
    /// [`TupleKey::MIN`] has none.
    pub const fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// The kind of slot `i`.
    ///
    /// # Panics
    ///
    /// When `i` is not below [`KeyShape::len`].
    pub const fn kind(self, i: usize) -> SlotKind {
        assert!(i < self.len(), "a shape has no such slot");
        if (self.0 >> (self.len() - 1 - i)) & 1 == 1 {
            SlotKind::Numeric
        } else {
            SlotKind::Tag
        }
    }

    /// The kinds, in key order.
    #[inline]
    pub fn kinds(self) -> impl Iterator<Item = SlotKind> {
        let len = self.len();
        (0..len).map(move |i| {
            if (self.0 >> (len - 1 - i)) & 1 == 1 {
                SlotKind::Numeric
            } else {
                SlotKind::Tag
            }
        })
    }

    /// The bytes the slots of a key of this shape take.
    pub const fn bytes(self) -> usize {
        self.offset(self.len())
    }

    /// The byte offset in a key of slot `i`, or of the end of the slots when `i` is
    /// [`KeyShape::len`].
    const fn offset(self, i: usize) -> usize {
        let len = self.len();
        assert!(i <= len, "a shape has no such slot");
        // Every slot takes a TAG slot's width, and a NUMERIC one as much again.
        let numerics_before = (self.numeric_bits() >> (len - i)).count_ones() as usize;
        (i + numerics_before) * SlotKind::Tag.width()
    }

    /// The slot bits of the code, without its leading `1`: slot 0 is the highest.
    const fn numeric_bits(self) -> u8 {
        let len = self.len();
        // `len` is below `u8::BITS`: the leading `1` takes a bit.
        self.0 & ((1u8 << len) - 1)
    }

    /// Each slot's kind and byte offset in a key, in key order.
    #[inline]
    fn layout(self) -> impl Iterator<Item = (SlotKind, usize)> {
        let mut offset = 0;
        self.kinds().map(move |kind| {
            let at = offset;
            offset += kind.width();
            (kind, at)
        })
    }

    /// The index of the first NUMERIC slot, if there is one.
    pub const fn first_numeric(self) -> Option<usize> {
        let bits = self.numeric_bits();
        if bits == 0 {
            None
        } else {
            Some(self.len() - 1 - bits.ilog2() as usize)
        }
    }
}

/// The order-preserving 64-bit encoding of a number: comparing encodings compares numbers
/// as [`f64::total_cmp`] does, so `-0.0` sorts below `0.0`.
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

/// A packed key: its slots' bytes, concatenated, and their [`KeyShape`].
///
/// Ordered by the bytes, then the shape. For the keys of one field, which share a shape,
/// that is the order of their slots, first slot first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct TupleKey {
    bytes: [u8; TupleKey::BYTES],
    shape: KeyShape,
}

impl TupleKey {
    /// The most bytes a key's slots take.
    pub const BYTES: usize = NumericRecord::TUPLE_KEY_BYTES;

    /// The key no other key sorts below.
    pub const MIN: Self = Self {
        bytes: [0; Self::BYTES],
        shape: KeyShape(0),
    };

    /// The key no other key sorts above.
    pub const MAX: Self = Self {
        bytes: [u8::MAX; Self::BYTES],
        shape: KeyShape(u8::MAX),
    };

    /// The key of `slots`, whose kinds make its shape.
    pub fn new(slots: &[Slot]) -> Result<Self, KeyError> {
        if slots.len() > KeyShape::MAX_SLOTS {
            return Err(KeyError::TooLong);
        }
        let mut kinds = [SlotKind::Tag; KeyShape::MAX_SLOTS];
        for (kind, slot) in kinds.iter_mut().zip(slots) {
            *kind = slot.kind();
        }
        let mut key = Self {
            bytes: [0; Self::BYTES],
            shape: KeyShape::new(&kinds[..slots.len()])?,
        };
        for (i, slot) in slots.iter().enumerate() {
            let raw = match *slot {
                Slot::Tag(ordinal) => u64::from(ordinal),
                Slot::Numeric(value) if value.is_nan() => return Err(KeyError::Nan),
                Slot::Numeric(value) => encode_f64(value),
            };
            key.put_raw(i, raw);
        }
        Ok(key)
    }

    /// The key of `shape` whose slot `i` holds `raw[i]`: an ordinal for a TAG slot, an
    /// [`encode_f64`] encoding, or a bound of one, for a NUMERIC slot.
    pub fn from_raw(shape: KeyShape, raw: &[u64]) -> Result<Self, KeyError> {
        if raw.len() != shape.len() {
            return Err(KeyError::Mismatch);
        }
        let mut key = Self {
            bytes: [0; Self::BYTES],
            shape,
        };
        for ((kind, offset), &value) in shape.layout().zip(raw) {
            match kind {
                SlotKind::Tag => {
                    let ordinal = u32::try_from(value).map_err(|_| KeyError::TagTooLarge)?;
                    key.bytes[offset..offset + 4].copy_from_slice(&ordinal.to_be_bytes());
                }
                SlotKind::Numeric => {
                    key.bytes[offset..offset + 8].copy_from_slice(&value.to_be_bytes());
                }
            }
        }
        Ok(key)
    }

    /// The key of `bytes` and the shape of `shape_code`, as a numeric result carries them,
    /// if `shape_code` is a [`KeyShape::code`].
    pub fn from_parts(bytes: [u8; Self::BYTES], shape_code: u8) -> Option<Self> {
        let shape = KeyShape::from_code(shape_code)?;
        Some(Self { bytes, shape })
    }

    /// Write `raw` into slot `i`.
    fn put_raw(&mut self, i: usize, raw: u64) {
        let offset = self.shape.offset(i);
        match self.shape.kind(i) {
            SlotKind::Tag => {
                self.bytes[offset..offset + 4].copy_from_slice(&(raw as u32).to_be_bytes());
            }
            SlotKind::Numeric => {
                self.bytes[offset..offset + 8].copy_from_slice(&raw.to_be_bytes());
            }
        }
    }

    /// The shape of the key.
    pub const fn shape(&self) -> KeyShape {
        self.shape
    }

    /// The packed bytes: the slots, then zeros up to [`TupleKey::BYTES`].
    pub const fn as_bytes(&self) -> &[u8; Self::BYTES] {
        &self.bytes
    }

    /// Slot `i` as an integer: the ordinal of a TAG slot, the [`encode_f64`] encoding of a
    /// NUMERIC one. The integers of one slot compare as its values do.
    ///
    /// # Panics
    ///
    /// When `i` is not below [`KeyShape::len`] of the key's shape.
    #[inline]
    pub fn raw(&self, i: usize) -> u64 {
        let offset = self.shape.offset(i);
        match self.shape.kind(i) {
            SlotKind::Tag => u64::from(u32::from_be_bytes(
                self.bytes[offset..offset + 4].try_into().unwrap(),
            )),
            SlotKind::Numeric => {
                u64::from_be_bytes(self.bytes[offset..offset + 8].try_into().unwrap())
            }
        }
    }

    /// Slot `i`.
    ///
    /// # Panics
    ///
    /// When `i` is not below [`KeyShape::len`] of the key's shape.
    pub fn slot(&self, i: usize) -> Slot {
        let raw = self.raw(i);
        match self.shape.kind(i) {
            SlotKind::Tag => Slot::Tag(raw as u32),
            SlotKind::Numeric => Slot::Numeric(decode_f64(raw)),
        }
    }

    /// The number in the first NUMERIC slot, if the shape has one.
    pub fn first_numeric(&self) -> Option<f64> {
        let i = self.shape.first_numeric()?;
        Some(decode_f64(self.raw(i)))
    }

    /// The key with `value` in its first NUMERIC slot; the key itself without one.
    pub fn with_first_numeric(mut self, value: f64) -> Self {
        if let Some(i) = self.shape.first_numeric() {
            self.put_raw(i, encode_f64(value));
        }
        self
    }

    /// The next key up: the packed bytes plus one at the last slot's last byte, carrying
    /// into the slots before. On a NUMERIC slot that is the next number up. The key itself
    /// when every byte is full, since no key is above it.
    pub fn next_up(self) -> Self {
        let used = self.shape.bytes().min(Self::BYTES);
        let mut next = self;
        for byte in next.bytes[..used].iter_mut().rev() {
            let (value, carry) = byte.overflowing_add(1);
            *byte = value;
            if !carry {
                return next;
            }
        }
        self
    }

    /// The lowest key of the series `self` belongs to: the TAG slots before the first NUMERIC
    /// slot as they are, every byte from that slot on zero. No key of the series sorts below
    /// it, and every key of an earlier series does.
    ///
    /// `None` when no TAG slot precedes a NUMERIC slot: the keys of such a shape form no
    /// series that is contiguous in key order and still ordered by a number.
    pub fn series_floor(self) -> Option<Self> {
        let first = self.shape.first_numeric().filter(|&i| i > 0)?;
        let mut floor = self;
        floor.bytes[self.shape.offset(first)..].fill(0);
        Some(floor)
    }
}

// Big-endian words compare as the bytes they hold, without a call to `memcmp`.
const _: () = assert!(TupleKey::BYTES.is_multiple_of(8));

impl TupleKey {
    /// The packed bytes as big-endian words.
    #[inline(always)]
    fn words(&self) -> [u64; Self::BYTES / 8] {
        let mut words = [0; Self::BYTES / 8];
        for (word, chunk) in words.iter_mut().zip(self.bytes.as_chunks::<8>().0) {
            *word = u64::from_be_bytes(*chunk);
        }
        words
    }
}

impl Ord for TupleKey {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let (a, b) = (self.words(), other.words());
        for (a, b) in a.iter().zip(&b) {
            match a.cmp(b) {
                std::cmp::Ordering::Equal => {}
                order => return order,
            }
        }
        self.shape.cmp(&other.shape)
    }
}

impl PartialOrd for TupleKey {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// A [`TupleKey`] on its way into a record, with the representation of its first NUMERIC
/// slot's number decided.
///
/// The key it holds has that number as the record will return it, so the key a tree routes
/// by and the key a record stores cannot disagree. The only way to build one is
/// [`PreparedTuple::new`].
#[derive(Debug, Clone, Copy)]
pub struct PreparedTuple {
    key: TupleKey,
    value: PreparedValue,
}

impl PreparedTuple {
    /// Prepare `key`, representing its first NUMERIC slot's number with float compression
    /// if `compress_floats` (that of `0` for a key without a NUMERIC slot).
    pub fn new(compress_floats: bool, key: TupleKey) -> Self {
        let number = key.first_numeric().unwrap_or(0.0);
        let value = if compress_floats {
            NumericFloatCompression::prepare(number)
        } else {
            Numeric::prepare(number)
        };
        Self {
            key: key.with_first_numeric(value.stored_value().get()),
            value,
        }
    }

    /// The key, its first NUMERIC slot holding the number as the record will return it.
    pub const fn key(&self) -> TupleKey {
        self.key
    }
}

/// The encoder and decoder of tuple records. See the [module docs](self).
#[derive(Debug)]
pub struct Tuple;

impl Tuple {
    /// Write a record for `prepared`.
    pub fn encode_prepared<W: Write + Seek>(
        mut writer: W,
        delta: NumericDelta,
        prepared: PreparedTuple,
    ) -> std::io::Result<usize> {
        // The numeric codec writes the first three sections, unchanged.
        let mut written = Numeric::encode_prepared(&mut writer, delta, prepared.value)?;
        let key = prepared.key;
        let shape = key.shape();
        writer.write_all(&[shape.code()])?;
        written += 1;
        let bytes = key.as_bytes();
        for (kind, offset) in shape.layout() {
            if kind == SlotKind::Tag {
                let ordinal = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
                written += write_varint(&mut writer, u64::from(ordinal))?;
            }
        }
        // The first NUMERIC slot is the numeric record's value.
        let mut numerics = shape
            .layout()
            .filter(|(kind, _)| *kind == SlotKind::Numeric);
        numerics.next();
        for (_, offset) in numerics {
            writer.write_all(&bytes[offset..offset + 8])?;
            written += 8;
        }
        Ok(written)
    }

    /// The key [`Decoder::decode`] left in `result`, its first NUMERIC slot holding
    /// `result`'s current value.
    ///
    /// # Panics
    ///
    /// When `result` is not one a tuple record decoded into.
    pub fn key_of(result: &RSIndexResult<'_>) -> TupleKey {
        let (bytes, shape) = result
            .tuple_key()
            .expect("tuple records decode into numeric results");
        let value = result
            .as_numeric()
            .expect("tuple records decode into numeric results");
        TupleKey::from_parts(*bytes, shape)
            .expect("tuple records decode into results with a key")
            .with_first_numeric(value)
    }

    /// Visit the key of every record of `block`, in order.
    ///
    /// For callers that need to tell records apart by the block they sit in, which an
    /// [`IndexReader`](crate::IndexReader) does not expose.
    pub fn for_each_in_block(
        block: &crate::IndexBlock,
        mut visit: impl FnMut(TupleKey),
    ) -> std::io::Result<()> {
        Self::for_each_entry_in_block(block, |_, key| visit(key))
    }

    /// Visit the document and the key of every record of `block`, in order.
    ///
    /// For callers that tell records apart by the document they belong to, such as a
    /// count of the records garbage collection removes.
    pub fn for_each_entry_in_block(
        block: &crate::IndexBlock,
        mut visit: impl FnMut(DocId, TupleKey),
    ) -> std::io::Result<()> {
        let mut cursor = Cursor::new(block.data());
        let mut result = Self::base_result();
        let mut base = block.first_block_id();
        for _ in 0..block.num_entries() {
            Self::decode(&mut cursor, base, &mut result)?;
            base = result.doc_id;
            visit(result.doc_id, Self::key_of(&result));
        }
        Ok(())
    }
}

/// Write `value` as an unsigned LEB128 varint.
fn write_varint<W: Write>(writer: &mut W, mut value: u64) -> std::io::Result<usize> {
    if value < 0x80 {
        writer.write_all(&[value as u8])?;
        return Ok(1);
    }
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

/// Read a TAG ordinal: an unsigned LEB128 varint of at most five bytes, the most a `u32`
/// takes.
#[inline(always)]
fn read_tag_ordinal<R: Read>(reader: &mut R) -> std::io::Result<u32> {
    let mut value: u64 = 0;
    for i in 0..5 {
        let mut byte = [0u8; 1];
        reader.read_exact(&mut byte)?;
        value |= u64::from(byte[0] & 0x7f) << (7 * i);
        if byte[0] & 0x80 == 0 {
            return u32::try_from(value).map_err(|_| invalid("a tuple TAG slot exceeds a u32"));
        }
    }
    Err(invalid("a tuple TAG slot is longer than its varint allows"))
}

fn invalid(message: &'static str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message)
}

impl Encoder for Tuple {
    type Delta = NumericDelta;

    // A document holds one record per key it was indexed under.
    const ALLOW_DUPLICATES: bool = true;

    /// Re-encode a record decoded from a tuple index, as garbage collection does.
    ///
    /// The value is written without float compression: a decoded value is already in
    /// stored form, so it survives the round trip unchanged. The bytes need not match the
    /// original record's: a value that float compression stored as an `f32` and that is
    /// also a small integer is written as that integer.
    fn encode<W: Write + Seek>(
        writer: W,
        delta: Self::Delta,
        record: &RSIndexResult,
    ) -> std::io::Result<usize> {
        let prepared = PreparedTuple::new(false, Self::key_of(record));
        Self::encode_prepared(writer, delta, prepared)
    }
}

impl Decoder for Tuple {
    /// Decode a tuple record. See the [module docs](self) for where the key goes.
    ///
    /// `result` must hold a [`RawResultData::Numeric`](index_result::RawResultData::Numeric)
    /// result, as [`Decoder::base_result`] returns, which only a tuple decode may fill in.
    /// Any other kind, a `Metric` or a `SparseScore` included, is an
    /// [`InvalidInput`](std::io::ErrorKind::InvalidInput) error.
    #[inline(always)]
    fn decode<'index>(
        cursor: &mut Cursor<&'index [u8]>,
        base: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<()> {
        // The numeric decode accepts every numeric kind, but only this one has room for a key.
        if result.tuple_key().is_none() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "a tuple record decodes into a Numeric result",
            ));
        }
        <Numeric as Decoder>::decode(cursor, base, result)?;

        let mut code = [0u8; 1];
        cursor.read_exact(&mut code)?;
        let shape =
            KeyShape::from_code(code[0]).ok_or_else(|| invalid("a tuple key shape is invalid"))?;

        let mut bytes = [0u8; TupleKey::BYTES];
        for (kind, offset) in shape.layout() {
            if kind == SlotKind::Tag {
                let ordinal = read_tag_ordinal(cursor)?;
                bytes[offset..offset + 4].copy_from_slice(&ordinal.to_be_bytes());
            }
        }
        // The first NUMERIC slot stays zero: its number is the result's value, and
        // `Tuple::key_of` puts it back.
        let numerics = shape
            .layout()
            .filter(|(kind, _)| *kind == SlotKind::Numeric)
            .skip(1);
        for (_, offset) in numerics {
            cursor.read_exact(&mut bytes[offset..offset + 8])?;
        }

        // SAFETY: the check above found a `Numeric` result, and decoding leaves its kind.
        unsafe { result.set_tuple_key_unchecked(bytes, shape.code()) };
        Ok(())
    }

    fn base_result<'index>() -> RSIndexResult<'index> {
        RSIndexResult::build_numeric(0.0).build()
    }
}

impl NumericDecoder for Tuple {}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::*;
    use crate::IdDelta as _;
    use crate::codec::numeric::NumericFloatCompression;

    use SlotKind::{Numeric as N, Tag as T};

    /// The shapes a NESTED field is likely to have, and a few extremes.
    const SHAPES: &[&[SlotKind]] = &[
        &[T, N],
        &[N, N],
        &[N, T],
        &[T, T, N],
        &[T],
        &[N],
        &[T, T, T, T, T, T],
        &[N, N, N],
        &[T, N, T, N],
    ];

    /// Every shape that fits [`TupleKey::BYTES`].
    fn every_shape() -> Vec<Vec<SlotKind>> {
        let mut shapes = Vec::new();
        for len in 1..=KeyShape::MAX_SLOTS {
            for mask in 0..(1u32 << len) {
                let kinds: Vec<_> = (0..len)
                    .map(|i| if mask >> i & 1 == 1 { N } else { T })
                    .collect();
                if kinds.iter().map(|k| k.width()).sum::<usize>() <= TupleKey::BYTES {
                    shapes.push(kinds);
                }
            }
        }
        shapes
    }

    /// The values worth trying in a slot of `kind`, in ascending order.
    fn samples(kind: SlotKind) -> Vec<Slot> {
        match kind {
            T => [0, 1, 7, 70_000, u32::MAX].map(Slot::Tag).to_vec(),
            N => [
                f64::NEG_INFINITY,
                -1e300,
                -2.5,
                -f64::MIN_POSITIVE,
                -0.0,
                0.0,
                f64::MIN_POSITIVE,
                2.5,
                1e300,
                f64::INFINITY,
            ]
            .map(Slot::Numeric)
            .to_vec(),
        }
    }

    /// Every combination of the [`samples`] of `kinds`, first slot varying slowest, so the
    /// result is in ascending order slot by slot.
    fn combinations(kinds: &[SlotKind]) -> Vec<Vec<Slot>> {
        let mut all = vec![Vec::new()];
        for &kind in kinds {
            all = all
                .into_iter()
                .flat_map(|prefix| {
                    samples(kind).into_iter().map(move |s| {
                        let mut slots = prefix.clone();
                        slots.push(s);
                        slots
                    })
                })
                .collect();
        }
        all
    }

    fn cmp_slots(a: &[Slot], b: &[Slot]) -> Ordering {
        for (x, y) in a.iter().zip(b) {
            let ord = match (x, y) {
                (Slot::Tag(x), Slot::Tag(y)) => x.cmp(y),
                (Slot::Numeric(x), Slot::Numeric(y)) => x.total_cmp(y),
                _ => unreachable!("one shape"),
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }

    fn key(slots: &[Slot]) -> TupleKey {
        TupleKey::new(slots).unwrap()
    }

    fn shape(kinds: &[SlotKind]) -> KeyShape {
        KeyShape::new(kinds).unwrap()
    }

    #[test]
    fn the_float_encoding_preserves_order() {
        let values = [
            f64::NEG_INFINITY,
            -1e300,
            -2.5,
            -f64::MIN_POSITIVE,
            -0.0,
            0.0,
            f64::MIN_POSITIVE,
            1.0,
            1e300,
            f64::INFINITY,
        ];
        for w in values.windows(2) {
            assert!(encode_f64(w[0]) < encode_f64(w[1]), "{w:?}");
        }
        for v in values {
            assert_eq!(decode_f64(encode_f64(v)).to_bits(), v.to_bits());
        }
    }

    #[test]
    fn shapes_round_trip_through_their_code() {
        for kinds in every_shape() {
            let s = shape(&kinds);
            assert_eq!(s.len(), kinds.len());
            assert_eq!(s.kinds().collect::<Vec<_>>(), kinds);
            assert_eq!(s.bytes(), kinds.iter().map(|k| k.width()).sum::<usize>());
            assert_eq!(KeyShape::from_code(s.code()), Some(s));
        }
        assert_eq!(KeyShape::from_code(0), None);
        assert_eq!(KeyShape::from_code(1), None);
        assert_eq!(KeyShape::from_code(u8::MAX), None);
        // Seven slots do not fit, whatever they are.
        assert_eq!(KeyShape::from_code(0b1000_0000), None);
    }

    #[test]
    fn shapes_reject_what_does_not_fit() {
        assert_eq!(KeyShape::new(&[]), Err(KeyError::NoSlots));
        assert_eq!(KeyShape::new(&[T; 7]), Err(KeyError::TooLong));
        // 4 + 8 + 8 + 8 bytes.
        assert_eq!(KeyShape::new(&[T, N, N, N]), Err(KeyError::TooLong));
        assert!(KeyShape::new(&[N, N, N]).is_ok());
    }

    #[test]
    fn slots_are_packed_in_order_with_zeroed_tails() {
        let k = key(&[Slot::Tag(0x0102_0304), Slot::Numeric(0.0), Slot::Tag(5)]);
        let bytes = k.as_bytes();
        assert_eq!(&bytes[..4], &[1, 2, 3, 4]);
        assert_eq!(&bytes[4..12], &encode_f64(0.0).to_be_bytes());
        assert_eq!(&bytes[12..16], &[0, 0, 0, 5]);
        assert!(bytes[16..].iter().all(|&b| b == 0));
        assert_eq!(k.raw(2), 5);
        assert_eq!(k.slot(1), Slot::Numeric(0.0));
    }

    #[test]
    fn keys_order_as_their_slots_do_for_every_shape() {
        for kinds in every_shape() {
            let combos = combinations(&kinds);
            let mut keys: Vec<_> = combos.iter().map(|c| key(c)).collect();
            // `combinations` is ascending; shuffle by sorting a reversed copy.
            keys.reverse();
            keys.sort();
            let mut expected = combos.clone();
            expected.sort_by(|a, b| cmp_slots(a, b));
            for (k, slots) in keys.iter().zip(&expected) {
                for (i, slot) in slots.iter().enumerate() {
                    match (k.slot(i), slot) {
                        (Slot::Numeric(a), Slot::Numeric(b)) => {
                            assert_eq!(a.to_bits(), b.to_bits(), "{kinds:?}")
                        }
                        (a, b) => assert_eq!(a, *b, "{kinds:?}"),
                    }
                }
            }
            for w in keys.windows(2) {
                assert!(w[0] < w[1], "{kinds:?} has duplicate or unordered keys");
            }
        }
    }

    #[test]
    fn every_shape_orders_negatives_zeros_and_infinities() {
        for kinds in SHAPES {
            let Some(at) = kinds.iter().position(|&k| k == N) else {
                continue;
            };
            // Vary one NUMERIC slot, the rest fixed.
            let with = |v: f64| {
                let slots: Vec<_> = kinds
                    .iter()
                    .enumerate()
                    .map(|(i, &k)| match k {
                        T => Slot::Tag(3),
                        N if i == at => Slot::Numeric(v),
                        N => Slot::Numeric(1.5),
                    })
                    .collect();
                key(&slots)
            };
            let ascending = [
                f64::NEG_INFINITY,
                -1e10,
                -1.0,
                -1e-300,
                -0.0,
                0.0,
                1e-300,
                1.0,
                1e10,
                f64::INFINITY,
            ];
            for w in ascending.windows(2) {
                assert!(with(w[0]) < with(w[1]), "{kinds:?}: {w:?}");
            }
        }
    }

    #[test]
    fn nan_has_no_key() {
        for nan in [f64::NAN, -f64::NAN, f64::from_bits(0x7ff0_0000_0000_0001)] {
            assert_eq!(
                TupleKey::new(&[Slot::Tag(1), Slot::Numeric(nan)]),
                Err(KeyError::Nan)
            );
            assert_eq!(TupleKey::new(&[Slot::Numeric(nan)]), Err(KeyError::Nan));
        }
    }

    #[test]
    fn keys_reject_what_does_not_fit_their_shape() {
        assert_eq!(TupleKey::new(&[]), Err(KeyError::NoSlots));
        assert_eq!(
            TupleKey::from_raw(shape(&[T, N]), &[1]),
            Err(KeyError::Mismatch)
        );
        assert_eq!(
            TupleKey::from_raw(shape(&[T]), &[u64::from(u32::MAX) + 1]),
            Err(KeyError::TagTooLarge)
        );
        // A NUMERIC slot takes any 64 bits, a bound of an encoding among them.
        assert!(TupleKey::from_raw(shape(&[N]), &[u64::MAX]).is_ok());
        assert_eq!(TupleKey::from_parts([0; TupleKey::BYTES], 0), None);
    }

    #[test]
    fn slots_and_the_first_number_read_back() {
        for kinds in SHAPES {
            for slots in combinations(kinds).iter().step_by(7) {
                let k = key(slots);
                assert_eq!(k.shape(), shape(kinds));
                for (i, slot) in slots.iter().enumerate() {
                    match (k.slot(i), slot) {
                        (Slot::Numeric(a), Slot::Numeric(b)) => {
                            assert_eq!(a.to_bits(), b.to_bits())
                        }
                        (a, b) => assert_eq!(a, *b),
                    }
                }
                let first = slots.iter().find_map(|s| match s {
                    Slot::Numeric(v) => Some(*v),
                    Slot::Tag(_) => None,
                });
                assert_eq!(k.first_numeric().map(f64::to_bits), first.map(f64::to_bits));
                let swapped = k.with_first_numeric(42.0);
                assert_eq!(swapped.first_numeric(), first.map(|_| 42.0));
                if first.is_none() {
                    assert_eq!(swapped, k);
                }
            }
        }
        // Only the first NUMERIC slot is replaced.
        let k = key(&[Slot::Tag(9), Slot::Numeric(1.0), Slot::Numeric(2.0)]);
        assert_eq!(
            k.with_first_numeric(5.0),
            key(&[Slot::Tag(9), Slot::Numeric(5.0), Slot::Numeric(2.0)])
        );
    }

    #[test]
    fn next_up_on_a_number_is_one_ulp() {
        let k = |v: f64| key(&[Slot::Tag(4), Slot::Numeric(v)]);
        for v in [-3.5, -0.5, 0.0, 1.0, 5.0, 1e300] {
            assert_eq!(k(v).next_up(), k(v.next_up()), "{v}");
        }
        assert_eq!(k(f64::NEG_INFINITY).next_up(), k(f64::MIN));
        let first = |v: f64| key(&[Slot::Numeric(v), Slot::Tag(4)]);
        // A NUMERIC slot that is not last is not the one incremented.
        assert_eq!(
            first(1.0).next_up(),
            key(&[Slot::Numeric(1.0), Slot::Tag(5)])
        );
    }

    #[test]
    fn next_up_carries_across_slots() {
        let raw = |s: &[SlotKind], r: &[u64]| TupleKey::from_raw(shape(s), r).unwrap();
        // Past the largest encoding of the last slot, the slot before moves up.
        assert_eq!(
            raw(&[T, N], &[4, u64::MAX]).next_up(),
            raw(&[T, N], &[5, 0])
        );
        assert_eq!(
            raw(&[N, T], &[9, u64::from(u32::MAX)]).next_up(),
            raw(&[N, T], &[10, 0])
        );
        assert_eq!(
            raw(&[N, N], &[1, u64::MAX]).next_up(),
            raw(&[N, N], &[2, 0])
        );
        assert_eq!(
            raw(&[T, T, N], &[1, u64::from(u32::MAX), u64::MAX]).next_up(),
            raw(&[T, T, N], &[2, 0, 0])
        );
        assert_eq!(
            raw(&[T, N, T], &[1, u64::MAX, u64::from(u32::MAX)]).next_up(),
            raw(&[T, N, T], &[2, 0, 0])
        );
        // A carry stops at the first byte that takes it.
        assert_eq!(
            raw(&[T, T], &[0x0100, 0x00ff_ffff]).next_up(),
            raw(&[T, T], &[0x0100, 0x0100_0000])
        );
        // Between `+inf` and the carry lie only NaN encodings, which no key holds.
        let inf = key(&[Slot::Tag(4), Slot::Numeric(f64::INFINITY)]);
        let next_tag = key(&[Slot::Tag(5), Slot::Numeric(f64::NEG_INFINITY)]);
        assert!(inf < inf.next_up() && inf.next_up() < next_tag);
    }

    #[test]
    fn next_up_keeps_the_tail_zero_and_saturates() {
        for kinds in every_shape() {
            for slots in combinations(&kinds).iter().step_by(11) {
                let k = key(slots);
                let up = k.next_up();
                assert!(up > k || *slots.iter().last().unwrap() == Slot::Tag(u32::MAX));
                assert_eq!(up.shape(), k.shape());
                assert!(up.as_bytes()[k.shape().bytes()..].iter().all(|&b| b == 0));
            }
        }
        // No key is above a full one.
        let full = TupleKey::from_raw(shape(&[T]), &[u64::from(u32::MAX)]).unwrap();
        assert_eq!(full.next_up(), full);
        assert_eq!(TupleKey::MAX.next_up(), TupleKey::MAX);
        assert_eq!(TupleKey::MIN.next_up(), TupleKey::MIN);
        let widest = TupleKey::from_raw(shape(&[N, N, N]), &[u64::MAX; 3]).unwrap();
        assert_eq!(widest.next_up(), widest);
    }

    #[test]
    fn the_bounds_bracket_every_key() {
        for kinds in SHAPES {
            for slots in combinations(kinds).iter().step_by(13) {
                let k = key(slots);
                assert!(TupleKey::MIN < k && k < TupleKey::MAX);
            }
        }
    }

    #[test]
    fn offsets_and_the_first_number_follow_the_widths_before_them() {
        for kinds in every_shape() {
            let shape = shape(&kinds);
            let mut offset = 0;
            for (i, kind) in kinds.iter().enumerate() {
                assert_eq!(shape.offset(i), offset, "{kinds:?} slot {i}");
                offset += kind.width();
            }
            assert_eq!(shape.bytes(), offset, "{kinds:?}");
            assert_eq!(
                shape.first_numeric(),
                kinds.iter().position(|&k| k == N),
                "{kinds:?}"
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn keys_order_as_their_bytes_then_their_shape(
            a in proptest::array::uniform24(proptest::prelude::any::<u8>()),
            b in proptest::array::uniform24(proptest::prelude::any::<u8>()),
            shapes in (0u8..=u8::MAX, 0u8..=u8::MAX),
            shared in 0usize..=TupleKey::BYTES,
        ) {
            // Keys that share a leading run of bytes reach the later words.
            let mut b = b;
            b[..shared].copy_from_slice(&a[..shared]);
            let x = TupleKey { bytes: a, shape: KeyShape(shapes.0) };
            let y = TupleKey { bytes: b, shape: KeyShape(shapes.1) };
            proptest::prop_assert_eq!(x.cmp(&y), (a, shapes.0).cmp(&(b, shapes.1)));
            proptest::prop_assert_eq!(x.partial_cmp(&y), Some(x.cmp(&y)));
            proptest::prop_assert_eq!(x == y, x.cmp(&y) == Ordering::Equal);
        }
    }

    /// The key of `slots` as a tree stores it: its first number in stored form, which does
    /// not keep the sign of a zero.
    fn stored(slots: &[Slot]) -> PreparedTuple {
        PreparedTuple::new(false, key(slots))
    }

    fn encode(prepared: PreparedTuple, delta: u64) -> Vec<u8> {
        let mut out = Cursor::new(Vec::new());
        let written =
            Tuple::encode_prepared(&mut out, NumericDelta::from_u64(delta).unwrap(), prepared)
                .unwrap();
        let out = out.into_inner();
        assert_eq!(written, out.len());
        out
    }

    fn decode(bytes: &[u8], base: DocId) -> std::io::Result<RSIndexResult<'_>> {
        let mut result = Tuple::base_result();
        Tuple::decode(&mut Cursor::new(bytes), base, &mut result)?;
        Ok(result)
    }

    #[test]
    fn records_round_trip_for_every_shape() {
        for kinds in every_shape() {
            for slots in combinations(&kinds).iter().step_by(5) {
                let prepared = stored(slots);
                let k = prepared.key();
                let value = k.first_numeric().unwrap_or(0.0);
                let bytes = encode(prepared, 7);
                let result = decode(&bytes, 10).unwrap();
                assert_eq!(result.doc_id, 17);
                assert_eq!(Tuple::key_of(&result), k, "{kinds:?} {slots:?}");
                assert_eq!(result.as_numeric().map(f64::to_bits), Some(value.to_bits()));
                assert_eq!(
                    result.field_mask,
                    rqe_core::RS_FIELDMASK_ALL,
                    "the mask is untouched"
                );
            }
        }
    }

    #[test]
    fn a_record_extends_the_numeric_layout() {
        for kinds in SHAPES {
            let slots = &combinations(kinds)[3];
            let prepared = stored(slots);
            let value = prepared.key().first_numeric().unwrap_or(0.0);
            let tuple = encode(prepared, 7);
            let mut numeric = Cursor::new(Vec::new());
            Numeric::encode_prepared(
                &mut numeric,
                NumericDelta::from_u64(7).unwrap(),
                Numeric::prepare(value),
            )
            .unwrap();
            assert!(tuple.starts_with(&numeric.into_inner()), "{kinds:?}");
        }
    }

    #[test]
    fn a_record_is_small() {
        // Header, delta, shape, and a one-byte ordinal.
        let k = key(&[Slot::Tag(3)]);
        assert_eq!(encode(PreparedTuple::new(false, k), 1).len(), 1 + 1 + 1 + 1);
        // A second NUMERIC slot is its 8 key bytes.
        let two = key(&[Slot::Numeric(0.0), Slot::Numeric(9.5)]);
        let one = key(&[Slot::Numeric(0.0)]);
        assert_eq!(
            encode(PreparedTuple::new(false, two), 1).len(),
            encode(PreparedTuple::new(false, one), 1).len() + 8
        );
    }

    #[test]
    fn a_compression_decision_carries_over() {
        // Whatever the compressing encoder decided, the key a record rebuilds holds the
        // value as stored.
        for kinds in SHAPES.iter().filter(|k| k.contains(&N)) {
            for value in [0.1, 1.5, -2.25, 1e10 + 0.3] {
                let slots: Vec<_> = kinds
                    .iter()
                    .map(|&k| match k {
                        T => Slot::Tag(2),
                        N => Slot::Numeric(value),
                    })
                    .collect();
                let prepared = PreparedTuple::new(true, key(&slots));
                let k = prepared.key();
                let stored = NumericFloatCompression::prepare(value).stored_value().get();
                assert_eq!(k.first_numeric(), Some(stored));
                let bytes = encode(prepared, 1);
                let result = decode(&bytes, 0).unwrap();
                assert_eq!(Tuple::key_of(&result), k, "{kinds:?}");
                assert_eq!(result.as_numeric(), Some(stored));
            }
        }
    }

    #[test]
    fn re_encoding_a_decoded_record_gives_the_same_bytes() {
        for kinds in SHAPES {
            for slots in combinations(kinds).iter().step_by(17) {
                let bytes = encode(stored(slots), 3);
                let result = decode(&bytes, 100).unwrap();
                let mut again = Cursor::new(Vec::new());
                Tuple::encode(&mut again, NumericDelta::from_u64(3).unwrap(), &result).unwrap();
                assert_eq!(again.into_inner(), bytes, "{kinds:?} {slots:?}");
            }
        }
    }

    #[test]
    fn re_encoding_keeps_the_value_when_the_bytes_change() {
        // Float compression stores this as `3.0f32`, which a plain re-encode writes as the
        // integer 3: other bytes, same value.
        let value = 2.999999999;
        let prepared = PreparedTuple::new(true, key(&[Slot::Tag(1), Slot::Numeric(value)]));
        let bytes = encode(prepared, 3);
        let result = decode(&bytes, 100).unwrap();
        let mut again = Cursor::new(Vec::new());
        Tuple::encode(&mut again, NumericDelta::from_u64(3).unwrap(), &result).unwrap();
        let again = again.into_inner();
        assert_ne!(again, bytes);
        let reread = decode(&again, 100).unwrap();
        assert_eq!(Tuple::key_of(&reread), prepared.key());
        assert_eq!(reread.as_numeric(), Some(3.0));
    }

    #[test]
    fn a_changed_value_is_the_one_the_key_reports() {
        let bytes = encode(stored(&[Slot::Tag(4), Slot::Numeric(1.5)]), 1);
        let mut result = decode(&bytes, 0).unwrap();
        *result.as_numeric_mut().unwrap() = 8.0;
        let k = Tuple::key_of(&result);
        assert_eq!(k.first_numeric(), Some(8.0));
        assert_eq!(k.slot(0), Slot::Tag(4));
        // Re-encoding writes the new value everywhere.
        let mut again = Cursor::new(Vec::new());
        Tuple::encode(&mut again, NumericDelta::from_u64(1).unwrap(), &result).unwrap();
        let again = again.into_inner();
        let reread = decode(&again, 0).unwrap();
        assert_eq!(Tuple::key_of(&reread), k);
    }

    #[test]
    fn only_a_numeric_result_can_be_decoded_into() {
        let bytes = encode(stored(&[Slot::Tag(4), Slot::Numeric(1.5)]), 1);
        for mut result in [
            RSIndexResult::build_metric(1.0).build(),
            RSIndexResult::build_virt().build(),
        ] {
            let err = Tuple::decode(&mut Cursor::new(&bytes[..]), 0, &mut result).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        }
    }

    #[test]
    fn a_malformed_record_is_an_error() {
        let k = key(&[Slot::Tag(70_000), Slot::Numeric(1.5), Slot::Numeric(2.5)]);
        let bytes = encode(PreparedTuple::new(false, k), 1);
        // Every truncation fails rather than reading past the end.
        for len in 0..bytes.len() {
            assert!(decode(&bytes[..len], 0).is_err(), "{len}");
        }
        let shape_at = encode(stored(&[Slot::Numeric(1.5)]), 1).len() - 1;
        for bad in [0u8, 1, u8::MAX, 0b1000_0000] {
            let mut wrong = bytes.clone();
            wrong[shape_at] = bad;
            assert!(decode(&wrong, 0).is_err(), "shape {bad}");
        }
        // An ordinal past a `u32`, in a varint of five bytes.
        let one = encode(stored(&[Slot::Tag(1)]), 1);
        let mut wide = one[..one.len() - 1].to_vec();
        wide.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0x1f]);
        assert!(decode(&wide, 0).is_err());
        // A varint that never ends.
        let mut endless = one[..one.len() - 1].to_vec();
        endless.extend_from_slice(&[0x80; 6]);
        assert!(decode(&endless, 0).is_err());
    }
}
