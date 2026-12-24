/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::io::{Cursor, Seek, SeekFrom, Write};

use qint::{qint_decode, qint_encode};
use varint::VarintEncode;

use crate::{Decoder, Encoder, TermDecoder};
use index_result::{RSIndexResult, RSOffsetSlice};
use rqe_core::{DocId, FieldMask};

/// Encode and decode the delta, frequency, field mask and offsets of a term record.
///
/// This encoder supports field masks fitting in a `u32`.
/// Use [`FullWide`] for `u128` field masks.
///
/// The delta, frequency, field mask and offsets lengths are encoded using [qint encoding](qint).
///
/// The offsets themselves are then written directly.
///
/// This encoder only supports delta values that fit in a `u32`.
#[derive(Debug)]
pub struct Full;

/// Return a slice of the offsets vector from a term record.
///
/// # Safety
///
/// record must have `result_type` set to `RSResultType::Term`.
#[inline(always)]
pub const fn offsets<'a>(record: &'a RSIndexResult) -> &'a [u8] {
    // SAFETY: caller ensured the proper result_type.
    let term = record.as_term().unwrap();

    term.offsets()
}

impl Encoder for Full {
    type Delta = u32;

    fn encode<W: Write + Seek>(
        mut writer: W,
        delta: Self::Delta,
        record: &RSIndexResult,
    ) -> std::io::Result<usize> {
        assert!(record.is_term());

        let field_mask = record
                .field_mask
                .try_into()
                .expect("Need to use the wide variant of the Full encoder to support field masks bigger than u32");

        let offsets = offsets(record);
        let offsets_sz = offsets.len() as u32;

        let mut bytes_written =
            qint_encode(&mut writer, [delta, record.freq, field_mask, offsets_sz])?;

        bytes_written += writer.write(offsets)?;

        Ok(bytes_written)
    }
}

/// Create a [`RSIndexResult`] from the given parameters and read its offsets from the reader.
///
/// # Safety
///
/// 1. `result.is_term()` must be true when this function is called.
#[inline(always)]
pub fn decode_term_record_offsets<'index>(
    cursor: &mut Cursor<&'index [u8]>,
    base: DocId,
    delta: u32,
    field_mask: FieldMask,
    freq: u32,
    offsets_sz: u32,
    result: &mut RSIndexResult<'index>,
) -> std::io::Result<()> {
    // borrow the offsets vector from the cursor
    let start = cursor.position() as usize;
    let end = start + offsets_sz as usize;
    let offsets = {
        let buf = cursor.get_ref();
        if end > buf.len() {
            // record wrongly claims to have `offsets_sz` offsets but the actual array is shorter.
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "offsets vector is too short",
            ));
        }
        // SAFETY: We just checked that `end` is in bound.
        let sub_slice = unsafe { buf.get_unchecked(start..end) };
        RSOffsetSlice::from_slice(sub_slice)
    };

    cursor.set_position(end as u64);

    result.doc_id = base + delta as DocId;
    result.field_mask = field_mask;
    result.freq = freq;

    // SAFETY: caller must ensure `result` is a term record.
    let term = unsafe { result.as_term_unchecked_mut() };
    term.set_offsets(offsets);

    Ok(())
}

impl Decoder for Full {
    #[inline(always)]
    fn decode<'index>(
        cursor: &mut Cursor<&'index [u8]>,
        base: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<()> {
        let (decoded_values, _bytes_consumed) = qint_decode::<4, _>(cursor)?;
        let [delta, freq, field_mask, offsets_sz] = decoded_values;

        decode_term_record_offsets(
            cursor,
            base,
            delta,
            field_mask as FieldMask,
            freq,
            offsets_sz,
            result,
        )
    }

    fn base_result<'index>() -> RSIndexResult<'index> {
        RSIndexResult::build_term().build()
    }

    const PEEKS_DELTA: bool = true;

    /// A record is four qint values, the delta, frequency, field mask and offsets size, then
    /// the offsets. The leading byte holds each value's length minus one, two bits apiece.
    #[inline(always)]
    fn peek_delta(mut next: &[u8], hops: usize) -> Option<u64> {
        let mut total = 0;
        for hop in 0..=hops {
            let (&leading, rest) = next.split_first()?;
            let len = |i: usize| ((leading >> (2 * i)) & 0b11) as usize + 1;
            // One fixed-width load masked down to the value's length, where a copy of a length
            // only known at run time would stall the load that follows it.
            let value = |at: usize, len: usize| {
                let word = u32::from_le_bytes(*rest.get(at..)?.first_chunk()?);
                Some(u64::from(word & (u32::MAX >> (32 - 8 * len))))
            };
            total += value(0, len(0))?;
            if hop == hops {
                break;
            }
            let offsets_size_at = len(0) + len(1) + len(2);
            let offsets_size = value(offsets_size_at, len(3))? as usize;
            next = rest.get(offsets_size_at + len(3) + offsets_size..)?;
        }
        Some(total)
    }

    #[inline(always)]
    fn seek<'index>(
        cursor: &mut Cursor<&'index [u8]>,
        mut base: DocId,
        target: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<Option<u16>> {
        let mut skipped: u16 = 0;
        let (freq, field_mask, offsets_sz) = loop {
            let [delta, freq, field_mask, offsets_sz] = match qint_decode::<4, _>(cursor) {
                Ok((decoded_values, _bytes_consumed)) => decoded_values,
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };

            base += delta as DocId;

            if base >= target {
                break (freq, field_mask as FieldMask, offsets_sz);
            }
            skipped += 1;

            // Skip offsets
            cursor.seek(SeekFrom::Current(offsets_sz as i64))?;
        };

        decode_term_record_offsets(
            cursor,
            base,
            0,
            field_mask as FieldMask,
            freq,
            offsets_sz,
            result,
        )?;
        Ok(Some(skipped))
    }
}

/// Encode and decode the delta, frequency, field mask and offsets of a term record.
///
/// This encoder supports larger field masks fitting in a `u128`.
/// Use [`Full`] for `u32` field masks.
///
/// The delta, frequency, and offsets lengths are encoded using [qint encoding](qint).
/// The field mask is then encoded using [varint encoding](varint).
///
/// The offsets themselves are then written directly.
///
/// This encoder only supports delta values that fit in a `u32`.
#[derive(Debug)]
pub struct FullWide;

impl Encoder for FullWide {
    type Delta = u32;

    fn encode<W: Write + Seek>(
        mut writer: W,
        delta: Self::Delta,
        record: &RSIndexResult,
    ) -> std::io::Result<usize> {
        assert!(record.is_term());

        let offsets = offsets(record);
        let offsets_sz = offsets.len() as u32;

        let mut bytes_written = qint_encode(&mut writer, [delta, record.freq, offsets_sz])?;
        bytes_written += record.field_mask.write_as_varint(&mut writer)?;

        bytes_written += writer.write(offsets)?;

        Ok(bytes_written)
    }
}

impl Decoder for FullWide {
    #[inline(always)]
    fn decode<'index>(
        cursor: &mut Cursor<&'index [u8]>,
        base: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<()> {
        let (decoded_values, _bytes_consumed) = qint_decode::<3, _>(cursor)?;
        let [delta, freq, offsets_sz] = decoded_values;
        let field_mask = FieldMask::read_as_varint(cursor)?;

        decode_term_record_offsets(cursor, base, delta, field_mask, freq, offsets_sz, result)
    }

    fn base_result<'index>() -> RSIndexResult<'index> {
        RSIndexResult::build_term().build()
    }

    #[inline(always)]
    fn seek<'index>(
        cursor: &mut Cursor<&'index [u8]>,
        mut base: DocId,
        target: DocId,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<Option<u16>> {
        let mut skipped: u16 = 0;
        let (freq, field_mask, offsets_sz) = loop {
            let [delta, freq, offsets_sz] = match qint_decode::<3, _>(cursor) {
                Ok((decoded_values, _bytes_consumed)) => decoded_values,
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            let field_mask = FieldMask::read_as_varint(cursor)?;

            base += delta as DocId;

            if base >= target {
                break (freq, field_mask, offsets_sz);
            }
            skipped += 1;

            // Skip offsets
            cursor.seek(SeekFrom::Current(offsets_sz as i64))?;
        };

        decode_term_record_offsets(cursor, base, 0, field_mask, freq, offsets_sz, result)?;
        Ok(Some(skipped))
    }
}

impl TermDecoder for Full {}
impl TermDecoder for FullWide {}
