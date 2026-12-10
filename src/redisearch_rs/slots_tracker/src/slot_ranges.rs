/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Slot-range wire encoding and membership without normalization or cluster bounds.

use crate::SlotRange;
use zerocopy::IntoBytes;

/// Returns the size of a little-endian count followed by `count` endpoint pairs.
pub const fn serialized_size(count: u32) -> usize {
    size_of::<u32>() + count as usize * size_of::<SlotRange>()
}

/// Encodes ranges in their original order, including empty or reversed ranges.
///
/// # Panics
///
/// Panics if the number of ranges exceeds [`u32::MAX`].
pub fn serialize(ranges: &[SlotRange]) -> Box<[u8]> {
    let count = u32::try_from(ranges.len()).expect("range count must fit in u32");
    let payload = ranges.as_bytes();
    let mut bytes = Vec::with_capacity(size_of::<u32>() + payload.len());
    bytes.extend_from_slice(&count.to_le_bytes());
    bytes.extend(payload.iter().copied());
    #[cfg(target_endian = "big")]
    for endpoint in bytes[4..].chunks_exact_mut(2) {
        endpoint.reverse();
    }
    bytes.into_boxed_slice()
}

/// Decodes exactly the declared number of ranges, or returns [`None`] for malformed bytes.
///
/// An empty array is a successful decode with no ranges. Endpoint order and values are preserved.
pub fn deserialize(bytes: &[u8]) -> Option<impl ExactSizeIterator<Item = SlotRange> + '_> {
    let (header, payload) = bytes.split_first_chunk::<4>()?;
    let count = u32::from_le_bytes(*header);
    if bytes.len() != serialized_size(count) {
        return None;
    }
    Some(
        payload
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&[a, b, c, d]| SlotRange {
                start: u16::from_le_bytes([a, b]),
                end: u16::from_le_bytes([c, d]),
            }),
    )
}

/// Returns whether any range includes `slot`, including either endpoint.
pub fn contains_slot(ranges: &[SlotRange], slot: u16) -> bool {
    // Bounded branch-free batches permit vectorization without scanning past every match.
    let (chunks, tail) = ranges.as_chunks::<8>();
    chunks.iter().any(|chunk| {
        chunk.iter().fold(false, |found, r| {
            found | ((r.start <= slot) & (slot <= r.end))
        })
    }) || tail.iter().any(|r| (r.start <= slot) & (slot <= r.end))
}
