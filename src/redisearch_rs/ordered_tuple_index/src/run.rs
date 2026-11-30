/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The postings of one complete prefix: `(document, final value)` pairs kept in document order.
//!
//! A [`Run`] with few pairs is a single inline byte string, so a sparsely populated prefix costs
//! one small allocation. A larger run is partitioned by value into [`Leaf`]s, each encoded in
//! document order in [`CHUNK`]-entry chunks that can be decoded independently. Leaves are shared
//! through [`Arc`] and are only ever changed through [`Arc::make_mut`]: a reader that cloned a
//! leaf keeps an immutable snapshot, and a writer copies a leaf only while a reader holds it.

use std::ops::Range;
use std::sync::Arc;

use thin_vec::ThinVec;

/// A `(document ID, order-preserving encoding of the final value)` pair.
///
/// The value is zero for a run whose final component is part of its key (a tag).
pub(crate) type Entry = (u64, u64);

/// The most entries an inline run holds before it becomes a [`Leaf`].
pub(crate) const INLINE_MAX: usize = 16;
/// A single leaf this small turns back into an inline run.
const INLINE_DEMOTE: usize = INLINE_MAX / 2;
/// Entries per independently decodable chunk of a leaf, the unit a seek lands on.
pub(crate) const CHUNK: usize = 64;
/// A leaf with more entries splits in two at its median value.
pub(crate) const LEAF_MAX: usize = 2048;
/// A leaf that shrinks below this merges with a neighbour, when the two fit in half a leaf.
pub(crate) const LEAF_MERGE_BELOW: usize = LEAF_MAX / 8;

pub(crate) fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

#[inline]
pub(crate) fn take_varint(data: &[u8], pos: &mut usize) -> u64 {
    let mut value = 0;
    let mut shift = 0;
    loop {
        let byte = data[*pos];
        *pos += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return value;
        }
        shift += 7;
    }
}

/// Append an encoded number without its trailing run of `00` or `FF` bytes, which integral values
/// leave after the order transformation. Lossless.
pub(crate) fn put_number(out: &mut Vec<u8>, value: u64) {
    let bytes = value.to_be_bytes();
    let fill = if bytes[7] == 0xff { 0xff } else { 0 };
    let used = bytes.iter().rposition(|b| *b != fill).map_or(0, |i| i + 1);
    out.push(used as u8 | (fill & 0x80));
    out.extend_from_slice(&bytes[..used]);
}

#[inline]
pub(crate) fn take_number(data: &[u8], pos: &mut usize) -> u64 {
    let header = data[*pos];
    let used = usize::from(header & 0x7f);
    let mut bytes = [if header & 0x80 != 0 { 0xff } else { 0 }; 8];
    bytes[..used].copy_from_slice(&data[*pos + 1..*pos + 1 + used]);
    *pos += 1 + used;
    u64::from_be_bytes(bytes)
}

/// Encode `entries` as one chunk: the first document absolute, the rest as deltas.
fn encode_chunk(out: &mut Vec<u8>, entries: &[Entry], values: bool) {
    let mut prev = 0;
    for &(doc, value) in entries {
        put_varint(out, doc - prev);
        prev = doc;
        if values {
            put_number(out, value);
        }
    }
}

fn decode_chunk(data: &[u8], values: bool, out: &mut Vec<Entry>) {
    let mut pos = 0;
    let mut prev = 0;
    while pos < data.len() {
        let doc = prev + take_varint(data, &mut pos);
        prev = doc;
        let value = if values {
            take_number(data, &mut pos)
        } else {
            0
        };
        out.push((doc, value));
    }
}

/// Where one chunk of a [`Leaf`] starts.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Chunk {
    /// The document of the chunk's first entry.
    pub(crate) first_doc: u64,
    /// The byte offset of the chunk in [`Leaf::data`].
    pub(crate) offset: u32,
    pub(crate) len: u32,
}

/// Entries in document order, then in no particular value order within one document.
///
/// `lo..=hi` bounds every value. Removals leave the bounds conservative rather than rescanning.
#[derive(Clone, Debug)]
pub(crate) struct Leaf {
    pub(crate) lo: u64,
    pub(crate) hi: u64,
    /// The entry encoded last, which an append extends.
    pub(crate) last: Entry,
    pub(crate) len: u32,
    pub(crate) data: ThinVec<u8, u32>,
    /// Never empty: an empty leaf is removed from its run.
    pub(crate) chunks: ThinVec<Chunk, u32>,
}

impl Leaf {
    /// `entries` must be nonempty and in document order.
    fn from_entries(entries: &[Entry], values: bool) -> Self {
        debug_assert!(!entries.is_empty() && entries.is_sorted_by_key(|e| e.0));
        let mut data = Vec::new();
        let mut chunks = ThinVec::with_capacity(entries.len().div_ceil(CHUNK));
        for piece in entries.chunks(CHUNK) {
            chunks.push(Chunk {
                first_doc: piece[0].0,
                offset: data.len() as u32,
                len: piece.len() as u32,
            });
            encode_chunk(&mut data, piece, values);
        }
        Self {
            lo: entries.iter().map(|e| e.1).min().expect("nonempty"),
            hi: entries.iter().map(|e| e.1).max().expect("nonempty"),
            last: *entries.last().expect("nonempty"),
            len: entries.len() as u32,
            data: ThinVec::from_slice(&data),
            chunks,
        }
    }

    pub(crate) fn chunk_range(&self, chunk: usize) -> Range<usize> {
        let start = self.chunks[chunk].offset as usize;
        let end = self
            .chunks
            .get(chunk + 1)
            .map_or(self.data.len(), |next| next.offset as usize);
        start..end
    }

    fn decode(&self, chunk: usize, values: bool) -> Vec<Entry> {
        let mut out = Vec::with_capacity(self.chunks[chunk].len as usize);
        decode_chunk(&self.data[self.chunk_range(chunk)], values, &mut out);
        out
    }

    pub(crate) fn entries(&self, values: bool) -> Vec<Entry> {
        let mut out = Vec::with_capacity(self.len as usize);
        for chunk in 0..self.chunks.len() {
            decode_chunk(&self.data[self.chunk_range(chunk)], values, &mut out);
        }
        out
    }

    /// The chunks that may hold entries of `doc`. A document with several values can straddle
    /// a chunk boundary.
    fn span(&self, doc: u64) -> Range<usize> {
        let start = self
            .chunks
            .partition_point(|c| c.first_doc < doc)
            .saturating_sub(1);
        let end = self.chunks.partition_point(|c| c.first_doc <= doc);
        start..end.max(start + 1)
    }

    fn contains(&self, entry: Entry, values: bool) -> bool {
        entry.0 <= self.last.0
            && self
                .span(entry.0)
                .any(|chunk| self.decode(chunk, values).contains(&entry))
    }

    /// Re-encode chunk `chunk` from `entries`, dropping it when they are empty and splitting it
    /// when they have grown past two chunks.
    fn replace_chunk(&mut self, chunk: usize, entries: &[Entry], values: bool) {
        let range = self.chunk_range(chunk);
        let piece_len = if entries.len() > 2 * CHUNK {
            CHUNK
        } else {
            entries.len().max(1)
        };
        let mut encoded = Vec::new();
        let mut pieces = Vec::new();
        for piece in entries.chunks(piece_len) {
            pieces.push(Chunk {
                first_doc: piece[0].0,
                offset: (range.start + encoded.len()) as u32,
                len: piece.len() as u32,
            });
            encode_chunk(&mut encoded, piece, values);
        }
        let mut data = ThinVec::with_capacity(self.data.len() - range.len() + encoded.len());
        data.extend_from_slice(&self.data[..range.start]);
        data.extend_from_slice(&encoded);
        data.extend_from_slice(&self.data[range.end..]);
        self.data = data;

        let shift = |offset: u32| (offset as usize + encoded.len() - range.len()) as u32;
        let mut chunks = ThinVec::with_capacity(self.chunks.len() + pieces.len() - 1);
        chunks.extend_from_slice(&self.chunks[..chunk]);
        for piece in pieces {
            chunks.push(piece);
        }
        for next in &self.chunks[chunk + 1..] {
            chunks.push(Chunk {
                offset: shift(next.offset),
                ..*next
            });
        }
        self.chunks = chunks;
    }

    /// Add an entry the leaf does not hold.
    fn insert(&mut self, entry: Entry, values: bool) {
        let (doc, value) = entry;
        self.lo = self.lo.min(value);
        self.hi = self.hi.max(value);
        self.len += 1;
        if doc >= self.last.0 {
            // The common case: documents are indexed in increasing ID order.
            let mut encoded = Vec::with_capacity(10);
            let last = self.chunks.last_mut().expect("nonempty leaf");
            if last.len as usize >= CHUNK {
                encode_chunk(&mut encoded, &[entry], values);
                let offset = self.data.len() as u32;
                self.chunks.push(Chunk {
                    first_doc: doc,
                    offset,
                    len: 1,
                });
            } else {
                put_varint(&mut encoded, doc - self.last.0);
                if values {
                    put_number(&mut encoded, value);
                }
                last.len += 1;
            }
            self.data.extend_from_slice(&encoded);
            self.last = entry;
            return;
        }
        let chunk = self
            .chunks
            .partition_point(|c| c.first_doc <= doc)
            .saturating_sub(1);
        let mut entries = self.decode(chunk, values);
        let at = entries.partition_point(|e| e.0 <= doc);
        entries.insert(at, entry);
        self.chunks[chunk].first_doc = entries[0].0;
        self.chunks[chunk].len = entries.len() as u32;
        self.replace_chunk(chunk, &entries, values);
    }

    /// Remove `entry`, returning whether the leaf held it.
    fn remove(&mut self, entry: Entry, values: bool) -> bool {
        if entry.0 > self.last.0 {
            return false;
        }
        for chunk in self.span(entry.0) {
            let mut entries = self.decode(chunk, values);
            let Some(i) = entries.iter().position(|e| *e == entry) else {
                continue;
            };
            entries.remove(i);
            if let Some(first) = entries.first() {
                self.chunks[chunk].first_doc = first.0;
            }
            self.chunks[chunk].len = entries.len() as u32;
            self.replace_chunk(chunk, &entries, values);
            self.len -= 1;
            if entry == self.last && self.len > 0 {
                let last = self.chunks.len() - 1;
                self.last = *self.decode(last, values).last().expect("nonempty chunk");
            }
            return true;
        }
        false
    }

    /// Two nonempty leaves, at the median value when the values differ and otherwise at the
    /// middle entry.
    fn split(&self, values: bool) -> (Self, Self) {
        let entries = self.entries(values);
        let halves = || {
            let (left, right) = entries.split_at(entries.len() / 2);
            (left.to_vec(), right.to_vec())
        };
        let (left, right) = if values {
            let mut sorted: Vec<u64> = entries.iter().map(|e| e.1).collect();
            let mid = sorted.len() / 2;
            let median = *sorted.select_nth_unstable(mid).1;
            let below = |inclusive: bool| -> (Vec<Entry>, Vec<Entry>) {
                entries
                    .iter()
                    .partition(|e| e.1 < median || (inclusive && e.1 == median))
            };
            match below(false) {
                (left, right) if !left.is_empty() => (left, right),
                _ => match below(true) {
                    (left, right) if !right.is_empty() => (left, right),
                    _ => halves(),
                },
            }
        } else {
            halves()
        };
        (
            Self::from_entries(&left, values),
            Self::from_entries(&right, values),
        )
    }

    fn merged(a: &Self, b: &Self, values: bool) -> Self {
        let mut entries = a.entries(values);
        entries.extend(b.entries(values));
        // Stable, so each document keeps its entries' relative order.
        entries.sort_by_key(|e| e.0);
        Self::from_entries(&entries, values)
    }
}

/// The postings of one complete prefix.
#[derive(Debug)]
pub(crate) enum Run {
    /// At most [`INLINE_MAX`] entries, encoded as one chunk.
    Inline(ThinVec<u8, u16>),
    /// Leaves ordered by [`Leaf::lo`]. Their value ranges overlap only where a leaf holding a
    /// single value had to split by position.
    Leaves(ThinVec<Arc<Leaf>, u32>),
}

impl Run {
    pub(crate) const fn new() -> Self {
        Self::Inline(ThinVec::new())
    }

    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Inline(bytes) => bytes.is_empty(),
            Self::Leaves(leaves) => leaves.is_empty(),
        }
    }

    pub(crate) fn decode_inline(bytes: &[u8], values: bool, out: &mut Vec<Entry>) {
        decode_chunk(bytes, values, out);
    }

    fn inline(entries: &[Entry], values: bool) -> Self {
        let mut bytes = Vec::new();
        encode_chunk(&mut bytes, entries, values);
        Self::Inline(ThinVec::from_slice(&bytes))
    }

    /// Add `entry`, returning `false` when the run already holds it.
    pub(crate) fn insert(&mut self, entry: Entry, values: bool) -> bool {
        match self {
            Self::Inline(bytes) => {
                let mut entries = Vec::with_capacity(INLINE_MAX + 1);
                decode_chunk(bytes, values, &mut entries);
                if entries.contains(&entry) {
                    return false;
                }
                let at = entries.partition_point(|e| e.0 <= entry.0);
                entries.insert(at, entry);
                *self = if entries.len() > INLINE_MAX {
                    let mut leaves = ThinVec::with_capacity(1);
                    leaves.push(Arc::new(Leaf::from_entries(&entries, values)));
                    Self::Leaves(leaves)
                } else {
                    Self::inline(&entries, values)
                };
                true
            }
            Self::Leaves(leaves) => {
                let value = entry.1;
                if leaves
                    .iter()
                    .any(|l| l.lo <= value && value <= l.hi && l.contains(entry, values))
                {
                    return false;
                }
                let i = leaves.partition_point(|l| l.lo <= value).saturating_sub(1);
                let leaf = Arc::make_mut(&mut leaves[i]);
                leaf.insert(entry, values);
                if leaf.len as usize > LEAF_MAX {
                    let (left, right) = leaf.split(values);
                    leaves[i] = Arc::new(left);
                    leaves.insert(i + 1, Arc::new(right));
                }
                true
            }
        }
    }

    /// Remove `entry`, returning whether the run held it.
    pub(crate) fn remove(&mut self, entry: Entry, values: bool) -> bool {
        match self {
            Self::Inline(bytes) => {
                let mut entries = Vec::with_capacity(INLINE_MAX);
                decode_chunk(bytes, values, &mut entries);
                let Some(i) = entries.iter().position(|e| *e == entry) else {
                    return false;
                };
                entries.remove(i);
                *self = Self::inline(&entries, values);
                true
            }
            Self::Leaves(leaves) => {
                let value = entry.1;
                // Check before `make_mut`, which would copy a leaf a reader holds.
                let Some(i) = leaves
                    .iter()
                    .position(|l| l.lo <= value && value <= l.hi && l.contains(entry, values))
                else {
                    return false;
                };
                let leaf = Arc::make_mut(&mut leaves[i]);
                let removed = leaf.remove(entry, values);
                debug_assert!(removed);
                if leaf.len == 0 {
                    leaves.remove(i);
                } else if (leaf.len as usize) < LEAF_MERGE_BELOW {
                    let fits = |j: usize| leaves[i].len + leaves[j].len <= (LEAF_MAX / 2) as u32;
                    let neighbour = [i.checked_sub(1), Some(i + 1)]
                        .into_iter()
                        .flatten()
                        .filter(|&j| j < leaves.len() && fits(j))
                        .min_by_key(|&j| leaves[j].len);
                    if let Some(j) = neighbour {
                        let (a, b) = (i.min(j), i.max(j));
                        leaves[a] = Arc::new(Leaf::merged(&leaves[a], &leaves[b], values));
                        leaves.remove(b);
                    }
                }
                match leaves.as_slice() {
                    [] => *self = Self::new(),
                    [only] if only.len as usize <= INLINE_DEMOTE => {
                        *self = Self::inline(&only.entries(values), values);
                    }
                    _ => {}
                }
                true
            }
        }
    }
}

#[cfg(test)]
impl Run {
    /// The entry count of each leaf, or `None` for an inline run.
    pub(crate) fn leaf_sizes(&self) -> Option<Vec<usize>> {
        match self {
            Self::Inline(_) => None,
            Self::Leaves(leaves) => Some(leaves.iter().map(|l| l.len as usize).collect()),
        }
    }

    pub(crate) fn entries(&self, values: bool) -> Vec<Entry> {
        match self {
            Self::Inline(bytes) => {
                let mut out = Vec::new();
                decode_chunk(bytes, values, &mut out);
                out
            }
            Self::Leaves(leaves) => leaves.iter().flat_map(|l| l.entries(values)).collect(),
        }
    }
}
