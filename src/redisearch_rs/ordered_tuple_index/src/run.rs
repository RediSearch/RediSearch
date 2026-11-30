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
use std::sync::atomic::{AtomicU32, Ordering};

use crate::gc::{Dead, Liveness};

use thin_vec::ThinVec;

/// A `(document ID, order-preserving encoding of the final value)` pair.
///
/// The value is zero for a run whose final component is part of its key (a tag).
pub type Entry = (u64, u64);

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

/// The next [`Leaf::generation`]. Shared by every index in the process, so two leaves never carry
/// the same one until the counter wraps, which takes about four billion leaf rewrites.
fn next_generation() -> u32 {
    static NEXT: AtomicU32 = AtomicU32::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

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

/// Up to about [`CHUNK`] entries of a [`Leaf`], in their own buffer so that changing one
/// re-encodes and moves only its own bytes.
#[derive(Clone, Debug)]
pub(crate) struct Chunk {
    /// The document of the chunk's first entry.
    pub(crate) first_doc: u64,
    pub(crate) len: u32,
    pub(crate) data: ThinVec<u8, u32>,
}

impl Chunk {
    fn encode(entries: &[Entry], values: bool) -> Self {
        let mut data = Vec::new();
        encode_chunk(&mut data, entries, values);
        Self {
            first_doc: entries[0].0,
            len: entries.len() as u32,
            data: ThinVec::from_slice(&data),
        }
    }

    fn decode(&self, values: bool, out: &mut Vec<Entry>) {
        decode_chunk(&self.data, values, out);
    }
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
    /// Names this leaf's contents as a garbage collection scan saw them, among every leaf that
    /// ever stood at its position in its run. Appends keep it, as they move no entry. Whatever
    /// removes or moves entries gives the leaf a new one.
    pub(crate) generation: u32,
    /// Never empty: an empty leaf is removed from its run.
    pub(crate) chunks: ThinVec<Chunk, u32>,
}

impl Leaf {
    /// `entries` must be nonempty and in document order.
    fn from_entries(entries: &[Entry], values: bool) -> Self {
        debug_assert!(!entries.is_empty() && entries.is_sorted_by_key(|e| e.0));
        let mut chunks = ThinVec::with_capacity(entries.len().div_ceil(CHUNK));
        for piece in entries.chunks(CHUNK) {
            chunks.push(Chunk::encode(piece, values));
        }
        Self {
            lo: entries.iter().map(|e| e.1).min().expect("nonempty"),
            hi: entries.iter().map(|e| e.1).max().expect("nonempty"),
            last: *entries.last().expect("nonempty"),
            len: entries.len() as u32,
            generation: next_generation(),
            chunks,
        }
    }

    fn decode(&self, chunk: usize, values: bool) -> Vec<Entry> {
        let mut out = Vec::with_capacity(self.chunks[chunk].len as usize);
        self.chunks[chunk].decode(values, &mut out);
        out
    }

    pub(crate) fn entries(&self, values: bool) -> Vec<Entry> {
        let mut out = Vec::with_capacity(self.len as usize);
        for chunk in &self.chunks {
            chunk.decode(values, &mut out);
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
        match entries.len() {
            0 => {
                self.chunks.remove(chunk);
            }
            n if n <= 2 * CHUNK => self.chunks[chunk] = Chunk::encode(entries, values),
            _ => {
                self.chunks.remove(chunk);
                for (i, piece) in entries.chunks(CHUNK).enumerate() {
                    self.chunks.insert(chunk + i, Chunk::encode(piece, values));
                }
            }
        }
    }

    /// Add an entry the leaf does not hold.
    fn insert(&mut self, entry: Entry, values: bool) {
        let (doc, value) = entry;
        self.lo = self.lo.min(value);
        self.hi = self.hi.max(value);
        self.len += 1;
        if doc >= self.last.0 {
            // The common case: documents are indexed in increasing ID order.
            let last = self.chunks.last_mut().expect("nonempty leaf");
            if last.len as usize >= CHUNK {
                self.chunks.push(Chunk::encode(&[entry], values));
            } else {
                let mut encoded = Vec::with_capacity(10);
                put_varint(&mut encoded, doc - self.last.0);
                if values {
                    put_number(&mut encoded, value);
                }
                last.data.extend_from_slice(&encoded);
                last.len += 1;
            }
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
        self.replace_chunk(chunk, &entries, values);
    }

    /// The first and last document of the leaf's entries, or `None` for an empty leaf.
    pub(crate) fn doc_span(&self) -> Option<(u64, u64)> {
        Some((self.chunks.first()?.first_doc, self.last.0))
    }

    /// The entries `live` reports gone, sorted. Skips every chunk that `live` rules clean without
    /// decoding it.
    pub(crate) fn dead_entries(&self, live: &impl Liveness, values: bool) -> Vec<Entry> {
        let mut dead = Vec::new();
        let mut scratch = Vec::new();
        for (i, chunk) in self.chunks.iter().enumerate() {
            let upper = self.chunks.get(i + 1).map_or(self.last.0, |c| c.first_doc);
            if !live.any_gone(chunk.first_doc, upper) {
                continue;
            }
            scratch.clear();
            chunk.decode(values, &mut scratch);
            dead.extend(scratch.iter().filter(|e| !live.exists(e.0)));
        }
        dead.sort_unstable();
        dead
    }

    /// Remove every entry of `dead`, which is sorted, that the leaf holds, and return how many
    /// it held. Re-encodes only the chunks that held one.
    pub(crate) fn remove_dead(&mut self, dead: &[Entry], values: bool) -> usize {
        let mut removed = 0;
        let mut scratch = Vec::new();
        let mut chunk = self.chunks.len();
        while chunk > 0 {
            chunk -= 1;
            // A document with several values can straddle into the chunk before the one its
            // first entry sits in, so the span is closed at the next chunk's first document.
            let first = self.chunks[chunk].first_doc;
            let upper = self
                .chunks
                .get(chunk + 1)
                .map_or(self.last.0, |c| c.first_doc);
            let at = dead.partition_point(|e| e.0 < first);
            if dead.get(at).is_none_or(|e| e.0 > upper) {
                continue;
            }
            scratch.clear();
            self.chunks[chunk].decode(values, &mut scratch);
            let before = scratch.len();
            scratch.retain(|e| dead.binary_search(e).is_err());
            if scratch.len() == before {
                continue;
            }
            removed += before - scratch.len();
            self.replace_chunk(chunk, &scratch, values);
        }
        if removed > 0 {
            self.len -= removed as u32;
            self.generation = next_generation();
            if self.len > 0 {
                let last = self.chunks.len() - 1;
                self.last = *self.decode(last, values).last().expect("nonempty chunk");
            }
        }
        removed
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

    pub(crate) fn inline(entries: &[Entry], values: bool) -> Self {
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
}

/// Merge leaf `i` with the smaller neighbour that it fits with in half a leaf, if any. Returns
/// the position of the merged leaf.
fn merge_with_neighbour(
    leaves: &mut ThinVec<Arc<Leaf>, u32>,
    i: usize,
    values: bool,
) -> Option<usize> {
    let fits = |j: usize| leaves[i].len + leaves[j].len <= (LEAF_MAX / 2) as u32;
    let neighbour = [i.checked_sub(1), Some(i + 1)]
        .into_iter()
        .flatten()
        .filter(|&j| j < leaves.len() && fits(j))
        .min_by_key(|&j| leaves[j].len)?;
    let (a, b) = (i.min(neighbour), i.max(neighbour));
    leaves[a] = Arc::new(Leaf::merged(&leaves[a], &leaves[b], values));
    leaves.remove(b);
    Some(a)
}

impl Run {
    /// A single leaf this small turns back into an inline run, and an empty run is the empty
    /// inline run.
    fn demote_if_small(&mut self, values: bool) {
        match self {
            Self::Leaves(leaves) => match leaves.as_slice() {
                [] => *self = Self::new(),
                [only] if only.len as usize <= INLINE_DEMOTE => {
                    *self = Self::inline(&only.entries(values), values);
                }
                _ => {}
            },
            Self::Inline(_) => {}
        }
    }

    /// Drop emptied leaves, merge the ones that shrank below [`LEAF_MERGE_BELOW`], and demote a
    /// run that is down to one small leaf, as [`remove`](Self::remove) does after each entry.
    fn rebalance(&mut self, values: bool) {
        let Self::Leaves(leaves) = self else {
            return;
        };
        leaves.retain(|leaf| leaf.len > 0);
        let mut i = 0;
        while i < leaves.len() {
            if (leaves[i].len as usize) < LEAF_MERGE_BELOW
                && let Some(merged) = merge_with_neighbour(leaves, i, values)
            {
                // The merged leaf may still be small, and its new neighbour may fit.
                i = merged;
            } else {
                i += 1;
            }
        }
        self.demote_if_small(values);
    }

    /// Remove the entries a garbage collection scan found dead, and return how many were removed
    /// and how many leaves were skipped because they changed since the scan.
    pub(crate) fn remove_dead(&mut self, dead: &Dead, values: bool) -> Removed {
        let mut out = Removed::default();
        match (&mut *self, dead) {
            (Self::Inline(bytes), Dead::Inline(dead)) => {
                let mut entries = Vec::with_capacity(INLINE_MAX);
                decode_chunk(bytes, values, &mut entries);
                let before = entries.len();
                let mut dead = dead.clone();
                dead.sort_unstable();
                entries.retain(|e| dead.binary_search(e).is_err());
                out.entries = before - entries.len();
                if out.entries > 0 {
                    *self = Self::inline(&entries, values);
                }
            }
            (Self::Leaves(leaves), Dead::Leaves(found)) => {
                for target in found {
                    let current = leaves
                        .get_mut(target.index as usize)
                        .filter(|leaf| leaf.generation == target.generation);
                    let Some(leaf) = current else {
                        out.stale += 1;
                        continue;
                    };
                    let mut dead = target.entries.clone();
                    dead.sort_unstable();
                    out.entries += Arc::make_mut(leaf).remove_dead(&dead, values);
                }
                if out.entries > 0 {
                    self.rebalance(values);
                }
            }
            // The run was promoted or demoted since the scan, which moved its entries.
            _ => out.stale += 1,
        }
        out
    }
}

/// What [`Run::remove_dead`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Removed {
    pub(crate) entries: usize,
    /// Scanned leaves, or one inline run, that no longer matched what the scan saw.
    pub(crate) stale: usize,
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
