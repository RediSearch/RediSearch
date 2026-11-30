/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Lazy, document-ordered reading of the postings selected by a query.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use crate::run::{CHUNK, Entry, Leaf, Run, take_number, take_varint};
use crate::{NumericRange, decode_number};

/// Collects the postings of every selected group, then [builds](Self::build) one [`Stream`].
///
/// Selecting a leaf clones its [`Arc`] and decodes nothing. Inline runs and leaves of at most
/// one chunk are decoded on selection into a single shared, document-ordered list instead, so
/// a query fanning out over many sparse prefixes merges one list rather than one cursor each.
#[derive(Default)]
pub struct StreamBuilder {
    leaves: Vec<LeafCursor>,
    small: Vec<Entry>,
    estimate: usize,
    values: bool,
}

impl StreamBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add the entries of `run` within `range`.
    pub(crate) fn add_run(&mut self, run: &Run, range: NumericRange, values: bool) {
        self.values |= values;
        if range.is_empty() {
            return;
        }
        match run {
            Run::Inline(bytes) => {
                let start = self.small.len();
                Run::decode_inline(bytes, values, &mut self.small);
                self.keep_small_within(start, range);
            }
            Run::Leaves(leaves) => {
                for leaf in leaves {
                    if leaf.hi < range.lo || leaf.lo > range.hi {
                        continue;
                    }
                    if leaf.len as usize <= CHUNK {
                        let start = self.small.len();
                        self.small.extend(leaf.entries(values));
                        self.keep_small_within(start, range);
                        continue;
                    }
                    let whole = range.lo <= leaf.lo && leaf.hi <= range.hi;
                    self.estimate += if whole {
                        leaf.len as usize
                    } else {
                        estimate_overlap(leaf, range)
                    };
                    self.leaves.push(LeafCursor::new(
                        Arc::clone(leaf),
                        (!whole).then_some(range),
                        values,
                    ));
                }
            }
        }
    }

    fn keep_small_within(&mut self, start: usize, range: NumericRange) {
        let mut kept = start;
        for i in start..self.small.len() {
            if range.contains(self.small[i].1) {
                self.small[kept] = self.small[i];
                kept += 1;
            }
        }
        self.small.truncate(kept);
    }

    /// Position every cursor on its first matching entry.
    ///
    /// A boundary leaf may scan up to its whole length to find its first match, which is what
    /// lets [`Stream::is_empty`] answer exactly.
    pub fn build(mut self) -> Stream {
        let mut cursors = Vec::with_capacity(self.leaves.len() + 1);
        if !self.small.is_empty() {
            self.estimate += self.small.len();
            // Stable, so a document's entries keep the order their groups were selected in.
            self.small.sort_by_key(|e| e.0);
            cursors.push(Cursor::Owned {
                entries: self.small.into_boxed_slice(),
                at: 0,
            });
        }
        cursors.extend(self.leaves.into_iter().map(Cursor::Leaf));
        let mut stream = Stream {
            heap: BinaryHeap::with_capacity(cursors.len()),
            cursors,
            current: None,
            estimate: self.estimate,
            values: self.values,
        };
        stream.rewind();
        stream
    }
}

/// The matching entries of a boundary leaf, assuming values spread evenly over its bounds.
fn estimate_overlap(leaf: &Leaf, range: NumericRange) -> usize {
    let (lo, hi) = (decode_number(leaf.lo), decode_number(leaf.hi));
    let (from, to) = (
        decode_number(range.lo.max(leaf.lo)),
        decode_number(range.hi.min(leaf.hi)),
    );
    let fraction = (to - from) / (hi - lo);
    if !fraction.is_finite() {
        return leaf.len as usize;
    }
    ((leaf.len as f64 * fraction.clamp(0.0, 1.0)).ceil() as usize).max(1)
}

/// The document-ordered union of the selected postings, each document once.
///
/// It owns everything it reads: the leaves it shares with the index are immutable snapshots, so
/// a stream stays valid, and keeps its position, after the index lock is released and the index
/// changes. It reflects the index as it was when built.
pub struct Stream {
    cursors: Vec<Cursor>,
    /// `(current document, cursor)` of every cursor with entries left. Ties go to the earlier
    /// cursor, whose entry supplies the document's [`value`](Self::value).
    heap: BinaryHeap<Reverse<(u64, u32)>>,
    current: Option<Entry>,
    estimate: usize,
    values: bool,
}

/// Yields each matching document once, in increasing ID order.
impl Iterator for Stream {
    type Item = u64;

    fn next(&mut self) -> Option<u64> {
        let Some(Reverse((doc, first))) = self.heap.pop() else {
            self.current = None;
            return None;
        };
        let value = self.cursors[first as usize].head().1;
        self.advance(first, doc);
        while let Some(&Reverse((next, i))) = self.heap.peek() {
            if next != doc {
                break;
            }
            self.heap.pop();
            self.advance(i, doc);
        }
        self.current = Some((doc, value));
        Some(doc)
    }
}

impl Stream {
    fn advance(&mut self, cursor: u32, past: u64) {
        if let Some(next) = self.cursors[cursor as usize].advance_past(past) {
            self.heap.push(Reverse((next, cursor)));
        }
    }

    /// The first document at or after `target`, consuming it as [`next`](Self::next) does.
    pub fn skip_to(&mut self, target: u64) -> Option<u64> {
        while let Some(&Reverse((doc, i))) = self.heap.peek() {
            if doc >= target {
                break;
            }
            self.heap.pop();
            if let Some(next) = self.cursors[i as usize].seek(target) {
                self.heap.push(Reverse((next, i)));
            }
        }
        self.next()
    }

    /// The final value of one matching entry of the document last returned, for a final
    /// NUMERIC component. Several entries of the document may match; this is the first one the
    /// stream met.
    pub fn value(&self) -> Option<f64> {
        let (_, value) = self.current?;
        self.values.then(|| decode_number(value))
    }

    /// Return to before the first document.
    pub fn rewind(&mut self) {
        self.heap.clear();
        self.current = None;
        for (i, cursor) in self.cursors.iter_mut().enumerate() {
            if let Some(doc) = cursor.reset() {
                self.heap.push(Reverse((doc, i as u32)));
            }
        }
    }

    /// The number of matching entries selected: exact when every selected leaf lies within the
    /// range, interpolated over a leaf's value bounds otherwise. A document with several matching
    /// entries counts each.
    pub const fn estimate(&self) -> usize {
        self.estimate
    }

    /// Whether the stream has nothing left to return.
    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// The number of independent cursors merged, one per lazily read leaf plus at most one for
    /// every eagerly decoded entry.
    pub const fn num_cursors(&self) -> usize {
        self.cursors.len()
    }
}

enum Cursor {
    Owned { entries: Box<[Entry]>, at: usize },
    Leaf(LeafCursor),
}

impl Cursor {
    /// The current entry. Only meaningful while positioned.
    fn head(&self) -> Entry {
        match self {
            Self::Owned { entries, at } => entries[*at],
            Self::Leaf(leaf) => leaf.cur,
        }
    }

    fn reset(&mut self) -> Option<u64> {
        match self {
            Self::Owned { entries, at } => {
                *at = 0;
                entries.first().map(|e| e.0)
            }
            Self::Leaf(leaf) => leaf.reset(),
        }
    }

    fn advance_past(&mut self, doc: u64) -> Option<u64> {
        match self {
            Self::Owned { entries, at } => {
                while entries.get(*at).is_some_and(|e| e.0 == doc) {
                    *at += 1;
                }
                entries.get(*at).map(|e| e.0)
            }
            Self::Leaf(leaf) => leaf.advance_past(doc),
        }
    }

    fn seek(&mut self, target: u64) -> Option<u64> {
        match self {
            Self::Owned { entries, at } => {
                *at += entries[*at..].partition_point(|e| e.0 < target);
                entries.get(*at).map(|e| e.0)
            }
            Self::Leaf(leaf) => leaf.seek(target),
        }
    }
}

/// A position in one leaf, reading only entries within an optional value range.
struct LeafCursor {
    leaf: Arc<Leaf>,
    /// `None` when every value of the leaf is in range.
    filter: Option<NumericRange>,
    values: bool,
    chunk: usize,
    /// The byte offset of the next entry to decode.
    pos: usize,
    /// The document of the previous entry in the chunk, zero at a chunk start.
    prev: u64,
    cur: Entry,
}

impl LeafCursor {
    const fn new(leaf: Arc<Leaf>, filter: Option<NumericRange>, values: bool) -> Self {
        Self {
            leaf,
            filter,
            values,
            chunk: 0,
            pos: 0,
            prev: 0,
            cur: (0, 0),
        }
    }

    /// Decode the next entry, matching or not.
    #[inline]
    fn step(&mut self) -> bool {
        let leaf = &*self.leaf;
        if self.chunk >= leaf.chunks.len() {
            return false;
        }
        if self.pos >= leaf.chunk_range(self.chunk).end {
            self.chunk += 1;
            if self.chunk >= leaf.chunks.len() {
                return false;
            }
            self.prev = 0;
        }
        let data = leaf.data.as_slice();
        let doc = self.prev + take_varint(data, &mut self.pos);
        self.prev = doc;
        let value = if self.values {
            take_number(data, &mut self.pos)
        } else {
            0
        };
        self.cur = (doc, value);
        true
    }

    /// Move to the first matching entry from the current one on.
    fn settle(&mut self) -> Option<u64> {
        if let Some(range) = self.filter {
            while !range.contains(self.cur.1) {
                if !self.step() {
                    return None;
                }
            }
        }
        Some(self.cur.0)
    }

    fn reset(&mut self) -> Option<u64> {
        self.chunk = 0;
        self.pos = 0;
        self.prev = 0;
        if !self.step() {
            return None;
        }
        self.settle()
    }

    fn advance_past(&mut self, doc: u64) -> Option<u64> {
        while self.cur.0 == doc {
            if !self.step() {
                return None;
            }
            self.settle()?;
        }
        Some(self.cur.0)
    }

    fn seek(&mut self, target: u64) -> Option<u64> {
        if self.cur.0 >= target {
            return Some(self.cur.0);
        }
        let leaf = &*self.leaf;
        if target > leaf.last.0 {
            // Leave the position past the end, so later calls also find nothing.
            self.chunk = leaf.chunks.len();
            self.pos = leaf.data.len();
            return None;
        }
        // The last chunk starting before the target: an earlier document can straddle into the
        // next one, so a chunk starting at the target is not enough.
        let chunk = leaf
            .chunks
            .partition_point(|c| c.first_doc < target)
            .saturating_sub(1);
        if chunk > self.chunk {
            self.chunk = chunk;
            self.pos = leaf.chunks[chunk].offset as usize;
            self.prev = 0;
            if !self.step() {
                return None;
            }
        }
        while self.cur.0 < target {
            if !self.step() {
                return None;
            }
        }
        self.settle()
    }
}
