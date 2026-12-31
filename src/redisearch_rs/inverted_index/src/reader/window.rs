/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::io::{self, Error, ErrorKind};

use super::field_mask::matches_fields;
use crate::{DocId, FieldMask, IndexBlock, full::Full};

/// Number of possible document IDs covered by a frequency window.
pub const WINDOW_SIZE: usize = 1024;

/// Words in the membership mask of a [`FullWindowReader`] window.
pub const WINDOW_WORDS: usize = WINDOW_SIZE / u64::BITS as usize;

/// A forward-only projection of an active [`Full`] term reader for one uninterrupted drain.
///
/// [`Self::next_window_start`] locates the first matching posting. A union can take the
/// minimum across its leaves and call [`Self::read_window`] on each with that start.
/// One matching posting of lookahead distinguishes a gap from a filtered-out suffix.
///
/// The reader polls before its first decode and then every
/// [`ffi::QUERY_REQUEST_TIMEOUT_COUNTER_LIMIT`] physical postings, including rejected ones.
/// This budget spans calls to both operations. Callers that need a check at each
/// window boundary must also poll there, even when lookahead avoids decoding.
/// A stop returns [`ErrorKind::Interrupted`]. On any error discard the projection and
/// the unfinished window. Previously returned windows remain complete.
pub struct FullWindowReader<'reader> {
    /// Current block and all subsequent blocks in the borrowed index.
    blocks: &'reader [IndexBlock],
    /// Undecoded bytes in the current block, empty at a block boundary.
    data: &'reader [u8],
    /// Effective field filter of the source reader.
    mask: FieldMask,
    /// Last physical ID, including postings rejected by the field filter.
    previous: DocId,
    /// First accepted posting pending delivery, with its frequency.
    pending: Option<(DocId, u32)>,
    /// Remaining physical entries declared by the current block.
    remaining: u16,
    /// Physical entries that may be read before the next cancellation check.
    until_poll: u32,
}

impl<'reader> FullWindowReader<'reader> {
    /// Borrow the blocks without decoding during plan selection.
    pub(super) const fn new(blocks: &'reader [IndexBlock], mask: FieldMask) -> Self {
        Self {
            blocks,
            data: &[],
            mask,
            previous: 0,
            pending: None,
            remaining: 0,
            until_poll: 0,
        }
    }

    /// Highest physical ID in the undecoded blocks. Check this before the first
    /// read when a consumer reserves a document ID as an end marker.
    pub fn last_block_doc_id(&self) -> Option<DocId> {
        self.blocks.last().map(IndexBlock::last_block_id)
    }

    /// Peek at the one-based start of the next occupied window, or [`None`] at exhaustion.
    #[inline]
    pub fn next_window_start(
        &mut self,
        should_stop: &mut (impl FnMut() -> bool + ?Sized),
    ) -> io::Result<Option<DocId>> {
        Ok(self.peek(should_stop)?.map(|(id, _)| {
            let offset = (id - 1) % WINDOW_SIZE as DocId;
            id - offset
        }))
    }

    /// Clear the membership mask and fill the requested window. Bit zero of the first
    /// word represents `start`. Only set bits have a defined frequency, which may be zero.
    /// Returns the last accepted ID if this window exhausts the leaf.
    ///
    /// An earlier window than [`Self::next_window_start`] is empty for this leaf.
    /// An unaligned start or one that skips a match returns [`ErrorKind::InvalidInput`].
    #[inline]
    pub fn read_window(
        &mut self,
        start: DocId,
        mask: &mut [u64; WINDOW_WORDS],
        frequencies: &mut [u32; WINDOW_SIZE],
        should_stop: &mut (impl FnMut() -> bool + ?Sized),
    ) -> io::Result<Option<DocId>> {
        mask.fill(0);
        if start == 0 || !(start - 1).is_multiple_of(WINDOW_SIZE as DocId) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let Some((id, frequency)) = self.peek(should_stop)? else {
            return Ok(None);
        };
        if start > id {
            return Err(ErrorKind::InvalidInput.into());
        }

        // A filtered suffix can advance the physical cursor past the last accepted ID.
        let mut last = id;
        let mut insert = |id: DocId, frequency| {
            // Subtraction also works for the partial window containing DocId::MAX.
            let offset = id - start;
            if offset >= WINDOW_SIZE as DocId {
                return false;
            }
            let slot = offset as usize;
            mask[slot / u64::BITS as usize] |= 1 << (slot % u64::BITS as usize);
            frequencies[slot] = frequency;
            last = id;
            true
        };
        if !insert(id, frequency) {
            return Ok(None);
        }
        self.pending = None;
        self.scan_while(should_stop, insert)?;
        Ok(self.pending.is_none().then_some(last))
    }

    /// Fill the lookahead once, regardless of how many earlier ranges other leaves occupy.
    #[inline]
    fn peek(
        &mut self,
        should_stop: &mut (impl FnMut() -> bool + ?Sized),
    ) -> io::Result<Option<(DocId, u32)>> {
        if self.pending.is_none() {
            self.scan_while(should_stop, |_, _| false)?;
        }
        Ok(self.pending)
    }

    /// Scan from the unread suffix, saving the first field match that `consume` declines
    /// as lookahead. Both peeking and filling a window use the same physical cursor.
    #[inline]
    fn scan_while(
        &mut self,
        should_stop: &mut (impl FnMut() -> bool + ?Sized),
        mut consume: impl FnMut(DocId, u32) -> bool,
    ) -> io::Result<()> {
        // Restore the unread suffix only on success. An error makes this drain terminal.
        let mut blocks = std::mem::take(&mut self.blocks);
        let mut data = self.data;
        let mut previous = self.previous;
        let mut remaining = self.remaining;
        let mut until_poll = self.until_poll;
        let mask = self.mask;
        'blocks: while let Some((block, rest)) = blocks.split_first() {
            if until_poll == 0 {
                if should_stop() {
                    return Err(ErrorKind::Interrupted.into());
                }
                until_poll = ffi::QUERY_REQUEST_TIMEOUT_COUNTER_LIMIT;
            }

            let mut first = remaining == 0;
            if first {
                if block.first_doc_id <= previous || block.num_entries == 0 {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        "invalid first posting in block",
                    ));
                }
                previous = block.first_doc_id;
                remaining = block.num_entries;
                data = &block.buffer;
            }

            // A short block can put the next poll in the middle of its successor.
            for _ in 0..u32::from(remaining).min(until_poll) {
                let (delta, freq, fields) = Full::decode_frequency(&mut data)?;
                if first != (delta == 0) {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        "invalid full posting delta",
                    ));
                }
                first = false;
                previous = previous.checked_add(DocId::from(delta)).ok_or_else(|| {
                    Error::new(ErrorKind::InvalidData, "posting document ID overflow")
                })?;
                remaining -= 1;
                until_poll -= 1;
                if remaining == 0 {
                    if !data.is_empty() || previous != block.last_doc_id {
                        return Err(Error::new(
                            ErrorKind::InvalidData,
                            "invalid end of posting block",
                        ));
                    }
                    blocks = rest;
                } else if data.is_empty() || previous >= block.last_doc_id {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        "inconsistent posting block bounds",
                    ));
                }
                if matches_fields(fields, mask) && !consume(previous, freq) {
                    self.pending = Some((previous, freq));
                    break 'blocks;
                }
            }
        }
        self.blocks = blocks;
        self.data = data;
        self.previous = previous;
        self.remaining = remaining;
        self.until_poll = until_poll;
        Ok(())
    }
}
