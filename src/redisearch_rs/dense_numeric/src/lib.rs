/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Lazy numeric columns addressed by Redis document ID. A live row can have
//! no values at all. Erasing an ID never changes the address of any other row.

#![forbid(unsafe_code)]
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

use std::num::NonZeroUsize;

/// Each document ID selects one chunk and one fixed position within it.
pub const BLOCK_SIZE: usize = 512;

fn address(id: u64) -> (usize, usize) {
    let block = usize::try_from(id / BLOCK_SIZE as u64).expect("document ID fits the index");
    (block, (id % BLOCK_SIZE as u64) as usize)
}

type Column<T> = Box<[T; BLOCK_SIZE]>;

struct Chunk<T> {
    live: [u64; BLOCK_SIZE / 64],
    count: u16,
    next_empty: Option<usize>,
    columns: Vec<Option<Column<T>>>,
    allocated_columns: usize,
}

impl<T: Copy> Chunk<T> {
    const fn new() -> Self {
        Self {
            live: [0; BLOCK_SIZE / 64],
            count: 0,
            next_empty: None,
            columns: Vec::new(),
            allocated_columns: 0,
        }
    }

    fn contains(&self, offset: usize) -> bool {
        let word = self.live.get(offset / 64).expect("offset in chunk");
        word & (1 << (offset % 64)) != 0
    }

    fn mark(&mut self, offset: usize, live: bool) {
        let word = self.live.get_mut(offset / 64).expect("offset in chunk");
        let bit = 1 << (offset % 64);
        if live {
            assert_eq!(*word & bit, 0, "duplicate document ID");
            *word |= bit;
            self.count += 1;
        } else {
            assert_ne!(*word & bit, 0, "deleting an absent document");
            *word &= !bit;
            self.count -= 1;
        }
    }

    fn write(&mut self, column: usize, offset: usize, value: T, missing: T) {
        if self.columns.len() <= column {
            self.columns.resize_with(column + 1, || None);
        }
        let slot = self.columns.get_mut(column).expect("resized above");
        let values = slot.get_or_insert_with(|| {
            self.allocated_columns += 1;
            Box::new([missing; BLOCK_SIZE])
        });
        *values.get_mut(offset).expect("offset in chunk") = value;
    }

    const fn bytes(&self) -> usize {
        size_of::<Self>()
            + self.columns.capacity() * size_of::<Option<Column<T>>>()
            + self.allocated_columns * size_of::<[T; BLOCK_SIZE]>()
    }
}

type Entry = Option<Box<Chunk<f64>>>;

/// A schema field resolved once for all the candidates of a query.
#[derive(Clone, Copy)]
pub struct ColumnId(usize);

/// A borrowed, live row. The chunk lookup and live-bit check are shared across predicates.
pub struct Row<'a> {
    chunk: &'a Chunk<f64>,
    offset: usize,
}

impl Row<'_> {
    /// Missing values include columns never allocated in this chunk.
    pub fn get(&self, column: ColumnId) -> f64 {
        self.chunk
            .columns
            .get(column.0)
            .and_then(Option::as_deref)
            .and_then(|values| values.get(self.offset))
            .copied()
            .unwrap_or(f64::NAN)
    }
}

/// One store per index. The directory retains its high-water mark across GC.
/// Empty chunks link to each other so a GC pass never scans the directory.
#[derive(Default)]
pub struct DenseStore {
    chunks: Vec<Entry>,
    by_field: Vec<Option<NonZeroUsize>>,
    column_count: usize,
    chunk_bytes: usize,
    pending_head: Option<usize>,
    pending_count: usize,
}

impl DenseStore {
    /// Assign a stable ordinal without touching existing chunks.
    pub fn register(&mut self, field: usize, field_count: usize) {
        assert!(field < field_count);
        if field_count > self.by_field.len() {
            self.by_field.resize(field_count, None);
        }
        let slot = self.by_field.get_mut(field).expect("field in schema");
        assert!(slot.is_none(), "field already registered");
        self.column_count += 1;
        *slot = NonZeroUsize::new(self.column_count);
    }

    /// Resolve a schema ordinal to a column of this store.
    pub fn column(&self, field: usize) -> Option<ColumnId> {
        Some(ColumnId(self.by_field.get(field)?.as_ref()?.get() - 1))
    }

    /// Mark a new document live with all fields missing. The first ALTER can
    /// seed IDs out of order before the first delete. After seeding, new IDs
    /// only increase. An erased ID is never reused.
    pub fn insert(&mut self, id: u64) {
        assert_ne!(id, 0, "zero is reserved");
        let (index, offset) = address(id);
        if self.chunks.len() <= index {
            // The previous tail can no longer receive IDs. It may have been
            // empty since the last deletion, even if this insert skips chunks.
            if let Some(previous) = self.chunks.len().checked_sub(1) {
                self.queue_if_empty(previous);
            }
            self.chunks.resize_with(index + 1, || None);
        }
        let tail = index + 1 == self.chunks.len();
        let slot = self.chunks.get_mut(index).expect("directory covers ID");
        if let Some(chunk) = slot.as_ref() {
            assert!(tail || chunk.count != 0, "cannot insert in a queued chunk");
        }
        let chunk = slot.get_or_insert_with(|| {
            self.chunk_bytes += size_of::<Chunk<f64>>();
            Box::new(Chunk::new())
        });
        chunk.mark(offset, true);
    }

    /// Resolve a document directly. A missing chunk or a cleared bit means
    /// there is no document, even for a negated numeric expression.
    pub fn row(&self, id: u64) -> Option<Row<'_>> {
        let (index, offset) = address(id);
        let chunk = self.chunks.get(index)?.as_deref()?;
        chunk.contains(offset).then_some(Row { chunk, offset })
    }

    /// Store the value represented by a successful numeric posting.
    pub fn write(&mut self, field: usize, id: u64, value: f64) -> bool {
        let Some(column) = self.column(field) else {
            return false;
        };
        let (index, offset) = address(id);
        let Some(chunk) = self.chunks.get_mut(index).and_then(Option::as_deref_mut) else {
            return false;
        };
        if !chunk.contains(offset) {
            return false;
        }
        let before = chunk.bytes();
        chunk.write(column.0, offset, value, f64::NAN);
        self.chunk_bytes += chunk.bytes() - before;
        true
    }

    /// Invalidate the ID immediately. Keep allocations until GC detaches the
    /// entire chunk, including its bitmap and all allocated numeric columns.
    pub fn erase(&mut self, id: u64) {
        let (index, offset) = address(id);
        let chunk = self
            .chunks
            .get_mut(index)
            .and_then(Option::as_deref_mut)
            .expect("deleting from a live chunk");
        chunk.mark(offset, false);
        // The live bit gates all column reads. No ID is reused, so deletion
        // need not visit each numeric field. Keep the tail for future inserts.
        if index + 1 < self.chunks.len() {
            self.queue_if_empty(index);
        }
    }

    // Called once when a chunk stops being the tail, or when a document
    // leaves an older chunk. Only one of these events can find it empty.
    fn queue_if_empty(&mut self, index: usize) {
        let chunk = self
            .chunks
            .get_mut(index)
            .and_then(Option::as_deref_mut)
            .expect("attached chunk");
        if chunk.count == 0 {
            chunk.next_empty = self.pending_head;
            self.pending_head = Some(index);
            self.pending_count += 1;
        }
    }

    /// Allocated bytes, including directory capacity and chunks awaiting GC.
    pub const fn memory_usage(&self) -> usize {
        size_of::<Self>()
            + self.by_field.capacity() * size_of::<Option<NonZeroUsize>>()
            + self.chunks.capacity() * size_of::<Entry>()
            + self.chunk_bytes
    }

    /// Number of empty chunks strictly before the tail.
    pub const fn pending(&self) -> usize {
        self.pending_count
    }

    /// Transfer at most `limit` empty chunks under the index write lock.
    pub fn detach(&mut self, batch: &mut Detached, limit: usize) -> usize {
        assert!(batch.chunks.is_empty() && batch.chunks.capacity() >= limit);
        let count = limit.min(self.pending_count);
        for _ in 0..count {
            let index = self.pending_head.expect("queued chunk");
            let chunk = self
                .chunks
                .get_mut(index)
                .and_then(Option::take)
                .expect("attached chunk");
            debug_assert_eq!(chunk.count, 0);
            self.pending_head = chunk.next_empty;
            let bytes = chunk.bytes();
            self.chunk_bytes -= bytes;
            batch.bytes += bytes;
            batch.chunks.push(chunk);
        }
        self.pending_count -= count;
        count
    }
}

/// A GC worker takes ownership of these allocations until it drops or clears the batch.
pub struct Detached {
    // Moving the boxes keeps the bitmap and column directories out of the copy.
    #[expect(clippy::vec_box, reason = "detach transfers the existing allocations")]
    chunks: Vec<Box<Chunk<f64>>>,
    bytes: usize,
}

impl Detached {
    /// Reserve space before taking the write lock.
    pub fn new(limit: usize) -> Self {
        Self {
            chunks: Vec::with_capacity(limit),
            bytes: 0,
        }
    }

    /// Bytes no longer charged to the index.
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// Release all detached chunks while retaining the worker's batch buffer.
    pub fn clear(&mut self) {
        self.chunks.clear();
        self.bytes = 0;
    }
}
