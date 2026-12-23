/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Compact numeric columns and a shared reverse mapping from rows to their owners.
//!
//! The caller serializes changes and keeps its own owner-to-row mapping. Erasing a
//! row returns the owner whose row number changed. Only the store knows the live
//! row count, so every column moves and trims at the same boundary.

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

/// Number of rows in a block of either values or owners.
pub const BLOCK_SIZE: usize = 512;

type Block<T> = Box<[T; BLOCK_SIZE]>;

/// A column allocates on block boundaries and keeps unused tail blocks until GC.
struct Column<T> {
    blocks: Vec<Block<T>>,
}

impl<T: Copy> Column<T> {
    fn filled(rows: usize, initial: T) -> Self {
        let blocks = (0..rows.div_ceil(BLOCK_SIZE))
            .map(|_| Box::new([initial; BLOCK_SIZE]))
            .collect();
        Self { blocks }
    }

    const fn allocated_bytes(&self) -> usize {
        self.blocks.capacity() * size_of::<Block<T>>()
            + self.blocks.len() * size_of::<[T; BLOCK_SIZE]>()
    }

    fn cell(&self, row: usize) -> &T {
        let block = self.blocks.get(row / BLOCK_SIZE).expect("row has a block");
        block.get(row % BLOCK_SIZE).expect("offset within a block")
    }

    fn set(&mut self, row: usize, value: T) {
        let block = self
            .blocks
            .get_mut(row / BLOCK_SIZE)
            .expect("row has a block");
        *block
            .get_mut(row % BLOCK_SIZE)
            .expect("offset within a block") = value;
    }

    fn append(&mut self, row: usize, value: T, empty: T) {
        // A field added after deletions may need a new block while an older
        // column can still reuse its own tail block.
        if row / BLOCK_SIZE == self.blocks.len() {
            self.blocks.push(Box::new([empty; BLOCK_SIZE]));
        }
        self.set(row, value);
    }

    fn move_last(&mut self, row: usize, last: usize) -> T {
        let moved = *self.cell(last);
        self.set(row, moved);
        moved
    }

    fn detach(&mut self, keep: usize, out: &mut Vec<Block<T>>, limit: usize) -> usize {
        let count = (self.blocks.len() - keep).min(limit);
        out.extend(self.blocks.drain(self.blocks.len() - count..));
        count
    }
}

/// A numeric column borrowed from a [`DenseStore`].
pub struct DenseNumericColumn(Column<f64>);

impl DenseNumericColumn {
    /// Read a live row. Missing values are represented by [`f64::NAN`].
    pub fn get(&self, row: usize) -> f64 {
        *self.0.cell(row)
    }
}

/// Storage shared by all DENSE fields of one index. The store copies owner
/// identities but never dereferences them.
pub struct DenseStore<O> {
    owners: Column<Option<O>>,
    rows: usize,
    // One-based indices keep absent fields inexpensive and let row operations
    // visit only registered columns, even on wide schemas.
    by_field: Vec<Option<NonZeroUsize>>,
    columns: Vec<DenseNumericColumn>,
}

impl<O: Copy + Eq> Default for DenseStore<O> {
    fn default() -> Self {
        Self {
            owners: Column::filled(0, None),
            rows: 0,
            by_field: Vec::new(),
            columns: Vec::new(),
        }
    }
}

impl<O: Copy + Eq> DenseStore<O> {
    /// Register a new schema ordinal. Existing rows start missing, including
    /// when older columns still have unused blocks awaiting GC.
    pub fn register(&mut self, field: usize, field_count: usize) {
        assert!(field < field_count);
        if field_count > self.by_field.len() {
            self.by_field.resize(field_count, None);
        }
        let slot = self
            .by_field
            .get_mut(field)
            .expect("field is in the schema");
        assert!(slot.is_none(), "field already registered");
        self.columns
            .push(DenseNumericColumn(Column::filled(self.rows, f64::NAN)));
        *slot = NonZeroUsize::new(self.columns.len());
    }

    fn index(&self, field: usize) -> Option<usize> {
        Some(self.by_field.get(field)?.as_ref()?.get() - 1)
    }

    /// Look up a numeric column by schema ordinal.
    pub fn column(&self, field: usize) -> Option<&DenseNumericColumn> {
        self.columns.get(self.index(field)?)
    }

    /// Append missing values to all columns and return the compact row number.
    pub fn append(&mut self, owner: O) -> usize {
        let row = self.rows;
        self.owners.append(row, Some(owner), None);
        for column in &mut self.columns {
            column.0.append(row, f64::NAN, f64::NAN);
        }
        self.rows += 1;
        row
    }

    /// Update a live row. Return false for an unregistered field or absent row.
    pub fn write(&mut self, field: usize, row: usize, value: f64) -> bool {
        if row >= self.rows {
            return false;
        }
        let Some(index) = self.index(field) else {
            return false;
        };
        self.columns
            .get_mut(index)
            .expect("registered column")
            .0
            .set(row, value);
        true
    }

    /// Erase a live row. Return the owner moved into the hole, or [`None`] for
    /// a tail deletion. A mismatched owner indicates a broken reverse mapping.
    pub fn erase(&mut self, row: usize, owner: O) -> Option<O> {
        assert!(
            row < self.rows && *self.owners.cell(row) == Some(owner),
            "invalid row owner"
        );
        self.rows -= 1;
        let last = self.rows;
        let moved = if row == last {
            None
        } else {
            for col in &mut self.columns {
                col.0.move_last(row, last);
            }
            self.owners.move_last(row, last)
        };
        self.owners.set(last, None);
        moved
    }

    /// The allocated store, including spare directory capacity and blocks
    /// awaiting GC. Detached blocks belong to the batch instead.
    pub fn memory_usage(&self) -> usize {
        size_of::<Self>()
            + self.by_field.capacity() * size_of::<Option<NonZeroUsize>>()
            + self.columns.capacity() * size_of::<DenseNumericColumn>()
            + self.owners.allocated_bytes()
            + self
                .columns
                .iter()
                .map(|c| c.0.allocated_bytes())
                .sum::<usize>()
    }

    /// Count reclaimable blocks for a GC pass under the shared index lock.
    pub fn empty_blocks(&self) -> usize {
        let keep = self.rows.div_ceil(BLOCK_SIZE);
        // New columns allocate only live blocks and owners are trimmed last.
        // If the owners fit exactly, every numeric column does too.
        let owners = self.owners.blocks.len() - keep;
        if owners == 0 {
            return 0;
        }
        owners
            + self
                .columns
                .iter()
                .map(|c| c.0.blocks.len() - keep)
                .sum::<usize>()
    }

    /// Transfer up to `limit` unused blocks to an empty batch under exclusive
    /// access. Recompute the live boundary because writers may have reused blocks
    /// since [`Self::empty_blocks`] or the previous batch.
    pub fn detach(&mut self, batch: &mut Detached<O>, limit: usize) -> usize {
        assert!(
            batch.values.is_empty() && batch.owners.is_empty(),
            "clear the previous GC batch"
        );
        assert!(
            limit <= batch.values.capacity() && limit <= batch.owners.capacity(),
            "batch limit exceeds reserved capacity"
        );
        let keep = self.rows.div_ceil(BLOCK_SIZE);
        let mut count = 0;
        for col in &mut self.columns {
            count += col.0.detach(keep, &mut batch.values, limit - count);
            if count == limit {
                return count;
            }
        }
        count + self.owners.detach(keep, &mut batch.owners, limit - count)
    }
}

/// GC owns both kinds of blocks until it releases them outside the index lock.
pub struct Detached<O> {
    values: Vec<Block<f64>>,
    owners: Vec<Block<Option<O>>>,
}

impl<O> Detached<O> {
    /// Reserve both directories before taking the write lock. Either one can
    /// receive the entire batch when the other has no reclaimable blocks.
    pub fn new(limit: usize) -> Self {
        Self {
            values: Vec::with_capacity(limit),
            owners: Vec::with_capacity(limit),
        }
    }

    /// Bytes removed from the store, excluding the reusable batch itself.
    pub const fn bytes(&self) -> usize {
        self.values.len() * size_of::<[f64; BLOCK_SIZE]>()
            + self.owners.len() * size_of::<[Option<O>; BLOCK_SIZE]>()
    }

    /// Release detached blocks, retaining room for the next batch.
    pub fn clear(&mut self) {
        self.values.clear();
        self.owners.clear();
    }
}
