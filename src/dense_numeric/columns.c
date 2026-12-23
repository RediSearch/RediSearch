/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "columns.h"
#include "rmalloc.h"
#include "rmutil/rm_assert.h"

#include <math.h>
#include <stdint.h>
#include <string.h>

struct DenseNumericColumn {
  DenseNumericBlock **blocks;
  size_t allocated;
  size_t capacity;
  struct DenseNumericColumn *next;
};

struct DenseNumericColumns {
  size_t size;
  size_t fieldCount;
  // The owner column heads the list. Only numeric columns appear in byField.
  DenseNumericColumn *owners;
  DenseNumericColumn *byField[];
};

void DenseNumericColumns_FreeBlocks(DenseNumericBlock **blocks, size_t count) {
  for (size_t i = 0; i < count; ++i) {
    rm_free(blocks[i]);
  }
}

void DenseNumericColumns_Free(DenseNumericColumns *columns) {
  DenseNumericColumn *col = columns->owners;
  while (col) {
    DenseNumericColumn *next = col->next;
    DenseNumericColumns_FreeBlocks(col->blocks, col->allocated);
    rm_free(col->blocks);
    rm_free(col);
    col = next;
  }
  rm_free(columns);
}

size_t DenseNumericColumns_MemoryUsage(const DenseNumericColumns *columns) {
  size_t bytes = sizeof(*columns) + columns->fieldCount * sizeof(*columns->byField);
  for (const DenseNumericColumn *col = columns->owners; col; col = col->next) {
    bytes += sizeof(*col) + col->capacity * sizeof(*col->blocks) +
             col->allocated * DENSE_NUMERIC_BLOCK_BYTES;
  }
  return bytes;
}

const DenseNumericColumn *DenseNumericColumns_Find(const DenseNumericColumns *columns,
                                                   size_t field) {
  return columns && field < columns->fieldCount ? columns->byField[field] : NULL;
}

static size_t blocksFor(size_t rows) {
  return rows / DENSE_NUMERIC_BLOCK_SIZE + (rows % DENSE_NUMERIC_BLOCK_SIZE != 0);
}

static void appendBlock(DenseNumericColumn *col) {
  if (col->allocated == col->capacity) {
    RS_ASSERT_ALWAYS(col->capacity <= SIZE_MAX / sizeof(*col->blocks) / 2);
    col->capacity = col->capacity ? col->capacity * 2 : 1;
    col->blocks = rm_realloc(col->blocks, col->capacity * sizeof(*col->blocks));
  }
  col->blocks[col->allocated++] = rm_malloc(DENSE_NUMERIC_BLOCK_BYTES);
}

void DenseNumericColumns_Register(DenseNumericColumns **store, size_t field, size_t fieldCount) {
  RS_ASSERT_ALWAYS(field < fieldCount);
  DenseNumericColumns *columns = *store;
  size_t previous = columns ? columns->fieldCount : 0;
  if (fieldCount > previous) {
    RS_ASSERT_ALWAYS(fieldCount <= (SIZE_MAX - sizeof(*columns)) / sizeof(*columns->byField));
    size_t bytes = sizeof(*columns) + fieldCount * sizeof(*columns->byField);
    if (columns) {
      columns = rm_realloc(columns, bytes);
      memset(columns->byField + previous, 0, (fieldCount - previous) * sizeof(*columns->byField));
    } else {
      columns = rm_calloc(1, bytes);
      columns->owners = rm_calloc(1, sizeof(*columns->owners));
    }
    columns->fieldCount = fieldCount;
    *store = columns;
  }
  RS_ASSERT_ALWAYS(!columns->byField[field]);
  DenseNumericColumn *col = rm_calloc(1, sizeof(*col));
  columns->byField[field] = col;

  col->next = columns->owners->next;
  columns->owners->next = col;

  // Allocate only for live rows, even if older columns still have empty blocks.
  for (size_t left = columns->size; left > 0;) {
    appendBlock(col);
    size_t count = left < DENSE_NUMERIC_BLOCK_SIZE ? left : DENSE_NUMERIC_BLOCK_SIZE;
    double *block = col->blocks[col->allocated - 1]->values;
    for (size_t i = 0; i < count; ++i) block[i] = NAN;
    left -= count;
  }
}

static double *cell(const DenseNumericColumn *col, size_t row) {
  return &col->blocks[row / DENSE_NUMERIC_BLOCK_SIZE]->values[row % DENSE_NUMERIC_BLOCK_SIZE];
}

static void **ownerCell(DenseNumericColumns *columns, size_t row) {
  DenseNumericBlock *block = columns->owners->blocks[row / DENSE_NUMERIC_BLOCK_SIZE];
  return &block->owners[row % DENSE_NUMERIC_BLOCK_SIZE];
}

double DenseNumericColumn_Get(const DenseNumericColumn *col, size_t row) {
  return row == SIZE_MAX ? NAN : *cell(col, row);
}

bool DenseNumericColumns_Write(DenseNumericColumns *columns, size_t field, size_t row,
                               double value) {
  const DenseNumericColumn *col = DenseNumericColumns_Find(columns, field);
  if (!col || row >= columns->size) return false;
  *cell(col, row) = value;
  return true;
}

size_t DenseNumericColumns_AppendMissing(DenseNumericColumns *columns, void *owner) {
  RS_ASSERT_ALWAYS(owner);
  const size_t row = columns->size;
  // Older columns may reuse a block while a newly registered column needs one.
  if (row % DENSE_NUMERIC_BLOCK_SIZE == 0) {
    for (DenseNumericColumn *col = columns->owners; col; col = col->next) {
      if (row / DENSE_NUMERIC_BLOCK_SIZE == col->allocated) appendBlock(col);
    }
  }
  *ownerCell(columns, row) = owner;
  for (DenseNumericColumn *col = columns->owners->next; col; col = col->next) {
    *cell(col, row) = NAN;
  }
  columns->size++;
  return row;
}

void *DenseNumericColumns_Erase(DenseNumericColumns *columns, size_t row, const void *owner) {
  RS_ASSERT_ALWAYS(row < columns->size && *ownerCell(columns, row) == owner);
  // Fill the hole immediately so live rows stay contiguous. GC can then find
  // whole unused blocks at the tail without scanning values or moving rows.
  const size_t last = --columns->size;
  void *moved = NULL;
  if (row != last) {
    moved = *ownerCell(columns, last);
    *ownerCell(columns, row) = moved;
    for (DenseNumericColumn *col = columns->owners->next; col; col = col->next) {
      *cell(col, row) = *cell(col, last);
    }
  }
  *ownerCell(columns, last) = NULL;
  return moved;
}

size_t DenseNumericColumns_EmptyBlockCount(const DenseNumericColumns *columns) {
  const size_t keep = blocksFor(columns->size);
  // Every row has an owner. New fields only allocate live blocks and GC trims
  // owners last, so no numeric column can have more blocks than the owners.
  if (columns->owners->allocated == keep) return 0;

  size_t empty = 0;
  for (const DenseNumericColumn *col = columns->owners; col; col = col->next) {
    empty += col->allocated - keep;
  }
  return empty;
}

static size_t detachBlocks(DenseNumericColumn *col, size_t keep, DenseNumericBlock **out,
                           size_t limit) {
  size_t count = 0;
  // Keep the pointer directory. Clearing each slot transfers its block to GC
  // and lets a later append install a new block while GC frees the old one.
  while (col->allocated > keep && count < limit) {
    out[count++] = col->blocks[--col->allocated];
    col->blocks[col->allocated] = NULL;
  }
  return count;
}

size_t DenseNumericColumns_DetachEmptyBlocks(DenseNumericColumns *columns, DenseNumericBlock **out,
                                             size_t limit) {
  // Recompute the boundary for every batch. For example, an insert that
  // takes us from 512 to 513 rows makes the second block live again.
  const size_t keep = blocksFor(columns->size);
  size_t count = 0;
  // Trim owners last to preserve EmptyBlockCount's fast check
  // even if we hit the batch limit and cannot reacquire the write lock.
  for (DenseNumericColumn *col = columns->owners->next; col; col = col->next) {
    count += detachBlocks(col, keep, out + count, limit - count);
    if (count == limit) return count;
  }
  return count + detachBlocks(columns->owners, keep, out + count, limit - count);
}
