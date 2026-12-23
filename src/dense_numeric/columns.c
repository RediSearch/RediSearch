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
  double **blocks;
  size_t allocated;
  size_t capacity;
  struct DenseNumericColumn *next;
};

struct DenseNumericColumns {
  size_t size;
  size_t fieldCount;
  // Walk only registered columns for row operations. Index directly by schema ID on writes.
  DenseNumericColumn *first;
  DenseNumericColumn *byField[];
};

void DenseNumericColumns_FreeBlocks(double **blocks, size_t count) {
  for (size_t i = 0; i < count; ++i) {
    rm_free(blocks[i]);
  }
}

void DenseNumericColumns_Free(DenseNumericColumns *columns) {
  while (columns->first) {
    DenseNumericColumn *col = columns->first;
    columns->first = col->next;
    DenseNumericColumns_FreeBlocks(col->blocks, col->allocated);
    rm_free(col->blocks);
    rm_free(col);
  }
  rm_free(columns);
}

size_t DenseNumericColumns_Size(const DenseNumericColumns *columns) {
  return columns->size;
}

size_t DenseNumericColumns_MemoryUsage(const DenseNumericColumns *columns) {
  size_t bytes = sizeof(*columns) + columns->fieldCount * sizeof(*columns->byField);
  for (const DenseNumericColumn *col = columns->first; col; col = col->next) {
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
    }
    columns->fieldCount = fieldCount;
    *store = columns;
  }
  RS_ASSERT_ALWAYS(!columns->byField[field]);
  DenseNumericColumn *col = rm_calloc(1, sizeof(*col));
  columns->byField[field] = col;

  // The oldest column always has the most blocks, including any awaiting GC.
  // Keep it first so an idle GC can rule out empty blocks in constant time.
  if (columns->first) {
    col->next = columns->first->next;
    columns->first->next = col;
  } else {
    columns->first = col;
  }

  // Allocate only for live rows, even if older columns still have empty blocks.
  for (size_t left = columns->size; left > 0;) {
    appendBlock(col);
    size_t count = left < DENSE_NUMERIC_BLOCK_SIZE ? left : DENSE_NUMERIC_BLOCK_SIZE;
    double *block = col->blocks[col->allocated - 1];
    for (size_t i = 0; i < count; ++i) block[i] = NAN;
    left -= count;
  }
}

static double *cell(const DenseNumericColumn *col, size_t row) {
  return &col->blocks[row / DENSE_NUMERIC_BLOCK_SIZE][row % DENSE_NUMERIC_BLOCK_SIZE];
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

void DenseNumericColumns_AppendMissing(DenseNumericColumns *columns) {
  RS_ASSERT_ALWAYS(columns->first);
  const size_t row = columns->size;
  // Older columns may reuse a block while a newly registered column needs one.
  if (row % DENSE_NUMERIC_BLOCK_SIZE == 0) {
    for (DenseNumericColumn *col = columns->first; col; col = col->next) {
      if (row / DENSE_NUMERIC_BLOCK_SIZE == col->allocated) appendBlock(col);
    }
  }
  for (DenseNumericColumn *col = columns->first; col; col = col->next) {
    *cell(col, row) = NAN;
  }
  columns->size++;
}

void DenseNumericColumns_Erase(DenseNumericColumns *columns, size_t row) {
  RS_ASSERT(row < columns->size);
  // Fill the hole immediately so live rows stay contiguous. GC can then find
  // whole unused blocks at the tail without scanning values or moving rows.
  const size_t last = --columns->size;
  if (row != last) {
    for (DenseNumericColumn *col = columns->first; col; col = col->next) {
      *cell(col, row) = *cell(col, last);
    }
  }
}

size_t DenseNumericColumns_EmptyBlockCount(const DenseNumericColumns *columns) {
  const size_t keep = blocksFor(columns->size);
  // The oldest column has at least as many blocks as every other column.
  // If it has no spare blocks, the entire store is already trimmed.
  if (columns->first->allocated == keep) return 0;

  size_t empty = 0;
  for (const DenseNumericColumn *col = columns->first; col; col = col->next) {
    empty += col->allocated - keep;
  }
  return empty;
}

static size_t detachBlocks(DenseNumericColumn *col, size_t keep, double **out, size_t limit) {
  size_t count = 0;
  // Keep the pointer directory. Clearing each slot transfers its block to GC
  // and lets a later append install a new block while GC frees the old one.
  while (col->allocated > keep && count < limit) {
    out[count++] = col->blocks[--col->allocated];
    col->blocks[col->allocated] = NULL;
  }
  return count;
}

size_t DenseNumericColumns_DetachEmptyBlocks(DenseNumericColumns *columns, double **out,
                                             size_t limit) {
  // Recompute the boundary for every batch. For example, an insert that
  // takes us from 512 to 513 rows makes the second block live again.
  const size_t keep = blocksFor(columns->size);
  size_t count = 0;
  // Trim the oldest column last to preserve EmptyBlockCount's fast check
  // even if we hit the batch limit and cannot reacquire the write lock.
  for (DenseNumericColumn *col = columns->first->next; col; col = col->next) {
    count += detachBlocks(col, keep, out + count, limit - count);
    if (count == limit) return count;
  }
  return count + detachBlocks(columns->first, keep, out + count, limit - count);
}
