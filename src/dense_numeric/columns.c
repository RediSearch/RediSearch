/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "columns.h"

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
  DenseNumericAllocator allocator;
  size_t size;
  size_t reservedBlocks;  // Capacity guaranteed across all registered columns.
  size_t fieldCount;
  // Walk only registered columns for row operations. Index directly by schema ID on writes.
  DenseNumericColumn *first;
  DenseNumericColumn *byField[];
};

DenseNumericColumns *DenseNumericColumns_New(DenseNumericAllocator allocator, size_t fieldCount) {
  if (!allocator.allocate || !allocator.deallocate ||
      fieldCount > (SIZE_MAX - sizeof(DenseNumericColumns)) / sizeof(DenseNumericColumn *)) {
    return NULL;
  }
  size_t bytes = sizeof(DenseNumericColumns) + fieldCount * sizeof(DenseNumericColumn *);
  DenseNumericColumns *columns = allocator.allocate(allocator.ctx, bytes);
  if (columns) {
    memset(columns, 0, bytes);
    columns->allocator = allocator;
    columns->fieldCount = fieldCount;
  }
  return columns;
}

static void releaseBlocks(DenseNumericColumn *col, const DenseNumericAllocator *a, size_t keep) {
  while (col->allocated > keep) {
    a->deallocate(a->ctx, col->blocks[--col->allocated]);
  }
}

void DenseNumericColumns_Free(DenseNumericColumns *columns) {
  if (!columns) return;
  const DenseNumericAllocator *a = &columns->allocator;
  while (columns->first) {
    DenseNumericColumn *col = columns->first;
    columns->first = col->next;
    releaseBlocks(col, a, 0);
    if (col->blocks) a->deallocate(a->ctx, col->blocks);
    a->deallocate(a->ctx, col);
  }
  a->deallocate(a->ctx, columns);
}

bool DenseNumericColumns_ExtendSchema(DenseNumericColumns **columns, size_t fieldCount) {
  DenseNumericColumns *old = *columns;
  if (old->size || fieldCount <= old->fieldCount) return false;
  DenseNumericColumns *extended = DenseNumericColumns_New(old->allocator, fieldCount);
  if (!extended) return false;

  // An added field starts with no blocks. The first append reuses existing
  // blocks without requiring the new field to allocate their peak capacity.
  memcpy(extended->byField, old->byField, old->fieldCount * sizeof(*old->byField));
  extended->first = old->first;
  old->allocator.deallocate(old->allocator.ctx, old);
  *columns = extended;
  return true;
}

size_t DenseNumericColumns_Size(const DenseNumericColumns *columns) {
  return columns->size;
}

size_t DenseNumericColumns_MemoryUsage(const DenseNumericColumns *columns) {
  if (!columns) return 0;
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

bool DenseNumericColumns_Register(DenseNumericColumns *columns, size_t field) {
  if (field >= columns->fieldCount) return false;
  if (columns->byField[field]) return true;
  if (columns->reservedBlocks) return false;
  const DenseNumericAllocator *a = &columns->allocator;
  DenseNumericColumn *col = a->allocate(a->ctx, sizeof(*col));
  if (!col) return false;
  *col = (DenseNumericColumn){.next = columns->first};
  columns->byField[field] = col;
  columns->first = col;
  return true;
}

static size_t blocksFor(size_t rows) {
  return rows / DENSE_NUMERIC_BLOCK_SIZE + (rows % DENSE_NUMERIC_BLOCK_SIZE != 0);
}

static bool reserveColumn(DenseNumericColumn *col, const DenseNumericAllocator *a, size_t count) {
  if (count > col->capacity) {
    size_t capacity = col->capacity * 2;
    if (capacity < count) capacity = count;
    if (capacity > SIZE_MAX / sizeof(*col->blocks)) return false;
    double **blocks = a->allocate(a->ctx, capacity * sizeof(*blocks));
    if (!blocks) return false;
    if (col->blocks) {
      memcpy(blocks, col->blocks, col->allocated * sizeof(*blocks));
      a->deallocate(a->ctx, col->blocks);
    }
    col->blocks = blocks;
    col->capacity = capacity;
  }
  while (col->allocated < count) {
    double *block = a->allocate(a->ctx, DENSE_NUMERIC_BLOCK_BYTES);
    if (!block) return false;
    col->blocks[col->allocated++] = block;
  }
  return true;
}

bool DenseNumericColumns_Reserve(DenseNumericColumns *columns, size_t rows) {
  size_t count = blocksFor(rows);
  if (count <= columns->reservedBlocks) return true;
  if (!columns->first || count > SIZE_MAX / DENSE_NUMERIC_BLOCK_BYTES) return false;
  for (DenseNumericColumn *col = columns->first; col; col = col->next) {
    if (!reserveColumn(col, &columns->allocator, count)) {
      // Keep the previous reservation intact across every column.
      for (DenseNumericColumn *p = columns->first; p; p = p->next) {
        releaseBlocks(p, &columns->allocator, columns->reservedBlocks);
      }
      return false;
    }
  }
  columns->reservedBlocks = count;
  return true;
}

static double *cell(const DenseNumericColumn *col, size_t row) {
  return &col->blocks[row / DENSE_NUMERIC_BLOCK_SIZE][row % DENSE_NUMERIC_BLOCK_SIZE];
}

double DenseNumericColumn_Get(const DenseNumericColumn *col, size_t row) {
  return *cell(col, row);
}

bool DenseNumericColumns_Write(DenseNumericColumns *columns, size_t field, size_t row,
                               double value) {
  const DenseNumericColumn *col = DenseNumericColumns_Find(columns, field);
  if (!col || row >= columns->size) return false;
  *cell(col, row) = value;
  return true;
}

bool DenseNumericColumns_AppendMissing(DenseNumericColumns *columns) {
  const size_t row = columns->size;
  if (row == columns->reservedBlocks * DENSE_NUMERIC_BLOCK_SIZE &&
      !DenseNumericColumns_Reserve(columns, row + 1)) {
    return false;
  }
  for (DenseNumericColumn *col = columns->first; col; col = col->next) {
    *cell(col, row) = NAN;
  }
  columns->size++;
  return true;
}

bool DenseNumericColumns_Erase(DenseNumericColumns *columns, size_t row) {
  if (row >= columns->size) return false;
  const size_t last = --columns->size;
  if (row != last) {
    for (DenseNumericColumn *col = columns->first; col; col = col->next) {
      *cell(col, row) = *cell(col, last);
    }
  }
  return true;
}

bool DenseNumericColumns_HasEmptyBlocks(const DenseNumericColumns *columns) {
  const size_t keep = blocksFor(columns->size);
  for (const DenseNumericColumn *col = columns->first; col; col = col->next) {
    if (col->allocated > keep) return true;
  }
  return false;
}

size_t DenseNumericColumns_Trim(DenseNumericColumns *columns) {
  size_t keep = blocksFor(columns->size);
  size_t freed = 0;
  for (DenseNumericColumn *col = columns->first; col; col = col->next) {
    freed += (col->allocated - keep) * DENSE_NUMERIC_BLOCK_BYTES;
    releaseBlocks(col, &columns->allocator, keep);
  }
  columns->reservedBlocks = keep;
  return freed;
}
