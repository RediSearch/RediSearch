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

DenseNumericColumns *DenseNumericColumns_New(size_t fieldCount) {
  RS_ASSERT_ALWAYS(fieldCount <=
                   (SIZE_MAX - sizeof(DenseNumericColumns)) / sizeof(DenseNumericColumn *));
  size_t bytes = sizeof(DenseNumericColumns) + fieldCount * sizeof(DenseNumericColumn *);
  DenseNumericColumns *columns = rm_calloc(1, bytes);
  columns->fieldCount = fieldCount;
  return columns;
}

static void releaseBlocks(DenseNumericColumn *col, size_t keep) {
  while (col->allocated > keep) {
    rm_free(col->blocks[--col->allocated]);
  }
}

void DenseNumericColumns_Free(DenseNumericColumns *columns) {
  while (columns->first) {
    DenseNumericColumn *col = columns->first;
    columns->first = col->next;
    releaseBlocks(col, 0);
    rm_free(col->blocks);
    rm_free(col);
  }
  rm_free(columns);
}

size_t DenseNumericColumns_FieldCount(const DenseNumericColumns *columns) {
  return columns->fieldCount;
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

void DenseNumericColumns_Register(DenseNumericColumns *columns, size_t field) {
  RS_ASSERT_ALWAYS(field < columns->fieldCount && !columns->byField[field]);
  RS_ASSERT_ALWAYS(!columns->first || !columns->first->allocated);
  DenseNumericColumn *col = rm_calloc(1, sizeof(*col));
  col->next = columns->first;
  columns->byField[field] = col;
  columns->first = col;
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

void DenseNumericColumns_AppendMissing(DenseNumericColumns *columns) {
  RS_ASSERT_ALWAYS(columns->first);
  const size_t row = columns->size;
  // All columns grow and trim together. A delete can leave the next block reusable.
  if (row % DENSE_NUMERIC_BLOCK_SIZE == 0 &&
      row / DENSE_NUMERIC_BLOCK_SIZE == columns->first->allocated) {
    for (DenseNumericColumn *col = columns->first; col; col = col->next) {
      appendBlock(col);
    }
  }
  for (DenseNumericColumn *col = columns->first; col; col = col->next) {
    *cell(col, row) = NAN;
  }
  columns->size++;
}

void DenseNumericColumns_Erase(DenseNumericColumns *columns, size_t row) {
  RS_ASSERT(row < columns->size);
  const size_t last = --columns->size;
  if (row != last) {
    for (DenseNumericColumn *col = columns->first; col; col = col->next) {
      *cell(col, row) = *cell(col, last);
    }
  }
}

bool DenseNumericColumns_HasEmptyBlocks(const DenseNumericColumns *columns) {
  return columns->first && columns->first->allocated > blocksFor(columns->size);
}

size_t DenseNumericColumns_Trim(DenseNumericColumns *columns) {
  size_t keep = blocksFor(columns->size);
  size_t freed = 0;
  for (DenseNumericColumn *col = columns->first; col; col = col->next) {
    freed += (col->allocated - keep) * DENSE_NUMERIC_BLOCK_BYTES;
    releaseBlocks(col, keep);
  }
  return freed;
}
