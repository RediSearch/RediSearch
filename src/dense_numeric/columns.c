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

// A column owns a geometrically grown directory of fixed-size value blocks.
typedef struct FieldColumn {
  DenseNumericColumn data;
  size_t capacity;
  size_t field;
  struct FieldColumn *next;
} FieldColumn;

struct DenseNumericColumns {
  DenseNumericAllocator allocator;
  FieldColumn *fields;
  bool disabled;
};

DenseNumericColumns *DenseNumericColumns_New(DenseNumericAllocator allocator) {
  if (!allocator.allocate || !allocator.deallocate || !!allocator.reserve != !!allocator.release) {
    return NULL;
  }
  DenseNumericColumns *columns = allocator.allocate(allocator.ctx, sizeof(*columns));
  if (columns) {
    *columns = (DenseNumericColumns){.allocator = allocator};
  }
  return columns;
}

static void freeBlock(const DenseNumericAllocator *a, double *block) {
  a->deallocate(a->ctx, block);
  if (a->release) {
    a->release(DENSE_NUMERIC_BLOCK_BYTES);
  }
}

// Do not restart a partial store at an arbitrary suffix of the owner's rows.
static bool disable(DenseNumericColumns *columns) {
  const DenseNumericAllocator *a = &columns->allocator;
  while (columns->fields) {
    FieldColumn *col = columns->fields;
    columns->fields = col->next;
    size_t size = col->data.size;
    size_t blocks = size / DENSE_NUMERIC_BLOCK_SIZE + (size % DENSE_NUMERIC_BLOCK_SIZE != 0);
    for (size_t i = 0; i < blocks; ++i) {
      freeBlock(a, col->data.blocks[i]);
    }
    if (col->data.blocks) {
      a->deallocate(a->ctx, col->data.blocks);
    }
    a->deallocate(a->ctx, col);
  }
  columns->disabled = true;
  return false;
}

void DenseNumericColumns_Free(DenseNumericColumns *columns) {
  if (columns) {
    disable(columns);
    columns->allocator.deallocate(columns->allocator.ctx, columns);
  }
}

size_t DenseNumericColumns_MemoryUsage(const DenseNumericColumns *columns) {
  if (!columns) {
    return 0;
  }
  size_t bytes = sizeof(*columns);
  for (const FieldColumn *col = columns->fields; col; col = col->next) {
    size_t n = col->data.size;
    size_t blocks = n / DENSE_NUMERIC_BLOCK_SIZE + (n % DENSE_NUMERIC_BLOCK_SIZE != 0);
    bytes += sizeof(*col) + col->capacity * sizeof(double *) + blocks * DENSE_NUMERIC_BLOCK_BYTES;
  }
  return bytes;
}

static FieldColumn *findField(const DenseNumericColumns *columns, size_t field) {
  for (FieldColumn *col = columns->fields; col; col = col->next) {
    if (col->field == field) {
      return col;
    }
  }
  return NULL;
}

const DenseNumericColumn *DenseNumericColumns_Find(const DenseNumericColumns *columns,
                                                   size_t field) {
  const FieldColumn *col = columns ? findField(columns, field) : NULL;
  return col ? &col->data : NULL;
}

bool DenseNumericColumns_Register(DenseNumericColumns *columns, size_t field) {
  if (columns->disabled) {
    return false;
  }
  if (findField(columns, field)) {
    return true;
  }
  const DenseNumericAllocator *a = &columns->allocator;
  FieldColumn *col = a->allocate(a->ctx, sizeof(*col));
  if (!col) {
    return disable(columns);
  }
  *col = (FieldColumn){.field = field, .next = columns->fields};
  columns->fields = col;
  return true;
}

static bool addBlock(FieldColumn *col, const DenseNumericAllocator *a) {
  size_t count = col->data.size / DENSE_NUMERIC_BLOCK_SIZE;
  if (count == col->capacity) {
    if (count > SIZE_MAX / sizeof(double *) / 2) {
      return false;
    }
    size_t capacity = count ? 2 * count : 1;
    double **blocks = a->allocate(a->ctx, capacity * sizeof(*blocks));
    if (!blocks) {
      return false;
    }
    if (count) {
      memcpy(blocks, col->data.blocks, count * sizeof(*blocks));
      a->deallocate(a->ctx, col->data.blocks);
    }
    col->data.blocks = blocks;
    col->capacity = capacity;
  }
  if (a->reserve && !a->reserve(DENSE_NUMERIC_BLOCK_BYTES)) {
    return false;
  }
  double *block = a->allocate(a->ctx, DENSE_NUMERIC_BLOCK_BYTES);
  if (!block) {
    if (a->release) {
      a->release(DENSE_NUMERIC_BLOCK_BYTES);
    }
    return false;
  }
  col->data.blocks[count] = block;
  return true;
}

static void setValue(FieldColumn *col, size_t row, double value) {
  col->data.blocks[row / DENSE_NUMERIC_BLOCK_SIZE][row % DENSE_NUMERIC_BLOCK_SIZE] = value;
}

static bool append(DenseNumericColumns *columns, FieldColumn *col, double value) {
  size_t row = col->data.size;
  if (row == SIZE_MAX ||
      (row % DENSE_NUMERIC_BLOCK_SIZE == 0 && !addBlock(col, &columns->allocator))) {
    return disable(columns);
  }
  setValue(col, row, value);
  col->data.size++;
  return true;
}

bool DenseNumericColumns_Write(DenseNumericColumns *columns, size_t field, size_t row,
                               size_t rowCount, double value) {
  if (columns->disabled) {
    return false;
  }
  if (row >= rowCount) {
    return disable(columns);
  }
  FieldColumn *col = findField(columns, field);
  if (!col) {
    // Adding a field to populated rows requires rebuilding it from the source.
    if (rowCount != 1 || !DenseNumericColumns_Register(columns, field)) {
      return false;
    }
    col = findField(columns, field);
  }
  if (col->data.size == rowCount) {
    setValue(col, row, value);
    return true;
  }
  if (col->data.size != row || row != rowCount - 1) {
    return disable(columns);
  }
  return append(columns, col, value);
}

bool DenseNumericColumns_AppendMissing(DenseNumericColumns *columns, size_t row) {
  for (FieldColumn *col = columns->fields; col; col = col->next) {
    if (col->data.size != row) {
      return disable(columns);
    }
    if (!append(columns, col, NAN)) {
      return false;
    }
  }
  return !columns->disabled;
}

bool DenseNumericColumns_CopyRow(DenseNumericColumns *dst, size_t to,
                                 const DenseNumericColumns *src, size_t from) {
  for (FieldColumn *col = dst->fields; col; col = col->next) {
    const DenseNumericColumn *other = DenseNumericColumns_Find(src, col->field);
    if (!other || from >= other->size || to >= col->data.size) {
      return disable(dst);
    }
    setValue(col, to, *DenseNumericColumn_At(other, from));
  }
  return !dst->disabled;
}

bool DenseNumericColumns_Erase(DenseNumericColumns *columns, size_t row, size_t last) {
  for (FieldColumn *col = columns->fields; col; col = col->next) {
    if (row > last || !col->data.size || col->data.size - 1 != last) {
      return disable(columns);
    }
    if (row != last) {
      setValue(col, row, *DenseNumericColumn_At(&col->data, last));
    }
    col->data.size--;
    if (last % DENSE_NUMERIC_BLOCK_SIZE == 0) {
      freeBlock(&columns->allocator, col->data.blocks[last / DENSE_NUMERIC_BLOCK_SIZE]);
    }
  }
  return !columns->disabled;
}
