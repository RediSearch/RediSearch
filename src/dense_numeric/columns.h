/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#ifndef RS_DENSE_NUMERIC_COLUMNS_H__
#define RS_DENSE_NUMERIC_COLUMNS_H__

#include <stdbool.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

// A row is a compact position assigned by the owner. The owner serializes mutations
// and keeps rows stable while reading. No document or vector identifiers are stored.
typedef struct DenseNumericColumns DenseNumericColumns;

#define DENSE_NUMERIC_BLOCK_SIZE 512u
#define DENSE_NUMERIC_BLOCK_BYTES (DENSE_NUMERIC_BLOCK_SIZE * sizeof(double))

// The context must outlive the store. Allocate returns malloc-aligned memory or
// NULL. Only value blocks count against the optional payload budget. Supply both
// budget callbacks or neither.
typedef struct {
  void *ctx;
  void *(*allocate)(void *ctx, size_t bytes);
  void (*deallocate)(void *ctx, void *ptr);
  bool (*reserve)(size_t bytes);
  void (*release)(size_t bytes);
} DenseNumericAllocator;

// Read-only view borrowed until the next mutation. Bind a field once before a scan.
typedef struct {
  size_t size;
  double **blocks;
} DenseNumericColumn;

// Returns NULL on allocation failure or an incomplete allocator.
DenseNumericColumns *DenseNumericColumns_New(DenseNumericAllocator allocator);
void DenseNumericColumns_Free(DenseNumericColumns *columns);

// Live bytes including directory capacity and partially filled value blocks.
size_t DenseNumericColumns_MemoryUsage(const DenseNumericColumns *columns);

// Register fields before the first row is complete. The owner must populate each
// registered field for every row. Registering the same field twice is a no-op.
bool DenseNumericColumns_Register(DenseNumericColumns *columns, size_t field);

// Returns NULL for an unknown field or a disabled store. The caller checks that
// size covers its current row count before accessing the column.
const DenseNumericColumn *DenseNumericColumns_Find(const DenseNumericColumns *columns,
                                                   size_t field);

// The caller supplies a valid row. The contiguous run ends at the block boundary
// or the column end, whichever comes first.
static inline const double *DenseNumericColumn_At(const DenseNumericColumn *column, size_t row) {
  return column->blocks[row / DENSE_NUMERIC_BLOCK_SIZE] + row % DENSE_NUMERIC_BLOCK_SIZE;
}

// Update a row or append the last row of a column. A new field can start only
// at the first row. A missing number is represented by NaN. An allocation failure
// or an inconsistent row position discards all columns and disables the store.
bool DenseNumericColumns_Write(DenseNumericColumns *columns, size_t field, size_t row,
                               size_t rowCount, double value);

// Append a missing value to each field before the real values are available.
// A failed append or inconsistent move invalidates the entire destination.
bool DenseNumericColumns_AppendMissing(DenseNumericColumns *columns, size_t row);

// Copy by field ID, independently of the field registration order in each store.
bool DenseNumericColumns_CopyRow(DenseNumericColumns *dst, size_t to,
                                 const DenseNumericColumns *src, size_t from);

// Replace row with the last row and release any block made empty by the removal.
bool DenseNumericColumns_Erase(DenseNumericColumns *columns, size_t row, size_t last);

#ifdef __cplusplus
}
#endif
#endif
