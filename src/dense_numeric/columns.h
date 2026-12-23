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

#define DENSE_NUMERIC_BLOCK_SIZE 512u
#define DENSE_NUMERIC_BLOCK_BYTES (DENSE_NUMERIC_BLOCK_SIZE * sizeof(double))

// The owner serializes mutations and maps documents to compact row numbers.
// All registered fields share the same row count.
typedef struct DenseNumericColumns DenseNumericColumns;
typedef struct DenseNumericColumn DenseNumericColumn;

typedef struct {
  void *ctx;
  void *(*allocate)(void *ctx, size_t bytes);
  void (*deallocate)(void *ctx, void *ptr);
} DenseNumericAllocator;

// Field IDs are schema ordinals in [0, fieldCount). Register all participating
// fields before reserving blocks or appending the first row.
DenseNumericColumns *DenseNumericColumns_New(DenseNumericAllocator allocator, size_t fieldCount);
void DenseNumericColumns_Free(DenseNumericColumns *columns);
bool DenseNumericColumns_Register(DenseNumericColumns *columns, size_t field);
// Extend an empty table after ALTER. Return true if new fields can be registered.
// Existing columns keep their blocks until trim, regardless of the new schema size.
bool DenseNumericColumns_ExtendSchema(DenseNumericColumns **columns, size_t fieldCount);
size_t DenseNumericColumns_Size(const DenseNumericColumns *columns);
size_t DenseNumericColumns_MemoryUsage(const DenseNumericColumns *columns);

// Reserve capacity for the given total row count, leaving the logical size unchanged.
// A failed allocation preserves existing values. Trim also reclaims unused reservations.
bool DenseNumericColumns_Reserve(DenseNumericColumns *columns, size_t rows);
bool DenseNumericColumns_AppendMissing(DenseNumericColumns *columns);
bool DenseNumericColumns_Write(DenseNumericColumns *columns, size_t field, size_t row,
                               double value);

// Erase fills the hole from the last row. The owner updates the moved row's ID.
// Trim releases only whole unused blocks and returns the number of bytes freed.
bool DenseNumericColumns_Erase(DenseNumericColumns *columns, size_t row);
bool DenseNumericColumns_HasEmptyBlocks(const DenseNumericColumns *columns);
size_t DenseNumericColumns_Trim(DenseNumericColumns *columns);

// Borrow until the next mutation. A missing numeric value reads as NaN.
// The caller supplies a registered column and a row below DenseNumericColumns_Size.
const DenseNumericColumn *DenseNumericColumns_Find(const DenseNumericColumns *columns,
                                                   size_t field);
double DenseNumericColumn_Get(const DenseNumericColumn *column, size_t row);

#ifdef __cplusplus
}
#endif
#endif
