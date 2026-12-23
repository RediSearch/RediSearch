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

// Start with a NULL store. Register each field once by schema ordinal. The directory
// can move when the schema grows. Existing rows start missing in the new column.
void DenseNumericColumns_Register(DenseNumericColumns **store, size_t field, size_t fieldCount);
void DenseNumericColumns_Free(DenseNumericColumns *columns);
size_t DenseNumericColumns_Size(const DenseNumericColumns *columns);
size_t DenseNumericColumns_MemoryUsage(const DenseNumericColumns *columns);

// Append a missing value to each registered column, growing on block boundaries.
void DenseNumericColumns_AppendMissing(DenseNumericColumns *columns);
bool DenseNumericColumns_Write(DenseNumericColumns *columns, size_t field, size_t row,
                               double value);

// Erase a live row, filling the hole from the last row. The owner updates the moved row's ID.
void DenseNumericColumns_Erase(DenseNumericColumns *columns, size_t row);

// Count whole unused blocks. Detach transfers up to limit blocks to the caller.
// Only the returned pointers may outlive the lock. Free them once after unlocking.
size_t DenseNumericColumns_EmptyBlockCount(const DenseNumericColumns *columns);
size_t DenseNumericColumns_DetachEmptyBlocks(DenseNumericColumns *columns, double **out,
                                             size_t limit);
void DenseNumericColumns_FreeBlocks(double **blocks, size_t count);

// Borrow until the next mutation. A missing numeric value reads as NaN.
// Pass a registered column and a live row, or SIZE_MAX for a document without a row.
const DenseNumericColumn *DenseNumericColumns_Find(const DenseNumericColumns *columns,
                                                   size_t field);
double DenseNumericColumn_Get(const DenseNumericColumn *column, size_t row);

#ifdef __cplusplus
}
#endif
#endif
