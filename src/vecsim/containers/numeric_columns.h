/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include "dense_numeric/columns.h"
#include "vecsim/memory/vecsim_malloc.h"
#include <memory>

struct NumericColumnsDeleter {
    void operator()(DenseNumericColumns *store) const { DenseNumericColumns_Free(store); }
};
using NumericColumnsPtr = std::unique_ptr<DenseNumericColumns, NumericColumnsDeleter>;

// The owning index retains its allocator until after its columns are destroyed.
inline NumericColumnsPtr makeNumericColumns(VecSimAllocator &allocator, bool (*reserve)(size_t),
                                            void (*release)(size_t)) {
    return NumericColumnsPtr(DenseNumericColumns_New({
        .ctx = &allocator,
        .allocate = [](void *ctx,
                       size_t n) { return static_cast<VecSimAllocator *>(ctx)->allocate(n); },
        .deallocate = [](void *ctx,
                         void *ptr) { static_cast<VecSimAllocator *>(ctx)->free_allocation(ptr); },
        .reserve = reserve,
        .release = release,
    }));
}
