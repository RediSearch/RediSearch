/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include "vecsim/memory/vecsim_malloc.h"
#include "vecsim/types/bfloat16.h"
#include "vecsim/types/float16.h"
#include "compute_norm.h"
#include <cmath>
#include <cstring>
#include <memory>

using bfloat16 = vecsim_types::bfloat16;
using float16 = vecsim_types::float16;

namespace spaces {

template <typename DataType>
static inline void normalizeVector_imp(void *vec, const size_t dim) {
    DataType *input_vector = (DataType *)vec;
    // Stay in double: squaring overflows large floats, and a float norm loses subnormal precision.
    double sum = 0;

    for (size_t i = 0; i < dim; i++) {
        sum += (double)input_vector[i] * (double)input_vector[i];
    }
    double norm = sqrt(sum);

    for (size_t i = 0; i < dim; i++) {
        input_vector[i] = (DataType)(input_vector[i] / norm);
    }
}

template <bool is_little>
static inline void bfloat16_normalizeVector(void *vec, const size_t dim) {
    bfloat16 *input_vector = (bfloat16 *)vec;

    // Squares of small bfloat16 values underflow in float.
    double sum = 0;

    for (size_t i = 0; i < dim; i++) {
        float val = vecsim_types::bfloat16_to_float32<is_little>(input_vector[i]);
        sum += (double)val * (double)val;
    }

    double norm = sqrt(sum);

    for (size_t i = 0; i < dim; i++) {
        float val = vecsim_types::bfloat16_to_float32<is_little>(input_vector[i]);
        input_vector[i] = vecsim_types::float_to_bf16((float)(val / norm));
    }
}

static inline void float16_normalizeVector(void *vec, size_t dim, VecSimAllocator *owner) {
    auto *input = static_cast<float16 *>(vec);
    if (dim == 0 || dim > PTRDIFF_MAX / sizeof(float)) {
        return;
    }

    // VecSim_Normalize has no owning index. Use the configured backend directly in that case.
    const size_t bytes = dim * sizeof(float);
    auto release = [owner](void *p) { owner ? owner->free_allocation(p) : vecsim_free(p); };
    std::unique_ptr<void, decltype(release)> buffer(
        owner ? owner->allocate(bytes) : vecsim_malloc(bytes), release);
    // If allocation fails, convert again in the second pass.
    auto *cache = static_cast<float *>(buffer.get());

    float sum = 0;
    for (size_t i = 0; i < dim; ++i) {
        float val = vecsim_types::FP16_to_FP32(input[i]);
        if (cache) {
            cache[i] = val;
        }
        sum += val * val;
    }

    float norm = sqrt(sum);
    for (size_t i = 0; i < dim; ++i) {
        float val = cache ? cache[i] : vecsim_types::FP16_to_FP32(input[i]);
        input[i] = vecsim_types::FP32_to_FP16(val / norm);
    }
}

template <typename DataType>
static inline void integer_normalizeVector(void *vec, const size_t dim) {
    DataType *input_vector = static_cast<DataType *>(vec);

    float norm = IntegralType_ComputeNorm<DataType>(input_vector, dim);

    // The norm follows a one-byte element payload and may be unaligned for odd dimensions.
    std::memcpy(input_vector + dim, &norm, sizeof(norm));
}

} // namespace spaces
