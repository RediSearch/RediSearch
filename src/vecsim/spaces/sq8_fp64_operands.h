/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include <cmath>
#include <cstddef>
#include <cstdint>
#include "vecsim/spaces/sq8_fp64.h"
#include "vecsim/types/sq8_fp64.h"
#include "vecsim/utils/alignment.h"

// Operands shared by the scalar FP64 SQ8 kernels (sq8_fp64.cpp) and their SIMD versions. The
// SIMD translation units are compiled with different target flags, so every function here has
// internal linkage: an inline function with external linkage would let the linker pick one
// tier's copy for all of them.
namespace spaces {

// Every FP64 SQ8 kernel sums lhs_i * rhs_i over the dimension, where x_i are the codes of `a`
// and y_i are the codes (stored) or the FP64 values (query) of `b`:
//   IP:       lhs_i = min_a + delta_a * x_i,  rhs_i = min_b + delta_b * y_i
//   IPQuery:  lhs_i = x_i,                    rhs_i = y_i
//   L2:       lhs_i = rhs_i = (min_a - min_b) + (delta_a - delta_b) * x_i + delta_b * (x_i - y_i)
//   L2Query:  lhs_i = rhs_i = delta_a * x_i + (min_a - y_i)
// The IP kernels return 1 - sum; IPQuery first expands sum to min_a * sum(y) + delta_a * sum, with
// sum(y) read from the query blob (see sq8_fp64::query_metadata_count), which saves a multiply
// per element. sum(y) is accumulated in order, so its rounding adds an error of up to about
// (dim - 1) * eps * |min_a| * sum(|y|). That stays below the quantization error of up to
// delta_a / 2 * sum(|y|) unless |min_a| exceeds delta_a by about 2e15 / dim. The scalar reference
// sums the per-element products instead. The L2 residuals subtract the offsets before scaling, so a
// small difference between vectors with a large common offset survives.
enum class SQ8FP64Kernel { IP, IPQuery, L2, L2Query };

struct SQ8FP64Operands {
    const uint8_t *a;
    const uint8_t *b;
    double min_a;
    double delta_a;
    // Zero for the query kernels.
    double min_b;
    double delta_b;
};

static inline double SQ8FP64_Metadata(const void *blob, size_t dim, size_t index) {
    return load_unaligned<double>(static_cast<const uint8_t *>(blob) +
                                  vecsim_types::sq8_fp64::data_bytes_count(dim) +
                                  index * sizeof(double));
}

template <SQ8FP64Kernel Kernel>
static inline SQ8FP64Operands SQ8FP64_GetOperands(const void *left, const void *right, size_t dim) {
    using vecsim_types::sq8_fp64;
    constexpr bool query = Kernel == SQ8FP64Kernel::IPQuery || Kernel == SQ8FP64Kernel::L2Query;
    SQ8FP64Operands operands{static_cast<const uint8_t *>(left),
                             static_cast<const uint8_t *>(right),
                             SQ8FP64_Metadata(left, dim, sq8_fp64::MIN_VAL),
                             SQ8FP64_Metadata(left, dim, sq8_fp64::DELTA),
                             query ? 0.0 : SQ8FP64_Metadata(right, dim, sq8_fp64::MIN_VAL),
                             query ? 0.0 : SQ8FP64_Metadata(right, dim, sq8_fp64::DELTA)};
    // Put the larger delta first so a constant vector's delta cannot erase a smaller step.
    if constexpr (Kernel == SQ8FP64Kernel::L2) {
        if (operands.delta_a < operands.delta_b) {
            operands = {operands.b,       operands.a,     operands.min_b,
                        operands.delta_b, operands.min_a, operands.delta_a};
        }
    }
    return operands;
}

// The SIMD kernels combine whole-vector sums, forming products the scalar kernel never does, and
// accumulate per lane, in a different order. Either can overflow (inf * 0, inf - inf) where the
// scalar sum stays finite, or underflow a positive L2 term away and leave a negative distance. Such
// results are recomputed by the scalar kernel. An underflow that leaves the L2 positive is not
// detected, so subnormal distances are approximate.
template <SQ8FP64Kernel Kernel>
static inline double SQ8FP64_Finish(const SQ8FP64Operands &op, size_t dim, double sum) {
    using K = SQ8FP64Kernel;
    constexpr bool l2 = Kernel == K::L2 || Kernel == K::L2Query;
    double result = sum;
    if constexpr (Kernel == K::IPQuery) {
        const double y_sum = load_unaligned<double>(op.b + dim * sizeof(double));
        result = 1.0 - (op.min_a * y_sum + op.delta_a * sum);
    } else if constexpr (Kernel == K::IP) {
        result = 1.0 - sum;
    }
    if (__builtin_expect(!std::isfinite(result) || (l2 && result < 0.0), 0)) {
        if constexpr (Kernel == K::IP) {
            return IP_SQ8FP64(op.a, op.b, dim);
        } else if constexpr (Kernel == K::IPQuery) {
            return IP_SQ8FP64_FP64(op.a, op.b, dim);
        } else if constexpr (Kernel == K::L2) {
            return L2_SQ8FP64(op.a, op.b, dim);
        } else {
            return L2_SQ8FP64_FP64(op.a, op.b, dim);
        }
    }
    return result;
}

} // namespace spaces
