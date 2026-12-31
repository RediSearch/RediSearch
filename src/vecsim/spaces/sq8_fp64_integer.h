/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include <cassert>
#include <cstdint>
#include "vecsim/spaces/spaces.h"
#include "vecsim/spaces/sq8_fp64_operands.h"

// Stored-to-stored FP64 SQ8 distances from exact integer sums over the codes, in one pass.
//
// With x_i = min_a + delta_a * a_i and y_i = min_b + delta_b * b_i:
//   IP = dim * min_a * min_b + min_a * delta_b * sum(b) + min_b * delta_a * sum(a)
//        + delta_a * delta_b * sum(a * b)
// L2 expands the scalar kernel's residual (min_a - min_b) + (delta_a - delta_b) * a_i
// + delta_b * (a_i - b_i), so its largest term, delta_b^2 * sum((a - b)^2), does not cancel when
// the vectors are close.
//
// Every sum is exact while dim <= UINT8_MAX_EXACT_SIMD_DIM, where 255^2 * dim fits int32; only
// the final combination rounds. Its error is relative to the combined terms rather than to the
// result, which is far below the SQ8 reconstruction error.
namespace spaces {

// The smallest dim of each fixed-width integer tier: its residual step loads one block from
// element 0 and masks off the codes past the residual, so the dim must cover that block. The
// dispatchers gate the tiers on these.
constexpr size_t SQ8FP64_INT_MIN_DIM_AVX2 = 32;         // one 32-byte register
constexpr size_t SQ8FP64_INT_MIN_DIM_NEON = 16;         // one 16-byte register
constexpr size_t SQ8FP64_INT_MIN_DIM_NEON_DOTPROD = 32; // two 16-byte registers
// VNNI handles any dim, but below 32 its code sums save nothing over the double tiers. The
// code-sum algebra can also round an ULP away from the scalar kernel, so it promises no exact
// equality.
constexpr size_t SQ8FP64_INT_MIN_DIM_VNNI = 32;
// SVE handles any dim too, but on ARM the code sums already beat the double tiers at 16, where the
// NEON integer tier starts.
constexpr size_t SQ8FP64_INT_MIN_DIM_SVE = SQ8FP64_INT_MIN_DIM_NEON;

struct SQ8FP64CodeSums {
    int64_t a = 0;
    int64_t b = 0;
    int64_t ab = 0;
    // L2 only.
    int64_t aa = 0;
    int64_t dd = 0; // sum((a - b)^2)
};

template <SQ8FP64Kernel Kernel>
__attribute__((always_inline)) static inline double
SQ8FP64_CombineCodeSums(const SQ8FP64Operands &op, size_t dim, const SQ8FP64CodeSums &s) {
    const double n = static_cast<double>(dim);
    if constexpr (Kernel == SQ8FP64Kernel::IP) {
        return SQ8FP64_Finish<Kernel>(op, dim,
                                      n * op.min_a * op.min_b +
                                          op.min_a * op.delta_b * static_cast<double>(s.b) +
                                          op.min_b * op.delta_a * static_cast<double>(s.a) +
                                          op.delta_a * op.delta_b * static_cast<double>(s.ab));
    } else {
        static_assert(Kernel == SQ8FP64Kernel::L2);
        const double dm = op.min_a - op.min_b;
        const double ddelta = op.delta_a - op.delta_b;
        const double db = op.delta_b;
        const double sum_a = static_cast<double>(s.a);
        const double sum_diff = static_cast<double>(s.a - s.b);
        const double sum_a_diff = static_cast<double>(s.aa - s.ab); // sum(a * (a - b))
        return SQ8FP64_Finish<Kernel>(op, dim,
                                      n * dm * dm + 2 * dm * (ddelta * sum_a + db * sum_diff) +
                                          ddelta * ddelta * static_cast<double>(s.aa) +
                                          2 * ddelta * db * sum_a_diff +
                                          db * db * static_cast<double>(s.dd));
    }
}

} // namespace spaces
