/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include <array>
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

// The smallest dim of each tier whose tail reloads its last full block, which needs one block.
// The dispatchers gate the tiers on these.
constexpr size_t SQ8FP64_INT_MIN_DIM_AVX2 = 32;
constexpr size_t SQ8FP64_INT_MIN_DIM_NEON = 16;
constexpr size_t SQ8FP64_INT_MIN_DIM_NEON_DOTPROD = 32;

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
        return n * dm * dm + 2 * dm * (ddelta * sum_a + db * sum_diff) +
               ddelta * ddelta * static_cast<double>(s.aa) + 2 * ddelta * db * sum_a_diff +
               db * db * static_cast<double>(s.dd);
    }
}

// Zero for the first `block` bytes, then all ones: loading `block` bytes from offset n keeps the
// last n bytes of a block.
template <size_t block>
struct SQ8FP64TailMask {
    static constexpr std::array<uint8_t, 2 * block> bytes = [] {
        std::array<uint8_t, 2 * block> mask{};
        for (size_t i = block; i < 2 * block; ++i) {
            mask[i] = 0xFF;
        }
        return mask;
    }();
};

// The integer pass shared by the fixed-width tiers. Ops supplies:
//   block (codes per step), min_dim, Acc (its accumulators), step<Kernel>(acc, a, b) for one
//   block, tail<Kernel, n>(acc, a, b) for the n < block codes that start at a and b, and
//   reduce(acc) -> SQ8FP64CodeSums.
// A tail either masks its loads or reloads the last full block and zeroes the codes the loop
// already covered; zero codes add nothing to any sum. The latter needs dim >= block, which Ops
// states as min_dim. Valid for dims in [Ops::min_dim, UINT8_MAX_EXACT_SIMD_DIM].
template <typename Ops, SQ8FP64Kernel Kernel, unsigned char residual> // 0..block-1
double SQ8FP64_IntegerDistance(const void *left, const void *right, size_t dim) {
    static_assert(residual < Ops::block);
    assert(dim >= Ops::min_dim && dim <= UINT8_MAX_EXACT_SIMD_DIM);
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(left, right, dim);
    typename Ops::Acc acc;
    const size_t body = dim - residual;
    for (size_t i = 0; i < body; i += Ops::block) {
        Ops::template step<Kernel>(acc, op.a + i, op.b + i);
    }
    if constexpr (residual) {
        Ops::template tail<Kernel, residual>(acc, op.a + body, op.b + body);
    }
    return SQ8FP64_CombineCodeSums<Kernel>(op, dim, Ops::reduce(acc));
}

} // namespace spaces
