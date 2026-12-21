/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include <arm_neon.h>
#include "vecsim/spaces/sq8_fp64_integer.h"

// Stored-to-stored FP64 SQ8 IP and L2 from exact integer code sums (see sq8_fp64_integer.h).
namespace spaces {

struct SQ8FP64IntOps_NEON_DOTPROD {
    static constexpr size_t block = 32;
    static constexpr size_t min_dim = SQ8FP64_INT_MIN_DIM_NEON_DOTPROD;
    static_assert(min_dim >= block, "the tail reloads the last full block");

    struct Acc {
        // The two 16-byte halves of a block feed separate dot accumulators.
        uint32x4_t ab0 = vdupq_n_u32(0);
        uint32x4_t ab1 = vdupq_n_u32(0);
        uint32x4_t aa = vdupq_n_u32(0);
        uint32x4_t dd = vdupq_n_u32(0);
        uint32x4_t sum_a = vdupq_n_u32(0);
        uint32x4_t sum_b = vdupq_n_u32(0);
    };

    template <SQ8FP64Kernel Kernel>
    __attribute__((always_inline)) static inline void half(Acc &acc, uint32x4_t &ab, uint8x16_t va,
                                                           uint8x16_t vb) {
        const uint8x16_t ones = vdupq_n_u8(1);
        ab = vdotq_u32(ab, va, vb);
        acc.sum_a = vdotq_u32(acc.sum_a, va, ones);
        acc.sum_b = vdotq_u32(acc.sum_b, vb, ones);
        if constexpr (Kernel == SQ8FP64Kernel::L2) {
            acc.aa = vdotq_u32(acc.aa, va, va);
            const uint8x16_t d = vabdq_u8(va, vb); // (a - b)^2 == |a - b|^2
            acc.dd = vdotq_u32(acc.dd, d, d);
        }
    }

    template <SQ8FP64Kernel Kernel>
    __attribute__((always_inline)) static inline void step(Acc &acc, const uint8_t *a,
                                                           const uint8_t *b) {
        half<Kernel>(acc, acc.ab0, vld1q_u8(a), vld1q_u8(b));
        half<Kernel>(acc, acc.ab1, vld1q_u8(a + 16), vld1q_u8(b + 16));
    }

    // Reloads the block that ends at a + n and zeroes its first block - n codes.
    template <SQ8FP64Kernel Kernel, unsigned char n>
    __attribute__((always_inline)) static inline void tail(Acc &acc, const uint8_t *a,
                                                           const uint8_t *b) {
        const uint8_t *mask = SQ8FP64TailMask<block>::bytes.data() + n;
        const uint8x16_t keep0 = vld1q_u8(mask);
        const uint8x16_t keep1 = vld1q_u8(mask + 16);
        a -= block - n;
        b -= block - n;
        half<Kernel>(acc, acc.ab0, vandq_u8(vld1q_u8(a), keep0), vandq_u8(vld1q_u8(b), keep0));
        half<Kernel>(acc, acc.ab1, vandq_u8(vld1q_u8(a + 16), keep1),
                     vandq_u8(vld1q_u8(b + 16), keep1));
    }

    __attribute__((always_inline)) static inline SQ8FP64CodeSums reduce(const Acc &acc) {
        SQ8FP64CodeSums s;
        s.a = vaddvq_u32(acc.sum_a);
        s.b = vaddvq_u32(acc.sum_b);
        s.ab = static_cast<int64_t>(vaddvq_u32(acc.ab0)) + vaddvq_u32(acc.ab1);
        s.aa = vaddvq_u32(acc.aa);
        s.dd = vaddvq_u32(acc.dd);
        return s;
    }
};

template <unsigned char residual> // 0..31
double SQ8FP64_INT_InnerProductSIMD32_NEON_DOTPROD(const void *left, const void *right,
                                                   size_t dim) {
    return SQ8FP64_IntegerDistance<SQ8FP64IntOps_NEON_DOTPROD, SQ8FP64Kernel::IP, residual>(
        left, right, dim);
}

template <unsigned char residual> // 0..31
double SQ8FP64_INT_L2SqrSIMD32_NEON_DOTPROD(const void *left, const void *right, size_t dim) {
    return SQ8FP64_IntegerDistance<SQ8FP64IntOps_NEON_DOTPROD, SQ8FP64Kernel::L2, residual>(
        left, right, dim);
}

} // namespace spaces
