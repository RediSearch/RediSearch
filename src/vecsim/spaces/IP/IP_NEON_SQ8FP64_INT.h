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

struct SQ8FP64IntOps_NEON {
    static constexpr size_t block = 16;
    static constexpr size_t min_dim = SQ8FP64_INT_MIN_DIM_NEON;
    static_assert(min_dim >= block, "the tail reloads the last full block");

    struct Acc {
        // The low and high byte halves feed separate dot accumulators.
        uint32x4_t ab0 = vdupq_n_u32(0);
        uint32x4_t ab1 = vdupq_n_u32(0);
        uint32x4_t aa = vdupq_n_u32(0);
        uint32x4_t dd = vdupq_n_u32(0);
        uint32x4_t sum_a = vdupq_n_u32(0);
        uint32x4_t sum_b = vdupq_n_u32(0);
    };

    // vmull_u8 products (at most 255^2) fit uint16; vpadalq_u16 sums them into uint32 lanes.
    __attribute__((always_inline)) static inline void addProducts(uint32x4_t &lo, uint32x4_t &hi,
                                                                  uint8x16_t x, uint8x16_t y) {
        lo = vpadalq_u16(lo, vmull_u8(vget_low_u8(x), vget_low_u8(y)));
        hi = vpadalq_u16(hi, vmull_high_u8(x, y));
    }

    template <SQ8FP64Kernel Kernel>
    __attribute__((always_inline)) static inline void add(Acc &acc, uint8x16_t va, uint8x16_t vb) {
        addProducts(acc.ab0, acc.ab1, va, vb);
        acc.sum_a = vpadalq_u16(acc.sum_a, vpaddlq_u8(va));
        acc.sum_b = vpadalq_u16(acc.sum_b, vpaddlq_u8(vb));
        if constexpr (Kernel == SQ8FP64Kernel::L2) {
            addProducts(acc.aa, acc.aa, va, va);
            const uint8x16_t d = vabdq_u8(va, vb); // (a - b)^2 == |a - b|^2
            addProducts(acc.dd, acc.dd, d, d);
        }
    }

    template <SQ8FP64Kernel Kernel>
    __attribute__((always_inline)) static inline void step(Acc &acc, const uint8_t *a,
                                                           const uint8_t *b) {
        add<Kernel>(acc, vld1q_u8(a), vld1q_u8(b));
    }

    // Reloads the block that ends at a + n and zeroes its first block - n codes.
    template <SQ8FP64Kernel Kernel, unsigned char n>
    __attribute__((always_inline)) static inline void tail(Acc &acc, const uint8_t *a,
                                                           const uint8_t *b) {
        const uint8x16_t keep = vld1q_u8(SQ8FP64TailMask<block>::bytes.data() + n);
        add<Kernel>(acc, vandq_u8(vld1q_u8(a + n - block), keep),
                    vandq_u8(vld1q_u8(b + n - block), keep));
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

template <unsigned char residual> // 0..15
double SQ8FP64_INT_InnerProductSIMD16_NEON(const void *left, const void *right, size_t dim) {
    return SQ8FP64_IntegerDistance<SQ8FP64IntOps_NEON, SQ8FP64Kernel::IP, residual>(left, right,
                                                                                    dim);
}

template <unsigned char residual> // 0..15
double SQ8FP64_INT_L2SqrSIMD16_NEON(const void *left, const void *right, size_t dim) {
    return SQ8FP64_IntegerDistance<SQ8FP64IntOps_NEON, SQ8FP64Kernel::L2, residual>(left, right,
                                                                                    dim);
}

} // namespace spaces
