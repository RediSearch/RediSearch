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

static_assert(SQ8FP64_INT_MIN_DIM_NEON >= 16, "the residual step loads one full register");

// Keeps the first n codes of a register.
template <unsigned char n> // 1..15
constexpr uint8x16_t SQ8FP64_KeepFirst_NEON = {
    0xFF,
    (n > 1) ? 0xFF : 0,
    (n > 2) ? 0xFF : 0,
    (n > 3) ? 0xFF : 0,
    (n > 4) ? 0xFF : 0,
    (n > 5) ? 0xFF : 0,
    (n > 6) ? 0xFF : 0,
    (n > 7) ? 0xFF : 0,
    (n > 8) ? 0xFF : 0,
    (n > 9) ? 0xFF : 0,
    (n > 10) ? 0xFF : 0,
    (n > 11) ? 0xFF : 0,
    (n > 12) ? 0xFF : 0,
    (n > 13) ? 0xFF : 0,
    (n > 14) ? 0xFF : 0,
    0,
};

struct SQ8FP64IntegerSums_NEON {
    // The low and high byte halves feed separate dot accumulators.
    uint32x4_t ab0 = vdupq_n_u32(0);
    uint32x4_t ab1 = vdupq_n_u32(0);
    uint32x4_t sum_a = vdupq_n_u32(0);
    uint32x4_t sum_b = vdupq_n_u32(0);
    // L2 only.
    uint32x4_t aa = vdupq_n_u32(0);
    uint32x4_t dd = vdupq_n_u32(0);
};

// vmull_u8 products (at most 255^2) fit uint16; vpadalq_u16 sums them into uint32 lanes.
static inline void SQ8FP64_AddProducts_NEON(uint8x16_t x, uint8x16_t y, uint32x4_t &lo,
                                            uint32x4_t &hi) {
    lo = vpadalq_u16(lo, vmull_u8(vget_low_u8(x), vget_low_u8(y)));
    hi = vpadalq_u16(hi, vmull_high_u8(x, y));
}

template <SQ8FP64Kernel Kernel>
static inline void SQ8FP64_IntegerOp_NEON(uint8x16_t va, uint8x16_t vb,
                                          SQ8FP64IntegerSums_NEON &acc) {
    SQ8FP64_AddProducts_NEON(va, vb, acc.ab0, acc.ab1);
    acc.sum_a = vpadalq_u16(acc.sum_a, vpaddlq_u8(va));
    acc.sum_b = vpadalq_u16(acc.sum_b, vpaddlq_u8(vb));
    if constexpr (Kernel == SQ8FP64Kernel::L2) {
        SQ8FP64_AddProducts_NEON(va, va, acc.aa, acc.aa);
        const uint8x16_t d = vabdq_u8(va, vb); // (a - b)^2 == |a - b|^2
        SQ8FP64_AddProducts_NEON(d, d, acc.dd, acc.dd);
    }
}

template <SQ8FP64Kernel Kernel>
static inline void SQ8FP64_IntegerStep_NEON(const uint8_t *&pVect1, const uint8_t *&pVect2,
                                            SQ8FP64IntegerSums_NEON &acc) {
    SQ8FP64_IntegerOp_NEON<Kernel>(vld1q_u8(pVect1), vld1q_u8(pVect2), acc);
    pVect1 += 16;
    pVect2 += 16;
}

template <SQ8FP64Kernel Kernel, unsigned char residual> // 0..15
double SQ8FP64_IntegerImp_NEON(const void *pVect1v, const void *pVect2v, size_t dimension) {
    assert(dimension >= SQ8FP64_INT_MIN_DIM_NEON && dimension <= UINT8_MAX_EXACT_SIMD_DIM);
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const uint8_t *pEnd1 = pVect1 + dimension;
    SQ8FP64IntegerSums_NEON acc;

    // A full register from element 0 is in bounds because dimension >= SQ8FP64_INT_MIN_DIM_NEON.
    // The codes past the residual are zeroed, and zero codes add nothing to any sum.
    if constexpr (residual > 0) {
        constexpr uint8x16_t mask = SQ8FP64_KeepFirst_NEON<residual>;
        SQ8FP64_IntegerOp_NEON<Kernel>(vandq_u8(vld1q_u8(pVect1), mask),
                                       vandq_u8(vld1q_u8(pVect2), mask), acc);
        pVect1 += residual;
        pVect2 += residual;
    }

    while (pVect1 < pEnd1) {
        SQ8FP64_IntegerStep_NEON<Kernel>(pVect1, pVect2, acc);
    }

    // Each sum is at most 255^2 * UINT8_MAX_EXACT_SIMD_DIM, so the reductions cannot wrap.
    SQ8FP64CodeSums s;
    s.a = vaddvq_u32(acc.sum_a);
    s.b = vaddvq_u32(acc.sum_b);
    s.ab = static_cast<int64_t>(vaddvq_u32(acc.ab0)) + vaddvq_u32(acc.ab1);
    s.aa = vaddvq_u32(acc.aa);
    s.dd = vaddvq_u32(acc.dd);
    return SQ8FP64_CombineCodeSums<Kernel>(op, dimension, s);
}

template <unsigned char residual> // 0..15
double SQ8FP64_INT_InnerProductSIMD16_NEON(const void *pVect1v, const void *pVect2v,
                                           size_t dimension) {
    return SQ8FP64_IntegerImp_NEON<SQ8FP64Kernel::IP, residual>(pVect1v, pVect2v, dimension);
}

template <unsigned char residual> // 0..15
double SQ8FP64_INT_L2SqrSIMD16_NEON(const void *pVect1v, const void *pVect2v, size_t dimension) {
    return SQ8FP64_IntegerImp_NEON<SQ8FP64Kernel::L2, residual>(pVect1v, pVect2v, dimension);
}

} // namespace spaces
