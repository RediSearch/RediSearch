/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/space_includes.h"
#include "vecsim/spaces/sq8_fp64_integer.h"

// Stored-to-stored FP64 SQ8 IP and L2 from exact integer code sums (see sq8_fp64_integer.h).
namespace spaces {

struct SQ8FP64IntAcc_AVX512F_BW_VL_VNNI {
    // The low and high byte halves feed separate dot accumulators, which breaks the vpdpwssd
    // dependency chains.
    __m512i ab0 = _mm512_setzero_si512();
    __m512i ab1 = _mm512_setzero_si512();
    __m512i aa0 = _mm512_setzero_si512();
    __m512i aa1 = _mm512_setzero_si512();
    __m512i dd0 = _mm512_setzero_si512();
    __m512i dd1 = _mm512_setzero_si512();
    __m512i sum_a = _mm512_setzero_si512();
    __m512i sum_b = _mm512_setzero_si512();
};

template <SQ8FP64Kernel Kernel>
static inline void SQ8FP64_INT_Accumulate_AVX512F_BW_VL_VNNI(SQ8FP64IntAcc_AVX512F_BW_VL_VNNI &acc,
                                                             __m512i va, __m512i vb) {
    const __m512i zero = _mm512_setzero_si512();
    const __m512i a_lo = _mm512_unpacklo_epi8(va, zero);
    const __m512i a_hi = _mm512_unpackhi_epi8(va, zero);
    const __m512i b_lo = _mm512_unpacklo_epi8(vb, zero);
    const __m512i b_hi = _mm512_unpackhi_epi8(vb, zero);
    acc.ab0 = _mm512_dpwssd_epi32(acc.ab0, a_lo, b_lo);
    acc.ab1 = _mm512_dpwssd_epi32(acc.ab1, a_hi, b_hi);
    acc.sum_a = _mm512_add_epi64(acc.sum_a, _mm512_sad_epu8(va, zero));
    acc.sum_b = _mm512_add_epi64(acc.sum_b, _mm512_sad_epu8(vb, zero));
    if constexpr (Kernel == SQ8FP64Kernel::L2) {
        acc.aa0 = _mm512_dpwssd_epi32(acc.aa0, a_lo, a_lo);
        acc.aa1 = _mm512_dpwssd_epi32(acc.aa1, a_hi, a_hi);
        const __m512i d_lo = _mm512_sub_epi16(a_lo, b_lo);
        const __m512i d_hi = _mm512_sub_epi16(a_hi, b_hi);
        acc.dd0 = _mm512_dpwssd_epi32(acc.dd0, d_lo, d_lo);
        acc.dd1 = _mm512_dpwssd_epi32(acc.dd1, d_hi, d_hi);
    }
}

template <SQ8FP64Kernel Kernel>
static inline void SQ8FP64_INT_Step_AVX512F_BW_VL_VNNI(const uint8_t *&pVect1,
                                                       const uint8_t *&pVect2,
                                                       SQ8FP64IntAcc_AVX512F_BW_VL_VNNI &acc) {
    const __m512i va = _mm512_loadu_si512(pVect1);
    pVect1 += 64;
    const __m512i vb = _mm512_loadu_si512(pVect2);
    pVect2 += 64;
    SQ8FP64_INT_Accumulate_AVX512F_BW_VL_VNNI<Kernel>(acc, va, vb);
}

template <SQ8FP64Kernel Kernel, unsigned char residual> // 0..63
double SQ8FP64_INT_DistanceImp_AVX512F_BW_VL_VNNI(const void *pVect1v, const void *pVect2v,
                                                  size_t dimension) {
    assert(dimension <= UINT8_MAX_EXACT_SIMD_DIM);
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const uint8_t *pEnd1 = pVect1 + dimension;
    SQ8FP64IntAcc_AVX512F_BW_VL_VNNI acc;

    // Masked-out codes load as zero, which adds nothing to any sum.
    if constexpr (residual) {
        constexpr __mmask64 mask = (__mmask64{1} << residual) - 1;
        const __m512i va = _mm512_maskz_loadu_epi8(mask, pVect1);
        pVect1 += residual;
        const __m512i vb = _mm512_maskz_loadu_epi8(mask, pVect2);
        pVect2 += residual;
        SQ8FP64_INT_Accumulate_AVX512F_BW_VL_VNNI<Kernel>(acc, va, vb);
    }

    // The rest is a multiple of 64 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_INT_Step_AVX512F_BW_VL_VNNI<Kernel>(pVect1, pVect2, acc);
    }

    SQ8FP64CodeSums s;
    s.a = _mm512_reduce_add_epi64(acc.sum_a);
    s.b = _mm512_reduce_add_epi64(acc.sum_b);
    // Each sum is at most 255^2 * UINT8_MAX_EXACT_SIMD_DIM, so the int32 lanes and reductions
    // cannot wrap.
    s.ab = _mm512_reduce_add_epi32(_mm512_add_epi32(acc.ab0, acc.ab1));
    s.aa = _mm512_reduce_add_epi32(_mm512_add_epi32(acc.aa0, acc.aa1));
    s.dd = _mm512_reduce_add_epi32(_mm512_add_epi32(acc.dd0, acc.dd1));
    return SQ8FP64_CombineCodeSums<Kernel>(op, dimension, s);
}

template <unsigned char residual> // 0..63
double SQ8FP64_INT_InnerProductSIMD64_AVX512F_BW_VL_VNNI(const void *pVect1v, const void *pVect2v,
                                                         size_t dimension) {
    return SQ8FP64_INT_DistanceImp_AVX512F_BW_VL_VNNI<SQ8FP64Kernel::IP, residual>(pVect1v, pVect2v,
                                                                                   dimension);
}

template <unsigned char residual> // 0..63
double SQ8FP64_INT_L2SqrSIMD64_AVX512F_BW_VL_VNNI(const void *pVect1v, const void *pVect2v,
                                                  size_t dimension) {
    return SQ8FP64_INT_DistanceImp_AVX512F_BW_VL_VNNI<SQ8FP64Kernel::L2, residual>(pVect1v, pVect2v,
                                                                                   dimension);
}

} // namespace spaces
