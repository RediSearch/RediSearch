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

struct SQ8FP64IntOps_AVX512F_BW_VL_VNNI {
    static constexpr size_t block = 64;
    static constexpr size_t min_dim = 1;

    struct Acc {
        // The low and high byte halves feed separate dot accumulators, which breaks the vpdpwssd
        // dependency chain.
        __m512i ab0 = _mm512_setzero_si512();
        __m512i ab1 = _mm512_setzero_si512();
        __m512i aa = _mm512_setzero_si512();
        __m512i dd = _mm512_setzero_si512();
        __m512i sum_a = _mm512_setzero_si512();
        __m512i sum_b = _mm512_setzero_si512();
    };

    template <SQ8FP64Kernel Kernel>
    __attribute__((always_inline)) static inline void add(Acc &acc, __m512i a, __m512i b) {
        const __m512i zero = _mm512_setzero_si512();
        const __m512i a_lo = _mm512_unpacklo_epi8(a, zero);
        const __m512i a_hi = _mm512_unpackhi_epi8(a, zero);
        const __m512i b_lo = _mm512_unpacklo_epi8(b, zero);
        const __m512i b_hi = _mm512_unpackhi_epi8(b, zero);
        acc.ab0 = _mm512_dpwssd_epi32(acc.ab0, a_lo, b_lo);
        acc.ab1 = _mm512_dpwssd_epi32(acc.ab1, a_hi, b_hi);
        acc.sum_a = _mm512_add_epi64(acc.sum_a, _mm512_sad_epu8(a, zero));
        acc.sum_b = _mm512_add_epi64(acc.sum_b, _mm512_sad_epu8(b, zero));
        if constexpr (Kernel == SQ8FP64Kernel::L2) {
            acc.aa = _mm512_dpwssd_epi32(_mm512_dpwssd_epi32(acc.aa, a_lo, a_lo), a_hi, a_hi);
            const __m512i d_lo = _mm512_sub_epi16(a_lo, b_lo);
            const __m512i d_hi = _mm512_sub_epi16(a_hi, b_hi);
            acc.dd = _mm512_dpwssd_epi32(_mm512_dpwssd_epi32(acc.dd, d_lo, d_lo), d_hi, d_hi);
        }
    }

    template <SQ8FP64Kernel Kernel>
    __attribute__((always_inline)) static inline void step(Acc &acc, const uint8_t *a,
                                                           const uint8_t *b) {
        add<Kernel>(acc, _mm512_loadu_si512(a), _mm512_loadu_si512(b));
    }

    // Masked-out bytes load as zero.
    template <SQ8FP64Kernel Kernel, unsigned char n>
    __attribute__((always_inline)) static inline void tail(Acc &acc, const uint8_t *a,
                                                           const uint8_t *b) {
        constexpr __mmask64 mask = (__mmask64{1} << n) - 1;
        add<Kernel>(acc, _mm512_maskz_loadu_epi8(mask, a), _mm512_maskz_loadu_epi8(mask, b));
    }

    __attribute__((always_inline)) static inline SQ8FP64CodeSums reduce(const Acc &acc) {
        SQ8FP64CodeSums s;
        s.a = _mm512_reduce_add_epi64(acc.sum_a);
        s.b = _mm512_reduce_add_epi64(acc.sum_b);
        // Each int32 reduction is at most 255^2 * UINT8_MAX_EXACT_SIMD_DIM, so it cannot wrap.
        s.ab = static_cast<int64_t>(_mm512_reduce_add_epi32(acc.ab0)) +
               _mm512_reduce_add_epi32(acc.ab1);
        s.aa = _mm512_reduce_add_epi32(acc.aa);
        s.dd = _mm512_reduce_add_epi32(acc.dd);
        return s;
    }
};

template <unsigned char residual> // 0..63
double SQ8FP64_INT_InnerProductSIMD64_AVX512F_BW_VL_VNNI(const void *left, const void *right,
                                                         size_t dim) {
    return SQ8FP64_IntegerDistance<SQ8FP64IntOps_AVX512F_BW_VL_VNNI, SQ8FP64Kernel::IP, residual>(
        left, right, dim);
}

template <unsigned char residual> // 0..63
double SQ8FP64_INT_L2SqrSIMD64_AVX512F_BW_VL_VNNI(const void *left, const void *right, size_t dim) {
    return SQ8FP64_IntegerDistance<SQ8FP64IntOps_AVX512F_BW_VL_VNNI, SQ8FP64Kernel::L2, residual>(
        left, right, dim);
}

} // namespace spaces
