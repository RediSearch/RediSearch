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

struct SQ8FP64IntAcc_AVX2 {
    // The low and high byte halves feed separate dot accumulators.
    __m256i ab0 = _mm256_setzero_si256();
    __m256i ab1 = _mm256_setzero_si256();
    __m256i aa = _mm256_setzero_si256();
    __m256i dd = _mm256_setzero_si256();
    __m256i sum_a = _mm256_setzero_si256();
    __m256i sum_b = _mm256_setzero_si256();
};

// Codes are widened in-lane to 16 bits; madd_epi16 then sums pairs of products (at most
// 2 * 255^2) into int32 lanes.
template <SQ8FP64Kernel Kernel>
static inline void SQ8FP64_INT_Accumulate_AVX2(SQ8FP64IntAcc_AVX2 &acc, __m256i va, __m256i vb) {
    const __m256i zero = _mm256_setzero_si256();
    const __m256i a_lo = _mm256_unpacklo_epi8(va, zero);
    const __m256i a_hi = _mm256_unpackhi_epi8(va, zero);
    const __m256i b_lo = _mm256_unpacklo_epi8(vb, zero);
    const __m256i b_hi = _mm256_unpackhi_epi8(vb, zero);
    acc.ab0 = _mm256_add_epi32(acc.ab0, _mm256_madd_epi16(a_lo, b_lo));
    acc.ab1 = _mm256_add_epi32(acc.ab1, _mm256_madd_epi16(a_hi, b_hi));
    acc.sum_a = _mm256_add_epi64(acc.sum_a, _mm256_sad_epu8(va, zero));
    acc.sum_b = _mm256_add_epi64(acc.sum_b, _mm256_sad_epu8(vb, zero));
    if constexpr (Kernel == SQ8FP64Kernel::L2) {
        acc.aa = _mm256_add_epi32(
            acc.aa, _mm256_add_epi32(_mm256_madd_epi16(a_lo, a_lo), _mm256_madd_epi16(a_hi, a_hi)));
        const __m256i d_lo = _mm256_sub_epi16(a_lo, b_lo);
        const __m256i d_hi = _mm256_sub_epi16(a_hi, b_hi);
        acc.dd = _mm256_add_epi32(
            acc.dd, _mm256_add_epi32(_mm256_madd_epi16(d_lo, d_lo), _mm256_madd_epi16(d_hi, d_hi)));
    }
}

template <SQ8FP64Kernel Kernel>
static inline void SQ8FP64_INT_Step_AVX2(const uint8_t *&pVect1, const uint8_t *&pVect2,
                                         SQ8FP64IntAcc_AVX2 &acc) {
    const __m256i va = _mm256_loadu_si256(reinterpret_cast<const __m256i *>(pVect1));
    pVect1 += 32;
    const __m256i vb = _mm256_loadu_si256(reinterpret_cast<const __m256i *>(pVect2));
    pVect2 += 32;
    SQ8FP64_INT_Accumulate_AVX2<Kernel>(acc, va, vb);
}

// The int32 lanes of one sum add up to at most 255^2 * UINT8_MAX_EXACT_SIMD_DIM, so the reduction
// cannot wrap.
static inline int64_t SQ8FP64_INT_ReduceAdd32_AVX2(__m256i v) {
    __m128i s = _mm_add_epi32(_mm256_castsi256_si128(v), _mm256_extracti128_si256(v, 1));
    s = _mm_add_epi32(s, _mm_shuffle_epi32(s, _MM_SHUFFLE(1, 0, 3, 2)));
    s = _mm_add_epi32(s, _mm_shuffle_epi32(s, _MM_SHUFFLE(2, 3, 0, 1)));
    return _mm_cvtsi128_si32(s);
}

static inline int64_t SQ8FP64_INT_ReduceAdd64_AVX2(__m256i v) {
    __m128i s = _mm_add_epi64(_mm256_castsi256_si128(v), _mm256_extracti128_si256(v, 1));
    s = _mm_add_epi64(s, _mm_unpackhi_epi64(s, s));
    return _mm_cvtsi128_si64(s);
}

// Inlining lets the FP32 caller keep only the code dot and the FP64 caller fold the residual.
template <SQ8FP64Kernel Kernel>
__attribute__((always_inline)) static inline SQ8FP64CodeSums
SQ8CodeSums_AVX2(const uint8_t *pVect1, const uint8_t *pVect2, size_t dimension, size_t residual) {
    const uint8_t *pEnd1 = pVect1 + dimension;
    SQ8FP64IntAcc_AVX2 acc;

    // Loads a full block from element 0, which dimension >= SQ8FP64_INT_MIN_DIM_AVX2 makes safe,
    // and zeroes the codes past the residual; zero codes add nothing to any sum.
    if (residual) {
        static_assert(SQ8FP64_INT_MIN_DIM_AVX2 >= 32);
        const __m256i iota =
            _mm256_setr_epi8(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
                             20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31);
        const __m256i keep = _mm256_cmpgt_epi8(_mm256_set1_epi8(residual), iota);
        const __m256i va =
            _mm256_and_si256(_mm256_loadu_si256(reinterpret_cast<const __m256i *>(pVect1)), keep);
        pVect1 += residual;
        const __m256i vb =
            _mm256_and_si256(_mm256_loadu_si256(reinterpret_cast<const __m256i *>(pVect2)), keep);
        pVect2 += residual;
        SQ8FP64_INT_Accumulate_AVX2<Kernel>(acc, va, vb);
    }

    // The rest is a multiple of 32 elements.
    while (pVect1 < pEnd1) {
        SQ8FP64_INT_Step_AVX2<Kernel>(pVect1, pVect2, acc);
    }

    SQ8FP64CodeSums s;
    s.a = SQ8FP64_INT_ReduceAdd64_AVX2(acc.sum_a);
    s.b = SQ8FP64_INT_ReduceAdd64_AVX2(acc.sum_b);
    s.ab = SQ8FP64_INT_ReduceAdd32_AVX2(_mm256_add_epi32(acc.ab0, acc.ab1));
    s.aa = SQ8FP64_INT_ReduceAdd32_AVX2(acc.aa);
    s.dd = SQ8FP64_INT_ReduceAdd32_AVX2(acc.dd);
    return s;
}

template <SQ8FP64Kernel Kernel, unsigned char residual> // 0..31
double SQ8FP64_INT_DistanceImp_AVX2(const void *pVect1v, const void *pVect2v, size_t dimension) {
    assert(dimension >= SQ8FP64_INT_MIN_DIM_AVX2 && dimension <= UINT8_MAX_EXACT_SIMD_DIM);
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(pVect1v, pVect2v, dimension);
    const auto s = SQ8CodeSums_AVX2<Kernel>(op.a, op.b, dimension, residual);
    return SQ8FP64_CombineCodeSums<Kernel>(op, dimension, s);
}

template <unsigned char residual> // 0..31
double SQ8FP64_INT_InnerProductSIMD32_AVX2(const void *pVect1v, const void *pVect2v,
                                           size_t dimension) {
    return SQ8FP64_INT_DistanceImp_AVX2<SQ8FP64Kernel::IP, residual>(pVect1v, pVect2v, dimension);
}

template <unsigned char residual> // 0..31
double SQ8FP64_INT_L2SqrSIMD32_AVX2(const void *pVect1v, const void *pVect2v, size_t dimension) {
    return SQ8FP64_INT_DistanceImp_AVX2<SQ8FP64Kernel::L2, residual>(pVect1v, pVect2v, dimension);
}

} // namespace spaces
