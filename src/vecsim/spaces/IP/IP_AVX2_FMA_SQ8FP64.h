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
#include "vecsim/spaces/sq8_fp64_operands.h"

namespace spaces {

// Widens 4 codes to doubles.
static inline __m256d SQ8FP64_LoadCodes_AVX2_FMA(const uint8_t *codes) {
    const __m128i bytes = _mm_cvtsi32_si128(load_unaligned<int32_t>(codes));
    return _mm256_cvtepi32_pd(_mm_cvtepu8_epi32(bytes));
}

static inline double SQ8FP64_ReduceAdd_AVX2_FMA(__m256d v) {
    const __m128d half = _mm_add_pd(_mm256_castpd256_pd128(v), _mm256_extractf128_pd(v, 1));
    return _mm_cvtsd_f64(_mm_add_sd(half, _mm_unpackhi_pd(half, half)));
}

// Stored IP: sum += (min_a + delta_a * x) * (min_b + delta_b * y) over 4 elements.
static inline void SQ8FP64_InnerProductStep_AVX2_FMA(const uint8_t *&pVect1, const uint8_t *&pVect2,
                                                     __m256d &sum, __m256d min_a, __m256d delta_a,
                                                     __m256d min_b, __m256d delta_b) {
    const __m256d x = _mm256_fmadd_pd(delta_a, SQ8FP64_LoadCodes_AVX2_FMA(pVect1), min_a);
    pVect1 += 4;
    const __m256d y = _mm256_fmadd_pd(delta_b, SQ8FP64_LoadCodes_AVX2_FMA(pVect2), min_b);
    pVect2 += 4;
    sum = _mm256_fmadd_pd(x, y, sum);
}

// Query IP: sum += x * y over 4 elements, without dequantizing x.
static inline void SQ8FP64_FP64_InnerProductStep_AVX2_FMA(const uint8_t *&pVect1,
                                                          const double *&pVect2, __m256d &sum) {
    const __m256d x = SQ8FP64_LoadCodes_AVX2_FMA(pVect1);
    pVect1 += 4;
    const __m256d y = _mm256_loadu_pd(pVect2);
    pVect2 += 4;
    sum = _mm256_fmadd_pd(x, y, sum);
}

// Returns the dequantized inner product (see SQ8FP64Kernel::IP); the caller takes 1 - IP.
template <unsigned char residual> // 0..7
double SQ8FP64_InnerProductImp_AVX2_FMA(const void *pVect1v, const void *pVect2v,
                                        size_t dimension) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<SQ8FP64Kernel::IP>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const uint8_t *pEnd1 = pVect1 + dimension;
    const __m256d min_a = _mm256_set1_pd(op.min_a);
    const __m256d delta_a = _mm256_set1_pd(op.delta_a);
    const __m256d min_b = _mm256_set1_pd(op.min_b);
    const __m256d delta_b = _mm256_set1_pd(op.delta_b);

    __m256d sum0 = _mm256_setzero_pd();
    __m256d sum1 = _mm256_setzero_pd();

    // The full-register load is safe because `dim` is at least 4. The lanes past the residual are
    // dropped, since the dequantized products of zero codes are not zero.
    if constexpr (residual % 4) {
        const __m256d x = _mm256_fmadd_pd(delta_a, SQ8FP64_LoadCodes_AVX2_FMA(pVect1), min_a);
        pVect1 += residual % 4;
        const __m256d y = _mm256_fmadd_pd(delta_b, SQ8FP64_LoadCodes_AVX2_FMA(pVect2), min_b);
        pVect2 += residual % 4;
        sum0 = _mm256_blend_pd(_mm256_setzero_pd(), _mm256_mul_pd(x, y), (1 << (residual % 4)) - 1);
    }
    if constexpr (residual >= 4) {
        SQ8FP64_InnerProductStep_AVX2_FMA(pVect1, pVect2, sum1, min_a, delta_a, min_b, delta_b);
    }

    // The rest is a multiple of 8 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_InnerProductStep_AVX2_FMA(pVect1, pVect2, sum0, min_a, delta_a, min_b, delta_b);
        SQ8FP64_InnerProductStep_AVX2_FMA(pVect1, pVect2, sum1, min_a, delta_a, min_b, delta_b);
    }

    return SQ8FP64_ReduceAdd_AVX2_FMA(_mm256_add_pd(sum0, sum1));
}

// Returns the dequantized inner product of a stored vector and an FP64 query (see
// SQ8FP64Kernel::IPQuery); the caller takes 1 - IP.
template <unsigned char residual> // 0..7
double SQ8FP64_FP64_InnerProductImp_AVX2_FMA(const void *pVect1v, const void *pVect2v,
                                             size_t dimension) {
    const SQ8FP64Operands op =
        SQ8FP64_GetOperands<SQ8FP64Kernel::IPQuery>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const double *pVect2 = static_cast<const double *>(pVect2v);
    const uint8_t *pEnd1 = pVect1 + dimension;

    __m256d sum0 = _mm256_setzero_pd();
    __m256d sum1 = _mm256_setzero_pd();

    // The full-register load is safe because `dim` is at least 4.
    if constexpr (residual % 4) {
        const __m256d x = SQ8FP64_LoadCodes_AVX2_FMA(pVect1);
        pVect1 += residual % 4;
        const __m256d y = _mm256_loadu_pd(pVect2);
        pVect2 += residual % 4;
        sum0 = _mm256_blend_pd(_mm256_setzero_pd(), _mm256_mul_pd(x, y), (1 << (residual % 4)) - 1);
    }
    if constexpr (residual >= 4) {
        SQ8FP64_FP64_InnerProductStep_AVX2_FMA(pVect1, pVect2, sum1);
    }

    // The rest is a multiple of 8 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_FP64_InnerProductStep_AVX2_FMA(pVect1, pVect2, sum0);
        SQ8FP64_FP64_InnerProductStep_AVX2_FMA(pVect1, pVect2, sum1);
    }

    const double dot = SQ8FP64_ReduceAdd_AVX2_FMA(_mm256_add_pd(sum0, sum1));
    const double y_sum = load_unaligned<double>(static_cast<const double *>(pVect2v) + dimension);
    return op.min_a * y_sum + op.delta_a * dot;
}

template <unsigned char residual> // 0..7
double SQ8FP64_InnerProductSIMD8_AVX2_FMA(const void *pVect1v, const void *pVect2v,
                                          size_t dimension) {
    return 1.0 - SQ8FP64_InnerProductImp_AVX2_FMA<residual>(pVect1v, pVect2v, dimension);
}

template <unsigned char residual> // 0..7
double SQ8FP64_FP64_InnerProductSIMD8_AVX2_FMA(const void *pVect1v, const void *pVect2v,
                                               size_t dimension) {
    return 1.0 - SQ8FP64_FP64_InnerProductImp_AVX2_FMA<residual>(pVect1v, pVect2v, dimension);
}

} // namespace spaces
