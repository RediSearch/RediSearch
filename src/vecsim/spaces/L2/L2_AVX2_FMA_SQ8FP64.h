/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/IP/IP_AVX2_FMA_SQ8FP64.h"

namespace spaces {

// Stored L2 residual of 4 elements (see SQ8FP64Kernel::L2):
// (min_a - min_b) + (delta_a - delta_b) * x + delta_b * (x - y).
static inline __m256d SQ8FP64_L2Diff_AVX2_FMA(const uint8_t *pVect1, const uint8_t *pVect2,
                                              __m256d dmin, __m256d ddelta, __m256d delta_b) {
    const __m256d x = SQ8FP64_LoadCodes_AVX2_FMA(pVect1);
    const __m256d y = SQ8FP64_LoadCodes_AVX2_FMA(pVect2);
    return _mm256_fmadd_pd(delta_b, _mm256_sub_pd(x, y), _mm256_fmadd_pd(ddelta, x, dmin));
}

// Query L2 residual of 4 elements: delta * x + (min - y).
static inline __m256d SQ8FP64_FP64_L2Diff_AVX2_FMA(const uint8_t *pVect1, const double *pVect2,
                                                   __m256d min_val, __m256d delta) {
    const __m256d x = SQ8FP64_LoadCodes_AVX2_FMA(pVect1);
    return _mm256_fmadd_pd(delta, x, _mm256_sub_pd(min_val, _mm256_loadu_pd(pVect2)));
}

static inline void SQ8FP64_L2SqrStep_AVX2_FMA(const uint8_t *&pVect1, const uint8_t *&pVect2,
                                              __m256d &sum, __m256d dmin, __m256d ddelta,
                                              __m256d delta_b) {
    const __m256d diff = SQ8FP64_L2Diff_AVX2_FMA(pVect1, pVect2, dmin, ddelta, delta_b);
    pVect1 += 4;
    pVect2 += 4;
    sum = _mm256_fmadd_pd(diff, diff, sum);
}

static inline void SQ8FP64_FP64_L2SqrStep_AVX2_FMA(const uint8_t *&pVect1, const double *&pVect2,
                                                   __m256d &sum, __m256d min_val, __m256d delta) {
    const __m256d diff = SQ8FP64_FP64_L2Diff_AVX2_FMA(pVect1, pVect2, min_val, delta);
    pVect1 += 4;
    pVect2 += 4;
    sum = _mm256_fmadd_pd(diff, diff, sum);
}

template <unsigned char residual> // 0..7
double SQ8FP64_L2SqrSIMD8_AVX2_FMA(const void *pVect1v, const void *pVect2v, size_t dimension) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<SQ8FP64Kernel::L2>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const uint8_t *pEnd1 = pVect1 + dimension;
    const __m256d dmin = _mm256_set1_pd(op.min_a - op.min_b);
    const __m256d ddelta = _mm256_set1_pd(op.delta_a - op.delta_b);
    const __m256d delta_b = _mm256_set1_pd(op.delta_b);

    __m256d sum0 = _mm256_setzero_pd();
    __m256d sum1 = _mm256_setzero_pd();

    // The full-register load is safe because `dim` is at least 4. The lanes past the residual are
    // dropped, since the residuals of zero codes are not zero.
    if constexpr (residual % 4) {
        const __m256d diff = SQ8FP64_L2Diff_AVX2_FMA(pVect1, pVect2, dmin, ddelta, delta_b);
        pVect1 += residual % 4;
        pVect2 += residual % 4;
        sum0 = _mm256_blend_pd(_mm256_setzero_pd(), _mm256_mul_pd(diff, diff),
                               (1 << (residual % 4)) - 1);
    }
    if constexpr (residual >= 4) {
        SQ8FP64_L2SqrStep_AVX2_FMA(pVect1, pVect2, sum1, dmin, ddelta, delta_b);
    }

    // The rest is a multiple of 8 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_L2SqrStep_AVX2_FMA(pVect1, pVect2, sum0, dmin, ddelta, delta_b);
        SQ8FP64_L2SqrStep_AVX2_FMA(pVect1, pVect2, sum1, dmin, ddelta, delta_b);
    }

    return SQ8FP64_ReduceAdd_AVX2_FMA(_mm256_add_pd(sum0, sum1));
}

template <unsigned char residual> // 0..7
double SQ8FP64_FP64_L2SqrSIMD8_AVX2_FMA(const void *pVect1v, const void *pVect2v,
                                        size_t dimension) {
    const SQ8FP64Operands op =
        SQ8FP64_GetOperands<SQ8FP64Kernel::L2Query>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const double *pVect2 = static_cast<const double *>(pVect2v);
    const uint8_t *pEnd1 = pVect1 + dimension;
    const __m256d min_val = _mm256_set1_pd(op.min_a);
    const __m256d delta = _mm256_set1_pd(op.delta_a);

    __m256d sum0 = _mm256_setzero_pd();
    __m256d sum1 = _mm256_setzero_pd();

    // The full-register load is safe because `dim` is at least 4.
    if constexpr (residual % 4) {
        const __m256d diff = SQ8FP64_FP64_L2Diff_AVX2_FMA(pVect1, pVect2, min_val, delta);
        pVect1 += residual % 4;
        pVect2 += residual % 4;
        sum0 = _mm256_blend_pd(_mm256_setzero_pd(), _mm256_mul_pd(diff, diff),
                               (1 << (residual % 4)) - 1);
    }
    if constexpr (residual >= 4) {
        SQ8FP64_FP64_L2SqrStep_AVX2_FMA(pVect1, pVect2, sum1, min_val, delta);
    }

    // The rest is a multiple of 8 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_FP64_L2SqrStep_AVX2_FMA(pVect1, pVect2, sum0, min_val, delta);
        SQ8FP64_FP64_L2SqrStep_AVX2_FMA(pVect1, pVect2, sum1, min_val, delta);
    }

    return SQ8FP64_ReduceAdd_AVX2_FMA(_mm256_add_pd(sum0, sum1));
}

} // namespace spaces
