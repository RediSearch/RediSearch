/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/IP/IP_AVX512F_SQ8FP64.h"

namespace spaces {

// Stored L2 residual of 8 elements (see SQ8FP64Kernel::L2):
// (min_a - min_b) + (delta_a - delta_b) * x + delta_b * (x - y).
static inline __m512d SQ8FP64_L2Diff_AVX512F(const uint8_t *pVect1, const uint8_t *pVect2,
                                             __m512d dmin, __m512d ddelta, __m512d delta_b) {
    const __m512d x = SQ8FP64_LoadCodes_AVX512F(pVect1);
    const __m512d y = SQ8FP64_LoadCodes_AVX512F(pVect2);
    return _mm512_fmadd_pd(delta_b, _mm512_sub_pd(x, y), _mm512_fmadd_pd(ddelta, x, dmin));
}

// Query L2 residual of 8 elements: delta * x + (min - y).
static inline __m512d SQ8FP64_FP64_L2Diff_AVX512F(const uint8_t *pVect1, const double *pVect2,
                                                  __m512d min_val, __m512d delta) {
    const __m512d x = SQ8FP64_LoadCodes_AVX512F(pVect1);
    return _mm512_fmadd_pd(delta, x, _mm512_sub_pd(min_val, _mm512_loadu_pd(pVect2)));
}

static inline void SQ8FP64_L2SqrStep_AVX512F(const uint8_t *&pVect1, const uint8_t *&pVect2,
                                             __m512d &sum, __m512d dmin, __m512d ddelta,
                                             __m512d delta_b) {
    const __m512d diff = SQ8FP64_L2Diff_AVX512F(pVect1, pVect2, dmin, ddelta, delta_b);
    pVect1 += 8;
    pVect2 += 8;
    sum = _mm512_fmadd_pd(diff, diff, sum);
}

static inline void SQ8FP64_FP64_L2SqrStep_AVX512F(const uint8_t *&pVect1, const double *&pVect2,
                                                  __m512d &sum, __m512d min_val, __m512d delta) {
    const __m512d diff = SQ8FP64_FP64_L2Diff_AVX512F(pVect1, pVect2, min_val, delta);
    pVect1 += 8;
    pVect2 += 8;
    sum = _mm512_fmadd_pd(diff, diff, sum);
}

template <unsigned char residual> // 0..15
double SQ8FP64_L2SqrSIMD16_AVX512F(const void *pVect1v, const void *pVect2v, size_t dimension) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<SQ8FP64Kernel::L2>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const uint8_t *pEnd1 = pVect1 + dimension;
    const __m512d dmin = _mm512_set1_pd(op.min_a - op.min_b);
    const __m512d ddelta = _mm512_set1_pd(op.delta_a - op.delta_b);
    const __m512d delta_b = _mm512_set1_pd(op.delta_b);

    __m512d sum0 = _mm512_setzero_pd();
    __m512d sum1 = _mm512_setzero_pd();

    // The full-register load is safe because `dim` is at least 8. The lanes past the residual are
    // dropped, since the residuals of zero codes are not zero.
    if constexpr (residual % 8) {
        const __m512d diff = SQ8FP64_L2Diff_AVX512F(pVect1, pVect2, dmin, ddelta, delta_b);
        pVect1 += residual % 8;
        pVect2 += residual % 8;
        sum0 = _mm512_maskz_mov_pd(static_cast<__mmask8>((1U << (residual % 8)) - 1),
                                   _mm512_mul_pd(diff, diff));
    }
    if constexpr (residual >= 8) {
        SQ8FP64_L2SqrStep_AVX512F(pVect1, pVect2, sum1, dmin, ddelta, delta_b);
    }

    // The rest is a multiple of 16 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_L2SqrStep_AVX512F(pVect1, pVect2, sum0, dmin, ddelta, delta_b);
        SQ8FP64_L2SqrStep_AVX512F(pVect1, pVect2, sum1, dmin, ddelta, delta_b);
    }

    return _mm512_reduce_add_pd(_mm512_add_pd(sum0, sum1));
}

template <unsigned char residual> // 0..15
double SQ8FP64_FP64_L2SqrSIMD16_AVX512F(const void *pVect1v, const void *pVect2v,
                                        size_t dimension) {
    const SQ8FP64Operands op =
        SQ8FP64_GetOperands<SQ8FP64Kernel::L2Query>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const double *pVect2 = static_cast<const double *>(pVect2v);
    const uint8_t *pEnd1 = pVect1 + dimension;
    const __m512d min_val = _mm512_set1_pd(op.min_a);
    const __m512d delta = _mm512_set1_pd(op.delta_a);

    __m512d sum0 = _mm512_setzero_pd();
    __m512d sum1 = _mm512_setzero_pd();

    // The full-register load is safe because `dim` is at least 8.
    if constexpr (residual % 8) {
        const __m512d diff = SQ8FP64_FP64_L2Diff_AVX512F(pVect1, pVect2, min_val, delta);
        pVect1 += residual % 8;
        pVect2 += residual % 8;
        sum0 = _mm512_maskz_mov_pd(static_cast<__mmask8>((1U << (residual % 8)) - 1),
                                   _mm512_mul_pd(diff, diff));
    }
    if constexpr (residual >= 8) {
        SQ8FP64_FP64_L2SqrStep_AVX512F(pVect1, pVect2, sum1, min_val, delta);
    }

    // The rest is a multiple of 16 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_FP64_L2SqrStep_AVX512F(pVect1, pVect2, sum0, min_val, delta);
        SQ8FP64_FP64_L2SqrStep_AVX512F(pVect1, pVect2, sum1, min_val, delta);
    }

    return _mm512_reduce_add_pd(_mm512_add_pd(sum0, sum1));
}

} // namespace spaces
