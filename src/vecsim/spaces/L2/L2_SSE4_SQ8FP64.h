/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/IP/IP_SSE4_SQ8FP64.h"

namespace spaces {

// Stored L2 residual of 2 elements (see SQ8FP64Kernel::L2):
// (min_a - min_b) + (delta_a - delta_b) * x + delta_b * (x - y).
static inline __m128d SQ8FP64_L2Diff_SSE4(const uint8_t *pVect1, const uint8_t *pVect2,
                                          __m128d dmin, __m128d ddelta, __m128d delta_b) {
    const __m128d x = SQ8FP64_LoadCodes_SSE4(pVect1);
    const __m128d y = SQ8FP64_LoadCodes_SSE4(pVect2);
    return SQ8FP64_Madd_SSE4(delta_b, _mm_sub_pd(x, y), SQ8FP64_Madd_SSE4(ddelta, x, dmin));
}

// Query L2 residual of 2 elements: delta * x + (min - y).
static inline __m128d SQ8FP64_FP64_L2Diff_SSE4(const uint8_t *pVect1, const double *pVect2,
                                               __m128d min_val, __m128d delta) {
    const __m128d x = SQ8FP64_LoadCodes_SSE4(pVect1);
    return SQ8FP64_Madd_SSE4(delta, x, _mm_sub_pd(min_val, _mm_loadu_pd(pVect2)));
}

static inline void SQ8FP64_L2SqrStep_SSE4(const uint8_t *&pVect1, const uint8_t *&pVect2,
                                          __m128d &sum, __m128d dmin, __m128d ddelta,
                                          __m128d delta_b) {
    const __m128d diff = SQ8FP64_L2Diff_SSE4(pVect1, pVect2, dmin, ddelta, delta_b);
    pVect1 += 2;
    pVect2 += 2;
    sum = SQ8FP64_Madd_SSE4(diff, diff, sum);
}

static inline void SQ8FP64_FP64_L2SqrStep_SSE4(const uint8_t *&pVect1, const double *&pVect2,
                                               __m128d &sum, __m128d min_val, __m128d delta) {
    const __m128d diff = SQ8FP64_FP64_L2Diff_SSE4(pVect1, pVect2, min_val, delta);
    pVect1 += 2;
    pVect2 += 2;
    sum = SQ8FP64_Madd_SSE4(diff, diff, sum);
}

template <unsigned char residual> // 0..3
double SQ8FP64_L2SqrSIMD4_SSE4(const void *pVect1v, const void *pVect2v, size_t dimension) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<SQ8FP64Kernel::L2>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const uint8_t *pEnd1 = pVect1 + dimension;
    const __m128d dmin = _mm_set1_pd(op.min_a - op.min_b);
    const __m128d ddelta = _mm_set1_pd(op.delta_a - op.delta_b);
    const __m128d delta_b = _mm_set1_pd(op.delta_b);

    __m128d sum0 = _mm_setzero_pd();
    __m128d sum1 = _mm_setzero_pd();

    // The full-register load is safe because `dim` is at least 2. The lane past the residual is
    // dropped, since the residual of a zero code is not zero.
    if constexpr (residual % 2) {
        const __m128d diff = SQ8FP64_L2Diff_SSE4(pVect1, pVect2, dmin, ddelta, delta_b);
        pVect1 += 1;
        pVect2 += 1;
        sum0 = _mm_move_sd(_mm_setzero_pd(), _mm_mul_pd(diff, diff));
    }
    if constexpr (residual >= 2) {
        SQ8FP64_L2SqrStep_SSE4(pVect1, pVect2, sum1, dmin, ddelta, delta_b);
    }

    // The rest is a multiple of 4 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_L2SqrStep_SSE4(pVect1, pVect2, sum0, dmin, ddelta, delta_b);
        SQ8FP64_L2SqrStep_SSE4(pVect1, pVect2, sum1, dmin, ddelta, delta_b);
    }

    return SQ8FP64_ReduceAdd_SSE4(_mm_add_pd(sum0, sum1));
}

template <unsigned char residual> // 0..3
double SQ8FP64_FP64_L2SqrSIMD4_SSE4(const void *pVect1v, const void *pVect2v, size_t dimension) {
    const SQ8FP64Operands op =
        SQ8FP64_GetOperands<SQ8FP64Kernel::L2Query>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const double *pVect2 = static_cast<const double *>(pVect2v);
    const uint8_t *pEnd1 = pVect1 + dimension;
    const __m128d min_val = _mm_set1_pd(op.min_a);
    const __m128d delta = _mm_set1_pd(op.delta_a);

    __m128d sum0 = _mm_setzero_pd();
    __m128d sum1 = _mm_setzero_pd();

    // The full-register load is safe because `dim` is at least 2.
    if constexpr (residual % 2) {
        const __m128d diff = SQ8FP64_FP64_L2Diff_SSE4(pVect1, pVect2, min_val, delta);
        pVect1 += 1;
        pVect2 += 1;
        sum0 = _mm_move_sd(_mm_setzero_pd(), _mm_mul_pd(diff, diff));
    }
    if constexpr (residual >= 2) {
        SQ8FP64_FP64_L2SqrStep_SSE4(pVect1, pVect2, sum1, min_val, delta);
    }

    // The rest is a multiple of 4 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_FP64_L2SqrStep_SSE4(pVect1, pVect2, sum0, min_val, delta);
        SQ8FP64_FP64_L2SqrStep_SSE4(pVect1, pVect2, sum1, min_val, delta);
    }

    return SQ8FP64_ReduceAdd_SSE4(_mm_add_pd(sum0, sum1));
}

} // namespace spaces
