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

// Widens 8 codes to doubles.
static inline __m512d SQ8FP64_LoadCodes_AVX512F(const uint8_t *codes) {
    const __m128i bytes = _mm_loadl_epi64(reinterpret_cast<const __m128i *>(codes));
    return _mm512_cvtepi32_pd(_mm256_cvtepu8_epi32(bytes));
}

// Stored IP: sum += (min_a + delta_a * x) * (min_b + delta_b * y) over 8 elements.
static inline void SQ8FP64_InnerProductStep_AVX512F(const uint8_t *&pVect1, const uint8_t *&pVect2,
                                                    __m512d &sum, __m512d min_a, __m512d delta_a,
                                                    __m512d min_b, __m512d delta_b) {
    const __m512d x = _mm512_fmadd_pd(delta_a, SQ8FP64_LoadCodes_AVX512F(pVect1), min_a);
    pVect1 += 8;
    const __m512d y = _mm512_fmadd_pd(delta_b, SQ8FP64_LoadCodes_AVX512F(pVect2), min_b);
    pVect2 += 8;
    sum = _mm512_fmadd_pd(x, y, sum);
}

// Query IP: sum += x * y over 8 elements, without dequantizing x.
static inline void SQ8FP64_FP64_InnerProductStep_AVX512F(const uint8_t *&pVect1,
                                                         const double *&pVect2, __m512d &sum) {
    const __m512d x = SQ8FP64_LoadCodes_AVX512F(pVect1);
    pVect1 += 8;
    const __m512d y = _mm512_loadu_pd(pVect2);
    pVect2 += 8;
    sum = _mm512_fmadd_pd(x, y, sum);
}

// Returns the dequantized inner product (see SQ8FP64Kernel::IP); the caller takes 1 - IP.
template <unsigned char residual> // 0..15
double SQ8FP64_InnerProductImp_AVX512F(const void *pVect1v, const void *pVect2v, size_t dimension) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<SQ8FP64Kernel::IP>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const uint8_t *pEnd1 = pVect1 + dimension;
    const __m512d min_a = _mm512_set1_pd(op.min_a);
    const __m512d delta_a = _mm512_set1_pd(op.delta_a);
    const __m512d min_b = _mm512_set1_pd(op.min_b);
    const __m512d delta_b = _mm512_set1_pd(op.delta_b);

    __m512d sum0 = _mm512_setzero_pd();
    __m512d sum1 = _mm512_setzero_pd();

    // The full-register load is safe because `dim` is at least 8. The lanes past the residual are
    // dropped, since the dequantized products of zero codes are not zero.
    if constexpr (residual % 8) {
        const __m512d x = _mm512_fmadd_pd(delta_a, SQ8FP64_LoadCodes_AVX512F(pVect1), min_a);
        pVect1 += residual % 8;
        const __m512d y = _mm512_fmadd_pd(delta_b, SQ8FP64_LoadCodes_AVX512F(pVect2), min_b);
        pVect2 += residual % 8;
        sum0 = _mm512_maskz_mov_pd(static_cast<__mmask8>((1U << (residual % 8)) - 1),
                                   _mm512_mul_pd(x, y));
    }
    if constexpr (residual >= 8) {
        SQ8FP64_InnerProductStep_AVX512F(pVect1, pVect2, sum1, min_a, delta_a, min_b, delta_b);
    }

    // The rest is a multiple of 16 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_InnerProductStep_AVX512F(pVect1, pVect2, sum0, min_a, delta_a, min_b, delta_b);
        SQ8FP64_InnerProductStep_AVX512F(pVect1, pVect2, sum1, min_a, delta_a, min_b, delta_b);
    }

    return _mm512_reduce_add_pd(_mm512_add_pd(sum0, sum1));
}

// Returns the dequantized inner product of a stored vector and an FP64 query (see
// SQ8FP64Kernel::IPQuery); the caller takes 1 - IP.
template <unsigned char residual> // 0..15
double SQ8FP64_FP64_InnerProductImp_AVX512F(const void *pVect1v, const void *pVect2v,
                                            size_t dimension) {
    const SQ8FP64Operands op =
        SQ8FP64_GetOperands<SQ8FP64Kernel::IPQuery>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const double *pVect2 = static_cast<const double *>(pVect2v);
    const uint8_t *pEnd1 = pVect1 + dimension;

    __m512d sum0 = _mm512_setzero_pd();
    __m512d sum1 = _mm512_setzero_pd();

    // The full-register load is safe because `dim` is at least 8.
    if constexpr (residual % 8) {
        const __m512d x = SQ8FP64_LoadCodes_AVX512F(pVect1);
        pVect1 += residual % 8;
        const __m512d y = _mm512_loadu_pd(pVect2);
        pVect2 += residual % 8;
        sum0 = _mm512_maskz_mov_pd(static_cast<__mmask8>((1U << (residual % 8)) - 1),
                                   _mm512_mul_pd(x, y));
    }
    if constexpr (residual >= 8) {
        SQ8FP64_FP64_InnerProductStep_AVX512F(pVect1, pVect2, sum1);
    }

    // The rest is a multiple of 16 elements; the loop may run zero times.
    while (pVect1 < pEnd1) {
        SQ8FP64_FP64_InnerProductStep_AVX512F(pVect1, pVect2, sum0);
        SQ8FP64_FP64_InnerProductStep_AVX512F(pVect1, pVect2, sum1);
    }

    const double dot = _mm512_reduce_add_pd(_mm512_add_pd(sum0, sum1));
    const double y_sum = load_unaligned<double>(static_cast<const double *>(pVect2v) + dimension);
    return op.min_a * y_sum + op.delta_a * dot;
}

template <unsigned char residual> // 0..15
double SQ8FP64_InnerProductSIMD16_AVX512F(const void *pVect1v, const void *pVect2v,
                                          size_t dimension) {
    return 1.0 - SQ8FP64_InnerProductImp_AVX512F<residual>(pVect1v, pVect2v, dimension);
}

template <unsigned char residual> // 0..15
double SQ8FP64_FP64_InnerProductSIMD16_AVX512F(const void *pVect1v, const void *pVect2v,
                                               size_t dimension) {
    return 1.0 - SQ8FP64_FP64_InnerProductImp_AVX512F<residual>(pVect1v, pVect2v, dimension);
}

} // namespace spaces
