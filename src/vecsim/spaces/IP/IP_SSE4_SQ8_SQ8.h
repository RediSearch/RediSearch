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
#include "vecsim/spaces/quantized_distance_helpers.h"
#include "vecsim/types/sq8.h"
#include <immintrin.h>

namespace {

// Zero for the first 16 bytes, then all ones: the 16 bytes at offset n keep the last n of a block.
alignas(32) constexpr uint8_t SQ8_SQ8_TailMask_SSE4[32] = {
    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,
    0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};

// Same scheme as SQ8_SQ8_DotStep_AVX2, on 16 codes.
static inline void SQ8_SQ8_DotStep_SSE4(__m128i &sum_even, __m128i &sum_odd, __m128i x, __m128i y) {
    const __m128i even = _mm_set1_epi16(0x00FF);
    sum_even =
        _mm_add_epi32(sum_even, _mm_madd_epi16(_mm_and_si128(x, even), _mm_and_si128(y, even)));
    sum_odd = _mm_add_epi32(sum_odd, _mm_madd_epi16(_mm_srli_epi16(x, 8), _mm_srli_epi16(y, 8)));
}

static inline __m128i SQ8_SQ8_Load_SSE4(const uint8_t *p) {
    return _mm_loadu_si128(reinterpret_cast<const __m128i *>(p));
}

// Exactness, dispatch bound and tail as SQ8_SQ8_InnerProductSIMD32_AVX2_IMP, with 16-code blocks,
// so it needs dim >= 16.
template <unsigned char residual> // 0..15
float SQ8_SQ8_InnerProductSIMD16_SSE4_IMP(const void *pVect1v, const void *pVect2v,
                                          size_t dimension) {
    const auto *x = static_cast<const uint8_t *>(pVect1v);
    const auto *y = static_cast<const uint8_t *>(pVect2v);
    __m128i sum_even = _mm_setzero_si128();
    __m128i sum_odd = _mm_setzero_si128();
    const size_t complete = dimension - residual;
    for (size_t i = 0; i < complete; i += 16) {
        SQ8_SQ8_DotStep_SSE4(sum_even, sum_odd, SQ8_SQ8_Load_SSE4(x + i), SQ8_SQ8_Load_SSE4(y + i));
    }
    if constexpr (residual > 0) {
        const __m128i keep = SQ8_SQ8_Load_SSE4(SQ8_SQ8_TailMask_SSE4 + residual);
        SQ8_SQ8_DotStep_SSE4(sum_even, sum_odd,
                             _mm_and_si128(SQ8_SQ8_Load_SSE4(x + dimension - 16), keep),
                             _mm_and_si128(SQ8_SQ8_Load_SSE4(y + dimension - 16), keep));
    }
    __m128i s = _mm_add_epi32(sum_even, sum_odd);
    s = _mm_add_epi32(s, _mm_srli_si128(s, 8));
    s = _mm_add_epi32(s, _mm_srli_si128(s, 4));
    const int32_t code_dot = _mm_cvtsi128_si32(s);
    return spaces::quantized::Stored_InnerProduct_FromCodeDot<vecsim_types::sq8>(
        x, y, dimension, static_cast<float>(code_dot));
}

template <unsigned char residual> // 0..15
float SQ8_SQ8_InnerProductSIMD16_SSE4(const void *pVect1v, const void *pVect2v, size_t dimension) {
    return 1.0f - SQ8_SQ8_InnerProductSIMD16_SSE4_IMP<residual>(pVect1v, pVect2v, dimension);
}

// Assumes normalized vectors, as the other SQ8_SQ8 cosine kernels do.
template <unsigned char residual> // 0..15
float SQ8_SQ8_CosineSIMD16_SSE4(const void *pVect1v, const void *pVect2v, size_t dimension) {
    return SQ8_SQ8_InnerProductSIMD16_SSE4<residual>(pVect1v, pVect2v, dimension);
}

} // namespace
