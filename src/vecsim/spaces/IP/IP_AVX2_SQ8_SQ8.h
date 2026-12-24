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

// Zero for the first 32 bytes, then all ones: the 32 bytes at offset n keep the last n of a block.
alignas(64) constexpr uint8_t SQ8_SQ8_TailMask_AVX2[64] = {
    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,
    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,    0,
    0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
    0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};

// Each 16-bit lane holds two codes; masking keeps the even code and a shift the odd one, so the
// codes widen without shuffles. madd_epi16 then adds pairs of products (at most 2 * 255^2) into
// int32 lanes.
static inline void SQ8_SQ8_DotStep_AVX2(__m256i &sum_even, __m256i &sum_odd, __m256i x, __m256i y) {
    const __m256i even = _mm256_set1_epi16(0x00FF);
    sum_even = _mm256_add_epi32(
        sum_even, _mm256_madd_epi16(_mm256_and_si256(x, even), _mm256_and_si256(y, even)));
    sum_odd = _mm256_add_epi32(sum_odd,
                               _mm256_madd_epi16(_mm256_srli_epi16(x, 8), _mm256_srli_epi16(y, 8)));
}

static inline __m256i SQ8_SQ8_Load_AVX2(const uint8_t *p) {
    return _mm256_loadu_si256(reinterpret_cast<const __m256i *>(p));
}

/*
 * Raw stored-stored inner product, shared with the stored-sum L2 identity. The code dot
 * sum(q1 * q2) is exact: the dispatcher caps dim at spaces::UINT8_MAX_EXACT_SIMD_DIM, so the whole
 * total fits int32 and the lane sums cannot wrap. The tail reloads the last full block and zeroes
 * the codes the loop already covered, so it needs dim >= 32 and never reads past the codes.
 */
template <unsigned char residual> // 0..31
float SQ8_SQ8_InnerProductSIMD32_AVX2_IMP(const void *pVect1v, const void *pVect2v,
                                          size_t dimension) {
    const auto *x = static_cast<const uint8_t *>(pVect1v);
    const auto *y = static_cast<const uint8_t *>(pVect2v);
    __m256i sum_even = _mm256_setzero_si256();
    __m256i sum_odd = _mm256_setzero_si256();
    const size_t complete = dimension - residual;
    for (size_t i = 0; i < complete; i += 32) {
        SQ8_SQ8_DotStep_AVX2(sum_even, sum_odd, SQ8_SQ8_Load_AVX2(x + i), SQ8_SQ8_Load_AVX2(y + i));
    }
    if constexpr (residual > 0) {
        const __m256i keep = SQ8_SQ8_Load_AVX2(SQ8_SQ8_TailMask_AVX2 + residual);
        SQ8_SQ8_DotStep_AVX2(sum_even, sum_odd,
                             _mm256_and_si256(SQ8_SQ8_Load_AVX2(x + dimension - 32), keep),
                             _mm256_and_si256(SQ8_SQ8_Load_AVX2(y + dimension - 32), keep));
    }
    const __m256i sum = _mm256_add_epi32(sum_even, sum_odd);
    __m128i s = _mm_add_epi32(_mm256_castsi256_si128(sum), _mm256_extracti128_si256(sum, 1));
    s = _mm_add_epi32(s, _mm_srli_si128(s, 8));
    s = _mm_add_epi32(s, _mm_srli_si128(s, 4));
    const int32_t code_dot = _mm_cvtsi128_si32(s);
    return spaces::quantized::Stored_InnerProduct_FromCodeDot<vecsim_types::sq8>(
        x, y, dimension, static_cast<float>(code_dot));
}

template <unsigned char residual> // 0..31
float SQ8_SQ8_InnerProductSIMD32_AVX2(const void *pVect1v, const void *pVect2v, size_t dimension) {
    return 1.0f - SQ8_SQ8_InnerProductSIMD32_AVX2_IMP<residual>(pVect1v, pVect2v, dimension);
}

// Assumes normalized vectors, as the other SQ8_SQ8 cosine kernels do.
template <unsigned char residual> // 0..31
float SQ8_SQ8_CosineSIMD32_AVX2(const void *pVect1v, const void *pVect2v, size_t dimension) {
    return SQ8_SQ8_InnerProductSIMD32_AVX2<residual>(pVect1v, pVect2v, dimension);
}

} // namespace
