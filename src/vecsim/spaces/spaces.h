/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include "vecsim/vec_sim_common.h" // enum VecSimMetric
#include "space_includes.h"

#include <cassert>
#include <cstdint>
#include <limits>

namespace spaces {

template <typename RET_TYPE>
using dist_func_t = RET_TYPE (*)(const void *, const void *, size_t);

// TQ2/TQ3 packed inner products (see quantization/turboquant_kernels.h for the scalar ones):
// codes against an FP32 rotated query, and unscaled centroids against unscaled centroids.
using tq_packed_dot_t = float (*)(const unsigned char *, const unsigned char *, const float *,
                                  size_t);
using tq_packed_pair_dot_t = tq_packed_dot_t;

// Get the distance function for comparing vectors of type VecType1 and VecType2, for a given metric
// and dimension. The returned function has the signature: dist(VecType1*, VecType2*, size_t) ->
// DistType. VecType2 defaults to VecType1 when both vectors are of the same type. The alignment
// hint is set based on the chosen implementation and available optimizations.
//
// Asymmetric-types contract (e.g. VecType1 = SQ8 storage, VecType2 = FP32 query):
//   The returned alignment hint refers to the FIRST operand only (the storage operand).
//   The query operand alignment is governed by the symmetric query-type dispatcher
//   (e.g. GetDistFunc<float, float>). Callers that need both operand alignments must
//   query both dispatchers and combine the results with combineAlignments().
template <typename VecType1, typename DistType, typename VecType2 = VecType1>
dist_func_t<DistType> GetDistFunc(VecSimMetric metric, size_t dim, unsigned char *alignment);

// Combine two alignment hints into the strictest requirement that satisfies both.
// Each input must be a power of two or zero (zero means "no alignment requirement").
// The result is the maximum of the two, which for power-of-two values is also the LCM
// and therefore the smallest alignment that simultaneously satisfies both consumers.
static inline unsigned char combineAlignments(unsigned char a, unsigned char b) {
    assert((a == 0 || (a & (a - 1)) == 0) && "alignment must be a power of two or zero");
    assert((b == 0 || (b & (b - 1)) == 0) && "alignment must be a power of two or zero");
    return a > b ? a : b;
}

template <typename DataType>
using normalizeVector_f = void (*)(void *input_vector, const size_t dim);

template <typename DataType>
normalizeVector_f<DataType> GetNormalizeFunc();

static int inline is_little_endian() {
    unsigned int x = 1;
    return *(char *)&x;
}

// The uint8 kernels accumulate products or squared byte differences, so the worst-case total is
// 255 * 255 * dim, and every kernel holds that total in a signed 32-bit int. That makes 33,025 the
// largest dimension they are exact at: 65025 * 33,025 is 2,147,450,625 and fits INT32_MAX, and one
// dimension more does not. Above it the choosers hand back the scalar kernel, which accumulates
// into a 64-bit ret_t and is exact at any dimension. Decided once per index, so no distance
// computation pays for the check. The pull request covers why the bound is here and not at the
// unsigned limit.
static constexpr size_t UINT8_MAX_EXACT_SIMD_DIM =
    std::numeric_limits<int32_t>::max() /
    (std::numeric_limits<uint8_t>::max() * std::numeric_limits<uint8_t>::max());

// The SQ4-SQ4 inner product kernels accumulate the integer code dot sum(q1 * q2), each product at
// most 15 * 15 = 225, in unsigned 32-bit lanes (vpadalq_u16 / vdotq_u32 / svdot_u32), and NEON
// reduces those lanes with vaddvq_u32, whose result is also a uint32. The narrowest accumulator is
// therefore a uint32 holding the whole total, so the kernels are exact while 225 * dim fits
// UINT32_MAX: 225 * 19,088,743 is 4,294,967,175, and one dimension more wraps. Above it the chooser
// hands back the scalar kernel, which cannot wrap. The x86 AVX512F_BW_VL_VNNI kernel accumulates
// with vpdpbusd into signed int32 lanes, but each lane holds only a small share of the total (at
// most about 268 million at this bound). The lanes are reduced with 32-bit SIMD additions to a
// uint32 total, so the same whole-total bound keeps that reduction exact.
static constexpr size_t SQ4_MAX_EXACT_SIMD_DIM = std::numeric_limits<uint32_t>::max() / (15 * 15);

// Native-fp16 accumulation is a throughput optimization and may overflow for sufficiently large
// values at any dimension. These limits are conservative dispatch guardrails, not an input-range
// contract or a general overflow guarantee. They retain the native path at ordinary embedding
// dimensions while avoiding dimensions where unit-scale components alone can exceed fp16's largest
// finite value (65,504): IP contributes at most 1 per component, and an L2 difference of at most 2
// contributes at most 4. The chooser pays this check once when an index is created; the native
// accumulation/reduction loops pay no additional instructions.
static constexpr size_t FP16_MAX_UNIT_IP_SIMD_DIM = 65504;
static constexpr size_t FP16_MAX_UNIT_L2_SIMD_DIM = FP16_MAX_UNIT_IP_SIMD_DIM / 4;

// Below this, the native SQ8 x FP16 tier's fixed reduction cost outweighs its cheaper inner loop
// for dependent distance calls, so those dimensions stay on the mixed AVX-512F tier.
static constexpr size_t SQ8_FP16_NATIVE_MIN_DIM = 256;
// Above this, rounding the code dot in FP16 can add more distance error than SQ8 quantization
// itself (the running sums carry the offset that the FP32 correction later cancels), so larger
// dimensions stay on the mixed AVX-512F tier too.
static constexpr size_t SQ8_FP16_NATIVE_MAX_DIM = 1024;
static_assert(SQ8_FP16_NATIVE_MAX_DIM <= FP16_MAX_UNIT_IP_SIMD_DIM);

static inline auto getCpuOptimizationFeatures(const void *arch_opt = nullptr) {

#if defined(CPU_FEATURES_ARCH_AARCH64)
    using FeaturesType = cpu_features::Aarch64Features;
    constexpr auto getFeatures = cpu_features::GetAarch64Info;
#else
    using FeaturesType = cpu_features::X86Features; // Fallback
    constexpr auto getFeatures = cpu_features::GetX86Info;
#endif
    return arch_opt ? *static_cast<const FeaturesType *>(arch_opt) : getFeatures().features;
}

} // namespace spaces
