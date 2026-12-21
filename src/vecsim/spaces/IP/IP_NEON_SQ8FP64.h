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
#include <algorithm>
#include <cstring>
#include "vecsim/spaces/sq8_fp64_operands.h"
#include <arm_neon.h>

namespace spaces {

// Widens 8 SQ8 codes to four pairs of doubles.
static inline void SQ8FP64_Codes_NEON(const uint8_t *codes, float64x2_t (&out)[4]) {
    const uint16x8_t codes16 = vmovl_u8(vld1_u8(codes));
    const uint32x4_t low = vmovl_u16(vget_low_u16(codes16));
    const uint32x4_t high = vmovl_u16(vget_high_u16(codes16));
    out[0] = vcvtq_f64_u64(vmovl_u32(vget_low_u32(low)));
    out[1] = vcvtq_f64_u64(vmovl_u32(vget_high_u32(low)));
    out[2] = vcvtq_f64_u64(vmovl_u32(vget_low_u32(high)));
    out[3] = vcvtq_f64_u64(vmovl_u32(vget_high_u32(high)));
}

// The 8 elements of lhs and rhs (see SQ8FP64Kernel) starting at element i, two per register.
template <SQ8FP64Kernel Kernel>
static inline void SQ8FP64_Factors_NEON(const SQ8FP64Operands &op, size_t i, float64x2_t (&lhs)[4],
                                        float64x2_t (&rhs)[4]) {
    float64x2_t x[4];
    SQ8FP64_Codes_NEON(op.a + i, x);
    [[maybe_unused]] const double *query = reinterpret_cast<const double *>(op.b) + i;
    [[maybe_unused]] float64x2_t y[4];
    if constexpr (Kernel == SQ8FP64Kernel::IP || Kernel == SQ8FP64Kernel::L2) {
        SQ8FP64_Codes_NEON(op.b + i, y);
    }
    for (size_t k = 0; k < 4; ++k) {
        if constexpr (Kernel == SQ8FP64Kernel::IP || Kernel == SQ8FP64Kernel::IPQuery) {
            lhs[k] = vfmaq_f64(vdupq_n_f64(op.min_a), vdupq_n_f64(op.delta_a), x[k]);
            if constexpr (Kernel == SQ8FP64Kernel::IP) {
                rhs[k] = vfmaq_f64(vdupq_n_f64(op.min_b), vdupq_n_f64(op.delta_b), y[k]);
            } else {
                rhs[k] = vld1q_f64(query + 2 * k);
            }
        } else if constexpr (Kernel == SQ8FP64Kernel::L2) {
            const float64x2_t scaled = vfmaq_f64(vdupq_n_f64(op.min_a - op.min_b),
                                                 vdupq_n_f64(op.delta_a - op.delta_b), x[k]);
            lhs[k] = vfmaq_f64(scaled, vdupq_n_f64(op.delta_b), vsubq_f64(x[k], y[k]));
            rhs[k] = lhs[k];
        } else {
            const float64x2_t offset = vsubq_f64(vdupq_n_f64(op.min_a), vld1q_f64(query + 2 * k));
            lhs[k] = vfmaq_f64(offset, vdupq_n_f64(op.delta_a), x[k]);
            rhs[k] = lhs[k];
        }
    }
}

// Keeps the first `lanes` (0..2) lanes of v and zeroes the rest.
static inline float64x2_t SQ8FP64_KeepLanes_NEON(float64x2_t v, size_t lanes) {
    if (lanes == 0) {
        return vdupq_n_f64(0.0);
    }
    if (lanes == 1) {
        return vsetq_lane_f64(0.0, v, 1);
    }
    return v;
}

// The residual (dim % 8) is resolved at compile time and handled last, from zero-padded copies of
// the tail, so the kernel is valid for any dim and the main loop may run zero times.
template <SQ8FP64Kernel Kernel, unsigned char residual> // 0..7
double SQ8FP64_DistanceSIMD8_NEON(const void *left, const void *right, size_t dim) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(left, right, dim);
    // One accumulator per register of a block breaks the FMA dependency chain.
    float64x2_t sum[4] = {vdupq_n_f64(0.0), vdupq_n_f64(0.0), vdupq_n_f64(0.0), vdupq_n_f64(0.0)};
    float64x2_t lhs[4];
    float64x2_t rhs[4];
    const size_t body = dim - residual;
    for (size_t i = 0; i < body; i += 8) {
        SQ8FP64_Factors_NEON<Kernel>(op, i, lhs, rhs);
        for (size_t k = 0; k < 4; ++k) {
            sum[k] = vfmaq_f64(sum[k], lhs[k], rhs[k]);
        }
    }
    if constexpr (residual > 0) {
        constexpr bool query = Kernel == SQ8FP64Kernel::IPQuery || Kernel == SQ8FP64Kernel::L2Query;
        uint8_t a_tail[8] = {};
        alignas(16) uint8_t b_tail[query ? 8 * sizeof(double) : 8] = {};
        std::memcpy(a_tail, op.a + body, residual);
        std::memcpy(b_tail, op.b + body * (query ? sizeof(double) : 1),
                    residual * (query ? sizeof(double) : 1));
        SQ8FP64Operands tail = op;
        tail.a = a_tail;
        tail.b = b_tail;
        SQ8FP64_Factors_NEON<Kernel>(tail, 0, lhs, rhs);
        for (size_t k = 0; k < 4; ++k) {
            const size_t lanes = residual > 2 * k ? std::min<size_t>(2, residual - 2 * k) : 0;
            sum[k] = vaddq_f64(sum[k], SQ8FP64_KeepLanes_NEON(vmulq_f64(lhs[k], rhs[k]), lanes));
        }
    }
    const float64x2_t total = vaddq_f64(vaddq_f64(sum[0], sum[1]), vaddq_f64(sum[2], sum[3]));
    return SQ8FP64_Finish<Kernel>(vaddvq_f64(total));
}

template <unsigned char residual> // 0..7
double SQ8FP64_InnerProductSIMD8_NEON(const void *left, const void *right, size_t dim) {
    return SQ8FP64_DistanceSIMD8_NEON<SQ8FP64Kernel::IP, residual>(left, right, dim);
}

template <unsigned char residual> // 0..7
double SQ8FP64_FP64_InnerProductSIMD8_NEON(const void *left, const void *right, size_t dim) {
    return SQ8FP64_DistanceSIMD8_NEON<SQ8FP64Kernel::IPQuery, residual>(left, right, dim);
}

} // namespace spaces
