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
#include <arm_sve.h>

namespace spaces {
// SVE.cpp and SVE2.cpp both compile this header, under different -march flags. The anonymous
// namespace keeps each tier's bodies to itself; without it they are weak symbols that both
// objects define and link order picks the -march. Dependencies above must stay outside it.
namespace {

// Adds lhs * rhs (see SQ8FP64Kernel) for the active lanes of pg, starting at element offset.
template <SQ8FP64Kernel Kernel>
inline void SQ8FP64_Step_SVE(const SQ8FP64Operands &op, size_t offset, svbool_t pg,
                             svfloat64_t &sum) {
    const svfloat64_t x = svcvt_f64_u64_x(pg, svld1ub_u64(pg, op.a + offset));
    [[maybe_unused]] const double *query = reinterpret_cast<const double *>(op.b) + offset;
    if constexpr (Kernel == SQ8FP64Kernel::IP) {
        const svfloat64_t y = svcvt_f64_u64_x(pg, svld1ub_u64(pg, op.b + offset));
        const svfloat64_t lhs = svmla_n_f64_x(pg, svdup_f64(op.min_a), x, op.delta_a);
        const svfloat64_t rhs = svmla_n_f64_x(pg, svdup_f64(op.min_b), y, op.delta_b);
        sum = svmla_f64_m(pg, sum, lhs, rhs);
    } else if constexpr (Kernel == SQ8FP64Kernel::IPQuery) {
        const svfloat64_t lhs = svmla_n_f64_x(pg, svdup_f64(op.min_a), x, op.delta_a);
        sum = svmla_f64_m(pg, sum, lhs, svld1_f64(pg, query));
    } else if constexpr (Kernel == SQ8FP64Kernel::L2) {
        const svfloat64_t y = svcvt_f64_u64_x(pg, svld1ub_u64(pg, op.b + offset));
        const svfloat64_t scaled =
            svmla_n_f64_x(pg, svdup_f64(op.min_a - op.min_b), x, op.delta_a - op.delta_b);
        const svfloat64_t residual = svmla_n_f64_x(pg, scaled, svsub_f64_x(pg, x, y), op.delta_b);
        sum = svmla_f64_m(pg, sum, residual, residual);
    } else {
        const svfloat64_t shift = svsub_f64_x(pg, svdup_f64(op.min_a), svld1_f64(pg, query));
        const svfloat64_t residual = svmla_n_f64_x(pg, shift, x, op.delta_a);
        sum = svmla_f64_m(pg, sum, residual, residual);
    }
}

template <SQ8FP64Kernel Kernel, bool partial_chunk, unsigned char additional_steps>
double SQ8FP64_DistanceSIMD_SVE(const void *left, const void *right, size_t dim) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(left, right, dim);
    const svbool_t all = svptrue_b64();
    const size_t chunk = svcntd();
    size_t offset = 0;

    // Multiple accumulators break the FMA dependency chain.
    svfloat64_t sum0 = svdup_f64(0.0);
    svfloat64_t sum1 = svdup_f64(0.0);
    svfloat64_t sum2 = svdup_f64(0.0);
    svfloat64_t sum3 = svdup_f64(0.0);

    const size_t main_iterations = dim / (4 * chunk);
    for (size_t iteration = 0; iteration < main_iterations; ++iteration) {
        SQ8FP64_Step_SVE<Kernel>(op, offset, all, sum0);
        SQ8FP64_Step_SVE<Kernel>(op, offset + chunk, all, sum1);
        SQ8FP64_Step_SVE<Kernel>(op, offset + 2 * chunk, all, sum2);
        SQ8FP64_Step_SVE<Kernel>(op, offset + 3 * chunk, all, sum3);
        offset += 4 * chunk;
    }

    if constexpr (additional_steps >= 1) {
        SQ8FP64_Step_SVE<Kernel>(op, offset, all, sum0);
        offset += chunk;
    }
    if constexpr (additional_steps >= 2) {
        SQ8FP64_Step_SVE<Kernel>(op, offset, all, sum1);
        offset += chunk;
    }
    if constexpr (additional_steps >= 3) {
        SQ8FP64_Step_SVE<Kernel>(op, offset, all, sum2);
        offset += chunk;
    }

    if constexpr (partial_chunk) {
        const svbool_t pg =
            svwhilelt_b64(static_cast<uint64_t>(offset), static_cast<uint64_t>(dim));
        SQ8FP64_Step_SVE<Kernel>(op, offset, pg, sum3);
    }

    const svfloat64_t total =
        svadd_f64_x(all, svadd_f64_x(all, sum0, sum1), svadd_f64_x(all, sum2, sum3));
    return SQ8FP64_Finish<Kernel>(svaddv_f64(all, total));
}

template <bool partial_chunk, unsigned char additional_steps>
double SQ8FP64_InnerProductSIMD_SVE(const void *left, const void *right, size_t dim) {
    return SQ8FP64_DistanceSIMD_SVE<SQ8FP64Kernel::IP, partial_chunk, additional_steps>(left, right,
                                                                                        dim);
}

template <bool partial_chunk, unsigned char additional_steps>
double SQ8FP64_FP64_InnerProductSIMD_SVE(const void *left, const void *right, size_t dim) {
    return SQ8FP64_DistanceSIMD_SVE<SQ8FP64Kernel::IPQuery, partial_chunk, additional_steps>(
        left, right, dim);
}

} // namespace
} // namespace spaces
