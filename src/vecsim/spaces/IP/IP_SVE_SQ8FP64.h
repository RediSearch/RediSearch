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

// Widens the codes of the active lanes of pg to doubles.
static inline svfloat64_t SQ8FP64_LoadCodes_SVE(svbool_t pg, const uint8_t *codes) {
    return svcvt_f64_u64_x(pg, svld1ub_u64(pg, codes));
}

static inline double SQ8FP64_ReduceAdd_SVE(svfloat64_t sum0, svfloat64_t sum1, svfloat64_t sum2,
                                           svfloat64_t sum3) {
    const svbool_t all = svptrue_b64();
    return svaddv_f64(all,
                      svadd_f64_x(all, svadd_f64_x(all, sum0, sum1), svadd_f64_x(all, sum2, sum3)));
}

// Stored IP: sum += (min_a + delta_a * x) * (min_b + delta_b * y) for the active lanes of pg. The
// merging accumulate leaves the inactive lanes of sum unchanged.
static inline void SQ8FP64_InnerProductStep_SVE(svbool_t pg, const uint8_t *pVect1,
                                                const uint8_t *pVect2, size_t &offset,
                                                svfloat64_t &sum, const size_t chunk,
                                                svfloat64_t min_a, svfloat64_t delta_a,
                                                svfloat64_t min_b, svfloat64_t delta_b) {
    const svfloat64_t x = SQ8FP64_LoadCodes_SVE(pg, pVect1 + offset);
    const svfloat64_t y = SQ8FP64_LoadCodes_SVE(pg, pVect2 + offset);
    const svfloat64_t lhs = svmla_f64_x(pg, min_a, x, delta_a);
    const svfloat64_t rhs = svmla_f64_x(pg, min_b, y, delta_b);
    sum = svmla_f64_m(pg, sum, lhs, rhs);
    offset += chunk;
}

// Query IP: sum += x * y for the active lanes of pg, without dequantizing x.
static inline void SQ8FP64_FP64_InnerProductStep_SVE(svbool_t pg, const uint8_t *pVect1,
                                                     const double *pVect2, size_t &offset,
                                                     svfloat64_t &sum, const size_t chunk) {
    const svfloat64_t x = SQ8FP64_LoadCodes_SVE(pg, pVect1 + offset);
    sum = svmla_f64_m(pg, sum, x, svld1_f64(pg, pVect2 + offset));
    offset += chunk;
}

template <bool partial_chunk, unsigned char additional_steps>
double SQ8FP64_InnerProductSIMD_SVE(const void *pVect1v, const void *pVect2v, size_t dimension) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<SQ8FP64Kernel::IP>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const svbool_t all = svptrue_b64();
    const size_t chunk = svcntd();
    size_t offset = 0;
    const svfloat64_t min_a = svdup_f64(op.min_a);
    const svfloat64_t delta_a = svdup_f64(op.delta_a);
    const svfloat64_t min_b = svdup_f64(op.min_b);
    const svfloat64_t delta_b = svdup_f64(op.delta_b);

    // Multiple accumulators break the FMA dependency chain.
    svfloat64_t sum0 = svdup_f64(0.0);
    svfloat64_t sum1 = svdup_f64(0.0);
    svfloat64_t sum2 = svdup_f64(0.0);
    svfloat64_t sum3 = svdup_f64(0.0);

    const size_t num_chunks = dimension / (4 * chunk);
    for (size_t i = 0; i < num_chunks; ++i) {
        SQ8FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum0, chunk, min_a, delta_a,
                                     min_b, delta_b);
        SQ8FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum1, chunk, min_a, delta_a,
                                     min_b, delta_b);
        SQ8FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum2, chunk, min_a, delta_a,
                                     min_b, delta_b);
        SQ8FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum3, chunk, min_a, delta_a,
                                     min_b, delta_b);
    }

    if constexpr (additional_steps >= 1) {
        SQ8FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum0, chunk, min_a, delta_a,
                                     min_b, delta_b);
    }
    if constexpr (additional_steps >= 2) {
        SQ8FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum1, chunk, min_a, delta_a,
                                     min_b, delta_b);
    }
    if constexpr (additional_steps >= 3) {
        SQ8FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum2, chunk, min_a, delta_a,
                                     min_b, delta_b);
    }

    if constexpr (partial_chunk) {
        const svbool_t pg = svwhilelt_b64_u64(offset, dimension);
        SQ8FP64_InnerProductStep_SVE(pg, pVect1, pVect2, offset, sum3, chunk, min_a, delta_a, min_b,
                                     delta_b);
    }

    return SQ8FP64_Finish<SQ8FP64Kernel::IP>(op, dimension,
                                             SQ8FP64_ReduceAdd_SVE(sum0, sum1, sum2, sum3));
}

template <bool partial_chunk, unsigned char additional_steps>
double SQ8FP64_FP64_InnerProductSIMD_SVE(const void *pVect1v, const void *pVect2v,
                                         size_t dimension) {
    const SQ8FP64Operands op =
        SQ8FP64_GetOperands<SQ8FP64Kernel::IPQuery>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const double *pVect2 = static_cast<const double *>(pVect2v);
    const svbool_t all = svptrue_b64();
    const size_t chunk = svcntd();
    size_t offset = 0;

    svfloat64_t sum0 = svdup_f64(0.0);
    svfloat64_t sum1 = svdup_f64(0.0);
    svfloat64_t sum2 = svdup_f64(0.0);
    svfloat64_t sum3 = svdup_f64(0.0);

    const size_t num_chunks = dimension / (4 * chunk);
    for (size_t i = 0; i < num_chunks; ++i) {
        SQ8FP64_FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum0, chunk);
        SQ8FP64_FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum1, chunk);
        SQ8FP64_FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum2, chunk);
        SQ8FP64_FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum3, chunk);
    }

    if constexpr (additional_steps >= 1) {
        SQ8FP64_FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum0, chunk);
    }
    if constexpr (additional_steps >= 2) {
        SQ8FP64_FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum1, chunk);
    }
    if constexpr (additional_steps >= 3) {
        SQ8FP64_FP64_InnerProductStep_SVE(all, pVect1, pVect2, offset, sum2, chunk);
    }

    if constexpr (partial_chunk) {
        const svbool_t pg = svwhilelt_b64_u64(offset, dimension);
        SQ8FP64_FP64_InnerProductStep_SVE(pg, pVect1, pVect2, offset, sum3, chunk);
    }

    return SQ8FP64_Finish<SQ8FP64Kernel::IPQuery>(op, dimension,
                                                  SQ8FP64_ReduceAdd_SVE(sum0, sum1, sum2, sum3));
}

} // namespace
} // namespace spaces
