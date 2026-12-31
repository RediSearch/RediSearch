/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/IP/IP_SVE_SQ8FP64.h"

namespace spaces {
namespace {

// Stored L2 residual (see SQ8FP64Kernel::L2): (min_a - min_b) + (delta_a - delta_b) * x
// + delta_b * (x - y), squared into sum for the active lanes of pg.
static inline void SQ8FP64_L2SqrStep_SVE(svbool_t pg, const uint8_t *pVect1, const uint8_t *pVect2,
                                         size_t &offset, svfloat64_t &sum, const size_t chunk,
                                         svfloat64_t dmin, svfloat64_t ddelta,
                                         svfloat64_t delta_b) {
    const svfloat64_t x = SQ8FP64_LoadCodes_SVE(pg, pVect1 + offset);
    const svfloat64_t y = SQ8FP64_LoadCodes_SVE(pg, pVect2 + offset);
    const svfloat64_t scaled = svmla_f64_x(pg, dmin, x, ddelta);
    const svfloat64_t diff = svmla_f64_x(pg, scaled, svsub_f64_x(pg, x, y), delta_b);
    sum = svmla_f64_m(pg, sum, diff, diff);
    offset += chunk;
}

// Query L2 residual: delta * x + (min - y), squared into sum for the active lanes of pg.
static inline void SQ8FP64_FP64_L2SqrStep_SVE(svbool_t pg, const uint8_t *pVect1,
                                              const double *pVect2, size_t &offset,
                                              svfloat64_t &sum, const size_t chunk,
                                              svfloat64_t min_val, svfloat64_t delta) {
    const svfloat64_t x = SQ8FP64_LoadCodes_SVE(pg, pVect1 + offset);
    const svfloat64_t shift = svsub_f64_x(pg, min_val, svld1_f64(pg, pVect2 + offset));
    const svfloat64_t diff = svmla_f64_x(pg, shift, x, delta);
    sum = svmla_f64_m(pg, sum, diff, diff);
    offset += chunk;
}

template <bool partial_chunk, unsigned char additional_steps>
double SQ8FP64_L2SqrSIMD_SVE(const void *pVect1v, const void *pVect2v, size_t dimension) {
    const SQ8FP64Operands op = SQ8FP64_GetOperands<SQ8FP64Kernel::L2>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const svbool_t all = svptrue_b64();
    const size_t chunk = svcntd();
    size_t offset = 0;
    const svfloat64_t dmin = svdup_f64(op.min_a - op.min_b);
    const svfloat64_t ddelta = svdup_f64(op.delta_a - op.delta_b);
    const svfloat64_t delta_b = svdup_f64(op.delta_b);

    svfloat64_t sum0 = svdup_f64(0.0);
    svfloat64_t sum1 = svdup_f64(0.0);
    svfloat64_t sum2 = svdup_f64(0.0);
    svfloat64_t sum3 = svdup_f64(0.0);

    const size_t num_chunks = dimension / (4 * chunk);
    for (size_t i = 0; i < num_chunks; ++i) {
        SQ8FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum0, chunk, dmin, ddelta, delta_b);
        SQ8FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum1, chunk, dmin, ddelta, delta_b);
        SQ8FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum2, chunk, dmin, ddelta, delta_b);
        SQ8FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum3, chunk, dmin, ddelta, delta_b);
    }

    if constexpr (additional_steps >= 1) {
        SQ8FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum0, chunk, dmin, ddelta, delta_b);
    }
    if constexpr (additional_steps >= 2) {
        SQ8FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum1, chunk, dmin, ddelta, delta_b);
    }
    if constexpr (additional_steps >= 3) {
        SQ8FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum2, chunk, dmin, ddelta, delta_b);
    }

    if constexpr (partial_chunk) {
        const svbool_t pg = svwhilelt_b64_u64(offset, dimension);
        SQ8FP64_L2SqrStep_SVE(pg, pVect1, pVect2, offset, sum3, chunk, dmin, ddelta, delta_b);
    }

    return SQ8FP64_Finish<SQ8FP64Kernel::L2>(op, dimension,
                                             SQ8FP64_ReduceAdd_SVE(sum0, sum1, sum2, sum3));
}

template <bool partial_chunk, unsigned char additional_steps>
double SQ8FP64_FP64_L2SqrSIMD_SVE(const void *pVect1v, const void *pVect2v, size_t dimension) {
    const SQ8FP64Operands op =
        SQ8FP64_GetOperands<SQ8FP64Kernel::L2Query>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const double *pVect2 = static_cast<const double *>(pVect2v);
    const svbool_t all = svptrue_b64();
    const size_t chunk = svcntd();
    size_t offset = 0;
    const svfloat64_t min_val = svdup_f64(op.min_a);
    const svfloat64_t delta = svdup_f64(op.delta_a);

    svfloat64_t sum0 = svdup_f64(0.0);
    svfloat64_t sum1 = svdup_f64(0.0);
    svfloat64_t sum2 = svdup_f64(0.0);
    svfloat64_t sum3 = svdup_f64(0.0);

    const size_t num_chunks = dimension / (4 * chunk);
    for (size_t i = 0; i < num_chunks; ++i) {
        SQ8FP64_FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum0, chunk, min_val, delta);
        SQ8FP64_FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum1, chunk, min_val, delta);
        SQ8FP64_FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum2, chunk, min_val, delta);
        SQ8FP64_FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum3, chunk, min_val, delta);
    }

    if constexpr (additional_steps >= 1) {
        SQ8FP64_FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum0, chunk, min_val, delta);
    }
    if constexpr (additional_steps >= 2) {
        SQ8FP64_FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum1, chunk, min_val, delta);
    }
    if constexpr (additional_steps >= 3) {
        SQ8FP64_FP64_L2SqrStep_SVE(all, pVect1, pVect2, offset, sum2, chunk, min_val, delta);
    }

    if constexpr (partial_chunk) {
        const svbool_t pg = svwhilelt_b64_u64(offset, dimension);
        SQ8FP64_FP64_L2SqrStep_SVE(pg, pVect1, pVect2, offset, sum3, chunk, min_val, delta);
    }

    return SQ8FP64_Finish<SQ8FP64Kernel::L2Query>(op, dimension,
                                                  SQ8FP64_ReduceAdd_SVE(sum0, sum1, sum2, sum3));
}

} // namespace
} // namespace spaces
