/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include <arm_sve.h>
#include "vecsim/spaces/sq8_fp64_integer.h"

// Stored-to-stored FP64 SQ8 IP and L2 from exact integer code sums (see sq8_fp64_integer.h).
namespace spaces {
// SVE.cpp and SVE2.cpp both compile this header, under different -march flags. The anonymous
// namespace keeps each tier's bodies to itself; without it they are weak symbols that both
// objects define and link order picks the -march. Dependencies above must stay outside it.
namespace {

// Adds one vector of codes to one accumulator set. SVE vector types cannot be struct members, so
// the sums are passed singly. The predicated loads zero the lanes past pg, which add nothing to
// any sum.
template <SQ8FP64Kernel Kernel>
static inline void SQ8FP64_IntegerStep_SVE(svbool_t pg, const uint8_t *pVect1,
                                           const uint8_t *pVect2, size_t &offset,
                                           const size_t chunk, svuint32_t &ab, svuint32_t &aa,
                                           svuint32_t &dd, svuint32_t &sum_a, svuint32_t &sum_b) {
    const svuint8_t ones = svdup_u8(1);
    const svuint8_t va = svld1_u8(pg, pVect1 + offset);
    const svuint8_t vb = svld1_u8(pg, pVect2 + offset);
    ab = svdot_u32(ab, va, vb);
    sum_a = svdot_u32(sum_a, va, ones);
    sum_b = svdot_u32(sum_b, vb, ones);
    if constexpr (Kernel == SQ8FP64Kernel::L2) {
        aa = svdot_u32(aa, va, va);
        const svuint8_t d = svabd_u8_x(svptrue_b8(), va, vb); // (a - b)^2 == |a - b|^2
        dd = svdot_u32(dd, d, d);
    }
    offset += chunk;
}

// Two accumulator sets over two vectors per iteration break the svdot dependency chains.
template <SQ8FP64Kernel Kernel>
double SQ8FP64_IntegerDistance_SVE(const void *pVect1v, const void *pVect2v, size_t dimension) {
    assert(dimension <= UINT8_MAX_EXACT_SIMD_DIM);
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(pVect1v, pVect2v, dimension);
    const uint8_t *pVect1 = op.a;
    const uint8_t *pVect2 = op.b;
    const svbool_t all = svptrue_b8();
    const size_t chunk = svcntb();
    size_t offset = 0;

    svuint32_t ab0 = svdup_u32(0), aa0 = svdup_u32(0), dd0 = svdup_u32(0);
    svuint32_t sum_a0 = svdup_u32(0), sum_b0 = svdup_u32(0);
    svuint32_t ab1 = svdup_u32(0), aa1 = svdup_u32(0), dd1 = svdup_u32(0);
    svuint32_t sum_a1 = svdup_u32(0), sum_b1 = svdup_u32(0);

    const size_t num_chunks = dimension / (2 * chunk);
    for (size_t i = 0; i < num_chunks; ++i) {
        SQ8FP64_IntegerStep_SVE<Kernel>(all, pVect1, pVect2, offset, chunk, ab0, aa0, dd0, sum_a0,
                                        sum_b0);
        SQ8FP64_IntegerStep_SVE<Kernel>(all, pVect1, pVect2, offset, chunk, ab1, aa1, dd1, sum_a1,
                                        sum_b1);
    }

    // Under two vectors remain. The checks keep the pointers within the blobs.
    if (offset < dimension) {
        SQ8FP64_IntegerStep_SVE<Kernel>(svwhilelt_b8_u64(offset, dimension), pVect1, pVect2, offset,
                                        chunk, ab0, aa0, dd0, sum_a0, sum_b0);
    }
    if (offset < dimension) {
        SQ8FP64_IntegerStep_SVE<Kernel>(svwhilelt_b8_u64(offset, dimension), pVect1, pVect2, offset,
                                        chunk, ab1, aa1, dd1, sum_a1, sum_b1);
    }

    // Each sum is at most 255^2 * UINT8_MAX_EXACT_SIMD_DIM, so adding the two sets and reducing
    // cannot wrap.
    const svbool_t all32 = svptrue_b32();
    SQ8FP64CodeSums s;
    s.a = svaddv_u32(all32, svadd_u32_x(all32, sum_a0, sum_a1));
    s.b = svaddv_u32(all32, svadd_u32_x(all32, sum_b0, sum_b1));
    s.ab = svaddv_u32(all32, svadd_u32_x(all32, ab0, ab1));
    s.aa = svaddv_u32(all32, svadd_u32_x(all32, aa0, aa1));
    s.dd = svaddv_u32(all32, svadd_u32_x(all32, dd0, dd1));
    return SQ8FP64_CombineCodeSums<Kernel>(op, dimension, s);
}

} // namespace
} // namespace spaces
