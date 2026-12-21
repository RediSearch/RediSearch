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
// SVE.cpp and SVE2.cpp both compile this header with different target flags, so it stays in an
// anonymous namespace to keep the two copies apart.
namespace spaces {
namespace {

// One accumulator set. SVE vector types cannot be struct members, so the sums are passed singly.
template <SQ8FP64Kernel Kernel>
inline void SQ8FP64_IntegerStep_SVE(svbool_t pg, const uint8_t *a, const uint8_t *b, svuint32_t &ab,
                                    svuint32_t &aa, svuint32_t &dd, svuint32_t &sum_a,
                                    svuint32_t &sum_b) {
    const svuint8_t ones = svdup_u8(1);
    // The predicated loads zero the lanes past dim, which add nothing to any sum.
    const svuint8_t va = svld1_u8(pg, a);
    const svuint8_t vb = svld1_u8(pg, b);
    ab = svdot_u32(ab, va, vb);
    sum_a = svdot_u32(sum_a, va, ones);
    sum_b = svdot_u32(sum_b, vb, ones);
    if constexpr (Kernel == SQ8FP64Kernel::L2) {
        aa = svdot_u32(aa, va, va);
        const svuint8_t d = svabd_u8_x(svptrue_b8(), va, vb); // (a - b)^2 == |a - b|^2
        dd = svdot_u32(dd, d, d);
    }
}

// Two accumulator sets over two vectors per iteration break the svdot dependency chains.
template <SQ8FP64Kernel Kernel>
double SQ8FP64_IntegerDistance_SVE(const void *left, const void *right, size_t dim) {
    assert(dim <= UINT8_MAX_EXACT_SIMD_DIM);
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(left, right, dim);
    const svbool_t all = svptrue_b8();
    const size_t chunk = svcntb();
    svuint32_t ab0 = svdup_u32(0), aa0 = svdup_u32(0), dd0 = svdup_u32(0);
    svuint32_t sum_a0 = svdup_u32(0), sum_b0 = svdup_u32(0);
    svuint32_t ab1 = svdup_u32(0), aa1 = svdup_u32(0), dd1 = svdup_u32(0);
    svuint32_t sum_a1 = svdup_u32(0), sum_b1 = svdup_u32(0);
    size_t i = 0;
    for (; i + 2 * chunk <= dim; i += 2 * chunk) {
        SQ8FP64_IntegerStep_SVE<Kernel>(all, op.a + i, op.b + i, ab0, aa0, dd0, sum_a0, sum_b0);
        SQ8FP64_IntegerStep_SVE<Kernel>(all, op.a + i + chunk, op.b + i + chunk, ab1, aa1, dd1,
                                        sum_a1, sum_b1);
    }
    // Under two vectors remain. The checks keep the tail pointers within the blobs.
    if (i < dim) {
        SQ8FP64_IntegerStep_SVE<Kernel>(svwhilelt_b8_u64(i, dim), op.a + i, op.b + i, ab0, aa0, dd0,
                                        sum_a0, sum_b0);
    }
    if (i + chunk < dim) {
        SQ8FP64_IntegerStep_SVE<Kernel>(svwhilelt_b8_u64(i + chunk, dim), op.a + i + chunk,
                                        op.b + i + chunk, ab1, aa1, dd1, sum_a1, sum_b1);
    }
    // Each sum fits uint32 (see sq8_fp64_integer.h), so adding the two sets cannot wrap.
    const svbool_t all32 = svptrue_b32();
    SQ8FP64CodeSums s;
    s.a = svaddv_u32(all32, svadd_u32_x(all32, sum_a0, sum_a1));
    s.b = svaddv_u32(all32, svadd_u32_x(all32, sum_b0, sum_b1));
    s.ab = svaddv_u32(all32, svadd_u32_x(all32, ab0, ab1));
    s.aa = svaddv_u32(all32, svadd_u32_x(all32, aa0, aa1));
    s.dd = svaddv_u32(all32, svadd_u32_x(all32, dd0, dd1));
    return SQ8FP64_CombineCodeSums<Kernel>(op, dim, s);
}

} // namespace
} // namespace spaces
