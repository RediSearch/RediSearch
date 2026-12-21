/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/sq8_fp64_operands.h"

// The FP64 SQ8 loop shared by the x86 tiers (SSE4, AVX2, AVX2+FMA, AVX-512F). Each tier supplies
// an Ops type for its register width:
//   vec, lanes, zero(), set1(d), loadu(const double *), codes(const uint8_t *) (widens `lanes`
//   codes), add, sub, mul, madd(a, b, c) = a * b + c, keepFirst<n>(v) (zeroes lanes >= n) and
//   reduce(v).
// Ops types are distinct per tier, so each tier's instantiations stay distinct symbols although
// the translation units are compiled with different target flags.
namespace spaces {

// Per-vector constants of the lhs / rhs formulas (see SQ8FP64Kernel), broadcast once per call.
template <typename Ops, SQ8FP64Kernel Kernel>
struct SQ8FP64Constants {
    typename Ops::vec k0, k1, k2, k3;

    explicit SQ8FP64Constants(const SQ8FP64Operands &op) {
        if constexpr (Kernel == SQ8FP64Kernel::L2) {
            k0 = Ops::set1(op.min_a - op.min_b);
            k1 = Ops::set1(op.delta_a - op.delta_b);
            k2 = Ops::set1(op.delta_b);
            k3 = Ops::zero();
        } else {
            k0 = Ops::set1(op.min_a);
            k1 = Ops::set1(op.delta_a);
            k2 = Ops::set1(op.min_b);
            k3 = Ops::set1(op.delta_b);
        }
    }
};

// The `lanes` elements of lhs and rhs starting at element i.
template <typename Ops, SQ8FP64Kernel Kernel>
static inline void SQ8FP64_Factors(const SQ8FP64Operands &op,
                                   const SQ8FP64Constants<Ops, Kernel> &k, size_t i,
                                   typename Ops::vec &lhs, typename Ops::vec &rhs) {
    const auto x = Ops::codes(op.a + i);
    [[maybe_unused]] const double *query = reinterpret_cast<const double *>(op.b) + i;
    if constexpr (Kernel == SQ8FP64Kernel::IP) {
        lhs = Ops::madd(k.k1, x, k.k0);
        rhs = Ops::madd(k.k3, Ops::codes(op.b + i), k.k2);
    } else if constexpr (Kernel == SQ8FP64Kernel::IPQuery) {
        lhs = Ops::madd(k.k1, x, k.k0);
        rhs = Ops::loadu(query);
    } else if constexpr (Kernel == SQ8FP64Kernel::L2) {
        const auto y = Ops::codes(op.b + i);
        lhs = Ops::madd(k.k2, Ops::sub(x, y), Ops::madd(k.k1, x, k.k0));
        rhs = lhs;
    } else {
        lhs = Ops::madd(k.k1, x, Ops::sub(k.k0, Ops::loadu(query)));
        rhs = lhs;
    }
}

// Sums lhs_i * rhs_i over 2 * lanes elements per iteration, on two accumulators. The residual
// (dim % (2 * lanes)) is resolved at compile time and handled first, so the main loop has no
// branches and may run zero times. Requires dim >= lanes: the sub-register part of the residual
// reads one full register from element 0 and zeroes the lanes the rest of the loop covers.
template <typename Ops, SQ8FP64Kernel Kernel, unsigned char residual> // 0..2*lanes-1
double SQ8FP64_Distance_X86(const void *left, const void *right, size_t dim) {
    constexpr size_t lanes = Ops::lanes;
    static_assert(residual < 2 * lanes);
    const SQ8FP64Operands op = SQ8FP64_GetOperands<Kernel>(left, right, dim);
    const SQ8FP64Constants<Ops, Kernel> k(op);
    typename Ops::vec sum0 = Ops::zero();
    typename Ops::vec sum1 = Ops::zero();
    typename Ops::vec lhs;
    typename Ops::vec rhs;
    size_t i = 0;
    if constexpr (residual % lanes) {
        SQ8FP64_Factors<Ops, Kernel>(op, k, 0, lhs, rhs);
        sum0 = Ops::template keepFirst<residual % lanes>(Ops::mul(lhs, rhs));
        i = residual % lanes;
    }
    if constexpr (residual >= lanes) {
        SQ8FP64_Factors<Ops, Kernel>(op, k, i, lhs, rhs);
        sum1 = Ops::madd(lhs, rhs, sum1);
        i += lanes;
    }
    for (; i < dim; i += 2 * lanes) {
        SQ8FP64_Factors<Ops, Kernel>(op, k, i, lhs, rhs);
        sum0 = Ops::madd(lhs, rhs, sum0);
        SQ8FP64_Factors<Ops, Kernel>(op, k, i + lanes, lhs, rhs);
        sum1 = Ops::madd(lhs, rhs, sum1);
    }
    return SQ8FP64_Finish<Kernel>(Ops::reduce(Ops::add(sum0, sum1)));
}

} // namespace spaces
