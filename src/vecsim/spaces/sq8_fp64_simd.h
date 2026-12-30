/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once
#include "vecsim/spaces/spaces.h"
#include "vecsim/spaces/sq8_fp64_operands.h"
#include <utility>

namespace spaces {

// Each tier supplies its own Ops type so the linker cannot merge functions compiled with
// different target flags. Both AVX2 variants have four lanes, but only one can fuse products.
template <typename Ops, SQ8FP64Kernel Kernel, size_t residual>
static double SQ8FP64_Distance(const void *left, const void *right, size_t dim) {
    using Vec = typename Ops::vec;
    constexpr size_t lanes = Ops::lanes;
    constexpr size_t partial = residual % lanes;
    constexpr bool storedL2 = Kernel == SQ8FP64Kernel::L2;
    const auto op = SQ8FP64_GetOperands<Kernel>(left, right, dim);
    const Vec offset = Ops::set1(storedL2 ? op.min_a - op.min_b : op.min_a);
    const Vec scale = Ops::set1(storedL2 ? op.delta_a - op.delta_b : op.delta_a);
    const Vec min_b = Ops::set1(op.min_b);
    const Vec delta_b = Ops::set1(op.delta_b);

    const auto *a = op.a;
    const auto *b = op.b;
    const auto *end = a + dim;
    constexpr bool query = Kernel == SQ8FP64Kernel::IPQuery || Kernel == SQ8FP64Kernel::L2Query;
    auto step = [&]<size_t count = Ops::lanes>(Vec sum) {
        const Vec x = Ops::codes(a);
        Vec lhs, rhs;
        if constexpr (!query) {
            const Vec y = Ops::codes(b);
            if constexpr (storedL2) {
                lhs = Ops::madd(delta_b, Ops::sub(x, y), Ops::madd(scale, x, offset));
                rhs = lhs;
            } else {
                lhs = Ops::madd(scale, x, offset);
                rhs = Ops::madd(delta_b, y, min_b);
            }
        } else {
            const Vec y = Ops::loadu(reinterpret_cast<const double *>(b));
            if constexpr (Kernel == SQ8FP64Kernel::IPQuery) {
                lhs = x;
                rhs = y;
            } else {
                lhs = Ops::madd(scale, x, Ops::sub(offset, y));
                rhs = lhs;
            }
        }
        a += count;
        b += query ? count * sizeof(double) : count;
        if constexpr (count < lanes) {
            return Ops::template keepFirst<count>(Ops::mul(lhs, rhs));
        }
        return Ops::madd(lhs, rhs, sum);
    };

    Vec sum0 = Ops::zero();
    Vec sum1 = Ops::zero();
    // Dispatch guarantees a full register at offset zero. Mask the product, since a zero
    // code can reconstruct to a nonzero value.
    if constexpr (partial) {
        sum0 = step.template operator()<partial>(sum0);
    }
    if constexpr (residual >= lanes) {
        sum1 = step(sum1);
    }
    while (a < end) {
        sum0 = step(sum0);
        sum1 = step(sum1);
    }
    return SQ8FP64_Finish<Kernel>(op, dim, Ops::reduce(Ops::add(sum0, sum1)));
}

template <typename Ops, SQ8FP64Kernel Kernel>
static dist_func_t<double> ChooseSQ8FP64(size_t dim) {
    return []<size_t... R>(size_t n, std::index_sequence<R...>) {
        static constexpr dist_func_t<double> kernels[] = {SQ8FP64_Distance<Ops, Kernel, R>...};
        return kernels[n % sizeof...(R)];
    }(dim, std::make_index_sequence<2 * Ops::lanes>{});
}

} // namespace spaces
