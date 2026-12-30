/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include <algorithm>
#include <cassert>
#include <concepts>
#include <span>

#include "vecsim/spaces/computer/preprocessors.h"
#include "vecsim/utils/vecsim_stl.h"

static const size_t MAX_QUANT_NORMALIZATION_SET_SIZE = 100 * DEFAULT_BLOCK_SIZE;

/** Writer-owned SQ8 training state. Inputs must be the stored, preprocessed vectors.
 * Callers synchronize mutations and subtract a vector before overwriting or deleting it.
 */
class SQ8TrainingState {
    // The running sum holds samples times SUM_SCALE, so up to 1 / SUM_SCALE finite doubles sum
    // without overflowing. Power-of-two scaling is exact unless the scaled value is subnormal,
    // so the mean matches an unscaled sum for FP32 and FP16 samples, and for FP64 samples above
    // about 2^-990.
    static constexpr double SUM_SCALE = 0x1p-32;
    static_assert(MAX_QUANT_NORMALIZATION_SET_SIZE <= size_t{1} << 32);

    static double widen(double value) { return value * SUM_SCALE; }
    static double widen(vecsim_types::float16 value) {
        return static_cast<double>(to_fp32(value)) * SUM_SCALE;
    }

    size_t normalizationSetSize;
    vecsim_stl::vector<double> runningSumVec;
    size_t count{0};

public:
    SQ8TrainingState(const std::shared_ptr<VecSimAllocator> &allocator, size_t dim,
                     size_t normalization_set_size)
        : normalizationSetSize(std::min(normalization_set_size, MAX_QUANT_NORMALIZATION_SET_SIZE)),
          runningSumVec(dim, 0.0, allocator) {}

    template <typename T>
        requires QuantInput<T> || std::same_as<T, double>
    void add(std::span<const T> vector) {
        assert(vector.size() == runningSumVec.size());
        for (size_t i = 0; i < vector.size(); ++i) {
            runningSumVec[i] += widen(vector[i]);
        }
        ++count;
    }

    template <typename T>
        requires QuantInput<T> || std::same_as<T, double>
    void subtract(std::span<const T> vector) {
        assert(count > 0);
        assert(vector.size() == runningSumVec.size());
        for (size_t i = 0; i < vector.size(); ++i) {
            runningSumVec[i] -= widen(vector[i]);
        }
        --count;
    }

    bool shouldFinalize() const { return count > 0 && count >= normalizationSetSize; }

    /// Requires at least one live training vector.
    template <std::floating_point MeanType = float>
    [[nodiscard]] vecsim_stl::vector<MeanType> calculateMean() const {
        assert(count > 0);
        vecsim_stl::vector<MeanType> mean(runningSumVec.size(), runningSumVec.getAllocator());
        for (size_t i = 0; i < runningSumVec.size(); ++i) {
            mean[i] = static_cast<MeanType>(
                (runningSumVec[i] / static_cast<double>(count)) * (1 / SUM_SCALE));
        }
        return mean;
    }

    size_t getCount() const { return count; }
    size_t getNormalizationSetSize() const { return normalizationSetSize; }
    /// The unscaled running sum, which may overflow where the mean does not.
    [[nodiscard]] vecsim_stl::vector<double> getRunningSum() const {
        vecsim_stl::vector<double> sum(runningSumVec);
        for (double &value : sum) {
            value *= 1 / SUM_SCALE;
        }
        return sum;
    }
};
