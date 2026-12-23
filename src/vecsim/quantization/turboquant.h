/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include "vecsim/quantization/turboquant_rotation.h"
#include "vecsim/spaces/IP_space.h"
#include "vecsim/utils/alignment.h"
#include "vecsim/utils/vecsim_stl.h"
#include <algorithm>
#include <cassert>
#include <cmath>
#include <concepts>
#include <cstring>
#include <functional>
#include <limits>
#include <numbers>
#include <random>
#include <ranges>
#include <span>
#include <stdexcept>
#ifdef BUILD_TESTS
class TurboQuantTest;
#endif

namespace vecsim::quantization {

// MSE TurboQuant for 1 - inner product. Stored vectors encode the centered residual r = x - mean
// as [packed codes][scale][x.mean]. For decoded centroids c and rotation R, the scale is
// ||r|| / ((R*r/||r||).c). Queries split q into its component along the mean and the residual.
class TurboQuant {
#ifdef BUILD_TESTS
    friend class ::TurboQuantTest;
#endif
    std::shared_ptr<VecSimAllocator> allocator_;
    size_t dim_;
    unsigned bits_;
    const spaces::TurboQuantKernels kernels_;
    size_t code_bytes_;
    TurboQuantRotation rotation_;
    vecsim_stl::vector<float> centroids_;
    vecsim_stl::vector<float> bias_mean_;
    double bias_mean_norm_squared_ = 0;

    static size_t validatedDim(const std::shared_ptr<VecSimAllocator> &allocator, size_t dim,
                               unsigned bits, std::span<const float> mean) {
        if (!allocator || !dimSupported(dim) || (bits != 2 && bits != 3) || mean.size() != dim)
            throw std::invalid_argument("TurboQuant requires dim % 64 == 0, 2/3 bits and a mean");
        for (float value : mean) {
            if (!std::isfinite(value))
                throw std::invalid_argument("TurboQuant bias mean must be finite");
        }
        return dim;
    }

    static uint64_t splitSeed(uint64_t seed) {
        seed += UINT64_C(0x9e3779b97f4a7c15);
        seed = (seed ^ (seed >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
        seed = (seed ^ (seed >> 27)) * UINT64_C(0x94d049bb133111eb);
        return seed ^ (seed >> 31);
    }

    void initializeRotation(uint64_t seed) {
        std::mt19937_64 rotation_rng(splitSeed(seed)); // NOSONAR(S2245) not for security
        rotation_.generate(dim_, rotation_rng);
    }

    void initializeCentroids() {
        // The exact finite-d sphere marginal is (1-z*z)^((d-3)/2). With z=sin(theta),
        // integration weight becomes cos(theta)^(d-2), including the singular d=2 case.
        // Midpoint quadrature approximates its Lloyd-Max solution; it is not a Gaussian codebook.
        constexpr size_t samples = 32768;
        vecsim_stl::vector<double> coordinates(samples, allocator_);
        vecsim_stl::vector<double> weights(samples, allocator_);
        const size_t levels = centroids_.size();
        vecsim_stl::vector<double> centers(levels, allocator_);
        vecsim_stl::vector<double> masses(levels, allocator_);
        vecsim_stl::vector<double> sums(levels, allocator_);
        for (size_t sample = 0; sample < samples; ++sample) {
            const double theta = std::numbers::pi * ((sample + 0.5) / samples - 0.5);
            coordinates[sample] = std::sin(theta);
            weights[sample] = std::pow(std::cos(theta), static_cast<double>(dim_ - 2));
        }
        for (size_t level = 0; level < levels; ++level) {
            centers[level] = (2.0 * level + 1.0 - levels) / levels *
                             std::min(1.0, 2.5 / std::sqrt(static_cast<double>(dim_)));
        }
        bool converged = false;
        for (unsigned iteration = 0; iteration < 1024; ++iteration) {
            std::fill(masses.begin(), masses.end(), 0);
            std::fill(sums.begin(), sums.end(), 0);
            size_t cell = 0;
            for (size_t sample = 0; sample < samples; ++sample) {
                while (cell + 1 < levels &&
                       coordinates[sample] > (centers[cell] + centers[cell + 1]) * 0.5) {
                    ++cell;
                }
                masses[cell] += weights[sample];
                sums[cell] += weights[sample] * coordinates[sample];
            }
            double movement = 0;
            for (size_t level = 0; level < levels; ++level) {
                if (!(masses[level] > 0)) {
                    throw std::runtime_error("TurboQuant sphere codebook has an empty cell");
                }
                const double updated = sums[level] / masses[level];
                movement = std::max(movement, std::abs(updated - centers[level]));
                centers[level] = updated;
            }
            if (movement < 1e-12) {
                converged = true;
                break;
            }
        }
        if (!converged) {
            throw std::runtime_error("TurboQuant sphere codebook did not converge");
        }
        // Mirroring makes the central midpoint exactly zero, which encode relies on.
        for (size_t level = 0; level < levels / 2; ++level) {
            centroids_[levels / 2 + level] = static_cast<float>(centers[levels / 2 + level]);
            centroids_[levels / 2 - 1 - level] = -centroids_[levels / 2 + level];
        }
    }

    void writeCode(unsigned char *bytes, size_t coordinate, unsigned code) const {
        const size_t start = coordinate * bits_;
        for (unsigned bit = 0; bit < bits_; ++bit) {
            bytes[(start + bit) / 8] |= ((code >> bit) & 1U) << ((start + bit) % 8);
        }
    }
    // field is a StoredField, declared later in the class.
    size_t storedFieldOffset(size_t field) const { return code_bytes_ + field * sizeof(double); }
    static float distanceFromInnerProduct(double inner) {
        constexpr double limit = std::numeric_limits<float>::max();
        return static_cast<float>(std::clamp(1.0 - inner, -limit, limit));
    }

public:
    // The rotation needs a block of at least 64; the permutation draw needs dim < 2^32.
    static bool dimSupported(size_t dim) {
        return TurboQuantRotation::hadamardBlock(dim) != 0 &&
               dim <= std::numeric_limits<uint32_t>::max();
    }

    TurboQuant(std::shared_ptr<VecSimAllocator> allocator, size_t dim, unsigned bits, uint64_t seed,
               std::span<const float> mean)
        : allocator_(std::move(allocator)), dim_(validatedDim(allocator_, dim, bits, mean)),
          bits_(bits), kernels_(spaces::GetTurboQuantKernels(bits)),
          code_bytes_(codeBytes(dim_, bits_)), rotation_(allocator_),
          centroids_(size_t{1} << bits_, allocator_), bias_mean_(dim_, allocator_) {
        initializeRotation(seed);
        initializeCentroids();
        setMean(mean);
    }

    // Writer-only: install a fitted mean before any vector is stored, with readers excluded.
    // Updates the buffers in place, so the codec address and cached dispatches remain valid.
    void setMean(std::span<const float> mean) noexcept {
        assert(mean.size() == dim_ && mean.data() != bias_mean_.data());
        bias_mean_norm_squared_ = 0;
        for (float value : mean) {
            bias_mean_norm_squared_ += double(value) * value;
        }
        std::copy(mean.begin(), mean.end(), bias_mean_.begin());
    }

    size_t dim() const { return dim_; }
    unsigned bits() const { return bits_; }
    const TurboQuantRotation &rotation() const { return rotation_; }
    std::span<const float> centroids() const { return {centroids_.data(), centroids_.size()}; }
    std::span<const float> biasMean() const { return {bias_mean_.data(), bias_mean_.size()}; }

    // Restore before publishing the codec or using it to encode a new vector.
    // The codebook must be symmetric, as initializeCentroids builds it, so that every
    // coordinate is coded with a centroid of its own sign.
    void restoreCentroids(std::span<const float> centers) {
        if (centers.size() != centroids_.size() ||
            !std::ranges::all_of(
                centers,
                [](float center) { return std::isfinite(center) && std::abs(center) <= 1.0f; }) ||
            std::ranges::adjacent_find(centers, std::greater_equal<float>{}) != centers.end() ||
            !std::ranges::equal(centers, centers | std::views::reverse, {}, {},
                                std::negate<float>{})) {
            throw std::invalid_argument("Invalid persisted TurboQuant centroids");
        }
        std::ranges::copy(centers, centroids_.begin());
    }
    // FP64 fields after the packed codes of a stored vector, in this order.
    enum StoredField : size_t { SCALE, INPUT_MEAN_IP, STORED_FIELD_COUNT };
    // FP64 fields after the FP32 coordinates of a prepared query, in this order.
    enum QueryField : size_t { QUERY_SCALE, PROJECTION, QUERY_FIELD_COUNT };

    static size_t codeBytes(size_t dim, unsigned bits) { return (dim * bits + 7) / 8; }
    static size_t storageBytes(size_t dim, unsigned bits) {
        return codeBytes(dim, bits) + STORED_FIELD_COUNT * sizeof(double);
    }
    size_t storageBytes() const { return storageBytes(dim_, bits_); }
    size_t queryBytes() const { return dim_ * sizeof(float) + QUERY_FIELD_COUNT * sizeof(double); }
    // Rotation, centroids and mean, each in its own allocation(s).
    static size_t sharedDataBytes(size_t dim, unsigned bits) {
        return TurboQuantRotation::sharedBytesFor(dim) +
               ((size_t(1) << bits) + dim) * sizeof(float);
    }

    // Encodes x - mean. Reads all of `input` before writing `stored`, so they may alias.
    template <typename InputT = float>
        requires std::same_as<InputT, float> || std::same_as<InputT, double>
    void encode(const void *input, void *stored) const {
        const auto *input_bytes = static_cast<const unsigned char *>(input);
        // The sum of squared differences of finite FP32 values fits in FP64, but finite FP64
        // residuals can overflow it, so that case is rescaled below.
        double squared_norm = 0, input_mean_dot = 0;
        for (size_t i = 0; i < dim_; ++i) {
            const double value = load_unaligned<InputT>(input_bytes + i * sizeof(InputT));
            const double residual = value - bias_mean_[i];
            squared_norm += residual * residual;
            input_mean_dot += value * bias_mean_[i];
        }
        auto *bytes = static_cast<unsigned char *>(stored);
        if (squared_norm == 0) {
            std::memset(bytes, 0, storageBytes());
            store_unaligned<double>(bytes + storedFieldOffset(INPUT_MEAN_IP), input_mean_dot);
            return;
        }
        double norm = std::sqrt(squared_norm);
        double inv_norm = 1.0 / norm;
        double residual_scale = 1.0;
        if constexpr (std::same_as<InputT, double>) {
            if (!std::isfinite(squared_norm)) {
                // Only infinite residuals stay on the plain path (NaN yields NaN on either path).
                // For finite residuals, divide by the largest one so the squares stay bounded
                // and the unit vector stays finite.
                double max_abs = 0;
                for (size_t i = 0; i < dim_; ++i) {
                    const double value = load_unaligned<InputT>(input_bytes + i * sizeof(InputT));
                    max_abs = std::max(max_abs, std::abs(value - bias_mean_[i]));
                }
                if (std::isfinite(max_abs)) {
                    double scaled_squared_norm = 0;
                    for (size_t i = 0; i < dim_; ++i) {
                        const double value =
                            load_unaligned<InputT>(input_bytes + i * sizeof(InputT));
                        const double scaled = (value - bias_mean_[i]) / max_abs;
                        scaled_squared_norm += scaled * scaled;
                    }
                    residual_scale = 1.0 / max_abs;
                    inv_norm = 1.0 / std::sqrt(scaled_squared_norm);
                    norm = max_abs * std::sqrt(scaled_squared_norm);
                }
            }
        }
        vecsim_stl::vector<float> unit(dim_, allocator_);
        for (size_t i = 0; i < dim_; ++i) {
            const double value = load_unaligned<InputT>(input_bytes + i * sizeof(InputT));
            unit[i] = static_cast<float>((value - bias_mean_[i]) * residual_scale * inv_norm);
        }
        std::memset(bytes, 0, storageBytes());
        {
            vecsim_stl::vector<float> scratch(dim_, allocator_);
            rotation_.apply(unit.data(), unit.data(), scratch.data()); // unit now holds R*unit
        }
        double unit_code_dot = 0;
        for (size_t row = 0; row < dim_; ++row) {
            const float rotated = unit[row];
            unsigned code = 0;
            while (code + 1 < centroids_.size() &&
                   rotated > (centroids_[code] + centroids_[code + 1]) * 0.5f) {
                ++code;
            }
            writeCode(bytes, row, code);
            unit_code_dot += double(rotated) * centroids_[code];
        }
        // Nonfinite input is not rejected upstream and yields NaN, which must not abort.
        assert(!(unit_code_dot <= 0));
        store_unaligned<double>(bytes + storedFieldOffset(SCALE), norm / unit_code_dot);
        store_unaligned<double>(bytes + storedFieldOffset(INPUT_MEAN_IP), input_mean_dot);
    }

    // The output buffer is FP32-aligned. Input and the FP64 trailer are read as bytes.
    template <typename InputT = float>
        requires std::same_as<InputT, float> || std::same_as<InputT, double>
    void prepareQuery(const void *input, void *query) const {
        const auto *input_bytes = static_cast<const unsigned char *>(input);
        auto *output = static_cast<float *>(query);
        double mean_ip = 0;
        for (size_t i = 0; i < dim_; ++i) {
            const double value = load_unaligned<InputT>(input_bytes + i * sizeof(InputT));
            mean_ip += bias_mean_[i] * value;
        }
        const double projection =
            bias_mean_norm_squared_ == 0 ? 0 : mean_ip / bias_mean_norm_squared_;
        // Score the mean direction from exact projections. Rotate only the part perpendicular
        // to the mean, scaled to keep the FP32 transform and packed dot bounded.
        double query_scale = 0;
        for (size_t i = 0; i < dim_; ++i) {
            const double value = load_unaligned<InputT>(input_bytes + i * sizeof(InputT));
            query_scale = std::max(query_scale, std::abs(value - projection * bias_mean_[i]));
        }
        const double inv_scale = query_scale == 0 ? 0 : 1.0 / query_scale;
        for (size_t i = 0; i < dim_; ++i) {
            const double value = load_unaligned<InputT>(input_bytes + i * sizeof(InputT));
            output[i] = static_cast<float>((value - projection * bias_mean_[i]) * inv_scale);
        }
        vecsim_stl::vector<float> scratch(dim_, allocator_);
        rotation_.apply(output, output, scratch.data());
        auto *trailer = reinterpret_cast<unsigned char *>(output + dim_);
        store_unaligned<double>(trailer + QUERY_SCALE * sizeof(double), query_scale);
        store_unaligned<double>(trailer + PROJECTION * sizeof(double), projection);
    }

    // Residual reconstruction and the exact mean term are both linear in the query.
    float queryDistance(const void *stored, const void *query) const {
        const auto *bytes = static_cast<const unsigned char *>(stored);
        const auto *query_bytes = static_cast<const unsigned char *>(query);
        const auto *trailer = query_bytes + dim_ * sizeof(float);
        const double query_scale = load_unaligned<double>(trailer + QUERY_SCALE * sizeof(double));
        const double scale = load_unaligned<double>(bytes + storedFieldOffset(SCALE));
        const double residual_ip =
            scale * query_scale * kernels_.query(bytes, query_bytes, centroids_.data(), dim_);
        const double projection = load_unaligned<double>(trailer + PROJECTION * sizeof(double));
        const double input_mean_ip =
            load_unaligned<double>(bytes + storedFieldOffset(INPUT_MEAN_IP));
        return distanceFromInnerProduct(residual_ip + projection * input_mean_ip);
    }

    // Use exact residual-to-mean cross terms. Only the packed residual dot is approximate.
    float storedDistance(const void *a, const void *b) const {
        const auto *bytes_a = static_cast<const unsigned char *>(a);
        const auto *bytes_b = static_cast<const unsigned char *>(b);
        const double scale_a = load_unaligned<double>(bytes_a + storedFieldOffset(SCALE));
        const double scale_b = load_unaligned<double>(bytes_b + storedFieldOffset(SCALE));
        const double input_mean_a =
            load_unaligned<double>(bytes_a + storedFieldOffset(INPUT_MEAN_IP));
        const double input_mean_b =
            load_unaligned<double>(bytes_b + storedFieldOffset(INPUT_MEAN_IP));
        if (scale_a == 0 || scale_b == 0) {
            return distanceFromInnerProduct(scale_a == 0 ? input_mean_b : input_mean_a);
        }
        const double dot = kernels_.pair(bytes_a, bytes_b, centroids_.data(), dim_);
        // Add the larger projection to the larger-magnitude negative term first to avoid
        // rounding away the third term before cancellation.
        const auto [smaller, larger] = std::minmax(input_mean_a, input_mean_b);
        const double mean_terms = smaller >= -bias_mean_norm_squared_
                                      ? (larger - bias_mean_norm_squared_) + smaller
                                      : (input_mean_a + input_mean_b) - bias_mean_norm_squared_;
        return distanceFromInnerProduct(scale_a * scale_b * dot + mean_terms);
    }
};

} // namespace vecsim::quantization
