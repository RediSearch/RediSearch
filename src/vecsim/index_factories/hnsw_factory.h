/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include <bit>     // std::bit_width
#include <cstdint> // uint16_t
#include <cstdlib> // size_t
#include <limits>  // std::numeric_limits
#include <memory>  // std::shared_ptr

#include "vecsim/vec_sim.h"              //typedef VecSimIndex
#include "vecsim/vec_sim_common.h"       // HNSWParams
#include "vecsim/memory/vecsim_malloc.h" // VecSimAllocator
#include "vecsim/vec_sim_index.h"

namespace HNSWFactory {

// Per-vector metadata of the Enterprise disk HNSW index (label, flags, level), mirrored from its
// ElementMetadataStore. Keep in sync with Enterprise `element_metadata.h`.
constexpr unsigned kDiskDeleteMarkFlag = 0x01;
constexpr unsigned kDiskInProcessFlag = 0x02;
constexpr size_t kDiskElementFlagBits =
    static_cast<size_t>(std::bit_width(kDiskDeleteMarkFlag | kDiskInProcessFlag));
using DiskElementLevel = uint16_t;
constexpr size_t kDiskElementMetadataBits = std::numeric_limits<labelType>::digits +
                                            kDiskElementFlagBits +
                                            std::numeric_limits<DiskElementLevel>::digits;

/** @param is_normalized is used to determine the index's computer type. If the index metric is
 * Cosine, and is_normalized == true, we will create the computer as if the metric is IP, assuming
 * the blobs sent to the index are already normalized. For example, in case it's a tiered index,
 * where the blobs are normalized by the frontend index.
 */
VecSimIndex *NewIndex(const VecSimParams *params, bool is_normalized = false);
VecSimIndex *NewIndex(const HNSWParams *params, bool is_normalized = false);
size_t EstimateInitialSize(const HNSWParams *params, bool is_normalized = false);
size_t EstimateInitialSize(const HNSWParams *params, bool is_normalized, bool with_mean);
size_t EstimateElementSize(const HNSWParams *params);
size_t EstimateElementSize(const HNSWParams *params, bool with_mean);

/** Estimates the RAM bytes per vector of the Enterprise disk HNSW backend: the compressed vector,
 * the per-id metadata, the node lock and the label map entry. The label map is an estimate that
 * follows the libstdc++ node layout, one vector per label for multi-value indexes, and ignores
 * bucket count and allocator slack. @param with_mean is true for a trained SQ8 index: training adds
 * one x_mean_ip float of metadata per vector (IP and Cosine only, L2 adds none); the mean vector
 * itself is stored once per index and is not counted.
 */
size_t EstimateDiskBackendElementSize(const HNSWParams *params, bool with_mean);

#ifdef BUILD_TESTS
/** Load a serialized HNSW index.
 *
 * For SQ8 indexes with Cosine metric, pass is_normalized=true when the stored vectors were
 * pre-normalized before insertion. This loads the SQ8 backend using inner product, which is
 * equivalent to cosine for those vectors. Queries supplied to the loaded index must also be
 * normalized. The default false value intentionally rejects standalone SQ8 Cosine indexes.
 */
VecSimIndex *NewIndex(const std::string &location, bool is_normalized = false);

#endif

}; // namespace HNSWFactory
