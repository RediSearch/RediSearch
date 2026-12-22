/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include "vecsim/vec_sim.h"
#include "vecsim/memory/vecsim_base.h"
#include "vecsim/algorithms/brute_force/flat_numeric.h"
#include <optional>

// Owned by a single tiered iterator. Internal heaps need to keep rejected
// candidates for unchanged ef, ordering, duplicate handling and batch boundaries.
// An order-preserving low bit travels with the temporary key only. Wider label
// domains use the ordinary, full-width path. No index label is ever modified.
struct NumericBatchFilter {
    VecSimFlatFilter filter;
    bool valid = true;
    bool overflow = false;
    std::optional<VectorNumericColumns::Reader> reader;

    void bind(const VectorNumericColumns *columns, size_t count) {
        if (valid && columns && columns->covers(filter, count)) {
            reader = columns->reader(filter);
        } else {
            valid = false;
            reader.reset();
        }
    }

    labelType key(labelType label, idType slot) {
        if (label > (SIZE_MAX >> 1)) {
            overflow = true;
            return 0;
        }
        return (label << 1) | (reader && reader->matches(slot));
    }
};

/**
 * An abstract class for performing search in batches. Every index type should implement its own
 * batch iterator class.
 * A batch iterator instance is NOT meant to be shared between threads, but the iterated index can
 * be and in this case the iterator should be able to iterate the index concurrently and safely.
 */
struct VecSimBatchIterator : public VecsimBaseObject {
private:
    void *query_vector;
    size_t returned_results_count;
    void *stopCtx;

public:
    explicit VecSimBatchIterator(void *query_vector, void *tctx,
                                 std::shared_ptr<VecSimAllocator> allocator)
        : VecsimBaseObject(allocator), query_vector(query_vector), returned_results_count(0),
          stopCtx(tctx) {};

    // Only the single-value children of a numeric tiered iterator borrow this.
    NumericBatchFilter *numeric = nullptr;
    virtual bool enableNumeric(const VecSimFlatFilter &, size_t) { return false; }
    virtual size_t numericProbes() const { return 0; }

    virtual inline const void *getQueryBlob() const { return query_vector; }

    inline void *getStopCtx() const { return stopCtx; }

    inline size_t getResultsCount() const { return returned_results_count; }

    inline void updateResultsCount(size_t num) { returned_results_count += num; }

    inline void resetResultsCount() { returned_results_count = 0; }

    // Returns the Top n_res results that *hasn't been returned* in the previous calls.
    // The implementation is specific to the underline index algorithm.
    virtual VecSimQueryReply *getNextResults(size_t n_res, VecSimQueryReply_Order order) = 0;

    // Indicates whether there are additional results from the index to return
    virtual bool isDepleted() = 0;

    // Reset the iterator to the initial state, before any results has been returned.
    virtual void reset() = 0;

    virtual ~VecSimBatchIterator() noexcept { allocator->free_allocation(this->query_vector); };
};
