/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "vecsim/query_result_definitions.h"
#include "vecsim/vec_sim.h"
#include "vecsim/batch_iterator.h"
#include "vecsim/vec_sim_interface.h"
#include <assert.h>
#include <cmath>

struct VecSimQueryReply_Iterator {
    using iterator = decltype(VecSimQueryReply::results)::iterator;
    const iterator begin, end;
    iterator current;

    explicit VecSimQueryReply_Iterator(VecSimQueryReply *reply)
        : begin(reply->results.begin()), end(reply->results.end()), current(begin) {}
};

extern "C" size_t VecSimQueryReply_Len(VecSimQueryReply *qr) { return qr->results.size(); }

extern "C" VecSimQueryReply_Code VecSimQueryReply_GetCode(VecSimQueryReply *qr) { return qr->code; }

extern "C" void VecSimQueryReply_Free(VecSimQueryReply *qr) { delete qr; }

extern "C" VecSimQueryReply_Iterator *VecSimQueryReply_GetIterator(VecSimQueryReply *results) {
    return new VecSimQueryReply_Iterator(results);
}

extern "C" bool VecSimQueryReply_IteratorHasNext(VecSimQueryReply_Iterator *iterator) {
    return iterator->current != iterator->end;
}

extern "C" VecSimQueryResult *VecSimQueryReply_IteratorNext(VecSimQueryReply_Iterator *iterator) {
    if (iterator->current == iterator->end) {
        return nullptr;
    }

    return std::to_address(iterator->current++);
}

extern "C" int64_t VecSimQueryResult_GetId(const VecSimQueryResult *res) {
    if (res == nullptr) {
        return INVALID_ID;
    }
    return (int64_t)res->id;
}

extern "C" double VecSimQueryResult_GetScore(const VecSimQueryResult *res) {
    if (res == nullptr) {
        return INVALID_SCORE; // "NaN"
    }
    return res->score;
}

extern "C" void VecSimQueryReply_IteratorFree(VecSimQueryReply_Iterator *iterator) {
    delete iterator;
}

extern "C" void VecSimQueryReply_IteratorReset(VecSimQueryReply_Iterator *iterator) {
    iterator->current = iterator->begin;
}

/********************** batch iterator API ***************************/
VecSimQueryReply *VecSimBatchIterator_Next(VecSimBatchIterator *iterator, size_t n_results,
                                           VecSimQueryReply_Order order) {
    assert((order == BY_ID || order == BY_SCORE) &&
           "Possible order values are only 'BY_ID' or 'BY_SCORE'");
    return iterator->getNextResults(n_results, order);
}

VecSimQueryReply *VecSimBatchIterator_NextFiltered(VecSimBatchIterator *iterator, size_t n_results,
                                                   VecSimQueryReply_Order order,
                                                   VecSimLabelPredicate matches, void *context) {
    if (!matches) {
        return nullptr;
    }
    assert(order == BY_ID || order == BY_SCORE);
    if (!n_results) {
        return new VecSimQueryReply(iterator->getAllocator());
    }
    return iterator->getNextFiltered(n_results, order, {matches, context});
}

// Iterators without graph traversal keep their original batch boundaries.
VecSimQueryReply *VecSimBatchIterator::getNextFiltered(size_t n_results,
                                                       VecSimQueryReply_Order order,
                                                       VecSimBatchFilter filter) {
    auto *reply = getNextResults(n_results, order);
    if (!reply || reply->code != VecSim_QueryReply_OK) {
        return reply;
    }
    size_t kept = 0;
    for (const auto &candidate : reply->results) {
        // Filtering itself can be the longest part of a large, already sorted batch.
        if (VECSIM_STOP(getStopCtx())) {
            reply->results.clear();
            reply->code = VecSim_QueryReply_Stopped;
            return reply;
        }
        if (!std::isnan(candidate.score) && filter.matches(filter.context, candidate.id)) {
            reply->results[kept++] = candidate;
        }
    }
    if (VECSIM_STOP(getStopCtx())) {
        reply->results.clear();
        reply->code = VecSim_QueryReply_Stopped;
        return reply;
    }
    reply->results.resize(kept);
    return reply;
}

bool VecSimBatchIterator_HasNext(VecSimBatchIterator *iterator) { return !iterator->isDepleted(); }

void VecSimBatchIterator_Free(VecSimBatchIterator *iterator) {
    // Batch iterator might be deleted after the index, so it should keep the allocator before
    // deleting.
    auto allocator = iterator->getAllocator();
    delete iterator;
}

void VecSimBatchIterator_Reset(VecSimBatchIterator *iterator) { iterator->reset(); }
