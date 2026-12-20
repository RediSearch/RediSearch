/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

#include "vecsim/containers/data_blocks_container.h"
#include "vecsim/vec_sim.h"
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <limits>

// The owner serializes all mutations with the corresponding vector mutation.
// No slot IDs or block addresses survive a query.
class VectorNumericColumns : public VecsimBaseObject {
    struct Column : DataBlocksContainer {
        size_t field;
        bool (*reserve)(size_t);
        void (*release)(size_t);
        Column(std::shared_ptr<VecSimAllocator> allocator, size_t field, size_t width,
               bool (*reserve)(size_t), void (*release)(size_t))
            : DataBlocksContainer(width, sizeof(double), allocator), field(field), reserve(reserve),
              release(release) {}
        ~Column() override { release(numBlocks() * blockBytes()); }
        size_t blockBytes() const { return blockSize() * sizeof(double); }
        double read(size_t slot) const {
            double value;
            std::memcpy(&value, DataBlocksContainer::getElement(slot), sizeof(value));
            return value;
        }
    };
    vecsim_stl::vector<std::unique_ptr<Column>> columns;
    bool disabled = false;

    void disable() {
        // A partial column must never restart at an arbitrary suffix.
        disabled = true;
        columns.clear();
    }

public:
    explicit VectorNumericColumns(std::shared_ptr<VecSimAllocator> alloc)
        : VecsimBaseObject(alloc), columns(alloc) {}

    Column *find(size_t field) const {
        for (const auto &col : columns) {
            if (col->field == field) {
                return col.get();
            }
        }
        return nullptr;
    }

    // A freshly enqueued row may already be migrating before the indexer supplies
    // its values. Keep both slot arrays aligned throughout that interval.
    void appendMissing(idType slot) {
        for (const auto &col : columns) {
            if (col->size() != slot ||
                (slot % col->blockSize() == 0 && !col->reserve(col->blockBytes()))) {
                disable();
                return;
            }
            const double missing = std::numeric_limits<double>::quiet_NaN();
            col->addElement(&missing, slot);
        }
    }

    void copyFrom(const VectorNumericColumns &src, idType from, idType to) {
        for (const auto &col : columns) {
            auto *other = src.find(col->field);
            if (!other || from >= other->size() || to >= col->size()) {
                disable();
                return;
            }
            double value = other->read(from);
            col->updateElement(to, &value);
        }
    }

    // Register a field on both tiers, including an empty tier. Never infer
    // coverage for earlier rows when ALTER adds a field to a populated index.
    void registerField(size_t field, size_t width, bool (*reserve)(size_t),
                       void (*release)(size_t)) {
        if (!disabled && width && !find(field)) {
            columns.emplace_back(new (allocator) Column(allocator, field, width, reserve, release));
        }
    }

    bool covers(const VecSimFlatFilter &filter, size_t count) const {
        auto complete = [&](size_t field) {
            auto *col = find(field);
            return col && col->size() == count;
        };
        if (filter.test) {
            return filter.context && filter.fields && filter.fieldCount &&
                   std::all_of(filter.fields, filter.fields + filter.fieldCount, complete);
        }
        return complete(filter.first.field) && (!filter.hasSecond || complete(filter.second.field));
    }

    // Resolve field numbers once, while holding the owning tier's data guard.
    struct Reader {
        const Column *first, *second;
        const VecSimFlatFilter *filter;
        std::optional<vecsim_stl::vector<const void *>> bound;

        static double read(const void *column, size_t slot) {
            return static_cast<const Column *>(column)->read(slot);
        }

        static bool inRange(const VecSimNumericRange &r, double value) {
            const bool lower = r.includeMin ? value >= r.min : value > r.min;
            const bool upper = r.includeMax ? value <= r.max : value < r.max;
            return lower && upper;
        }

        // Read adjacent values from one block at a time for the inline cases.
        // The caller limits the run to the remainder of the current block.
        void matchRun(size_t start, size_t count, bool *hits) const {
            auto load = [](const char *base, size_t j) {
                double value;
                std::memcpy(&value, base + j * sizeof(value), sizeof(value));
                return value;
            };
            const char *a = first->getElement(start);
            const auto boundsA = filter->first;
            if (!second) {
                for (size_t j = 0; j < count; ++j) {
                    hits[j] = inRange(boundsA, load(a, j));
                }
                return;
            }
            const char *b = second->getElement(start);
            const auto boundsB = filter->second;
            auto combine = [&](auto op) {
                for (size_t j = 0; j < count; ++j) {
                    const bool left = inRange(boundsA, load(a, j));
                    const bool right = inRange(boundsB, load(b, j));
                    hits[j] = op(left, right);
                }
            };
            if (filter->isUnion) {
                combine(std::logical_or<bool>{});
            } else {
                combine(std::logical_and<bool>{});
            }
        }

        bool matches(idType slot) const {
            if (bound) {
                return filter->test(filter->context, bound->data(), slot, read);
            }
            const double value = first->read(slot);
            bool hit = inRange(filter->first, value);
            if (second && hit != filter->isUnion) {
                hit = inRange(filter->second, first == second ? value : second->read(slot));
            }
            return hit;
        }
    };

    // The caller checks covers() before binding. The filter and read guard
    // outlive this reader. Repeated fields share one entry in the binding.
    Reader reader(const VecSimFlatFilter &filter) const {
        if (!filter.test) {
            return {find(filter.first.field),
                    filter.hasSecond ? find(filter.second.field) : nullptr, &filter, std::nullopt};
        }
        Reader result{nullptr, nullptr, &filter, std::nullopt};
        auto &bound = result.bound.emplace(allocator);
        bound.reserve(filter.fieldCount);
        for (size_t i = 0; i < filter.fieldCount; ++i) {
            bound.push_back(find(filter.fields[i]));
        }
        return result;
    }

    void write(size_t field, double value, idType slot, size_t count, size_t width,
               bool (*reserve)(size_t), void (*release)(size_t)) {
        if (disabled) {
            return;
        }
        auto *col = find(field);
        if (!col) {
            // A field added to a populated index needs a full rebuild for coverage.
            if (count != 1 || !width) {
                return;
            }
            columns.emplace_back(new (allocator) Column(allocator, field, width, reserve, release));
            col = columns.back().get();
        }
        if (col->size() == count) {
            col->updateElement(slot, &value);
        } else if (col->size() == slot && count == size_t(slot) + 1) {
            if (slot % col->blockSize() == 0 && !reserve(col->blockBytes())) {
                disable();
                return;
            }
            col->addElement(&value, slot);
        } else {
            disable();
        }
    }

    void erase(idType slot, idType last) {
        for (const auto &col : columns) {
            if (col->size() != size_t(last) + 1) {
                disable();
                return;
            }
            if (slot != last) {
                double value = col->read(last);
                col->updateElement(slot, &value);
            }
            col->removeElement(last);
            if (last % col->blockSize() == 0) {
                col->release(col->blockBytes());
            }
        }
    }
};
