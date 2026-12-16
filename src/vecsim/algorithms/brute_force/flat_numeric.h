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
#include <memory>

// The owner serializes all mutations with the corresponding vector mutation.
// No slot IDs or block addresses survive a query.
class FlatNumericColumns : public VecsimBaseObject {
    struct Column : DataBlocksContainer {
        size_t field;
        void (*release)(size_t);
        Column(std::shared_ptr<VecSimAllocator> allocator, size_t field, size_t width,
               void (*release)(size_t))
            : DataBlocksContainer(width, sizeof(double), allocator), field(field),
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
    explicit FlatNumericColumns(std::shared_ptr<VecSimAllocator> alloc)
        : VecsimBaseObject(alloc), columns(alloc) {}

    Column *find(size_t field) const {
        for (const auto &col : columns) {
            if (col->field == field) {
                return col.get();
            }
        }
        return nullptr;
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
            columns.emplace_back(new (allocator) Column(allocator, field, width, release));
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
