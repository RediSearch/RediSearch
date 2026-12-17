/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "disk_asm_import_window.h"

#include <string.h>

#include "rmalloc.h"
#include "rmutil/rm_assert.h"

#define ASM_IMPORT_WINDOW_NUM_SLOTS 16384
#define WORD_BITS 64
#define NUM_WORDS (ASM_IMPORT_WINDOW_NUM_SLOTS / WORD_BITS)

// Allocated while any slot is in the window, so a shard that never imports pays nothing.
static uint64_t *slotBits = NULL;
uint32_t DiskASM_ImportWindow_numSlots_g = 0;

static bool testBit(unsigned int slot) {
  return slotBits[slot / WORD_BITS] & (1ULL << (slot % WORD_BITS));
}

static void setBit(unsigned int slot, bool in) {
  if (testBit(slot) == in) return;
  RS_LOG_ASSERT(in || DiskASM_ImportWindow_numSlots_g > 0,
                "ASM import window: slot count underflow");
  slotBits[slot / WORD_BITS] ^= 1ULL << (slot % WORD_BITS);
  if (in) {
    DiskASM_ImportWindow_numSlots_g++;
  } else {
    DiskASM_ImportWindow_numSlots_g--;
  }
}

static void update(const RedisModuleSlotRangeArray *slots, bool in) {
  if (!slots) return;
  if (!slotBits) {
    if (!in) return;
    slotBits = rm_calloc(NUM_WORDS, sizeof(*slotBits));
  }
  for (int32_t r = 0; r < slots->num_ranges; r++) {
    const RedisModuleSlotRange *range = &slots->ranges[r];
    RS_LOG_ASSERT(range->start <= range->end && range->end < ASM_IMPORT_WINDOW_NUM_SLOTS,
                  "invalid slot range");
    for (unsigned int slot = range->start; slot <= range->end; slot++) {
      setBit(slot, in);
    }
  }
  if (DiskASM_ImportWindow_numSlots_g == 0) {
    DiskASM_ImportWindow_Reset();
  }
}

void DiskASM_ImportWindow_Open(const RedisModuleSlotRangeArray *slots) {
  update(slots, true);
}

void DiskASM_ImportWindow_Close(const RedisModuleSlotRangeArray *slots) {
  update(slots, false);
}

void DiskASM_ImportWindow_Reset(void) {
  rm_free(slotBits);
  slotBits = NULL;
  DiskASM_ImportWindow_numSlots_g = 0;
}

bool DiskASM_IsSlotBeingImported(unsigned int slot) {
  RS_LOG_ASSERT(slot < ASM_IMPORT_WINDOW_NUM_SLOTS, "invalid slot");
  return slotBits && testBit(slot);
}

bool DiskASM_IsAnyRangeSlotBeingImported(const RedisModuleSlotRangeArray *slots) {
  for (int32_t r = 0; r < slots->num_ranges; r++) {
    for (unsigned int slot = slots->ranges[r].start; slot <= slots->ranges[r].end; slot++) {
      if (testBit(slot)) return true;
    }
  }
  return false;
}

static unsigned int keySlot(const RedisModuleString *key) {
  size_t len;
  const char *name = RedisModule_StringPtrLen(key, &len);
  return RedisModule_ClusterKeySlotC(name, len);
}

bool DiskASM_IsKeySlotBeingImported(const RedisModuleString *key) {
  return DiskASM_IsSlotBeingImported(keySlot(key));
}

//---------------------------------------------------------------------------------------------
// Rebuilding slots

// One entry per rebuild: its slots and the tag of the import they are rebuilt for. A replica runs
// at most a rebuild that outlives its attempt next to the live one, and two rebuilds never share
// a slot (a slot is trimmed away, which ends its rebuild, before it can be imported again), so a
// short list replaces a per-slot table.
typedef struct {
  RedisModuleSlotRangeArray *slots;
  uint64_t tag;
} RebuildEntry;

static RebuildEntry *entries = NULL;
static size_t numEntries = 0;
uint32_t DiskASM_RebuildSlots_numSlots_g = 0;

static uint32_t countSlots(const RedisModuleSlotRangeArray *slots) {
  uint32_t n = 0;
  for (int32_t r = 0; r < slots->num_ranges; r++) {
    const RedisModuleSlotRange *range = &slots->ranges[r];
    RS_LOG_ASSERT(range->start <= range->end && range->end < ASM_IMPORT_WINDOW_NUM_SLOTS,
                  "invalid slot range");
    n += range->end - range->start + 1;
  }
  return n;
}

static bool rangesContain(const RedisModuleSlotRangeArray *slots, unsigned int slot) {
  for (int32_t r = 0; r < slots->num_ranges; r++) {
    if (slots->ranges[r].start <= slot && slot <= slots->ranges[r].end) return true;
  }
  return false;
}

static bool rangesOverlap(const RedisModuleSlotRangeArray *a, const RedisModuleSlotRangeArray *b) {
  for (int32_t i = 0; i < a->num_ranges; i++) {
    for (int32_t j = 0; j < b->num_ranges; j++) {
      if (a->ranges[i].start <= b->ranges[j].end && b->ranges[j].start <= a->ranges[i].end) {
        return true;
      }
    }
  }
  return false;
}

// Removes every entry that shares a slot with `slots`.
static void removeOverlapping(const RedisModuleSlotRangeArray *slots) {
  for (size_t i = numEntries; i > 0; i--) {
    RebuildEntry *e = &entries[i - 1];
    if (!rangesOverlap(e->slots, slots)) continue;
    DiskASM_RebuildSlots_numSlots_g -= countSlots(e->slots);
    rm_free(e->slots);
    entries[i - 1] = entries[--numEntries];
  }
  if (numEntries == 0) {
    DiskASM_RebuildSlots_Reset();
  }
}

void DiskASM_RebuildSlots_Set(const RedisModuleSlotRangeArray *slots, uint64_t tag) {
  RS_LOG_ASSERT(tag != 0, "ASM rebuilding slots: 0 is no tag");
  if (!slots) return;
  removeOverlapping(slots);
  size_t size = sizeof(*slots) + slots->num_ranges * sizeof(slots->ranges[0]);
  RedisModuleSlotRangeArray *copy = rm_malloc(size);
  memcpy(copy, slots, size);
  entries = rm_realloc(entries, (numEntries + 1) * sizeof(*entries));
  entries[numEntries++] = (RebuildEntry){.slots = copy, .tag = tag};
  DiskASM_RebuildSlots_numSlots_g += countSlots(copy);
}

void DiskASM_RebuildSlots_Clear(const RedisModuleSlotRangeArray *slots) {
  if (!slots) return;
  removeOverlapping(slots);
}

void DiskASM_RebuildSlots_Reset(void) {
  for (size_t i = 0; i < numEntries; i++) rm_free(entries[i].slots);
  rm_free(entries);
  entries = NULL;
  numEntries = 0;
  DiskASM_RebuildSlots_numSlots_g = 0;
}

uint64_t DiskASM_RebuildTagOfSlot(unsigned int slot) {
  RS_LOG_ASSERT(slot < ASM_IMPORT_WINDOW_NUM_SLOTS, "invalid slot");
  for (size_t i = 0; i < numEntries; i++) {
    if (rangesContain(entries[i].slots, slot)) return entries[i].tag;
  }
  return 0;
}

uint64_t DiskASM_RebuildTagOfKeySlot(const RedisModuleString *key) {
  return DiskASM_RebuildTagOfSlot(keySlot(key));
}
