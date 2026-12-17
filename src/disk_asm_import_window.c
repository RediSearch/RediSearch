/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#include "disk_asm_import_window.h"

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

RedisModuleSlotRangeArray *DiskASM_ImportWindow_Ranges(void) {
  if (DiskASM_ImportWindow_numSlots_g == 0) return NULL;
  int32_t numRanges = 0;
  for (unsigned int slot = 0; slot < ASM_IMPORT_WINDOW_NUM_SLOTS; slot++) {
    if (testBit(slot) && (slot == 0 || !testBit(slot - 1))) numRanges++;
  }
  RedisModuleSlotRangeArray *ranges =
      rm_malloc(sizeof(*ranges) + numRanges * sizeof(ranges->ranges[0]));
  ranges->num_ranges = 0;
  for (unsigned int slot = 0; slot < ASM_IMPORT_WINDOW_NUM_SLOTS; slot++) {
    if (!testBit(slot)) continue;
    if (slot == 0 || !testBit(slot - 1)) {
      ranges->ranges[ranges->num_ranges++] = (RedisModuleSlotRange){slot, slot};
    } else {
      ranges->ranges[ranges->num_ranges - 1].end = slot;
    }
  }
  return ranges;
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

// Allocated while any slot is rebuilt. 0 is no tag.
static uint64_t *slotTags = NULL;
uint32_t DiskASM_RebuildSlots_numSlots_g = 0;

static void setTag(unsigned int slot, uint64_t tag) {
  if ((slotTags[slot] != 0) != (tag != 0)) {
    RS_LOG_ASSERT(tag != 0 || DiskASM_RebuildSlots_numSlots_g > 0,
                  "ASM rebuilding slots: slot count underflow");
    if (tag != 0) {
      DiskASM_RebuildSlots_numSlots_g++;
    } else {
      DiskASM_RebuildSlots_numSlots_g--;
    }
  }
  slotTags[slot] = tag;
}

static void updateTags(const RedisModuleSlotRangeArray *slots, uint64_t tag) {
  if (!slots) return;
  if (!slotTags) {
    if (tag == 0) return;
    slotTags = rm_calloc(ASM_IMPORT_WINDOW_NUM_SLOTS, sizeof(*slotTags));
  }
  for (int32_t r = 0; r < slots->num_ranges; r++) {
    const RedisModuleSlotRange *range = &slots->ranges[r];
    RS_LOG_ASSERT(range->start <= range->end && range->end < ASM_IMPORT_WINDOW_NUM_SLOTS,
                  "invalid slot range");
    for (unsigned int slot = range->start; slot <= range->end; slot++) {
      setTag(slot, tag);
    }
  }
  if (DiskASM_RebuildSlots_numSlots_g == 0) {
    DiskASM_RebuildSlots_Reset();
  }
}

void DiskASM_RebuildSlots_Set(const RedisModuleSlotRangeArray *slots, uint64_t tag) {
  RS_LOG_ASSERT(tag != 0, "ASM rebuilding slots: 0 is no tag");
  updateTags(slots, tag);
}

void DiskASM_RebuildSlots_Clear(const RedisModuleSlotRangeArray *slots) {
  updateTags(slots, 0);
}

void DiskASM_RebuildSlots_Reset(void) {
  rm_free(slotTags);
  slotTags = NULL;
  DiskASM_RebuildSlots_numSlots_g = 0;
}

uint64_t DiskASM_RebuildTagOfSlot(unsigned int slot) {
  RS_LOG_ASSERT(slot < ASM_IMPORT_WINDOW_NUM_SLOTS, "invalid slot");
  return slotTags ? slotTags[slot] : 0;
}

uint64_t DiskASM_RebuildTagOfKeySlot(const RedisModuleString *key) {
  return DiskASM_RebuildTagOfSlot(keySlot(key));
}
