/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
#pragma once

// Split out of spec.h so headers spec.h itself includes (e.g. search_disk_types.h)
// can name the type.
typedef enum {
  Index_StoreTermOffsets = 0x01,
  Index_StoreFieldFlags = 0x02,
  Index_HasMultiValue = 0x04,
  Index_HasCustomStopwords = 0x08,
  Index_StoreFreqs = 0x010,
  Index_StoreNumeric = 0x020,
  Index_StoreByteOffsets = 0x40,
  Index_WideSchema = 0x080,
  Index_HasSmap = 0x100,
  Index_Temporary = 0x200,
  Index_DocIdsOnly = 0x00,

  // If any of the fields has phonetics. This is just a cache for quick lookup
  Index_HasPhonetic = 0x400,
  Index_Async = 0x800,
  Index_SkipInitialScan = 0x1000,
  Index_HasFieldAlias = 0x4000,
  Index_HasVecSim = 0x8000,
  Index_HasSuffixTrie = 0x10000,
  // If any of the fields has undefined order. This is just a cache for quick lookup
  Index_HasUndefinedOrder = 0x20000,

  Index_HasGeometry = 0x40000,

  Index_HasNonEmpty = 0x80000,  // Index has at least one field that does not indexes empty values

  Index_HasSparseVec = 0x100000,  // Index has at least one sparse vector field

  // A disk index whose term blocks keep score bounds. Set on every new disk index unless
  // `FT.CREATE ... SCORE_SKIPPING NO`, and fixed for the index's lifetime, so AOF replay and
  // replicas recreate it the same way.
  Index_DiskScoreSkipping = 0x200000,

  // Store authoritative non-key doc-table metadata in Search memory.
  Index_DiskDocTableRamSlim = 0x400000,
  // Store the complete Flex doc table, including keys, in Search memory.
  Index_DiskDocTableRamFull = 0x800000,
} IndexFlags;

#define INDEX_DOC_TABLE_MODE_MASK (Index_DiskDocTableRamSlim | Index_DiskDocTableRamFull)

// The mode occupies one field in the saved flags. DISK has no placement bits.
typedef enum {
  DocTableMode_Disk = 0,
  DocTableMode_RamSlim = Index_DiskDocTableRamSlim,
  DocTableMode_RamFull = Index_DiskDocTableRamFull,
  DocTableMode_Invalid = INDEX_DOC_TABLE_MODE_MASK,
} DocTableMode;

static inline DocTableMode IndexFlags_DocTableMode(IndexFlags flags) {
  return (DocTableMode)(flags & INDEX_DOC_TABLE_MODE_MASK);
}

// Replace the whole field so an explicit DISK also clears any previous mode.
static inline void IndexFlags_SetDocTableMode(IndexFlags *flags, DocTableMode mode) {
  *flags = (IndexFlags)((*flags & ~INDEX_DOC_TABLE_MODE_MASK) | mode);
}
