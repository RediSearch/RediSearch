/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

pub mod codec;
pub mod controlled_cursor;
pub mod debug;
pub(crate) mod gc;
mod index;
pub mod reader;
pub mod score_bound;
#[doc(hidden)]
pub mod test_utils;

// Re-export codec traits at crate root.
pub use codec::*;

// Re-export index types.
pub use index::*;

// Re-export GC types.
pub use gc::{DocLiveness, GcApplyInfo, GcScanDelta, GcSnapshotScope, RepairContext};

// Re-export reader types.
pub use reader::{
    FullWindowReader, IndexReader, IndexReaderCore, NumericFilter, NumericReader,
    PointsToOpaqueIndex, RawIndexReaderCore, RefreshOutcome, ReseatIndex, ResumableReader,
    SuspendableReader, TermReader, WINDOW_SIZE, WINDOW_WORDS,
};

// Re-export filter types.
pub use reader::{FilterGeoReader, FilterMaskReader, FilterNumericReader, ReadFilter};

// Re-export core types.
pub use rqe_core::{DocId, FieldMask};

#[cfg(test)]
mod tests;
