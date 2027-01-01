/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The index of one NESTED field: the routing levels of a [`CompoundIndex`] with a
//! [`Terminal`] holding the postings at the end of each path.
//!
//! [`CompoundFieldIndex::index_document`] indexes all the elements of one document at once. It checks
//! every element before writing anything, so a document is indexed whole or not at all.
//!
//! The design is described in `docs/design/compound-index.md`.

mod error;
mod index;
pub mod query;
mod terminal;

// The routing types a caller needs to build paths, levels and queries for a `CompoundFieldIndex`.
pub use compound_index::{
    CollectError, CompoundIndex, Constraint, MAX_LEVELS, SchemaError, TagLevel, TagSet,
};
pub use error::{IndexError, RestoreError};
pub use index::{
    CompoundFieldIndex, Element, IndexDelta, IndexParams, PrunedTerminals, StagedDocument,
};
// The value type of a tag terminal.
pub use tag_index::Tag;
pub use terminal::{
    FloatCompression, PostingsMut, PostingsRef, Storage, Terminal, TerminalId, TerminalKind,
    TerminalValue,
};
