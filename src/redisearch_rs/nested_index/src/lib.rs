/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! An ordered tuple index for the observations of one NESTED field. The routing tags form the
//! indexed key; a query reads the matching postings lazily, in document-ID order, through a
//! [`Stream`].

mod error;
mod index;
pub mod query;
mod terminal;

mod constraint;
mod schema;
pub use constraint::{Constraint, TagSet};
pub use error::IndexError;
pub use index::{Element, IndexDelta, NestedIndex};
pub use schema::{CollectError, MAX_LEVELS, SchemaError, TagLevel};
// What a garbage collection cycle exchanges with the index, and what a query reads.
pub use ordered_tuple_index::{
    Collected, Dead, GcCursor, LeafDead, Liveness, RunDelta, Snapshot, Stream, StreamBuilder,
};
pub use tag_index::Tag;
pub use terminal::{FloatCompression, TerminalKind, TerminalValue};
