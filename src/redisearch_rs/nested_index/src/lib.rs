/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The index of one NESTED field: a [`TupleRangeTree`](numeric_range_tree::TupleRangeTree)
//! keyed by `(o1, [o2, [o3,]] number)`, one ordinal per tag level, and the dictionaries
//! interning each level's values to ordinals. A group's conditions resolve to sets of
//! ordinals and key ranges, which a query reads
//! through the same leaf iterators and union as a NUMERIC range.

mod error;
pub mod gc;
mod index;
mod levels;
pub mod query;
mod terminal;

mod constraint;
mod schema;
pub use constraint::{Constraint, TagSet};
pub use error::IndexError;
pub use gc::{NestedNodeDelta, NestedNodeSnapshot};
pub use index::{Element, IndexDelta, LeafPlan, MAX_RANGES_PER_BRANCH, NestedIndex};
pub use schema::{CollectError, MAX_LEVELS, SchemaError, TagLevel};
// The value type of a tag terminal.
pub use tag_index::Tag;
pub use terminal::{FloatCompression, TerminalKind, TerminalValue};
