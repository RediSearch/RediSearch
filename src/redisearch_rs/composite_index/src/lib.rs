/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The index of one COMPOSITE field.
//!
//! A COMPOSITE field indexes the records of a JSON array or object. Each record is one key
//! of a [`TupleRangeTree`](numeric_range_tree::TupleRangeTree): the record's attributes in
//! the order the schema declares them, a TAG attribute as its value's ordinal in that
//! attribute's [`Dictionary`] and a NUMERIC attribute as its number. Keys compare attribute
//! by attribute, so the records that share their leading attributes are one contiguous key
//! range.
//!
//! [`CompositeIndex`] owns the tree and the dictionaries, and writes a document whole or
//! not at all.

mod dictionary;
mod error;
mod gc;
mod index;
mod query;

pub use dictionary::Dictionary;
pub use error::IndexError;
pub use gc::{NodeGc, Prefix, RemovedRecords, prefix_of, scan_node};
pub use index::{CompositeIndex, IndexDelta, Record, Stats, Value};
pub use query::{LeafPlan, NumberRange, PlanError};
// What a schema is made of, and the largest it can be.
pub use inverted_index::codec::tuple::{KeyError, KeyShape, SlotKind};
