/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use tag_index::Tag;

/// Which numeric comparison semantics to use when preparing a value for storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FloatCompression {
    /// Values are stored as given.
    Off,
    /// Match the rounding performed by compressed numeric postings. See
    /// [`numeric_range_tree::NumericRangeTree::new`].
    On,
}

/// The kind of the final component of a [`NestedIndex`](crate::NestedIndex), set by the type of the
/// last attribute in `INDEX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalKind {
    /// The last attribute is NUMERIC.
    Numeric(FloatCompression),
    /// The last attribute is TAG.
    Tag,
}

impl TerminalKind {
    /// Whether `value` has the type a terminal of this kind stores.
    pub const fn accepts(&self, value: &TerminalValue<'_>) -> bool {
        matches!(
            (self, value),
            (Self::Numeric(_), TerminalValue::Numeric(_)) | (Self::Tag, TerminalValue::Tag(_))
        )
    }
}

/// One element's value for the last attribute, the one its terminal stores.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TerminalValue<'a> {
    /// The value for a NUMERIC terminal.
    Numeric(f64),
    /// The value for a TAG terminal, already normalised by the caller.
    Tag(Tag<'a>),
}
