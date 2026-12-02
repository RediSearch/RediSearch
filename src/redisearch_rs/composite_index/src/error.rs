/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use inverted_index::codec::tuple::KeyError;

/// Why [`CompositeIndex::index_document`](crate::CompositeIndex::index_document) rejected a
/// document. A rejected document leaves the index unchanged.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IndexError {
    /// A record does not hold one value per attribute of the schema.
    #[error("record {record} has {got} values, but the schema has {expected} attributes")]
    WrongArity {
        /// The position of the record in the document.
        record: usize,
        /// The number of attributes of the schema.
        expected: usize,
        /// The number of values the record holds.
        got: usize,
    },
    /// A record holds a tag for a NUMERIC attribute, or a number for a TAG one.
    #[error("record {record} has a value of the wrong type for attribute {attribute}")]
    WrongKind {
        /// The position of the record in the document.
        record: usize,
        /// The position of the attribute in the schema.
        attribute: usize,
    },
    /// A record's NUMERIC value is NaN, which has no place in an order.
    #[error("record {record} has a NaN value for attribute {attribute}")]
    NotANumber {
        /// The position of the record in the document.
        record: usize,
        /// The position of the attribute in the schema.
        attribute: usize,
    },
    /// The document has more new values for a TAG attribute than it has ordinals left.
    #[error("attribute {attribute} has used every ordinal for its values")]
    OrdinalsExhausted {
        /// The position of the attribute in the schema.
        attribute: usize,
    },
    /// A record's values do not make a key.
    #[error("record {record} does not make a key: {source}")]
    InvalidKey {
        /// The position of the record in the document.
        record: usize,
        /// Why not.
        source: KeyError,
    },
}
