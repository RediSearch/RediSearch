/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::num::NonZeroUsize;

/// A tag component in an ordered tuple schema.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TagLevel {
    max_cardinality: Option<NonZeroUsize>,
}

impl TagLevel {
    /// A tag level with no limit on the number of distinct values.
    pub const fn new() -> Self {
        Self {
            max_cardinality: None,
        }
    }

    /// A tag level whose every node holds at most `max` distinct values.
    ///
    /// The limit is per node, not per level: two parents may each hold `max` children. That is
    /// what bounds the fan-out of a walk through this level.
    pub const fn with_max_cardinality(max: NonZeroUsize) -> Self {
        Self {
            max_cardinality: Some(max),
        }
    }

    /// The per-node limit set by [`TagLevel::with_max_cardinality`], if any.
    pub const fn max_cardinality(&self) -> Option<NonZeroUsize> {
        self.max_cardinality
    }
}

/// Maximum number of tag components accepted before the terminal by the NESTED parser.
pub const MAX_LEVELS: usize = 3;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchemaError {
    /// No routing level: the index would be a single terminal.
    #[error("a compound index needs at least one routing level")]
    NoLevels,
    /// More routing levels than [`MAX_LEVELS`].
    #[error("a compound index supports at most {max} routing levels, got {got}")]
    TooManyLevels {
        /// The limit, [`MAX_LEVELS`].
        max: usize,
        /// The number of levels given.
        got: usize,
    },
}

/// A scan terminated before materializing all matching document IDs.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CollectError {
    #[error("invalid predicate for this tuple schema")]
    InvalidBranch,
    #[error("the query timed out while scanning the tuple index")]
    TimedOut,
    /// A branch constrains level `level` while leaving the earlier level `free` open. The key
    /// orders the levels, so that would read every record of the field.
    #[error("a condition on level {level} needs one on level {free}, which the index orders first")]
    LaterLevelOnly {
        /// The constrained level.
        level: usize,
        /// The first earlier level without a condition.
        free: usize,
    },
    /// A branch's value lists expand into more key ranges than allowed.
    #[error("the group expands to more than {max} key ranges")]
    TooManyRanges {
        /// The limit.
        max: usize,
    },
}
