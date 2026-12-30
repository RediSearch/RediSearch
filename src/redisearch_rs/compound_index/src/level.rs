/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

/// A routing level of a [`CompoundIndex`](crate::CompoundIndex): its children are keyed by an
/// exact tag value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TagLevel {}

impl TagLevel {
    /// A tag level. It holds any number of distinct values.
    pub const fn new() -> Self {
        Self {}
    }
}
