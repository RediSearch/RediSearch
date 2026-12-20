/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Windowing over the ranges a numeric range tree returns.

use inverted_index::NumericFilter;

/// A slice of the ranges a tree returns, measured in documents.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RangeWindow {
    /// Documents to skip before the first returned range.
    pub offset: usize,
    /// Documents to cover before stopping. `0` means no bound.
    pub limit: usize,
}

impl RangeWindow {
    /// Every range: skip nothing, stop at nothing.
    pub const UNBOUNDED: Self = Self {
        offset: 0,
        limit: 0,
    };

    /// Take the window from a filter's deprecated `offset`/`limit` fields.
    ///
    /// Goes away with those fields; new callers build their own window.
    #[expect(deprecated, reason = "reads the fields it replaces")]
    pub const fn from_filter(filter: &NumericFilter) -> Self {
        Self {
            offset: filter.offset,
            limit: filter.limit,
        }
    }

    /// Whether this window leaves out any range.
    pub const fn is_bounded(&self) -> bool {
        self.offset > 0 || self.limit > 0
    }
}

/// How much of a range a filter admits, as [`WindowCursor::admit`] counts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeCoverage {
    /// Every value of the range is inside the filter.
    Whole,
    /// Only some values are.
    Partial {
        /// The range's documents estimated to be inside the filter, or `None`
        /// when the provider has no basis for an estimate.
        matching_docs: Option<usize>,
    },
}

/// Position of a traversal within its [`RangeWindow`].
///
/// Counts the documents passed so far and decides from that which ranges to
/// keep. An unbounded window keeps every range and counts nothing. Every
/// source of windowed ranges goes through it, so all of them agree on which
/// ranges a window covers.
#[derive(Debug, Clone, Copy)]
pub struct WindowCursor {
    window: RangeWindow,
    /// Documents passed so far.
    total: usize,
}

impl WindowCursor {
    /// A cursor at the start of `window`.
    pub const fn new(window: RangeWindow) -> Self {
        Self { window, total: 0 }
    }

    /// Whether the end of the window is reached and the traversal can stop.
    pub const fn is_covered(&self) -> bool {
        self.window.limit > 0 && self.total >= self.window.offset.saturating_add(self.window.limit)
    }

    /// Count a range of `num_docs` documents, in sort order, returning whether
    /// it sits past `offset` and must be kept.
    pub const fn admit(&mut self, num_docs: usize, coverage: RangeCoverage) -> bool {
        if !self.window.is_bounded() {
            return true;
        }
        // Counting all of a partially covered range's documents could cover
        // `limit` on the very first range, ending the traversal before a single
        // match is collected. Without an estimate, `1` — the smallest count that
        // still admits the range — errs the other way, returning too many ranges
        // rather than too few. Later ranges count whole, matching how the source
        // advances `offset`.
        let at_window_start = self.total == 0 && self.window.offset == 0;
        let counted = match coverage {
            RangeCoverage::Partial { matching_docs } if at_window_start => match matching_docs {
                Some(estimate) if estimate > 1 => estimate,
                _ => 1,
            },
            _ => num_docs,
        };
        self.total += counted;
        self.total > self.window.offset
    }
}
