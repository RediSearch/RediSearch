/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Garbage collection of the postings of documents that no longer exist.
//!
//! Retiring a document only marks it gone in the document table; its pairs stay in the index and
//! readers return them, to be dropped by the result processor. Collection then has three steps,
//! split so that the costly middle one needs no lock and so that a forked child can run the first
//! two:
//!
//! 1. [`TupleIndex::snapshot_after`] finds, under a read lock, the posting lists that may hold a
//!    gone document, and takes a cheap private view of each: the few dead entries of an inline
//!    run, or a shared handle on each of a run's leaves that may.
//! 2. [`Snapshot::scan`] reads the view without any lock and produces a [`RunDelta`]: the dead
//!    entries of each leaf, and the leaf's [generation](crate::run::Leaf::generation).
//! 3. [`TupleIndex::apply`] removes them under the write lock. A leaf whose generation changed
//!    since the scan is skipped and left for the next cycle.
//!
//! A document's pairs are all written before it can be retired and its ID is never reused, so a
//! dead entry stays dead, and removing it is safe in whatever shape its run has taken since.
//! Readers keep the leaves they hold, since applying a delta copies a leaf that is shared.

use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::run::{Entry, Leaf, Run};
use crate::{PrefixState, Tails, TupleIndex};

/// Tells a scan which documents are gone.
pub trait Liveness {
    /// Whether document `id` still exists.
    fn exists(&self, id: u64) -> bool;

    /// Whether any document in `first..=last` may be gone. `false` lets a scan skip the range
    /// without decoding it, so it must be exact; `true` is always safe.
    fn any_gone(&self, _first: u64, _last: u64) -> bool {
        true
    }
}

impl<F: Fn(u64) -> bool> Liveness for F {
    fn exists(&self, id: u64) -> bool {
        self(id)
    }
}

/// The dead entries of one leaf of a run, and which leaf that is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeafDead {
    /// The leaf's position in its run when it was scanned.
    pub index: u32,
    /// The leaf's generation when it was scanned; the leaf at `index` is the one scanned only
    /// while it matches.
    pub generation: u32,
    pub entries: Vec<Entry>,
}

/// The dead entries of one posting list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Dead {
    /// A run small enough to be inline, which is rewritten whole.
    Inline(Vec<Entry>),
    /// The leaves of a larger run that held dead entries, in run order.
    Leaves(Vec<LeafDead>),
}

/// What one scan found in one posting list: everything the parent needs to remove it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunDelta {
    /// The routing prefix the list sits under.
    #[serde(with = "serde_bytes")]
    pub prefix: Vec<u8>,
    /// The encoded final tag of a TAG final component, empty for a NUMERIC one.
    #[serde(with = "serde_bytes")]
    pub tag: Vec<u8>,
    pub dead: Dead,
}

impl RunDelta {
    /// The number of dead entries.
    pub fn num_dead(&self) -> usize {
        match &self.dead {
            Dead::Inline(entries) => entries.len(),
            Dead::Leaves(leaves) => leaves.iter().map(|leaf| leaf.entries.len()).sum(),
        }
    }

    /// The smallest and the largest document with a dead entry.
    pub fn doc_span(&self) -> Option<(u64, u64)> {
        let docs: Box<dyn Iterator<Item = u64> + '_> = match &self.dead {
            Dead::Inline(entries) => Box::new(entries.iter().map(|e| e.0)),
            Dead::Leaves(leaves) => {
                Box::new(leaves.iter().flat_map(|l| l.entries.iter().map(|e| e.0)))
            }
        };
        docs.fold(None, |span, doc| match span {
            None => Some((doc, doc)),
            Some((lo, hi)) => Some((lo.min(doc), hi.max(doc))),
        })
    }
}

/// What applying garbage collection removed, and what it left.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Collected {
    /// Pairs removed.
    pub pairs: usize,
    /// The encoded key bytes of the pairs removed, as [`TupleIndex::insert`] reported them.
    pub bytes: usize,
    /// Leaves, or inline runs, skipped because they no longer matched the scan.
    pub stale: usize,
}

impl Collected {
    /// Add `other` to this total.
    pub const fn add(&mut self, other: Self) {
        self.pairs += other.pairs;
        self.bytes += other.bytes;
        self.stale += other.stale;
    }
}

/// A posting list that may hold dead entries, as one scan reads it.
pub struct Snapshot {
    prefix: Arc<[u8]>,
    /// The encoded final tag, for a TAG final component.
    tag: Option<Box<[u8]>>,
    body: Body,
}

enum Body {
    /// The dead entries of an inline run, already found: the run is only a few bytes.
    Inline(Vec<Entry>),
    /// The leaves of a run whose documents may include gone ones, by position.
    Leaves(Vec<(u32, Arc<Leaf>)>),
}

impl Snapshot {
    /// Find the dead entries, without touching the index. `None` when there are none.
    pub fn scan(self, live: &impl Liveness) -> Option<RunDelta> {
        let values = self.tag.is_none();
        let dead = match self.body {
            Body::Inline(entries) => Dead::Inline(entries),
            Body::Leaves(leaves) => {
                let found: Vec<LeafDead> = leaves
                    .into_iter()
                    .filter_map(|(index, leaf)| {
                        let entries = leaf.dead_entries(live, values);
                        (!entries.is_empty()).then_some(LeafDead {
                            index,
                            generation: leaf.generation,
                            entries,
                        })
                    })
                    .collect();
                if found.is_empty() {
                    return None;
                }
                Dead::Leaves(found)
            }
        };
        Some(RunDelta {
            prefix: self.prefix.to_vec(),
            tag: self.tag.map(Vec::from).unwrap_or_default(),
            dead,
        })
    }
}

/// Where [`TupleIndex::snapshot_after`] resumes: after the last prefix it visited.
#[derive(Clone, Debug, Default)]
pub struct GcCursor(Option<Arc<[u8]>>);

impl TupleIndex {
    /// Take a [`Snapshot`] of every posting list under the prefixes after `cursor`, in key order,
    /// that may hold a document `live` reports gone, until `should_stop` returns `true` after a
    /// prefix, or none is left. Moves `cursor` past every prefix visited, and returns whether any
    /// prefix is left.
    pub fn snapshot_after(
        &self,
        cursor: &mut GcCursor,
        live: &impl Liveness,
        mut should_stop: impl FnMut() -> bool,
        found: &mut Vec<Snapshot>,
    ) -> bool {
        let lower = cursor.0.as_deref().map_or(Unbounded, Excluded);
        let mut prefixes = self
            .prefixes
            .range::<[u8], _>((lower, Unbounded))
            .peekable();
        let mut scratch = Vec::new();
        while let Some((head, state)) = prefixes.next() {
            snapshot_prefix(head, state, live, &mut scratch, found);
            cursor.0 = Some(head.clone());
            if should_stop() {
                return prefixes.peek().is_some();
            }
        }
        false
    }

    /// Remove what `delta` found dead, unless its leaves changed since the scan. A list or a
    /// prefix left empty is dropped, and a run left with small leaves is merged or made inline.
    pub fn apply(&mut self, delta: &RunDelta) -> Collected {
        let Some(state) = self.prefixes.get_mut(delta.prefix.as_slice()) else {
            return Collected::default();
        };
        let (removed, key_bytes, now_empty) = match &mut state.tails {
            Tails::Numeric(run) => {
                let removed = run.remove_dead(&delta.dead, true);
                (removed, delta.prefix.len() + 8, run.is_empty())
            }
            Tails::Tags(map) => {
                let Some(run) = map.get_mut(delta.tag.as_slice()) else {
                    return Collected::default();
                };
                let removed = run.remove_dead(&delta.dead, false);
                if run.is_empty() {
                    map.remove(delta.tag.as_slice());
                }
                (
                    removed,
                    delta.prefix.len() + delta.tag.len(),
                    map.is_empty(),
                )
            }
        };
        if now_empty {
            self.prefixes.remove(delta.prefix.as_slice());
        }
        self.pairs -= removed.entries;
        Collected {
            pairs: removed.entries,
            bytes: removed.entries * key_bytes,
            stale: removed.stale,
        }
    }

    /// Scan the whole index and apply what is found, in one call. `collected` sees each delta and
    /// what applying it removed.
    pub fn collect_garbage_with(
        &mut self,
        live: &impl Liveness,
        mut collected: impl FnMut(&RunDelta, Collected),
    ) -> Collected {
        let mut snapshots = Vec::new();
        self.snapshot_after(&mut GcCursor::default(), live, || false, &mut snapshots);
        let mut total = Collected::default();
        for snapshot in snapshots {
            if let Some(delta) = snapshot.scan(live) {
                let applied = self.apply(&delta);
                collected(&delta, applied);
                total.add(applied);
            }
        }
        total
    }

    /// [`collect_garbage_with`](Self::collect_garbage_with) without a per-delta report.
    pub fn collect_garbage(&mut self, live: &impl Liveness) -> Collected {
        self.collect_garbage_with(live, |_, _| {})
    }
}

/// Snapshot the posting lists of one prefix that hold, or may hold, dead entries.
fn snapshot_prefix(
    head: &Arc<[u8]>,
    state: &PrefixState,
    live: &impl Liveness,
    scratch: &mut Vec<Entry>,
    found: &mut Vec<Snapshot>,
) {
    let mut visit = |tag: Option<&[u8]>, run: &Run| {
        let values = tag.is_none();
        let body = match run {
            Run::Inline(bytes) => {
                scratch.clear();
                Run::decode_inline(bytes, values, scratch);
                let mut dead: Vec<Entry> = scratch
                    .iter()
                    .copied()
                    .filter(|e| !live.exists(e.0))
                    .collect();
                if dead.is_empty() {
                    return;
                }
                dead.sort_unstable();
                Body::Inline(dead)
            }
            Run::Leaves(leaves) => {
                let suspect: Vec<(u32, Arc<Leaf>)> = leaves
                    .iter()
                    .enumerate()
                    .filter(|(_, leaf)| {
                        leaf.doc_span()
                            .is_some_and(|(first, last)| live.any_gone(first, last))
                    })
                    .map(|(i, leaf)| (i as u32, leaf.clone()))
                    .collect();
                if suspect.is_empty() {
                    return;
                }
                Body::Leaves(suspect)
            }
        };
        found.push(Snapshot {
            prefix: head.clone(),
            tag: tag.map(Box::from),
            body,
        });
    };
    match &state.tails {
        Tails::Numeric(run) => visit(None, run),
        Tails::Tags(map) => {
            for (tag, run) in map.iter() {
                visit(Some(tag), run);
            }
        }
    }
}
