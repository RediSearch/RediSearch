/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! GC collection and application for the tuple index of every NESTED field in a spec.
//!
//! Retiring a document leaves its pairs in the index, as the regular indexes leave its postings:
//! readers return them and the result processor drops the documents the table no longer holds.
//! This is what returns the memory, the record count and the paths. A scan finds, per posting
//! list, the dead pairs and the generation of the leaves holding them; applying one removes
//! them, unless the leaf changed since, in which case it waits for the next cycle.

use std::io::{self, Write};

use field_spec::{FieldSpec, FieldSpecType};
use index_spec::{IndexSpecReadGuard, IndexSpecWriteGuard};
use inverted_index::DocLiveness;
use nested_index::{GcCursor, Liveness, NestedIndex, RunDelta, Snapshot};
use rqe_core::{DocId, FieldIndex};
use serde::{Deserialize, Serialize};

use crate::fork::wire::{deserialize, serialize};
use crate::{ForkPipe, GcApplyStats, GcError, HandleOutcome};

/// Deltas a forked child sends in one message, so that the parent takes its write lock once
/// for all of them rather than once per posting list.
const DELTAS_PER_MESSAGE: usize = 1024;

/// Dead pairs a forked child sends in one message at most, whatever the number of deltas.
const DEAD_PER_MESSAGE: usize = 64 * 1024;

/// Posting lists the child's scan visits between two of its messages' worth of checks.
const KEYS_PER_SCAN: usize = 1024;

/// A [`DocLiveness`] as the tuple index asks for liveness.
#[derive(Clone, Copy)]
struct Gone<L>(L);

impl<L: DocLiveness> Liveness for Gone<L> {
    fn exists(&self, id: u64) -> bool {
        self.0.exists(id)
    }

    fn any_gone(&self, first: u64, last: u64) -> bool {
        self.0.any_gone(first, last)
    }
}

/// The index of `fs`, or `None` when the field is not a NESTED field.
fn fetch_nested(fs: &FieldSpec) -> Option<&NestedIndex> {
    if !fs.types().contains(FieldSpecType::Nested) {
        return None;
    }
    let raw_fs = std::ptr::from_ref(fs).cast::<ffi::FieldSpec>();
    // SAFETY: `FieldSpec` is a `repr(transparent)` wrapper of `ffi::FieldSpec`.
    let raw_fs = unsafe { &*raw_fs };
    // SAFETY: the field is a NESTED field, so `nestedOpts` is the active union member.
    let index = unsafe { raw_fs.__bindgen_anon_1.nestedOpts.nestedIndex };
    // SAFETY: a non-null index is the `NestedIndex` the FFI allocated for this field, owned by
    // it and kept alive by the caller's spec lock.
    unsafe { index.cast::<NestedIndex>().as_ref() }
}

/// [`fetch_nested()`], exclusively.
fn fetch_nested_mut(fs: &mut FieldSpec) -> Option<&mut NestedIndex> {
    if !fs.types().contains(FieldSpecType::Nested) {
        return None;
    }
    let raw_fs = std::ptr::from_mut(fs).cast::<ffi::FieldSpec>();
    // SAFETY: as in `fetch_nested`.
    let raw_fs = unsafe { &mut *raw_fs };
    // SAFETY: as in `fetch_nested`.
    let index = unsafe { raw_fs.__bindgen_anon_1.nestedOpts.nestedIndex };
    // SAFETY: as in `fetch_nested`; the caller's write lock makes the borrow unique.
    unsafe { index.cast::<NestedIndex>().as_mut() }
}

fn field_index_of(position: usize) -> FieldIndex {
    FieldIndex::try_from(position).expect("a spec has fewer fields than a field index can count")
}

/// The dead pairs of one posting list, and the field it belongs to, as they travel the pipe.
#[derive(Debug, Serialize, Deserialize)]
pub struct NestedEntry {
    /// Position of the field in the spec's fields, which only grow.
    pub field_index: FieldIndex,
    /// What the scan found.
    pub delta: RunDelta,
}

impl NestedEntry {
    /// The documents with a dead pair, as a doc ID range: what a delta left unapplied leaves
    /// uncollected.
    pub fn doc_span(&self) -> Option<std::ops::RangeInclusive<DocId>> {
        self.delta.doc_span().map(|(first, last)| first..=last)
    }
}

/// Entries sent together, for one application under one write lock.
#[derive(Debug, Serialize, Deserialize)]
pub struct NestedBatch {
    /// Position of the field in the spec's fields, which only grow.
    pub field_index: FieldIndex,
    /// One per posting list with dead pairs, in key order.
    pub deltas: Vec<RunDelta>,
}

/// A [`NestedEntry`] whose scan has not run yet: a private view of the posting list, taken under
/// the lock so the scan itself needs none.
pub struct NestedSnapshot {
    /// As [`NestedEntry::field_index`].
    pub field_index: FieldIndex,
    /// The view to scan; see [`NestedIndex::snapshot_after`].
    pub snapshot: Snapshot,
}

impl NestedSnapshot {
    /// Run the GC scan on the view; `None` when it finds nothing to collect.
    pub fn scan(self, live: impl DocLiveness) -> Option<NestedEntry> {
        let delta = self.snapshot.scan(&Gone(live))?;
        Some(NestedEntry {
            field_index: self.field_index,
            delta,
        })
    }
}

/// Collect GC deltas for every NESTED field in the spec and write them to the parent process.
///
/// Write errors are surfaced so the caller can terminate the child process.
pub fn collect_nested(
    writer: &mut impl Write,
    spec: &IndexSpecReadGuard,
    live: impl DocLiveness + Copy,
) -> io::Result<()> {
    let gone = Gone(live);
    let mut snapshots = Vec::new();
    for (position, fs) in spec.field_specs().iter().enumerate() {
        let Some(index) = fetch_nested(fs) else {
            continue;
        };
        let field_index = field_index_of(position);
        let mut cursor = GcCursor::default();
        let mut deltas = Vec::new();
        let mut dead = 0;
        loop {
            snapshots.clear();
            let mut visited = 0;
            let more = index.snapshot_after(
                &mut cursor,
                &gone,
                || {
                    visited += 1;
                    visited >= KEYS_PER_SCAN
                },
                &mut snapshots,
            );
            for snapshot in snapshots.drain(..) {
                if let Some(delta) = snapshot.scan(&gone) {
                    dead += delta.num_dead();
                    deltas.push(delta);
                }
            }
            if deltas.len() >= DELTAS_PER_MESSAGE || dead >= DEAD_PER_MESSAGE || !more {
                if !deltas.is_empty() {
                    serialize(
                        writer,
                        Some(NestedBatch {
                            field_index,
                            deltas: std::mem::take(&mut deltas),
                        }),
                    )?;
                    dead = 0;
                }
                if !more {
                    break;
                }
            }
        }
    }
    serialize(writer, None::<NestedBatch>)
}

/// Where a [`scan_nested_after`] walk resumes: a field, and the last posting list prefix it
/// visited.
#[derive(Debug, Default, Clone)]
pub struct NestedCursor {
    /// Position of the field in the spec's field array, which only grows.
    field_index: FieldIndex,
    /// The walk through that field's prefixes.
    prefixes: GcCursor,
}

/// Snapshot the posting lists of every NESTED field that may hold a gone document, in field then
/// key order, resuming where `cursor` stopped, until `should_stop` returns `true` after a prefix
/// or none is left.
///
/// Appends a [`NestedSnapshot`] of each such list to `found`, and moves `cursor` past every
/// prefix visited. Returns whether `should_stop` ended the walk.
pub fn scan_nested_after(
    spec: &IndexSpecReadGuard,
    cursor: &mut NestedCursor,
    live: impl DocLiveness + Copy,
    mut should_stop: impl FnMut() -> bool,
    found: &mut Vec<NestedSnapshot>,
) -> bool {
    let gone = Gone(live);
    let fields = spec.field_specs().iter().enumerate();
    for (position, fs) in fields.skip(usize::from(cursor.field_index)) {
        let field_index = field_index_of(position);
        if let Some(index) = fetch_nested(fs) {
            let mut snapshots = Vec::new();
            let more = index.snapshot_after(
                &mut cursor.prefixes,
                &gone,
                &mut should_stop,
                &mut snapshots,
            );
            found.extend(snapshots.into_iter().map(|snapshot| NestedSnapshot {
                field_index,
                snapshot,
            }));
            if more {
                return true;
            }
        }
        cursor.field_index = field_index
            .checked_add(1)
            .expect("a spec has fewer fields than a field index can count");
        cursor.prefixes = GcCursor::default();
    }
    false
}

/// Apply one posting list's delta to its field's index.
///
/// The scan counts leaves that changed since as denied, so a cycle that retries them keeps the
/// IDs of their documents.
pub fn apply_nested_entry(
    entry: NestedEntry,
    guard: &mut IndexSpecWriteGuard<'_>,
) -> Result<GcApplyStats, GcError> {
    apply_delta(entry.field_index, &entry.delta, guard)
}

fn apply_delta(
    field_index: FieldIndex,
    delta: &RunDelta,
    guard: &mut IndexSpecWriteGuard<'_>,
) -> Result<GcApplyStats, GcError> {
    let fs = guard
        .field_specs_mut()
        .get_mut(usize::from(field_index))
        .ok_or(GcError::TargetGone(
            "the spec has no field at the scanned position",
        ))?;
    let index = fetch_nested_mut(fs).ok_or(GcError::TargetGone(
        "the field no longer has a nested index",
    ))?;
    let collected = index.apply_gc(delta);
    Ok(GcApplyStats {
        records_removed: collected.pairs,
        bytes_collected: collected.bytes,
        blocks_denied: collected.stale as u64,
        ..GcApplyStats::default()
    })
}

/// Apply every delta of a message, under one write lock.
pub fn apply_nested_batch(
    batch: NestedBatch,
    guard: &mut IndexSpecWriteGuard<'_>,
) -> Result<GcApplyStats, GcError> {
    let mut stats = GcApplyStats::default();
    for delta in &batch.deltas {
        stats.record(apply_delta(batch.field_index, delta, guard)?);
    }
    Ok(stats)
}

/// Parent-side handler for one iteration of the NESTED GC protocol.
///
/// Reads one message from the pipe: a batch is applied and reported as
/// [`HandleOutcome::Collected`]; a terminator ends the iteration with [`HandleOutcome::Done`].
pub fn handle_nested(fgc: &mut ForkPipe) -> Result<HandleOutcome, GcError> {
    crate::fork::wire::handle_one(
        fgc,
        |reader| deserialize(reader, "decoding nested batch"),
        apply_nested_batch,
    )
}
