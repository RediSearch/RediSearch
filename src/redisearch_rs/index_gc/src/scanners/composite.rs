/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! GC collection for COMPOSITE fields.
//!
//! A COMPOSITE field's tree is the generic range tree, so a node is scanned and its delta
//! applied by the code the NUMERIC scanner uses ([`super::numeric`]). What this scanner adds
//! is the field's lookup, a [`CompositeIndex`] rather than a [`NumericRangeTree`](numeric_range_tree::NumericRangeTree),
//! and the counts of removed records that [`CompositeIndex::apply_node_gc`] keeps beside the tree.
//!
//! The fork child sends the field's trees in a section of their own, after the other
//! scanners, so the NUMERIC section is the same bytes it was.

use std::{
    collections::HashSet,
    io::{self, Read, Write},
    ops::RangeInclusive,
};

use composite_index::{CompositeIndex, NodeGc, scan_node};
use field_spec::FieldSpecType;
use index_spec::{IndexSpecReadGuard, IndexSpecWriteGuard};
use inverted_index::{DocId, DocLiveness};
use numeric_range_tree::{KeyIndex, NodeIndex, TupleIndex};
use rqe_core::FieldIndex;
use serde::{Deserialize, Serialize};

use super::numeric::apply_stats_of;
use crate::fork::wire::{deserialize, serialize};
use crate::spec_access::SpecWriteAccess;
use crate::{ForkPipe, GcApplyStats, GcError, HandleOutcome};

/// A COMPOSITE field scanned by the child process.
#[derive(Debug, Serialize, Deserialize)]
pub struct CompositeField {
    /// Position of the field in the spec's field list.
    pub field_index: FieldIndex,
    /// [`unique_id`](numeric_range_tree::RangeTree::unique_id) of the field's tree at scan time.
    pub unique_id: u32,
}

/// A single node delta in the COMPOSITE GC wire protocol.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct CompositeNodeDelta {
    pub position: u32,
    pub generation: u32,
    pub gc: NodeGc,
}

/// One COMPOSITE field's index, named so it can be found again across spec lock releases.
///
/// As [`NumericTreeId`](super::numeric::NumericTreeId): the field position survives them
/// because a spec's field array is only ever appended to, and every lookup re-checks the
/// tree's unique id regardless.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompositeTreeId {
    /// Position of the field in the spec's field array.
    pub field_index: usize,
    /// Unique id of the tree named.
    pub unique_id: u32,
}

impl CompositeTreeId {
    /// Name the tree of the field at `field_index`, after checking that it is the one the
    /// child scanned.
    fn resolve(
        guard: &mut IndexSpecWriteGuard<'_>,
        field_index: FieldIndex,
        unique_id: u32,
    ) -> Result<Self, GcError> {
        let field_index = usize::from(field_index);
        let index = guard
            .field_specs_mut()
            .get_mut(field_index)
            .ok_or(GcError::TargetGone(
                "no field in the spec is at the scanned field index",
            ))?
            .composite_index()
            .ok_or(GcError::TargetGone("the field has no composite index"))?;
        let id = Self {
            field_index,
            unique_id,
        };
        id.check(index)?;
        Ok(id)
    }

    /// The index under the read lock; `None` when the field no longer holds it.
    pub fn index<'s>(&self, spec: &'s IndexSpecReadGuard) -> Option<&'s CompositeIndex> {
        let index = spec
            .field_specs()
            .get(self.field_index)?
            .composite_index()?;
        self.check(index).ok().map(|()| index)
    }

    /// The index under the write lock, or an apply error when the field no longer holds it.
    pub(crate) fn index_mut<'g>(
        &self,
        guard: &'g mut IndexSpecWriteGuard<'_>,
    ) -> Result<&'g mut CompositeIndex, GcError> {
        let index = guard
            .field_specs_mut()
            .get_mut(self.field_index)
            .and_then(|fs| fs.composite_index_mut())
            .ok_or(GcError::TargetGone(
                "the composite index was dropped while its deltas were being applied",
            ))?;
        self.check(index)?;
        Ok(index)
    }

    fn check(&self, index: &CompositeIndex) -> Result<(), GcError> {
        if u32::from(index.tree().unique_id()) != self.unique_id {
            return Err(GcError::TargetGone(
                "the field's composite tree is not the one the child scanned",
            ));
        }
        Ok(())
    }
}

/// The nodes of one COMPOSITE field's tree, listed so they can be scanned one at a time
/// across spec lock releases.
#[derive(Debug, Clone)]
pub struct CompositeTreeKey {
    /// The tree the nodes belong to.
    pub id: CompositeTreeId,
    /// The tree's [`revision_id`](numeric_range_tree::RangeTree::revision_id) when the nodes
    /// were listed; it moves on every structural change, so an unchanged one means `nodes`
    /// is still every node.
    pub revision_id: u32,
    /// Every node of the tree, children before parents.
    pub nodes: Vec<NodeIndex>,
}

/// The positions and indexes of the spec's initialised COMPOSITE fields.
fn composite_indexes<'s>(
    spec: &'s IndexSpecReadGuard,
) -> impl Iterator<Item = (usize, &'s CompositeIndex)> {
    spec.field_specs()
        .iter()
        .enumerate()
        .filter(|(_, fs)| fs.types().contains(FieldSpecType::Composite))
        .filter_map(|(field_index, fs)| Some((field_index, fs.composite_index()?)))
}

/// List the nodes of every initialised COMPOSITE tree in the spec.
pub fn composite_tree_keys(spec: &IndexSpecReadGuard) -> Vec<CompositeTreeKey> {
    composite_indexes(spec)
        .map(|(field_index, index)| {
            let tree = index.tree();
            CompositeTreeKey {
                id: CompositeTreeId {
                    field_index,
                    unique_id: u32::from(tree.unique_id()),
                },
                revision_id: tree.revision_id(),
                nodes: tree
                    .indexed_post_order_iter()
                    .map(|(node_idx, _)| node_idx)
                    .collect(),
            }
        })
        .collect()
}

/// The doc IDs spanned by the ranges of the nodes `key`'s tree gained since `key` listed its
/// nodes, as [`ranges_of_nodes_added_since`](super::numeric::ranges_of_nodes_added_since) for
/// a NUMERIC tree.
pub fn ranges_of_nodes_added_since(
    spec: &IndexSpecReadGuard,
    key: &CompositeTreeKey,
) -> Vec<RangeInclusive<DocId>> {
    let Some(tree) = key.id.index(spec).map(CompositeIndex::tree) else {
        return Vec::new();
    };
    if tree.revision_id() == key.revision_id {
        return Vec::new();
    }
    let listed: HashSet<NodeIndex> = key.nodes.iter().copied().collect();
    tree.indexed_post_order_iter()
        .filter(|(node_idx, _)| !listed.contains(node_idx))
        .filter_map(|(_, node)| node.range()?.entries().doc_id_range())
        .collect()
}

/// A COMPOSITE node's range index copied under the lock, for a scan without it.
pub struct CompositeNodeSnapshot {
    position: u32,
    generation: u32,
    /// Whether the node was a leaf when copied.
    leaf: bool,
    index: TupleIndex,
}

impl CompositeNodeSnapshot {
    /// The doc IDs the copied range spans.
    pub fn doc_id_range(&self) -> Option<RangeInclusive<DocId>> {
        self.index.doc_id_range()
    }

    /// The doc IDs the copied range's last block spans.
    pub fn last_block_doc_id_range(&self) -> Option<RangeInclusive<DocId>> {
        self.index.last_block_doc_id_range()
    }

    /// Run the GC scan on the copy; `Ok(None)` when no document was deleted from the range,
    /// the error when the copy would not decode.
    pub fn scan(self, live: impl DocLiveness + Copy) -> io::Result<Option<CompositeNodeDelta>> {
        Ok(
            scan_node(&self.index, live, self.leaf)?.map(|gc| CompositeNodeDelta {
                position: self.position,
                generation: self.generation,
                gc,
            }),
        )
    }
}

/// Copy the range index of node `node_idx` of the tree `id` names, every block of it: the
/// scan's cardinality repair has to see every surviving entry.
///
/// Returns `None` when the field's tree was replaced, the node was removed, has no range, or
/// `live` finds no gone document in the range's span.
pub fn snapshot_composite_node(
    spec: &IndexSpecReadGuard,
    id: &CompositeTreeId,
    node_idx: NodeIndex,
    live: &impl DocLiveness,
) -> Option<CompositeNodeSnapshot> {
    let node = id.index(spec)?.tree().try_node(node_idx)?;
    let index = node.range()?.entries().gc_snapshot(live)?;
    Some(CompositeNodeSnapshot {
        position: node_idx.position(),
        generation: node_idx.generation(),
        leaf: node.is_leaf(),
        index,
    })
}

/// Collect GC deltas for every COMPOSITE field in the spec and write them to the parent
/// process.
///
/// For each field whose index has been built, sends a `Some` [`CompositeField`], then one
/// `Some` [`CompositeNodeDelta`] per tree node with GC work, followed by a `None` node
/// terminator. A final `None` field terminates the scanner.
///
/// Write errors are surfaced so the caller can terminate the child process.
pub fn collect_composite(
    writer: &mut impl Write,
    spec: &IndexSpecReadGuard,
    live: impl DocLiveness + Copy,
) -> io::Result<()> {
    for (field_index, index) in composite_indexes(spec) {
        let field_index = FieldIndex::try_from(field_index)
            .expect("a spec has fewer fields than a field index can count");
        serialize(
            writer,
            Some(CompositeField {
                field_index,
                unique_id: u32::from(index.tree().unique_id()),
            }),
        )?;

        for (node_idx, node) in index.tree().indexed_post_order_iter() {
            let Some(range) = node.range() else {
                continue;
            };
            // A range that would not decode is tried again next cycle, as for NUMERIC.
            let Ok(Some(gc)) = scan_node(range.entries(), live, node.is_leaf()) else {
                continue;
            };
            serialize(
                writer,
                Some(CompositeNodeDelta {
                    position: node_idx.position(),
                    generation: node_idx.generation(),
                    gc,
                }),
            )?;
        }

        serialize(writer, None::<CompositeNodeDelta>)?;
    }

    serialize(writer, None::<CompositeField>)
}

/// Apply one node's delta to `index`.
///
/// Return [`GcApplyStats`] on success or `None` when the node is no longer present in the
/// live tree. `live` is as for [`CompositeIndex::apply_node_gc`].
pub(crate) fn apply_composite_node_with(
    index: &mut CompositeIndex,
    node: CompositeNodeDelta,
    live: Option<&dyn DocLiveness>,
) -> Option<GcApplyStats> {
    let result = index.apply_node_gc(
        NodeIndex::from_raw_parts(node.position, node.generation),
        node.gc,
        live,
    )?;
    Some(apply_stats_of(result.index_gc_info))
}

/// Compact the resolved tree if GC left it sparse, under the caller's write lock.
///
/// Returns what the compaction freed.
pub(crate) fn compact_composite(
    guard: &mut IndexSpecWriteGuard<'_>,
    id: CompositeTreeId,
) -> Result<GcApplyStats, GcError> {
    let result = id.index_mut(guard)?.compact_if_sparse();

    Ok(GcApplyStats {
        bytes_collected: result.inverted_index_size_delta.min(0).unsigned_abs() as usize,
        block_count_delta: result.block_count_delta.into(),
        ..GcApplyStats::default()
    })
}

/// Apply every node delta in one field's stream, re-acquiring the spec lock per node.
///
/// Return the resolved tree from the first node, or `None` when the stream held no nodes.
fn apply_node_stream(
    reader: &mut impl Read,
    spec: &mut impl SpecWriteAccess,
    field_index: FieldIndex,
    unique_id: u32,
    stats: &mut GcApplyStats,
) -> Result<Option<CompositeTreeId>, GcError> {
    let mut resolved = None;

    while let Some(node) = deserialize(&mut *reader, "decoding composite node")? {
        let node_stats = spec.with_write(|guard| {
            let id = match resolved {
                Some(id) => id,
                None => {
                    let id = CompositeTreeId::resolve(guard, field_index, unique_id)?;
                    resolved = Some(id);
                    id
                }
            };
            Ok(apply_composite_node_with(id.index_mut(guard)?, node, None))
        })?;

        match node_stats {
            Some(node_stats) => stats.record(node_stats),
            // Counted with the NUMERIC nodes a delta missed: the counter says a node was gone.
            None => stats.numeric_nodes_missed += 1,
        }
    }

    Ok(resolved)
}

/// Receive and apply one field's node deltas, then compact if `clean_empty_nodes`.
///
/// Return [`HandleOutcome::Done`] when the child sent the global terminator instead of a header.
pub fn handle_composite_with(
    reader: &mut impl Read,
    spec: &mut impl SpecWriteAccess,
    stats: &mut GcApplyStats,
    clean_empty_nodes: bool,
) -> Result<HandleOutcome, GcError> {
    let Some(CompositeField {
        field_index,
        unique_id,
    }) = deserialize::<Option<CompositeField>>(reader, "decoding composite field")?
    else {
        return Ok(HandleOutcome::Done);
    };

    let resolved = apply_node_stream(reader, spec, field_index, unique_id, stats)?;

    if clean_empty_nodes && let Some(id) = resolved {
        spec.with_write(|guard| {
            stats.record(compact_composite(guard, id)?);
            Ok(())
        })?;
    }

    Ok(HandleOutcome::Collected)
}

/// Handle one field off `fgc`'s pipe, flushing the tallied [`GcApplyStats`] to the spec and the GC.
///
/// Return [`HandleOutcome::Done`] once the child has sent every field.
pub fn handle_composite(fgc: &mut ForkPipe) -> Result<HandleOutcome, GcError> {
    let mut spec = fgc.index_spec();
    let mut stats = GcApplyStats::default();
    let clean_empty_nodes = fgc.clean_numeric_empty_nodes();

    let result = handle_composite_with(&mut fgc.reader(), &mut spec, &mut stats, clean_empty_nodes);

    // No need to lock the spec and update the stats if there are none.
    if stats != GcApplyStats::default() {
        spec.with_write(|guard| {
            stats.apply(fgc, guard);
            Ok(())
        })?;
    }

    result
}
