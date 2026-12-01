/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! GC of the tree of every NESTED field in a spec.
//!
//! A NESTED field's tree is a [`TupleRangeTree`](numeric_range_tree::TupleRangeTree), collected
//! node by node exactly as a NUMERIC field's tree is by [`super::numeric`]: the same scan, the
//! same apply, the same compaction of empty leaves. Only the access differs: the tree is inside
//! the field's [`NestedIndex`], which also takes the removed records off the paths that held
//! them. The numeric scanner and its wire stream are left as they are.

use std::collections::HashSet;
use std::io::{self, Read, Write};
use std::ops::RangeInclusive;

use field_spec::{FieldSpec, FieldSpecType};
use index_spec::{IndexSpecReadGuard, IndexSpecWriteGuard};
use inverted_index::{DocId, DocLiveness};
use nested_index::{NestedIndex, NestedNodeDelta, NestedNodeSnapshot};
use numeric_range_tree::NodeIndex;
use rqe_core::FieldIndex;
use serde::{Deserialize, Serialize};

use crate::fork::wire::{deserialize, serialize};
use crate::spec_access::SpecWriteAccess;
use crate::{ForkPipe, GcApplyStats, GcError, HandleOutcome};

/// The NESTED field a stream of [`NestedNodeDelta`]s is for.
#[derive(Debug, Serialize, Deserialize)]
pub struct NestedField {
    /// The field's position in the spec.
    pub field_index: FieldIndex,
    /// The unique ID of the field's tree, so a delta never lands on a rebuilt one.
    pub unique_id: u32,
}

fn nested(fs: &FieldSpec) -> Option<&NestedIndex> {
    // SAFETY: a NESTED field's index pointer is the `NestedIndex` its definition built,
    // owned by the field, so it lives as long as the borrow of the field.
    fs.nested_index()
        .map(|p| unsafe { p.cast::<NestedIndex>().as_ref() })
}

fn nested_mut(fs: &mut FieldSpec) -> Option<&mut NestedIndex> {
    // SAFETY: as for `nested`, with exclusive access to the field.
    fs.nested_index_mut()
        .map(|p| unsafe { p.cast::<NestedIndex>().as_mut() })
}

/// Identifies a NESTED field's tree across lock releases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NestedTreeId {
    /// The field's position in the spec.
    pub field_index: usize,
    /// The unique ID of the field's tree.
    pub unique_id: u32,
}

impl NestedTreeId {
    fn check(&self, index: &NestedIndex) -> Result<(), GcError> {
        if u32::from(index.tree().unique_id()) != self.unique_id {
            return Err(GcError::TargetGone(
                "the field's NESTED tree is not the one that was scanned",
            ));
        }
        Ok(())
    }

    /// The field's index, if it is still the one that was scanned.
    pub fn index<'s>(&self, spec: &'s IndexSpecReadGuard) -> Option<&'s NestedIndex> {
        let index = nested(spec.field_specs().get(self.field_index)?)?;
        self.check(index).ok().map(|()| index)
    }

    pub(crate) fn index_mut<'g>(
        &self,
        guard: &'g mut IndexSpecWriteGuard<'_>,
    ) -> Result<&'g mut NestedIndex, GcError> {
        let index = guard
            .field_specs_mut()
            .get_mut(self.field_index)
            .and_then(nested_mut)
            .ok_or(GcError::TargetGone(
                "the NESTED index was dropped while its deltas were being applied",
            ))?;
        self.check(index)?;
        Ok(index)
    }
}

/// The NESTED fields of `spec` that have an index.
fn nested_fields<'s>(
    spec: &'s IndexSpecReadGuard,
) -> impl Iterator<Item = (usize, &'s NestedIndex)> + 's {
    spec.field_specs()
        .iter()
        .enumerate()
        .filter(|(_, fs)| fs.types().contains(FieldSpecType::Nested))
        .filter_map(|(i, fs)| nested(fs).map(|index| (i, index)))
}

/// A NESTED tree's nodes, listed at the start of an in-process cycle.
#[derive(Debug, Clone)]
pub struct NestedTreeKey {
    /// The tree.
    pub id: NestedTreeId,
    /// The tree's revision when its nodes were listed.
    pub revision_id: u32,
    /// The nodes, children before parents.
    pub nodes: Vec<NodeIndex>,
}

/// List the nodes of every NESTED tree in `spec`.
pub fn nested_tree_keys(spec: &IndexSpecReadGuard) -> Vec<NestedTreeKey> {
    nested_fields(spec)
        .map(|(field_index, index)| NestedTreeKey {
            id: NestedTreeId {
                field_index,
                unique_id: u32::from(index.tree().unique_id()),
            },
            revision_id: index.tree().revision_id(),
            nodes: index
                .tree()
                .indexed_post_order_iter()
                .map(|(node_idx, _)| node_idx)
                .collect(),
        })
        .collect()
}

/// The document IDs of the nodes a tree gained since `key` listed it: a leaf split since
/// copied its records, dead ones included, into nodes this cycle never scanned.
pub fn ranges_of_nested_nodes_added_since(
    spec: &IndexSpecReadGuard,
    key: &NestedTreeKey,
) -> Vec<RangeInclusive<DocId>> {
    let Some(index) = key.id.index(spec) else {
        return Vec::new();
    };
    let tree = index.tree();
    if tree.revision_id() == key.revision_id {
        return Vec::new();
    }
    let listed: HashSet<NodeIndex> = key.nodes.iter().copied().collect();
    tree.indexed_post_order_iter()
        .filter(|(node_idx, _)| !listed.contains(node_idx))
        .filter_map(|(_, node)| numeric_range_tree::KeyIndex::doc_id_range(node.range()?.entries()))
        .collect()
}

/// Copy one node for an in-process scan.
pub fn snapshot_nested_node(
    spec: &IndexSpecReadGuard,
    id: &NestedTreeId,
    node_idx: NodeIndex,
    live: &impl DocLiveness,
) -> Option<NestedNodeSnapshot> {
    id.index(spec)?.snapshot_node(node_idx, live)
}

/// Apply one node's delta, in either policy.
pub(crate) fn apply_nested_node(
    index: &mut NestedIndex,
    delta: NestedNodeDelta,
    live: Option<&dyn DocLiveness>,
) -> Option<GcApplyStats> {
    let info = index.apply_node(delta, live)?.index_gc_info;
    Some(GcApplyStats {
        records_removed: info.entries_removed,
        bytes_collected: info.bytes_freed,
        bytes_allocated: info.bytes_allocated,
        block_count_delta: info.block_count_delta,
        blocks_denied: info.ignored_last_block as u64,
        ..GcApplyStats::default()
    })
}

/// Trim a NESTED tree's empty leaves, as for a NUMERIC field.
pub(crate) fn compact_nested(
    guard: &mut IndexSpecWriteGuard<'_>,
    id: NestedTreeId,
) -> Result<GcApplyStats, GcError> {
    let result = id.index_mut(guard)?.compact_if_sparse();
    Ok(GcApplyStats {
        bytes_collected: result.inverted_index_size_delta.min(0).unsigned_abs() as usize,
        block_count_delta: result.block_count_delta.into(),
        ..GcApplyStats::default()
    })
}

/// Fork child: write every NESTED field's node deltas to `writer`.
pub fn collect_nested(
    writer: &mut impl Write,
    spec: &IndexSpecReadGuard,
    live: impl DocLiveness + Copy,
) -> io::Result<()> {
    for (field_index, index) in nested_fields(spec) {
        let field_index = FieldIndex::try_from(field_index)
            .expect("a spec has fewer fields than a field index can count");
        serialize(
            writer,
            Some(NestedField {
                field_index,
                unique_id: u32::from(index.tree().unique_id()),
            }),
        )?;
        for (node_idx, _) in index.tree().indexed_post_order_iter() {
            if let Some(delta) = index.scan_node(node_idx, live) {
                serialize(writer, Some(delta))?;
            }
        }
        serialize(writer, None::<NestedNodeDelta>)?;
    }
    serialize(writer, None::<NestedField>)
}

/// Fork parent: apply one field's stream from `reader`, then trim its empty leaves when
/// `clean_empty_nodes`.
pub fn handle_nested_with(
    reader: &mut impl Read,
    spec: &mut impl SpecWriteAccess,
    stats: &mut GcApplyStats,
    clean_empty_nodes: bool,
) -> Result<HandleOutcome, GcError> {
    let Some(NestedField {
        field_index,
        unique_id,
    }) = deserialize::<Option<NestedField>>(reader, "decoding NESTED field")?
    else {
        return Ok(HandleOutcome::Done);
    };
    let id = NestedTreeId {
        field_index: usize::from(field_index),
        unique_id,
    };
    let mut resolved = false;
    while let Some(delta) =
        deserialize::<Option<NestedNodeDelta>>(&mut *reader, "decoding NESTED node")?
    {
        let node_stats =
            spec.with_write(|guard| Ok(apply_nested_node(id.index_mut(guard)?, delta, None)))?;
        resolved = true;
        match node_stats {
            Some(node_stats) => stats.record(node_stats),
            None => stats.numeric_nodes_missed += 1,
        }
    }
    if clean_empty_nodes && resolved {
        spec.with_write(|guard| {
            stats.record(compact_nested(guard, id)?);
            Ok(())
        })?;
    }
    Ok(HandleOutcome::Collected)
}

/// Fork parent: [`handle_nested_with`] on the pipe, folding the stats into the spec.
pub fn handle_nested(fgc: &mut ForkPipe) -> Result<HandleOutcome, GcError> {
    let mut spec = fgc.index_spec();
    let mut stats = GcApplyStats::default();
    let clean = fgc.clean_numeric_empty_nodes();
    let result = handle_nested_with(&mut fgc.reader(), &mut spec, &mut stats, clean);
    if stats != GcApplyStats::default() {
        spec.with_write(|guard| {
            stats.apply(fgc, guard);
            Ok(())
        })?;
    }
    result
}
