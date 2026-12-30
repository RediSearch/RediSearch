/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::collections::BTreeSet;

use compound_index::{CompoundIndex, SchemaError, TagLevel};
use rqe_core::DocId;
use tag_index::DocIdEncoding;

use crate::terminal::PostingsMut;
use crate::{IndexError, RestoreError, Terminal, TerminalId, TerminalKind, TerminalValue};
use crate::{Storage, Tag};
use tag_index::{OnDiskMode, TagIndex};

/// One element of a document, as the index stores it.
#[derive(Debug, Clone, Copy)]
pub struct Element<'a> {
    /// The element's tag values on the routing levels, one per level, already normalised by the
    /// caller (case folding).
    pub path: &'a [&'a [u8]],
    /// The element's value for the last attribute.
    pub value: TerminalValue<'a>,
}

/// Index-wide settings an insert needs, read from the module configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexParams {
    /// The deepest level at which a numeric range tree keeps ranges on its inner nodes, as for a
    /// NUMERIC field (`NUMERIC_TREE_MAX_DEPTH_RANGE`).
    pub max_depth_range: usize,
    /// How a tag terminal encodes the document ids of a posting list it creates, as for a TAG
    /// field (`RAW_DOCID_ENCODING`).
    pub tag_encoding: DocIdEncoding,
}

/// What indexing one document changed, in the units a top-level field reports to the spec's
/// statistics, so the caller folds it in the same way.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexDelta {
    /// Terminals created, one per new path.
    pub new_terminals: usize,
    /// The change in the number of records, as the spec counts them. For a numeric terminal this
    /// is the tree's own [`AddResult::num_records_delta`], as for a NUMERIC field, so one add can
    /// raise or lower it. For a tag terminal a document counts once per distinct (path, value)
    /// pair, as for a TAG field.
    ///
    /// [`AddResult::num_records_delta`]: numeric_range_tree::AddResult::num_records_delta
    pub records: i64,
    /// The change, in bytes, of the postings' memory, including the initial range of each new
    /// numeric terminal.
    pub size_delta: i64,
    /// The change in the number of posting-list blocks.
    pub block_delta: i64,
}

/// The index of one NESTED field. See the [crate documentation](crate).
pub struct CompoundFieldIndex {
    routing: CompoundIndex<Terminal>,
    terminal_kind: TerminalKind,
    storage: Storage,
    num_records: usize,
    /// The id the next terminal created gets. It only goes up, so no id is given out twice,
    /// even after the terminal holding it is dropped.
    next_terminal_id: u64,
    /// The id of the last document indexed, or 0 before the first; no document has id 0.
    last_doc_id: DocId,
    /// The terminals a collector reached and has not finished; see
    /// [`CompoundFieldIndex::finish_collection`].
    collected: BTreeSet<Vec<Vec<u8>>>,
    /// The ids of numeric terminals a disk index reported drained and a collector has not
    /// taken yet; see [`CompoundFieldIndex::mark_numeric_terminal_drained`].
    drained: BTreeSet<TerminalId>,
    /// The ids of numeric terminals a disk GC is dropping from the disk index, between
    /// [`CompoundFieldIndex::begin_numeric_drop`] and [`CompoundFieldIndex::finish_numeric_drop`].
    /// Staging a write to one takes it out, so the RAM terminal stays.
    dropping: BTreeSet<TerminalId>,
}

/// What [`CompoundFieldIndex::finish_collection`] freed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PrunedTerminals {
    /// The terminals dropped.
    pub terminals: usize,
    /// The bytes their emptied postings still held, counted as [`IndexDelta::size_delta`]
    /// counted them when they were written.
    pub bytes: usize,
    /// The blocks their emptied postings still held.
    pub blocks: usize,
}

impl CompoundFieldIndex {
    /// An empty index with the given routing levels and terminal kind, keeping its postings in
    /// RAM.
    pub fn new(levels: Vec<TagLevel>, terminal_kind: TerminalKind) -> Result<Self, SchemaError> {
        Self::with_storage(levels, terminal_kind, Storage::Memory)
    }

    /// An empty index with the given routing levels and terminal kind, keeping its postings in
    /// `storage`. A disk index writes documents through [`CompoundFieldIndex::stage_document`].
    pub fn with_storage(
        levels: Vec<TagLevel>,
        terminal_kind: TerminalKind,
        storage: Storage,
    ) -> Result<Self, SchemaError> {
        Ok(Self {
            routing: CompoundIndex::new(levels)?,
            terminal_kind,
            storage,
            num_records: 0,
            next_terminal_id: 0,
            last_doc_id: 0,
            collected: BTreeSet::new(),
            drained: BTreeSet::new(),
            dropping: BTreeSet::new(),
        })
    }

    /// Lets a garbage collector remove postings from the terminal at `path`, as
    /// [`CompoundIndex::for_each_terminal`] reported it: `collect` returns its result and the
    /// records it removed, which leave [`CompoundFieldIndex::num_records`]. The terminal is kept even
    /// if emptied, so a collector working through it in several passes still finds it;
    /// [`CompoundFieldIndex::finish_collection`] drops it. `None` when no terminal is at `path`.
    pub fn collect_terminal<R>(
        &mut self,
        path: &[Vec<u8>],
        collect: impl FnOnce(&mut Terminal) -> (R, usize),
    ) -> Option<R> {
        let terminal = self.routing.terminal_at_mut(path)?;
        let (result, records_removed) = collect(terminal);
        self.forget_records(records_removed);
        // A terminal applied in several pieces is listed once: skip the path clone after the first.
        if !self.collected.contains(path) {
            self.collected.insert(path.to_vec());
        }
        Some(result)
    }

    /// Records that a disk index found the numeric terminal `id` holding no values, so a
    /// collector can try to drop it. A disk numeric terminal keeps its postings in the disk
    /// index, so its compaction, not a collector walking the terminals, is what sees it empty.
    /// Recording an id twice, or one no terminal has, is harmless: the drop checks again.
    ///
    /// # Panics
    ///
    /// In a debug build, if the index's terminals are not numeric.
    pub fn mark_numeric_terminal_drained(&mut self, id: TerminalId) {
        debug_assert!(
            matches!(self.terminal_kind, TerminalKind::Numeric(_)),
            "only numeric terminals are reported drained"
        );
        self.drained.insert(id);
    }

    /// Takes the ids [`CompoundFieldIndex::mark_numeric_terminal_drained`] recorded, in
    /// increasing order, leaving none recorded.
    pub fn take_drained_numeric_terminals(&mut self) -> Vec<TerminalId> {
        std::mem::take(&mut self.drained).into_iter().collect()
    }

    /// Whether terminals collected through [`CompoundFieldIndex::collect_terminal`] wait for
    /// [`CompoundFieldIndex::finish_collection`].
    pub fn has_collected(&self) -> bool {
        !self.collected.is_empty()
    }

    /// Ends the collection of up to `max` of the terminals [`CompoundFieldIndex::collect_terminal`]
    /// reached: `finish` sees each, for instance to compact it, then the ones left without
    /// records are dropped, with the routing nodes left without terminals. Each dropped terminal
    /// revokes its [`Terminal::alive`] token, so iterators reading it stop. Bounding the work
    /// lets a collector spread it over several lock holds, calling this again while
    /// [`CompoundFieldIndex::has_collected`].
    ///
    /// The terminals reached stay listed until finished, so a collection interrupted before its
    /// finish is finished by the next one.
    pub fn finish_collection(
        &mut self,
        max: usize,
        mut finish: impl FnMut(&mut Terminal),
    ) -> PrunedTerminals {
        let mut pruned = PrunedTerminals::default();
        for _ in 0..max {
            // Borrowed, not cloned: `collected` and `routing` are separate fields.
            let Some(path) = self.collected.first() else {
                break;
            };
            let removed = self.routing.remove_terminal_if(path, |terminal| {
                finish(terminal);
                if !terminal.is_empty() {
                    return false;
                }
                pruned.bytes += terminal.postings_size();
                pruned.blocks += terminal.num_blocks();
                true
            });
            pruned.terminals += usize::from(removed);
            // Only now, so a `finish` that panics leaves the terminal listed for the next call.
            self.collected.pop_first();
        }
        pruned
    }

    /// The terminal at `path`, for a test to write to behind the index's back, as a writer
    /// racing a collector would.
    #[cfg(feature = "unittest")]
    pub fn terminal_at_mut(&mut self, path: &[Vec<u8>]) -> Option<&mut Terminal> {
        self.routing.terminal_at_mut(path)
    }

    /// Takes `records` off [`CompoundFieldIndex::num_records`], once a garbage collector removed them.
    ///
    /// A collector removes only records that were written, so taking off more is an accounting
    /// bug. It fails a debug build; a release build, where it runs inside the server, logs it and
    /// stops at zero rather than crash over a statistic.
    fn forget_records(&mut self, records: usize) {
        debug_assert!(
            records <= self.num_records,
            "a collector removes only records that were written"
        );
        self.num_records = self.num_records.checked_sub(records).unwrap_or_else(|| {
            tracing::warn!(
                removed = records,
                counted = self.num_records,
                "a NESTED field's GC removed more records than it counted"
            );
            0
        });
    }

    /// The routing levels and their terminals, for lookups and query walks.
    pub const fn routing(&self) -> &CompoundIndex<Terminal> {
        &self.routing
    }

    /// The id the next terminal created will get: above the id of every terminal created so
    /// far, dropped ones included. Save it with the terminals, for
    /// [`CompoundFieldIndex::restore_next_terminal_id`].
    pub const fn next_terminal_id(&self) -> TerminalId {
        TerminalId::new(self.next_terminal_id)
    }

    /// Every terminal's path and id, in increasing order of id, the order
    /// [`CompoundFieldIndex::restore_terminal`] takes them in.
    pub fn terminals_by_id(&self) -> Vec<(TerminalId, Vec<Vec<u8>>)> {
        let mut terminals = Vec::with_capacity(self.routing.num_terminals());
        self.routing
            .for_each_terminal(|path, terminal| terminals.push((terminal.id(), path.to_vec())));
        terminals.sort_unstable_by_key(|(id, _)| *id);
        terminals
    }

    /// Recreates a saved terminal, empty, at `path` with `id`, as
    /// [`CompoundFieldIndex::terminals_by_id`] listed it. Terminals must come in increasing order
    /// of id, each above every id in use, so no id is restored twice; then
    /// [`CompoundFieldIndex::restore_next_terminal_id`] restores the counter.
    ///
    /// The saved state is checked, not trusted: an error leaves the index unchanged.
    pub fn restore_terminal(&mut self, path: &[&[u8]], id: TerminalId) -> Result<(), RestoreError> {
        let expected = self.routing.levels().len();
        if path.len() != expected {
            return Err(RestoreError::WrongDepth {
                expected,
                found: path.len(),
            });
        }
        let Some(after) = id.get().checked_add(1) else {
            return Err(RestoreError::IdOutOfRange { id: id.get() });
        };
        if id.get() < self.next_terminal_id {
            return Err(RestoreError::IdNotIncreasing {
                id: id.get(),
                next_free: self.next_terminal_id,
            });
        }
        if self.routing.get(path).is_some() {
            return Err(RestoreError::DuplicatePath);
        }
        let kind = self.terminal_kind;
        self.routing
            .get_or_insert_with(path, || Terminal::new(kind, id, self.storage, path));
        self.next_terminal_id = after;
        // Which terminals the disk index had emptied is not saved, so each is a candidate for
        // the disk GC to drop; the drop checks the disk index first.
        if self.storage == Storage::Disk && matches!(kind, TerminalKind::Numeric(_)) {
            self.drained.insert(id);
        }
        Ok(())
    }

    /// Restores the saved [`CompoundFieldIndex::next_terminal_id`], after the terminals. It can
    /// be above every restored id, since ids of dropped terminals are not reused. It can be the
    /// largest `u64`, as ingest leaves it after giving out the largest id a terminal can have.
    pub const fn restore_next_terminal_id(&mut self, next: TerminalId) -> Result<(), RestoreError> {
        if next.get() < self.next_terminal_id {
            return Err(RestoreError::NextIdBehind {
                next: next.get(),
                next_free: self.next_terminal_id,
            });
        }
        self.next_terminal_id = next.get();
        Ok(())
    }

    /// The kind of every terminal.
    pub const fn terminal_kind(&self) -> TerminalKind {
        self.terminal_kind
    }

    /// Where the terminals keep their postings.
    pub const fn storage(&self) -> Storage {
        self.storage
    }

    /// Restores the saved value counts of the disk tag terminal at `path`, which
    /// [`CompoundFieldIndex::restore_terminal`] recreated empty. Its values count as records, as
    /// [`CompoundFieldIndex::apply_staged`] counted them.
    pub fn restore_tag_counts(
        &mut self,
        path: &[&[u8]],
        counts: TagIndex<OnDiskMode>,
    ) -> Result<(), RestoreError> {
        let terminal = self
            .routing
            .terminal_at_mut(path)
            .ok_or(RestoreError::NoSuchTerminal)?;
        let PostingsMut::TagOnDisk(tags) = terminal.postings_mut() else {
            return Err(RestoreError::NotADiskTagTerminal);
        };
        if tags.n_tags() != 0 {
            return Err(RestoreError::CountsAlreadyRestored);
        }
        let mut records = 0usize;
        let mut it = counts.value_iter();
        while let Some((_, &count)) = it.advance() {
            records = records.saturating_add(count);
        }
        drop(it);
        *tags = counts;
        self.num_records = self.num_records.saturating_add(records);
        Ok(())
    }

    /// The records written and not yet collected, counted as [`IndexDelta::records`] counts them.
    pub const fn num_records(&self) -> usize {
        self.num_records
    }

    /// Checks every element of a document without writing anything, as
    /// [`TerminalKind::check_elements`] does for this index's terminal kind.
    pub fn check_document(&self, elements: &[Element<'_>]) -> Result<(), IndexError> {
        self.terminal_kind.check_elements(elements)
    }

    /// Indexes every element of the document `doc_id`.
    ///
    /// Everything is checked first: `doc_id` must be greater than every doc id indexed before, as
    /// for any posting list, and the elements must pass [`CompoundFieldIndex::check_document`]. Only then
    /// is anything written, so an error leaves the index unchanged.
    ///
    /// Several elements of one document may share a path; their values all land in the same
    /// terminal.
    ///
    /// # Panics
    ///
    /// If an element's path does not have one value per routing level, or the index keeps its
    /// postings on disk: it writes through [`CompoundFieldIndex::stage_document`].
    pub fn index_document(
        &mut self,
        doc_id: DocId,
        elements: &[Element<'_>],
        params: IndexParams,
    ) -> Result<IndexDelta, IndexError> {
        assert_eq!(
            self.storage,
            Storage::Memory,
            "a disk index stages its documents"
        );
        // The doc table hands out increasing ids, but a posting list written out of order would
        // corrupt its deltas, so the order is checked rather than assumed.
        if doc_id <= self.last_doc_id {
            return Err(IndexError::DocIdNotIncreasing {
                doc_id,
                last: self.last_doc_id,
            });
        }
        self.check_document(elements)?;

        let kind = self.terminal_kind;
        let mut delta = IndexDelta::default();
        for element in elements {
            let mut created = false;
            let next_terminal_id = &mut self.next_terminal_id;
            let terminal = self.routing.get_or_insert_with(element.path, || {
                created = true;
                Terminal::new(
                    kind,
                    take_id(next_terminal_id),
                    Storage::Memory,
                    element.path,
                )
            });
            if created {
                delta.new_terminals += 1;
            }
            match (terminal.postings_mut(), element.value) {
                (PostingsMut::Numeric(tree), TerminalValue::Numeric(value)) => {
                    if created {
                        // A new tree starts with one empty range, which a NUMERIC field counts
                        // when it creates its tree.
                        delta.size_delta += tree.inverted_indexes_size() as i64;
                    }
                    // A NESTED element has no field expiration. Several elements of one document
                    // may share a terminal, which makes the document multi-valued there; doc ids
                    // increase across documents, so accepting a repeated doc id
                    // admits nothing else.
                    let added = tree.add(doc_id, value, false, true, params.max_depth_range);
                    delta.records += i64::from(added.num_records_delta);
                    delta.size_delta += added.size_delta;
                    delta.block_delta += i64::from(added.block_count_delta);
                }
                (PostingsMut::Tag(tags), TerminalValue::Tag(tag)) => {
                    let written = tags.index(&[tag], doc_id, false, params.tag_encoding);
                    tags.commit(&[tag]);
                    delta.records += i64::from(written.num_records);
                    delta.size_delta += written.size_delta as i64;
                    delta.block_delta += i64::from(written.blocks_added);
                }
                _ => unreachable!("value types were checked against the terminal kind"),
            }
        }
        // The tree's own records never drop below zero, so neither does their sum.
        self.num_records = self
            .num_records
            .checked_add_signed(delta.records as isize)
            .expect("the record count stays non-negative");
        self.last_doc_id = doc_id;
        Ok(delta)
    }
}

impl CompoundFieldIndex {
    /// Works out the disk writes that index every element of the document `doc_id`, creating
    /// the terminals they go to. The caller stages the writes into the document's disk batch
    /// and, once the batch commits, hands the result to [`CompoundFieldIndex::apply_staged`].
    ///
    /// Everything is checked first, as by [`CompoundFieldIndex::index_document`], and a disk key
    /// joins the routing values with `0x00`, so a routing value holding `0x00` is rejected too.
    /// On an error nothing changes. If the batch is then aborted,
    /// [`CompoundFieldIndex::discard_staged`] undoes the terminals created; their ids stay used.
    ///
    /// # Panics
    ///
    /// If the index keeps its postings in RAM, or an element's path does not have one value per
    /// routing level.
    pub fn stage_document(
        &mut self,
        doc_id: DocId,
        elements: &[Element<'_>],
    ) -> Result<StagedDocument, IndexError> {
        assert_eq!(
            self.storage,
            Storage::Disk,
            "a RAM index writes its documents"
        );
        if doc_id <= self.last_doc_id {
            return Err(IndexError::DocIdNotIncreasing {
                doc_id,
                last: self.last_doc_id,
            });
        }
        self.check_document(elements)?;
        if let Some(element) = elements
            .iter()
            .position(|element| element.path.iter().any(|value| value.contains(&0)))
        {
            return Err(IndexError::NulInRoutingValue { element });
        }

        let kind = self.terminal_kind;
        let storage = self.storage;
        let mut staged = StagedDocument {
            doc_id,
            numeric: Vec::new(),
            tags: BTreeSet::new(),
            new_terminals: 0,
        };
        let mut numeric: std::collections::BTreeMap<TerminalId, Vec<f64>> = Default::default();
        for element in elements {
            let mut created = false;
            let next_terminal_id = &mut self.next_terminal_id;
            let terminal = self.routing.get_or_insert_with(element.path, || {
                created = true;
                Terminal::new(kind, take_id(next_terminal_id), storage, element.path)
            });
            if created {
                staged.new_terminals += 1;
            } else {
                // A write staged while a disk GC drops the terminal re-creates its storage, so
                // the RAM terminal must stay.
                self.dropping.remove(&terminal.id());
            }
            match element.value {
                TerminalValue::Numeric(value) => {
                    numeric.entry(terminal.id()).or_default().push(value);
                }
                TerminalValue::Tag(tag) => {
                    // A document counts once per distinct (path, value) pair, as for a TAG field.
                    staged.tags.insert(StagedTag {
                        path: element.path.iter().map(|value| value.to_vec()).collect(),
                        value: tag.as_bytes().to_vec(),
                    });
                }
            }
        }
        staged.numeric = numeric.into_iter().collect();
        Ok(staged)
    }

    /// Records in RAM what `staged`, from [`CompoundFieldIndex::stage_document`], wrote once its
    /// disk batch committed: each tag terminal counts its values. Returns the records added, one
    /// per tag posting, as a TAG field on disk counts them; a disk index counts numeric values.
    ///
    /// # Panics
    ///
    /// If `staged` does not follow the last document applied in id order, or a terminal it wrote
    /// to is gone. Neither happens while one spec write lock is held from staging to applying.
    pub fn apply_staged(&mut self, staged: &StagedDocument) -> IndexDelta {
        assert!(
            staged.doc_id > self.last_doc_id,
            "a staged document is applied once, in order"
        );
        let mut delta = IndexDelta {
            new_terminals: staged.new_terminals,
            ..IndexDelta::default()
        };
        for tag in &staged.tags {
            let terminal = self
                .routing
                .terminal_at_mut(&tag.path)
                .expect("a staged terminal stays until its document is applied");
            let PostingsMut::TagOnDisk(tags) = terminal.postings_mut() else {
                unreachable!("a disk index's tag terminals keep counts");
            };
            let value = Tag::new(&tag.value).expect("`stage_document` took the value from a `Tag`");
            tags.commit(&[value]);
            delta.records += 1;
        }
        self.num_records = self
            .num_records
            .checked_add_signed(delta.records as isize)
            .expect("the record count stays non-negative");
        self.last_doc_id = staged.doc_id;
        delta
    }
}

impl CompoundFieldIndex {
    /// Undoes what [`CompoundFieldIndex::stage_document`] changed in RAM for a document whose
    /// disk batch was aborted: each tag terminal it created, still without values, is dropped,
    /// and each numeric terminal it wrote to becomes a candidate for the disk GC to drop, since
    /// only the disk index knows whether it holds values.
    pub fn discard_staged(&mut self, staged: &StagedDocument) {
        for tag in &staged.tags {
            self.routing
                .remove_terminal_if(&tag.path, |terminal| terminal.is_empty());
        }
        self.drained
            .extend(staged.numeric.iter().map(|(id, _)| *id));
    }

    /// Takes `count` postings that compaction removed off the value at the disk tag `key`:
    /// a terminal's routing values and the value, as [`StagedDocument::tag_keys`] lays them
    /// out. The records leave [`CompoundFieldIndex::num_records`], and a terminal left without
    /// values is dropped, revoking its [`Terminal::alive`] token. Returns whether the value is
    /// left without postings.
    ///
    /// A key naming no terminal, or a value without that many postings, means the counts and
    /// the disk index disagree: that fails a debug build, and a release build, where it runs
    /// inside the server, logs it and changes nothing.
    ///
    /// # Panics
    ///
    /// If the index keeps its postings in RAM or its terminals are numeric.
    pub fn decrement_disk_tag(&mut self, key: &[u8], count: usize) -> bool {
        assert!(
            self.storage == Storage::Disk && self.terminal_kind == TerminalKind::Tag,
            "only a disk index's tag terminals keep counts"
        );
        let levels = self.routing.levels().len();
        let mut path = Vec::with_capacity(levels);
        let mut rest = key;
        for _ in 0..levels {
            let Some(end) = rest.iter().position(|&byte| byte == 0) else {
                return disagrees(key, "has too few routing values");
            };
            path.push(&rest[..end]);
            rest = &rest[end + 1..];
        }
        let value = rest;
        let Some(terminal) = self.routing.terminal_at_mut(&path) else {
            return disagrees(key, "names no terminal");
        };
        let PostingsMut::TagOnDisk(tags) = terminal.postings_mut() else {
            unreachable!("a disk index's tag terminals keep counts");
        };
        if count == 0 || tags.count(value) < count {
            return disagrees(key, "removes more postings than the value counts");
        }
        let emptied = tags.decrement(value, count);
        self.forget_records(count);
        self.routing
            .remove_terminal_if(&path, |terminal| terminal.is_empty());
        emptied
    }

    /// Starts dropping the numeric terminals a disk index reported drained: takes their ids, in
    /// increasing order, for the caller to drop from the disk index without the spec lock, and
    /// hand the ones it dropped to [`CompoundFieldIndex::finish_numeric_drop`].
    pub fn begin_numeric_drop(&mut self) -> Vec<TerminalId> {
        let ids = self.take_drained_numeric_terminals();
        self.dropping = ids.iter().copied().collect();
        ids
    }

    /// Ends a drop [`CompoundFieldIndex::begin_numeric_drop`] started: removes the terminals of
    /// `dropped`, whose storage the disk index freed, unless a document was staged to one since,
    /// which re-created its storage. Each removed terminal revokes its [`Terminal::alive`]
    /// token. Returns the number removed.
    pub fn finish_numeric_drop(&mut self, dropped: &[TerminalId]) -> usize {
        let dropping = std::mem::take(&mut self.dropping);
        let gone: BTreeSet<TerminalId> = dropped
            .iter()
            .copied()
            .filter(|id| dropping.contains(id))
            .collect();
        if gone.is_empty() {
            return 0;
        }
        let paths: Vec<(TerminalId, Vec<Vec<u8>>)> = self
            .terminals_by_id()
            .into_iter()
            .filter(|(id, _)| gone.contains(id))
            .collect();
        paths
            .into_iter()
            .filter(|(id, path)| {
                self.routing
                    .remove_terminal_if(path, |terminal| terminal.id() == *id)
            })
            .count()
    }
}

/// The disk writes of one document, from [`CompoundFieldIndex::stage_document`].
#[derive(Debug)]
pub struct StagedDocument {
    doc_id: DocId,
    numeric: Vec<(TerminalId, Vec<f64>)>,
    tags: BTreeSet<StagedTag>,
    new_terminals: usize,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct StagedTag {
    path: Vec<Vec<u8>>,
    value: Vec<u8>,
}

impl StagedDocument {
    /// Each numeric terminal written, in increasing order of id, with the document's values for
    /// it.
    pub fn numeric(&self) -> &[(TerminalId, Vec<f64>)] {
        &self.numeric
    }

    /// The disk key of each tag posting written, once each: its terminal's routing values and
    /// the value, joined with `0x00`, as [`Terminal::disk_key_prefix`] describes.
    pub fn tag_keys(&self) -> impl Iterator<Item = Vec<u8>> + '_ {
        self.tags.iter().map(|tag| {
            let mut key = Vec::new();
            for value in &tag.path {
                key.extend_from_slice(value);
                key.push(0);
            }
            key.extend_from_slice(&tag.value);
            key
        })
    }

    /// The terminals the document created.
    pub const fn new_terminals(&self) -> usize {
        self.new_terminals
    }
}

/// Reports a disk tag key the counts disagree with, for
/// [`CompoundFieldIndex::decrement_disk_tag`], and returns that no value was emptied.
///
/// # Panics
///
/// In a debug build.
fn disagrees(key: &[u8], what: &str) -> bool {
    if cfg!(debug_assertions) {
        panic!("a compacted NESTED tag key {what}");
    }
    tracing::warn!(key_len = key.len(), "a compacted NESTED tag key {what}");
    false
}

/// Takes the next terminal id from `next`.
///
/// # Panics
///
/// If every id is taken. At one terminal per nanosecond that takes over 500 years.
const fn take_id(next: &mut u64) -> TerminalId {
    let id = TerminalId::new(*next);
    *next = next.checked_add(1).expect("terminal ids are not exhausted");
    id
}
