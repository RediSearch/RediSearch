# Tasks: hot scalar store for RAM queries

Sections 2 to 4 are one PR each, stacked in order: each PR's base is the
previous one's branch. PRs 1 and 2 stand alone; PR 3 needs both. Section 5 ran
on the stack tip. Section 6 is deferred work, each item its own later PR.

## 1. Design

- [x] 1.1 Proposal, design, tasks and spec delta under
  `openspec/changes/add-ram-hot-scalar-store/`
- [ ] 1.2 Directional agreement from the query and DocTable code owners
- [ ] 1.3 Answers to the design's open questions recorded in `design.md`

## 2. Borrow metadata at the root, take a reference at admission (PR 1, #13133)

- [x] 2.1 Tagged row metadata word in C and Rust: none, ID-only, unowned, owned
- [x] 2.2 Root hands out unowned DMDs; buffering stages, the aggregate collector
  and the timeout drain admit inside the producing lock hold
- [x] 2.3 Debug assertions: no unowned read without a spec lock, no DMD read of
  an ID-only row
- [x] 2.4 C++ tests of the row word transitions and admission
- [x] 2.5 Flow tests: reference counts back to idle after search, sort, cursors
  with deletes, an EXPIRE storm, the worker safe loader, FT.HYBRID and collected
  aggregate rows
- [x] 2.6 LTO timing against master: neutral or better (the end-to-end
  reproduction in section 5 covers the full stack; PR 1 alone was not re-timed on
  this base)

## 3. Rust page store, not wired (PR 2, #13134)

- [x] 3.1 Store crate generic over a fixed-size record: 256-id pages of rows
  only, 64 B descriptors inline in leaves, single live mask, direct and packed
  addressing, leaf trimming, generation counter
- [x] 3.2 Direct leaf array over the live span, no archive; its growth limit
  documented on the type
- [x] 3.3 FFI crate with an `#[inline]` fast path shaped for cross-language LTO,
  slow path out of line; generated headers
- [x] 3.4 Rust tests: model-based against a `BTreeMap`, fresh, churned, trimmed
  and wide-span stores, every page state, a lone survivor per page
- [x] 3.5 Miri on both crates, including a reader and writer race on the TTL
  flag; the C-versus-Rust differential test is dropped with the C mirror
- [x] 3.6 No benchmark scaffolding (no layout selector, no movement counters)

## 4. Wire the store and bypass metadata at the root (PR 3, #13135)

- [x] 4.1 DocTable writers keep the store in step: insert, replace, delete, slot
  cleanup, the indexer's `docLen` and `maxTermFreq` writes, score updates, index
  drop; legacy RDB tables are rebuilt through `DocTable_Put`
- [x] 4.2 TTL flag in the record, set wherever a deadline is written (indexer
  paths, EXPIRE, PERSIST) and cleared with expiration data; flagged candidates
  take the metadata path
- [x] 4.3 Plan-time eligibility per processor from the first deciding stage;
  unknown processors, highlighting and pipelines with no deciding stage take the
  metadata path
- [x] 4.4 Root bypass with ID-only rows, completion at admission (including the
  sorting vector), the current page and the generation check
- [x] 4.5 Persistent view for hot-only built-in scorers; extension scorer ABI
  and disk callbacks unchanged
- [x] 4.6 A loader with no buffer before it takes the metadata path
- [x] 4.7 Hidden Redis-only config `search-_doc-table-hot-bypass`, default on,
  snapshotted per request, with config tests
- [x] 4.8 `FT.INFO` memory accounting: the store inside `doc_table_size_mb`
- [x] 4.9 Differential flow tests, switch on and off, byte-identical replies:
  FT.SEARCH, FT.AGGREGATE, cursors, WITHSCORES, EXPLAINSCORE, highlighting,
  `FT.PROFILE`, RESP2 and RESP3, standalone and cluster, hash and JSON
- [x] 4.10 Flow tests: TTL on some and all documents with EXPIRE and PERSIST
  during queries; loaders before and after a sort; scores of every built-in
  scorer, compared on and off (the gaps are 6.5)
- [x] 4.11 LTO timings against master on the gap workloads, and memory fresh and
  churned (the other guards are 6.6)
- [x] 4.12 Update the delta spec to what shipped (done in the design PR)

## 5. Reproduction on the stack tip

- [x] 5.1 Rerun the OpenSearch comparison on the cloud datasets from a clean
  build of the tip (`11e8af7a44`) and confirm the gains in the design's
  *Evidence* section

## 6. Deferred

- [ ] 6.1 Slim the DMD: the store holds the DocTable's fixed-size hot scalars and
  the DMD keeps only what returned rows need, with a scorer view for extensions
- [ ] 6.2 TTL deadline in the hot record, so TTL documents also take the bypass
- [ ] 6.3 Per-query stack alignment for the misaligned per-match stack accesses
  that cross a 4 KiB page (MOD_22445), which affects master too
- [ ] 6.4 Validate on Graviton and x86 hosts
- [ ] 6.5 Flow tests for ids below the leaf array and for cursors across freed
  pages
- [ ] 6.6 Timings on the stack for the regression guards: count, default reply,
  SORTBY a field, LOAD of every candidate, top 10,000, TTL indexes, coordinator,
  indexing throughput and small result sets
