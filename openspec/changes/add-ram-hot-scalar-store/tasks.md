# Tasks: hot scalar store for RAM queries

Sections 1 to 4 are one PR each, stacked in order: each PR's base is the
previous one's branch. PRs 1 and 2 stand alone; PR 3 needs both. Section 5 runs
on the stack tip. Section 6 is deferred work, each item its own later PR.

## 1. Design

- [x] 1.1 Proposal, design, tasks and spec delta under
  `openspec/changes/add-ram-hot-scalar-store/`
- [ ] 1.2 Directional agreement from the query and DocTable code owners
- [ ] 1.3 Answers to the design's open questions recorded in `design.md`

## 2. Borrow metadata at the root, take a reference at admission (PR 1)

- [ ] 2.1 Tagged row metadata word in C and Rust: none, ID-only, unowned, owned
- [ ] 2.2 Root hands out unowned DMDs; buffering stages, the aggregate collector
  and the timeout drain admit inside the producing lock hold
- [ ] 2.3 Debug assertions: no unowned read without a spec lock, no DMD read of
  an ID-only row
- [ ] 2.4 C++ tests of the row word transitions and admission
- [ ] 2.5 Flow tests: reference counts back to idle after search, sort, cursors
  with deletes, an EXPIRE storm, the worker safe loader, FT.HYBRID and collected
  aggregate rows
- [ ] 2.6 LTO timing against master: neutral or better

## 3. Rust page store, not wired (PR 2)

- [ ] 3.1 Store crate generic over a fixed-size record: 256-id pages of rows
  only, 64 B descriptors inline in leaves, single live mask, direct and packed
  addressing, leaf trimming, generation counter
- [ ] 3.2 Direct leaf array over the live span, no archive; its growth limit
  documented on the type
- [ ] 3.3 FFI crate with `#[inline]` fast paths shaped for cross-language LTO,
  cold paths out of line; generated headers
- [ ] 3.4 Rust tests: model-based against a `BTreeMap`, fresh, churned, trimmed
  and wide-span stores, every page state, a lone survivor per page
- [ ] 3.5 Miri on the crate; C-versus-Rust differential test where it fits
- [ ] 3.6 No benchmark scaffolding (no layout selector, no movement counters)

## 4. Wire the store and bypass metadata at the root (PR 3)

- [ ] 4.1 DocTable writers keep the store in step: insert, replace, delete, slot
  cleanup, score and length updates, index drop
- [ ] 4.2 TTL flag in the record, set and cleared by EXPIRE, PERSIST and clearing
  expiration data; flagged candidates take the metadata path
- [ ] 4.3 Plan-time eligibility per processor; unknown processors take the
  metadata path
- [ ] 4.4 Root bypass with ID-only rows, completion at admission, the current
  page and the generation check
- [ ] 4.5 Persistent view for hot-only built-in scorers; extension scorer ABI
  and disk callbacks unchanged
- [ ] 4.6 A loader with no buffer before it takes the metadata path
- [ ] 4.7 Hidden config `_DOC_TABLE_HOT_BYPASS` / `search-_doc-table-hot-bypass`,
  default on, with config tests
- [ ] 4.8 `FT.INFO` memory accounting for the store
- [ ] 4.9 Differential flow tests, switch on and off, byte-identical replies:
  FT.SEARCH, FT.AGGREGATE, cursors, WITHSCORES, EXPLAINSCORE, highlighting,
  `FT.PROFILE`, RESP2 and RESP3, standalone and cluster, hash and JSON
- [ ] 4.10 Flow tests: TTL on some and all documents with EXPIRE and PERSIST
  during queries; cursors across freed pages; ids below the leaf array; loaders
  before and after a sort; scores of every built-in scorer
- [ ] 4.11 LTO timings against master on the gap workloads and the guards
  (count, default reply, SORTBY a field, LOAD of every candidate, top 10,000,
  TTL indexes, coordinator), plus memory fresh and churned
- [ ] 4.12 Update the delta spec to what shipped

## 5. Reproduction on the stack tip

- [ ] 5.1 Rerun the OpenSearch comparison on the cloud datasets from a clean
  build of the tip and confirm the gains in the design's *Evidence* section

## 6. Deferred

- [ ] 6.1 Slim the DMD: the scalars live only in the store, with a scorer view
  for extensions and the paired Enterprise disk record
- [ ] 6.2 TTL deadline in the hot record, so TTL documents also take the bypass
- [ ] 6.3 Per-query stack alignment for the misaligned per-match stack accesses
  that cross a 4 KiB page (MOD 22445), which affects master too
- [ ] 6.4 Validate on Graviton and x86 hosts
