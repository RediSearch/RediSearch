# ram-query-execution (delta)

Observable behavior of queries on RAM indexes once the root reads per-match
scalars from the hot store (PRs 13133, 13134 and 13135). The store and the ID-only rows are internal; these
requirements pin what must not change and the few things that do. On merge,
fold into `openspec/specs/ram-query-execution/spec.md`.

## ADDED Requirements

### Requirement: Query replies do not depend on the hot store
FT.SEARCH, FT.AGGREGATE, FT.HYBRID and cursor reads on a RAM index SHALL return
the same ids, order, scores, fields, totals, warnings and errors with
`search-_doc-table-hot-bypass` on and off.

#### Scenario: Large BM25 result set
- **WHEN** a BM25 query matches 100,000 documents with `LIMIT 0 10 WITHSCORES`
- **THEN** the rows, scores and total SHALL be the same with the switch on and off

#### Scenario: Deleted documents
- **WHEN** documents are deleted before a query reaches their ids
- **THEN** they SHALL NOT be returned or counted

#### Scenario: Documents with a TTL
- **WHEN** some or all documents of an index have a key TTL
- **AND** some of those TTLs have passed
- **THEN** expired documents SHALL NOT be returned or counted
- **AND** EXPIRE or PERSIST during a query SHALL be observed with the same
  guarantees as before

#### Scenario: Cursor reads across writes
- **WHEN** documents are added or deleted between two reads of a cursor
- **THEN** each read SHALL return what it returned before this change

#### Scenario: Returning a sortable field after a score sort
- **WHEN** a query sorts by score and returns a sortable field with `RETURN` or
  `WITHSORTKEYS`
- **THEN** the values SHALL be the same with the switch on and off

#### Scenario: Pipelines that read every row's metadata
- **WHEN** a query loads fields, sorts by a field, groups, applies, filters,
  highlights or uses a scorer registered by an extension
- **THEN** the replies SHALL be the same as before this change

#### Scenario: Index loaded from a legacy RDB file
- **WHEN** an index is loaded from a legacy RDB file and queried
- **THEN** the replies SHALL be the same with the switch on and off

#### Scenario: Profile output
- **WHEN** a query runs under `FT.PROFILE`
- **THEN** the iterator and result processor counters SHALL be unchanged

### Requirement: Hidden switch for the hot query path
The module SHALL accept the hidden Redis-only boolean config
`search-_doc-table-hot-bypass`, default `true`, changeable at runtime. It SHALL
NOT have an `FT.CONFIG` name.

#### Scenario: Switch off
- **WHEN** the config is set to `false`
- **THEN** requests created afterwards SHALL read every candidate's document
  metadata
- **AND** replies SHALL be the same as with the switch on

#### Scenario: Switch back on
- **WHEN** the config is set back to `true`
- **THEN** requests created afterwards SHALL use the hot store without an index
  rebuild

#### Scenario: Running cursor
- **WHEN** the config changes while a cursor is open
- **THEN** that cursor's later reads SHALL keep the value its request was
  created with

### Requirement: Document references during a query
A running query SHALL hold a document metadata reference only for rows a
processor keeps, and SHALL release every reference when it ends.

#### Scenario: DOCINFO during and after a query
- **WHEN** `_FT.DEBUG DOCINFO` runs while a query is suspended on a cursor
- **THEN** a document's `ref_count` SHALL count only the rows that cursor keeps
- **AND** after the cursor is read to the end or deleted, `ref_count` SHALL be
  back to its idle value

### Requirement: Memory reporting
`FT.INFO` SHALL include the hot store in `doc_table_size_mb`, and SHALL NOT
report it as a separate field.

#### Scenario: Fresh index
- **WHEN** an index holds N live documents and no deletions
- **THEN** `doc_table_size_mb` SHALL grow by about 16 B per document compared
  with an index without the store

#### Scenario: Churned index
- **WHEN** an index has had many documents deleted and re-added
- **THEN** `doc_table_size_mb` SHALL still count the store, at about 17.5 B per
  live document in the measured case

### Requirement: Unaffected surfaces
Disk (Flex) indexes, the coordinator's own reduction and scoring extensions
SHALL behave as before.

#### Scenario: Extension scorer
- **WHEN** a query uses a scorer registered by an extension
- **THEN** the scorer SHALL receive a complete `RSDocumentMetadata` with the
  same layout and return the same scores as before
