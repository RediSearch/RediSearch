# ram-query-execution (delta)

Observable behavior of queries on RAM indexes once the root reads per-match
scalars from the hot store. The store and the ID-only rows are internal; these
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

#### Scenario: Profile output
- **WHEN** a query runs under `FT.PROFILE`
- **THEN** the iterator and result processor counters SHALL be unchanged

### Requirement: Hidden switch for the hot query path
The module SHALL accept the hidden boolean config `_DOC_TABLE_HOT_BYPASS`
(`search-_doc-table-hot-bypass`), default `true`, changeable at runtime.

#### Scenario: Switch off
- **WHEN** the config is set to `false`
- **THEN** subsequent reads SHALL read every candidate's document metadata
- **AND** replies SHALL be the same as with the switch on

#### Scenario: Switch back on
- **WHEN** the config is set back to `true`
- **THEN** subsequent reads SHALL use the hot store without an index rebuild

### Requirement: Document references during a query
A running query SHALL hold a document metadata reference only for rows a
processor keeps, and SHALL release every reference when it ends.

#### Scenario: DOCINFO during and after a query
- **WHEN** `_FT.DEBUG DOCINFO` runs while a query is suspended on a cursor
- **THEN** a document's `ref_count` SHALL count only the rows that cursor keeps
- **AND** after the cursor is read to the end or deleted, `ref_count` SHALL be
  back to its idle value

### Requirement: Memory reporting
`FT.INFO` SHALL include the hot store in the index's reported DocTable memory.

#### Scenario: Fresh index
- **WHEN** an index holds N live documents and no deletions
- **THEN** the reported DocTable memory SHALL grow by about 16 B per document
  compared with an index without the store

### Requirement: Unaffected surfaces
Disk (Flex) indexes, the coordinator's own reduction and scoring extensions
SHALL behave as before.

#### Scenario: Extension scorer
- **WHEN** a query uses a scorer registered by an extension
- **THEN** the scorer SHALL receive a complete `RSDocumentMetadata` with the
  same layout and return the same scores as before
