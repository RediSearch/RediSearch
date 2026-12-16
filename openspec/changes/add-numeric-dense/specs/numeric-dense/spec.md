## ADDED Requirements

### Requirement: Explicit dense numeric storage

An in-memory HASH index SHALL accept `DENSE` once per indexed `NUMERIC` field on creation or field addition. It SHALL reject the option on other field types, with `NOINDEX`, on JSON indexes and on disk indexes.

#### Scenario: Select fields independently

- **WHEN** a schema specifies `price NUMERIC DENSE rating NUMERIC SORTABLE year NUMERIC`
- **THEN** only price is eligible for dense allocation, before any search
- **AND** only price reports `DENSE` in `FT.INFO`

#### Scenario: Index reload

- **WHEN** an index with `price NUMERIC SORTABLE DENSE` reloads
- **THEN** both options persist and ordinary document indexing repopulates the column

### Requirement: Complete columns only

Queries SHALL use a dense column only if it covers all live indexed values. Queries SHALL never build the column.

#### Scenario: Insufficient memory

- **WHEN** a write cannot extend a column within its budget
- **THEN** searches use the regular numeric index, including values written before and after that write

#### Scenario: Cursor between pages

- **WHEN** all values in a chunk are deleted and GC runs while a cursor is paused
- **THEN** GC can reclaim the chunk and new writes can continue maintaining the field

### Requirement: Independent coverage per vector field

Each eligible single-value FLOAT32 FLAT field SHALL maintain its own slot-aligned scalar values. A filtered scan SHALL score only covered matches and return logical document IDs. It SHALL use the ordinary child when coverage is incomplete. Regular numeric filters SHALL continue to include matching documents without a vector.

#### Scenario: Different vector populations

- **WHEN** a document has a price and only one of two vector fields
- **THEN** the document is eligible for the matching vector field and for ordinary price searches
- **AND** adding the second vector populates its price before the next search

#### Scenario: Vector relocation

- **WHEN** deletion moves the final vector into an earlier slot
- **THEN** the numeric values move with that vector under the same index lock
- **AND** removing the last element of a block releases its payload

#### Scenario: Explicit hybrid policy

- **WHEN** a caller specifies ADHOC_BF or BATCHES
- **THEN** that policy takes precedence over the FLAT scan

#### Scenario: JSON fields remain on the ordinary path

- **WHEN** a user requests `NUMERIC DENSE` on a JSON index at creation or through ALTER
- **THEN** the command fails with a HASH requirement and leaves existing fields unchanged

#### Scenario: Invalid distances

- **WHEN** an otherwise eligible FLAT candidate produces a NaN distance
- **THEN** the scan ignores that candidate even if it appears before every finite distance
