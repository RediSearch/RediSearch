## ADDED Requirements

### Requirement: Explicit field selection
The index SHALL accept DENSE only on indexed in-memory HASH numeric fields and
preserve the choice across reloads.

#### Scenario: Schema round trip
- **WHEN** an opted-in field is added and the index is reloaded
- **THEN** FT.INFO reports DENSE for that field and leaves other fields unchanged

### Requirement: Whole numeric subtrees
A predicate SHALL preserve grouping and range endpoints and reject unsupported leaves.

#### Scenario: Missing field under NOT
- **WHEN** a numeric value is missing
- **THEN** its range fails and the negated range matches

### Requirement: Compact numeric columns
The document table SHALL maintain a shared row across DENSE columns for every
document indexed after the first column was registered. Earlier documents
and absent fields SHALL read as missing until indexed.

#### Scenario: Add a column to a populated index
- **WHEN** FT.ALTER adds a DENSE field
- **THEN** the new column starts missing for existing rows, existing columns retain their values and the normal scan fills the new field for matching documents

#### Scenario: Skip the initial scan
- **WHEN** FT.ALTER adds a DENSE field with SKIPINITIALSCAN
- **THEN** the column is registered immediately and existing documents read as missing for that field until reindexed

#### Scenario: Reuse before collection
- **WHEN** a deletion empties owner and value blocks and an insertion reuses them before GC
- **THEN** the moved document retains its values and GC keeps the reused blocks

#### Scenario: Reclaim unused blocks
- **WHEN** index GC runs after rows have been removed
- **THEN** only fully unused owner and value blocks are freed and document table memory reflects the release

#### Scenario: Reclaim a backlog across several batches
- **WHEN** more than 64 empty blocks are eligible across owner and value columns combined
- **THEN** GC detaches at most 64 blocks per acquisition of the spec write lock and releases that lock before freeing them
- **AND** each subsequent batch preserves any blocks reused by intervening writes

### Requirement: Filter KNN using document columns
With both query switches enabled an eligible KNN filter SHALL read the
numeric values maintained by the document table.

#### Scenario: Resume after a write
- **WHEN** the iterator is suspended before its first read
- **THEN** it releases its borrowed columns and uses the posting child after resuming

#### Scenario: Reject an entire standalone FLAT batch
- **WHEN** no labels in a FLAT batch match the predicate
- **THEN** the next batch can still yield matches in the original traversal order

#### Scenario: Size a filtered HNSW batch
- **WHEN** tiered HNSW evaluates a complete document predicate during traversal
- **THEN** dynamic batches request the remaining K matches
- **AND** an explicit batch size takes precedence

#### Scenario: Exhaust filtered HNSW traversal
- **WHEN** AUTO starts filtered HNSW batches and fewer than K labels match
- **THEN** the query returns the matches found without starting an exact rescan

#### Scenario: Preserve loaded values
- **WHEN** a numeric clause yields a value via an alias
- **THEN** the query uses postings and returns the loaded value alongside the distance

#### Scenario: Missing compact row
- **WHEN** a visible vector predates the first DENSE field added with SKIPINITIALSCAN
- **THEN** its numeric value is missing and a negated range can match it

#### Scenario: Profile a filtered query
- **WHEN** a query uses DENSE
- **THEN** FT.PROFILE reports exact scans or candidate probes for the paths actually used
