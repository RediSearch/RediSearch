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
The document table SHALL maintain one row per indexed document across
registered DENSE columns, with a missing value for any absent field.

#### Scenario: Reuse before collection
- **WHEN** a deletion empties a value block and an insertion reuses it before GC
- **THEN** the moved document retains its values and GC keeps the reused block

#### Scenario: Reclaim unused blocks
- **WHEN** index GC runs after rows have been removed
- **THEN** only fully unused value blocks are freed and document table memory reflects the release
