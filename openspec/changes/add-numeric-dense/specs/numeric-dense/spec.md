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

### Requirement: Document-owned numeric rows
An opted-in HASH index SHALL maintain one numeric row per document independently of vector storage.

#### Scenario: Document removal
- **WHEN** a document is removed and a surviving row moves into the free position
- **THEN** every vector field SHALL see the surviving document's own values

### Requirement: Label filtering
A batch callback SHALL receive external labels after tier deduplication and SHALL finish before the batch call returns.

#### Scenario: An entire batch fails the filter
- **WHEN** every label in the returned window is rejected
- **THEN** the iterator SHALL advance by that window and allow subsequent matches

#### Scenario: Unsupported filter or incomplete column
- **WHEN** the numeric expression cannot be evaluated in full
- **THEN** the original posting iterator SHALL determine membership
