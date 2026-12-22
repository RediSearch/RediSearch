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

### Requirement: Slot ownership
Each vector index SHALL use its own slot order and release the reservation for a freed block.

#### Scenario: Migration or compaction changes a slot
- **WHEN** a vector moves to a different physical slot
- **THEN** the destination carries the label's numeric values or declines direct evaluation

### Requirement: Preserve the original filter
An unsupported or uncovered child SHALL use the regular query path.

#### Scenario: A numeric subtree refers to an uncovered field
- **WHEN** one range in a disjunction lacks a complete column
- **THEN** the child iterator evaluates the full disjunction
