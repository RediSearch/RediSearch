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

### Requirement: Direct document ID addressing
A DENSE store SHALL resolve document IDs in 512-slot chunks. It SHALL
distinguish an absent document from a live one with a missing value.

#### Scenario: Register a field on a populated index
- **WHEN** FT.ALTER first enables DENSE
- **THEN** existing live IDs are present even if the scanner skips them
- **AND** added fields read as missing until indexing writes a value

#### Scenario: Delete the last document in the newest chunk
- **WHEN** the newest chunk is empty
- **THEN** GC retains it for new IDs until a later chunk exists
- **AND** if it is still empty at that point it becomes eligible for collection

#### Scenario: Delete the last document in an older chunk
- **WHEN** a chunk behind the newest chunk becomes empty
- **THEN** GC can detach it without moving any surviving document

#### Scenario: Reclaim a backlog
- **WHEN** more than 64 older empty chunks are pending
- **THEN** GC detaches at most 64 chunks per write lock acquisition
- **AND** memory accounting changes at detachment and freeing happens after unlocking
