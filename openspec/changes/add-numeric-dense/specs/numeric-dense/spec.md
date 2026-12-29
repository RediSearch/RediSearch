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

### Requirement: Bind a complete numeric filter
The same resolved numeric predicate SHALL support different providers
without changing range, Boolean or missing-value semantics.

#### Scenario: Provider declines a field
- **WHEN** any field cannot bind, including a field inside OR or NOT
- **THEN** the entire filter uses the posting child

#### Scenario: Reject a deleted label
- **WHEN** an external label has no live row
- **THEN** it cannot match even when a numeric test is negated

### Requirement: Filter KNN using DENSE
With both query switches enabled an eligible KNN filter SHALL read
numeric values directly by document ID from the DENSE store.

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

#### Scenario: Missing value in a live row
- **WHEN** a visible vector predates the first DENSE field added with SKIPINITIALSCAN
- **THEN** its numeric value is missing and a negated range can match it

#### Scenario: Profile a filtered query
- **WHEN** a query uses DENSE
- **THEN** FT.PROFILE reports exact scans or candidate probes for the paths actually used
