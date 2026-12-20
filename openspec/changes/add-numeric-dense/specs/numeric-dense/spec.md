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
- **THEN** searches ignore the incomplete column and continue to include matching values written before and after that write
- **AND** eligible HNSW batches can use indexed numeric sort keys if they cover the entire predicate
- **AND** otherwise the regular numeric index supplies the matches

#### Scenario: Cursor between pages

- **WHEN** all values in a chunk are deleted and GC runs while a cursor is paused
- **THEN** GC can reclaim the chunk and new writes can continue maintaining the field

### Requirement: Independent coverage per vector field

Each eligible single-value FLOAT32 FLAT or unquantized tiered HNSW field SHALL maintain its own slot-aligned scalar values. A filtered FLAT scan SHALL score only covered matches and return logical document IDs. It SHALL use the ordinary child when coverage is incomplete. Regular numeric filters SHALL continue to include matching documents without a vector.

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

### Requirement: Composite numeric filters

Eligible FLAT and tiered HNSW searches SHALL accept nested AND, OR and NOT over scalar numeric ranges without a separate predicate-count cap. The filter SHALL preserve query grouping, inclusive and exclusive bounds, and missing-value behavior.

#### Scenario: Repeated fields and negation

- **WHEN** a query filters on `(@a:[0 3] | @b:[(4 +inf]) -@a:[2 2]`
- **THEN** a vector with no `a` and `b = 5` SHALL match and a vector with `a = 2` SHALL fail
- **AND** both references to `a` SHALL use one bound column

#### Scenario: Unsupported branch

- **WHEN** any nested branch depends on a field without complete slot coverage
- **THEN** the query SHALL retain the original filter and SHALL NOT evaluate only the covered branches

### Requirement: Numeric membership in HNSW batches

An eligible HNSW batch search SHALL evaluate the complete numeric predicate by slot when possible. Rejected nodes SHALL remain available for navigation and consume the ordinary candidate budget. Its ordered result IDs and scores SHALL agree with the ordinary intersection on the same graph and policy. It SHALL preserve batch sizing and the existing hybrid policy.

#### Scenario: Tiered migration

- **WHEN** a buffered vector is migrated, relabeled or compacted in either tier
- **THEN** its numeric values SHALL follow its physical location, including any interval when both copies are visible
- **AND** storage requirements SHALL be independent of the highest document ID
- **AND** a successful slot probe SHALL be counted in the VecSim numeric probe profile

#### Scenario: Transient slot lookup failure

- **WHEN** any candidate in a group cannot be resolved safely
- **THEN** the ordinary filter SHALL evaluate the whole unmodified group
- **AND** processing SHALL continue with subsequent groups

#### Scenario: Candidate groups with no matches

- **WHEN** the first candidates in a batch all fail the numeric predicate
- **THEN** later candidates remain eligible in that batch and later batches

#### Scenario: A filter cannot be represented completely

- **WHEN** neither dense columns nor numeric sort keys cover both branches of an OR
- **THEN** the original child evaluates the whole predicate

#### Scenario: The planner switches strategies

- **WHEN** AUTO switches from BATCHES to ADHOC_BF
- **THEN** the iterator releases its batch guards and discards partial results
- **AND** exact collection restarts using the same scan as an initial ADHOC_BF search

#### Scenario: Exact numeric search across tiers

- **WHEN** ADHOC_BF has complete coverage and can return direct scores
- **THEN** VecSim SHALL score only visible matches and return each label at most once
- **AND** the result SHALL agree with the ordinary exhaustive search including distance ties
- **AND** the search SHALL fall back to the original child if coverage is unavailable

#### Scenario: The query releases the read lock

- **WHEN** a top-K iterator is suspended or revalidated before collection
- **THEN** a subsequent scan uses the revalidated child without consulting the former batch predicate

#### Scenario: Reuse existing HASH numeric sort keys

- **WHEN** an eligible HNSW batch has no complete dense plan and every range has an indexed HASH numeric sort key
- **THEN** the iterator SHALL compare the posting representation of each value under the existing spec read lock
- **AND** it SHALL report sortable probes without allocating a dense column
- **AND** a missing sort key SHALL fail only the clause that uses that key

#### Scenario: A bulk write stops before all numeric fields are indexed

- **WHEN** a sorting vector could contain a value whose posting was never committed
- **THEN** the spec SHALL disable sortable probes until rebuild
