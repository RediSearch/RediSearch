## ADDED Requirements

### Requirement: Explicit dense numeric storage

An in-memory index SHALL accept `DENSE` once per indexed `NUMERIC` field on creation or field addition. It SHALL reject the option on other field types, with `NOINDEX`, and on disk indexes.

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
