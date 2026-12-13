## ADDED Requirements

### Requirement: Per-index doc-table layout

Flex SHALL accept `DOCTABLE RAM_SLIM` only with a backend that supports the authoritative resident layout. An omitted mode and explicit `DOCTABLE DISK` SHALL use the existing layout. Previously supported index encodings SHALL retain their existing layouts.

#### Scenario: Backend lacks resident support

- **WHEN** a caller requests or restores `RAM_SLIM` without a compatible Flex backend
- **THEN** Search rejects the create or restore operation
