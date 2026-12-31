# Document metadata in RAM for Flex indexes

## Why

A disk index may fetch the full document row for every candidate. Key-independent counts only need document visibility, and the complete row often contains a much larger key and additional metadata.

## What changes

Add the Flex-only `FT.CREATE ... DOCTABLE RAM_SLIM` mode, with `DISK` as the default. The first phase caches presence and expiration for eligible counts. Existing routing checks and pending Search slot cleanup use the full-row path. Complete rows stay in SpeedB. All opted-in indexes on a shard share an admission bound derived from Flex RAM outside SpeedB's budget. A cache miss reads the authoritative row, including immediately after SST reopen.

The [design](design.md) covers the query eligibility, deployment, memory and persistence contracts. The [tasks](tasks.md) describe later key resolution and reclamation.
