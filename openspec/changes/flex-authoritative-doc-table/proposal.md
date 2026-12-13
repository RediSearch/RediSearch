## Problem

Flex can pay for a SpeedB metadata lookup for each matching document. Queries can evaluate visibility and score candidates using a small fixed set of per-document fields.

## Surface

Add a per-index Flex option, `DOCTABLE RAM_SLIM`, to retain those fields in Search memory. The existing disk layout remains the default. Only a compatible backend may create or restore an opted-in index.
