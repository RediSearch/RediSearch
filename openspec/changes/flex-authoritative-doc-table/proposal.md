## Problem

Flex can pay for a SpeedB metadata lookup for each matching document. Queries can evaluate visibility and score candidates using a small fixed set of per-document fields.

## Surface

New Flex indexes use `RAM_SLIM` by default when the backend supports resident metadata. Callers can choose `DOCTABLE DISK` to keep the existing disk layout or request `DOCTABLE RAM_SLIM` explicitly. Existing indexes retain their saved placement.

The experimental `DOCTABLE RAM_FULL` option keeps keys in RAM too. It is off by default, outside Redis support commitments, and may change or be removed without compatibility guarantees.
