# Document metadata in RAM for Flex indexes

## Why

The query engine on a disk index reads the document table for every matching candidate. Most of the metadata needed to check visibility and compute scores is small and fixed-size. The Redis key is variable-size, and many queries need it only after narrowing the result set. Counts can often finish without reading keys at all.

## What changes

Propose a Flex-only option, `FT.CREATE ... DOCTABLE RAM_SLIM`, to keep a bounded, rebuildable copy of non-key document metadata in RAM. `DISK` is the default. The disk row continues to hold the complete metadata. A shard-wide byte cap also defaults to zero. If the cache is unavailable or exceeds the cap, the index uses the current disk read path.

This proposal covers the command, persistence, and query pipeline contract for review. See the [design](design.md) for the proposed API and correctness rules.
