# Read query matches in batches

## Why

A search that returns ten documents may need to visit hundreds of thousands of
matches to report an exact total. For a common term, a reader decodes one short
posting, a union builds a result for it and the root passes it up the processor
chain. Each layer asks the next layer for another result. Most of these results
never leave the sorter.

Other callers have different needs. A counter needs document IDs. A phrase needs
positions. A selective intersection may seek over almost the entire posting
list. Requiring every caller to materialize a wide batch would make the latter
two pay for work they can avoid.

## What changes

Give callers a way to request a bounded prefix of matches in the form they need.
Keep a single result and a forward seek cheap. Allow a reader that understands
the requested form to fill it directly. Callers can migrate one at a time.

Start with RAM text unions ranked by BM25STD. Preserve the exact total while
avoiding detailed scoring for documents that cannot enter the requested page.
Keep query syntax, defaults, replies, index storage and persistence unchanged.
Use the existing index and document table on each request. No results survive
for reuse by another request.

Read the [design](design.md), [implementation plan](tasks.md) and
[behavior requirements](specs/query-execution/spec.md).
