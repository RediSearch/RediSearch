# Numeric fields for filtered KNN

## Schema and configuration

An indexed HASH NUMERIC field accepts DENSE on creation or addition. FT.INFO
reports the option. JSON, disk indexes and NOINDEX are excluded. The option
does not imply SORTABLE. Existing fields require a new index to opt in.

RDB encoding 34 stores the hint in bit 16 of the field options word. Older
encodings default to off. Only the request is persisted. Reload rebuilds
values through indexing. Replicas need a parser that supports the new option.

Both search-enable-unstable-features and search-_dense-numeric-knn default
to off. Request creation snapshots whether both are enabled before handing
work to a worker. Changing either switch affects subsequent queries only.
Indexing maintains eligible columns independently of the query switches.

## Predicate API

The query evaluator consumes a resolved QueryNodeRef. It accepts scalar ranges,
non-exact intersections, unions and negation. SimplePredicate keeps one or two
ranges inline. NumericPredicate binds distinct schema fields in first-use
order and owns the expression. Its caller supplies values by ordinal. No parser,
index or vector pointer escapes into the expression.

## Value providers

The filter needs two operations from a value provider. Resolve a schema
field to a key once, then borrow a live row by document ID. The row reads
numbers using those keys. The key can be a column ID, a slot in a sorting
vector or another handle chosen by the provider.

`BoundNumericPredicate::from_node` binds the resolved subtree before child
evaluation can rewrite it. All fields must bind. The predicate owns its
bounds and keys, keeps the simple paths inline and checks each row through
`NumericValues`. It resolves the row once even for compound expressions.
A missing row rejects the document before negation. A missing field on a
live row supplies NaN, so the range fails and its negation succeeds.
`NumericPredicate::matches` remains available to callers that already have
a scalar value callback and need no document or vector index.

The first KNN provider is `DenseStore`. A future SORTABLE implementation
can resolve a field to a sorting slot and borrow the vector once per
candidate. It must guarantee the same visibility and numeric semantics as
postings, including compressed numeric endpoints. A SORTABLE declaration
alone does not enable this optimization. Provider selection belongs in
query preparation. VecSim receives only a label predicate and knows
nothing about storage. The [PR description][benchmarks] covers the
benchmark results behind this choice.

[benchmarks]: https://github.com/RediSearch/RediSearch/pull/13050

## Direct document ID storage

DENSE keeps one Rust store per index, independent of VecSim.
For a document ID `d`, the directory entry is `d / 512` and the position is
`d % 512`. Each allocated chunk has a 512-bit live bitmap, a live count
and a lazily allocated array of 512 doubles per populated DENSE column.
A query consumer can borrow the store once under the spec lock. Each row
lookup then needs only a document ID. No owner pointers or row translations
are needed.

A cleared bit means the document is absent. A live document with a missing
value returns NaN, including when no column array exists. This distinction
matters for negation. Indexing writes the value represented by the numeric
posting, including any precision conversion. Updates that replace a document
clear the old bit and use the new ID. Clearing a bit takes constant time
because document IDs are never reused.

On first registration, FT.ALTER walks existing metadata under the write
lock to seed live bits, even with SKIPINITIALSCAN. This one-time pass can
visit IDs out of order. The ordinary scanner fills values only for documents
it reindexes. Further registrations extend the schema mapping without
walking documents. On reload, indexing reconstructs storage. Pending slot
deletions and field expiration require a postings fallback. Whole-document
expiration remains with the result processor.

Only the newest chunk can receive future IDs. Queue an older chunk when
its last document leaves, or an empty newest chunk when a later chunk
is allocated. The queued chunks form a linked list, so GC avoids scanning
the directory. GC detaches up to 64 chunks per write lock acquisition,
then frees them outside the lock. A periodic pass defers on contention.
A forced pass waits for the lock. FT.INFO charges chunks until detachment.

The pointer directory retains its high-water mark. A single survivor pins
a chunk and its allocated columns. GC never moves live documents. With GC
disabled, queued chunks remain allocated until the index is freed.

## Synchronous label predicates

VecSim accepts a borrowed label callback for one batch or exact scan. It never
retains the callback or stores document values. HNSW tests external labels
at layer zero before heap admission. Rejected nodes remain traversable but
do not count toward ef. A selective query can visit the whole reachable graph.
The FLAT buffer supplies matching candidates before the tier merge, so a
migrating label can be tested twice before deduplication. Eligibility must remain
stable until reset. Standalone FLAT still filters after batch selection.
Cancellation discards the partial reply.

Exact scans test each eligible external label before computing its distance.
The tiered scan uses the ad-hoc lock order and gives the buffer precedence
when a label is also present in the graph. Unsupported indexes can decline
the scan before touching the posting child.

## Document predicates for hybrid KNN

Prepare the resolved numeric filter before evaluating the child. Keep the
child for estimates, unsupported execution paths and resumption. Bind each
field to a provider key under the spec lock. The DENSE adapter borrows the
store once from the document table. Per-candidate reads go directly to the
chunk and live bitmap. The source drops every binding before suspension
releases the spec lock.

Both query switches must be enabled. The fast path requires a single-value
RAM FLOAT32 FLAT or tiered HNSW index, K from 1 through 128 and a complete
scalar DENSE child. Use postings if a clause yields a value, scoring needs
the child records, or the table tracks expirations or pending slot deletions.

AUTO makes its initial choice using the posting estimate. Once HNSW starts
filtered traversal, it requests the remaining K matches unless the user set
a batch size. VecSim expands rejected nodes internally, so a short reply
does not measure selectivity. Continue to K or iterator exhaustion without
switching to an exact rescan. This also applies while the FLAT buffer holds
all vectors in a tiered index.

Standalone FLAT AUTO can filter before scoring. Its batch path still filters
raw candidates and can switch to an exact scan after releasing the iterator.
A quantized backend can filter batches but declines the exact scan. The
posting child remains available for that case. An exact DENSE scan examines
all vector labels, which may cost more than postings on a selective filter.
