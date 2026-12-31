# Bounded reads on a query iterator

[Proposal](proposal.md) · [Requirements](specs/query-execution/spec.md) · [Tasks](tasks.md)

## Who chooses the read size?

The **consumer** declares what it will use, how much it can accept and whether
it may yield. The **iterator** chooses how to supply it. Bind the two after
planning, before the first read. A plan that cannot satisfy all three
requirements keeps its ordinary reads. No per-document dispatch between plans.

| Consumer | Required data | Execution |
| --- | --- | --- |
| Intersection probing a rare ID | First hit at or beyond a target | Native seek, with a hit or a greater successor already current |
| Count or filter | IDs in the source's order | Fill caller-owned ID slots, including a single slot |
| Score sorter over a text OR | Matching terms and frequencies for each ID | Combine term masks over the same ID range |
| Phrase, highlight or yielded value | Positions, child results or metrics | Lend one full result until a lossless wider representation exists |

The first two rows describe iterator capabilities. Which plans use a native
producer is a separate decision. In particular, an ID list need not be sorted,
and batching an intersection must never turn a seek into a linear scan.

## One position and one owner

Use one Rust operation, `BatchReader<Output>::read_batch`. The type of the
reusable output determines what the reader supplies. Every `RQEIterator`
can fill a `MatchBatch` of document IDs with positive capacity. It delegates
to the iterator's `read_ids` implementation through any type erasure.
A caller that needs term contributions binds a producer for a different
output type, with a presence mask and frequencies per child.

A bounded read returns the valid prefix of its output and one of three
boundaries. More work is possible, the source ended, or a specific error
stopped the read. Continuing requires at least one match. A short read
alone says nothing about completion. Deliver
the prefix even when it accompanies a terminal boundary. The request's stop
policy decides what the client receives.

* The scalar adapter projects each result into the caller's storage before the
  next read overwrites it. It does not retain an array of borrowed results.
  Filling the last slot does not probe for EOF. A single slot needs no heap
  allocation.
* An ordinary iterator can mix ID reads, full reads and seeks at the delivered
  position. A seek to 7 in the stream 4, 8, 12 after reading 4 reports a miss
  with 8 current. The next read yields 12. Rewind clears the read state.
* A native producer may decode ahead only when it owns the unread suffix.
  A forward seek must first account for that suffix. A cursor unable to do
  that can serve an uninterrupted drain only. Its physical decode position is
  never a resume token.

The first text producer runs synchronously under a single spec read lock.
Release its loans before suspension, unlock or free. A cursor that yields
after consuming 4 must revalidate before it could return a buffered 8.
Until a producer can restore the committed position and honor moved-current,
abort and timeout outcomes, such a cursor uses the existing iterator.

## A native producer for RAM text

Bind to the **evaluated** leaves of a full flat union (`FlatFull`). A quick
union can keep just one contributor, even if several terms match. For example,
scoring both "apple" and "apply" for a prefix query would change its score.
Decline quick, heap and trimmed unions. Check for two to twenty supported
leaves after reduction, independently of the configurable heap threshold.
Use their actual encoding, effective field masks, weights and query term
statistics. Decline unsupported children as a group before advancing anything.
Profiling, rewrites and lock transitions must never leave a stale binding.

Some Rust iterators currently cross the C iterator boundary even when their
parent is in Rust. Carry the capability through that boundary using a typed
callback on the wrapper. An absent callback declines the native projection.
Keep the batch buffers and their lifetimes on the Rust side. The C processor
requests a synchronous drain and consumes its output under the same lock.
On a decode failure the native drain sets a query error and returns
`RS_RESULT_ERROR`, distinct from `RS_RESULT_STOPPED` and `RS_RESULT_EOF`,
bypassing the scalar `IteratorStatus` FFI because it cannot represent `IoError`.

For a dense run, let each leaf fill a presence mask and frequencies for up to
1,024 consecutive IDs. The next occupied ID selects the range so a large gap
costs no empty scans. A window spans possible IDs, not a promise of 1,024
matches. Bound physical work separately and poll even while rejecting records.

1. Decode the existing full posting format, check offset lengths and apply the
   leaf's field predicate. A present term can have frequency zero. Malformed
   input is an error, never a successful short read.
2. OR the masks to obtain candidate IDs. A document appears once, with all
   matching branches available to the scorer, including repeated terms.
3. Follow the active child order of the ordinary flat union. When a child ends,
   the last active child takes its slot. Apply each such transition **after**
   the child's last accepted posting, even if that document is deleted or
   cannot win. Floating-point addition makes the order observable.

For 20 leaves the masks and 32-bit frequencies cost at most 82.5 KiB per
active drain. Allocate once off the stack and reuse across windows. Keep
reader state proportional to the leaf count and cap the score filter's work
and space. The existing document pages supply the live bits. Do not retain
decoded postings or query answers in the index.

## The first ranked consumer

The final chain must prove a direct RAM index, built-in BM25STD scorer and
score sorter. Require unit weights, unit document scores, representable
document lengths and finite, valid scoring statistics. In particular, the
ordinary scorer can discard a document and decrement the total when its score
is `RS_SCORE_FILTEROUT`. Decline the plan unless all visible rows are known
to survive scoring. A score in the reply needs the numeric value. A score
explanation or a downstream use of the hit tree needs more. Keep those plans,
unsupported scorers, disk, profiling, resumable requests and unsupported slot
or expiry checks on the ordinary path. Keep the existing pager and compatible
final loader.

The root owns visibility and the hit total. Intersect candidate IDs with the
live rows in the four aligned document pages. Honor the query's visibility
limit, pending deletions, expiration and slot checks. A live bit by itself
cannot prove these. If a check becomes necessary during the drain, use the
ordinary check on the affected candidates. Never restart a consumed source.

Any summary used to prove that a check is unnecessary belongs to the document
page store. Keep it conservative through inserts, replacements, removals,
expiration changes and restore. Expiration can change under shared access.
Use the same synchronization guarantees as the underlying row flags.

The sorter owns the page and its tie rules. Score every visible document until
the heap fills. Admit winners through the existing ownership and memory checks.
After that, count every visible match but score only the candidates that can
still compete. For example, if positions 2, 5 and 9 are visible and only 5
can win, the total grows by three and the scorer visits 5. Threshold reads
that skip matches would lose two hits.

For unit weights and document scores a term's BM25STD fraction is bounded by
the saturation factor. Combine conservative upper bounds for the terms
present, allowing for floating-point rounding. Reject only **strictly below**
a filled heap's floor. Keep ties, unknown bounds and unfinished decisions
when the filter's budget runs out. Evaluate retained scores with the ordinary
scorer's arithmetic, term order and statistics.

## Stopping inside a batch

Check the request limits while decoding and at bounded processing intervals.
While filling the heap, commit one visible document at a time. A memory stop
can replace the root's next operation even when the policy lets the sorter
drain its current rows. Observe that change before admitting another row.
After the heap fills, commit a count together with all competitive rows from
the same bounded prefix. Preserve the first-read synchronization point,
response policy, warnings and the existing single suspension and unlock.

## Migration and alternatives

A mandatory array of full results would copy positions and aggregate children
for consumers that need only IDs. A second query planner reading the syntax
tree would have to repeat optimization and field filtering. A cross-request
cache would add invalidation and retained memory. None is needed here.

Migrate callers by the data and lifecycle they require. Extend the same read
contract to other encodings, operators and consumers as each gains parity
tests. Keep the one-result implementation for borrowing and selective probes.
Retire the compatibility adapter only when callers can express every required
result and resume guarantee through the new interface.
