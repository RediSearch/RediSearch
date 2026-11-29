# A shared ordered index for typed tuples

**Status.** Proposal with an executable Rust storage prototype. The immediate use case is a document with many observations, each containing a metric name, a period, and a numeric value. A search should find documents with a particular metric in a particular period above a threshold. Several such predicates can be intersected at document scope. A single physical index per tuple definition can serve different combinations of component types without allocating a distinct numeric range tree for every tag path.

## Query semantics

Suppose document 7 has observations (temperature, day, 18) and (humidity, day, 80). A temperature/day threshold above 30 must exclude document 7. Insert one complete tuple per observation, with the parent document ID. Several observations matching the same clause yield the document once. Independent clauses on temperature and humidity can then match different observations in that document. This representation answers existential predicates. Returning element identities or counting repeated observations would require storing an element identifier.

A schema is an ordered sequence of TAG and NUMERIC components. Each component has one type and each row supplies one scalar per component. The prototype accepts any nonempty sequence. A first engine integration could expose only TAG prefixes followed by one NUMERIC field until demand and benchmarks justify more shapes. Moving a number earlier in the schema requires no storage-format change. Choosing which predicates a planner can accelerate remains a separate decision.

## Storage and interval lookup

The Rust prototype in [ordered_tuple_index](../../src/redisearch_rs/ordered_tuple_index/src/lib.rs) keeps a B-tree of (encoded tuple, document ID). Each distinct pair appears once. Entries share one tree, but this baseline allocates a complete encoded key per entry. Prefix compression and metric interning are possible follow-ups with different memory and prefix-search tradeoffs.

* TAG uses normalized bytes from the caller. A zero byte is escaped as 00 FF and the component ends with 00 00. Empty tags, embedded zeros, and strings that prefix another string are distinguishable.
* NUMERIC uses an order-preserving big-endian binary64 encoding. Normalize signed zero, reject NaN, and preserve infinities. Flip the sign bit of nonnegative values and invert all bits of negative values. Comparing keys then compares each component according to its schema.
* The lookup accepts equality on zero or more leading components and optional lower and upper bounds on the next component. Remaining components can take any value. An inclusive upper bound ends immediately after the entire encoded prefix for that bound, including every possible suffix and document ID. Empty intervals yield no results. A missing successor means the end of key space.
* For (metric, period, value), a metric/period threshold is a single interval. A value-only predicate spans many disjoint intervals. A production planner must choose a fallback or reject unsupported shapes explicitly. Mapping such a query to one narrow interval would lose matches.

## Interaction with the query engine

Regular numeric indexes route by value, retain doc-ID order inside each posting list, and merge selected readers. The tuple B-tree emits key order. The prototype resolves this difference by inserting matching IDs into a second B-tree. For N indexed pairs, K visited pairs and D matching documents, this costs a seek, a scan of K entries, and up to O(K log(D+1)) work and O(D) temporary space to collect IDs. The caller gets ascending IDs. Broad ranges incur that cost before returning the first result.

For an engine experiment, adapt the resulting ID set to read and skip-to operations. Track matched entries, unique documents, temporary bytes and time to first result. Enforce memory and timeout limits while collecting. If materialization dominates, evaluate tuple-range blocks with doc-ID-ordered postings and the existing union iterator. That alternative needs boundary filtering on full tuples and revalidation when blocks split. It is a separate implementation decision.

## Integration work before exposing a command

1. Define the tuple schema on the nested group and translate an eligible conjunction into a single interval. Keep existing tag normalization and numeric input rules. Specify behavior for missing fields, partial observations, and multivalued subpaths. Validate every observation before publishing any part of a document update.
2. Ensure deletion, replacement, and expiration hide old IDs immediately. Select a reclamation strategy for stale entries. Define field ownership across suspended queries and GC, and test delete/reinsert while a cursor is parked. Record schema metadata for reload and rebuild from source documents before serving the index.
3. For screening, filtering and sorting may use different metric/period pairs. An index that maps (metric, period, value) to documents does not directly retrieve a chosen value for a known document. Evaluate a per-document keyed projection for ranking, and specify missing sort keys, ties, and multiple values for the same pair. Verify both the exact count and ordered page.
4. Profile memory per tuple, per-document projection, result materialization, and update cost separately. The prototype has no Redis command surface or persisted data format.

## Alternatives and decision test

The [tag-routing proposal](https://github.com/RediSearch/RediSearch/pull/12451) supports multiple TAG levels and a TAG or NUMERIC terminal. It can serve the same metric/period range with a numeric tree per occupied path. That reuses numeric postings and readers, and the path encodes the tags implicitly. The shared tree may amortize overhead across sparse paths, but pays for encoded keys and document-ID collection. The [element-position proposal](https://github.com/RediSearch/RediSearch/pull/12393) records where fields occur and verifies predicates on candidate elements. It can answer combinations without committing to a tuple order.

Benchmark at fixed observation count, varying the number and skew of distinct metric/period pairs. Compare the shared tree with per-path numeric trees and a wide-field baseline. Include a selective range, a broad range intersected with a selective entity filter, multiple periods intersected at document scope, and a value-only control. Use identical sort-key access and verify exact counts and ordered pages against a brute-force oracle. Report ingest and replacement throughput, resident bytes, temporary query memory, time to first result, and p50/p95 under concurrency. These are proposed experiments. This PR makes no relative performance claim.
