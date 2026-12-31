# Implementation plan

[Design](design.md) · [Behavior requirements](specs/query-execution/spec.md)

1. [x] **Design.** Define the read contract, selection rules, ownership,
   stop behavior and migration path.
2. [x] **Iterator API.** Add bounded ID reads to Rust iterators, the scalar
   adapter, type-erased forwarding and a native ID list implementation.
   Compare capacities one and many with ordinary reads. Mix reads, seeks,
   rewind, exact-capacity EOF and partial errors.
3. [x] **Text batches.** Read the full posting format into bounded windows.
   Compare IDs, term frequencies and contributor order with scalar leaves
   and flat unions across block boundaries, sparse gaps, field filters,
   zero frequencies, simultaneous exhaustion and malformed data.
4. [x] **Exact collection.** Bind the evaluated tree to an eligible score
   sorter. Reuse document visibility, admission, stop and yield behavior.
   Prove selection and fallback separately. Compare totals, ordered keys
   and exact scores, including ties, deletes, expiration and memory stops.
5. [x] **Competitive scoring.** Add a bounded mask filter and compare
   rejections with exhaustive scoring.

## Release comparison

Record results against the exact revision under review in the final pull
request. Measure the complete stack and its parent with the same release
flags, requests and count policy. Include small searches, unsupported
shapes and memory as controls.
