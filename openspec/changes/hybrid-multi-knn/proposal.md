# Weighted fusion across dense vector fields

A product index stores title, image and description embeddings. An application needs a single top ten drawn from the union of three KNN result sets. Today it issues separate queries and combines them itself.

Allow a counted FT.HYBRID with two through ten dense KNN clauses, no text clause, and either existing fusion method. Preserve RRF as the default when COMBINE is omitted.

```text
FT.HYBRID products 3
  VSIM @title_vec $title KNN 2 K 100
  VSIM @image_vec $image KNN 2 K 100
  VSIM @description_vec $description KNN 2 K 100
  COMBINE LINEAR 5 WEIGHTS 3 0.5 0.3 0.2
  LIMIT 0 10
  PARAMS 6 title <title-blob> image <image-blob> description <description-blob>
```

Each child uses the existing VSIM KNN grammar, including the default KNN when KNN is omitted, its own KNN options, optional FILTER, and optional YIELD_SCORE_AS. Explicit score aliases must be unique across all VSIM clauses and COMBINE in the vector-only form. Each child resolves its own parameter references from the shared PARAMS.

RRF combines ranks across the returned lists. It supports CONSTANT and WINDOW, with equal contributions by default. Following Joan’s proposed WEIGHTS syntax, explicit positional weights can scale each rank contribution. For example, COMBINE RRF 5 WEIGHTS 3 2 1 1 doubles the first list’s contribution. Keep the existing two-input LINEAR ALPHA/BETA form for legacy requests; use WEIGHTS for the vector-only LINEAR form. Preserve each method’s existing WINDOW behavior.

With LINEAR, each child supplies its existing metric-normalized VSIM score for each document it returns. Multiply that score by its positional weight and sum across children. A missing hit contributes zero. Normalized scores of 0.8, absent, and 0.5 produce a final score of 0.5 in this example. A document outside every child's top K is absent. The final LIMIT applies after fusion.

Joan’s [multi-arm PR](https://github.com/RediSearch/RediSearch/pull/12551) supports text, one dense arm and one sparse arm. This use case requires separate identities for several dense children. Preserve the original SEARCH plus VSIM syntax and wire format. Use the counted request for the new shape and propagate an unsupported-shard error during mixed-version operation.

## Implementation and acceptance criteria

- Bound the count before allocating requests on the main thread. Each VSIM owns its field, vector parameter, K, filter, normalization, and weight. Reject a count or weight mismatch.
- Use clause position to identify a child throughout dispatch, per-child KNN reduction, shard cursor mapping, warning attribution, profiling, and score explanations. Preserve existing ownership and timeout recovery at every worker count.
- Verify three dense FLAT fields against an independent weighted-score oracle and compare default and weighted RRF against independently fused per-child ranks on standalone and three shards. Include overlapping and disjoint neighbors, missing fields, and clause permutations with their corresponding weights.
- Verify two and ten children, rejection of eleven, and legacy SEARCH plus VSIM. Run with one and multiple workers. Check cleanup on partial dispatch, late cursor publication, strict timeout, and disconnect.
- Benchmark three and ten children under concurrent load, recording throughput, latency and peak memory.
