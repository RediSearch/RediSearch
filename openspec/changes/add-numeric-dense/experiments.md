# Numeric filter experiments

The experiments tested two independent choices. Where should we read
candidate values, and how much of the HNSW graph should a filtered batch
explore? Keeping these choices separate lets a future sorting-vector
implementation reuse the same resolved predicate and VecSim interface.

These are historical measurements from local prototypes. They do not
measure the runtime overhead of this provider abstraction or predict
production performance. SORTABLE was an experimental reader.

## Common workload

The first 100,000 HASH documents from the random-range-100-angular-filters
dataset used FLOAT32 cosine vectors with 100 dimensions, HNSW M of 64 and
construction EF of 512. Insertion was synchronous with no frontend buffer.
Numeric compression was disabled. Seed 20500 selected 400 single ranges,
400 two-field conjunctions and 400 same-field disjunctions. The client
requested the top 25, sorted by distance, with 100 readers and six workers.
We pinned the search policy throughout. AUTO tuning remains a separate task.

## Filtering and graph exploration

An early prototype used the matching candidates to fill the EF heap. Rare
filters could force a very long traversal. Four matched read-only rounds
produced these results.

| Policy | Postings QPS | SORTABLE QPS | DENSE QPS | Recall@25 for postings / SORTABLE / DENSE |
| --- | ---: | ---: | ---: | --- |
| ADHOC_BF | 343 | 483 | 675 | 100 / 100 / 100% |
| BATCHES, EF 512 | 324 | 124 | 142 | 99.72 / 99.98 / 99.98% |

The fixed-EF comparison also changed recall. A second prototype tracked
exploration distance independently of admission to the matching heap.
The overnight study below used that separate traversal change. The
reviewed VecSim layer still counts matches toward EF. Its performance
cannot be inferred from the overnight numbers alone.

## Writes at comparable recall

The overnight BATCHES study used EF 512 for postings and 704 for the two
callback readers, giving about 99.7% recall. Each reader had its own
index. Each cell aggregates six 20-second runs, with median throughput
and pooled latency percentiles. Open-loop HSETs updated both numeric
fields while keeping the live document count fixed.

| Reader | Read-only QPS | QPS with 40 writes/s | Search p95 | Write p99 | Recall@25 with writes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Postings | 411 | 241 | 699 ms | 613 ms | 99.65–99.69% |
| SORTABLE | 436 | 296 | 704 ms | 580 ms | 99.72–99.74% |
| DENSE | 464 | 342 | 570 ms | 415 ms | 99.73–99.74% |

Both latency columns use 40 writes/s. Recall bounds allow for updates
overlapping the query. In a separate instrumented comparison, the main
thread waited for the index write lock during 90%, 81% and 74% of measured
time respectively. This measures the index lock. We did not measure
unrelated command latency or time holding VecSim's internal locks.

## Isolating the value lookup

A single shared index maintained both representations. Bypassing the
document table through a temporary array of sorting-vector handles left
most of the end-to-end difference in place. In five matched rounds at
40 writes/s DENSE with an added visibility lookup still beat SORTABLE
with that bypass on both QPS and write p99.

Four AND queries had only 5, 9, 15 and 17 possible results. Each callback
visited 100,000 labels. Over 24 paired single-client observations with
no writes, bypassing the document table saved a median 19 ms of read-lock
time. Adding a lookup to DENSE cost 17 ms. A further 32 ms separated
the bypassed sorting vector from direct DENSE. These timings describe
the extreme queries only. Cache locality and value decoding were not
measured separately.

## Cost of keeping a second representation

With two numeric fields, DENSE initially added 1.56 MiB over postings
and SORTABLE added 7.63 MiB. After the overnight sequence of updates,
the maximum document ID was 485,800. The gaps reached 7.36 MiB and
7.63 MiB respectively with 100,000 live documents. These are differences
in reported index memory and can include graph and posting changes.
One survivor retains its chunk, and the directory retains its high-water
mark. A user who already maintains SORTABLE pays additional memory for
DENSE. Revisit that trade-off as the sorting-vector layout evolves.
