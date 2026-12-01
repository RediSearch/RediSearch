# A NESTED field as one range tree over composite keys

**Status.** Draft RAM implementation behind the experimental NESTED feature gate. The immediate use case is a document with many observations, each with a metric name, a period and a numeric value; a search should find documents with a given metric in a given period above a threshold, and several such predicates intersect at document scope.

## Query semantics

Suppose document 7 has observations (temperature, day, 18) and (humidity, day, 80). A temperature/day threshold above 30 must exclude document 7. One record is indexed per observation, with the parent document ID. Several observations matching the same group yield the document once. Independent groups on temperature and humidity can match different observations of one document. The representation answers existential predicates; returning element identities would need an element identifier.

The command surface accepts one to three TAG levels followed by a TAG or NUMERIC terminal.

## Storage: the numeric range tree, keyed by a composite tuple

A NESTED field owns one `RangeTree<TupleKey>`: the same adaptive range tree a NUMERIC field uses (`numeric_range_tree`), made generic over its key. The key is `(o1, [o2, [o3,]] value)`, one `u32` ordinal per TAG level, compared level by level and then by value, like a multi-column index key. A TAG terminal is one more level, with value `0`.

* **Dictionaries.** Each level has its own dictionary from normalized tag value to ordinal. Ordinals start at 1 (an unused trailing level holds 0), are handed out in increasing order and are never reused: a suspended reader filters by the ordinals its query resolved, so reuse could make it return another value's records. A value leaves its dictionary when garbage collection removes its last record.
* **Leaves** are ordinary inverted indexes in document-ID order. A record is a numeric record (header, delta, value, byte for byte what the numeric codec writes) followed by the used ordinals as varints, the level count packed into the low bits of the first one. Labels share leaves: a sparse catalog does not pay a tree per label path. The numeric codecs and the `NumericIndex` enum are untouched; the tuple codec is a separate encoder.
* **Splitting** is the numeric tree's: by HyperLogLog cardinality of whole keys (levels and value) and by size, at the median key. A median equal to the leaf minimum moves up one ULP of the value; only a value of `+inf` carries into the last used level (its ordinal plus one, value reset to `-inf`).
* **Deletes** are tombstones, as for every index: retiring a document only marks its ID gone. The fork and thread GC policies collect a NESTED tree node by node with the generic scan and apply of the numeric tree. The scan also counts dead records per key prefix, so the apply takes them off the dictionaries and the table of routing paths (`terminals` in `FT.INFO`). The numeric scanner and its wire stream are unchanged.
* **Persistence.** RDB stores the definition only; reload rebuilds the tree by reindexing.

## Queries

A group is planned into branches (disjunctive normal form). Each branch resolves its condition on every level, a value list, prefix, negation or nothing, to a set of ordinals through that level's dictionary. Its leading levels with a set expand into key ranges, one per combination of their ordinals: fixing the leading levels is one contiguous range; a condition only on a later level, a list, a prefix or a negation becomes several ranges or a record check. The ranges of all branches are merged and looked up in the tree; each leaf is read once by the numeric leaf iterator, through a filter checking every level and the value unless an exact range covers the leaf whole, and the leaves are combined by the numeric union. Skip-to, revision-based revalidation of suspended readers and `FT.PROFILE` come from the numeric code.

`$as` on a group loads the matched record's value through the same index-load decorator a NUMERIC clause uses. When several observations of a document match, the value of the first one the iterator meets is returned.
