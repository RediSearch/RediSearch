# A NESTED field as one range tree over composite keys

**Status.** Draft RAM implementation behind the experimental NESTED feature gate. The immediate use case is a document with many observations, each with a metric name, a period and a numeric value; a search should find documents with a given metric in a given period above a threshold, and several such predicates intersect at document scope.

## Query semantics

Suppose document 7 has observations (temperature, day, 18) and (humidity, day, 80). A temperature/day threshold above 30 must exclude document 7. One record is indexed per observation, with the parent document ID. Several observations matching the same group yield the document once. Independent groups on temperature and humidity can match different observations of one document. The representation answers existential predicates; returning element identities would need an element identifier.

The command surface accepts one to three TAG levels followed by a TAG or NUMERIC terminal.

## Storage: the numeric range tree, keyed by a packed tuple

A NESTED field owns one `RangeTree<TupleKey>`: the same adaptive range tree a NUMERIC field uses (`numeric_range_tree`), made generic over its key. The key is one fixed-width, order-preserving packed byte string per element, one slot per level in `INDEX` order, so comparing two keys is comparing their bytes, like a multi-column index key:

* a TAG slot is the value's ordinal in that level's dictionary, 4 bytes big-endian;
* a NUMERIC slot is the number, 8 bytes big-endian, every bit flipped for a negative number and only the sign bit otherwise.

A key takes at most 20 bytes (three TAG slots and a NUMERIC one, or four TAG slots for a TAG terminal) and is held right-aligned in 160 bits, so a comparison is an integer comparison. The tree treats keys as opaque: median, cardinality hashing, node bounds and leaf filters all work on the packed key.

* **Dictionaries.** Each TAG level has its own dictionary from normalized tag value to ordinal. Ordinals start at 1, are handed out in increasing order and are never reused: a suspended reader filters by the ordinals its query resolved, so reuse could make it return another value's records. A value leaves its dictionary when garbage collection removes its last record. A document that would need an ordinal past `u32::MAX` on some level fails to index, counted with the index's indexing failures.
* **Leaves** are ordinary inverted indexes in document order. A record is a numeric record of the NUMERIC slot's value (header, delta, value, byte for byte what the numeric codec writes) followed by the TAG ordinals as varints, with the slot layout packed into the low bits of the first one, so it rebuilds its packed key without the schema. Labels share leaves: a sparse catalog does not pay a tree per label path. The numeric codecs and the `NumericIndex` enum are untouched; the tuple codec is a separate encoder.
* **Results.** A numeric result's payload holds the value and, for a tuple record, the packed key (24 opaque bytes; the payload stays within the result's existing size). Consumers decode only the slot they need through the field's schema: `$as` takes the value. Unions and field-mask checks never see the key.
* **Splitting** is the numeric tree's: by HyperLogLog cardinality of whole keys and by size, at the median key. A median equal to the leaf minimum moves to the packed key plus one: one ULP up on the NUMERIC slot, carrying into the slot before past its largest encoding.
* **Deletes** are tombstones, as for every index: retiring a document only marks its ID gone. The fork and thread GC policies collect a NESTED tree node by node with the generic scan and apply of the numeric tree. The scan also counts dead records per TAG prefix, so the apply takes them off the dictionaries and the table of routing paths (`terminals` in `FT.INFO`). The numeric scanner and its wire stream are unchanged.
* **Persistence.** RDB stores the definition only; reload rebuilds the tree by reindexing.

## Queries

A group is planned into branches (disjunctive normal form). Each branch resolves its condition on every TAG level, a value list, prefix, negation or nothing, to a set of ordinals through that level's dictionary, and a NUMERIC range to a range of the slot's encoding. Constrained TAG levels must lead: a condition on a later level with an earlier one left open (any metric, a given period) has no key range and is rejected, telling the user to put the constrained attribute first in `INDEX` or to combine the attributes into one TAG. The leading sets expand into packed key ranges, one per combination of their ordinals, up to 4096 per branch (more is an error too). A range on the number behind an open TAG level is checked record by record within those ranges. The ranges of all branches are merged and looked up in the tree; each leaf is read once by the numeric leaf iterator, through the record check unless an exact range covers the leaf whole, and the leaves are combined by the numeric union. Skip-to, revision-based revalidation of suspended readers and `FT.PROFILE` come from the numeric code.

`$as` on a group loads the matched record's value through the same index-load decorator a NUMERIC clause uses. When several observations of a document match, the value of the first one the iterator meets is returned.
