# NESTED fields: a multi-level index on JSON arrays and objects (TAG + NUMERIC)

Status: in progress, landing as a stack of PRs (§7). The first PR adds this document and the
routing layer, the `compound_index` crate.

This is the design behind the NESTED field type. The user-facing contract (syntax, errors,
output) is the product requirements document; this document describes how it is built. Where
they disagree, the requirements win and this document is fixed.

Scope: TAG and NUMERIC attributes only, JSON documents only, RAM mode. §4 sketches how Flex
could be supported later. There is no `ENABLE_UNSTABLE_FEATURES` gate: NESTED is a new field
type, and nothing changes for an index without one.

---

## 1. What it is

A NESTED field indexes each **element** of a JSON array, or each member of a JSON object, as
one unit, so that a query can require several conditions to hold on the same element. Its
sub-fields are routing levels, in the order they are listed, and each sub-field's type decides
what the level below it looks like:

```
$.items[*] AS items NESTED 3  $.color AS color TAG  $.size AS size TAG  $.price AS price NUMERIC

color   TAG      → TrieMap: value → child
size    TAG      → TrieMap: value → child
price   NUMERIC  → NumericRangeTree → leaves → postings (docId, value)
```

Every element follows exactly one path from the root to a terminal, and its doc id is posted at
that terminal. A doc id in a terminal therefore means "this doc has an element with exactly
these values on every level above". That makes the pairing correct by construction, whichever
levels the query fixes.

### Running example

```json
items:C1  {"items":[{"color":"red","size":"M","price":20},{"color":"blue","size":"L","price":90}]}
items:C2  {"items":[{"color":"red","size":"L","price":45}]}
items:C3  {"items":[{"color":"red","size":"M","price":35},{"color":"red","size":"M","price":15}]}
items:C4  {"items":[{"color":"blue","size":"M","price":25}]}
```

Doc ids 1 to 4. The index contents:

```
color
 ├─ "red"
 │   └─ size
 │       ├─ "M" → price tree: (d1,20) (d3,35) (d3,15)      ← d3 twice: two red/M elements
 │       └─ "L" → price tree: (d2,45)
 └─ "blue"
     └─ size
         ├─ "L" → price tree: (d1,90)
         └─ "M" → price tree: (d4,25)
```

`@items:( @color:{red} @size:{L} @price:[(40 +inf] )` → one terminal (red → L), range read →
{d2}. With today's flat indexes (`color` TAG, `size` TAG, `price` NUMERIC over `[*]`) the same
conditions give red {1,2,3} ∩ L {1,2} ∩ price>40 {1,2} = **{d1, d2}**. d1 matches through its
*blue* L item priced 90, because flat postings only share the doc id.

---

## 2. Creating the index

### Syntax

```
<path> AS <name> NESTED <n> <sub-field> ...

<sub-field> := { <relative-path> | KEY } AS <sub-name> { TAG [CASESENSITIVE] | NUMERIC }
```

The sub-fields route in the order they are listed. There is no separate clause to choose the
order: a user who wants another order lists the sub-fields in it.

An array of objects, routing on color then size, a price range at the terminal:

```
FT.CREATE idx:orders ON JSON PREFIX 1 order: SCHEMA
  $.items[*] AS items NESTED 3
    $.color AS color TAG
    $.size  AS size  TAG CASESENSITIVE
    $.price AS price NUMERIC
```

An object of members, routing on the member name. `KEY` is the member's name and `$` its value:

```
FT.CREATE idx:companies ON JSON PREFIX 1 company: SCHEMA
  $.metrics AS metrics NESTED 2
    KEY AS label TAG
    $   AS value NUMERIC
```

### Element sources

- **Array of objects**: the field path is `$.items[*]` or `$.items`. Each array item is one
  element. A single object that is not in an array is one element.
- **Object of members** (a `KEY` sub-field): the field path names an object. Each member is one
  element: `KEY` takes the member's name, and the other sub-fields' paths are evaluated on the
  member's value, which may be a scalar (so `$` is the value itself).

### Rules checked at `FT.CREATE`

Errors start with `Bad NESTED definition:` and name the rule broken.

| Rule | Why |
|---|---|
| `<n>` is 2 to 4 sub-fields: up to `MAX_LEVELS` (3, a constant of the `compound_index` crate) TAG sub-fields, then one last sub-field, TAG or NUMERIC | Bounds recursion and planner fan-out |
| Every sub-field but the last is TAG. A NUMERIC sub-field must be last, so there is at most one | A TAG level is an equality map with stable children. A NUMERIC level would need range nodes that own subtrees and redistribute them on a split, and nothing below it stores its value to split or filter on (see "Numeric attributes" below) |
| The last sub-field is NUMERIC (range tree) or TAG (posting list per value) | These are the two terminal kinds |
| A sub-field's source is a path starting with `$`, relative to the element, or `KEY` | Sub-paths are compiled once and evaluated per element |
| At most one `KEY` sub-field. It must be TAG and may sit at any level | A member has one name |
| The only sub-field option is `CASESENSITIVE` on TAG, and the field itself takes none. An option of another field type after a sub-field (`SEPARATOR`, `SORTABLE`, `NOINDEX`, `INDEXMISSING`, `INDEXEMPTY`, `WITHSUFFIXTRIE`, ...) is rejected by name; any other word there reads as the next sub-field or field and fails as one | A separator splits one string into several tags, which gives an element several values on one level: the cross product of §3, "Limits and costs". The other options keep ingest and GC simple |
| A NESTED field counts as **one** field toward the schema's field limit | Many attributes per entity is the reason the feature exists |
| Not supported `ON HASH` | A hash field is a single flat value, with no arrays or objects to hold elements |

`FT.ALTER ... SCHEMA ADD` accepts a NESTED field and indexes existing documents in the
background, as for any added field. Changing an existing field's sub-fields is not supported
(drop and recreate the index).

### Numeric attributes: only the terminal

The full `NumericRangeTree`, with ranges that split as data arrives and exact filtering of
partial leaves, exists only at the **terminal**. Its leaves are posting lists of
`(docId, value)`, and each entry carries the value the tree splits and filters on. A routing
level has no such value below it: its children own whole subtrees, and nothing under them stores
the routing level's value, so a numeric routing level could neither redistribute elements on a
split nor filter a range that cuts one of its children.

So a field routes on tags and puts its one numeric attribute last, as in `color, size, price`
or the keyed `(label, value)` case. To also narrow by a second number, such as a year, store a
label for the range it falls in (`"year_band": "2022-2023"`) and route on it as a TAG:
`@year_band:{2022-2023 | 2024-2025}`. The application picks the bands, and a query names whole
bands, which is all a fixed-boundary numeric level could offer.

Ways to support a second numeric attribute later:

1. **An adaptive numeric routing level**: a range tree whose leaves own subtrees. Every terminal
   entry also stores the routing level's value (8 more bytes per element per numeric routing
   level). A split rebuilds the two halves of the subtree from those values, and a range that
   cuts a leaf is filtered on them. This needs a reader that filters on two values.
2. **A filter attribute**: store the value in terminal entries without routing on it. Ranges on
   it are exact and need no splits, but a query narrowing only by it still reads every terminal.

### Code

- `src/field_spec.h`: add `INDEXFLD_T_NESTED = 0x80`, extend `INDEXTYPE_TO_POS` and
  `INDEXFLD_NUM_TYPES`, and add a `nestedOpts` member. `FieldSpec.types` is an 8-bit bitfield,
  so 0x80 is its last free bit: the next field type after this one has to widen it.
  ```c
  struct {
    struct NestedDef *def;                    // up to 4 NestedSubFields, each a name, a
                                                // source (a compiled path, or KEY), a type and
                                                // CASESENSITIVE; listed order is routing order,
                                                // the terminal last
    struct CompoundFieldIndex *compoundIndex;   // Rust-owned, opaque to C
  } nestedOpts;
  ```
  The definition lives behind a pointer so `FieldSpec` does not grow for other field types.
  Sub-fields are **not** `FieldSpec`s. They get no field bit, no field index and no top-level
  name. They are only reachable inside `@items:( ... )` and the bracket shorthand (§5).
- `src/spec.c`: `parseFieldSpec` gets an `AC_AdvanceIfMatch(ac, SPEC_NESTED_STR)` branch that
  reads the `<n>` sub-fields. Paths are compiled once with `japi->pathParse`. `NESTED` also
  ends the options of the field before it, as every other type keyword does.
- The FFI crate `c_entrypoint/compound_field_index_ffi` builds the index from the number of
  routing levels and the terminal kind, and takes a document's elements as `NestedRows`.
- `FT.INFO` lists the field with `type: NESTED`, its `sub_fields` (`identifier`, `attribute`,
  `type`, `case_sensitive`) in routing order, and `terminals`, the number of distinct routing
  paths on the shard. `num_records` counts elements. Obfuscated output hides sub-field names.

---

## 3. Indexing the data

### Data structure

The index has two layers:

- **The routing layer**: the `compound_index` crate
  ([lib.rs](../../src/redisearch_rs/compound_index/src/lib.rs)), added by the first PR.
  `CompoundIndex<T>` holds the routing levels and owns one terminal of type `T` per distinct
  path. It knows nothing about what a terminal stores. It provides:
  - the routing levels, each a `TagLevel`: a TrieMap per node;
  - `get_or_insert_with(path, init)`, which returns `&mut T`, creating the path and its
    terminal if the path is new. It cannot fail. This is the first half of **route, then
    post**: the index routes an element to its terminal and the caller posts the doc id there,
    so the routing layer never handles doc ids;
  - `collect_terminals(constraints, max_terminals, timeout)`, the planner's walk (§5), which
    fails instead of truncating past `max_terminals`, and stops when the query times out.

  Removing terminals comes with GC (fifth PR), which removes each emptied terminal by its path.
- **The terminals** (second PR), reusing existing structures unchanged:
  ```rust
  enum Terminal {
      /// Last sub-field NUMERIC: an ordinary range tree.
      Numeric(NumericRangeTree),
      /// Last sub-field TAG: one doc-id posting list per value, as a TAG field's index.
      Tag(TagIndex<InMemoryMode>),
  }
  ```
  `Terminal` owns the post half of route, then post: one method adds a doc id with the element's
  terminal value to whichever structure it wraps, and ingest (§3) calls it on the `&mut Terminal`
  that `get_or_insert_with` returns.
  Each terminal is read by the iterators that exist today, which keeps the query side cheap.
  The per-terminal stats the planner needs (`unique_docs`, `entries`) come from these structures.

Keeping the routing layer generic over `T` is also what makes the Flex design in §4 possible: only
the terminal type changes.

### Main types of the routing layer

Every tag value is valid on every level, so neither a write nor a query has anything to reject
in the routing layer. The only errors are a bad list of levels at creation and, for a walk, its
terminal bound and the query timeout.

Public types, used by the later PRs:

- **`CompoundIndex<T>`**: the tree. It holds the routing levels, one root node, and a terminal of
  type `T` at the end of each distinct path. It is generic over `T` so the routing logic does not
  depend on how postings are stored: a range tree or tag postings in RAM (second PR), postings on
  disk for Flex (§4).
- **`TagLevel`**: one routing level, fixed at creation in listed order. Each node keeps its
  children keyed by exact value in a `TrieMap`, the structure the TAG index uses.
- **A path** is one tag value (`&[u8]`) per level. Ingest builds it from an element's attributes,
  already normalised (case folding). A path of another length is a caller's bug and panics: C
  builds one value per level, and the FFI checks the rows it receives.
- **`Constraint`**: what a query asks of one level: `Any`, `TagIn`, `TagNotIn` or `TagPrefix`. The
  planner (fourth PR) turns `@items:( ... )` into one `Constraint` per level (§5, step 1). The
  terminal attribute's own condition, such as a price range, is not a `Constraint`: the terminal
  applies it.
- **`TagSet`**: the values of `TagIn` and `TagNotIn`, sorted and without repeats by
  construction, so the walk looks each value up once and binary-searches a negation.
- **The walk's bounds**: `max_terminals` bounds how many terminals it returns, so the number of
  iterators the UNION opens. A `TimeoutChecker` (the `timeout` crate's trait, which query
  iterators already use) is checked on every child the walk considers, entered or not, so the
  query timeout bounds the work of a query that leaves a level open and matches little. Past
  either one, the walk fails rather than returning a truncated, wrong result. A NESTED group passes no
  terminal bound, so for it only the timeout applies.
- **`num_terminals`**: a running count of terminals, so `FT.INFO` reads it without a walk. It
  changes in exactly two places: +1 when an insert creates a path, −1 when GC (fifth PR) removes
  one.
- **Errors**: `SchemaError` (levels) and `CollectError` (the terminal bound and the timeout).

### Ingest path

A bad element rejects the whole document, so it is never half indexed. Every check is made on
all of the document's elements before the index is touched, and inserting a checked row cannot
fail.

1. **Load** (`json.c`, before the spec lock): the field's path returns the elements. For an
   array, each item is an element; for a `KEY` field, each member of the object is one, with the
   member's name as the `KEY` value. For each element, evaluate every compiled sub-path with
   `japi->getWithPath(element, subPath)`, check its type and normalise TAG values (case folding
   unless `CASESENSITIVE`; no separator split, see §2). That produces a row of
   `(value₁ ... valueₙ)` per element, kept in the `DocumentField` as `NestedRows` (a new
   `FLD_VAR_T_NESTED` variant). JSON values follow a top-level JSON field, as the rules
   below say.
2. **Preprocess** (`document.c`, `preprocessorMap[IXFLDPOS_NESTED]`): check the whole document
   with `NestedRows_Check`. A preprocessor failure drops the document before any
   of its fields is written, while by the time the indexer runs the fields before it are already
   written. The check reads only the rows and the definition, never the index, so it needs
   no lock. The rules, as in the requirements:

   | Input | Result |
   |---|---|
   | Element missing a sub-field, or `null` | element not indexed, so it never matches, not even a negation; the document is indexed |
   | Element not an object (without `KEY`), or the `KEY` path not an object | document rejected |
   | TAG value not a string or boolean, or holding a NUL byte | document rejected; booleans index as `"true"`/`"false"`, `""` indexes as an empty value |
   | NUMERIC value not a number | document rejected |
   | Sub-path yielding several values in one element | document rejected |

   A rejected document has none of its fields indexed and counts in `FT.INFO` index errors, with
   a message naming the sub-field, such as ``NESTED NUMERIC sub-field `price` must hold a
   number``. There is no cap on elements per document or on distinct values per level, as for
   multi-value fields today.
3. **Bulk add** (`IndexerBulkAdd`, new `case IXFLDPOS_NESTED`): under the spec write lock,
   `CompoundFieldIndex_IndexDocument` repeats the check and, for each row, calls
   `get_or_insert_with` on the routing values and inserts into the terminal. Its deltas feed
   `invertedSize`, `numRecords` and the block count, as a top-level field's do:
   - NUMERIC terminal: `NumericRangeTree::add(doc_id, value, is_multivalued = true, ...)`.
   - TAG terminal: append `doc_id` to that value's posting list, created with the
     `RAW_DOCID_ENCODING` setting a TAG field uses.
   - Rows are inserted in element order. A doc's rows can hit the same terminal several times
     (C3 above). That's the multi-value case the numeric tree already handles
     ([insert.rs](../../src/redisearch_rs/numeric_range_tree/src/tree/insert.rs)): the leaf gets
     `Index_HasMultiValue`, and the reader skips repeats (`read_skip_multi`). For TAG terminals,
     insert each `(terminal, value, doc_id)` only once per doc.
4. **Apply** (`IndexerBulkApply`): update stats along each touched path.

Doc ids are monotonic per terminal because every add or update of a document gets a new doc id.
This is the invariant every posting list in the codebase already relies on.

### Updates, deletes, GC

- An update is a delete followed by an add, as today. Old entries become garbage under the old doc
  id.
- GC: the scanner `index_gc/src/scanners/nested.rs` visits every terminal of every NESTED field
  and reuses the NUMERIC routines (per node of the terminal's tree) and the TAG ones (per value
  of its tag index, `TagIndex::scan_gc` and `apply_gc`). A delta names its terminal by its
  **path** (its tag value on each routing level), so the applying
  side finds the same terminal; the tree's or the value's unique id is checked as for a top-level
  field, so a delta never lands on a replacement.
  - Fork GC: the child sends, per field, a header and one delta per terminal with garbage; the
    parent applies each terminal's delta in write holds of at most 64 nodes or values.
  - Thread GC: under read holds, the posting lists that may hold a deleted document are copied,
    numeric ranges whole and tag values' dirty blocks only, as the top-level scanners copy
    theirs, and scanned without the lock. A hold's budget of `KEYS_PER_HOLD` counts the posting
    lists visited, and a terminal with more lists than that is walked across several holds,
    from the lists it held when its walk started. Deltas are applied in batches with the
    cycle's liveness source, so a last block that grew in between is rescanned. Each cycle takes
    one more read hold than before, to list the NESTED fields, even on a spec without one.
    Terminals are found one at a time, by seeking past the last one walked
    (`CompoundIndex::for_each_terminal_after`), and a tag terminal's walk resumes after the
    last value it visited, so no hold lists a whole field or terminal up front. A numeric
    terminal's walk does list its tree's nodes on its first hold, which the reshape check
    compares against; a tree has far fewer nodes than entries.
  - A numeric terminal's tree that changed shape since its walk started (its `revision_id`
    moved) may hold copies of gone entries in nodes the walk never saw, whether or not any
    delta of the walk landed. Once a field's deltas are applied, the thread cycle checks every
    numeric terminal it walked, under read holds of `KEYS_PER_HOLD` terminals, and keeps the
    deleted ids the new nodes span for its next cycle, as for a NUMERIC field; the fork parent
    needs no care, as its next cycle finds them through the doc table. A posting list
    whose copy fails to decode keeps the ids it spans, as for the other scanners.
  - Every terminal changed goes through `CompoundFieldIndex::collect_terminal`, which counts the
    records it loses and lists it. `CompoundFieldIndex::finish_collection`, run after a field's deltas
    under write holds of up to 64 terminals each, compacts the listed numeric terminals and
    drops the ones left without records (no range holds an entry, inner ranges included), with
    the routing nodes left without terminals, so a value no element uses any more doesn't leak
    a subtree. Only the terminals the collection reached are visited, and they stay listed until
    finished, so a cycle that fails before its finish leaves them to the next one, which
    finishes them even if nothing was deleted since.
  - `TagIndex::apply_gc` removes an emptied value through `TagIndex::remove_value`, which drops
    it from the suffix trie too, though NESTED terminals have no suffix trie.
- Freeing a terminal is safe for a query parked across a lock release because every iterator
  on a terminal holds a clone of that terminal's `AliveToken`, through `RangeSource::with_owner`
  or `TrieLookup::with_owner`. The terminal revokes it before freeing its postings. When
  a suspended iterator resumes, the token is checked before the terminal is touched, and a
  revoked one aborts the iterator, as a numeric tree's own reshape already does. Only the iterators of the dropped
  terminals abort: a parked cursor reads on from the terminals that remain, and loses only the
  results of terminals that no longer hold any. A numeric iterator also checks its tree's unique
  id, so a tree swapped in behind the same pointer aborts it too. As on a NUMERIC field, GC
  compacting a numeric terminal's tree reshapes it, which aborts the cursor's iterators on that
  terminal, losing its remaining live results.

### Limits and costs

- **Cross product**: if a multi-valued attribute were allowed (`"color": ["red","white"]`, or
  `"red,white"` with a `SEPARATOR`), one element would post under every combination. It is
  rejected at `FT.CREATE` (no `SEPARATOR`) and at ingest (a sub-path yielding more than one value
  rejects the document).
- **Memory**: a terminal costs about one range tree root, or one TrieMap entry plus one inverted
  index. Many sparse prefixes mean many small terminals, a fixed cost per distinct path at every
  level. `FT.INFO` reports `terminals`. There is no cap on distinct paths, as there is none on
  distinct TAG values: `FT.INFO` gives visibility without a new way for ingest to fail.

---

## 4. Persistence

### RDB

In RAM mode the RDB stores only the **spec** (`IndexSpec_RdbSave` → `FieldSpec_RdbSave`,
[spec.c](../../src/spec.c)). Inverted indexes and numeric trees are rebuilt after load by a full
rescan (`IndexSpec_ScanAndReindex`, [indexes.c](../../src/indexes.c)). The compound index follows
the same rule: only its definition is saved, and the tree is rebuilt by the rescan.

An index with a NESTED field saves at a new encoding version, `INDEX_NESTED_VERSION`: the
next free version on master when the write side lands, 34 (master is at 33, and no release has
shipped past 29). Older versions refuse to load it. An index
without a NESTED field keeps saving at the version it uses today, so nothing changes for it.
The block below is read only when `encver >= INDEX_NESTED_VERSION`. The field's `types` already
round-trips as an unsigned, so older loaders never see `INDEXFLD_T_NESTED`.

```
FieldSpec (existing header: name, path, types, options, sortIdx)
if types & NESTED:
  u64  nested_format        = 1
  u64  num_sub_fields                         (in routing order, terminal last)
  repeat: string name, u64 source (0 path, 1 KEY), [string path, if source is 0],
          u64 type, u64 case_sensitive
  only in an SST RDB of a disk index (see Flex below):
  u64  num_terminals
  repeat, in increasing order of id: u64 terminal_id, string routing value per level,
          [the TAG value counts, if the terminal is TAG]
  u64  next_terminal_id
```

The block starts with its own format number, so its layout can change later without another
index-wide bump. On load, re-run the §2 validation on the decoded definition (level types, the
terminal kind, at most one `KEY`), reject strings with an embedded NUL and a NESTED type bit
combined with another type or with `Dynamic` (they share the options union), and fail
`IndexSpec_RdbLoad` with `REDISMODULE_ERR` on any mismatch.

### Flex

On Flex the **nested structure stays in memory** (the routing levels and terminals), and only
the **posting lists** go to disk, in the engine's existing TAG and NUMERIC storage. The routing
layer and the planner's walk (§5) are unchanged. A NESTED field's path selects several elements,
so a disk JSON index accepts it as it accepts a multi-value TAG or NUMERIC path.

A disk index is not rescanned on load, so its SST RDB keeps every terminal's path and id after
the definition, and the next id. Each terminal gets its id from a counter per field when ingest
creates it. The counter only goes up and is saved, so no id is given out twice, even after the
garbage collector drops the terminal that held it. Terminals are saved in increasing order of id
and restored empty; the load rejects a path of the wrong depth, a path or id given twice, and a
saved counter below an id in use. A plain RDB, and an in-memory index, save no terminals.

How each part of the index is kept on disk:

| Part | In RAM | On disk |
| --- | --- | --- |
| Routing levels, terminals | the whole tree, ids, paths | nothing |
| NUMERIC terminal | its id only | its values, keyed by the terminal id |
| TAG terminal | the count of documents per value | one posting list per value, keyed by the routing values and the value, each followed by `0x00` |

Because `0x00` separates the parts of a TAG key, no value may hold it. The JSON loader already
rejects a NESTED TAG value holding `0x00`, in RAM and on disk alike, and the disk ingest checks
the routing values again.

Ingest runs in two steps around the document's disk batch. Staging checks the document as RAM
mode does, creates its terminals, and lays out the writes: each numeric terminal's values, and
each `(path, value)` TAG key once. The batch writes them, and after it commits, applying the
staged document counts each TAG value and adds the TAG postings to `numRecords`. A document
the checks reject changes nothing.

A query walks the tree in RAM as in §5, then opens a disk iterator per matched terminal: by id
for NUMERIC, by key and its count for each matched TAG value.

The fork GC never runs on a disk index. The disk index's compaction removes deleted postings
and reports them:

- **TAG.** Each value's removed postings come back with its key; the value's count goes down,
  and a terminal left without values is dropped.
- **NUMERIC.** Compaction reports a terminal left without values. After the cycle the disk GC
  takes the reported ids under the write lock and asks the disk index to free each one's
  storage without the lock, since that reads the disk. Then, under the lock again, it removes
  each freed terminal from RAM, unless a document wrote to it in between: that write re-created
  its storage, so the terminal stays. Which terminals were reported is not saved, so on load
  every numeric terminal is a candidate.

Staging creates terminals before the batch commits. If the batch is aborted, the TAG terminals
it created without values are dropped, and its NUMERIC terminals become candidates.

---

## 5. Query planning: from `@items:( ... )` to iterators

### Syntax and parsing

A **group** `@items:( @color:{red} @size:{M} @price:[-inf (30] )` matches a document when one
element satisfies everything inside it. Queries need DIALECT 2 or later.

- Inside a group: TAG values and prefixes, NUMERIC ranges, AND, OR, `-` (an element that does
  not match) and params. Text, fuzzy, `ismissing()`, `~` and groups inside groups are rejected.
  Any sub-field can be left out, and then matches any value.
- Outside, a group composes like any other clause in `FT.SEARCH` and `FT.AGGREGATE`, including
  `-@items:( ... )` for "no element matches", `~` and KNN prefilters.
- Grammar ([parser.y](../../src/query_parser/v2/parser.y)): today `modifier COLON text_expr`, with
  `text_expr ::= LP text_expr RP`, owns `@field:( ... )`. A group needs a full `expr` (tags and
  ranges) inside the parentheses, which is an LALR conflict. When the lexer emits a `MODIFIER`
  whose field resolves to NESTED, it emits `NESTED_MODIFIER` instead, and a new rule
  `expr ::= NESTED_MODIFIER COLON LP expr RP` takes it. While the inner `expr` is parsed, field
  lookups go to the field's sub-fields (a scope pushed on `QueryParseCtx`), so `@color` means
  `items.color`. Without a spec (coordinator-side parse), it falls back to text semantics, so
  the coordinator forwards the query unchanged and the shards parse it.
- AST: a new `QN_NESTED { const FieldSpec *fs; QueryNode *inner; }`. Inner leaves are the
  existing `QN_TAG` and `QN_NUMERIC` nodes, each with a sub-field reference instead of a
  `FieldSpec`.
- Eval: a new `query_eval/src/nodes/nested.rs`, next to `tag.rs` and `numeric.rs`.

### Bracket shorthand

`@field[v1]...[vk]:[lo hi]` is the group with one TAG value per routing level, in routing order,
and the range on a NUMERIC terminal:

```
@metrics[revenue_fy2024]:[(1000000000 +inf]
≡ @metrics:( @label:{revenue_fy2024} @value:[(1000000000 +inf] )

@items[red][M]:[-inf (30]
≡ @items:( @color:{red} @size:{M} @price:[-inf (30] )
```

It needs one bracket per routing level, takes `$params`, and escapes values as `{...}` does. The
parser builds the same `QN_NESTED` node, so everything below applies to it unchanged. A wrong
bracket count, an empty or two-word bracket, a TAG terminal, a field that is not NESTED, and
brackets inside a group are rejected.

### Step 1: normalise the inner expression into per-level constraints

Flatten ANDs and push NOTs down. Each conjunction becomes one `compound_index::Constraint` per
routing level, plus a constraint on the terminal:

| Inner clause | Constraint |
|---|---|
| `@color:{red}`, `@color:{red\|blue}` | `TagIn([red, blue])` |
| `-@color:{red}` | `TagNotIn([red])`: an element holding a color other than red. An element with no `color` was never indexed (§3, "Ingest path"), so it matches neither `@color:{red}` nor its negation, as `NOT` does on a SQL `NULL` |
| `@color:{re*}` | `TagPrefix("re")`. A prefix shorter than `MINPREFIX` matches nothing, as on a TAG field. On a routing level it is a TrieMap prefix walk, bounded by the request timeout (step 3). On a tag terminal each matching value opens a reader; at most `MAXPREFIXEXPANSIONS` of them per prefix and branch, across the terminals reached, with the same warning as a TAG field |
| no clause on the level | `Any` |
| `@price:[lo hi]` (terminal NUMERIC), several ranges ANDed | terminal range `[lo, hi]` (intersected) |
| `@price` absent | terminal range `[-inf, +inf]` |

An `|` across sub-fields inside the group (`@color:{red} | @size:{M}`) becomes **disjunctive
normal form**: each branch is its own conjunction, planned separately, and the branches are UNIONed.
A group expands to at most 16 alternatives across sub-fields; `{red|blue|green}` on one
sub-field counts once. Past it, the query fails with
`NESTED group: the group expands to more than 16 alternatives`. A clause with a single branch
extends every conjunction in place, so planning a long AND is linear in its clauses; only a clause
with several branches copies the conjunctions, and the bound allows few of those. A clause on
something that isn't a sub-field of the group is a parse error.

### Step 2: walk the tree to collect terminals

`CompoundIndex::collect_terminals` walks the routing levels with one constraint each:

```
TagIn(set)       → for v in set: if let Some(c) = node.children.find(v) { walk(c) }
TagPrefix(p)     → for (_, c) in node.children.prefixed_iter(p): walk(c)
TagNotIn(set)    → for (v, c) in node.children.iter(): if v ∉ set { walk(c) }
Any              → for every child c: walk(c)
at the terminal depth: return the terminal
```

A terminal that several branches reach is opened once, not once per branch. A terminal is
identified only by its routing path. The walks of all branches run first and gather, for each
terminal, the condition on the last attribute (a numeric range or a tag set) of every branch that
reached it; the terminal is then opened over the union of those conditions. For
`@color:{red} | @size:{M}` the terminal under `red/M` is reached by both branches and has one set of
readers.

A numeric terminal merges its ranges where they overlap or leave no value between them
(`[0 20]` and `[10 30]` become `[0 30]`; `[0 10)` and `(10 20]` stay apart, as 10 is in neither),
keeping each end's inclusive or exclusive form. Ranges merge only within one terminal, never across
terminals, so branches that route differently keep their own ranges on the terminals only they
reach. In `(@color:{red} @price:[0 20]) | (@size:{M} @price:[10 30])`, `red/M` is reached by both
branches and opens over `[0 30]`, `red/L` is reached only by the first and keeps `[0 20]`, and
`blue/M` is reached only by the second and keeps `[10 30]`. A tag terminal opens each distinct value
its conditions admit, whether listed, left after a negation, or found by a prefix. A prefix keeps
its `MAXPREFIXEXPANSIONS` budget per branch.

For each terminal, build an existing iterator:

- **Numeric terminal**: `build_numeric_filter_iterator` over **that** terminal's tree, which is
  already a union of the overlapping leaves
  ([numeric.rs](../../src/redisearch_rs/rqe_iterators/src/inverted_index/numeric.rs)).
- **Tag terminal**: one inverted-index iterator per allowed value, or a UNION of them.

Then **UNION all terminal iterators** (`union_opaque::build_union`, heap mode when many). The
UNION and `read_skip_multi` remove duplicate doc ids, so each doc comes out once. The group's
iterator is the result, in doc-id order, so it composes with outer INTERSECT, UNION, NOT and
OPTIONAL with no change to them.

### Why every shape is correct, not only the full prefix

A doc id in a terminal stands for an element whose values on every level are exactly that path.
If the walk only enters children that satisfy each level's constraint, and the terminal's
iterator applies the last constraint, every doc returned has an element satisfying **all** the
group's conditions. Skipping a level (`Any`) makes the walk wider, never less correct. So unlike
a prefix-only compound index, **no fallback to a different matcher is needed**: every sub-field
is a routing level or the terminal. The crate's property test checks this walk against a
brute-force filter over the inserted elements.

### The shapes a query can take

Using the running example's routing order, `color size price`:

| Query group | Walk | Terminals read |
|---|---|---|
| `color=red, size=M, price<30` | 2 lookups, 1 range | 1 |
| `color={red\|blue}, size=M` | 2 × 1 lookup, full range | 2 |
| `color=red, price<30` (size skipped) | 1 lookup, then all sizes under red | sizes(red) |
| `size=M, price<30` (color skipped) | all colors, then 1 lookup each | colors |
| `color=re*` | prefix walk | children under the matching colors |
| `color≠red` | all colors but red | colors − 1 |
| `price<30` only | every terminal | all |
| `@color:{red} \| @size:{M}` | DNF: 2 walks, UNION | union of both |
| `-@items:( color=red )` | the group as above, then the outer NOT | the group's (doc level: no red element) |

Partial queries are correct but slower than a dedicated field: the group unions every path under
the levels it leaves open, so `@items:( @size:{XL} )` visits every color. A condition on one
attribute alone needs no element matching; if it is frequent, the user also declares a plain
field on that path, such as `$.items[*].size AS size TAG`.

### Matched value, `$yield_value_as`

A whole group, or a shorthand, with a NUMERIC terminal can load the matched element's number as
a field, as `$yield_value_as` already does on NUMERIC clauses:

```
FT.AGGREGATE idx:companies
  "@metrics[headcount_2026_06]:[100 +inf]=>{$yield_value_as: headcount}"
  SORTBY 2 @headcount DESC
  DIALECT 2
```

The group reserves its alias before it opens the terminals' numeric readers, and wraps their
UNION with the existing index-loading iterator, so the value comes from the posting that
matched. When several elements match, the value is one of theirs, unspecified; the document is
returned once. `~group=>{$yield_value_as: x}` is optional: with no match, `x` is absent and sorts
last.
`$yield_value_as` is rejected on a TAG terminal, on one condition inside the group
(`@items:( @price:[0 9]=>{$yield_value_as: p} )`) and under negation. It is the only way to read a
sub-field's value: `RETURN`, `SORTBY` and `GROUPBY` cannot name sub-fields directly.
`$yield_value_as` itself is behind `ENABLE_UNSTABLE_FEATURES`, on groups as on NUMERIC and TAG
clauses, until index loading graduates; NESTED groups without it need no flag.

### Step 3: estimates and guardrails

- **Estimate**: the group's `num_estimated` is the sum of the visited terminals' `unique_docs`.
  The outer INTERSECT uses this to order its children, so a selective group drives the
  intersection.
- **Bounds**: a group is bounded like any query, by the query timeout (`ON_TIMEOUT`) and the
  memory guardrail (`ON_OOM`). The walk fails the query instead of truncating; silent truncation,
  as prefix expansion does today, would return wrong results.
  - A level the query leaves open is entered through every child even when nothing matches below
    it: `@items:( @size:{XL} )` enters every color to find no XL. The walk runs while the
    iterator tree is built, before any result processor checks the timeout, so it checks the
    timeout itself on every child it considers, entered or not, as the prefix and wildcard
    expansions check it during their trie walks.
  - The 16-alternative bound of step 1 is the only fixed, user-visible limit.
- **Explain**: `FT.EXPLAIN` shows the group with its sub-fields qualified:
  ```
  NESTED:@items {
    INTERSECT {
      TAG:@items.color { red }
      NUMERIC {1.000000 <= @items.price <= 2.000000}
    }
  }
  ```
- **Profile**: `FT.PROFILE` shows the group as a `UNION` of query type `NESTED`, with one child
  per routing path read.

### Later: making wide walks cheaper

Two options, both deferred until measurements show a need:

1. **Level postings**: an internal node optionally keeps a deduplicated doc-id posting of
   everything below it. `@items:( color=red )` with every later level `Any` then reads one list
   instead of unioning every size's terminal. It costs memory roughly equal to one TAG index per
   materialised level.
2. **Several routing orders per field** with a cost-based choice: the planner picks the order
   with the longest constrained prefix, then the smallest estimated terminals. This is MongoDB's
   model. Today a field has one routing order, so the planner only ever chooses between walks,
   never between indexes. This would need new syntax to declare the extra orders.

---

## 6. What this design does not cover

- HASH documents.
- Sub-field types other than TAG and NUMERIC: TEXT, GEO, GEOSHAPE, VECTOR.
- Several values for one attribute of an element, such as `"color": ["red", "white"]` or a TAG
  `SEPARATOR`, and arrays nested inside elements.
- More than one NUMERIC attribute per element (§2, "Numeric attributes: only the terminal").
- Returning only the elements that matched: `RETURN` or `LOAD` of `$.items` gives the whole
  array.
- A defined choice (min, max, first) of which matching element `$yield_value_as` returns.
- Flex (§4).

---

## 7. PR stack

Each PR builds on the one before it. PRs 1 and 2 are Rust only. PR 3 is the write side and PR 4
the read side, each testable end to end on its own. PR 5 reclaims memory: queries already skip
deleted doc ids, so it is not needed for correctness, but it must land before the feature ships.
There is no feature gate, so PRs 3 to 5 land together, with no release branch cut between them.

1. **Design and routing layer**: this document and the `compound_index` crate: tag levels, path
   insert, and the constraint walk with its terminal bound and timeout check. Pure Rust, tested
   under `miri`, with property tests against brute-force filters.
2. **Terminals**: the `compound_field_index` crate. `Terminal` is a `NumericRangeTree`, the tree
   top-level NUMERIC fields use, or the Rust `TagIndex<InMemoryMode>`. Top-level TAG fields still
   use the C tag index, so reading tag terminals in the read side (4) is the first production use
   of the Rust `TagIndex` reader and iterator. `CompoundFieldIndex` pairs the routing layer with its
   terminal kind, and `index_document` checks every element of a document (value type, NaN)
   before writing any of them. Rust tests linked against the C bundle. Opening iterators on
   terminals needs the search context and a revalidation design, so it moves to the read side
   (4).
3. **Write side: schema and ingest**:
   - `INDEXFLD_T_NESTED`, `nestedOpts`, and the FFI crate.
   - `FT.CREATE` and `FT.ALTER` parsing and validation (`NESTED`, sub-fields in routing order,
     `KEY`, `CASESENSITIVE`), and `FT.INFO`.
   - The spec RDB block with `INDEX_NESTED_VERSION`.
   - Ingest: element rows (array items or object members) in `json.c`, the preprocessor that
     checks the whole document, then bulk add and apply. Error cases: the §3 table.
   - Python tests: create and reject cases, indexing documents and checking `FT.INFO`, a reload,
     `FT.ALTER`, corrupt RDB payloads and query safety.
   - Deferred: NESTED fields are not counted in `INFO MODULES` field statistics yet.
4. **Read side: parser, planner and eval**:
   - Parsing (DIALECT 2 and up). The lexer emits `NESTED_MODIFIER` for `@name` only when the
     text goes on with `:(` and `name` is a NESTED field, so `@items:{red}` keeps the type error
     of any non-TAG field and `@title:(…)` on a TEXT field is unchanged. The coordinator parses
     queries that mention KNN without a spec; there a group is recognised because it names a
     field inside its parentheses, which a text group never does. `nested_open ::=
     NESTED_MODIFIER COLON LP` opens the sub-field scope on `QueryParseCtx` when it reduces,
     before the first inner field name does; `expr ::= nested_open expr RP` closes it and
     builds `QN_NESTED`. Inside the group a field name resolves only against the group's
     sub-fields ("Unknown sub-field"), and the TAG and NUMERIC rules check the sub-field's type.
     A group inside a group is rejected, and so is any clause a group does not support (text,
     fuzzy, lexicographic ranges, `ISMISSING`, `~`, ...), naming the group rather than a field
     type.
   - AST. `QN_NESTED { fieldIndex, filters }` has the inner expression as its only child. Its
     `QN_TAG` and `QN_NUMERIC` leaves carry the NESTED field's index, so every C pass that
     indexes `spec->fields` reads a valid field, plus a `subField`, its position in the order
     listed, read only under `QN_NESTED`. `FT.EXPLAIN` prints `@items.color`. Query expansion
     and the SORTBY optimizer do not enter a group.
   - Planning (`compound_field_index::query`). The inner expression becomes an `Expr` over
     per-level `Clause`s, the level being the sub-field's position; NOTs are pushed down (a
     negated range becomes the two ranges outside it) and ANDs distributed over ORs, bounded at
     16 alternatives. Clauses on one level are merged, value lists first, then prefixes, then
     negations, so the plan or the error does not depend on how the query orders them, with value
     sets kept sorted so a merge is linear in their sizes: tag sets intersect, negations add up,
     ranges intersect, prefixes narrow; a branch that can match nothing is dropped. A negated
     prefix, or a prefix and a negation on one level, has no constraint and is rejected. A
     property test checks that an element matches the expression exactly when it matches one of
     the planned branches.
   - Eval (`query_eval/src/nodes/nested.rs`). Each branch walks the routing levels with
     `collect_terminals`, sharing the request timeout across branches, with no cap on terminals
     or posting lists. The timeout is read every 100 nodes entered. The walk runs before any
     document is read, so past the timeout the query answers as for any timeout before the first
     read: an error under `FAIL`, otherwise no results with a timeout warning. The whole iterator
     tree is replaced by an empty one, since a tree built in part could answer a NOT with
     documents that do not match. A numeric terminal opens `NumericIteratorVariant::from_tree`
     with a filter the `QN_NESTED` node owns, so it lives as long as the AST; a tag terminal
     opens `TagIndex::open_reader` per value, listing the terminal's values for `Any`, `TagNotIn`
     and prefixes. The group is their UNION, which `FT.PROFILE` shows as a `UNION` of query type
     `NESTED`; its estimate is the union's.
   - Terminals own their tree or tag index through the pointer `Box::into_raw` returned, and hand
     it out (`Terminal::numeric_ptr`, `Terminal::tag_ptr`), as the numeric `RangeSource` and the
     tag `TrieLookup` require. Iterators revalidate as on top-level fields: a tag reader
     re-finds its value, and a numeric reader aborts when its tree changes shape, ending a
     cursor's results early exactly as on a top-level NUMERIC field. Terminals are only freed
     with the field until GC (5).
   - Tests: flow tests, standalone and in cluster, for every shape in the §5 table, tag
     terminals, `KEY` sub-fields, case folding, PARAMS, composition with top-level fields, KNN, a
     cursor read across writes, updates and deletes, `FT.EXPLAIN`, `FT.PROFILE` and errors, plus
     150 random groups against a brute-force evaluator on 60 random documents; Rust tests of the
     planner (with a property test) and of the evaluator.
   - Deferred: benchmarks; `terminals_visited` and `levels_fixed` in `FT.PROFILE`.
5. **GC**: the NESTED scanner under both GC policies, deltas keyed by path, pruning the
   terminals a collection reached with `CompoundFieldIndex::finish_collection` (through
   `CompoundIndex::remove_terminal_if`), and the per-terminal token that aborts parked
   iterators of a dropped terminal.
   Tests: flow tests under the fork and thread policies comparing a collected index with one built
   fresh over the surviving documents (terminals and records), and a cursor parked across a GC
   that drops some or all of its terminals; Rust tests of the tag index GC, pruning, the path
   API, the wire messages, stale deltas and a reshape between scan and apply, and, under Miri,
   that an iterator never reads a terminal freed after its token is revoked.
6. **Matched value**: `$yield_value_as` on a whole group with a NUMERIC terminal (§5).
   Tests: flow tests that the value comes from an element matching the whole group (with
   distractor elements matching part of it), through `FT.AGGREGATE`, `FT.SEARCH RETURN` and
   `SORTBY`, on a group that matches nothing, after updates and deletes, in `FT.EXPLAIN`, and the
   rejections: a TAG terminal, a clause inside the group, a negated group.
7. **Bracket shorthand** (§5). The grammar only: `parser.y` turns the brackets into the same
   `QN_NESTED` node a group builds.
   Tests: flow tests that each shorthand answers what its group answers (ranges, case, numbers as
   tag values, negation, unions, `$params`), on a `KEY` sub-field, that `FT.EXPLAIN` prints the
   same plan, `$yield_value_as` on a shorthand, and the rejections listed in §5.

### Follow-ups tracked from review

| Follow-up | Owner |
|---|---|
| An insert under a tag level does three trie lookups (find, insert, find). Add an entry-style API to `TrieMap`, or route an element with one trie walk per level | After the stack, where ingest cost is measured |
| Float compression is fixed when a `CompoundFieldIndex` is created, from `TerminalKind`. A top-level NUMERIC field reads the global setting when its tree is first created. Decide whether NESTED follows the field rule (read the setting per new terminal) or the index rule (fix it at `FT.CREATE`) | Write side (3) |
| Reading tag terminals is the first production use of the Rust `TagIndex` reader and iterator, `open_reader` and `TrieLookup`. Covered by the read side's tag-terminal flow tests, and in GC (5) by unit tests of a suspended tag terminal reader whose index is freed | GC (5) |
| A suspended query holds iterators on terminals, and GC can free a whole terminal while it is suspended, a use-after-free. Until GC (5) nothing frees a terminal before its field. Done in GC (5): each terminal's iterators hold its `AliveToken`, which the terminal revokes before it is freed, checked before an iterator touches its terminal again | GC (5) |
| Whether to support a second numeric attribute (§2, "Numeric attributes: only the terminal"): an adaptive numeric routing level or a filter attribute | Driven by workloads with two numeric attributes |
| Only postings are reported (in `inverted_sz_mb`); the routing layer's tries and the terminals' own overhead are not in `FT.INFO` or the index memory total yet | After the stack, with memory reporting |
| `CompoundFieldIndex::num_records` must be decremented when GC removes postings. Done in GC (5) | GC (5) |
