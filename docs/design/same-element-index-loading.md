# Projecting numeric values from a NESTED element

A group can contain several numeric fields. Apply the experimental index-loading attribute to the numeric predicate whose value the pipeline should receive.

```
FT.AGGREGATE idx '@rows:(@kind:{reading} @x:[0 100]=>{$as:xval} @y:[0 50]=>{$as:yval})' SORTBY 2 @xval DESC DIALECT 2
```

Each returned parent supplies one qualifying element. Both returned values belong to that element, including when several elements satisfy the group. Consumers can rely on their pairing. The choice among multiple qualifying elements is unspecified. An independent group may use a different element of the same parent. Under a document-level union or optional clause, the alias is present only on hits through the aliased branch. A numeric predicate under an outer negation rejects value loading.

With TAG predicates the filter visits their common element positions. With only numeric predicates it uses the numeric indexes to identify candidate parents, then verifies element values. In both paths the filter takes the selected values from the existing per-element numeric sorting slots after every predicate passes at the same ordinal. The document-level numeric candidate may have matched a different ordinal and supplies no alias. Queries keep the streaming element filter and read no JSON for this projection. Prefix expansion, candidate collection, on-disk layout and retirement are inherited from the same-element proposal.
