# Opt-in numeric filtering for vector KNN

Checking posting lists for each group of vector candidates can dominate search time.
Let HASH indexes explicitly trade memory and write work for direct numeric checks.
The query engine must preserve the original iterator for unsupported expressions,
incomplete storage and interrupted searches. Existing schemas keep their current behavior.

A dedicated column and a sorting vector can both supply scalar values.
Their relative cost depends on layout, write patterns and which fields are
already stored. Keep the filter independent of this choice so improvements
to either store can be evaluated without changing the query language or
the vector search algorithm.
