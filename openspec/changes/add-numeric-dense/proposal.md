# Opt-in numeric filtering for vector KNN

Checking posting lists for each group of vector candidates can dominate search time.
Let HASH indexes explicitly trade memory and write work for direct numeric checks.
The query engine must preserve the original iterator for unsupported expressions,
incomplete storage and interrupted searches. Existing schemas keep their current behavior.
