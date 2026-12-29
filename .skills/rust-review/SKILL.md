---
name: rust-review
description: Review Rust code changes for unsafe correctness, security and robustness, documentation quality, and C-to-Rust porting fidelity. Use this when you want to review Rust changes before merging.
---

# Rust Review

## Arguments

The input specifies what to review. Exactly one of the following forms:

**Changesets:**
- `<revset>`: A jj revset (when `.jj/` is present) — uses `jj diff -r <revset>`.
  Examples: `slrzwyul`, `slrzwyul::vlrzmzvm`, `@-`.
- `<commit>` or `<commit1>..<commit2>`: Git commit(s) (when `.jj/` is absent) — uses `git diff` / `git show`.
- `pr:<number>`: GitHub pull request — fetches the PR branch and reviews locally.

**Source files or directories:**
- `<path>`: Path to a Rust file or directory.
- `<path1> <path2>`: Multiple files or directories.

If a path doesn't include `src/`, assume it to be in the `src/redisearch_rs` directory.
E.g. `trie_rs` becomes `src/redisearch_rs/trie_rs`.
If a path points to a directory, review all `.rs` files in that directory (recursively).

**No argument:** default to reviewing the uncommitted working-tree changes
(`jj diff` if `.jj/` is present, `git diff` otherwise).

## Instructions

### 0. Avoid duplicate PR comments

Follow `AGENTS.md` § *Code Review Rules*, including comment trust, deduplication by root cause (even at another line), and delta-only re-reviews. Do not include already-reported findings in the report either.

### 1. Collect the code to review

**When reviewing a changeset** (revset, commits, or PR), obtain the full diff of the
Rust files (`.rs`):

```bash
# Jujutsu changes (when .jj/ is present)
jj diff -r <revset> --git -- glob:'**/*.rs'

# Git commits (when .jj/ is absent)
git diff <commit1>..<commit2> -- '*.rs'
# or for a single commit
git show <commit> -- '*.rs'
```

**For a GitHub PR** (`pr:<number>`), use the PR's actual base, including for stacked
PRs and release branches. Inspect the configured remotes and select the one belonging
to the PR's base repository; do not assume `origin` or `master`. Capture both commit
IDs from one metadata response and use those immutable IDs throughout the review.
Stop on a failed metadata lookup, fetch, or merge-base calculation rather than falling
back to another branch.

```bash
# Fetch Git objects in either checkout, including fork PR heads available from GitHub.
refs=$(gh pr view <number> --repo <owner/repo> --json baseRefOid,headRefOid)
base_sha=$(printf '%s\n' "$refs" | jq -er '.baseRefOid')
head_sha=$(printf '%s\n' "$refs" | jq -er '.headRefOid')
git fetch <verified-remote> "$base_sha" "$head_sha"
merge_base=$(git merge-base "$base_sha" "$head_sha")

# When .jj/ is absent:
git diff "$merge_base" "$head_sha" -- '*.rs'

# When .jj/ is present, import the fetched objects and review with jj:
jj git import
jj diff --from "$merge_base" --to "$head_sha" --git -- glob:'**/*.rs'
```

Review a stacked PR's own diff, not its ancestors' changes again. Read dependencies
for context. A cumulative review of the stack is a separate scope with an explicitly
selected base. Before posting findings, recheck the PR's base and head IDs; if either
changed, reconcile the findings against the new diff.

Read the full source of every Rust file that was added or modified so that you have
complete context (not just the diff hunks). For a PR, read the captured head's source,
not an unrelated or dirty working copy.

**When reviewing source files or directories**, there is no diff — read the full source
of every `.rs` file at the given path(s) and review them in their entirety.

### 2. Determine if this is a C-to-Rust port

Scan the diff and commit messages for signals that the change re-implements existing C code:
- New files under `c_entrypoint/*_ffi/`
- Removal or reduction of C files with corresponding new Rust files
- Commit messages mentioning "port", "migrate", "rewrite", "reimplement", or "replace"

If detected, set **porting mode = true** and identify the original C module(s) by reading
them with [`/read-unmodified-c-module`](../read-unmodified-c-module/SKILL.md).

A port ships as the two PRs [`/port-c-module`](../port-c-module/SKILL.md) describes: the
Rust PR and the swap PR. Establish which one this change is from the PR description or, when
reviewing commits or a local path, the commit message. If neither says, ask; do not infer the
Rust PR merely because wiring is missing. Semantic equivalence and contract coverage still
apply to behavior implemented in the Rust PR; record the wiring it leaves to the swap.

### 3. Review checklist

Run every check below on the changed Rust code. For each violation found, record:
- **File and line** (or line range)
- **Rule** that is violated
- **Explanation** of the issue
- **Suggested fix**

#### 3a. Unsafe — method pre-conditions

Every `unsafe fn` needs a documented `# Safety` section listing **all** caller preconditions as `1.`, `2.`, …, including validity, alignment, aliasing, lifetime and initialization. Missing docs/sections/preconditions or unnumbered prose/lists are violations.

#### 3b. Unsafe — call-site safety comments

Immediately precede every unsafe block/call (including calls inside `unsafe fn`) with `// SAFETY:` explaining why **all** operation/callee preconditions, including std's, hold here. Discharge numbered contracts by number, or delegate by number to the enclosing function's contract (`rqe_iterators/src/optional_reducer.rs`). Missing, incomplete, unnumbered or vacuous justifications are violations.

#### 3c. Unsafe — validate cheap pre-conditions with assertion helpers

Assert cheap, locally checkable caller preconditions immediately before their first unsafe use: non-null pointers, bounds (including `get_unchecked`), capacity relationships, enum tags. Use a named helper wrapping `debug_assert!`, not a bare assertion; its name states the contract and is shared across entrypoints. Pattern: `slots_tracker/src/slot_set.rs::debug_assert_valid_ranges`; a `#[track_caller]` non-null helper is another example.

Do not demand side effects, significant cost, checks as expensive as the guarded operation, or unverifiable validity/initialization/lifetime/provenance/aliasing guarantees. Missing cheap assertions, bare FFI-precondition assertions, or omitted checks without a cost justification are suggestions.

#### 3d. Rustdoc — intra-doc links

Load [`rust-docs-guidelines`](../rust-docs-guidelines/SKILL.md) and review **all** its rules, including improvement opportunities (how-not-why, repeated concepts, copied constant values, undocumented new public items). Rust symbols need intra-doc links, not plain/backticked names; C names, Redis commands and prose field names are exempt. Documentation findings are suggestions unless actively wrong/misleading (correctness). For a docs-only crate review, use [`review-rust-docs`](../review-rust-docs/SKILL.md).

#### 3e. Security and robustness

Treat security-sensitive Rust issues as in scope for automated review. Prioritize findings
that can lead to panics, undefined behavior, memory unsoundness, data exposure,
unauthorized access, or denial of service.

Check especially for:
- `unsafe` and FFI soundness bugs, including invalid pointer, NULL, lifetime, aliasing,
  initialization, and ownership assumptions.
- Allocator mismatches across the FFI boundary: RediSearch C code uses `rm_malloc` /
  `rm_free`, while Rust values must be released through the allocator and ownership
  path that created them.
- Rust-owned allocations passed to C, such as values exposed with `Box::into_raw`,
  must have a clear path back to Rust and be converted with `Box::from_raw` exactly
  once so they are cleaned up correctly.
- FFI string handling must account for Redis strings being binary-safe and often
  NUL-terminated; do not assume they map directly to Rust `String` / `str` or
  `CString` / `CStr`.
- Unsafe conversions such as `mem::transmute` and `from_raw_parts` must validate size,
  alignment, initialized memory, lifetime, and valid-value requirements.
- Panics on user-controlled input, unchecked indexing, unchecked `unwrap` / `expect`,
  unsafe conversions, and unchecked UTF-8 or slice assumptions.
- Allocation-size arithmetic overflow, integer truncation or sign bugs, and unchecked
  casts before allocation, indexing, or serialization.
- Missing input bound validation for user-controlled query, schema, vector, geoshape,
  and RDB input.
- Data exposure, ACL/auth bypass, concurrency races, and unbounded allocation, loops,
  or recursion that can cause denial of service.

For any security-sensitive finding, state the concrete impact and the input or code path
that can trigger it.

#### 3f. Don't reach Rust-native items through the `ffi` crate

Reserve `ffi::` for actual C items bound by bindgen. Report as suggestions:
- Rust-native re-exported types reached through `ffi`, e.g. use `query_term::RSQueryTerm`, not `ffi::RSQueryTerm`. Search `ffi/src/` for `pub use <crate>::Foo` to classify them.
- Rust calling a `c_entrypoint/*_ffi/` exported `extern "C" fn` through its `ffi` symbol instead of the underlying Rust API, e.g. use `geo::hash::haversine_distance`, not `ffi::geohashGetDistance`. Search `c_entrypoint/` for the definition.

Add the owning crate as a dependency when necessary.

#### 3g. Test coverage

New or changed behavior must be covered by tests, and those tests must follow
[`/rust-tests-guidelines`](../rust-tests-guidelines/SKILL.md) — load it and judge the
diff's tests against it.

[`/check-rust-coverage`](../check-rust-coverage/SKILL.md) measures this precisely, but it
runs `cargo llvm-cov`. Use it only when you own the build; if you were told to stay
read-only, or another agent may be building concurrently, do not run it — reason from the
diff and report unmeasured coverage as unmeasured rather than guessing either way.

Code that does arithmetic or compares values must be tested on the inputs that break
naive implementations: NaN (alone and mixed, in both orders), ±infinity, overflow
(including intermediate), numeric strings, mixed types, and ties.

Violations:
- New or changed behavior with no test exercising it.
- Rust code paths that are uncovered by any test.
- A test whose placement is inconsistent with the layout its own crate already uses.
  Both layouts in the guidelines' *Code organization* section are valid; do not report a
  crate for using the one it has always used.
- A test that deviates from the guidelines in any other way.

#### 3h. Unsafe — necessity

For each unsafe function/block, seek a safe design: invariant-carrying newtype, `Option` preventing double-drop/UAF, or an owning type's safe method. Suggest replacing avoidable unsafe and tests calling `*_ffi` constructors/vtables instead of an equivalent safe API. At most one test should traverse the `extern "C"` vtable to check that boundary.

#### 3i. Don't use `Box::leak`

`Box::leak` is forbidden even when later reclaimed, except for provably once-initialized process-lifetime data with a comment explaining why none of the alternatives fit.

Use instead:
- To hand ownership to C or store it as a raw pointer:
  [`Box::into_raw`](https://doc.rust-lang.org/std/boxed/struct.Box.html#method.into_raw),
  reclaimed with `Box::from_raw`.
- To get a `NonNull<T>`:
  `NonNull::new(Box::into_raw(b)).expect("Box pointers are non-null")`, which needs no
  `unsafe` while `Box::into_non_null` is unstable.
- To keep an owned value alongside a borrowed one: store the `Box` (or an enum of owned
  and borrowed variants) rather than leaking it to obtain a reference.
- For a true process-lifetime global: a `static` with `OnceLock` / `LazyLock`.

A leak on a path that repeats (per query, per index, per document) with no matching
`Box::from_raw` is also unbounded allocation; report it under 3e as well.

#### 3j. Generated-code smells

Check every row:

| Smell | Instead |
| --- | --- |
| A C sentinel mirrored as an enum variant (`Invalid = -1`) that every caller must re-check | `Option` or `Result` at the boundary, and an enum of real values |
| Machinery that reproduces incidental C state, such as the partial writes a failed parse leaves in an output argument | Leave the output unspecified on error, unless the contract says otherwise |
| A trait, generic or helper with a single implementation or call site, often added only so a test can mock it (the assertion helpers § 3c requires are exempt) | Inline it; test through the real type |
| The same conversion or check written in several places | One function, called from each |
| A magic number duplicating an existing constant or the enum's own discriminants | Use the constant or the enum |
| Text rebuilt by slicing or concatenating another message | Format it once, where the parts are known |
| Data copied only to measure or inspect it | Borrow it |
| An immediately-invoked closure used to get `?` inside a function | A named helper returning `Result` |
| Checks for states the types or callers already rule out | Delete them |
| Unrelated churn: reformatted licence headers, reworded comments, renames outside the change | Revert it |

Violations: any of the above. Report one finding per root cause, naming what to delete or
merge and roughly how many lines it saves.

#### 3k. House rules

Check every row explicitly:

| Rule | Instead of |
| --- | --- |
| `expect("<the invariant it relies on>")` outside tests, e.g. `.expect("Redis allocator not initialized")` | `unwrap()` |
| Raw pointers dereferenced through methods: `p.as_ref()`, `p.as_mut()`, `p.write(v)` | `*p`, `&*p`, `(*p).field` |
| Allocate with `Box` (the global allocator is already Redis-backed, see `c_entrypoint/redisearch_rs/src/lib.rs`) | Calling `RedisModule_Alloc` directly |
| The Rust wrapper for a C type, from `src/redisearch_rs/c_wrappers/` (e.g. `hidden_string`) | Raw `ffi::` calls on that type |
| An error enum deriving `thiserror::Error` | `Result<_, &'static str>` or other stringly errors |
| One `Err` variant per distinct failure, kept apart from a legitimate empty result: `Result<Option<T>, E>` | Folding failures into `None` (e.g. `try_into().ok()?`, a null check returning `None`) when `None` also means "nothing to return" |
| Parse, don't validate: build the validated type once, when the value is constructed | Re-validating on every use, e.g. `validate().expect(…)` in a read loop |
| C ABI types and `extern "C"` items only in the `c_entrypoint/*_ffi` crate | ABI types or `extern` declarations in the pure crate |
| An exported C ABI symbol has a production C caller | Exports kept only for C/C++ tests |
| `f64::total_cmp` for ordering floats | `partial_cmp(..).unwrap_or(Ordering::Equal)`, which is not transitive with NaN and breaks sorts and heaps |
| Every file under `tests/` reachable through `mod` from a test target (`tests/*.rs`, `tests/*/main.rs` or a `[[test]] path`) | Test files Cargo never compiles, so they never run |
| A `const` assertion of size, alignment and offsets for a Rust struct that mirrors a C layout or backs a transmute | A comment claiming the layouts match |
| `assert!` (not `debug_assert!`) on inputs before calling a VecSim function that throws | Letting a C++ exception unwind into Rust in release builds |
| Global config (`RSGlobalConfig`) snapshotted on the main thread and passed through FFI | Reading it inside query evaluation, iterator constructors, or an FFI entry point a worker thread runs |
| Identity by address keyed on the reference: a `Copy` wrapper over `&'x T` whose `PartialEq` and `Hash` use `ptr::eq` and `ptr::hash` (§ 3l) | A `*const T` / `*mut T` key, or an address cast to `usize`, in a map or set |
| Lifetime names that say what the borrow is tied to, e.g. `'index`, `'query`, `'spec`; `'a` only when nothing more specific exists | `'a`, `'b`, … on items whose lifetimes have a nameable owner, or several bare letters the reader must match up by hand |

Every row is a rule, including those partly enforced by [`port-c-module`](../port-c-module/SKILL.md)'s Clippy lints. `.github/scripts/check_review_rules.py` enforces the `total_cmp` and test-registration rows.

#### 3l. Assumptions the compiler checks

Rust's value is that a broken assumption fails the build instead of the query. List every
fact the changed code relies on about other code: what outlives what, who may mutate what and
when, which variants or states exist, which values are valid. For each, ask: if that fact
stopped holding in a later change, would this code still compile? If it would, and a type,
borrow or lifetime can carry the fact at similar runtime cost, the change must use it.

| Assumption | Checked by the compiler | Holds only by convention |
| --- | --- | --- |
| What a key or handle names stays alive and unchanged while the key lives | A borrow: `&'x T`, or a `Copy` wrapper over it compared with `ptr::eq` / `ptr::hash` for identity by address | A `*const T` / `*mut T`, address or index kept as a key beyond any borrow |
| A value was validated | A type built once by the validating constructor (§ 3k, parse don't validate) | Re-checks at each use, or a comment |
| Every case is handled | An exhaustive `match` on the crate's own enums | A `_ =>` arm that silently takes variants added later |
| Values come and go together | One `Option<Struct>`, or an enum of the real states | Several `Option`s or `bool`s that must agree |
| A resource is released or consumed once | A method taking `self`, or an owning type with `Drop` | A flag and a comment |

A fact the types cannot carry, such as a data-structure invariant (one terminal per routing
path, a sorted and deduplicated set), is asserted where it is relied on, with a § 3c helper or a
test that fails when it breaks, and stated in the docs of the item that relies on it. A comment
alone is not enough.

Report the assumption, the later change that would break it without a compile error, and the
encoding that would catch it. Blocking when that break would be memory-unsafe or return wrong
results; a suggestion otherwise.

### 4. Porting-mode checks (only when porting mode = true)

#### 4a. Semantic equivalence

A port preserves the module's contract — the behavior callers rely on: replies and error
texts users see, persisted formats, and the C API semantics other modules depend on — and
may change everything else. Compare the new Rust implementation against the original C code
and verify:
- Every contract behavior has a corresponding path in Rust: branches, edge cases (overflow,
  empty inputs, error returns), numeric semantics (watch for sign / width changes) and side
  effects (global state mutations, logging, metric updates).
- Every behavior that differs from the C is listed as a divergence in the PR description,
  with what C does, what Rust does, and why.

Incidental C behavior — the state of output arguments after an error, handling of
out-of-range enum values or sentinels, a crash that becomes an error — should be ported
idiomatically, not replicated. Replicating it is a 3j smell unless the contract names it.

Violations: a contract behavior that changes, or a divergence the PR description does not
list.

#### 4b. Contract coverage

This is in addition to 3g, which applies to every Rust change. Identify the C/C++ and
Python tests that exercise the ported module (look under `tests/` for files that reference
the module's functions or types) and the contract behaviors they cover. Verify that each
contract behavior is still tested, once, at the lowest layer that can observe it: Rust tests
for logic, flow tests for user-visible behavior.

Violations:
- A contract behavior that no test covers any more.
- The same behavior re-tested at several layers, such as a new C/C++ suite repeating the
  Rust tests. A Rust test of a contract behavior in the Rust PR is not a repeat: the flow
  tests still exercise C until the swap.

#### 4c. Wiring

Check wiring against the PR:

- **Rust PR:** C remains the production implementation. Require the Rust crate to be
  included in the intended build/test configuration and exercised by Rust tests. Missing
  production callers and retained C are expected, not findings, and the PR exports no C ABI
  symbols.
- **Swap PR:** Require the FFI crate's wrappers, generated headers, and boundary tests to
  agree. Verify that C call sites (dispatchers, factory tables, vtables) reach the Rust entry
  point under the C functions' own names and that the replaced C implementation is deleted in
  the same change. Check both standalone and coordinator wiring where applicable.

Passing end-to-end tests in the Rust PR only exercise C; do not cite them as evidence that
the Rust production path works.

Violations: missing wiring the PR requires, production switching, C deletion or C ABI exports
in the Rust PR, or, in the swap PR, an unreachable Rust replacement or retained replaced C
code.

### 5. Emit the report

Report only actionable, non-duplicate findings.

For each finding include:
- Severity: blocking or suggestion
- File and line/range
- Rule violated
- Why it matters / impact
- Suggested fix

Omit checklist sections with no findings. Do not include "No issues found" for every section.
If there are no findings at all, it is fine to give the normal approval, thumbs-up, or
no-findings signal.

At the end, provide a short summary:
- Total blocking findings
- Total suggestions
- For PRs, the captured base and head commits; for ports, which of the two PRs this is
  and the wiring it leaves to the swap
- Whether the change is **ready to merge** or **needs revision**

Blocking violations: any issue in 3a, 3b, 3i, 4a, 4b, or 4c, plus any 3l assumption whose
silent break would be memory-unsafe or return wrong results, plus any 3e issue that
can cause memory unsoundness, crashes, data exposure, unauthorized access, or
denial of service, plus the first two 3g violations (behavior with no test, and
uncovered code paths), plus any 3j smell that adds more than about ten lines.
Suggestions: issues in 3c (debug-assert pre-conditions), 3d (intra-doc links), other 3l
assumptions held only by convention,
3f (reaching Rust-native types/functions through `ffi` instead of their owning
crate), 3h (avoidable `unsafe`), smaller 3j smells, low-risk robustness improvements in 3e,
and tests that exist but are misplaced or otherwise deviate from the guidelines (3g).
