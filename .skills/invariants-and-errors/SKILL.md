---
name: invariants-and-errors
description: Decide, for every check you write or review in C or Rust, whether it is an assertion, a user-facing error, or should not exist. Use when adding a NULL/bounds/state check, a guard, a clamp, an error path, or a QueryError, and as review criteria for the same.
---

# Invariants, guards and errors

Reviewers corrected this more than any other code pattern in the last six months:
55 threads across 38 PRs on "assert, don't guard", and 17 more on error propagation.
The rule is one decision with three outcomes. Make it explicitly for every check.

## The decision

| Can the state happen? | Who can cause it? | Write |
|---|---|---|
| No, an earlier check or the type already rules it out | nobody | nothing; delete the check |
| No, but only by a contract the code does not enforce | a programmer | `RS_ASSERT` / `RS_LOG_ASSERT` (C), `debug_assert!` via a named `#[track_caller]` helper (Rust) |
| Yes | a user, a client, an RDB file, a replica | a specific error: `QueryError` with a message, `REDISMODULE_ERR`, `Result::Err` |

## Rules

1. **Do not guard impossible states.** No `if (!p) return` for a pointer that is never NULL,
   no check after `rm_malloc` (it aborts on OOM), no `SIZE_MAX` checks on counts, no branch
   for a type a hash-only path can't receive. Assert it or delete it.
   (PRs 11282, 9874, 10536, 12354, 10251, 10118, 10253, 12512)
2. **Never assert or panic on state a user can reach.** A wildcard ending in a backslash parses
   fine; a `debug_assert!` on it fired on user queries in debug builds while release silently
   returned nothing. When porting, check what the C caller already did to the input.
   (PRs 11001, 10107, 10561)
3. **Do not clamp to hide a broken invariant.** `total > skipped ? total - skipped : 0` at the
   reply site hid an over-count. Find the producer, state the invariant there, assert it.
   (PRs 10251, 10542)
4. **Know the macro semantics.** `RS_ASSERT`, `RS_LOG_ASSERT` and `RS_ABORT` compile to nothing
   without `ENABLE_ASSERT`. Use the `*_ALWAYS` forms only when continuing in production is
   unsafe; otherwise prefer a debug assert. (PR 10817)
5. **Back every documented "caller must guarantee" with an assertion.** That includes narrowing
   casts (`usize` to `u32`) and non-null FFI pointers, unless the callee already checks.
   (PRs 9802, 9803, 10437, 10083, 10551, 10905, 11523, 10274, 9602)
6. **Use `unreachable!()` for a truly impossible match arm**, not an untested fallback.
   (PRs 9803, 10768)
7. **Propagate the specific error.** Don't replace a subquery's `QueryError` with
   "Failed to deplete set of results, rc=<n>"; don't return `bool` from a fallible command
   path, take `QueryError *status`. (PRs 12181, 12536, 11364, 9874)
8. **In Rust, return `Result` and set `QueryError` only at the FFI boundary.** Set both code
   and message; put field names and other user data in the user-data part so they are redacted.
   (PRs 8631, 10052, 8076)
9. **If you swallow an error, log it, and make the error carry the offending value.**
   (PRs 10860, 10412)
10. **User data never reaches logs or error text.** Keep it out of derived `Debug` impls and wrap
    field names in `HiddenString`. (PRs 8631, 10740)
11. **Don't `unwrap` assumptions about bytes from C** (UTF-8, no interior NUL, key present).
    Schema names are binary. Use `expect("why")` or handle it. (PR 8076)

## Enforcement

| Rule | Level | Mechanism |
|---|---|---|
| 1 | static analysis (partial) | CI grep on added lines: `if (!x)` right after `RS_ASSERT(x)`; a NULL check right after `rm_malloc`/`rm_calloc`; new `LCOV_EXCL` on guard branches. Flow-coverage reports surface never-taken branches. |
| 2 | test | Feed the boundary input through the public parse path in a debug build; proptest parser output into the consumer. |
| 3, 4, 6, 9 | docs | Needs knowing the invariant; review only. |
| 5 | static analysis | `clippy::cast_possible_truncation` for casts; named assert helpers per `rust-review` 3c. |
| 7 | test | Pytests assert exact error text per failure path, not just `.error()`. |
| 8 | types | Make the code-only `QueryError` setter private in the Rust wrapper; only `*_ffi` crates touch `QueryError`. |
| 10 | types | A `UserData` newtype whose `Debug` prints only the length. |
| 11 | static analysis | `clippy::unwrap_used` denied in non-test code. |
