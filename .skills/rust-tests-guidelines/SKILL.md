---
name: rust-tests-guidelines
description: Guidelines for writing Rust tests. Use this when you want to write Rust tests.
---

# Guidelines for Writing Rust Tests

## Guidelines

1. Test against the public API of the code under test.
2. Test private APIs if and only if the private component is highly complex and difficult to test through the public API.
3. Use `insta` whenever you are testing output that is difficult to predict or compare.
4. Test a behavior that holds over a range of inputs, such as a conversion, a bound, an ordering
   or a round trip, with a property test over generated inputs, not with a few hand-picked
   values. Keep example tests for boundaries and regressions. One property holds for every type:
   any value its constructors or parsers accept survives every method without panicking. A NaN
   that passes validation is such a value.
5. Share repetitive setup with helpers; make test intent clear in code or a concise comment. Follow [`docs-guidelines`](../docs-guidelines/SKILL.md) for comments.
6. Follow `AGENTS.md`'s rule on code line references.
7. Test each fact once. A test named for one behavior asserts that behavior, not a mix of
   parsing, defaults and edge cases.
8. For tables of cases, name each case: a slice of structs or `(name, input, expected)`
   tuples, not parallel arrays, bare booleans, or `if` branches inside the shared loop.
9. Test the code, not the language or its dependencies: not `thiserror`'s `Display`, enum
   discriminants, or float casts.
10. Do not pin a bug or a panic on user input with a test. Fix it, or leave it out and say so
    in the PR.
11. Name a test for the behavior it asserts (`nan_observations_are_ignored`), never for the
    artifact it belongs to (`contract`, `boundary`, `compat`). Let the name and the code say
    what is tested; add one short comment only where neither makes the behavior plain. A
    test whose behavior needs more than a sentence to describe tests several things: split it.
12. Do not write leak- or double-free-counting allocators or similar instrumentation for tests
    Miri runs: it already catches leaks, double frees and use-after-free in them. Only a test
    that cannot run under Miri, such as one calling into C, may count allocations to check
    ownership across the boundary.

## Code organization

1. Public API tests go under `tests/`. Match the crate's existing layout: one `tests/integration/main.rs` with area modules, or Cargo's `tests/*.rs` binaries. Prefer the single integration crate for new crates.
2. Necessary private/`pub(crate)` tests live beside the code in `#[cfg(test)]` modules; prefer public behavior tests per guideline 2.
3. Making an item `pub` solely for integration tests is acceptable.

## Dealing with extern C symbols

Check out [CONTRIBUTING.md](../../src/redisearch_rs/CONTRIBUTING.md) for instructions on how to deal with
undefined C symbols in Rust tests.
