---
name: rust-docs-guidelines
description: Guidelines for writing Rust documentation. Use this when you want to write Rust documentation.
---

# Rust Docs Guidelines

Also load [`docs-guidelines`](../docs-guidelines/SKILL.md).

## Guidelines

- Link to each concept's canonical explanation rather than repeating it.
- Intra-doc link every Rust symbol, including constants; never copy a constant's value into another item's docs. Prefer private-item links to duplication; add `#[allow(rustdoc::private_intra_doc_links)]` where needed.
- Give every struct field and enum variant a short `///` doc, private ones included. Say what it
  holds or means, not its type.
- In a `# Safety` section, link the word `valid` to std's pointer-validity rules: write it as
  `[valid]` and put this reference definition at the end of the doc block —
  ```text
  [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
  ```
  Only where it means pointer or memory validity — `valid UTF-8`, a valid enum variant, a valid
  nul terminator and a by-value struct whose fields must agree keep their plain form, since
  std's definition says nothing about them.
  A duration clause such as "must remain valid for the lifetime of the returned iterator" does
  mean it, so link it as well; the duration it adds is orthogonal to what validity means.
  A callback parameter is the other way round: std's rules cover accesses through data
  pointers, not whether an address is callable under a given ABI, so require the signature
  to be `[ABI-compatible]` instead and define it as —
  ```text
  [ABI-compatible]: https://doc.rust-lang.org/std/primitive.fn.html#abi-compatibility
  ```
  Non-doc `// SAFETY:` comments keep the plain form too: rustdoc does not render them, so the
  brackets would stay literal text.
- A `// SAFETY:` comment justifies the operation it precedes; it does not restate the
  precondition. Say why it holds *here*:
  ```rust
  // SAFETY: caller guarantees (1).                                     // restates
  // SAFETY: 1. `filter` came from `NewGeoFilter`, which allocated it.  // justifies
  ```
  Name the number of each pre-condition it discharges, as
  [`/rust-review`](../rust-review/SKILL.md) § 3b requires. Write one `unsafe` block, and one
  comment, per unsafe operation: `clippy::multiple_unsafe_ops_per_block` rejects a block holding
  several.
- Document what an item guarantees today, not its history: leave out how the C did it, and
  narration ("This ensures…", "Now we…"). When the code deliberately differs from what a reader
  would expect, one sentence saying why is enough.
- State facts plainly. Do not hedge ("should", "generally", "it is worth noting"), and do not
  list caveats about what the docs do not imply.
