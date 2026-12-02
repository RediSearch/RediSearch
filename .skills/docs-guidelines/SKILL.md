---
name: docs-guidelines
description: General documentation guidelines that apply across all languages. Use this when writing or reviewing comments, docstrings, or doc headers in any code.
---

# Documentation Guidelines

Applies to all code and tests; language-specific skills layer on top.

## Guidelines

- Document each added component (struct/function/enum) concisely for a new reader.
- Enforce invariants with assertions/types/enums/tests where possible; comment only what remains non-obvious.
- Explain why: hidden constraints, invariants, choices. Omit obvious behavior and callee implementation details.
- State each fact once at its owner below; elsewhere reference it by name. Follow `AGENTS.md`'s ban on code line-number/range references.

## Placement model

- **Call sites** — non-trivial local intent, assumptions, sequencing constraints, or edge cases specific to this usage.
- **Definitions and interfaces** — the contract: inputs, outputs, errors, side effects, invariants.
- **Implementations** — non-obvious internal choices, tradeoffs, workarounds.
- **READMEs** — module-level context and architectural decisions.
