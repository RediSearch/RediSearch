# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Compute a PR's lowest possible review risk tier, and merge it with the AI's.

`floor` reads a unified diff and applies a few rules that need no judgment:
files wholly on the procedure's T3 list, hunks that touch RDB I/O, encoding
versions, locks or command registration, and changes that remove tests or edit
agent instructions. The review-tier session may raise the result but never
lower it, so every rule here must be one a reviewer would never overturn.

`decide` takes the floor, the session's structured output and the PR's current
labels, and prints the labels to set and the comment to post.
"""

from __future__ import annotations

import argparse
import html
import json
import os
import re
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import asdict, dataclass, field
from enum import IntEnum
from pathlib import Path, PurePosixPath

MARKER = "<!-- review-tier -->"
# GitHub rejects a comment over 65536 characters.
MAX_COMMENT = 60000


class Tier(IntEnum):
    T0 = 0
    T1 = 1
    T2 = 2
    T3 = 3

    @property
    def label(self) -> str:
        return f"risk:{self.name}"


@dataclass(frozen=True)
class Finding:
    tier: Tier
    rule: str
    path: str
    evidence: str


@dataclass
class FileDiff:
    old_path: str | None  # None for an added file
    new_path: str | None  # None for a deleted file
    # Each hunk line with its prefix: " " context, "-" removed, "+" added.
    lines: list[str] = field(default_factory=list)
    # The text git prints after a hunk's `@@` header (the enclosing item),
    # keyed by the index in `lines` of the hunk's first line.
    hunk_context: dict[int, str] = field(default_factory=dict)

    @property
    def path(self) -> str:
        return self.new_path or self.old_path or ""

    @property
    def paths(self) -> list[str]:
        return [p for p in dict.fromkeys((self.old_path, self.new_path)) if p]

    @property
    def deleted(self) -> bool:
        return self.new_path is None

    def changed(self) -> Iterator[str]:
        """The added and removed lines, without their prefix."""
        return (t[1:] for t in self.lines if t[:1] in "+-")

    def side(self, prefix: str) -> list[tuple[bool, str]]:
        """One side of the file (`-` old, `+` new) as `(changed, text)` pairs."""
        return [(t[0] == prefix, t[1:]) for t in self.lines if t[:1] in (" ", prefix)]


HUNK = re.compile(r"^@@ -\d+(?:,(\d+))? \+\d+(?:,(\d+))? @@")


C_ESCAPES = {"a": 7, "b": 8, "t": 9, "n": 10, "v": 11, "f": 12, "r": 13, '"': 34, "\\": 92}


def _unquote(name: str) -> str:
    """Decode a name git wrote as a C-style quoted string (special characters,
    and non-ASCII bytes unless `core.quotepath` is off)."""
    if len(name) < 2 or name[0] != '"' or name[-1] != '"':
        return name
    out = bytearray()
    body, i = name[1:-1], 0
    while i < len(body):
        c = body[i]
        if c != "\\" or i + 1 == len(body):
            out += c.encode()
            i += 1
        elif body[i + 1] in C_ESCAPES:
            out.append(C_ESCAPES[body[i + 1]])
            i += 2
        else:
            out.append(int(body[i + 1 : i + 4], 8))
            i += 4
    return out.decode(errors="replace")


def _strip(name: str, prefix: str) -> str | None:
    # Git appends a tab to a name containing a space.
    name = _unquote(name.rstrip("\t"))
    if name == "/dev/null":
        return None
    return name.removeprefix(prefix)


def _header_names(rest: str) -> tuple[str, str]:
    """The two names of a `diff --git` line, either of which may be quoted."""
    if rest.startswith('"'):
        end = 1
        while end < len(rest) and rest[end] != '"':
            end += 2 if rest[end] == "\\" else 1
        return rest[: end + 1], rest[end + 2 :]
    if rest.endswith('"') and (start := rest.rfind(' "b/')) != -1:
        return rest[:start], rest[start + 1 :]
    a, _, b = rest.partition(" b/")
    return a, "b/" + b


def parse_diff(diff: str) -> list[FileDiff]:
    """Split a `git diff` into files, walking each hunk by its `@@` counts so
    hunk content is never mistaken for a header."""
    files: list[FileDiff] = []
    cur: FileDiff | None = None
    old_left = new_left = 0
    # Only "\n" ends a diff line; str.splitlines() also splits on form feeds.
    for text in diff.split("\n"):
        if cur is not None and (old_left > 0 or new_left > 0):
            if text.startswith("\\"):
                continue
            cur.lines.append(text if text else " ")
            if text.startswith(("+", " ")) or not text:
                new_left -= 1
            if text.startswith(("-", " ")) or not text:
                old_left -= 1
        elif text.startswith("diff --git "):
            a, b = _header_names(text[len("diff --git ") :])
            cur = FileDiff(_strip(a, "a/"), _strip(b, "b/"))
            files.append(cur)
        elif cur is None:
            continue
        elif text.startswith("new file mode"):
            cur.old_path = None
        elif text.startswith("deleted file mode"):
            cur.new_path = None
        elif text.startswith("rename from "):
            cur.old_path = _unquote(text[len("rename from ") :])
        elif text.startswith("rename to "):
            cur.new_path = _unquote(text[len("rename to ") :])
        elif text.startswith("--- "):
            cur.old_path = _strip(text[4:], "a/")
        elif text.startswith("+++ "):
            cur.new_path = _strip(text[4:], "b/")
        elif m := HUNK.match(text):
            old_count, new_count = m.groups()
            old_left = 1 if old_count is None else int(old_count)
            new_left = 1 if new_count is None else int(new_count)
            cur.hunk_context[len(cur.lines)] = text[m.end() :].strip()
    return files


def glob_re(pattern: str) -> re.Pattern[str]:
    """`**/` matches any number of directories (zero included), `*` stays in one."""
    out = ""
    i = 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out, i = out + "(?:.*/)?", i + 3
        elif pattern.startswith("**", i):
            out, i = out + ".*", i + 2
        elif pattern[i] == "*":
            out, i = out + "[^/]*", i + 1
        else:
            out, i = out + re.escape(pattern[i]), i + 1
    return re.compile(out + r"\Z")


def any_glob(*patterns: str) -> Callable[[str], bool]:
    compiled = [glob_re(p) for p in patterns]
    return lambda path: any(c.match(path) for c in compiled)


is_test = any_glob(
    "tests/**",
    "**/tests/**",
    "**/benches/**",
    "**/tests.rs",
    "**/test_*.py",
    "**/*_test.*",
)
is_source = any_glob("**/*.c", "**/*.h", "**/*.cc", "**/*.cpp", "**/*.hpp", "**/*.rs")
is_test_code = any_glob(*(f"tests/**/*.{e}" for e in ("py", "c", "h", "cc", "cpp", "hpp", "rs")))
# Vendored upstream code: its locks and I/O are not this PR's design.
is_vendored = any_glob("deps/**")
is_test_data = any_glob(
    "tests/**/data/**",
    *(f"tests/**/*.{e}" for e in ("zip", "gz", "rdb", "txt", "csv", "json", "bin", "v3", "pdf")),
)
# Matches the `*.txt` test-data glob, but defines test targets, so it counts.
is_build_file = any_glob("**/CMakeLists.txt")
# A block comment's continuation `*` is followed by a space or the line end, which
# a dereference such as `*err = 1;` never is.
COMMENT = re.compile(r"^\s*(//|/\*|\*/|\*(\s|$))")
# Test doubles and test-support crates that live outside the test directories.
is_test_support = any_glob(
    "**/redis_mock/**",
    "**/mock/**",
    "**/mock.rs",
    "**/mock_*.rs",
    "**/*_test_utils/**",
    "**/*_bencher/**",
    "**/tracing_assert/**",
)
CFG_TEST = re.compile(r"^\s*#\[cfg\(test\)\]\s*$")
RUST_ATTR = re.compile(r"^\s*#\[")
INLINE_MOD = re.compile(r"^(\s*)(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{\s*$")
# A hunk header names only the enclosing item, not its `#[cfg(test)]`.
TEST_MOD_CONTEXT = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?mod\s+\w*tests?\w*\s*\{")


Matcher = Callable[[Sequence[FileDiff]], Iterator[tuple[str, str]]]


@dataclass(frozen=True)
class Rule:
    tier: Tier
    name: str
    match: Matcher


def paths(*patterns: str) -> Matcher:
    hit = any_glob(*patterns)

    def match(files: Sequence[FileDiff]) -> Iterator[tuple[str, str]]:
        for f in files:
            for p in f.paths:
                if hit(p):
                    yield f.path, f"{'deletes' if f.deleted else 'changes'} `{p}`"
                    break

    return match


def hunks(pattern: str, where: Callable[[str], bool] = lambda _: True) -> Matcher:
    """Match an added or removed line, outside comments, in non-test sources."""
    rx = re.compile(pattern)

    def match(files: Sequence[FileDiff]) -> Iterator[tuple[str, str]]:
        for f in files:
            if not is_source(f.path) or is_test(f.path) or is_vendored(f.path):
                continue
            if not where(f.path):
                continue
            for text in f.changed():
                if not COMMENT.match(text) and (m := rx.search(text)):
                    yield f.path, f"`{m.group(0)}` in `{text.strip()[:160]}`"
                    break

    return match


def deleted_test_files(files: Sequence[FileDiff]) -> Iterator[tuple[str, str]]:
    # A move git did not detect as a rename shows as a delete plus an add.
    added = {PurePosixPath(f.new_path).name for f in files if f.old_path is None and f.new_path}
    for f in files:
        if f.deleted and is_test_code(f.path) and PurePosixPath(f.path).name not in added:
            yield f.path, f"deletes test file `{f.path}`"


PY_TEST = re.compile(r"^\s*(?:async\s+)?def\s+(test\w*)\s*\(")
GTEST = re.compile(r"^\s*TEST(?:_F|_P)?\(\s*(\w+)\s*,\s*(\w+)")
RUST_TEST_ATTR = re.compile(r"^\s*#\[(?:\w+::)*(?:test|rstest)\b")
RUST_FN = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?(?:unsafe\s+)?fn\s+(\w+)")


def test_names(f: FileDiff, prefix: str) -> Iterator[str]:
    """Names of the test functions whose definition line is on the changed
    lines of one side (`-` removed, `+` added)."""
    rust = f.path.endswith(".rs")
    # Only Rust marks a test in the code itself; elsewhere a `test_` name is just a name.
    if not rust and not is_test(f.path):
        return
    pending = False
    for changed, text in f.side(prefix):
        if rust:
            if RUST_TEST_ATTR.match(text):
                pending = True
            elif m := RUST_FN.match(text):
                if pending and changed:
                    yield f"rust:{m.group(1)}"
                pending = False
        elif not changed:
            continue
        elif m := PY_TEST.match(text):
            yield f"py:{m.group(1)}"
        elif m := GTEST.match(text):
            yield f"gtest:{m.group(1)}.{m.group(2)}"


def deleted_test_functions(files: Sequence[FileDiff]) -> Iterator[tuple[str, str]]:
    # A name removed in one file and added in any file is a move. A removed name
    # left over is offset by a new name added in the same file, a rename in
    # place. Only what remains is a test the PR deletes.
    removed = [(f.path, Counter(test_names(f, "-"))) for f in files]
    added = {f.path: Counter(test_names(f, "+")) for f in files}
    all_removed = sum((c for _, c in removed), Counter())
    all_added = sum(added.values(), Counter())
    unmatched_removed = all_removed - all_added
    unmatched_added = all_added - all_removed
    for path, names in removed:
        gone = names & unmatched_removed
        unmatched_removed -= gone
        new = added.get(path, Counter()) & unmatched_added
        unmatched_added -= new
        if (n := gone.total() - new.total()) > 0:
            listed = ", ".join(f"`{name.split(':', 1)[1]}`" for name in sorted(gone))
            yield path, f"removes {n} test function(s) not added back; among {listed}"


RULES: tuple[Rule, ...] = (
    Rule(
        Tier.T3,
        "T3 path",
        paths(
            "src/rdb.h",
            "src/legacy_types.c",
            "src/vecsim/**/hnsw_serializer*",
            "src/vecsim/**/svs_serializer*",
            "src/vecsim/**/utils/serializer.h",
            "src/search_disk_api.h",
            "src/search_disk_types.h",
            "src/search_disk.c",
            "src/search_disk.h",
            "src/disk_indexer.c",
            "src/disk_events.c",
            "src/disk_module.c",
            "src/disk_config.c",
            "src/coord/dist_aggregate.c",
            "src/coord/dist_plan.cpp",
            "src/coord/rpnet.c",
            "src/coord/hybrid/**",
            "src/coord/rmr/**",
            "src/concurrent_ctx.c",
            "src/util/workers*",
            "src/gc/**",
            "src/redisearch_rs/index_gc/src/fork/**",
            "src/util/redis_mem_info.c",
            "src/redisearch_rs/rdb_io/**",
            "src/redisearch_rs/trie_rdb/**",
            "src/redisearch_rs/c_entrypoint/trie_rdb_ffi/**",
        ),
    ),
    Rule(
        Tier.T3,
        "RDB I/O",
        hunks(
            r"\bRedisModule_(?:Save|Load)(?:Unsigned|Signed|Double|Float|LongDouble|String"
            r"|StringBuffer|DataTypeToString|DataTypeFromString\w*)\b"
            r"|\bRedisModule_SaveAuxField\b|\b\w+_IOError\b|\baux_(?:save|load)\w*"
            r"|\bRedisModuleTypeAux(?:Save|Load)Func\b"
        ),
    ),
    Rule(Tier.T3, "encoding version", hunks(r"\bINDEX_\w*VERSION\b")),
    Rule(
        Tier.T3,
        "locks and shared state",
        hunks(
            r"\bRedisModule_ThreadSafeContext(?:Try)?(?:Un)?[Ll]ock\b"
            r"|\bpthread_(?:mutex|rwlock|cond|spin)_\w+|\bpthread_create\b"
            r"|\bRedisModule_(?:Create|Acquire|Release)\w*Lock\b"
            r"|\b\w+_(?:Acquire|Release)\w*Lock\b"
            r"|\bstd::sync::(?:Mutex|RwLock|Condvar)\b|\bstd::thread::spawn\b"
            r"|\bAtomic[A-Z]\w*|\b_Atomic\b|\b__atomic_\w+|\batomic_\w+"
        ),
    ),
    Rule(
        Tier.T3,
        "command registration",
        hunks(
            r"\bDEFINE_COMMAND\(|\bRedisModule_(?:CreateCommand|CreateSubcommand"
            r"|SetCommandACLCategories|AddACLCategory)\b|\bCreateCommandWithAcl\b|\"_FT\.",
            where=lambda p: p == "src/module.c",
        ),
    ),
    Rule(
        Tier.T2,
        "agent instruction files",
        paths(
            ".skills/**",
            "**/.skills/**",
            ".claude/**",
            "**/.claude/**",
            ".agents/**",
            "**/.agents/**",
            ".cursor/**",
            "**/.cursor/**",
            "**/AGENTS.md",
            "**/CLAUDE.md",
            ".github/copilot-instructions.md",
        ),
    ),
    Rule(Tier.T2, "deleted test file", deleted_test_files),
    Rule(Tier.T2, "deleted test function", deleted_test_functions),
)


def generated(path: str, exists: Callable[[str], bool]) -> bool:
    p = PurePosixPath(path)
    if p.name == "Cargo.lock":
        return True
    if p.parent.as_posix() == "src/redisearch_rs/headers" and p.suffix == ".h":
        return True
    if p.suffix == ".c" and exists(str(p.with_suffix(".rl"))):  # Ragel
        return True
    return p.name in ("parser.c", "parser.h") and exists(str(p.with_name("parser.y")))  # Lemon


def code_lines(f: FileDiff) -> int:
    """Added and removed lines that are neither blank nor comments, outside
    inline Rust test modules.

    A test module is a `mod name {` right after `#[cfg(test)]`, up to the `}`
    at its indentation, or a hunk whose header names a `mod tests {`. Each
    hunk starts outside a test module unless its header says otherwise, and
    both sides of the diff share one walk, so this is an estimate.
    """
    rust = f.path.endswith(".rs")
    pending = False
    test_mod_end: str | None = None  # the line that closes the test module
    n = 0
    for i, line in enumerate(f.lines):
        text = line[1:]
        if rust and i in f.hunk_context:
            # Lines between hunks are unseen, so each hunk starts from its header alone.
            pending = False
            test_mod_end = "}" if TEST_MOD_CONTEXT.match(f.hunk_context[i]) else None
        if rust and test_mod_end is None:
            if CFG_TEST.match(text):
                pending = True
            elif pending and not RUST_ATTR.match(text):
                if m := INLINE_MOD.match(text):
                    test_mod_end = m.group(1) + "}"
                pending = False
        in_tests = test_mod_end is not None
        if in_tests and text.rstrip() == test_mod_end:
            test_mod_end = None
        if line[:1] in "+-" and not in_tests and text.strip() and not COMMENT.match(text):
            n += 1
    return n


def changed_lines(files: Sequence[FileDiff], exists: Callable[[str], bool]) -> dict[str, int]:
    """Changed lines three ways: `raw`; `counted`, without generated files and
    test data, for the T1 and split limits; and `code`, product source only,
    for the small-fix limit."""
    in_diff = {p for f in files for p in f.paths}

    def known(p: str) -> bool:
        return p in in_diff or exists(p)

    raw = counted = code = 0
    for f in files:
        n = sum(1 for _ in f.changed())
        raw += n
        if generated(f.path, known):
            continue
        if not (is_test_data(f.path) and not is_build_file(f.path)):
            counted += n
        excluded = is_test(f.path) or is_test_support(f.path) or is_vendored(f.path)
        if is_source(f.path) and not excluded:
            code += code_lines(f)
    return {"raw": raw, "counted": counted, "code": code}


def compute_floor(diff: str, exists: Callable[[str], bool] = lambda p: Path(p).exists()) -> dict:
    files = parse_diff(diff)
    findings = [
        Finding(rule.tier, rule.name, path, evidence)
        for rule in RULES
        for path, evidence in rule.match(files)
    ]
    tier = max((f.tier for f in findings), default=Tier.T0)
    return {
        "tier": tier.name,
        "findings": [{**asdict(f), "tier": f.tier.name} for f in findings],
        "changed_lines": changed_lines(files, exists),
    }


RISK_LABEL = re.compile(r"^risk:(T[0-3])$")
# A run this long copied from the internal procedure page counts as quoting it.
QUOTE_WORDS = 12
WORD = re.compile(r"[a-z0-9]+")
TAG = re.compile(r"<[^>]*>")


def _shingles(text: str) -> set[tuple[str, ...]]:
    words = WORD.findall(html.unescape(TAG.sub(" ", text)).lower())
    return {tuple(words[i : i + QUOTE_WORDS]) for i in range(len(words) - QUOTE_WORDS + 1)}


def leaks(comment: str, secrets: Iterable[str], procedure: str) -> bool:
    """Whether the session's comment holds a secret or quotes the procedure.

    The prompt forbids both, but the session reads untrusted PR text, so this
    is the check that keeps a prompt-injected comment off the public PR. It
    catches verbatim copies only, not encoded or reworded ones.
    """
    if any(s and s in comment for s in secrets):
        return True
    return bool(procedure) and not _shingles(comment).isdisjoint(_shingles(procedure))


def parse_claude(raw: object) -> dict | None:
    """The session's output, or None when it is missing or malformed."""
    if not isinstance(raw, dict):
        return None
    if raw.get("tier") not in Tier.__members__:
        return None
    if not isinstance(raw.get("experimental"), bool) or not isinstance(raw.get("comment"), str):
        return None
    return raw


def decide(
    floor: dict,
    claude: dict | None,
    labels: Iterable[str],
    secrets: Iterable[str] = (),
    procedure: str = "",
) -> dict:
    labels = list(labels)
    floor_tier = Tier[floor["tier"]]
    existing = [Tier[m.group(1)] for lbl in labels if (m := RISK_LABEL.match(lbl))]
    existing_max = max(existing, default=None)
    assessed = max(floor_tier, Tier[claude["tier"]]) if claude else floor_tier
    final = max(assessed, existing_max) if existing_max is not None else assessed
    experimental = "experimental" in labels or bool(claude and claude["experimental"])

    add = [final.label] if final not in existing else []
    if experimental and "experimental" not in labels:
        add.append("experimental")
    remove = [t.label for t in sorted(set(existing)) if t != final]

    final_labels = [final.label] + (["experimental"] if experimental else [])
    lines = [
        MARKER,
        f"**Review tier: `{final.label}`**" + (" + `experimental`" if experimental else ""),
    ]
    if assessed < final:
        lines.append(
            f"\nThe PR already had `{final.label}`, so it stays: a tier can be raised, never lowered."
        )
    findings = floor.get("findings", [])
    if findings:
        by_rule: dict[str, list[str]] = {}
        for f in findings:
            by_rule.setdefault(f"{f['rule']} ({f['tier']})", []).append(f"`{f['path']}`")
        parts = []
        for rule, where in by_rule.items():
            more = f" and {len(where) - 3} more" if len(where) > 3 else ""
            parts.append(f"{rule}: {', '.join(where[:3])}{more}")
        lines.append(f"\n**Floor `{floor_tier.label}` from the diff.** " + "; ".join(parts) + ".")
    else:
        lines.append(f"\n**Floor `{floor_tier.label}`:** no rule in the diff matched.")
    cl = floor.get("changed_lines")
    if cl:
        code = f", {cl['code']} code" if "code" in cl else ""
        lines.append(f"Changed lines: {cl['counted']} counted, {cl['raw']} raw{code}.")
    if claude and leaks(claude["comment"], secrets, procedure):
        lines.append(
            "\nThe review-tier session's comment was withheld because it failed the "
            "workflow's disclosure check; the tier above still applies."
        )
    elif claude:
        lines.append("\n" + claude["comment"].strip())
    else:
        lines.append(
            "\nThe review-tier session returned no assessment, so this is the floor alone. "
            "Re-add the `review-tier` label to try again."
        )
    body = "\n".join(lines)
    if len(body) > MAX_COMMENT:
        body = body[:MAX_COMMENT] + "\n\n*Truncated.*"
    return {
        "tier": final.name,
        "labels": final_labels,
        "add": add,
        "remove": remove,
        "marker": MARKER,
        "body": body,
    }


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    fl = sub.add_parser("floor", help="compute the floor tier of a diff")
    fl.add_argument("--diff", required=True, help="unified diff file")
    de = sub.add_parser("decide", help="merge the floor, the session output and the labels")
    de.add_argument("--floor", required=True, help="floor.json from `floor`")
    de.add_argument("--claude", help="the session's structured output JSON file; may be absent")
    de.add_argument("--labels", required=True, help="JSON list of the PR's current label names")
    de.add_argument("--procedure", help="the procedure page, which the comment must not quote")
    args = ap.parse_args(argv)

    root = Path.cwd().resolve()

    def contained(name: str) -> Path:
        # The workflow passes fixed paths under the job's workspace; refuse anything else.
        path = Path(name).resolve()
        if not path.is_relative_to(root):
            ap.error(f"{name} is outside the working directory")
        return path

    if args.cmd == "floor":
        result = compute_floor(contained(args.diff).read_text(errors="replace"))
    else:
        raw = None
        claude_file = contained(args.claude) if args.claude else None
        if claude_file and claude_file.is_file():
            try:
                raw = json.loads(claude_file.read_text() or "null")
            except json.JSONDecodeError:
                raw = None
        procedure = contained(args.procedure).read_text() if args.procedure else ""
        # From the environment, not argv, so the values stay out of the process list.
        secrets = os.environ.get("REVIEW_TIER_SECRETS", "").split("\n")
        result = decide(
            json.loads(contained(args.floor).read_text()),
            parse_claude(raw),
            json.loads(args.labels),
            secrets=secrets,
            procedure=procedure,
        )
    json.dump(result, sys.stdout, indent=2)
    print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
