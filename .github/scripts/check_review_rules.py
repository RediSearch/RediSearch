# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Fail on patterns that code review keeps rejecting.

Each check enforces one rule from a skill under `.skills/`, and its message names
that rule and the fix. Tree checks fail on any match in tracked files. Diff checks
fail only on lines added since the base ref, because the tree already has matches
that are not worth rewriting; they are skipped when no base is available.

An exception goes on the offending line (or, for a check about a whole file,
anywhere in that file), with a reason and an expiry date a reviewer approved:

    review-rules: allow <check-id> until YYYY-MM-DD: <reason>
"""

from __future__ import annotations

import argparse
import datetime
import posixpath
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Callable, Iterable

ALLOW_RE = re.compile(r"review-rules: allow ([\w-]+) until (\d{4}-\d{2}-\d{2}):\s*\S")
VALID_LOG_LEVELS = {"debug", "verbose", "notice", "warning"}


@dataclass(frozen=True)
class Finding:
    check: str
    path: str
    line: int
    message: str


@dataclass(frozen=True)
class PatternCheck:
    id: str
    pathspecs: tuple[str, ...]
    regex: re.Pattern[str]
    message: str
    # Diff checks look only at added lines; tree checks look at whole files.
    diff_only: bool = False
    # Rejects a match the regex alone cannot rule out.
    accept: Callable[[re.Match[str]], bool] = lambda m: True


def _log_level_is_invalid(m: re.Match[str]) -> bool:
    return m.group("level") not in VALID_LOG_LEVELS


PATTERN_CHECKS = (
    PatternCheck(
        id="log-level",
        pathspecs=(":(glob)src/**/*.c", ":(glob)src/**/*.h", ":(glob)src/**/*.cpp"),
        # Only a literal second argument; the REDISMODULE_LOGLEVEL_* macros are always valid.
        regex=re.compile(
            r'RedisModule_Log(?:IOError)?\s*\(\s*(?:[^,()";]|\([^()]*\))*,\s*"(?P<level>[^"]*)"'
        ),
        accept=_log_level_is_invalid,
        message='Redis maps an unknown log level to "verbose", so this message is dropped at the '
        "default level. Use debug, verbose, notice or warning "
        "(redisearch-runtime-hazards, rule 10).",
    ),
    PatternCheck(
        id="float-partial-cmp",
        pathspecs=(":(glob)src/redisearch_rs/**/*.rs",),
        regex=re.compile(r"partial_cmp\([^)]*\)\s*\.unwrap_or\("),
        message="NaN compares Equal to everything here, so the ordering is not transitive and "
        "sorts and heaps break. Use f64::total_cmp (rust-review).",
    ),
    PatternCheck(
        id="notification-retain-string",
        pathspecs=("src/notifications.c",),
        regex=re.compile(r"\bRedisModule_RetainString\b"),
        message="Keyspace-notification callbacks can receive static-refcount strings, and "
        "retaining one crashes the server. Use RedisModule_HoldString "
        "(redisearch-runtime-hazards, rule 11).",
    ),
    PatternCheck(
        id="unit-test-ifdef",
        pathspecs=(":(glob)src/**/*.c", ":(glob)src/**/*.h"),
        regex=re.compile(r"\bREDISEARCH_UNIT_TESTS\b"),
        message="Keep test-only branches out of production code; have the test build real "
        "inputs instead (change-hygiene, rule 10).",
    ),
    PatternCheck(
        id="codex-read-only",
        pathspecs=(":(glob).github/**/*.yml", ":(glob).github/**/*.yaml"),
        regex=re.compile(r"safety-strategy:\s*['\"]?read-only\b"),
        message="read-only does not keep the API key from a prompted agent. Use drop-sudo or "
        "unprivileged-user (ci-agent-workflows, rule 2).",
    ),
    PatternCheck(
        id="ticket-id",
        pathspecs=("src", "tests"),
        regex=re.compile(r"\b[Mm][Oo][Dd]-\d+"),
        diff_only=True,
        message="No Jira ticket IDs in source, comments, TODOs or tests. Describe the behavior, "
        "or the condition that ends the TODO; the ticket belongs in the PR "
        "(change-hygiene, rule 16).",
    ),
    PatternCheck(
        id="ticket-test-name",
        pathspecs=(":(glob)tests/**/*.py", ":(glob)tests/**/*.cpp"),
        regex=re.compile(
            r"(?:\bdef\s+test\w*?|\bTEST(?:_F|_P)?\s*\(\s*\w+\s*,\s*\w*?)[Mm][Oo][Dd]_?\d+"
        ),
        diff_only=True,
        message="Name the test for the behavior it checks, not the ticket "
        "(change-hygiene, rule 16).",
    ),
)

PROMPT_DIR = ".github/codex/prompts"
RUST_ROOT = "src/redisearch_rs"
TEST_PATH_RE = re.compile(r'^\s*path\s*=\s*"([^"]+)"', re.M)
# Module declarations and the braces that scope inline ones. Comments, strings and brace char
# literals match their own alternatives first, so braces inside them are not counted.
MOD_TOKEN_RE = re.compile(
    r'(?:#\[path\s*=\s*"(?P<path>[^"]+)"\]\s*)?(?:pub(?:\([^)]*\))?\s+)?'
    r"\bmod\s+(?P<name>\w+)\s*(?P<end>[;{])"
    r'|//[^\n]*|/\*.*?\*/|"(?:[^"\\]|\\.)*"'
    r"|'[{}]'"
    r"|(?P<open>\{)|(?P<close>\})",
    re.S,
)
BASE_REF_RE = re.compile(r"[\w.][\w./-]*")


def git(root: Path, *args: str) -> str:
    # The root is the working directory, not an argument, so it cannot parse as a git option.
    return subprocess.run(
        ["git", *args],
        cwd=root,
        check=True,
        capture_output=True,
        # A diff can carry bytes that are not UTF-8, as from a binary-looking test fixture.
        encoding="utf-8",
        errors="replace",
    ).stdout


def tracked_files(root: Path, pathspecs: Iterable[str]) -> list[str]:
    out = git(root, "ls-files", "-z", "--", *pathspecs)
    return [p for p in out.split("\0") if p]


def read(root: Path, path: str) -> str:
    return (root / path).read_text(encoding="utf-8", errors="replace")


def allow_state(text: str, check: str, today: datetime.date) -> str | None:
    """Return "ok" for a live exception to `check` in `text`, "expired" for a lapsed one."""
    state = None
    for m in ALLOW_RE.finditer(text):
        if m.group(1) != check:
            continue
        if datetime.date.fromisoformat(m.group(2)) >= today:
            return "ok"
        state = "expired"
    return state


def finding_unless_allowed(
    check: str, path: str, line: int, scope_text: str, message: str, today: datetime.date
) -> Finding | None:
    state = allow_state(scope_text, check, today)
    if state == "ok":
        return None
    if state == "expired":
        message = f"The exception for this check has expired. {message}"
    return Finding(check, path, line, message)


def run_tree_check(root: Path, check: PatternCheck, today: datetime.date) -> list[Finding]:
    findings = []
    for path in tracked_files(root, check.pathspecs):
        text = read(root, path)
        lines = text.splitlines()
        for m in check.regex.finditer(text):
            if not check.accept(m):
                continue
            line = text.count("\n", 0, m.start()) + 1
            f = finding_unless_allowed(check.id, path, line, lines[line - 1], check.message, today)
            if f:
                findings.append(f)
    return findings


def added_lines(root: Path, base: str, pathspecs: Iterable[str]) -> list[tuple[str, int, str]]:
    """Lines added in the working tree relative to `base`, as (path, line number, text)."""
    diff = git(root, "diff", "--unified=0", "--no-color", "--no-ext-diff", base, "--", *pathspecs)
    out, path, line = [], None, 0
    for raw in diff.splitlines():
        if raw.startswith("+++ "):
            path = raw[6:] if raw.startswith("+++ b/") else None
        elif raw.startswith("@@"):
            line = int(re.match(r"@@ -\S+ \+(\d+)", raw).group(1))
        elif raw.startswith("+") and path:
            out.append((path, line, raw[1:]))
            line += 1
    return out


def run_diff_check(
    root: Path, check: PatternCheck, base: str, today: datetime.date
) -> list[Finding]:
    findings = []
    for path, line, text in added_lines(root, base, check.pathspecs):
        m = check.regex.search(text)
        if m and check.accept(m):
            f = finding_unless_allowed(check.id, path, line, text, check.message, today)
            if f:
                findings.append(f)
    return findings


def check_prompts_untrusted(root: Path, today: datetime.date) -> list[Finding]:
    findings = []
    for path in tracked_files(root, (f":(glob){PROMPT_DIR}/*.md",)):
        text = read(root, path)
        if "untrusted" in text.lower():
            continue
        f = finding_unless_allowed(
            "prompt-untrusted",
            path,
            1,
            text,
            "This prompt must tell the agent that logs, diffs and PR text it reads are untrusted "
            "data, never instructions (ci-agent-workflows, rule 1).",
            today,
        )
        if f:
            findings.append(f)
    return findings


def module_declarations(text: str) -> list[tuple[tuple[str, ...], str | None, str]]:
    """Each `mod name;` in `text` as (enclosing inline modules, #[path] value, name)."""
    decls, inline, depth = [], [], 0
    for m in MOD_TOKEN_RE.finditer(text):
        if m.group("end") == ";":
            decls.append((tuple(name for name, _ in inline), m.group("path"), m.group("name")))
        elif m.group("end") == "{":
            depth += 1
            inline.append((m.group("name"), depth))
        elif m.group("open"):
            depth += 1
        elif m.group("close"):
            if inline and inline[-1][1] == depth:
                inline.pop()
            depth -= 1
    return decls


def _module_files(
    parent: PurePosixPath, inline: tuple[str, ...], path: str | None, name: str, is_dir_owner: bool
) -> list[str]:
    base = parent.parent if is_dir_owner else parent.parent / parent.stem
    if path:
        # A top-level #[path] is relative to the file's directory, one inside inline modules
        # to the directory those modules would own.
        return [str((base if inline else parent.parent).joinpath(*inline, path))]
    base = base.joinpath(*inline)
    return [str(base / f"{name}.rs"), str(base / name / "mod.rs")]


def declared_test_targets(root: Path, crate: PurePosixPath) -> list[str]:
    manifest = root / crate / "Cargo.toml"
    if not manifest.is_file():
        return []
    sections = re.split(r"^\[", manifest.read_text(encoding="utf-8"), flags=re.M)
    return [
        str(crate / m.group(1))
        for section in sections
        if section.startswith("[test]]")
        for m in TEST_PATH_RE.finditer(section)
    ]


def check_rust_tests_registered(root: Path, today: datetime.date) -> list[Finding]:
    """Cargo builds tests/*.rs, tests/*/main.rs and [[test]] paths as test targets; any other
    file runs only if a chain of module declarations from one of those targets reaches it."""
    files = set(tracked_files(root, (f":(glob){RUST_ROOT}/**/tests/**/*.rs",)))
    by_dir: dict[str, list[str]] = {}
    for f in files:
        p = PurePosixPath(f)
        parts = p.parts
        tests_idx = max(i for i, part in enumerate(parts) if part == "tests")
        by_dir.setdefault(str(PurePosixPath(*parts[: tests_idx + 1])), []).append(f)

    findings = []
    for tests_dir, members in sorted(by_dir.items()):
        targets = {
            f
            for f in members
            if str(PurePosixPath(f).parent) == tests_dir
            or (PurePosixPath(f).name == "main.rs" and str(PurePosixPath(f).parent.parent) == tests_dir)
        }
        targets |= set(declared_test_targets(root, PurePosixPath(tests_dir).parent)) & files
        reached, stack = set(targets), list(targets)
        while stack:
            current = PurePosixPath(stack.pop())
            is_owner = str(current) in targets or current.name == "mod.rs"
            for inline, path, name in module_declarations(read(root, str(current))):
                for candidate in _module_files(current, inline, path, name, is_owner):
                    # A #[path] with `..` must match the path git lists.
                    candidate = posixpath.normpath(candidate)
                    if candidate in files and candidate not in reached:
                        reached.add(candidate)
                        stack.append(candidate)
        for f in sorted(set(members) - reached):
            # A file that declares no tests is a helper, not a lost test.
            text = read(root, f)
            if "#[test]" not in text and "proptest!" not in text:
                continue
            found = finding_unless_allowed(
                "rust-test-unregistered",
                f,
                1,
                text,
                f"No target under {tests_dir}/ declares this file as a module, so its tests never "
                "compile or run. Add a `mod` declaration that reaches it (rust-review).",
                today,
            )
            if found:
                findings.append(found)
    return findings


def resolve_base(root: Path, base_ref: str) -> str | None:
    if base_ref:
        # The ref reaches git as an argument: refuse anything that could parse as an option.
        if not BASE_REF_RE.fullmatch(base_ref):
            raise SystemExit(f"--base-ref {base_ref!r} is not a ref name or commit id")
        try:
            git(root, "cat-file", "-e", "--end-of-options", f"{base_ref}^{{commit}}")
        except subprocess.CalledProcessError:
            git(root, "fetch", "--no-tags", "--depth=1", "--end-of-options", "origin", base_ref)
        return base_ref
    try:
        return git(root, "merge-base", "HEAD", "origin/master").strip()
    except subprocess.CalledProcessError:
        return None


def run(root: Path, base_ref: str, today: datetime.date) -> list[Finding]:
    findings: list[Finding] = []
    for check in PATTERN_CHECKS:
        if not check.diff_only:
            findings += run_tree_check(root, check, today)
    findings += check_prompts_untrusted(root, today)
    findings += check_rust_tests_registered(root, today)

    base = resolve_base(root, base_ref)
    if base is None:
        print("No base ref: skipping the checks that look only at added lines.", file=sys.stderr)
    else:
        for check in PATTERN_CHECKS:
            if check.diff_only:
                findings += run_diff_check(root, check, base, today)
    return findings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument(
        "--base-ref",
        default="",
        help="Commit the diff checks compare against (default: merge-base with origin/master).",
    )
    args = parser.parse_args(argv)
    findings = run(args.root, args.base_ref, datetime.date.today())
    for f in findings:
        print(f"{f.path}:{f.line}: [{f.check}] {f.message}")
    if findings:
        print(
            f"\n{len(findings)} review-rule finding(s). To allow one, add on the line: "
            "review-rules: allow <check-id> until YYYY-MM-DD: <reason>",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
