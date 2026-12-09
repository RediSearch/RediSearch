# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import review_tier  # noqa: E402


def modified(path: str, *lines: str) -> str:
    old = sum(1 for t in lines if t[0] in " -")
    new = sum(1 for t in lines if t[0] in " +")
    body = "".join(t + "\n" for t in lines)
    return (
        f"diff --git a/{path} b/{path}\nindex 1111111..2222222 100644\n"
        f"--- a/{path}\n+++ b/{path}\n@@ -1,{old} +1,{new} @@\n{body}"
    )


def deleted(path: str, *lines: str) -> str:
    body = "".join("-" + t + "\n" for t in lines)
    return (
        f"diff --git a/{path} b/{path}\ndeleted file mode 100644\n"
        f"--- a/{path}\n+++ /dev/null\n@@ -1,{len(lines)} +0,0 @@\n{body}"
    )


def added(path: str, *lines: str) -> str:
    body = "".join("+" + t + "\n" for t in lines)
    return (
        f"diff --git a/{path} b/{path}\nnew file mode 100644\n"
        f"--- /dev/null\n+++ b/{path}\n@@ -0,0 +1,{len(lines)} @@\n{body}"
    )


def floor(*parts: str) -> dict:
    return review_tier.compute_floor("".join(parts), exists=lambda _: False)


def rules(result: dict) -> set[tuple[str, str]]:
    return {(f["rule"], f["path"]) for f in result["findings"]}


class FloorTests(unittest.TestCase):
    def test_docs_only_diff_is_t0(self) -> None:
        result = floor(modified("docs/guide.md", " intro", "-old", "+new"))
        self.assertEqual(result["tier"], "T0")
        self.assertEqual(result["findings"], [])
        self.assertEqual(result["changed_lines"], {"raw": 2, "counted": 2, "code": 0})

    def test_t3_path(self) -> None:
        result = floor(modified("src/gc/gc.c", "-int a;", "+int b;"))
        self.assertEqual(result["tier"], "T3")
        self.assertEqual(rules(result), {("T3 path", "src/gc/gc.c")})

    def test_double_star_matches_zero_directories(self) -> None:
        result = floor(modified("src/vecsim/utils/serializer.h", "-a", "+b"))
        self.assertEqual(rules(result), {("T3 path", "src/vecsim/utils/serializer.h")})

    def test_renamed_out_of_a_t3_path(self) -> None:
        diff = (
            "diff --git a/src/gc/x.c b/src/util/x.c\nsimilarity index 100%\n"
            "rename from src/gc/x.c\nrename to src/util/x.c\n"
        )
        self.assertEqual(rules(floor(diff)), {("T3 path", "src/util/x.c")})

    def test_rdb_io_hunk(self) -> None:
        result = floor(modified("src/spec.c", " x", "+  RedisModule_SaveUnsigned(rdb, n);"))
        self.assertEqual(rules(result), {("RDB I/O", "src/spec.c")})

    def test_encoding_version_hunk(self) -> None:
        result = floor(
            modified(
                "src/spec.h",
                "-#define INDEX_CURRENT_VERSION 29",
                "+#define INDEX_CURRENT_VERSION 30",
            )
        )
        self.assertEqual(rules(result), {("encoding version", "src/spec.h")})

    def test_lock_hunk(self) -> None:
        result = floor(modified("src/query.c", "+  RedisModule_ThreadSafeContextLock(ctx);"))
        self.assertEqual(rules(result), {("locks and shared state", "src/query.c")})

    def test_rust_atomic_hunk(self) -> None:
        result = floor(
            modified("src/redisearch_rs/x/src/lib.rs", "+use std::sync::atomic::AtomicU32;")
        )
        self.assertEqual(result["tier"], "T3")

    def test_command_registration_only_in_module_c(self) -> None:
        line = '+    DEFINE_COMMAND("FT.NEW", SafeCmd(H), "readonly", NULL, SET_COMMAND_INFO, "", true, k, false),'
        self.assertEqual(
            rules(floor(modified("src/module.c", line))), {("command registration", "src/module.c")}
        )
        self.assertEqual(floor(modified("src/other.c", line))["tier"], "T0")

    def test_hunk_patterns_skip_tests_and_comments(self) -> None:
        result = floor(
            modified("tests/cpptests/test_rdb.cpp", "+  RedisModule_SaveUnsigned(rdb, n);"),
            modified("src/spec.c", "+  // RedisModule_SaveUnsigned is called below"),
        )
        self.assertEqual(result["tier"], "T0")

    def test_agent_instruction_files(self) -> None:
        result = floor(
            modified("src/coord/CLAUDE.md", "+rule"), modified(".skills/x/SKILL.md", "+rule")
        )
        self.assertEqual(result["tier"], "T2")
        self.assertEqual(
            rules(result),
            {
                ("agent instruction files", "src/coord/CLAUDE.md"),
                ("agent instruction files", ".skills/x/SKILL.md"),
            },
        )

    def test_deleted_test_file(self) -> None:
        result = floor(deleted("tests/pytests/test_old.py", "def helper():", "    pass"))
        self.assertEqual(rules(result), {("deleted test file", "tests/pytests/test_old.py")})

    def test_deleted_test_function(self) -> None:
        result = floor(
            modified(
                "tests/pytests/test_a.py",
                " import x",
                "-def testGone(env):",
                "-    env.assertTrue(1)",
            )
        )
        self.assertEqual(rules(result), {("deleted test function", "tests/pytests/test_a.py")})

    def test_deleted_gtest_and_rust_test(self) -> None:
        result = floor(
            modified("tests/cpptests/test_a.cpp", "-TEST_F(Suite, Gone) {", "-}"),
            modified("src/redisearch_rs/x/src/lib.rs", " #[test]", "-fn gone() {}"),
        )
        self.assertEqual(
            rules(result),
            {
                ("deleted test function", "tests/cpptests/test_a.cpp"),
                ("deleted test function", "src/redisearch_rs/x/src/lib.rs"),
            },
        )

    def test_moved_test_function_is_not_deleted(self) -> None:
        result = floor(
            modified("tests/pytests/test_a.py", " import x", "-def test_moved(env):", "-    pass"),
            modified("tests/pytests/test_b.py", " import x", "+def test_moved(env):", "+    pass"),
        )
        self.assertEqual(result["tier"], "T0")

    def test_test_renamed_in_place_is_not_deleted(self) -> None:
        result = floor(
            modified("tests/cpptests/test_a.cpp", "-TEST(GC, OldName) {", "+TEST(GC, NewName) {")
        )
        self.assertEqual(result["tier"], "T0")

    def test_test_renamed_in_place_in_a_renamed_file_is_not_deleted(self) -> None:
        diff = (
            "diff --git a/tests/pytests/test_a.py b/tests/pytests/test_b.py\n"
            "similarity index 90%\n"
            "rename from tests/pytests/test_a.py\nrename to tests/pytests/test_b.py\n"
            "--- a/tests/pytests/test_a.py\n+++ b/tests/pytests/test_b.py\n"
            "@@ -1,2 +1,2 @@\n import x\n-def test_old(env):\n+def test_new(env):\n"
        )
        self.assertEqual(floor(diff)["tier"], "T0")

    def test_test_named_helper_outside_tests_is_not_a_test(self) -> None:
        result = floor(
            modified("sbin/tools/check.py", " import x", "-def test_connection(host):"),
            modified("src/util/x.c", "-  TEST(a, b);"),
        )
        self.assertEqual(result["tier"], "T0")

    def test_quoted_path_matches_its_rule(self) -> None:
        name = '"src/gc/f\\303\\251\\"x.c"'
        diff = (
            f'diff --git "a/{name[1:]} "b/{name[1:]}\nindex 1111111..2222222 100644\n'
            f'--- "a/{name[1:]}\n+++ "b/{name[1:]}\n@@ -1 +1 @@\n-a\n+b\n'
        )
        self.assertEqual(rules(floor(diff)), {("T3 path", 'src/gc/fé"x.c')})

    def test_mode_only_change(self) -> None:
        diff = "diff --git a/src/gc/gc.c b/src/gc/gc.c\nold mode 100644\nnew mode 100755\n"
        result = floor(diff)
        self.assertEqual(rules(result), {("T3 path", "src/gc/gc.c")})
        self.assertEqual(result["changed_lines"], {"raw": 0, "counted": 0, "code": 0})

    def test_rename_with_an_edit(self) -> None:
        diff = (
            "diff --git a/src/util/x.c b/src/gc/x.c\nsimilarity index 90%\n"
            "rename from src/util/x.c\nrename to src/gc/x.c\n"
            "--- a/src/util/x.c\n+++ b/src/gc/x.c\n@@ -1 +1 @@\n-a\n+b\n"
        )
        files = review_tier.parse_diff(diff)
        self.assertEqual(
            [(f.old_path, f.new_path) for f in files], [("src/util/x.c", "src/gc/x.c")]
        )
        self.assertEqual(rules(floor(diff)), {("T3 path", "src/gc/x.c")})

    def test_moved_test_file_is_not_deleted(self) -> None:
        result = floor(
            deleted("tests/pytests/test_a.py", "def test_x(env):", "    pass"),
            added("tests/pytests/sub/test_a.py", "def test_x(env):", "    pass"),
        )
        self.assertEqual(result["tier"], "T0")

    def test_generated_files_are_not_counted(self) -> None:
        result = floor(
            modified("src/query_parser/v2/parser.y", "-a", "+b"),
            modified("src/query_parser/v2/parser.c", "-a", "+b", "+c"),
            modified("Cargo.lock", "+x"),
            modified("src/redisearch_rs/headers/foo.h", "+x"),
            modified("tests/cpptests/vecsim/unit/data/v.bin", "+x"),
        )
        self.assertEqual(result["changed_lines"], {"raw": 8, "counted": 2, "code": 0})

    def test_test_cmakelists_is_counted(self) -> None:
        result = floor(
            modified("tests/cpptests/CMakeLists.txt", "-a", "+b"),
            modified("tests/pytests/data/words.txt", "+x"),
        )
        self.assertEqual(result["changed_lines"], {"raw": 3, "counted": 2, "code": 0})

    def test_code_lines_skip_tests_comments_and_blank_lines(self) -> None:
        result = floor(
            modified(
                "src/query.c",
                " int a;",
                "-int b = 1;",
                "+int b = 2;",
                "+",
                "+// why",
                "+/* start",
                "+ * more",
                "+ *",
                "+ */",
            ),
            modified("tests/pytests/test_query.py", "+def test_fix(env):", "+    pass"),
            modified("tests/cpptests/test_cpp_query.cpp", "+TEST_F(Q, Fix) {}"),
            modified("src/redisearch_rs/redis_mock/src/call.rs", "+fn mocked() {}"),
            modified(
                "src/redisearch_rs/rqe_iterators_test_utils/src/mock_context.rs", "+fn m() {}"
            ),
            modified("src/redisearch_rs/geo_bencher/build.rs", "+fn main() {}"),
            modified("deps/rmutil/util.c", "+int x;"),
        )
        self.assertEqual(result["changed_lines"]["code"], 2)
        self.assertEqual(result["changed_lines"]["counted"], 15)

    def test_code_lines_count_a_pointer_write(self) -> None:
        result = floor(modified("src/query.c", "+  *err = 1;", "+  *(char**)out = s;"))
        self.assertEqual(result["changed_lines"]["code"], 2)

    def test_pointer_write_matches_a_hunk_rule(self) -> None:
        result = floor(modified("src/query.c", "+*lock = pthread_mutex_lock(&m);"))
        self.assertEqual(result["tier"], "T3")

    def test_code_lines_skip_an_inline_rust_test_module(self) -> None:
        result = floor(
            modified(
                "src/redisearch_rs/foo/src/lib.rs",
                "-fn f() -> u8 { 1 }",
                "+fn f() -> u8 { 2 }",
                " ",
                "+#[cfg(test)]",
                "+mod tests {",
                "+    #[test]",
                "+    fn fixed() {",
                "+        assert_eq!(super::f(), 2);",
                "+    }",
                "+}",
                "+fn g() {}",
            )
        )
        # `#[cfg(test)]` itself counts: it sits outside the module.
        self.assertEqual(result["changed_lines"]["code"], 4)

    def test_code_lines_skip_a_hunk_inside_mod_tests(self) -> None:
        diff = (
            "diff --git a/src/redisearch_rs/foo/src/lib.rs b/src/redisearch_rs/foo/src/lib.rs\n"
            "--- a/src/redisearch_rs/foo/src/lib.rs\n+++ b/src/redisearch_rs/foo/src/lib.rs\n"
            "@@ -1,1 +1,1 @@ impl Foo {\n-    let a = 1;\n+    let a = 2;\n"
            "@@ -40,1 +40,2 @@ mod tests {\n     #[test]\n+    fn more() {}\n"
        )
        result = review_tier.compute_floor(diff, exists=lambda _: False)
        self.assertEqual(result["changed_lines"]["code"], 2)

    def test_code_lines_resume_in_the_hunk_after_a_test_module(self) -> None:
        path = "src/redisearch_rs/foo/src/lib.rs"
        diff = (
            f"diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n"
            "@@ -1,2 +1,3 @@\n #[cfg(test)]\n mod tests {\n+    fn helper() {}\n"
            "@@ -90,1 +91,2 @@ fn later() {\n     let a = 1;\n+    let b = 2;\n"
        )
        result = review_tier.compute_floor(diff, exists=lambda _: False)
        self.assertEqual(result["changed_lines"]["code"], 1)

    def test_cfg_test_on_an_out_of_line_module_is_code(self) -> None:
        result = floor(
            modified(
                "src/redisearch_rs/foo/src/lib.rs", "+#[cfg(test)]", "+mod tests;", "+fn g() {}"
            )
        )
        self.assertEqual(result["changed_lines"]["code"], 3)

    def test_cli_writes_floor_json(self) -> None:
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as d:
            diff = Path(d, "pr.diff")
            diff.write_text(modified("src/gc/gc.c", "+x"))
            out = io.StringIO()
            with redirect_stdout(out):
                review_tier.main(["floor", "--diff", str(diff)])
        self.assertEqual(json.loads(out.getvalue())["tier"], "T3")


T1_FLOOR = {"tier": "T1", "findings": [], "changed_lines": {"raw": 5, "counted": 5, "code": 3}}


def claude(tier: str, experimental: bool = False) -> dict:
    return {"tier": tier, "experimental": experimental, "comment": "Reasoning."}


class DecideTests(unittest.TestCase):
    def test_takes_the_highest_of_floor_and_session(self) -> None:
        result = review_tier.decide(T1_FLOOR, claude("T2"), [])
        self.assertEqual(result["labels"], ["risk:T2"])
        self.assertEqual(result["add"], ["risk:T2"])
        self.assertIn(review_tier.MARKER, result["body"])
        self.assertIn("Reasoning.", result["body"])

    def test_comment_reports_the_line_counts(self) -> None:
        result = review_tier.decide(T1_FLOOR, claude("T1"), [])
        self.assertIn("Changed lines: 5 counted, 5 raw, 3 code.", result["body"])

    def test_comment_omits_a_code_count_the_floor_lacks(self) -> None:
        old = {**T1_FLOOR, "changed_lines": {"raw": 5, "counted": 5}}
        result = review_tier.decide(old, claude("T1"), [])
        self.assertIn("Changed lines: 5 counted, 5 raw.", result["body"])

    def test_session_cannot_lower_the_floor(self) -> None:
        result = review_tier.decide({**T1_FLOOR, "tier": "T3"}, claude("T0"), [])
        self.assertEqual(result["labels"], ["risk:T3"])

    def test_existing_higher_label_is_kept(self) -> None:
        result = review_tier.decide(T1_FLOOR, claude("T1"), ["risk:T3", "bug"])
        self.assertEqual(result["labels"], ["risk:T3"])
        self.assertEqual(result["add"], [])
        self.assertEqual(result["remove"], [])
        self.assertIn("already had `risk:T3`", result["body"])

    def test_lower_labels_are_replaced(self) -> None:
        result = review_tier.decide(T1_FLOOR, claude("T2"), ["risk:T0", "risk:T1"])
        self.assertEqual(result["add"], ["risk:T2"])
        self.assertEqual(result["remove"], ["risk:T0", "risk:T1"])

    def test_experimental(self) -> None:
        result = review_tier.decide(T1_FLOOR, claude("T1", experimental=True), [])
        self.assertEqual(result["labels"], ["risk:T1", "experimental"])
        self.assertEqual(result["add"], ["risk:T1", "experimental"])

    def test_missing_session_output_applies_the_floor(self) -> None:
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as d:
            fl = Path(d, "floor.json")
            fl.write_text(json.dumps(T1_FLOOR))
            bad = Path(d, "claude.json")
            bad.write_text('{"tier": "T9"}')
            for args in ([], ["--claude", str(Path(d, "absent.json"))], ["--claude", str(bad)]):
                out = io.StringIO()
                with redirect_stdout(out):
                    review_tier.main(["decide", "--floor", str(fl), "--labels", "[]", *args])
                result = json.loads(out.getvalue())
                self.assertEqual(result["labels"], ["risk:T1"])
                self.assertIn("returned no assessment", result["body"])

    def test_cli_rejects_a_path_outside_the_working_directory(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            diff = Path(d, "pr.diff")
            diff.write_text(modified("src/gc/gc.c", "+x"))
            with self.assertRaises(SystemExit), redirect_stderr(io.StringIO()):
                review_tier.main(["floor", "--diff", str(diff)])

    def test_comment_with_a_secret_is_withheld(self) -> None:
        leaky = {**claude("T2"), "comment": "env: CLAUDE_CODE_OAUTH_TOKEN=sk-ant-oat01-abcdef"}
        result = review_tier.decide(T1_FLOOR, leaky, [], secrets=["sk-ant-oat01-abcdef"])
        self.assertEqual(result["labels"], ["risk:T2"])
        self.assertNotIn("sk-ant", result["body"])
        self.assertIn("withheld", result["body"])

    def test_comment_quoting_the_procedure_is_withheld(self) -> None:
        page = "<p>A change to the <b>fork GC</b> pipe protocol is always T3, even when small.</p>"
        quote = "As written: a change to the fork GC pipe protocol is always T3, even when small."
        result = review_tier.decide(
            T1_FLOOR, {**claude("T3"), "comment": quote}, [], procedure=page
        )
        self.assertEqual(result["labels"], ["risk:T3"])
        self.assertNotIn("pipe protocol", result["body"])
        self.assertIn("withheld", result["body"])

    def test_comment_paraphrasing_the_procedure_is_kept(self) -> None:
        page = "<p>A change to the fork GC pipe protocol is always T3, even when small.</p>"
        own_words = "The fork GC's pipe format changes here, which the procedure treats as T3."
        result = review_tier.decide(
            T1_FLOOR,
            {**claude("T3"), "comment": own_words},
            [],
            secrets=["sk-ant-oat01-abcdef"],
            procedure=page,
        )
        self.assertIn(own_words, result["body"])

    def test_cli_reads_secrets_and_procedure(self) -> None:
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as d:
            fl = Path(d, "floor.json")
            fl.write_text(json.dumps(T1_FLOOR))
            out_file = Path(d, "claude.json")
            out_file.write_text(json.dumps({**claude("T1"), "comment": "token tok-123456789"}))
            out = io.StringIO()
            with redirect_stdout(out), mock.patch.dict(
                "os.environ", {"REVIEW_TIER_SECRETS": "\nother-secret\ntok-123456789\n"}
            ):
                review_tier.main(
                    ["decide", "--floor", str(fl), "--claude", str(out_file), "--labels", "[]"]
                )
        self.assertNotIn("tok-123456789", json.loads(out.getvalue())["body"])


if __name__ == "__main__":
    unittest.main()
