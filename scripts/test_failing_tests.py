"""Unit tests for failing_tests.py.

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import contextlib
import importlib.util
import io
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("failing_tests", HERE / "failing_tests.py")
tf = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tf)

LOG = """\
     Running tests/integration.rs (target/llvm-cov-target/debug/deps/integration-0123456789abcdef)

running 2 tests
test ok_one ... ok
test widening_scale ... FAILED

failures:

---- widening_scale stdout ----

thread 'widening_scale' (62907) panicked at crates/sink/mssql/tests/integration.rs:445:5:
assertion `left == right` failed
  left: Some("1.0000")

failures:
    widening_scale

test result: FAILED. 1 passed; 1 failed
     Running tests/fidelity.rs (target/llvm-cov-target/debug/deps/fidelity-fedcba9876543210)

running 1 test
test \x1b[31mcorpus_round_trip\x1b[0m ... ok
test nested_text ... FAILED

failures:

---- nested_text stdout ----
thread 'nested_text' panicked at crates/interop-tests/tests/fidelity.rs:126:28:
flush: HttpStatus { status: 400 }

failures:
    nested_text

test result: FAILED. 0 passed; 1 failed
error: 2 targets failed:
    `-p faucet-sink-mssql --test integration`
    `-p faucet-interop-tests --test fidelity`
"""


class Parse(unittest.TestCase):
    def test_every_failing_test_is_listed_with_its_binary_and_panic(self):
        f = tf.parse(LOG)
        self.assertEqual([t["test"] for t in f["tests"]], ["widening_scale", "nested_text"])
        self.assertEqual(f["tests"][0]["binary"], "integration (tests/integration.rs)")
        self.assertEqual(f["tests"][1]["binary"], "fidelity (tests/fidelity.rs)")
        self.assertEqual(
            f["tests"][0]["reason"],
            "crates/sink/mssql/tests/integration.rs:445:5: assertion `left == right` failed",
        )
        self.assertIn("HttpStatus", f["tests"][1]["reason"])

    def test_the_no_fail_fast_target_list_is_kept(self):
        f = tf.parse(LOG)
        self.assertEqual(
            f["targets"],
            ["-p faucet-sink-mssql --test integration", "-p faucet-interop-tests --test fidelity"],
        )

    def test_a_fail_fast_rerun_hint_is_a_target(self):
        f = tf.parse("error: test failed, to rerun pass `-p faucet-core --lib`\n")
        self.assertEqual(f["targets"], ["-p faucet-core --lib"])
        self.assertEqual(f["build"], [])

    def test_build_errors_and_crashes_are_reported(self):
        log = (
            "error[E0308]: mismatched types\n"
            "  --> crates/core/src/lib.rs:10:5\n"
            "error: could not compile `faucet-core` (lib) due to 1 previous error\n"
            "error: test failed, to rerun pass `-p x --lib`\n"
            "Caused by:\n"
            "  process didn't exit successfully: `/t/deps/x-0123456789abcdef` (signal: 11, SIGSEGV)\n"
        )
        f = tf.parse(log)
        self.assertEqual(f["build"][0], "crates/core/src/lib.rs:10:5: mismatched types")
        # The closing summary line is noise when a real error was named (#1190 G-DIST-L6).
        self.assertNotIn("could not compile `faucet-core` (lib) due to 1 previous error", f["build"])
        self.assertEqual(f["crashes"], ["/t/deps/x-0123456789abcdef (signal: 11, SIGSEGV)"])

    def test_a_downloaded_job_log_with_timestamps_parses(self):
        stamped = "\n".join(f"2026-10-26T06:25:46.1234567Z {l}" for l in LOG.splitlines())
        self.assertEqual(tf.parse(stamped), tf.parse(LOG))

    def test_a_green_log_reports_nothing(self):
        f = tf.parse("     Running tests/a.rs (t/a-0123456789abcdef)\ntest x ... ok\ntest result: ok.\n")
        self.assertFalse(any(f.values()))
        self.assertEqual(tf.render(f), "")


class Main(unittest.TestCase):
    def test_merges_logs_writes_the_summary_and_annotates(self):
        with tempfile.TemporaryDirectory() as d:
            a, b, s = Path(d, "a.log"), Path(d, "b.log"), Path(d, "summary.md")
            a.write_text(LOG)
            b.write_text(LOG + "error: test failed, to rerun pass `-p faucet-cli --lib`\n")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(tf.main(["--summary", str(s), str(a), str(b), str(Path(d, "missing.log"))]), 0)
            text = s.read_text()
        self.assertIn("::error title=test failed::widening_scale", out.getvalue())
        self.assertIn("| `widening_scale` | integration (tests/integration.rs) |", text)
        self.assertEqual(text.count("`nested_text`"), 1)
        self.assertIn("- `-p faucet-cli --lib`", text)
        notes = tf.annotations(tf.merge([tf.parse(LOG)]))
        self.assertTrue(notes[0].startswith("::error title=test failed::widening_scale in integration"))

    def test_a_pipe_in_a_panic_message_does_not_break_the_table(self):
        self.assertEqual(tf.cell("a|b\nc"), "a\\|b c")


UNIT_LOG = """\
     Running unittests src/lib.rs (target/debug/deps/faucet_core-0123456789abcdef)

running 2 tests
test a::should_fail - should panic ... FAILED
test b::plain ... FAILED

failures:

---- b::plain stdout ----

thread 'b::plain' (1) panicked at src/b.rs:9:5:
boom
error: usage: this is test output, not a build error

failures:
    a::should_fail
    b::plain

test result: FAILED. 0 passed; 2 failed
   Doc-tests faucet_core

running 1 test
test src/lib.rs - documented (line 12) ... FAILED

failures:

---- src/lib.rs - documented (line 12) stdout ----
error[E0425]: cannot find value `x` in this scope
 --> src/lib.rs:13:1

failures:
    src/lib.rs - documented (line 12)

test result: FAILED. 0 passed; 1 failed
"""


class UnitAndDoctests(unittest.TestCase):
    def test_unittests_should_panic_doctests_and_test_output(self):
        r = tf.parse(UNIT_LOG)
        names = {(t["test"], t["binary"]) for t in r["tests"]}
        self.assertIn(("a::should_fail", "faucet_core (src/lib.rs)"), names)
        self.assertIn(("b::plain", "faucet_core (src/lib.rs)"), names)
        self.assertIn(("src/lib.rs - documented (line 12)", "doctests (faucet_core)"), names)
        plain = next(t for t in r["tests"] if t["test"] == "b::plain")
        self.assertIn("src/b.rs:9:5", plain["reason"])
        self.assertEqual(r["build"], [])

    def test_could_not_compile_is_kept_when_nothing_else_names_the_error(self):
        f = tf.parse("error: could not compile `x` (lib) due to 1 previous error\n")
        self.assertEqual(f["build"], ["could not compile `x` (lib) due to 1 previous error"])

    def test_same_test_name_in_two_binaries_keeps_its_own_reason(self):
        log = (
            "     Running tests/a.rs (target/debug/deps/a-0123456789abcdef)\n"
            "test t ... FAILED\n---- t stdout ----\n"
            "thread 't' panicked at a.rs:1:1:\nfrom a\n\nfailures:\n"
            "     Running tests/b.rs (target/debug/deps/b-0123456789abcdef)\n"
            "test t ... FAILED\n---- t stdout ----\n"
            "thread 't' panicked at b.rs:2:2:\nfrom b\n\nfailures:\n"
        )
        r = tf.parse(log)
        self.assertEqual([t["reason"] for t in r["tests"]], ["a.rs:1:1: from a", "b.rs:2:2: from b"])


if __name__ == "__main__":
    unittest.main()
