"""Unit tests for pull_flake.py.

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import importlib.util
import unittest
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("pull_flake", HERE / "pull_flake.py")
pf = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pf)


def run(*tests):
    """A libtest log: (name, captured output or None for a pass)."""
    lines = [f"test {n} ... {'ok' if out is None else 'FAILED'}" for n, out in tests]
    lines += ["", "failures:", ""]
    for n, out in tests:
        if out is not None:
            lines += [f"---- {n} stdout ----", out, ""]
    lines += ["failures:"] + [f"    {n}" for n, out in tests if out is not None]
    lines += ["", "test result: FAILED. 1 passed; 1 failed", "error: test failed, to rerun pass `--test x`"]
    return "\n".join(lines)


class Retryable(unittest.TestCase):
    def test_every_failure_from_a_pull_is_retried(self):
        log = run(("a", None), ("kafka_up", "thread panicked: failed to pull image: toomanyrequests"))
        self.assertTrue(pf.retryable(log))

    def test_an_unrelated_failure_beside_a_pull_is_not_retried(self):
        log = run(("race", "assertion `left == right` failed"), ("kafka_up", "toomanyrequests"))
        self.assertFalse(pf.retryable(log))

    def test_a_pull_message_in_a_passing_test_does_not_excuse_a_failure(self):
        log = "PullImage retrying\n" + run(("race", "assertion failed"))
        self.assertFalse(pf.retryable(log))

    def test_without_test_failures_the_log_decides(self):
        self.assertTrue(pf.retryable("docker: error pulling image: manifest unknown"))
        self.assertFalse(pf.retryable("error[E0425]: cannot find value"))
        self.assertFalse(pf.retryable("toomanyrequests\nerror: test failed, to rerun pass `--lib`"))


CRASH_TAIL = """error: test failed, to rerun pass `-p faucet-sink-x --test integration`

Caused by:
  process didn't exit successfully: `/target/debug/deps/integration-1a2b3c` (signal: 11, SIGSEGV: invalid memory reference)
"""

TWO_BINARIES = """test a ... FAILED
test b ... FAILED

failures:

---- a stdout ----
Error: failed to pull image: toomanyrequests: You have reached your pull rate limit

failures:
    a

error: test failed, to rerun pass `-p one --test x`

Caused by:
  process didn't exit successfully: `/t/x-1` (exit status: 101)
test result: FAILED. 0 passed; 1 failed
test b ... FAILED

failures:

---- b stdout ----
Error: pulling image: manifest unknown

failures:
    b

error: test failed, to rerun pass `-p two --test y`

Caused by:
  process didn't exit successfully: `/t/y-2` (exit status: 101)
error: 2 targets failed:
    `-p one --test x`
    `-p two --test y`
"""


class Generic(unittest.TestCase):
    """#1168 R207: the generic network messages need a registry context."""

    def test_a_tls_timeout_from_application_code_is_not_retried(self):
        log = run(("client_calls_api", "thread panicked: request: net/http: TLS handshake timeout"))
        self.assertFalse(pf.retryable(log))

    def test_a_client_timeout_from_application_code_is_not_retried(self):
        log = run(("sink_flush", "error: Client.Timeout exceeded while awaiting headers"))
        self.assertFalse(pf.retryable(log))

    def test_a_tls_timeout_with_docker_pull_context_is_retried(self):
        log = run(("kafka_up", "Error response from daemon: Get https://registry-1.docker.io/v2/: net/http: TLS handshake timeout"))
        self.assertTrue(pf.retryable(log))

    def test_the_context_may_follow_the_message(self):
        log = run(("pg_up", "Client.Timeout exceeded while awaiting headers while pulling image postgres:16"))
        self.assertTrue(pf.retryable(log))

    def test_a_non_failing_log_with_only_a_bare_tls_timeout_is_not_retried(self):
        self.assertFalse(pf.retryable("request failed: TLS handshake timeout"))
        self.assertTrue(pf.retryable("docker pull ghcr.io/x/y: TLS handshake timeout"))


class Crash(unittest.TestCase):
    """#1168 R207: a crashed binary vetoes a retry."""

    def test_a_pull_failure_plus_a_crashed_binary_is_not_retried(self):
        log = run(("kafka_up", "failed to pull image: toomanyrequests")) + "\n" + CRASH_TAIL
        self.assertFalse(pf.retryable(log))

    def test_a_crash_without_any_failing_test_is_not_retried(self):
        self.assertFalse(pf.retryable("toomanyrequests\n" + CRASH_TAIL))

    def test_a_build_failure_is_not_retried(self):
        log = run(("kafka_up", "toomanyrequests")) + "\nerror: could not compile `faucet-core` (lib) due to 1 previous error\n"
        self.assertFalse(pf.retryable(log))

    def test_a_process_that_could_not_start_is_not_retried(self):
        log = "failed to pull image\nerror: could not execute process `/t/x` (never executed)\n"
        self.assertFalse(pf.retryable(log))

    def test_a_signal_named_in_a_tests_captured_output_does_not_veto(self):
        log = run(("kafka_up", "failed to pull image: toomanyrequests\nchild got SIGSEGV (signal: 11) in a helper"))
        self.assertTrue(pf.retryable(log))

    def test_two_failing_binaries_under_no_fail_fast_stay_retryable(self):
        self.assertTrue(pf.retryable(TWO_BINARIES))


if __name__ == "__main__":
    unittest.main()
