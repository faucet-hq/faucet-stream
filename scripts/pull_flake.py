#!/usr/bin/env python3
"""Decide whether a failed test run failed only because an image pull did.

Exit 0 (retry) when every failing libtest test's captured output names an
image-pull error, or, when no test failed and no test binary crashed, the log
itself does (a pull outside any test). Exit 1 otherwise: a failure the pull did not cause is never retried.

A failure the registry did not cause stays a failure (#1168 R207):
* the two generic network messages (TLS handshake timeout, client timeout while
  awaiting headers) count only on a line that also names a registry or pull
  context, so an application test that times out on its own HTTP call is not
  retried;
* a crashed test binary, a build failure or a process that could not be started
  vetoes a retry whatever the rest of the log says. The veto reads cargo's own
  lines only: a failing test's captured output may mention a signal.

Usage: scripts/pull_flake.py <log file>
"""

import re
import sys

PULL_FLAKE = re.compile(
    r"bytes remaining on stream|toomanyrequests|pull access denied|failed to pull|"
    r"error pulling image|PullImage|manifest unknown"
)
_NETWORK = r"(?:TLS handshake timeout|Client\.Timeout exceeded while awaiting headers)"
_CONTEXT = r"(?:docker|registry|image|pull|manifest|ghcr|mirror)"
GENERIC_NETWORK = re.compile(
    rf"(?i){_CONTEXT}[^\n]{{0,200}}{_NETWORK}|{_NETWORK}[^\n]{{0,200}}{_CONTEXT}"
)
CRASH = re.compile(
    r"process didn't exit successfully:[^\n]*\(signal: \d+|"
    r"^error: could not compile|^error: could not execute",
    re.M,
)
BLOCK = re.compile(r"^---- (\S+) stdout ----$", re.M)
FAILED = re.compile(r"^test (\S+) \.\.\. FAILED$", re.M)


def failing_tests(log):
    return set(FAILED.findall(log))


def blocks(log):
    """{test name: its captured output} from libtest's failure report."""
    out = {}
    marks = list(BLOCK.finditer(log))
    for i, m in enumerate(marks):
        end = marks[i + 1].start() if i + 1 < len(marks) else len(log)
        body = log[m.end() : end]
        stop = re.search(r"^failures:$", body, re.M)
        out[m.group(1)] = out.get(m.group(1), "") + (body[: stop.start()] if stop else body)
    return out


def names_a_pull(text):
    return PULL_FLAKE.search(text) is not None or GENERIC_NETWORK.search(text) is not None


def retryable(log):
    if CRASH.search(log):
        return False
    failed = failing_tests(log)
    if not failed:
        return names_a_pull(log) and "error: test failed" not in log
    captured = blocks(log)
    return all(names_a_pull(captured.get(name, "")) for name in failed)


def main(argv):
    with open(argv[1], encoding="utf-8", errors="replace") as f:
        return 0 if retryable(f.read()) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
