"""Text checks over the Dockerfile (#1168 R182, R470, R471).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import re
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TEXT = (ROOT / "Dockerfile").read_text()
BASH = shutil.which("bash")


def run_blocks(text):
    """RUN instructions with their `\\` continuations joined into lines of shell."""
    blocks, current = [], None
    for line in text.splitlines():
        if current is None and line.startswith("RUN "):
            current = [line[4:]]
        elif current is not None:
            current.append(line)
        if current is not None and not line.rstrip().endswith("\\"):
            blocks.append("\n".join(current))
            current = None
    return blocks


def stage(name):
    m = re.search(rf"^FROM .* AS {re.escape(name)}$", TEXT, re.M)
    rest = TEXT[m.end():]
    nxt = re.search(r"^FROM ", rest, re.M)
    return rest[: nxt.start()] if nxt else rest


class ErrexitSafety(unittest.TestCase):
    """R182: a failing non-last command of an `&&` list does not trigger errexit."""

    def test_no_set_e_run_chains_apt_get_with_and(self):
        for block in run_blocks(TEXT):
            if "set -eu" not in block and "set -e" not in block:
                continue
            for line in block.splitlines():
                if "apt-get" in line:
                    code = line.split("#", 1)[0]
                    self.assertNotIn("&&", code, f"apt-get in an && list under set -e: {line.strip()}")
                    self.assertNotRegex(code, r"&&\s*\\?\s*$")

    def test_package_installs_and_user_creation_are_separate_statements(self):
        runtime = stage("runtime")
        self.assertIn("apt-get update;", runtime)
        self.assertIn("apt-get install -y --no-install-recommends ${pkgs};", runtime)
        self.assertIn("rm -rf /var/lib/apt/lists/*;", runtime)
        self.assertIn("groupadd --system --gid 65532 faucet;", runtime)

    @unittest.skipUnless(BASH, "needs bash")
    def test_the_errexit_rule_the_check_relies_on(self):
        def run(script):
            return subprocess.run([BASH, "-c", script], capture_output=True, text=True).stdout

        self.assertEqual(run("set -eu; false && true; echo reached").strip(), "reached")
        self.assertEqual(run("set -eu; false; echo reached").strip(), "")


class OracleClient(unittest.TestCase):
    """R471: the client decision follows the builder's own `faucet list`."""

    def test_the_client_stage_reads_the_builder_marker_not_a_feature_guess(self):
        client = stage("oracle-client")
        self.assertIn("has-oracle-connector", client)
        self.assertIn("from=builder", client)
        self.assertNotIn("feats=", client)
        for arg in ("SOURCES", "SINKS", "DEFAULT_FEATURES", "FEATURES"):
            self.assertNotRegex(client, rf"(?m)^ARG {arg}$")

    def test_a_missing_client_on_a_supported_architecture_fails_the_build(self):
        runtime = stage("runtime")
        self.assertIn("ARG TARGETARCH", runtime)
        self.assertRegex(runtime, r'amd64\|arm64\) \\\n\s+echo "error: the binary has an Oracle connector')
        self.assertIn("exit 1 ;;", runtime)

    def test_the_builder_records_the_marker_from_the_binary(self):
        self.assertIn('faucet list | grep -qw oracle', stage("builder"))
        self.assertIn("touch /usr/local/share/faucet/has-oracle-connector", stage("builder"))

    def test_build_image_counts_extras_when_deciding_the_client(self):
        script = (ROOT / "scripts" / "build-image.sh").read_text()
        self.assertIn('case ",${SOURCES},${SINKS},${EXTRAS},"', script)


class HealthCheck(unittest.TestCase):
    def test_the_healthcheck_is_the_script(self):
        self.assertIn("COPY --chmod=0755 scripts/docker-healthcheck.sh /usr/local/bin/faucet-healthcheck", TEXT)
        self.assertIn('CMD ["faucet-healthcheck"]', TEXT)
        self.assertNotIn("/proc/1/cmdline", TEXT)

    def test_the_script_is_in_the_build_context(self):
        ignore = (ROOT / ".dockerignore").read_text().splitlines()
        self.assertNotIn("scripts", ignore)
        self.assertTrue((ROOT / "scripts" / "docker-healthcheck.sh").is_file())


class WorkdirPin(unittest.TestCase):
    def test_runtime_workdir(self):
        self.assertIn("WORKDIR /var/lib/faucet", stage("runtime"))


class BuilderAndSyntax(unittest.TestCase):
    """#1190 DIST-L11, L14, L20: the builder image is the toolchain channel, the
    syntax line is digest-pinned, and the Instant Client download is bounded."""

    def test_builder_tag_is_the_toolchain_channel(self):
        channel = re.search(r'^channel\s*=\s*"([^"]+)"', (ROOT / "rust-toolchain.toml").read_text(), re.M).group(1)
        m = re.search(r"^FROM rust:([0-9.]+)-bookworm@sha256:[0-9a-f]{64} AS builder$", TEXT, re.M)
        self.assertIsNotNone(m, "the builder must be rust:<version>-bookworm@sha256:...")
        self.assertEqual(m.group(1), channel)

    def test_dependabot_does_not_bump_the_rust_image_alone(self):
        text = (ROOT / ".github" / "dependabot.yml").read_text()
        self.assertRegex(text, r'dependency-name: "rust"')

    def test_syntax_line_is_digest_pinned(self):
        self.assertRegex(TEXT.splitlines()[0], r"^# syntax=docker/dockerfile:[0-9.]+@sha256:[0-9a-f]{64}$")

    def test_instant_client_download_is_bounded_and_retried(self):
        block = next(b for b in run_blocks(TEXT) if "instantclient-basiclite" in b)
        for flag in ("--proto '=https'", "--fail", "--retry 3", "--connect-timeout 20", "--max-time 300"):
            self.assertIn(flag, block)



if __name__ == "__main__":
    unittest.main()
