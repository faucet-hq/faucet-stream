"""Tests for image-smoke.sh with a fake `docker` and `timeout` on PATH (#1168 R178).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).parent / "image-smoke.sh"
BASH = shutil.which("bash")

FAKE_DOCKER = r"""#!/usr/bin/env bash
case "$1" in
  image)
    case "$*" in
      *Architecture*) echo "${FAKE_ARCH:-amd64}" ;;
      *Size*) echo 104857600 ;;
    esac
    exit 0 ;;
  run)
    all="$*"
    case "$all" in
      *oracle.yaml*)
        printf '%s\n' "${FAKE_ORACLE_OUT:-}"
        exit "${FAKE_ORACLE_STATUS:-1}" ;;
      *" list"*) printf 'rest\noracle\n'; exit 0 ;;
      *) echo "faucet 1.0.0"; exit 0 ;;
    esac ;;
esac
exit 0
"""

FAKE_TIMEOUT = r"""#!/usr/bin/env bash
while [[ "${1:-}" == --* ]]; do shift; done
shift
exec "$@"
"""


@unittest.skipUnless(BASH, "needs bash")
class ImageSmokeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.bin = Path(self.tmp.name) / "bin"
        self.bin.mkdir()
        for name, body in (("docker", FAKE_DOCKER), ("timeout", FAKE_TIMEOUT)):
            path = self.bin / name
            path.write_text(body)
            path.chmod(0o755)
        self.work = Path(self.tmp.name) / "smoke"

    def run_smoke(self, profile="full", arch="amd64", **env):
        full_env = dict(os.environ)
        full_env["PATH"] = f"{self.bin}:{full_env['PATH']}"
        full_env["SMOKE_DIR"] = str(self.work)
        full_env.pop("GITHUB_STEP_SUMMARY", None)
        full_env.update({k: str(v) for k, v in env.items()})
        return subprocess.run(
            [BASH, str(SCRIPT), "ghcr.io/x/y@sha256:abc", profile, arch],
            env=full_env, capture_output=True, text=True, timeout=60,
        )

    def test_oracle_error_with_a_failing_status_passes(self):
        r = self.run_smoke(FAKE_ORACLE_STATUS=1, FAKE_ORACLE_OUT="ORA-12541: TNS:no listener")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("smoke-tested", r.stdout)

    def test_a_probe_that_exits_zero_fails(self):
        r = self.run_smoke(FAKE_ORACLE_STATUS=0, FAKE_ORACLE_OUT="ORA-12541: TNS:no listener")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("no Oracle connection was ever attempted", r.stdout)

    def test_a_killed_probe_fails(self):
        for status in (124, 137):
            with self.subTest(status=status):
                r = self.run_smoke(FAKE_ORACLE_STATUS=status, FAKE_ORACLE_OUT="ORA-12541")
                self.assertNotEqual(r.returncode, 0)
                self.assertIn("killed or timed out", r.stdout)

    def test_a_panic_fails(self):
        r = self.run_smoke(FAKE_ORACLE_STATUS=101, FAKE_ORACLE_OUT="thread 'main' panicked at src/x.rs:1\nORA-1")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("crashed", r.stdout)

    def test_a_client_that_did_not_load_fails(self):
        r = self.run_smoke(FAKE_ORACLE_STATUS=1, FAKE_ORACLE_OUT="DPI-1047: Cannot locate a 64-bit Oracle Client library")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("did not load", r.stdout)

    def test_no_oracle_error_at_all_fails(self):
        r = self.run_smoke(FAKE_ORACLE_STATUS=1, FAKE_ORACLE_OUT="connection refused")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("never exercised", r.stdout)

    def test_other_profiles_skip_the_oracle_probe(self):
        r = self.run_smoke(profile="core", FAKE_ORACLE_STATUS=0)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)

    def test_the_architecture_is_asserted(self):
        r = self.run_smoke(profile="core", arch="arm64", FAKE_ARCH="amd64")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("expected arm64", r.stdout)

    def test_inputs_stay_out_of_the_working_directory(self):
        r = self.run_smoke(FAKE_ORACLE_OUT="ORA-1")
        self.assertEqual(r.returncode, 0)
        self.assertTrue((self.work / "oracle.yaml").is_file())
        self.assertTrue((self.work / "list.txt").is_file())


if __name__ == "__main__":
    unittest.main()
