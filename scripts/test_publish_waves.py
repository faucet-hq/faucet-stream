"""Tests for publish-waves.sh with fake cargo / curl / sleep (#1168 R211).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).parent / "publish-waves.sh"
BASH = shutil.which("bash")
JQ = shutil.which("jq")

FAKE_CARGO = r"""#!/usr/bin/env bash
# cargo publish -p CRATE --no-verify: publishes unless the crate is in FAKE_FAIL
crate="$3"
echo "cargo $*" >> "$FAKE_LOG"
case " ${FAKE_FAIL:-} " in *" $crate "*) echo "error: failed to publish: boom" >&2; exit 101 ;; esac
case " ${FAKE_DUP:-} " in *" $crate "*) echo "error: crate version 1.0.0 is already uploaded"; exit 101 ;; esac
case " ${FAKE_SIZE:-} " in *" $crate "*) echo "   Packaged 3 files, 429.3KiB (96.4KiB compressed)"; echo "error: failed to publish: boom" >&2; exit 101 ;; esac
echo "$crate" >> "$FAKE_INDEX_ADDED"
exit 0
"""

FAKE_CURL = r"""#!/usr/bin/env bash
# curl -sf URL: prints index lines for the crate (name = last path segment)
url="${@: -1}"
name="${url##*/}"
for line in $(cat "$FAKE_INDEX_DIR/$name" 2>/dev/null); do echo "{\"vers\":\"$line\"}"; done
if grep -qx "$name" "$FAKE_INDEX_ADDED" 2>/dev/null; then echo "{\"vers\":\"1.0.0\"}"; fi
exit 0
"""

FAKE_SLEEP = r"""#!/usr/bin/env bash
echo "sleep $*" >> "$FAKE_LOG"
"""


@unittest.skipUnless(BASH and JQ, "needs bash and jq")
class PublishWavesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.bin = root / "bin"
        self.bin.mkdir()
        for name, body in (("cargo", FAKE_CARGO), ("curl", FAKE_CURL), ("sleep", FAKE_SLEEP)):
            path = self.bin / name
            path.write_text(body)
            path.chmod(0o755)
        self.index = root / "index"
        self.index.mkdir()
        self.log = root / "calls.log"
        self.log.write_text("")
        self.added = root / "added"
        self.added.write_text("")

    def on_index(self, *crates):
        for c in crates:
            (self.index / c).write_text("1.0.0\n")

    def run_waves(self, crates, wave_size=5, wave_wait=900, extra="", **env):
        items = " ".join(f"{c}@1.0.0" for c in crates)
        script = f'''
set -uo pipefail
export CARGO="{self.bin}/cargo" CURL="{self.bin}/curl" SLEEP="{self.bin}/sleep"
source "{SCRIPT}"
{extra}
publish_waves {wave_size} {wave_wait} {items}
echo "FAILED=${{failed[*]:-}}"
'''
        full = dict(os.environ, FAKE_LOG=str(self.log), FAKE_INDEX_DIR=str(self.index),
                    FAKE_INDEX_ADDED=str(self.added), INDEX_POLL="1", INDEX_TIMEOUT="3",
                    PUBLISH_RETRY_WAIT="7", RATE_LIMIT_WAIT="9")
        full.update(env)
        return subprocess.run([BASH, "-c", script], env=full, capture_output=True, text=True, timeout=60)

    def sleeps(self):
        return [l for l in self.log.read_text().splitlines() if l.startswith("sleep")]

    def test_waves_of_crates_already_on_the_index_never_wait(self):
        crates = [f"crate-{i:02d}" for i in range(12)]
        self.on_index(*crates)
        r = self.run_waves(crates)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.sleeps(), [])
        self.assertIn("FAILED=\n", r.stdout)
        self.assertNotIn("cargo publish", self.log.read_text())

    def test_one_new_crate_in_the_first_wave_waits_once(self):
        crates = [f"crate-{i:02d}" for i in range(12)]
        self.on_index(*crates[1:])
        r = self.run_waves(crates)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        waits = [s for s in self.sleeps() if s == "sleep 900"]
        self.assertEqual(len(waits), 1, r.stdout)

    def test_a_wave_that_published_waits_even_when_published_inside_the_loop_not_a_subshell(self):
        crates = [f"crate-{i:02d}" for i in range(7)]
        r = self.run_waves(crates)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual([s for s in self.sleeps() if s == "sleep 900"], ["sleep 900"])

    def test_no_wait_after_the_last_wave(self):
        crates = [f"crate-{i:02d}" for i in range(5)]
        r = self.run_waves(crates)
        self.assertEqual(self.sleeps(), [], r.stdout)

    def test_a_failed_crate_is_listed_and_others_still_publish(self):
        crates = ["aaa-core", "bbb-core", "ccc-core"]
        r = self.run_waves(crates, FAKE_FAIL="bbb-core")
        self.assertIn("FAILED=bbb-core@1.0.0", r.stdout)
        self.assertEqual(self.added.read_text().split(), ["aaa-core", "ccc-core"])

    def test_a_package_size_containing_429_is_not_a_rate_limit(self):
        # `Packaged 3 files, 429.3KiB` matched a bare `429` and was retried as a
        # rate limit (a 900 s wait per attempt); only a 429 status is one.
        r = self.run_waves(["aaa-core"], FAKE_SIZE="aaa-core")
        self.assertIn("FAILED=aaa-core@1.0.0", r.stdout)
        self.assertNotIn("rate limited", r.stderr)
        self.assertEqual(self.sleeps(), [], r.stdout)

    def test_an_upload_already_in_flight_counts_as_published_for_the_wait(self):
        crates = [f"crate-{i:02d}" for i in range(6)]
        self.on_index(*crates[1:])
        # The duplicate is reported, then must propagate: it never does here.
        r = self.run_waves(crates, wave_size=5, FAKE_DUP=crates[0])
        self.assertIn("treating as published", r.stdout)
        self.assertIn(f"{crates[0]}@1.0.0", r.stdout.split("FAILED=")[1])

    def test_a_crate_without_a_version_is_reported_not_published(self):
        script = f'''
set -uo pipefail
export CARGO="{self.bin}/cargo" CURL="{self.bin}/curl" SLEEP="{self.bin}/sleep"
source "{SCRIPT}"
publish_waves 5 900 "lonely@"
echo "FAILED=${{failed[*]}}"
'''
        full = dict(os.environ, FAKE_LOG=str(self.log), FAKE_INDEX_DIR=str(self.index), FAKE_INDEX_ADDED=str(self.added))
        r = subprocess.run([BASH, "-c", script], env=full, capture_output=True, text=True, timeout=60)
        self.assertIn("FAILED=lonely (unknown version)", r.stdout)

    def test_wait_for_index_sleeps_once_per_poll_and_times_out(self):
        r = self.run_waves([], extra='wait_for_index ghost 1.0.0; echo "rc=$?"')
        self.assertIn("rc=1", r.stdout)
        # INDEX_TIMEOUT=3, INDEX_POLL=1: three polls, one sleep each.
        self.assertEqual(self.sleeps(), ["sleep 1"] * 3)

    def test_the_fallback_workflow_uses_the_script(self):
        text = (SCRIPT.parent.parent / ".github" / "workflows" / "release.yml").read_text()
        self.assertIn("source scripts/publish-waves.sh", text)
        self.assertNotIn("publish_one()", text)


@unittest.skipUnless(BASH, "needs bash")
class CustomSelectionTest(unittest.TestCase):
    """DIST-L19: `scope=custom` is validated against the publishable crates."""

    def select(self, csv, ordered="faucet-core faucet-stream faucet-sink-x"):
        script = f'source "{SCRIPT}"\ncustom_selection "$1" "$2"'
        result = subprocess.run([BASH, "-c", script, "_", csv, ordered], capture_output=True, text=True)
        return result.returncode, result.stdout.strip(), result.stderr

    def test_trims_drops_empties_and_keeps_the_given_order(self):
        code, out, _ = self.select(" faucet-stream , ,faucet-core,")
        self.assertEqual((code, out), (0, "faucet-stream faucet-core"))

    def test_an_empty_list_fails_before_anything_is_bumped(self):
        for csv in ("", " , ,"):
            code, out, err = self.select(csv)
            self.assertEqual(code, 1)
            self.assertIn("at least one crate name", err)

    def test_a_name_that_is_not_publishable_is_named(self):
        code, _, err = self.select("faucet-core,nope")
        self.assertEqual(code, 1)
        self.assertIn("'nope' is not a publishable workspace crate", err)
        # A prefix of a real name is not the name.
        code, _, _ = self.select("faucet")
        self.assertEqual(code, 1)



if __name__ == "__main__":
    unittest.main()
