"""Tests for flip-release.sh with a fake `gh` (#1168 R382).

The fake `gh` keeps the release list in a JSON file and applies `release edit`.

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).parent / "flip-release.sh"
BASH = shutil.which("bash")
JQ = shutil.which("jq")

FAKE_GH = r'''#!/usr/bin/env python3
import json, os, sys
state_path = os.environ["FAKE_STATE"]
log = open(os.environ["FAKE_LOG"], "a")
log.write("gh " + " ".join(sys.argv[1:]) + "\n")
state = json.load(open(state_path))
args = sys.argv[1:]
if args[:2] == ["release", "list"]:
    if os.environ.get("FAKE_LIST_FAIL"):
        sys.exit(1)
    print(json.dumps(state["releases"]))
elif args[:2] == ["release", "view"]:
    for name in state["assets"].get(args[2], []):
        print(name)
elif args[:2] == ["release", "edit"]:
    tag = args[2]
    if os.environ.get("FAKE_EDIT_NOOP"):
        sys.exit(0)
    entry = next(r for r in state["releases"] if r["tagName"] == tag)
    for a in args[3:]:
        if a == "--prerelease=true": entry["isPrerelease"] = True
        elif a == "--prerelease=false": entry["isPrerelease"] = False
        elif a == "--draft=false": entry["isDraft"] = False
        elif a == "--latest":
            for r in state["releases"]: r["isLatest"] = False
            entry["isLatest"] = True
        elif a == "--latest=false": entry["isLatest"] = False
    json.dump(state, open(state_path, "w"))
'''


def release(tag, latest=False, pre=False, draft=False):
    return {"tagName": tag, "isLatest": latest, "isPrerelease": pre, "isDraft": draft}


@unittest.skipUnless(BASH and JQ, "needs bash and jq")
class FlipReleaseTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.gh = root / "gh"
        self.gh.write_text(FAKE_GH)
        self.gh.chmod(0o755)
        self.state = root / "state.json"
        self.log = root / "calls.log"
        self.log.write_text("")

    def setup_state(self, releases, assets=None):
        tag_assets = ["faucet-cli-installer.sh", "faucet-cli-x86_64.tar.xz"]
        self.state.write_text(json.dumps({
            "releases": releases,
            "assets": assets if assets is not None else {r["tagName"]: tag_assets for r in releases},
        }))

    def run_flip(self, tag, *extra, **env):
        full = dict(os.environ, GH=str(self.gh), FAKE_STATE=str(self.state), FAKE_LOG=str(self.log))
        full.update(env)
        return subprocess.run([BASH, str(SCRIPT), tag, *extra], env=full, capture_output=True, text=True, timeout=60)

    def releases(self):
        return {r["tagName"]: r for r in json.loads(self.state.read_text())["releases"]}

    def test_the_highest_stable_release_becomes_latest(self):
        self.setup_state([release("faucet-cli-v1.1.0", latest=True), release("faucet-cli-v1.2.0")])
        r = self.run_flip("faucet-cli-v1.2.0")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        state = self.releases()
        self.assertTrue(state["faucet-cli-v1.2.0"]["isLatest"])
        self.assertFalse(state["faucet-cli-v1.1.0"]["isLatest"])

    def test_the_first_release_after_the_change_with_no_latest_set_becomes_latest(self):
        self.setup_state([release("faucet-cli-v1.1.0"), release("faucet-cli-v1.2.0")])
        self.assertEqual(self.run_flip("faucet-cli-v1.2.0").returncode, 0)
        self.assertTrue(self.releases()["faucet-cli-v1.2.0"]["isLatest"])

    def test_a_rerun_for_an_older_tag_leaves_latest_untouched(self):
        self.setup_state([release("faucet-cli-v1.1.0"), release("faucet-cli-v1.2.0", latest=True)])
        r = self.run_flip("faucet-cli-v1.1.0")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        state = self.releases()
        self.assertTrue(state["faucet-cli-v1.2.0"]["isLatest"])
        self.assertFalse(state["faucet-cli-v1.1.0"]["isLatest"])
        edit = [line for line in self.log.read_text().splitlines() if " release edit " in line][0]
        self.assertNotIn("--latest", edit)

    def test_newest_stuck_not_latest_and_an_older_rerun_does_not_move_latest(self):
        self.setup_state([release("faucet-cli-v1.1.0", latest=True), release("faucet-cli-v1.2.0")])
        self.assertEqual(self.run_flip("faucet-cli-v1.1.0").returncode, 0)
        self.assertTrue(self.releases()["faucet-cli-v1.1.0"]["isLatest"])
        self.assertFalse(self.releases()["faucet-cli-v1.2.0"]["isLatest"])

    def test_a_prerelease_is_never_latest(self):
        self.setup_state([release("faucet-cli-v1.1.0", latest=True), release("faucet-cli-v1.2.0-rc.1", pre=True)])
        self.assertEqual(self.run_flip("faucet-cli-v1.2.0-rc.1").returncode, 0)
        state = self.releases()
        self.assertTrue(state["faucet-cli-v1.2.0-rc.1"]["isPrerelease"])
        self.assertFalse(state["faucet-cli-v1.2.0-rc.1"]["isLatest"])
        self.assertTrue(state["faucet-cli-v1.1.0"]["isLatest"])

    def test_a_legacy_crate_release_newer_than_the_cli_one_is_ignored(self):
        self.setup_state([release("faucet-cli-v1.1.0", latest=True), release("faucet-cli-v1.2.0"),
                          release("faucet-core-v9.0.0")])
        self.assertEqual(self.run_flip("faucet-cli-v1.2.0").returncode, 0)
        self.assertTrue(self.releases()["faucet-cli-v1.2.0"]["isLatest"])

    def test_a_missing_installer_fails_before_editing(self):
        self.setup_state([release("faucet-cli-v1.2.0")], assets={"faucet-cli-v1.2.0": ["faucet-cli-x.tar.xz"]})
        r = self.run_flip("faucet-cli-v1.2.0")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("faucet-cli-installer.sh", r.stdout)
        self.assertNotIn("release edit", self.log.read_text())

    def test_a_missing_archive_fails_before_editing(self):
        self.setup_state([release("faucet-cli-v1.2.0")], assets={"faucet-cli-v1.2.0": ["faucet-cli-installer.sh"]})
        r = self.run_flip("faucet-cli-v1.2.0")
        self.assertNotEqual(r.returncode, 0)
        self.assertNotIn("release edit", self.log.read_text())

    def test_a_failed_listing_fails_closed(self):
        self.setup_state([release("faucet-cli-v1.2.0")])
        r = self.run_flip("faucet-cli-v1.2.0", FAKE_LIST_FAIL="1")
        self.assertNotEqual(r.returncode, 0)
        self.assertNotIn("release edit", self.log.read_text())

    def test_an_edit_that_did_not_take_effect_fails_the_assertion(self):
        self.setup_state([release("faucet-cli-v1.1.0", latest=True), release("faucet-cli-v1.2.0")])
        r = self.run_flip("faucet-cli-v1.2.0", FAKE_EDIT_NOOP="1")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("expected .isLatest == true", r.stdout)

    def test_dry_run_prints_the_command_and_changes_nothing(self):
        self.setup_state([release("faucet-cli-v1.1.0", latest=True), release("faucet-cli-v1.2.0")])
        r = self.run_flip("faucet-cli-v1.2.0", "--dry-run")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("would run:", r.stdout)
        self.assertIn("--latest", r.stdout)
        self.assertNotIn("release edit faucet", self.log.read_text())
        self.assertFalse(self.releases()["faucet-cli-v1.2.0"]["isLatest"])

    def test_the_target_is_passed_through(self):
        self.setup_state([release("faucet-cli-v1.2.0")])
        self.assertEqual(self.run_flip("faucet-cli-v1.2.0", "--target", "abc123").returncode, 0)
        self.assertIn("--target abc123", self.log.read_text())

    def test_a_tag_missing_from_the_list_fails(self):
        self.setup_state([release("faucet-cli-v1.1.0")], assets={"faucet-cli-v1.2.0": ["faucet-cli-installer.sh", "a.tar.xz"]})
        r = self.run_flip("faucet-cli-v1.2.0")
        self.assertNotEqual(r.returncode, 0)


if __name__ == "__main__":
    unittest.main()
