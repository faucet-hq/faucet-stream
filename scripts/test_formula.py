"""Tests for formula.py and publish-formulas.sh (#1168 R187, R383).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import importlib.util
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("formula", HERE / "formula.py")
formula = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(formula)

GIT = shutil.which("git")
BASH = shutil.which("bash")


def brew(version, sha="a" * 64):
    return f'''class FaucetCli < Formula
  desc "Config-driven data movement"
  homepage "https://github.com/faucet-hq/faucet-stream"
  version "{version}"
  license any_of: ["MIT", "Apache-2.0"]

  on_macos do
    on_arm do
      url "https://github.com/faucet-hq/faucet-stream/releases/download/faucet-cli-v{version}/faucet-cli-aarch64-apple-darwin.tar.xz"
      sha256 "{sha}"
    end
  end
end
'''


class Version(unittest.TestCase):
    def test_reads_the_version_line(self):
        self.assertEqual(formula.formula_version(brew("1.19.0")), "1.19.0")

    def test_falls_back_to_the_download_url(self):
        text = brew("1.19.0").replace('  version "1.19.0"\n', "")
        self.assertEqual(formula.formula_version(text), "1.19.0")

    def test_a_prerelease_version(self):
        self.assertEqual(formula.formula_version(brew("1.20.0-rc.1")), "1.20.0-rc.1")

    def test_no_version_is_an_error(self):
        with self.assertRaises(ValueError):
            formula.formula_version("class X < Formula\nend\n")


class Compare(unittest.TestCase):
    def test_missing_existing_formula_publishes(self):
        self.assertEqual(formula.compare(brew("1.0.0"), None), formula.PUBLISH)
        self.assertEqual(formula.compare(brew("1.0.0"), ""), formula.PUBLISH)

    def test_greater_publishes_lower_is_a_downgrade_equal_is_unchanged(self):
        old = brew("1.19.0")
        self.assertEqual(formula.compare(brew("1.20.0"), old), formula.PUBLISH)
        self.assertEqual(formula.compare(brew("1.18.0"), old), formula.DOWNGRADE)
        self.assertEqual(formula.compare(brew("1.19.0"), old), formula.UNCHANGED)

    def test_numeric_not_lexical_ordering(self):
        self.assertEqual(formula.compare(brew("1.10.0"), brew("1.9.0")), formula.PUBLISH)
        self.assertEqual(formula.compare(brew("1.9.0"), brew("1.10.0")), formula.DOWNGRADE)

    def test_same_version_with_a_regenerated_body_publishes(self):
        self.assertEqual(formula.compare(brew("1.19.0", sha="b" * 64), brew("1.19.0")), formula.PUBLISH)

    def test_a_prerelease_is_older_than_its_release(self):
        self.assertEqual(formula.compare(brew("1.20.0-rc.1"), brew("1.20.0")), formula.DOWNGRADE)
        self.assertEqual(formula.compare(brew("1.20.0"), brew("1.20.0-rc.1")), formula.PUBLISH)

    def test_prerelease_identifiers(self):
        self.assertEqual(formula.compare(brew("1.0.0-rc.10"), brew("1.0.0-rc.2")), formula.PUBLISH)
        self.assertEqual(formula.compare(brew("1.0.0-rc.1"), brew("1.0.0-alpha.9")), formula.PUBLISH)
        self.assertEqual(formula.compare(brew("1.0.0-rc"), brew("1.0.0-rc.1")), formula.DOWNGRADE)

    def test_an_unreadable_version_is_an_error(self):
        self.assertEqual(formula.compare("nothing", brew("1.0.0")), formula.ERROR)


@unittest.skipUnless(GIT and BASH, "needs git and bash")
class PublishFormulas(unittest.TestCase):
    """A bare tap, a working checkout, and the script run inside it."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.remote = root / "tap.git"
        self.work = root / "work"
        self.other = root / "other"
        self.git(root, "init", "--bare", "-b", "main", str(self.remote))
        self.git(root, "clone", "-q", str(self.remote), str(self.work))
        self.config(self.work)
        (self.work / "Formula").mkdir()
        (self.work / "Formula" / "faucet-cli.rb").write_text(brew("1.19.0"))
        self.git(self.work, "add", "-A")
        self.git(self.work, "commit", "-q", "-m", "faucet-cli 1.19.0")
        self.git(self.work, "push", "-q", "origin", "main")

    def config(self, repo):
        self.git(repo, "config", "user.name", "tester")
        self.git(repo, "config", "user.email", "tester@example.invalid")

    def git(self, cwd, *args):
        return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout

    def tip(self):
        return self.git(self.remote, "rev-parse", "main").strip()

    def tap_formula(self):
        return self.git(self.remote, "show", "main:Formula/faucet-cli.rb")

    def publish(self, version, **env):
        # The artifact download overwrites the checked-out file with the new formula.
        (self.work / "Formula" / "faucet-cli.rb").write_text(brew(version))
        full = dict(os.environ, **env)
        return subprocess.run([BASH, str(HERE / "publish-formulas.sh"), "faucet-cli.rb"],
                              cwd=self.work, env=full, capture_output=True, text=True, timeout=60)

    def test_the_same_version_is_unchanged_and_makes_no_commit(self):
        before = self.tip()
        r = self.publish("1.19.0")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("unchanged", r.stdout)
        self.assertEqual(self.tip(), before)

    def test_an_older_version_is_a_downgrade_and_is_skipped(self):
        before = self.tip()
        r = self.publish("1.18.0")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("older than the tap's", r.stdout)
        self.assertEqual(self.tip(), before)
        self.assertIn('version "1.19.0"', self.tap_formula())

    def test_a_newer_version_is_published(self):
        r = self.publish("1.20.0")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn('version "1.20.0"', self.tap_formula())
        self.assertEqual(self.git(self.remote, "log", "-1", "--format=%s", "main").strip(), "faucet-cli 1.20.0")

    def test_a_formula_the_tap_does_not_have_is_published(self):
        (self.work / "Formula" / "faucet-cli.rb").unlink()
        self.git(self.work, "commit", "-q", "-am", "drop")
        self.git(self.work, "push", "-q", "origin", "main")
        r = self.publish("1.19.0")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn('version "1.19.0"', self.tap_formula())

    def test_a_tap_that_advanced_turns_an_older_release_into_a_skip(self):
        # Someone else publishes 1.21.0 after this checkout was made.
        self.git(self.remote.parent, "clone", "-q", str(self.remote), str(self.other))
        self.config(self.other)
        (self.other / "Formula" / "faucet-cli.rb").write_text(brew("1.21.0"))
        self.git(self.other, "commit", "-q", "-am", "faucet-cli 1.21.0")
        self.git(self.other, "push", "-q", "origin", "main")
        advanced = self.tip()
        r = self.publish("1.20.0")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.tip(), advanced)
        self.assertIn('version "1.21.0"', self.tap_formula())

    def test_a_rejected_push_is_retried_from_the_fetched_tip(self):
        hook = self.remote / "hooks" / "pre-receive"
        counter = Path(self.tmp.name) / "rejections"
        hook.write_text(f'#!/bin/sh\nif [ ! -f "{counter}" ]; then : > "{counter}"; echo "rejected once" >&2; exit 1; fi\nexit 0\n')
        hook.chmod(hook.stat().st_mode | stat.S_IXUSR)
        r = self.publish("1.20.0")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("push rejected (attempt 1)", r.stdout)
        self.assertIn('version "1.20.0"', self.tap_formula())

    def test_a_push_that_never_succeeds_fails(self):
        hook = self.remote / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\nexit 1\n")
        hook.chmod(hook.stat().st_mode | stat.S_IXUSR)
        r = self.publish("1.20.0")
        self.assertNotEqual(r.returncode, 0)

    def test_the_workflow_never_commits_without_the_compare(self):
        text = (HERE.parent / ".github" / "workflows" / "release-binaries.yml").read_text()
        step = text[text.index("      - name: Commit formula files"):text.index("  announce:")]
        self.assertIn("scripts/publish-formulas.sh", step)
        self.assertNotIn("git commit", step)


if __name__ == "__main__":
    unittest.main()
