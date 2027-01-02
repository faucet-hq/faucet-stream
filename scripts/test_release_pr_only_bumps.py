"""Tests for release-pr-only-bumps.py (release PR skip proof, #1190 E-C-1 / E-S-5).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import importlib.util
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("release_pr_only_bumps", HERE / "release-pr-only-bumps.py")
rp = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rp)

MANIFEST = '[package]\nname = "a"\nversion = "1.0.0"\n\n[dependencies]\nb = { path = "../b", version = "1" }\nserde = "1"\n'
LOCK = '[[package]]\nname = "a"\nversion = "1.0.0"\n\n[[package]]\nname = "serde"\nversion = "1.0.1"\nsource = "registry+x"\nchecksum = "aa"\n'
CHART = "apiVersion: v2\nversion: 0.3.0\nappVersion: \"1.0.0\"\n"


class ReleaseOnly(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "t@example.com")
        self.git("config", "user.name", "t")
        self.write("a/Cargo.toml", MANIFEST)
        self.write("Cargo.lock", LOCK)
        self.write("a/CHANGELOG.md", "# a\n")
        self.write("deploy/helm/faucet-stream/Chart.yaml", CHART)
        self.write("a/src/lib.rs", "fn x() {}\n")
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "base")
        self.git("checkout", "-q", "-b", "release-plz-x")

    def tearDown(self):
        self.tmp.cleanup()

    def git(self, *args):
        return subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True, text=True).stdout

    def write(self, rel, text):
        p = self.root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)

    def verdict(self):
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "change")
        cwd = os.getcwd()
        os.chdir(self.root)
        try:
            return rp.release_only("main", "HEAD")
        finally:
            os.chdir(cwd)

    def test_version_changelog_and_chart_bumps_are_release_only(self):
        self.write("a/Cargo.toml", MANIFEST.replace('version = "1.0.0"', 'version = "1.1.0"').replace('version = "1" }', 'version = "2" }'))
        self.write("Cargo.lock", LOCK.replace('name = "a"\nversion = "1.0.0"', 'name = "a"\nversion = "1.1.0"'))
        self.write("a/CHANGELOG.md", "# a\n\n## 1.1.0\n- anything\n")
        self.write("deploy/helm/faucet-stream/Chart.yaml", CHART.replace('"1.0.0"', '"1.1.0"'))
        self.assertTrue(self.verdict())

    def test_a_new_dependency_is_not_a_bump(self):
        self.write("a/Cargo.toml", MANIFEST + 'evil = "1"\n')
        self.assertFalse(self.verdict())

    def test_a_registry_dependency_version_change_is_not_a_bump(self):
        self.write("a/Cargo.toml", MANIFEST.replace('serde = "1"', 'serde = "=1.0.0"'))
        self.assertFalse(self.verdict())

    def test_a_patch_table_is_not_a_bump(self):
        self.write("a/Cargo.toml", MANIFEST + '\n[patch.crates-io]\nserde = { path = "../x" }\n')
        self.assertFalse(self.verdict())

    def test_a_locked_registry_version_or_checksum_change_is_not_a_bump(self):
        self.write("Cargo.lock", LOCK.replace('checksum = "aa"', 'checksum = "bb"'))
        self.assertFalse(self.verdict())

    def test_a_registry_package_version_in_the_lock_is_not_a_bump(self):
        self.write("Cargo.lock", LOCK.replace('version = "1.0.1"', 'version = "1.0.2"'))
        self.assertFalse(self.verdict())

    def test_any_source_or_config_file_is_not_a_bump(self):
        self.write("a/src/lib.rs", "fn x() { y() }\n")
        self.assertFalse(self.verdict())

    def test_a_non_app_version_chart_change_is_not_a_bump(self):
        self.write("deploy/helm/faucet-stream/Chart.yaml", CHART + "extra: 1\n")
        self.assertFalse(self.verdict())

    def test_an_added_file_is_not_a_bump(self):
        self.write("rust-toolchain.toml", '[toolchain]\nchannel = "1.0"\n')
        self.assertFalse(self.verdict())

    def test_an_unparseable_manifest_fails_closed(self):
        self.write("a/Cargo.toml", "this is = = not toml")
        self.assertFalse(self.verdict())


if __name__ == "__main__":
    unittest.main()
