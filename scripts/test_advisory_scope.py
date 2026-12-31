"""Unit tests for advisory-scope.py.

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import importlib.util
import os
import unittest
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("advisory_scope", HERE / "advisory-scope.py")
asc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(asc)

DENY = {"advisories": {"ignore": [{"id": "RUSTSEC-2026-0194", "reason": "x"}]}}


def lock(*versions):
    return {"package": [{"name": "quick-xml", "version": v} for v in versions]}


class Violations(unittest.TestCase):
    def test_triaged_and_fixed_versions_pass(self):
        self.assertEqual(asc.violations(lock("0.39.4", "0.41.0", "0.42.0"), DENY), [])

    def test_a_copy_no_longer_triaged_fails(self):
        found = asc.violations(lock("0.31.0", "0.39.4"), DENY)
        self.assertEqual(len(found), 1)
        self.assertIn("quick-xml 0.31.0", found[0])

    def test_an_untriaged_affected_copy_fails(self):
        found = asc.violations(lock("0.39.4", "0.38.1"), DENY)
        self.assertEqual(len(found), 1)
        self.assertIn("quick-xml 0.38.1", found[0])

    def test_nothing_is_checked_once_the_ignore_is_dropped(self):
        self.assertEqual(asc.violations(lock("0.38.1"), {"advisories": {"ignore": []}}), [])

    def test_curve25519_dalek_allows_triaged_4_and_fixed_5_but_flags_5_0(self):
        deny = {"advisories": {"ignore": [{"id": "RUSTSEC-2026-0620", "reason": "x"}]}}
        ok = {"package": [{"name": "curve25519-dalek", "version": v} for v in ("4.1.3", "5.1.0")]}
        self.assertEqual(asc.violations(ok, deny), [])
        bad = {"package": [{"name": "curve25519-dalek", "version": v} for v in ("4.1.3", "5.0.0")]}
        found = asc.violations(bad, deny)
        self.assertEqual(len(found), 1)
        self.assertIn("curve25519-dalek 5.0.0", found[0])

    def test_rsa_allows_0_9_10_and_0_10_0_but_flags_0_10_0_rc(self):
        deny = {"advisories": {"ignore": [{"id": "RUSTSEC-2023-0071", "reason": "x"}]}}
        ok = {"package": [{"name": "rsa", "version": v} for v in ("0.9.10", "0.10.0")]}
        self.assertEqual(asc.violations(ok, deny), [])
        bad = {"package": [{"name": "rsa", "version": v} for v in ("0.9.10", "0.10.0-rc.18")]}
        found = asc.violations(bad, deny)
        self.assertEqual(len(found), 1)
        self.assertIn("rsa 0.10.0-rc.18", found[0])


def osv(*ids):
    return {"IgnoredVulns": [{"id": i, "reason": "x"} for i in ids]}


class NestedOsv(unittest.TestCase):
    def test_nested_entries_present_in_the_root_pass(self):
        self.assertEqual(asc.nested_only_ignores(osv("A", "B"), osv("B")), [])

    def test_a_nested_only_entry_is_named(self):
        self.assertEqual(asc.nested_only_ignores(osv("A"), osv("C", "A", "B")), ["B", "C"])

    def test_empty_configs_pass(self):
        self.assertEqual(asc.nested_only_ignores({}, {}), [])


class LockfileConfigs(unittest.TestCase):
    def test_every_lockfile_with_a_config_passes(self):
        paths = ["Cargo.lock", "osv-scanner.toml", "a/b/Cargo.lock", "a/b/osv-scanner.toml", "README.md"]
        self.assertEqual(asc.lockfiles_without_config(paths), [])

    def test_a_lockfile_without_a_sibling_config_is_named(self):
        paths = ["Cargo.lock", "osv-scanner.toml", "bench/x/Cargo.lock", "site/package-lock.json"]
        self.assertEqual(asc.lockfiles_without_config(paths), ["bench/x/Cargo.lock", "site/package-lock.json"])

    def test_a_parent_config_does_not_count(self):
        paths = ["osv-scanner.toml", "Cargo.lock", "fuzz/Cargo.lock"]
        self.assertEqual(asc.lockfiles_without_config(paths), ["fuzz/Cargo.lock"])

    def test_the_root_lockfile_needs_the_root_config(self):
        self.assertEqual(asc.lockfiles_without_config(["Cargo.lock"]), ["Cargo.lock"])


def pkgs(*specs):
    return {"package": [{"name": n, "version": "1.0.0", **({"source": "registry"} if s else {})} for n, s in specs]}


class WorkspaceCrates(unittest.TestCase):
    def test_a_lockfile_building_a_workspace_crate_by_path_is_shared(self):
        root = pkgs(("faucet-core", False), ("serde", True))
        bench = pkgs(("faucet-core", False), ("probe", False), ("serde", True))
        self.assertTrue(asc.builds_workspace_crates(root, bench, "probe"))

    def test_a_registry_copy_of_a_workspace_crate_is_not_shared(self):
        root = pkgs(("faucet-core", False))
        other = pkgs(("faucet-core", True), ("example", False))
        self.assertFalse(asc.builds_workspace_crates(root, other, "example"))

    def test_a_standalone_lockfile_is_not_shared(self):
        self.assertFalse(asc.builds_workspace_crates(pkgs(("faucet-core", False)), pkgs(("chrono-tz", False)), "chrono-tz"))

    def test_a_patched_copy_is_the_nested_lockfiles_own_crate(self):
        root = pkgs(("faucet-core", False), ("chrono-tz", False))
        vendored = pkgs(("chrono-tz", False), ("chrono-tz-build", True))
        self.assertFalse(asc.builds_workspace_crates(root, vendored, "chrono-tz"))


class Workspace(unittest.TestCase):
    def test_the_workspace_passes(self):
        cwd = os.getcwd()
        os.chdir(HERE.parent)
        try:
            self.assertEqual(asc.main(), 0)
        finally:
            os.chdir(cwd)


if __name__ == "__main__":
    unittest.main()
