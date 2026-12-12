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


class FuzzOsv(unittest.TestCase):
    def test_fuzz_entries_present_in_the_root_pass(self):
        self.assertEqual(asc.fuzz_only_ignores(osv("A", "B"), osv("B")), [])

    def test_a_fuzz_only_entry_is_named(self):
        self.assertEqual(asc.fuzz_only_ignores(osv("A"), osv("C", "A", "B")), ["B", "C"])

    def test_empty_configs_pass(self):
        self.assertEqual(asc.fuzz_only_ignores({}, {}), [])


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
