"""Tests for tz-resolve-report.py (#1168 R205).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import contextlib
import importlib.util
import io
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("tz_resolve_report", HERE / "tz-resolve-report.py")
tz = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tz)

REGISTRY_TREE = """chrono-tz v0.10.4
├── arrow-cast v58.0.0
│   └── faucet-core v1.0.0 (/home/runner/work/faucet-stream/crates/core)
└── orc-rust v0.8.0
"""
PATH_TREE = "chrono-tz v0.10.4 (/home/runner/work/faucet-stream/vendor/chrono-tz)\n└── arrow-cast v58.0.0\n"
MANIFEST = '[package]\nname = "chrono-tz"\nversion = "0.10.4"\n\n[dependencies.chrono]\nversion = "0.4.25"\n'


class Report(unittest.TestCase):
    def run_main(self, tree, tzdata="2026f"):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "tree.txt").write_text(tree)
            (root / "Cargo.toml").write_text(MANIFEST)
            (root / "tzdata").write_text(tzdata + "\n")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                code = tz.main(["--tree", str(root / "tree.txt"), "--vendored-manifest", str(root / "Cargo.toml"),
                                "--tzdata-file", str(root / "tzdata")])
        return code, out.getvalue()

    def test_parse_registry_and_path_sources(self):
        self.assertEqual(tz.parse_tree(REGISTRY_TREE), ("0.10.4", "registry"))
        version, source = tz.parse_tree(PATH_TREE)
        self.assertEqual(version, "0.10.4")
        self.assertTrue(source.endswith("vendor/chrono-tz"))

    def test_a_registry_version_equal_to_the_fork_is_expected(self):
        code, out = self.run_main(REGISTRY_TREE)
        self.assertEqual(code, tz.OK)
        self.assertIn("chrono-tz 0.10.4", out)
        self.assertIn("tzdata `2026f`", out)
        self.assertIn("Expected", out)

    def test_a_path_source_means_the_patch_leaked(self):
        code, out = self.run_main(PATH_TREE)
        self.assertEqual(code, tz.PATCH_LEAKED)
        self.assertIn("leaked", out)

    def test_a_newer_registry_version_is_a_positive_signal(self):
        code, out = self.run_main(REGISTRY_TREE.replace("0.10.4", "0.11.0", 1))
        self.assertEqual(code, tz.NEWER)
        self.assertIn("reconsider the fork", out)

    def test_a_missing_package_means_it_is_gone(self):
        code, out = self.run_main("error: package ID specification `chrono-tz` did not match any packages\n")
        self.assertEqual(code, tz.GONE)
        self.assertIn("not in the scratch crate", out)

    def test_an_unreadable_input_is_reported(self):
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(tz.main(["--tree", "/nonexistent", "--vendored-manifest", "/nonexistent"]), tz.UNREADABLE)

    def test_numeric_version_ordering(self):
        self.assertEqual(tz.classify(("0.10.10", "registry"), "0.10.4"), tz.NEWER)
        self.assertEqual(tz.classify(("0.9.9", "registry"), "0.10.4"), tz.OK)


if __name__ == "__main__":
    unittest.main()
