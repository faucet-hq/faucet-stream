"""Unit tests for patch-coverage.py (#1168 R179: absent files are listed, never counted).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import contextlib
import importlib.util
import io
import tempfile
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("patch_coverage_t", HERE / "patch-coverage.py")
pc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pc)


class PatchCoverageTest(unittest.TestCase):
    def run_main(self, lcov_text, changed, *extra):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "lcov.info"
            path.write_text(lcov_text)
            out = io.StringIO()
            with mock.patch.object(pc, "changed_lines", return_value=changed), \
                    mock.patch("sys.argv", ["patch-coverage.py", "--lcov", str(path), *extra]), \
                    contextlib.redirect_stdout(out):
                code = pc.main()
        return code, out.getvalue()

    def test_only_absent_files_exit_zero_and_are_listed(self):
        code, out = self.run_main("SF:/repo/crates/core/src/other.rs\nDA:1,1\nend_of_record\n",
                                  {"crates/core/src/types_only.rs": {3, 4}})
        self.assertEqual(code, 0)
        self.assertIn("1 changed file(s) have no record in the coverage report", out)
        self.assertIn("crates/core/src/types_only.rs", out)
        self.assertIn("nothing to check", out)

    def test_covered_lines_pass_and_absent_files_do_not_count(self):
        code, out = self.run_main("SF:/repo/crates/core/src/a.rs\nDA:1,3\nDA:2,1\nend_of_record\n",
                                  {"crates/core/src/a.rs": {1, 2}, "crates/core/src/gone.rs": {9}})
        self.assertEqual(code, 0)
        self.assertIn("2/2 changed lines covered = 100.00%", out)
        self.assertIn("crates/core/src/gone.rs", out)

    def test_below_the_floor_fails_and_lists_the_lines(self):
        code, out = self.run_main("SF:/repo/crates/core/src/a.rs\nDA:1,0\nDA:2,1\nend_of_record\n",
                                  {"crates/core/src/a.rs": {1, 2}}, "--min", "95")
        self.assertEqual(code, 1)
        self.assertIn("FAILED", out)
        self.assertIn("crates/core/src/a.rs: 1", out)

    def test_report_only_never_fails(self):
        code, _ = self.run_main("SF:/repo/crates/core/src/a.rs\nDA:1,0\nend_of_record\n",
                                {"crates/core/src/a.rs": {1}}, "--report-only")
        self.assertEqual(code, 0)

    def test_ignored_paths_are_neither_counted_nor_listed(self):
        code, out = self.run_main("SF:/repo/x.rs\nDA:1,1\nend_of_record\n",
                                  {"crates/core/tests/t.rs": {1}})
        self.assertEqual(code, 0)
        self.assertNotIn("have no record", out)

    def test_compress(self):
        self.assertEqual(pc.compress([1, 2, 3, 7]), "1-3,7")


if __name__ == "__main__":
    unittest.main()
