"""Unit tests for coverage-inventory.py and its tie to the CI shard matrix (#1168 R179).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import importlib.util
import re
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).parent
ROOT = HERE.parent


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, HERE / file)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


inv = load("coverage_inventory", "coverage-inventory.py")
shards = load("coverage_shards_for_inventory", "coverage_shards.py")

GOOD = "SF:/repo/src/a.rs\nDA:1,1\nend_of_record\n"


def write_all(directory, names, text=GOOD):
    for shard in names:
        (Path(directory) / inv.report_name(shard)).write_text(text)


class InventoryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def test_all_present_passes(self):
        write_all(self.dir, shards.SHARD_NAMES)
        self.assertEqual(inv.problems(self.dir, shards.SHARD_NAMES), [])
        self.assertEqual(inv.main(["--shards", str(self.dir)]), 0)

    def test_missing_file_is_listed(self):
        write_all(self.dir, [s for s in shards.SHARD_NAMES if s != "cli-2"])
        found = inv.problems(self.dir, shards.SHARD_NAMES)
        self.assertEqual(len(found), 1)
        self.assertIn("cli-2", found[0])
        self.assertIn("missing", found[0])
        self.assertEqual(inv.main(["--shards", str(self.dir)]), 1)

    def test_empty_file_is_listed(self):
        write_all(self.dir, shards.SHARD_NAMES)
        (self.dir / "integration-libs-1.lcov").write_text("\n\n")
        found = inv.problems(self.dir, shards.SHARD_NAMES)
        self.assertEqual(len(found), 1)
        self.assertIn("libs-1", found[0])
        self.assertIn("empty", found[0])

    def test_report_without_sf_or_da_is_listed(self):
        write_all(self.dir, shards.SHARD_NAMES)
        (self.dir / "unit-unit.lcov").write_text("TN:\nend_of_record\n")
        (self.dir / "integration-libs-2.lcov").write_text("SF:/repo/a.rs\nend_of_record\n")
        found = "\n".join(inv.problems(self.dir, shards.SHARD_NAMES))
        self.assertIn("no source-file record", found)
        self.assertIn("no line-hit record", found)

    def test_every_problem_is_listed_at_once(self):
        self.assertEqual(len(inv.problems(self.dir, shards.SHARD_NAMES)), len(shards.SHARD_NAMES))

    def test_unit_report_name(self):
        self.assertEqual(inv.report_name("unit"), "unit-unit.lcov")
        self.assertEqual(inv.report_name("libs-3"), "integration-libs-3.lcov")


class MatrixTest(unittest.TestCase):
    def workflow(self):
        return (ROOT / ".github" / "workflows" / "ci.yml").read_text()

    def test_ci_matrix_equals_the_planned_shards(self):
        text = self.workflow()
        job = text[text.index("  coverage-shard:"):]
        match = re.search(r"shard: \[([^\]]+)\]", job)
        self.assertIsNotNone(match)
        listed = [s.strip() for s in match.group(1).split(",")]
        self.assertEqual(listed, shards.SHARD_NAMES)

    def test_ci_passes_the_shard_totals_the_planner_names(self):
        text = self.workflow()
        self.assertIn(f'coverage_shards.py libs "${{SHARD#libs-}}" {shards.LIB_SHARDS}', text)
        self.assertIn(f'coverage_shards.py cli "${{SHARD#cli-}}" {shards.CLI_SHARDS}', text)

    def test_ci_runs_the_inventory_and_requires_the_report(self):
        text = self.workflow()
        self.assertIn("scripts/coverage-inventory.py", text)
        self.assertNotIn('|| echo "::warning::no coverage report for shard', text)
        self.assertIn("if-no-files-found: error", text)


if __name__ == "__main__":
    unittest.main()
