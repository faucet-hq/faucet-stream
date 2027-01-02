"""Checks the web console's pure helpers under node (cli/src/serve/ui/): fmtCompact,
the schedule form's timeout and label handling, and the schema example's YAML scalars."""

import json
import shutil
import subprocess
import unittest
from pathlib import Path

UI = Path(__file__).resolve().parent.parent / "cli/src/serve/ui"


def run(module, expr):
    script = (
        f"import({json.dumps((UI / module).as_uri())}).then((m) => {{"
        f"process.stdout.write(JSON.stringify({expr}));}});"
    )
    out = subprocess.run(
        ["node", "--input-type=module", "-e", script],
        check=True, capture_output=True, text=True,
    ).stdout
    return json.loads(out)


@unittest.skipIf(shutil.which("node") is None, "node is not installed")
class ConsoleHelpersTest(unittest.TestCase):
    def test_fmt_compact_chooses_the_unit_after_rounding(self):
        cases = {999: "999", 1000: "1K", 1234: "1.23K", 999999: "1M", 999500: "1M", 999499: "999K",
                 4801657: "4.8M", 200: "200", 999999999: "1B"}
        got = run("utils.js", f"{json.dumps(list(cases))}.map((n) => m.fmtCompact(n))")
        self.assertEqual(dict(zip(cases, got)), cases)

    def test_timeout_forms(self):
        cases = {"45s": 45, "30m": 1800, "2h": 7200, "1h30m": 5400, "90": 5400, "  5m  ": 300}
        got = run("schedule-form.js", f"{json.dumps(list(cases))}.map((t) => m.parseTimeout(t).secs)")
        self.assertEqual(dict(zip(cases, got)), cases)
        for bad in ["x", "1d", "0", "-5", "1h 2x"]:
            self.assertIn("error", run("schedule-form.js", f"m.parseTimeout({json.dumps(bad)})"), bad)
        self.assertEqual(run("schedule-form.js", 'm.parseTimeout("")'), {"secs": None})

    def test_timeout_round_trips_exactly(self):
        for secs in [45, 60, 90, 3600, 5400, 86400 + 61]:
            text = run("schedule-form.js", f"m.fmtTimeout({secs})")
            self.assertEqual(run("schedule-form.js", f"m.parseTimeout({json.dumps(text)}).secs"), secs, text)

    def test_labels_split_only_where_a_key_follows(self):
        got = run("schedule-form.js", 'm.splitLabels("team=data, note=a, b, env=prod")')
        self.assertEqual(got, {"team": "data", "note": "a, b", "env": "prod"})
        self.assertTrue(run("schedule-form.js", 'm.labelsAmbiguous({a: "x, y=z"})'))
        self.assertFalse(run("schedule-form.js", 'm.labelsAmbiguous({a: "x, y"})'))

    def test_yaml_defaults_keep_their_type(self):
        quoted = ["yes", "No", "true", "null", "~", "1.0", "0x1F", "1e3", "", "has space", "a: b"]
        got = run("yaml-scalar.js", f"{json.dumps(quoted)}.map((s) => m.yamlScalar(s))")
        self.assertEqual(got, [json.dumps(s) for s in quoted])
        plain = ["gzip", "utf-8", "a/b", "v1.2"]
        self.assertEqual(run("yaml-scalar.js", f"{json.dumps(plain)}.map((s) => m.yamlScalar(s))"), plain)
        self.assertEqual(run("yaml-scalar.js", "[m.yamlScalar(5), m.yamlScalar(true)]"), ["5", "true"])


if __name__ == "__main__":
    unittest.main()
