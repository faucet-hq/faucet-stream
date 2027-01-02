"""Static and behavioural checks for the release and CI workflow rules of the
#1190 batch E distribution findings (DIST-L3, L4, L13, L17, L18).

Like test_ci_workflow_lint.py these read the workflows as text (PyYAML is not
installed in the jobs that run this).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"
BASH = shutil.which("bash")
GIT = shutil.which("git")

RELEASE_WORKFLOWS = [
    "release-binaries.yml",
    "release-plz.yml",
    "release.yml",
    "release-latest.yml",
    "docker-images.yml",
    "notify-site.yml",
]


def read(name):
    return (WORKFLOWS / name).read_text()


def jobs(text):
    """(name, body) of each top-level job."""
    start = re.search(r"^jobs:\n", text, re.M)
    assert start
    body = text[start.end():]
    parts = re.split(r"^  ([A-Za-z0-9_-]+):\n", body, flags=re.M)
    return list(zip(parts[1::2], parts[2::2]))


class JobTimeouts(unittest.TestCase):
    """DIST-L17: every job of a release workflow that runs on a runner has a
    timeout, so a hung job fails instead of holding the release lane."""

    def test_every_runner_job_has_timeout_minutes(self):
        missing = []
        for name in RELEASE_WORKFLOWS:
            for job, body in jobs(read(name)):
                if re.search(r"^    uses:", body, re.M):
                    continue  # a reusable workflow call cannot set it
                if "timeout-minutes:" not in body:
                    missing.append(f"{name}:{job}")
        self.assertEqual(missing, [])


class ReleasePlzPins(unittest.TestCase):
    """DIST-L3: the release-plz binary the action installs is pinned."""

    def test_every_release_plz_action_step_pins_its_version(self):
        text = read("release-plz.yml")
        steps = re.findall(r"uses: release-plz/action@[^\n]*\n(?:\s+[^\n]*\n)*?(?=\n|\s*- )", text)
        self.assertGreaterEqual(len(steps), 2)
        for step in steps:
            self.assertRegex(step, r'version:\s*"\d+\.\d+\.\d+"')


class ReleaseFallback(unittest.TestCase):
    """DIST-L4: cargo-release is pinned and installed before the checkout that
    persists the push-capable token."""

    def test_cargo_release_is_pinned_and_precedes_the_checkout(self):
        text = read("release.yml")
        install = text.index("cargo install cargo-release")
        self.assertRegex(text[install:install + 120], r"--version \d+\.\d+\.\d+")
        self.assertLess(install, text.index("actions/checkout@"))


class ConnectorExport(unittest.TestCase):
    """DIST-L13: the connector export builds without a token in its
    environment; only the upload step has GH_TOKEN."""

    def test_the_build_step_has_no_token(self):
        body = dict(jobs(read("release-binaries.yml")))["connector-export"]
        build = re.search(r"- name: Build and export connectors.json\n(.*?)(?=\n      - name:)", body, re.S)
        self.assertIsNotNone(build)
        self.assertNotIn("GH_TOKEN", build.group(1))
        self.assertNotIn("secrets.", build.group(1))
        upload = re.search(r"- name: Upload connectors.json\n(.*?)(?=\n      #|\n      - name:)", body, re.S)
        self.assertIsNotNone(upload)
        self.assertIn("GH_TOKEN", upload.group(1))
        self.assertNotIn("cargo build", upload.group(1))


@unittest.skipUnless(BASH and GIT, "needs bash and git")
class ReleaseCommitDetector(unittest.TestCase):
    """DIST-L18: a release commit is `chore: release ...` that touches a
    changelog; a near miss is skipped with a warning, never silently."""

    @classmethod
    def setUpClass(cls):
        text = read("release-plz.yml")
        gate = dict(jobs(text))["release-gate"]
        m = re.search(r"- id: detect\n(?:.*\n)*?\s+run: \|\n((?:          .*\n|\n)+)", gate)
        assert m, "the detect step is gone"
        cls.script = "\n".join(line[10:] for line in m.group(1).splitlines())

    def detect(self, subject, files):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            run = lambda *a: subprocess.run(a, cwd=repo, check=True, capture_output=True, text=True)
            run("git", "init", "-q")
            run("git", "config", "user.email", "t@example.com")
            run("git", "config", "user.name", "t")
            (repo / "seed").write_text("x")
            run("git", "add", ".")
            run("git", "commit", "-qm", "seed")
            for f in files:
                (repo / f).parent.mkdir(parents=True, exist_ok=True)
                (repo / f).write_text("changed")
            run("git", "add", ".")
            run("git", "commit", "-qm", subject, "--allow-empty")
            sha = run("git", "rev-parse", "HEAD").stdout.strip()
            out = repo / "out"
            env = {**os.environ, "MESSAGE": subject + "\n\nbody", "GITHUB_SHA": sha, "GITHUB_OUTPUT": str(out)}
            result = subprocess.run([BASH, "-c", self.script], cwd=repo, env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            return out.read_text().strip(), result.stdout

    def test_a_release_commit_with_a_changelog_starts_the_lane(self):
        for subject in ("chore: release", "chore(release): release v1.2.3", "chore: release v1.2.3"):
            out, _ = self.detect(subject, ["crates/core/CHANGELOG.md"])
            self.assertEqual(out, "release=true", subject)

    def test_a_release_subject_without_a_changelog_is_skipped_loudly(self):
        out, stdout = self.detect("chore: release v9", ["src/lib.rs"])
        self.assertEqual(out, "release=false")
        self.assertIn("::warning::", stdout)

    def test_a_near_miss_is_skipped_with_a_warning(self):
        out, stdout = self.detect("chore: release-plz config tweak", ["release-plz.toml"])
        self.assertEqual(out, "release=false")
        self.assertIn("::warning::", stdout)

    def test_an_ordinary_commit_is_quietly_not_a_release(self):
        out, stdout = self.detect("feat(core): add a thing", ["a.rs"])
        self.assertEqual(out, "release=false")
        self.assertNotIn("::warning::", stdout)


if __name__ == "__main__":
    unittest.main()
