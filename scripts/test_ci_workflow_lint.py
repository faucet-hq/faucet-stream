"""Static checks over the workflows and the release configuration (#1168).

Like test_ci_install.py these read the YAML as text (PyYAML is not installed in
the jobs that run this) and assert on the shell and the triggers, so a rule a
review established cannot quietly regress.

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import re
import subprocess
import shutil
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"
BASH = shutil.which("bash")


def read(name):
    return (WORKFLOWS / name).read_text()


def run_blocks(text):
    """Every `run:` block body of a workflow, as (first line number, text)."""
    lines = text.splitlines()
    blocks = []
    i = 0
    while i < len(lines):
        m = re.match(r"^(\s*)(?:- )?run:\s*(\|[+-]?|>[+-]?)?\s*(?:#.*)?$", lines[i])
        if m and m.group(2):
            indent = len(m.group(1))
            body = []
            j = i + 1
            while j < len(lines) and (not lines[j].strip() or len(lines[j]) - len(lines[j].lstrip()) > indent):
                body.append(lines[j])
                j += 1
            blocks.append((i + 1, "\n".join(body)))
            i = j
        else:
            i += 1
    return blocks


def job_text(text, job):
    """The text of one top-level job of a workflow."""
    m = re.search(rf"^  {re.escape(job)}:\n", text, re.M)
    assert m, f"no job {job}"
    rest = text[m.end():]
    nxt = re.search(r"^  [A-Za-z0-9_-]+:\n", rest, re.M)
    return rest[: nxt.start()] if nxt else rest


class NegatedCommands(unittest.TestCase):
    """R185: `! cmd` is exempt from errexit, so it never fails a `set -e` script."""

    def test_no_run_block_with_set_e_negates_a_command(self):
        bad = []
        for path in sorted(WORKFLOWS.glob("*.yml")):
            for line_no, body in run_blocks(path.read_text()):
                if not re.search(r"^\s*set -[a-z]*e", body, re.M):
                    continue
                for offset, line in enumerate(body.splitlines()):
                    if re.match(r"^\s*! ", line):
                        bad.append(f"{path.name}:{line_no + 1 + offset}: {line.strip()}")
        self.assertEqual(bad, [], "a negated pipeline does not trigger errexit; use `if cmd; then ...; fi`")

    @unittest.skipUnless(BASH, "needs bash")
    def test_the_history_guard_fails_when_the_forbidden_text_is_present(self):
        text = read("ci.yml")
        m = re.search(r"( *)if grep -q -- '--history' <<<\"\$out\"; then\n.*?\n\1fi\n", text, re.S)
        self.assertIsNotNone(m, "the history-URL guard is gone from ci.yml")
        snippet = "\n".join(line[len(m.group(1)):] for line in m.group(0).splitlines())
        for out, want in (("serve --history postgres://x", 1), ("serve", 0)):
            result = subprocess.run([BASH, "-c", f'set -euo pipefail\nout={out!r}\n{snippet}\n'],
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, want, result.stdout + result.stderr)


class DocsFilters(unittest.TestCase):
    """R186: every input the docs build reads from outside docs/site must be a path filter."""

    def test_the_docs_workflow_watches_every_outside_input(self):
        prebuild = (ROOT / "docs" / "site" / "scripts" / "prebuild.mjs").read_text()
        outside = set(re.findall(r"'(docs/[^']+)'", prebuild))
        self.assertTrue(outside, "prebuild.mjs names no input outside the site")
        docs = read("docs.yml")
        for trigger in ("push", "pull_request"):
            block = re.search(rf"^  {trigger}:\n(?:    .*\n)+", docs, re.M).group(0)
            filters = re.findall(r'- "([^"]+)"', block)
            for path in outside:
                self.assertTrue(
                    any(f.endswith("/**") and path.startswith(f[:-2]) for f in filters),
                    f"docs.yml {trigger} filters {filters} do not cover {path}",
                )


class PullRequestTrigger(unittest.TestCase):
    """R210: a `labeled` trigger would post cheap green required checks for any label."""

    def test_ci_pull_request_has_no_types_filter(self):
        text = read("ci.yml")
        block = re.search(r"^on:\n(.*?)^\S", text, re.M | re.S).group(1)
        pr = block[block.index("  pull_request:"):]
        self.assertNotRegex(pr, r"types:", "do not add `types:` (see the comment above pull_request)")
        self.assertIn("close and reopen", text)


class DockerImages(unittest.TestCase):
    def setUp(self):
        self.text = read("docker-images.yml")

    def test_smoke_inputs_are_not_written_to_the_build_context(self):
        self.assertNotIn("list.txt", self.text)
        self.assertNotIn("mkdir -p smoke", self.text)
        ignore = (ROOT / ".dockerignore").read_text().splitlines()
        self.assertIn("smoke", ignore)
        self.assertIn("list.txt", ignore)

    def test_the_pushed_digest_is_smoke_tested_before_it_is_handed_on(self):
        build = job_text(self.text, "build")
        smoke = build.index("- name: Smoke-test the image")
        hand_over = build.index("- name: Hand the digest to the merge job")
        upload = build.index("digests-${{ matrix.profile }}-${{ matrix.arch }}")
        self.assertLess(smoke, hand_over)
        self.assertLess(smoke, upload)
        smoke_step = build[smoke:hand_over]
        self.assertIn("${{ steps.build.outputs.digest }}", smoke_step)
        self.assertIn('${IMAGE}@${DIGEST}', smoke_step)
        self.assertIn("docker pull --platform", smoke_step)
        self.assertIn("scripts/image-smoke.sh", smoke_step)

    def test_a_push_run_builds_once_by_digest(self):
        build = job_text(self.text, "build")
        self.assertEqual(build.count("docker/build-push-action@"), 2)
        self.assertIn("if: env.PUSH != 'true'", build)
        self.assertIn("if: env.PUSH == 'true'", build)

    def test_merge_runs_only_for_a_release_event_or_an_explicit_push(self):
        merge = job_text(self.text, "merge")
        self.assertIn(
            "if: (github.event_name == 'release' && startsWith(github.ref_name, 'faucet-cli-v')) "
            "|| (github.event_name == 'workflow_dispatch' && inputs.push)",
            merge,
        )
        self.assertNotIn("|| startsWith(github.ref_name, 'faucet-cli-v')", merge)

    def test_helm_job_guard_names_the_release_event(self):
        helm = job_text(self.text, "helm")
        self.assertIn("(github.event_name == 'release' && startsWith(github.ref_name, 'faucet-cli-v'))", helm)

    def test_merge_jobs_queue_per_profile(self):
        merge = job_text(self.text, "merge")
        self.assertIn("group: docker-images-publish-${{ matrix.profile }}", merge)
        self.assertIn("cancel-in-progress: false", merge)
        self.assertEqual(len(re.findall(r"^\s+group: docker-images-publish", self.text, re.M)), 1)

    def test_floating_tags_come_from_the_published_releases_at_apply_time(self):
        self.assertNotIn("git tag --list", self.text)
        merge = job_text(self.text, "merge")
        self.assertIn("gh release list", merge)
        self.assertIn("scripts/release-plan.py image-tags", merge)
        self.assertLess(merge.index("gh release list"), merge.index("imagetools create"))

    def test_the_chart_and_bundle_come_from_the_planner(self):
        helm = job_text(self.text, "helm")
        self.assertIn("scripts/release-plan.py chart-version", helm)
        self.assertIn("scripts/release-plan.py bundle-readme", helm)
        self.assertNotIn("./Dockerfile", helm)


class ReleaseLatest(unittest.TestCase):
    def test_release_plz_does_not_mark_the_cli_release_latest(self):
        toml = (ROOT / "release-plz.toml").read_text()
        package = toml[toml.index('[[package]]\nname = "faucet-cli"'):]
        self.assertRegex(package, r"git_release_enable = true")
        self.assertRegex(package, r"(?m)^git_release_latest = false$")

    def test_the_binary_workflow_flips_through_the_script_only(self):
        text = read("release-binaries.yml")
        self.assertNotIn("--draft=false", text)
        self.assertNotIn("gh release edit", text)
        self.assertIn('scripts/flip-release.sh "$TAG"', text)

    def test_the_dispatchable_workflow_defaults_to_a_dry_run_from_main(self):
        text = read("release-latest.yml")
        self.assertIn("workflow_dispatch:", text)
        self.assertRegex(text, r"dry_run:\n(?:.*\n)*?\s+default: true")
        self.assertIn("github.ref == 'refs/heads/main'", text)
        self.assertIn("scripts/flip-release.sh", text)


class ActionsArePinned(unittest.TestCase):
    """Every `uses:` is a full commit SHA with a version comment; the SLSA generator is the one tag ref."""

    def test_pins(self):
        bad = []
        for path in sorted(WORKFLOWS.glob("*.yml")):
            for n, line in enumerate(path.read_text().splitlines(), 1):
                m = re.match(r"^\s*(?:- )?uses:\s*(\S+)(.*)$", line)
                if not m or m.group(1).startswith("./"):
                    continue
                ref, rest = m.group(1), m.group(2)
                if "slsa-framework/slsa-github-generator" in ref:
                    if not re.search(r"@v\d+\.\d+\.\d+$", ref):
                        bad.append(f"{path.name}:{n}: the SLSA generator must be a tag ref")
                    continue
                if not re.search(r"@[0-9a-f]{40}$", ref) or not re.search(r"#\s*v?\d", rest):
                    bad.append(f"{path.name}:{n}: {ref}{rest}")
        self.assertEqual(bad, [])


if __name__ == "__main__":
    unittest.main()
