"""Source-level checks that tie the Helm chart to the server and the image (#1168).

The chart fixtures (deploy/helm/faucet-stream/ci, deploy/helm/test-chart.sh)
check what renders; these check that the constants the chart mirrors still
match their source, and, when `helm` is on PATH (the `Helm lint` job), render
the chart for the properties a grep over one render cannot show.

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import json
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CHART = ROOT / "deploy" / "helm" / "faucet-stream"
HELM = shutil.which("helm")

# Change kinds the server parses but a deployment cannot require: they are
# created only by the policy routes (cli/src/serve/changes/mod.rs).
NOT_REQUIRABLE = {"policy_update", "policy-update", "tenant_policy_update", "tenant-policy-update"}
# Names the chart derives with the shortening helper (suffix, longest allowed name).
CHILD_KINDS = {"cron": 52, "run-0123abcd": 63, "feeds": 63}


def child_name(fullname, suffix, limit):
    """Python mirror of the chart's `faucet-stream.childName` helper."""
    keep = limit - (len(suffix) + 1)
    return f"{fullname[:keep].rstrip('-')}-{suffix}"


class ServerConstants(unittest.TestCase):
    def test_the_startup_budget_uses_the_servers_template_sync_timeout(self):
        server = (ROOT / "cli" / "src" / "serve" / "server.rs").read_text()
        m = re.search(r"const INITIAL_TEMPLATE_SYNC_TIMEOUT: Duration = Duration::from_secs\((\d+)\);", server)
        self.assertIsNotNone(m)
        per_origin = int(m.group(1))
        helpers = (CHART / "templates" / "_helpers.tpl").read_text()
        budget = re.search(r"add 300 \(mul (\d+) \$origins\) 60", helpers)
        self.assertIsNotNone(budget, "the startup budget helper changed shape")
        self.assertEqual(int(budget.group(1)), per_origin)
        validation = (CHART / "templates" / "validation.yaml").read_text()
        self.assertIn(f"{per_origin} s per serve.templatesSync origin", validation)

    def test_the_default_startup_probe_period_matches_the_helper_default(self):
        values = (CHART / "values.yaml").read_text()
        probe = values[values.index("  startupProbe:"):]
        probe = probe[: probe.index("  livenessProbe:")]
        self.assertIn("periodSeconds: 10", probe)
        self.assertIn("failureThreshold: null", probe)
        self.assertIn("(default 10 .Values.serve.startupProbe.periodSeconds)",
                      (CHART / "templates" / "_helpers.tpl").read_text())


class LimitsRenderZero(unittest.TestCase):
    def test_the_numeric_limits_are_not_dropped_for_zero_or_an_int64(self):
        text = (CHART / "templates" / "deployment.yaml").read_text()
        for key in ("maxConnectionsPerPeer", "requestBodyTotalTimeoutSecs", "writeTimeoutSecs"):
            self.assertIn(f'(kindIs "invalid" .{key})', text, key)
            self.assertNotIn(f"with .{key}", text, key)
        self.assertNotIn('kindIs "float64"', text)


class WorkingDirectory(unittest.TestCase):
    def test_the_chart_helper_names_the_images_workdir(self):
        dockerfile = (ROOT / "Dockerfile").read_text()
        runtime = dockerfile[dockerfile.index("AS runtime"):]
        workdir = re.search(r"^WORKDIR (\S+)$", runtime, re.M).group(1)
        helpers = (CHART / "templates" / "_helpers.tpl").read_text()
        literal = re.search(r'\{\{- if ne \$m "([^"]+)" -\}\}\nworkingDir:', helpers)
        self.assertIsNotNone(literal)
        self.assertEqual(literal.group(1), workdir)
        values = (CHART / "values.yaml").read_text()
        self.assertIn(f"mountPath: {workdir}", values)


class ApprovalKinds(unittest.TestCase):
    def test_every_change_kind_the_server_parses_is_accepted_by_the_chart(self):
        source = (ROOT / "cli" / "src" / "serve" / "changes" / "mod.rs").read_text()
        body = source[source.index("impl FromStr for ChangeKind"):]
        body = body[: body.index("other =>")]
        spellings = set(re.findall(r'"([a-z_-]+)"', body))
        self.assertTrue({"run", "template_delete", "template-deprecate", "feed"} <= spellings)
        validation = (CHART / "templates" / "validation.yaml").read_text()
        accepted = set(re.findall(r'"([a-z_-]+)"', re.search(r"\(has \. \(list ([^)]*)\)\)", validation).group(1)))
        self.assertEqual(spellings - NOT_REQUIRABLE, accepted)


class ChildNames(unittest.TestCase):
    """The rule the helper implements, for every kind that uses it."""

    SERVE_FILE_VOLUMES = ["serve-triggers", "serve-schedules", "serve-feeds", "serve-templates-sync",
                          "serve-policy", "serve-connect-providers", "serve-otel"]

    def test_the_helper_is_the_documented_expression(self):
        helpers = (CHART / "templates" / "_helpers.tpl").read_text()
        self.assertIn('{{- $keep := int (sub (int .max) (add (len .suffix) 1)) -}}', helpers)
        self.assertIn('{{- printf "%s-%s" (include "faucet-stream.fullname" .root | trunc $keep | trimSuffix "-") .suffix -}}', helpers)

    def test_a_name_that_already_fits_is_unchanged(self):
        for suffix, limit in list(CHILD_KINDS.items()) + [(v, 63) for v in self.SERVE_FILE_VOLUMES]:
            for length in range(1, limit - len(suffix)):
                fullname = "a" * length
                self.assertEqual(child_name(fullname, suffix, limit), f"{fullname}-{suffix}")

    def test_names_never_collide_and_stay_within_the_limit(self):
        for length in range(20, 64):
            fullname = ("faucet-stream-long-release-name-for-the-chart-tests-" + "x" * 20)[:length]
            names = {v: child_name(fullname, v, 63) for v in self.SERVE_FILE_VOLUMES}
            self.assertEqual(len(set(names.values())), len(names), (length, names))
            for suffix, limit in list(CHILD_KINDS.items()) + [(v, 63) for v in self.SERVE_FILE_VOLUMES]:
                name = child_name(fullname, suffix, limit)
                self.assertLessEqual(len(name), limit, (length, suffix, name))
                self.assertTrue(name.endswith(f"-{suffix}"))

    def test_the_pipeline_checksum_hashes_the_content_not_the_object(self):
        helpers = (CHART / "templates" / "_helpers.tpl").read_text()
        block = helpers[helpers.index('define "faucet-stream.pipelineConfigChecksum"'):]
        block = block[: block.index("{{- end -}}")]
        self.assertIn("pipelineConfig.content", block)
        self.assertNotIn("configmap.yaml", block)
        for name in ("job.yaml", "cronjob.yaml"):
            text = (CHART / "templates" / name).read_text()
            self.assertIn('include "faucet-stream.pipelineConfigChecksum" .', text, name)
            self.assertNotIn("configmap.yaml", text, name)

    def test_a_serve_file_configmap_keeps_its_earlier_name_unless_two_collide(self):
        def old(full, volume):
            return f"{full}-{volume}"[:63].rstrip("-")

        def name(full, volume, enabled):
            same = [v for v in enabled if old(full, v) == old(full, volume)]
            return child_name(full, volume, 63) if len(same) > 1 else old(full, volume)

        enabled = ["serve-triggers", "serve-schedules", "serve-policy"]
        # A 55-character fullname cuts the suffixes but keeps them distinct: unchanged.
        full = "faucet-stream-long-release-name-for-the-chart-tests-xyz"
        self.assertEqual(len(full), 55)
        for v in enabled:
            self.assertEqual(name(full, v, enabled), old(full, v))
        # A 62-character fullname made them all collide: shortened with the suffix kept.
        full = full + "-012345"
        for v in enabled:
            self.assertEqual(name(full, v, enabled), child_name(full, v, 63))
            self.assertTrue(name(full, v, enabled).endswith(v))

    def test_a_trailing_dash_is_trimmed(self):
        self.assertEqual(child_name("abc-" + "d" * 50, "serve-policy", 63)[:50].count("--"), 0)
        self.assertEqual(child_name("a" * 49 + "-bbbb", "serve-policy", 63), "a" * 49 + "-serve-policy")

    def test_only_the_kinds_with_a_real_limit_use_the_helper(self):
        users = {
            path.name
            for path in sorted((CHART / "templates").iterdir())
            if path.name != "_helpers.tpl" and "faucet-stream.childName" in path.read_text()
        }
        self.assertEqual(users, {"cronjob.yaml", "job.yaml", "service.yaml", "ingress.yaml", "NOTES.txt"})
        text = (CHART / "templates" / "_helpers.tpl").read_text()
        self.assertIn('include "faucet-stream.childName" (dict "root" .root "suffix" .volume "max" 63)', text)
        # PVCs, Secrets and the other ConfigMap keep `<fullname>-<suffix>`.
        for name in ("pvc.yaml", "secret-env.yaml", "configmap.yaml", "secret-serve-auth.yaml", "secret-serve-history.yaml"):
            self.assertNotIn("childName", (CHART / "templates" / name).read_text(), name)
        helpers = (CHART / "templates" / "_helpers.tpl").read_text()
        for define in ("envSecretName", "historySecretName", "authSecretName", "configMapName"):
            block = helpers[helpers.index(f'define "faucet-stream.{define}"'):]
            block = block[: block.index("{{- end -}}")]
            self.assertNotIn("childName", block, define)


def helm_template(values, name="t", chart=CHART):
    """`helm template` with `values` (a dict, passed as a JSON values file)."""
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "values.json"
        path.write_text(json.dumps(values))
        return subprocess.run(
            ["helm", "template", name, str(chart), "--namespace", "faucet", "-f", str(path)],
            capture_output=True, text=True, timeout=120,
        )


def documents(rendered):
    return [d for d in re.split(r"^---$", rendered, flags=re.M) if d.strip()]


def names_of(docs, kind):
    out = []
    for d in docs:
        if re.search(rf"^kind: {kind}$", d, re.M):
            m = re.search(r"^metadata:\n(?:  .*\n)*?  name: (\S+)$", d, re.M)
            out.append(m.group(1))
    return out


def pipeline(content="version: 1\n"):
    return {"pipelineConfig": {"create": True, "content": content}, "job": {"enabled": True}}


@unittest.skipUnless(HELM, "needs helm")
class Rendered(unittest.TestCase):
    def test_a_content_only_change_renames_the_job(self):
        names = []
        for content in ("version: 1\n# a\n", "version: 1\n# b\n"):
            r = helm_template(pipeline(content))
            self.assertEqual(r.returncode, 0, r.stderr)
            names.append(names_of(documents(r.stdout), "Job"))
        self.assertEqual(len(names[0]), 1)
        self.assertNotEqual(names[0], names[1])

    def test_an_unchanged_chart_gives_the_same_job_name(self):
        outs = [names_of(documents(helm_template(pipeline()).stdout), "Job") for _ in range(2)]
        self.assertEqual(outs[0], outs[1])

    def test_a_chart_or_app_version_bump_keeps_the_job_name(self):
        with tempfile.TemporaryDirectory() as tmp:
            bumped = Path(tmp) / "faucet-stream"
            shutil.copytree(CHART, bumped)
            chart_yaml = bumped / "Chart.yaml"
            text = chart_yaml.read_text()
            text = re.sub(r"^version: .*$", "version: 9.9.9", text, flags=re.M)
            text = re.sub(r"^appVersion: .*$", 'appVersion: "9.9.9"', text, flags=re.M)
            chart_yaml.write_text(text)
            values = pipeline()
            values["image"] = {"tag": "1.2.3"}
            before = helm_template(values)
            after = helm_template(values, chart=bumped)
        self.assertEqual(before.returncode, 0, before.stderr)
        self.assertEqual(after.returncode, 0, after.stderr)
        self.assertEqual(names_of(documents(before.stdout), "Job"), names_of(documents(after.stdout), "Job"))

    def test_long_names_stay_valid_and_unrelated_names_do_not_move(self):
        for length in range(40, 64):
            fullname = ("faucet-stream-long-release-name-for-the-chart-tests-" + "x" * 20)[:length].rstrip("-")
            values = pipeline()
            values.update({
                "fullnameOverride": fullname,
                "cronjob": {"enabled": True},
                "secret": {"create": True, "data": {"K": "v"}},
                "serve": {"feeds": {"listen": {"enabled": True}}},
            })
            r = helm_template(values)
            self.assertEqual(r.returncode, 0, (length, r.stderr))
            docs = documents(r.stdout)
            for name in names_of(docs, "CronJob"):
                self.assertLessEqual(len(name), 52, (length, name))
            for name in names_of(docs, "Job"):
                self.assertLessEqual(len(name), 63, (length, name))
            for name in names_of(docs, "Service"):
                self.assertLessEqual(len(name), 63, (length, name))
            self.assertIn(f"{fullname}-data", names_of(docs, "PersistentVolumeClaim"))
            secrets = names_of(docs, "Secret")
            self.assertIn(f"{fullname}-env", secrets)
            self.assertIn(f"{fullname}-serve-auth", secrets)
            self.assertIn(f"{fullname}-config", names_of(docs, "ConfigMap"))

    def test_limits_set_on_the_command_line_and_zero_are_rendered(self):
        # `--set` types integers int64 (a values file gives float64); both, and
        # an explicit 0, must reach the server.
        for args in (
            ["--set", "serve.limits.maxConnectionsPerPeer=0", "--set", "serve.limits.writeTimeoutSecs=0",
             "--set", "serve.limits.requestBodyTotalTimeoutSecs=7"],
            ["--set-json", "serve.limits.maxConnectionsPerPeer=0", "--set-json", "serve.limits.writeTimeoutSecs=0",
             "--set-json", "serve.limits.requestBodyTotalTimeoutSecs=7"],
        ):
            r = subprocess.run(
                ["helm", "template", "t", str(CHART), "--namespace", "faucet", *args],
                capture_output=True, text=True, timeout=120,
            )
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertRegex(r.stdout, r'FAUCET_SERVE_MAX_CONNECTIONS_PER_PEER\n\s+value: "0"')
            self.assertRegex(r.stdout, r'FAUCET_SERVE_WRITE_TIMEOUT_SECS\n\s+value: "0"')
            self.assertRegex(r.stdout, r'FAUCET_SERVE_REQUEST_BODY_TOTAL_TIMEOUT_SECS\n\s+value: "7"')

    def test_secret_files_reach_every_pod(self):
        values = pipeline()
        values.update({"secretFiles": {"enabled": True, "existingSecret": "files"}, "cronjob": {"enabled": True}})
        r = helm_template(values)
        self.assertEqual(r.returncode, 0, r.stderr)
        for kind in ("Deployment", "Job", "CronJob"):
            doc = next(d for d in documents(r.stdout) if re.search(rf"^kind: {kind}$", d, re.M))
            self.assertRegex(doc, r"- name: secret-files\n\s+mountPath: /var/run/secrets/faucet\n\s+readOnly: true", kind)
            self.assertRegex(doc, r"- name: secret-files\n\s+secret:\n\s+secretName: files", kind)


if __name__ == "__main__":
    unittest.main()
