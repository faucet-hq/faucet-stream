#!/usr/bin/env python3
"""Decide whether a release PR changes nothing but version numbers and changelogs.

The release-plz "chore: release" PR is regenerated on every push to main, so CI
skips its heavy gates unless the `release-ci` label is present. That skip is
only safe when the branch provably carries nothing but a release's own edits.
This script is the proof (#1190 DIST-L1, review round 1 E-C-1 / E-S-5): it
compares the merge base with the head and prints `true` only when every changed
file is one of

  * a `CHANGELOG.md` (any content: prose, not built);
  * a `Cargo.toml` that is identical to its base once the crate's own
    `package.version` / `workspace.package.version` (and the `version` of a
    dependency that has a `path`) are ignored;
  * `Cargo.lock` identical to its base once the `version` of every package that
    has no `source` (a workspace member) is ignored;
  * a plugin or marketplace manifest identical once its `version` keys are
    ignored, and the Helm chart's `Chart.yaml` when only `appVersion:` changed.

Anything else, an unreadable file, an added or removed file, a parse error:
`false`, so the full gates run. It fails closed.

Usage: release-pr-only-bumps.py BASE HEAD   (prints `true` or `false`)
"""

import json
import re
import subprocess
import sys

try:
    import tomllib
except ImportError:  # pragma: no cover - Python < 3.11 cannot prove it
    tomllib = None

JSON_MANIFESTS = {
    "skills/.claude-plugin/plugin.json",
    "skills/.codex-plugin/plugin.json",
    ".claude-plugin/marketplace.json",
    ".agents/plugins/marketplace.json",
}
CHART = "deploy/helm/faucet-stream/Chart.yaml"
APP_VERSION = re.compile(r"^appVersion:\s*\"?[0-9][^\s\"]*\"?\s*$")


def git(*args):
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def show(rev, path):
    return subprocess.run(
        ["git", "show", f"{rev}:{path}"], check=True, capture_output=True, text=True
    ).stdout


def drop_path_dep_versions(node):
    """Remove `version` from dependency entries that name a local `path`."""
    if isinstance(node, dict):
        if "path" in node and "version" in node and isinstance(node.get("path"), str):
            node = {k: v for k, v in node.items() if k != "version"}
        return {k: drop_path_dep_versions(v) for k, v in node.items()}
    if isinstance(node, list):
        return [drop_path_dep_versions(v) for v in node]
    return node


def normalised_manifest(text):
    doc = tomllib.loads(text)
    for table in (doc.get("package"), (doc.get("workspace") or {}).get("package")):
        if isinstance(table, dict):
            table.pop("version", None)
    return drop_path_dep_versions(doc)


def normalised_lock(text):
    doc = tomllib.loads(text)
    for package in doc.get("package", []):
        if "source" not in package:
            package.pop("version", None)
    return doc


def without_version_keys(node):
    if isinstance(node, dict):
        return {k: without_version_keys(v) for k, v in node.items() if k != "version"}
    if isinstance(node, list):
        return [without_version_keys(v) for v in node]
    return node


def only_app_version_changed(base_text, head_text):
    a, b = base_text.splitlines(), head_text.splitlines()
    if len(a) != len(b):
        return False
    return all(x == y or (APP_VERSION.match(x) and APP_VERSION.match(y)) for x, y in zip(a, b))


def file_is_release_only(base, head, path):
    name = path.rsplit("/", 1)[-1]
    if name == "CHANGELOG.md":
        return True
    if tomllib is None:
        return False
    if name == "Cargo.toml":
        return normalised_manifest(show(base, path)) == normalised_manifest(show(head, path))
    if name == "Cargo.lock":
        return normalised_lock(show(base, path)) == normalised_lock(show(head, path))
    if path in JSON_MANIFESTS:
        return without_version_keys(json.loads(show(base, path))) == without_version_keys(
            json.loads(show(head, path))
        )
    if path == CHART:
        return only_app_version_changed(show(base, path), show(head, path))
    return False


def release_only(base, head):
    changed = git("diff", "--name-status", "--no-renames", f"{base}...{head}").splitlines()
    if not changed:
        return True
    for line in changed:
        status, _, path = line.partition("\t")
        if status != "M" or not path:
            return False  # an added, deleted or renamed file is never a bump
        try:
            if not file_is_release_only(base, head, path):
                return False
        except Exception:  # unreadable or unparseable: fail closed
            return False
    return True


def main(argv):
    if len(argv) != 3:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        print("true" if release_only(argv[1], argv[2]) else "false")
    except subprocess.CalledProcessError:
        print("false")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
