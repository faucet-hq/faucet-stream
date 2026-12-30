#!/usr/bin/env python3
"""Report which `chrono-tz` a published faucet-cli resolves (#1168 R205).

This workspace patches `chrono-tz` to a vendored fork (tzdata regenerated from
supply-chain/tzdata-version, #1118), but a `[patch]` applies only at the root of
a build: `cargo install faucet-cli` and every crate that depends on ours resolve
`chrono-tz` from the registry, whose last release bundles older tzdata
(RUSTSEC-2026-0555, unmaintained; blocked upstream). The daily fresh-resolve job
builds a scratch crate that depends on faucet-cli by path, so that resolution
is the registry's, and feeds `cargo tree -i chrono-tz` to this script.

  tz-resolve-report.py --tree FILE --vendored-manifest vendor/chrono-tz/Cargo.toml
                       [--tzdata-file supply-chain/tzdata-version]

Prints a Markdown summary and exits:
  0   a registry chrono-tz no newer than the vendored fork (expected)
  10  chrono-tz resolved from a path: the workspace patch leaked into the
      scratch build, so this check is broken
  11  the registry's chrono-tz is newer than the vendored fork: the fork can be
      reconsidered
  12  chrono-tz is no longer in the dependency graph
  2   the input could not be read
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

LINE = re.compile(r"^chrono-tz v(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)(?: \((?P<source>[^)]*)\))?")
VERSION = re.compile(r'^version\s*=\s*"(\d+\.\d+\.\d+)"', re.M)

OK, PATCH_LEAKED, NEWER, GONE, UNREADABLE = 0, 10, 11, 12, 2


def parse_tree(text: str):
    """(version, source) of the root line of `cargo tree -i chrono-tz`, or None.

    `source` is "registry" for a crates.io package, else the text cargo prints
    in parentheses (a path or git url).
    """
    for line in text.splitlines():
        m = LINE.match(line.strip())
        if m:
            return m.group(1), m.group("source") or "registry"
    return None


def as_tuple(version: str):
    core = version.split("-")[0]
    return tuple(int(p) for p in core.split("."))


def classify(tree: tuple[str, str] | None, vendored: str) -> int:
    if tree is None:
        return GONE
    version, source = tree
    if source != "registry":
        return PATCH_LEAKED
    return NEWER if as_tuple(version) > as_tuple(vendored) else OK


def report(tree, vendored: str, tzdata: str | None, status: int) -> str:
    lines = ["### chrono-tz as a published faucet-cli resolves it", ""]
    if tree is None:
        lines.append("`chrono-tz` is not in the scratch crate's dependency graph.")
    else:
        version, source = tree
        lines.append(f"- resolved: `chrono-tz {version}` from `{source}`")
    lines.append(f"- this workspace builds the vendored fork `{vendored}`" + (f" with tzdata `{tzdata}`" if tzdata else ""))
    lines.append("")
    lines.append({
        OK: "Expected: a registry `chrono-tz` bundles older tzdata than the vendored fork "
            "(blocked upstream, RUSTSEC-2026-0555). Named-zone handling in Arrow/ORC reads of "
            "a `cargo install`ed binary uses those tables.",
        PATCH_LEAKED: "The workspace `[patch]` leaked into the scratch build, so this check no longer "
                      "shows what a published binary resolves. Fix the scratch crate setup.",
        NEWER: "The registry now has a `chrono-tz` newer than the vendored fork: reconsider the fork.",
        GONE: "No dependency uses `chrono-tz` any more: the vendored fork and its patch can go.",
    }.get(status, ""))
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tree", required=True)
    ap.add_argument("--vendored-manifest", required=True)
    ap.add_argument("--tzdata-file")
    args = ap.parse_args(argv)
    try:
        tree_text = Path(args.tree).read_text()
        manifest = Path(args.vendored_manifest).read_text()
        tzdata = Path(args.tzdata_file).read_text().strip() if args.tzdata_file else None
    except OSError as e:
        print(f"tz-resolve-report: {e}", file=sys.stderr)
        return UNREADABLE
    found = VERSION.search(manifest)
    if not found:
        print("tz-resolve-report: no version in the vendored manifest", file=sys.stderr)
        return UNREADABLE
    vendored = found.group(1)
    tree = parse_tree(tree_text)
    status = classify(tree, vendored)
    sys.stdout.write(report(tree, vendored, tzdata, status))
    return status


if __name__ == "__main__":
    sys.exit(main())
