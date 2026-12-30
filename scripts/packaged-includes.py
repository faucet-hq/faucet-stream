#!/usr/bin/env python3
"""Fail when a published crate's source includes a file its package leaves out.

`include_str!("../fixtures/x.txt")`, `include_bytes!` and `#[path = "..."]` read
a file at compile time. If the crate's manifest `exclude` / `include` list keeps
that file out of the `.crate`, or the path climbs out of the crate directory,
the packaged crate does not compile (#1168 R386). Checks every publishable
workspace member without running cargo, for literal relative paths:

* in code that is compiled into the published library or binary (`src/`
  outside `#[cfg(test)]`): a target the manifest leaves out of the package, or
  one outside the crate, is an error, because the packaged build breaks;
* in test code (`tests/`, `benches/`, `examples/`, `#[cfg(test)]` code): the
  packaged crate still compiles, so a target the manifest leaves out, or one
  outside the crate, is only listed. A target left out that is not key material
  (key files are excluded on purpose, scripts/packaged-keys.py) is an error for
  the crates in STRICT_TEST_CRATES, whose manifests were narrowed to exactly
  that (faucet-cli, #1168 R386), so they cannot regress.

Usage: scripts/packaged-includes.py   (run from the repo root)
"""

import glob
import importlib.util
import os
import re
import sys
import tomllib

_spec = importlib.util.spec_from_file_location(
    "packaged_keys", os.path.join(os.path.dirname(os.path.abspath(__file__)), "packaged-keys.py")
)
pk = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pk)

_spec_ic = importlib.util.spec_from_file_location(
    "integration_coverage", os.path.join(os.path.dirname(os.path.abspath(__file__)), "integration-coverage.py")
)
ic = importlib.util.module_from_spec(_spec_ic)
_spec_ic.loader.exec_module(ic)

INCLUDE = re.compile(r'\binclude_(?:str|bytes)!\s*\(\s*"([^"]+)"\s*\)')
PATH_ATTR = re.compile(r'#\[\s*path\s*=\s*"([^"]+)"\s*\]')
NON_SHIPPED_DIRS = ("tests", "benches", "examples")
# Crates whose tests must find every non-key fixture in the package.
STRICT_TEST_CRATES = {"faucet-cli"}
CFG_TEST = re.compile(r"^\s*#\[cfg\(\s*(?:all\(\s*)?test\b")
MOD_BLOCK = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{")
MOD_DECL = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*;")


def cfg_test_lines(source):
    """1-based lines of items gated by `#[cfg(test)]` / `#[cfg(all(test, ..))]`."""
    lines = source.splitlines()
    out = set()
    for i, line in enumerate(lines):
        if not CFG_TEST.match(line):
            continue
        j = i + 1
        while j < len(lines) and (not lines[j].strip() or lines[j].strip().startswith("#[")):
            j += 1
        if j >= len(lines):
            continue
        if MOD_BLOCK.match(lines[j]):
            out.update(range(i + 1, ic._block_end(lines, j) + 2))
        elif MOD_DECL.match(lines[j]):
            out.update(range(i + 1, j + 2))
    return out


def targets(source):
    """(line, path) of each literal relative path a Rust file includes at compile time."""
    found = []
    for pattern in (INCLUDE, PATH_ATTR):
        for m in pattern.finditer(source):
            found.append((source.count("\n", 0, m.start()) + 1, m.group(1)))
    return sorted(found)


def check_crate(manifest_path):
    """(errors, informational) for one crate; ([], []) for an unpublished one."""
    with open(manifest_path, "rb") as f:
        package = tomllib.load(f).get("package", {})
    if not package or package.get("publish") is False:
        return [], []
    root = os.path.dirname(os.path.abspath(manifest_path))
    errors, info = [], []
    for dirpath, dirnames, files in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in ("target", ".git")]
        for name in files:
            if not name.endswith(".rs"):
                continue
            path = os.path.join(dirpath, name)
            rel_source = os.path.relpath(path, root).replace(os.sep, "/")
            top = rel_source.split("/", 1)[0]
            if not pk.packaged(rel_source, package):
                continue  # not in the package, so what it includes does not matter
            with open(path, encoding="utf-8", errors="replace") as f:
                found = targets(f.read())
            if not found:
                continue
            with open(path, encoding="utf-8", errors="replace") as f:
                test_lines = cfg_test_lines(f.read()) | ic._source_test_lines(path)
            for line, target in found:
                if os.path.isabs(target):
                    continue
                resolved = os.path.normpath(os.path.join(dirpath, target))
                inside = os.path.commonpath([root, resolved]) == root
                in_tests = top in NON_SHIPPED_DIRS or line in test_lines
                label = f"{package.get('name')}: {rel_source}:{line} includes {target}"
                if inside:
                    rel_target = os.path.relpath(resolved, root).replace(os.sep, "/")
                    if pk.packaged(rel_target, package):
                        continue
                    if not in_tests:
                        errors.append(f"{label} (the manifest leaves {rel_target} out of the package)")
                    elif os.path.isfile(resolved) and pk.is_key(resolved):
                        info.append(f"{label} (key material, excluded on purpose)")
                    elif package.get("name") in STRICT_TEST_CRATES:
                        errors.append(f"{label} (a test needs {rel_target}, but the manifest leaves it out of the package)")
                    else:
                        info.append(f"{label} (a test fixture the manifest leaves out of the package)")
                elif in_tests:
                    info.append(f"{label} (outside the crate; a test of the workspace, not of the package)")
                else:
                    errors.append(f"{label} (outside the crate: the published build breaks)")
    return errors, info


def main():
    manifests = ["faucet-stream/Cargo.toml", "cli/Cargo.toml"]
    manifests += glob.glob("crates/**/Cargo.toml", recursive=True)
    errors, info = [], []
    for m in sorted(set(manifests)):
        e, i = check_crate(m)
        errors += e
        info += i
    for line in errors:
        print(f"packaged-includes: {line}")
    if info:
        print(f"packaged-includes: {len(info)} test include(s) are key material, outside the crate, or fixtures left out of the package (informational)")
    if errors:
        return 1
    print("packaged-includes: every include of a published crate is in its package")
    return 0


if __name__ == "__main__":
    sys.exit(main())
