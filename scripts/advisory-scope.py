#!/usr/bin/env python3
"""Fail when a version-blind advisory ignore in deny.toml covers more than its reason says.

cargo-deny cannot scope an `ignore` to one version, so each such ignore is
listed here with the versions it was triaged for: a package version that the
advisory affects must be one of them. A new affected copy (a dependency
falling back to an old release) then fails CI instead of passing silently.

OpenSSF Scorecard's Vulnerabilities check (osv-scanner) reads the
osv-scanner.toml beside each lockfile, never a parent one. So the script also
fails when:

- a committed lockfile has no osv-scanner.toml beside it (a lockfile added
  without one reports every advisory the root config accepted, as
  benchmarks/postgres-parquet did);
- a nested Cargo.lock that builds workspace crates by path (fuzz, the
  benchmarks) ignores an advisory the root osv-scanner.toml does not: it
  shares crates with the workspace, so its entries must be accepted in the
  root config too.

Usage: scripts/advisory-scope.py   (run from the repo root)
"""

import subprocess
import sys
import tomllib
from pathlib import PurePosixPath

# Lockfile names osv-scanner reads.
LOCKFILE_NAMES = {
    "Cargo.lock",
    "package-lock.json",
    "pnpm-lock.yaml",
    "yarn.lock",
    "go.sum",
    "poetry.lock",
    "uv.lock",
    "Pipfile.lock",
    "Gemfile.lock",
    "composer.lock",
}
OSV_CONFIG = "osv-scanner.toml"

# advisory ids -> (package, versions triaged, first fixed version)
SCOPED = {
    ("RUSTSEC-2026-0194", "RUSTSEC-2026-0195"): ("quick-xml", {"0.39.4"}, (0, 41, 0)),
    ("RUSTSEC-2026-0387",): ("crypto-bigint", {"0.5.5"}, (0, 7, 6)),
    ("RUSTSEC-2026-0391",): ("zstd", {"0.13.3"}, (0, 14, 3)),
    ("RUSTSEC-2026-0459",): ("libsqlite3-sys", {"0.30.1"}, (0, 39, 0)),
    ("RUSTSEC-2026-0398", "RUSTSEC-2026-0403", "RUSTSEC-2026-0395", "RUSTSEC-2026-0396", "RUSTSEC-2026-0397", "RUSTSEC-2026-0399", "RUSTSEC-2026-0400", "RUSTSEC-2026-0401", "RUSTSEC-2026-0402", "RUSTSEC-2026-0404", "RUSTSEC-2026-0405", "RUSTSEC-2026-0406"): ("zstd-safe", {"7.3.0"}, (8, 2, 0)),
    ("RUSTSEC-2026-0620",): ("curve25519-dalek", {"4.1.3"}, (5, 1, 0)),
    ("RUSTSEC-2023-0071",): ("rsa", {"0.9.10"}, (0, 10, 0)),
}


def version_tuple(v):
    core, _, pre = v.partition("+")[0].partition("-")
    return (*tuple(int(p) for p in core.split(".")), 0 if pre else 1, pre)


def violations(lock, deny):
    ignored = {e["id"] if isinstance(e, dict) else e for e in deny.get("advisories", {}).get("ignore", [])}
    found = []
    for ids, (pkg, triaged, fixed) in SCOPED.items():
        if not ignored.intersection(ids):
            continue
        fixed_key = (*fixed, 1, "")
        for p in lock.get("package", []):
            if p["name"] == pkg and version_tuple(p["version"]) < fixed_key and p["version"] not in triaged:
                found.append(f"{pkg} {p['version']} is affected by {', '.join(ids)} but was not triaged")
    return found


def osv_ids(osv):
    return {e["id"] for e in osv.get("IgnoredVulns", [])}


def nested_only_ignores(root_osv, nested_osv):
    """Advisory ids a nested osv-scanner.toml ignores that the root config does not."""
    return sorted(osv_ids(nested_osv) - osv_ids(root_osv))


def lockfiles_without_config(paths):
    """Committed lockfiles with no osv-scanner.toml in their directory."""
    present = set(paths)
    missing = []
    for path in sorted(paths):
        p = PurePosixPath(path)
        if p.name not in LOCKFILE_NAMES:
            continue
        config = str(p.parent / OSV_CONFIG) if str(p.parent) != "." else OSV_CONFIG
        if config not in present:
            missing.append(path)
    return missing


def path_packages(lock):
    """Names of the packages a Cargo.lock resolves from local paths."""
    return {p["name"] for p in lock.get("package", []) if "source" not in p}


def builds_workspace_crates(root_lock, nested_lock, own_package):
    """True when a nested Cargo.lock builds, by path, a crate the workspace builds.

    `own_package` is the nested directory's own package: a crate the workspace
    patches in from that directory (vendor/chrono-tz) is the nested lockfile's
    subject, not a crate it shares.
    """
    return bool((path_packages(root_lock) & path_packages(nested_lock)) - {own_package})


def own_package(directory):
    try:
        with open(str(PurePosixPath(directory) / "Cargo.toml"), "rb") as f:
            return tomllib.load(f).get("package", {}).get("name")
    except FileNotFoundError:
        return None


def tracked_files():
    out = subprocess.run(["git", "ls-files", "-z"], check=True, capture_output=True).stdout
    return [p for p in out.decode().split("\0") if p]


def main():
    with open("Cargo.lock", "rb") as f:
        lock = tomllib.load(f)
    with open("deny.toml", "rb") as f:
        deny = tomllib.load(f)
    with open("osv-scanner.toml", "rb") as f:
        root_osv = tomllib.load(f)
    files = tracked_files()
    unconfigured = lockfiles_without_config(files)
    if unconfigured:
        print("Lockfiles with no osv-scanner.toml beside them (Scorecard reads only that one):")
        for path in unconfigured:
            print(f"  {path}")
        print("Add an osv-scanner.toml in each directory, empty or with the advisories it accepts.")
        return 1
    for path in sorted(files):
        p = PurePosixPath(path)
        if p.name != "Cargo.lock" or str(p.parent) == ".":
            continue
        with open(path, "rb") as f:
            nested_lock = tomllib.load(f)
        if not builds_workspace_crates(lock, nested_lock, own_package(p.parent)):
            continue
        config = str(p.parent / OSV_CONFIG)
        with open(config, "rb") as f:
            nested_osv = tomllib.load(f)
        extra = nested_only_ignores(root_osv, nested_osv)
        if extra:
            print(f"{config} ignores advisories the root osv-scanner.toml does not:")
            for vid in extra:
                print(f"  {vid}")
            print(f"Add each to osv-scanner.toml (with its reason), or drop it from {config}.")
            return 1
    found = violations(lock, deny)
    if found:
        print("A version-blind advisory ignore in deny.toml now covers an untriaged copy:")
        for line in found:
            print(f"  {line}")
        print("Upgrade the dependency, or triage the version and add it to scripts/advisory-scope.py.")
        return 1
    print("advisory-scope: every ignored advisory covers only triaged versions")
    return 0


if __name__ == "__main__":
    sys.exit(main())
