#!/usr/bin/env python3
"""Fail when a version-blind advisory ignore in deny.toml covers more than its reason says.

cargo-deny cannot scope an `ignore` to one version, so each such ignore is
listed here with the versions it was triaged for: a package version that the
advisory affects must be one of them. A new affected copy (a dependency
falling back to an old release) then fails CI instead of passing silently.

It also fails when fuzz/osv-scanner.toml ignores an advisory the root
osv-scanner.toml does not: the fuzz lockfile shares crates with the
workspace, so every fuzz entry must be accepted in the root config too.

Usage: scripts/advisory-scope.py   (run from the repo root)
"""

import sys
import tomllib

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


def fuzz_only_ignores(root_osv, fuzz_osv):
    """Advisory ids fuzz/osv-scanner.toml ignores that the root config does not."""
    return sorted(osv_ids(fuzz_osv) - osv_ids(root_osv))


def main():
    with open("Cargo.lock", "rb") as f:
        lock = tomllib.load(f)
    with open("deny.toml", "rb") as f:
        deny = tomllib.load(f)
    with open("osv-scanner.toml", "rb") as f:
        root_osv = tomllib.load(f)
    with open("fuzz/osv-scanner.toml", "rb") as f:
        fuzz_osv = tomllib.load(f)
    missing = fuzz_only_ignores(root_osv, fuzz_osv)
    if missing:
        print("fuzz/osv-scanner.toml ignores advisories the root osv-scanner.toml does not:")
        for vid in missing:
            print(f"  {vid}")
        print("Add each to osv-scanner.toml (with its reason), or drop it from the fuzz config.")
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
