#!/usr/bin/env python3
"""Fail when a cargo feature is left out of `full`, or a shipped build drifts from it.

The published `full` container image is built from the Dockerfile's
`DEFAULT_FEATURES` (#845), and the prebuilt installer / Homebrew binaries from
`dist-workspace.toml`'s `features` (#941); both must be exactly the CLI's
`full` feature. `full` in
turn must reach every feature the CLI manifest declares, so "full" never quietly
means "most". The umbrella `faucet-stream` crate's `full` gets the same check,
minus `default` and the per-transform `transform-*` features, which are subsets
of `transforms`. Each manifest's docs.rs `features` list must reach every
feature except the native-heavy `DOCS_RS_EXCLUDED` ones (and aggregates that
pull them in), so the docs.rs build stays inside its memory limit (#794). docs.rs
also enables the crate's `default` feature unless the metadata sets
`no-default-features = true`, so `default` counts as reached too: a manifest
whose default graph reaches an excluded feature must set it (#1168 R208).
The umbrella crate's `## Feature flags` table (its docs.rs landing page) must
name every feature of its manifest except `default`.

Usage: scripts/full-feature-coverage.py   (run from the repo root)
"""

import re
import sys
import tomllib

CHECKS = (
    ("cli/Cargo.toml", ()),
    ("faucet-stream/Cargo.toml", ("default", "transform-*")),
)
DOCKERFILE = "Dockerfile"
DIST = "dist-workspace.toml"
UMBRELLA = ("faucet-stream/Cargo.toml", "faucet-stream/src/lib.rs")
# Features left out of the docs.rs build: their native builds (bundled DuckDB,
# librdkafka, Oracle) overran the docs.rs sandbox (#794).
DOCS_RS_EXCLUDED = {
    "source-duckdb",
    "sink-duckdb",
    "transform-sql",
    "source-kafka",
    "sink-kafka",
    "kafka-schema-registry",
    "lineage-kafka",
    "triggers-kafka",
    "source-oracle",
    "source-oracle-cdc",
    "sink-oracle",
}


def reachable(features, root="full"):
    seen = set()
    stack = [root]
    while stack:
        name = stack.pop()
        if name in seen or name not in features:
            continue
        seen.add(name)
        for entry in features[name]:
            if not entry.startswith("dep:") and "/" not in entry:
                stack.append(entry)
    return seen


def exempt(name, patterns):
    return any(
        name.startswith(p[:-1]) if p.endswith("*") else name == p for p in patterns
    )


def missing(features, exemptions=()):
    if "full" not in features:
        return ["(no `full` feature)"]
    covered = reachable(features)
    return sorted(
        name for name in features if name not in covered and not exempt(name, exemptions)
    )


def docs_rs_gaps(features, docs):
    """Features the docs.rs list should reach but does not, and excluded
    features it reaches anyway."""
    if docs.get("all-features"):
        return [], ["all-features (the docs.rs build runs out of memory, #794)"]
    reached = set()
    for name in docs.get("features", []):
        reached |= reachable(features, name)
    if not docs.get("no-default-features"):
        # docs.rs builds the default feature set unless told not to.
        reached |= reachable(features, "default")
    tainted = {
        name for name in features if reachable(features, name) & DOCS_RS_EXCLUDED
    }
    missing = sorted(
        name
        for name in features
        if name not in tainted and name not in ("default", "full") and name not in reached
    )
    return missing, sorted(reached & tainted)


def documented_features(lib_rs):
    """Every backticked name in the first cell of the crate-doc feature table."""
    names = set()
    for line in lib_rs.splitlines():
        row = re.match(r"^//!\s*\|([^|]*)\|", line)
        if row:
            names.update(re.findall(r"`([a-z0-9][a-z0-9-]*)`", row.group(1)))
    return names


def undocumented(features, lib_rs):
    documented = documented_features(lib_rs)
    return sorted(name for name in features if name != "default" and name not in documented)


def dockerfile_default_features(text):
    found = re.search(r'^ARG DEFAULT_FEATURES="([^"]*)"', text, re.MULTILINE)
    return found.group(1) if found else None


def dist_features(text):
    return tomllib.loads(text).get("dist", {}).get("features")


def main():
    failed = False
    for path, exemptions in CHECKS:
        with open(path, "rb") as f:
            manifest = tomllib.load(f)
        features = manifest.get("features", {})
        docs = manifest.get("package", {}).get("metadata", {}).get("docs", {}).get("rs", {})
        docs_missing, docs_heavy = docs_rs_gaps(features, docs)
        if docs_missing:
            failed = True
            print(f"{path}: [package.metadata.docs.rs] features miss: {', '.join(docs_missing)}")
        if docs_heavy:
            failed = True
            print(f"{path}: [package.metadata.docs.rs] enables: {', '.join(docs_heavy)}")
            print("  These overran the docs.rs sandbox (#794); list features individually.")
            if "default" in docs_heavy:
                print("  `default` reaches them: set `no-default-features = true` in [package.metadata.docs.rs].")
        gaps = missing(features, exemptions)
        if gaps:
            failed = True
            print(f"{path}: `full` does not enable: {', '.join(gaps)}")
            print("  Add them to `full` (or to an aggregate `full` enables).")
    with open(UMBRELLA[0], "rb") as f:
        umbrella = tomllib.load(f).get("features", {})
    with open(UMBRELLA[1]) as f:
        absent = undocumented(umbrella, f.read())
    if absent:
        failed = True
        print(f"{UMBRELLA[1]}: the `## Feature flags` table omits: {', '.join(absent)}")
    with open(DOCKERFILE) as f:
        image = dockerfile_default_features(f.read())
    if image != "full":
        failed = True
        print(f'{DOCKERFILE}: ARG DEFAULT_FEATURES must be "full", found {image!r}.')
        print("  The complete image is the CLI's `full` feature; extend `full` instead.")
    with open(DIST, "rb") as f:
        binaries = dist_features(f.read().decode())
    if binaries != ["full"]:
        failed = True
        print(f'{DIST}: [dist] features must be ["full"], found {binaries!r}.')
        print("  The prebuilt binaries are the CLI's `full` feature; extend `full` instead.")
    if failed:
        return 1
    print("full-feature-coverage: `full` enables every feature; the image and binaries build it")
    return 0


if __name__ == "__main__":
    sys.exit(main())
