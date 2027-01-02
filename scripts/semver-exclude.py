#!/usr/bin/env python3
"""Print the comma-separated `exclude` list for the API-stability gate (#789
SUPPLY-18): the always-excluded packages plus every publishable workspace
crate that has no release on crates.io yet (nothing to compare against).
A crate drops out of the list by itself on its first release, so a published
crate can never stay unguarded because someone forgot to prune the list.

    scripts/semver-exclude.py                  # uses `cargo metadata`
    scripts/semver-exclude.py --default-features   # the ZIP_BLOCKED_EXCEL set
"""
import json
from concurrent.futures import ThreadPoolExecutor
import subprocess
import sys
import time
import urllib.error
import urllib.request

# faucet-cli / faucet-stream: binary + umbrella, checked through their parts.
ALWAYS = [
    "faucet-cli",
    "faucet-stream",
]

# #918: on 2026-10-16 every `zip` release but 9.x was yanked. Until calamine /
# rust_xlsxwriter and duckdb release on zip 9, these crates cannot resolve
# with every feature on. Remove each list when its upstream releases.
#
# Excel (calamine, rust_xlsxwriter) is optional, so these are still checked,
# with default features, by a second step of the gate.
ZIP_BLOCKED_EXCEL = [
    "faucet-core",
    "faucet-common-file",
    "faucet-sink-azure-blob",
    "faucet-sink-file",
    "faucet-sink-gcs",
    "faucet-sink-s3",
    "faucet-sink-sftp",
    "faucet-source-azure-blob",
    "faucet-source-file",
    "faucet-source-gcs",
    "faucet-source-s3",
    "faucet-source-sftp",
]
# Unguarded meanwhile: duckdb is not optional in these, and the published
# rest / xml baselines need zip 2 directly (their next release uses zip 9).
ZIP_BLOCKED_DUCKDB = [
    "faucet-sink-duckdb",
    "faucet-source-duckdb",
    "faucet-transform-sql",
    "faucet-source-rest",
    "faucet-source-xml",
]


def index_path(name: str) -> str:
    n = name.lower()
    if len(n) <= 2:
        return f"{len(n)}/{n}"
    if len(n) == 3:
        return f"3/{n[0]}/{n}"
    return f"{n[:2]}/{n[2:4]}/{n}"


ATTEMPTS = 4


def published(name: str, sleep=time.sleep) -> bool:
    """Whether crates.io has a release of `name`. A 404 is "no"; a transient
    failure (5xx, timeout, connection) is retried with backoff and then raised,
    never read as "not published" (that would silently unguard a crate)."""
    url = f"https://index.crates.io/{index_path(name)}"
    for attempt in range(ATTEMPTS):
        try:
            with urllib.request.urlopen(url, timeout=30) as r:
                return any(line.strip() for line in r.read().decode().splitlines())
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return False
            if e.code < 500 and e.code != 429:
                raise
            error = e
        except (urllib.error.URLError, OSError) as e:
            error = e
        if attempt == ATTEMPTS - 1:
            raise error
        sleep(2**attempt)
    raise AssertionError("unreachable")


def unpublished(names: list[str], lookup=published) -> list[str]:
    """The names with no release, in the order given (the lookups run
    concurrently; the output order does not depend on which finishes first)."""
    if not names:
        return []
    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(lookup, names))
    return [n for n, ok in zip(names, results) if not ok]


def main() -> int:
    if sys.argv[1:] == ["--default-features"]:
        print(",".join(ZIP_BLOCKED_EXCEL))
        return 0
    meta = json.loads(
        subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version", "1"])
    )
    exclude = list(ALWAYS) + ZIP_BLOCKED_EXCEL + ZIP_BLOCKED_DUCKDB
    candidates = [
        pkg["name"]
        for pkg in meta["packages"]
        if pkg["name"] not in exclude and pkg.get("publish") != []
    ]
    exclude += unpublished(candidates)
    print(",".join(exclude))
    return 0


if __name__ == "__main__":
    sys.exit(main())
