#!/usr/bin/env python3
"""Check that every planned coverage shard delivered a usable lcov report.

The Coverage job merges one lcov report per shard. A shard that finished its
tests but produced no report (killed, out of disk, a failed `cargo llvm-cov
report`) used to leave a hole the merged report did not show: the patch gate
then saw fewer instrumented lines and passed (#1168 R179). This lists every
planned shard and fails when its report is missing, empty, or holds no `SF:`
(source file) or no `DA:` (line hit) record.

Usage:
    coverage-inventory.py --shards shards [--expect libs-1,libs-2,...]

`--expect` defaults to coverage_shards.SHARD_NAMES, the one list the CI matrix
is checked against (scripts/test_coverage_inventory.py). Reports are named
`integration-<shard>.lcov`, except the unit shard's `unit-unit.lcov`.
"""

from __future__ import annotations

import argparse
import importlib.util
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent


def planned_shards() -> list[str]:
    spec = importlib.util.spec_from_file_location("coverage_shards", HERE / "coverage_shards.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return list(mod.SHARD_NAMES)


def report_name(shard: str) -> str:
    return "unit-unit.lcov" if shard == "unit" else f"integration-{shard}.lcov"


def problems(shards_dir: pathlib.Path, expect: list[str]) -> list[str]:
    """One message per shard whose report is missing, empty or hollow."""
    out = []
    for shard in expect:
        name = report_name(shard)
        path = shards_dir / name
        if not path.is_file():
            out.append(f"shard {shard}: {name} is missing")
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        if not text.strip():
            out.append(f"shard {shard}: {name} is empty")
        elif not any(line.startswith("SF:") for line in text.splitlines()):
            out.append(f"shard {shard}: {name} has no source-file record (SF:)")
        elif not any(line.startswith("DA:") for line in text.splitlines()):
            out.append(f"shard {shard}: {name} has no line-hit record (DA:)")
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--shards", default="shards")
    ap.add_argument("--expect", default=None, help="comma-separated shard names")
    args = ap.parse_args(argv)
    expect = [s for s in args.expect.split(",") if s] if args.expect else planned_shards()
    found = problems(pathlib.Path(args.shards), expect)
    if found:
        for message in found:
            print(f"::error::coverage inventory: {message}")
        print(f"coverage-inventory: {len(found)} of {len(expect)} shard report(s) unusable", file=sys.stderr)
        return 1
    print(f"coverage-inventory: all {len(expect)} shard reports present and non-empty")
    return 0


if __name__ == "__main__":
    sys.exit(main())
