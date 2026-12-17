import argparse
import json
import os
import platform
from pathlib import Path
import re
import statistics
import subprocess
import tempfile
import time


PAGE = 65_536
COLUMNS = {
    "id": "int64",
    "small_value": "int64",
    "int_value": "int64",
    "big_value": "int64",
    "amount": "string",
    "short_text": "string",
    "long_text": "string",
    "happened_at": "string",
    "happened_on": "string",
    "payload": "string",
    "ratio": "float64",
    "active": "boolean",
}


def timed(command, expected_columnar=None):
    darwin = platform.system() == "Darwin"
    flag = "-l" if darwin else "-v"
    if expected_columnar is not None:
        command = [command[0], "--log-level", "debug", *command[1:]]
    started = time.monotonic()
    result = subprocess.run(
        ["/usr/bin/time", flag, *map(str, command)],
        env={**os.environ, "LC_ALL": "C"},
        capture_output=True,
        text=True,
    )
    elapsed = time.monotonic() - started
    if result.returncode:
        raise RuntimeError(f"benchmark exited with {result.returncode}: {result.stderr}")
    if expected_columnar is not None:
        actual_columnar = "using scalar columnar read" in result.stderr
        if actual_columnar != expected_columnar:
            raise RuntimeError(f"unexpected columnar route in warmup: {result.stderr}")
    match = re.search(
        r"([0-9]+)\s+maximum resident set size"
        if darwin
        else r"Maximum resident set size \(kbytes\):\s*([0-9]+)",
        result.stderr,
    )
    if match is None:
        raise RuntimeError("could not read peak RSS from /usr/bin/time")
    return elapsed, int(match[1]) * (1 if darwin else 1024)


def row_args(args, work, label, query):
    output = work / f"{label}.parquet"
    parquet = {"compression": "snappy", "row_group_size": PAGE}
    if label in ("explicit", "columnar-explicit"):
        parquet["schema"] = [
            {"name": name, "type": kind, "nullable": True}
            for name, kind in COLUMNS.items()
        ]
    config = {
        "version": 1,
        "pipeline": {
            "source": {
                "type": "postgres",
                "config": {
                    "connection_url": "${env:FAUCET_BENCH_PG_URL}",
                    "query": query,
                    "batch_size": PAGE,
                    "columnar": label in ("columnar", "columnar-explicit"),
                },
            },
            "sink": {
                "type": "file",
                "config": {"path": str(output), "parquet": parquet},
            },
        },
    }
    config_path = work / f"{label}.json"
    config_path.write_text(json.dumps(config))
    return [args.faucet, "run", "--no-env-file", config_path]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--faucet", required=True, type=lambda p: Path(p).resolve())
    parser.add_argument("--probe", required=True, type=lambda p: Path(p).resolve())
    parser.add_argument("--rows", default=10_000_000, type=int)
    parser.add_argument("--runs", default=3, type=int)
    args = parser.parse_args()
    if not 1 <= args.rows <= 10_000_000 or args.runs < 1:
        parser.error("choose 1–10,000,000 rows and at least one measured run")
    if "FAUCET_BENCH_PG_URL" not in os.environ:
        parser.error("set FAUCET_BENCH_PG_URL to the disposable benchmark database")

    fields = ", ".join(
        "payload::text AS payload" if column == "payload" else column
        for column in COLUMNS
    )
    query = (
        f"SELECT {fields} FROM faucet_copy_bench "
        f"WHERE id <= {args.rows} ORDER BY id"
    )
    paths = ("inferred", "explicit", "columnar", "columnar-explicit", "probe")
    measured = {label: [] for label in paths}
    with tempfile.TemporaryDirectory(prefix="faucet-parquet-bench-") as temp:
        work = Path(temp)
        query_file = work / "query.sql"
        query_file.write_text(query)
        commands = {label: row_args(args, work, label, query) for label in paths[:-1]}
        commands["probe"] = [
            args.probe, "copy", query_file, work / "probe.parquet"
        ]
        for round_index in range(args.runs + 1):
            order = paths[round_index % len(paths):] + paths[:round_index % len(paths)]
            for label in order:
                expected_columnar = (
                    label == "columnar" if round_index == 0 and label != "probe" else None
                )
                elapsed, rss = timed(commands[label], expected_columnar)
                print(
                    f"{'warmup' if round_index == 0 else round_index} "
                    f"{label} {elapsed:.2f} s {rss / 2**20:.1f} MiB",
                    flush=True,
                )
                if round_index:
                    measured[label].append((elapsed, rss))
            for label in paths[:-1]:
                comparison = subprocess.check_output(
                    [args.probe, "compare", work / f"{label}.parquet", work / "probe.parquet"],
                    text=True,
                ).strip()
                if not comparison.startswith(f"{args.rows} identical rows,"):
                    raise RuntimeError(comparison)
                print(f"{label} Parquet parity: {comparison}", flush=True)
            for label in paths:
                (work / f"{label}.parquet").unlink()
        for label, samples in measured.items():
            elapsed = statistics.median(t for t, _ in samples)
            rss = statistics.median(r for _, r in samples)
            print(f"median {label} {elapsed:.2f} s {rss / 2**20:.1f} MiB")


if __name__ == "__main__":
    main()
