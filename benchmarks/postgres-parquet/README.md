# PostgreSQL to Parquet columnar probe

This benchmark compares the CLI row and opt-in scalar paths with a standalone
sqlx-to-Arrow prototype. The explicit-schema opt-in case exercises row fallback. It uses a wide synthetic table with nullable decimals, strings and
JSON, plus integers, a double, timestamps, dates and a boolean. The query casts
JSONB to text in every path. All paths read the same ordered rows and write
Snappy Parquet with 65,536 rows per group. The probe closes and syncs its output
before the timer stops.

## Run locally

Use a disposable PostgreSQL database. Set `FAUCET_BENCH_PG_URL` to its
connection URL, then run from the repository root.

```sh
psql "$FAUCET_BENCH_PG_URL" -X -v ON_ERROR_STOP=1 -f benchmarks/postgres-parquet/load.sql

make bench-postgres-parquet
```

The harness runs one warmup and three measured copies per path by default.
The warmup checks which CLI runs use scalar columnar reads.
It rotates their order, measures peak RSS in separate processes, and verifies
the Parquet files after every round. Verification compares every field, null
and value in row order, and reports whether column order also agrees. Once
the release binaries have been built, run a shorter check with:

```sh
python3 benchmarks/postgres-parquet/run.py \
  --faucet target/release/faucet \
  --probe benchmarks/postgres-parquet/target/release/faucet-postgres-parquet-probe \
  --rows 1000000 --runs 1
```

## Production CLI results

Ten million rows on December 17, 2026, with a four-vCPU AMD EPYC 9V74
runner on Ubuntu 24.04, PostgreSQL 16.16 on loopback, and Rust 1.99.1
release builds from `c5f29d8`. Each median uses three measured runs
after a warmup.

| Path | Measured wall times (s) | Median wall (s) | Median peak RSS (MiB) |
| --- | --- | ---: | ---: |
| CLI rows, inferred Parquet schema | 67.21, 67.94, 68.06 | 67.94 | 371.6 |
| CLI rows, explicit Parquet schema | 57.21, 56.16, 57.40 | 57.21 | 368.8 |
| CLI columnar, inferred Parquet schema | 34.83, 34.14, 34.08 | 34.14 | 211.9 |
| CLI columnar opt-in, explicit schema (row fallback) | 56.69, 56.83, 56.52 | 56.69 | 383.3 |
| sqlx → Arrow probe | 35.49, 35.42, 35.68 | 35.49 | 139.5 |

The production columnar path ran **1.99× as fast** as the default
inferred-schema row path with **43.0% lower median peak RSS**. The warmup
confirmed the columnar route and the explicit-schema fallback. Every Parquet
comparison matched all ten million rows, field types, nullability and column
order. [GitHub Actions run](https://github.com/faucet-hq/faucet-stream/actions/runs/50009658252/job/154155769883)

An earlier run on a four-vCPU Intel Xeon 6975P-C runner measured medians of
62.83 s and 363.6 MiB for rows, and 30.26 s and 179.9 MiB for columnar.
Both runs built the same Rust source, lockfile, and feature set. From Intel
to AMD, the measured columnar wall time rose 12.8% and its peak RSS rose
17.8%.
[Earlier production CLI run](https://github.com/faucet-hq/faucet-stream/actions/runs/49988802000)

## Recorded prototype baseline

Ten million rows on macOS arm64 with PostgreSQL 17.12 on loopback, Rust
1.99.1, release builds, and the CLI from `b944a1e2`. Peak RSS is the
median of the per-process high-water marks.

| Path | Measured wall times (s) | Median wall (s) | Median peak RSS (MiB) |
| --- | --- | ---: | ---: |
| CLI rows, inferred Parquet schema | 35.95, 35.57, 35.64 | 35.64 | 368.3 |
| CLI rows, explicit Parquet schema | 25.20, 25.37, 25.23 | 25.23 | 377.0 |
| sqlx → Arrow probe | 14.27, 14.25, 14.28 | 14.27 | 133.4 |

Every output matched the probe's ten million rows, values, field types and
nullability. The comparison reports column order separately. The probe was 2.50× as fast as the inferred
row path and 1.77× as fast as the explicit row path on this workload.

This earlier run evaluated the fixed-query prototype for [#1113](https://github.com/faucet-hq/faucet-stream/issues/1113).
