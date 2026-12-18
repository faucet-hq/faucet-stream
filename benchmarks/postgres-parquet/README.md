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

On December 18, 2026, Faucet CLI 1.18.2 from `c5f29d8` copied ten million
rows using both the default and opt-in columnar paths. The CLI and
PostgreSQL 16.16 ran in OrbStack's ARM64 Linux guest on an Apple M4 Pro with
14 guest CPUs and 15.7 GiB guest memory. The CLI used Rust 1.99.1 and the
release features from `make bench-postgres-parquet`. Both paths used a
65,536-row batch size and wrote local Snappy Parquet with an inferred schema.

| Metric | Default rows | Opt-in columnar | Change |
|---|---:|---:|---:|
| Throughput | 255,881 rows/s | 616,627 rows/s | +141.0% |
| Median wall time | 39.08 s | 16.22 s | −58.5% |
| Median peak RSS | 372.60 MiB | 180.32 MiB | −51.6% |

Each path ran once to warm up and three times in alternating order. Peak
RSS is the CLI process high-water mark from Linux `wait4`. Setup and
output verification ran outside the timing window. All four output pairs
matched on every value, field type, nullability, and column order.

| Timed round | Default wall time (s) | Columnar wall time (s) | Default peak RSS (MiB) | Columnar peak RSS (MiB) |
|---:|---:|---:|---:|---:|
| 1 | 39.081 | 16.651 | 400.36 | 194.97 |
| 2 | 42.829 | 16.023 | 366.75 | 180.32 |
| 3 | 38.827 | 16.217 | 372.60 | 178.64 |
