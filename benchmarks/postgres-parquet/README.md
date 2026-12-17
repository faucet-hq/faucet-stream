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

cargo build --release --locked -p faucet-cli --no-default-features \
  --features source-postgres,sink-file,file-format-parquet,arrow,mimalloc,observability
cargo build --release --locked --manifest-path benchmarks/postgres-parquet/Cargo.toml

python3 benchmarks/postgres-parquet/run.py \
  --faucet target/release/faucet \
  --probe benchmarks/postgres-parquet/target/release/faucet-postgres-parquet-probe
```

The harness runs one warmup and three measured copies per path by default.
The warmup checks which CLI runs use scalar columnar reads.
It rotates their order, measures peak RSS in separate processes, and verifies
the Parquet files after every round. Verification compares every field, null
and value in row order, and reports whether column order also agrees. Use
`--rows 1000000 --runs 1` for a shorter run.

## Production CLI results

Ten million rows on Ubuntu 24.04 with a four-vCPU Intel Xeon 6975P-C
runner, PostgreSQL 16.16 on loopback and Rust 1.99.1 release builds.
Each median uses three measured runs after a warmup.

| Path | Measured wall times (s) | Median wall (s) | Median peak RSS (MiB) |
| --- | --- | ---: | ---: |
| CLI rows, inferred Parquet schema | 67.24, 62.83, 61.69 | 62.83 | 363.6 |
| CLI rows, explicit Parquet schema | 49.59, 49.62, 50.16 | 49.62 | 382.3 |
| CLI columnar, inferred Parquet schema | 30.43, 30.09, 30.26 | 30.26 | 179.9 |
| CLI columnar opt-in, explicit schema (row fallback) | 49.07, 51.55, 51.63 | 51.55 | 395.5 |
| sqlx → Arrow probe | 28.17, 27.91, 27.91 | 27.91 | 139.4 |

The production columnar path ran **2.08× as fast** as the default
inferred-schema row path with **50.5% lower median peak RSS**. The warmup
confirmed the columnar route and the explicit-schema fallback. Every Parquet
comparison matched all ten million rows, field types, nullability and column
order. [GitHub Actions run](https://github.com/faucet-hq/faucet-stream/actions/runs/49988802000)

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
