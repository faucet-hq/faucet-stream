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

This probe exercises a fixed query and a known schema on local data. Production
columnar reads still need the query coverage, cancellation, deadline,
governance and destination checks in [#1113](https://github.com/faucet-hq/faucet-stream/issues/1113).
