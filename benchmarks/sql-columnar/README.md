# SQL sources: row path vs opt-in scalar columnar read

Measures whether `columnar: true` is faster than the default row read for each
SQL source that offers it, source to local Parquet, end to end through the
release CLI. This is the gate from #1191: a source ships its columnar read only
when the two Parquet outputs match value for value **and** the columnar read is
at least 1.2x faster on a real backend. Sources that miss the gate, or cannot
be measured on a real backend, are not part of #1193.

`benchmarks/postgres-parquet` is the original PostgreSQL probe (10 million rows,
with a standalone sqlx-to-Arrow comparison). This harness generalises its method
to every source; the output check uses `compare.py` (pyarrow) instead of the
probe.

## Method

- One source per run (`run.py <source> --faucet <release faucet>`): start a
  throwaway container (or open an embedded file), load a wide table, run, remove
  the container (`docker rm -f -v`).
- Table `bench`: `id` (bigint), `small_value` (smallint), `int_value`,
  `big_value` (bigint), `amount` (decimal(18,4), nullable), `ratio` (double,
  with `NaN` every 997th row where the backend can store it), `short_text`
  (32 chars), `long_text` (128 chars, nullable), `happened_at` (timestamp),
  `happened_on` (date), `active` (boolean). 2,000,000 rows (Spanner: 1,000,000,
  the emulator loads slowly).
- Query: `SELECT <columns> FROM bench ORDER BY id` (Spanner emulator: without
  `ORDER BY`, its sort buffer is capped at 128 MiB; a primary-key scan returns key
  order). Same sink for both paths: local Parquet file, inferred schema, Snappy,
  65,536 rows per group, `batch_size` 65,536.
- Each path runs once to warm up (the columnar warm-up asserts the log line
  `using scalar columnar read`, so a silent fallback cannot be measured as a win)
  and three times timed, in alternating order. Wall time is the CLI process
  from start to exit; peak RSS is the process high-water mark from
  `/usr/bin/time -l`. After every round the two Parquet files are compared:
  names, order, types, nullability, row count and every value.
- Columns a source reads on rows by design (see each README) are left out of its
  table: ClickHouse (`Decimal`, `Float`) and Oracle (`NUMBER` with a scale or over
  18 digits). A table with such a column gets no speed-up from `columnar: true`;
  it is counted in `faucet_source_scalar_fallback_total`.

## Run

```sh
cargo build --release -p faucet-cli --no-default-features --features \
  source-postgres,source-mysql,source-mssql,source-clickhouse,source-oracle,source-spanner,source-duckdb,source-redshift,source-databricks,sink-file,file-format-parquet,arrow,mimalloc,observability
python3 -m venv .venv && .venv/bin/pip install pyarrow 'duckdb==1.5.*' google-cloud-spanner
.venv/bin/python benchmarks/sql-columnar/run.py postgres --faucet target/release/faucet
```

`run.py` writes `results/<source>.json`. Oracle needs the Instant Client at
`~/instantclient_23_3` (passed as `DYLD_LIBRARY_PATH` through `env`, because SIP
strips it from `/usr/bin/time`). `databricks_mock.py` is a local stand-in for
the Statement Execution API (see below).

## Results

Apple M4 Pro (14 cores, 48 GiB), macOS 26.x; Docker via OrbStack (14 CPUs,
15.7 GiB). Release CLI `faucet 1.19.0` built from `640f841e` (Rust 1.100.1,
features above). Medians of three timed runs.

| Source | Backend | Rows | Rows path | Columnar | Speed-up | Peak RSS rows / columnar | Outputs match | Gate (>= 1.2x, measured on the database's own server software) |
|---|---|---:|---:|---:|---:|---:|:---:|:---:|
| postgres | PostgreSQL 17 container | 2,000,000 | 6.66 s | 2.99 s | 2.23x | 318 / 145 MiB | yes | pass |
| mysql | MySQL 8.4 container | 2,000,000 | 7.11 s | 3.15 s | 2.26x | 347 / 140 MiB | yes | pass |
| mssql | SQL Server 2022 CU14 container (amd64 under emulation) | 2,000,000 | 8.82 s | 4.88 s | 1.81x | 365 / 165 MiB | yes | pass |
| clickhouse | ClickHouse 23.3.8 container (no Decimal/Float columns) | 2,000,000 | 5.68 s | 3.11 s | 1.83x | 325 / 200 MiB | yes | pass |
| duckdb | embedded database file | 2,000,000 | 4.80 s | 1.39 s | 3.46x | 1696 / 1026 MiB | yes | pass |
| spanner | **emulator** 1.5.59 (the gRPC client is real, the server is not Spanner) | 1,000,000 | 7.12 s | 5.14 s | 1.38x | 599 / 415 MiB | yes | pass |
| redshift | **proxy**: the Redshift wire path against a PostgreSQL 17 container | 2,000,000 | 6.29 s | 2.63 s | 2.39x | 312 / 179 MiB | yes | **proxy: not a ship criterion, dropped** |
| oracle | Oracle Free 23 container (arm64), Instant Client 23.3 (no decimal columns) | 2,000,000 | 11.01 s | 9.40 s | 1.17x | 821 / 338 MiB | yes | **fail** |
| databricks | **mock** Statement Execution API on loopback | 2,000,000 | 6.98 s | 2.73 s | 2.56x | 499 / 365 MiB | yes | **unmeasured** |

All 3 timed rounds of every row above produced identical Parquet.

Per-round samples are in `results/*.json` (not committed; regenerate).

### Reading the numbers

- The oracle, databricks and redshift rows were measured before their columnar read was removed from
  this branch; `run.py` keeps their loaders so the numbers can be reproduced from the
  commit that carried them, and so a future attempt can be measured the same way.

- The gate is applied uniformly: a source ships only when it is measured against
  that database's own server software. The official Spanner emulator counts (the
  gRPC client is real; its server speed is not Spanner's, so a real instance can
  differ). The Redshift row is a proxy (the Redshift wire path against
  PostgreSQL 17, not a Redshift cluster) and does not count, so Redshift is
  dropped from #1193 like Oracle and Databricks; the loader stays in `run.py`.
- Oracle misses the gate (1.17x on identical, repeatable timings: 11.01, 11.00,
  12.01 s against 9.39, 9.40, 9.48 s). It is dropped from #1193.
- Databricks: the mock exercises the CLI's real HTTP, JSON and decode path end to
  end, but there is no warehouse, no cloud-storage hop and no network latency, so
  the 2.56x is an upper bound that says nothing about the service, where the wait
  for the warehouse and the chunk download dominate and are the same for both
  paths. It counts as unmeasured on a real backend and is dropped from #1193.
- MSSQL ran as an amd64 image under emulation, so absolute times are slower than
  on a native host; both paths pay the same server cost.

The harness publishes every container port on `127.0.0.1` only, generates a
fresh random database password per run (never printed), and keeps the DuckDB
file in a private temporary directory that is removed at exit.
`python3 run.py --self-check` (no Docker needed) asserts all three.
