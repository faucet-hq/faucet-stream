# faucet-stream benchmarks

The harness compares `faucet-stream` with [Meltano](https://meltano.com/)
on three local batch workloads using identical input.
[Results and methodology](../BENCHMARKS.md)

The [PostgreSQL → Parquet benchmark](postgres-parquet/README.md) also measures
the production CLI's default row path and opt-in columnar path on 10 million
rows, with exact Parquet output checks. The
[SQL columnar benchmark](sql-columnar/README.md) repeats the comparison for every
SQL source that offers `columnar: true` and records the 1.2x gate.

For Rust benchmark targets and their latest measurements, see the
[engine microbenchmarks](../BENCHMARKS.md#engine-microbenchmarks) and the
[Arrow conversion microbenchmark](../BENCHMARKS.md#arrow-conversion-microbenchmark).

## Layout

```
benchmarks/
  faucet/        faucet pipeline YAMLs (csv_to_jsonl, postgres_to_jsonl, postgres_to_postgres)
  meltano/       pinned Meltano project (meltano.yml: tap-csv/tap-postgres -> target-jsonl/target-postgres)
  postgres-parquet/  PostgreSQL fixture, production CLI timing, and Parquet parity checks
  sql-columnar/      row vs columnar read per SQL source (containers, embedded file, mock), gate results
  data/          generated dataset (gitignored)
  out/           faucet output (gitignored)
  results/       generated results: versions.txt, results.md, raw/*.json (gitignored)
../scripts/
  gen_bench_data.py   seeded deterministic dataset generator
  run-bench.sh        end-to-end orchestrator
```

## Prerequisites

- A release `faucet` binary with the CSV/JSONL and Postgres source+sink features:
  ```bash
  cargo build -p faucet-cli --profile release-lto \
    --no-default-features --features "source-file,sink-file,file-format-csv,source-postgres,sink-postgres"
  ```
- [`hyperfine`](https://github.com/sharkdp/hyperfine) for wall-clock timing.
- Python 3.10–3.14, the range Meltano 4.4 supports. The harness picks the newest
  one installed (`python3.14`, then 3.13, 3.12, 3.11, 3.10); set `BENCH_PYTHON`
  to choose another. Switching interpreters rebuilds `.bench-venv` and every
  plugin environment, so a run never mixes Python versions.
- Meltano itself is pinned (`4.4.1`; override with `BENCH_MELTANO_VERSION`) so a
  re-run compares against the same orchestrator. Plugin versions are pinned in
  `meltano.yml`; their transitive dependencies are not, so each plugin's
  `pip freeze` is written to `versions.txt` to explain any change in Meltano's
  numbers between runs.
- Docker (only for the optional Postgres scenario).

## Run it

```bash
# Fast validation (100k rows):
scripts/run-bench.sh --smoke

# The headline run (1,000,000 rows, 5 timed runs + 1 discarded warmup):
scripts/run-bench.sh

# Tweak:
scripts/run-bench.sh --rows 500000 --runs 7 --seed 42

# Scenarios B (Postgres -> JSONL) and C (Postgres -> Postgres, sink-bound) — needs Docker:
scripts/run-bench.sh --postgres
```

Scenarios B and C start PostgreSQL 16 in Docker and load the seeded
`bench` table. Scenario B writes JSONL. Scenario C writes to PostgreSQL
in 5,000-row batches with faucet COPY and Meltano's default INSERT loader.

Or via make:

```bash
make bench          # 1M rows
make bench-smoke    # 100k rows
make bench-postgres # 1M rows in all three scenarios
```

Outputs land in `benchmarks/results/`:
- `versions.txt` — hardware, OS, Rust/faucet/Meltano versions, `pip freeze` of Meltano and of every plugin venv, dataset size.
- `results.md` — the results table fragment (copied into `BENCHMARKS.md`).
- `raw/*.json` — the raw hyperfine exports (median/mean/stddev/min/max per run set).

The harness **degrades gracefully**: if Meltano fails to install (e.g. no
compatible Python), the faucet numbers are still produced and Meltano's row is
marked `TODO: run locally` rather than faked.

## Recording results in CI

Run each tool pair together on one runner. Save the result table, environment
capture, and raw timings as soon as each scenario finishes. Independent jobs
make each scenario's results available even if a later runner disconnects.
When retrying, use the verified artifacts for the completed scenarios and
re-run the pair with missing results.

To measure a change between Faucet versions, build both revisions with the
same Rust toolchain, features, and release settings. Run them on the same
machine against the same seeded data and database settings. Warm up both
builds, alternate the order of timed runs, and record elapsed time and peak
RSS for each sample. Check output equivalence before reporting the medians.
Use the same RSS measurement method for both builds. The Faucet process's
peak RSS excludes a separate PostgreSQL process.

When comparing published runs across hosts, report differences in the CPU,
OS, and build settings alongside the measured changes. CPU scheduling,
filesystem caches, and PostgreSQL I/O can all change timings between hosted
runners of the same size.

## Scenario B — Postgres → JSONL (manual, needs Docker)

Use these steps to run Scenario B by itself against a local PostgreSQL instance.

```bash
# 1. Start Postgres
docker run -d --name faucet-bench-pg -e POSTGRES_PASSWORD=bench \
  -p 55432:5432 postgres:16

export BENCH_PG_URL="postgres://postgres:bench@localhost:55432/postgres"

# 2. Generate + load the dataset
python3 scripts/gen_bench_data.py --rows 1000000 --seed 42 --out benchmarks/data/bench.csv
psql "$BENCH_PG_URL" -c "CREATE TABLE bench (
  id bigint, first_name text, country text, amount double precision,
  created_at timestamptz, active boolean, attributes jsonb);"
psql "$BENCH_PG_URL" -c "\copy bench FROM 'benchmarks/data/bench.csv' WITH (FORMAT csv, HEADER true);"

# 3. faucet
hyperfine --warmup 1 --runs 5 \
  "target/release-lto/faucet run benchmarks/faucet/postgres_to_jsonl.yaml"

# 4. Meltano
export TAP_POSTGRES_SQLALCHEMY_URL="postgresql://postgres:bench@localhost:55432/postgres"
cd benchmarks/meltano
hyperfine --warmup 1 --runs 5 --prepare 'rm -rf output' \
  "../../.bench-venv/bin/meltano run tap-postgres target-jsonl"

# 5. Tear down
docker rm -f faucet-bench-pg
```

Record the medians into `BENCHMARKS.md`'s Scenario B table.

## Determinism

The dataset is fully determined by `--seed` and `--rows` (a seeded `random.Random`),
so both tools consume byte-identical input and re-runs are comparable. The generator
prints the on-disk size; the harness records it in `versions.txt`.
