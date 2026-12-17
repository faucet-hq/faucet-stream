# Benchmarks

## Changes from the previous published results

The published one-million-row CSV throughput fell **40.9%**, from
**700,574 to 413,787 rows/s**. Median wall time rose **69.0%** and peak RSS
rose **20.4%**. The October run used an Apple M3 Pro and Rust 1.96.0.
The December run used a four-vCPU AMD EPYC 9V45 runner on Ubuntu and Rust
1.99.1. In a controlled version comparison on a single M4 Pro, faucet
throughput rose **16.7%**, from **877,439 to 1,024,314 rows/s**, and peak RSS
fell **0.8%**.
[Same-machine CSV comparison](#csv-to-jsonl-across-faucet-versions)

Peak RSS in the published PostgreSQL COPY comparison rose **66.3%**,
from **33.8 to 56.2 MiB**, across the October Mac and December Linux runs.
Testing both versions on one Linux runner showed **56.5% higher throughput**
and **5.1% lower peak RSS** for the current COPY pipeline.
[Same-runner PostgreSQL comparison](#postgresql-pipelines-across-faucet-versions)

The latest 10-million-row Parquet columnar result took **12.8% longer**
and used **17.8% more peak RSS** than the previous one. The two Parquet
runs built the same CLI sources and dependencies on different CPU models.
[Parquet runs](benchmarks/postgres-parquet/README.md#production-cli-results)

## PostgreSQL to Parquet in the production CLI

On a 10-million-row fixture, `source.config.columnar: true` copied a full
PostgreSQL query to local Snappy Parquet with an inferred schema. The production
CLI was **1.99× as fast** as its default row path and used **43.0% less peak RSS**.

| Production CLI path | Median wall time | Median peak RSS |
|---|---:|---:|
| Default rows, inferred Parquet schema | 67.94 s | 371.6 MiB |
| Opt-in columnar, inferred Parquet schema | 34.14 s | 211.9 MiB |

The medians cover three measured runs after a warmup on Ubuntu 24.04, a four-vCPU
AMD EPYC 9V74 runner with PostgreSQL 16.16 on loopback. The harness checked
all 10 million values per column, field types, nullability and column order for
every output. Explicit Parquet schemas used the row path. See the
[full results and reproduction steps](benchmarks/postgres-parquet/README.md)
and the [recorded GitHub Actions run](https://github.com/faucet-hq/faucet-stream/actions/runs/50009658252/job/154155769883).

## CSV to JSONL across faucet versions

Faucet v1.14.0 (`ce5676a`) and the current build (`c5f29d8`) processed the
same 100,000-row and 1-million-row CSV fixtures (seed 42) on an Apple M4 Pro
with 14 cores and 48 GB RAM, running macOS 26.7.3. Both used Rust 1.99.1, fat
LTO, one codegen unit, and the same connector features. Each build ran once
to warm up, then five times in alternating order at each size. Peak RSS was
recorded with macOS `wait4` on every timed run. JSONL outputs matched byte
for byte at both sizes.

Build each revision with the feature list in [Exact reproduction](#exact-reproduction).
For v1.14.0, use the `release` profile with `CARGO_PROFILE_RELEASE_LTO=fat`
and `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`.

| Input rows | Metric | v1.14.0 | Current CLI | Change |
|---:|---|---:|---:|---:|
| 100,000 | Throughput | 717,662 rows/s | 792,490 rows/s | +10.4% |
| 100,000 | Wall time | 0.139 s | 0.126 s | −9.4% |
| 100,000 | Peak RSS | 17.72 MiB | 18.11 MiB | +2.2% |
| 1,000,000 | Throughput | 877,439 rows/s | 1,024,314 rows/s | +16.7% |
| 1,000,000 | Wall time | 1.140 s | 0.976 s | −14.3% |
| 1,000,000 | Peak RSS | 18.44 MiB | 18.28 MiB | −0.8% |

The first independent 1-million-row session measured 876,511 → 998,723 rows/s
(+13.9%). Peak RSS in that session was sampled once per build. The table above
uses the repeat session's five peak RSS samples per build.

## PostgreSQL pipelines across faucet versions

Faucet v1.14.0 (`ce5676a`) and the current build (`c5f29d8`) each moved
one million rows from the same PostgreSQL 16.16 instance on a four-vCPU
Intel Xeon 6975P-C Ubuntu 24.04 runner. Both binaries used Rust 1.99.1, fat
LTO, one codegen unit, and the feature list in [Exact reproduction](#exact-reproduction).
Each pipeline ran one warmup and five measured runs per build in alternating
order. The COPY destinations were truncated before each sample. Peak RSS is
the faucet process's median high-water mark across the timed runs.

| Workload | Metric | v1.14.0 | Current CLI | Change |
|---|---|---:|---:|---:|
| PostgreSQL → JSONL | Throughput (rows/s) | 170,483 | 327,043 | +91.8% |
| PostgreSQL → JSONL | Wall time (s) | 5.866 | 3.058 | −47.9% |
| PostgreSQL → JSONL | Peak RSS (MiB) | 25.30 | 25.03 | −1.1% |
| PostgreSQL → PostgreSQL (COPY) | Throughput (rows/s) | 117,001 | 183,110 | +56.5% |
| PostgreSQL → PostgreSQL (COPY) | Wall time (s) | 8.547 | 5.461 | −36.1% |
| PostgreSQL → PostgreSQL (COPY) | Peak RSS (MiB) | 59.01 | 56.02 | −5.1% |

All one million JSONL records matched across builds after normalizing timestamp
spelling. Both COPY destinations matched the source table on every field.
[Runner logs](https://github.com/faucet-hq/faucet-stream/actions/runs/50079845149/job/154397295266) · [Raw samples](https://github.com/faucet-hq/faucet-stream/actions/runs/50079845149/artifacts/17130550849)

## CSV governance overhead

The same 1-million-row CSV was copied to JSONL with one guard enabled at a
time. All four cases used the same binary built from `c5f29d8` with
`quality,contract,masking`, a warmup, and five timed runs in rotating order on
an Apple M4 Pro with macOS 26.7.3.

| Configured guard | Median wall time | Rows/s | Wall time vs baseline |
|---|---:|---:|---:|
| None | 0.952 s | 1,050,353 | — |
| Quality: require `first_name` | 0.996 s | 1,004,088 | +4.6% |
| Contract: require a two-character `country` string | 0.964 s | 1,037,381 | +1.3% |
| Masking: replace `country` with `XX` | 1.121 s | 892,177 | +17.7% |

Each verified output held a million rows. The final quality and contract
outputs matched the baseline byte for byte. The final masking output held
`XX` in every row's `country`.
These numbers apply to these three individual rules. They include the full
CSV → JSONL pipeline cost and are separate from the Meltano comparison.

To reproduce, build the CLI as in [Exact reproduction](#exact-reproduction),
adding `quality,contract,masking` to the feature list. Generate the 1M-row
fixture with seed 42 and add one of these blocks under `pipeline:`
in [the CSV benchmark config](benchmarks/faucet/csv_to_jsonl.yaml):

```yaml
quality:
  record:
    - { type: not_null, field: first_name, on_failure: abort }

contract:
  version: "1.0.0"
  on_breach: fail
  allow_extra_fields: true
  fields:
    - { name: country, type: string, min_length: 2, max_length: 2 }

masking:
  rules:
    - name: mask_country
      match: { fields: [country] }
      action: { type: redact, mask: XX }
```

## Faucet-stream vs Meltano (Singer)

Faucet-stream and Meltano move the same seeded data in three local batch
pipelines. CSV → JSONL measures parsing and serialization. PostgreSQL →
JSONL adds typed row decoding, and PostgreSQL → PostgreSQL also includes
destination writes. See the measured throughput and peak memory for each
workload below.

Run `make bench` for CSV → JSONL, `make bench-smoke` for 100,000 rows, or
`make bench-postgres` for all three scenarios with Docker.
[Benchmark harness](benchmarks/README.md)

## Methodology

### Dataset (deterministic)

`scripts/gen_bench_data.py` emits a seeded CSV (`--seed 42`), so both tools consume
byte-identical input and re-runs are comparable. Columns exercise mixed types — an
`int` id, two strings, a float, an RFC3339 timestamp, a bool, and a small nested
JSON column (`attributes`):

```
id,first_name,country,amount,created_at,active,attributes
1,Eve,GB,6767.32,2020-01-01T00:01:22Z,false,"{""tier"":""free"",""score"":2.501,""tags"":[""beta"",""epsilon""]}"
```

Sizes: **1,000,000 rows** (primary) and **100,000 rows** (smoke). On-disk sizes are
recorded per run in `benchmarks/results/versions.txt` (the 100k CSV is ~11.5 MiB;
the 1M CSV is ~10× that).

### Scenarios

| Scenario | Main work | faucet | Meltano |
|---|---|---|---|
| **A — CSV → JSONL** (no infra, always run) | parsing and serialization | `source-file` → `sink-file` | `tap-csv` → `target-jsonl` |
| **B — Postgres → JSONL** (needs Docker) | typed row decode | `source-postgres` → `sink-file` | `tap-postgres` → `target-jsonl` |
| **C — Postgres → Postgres** (needs Docker) | **destination write (sink-bound)** | `source-postgres` → `sink-postgres` | `tap-postgres` → `target-postgres` |

### Measurement

- **Wall-clock**: [`hyperfine`](https://github.com/sharkdp/hyperfine), 1 warmup run
  followed by five timed runs by default. The results report the median and
  standard deviation for the sample count shown.
- **Peak RSS**: `/usr/bin/time` (`-l` on macOS, `-v` on Linux), one sampled run.
- **Throughput**: `rows ÷ median wall-clock`.
- **Parity**: both tools must emit the same row count; record shapes are
  spot-checked. See [measurement scope](#measurement-scope) for Singer metadata.

### Exact reproduction

```bash
# 1. Build the binary the harness uses (`release-lto`: fat LTO, one codegen
#    unit, as in the core / analytics / cdc images)
cargo build -p faucet-cli --profile release-lto \
  --no-default-features --features "source-file,sink-file,file-format-csv,source-postgres,sink-postgres"

# 2. Run (installs an isolated Meltano venv on first run)
scripts/run-bench.sh            # 1,000,000 rows, 5 runs (Scenario A)
scripts/run-bench.sh --smoke    # 100,000 rows
scripts/run-bench.sh --postgres # also Scenarios B & C (needs Docker)

# Results land in benchmarks/results/{versions.txt,results.md,raw/*.json}
```

Tool versions and hardware are captured per run in
`benchmarks/results/versions.txt`, including the full package list of Meltano and
of every plugin environment. Meltano itself is pinned in the harness
(`BENCH_MELTANO_VERSION`, default `4.4.1`). Each scenario ran both tools on its own
Ubuntu 24.04 runner with four vCPUs on December 17, 2026.

| Component | Version or configuration |
|---|---|
| CSV → JSONL runner | AMD EPYC 9V45 96-Core Processor, 16 GiB RAM |
| PostgreSQL → JSONL runner | AMD EPYC 7763 64-Core Processor, 16 GiB RAM |
| PostgreSQL → PostgreSQL runner | AMD EPYC 7763 64-Core Processor, 16 GiB RAM |
| Rust | 1.99.1 |
| faucet | 1.18.2 from `c5f29d8`, built with `release-lto` |
| hyperfine | 1.18.0 |
| Meltano | 4.4.1, Python 3.12.3 |
| Plugins | `tap-csv` 1.3.2, `tap-postgres` 0.9.0, `target-jsonl` 0.1.4, `target-postgres` 0.8.0 |
| PostgreSQL | 16 in Docker on the same host |

[CSV and PostgreSQL-to-JSONL run](https://github.com/faucet-hq/faucet-stream/actions/runs/50039297786), [PostgreSQL-to-PostgreSQL run](https://github.com/faucet-hq/faucet-stream/actions/runs/50024643299/job/154206600537)

## Results

### Scenario A — CSV → JSONL

**Primary run** with a 1,000,000-row CSV, seed 42, one warmup and two timed runs.

| Tool | Median wall time (s) | Stddev (s) | Rows/s | Peak RSS (MiB) | Rows out |
|---|---:|---:|---:|---:|---:|
| faucet-stream | 2.4167 | 0.1359 | 413,787 | 24.2 | 1,000,000 |
| Meltano (Singer) | 138.3044 | 0.6502 | 7,230 | 291.2 | 1,000,000 |

Faucet-stream processed 57.2× as many rows per second. Both tools
wrote exactly one million rows. [Run log](https://github.com/faucet-hq/faucet-stream/actions/runs/50039297786/job/154256982705)

**Smoke run — 100,000 rows** (11.5 MiB CSV, seed 42, one warmup and five
timed runs). This run used a four-vCPU AMD EPYC 9V74 runner on Ubuntu 24.04.
[Smoke run](https://github.com/faucet-hq/faucet-stream/actions/runs/50010048766)

| Tool | Median wall time | Stddev | Rows/s | Peak RSS | Rows out |
|---|---:|---:|---:|---:|---:|
| faucet-stream | 0.2432 s | 0.0121 s | 411,184 | 23.9 MiB | 100,000 |
| Meltano | 21.1598 s | 0.0775 s | 4,726 | 134.0 MiB | 100,000 |

### Scenario B — Postgres → JSONL

Both tools queried the same one-million-row PostgreSQL table from the seed-42
fixture and wrote local JSONL. Each tool ran one warmup and two timed runs.

| Tool | Median wall time (s) | Stddev (s) | Rows/s | Peak RSS (MiB) | Rows out |
|---|---:|---:|---:|---:|---:|
| faucet-stream | 4.4302 | 0.0370 | 225,723 | 23.4 | 1,000,000 |
| Meltano (Singer) | 330.1158 | 0.6551 | 3,029 | 289.7 | 1,000,000 |

Faucet-stream processed 74.5× as many rows per second. Both tools
wrote exactly one million rows. [Run log](https://github.com/faucet-hq/faucet-stream/actions/runs/50039297786/job/154256983158)

### Scenario C — Postgres → Postgres

Both tools copied the same one-million-row table to `bench_dest` in local
PostgreSQL. Each used 5,000-row write batches. Faucet-stream used
`write_method: copy` and Meltano used its default multi-row INSERT loader
with `use_copy` disabled. Each tool ran one warmup and five timed runs.
[Faucet config](benchmarks/faucet/postgres_to_postgres.yaml),
[Meltano config](benchmarks/meltano/meltano.yml)

| Tool | Median wall time (s) | Stddev (s) | Rows/s | Peak RSS (MiB) | Rows out |
|---|---:|---:|---:|---:|---:|
| faucet-stream (COPY) | 7.7545 | 0.0390 | 128,957 | 56.2 | 1,000,000 |
| Meltano (INSERT) | 270.3237 | 2.1086 | 3,699 | 287.7 | 1,000,000 |

The COPY configuration processed 34.9× as many rows per second as the
INSERT configuration. Both loaded exactly one million rows.
[Run log](https://github.com/faucet-hq/faucet-stream/actions/runs/50024643299/job/154206600537)

## Measurement scope

- All three comparisons measure local batch runs with the connector
  configurations shown above. Throughput depends on input shape, connector
  options, and the host. Startup and subprocess costs are included in the
  end-to-end timing.
- The CSV comparison preserves string-valued cells. The PostgreSQL comparison
  uses typed decoding. Singer targets can add metadata that changes output size.
  The comparison harness checks row counts.
- In a separate CSV run on the same M4 Pro used for the faucet version
  comparison, the same CLI and batch settings used median peak RSS of
  **15.25 MiB for one row** and **18.05 MiB for one million rows**, with five
  samples per size. The process footprint includes startup and connector buffers.

## Engine microbenchmarks

The December 17, 2026 runs used release builds on GitHub's Ubuntu 24.04
runners. Criterion values are point estimates. The instruction benchmark
counts instructions with Valgrind Callgrind. Each row describes a separate
workload.

| Benchmark | Input | Result |
|---|---|---|
| [Quality](https://github.com/faucet-hq/faucet-stream/actions/runs/50009658252/job/154155769977) | 1,000 records | 458.44 µs for granular checks, 375.23 µs for JSON Schema |
| [Observability](https://github.com/faucet-hq/faucet-stream/actions/runs/50009658252/job/154155770131) | 100,000 records, in-memory source and sink | 10.151 ms for direct calls, 9.846 ms for the pipeline without a metrics recorder, 9.972 ms with one |
| [Pipeline instructions](https://github.com/faucet-hq/faucet-stream/actions/runs/50009658252/job/154155769986) | 10,000 records, in-memory source and sink | 10,626,604 for direct calls, 10,543,827 for the pipeline without a metrics recorder, 10,622,611 with one |
| [SQL transform](https://github.com/faucet-hq/faucet-stream/actions/runs/50009658252/job/154155770164) | 100 / 1,000 / 10,000 records | Passthrough 0.545 / 1.740 / 16.649 ms. Group by 0.683 / 1.551 / 11.880 ms |
| [WASM identity transform](https://github.com/faucet-hq/faucet-stream/actions/runs/50010805299/job/154159689919) | 1,000 records | 1.154 ms |

The observability estimates with and without a metrics recorder have
overlapping confidence intervals. The CI regression check uses instruction
counts. See the [Cargo targets and reproduction commands](https://faucet-hq.github.io/faucet-stream/operations/tuning/#benchmarks).

## Arrow conversion microbenchmark

One in-memory Arrow → JSON Value → Arrow round trip on a six-column fixture,
using the current `faucet-core` functions and the legacy Arrow JSON adapter
from RFC 0002. The Parquet column sums the estimates for independently timed
in-memory decode and encode. JSONL is an in-memory text round trip. DuckDB
grouping measures the SQL transform, including conversion. All values are
Criterion point estimates on a four-vCPU Intel Xeon Platinum 8573C runner
with Ubuntu 24.04 on December 17, 2026.
[Run and complete timings](https://github.com/faucet-hq/faucet-stream/actions/runs/50009849901/job/154156435740)

| Rows per page | Production round trip | Legacy round trip | Parquet decode + encode | JSONL round trip | DuckDB grouping |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 698.45 µs | 1.005 ms | 170.14 µs | 798.67 µs | 3.041 ms |
| 10,000 | 9.215 ms | 12.168 ms | 1.453 ms | 11.361 ms | 23.064 ms |
| 50,000 | 78.574 ms | 87.571 ms | 7.795 ms | 60.165 ms | 111.180 ms |

The production round trip took about 4.1×, 6.3×, and 10.1× the summed
Parquet operations at these three page sizes. The production CLI benchmark
above measures a complete PostgreSQL-to-Parquet pipeline.

```sh
cargo bench --locked -p faucet-transform-sql --bench columnar_roundtrip -- \
  --sample-size 30 --warm-up-time 2 --measurement-time 3
```

## History

Results move as both tools change. Earlier published runs, for comparison:

| Run | faucet | Meltano | A: CSV → JSONL | B: Postgres → JSONL | C: Postgres → Postgres |
|---|---|---|---|---|---|
| 2026-12-17 | `c5f29d8` | 4.4.1 | 57.2× (2.42 s vs 138.30 s) | 74.5× (4.43 s vs 330.12 s) | 34.9× (7.75 s vs 270.32 s) |
| 2026-10-16 | 1.14.0 | 4.4.1 | ~80× (1.43 s vs 115.0 s) | ~24× (5.23 s vs 126.1 s) | ~10× (8.54 s vs 82.1 s) |
| 2026-07-09 | 1.2.0 | 4.2.1 | ~96× (1.40 s vs 135.5 s) | ~25× (5.56 s vs 139.2 s) | ~16× (8.12 s vs 129.8 s†) |

Between July and October 2026 on the M3 Pro, Meltano's Scenario C wall time
fell from about 130 seconds to 82 seconds. Faucet's times were within the
run-to-run variation. † July's Meltano Scenario C result came from a separate
session before the 5,000-row batch pin, with a standard deviation of 34 seconds.
October's two results came from the same session, with pinned batches and a
Meltano standard deviation of 1.2 seconds. The December comparisons used
GitHub-hosted Linux runners.
