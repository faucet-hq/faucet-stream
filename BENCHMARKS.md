# Benchmarks

The current Faucet CLI processed **1,024,314 rows/s** and used **18.28 MiB**
median peak RSS on a one-million-row CSV → JSONL run on an Apple M4 Pro.

## CSV to JSONL on macOS

Faucet CLI 1.18.2 from `c5f29d8` read seed-42 CSV fixtures on an Apple M4 Pro
with 14 cores and 48 GB RAM, running macOS 26.7.3. The CLI was built with Rust
1.99.1 using fat LTO and one codegen unit. The table reports medians from five
timed runs after one warmup. Each timed run recorded process peak RSS using
macOS `wait4`.

| Input rows | Metric | Measurement |
|---:|---|---:|
| 100,000 | Throughput | 792,490 rows/s |
| 100,000 | Wall time | 0.126 s |
| 100,000 | Peak RSS | 18.11 MiB |
| 1,000,000 | Throughput | 1,024,314 rows/s |
| 1,000,000 | Wall time | 0.976 s |
| 1,000,000 | Peak RSS | 18.28 MiB |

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

### Reproduce the workloads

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

Tool versions and hardware are captured in `benchmarks/results/versions.txt`.
The harness pins Meltano 4.4.1 and the Singer plugins listed in
[`benchmarks/meltano/meltano.yml`](benchmarks/meltano/meltano.yml).

## Results

On December 18, 2026, Faucet CLI 1.18.2 from `c5f29d8` and Meltano
4.4.1 with Python 3.12.16 ran on the same Apple M4 Pro running OrbStack ARM64 Linux.
Both used the same seed-42 fixtures. PostgreSQL 16.16 ran in the same guest.
The release CLI used Rust 1.99.1, fat LTO, and one codegen unit.

The run used one warmup and three timed samples per tool and workload.
The order alternated between rounds. Peak RSS is the largest sum of
resident memory across the pipeline's process group, sampled every 20 ms.
PostgreSQL server memory is outside both process groups.
The table reports median time and median peak RSS. Throughput divides
the verified row count by median time. Every sample passed the row-count check.
The final PostgreSQL destinations also matched every fixture value after
normalizing types and excluding Singer metadata.

The Singer plugins came from the harness pins. The tap-csv v1.3.2 source
tag declares package version 1.2.0. The PostgreSQL destination workload
used Faucet COPY and Meltano multi-row INSERT with 5,000-row batches.

| Workload | Rows | Tool | Median wall time (s) | Stddev (s) | Rows/s | Median peak RSS (MiB) |
|---|---:|---|---:|---:|---:|---:|
| CSV → JSONL | 100,000 | Faucet | 0.115 | 0.007 | 870,918 | 20.98 |
| CSV → JSONL | 100,000 | Meltano | 5.369 | 0.010 | 18,625 | 177.53 |
| CSV → JSONL | 1,000,000 | Faucet | 1.142 | 0.034 | 875,296 | 23.29 |
| CSV → JSONL | 1,000,000 | Meltano | 49.680 | 1.143 | 20,129 | 339.64 |
| Postgres → JSONL | 1,000,000 | Faucet | 1.716 | 0.018 | 582,887 | 19.93 |
| Postgres → JSONL | 1,000,000 | Meltano | 61.113 | 1.994 | 16,363 | 351.16 |
| Postgres → Postgres | 1,000,000 | Faucet (COPY) | 3.447 | 0.076 | 290,091 | 40.41 |
| Postgres → Postgres | 1,000,000 | Meltano (INSERT) | 74.622 | 0.370 | 13,401 | 489.44 |

## Measurement scope

- All three comparisons measure local batch runs with the connector
  configurations listed above. Throughput depends on input shape, connector
  options, and the host. Startup and subprocess costs are included in the
  end-to-end timing.
- The CSV comparison preserves string-valued cells. The PostgreSQL comparison
  uses typed decoding. Singer targets can add metadata that changes output size.
  The comparison harness checks row counts.
- In a separate CSV run on the Apple M4 Pro, the same CLI and batch settings used median peak RSS of
  **15.25 MiB for one row** and **18.05 MiB for one million rows**, with five
  samples per size. The process footprint includes startup and connector buffers.

## PostgreSQL to Parquet in the production CLI

On an Apple M4 Pro running OrbStack's ARM64 Linux guest, the production CLI
copied 10 million PostgreSQL rows to local Snappy Parquet. The opt-in
columnar path ran **2.41× as fast** as the default row path and used
**51.6% less peak RSS**. Both paths used inferred Parquet schemas.

| Metric | Default rows | Opt-in columnar | Change |
|---|---:|---:|---:|
| Throughput | 255,881 rows/s | 616,627 rows/s | +141.0% |
| Wall time | 39.08 s | 16.22 s | −58.5% |
| Peak RSS | 372.60 MiB | 180.32 MiB | −51.6% |

Both paths used the release CLI built from `c5f29d8` with Rust 1.99.1.
PostgreSQL 16.16 and the CLI ran in the same OrbStack guest. The table
reports medians from three timed runs per path after a warmup. Every
output pair matched field types, nullability, column order, and all values.
[Raw samples and reproduction](benchmarks/postgres-parquet/README.md#production-cli-results)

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
