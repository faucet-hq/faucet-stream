---
title: "Benchmarks"
description: "Reproducible PostgreSQL-to-Parquet measurements and batch throughput comparisons with Meltano."
---

## Current Faucet CLI on macOS

On an Apple M4 Pro, the current CLI processed **1,024,314 rows/s** and used
**18.28 MiB** peak RSS on a one-million-row CSV → JSONL run.
[Measurement details](https://github.com/faucet-hq/faucet-stream/blob/main/BENCHMARKS.md#csv-to-jsonl-on-macos)

## PostgreSQL to Parquet

On an Apple M4 Pro running OrbStack's ARM64 Linux guest, the production
CLI's opt-in columnar path processed 10 million rows **2.41× as fast** as
the default row path and used **51.6% less peak RSS**. Both paths wrote
local Snappy Parquet with an inferred schema.

| Metric | Default rows | Opt-in columnar | Change |
|---|---:|---:|---:|
| Throughput | 255,881 rows/s | 616,627 rows/s | +141.0% |
| Wall time | 39.08 s | 16.22 s | −58.5% |
| Peak RSS | 372.60 MiB | 180.32 MiB | −51.6% |

The medians cover three timed runs after a warmup with PostgreSQL 16.16.
Every output pair matched values, types, nullability, and column order for
all 10 million rows. Set `source.config.columnar: true` for eligible full reads.
[Reproduction and raw samples](https://github.com/faucet-hq/faucet-stream/tree/main/benchmarks/postgres-parquet#production-cli-results)

## Comparison with Meltano

The harness runs Faucet and Meltano against the same seeded inputs for
CSV → JSONL, PostgreSQL → JSONL, and PostgreSQL → PostgreSQL. The database
write workload uses Faucet COPY and Meltano INSERT with 5,000-row batches.
[Workloads and methodology](https://github.com/faucet-hq/faucet-stream/blob/main/BENCHMARKS.md#faucet-stream-vs-meltano-singer)

## How to reproduce

Run the Meltano comparison on your own hardware.

```bash
make bench            # Scenario A (CSV → JSONL, 1M rows) — no infra
make bench-smoke      # 100k-row smoke run
make bench-postgres   # adds Scenarios B & C (needs Docker)
```

Results land in `benchmarks/results/`. One independent confirmation on your own
hardware is worth more to this project than a new connector — open an issue or PR
with your output, **especially if faucet does not win.** See
[`benchmarks/README.md`](https://github.com/faucet-hq/faucet-stream/blob/main/benchmarks/README.md)
and [Performance tuning](/faucet-stream/operations/tuning/) for the levers behind these
numbers.
