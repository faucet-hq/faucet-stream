---
title: "Benchmarks"
description: "Reproducible PostgreSQL-to-Parquet measurements and batch throughput comparisons with Meltano."
---

## Changes from the previous results

The published CSV rate dropped **40.9%**, from **700,574 rows/s** on an
Apple M3 Pro to **413,787 rows/s** on a four-vCPU AMD EPYC 9V45 Ubuntu runner.
Wall time rose **69.0%** and peak RSS rose **20.4%**. On a single M4 Pro,
the CLI version comparison measured **16.7% higher throughput** and
**0.8% lower peak RSS** with byte-identical output.
[Full benchmark comparison](https://github.com/faucet-hq/faucet-stream/blob/main/BENCHMARKS.md#changes-from-the-previous-published-results)

## PostgreSQL to Parquet

On 10 million rows, the production faucet CLI's opt-in columnar path was
**1.99× as fast** as the default row path and used **43.0% less peak memory**.
Both wrote local Snappy Parquet with an inferred schema.

| CLI path | Median wall time | Median peak RSS |
|---|---:|---:|
| Default rows | 67.94 s | 371.6 MiB |
| Opt-in columnar | 34.14 s | 211.9 MiB |

Each median covers three measured runs after one warmup on a four-vCPU AMD EPYC
9V74 runner with Ubuntu 24.04 and PostgreSQL 16.16 on loopback. Every output matched all
10 million rows, including values, field types, nullability, and column order.
Set `source.config.columnar: true` for eligible full reads.
[Reproduction and full results](https://github.com/faucet-hq/faucet-stream/tree/main/benchmarks/postgres-parquet)

## Comparison with Meltano

The December 17, 2026 run compared faucet-stream and Meltano 4.4.1
on four-vCPU GitHub runners on Ubuntu 24.04. Both tools used the same runner within each
scenario. Each scenario moved one million rows from the seed-42
dataset. Throughput uses the median wall time after a warmup. There were
2 timed runs per tool for CSV → JSONL, 2 for Postgres →
JSONL, and 5 for Postgres → Postgres.
PostgreSQL → PostgreSQL uses faucet COPY and Meltano's default INSERT
loader with 5,000-row batches on both.
[Full methodology and results](https://github.com/faucet-hq/faucet-stream/blob/main/BENCHMARKS.md)

<style>
.viz-root {
  --surface-1: #fcfcfb;
  --text-primary: #0b0b0b;
  --text-secondary: #52514e;
  --muted: #898781;
  --track: #eceae4;
  --series-faucet: #2a78d6;   /* categorical slot 1 — blue (the hero) */
  --series-meltano: #eb6834;  /* categorical slot 8 — orange */
  --gap-bar: #256abf;         /* derived-ratio bars: one muted blue */
  --hairline: rgba(11,11,11,0.10);
}
:root[data-theme="dark"] .viz-root {
  --surface-1: #1a1a19;
  --text-primary: #ffffff;
  --text-secondary: #c3c2b7;
  --muted: #898781;
  --track: #2c2c2a;
  --series-faucet: #3987e5;
  --series-meltano: #d95926;
  --gap-bar: #5598e7;
  --hairline: rgba(255,255,255,0.10);
}
.viz-root { margin: 1.25rem 0 1.75rem; }
.viz-hero { display: flex; flex-wrap: wrap; gap: 0.75rem; margin: 0.5rem 0 1.5rem; }
.viz-tile {
  flex: 1 1 150px; background: var(--surface-1); border: 1px solid var(--hairline);
  border-radius: 10px; padding: 0.85rem 1rem;
}
.viz-tile .num {
  font: 700 1.9rem/1.05 system-ui, -apple-system, "Segoe UI", sans-serif;
  color: var(--series-faucet); letter-spacing: -0.01em;
}
.viz-tile .cap { color: var(--text-secondary); font-size: 0.8rem; margin-top: 0.25rem; }
.viz-title {
  font: 600 0.95rem/1.3 system-ui, sans-serif; color: var(--text-primary);
  margin: 1.1rem 0 0.15rem;
}
.viz-sub { color: var(--muted); font-size: 0.78rem; margin: 0 0 0.7rem; }
.viz-legend { display: flex; gap: 1.1rem; margin: 0.2rem 0 0.9rem; font-size: 0.82rem; color: var(--text-secondary); }
.viz-legend span { display: inline-flex; align-items: center; gap: 0.4rem; }
.viz-legend i { width: 12px; height: 12px; border-radius: 3px; display: inline-block; }
.viz-group { margin: 0.55rem 0 0.9rem; }
.viz-group > .g-label { font-size: 0.8rem; color: var(--text-secondary); margin-bottom: 0.35rem; }
.bar-row { display: flex; align-items: center; gap: 0.6rem; margin: 3px 0; }
.bar-name { flex: 0 0 118px; text-align: right; font-size: 0.78rem; color: var(--text-secondary); }
.bar-track { flex: 1 1 auto; background: var(--track); border-radius: 4px; height: 20px; overflow: hidden; }
.bar-fill { height: 100%; border-radius: 4px; min-width: 3px; }
.bar-fill.faucet { background: var(--series-faucet); }
.bar-fill.meltano { background: var(--series-meltano); }
.bar-fill.gap { background: var(--gap-bar); }
.bar-val {
  flex: 0 0 96px; font-size: 0.8rem; color: var(--text-primary);
  font-variant-numeric: tabular-nums;
}
.viz-root details { margin-top: 0.6rem; font-size: 0.85rem; }
.viz-root details summary { cursor: pointer; color: var(--text-secondary); }
@media (max-width: 520px) {
  .bar-name { flex-basis: 84px; }
  .bar-val { flex-basis: 78px; font-size: 0.74rem; }
}
</style>

<div class="viz-root">

<div class="viz-hero">
  <div class="viz-tile"><div class="num">57.2×</div><div class="cap">CSV → JSONL throughput ratio</div></div>
  <div class="viz-tile"><div class="num">34.9×</div><div class="cap">Postgres → Postgres (COPY vs INSERT)</div></div>
  <div class="viz-tile"><div class="num">12.0×</div><div class="cap">Meltano peak RSS compared with faucet (291.2 vs 24.2 MiB)</div></div>
  <div class="viz-tile"><div class="num">1:1</div><div class="cap">exact row-count parity, every scenario</div></div>
</div>

<div class="viz-legend">
  <span><i style="background:var(--series-faucet)"></i> faucet-stream</span>
  <span><i style="background:var(--series-meltano)"></i> Meltano (Singer)</span>
</div>

<div class="viz-title">Throughput — rows/second (higher is better)</div>
<div class="viz-sub">One million rows per scenario, using the same scale across all bars.</div>

<div class="viz-group">
  <div class="g-label">A — CSV → JSONL · parsing and serialization</div>
  <div class="bar-row"><div class="bar-name">faucet</div><div class="bar-track"><div class="bar-fill faucet" style="width:100.00%"></div></div><div class="bar-val">413,787</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:1.75%"></div></div><div class="bar-val">7,230</div></div>
</div>

<div class="viz-group">
  <div class="g-label">B — Postgres → JSONL · typed row decode</div>
  <div class="bar-row"><div class="bar-name">faucet</div><div class="bar-track"><div class="bar-fill faucet" style="width:54.55%"></div></div><div class="bar-val">225,723</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:0.73%"></div></div><div class="bar-val">3,029</div></div>
</div>

<div class="viz-group">
  <div class="g-label">C — Postgres → Postgres · destination writes</div>
  <div class="bar-row"><div class="bar-name">faucet (COPY)</div><div class="bar-track"><div class="bar-fill faucet" style="width:31.17%"></div></div><div class="bar-val">128,957</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:0.89%"></div></div><div class="bar-val">3,699</div></div>
</div>

<div class="viz-title">Peak memory — MiB (lower is better)</div>
<div class="viz-sub">Peak RSS reported by GNU time, sampled in a separate run.</div>

<div class="viz-group">
  <div class="g-label">A — CSV → JSONL</div>
  <div class="bar-row"><div class="bar-name">faucet</div><div class="bar-track"><div class="bar-fill faucet" style="width:8.31%"></div></div><div class="bar-val">24.2</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:100.00%"></div></div><div class="bar-val">291.2</div></div>
</div>

<div class="viz-group">
  <div class="g-label">B — Postgres → JSONL</div>
  <div class="bar-row"><div class="bar-name">faucet</div><div class="bar-track"><div class="bar-fill faucet" style="width:8.03%"></div></div><div class="bar-val">23.4</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:99.51%"></div></div><div class="bar-val">289.7</div></div>
</div>

<div class="viz-group">
  <div class="g-label">C — Postgres → Postgres</div>
  <div class="bar-row"><div class="bar-name">faucet</div><div class="bar-track"><div class="bar-fill faucet" style="width:19.31%"></div></div><div class="bar-val">56.2</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:98.81%"></div></div><div class="bar-val">287.7</div></div>
</div>

<div class="viz-title">Throughput ratios by workload</div>
<div class="viz-sub">Faucet throughput divided by Meltano throughput.</div>

<div class="viz-group">
  <div class="bar-row"><div class="bar-name">A · parse-bound</div><div class="bar-track"><div class="bar-fill gap" style="width:76.80%"></div></div><div class="bar-val">57.2×</div></div>
  <div class="bar-row"><div class="bar-name">B · row decode</div><div class="bar-track"><div class="bar-fill gap" style="width:100.00%"></div></div><div class="bar-val">74.5×</div></div>
  <div class="bar-row"><div class="bar-name">C · sink-bound</div><div class="bar-track"><div class="bar-fill gap" style="width:46.78%"></div></div><div class="bar-val">34.9×</div></div>
</div>

<details>
<summary>Show the raw numbers as a table</summary>

| Scenario | Main work | faucet (rows/s) | Meltano (rows/s) | Gap | faucet RSS (MiB) | Meltano RSS (MiB) |
|---|---|--:|--:|--:|--:|--:|
| A — CSV → JSONL | parsing and serialization | 413,787 | 7,230 | 57.2× | 24.2 | 291.2 |
| B — Postgres → JSONL | typed row decoding | 225,723 | 3,029 | 74.5× | 23.4 | 289.7 |
| C — Postgres → Postgres | destination writes | 128,957 (COPY) | 3,699 (INSERT) | 34.9× | 56.2 | 287.7 |

Both tools wrote exactly one million rows per scenario.
[CSV and PostgreSQL-to-JSONL run](https://github.com/faucet-hq/faucet-stream/actions/runs/50039297786), [PostgreSQL-to-PostgreSQL run](https://github.com/faucet-hq/faucet-stream/actions/runs/50024643299/job/154206600537)

</details>

</div>

## CSV throughput across faucet versions

The same one-million-row CSV ran at **1,024,314 rows/s** on the current CLI
and **877,439 rows/s** on v1.14.0, an increase of **16.7%**. Both release
builds ran on the same Apple M4 Pro and wrote byte-identical JSONL. At
100,000 rows, the current CLI had **10.4% higher throughput** and used
**2.2% more peak RSS** (18.11 MiB, up from 17.72 MiB).
[Version comparison and build settings](https://github.com/faucet-hq/faucet-stream/blob/main/BENCHMARKS.md#csv-to-jsonl-across-faucet-versions)

## PostgreSQL throughput across faucet versions

Both builds used the same four-vCPU Intel runner, PostgreSQL instance, and
one-million-row fixture. From v1.14.0 to the current CLI, PostgreSQL to JSONL
throughput rose **91.8%** and peak RSS fell **1.1%**. PostgreSQL to PostgreSQL
COPY throughput rose **56.5%** and peak RSS fell **5.1%**. Both pipelines
verified the full output.
[Version comparison and build settings](https://github.com/faucet-hq/faucet-stream/blob/main/BENCHMARKS.md#postgresql-pipelines-across-faucet-versions)

## How to reproduce

The harness never fabricates a number — a tool that won't install/run is recorded
as such, not faked. Run the Meltano comparison on your own hardware:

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
