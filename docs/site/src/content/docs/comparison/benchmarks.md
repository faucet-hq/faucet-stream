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

The October 16, 2026 comparison ran Faucet v1.14.0 and Meltano 4.4.1 on the same Apple M3 Pro.
Each workload used one million seeded rows and five timed runs after one warmup
per tool. PostgreSQL → PostgreSQL used Faucet COPY and Meltano INSERT with
5,000-row batches.
[Full methodology and results](https://github.com/faucet-hq/faucet-stream/blob/main/BENCHMARKS.md#faucet-stream-vs-meltano-singer)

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
  <div class="viz-tile"><div class="num">80.5×</div><div class="cap">CSV → JSONL throughput ratio</div></div>
  <div class="viz-tile"><div class="num">9.6×</div><div class="cap">Postgres → Postgres (COPY vs INSERT)</div></div>
  <div class="viz-tile"><div class="num">40.7×</div><div class="cap">Meltano peak RSS compared with faucet (818.8 vs 20.1 MiB)</div></div>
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
  <div class="bar-row"><div class="bar-name">faucet</div><div class="bar-track"><div class="bar-fill faucet" style="width:100.00%"></div></div><div class="bar-val">700,574</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:1.24%"></div></div><div class="bar-val">8,698</div></div>
</div>

<div class="viz-group">
  <div class="g-label">B — Postgres → JSONL · typed row decode</div>
  <div class="bar-row"><div class="bar-name">faucet</div><div class="bar-track"><div class="bar-fill faucet" style="width:27.28%"></div></div><div class="bar-val">191,124</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:1.13%"></div></div><div class="bar-val">7,931</div></div>
</div>

<div class="viz-group">
  <div class="g-label">C — Postgres → Postgres · destination writes</div>
  <div class="bar-row"><div class="bar-name">faucet (COPY)</div><div class="bar-track"><div class="bar-fill faucet" style="width:16.72%"></div></div><div class="bar-val">117,147</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:1.74%"></div></div><div class="bar-val">12,186</div></div>
</div>

<div class="viz-title">Peak memory — MiB (lower is better)</div>
<div class="viz-sub">Peak RSS reported by macOS time, sampled in a separate run.</div>

<div class="viz-group">
  <div class="g-label">A — CSV → JSONL</div>
  <div class="bar-row"><div class="bar-name">faucet</div><div class="bar-track"><div class="bar-fill faucet" style="width:2.45%"></div></div><div class="bar-val">20.1</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:100.00%"></div></div><div class="bar-val">818.8</div></div>
</div>

<div class="viz-group">
  <div class="g-label">B — Postgres → JSONL</div>
  <div class="bar-row"><div class="bar-name">faucet</div><div class="bar-track"><div class="bar-fill faucet" style="width:2.65%"></div></div><div class="bar-val">21.7</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:75.84%"></div></div><div class="bar-val">621.0</div></div>
</div>

<div class="viz-group">
  <div class="g-label">C — Postgres → Postgres</div>
  <div class="bar-row"><div class="bar-name">faucet</div><div class="bar-track"><div class="bar-fill faucet" style="width:4.13%"></div></div><div class="bar-val">33.8</div></div>
  <div class="bar-row"><div class="bar-name">Meltano</div><div class="bar-track"><div class="bar-fill meltano" style="width:84.31%"></div></div><div class="bar-val">690.3</div></div>
</div>

<div class="viz-title">Throughput ratios by workload</div>
<div class="viz-sub">Faucet throughput divided by Meltano throughput.</div>

<div class="viz-group">
  <div class="bar-row"><div class="bar-name">A · parse-bound</div><div class="bar-track"><div class="bar-fill gap" style="width:100.00%"></div></div><div class="bar-val">80.5×</div></div>
  <div class="bar-row"><div class="bar-name">B · row decode</div><div class="bar-track"><div class="bar-fill gap" style="width:29.92%"></div></div><div class="bar-val">24.1×</div></div>
  <div class="bar-row"><div class="bar-name">C · sink-bound</div><div class="bar-track"><div class="bar-fill gap" style="width:11.94%"></div></div><div class="bar-val">9.6×</div></div>
</div>

<details>
<summary>Show the raw numbers as a table</summary>

| Scenario | Main work | faucet (rows/s) | Meltano (rows/s) | Gap | faucet RSS (MiB) | Meltano RSS (MiB) |
|---|---|--:|--:|--:|--:|--:|
| A — CSV → JSONL | parsing and serialization | 700,574 | 8,698 | 80.5× | 20.1 | 818.8 |
| B — Postgres → JSONL | typed row decoding | 191,124 | 7,931 | 24.1× | 21.7 | 621.0 |
| C — Postgres → Postgres | destination writes | 117,147 (COPY) | 12,186 (INSERT) | 9.6× | 33.8 | 690.3 |

Both tools wrote exactly one million rows per scenario.
[Original October report](https://github.com/faucet-hq/faucet-stream/blob/c5f29d8dea9ba061477c3a7307fdd5afb802b20b/BENCHMARKS.md)

</details>

</div>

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
