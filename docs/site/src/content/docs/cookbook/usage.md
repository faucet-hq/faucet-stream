---
title: "Cost & usage accounting"
description: "Every invocation faucet runs is metered: records read and written, the estimated serialized bytes on each side, the round trips each connector made to its backend, and the cost…"
---

Every invocation faucet runs is metered: records read and written, the
estimated serialized bytes on each side, the round trips each connector made
to its backend, and the cost signals a connector learned along the way
(BigQuery's bytes billed, an S3 request count). The record is priced against
a table of rates you control and reported per run, aggregated over time, and
compared to what a per-row-priced hosted ELT service would have charged for
the same rows.

Nothing here is a bill. Every figure faucet prints is an **estimate** whose
inputs are shown next to it, and a connector that reports no cost signal is
listed as *compute not reported* — never as zero.

## What is metered

| Figure | Where it comes from |
|---|---|
| `records_read` / `records_written` | The pipeline's own decorators around every source and sink (post-transform, what the sink accepted). |
| `bytes_read` / `bytes_written` | An estimate of the serialized JSON size of the same records — the same estimate for every connector, so pipelines compare; **not** wire bytes. |
| `source_roundtrips` / `sink_roundtrips` | Calls a connector made to its backend, by op (`page`, `get`, `list`, `put`, `insert`, …) — the same counts as the `faucet_*_roundtrips_total` metrics. |
| `throttled` / `throttle_wait_secs` / `source_retries` | Rate-limit responses the source received, the seconds it actually slept on them, and its retries by class — reported by `rest`, `graphql` and `xml` ([source-side throttling](/faucet-stream/cookbook/resilience/#source-side-throttling)). Omitted when zero. |
| `dlq_records_written` / `dlq_bytes_written` | Envelopes written to the [dead-letter queue](/faucet-stream/cookbook/dlq/#the-dlq-is-a-governed-destination) and their estimated bytes. Omitted when zero. |
| `signals` | Backend-reported figures: BigQuery `bytes_processed` / `bytes_billed` / `bytes_streamed` / `bytes_loaded`; S3 and GCS request counts. Each names the connector it came from. |

Accounting is always on; there is nothing to enable. Recording into a store
(so `faucet usage` and `GET /v1/usage` can aggregate across runs) needs a
[`catalog:`](/faucet-stream/cookbook/catalog/) block — the usage rows ride the same store as the
Data Movement Catalog — or a `faucet serve` instance, which records every run
into its `--history` backend.

## Reading it

`faucet run` prints one line per invocation:

```text
csv_to_jsonl: 1 invocation, 1 ok, 0 failed, wrote 5 records
  default                        usage: 5 in / 5 out, 312 B read / 312 B written, est. USD 0.0000; hosted per-row equivalent USD 0.00
```

A run that was rate limited appends what it cost in time:

```text
  default                        usage: 90,000 in / 90,000 out, 41.2 MiB read / 41.2 MiB written, est. USD 0.0000; hosted per-row equivalent USD 1.35; throttled 312× · waited 41 min
```

`faucet run --output json` carries the full record under each row's `usage`,
and a `faucet serve` run record does the same under each invocation.

`faucet usage` aggregates what the catalog store holds. It is part of the
`catalog` build feature. The prebuilt binaries include it; the default
`cargo install faucet-cli` leaves it out — install with
`cargo install faucet-cli --features catalog` (or `full`) to get it:

```bash
faucet usage --config pipeline.yaml                  # by pipeline, all time
faucet usage --config pipeline.yaml --by day --since 2026-09-01
faucet usage --config pipeline.yaml --by dataset --pipeline orders --json
```

```text
usage by pipeline (since 2026-09-01T00:00:00Z; 42 invocation(s); estimates in USD)
  pipeline    runs      rows out     bytes out    duration    requests     est. cost    hosted eq.
  orders        42     1,204,000     512.3 MiB      118.4s         168        3.1200         18.06
  total         42     1,204,000     512.3 MiB      118.4s         168        3.1200         18.06
```

Rows whose runs were throttled carry a `(throttled N× · waited …)` note, and
the JSON report's rows have `throttled` / `throttle_wait_secs`.

`--by` groups by `pipeline` (default), `row`, `dataset` (the sink dataset's
catalog id), `sink` (connector kind), `day` or `tenant` (the
[tenant](/faucet-stream/cookbook/embedded-integrations/) a server run was started for; `--tenant`
keeps one). The same report is
`GET /v1/usage` on a server (`by`, `since`, `until`, `pipeline`, `tenant`, `limit`,
`include_records`; `UsageRead`, viewer and up) and the **Usage** page of the
web console.

At most `--limit` (default 5000) of the newest invocations are read. When the
window holds more, the report says so (a WARNING line; `truncated: true` in
JSON) — raise `--limit` or narrow the window. Runs priced in different
currencies (a server running configs with different `usage.pricing.currency`)
are never summed together: each row key ends in its currency (`orders [EUR]`),
`currency` is `mixed`, and the report prints one total per currency
(`currency_totals` in JSON).

## Pricing

Estimates use the `usage:` block's pricing table. Every rate has a shipped
default (public list prices, USD, at the time of writing); set the ones that
apply to your deployment:

```yaml
usage:
  pricing_file: ./pricing.yaml         # optional, merged under the inline table (relative to the config file)
  pricing:
    currency: EUR
    egress_per_gb: 0.09                # bytes read, when source and sink are not both local files
    object_storage:
      read_per_1k_requests: 0.0004     # get + head
      write_per_1k_requests: 0.005     # put + copy + list (deletes are free)
    warehouse:
      bigquery_per_tib_scanned: 6.25   # bytes billed / processed
      bigquery_streaming_per_gib: 0.05 # bytes streamed
      snowflake_per_credit: 3.0
    hosted_elt_per_million_rows: 15    # the comparison rate
```

`egress_per_gb` defaults to `0` — faucet cannot know which cloud boundary a
pipeline crosses. Set it and the estimate charges every byte read when the
source and sink are not both local files. The `hosted_elt_per_million_rows`
rate is what the `hosted_equivalent` column multiplies rows written by; change
it to the service you compare against. `faucet schema usage` prints the block's
schema. A config submitted to `faucet serve` may set `pricing:` inline but not
`pricing_file` (a submitted config has no filesystem).

## Metrics

| Metric | Meaning |
|---|---|
| `faucet_source_bytes_total{pipeline,row,connector}` / `faucet_sink_bytes_total{…}` | Estimated bytes read / written, per page, live. |
| `faucet_cost_signals_total{pipeline,row,connector,kind,unit}` | Connector-reported cost signals as they arrive. |
| `faucet_source_throttled_total{pipeline,row,connector}` / `faucet_source_throttle_wait_seconds{…}` / `faucet_source_retries_total{…,class}` | Source-side rate limiting, live ([details](/faucet-stream/cookbook/resilience/#source-side-throttling)). |
| `faucet_usage_estimated_cost_total{pipeline,row,currency}` | Estimated cost of finished invocations, in thousandths of a currency unit (amounts below a thousandth carry over to the next run of the same series). |
| `faucet_usage_hosted_equivalent_total{pipeline,row,currency}` | The hosted per-row equivalent, same unit. |
| `faucet_usage_bytes_total{pipeline,row,direction}` | Estimated bytes of finished invocations (`read` / `written`). |

## Run budgets

A `budget:` block puts hard ceilings on what one **run** may move, so a run
can never exceed what was agreed — the enforcement half of a
[change approval](/faucet-stream/cookbook/approvals/), and useful on its own:

```yaml
budget:
  max_records: 1000000       # the page that would cross it is refused whole
  max_bytes: 5368709120      # estimated bytes written, same rule
  max_duration_secs: 1800    # cancels cooperatively at the next page boundary
  allowed_sinks: [warehouse, postgres]   # sink template names or connector kinds
```

- **One budget per run.** Every record (and estimated byte) accepted by any
  destination of the run counts against one ceiling: every matrix row,
  fan-out child, shard (on any replica) and topology sink node, plus the DLQ.
  A topology tee to two sinks counts its rows twice (they are written twice).
  `max_duration_secs` is measured from the run's start, so rows queued behind
  `execution.max_concurrent` spend the same clock. "A run" is one `faucet run`
  / `faucet template run` command, one `faucet serve` run (all its shards),
  one schedule tick, one `faucet mirror` cycle, one DLQ replay.
- **Records and bytes** are checked *before* a page is written. A page that
  would cross the ceiling is refused whole: nothing of it lands and the
  bookmark never advances past it, so a resumed run picks the page up again.
  Refusing rather than truncating is what keeps the bookmark honest.
- **Duration** cancels the run's cooperative token when the deadline passes:
  the pipeline stops at its next page boundary and flushes (an overwrite
  aborts cleanly), and the run fails with `budget_exceeded`.
- **Which rows fail.** Once the run's budget is spent, every row still running
  stops at its next page boundary and every row that starts later stops at
  once; those rows fail with `budget_exceeded` (the error reports the run's
  total). A row that finished before the budget was spent stays a success,
  and a `write_mode: overwrite` group whose rows all finished still commits.
- **Sharded runs** (`faucet serve --cluster` with `shard:`) draw their
  allowance from one ledger row per run in the run history, so shards on
  different replicas never overspend; the deadline is the run's start on
  each replica (bounded by clock skew). A shard holds a little unspent
  allowance until it ends, so a run may stop slightly before a ceiling, never
  past it; a shard reclaimed after a crash re-writes pages since its last
  bookmark, and those count again. A non-sharded run that is requeued after a
  crash starts its budget over. While any cluster member runs an older
  release, a budgeted sharded run is refused (`503`).
- **`allowed_sinks`** is checked before anything runs: a row writing to a sink
  the list does not name refuses the whole run.
- **The DLQ counts too.** Envelopes written to the
  [dead-letter queue](/faucet-stream/cookbook/dlq/#the-dlq-is-a-governed-destination) count against
  the same run budget as the main sinks, so a run that fails every row into
  the DLQ is stopped like one that writes them.
- **Follow-up work stays inside it.** A [DLQ replay](/faucet-stream/cookbook/dlq/#replaying) runs
  under the config's budget (and a tenant's per-run limits under
  `faucet serve`); a [`verify` repair](/faucet-stream/cookbook/verify/) started by a run's post-run
  verify counts against that run's budget and deadline — a run that spent a
  ceiling leaves the repair nothing, so its first write is refused — and stops on its
  cancellation.

`faucet run --max-records N --max-bytes B --max-duration-secs S --allowed-sink
X` merges with the config's block — the stricter of each ceiling and the
intersection of the sink lists (a sink template on one side matches its
connector kind on the other). Two lists with nothing in common allow **no**
sink, so the run is refused rather than left unrestricted. A budget applies to every runtime (`run`,
`schedule`, `serve`); a backfill is bounded by its window instead. The
verdict is `FaucetError::BudgetExceeded` (error kind `budget_exceeded`,
`InvocationErrorKind::BudgetExceeded` on the outcome). `faucet schema budget`
prints the block's schema.

**Upgrading:** before faucet-cli 1.18 every row, fan-out child, shard and
topology sink had its own ceilings and its own clock. A config that used a
budget as a per-row cap — three streams of 1 M rows under
`max_records: 2000000`, or ten five-minute rows run one at a time under
`max_duration_secs: 1800` — now stops: raise the ceiling to the whole run's
total. `faucet validate` and `faucet run` warn once when a budgeted config
has more than one row, a fan-out or a topology.

Run the shipped example from `cli/examples` so its relative data, output and
catalog paths resolve:

```bash
cd cli/examples
mkdir -p out
faucet run csv_to_jsonl_with_usage_budget.yaml
faucet usage --config csv_to_jsonl_with_usage_budget.yaml --by day
```

**Columnar reads change the byte basis (#1191).** A source with
`columnar: true` (PostgreSQL, MySQL, SQL Server, DuckDB, Redshift, ClickHouse, Databricks, Cloud Spanner, Oracle) that reads scalar Arrow batches meters its
bytes as Arrow memory size, while the same source on rows meters a JSON
estimate. A read that starts as batches and demotes to rows mid-statement
(`faucet_source_scalar_fallback_total`) therefore reports a sum of both bases.
Estimates from such a run are not comparable with an all-rows or all-batches
run.
