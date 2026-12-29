---
title: "Content verification (faucet verify)"
description: "A pipeline can report green while its destination quietly diverges from the source: a missed change event, a hand edit downstream, a retried page that landed twice, a partial…"
---

A pipeline can report green while its destination quietly diverges from the
source: a missed change event, a hand edit downstream, a retried page that
landed twice, a partial load that left a table half-old. Row counts
([`reconcile:`](/faucet-stream/reference/config/#reconcile)) cannot see a row that exists
on both sides with different values, or a missing key balanced by an extra
one. `faucet verify` proves a destination matches its source **by content**,
reports exactly which keys differ, and — opt-in — repairs only those keys
through the pipeline's own write path.

```bash
faucet verify pipeline.yaml                      # exit code = number of differing keys
faucet verify pipeline.yaml --json               # the full report, machine-readable
faucet verify pipeline.yaml --repair             # re-sync missing / changed keys
faucet verify pipeline.yaml --repair --allow-delete   # also delete destination-only rows
faucet verify pipeline.yaml --row orders         # one root row of a matrix config
```

## What is compared

Verification matches rows on the sink's `key` (`write_mode: upsert`) or
an explicit `verify.key`. Each key component in a row comparison must be a
present, non-null scalar.

Verification applies the row's transforms, destination-scoped masking, and
data contract to source records. The comparison uses the contract survivors.
Value normalization supports float tolerance, timestamps as UTC microseconds,
and numeric strings. Numeric key comparison and zero-tolerance numeric
comparison preserve exact decimal digits. `verify.exclude` defaults to
`["_faucet_*"]`. In a nonempty comparison, each explicitly selected,
non-excluded comparison column must appear in at least one row on either side.

The destination is read back through a faucet **source**: the SQL sinks
(`postgres`, `sqlite`, `mysql` in column mode) describe their own read-back;
any other sink needs `verify.destination: { type: <source>, config: {…} }`.
When supplied, that source's dataset URI appears as the destination in the
report.

## How it stays cheap: digests and bisection

A single integer key on two range-readable SQL sources (`postgres`, `mysql`,
`sqlite`, `mssql`) supports range verification:

1. **Plan** the key space into `verify.ranges` contiguous ranges (the same
   PK-range planner the cluster sharding uses).
2. **Digest** each range — `count(*)`, an order-independent fold of a per-row
   hash, and the key bounds. When both backends report the same digest
   algorithm (Postgres ↔ Postgres, MySQL ↔ MySQL) the digest is computed
   **inside the database** and a matching range ships no rows at all;
   otherwise both sides are streamed and hashed client-side.
3. **Bisect** the ranges that disagree until a range holds at most
   `verify.leaf_rows` rows.
4. **Diff** the leaf rows per key → `missing_in_dest`, `extra_in_dest`,
   `changed` (with the differing columns), `duplicate`.

Verify compares the whole dataset when a source lacks range reads, the key
is composite or non-integer, or the row applies transforms, masking, or a
contract. Explicit `verify.columns` and `verify.destination` also use full
comparison.

`verify.max_rows_scanned` caps rows fetched across both sides. Verify compares
only fully read ranges. An incomplete scan reports `INCOMPLETE`, preserves the
number of observed differing keys, and exits nonzero. `max_differences` limits
the listing and leaves the total in `differences_found`. The range counters
track completed matches and keyed comparisons. Preliminary checks used to
decide where to bisect are omitted from those counters.

```
verify [orders]: DIFFERENT — sqlite:///app.db#orders vs sqlite:///mirror.db#orders (key id, range mode, 21 range(s) compared, 3 differing)
  digests: client-side   rows fetched: 2,048 source / 2,047 destination
  3 differing key(s): 1 missing in destination, 1 extra in destination, 1 changed, 0 duplicated
    {"id":2} → changed: amount
    {"id":3} → missing in destination
    {"id":9} → extra in destination
```

## Repair

After a complete comparison, `--repair` feeds the source rows for differing keys through
the row's own sink with `write_mode: upsert`, so quality and contract checks —
and the DLQ — still apply. Rows that exist only in the destination are left
alone unless `--allow-delete` (a delete is not undoable). `--dry-run` plans
the repair without writing. The sink must support keyed writes (see the
[capability matrix](/faucet-stream/reference/connectors/)). A second `faucet verify`
after a repair reports zero differences. The repair runs the row on its own: its
`depends_on`, `sla:`, `profiling:` and `complete_for` do not apply to it.

## Verifying every run: the `verify:` block

```yaml
verify:
  key: [id]                 # default: the sink's upsert key
  exclude: ["_faucet_*"]    # default
  ranges: 16                # first-pass ranges
  leaf_rows: 1000           # bisect down to this many rows
  max_differences: 1000     # report cap (the count keeps going)
  normalize:
    float_tolerance: 0.0     # floats this close compare equal
    timestamps: true
    numeric_strings: false  # key columns always compare `7` and "7" as equal
  after_run: true           # verify after every successful root run
  fail_on_difference: true  # …and fail the run on a mismatch
  repair: false             # …or re-sync the differences first
  allow_delete: false
  # destination: { type: postgres, config: { connection_url: …, query: "SELECT * FROM t" } }
```

With the block present, `faucet run` / `schedule` / `serve` verify the
destination after every successful root invocation (`after_run`). A mismatch
fails the run — the same posture as `reconcile:` — unless
`fail_on_difference: false`, in which case it is logged, counted, and the run
stays green. `repair: true` heals the drift inside the run before deciding.

A post-run check is refused (at `faucet validate`) where it cannot be
meaningful: on a `write_mode: overwrite` row, whose new data is swapped in
after the run, and on a row whose destination other rows also write — a
partition chunk, or several matrix rows on one table — since its source covers
only part of the destination and every other row's data would count as a
difference (and `allow_delete` would remove it). `faucet verify` refuses such
a shared-destination row too.

Verify also refuses a source it cannot read a second time without harm: one
that consumes what it reads (a queue, or a `webhook` source, which answers
senders once their events are written) or whose read has side effects (a CDC
replication slot or capture position, a Kafka consumer group, a listener).
Verify reads outside the pipeline, so reading such a source would acknowledge
events or move the real pipeline's position, and it has no stable data set to
compare. Verify against the table the stream is copied from instead.
`faucet verify` refuses such a row, and the post-run check skips it with a
warning (a `faucet mirror` config keeps its `verify:` block for the snapshot
phase, whose bulk source can be read again).
The command's flags (`--repair`, `--allow-delete`, `--max-differences`)
override the block for that invocation; without a block, `faucet verify` uses
the defaults above.

## Over HTTP

`POST /v1/verify` with `{config, row?, repair?, allow_delete?, dry_run?}`
returns the same report (`RunWrite`, operator+; audited as `verify`). A
mismatch is a result, not an error: the 200 body carries the differences.

## Metrics

| Metric | Labels | Meaning |
|---|---|---|
| `faucet_verify_runs_total` | `pipeline,row,outcome` | verifications, `equal` / `different` |
| `faucet_verify_ranges_total` | `pipeline,row,outcome` | completed comparisons |
| `faucet_verify_differences_total` | `pipeline,row,kind` | differing keys by kind |
| `faucet_verify_duration_seconds` | `pipeline,row` | wall-clock of one verification |

## Limits

- Range mode needs a **single integer key**; composite or text keys compare the
  whole dataset (bounded by `max_rows_scanned`). The key's type is read from the
  destination's schema, and a key whose ranges cannot be planned falls back to
  the whole-dataset comparison too.
- A source changing during the scan can be reported as differing; re-run, or
  verify against a snapshot query where the backend offers one.
- Server-side digests compare only within one backend family; a Postgres →
  MySQL pair digests client-side (still correct, just streamed).

See also: [`faucet rollback`](/faucet-stream/cookbook/rollback/) to undo a run, and
[`reconcile:`](/faucet-stream/reference/config/#reconcile) for the cheaper count check.
