---
title: "Backfill (bounded historical replay)"
description: "faucet backfill replays a bounded historical window of a pipeline — \"reload June for this table\" — as one command instead of a hand-written throwaway script. The range is…"
---

`faucet backfill` replays a **bounded historical window** of a pipeline — "reload
June for this table" — as one command instead of a hand-written throwaway
script. The range is chunked into independent window **units**, each unit
re-runs the pipeline scoped to its window, progress is recorded durably so an
interrupted backfill **resumes**, and the forward sync's bookmark is never
touched.

```bash
# Replay June 2026, one day at a time, at most 4 windows in flight
faucet backfill pipeline.yaml --from 2026-06-01 --to 2026-07-01 --window 1d --concurrency 4

# Preview the plan without running anything (the range above plans 30 units)
faucet backfill pipeline.yaml --from 2026-06-01 --to 2026-07-01 --window 1d --dry-run

# Continue an interrupted backfill: done units are skipped, failed + pending re-run
faucet backfill pipeline.yaml --from 2026-06-01 --to 2026-07-01 --window 1d --resume
```

## Scoping the source to the window

Each unit substitutes `${backfill.*}` tokens in the source, sink **and
transform** configs before running (so a `set` transform can stamp the window
on every row), and sets the run's `${now.*}` clock to the unit's window start.
Your source must reference at least one scoping token — otherwise every window
would replay identical data, and the plan is rejected with a typed error
(`faucet validate` enforces the same whenever a `backfill:` block is present).

A `${now.*}` token scopes a unit only if it changes at least once per window:
`${now.date}` changes daily, `${now.hour}` hourly, a `strftime` token by its
finest specifier (`%S` seconds, `%H` hours, `%d` days, `%m` months, `%Y` years).
A source or destination scoped only by a token coarser than `--window` (hourly
windows into `out/${now.date}.jsonl`) is refused, naming the token's
granularity and the window, as an unscoped one is. `${backfill.*}` tokens are
always per unit.

| Token | Renders as |
|-------|-----------|
| `${backfill.start}` / `${backfill.end}` | Window bounds, RFC3339 (half-open: `start` inclusive, `end` exclusive) |
| `${backfill.start_date}` / `${backfill.end_date}` | `YYYY-MM-DD` in the backfill timezone |
| `${backfill.start_unix}` / `${backfill.end_unix}` | Epoch seconds |
| `${backfill.unit}` | The unit id (`20260601T000000Z`) — handy for per-window output paths |

```yaml
version: 1
name: orders
pipeline:
  source:
    type: sqlite
    config:
      database_url: sqlite:./app.db
      query: >-
        SELECT id, day, amount FROM events
        WHERE day >= '${backfill.start_date}' AND day < '${backfill.end_date}'
  sink:
    type: sqlite
    config:
      database_url: sqlite:./mirror.db
      table_name: events_out
      column_mapping: auto_map
      write_mode: upsert      # replays converge instead of duplicating
      key: [id]
  state:
    type: file
    config: { path: ./.faucet-state }

backfill:          # defaults for `faucet backfill` (flags override)
  window: 1d
  concurrency: 4
  timezone: UTC
```

Because the `${now.*}` clock is set per unit, **dated object-store prefixes are
the partition pattern**: a source reading `prefix: raw/dt=${now.date}/` backfills
one partition per one-day window with no extra configuration. (`faucet run`
rejects a config whose source still holds a `${backfill.*}` token, pointing you
back at `faucet backfill`.)

Units that run at once must not share a file or object destination: a file,
`s3`, `gcs`, `azure-blob` or `sftp` sink whose path has no `${backfill.*}` or
`${now.*}` token is refused with `--concurrency` above 1 (and by
`POST /v1/backfill` for a range of several units), because concurrent writers
of one file overwrite each other. Put a per-window token in the path, as the
example above does, or pass `--concurrency 1`.

Each unit is its own run, so a sink that replaces its whole destination on
every run — `write_mode: overwrite`, or a file sink that rewrites one fixed
file (`jsonl`/`csv` without `append: true`, a `file` sink with the default
`if_exists: replace`) — would leave only the last window. A backfill of
several units into such a destination is refused (CLI and
`POST /v1/backfill`): write with `append` or `upsert`, put a per-window token
in the destination, `--into` a sink that appends, or cover the range with one
window.

## Windows, timezones, DST

`--window` takes `45s`, `30m`, `6h`, `1d`, or `1w`; omitted (and no
`backfill.window` default) the whole range runs as a single unit. Windows are
contiguous half-open slices of `[from, to)` — the last one truncates at `--to`.
Date boundaries like `--from 2026-06-01` are midnight in `--timezone` (IANA
name; default UTC). Units never gap or overlap. A plan above 1,000 units warns;
above 10,000 it is rejected (use a larger window).

**`1d`/`1w` are calendar steps; `24h`/`168h` are elapsed time.** The two are
identical except across a DST transition, where they deliberately differ:

| window | across US spring-forward (2026-03-08) |
|---|---|
| `1d` | every unit starts at **local midnight**; 03-08 is 23 elapsed hours |
| `24h` | units drift — 03-09 onward start at **01:00** local |

Use `1d` for date-partitioned backfills, so `${backfill.start_date}` always
names exactly the local day its window covers. Use `24h` when you want a fixed
amount of elapsed time regardless of the calendar. A fall-back (repeated) hour
resolves to the earliest instant, matching how `--from`/`--to` dates resolve.

Zone rules come from the tzdata compiled into the binary (`faucet --version`
names it). A newer release can plan a different window for a unit in a zone
whose rules changed: in `Africa/Casablanca`, which kept UTC from 2026-09-20,
the 1-day unit `20260919T230000Z` ended at `2026-09-20T23:00Z` under tzdata
2025b and ends at `2026-09-21T00:00Z` now. The progress marker therefore
records each finished unit's window and a unit counts as done only when a finished
window contains all of it. A marker records finished units one by one (one
`done_range` entry each) until more than 512 have finished; past that it is
written in a compact form, merged intervals (`done_spans: [{start, end}]`, UTC —
contiguous units join into one, so a 10,000-unit backfill keeps a marker of a
few hundred bytes and each unit's write stays cheap), with a `~v2` sentinel entry
and a fingerprint of the planned unit boundaries. A marker in the compact form is
refused by an older release (it does not know the layout), so do not resume a
large backfill with an older binary; a small one stays readable by older releases.
A resume whose plan differs from the fingerprint (another window, range or
time-zone data) warns and still counts a finished interval only where it contains
a whole window, so nothing unread is skipped. A marker written by an older
release (`{"status": "done"}`, no end) still counts in UTC, in fixed-offset
zones and for units outside every period where tzdata 2025b gave the zone
another offset when its backfill identity has been verified. Other units run
again with a warning naming the zone. `POST /v1/backfill` labels each unit run
`backfill_unit_end` and resubmits a unit whose earlier run covered another
window under a key that names its end.

:::note
Changing between `1d` and `24h` changes the unit boundaries, so it also changes
the progress-marker hash — an in-flight backfill will not resume across that
switch.
:::

## Progress, resume, restart

A durable marker at `{name}::__backfill__::{range-hash}` in the pipeline's
`state:` store records each unit's terminal outcome as soon as that unit finishes, so a crash
mid-backfill never loses a completed unit. Re-running the same range:

- without a flag → an error telling you the marker exists (`N done, M failed`) —
  pass `--resume` or `--restart`;
- `--resume` → skip completed units and run failed and pending units. This requires matching saved progress;
- `--restart` → reset progress for the selected configuration and replay the range.

Progress and unit bookmarks are scoped to the row, range, working directory,
resolved source and sink settings, selected sink after `--into`, and the
`--bookmark-field` when an upper bookmark is set. Start a fresh backfill when
one of these changes. Changing credentials embedded in resolved connector
settings also changes the identity, even when the endpoint stays the same.
Keep the working directory and resolved settings stable to resume an
interrupted run. Bookmark-mode resumes reuse the original run clock for
`${now.*}` substitutions.

Older CLI markers lack evidence of their destination and bookmark field.
Use `--restart` to replay a range whose progress was recorded by an older
release. The old marker and unit bookmarks are retained. During rollout,
finish the old CLI invocation before starting a new backfill over the same
destination.

Interruption is safe: Ctrl-C / SIGTERM cancels cooperatively (in-flight units
flush at their next page boundary), interrupted units are *not* marked done, and
the exit code equals the failed-unit count. Without a `state:` block the marker
is in-memory only (a warning tells you `--resume` won't survive a restart).

### What a unit leaves alone

Each unit runs on its own copy of the row, scoped to its window:

- its bookmark lives under the unit's own key, so the live row's bookmark — and
  a renamed row's `legacy_state_ids` bookmark, which the live row adopts on its
  next run — is never read or moved;
- the row's `sla:` and `profiling:` blocks do not run per unit (their baselines
  describe the forward sync, and one window is not a run of it);
- `depends_on` does not apply: `--row X` replays X alone even when X normally
  waits for another row;
- `complete_for` cleanup is skipped with a warning (one window is not the
  complete set).

A bookmark that an earlier release already moved into a unit key is not moved
back: restore it with `faucet state` if a renamed row lost its bookmark that way.

## Idempotency: pair with upsert

Backfill forces **at-least-once** delivery per unit. Replaying an overlapping
window into an append-only sink duplicates rows — the command warns loudly.
The recommended shape is `write_mode: upsert` with a `key` (see
[upsert / mirror tables](/faucet-stream/cookbook/upsert/)), which makes any replay converge. To be
extra careful, redirect the backfill at a staging sink first:

```bash
faucet backfill pipeline.yaml --from 2026-06-01 --to 2026-07-01 --into staging
```

`--into <name>` swaps the destination for the named template under
`pipeline.sinks`.

A row's [scoped cleanup](/faucet-stream/cookbook/upsert/) (`complete_for: {on_missing: delete}`) is
skipped for backfill units, with a warning: a unit fetches one window, so a
sweep would delete every in-scope row outside it.

## Bookmark-range mode

For sources whose replication key is not time-shaped, replay between two
explicit bookmark values instead:

```bash
faucet backfill pipeline.yaml --from-bookmark '"2026-06-01T00:00:00Z"' \
  --to-bookmark '"2026-07-01T00:00:00Z"' --bookmark-field updated_at
```

`--from-bookmark` seeds the backfill's *scoped* state key (the source's own
incremental logic reads forward from it; requires a `state:` block);
`--to-bookmark` drops records whose `--bookmark-field` orders after the bound
before they reach transforms or the sink. Values parse as JSON first (numbers,
quoted strings), falling back to a bare string. Bookmark mode always runs as a
single unit. The live `{name}::{row}` bookmark is untouched either way — every
unit runs under `{name}::backfill::{range_hash}::{unit}`, where the range hash
covers the row and the range. Two backfills of different ranges (or rows) never
share a unit bookmark, and a fresh backfill always starts at `--from-bookmark`
even if an earlier one of the same range left a bookmark behind; only
`--resume` continues from it.

## Backfill over HTTP (`faucet serve`)

`POST /v1/backfill` plans the same window units server-side and submits **one
tracked run per unit** — each with the full run lifecycle (history record, SSE
logs, cancel, `timeout_secs`, cluster pull-balancing):

```bash
curl -s -X POST http://127.0.0.1:8080/v1/backfill \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d "$(jq -n --rawfile cfg pipeline.yaml \
        '{config: $cfg, from: "2026-06-01", to: "2026-07-01", window: "1d"}')"
```

Unit runs are named `{name}-backfill-{range_hash}-{unit}` and labelled
`backfill=<range-hash>` + `backfill_unit=<unit>` (the response's `backfill`
field is the hash). Follow one backfill's units with
`GET /v1/runs?label=backfill:<range-hash>`, which lists only that backfill's
runs; add `&label=backfill_unit:<unit>` for one unit. The pipeline `name` is
rewritten per unit so state keys stay namespaced, delivery is forced to
at-least-once, and the config's `sla:` and `profiling:` blocks (top level and
per row) are dropped from each unit, as on the CLI. A row with `complete_for`
cleanup is refused with `422`: each unit reads one window, so the cleanup would
delete every in-scope row outside it. Deterministic idempotency keys (`backfill:{hash}:{unit}`) make
re-POSTing the same body replay-safe: already-submitted units replay,
unsubmitted ones proceed. With a `state:` block the range is recorded, and a
later POST of it is refused with `409` unless it sets `"resume": true`
(continue it — the HTTP form of `--resume`) or `"restart": true` (delete each
unit's scoped state and run every unit again — `--restart`), so a re-backfill
can never silently start past its old bookmark. A full queue marks the
remainder `not_submitted`; re-POST with `"resume": true`. A config carrying `shard: { count }`
makes each unit a sharded run tracked via shard progress, so a single wide
window scales horizontally under `serve --cluster`. Bookmark-range backfills
are CLI-only. Requires the `RunWrite` permission (operator); audited as
`backfill.submit`. Full shapes: [HTTP API](/faucet-stream/reference/http-api/).

## Metrics

| Metric | Meaning |
|--------|---------|
| `faucet_backfill_units_total{pipeline,outcome}` | Units finished, `outcome` ∈ `ok` \| `err` \| `skipped` (resume) |
| `faucet_backfill_progress_ratio{pipeline}` | Done fraction of the planned units (0.0–1.0) |

## Reference

- Config block: [`backfill:`](/faucet-stream/reference/config/#backfill) ·
  `faucet schema backfill`
- Command flags: [CLI reference](/faucet-stream/reference/cli/#backfill)
- Example: `cli/examples/backfill_sqlite_to_jsonl.yaml`
