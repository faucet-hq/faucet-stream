---
title: "Scheduling pipelines with faucet schedule"
description: "faucet schedule runs a pipeline on a cron schedule in a long-running foreground process. It is designed for server-side deployment: drop it into systemd, Kubernetes, or any…"
---

`faucet schedule` runs a pipeline on a cron schedule in a **long-running
foreground process**. It is designed for server-side deployment: drop it into
systemd, Kubernetes, or any supervisor that can restart it on failure, and the
pipeline fires on time every time.

```bash
faucet schedule pipeline.yaml           # foreground; Ctrl-C or SIGTERM to stop
faucet schedule pipeline.yaml --once    # run exactly once now, then exit (SIGTERM / Ctrl-C drains the run)
```

The config must include a `schedule:` block alongside the usual `pipeline:`.
Configs without one are rejected with a hint to use `faucet run` instead.

## A runnable example

The following config runs a CSV→JSONL pipeline every night at 02:00
America/Los_Angeles. Save it as `nightly.yaml` and start it with
`faucet schedule nightly.yaml`:

```yaml
# nightly.yaml — run at 02:00 Pacific every night
version: 1
name: nightly-rollup

schedule:
  cron: "0 2 * * *"
  timezone: "America/Los_Angeles"
  overlap_policy: skip            # don't pile up if a run runs long
  max_consecutive_failures: 5     # exit non-zero after 5 straight failures (supervisor restarts)
  on_failure: continue
  shutdown_grace_secs: 30

pipeline:
  source:
    type: file
    config:
      path: ./events.csv
  sink:
    type: file
    config:
      path: ./events.jsonl
```

See [`cli/examples/scheduled_nightly.yaml`](https://github.com/faucet-hq/faucet-stream/blob/main/cli/examples/scheduled_nightly.yaml)
for the canonical copy.

## Cron syntax

faucet uses a standard Unix cron expression, validated at config-load time.
A bad expression or an expression that can never fire produces a clear error
before the process starts.

**5-field form** (`MIN HOUR DOM MON DOW`):

| Expression | Meaning |
|------------|---------|
| `0 2 * * *` | Every night at 02:00 |
| `*/15 * * * *` | Every 15 minutes |
| `0 9 * * 1-5` | Weekdays at 09:00 |
| `0 0 1 * *` | First of every month at midnight |
| `0 */6 * * *` | Every 6 hours |

**6-field form** (`SEC MIN HOUR DOM MON DOW`) — add a leading seconds field
for sub-minute intervals:

| Expression | Meaning |
|------------|---------|
| `*/30 * * * * *` | Every 30 seconds |
| `0 */5 * * * *` | Every 5 minutes (explicit seconds=0) |

Field ranges follow standard cron semantics: `*` (every), `*/N` (every N),
`a-b` (range), `a,b,c` (list), `a-b/N` (every N within the range). A step
without a range starts at the value given, or at the field's first value:
`5/5` in the minute field is 5, 10, …, 55; `/5` is 0, 5, …, 55; `0 3/4 * * *`
runs at 03:00, 07:00, …, 23:00; day-of-month `/5` is the 1st, 6th, 11th, …;
month `/2` is January, March, May, …; weekday `/2` is Sunday, Tuesday,
Thursday, Saturday. Month names (`JAN`) are accepted in the month field and
weekday names (`MON`) in the weekday field only. `0` and `7` both mean Sunday.
The aliases `@hourly`, `@daily`, `@weekly`, `@monthly`, `@yearly` and
`@annually` are accepted.

Refused, with a `config error: schedule: invalid cron …` message:

- a name in the wrong field (`mon * * * *`, `0 0 * * jan`);
- a bare `L` in the weekday field, alone or in a list (`0 0 * * L`,
  `0 0 * * 1,L`); write `5L` for the last Friday;
- a weekday range from Sunday to `SUN` (`SUN-SUN`, `0-SUN`), which would run
  every day; write `SUN`, `0` or `7`.

## Timezone and DST

Set `timezone` to any [IANA timezone name](https://www.iana.org/time-zones)
(e.g. `America/Los_Angeles`, `Europe/Berlin`, `Asia/Tokyo`). The default is
`UTC`. Ticks are UTC instants; the cron is read on the zone's wall clock.
Names match exactly (`europe/london` is refused).

Zone rules come from the IANA tzdata compiled into the binary, never from the
host: `faucet --version` names the release (for example `2026f`), as do
`/readyz` and `faucet_build_info{tzdata}`. A release that ships newer tzdata
can move ticks in zones whose rules changed: tzdata 2026 releases changed
`America/Vancouver`, `Edmonton`, `Yellowknife`, `Inuvik`, `Winnipeg`,
`Rainy_River` and `Canada/Pacific`, `Mountain`, `Central` (no fall-back from
2026-11-01), `America/Havana` and `Cuba` (no fall-back on 2026-11-01),
`Africa/Casablanca` and `El_Aaiun` (UTC from 2026-09-20) and
`Europe/Chisinau` and `Tiraspol` (EU transition times since 2022).

What a cron does on a daylight-saving day depends on its kind:

- **Fixed-time job**: the seconds, minutes and hours fields hold no `*` or step (`/`), including single values, lists, ranges and fixed aliases (`30 2 * * *`, `0 1,13 * * *`, `58 1-2 * * *`, `@daily`).
- **Interval job**: anything with `*` or a step (`/`) in seconds, minutes or hours (`*/30 * * * *`, `0 * * * *`, `5/5 1 * * *`, `@hourly`).

| | Clocks skip ahead (a gap) | Clocks go back (an hour repeats) |
|---|---|---|
| Fixed-time job | Runs **once, at the first valid time after the gap**: `30 2 * * *` and `0 2,14 * * *` in `America/New_York` on 2025-03-09 both run at 03:00 EDT (`0 2,14 * * *` also runs at 14:00). Runs only if that time is still on a day the cron allows. | Runs **once**, in the first pass (`0 1,13 * * *` runs at 01:00 EDT, not again at 01:00 EST). |
| Interval job | Times in the gap are **skipped**: `*/30 2 * * *` has no run on 2025-03-09. | Runs in **both** passes, keeping its cadence: `*/30 * * * *` runs at 01:00 and 01:30 EDT, then 01:00 and 01:30 EST. |

**`${now.*}` on a repeated hour.** The two runs of a `*` or step job in the
repeated hour have the same local `${now.date}` and `${now.hour}`. If a run
writes to a path built from those tokens, the second run lands on the first
run's path. Use `${now.iso}` (it carries the UTC offset, `-04:00` then
`-05:00`) or `${now.unix}` for per-run paths.

The scheduler loop re-checks the wall clock at least every 30 seconds, so
NTP steps, VM freeze/thaw, and DST shifts can never drift a scheduled fire
by more than ~30 seconds.

If the next tick cannot be computed (the cron library fails), `faucet
schedule` stops with a non-zero exit and a `cannot compute the next tick`
message once the run in flight finishes. It ends on its own only when a
seven-field cron's year field has run out (exit 0, unless the final run's
failure trips `on_failure: stop` or `max_consecutive_failures`).

## Missed-tick behavior

The scheduler advances from the **scheduled** tick, not the wall clock, so a
single occurrence is **not skipped** just because dispatch latency pushed the
clock a little past it — it fires promptly (slightly late) and the schedule
resumes. But if many ticks elapsed while the process was running (a run took
longer than several cron periods, or the machine was suspended), the backlog
is **collapsed to a single catch-up**: the scheduler fires once at the next
due time and moves on. There is no catch-up storm and no flood of backfilled
runs.

By default `faucet schedule` keeps no record of its ticks between processes.
After a restart it starts at the next occurrence after it starts (or at once
with `start_immediately: true`); ticks that fell due while no process was
running are not run.

### Catching up after downtime (`catch_up: true`)

Set `schedule.catch_up: true` and the scheduler keeps a **cursor** in the
pipeline's own `state:` store, under `{name}::__schedule__`: the last tick it
dispatched, the successful runs so far, the missed ranges (the last 50) and
the claim on the latest tick. At start it counts the ticks that fell due since
`last_tick`; if there are any it runs the **latest** one once, with `${now.*}`
set to that tick (not to the time it actually started), and records the range
as missed. A schedule that was never run here, and one whose cron or time zone
changed since the cursor was written, start counting afresh and do not catch
up: an edited schedule never replays the old cadence. A per-minute cron that
was down for 17 hours runs the tick at the end of the outage, not the first of
the 1,020 it missed; the count stops at 1,000 and is then "at least".

The cursor is also the claim that keeps two processes on one config from
running a tick twice: the first to move `last_tick` to a tick owns it, the other
logs `tick taken by another scheduler process` and moves on. And `max_runs` now
counts across restarts. A scheduler whose `max_runs` is already reached idles
(the `faucet_standalone_schedule_exhausted` gauge is 1) until it is stopped or a
reload (SIGHUP) raises or removes the cap, instead of exiting into a restart
loop.

What it needs and what it promises:

- A durable `state:` block (`file`, `redis` or `postgres`), the same store for
  every matrix row. `memory` or no state is a load-time error (`faucet
  validate` shows it), because a scheduler started without one cannot know what
  was missed. The store must support atomic compare-and-put; the built-in
  durable stores do. On Kubernetes a `file` store on `emptyDir` is lost at pod
  reschedule: use `postgres` or `redis`, or a volume that outlives the pod. With
  a read-only root filesystem the file store's directory must be writable, as
  for bookmarks; under systemd, give the unit a `StateDirectory=`.
- **A claimed tick runs at most once.** The claim and the advance of
  `last_tick` are one write, made before the run starts, so a crash between
  that write and the run loses that tick (it is never repeated). If a
  write fails after five lost races the tick still runs, so a duplicate is
  possible there, a skipped tick is not.
- A state store that is unreachable at start is retried for 30 seconds and
  then the scheduler fails, rather than start without knowing what was
  missed. A cursor that cannot be read, or that a newer faucet wrote, also stops
  it. Once running, a failed cursor write is a warning and
  `faucet_standalone_schedule_state_errors_total`; the run goes on.
- `overlap_policy` applies to ticks that fire while the catch-up run is in
  flight exactly as to any run; the catch-up run itself never counts as an
  overlap. `start_immediately` and a catch-up coincide into one run.
- `faucet schedule --once` reads and writes no cursor.
- Rolling back to a release without the field refuses the config (unknown
  field); remove `catch_up` first. `max_runs` is then per process again, and
  the cursor key is ignored.

The metrics are `faucet_standalone_schedule_missed_ticks_total`,
`faucet_standalone_schedule_catchup_runs_total{outcome=ran|none|peer}`,
`faucet_standalone_schedule_state_errors_total{op}` and the exhausted gauge
above. Under `faucet serve`, [Schedules](/faucet-stream/cookbook/schedules/)
has its own `catch_up` (default on) and keeps its ticks in the run history.

A schedule whose cron runs out of occurrences (a seven-field cron's year
field) stops ticking but finishes first: the run in flight completes under the
usual failure handling, and a tick it queued (`overlap_policy: queue`) runs.

To find out how late a run fired, scrape
`faucet_schedule_run_lateness_seconds` (histogram: `actual_start −
scheduled_for`).

## Overlap policy

The overlap policy controls what happens when a tick fires while a run is
already executing.

| Policy | When to use |
|--------|-------------|
| `skip` (default) | The tick is dropped and a `faucet_schedule_overlaps_total{policy=skip}` counter is incremented. Use when it is acceptable to miss a cycle if the previous one ran long. Most pipelines. |
| `queue` | One missed tick is buffered and fires immediately when the current run finishes. Further misses during that same run collapse into the single queued tick (in-memory only — lost on restart). Use when missing a cycle is unacceptable but strict concurrency still must be preserved. |
| `forbid` | The process exits non-zero the moment an overlap would occur, after draining the in-flight run (it stops at a page boundary and flushes within `shutdown_grace_secs`). Use when overlapping runs would produce corrupt output or you want a hard guarantee that no two instances run simultaneously — pair with a supervisor that alerts or pages on non-zero exit. |

The overlap policy is in-process: it only knows about this scheduler's own
runs. Across processes, every run also takes a lease on its row in the durable
`state:` store, so a tick whose row is still being run by another process (a
second scheduler, a `faucet run`, or `faucet serve` on the same store) fails
with the holder's run id, pid and lease expiry. `faucet schedule` has no
`--force`; stop the other process or wait for its lease to expire.

**Choosing between skip and queue:** if your pipeline is idempotent and
catching up after a long run matters (e.g. incremental replication with
state), use `queue`. If occasional missed cycles are harmless and you prefer
simplicity, use `skip`.

## Failure model and supervisor integration

Two independent knobs govern what happens when a run fails:

| `on_failure` | `max_consecutive_failures` | Behaviour |
|---|---|---|
| `continue` (default) | `null` | Tolerates all failures indefinitely. Alert via `faucet_schedule_consecutive_failures` gauge. |
| `continue` | `N` | Tolerates up to N−1 straight failures; exits non-zero when the Nth consecutive failure occurs. A successful run resets the counter to 0. |
| `stop` | any | Exits non-zero immediately on the **first** failure. |

The recommended production pattern is `on_failure: continue` with
`max_consecutive_failures: N` (5–10 depending on how quickly you want a
supervisor restart):

```yaml
schedule:
  cron: "*/5 * * * *"
  on_failure: continue
  max_consecutive_failures: 5   # restart after 5 straight failures
```

### Systemd unit example

```ini
# /etc/systemd/system/nightly-rollup.service
[Unit]
Description=faucet nightly rollup
After=network.target

[Service]
Type=simple
ExecStart=/usr/local/bin/faucet schedule /opt/pipelines/nightly.yaml
Restart=on-failure
RestartSec=30s
# Env vars for the pipeline
EnvironmentFile=/opt/pipelines/nightly.env

[Install]
WantedBy=multi-user.target
```

`Restart=on-failure` means systemd restarts the process whenever it exits
with a non-zero code, which is exactly the condition `max_consecutive_failures`
produces. `RestartSec=30s` adds a brief cooldown between restarts to avoid
hammering a broken upstream.

### Kubernetes CronJob vs long-running Deployment

`faucet schedule` is designed for a **Deployment** (or long-running Pod):
one process, always running, fires on cron. This keeps token caches warm
and avoids cold-start latency on every tick.

If you need Kubernetes to manage the schedule itself, use a Kubernetes
**CronJob** with `faucet run` instead — each invocation is ephemeral and
the scheduler handles missed/overlapping pods at the platform level.

## Graceful shutdown and SIGTERM

On SIGTERM or Ctrl-C:

1. faucet stops accepting new ticks.
2. With no run in flight, the process exits 0.
3. A run in flight is cancelled cooperatively: each row stops at its next page
   boundary and flushes its sink (Parquet footers, multipart uploads,
   overwrite staging). faucet waits up to `shutdown_grace_secs` (default 30)
   for that, then exits 130 — the run was interrupted.
4. If the run has not stopped after the grace period, it is aborted. The
   per-page `StateStore` bookmark means the next start resumes from the last
   confirmed write — no data is lost, but the partial page since the last
   bookmark is re-fetched on the next run. Whether that causes duplicates
   depends on your sink's idempotency.

`run_timeout_secs` stops a run the same way: the run is cancelled at its next
page boundary, given `shutdown_grace_secs` to flush, and counted as failed.

Increase `shutdown_grace_secs` for long-running pages (e.g. a BigQuery batch
that takes several minutes to flush):

```yaml
schedule:
  cron: "0 * * * *"
  shutdown_grace_secs: 120
```

## Hot config reload (SIGHUP)

Edit the config and send the scheduler **SIGHUP** to reload it in place — no
restart, no dropped ticks, and any in-flight run keeps running:

```bash
kill -HUP $(pgrep -f 'faucet schedule')
```

On SIGHUP faucet re-reads and re-validates the config file (cron, timezone,
pipeline, execution, resilience, SLA) and atomically swaps the schedule for the
next tick. If the new config is **invalid** (bad cron, missing `schedule:`,
unknown connector, …) the reload is rejected, an error is logged, and the
scheduler keeps running on the previous config. The reloaded `overlap_policy`,
`on_failure`, `max_runs` and `max_consecutive_failures` apply from the next tick
or run result; the consecutive-failure counter, the successful-run count and
the run ordinal are preserved, so a lowered `max_runs` that is already met ends
the scheduler when the next run finishes. A tick queued under
`overlap_policy: queue` is dropped when the reloaded policy no longer queues.
Each attempt is counted in
`faucet_schedule_reloads_total{pipeline,outcome=ok|error}`.

The shared `auth:` catalog (cached tokens), lineage emitter, notifier, and
catalog handle are **not** rebuilt on reload — they hold pooled connections /
tokens reused across ticks, so an `auth:` change needs a restart. (SIGHUP is a
Unix signal; on other platforms use a restart.)

## Dated outputs with `${now.*}`

`${now.*}` tokens let you inject the run's wall time into source and sink config
values — so a scheduled pipeline can write to a different file or object-storage
prefix on every tick without any manual bookkeeping.

The headline use case is a dated partition path:

```yaml
# nightly_partitioned.yaml — write to a new dated partition every night
version: 1
name: nightly-events

schedule:
  cron: "0 2 * * *"
  timezone: "America/Los_Angeles"
  overlap_policy: skip
  max_consecutive_failures: 5

pipeline:
  source:
    type: rest
    config:
      base_url: https://api.example.com
      path: /v1/events
  sink:
    type: file
    config:
      # ${now.date} reflects the schedule's timezone (America/Los_Angeles),
      # so the partition label matches the business date of the run.
      path: "./warehouse/dt=${now.date}/events.jsonl"
```

When the cron fires at 02:00 on 2026-03-09 Pacific time, `${now.date}` resolves
to `2026-03-09` and faucet writes to `./warehouse/dt=2026-03-09/events.jsonl`.
The parent directory is created automatically — local file sinks (JSONL, CSV)
create missing parent directories so dated subdirectory paths work without
pre-creating the tree.

The full token set:

| Token | Example | Use case |
|-------|---------|----------|
| `${now.date}` | `2026-03-08` | Daily partition key |
| `${now.year}` / `${now.month}` / `${now.day}` | `2026` / `03` / `08` | Hive-style `year=…/month=…/day=…` paths |
| `${now.hour}` | `14` | Hourly partitions |
| `${now.unix}` | `1741442709` | Unique epoch-based filenames |
| `${now.strftime.<fmt>}` | `2026/03/08/14` | Arbitrary layout — e.g. `${now.strftime.%Y/%m/%d/%H}` |
| `${now.datetime}` / `${now.iso}` | `2026-03-08T14:05:09+00:00` | RFC 3339 timestamp in a filename or object key |

### Clock semantics

`faucet schedule` uses the **tick's scheduled time** rendered in the schedule's
`timezone` — not the actual wall clock when the run started. This means
`${now.date}` is deterministic: re-running the same tick (e.g. after a restart)
produces the same path.

`faucet schedule --once` uses the current wall clock in the schedule's timezone.

### Backfilling with `faucet run --clock`

To backfill a range of dates, use `faucet run` with the `--clock` flag instead
of `faucet schedule`. `--clock` overrides the process start time used by
`${now.*}`:

```bash
# Backfill three nightly partitions
faucet run --clock 2026-03-01 nightly_partitioned.yaml
faucet run --clock 2026-03-02 nightly_partitioned.yaml
faucet run --clock 2026-03-03 nightly_partitioned.yaml
```

A bare date (`2026-03-01`) is treated as midnight UTC. An RFC 3339 timestamp
(`2026-03-01T02:00:00-08:00`) sets the clock precisely. Unknown `${now.*}`
tokens are config errors; the token set is validated at run start before any
I/O begins.

## Health metrics to scrape

Register a Prometheus listener via the `observability:` block:

```yaml
observability:
  prometheus:
    listen: "127.0.0.1:9464"
```

Key metrics for a scheduling health dashboard:

| Metric | What to alert on |
|--------|-----------------|
| `faucet_schedule_heartbeat_unix_seconds` | `time() - value > 90` → scheduler loop is stuck or process crashed |
| `faucet_schedule_consecutive_failures` | `> 0` → at least one recent failure; `>= max_consecutive_failures` → imminent exit |
| `faucet_schedule_next_tick_unix_seconds` | `value - time() > 2 * expected_interval` → scheduler is not advancing |
| `faucet_schedule_runs_total{outcome="err"}` | Increasing counter → runs are failing |
| `faucet_schedule_overlaps_total` | Repeated increments → runs are taking longer than the cron period |
| `faucet_schedule_run_lateness_seconds` | p99 > threshold → runs are starting significantly late |

Full metric reference:

| Metric | Type | Description |
|--------|------|-------------|
| `faucet_schedule_runs_total{pipeline,outcome}` | Counter | `outcome` ∈ `{ok, err, skipped}` |
| `faucet_schedule_overlaps_total{pipeline,policy}` | Counter | Overlap events by policy |
| `faucet_schedule_next_tick_unix_seconds{pipeline}` | Gauge | Unix timestamp of the next scheduled tick |
| `faucet_schedule_runs_in_flight{pipeline}` | Gauge | 0 or 1 |
| `faucet_schedule_consecutive_failures{pipeline}` | Gauge | Resets to 0 on success |
| `faucet_schedule_heartbeat_unix_seconds{pipeline}` | Gauge | Updated every loop wake (≤30 s) |
| `faucet_schedule_last_run_started_unix_seconds{pipeline}` | Gauge | |
| `faucet_schedule_last_run_completed_unix_seconds{pipeline}` | Gauge | |
| `faucet_schedule_last_run_duration_seconds{pipeline}` | Gauge | |
| `faucet_schedule_run_lateness_seconds{pipeline}` | Histogram | `actual_start − scheduled_for` |

Each run also emits a `faucet.schedule.run` tracing span (attributes:
`run_ordinal`, `scheduled_for_unix_seconds`, `tick_unix_seconds`) that wraps
the inner pipeline spans, so distributed tracing carries the scheduling
context through the full pipeline.
