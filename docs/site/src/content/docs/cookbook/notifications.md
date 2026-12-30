---
title: "Notifications (Slack / PagerDuty / webhook)"
description: "The top-level notifications: block fans pipeline lifecycle and health events out to Slack, PagerDuty, or a generic signed webhook — so a failure, SLA breach, or tripped circuit…"
---

The top-level `notifications:` block fans pipeline **lifecycle** and **health**
events out to Slack, PagerDuty, or a generic signed webhook — so a failure,
SLA breach, or tripped circuit breaker reaches your team without you having to
stand up Prometheus + Alertmanager first.

It is fully opt-in and requires the `notify` build feature — included in the
prebuilt binaries; from crates.io, `cargo install faucet-cli --features notify`
(or `--features full`). With no
block, nothing changes.

:::note[Delivery never fails or holds a run]
A run's events are delivered in the background, in order per pipeline row (a
failure always reaches the channel before the success that resolves it), so a
run — and its `faucet serve` slot — finishes as soon as its data is written.
A channel outage is logged, counted (`faucet_notifications_dropped_total`),
and swallowed.

- **Lanes are ordered and nothing is dropped for waiting.** A batch waits for
  the batches before it on its row, then delivers under its **own** 120 second
  budget, counted from when its delivery starts (not from when the run
  finished). What is left of a batch after its own 120 seconds is dropped
  (`reason="deadline"`). At most 16 batches wait per pipeline row and 1,024 in
  all; more are dropped (`reason="queue_full"`), so one broken channel cannot
  hold up the others. A dead channel holds its row for up to 16 x 120 seconds
  while new batches are refused as `queue_full`: alert on
  `faucet_notifications_pending`, for example
  `faucet_notifications_pending > 0` for 10 minutes.
- **`faucet run` and the other one-shot commands** wait up to 30 seconds at
  exit for pending deliveries (3 seconds after Ctrl-C) and log how many events
  in how many batches were abandoned; a process that is killed loses what was
  still pending.
- **Drop counts are events.** Every reason of
  `faucet_notifications_dropped_total` counts events (before this release
  `queue_full` counted batches: a dashboard summing it will see larger numbers
  during an overflow, and the series mixes units across a rolling restart).

This is the same log-and-continue contract as lineage and SLA monitoring.
:::

### Retries and duplicates

Each delivery makes at most two attempts, classified by what the failure says:

| Failure | Behaviour |
|---------|-----------|
| `429`, `503` | Throttled: waits the stated `Retry-After` (seconds or an HTTP date, at most 30 s), else 1 s, then retries once. |
| other `5xx`, `408`, a connection that could not be made | Retries once after 250 ms. |
| other `4xx` (a bad token or payload), a URL outside the server's reference policy | Permanent: not retried. |
| a timeout or reset after the connection was made | The send may have taken effect: retried once anyway (a duplicate alert is cheaper than a lost one) and reported as `delivery unconfirmed`. |

So an ambiguous failure can deliver an alert twice. Every request carries one
id per (event, rule) delivery, reused by its retry: `Idempotency-Key: <uuid>`
and `X-Faucet-Event-Id: <uuid>`, on Slack, webhook and PagerDuty requests, so a
receiver can drop the duplicate. The id is a **header only** (the body gains no
key), and the headers are **outside the webhook HMAC**, which covers the body
only. A webhook `headers:` entry named `Idempotency-Key` or `X-Faucet-Event-Id`
(any case) still loads, with one warning, and is replaced by the minted value at
send, so exactly one value of each is sent.

:::caution[Receiving the id headers]
There is no timestamp or nonce in the signed body, so replay protection does
not exist today, and the id headers neither add nor remove it. Do not dedupe on
an id header **before** verifying the HMAC: an attacker holding one valid signed
body can replay it with a fresh id (a duplicate) or, on a non-TLS path, send it
with an in-flight event's id to make the receiver drop the real one (which needs
the unpredictable UUID, so only an on-path attacker can). Use TLS and dedupe
keyed on the verified signature plus the id, or on the id only after
verification, scoped per source. Two rules pointing at one URL get different ids
for the same event, and a re-send after a failed delivery released its coalesce
window is a new delivery with a new id, so receivers cannot collapse those.
`Idempotency-Key` is also the IETF header name; a receiver that enforces it is
fine, because retries resend the identical body.
:::

A PagerDuty `resolve` also clears the coalescing window of the failure it
closed, so a new failure inside `dedupe_window_secs` opens a new incident (a
failed resolve leaves the incident open and the repeat coalesced). A delivery
cut off at its batch deadline releases its coalescing reservation, so it does
not suppress the next identical event.

## Events

| Event | Fires when | Severity |
|-------|-----------|----------|
| `run_failure` | a run (or its final flush) failed — a rule on `run_failure` also hears `circuit_open`, `contract_abort` and `budget_exceeded`, which are run failures too | error |
| `run_success` | a run completed successfully | info |
| `sla_breach` | a post-run SLA check was violated (staleness / min_rows / volume) | warning |
| `circuit_open` | the resilience circuit breaker tripped | critical |
| `contract_abort` | a data-contract breach aborted the run (`on_breach: fail`) | error |
| `dlq_threshold` | a run routed rows to the DLQ at/over the rule's threshold | warning |
| `scheduler_stuck` | `faucet schedule` is exiting on consecutive failures | critical |
| `profile_drift` | a column's learned profile drifted from its baseline (`profiling.on_drift: notify` or `fail`) — one event per finding | warning |
| `change_requested` | a [change request](/faucet-stream/cookbook/approvals/) awaits approval — sent through the proposed config's own `notifications:` rules | info |
| `budget_exceeded` | a run crossed a [`budget:`](/faucet-stream/cookbook/usage/#run-budgets) ceiling and was stopped | error |
| `connection_needs_reauth` | a tenant connection's token endpoint revoked its credentials (`faucet serve` with tenants) — sent through the tenant's `notifications:` | error |
| `feed_near_full` | a [feed's](/faucet-stream/cookbook/feeds/#retention-and-a-full-feed) undelivered data crossed one of its `retention.warn_at` fractions (`faucet serve`) — sent through the `notifications:` of each delivery's pipeline and, for a tenant's feed, the tenant's | warning |
| `feed_stalled` | a feed delivery stalled: one event kept failing, so it starts no more runs — sent the same way | error |
| `log_export_failed` | a run's [log export](/faucet-stream/operations/observability/#shipping-logs) kept failing past `notify_after_secs`, or buffered lines were dropped before delivery | warning |

Events fire from every runtime — `faucet run`, `faucet schedule`,
`faucet serve`, and `faucet mirror` — because the emit sites live in the
shared executor (plus the scheduler's `scheduler_stuck` signal). They are
scoped to real, whole-pipeline **root** runs: `--dry-run`, `--limit`, sharded,
and cancelled runs do not notify.

## A rule

Each entry in the list is one rule: which events (`on:`), an optional severity
floor, an optional coalesce window, and one delivery `channel:`. The channel
uses the project-wide adjacently-tagged `{ type, config }` shape — the same
shape as connector `auth:`.

```yaml
notifications:
  - name: oncall-pagerduty
    on: [run_failure, circuit_open, contract_abort, scheduler_stuck]
    channel:
      type: pagerduty
      config:
        routing_key: "${env:PAGERDUTY_ROUTING_KEY}"

  - name: slack-alerts
    on: [run_failure, sla_breach, dlq_threshold]
    dedupe_window_secs: 300      # coalesce repeats within 5 minutes
    channel:
      type: slack
      config:
        webhook_url: "${env:SLACK_WEBHOOK_URL}"
        channel: "#data-alerts"

  - name: internal-webhook
    min_severity: warning        # info | warning | error | critical
    # empty `on:` = every event kind
    channel:
      type: webhook
      config:
        url: "https://ops.internal.example.com/hooks/faucet"
        hmac_secret: "${env:FAUCET_WEBHOOK_SECRET}"
```

### Fields

| Field | Meaning |
|-------|---------|
| `name` | Unique rule name (metric label, dedupe key, logs). |
| `on` | Event kinds to fire on. **Empty = all kinds.** |
| `min_severity` | Only deliver events at/above this severity. Default `info`. |
| `dedupe_window_secs` | Leading-edge coalesce: drop an identical event (same rule + pipeline + row) within this window. Absent / `0` = no coalescing. |
| `dlq_threshold` | For `dlq_threshold` only: minimum DLQ rows before firing. Default `1`. |
| `channel` | The delivery channel — `{ type, config }`. |

## Channels

### Slack

```yaml
channel:
  type: slack
  config:
    webhook_url: "${env:SLACK_WEBHOOK_URL}"   # incoming-webhook URL
    channel: "#alerts"                        # optional override
    username: "faucet"                        # optional override
```

### PagerDuty

Uses the Events API v2. A failure-class event (`run_failure`,
`circuit_open`, `contract_abort`, `budget_exceeded`) **opens** one incident per
pipeline/row (dedup key `<pipeline>:<row>`); any other kind (`sla_breach`,
`dlq_threshold`, `profile_drift`, …) opens its own incident, keyed by kind
(`<kind>:<pipeline>:<row>`), so a warning never merges into a failure. The next
`run_success` on the same pipeline/row sends a matching **resolve** for each of
them this process opened, so incidents self-close. For the incidents a success
actually answers — the failure-class one and `sla_breach` — the resolve does not
depend on the process that saw the failure: a success resolves those keys when
the rule's `on:` admits them (PagerDuty ignores a resolve with nothing open), so
incidents opened by an earlier `faucet run` or another serve run close too.
A success that itself reports an SLA breach (a row below `min_rows_per_run`, a
volume anomaly) leaves the `sla_breach` incident open; the first success without
a breach resolves it.
Other kinds (`profile_drift`, `change_requested`, …) are closed by the process
that opened them or by hand. The resolves for one success go out in parallel. `dedupe_window_secs` coalesces within one process only — PagerDuty
itself folds repeats on the dedup key into the open incident.

```yaml
channel:
  type: pagerduty
  config:
    routing_key: "${env:PAGERDUTY_ROUTING_KEY}"
    source: "orders-pipeline"     # optional; defaults to the pipeline name
```

### Generic webhook

Posts a stable JSON envelope. If `hmac_secret` is set, the body is signed with
HMAC-SHA256 and the lowercase-hex digest is sent in `signature_header`
(default `X-Faucet-Signature`) so the receiver can verify authenticity.

```yaml
channel:
  type: webhook
  config:
    url: "https://ops.example.com/hooks/faucet"
    method: POST                              # POST (default), PUT or PATCH
    headers: { X-Env: prod }                  # optional extra headers
    hmac_secret: "${env:FAUCET_WEBHOOK_SECRET}"
    signature_header: "X-Faucet-Signature"    # default
    extra_fields:                             # optional static body fields
      tenant: "${vars.tenant}"
      environment: prod
```

#### Payload

```json
{
  "event": "run_success",
  "severity": "info",
  "pipeline": "contacts-sync",
  "row": "associations",
  "run_id": "0199f3c1-8a2e-7c40-9f1b-2d7e5a6c3b04",
  "invocation_id": "0199f3c1-8a31-7d02-b8aa-91c4e0f7d215",
  "started_at": "2026-08-13T09:14:02.117Z",
  "finished_at": "2026-08-13T09:16:41.402Z",
  "duration_secs": 159.285,
  "title": "Pipeline `contacts-sync` succeeded",
  "message": "Run completed, 14203 records written.",
  "details": { "records_written": 14203 }
}
```

| Field | Notes |
|---|---|
| `event` | One of the event kinds listed above. |
| `severity` | `info` / `warning` / `error` / `critical`. |
| `pipeline`, `row` | Config identity. **Not unique per run** — see `run_id`. |
| `run_id` | Correlates to the submitted run. Under `faucet serve` this is exactly the id returned by `POST /v1/runs`, so a completion callback can be matched to the submission. |
| `invocation_id` | This matrix row's own id. One submitted run emits one notification per row, all sharing `run_id` and differing here. |
| `started_at`, `finished_at` | RFC 3339 UTC. |
| `duration_secs` | Monotonic elapsed seconds — never negative, even across a clock step. |
| `details` | Per-event structured context (e.g. `records_written`, `error_kind`, `records_dlq`). |

Every key is always present; identity and timing fields are `null` for events
with no owning invocation (e.g. `scheduler_stuck`, emitted by the scheduler loop
itself). Receivers can therefore rely on a stable key set.

`extra_fields` merges static values into the top level of that body — useful for
tagging a callback with a tenant or an external job id. Values go through the
normal interpolation pass. A key that collides with any field above is
**rejected by `faucet validate`** rather than silently dropped, so a typo can
never spoof the `event` a receiver keys off.

:::note
Using this as a job-status callback? `run_id` is the correlation key. Two
overlapping runs of one pipeline — a `schedule` with `overlap: queue`, a
cluster with several workers, or a backfill fanning out per window — produce
notifications identical in `pipeline` and `row`, so keying off those will
mis-attribute status.
:::

## Secrets

Supply channel credentials via `${env:...}` / `${file:...}` / `${secret:...}`,
which are resolved over the raw config at load time and **registered for log
redaction** — never inline a webhook URL or routing key. (These universal
directives work anywhere in the config; cloud secrets-manager schemes like
`${vault:...}` are resolved for the connector-config surfaces documented under
[Secrets-manager interpolation](/faucet-stream/cookbook/secrets/).)

## Testing your setup

Fire a synthetic event through a config's rules — no pipeline runs, real
delivery — to confirm a channel is wired correctly:

```bash
faucet notify test pipeline.yaml --event run_failure
```

`--event` accepts any event kind (`run_failure`, `run_success`, `sla_breach`,
`circuit_open`, `contract_abort`, `dlq_threshold`, `scheduler_stuck`,
`profile_drift`, `change_requested`, `budget_exceeded`,
`connection_needs_reauth`, `log_export_failed`, `feed_near_full`,
`feed_stalled`); `--profile` selects a `profiles:` overlay.

The synthetic event uses the row `faucet-notify-test`, so its PagerDuty dedup
key (`<pipeline>:faucet-notify-test`) never matches a real run's, and a
failure-class test incident is resolved right after it is triggered (pass
`--keep-open` to leave it open). The command prints what each rule did and
exits non-zero when no rule took the event (a trigger, or a PagerDuty resolve
for `run_success`) or any delivery failed, so it can gate a deploy.

## Metrics

| Metric | Labels | Meaning |
|--------|--------|---------|
| `faucet_notifications_sent_total` | `channel`, `event`, `outcome` | Deliveries attempted (`outcome` = `ok`/`error`). |
| `faucet_notifications_dropped_total` | `channel`, `reason` | Events not delivered, counted in events (`reason` = `coalesced`/`channel_error` (a failed send or PagerDuty resolve), or `queue_full`/`deadline` with `channel="*"`). |
| `faucet_notifications_pending` | — | Runs' notification batches waiting or being delivered in the background (gauge); a stalled channel keeps it non-zero. |
| `faucet_notification_dispatch_duration_seconds` | `channel` | Per-delivery latency. |

## Relationship to Prometheus alerting

This block is a **self-contained** notifier — it needs no external monitoring
stack. It is complementary to shipping Prometheus alert rules against faucet's
metrics: use notifications for immediate, per-run incident routing, and
Prometheus/Alertmanager for threshold- and duration-based alerting across your
fleet.
