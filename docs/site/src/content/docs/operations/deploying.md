---
title: "Deploying faucet"
description: "A pipeline config runs three ways, and all three read the same config and the same state store, so a pipeline moves between them without losing its bookmark:"
---

A pipeline config runs three ways, and all three read the same config and the
same state store, so a pipeline moves between them without losing its
bookmark:

| Runtime | Process | Who decides when it runs | Use it when |
|---|---|---|---|
| `faucet run` | Runs every row once, then exits | cron, a systemd timer, an orchestrator (Airflow, Dagster), a Kubernetes CronJob or Job | The pipeline is one step in a larger DAG, or the platform should own retries and history |
| [`faucet schedule`](/faucet-stream/cookbook/scheduling/) | Long-running, fires on the config's `schedule:` cron | faucet | One host or pod runs a pipeline on a timer with no orchestrator; auth tokens and pools stay warm between ticks |
| [`faucet serve`](/faucet-stream/cookbook/serve/) | Long-running HTTP control plane | Callers over HTTP, registered templates, the web console, [event triggers](/faucet-stream/cookbook/triggers/) | Many pipelines and callers, ad-hoc or API-driven runs, RBAC and an audit trail |

A continuous [`faucet mirror`](/faucet-stream/cookbook/replication/) is also
long-running; supervise it like `faucet schedule`. For history, use
[`faucet backfill`](/faucet-stream/cookbook/backfill/) rather than looping `faucet run`.

## One run per row at a time

Two runs of the same row would read the same bookmark and race on the next
one. Every real run takes a lease on its row in the `state:` store, and a
second `faucet run` / `faucet schedule` of a row whose lease is live fails
(see `--force` in the [CLI reference](/faucet-stream/reference/cli/)). The lease needs a
durable store that both processes share, so let the scheduler serialize runs
too:

| Scheduler | Setting |
|---|---|
| `faucet schedule` | an `overlap_policy` (see [Overlap policy](/faucet-stream/cookbook/scheduling/#overlap-policy)); one scheduler process per config |
| Kubernetes CronJob | `concurrencyPolicy: Forbid` |
| Airflow | `max_active_runs=1` on the DAG |
| cron | `flock -n /var/lock/<name>.lock faucet run …` |

## Calling `faucet run` from an orchestrator

faucet is one binary, so an orchestrator task is a shell command. Read the
exit code, and the [machine-readable summary](/faucet-stream/reference/cli/#run---output)
on stdout; logs stay on stderr:

```bash
faucet run /etc/faucet/orders.yaml --no-env-file --log-format json --output json > summary.json
```

- `--no-env-file` stops faucet from loading a stray `.env` from the working
  directory; inject variables from the platform instead.
- `--log-format json` makes each stderr line one JSON object with `pipeline`,
  `row`, `run_id` and `connector` as fields
  ([structured logs](/faucet-stream/operations/observability/#structured-json-logs)).
- A [run budget](/faucet-stream/cookbook/usage/) (`--max-duration-secs` and friends) caps
  one invocation; keep it under the schedule period.

A one-shot run exits before Prometheus can reliably scrape it, so alert on the
task or Job failure and on [`faucet status`](/faucet-stream/cookbook/state-and-status/),
whose exit code reports healthy / degraded / failed.

### Cron

```bash
# crontab: every 15 minutes, never two at once
*/15 * * * * flock -n /var/lock/events.lock faucet run /etc/faucet/events.yaml --no-env-file >> /var/log/faucet.log 2>&1
```

## Choosing a state backend

The state store holds each row's bookmark, its exactly-once watermark and its
run markers ([State stores](/faucet-stream/cookbook/state/#state-stores)). If it forgets,
the next run starts from scratch.

| Where it runs | `memory` | `file` | `redis` | `postgres` |
|---|---|---|---|---|
| Laptop, tests | yes | yes | yes | yes |
| One VM or systemd unit with a local disk | no | yes | yes | yes |
| Container without a persistent volume | no | no (lost with the container) | yes | yes |
| Kubernetes CronJob / Job | no | only with a ReadWriteOnce volume and `concurrencyPolicy: Forbid` | yes | yes |
| `faucet schedule` as a Deployment | no | only with a volume, one replica, `Recreate` strategy | yes | yes |
| `faucet serve` with several replicas | no | no | yes | yes |

- `memory` never persists; a production config must not use it.
- `redis` needs persistence (AOF or RDB) turned on, or a Redis restart loses
  bookmarks. Give each environment its own `namespace`.
- `postgres` is the transactional default, and a natural choice when the sink
  is already Postgres.
- Environments that must not share progress need a different `name:` or a
  different state location.

`faucet doctor` probes the state store with a sentinel write that leaves
nothing behind; run it at deploy time. Back state up with `faucet state
export` before every upgrade or backend move
([Backup, restore, and moving between backends](/faucet-stream/cookbook/state-and-status/#backup-restore-and-moving-between-backends)).

## Containers

Connectors are compile-time features, so the image decides what can run.
Build or pull one as described in
[`deploy/README.md`](https://github.com/faucet-hq/faucet-stream/blob/main/deploy/README.md)
and the [installation page](/faucet-stream/getting-started/installation/), then confirm
what it holds before you deploy:

```bash
docker run --rm ghcr.io/faucet-hq/faucet-stream:<version>-<profile> list
```

Pin `<version>-<profile>`, never a moving tag. The image's default command is
`serve`, which refuses to start without auth; pass an explicit command
(`run …`, `schedule …`, or `serve` with auth). With `faucet run --from-env`
the whole pipeline can come from `FAUCET_*` environment variables, with no
config file in the image
([environment-only mode](/faucet-stream/reference/cli/#environment-only-mode)).

## Kubernetes

| Runtime | Object | Must-haves |
|---|---|---|
| `faucet run` on a timer | CronJob | `concurrencyPolicy: Forbid`, `restartPolicy: Never`, `activeDeadlineSeconds` under the period, a small `backoffLimit`, redis or postgres state |
| `faucet run` once (migration, backfill) | Job | the same, plus `ttlSecondsAfterFinished` |
| `faucet schedule` | Deployment, `replicas: 1`, `strategy: Recreate` | `terminationGracePeriodSeconds` above the schedule's shutdown grace |
| `faucet serve` | Deployment + Service | auth, a persistent history (the default SQLite file needs a volume at its data dir; Postgres for more than one replica), readiness on `/readyz`, liveness on `/healthz`, `--cluster` for more than one replica |

A `faucet serve` pod needs `terminationGracePeriodSeconds` above the sum of
what a stop does in turn: `--shutdown-grace-secs` (60 s), the cooperative flush
of cancelled runs (30 s), the rollback, verify-repair and DLQ-replay operations
that run inside a request and have no cancel signal
(`--shutdown-inline-grace-secs`, 30 s), the drain of terminal writes the history
refused (15 s) and the run-log persist and ship (20 s) — 155 s, so the chart
defaults to 160 and refuses a period below the windows it passes plus 70 s.

**Upgrading:** a Helm values file that pinned `terminationGracePeriodSeconds: 130` (the previous default) or lower now fails to render until it is raised to at least 160 or the `serve.shutdownGraceSecs` / `serve.shutdownInlineGraceSecs` windows are lowered. The same arithmetic applies to a Docker `--stop-timeout` and a systemd
`TimeoutStopSec`.

`faucet serve` keeps its run history in `$FAUCET_DATA_DIR/history.db` unless
`--history` says otherwise; the image sets `FAUCET_DATA_DIR=/var/lib/faucet`
and declares it a volume, and the chart mounts its PVC there when
`serve.history` is unset. A root filesystem that cannot be written refuses to
start rather than running on memory. See
[Backing up the server database](/faucet-stream/operations/backup/).
In the chart, `serve.history.url` always reaches the pod from a Secret, and
with `serve.history.backend` unset the backend is read from the URL; a
`serve.history.existingSecret` needs `serve.history.backend` set.

The [Helm chart](https://github.com/faucet-hq/faucet-stream/tree/main/deploy/helm/faucet-stream)
renders all of these, verifies at startup that the image holds the connectors
you declare, and ships hardened pod defaults (non-root, read-only root
filesystem, capabilities dropped). Its Job and CronJob mount an `emptyDir`, so
`file` state is lost after every run there: use redis or postgres state with
the chart. Values and auth modes are in the chart's README.

### Kubernetes (Helm)

The Helm chart deploys the `faucet serve` control plane (Deployment), one-shot
pipelines (Job) and scheduled pipelines (CronJob):

```bash
helm install faucet oci://ghcr.io/faucet-hq/charts/faucet-stream -f values.yaml
```

Every `faucet serve` feature has a values block, so nothing needs raw
`serve.extraArgs`:

| Values block | What it turns on |
|---|---|
| `serve.triggers` | event-driven triggers (`--triggers`) |
| `serve.schedules` | schedules from a file (`--schedules`) |
| `serve.feeds` | [feeds](/faucet-stream/cookbook/feeds/): the feeds file (`--feeds`), named feed stores, and `serve.feeds.listen` for an ingest-only port with its own Service and Ingress (`--feeds-listen`) |
| `serve.templatesSync` | template hosting + sync (`--templates-sync`) |
| `serve.policy` | data-flow policy on every submission (`--policy`) |
| `serve.connectProviders` | hosted OAuth connect for tenants (`--connect-providers`) |
| `serve.otel` | OTLP traces / metrics / logs for the server (`--otel-config`) |
| `serve.tenants` | tenants; the vault key comes from a Secret as `FAUCET_VAULT_KEY` |
| `serve.approvals` | change requests (`--require-approval`, `--approval-expiry-secs`) |
| `serve.mcp` | the `/mcp` endpoint (`--mcp`, `--mcp-allow-mutations`) |
| `serve.cluster.pools` | execution pools this release serves (`--pool`, `--pool-wait-timeout-secs`) |
| `extraVolumes` / `extraVolumeMounts` | extra volumes on the serve, Job and CronJob pods |

The file-backed blocks take the file inline (`content`, rendered to a
ConfigMap), from `existingConfigMap`, or from `existingSecret`. The render
fails on combinations the server would refuse at start (tenants without a vault
key or with in-memory history, template approvals together with template
sync, and similar). Behind an Ingress, the run-log stream
(`/v1/runs/{id}/logs`, Server-Sent Events) needs proxy buffering off and a long
read timeout (the chart sets both for ingress-nginx), and
`/v1/connect/callback` must be publicly reachable for hosted OAuth connect.

To run [execution pools](/faucet-stream/cookbook/cluster/#execution-pools) on separate
node groups, install one release per group — each with its own
`serve.nodeSelector` / `tolerations` and `serve.cluster.pools` — all pointing at
the same postgres history Secret and auth Secret; together they form one
cluster (`examples/pools-private.yaml` and `examples/pools-public.yaml`).

The chart's `examples/everything.yaml` turns every feature on; its
[README](https://github.com/faucet-hq/faucet-stream/tree/main/deploy/helm/faucet-stream)
is the full values reference.

## Secrets

Never commit secrets. Use `${env:VAR}` / `${file:PATH}` in the config and inject
real values through your platform's secret mechanism (Kubernetes Secrets loaded
with `envFrom`, file-shaped credentials mounted read-only), or a
[secrets manager](/faucet-stream/cookbook/secrets/) reference. Pass `--no-env-file` so a
stray `.env` is never read.

## Hardening

- **TLS.** `faucet serve` speaks plain HTTP: terminate TLS at an ingress or a
  proxy. Set TLS explicitly on every connector connection, the state store
  and the history database; some connectors default to plaintext.
- **Unauthenticated endpoints.** `/metrics`, `/healthz` and `/readyz` carry no
  auth; keep them on loopback or behind a network policy.
- **Serve is code execution.** A submitted config runs with the server's
  identity and network; read the
  [serve security model](/faucet-stream/cookbook/serve/) before exposing it. Never use
  `--no-auth` beyond loopback, prefer RBAC with `viewer` as the default role,
  restrict egress, and keep `--preview-local-outputs` off outside development.
  A submitted config may touch only what the
  [reference policy](/faucet-stream/reference/http-api/#reference-policy) allows: name the
  directories and hosts your pipelines need with `--allow-path-root` and
  `--allow-url-host`, and grant `--allow-env` / `--allow-secret-scheme` sparingly.
- **Logs.** Use `--log-format json` and `info` or quieter. Never run at debug
  level with resolved secrets: third-party connector output is outside faucet's
  redaction.
- **Data at rest.** The DLQ holds raw failed records and bookmarks can hold
  key values: give both the access controls of the source data, and configure
  [masking](/faucet-stream/cookbook/masking/) where the source has PII.
- **Upgrades.** Pin the binary and image versions; export state and check it
  with `faucet migrate --state --check` before upgrading
  ([Upgrading faucet safely](/faucet-stream/operations/upgrading/)).

## Exit codes & retries

`faucet run` exits non-zero when a pipeline fails (subject to the
`execution.on_error` policy and any DLQ). Let your scheduler's retry/alert
mechanism react to a non-zero exit; because bookmarks only advance after the sink
confirms, a retried run resumes safely. Under the default at-least-once delivery
the page in flight when a run died can be written twice; a keyed upsert or
[effectively-once delivery](/faucet-stream/cookbook/state/#effectively-once-delivery)
makes the destination immune.
