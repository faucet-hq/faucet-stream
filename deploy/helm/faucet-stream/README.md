# faucet-stream Helm chart

Deploy [faucet-stream](https://github.com/faucet-hq/faucet-stream) on Kubernetes:

- **`faucet serve`** — the long-running HTTP control plane (Deployment + Service + probes, optional Ingress / HPA / PDB / ServiceMonitor).
- **`faucet run`** — one-shot pipelines (Job) and scheduled pipelines (CronJob).

All three are toggleable; enable what you need.

## Install

The chart is published as an **OCI artifact** on GHCR, so no `helm repo add` is
needed — install straight from the registry:

```bash
# Latest published version (Helm resolves the highest SemVer tag):
helm install faucet oci://ghcr.io/faucet-hq/charts/faucet-stream

# …or pin a version (recommended for CI / production — reproducible):
helm install faucet oci://ghcr.io/faucet-hq/charts/faucet-stream --version 1.8.1
```

Preview the manifests without a cluster, or list the available versions:

```bash
helm template faucet oci://ghcr.io/faucet-hq/charts/faucet-stream --version 1.8.1
helm show chart oci://ghcr.io/faucet-hq/charts/faucet-stream          # metadata for the latest
```

Point the chart at your image and layer in config as usual (see
[Values reference](#values-reference)):

```bash
helm install faucet oci://ghcr.io/faucet-hq/charts/faucet-stream \
  -n faucet --create-namespace \
  --set image.repository=ghcr.io/you/faucet-stream \
  --set image.tag=full \
  -f my-values.yaml
```

To install from a local checkout instead of the registry (e.g. while editing the
chart):

```bash
helm install faucet ./deploy/helm/faucet-stream \
  --set image.repository=ghcr.io/you/faucet-stream \
  --set image.tag=full
```

See [Uninstall](#uninstall) to remove a release.

---

## ⚠️ Connectors are compile-time — read this first

A faucet **source/sink is a Rust feature compiled into the image.** A running
container cannot gain a connector it wasn't built with, and **no `values.yaml`
setting can add one** — Helm deploys an already-built image, it doesn't compile.

This chart handles that with **declare-and-verify**:

```yaml
connectors:
  sources: [rest, postgres, s3]
  sinks:   [bigquery, jsonl, stdout]
  verify:
    enabled: true      # initContainer runs `faucet schema source|sink <name>`
```

When `verify.enabled`, an initContainer checks every declared connector against
the image and **refuses to start the pod** if one is missing — turning a silent
runtime *"unknown connector type"* into a clear boot-time failure that names the
image and the missing feature.

To actually *change* which connectors exist, build a different image. The
Dockerfile takes name-based build args:

```bash
# Lean, named "analytics" profile — only these connectors (skips DuckDB/Kafka natives)
scripts/build-image.sh -t ghcr.io/you/faucet-stream:analytics \
  -s rest,postgres,s3 -k bigquery,snowflake,jsonl

# Complete image — every connector and every feature (the CLI's `full`)
scripts/build-image.sh -t ghcr.io/you/faucet-stream:full

# …or use the published `:full`, which also ships the Oracle Instant Client
# the Oracle connectors load.
```

The recommended workflow is **B: named per-profile images** — publish a few
tagged images (`:core`, `:analytics`, `:cdc`, …) from CI, then point
`image.tag` at the one your deployment needs and let `connectors:` enforce it.
See `.github/workflows/docker-images.yml` for the matrix.

---

## Deployment shapes

### 1. Control plane (`serve`)

Long-running HTTP API. Submit pipelines with `POST /v1/runs`; probe with
`/healthz`, `/readyz`, `/metrics`.

```yaml
serve:
  enabled: true
  replicaCount: 2
  auth:
    mode: token           # token | none | rbac
  cluster:
    enabled: true
  history:
    backend: postgres     # "" (default) | sqlite | postgres | memory
    existingSecret: faucet-history   # key FAUCET_SERVE_HISTORY = postgres://…
```

- **History** (#1049): with `serve.history` unset the server keeps its run
  history — runs, audit, templates, schedules, policy versions, tenants — in
  `$FAUCET_DATA_DIR/history.db`; the chart sets `FAUCET_DATA_DIR` to
  `serve.persistence.mountPath` and mounts a PVC there
  (`serve.persistence.enabled: true`, the default), so it survives pod
  restarts and upgrades. `serve.persistence.enabled: false` uses an emptyDir
  (lost on every restart). For more than one replica or `cluster.enabled`, use
  a shared Postgres (`history.backend: postgres`, the DSN in a Secret, as
  above). `history.backend: memory` keeps nothing across a restart: the pod
  warns at start and the console shows a banner.

- **Auth**: `token` (bearer; the chart mints a stable random token into a Secret,
  or use `auth.token` / `auth.existingSecret`), `none` (`--no-auth --allow-unauthenticated-network`:
  the pod listens on `0.0.0.0`, so anything that can reach the Service can run
  pipelines; never expose it externally), or `rbac` (inline `auth.rbacConfig` principals → mounted file).
  Changing `auth.token` or `auth.rbacConfig` rolls the serve pods, so a rotated
  token or a removed principal stops working at once; after rotating a value in
  `auth.existingSecret`, run `kubectl rollout restart deployment/<release>-faucet-stream`.
  The roll is driven by a `checksum/serve-auth` pod annotation that is a
  **salted** digest of the credentials, never a plain hash a reader of pod
  metadata could test guesses against; the salt is `auth.checksumSalt`, else a
  random one kept in the auth Secret.
  **GitOps (Argo CD, `helm template | kubectl apply`)**: the generated token
  relies on Helm's `lookup`, which is empty when the chart renders without
  cluster access, so each sync would mint a new token and overwrite the Secret
  while running pods keep the old one. Create the Secret yourself and set
  `auth.existingSecret` (or `auth.token`) for those renderers, and with an
  inline `auth.token` / `auth.rbacConfig` also set `auth.checksumSalt` (any
  random string, kept constant) so each render does not pick a new salt and
  roll the pods.
- **History**: `memory` (ephemeral), `sqlite` (needs `persistence.enabled` for
  durability), or `postgres` (required for `cluster.enabled` multi-instance
  failover). With `cluster.enabled` the chart refuses to render unless the
  history is explicit — `history.backend: postgres` with `history.url` or
  `history.existingSecret` — since `faucet serve --cluster` refuses the default
  history (and a SQLite file on a ReadWriteOnce volume cannot be shared). The URL reaches the pod as the `FAUCET_SERVE_HISTORY` env var,
  never on the command line: a postgres `url` is stored in a chart-managed
  Secret, or point `history.existingSecret` / `history.existingSecretKey` at
  your own Secret so the password never sits in Helm values.
- **Secret template params on a cluster** (#956): a clustered server refuses a
  template trigger that supplies a `secret: true` param unless it has a vault
  key. Set `cluster.vaultKey.existingSecret` (key `FAUCET_VAULT_KEY`, at least
  32 bytes, e.g. `openssl rand -base64 48`) and, after a rotation,
  `cluster.previousKeys`; every replica reads the same key, and the values are
  sealed in the shared history until the run finishes. With `tenants.enabled`
  the tenants vault key is used instead.
- **Execution pools** (#957): `cluster.pools: [private]` renders `--pool` per
  entry, so these replicas claim only runs (and shards) in those pools; empty =
  `default` only. `cluster.poolWaitTimeoutSecs` fails a pending run whose pool
  no live replica has served that long (needs `cluster.enabled`). To place
  pools on different nodes, install one release per node group — its own
  `nodeSelector` / `tolerations` and `cluster.pools` — all pointing at the same
  postgres `history.existingSecret` and `auth.existingSecret`; the releases form
  one cluster. See [`examples/pools-private.yaml`](./examples/pools-private.yaml)
  and [`examples/pools-public.yaml`](./examples/pools-public.yaml).
- **Replicas**: `replicaCount > 1` or `autoscaling.enabled` is refused at
  render time unless `history.backend: postgres` and `cluster.enabled: true` —
  with per-pod history each replica has its own runs and idempotency keys, so
  a `GET`/cancel lands on the wrong pod and a retried keyed submission can run
  twice.
- **Data dir with several replicas**: a `ReadWriteOnce` disk attaches to one
  node, so a claim shared by every replica would hold them all on that node
  and one node failure would stop the whole control plane. With
  `replicaCount > 1` or `autoscaling.enabled` the chart therefore creates the
  data-dir claim only when `persistence.accessModes` lists `ReadWriteMany`;
  otherwise each pod gets its own `emptyDir` and the install notes say so. The
  history is in postgres, so nothing the server needs is lost; files a
  pipeline writes under the data dir stay on the pod that ran it and go with
  that pod. Write durable outputs to object storage or a database, or mount a
  shared volume with `persistence.existingClaim`. A claim created by an
  earlier release is kept, not deleted.
- **Upgrades**: every single, non-clustered replica (`replicaCount: 1`, no
  autoscaling, no `serve.cluster.enabled`) upgrades with the `Recreate`
  strategy: the old pod stops before the new one starts, a gap with no pod
  (its shutdown, up to `terminationGracePeriodSeconds`, plus the new pod's
  startup, up to the startup probe's budget). With a rolling update two
  servers would run at once on one history (memory, a SQLite file, or Postgres
  without `--cluster`), each with its own run records and idempotency keys, and
  a ReadWriteOnce disk could not follow the new pod. `serve.strategy` overrides
  it (the install notes then warn). For upgrades without downtime run two or
  more replicas with `serve.cluster.enabled` and a Postgres history.
- **Startup probe**: `faucet serve` opens its listener only after the history
  connects and the first `serve.templatesSync` pull ends (120 s per origin, one
  after another). A startup probe on `/healthz` holds the liveness and readiness
  probes until then, so a slow first sync is not mistaken for a hung server.
  Its `failureThreshold` is computed as `ceil((300 s + 120 s per inline sync
  origin + 60 s) / periodSeconds)` (36 without sync); an
  `existingConfigMap` / `existingSecret` sync file cannot be read at render time
  and is budgeted as 10 origins. Set `serve.startupProbe.failureThreshold` to
  override it (the chart refuses a value shorter than the inline budget).
- **Submitting runs**: `POST /v1/runs` takes JSON, the config text plus its
  format: `jq -Rs '{config: ., config_format: "yaml"}' pipeline.yaml | curl -sX POST
  …/v1/runs -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json'
  --data-binary @-`. The install notes print the exact command.
- **Reusable pipeline definition**: set `pipelineConfig` and it's passed as the
  serve `--default-config` — a workspace default merged under every submitted
  run, so clients only POST overrides. For named, versioned pipelines use the
  template registry (`/v1/templates`, or `serve.templatesSync` below).

### 2. One-shot pipeline (`job`)

```yaml
job:
  enabled: true
pipelineConfig:
  create: true
  content: |
    version: 1
    name: nightly-load
    pipeline:
      source: { type: postgres, config: { ... } }
      sink:   { type: bigquery, config: { ... } }
```

The Job is named `<release>-faucet-stream-run-<hash>`, where the hash covers
its pod template (image, config, env, resources…). A Job's pod template can't
be changed after it is created, so a `helm upgrade` that changes the Job
replaces it with a new one, which runs; an upgrade that leaves it unchanged
keeps the finished Job and does not re-run it. To re-run it on every install
and upgrade, set `job.helmHook: post-install,post-upgrade`.

- A chart-owned `pipelineConfig` (`create: true`) is checksummed into the pod
  template, so editing its content replaces the Job and runs it again. The chart
  cannot read a `pipelineConfig.existingConfigMap`: when you edit one, change
  `job.podAnnotations` (for example a checksum of your own) to re-run the Job.
- `job.activeDeadlineSeconds` and `cronjob.activeDeadlineSeconds` kill a run that
  takes longer than that many seconds; both are unset by default (a default
  would kill a long pipeline). With the CronJob's default `concurrencyPolicy:
  Forbid`, a run that hangs blocks every later tick until it is killed, so set a
  deadline above your longest normal run. A `job.helmHook` Job is deleted once it
  succeeds; a failed one stays for debugging.
- The serve probes time out after 5 seconds and liveness tolerates 6 failures
  (readiness 3), so a busy, CPU-throttled pod is not restarted for one slow
  answer while readiness still drops it from the Service quickly.
- `job.ttlSecondsAfterFinished` is unset by default. Once a TTL deletes the
  finished Job, the next `helm upgrade` creates it again and runs the pipeline
  again (an append sink duplicates its rows), so the chart refuses a TTL unless
  `job.helmHook` is set (a re-run on every upgrade is then intended) or
  `job.acceptRerunAfterTtl: true` acknowledges it. Without a TTL, Helm removes
  the previous Job itself when the pod template changes, so Jobs do not
  accumulate in a Helm-managed release. `helm template | kubectl apply` and
  Argo CD do not prune the old Job: with those use `job.helmHook`, or a TTL
  together with `job.acceptRerunAfterTtl`.

### 3. Scheduled pipeline (`cronjob`)

```yaml
cronjob:
  enabled: true
  schedule: "0 * * * *"
  timeZone: Etc/UTC
pipelineConfig:
  create: true
  content: |
    version: 1
    # ...
```

`job`/`cronjob` require a `pipelineConfig` (inline `content` or
`existingConfigMap`); the chart fails the render otherwise.

Job and CronJob pods are ephemeral: their working directory
(`serve.persistence.mountPath`) is an `emptyDir` wiped after every run, so a
`state: { type: file }` bookmark or a local output kept there is lost and the
next run starts from scratch. Use a redis / postgres state store, or set
`job.persistence.existingClaim` / `cronjob.persistence.existingClaim` to mount
an existing PVC there.

---

## Serve features

Every file- or flag-backed `faucet serve` feature has its own values block, so
none of them needs `serve.extraArgs`. Each needs an image built with that
feature; the default image (the chart's `appVersion` tag, the published full
image) has all of them.

### File-backed: triggers, schedules, feeds, template sync, policy, connect providers, OTLP

`serve.triggers`, `serve.schedules`, `serve.feeds`, `serve.templatesSync`,
`serve.policy`, `serve.connectProviders` and `serve.otel` share one shape. Give the file in
exactly one way:

| Key | Result |
|---|---|
| `content` | inline YAML (a string, or a mapping rendered as YAML) → a chart-managed ConfigMap; a change rolls the pods |
| `existingConfigMap` | your ConfigMap, which must hold `fileName` |
| `existingSecret` | your Secret, which must hold `fileName` (for a file with credentials in it) |

The file is mounted read-only at `/etc/faucet-<feature>/<fileName>` and the
flag points at it:

| Block | Flag | Mount | Default `fileName` |
|---|---|---|---|
| `serve.triggers` | `--triggers` | `/etc/faucet-triggers/` | `triggers.yaml` |
| `serve.schedules` | `--schedules` | `/etc/faucet-schedules/` | `schedules.yaml` |
| `serve.feeds` | `--feeds` | `/etc/faucet-feeds/` | `feeds.yaml` |
| `serve.templatesSync` | `--templates-sync` | `/etc/faucet-templates-sync/` | `sync.yaml` |
| `serve.policy` | `--policy` | `/etc/faucet-policy/` | `policy.yaml` |
| `serve.connectProviders` | `--connect-providers` | `/etc/faucet-connect-providers/` | `providers.yaml` |
| `serve.otel` | `--otel-config` | `/etc/faucet-serve-otel/` | `otel.yaml` |

```yaml
serve:
  triggers:
    enabled: true
    content:
      version: 1
      triggers:
        - name: sync-hook
          type: webhook
          template: { id: platform-nightly }
          methods: [POST]
  policy:
    enabled: true
    existingSecret: faucet-policy     # key: policy.yaml
```

`serve.policy.store` sets `--policy-store`. With `server` (the default) the
newest approved version in the history store is in force, and the policy file
only seeds an empty store as version 1; a file that later differs is reported
in the console and by `faucet_serve_policy_file_drift`, not applied. Edits need
a persistent `serve.history` (postgres, or sqlite on a volume). With `file` the
file is the policy, re-read on every start and read-only in the console; it
needs `serve.policy.enabled: true`.

Template-sync, connect-provider and OTLP files resolve `${env:VAR}` when the
server loads them, so keep tokens and client secrets in a Secret exposed through
`envFrom` (or `secret.data`) and write `token: "${env:GITHUB_TOKEN}"` in the
file. A trigger's relative `config:` path resolves against
`/etc/faucet-triggers/`; use an absolute path (the `pipelineConfig` mount), an
inline config, or a registered `template:`.

`serve.otel` replaces the server file `otel.logs` renders. With
`otel.logs.enabled`, list `logs` in its `export`; the chart refuses inline
content that would silently stop log shipping. The `otel.logs` buffer bounds
and link template still apply.

### Feeds

A [feed](https://faucet-hq.github.io/faucet-stream/cookbook/feeds/) is a
durable event log senders push into over HTTP; each of its deliveries runs a
pipeline over it. Feeds made in the console or through the API need no chart
value: they live in the run history. `serve.feeds` adds the rest.

```yaml
serve:
  feeds:
    enabled: true                 # a --feeds file (read-only at runtime)
    content:
      version: 1
      feeds:
        - name: orders
          ingest:
            auth: { tokens: managed }
          deliveries:
            - name: archive
              template: { id: orders-archive, version: 3 }
    vaultKey:
      existingSecret: faucet-vault   # sealed payloads, API-made signature secrets
    listen:
      enabled: true               # ingest on its own port, Service and Ingress
      allowedHosts: [ingest.example.com]
      ingress:
        enabled: true
        className: nginx
        hosts:
          - host: ingest.example.com
            paths: [{ path: /, pathType: Prefix }]
```

- **The feeds file** follows the file-backed shape above. A delivery's
  relative `pipeline:` path resolves against `/etc/faucet-feeds/`: use a
  registered `template:`, an absolute path (the `pipelineConfig` mount), or an
  `existingConfigMap` that also holds the pipeline files. Keep a signature
  secret out of the file with `secret: "${env:ORDERS_HMAC_SECRET}"` and an
  `envFrom` Secret.
- **Where events live.** The `default` feed store follows the run history:
  `feeds.db` beside the SQLite history file on the data volume
  (`serve.persistence`), or the history's PostgreSQL database. Nothing is
  written outside the data volume, so the read-only root file system stays.
  `serve.feeds.stores` defines more stores a feed can name
  (`--feed-store NAME=URL`): `url: sqlite:<path>` for a file on the data
  volume, or `existingSecret` + `existingSecretKey` (default `url`) for a
  PostgreSQL URL, which reaches the server through an environment variable
  and never sits in the pod spec.
- **Several replicas.** A SQLite feed store takes one server. With
  `serve.cluster.enabled` the history must be PostgreSQL (so the default feed
  store is too) and every named store must be PostgreSQL; the chart refuses a
  `sqlite:` store there, and the server refuses the same at startup.
- **The ingest listener.** `serve.feeds.listen.enabled` passes
  `--feeds-listen 0.0.0.0:<port>`: the ingest routes and `/healthz` are served
  on their own port and the control API's port serves no ingest route. The
  chart adds the container port, a Service named `<fullname>-feeds` and, with
  `listen.ingress.enabled`, an Ingress that routes only to it. Senders
  authenticate with a feed token or a signature, never a serve token. TLS
  stays with the Ingress.
- **Limits.** `maxRequestBytes`, `requestTimeoutSecs` and
  `maxConcurrentRequests` set the server-wide ingest limits
  (`--feeds-max-request-bytes`, `--feeds-request-timeout-secs`,
  `--feeds-max-concurrent-requests`); `null` keeps the server defaults (64 MiB,
  30 s, 256). `serve.tenantDeliveryMinIntervalSecs` is the shortest gap
  between two runs of a tenant feed's delivery (default 10).
- **The vault key** seals event payloads (`seal: true`, the default for a
  tenant's feed), the signature secret of a feed made through the API and a
  delivery's secret template params. `serve.feeds.vaultKey` supplies it when
  neither `serve.tenants` nor `serve.cluster.vaultKey` does (a server has one
  key).

### Tenants

```yaml
serve:
  history: { backend: postgres, existingSecret: faucet-history }
  tenants:
    enabled: true
    vaultKey:
      existingSecret: faucet-vault        # kubectl create secret generic faucet-vault \
      existingSecretKey: FAUCET_VAULT_KEY #   --from-literal=FAUCET_VAULT_KEY="$(openssl rand -base64 48)"
    previousKeys:                         # after a rotation: keys to open older credentials
      - existingSecret: faucet-vault-2025
```

The vault key reaches the pod as `FAUCET_VAULT_KEY` from your Secret and never
sits in Helm values. Each previous key is read from its Secret into
`FAUCET_VAULT_PREVIOUS_KEY_<n>` and joined into `FAUCET_VAULT_PREVIOUS_KEYS`, so
it stays out of both the pod spec and the process arguments. The render
fails when tenants are enabled without a vault key, or with `memory` history
or `sqlite` history without `serve.persistence` (tenants and their sealed
connections live in the run history, and an emptyDir is lost on restart).
`serve.connectProviders` requires `serve.tenants`.

`serve.tenants.enabled` supplies the vault key and those checks; it is **not**
an on/off switch for tenant management. The tenant routes are part of the
image's `full` feature set and are governed by RBAC (`TenantAdmin` is admin
only) whether or not it is true. To confine access use the `serve.auth` roles.

### Approvals and MCP

```yaml
serve:
  approvals:
    require: [run, template_launch]   # → --require-approval=run,template_launch
    expirySecs: 43200                 # → --approval-expiry-secs (default 86400)
  mcp:
    enabled: true                     # → --mcp (/mcp, same auth + RBAC as /v1)
    allowMutations: true              # → --mcp-allow-mutations
```

Who may approve is the `approvals:` block of the RBAC config
(`serve.auth.rbacConfig`). `template_register` / `template_launch` cannot be
combined with `serve.templatesSync`: the server refuses to start, so the chart
refuses to render.

### Extra volumes

`extraVolumes` / `extraVolumeMounts` (verbatim k8s specs) are added to the
serve, Job and CronJob pods: a CSI secrets-store volume, a CA bundle, a shared
volume an `extraInitContainers` fetcher fills.

### Ingress

- `GET /v1/runs/{id}/logs` is a Server-Sent Events stream and `/mcp` is
  long-lived. `ingress.streamingAnnotations` (merged under
  `ingress.annotations`, where a key you set wins) turns proxy buffering off
  and raises the read/send timeouts to an hour for ingress-nginx. Set the
  equivalent for another controller (on an AWS ALB, raise the idle timeout),
  or `streamingAnnotations: {}` to drop them.
- `GET /v1/connect/callback` is **public** by design: the OAuth provider
  redirects the user's browser there and the single-use `state` is the
  credential. It must be reachable from browsers at each provider's
  `redirect_base`.
- `POST|PUT /v1/triggers/{name}` (webhook triggers) is bearer-authenticated
  like every `/v1` route, so the calling system sends a token.
- `POST /v1/feeds/{name}/events` and `/v1/tenants/{tenant}/feeds/{name}/events`
  (feed ingest) authenticate themselves with a feed token or a signature. To
  expose only them, turn on `serve.feeds.listen` and its own Ingress instead
  of routing this Ingress's host to senders.

### Chaos testing

`scripts/chaos/run.sh` installs this chart on a throwaway kind cluster, clustered
and single-pod, and kills pods and nodes, cuts off the history database, rolls
upgrades and floods it with runs, then reports what held. See
[chaos testing](https://faucet-hq.github.io/faucet-stream/operations/chaos-testing/).

### Render-time checks

The render fails on: a feature block enabled with zero or several file sources;
`tenants` or `cluster` with `memory` history, or with `sqlite` history but no
`serve.persistence`; `tenants` without a vault key; `connectProviders`
without `tenants`; an unknown approval kind, a zero expiry, or template
approvals with template sync; `mcp.allowMutations` without `mcp.enabled`;
`serve.otel` content that drops `logs` while `otel.logs` is on; a feeds file
with `memory` history or with `sqlite` history but no `serve.persistence`; a
feed store named `default`, defined twice, given both or neither of `url` and
`existingSecret`, given a PostgreSQL URL inline, or a `sqlite:` store with
cluster mode or several replicas; `feeds.listen.allowedHosts` or
`feeds.listen.ingress` without `feeds.listen.enabled`. Template sync
or triggers with `memory` history render, with a warning in the install notes.

---

## Deploy everything

[`examples/everything.yaml`](./examples/everything.yaml) turns every serve
feature on: RBAC with approval rules, Postgres history + cluster mode with two
replicas, triggers, schedules, feeds with their own ingest listener, template
sync, a policy, tenants with hosted OAuth connect,
OTLP traces/metrics/logs, approvals, MCP, extra volumes, Ingress with TLS and a
ServiceMonitor. Its header lists the Secrets to create first.

```bash
helm install faucet ./deploy/helm/faucet-stream -f deploy/helm/faucet-stream/examples/everything.yaml
```

Chart tests: `deploy/helm/test-chart.sh` (Helm 4) renders every
`ci/*-values.yaml` and checks the `# expect:` lines in it, checks that every
`ci/fail/*-values.yaml` is refused with its `# expect-error:` message, and
renders the examples. CI runs it on every chart change.

---

## Credentials

Connector secrets (DB passwords, cloud keys) are passed as env, never baked into
the image or config:

```yaml
# Chart-managed Secret (referenced automatically in every pod's envFrom):
secret:
  create: true
  data:
    PGPASSWORD: "s3cr3t"

# …or reference your own:
envFrom:
  - secretRef:
      name: my-existing-credentials
```

Reference them in the pipeline config with faucet's `${env:VAR}` interpolation.

---

## Security defaults

Pods run **non-root (uid 65532), read-only root filesystem, all capabilities
dropped, seccomp RuntimeDefault**. A writable `emptyDir` (or PVC when
`serve.persistence.enabled`) is mounted at `/var/lib/faucet`, plus `/tmp`.
Override via `podSecurityContext` / `securityContext`.

---

## Observability

- `/metrics` (Prometheus, unauthenticated) is always served. Enable scraping
  with `serviceMonitor.enabled=true` (Prometheus Operator) or annotate the
  Service yourself.
- `/healthz` (liveness) and `/readyz` (readiness) back the probes.
- **Log shipping (#806):** `otel.logs.enabled=true` + `otel.logs.endpoint`
  ships every run's log lines over OTLP. For `serve` the chart renders the
  `--otel-config` file into a Secret (`otel.logs.headers` may carry collector
  credentials) and the buffer bounds / link template as env; the
  run-history backend is the buffer, so pair it with `serve.history.backend:
  sqlite` + `serve.persistence.enabled` (or postgres) to survive restarts.
  `job` / `cronjob` pods get a spool volume at `otel.logs.spoolDir`
  (`otel.logs.buffer.persistence.enabled` for a PVC); their pipeline config
  must set `observability.otel.export: [logs]` and
  `observability.logs.spool_dir` to that path. Collector recipes:
  [`deploy/otel/`](../../otel/).

---

## Values reference

The chart's `appVersion` is the faucet-cli version of the release it ships
with (the release PR updates it and CI fails when it drifts), so leaving
`image.tag` empty runs that release's image.

See [`values.yaml`](./values.yaml) — every key is commented. Common ones:

| Key | Default | Purpose |
|---|---|---|
| `image.repository` / `image.tag` | `ghcr.io/faucet-hq/faucet-stream` / appVersion | image to run |
| `connectors.sources` / `.sinks` | `[]` | declared connectors (verified at boot) |
| `connectors.verify.enabled` | `true` | fail pod start if a declared connector is absent |
| `serve.enabled` | `true` | deploy the control plane |
| `serve.auth.mode` | `token` | `token` \| `none` \| `rbac` |
| `serve.history.backend` | `""` | unset: the server default, `$FAUCET_DATA_DIR/history.db` on the data volume; `sqlite` \| `postgres` \| `memory` (any other value fails rendering) |
| `serve.history.url` | `""` | the `--history` URL. Any url but `memory` reaches the pod from a chart-managed Secret, never as a plain env value. With `backend` unset, the backend is read from it (`postgres://`, `postgresql://`, `sqlite:`, `memory`, case-sensitive like the server); any other url fails rendering |
| `serve.history.existingSecret` | `""` | read the URL from your own Secret (key `existingSecretKey`); needs `backend` set, since the chart cannot read the Secret |
| `serve.localOutputs.retentionDays` | `7` | days before local sink output files (jsonl/csv/parquet) are reclaimed; `0` disables the sweep |
| `serve.localOutputs.inFlightGraceSeconds` | `60` | never delete an output touched within this window (guards against unlinking a file a run is writing); `0` disables |
| `serve.tenants.allowInternalHosts` | `[]` | hosts or CIDR networks a tenant's config may reach although they are loopback or private (`FAUCET_SERVE_TENANT_ALLOW_INTERNAL_HOST`); exact hosts and CIDRs, no wildcards. Empty: a tenant's HTTP clients cannot reach the network the server runs in (literal hosts, resolved addresses and redirects) except for the private hosts an operator's template names in its own body; connectors that dial with their own driver are checked at submit time by their literal host and the addresses it resolves to (a name re-pointed afterwards is the residual). A tenant's local files live under `<mountPath>/tenants/<tenant id>`: enable `serve.persistence` (or mount a volume there) if tenants write local files |
| `serve.limits.callbackConcurrency` / `callbackHostConcurrency` | unset | completion callbacks delivered at once (8) and per receiver host (1) |
| `serve.limits.headerReadTimeoutSecs` / `requestBodyIdleTimeoutSecs` / `maxConnections` / `shutdownConnectionGraceSecs` | unset | HTTP listener bounds (`FAUCET_SERVE_HEADER_READ_TIMEOUT_SECS`, `..._REQUEST_BODY_IDLE_TIMEOUT_SECS`, `..._MAX_CONNECTIONS`, `..._SHUTDOWN_CONNECTION_GRACE_SECS`); unset: 15 s, 30 s, 4096, 10 s |
| `serve.limits.requestBodyTotalTimeoutSecs` / `writeTimeoutSecs` / `maxConnectionsPerPeer` | unset | a request body must be complete this long after it started (`FAUCET_SERVE_REQUEST_BODY_TOTAL_TIMEOUT_SECS`, default 300 s), a response write may stall this long before the connection is dropped (`..._WRITE_TIMEOUT_SECS`, 30 s), and one client address may hold this many connections (`..._MAX_CONNECTIONS_PER_PEER`, default half of `maxConnections`, `0` = no cap; behind a proxy every client shares its address, so leave it high or `0`) |
| `serve.maxRunConcurrency` | unset | the most connections or fetches one run may ask for (`FAUCET_SERVE_MAX_RUN_CONCURRENCY`); unset: 1024 |
| `serve.runLogLevel` | `""` | the level per-run logs are captured at: `error`, `warn`, `info`, `debug`, `trace`, `off` (`FAUCET_SERVE_RUN_LOG_LEVEL`); empty: the server's own log level |
| `serve.refuseTriggerLoops` | `false` | refuse to start when the catalog suggests a `dataset_updated` trigger loop (`FAUCET_SERVE_REFUSE_TRIGGER_LOOPS`); default warns and lets the run-time guards enforce |
| `serve.allowListen` | `[]` | where a config submitted over HTTP or MCP may open a listener (a `webhook` source's `listen_addr`): `ADDR:PORT` / `ADDR:FIRST-LAST` entries; `FAUCET_SERVE_ALLOW_LISTEN`. Empty: `127.0.0.1:29100-29199` and `[::1]:29100-29199`; `[none]`: no listener. A non-loopback listener also needs `auth_token` or `signature`. Never for a tenant |
| `serve.allowHostCredentials` | `false` | let a config submitted over HTTP or MCP authenticate with the pod's own identity (its IRSA / workload-identity / managed-identity role, application-default credentials, local credential files); `FAUCET_SERVE_ALLOW_HOST_CREDENTIALS`. Off: a submitted config names its own keys. Never for a tenant. Keep it off when the pod's role reaches anything a caller should not |
| `serve.preview.enabled` | `false` | serve dataset previews of local sink outputs — the console reads a tracked jsonl/csv/parquet file's first rows back over HTTP. Off by default: it exposes file *contents* to anyone with the `LocalOutputRead` scope (viewer and up) |
| `serve.preview.rows` | `500` | rows a preview loads when the request omits `row_count_to_load` (soft cap); `0` = the whole dataset |
| `serve.preview.maxRows` | `5000` | ceiling on one preview's rows (hard cap); a larger request — including `row_count_to_load=all` — is clamped to it. `0` lifts the ceiling, letting one request read an entire output file (still bounded by a 64 MiB response budget and a 30s deadline) |
| `serve.triggers` / `.templatesSync` / `.policy` / `.connectProviders` / `.otel` | disabled | file-backed serve features: `enabled` + one of `content` / `existingConfigMap` / `existingSecret`, and `fileName` (see [Serve features](#serve-features)) |
| `serve.schedules` | disabled | `--schedules` file, same shape |
| `serve.feeds` | disabled | `--feeds` file, same shape (see [Feeds](#feeds)); needs a history that survives a restart |
| `serve.feeds.stores` | `[]` | named feed stores (`--feed-store NAME=URL`): `{name, url}` for `sqlite:<path>`, `{name, existingSecret, existingSecretKey}` for a PostgreSQL URL from a Secret |
| `serve.feeds.vaultKey.existingSecret` | `""` | vault key (`FAUCET_VAULT_KEY`) for sealed feed payloads and secrets, when tenants or the cluster vault key do not set one |
| `serve.feeds.maxRequestBytes` / `.requestTimeoutSecs` / `.maxConcurrentRequests` | `null` | server-wide ingest limits; `null` = server defaults (64 MiB, 30 s, 256) |
| `serve.feeds.listen.enabled` | `false` | `--feeds-listen`: ingest routes on their own port (`listen.port`, default `8081`) with a `<fullname>-feeds` Service (`listen.service`) |
| `serve.feeds.listen.allowedHosts` | `[]` | `--feeds-allowed-host`; empty = any host |
| `serve.feeds.listen.ingress` | disabled | an Ingress for the ingest Service only: `enabled`, `className`, `annotations`, `hosts`, `tls` |
| `serve.tenantDeliveryMinIntervalSecs` | `10` | `--tenant-delivery-min-interval-secs` |
| `serve.metrics.idleTimeoutSecs` | `86400` | `--metrics-idle-timeout-secs`: counter and histogram series idle this long leave `/metrics` until emitted again; gauges never expire; `0` keeps every series |
| `serve.policy.store` | `server` | `--policy-store`: `server` keeps approved versions in the history store (the file only seeds an empty store); `file` makes the file the policy, read-only in the console (needs `serve.policy.enabled`) |
| `serve.cluster.vaultKey.existingSecret` | `""` | vault key (`FAUCET_VAULT_KEY`) that seals clustered template runs' `secret: true` params; `cluster.previousKeys` open values sealed under an earlier key |
| `serve.tenants.enabled` | `false` | tenants; needs `vaultKey.existingSecret` (+ `existingSecretKey`, default `FAUCET_VAULT_KEY`) and persistent history |
| `serve.tenants.previousKeys` | `[]` | `{existingSecret, existingSecretKey}` entries → `FAUCET_VAULT_PREVIOUS_KEYS` |
| `serve.approvals.require` | `[]` | change kinds needing approval: `run`, `template_register`, `template_launch`, `template_delete`, `template_deprecate`, `schedule`, `feed` |
| `serve.approvals.expirySecs` | `null` | `--approval-expiry-secs` (server default 86400) |
| `serve.mcp.enabled` / `.allowMutations` | `false` / `false` | `/mcp` endpoint / its mutating tools |
| `serve.allowedHosts` | `[]` | `--allowed-host`: host names the server answers; a request naming another `Host` is refused |
| `serve.allowedOrigins` | `[]` | `--allowed-origin`: extra browser origins that may send state-changing requests |
| `serve.autoscaling.enabled` | `false` | HPA on the Deployment |
| `serve.persistence.enabled` | `true` | PVC for the data dir (the default SQLite history, bookmarks); `false` = emptyDir. With several replicas the claim is created only when `accessModes` lists `ReadWriteMany`; otherwise each pod gets an emptyDir |
| `serve.strategy` | `{}` | Deployment update strategy; empty = `Recreate` for one non-clustered replica, else `RollingUpdate` |
| `serve.startupProbe` | `/healthz`, 10 s | holds liveness / readiness until the listener opens; `failureThreshold: null` = computed from the sync origins (see Upgrades above); `null` drops the probe |
| `pipelineConfig.serveDefault` | `null` | pass the pipeline file as serve `--default-config`: `null` = for a chart-owned file only, `true` also for `existingConfigMap` (which must hold `fileName`), `false` never |
| `job.ttlSecondsAfterFinished` | `null` | TTL of the finished Job; needs `job.helmHook` or `job.acceptRerunAfterTtl: true` |
| `job.enabled` | `false` | one-shot `faucet run` |
| `cronjob.enabled` | `false` | scheduled `faucet run` |
| `cronjob.schedule` | `0 * * * *` | cron expression |
| `job.persistence.existingClaim` / `cronjob.persistence.existingClaim` | `""` | PVC for the run pod's working directory (`emptyDir` otherwise) |
| `pipelineConfig.create` | `false` | render pipeline config into a ConfigMap |
| `serviceMonitor.enabled` | `false` | Prometheus Operator scrape |
| `otel.logs.enabled` | `false` | ship run logs over OTLP (needs an `otel` image) |
| `otel.logs.endpoint` / `.protocol` | `""` / `grpc` | the OTLP collector |
| `otel.logs.retentionSeconds` / `.maxAgeSeconds` / `.maxBytes` | `86400` / `604800` / `1073741824` | buffer retention after delivery and bounds before it |
| `otel.logs.linkTemplate` | `""` | console **View logs** link (`{run_id}` …) |
| `otel.logs.buffer.persistence.enabled` | `false` | PVC for the job / cronjob spool (`emptyDir` otherwise) |
| `ingress.enabled` | `false` | expose serve via Ingress |
| `ingress.streamingAnnotations` | ingress-nginx buffering off + 3600s timeouts | merged under `ingress.annotations` for the SSE log stream and `/mcp` |
| `extraVolumes` / `extraVolumeMounts` | `[]` | added to the serve, Job and CronJob pods |

---

## Uninstall

```bash
helm uninstall faucet
```

The history PVC (`serve.persistence`) and a generated auth-token Secret carry
`helm.sh/resource-policy: keep` and survive uninstall — delete them manually if
you want a clean slate.

## Upgrade notes

- **Chart 0.3.0 (#1168): the one-shot Job is replaced once.** The Job's pod template now carries a checksum of a chart-owned `pipelineConfig` (and gains `extraInitContainers`, the `secretFiles` volume and, for a data mount other than `/var/lib/faucet`, a `workingDir`), so the first `helm upgrade` to this chart renames the Job for installs that use any of those and **runs it once more**. Installs with none of them keep their Job name. `job.ttlSecondsAfterFinished` now defaults to unset (it was 3600) and a TTL needs `job.helmHook` or `job.acceptRerunAfterTtl: true`: a values file that pins a TTL without either fails to render. Single, non-clustered `serve` replicas now roll with `Recreate` (a short gap instead of two live servers; set `serve.strategy` for the old behaviour). `serve` gets a startup probe. CronJob, Job, the `-feeds` Service and serve-file ConfigMap names are shortened only when they exceeded the Kubernetes limit (a serve-file ConfigMap keeps its earlier name, cut at 63 characters, unless that cut made two of them identical; PVC, Secrets and other ConfigMaps are never renamed). An explicit `maxUnavailable: 0` on the PodDisruptionBudget (and `startingDeadlineSeconds: 0` on the CronJob) is now rendered instead of ignored; a SQLite file outside the data volume no longer counts as durable history, and the render refuses it where tenants or feeds need durability.

- **`serve.terminationGracePeriodSeconds` floor (#1168).** `faucet serve` now waits for in-flight rollback, verify-repair and DLQ-replay operations at shutdown (`--shutdown-inline-grace-secs`, default 30 s), so the default period is **168** (was 130). The chart refuses a period below the sum of the shutdown windows plus 78 s (`serve.shutdownGraceSecs` + `serve.shutdownInlineGraceSecs` + 78, or the same flags in `serve.extraArgs`) and prints the arithmetic. A values file that pins `130` or lower fails to render on `helm upgrade` until you raise it to at least 168 or lower the windows.


## Ingress paths and pod restarts

- `ingress.exposeOperationalPaths` (default `true`): with `false`, each host
  publishes only `/v1`, `/mcp`, `/assets` (Prefix) and `/` (Exact, the console
  page); the host's own `paths` are not used. `/healthz`, `/readyz` and
  `/metrics` are unauthenticated, so a default install that forwards `/` exposes
  them (NOTES.txt warns). Probes and scrapes use the Service, not the Ingress.
- The `checksum/*` pod annotations digest the rendered ConfigMaps and Secrets,
  salted per release, and ignore the chart and app version labels: a chart-only
  upgrade does not restart serve pods. The first upgrade to this chart version
  changes every annotation once (one rolling restart).
