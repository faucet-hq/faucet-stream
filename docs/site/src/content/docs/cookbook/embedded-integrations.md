---
title: "Embedded integrations (multi-tenant)"
description: "A product that syncs its customers' data — \"connect your CRM\", \"sync your warehouse\" — needs one engine running the same pipeline for many customers, each with their own…"
---

A product that syncs *its customers'* data — "connect your CRM", "sync your
warehouse" — needs one engine running the same pipeline for many customers,
each with their own credentials, bookmarks and destination. `faucet serve`
does that with **tenants**:

- A tenant owns **connections**: credentials sealed with AES-256-GCM under the
  server's vault key, stored by the API or created through a hosted OAuth
  connect flow.
- A run started **for a tenant** resolves `auth: { ref }` against that
  tenant's connections, binds `${tenant.*}` tokens, keeps its state under the
  tenant, and is held to the tenant's limits.
- A principal can be **confined to one tenant**, so the product's backend can
  hold a per-customer token.
- A template can be **fanned out** across every tenant, on demand or on a cron
  schedule.

Build with the `tenants` feature (included in `full`):

```bash
cargo install faucet-cli --features "tenants,serve-history-sqlite,schedule"
```

## Start a server with a vault key

```bash
export FAUCET_VAULT_KEY="$(openssl rand -hex 32)"   # from your secrets manager in production
faucet serve --auth-config auth.yaml --history sqlite:./faucet.db \
  --connect-providers providers.yaml
```

The key must be at least 32 bytes (the server refuses a shorter one), and every
sealed connection is bound to its tenant and name: a sealed row copied onto
another tenant's record fails to open rather than lending that tenant the
credentials. A key passed with `--vault-previous-key` only opens existing rows,
so rotating away from an old (even short) key works.

The vault key seals every stored credential; without it the server refuses to
store or open connections (`503`). To rotate, start with the new key and pass
the old one as `--vault-previous-key` (or in `FAUCET_VAULT_PREVIOUS_KEYS`,
comma-separated, which keeps it out of the process arguments) until every
connection has been re-stored. Keep the history database and the key apart: the database alone
holds only ciphertext.

## Tenants

```bash
curl -X POST localhost:8080/v1/tenants -H "Authorization: Bearer $ADMIN" \
  -H 'content-type: application/json' -d '{
    "id": "acme",
    "name": "Acme Corp",
    "labels": {"region": "eu"},
    "limits": {"max_concurrent_runs": 2, "max_records_per_run": 5000000},
    "notifications": [
      {"name": "acme-ops", "on": ["connection_needs_reauth"],
       "channel": {"type": "webhook", "config": {"url": "https://product.example/hooks/faucet"}}}
    ]
  }'
```

| Field | Meaning |
|---|---|
| `id` | A slug: `^[a-z0-9][a-z0-9_-]{0,62}$`. The first segment of the tenant's state keys. |
| `name`, `labels` | What `${tenant.name}` and `${tenant.labels.<key>}` read. |
| `limits.max_concurrent_runs` | Runs queued or running at once — a tenant's DLQ replay counts while it runs; the next submission (or replay) is a `429`. In a cluster the count is re-checked against the shared history once the run is recorded, so two instances admitting the last slot at once both back out (`429`, retry) rather than exceed it. |
| `limits.max_schedules` | [Schedules](/faucet-stream/cookbook/schedules/) the tenant's own principal may own, paused ones included; the next create is a `422`. Unset = no limit. |
| `limits.max_feeds` | [Feeds](/faucet-stream/cookbook/feeds/#tenants) the tenant may have; the next create is a `422`. Unset = no limit. |
| `limits.max_feed_events_per_sec` | Events a second the tenant's feeds accept together, per server; past it senders get `429` with `Retry-After`. |
| `limits.max_feed_bytes` | Bytes the tenant's feeds may hold together in one feed store, **including delivered events kept for replay** (`retention.max_age`); past it they refuse new events (`503 full`, feed status `over_quota`) until retention removes old events. Lower `retention.max_age` to free room sooner. |
| `limits.max_records_per_run`, `max_bytes_per_run`, `max_duration_secs` | Joined into every run's [budget](/faucet-stream/cookbook/usage/#run-budgets), which covers all the run's rows, streams and shards: a noisy tenant stops at the page boundary. |
| `notifications` | The config `notifications:` shape, for tenant-level events (`connection_needs_reauth`). A channel URL that is a private or loopback host, or a name that resolves to one, is refused on create and update (`400`) unless `--tenant-allow-internal-host` lists it, and is held to the same refusal when the notification is sent. Webhook URLs, routing keys and HMAC secrets are credentials: the list is sealed under the vault key (a non-empty list needs `--vault-key`), and responses show every value under a rule's `channel.config` as `***`. A list stored in clear by an earlier release is sealed when the server starts with a vault key; on a server that cannot open a sealed list the response carries `notifications_error` and the list reads as empty. |

`PATCH /v1/tenants/{tenant}` updates any field; `{"suspended": true}` refuses
the tenant's runs (`409`) until it is resumed.

## Connections

A connection is an [`auth:` catalog](/faucet-stream/cookbook/auth/) entry that belongs to a
tenant — the same `{ type, config }` shape:

```bash
curl -X POST localhost:8080/v1/tenants/acme/connections -H "Authorization: Bearer $OPERATOR" \
  -H 'content-type: application/json' -d '{
    "name": "crm",
    "provider": {"type": "oauth2_refresh", "config": {
      "token_url": "https://idp.example/oauth/token",
      "client_id": "…", "client_secret": "…", "refresh_token": "…"}}
  }'
```

`GET` returns names, types and status — never the credentials. Resolved
credentials are registered with the redaction registry, so they never reach a
log line or an error body. `PUT …/connections/{name}` replaces one (that is how
a tenant reconnects), `DELETE` removes it.

**Limits.** A credential value (under a key such as `token`, `secret`, `password`,
`api_key`, `private_key`, `client_secret`, `refresh_token`) must be at
least 8 characters: a shorter one cannot be redacted without rewriting ordinary
words in every message, so it is refused with `422` (a connection stored before
this limit keeps working, with one warning in the log and a count in
`faucet_serve_tenant_short_credentials_total`). A connection holds at
most 32 credential values and a 16 KiB spec, a tenant at most 100 connections
and 4,096 distinct credential values across them, 65,536 across the whole
server (`503` "credential capacity" when full). The values a connection holds are redacted while it exists and
released when it is deleted or replaced (once that tenant has no run in
flight, so a running pipeline's credential stays redacted) or its tenant is
deleted; a value two
connections share stays redacted until both are gone. Keys that name where a
credential is (`*_path`, `*_url`, `*_field`, `*_name`) are not credentials.

**Refresh-token rotation.** An `oauth2_refresh` connection writes every
rotated refresh token back into its sealed record, so the next run — on any
cluster instance — presents the current one.

**Re-authorization.** When the provider rejects the grant (`401`, or `400`
with `invalid_grant`) the connection is marked `needs_reauth` with the reason,
a `connection_needs_reauth` notification goes out through the tenant's
`notifications:`, and `connection.needs_reauth` is audited. Runs that
reference the connection are refused with a `409` until it is reconnected;
the tenant's other connections keep working.

## Hosted OAuth connect

Declare the providers your product offers once per deployment:

```yaml
# providers.yaml
version: 1
providers:
  - name: crm
    authorize_url: https://idp.example/oauth/authorize
    token_url: https://idp.example/oauth/token
    client_id: ${env:CRM_CLIENT_ID}
    client_secret: ${env:CRM_CLIENT_SECRET}
    scopes: [read, offline_access]
    extra_authorize_params: { prompt: consent }
    redirect_base: https://faucet.example.com        # this server's public URL
    allowed_redirects: [https://app.example.com/integrations]
```

Register `https://faucet.example.com/v1/connect/callback` as the redirect URI
with the provider. Then, from your product's **backend**:

```bash
curl -X POST localhost:8080/v1/tenants/acme/connect/crm -H "Authorization: Bearer $OPERATOR" \
  -H 'content-type: application/json' \
  -d '{"connection": "crm", "redirect": "https://app.example.com/integrations/done"}'
# → {"authorize_url": "https://idp.example/oauth/authorize?…", "expires_at": "…"}
```

Send the user's browser to `authorize_url`. The provider redirects to
`/v1/connect/callback`, which exchanges the code (PKCE `S256`), stores the
grant as an `oauth2_refresh` connection, and redirects to your `redirect` with
`?connection=crm&status=ok` — or `status=error&error=<code>` (`expired`,
`missing_code`, `exchange_failed`, `store_unavailable`,
`connection_changed`, or the provider's own code such as `access_denied`). A
provider error code is passed on when it is 1–64 characters of
`[A-Za-z0-9_.-]`; anything else arrives as `provider_error`. A callback
writes only over the connection its flow started from: if the connection was
deleted or replaced, or the tenant was deleted, while the user was at the
provider, nothing is stored and the redirect carries
`error=connection_changed` — start the flow again. A change made before the
callback arrives is caught before the code is exchanged, so no grant is
issued for it. A token rotation by a running pipeline in the meantime does
not count as a change.
The `state` parameter is random,
single-use and valid for ten minutes, and carries an HMAC tag under a key derived
from the vault key (a flow started before an upgrade to this tag is refused at the
callback: start it again); a `redirect` outside `allowed_redirects`
is refused, so the callback is never an open redirector. The start call is a
bearer-authenticated `POST` precisely so a bearer token never travels in a
browser URL.

## Running for a tenant

Write the pipeline once, against connection names and `${tenant.*}`:

```yaml
version: 1
kind: pipeline
name: crm-contacts
pipeline:
  source:
    type: rest
    config:
      base_url: https://api.crm.example
      path: /v1/contacts
      records_path: "$.results[*]"
      auth: { ref: crm }                      # the tenant's connection
  sink:
    type: bigquery
    config:
      project_id: product-warehouse
      dataset_id: "tenant_${tenant.id}"        # one dataset per tenant
      table_id: contacts
      auth: { type: application_default }
  state:
    type: postgres
    config: { url: "${env:STATE_URL}" }
```

Register it as a [template](/faucet-stream/cookbook/templates/), then run it for a tenant:

```bash
curl -X POST localhost:8080/v1/tenants/acme/templates/crm-contacts/runs \
  -H "Authorization: Bearer $OPERATOR" -H 'content-type: application/json' -d '{}'
```

(`POST /v1/tenants/{tenant}/runs` takes a whole config instead.) The run:

- resolves `auth: { ref: crm }` against Acme's connections first (a
  connection shadows a config `auth:` entry of the same name); a reference
  to a connection the tenant does not have is a `409`;
- binds `${tenant.id}`, `${tenant.name}` (the id when unnamed) and
  `${tenant.labels.<key>}` anywhere in the document, as literal text (a value
  is never read as another `${…}` directive); in a SQL source's query and in a
  `table` / `table_name` / `collection` / `index` / `schema` / `dataset` field
  the value must be a plain identifier (letters, digits, `_`, `.`, `-`, `$`),
  otherwise the run is refused (so a name with a space cannot sit inside a
  quoted SQL literal either). A matrix row or node that picks its source by
  `ref` is classified by that template's connector; only a spec whose kind
  cannot be told treats every `query` / `sql` field as SQL;
- keeps its bookmarks at `acme::crm-contacts::<row>` (and its SLA, profiling
  and rollback markers beside them), so tenants never share a bookmark;
- carries `tenant` on its run record, usage records, audit entries and change
  requests — `GET /v1/runs?tenant=acme`, `GET /v1/usage?by=tenant`.

A `${tenant.*}` token in a run not started for a tenant is refused rather
than handed to a connector as literal text.

## Fan-out

Run a template once per tenant:

```bash
curl -X POST localhost:8080/v1/templates/crm-contacts/fanout \
  -H "Authorization: Bearer $OPERATOR" -H 'content-type: application/json' \
  -d '{"tenants": "all", "fanout_concurrency": 8}'
```

`tenants` is `"all"` (every tenant that is not suspended) or a list.
`fanout_concurrency` caps the submissions in flight (default 4); `concurrency`
is the trigger body's own field and caps each run's connectors. Each
tenant runs as itself; the response has one entry per tenant —
`submitted` (with `run_id`), `pending_approval`, `skipped` (a missing or
revoked connection, a suspended tenant, a tenant at its limit — with the
reason) or `failed` (including an `idempotency_key` reused with a different
body). An `idempotency_key` is suffixed `:<tenant>`, and every run carries a
`fanout` label with the fan-out's id — derived from the key when one is given,
so retrying a keyed fan-out after a lost response answers with the same
`fanout_id` and every tenant's original `run_id`.

A fan-out body is a trigger body, so it takes a `selection` too — every tenant
runs the same subset of the template's streams:

```bash
curl -X POST localhost:8080/v1/templates/crm-contacts/fanout \
  -H "Authorization: Bearer $OPERATOR" -H 'content-type: application/json' \
  -d '{"tenants": ["acme", "globex"], "selection": {"select": ["contacts"]}}'
```

An embedding product that lets each tenant pick which objects to sync sends
that tenant's choice with its own run (`POST /v1/tenants/{t}/templates/{id}/runs`
with a `selection`), and lists the choices from `GET /v1/templates/{id}/rows`
([Running a subset of streams](/faucet-stream/cookbook/templates/#running-a-subset-of-streams)).

On a schedule, create a [schedule](/faucet-stream/cookbook/schedules/) with `tenants: all`
(operators only):

```bash
curl -X POST $FAUCET/v1/schedules -H "Authorization: Bearer $OP_TOKEN" \
  -H 'Content-Type: application/json' -d '{
    "name": "nightly-crm", "cron": "0 2 * * *", "timezone": "Europe/Berlin",
    "template": {"id": "crm-contacts"}, "tenants": "all"}'
```

Each tick submits one run per tenant, keyed `sched:nightly-crm:<tick>:<tenant>`,
so every replica sharing the run history lets exactly one run through per
tick and tenant. A tenant's own backend can also create schedules for its
tenant (never a fan-out), up to its `max_schedules` limit and no more often
than `--tenant-schedule-min-interval-secs` (default and minimum 300) allows; every tick
is admitted against the tenant's run limits like any other run.

## Tenant-scoped principals

Give each customer's backend its own token, confined to its tenant:

```yaml
# auth.yaml
principals:
  - { name: admin, token: "${env:ADMIN_TOKEN}", role: admin }
  - { name: acme-backend, token: "${env:ACME_TOKEN}", role: operator, tenant: acme }
```

`acme-backend` reaches `/v1/tenants/acme/…`, its own runs, change requests and
usage (lists are filtered), template reads and the schema catalog. Another
tenant's run or route is a `404` — existence does not leak — and every global
administrative route (tenant CRUD, template admin, audit, reload, fan-out) is a
`403`. It runs **registered templates only** —
`POST /v1/tenants/acme/templates/{id}/runs` — and a config of its own
(`POST /v1/runs`, `POST /v1/tenants/acme/runs`, `POST /v1/changes`) is a `403`:
a submitted config resolves `${env:}` / `${file:}` / secret references and
builds connectors on the server, which only the server's operator may do. Your
admin registers the pipelines; each customer's backend triggers them.

Idempotency keys are scoped to the tenant, so `nightly-2026-10-01` sent for two
tenants starts two runs, and a key never reveals another tenant's run.

## Tenant policies

A tenant can add its own [data-flow policy](/faucet-stream/cookbook/policies/#tenant-policies) on
top of the server's: classifications and rules for its data, enforced on its
runs only. It is add-only — it never removes or loosens a server rule — and
every change is a `tenant_policy_update` change request that another admin of
the tenant, or a server admin, approves:

```bash
curl -s -X POST localhost:8080/v1/tenants/acme/policy -H "Authorization: Bearer $ACME_ADMIN" \
  -H 'Content-Type: application/json' \
  -d "$(jq -Rs '{policy: ., reason: "Keep contract values internal", base_version: null}' acme-policy.yaml)"
```

`GET /v1/tenants/acme/policy` shows the server rules that apply to acme beside
its own; its refusals are under `GET /v1/policy/refusals` with the layer that
refused each.

## Deleting a tenant

```bash
curl -X DELETE localhost:8080/v1/tenants/acme -H "Authorization: Bearer $ADMIN"
# → {"runs": 42, "usage_records": 42, "change_requests": 1, "state_keys_deleted": 3,
#    "catalog_datasets": 2, "catalog_edges": 1, "catalog_config_snapshots": 1,
#    "policy_versions": 2}
```

Deletes the tenant's run records, usage records, change requests, its policy
versions, its
Data Movement Catalog rows (a tenant run records its datasets, lineage and
config snapshot under the `<tenant>::<pipeline>` name, like its state keys;
a dataset another pipeline also reads or writes is kept), every
state key its runs used (recorded before a run writes it, once per state store
it lives in, with its store spec sealed under the vault key — a run whose key
cannot be recorded is refused) and their markers, its connections and pending
connect sessions, and its [feeds](/faucet-stream/cookbook/feeds/) with their
tokens, events and positions (`feeds` in the report). It is refused while a run is queued or running. Destination
data is never touched — faucet does not own it. A key the server could not
record safely (no vault key, a state store with credentials in its spec) is
listed under `state_keys_not_deleted` instead. A delete that fails part-way
can be retried: run records are removed last, so a retry still finds their
logs and catalog entries.

## The console

The web console has a **Tenants** page — tenants with their limits,
connections and their status, a **Connect** button per provider, a form for
stored credentials, suspend and delete — and a tenant switcher in the top bar
that scopes Runs, Usage and Changes. A tenant-scoped principal is pinned to
its tenant.

## Metrics

Every metric of a tenant's run carries `pipeline="<tenant>::<name>"` (the
tenant's state-key namespace), so tenants whose configs share a name do not
share series. Notifications, usage records and run history keep the plain name;
they are already scoped to the tenant.

| Metric | Meaning |
|---|---|
| `faucet_serve_tenant_runs_total{tenant,outcome}` | Finished tenant runs. |
| `faucet_serve_tenant_limit_rejections_total{tenant,limit}` | Runs refused by `max_concurrent_runs` or a suspension. |
| `faucet_serve_connections{status}` | Connections by `active` / `needs_reauth`. |
| `faucet_serve_connect_flows_total{provider,outcome}` | Connect flows `started` / `completed` / `failed` / `superseded` (the connection or tenant changed during the flow; nothing was stored). |
