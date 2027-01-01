---
title: "Event-driven triggers (faucet serve)"
description: "faucet serve --triggers loads a static triggers file at startup and spawns long-lived watcher tasks. When a watcher fires, it enqueues a run through the same runner::submit…"
---

`faucet serve --triggers <file>` loads a static triggers file at startup and
spawns long-lived watcher tasks. When a watcher fires, it enqueues a run
through the same `runner::submit` pipeline as a normal `POST /v1/runs`,
inheriting the full queue/semaphore/idempotency/history machinery.

Requires the `triggers` Cargo feature (included in `full`):

```bash
cargo install faucet-cli --features triggers                   # framework + webhook only
cargo install faucet-cli --features "triggers,triggers-object-store"   # + S3/GCS
cargo install faucet-cli --features "triggers,triggers-redis"          # + Redis queue-depth
cargo install faucet-cli --features full                               # everything
```

A trigger starts a run when something happens. To receive and keep the events
a system pushes over HTTP, use a [feed](/faucet-stream/cookbook/feeds/)
instead: its senders have their own credentials and its events are stored
before they are acknowledged.

## Triggers file grammar

```yaml
version: 1          # required; must be 1
triggers:
  - name: <string>          # unique; used in metrics, idempotency keys, webhook path
    enabled: true           # optional; default true — set false to disable without deleting
    config: <path|inline>   # pipeline config: a file path string OR an inline pipeline doc
    template:               # …or a registered template instead of `config` (exactly one)
      id: <template id>
      version: stable       # optional: a number or a channel
      params: {}            # optional; string values may use ${trigger.*}
      sink: <sink template> # optional: for a source template
      overlay: <overlay id> # optional deployment overlay
      allow_untested: false # optional: run a pinned version whose tests are not passing (#856)
    tenants: all            # optional: `all` or [tenant ids] — one run per tenant
    run:                    # optional run-shaping
      name: <template>      # run name; supports {name}, {object_key}, {bucket}, etc.
      labels: {}            # static labels merged with the auto-derived trigger labels
      timeout_secs: null    # per-run timeout in seconds
      selection: null       # optional: run only some rows / streams (see below)
      pool: null            # optional: execution pool for the fired runs (#957); wins over the config's `pool:`
    type: <trigger type>    # required; one of object_arrival, webhook, queue_depth, dataset_updated
    # … type-specific fields below
```

The `config:` field accepts either a **path string** (resolved **relative to the
triggers file**, not the process CWD) or an **inline pipeline document**
(`{ pipeline: … }`). `template:` runs a registered
[template](/faucet-stream/cookbook/templates/) instead (needs the `templates` feature).
A trigger pinned to a version that holds no label and whose tests are not
passing needs `allow_untested: true`; each such run is labelled and audited, the
server logs a warning naming the trigger when the file loads, and
`allow_untested` together with `tenants:` is refused (see
[Runs follow labels](/faucet-stream/cookbook/templates/#runs-follow-labels)).
`tenants:` fans each fire out to one run per tenant, each run **as** that
tenant — its connections, `${tenant.*}` values, state namespace and limits
([embedded integrations](/faucet-stream/cookbook/embedded-integrations/); needs the
`tenants` feature). Each tenant's idempotency key is the trigger's key
suffixed `:<tenant>`; a tenant that is suspended, at its limit, or missing a
connection is skipped and logged. A tenant whose run is refused for a reason a
retry cannot fix (a missing `${tenant.labels.*}` label, a config that fails
validation) is reported for that tenant only — a WARN log,
`faucet_serve_trigger_tenant_failures_total` and a `run_failure` event through
the tenant's own `notifications:` — and the fire still counts for every other
tenant. Only a transient failure (the run
history unavailable, a full queue) retries the whole fire.

The triggers file is **validated strictly at load time**: an unknown or
misspelled field on a trigger entry (e.g. `debounce_sec` for `debounce_secs`) or
inside its nested `store:` / `queue:` block fails fast with an error naming the
field and the trigger, rather than being silently dropped. Keys inside an inline
`config:` pipeline document are validated by the pipeline loader, not here.

## Trigger types

### `object_arrival`

Polls an object store (S3 or GCS) for new objects under a prefix.

Requires the `triggers-object-store` Cargo feature.

```yaml
type: object_arrival
store:
  type: s3                  # s3 | gcs
  bucket: my-bucket         # required
  prefix: incoming/         # key prefix to watch (optional; defaults to root)
  region: us-east-1         # S3 only (optional)
  endpoint: null            # S3 only — override endpoint URL for S3-compatible stores
poll_interval_secs: 30      # how often to list the prefix (default 30)
mode: per_object            # per_object (one run per new object) | batch (one run for all new objects)
start_at: now               # now (only objects after the first startup) | beginning (all objects, incl. existing)
lookback_secs: 86400        # how far behind the newest fired object a late-listed one still fires (default 24h)
poll_timeout_secs: null     # optional limit on one whole poll (default: none — see below)
max_objects_per_poll: null  # most new objects one poll holds (default 10,000 per_object, 1,000,000 batch)
```

With `start_at: now` the watcher stores where it starts before it fires
anything: until that write lands, each poll fails and retries it (the start
stays the moment the server first started the watcher), so a restart never
takes a later start and skips objects that arrived in between.

An object is fired once, identified by its key, ETag and last-modified time
(a rewritten object fires again). Object stores list an object only once it is
complete, stamped with when it started — a multipart upload — or an earlier
write time, so it can appear after newer objects already fired; any object
last modified within `lookback_secs` of the newest fired one is still fired. A
late `batch` gets its own idempotency key, so it is not taken for the earlier
batch that shares its newest time.

Every poll lists the whole prefix — object stores have no "changed since"
listing — so its request cost grows with the number of objects under it; only
objects not yet fired are kept in memory. Point the trigger at a landing prefix
that is cleaned up or archived, and size `poll_interval_secs` to its listing
cost.

A large prefix may take minutes to list; that is not cut off early. Each wait
for the next listing page is bounded by `max(poll_interval_secs, 60)` seconds,
and the whole listing by `max(poll_interval_secs, 60, 600)` seconds: a store
that stops answering, or keeps handing out pages, fails the poll (the watcher
backs off and, after three failures in a row, reports unhealthy) rather than
freezing it. A store that hands back a continuation token it already gave
(a pagination fault) fails the listing at once with the cursor unchanged. Set
`poll_timeout_secs` to bound the whole poll — listing plus firing — yourself;
raise it if a prefix legitimately takes longer than ten minutes to list.

One poll holds at most `max_objects_per_poll` new objects in memory. In
`per_object` mode a larger backlog fires the oldest that many and the following
polls find the rest, oldest first (counted in
`faucet_serve_trigger_listing_capped_total`). In `batch` mode one run covers
every new object, so a batch is never split: a poll that finds more than the
limit fails with an error naming it, until you raise it or switch to
`per_object`.

On a cluster, an object fire is keyed by bucket, key, last-modified time **and
ETag**, and a batch by its newest time and a digest of its members, so two
rewrites of one object in the same timestamp tick, or two different batches
with the same newest time, are distinct runs. The new keys apply once every
live member supports them (during a rolling upgrade the older shape is used).

A key the object-store client cannot read as a path (an empty, `.` or `..`
segment, or a control character, such as `in//x.csv`) does not stop the
prefix: the listing narrows to that key, skips it with a warning naming it
(counted in `faucet_serve_trigger_errors_total`), and resumes right after it,
so every other object still fires.

**`${trigger.*}` tokens injected into the run config:**

Tokens are substituted inside each string value of the parsed config, with the
raw value: `bucket: "${trigger.bucket}"`, `prefix: in/${trigger.object_key}`
and `bucket: ${trigger.bucket}` all yield a plain string, and a value holding
`:`, quotes or newlines stays inside its scalar. A whole-value token is always a
string (`size: ${trigger.size}` gives `"42"`). Mapping keys are not substituted.

A token spliced into a longer string is plain text of that string — never a
bound SQL parameter or an escaped path. A value the event's sender chooses (a
webhook body, query value or header, an object key) is checked against where it
lands:

- spliced into a longer string: no `..` path segment and no control character;
  as a whole value: no `..` path segment when the field names a path or URL
  (a body used whole as data may hold one);
- spliced into a SQL statement (a field the connector's schema marks as SQL,
  such as a SQL source's `query`) or into free text (a string with spaces or
  quotes around the token): no quote (`'`, `"`, `` ` ``), `;` or backslash. A
  path, URL or name (`in/${trigger.object_key}`,
  `s3://bucket/${trigger.object_key}`) may hold them;
- spliced unquoted into SQL text (`WHERE id = ${trigger.query.id}`): a number
  only (`42`, `-4.5`), the rule `${param.*}` follows. Quote the token
  (`WHERE id = '${trigger.query.id}'`) to splice text;
- spliced into an `http://` / `https://` URL: no `?`, `#`, `&`, whitespace or
  `..` segment, so a value cannot add a query parameter or a fragment;
- inside a URL's host (`https://${trigger.header.x-region}.api.example`): host
  name characters only (letters, digits, `.`, `-`);
- values next to each other, or next to text the config writes, may not
  combine into an interpolation directive (`${env:…}`, `${file:…}`): a value
  `$` beside a value `{env:HOME}` is refused;
- as the whole of a SQL field: refused — a sender never supplies a whole
  statement. A GraphQL `query` or a search or document-store `filter` is not
  SQL and takes a whole value. Outside any connector or transform the trigger
  can name, a whole `query`, `sql`, `statement`, `where` or `filter` value is
  refused;
- a URL, or an absolute path that starts the value, must be one the server's
  caller reference policy allows (`--allow-url-host`, `--allow-url-scheme`,
  `--allow-path-root`, and never the system trees or the server's credential
  files).

The trigger's config is the operator's and loads as the server's own, but
every value that holds sender text is then held to the caller reference policy
where it lands, read with that field's grammar: a `brokers` list, an ADO.NET or
Azure Storage connection string, an annotated option key, an absolute URL, an
`auth:` provider endpoint. A scalar that holds any sender text is judged whole,
operator text included, because a fragment can change what the rest means
(a later `key=` in a connection string wins). A sender value placed in a
`params:` default is followed to every `${param.NAME}` that uses it. A refusal
names the field and the token (`${trigger.header.x-brokers}`), shows only the
sender's text, and is audited as `policy.denied` on `trigger values`. Allow
fixed hosts with `--allow-url-host`. A bare `host:port` in a field no schema
marks as a host is not read as one, as for a caller's own config.

A `template:` trigger's `params` are checked the same way. Where the template
places a param is not known when the trigger fires, so a sender value in a
param is judged by the param's name and the value itself: no `..` segment in a
value that reads as a path, no whole value for a param named `query`, `sql`,
`statement`, `where` or `filter`, no quote, `;` or backslash when spliced into
free text, and a URL or a leading absolute path must pass the caller reference
policy. Once the template is bound, a param that holds sender text is checked
where the template places it, as a config trigger's value is.

A refused fire never runs: a webhook answers `422` (the trigger stays healthy),
and an `object_arrival` watcher skips the object and reports it, then fires the
objects after it. A webhook also answers `422` when the config uses a header or
query value the request did not send.

A webhook trigger that cannot run whatever is sent — its config does not
validate, its template or tenant is gone, a policy refuses it — answers `500`
and, after three such fires in a row, reports unhealthy on `/readyz`: the
operator has something to fix, not the sender.

*`mode: per_object` — one token set per object:*

| Token | Value |
|-------|-------|
| `${trigger.name}` | The trigger's `name` field |
| `${trigger.type}` | `object_arrival` |
| `${trigger.fired_at}` | ISO 8601 timestamp when the trigger fired |
| `${trigger.object_key}` | The S3/GCS object key |
| `${trigger.bucket}` | The S3/GCS bucket name |
| `${trigger.size}` | Object size in bytes |
| `${trigger.last_modified}` | RFC 3339 last-modified timestamp of the object |

*`mode: batch` — one token set for the entire batch of new objects:*

| Token | Value |
|-------|-------|
| `${trigger.name}` | The trigger's `name` field |
| `${trigger.type}` | `object_arrival` |
| `${trigger.fired_at}` | ISO 8601 timestamp when the trigger fired |
| `${trigger.bucket}` | The S3/GCS bucket name |
| `${trigger.object_count}` | Number of new objects in the batch |

:::note
`${trigger.object_key}`, `${trigger.size}`, and `${trigger.last_modified}` are
**not available** in `mode: batch` (they are per-object fields).
:::

**Idempotency key:**
- `mode: per_object`: `trig:<name>:<bucket>:<object_key>:<last_modified>` — deterministic per
  object version; re-listing a processed object does not enqueue a duplicate run.
- `mode: batch`: `trig:<name>:<watermark>` where `<watermark>` is the maximum
  `last_modified` timestamp across the batch.

**`start_at: now` behaviour:** on its first startup the watcher ignores every object last
modified before that moment; only objects after it are treated as new. Set `start_at: beginning` to
fire for all objects currently in the prefix (use `mode: batch` to coalesce them into one run).

**The cursor survives a restart.** The watcher keeps its cursor (the start point and the objects
it fired within the look-back window) in the run-history settings store, keyed by trigger name,
and resumes from it after a restart: an object that landed while the server was down is fired,
and an object already fired is not fired again. `start_at` applies only when no cursor is stored
(or the trigger's bucket or prefix changed). With the in-memory history the cursor lasts as long
as the process. In `per_object` mode the cursor is stored at most every 20 seconds (at once after
a burst of more than 1,000 objects, after a problem, and when the watcher stops): a crash re-fires
the objects fired since the last write, and the run idempotency keys answer each with the run it
already started, so nothing runs twice. `batch` mode stores after every fire.

**A fire that cannot start:** when an object's run is refused for a reason a
retry cannot fix (its substituted config does not load, a policy or validation
refusal), the object is skipped — the cursor moves past it, an `ERROR` log names
it — and the objects after it still fire. A transient failure (the queue is
full, the history store is unreachable) stops the poll and retries the same
object next time. Either way the poll counts as failed: the watcher backs off,
`faucet_serve_trigger_errors_total` counts it, and after repeated failures the
watcher reports `healthy: false` (with `consecutive_failures`); the reason is
in the server log (`trigger poll failed`) — `/readyz` is unauthenticated, so it
carries no error text.

### `webhook`

Exposes `POST /v1/triggers/{name}` on the `faucet serve` listener. The
endpoint is bearer-authenticated (same token as `/v1/runs`). Returns 202 on
success, 404 for an unknown trigger name, and 400 when the HTTP method is not
in the configured `methods` list.

No additional Cargo features are required (the route is part of the base
`triggers` feature, which implies `serve`).

```yaml
type: webhook
methods: [POST]             # allowed HTTP methods (default [POST]); PUT also supported
dedupe_header: null         # header used as idempotency key (optional; else a per-request UUID)
debounce_secs: 0            # leading-edge debounce window in seconds (default 0 = off)
content_types: [application/json, application/*+json]  # accepted request Content-Types (default: JSON)
```

:::note[`content_types`]
the media types (parameters such as `charset` are
ignored) a request body may be sent as; anything else gets `415`. The
default accepts `application/json` and the structured JSON types
(`application/*+json`, e.g. `application/cloudevents+json`). `type/*`
accepts any subtype, `type/*+suffix` any subtype ending in `+suffix`, and
`*` anything. A request without a `Content-Type` is accepted only when its
body is empty. A form-encoded sender, or one that posts a body without a
`Content-Type`, is refused until its type is listed — e.g.
`content_types: [application/json, application/x-www-form-urlencoded]`
(or `*` for a sender that sends no `Content-Type` at all).
:::

:::note[Leading-edge debounce]
when `debounce_secs > 0`, the first request is
accepted and any further requests that arrive within `debounce_secs` of that
accepted fire are coalesced — they return `200 { "status": "coalesced" }` and
enqueue no run. A request that arrives while the accepted fire is still
being submitted gets `503` and should retry: that fire may not go through,
and if it fails (or its request is abandoned) the window is undone so the
retry fires. The window re-arms once `debounce_secs` have fully elapsed
since the last accepted fire. If the write that settles a fire (records it as
committed, or undoes the window) itself fails, the claim stays in flight:
requests inside the window get `503` (retry) for up to 60 seconds, after which
the next request takes the claim over and fires. When the run history is shared (a SQL history or
`--cluster`) the window is cluster-wide: the first replica to store its stamp in
the history fires, and a request that meets another replica's stamp inside the
window is coalesced and learns the stamp, so the rest of the window is answered
without another history call. An empty or whitespace-only dedupe header counts
as no value. Debounce is webhook-only; polling triggers
(`object_arrival`, `queue_depth`) pace themselves via `poll_interval_secs`.
:::

:::note[`dedupe_header` trust boundary]
the caller-supplied header value becomes
the run's idempotency key (namespaced by the trigger name). A caller who controls this value can
suppress a legitimate run by reusing a key from a prior run. Only set
`dedupe_header` when callers are trusted or the header value is verified
upstream (e.g. by a gateway signing scheme or HMAC validation).
:::

:::note[Disallowed methods]
a request whose HTTP method is not in `methods` returns
400 in v1 (not 405). This is intentional: the route itself exists for all
methods; the 400 carries a descriptive message.
:::

**`${trigger.*}` tokens:**

| Token | Value |
|-------|-------|
| `${trigger.name}` | The trigger's `name` field |
| `${trigger.type}` | `webhook` |
| `${trigger.fired_at}` | ISO 8601 timestamp when the trigger fired |
| `${trigger.method}` | HTTP method of the request (`POST`, `PUT`, …) |
| `${trigger.body}` | Raw request body (string) |
| `${trigger.header.<name>}` | Value of HTTP request header `<name>` |
| `${trigger.query.<name>}` | Value of query parameter `<name>` |

**Idempotency key:** `trig:<name>:<value>`, where `<value>` is the
`dedupe_header` value when configured and present in the request, otherwise a
fresh per-request UUID. The trigger name keeps keys apart: one event id
delivered to two webhook triggers runs both pipelines, and never collides with
a key a caller used on `POST /v1/runs`.

Fire the webhook with `curl`:

```bash
curl -XPOST http://127.0.0.1:8080/v1/triggers/sync-hook \
     -H "Authorization: Bearer s3cret" \
     -H "Idempotency-Key: run-20260612-001" \
     -H "Content-Type: application/json" \
     -d '{}'
```

### `queue_depth`

Polls a Redis list/stream or a Kafka consumer group lag metric. When the
observed depth crosses `threshold`, the watcher fires once (edge-triggered).
It will not fire again until the depth drops below the threshold and rises back.

```yaml
type: queue_depth
queue:
  type: redis               # redis | kafka
  # Redis fields:
  url: redis://localhost:6379
  key: jobs                 # list key or stream name
  kind: list                # list | stream (default list)
  # Kafka fields:
  # brokers: localhost:9092
  # topic: events
  # group: my-consumer-group
threshold: 1                # fire when depth >= threshold (default 1)
poll_interval_secs: 30      # polling interval (default 30)
poll_timeout_secs: 60       # a poll taking longer counts as failed (default max(poll_interval_secs, 60))
```

Redis requires the `triggers-redis` feature; Kafka requires `triggers-kafka`.

The crossing is shared by every replica on the history: whichever replica sees
the depth drop below `threshold` re-arms it, so the next crossing fires a new
run even when another replica fired the previous one. A Kafka lag probe
(metadata, committed offsets and every partition's watermarks) shares 90 % of
the poll's limit; a probe still running when the next poll comes (a broker that
stopped answering) is not started twice — the poll fails until it ends.

**`${trigger.*}` tokens:**

| Token | Value |
|-------|-------|
| `${trigger.name}` | The trigger's `name` field |
| `${trigger.type}` | `queue_depth` |
| `${trigger.fired_at}` | ISO 8601 timestamp when the trigger fired |
| `${trigger.queue}` | The queue key / topic name |
| `${trigger.depth}` | Observed depth (as a string) that crossed the threshold |

**Idempotency key:** `trig:<name>:edge:<edge_ordinal>`. The edge — whether it
is armed, and its ordinal — is stored in the run history, not in the watcher:
a rising crossing disarms it and takes the next ordinal, a drain below the
threshold re-arms it. So a restart never reuses an ordinal (the next crossing
always gets a new key) and, on a shared SQL history, exactly one instance fires
each crossing. A fire that is dropped or fails gives its ordinal back so the
next poll retries the same crossing. A crossing whose fire was never confirmed
— the process stopped between disarming the edge and firing, or giving the
ordinal back failed — is fired again under the same ordinal while the depth
stays above the threshold; the stable key makes a fire that did start a run a
replay. After the idempotency window has passed, that re-fire starts a second
run for the crossing. With the in-memory history the edge is
per-process, like the idempotency claims it pairs with.

### `dataset_updated`

Fires when completed runs have written the datasets it watches. Every run that
writes a dataset records a **dataset event** in the run history in the same
write that finishes the run, so the trigger needs no connection to the
datasets: it reads the history. It needs `serve` and `triggers`; the `catalog`
feature adds a load-time loop check and a second place a typo can be found.

```yaml
type: dataset_updated
datasets:                      # catalog dataset ids, or URIs in the form the catalog lists them
  - 3f9a1c0b7d2e4a61
  - bigquery://proj/warehouse/customers
wait_for: all                  # all (default) | any
within_secs: 86400             # all: each update must be newer than this (default 86400)
quiet_secs: 60                 # wait until updates stop for this long (default 60)
max_wait_secs: 600             # ... but never longer than this after the first update (default 10 x quiet_secs)
min_records: 1                 # an update that wrote fewer records does not count (default 1)
max_quarantined: 0             # an update whose run sent more rows to the DLQ does not count (default 0)
require_completed_run: true    # count only runs that ended `completed` (default true)
max_chain_depth: 8             # refuse a fire this many dataset_updated hops from the first run (default 8)
start_at: now                  # now (default) | beginning
poll_interval_secs: 15         # seconds between checks of the history (default 15)
poll_timeout_secs: 60          # a check taking longer counts as failed (default max(poll_interval_secs, 60))
```

**Dataset references.** An entry is a catalog dataset id (16 lowercase hex
characters, as `GET /v1/catalog/datasets` and `faucet catalog datasets` show
them) or a URI, hashed **as written** with the catalog's id function. A URI is
not canonicalised: a dated `${now.*}` path is hashed as you wrote it, so use
the id, or the token form the catalog lists. Two entries that name one dataset
(an id and its URI) are refused. A reference that no event and (with the
`catalog` feature) no catalog dataset has ever named marks the trigger
unhealthy, naming the reference, and is looked for again every 10 minutes, so
a typo is visible instead of silent. With a short run-history retention a
dataset whose last update was purged reads the same way.

**What counts as an update.** A run records one event per dataset it wrote
(rows of one run writing one dataset are summed). Events are written for every
*succeeded invocation* of a run that reached a terminal status, each carrying
the run's status; the trigger counts those of runs that ended `completed`
unless `require_completed_run: false`, which lets a matrix row that committed
count even when a sibling row failed. An update does not count when it wrote
fewer than `min_records` records, when its run sent more than
`max_quarantined` rows to the dead-letter queue (a run whose rows went to the
DLQ is still `completed`), or when its run was rolled back. DLQ replays are not
dataset updates.

**When it fires.**

- `wait_for: any` — each watched dataset with an unused qualifying update is
  ready when its newest update is `quiet_secs` old, or when its oldest unused
  update is `max_wait_secs` old (updates that never pause cannot hold the fire
  forever). All ready datasets go in one fire; the run gets their list.
- `wait_for: all` — every watched dataset needs an unused qualifying update
  newer than `within_secs`. The fire goes when all of them are `quiet_secs`
  old, or `max_wait_secs` after the join became complete (the last dataset's
  first unused update). An early update of one dataset is found when the other
  arrives hours later: the decision is a query over unused updates, not a
  cursor that has moved past it.
- Every time compared is the **database's** clock, so replica clock skew cannot
  change a decision.
- A fire consumes the newest qualifying update of each dataset it covers; older
  ones are consumed with them. `start_at: now` marks everything recorded before
  the trigger first runs as used; `beginning` leaves nothing used. After a state
  reset (below) `beginning` can re-run updates older than the idempotency
  window, because their keys are no longer claimed.

**Exactly one run per fire, on every replica.** The trigger's state lives in the
run history (settings key `trigger_dataset:<name>`, one per tenant under
`tenants:`) and is moved only by compare-and-set. A fire is *recorded as
pending* (with its idempotency key `trig:<name>:<epoch>:<generation>`) before
anything is submitted; only the replica whose write wins submits, and any
replica that finds a pending fire submits it again with the stored key, so a
crash after the write or after the submit loses nothing and starts nothing
twice (the idempotency claim returns the one run). The `epoch` is a random id
minted when the state is created or reset, so a reset, or deleting and
re-adding a trigger of the same name, never reuses a claimed key. The state
resets (a new epoch, `start_at` applied again) when the trigger's `datasets`,
`wait_for`, `min_records` or `max_quarantined` change. Each pending fire is
settled by what the submit answered:

| Submit answered | The trigger |
|-----------------|-------------|
| a run started, or an earlier fire of the key had | clears the fire and moves on |
| a refusal a retry cannot fix (deleted template, suspended tenant, a refused value) | clears the fire, moves **past** the consumed updates, reads unhealthy with the reason, counts `reason="failed"` |
| the queue is full or the tenant is at its limit | keeps the fire and retries it next poll |
| an error | keeps the fire and counts an attempt; after 5 it is dropped (`reason="error"`, ERROR log) |

**While the run history is unreachable** the trigger holds: it reads and fires
nothing, no error is counted, and it shows `held`; it continues from its stored
state when the history is back.

**Chains and loops.** Each run a trigger starts carries `trigger_depth`: 1 plus
the deepest `trigger_depth` of the updates it consumed (an unlabelled run is
depth 0). A fire past `max_chain_depth` is dropped with an ERROR naming the
chain and counted `reason="chain_depth"`. The run-time guard counts only
`dataset_updated` hops: a loop that passes through a webhook, schedule or feed
resets the depth. With the `catalog` feature, the catalog's lineage edges seen
in the last 30 days are checked at start: when a trigger's pipeline last wrote a
dataset that, through other `dataset_updated` triggers, leads back to the
datasets it watches, the server warns (the cycle is named), sets
`faucet_serve_dataset_trigger_loop_suspected{trigger}` to 1 and starts anyway,
because the edges are history, not proof. A trigger fires at most 60 times a
minute per tenant scope on one replica (a pending fire waits; the throttled episode is counted
once in `faucet_serve_dataset_trigger_rate_limited_total` and alerted on). `--refuse-trigger-loops` restores the refusal. A
target whose name or last datasets are unknown passes.

**Rolling updates and state.** The stored state records which server wrote
it. A server that finds the state made under another definition by a server
that is still a live cluster member skips the trigger instead of resetting it
back and forth; when that server's lease lapses it resets once and carries on
(`start_at: beginning` therefore never re-fires retained history on every
flip). A tenant that joins a `tenants:` selector after the first complete poll
starts where that poll left off, so an update it recorded meanwhile is new. An
`all` join counts its `max_wait_secs` from its oldest unused update inside the
`within_secs` window, never from an older leftover. With several replicas, an
erroring fire counts one attempt per poll interval, not per replica, and a
kept fire (queue full) is counted once cluster-wide: both use fields of the
stored state that only servers of this release keep, so they apply while every
live member has them (until then each replica's poll counts, as before). The
state of a trigger removed from the file is deleted at startup once it has sat
untouched for both 7 days and the run retention (so a trigger added back
cannot re-read history that retention already purged). A trigger whose
`within_secs` or `max_wait_secs` is longer than the run retention logs a
warning and shows the reason in its `problem`: updates older than retention
are purged before the join can complete.

**Not-now answers are not attempts.** A fire that meets a draining server or a
history that is not answering is kept (`reason="draining"` / `"unavailable"`),
never counted toward the five attempts after which a fire is dropped; polls
stop while the server drains. A fire dropped after real errors notifies the
tenant. After a fire settles the scope is evaluated again (up to eight fires a
poll), so the reported backlog is the remainder and a leftover of a
`wait_for: any` trigger does not wait for an unrelated event. A reference that
no event or catalog dataset has named is looked for on every poll and stops
being reported the poll after its first event. `GET /v1/triggers` shows the
trigger's standing problem in `problem`.

**Rollback.** Rolling a run back (`POST /v1/runs/{id}/rollback`) marks its
dataset events, so no trigger fires for them; a fire recorded but not yet
submitted is dropped (`reason="rolled_back"`). Runs the trigger had **already**
started from that run are not undone: the rollback response lists them
(`downstream_runs`: the runs whose record lists that id in `upstream_runs`, a
complete list a label could not hold; `GET /v1/runs/{id}` shows it) and
so does the `run.rollback` audit entry.

**Tenants.** With no `tenants:`, only the server's own runs count. With
`tenants:` the trigger is a *filter*, not a fan-out: an update by tenant `t`
fires a run for `t` only, each tenant has its own state and keys
(`trig:<name>:<epoch>:<generation>:<tenant>`), and one events query serves all
of them.

**Rolling upgrades.** A replica of an earlier release finalizes runs without
recording events. New-release replicas reconcile those completions from the run
history (500 runs per lease tick), so the trigger fires for them, late. While a
live member lacks the capability the trigger keeps firing and shows
`mixed_cluster: true`. The one miss is a **sharded** run whose shards ran on an
older release during the upgrade: its datasets cannot be recovered, so it is
counted in `faucet_serve_dataset_events_skipped_total{reason="unknown"}`, logged
at ERROR naming the run, and alerted on.

**Behaviour changes at upgrade.** Every `faucet serve` build (not only those with
the `catalog` feature) now records a canonical `dataset_id` and a
credential-redacted canonical `dataset_uri` in each run's usage record, so that
every replica finalizes runs with their datasets known. A build without
`catalog` used to leave them empty: `faucet usage --by dataset` buckets of runs
made after the upgrade can differ from earlier ones. Recording events takes a
single counter row, so finalizing runs that wrote datasets is serialized on it
(bounded by a 5 s lock timeout on Postgres, retried by the finalize queue); runs
that wrote no dataset take no lock. A recovered event (the upgrade sweep) is
stamped with the run's own finish time, not the sweep's, and a trigger with
`start_at: now` ignores updates recorded before its state was created. A
completed run whose record cannot be decoded is marked decided with no events,
logged at ERROR and counted in
`faucet_serve_dataset_events_skipped_total{reason="undecodable"}`.

**Idempotency window.** A key is claimed for the server's idempotency retention
(24 hours by default). Re-firing an event older than that needs a state reset,
which `start_at: now` skips.

**`${trigger.*}` tokens:**

| Token | Value |
|-------|-------|
| `${trigger.name}` / `${trigger.type}` / `${trigger.fired_at}` | as for every trigger; type is `dataset_updated` |
| `${trigger.upstream_run}` | the newest upstream run whose update the fire consumed |
| `${trigger.upstream_runs}` | every upstream run the fire consumed, comma-joined, newest first |
| `${trigger.dataset_ids}` | the catalog ids the fire covers, comma-joined |
| `${trigger.records}` | records the consumed updates wrote, summed |
| `${trigger.depth}` | the fire's chain depth |
| `${trigger.dataset_uri}` | the dataset's URI, only when the fire covers exactly one dataset (otherwise an unknown-token error). It is the **writer's** config text, so a splice into a longer string is screened like `object_key` |

**Labels** on the started run (reserved: only the server sets them):
`trigger_upstream_run` (the newest upstream run only), `trigger_upstream_dataset`
(comma-joined, clamped to 256 characters), `trigger_depth`, besides
`faucet.trigger.name` / `faucet.trigger.type`. A template target keeps them.

**Idempotency key:** `trig:<name>:<epoch>:<generation>`, suffixed `:<tenant>`
under `tenants:`.

**Status.** `GET /v1/triggers` and `/readyz` show, per dataset trigger,
`cursor` (the newest event seen when the state was created or last settled a
fire), `backlog` (qualifying updates waiting, counted up to 1,000 per dataset),
`held`, `mixed_cluster` and `never_seen`.

### Schedules moved

Cron schedules are their own concept: see [Schedules](/faucet-stream/cookbook/schedules/)
(`faucet serve --schedules`, `/v1/schedules`, the console's **Schedules**
page). A `type: schedule` entry in a triggers file fails to load with a
message naming the entry and pointing there.

## Labels on enqueued runs

Every trigger-fired run receives these automatic labels (visible in
`GET /v1/runs` responses and Prometheus metrics):

| Label | Value |
|-------|-------|
| `faucet.trigger.name` | Trigger name |
| `faucet.trigger.type` | Trigger type (`object_arrival`, `webhook`, `queue_depth`, `dataset_updated`) |

A `dataset_updated` run also carries `trigger_upstream_run`,
`trigger_upstream_dataset` and `trigger_depth`. Additional labels can be added per trigger via `run.labels:`.

## Running a subset of rows (`run.selection`)

`run.selection` runs only some of the pipeline's matrix rows (or a template's
streams) on every fire — the same object `POST /v1/runs` takes (`select`,
`only`, `skip`, `tags`, `status`, `include_parents`). A schedule takes the same `run.selection`, so the cheap streams can run
hourly and the heavy one nightly:

```yaml
triggers:
  - name: crm-landed
    type: object_arrival
    store: { type: s3, bucket: exports, prefix: crm/ }
    template: { id: acme/crm, sink: faucet-hq/bigquery }
    run:
      selection: { skip: [activities] }
```

The selection is validated when the trigger fires (an unknown row fails that
fire and counts in `faucet_serve_trigger_errors_total`), labels the run
`selection=<canonical>`, and applies to every tenant of a `tenants:` fan-out.
See [Running a subset of streams](/faucet-stream/cookbook/templates/#running-a-subset-of-streams).

## `/readyz` — trigger health

`GET /readyz` includes a `triggers` array when `--triggers` is active:

```json
{
  "status": "ready",
  "history_ok": true,
  "queue_ok": true,
  "cluster": { "enabled": false, "instances": 0 },
  "triggers": [
    { "name": "load-dropped-files", "healthy": true },
    { "name": "sync-hook",          "healthy": true },
    { "name": "drain-jobs",         "healthy": true }
  ]
}
```

A watcher whose client cannot be built at startup (an object-store or queue
client error) is reported `healthy: false` straight away, with the reason in
the server log — it never polls. A degraded watcher (crashed and backing off) sets its `healthy` flag to `false`
but does **not** flip the top-level `status` to `not_ready` — the server keeps
accepting runs from the other trigger paths.

## Schema introspection

```bash
faucet schema triggers     # print the JSON Schema for the triggers file
```

## Metrics

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `faucet_serve_triggers_active` | Gauge | — | Number of enabled, running trigger watchers |
| `faucet_serve_trigger_healthy` | Gauge | `trigger` | 1 = healthy, 0 = in error backoff |
| `faucet_serve_trigger_last_fire_unix_seconds` | Gauge | `trigger` | Unix timestamp of last fire |
| `faucet_serve_triggers_fired_total` | Counter | `trigger`, `type` | Total trigger fires |
| `faucet_serve_trigger_runs_enqueued_total` | Counter | `trigger` | Runs successfully enqueued |
| `faucet_serve_trigger_runs_coalesced_total` | Counter | `trigger` | Fires coalesced — webhook debounce, or an idempotency-conflict no-op |
| `faucet_serve_trigger_runs_dropped_total` | Counter | `trigger`, `reason` | Fires dropped: the run queue was full (`queue_full`), the tenant was at its limit (`tenant_limit`), or a `dataset_updated` fire was dropped for its chain depth (`chain_depth`), a rolled-back upstream (`rolled_back`), five failed submits (`error`) or a refusal (`failed`), or the server was draining (`draining`) or could not answer (`unavailable`: these two keep the fire and are not attempts) |
| `faucet_serve_trigger_watcher_panics_total` | Counter | `trigger` | Polls that panicked and were turned into failed polls |
| `faucet_serve_dataset_trigger_rate_limited_total` | Counter | `trigger` | A `dataset_updated` trigger (one tenant's stream of it) reached its fire-rate guard of 60 fires a minute and the fire waits; counted once per throttled episode (the fire is kept, so it is not in `runs_dropped_total`) |
| `faucet_serve_dataset_trigger_loop_suspected` | Gauge | `trigger` | 1 while the catalog suggests the trigger sits on a loop |
| `faucet_serve_dataset_trigger_definition_mismatch` | Gauge | `trigger` | 1 while this server skips the trigger because another live server holds its state under a different definition (the trigger's `problem` says so); it takes the state over once that server is gone, with one reset |
| `faucet_serve_trigger_upstream_lag_seconds` | Histogram | `trigger` | `dataset_updated`: seconds from the newest consumed update being recorded to the run being submitted |
| `faucet_serve_trigger_event_backlog` | Gauge | `trigger` | `dataset_updated`: qualifying updates not yet fired for (up to 1,000 per dataset) |
| `faucet_serve_trigger_polls_held_total` | Counter | `trigger` | `dataset_updated` polls skipped while the run history was unreachable |
| `faucet_serve_dataset_events_total` | Counter | — | Dataset events recorded with terminal run writes |
| `faucet_serve_dataset_events_skipped_total` | Counter | `reason` | Updates that could not be recorded: `unknown` (a sharded run with a shard finalized by an older release), `undecodable` (an unreadable record met by the sweep), `no_uri` |
| `faucet_serve_dataset_events_reconciled_total` | Counter | — | Runs the upgrade sweep recorded events for |
| `faucet_serve_trigger_errors_total` | Counter | `trigger`, `type` | Watcher errors (poll failures, etc.) |
| `faucet_serve_trigger_tenant_failures_total` | Counter | `trigger`, `tenant` | Fan-out fires refused for one tenant, or skipped at its `max_concurrent_runs` limit, while the other tenants ran |

## Cluster note

When running a cluster (`--cluster` + shared `--history` DB), every instance
loads the same `--triggers` file and spawns independent watchers. Idempotency
keys are deterministic (derived from object key + last_modified, the
dedupe header value, or a rising-edge ordinal stored in the shared history), so
concurrent fires from multiple instances resolve to a single run via the shared
idempotency claim.
A derived key longer than 1,800 bytes is replaced by `trig:<name>:~<sha-256>`
(shorter keys are unchanged, so keys stored earlier still match). A webhook
trigger's debounce window is cluster-wide too (see its note above; a replica
from before it only knows its local window, so a mixed cluster can fire once per
old replica during an upgrade).

## Feature flags

| Feature | Contents |
|---------|----------|
| `triggers` | Framework, supervisor, webhook trigger (implies `serve`) |
| `triggers-object-store` | `object_arrival` watcher (S3/GCS listing) |
| `triggers-redis` | `queue_depth` watcher backed by Redis |
| `triggers-kafka` | `queue_depth` watcher backed by Kafka consumer-group lag |
| `templates` (with `triggers`) | `template:` on a trigger |
| `tenants` (with `triggers`) | `tenants:` on a trigger |

All four are included in `full` and none are in `default`.

## See also

- [Event-driven triggers](/faucet-stream/cookbook/triggers/) — the task-oriented recipe for
  wiring up file-arrival, webhook, and queue-depth triggers end to end.
