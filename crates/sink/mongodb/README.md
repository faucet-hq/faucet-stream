# faucet-sink-mongodb

[![Crates.io](https://img.shields.io/crates/v/faucet-sink-mongodb.svg)](https://crates.io/crates/faucet-sink-mongodb)
[![Docs.rs](https://docs.rs/faucet-sink-mongodb/badge.svg)](https://docs.rs/faucet-sink-mongodb)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-sink-mongodb.svg)](https://github.com/faucet-hq/faucet-stream#license)

**MongoDB** sink for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Writes JSON records into a MongoDB collection — appending with batched `insert_many`, or keeping a collection in sync with a changing source via `upsert` / `delete`. With `delivery: exactly_once` (replica set required) it commits each page and a watermark in one multi-document transaction.

Reach for it when you want to land any faucet-stream source — a REST API, a database, a CDC stream, a file — into MongoDB with one declarative config and no glue code. Each record is converted to a BSON document; the client connection is established once and reused across every write.

## Feature highlights

- **Batched inserts** — append mode issues `insert_many` per `batch_size`-sized chunk, the documented sweet spot for balancing round-trip overhead against MongoDB's ~48 MB per-request budget.
- **Unordered by default** — `ordered: false` so a single poison document (duplicate `_id`, validation error) can't drop the rest of the batch.
- **Write modes** — `append` (default), `upsert` (`replace_one(upsert)` per document) and `delete` (`delete_one`), sent as one `bulkWrite` per page on MongoDB 8.0+; the `key` fields become the match filter (MongoDB is schemaless — no key columns).
- **CDC mirroring** — a `delete_marker` mixes upserts and deletes in one stream, so a CDC source carrying an op flag (`__op: "u" | "d"`) keeps a collection in lock-step with its origin.
- **Effectively-once delivery** — with `delivery: exactly_once` each page and its commit-token watermark commit atomically in one **multi-document transaction** (replica set required). See [Effectively-once delivery](#effectively-once-delivery).
- **Dead-letter queue aware** — overrides `write_batch_partial` so a document the server rejects (append) or a missing/null-key row (upsert/delete) is routed to a DLQ per-row while the good documents still commit.
- **Nested documents preserved** — arbitrary nested objects, arrays, and all JSON scalar types convert to their BSON equivalents losslessly.
- **Client built once** — the connection pool is created and validated in `new()` and reused for every write; the driver handles pooling and reconnection internally.
- **Credential-safe logging** — the `Debug` impl masks `connection_uri` with `***`, and the lineage URI strips embedded credentials.

## Installation

```bash
# As a library:
cargo add faucet-sink-mongodb

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features sink-mongodb
```

Or via the umbrella crate: `cargo add faucet-stream --features sink-mongodb`.

## Quick start

```yaml
# pipeline.yaml — faucet run pipeline.yaml
version: 1
pipeline:
  source:
    type: rest
    config:
      base_url: https://api.example.com
      endpoint: /v1/events
  sink:
    type: mongodb
    config:
      connection_uri: mongodb://localhost:27017
      database: analytics
      collection: events
      batch_size: 1000
```

```bash
faucet run pipeline.yaml
```

## Configuration reference

### Core

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `connection_uri` | string | — *(required)* | MongoDB connection URI (e.g. `mongodb://user:pass@host:27017`, or a replica-set URI). Masked as `***` in `Debug` output. |
| `database` | string | — *(required)* | Target database name. |
| `collection` | string | — *(required)* | Target collection name. |

### Batching & reliability

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `batch_size` | int | `1000` | Maximum documents per `insert_many` call (append mode). **`0` = no batching**: the entire records slice is sent in one call. Values above `MAX_BATCH_SIZE` (1,000,000) are rejected. See [Streaming & batching](#streaming--batching). |
| `ordered` | bool | `false` | Whether `insert_many` is ordered. Default `false` (unordered) so one bad document doesn't drop the rest of the batch. Set `true` only when you require strict insertion order and want the batch to abort at the first failure. |

### Write mode

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `write_mode` | string | `append` | `append`, `upsert`, or `delete`. See [Write modes (upsert / delete)](#write-modes-upsert--delete). |
| `key` | `[string]` | `[]` | Match-filter fields for `upsert` / `delete`. **Required and non-empty** for those modes; ignored for `append`. Typically `["_id"]`. |
| `delete_marker` | object | *(none)* | Upsert only. `{ field, values }` — rows whose `field` matches one of `values` are routed to deletes instead of upserts. The marker field is stripped from upsert rows before writing. |

## Examples

### Append events from a REST API

```yaml
sink:
  type: mongodb
  config:
    connection_uri: mongodb://localhost:27017
    database: analytics
    collection: events
    batch_size: 1000
```

### High-throughput load with large batches

```yaml
sink:
  type: mongodb
  config:
    connection_uri: mongodb://writer:s3cret@mongo-primary:27017
    database: warehouse
    collection: raw_events
    batch_size: 5000        # narrow docs where round-trip latency dominates
```

### Replica-set target, no client-side re-chunking

```yaml
sink:
  type: mongodb
  config:
    connection_uri: mongodb://writer:s3cret@mongo1:27017,mongo2:27017,mongo3:27017/analytics?replicaSet=rs0
    database: analytics
    collection: events
    batch_size: 0           # forward each upstream StreamPage as one insert_many
```

### CDC mirror — upsert with a delete marker

Pair a CDC source (e.g. `faucet-source-mongodb-cdc`) with a `delete_marker` to keep a collection in lock-step with its origin:

```yaml
sink:
  type: mongodb
  config:
    connection_uri: mongodb://localhost:27017
    database: analytics
    collection: users
    write_mode: upsert
    key: ["_id"]
    delete_marker:
      field: __op
      values: ["d", "delete"]
```

## Streaming & batching

`MongoSink::write_batch` re-chunks the incoming records slice into `batch_size` slices and issues one `insert_many` call per chunk. The default of `1000` matches MongoDB's documented sweet spot — roughly 1000 documents per call balances round-trip overhead against the per-request BSON size budget (the server caps a single request at ~48 MB). Tune **up** for narrow documents where round-trip latency dominates, and **down** for very wide documents that bump against the size cap.

`batch_size = 0` is the **"no batching" sentinel** — `write_batch` forwards the entire records slice in a single `insert_many` call, so upstream `StreamPage` framing flows through untouched. Use it when the source already emits pages sized for MongoDB's per-request limits. Values above `MAX_BATCH_SIZE` (1,000,000) are rejected by `faucet_core::validate_batch_size`.

This `batch_size` is a **write-side chunking knob** specific to the sink. It is unrelated to the driver's internal `cursor_batch_size` (the read-side cursor tuning knob used by `faucet-source-mongodb`) — `insert_many` and a query cursor are different operations.

## Write modes (upsert / delete)

By default the sink runs in `append` mode and inserts every record via `insert_many`. Set `write_mode: upsert` or `write_mode: delete` to keep a collection in sync with a changing source instead of only appending.

MongoDB is schemaless, so unlike the SQL sinks there are no key *columns* — the `key` fields become the **match filter** for each document. `key` is typically `["_id"]`, but any combination of top-level fields works (composite keys are matched on all of them). `key` must be non-empty for `upsert` / `delete`; an empty `key` is rejected at config-load time.

- **`upsert`** — each row is committed with a per-document `replace_one(filter, replacement).upsert(true)`. The filter is built from the row's `key` fields and the whole row is the replacement document, so an existing document is **replaced in place** (not field-merged) and a missing one is inserted.
- **`delete`** — each row is removed with `delete_one(filter)`, where the filter is built from the row's `key` fields.
- **`delete_marker`** (upsert only) — mix upserts and deletes in one stream: rows whose `delete_marker.field` matches one of `delete_marker.values` are routed to `delete_one`; all others are upserted. The marker field is stripped from the upsert replacement so it never lands in the collection — ideal for CDC streams that carry an operation flag like `__op: "u" | "d"`.

Within a single batch, repeated keys are deduped **last-write-wins** before any write is issued, so a page that touches the same `_id` twice results in a single `replace_one` / `delete_one` carrying the final value. Keys compare as MongoDB matches them: `7` and `"7"` are two documents, while numbers compare by value, so `7` and `7.0` are one.

A document missing or null in a key field fails. When a `dlq:` block is configured the good documents are still written and only the missing/null-key documents are routed to the DLQ per-row; without a DLQ the whole batch fails.

On **MongoDB 8.0 and later** a page's deduped ops go to the server as one client-level `bulkWrite` command (a `replaceOne` with `upsert` or a `deleteOne` per row; the driver splits it at the server's batch limits), so a page costs one round trip instead of one per row. The sink reads the server version once, from its `hello` reply. Older servers have no such command: there each row is its own `replace_one` / `delete_one`, issued concurrently. The documents written are the same either way. A row the server refuses fails the page with the same `MongoDB replace_one (upsert) failed: …` / `MongoDB delete_one failed: …` error (without the raw server reply a single write appends); a failure of the command as a whole reads `MongoDB bulk_write failed: …`.

## Effectively-once delivery

`MongoSink` implements `Sink::supports_idempotent_writes` (returns `true`) and the two companion hooks:

- `write_batch_idempotent(records, scope, token)` — writes the page's documents **and** upserts the watermark document `{ _id: <scope>, token: <token> }` into a `_faucet_commit_token` collection (in the same database) inside one **multi-document transaction**, so both either commit together or neither does.
- `last_committed_token(scope)` — reads the watermark back so the pipeline skips already-committed pages on resume. The token is opaque and round-trips verbatim.

> **A replica set (or sharded cluster) is required.** MongoDB multi-document transactions are unavailable on a standalone server — `write_batch_idempotent` surfaces that as a typed error naming the requirement (`… requires a replica set or sharded cluster …`). A **single-node** replica set is sufficient (e.g. `mongod --replSet rs0` + `rs.initiate()`); no second member is needed.

Semantics on the effectively-once path (vs. the at-least-once `write_batch`):

- **One page = one transaction.** In append mode the whole page goes in a single `insert_many` — the sink's `batch_size` re-chunking knob does **not** apply on this path (chunking would break page↔watermark atomicity). Size pages with the **source's** `batch_size` instead, keeping each page within MongoDB's per-transaction limits.
- **Upsert/delete ops inside the transaction.** On MongoDB 8.0 and later the planned ops are one ordered `bulkWrite` command in the session. On older servers they are issued one at a time, because a MongoDB `ClientSession` cannot be used concurrently — a throughput tradeoff versus the at-least-once path's concurrent fan-out.
- **The transaction writes with `w: majority`**, whatever the client's default, so a committed page and its watermark cannot roll back after a failover.
- **Commit is retried** while the driver reports `UnknownTransactionCommitResult` (the driver-recommended pattern, bounded); any other failure aborts the transaction (best-effort) and surfaces the original error — nothing from the page is committed.
- The data and `_faucet_commit_token` collections are pre-created (idempotently) before the first transaction, so the path also works on servers that can't create collections inside a transaction (MongoDB < 4.4).

To use effectively-once delivery, set `delivery: exactly_once` and pair this sink with a CDC source (`postgres-cdc`, `mysql-cdc`, `mongodb-cdc`) plus a `state:` block. A DLQ is not permitted in effectively-once mode. All four requirements are validated at config-load time (`faucet validate`) before any run starts.

```yaml
version: 1
pipeline:
  source:
    type: mongodb-cdc
    config:
      connection_uri: mongodb://source:pass@src-mongo:27017/?replicaSet=rs0
      database: appdb
      collection: users
  sink:
    type: mongodb
    config:
      connection_uri: mongodb://writer:pass@mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0
      database: analytics
      collection: users_mirror
      write_mode: upsert
      key: ["_id"]
  state:
    type: file
    config:
      path: ./state
delivery: exactly_once
```

`delivery: exactly_once` and `write_mode: upsert` compose — the planned upserts/deletes and the watermark upsert commit in the same transaction, as in the example above. See the [effectively-once delivery cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/#effectively-once-delivery).

## Dead-letter queue

The sink overrides `write_batch_partial`, so a `dlq:` block in the pipeline config catches per-row failures (missing/null-key rows in `upsert` / `delete` mode) and routes them to the dead-letter sink while the rest of the page commits. Without a DLQ, a row-level failure aborts the batch. See the [DLQ cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/).

## Connection URIs in `faucet serve`

`faucet serve` reads `connection_uri` the way the MongoDB driver does and holds
a config a request carried to the server's reference policy: every host and
`proxyHost` follows the host rules, a `.sock` host and `tlsCAFile` /
`tlsCertificateKeyFile` must sit under the allowed path roots,
`tlsInsecure` / `tlsAllowInvalidCertificates` / `tlsAllowInvalidHostnames`
need `--allow-unverified-tls`, and `authMechanism=MONGODB-AWS` / `GSSAPI` or an
`ENVIRONMENT` entry in `authMechanismProperties` (which would use the server's
own cloud or Kubernetes identity) is refused. Unless the server lists hosts
with `--allow-url-host` (and always for a tenant), the URI must keep the driver
on the server it names: add `directConnection=true`, or `loadBalanced=true`
behind a load balancer. Templates and the triggers file are not limited. See
the [HTTP API reference](https://faucet-hq.github.io/faucet-stream/reference/http-api/).

## Config loading & schema

Load config from YAML/JSON, environment variables, or a `.env` file:

```rust
use faucet_core::config::{load_json, load_env_file};
use faucet_sink_mongodb::MongoSinkConfig;

let from_file: MongoSinkConfig = load_json("config.json")?;
let from_env: MongoSinkConfig = load_env_file(".env", "MONGO_SINK")?;
```

```env
MONGO_SINK_CONNECTION_URI=mongodb://writer:s3cret@mongo.example.com:27017
MONGO_SINK_DATABASE=analytics
MONGO_SINK_COLLECTION=events
MONGO_SINK_BATCH_SIZE=1000
```

Inspect the full JSON Schema with:

```bash
faucet schema sink mongodb
```

## Library usage

```rust
use faucet_core::{Pipeline, Sink};
use faucet_sink_mongodb::{MongoSink, MongoSinkConfig};
use serde_json::json;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let config = MongoSinkConfig::new(
    "mongodb://localhost:27017",
    "analytics",
    "events",
)
.with_batch_size(1000);

let sink = MongoSink::new(config).await?;

let records = vec![
    json!({"user_id": "u123", "event": "signup", "source": "web"}),
    json!({"user_id": "u456", "event": "login", "source": "mobile"}),
];

let written = sink.write_batch(&records).await?;
println!("Inserted {written} documents");
# Ok(())
# }
```

Drive it from a `Pipeline` with any source:

```rust
use faucet_core::Pipeline;
use faucet_source_rest::{RestStream, RestStreamConfig};
use faucet_sink_mongodb::{MongoSink, MongoSinkConfig};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let source = RestStream::new(
    RestStreamConfig::new("https://api.example.com", "/v1/events"),
);
let sink = MongoSink::new(
    MongoSinkConfig::new("mongodb://localhost:27017", "analytics", "events"),
).await?;

let result = Pipeline::new(source, sink).run().await?;
println!("Transferred {} records", result.records_written);
# Ok(())
# }
```

## How it works

1. `MongoSink::new()` builds the client via `Client::with_uri_str()` — the connection is established and validated **once** and the pool is reused for every write.
2. **Append:** `write_batch` splits records into `batch_size` chunks; each chunk is converted from `serde_json::Value` to `bson::Document` and inserted with `collection.insert_many()` (unordered unless `ordered: true`). With `batch_size = 0`, the whole slice goes in one call.
3. **Upsert / delete:** `faucet_core::plan_writes_exact` dedups the page last-write-wins, strips the delete marker, and partitions into upserts / deletes / failed rows; the sink issues per-document `replace_one(upsert)` / `delete_one` ops **concurrently**.
4. **Exactly-once (`delivery: exactly_once`):** `write_batch_idempotent` opens a `ClientSession` transaction, applies the page (whole-page `insert_many`, or the planned ops sequentially) plus a `replace_one(upsert)` of the `{ _id: scope, token }` watermark into `_faucet_commit_token`, then commits with the driver-recommended `UnknownTransactionCommitResult` retry loop. Requires a replica set.
5. Every record must be a JSON object — non-object values produce an error during BSON conversion.
6. The driver handles connection pooling and automatic reconnection internally.

## Lineage dataset URI

`mongodb://<host>:<port>/<database>/<collection>` (credentials stripped) — e.g. `mongodb://host:27017/analytics/events`.

This connector reports observability metrics under the label `connector="mongodb"`.

## Feature flags

This crate has no optional features of its own; enable it in the CLI / umbrella via the `sink-mongodb` feature.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| Connection fails in `new()` / `check` ping fails | `connection_uri`, credentials, or network are wrong. Run `faucet doctor` — the sink's preflight runs a `ping` admin command. Verify the URI, that the server is reachable, and (for a replica set) that the `replicaSet=` name matches. |
| Duplicate `_id` errors drop part of an append batch | You set `ordered: true`. Leave the default `ordered: false` so only the genuinely-bad documents fail and the rest of the batch still commits. |
| `mongodb upsert: row N: ...` error | A row is missing or null in a `key` field. Ensure every record carries the `key` field(s), or configure a `dlq:` block to quarantine the bad rows per-row while the good ones commit. |
| Upsert replaces the whole document instead of merging fields | Expected — `upsert` uses `replace_one`, which replaces the matched document in place. Shape the record upstream (e.g. with transforms) to carry every field you want retained. |
| Delete-flagged CDC rows are inserted instead of removed | The `delete_marker.field` / `values` don't match the source's op flag. Confirm the field name and values (commonly `__op` with `["d", "delete"]`); pair with the `cdc_unwrap` transform to normalize the envelope to `__op`. |
| `mongodb exactly-once (write_batch_idempotent) requires a replica set or sharded cluster …` | You pointed `delivery: exactly_once` at a **standalone** server — MongoDB transactions need a replica set. Convert the target to a (single-node is fine) replica set: start `mongod` with `--replSet rs0` and run `rs.initiate()`, then reconnect (add `directConnection=true` if connecting to a single member by address). |
| "expected a JSON object" / BSON conversion error | A record is an array, string, number, or null. Every record must be a JSON object; reshape upstream with a transform. |
| Documents rejected at ~48 MB | A batch exceeds MongoDB's per-request limit. Lower `batch_size` for wide documents, or split very large nested documents upstream. |

## See also

- [Sinks reference](https://faucet-hq.github.io/faucet-stream/reference/connectors/) — capability matrix across all connectors.
- [Write modes / upsert cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/) — the shared upsert layer.
- [Dead-letter queue cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/) — routing failed rows.
- [`faucet-source-mongodb`](https://crates.io/crates/faucet-source-mongodb) — the MongoDB source (`find()` with filter / projection / sort).
- [`faucet-source-mongodb-cdc`](https://crates.io/crates/faucet-source-mongodb-cdc) — MongoDB Change Streams CDC source; the natural upstream for an upsert mirror.

## Batch atomicity

What a failed write leaves behind (#737): **per-row** for `append` / `overwrite` — `write_batch_partial` maps `insert_many`'s write errors to the rejected documents (a duplicate `_id`, a validation failure, a non-object record), inserts every other document (under `ordered: true` it resumes after the rejected one). A batch whose outcome stays unknown — every re-send failed without per-document errors, or the run's deadline cut the call — may have been applied, so its documents (and any not yet sent) fail per row with "the document may have been inserted" rather than the call failing as a whole; only a call that sent nothing fails outright. A DLQ replay of such a row can insert it again when the driver generated its `_id`; give records a stable `_id` to make a replay idempotent. A write-concern error (`w: majority` timing out, say) means the server applied the inserts but could not confirm the concern, so those documents are reported as written (with a warning) and only their write errors fail. `upsert` / `delete` are **best-effort** — per-document upserts are not transactional. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Declares `write_mode: append | upsert | delete | overwrite`, idempotent (exactly-once) writes, keyed upsert and scoped cleanup; it dedups by key only when the config sets `write_mode: upsert|delete` with a `key`. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every sink operation runs through the pipeline's `CallContext` (#880) as one backend call named after it (`write_batch`, `write_batch_idempotent`, `last_committed_token`, the overwrite and cleanup steps; each `insert_many` of the per-row path is an `insert`): the run's deadline ends it promptly and it counts as one round trip with that `op` in `faucet_sink_roundtrips_total`. The per-row path still re-sends a batch that failed without per-document errors (the documents keep their `_id`, so a re-send cannot insert one twice); the backoff between re-sends also ends at the deadline. A duplicate key on a re-sent document whose `_id` the sink generated is checked by reading that `_id` back from the primary (op `read_back`): found, the document landed in an earlier attempt and counts as written; not found, it collided on another unique index and fails its row with the server's message; if the read-back itself fails, the row fails ("could not confirm whether the document was written"), so it may reach the DLQ twice but is never counted written when it is not.

## How it is built

The sink runs on the family-neutral sink driver (RFC 0014): `MongoDriver`
implements `faucet_core::driver::SinkDriver` (`insert_many` appends, planned
`replace_one` / `delete_one` for upsert and delete, per-document outcomes)
plus the lifecycle groups — `StagingDriver` (the `__faucet_ovw` staging
collection and the `renameCollection` swap), `CommitTokenDriver` (the page and
its `_faucet_commit_token` watermark in one multi-document transaction) and
`CleanupDriver` (one scoped `delete_many`). `MongoSink` wraps it in a
`DriverSink`, which derives every capability from those groups and serves the
write paths with row accounting. Every request is a call through the run's
call context with the same op labels as before. The public type and config
are unchanged.

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.

## Overwrite (`write_mode: overwrite`)

Full-refresh: each run atomically **replaces** the whole collection. Documents
are staged into `{collection}__faucet_ovw` and published with an atomic
`renameCollection(dropTarget: true)` only after the run succeeds, so a mid-run
failure leaves the previous documents intact. No `key` is needed. Requires the
`renameCollection` privilege and is unsupported on sharded collections.

The staging collection is created at `begin` — empty when there is no destination yet, so a first run whose source returns no rows still commits an empty collection. The staging collection is created with the destination's options (validator,
collation, capped size, …) and its secondary indexes (unique, TTL, compound,
…), so they survive the swap. A unique index is enforced while the run loads,
so rows that would break it fail the run before anything is replaced. The
copy needs the `listCollections`, `listIndexes`, `createCollection` and
`createIndex` privileges.


**Leftover staging.** `overwrite_staging_exists()` probes for the `<collection>__faucet_ovw` collection read-only; `faucet status --probe` uses it to report staging a crashed or aborted overwrite left behind (`present` / `absent`). Under the CLI each overwrite run stages in its own `<collection>__faucet_ovw_<token>` (the run token is shared by the run's begin, writer and commit instances, so a concurrent overwrite of the same collection neither drops nor shares it); the probe then also reports any run's tokened staging. A run's begin drops the untokened `<collection>__faucet_ovw` and another run's tokened staging only once that run's token is more than 7 days old (an abandoned crash); a younger one may still be in use and is left alone.

## Exactly-once watermark key

Under `delivery: exactly_once` the sink stores its commit token under the pipeline scope **qualified by the destination**: the sink's `dataset_uri()` text, with credentials redacted (so rotating a password changes nothing). Two destinations that share a pipeline scope therefore never share a watermark.

- **Changing the destination text starts a new key.** Editing the host, database, schema or table spelling in the sink config makes the next run look under a new key. With no earlier row it resumes from the state store's position; a page the sink had committed but the state store had not yet recorded can then be written once more (a duplicate, never a skipped page).
- **A watermark from an earlier release** (stored under the bare scope) is read once on resume and is never deleted. At or below the state store's position it is ignored. Exactly one page ahead of it (the crash window), it is copied into the qualified key when the sink destination is static, and refused when the destination contains run-time tokens or `params:`. More than one page ahead it is refused whatever the destination, with a message naming both positions: restore the state store, or remove the legacy token row. A run is never resumed silently past pages this sink did not write.
- `faucet state reset --rewind-token` and run rollback clear the legacy row together with the qualified one.
