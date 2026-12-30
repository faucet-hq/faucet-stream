# faucet-sink-bigquery

[![Crates.io](https://img.shields.io/crates/v/faucet-sink-bigquery.svg)](https://crates.io/crates/faucet-sink-bigquery)
[![Docs.rs](https://docs.rs/faucet-sink-bigquery/badge.svg)](https://docs.rs/faucet-sink-bigquery)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-sink-bigquery.svg)](https://github.com/faucet-hq/faucet-stream#license)

Google **BigQuery** streaming-insert sink for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Writes JSON records to a BigQuery table via the [`tabledata.insertAll`](https://cloud.google.com/bigquery/docs/reference/rest/v2/tabledata/insertAll) streaming API, automatically re-chunking each batch to stay within BigQuery's per-request limits.

Reach for it when you want to land events, CDC streams, or query results into a BigQuery table from any faucet-stream source with one declarative config — and, when you need it, full **upsert/delete** mirroring and **effectively-once** delivery on top of the same connector.

## Feature highlights

- **Bucket-free bulk load (default)** — appends and overwrites stream into a single resumable BigQuery load job (gzip-compressed newline-delimited JSON, no GCS bucket), so a run costs one job rather than one per page (after a mid-run flush, appends switch to `insertAll` — see [Streaming & batching](#streaming--batching)). Set `media_load: false` (or `insert_id_field`, which adds BigQuery `insertId` de-duplication) to append through streaming `tabledata.insertAll` instead.
- **Three credential modes** — Application Default Credentials, a service-account key file, or inline service-account JSON. The shared `BigQueryCredentials` enum is re-exported from [`faucet-common-bigquery`](https://crates.io/crates/faucet-common-bigquery) so it matches the BigQuery **source** byte-for-byte.
- **Write modes** — `append` (default), `upsert`, and `delete` via an in-place `MERGE` over the target table; no staging table required.
- **Effectively-once delivery** — pair with a CDC source for a multi-statement `MERGE`/`INSERT` transaction that commits records and a `_faucet_commit_token` watermark atomically.
- **Retry de-duplication** — set `insert_id_field` to a stable per-row key so BigQuery best-effort de-dupes the at-least-once streaming path.
- **Dead-letter queue** — surfaces per-row `insertErrors` so only the rows BigQuery actually rejected are routed to the DLQ; committed rows are never duplicated.
- **Client built once** — the authenticated BigQuery client is constructed (and credentials validated) in `new()` and reused for every write.

## Typed payload fidelity (nested fields, absent STRUCTs, explicit nulls)

- Nested keys are renamed to their STRUCT field's spelling at every level
  (repeated STRUCTs included; JSON columns are untouched), unknown nested names
  fail the page with dotted paths (`addr.zip`, `items[].n`), and two keys that
  differ only in case under one STRUCT fail instead of being merged.
- An absent or `null` non-repeated STRUCT is SQL `NULL` (not a struct of NULL
  children). A repeated field cannot hold a `null` element (BigQuery arrays hold
  none): the page fails before the query, naming the element.
- On a matched upsert row, presence is computed in Rust (a reserved
  `__faucet_p` field in the payload lists the non-key columns the record
  holds, explicit `null` included), so an explicit `null` clears the column and
  an absent key keeps it. A target column named `__faucet_p` is refused.
  GoogleSQL semantics of these statements (`IF(.., NULL, STRUCT(..))`,
  `JSON_QUERY` on a STRING element, `IN UNNEST(JSON_VALUE_ARRAY(..))`) are
  pinned by unit tests of the generated text only; they were not run against a
  live BigQuery project.

## Request size

An `insertAll` request is cut at 8 MiB of estimated payload (BigQuery rejects over
10 MB), in addition to `batch_size` (`0` still means no row-count limit). A single
row that alone exceeds the limit can never be sent: `write_batch_partial` fails it
on its own (DLQ-routable) and `write_batch` refuses the page naming the row, before
any request. The limit is a constant that mirrors the service's own.

With `batch_size: 0` a big page is now sent as several requests. If a later request fails after earlier ones were accepted, `write_batch` fails the page and the retry re-sends the accepted chunks: rows carry no `insertId` unless `insert_id_field` is set, so BigQuery's best-effort dedup only applies with it (set it for key-bearing data). `write_batch_partial` (DLQ) reports the settled chunks truthfully and does not have this window.

## Installation

```bash
# As a library:
cargo add faucet-sink-bigquery
cargo add tokio --features full

# Or via the umbrella crate:
cargo add faucet-stream --features sink-bigquery

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features sink-bigquery
```

## Quick start

```yaml
# pipeline.yaml — faucet run pipeline.yaml
version: 1
pipeline:
  source:
    type: rest
    config:
      base_url: https://api.example.com
      path: /v1/events
  sink:
    type: bigquery
    config:
      project_id: my-gcp-project
      dataset_id: analytics
      table_id: events
      auth:
        type: service_account_key_path
        config:
          path: /etc/secrets/bigquery-sa.json
      batch_size: 500
```

```bash
faucet run pipeline.yaml
```

## Configuration reference

### Core

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `project_id` | string | — *(required)* | GCP project ID that owns the dataset and is billed for the inserts. |
| `dataset_id` | string | — *(required)* | BigQuery dataset ID. |
| `table_id` | string | — *(required)* | BigQuery table ID. Created automatically on first write when missing (see [Table creation](#table-creation)); set `create_table: false` to require it to pre-exist. |
| `auth` | `BigQueryCredentials` | — *(required)* | Authentication — see [Authentication](#authentication). |

`project_id`, `dataset_id` and `table_id` are checked when the sink is built: an empty id, or one containing a backtick, backslash, quote, `;` or control character — or a `.` in a dataset or table id — is refused with a config error. Table references in every generated statement are also escaped, so an id rendered from record data (a `${parent.*}` token, a discovered dataset name) can never end its own quoting.

### Table creation

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `create_table` | bool | `true` | Create the target table (and its dataset) if it does not exist — or **re-create it if it exists without a schema** (e.g. one made by a bare `bq mk`) — inferring the schema from the first written page. A first-ever sync cannot assume the table exists. Set to `false` to require the table to pre-exist with a schema and fail fast otherwise (e.g. the schema is managed externally and a missing table signals a typo). |
| `location` | string | *(unset)* | Dataset location (region or multi-region, e.g. `US`, `EU`, `us-central1`) used only when `create_table` has to create the dataset. Unset uses the BigQuery job's default location; ignored once the dataset exists. |

When `create_table` is on and the table is missing (or exists without a schema), the schema is inferred from the first page: JSON scalars map to `INT64` / `FLOAT64` / `BOOL` / `STRING`, and nested objects/arrays to `JSON`. When the sink's `schema` is set (e.g. by a discovered OData entity), a `string` field with `format: date-time` / `date` / `decimal` becomes a `TIMESTAMP` / `DATE` / `BIGNUMERIC` column. A schemaless table is replaced (`CREATE OR REPLACE`); a table that already has a schema is used as-is and never dropped — the table is re-checked right before the DDL, so one a concurrent writer created (and is streaming into) meanwhile is used, not replaced. For `write_mode: overwrite`, the target and its staging clone are created on the first page (before the atomic swap); for `append`/`upsert`/`delete` the table is created before the first write. When the run's source declares its column types (a SQL query source — see [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types)), a declared column takes its type instead of the inferred one: a decimal becomes `NUMERIC` (at most 29 integer and 9 fractional digits) or `BIGNUMERIC` (wider, or no precision), a date `DATE`, a timestamp with a zone `TIMESTAMP` and one without `DATETIME`, a time `TIME`, a UUID `STRING`, binary `BYTES`, JSON `JSON`; a declared column whose first-page values do not fit the type keeps the inferred type, and an explicit `schema` still wins. The same types go into the load schema of an overwrite that creates the table. An empty source with no declaration produces no schema, so nothing is created — the run is a clean no-op; with a complete declaration the empty, typed table is created. An empty source against an **existing** table under `write_mode: overwrite` empties it on every path: the staged path swaps in the empty staging table, the direct media-load path runs `TRUNCATE TABLE` at the terminal flush. If later pages introduce new columns, pair with a [`schema:` drift policy](../../../docs/site/src/content/docs/cookbook/schema-drift.md) set to `evolve`.

### Reliability & batching

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `media_load` | bool | `true` | Append and overwrite via one resumable **load job** instead of per-page requests. See [Streaming & batching](#streaming--batching). |
| `batch_size` | int | `1000` | Rows per request on the per-page paths. **`0` = no batching**: the whole upstream page is sent in one call. Inert on the load path, which streams pages into one job. See [Streaming & batching](#streaming--batching). |
| `insert_id_field` | string | *(unset)* | Record field whose value is sent as the per-row streaming `insertId` for best-effort de-duplication on retry. Setting it keeps appends on `insertAll`, since a load job cannot honour `insertId`. See [Retry de-duplication](#retry-de-duplication). |

### Write mode

These fields are flattened, so they appear at the sink `config` top level.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `job_timeout` | integer (seconds) | `3600` | Longest the sink waits for one BigQuery job it started (MERGE, overwrite swap, cleanup DELETE, DDL, load job). A job past the limit gets a cancellation request and up to 30 s to stop before the write fails; one that finished successfully before the cancel took effect counts as completed, and the error says when the job could not be confirmed stopped (it may still commit). A staged load object is kept while its job may still run. `0` = no limit. |
| `write_mode` | enum | `append` | `append` (bulk load by default; `insertAll` when `media_load: false` or `insert_id_field` is set), `upsert`, or `delete` (in-place `MERGE` / keyed `DELETE`), or `overwrite` (full refresh). An `upsert` updates only the columns a record carries: a column absent from the record keeps its current value on a matched row (an explicit `null` sets it to NULL); on an **inserted** row it is written as `NULL`, not the column's `DEFAULT` value. |
| `key` | array | `[]` | Key column(s). **Required and non-empty** for `upsert`/`delete`; must be real columns of the target table. |
| `delete_marker` | object | *(none)* | `upsert` only — `{ field: <name>, values: [<str>, …] }`; rows whose `field` matches one of `values` become deletes instead of upserts. |

## Authentication

`auth` uses the shared `BigQueryCredentials` enum (the project-wide `{ type, config }` shape). Its `Debug` impl masks inline key JSON as `***` to prevent accidental credential leakage in logs.

| `type` | `config` | Use when |
|--------|----------|----------|
| `application_default` | *(none)* | Running on GCP (workload identity / metadata server) or after `gcloud auth application-default login`. |
| `service_account_key_path` | `{ path: <file> }` | You have a service-account key file on disk. |
| `service_account_key` | `{ json: <string> }` | You want to inject the key JSON inline, typically via `${env:VAR}` / `${secret:…}` indirection (e.g. Kubernetes secrets, CI/CD). |

```yaml
# Application Default Credentials (workload identity, gcloud)
auth:
  type: application_default
```

```yaml
# Service-account key file
auth:
  type: service_account_key_path
  config:
    path: /etc/secrets/bigquery-sa.json
```

```yaml
# Inline service-account JSON via env indirection
auth:
  type: service_account_key
  config:
    json: ${env:GCP_SERVICE_ACCOUNT_JSON}
```

## Examples

### Streaming inserts with retry de-duplication

```yaml
sink:
  type: bigquery
  config:
    project_id: production-project
    dataset_id: warehouse
    table_id: user_events
    auth:
      type: service_account_key_path
      config: { path: /etc/secrets/bigquery-writer.json }
    batch_size: 500
    insert_id_field: event_id   # stable per-row key → best-effort dedup
```

### Local development with Application Default Credentials

```yaml
sink:
  type: bigquery
  config:
    project_id: dev-project
    dataset_id: scratch
    table_id: test_table
    auth:
      type: application_default
    batch_size: 100
```

### Postgres CDC → BigQuery upsert mirror (effectively-once)

```yaml
version: 1
name: pg_cdc_to_bq_mirror
delivery: exactly_once

pipeline:
  source:
    type: postgres-cdc
    config:
      connection_url: ${env:SOURCE_PG_URL}
      slot_name: faucet_bq_mirror
      publication_name: faucet_pub
      create_slot_if_missing: true
      idle_timeout: 30

  transforms:
    - type: cdc_unwrap

  sink:
    type: bigquery
    config:
      project_id: myproject
      dataset_id: warehouse
      table_id: users_mirror
      auth:
        type: application_default
      write_mode: upsert
      key: [id]
      delete_marker: { field: __op, values: [d] }

  state:
    type: file
    config:
      path: ./state
```

See the full runnable config at [`cli/examples/postgres_cdc_to_bigquery_upsert.yaml`](../../../cli/examples/postgres_cdc_to_bigquery_upsert.yaml).

## Streaming & batching

### The default: one load job per run (`media_load: true`)

Appends (and overwrites) stream each page into a **single resumable load job** — `multipart/related` uploads of gzip-compressed newline-delimited JSON, finalized on `flush`. No GCS bucket is involved (unlike the `arrow` `bulk_load` path), and no page is buffered past its chunk, so peak memory is O(chunk) regardless of table size.

This is the default because the alternative is job-latency bound rather than volume bound: a ~59k-row overwrite at `batch_size: 1000` issued ~60 sequential query jobs and took 6m44s, and BigQuery's per-table load-job budget (1,500/day) is spent one job per *run* here instead of one per *page*.

**Native byte loads** (a source handing the sink raw NDJSON/CSV bytes) are typed by the sink's `schema` when set, else by the existing table's own schema, else as all-`STRING` columns from the payload (a CSV load's schema follows its header order). With `create_table: false` every load job is `CREATE_NEVER`, so a load cannot create the table the config says must already exist.

Native NDJSON overwrite is available for a whole-table overwrite with `media_load: true` and a single writer. The first batch with rows opens one resumable replacement, published at the terminal flush. If the successful run produces zero rows, the flush truncates an existing target. Scoped overwrites, grouped writers and `media_load: false` use staged row writes.

A flush succeeds only once the load job is confirmed `DONE` without an error. If confirming fails (a job poll times out, or the job reports an error), the next flush polls the same job again instead of reporting success, and no new rows are accepted until it is confirmed; a failed job keeps failing every flush. A terminating upload that failed is re-sent unchanged.

**Sources that bookmark every page** (CDC, Kafka, Kinesis, incremental file reads) make the pipeline flush after each committed page, and a flush finalizes the load. So that a continuous stream does not run one load job per page — blocking on each and exhausting the daily budget — the first flush commits the run's load job and later append pages stream through `tabledata.insertAll` for the rest of the run (logged once). The same applies to native NDJSON pages; native CSV pages keep loading per page. On `arrow` builds the first columnar batch is one Parquet load and later batches join the row path, so a run makes at most two load jobs (`bulk_load: true` still stages and loads each batch through GCS).

`batch_size` does not chunk the load — pages feed one stream. Three things opt out of it:

- `media_load: false` — appends stream through `tabledata.insertAll`, one request per `batch_size` chunk.
- `insert_id_field` — a load job cannot honour `insertId`, so asking for streaming de-duplication keeps appends on `insertAll` (logged at startup, never silent).
- `write_mode: upsert` / `delete` and `delivery: exactly_once` — these commit a `MERGE` or a watermark in one transaction, which a load job cannot express, so they ignore `media_load` entirely.

### Chunking on the per-page paths

When one of the opt-outs above applies, the sink re-chunks each incoming `StreamPage` to keep individual requests under BigQuery's limits. `write_batch` accepts whatever slice the pipeline hands it:

- **`batch_size > 0`** (default `1000`) — the sink slices the incoming slice into `batch_size`-row chunks and issues one `insertAll` HTTP call per chunk. **Recommended value is `500`**: the documented sweet spot for BigQuery streaming inserts — small enough to stay well under the ~10 MB request limit even for wide rows, large enough to amortise per-call overhead. Bump it higher when rows are narrow; drop it when rows are wide enough to push individual chunks past 10 MB.
- **`batch_size = 0`** — the "no batching" sentinel. The entire upstream `StreamPage` is forwarded in a single `insertAll` call. Use this when the source already emits page sizes tuned for BigQuery (e.g. a Postgres source configured with `batch_size: 500`). Larger pages risk HTTP-413 from BigQuery's ~10 MB body limit.

`batch_size` is purely a chunk-size knob — BigQuery's per-row error reporting and the sink's "first row that failed" error message are unchanged. Per-call retry is delegated to `gcp_bigquery_client`'s built-in retry middleware.

### Retry de-duplication

BigQuery streaming inserts are **at-least-once** — a transport retry can insert the same row twice. Setting `insert_id_field` to a stable per-row key (e.g. a primary key or event id) makes the sink send that value as the row's `insertId`, which BigQuery uses for best-effort de-duplication over a short window. When a given row lacks the field, that row is inserted without an `insertId` (no dedup for it).

Because only `insertAll` implements `insertId`, setting this field also **selects** the streaming path for appends — the default load job would accept the rows and silently drop the de-duplication. For a stronger guarantee than best-effort, use [effectively-once delivery](#effectively-once-delivery) or `write_mode: upsert` instead.

## Write modes (`upsert` / `delete`)

In addition to the default `append` mode (a bulk load job; streaming `insertAll` with `media_load: false`), the BigQuery sink supports `write_mode: upsert` and `write_mode: delete`. These use an in-place `MERGE … USING (SELECT … FROM UNNEST(JSON_QUERY_ARRAY(@payload)))` over the target table — **no staging table required**.

- **`upsert`** — insert-or-update by `key` via an in-place `MERGE`. If `delete_marker` is set (the standard CDC pattern), rows whose marker field matches are routed to a keyed `DELETE` instead, and the marker field is stripped from upserted rows.
- **`delete`** — delete by `key` for every record in the batch (direct keyed `DELETE`, no MERGE).

The `key` columns must be real columns of the target BigQuery table (validated against the table schema via `tables.get` at write time). The target table must exist with a defined schema, or `create_table: true` (the default) creates it from the first page's fields. A record field the table has no column for fails the write instead of being dropped: evolve the table (`schema: {on_drift: evolve}`) or drop the field explicitly (`schema: {on_drift: ignore}` or a `drop` transform).

**Page-size limit.** The whole page is sent as one `jobs.query` request — BigQuery's ~10 MB body limit applies. The default `batch_size: 1000` suits most schemas; lower it for very wide rows.

**Effectively-once composition.** `delivery: exactly_once` composes with `write_mode: upsert`: the data `MERGE` and the watermark `MERGE` (into `_faucet_commit_token`) commit inside a single BigQuery transaction. See [Effectively-once delivery](#effectively-once-delivery) below.

## Effectively-once delivery

`BigQuerySink` implements `Sink::supports_idempotent_writes` (returns `true`) and the two companion hooks:

- `write_batch_idempotent(records, scope, token)` — writes the page **and** records the `token` for `scope` in **one BigQuery multi-statement transaction**: a typed `INSERT INTO <target> SELECT … FROM UNNEST(JSON_QUERY_ARRAY(@payload))` (the page ships as a single bound JSON parameter; each column is cast per the target table's schema, fetched once via `tables.get`) followed by a `MERGE` into the `_faucet_commit_token` watermark table in the target dataset. Either both commit or neither does. Success is verified authoritatively via the job's `errorResult`, so a runtime failure (a bad `CAST`, a `NULL` into a `REQUIRED` column) aborts the page rather than advancing the bookmark over data that never landed.
- `last_committed_token(scope)` — reads the watermark row for `scope` so the pipeline can skip already-committed pages on resume.

On crash/resume the pipeline reads `last_committed_token` and skips any page whose token is already committed, so the target table never sees duplicates. This is **append-with-idempotency**, distinct from the default append path (bulk load or `insertAll`) and from key-based upsert (`write_mode`).

**Requirements & limits.** The sink reads the table schema to build the typed INSERT (a schemaless table is rejected with a clear error). The target table must exist with a defined schema, or `create_table: true` (the default) creates it from the first page's fields. A record field the table has no column for fails the write instead of being dropped: evolve the table (`schema: {on_drift: evolve}`) or drop the field explicitly (`schema: {on_drift: ignore}` or a `drop` transform). Because each page commits as one atomic transaction (one token per page, no `batch_size` re-chunking on this path), the page must serialize within BigQuery's ~10 MB `jobs.query` request limit — keep the CDC source's per-page size modest. A scalar column whose JSON value is an object/array is coerced to `NULL` (or, for a `REQUIRED` column, fails the INSERT). This path uses BigQuery DML, which has concurrency limits; it is intended for the opt-in effectively-once mode, not high-rate streaming (use the default append path for that).

To use effectively-once delivery, set `delivery: exactly_once` in your pipeline config and pair this sink with one of the CDC sources (`postgres-cdc`, `mysql-cdc`, `mongodb-cdc`) plus a `state:` block. A DLQ is not permitted in effectively-once mode. All four requirements are validated at config-load time (`faucet validate`) before any run starts.

```yaml
pipeline:
  source:
    type: mongodb-cdc
    config:
      connection_uri: "mongodb://localhost:27017/?replicaSet=rs0"
      scope:
        type: collection
        database: app
        collection: orders
      start_from:
        type: now
  sink:
    type: bigquery
    config:
      project_id: my-gcp-project
      dataset_id: analytics
      table_id: orders
      auth:
        type: application_default
  state:
    type: file
    config:
      path: ./state
delivery: exactly_once
```

See the [Effectively-once delivery cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/#effectively-once-delivery) for full rationale and the supported source/sink set.

## Schema evolution

`BigQuerySink` reports its live destination schema via `current_schema()` (a schema-only `tables.get`; a missing table → `None`, so every page column reads as new), so the pipeline-level `schema:` policy can detect drift between an incoming page's top-level shape and the real table. All five `on_drift` modes (`warn` / `ignore` / `quarantine` / `fail` / `evolve`) work against this sink.

Column names match ignoring case (`column_matching()` is `CaseInsensitive`, an exactly-named field winning over a case variant), as BigQuery resolves them. The streaming and load-job paths resolve names server-side; the `MERGE`, effectively-once and overwrite paths read each column from a JSON payload by path, so the sink first renames every record field to its column's spelling. A field `email` for column `Email` therefore lands on every path, and drift does not report it.

Under `on_drift: evolve`, `BigQuerySink::evolve_schema()` applies `ALTER TABLE` DDL, each statement run as its own `jobs.query` job and verified to completion:

- **New columns** → `ADD COLUMN IF NOT EXISTS <col> <type>` (idempotent).
- **Lossless widenings** (e.g. integer → number) → `ALTER COLUMN <col> SET DATA TYPE <type>` — gated on `allow_type_widening`. An `INT64` column that starts receiving fractions becomes `BIGNUMERIC`, which holds every `INT64` and the fraction exactly (`FLOAT64` would round stored values above 2^53).
- **Nullability relaxations** → `ALTER COLUMN <col> DROP NOT NULL`.

The cached schema is invalidated afterwards so the next page (and the next effectively-once / upsert page) reads the evolved table. Incompatible changes (narrowing / type swaps) are never auto-applied — they are routed by `on_incompatible` (`fail` or `quarantine`). See the [schema-drift cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/schema-drift/).

## Dead-letter queue

This sink overrides `Sink::write_batch_partial` to surface per-row failures from BigQuery `tabledata.insertAll`'s `insertErrors` response. Configure a DLQ at the pipeline level (see [cli/README.md — `dlq:`](../../../cli/README.md)) and only the rows BigQuery actually rejected are routed there — already-committed rows stay in the main sink with no duplicates. (DLQ is not permitted in effectively-once mode.)

## Config loading & schema introspection

Load from YAML/JSON files or environment variables via the `faucet_core::config` helpers, and inspect the full JSON Schema with `faucet schema sink bigquery`.

```rust
use faucet_core::config::{load_json, load_env_file};
use faucet_sink_bigquery::BigQuerySinkConfig;

// From a JSON file
let config: BigQuerySinkConfig = load_json("config.json")?;

// From an .env file with a prefix
let config: BigQuerySinkConfig = load_env_file(".env", "BIGQUERY")?;
```

### Example JSON config

```json
{
  "project_id": "my-gcp-project",
  "dataset_id": "analytics",
  "table_id": "events",
  "auth": {
    "type": "service_account_key_path",
    "config": { "path": "/etc/secrets/bigquery-sa.json" }
  },
  "batch_size": 1000
}
```

### Example `.env` file

```env
BIGQUERY_PROJECT_ID=my-gcp-project
BIGQUERY_DATASET_ID=analytics
BIGQUERY_TABLE_ID=events
BIGQUERY_AUTH='{"type":"service_account_key_path","config":{"path":"/etc/secrets/bigquery-sa.json"}}'
BIGQUERY_BATCH_SIZE=1000
```

## Library usage

```rust
use faucet_core::{Pipeline, Sink};
use faucet_sink_bigquery::{BigQuerySink, BigQuerySinkConfig, BigQueryCredentials};
use serde_json::json;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let config = BigQuerySinkConfig::new(
    "my-gcp-project",
    "analytics",
    "events",
    BigQueryCredentials::ServiceAccountKeyPath { path: "/path/to/service-account.json".into() },
)
.with_batch_size(500)
.with_insert_id_field("event_id");

let sink = BigQuerySink::new(config).await?;

let records = vec![
    json!({"user_id": "u123", "event": "page_view", "timestamp": "2026-04-02T10:00:00Z"}),
    json!({"user_id": "u456", "event": "click",     "timestamp": "2026-04-02T10:01:00Z"}),
];

let rows_written = sink.write_batch(&records).await?;
println!("Wrote {rows_written} rows to BigQuery");
# Ok(())
# }
```

Drive it from a full pipeline with any source:

```rust
use faucet_core::Pipeline;
use faucet_source_rest::{RestStream, RestStreamConfig};
use faucet_sink_bigquery::{BigQuerySink, BigQuerySinkConfig, BigQueryCredentials};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let source = RestStream::new(RestStreamConfig::new("https://api.example.com", "/v1/events"));
let sink = BigQuerySink::new(BigQuerySinkConfig::new(
    "my-project", "analytics", "events", BigQueryCredentials::ApplicationDefault,
)).await?;

let result = Pipeline::new(source, sink).run().await?;
println!("Transferred {} records", result.records_written);
# Ok(())
# }
```

## How it works

1. `new()` resolves `BigQueryCredentials` and builds an authenticated client **once**, validating credentials eagerly so failures surface immediately.
2. `write_batch()` appends by feeding the page into the run's resumable load job (the default), finalized on `flush()`. With `media_load: false`, with `insert_id_field` set, or after a mid-run flush committed the load, it slices the input into `batch_size`-row chunks (or forwards the whole slice when `batch_size = 0`) and issues a `tabledata.insertAll` per chunk (carrying `insertId`s when `insert_id_field` is set).
3. Per-row errors in the BigQuery response are detected and reported. If any rows fail, the batch returns an error with details about the first failure; `write_batch_partial` exposes them per-row for DLQ routing.
4. `write_mode: upsert`/`delete` and the effectively-once path build pure-SQL `MERGE` / `INSERT` statements and execute them via `jobs.query`, verifying success against the job's `errorResult`.
5. The client is reused across all calls — no re-authentication per request.

## Lineage dataset URI

`bigquery://<project_id>.<dataset_id>.<table_id>` — e.g. `bigquery://my-project.warehouse.orders`.

## Feature flags

This crate has no optional features of its own; enable it in the CLI/umbrella via the `sink-bigquery` feature.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| `Auth` error / 401 / 403 | Credentials invalid or missing scope. Confirm the service account has **BigQuery Data Editor** + **BigQuery Job User** on the project, or that ADC is initialized (`gcloud auth application-default login`). |
| `403 ... billing` | The `project_id` has no billing enabled, or the SA lacks `bigquery.jobs.create`. Use a project with billing and the Job User role. |
| HTTP 413 / request too large | A chunk exceeded BigQuery's ~10 MB body limit. Lower `batch_size` (or set a non-zero `batch_size` if you were using `0` with wide rows). |
| Duplicate rows after a retry | Streaming inserts are at-least-once. Set `insert_id_field` to a stable per-row key for best-effort de-dup, or use `delivery: exactly_once`. |
| `write_mode: upsert` / `key` rejected | `key` must be non-empty and name real columns of the target table (created from the first page when `create_table` is on). |
| "field(s) … are not columns of …" | The page carries a field the table lacks; BigQuery would drop it. Evolve the table (`schema: {on_drift: evolve}`) or drop the field (`on_drift: ignore` / a `drop` transform). Load jobs fail for the same reason. |
| "value(s) at … do not fit the column type of …" | On the exactly-once, upsert/delete and staged-overwrite paths (typed `INSERT … SELECT` / `MERGE`), a record carries an object or array for a scalar column, a non-array for a `REPEATED` column, or a non-object for a `STRUCT`. `JSON_VALUE` would store `NULL`, so the page is refused instead. Fix the column type or reshape the field (e.g. a `cast`/`flatten` transform). |
| Effectively-once run rejected at validate | Effectively-once requires a CDC source (`postgres-cdc`/`mysql-cdc`/`mongodb-cdc`), this sink, a `state:` block, and **no** `dlq:`. `faucet validate` reports the missing requirement. |
| Idempotent INSERT fails on a `REQUIRED` column | A scalar column received a JSON object/array (coerced to `NULL`) or a missing value. Shape the records (e.g. `cdc_unwrap` + a transform) so every `REQUIRED` column is populated with a scalar. |
| Inline key JSON appears as `***` in logs | Intentional — `BigQueryCredentials`'s `Debug` masks inline JSON to prevent credential leakage. |

## See also

- [Connector reference](https://faucet-hq.github.io/faucet-stream/reference/connectors/) — capability matrix.
- [Effectively-once delivery cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/#effectively-once-delivery).
- [Upsert / write-modes cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/).
- [`faucet-source-bigquery`](https://crates.io/crates/faucet-source-bigquery) — the matching BigQuery query source.
- [`faucet-common-bigquery`](https://crates.io/crates/faucet-common-bigquery) — shared `BigQueryCredentials` + client builder.

## Batch atomicity

What a failed write leaves behind (#737): **per-row** with `batch_size: 0` (one `insertAll` per write), **atomic** for `write_mode: upsert|delete`, otherwise **best-effort** — keyed writes run as one transaction; an append issues one insertAll per chunk, so only an unchunked batch keeps an outer error clean. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Declares write modes `append` / `upsert` / `delete` / `overwrite`, idempotent writes (exactly-once), keyed upsert, scoped cleanup, schema evolution (`schema_report: reported`), staged load, scoped (`overwrite.scope`) and staging-free overwrite. Under `write_mode: upsert|delete` with a `key` it dedups by key; the columnar (with the `arrow` feature) and native byte-load paths are declared only for `append` / `overwrite`. `faucet list --json` prints these declared capabilities.

## Timeouts, cancellation and retries

Every request — `insertAll`, `jobs.query` / `jobs.get` / `jobs.cancel`, the
media and resumable uploads, the GCS staging upload — runs through the
pipeline's `CallContext` (#880): each is sent once, bounded by the default 300 s
call timeout and any caller deadline, and still metered as `insert` / `query` /
`job` / `load`. The retries that were already here are unchanged — the
transient control-plane retry (`tables.get`, DDL), the concurrent-transaction
re-submit and the job polls — and their pauses wait through the same context,
so a deadline ends them. `job_timeout` still cancels a job that runs too long.
Upload clients are built by `faucet_core::http`, so a redirect to another
origin never carries the bearer token.

## Shared SQL layer

This sink takes its identifier and literal escaping, column types and exact widening (`BIGNUMERIC`) from the `BigQuery` dialect of
[`faucet-common-sql`](../../common/sql/README.md) (RFC 0013, #884), the same
place every SQL sink gets them. Rows travel as one JSON payload (`UNNEST(JSON_QUERY_ARRAY(@payload))`) through the jobs API, with a presence-flag `MERGE` for upserts, so there is no per-cell statement for the engine to plan.

## How it is built

The sink runs on the family-neutral sink driver (RFC 0014): `BigQueryDriver`
implements `faucet_core::driver::SinkDriver` (load jobs, the resumable media
session, `insertAll` and the keyed `MERGE`) with its lifecycle groups —
`StagingDriver` (the `__faucet_ovw` staging clone and transactional swap, or
the direct `WRITE_TRUNCATE` load), `CommitTokenDriver` (rows and watermark in
one multi-statement transaction), `CleanupDriver`, `SchemaDriver` and, with
`arrow`, `ColumnarDriver`. `BigQuerySink` wraps it in a `DriverSink`, which
drives those lifecycles and derives the capabilities from the groups present;
native byte loading stays on `BigQuerySink` (the driver contract has no
native primitive yet). It does not use the SQL family driver
(`faucet_common_sql::SqlSinkDriver`): BigQuery has no client-held
transaction, and rows travel as load-job media, `insertAll` bodies or one
JSON payload parameter rather than bound statements. The public type and
config are unchanged.

## Caller configs under `faucet serve`

A config submitted to `faucet serve` by a caller may not authenticate with the server's own identity unless the server runs with `--allow-host-credentials` (never for a tenant). For this connector, `auth` of type `application_default` (the default) uses the server's identity: name a service-account key (file or inline) instead. A `bulk_load` block's `gcs_auth` (default `application_default`) follows the same rule. The same check runs when the client is built. A caller's key (inline or in a file) must be a service-account key (`type: service_account`); `authorized_user` and `external_account` credentials are refused, and the key's `token_uri` must pass the server's URL rules (`--allow-url-host` / `--allow-url-scheme`, never a link-local or metadata address).

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.
</content>
</invoke>

## Arrow columnar load job (opt-in, `arrow` feature)

With a binary built `--features arrow`, incoming Arrow `RecordBatch`es are
encoded to Parquet and loaded with a BigQuery `PARQUET` load job
(`jobs.insert`, polled to `DONE`) instead of per-row `tabledata.insertAll`.
This runs end-to-end without per-row JSON when the source is also columnar
(e.g. `parquet → bigquery`, or `rest` with a CSV `async_job`).

**No GCS bucket is required (#635).** Without a `bulk_load` block the Parquet
is uploaded *with* the job as a `multipart/related` media upload — the same
bucket-free shape the NDJSON path uses. A `bulk_load` block switches to
staging the Parquet on GCS first, which is worth it only for batches large
enough that a single request is unwise.

Load jobs are append/truncate only, so the columnar path serves `append` and
`overwrite`; upsert/delete stay on the streaming/MERGE path. Under
`overwrite` the **first** batch loads with `WRITE_TRUNCATE` and the rest
append, so one atomic load replaces the table and a mid-run failure leaves
the prior data intact. (That first-batch-truncates shape needs a per-batch
disposition, which the staged path's fixed `write_disposition` cannot
express, so a staged overwrite is refused rather than silently leaving only
the last batch. For the same reason `bulk_load.write_disposition` accepts only
`WRITE_APPEND`.) Each staged Parquet object is deleted once its load job
finishes.

```yaml
sink:
  type: bigquery
  config:
    project_id: my-project
    dataset_id: analytics
    table_id: events
    auth: { type: application_default }
    bulk_load:
      staging_bucket: my-bq-staging          # GCS bucket for Parquet staging
      staging_prefix: faucet-bq-load/         # default
      gcs_auth: { type: application_default }  # creds for the staging upload
      write_disposition: WRITE_APPEND          # the only accepted value
```

The staged Parquet upload declares its CRC32C up front, so the server refuses
an object whose stored bytes differ from the encoded file.

`bulk_load` is only present in `arrow` builds, and is now optional rather
than the trigger for the columnar path. The Storage **Write** API (gRPC
`AppendRows`) is a separate future enhancement.

## Concurrent writers

BigQuery aborts a transaction when another transaction or DML statement
changes the same table at the same time — exactly-once pages share one
dataset-wide `_faucet_commit_token` table, and fan-out upserts share their
target. An aborted transaction commits nothing, so the sink re-submits it
(up to 6 attempts, jittered backoff, a fresh `requestId` each time) instead of
failing the run. Upsert `MERGE`s and the scoped-cleanup `DELETE` are retried
the same way.

Every exactly-once page first checks the stored watermark **inside** its
transaction: when the scope already holds a commit at or past the page's
sequence (an earlier attempt that committed late — a job that outlived its
deadline, a lost response, a killed process), the transaction rolls back and raises
`faucet-eo-watermark-ahead` and writes nothing. The sink then reads the
stored token: if it is this page's own token, the page counts as written;
otherwise the run fails with *the destination already holds a commit at or
past page N* and the next run resumes from the destination's watermark — no
rows are written twice. Before upgrading from a release without this guard,
let in-flight exactly-once jobs finish (or cancel them): a job from the older
release that commits afterwards is not checked.

When two writers pass the check at once, BigQuery aborts the second for the
concurrent update on the watermark table, and its retry sees the first commit.


## Column types the client does not know

A destination table with a column type the REST client cannot decode (such as
`RANGE`) no longer fails every schema read: the sink re-reads the table raw
and treats that column as a `STRING` for drift and typed writes. Writes that
cast into such a column still fail loudly at BigQuery.

## Overwrite (`write_mode: overwrite`)

Full-refresh: each run atomically **replaces** the whole table — and it is
**bucket-free** (no GCS staging bucket required, unlike the `bulk_load`
`WRITE_TRUNCATE` path). No `key` is needed; a missing target is created by the run when `create_table` is on (the default).

By default (`media_load: true`) a solo overwrite streams every page into **one
`WRITE_TRUNCATE` load job**: no staging table and no swap, because such a load
is atomic on its own — the target keeps its prior rows until the load succeeds.
A *grouped* fan-out (several matrix rows writing one physical table) and a
scoped overwrite still stage, since neither can be expressed as one truncate.

A truncating load replaces the table's schema with the load's, so the load runs
with the **existing table's own schema** (types, modes, descriptions, policy
tags) unless the config sets `schema:`; only a missing table is typed from the
first page. Fields the schema does not have fail the load rather than being
dropped (`ignoreUnknownValues` is off for a truncating load): add the column to
the table first, or drop the field with a transform.

With `media_load: false` the page is loaded into a `LIKE` temp table via the
query API, then swapped with a
`BEGIN TRANSACTION; TRUNCATE; INSERT … SELECT; COMMIT` that preserves the
target's partitioning and clustering — only after the run succeeds, so a mid-run
failure leaves the previous rows intact.

**Scoped / windowed overwrite (#518):** add a `scope: { window: { column, from, to } }`
to replace only the rows in a half-open `[from, to)` window — the swap becomes
`BEGIN TRANSACTION; DELETE FROM target WHERE <window>; INSERT … SELECT; COMMIT`,
leaving out-of-window rows intact (ideal for rolling-window / period-report loads).


**Leftover staging.** `overwrite_staging_exists()` probes for the `<table>__faucet_ovw` table read-only; `faucet status --probe` uses it to report staging a crashed or aborted overwrite left behind (`present` / `absent`). Under the CLI each overwrite run stages in its own `<table>__faucet_ovw_<token>` (the run token is shared by the run's begin, writer and commit instances, so a concurrent overwrite of the same table neither drops nor shares it); without a token the probe also reports any run's tokened staging (from `INFORMATION_SCHEMA.TABLES`). A run's begin drops the untokened `<table>__faucet_ovw` and another run's tokened staging only once that run's token is more than 7 days old (an abandoned crash); a younger one may still be in use and is left alone.

## Usage signals (#704)

The sink reports its backend round trips (`insert` streaming requests, `query`
/ `job` for the exactly-once, upsert and overwrite paths, `load` for the Arrow
load job) and three cost signals to faucet's usage meter: `bytes_streamed`
(the payload of each `tabledata.insertAll` request), `bytes_loaded` (the
bytes of each load job) and `bytes_billed` (`totalBytesBilled` of each query
job). `faucet run`, `faucet usage` and `GET /v1/usage` price them with the
`usage.pricing.warehouse.bigquery_*` rates; see the
[usage cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/usage/).

Load jobs are free; streaming inserts are billed. A source that bookmarks every
page (CDC, Kafka, Kinesis) makes the first flush commit the run's load job, and
later appends then stream through `tabledata.insertAll` (see
[Streaming & batching](#streaming--batching)), so all but the first page of such
a run is billed at the streaming-insert rate and reported as `bytes_streamed`.

## Keyed pages with weakly equal keys

A keyed page whose keys may be equal to BigQuery (`7` and `"7"`, `true` and
`"true"`, two spellings of a timestamp) is applied as ordered runs inside one
multi-statement transaction; with `delivery: exactly_once` the watermark guard
comes first and the token `MERGE` last, so the whole page and its token commit
together.

## Exactly-once watermark key

Under `delivery: exactly_once` the sink stores its commit token under the pipeline scope **qualified by the destination**: the sink's `dataset_uri()` text, with credentials redacted (so rotating a password changes nothing). Two destinations that share a pipeline scope therefore never share a watermark.

- **Changing the destination text starts a new key.** Editing the host, database, schema or table spelling in the sink config makes the next run look under a new key. With no earlier row it resumes from the state store's position; a page the sink had committed but the state store had not yet recorded can then be written once more (a duplicate, never a skipped page).
- **A watermark from an earlier release** (stored under the bare scope) is read once on resume and is never deleted. At or below the state store's position it is ignored. Exactly one page ahead of it (the crash window), it is copied into the qualified key when the sink destination is static, and refused when the destination contains run-time tokens or `params:`. More than one page ahead it is refused whatever the destination, with a message naming both positions: restore the state store, or remove the legacy token row. A run is never resumed silently past pages this sink did not write.
- `faucet state reset --rewind-token` and run rollback clear the legacy row together with the qualified one.
