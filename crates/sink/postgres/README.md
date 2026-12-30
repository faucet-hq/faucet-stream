# faucet-sink-postgres

[![Crates.io](https://img.shields.io/crates/v/faucet-sink-postgres.svg)](https://crates.io/crates/faucet-sink-postgres)
[![Docs.rs](https://docs.rs/faucet-sink-postgres/badge.svg)](https://docs.rs/faucet-sink-postgres)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-sink-postgres.svg)](https://github.com/faucet-hq/faucet-stream#license)

PostgreSQL **sink** connector for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Writes JSON records to a Postgres table over a pooled `sqlx` connection, batching them into multi-row `INSERT` statements for high throughput.

> **Upgrading from 1.8.1 or earlier — `binary_encoding` now defaults to `base64`.**
> A string written to a `bytea` column is decoded from base64 (how every faucet
> source emits binary). Plain text written there used to be stored as is; it now
> fails its row — routed to the DLQ when a `dlq:` block is configured, otherwise
> failing the write. Set `binary_encoding: text` for columns fed plain text, or
> `binary_encoding: auto` for the previous per-value behaviour.

Reach for it whenever you want to land a faucet-stream source — a REST API, a CDC stream, a file, a queue — into Postgres with one declarative config and no glue code. Store records verbatim as a single `jsonb` column for schemaless ingestion, or map JSON keys straight onto typed table columns. With `write_mode: upsert` and a CDC source it becomes a live mirror; with `delivery: exactly_once` it commits records and a watermark in one transaction.

## Feature highlights

- **Two column-mapping modes** — **JSONB** stores each record as a single `jsonb` value (schemaless ingestion, query later with JSON operators); **AutoMap** maps top-level JSON keys directly onto typed table columns discovered from the Postgres catalog.
- **Multi-row `INSERT` batching** — each page is written with one multi-row `INSERT` per chunk; JSONB mode uses `unnest($1::jsonb[])`, AutoMap binds per-column casts. Auto-splits to stay under Postgres' 65 535 bind-parameter ceiling.
- **Write modes: upsert & delete** — merge or remove rows by key via `INSERT … ON CONFLICT (key) DO UPDATE` (AutoMap + a `UNIQUE`/`PRIMARY KEY` on the key columns required). Last-write-wins de-dup within a batch.
- **Effectively-once delivery** — records and a monotonic commit token UPSERT into a `_faucet_commit_token` watermark table inside the **same transaction**; resume skips already-committed pages.
- **Dead-letter queue** — per-row partial writes route missing/null-key rows to a configured DLQ while good rows still commit.
- **Connection pooling** — one `sqlx::PgPool` built once in `new()` and reused for every batch; `max_connections` is configurable.
- **Schema-qualified targets** — optional `schema` scopes both column discovery and the `INSERT` target, so a same-named table in another schema can't pollute the AutoMap column set.
- **Credential-safe logging** — the `Debug` impl masks `connection_url` with `***`.

## Installation

```bash
# As a library:
cargo add faucet-sink-postgres
cargo add tokio --features full

# Or via the umbrella crate:
cargo add faucet-stream --features sink-postgres

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features sink-postgres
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
      endpoint: /v1/users
  sink:
    type: postgres
    config:
      connection_url: postgres://writer:pass@localhost:5432/app
      table_name: users
      column_mapping: auto_map
```

```bash
faucet run pipeline.yaml
```

## Configuration reference

### Core

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `connection_url` | string | — *(required)* | PostgreSQL connection URL, e.g. `postgres://user:pass@host:5432/db`. Masked in logs. Under `faucet serve`, credentials, host, port, database and certificates come from the URL only: `PGPASSWORD`, the password file (`~/.pgpass` / `PGPASSFILE`), `PGHOST`, `PGPORT`, `PGDATABASE` and `PGAPPNAME` are not read; a URL with no user is refused while `PGUSER` is set, as is one with no client certificate while `PGSSLCERT` / `PGSSLKEY` is set, no root certificate while `PGSSLROOTCERT` is set, or no `options` while `PGOPTIONS` is set (`PGSSLMODE` still applies). Elsewhere (`faucet run`, a library) the `PG*` variables and the password file fill what the URL leaves out, as with libpq. |
| `table_name` | string | — *(required)* | Target table name. |
| `schema` | string | *(unset)* | Schema (namespace) qualifying `table_name`. When set, both AutoMap column discovery and the `INSERT` target `schema.table_name` explicitly. When unset, the table resolves against the connection's `search_path`. |
| `column_mapping` | `PostgresColumnMapping` | `{ jsonb: { column: "data" } }` | How to map JSON records to columns — see [Column mapping](#column-mapping). |

### Batching

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `batch_size` | int | `1000` | Maximum rows per multi-row `INSERT` (or per `COPY` under `write_method: copy`). **`0` = no batching** — the whole page is sent in one statement. See [Streaming & batching](#streaming--batching). |
| `max_connections` | int | `5` | Maximum connections in the `sqlx` pool. |
| `write_method` | `"insert" \| "copy"` | `"insert"` | How append-mode rows are shipped. `copy` uses the `COPY … FROM STDIN` bulk-load fast-path — see [Bulk load](#bulk-load-write_method-copy). |
| `binary_encoding` | `"base64"` \| `"text"` \| `"auto"` | `"base64"` | How a string written to a `bytea` column becomes bytes. `base64` decodes every value — how every faucet source emits binary — and fails the row when one is not base64; `text` stores every string's own bytes; `auto` decodes canonical base64, passes `\x…` hex through and stores any other string as text, so a text value that happens to be valid base64 (`"user"`, a hex digest) is decoded. Applies to the insert, `COPY` and key paths. **Upgrading:** before this default changed (it was `auto`), plain text or `\x…` hex written into `bytea` was stored as is; such pipelines now fail those rows — set `binary_encoding: text` (plain text) or `auto` (the old behaviour). |
| `write_timeout_secs` | int | `3600` | Longest one page write may wait on the server before it fails. A server that vanishes without closing the connection (failover, NAT or load-balancer idle eviction) would otherwise hang the run forever. `0` waits forever. Also bounds the commit-token read, schema reads and evolution, and the overwrite staging setup and abort; a scoped cleanup, a rollback and the overwrite commit (an `INSERT … SELECT` of the whole table) are not bounded, since they can legitimately run long. The driver has no TCP keepalive setting. |

### Write mode

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `write_mode` | `"append" \| "upsert" \| "delete"` | `"append"` | How records are applied. See [Write modes](#write-modes-upsert--delete). |
| `key` | `[string]` | `[]` | Key columns identifying a row. **Required and non-empty** for `upsert`/`delete`. Composite keys are supported. |
| `delete_marker` | `{ field, values: [string] }` | *(none)* | **Upsert only.** Records whose `field` equals one of `values` are deleted by key; all others are upserts. The marker field is stripped from upserted rows before writing. |

### Column mapping

`column_mapping` is the adjacently-tagged `PostgresColumnMapping` enum:

| Variant | YAML | Description |
|---------|------|-------------|
| `Jsonb { column }` | `{ jsonb: { column: data } }` | Insert each record as a single `jsonb` column (default name `"data"`). Uses `unnest($1::jsonb[])` for efficient batch inserts. |
| `AutoMap` | `auto_map` | Map top-level JSON keys directly to table columns. Column names + types are discovered from the catalog, scoped (via `to_regclass`) to exactly the relation the `INSERT` targets. Only keys matching existing columns are inserted (names are case-sensitive, as the sink quotes them); extra keys are ignored — configure a `schema:` drift policy to add or quarantine them. A record matching **no** column is an error: `write_batch` fails, and `write_batch_partial` reports that row as failed so it reaches the DLQ. |

## Examples

### JSONB mode — store entire records in one column

Ideal for schemaless ingestion: store raw JSON and query it later with Postgres' JSONB operators.

```sql
CREATE TABLE raw_events (
    id         SERIAL PRIMARY KEY,
    data       JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);
```

```yaml
sink:
  type: postgres
  config:
    connection_url: postgres://writer:s3cret@db.example.com:5432/analytics
    table_name: raw_events
    column_mapping:
      jsonb:
        column: data
    batch_size: 1000
    max_connections: 5
```

### AutoMap mode — map JSON keys to typed columns

Discovers column names and types from the table schema and maps matching JSON keys. A field present only in some records is still written; on an append, rows missing a column bind SQL `NULL`. An **upsert** writes each row's own columns only, so a column a row omits keeps its stored value (a postgres-cdc event leaves an unchanged TOAST column out of `after`, and the mirror keeps it).

A `bytea` column takes a **base64** string — how every faucet source emits binary — as its decoded bytes; a value that is not base64 fails its row (DLQ-routable). Set `binary_encoding: text` for a column fed plain text, or `auto` to decode only values that look like base64 and pass `\x…` hex and other strings through.

```sql
CREATE TABLE events (
    user_id   TEXT,
    event     TEXT,
    timestamp TIMESTAMPTZ,
    amount    NUMERIC
);
```

```yaml
sink:
  type: postgres
  config:
    connection_url: postgres://writer:s3cret@db.example.com:5432/analytics
    table_name: events
    column_mapping: auto_map
    batch_size: 1000
    max_connections: 10
```

### CDC mirror — upsert with a delete marker

Pair a CDC source (run through the `cdc_unwrap` transform) with `write_mode: upsert` to keep a destination table in lock-step with the source.

```yaml
pipeline:
  source:
    type: postgres-cdc
    config:
      connection_url: postgres://faucet:faucet@localhost:5432/appdb
      slot_name: faucet_slot
      publication_name: faucet_pub
  sink:
    type: postgres
    config:
      connection_url: postgres://writer:pass@localhost:5432/warehouse
      table_name: users
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
      delete_marker:
        field: __op
        values: [d]
```

The destination must define the key as a constraint, e.g. `CREATE TABLE users (id INT PRIMARY KEY, name TEXT, email TEXT)`.

### High-throughput pool

```yaml
sink:
  type: postgres
  config:
    connection_url: postgres://writer:pass@db-primary.internal:5432/warehouse
    table_name: metrics
    column_mapping: auto_map
    max_connections: 20
    batch_size: 1000
```

## Streaming & batching

The sink re-chunks each incoming `StreamPage` so individual multi-row `INSERT` statements stay well under Postgres' per-statement bind-parameter limit.

- **`batch_size > 0`** (default `1000`) — slice the incoming page into `batch_size`-row chunks, one multi-row `INSERT` per chunk. **`1000` is the recommended value** — Postgres' multi-row `INSERT` sweet spot. AutoMap binds one parameter per column per row; the sink sub-splits each chunk further so `rows × columns` never exceeds Postgres' 65 535 bind-parameter ceiling, so a wide table never causes a rejected statement. JSONB mode binds a single `jsonb[]` array regardless of row count.
- **`batch_size = 0`** — the "no batching" sentinel: the entire upstream page is forwarded in a single logical write. Use it when the source already emits Postgres-tuned page sizes. AutoMap still sub-splits internally to respect the 65 535-parameter ceiling.

`batch_size` is purely a chunk-size knob — connection pooling, identifier quoting, and JSONB vs AutoMap behaviour are unchanged.

This connector reports observability metrics under the label `connector="postgres"`.

## Bulk load (`write_method: copy`)

For **append-mode bulk loads**, set `write_method: copy` to ship rows via
`COPY … FROM STDIN (FORMAT text)` instead of multi-row `INSERT` — typically
**5–10× faster** at the destination, because `COPY` skips per-statement
planning/binding overhead entirely (issue #308).

```yaml
sink:
  type: postgres
  config:
    connection_url: ${env:PG_URL}
    table_name: events
    column_mapping: auto_map     # jsonb mapping works too
    write_method: copy
```

Semantics are identical to the `INSERT` path — same rows, same target, same
durability. The server parses every field with the destination column's
*input function*, exactly like the `INSERT` path's `$N::<udt>` casts, so
timestamps, numerics, booleans, and JSONB all land the same way. Values are
escaped for COPY's text format (tabs, newlines, backslashes, control
characters), and the column set is the same union-of-present-fields the
`INSERT` path computes (columns absent from every record keep their
`DEFAULT`).

Restrictions and interactions:

- **Append-only.** `COPY` has no `ON CONFLICT`, so `write_method: copy` +
  `write_mode: upsert|delete` is rejected at config load with a typed error.
- **All-or-nothing per batch.** One bad row fails the whole `COPY` batch —
  the same behaviour as a failed multi-row `INSERT`. With a `dlq:` block the
  DLQ router's `on_batch_error` policy applies (`dlq_all` routes the failed
  page's rows to the DLQ; `propagate` aborts the run).
- **Exactly-once is unaffected.** Under `delivery: exactly_once` the
  watermark path (`write_batch_idempotent`) always uses the
  `INSERT`/transaction machinery regardless of `write_method`, because the
  page and its commit token must land in one atomic transaction.

## Destination tuning

Knobs that make bulk loads dramatically faster but change durability or
consistency guarantees are **left to you on the destination** — faucet never
flips them silently:

- **`UNLOGGED` tables** — skip WAL entirely for the target table. Fastest
  possible ingest; the table is truncated on crash recovery and is not
  replicated. Suitable for staging tables you can re-load.
- **`SET synchronous_commit = off`** (per session/role/database) — commits
  return before WAL reaches disk. A crash can lose the last few transactions
  (no corruption). Often a large win on spinning disks or busy WAL devices.
- **Drop/disable indexes and constraints before the load, rebuild after** —
  index maintenance frequently dominates bulk-insert cost; one bulk rebuild
  is much cheaper than a million incremental updates.

See the [throughput tuning guide](https://faucet-hq.github.io/faucet-stream/cookbook/tuning/)
for the full decision table.

## Write modes (upsert / delete)

By default the sink **appends** every record. Set `write_mode` to `upsert` or `delete` to merge or remove rows by a key instead.

Requirements (validated in `PostgresSink::new`, before any connection is made):

- **`column_mapping: auto_map` is required.** Upsert/delete match on real columns, so the key columns must be table columns — not fields buried inside a JSONB blob.
- **The `key` columns must carry a `UNIQUE` or `PRIMARY KEY` constraint**, since upsert is implemented with `INSERT … ON CONFLICT (key) DO UPDATE SET …` (non-key columns set from `EXCLUDED`; if every column is a key column the clause degrades to `DO NOTHING`). Without the constraint Postgres rejects the `ON CONFLICT` target.

Semantics:

- **Last-write-wins within a batch.** When the same key appears multiple times in one `write_batch` call, the records are de-duplicated to a single effective action (the final one), so a single statement never hits the same `ON CONFLICT` target twice. A delete after an upsert (or vice-versa) for the same key resolves to whichever came last.
- **`write_mode: delete`** routes every record to a delete by key.
- A record missing a key column (or with a `null` key value) fails with a typed `Sink` error. When a `dlq:` block is configured the good rows are still written (upserts + deletes applied) and only the missing/null-key rows are routed to the DLQ per-row; without a DLQ the whole batch fails.

The `cdc_unwrap` transform pairs naturally with upsert — it normalizes a CDC envelope into a flat row plus a `__op` marker (`"u"`/`"d"`) that the `delete_marker` matches. See the [upsert cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/).

## Effectively-once delivery

`PostgresSink` implements `Sink::supports_idempotent_writes` (returns `true`) and the two companion hooks:

- `write_batch_idempotent(records, scope, token)` — writes `records` and UPSERTs the `token` into a `_faucet_commit_token(scope TEXT, token TEXT)` watermark table inside the **same transaction**, so both either commit together or neither does.
- `last_committed_token(scope)` — reads the current watermark so the pipeline skips already-committed pages on resume.

To use effectively-once delivery, set `delivery: exactly_once` and pair this sink with a CDC source (`postgres-cdc`, `mysql-cdc`, `mongodb-cdc`) plus a `state:` block. A DLQ is not permitted in effectively-once mode. All four requirements are validated at config-load time (`faucet validate`) before any run starts.

```yaml
version: 1
pipeline:
  source:
    type: postgres-cdc
    config:
      connection_url: postgres://faucet:faucet@localhost:5432/appdb
      slot_name: faucet_slot
      publication_name: faucet_pub
  sink:
    type: postgres
    config:
      connection_url: postgres://writer:pass@localhost:5432/warehouse
      table_name: change_events
      column_mapping: auto_map
  state:
    type: file
    config:
      path: ./state
delivery: exactly_once
```

`delivery: exactly_once` and `write_mode: upsert` compose — the upsert and the commit-token UPSERT commit in the same transaction. See the [effectively-once delivery cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/#effectively-once-delivery).

## Schema evolution

`PostgresSink` reports its live destination schema via `current_schema()` (read from `pg_catalog`, including `attnotnull` so nullability round-trips), so the pipeline-level `schema:` policy can detect drift between an incoming page's top-level shape and the real table. All five `on_drift` modes (`warn` / `ignore` / `quarantine` / `fail` / `evolve`) work against this sink in `auto_map` mode. In JSONB-column mode the table's columns are not the record's fields, so the sink reports no schema and a `schema:` policy is inert.

Under `on_drift: evolve`, `PostgresSink::evolve_schema()` applies additive DDL in one connection:

- **New columns** → `ALTER TABLE … ADD COLUMN IF NOT EXISTS` (idempotent).
- **Lossless widenings** (e.g. integer → number) → `ALTER COLUMN … TYPE` — gated on `allow_type_widening`. An integer column that starts receiving fractions becomes exact `numeric`, never `double precision`, so stored values above 2^53 keep every digit.
- **Nullability relaxations** (a previously `NOT NULL` column absent from the page) → `ALTER COLUMN … DROP NOT NULL`.

Incompatible changes (narrowing / type swaps) are never auto-applied — they are routed by `on_incompatible` (`fail` or `quarantine`). See the [schema-drift cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/schema-drift/).

## Dead-letter queue

The sink overrides `Sink::write_batch_partial`, so when a `dlq:` block is configured the router gets per-row outcomes: good rows commit and only the failing rows (e.g. missing/null key columns under `write_mode: upsert`/`delete`) are wrapped in a DLQ envelope and routed to the DLQ sink — the batch is not aborted. Without a DLQ, a row failure fails the whole batch. See the [DLQ cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/).

## Config loading & schema introspection

Load from YAML/JSON, environment variables, or a `.env` file via `faucet_core::config`:

```rust
use faucet_core::config::{load_json, load_env_file};
use faucet_sink_postgres::PostgresSinkConfig;

let config: PostgresSinkConfig = load_json("config.json")?;
let config: PostgresSinkConfig = load_env_file(".env", "PG_SINK")?;
```

```env
# .env (prefix PG_SINK)
PG_SINK_CONNECTION_URL=postgres://writer:s3cret@db.example.com:5432/analytics
PG_SINK_TABLE_NAME=raw_events
PG_SINK_COLUMN_MAPPING='{"jsonb":{"column":"data"}}'
PG_SINK_BATCH_SIZE=1000
PG_SINK_MAX_CONNECTIONS=5
```

Inspect the full JSON Schema with:

```bash
faucet schema sink postgres
```

## Library usage

```rust
use faucet_core::{Pipeline, Sink};
use faucet_sink_postgres::{PostgresColumnMapping, PostgresSink, PostgresSinkConfig};
use serde_json::json;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let config = PostgresSinkConfig::new("postgres://writer:pass@localhost:5432/app", "events")
    .column_mapping(PostgresColumnMapping::AutoMap)
    .with_batch_size(1000)
    .max_connections(10);

let sink = PostgresSink::new(config).await?;

let records = vec![
    json!({"user_id": "u1", "event": "purchase", "amount": 29.99}),
    json!({"user_id": "u2", "event": "signup"}), // missing "amount" → NULL
];
let rows = sink.write_batch(&records).await?;
println!("wrote {rows} rows");
# Ok(())
# }
```

Drive it from a full pipeline:

```rust
use faucet_core::Pipeline;
use faucet_source_rest::{RestStream, RestStreamConfig};
use faucet_sink_postgres::{PostgresColumnMapping, PostgresSink, PostgresSinkConfig};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let source = RestStream::new(RestStreamConfig::new("https://api.example.com", "/v1/users"));
let sink = PostgresSink::new(
    PostgresSinkConfig::new("postgres://writer:pass@localhost:5432/app", "users")
        .column_mapping(PostgresColumnMapping::AutoMap),
)
.await?;

let result = Pipeline::new(source, sink).run().await?;
println!("transferred {} records", result.records_written);
# Ok(())
# }
```

## How it works

- A `sqlx::PgPool` is created once in `PostgresSink::new()` with the configured `max_connections` and reused for every batch.
- `write_batch()` slices records into `batch_size` chunks (or forwards the whole slice when `batch_size = 0`) and inserts each chunk with a single multi-row `INSERT` in its own transaction.
- **JSONB mode** inserts via `INSERT INTO table (col) SELECT * FROM unnest($1::jsonb[])` — one bound array, no per-row parameters.
- **AutoMap mode** queries each column's name **and underlying type** (`udt_name`) from the catalog, scoped via `to_regclass` to exactly the relation the `INSERT` targets (the configured `schema`, else the `search_path`-resolved table). A multi-row `INSERT INTO ... VALUES ($1::int4, $2::timestamptz), ...` is built dynamically with a per-column cast; each value is bound as text so the destination column's input function parses it — numbers, booleans, timestamps, uuids, and `json`/`jsonb` columns all land in their native types. An offset-bearing instant bound for a `timestamp` or `time` column (no zone) — on the INSERT and COPY paths alike — is written as its UTC wall time (`2026-09-18T12:00:00+02:00` → `2026-09-18 10:00:00`), since PostgreSQL ignores the offset there; `timestamptz` receives the instant unchanged. The column set is the **union** of record keys across the batch (in declared table order); on an append a row missing a column binds SQL `NULL`, while an upsert groups rows by the columns they carry and updates only those.
- All identifiers (table + column names) are quoted with `quote_ident()` to prevent SQL injection.

## Lineage dataset URI

`postgres://<host>:<port>/<db>?table=<schema.table>` (credentials stripped) — e.g. `postgres://host:5432/app?table=public.orders`.

## Feature flags

This crate has no optional features of its own; enable it in the CLI/umbrella via the `sink-postgres` feature.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| Connection refused / auth failed | Check the `connection_url` host/port/credentials and that the role can connect to the target database. The URL is masked in logs, so verify it in the config. |
| `Sink` error: upsert/delete requires `auto_map` | `write_mode: upsert`/`delete` only works in AutoMap mode. Set `column_mapping: auto_map`. |
| `ON CONFLICT` rejected / no unique constraint | The `key` columns need a `UNIQUE` or `PRIMARY KEY` constraint on the table. Add one, e.g. `ALTER TABLE t ADD PRIMARY KEY (id)`. |
| `key` empty for upsert/delete | `key` must be non-empty for `upsert`/`delete`. List the key column(s), e.g. `key: [id]`. |
| Rows silently dropped (AutoMap) | A record had no keys matching existing columns — logged as a warning. Verify the JSON keys match column names (case-sensitive). Extra keys are ignored by design. |
| Wrong table picked up | A same-named table exists in another schema on the `search_path`. Set `schema:` explicitly to disambiguate. |
| Statement rejected with too many parameters | Hit the 65 535 bind-parameter ceiling. AutoMap auto-splits to stay under it; if you still see this, lower `batch_size` (very wide tables). |
| Missing/null key rows fail the whole batch | Without a `dlq:` block, a row missing a key column aborts the batch. Configure a DLQ to route just the bad rows, or ensure keys are present and non-null. |
| `binary_encoding: base64 — value is not base64` | A `bytea` column received plain text or `\x…` hex. Since `base64` became the default, set `binary_encoding: text` for plain text or `auto` for the previous per-value behaviour. |
| Effectively-once config rejected at validate | Effectively-once requires a CDC source + idempotent sink + `state:` block + no `dlq:`. `faucet validate` names the missing requirement. |

## See also

- [Sinks reference](https://faucet-hq.github.io/faucet-stream/reference/connectors/) — capability matrix across all connectors.
- [Upsert cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/) — write modes and CDC mirroring.
- [Effectively-once delivery](https://faucet-hq.github.io/faucet-stream/cookbook/state/#effectively-once-delivery) — state, watermarks, supported source/sink set.
- [Dead-letter queue cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/) — routing bad rows.
- [`faucet-source-postgres`](https://crates.io/crates/faucet-source-postgres) — the matching query source.
- [`faucet-source-postgres-cdc`](https://crates.io/crates/faucet-source-postgres-cdc) — the CDC source that pairs with upsert/effectively-once.


## Auto-create (`create_table`)

`create_table` (**default `true`**, #580) creates the target table from the
first written page's inferred columns when it does not exist — a first-ever
sync cannot assume the destination is already there. Every inferred column is
created **nullable**: a column present in page 1 is not required forever, and a
`NOT NULL` inferred from one page fails page 2 the first time a record omits
the field (narrowing later is the `schema:` drift policy's job).

Set `create_table: false` to require a pre-existing target; a missing one then
fails fast with the same error every table sink raises, naming both ways out.

Concurrent first writes are safe (#828): backfill windows or matrix rows that
create the same schema, table, commit-token table or rollback journal at once
serialize on a transaction-scoped advisory lock per schema
(`pg_advisory_xact_lock`), so none fails with a duplicate-key error on the
catalog. A race lost to a creator outside faucet is retried.

## Declared column types

When the run's source declares its column types (a SQL query source, #955 — see [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types)), a table this sink creates types each declared column from the declaration instead of from the first page: `bigint`, `double precision`, `boolean`, `text`, `numeric(p,s)` (`numeric` without precision), `date`, `time`, `timestamptz` / `timestamp`, `uuid`, `bytea`, `jsonb`. A declared column whose first-page values do not fit its type keeps the inferred type; an existing table is never retyped. With a complete declaration a run that writes nothing creates the empty, typed table.

## Batch atomicity

What a failed write leaves behind (#737): **atomic** for a JSONB-column append with `batch_size: 0`, or `write_mode: upsert|delete` when journaled for rollback; otherwise **best-effort** — appends commit one transaction per `batch_size` chunk, so a page of several chunks can land in part (the declaration stays best-effort for every configuration it does not list, even where a page happens to fit one transaction). `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Declares write modes `append` / `upsert` / `delete` / `overwrite`, idempotent (exactly-once) writes, keyed upsert, schema evolution with a reported schema, and a scoped `overwrite.scope`. Upsert, delete, keyed upsert, schema evolution, cleanup and rollback need `column_mapping: auto_map`; JSONB mode declares `append` / `overwrite` and a schemaless destination. Keyed dedup needs `write_mode: upsert|delete` with a `key`. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every sink operation runs through the pipeline's `CallContext` (#880) as one backend call named after the operation (`write_batch`, `write_batch_partial`, `write_batch_idempotent`, `last_committed_token`, the overwrite, schema, cleanup and rollback steps): the run's deadline ends it promptly and its transaction rolls back, `write_timeout_secs` still bounds it, and it counts as one round trip with that `op` in `faucet_sink_roundtrips_total`. The sink never retries a write itself; a `resilience:` policy retries a page only when the write is replay-safe (a keyed upsert).

## Shared SQL layer

This sink runs on [`faucet-common-sql`](../../common/sql/README.md)'s
`SqlSinkEngine` with the `Postgres` dialect (RFC 0013, #884): column mapping
(exact names — PostgreSQL's quoted identifiers are case-sensitive), the union column set of an append, one upsert per set of carried
columns, page-ordered keyed groups with the rollback journal written first,
statements chunked under the parameter limit, create-table and evolution DDL,
the scoped-cleanup sequence, the commit-token write and the row report all come
from the engine, so they behave the same here as in every other SQL sink. The
sink supplies the connection (an executor over its driver) and keeps its own
transactions, the `COPY` path and the overwrite swap.

## How it is built

The sink runs on the SQL family driver (RFC 0014): `PostgresDriver` implements
`faucet_common_sql::SqlDriver` — the transactions, the `to_regclass` probes,
the target and commit-token DDL under the bootstrap advisory lock, `COPY` and
the JSONB `unnest` insert, the `LIKE` staging clone and the transactional swap
(scoped or full), the `pg_catalog` reads, the `bytea` per-row refusal, the
`write_timeout_secs` bound and the rollback journal — and `SqlSinkDriver`
drives writes, per-row outcomes, the exactly-once commit, cleanup, the
overwrite lifecycle and schema evolution from it. `PostgresSink` wraps it in a
`DriverSink`, so its capabilities follow the driver's primitives. Each append
chunk and each keyed page is written in its own transaction. The public type
and config are unchanged.

## TLS

TLS is configured in the connection URL: `sslmode=disable|prefer|require|verify-ca|verify-full`,
`sslrootcert=<CA PEM>`, and `sslcert=` / `sslkey=` for a client certificate.

**Known issue (#974):** with sqlx 0.8.6, `sslmode=verify-ca` also verifies the
hostname, so it behaves like `verify-full`: connecting by an IP address or a
name the certificate does not list fails with `certificate not valid for
name`. Connect by a name on the certificate, or use `verify-full`, until a
fixed sqlx release is in use.

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.

## Overwrite (`write_mode: overwrite`)

Full-refresh: each run atomically **replaces** the whole table. Writes are
staged into a `LIKE … INCLUDING DEFAULTS INCLUDING GENERATED` clone
(`{table}__faucet_ovw`) and swapped in one transaction (`TRUNCATE` +
`INSERT … SELECT` + `DROP`) only after the run succeeds, so a mid-run failure leaves the previous rows intact. No `key` is
needed; a missing target is created by the first run
(staged from the first page, then renamed into place at commit — a failed first
run leaves no table) when `create_table: true`. See the
[Overwrite cookbook](../../../docs/site/src/content/docs/cookbook/upsert.md).

**Scoped / windowed overwrite (#518):** add a `scope: { window: { column, from, to } }`
to replace only the rows in a half-open `[from, to)` window — the swap becomes
`DELETE FROM target WHERE <window>; INSERT … SELECT … WHERE <window>` in one
transaction, leaving out-of-window rows intact. A staged row outside the window
fails the commit (nothing is replaced): inserting it would duplicate a row the
delete never touched, so filter the source to the window.

**Identity, generated and referenced tables.** Generated columns are recomputed
by the table rather than copied. Identity columns keep the values the records
carry (`OVERRIDING SYSTEM VALUE`), and records that omit them get values from
the table's own sequence. A target other tables reference by foreign key is
emptied with `DELETE` under deferred constraints instead of `TRUNCATE` (which
PostgreSQL refuses): children that reference a key the run brings back stay
valid, any other reference fails the swap. Deferring only reaches a foreign key
declared `DEFERRABLE` (with `ON DELETE NO ACTION`); a default (`NOT DEFERRABLE`)
or `ON DELETE RESTRICT` key is checked the moment the rows are deleted, so a
target referenced by one whose table holds references is refused before the run
loads anything — declare the key `DEFERRABLE`, or use `write_mode: upsert`. A reference with `ON DELETE CASCADE`,
`SET NULL` or `SET DEFAULT` is refused before the run loads anything, because
replacing the rows would change the referencing table.

**Long table names.** Staging and previous-copy names stay within PostgreSQL's
63-byte identifier limit: a longer name is cut and tagged with a hash of the
table name, so it can never collide with the target or with each other.


**Leftover staging.** `overwrite_staging_exists()` probes for the `<table>__faucet_ovw` table read-only; `faucet status --probe` uses it to report staging a crashed or aborted overwrite left behind (`present` / `absent`). Under the CLI each overwrite run stages in its own `<table>__faucet_ovw_<token>` (the run token is shared by the run's begin, writer and commit instances, so a concurrent overwrite of the same table neither drops nor shares it); the probe then also reports any run's tokened staging. A run's begin drops the untokened `<table>__faucet_ovw` and another run's tokened staging only once that run's token is more than 7 days old (an abandoned crash); a younger one may still be in use and is left alone.

## Rollback (`faucet rollback`, #706)

With a top-level `rollback:` block in the pipeline config, every run of this
sink (column mapping only) is **undoable**: the run-id column
(`_faucet_run_id`, via `metadata_columns`) is stamped, the before-image of
every key an upsert / delete touches is journaled into `_faucet_run_journal`
**in the same transaction** as the write, and an overwrite keeps the replaced
table as `<table>__faucet_prev` (a `CREATE TABLE … AS SELECT` inside the swap transaction). `faucet rollback --run <id>` then
deletes the run's appended rows, restores the journaled before-images, or
swaps the previous table back — refusing (unless `--force`) when a later run
changed the same keys, or when another journaled run (of any pipeline or row) deleted a
key it changed — and rewinds the row's bookmark and exactly-once
watermark. For a scoped overwrite (`scope:`) only the window is checked and
restored: rows outside it keep their earlier run ids without blocking the
rollback, and stay as they are. Sink hooks: `supports_rollback`, `rollback_run`, `forget_run`,
`rewind_commit_token`, `readback_source` (the `postgres` source config
`faucet verify` reads the destination back with). See the [rollback
cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/rollback/).

**Idempotent undo (tombstones).** A committed undo leaves one row in
`_faucet_run_journal` (`table_name = '__faucet_tombstone__'`, `key_json` naming
the destination) written in the same transaction as the undo: the undo runs in one transaction that also writes the tombstone. A repeat
of `rollback_run` for the run answers from it (`applied`, note `already undone
(tombstone)`, the first undo's counts) without touching the destination, so an
interrupted rollback is finished by retrying it, even though the journal rows or
the kept previous table are gone. `forget_run` removes it.

Restores are exact: each journaled image is expanded server-side with
`jsonb_populate_record` into the table's row type, so NUMERIC, timestamps and
JSON documents come back digit for digit. Generated columns are left to the
table, and the previous copy of an overwrite is swapped back the same way the
overwrite itself swaps (identity values kept, `DELETE` for a referenced table).

## Safety notes

- The overwrite swap takes `SHARE ROW EXCLUSIVE` on the target (bounded by
  `write_timeout_secs`) and rechecks foreign keys under it, in the windowed
  (`scope`) branch too, so a foreign key added after staging cannot cascade into
  a child table. The role needs the privilege the swap already needs
  (`TRUNCATE` / `DELETE`).
- Scoped cleanup and the rollback journal bind `bytea` scope and key values
  through `binary_encoding`, exactly as writes do.
- `COPY` and the JSONB insert fail the page when the database reports fewer rows
  than were sent (a `BEFORE INSERT` trigger returning NULL), so the page and its
  token are not committed.

## `allow_suppressed_inserts`

Default `false`: an append whose `INSERT` / `COPY` the database acknowledges with
fewer rows than it carried (a row-suppressing trigger or rule) fails the page and
rolls it back. Set `true` where suppression is intended: the shortfall is logged,
counted in `faucet_sql_suppressed_rows_total{connector}` and reported as skipped
rows. Any shortfall between the rows offered and written then counts as skipped,
whatever its cause. Upserts and deletes are never checked (they may affect 0 or 2 rows).

## Exactly-once watermark key

Under `delivery: exactly_once` the sink stores its commit token under the pipeline scope **qualified by the destination**: the sink's `dataset_uri()` text, with credentials redacted (so rotating a password changes nothing). Two destinations that share a pipeline scope therefore never share a watermark.

- **Changing the destination text starts a new key.** Editing the host, database, schema or table spelling in the sink config makes the next run look under a new key. With no earlier row it resumes from the state store's position; a page the sink had committed but the state store had not yet recorded can then be written once more (a duplicate, never a skipped page).
- **A watermark from an earlier release** (stored under the bare scope) is read once on resume and is never deleted. At or below the state store's position it is ignored. Exactly one page ahead of it (the crash window), it is copied into the qualified key when the sink destination is static, and refused when the destination contains run-time tokens or `params:`. More than one page ahead it is refused whatever the destination, with a message naming both positions: restore the state store, or remove the legacy token row. A run is never resumed silently past pages this sink did not write.
- `faucet state reset --rewind-token` and run rollback clear the legacy row together with the qualified one.
