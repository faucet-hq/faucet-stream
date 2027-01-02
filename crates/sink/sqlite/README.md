# faucet-sink-sqlite

[![Crates.io](https://img.shields.io/crates/v/faucet-sink-sqlite.svg)](https://crates.io/crates/faucet-sink-sqlite)
[![Docs.rs](https://docs.rs/faucet-sink-sqlite/badge.svg)](https://docs.rs/faucet-sink-sqlite)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-sink-sqlite.svg)](https://github.com/faucet-hq/faucet-stream#license)

**SQLite** sink for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Writes JSON records into a SQLite table — either as serialized JSON text in a single column, or with top-level JSON keys auto-mapped to real table columns.

Reach for it when you want a zero-dependency, embedded landing table on local disk (or in memory) — a fast, transactional destination for events, change-data-capture mirrors, dev/test fixtures, or any pipeline that just needs a queryable file. Each chunk commits inside one `BEGIN`/`COMMIT` transaction (keyed writes are one transaction per page), so a failed chunk never leaves rows of itself behind — see [Batch atomicity](#batch-atomicity) for what a failed page leaves.

## Feature highlights

- **Two write strategies** — store each record as a serialized JSON text value (`json` mode), or auto-map top-level JSON keys directly onto table columns (`auto_map` mode) discovered via `PRAGMA table_info`.
- **Transactional batches** — every chunk is one multi-row `INSERT` wrapped in a `BEGIN`/`COMMIT`, so a batch commits all-or-nothing.
- **High write throughput** — multi-row INSERTs, WAL journal mode, and a configurable `busy_timeout` (60 s by default) keep the single writer fast and lock-tolerant.
- **Parameter-limit aware** — in `auto_map` mode the sink splits each chunk so `rows × columns` never exceeds SQLite's `SQLITE_MAX_VARIABLE_NUMBER`, so wide tables never fail with "too many SQL variables".
- **Native-typed binds** — in `auto_map` mode strings bind as `TEXT`, JSON numbers as `INTEGER`/`REAL`, booleans as `INTEGER` 0/1; arrays/objects bind as JSON text — so column affinity round-trips correctly. A non-integer number bound for a `TEXT`-affinity column (`TEXT`, `VARCHAR`, `CLOB`) goes as its shortest decimal text, because SQLite itself would render a bound `REAL` there with 15 significant digits and drop the rest.
- **Write modes** — `append` (default), `upsert` (`INSERT … ON CONFLICT … DO UPDATE`), and `delete`, all keyed on a UNIQUE/PRIMARY KEY column set.
- **Effectively-once delivery** — pairs with a CDC source to commit records and a watermark token in one transaction.
- **Dead-letter queue** — per-row error reporting routes failing rows to a DLQ instead of failing the whole batch.

## Installation

```bash
# As a library:
cargo add faucet-sink-sqlite
cargo add tokio --features full

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features sink-sqlite

# Or via the umbrella crate:
cargo add faucet-stream --features sink-sqlite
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
      endpoint: /v1/events
  sink:
    type: sqlite
    config:
      database_url: /data/app.db
      table_name: events
      column_mapping: auto_map
```

```bash
faucet run pipeline.yaml
```

## Configuration reference

### Core

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `database_url` | string | — *(required)* | SQLite database URL. A file path (`/tmp/app.db`), a `sqlite:` URL, or `sqlite::memory:` for an in-memory database. The file (and parent dirs) is created if missing. |
| `table_name` | string | — *(required)* | Target table name. Created from the first page when missing and `create_table: true`. |
| `column_mapping` | `SqliteColumnMapping` | `{ json: { column: "data" } }` | How JSON records map to columns — see [Column mapping](#column-mapping). |

### Batching & pooling

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `batch_size` | int | `1000` | Maximum rows per multi-row INSERT. **`0` = no batching** (write the whole page in one transaction). See [Streaming & batching](#streaming--batching). |
| `max_connections` | int | `1` | Connections in the pool. SQLite serializes writers at the file level, so one writer is the safe default — a multi-connection pool against one file races for the write lock and risks `SQLITE_BUSY`. Connections open in WAL mode with the `busy_timeout_secs` wait, so raising this lets extra connections read concurrently with the single writer. |
| `busy_timeout_secs` | int | `60` | How long a write waits for another connection's write lock before failing with `SQLITE_BUSY`. Several pipelines writing one file (matrix rows, mirrored tables) wait for each other's transactions; raise it when one transaction (a large page, an overwrite commit) can take longer. |

### Write mode

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `write_mode` | `"append"` \| `"upsert"` \| `"delete"` | `"append"` | Write semantics. Upsert/delete require `column_mapping: auto_map` and a UNIQUE/PRIMARY KEY on `key`. See [Write modes](#write-modes-upsert--delete). |
| `key` | `[string]` | `[]` | Key column(s) for upsert/delete. Required and non-empty when `write_mode` is not `append`. |
| `delete_marker` | `{ field: string, values: [string] }` | absent | `upsert` only: rows whose `field` matches one of `values` are routed to `DELETE`; the marker field is stripped from upsert rows. |

### Column mapping (`SqliteColumnMapping`)

| Variant | YAML | Description |
|---------|------|-------------|
| `Json { column }` | `{ json: { column: "data" } }` | Insert each record as a serialized JSON text string in a single column. The column name defaults to `"data"`. |
| `AutoMap` | `auto_map` | Map top-level JSON keys directly to table columns, discovered via `PRAGMA table_info(table_name)`. Fields match columns exactly, else ignoring ASCII case (SQLite column names are case-insensitive). Fields matching no column are not written and reported once per sink in a warning — configure a `schema:` drift policy to add or quarantine them. A record matching **no** column is an error: `write_batch` fails, and `write_batch_partial` reports that row as failed so it reaches the DLQ. |

## Examples

### JSON-column mode — store records as serialized JSON text

```sql
CREATE TABLE raw_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    data TEXT NOT NULL,
    created_at TEXT DEFAULT (datetime('now'))
);
```

```yaml
sink:
  type: sqlite
  config:
    database_url: /data/analytics.db
    table_name: raw_events
    column_mapping:
      json:
        column: data
    batch_size: 1000
```

### AutoMap mode — map JSON keys to table columns

```sql
CREATE TABLE events (
    user_id TEXT,
    event TEXT,
    amount REAL,
    created_at TEXT DEFAULT (datetime('now'))
);
```

```yaml
sink:
  type: sqlite
  config:
    database_url: /data/analytics.db
    table_name: events
    column_mapping: auto_map
    batch_size: 1000
```

A record missing a column (e.g. `{"user_id": "u2", "event": "signup"}` with no `amount`) binds SQL `NULL` for that column.

### In-memory database for testing

```yaml
sink:
  type: sqlite
  config:
    database_url: "sqlite::memory:"
    table_name: test_table
    column_mapping: auto_map
```

## Streaming & batching

The SQLite sink re-chunks each incoming `StreamPage` to keep individual multi-row INSERT statements within SQLite's per-statement parameter limits and to amortise per-transaction overhead.

- **`batch_size > 0`** (default `1000`) — the sink slices the incoming records into `batch_size`-row chunks and issues one multi-row INSERT per chunk, each wrapped in its own `BEGIN`/`COMMIT` transaction. **`1000` is the recommended value**: large enough to amortise transaction overhead, small enough to stay well under SQLite's default `SQLITE_MAX_VARIABLE_NUMBER` (32766 since 3.32.0). In `auto_map` mode the sink also splits each chunk further so `rows × columns` never exceeds that limit, so a wide table never fails with "too many SQL variables" regardless of `batch_size`.
- **`batch_size = 0`** — the "no batching" sentinel. The entire upstream `StreamPage` is written in a single multi-row INSERT inside one transaction. Use this when the source already emits page sizes tuned for SQLite (e.g. a Postgres source with `batch_size: 1000`). Pages large enough to push the parameter count past SQLite's per-statement limit will fail at the prepare step.

`batch_size` is purely a chunk-size knob — transaction wrapping, identifier quoting, and per-record error reporting are unchanged.

## Write modes (upsert / delete)

By default the sink uses `write_mode: append` — every record is inserted as a new row. Two additional modes are available when `column_mapping: auto_map` is set and the target table has a `UNIQUE` or `PRIMARY KEY` constraint on the key column(s):

| Mode | Behaviour |
|------|-----------|
| `append` (default) | Insert every record unconditionally. |
| `upsert` | Insert-or-update by `key` (last-write-wins via `ON CONFLICT … DO UPDATE`). Optionally route delete-marked rows to `DELETE` via `delete_marker`. |
| `delete` | Delete every record by `key`. |

**Requirements:**

- `column_mapping` must be `auto_map` — key columns must be real table columns, not embedded inside a JSON blob.
- The table must have a `UNIQUE` or `PRIMARY KEY` constraint on the `key` column(s) so SQLite's `ON CONFLICT` clause can enforce uniqueness.
- Rows within a single batch are deduped by key (last-write-wins) before writing, so a batch never conflicts with itself.
- An upsert sets only the columns a record carries: a column the record omits keeps its stored value (records are grouped by the columns they carry, so a page of mixed shapes never writes NULL over a value).
- A row missing or null in a key column fails. With a `dlq:` block configured, the good rows are still written and only the missing/null-key rows are routed to the DLQ per-row; without a DLQ the whole batch fails.

### CDC mirror with upsert + delete marker

The standard CDC → mirror shape: a CDC source feeds change events, the `cdc_unwrap` transform normalizes them to a flat row plus a `__op` marker, and the sink upserts (or deletes flagged rows).

```yaml
pipeline:
  source:
    type: postgres-cdc
    config:
      connection_url: postgres://user:pass@localhost/db
      slot_name: faucet_slot
      publication_name: faucet_pub
  sink:
    type: sqlite
    config:
      database_url: /data/warehouse.db
      table_name: users
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
      delete_marker:
        field: __op
        values: [d, delete]
  state:
    type: file
    config:
      path: ./state
```

## Scoped cleanup

`SqliteSink` implements `Sink::supports_cleanup` (`true` in `auto_map` mode) and `Sink::cleanup_scope`, so an incremental sync can remove rows that were **deleted at the source** — something `write_mode: upsert` alone can never do, because a deleted record simply stops appearing in the feed.

The opt-in lives on the **source**: give it a completeness claim (`complete_for` with `on_missing: delete`) and use `write_mode: upsert` on this sink:

```yaml
pipeline:
  source:
    type: rest
    config: { url: "https://api.example.com/contacts/${contacts.id}/associations" }
    complete_for:
      scope: { contact_id: "${contacts.id}" }
      on_missing: delete
  sink:
    type: sqlite
    config:
      database_url: /data/warehouse.db
      table_name: contact_associations
      column_mapping: auto_map
      write_mode: upsert
      key: [contact_id, association_id]
```

After a successful, uncancelled invocation the sink deletes every row matching the claimed scope whose key this run did not write:

- The written keys are loaded into a `CREATE TEMP TABLE temp.faucet_cleanup_keys` (always referenced through the `temp` schema, so it can never collide with a real table of that name), and the delete is a single `DELETE … WHERE <scope> AND NOT EXISTS (SELECT 1 FROM temp.faucet_cleanup_keys …)`. Not `key NOT IN (…)`: the written-key set routinely exceeds SQLite's 32766 bind-variable limit.
- The whole thing runs in **one transaction**, so the delete is all-or-nothing — a partial delete would remove rows the run actually wrote.
- **An empty result set is not a no-op**: if the source reports the scope as empty, every row in that scope is deleted. That is the case the feature exists for.
- Scope and `key` columns are validated against `PRAGMA table_info` first, so a name that is not a real column fails with a clear error naming the column and table instead of a mid-`DELETE` SQL failure. They are written in **destination** column terms.
- Identifiers in every statement the sink issues are **backtick**-quoted, not double-quoted: SQLite's double-quoted-string misfeature would silently turn an unresolvable column into a string literal, and in a `DELETE` predicate that is the difference between an error and deleting the wrong rows (a `write_mode: delete` with a misspelt `key` used to delete nothing and report success).
- The key comparison puts the destination column on the left, so a key column declared `COLLATE NOCASE` compares the same way the upsert matched it.

`cleanup` requires `write_mode: upsert` with a non-empty `key`, and `column_mapping: auto_map` — a single JSON payload column has no real columns for the scope predicate to address.

## Effectively-once delivery

`SqliteSink` implements `Sink::supports_idempotent_writes` (returns `true`) and the two companion hooks:

- `write_batch_idempotent(records, scope, token)` — writes `records` and UPSERTs the `token` into a `_faucet_commit_token(scope TEXT, token TEXT)` watermark table inside the **same `BEGIN`/`COMMIT` transaction**, so both either commit together or neither does.
- `last_committed_token(scope)` — reads the current watermark so the pipeline skips already-committed pages on resume.

To use effectively-once delivery, set `delivery: exactly_once` and pair this sink with a CDC source (`postgres-cdc`, `mysql-cdc`, `mongodb-cdc`) plus a `state:` block. A DLQ is not permitted in effectively-once mode. All four requirements are validated at config-load time (`faucet validate`) before any run starts.

```yaml
pipeline:
  source:
    type: postgres-cdc
    config:
      connection_url: postgres://faucet:faucet@localhost:5432/appdb
      slot_name: faucet_slot
      publication_name: faucet_pub
  sink:
    type: sqlite
    config:
      database_url: /data/warehouse.db
      table_name: change_events
      column_mapping: auto_map
  state:
    type: file
    config:
      path: ./state
delivery: exactly_once
```

See the [Effectively-once delivery cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/#effectively-once-delivery) for full rationale and the supported source/sink set.

## Schema evolution

`SqliteSink` reports its live destination schema via `current_schema()` (read from `PRAGMA table_info`, including the `notnull` flag), so the pipeline-level `schema:` policy can detect drift between an incoming page's top-level shape and the real table. All five `on_drift` modes (`warn` / `ignore` / `quarantine` / `fail` / `evolve`) work against this sink in `auto_map` mode. In JSON-column mode the table's columns are not the record's fields, so the sink reports no schema and a `schema:` policy is inert.

Under `on_drift: evolve`, `SqliteSink::evolve_schema()` is **add-column only**, owing to SQLite's limited `ALTER TABLE` and dynamic typing:

- **New columns** → `ALTER TABLE … ADD COLUMN`. SQLite has no `ADD COLUMN IF NOT EXISTS`, so the current columns are read first and any already present is skipped (idempotent by pre-check).
- **Type widenings are a no-op** — under SQLite's dynamic typing a column already accepts a value of any type, so there is nothing to alter (logged once at `debug`).
- **Nullability relaxations are a no-op** — SQLite cannot drop a `NOT NULL` constraint in place (it would require a full table rebuild, out of scope here); the column is left as-is (logged once at `debug`).

Incompatible changes (narrowing / type swaps) are never auto-applied — they are routed by `on_incompatible` (`fail` or `quarantine`). See the [schema-drift cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/schema-drift/).

## Dead-letter queue

The sink reports per-row outcomes via `write_batch_partial`, so when a `dlq:` block is configured, rows that fail (e.g. a missing/null key column in upsert/delete mode) are wrapped in a DLQ envelope and routed to the configured DLQ sink while the rest of the batch still commits. Without a DLQ, a failing row fails the whole batch. See the [DLQ cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/).

## How it is built

The sink runs on the SQL family driver (RFC 0014): `SqliteDriver` implements
`faucet_common_sql::SqlDriver` — the `BEGIN IMMEDIATE` transactions, the
`sqlite_master` probes, the staging clone from the target's own `CREATE TABLE`
text, the swap, `PRAGMA table_info` reads and the rollback journal — and
`SqlSinkDriver` drives writes, per-row outcomes, the exactly-once commit,
cleanup, the overwrite lifecycle and schema evolution from it. `SqliteSink`
wraps it in a `DriverSink`, so its capabilities follow the driver's
primitives. The public type and config are unchanged.

## Config loading & schema introspection

Load from YAML/JSON or environment:

```rust
use faucet_core::config::{load_json, load_env_file};
use faucet_sink_sqlite::SqliteSinkConfig;

// From a JSON file
let config: SqliteSinkConfig = load_json("config.json")?;

// From an .env file with a prefix
let config: SqliteSinkConfig = load_env_file(".env", "SQLITE_SINK")?;
```

```env
SQLITE_SINK_DATABASE_URL=/data/analytics.db
SQLITE_SINK_TABLE_NAME=raw_events
SQLITE_SINK_COLUMN_MAPPING='{"json":{"column":"data"}}'
SQLITE_SINK_BATCH_SIZE=1000
SQLITE_SINK_MAX_CONNECTIONS=1
```

Inspect the full JSON Schema with:

```bash
faucet schema sink sqlite
```

## Library usage

```rust
use faucet_core::{Pipeline, Sink};
use faucet_sink_sqlite::{SqliteColumnMapping, SqliteSink, SqliteSinkConfig};
use serde_json::json;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let config = SqliteSinkConfig::new("/data/app.db", "events")
    .column_mapping(SqliteColumnMapping::AutoMap)
    .with_batch_size(1000)
    .max_connections(1);

let sink = SqliteSink::new(config).await?;

let records = vec![
    json!({"user_id": "u1", "event": "purchase", "amount": 29.99}),
    json!({"user_id": "u2", "event": "signup"}),
];
let rows_written = sink.write_batch(&records).await?;
println!("Wrote {rows_written} rows");
# Ok(())
# }
```

Building the upsert `WriteSpec` directly:

```rust
use faucet_core::{WriteMode, WriteSpec};
use faucet_sink_sqlite::{SqliteColumnMapping, SqliteSink, SqliteSinkConfig};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let config = SqliteSinkConfig {
    database_url: "sqlite:///data/warehouse.db".into(),
    table_name: "users".into(),
    column_mapping: SqliteColumnMapping::AutoMap,
    batch_size: 1000,
    max_connections: 1,
    write: WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".to_string()],
        delete_marker: None,
    },
};
let sink = SqliteSink::new(config).await?;
# Ok(())
# }
```

## How it works

- A connection pool is created in `SqliteSink::new()` using `sqlx::SqlitePool` with the configured `max_connections` (default `1`). Each connection opens in WAL journal mode with the configured `busy_timeout_secs` (default 60) and `create_if_missing`, so a writer and readers proceed concurrently and lock contention waits-and-retries instead of failing immediately with `SQLITE_BUSY`. WAL on a `sqlite::memory:` database is a harmless no-op.
- `write_batch()` slices the input into `batch_size`-row chunks (or forwards the whole slice when `batch_size = 0`). Each chunk is inserted with a single multi-row INSERT wrapped in a `BEGIN`/`COMMIT` transaction.
- In **JSON mode**, each record is serialized to a JSON string and inserted as `INSERT INTO t (col) VALUES (?), (?), …`.
- In **AutoMap mode**, column names are discovered via `PRAGMA table_info(table_name)`. The INSERT column set is the **union** of record keys across the batch (in table order), so a field present only in a later record is still written; a row missing a column binds SQL `NULL`. Values bind as native SQLite types (`TEXT`/`INTEGER`/`REAL`; booleans as `0`/`1`; arrays/objects as JSON text).
- All identifiers (table and column names) are quoted via `quote_ident()` (double-quote escaping) to prevent SQL injection.
- Transaction wrapping guarantees per-batch atomicity: either all rows in a chunk commit, or none do.

## Lineage dataset URI

`sqlite://<path>?table=<table>` — e.g. `sqlite:///tmp/test.db?table=events`.

This connector reports metrics under the label `connector="sqlite"`.

## Feature flags

This crate has no optional features of its own; enable it in the CLI/umbrella via the `sink-sqlite` feature.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| `SQLITE_BUSY` / "database is locked" | Multiple writers contending for the file. Keep `max_connections: 1` (the default); only raise it for read-heavy WAL workloads. Ensure no external process holds a long write lock. |
| "too many SQL variables" | In JSON/`batch_size: 0` mode a single page exceeds SQLite's per-statement parameter limit (32766). Lower `batch_size` (e.g. `1000`). AutoMap mode auto-splits, so this is JSON-mode/large-page-specific. |
| "record N has no field matching a column" | No record field names a column of the table. Confirm the table exists and that the JSON top-level keys match its columns (matching ignores ASCII case). |
| Upsert fails with `ON CONFLICT` error | The table has no `UNIQUE`/`PRIMARY KEY` on the `key` column(s). Add a constraint, e.g. `CREATE UNIQUE INDEX ON users(id)`. |
| Upsert/delete rejected at config load | `column_mapping` is not `auto_map`, or `key` is empty. Upsert/delete require `auto_map` and a non-empty `key`. |
| Effectively-once rejected by `faucet validate` | One of the four requirements is unmet: a CDC source, this sink, a `state:` block, and **no** `dlq:` block. |
| A row with a missing/null key column fails the whole batch | Add a `dlq:` block to route only the offending rows to the DLQ while the rest commit. |
| Numbers stored as text in AutoMap | Pass JSON numbers (`29.99`), not strings (`"29.99"`); strings bind as `TEXT`. |

## See also

- [Choosing a connector](https://faucet-hq.github.io/faucet-stream/reference/choosing/)
- [Connector capability matrix](https://faucet-hq.github.io/faucet-stream/reference/connectors/)
- [Upsert cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/)
- [State & effectively-once cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/)
- [`faucet-source-sqlite`](https://crates.io/crates/faucet-source-sqlite) — the matching SQLite query source.
- [`faucet-sink-postgres`](https://crates.io/crates/faucet-sink-postgres) / [`faucet-sink-mysql`](https://crates.io/crates/faucet-sink-mysql) — server-database sinks with the same write-mode surface.


## Auto-create (`create_table`)

`create_table` (**default `true`**, #580) creates the target table from the
first written page's inferred columns when it does not exist — a first-ever
sync cannot assume the destination is already there. Every inferred column is
created **nullable**: a column present in page 1 is not required forever, and a
`NOT NULL` inferred from one page fails page 2 the first time a record omits
the field (narrowing later is the `schema:` drift policy's job).

Set `create_table: false` to require a pre-existing target; a missing one then
fails fast with the same error every table sink raises, naming both ways out.

## Declared column types

When the run's source declares its column types (a SQL query source, #955 — see [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types)), a table this sink creates types each declared column from the declaration instead of from the first page: SQLite keeps decimals, dates and timestamps as text, so only the integer, real and boolean affinities come from the declaration (a column that is all `null` on the first page still gets its declared affinity). A declared column whose first-page values do not fit its type keeps the inferred type; an existing table is never retyped. With a complete declaration a run that writes nothing creates the empty, typed table.

## Batch atomicity

What a failed write leaves behind (#737): **atomic** with `batch_size: 0` or `write_mode: upsert|delete`, otherwise **best-effort** — each chunk is one transaction; keyed writes are one transaction. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Declares write modes `append` / `upsert` / `delete` / `overwrite`, idempotent (exactly-once) writes, keyed upsert and schema evolution with a reported schema. Upsert, delete, keyed upsert, schema evolution, cleanup and rollback need `column_mapping: auto_map`; the JSON-column mode declares `append` / `overwrite` and a schemaless destination, so `faucet validate` refuses `write_mode: upsert|delete` and `on_drift: evolve` for it; keyed dedup needs `write_mode: upsert|delete` with a `key`. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every sink operation runs through the pipeline's `CallContext` (#880) as one backend call named after the operation (`write_batch`, `write_batch_partial`, `write_batch_idempotent`, `last_committed_token`, the overwrite, schema, cleanup and rollback steps): the run's deadline ends it promptly and its transaction rolls back (`busy_timeout_secs` bounds a wait on a locked file), and it counts as one round trip with that `op` in `faucet_sink_roundtrips_total`. The sink never retries a write itself; a `resilience:` policy retries a page only when the write is replay-safe (a keyed upsert).

## Shared SQL layer

This sink runs on [`faucet-common-sql`](../../common/sql/README.md)'s
`SqlSinkEngine` with the `Sqlite` dialect (RFC 0013, #884): column mapping
(exact first, else ignoring ASCII case), the union column set of an append, one upsert per set of carried
columns, page-ordered keyed groups with the rollback journal written first,
statements chunked under the parameter limit, create-table and evolution DDL,
the scoped-cleanup sequence, the commit-token write and the row report all come
from the engine, so they behave the same here as in every other SQL sink. The
sink supplies the connection (an executor over its driver) and keeps its own
transactions (`BEGIN IMMEDIATE`) and the overwrite swap.

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.

## Overwrite (`write_mode: overwrite`)

Full-refresh: each run atomically **replaces** the whole table. Writes are
staged into `{table}__faucet_ovw`, created from the target's own `CREATE TABLE`
definition (so defaults, generated columns and constraints carry over), and
swapped in one transaction (`DELETE` + `INSERT … SELECT` over the target's
non-generated columns + `DROP`) only after the run succeeds, so a mid-run
failure leaves the previous rows intact. A target that another table references
by foreign key is refused: the delete-and-refill swap would cascade into or
break that table (use `write_mode: upsert` there). No `key` is
needed; a missing target is created by the first run
(staged from the first page, then renamed into place at commit — a failed first
run leaves no table) when `create_table: true`. Works in both `auto_map` and JSON
column modes.


**Leftover staging.** `overwrite_staging_exists()` probes for the `<table>__faucet_ovw` table read-only; `faucet status --probe` uses it to report staging a crashed or aborted overwrite left behind (`present` / `absent`). Under the CLI each overwrite run stages in its own `<table>__faucet_ovw_<token>` (the run token is shared by the run's begin, writer and commit instances, so a concurrent overwrite of the same table neither drops nor shares it); the probe then also reports any run's tokened staging. A run's begin drops the untokened `<table>__faucet_ovw` and another run's tokened staging only once that run's token is more than 7 days old (an abandoned crash); a younger one may still be in use and is left alone.

## Rollback (`faucet rollback`, #706)

With a top-level `rollback:` block in the pipeline config, every run of this
sink (column mapping only) is **undoable**: the run-id column
(`_faucet_run_id`, via `metadata_columns`) is stamped, the before-image of
every key an upsert / delete touches is journaled into `_faucet_run_journal`
**in the same transaction** as the write, and an overwrite keeps the replaced
table as `<table>__faucet_prev` (a copy inside the swap transaction). `faucet rollback --run <id>` then
deletes the run's appended rows, restores the journaled before-images, or
swaps the previous table back — refusing (unless `--force`) when a later run
changed the same keys, or when another journaled run (of any pipeline or row) deleted a
key it changed — and rewinds the row's bookmark and exactly-once
watermark. Journaled keys are text; the undo matches every form the upsert may
have stored them in (the text, the number it spells, `1` / `0` for `true` /
`false`), so keys in an untyped or `BOOLEAN` column are found too. Sink hooks: `supports_rollback`, `rollback_run`, `forget_run`,
`rewind_commit_token`, `readback_source` (the `sqlite` source config
`faucet verify` reads the destination back with). See the [rollback
cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/rollback/).

**Idempotent undo (tombstones).** A committed undo leaves one row in
`_faucet_run_journal` (`table_name = '__faucet_tombstone__'`, `key_json` naming
the destination) written in the same transaction as the undo: the undo runs in one `BEGIN IMMEDIATE` transaction that also writes the tombstone. A repeat
of `rollback_run` for the run answers from it (`applied`, note `already undone
(tombstone)`, the first undo's counts) without touching the destination, so an
interrupted rollback is finished by retrying it, even though the journal rows or
the kept previous table are gone. `forget_run` removes it.
Before-image lookup preserves quoted column names.

SQLite journal keys follow the destination's affinity and unique-key collation.
In an untyped column, integer `7` and text `'7'` retain separate before-images.
Equivalent spellings share the first before-image of the run. Later touches
from another journaled run can block rollback even when that run started
earlier or the row is now absent.

Upgrade writers sharing the database before creating new journals. Older
journals can still be rolled back when each entry resolves to one key. SQLite
refuses ambiguous legacy entries, including under `--force`, and leaves the
destination and journal intact. A run with a legacy journal cannot add new
journaled pages after upgrading.

Before-images preserve finite REAL values through native SQLite reads and
binds. BLOBs are stored as hex and decoded by SQLite during restore. The first
overwrite of a table that did not exist keeps an empty previous copy, so rolling
that run back empties the table it created.

## Safety notes

- The overwrite swap rechecks referencing tables inside its write transaction;
  a child table created after staging refuses the swap instead of losing rows to
  `ON DELETE CASCADE`.
- The scoped-cleanup key table takes the target column's own affinity
  (`CREATE TEMP TABLE … AS SELECT … WHERE 0`), so a STRICT `ANY` key keeps `'01'`
  and `'1'` apart.
- An `INSERT` a trigger suppressed rows from (`RAISE(IGNORE)`) fails the page and
  its token.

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

## Table names and the rollback journal

Table probes are case-insensitive, as SQLite names are: `table_name: Events` finds an existing `events`. The rollback journal gets two indexes (`last_touch`; `run_id, table_name, first_touch`) so the per-page statements do not scan the journal; an existing very large journal takes the write lock once while they are built.
