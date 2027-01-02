# faucet-sink-mysql

[![Crates.io](https://img.shields.io/crates/v/faucet-sink-mysql.svg)](https://crates.io/crates/faucet-sink-mysql)
[![Docs.rs](https://docs.rs/faucet-sink-mysql/badge.svg)](https://docs.rs/faucet-sink-mysql)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-sink-mysql.svg)](https://github.com/faucet-hq/faucet-stream#license)

**MySQL** sink for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Writes JSON records to a MySQL (or MariaDB) table using a pooled `sqlx` connection and efficient multi-row `INSERT` statements with backtick-quoted identifiers.

> **Upgrading from 1.8.1 or earlier — `binary_encoding` now defaults to `base64`.**
> A string written to a `BINARY` / `VARBINARY` / `BLOB` column is decoded from base64 (how every faucet
> source emits binary). Plain text written there used to be stored as is; it now
> fails its row — routed to the DLQ when a `dlq:` block is configured, otherwise
> failing the write. Set `binary_encoding: text` for columns fed plain text, or
> `binary_encoding: auto` for the previous per-value behaviour.

Reach for it when you want to land any faucet-stream source — a REST API, a CSV file, a CDC stream, a queue — into MySQL with one declarative config and no glue code. Store records as opaque JSON blobs, or map their keys straight onto real table columns; mirror a source table with `write_mode: upsert`; or run end-to-end effectively-once from a CDC source.

## Feature highlights

- **Two column-mapping modes** — `json` packs each record into a single JSON column; `auto_map` maps top-level JSON keys directly onto table columns discovered from `INFORMATION_SCHEMA`.
- **Multi-row `INSERT`** — every batch becomes a single `INSERT INTO t VALUES (...), (...), ...`, sub-chunked so `rows × columns` never exceeds MySQL's 65,535-placeholder limit.
- **Connection pooling** — a `sqlx::MySqlPool` built once in `new()` and reused for every write; pool size is configurable.
- **Write modes** — `append` (default), `upsert` (`INSERT … ON DUPLICATE KEY UPDATE`), and `delete` (delete by key), with last-write-wins de-duplication within a page and atomic per-page transactions. Runs of upserts and deletes apply in page order, so a delete of `"Bob"` followed by an upsert of `"bob"` (equal under the default `_ci` collation) keeps the re-inserted row.
- **Effectively-once delivery** — pairs with a CDC source for at-most-once-effective writes; records and the commit-token watermark commit in one transaction.
- **Dead-letter queue** — in upsert/delete mode, rows with a missing/null key are routed per-row to a configured DLQ instead of failing the whole batch.
- **Native-typed binding** — in `auto_map` mode, values bind as native MySQL types (text, integer/double, `TINYINT` booleans, JSON for nested values).
- **Credential-safe** — the `Debug` impl masks `connection_url` so credentials never leak into logs.

## Installation

```bash
# As a library:
cargo add faucet-sink-mysql
cargo add tokio --features full

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features sink-mysql

# Or via the umbrella crate:
cargo add faucet-stream --features sink-mysql
```

## Quick start

```yaml
# pipeline.yaml — faucet run pipeline.yaml
version: 1
name: csv_to_mysql
pipeline:
  source:
    type: file
    config:
      path: customers.csv
      csv:
        has_headers: true
  sink:
    type: mysql
    config:
      connection_url: mysql://user:pass@localhost:3306/crm
      table_name: customers
      column_mapping: auto_map
      batch_size: 1000
      max_connections: 10
```

```bash
faucet run pipeline.yaml
```

> Note YAML configs use `type:` (not `kind:`) for the connector discriminator.

## Configuration reference

### Core

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `connection_url` | string | — *(required)* | MySQL connection URL, e.g. `mysql://user:pass@host:3306/db`. Masked as `***` in `Debug` output. |
| `table_name` | string | — *(required)* | Target table. Quoted with backticks (embedded backticks doubled). |
| `column_mapping` | `MysqlColumnMapping` | `{ json: { column: "data" } }` | How JSON records map to columns — see [Column mapping](#column-mapping). |
| `max_connections` | int | `5` | Maximum connections in the `sqlx` pool. |
| `binary_encoding` | `"base64"` \| `"text"` \| `"auto"` | `"base64"` | How a string written to a `BINARY`/`VARBINARY`/`BLOB` column becomes bytes. `base64` decodes every value — how every faucet source emits binary — and fails the row when one is not base64; `text` stores every string as its text; `auto` decodes canonical base64 and stores any other string as text, so a text value that happens to be valid base64 (`"user"`, a hex digest) is decoded. **Upgrading:** before this default changed (it was `auto`), plain text written into a binary column was stored as is; such pipelines now fail those rows — set `binary_encoding: text` (or `auto`, the old behaviour). The same decoding applies to every statement that binds a binary column — keyed deletes, scoped cleanup's key load and scope, the rollback journal — so a `BINARY`/`VARBINARY` key matches the bytes an upsert stored. |
| `write_timeout_secs` | int | `3600` | Longest one page write may wait on the server before it fails. A server that vanishes without closing the connection (failover, NAT or load-balancer idle eviction) would otherwise hang the run forever. `0` waits forever. Also bounds the commit-token read, schema reads and evolution, and the overwrite staging setup, `RENAME` swap and abort; a scoped cleanup and a rollback are not bounded, since they can legitimately run long. The driver has no TCP keepalive setting. |

### Batching

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `batch_size` | int | `1000` | Rows per multi-row `INSERT`. **`0` = no re-chunking**: the whole upstream page is sent in one `INSERT` (bounded by `max_allowed_packet`). See [Streaming & batching](#streaming--batching). |

### Write mode (flattened — top-level fields)

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `write_mode` | `"append"` \| `"upsert"` \| `"delete"` | `"append"` | Write semantics. `upsert`/`delete` require `column_mapping: auto_map` and a non-empty `key`. See [Write modes](#write-modes-upsert--delete). |
| `key` | array of string | `[]` | Key columns for `upsert`/`delete`. The table must have a PRIMARY or UNIQUE index on these columns. Ignored for `append`. |
| `delete_marker` | `{ field, values }` | *(none)* | Upsert-only: rows whose `field` matches one of `values` become deletes; all others are upserts. The marker field is stripped from upsert rows before writing. |

### Column mapping

`column_mapping` is a tagged enum (`snake_case` discriminators):

| Variant | YAML | Description |
|---------|------|-------------|
| `Json { column }` | `column_mapping: { json: { column: data } }` | Insert each record as a serialized JSON string in one column (defaults to `data`). Uses `INSERT INTO t (col) VALUES (?), (?), ...`. |
| `AutoMap` | `column_mapping: auto_map` | Map top-level JSON keys directly to table columns discovered from `INFORMATION_SCHEMA.COLUMNS`. The INSERT column set is the **union** of record keys across the batch (a field present only in a later record is still written; on an append a row missing a column binds SQL `NULL`, while an **upsert** writes each row's own columns only, so a column a row omits keeps its stored value). A string bound to a `BINARY`/`VARBINARY`/`BLOB` column is decoded from base64 — how every faucet source emits binary — and a value that is not base64 fails its row (set `binary_encoding: text` for a column fed plain text). Fields match columns exactly, else ignoring ASCII case (MySQL column names are case-insensitive). Extra keys with no matching column are not written — configure a `schema:` drift policy to add or quarantine them. A record matching **no** column is an error: `write_batch` fails, and `write_batch_partial` reports that row as failed so it reaches the DLQ. Integers above `i64::MAX` (`BIGINT UNSIGNED`) bind exactly. |

## Examples

### JSON column mode — store records as serialized JSON

```sql
CREATE TABLE raw_events (
    id INT AUTO_INCREMENT PRIMARY KEY,
    data JSON NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

```yaml
pipeline:
  source: { type: rest, config: { base_url: https://api.example.com, path: /v1/events } }
  sink:
    type: mysql
    config:
      connection_url: ${env:MYSQL_URL}
      table_name: raw_events
      column_mapping:
        json:
          column: data
      batch_size: 1000
```

### AutoMap mode — map JSON keys onto columns

```sql
CREATE TABLE events (
    user_id VARCHAR(255),
    event   VARCHAR(255),
    amount  DECIMAL(10, 2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

```yaml
pipeline:
  source: { type: file, config: { path: events.csv, csv: { has_headers: true } } }
  sink:
    type: mysql
    config:
      connection_url: mysql://writer:pass@db.internal:3306/analytics
      table_name: events
      column_mapping: auto_map
      batch_size: 1000
      max_connections: 10
```

### High-throughput pooling

```yaml
sink:
  type: mysql
  config:
    connection_url: mysql://writer:pass@db-primary.internal:3306/warehouse
    table_name: metrics
    column_mapping: auto_map
    max_connections: 20
    batch_size: 1000
```

## Streaming & batching

The sink re-chunks each incoming `StreamPage` to keep individual multi-row `INSERT` statements under MySQL's `max_allowed_packet` limit.

- **`batch_size > 0`** (default `1000`) — the incoming slice is sliced into `batch_size`-row chunks; one multi-row `INSERT INTO ... VALUES (...), (...), ...` per chunk. **`1000` is the sweet spot**: small enough to stay well under the default 64 MB `max_allowed_packet` even for wide rows, large enough to amortise per-statement overhead. Bump it higher for narrow rows; drop it for very wide rows.
- **`batch_size = 0`** — the "no batching" sentinel. The entire upstream `StreamPage` is forwarded in a single multi-row `INSERT`. Use this when the source already emits page sizes tuned for MySQL (e.g. a Postgres source configured with `batch_size: 1000`). Larger pages risk a `Packet too large` error.

In `auto_map` mode the INSERT is sub-chunked further so `rows × columns` never exceeds MySQL's 65,535-placeholder limit. `batch_size` is purely a chunk-size knob — SQL semantics, identifier quoting, and column-mapping behaviour are unchanged.

## Write modes (upsert / delete)

`MysqlSink` advertises `[Append, Upsert, Delete]` via `Sink::supported_write_modes()`.

**Requirements for `upsert` / `delete`:**

- `column_mapping` must be `auto_map` — key columns must be real table columns, not packed inside a JSON blob.
- `key` must be a non-empty list of column names.
- The target table must have a **PRIMARY KEY or UNIQUE index whose columns exactly match `key`** (order-insensitive — a UNIQUE index on `(a, b)` matches `key: [b, a]`). MySQL's `ON DUPLICATE KEY UPDATE` does **not** name a conflict target; it resolves on *any* unique index on the table. Because the pipeline dedups and routes by exactly the configured `key`, a `key` that does not match a real unique index would make MySQL silently upsert on a *different* index — producing wrong results you cannot detect. To prevent this, the sink **validates `key` against `INFORMATION_SCHEMA.STATISTICS` at construction** and fails fast with a clear error if it does not match a PRIMARY/UNIQUE index exactly (a prefix, subset, or superset of an index does **not** match). If the table does not exist yet (no unique indexes found), the check is skipped with a warning and the first write surfaces the missing-table error.
- For `write_mode: upsert` the `key` index must also be the table's **only** unique index: with `PRIMARY KEY (id)` and `UNIQUE (email)`, a row whose email collides with another row would update *that* row (keeping its id) instead of inserting, so such a table is refused at construction. `write_mode: delete` is unaffected.
- A row missing/null in a key column fails. With a `dlq:` block configured, good rows are still written and only the bad rows are routed to the DLQ per-row; without a DLQ the whole batch fails.

**`write_mode: upsert`** — each record is `INSERT … ON DUPLICATE KEY UPDATE` (last-write-wins). An optional `delete_marker` routes flagged records to deletes instead:

```yaml
pipeline:
  sink:
    type: mysql
    config:
      connection_url: mysql://writer:pass@localhost:3306/warehouse
      table_name: products
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
      delete_marker:
        field: __op
        values: [d, delete]
```

**`write_mode: delete`** — every record in the page is deleted by its key:

```yaml
pipeline:
  sink:
    type: mysql
    config:
      connection_url: mysql://writer:pass@localhost:3306/warehouse
      table_name: products
      column_mapping: auto_map
      write_mode: delete
      key: [id]
```

**Behaviour:**

- The planner (`plan_writes`) de-duplicates within each page (last-write-wins), so a page containing the same key twice produces exactly one statement touching that row.
- Upserts and deletes within a page are applied inside **one transaction** — they commit atomically or not at all.
- The `delete_marker` field is stripped from upsert records before writing.

Pair `write_mode: upsert` with the [`cdc_unwrap`](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/) transform to mirror a CDC source into MySQL. See the [upsert cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/).

## Scoped cleanup

`MysqlSink` implements `Sink::supports_cleanup` (`true` in `auto_map` mode) and `Sink::cleanup_scope`, so an incremental sync can remove rows that were **deleted at the source** — something `write_mode: upsert` alone can never do, because a deleted record simply stops appearing in the feed.

Opt in with `cleanup: delete_missing` alongside `write_mode: upsert`, and pair it with a source that declares a completeness claim (`complete_for`):

```yaml
pipeline:
  sink:
    type: mysql
    config:
      connection_url: mysql://writer:pass@localhost:3306/warehouse
      table_name: contact_associations
      column_mapping: auto_map
      write_mode: upsert
      key: [contact_id, association_id]
      cleanup: delete_missing
```

After a successful, uncancelled invocation the sink deletes every row matching the claimed scope whose key this run did not write:

- The written keys are loaded into a session-scoped `CREATE TEMPORARY TABLE faucet_cleanup_keys`, and the delete is a single `DELETE … WHERE <scope> AND NOT EXISTS (SELECT 1 FROM faucet_cleanup_keys …)`. Not `key NOT IN (…)`: the written-key set routinely exceeds MySQL's 65535-placeholder limit.
- The whole thing runs in **one transaction** (`CREATE`/`DROP TEMPORARY TABLE` are the DDL statements MySQL does not implicitly commit), so the delete is all-or-nothing — a partial delete would remove rows the run actually wrote.
- **An empty result set is not a no-op**: if the source reports the scope as empty, every row in that scope is deleted. That is the case the feature exists for.
- Scope and `key` columns are validated against `INFORMATION_SCHEMA.COLUMNS` first, so a name that is not a real column fails with a clear error naming the column and table instead of a mid-`DELETE` SQL failure. They are written in **destination** column terms.
- The connection user needs the `CREATE TEMPORARY TABLES` privilege.

`cleanup` requires `write_mode: upsert` with a non-empty `key`, and `column_mapping: auto_map` — a single JSON payload column has no real columns for the scope predicate to address.

## Effectively-once delivery

`MysqlSink` implements `Sink::supports_idempotent_writes` (`true`) and the two companion hooks:

- `write_batch_idempotent(records, scope, token)` — writes `records` and UPSERTs the `token` into a `_faucet_commit_token(scope VARCHAR, token VARCHAR)` watermark table inside the **same transaction**, so both commit together or neither does. A scope too long for the key column is stored as a shortened digest form; a watermark written under the form releases before faucet-core 1.13 used is still read, and the next commit moves it to the current form.
- `last_committed_token(scope)` — reads the current watermark so the pipeline can skip already-committed pages on resume.

Set `delivery: exactly_once` and pair this sink with a CDC source (`postgres-cdc`, `mysql-cdc`, `mongodb-cdc`) plus a `state:` block. A DLQ is **not** permitted in effectively-once mode. All four requirements are validated at config-load time (`faucet validate`) before any run starts.

```yaml
pipeline:
  source:
    type: mysql-cdc
    config:
      connection_url: mysql://faucet:faucet@localhost:3306/appdb
      server_id: 1
  sink:
    type: mysql
    config:
      connection_url: mysql://writer:pass@localhost:3306/warehouse
      table_name: change_events
      column_mapping: auto_map
  state:
    type: file
    config: { path: ./state }
delivery: exactly_once
```

See the [effectively-once cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/#effectively-once-delivery) for the full rationale and the supported source/sink set.

## Schema evolution

`MysqlSink` reports its live destination schema via `current_schema()` (read from `INFORMATION_SCHEMA.COLUMNS`, including `IS_NULLABLE`), so the pipeline-level `schema:` policy can detect drift between an incoming page's top-level shape and the real table. All five `on_drift` modes (`warn` / `ignore` / `quarantine` / `fail` / `evolve`) work against this sink in `auto_map` mode; in JSON-column mode the table's columns are not the record's fields, so the sink reports no schema and a `schema:` policy is inert.

Under `on_drift: evolve`, `MysqlSink::evolve_schema()` applies additive DDL:

- **New columns** → `ADD COLUMN`. MySQL has no `ADD COLUMN IF NOT EXISTS`, so the current column set is read first and an `ADD COLUMN` is emitted only for names not already present (idempotent by pre-check).
- **Lossless widenings** (e.g. integer → number) → `MODIFY COLUMN` — gated on `allow_type_widening`; re-running the same `MODIFY` is a no-op. An integer column that starts receiving fractions becomes `DECIMAL(65,30)` (exact — `DOUBLE` would round every stored value above 2^53), and the statement re-emits the rest of the definition — `NOT NULL`, default, `ON UPDATE`, comment — so it survives. An `AUTO_INCREMENT` column cannot become `DECIMAL`; widening one fails with a schema-drift error.
- **Nullability relaxations** → `MODIFY COLUMN` re-emits the column's exact definition from `INFORMATION_SCHEMA.COLUMNS` — `COLUMN_TYPE` (so `DECIMAL(12,2)` stays `DECIMAL(12,2)`), character set and collation, default (an expression default stays an expression; MySQL 5.7's unmarked `CURRENT_TIMESTAMP`, MariaDB's already-quoted defaults and `BIT` literals such as `b'0'` are kept as they are), `AUTO_INCREMENT`, `ON UPDATE` and comment — with `NOT NULL` replaced by `NULL`. A generated column is left as it is.

Incompatible changes (narrowing / type swaps) are never auto-applied — they are routed by `on_incompatible` (`fail` or `quarantine`). See the [schema-drift cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/schema-drift/).

## Dead-letter queue

In `upsert`/`delete` mode the sink overrides `Sink::write_batch_partial`: good rows are applied and only the rows whose key could not be extracted (missing/null key) are reported as `Err`, so the pipeline routes them to the configured DLQ per-row rather than failing the whole page. In `append` mode it delegates to `write_batch`. Add a `dlq:` block to your pipeline to capture those rows; without one, a bad key fails the batch.

```yaml
pipeline:
  sink:
    type: mysql
    config:
      connection_url: ${env:MYSQL_URL}
      table_name: products
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
  dlq:
    type: file
    config: { path: ./dlq/mysql.jsonl }
```

## Config loading & schema

Load from YAML/JSON or environment, and inspect the full JSON Schema:

```rust
use faucet_core::config::{load_json, load_env_file};
use faucet_sink_mysql::MysqlSinkConfig;

// From a JSON file
let config: MysqlSinkConfig = load_json("config.json")?;
// From an .env file with a prefix
let config: MysqlSinkConfig = load_env_file(".env", "MYSQL_SINK")?;
```

```env
MYSQL_SINK_CONNECTION_URL=mysql://writer:s3cret@db.example.com:3306/analytics
MYSQL_SINK_TABLE_NAME=raw_events
MYSQL_SINK_COLUMN_MAPPING='{"json":{"column":"data"}}'
MYSQL_SINK_BATCH_SIZE=1000
MYSQL_SINK_MAX_CONNECTIONS=5
```

```bash
faucet schema sink mysql
```

## Library usage

```rust
use faucet_core::{Pipeline, Sink};
use faucet_sink_mysql::{MysqlColumnMapping, MysqlSink, MysqlSinkConfig};
use serde_json::json;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let config = MysqlSinkConfig::new("mysql://writer:pass@localhost:3306/app", "orders")
    .column_mapping(MysqlColumnMapping::AutoMap)
    .with_batch_size(1000)
    .max_connections(10);

let sink = MysqlSink::new(config).await?;

let records = vec![
    json!({"id": "o1", "status": "paid", "amount": 29.99}),
    json!({"id": "o2", "status": "pending"}),
];
let rows = sink.write_batch(&records).await?;
println!("wrote {rows} rows");
# Ok(())
# }
```

Drive it end-to-end via `Pipeline::new(source, sink).run()`.

## How it works

1. `MysqlSink::new()` builds a `sqlx::MySqlPool` **once** with the configured `max_connections`. Every pooled connection adds `STRICT_ALL_TABLES` to its session `sql_mode` (keeping the server's other modes), so on a server that is not strict an over-long string, an out-of-range number or non-numeric text for a number column fails the write (or goes to the DLQ) instead of being stored truncated, clamped or as `0`.
2. `write_batch()` slices the input into `batch_size`-row chunks (or forwards the whole slice when `batch_size = 0`) and inserts each chunk with a single multi-row `INSERT` in its own transaction.
3. **JSON mode** — each record is serialized to a JSON string: `INSERT INTO t (col) VALUES (?), (?), ...`.
4. **AutoMap mode** — column names are read from `INFORMATION_SCHEMA.COLUMNS` for the current database; a multi-row INSERT is built dynamically with `?` placeholders, bound as native MySQL types. The column set is the union of record keys across the batch; the INSERT is sub-chunked so `rows × columns` stays under the 65,535-placeholder limit.
5. **Upsert/delete** — `plan_writes` partitions the page (last-write-wins) and the resulting upserts/deletes are applied in one transaction.
6. All identifiers are backtick-quoted with MySQL-safe escaping (embedded backticks doubled).

## Lineage dataset URI

`mysql://<host>:<port>/<db>?table=<table>` (credentials stripped) — e.g. `mysql://host:3306/app?table=orders`.

This connector reports observability metrics under the label `connector="mysql"`.

## Feature flags

This crate has no optional features of its own; enable it in the CLI/umbrella via the `sink-mysql` feature.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| `MySQL pool acquire failed` / connection refused | Wrong `connection_url`, DB unreachable, or credentials rejected. Run `faucet doctor` — the sink's `SELECT 1` probe pinpoints connectivity vs auth. |
| `Packet too large` / `max_allowed_packet` error | A single `INSERT` exceeded the server limit. Lower `batch_size` (or set a smaller upstream page size when using `batch_size: 0`), or raise the server's `max_allowed_packet`. |
| "record N has no field matching a column" | No field of the record names a column of the table (matching ignores case). Confirm the table columns match the JSON keys, or switch to JSON column mode. |
| `upsert`/`delete` rejected at validate time | `write_mode: upsert`/`delete` requires `column_mapping: auto_map` and a non-empty `key`. Fix the config; `faucet validate` catches this before any run. |
| Upsert updates nothing / inserts duplicates | The table has no PRIMARY/UNIQUE index on the `key` columns, so `ON DUPLICATE KEY UPDATE` never detects a conflict. Add the index. |
| `mysql upsert: row N: ...` (missing/null key) | A record had a null/absent key column. Add a `dlq:` block to route those rows per-row, or fix upstream. |
| Effectively-once config rejected | `delivery: exactly_once` requires a CDC source, an idempotent sink (this one), a `state:` block, and **no** DLQ. All four are validated at load time. |
| `binary_encoding: base64 — value is not base64` | A binary column received plain text. Since `base64` became the default, set `binary_encoding: text` (or `auto` for the previous per-value behaviour). |
| Numbers stored as text in AutoMap mode | Values bind by JSON type. A numeric column receiving a JSON string stores text. Cast upstream with a transform, or send JSON numbers. |

## See also

- [Sinks reference](https://faucet-hq.github.io/faucet-stream/reference/connectors/) — capability matrix.
- [Upsert cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/) — write modes & `cdc_unwrap`.
- [State & effectively-once cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/) — resumable and effectively-once runs.
- [`faucet-source-mysql`](https://crates.io/crates/faucet-source-mysql) · [`faucet-source-mysql-cdc`](https://crates.io/crates/faucet-source-mysql-cdc) — the MySQL query and CDC sources.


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

When the run's source declares its column types (a SQL query source, #955 — see [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types)), a table this sink creates types each declared column from the declaration instead of from the first page: `BIGINT`, `DOUBLE`, `TINYINT(1)`, `DECIMAL(p,s)` (`DECIMAL(65,30)` without precision), `DATE`, `TIME(6)`, `DATETIME(6)`, `CHAR(36)` for a UUID, `LONGBLOB`, `JSON`. A declared column whose first-page values do not fit the column created keeps the inferred type — a decimal with more than 30 fractional or 35 integer digits for `DECIMAL(65,30)`, a time with more than microseconds; an existing table is never retyped. With a complete declaration a run that writes nothing creates the empty, typed table (under `write_mode: overwrite`, the empty staging table the commit publishes).

### Zoned timestamps

MySQL has no zoned date-time type, so a declared instant (`timestamp { tz: true }`) is a `DATETIME(6)` holding **UTC wall-clock time**. The sink converts every RFC 3339 string it binds for a `DATETIME` column to UTC before binding (`2024-02-22T07:30:00+05:30` → `2024-02-22 02:00:00`), and one for a `TIMESTAMP` column to its instant at `+00:00`, because MySQL refuses a `Z` suffix and shifts an offset into the session time zone. The stored instant is the same whatever the connection's `timezone`, and the `mysql` source reads a `DATETIME` back at `+00:00`. A string without an offset is bound as it is.

## Batch atomicity

What a failed write leaves behind (#737): **atomic** for `write_mode: upsert|delete`, otherwise **best-effort** — keyed writes run in one transaction; appends commit one transaction per `batch_size` chunk, so a page of several chunks can land in part. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Declares write modes `append` / `upsert` / `delete` / `overwrite`, idempotent (exactly-once) writes, keyed upsert and schema evolution with a reported schema. Upsert, delete, keyed upsert, schema evolution, cleanup and rollback need `column_mapping: auto_map`; the JSON-column mode declares `append` / `overwrite` and a schemaless destination, so `faucet validate` refuses `write_mode: upsert|delete` and `on_drift: evolve` for it; keyed dedup needs `write_mode: upsert|delete` with a `key`. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every sink operation runs through the pipeline's `CallContext` (#880) as one backend call named after the operation (`write_batch`, `write_batch_partial`, `write_batch_idempotent`, `last_committed_token`, the overwrite, schema, cleanup and rollback steps): the run's deadline ends it promptly and its transaction rolls back, `write_timeout_secs` still bounds it, and it counts as one round trip with that `op` in `faucet_sink_roundtrips_total`. The sink never retries a write itself; a `resilience:` policy retries a page only when the write is replay-safe (a keyed upsert).

## Shared SQL layer

This sink runs on [`faucet-common-sql`](../../common/sql/README.md)'s
`SqlSinkEngine` with the `Mysql` dialect (RFC 0013, #884): column mapping
(exact first, else ignoring ASCII case), the union column set of an append, one upsert per set of carried
columns, page-ordered keyed groups with the rollback journal written first,
statements chunked under the parameter limit, create-table and evolution DDL,
the scoped-cleanup sequence, the commit-token write and the row report all come
from the engine, so they behave the same here as in every other SQL sink. The
sink supplies the connection (an executor over its driver) and keeps its own
transactions, the unique-index check and the `RENAME TABLE` overwrite swap.

## How it is built

The sink runs on the SQL family driver (RFC 0014): `MysqlDriver` implements
`faucet_common_sql::SqlDriver` — the transactions, the `information_schema`
probes, the `LIKE` staging clone, the first-run `RENAME` publish and the swap
(`RENAME TABLE`, or an in-place refill for a target with foreign keys or
triggers), the cleanup of a swap's `__faucet_ovw_old` table, the fitted
commit-token scope key, the rollback journal created before a keyed write
opens its transaction (MySQL commits on DDL), the binary-column per-row
refusal and the `write_timeout_secs` bound — and `SqlSinkDriver` drives
writes, per-row outcomes, the exactly-once commit, cleanup, the overwrite
lifecycle and schema evolution from it. `MysqlSink` wraps it in a
`DriverSink`, so its capabilities follow the driver's primitives. Each append
chunk is written in its own transaction. The public type and config are
unchanged.

## TLS

TLS is configured in the connection URL: `ssl-mode=DISABLED|PREFERRED|REQUIRED|VERIFY_CA|VERIFY_IDENTITY`,
`ssl-ca=<CA PEM>`, and `ssl-cert=` / `ssl-key=` for a client certificate.

**Known issue (#974):** with sqlx 0.8.6, `ssl-mode=VERIFY_CA` also verifies
the hostname, so it behaves like `VERIFY_IDENTITY`: connecting by an IP
address or a name the certificate does not list fails with `certificate not
valid for name`. Connect by a name on the certificate, or use
`VERIFY_IDENTITY`, until a fixed sqlx release is in use.

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.

## Overwrite (`write_mode: overwrite`)

Full-refresh: each run atomically **replaces** the whole table. Writes are
staged into a `CREATE TABLE … LIKE` clone (`{table}__faucet_ovw`) and published
with an atomic `RENAME TABLE` swap (MySQL auto-commits DDL, so a rename — not a
transaction — is what makes the swap atomic) only after the run succeeds, so a
mid-run failure leaves the previous rows intact. No `key` is needed; a missing target is created by the
first run (staged from the first page, then renamed into place at commit — a
failed first run leaves no table) when `create_table: true`.

A `RENAME` swap would publish a table without the target's foreign keys and
triggers (they stay on the renamed-away table). So when the target has either,
the commit instead replaces its rows in place — `DELETE` + `INSERT … SELECT` in
one transaction — keeping its definition (its triggers fire for those rows). A
self-referencing foreign key (`parent_id REFERENCES t(id)`) would fail InnoDB's
row-by-row checks part-way through, so for such a table the replace runs with
`FOREIGN_KEY_CHECKS = 0` and every one of the table's foreign keys is checked
before the commit; a row that breaks one fails the swap and leaves the target as
it was. A
target that **other** tables reference by foreign key is refused before the run
loads anything: InnoDB would re-point the children at the renamed-away table,
and a `DELETE` would cascade into or be blocked by them.


**Leftover staging.** `overwrite_staging_exists()` probes for the `<table>__faucet_ovw` table (or the `<table>__faucet_ovw_old` an interrupted `RENAME` swap leaves) read-only; `faucet status --probe` uses it to report staging a crashed or aborted overwrite left behind (`present` / `absent`). Under the CLI each overwrite run stages in its own `<table>__faucet_ovw_<token>` (the run token is shared by the run's begin, writer and commit instances, so a concurrent overwrite of the same table neither drops nor shares it); the probe then also reports any run's tokened staging. A run's begin drops the untokened `<table>__faucet_ovw` and another run's tokened staging only once that run's token is more than 7 days old (an abandoned crash); a younger one may still be in use and is left alone. Staging names stay within MySQL's 64-character identifier limit: when `<table>__faucet_ovw_<token>_old` would not fit, the table part is cut and given a short hash of the full table name (as the PostgreSQL sink does for its 63-byte limit).

## Rollback (`faucet rollback`, #706)

With a top-level `rollback:` block in the pipeline config, every run of this
sink (column mapping only) is **undoable**: the run-id column
(`_faucet_run_id`, via `metadata_columns`) is stamped, the before-image of
every key an upsert / delete touches is journaled into `_faucet_run_journal`
**in the same transaction** as the write, and an overwrite keeps the replaced
table as `<table>__faucet_prev` (the swap `RENAME`s the old table aside instead of dropping it; the journal keys on a stored SHA-256 of the key JSON to stay under InnoDB's index size limit). `faucet rollback --run <id>` then
deletes the run's appended rows, restores the journaled before-images, or
swaps the previous table back — refusing (unless `--force`) when a later run
changed the same keys, or when another journaled run (of any pipeline or row) deleted a
key it changed — and rewinds the row's bookmark and exactly-once
watermark. Sink hooks: `supports_rollback`, `rollback_run`, `forget_run`,
`rewind_commit_token`, `readback_source` (the `mysql` source config
`faucet verify` reads the destination back with). See the [rollback
cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/rollback/).

**Idempotent undo (tombstones).** A committed undo leaves one row in
`_faucet_run_journal` (`table_name = '__faucet_tombstone__'`, `key_json` naming
the destination) written in the same transaction as the undo: append and upsert undo write the tombstone inside their transaction; the overwrite swap is bracketed by an `undoing` row committed first and an `undone` row after (InnoDB tables required). A repeat
of `rollback_run` for the run answers from it (`applied`, note `already undone
(tombstone)`, the first undo's counts) without touching the destination, so an
interrupted rollback is finished by retrying it, even though the journal rows or
the kept previous table are gone. `forget_run` removes it.

The journal table is created on its own connection before the write
transaction begins (MySQL commits an open transaction on any `CREATE TABLE`),
so a journaled page stays one transaction. Before-images keep binary columns as
unwrapped base64 (any length), `BIT` as its integer and `DECIMAL` as exact text, and leave generated
columns out, so a restore writes back exactly what was there. Rolling back an
overwrite of a table with foreign keys or triggers puts the previous rows back
in place rather than renaming; that restore writes a `restored` row in the same
transaction as the rows, so a retry after a crash between the restore and the
drop of the kept table finishes the undo instead of reading the restored rows as
a later run's conflict (an undo started by an earlier release has no such row and
behaves as before).

## Value fidelity

A non-integer JSON number is bound as its shortest decimal text (`0.1`), which
MySQL parses exactly into a `DECIMAL` (or a `DOUBLE`); a bound double would be
converted from binary. Exact decimals from a source arrive as strings and are
bound as text. See [value fidelity](https://faucet-hq.github.io/faucet-stream/reference/value-fidelity/).

## Destination admission (keyed writes, exactly-once)

A keyed write (`upsert` / `delete`) checks its target when the sink is built:
the table must be on a transactional engine (InnoDB, NDB or RocksDB; a MyISAM
table or a view is refused with the `ALTER TABLE … ENGINE=InnoDB` fix), it must
have a PRIMARY KEY / UNIQUE index (an existing table with none is refused, not
treated as absent), and `key` must equal one whole-column unique index — a
prefix index such as `UNIQUE (code(3))` never counts. The `_faucet_commit_token`
table gets the same engine check. Tables the sink creates, including the token
table, are created `ENGINE=InnoDB` whatever the server default is.

An append whose `INSERT` the database acknowledges with fewer rows than it
carried (a row-suppressing trigger) fails the page and rolls it back instead of
committing the page and its token.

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

## Rollback details

The kept previous table (`rollback.keep_previous`) is named within MySQL's 64-byte identifier limit (a long table name is cut and hashed). `rollback_run` and `forget_run` run their catalog probes on the connection they already hold, so a single-connection pool (`max_connections: 1`) cannot wait on itself.
