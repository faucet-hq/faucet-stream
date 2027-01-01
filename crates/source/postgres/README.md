# faucet-source-postgres

[![Crates.io](https://img.shields.io/crates/v/faucet-source-postgres.svg)](https://crates.io/crates/faucet-source-postgres)
[![Docs.rs](https://docs.rs/faucet-source-postgres/badge.svg)](https://docs.rs/faucet-source-postgres)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-source-postgres.svg)](https://github.com/faucet-hq/faucet-stream#license)

A **PostgreSQL query source** for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Runs any SQL `SELECT` against a PostgreSQL database and streams the result set back row-by-row as `serde_json::Value` records.

Built on [`sqlx`](https://crates.io/crates/sqlx) with a reusable connection pool and a true row cursor (`Query::fetch`), so the source never buffers the whole result set in memory and the downstream sink starts writing as soon as the first batch is parsed off the wire. Reach for it to extract tables, joins, aggregates, or ad-hoc query results out of Postgres and land them in any faucet-stream sink — a file, an object store, a warehouse, a queue — with one declarative config and no glue code.

## Feature highlights

- **Streaming row cursor** — `stream_pages` drives a `sqlx` cursor and yields `batch_size`-sized pages; peak client memory is `O(batch_size)`, independent of total row count.
- **Connection pooling** — a `PgPoolOptions` pool sized by `max_connections` is built once in `new()` and reused for every fetch.
- **Type-aware row decoding** — integers, floats, booleans, `text`, `json`/`jsonb`, `timestamp(tz)`, `date`/`time`, `uuid`, `numeric`/`decimal`, and `bytea` are each converted to the right JSON shape (full numeric precision preserved as strings; binary base64-encoded); every other type arrives as its text output, never as a silent `null`.
- **Positional bind parameters** — `params` from config are bound as native scalar types (`$1`, `$2`, …), so a numeric or boolean bind compares correctly against a typed column instead of being coerced to `jsonb`.
- **Matrix-context binding** — `${parent.path}` tokens in the query are rewritten to additional positional bind markers and filled per parent record, so the same query template runs once per row produced by a parent in a [matrix](https://faucet-hq.github.io/faucet-stream/reference/config/) pipeline.
- **Incremental replication** — `replication: { type: incremental, column, initial_value }` reads only rows changed since the stored bookmark, in cursor order, without skipping rows that share a cursor value; a crash replays at most one page (see [Incremental replication](#incremental-replication)).
- **Credential redaction** — the connection URL is masked in `Debug` output and stripped from the emitted lineage dataset URI.

## Installation

```bash
# As a library:
cargo add faucet-source-postgres

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features source-postgres
```

`source-postgres` is an opt-in feature — it is not in the CLI default build. Enable it (or the umbrella `source` aggregate) when you need this connector.

## PostgreSQL to Parquet

Set `source.config.columnar: true` to opt into Arrow scalar batches for full
queries targeting a file-family Parquet sink with an inferred schema. The
CLI build needs `source-postgres,sink-file,file-format-parquet,arrow`; the
`full` build includes them. PostgreSQL types use the existing row decoder's
rendering, so exact decimals and timestamps still reach inferred columns as
text. Usage estimates on the Arrow path measure batch bytes.

Incremental queries, `batch_size: 0`, JSON or other unsupported query
results, explicit Parquet schemas, file rollover, and pipelines with
transforms or governance use the row path. When a query's result shape
requires rows, the same SQL cursor continues reading.

The columnar read is held to one contract: the batches read back, value for
value and key for key, are the records the row read emits, in the same pages
and with the same non-finite count. A statement with a `json` / `jsonb`
column (or any decoder that does not yield one scalar shape) is read on rows
as a whole; a cell the batch cannot hold exactly demotes the rest of the
statement to rows (the page in progress is completed as a rows page to the
same `batch_size` boundary). Nothing is coerced. Both cases are counted in
`faucet_source_scalar_fallback_total{reason}` and logged once. The Arrow
column order follows `serde_json::Map`, i.e. the source column order only
when `serde_json` has `preserve_order`, otherwise sorted by name, exactly
like the file the row path writes. Byte metering differs by path (Arrow memory
size on a batch, a JSON estimate on rows), so usage estimates move with the
switch. The shared machinery is `faucet_core::columnar::scalar`, proven by
`faucet-conformance`'s `assert_scalar_matches_rows`. Measured (median of 3,
2,000,000 rows to Parquet, PostgreSQL 17 container): 2.23x faster end to end
than the row read, byte-identical output; a statement read on rows (for
example with a `json` column) has no speed-up. See [benchmarks/sql-columnar](../../../benchmarks/sql-columnar/README.md).
See [the runnable example](../../../cli/examples/postgres_to_parquet.yaml).

## Quick start

```yaml
# pipeline.yaml — faucet run pipeline.yaml
version: 1
pipeline:
  source:
    type: postgres
    config:
      connection_url: postgres://user:pass@localhost:5432/app
      query: SELECT id, name, email FROM users WHERE active = true
  sink:
    type: file
    config:
      path: ./users.jsonl
```

```bash
faucet run pipeline.yaml
```

## Configuration reference

All fields live under `pipeline.source.config`.

### Core

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `connection_url` | string | — *(required)* | PostgreSQL connection URL (`postgres://user:pass@host:5432/db`). Masked in `Debug` output and stripped from the lineage URI. Under `faucet serve`, credentials, host, port, database and certificates come from the URL only: `PGPASSWORD`, the password file (`~/.pgpass` / `PGPASSFILE`), `PGHOST`, `PGPORT`, `PGDATABASE` and `PGAPPNAME` are not read; a URL with no user is refused while `PGUSER` is set, as is one with no client certificate while `PGSSLCERT` / `PGSSLKEY` is set, no root certificate while `PGSSLROOTCERT` is set, or no `options` while `PGOPTIONS` is set (`PGSSLMODE` still applies). Elsewhere (`faucet run`, a library) the `PG*` variables and the password file fill what the URL leaves out, as with libpq. |
| `query` | string | — *(required)* | SQL query to execute. May contain positional placeholders `$1`, `$2`, … and `${parent.path}` matrix-context tokens. |
| `params` | array | `[]` | Bind parameters for the query, in positional order. Each value is bound as its native scalar type (string / integer / float / bool / null). Integer params bind exactly as `int8` — no `f64` precision loss, so large 64-bit ids compare correctly. A value above `i64::MAX` (Postgres has no unsigned 64-bit type) is refused; pass it as a string and cast it (`$1::numeric`). |

### Reliability & batching

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_connections` | int | `10` | Maximum connections in the `sqlx` pool. |
| `batch_size` | int | `1000` | Rows per `StreamPage`. **`0` = no batching** — the cursor is fully drained and the entire result set is emitted in a single page (see [Streaming & batching](#streaming--batching)). Values above `MAX_BATCH_SIZE` (1,000,000) are rejected at construction. |
| `read_timeout_secs` | int | `3600` | Longest the source waits on the server for the next row before the read fails (`0` = forever), so a peer that vanished without closing the connection (a failover, a NAT/LB idle eviction) cannot hang a run. It also bounds the wait for the **first** row — a query that computes for longer than this before returning anything fails, so raise it for long analytical queries — and every describe, discovery, shard-bounds and digest round trip. The driver has no TCP keepalive setting, so this timeout is the only detector of a vanished peer; connecting is bounded by the pool's 30 s acquire timeout. |
| `json_big_numbers` | `fail` \| `string` | `fail` | A number inside a JSON column that a 64-bit float cannot represent exactly (more than about 17 significant digits, or beyond the 64-bit integer range): `fail` fails the read with an error naming the column and the number's leading digits; `string` emits it as a JSON string holding its exact digits (one warning per column). Checked on the column's text, never after conversion. |
| `shard` | object | *(unset)* | Optional [Mode B sharding](#sharded-execution-cluster-mode-b): `{ key: <integer column> }`. Opts the source into primary-key range splitting under `faucet serve --cluster`; no effect on a plain `faucet run`. |
| `replication` | object | `{ type: full }` | `{ type: incremental, column, initial_value }` reads only rows changed since the stored bookmark — see [Incremental replication](#incremental-replication). |
| `state_key` | string | *(derived)* | State-store key for the incremental bookmark. |

## Examples

### Parameterized query

Bind a literal value into the query. Parameters are positional (`$1` maps to `params[0]`):

```yaml
version: 1
name: shipped_orders
pipeline:
  source:
    type: postgres
    config:
      connection_url: postgres://user:pass@localhost:5432/app
      query: SELECT * FROM orders WHERE status = $1 AND total > $2
      params:
        - shipped
        - 100.0
  sink:
    type: file
    config:
      path: ./shipped_orders.jsonl
```

### Archive a large table to S3, tuned pool and page size

```yaml
version: 1
name: postgres_to_s3
pipeline:
  source:
    type: postgres
    config:
      connection_url: postgres://user:pass@localhost:5432/app
      query: SELECT * FROM events WHERE created_at < $1::timestamptz
      params:
        - "2026-01-01T00:00:00Z"   # a string param is bound as text: cast it
      max_connections: 12
      batch_size: 5000
  sink:
    type: s3
    config:
      bucket: my-archive-bucket
      prefix: events/2025/
      region: us-east-1
      file_extension: .jsonl
      max_records_per_file: 50000
      concurrency: 16
```

### Small lookup table, single page (load-job friendly)

Set `batch_size: 0` to emit the whole result set as one page — ideal feeding a sink that prefers one large request (SQL `COPY`, a BigQuery load job, a Snowflake stage upload):

```yaml
version: 1
pipeline:
  source:
    type: postgres
    config:
      connection_url: postgres://user:pass@localhost:5432/app
      query: SELECT code, label FROM country_codes
      batch_size: 0
  sink:
    type: bigquery
    config:
      project_id: my-project
      dataset_id: ref
      table_id: country_codes
```

### Secrets-manager interpolation

Keep the credentials out of the config file — the CLI resolves `${vault:…}` / `${aws-sm:…}` / `${gcp-sm:…}` / `${azure-kv:…}` at load time when built with the matching `secrets-*` feature:

```yaml
pipeline:
  source:
    type: postgres
    config:
      connection_url: ${vault:secret/data/warehouse#dsn}
      query: SELECT * FROM customers
```

## Streaming & batching

`PostgresSource::stream_pages` drives a `sqlx` row cursor (`Query::fetch`) without buffering the full result. Rows are accumulated into a `batch_size` buffer and yielded as a `StreamPage` once the buffer fills; the trailing partial page (if any) is yielded after the cursor drains. The pipeline writes each page to the sink as it arrives, so memory is bounded by `O(batch_size)` on both ends.

`batch_size = 0` is the **"no batching" sentinel** — the cursor is drained completely and the entire result set is emitted in a single `StreamPage`. Use it for small lookup tables, or for downstream sinks (SQL `COPY`, BigQuery load jobs, Snowflake stage uploads) that prefer one large request to many small ones.

The trait-level `batch_size` argument to `stream_pages` is informational; the source always uses its own config field as the authoritative knob, so a pipeline-supplied hint cannot silently override an explicit config value.

With `replication: { type: full }` (the default) every page carries `bookmark: None`. With `replication: { type: incremental }` every page carries the bookmark after its last row — see [Incremental replication](#incremental-replication). The source does not provide effectively-once delivery on its own (pair it with a keyed upsert sink for that). For change data capture, see [`faucet-source-postgres-cdc`](https://crates.io/crates/faucet-source-postgres-cdc).

## Incremental replication

`replication: { type: incremental }` reads only the rows that changed since the last run. The bookmark lives in the pipeline's [state store](https://faucet-hq.github.io/faucet-stream/cookbook/state/), so pair it with a durable `state:` block (`file`, `redis` or `postgres`).

```yaml
pipeline:
  source:
    type: postgres
    config:
      connection_url: "postgres://faucet:faucet@localhost:5432/app"
      query: "SELECT id, status, updated_at FROM orders"
      replication:
        type: incremental
        column: updated_at          # an output column of the query
        initial_value: "1970-01-01T00:00:00Z"
  sink: { type: file, config: { path: ./out/orders.jsonl, if_exists: append } }
  state: { type: file, config: { path: ./.faucet-state } }
```

| Field | Default | Description |
|-------|---------|-------------|
| `replication.type` | `full` | `full` reads the whole result every run; `incremental` reads from the stored bookmark. |
| `replication.column` | — *(required)* | Output column holding the cursor (`updated_at`, an increasing id). |
| `replication.initial_value` | — *(required)* | Inclusive lower bound for the first run, before a bookmark is stored. Not `null`. |
| `state_key` | derived | Explicit state-store key. Default `postgres:<host>:<fingerprint of the database URL and query>`; the CLI overrides it with the row's own key. |

**Bookmarks written by an earlier release.** Earlier releases spelled `timestamptz` as `+00:00` with a variable fraction and `timestamp` with a space. A stored incremental bookmark in the old spelling still resumes without loss (it is bound through a cast), but the rows sharing the stored cursor value are read once more on the first run.

**How it reads.** The source wraps the query as `SELECT * FROM (<query>) AS q WHERE q.<column> >= <bookmark> ORDER BY q.<column>`, so the server filters and orders by the cursor (index it). The bookmark is bound as `CAST($n AS <type of column>)`, so a timestamp, numeric or date cursor compares natively. To apply the cursor further inside the query — a CTE, a join, an aggregate the planner cannot push into — write `${bookmark}` there with `>=` (`WHERE o.updated_at >= ${bookmark}`); a `> ${bookmark}` is refused at load time because it would skip rows that share the bookmark value.

**Rows that share a cursor value are never skipped.** A strict `> bookmark` loses a row that commits after a run with the same `updated_at` as the last row read. Instead the bookmark stores the last cursor value **and** a 128-bit fingerprint of every row already emitted at that value — `{"value": "...", "boundary": ["<fingerprint>", ...]}`. The next read re-reads that value with `>=` and drops only the fingerprints it holds, so:

- a row committed late at the boundary value is emitted;
- a boundary row updated in place without its cursor moving is emitted again (its fingerprint changed);
- identical rows at that value are counted (the fingerprint repeats once per copy), so a late copy of a row already emitted is still delivered;
- every row the server returns past the bookmark is kept — the server compared and ordered it by the column's own type and collation (a text column holding numbers or mixed-offset timestamps included);
- nothing already written is emitted twice.

The fingerprint covers the whole row, so no key column is needed. When more than 10,000 rows share one cursor value the set is dropped (`"boundary": null`) and the next read re-emits every row at that value — duplicates, never loss (a warning names the column). A bare value written with `faucet state set` reads as that value with an empty boundary.

**A crash replays at most one page.** Every page carries the bookmark after its last row, and the pipeline persists it only after the sink has written and flushed the page. The final page carries a bookmark even when it is empty.

**Limits.** Rows whose cursor is `NULL` are never read — use a `NOT NULL` column or `COALESCE` it in the query. A row that commits with a cursor value *below* the stored bookmark (a long transaction that stamped `updated_at` before it committed) is not seen; use a cursor the database sets at commit, or the CDC source, when that matters. The cursor column must be orderable by the server; client-side, rows provably before the bookmark (numbers, decimal strings, timestamps, dates) are dropped as a backstop, while other strings are left to the server's collation. Incremental replication works with [sharding](#sharded-execution-cluster-mode-b) (each shard keeps its own bookmark), and [range digests](#range-digests-faucet-verify-701) cover every row from `initial_value` on.

An incremental float cursor must be finite. If the query returns a cursor
containing NaN or infinity, the affected page fails before its bookmark advances.
Use a finite cursor or filter non-finite cursor values in the query.

> **Note** — Postgres' wire protocol sends rows from a simple `SELECT` in a single response (no server-side cursor by default). The streaming implementation bounds *client-side* memory at `O(batch_size)` and lets the sink begin writing as soon as the first batch is parsed off the wire.

## Supported column types

Columns are converted to JSON values by probing the row's value with each candidate Rust type in turn:

| PostgreSQL type | JSON shape |
|-----------------|------------|
| `json`, `jsonb` | native JSON value; a number a 64-bit float cannot hold exactly fails the read, or is kept as an exact string with `json_big_numbers: string` |
| `text`, `varchar`, `char` | string |
| `int8` / `bigint` | number (i64) |
| `int4` / `integer` | number (i32) |
| `int2` / `smallint` | number (i16) |
| `float8` / `double precision` | number (f64); `NaN` / `Infinity` / `-Infinity` as a `null` counted in the run summary (`non_finite`) |
| `float4` / `real` | number, through the value's shortest decimal form (`0.1`, not `0.10000000149011612`); non-finite values as a counted `null` |
| `bool` / `boolean` | boolean |
| `timestamptz` | string, RFC 3339 in UTC with six fraction digits (`2026-09-18T12:34:56.000000Z`) |
| `timestamp` | string, `YYYY-MM-DDTHH:MM:SS.ffffff` (no offset); `infinity` / `-infinity` as those strings (also for `timestamptz`) |
| `date` | string, `YYYY-MM-DD` |
| `time` | string, `HH:MM:SS.ffffff`; `24:00:00` stays `24:00:00` |
| `uuid` | string (canonical hyphenated) |
| `numeric`, `decimal` | string, exact at the declared scale (`1.50`); `NaN` / `Infinity` a counted `null` |
| `money` | string, the exact amount (`"1234.50"`, read through `money::numeric`, not the locale's `$1,234.50`) |
| `bytea` | string (base64) |
| any other type — arrays, enums, `interval`, `inet`/`cidr`, ranges, `timetz`, `xml`, `hstore`, … | string, the type's own text output (the same text postgres-cdc emits) |
| `NULL` | `null` |

Types without an exact native decode are read through their text output: the
source describes the query first and wraps it, casting only those columns. A
trailing `;` or `--` comment is fine (the source strips the semicolon and ends the comment before wrapping); a
data-modifying `WITH` (legal only at top level) cannot be wrapped; there, a non-NULL value of
such a type fails the run with an error naming the column instead of turning
into `null` — alias the columns or cast the value in SQL.

Every output column becomes a record field. A query that returns two columns
of the same name (`SELECT o.id, c.id …`) is refused with an error naming the
column, as the sqlite and mssql sources do: a record keeps one value per field,
so one column would be lost. Alias them (`o.id AS order_id, c.id AS customer_id`).

## Matrix-context binding

In a parent/child [matrix](https://faucet-hq.github.io/faucet-stream/reference/config/) pipeline, the query may reference fields from each parent record with `${parent_id.dotted.path}` tokens. At runtime these are rewritten to additional positional bind markers (appended after the static `params`) and filled per parent record, so a single query template fans out into one parameterized execution per parent row — never string-interpolated, so it is SQL-injection safe. A token may also be a whole quoted literal (`'${parent.name}'` binds the same way); a token embedded in a longer literal (`'x-${parent.id}'`), inside a quoted identifier or inside a comment cannot be bound and is refused when the config loads.

```yaml
matrix:
  - id: parent
    source: { ref: tenants }              # produces rows with a `tenant_id`
  - id: child
    parent: parent
    source:
      type: postgres
      config:
        connection_url: postgres://user:pass@localhost:5432/app
        query: SELECT * FROM orders WHERE tenant_id = ${parent.tenant_id}
```

## Config loading

Load a config from JSON, env vars, or a `.env` file via the helpers in `faucet_core::config`:

```rust,no_run
use faucet_core::config::{load_json, load_env_file};
use faucet_source_postgres::PostgresSourceConfig;

# fn example() -> Result<(), Box<dyn std::error::Error>> {
let config: PostgresSourceConfig = load_json("config.json")?;
let config: PostgresSourceConfig = load_env_file(".env", "PG_SOURCE")?;
# Ok(()) }
```

```json
{
  "connection_url": "postgres://analytics:password@db.example.com:5432/warehouse",
  "query": "SELECT id, name, created_at, metadata FROM events WHERE created_at > $1 ORDER BY created_at",
  "params": ["2025-01-01T00:00:00Z"],
  "max_connections": 5,
  "batch_size": 5000
}
```

```env
PG_SOURCE_CONNECTION_URL=postgres://user:password@localhost:5432/mydb
PG_SOURCE_QUERY=SELECT * FROM users
PG_SOURCE_MAX_CONNECTIONS=10
```

## Schema introspection

Print the JSON Schema for this source's config (drives `faucet validate` and `faucet init`):

```bash
faucet schema source postgres
```

## Library usage

```rust,no_run
use faucet_source_postgres::{PostgresSource, PostgresSourceConfig};
use faucet_core::Source;
use serde_json::json;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let config = PostgresSourceConfig::new(
    "postgres://user:pass@localhost:5432/app",
    "SELECT * FROM orders WHERE status = $1 AND total > $2",
)
.params(vec![json!("shipped"), json!(100.0)])
.with_max_connections(20)
.with_batch_size(5000);

let source = PostgresSource::new(config).await?;

// Drain the whole result set:
let orders = source.fetch_all().await?;
for order in &orders {
    println!("{order}");
}
# Ok(()) }
```

To wire it into a streaming pipeline, hand the source to `faucet_core::Pipeline` (or `run_stream`) together with any sink — each `StreamPage` is written as it arrives.

## How it works

- **Pool reuse** — `PostgresSource::new` validates `batch_size`, then builds one `PgPool` (`PgPoolOptions::max_connections(...)`) and stores it on the struct. Every fetch borrows a connection from the pool; nothing is reconnected per call.
- **True cursor streaming** — `stream_pages` calls `Query::fetch` (a `sqlx` cursor) and pulls rows with `try_next()`, converting each `PgRow` to a JSON object keyed by column name. Rows are batched into a reusable buffer and the buffer is swapped (`mem::replace`) on each yield to avoid reallocation churn.
- **Typed binding** — config and context parameters are bound as native scalars (string / i64 / f64 / bool / null), never as raw `jsonb`. Binding a `serde_json::Value` directly would encode it as `jsonb` and break comparisons against typed columns (e.g. `WHERE id = $1` against an integer column).
- **Errors** — a connection failure at construction surfaces as `FaucetError::Config`, a query failure as `FaucetError::Source`, each with the underlying `sqlx` message; an out-of-range `batch_size` is rejected at construction.

## Lineage dataset URI

`postgres://<host>:<port>/<db>?query=<sql>` (credentials stripped) — e.g. `postgres://host:5432/app?query=SELECT id FROM orders`.

## Feature flags

This crate has no optional features of its own. Enable it in the CLI or umbrella crate via the `source-postgres` feature.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| `FaucetError::Config: PostgreSQL connection failed: …` | Bad host/port/db, wrong credentials, or the server is unreachable / not accepting TCP. Verify the `connection_url` and that the DB is up and reachable from the runner. |
| `FaucetError::Source: PostgreSQL query failed: …` | Invalid SQL, a missing table/column, or insufficient privileges. Run the query directly with `psql` to confirm it works for that role. |
| `operator does not exist: integer = text` (or similar) | A `params` value's JSON type doesn't match the column type. Use the matching JSON scalar — e.g. `42` (number) for an integer column, not `"42"` (string). |
| `FaucetError::Config: batch_size must be …` | `batch_size` exceeds `MAX_BATCH_SIZE` (1,000,000). Lower it, or use `0` for a single un-chunked page. |
| Run uses too much memory on a huge table | Lower `batch_size` so each page is smaller, and ensure the sink flushes per page. Avoid `batch_size: 0` for very large result sets — it materializes everything in one page. |
| A `numeric`/`timestamp`/`uuid` arrives as a string | Intentional — these are encoded as strings to preserve exact precision / format. Cast downstream (e.g. a `cast` transform) if you need a JSON number. |
| A run fails with "has type … which the source cannot decode" | The query is a data-modifying `WITH`, so a type without a native decode could not be read as text. Cast the value to `text` in SQL. |
| A run fails with "query returns two columns named …" | Two output columns share a name. Alias them so each becomes its own field. |
| Connection-pool exhaustion under high matrix fan-out | Many matrix children share the pool. Raise `max_connections`, or lower the pipeline's `execution.max_concurrent`. |
| Credentials appear in logs | The DSN is masked in `Debug` and stripped from the lineage URI, but never run a connector config holding a resolved secret with `FAUCET_LOG=debug` — third-party `sqlx` logging is outside faucet's redaction boundary. |

## See also

- [Connector reference](https://faucet-hq.github.io/faucet-stream/reference/connectors/) · [Choosing a connector](https://faucet-hq.github.io/faucet-stream/reference/choosing/)
- [`faucet-source-postgres-cdc`](https://crates.io/crates/faucet-source-postgres-cdc) — resumable change data capture via logical replication
- [`faucet-sink-postgres`](https://crates.io/crates/faucet-sink-postgres) — the PostgreSQL sink (insert / upsert / delete)
- [`faucet-source-mysql`](https://crates.io/crates/faucet-source-mysql) · [`faucet-source-sqlite`](https://crates.io/crates/faucet-source-sqlite) · [`faucet-source-mssql`](https://crates.io/crates/faucet-source-mssql)

## Sharded execution (cluster Mode B)

Key ranges are re-planned every run, so `shard:` cannot be combined with incremental replication (`faucet validate` refuses it when a `state:` block is set): a range could move to a shard whose cursor is already past a late row.

Under [`faucet serve --cluster`](https://faucet-hq.github.io/faucet-stream/cookbook/cluster/),
a top-level `shard: { count: N }` block splits this source into contiguous
primary-key ranges that different cluster workers process concurrently. Opt in
by naming an integer-typed key column:

```yaml
shard:
  count: 8
pipeline:
  source:
    type: postgres
    config:
      connection_url: ${env:PG_URL}
      query: "SELECT * FROM events"
      shard: { key: id }   # integer column to range-partition on
```

The coordinator computes `MIN(key)` / `MAX(key)` once and splits that range
into half-open slices (`"key"` in the generated predicate, injection-safe).
The boundary shards stay open-ended so rows inserted outside the captured
range during the run are still read, and exactly one shard additionally
matches `key IS NULL` so nullable keys are never silently dropped. Each shard
keeps its own state key (`{run}::{shard}`), so a reassigned shard resumes
where its previous owner left off.

Outside the cluster coordinator the `shard` config has **no effect** — a plain
`faucet run` streams the whole query.

## Capabilities

Declares `discover`, `range_read` and `range_digest` (`faucet verify` reads and digests one integer-key range server-side), and `shardable` when a `shard:` block is set. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every query runs through the pipeline's `CallContext` (#880): the run's deadline and cancel token end an in-flight query, or a stalled row read, promptly; `read_timeout_secs` still bounds each server read. Each query counts as one `query` round trip in `faucet_source_roundtrips_total` (`describe` for type probes, `discover` for catalog reads). Reads are not retried.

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

## Observability

Metrics emitted by this source are labelled `connector="postgres"`.

## Range digests (`faucet verify`, #701)

The source implements `Source::range_digest`: `faucet verify` asks it for a
**server-side content digest** of one integer-key range — `count(*)`, the
exact sum of a 60-bit prefix of each row's `MD5` over the compared columns
(NULL rendered distinctly from an empty string), and the key bounds —
computed by one aggregate query over the range-wrapped `query`. Algorithm id
`postgres:md5-60-sum:v1`; two digests compare only when both sides report the same id, so a
pair of these sources verifies without shipping any rows for the ranges that
match (other pairings stream and hash client-side). See the [verification
cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/verify/).

## Declared column types

The source declares the query's columns and their types (`Source::declared_columns`, #955) from the describe its read makes, so a sink that creates its table types it from the source rather than from the first page's JSON values. See [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types).

## Typed cursor binds

A `bytea` cursor compares as `decode($n, 'base64')` of the base64 bookmark it
emitted, and a `json` / `jsonb` cursor binds the bookmark's JSON text (so the
string `"1"` and the number `1` stay different). Stored bookmarks are unchanged.
`${bookmark}` inside a string literal or comment is not a bind token.

## Row reads and numeric declarations

A buffered row is taken without the per-call wrapper (`faucet_core::io::ready_first`); a read that would wait still gets the full timeout, deadline and cancel. `numeric(p,s)` declarations decode the signed scale PostgreSQL 15+ stores; a negative scale or one past the precision is typed from the values instead of a wrong declaration. A query may end in `;` or a comment under `replication: incremental`.
