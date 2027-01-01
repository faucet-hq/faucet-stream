# faucet-source-mysql

[![Crates.io](https://img.shields.io/crates/v/faucet-source-mysql.svg)](https://crates.io/crates/faucet-source-mysql)
[![Docs.rs](https://docs.rs/faucet-source-mysql/badge.svg)](https://docs.rs/faucet-source-mysql)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-source-mysql.svg)](https://github.com/faucet-hq/faucet-stream#license)

A **MySQL query source** that runs a SQL query and streams the rows out as `serde_json::Value` records.

Part of the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem.

Built on `sqlx` with a pooled, async connection and a true row cursor (`Query::fetch`) — rows are decoded and handed to the sink as they arrive off the wire, so client-side memory stays bounded by `batch_size` no matter how large the result set is. Reach for it to pull tables, filtered extracts, or analytics queries out of MySQL / MariaDB into any faucet-stream sink, or to fan a query out per parent record in a matrix pipeline.

## Feature highlights

- **Streaming row cursor** — `Source::stream_pages` drives a sqlx cursor and yields one `StreamPage` per `batch_size` rows; the sink starts writing before the query finishes draining.
- **Connection pooling** — a single `MySqlPool` is built once in `new()` and reused for every fetch; size it with `max_connections` (default `10`).
- **Rich type decoding** — JSON, integers, floats, booleans, `DATETIME`/`TIMESTAMP`/`DATE`/`TIME`, `DECIMAL` (exact precision), and `BLOB`/`BINARY` (base64) all map to sensible JSON; text with a binary collation (`utf8mb4_bin`, the `BINARY` attribute) stays text.
- **Parameterised per-record queries** — in a parent/child matrix run, `${parent.field}` tokens in the query are substituted as **safe bind parameters** (`?` placeholders), never string-interpolated. A token that is a whole quoted literal (`'${parent.name}'`) binds too; one embedded in a longer literal, a quoted identifier or a comment is refused when the config loads.
- **TLS by default** — built with `tls-rustls`; encrypted connections need no extra dependency.
- **Incremental replication** — `replication: { type: incremental, column, initial_value }` reads only rows changed since the stored bookmark, in cursor order, without skipping rows that share a cursor value; a crash replays at most one page (see [Incremental replication](#incremental-replication)).
- **Credential-safe** — the connection URL is masked in `Debug` output and stripped from the lineage dataset URI.
- **`batch_size: 0` sentinel** — drain the whole result set into a single page for small lookup tables or load-job-style sinks.

## Installation

```bash
# As a library:
cargo add faucet-source-mysql
cargo add tokio --features full

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features source-mysql
```

Or via the umbrella crate:

```bash
cargo add faucet-stream --features source-mysql
```

The MySQL source is **not** in the CLI/umbrella default build — enable the `source-mysql` feature explicitly.

## Quick start

```yaml
# pipeline.yaml — faucet run pipeline.yaml
version: 1
pipeline:
  source:
    type: mysql
    config:
      connection_url: mysql://user:pass@localhost:3306/mydb
      query: SELECT id, name, email FROM users WHERE active = 1 ORDER BY id
  sink:
    type: file
    config:
      path: ./users.jsonl
```

```bash
faucet run pipeline.yaml
```

## Configuration reference

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `connection_url` | string | — *(required)* | MySQL connection URL, e.g. `mysql://user:pass@host:3306/db`. Masked in `Debug` output and stripped from the lineage URI. |
| `query` | string | — *(required)* | The SQL query to execute. May contain `${parent.field}` tokens that are bound as parameters in a matrix run (see [Per-record queries](#per-record-queries-matrix-pipelines)). |
| `max_connections` | int | `10` | Maximum connections in the sqlx pool. |
| `batch_size` | int | `1000` | Rows per emitted `StreamPage`. **`0` = no batching** (drain the whole result set into one page). Values above `MAX_BATCH_SIZE` (1,000,000) are rejected at construction by `faucet_core::validate_batch_size`. |
| `read_timeout_secs` | int | `3600` | Longest the source waits on the server for the next row before the read fails (`0` = forever), so a peer that vanished without closing the connection cannot hang a run. |
| `net_write_timeout_secs` | int | `3600` | Sets the session's `net_write_timeout`: how long the server waits for the source to read more of a result. The pipeline stops reading while the sink writes a page, so the server default (60 s) aborts large extracts behind a slow sink with "Lost connection … during query". `0` keeps the server setting. |
| `json_big_numbers` | `fail` \| `string` | `fail` | A number inside a JSON column that a 64-bit float cannot represent exactly (more than about 17 significant digits, or beyond the 64-bit integer range): `fail` fails the read with an error naming the column and the number's leading digits; `string` emits it as a JSON string holding its exact digits (one warning per column). Checked on the column's text, never after conversion. |
| `columnar` | bool | `false` | Opt-in scalar Arrow batches for a full, batched read into a Parquet file sink with an inferred schema; see [Columnar reads](#columnar-reads). Needs the crate's `arrow` feature (otherwise ignored with one warning). |
| `shard` | object | *(unset)* | Optional [Mode B sharding](#sharded-execution-cluster-mode-b): `{ key: <integer column> }`. Opts the source into primary-key range splitting under `faucet serve --cluster`; no effect on a plain `faucet run`. |
| `replication` | object | `{ type: full }` | `{ type: incremental, column, initial_value }` reads only rows changed since the stored bookmark — see [Incremental replication](#incremental-replication). |
| `state_key` | string | *(derived)* | State-store key for the incremental bookmark. |

There is no separate `auth` block — credentials live in `connection_url` (and can be sourced from env or a secrets manager; see [Config loading](#config-loading)).

## Examples

### Filtered extract into Postgres

Reuses [`cli/examples/mysql_to_postgres.yaml`](https://github.com/faucet-hq/faucet-stream/blob/main/cli/examples/mysql_to_postgres.yaml):

```yaml
version: 1
name: mysql_to_postgres
pipeline:
  source:
    type: mysql
    config:
      connection_url: mysql://user:pass@localhost/legacy
      query: SELECT id, name, address, created_at FROM customers ORDER BY id
      max_connections: 16
  sink:
    type: postgres
    config:
      connection_url: postgres://user:pass@localhost/modern
      table_name: customers_imported
      column_mapping: auto_map
      batch_size: 1000
      max_connections: 10
```

### Rolling time window into stdout

```yaml
version: 1
pipeline:
  source:
    type: mysql
    config:
      connection_url: ${env:MYSQL_URL}
      query: >
        SELECT id, type, payload, created_at
        FROM events
        WHERE created_at >= CURDATE() - INTERVAL 7 DAY
        ORDER BY created_at
      batch_size: 5000
  sink:
    type: stdout
    config:
      format: jsonl
```

### Small lookup table — one large page

```yaml
version: 1
pipeline:
  source:
    type: mysql
    config:
      connection_url: ${env:MYSQL_URL}
      query: SELECT code, label FROM country_codes
      batch_size: 0          # drain the whole result set into a single page
  sink:
    type: bigquery
    config:
      project_id: my-project
      dataset_id: ref
      table_id: country_codes
```

### Per-record queries (matrix pipelines)

When a row runs once per record emitted by a `parent`, `${parent.field}` tokens in the `query` are resolved per record as **bind parameters** — the value is never spliced into the SQL text:

```yaml
version: 1
name: orders_per_customer
pipeline:
  sources:
    customers:
      type: mysql
      config:
        connection_url: ${env:MYSQL_URL}
        query: SELECT id FROM customers WHERE region = 'EU'
    orders:
      type: mysql
      config:
        connection_url: ${env:MYSQL_URL}
        query: SELECT id, total FROM orders WHERE customer_id = ${customers.id}
  sink:
    type: file
    config:
      path: ./orders.jsonl
matrix:
  - id: customers
    source: { ref: customers }
  - id: orders
    parent: customers
    source: { ref: orders }
```

## Streaming & batching

`MysqlSource::stream_pages` drives a sqlx row cursor (`Query::fetch`) without buffering the full result. Rows are accumulated into a `batch_size` buffer and yielded as a `StreamPage` once the buffer fills; the trailing partial page (if any) is yielded after the cursor drains. This bounds *client-side* memory at `O(batch_size)` and lets the sink begin writing as soon as the first batch is parsed off the wire.

`batch_size = 0` is the **"no batching" sentinel** — the cursor is drained completely and the entire result set is emitted in a single `StreamPage`. Use it for small lookup tables, or for downstream sinks (SQL `COPY`, BigQuery load jobs, Snowflake stage uploads) that prefer one large request to many small ones.

The trait-level `batch_size` argument to `stream_pages` is ignored in favour of the config field — the config is the authoritative, user-facing knob, so a pipeline-supplied hint can never silently override an explicit config value.

> **Note** — MySQL's wire protocol sends rows from a simple `SELECT` in a single response (no server-side cursor), so the streaming here bounds memory on the client side rather than asking the server to page. True server-side cursor streaming is tracked separately as a follow-up.

With `replication: { type: full }` (the default) every page carries `bookmark: None`. With `replication: { type: incremental }` every page carries the bookmark after its last row — see [Incremental replication](#incremental-replication). For change-data-capture against MySQL binlogs, use [`faucet-source-mysql-cdc`](https://crates.io/crates/faucet-source-mysql-cdc).

## Incremental replication

`replication: { type: incremental }` reads only the rows that changed since the last run. The bookmark lives in the pipeline's [state store](https://faucet-hq.github.io/faucet-stream/cookbook/state/), so pair it with a durable `state:` block (`file`, `redis` or `postgres`).

```yaml
pipeline:
  source:
    type: mysql
    config:
      connection_url: "mysql://faucet:faucet@localhost:3306/app"
      query: "SELECT id, status, updated_at FROM orders"
      replication:
        type: incremental
        column: updated_at          # an output column of the query
        initial_value: "1970-01-01 00:00:00"
  sink: { type: file, config: { path: ./out/orders.jsonl, if_exists: append } }
  state: { type: file, config: { path: ./.faucet-state } }
```

| Field | Default | Description |
|-------|---------|-------------|
| `replication.type` | `full` | `full` reads the whole result every run; `incremental` reads from the stored bookmark. |
| `replication.column` | — *(required)* | Output column holding the cursor (`updated_at`, an increasing id). |
| `replication.initial_value` | — *(required)* | Inclusive lower bound for the first run, before a bookmark is stored. Not `null`. |
| `state_key` | derived | Explicit state-store key. Default `mysql:<host>:<fingerprint of the database URL and query>`; the CLI overrides it with the row's own key. |

**How it reads.** The source wraps the query as `SELECT * FROM (<query>) AS q WHERE q.<column> >= <bookmark> ORDER BY q.<column>`, so the server filters and orders by the cursor (index it). To apply the cursor further inside the query — a CTE, a join, an aggregate — write `@bookmark` there with `>=` (`WHERE o.updated_at >= @bookmark`); it is bound as a `?` parameter (a longer name such as `@bookmark_2`, or the text inside a quoted string or identifier, is left alone), and a `> @bookmark` is refused at load time because it would skip rows that share the bookmark value. `DATETIME` and `TIMESTAMP` cursors are read as RFC 3339 strings and bound back as such.

**Rows that share a cursor value are never skipped.** A strict `> bookmark` loses a row that commits after a run with the same `updated_at` as the last row read. Instead the bookmark stores the last cursor value **and** a 128-bit fingerprint of every row already emitted at that value — `{"value": "...", "boundary": ["<fingerprint>", ...]}`. The next read re-reads that value with `>=` and drops only the fingerprints it holds, so:

- a row committed late at the boundary value is emitted;
- a boundary row updated in place without its cursor moving is emitted again (its fingerprint changed);
- identical rows at that value are counted (the fingerprint repeats once per copy), so a late copy of a row already emitted is still delivered;
- every row the server returns past the bookmark is kept — the server compared and ordered it by the column's own type and collation (a text column holding numbers or mixed-offset timestamps included);
- nothing already written is emitted twice.

**Single-precision cursors.** When the bookmark is a non-integer number, the
source first describes the query. If the cursor column is `FLOAT`, the bookmark
is replaced by its exact single-precision value (bound as a native `DOUBLE`; MySQL compares a `FLOAT` as a double, exactly), in the outer filter
and in every `@bookmark`: the stored `0.7` sits above the column's
`0.699999988…` when compared as a double, which would skip the rows at the
bookmark. The value comes from
[`faucet_core::fidelity::f32_cursor_bound`](https://docs.rs/faucet-core/latest/faucet_core/fidelity/fn.f32_cursor_bound.html):
it is never above the bookmark, so a wrong describe costs a re-read row, never
a lost one. A failed describe, or a `column` that names no column or two of
them, fails the read. Integer, decimal, text and timestamp cursors are not
described and are compared exactly as before.

The fingerprint covers the whole row, so no key column is needed. When more than 10,000 rows share one cursor value the set is dropped (`"boundary": null`) and the next read re-emits every row at that value — duplicates, never loss (a warning names the column). A bare value written with `faucet state set` reads as that value with an empty boundary.

**A crash replays at most one page.** Every page carries the bookmark after its last row, and the pipeline persists it only after the sink has written and flushed the page. The final page carries a bookmark even when it is empty.

**Limits.** Rows whose cursor is `NULL` are never read — use a `NOT NULL` column or `COALESCE` it in the query. A row that commits with a cursor value *below* the stored bookmark (a long transaction that stamped `updated_at` before it committed) is not seen; use a cursor the database sets at commit, or the CDC source, when that matters. The cursor column must be orderable by the server; client-side, rows provably before the bookmark (numbers, decimal strings, timestamps, dates) are dropped as a backstop, while other strings are left to the server's collation. Incremental replication works with [sharding](#sharded-execution-cluster-mode-b) (each shard keeps its own bookmark), and [range digests](#range-digests-faucet-verify-701) cover every row from `initial_value` on.

## Column types

Columns are converted to JSON in order of likelihood. Only SQL `NULL` becomes `null`: a value of a type the source cannot decode (`GEOMETRY`, for one) fails the read naming the column — convert it in the query (`ST_AsText(g)`, `CAST(c AS CHAR)`).

| MySQL type | JSON shape |
|------------|------------|
| `json` | native JSON value; a number a 64-bit float cannot hold exactly (a `DECIMAL` stored in the document) fails the read, or is kept as an exact string with `json_big_numbers: string` |
| `varchar`, `text`, `char` | string |
| `bigint` | number (i64) |
| `int`, `mediumint` | number (i32) |
| `smallint`, `tinyint` | number (i16) |
| `double` | number (f64) |
| `float` | number, through the value's shortest decimal form (`0.1`, not `0.10000000149011612`) |
| `tinyint(1)`, `boolean` | number `0` / `1` (MySQL stores `BOOLEAN` as `TINYINT(1)` and reports no separate type) |
| `datetime`, `timestamp` | string (RFC 3339 / ISO-8601) |
| `date` | string (ISO-8601) |
| zero or invalid `date` / `datetime` / `timestamp` (`0000-00-00`, allowed without `NO_ZERO_DATE`) | string, MySQL's own text: `"0000-00-00"`, `"0000-00-00 00:00:00"`, as `mysql-cdc` spells a zero `DATE` / `DATETIME` |
| `time` | string `[-]HH:MM:SS[.fff]` — a duration: the sign and hours of 24 and more are kept (`-01:30:00`, `838:59:59`) |
| `decimal`, `numeric` | string, exact and never in exponent form (`0.0000001000`) |
| `blob`, `binary`, `varbinary` | string (base64) |
| `char`/`varchar`/`text` with a `_bin` collation or the `BINARY` attribute | string (the text, not base64) |

MySQL flags a text column with a binary collation the same way as a real binary
column, so the source describes each query and, when any column carries that
flag, reads the flagged columns' character sets with one zero-row probe
(`CHARSET(MAX(col))` over the query `LIMIT 0`). A query with duplicate column
names cannot be probed; there such text columns are still base64-encoded —
alias the columns.
| `NULL` | `null` |

## Capabilities

| Capability | Supported | Notes |
|------------|-----------|-------|
| Native streaming | ✅ | sqlx row cursor; one page per `batch_size` rows. |
| Connection pooling | ✅ | `max_connections`, reused across fetches. |
| Resume / bookmark state | ✅ | With `replication: { type: incremental }`; every page carries a bookmark. |
| Effectively-once delivery | ❌ | Source does not implement `supports_exactly_once`. |
| Write modes / upsert | — | Not applicable (this is a source). |
| Compression | ❌ | No `compression` feature. |
| Per-record (matrix) queries | ✅ | `${parent.field}` → SQL bind parameters. |

Declared capabilities: `scalar_columnar` (when `columnar: true` on a full, batched read), `discover`, `range_read` and `range_digest` (`faucet verify` reads and digests one integer-key range server-side), and `shardable` when a `shard:` block is set. `faucet list --json` prints the declaration.

## Config loading

Load a config from a JSON file, environment variables, or a `.env` file via the helpers in `faucet_core::config`:

```rust,no_run
use faucet_core::config::{load_json, load_env_file};
use faucet_source_mysql::MysqlSourceConfig;

# fn example() -> Result<(), Box<dyn std::error::Error>> {
let config: MysqlSourceConfig = load_json("config.json")?;
let config: MysqlSourceConfig = load_env_file(".env", "MYSQL_SOURCE")?;
# Ok(()) }
```

```json
{
  "connection_url": "mysql://analytics:password@db.example.com:3306/warehouse",
  "query": "SELECT id, name, created_at, status FROM orders WHERE created_at > '2025-01-01' ORDER BY created_at",
  "max_connections": 5,
  "batch_size": 5000
}
```

```env
MYSQL_SOURCE_CONNECTION_URL=mysql://user:password@localhost:3306/mydb
MYSQL_SOURCE_QUERY=SELECT * FROM users
MYSQL_SOURCE_MAX_CONNECTIONS=10
```

In CLI configs the `connection_url` can also be drawn from env, files, or a secrets manager via `${env:VAR}` / `${file:PATH}` / `${vault:...}` directives.

## Schema introspection

Print the JSON Schema for this connector's config:

```bash
faucet schema source mysql
```

Or from Rust:

```rust,no_run
use faucet_core::Source;
use faucet_source_mysql::{MysqlSource, MysqlSourceConfig};

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let source = MysqlSource::new(MysqlSourceConfig::new("mysql://localhost/db", "SELECT 1")).await?;
let schema = source.config_schema();
println!("{}", serde_json::to_string_pretty(&schema)?);
# Ok(()) }
```

## Dataset discovery

The source supports live introspection via `Source::discover()` (#211): it enumerates every base table in the connection's **current database** (`information_schema.tables` / `information_schema.columns` where `table_schema = DATABASE()`) and returns one dataset descriptor per table with:

- `name` — the bare table name (a MySQL connection is scoped to a single database, so no qualifier is needed); `kind: table`
- `schema` — the column shape as a JSON-Schema object (`data_type` mapped per the Column types table; columns with `IS_NULLABLE = 'YES'` become `["T", "null"]`)
- `estimated_rows` — the storage engine's approximate count from `information_schema.tables.table_rows` (InnoDB statistics — refresh with `ANALYZE TABLE`; `NULL` means no estimate)
- `config_patch` — `` { "query": "SELECT * FROM `table`" } ``, backtick-quoted (interior backticks doubled), ready to deep-merge over the connection config as a matrix row

Discovery reads catalog metadata only — it never scans table data.

## Library usage

```rust,no_run
use faucet_source_mysql::{MysqlSource, MysqlSourceConfig};
use faucet_core::Source;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let config = MysqlSourceConfig::new(
    "mysql://user:password@localhost:3306/mydb",
    "SELECT id, name, email FROM users WHERE active = 1",
)
.with_max_connections(20)
.with_batch_size(5000);

let source = MysqlSource::new(config).await?;

// One-shot collect:
let records = source.fetch_all().await?;
for record in &records {
    println!("{record}");
}
# Ok(()) }
```

Wire it into a pipeline to stream straight to any sink:

```rust,ignore
use faucet_source_mysql::{MysqlSource, MysqlSourceConfig};
use faucet_core::Pipeline;

let source = MysqlSource::new(
    MysqlSourceConfig::new("mysql://localhost/production", "SELECT * FROM events"),
).await?;
let pipeline = Pipeline::new(Box::new(source), Box::new(my_sink));
let result = pipeline.run().await?;
```

## How it works

`MysqlSource::new` validates `batch_size`, then builds one `MySqlPool` (`MySqlPoolOptions::max_connections`) and stores it on the struct — every subsequent fetch reuses the pool rather than reconnecting. `stream_pages` opens a sqlx cursor with `Query::fetch` and pulls rows incrementally via `TryStreamExt::try_next`, flushing a `StreamPage` each time the buffer reaches `batch_size`. Each row is turned into a JSON object keyed by column name (`row_to_json`), and per-column decoding (`mysql_value_to_json`) probes the likely sqlx types in order; a non-NULL value no probe accepts fails the read. A connection failure at construction surfaces as `FaucetError::Config`, a query failure as `FaucetError::Source`, each with the underlying sqlx error attached. Throughput is dominated by row width and network round-trips; benchmark with your own schema and `batch_size`.

## Lineage dataset URI

`mysql://<host>:<port>/<db>?query=<sql>` (credentials stripped) — e.g. `mysql://host:3306/app?query=SELECT id FROM orders`.

## Feature flags

The only optional Cargo feature is `arrow` (`faucet-core/arrow`), which compiles the opt-in [columnar read](#columnar-reads); the CLI and umbrella `arrow` feature forwards it. Enable the connector in the CLI / umbrella via the `source-mysql` feature. TLS (`tls-rustls`), `chrono`, `bigdecimal`, and `json` sqlx features are always compiled in.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| `FaucetError::Config: MySQL connection failed: ...` | Wrong host/port/credentials, the database is unreachable, or the URL scheme isn't `mysql://`. Verify the `connection_url` and that the server accepts the connection. |
| `FaucetError::Config: batch_size ...` at startup | `batch_size` exceeds `MAX_BATCH_SIZE` (1,000,000). Lower it, or use `0` to disable batching. |
| `FaucetError::Source: MySQL query failed: ...` | SQL syntax error, missing table/column, or insufficient privileges. Run the query directly against MySQL to confirm. |
| TLS handshake / certificate error | The server requires TLS the client can't negotiate. Adjust the server's TLS settings or supply the right host; `tls-rustls` is built in, so no extra dependency is needed. |
| A `DECIMAL` or `DATETIME` column arrives as a string | Intentional — `DECIMAL` is stringified to preserve exact precision and temporal types use ISO-8601. Cast downstream if you need a number. |
| `MySQL query returns two columns named "id"` | The query selects two columns with one name (a join's `id`). A record keeps one value per name, so the query is refused rather than dropping a column. Alias them: `SELECT a.id AS a_id, b.id AS b_id …`. |
| `MySQL column c has type T which the source cannot decode` | The column type isn't in the decode list. Convert it in the query (`ST_AsText(c)`, `CAST(c AS CHAR)`). |
| Run holds many connections open | `max_connections` is high relative to the workload. Lower it; the default of `10` is plenty for a single streaming query. |
| `${parent.field}` shows up literally in the SQL | The row isn't a matrix child of that parent (no `parent:` set), so the token was never resolved. Check the matrix wiring. |
| Need change-data-capture, not a snapshot | This source only runs point-in-time queries. Use [`faucet-source-mysql-cdc`](https://crates.io/crates/faucet-source-mysql-cdc) for binlog replication. |

## See also

- [Connector reference](https://faucet-hq.github.io/faucet-stream/reference/connectors/) · [Config grammar](https://faucet-hq.github.io/faucet-stream/reference/config/) · [CLI reference](https://faucet-hq.github.io/faucet-stream/reference/cli/)
- Related crates: [faucet-source-mysql-cdc](https://crates.io/crates/faucet-source-mysql-cdc) · [faucet-sink-mysql](https://crates.io/crates/faucet-sink-mysql) · [faucet-source-postgres](https://crates.io/crates/faucet-source-postgres)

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
    type: mysql
    config:
      connection_url: ${env:MYSQL_URL}
      query: "SELECT * FROM events"
      shard: { key: id }   # integer column to range-partition on
```

The coordinator computes `MIN(key)` / `MAX(key)` once and splits that range
into half-open slices (`` `key` `` in the generated predicate, injection-safe).
The boundary shards stay open-ended so rows inserted outside the captured
range during the run are still read, and exactly one shard additionally
matches `key IS NULL` so nullable keys are never silently dropped. Each shard
keeps its own state key (`{run}::{shard}`), so a reassigned shard resumes
where its previous owner left off.

Outside the cluster coordinator the `shard` config has **no effect** — a plain
`faucet run` streams the whole query.

## Timeouts, cancellation and retries

Every query runs through the pipeline's `CallContext` (#880): the run's deadline and cancel token end an in-flight query, or a stalled row read, promptly; `read_timeout_secs` still bounds each server read. Each query counts as one `query` round trip in `faucet_source_roundtrips_total` (`describe` for the charset probe, `discover` for catalog reads). Reads are not retried.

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

## Observability

Metrics emitted by this source are labelled `connector="mysql"`.

## Range digests (`faucet verify`, #701)

The source implements `Source::range_digest`: `faucet verify` asks it for a
**server-side content digest** of one integer-key range — `count(*)`, the
exact sum of a 60-bit prefix of each row's `MD5` over the compared columns
(NULL rendered distinctly from an empty string), and the key bounds —
computed by one aggregate query over the range-wrapped `query`. Algorithm id
`mysql:md5-60-sum:v1`; two digests compare only when both sides report the same id, so a
pair of these sources verifies without shipping any rows for the ranges that
match (other pairings stream and hash client-side). See the [verification
cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/verify/).

## Declared column types

The source declares the query's columns and their types (`Source::declared_columns`, #955) from the describe its read makes, so a sink that creates its table types it from the source rather than from the first page's JSON values. `DATETIME` is declared as a timestamp with a zone, because this source reads it as a UTC instant (`…+00:00`), the same as `TIMESTAMP`; `DECIMAL` is declared without precision (the describe does not report it). See [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types).

## Metadata timeouts

`read_timeout_secs` also bounds the describe and charset probes;
`metadata_timeout_secs` (default 300, `0` = none) bounds catalog discovery,
primary keys, shard bounds and range digests. Cursor values that differ only by
case or trailing spaces count as one value, and a cursor column the result
returns under another case is adopted.

## Columnar reads

`columnar: true` (default `false`, #1191) reads a full, batched query into
scalar Arrow batches instead of JSON records. It only has an effect when the
destination is a Parquet file sink with an inferred schema and no rollover
caps, and nothing in the pipeline needs the records (no transform, masking,
quality, contract, drift, DLQ, resilience, exactly-once, keyed write or
overwrite pass). It applies to a plain `faucet run` only: lineage, a catalog,
`--limit` and `faucet serve` read rows. Incremental reads and `batch_size: 0`
read rows.

The columnar read is held to one contract: the batches read back, value for
value and key for key, are the records the row read emits, in the same pages
and with the same non-finite count. A statement the batches cannot hold
exactly is read on rows as a whole, and a cell that surprises the batch
demotes the rest of the statement to rows (the page in progress is completed
as a rows page to the same `batch_size` boundary). Nothing is coerced. Both
cases are counted in `faucet_source_scalar_fallback_total{reason}` and logged
once.

| MySQL type | Arrow column |
|---|---|
| `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT`, `TINYINT/SMALLINT/MEDIUMINT/INT UNSIGNED`, `YEAR` | Int64 |
| `BIGINT UNSIGNED` | Int64, or UInt64 on a page that holds a value above `i64::MAX` |
| `FLOAT`, `DOUBLE` | Float64 (through the same `fidelity` renderings as the row read) |
| `CHAR`, `VARCHAR`, `TEXT`, `ENUM`, `SET`, `DECIMAL`, `DATE`, `DATETIME`, `TIMESTAMP`, `TIME`, `BLOB` / `BINARY` | Utf8 (exactly the text the row read renders; binary as base64) |
| `JSON`, and any column without one exact scalar shape | the whole statement is read on rows |

The Arrow column order follows `serde_json::Map`, i.e. the query's column order
only when `serde_json` has `preserve_order` (the `faucet` binary), otherwise
sorted by name, exactly like the file the row path writes. Byte metering
differs by path (Arrow memory size on a batch, a JSON estimate on rows), so
usage estimates move with the switch. Measured (median of 3, 2,000,000 rows to Parquet, MySQL 8.4 container): 2.26x faster end to end than the row read, byte-identical output. See [benchmarks/sql-columnar](../../../benchmarks/sql-columnar/README.md). The shared machinery is `faucet_core::columnar::scalar`,
proven by `faucet-conformance`'s `assert_scalar_matches_rows`. See
[the runnable example](../../../cli/examples/mysql_to_parquet.yaml).

## Row reads

A buffered row is taken without the per-call wrapper (`faucet_core::io::ready_first`); a read that would wait still gets the full timeout, deadline and cancel. A query may end in `;`, `-- ` or `#` comments under `replication: incremental`, `shard:` and `faucet verify`.
