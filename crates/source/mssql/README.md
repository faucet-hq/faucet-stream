# faucet-source-mssql

[![Crates.io](https://img.shields.io/crates/v/faucet-source-mssql.svg)](https://crates.io/crates/faucet-source-mssql)
[![Docs.rs](https://docs.rs/faucet-source-mssql/badge.svg)](https://docs.rs/faucet-source-mssql)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-source-mssql.svg)](https://github.com/faucet-hq/faucet-stream#license)

Microsoft **SQL Server** query source for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Runs a parameterized T-SQL statement over a pooled [`tiberius`](https://crates.io/crates/tiberius) connection, decodes each row into a typed `serde_json::Value`, and streams the result set back page-by-page so memory stays bounded regardless of how many rows the query returns.

Reach for it when you want to pull tables, views, or ad-hoc query results out of SQL Server (or Azure SQL) and land them in any faucet-stream sink — a file, another database, a warehouse, a queue — with one declarative config and no glue code. Built-in incremental replication lets repeat runs pick up only the rows that changed since last time.

## Feature highlights

- **Native row streaming** — overrides `Source::stream_pages` to walk `tiberius`'s `QueryStream` row-by-row, buffering into pages of `batch_size` and yielding each page as it fills. Peak memory is `O(batch_size)`, never the full result set.
- **Connection pooling** — a [`bb8`](https://crates.io/crates/bb8) pool of [`tiberius`](https://crates.io/crates/tiberius) 0.13 clients (connection manager in `faucet-common-mssql`) is built once in `new()` and reused for every query; size it with `max_connections` (default 10).
- **Incremental replication** — track a cursor column (e.g. `updated_at`) and read only rows not yet delivered, in cursor order, without skipping rows that share a cursor value (ties, late commits, `DATETIME`'s 1/300 s ticks); a crash replays at most one page (see [Resumable](#resumable)).
- **Positional bind parameters** — `params` are sent as `@P1`, `@P2`, … bind values, and `${parent.path}` matrix-context placeholders resolve to additional bind markers at runtime — no string interpolation into SQL.
- **Type-aware row decoding** — integers, floats, `BIT`, decimals (precision-preserving strings), dates/times, `DATETIMEOFFSET`, `UNIQUEIDENTIFIER`, and binary (base64) all map to sensible JSON.
- **Four TLS modes** — `prefer` (default), `require`, `trust_server_certificate`, `disable` — with an optional CA cert path, shared with the MSSQL sink via [`faucet-common-mssql`](https://crates.io/crates/faucet-common-mssql).
- **Per-query timeout** — `statement_timeout_secs` bounds each query (default 300s; `0` disables).
- **Credentials never logged** — the `Debug` impl masks the connection config, and the lineage URI strips credentials.

## Installation

```bash
# As a library:
cargo add faucet-source-mssql

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features source-mssql
```

This is an opt-in connector — it is not in the CLI default build. Enable it with the `source-mssql` feature (or the `source` / `full` aggregates).

## Quick start

```yaml
# pipeline.yaml — faucet run pipeline.yaml
version: 1
pipeline:
  source:
    type: mssql
    config:
      connection_url: "mssql://sa:Str0ng%40Pass@localhost:1433/sales"
      query: "SELECT id, email, updated_at FROM dbo.users"
  sink:
    type: file
    config:
      path: ./users.jsonl
```

```bash
faucet run pipeline.yaml
```

> URL credentials with special characters must be percent-encoded (`@` → `%40`, `:` → `%3A`, `/` → `%2F`).

## Configuration reference

### Core

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `connection_url` | string | — | `mssql://user:pass@host:1433/database` URL form. **Mutually exclusive** with `connection_string`; set exactly one. Host required; port defaults to `1433`; database optional. Credentials are percent-decoded. |
| `connection_string` | string | — | ADO.NET-style string handed straight to `tiberius`, e.g. `Server=tcp:host,1433;Database=db;User Id=sa;Password=...;`. **Mutually exclusive** with `connection_url`. The `tls` block is applied on top. |
| `query` | string | — *(required)* | T-SQL to run. Use `@P1`, `@P2`, … for `params`, and the literal `@bookmark` token (compared with `>=`) to apply the incremental cursor further inside the query. In incremental mode the query must not have a top-level `ORDER BY` (without `TOP`/`OFFSET`) or start with a CTE (`WITH …`), and every column must be named; `faucet validate` refuses the first two. |
| `params` | array | `[]` | Positional bind parameters (`@P1`…`@Pn`), typed from each JSON value. Sent in declaration order, before any matrix-context values. |

### Batching & reliability

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_connections` | int | `10` | Maximum pooled connections. |
| `batch_size` | int | `1000` | Records per emitted `StreamPage`. **`0` = no batching**: the entire result set is emitted as a single page (good for small lookup tables, or sinks that prefer one large request). |
| `columnar` | bool | `false` | Opt-in scalar Arrow batches for a full, batched read into a Parquet file sink with an inferred schema; see [Columnar reads](#columnar-reads). Needs the crate's `arrow` feature (otherwise ignored with one warning). |
| `shard` | object | *(unset)* | Optional [Mode B sharding](#sharded-execution-cluster-mode-b): `{ key: <integer column> }`. Opts the source into primary-key range splitting under `faucet serve --cluster`; no effect on a plain `faucet run`. |
| `statement_timeout_secs` | int (seconds) | `300` | Bounds the query's first response and every wait for the next row. **`0` disables** (wait indefinitely). |
| `state_key` | string | *(derived)* | Explicit state-store key for the incremental bookmark. When unset, a stable key is derived from the server's host, port and database plus a fingerprint of the query (`connection_url` or `connection_string`). Before #930 A39-F011 it named the `connection_url` host only, so two databases on one server shared a bookmark. That earlier key is not migrated, because its bookmark may belong to another database: a library pipeline relying on the derived key starts once from its initial position after upgrading (set `state_key` to pin it). The query fingerprint changed in #839 (a fixed FNV-1a hash replaced Rust's `DefaultHasher`, which is not stable across releases), so a library pipeline relying on the derived key starts once from its initial position after upgrading; set `state_key` to pin it. Runs through the `faucet` CLI are unaffected — the CLI keys state by pipeline and row. |

### Replication

`replication` is a tagged enum (`{ type: full | incremental, … }`):

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `replication.type` | `full` \| `incremental` | `full` | `full` re-fetches the whole result set every run; `incremental` reads from the stored bookmark, in cursor order. |
| `replication.column` | string | — *(required for `incremental`)* | The column whose value is the replication cursor (e.g. `updated_at`). Must be non-empty. |
| `replication.initial_value` | any JSON | — *(required for `incremental`)* | Inclusive lower bound for the first run, before any bookmark is stored. Not `null`. |

### TLS

`tls` matches the YAML shape `tls: { type: <mode>, ca_cert_path: <path> }`:

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `tls.type` | enum | `prefer` | Encryption mode — see the table below. |
| `tls.ca_cert_path` | path | *(unset)* | Optional CA certificate (PEM/DER) to trust for server validation, in addition to the system trust store. Ignored when `tls.type` is `disable`. |

| `tls.type` | Behavior |
|------------|----------|
| `prefer` | Encrypt; fails against a server that offers no TLS (same as `require`). The default. |
| `require` | Require encryption; fail if the server does not offer it. |
| `trust_server_certificate` | Encrypt and accept the server certificate **without validating its chain** (self-signed dev servers). **Insecure against MITM — never use in production.** |
| `disable` | No transport encryption. |

## Authentication

SQL Server authentication (username + password) only, supplied inline in the `connection_url` or `connection_string`. Windows / Integrated authentication and Azure AD / Managed Identity are out of scope in v1.

```yaml
# URL form — percent-encode special characters in the password
config:
  connection_url: "mssql://sa:Str0ng%40Pass@localhost:1433/sales"
```

```yaml
# ADO.NET connection-string form
config:
  connection_string: "Server=tcp:db.example.com,1433;Database=sales;User Id=sa;Password=${env:MSSQL_PASSWORD};"
```

Keep secrets out of the YAML by referencing the environment or a secrets manager — e.g. `Password=${env:MSSQL_PASSWORD}` or `${vault:secret/mssql#password}`.

## Examples

### Full table export to JSONL

```yaml
version: 1
pipeline:
  source:
    type: mssql
    config:
      connection_url: "mssql://sa:Str0ng%40Pass@localhost:1433/sales"
      query: "SELECT id, email, created_at FROM dbo.users"
      batch_size: 5000
  sink:
    type: file
    config:
      path: ./users.jsonl
```

### Incremental replication with a bookmark

```yaml
version: 1
name: mssql_to_jsonl
pipeline:
  source:
    type: mssql
    config:
      connection_url: "mssql://sa:Str0ng%40Pass@localhost:1433/sales"
      query: "SELECT id, email, updated_at FROM dbo.users"
      batch_size: 1000
      tls:
        type: trust_server_certificate   # self-signed dev cert; use prefer/require in prod
      replication:
        type: incremental
        column: updated_at
        initial_value: "1970-01-01T00:00:00Z"
  sink:
    type: file
    config:
      path: ./out/users.jsonl
      if_exists: append
  state:
    type: file
    config:
      path: ./.faucet-state
```

**Single-precision cursors.** When the bookmark is a non-integer number, the
source first describes the query. If the cursor column is `real` (`float(1)` to `float(24)`), read with `sp_describe_first_result_set`, or with a `SELECT TOP 0` probe when SQL Server cannot describe the query, the bookmark
is replaced by its exact single-precision value (bound as a native `float(53)` parameter), in the outer filter
and in every `@bookmark`: the stored `0.7` sits above the column's
`0.699999988…` when compared as a double, which would skip the rows at the
bookmark. The value comes from
[`faucet_core::fidelity::f32_cursor_bound`](https://docs.rs/faucet-core/latest/faucet_core/fidelity/fn.f32_cursor_bound.html):
it is never above the bookmark, so a wrong describe costs a re-read row, never
a lost one. The `SELECT TOP 0` probe cannot tell a nullable `real` from a
nullable `float(53)`: SQL Server reports both as one variable-width float
type, without its width. The probe therefore treats every nullable float
cursor as `real`. For a `float(53)` column this re-reads the rows whose value
lies between the single-precision bound and the bookmark (a gap of about one
part in 10⁷ of the value), on every run until the bookmark moves; nothing is
skipped. A query `sp_describe_first_result_set` can describe is typed exactly. A failed describe, or a `column` that names no column or two of
them, fails the read. Integer, decimal, text and timestamp cursors are not
described and are compared exactly as before.

### Parameterized query with bind values

```yaml
version: 1
pipeline:
  source:
    type: mssql
    config:
      connection_url: "mssql://sa:Str0ng%40Pass@localhost:1433/sales"
      query: "SELECT id, total FROM dbo.orders WHERE region = @P1 AND total > @P2"
      params:
        - "EMEA"
        - 100
  sink:
    type: stdout
    config:
      format: jsonl
```

### Hardened production connection

```yaml
version: 1
pipeline:
  source:
    type: mssql
    config:
      connection_url: "mssql://etl_user:${env:MSSQL_PASSWORD}@sql.internal:1433/warehouse"
      query: "SELECT * FROM dbo.fact_sales"
      max_connections: 20
      statement_timeout_secs: 120
      tls:
        type: require
        ca_cert_path: /etc/ssl/certs/corp-ca.pem
  sink:
    type: file
    config:
      path: ./fact_sales.parquet
```

## Streaming & batching

The source overrides `Source::stream_pages`: it checks out a pooled connection, runs the query, and walks `tiberius`'s row stream. Rows are decoded and buffered until the buffer reaches `batch_size`, at which point a `StreamPage` is yielded; with incremental replication every page carries the bookmark after its last row (the final page carries one even when empty), so the pipeline persists state only after the page has been written by the sink. With `batch_size: 0` the whole result set is buffered and emitted as one page.

The `batch_size` argument the pipeline passes to `stream_pages` is informational — the config field is authoritative, so a pipeline-supplied hint never overrides an explicit value.

## Resume & state

When `replication.type: incremental`, the source is resumable:

- `state_key()` returns the configured `state_key`, or a key derived from the server's host, port and database plus a query fingerprint (e.g. `mssql:db.example.com_1433_sales:<hex>`).
- Before fetching, the pipeline loads the stored bookmark and hands it to `apply_start_bookmark()`, which overrides the configured `initial_value` for that run.
- **How it reads.** The source wraps the query as `SELECT * FROM (<query>) AS q WHERE q.[<column>] >= @Pn ORDER BY q.[<column>]`, so SQL Server filters and orders by the cursor (index it). T-SQL forbids a top-level `ORDER BY` (without `TOP`/`OFFSET`), a leading CTE and unnamed columns in a derived table, so `validate` refuses the first two (the source orders by the cursor itself; move a CTE into a view or a `FROM` subquery). To apply the cursor further inside the query (a subquery, a join), write `@bookmark` there with `>=` (`WHERE o.updated_at >= @bookmark`); a `> @bookmark` is refused at load time because it would skip rows that share the bookmark value. `@bookmark` is a reserved token; don't use it as an identifier.
- **Rows that share a cursor value are never skipped.** The bookmark stores the last cursor value **and** a 128-bit fingerprint of every row already emitted at it — `{"value": "...", "boundary": ["<fingerprint>", ...]}`. The next read re-reads that value with `>=` and drops only the rows it already emitted, so a row that commits later with the same `updated_at` (or the same `DATETIME` tick) is delivered, and a boundary row updated in place without its cursor changing is emitted again. Above 10,000 rows at one value the set is dropped and the value is re-read in full: duplicates, never loss.
- **A crash replays at most one page.** Every page carries the bookmark after its last row, persisted only after the sink confirms the page.
- **Older bookmarks.** A bare value stored by an earlier release reads as that value with an empty boundary: the first run after upgrading re-delivers the rows at that value once.
- **Limits.** Rows whose cursor is `NULL` are never read. A row that commits with a cursor value *below* the stored bookmark is not seen; use a cursor set at commit, or the CDC source, when that matters.

To use resume from the CLI, add a `state:` block (`file`, `memory`, `redis`, or `postgres`) to the pipeline as shown in the incremental example above.

## Dataset discovery

The source supports live introspection via `Source::discover()`: it enumerates every base table visible to the connection (from `INFORMATION_SCHEMA.COLUMNS` / `INFORMATION_SCHEMA.TABLES`) and returns one dataset descriptor per table with:

- `name` — `schema.table` (e.g. `dbo.orders`), `kind: table`
- `schema` — the column shape as a JSON-Schema object (types mapped per the table below; nullable columns become `["T", "null"]`)
- `estimated_rows` — a cheap row estimate from `sys.partitions` (heap/clustered-index partitions only). If the `sys.*` views aren't readable for your principal, discovery still succeeds — the estimate is simply omitted.
- `config_patch` — `{ "query": "SELECT * FROM [schema].[table]" }`, bracket-quoted (interior `]` doubled), ready to deep-merge over the connection config as a matrix row

Discovery reads catalog metadata only — it never scans table data.

## Type mapping

| MSSQL | JSON |
|-------|------|
| TINYINT / SMALLINT / INT / BIGINT | number |
| REAL / FLOAT | number (`REAL` through its shortest decimal form, so `0.1` stays `0.1`) |
| BIT | bool |
| DECIMAL / NUMERIC / MONEY | string (precision-preserving; MONEY/SMALLMONEY as exact 4-decimal text across their whole range — the source reads them as `DECIMAL(19,4)`, see below) |
| CHAR / VARCHAR / NCHAR / NVARCHAR / TEXT / NTEXT / XML | string |
| DATE | `YYYY-MM-DD` |
| TIME | ISO time |
| DATETIME / SMALLDATETIME | ISO 8601, milliseconds (`2024-03-01T12:30:45.007`, as SQL Server displays it), so the value round-trips as a `@bookmark` |
| DATETIME2 | ISO 8601 (no offset), full fractional precision |
| DATETIMEOFFSET | RFC 3339 (offset preserved) |
| UNIQUEIDENTIFIER | hyphenated string |
| BINARY / VARBINARY / IMAGE | base64 string |
| SQL NULL | `null` |

Each record is keyed by column name, so a query returning two columns with the same name — a join's `id`, or two unaliased expressions (SQL Server names both `""`) — fails with a `FaucetError::Source` asking you to alias them, instead of one silently replacing the other.

**Exact MONEY.** The driver decodes `MONEY` / `SMALLMONEY` as a float, which
is exact only below about ±900 billion. So before streaming, the source asks
SQL Server for the query's result shape (`sp_describe_first_result_set`, one
extra round trip) and, when a column is `MONEY` or `SMALLMONEY`, reads the
query as `SELECT …, CAST(col AS DECIMAL(19,4)) AS col FROM (<query>) AS _faucet_money`.
A query that cannot be used as a derived table — a trailing `ORDER BY`
without `TOP`/`OFFSET`, a CTE, a temp table, unnamed or duplicate columns —
keeps the float path and logs one warning; cast the column yourself
(`CAST(amount AS DECIMAL(19,4)) AS amount`) to read such a query exactly.

## Config loading & schema

Load from YAML/JSON or environment. Inspect the full JSON Schema with:

```bash
faucet schema source mssql
```

## Library usage

```rust
use faucet_core::Source;
use faucet_source_mssql::{MssqlSource, MssqlSourceConfig};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let cfg = MssqlSourceConfig::new(
    "mssql://sa:Str0ng%40Pass@localhost:1433/sales",
    "SELECT id, email, updated_at FROM dbo.users",
);

let source = MssqlSource::new(cfg).await?;
let rows = source.fetch_all().await?;
println!("rows: {rows:?}");
# Ok(())
# }
```

For incremental replication, set `cfg.replication` to `MssqlReplication::Incremental { column, initial_value }` and drive the source through a `Pipeline` with a `StateStore` so the bookmark persists across runs. The shared connection/TLS types (`MssqlConnectionConfig`, `MssqlTls`, `MssqlTlsMode`) are re-exported from this crate, so you don't need to depend on `faucet-common-mssql` directly.

## How it works

1. `new()` validates the config, then builds the `bb8` connection pool **once** via `faucet-common-mssql::build_pool` (TLS mode applied).
2. Each query checks out a pooled connection, binds `params` (and, for incremental runs, the bookmark) as typed `@Pn` parameters, and runs under `statement_timeout_secs`.
3. `tiberius`'s `QueryStream` is walked row-by-row; each row is decoded by its column type into JSON and buffered into `batch_size` pages.
4. For incremental runs, rows already emitted at the bookmark value are dropped and every page carries the position after its last row, so the pipeline persists it only after the sink confirms.
5. `connector_name()` reports `"mssql"` for metrics labels; `check()` probes a pooled connection for `faucet doctor`.

## Lineage dataset URI

`<connection>?query=<sql>` with credentials stripped — e.g. `mssql://db.example.com:1433/sales?query=SELECT id FROM orders`. Emitted automatically when lineage is enabled in the CLI.

## Feature flags

The only optional Cargo feature is `arrow` (`faucet-core/arrow`), which compiles the opt-in [columnar read](#columnar-reads); the CLI and umbrella `arrow` feature forwards it. Enable the connector in the CLI/umbrella via the `source-mssql` feature (included in the `source` and `full` aggregates, but not in the CLI default build).

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| `Config: MSSQL config requires either connection_url or connection_string` | Neither was set. Provide exactly one. |
| `Config: MSSQL config sets both connection_url and connection_string` | Both were set. Remove one — they are mutually exclusive. |
| `Config: invalid MSSQL connection_url` / scheme error | The URL is malformed or uses the wrong scheme. Use `mssql://` (or `sqlserver://`) and percent-encode special characters in the password (`@` → `%40`, `:` → `%3A`, `/` → `%2F`). |
| `Source: MSSQL pool checkout failed` / connect timeout | Server unreachable, wrong host/port, bad credentials, or a TLS mismatch. Verify the server is listening on `1433`, the login works, and the `tls` mode matches what the server offers. |
| TLS handshake fails against a self-signed dev server | Set `tls.type: trust_server_certificate` for local dev (never in production), or point `tls.ca_cert_path` at the server's CA. |
| `Source: MSSQL query timed out` | The query ran longer than `statement_timeout_secs`. Raise the timeout (or set `0` to disable), and add the right indexes / `WHERE` clause. |
| Incremental run re-emits old rows | No bookmark is being persisted — add a `state:` block, and make sure `replication.column` is the same monotonic column you filter on. |
| Incremental run is slow on a large table | Index `replication.column`: the source filters and orders by it server-side. |
| `Config: MSSQL: compare @bookmark with >=, not >` | The query compares `@bookmark` strictly. Use `>=`; rows already emitted at the bookmark are dropped by the source. |
| `Config: MSSQL incremental replication requires a non-empty column` | `replication.type` is `incremental` but `column` is empty. Set it to the cursor column. |
| A `DECIMAL`/`MONEY` column arrives as a string | Intentional — decimals are decoded as strings to preserve full precision. Cast in a downstream transform if you need a JSON number. |
| Windows / Azure AD login required | Not supported in v1 — only SQL Server username/password authentication. |

## See also

- [SQL Server connector docs](https://faucet-hq.github.io/faucet-stream/reference/connectors/)
- [State & incremental replication cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/)
- [Configuration grammar reference](https://faucet-hq.github.io/faucet-stream/reference/config/)
- [`faucet-common-mssql`](https://crates.io/crates/faucet-common-mssql) — shared connection/TLS/pool types.
- [`faucet-sink-mssql`](https://crates.io/crates/faucet-sink-mssql) — the matching SQL Server sink.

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
    type: mssql
    config:
      connection_url: ${env:MSSQL_URL}
      query: "SELECT * FROM events"
      shard: { key: id }   # integer column to range-partition on
```

The coordinator computes `MIN(key)` / `MAX(key)` once and splits that range
into half-open slices (`[key]` in the generated predicate, injection-safe).
The boundary shards stay open-ended so rows inserted outside the captured
range during the run are still read, and exactly one shard additionally
matches `key IS NULL` so nullable keys are never silently dropped. Each shard
keeps its own state key (`{run}::{shard}`), so a reassigned shard resumes
where its previous owner left off.

Outside the cluster coordinator the `shard` config has **no effect** — a plain
`faucet run` streams the whole query.

> A sharded query must not end in a top-level `ORDER BY` — T-SQL forbids it
> inside the derived table the shard predicate wraps (ordering across
> concurrently-executing shards is meaningless anyway). With incremental
> replication, shard bounds are computed over the not-yet-synced slice (the
> `@bookmark` binding is honoured during enumeration).

## Capabilities

Declares `scalar_columnar` (when `columnar: true` on a full, batched read), `discover` and `range_read` (`faucet verify` reads one integer-key range), and `shardable` when a `shard:` block is set. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every statement runs through the pipeline's `CallContext` (#880): the run's deadline and cancel token end an in-flight query, or a stalled row read, promptly, and `statement_timeout_secs` still bounds each statement and each wait for a row. A statement cut short leaves its connection mid-response, so the connection is replaced before it returns to the pool. Each query counts as one `query` round trip in `faucet_source_roundtrips_total` (`describe` for the result-shape probe). Reads are not retried.

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.

## Declared column types

The source declares the query's columns and their types (`Source::declared_columns`, #955) from the describe its read makes, so a sink that creates its table types it from the source rather than from the first page's JSON values. See [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types).

## One result set

The query must produce one result set. A second set that yields rows (or a
different column list) is refused on both the buffered and the paged path: merge
sets with `UNION ALL`. A trailing empty set (a procedure's status set) is
tolerated. A `@bookmark` token inside a string literal, comment or a longer
variable (`@bookmark_old`) is not bound.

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
and with the same non-finite count. Columns are typed from the one
`sp_describe_first_result_set` the source already runs for the exact `MONEY`
read (it is not repeated); a statement SQL Server cannot describe, or with a
column that has no exact scalar shape, is read on rows as a whole. A cell that
comes out in another shape than its column's type demotes the rest of the
statement to rows (the page in progress is completed as a rows page to the
same `batch_size` boundary). Nothing is coerced. Both cases are counted in
`faucet_source_scalar_fallback_total{reason}` and logged once. The decoder is
the row read's own, so every rendering goes through `faucet_core::fidelity`.

| SQL Server type | Arrow column |
|---|---|
| `TINYINT`, `SMALLINT`, `INT`, `BIGINT` | Int64 |
| `BIT` | Boolean |
| `FLOAT`, `REAL` | Float64 (through the same `fidelity` renderings as the row read; `NaN` / `Inf` become a counted null) |
| `DECIMAL`, `NUMERIC`, `MONEY`, `SMALLMONEY`, `CHAR`, `VARCHAR`, `NCHAR`, `NVARCHAR`, `TEXT`, `NTEXT`, `XML`, `UNIQUEIDENTIFIER`, `BINARY`, `VARBINARY`, `IMAGE`, `ROWVERSION`, `DATE`, `TIME`, `DATETIME`, `DATETIME2`, `SMALLDATETIME`, `DATETIMEOFFSET` | Utf8 (exactly the text the row read renders: exact decimals at their scale, binary as base64, instants as ISO text) |
| `SQL_VARIANT`, `HIERARCHYID`, `GEOGRAPHY`, `GEOMETRY`, `JSON`, `VECTOR`, and any other type | the whole statement is read on rows |

The Arrow column order follows `serde_json::Map`, i.e. the query's column order
only when `serde_json` has `preserve_order` (the `faucet` binary), otherwise
sorted by name, exactly like the file the row path writes. Byte metering
differs by path (Arrow memory size on a batch, a JSON estimate on rows), so
usage estimates move with the switch. Measured (median of 3, 2,000,000 rows to Parquet, SQL Server 2022 container under amd64 emulation): 1.81x faster end to end than the row read, byte-identical output. See [benchmarks/sql-columnar](../../../benchmarks/sql-columnar/README.md). The shared machinery is `faucet_core::columnar::scalar`,
proven by `faucet-conformance`'s `assert_scalar_matches_rows`. See
[the runnable example](../../../cli/examples/mssql_to_parquet.yaml).

## Temporal values

`TIME`, `DATETIME2` and `DATETIMEOFFSET` render exactly the column's scale in fraction digits (`0` to `7`), a `DATETIMEOFFSET` writes `Z` for UTC and `±HH:MM` otherwise, and `DATETIME` / `SMALLDATETIME` stay whole milliseconds (see `reference/value-fidelity`). A `datetime2(7)` cursor now binds back without a conversion error. A bookmark stored with the earlier nine-digit spelling still resumes: it is trimmed to seven digits and the boundary rows are read once more (duplicates, never loss). A query may end in `;` or a comment under `replication: incremental` and `shard:`.
