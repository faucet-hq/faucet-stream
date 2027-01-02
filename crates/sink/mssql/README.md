# faucet-sink-mssql

[![Crates.io](https://img.shields.io/crates/v/faucet-sink-mssql.svg)](https://crates.io/crates/faucet-sink-mssql)
[![Docs.rs](https://docs.rs/faucet-sink-mssql/badge.svg)](https://docs.rs/faucet-sink-mssql)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-sink-mssql.svg)](https://github.com/faucet-hq/faucet-stream#license)

Microsoft **SQL Server** sink for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Writes records via parameterized multi-row `INSERT`s — either auto-mapped to same-named table columns or serialized into a single JSON column — built on [`tiberius`](https://crates.io/crates/tiberius) 0.13 + [`bb8`](https://crates.io/crates/bb8) with a pooled, statement-timeout-aware connection.

Reach for it when you want to land records from any faucet-stream source into SQL Server or Azure SQL with one declarative config: multi-row INSERTs auto-split to stay under SQL Server's 2100-parameter ceiling, batches commit atomically inside a transaction, per-row failures are isolated for dead-letter routing, and `upsert`/`delete` write modes plus effectively-once delivery are available for keyed mirrors.

## Feature highlights

- **Two write shapes** — `auto_columns` maps top-level JSON keys to same-named table columns (the column set is the union across the batch); `json_column` serializes each record into a single `NVARCHAR(MAX)` / native `JSON` column. Schema-agnostic vs. typed-column landing.
- **2100-parameter auto-split** — a multi-row `INSERT` binds `rows × columns` parameters. SQL Server caps a request at 2100 parameters (and `tiberius` spends 2 on its `sp_executesql` wrapper, leaving 2098) and at 1000 row expressions in a `VALUES` clause. The sink splits each batch into `min(2098 / columns, 1000)`-row statements automatically, all inside one transaction.
- **Write modes (upsert / delete)** — beyond the default append, merge-by-key (`upsert`) or delete-by-key (`delete`) via a single T-SQL `MERGE`, including composite keys and a `delete_marker` for CDC-style streams. Requires `auto_columns`.
- **Effectively-once delivery** — atomic record + commit-token write into a `_faucet_commit_token` watermark table, so a CDC mirror never double-applies a page on resume.
- **Row-isolation DLQ** — on a batch failure the sink rolls back and replays the batch one row at a time so good rows still land and only the offender is dead-lettered. Transient errors (deadlock, lock-timeout, dropped connection) retry with backoff.
- **Connection pooling** — a `bb8` pool (default 5 connections) created once and reused; each statement runs under a configurable server-side timeout.
- **Flexible connection** — a `mssql://` URL parsed by faucet, or an ADO.NET-style connection string handed straight to `tiberius`, with TLS/encryption governed by a `tls` block in either case.

## Installation

```bash
# As a library:
cargo add faucet-sink-mssql

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features sink-mssql
```

`sink-mssql` is opt-in — it is not in the CLI/umbrella default build.

## Quick start

```yaml
# pipeline.yaml — faucet run pipeline.yaml
version: 1
pipeline:
  source:
    type: file
    config:
      path: ./events.csv
  sink:
    type: mssql
    config:
      connection_url: "mssql://sa:Str0ng%40Pass@localhost:1433/sales"
      table: "dbo.events"
      column_mapping:
        type: auto_columns
```

```bash
faucet run pipeline.yaml
```

> The password in `connection_url` is percent-encoded (`@` → `%40`). Prefer secrets-manager / env indirection over inline credentials — see [Security](#security).

## Configuration reference

### Core

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `connection_url` | string | — | `mssql://user:pass@host:1433/database` URL (parsed by faucet; credentials percent-decoded). Mutually exclusive with `connection_string`; exactly one is required. |
| `connection_string` | string | — | ADO.NET-style string handed straight to `tiberius`, e.g. `Server=tcp:host,1433;Database=db;User Id=sa;Password=...;`. Mutually exclusive with `connection_url`. |
| `table` | string | — *(required)* | Target table, optionally schema-qualified (e.g. `dbo.events`). |
| `column_mapping` | `MssqlColumnMapping` | `{ type: json_column, column: "data" }` | How records map onto columns — see [Column mapping](#column-mapping). |

### Batching & reliability

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `batch_size` | int | `500` | Rows per multi-row `INSERT`. Auto-split further so `rows × columns` stays within the 2100-parameter limit. **`0` = send the whole page** in one logical write (still param-split internally). |
| `max_connections` | int | `5` | Maximum pooled connections (`bb8`). |
| `transaction_per_batch` | bool | `true` | Wrap each batch's `INSERT`s in `BEGIN TRAN` / `COMMIT TRAN`. Upsert/delete are always transaction-wrapped regardless. |
| `isolate_row_failures` | bool | `true` | On a batch failure, roll back and replay row-by-row so good rows land and only the bad row is DLQ-routed. `false` fails the whole batch on the first bad row (fewer round-trips). |
| `statement_timeout_secs` | int (seconds) | `300` | Per-statement timeout. `0` disables. A statement that times out may still be running in an open transaction, so its connection is replaced with a fresh one (closing the old one makes the server roll it back) instead of returning to the pool; if no new connection can be made, every later write fails rather than committing into that transaction. |
| `create_table` | bool | `false` | **`json_column` mode only** — create the table if absent as `(id BIGINT IDENTITY PRIMARY KEY, <column> NVARCHAR(MAX))`. Rejected with `auto_columns` (schema inference for MSSQL types is unsafe). |

### Write mode

These fields come from the shared `WriteSpec` (flattened into the sink config), so they sit at the config top level:

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `write_mode` | `append` \| `upsert` \| `delete` | `append` | Append (plain INSERT), merge-by-key, or delete-by-key. `upsert`/`delete` require `column_mapping: auto_columns`. |
| `key` | array of string | `[]` | Key column(s) for upsert/delete. Required & non-empty for those modes; composite keys supported. Ignored for append. |
| `delete_marker` | object | *(unset)* | **Upsert only.** `{ field: <name>, values: [<str>, …] }` — rows whose `field` matches a value become deletes; the marker field is stripped from upserted rows. |

### TLS

The `tls` block governs encryption for both connection forms:

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `tls.type` | `prefer` \| `require` \| `trust_server_certificate` \| `disable` | `prefer` | Encryption mode — see [TLS modes](#tls-modes). |
| `tls.ca_cert_path` | path | *(unset)* | CA certificate (PEM/DER) to trust for server validation, in addition to the system trust store. Ignored when `tls.type` is `disable`. |

## Column mapping

`column_mapping` is the project-wide `{ type, … }` tagged shape:

| `type` | Fields | Behavior |
|--------|--------|----------|
| `auto_columns` | `on_unknown_field: warn \| drop \| error` | Top-level JSON keys map to same-named table columns. The column set is the **union** of keys across the batch (a field present only in a later record is still written; rows missing a column → SQL `NULL`). `IDENTITY` columns are skipped automatically. Fields match columns exactly, else ignoring case (SQL Server's default collation compares identifiers that way). Keys with no matching column are handled by `on_unknown_field` (default `warn`, which drops them and logs one warning per sink, the first time such keys appear); a record matching **no** column is an error under every setting — `write_batch` fails, and `write_batch_partial` reports that row as failed so it reaches the DLQ. |
| `json_column` | `column: <name>` | Each record is serialized to a JSON string inserted into a single `NVARCHAR(MAX)` (or native Azure SQL `JSON`) column. Schema-agnostic. Pair with `create_table: true` to create the table if absent. |

```yaml
# Typed columns
column_mapping:
  type: auto_columns
  on_unknown_field: warn      # warn | drop | error
```

```yaml
# Single JSON column
column_mapping:
  type: json_column
  column: payload
```

**Typed binding.** In `auto_columns` mode each bound value is cast to its column's declared type (read from `sys.columns`), so a NULL or a missing key binds into `DATETIME2`, `DATE`, `UNIQUEIDENTIFIER`, `XML` or `VARBINARY` columns, and one chunk may mix NULLs, numbers and strings in a text column. Text columns are cast to `NVARCHAR(MAX)` rather than their declared length, so an over-long value still fails the insert instead of being truncated.

> `IDENTITY` columns are server-generated — do **not** put identity values in your records unless you've run `SET IDENTITY_INSERT <table> ON` yourself. `auto_columns` + `create_table` is rejected at construction: create the table yourself first so its types are correct.

## TLS modes

| `tls.type` | Encryption | Use when |
|-----------|------------|----------|
| `prefer` | Encrypt; fails against a server that offers no TLS (same as `require`). | General use — the recommended default. |
| `require` | Require encryption; fail if the server doesn't offer it. | Production where encryption is mandatory. |
| `trust_server_certificate` | Encrypt but accept the server certificate without validating its chain. | **Dev/test only** — insecure against MITM. |
| `disable` | No transport encryption. | Trusted local networks only. |

## Examples

### Append into typed columns

```yaml
sink:
  type: mssql
  config:
    connection_url: "mssql://sa:Str0ng%40Pass@localhost:1433/sales"
    table: "dbo.events"
    column_mapping:
      type: auto_columns
      on_unknown_field: drop
    batch_size: 1000
    max_connections: 8
```

### JSON-column landing with auto-created table

```yaml
sink:
  type: mssql
  config:
    connection_string: "Server=tcp:db.example.com,1433;Database=lake;User Id=ingest;Password=${env:MSSQL_PASSWORD};"
    table: "dbo.raw_payloads"
    column_mapping:
      type: json_column
      column: payload
    create_table: true
    tls:
      type: require
```

### Upsert by key (keyed mirror)

```yaml
sink:
  type: mssql
  config:
    connection_url: "mssql://sa:Str0ng%40Pass@localhost:1433/sales"
    table: "dbo.users"
    column_mapping:
      type: auto_columns
    write_mode: upsert            # append (default) | upsert | delete
    key: [id]                     # composite keys: [tenant_id, id]
    delete_marker:                # upsert only: route flagged rows to deletes
      field: __op
      values: [d, delete]
```

### Azure SQL with self-signed dev certificate

```yaml
sink:
  type: mssql
  config:
    connection_url: "mssql://sa:Str0ng%40Pass@localhost:1433/sales"
    table: "dbo.events"
    column_mapping: { type: json_column, column: data }
    tls:
      type: trust_server_certificate   # dev only — never in production
```

## Streaming & batching

The pipeline streams pages from the source and calls `Sink::write_batch` once per page. `batch_size` re-chunks each page into multi-row `INSERT` statements; every statement is then auto-split so `rows × columns ≤ 2098` and `rows ≤ 1000`, keeping a single request within SQL Server's caps. With `transaction_per_batch: true` (the default) all statements for a page commit atomically inside one `BEGIN TRAN` / `COMMIT TRAN`.

`batch_size: 0` is the "no batching" sentinel: the whole upstream page is handed to the sink as one logical write (still param-split internally into compliant statements). Bulk-copy (`BCP`) is out of scope.

## Staged bulk load (`staging`)

With the `staging` feature and a `staging:` block, each page is uploaded to Azure
Blob / ADLS and SQL Server / Synapse pulls it with `COPY INTO … FROM '<url>'`
instead of parameterized `INSERT`s — far faster for large batches.

```yaml
sink:
  type: mssql
  config:
    connection_url: "..."
    table: dbo.events
    staging:
      location: "az://my-container/mssql-stage/"  # Azure only (COPY INTO reads Azure Blob/ADLS)
      format: csv                                  # COPY INTO file type; csv only
      cleanup: always
      storage_account: mystorageacct              # builds the COPY INTO https URL
      # endpoint: azurite:10000/devacct           # Azurite / sovereign-cloud override
      sas_token: "${env:MSSQL_STAGE_SAS}"          # SAS the server uses to READ the stage
```

A staged page is one `COPY INTO`, so it lands or fails whole: under a `dlq:`
the failed page follows `on_batch_error` rather than being split per row, and
`delivery: exactly_once` is refused (the load cannot commit with the watermark
row; use `write_mode: upsert` without `staging:` for an exactly-once mirror).

The staged object is deleted per `cleanup` once the load finishes. The delete
runs on its own 30-second budget rather than the run's deadline or cancellation,
so a cancelled or timed-out `COPY INTO` still removes its blob (counted as a
failed load for `cleanup: on_success`); if the load is abandoned mid-flight the
delete runs on a background task.

Build with the crate's `staging` feature (CLI: `--features sink-mssql-staging`,
in `full`). **Azure only** (`az://…`), **CSV only**, and **`write_mode: append`
only**: `COPY INTO` loads straight into the target table, so `overwrite`, `upsert`
and `delete` are refused at load time (`faucet validate` reports it), as is
`column_mapping: json_column` (the CSV carries record fields, not one JSON
column). `COPY INTO` maps CSV fields by position, so the statement names the
target columns in the staged CSV's header order (the union of the page's keys);
a page lacking an optional field simply leaves that column out, and a field with
no column fails the load. The load SQL/URL generation
is unit-tested; the server-side `COPY INTO` requires a live SQL Server/Synapse +
Azure storage and is not exercised in CI (same as the other staged-load sinks).

## Write modes (upsert / delete)

In addition to the default append, the sink can **upsert** (insert-or-update by key) or **delete** by key. Both require `column_mapping: auto_columns` — the key columns must be real table columns, not buried inside a JSON column (using `json_column` with `upsert`/`delete` is rejected at construction). The key columns should have a `UNIQUE` / `PRIMARY KEY` constraint.

- **`upsert`** — each record is merged via a single T-SQL [`MERGE`](https://learn.microsoft.com/sql/t-sql/statements/merge-transact-sql): matching rows (by `key`) have their non-key columns updated; non-matching rows are inserted. When every column is a key column there's nothing to update, so the `WHEN MATCHED` clause is omitted. A record updates only the columns it carries: rows are grouped by their set of keys, one `MERGE` per group, so a column a record omits keeps its stored value (an explicit `null` still clears it). Within a batch, records sharing a key are deduplicated **last-write-wins** before the `MERGE` runs (MERGE rejects a source targeting the same key twice). The `MERGE` carries `WITH (HOLDLOCK)`, so two writers upserting the same new key at once (parallel backfill units, matrix rows sharing a table) serialize on it instead of one failing with a primary-key violation.
- **`delete`** — every record's `key` is collected and deleted via `MERGE … WHEN MATCHED THEN DELETE` (T-SQL has no row-constructor `IN ((a,b), …)`), so single- and multi-column keys share one code path.
- **`delete_marker`** (upsert mode only) — rows whose `field` equals one of `values` are routed to a delete instead of an upsert; the marker field is stripped from the upserted record. This lets a CDC stream carrying an operation flag drive inserts, updates, and deletes from one pipeline.

A row missing or null in a key column fails with a clear `mssql upsert: …` error. With a `dlq:` block configured, the good rows still apply (upserts + deletes) and only the missing/null-key rows are routed to the DLQ per-row; without a DLQ the whole batch fails. Upserts and deletes for a batch always run inside a single `BEGIN TRAN` / `COMMIT TRAN`, applied in page order (a run of upserts, then the following run of deletes, and so on), so a delete followed by an upsert of a key equal under the column collation (`'Bob'` / `'bob'` with a `_CI_` collation) leaves the row in place. Two upserts (or deletes) whose keys are equal only under such a collation go to separate `MERGE`s in page order, so one `MERGE` never matches a row twice (error 8672) and the later record wins.

See the [upsert cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/) for the full write-mode model.

## Dead-letter queue (partial failures)

With `isolate_row_failures: true` (default), a batch that fails is rolled back and retried one row at a time: the good rows land and only the offending row is returned as an error for dead-letter routing under the pipeline's `dlq:` block. Only errors about the row's data blame a row (conversion/overflow, truncation, `NULL` into `NOT NULL`, constraint/duplicate-key violations, invalid JSON); every other server error — log or filegroup full, missing object, permissions, memory — fails the batch instead of quarantining the whole stream while the bookmark advances. Transient errors (deadlock, lock-timeout, connection drops) are retried with backoff and otherwise propagated so the pipeline's `on_batch_error` policy decides. Set `isolate_row_failures: false` to fail the whole batch on the first bad row (fewer round-trips, no row isolation).

## Effectively-once delivery

`MssqlSink` implements `Sink::supports_idempotent_writes` (returns `true` unless `staging:` is set) and the two companion hooks:

- `write_batch_idempotent(records, scope, token)` — writes `records` and UPSERTs the `token` into a `_faucet_commit_token(scope NVARCHAR, token NVARCHAR)` watermark table inside the **same transaction** (respecting `transaction_per_batch`), so both commit together or neither does. A scope too long for the key column is stored as a shortened digest form; a watermark written under the form releases before faucet-core 1.13 used is still read, and the next commit moves it to the current form.
- `last_committed_token(scope)` — reads the current watermark so the pipeline can skip already-committed pages on resume.

To use effectively-once delivery, set `delivery: exactly_once` in the pipeline config and pair this sink with one of the CDC sources (`postgres-cdc`, `mysql-cdc`, `mongodb-cdc`) plus a `state:` block. A DLQ is not permitted in effectively-once mode. All four requirements are validated at config-load time (`faucet validate`) before any run starts. Effectively-once composes with `write_mode: upsert`.

```yaml
pipeline:
  source:
    type: mongodb-cdc
    config:
      connection_uri: "mongodb://localhost:27017/?replicaSet=rs0"
      scope:
        type: collection
        database: appdb
        collection: orders
  sink:
    type: mssql
    config:
      connection_url: "mssql://sa:Str0ng%40Pass@localhost:1433/warehouse"
      table: "dbo.change_events"
      column_mapping:
        type: auto_columns
  state:
    type: file
    config:
      path: ./state
delivery: exactly_once
```

See the [effectively-once delivery cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/#effectively-once-delivery) for the full rationale and supported source/sink set.

## Schema evolution

`MssqlSink` reports its live destination schema via `current_schema()` (read from `sys.columns`, including nullability), so the pipeline-level `schema:` policy can detect drift between an incoming page's top-level shape and the real table. All five `on_drift` modes (`warn` / `ignore` / `quarantine` / `fail` / `evolve`) work against this sink in `auto_columns` mode. An `NVARCHAR(MAX)` / `VARCHAR(MAX)` / `TEXT` / `NTEXT` column — where nested objects and arrays land as JSON text — also accepts object and array fields, so they are not reported as drift. In `json_column` mode the table's columns are not the record's fields, so the sink reports no schema and a `schema:` policy is inert. Fields match columns as the write path folds them (`column_matching()` is `FoldUnique`): a field with no exactly-named column lands in the one column equal to it ignoring case, so `email` for column `Email` is not drift; a field matching several columns that differ only by case matches none.

Under `on_drift: evolve`, `MssqlSink::evolve_schema()` applies additive DDL:

- **New columns** → `ALTER TABLE … ADD`, guarded with `IF NOT EXISTS (SELECT 1 FROM sys.columns …)` (idempotent).
- **Lossless widenings** (e.g. integer → number) → `ALTER COLUMN` to the wider type — gated on `allow_type_widening`. An integer column that starts receiving fractions becomes `DECIMAL(38,10)` (exact for every `BIGINT` and for values up to 28 integer and 10 fractional digits — precision is capped at 38, so the server rounds a later value with more fractional digits; declare the column with the scale the data needs to keep more; `FLOAT` would round stored values above 2^53), and the statement re-states the column's current `NULL` / `NOT NULL` so the session's `ANSI_NULL_DFLT` setting cannot flip it.
- **Nullability relaxations** → `ALTER COLUMN … NULL`. MSSQL's `ALTER COLUMN` requires the full type spec, so the column's exact declared type is re-stated from `sys.columns` — length, precision, scale and collation (`DECIMAL(38,10)`, `DATETIME2(3)`, `VARCHAR(20) COLLATE …`) — and only its nullability changes. A column whose type cannot be re-stated (CLR types) fails the evolution instead of being rewritten.

After an evolution the cached AutoColumns set is dropped so the next write re-discovers any newly-added column. Incompatible changes (narrowing / type swaps) are never auto-applied — they are routed by `on_incompatible` (`fail` or `quarantine`). See the [schema-drift cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/schema-drift/).

## Config loading & schema

Load from YAML/JSON or environment. Inspect the full JSON Schema with:

```bash
faucet schema sink mssql
```

## Library usage

```rust
use faucet_core::{Pipeline, Sink};
use faucet_sink_mssql::{MssqlColumnMapping, MssqlSink, MssqlSinkConfig, OnUnknownField};

# async fn run() -> Result<(), faucet_core::FaucetError> {
let mut cfg = MssqlSinkConfig::new(
    "mssql://sa:Str0ng%40Pass@localhost:1433/sales",
    "dbo.events",
);
cfg.column_mapping = MssqlColumnMapping::AutoColumns {
    on_unknown_field: OnUnknownField::Warn,
};
cfg.batch_size = 1000;

let sink = MssqlSink::new(cfg).await?;
// Drive it from any source via `Pipeline` / `run_stream`.
# let _ = sink;
# Ok(())
# }
```

The shared connection/TLS types (`MssqlConnectionConfig`, `MssqlTls`, `MssqlTlsMode`) are re-exported from this crate, so you configure the sink without depending on [`faucet-common-mssql`](https://crates.io/crates/faucet-common-mssql) directly.

## How it works

1. `new()` validates the config, builds a `bb8`+`tiberius` connection pool **once**, and reuses it for every write.
2. Each page is re-chunked to `batch_size` rows, then each chunk is split so `rows × columns ≤ 2098` and `rows ≤ 1000` — one or more multi-row `INSERT` (or `MERGE`) statements per chunk.
3. With `transaction_per_batch`, all statements for a page run inside one `BEGIN TRAN` / `COMMIT TRAN`; upsert/delete are always transaction-wrapped. The `BEGIN TRAN` goes out in the same batch as the transaction's first statement (one round trip fewer; the `COMMIT` stays its own request, so its outcome is never mixed with a statement's). A failed transaction is rolled back with `IF @@TRANCOUNT > 0 ROLLBACK TRAN`, since the `BEGIN` may not have run (a batch that failed to compile) or the server may have rolled back already (deadlock victim, `XACT_ABORT`); a statement cut short replaces the connection exactly as before. A keyed page with nothing to write opens no transaction.
4. Identifiers are bracket-quoted (`[name]`, doubling interior `]`) via `quote_ident_mssql`; values are bound as parameters (never string-interpolated), so SQL injection isn't possible.
5. On a batch failure with `isolate_row_failures`, the transaction rolls back and the batch is replayed one row at a time to surface the single offending row.

## Lineage dataset URI

`<connection_url_or_string>?table=<table>` (password redacted) — e.g. `Server=tcp:host,1433;Database=db;User Id=sa;Password=***;?table=orders`.

## Authentication

SQL Server authentication (username + password) only in v1, via the `connection_url` / `connection_string`. Windows / Integrated authentication and Azure AD / Managed Identity are out of scope. See [`faucet-common-mssql`](https://crates.io/crates/faucet-common-mssql) for the full connection/TLS reference.

## Security

`tls.type: trust_server_certificate` (and `TrustServerCertificate=true` in a connection string) disable certificate-chain validation — they accept **any** server certificate and are vulnerable to man-in-the-middle attacks. Use them only against trusted dev servers. In production use `prefer` / `require` with a proper certificate, or pin a CA via `tls.ca_cert_path`. Never hard-code credentials — supply `connection_url` / `connection_string` via secrets-manager interpolation (`${vault:…}`, `${aws-sm:…}`, …) or environment variables (`${env:…}`).

## Feature flags

This crate has no optional Cargo features of its own; enable it in the CLI / umbrella via the `sink-mssql` feature.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| `MSSQL config requires either connection_url or connection_string` | Neither connection form set. Provide exactly one. |
| `MSSQL config sets both connection_url and connection_string` | Both forms set. Keep exactly one. |
| `MSSQL connection_url scheme must be mssql://` | Wrong scheme. Use `mssql://` (or `sqlserver://`). |
| Login fails with a parsed password | Special characters in the password aren't percent-encoded in the URL. Encode them (`@` → `%40`, `:` → `%3A`, `/` → `%2F`), or use `connection_string`. |
| TLS handshake fails against a self-signed dev server | Set `tls.type: trust_server_certificate` (dev only) or pin the CA with `tls.ca_cert_path`. |
| `create_table` rejected | `create_table` only works with `json_column`. For `auto_columns`, create the table yourself first (type inference is unsafe). |
| Unknown-key rows error out | `on_unknown_field` is `error`. Switch to `warn` / `drop`, or add the column to the table. |
| `IDENTITY` insert error | You included an identity column's value in a record. Drop it (the server generates identities) or run `SET IDENTITY_INSERT <table> ON`. |
| `mssql upsert: …` missing/null key | An upsert/delete row has a null or absent `key` column. Configure a `dlq:` to isolate those rows, or fix the data. |
| `json_column` with `upsert`/`delete` rejected | Key columns must be real table columns. Use `column_mapping: auto_columns` for keyed modes. |
| Frequent deadlock / lock-timeout retries | Reduce `batch_size`, lower write concurrency, or ensure the upsert `key` matches an index so `MERGE` doesn't escalate locks. |
| Effectively-once config rejected at `faucet validate` | All four gates must hold: a CDC source, this sink, a `state:` block, and **no** `dlq:`. The error names the offending row. |

## See also

- [Sinks reference & capability matrix](https://faucet-hq.github.io/faucet-stream/reference/connectors/)
- [Upsert / write modes cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/)
- [State & effectively-once cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/)
- [Dead-letter queue cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/)
- [`faucet-common-mssql`](https://crates.io/crates/faucet-common-mssql) — shared connection/TLS config
- [`faucet-source-mssql`](https://crates.io/crates/faucet-source-mssql) — the matching SQL Server source
- [`faucet-sink-postgres`](https://crates.io/crates/faucet-sink-postgres) · [`faucet-sink-mysql`](https://crates.io/crates/faucet-sink-mysql) · [`faucet-sink-sqlite`](https://crates.io/crates/faucet-sink-sqlite) — sibling SQL sinks


## Auto-create (`create_table`)

`create_table` (**default `true`**, #580) creates the target table from the
first written page's inferred columns when it does not exist — a first-ever
sync cannot assume the destination is already there. Every inferred column is
created **nullable**: a column present in page 1 is not required forever, and a
`NOT NULL` inferred from one page fails page 2 the first time a record omits
the field (narrowing later is the `schema:` drift policy's job). In `json_column` mode the shape is fixed; in `auto_columns` mode the columns come from the first page.

Set `create_table: false` to require a pre-existing target; a missing one then
fails fast with the same error every table sink raises, naming both ways out.

Concurrent first writes are safe (#828): when two writers create the same table
(or the commit-token table) at once, the loser's "object already exists"
(error 2714) is treated as success.

## Declared column types

When the run's source declares its column types (a SQL query source, #955 — see [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types)), a table this sink creates types each declared column from the declaration instead of from the first page: `BIGINT`, `FLOAT`, `BIT`, `DECIMAL(p,s)` (up to 38 digits; wider or unbounded stays `NVARCHAR(MAX)`), `DATE`, `TIME(7)`, `DATETIMEOFFSET(7)` / `DATETIME2(7)`, `UNIQUEIDENTIFIER` — in `auto_columns` mode. A declared column whose first-page values do not fit its type keeps the inferred type; an existing table is never retyped. With a complete declaration a run that writes nothing creates the empty, typed table.

## Batch atomicity

What a failed write leaves behind (#737): **atomic** for `write_mode: upsert|delete`, otherwise **best-effort** — keyed writes run in one transaction; appends commit per chunk and isolate failing rows. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Declares write modes `append` / `upsert` / `delete` / `overwrite`, idempotent (exactly-once) writes (not with a `staging:` block), keyed upsert and schema evolution with a reported schema. Upsert, delete, keyed upsert, schema evolution and cleanup need `column_mapping: auto_columns`; the `json_column` mode declares `append` / `overwrite` and a schemaless destination, so `faucet validate` refuses `write_mode: upsert|delete` and `on_drift: evolve` for it; a staged load needs a `staging:` block and the `staging` feature; keyed dedup needs `write_mode: upsert|delete` with a `key`. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every statement runs through the pipeline's `CallContext` (#880) as one backend call (`insert`, `merge`, `begin`, `commit`, `rollback`, `query`, `statement`, `copy`): the run's deadline ends it promptly, `statement_timeout_secs` still bounds each data statement (DDL and the overwrite swap are bounded only by the deadline), and a statement cut short leaves its connection mid-response, so the connection is replaced and the server rolls its transaction back. Each counts as one round trip with that `op` in `faucet_sink_roundtrips_total`. A chunk the server itself rolled back (deadlock victim, lock timeout) is re-run after a backoff that also ends at the deadline; nothing else is retried.

## Shared SQL layer

This sink takes its SQL text (the keyed `MERGE` upsert and delete, `CAST`-typed `@Pn` placeholders, the 2100-parameter / 1000-row limits, create-table, add-column and cleanup statements, the commit-token SQL) and its field folding (a field folds to the one column equal ignoring case) from the `Mssql` dialect of
[`faucet-common-sql`](../../common/sql/README.md) (RFC 0013, #884), the same
place every SQL sink gets them. Statement execution stays here: each chunk runs over `tiberius` with typed failure classification (rolled back / infrastructure / row rejected), transient re-runs and per-row isolation for the DLQ, which the engine's executor model does not express.

## How it is built

The sink runs on the core sink driver (RFC 0014): `MssqlDriver` implements
`faucet_core::driver::SinkDriver` with the `StagingDriver` (`SELECT … INTO`
clone, transactional swap or first-run `sp_rename`, drop, staging probe),
`CommitTokenDriver` (page and token `MERGE` in one `BEGIN TRAN`),
`CleanupDriver` (column-mapping mode only) and `SchemaDriver` groups, and
`MssqlSink` wraps it in a `DriverSink`, which derives the capabilities from
those groups and serves the write paths with row accounting. It is not on the
SQL family driver (`faucet_common_sql::SqlDriver`): its writes classify each
chunk's failure, re-run server-rolled-back chunks, isolate rejected rows and
replace a connection a cut-short statement desynced, none of which the
generic statement executor expresses. Each statement still runs as one
backend call on the driver's own call slot, which the adapter keeps in step
with the run's context. The public type and config are unchanged.

## Caller configs under `faucet serve`

The `staging` upload authenticates with `staging.credentials` (default: the store's default chain, i.e. the server's own identity). A config submitted to `faucet serve` by a caller may use the server's identity only when the server runs with `--allow-host-credentials` (never for a tenant), so a caller names `access_key` (`s3://`), `service_account_json_file` / `service_account_json_inline` (`gs://`), or `account_key` / `sas_token` (`az://`). The same check runs when the upload store is built.

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.

## Overwrite (`write_mode: overwrite`)

Full-refresh: each run atomically **replaces** the whole table. Writes are
staged into a `SELECT … INTO` clone (`{table}__faucet_ovw`, built through a
`UNION` so it has no `IDENTITY` property and the identity column nullable) and
swapped in one transaction only after the run succeeds, so a mid-run failure
leaves the previous rows intact. The swap's column list comes from the target:
computed and `rowversion` columns are never copied; the identity column is
copied with `SET IDENTITY_INSERT … ON` where a record supplied it (so identity
values survive the overwrite) and generated by the target where it did not.
`IDENTITY_INSERT` needs `ALTER` permission on the table, so it is switched on
only when some record supplied an identity value — a run whose records leave
the identity to the server needs no `ALTER`. No `key` is needed; the target table must already
exist.

A target that **other** tables reference through an enabled foreign key
(`sys.foreign_keys` of the target's database, also for a three-part
`db.schema.table`) is refused (a `Config` error naming those tables) before
any row is staged, and checked again just before the swap: its `DELETE` would
cascade into them (`ON DELETE CASCADE`), null or reset their references (`ON
DELETE SET NULL` / `SET DEFAULT`) — refused whatever those tables hold — or,
for a `NO ACTION` key, fail after the whole load while some row of the
referencing table still points at the target (a `NO ACTION` key whose table
holds no such row is allowed). Use `write_mode: upsert`, or drop or disable
the foreign key. A self-reference is allowed (every row is replaced at once).


**Leftover staging.** `overwrite_staging_exists()` probes for the `<table>__faucet_ovw` table read-only; `faucet status --probe` uses it to report staging a crashed or aborted overwrite left behind (`present` / `absent`). Under the CLI each overwrite run stages in its own `<table>__faucet_ovw_<token>` (the run token is shared by the run's begin, writer and commit instances, so a concurrent overwrite of the same table neither drops nor shares it); the probe then also reports any run's tokened staging. A run's begin drops the untokened `<table>__faucet_ovw` and another run's tokened staging only once that run's token is more than 7 days old (an abandoned crash); a younger one may still be in use and is left alone. A table name so long that the staging name would exceed SQL Server's 128-byte identifier limit has only its last identifier cut and given a hash of the full name (the schema and database qualifier are kept whole); a name that fits is unchanged, so staging an earlier release left is still recognised.

## Value fidelity

A non-integer JSON number is bound as its shortest decimal text (`0.1`), which
SQL Server parses exactly into a `DECIMAL` / `NUMERIC` / `MONEY` (or a float
column); a bound `float` would be converted from binary and land as
`0.10000000000000001`. Exact decimals from a source arrive as strings and are
bound as text. See [value fidelity](https://faucet-hq.github.io/faucet-stream/reference/value-fidelity/).

## Session hygiene

The sink uses a dirty-aware pool (`faucet_common_mssql::TrackedPool`): a
connection is discarded, never reused, when it is released inside an open
`BEGIN TRAN` or after a statement was cut short, and `@@TRANCOUNT` is checked
before a pooled connection is handed out. A held checkout whose stream was cut
refuses further statements instead of sending onto a desynced stream. A page
that holds keys the database may treat as equal (`"01"` and `1`, `abc` and `ABC`)
is split into ordered statements so a delete and a later upsert of one row apply
in page order.

## Exactly-once watermark key

Under `delivery: exactly_once` the sink stores its commit token under the pipeline scope **qualified by the destination**: the sink's `dataset_uri()` text, with credentials redacted (so rotating a password changes nothing). Two destinations that share a pipeline scope therefore never share a watermark.

- **Changing the destination text starts a new key.** Editing the host, database, schema or table spelling in the sink config makes the next run look under a new key. With no earlier row it resumes from the state store's position; a page the sink had committed but the state store had not yet recorded can then be written once more (a duplicate, never a skipped page).
- **A watermark from an earlier release** (stored under the bare scope) is read once on resume and is never deleted. At or below the state store's position it is ignored. Exactly one page ahead of it (the crash window), it is copied into the qualified key when the sink destination is static, and refused when the destination contains run-time tokens or `params:`. More than one page ahead it is refused whatever the destination, with a message naming both positions: restore the state store, or remove the legacy token row. A run is never resumed silently past pages this sink did not write.
- `faucet state reset --rewind-token` and run rollback clear the legacy row together with the qualified one.

## Column matching

Record fields are matched to writable columns through hashed lookups; a page is copied only when a field really is renamed to a column that differs from it by case.
