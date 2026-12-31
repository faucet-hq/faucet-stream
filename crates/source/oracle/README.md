# faucet-source-oracle

[![Crates.io](https://img.shields.io/crates/v/faucet-source-oracle.svg)](https://crates.io/crates/faucet-source-oracle)
[![Docs.rs](https://docs.rs/faucet-source-oracle/badge.svg)](https://docs.rs/faucet-source-oracle)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-source-oracle.svg)](https://github.com/faucet-hq/faucet-stream#license)

Oracle Database **query source** for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Runs parameterized SQL and streams rows as JSON pages, with incremental replication, PK-range sharding for clustered runs and catalog discovery. Built on the [`oracle`](https://crates.io/crates/oracle) driver (ODPI-C).

> **Runtime requirement:** Oracle Instant Client must be installed where ODPI-C can load it — see [`faucet-common-oracle`](https://crates.io/crates/faucet-common-oracle#runtime-requirement-oracle-instant-client).

## Highlights

- **Streaming fetch** — the fetch array size is the `batch_size`; rows are decoded on a blocking thread and handed over one page at a time, so memory stays at `O(batch_size)`.
- **Exact types** — `NUMBER` never loses precision (big values arrive as decimal strings); dates, timestamps, intervals, RAW/BLOB and CLOB are mapped explicitly ([type table](https://crates.io/crates/faucet-common-oracle#type-mapping)).
- **Incremental replication** — reads only rows not yet delivered, in cursor order, without skipping rows that share a cursor value; a crash replays at most one page.
- **PK-range sharding** — `shard: { key }` splits the query across cluster workers.
- **Discovery** — `faucet discover` lists tables from `ALL_TAB_COLUMNS` / `ALL_TABLES`.

## Configuration

Connection fields (`connect_string` or `host` + `service_name`/`sid`, `username`, `password`, `tls`, …) are documented in [`faucet-common-oracle`](https://crates.io/crates/faucet-common-oracle#connection-settings).

| Field | Default | Description |
|---|---|---|
| `query` | — | SQL to run. A trailing `;` is ignored. |
| `params` | `[]` | Values bound to `:1`, `:2`, … |
| `batch_size` | `1000` | Records per page and fetch array size. `0` = one page. |
| `columnar` | `false` | Experimental, opt-in scalar Arrow batches for a full, batched read into a Parquet file sink with an inferred schema; see [Columnar reads](#columnar-reads). Needs the crate's `arrow` feature (otherwise ignored). |
| `max_connections` | `10` | Pooled sessions. |
| `statement_timeout_secs` | `300` | Per-round-trip call timeout (`0` disables). |
| `replication` | `{ type: full }` | Or `{ type: incremental, column, initial_value }`. |
| `state_key` | derived | Bookmark key; defaults to `oracle:<host>_<port>_<service>:<query hash>` (`oracle:<connect string>:<query hash>` for the `connect_string` form). Before the scope named the host and port, two databases with the same service name shared a key; a bookmark stored under the old `oracle:<service>:<query hash>` key is moved to the new one on the first run. The query fingerprint changed in #839 (a fixed FNV-1a hash replaced Rust's `DefaultHasher`, which is not stable across releases), so a library pipeline relying on the derived key starts once from its initial position after upgrading; set `state_key` to pin it. Runs through the `faucet` CLI are unaffected — the CLI keys state by pipeline and row. |
| `shard` | — | `{ key: ID }` — integer output column for PK-range sharding. |
| `json_columns` | `[]` | Output columns whose text is JSON, emitted as parsed values. |

Oracle upper-cases unquoted identifiers, so output keys, `replication.column`, `shard.key` and `json_columns` use the names Oracle reports (e.g. `UPDATED_AT`).

```yaml
source:
  type: oracle
  config:
    host: db.example.com
    service_name: ORCLPDB1
    username: app
    password: ${secret:ORACLE_PASSWORD}
    query: >
      SELECT ID, STATUS, UPDATED_AT FROM APP.ORDERS
      WHERE UPDATED_AT >= :bookmark AND REGION = :1
    params: ["EMEA"]
    replication: { type: incremental, column: UPDATED_AT, initial_value: "1970-01-01T00:00:00" }
```

### Incremental replication

The source wraps the query as `SELECT * FROM (<query>) q WHERE q."<column>" >= :bookmark ORDER BY q."<column>"`, so Oracle filters and orders by the cursor (index it); `initial_value` is the inclusive lower bound for the first run. To apply the cursor further inside the query, write `:bookmark` there with `>=`; a `> :bookmark` is refused at load time because it would skip rows that share the bookmark value.

**Rows that share a cursor value are never skipped.** The bookmark stores the last cursor value **and** a 128-bit fingerprint of every row already emitted at it — `{"value": "...", "boundary": ["<fingerprint>", ...]}`. The next read re-reads that value with `>=` and drops only the rows it already emitted, so a row committed later with the same cursor value (common with `DATE`'s one-second resolution) is delivered, and a boundary row updated in place is emitted again. Above 10,000 rows at one value the set is dropped and the value is re-read in full: duplicates, never loss. Every page carries the bookmark after its last row, so a crash replays at most one page. A bare bookmark stored by an earlier release reads as that value with an empty boundary (its rows are re-delivered once). Rows whose cursor is `NULL` are never read, and a row that commits with a cursor *below* the stored bookmark is not seen — use the CDC source when that matters.

A bookmark from a `DATE` / `TIMESTAMP` / `TIMESTAMP WITH TIME ZONE` column (`YYYY-MM-DDTHH:MI:SS[.f][offset]`, the form this source emits) is bound as a timestamp, so the comparison does not depend on the session's `NLS_DATE_FORMAT`; any other bookmark binds as its JSON type. A text (`VARCHAR2`) cursor holding ISO-8601 strings produces the same shape: Oracle then converts the column to a timestamp and refuses the `T` before returning any row, and the source re-runs the query with the bookmark bound as text. A session whose `NLS_TIMESTAMP_FORMAT` accepts ISO strings compares such a column as timestamps instead; wrap the column (`TO_CHAR(col)`) or the bind (`TO_CHAR(:bookmark)`) to force a text comparison.

### Sharding

With `shard: { key: ID }` the cluster coordinator computes `MIN`/`MAX` of the key over the query and splits the range; each worker runs `SELECT * FROM (<query>) WHERE "ID" >= lo AND "ID" < hi`. The outermost shards are open-ended and exactly one also matches `ID IS NULL`, so every row is read exactly once. No effect outside clustered execution.

### JSON columns

Native `JSON` columns (21c+) cannot be fetched directly by the driver. Select `JSON_SERIALIZE(DOC RETURNING CLOB) AS DOC` and list `DOC` under `json_columns`; discovery generates exactly that query for tables with `JSON` columns.

## Dataset discovery

`discover()` enumerates tables in non-Oracle-maintained schemas (`ALL_USERS.ORACLE_MAINTAINED = 'N'`), with column types from `ALL_TAB_COLUMNS` and row estimates from optimizer statistics (`ALL_TABLES.NUM_ROWS`). Each dataset's `config_patch` is a `query` selecting it (plus `json_columns` when needed). Metadata only — no data scan.

## Preflight

`faucet doctor` checks out a session and runs `SELECT 1 FROM DUAL`.

## Library usage

```rust,no_run
use faucet_source_oracle::{OracleConnectionConfig, OracleSource, OracleSourceConfig};
use faucet_core::Source;

# async fn run() -> Result<(), faucet_core::FaucetError> {
let conn = OracleConnectionConfig::new("localhost", 1521, "FREEPDB1", "app", "secret");
let source = OracleSource::new(OracleSourceConfig::new(conn, "SELECT * FROM ORDERS")).await?;
let rows = source.fetch_all().await?;
# let _ = rows;
# Ok(())
# }
```

A query that returns two columns with one name (a join's `id`) is refused with `Oracle query returns two columns named "id"`: a record keeps one value per name, so one column would be lost. Alias them (`SELECT a.id AS a_id, b.id AS b_id …`).

## Capabilities

Declares `scalar_columnar` (when `columnar: true` on a full, batched read), `discover`, and `shardable` when a `shard:` block is set. `faucet list --json` prints the declaration.

## Columnar reads

`columnar: true` (default `false`, experimental, #1191) reads a full, batched
query into scalar Arrow batches instead of JSON records. It only has an effect
when the destination is a Parquet file sink with an inferred schema and no
rollover caps, and nothing in the pipeline needs the records (no transform,
masking, quality, contract, drift, DLQ, resilience, exactly-once, keyed write
or overwrite pass). It applies to a plain `faucet run` only: lineage, a
catalog, `--limit` and `faucet serve` read rows. Incremental reads,
`batch_size: 0` and a non-empty `json_columns` read rows. Needs the crate's
`arrow` feature (the CLI and umbrella `arrow` feature forwards it).

The columnar read is held to one contract: the batches read back, value for
value and key for key, are the records the row read emits, in the same pages
and with the same non-finite count. Columns are typed from the statement's own
column metadata before its first row is fetched; a statement with any column
that has no exact scalar shape is read on rows as a whole. A cell that comes
out in another shape than its column's type demotes the rest of the statement
to rows (the page in progress is completed as a rows page to the same
`batch_size` boundary). Nothing is coerced. Both cases are counted in
`faucet_source_scalar_fallback_total{reason}` and logged once. The decoder is
the row read's own (`faucet_common_oracle::column_to_json`), so every rendering
goes through `faucet_core::fidelity`. Once the first row of a statement has
been fetched the statement is never run again, so a failure after that point
is a failure of the read (the text-cursor retry is for a conversion error
Oracle raises before any row is returned).

| Oracle type | Arrow column |
|---|---|
| `NUMBER(p, 0)` with `1 <= p <= 18` (a table column's declared precision) | Int64 |
| `BINARY_FLOAT`, `BINARY_DOUBLE` | Float64 (through the same `fidelity` renderings as the row read; `NaN` / `Inf` become a counted null) |
| `BOOLEAN` | Boolean |
| `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR`, `LONG`, `CLOB`, `NCLOB`, `ROWID`, `XMLTYPE`, `RAW`, `LONG RAW`, `BLOB`, `DATE`, `TIMESTAMP`, `INTERVAL DAY TO SECOND`, `INTERVAL YEAR TO MONTH` | Utf8 (exactly the text the row read renders: binary as base64, instants as ISO text) |
| `NUMBER` of unknown precision, with a fraction or a negative scale, with 19+ digits, a computed `NUMBER` expression, `FLOAT`, `TIMESTAMP WITH [LOCAL] TIME ZONE`, native `JSON`, `BFILE`, and any other type | the whole statement is read on rows |

The Arrow column order follows `serde_json::Map`, i.e. the query's column order
only when `serde_json` has `preserve_order` (the `faucet` binary), otherwise
sorted by name, exactly like the file the row path writes. Byte metering
differs by path (Arrow memory size on a batch, a JSON estimate on rows), so
usage estimates move with the switch. No speed claim is made until measured
for your workload; the type mapping was not verified against a live Oracle in
CI (Instant Client is not available there), hence experimental. The shared
machinery is `faucet_core::columnar::scalar`, proven by `faucet-conformance`'s
`assert_scalar_matches_rows`. See
[the runnable example](../../../cli/examples/oracle_to_parquet.yaml).

## Timeouts, cancellation and retries

Every query (and the discovery and shard-bounds reads) runs through the pipeline's `CallContext` (#880): the run's deadline and cancel token end the wait promptly, while `statement_timeout_secs` still bounds the blocking call on the server. Each query counts as one round trip (`query`, `discover`) in `faucet_source_roundtrips_total`. Reads are not retried.

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.
