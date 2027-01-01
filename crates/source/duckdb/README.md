# faucet-source-duckdb

DuckDB query source connector for the [faucet-stream](https://github.com/faucet-hq/faucet-stream)
data-movement platform. Opens a DuckDB database (a file, or in-memory), runs a
configured SQL query, and streams rows as JSON with bounded memory.

DuckDB is a synchronous embedded engine, so every database call runs on a
blocking thread; streaming hands bounded pages to the async pipeline over a
small channel rather than buffering the whole result set.

## Config

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `database` | string | — | Path to the `.duckdb` file, or `:memory:`. A `duckdb://` / `duckdb:` prefix is accepted and stripped. |
| `query` | string | — | SQL query to execute. In a parent/child matrix run, `${parent.field}` tokens are bound as parameters (safe against injection); library callers pass `{key}` placeholders through `fetch_with_context`. |
| `read_only` | bool | `false` | Open read-only. DuckDB allows many read-only connections to one file but only a single read-write connection. |
| `batch_size` | integer | `1000` | Rows per emitted page. `0` = emit the entire result set as one page. Validated at config load: an empty `database` / `query`, or a `batch_size` above `MAX_BATCH_SIZE` (1,000,000), is rejected with `FaucetError::Config`. |
| `columnar` | bool | `false` | Opt-in scalar Arrow batches for a batched read into a Parquet file sink with an inferred schema; see [Columnar reads](#columnar-reads). Needs the crate's `arrow` feature (otherwise ignored with one warning). |
| `sandbox` | bool | `false` | Confine the query to the opened database: `enable_external_access = false` (no `read_text` / `read_csv` / `ATTACH` / `COPY` / httpfs), no extension install or autoload, and the configuration locked so the query cannot `SET` it back. `faucet serve` forces it on for every config except those in its own `--triggers` file. |

## Example

```yaml
version: 1
pipeline:
  source:
    type: duckdb
    config:
      database: analytics.duckdb
      query: "SELECT id, name, amount FROM sales WHERE amount > 0 ORDER BY id"
      batch_size: 5000
  sink:
    type: file
    config:
      path: sales.jsonl
```

## Type mapping

Results are read through DuckDB's **streaming** Arrow interface, one chunk
(about 2,048 rows) at a time, so memory is bounded by `batch_size` rather than
the result size and the first page arrives before the query finishes. (A
statement that cannot be wrapped in a subquery — `PRAGMA`, `SHOW`, … — is read
as a materialized result.)

The source learns each column's type with `DESCRIBE`; when that cannot plan the
query (bound `${parent.*}` parameters, for instance) it reads the types of the
first row with `typeof()` instead, and when neither works it logs a warning and
the text casts below are skipped — cast such columns to `VARCHAR` yourself.

| DuckDB type | JSON |
|-------------|------|
| integer types, `UBIGINT` | number |
| `HUGEINT` | number when it fits `i64`, else its exact decimal string |
| `UHUGEINT`, `BIGNUM` | exact decimal string |
| `DECIMAL` | exact decimal string (a bare literal such as `2.5` is a `DECIMAL`, so it arrives as `"2.5"`; `CAST` to `DOUBLE` for a JSON number) |
| `DOUBLE` / `REAL` | number (`REAL` through its shortest decimal form, so `0.1` stays `0.1`); NaN / ±Inf as a `null` counted in the run summary (`non_finite`) |
| `BOOLEAN` | bool |
| `VARCHAR`, `UUID`, `ENUM` | string |
| `BLOB` | base64 string |
| `BIT` | its bit string (`"101"`) |
| `DATE` | `"2024-01-02"` |
| `TIME` | `"10:11:12.500"` |
| `TIMETZ` | `"10:00:00+05"` |
| `TIMESTAMP` / `TIMESTAMP_S` / `_MS` / `_NS` | ISO-8601 at the column's precision, `"2024-01-01T10:00:00.123456789"` |
| `TIMESTAMPTZ` | ISO-8601 UTC, `"2024-01-01T04:30:00Z"` |
| `infinity` / `-infinity` dates and timestamps | `"infinity"` / `"-infinity"` |
| `INTERVAL` | `{"months": …, "days": …, "nanos": …}` |
| `LIST` / `ARRAY` | array |
| `STRUCT` | object |
| `MAP` | object when the keys are strings, else `[{"key": …, "value": …}]` |
| `UNION` | the value of its active member |

A query whose result has two columns with the same name (`SELECT * FROM a JOIN
b`) is refused with an error naming the column — a JSON row holds one value per
name, so one of them would be lost. Alias the columns.

## Conformance

This crate wires the reusable [`faucet-conformance`](https://docs.rs/faucet-conformance)
battery in `tests/conformance.rs` — config-schema validity, bounded-memory
streaming (seeded temp database), and errors-not-panics.

## Capabilities

A plain query source: no exactly-once, discovery or sharding. Declares `scalar_columnar` when `columnar: true` on a batched read (`batch_size` not `0`). `faucet list --json` prints the declaration.

The only optional Cargo feature is `arrow` (`faucet-core/arrow`), which compiles the opt-in [columnar read](#columnar-reads); the CLI and umbrella `arrow` feature forwards it.

## Columnar reads

`columnar: true` (default `false`, #1191) reads a batched query into scalar
Arrow batches instead of JSON records. It only has an effect when the
destination is a Parquet file sink with an inferred schema and no rollover
caps, and nothing in the pipeline needs the records (no transform, masking,
quality, contract, drift, DLQ, resilience, exactly-once, keyed write or
overwrite pass). It applies to a plain `faucet run` only: lineage, a catalog,
`--limit` and `faucet serve` read rows. `batch_size: 0` reads rows. DuckDB has
no incremental mode, so no read is excluded for a bookmark.

The batches are built from DuckDB's own Arrow chunks: each chunk is conformed to
the kinds below, sliced into pages of exactly `batch_size` rows (across chunk
boundaries, like the row read) and joined. They are held to one contract: read
back, value for value and key for key, they are the records the row read emits,
in the same pages and with the same non-finite count. A statement with a column
that has no exact scalar kind is read on rows as a whole (decided from the
statement's `DESCRIBE`d types before the first page); a chunk the batch cannot
hold exactly demotes it and the rest of the statement to rows (the page in
progress is completed as a rows page to the same `batch_size` boundary).
Nothing is coerced. Both cases are counted in
`faucet_source_scalar_fallback_total{reason}` and logged once.

| DuckDB type | Arrow column |
|---|---|
| `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `UTINYINT`, `USMALLINT`, `UINTEGER` | Int64 |
| `UBIGINT` | Int64, or UInt64 on a page that holds a value above `i64::MAX` |
| `DOUBLE`, `FLOAT` | Float64 (`FLOAT` through its shortest decimal, as the row read; NaN / ±Inf a counted null) |
| `BOOLEAN` | Boolean |
| `VARCHAR`, `DECIMAL`, `BLOB` (base64), `DATE`, `TIME`, `TIMESTAMP*`, `TIMESTAMPTZ`, `UUID`, `ENUM` | Utf8 (exactly the text the row read renders) |
| `HUGEINT`, `UHUGEINT`, `INTERVAL`, `LIST` / `ARRAY`, `STRUCT`, `MAP`, `UNION`, and any column whose type is not listed | the whole statement is read on rows |

A column that holds only nulls on a page is a `Null` column on that page, as the
row read infers. When the statement cannot be described (a bound parameter the
planner cannot type), only plain Arrow types (booleans, integers, floats, text)
are read as batches and everything else is read on rows.

The Arrow column order follows `serde_json::Map`, i.e. the query's column order
only when `serde_json` has `preserve_order` (the `faucet` binary), otherwise
sorted by name, exactly like the file the row path writes. Byte metering differs
by path (Arrow memory size on a batch, a JSON estimate on rows), so usage
estimates move with the switch. Memory is one DuckDB chunk plus one page. Measured (median of 3, 2,000,000 rows to Parquet, a database file): 3.46x faster end to end than the row read, byte-identical output. See [benchmarks/sql-columnar](../../../benchmarks/sql-columnar/README.md). The shared machinery is
`faucet_core::columnar::scalar`, proven by `faucet-conformance`'s
`assert_scalar_matches_rows`. See
[the runnable example](../../../cli/examples/duckdb_to_parquet.yaml).

## Timeouts, cancellation and retries

Every query runs through the pipeline's `CallContext` (#880): the run's deadline and cancel token end it promptly, and a query cut short is interrupted inside DuckDB so its blocking task stops rather than running on. Each query counts as one `query` round trip in `faucet_source_roundtrips_total`. Reads are not retried.

## Declared column types

The source declares the query's columns and their types (`Source::declared_columns`, #955) from the describe its read makes, so a sink that creates its table types it from the source rather than from the first page's JSON values. See [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types).

## Nested lossy types

`UHUGEINT`, `BIT`, `BIGNUM`, `TIMETZ` (and a nested `HUGEINT`) inside `STRUCT`,
`LIST`, `MAP`, `UNION` and arrays are read as exact text, like the same types at
the top level. A type text faucet cannot interpret fails the read naming the
column.

## Cancellation

A stopped read checks its stop flag before every probe and before the real statement, so a cancel that lands between statements still ends the work; an interrupted probe is reported as a cancel, not as an undescribable query.
