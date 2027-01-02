# faucet-sink-clickhouse

ClickHouse **sink** for the
[`faucet-stream`](https://crates.io/crates/faucet-stream) ecosystem.

Writes each page over the ClickHouse
[HTTP interface](https://clickhouse.com/docs/en/interfaces/http) as a batched
`INSERT … FORMAT JSONEachRow` request (the statement travels in the `query` URL
parameter, the newline-delimited JSON rows in the request body). Records are
type-round-tripped through `JSONEachRow`, which maps cleanly onto ClickHouse
column types.

## Configuration

```yaml
sink:
  kind: clickhouse
  config:
    # Endpoint — either `url` OR `host` (+ optional `http_port` / `tls`).
    url: http://localhost:8123
    # host: localhost
    # http_port: 8123
    # tls: false
    database: default
    user: default          # optional; sent as X-ClickHouse-User
    password: ${env:CH_PASSWORD}   # optional; sent as X-ClickHouse-Key
    read_timeout_secs: 300         # optional; time to the first response byte, default 300
    table: events          # may be schema-qualified, e.g. analytics.events
    batch_size: 1000       # records per INSERT; 0 = whole page in one request
    async_insert: false    # true → server-side async buffering (async_insert=1)
    wait_for_async_insert: true  # wait for the flush ack (keeps at-least-once durability)
```

The `table` (including a `db.table` qualifier) and every auto-created column
name are identifier-quoted with ClickHouse's own escaping (`\` and `"` are both
backslash-escaped), so they are safe against injection.

Inserts set `date_time_input_format=best_effort`, so RFC 3339 / ISO-8601
timestamps (`2024-01-01T05:00:00+05:30`, `…Z`, fractional seconds) load into
existing `DateTime` / `DateTime64` columns.

### Authentication

`connection.read_timeout_secs` (default `300`) bounds how long a request waits for its response to make progress: for a query, the time to the first result block and the gap between bytes after it. A query that computes longer before returning anything (a large `GROUP BY`) needs a larger value; pair it with a ClickHouse `max_execution_time` setting so the server aborts first. `null` is refused on the sink, since a hung insert could not be ended. A read timeout on an INSERT is an **unknown outcome** (`OutcomeUnknown`): the page fails whole, nothing is dead-lettered or resent, and the bookmark does not advance.

Username + password (ClickHouse native HTTP auth), sent as the
`X-ClickHouse-User` / `X-ClickHouse-Key` headers.

### Asynchronous inserts

Set `async_insert: true` to enable ClickHouse
[asynchronous inserts](https://clickhouse.com/docs/en/optimize/asynchronous-inserts),
where the server buffers rows and flushes them in the background — a large
throughput win for many small inserts. Keep `wait_for_async_insert: true` (the
default) so the request is only acknowledged once the batch is durably accepted,
preserving faucet's at-least-once contract (the bookmark advances only after the
write is confirmed).

## Computed columns

A `MATERIALIZED` or `ALIAS` column is computed by the server and refused by an
`INSERT` (a field naming one is an unknown field). The sink reads each column's
`default_kind`, never writes a computed column, keeps it as a known column (no
`ADD COLUMN` is attempted for a field that names one), drops a record's value for
it with one warning per column, and fails a record that carries only computed
columns (it would insert a row of pure defaults). `DEFAULT` and `EPHEMERAL`
columns are insertable and written as usual.

## Staged loads map columns by name

The staged `INSERT … SELECT FROM s3()/gcs()` names the columns on both sides, in
the file's column order, and gives the file's structure explicitly from the
destination's `system.columns` types, e.g.
`INSERT INTO t (b, a) SELECT b, a FROM s3(url, 'CSVWithNames', 'b String, a Nullable(Int64)')`.
It never uses `SELECT *` (ClickHouse maps that by position, so a page whose
columns are in a different order than the table's would land in the wrong
columns) and never infers types from the file (`"007"` stays text for a
`String` column). A destination that cannot be described fails the load before
anything is uploaded, and so does a page column the table lacks.

## Staged bulk load (`staging`)

With the `staging` feature and a `staging:` block, each page is uploaded to an
object store and the ClickHouse **server** pulls it with the `s3()` / `gcs()`
table function — `INSERT INTO t SELECT * FROM s3('<https-url>', …, '<Format>')`
— instead of streaming rows in the request body. Far more efficient for large
batches, and the server does the fetching.

```yaml
sink:
  type: clickhouse
  config:
    url: "http://clickhouse:8123"
    table: events
    staging:
      location: "s3://my-bucket/clickhouse-stage/"  # s3:// or gs://
      format: jsonl                                  # jsonl | csv
      compression: none
      cleanup: always
      region: us-east-1        # for the derived s3() URL (omit for gs://)
      # endpoint: http://minio:9000   # S3-compatible override (path-style; scheme kept, https:// when omitted)
      access_key: "${env:CH_STAGE_KEY}"   # creds the server uses to READ the stage
      secret_key: "${env:CH_STAGE_SECRET}"
```

The `INSERT … SELECT` statement is sent in the request **body**, never the
URL, so explicit `access_key` / `secret_key` values stay out of proxy and HTTP
access logs. ClickHouse still records the statement text in `system.query_log`;
to keep keys out of the server entirely, omit them and give the server its own
access (an IAM role, or a
[named collection](https://clickhouse.com/docs/en/operations/named-collections)).

Build with the crate's `staging` feature (CLI: `--features sink-clickhouse-staging`,
included in `full`). The load SQL/URL generation is unit-tested; the server-side
`s3()`/`gcs()` fetch itself requires a live ClickHouse + object store and is not
exercised in CI (same as the other staged-load sinks). Azure staging is not
supported by this path — stage to `s3://` or `gs://`.

## Write modes

The sink is **append-only**. ClickHouse upsert semantics are engine-dependent —
use a [`ReplacingMergeTree`](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/replacingmergetree)
(or `CollapsingMergeTree` / `AggregatingMergeTree`) table to deduplicate by key
at merge time. The sink never emulates upsert, so `write_mode` must be `append`.


## Auto-create (`create_table`)

`create_table` (**default `true`**, #580) creates the target table from the
first written page's inferred columns when it does not exist — a first-ever
sync cannot assume the destination is already there. Every inferred column is
created **nullable**: a column present in page 1 is not required forever, and a
`NOT NULL` inferred from one page fails page 2 the first time a record omits
the field. The table is created `MergeTree ORDER BY tuple()` — faucet has no basis to pick a sort key, so define the table yourself and set `create_table: false` when the sort key matters. A field first seen on a later page (or missing from a pre-existing table) is added with `ALTER TABLE … ADD COLUMN IF NOT EXISTS`, typed the same way, before the page is buffered. (`schema:` drift policies do not apply: this sink reports no destination schema.)

Set `create_table: false` to require a pre-existing target; a missing table
surfaces from the first INSERT, and a record field the table has no column for
fails the write naming the field. Every insert also sends
`input_format_skip_unknown_fields=0`, so the server rejects an unknown field
instead of dropping it.

A nested object or array bound for a `String` / `FixedString` column (the type
`create_table` gives nested fields) is sent as its JSON text, so it lands as
that text on every server version; an `Array(…)` or other typed column still
receives the value itself.

The HTTP client uses a 30 s connect and a 300 s idle-read timeout, so a
half-open connection fails the request instead of hanging the run.


## Declared column types

When the run's source declares its column types (a SQL query source, #955 — see [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types)), a table this sink creates types each declared column from the declaration instead of from the first page: `Nullable(Int64)`, `Nullable(Float64)`, `Nullable(Bool)`, `Nullable(Decimal(p, s))` (`Decimal(76, 38)` without precision), `Nullable(Date32)`, `Nullable(DateTime64(6, 'UTC'))` / `Nullable(DateTime64(6))`, `Nullable(UUID)`. A declared column whose first-page values do not fit its type keeps the inferred type; an existing table is never retyped. With a complete declaration a run that writes nothing creates the empty, typed table.

## Commit accumulation (`commit_rows` / `commit_bytes`)

Records **accumulate across `write_batch` calls** and commit once per
threshold, plus once at `flush` (#617). Before this the commit unit was the
page unit, and `batch_size` could only ever *split* an oversized page — it
could never merge two undersized ones, so a small source page meant one
expensive warehouse operation per small page. ClickHouse creates a MergeTree **part per insert**, so one insert per small page is not merely slow — it trips "too many parts", a hard failure. Merging pages is what the engine's own "insert in large batches" guidance asks for.

- `commit_rows` — records per commit. `0` removes the row limit.
- `commit_bytes` — estimated-bytes counterpart, bounding how much is buffered.
  `0` removes the byte limit.

With neither set, a group commits at **100,000 rows or ~256 MiB**, whichever
comes first, so a large load never holds the whole run in memory. A group
whose commit fails keeps its uncommitted rows, so a retried `flush` (for
example under a `resilience:` policy) commits them rather than reporting
success with nothing written.

`batch_size` still bounds an individual request inside a commit group, so a
very large group is split into reasonably-sized requests.

**Only the append path accumulates.** `delivery: exactly_once` and the DLQ
path commit per page, because a commit token must land atomically with its own
page, and a DLQ must report which rows of *this* page failed — neither is
expressible once pages are merged. With a `dlq:` block, a failed insert sends
exactly the rows of that page that did not land to the DLQ; rows from chunks
that committed before the failure are not repeated.

## Batch atomicity

What a failed write leaves behind (#737): **best-effort** for every configuration. ClickHouse commits an INSERT per block and partition, so a page that spans partitions, is larger than `max_insert_block_size`, or loads through `staging:` can keep some parts when it fails. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Append only; a staged load when a `staging:` block is set and the `staging` feature is compiled in. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every request — `INSERT … FORMAT JSONEachRow`, DDL, the column lookup, the
staged `INSERT … SELECT` — runs through the pipeline's `CallContext` (#880):
each is sent once, any caller deadline ends it, and each is metered as a round
trip (`insert`, `query`). Requests go through `faucet_core::http::Client`, so a
redirect to another origin drops the credentials. The HTTP client's connect /
idle-read timeouts are unchanged.

## Shared SQL layer

This sink takes its identifier and literal escaping (backslash escapes), `Nullable(…)` column types and the create-table (`MergeTree`) and add-column text from the `ClickHouse` dialect of
[`faucet-common-sql`](../../common/sql/README.md) (RFC 0013, #884), the same
place every SQL sink gets them. Rows travel as `INSERT … FORMAT JSONEachRow` request bodies that the server maps by key, so there is no per-cell statement for the engine to plan.

## How it is built

The sink runs on the family-neutral sink driver (RFC 0014): `ClickHouseDriver`
implements `faucet_core::driver::SinkDriver` — the cross-page commit groups,
the `JSONEachRow` inserts, the staged `INSERT … SELECT FROM s3()/gcs()` load
and table and column creation — and `ClickHouseSink` wraps it in a
`DriverSink`, which serves the plain, reported and per-row writes from that
one primitive and derives the capabilities from it. It does not use the SQL
family driver (`faucet_common_sql::SqlSinkDriver`): ClickHouse has no
transactions to open and commit, rows travel as a `JSONEachRow` HTTP body
rather than bound statements, and pages are merged into commit groups. The
public type and config are unchanged.

## Caller configs under `faucet serve`

The `staging` upload authenticates with `staging.credentials` (default: the store's default chain, i.e. the server's own identity). A config submitted to `faucet serve` by a caller may use the server's identity only when the server runs with `--allow-host-credentials` (never for a tenant), so a caller names `access_key` (`s3://`), `service_account_json_file` / `service_account_json_inline` (`gs://`), or `account_key` / `sas_token` (`az://`). The same check runs when the upload store is built.

## Redirects

A write is never trusted across a redirect that changes it: a `301` / `302` / `303` answer to a `POST` (or a `307` / `308` whose body cannot be replayed, such as `http` to `https`) fails the request with an error naming the status and the target origin instead of being counted as delivered. Point the connector at the final URL.

## License

Licensed under either of Apache License, Version 2.0 or MIT license at your
option.

## Insert sizing and credentials

- `max_insert_bytes` (default 32 MiB, 1 KiB to 1 GiB) splits an accumulated commit group into further `INSERT` requests by estimated size. `batch_size` no longer re-splits a group (that undid the accumulator); it still bounds each request on the per-page paths (exactly-once, dead-letter queue, staging). A failed request fails the rows of its own chunk.
- A password sent over plain `http://` to a host outside loopback and private networks logs a warning (the host, never the password) when the config is validated; use `tls: true` or an `https://` URL.
- An IPv6 `host` is bracketed in the URL; a `host` with a path or whitespace is refused.
- A table that described as having no columns is described again on the next page (and after the sink creates it), so later fields are checked and added.
