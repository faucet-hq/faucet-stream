# faucet-source-redshift

Amazon Redshift query source connector for the
[`faucet-stream`](https://crates.io/crates/faucet-stream) ecosystem.

Redshift speaks the PostgreSQL wire protocol, so this source connects through
`sqlx`'s Postgres driver (or, with `credentials: { type: redshift_data_api }`,
through the Redshift Data API over HTTPS), runs a configurable SQL query, and
streams the result rows as JSON objects with `O(batch_size)` memory. It supports **full** and
**incremental** (bookmark-based) replication.

## Configuration

| Field | Required | Description |
|-------|----------|-------------|
| `host` | yes¹ | Cluster endpoint host. |
| `port` | no | Port (default `5439`). |
| `database` | yes | Database name. |
| `user` | yes¹ | Database user (for `iam` on a cluster, the default `db_user`). |
| `credentials` | yes | `password` (`{ password }`), `iam` (temporary credentials from `GetClusterCredentials` / serverless `GetCredentials`, refreshed before they expire) or `redshift_data_api` (statements over HTTPS). Fields: [`faucet-common-redshift`](../../common/redshift/README.md). |
| `tls` | no | Require TLS (default `true`, certificate not verified; `false` → `sslmode=prefer`). |
| `tls_mode` | no | `disable` \| `prefer` \| `require` \| `verify_ca` \| `verify_full`; overrides `tls`. |
| `ssl_root_cert` | no | CA PEM path for `verify_ca` / `verify_full`. |
| `query` | yes | SQL query. May contain `${field.path}` context tokens and, for incremental mode, `${bookmark}`. |
| `params` | no | Positional bind values (`$1, $2, …`) applied before context/bookmark values. |
| `max_connections` | no | Pool size (default `10`). |
| `batch_size` | no | Rows per emitted page (default `1000`; `0` = one page). |
| `columnar` | no | Experimental. Opt-in scalar Arrow batches for a full, batched read over the wire protocol into a Parquet file sink with an inferred schema; see [Columnar reads](#columnar-reads). Needs the crate's `arrow` feature (otherwise ignored with one warning). Default `false`. |
| `replication` | no | `{ type: full }` (default) or `{ type: incremental, column, initial_value }`. |
| `state_key` | no | Explicit bookmark key; otherwise derived from host/database/query. The query fingerprint changed in #839 (a fixed FNV-1a hash replaced Rust's `DefaultHasher`, which is not stable across releases), so a library pipeline relying on the derived key starts once from its initial position after upgrading; set `state_key` to pin it. Runs through the `faucet` CLI are unaffected — the CLI keys state by pipeline and row. |

¹ Not used by `redshift_data_api`, which addresses `cluster_identifier` or
`workgroup_name` instead (the dataset URI and the derived state key name that
target: `redshift://workgroup:<name>/<database>`).

## Completeness checks (Data API)

A Data API read compares the rows it received with the total the service
reports (`TotalNumRows`; `ResultRows` is not trusted because the API defines it as rows returned or affected) and fails on a
mismatch. A repeated `NextToken` fails the read (it would duplicate rows or never
end), and more than 32 empty pages in a row stop it. A total the service does not
report is not checked.

## Incremental replication

With `replication.type = incremental` the source reads only the rows not yet
delivered, in cursor order. It wraps the query as
`SELECT * FROM (<query>) AS q WHERE q."<column>" >= CAST($n AS <type>) ORDER BY q."<column>"`,
where `<type>` is the cursor column's type as the server describes the query
(so a string bookmark compares as a `TIMESTAMP`, a number as an `INT8`, …);
`initial_value` is the inclusive lower bound for the first run. To apply the
cursor further inside the query, write `${bookmark}` there with `>=`; it binds
the same way, and a `> ${bookmark}` is refused at load time because it would
skip rows that share the bookmark value.

**Rows that share a cursor value are never skipped.** The bookmark stores the
last cursor value **and** a 128-bit fingerprint of every row already emitted at
it — `{"value": "...", "boundary": ["<fingerprint>", ...]}`. The next read
re-reads that value with `>=` and drops only the rows it already emitted, so a
second COPY batch stamped with the same load time, or any row committed later
with the last `updated_at`, is delivered. Above 10,000 rows at one value the
set is dropped and the value is re-read in full: duplicates, never loss. Every
page carries the bookmark after its last row, so a crash replays at most one
page, and the bookmark never moves backwards (a run that reads nothing keeps
it). A bare bookmark stored by an earlier release reads as that value with an
empty boundary (its rows are re-delivered once). Rows whose cursor is `NULL`
are never read.

## Type decoding

Integers, floats, booleans, JSON and text map to JSON natively; `NUMERIC` is an
exact decimal string, `TIMESTAMPTZ` is RFC 3339 in UTC with six fraction digits
(`2026-09-18T12:34:56.000000Z`), `TIMESTAMP` and `TIME` carry six fraction
digits and no offset (the Data API backend spells them the same way), dates are
`YYYY-MM-DD`, `TIMETZ` keeps its
offset, `INTERVAL` is an ISO 8601 duration (`P1Y2DT3H1.5S`) and `VARBYTE` is
base64, and `oid` / `reg*` values are numbers. Any other type is emitted as
its text form when the server sends it as text, or when its wire form *is* its
text (`SUPER`, `XML`, character types); a binary-encoded value of any other
type (`GEOMETRY`'s EWKB, an `int[]`) is refused rather than garbled. A
non-NULL value the source cannot decode fails the read naming the column — cast
it in the query (`col::varchar`) — rather than becoming `null`.

```yaml
host: my-cluster.abc123.us-east-1.redshift.amazonaws.com
database: dev
user: admin
credentials:
  type: password
  config:
    password: ${env:REDSHIFT_PASSWORD}
query: "SELECT * FROM events"
replication:
  type: incremental
  column: updated_at
  initial_value: "2026-01-01T00:00:00Z"
```

A query that returns two columns with one name (a join's `id`) is refused with `Redshift query returns two columns named "id"`: a record keeps one value per name, so one column would be lost. Alias them (`SELECT a.id AS a_id, b.id AS b_id …`).

## Columnar reads

Experimental. `columnar: true` (default `false`, #1191) reads a full, batched
query over the PostgreSQL wire protocol (`password`, `iam`) into scalar Arrow
batches instead of JSON records. It only has an effect when the destination is
a Parquet file sink with an inferred schema and no rollover caps, and nothing
in the pipeline needs the records (no transform, masking, quality, contract,
drift, DLQ, resilience, exactly-once, keyed write or overwrite pass). It applies
to a plain `faucet run` only: lineage, a catalog, `--limit` and `faucet serve`
read rows. The Data API backend, incremental reads and `batch_size: 0` read
rows. Needs the crate's `arrow` feature (the CLI and umbrella `arrow` feature
forwards it).

The batches read back, value for value and key for key, are the records the row
read emits, in the same pages and with the same non-finite count. A statement
the batches cannot hold exactly is read on rows as a whole, and a cell that
surprises the batch demotes the rest of the statement to rows. Nothing is
coerced. Both cases are counted in `faucet_source_scalar_fallback_total{reason}`
and logged once.

| Redshift type | Arrow column |
|---|---|
| `SMALLINT`, `INTEGER`, `BIGINT` | Int64 |
| `REAL`, `DOUBLE PRECISION` | Float64 (through the same `fidelity` renderings as the row read) |
| `BOOLEAN` | Boolean |
| `CHAR`, `VARCHAR`, `NUMERIC`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, `VARBYTE` | Utf8 (exactly the text the row read renders; binary as base64) |
| `SUPER`, `JSON`, `TIMETZ`, `INTERVAL`, and any column without one exact scalar shape | the whole statement is read on rows |

Only the types above are exercised through the PostgreSQL stand-in container;
Redshift-only types (`SUPER`, `TIMETZ`, `VARBYTE` from a real cluster) stay on
rows until a test covers them, and no speed claim is made. The Arrow column
order follows `serde_json::Map`, i.e. the query's column order only when
`serde_json` has `preserve_order` (the `faucet` binary), otherwise sorted by
name, exactly like the file the row path writes. Byte metering differs by path
(Arrow memory size on a batch, a JSON estimate on rows). See
[the runnable example](../../../cli/examples/redshift_to_parquet.yaml).

## Redshift Data API

With `credentials: { type: redshift_data_api }` the query is submitted with
`ExecuteStatement`, polled with `DescribeStatement`, and its rows are read page
by page with `GetStatementResult`, re-framed into `batch_size` pages (a
service page is read whole). Bind values (`params`, context tokens, the
bookmark) travel as Data API parameters `:pN`; a NULL or empty string is
written into the SQL, since a parameter value can be neither. The typed fields
render through the shared value-fidelity model: exact `NUMERIC` strings,
`timestamptz` as RFC 3339 with its offset, `timestamp` / `time` at microsecond
precision, `VARBYTE` base64. The Data API has no describe, so the incremental
cursor's type and the declared columns come from a `LIMIT 0` run of the query.
Its round trips are metered as `submit`, `poll` and `fetch`; a run deadline or
cancel ends the poll and cancels the statement on the service.

```yaml
database: dev
credentials:
  type: redshift_data_api
  config:
    region: us-east-1
    workgroup_name: analytics
query: "SELECT * FROM events"
```

## Testing

Redshift has no local container image, but it speaks the PostgreSQL wire
protocol, so `tests/integration.rs` runs the read path against a Postgres
container (Docker required). `tests/data_api.rs` runs the Data API path
against a contract fake that executes each statement on that container, and an
`iam` read against a fake `GetClusterCredentials`.

License: MIT OR Apache-2.0

## Capabilities

A plain query source: no exactly-once, discovery or sharding; `scalar_columnar` when `columnar: true` on a full, batched read over the wire protocol. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

The query and every page of rows read from its cursor run through the
pipeline's `CallContext` (#880): the run's cancel token stops a stalled read,
any caller deadline ends it, and the query is metered as a `query` round trip.
The `iam` credentials request (`credentials`) and every Data API request
(`submit`, `poll`, `fetch`) go through it too.
Rows are read a page at a time per call, so the per-row cost is unchanged; the
pool's connect timeout still applies and nothing is retried.

## Declared column types

The source declares the query's columns and their types (`Source::declared_columns`, #955) from the describe its read makes (a `LIMIT 0` run through the Data API), so a sink that creates its table types it from the source rather than from the first page's JSON values. See [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types).

## Caller configs under `faucet serve`

A config submitted to `faucet serve` by a caller may not authenticate with the server's own identity unless the server runs with `--allow-host-credentials` (never for a tenant). For this connector that means:

- For `iam` and `redshift_data_api`, `aws_credentials` of type `default`, `profile`, `assume_role` or `web_identity` (or none) uses the server's identity: name keys with `access_key` instead.
- A missing `region` (on those methods) counts too when the server's environment names none (`AWS_REGION` / `AWS_DEFAULT_REGION`), since the SDK would ask the instance metadata service.
- Emulators such as LocalStack still need some `access_key` pair and a `region`.

The same check runs when the client is built, so a refused config fails with a config error naming the field.
