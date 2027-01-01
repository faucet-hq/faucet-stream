# faucet-sink-spanner

Google Cloud Spanner sink connector for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem.

Writes JSON records to a Spanner table as batched **mutations** — `InsertOrUpdate` for append and for `write_mode: upsert` (`Insert` for an exactly-once append), and `Delete` mutations for delete mode — one atomic commit per chunk. Supports exactly-once delivery (`delivery: exactly_once`) via a `faucet_commit_token` watermark row committed in the same read-write transaction as the page, and additive schema evolution through the database-admin DDL API.

## Example

```yaml
version: 1
name: kafka-to-spanner
pipeline:
  source:
    kind: kafka
    config:
      brokers: ["localhost:9092"]
      topics: ["users"]
      group_id: faucet
      max_messages: 10000
  sink:
    kind: spanner
    config:
      project_id: my-project
      instance: my-instance
      database: my-db
      table_name: users
      write_mode: upsert
      key: [id]                  # must equal the table's PRIMARY KEY
      auth:
        type: application_default
```

## Exactly-once watermark check

The exactly-once commit reads the scope's stored token inside the read-write
transaction (so the identity needs `spanner.databases.select` on the token table,
as it already needs to write it). A token at or past the page's sequence that is
not this page's own commit refuses the page ("the destination already holds a
commit at or past page N") with nothing buffered, so a delayed lower sequence
from a same-scope writer can no longer move the watermark backward; this page's
own earlier commit (an acknowledgement that was lost) is a no-op success.

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `project_id` | string | — | GCP project that owns the Spanner instance. |
| `instance` | string | — | Spanner instance ID. |
| `database` | string | — | Database name within the instance. |
| `table_name` | string | — | Target table. Created on first write when missing and `create_table` is on (needs `key:`); see [Auto-create](#auto-create-create_table). |
| `create_table` | boolean | `true` | Create a missing target from the first page (every column `STRING(MAX)`, key columns `NOT NULL`). |
| `auth` | object | `application_default` | Credentials — see [Authentication](#authentication). |
| `max_sessions` | integer | `100` | Upper bound on pooled Spanner sessions. Channels are sized at one per 100 sessions. |
| `emulator_host` | string | — | Emulator endpoint (`host:port`). Plaintext + unauthenticated; scoped to this connector (no env-var races). `SPANNER_EMULATOR_HOST` is still honored when unset. |
| `batch_size` | integer | `1000` | Rows per commit. `0` = no row-count re-chunking (the cell budget below still applies). |
| `ddl_timeout_secs` | integer | `300` | Bound on schema-change (long-running DDL operation) waits. |
| `write_mode` | string | `append` | `append` \| `upsert` \| `delete`. |
| `key` | array | `[]` | Key columns for upsert/delete. **Must equal the table's PRIMARY KEY columns** (order-insensitive) — Spanner mutations always key on the PK. |
| `delete_marker` | object | — | Upsert only: `{ field, values }` — rows whose `field` matches become deletes; the marker field is stripped. |

### Authentication

The `auth` block uses the project-wide `{ type, config }` shape:

```yaml
auth:
  type: service_account_key_path   # or service_account_key | application_default
  config:
    path: /secrets/sa.json
```

- `application_default` (default) — `GOOGLE_APPLICATION_CREDENTIALS`, `gcloud auth application-default login`, or the GCE/GKE metadata server.
- `service_account_key_path` — `config.path` to a key file.
- `service_account_key` — `config.json` inline key (prefer `${vault:…}` / `${env:…}` interpolation).

## Value encoding

Values are encoded against the destination column types read once from `INFORMATION_SCHEMA`:

| Spanner column | Accepted JSON | Notes |
|---|---|---|
| `INT64` | integer, integer-string | String-encoded on the wire — lossless above 2^53. |
| `FLOAT64` / `FLOAT32` | number, `"NaN"`/`"Infinity"`/`"-Infinity"` | Faucet sources emit a non-finite float as `null`; the strings are still written as the float. |
| `BOOL` | boolean | |
| `STRING` | any | Scalars coerce to text; containers serialize as JSON text. |
| `TIMESTAMP` / `DATE` | RFC 3339 string | |
| `BYTES` | base64 string | Same form the Spanner source decodes to. |
| `NUMERIC` | string or number | Strings pass through losslessly. |
| `JSON` | any | The value's JSON serialization. |
| `ARRAY<T>` | array | Elements encoded as `T`. |

Names match as GoogleSQL databases resolve them, ignoring ASCII case: a record field `userid` lands in a column declared `UserId` (an exactly spelled field wins), `key` and `table_name` match the table's PRIMARY KEY and name the same way, and mutations use the table's declared spelling. Schema-drift handling resolves fields the same way, so `on_drift: ignore` keeps such a field and `evolve` adds no column for it. A record carrying two fields that both fold onto one column (`email` and `EMAIL` for `Email`) with neither spelled exactly fails that row rather than writing one of them. (A PostgreSQL-dialect database has case-sensitive quoted identifiers; this sink targets GoogleSQL databases.) Record fields with no matching column are dropped with a one-shot warning per field. A value the column type cannot take fails the **whole page** (the error names the row and column); with a DLQ and `on_batch_error: dlq_all` the page goes to the DLQ.

## Write modes

- **`append`** (default) — `InsertOrUpdate` mutations, so a replayed page (a later chunk failed after an earlier one committed, or a crash before the bookmark) converges instead of failing every retry on `ALREADY_EXISTS`. Two different records with the same PRIMARY KEY are therefore merged column by column: the later record's columns overwrite the stored values, and columns it does not carry keep theirs. Under `delivery: exactly_once` append uses `Insert` (a committed page is never replayed), so a duplicate key fails the page.
- **`upsert`** — `InsertOrUpdate` keyed on the table's PRIMARY KEY. `key` must equal the PK column set; this is validated on first write and by `faucet doctor`.
- **`delete`** / `delete_marker` — `Delete` mutations. Key values are re-ordered into PK order automatically. Note Spanner cascades deletes to `INTERLEAVE IN PARENT … ON DELETE CASCADE` child tables.

## Batching and the 80,000-cell commit limit

Spanner rejects commits above ~80,000 mutated cells (rows × columns, **plus** secondary-index amplification the client cannot see). The sink chunks each page at `batch_size` rows *and* a conservative 60,000-cell budget, whichever comes first. If the target table has many secondary indexes, lower `batch_size` further.

## Exactly-once delivery

`delivery: exactly_once` commits each page's mutations **and** an `InsertOrUpdate` on the watermark table in one read-write transaction:

```sql
CREATE TABLE IF NOT EXISTS faucet_commit_token (
  scope      STRING(MAX) NOT NULL,
  token      STRING(MAX) NOT NULL,
  updated_at TIMESTAMP OPTIONS (allow_commit_timestamp=true)
) PRIMARY KEY (scope)
```

The table is auto-created via the admin DDL API on first use. On crash either the page and its token both landed or neither did; on resume the pipeline reads `last_committed_token` and skips already-committed pages. The idempotent page is a **single commit** (no re-chunking), so it is bounded by the 80,000-cell limit — size the source's `batch_size` down for very wide tables. `ABORTED` commit contention is retried automatically by the client with its recommended backoff.

## Schema evolution (drift `on_drift: evolve`)

- **New columns** — `ALTER TABLE … ADD COLUMN IF NOT EXISTS` (`integer→INT64`, `number→FLOAT64`, `boolean→BOOL`, `string→STRING(MAX)`, `object→JSON`), always nullable.
- **Nullability relaxations** — the column is re-emitted at its current type without `NOT NULL`.
- **Base-type widenings (e.g. INT64→FLOAT64) are not supported by Spanner.** The sink returns a typed error advising `allow_type_widening: false`, which makes the drift policy classify the change `incompatible` and route it via `on_incompatible` (`fail` or `quarantine`).

DDL runs as a Spanner long-running operation, bounded by `ddl_timeout_secs`.

## Emulator

Point the sink at the [Cloud Spanner emulator](https://cloud.google.com/spanner/docs/emulator) (`gcr.io/cloud-spanner-emulator/emulator`, gRPC port 9010) with `emulator_host: localhost:9010`. Credentials are ignored against the emulator. The crate's integration tests bootstrap instance + database programmatically through the admin API.


## Auto-create (`create_table`)

`create_table` (**default `true`**, #580) creates the target table from the
first written page's inferred columns when it does not exist — a first-ever
sync cannot assume the destination is already there. Every inferred column is
created **nullable**: a column present in page 1 is not required forever, and a
`NOT NULL` inferred from one page fails page 2 the first time a record omits
the field (narrowing later is the `schema:` drift policy's job). Every auto-created column is **`STRING(MAX)`** (key columns `STRING(MAX) NOT NULL`): numbers and booleans are stored as their text, so define the table yourself and set `create_table: false` for typed columns. The sink reports `STRING` and `JSON` columns as accepting any JSON value, so a `schema:` drift policy does not flag numeric fields against them. The DDL is `CREATE TABLE IF NOT EXISTS`, so concurrent first writers do not race. Spanner requires a primary key, so auto-create needs `key:`; without one a missing table errors naming that requirement rather than inventing a key column. `faucet doctor` skips (does not fail) the schema probe for a table that will be created on first write, and fails it when a missing table has no `key:` to be created with.

Set `create_table: false` to require a pre-existing target; a missing one then
fails fast with the same error every table sink raises, naming both ways out.

## Declared column types

When the run's source declares its column types (a SQL query source, #955 — see [Declared column types](../../../docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types)), a table this sink creates types each declared column from the declaration instead of from the first page: `INT64`, `FLOAT64`, `BOOL`, `NUMERIC` (at most 29 integer and 9 fractional digits), `DATE`, `TIMESTAMP` (with a zone), `BYTES(MAX)`, `JSON`; anything else stays `STRING(MAX)`. A declared column whose first-page values do not fit its type keeps the inferred type; an existing table is never retyped. With a complete declaration a run that writes nothing creates the empty, typed table.

## Batch atomicity

What a failed write leaves behind (#737): **best-effort** — mutations commit in 60,000-cell chunks. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Declares write modes `append` / `upsert` / `delete`, idempotent writes (exactly-once), keyed upsert, scoped cleanup and schema evolution (`schema_report: reported`); a `write_mode: upsert|delete` config with a `key` dedups by key. `faucet list --json` prints these declared capabilities.

## Timeouts, cancellation and retries

Every read, commit and DDL operation runs through the pipeline's
`CallContext` (#880): each is made once (the client's own `ABORTED` retry inside a
read-write transaction is unchanged), any caller deadline ends it, and each is
metered as a round trip (`metadata`, `commit`, `ddl`, `query`).
`ddl_timeout_secs` still bounds a schema change.

## How it is built

The sink runs on the family-neutral sink driver (RFC 0014): `SpannerDriver`
implements `faucet_core::driver::SinkDriver` (`Insert` / `InsertOrUpdate` /
`Delete` mutations, chunked by the commit cell budget, with per-row key
failures) plus the lifecycle groups — `CommitTokenDriver` (the page and its
`faucet_commit_token` row in one read-write transaction), `SchemaDriver`
(`INFORMATION_SCHEMA` reads and additive DDL) and `CleanupDriver` (scoped
read-then-delete in one transaction). `SpannerSink` wraps it in a
`DriverSink`, which derives every capability from those groups and serves the
write paths with row accounting. Every read, commit and DDL operation is a
call through the run's call context with the same op labels as before. The
public type and config are unchanged.

## Caller configs under `faucet serve`

A config submitted to `faucet serve` by a caller may not authenticate with the server's own identity unless the server runs with `--allow-host-credentials` (never for a tenant). For this connector, `auth` of type `application_default` (the default) uses the server's identity: name a service-account key (file or inline) instead. A config with `emulator_host` set uses none. The same check runs when the client is built. A caller's key (inline or in a file) must be a service-account key (`type: service_account`); `authorized_user` and `external_account` credentials are refused, and the key's `token_uri` must pass the server's URL rules (`--allow-url-host` / `--allow-url-scheme`, never a link-local or metadata address).

## License

MIT OR Apache-2.0

## Exactly-once watermark key

Under `delivery: exactly_once` the sink stores its commit token under the pipeline scope **qualified by the destination**: the sink's `dataset_uri()` text, with credentials redacted (so rotating a password changes nothing). Two destinations that share a pipeline scope therefore never share a watermark.

- **Changing the destination text starts a new key.** Editing the host, database, schema or table spelling in the sink config makes the next run look under a new key. With no earlier row it resumes from the state store's position; a page the sink had committed but the state store had not yet recorded can then be written once more (a duplicate, never a skipped page).
- **A watermark from an earlier release** (stored under the bare scope) is read once on resume and is never deleted. At or below the state store's position it is ignored. Exactly one page ahead of it (the crash window), it is copied into the qualified key when the sink destination is static, and refused when the destination contains run-time tokens or `params:`. More than one page ahead it is refused whatever the destination, with a message naming both positions: restore the state store, or remove the legacy token row. A run is never resumed silently past pages this sink did not write.
- `faucet state reset --rewind-token` and run rollback clear the legacy row together with the qualified one.

## Generated columns and commit size

- A `GENERATED ALWAYS AS (...) STORED` column is never written: a record carrying its value is accepted and the value dropped with a warning (once per column). Generated columns stay in the reported schema, so a source that carries them causes no `ADD COLUMN`.
- Append and upsert commits close a chunk at 50 MiB of estimated value bytes (as well as the row and 60,000-cell limits); a row larger than that ships alone.
- An exactly-once page commits atomically with its token and cannot be split: it is refused with a non-retriable error (naming the limit and the source `batch_size` to lower) only when it certainly cannot fit one Spanner commit: more than 80,000 mutated cells or about 95 MiB estimated.
