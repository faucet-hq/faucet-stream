# faucet-source-delta

Apache **Delta Lake** source for the [`faucet-stream`](https://crates.io/crates/faucet-stream)
ecosystem. Streams the rows of a Delta table on the local filesystem or cloud
object storage (S3 / Azure / GCS) via the Rust
[`deltalake`](https://crates.io/crates/deltalake) crate (delta-rs) — reading the
same open table format **Databricks** (and Spark, Trino, DuckDB, Microsoft
Fabric) write.

## Highlights

- **Bounded streaming** — the active file set is read from the Delta log and
  each parquet data file is streamed through the async Arrow reader; memory
  stays at one `batch_size`, no whole-table buffering, no datafusion.
- **Time travel** — read a pinned `version` or as-of `timestamp`. Timestamp selection uses the configured store's commit file modification times at millisecond precision. Requests before retained history fail. On histories with nondecreasing modification times, tied commits resolve to the highest version. Use a pinned version when storage modification times do not preserve commit order.
- **Projection pushdown** — `columns` limits the columns read.
- **Partition-aware** — partition-column values are read from each add
  action's `partitionValues` in the log (authoritative, whatever the file path
  looks like) and merged into every row, typed against the table schema and rendered like a
  data column of the same type (timestamps RFC 3339, decimals at the column's
  scale, binary as base64).
- **Column mapping is refused** — a table with `delta.columnMapping.mode` set
  stores physical column names in its data files, which this source does not
  translate, so it fails the read instead of emitting `col-<uuid>` keys.
- **Deletion vectors are refused** — a table whose active files carry deletion
  vectors (Delta 3.x `DELETE` / `UPDATE` / `MERGE` with
  `delta.enableDeletionVectors`) fails the read naming the first such file,
  because reading those files whole would return deleted rows. Purge them
  (`REORG TABLE … APPLY (PURGE)`) or disable the table property first.

## Record shape

Every column is present in every row (a null is `null`); a decimal keeps every digit as a string.

Rows carry the table's schema, not each file's: a column added to the table after a file was written (`ALTER TABLE … ADD COLUMNS`) is `null` in that file's rows, a column a file stores at a narrower or zone-less physical type reads as the table's type (a timestamp as UTC, `…Z`), and partition values are decoded to their column's type. A file column that cannot be cast to the table's type, or a partition value its column cannot hold, fails the read naming the column and the file. The row and columnar paths give the same rows. Nested structs match by field name, including structs inside arrays and maps. A literal `__HIVE_DEFAULT_PARTITION__` stays a string in a string partition and fails typed conversion for incompatible columns. Empty partition values decode as null as specified by the Delta protocol. Binary partitions decode the complete Delta byte-escape form to bytes before base64 rendering. A binary value beginning with a byte escape uses that convention throughout.

## Configuration

| Field | Type | Default | Notes |
|---|---|---|---|
| `table_uri` | string | — (required) | `file:///…`, a bare local path, `s3://…`, `abfss://…`, `gs://…` |
| `credentials` | tagged enum | `{ type: default }` | `default` / `aws` / `azure` / `gcp` |
| `storage_options` | map | `{}` | Passed verbatim to delta-rs; explicit keys win over `credentials` |
| `version` | int? | — | Time travel: read as of this version (mutually exclusive with `timestamp`) |
| `timestamp` | string? | — | Time travel: read as of this RFC 3339 timestamp using retained commit modification times |
| `columns` | string[] | `[]` (all) | Projection pushdown over top-level columns (a struct / list / map column is one name). A name the table does not have is a config error; a column a given file lacks reads as `null`. |
| `batch_size` | int | `1000` | Rows per page; `0` = one page per data file, whatever its row groups |

Cloud backends require the matching crate feature: `s3`, `azure`, `gcs`.
`s3://` commits use S3 conditional writes (no locking provider), so an
S3-compatible store must support `If-None-Match` (MinIO does). For an S3-alike,
set `endpoint_url` (and `allow_http` for plain HTTP) in the `aws` credentials;
against Azurite (3.37.0 or later, which honours the `startFrom` listing offset
the Delta log relies on) set `storage_options.azure_storage_endpoint` to
`http://<host>:<port>/devstoreaccount1` and `azure_allow_http: "true"`.
Data files are opened with the size their add action records, so the Parquet
footer is read with a bounded range request; Azure Blob Storage refuses the
suffix range a size-less read sends (#967).

The **`arrow`** feature opts this source into the columnar fast path (#375): when
the sink is also Arrow-capable (e.g. `faucet-sink-parquet` /
`faucet-sink-delta`), it emits Arrow `RecordBatch` pages directly (Hive
partition columns re-appended as constant columns) with no `serde_json::Value`
materialization. Every batch carries the table's schema — its columns in table
order (only the `columns` requested, when set), a column a file predates
(`ALTER TABLE … ADD COLUMNS`) as nulls, and a column a file stores at a
narrower physical type cast to the table's type — so a sink sees one schema for
the whole run, exactly as on the row path.

```yaml
pipeline:
  source:
    type: delta
    config:
      table_uri: s3://lake/events
      credentials: { type: aws, config: { region: us-east-1 } }
      version: 42
      columns: ["id", "ts", "region"]
```

License: MIT OR Apache-2.0.

## Capabilities

Declares columnar (Arrow) output when built with the `arrow` feature. No discovery, sharding or exactly-once replay. `faucet list --json` prints these declared capabilities.

## Timeouts, cancellation and retries

The table open, the file listing and every data-file read run through the
pipeline's `CallContext` (#880): the run's cancel token stops a stalled read,
any caller deadline ends it, and the open, listing and file opens are metered
as round trips (`open`, `plan`, `get`). The object store's own timeouts and
retry are unchanged.

## Caller configs under `faucet serve`

A config submitted to `faucet serve` by a caller may not authenticate with the server's own identity unless the server runs with `--allow-host-credentials` (never for a tenant). The effective storage options (typed `credentials`, then `storage_options`) are checked:

- no credential of the table's store (an S3 key id without its secret counts as none) uses the server's default chain: name keys;
- a key naming a role, profile, metadata endpoint or workload identity (`AWS_IAM_ROLE_ARN`, `aws_profile`, `azure_federated_token_file`, …) uses it even beside static keys.

The table's object store is then built from those options alone: nothing is filled in from the server's environment (`AWS_SESSION_TOKEN`, `AZURE_STORAGE_ACCOUNT_KEY`, `GOOGLE_SERVICE_ACCOUNT`, …), as delta-rs does for an unchecked config.

Local tables use none. The same check runs when a table is opened or created.

## Validation

`timestamp` (time travel) must be an RFC 3339 instant and is checked when the config is validated.

## Overlapped file opens

`file_concurrency` (default `1`, `1` to `16`) opens that many data files ahead of the one being read (footer read and reader built). Only the open overlaps: rows are read strictly in file order, so output order, page boundaries and per-file error attribution equal the sequential read. Each file opened ahead holds its footer metadata; raise it for a table of many small files on a high-latency object store.
