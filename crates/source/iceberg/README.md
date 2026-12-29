# faucet-source-iceberg

Apache **Iceberg** source for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Reads an Iceberg table through the same catalogs the [Iceberg sink](https://crates.io/crates/faucet-sink-iceberg) writes to (REST, AWS Glue, SQL-backed, Hive Metastore), scanning data files with [`iceberg-rust`](https://crates.io/crates/iceberg) into Arrow batches — with column projection, a pushed-down row filter, time travel, and **incremental reads between snapshots**.

Reach for it to move lakehouse data *out* of Iceberg — into a warehouse, a service database, a search index — or to treat an append-only Iceberg table as a change feed without extra infrastructure.

## Highlights

- **Projection** — `columns` reads only the listed columns.
- **Predicate pushdown** — `filter` is typed against the table schema and pushed into the scan as an Iceberg expression, so non-matching data files and row groups are skipped and rows are filtered exactly.
- **Time travel** — read a pinned `snapshot_id`, or the snapshot that was current at `as_of_timestamp`. Each snapshot is read with its own schema.
- **Incremental snapshot reads** — `mode: incremental` reads only the data files added by `append` snapshots since the bookmarked snapshot, one bookmark per snapshot. `overwrite` / `delete` snapshots and rolled-back history are detected (`on_rewrite`), expired bookmarks too (`on_expired`).
- **Row-level deletes are never ignored** — Parquet position and equality delete files and format-v3 deletion vectors are applied during the scan. A delete file the reader cannot apply makes the source refuse the table rather than return deleted rows.
- **Columnar fast path** — with the `arrow` feature, an `iceberg → parquet` (or any Arrow-capable sink) chain moves `RecordBatch`es end to end with no per-row `Value`.
- **Discovery** — `faucet discover` lists every namespace and table with its schema and row count.
- **Sharding** — clustered runs split a table by data file (hash of the file path).

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `catalog` | `CatalogConfig` | — *(required)* | Catalog type + connection settings — identical to the sink's [catalog block](https://crates.io/crates/faucet-sink-iceberg#catalog-config). |
| `table` | string | — *(required)* | `namespace.table`; multi-level namespaces are dot-separated (`lake.analytics.events`). |
| `columns` | `[string]` | `[]` (all) | Projection. |
| `filter` | string | none | Row filter pushed into the scan (grammar below). |
| `snapshot_id` | int | none | Time travel to this snapshot. `mode: full` only; exclusive with `as_of_timestamp`. |
| `as_of_timestamp` | string | none | Time travel to the snapshot current at this RFC 3339 instant. `mode: full` only. |
| `batch_size` | int | `1000` | Rows per page (Arrow batch size). `0` emits one page per snapshot read. |
| `concurrency` | int | `4` | Data files read concurrently (must be > 0). |
| `mode` | `full` \| `incremental` | `full` | `full` re-reads the table each run; `incremental` reads only appended data since the bookmark. |
| `on_rewrite` | `fail` \| `full_refresh` | `fail` | Incremental: an `overwrite` / `delete` snapshot since the bookmark, or a bookmark that is no longer an ancestor of the current snapshot. |
| `on_expired` | `fail` \| `full_refresh` | `fail` | Incremental: the bookmarked snapshot (or one after it) was expired from the metadata. |
| `credential_refresh_secs` | int | `300` | With vended storage credentials: take fresh ones during a read once they are this old (see [Vended credentials](#vended-credentials)). `0` takes them before every data file, one file at a time. |

`full_refresh` re-reads the current snapshot in full and moves the bookmark to it; rows already delivered are delivered again, so pair it with an upsert or overwrite sink.

### Filter grammar

```text
expr      := term ("or" term)*
term      := unary ("and" unary)*
unary     := "not" unary | "(" expr ")" | predicate
predicate := column ("=" | "==" | "!=" | "<>" | "<" | "<=" | ">" | ">=") literal
           | column ["not"] "in" "(" literal ("," literal)* ")"
           | column "is" ["not"] "null"
           | column ["not"] "starts_with" 'string'
literal   := integer | decimal | 'string' | "string" | true | false
```

Keywords are case-insensitive. Column names may be dot paths into structs (`address.city`) or back-quoted (`` `order id` ``). Literals are typed against the column: integers widen to `long` / `float` / `double` / `decimal` (rescaled, never rounded); an unquoted number a double cannot hold exactly (`12345678901234567.89`) is refused, so quote high-precision decimals (`amount = '12345678901234567.89'`) — a quoted number also compares with a `float` / `double` column; dates, times, timestamps and UUIDs are written as strings (`dt = '2026-01-31'`, `ts >= '2026-01-31T00:00:00'`, `tz < '2026-01-31T00:00:00Z'`), and an integer compared with a timestamp column means epoch microseconds. A literal that cannot represent the column type (`int_col = 1.5`, a `decimal(10,2)` compared with `1.234`) is a config error, never a silent mismatch. An expression may nest (`not`, parentheses) and chain (`and` / `or`) at most 256 levels deep; write long value lists as `in (…)`.

```yaml
filter: "status = 'active' and (amount >= 10.5 or vip is not null) and region in ('eu', 'us')"
```

## Record shape

Rows come out with every column present (a null is `null`); a `decimal` column keeps every digit as a string, a non-finite float is a `null` counted in the run summary (`non_finite`), a `uuid` column (also inside a struct, list or map) is hyphenated UUID text on both the row and the columnar path, and a binary or `fixed` column is base64. A `variant` column (format v3) cannot be read yet (see [Variant columns](#variant-columns)); `discover()` reports it as `{"type": "object"}`. `discover()` reports the same shapes: a decimal column as `{"type": "string", "format": "decimal"}` and a float column as `["number", "string"]`, so a contract or drift baseline built from it accepts real rows.

## Incremental reads

The bookmark is the last processed snapshot id (`{"snapshot_id": 123}`), persisted under the state key `iceberg:<namespace>.<table>`:

1. **First run** (no bookmark): the current snapshot is read in full; the bookmark becomes its id.
2. **Later runs**: the snapshots between the bookmark and the current snapshot are walked through their parents. Each `append` snapshot's added data files are read — as of that snapshot — and its id is bookmarked once its rows are written. `replace` snapshots (compaction) change no data and are skipped.
3. A run with nothing new moves the bookmark forward without reading anything.

An `overwrite` / `delete` snapshot means rows changed that an append-only read would miss: the run fails (`on_rewrite: fail`) or re-reads the table (`full_refresh`). A bookmark that has been expired — or an intermediate snapshot that has — cannot be resolved to a set of appended files, so `on_expired` applies. Time travel and incremental mode are mutually exclusive.

```yaml
version: 1
name: lake-export
pipeline:
  source:
    type: iceberg
    config:
      catalog: { type: rest, uri: "http://localhost:8181", warehouse: "s3://warehouse/" }
      table: analytics.events
      columns: [id, ts, user_id, amount]
      filter: "amount > 0"
      mode: incremental
      on_rewrite: full_refresh
  sink:
    type: file
    config: { path: ./events.jsonl, if_exists: append }
  state:
    type: file
    config: { path: ./state }
```

## Time travel

```yaml
source:
  type: iceberg
  config:
    catalog: { type: glue, warehouse: "s3://lake/warehouse" }
    table: lake.orders
    as_of_timestamp: "2026-06-30T23:59:59Z"   # or: snapshot_id: 5872839458372
```

`as_of_timestamp` resolves the snapshot that was current at the instant, from the table's snapshot log (the newest log entry at or before it, as Spark and Trino do), so a rollback or branch reset is honoured: a snapshot that was current but is no longer an ancestor of the current one is still what that instant reads. A table with an empty snapshot log falls back to the ancestry of the current snapshot. A snapshot that has been expired is an error naming it.

## Row-level deletes

iceberg-rust applies Parquet **position** and **equality** delete files and format-v3 **deletion vectors** (a position-delete blob in a Puffin file) during the scan, so deleted rows never reach the sink. Tables written by engines that use deletion vectors for row-level deletes (format v3) are read, including a table upgraded from v2 that holds both kinds.

Before reading, the source checks every delete file attached to each data file by its declared format, and refuses the read, naming both files, when it is:

- in another format than Parquet or Puffin (an Avro or ORC delete file);
- a Puffin file that is not a position delete, or that lacks its blob offset, blob size or data file;
- an equality delete without equality field ids;
- a data file listed as a delete file.

A deletion vector is matched to its data file by the exact path text, as in the Java reader: a writer that spells the same file two ways (`s3://` and `s3a://`) would not have its vector applied.

## Variant columns

The reader cannot decode a format-v3 `variant` column yet (iceberg-rust 0.11 refuses it). A read that would include one, at the top level or inside a struct, list or map, is refused before the first page, and by `faucet doctor`, with the columns named:

```text
iceberg: column(s) ["payload"] hold a `variant`, which the reader cannot decode yet; nothing was read. Set `columns` to the columns to read without them (readable: ["id", "name"])
```

List the other columns in `columns` and the table reads, with its deletes and filter applied. An incremental run checks the schema of every snapshot it will read before it emits anything.

## Sharding and discovery

`enumerate_shards(n)` plans `n` hash shards; each worker keeps the data files whose path hashes to its shard, so the shards partition the table's files exactly (incremental reads shard the same way). `discover()` walks every namespace (recursively where the catalog supports nested namespaces; a REST catalog that rejects the `parent` filter with 400, 405 or 501 is treated as having none, and a namespace dropped while it is listed is skipped) and returns one descriptor per table: `name` `namespace.table`, a JSON Schema derived from the Iceberg schema, the current snapshot's `total-records` as the row estimate, and `config_patch: { table: <namespace.table> }`.

## Preflight (`faucet doctor`)

`check()` loads table metadata and validates the selected snapshots, projection, and filter using the same snapshot planner and scan schemas as a read. An invalid or expired snapshot selection fails the table probe. For an empty unpinned table, the probe validates against the current schema. The table probe does not read manifests or data files. A second `storage` probe checks the table's storage with the credentials reads will use (see [Vended credentials](#vended-credentials)).

## Vended credentials

On a REST catalog that vends storage credentials (the sink's [Vended credentials](https://crates.io/crates/faucet-sink-iceberg#vended-credentials) section has the config, including `catalog.access_delegation: vended_credentials`), the source reads with the credentials the catalog returns with the table. Before the first page of each source instance it checks the table's storage once (a `HEAD` of the current metadata file, S3 and GCS table locations): no storage credentials at all, or static `s3.access-key-id` / `s3.secret-access-key` in `catalog.properties` together with a vended session token the store refuses, fail the read before any page with a message naming the fix; any other probe failure is a warning.

### Long reads take fresh credentials

Vended credentials expire, usually after about an hour. During a read the source takes fresh ones by loading the table again and keeping only its storage settings: the snapshot, the planned data files and the schema of the read stay what they were, so a catalog that lags behind cannot change them.

- **When.** Once the credentials are `credential_refresh_secs` old (default 300), or sooner when the catalog sent an expiry with them (`s3.session-token-expires-at-ms` and the matching keys of the other stores) that is less than 5 minutes away. Two attempts are at least 30 seconds apart. Credentials you wrote in `catalog.properties` yourself are never refreshed.
- **How.** The data files already being read finish on the credentials they started with; the following files use the new ones. So the credentials must live longer than `credential_refresh_secs` plus the time the files in flight take (up to about twice `concurrency` files are open at once). A single data file that takes longer to read than the credentials live still fails.
- **A refresh that fails** (catalog down, slow, or no answer within 30 seconds) is logged as a warning; the read goes on with the current credentials and tries again 30 seconds later. It fails only if the store then refuses them.
- **A table dropped or replaced during the read** fails the read with a message naming the table.
- **Cost.** One catalog `GET` per refresh (round-trip op `load`). After a refresh the next files load their delete files and manifests again.
- `credential_refresh_secs: 0` takes fresh credentials before every data file and reads one file at a time: for tests and diagnosis.

Not covered: a catalog that sends credentials only in the `storage-credentials` list of its load response (iceberg-rust 0.11 reads the `config` map only), and S3 remote signing.

## Library usage

```rust,ignore
use faucet_core::Source;
use faucet_source_iceberg::{IcebergSource, IcebergSourceConfig};

let config: IcebergSourceConfig = serde_json::from_value(serde_json::json!({
    "catalog": { "type": "rest", "uri": "http://localhost:8181" },
    "table": "analytics.events",
    "filter": "id > 100",
}))?;
let source = IcebergSource::new(config).await?;
let rows = source.fetch_all().await?;
```

`IcebergSource::with_catalog(config, catalog)` reuses an already-connected `Arc<dyn iceberg::Catalog>`.

## Lineage dataset URI

`iceberg://<catalog_type>/<namespace>.<table>` — the same URI the Iceberg sink reports, so a sink → source hop joins up in lineage.

## Feature flags

| Feature | Default? | Enables |
|---|---|---|
| `catalog-rest` | **yes** | REST catalog |
| `catalog-glue` | no | AWS Glue catalog (+ `storage-opendal`) |
| `catalog-sql` | no | SQL-backed catalog (+ `storage-opendal`) |
| `catalog-hms` | no | Hive Metastore catalog (+ `storage-opendal`) |
| `storage-opendal` | no (auto) | OpenDAL S3 / GCS / local warehouse storage (auto-enabled by every catalog feature) |
| `arrow` | no | Columnar fast path (`supports_columnar` / `stream_batches`) |

The catalog features forward to [`faucet-common-iceberg`](https://crates.io/crates/faucet-common-iceberg), the same crate the sink uses, so both connectors gate catalogs identically.

**Hive Metastore:** `uri` is `thrift://host:port` (or bare `host:port`). iceberg-rust's HMS client calls `get_table`, which Hive 4 removed, so it needs a **Hive 3.x** metastore. A table's location follows its database's, so tables created through faucet land under the metastore's `hive.metastore.warehouse.dir` (point it at the bucket, e.g. `s3a://lake/warehouse`); `catalog.warehouse` only selects the storage scheme. The sink writes HMS tables too.

## Capabilities

Declares `discover` and `shardable` (hash of data-file path), plus columnar (Arrow) output when built with the `arrow` feature. `faucet list --json` prints these declared capabilities.

## Timeouts, cancellation and retries

Catalog calls, scan planning and every batch read run through the pipeline's
`CallContext` (#880): the run's cancel token stops a stalled call, any caller
deadline ends it, and catalog and planning calls are metered as round trips
(`load`, `plan`, `list`, `catalog`, and `probe` for the storage check). The catalog client's and file IO's own
timeouts and retry are unchanged.

## Caller configs under `faucet serve`

A config submitted to `faucet serve` by a caller may not authenticate with the server's own identity unless the server runs with `--allow-host-credentials` (never for a tenant):

- `catalog.properties` with `client.assume-role.arn` is refused;
- a `glue` catalog needs `aws_access_key_id` and `aws_secret_access_key`, no `profile_name`, and a `region_name` (or `AWS_REGION` on the server);
- a `glue`, `sql` or `hms` catalog with an `s3://` warehouse needs `s3.access-key-id` and `s3.secret-access-key` (or `s3.allow-anonymous`; a `glue` catalog's `aws_access_key_id` / `aws_secret_access_key` also count, since Glue hands them to storage), a `gs://` one `gcs.credentials-json` or `gcs.oauth2.token`.

For a caller's run the storage only signs with the S3 keys in the properties — after the REST catalog's overrides and the table's vended config are merged, so vended credentials still work — and the GCS backend's environment and VM-metadata lookups are turned off.

## License

MIT OR Apache-2.0.
