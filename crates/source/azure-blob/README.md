# faucet-source-azure-blob

Azure Blob Storage / ADLS Gen2 **source** connector for the
[`faucet-stream`](https://crates.io/crates/faucet-stream) ecosystem.

Lists and reads objects from an Azure blob container (or ADLS Gen2 filesystem)
and emits them as JSON records. Built on
[`object_store`](https://crates.io/crates/object_store)'s Azure backend, so both
classic Blob and ADLS Gen2 hierarchical namespaces are supported through one
code path.

## Config

Connection fields come from `faucet-common-azure` and are set at the top level:

| Field | Type | Notes |
|---|---|---|
| `container` | string | **Required.** Blob container / ADLS filesystem. |
| `account` | string | Storage-account name (optional with a connection string / emulator). |
| `auth` | `{ type, config }` | `account_key` / `sas_token` / `connection_string` / `managed_identity` / `service_principal` / `default`. With any explicit `auth`, `AZURE_*` credential variables in the environment are ignored (only `default` uses the environment's credential chain). A `connection_string` honours `EndpointSuffix`, `DefaultEndpointsProtocol` and `UseDevelopmentStorage=true`. A `service_principal` (`client_id`, `client_secret`, `tenant_id`) takes an optional `authority_host` for a sovereign or private cloud (`https://login.microsoftonline.us`); unset, `AZURE_AUTHORITY_HOST` applies, else the public cloud. |
| `endpoint` | string | Custom blob endpoint (emulator / sovereign cloud). |
| `allow_http` | bool | Permit plaintext HTTP (Azurite). |
| `use_emulator` | bool | Target the Azurite emulator. |
| `timeout_secs` | int | Seconds one request, body included, may take. Unset (default) = no limit, so a long body read paced by the pipeline is not cut off. |
| `connect_timeout_secs` | int | Seconds to wait for a connection (default `10`). |
| `max_retries` | int | Retries of a failed request, including resuming an interrupted body read (default `10`). |
| `retry_timeout_secs` | int | Seconds after a request first went out during which it may still be retried or resumed (default `600`); keep it within the credential's lifetime. |

Source-specific fields:

| Field | Type | Default | Notes |
|---|---|---|---|
| `prefix` | string | — | Object-name prefix filter, applied server-side (`prefix=` on List Blobs: one request per page of matching blobs, whatever the directory holds). Ignored when `object_keys` is set. |
| `object_keys` | list | — | Explicit object names; skips listing. |
| `file_format` | enum | `json_lines` | `json_lines` / `json_array` / `raw_text` / `csv` / `xml` / `xlsx`. |
| `include` | string | *(unset)* | Glob over the whole object key selecting what to read (e.g. `exports/*.parquet`). Without it, zero-byte folder markers and keys with a `_`- or `.`-prefixed segment below the prefix (`_SUCCESS`, `_temporary/…`, `.crc`) are skipped; with it, exactly the matching keys are read. |
| `max_objects` | int | — | Hard cap on objects read. Zero skips listing and reads no objects. |
| `max_object_bytes` | int | `2147483648` | Largest object, once decompressed, that a whole-object format (JSON array, raw text, CSV, XML, Excel, Avro, ORC, buffered Parquet) may reach; a larger one fails the run instead of exhausting memory. It also bounds one line of a streamed JSON Lines object, so an object with no newline fails the same way, and one byte range of a streamed Parquet object. |
| `max_decoded_bytes` | int | 64 × `max_object_bytes`, at most 16 GiB | Decoded-size limit for Avro, ORC and Excel. See [Avro and ORC](#avro-and-orc-719) for the units on row and Arrow paths. Excel checks workbook parts and shared strings. |
| `concurrency` | int | `10` | Max concurrent object reads, on the streaming path as well as the batch one. The streaming prefetch is ordered, so records stay in listing order; `0` is clamped to 1. For `json_lines` it overlaps only the request setup (peak memory stays `O(batch_size)`); for `json_array` / `raw_text` up to `concurrency` whole bodies are resident. |
| `batch_size` | int | `1000` | Records per `StreamPage`; `0` = one page per object. |
| `verify_length` | bool | `true` | Verify each object's byte count against the `size` Azure reports; a short (truncated) or over-long transfer fails with `FaucetError::Source`. See [Read-integrity verification](#read-integrity-verification). |
| `verify_checksum` | bool | `false` | **Not supported on Azure Blob** — `true` is rejected at config load. See [Read-integrity verification](#read-integrity-verification). |
| `compression` | enum | `auto` | `auto` / `gzip` / `zstd` (requires the `compression` feature). |

## Faucet sinks' unfinished output

A listing skips what a faucet file sink writing to the same prefix has not
finished: scratch objects (`*.faucet-tmp`, `*.faucet-tmp-body`, `-old`,
`-seal`, `-prev`, `-upload-<id>`) and everything inside the
`.faucet-overwrite-*` swap area of an overwrite run that has not committed
(also left behind by a crashed run). Discovery skips them too.

## Read-integrity verification

A transfer that terminates early but *cleanly* — a truncated body that still
yields EOF — would otherwise be parsed and emitted as a complete object: silent
data loss with a green run. To prevent it, every object body is read through
[`faucet_core::VerifyingReader`], which counts the raw bytes and validates them
at EOF.

- **Length** (`verify_length`, default `true`) — compares the bytes read against
  the `size` the store reports for the blob and fails the read on any mismatch.
  The check is cheap (a counter over a body that is read anyway) and wraps the
  **raw** stream, below any decompression, so it covers the *stored* bytes. It is
  skipped, with a debug log, for a blob served with a non-empty
  `Content-Encoding` (a store may transcode it on read, so the received byte
  count need not match the stored size).
- **Checksum** (`verify_checksum`) — **unsupported here.** Azure Blob does not
  expose a body checksum (`Content-MD5`) through the `object_store` read API this
  connector uses, so rather than accept a switch it cannot honour, the source
  **rejects `verify_checksum: true`** at config load with a typed
  `FaucetError::Config`. The `verify_length` guard above still applies. The S3
  and GCS sources, whose stores do advertise a checksum, support the field.

Both keys are named and behave identically across the S3, GCS, and Azure Blob
sources.

## File formats (#604)

- **`json_lines`** — one JSON record per line; streamed line-by-line (bounded memory).
- **`json_array`** — the whole object is a JSON array; buffered then chunked.
- **`raw_text`** — each object becomes one record `{ "key", "content" }`.
- **`csv` / `xml` / `xlsx`** — decoded through `faucet_core::file_format` (below); buffered then chunked.
- **`parquet`** — Apache Parquet, read over byte ranges one row group at a time; see [Parquet](#parquet-777).

Beyond JSON Lines, JSON array and raw text, this source reads **CSV**, **XML**
and **Excel** through `faucet_core::file_format`, so the records it produces
match what every other file connector produces for the same bytes.

```yaml
source:
  type: azure-blob
  config:
    container: exports
    file_format: xlsx
    excel: { sheet: "Q3", header_row: 0 }
```

| Option block | Applies to | Fields |
|---|---|---|
| `csv` | `csv` | `delimiter` (one byte; `"\t"` for tabs), `has_headers` (default `true`; `false` names fields `column_0`, `column_1`, …) |
| `xml` | `xml` | `record_element` (the repeated element that delimits a record) |
| `excel` | `xlsx` | `sheet` (name, or an index as a string; default first), `header_row` (0-based) |

Enable with `--features file-formats` (or one of `file-format-csv` /
`file-format-xml` / `file-format-excel`), so a build that reads CSV does not
link an Excel reader. Format composes with `compression`.

**Memory:** these three are read **whole** and decoded before their records are
chunked into pages — a workbook is a zip container whose directory sits at the
end, and an XML document is a tree. `csv` and `xml` are text formats: every
value comes back a string. See the
[file-formats cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/file-formats/).

## Avro and ORC (#719)

`file_format: avro` reads Avro Object Container Files. Every blob is resolved
against one reader schema: `avro.schema` when set, else the first blob's
writer schema. A blob that cannot be resolved against it fails the run with
an error naming both. Logical types are mapped explicitly: `decimal` becomes
an exact string on the row path and `Decimal128` on the columnar path, and
`date` / `timestamp-*` / `uuid` likewise.

`file_format: orc` reads ORC (read-only; there is no ORC sink), projected by
`orc.columns`. The whole blob is fetched first, because the footer is at the
end, and then decoded stripe by stripe. Every blob must share one schema.

Avro and ORC decode in listing order. The source finishes fetching each object
before decoding it. A two-slot queue holds decoded chunks during streaming, so
a decode error can follow previously emitted rows or Arrow batches from the
same object. Row streams enforce `max_decoded_bytes` on each decoder chunk
and each assembled page, including pages that span objects. A page that
crosses the limit fails before it is emitted. Buffered row reads and row
streams with `batch_size: 0` apply the limit to the whole object. Avro checks
decoded records before Arrow conversion. ORC checks the projected Arrow
buffers of each batch. With `batch_size: 0`, Avro Arrow reads use one batch per
object and ORC Arrow reads use the decoder's natural batches. ORC can
allocate stripe buffers before checking decoded output.

```yaml
file_format: avro
avro:
  schema: { type: record, name: order, fields: [ { name: id, type: long } ] }   # optional
# or
file_format: orc
orc:
  columns: [id, amount]
```

Both decode straight to Arrow, so with the `arrow` feature they take the
columnar path (`avro → parquet` never builds JSON rows). Enable with
`file-format-avro` / `file-format-orc` (ORC turns on `arrow`), or with
`file-formats`. Details: the
[file-formats cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/file-formats/#avro).

## Parquet (#777)

`file_format: parquet` (the `arrow` feature) reads Apache Parquet blobs over
byte ranges (#783): the footer locates every row group, so each blob is decoded
one row group at a time into Arrow batches of at most `batch_size` rows and is
never buffered whole. Peak memory is one row group plus one batch, not the
blob — a 213 MiB blob streams in under 10 MiB on the row path and the columnar
path alike. A blob whose resolved `compression` is a codec is not randomly
addressable, so it is the one case still fetched whole and decoded on a
blocking thread. A short range read is an error naming the blob, never a
truncated decode, and every range read carries the blob's ETag (as the first
metadata read saw it) as an `If-Match` precondition, so a blob overwritten
mid-read fails the run instead of decoding a splice of two versions.

`parquet.columns` projects top-level columns before any row group is read, so
unread columns are never transferred; an empty list is refused at
construction, and a name a blob does not have fails the run naming the blob
and its columns. With `arrow` the format joins the columnar path, where every
blob in the listing must share the first blob's schema; while one blob's row
groups decode, the next `concurrency` blobs' footers are fetched ahead.

```yaml
file_format: parquet
parquet:
  columns: [id, amount]
```

## Example

```yaml
pipeline:
  source:
    type: azure-blob
    config:
      container: raw
      account: mystorageacct
      auth: { type: account_key, config: { account_key: "${env:AZURE_KEY}" } }
      prefix: events/2026/
      file_format: json_lines
```

## Lineage dataset URI

`az://<account>/<container>/<prefix>` — e.g. `az://prodeu/exports/orders/`, the same shape the Azure Blob sink names what it writes, so lineage and the catalog see one dataset when a pipeline reads another's output. The account comes from `account`, a connection string's `AccountName`, or `devstoreaccount1` for the emulator; without one the URI is `az://<container>/<prefix>`.

## Timeouts, cancellation and retries

Every Blob Storage request — listings, blob reads, each ranged Parquet read —
runs through the pipeline's `CallContext` (#880): the run's cancel token stops
an in-flight request, any caller deadline ends it, and each is metered as a
round trip (`list`, `head`, `get`). The blob body is read under the same
context, so a body that stops arriving mid-stream ends at the deadline or on
cancel too. The store client's own timeouts and retry are unchanged.

## Caller configs under `faucet serve`

A config submitted to `faucet serve` by a caller may not authenticate with the server's own identity unless the server runs with `--allow-host-credentials` (never for a tenant). For this connector, `auth` of type `default` (the default, unless `use_emulator` is set) or `managed_identity`, and a `connection_string` with neither `AccountKey`, `SharedAccessSignature` nor `UseDevelopmentStorage=true`, use the server's identity: use `account_key`, `sas_token`, `service_principal` or a keyed connection string. The same check runs when the store is built.

## License

MIT

## Capabilities

Columnar (with `arrow`) for `file_format: parquet`, and for `avro` / `orc` with their format features. Not shardable, discoverable or exactly-once. `faucet list --json` prints the declaration.
