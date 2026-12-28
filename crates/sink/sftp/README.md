# faucet-sink-sftp

SFTP sink connector for the [faucet-stream](https://crates.io/crates/faucet-stream)
ecosystem.

Writes records to an SFTP server as JSON Lines objects under a remote
directory. Append-only.

## Atomic writes

Each object is uploaded to a hidden temporary name beside its destination
(`<name>.faucet-tmp-upload-<id>`) and then **renamed** to its final name. A
consumer watching the directory therefore never observes a partially-written
file — a downstream reader either sees the complete object or does not see it
at all. The `posix-rename@openssh.com` extension makes replacement of an
existing file atomic. On a plain SFTP v3 server, a rename to an occupied
destination fails and preserves the existing file.
An upload a crashed run left under that name is removed when the next run of
the same output starts, and the file, s3, gcs, azure-blob and sftp sources
skip such names.

Only the server's typed "no such file" status counts as a missing file. Any
other failed stat, listing or remove (a permission error, a path that cannot
be traversed) fails the operation that needed it, so an overwrite commit
never mistakes an unreadable staging directory for an empty one (#783).

Uploads copy the local file in 1 MiB reads, so each SFTP `WRITE` carries a
full packet, and a directory created or seen once is not stat'ed again.

Connection, authentication, and host-key verification come from
[`faucet-common-sftp`](https://crates.io/crates/faucet-common-sftp).

## Configuration

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `host` | string | — | Server hostname or IP. |
| `port` | integer | `22` | Server port. |
| `username` | string | — | SSH username. |
| `type` / `config` | auth | — | `password` or `private_key` (see `faucet-common-sftp`). |
| `known_hosts` | policy | `{ mode: accept_new }` | Host-key verification policy. Wildcard host patterns and `@revoked` keys are honoured; a host trusted only through `@cert-authority` is refused (host certificates are not supported). |
| `connect_timeout_secs` | integer | `30` | Seconds the TCP connect, SSH handshake and authentication together may take, and then each SFTP channel's start; a server that accepts and stalls fails the run. |
| `keepalive_interval_secs` | integer | `15` | Seconds between SSH keepalives on a quiet connection; dropped after three unanswered. `0` disables them. |
| `path` | string | — | Remote directory prefix under which objects are written. |
| `format` | enum | `json_lines` | `json_lines` \| `json_array` \| `csv` \| `xml` \| `xlsx` — see [File formats](#file-formats-604). |
| `file_extension` | string | `.jsonl` | Extension for written objects. |
| `batch_size` | integer | `1000` | Records per file when `max_records_per_file` is unset (without `file_name`). `0` = no record cap: one file per `flush`; Parquet one per `write_batch`. |
| `concurrency` | integer | `4` | File uploads in flight over the SSH session: a closed file uploads in the background while the next is encoded. `flush` waits for every upload. |
| `max_listed_entries` | integer | `1000000` | Entries one directory listing may scan. The sink lists its output directory, for example to remove files of an earlier run or finish an interrupted overwrite; every entry the server sends counts, and a directory with more fails the call with an error naming this field. Must be at least 1. |

The sink opens the SSH connection lazily on the first write and reuses it. It
attempts to create the target directory on first connect (best-effort).

Listings run on a second SSH channel of the connection, opened at connect
when the server allows it. A server that allows one session per connection
(`MaxSessions 1`) refuses that channel, so listings there run on a second SSH
connection with the same credentials and host-key policy, opened on the first
listing and kept until the sink's connection closes. A server that also
refuses the second connection fails the call with an error naming both limits.
Every SFTP packet the server sends is limited to 1 MiB + 64 bytes; a longer
one closes the channel and fails the call with an error naming the limit.

## Example

```yaml
version: 1
pipeline:
  source:
    kind: stdout   # replace with a real source
    config: {}
  sink:
    kind: sftp
    config:
      host: sftp.example.com
      username: uploader
      type: private_key
      config:
        path: /home/uploader/.ssh/id_ed25519
      known_hosts:
        mode: strict
      path: /incoming/events
      file_extension: .jsonl
      batch_size: 0
```

Licensed under MIT OR Apache-2.0.

## Object rollover (`max_records_per_file` / `max_bytes_per_file`)

Records **accumulate across `write_batch` calls** and roll to a new object when
either cap is reached (#618). Before this, every upstream page became its own
object, so a small `batch_size` produced a swarm of tiny objects — the
small-files problem that dominates read time on a data lake, where per-object
overhead outweighs the bytes.

- `max_records_per_file` — record cap. When unset, `batch_size` still sizes
  objects, so an existing config keeps the object size it asked for; what
  changed is that a page *smaller* than the cap now joins the open object.
- `max_bytes_per_file` — byte cap, counted on the **uncompressed** body. Rows
  are a poor proxy for size (10k wide rows and 10k `{"id":1}` rows differ by
  orders of magnitude), and this is the axis that bounds buffered memory. A
  single record larger than the cap still gets its own object rather than
  being split or dropped.

With neither cap set the whole run lands in one object, closed at `flush` —
which the pipeline calls at every bookmark-carrying page and at the end, so
the remainder is always written before a bookmark advances.

Closed files upload in the background while the next one is encoded, up to
`concurrency` at a time; every `write_batch` waits for the uploads it started
(so a failed upload fails the page that wrote it) and `flush` waits for all of
them. `batch_size: 0` removes the record cap: one file per `flush`, and for
Parquet one file per `write_batch` call, so each page stays a self-contained
file.

## File formats (#604)

Beyond JSON Lines this sink writes **JSON array**, **CSV**, **XML** and
**Excel** through `faucet_core::file_format`, so what it writes is exactly what
the file *sources* can read back.

```yaml
sink:
  type: sftp
  config:
    host: files.example.com
    username: svc
    path: /incoming
    format: xml
    file_extension: .xml
    xml: { root_element: orders, record_element: order }
```

| Option block | Applies to | Fields |
|---|---|---|
| `csv` | `csv` | `delimiter` (one byte; `"\t"` for tabs), `has_headers` (default `true`) |
| `xml` | `xml` | `record_element`, `root_element` |
| `excel` | `xlsx` | `sheet` (worksheet name) |

Enable with `--features file-formats` (or one of `file-format-csv` /
`file-format-xml` / `file-format-excel`). Format composes with `compression`.

**Only `json_lines` can be built a record at a time.** Every other format has a
header, a document element, a container index or a pair of brackets, so its
records are buffered and encoded together at the rollover — bounded by the same
`max_records_per_file` / `max_bytes_per_file` caps, so object sizing means the
same thing whatever the format. Columns are the union of every record's keys in
the group, so a record that gains a field mid-page widens the file rather than
losing it. See the
[file-formats cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/file-formats/).

## Avro (#719)

`format: avro` writes one Avro Object Container File per object, encoded
against `avro.schema` or against a schema inferred from that object's records.
Nullable and absent fields become `["null", T]`, mixed-type fields become
`string`, and invalid names are sanitized (the original is kept in
`faucet.name`). The block codec comes from `avro.codec`: `null` (default),
`deflate`, `snappy` or `zstd`. With an explicit schema, logical types
(`decimal`, `date`, `timestamp-*`, `uuid`, …) accept their string forms or
epoch integers.

```yaml
format: avro
file_extension: .avro
avro:
  codec: zstd
```

ORC is read-only, so there is no `orc` format here. Enable with
`file-format-avro` (or `file-formats`).

## Shared file writer (#777)

The sink is the shared `FileSink<SftpBackend>` (RFC 0013, #886): the one `Sink`
implementation every file sink is — the local `file` sink over the local
file system, this one over the `SftpBackend` in
[`faucet-common-sftp`](https://crates.io/crates/faucet-common-sftp). Its preflight probe (`faucet doctor`) opens the SSH session — host, host key and credentials — and writes nothing.

This sink writes through the same file-writing layer as the local
[`file` sink](https://crates.io/crates/faucet-sink-file), so it takes every
format and option the file sink does, with the same field names:

**Experimental** (PRINCIPLES.md §3): this block's shape may change in a minor release; any change is called out in the changelog.

| Field | Values | Notes |
|---|---|---|
| `format` | `json_lines` (default), `json_array`, `csv`, `xml`, `xlsx`, `avro`, `parquet`, `raw_text`, `auto` | `auto` takes the format from `file_name`'s extension (else `file_extension`), looking through `.gz` / `.zst`. `parquet` needs the `arrow` feature; the other shared formats their `file-format-*` feature. |
| `file_name` | a name template | file name template: `{part}` numbers the files, `${now.*}` tokens work, a trailing `/` is a directory of `part-{part}<extension>` files. |
| `if_exists` | `replace` (default), `append`, `error` | What happens when a file of the same name exists. `append` works for JSON Lines, CSV and raw text, or with `{part}` for every format. `mode` is accepted as another name for this key, and `overwrite` / `error_if_exists` for its values. |
| `write_mode` | `append` (default), `overwrite` | `overwrite` writes the run's files under a hidden `.faucet-overwrite-…/` prefix and moves them into place only after a successful run; a failed run leaves the old output untouched. The move is one file at a time: a reader listing the prefix while it runs can see new files beside old ones, and a move that stops half-way is finished by the next run. Under the CLI each overwrite run stages under its own `.faucet-overwrite-….run-<token>/` prefix (the run token is shared by the run's begin, writer and commit instances), so two concurrent overwrite runs of one output never drop or move in each other's files; a tokened begin drops the untokened prefix and another run's only once its token is more than 7 days old (an abandoned crash); a move into place that another run's commit (or an earlier release's untokened prefix) recorded and stopped half-way is finished first by the next begin or abort. |
| `parquet` | `compression` (`none`/`snappy`/`gzip`/`zstd`/`lz4`, default **`zstd`**, like the S3 and GCS sinks — smaller objects to move; the local `file` sink defaults to `snappy`), `row_group_size`, `schema` (explicit fields) | The schema is inferred from each file's first page and widened by later pages. |
| `json_lines` | `pretty` | |
| `encryption` | `{ key: … }` | Encrypt at rest (the `encryption` feature); read back by the `file` source. |
| `scratch_dir` | a local directory | Where files are built before upload (default: the system temporary directory; a private subdirectory is created in it). Every file is built whole before it is uploaded, so this needs room for up to `concurrency` + 1 files. Scratch files are not encrypted while the run is in progress; a run that crashed leaves its scratch directory behind, and the next run of any remote file sink using the same `scratch_dir` removes it. |

`if_exists: append` / `error` and `write_mode: overwrite` need `file_name`: without it every run
writes new, uniquely named files (`<run id>-<part><file_extension>`), so
there is nothing to replace or append to.

**Publishing.** Each file is built in a local scratch file and published
with one upload to a hidden temporary name followed by a rename into place when it closes — at `max_records_per_file` /
`max_bytes_per_file` (encoded bytes) or at `flush` — so a reader never sees a
partial file, and a bookmark never advances past records that are not
there.

SFTP reserves the basename prefix `.faucet-tmp-upload-sftp-` for uploads.
Each upload exclusively creates its own temporary file and attempts to remove
only that file if the upload fails after creation. A crash, cancellation or
failed cleanup can leave a temporary file. Directory readers skip both the new
and legacy upload names. Remove leftovers offline once all writers for that
destination and their in-flight operations have stopped. Upgrade all writers
sharing a destination to protect their uploads during concurrent publication.

Files land under `path`. Replacing an existing file with `if_exists: replace` or
`write_mode: overwrite` requires the server's POSIX rename extension. Standard
SFTP rename publishes new names.

```yaml
sink:
  type: sftp
  config:
    # … connection fields …
    file_name: "dt=${now.date}/part-{part}.parquet"
    format: auto
    max_records_per_file: 1000000
    parquet: { compression: zstd, row_group_size: 131072 }
```


> **Shared destinations are refused at load.** With `file_name` set, the CLI refuses two matrix rows writing the same destination and a fan-out row without a per-invocation token (`${parent.id}`) in it: concurrent writers would overwrite each other's parts and prune the rest.

## Concurrent writers of one output

Writers of one output coordinate through small hidden side files in
`.faucet-overwrite-<name>.commits/` beside it (readers of the output skip
that directory), so it is safe to run more than one at once:

- **Overwrite commits** take an output lock: a second run that reaches its
  commit while another is committing waits (an INFO log says so) and then
  commits; the output always ends as exactly one run's files — the run that
  committed last — never a mix, and the commit ledger never goes back. A
  wait longer than an hour fails the commit with nothing moved. A run that
  crashed while holding the lock delays the next commit by about two
  minutes. Runs still stage concurrently; only the move into place is one at
  a time.
- **`if_exists: append` to a numbered (`{part}`) output** claims each part
  number before writing it, so two runs never publish the same name (a
  crashed run can leave a gap in the numbering). Each new part costs one
  extra small create and one existence check, and one delete when the claim
  is pruned at the end of a successful run (claims of crashed runs are
  pruned after seven days) — roughly three times the requests per part for
  very small parts.
- **`if_exists: append` to one JSON Lines or raw-text file** adds each
  flush's new lines to what is stored, under the output lock, so concurrent
  appenders (including dead-letter queues sharing one file) interleave by
  flush and lose nothing. A CSV or encrypted file cannot be added to that
  way: its appender holds the output until it finishes, and a second one
  waits.
- **`if_exists: error`** claims the name, so of two runs that both find it
  absent only one writes it; the other fails. A claim left by a run that
  died more than an hour ago is taken over.

The lock needs a store that creates an object only when it is absent: S3
`If-None-Match: *`, GCS `ifGenerationMatch=0`, Azure Blob `If-None-Match`,
SFTP exclusive open, or a local exclusive create. An S3-compatible store
that ignores `If-None-Match` cannot coordinate writers; the sink warns once
when it detects one. Upgrade every writer of an output: an older release
does not take the lock.

## Batch atomicity

What a failed write leaves behind (#737): **atomic** without a rollover cap —
a page is encoded locally and published only at `flush` — otherwise
**best-effort**: files closed at an earlier cap stay. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Write modes `append` and `overwrite`; no exactly-once or keyed upsert. Columnar for Parquet and Avro output (with the `arrow` feature). For CSV output under `csv.on_unknown_field: warn` it declares that it drops fields outside the frozen header (`schema_report: drops_unknown_fields`), so `schema.on_drift: fail` is refused at load time. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every remote operation — upload, rename into place, listing, stat, delete,
download — runs through the pipeline's `CallContext` (#880): each is made once,
any caller deadline ends it, and each is metered as a round trip (`put`,
`copy`, `list`, `head`, `delete`, `get`). The connection's own connect timeout
is unchanged.
