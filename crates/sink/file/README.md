# faucet-sink-file

Local file sink for [faucet-stream](https://github.com/faucet-hq/faucet-stream):
write records to one file, or a directory of rolled files, as JSON Lines, a JSON
array, CSV, XML, Excel, Avro, Parquet or raw text. The format comes from the
path's extension; `.gz` / `.zst` add compression. It is the write-side
counterpart of [`faucet-source-file`](../../source/file), so one pipeline's
output is the next one's input — and the quickest way to see what a source
produces while you build it.

**Experimental** (PRINCIPLES.md §3): this block's shape may change in a minor
release; any change is called out in the changelog.

```yaml
sink:
  type: file
  config:
    path: ./out/contacts.jsonl      # or .csv, .json, .xml, .xlsx, .avro, .parquet, .txt
```

An inferred-schema Parquet writer without file rollover can receive
row-equivalent scalar Arrow batches from opt-in PostgreSQL sources. Explicit
schemas and rollover use the existing row writer for those sources.

## Configuration

| Field | Default | Meaning |
|---|---|---|
| `path` | required | The file to write, as a template. `{part}` is the rollover part number (`00001`, …). With a rollover cap and no `{part}`, `-{part}` is inserted before the extension (`contacts-00001.jsonl`). A path ending in `/` is a directory of `part-{part}<ext>` files and needs `format`. `${now.*}` tokens are resolved by the CLI (`./out/${now.date}/x.csv`). |
| `format` | `auto` | `auto` resolves from the extension, looking through `.gz`/`.zst` (`x.csv.gz` is CSV). Explicit: `json_lines`, `json_array`, `csv`, `xml`, `xlsx`, `avro`, `parquet`, `raw_text`. `orc` is refused — ORC is read-only. A path with no recognised extension and no `format` is a load-time error naming the path. |
| `compression` | `auto` | `auto` (from the suffix), `none`, `gzip`, `zstd`. Applies to every format: a Parquet, Avro or Excel file is compressed whole on top of its internal compression (`x.parquet.gz`); the file source reads it back, but most other readers cannot open it without decompressing first. |
| `if_exists` | `replace` | What to do with a file that already exists: `replace` (write beside it, rename over it), `append`, `error`. `append` extends a JSON Lines, CSV or raw-text file; for the whole-document formats it needs a numbered output (a `{part}` template or a rollover cap), and each run then adds new parts after the highest existing one. `mode` is accepted as another name for this key, and `overwrite` / `error_if_exists` for its values. |
| `write_mode` | `append` | `overwrite` replaces the destination's whole output set when the run succeeds — see below. |
| `max_records_per_file` | none | Roll to a new file after this many records. `max_rows_per_file` is a deprecated name for it. |
| `max_bytes_per_file` | none | Roll once a file holds this many bytes, counted as the records' JSON size before compression (on the columnar Parquet path, their in-memory Arrow size). |
| `create_dirs` | `true` | Create missing directories. |
| `batch_size` | 1000 | Page-size hint; the sink writes whatever page it is handed. |
| `csv` | `{delimiter: ",", has_headers: true, quote: "\""}` | CSV dialect. `has_headers` writes the header row; `quote` is the quote character; `on_unknown_field` is `widen` (default: a field that appears later becomes a new column, and earlier rows are padded with empty cells), `warn` (the header is fixed by the first page and a later field is dropped with a warning) or `error` (fail the write naming the field). `if_exists: append` to a single file needs `has_headers: true`: a file without a header row does not record its column order, so appended rows could land under other columns. |
| `excel` | `{}` | `sheet` name for the workbook. |
| `xml` | `{root_element: records, record_element: record}` | XML framing. |
| `avro` | `{}` | Writer `schema` (inferred from the records when unset) and block `codec` (`null`, `deflate`, `snappy`, `zstd`). |
| `parquet` | `{compression: snappy, row_group_size: 1048576}` | `compression` is the column-chunk codec: `none` (`uncompressed` is a deprecated name), `snappy` (the default here), `gzip`, `zstd`, `lz4`. `row_group_size` caps the rows per row group. `schema` is an optional explicit column list — see below. |
| `json_lines` | `{pretty: false}` | `pretty: true` pretty-prints each record across several lines, as the `jsonl` sink's `pretty` does. The file source cannot read that back one record per line, so the sink then offers no `readback_source`. |
| `encryption` | none | `{key, previous_keys, algorithm}` (feature `encryption`): encrypt the output at rest with AES-256-GCM — see below. |

## Durability

Every file is written to `<name>.faucet-tmp` in the writer's own hidden
scratch directory beside the output (`.faucet-overwrite-<name>.scratch-<id>/`,
so two writers of one name never share or remove each other's scratch) and
renamed into place (after an
`fsync`) when the pipeline flushes — at the end of a run and after every page
that carries a bookmark — or when a rollover closes it. The bookmark advances
only after that flush, so:

- a run killed mid-page leaves no final-named partial file, only its scratch
  directory, which the next writer of the output removes once the dead
  writer's lock on it can be taken (`.faucet-tmp` files beside the output
  from earlier releases are removed too); the resumed run rewrites the file from the last bookmark. The
  file source skips these scratch files and the swap area of an uncommitted
  overwrite;
- a sink dropped without a flush (a failed or cancelled run) removes its
  temporary files;
- a disk-full or permission error names the file, and the half-written
  temporary file is discarded;
- a failure that loses records an earlier page was told were written — a
  rollover or flush that cannot publish its file — fails every later write and
  flush, so the run fails and its bookmark never passes them.

File-system calls run on Tokio's blocking pool, so a hung disk (or a FIFO
nobody writes) never blocks a caller's timeout or cancellation.
A file that keeps growing across several flushes in one run stays complete at
every flush. Uncompressed JSON Lines and raw text are renamed into place once
and then extended in place: each later flush appends only its own lines (a
per-line encrypted file a new trailer) and `fsync`s, so a flush costs its own
size, not the file's. A run killed during that append can leave a torn last
record. A subsequent append preserves an unterminated raw-text line or complete
JSON record by adding a newline, and cuts a JSON tail only when it can establish
that the last record is incomplete. It refuses malformed data encountered during
the check and leaves the file intact. Compact JSON checks the unterminated last
line. Pretty JSON scans the file in order. Each checked record can be at most
8 MiB. A compressed (`.gz` / `.zst`) file is never appended to in place — a
torn gzip/zstd member would hide every member after it — so, like the other
formats, it is rewritten whole and renamed into place to continue it.

For fixed-name append of compressed JSON Lines or raw text, each flush validates every existing member
or frame and requires a final newline when the decoded output contains data.
An invalid stream leaves the existing output intact.

Rewriting a file whole to continue it means a long run with frequent flushes into one file costs
time and I/O that grow with the square of its size — the sink warns once per
file, `faucet validate` / `run` warn at load when a source that bookmarks every
page (CDC, a queue, an incremental file source) feeds such a file, and a
`{part}` template or `max_records_per_file` keeps each file small.
CSV keeps its rows in a side file and rewrites
the header in front of them (so a later record can still add a column),
Parquet copies its row groups into a new file, and the whole-document formats
(JSON array, XML, Excel, Avro) re-encode the file's records, which they keep in
memory — bound that with `max_records_per_file` or `max_bytes_per_file`. A
whole-document file that reaches 1,000,000 records logs one warning naming it.

Batch atomicity is `atomic` without rollover (a page is visible entirely or not
at all) and `best_effort` with rollover (a page can span files and an earlier
file is already in place).

## Formats

- **JSON Lines / raw text** stream straight to disk.
- **CSV** columns are the union of every record's keys, in first-seen order;
  rows written before a column appeared get an empty cell, so every row has
  one cell per column. With `csv.on_unknown_field: warn` or `error` the header
  is fixed by the first page instead — the `csv` sink's behaviour. Every
  record must be an object; `null` is an empty cell and nested values are
  written as JSON. If a part's first write is rejected, the cleanup flush
  preserves any existing file at that path. Append refuses an existing file
  with duplicate header names or data rows wider than its header.
- **Excel** requires a populated cell in the last record of each output file
  or rollover part. If every field in that record is missing, null, or an
  empty string, the flush or rollover fails before that file is published.
  Blank rows before a populated row keep their positions.
- **JSON array, XML, Excel, Avro** are whole-document formats: a rollover
  finalises each file, and `if_exists: append` to a single file is refused because
  it cannot be extended without a rewrite (a numbered output appends new
  parts instead).
- **Parquet** goes through the Arrow writer. The schema comes from the first
  page with every field nullable; a later page that adds a field widens the
  file (earlier rows get null). A number column that holds whole numbers on
  one page and fractions on another widens to `float64` (whichever page comes
  first; rows already written are cast). The widening is refused, naming the
  column, when the column holds a whole number beyond ±2^53, which a `float64`
  would round — cast such a column to one type first. Any other field that changes type
  is an error naming it. With the `arrow` feature an Arrow source writes Parquet without
  building JSON values; Avro accepts the columnar path too.

### Explicit Parquet schema

```yaml
parquet:
  schema:
    - { name: id, type: int64, nullable: false }
    - { name: amount, type: { decimal: { precision: 12, scale: 2 } } }
    - { name: day, type: date }
    - { name: at, type: timestamp_us }
    - { name: note, type: string }
```

Types: `boolean`, `int32`, `int64`, `uint64`, `float32`, `float64`, `string`,
`date` (`YYYY-MM-DD`), `timestamp_ms` / `timestamp_us` / `timestamp_ns` (UTC,
from RFC 3339 text or epoch numbers), `decimal` (precision 1–38). With a schema
the file has exactly those columns and never widens: a record field the schema
does not name fails the write naming it, a value that does not fit its type
fails naming the column, and a non-nullable column that is missing fails. On
the columnar path batches are cast to the schema. An integer column rejects a
fractional float or decimal and names the column.

## Encryption

With `encryption: { key: ${vault:…} }`, uncompressed JSON Lines and raw text
seal each record on its own line (base64 of an AES-256-GCM payload), so the
file stays appendable. The file opens with a sealed header line naming a random
file id and closes with a sealed trailer line holding the record count and a
SHA-256 digest of every record line in order; each record line is bound so it
can not be read as a line of an older, header-less file. A reader verifies the
file whole, so a line dropped, duplicated, reordered or copied in from another
file — or a file cut short anywhere but at the end of an earlier flush (which
is just that flush's complete version of the file) — fails the read. Appending cuts
the trailer, continues the digest and writes a new one; a file written before
this layout (by the `jsonl` sink, or an older faucet) is continued line by
line. Every other file, compressed JSON Lines included, is
compressed and then sealed whole when it is finalised; appending to one
decrypts it first. Appending to an existing file that is not sealed the same
way — plaintext under `encryption`, or a sealed file without it — is refused
rather than mixed. Keys rotate through `previous_keys`. The file source's
`encryption` block reads both layouts, and `readback_source` carries the block.
A file that is still being written exists only as its scratch copy, which is
not encrypted until the file is published: scratch files holding plaintext of
an encrypted output are created readable by their owner only (`0600`), and a
CSV's plaintext side file is removed at each publish.

## Write modes

`write_mode: overwrite` replaces the output set: the run writes into a hidden
`.faucet-overwrite-<name>` swap directory beside the destination, and only when
it succeeds are the files moved into place and files of an earlier run that
match the path template (and were not rewritten) removed. A failed or
cancelled run removes the swap directory and leaves the previous output
untouched. Before the first file moves, the list of files is recorded in the
swap directory, so a move that stops half-way (a crash, a full disk) is
finished by the next commit, abort or run rather than thrown away. Each file is
replaced atomically, but not the set: a reader listing the directory while the
move runs can see new parts next to old ones. A run that produces no records
leaves the destination empty. `if_exists` must be `replace`.

The begin, write and commit steps may run on different sink instances (the CLI
does that), so all state lives on the filesystem.

**Concurrent runs.** Under the CLI each overwrite run gets its own token, shared
by its begin, writer and commit instances, and stages in its own
`.faucet-overwrite-<name>.run-<token>` directory: two overwrite runs of one output
at once never drop or move in each other's files, and the last commit wins. A
tokened begin drops the untokened `.faucet-overwrite-<name>` directory, and
another run's directory only once that run's token is more than 7 days old (a
crashed run's). A move into place that another run's commit (or the untokened
directory) recorded and stopped half-way is finished first, by the next begin
or abort, so the output never stays part old, part new: at once when that
commit failed, or once its marker is an hour old when its process was killed
mid-move (it may still be moving files until then). Only the newest such move
is finished; an older one, or one a later commit has replaced since, is dropped
without moving its files. The last finished commit is recorded in a hidden
`.faucet-overwrite-<name>.commits/` directory beside the destination, which
stays. A
library caller without a token keeps the single untokened directory, so two such
runs of one output must not overlap.

## Other behaviour

- `check()` (`faucet doctor`) verifies the destination directory — or, when it
  will be created, its nearest existing ancestor — accepts a new file.
- `dataset_uri` is `file://<absolute path>`; the connector name is `file`.
- Usable as the `dlq:` sink.
- The serve console's local-output preview reads file-sink outputs back with
  the file source.
- Two matrix rows may not write the same path, and a fan-out row needs a
  per-invocation token (`${parent.id}`) in its path: both are refused at load.

## Coming from the csv, jsonl or parquet sink

| Old field | File sink |
|---|---|
| csv `path`, `batch_size`, `compression` | same names |
| csv `delimiter` (a byte), `write_headers` | `csv.delimiter`, `csv.has_headers` |
| csv `quote` (a byte) | `csv.quote` (a one-character string) |
| csv `append: true` | `if_exists: append` |
| csv `on_unknown_field: warn \| error` | `csv.on_unknown_field` (the file sink's default, `widen`, never drops a field) |
| jsonl `path`, `pretty`, `batch_size`, `compression`, `encryption` | `path`, `json_lines.pretty`, `batch_size`, `compression`, `encryption` |
| jsonl `append: true` | `if_exists: append` |
| parquet `destination: {type: local_path, path}` | `path` (a directory path ending in `/` names parts `part-00001.parquet`) |
| parquet `compression` (`uncompressed`, `snappy`, `gzip`, `zstd`, `lz4`) | `parquet.compression` (`none` for `uncompressed`) |
| parquet `row_group_size`, `max_rows_per_file`, `max_bytes_per_file`, `batch_size` | `parquet.row_group_size`, `max_records_per_file`, `max_bytes_per_file`, `batch_size` |
| parquet `schema: {type: inferred, sample_size}` | inference is the default and reads every record, so nothing is sampled |

Golden tests (`crates/interop-tests/tests/file_sink_parity.rs`) write the same records through the old sink
and the file sink and compare the output.

## Shared writer

The sink is a `FileSink<LocalBackend>`: the local `StorageBackend` is its
object-store driver and `FileSink` runs the writer, the swap area and the
columnar path on it through a `DriverSink` (RFC 0014), so its capabilities
follow the driver.

The encoding, compression, encryption, rollover and the overwrite swap live in
`faucet_common_file::write`: this sink maps its config through the shared
`WriteConfig` and is the shared `FileSink<LocalBackend>` — the one `Sink`
implementation the S3, GCS, Azure Blob and SFTP sinks are too, over their own
backends (RFC 0013, #886).

## Features

JSON Lines, JSON arrays and raw text need nothing. `file-format-csv`,
`file-format-xml`, `file-format-excel`, `file-format-avro`,
`file-format-parquet` add the rest (`file-formats` is all of them); `arrow`
enables the columnar write path; `encryption` enables the `encryption` block.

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

## Capabilities

Write modes `append` and `overwrite`; no exactly-once or keyed upsert. Columnar for Parquet and Avro output (with the `arrow` feature). For CSV output under `csv.on_unknown_field: warn` it declares that it drops fields outside the frozen header (`schema_report: drops_unknown_fields`), so `schema.on_drift: fail` is refused at load time. The format comes from `format` or the path's extension. `faucet list --json` prints the declaration.
