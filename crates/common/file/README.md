# faucet-common-file

Shared configuration types for the [faucet-stream](https://github.com/faucet-hq/faucet-stream)
local file connectors — `faucet-source-file` and `faucet-sink-file` — so both
spell the format choice, the path kinds and the extension rules the same way.

- `FileFormatChoice` — `auto` (resolve from the file's extension, through a
  `.gz` / `.zst` suffix) or one explicit format; `resolve(name, strict)` applies
  the rule.
- `FileFormatChoice::resolve_writable(name)` — the sink-side rule: the format
  a file is written in, refusing unknown extensions and read-only ORC.
- `resolve_compression(config, path)` — the codec for a local path or URL,
  resolved from its suffix under `auto`.
- `compresses_internally` / `appendable` — format properties: Parquet, Avro
  and xlsx compress internally; only JSON Lines, CSV and raw text can be
  appended to in place.
- `is_http_path` / `url_file_name` / `resolution_name` — how an `http(s)://`
  path is recognised and which part of it names the file.
- `is_directory_path` / `require_path` — directory paths and the empty-path
  refusal.
- `config_context(connector, error)` — prefix a config error with the
  connector's name; other errors pass through.

An inferred-schema Parquet writer without file rollover can receive
row-equivalent scalar Arrow batches from opt-in PostgreSQL sources. Explicit
schemas and rollover use the existing row writer for those sources.

## `write`: the shared file-writing layer

**Experimental** (PRINCIPLES.md §3): this block's shape may change in a minor
release; any change is called out in the changelog.

`write::FileWriter` is everything a file-writing sink does that does not
depend on where files are stored: every writable format (JSON Lines, JSON
array, CSV, XML, Excel, Avro, Parquet, raw text), compression, encryption at
rest, `{part}` rollover by records or bytes, `if_exists: replace | append |
error`, the `write_mode: overwrite` swap, CSV headers written when a file is
published, and Parquet schema inference, widening or an explicit schema.
Parquet integer columns refuse fractional floats and decimals on both write paths.
An explicit float column refuses an integer it cannot represent exactly. Scalar
projection refuses mixed active Arrow union tags and duplicate column names.
After a checkpoint flush, Parquet continuation copies existing row groups from
a file handle. Outer compression uses streaming codecs and local scratch.
Whole-file encryption still authenticates the complete stored body.
CSV output is published after the writer accepts rows for that part. If a
write is rejected before it accepts any rows, the cleanup flush leaves any
existing file at that path intact.

Appending to one gzip or Zstandard JSON Lines or raw-text output streams the
existing output through its configured decoder before publication. Every member
or frame must decode successfully, and nonempty decoded output must end in a
newline. After validation, the writer preserves the existing compressed bytes
and adds the new member or frame.

Appending to one uncompressed JSON Lines or raw-text file preserves complete
records missing their final newline. Only a provably incomplete final JSON
record is removed. Malformed data encountered during validation is left intact
and the append fails. Compact JSON Lines checks the unterminated last line.
Pretty output scans records in order. Both checks limit each parsed record to
8 MiB. Raw text preserves the stored bytes and adds a newline if needed.

Appending to a stored CSV file reads it back first; a stored file larger than
2 GiB (compressed or once decompressed), or with a record longer than 256 MiB,
is refused instead of read into memory — add `{part}` to start new files.

A sink maps its config onto `WriteConfig` — the one mapping every file sink
shares (record and byte caps, `batch_size`, the path rules, the per-sink
Parquet codec default) — which gives it the `WriteSettings` and the
`NameTemplate`. It builds its store's `StorageBackend` and the one generic
`FileSink<B>` over it (`FileSink::build(settings, template, backend,
identity)`; the one `Sink` implementation: batch writes, flush, the overwrite
lifecycle, the end-of-run prune, the columnar path), and forwards its own
`Sink` impl with `delegate_sink!`, which forwards every hook through
`faucet_core::forward_sink!`. The connector supplies only its name, config
schema, dataset URI and readback source through `SinkIdentity`.

`FileSink` is the object-store family driver's sink (RFC 0014): the backend
is an `ObjectStoreDriver` (every `StorageBackend` is one) and `FileDriver<B>`
— a `faucet_core::driver::SinkDriver` with the swap area as its
`StagingDriver` and a `ColumnarDriver` for Parquet / Avro — runs inside a
`DriverSink`, which derives the sink's capabilities from it.

Every file sink is a `FileSink` (RFC 0013, #886):

| Sink | Is | Backend from |
|---|---|---|
| `file` | `FileSink<LocalBackend>` | this crate |
| `s3` (and the deprecated `parquet` sink's S3 destination) | `FileSink<S3Backend>` | `faucet-common-s3` |
| `gcs` | `FileSink<GcsBackend>` | `faucet-common-gcs` |
| `azure-blob` | `FileSink<AzureBackend>` | `faucet-common-azure` |
| `sftp` | `FileSink<SftpBackend>` | `faucet-common-sftp` |

So every one of them writes every format, compression, encryption, rollover,
`if_exists` and `write_mode: overwrite` behaviour the same way. A backend's
requests run through the run's call context and report to its round-trip
recorder (`StorageBackend::set_call_context` / `set_roundtrip_recorder`), and
its `check` is the sink's preflight probe; the identity's `check` answers
only when the backend has none (the local `file` sink). `WriterSink` is the
same sink with the backend type left unnamed, built from a `FileWriter`.

Every writer method is `async`: encoding runs on the calling task, storage I/O
is awaited, so a cancelled run stops waiting on a hung upload. A failure that
loses records an earlier call was told were written (a rollover, flush or
upload of a file holding them) poisons the writer: every later write and
flush fails. Dropping a write after it starts changing writer state, or a
flush after it starts, leaves that writer unable to write, flush or complete.
Publication may already have reached the destination when the caller stops
waiting.

| `StorageBackend` method | Does |
|---|---|
| `scratch_path(area, name)` | a local path to build the file in before it is published |
| `publish(scratch, area, name)` | publish a finished file atomically (rename, or complete an upload); may return before a background upload lands |
| `settle()` / `cancel()` | wait for background publishes and report the first error / wait for them and delete what they published |
| `fetch(area, name, to)` / `exists` / `list` / `delete` | read back, check, list and remove files |
| `promote(name)` | move a file from the overwrite swap area into place |
| `join_overwrite_run(token)` | (defaulted: refused) make the swap area this overwrite run's own, `.faucet-overwrite-<tag>.run-<token>`, so concurrent runs never share one; `LocalBackend` and `RemoteBackend` support it |
| `swap_runs()` / `drop_swap_run(run)` | (defaulted: none / no-op) list tokened swap areas and delete a selected area (`None` selects the untokened area) during commit recovery |
| `read_swap_run_marker(run, name)` / `list_swap_run(run)` / `promote_from_swap_run(run, name)` | (defaulted: none / none / refused) read a marker in, list, and move a file out of another run's swap area — how recovery inspects and finishes a commit with intact staging; `LocalBackend` and `RemoteBackend` support them |
| `prepare(area)` | create the directory, remove this output's crash leftovers |
| `part_size()` / `open_stream(area, name)` | upload a line format in parts while it is written |
| `describe`, `local_path` | messages, local-output previews |
| `set_call_context` / `set_roundtrip_recorder` / `check` | the run's call context and recorder for every request; a preflight probe (`None`: the sink's own) |

`LocalBackend` is the local-filesystem backend the `file` sink uses: scratch
files beside the destination, `fsync`, and a rename into place, each call on
Tokio's blocking pool. `RemoteBackend` turns an `ObjectClient` (list, exists,
download, upload, delete, rename) into a backend with a private scratch
directory and up to `concurrency` background uploads; a `MultipartClient`
lets JSON Lines and raw text go up in parts as they are written, so neither
memory nor scratch disk grows with the object. A store's common crate wraps a
`RemoteBackend` over its `ObjectClient` in its own named backend type and
forwards the trait with `delegate_storage_backend!`.

The remote backend keeps accepted background uploads and their outcomes when
a settlement waiter is dropped. A later settlement waits for the remaining
uploads and reports the first failure. Cancellation waits for outstanding
uploads and attempts cleanup of confirmed swap writes from that settlement.

The overwrite swap writes a `.faucet-swap` marker when it starts and a
versioned `.faucet-commit` manifest before moving files. The manifest records
the run and exact filenames, including line breaks and an explicit zero-file
commit. Recovery checks the ledger, markers and eligible staged sets before
moving or pruning files. Both legacy marker formats are readable when their
names unambiguously describe intact staging. After the destination is synced,
the backend writes a completion receipt followed by the numeric ledger entry.
A matching receipt lets recovery finish staging cleanup even if promotion
consumed staged files. The latest tokened commit can also be retried after
cleanup. Without a matching receipt, missing staged files stop recovery and
preserve the remaining evidence. Backends with default side-file hooks
retain numeric-ledger recovery. Readers can see individual files move during
publication. During a mixed-version rollout, use receipt-aware writers to
recover interrupted commits.

A tokened overwrite leaves other runs' uncommitted staging in place,
including the untokened area and areas with old tokens. Age alone gives no
evidence that staging is safe to delete.

Local data files, including overwrite parts, are built in a per-writer
scratch directory beside the destination. The swap directory holds finished
parts and commit metadata.

Scratch files are named `<file>.faucet-tmp` plus one of `SCRATCH_ROLES`
(`-body`, `-old`, `-seal`, `-prev`); `is_scratch_name` and `is_swap_dir_name`
let a reader skip them. Scratch files are not encrypted while a run is in
progress: those holding plaintext of an encrypted output are created
readable by their owner only. A remote backend's private scratch directory
(`faucet-remote-*`) holds an `.owner` file locked for the run's life; a new
backend removes every such directory whose lock it can take — the scratch of a
run that crashed (SIGKILL, OOM) — so plaintext does not outlive the run.

CSV append refuses duplicate names in the stored header or a stored row
wider than its header. The existing file is preserved on refusal.

Features mirror the formats: `file-format-csv`, `-xml`, `-excel`, `-avro`,
`-parquet` (`file-formats` is all of them), `arrow`, `encryption`.

`sealed_lines` (feature `encryption`) is the per-line sealed JSON Lines layout:
`LineSeal` writes the header, bound record lines and the trailer (record count
plus a SHA-256 digest of the lines), and `open` / `plaintext` verify a file whole
— a file written before the header existed is read line by line with a warning.
`Verifier` reaches the same verdict one line at a time (memory bounded by the
longest line) and reports how many lines an unfinished last flush leaves
uncovered.
`ObjectFilter` is the object-store listing filter the s3 / gcs / azure-blob
sources share: folder markers and `_`/`.`-prefixed keys are skipped unless an
`include` glob names exactly what to read.

Connector authors normally depend on the source or sink crate, not this one.

```toml
[dependencies]
faucet-common-file = "1.0.0"
```

### Side files: the output lock and part claims

`StorageBackend` has five defaulted side-file methods (`create_side_file`
— create only when absent, returning `SideCreate::{Created, Exists,
Unsupported}` —, `read_side_file`, `write_side_file`, `delete_side_file`,
`list_side_files(prefix)`) over `.faucet-overwrite-<name>.commits/`, and
`ObjectClient` has `create_new` / `supports_create_new`. `LocalBackend`
(exclusive create) and `RemoteBackend` implement them, and
`delegate_storage_backend!` forwards them. The remote writer builds two things on
them: an output lock (`lock-<epoch>`, renewed by its holder, taken over by a
waiter that sees it unchanged for its lease; the holder stops itself once
it cannot renew, and every call it makes under the lock is cut off at that
instant) that serialises overwrite commits and appends to one shared file,
and part claims (`append-claim-<file name>`) for numbered appends. A backend
without atomic side-file creation can still use the existing uncoordinated
append and overwrite paths.

The `<name>` / `<tag>` of the swap area, commit ledger and writer scratch directory is the template name with every character outside `[A-Za-z0-9._-]` mapped to `_` (so `part-{part}.jsonl` is `part-_part_.jsonl`). A template with any other unsafe character (or a literal `_part_`) gets `.h<16 hex>` (a digest of the exact name) appended, so two templates in one directory that differ only in those characters never share a swap area, ledger or lock. A swap area an earlier release left under the old lossy name for such a template is not adopted; `NameTemplate::legacy_swap_dir_name` names it, and an overwrite run logs a WARN listing such areas (`StorageBackend::legacy_swap_areas`).

`if_exists: error` requires atomic creation of a separate
`name-claim-<file name>` reservation. Each reservation covers publication,
settlement and later flushes. Local writers release their own reservations
under the directory execution fence after successful completion or a refusal
before writing the output. Remote writers retain reservations after completion,
failure or refusal. Deleting a remote output does not make its name available.
Before manually clearing a reservation, quiesce all writers and confirm that
outstanding requests to the destination and reservation are resolved. Preserve
destination data when clearing a claim.

Numbered append cleanup sweeps only `append-claim-` files. Legacy `claim-`
files deny reuse of the same name, including old or malformed claims. Quiesce
writers and settle outstanding requests before upgrading or rolling back. On
remote storage, give cooperating writers one output template and mode per
object namespace. The store must honor atomic creation of the reservation.
The reservation does not condition the final data write on its object revision.
Local writers use a persistent advisory fence in the output family’s hidden
commit directory. Aliases of the same output family share the fence. Distinct
families can write concurrently and must use disjoint output names.
A blocking filesystem job retains ownership even if the caller stops waiting.
Replace holds ownership through publication, settlement and pruning. Local
overwrite holds the fence across recovery, promotion and cleanup. Local
line appenders can still interleave their flushes. Fixed-file in-place
continuation uses the file published by that writer and fails if the path
no longer names it. Local fencing requires a Unix filesystem with coherent
advisory locks and a coordinated upgrade of all writers to that directory.

`LocalBackend` builds files in a per-writer scratch directory
(`scratch_dir()`), removed when the writer goes.
