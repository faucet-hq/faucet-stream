# faucet-common-delta

Shared configuration and helpers for the [`faucet-stream`](https://crates.io/crates/faucet-stream)
Delta Lake connectors — [`faucet-source-delta`](https://crates.io/crates/faucet-source-delta)
and [`faucet-sink-delta`](https://crates.io/crates/faucet-sink-delta). Built on
the Rust [`deltalake`](https://crates.io/crates/deltalake) crate (delta-rs).

Provides:

- **`DeltaCredentials`** — object-store credentials (`default` chain / `aws` /
  `azure` / `gcp`), each mapping to the `storage_options` keys delta-rs expects.
- **`DeltaConnection`** — the shared `table_uri` / `credentials` /
  `storage_options` block (flattened into both connector configs) plus the
  open-table, time-travel, storage-option, and handler-registration helpers. Timestamp reads validate the selected commit's modification time against the request and resolve ties to the highest version on ordered commit histories.
  Under a reference policy with path roots (`faucet serve` running a config
  it did not load itself), the table is read through a store that refuses
  every key outside `table_uri`, so a file the Delta log names elsewhere (a
  checkpoint sidecar, an add action, a deletion vector) fails the open or the
  read instead of being read. Where the task may not use the host's identity,
  the object store is built from the connection's options alone, with nothing
  read from the process environment; `log_store()` builds the same store for
  delta-rs operations that create the table.
- **`convert`** — Arrow ⇆ JSON conversion (`record_batch_to_json`,
  `infer_arrow_schema`, and `infer_delta_schema` for the Arrow version
  `deltalake` writes with) reused by the source (read) and sink (write).
- **`arrow_bridge`** — `deltalake` 1.x is built on a newer Arrow major than the
  rest of faucet-stream. `schema_from_delta` and `schema_to_delta` carry
  schemas across through the Arrow IPC format, which preserves nested types,
  dictionaries, timezones, metadata and nulls. `batch_to_delta` moves a batch
  through the Arrow C Data Interface (the same ABI in every Arrow major), so its
  buffers are shared, not copied; only its schema is re-encoded.

Cloud object-store backends are opt-in cargo features (`s3`, `azure`, `gcs`)
that forward to the matching delta-rs feature; the default build supports the
local filesystem only.

Connector authors normally depend on `faucet-source-delta` /
`faucet-sink-delta`, which re-export the types they need from here.

**Versioning note.** This crate re-exports `deltalake` itself. That re-export
follows delta-rs: a new `deltalake` major ships as a minor release of this
crate (see the re-exported third-party crates exception in
[CONTRIBUTING.md](https://github.com/faucet-hq/faucet-stream/blob/main/CONTRIBUTING.md#versioning--msrv)).
Types named through `faucet_common_delta::deltalake` can change with it; the
faucet-owned types above keep the normal SemVer guarantee.

License: MIT OR Apache-2.0.
