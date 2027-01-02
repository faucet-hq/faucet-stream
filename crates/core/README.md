# faucet-core

[![Crates.io](https://img.shields.io/crates/v/faucet-core.svg)](https://crates.io/crates/faucet-core)
[![Docs.rs](https://docs.rs/faucet-core/badge.svg)](https://docs.rs/faucet-core)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-core.svg)](https://github.com/faucet-hq/faucet-stream#license)

The foundation crate for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem — the shared traits, pipeline orchestration, error type, transforms, state stores, and reliability machinery that every source and sink connector builds on.

**If you are building a custom connector, this is the only dependency you need.** `faucet-core` re-exports `async-trait`, `serde_json`, `schemars`, and `CancellationToken`, so a third-party `faucet-source-*` / `faucet-sink-*` crate can implement the `Source` / `Sink` traits without pulling those in directly. The traits are object-safe (`Box<dyn Source>` / `Box<dyn Sink>` work), and `Pipeline` is generic over any source + sink combination — so anything you write here drops straight into the `faucet` CLI and the umbrella crate.

## Feature highlights

- **Two object-safe traits** — [`Source`](https://docs.rs/faucet-core/latest/faucet_core/trait.Source.html) and [`Sink`](https://docs.rs/faucet-core/latest/faucet_core/trait.Sink.html), with rich defaults so a minimal connector needs only one method.
- **Batch and streaming orchestration** — `Pipeline::run` (fetch-all) and `run_stream` (page-by-page, O(batch_size) memory) connect any source to any sink.
- **Pluggable transforms** — `RecordTransform` (flatten, key/value casing, regex rename, cast, redact, …) plus stage-level `Filter` / `Explode` / `CdcUnwrap`, attachable to any source via `TransformingSource`.
- **Durable bookmarks** — the `StateStore` trait with in-process `MemoryStateStore` and crash-safe `FileStateStore` built in; Redis / Postgres backends live in their own crates.
- **Reliability primitives** — dead-letter queue routing, effectively-once delivery (`DeliveryMode`), key-based upsert/delete write modes, per-page / per-record data-quality checks, and versioned data contracts.
- **Governance** — PII detection + column-level masking (`masking` feature): classify sensitive fields (name pattern / value detector / explicit list) and `redact`/`hash`/`tokenize`/`partial`-mask them; the pass runs before every sink so PII never leaks to a sink, the DLQ, or a lineage sample.
- **Shared authentication** — the `AuthProvider` trait and `AuthSpec` config field give N connectors one token with single-flight refresh.
- **Typed errors** — one `FaucetError` enum covers every failure path, with a `Custom` variant for third-party connector errors.
- **Built-in observability** — pipelines emit `tracing` spans and `metrics` counters/histograms automatically; connectors only override `connector_name()` for a friendly label.

With `arrow`, sources can negotiate scalar batches or row pages within one
read through `Source::stream_scalar_pages`. The pipeline offers that route
for plain copies whose destination opts in through
`Sink::accepts_scalar_batches`. The existing row and columnar runners handle
the selected stream and its checkpoints. `faucet_core::columnar::scalar` is
the shared machinery behind a source's `columnar: true` read: `ScalarSchema`,
`ScalarBatch` (typed pushes, never allocating per cell), `ScalarPager` (the
one decide / accumulate / demote loop: pages are cut at `batch_size` exactly
as the row read cuts them, and a cell a batch cannot hold exactly demotes the
rest of the statement to rows), `ScalarGate` and the closed `Reason` set of
`faucet_source_scalar_fallback_total`. A rows page that follows a batch is
written through the sink's own row entry, so the writer's checks and errors
are the row path's. The capability `scalar_columnar` declares it.

## Installation

```bash
# As a connector author (the only dependency you need):
cargo add faucet-core
cargo add tokio --features rt   # plus a runtime to drive the async traits
```

`faucet-core` is always linked by the [`faucet-stream`](https://crates.io/crates/faucet-stream) umbrella crate and the [`faucet-cli`](https://crates.io/crates/faucet-cli) binary — you only depend on it directly when writing a connector or driving a pipeline from Rust.

## Quick start — a minimal connector

A source needs just one method; everything else has a default.

```rust
use faucet_core::{async_trait, FaucetError, Source, Sink, Value, json};

struct MySource;

#[async_trait]
impl Source for MySource {
    async fn fetch_with_context(
        &self,
        _ctx: &std::collections::HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok(vec![json!({ "id": 1 }), json!({ "id": 2 })])
    }

    // Optional overrides: fetch_with_context_incremental (bookmarks),
    // stream_pages (native streaming), config_schema, connector_name, …
}

struct MySink;

#[async_trait]
impl Sink for MySink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        for r in records {
            println!("{r}");
        }
        Ok(records.len())
    }
    // Optional: flush(), config_schema(), supported_write_modes(), …
}
```

Then connect them with a `Pipeline`:

```rust
use faucet_core::Pipeline;

# async fn run(source: MySource, sink: MySink) -> Result<(), faucet_core::FaucetError> {
let result = Pipeline::new(&source, &sink).run().await?;
println!("Wrote {} records", result.records_written);
# Ok(())
# }
```

## The `Source` trait

`Source: Send + Sync`. Implement at least `fetch_with_context`; the rest have defaults.

| Method | Purpose | Default |
|--------|---------|---------|
| `fetch_with_context(ctx)` | **Required.** Fetch all records, resolving `{placeholder}` tokens from a parent-record `ctx`. | — |
| `fetch_all()` | Convenience: fetch with an empty context. | delegates to `fetch_with_context` |
| `fetch_with_context_incremental(ctx)` | Fetch records + an optional bookmark `Value` for incremental replication. | `(records, None)` |
| `fetch_all_incremental()` | Convenience: incremental fetch, empty context. | delegates above |
| `stream_pages(ctx, batch_size)` | Stream `StreamPage`s so the pipeline writes per page (bounded memory). | chunks `fetch_*_incremental` in memory |
| `config_schema()` | JSON Schema of the config struct (via `schema_for!`). | empty object |
| `state_key()` | `Some(key)` opts into resumable runs (read before fetch, persist after sink confirms). | `None` |
| `apply_start_bookmark(value)` | Apply a bookmark from the state store as the run's start point. | no-op |
| `capture_resume_position()` | Capture the current replication position without consuming changes (used by `faucet replicate`). | `None` |
| `supports_exactly_once()` | `true` only for sources that deterministically replay from a bookmark (CDC). | `false` |
| `connector_name()` | Stable `&'static str` label for metrics/spans. | stripped `type_name` |
| `dataset_uri()` | Credential-free OpenLineage dataset URI. | `"<connector_name>://unknown"` |
| `check(ctx)` | Non-mutating preflight probe for `faucet doctor`. | pulls one page via `stream_pages` |
| `lag()` | How far the source is behind its head — `SourceLag { bytes, events, seconds }` (#733). Polled by the pipeline on the first page, at most every 15 s after, and at the end of the run; must be cheap and read-only. | `Ok(None)` |
| `state_schema()` | Version of this source's bookmark shape, stored in the versioned state envelope (#736). Bump it when the shape changes. | `0` |
| `migrate_state(from, data)` | Pure migration of a bookmark stored at shape version `from` to `state_schema()`. | identity at the current version, error otherwise |

## The `Sink` trait

`Sink: Send + Sync`. Implement at least `write_batch`.

For native overwrite, `NativeLoadContext::first_batch` stays true through empty
loads. The terminal flush publishes the replacement on success, including when
the source yields zero rows. The pipeline then persists the final bookmark.

| Method | Purpose | Default |
|--------|---------|---------|
| `write_batch(records)` | **Required.** Write a batch; return count written. | — |
| `flush()` | Flush buffered data (Parquet footer, S3 multipart, …). | no-op |
| `write_batch_partial(records)` | Per-row `RowOutcome`s so failed rows can be routed to a DLQ. | maps a single success → all-`Ok` |
| `supports_idempotent_writes()` | `true` for sinks that commit rows + a commit token atomically. | `false` |
| `write_batch_idempotent(records, scope, token)` | Atomic effectively-once write + watermark. | delegates to `write_batch` (not idempotent) |
| `last_committed_token(scope)` | Highest committed token for resume-skip. | `None` |
| `supported_write_modes()` | The `WriteMode`s this sink accepts (`Append` / `Upsert` / `Delete`). | `[Append]` |
| `batch_atomicity()` | What a failed `write_batch` leaves behind — `Atomic` (nothing), `PerRow` (per-row outcomes), `BestEffort` (unknown). The pipeline refuses `on_batch_error: dlq_all` on a `BestEffort` sink that does not dedup by key (#737). | `BestEffort` |
| `config_schema()` | JSON Schema of the config struct. | empty object |
| `connector_name()` / `dataset_uri()` | Metrics label / lineage URI. | as for `Source` |
| `local_outputs()` | The concrete **local files** this sink opened, for faucet's local-output retention GC. Return one entry per file (a rolling parquet sink returns each part), each flagged `pre_existing` if the file already existed — such a file is never deleted. | `[]` (nothing local to collect) |
| `check(ctx)` | Non-mutating preflight probe. | `not_implemented` (sinks override with a connect/auth probe) |

## The `AuthProvider` trait

A live, shareable source of credentials. Multiple connectors hitting the **same** identity provider hold an `Arc<dyn AuthProvider>` ([`SharedAuthProvider`]) and ask for the current `Credential` per request — so N connectors share one token with **single-flight refresh** instead of racing.

```rust
use faucet_core::{async_trait, AuthProvider, Credential, FaucetError};

#[derive(Debug)]
struct StaticToken(String);

#[async_trait]
impl AuthProvider for StaticToken {
    async fn credential(&self) -> Result<Credential, FaucetError> {
        Ok(Credential::Bearer(self.0.clone()))
    }
    fn provider_name(&self) -> &'static str { "static" }
}
```

- `Credential` variants: `Bearer(token)`, `Header { name, value }`, `Basic { username, password }`, `Token(raw)`. Its `Debug` impl redacts secrets as `"***"` — part of the frozen 1.0 contract.
- `invalidate(stale)` is a compare-and-swap refresh: connectors that all hit a `401` with the same token collapse into one refresh.
- `AuthSpec<A>` is the connector config field: it accepts **either** inline `{ type, config }` auth **or** a `{ ref: <name> }` pointer to a provider in the top-level `auth:` catalog. `ref` and inline fields are mutually exclusive (enforced at deserialize time).

Concrete HTTP-based providers (OAuth2 client-credentials / refresh, token-endpoint) live in the separate [`faucet-auth`](https://crates.io/crates/faucet-auth) crate so `faucet-core` stays free of an HTTP-client dependency.

## Pipeline & streaming

```rust
use faucet_core::{Pipeline, run_stream};

// Batch mode: fetch all, then write.
let result = Pipeline::new(&source, &sink).run().await?;
println!("Wrote {} records", result.records_written);

// Streaming mode: write page-by-page (bounded memory).
let ctx = std::collections::HashMap::new();
let result = run_stream(source.stream_pages(&ctx, 1000), &sink).await?;
```

`Pipeline` builders compose the reliability features below:

```rust
use faucet_core::{Pipeline, CancellationToken};

let result = Pipeline::new(&source, &sink)
    .with_state_store(state_store)   // durable bookmarks
    .with_dlq(dlq_config)            // dead-letter routing
    .with_quality(compiled_quality)  // per-page data-quality checks
    .with_contract(compiled_contract) // versioned data contract (contract feature)
    .with_cancel(CancellationToken::new()) // flush-completing cooperative cancel
    .run()
    .await?;
```

### `stream_pages` and `batch_size`

`stream_pages(ctx, batch_size)` returns a `Stream<Item = Result<StreamPage, FaucetError>>`; each `StreamPage` is a chunk of records plus an optional bookmark. The default implementation chunks `fetch_*_incremental` in memory; sources that can stream natively (REST, CDC, query DBs with cursor pagination) override it to bound source-side memory at O(batch_size). `Pipeline::run` drives this internally — library users rarely call it directly.

- `DEFAULT_BATCH_SIZE` = `1000`, `MAX_BATCH_SIZE` = `1_000_000`.
- `validate_batch_size(n)` enforces the range with `FaucetError::Config` for config-load-time validation.
- **`batch_size = 0` is the "no batching" sentinel** — sources emit the entire result set in a single `StreamPage` (and sinks that expose their own `batch_size` accept whatever upstream hands them without re-chunking). Use it for small lookup tables or bulk-load sinks (SQL `COPY`, BigQuery load jobs).

### Cooperative cancellation

`Pipeline::with_cancel(CancellationToken)` (and `RunStreamOptions::with_cancel`) attach a cancel token. When cancelled mid-run, the page loop stops at the next page boundary, **flushes the sinks** (so a buffered Parquet/S3 sink writes its footer instead of orphaning the file), and returns `Ok` with the partial result. `CancellationToken` is re-exported from `faucet-core`, so callers need not add `tokio-util`.

Under Tokio, the source and topology await whole-page transforms on the
blocking pool, with concurrency bounded by host parallelism. When the caller
cancels that wait, the unfinished page cannot reach the sink. An already
running synchronous transform can continue until its engine or closure returns.

## Transforms

Transform records as they flow through the pipeline. `RecordTransform` covers per-record (1→1) operations; stage-level variants add filter, explode, and CDC-unwrap.

```rust
use faucet_core::{KeyCaseMode, KeyCollision, RecordTransform};

// Flatten nested objects: {"user": {"id": 1}} -> {"user__id": 1}
RecordTransform::Flatten { separator: "__".into() };

// Convert keys to snake_case (or camel / pascal / kebab / screaming_snake / dot)
RecordTransform::KeysCase { mode: KeyCaseMode::Snake, on_collision: KeyCollision::Error, suffix_keys: vec![] };

// Regex key renaming
RecordTransform::RenameKeys { pattern: r"^_sdc_".into(), replacement: "".into() };

// Custom closure
RecordTransform::custom(|record| record);
```

Built-in `RecordTransform` variants (each feature-gated `transform-<name>`; the `transforms` aggregate enables all): `flatten`, `rename_keys` (regex), `keys_case`, `select`, `drop`, `set`, `rename_field`, `cast` (`CastType` + `CastOnError`), `redact`, `value_case` (`ValueCaseMode`), `spell_symbols`, plus `Custom` closures.

Reshape transforms compile to an object-safe `TransformStage::Custom` (1→0..N), so they need no dedicated stage-enum variant: `UnpivotSpec` (wide/map → long), `TreeFlattenSpec` (recursive report tree / matrix → one row per leaf — the nested accounting-report shape; feature `transform-tree-flatten`). Build one with `spec.into_stage()?`.

Stage-level transforms (`TransformStage`, in the `stage` module): `Map(RecordTransform)` (1→1), `Filter` (1→0|1), `Explode` (1→0..N), `CdcUnwrap` (normalize a CDC envelope into a flat row + `__op` marker — the standard pairing for an upsert sink), and `PageFn` (whole-page closure). Attach any set of stages to any source with `TransformingSource` — the canonical way library callers add transforms:

```rust
use faucet_core::{TransformingSource, TransformStage, RecordTransform};

let stages = vec![TransformStage::Map(
    RecordTransform::Flatten { separator: "__".into() }.compile()?,
)];
let wrapped = TransformingSource::new(source, stages);
```

## Backend calls: `CallContext`, `http::Client`, batching

Every call a connector makes to its backend runs through
`faucet_core::io::CallContext` (RFC 0013, #880). `ctx.call(op, || fut)` applies
the per-attempt timeout (`DEFAULT_CALL_TIMEOUT`, 300 s, unless set), the run's
deadline, classified retry under a `RetryPolicy` (a
`FaucetError::RateLimited(wait)` waits the time it states; an optional
separate rate-limit budget), cancellation, round-trip metering (`op` is the
`faucet_*_roundtrips_total` label) and redaction of the returned error.
`ctx.wait(d)` is the cancel- and deadline-aware pause for poll intervals.

A connector keeps a `CallSlot`: its own settings from config, plus the context
the pipeline installs through the defaulted `Source::set_call_context` /
`Sink::set_call_context` (every wrapper forwards it). The pipeline's context
carries the round-trip recorder, any deadline from
`Pipeline::with_call_context`, and — for a source only — the run's cancel
token; it never carries a retry policy.

```rust
use faucet_core::io::{CallContext, CallSlot};
use faucet_core::http::Client;

let client = Client::builder().timeout(std::time::Duration::from_secs(30)).build()?;
let calls = CallSlot::new(CallContext::new().with_retry(faucet_core::RetryPolicy::default()));
let resp = client.execute(&calls.get(), "page", || client.get("https://api.example.com/items")).await?;
let body: serde_json::Value = client.json(resp).await?;
```

`faucet_core::http::Client` wraps reqwest: redirects followed by faucet, which
drops credential headers (and never replays a body) on a hop to another
origin; bounded buffered reads (`max_response_bytes`, 1 GiB default); one
status-error shape. A client built for **writes** (`ClientBuilder::refuse_method_changing_redirects(true)`) never carries a non-`GET`/`HEAD` request through a redirect that drops or changes it: a `301` / `302` / `303` answer, or a `307` / `308` whose body cannot be replayed (another origin, including `http` to `https`), is a non-retriable `HttpStatus` naming the status and target origin, so a login page or ingress redirect cannot make a `POST` look delivered. A same-origin `307` / `308` still replays. For a plain reqwest client (`build_reqwest`), `http::refuse_followed_redirect(sent_url, &response)` fails a write answered from another URL. `faucet_core::batching` re-chunks under the `batch_size`
contract (`chunks`, `into_chunks`) and bounds concurrency (`map_concurrent`,
`for_each_concurrent`, `ConcurrencyLimit`).

`batching::prefetch_ordered(items, concurrency, f)` fetches ahead on spawned
tasks and yields results in input order: at most `concurrency` items are
running or waiting to be yielded, the first error ends the stream and aborts
the rest, a panic becomes an error, and dropping the stream aborts its tasks.
The tasks keep running while the consumer writes the previous result, and
carry the caller's span, reference policy and non-finite counter. Use it only
for reads that are safe before the previous result is written (object bodies,
result partitions); never for a source whose read acknowledges or commits
(message consumers, a webhook answering on commit, feed deliveries, a Kafka
group member).

### TLS: private CAs and client certificates

`faucet_core::TlsOptions` is the shared `tls:` config block for connectors
that dial a TLS server themselves (Redis, NATS, Elasticsearch, #972 / #973):
`ca_cert_path` or `ca_cert_pem` (the only trust anchor when set),
`client_cert_path` + `client_key_path` (mutual TLS, both paths annotated
`x-faucet-resource: path`) and `insecure_skip_verify` (default `false`).
`validate(connector)` checks its shape without I/O; `load(connector)` reads the
files into a `LoadedTls` (PEM bytes, a `ClientPem` pair, the insecure flag),
logs a warning when verification is off, and fails with `FaucetError::Config`
on an unreadable or non-PEM file.

An HTTP connector applies it with `ClientBuilder::tls(&LoadedTls)`: the CA
replaces the platform roots (the same on every OS), the client certificate is
presented on every request, and `insecure_skip_verify` turns verification
off. A malformed certificate or key fails `build()` with `FaucetError::Config`.

```rust
let tls = config.tls.load("my-connector")?;
let client = faucet_core::http::Client::builder().tls(&tls).build()?;
```

`TlsClientConfig` remains the client-identity block of the `rest` / `xml` /
`graphql` sources.

A connector that opens a TLS connection through anything other than
`faucet_core::http::Client` (a database driver, a broker client, a WebSocket)
calls `faucet_core::ensure_crypto_provider()` before connecting. A build that
links two rustls providers otherwise has no default, and the first TLS connect
panics (#971). It is idempotent and keeps a provider the application installed.

The workspace `clippy.toml` disallows constructing reqwest clients directly and
`tokio::time::sleep` / `sleep_until` / `std::thread::sleep`; a sanctioned site
carries `#[allow(clippy::disallowed_methods)] // <reason>`.

## Resource annotations and reference policies

Mark a config field that names a local path, a URL or a program with
`#[schemars(extend("x-faucet-resource" = "path"))]` (`"url"`, `"command"`;
`"key"` for a path on the connector's own remote server, which a policy with
path roots refuses when it holds a `..` segment).
`faucet_core::resolve` reads the annotation back from a config schema
(`annotated_resources(schema, config)`, `declares(schema, kind)`) and checks
each value with a `ReferencePolicy`: an allow-list of path roots (compared
after symlinks resolve), URL schemes and hosts (link-local and cloud-metadata
hosts refused unless listed), environment variable names, secret-manager
schemes and whether a program may run. `ReferencePolicy::deny_all()` is the
default and `open()` allows everything but metadata hosts. `faucet serve` uses
it to confine configs a caller submits, so an annotated third-party connector
is confined without serve changes. A free-form string map names the keys
that hold a resource with `x-faucet-resource-keys` (`{"*endpoint*": "url",
"*_file": "path"}`, or `{"kind": "url", "syntax": "url-list"}` to name a key's
grammar too; an exact key wins over a pattern). Such a key that runs a program
does not make `declares(schema, Command)` true: it is reported only when a
config sets it. `AzureConnSettings::read` reads an Azure Storage connection
string with the Azure client's own rules (exact-case keys, last wins) and is
shared by the check and `faucet-common-azure`; `is_valid_azure_account_name`
is the service's account-name rule. Host-bearing values that are not URLs (`b1:9092,b2:9092`,
`Server=tcp:host,1433;…`, an Azure Storage connection string) are read for
their hosts. A field whose value is not a URL declares its grammar with
`#[schemars(extend("x-faucet-url-syntax" = "ado"))]` (`"oracle"`,
`"azure-conn"`, `"url-list"`); `annotated_resources` carries it on
`ResourceRef::syntax`, and `check` / `check_url_as` / `url_hosts_as` read the
value the way the connector's client does (`faucet_core::ado::parse` is the SQL
Server driver's connection-string grammar, shared with the MSSQL crate). A host
such a client dials as written is read with `literal_host` (only an ASCII host
is canonicalised), and a policy that compares hosts refuses a host holding
characters no host name can; `check_host_literal` judges a host a client
received from elsewhere (an MSSQL routing redirect). A
policy with path roots (one for configs a host does not trust) refuses a value
its grammar cannot read, a value from which no server can be read, and a value
longer than `MAX_SCREENED_LEN` (64 KiB). A `mongodb://` / `mongodb+srv://`
URI, in any field, is read with the MongoDB driver's own rules (hosts up to the
first `/` split on `,`, `.sock` hosts as paths, Unicode-folded option keys,
`tlsCAFile` / `tlsCertificateKeyFile` as paths, the TLS verification switches,
`authMechanism` / `ENVIRONMENT` identities as host credentials, `proxyHost` as
a host, a `+srv` name's parent domain against the host allow-list), and
`with_pinned_servers(true)` requires it to keep the driver on the server it
names (`directConnection=true` or `loadBalanced=true`). `check_url` judges a host by how it is written;
`check_url_resolved` also resolves it, and `faucet_core::http::Client`'s own
resolver drops link-local / metadata addresses at connection time
(`resolve::screen_resolved`), unless the policy lists that name exactly. `resolve::is_local_host(host)` tells whether a host names this machine or
its network (`localhost`, loopback, unspecified, private, shared, link-local or
metadata addresses), in any numeric spelling.

A connector whose own input can reach host files or the network — a SQL
engine that can `ATTACH` or `read_csv` — exposes a boolean switch that confines
it and marks it `#[schemars(extend("x-faucet-sandbox" = true))]`;
`resolve::sandbox_fields(schema)` reads the marked fields back, and a host
loading a config it does not trust forces each one on.

A connector that can authenticate with the identity of the host it runs on
(a cloud default credential chain, an instance or workload role, a local
credential file, OS authentication) answers which config fields select that
through its descriptor, `ConnectorDescriptor::new(..).with_host_identity(f)`
(`f: fn(&Value) -> Vec<String>`, read with `capabilities::config::tag_at` /
`str_at` / `non_empty_str_at` and other JSON-pointer readers). Where the answer
can also come from what the connector learns at run time, it adds
`.with_runtime_host_identity()` and calls
`resolve::require_host_credentials(connector, field)?` before building the
client. `resolve::host_credentials_allowed()` reads the current task's scope:
`resolve::with_host_credentials(allowed, fut)`, or the scoped reference
policy's `allows_host_credentials()` (`http::with_reference_policy` carries it,
`http::inherit_reference_policy` passes it to a spawned task); a task with no
scope is allowed unless the host called `resolve::deny_unscoped_host_credentials()`
(first call wins), as `faucet serve` does at startup.

Two helpers serve connectors built on object stores:
`resolve::store_options_host_identity(StoreKind, options)` reads an
`object_store`-style option map (any case, with or without the `aws_` /
`google_` / `azure_storage_` prefix) and names the key that reaches the host's
identity — a role, profile, metadata endpoint, container or workload identity,
even beside static keys — or `"credentials"` when the map names no credential
of its store. A staged load's `StagingSpec.credentials` (`StagingCredentials`:
`default`, `access_key`, `service_account_json_file`,
`service_account_json_inline`, `account_key`, `sas_token`, checked against the
location's scheme) builds the upload store through
`staging::build_object_store_with` / `object_store_for` /
`StageUploader::from_location_with`, which refuse the default chain where the
task may not use the host's identity; `staging_host_identity(config,
pointer)` is the descriptor's answer for a `staging:` block.

`faucet_core::object_path(key)` (feature `object-path`, provider-less; on with `staging`) turns a configured object key or prefix into the `object_store` path with every character kept raw (`Path::from` percent-encodes `%`, `#`, `[` … a second time, so the wire key differs from the configured one). Every object-store connector uses it; `crates/core/tests/object_path_scan.rs` fails on a `Path::from` of a non-literal key elsewhere.

## Config schema quality

`faucet_core::schema_quality` checks that a config schema is usable by the
tools that read it (`faucet schema`, `faucet init`, editors, generated SDKs).
It is pure: `check(target, &schema, &Options::default())` returns one `Finding`
per broken rule, each with a JSON pointer, the `Check` (`untyped`,
`description`, `union`, `format`, and the review item `enum`), a message, and
the owning type and field path. `inspect` also returns the `Waiver`s: the
annotations that state a reason. `assert_config_schema_quality(kind, &schema)`
is the test assertion (`faucet-conformance` re-exports it).

The annotations it reads are constants in `faucet_core::resolve`, set with
`#[schemars(extend("<keyword>" = "<value>"))]`:

| Constant | Keyword | On | Values |
|---|---|---|---|
| `OPAQUE_ANNOTATION` | `x-faucet-opaque` | a field that takes any JSON by design | the reason |
| `UNION_ANNOTATION` | `x-faucet-union` | a union with no `const` tag | `external`, `key:<name>`, `by-type`, `untagged:<reason>` |
| `UNIT_ANNOTATION` | `x-faucet-unit` | a duration-like number | `seconds`, `milliseconds`, `minutes`, `hours`, `days`, `unix-seconds`, `unix-milliseconds`, `none:<reason>` |
| `FORMAT_ANNOTATION` | `x-faucet-format` | a path, URL or host-like string | `uri`, `host`, `path`, `jsonpath`, `json-pointer`, `duration`, `email`, `object-key`, `name`, `pem` |

`schema_quality::UNITS` and `FORMATS` hold the value lists, and
`looks_like_resource(name)` is the one name test shared with the
`x-faucet-resource` lint. The rules are described in the
[connector authoring guide](https://faucet-hq.github.io/faucet-stream/extending/authoring-connectors/#schema-quality).

## Error types

`FaucetError` covers every failure mode:

| Variant | Use case |
|---------|----------|
| `Http(reqwest::Error)` | HTTP transport errors |
| `HttpStatus { status, url, body }` | Non-success HTTP responses (truncated body) |
| `Json(serde_json::Error)` | JSON parse/serialize errors |
| `JsonPath(String)` | JSONPath extraction failures |
| `Auth(String)` | Authentication errors |
| `RateLimited(Duration)` | 429 responses (wait duration from `Retry-After`) |
| `Url(String)` | URL construction/parse errors |
| `Transform(String)` | Record-transform compile/apply errors |
| `Config(String)` | Configuration / validation errors |
| `Source(String)` | Source-specific errors |
| `Sink(String)` | Sink-specific errors |
| `QualityFailure { check, message }` | A quality check failed under `abort` |
| `ContractViolation { version, message }` | A record breached the data contract under `on_breach: fail` |
| `State(String)` | State-store read/write/delete failures |
| `StateIncompatible { key, found, expected }` | A stored bookmark written by a newer release or another source (#736) — refused before the source is read |
| `Timeout { operation, after }` | A call did not finish within its bound (retriable) |
| `Cancelled { operation }` | A backend call was abandoned because the run was cancelled (#880) |
| `Custom(Box<dyn Error + Send + Sync>)` | Wrap any third-party connector error |

`FaucetError::is_retriable()` classifies transient failures (network errors, 5xx, 429); connectors retry through `CallContext::call` (see [Backend calls](#backend-calls-callcontext-httpclient-batching)). The `Custom` variant is intentionally permanent in the public API so connector authors can wrap their own error types without losing the chain.

## State stores (resume & bookmarks)

The `StateStore` trait is a minimal async key/value store over `Value` (`get` / `put` / `delete`). Sources that override `state_key()` opt into resumable runs: the pipeline reads the bookmark before fetching and persists the new one **only after the sink confirms** the batch.

| Backend | Crate | Use when |
|---------|-------|----------|
| `MemoryStateStore` | `faucet-core` | Tests, or runs that start fresh each time. |
| `FileStateStore` | `faucet-core` | One JSON file per key, written via atomic rename (crash-safe). |
| `RedisStateStore` | [`faucet-state-redis`](https://crates.io/crates/faucet-state-redis) | Shared bookmarks across hosts. |
| `PostgresStateStore` | [`faucet-state-postgres`](https://crates.io/crates/faucet-state-postgres) | Durable bookmarks in an existing Postgres. |

```rust
use faucet_core::{Pipeline, FileStateStore};
use std::sync::Arc;

let store = Arc::new(FileStateStore::new("./state"));
let result = Pipeline::new(&source, &sink)
    .with_state_store(store)
    .run()
    .await?;
```

State keys are validated via `state::validate_state_key`.

The file store synchronizes the directory chain on Unix before acknowledging
the first write. Publication and deletion of long keys share the same file
lock so their lookup sidecars stay consistent.

The built-in stores support `compare_and_delete(key, expected)` to clear a
key only while it holds the expected value. Standalone runs use it to remove
their lease while preserving a successor's lease. Custom stores can advertise
atomic deletion through `supports_compare_and_delete`. A store without it
uses the CLI's conditional null marker on release.

When a leased CLI invocation observes lease loss, the pipeline refuses new
governed writes, flushes and checkpoint writes. A request already dispatched to
a backend may still complete. Ordinary cooperative cancellation still drains
buffered output.

Runtimes that drive many pipelines build their keys with `StateKey` (#882): a
typed key from its components (tenant, pipeline, row, parent key, shard, a
`KeySuffix` marker) with one rendering,
`[{tenant}::]{pipeline}::{row}[::{sub}][::{shard}][::{suffix}]`. The rendering
is versioned by `KEY_SCHEME_VERSION`; `StateKey::legacy_renderings()` lists the
keys earlier schemes rendered, and `migrate_state_key(store, key, candidates)`
moves a value left under one of them to the current key (only while the current
key is empty), so a rendering change never turns a resumable pipeline into a
first run.

```rust
use faucet_core::{KeySuffix, StateKey};

let key = StateKey::invocation("orders", "lines").with_parent_key("42");
assert_eq!(key.render(), "orders::lines::42");
let sla = key.with_suffix(KeySuffix::Sla);
assert_eq!(sla.render(), "orders::lines::42::__sla__");
// A typed parent key (scheme 3): the number 42 and the string "42" differ.
let num = StateKey::invocation("orders", "lines").with_parent_value(&serde_json::json!(42));
assert_eq!(num.render(), "orders::lines::_n.42");
```

The pipeline stores each bookmark in a **versioned envelope** (#736,
`state_version`): `{ "faucet_state": 1, "owner": <connector_name>, "schema":
<state_schema>, "data": <bookmark> }`. On resume it refuses
(`FaucetError::StateIncompatible`) a value from a newer release or another
source, migrates an older shape through `Source::migrate_state`, and reads a
bare pre-envelope value as schema 0. `Pipeline::with_legacy_state_writes(true)`
writes the bare value instead — for a mixed-version cluster.

## Dead-letter queue (DLQ)

`Pipeline::with_dlq(DlqConfig)` attaches an optional DLQ sink. The streaming loop calls `Sink::write_batch_partial` per page; rows that come back `Err` are wrapped in a fixed-shape envelope (`build_envelope`) and routed to the DLQ before the page bookmark advances. `OnBatchError` controls the policy when a sink can't report per-row results: `propagate` aborts the run; `dlq_all` routes the whole failed page. Sinks override `write_batch_partial` to expose per-row results (BigQuery `insertAll`, Elasticsearch `_bulk`).

## Governance (RFC 0013)

The data-flow policy (`policy` feature) judges each destination through a
`SinkFacts` (`SinkFacts::new(id, kind, attributes)`). Facts built
`.unattested()` (attributes the policy owner did not write, such as a config
a caller submitted to a server) never satisfy a `require` rule — the violation
is `MissingAttribute { attribute, unattested: true }` — and every rule scoped
by `when.sink` attributes applies to them.

`faucet_core::Governance` carries every guarantee a run is held to — masking,
quality, contract, schema drift, the data-flow policy, budget, profiling,
metadata columns, metering, resilience, cancellation and the DLQ — and
assembles them in one canonical order. Wrap the destination with
`sink_builder()` and attach the value with `Pipeline::with_governance`:

```rust,ignore
let governance = Governance::new()
    .with_masking(masking)
    .with_budget(BudgetSpec { max_records: Some(1_000_000), ..Default::default() })
    .with_dlq(DlqGovernance::new(dlq).with_facts(dlq_facts))
    .with_cancel(cancel)
    .without(Pass::Profiling, "a backfill would skew the baseline");
let sink = governance.sink_builder().build(Box::new(destination));
Pipeline::new(&source, &sink).with_governance(governance).run().await?;
```

Around the sink the order is `policy → profiling → [outer tap] → metadata →
[inner tap] → budget → destination` (`SINK_LAYERS`); per page it is masking →
quality → contract → drift. The DLQ is governed as a destination of its own:
masking rules naming it, the policy with its own attributes, the shared budget
and metering. A pass that does not apply is turned off with
`without(pass, reason)`, which is recorded (`opt_outs()`) and logged.

A budget covers a whole run. `with_budget(spec)` starts a run of its own;
`with_budget_state(spec, state)` counts against a `BudgetState` the caller
shares between every part of one run (matrix rows, fan-out children,
topology sink nodes): `BudgetState::for_run(&spec, started)` sets the run's
deadline, pages reserve their records and bytes under one lock (so
concurrent parts never overshoot, and a failed write gives its reservation
back), and a `BudgetLedger` (`with_ledger`) grants allowance in chunks when
parts run in other processes (`close()` returns what was not spent). Once the
budget is spent every part still running stops at its next page boundary;
`GovernedSink::budget_handle()` reports whether the budget stopped *this*
part, so one that finished earlier stays a success.

### Governed pages (RFC 0014)

The engine writes only `GovernedPage`s — pages that went through masking →
quality → contract → drift. Nothing outside `governance` can construct one,
and every write path inside the engine (row, columnar, native, exactly-once,
the DLQ writer) takes a governed value, so an ungoverned write inside core does
not compile. A sink receives one through `Sink::write_governed` (defaulted to
`write_batch_reported`). To govern a page outside a pipeline:

```rust,ignore
let out = governance.govern(records, &sink).await?;   // masking → quality → contract → drift
sink.write_governed(&out.page).await?;
```

The drift pass matches page fields to the destination's columns with the
sink's own rule, `Sink::column_matching()` (`ColumnMatching::Exact`,
`CaseInsensitive`, `FoldUnique`, `UpperFold`; default `Exact`), so a field that
differs from a column only by case under a folding rule is not drift.
`faucet_core::columns` holds the one lookup (`column_for_field`,
`field_for_column`, `canonical_record`); `drift::diff_schema_matching` /
`infer_page_schema_matching` are the matching-aware forms of `diff_schema` /
`infer_page_schema`.

## Family drivers (RFC 0014)

`faucet_core::driver` holds the small, I/O-only traits a connector implements
instead of the full `Sink` / `Source` lifecycle, and the adapters that turn
them into a `Sink` / `Source`:

| Trait | Adapter | The adapter drives |
|---|---|---|
| `SinkDriver` + `StagingDriver` / `CommitTokenDriver` / `CleanupDriver` / `SchemaDriver` / `RollbackDriver` / `ColumnarDriver` | `DriverSink` | capabilities derived from the groups present, the plain / reported / per-row write paths from one `write`, row accounting, the run's call context |
| `SourceDriver` | `DriverSource` | fetch, incremental fetch, page streaming, resume, the preflight probe |
| `MessageDriver` (+ `MessageTransactions`) | `MessageSinkDriver` → `DriverSink` | publish groups, the per-group deadline, rows a timeout or cancel leaves unconfirmed, the transactional exactly-once commit |
| `MessageConsumer` | `MessageSourceDriver` → `DriverSource` | acknowledging a page only after the pipeline wrote it |
| `HttpDriver` | `HttpSinkDriver` → `DriverSink` | per-record concurrency, array chunks, never reporting a delivered row failed |

A `MessageDriver` whose `publish` decides rows over several attempts or as
confirms arrive keeps them in a `RowOutcomes`: a request that fails as a whole
then fails only the rows still undecided, and a row nobody decided is never
reported delivered.

The SQL and object-store families live in their common crates
(`faucet_common_sql::SqlDriver`, `faucet_common_file::ObjectStoreDriver`).

```rust,ignore
pub struct AcmeSink { inner: DriverSink<AcmeDriver> }
#[async_trait] impl Sink for AcmeSink { forward_sink!(inner); }
```

The `Sink` hooks the drivers replace are deprecated since 1.14.0
(`begin_overwrite`, `commit_overwrite`, `abort_overwrite`,
`overwrite_staging_exists`, `write_batch_idempotent`,
`write_batch_idempotent_reported`, `last_committed_token`, `cleanup_scope`);
they keep working until 2.0 (#888). See
[Authoring connectors](https://faucet-hq.github.io/faucet-stream/extending/authoring-connectors/#start-from-a-family-driver).

## Row accounting

Every row offered to a sink is accounted for: `offered = accepted + coalesced +
skipped + failed + quarantined + dropped`. The pipeline writes through
`Sink::write_batch_reported`, whose default wraps `write_batch`'s count
(crediting a keyed sink's merged rows as coalesced); a shortfall fails the page
with `FaucetError::RowsUnaccounted` before its bookmark advances. The
exactly-once path does the same through `Sink::write_batch_idempotent_reported`
(default: `write_batch_idempotent`'s count): a short report fails the page after
the sink committed its token and before the bookmark is persisted, so the next
run resumes from the sink's watermark and the run is never reported green.
`Pipeline::with_row_accounts(Arc<RowAccounts>)` exposes the counts, including
`non_finite` — values with no JSON rendering a source wrote as `null`.
Two typed write failures are never dead-lettered, whatever `on_batch_error` says,
and never retried by the resilience layer: `FaucetError::ConsumerClosed` (the
consumer of a sink such as stdout went away; `faucet run` exits 0 quietly when
that is the run's only failure) and `FaucetError::OutcomeUnknown` (a write whose
outcome cannot be known and must not be resent in the run, for example an
ordered FIFO queue). Both fail the page before its bookmark advances, like
`BudgetExceeded`, `PolicyViolation` and `RowsUnaccounted`.
The pipeline refuses malformed stored watermarks before skipping or writing a
page. Existing sequence-only watermarks remain readable.

## Value fidelity

`fidelity` is the single definition of how a typed backend value becomes JSON
(RFC 0013, #885): exact decimals and integers past `i64`/`u64` as strings,
floats with `NaN`/`±Infinity` as a counted `null`, binary as base64, instants
as RFC 3339 with an offset at the unit's precision. Every built-in connector
renders through it; a connector author should too:

```rust
use faucet_core::fidelity;

assert_eq!(fidelity::decimal_from_i128(150, 2), serde_json::json!("1.50"));
assert_eq!(fidelity::integer_i128(1 << 70), serde_json::json!("1180591620717411303424"));
assert_eq!(fidelity::binary(&[0, 255]), serde_json::json!("AP8="));
// A JSON payload, every number exact.
let v = fidelity::from_str(r#"{"id": 18446744073709551616}"#).unwrap();
assert_eq!(v["id"], serde_json::json!("18446744073709551616"));
```

`Pipeline::run` counts the non-finite values a run's source wrote as `null`
(`RowAccountsSnapshot::non_finite`, `faucet_fidelity_non_finite_total`). See
the [value fidelity reference](https://faucet-hq.github.io/faucet-stream/reference/value-fidelity/).

`fidelity::f32_cursor_bound(&bookmark)` is what an incremental SQL source
compares a single-precision cursor column with (#1114). A bookmark read from
such a column holds the shortest decimal (`0.7`), which a double comparison
puts above the stored `0.699999988…`. The bound is `min(D, F)`: `D` the
bookmark as a double, `F` its decimal text parsed once as an `f32`. It is the
row's exact value for an `f32` column and never above the bookmark for any
other type. `None` for integers, non-numeric strings and other values. Send it
to the server bit-exact, never as text to cast.

## Dates, times and zones (`faucet_core::time`)

One boundary for every instant, clock, civil value and zone (#1093):
`Timestamp` (UTC, nanoseconds; serializes exactly as `chrono::DateTime<Utc>`
does), `Span`, `OffsetClock`, `CivilDate` / `CivilTime` / `CivilDateTime`,
and `Zone` / `LocalTime` behind the `time-zones` feature. Today they wrap
`chrono`, so output is identical; the library underneath can change in this
one module. Range constructors return `Option`, parsers return `TimeError`
(converts into `FaucetError`). `OffsetClock::format_chrono_strftime` keeps the
chrono strftime grammar `${now.strftime}` documents. New code should take and
return these types rather than chrono ones.

Named zones (`time-zones`) resolve through jiff's bundled IANA tzdata
(`TZDATA_VERSION`, e.g. `2026f`; the host's zoneinfo is never read), not
chrono-tz, whose last release bundles tzdata 2025b (#1116). `Zone::parse` is
exact-case, `Zone::is_fixed` tells a fixed offset, and `Zone::resolve_local`
reports an offset for a civil time only when it is the offset in force at the
instant it names, so a fold or gap is never invented. The hidden `ChronoZone`
adapter hands a `Zone` to code that takes a `chrono::TimeZone`.
`TzdataVersion` parses and orders release names; `changed_since_2025b` lists,
per zone, the UTC intervals where tzdata 2025b and the current release
disagree (frozen, see `src/time/fixtures/README.md`), for state written by
releases on 2025b. Arrow renderings keep using arrow's `Tz` (chrono-tz); this
workspace builds it from `vendor/chrono-tz` with the same tzdata, and the
tests fail unless both databases name the release in
`supply-chain/tzdata-version` and agree on every offset 1970–2099.

## Declared column types

A source that knows its column types implements `Source::declared_columns`,
returning a `DeclaredColumns` of `DeclaredColumn { name, logical_type,
nullable }` (`LogicalType`: `Int64`, `Float64`, `Bool`, `String`,
`Decimal { precision, scale }`, `Date`, `Time`, `Timestamp { tz }`, `Uuid`,
`Bytes`, `Json`; `LogicalType::from_sql_type` maps SQL type names) and declares
`declared_columns` in its capabilities. `Pipeline::run` hands it to a sink that
declares `declared_types` through `Sink::set_declared_columns` before the first
write (reshaped when a masking pass sits in between; `TransformingSource`
reshapes it for any stage but a filter). A creating sink keeps it in a
`DeclaredSlot` and plans with `plan_columns_declared` /
`plan_keyed_columns_declared` / `plan_table_declared`, which set
`PlannedColumn::declared`; its `complete_run` creates the empty typed table when
nothing was written and the declaration is complete. See
`docs/site/src/content/docs/reference/value-fidelity.md#declared-column-types`.

## Effectively-once delivery

`DeliveryMode` (`AtLeastOnce` default, or `ExactlyOnce`) controls run semantics. Under `ExactlyOnce` the pipeline assigns a monotonic fixed-width commit token (`format_token(seq)`) to each bookmark-carrying page and calls `write_batch_idempotent(records, scope, token)`; the sink commits records **and** token atomically. On resume, `last_committed_token(scope)` is consulted to skip already-committed pages.

Effectively-once requires a **deterministic-replay source** (`supports_exactly_once() == true` — CDC sources) and an **idempotent sink** (`supports_idempotent_writes() == true`). The bookmark + sequence persist together via `wrap_state(bookmark, seq)` / `unwrap_state(value)`.

## Write modes (upsert / delete)

`faucet_core::write_mode` is the unified upsert layer. `WriteSpec` (`write_mode` + `key` + `delete_marker`) flattens into a capable sink's config; `plan_writes(page, &spec) -> WritePlan { upserts, deletes, failed }` is the single partitioning routine (last-write-wins dedup by `key`; missing/null-key rows → `failed` for DLQ/abort). `plan_writes_borrowed` / `plan_writes_exact_borrowed` / `plan_writes_ordered_borrowed` return a `WritePlanRef` whose `upserts` borrow the page instead of copying it when the plan would only repeat the page (no failed row, no repeated key, every row an upsert, no row carrying the delete-marker field); any other page gets the same owned rows `plan_writes` builds, and `into_owned()` gives the `WritePlan`. Sinks advertise support via `supported_write_modes()`. Helpers: `key_to_doc_id`, `key_to_filter`, `KeyTuple`.

## Data-quality checks

Add a `quality:` block (sibling of `transforms:` and `dlq:` under `pipeline:`) to assert invariants on every page before records reach the sink. The quality pass runs **after** transforms and **before** `write_batch`: per-record checks partition the page into survivors and quarantined rows, then per-batch checks run over the survivors. Quarantined rows are routed to the DLQ.

Enable with the `quality` Cargo feature (base) or `quality-jsonschema` (adds the `json_schema` record check).

### Check catalog

**Per-record checks** — each record is evaluated in declared order; first failure wins. `on_failure` may be `quarantine` (route the row to the DLQ) or `abort` (fail the run with `FaucetError::QualityFailure`).

| Check | Key config fields | Passes when | Missing field |
|---|---|---|---|
| `not_null` | `field`, `treat_missing_as_null` (default `true`) | value present and non-null | fail (pass iff `treat_missing_as_null: false`) |
| `not_empty` | `field` | value is a non-empty string after `trim()` | fail |
| `regex_match` | `field`, `pattern` | value is a string matching `pattern` | fail |
| `value_in_set` | `field`, `values: [...]` | value is in `values` (exact JSON equality) | fail |
| `not_in_set` | `field`, `values: [...]` | value is NOT in `values` | pass (trivially not in set) |
| `compare` | `field`, `op` (`gt`/`gte`/`lt`/`lte`/`eq`/`ne`), `value` | ordering or equality holds | fail |
| `type_is` | `field`, `expected` (`boolean`/`number`/`string`/`array`/`object`/`null`) | JSON type matches | fail |
| `string_length` | `field`, `min?`, `max?` (at least one required) | char count in `[min, max]` | fail |
| `json_schema` *(quality-jsonschema feature)* | `schema` (JSON Schema doc) | record validates against `schema` | (whole-record check; always evaluated) |

`json_schema` is the most expressive check; its cost scales with schema complexity — for very large or deeply nested schemas on hot paths, prefer the granular checks above and benchmark your case.

**Per-batch checks** — evaluated per page over the survivors. `on_failure` for aggregate checks (`row_count`, `null_rate`, `distinct_count`) may be `abort` or `quarantine_batch` (route all current survivors to the DLQ, write nothing this page). `unique` is row-attributable and accepts `quarantine` or `abort`.

| Check | Key config fields | Passes when |
|---|---|---|
| `row_count` | `min?`, `max?` (at least one required) | survivor count in `[min, max]` |
| `null_rate` | `field`, `max: f64` (0.0–1.0) | null-or-missing rate ≤ `max`; zero survivors → 0.0 → pass |
| `unique` | `fields: [...]` (composite key, ≥1) | every survivor's key is unique within the page |
| `distinct_count` | `field`, `min?`, `max?` | distinct values of `field` in `[min, max]` |

### `on_failure` policies

| Policy | Meaning | Allowed on |
|---|---|---|
| `quarantine` | Route the specific offending row(s) to the DLQ; keep the rest | per-record checks; `unique` |
| `quarantine_batch` | Route all survivors of the page to the DLQ; write nothing this page | aggregate batch checks |
| `abort` | Surface `FaucetError::QualityFailure` and fail the run | every check |

**`quarantine` and `quarantine_batch` require a DLQ sink.** Configuring either without a `dlq:` block is rejected at config-load time with `FaucetError::Config`.

### Example (YAML, via the CLI)

```yaml
pipeline:
  source:
    type: rest
    config:
      base_url: https://api.example.com/v1
      path: /users
      method: GET
      auth: { type: bearer, config: { token: "${env:API_TOKEN}" } }
      pagination: { type: Cursor, next_token_path: $.meta.next_cursor, param_name: cursor }

  transforms:
    - type: keys_case
      config: { mode: snake }

  quality:
    record:
      - type: not_null
        field: id
        on_failure: abort
      - type: regex_match
        field: email
        pattern: '^[^@\s]+@[^@\s]+\.[^@\s]+$'
        on_failure: quarantine
    batch:
      - type: row_count
        min: 1
        on_failure: abort
      - type: unique
        fields: [id]
        on_failure: quarantine

  dlq:
    sink:
      type: file
      config: { path: ./dlq/quality_failures.jsonl }
    max_failures_per_page: 50
    max_failures_total: 500

  sink:
    type: postgres
    config:
      connection_url: "${env:PG_URL}"
      table_name: users
      column_mapping: { jsonb: { column: data } }
      batch_size: 500
```

### Quality — Rust API

```rust
use faucet_core::{Pipeline, CompiledQuality, QualitySpec};

let quality_spec: QualitySpec = serde_json::from_value(/* ... */)?;
let compiled = CompiledQuality::compile(&quality_spec)?;
let result = Pipeline::new(&source, &sink)
    .with_dlq(dlq_config)   // required when any check uses quarantine
    .with_quality(compiled)
    .run()
    .await?;
```

The `cross_join` transform uses `max_product` as both a per-record and a
per-page output row limit.

## Data contracts

A `contract:` block (the `contract` Cargo feature) declares a **versioned
promise** about the pipeline's output — required fields, types, nullability,
enum sets, regex patterns, numeric/length bounds — enforced per page after the
quality pass and before the sink write. The contract-level `on_breach` policy
picks the enforcement: `fail` (default — abort on the first breach, writing
nothing from the page), `quarantine` (route breaching records to the DLQ,
write the rest), or `warn` (log + count, write everything). Compilation is
fail-fast: a malformed contract (bad regex, duplicate fields, constraints on
the wrong type) is a `Config` error at load time.

With schema drift set to `ignore`, a page fails if destination column
projection would remove a required contract field.

```yaml
contract:
  version: "1.0.0"
  on_breach: quarantine        # fail (default) | quarantine | warn
  allow_extra_fields: true
  fields:
    - { name: order_id, type: string, min_length: 1 }
    - { name: status, type: string, enum: [open, shipped, cancelled] }
    - { name: amount, type: number, min: 0, required: false, nullable: true }
```

### Contracts — Rust API

```rust
use faucet_core::{CompiledContract, ContractSpec, Pipeline};
use std::sync::Arc;

let spec: ContractSpec = serde_json::from_value(/* ... */)?;
let compiled = Arc::new(CompiledContract::compile(&spec)?);
let result = Pipeline::new(&source, &sink)
    .with_dlq(dlq_config)      // required when on_breach = quarantine
    .with_contract(compiled)
    .run()
    .await?;
```

Machine-readable exports for downstream consumers are plain functions:
`contract::to_json_schema(&spec)` (a standalone JSON Schema document) and
`contract::to_openlineage_facet(&spec, producer)` (an OpenLineage
`SchemaDatasetFacet`). The CLI surfaces them as `faucet contract --export`.

## PII masking

The `masking` feature adds a `MaskingSpec` policy that classifies sensitive
fields — by field-name pattern (regex over the dot-path), by value detector
(`email` / `credit_card` / `credit_card_loose` / `ssn` / `phone` / `phone_loose` / `ipv4`), or by explicit
field list — and rewrites them per action: `redact` (fixed mask), `hash`
(HMAC-SHA256 keyed / SHA-256 unkeyed; deterministic, so masked values stay
joinable), `tokenize` (short opaque token), or `partial` (reveal only the last N
chars). Detectors are anchored full-string matches. `credit_card` requires a
card network's prefix and length plus a valid Luhn checksum, so epoch
timestamps and most ids are left alone (ids that begin like a card number still
match about one time in ten); `credit_card_loose` is the Luhn-only matcher of
earlier releases. `credit_card`, `credit_card_loose` and `phone_loose` can
match a JSON number, so a policy holding any of them writes every number as a
string, keeping each column one type on every page. Transform errors never
quote a record value; see the masking cookbook for what masking covers.

The masking pass runs **first** — before the quality, contract, and drift passes
and before every sink write — so PII never reaches a sink, the DLQ, or a lineage
sample unmasked. It never fails a run or quarantines (matching fields are
rewritten in place), so no DLQ is required.

```rust
use faucet_core::{CompiledMasking, MaskingSpec, Pipeline};
use std::sync::Arc;

let spec: MaskingSpec = serde_json::from_value(/* ... */)?;
let compiled = Arc::new(CompiledMasking::compile(&spec)?);
let result = Pipeline::new(&source, &sink)
    .with_masking(compiled)
    .run()
    .await?;
```

## Config loading & schema

Load any `Deserialize`-able config from JSON files or environment variables:

```rust
use faucet_core::config::{load_json, load_env, load_env_file};

let config: MyConfig = load_json("config.json")?;          // from a JSON file
let config: MyConfig = load_env("MYAPP")?;                 // from MYAPP_* env vars
let config: MyConfig = load_env_file(".env", "MYAPP")?;    // .env file + env vars
```

For `Duration` config fields, use the provided serde modules:

```rust
#[derive(serde::Serialize, serde::Deserialize)]
struct MyConfig {
    #[serde(with = "faucet_core::config::duration_secs")]
    timeout: std::time::Duration,                         // u64 seconds
    #[serde(with = "faucet_core::config::duration_secs_option", default)]
    retry_delay: Option<std::time::Duration>,             // Option<u64>
}
```

All config structs derive `schemars::JsonSchema`; implement `config_schema()` with `schema_for!` so the CLI's `faucet schema source|sink <name>` and `faucet init` can introspect them:

```rust
use faucet_core::{schema_for, JsonSchema};

#[derive(serde::Serialize, serde::Deserialize, JsonSchema)]
struct MyConfig { url: String, batch_size: usize }

let schema = serde_json::to_value(schema_for!(MyConfig))?;
```

## Re-exports for connector authors

`faucet-core` re-exports the dependencies a connector needs, so a third-party crate depends only on `faucet-core`:

| Re-export | From | Why |
|-----------|------|-----|
| `async_trait` | `async-trait` | Implement the `Source` / `Sink` async traits |
| `serde_json`, `Value`, `json!` | `serde_json` | The record type and JSON literals |
| `schemars`, `JsonSchema`, `schema_for!` | `schemars` | Config-schema introspection |
| `Stream`, `async_stream`, `futures_core` | `futures-core` / `async-stream` | Implement `stream_pages` |
| `CancellationToken` | `tokio-util` | Name the token for `with_cancel` without adding `tokio-util` |

> **Keep `faucet-core` the only required dependency.** If your connector needs a new common dependency, propose re-exporting it from `faucet-core` rather than requiring every connector author to add it. Keep the `Source` / `Sink` traits object-safe (no connector-specific types or generics on methods) and `FaucetError::Custom` intact for third-party error wrapping.

## Wrapping a source or sink

A wrapper that holds another connector must forward every defaulted hook, or the
feature behind it turns off for everything it wraps. `forward_source!` /
`forward_sink!` generate the forwarding body of every hook inside the wrapper's
`impl` block; the wrapper writes only the hooks it changes and lists them (plus
any it deliberately leaves at the trait default) after `except`:

```rust,ignore
#[async_trait]
impl Sink for Stamped {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        self.inner.write_batch(&self.stamp(records)).await
    }
    forward_sink!(inner; except write_batch, write_batch_partial, write_batch_idempotent,
        supports_columnar, write_batch_columnar, native_load_capabilities, load_native);
}
```

An unknown name in `except` does not compile, so the list stays exact. Prove the
wrapper with `faucet_conformance::forwarding::assert_sink_forwards_every_hook` /
`assert_source_forwards_every_hook`.

## Modules

| Module | Contents |
|--------|----------|
| `traits` | `Source` and `Sink` async traits; `RowOutcome` |
| `local_outputs` | `LocalOutput`, `LocalOutputLog`, `probe_pre_existing` — the provenance a local-file sink records so faucet's retention GC deletes only files it created |
| `auth` | `AuthProvider`, `Credential`, `AuthSpec`, `SharedAuthProvider` |
| `pipeline` | `Pipeline`, `PipelineResult`, `StreamPage`, `run_stream`, batch-size constants |
| `error` | `FaucetError` enum + `is_retriable` |
| `config` | `load_json`, `load_env`, `load_env_file`, duration serde helpers |
| `transform` | `RecordTransform`, `CompiledTransform`, support enums (`CastType`, `CastOnError`, `KeyCaseMode`, `ValueCaseMode`) |
| `transforming_source` | `TransformingSource` — attach stages to any source |
| `forward` | `forward_source!` / `forward_sink!` — generate a wrapper's pass-through hooks (see below) |
| `stage` | `TransformStage`, `FilterSpec`, `ExplodeSpec`, `CdcUnwrapSpec`, `compile_stage` |
| `state` | `StateStore` trait, `MemoryStateStore`, `FileStateStore`, `validate_state_key` |
| `dlq` | `DlqConfig`, `OnBatchError`, `DlqReason`, `DlqStats`, `build_envelope` |
| `governance` | `Governance`, `GovernedSinkBuilder`, `GovernedSink`, `DlqGovernance`, `PolicyGovernance`, `Pass`, `OptOut`, `SINK_LAYERS` — one builder for every guarantee (#875, #870); `GovernedPage`, `GovernedEnvelopes`, `GovernedOutput` — the governed-page typestate (RFC 0014) |
| `driver` | `SinkDriver` (+ `StagingDriver`, `CommitTokenDriver`, `CleanupDriver`, `SchemaDriver`, `RollbackDriver`, `ColumnarDriver`), `DriverSink`, `SourceDriver`, `DriverSource`, `MessageDriver`, `MessageSinkDriver`, `MessageConsumer`, `MessageSourceDriver`, `RowOutcomes`, `HttpDriver`, `HttpSinkDriver` — family drivers (RFC 0014) |
| `columnar` | `scalar` (`ScalarKind`, `ScalarSchema`, `ScalarBatch`, `ScalarPager`, `ScalarGate`, `Reason`), `values_to_record_batch`, `record_batch_to_values`, `check_integral`, `binary_values_for_arrow_json` — JSON ⇄ Arrow (`arrow` feature). `Float32` / `Float16` render through `fidelity::float32` on both conversion paths; a null dictionary value renders `null` for every value type on both paths (the hop's dictionary guard is deleted once arrow-json carries apache/arrow-rs#12259, #1115). Binary columns read base64; a `FixedSizeBinary(16)` (UUID) column also reads a dashed UUID or 32 hex digits, which no base64 of 16 bytes can be |
| `accounting` | `WriteReport`, `RowAccounts`, `RowAccountsSnapshot` — per-page row accounting (#879) |
| `fidelity` | Canonical value renderings (#885) — `decimal_text`, `decimal_from_i128`, `decimal_from_pg_numeric`, `integer_*`, `number_text`, `float64` / `float32` (an `f32` is the shortest decimal that reads back as it, ties away from zero; it always converts back to the same `f32`), `binary`, `timestamp*`, `date`, `time`, `from_str` / `from_slice` / `parse_json`, `from_str_allow_non_finite` (bare `NaN` / `Infinity` as counted `null`), `non_integer_text`, `is_exact_decimal_type`, `NonFiniteCounter` |
| `json_numbers` | `parse_json_exact` / `JsonBigNumbers` — exactness of numbers in JSON text a database stored |
| `idempotency` | `DeliveryMode`, `format_token`, `parse_token`, `wrap_state`, `unwrap_state` |
| `state_version` | Versioned state envelope (#736) — `StoredState`, `wrap_versioned`, `peel_versioned`, `check_compat`, `resolve_for_source`, `StateCodec`, `VersionedStateStore` |
| `write_mode` | `WriteMode`, `WriteSpec`, `DeleteMarker`, `plan_writes`, `plan_writes_borrowed`, `WritePlan`, `WritePlanRef` |
| `quality` | Per-record / per-batch checks (`quality` / `quality-jsonschema` features) |
| `contract` | Versioned data contracts — `ContractSpec`, `CompiledContract`, `apply_contract`, JSON-Schema / OpenLineage exports (the `contract` feature) |
| `masking` | PII detection + column-level masking — `MaskingSpec`, `CompiledMasking`, `apply_masking` (and `apply_masking_counted`, the same masking with counts per rule instead of a hit list), `Detector`, `MaskAction`; `MaskingProof` / `proof::{rules_fingerprint, derive_key}` sign a DLQ envelope's `masking` object (`DlqGovernance::with_masking_proof`) (the `masking` feature) |
| `replication` | `ReplicationMethod`, `filter_incremental`, `max_replication_value`, `bookmark_after_pass` (`PassEnd`, `Truncation`, `ResumeRules`): the bookmark a paginated pass that stopped early (page cap, repeated cursor, loop) may keep |
| `retry` | `execute_with_retry` (exponential backoff + jitter) |
| `io` | `CallContext`, `CallSlot`, `DEFAULT_CALL_TIMEOUT` — the backend-call wrapper (#880); `CallContext::non_idempotent` retries only attempts that provably never took effect (a decline or a failed connect) |
| `http` | `Client`, `ClientBuilder`, `status_error`, `is_cross_origin`, `strip_credentials`, `ResponseTooLarge` |
| `tls` | `TlsOptions`, `LoadedTls`, `ClientPem` (server verification + client certificates), `TlsClientConfig` (HTTP-source mTLS), `ensure_crypto_provider` (the process-wide rustls provider) |
| `batching` | `chunks`, `into_chunks`, `map_concurrent`, `for_each_concurrent`, `prefetch_ordered`, `ConcurrencyLimit` |
| `schema` | `infer_schema` from record samples |
| `schema_quality` | `check`, `inspect`, `assert_config_schema_quality`, `Finding`, `Waiver`, `Options`: the config schema quality rules |
| `check` | `CheckContext`, `Probe`, `CheckReport` for `faucet doctor` |
| `observability` | Pipeline-internal `tracing`/`metrics` decorators; `install_observability` |
| `time-zones` | `faucet_core::time::Zone`: named IANA zones from the compiled-in database (pulls `jiff` with `jiff-tzdb`) |
| `compression` | `CompressionConfig`, `compress_buf` (the `compression` feature) |
| `file_format` | One format vocabulary for every file connector — `FileFormat` (incl. `from_path` extension detection), `decode` / `encode`, `ContainerDecoder` (Avro / ORC across many files, resolved against the first file's schema), `avro` (OCF read + write, explicit logical-type mapping, schema inference), `orc` (read-only, projection, stripe streaming, rejects timestamp conversions that would lose a value), `budget` (`DecodeBudget`: `max_decoded_bytes`, what one object or batch may decode to; `decode_bounded` / `decode_owned_bounded` / `ContainerDecoder::with_max_decoded_bytes` apply it to Avro and Excel). XLSX reads cached formula results and rejects a nonempty export ending in a blank-only record. |
| `util` | `quote_ident`, `extract_records`, `check_http_response`, `redact_uri_credentials`, `encode_url_component` (percent-encode one URL path segment or query value) |

Arrow materialization rejects duplicate field names in an object schema, and
JSON-to-Arrow conversion rejects fractional numbers in integer map values.
Name-based masking preserves the types of unrelated Arrow decimal columns.

## Feature flags

For Avro reads across files, `ContainerDecoder` checks the inferred reader
schema for fields that could be dropped at any depth. An explicit
`avro.schema` enables the projection that it declares. References to named
fixed Avro types retain their decimal precision and scale or UUID type.
When writing, a timestamp or time value with digits finer than the schema's
unit (`12:00:00.123456` into `time-millis`) is refused unless
`avro.allow_truncation: true`; a missing key on a nullable field with a
declared default writes the default; generated record names of an inferred
schema are kept unique (`_2`, `_3`, ...).

The shared XML codec accepts UTF-8 and BOM-marked UTF-16. A custom
`xml.record_element` selects the outermost matching descendants in document
order. If no descendant matches and the root matches, the root becomes one
record, including an empty string for an empty matching root. A non-empty
document with no match fails. XML writes require
unprefixed framing names and reject collisions after field-name sanitization.

Defaults: `transform-flatten`, `transform-rename-keys`, `transform-keys-case`.

| Feature | Enables |
|---------|---------|
| `transform-<name>` | One built-in transform (`flatten`, `rename-keys`, `keys-case`, `select`, `drop`, `set`, `rename-field`, `cast`, `redact`, `value-case`, `spell-symbols`, `filter`, `explode`, `cdc-unwrap`) |
| `transforms` | All built-in transforms |
| `quality` | The 12 base per-record / per-batch quality checks |
| `quality-jsonschema` | Adds the `json_schema` record check (pulls `jsonschema`) |
| `contract` | Versioned data contracts (the `contract:` config block + enforcement pass) |
| `masking` | PII detection + column-level masking (the `masking:` config block; pulls `regex`+`sha2`+`hmac`) |
| `signature` | `faucet_core::signature`: HMAC request signatures (`SignatureSpec`; `SignatureCheck::verify` checks a request, `SignatureCheck::sign` produces the header value a sender sets) and constant-time token comparison (pulls `hmac`+`subtle`) |
| `compression` | `CompressionConfig` + gzip/zstd helpers |
| `file-format-csv` / `-xml` / `-excel` | The CSV, XML and Excel codecs in `file_format`. CSV reserves CR and LF for record boundaries and rejects them as delimiters or quote characters. |
| `file-format-avro` | Avro Object Container Files (`apache-avro`) — read with an optional reader schema, write with a supplied or inferred schema and a `null` / `deflate` / `snappy` / `zstd` codec |
| `file-format-orc` | ORC reading (`orc-rust`, Arrow-native, so it turns on `arrow`); read-only by design |
| `file-formats` | All of the above |
| `observability-install` | `install_observability` (Prometheus exporter + tracing subscriber; `PrometheusConfig.idle_timeout` expires idle counter and histogram series), `observability::with_default_buckets` (faucet's histogram buckets for a recorder you build yourself), `observability::with_idle_timeout` + `prune_idle_series` (the same expiry for your own recorder) |
| `otel` | OTLP export of traces and metrics (`OtelSignal::Logs` is accepted in `export` for the CLI's durable log shipping, #806; this crate's installer does not export logs itself). A host that installs its own global subscriber first registers a `tracing_subscriber::reload` slot with `observability::otel::register_trace_layer_slot`; `install_observability` puts the OTLP trace layer there. A host that renders `/metrics` from its own Prometheus recorder installs `observability::install_prometheus_with_otel_metrics` to fan its metrics out to OTLP too. With `export: [metrics]` and no traces, `observability::otel::install_export_error_counter` fills that slot with the export-error counter alone (returns `false` without a slot or when it already holds a layer), so `faucet_otel_export_failures_total{signal="metrics"}` moves on real export failures |

> Connector authors: enable in your **own** `Cargo.toml` every feature your crate uses — the feature-isolation CI matrix builds each connector alone, so relying on workspace feature unification compiles locally but fails CI.

ORC decoded limits charge Arrow batches by their slice buffer sizes and whole-object
row decodes by the cumulative size of their JSON values. The reader may allocate
stripe buffers before the output is checked.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| `the trait Source is not object-safe` / can't `Box<dyn Source>` | You added a method with a generic or an associated type. Keep trait methods concrete; give new methods a default impl so existing connectors don't break. |
| Records aren't being transformed when driving a source from Rust | Transforms aren't part of the `Source` trait. Wrap the source with `TransformingSource::new(source, stages)` — there is no per-connector `add_transform`. |
| `FaucetError::Config: batch_size out of range` | `batch_size` exceeded `MAX_BATCH_SIZE` (1,000,000). Use `validate_batch_size` at load time; `0` is the valid "no batching" sentinel. |
| Bookmark never persists across runs | Your source returns `None` from `state_key()`, or no `with_state_store` was set. Override `state_key()` and read the bookmark via `apply_start_bookmark`. |
| `DeliveryMode::ExactlyOnce` rejected | The source isn't deterministic-replay (`supports_exactly_once()` is `false`) or the sink isn't idempotent (`supports_idempotent_writes()` is `false`). Effectively-once needs a CDC source + an idempotent sink + a state store + no DLQ. |
| Quality config rejected at load time | A `quarantine` / `quarantine_batch` policy was set without a `dlq:` block, or a regex / JSON Schema / bound is invalid — `CompiledQuality::compile` is fail-fast. Add a DLQ or fix the spec. |
| `Custom` errors lose their cause | Wrap with `FaucetError::Custom(Box::new(your_error))` — it implements `From<Box<dyn Error + Send + Sync>>` and preserves the chain. |
| Secret printed in logs | `Credential`'s `Debug` redacts secrets, but connector-specific debug logging is outside that boundary. Never run a secret-bearing pipeline at `FAUCET_LOG=debug`. |
| Buffered sink output lost on cancel | Use `Pipeline::with_cancel` (not a dropped future): cancellation flushes at the next page boundary so Parquet/S3 sinks finalize their output. |

## See also

- **Concepts & library guide:** <https://faucet-hq.github.io/faucet-stream/getting-started/concepts/> · <https://faucet-hq.github.io/faucet-stream/tutorials/library/>
- **Transforms cookbook:** <https://faucet-hq.github.io/faucet-stream/cookbook/transforms/>
- **State & effectively-once:** <https://faucet-hq.github.io/faucet-stream/cookbook/state/>
- **Upsert / write modes:** <https://faucet-hq.github.io/faucet-stream/cookbook/upsert/>
- **Quality checks & DLQ:** <https://faucet-hq.github.io/faucet-stream/reference/config/>
- **Related crates:** [`faucet-auth`](https://crates.io/crates/faucet-auth) (shared auth providers) · [`faucet-state-redis`](https://crates.io/crates/faucet-state-redis) / [`faucet-state-postgres`](https://crates.io/crates/faucet-state-postgres) (state backends) · [`faucet-stream`](https://crates.io/crates/faucet-stream) (umbrella) · [`faucet-cli`](https://crates.io/crates/faucet-cli) (the `faucet` binary)

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.

`util::query_records` borrows JSONPath matches from the input so callers can
apply limits before copying selected records.

## SQL scanner and call helpers

`util::sql_scan::Lex` has variants for ClickHouse, Oracle, GoogleSQL, Redshift and Databricks next to Postgres, MySQL, MSSQL, SQLite and a generic profile; `faucet_core::config::validate_pool_size` refuses a zero connection pool; `faucet_core::io::ready_first` runs a per-row read step that is usually already buffered without the call wrapper while keeping the wrapper for any step that would wait.
