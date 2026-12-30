# Authoring a connector

*How to build a source or sink that is fast, resumable, and ships cleanly — and every place you must wire it in.*

This is the contributor-facing companion to the user-facing
[authoring guide](../site/src/content/docs/extending/authoring-connectors.md) and the
[connector protocol spec](../spec/faucet-connector-spec-v0.md). Read those for
the external contract; read this for the *internal* conventions and the wiring
checklist that CI enforces.

A connector is a crate that implements `faucet_core::Source` or
`faucet_core::Sink`. The traits are object-safe on purpose (see the
[builder-pattern ADR](../adr/0003-builder-pattern.md)) — no associated types, no
generic methods — so `Box<dyn Source>` and `Box<dyn Sink>` work and third-party
crates need nothing but `faucet-core`.

## Crate layout

Every connector follows the same module split. Stick to it — reviewers expect it
and it keeps the "pure config vs. I/O" boundary clean:

```
crates/source/foo/
├── Cargo.toml        # version = "1.0.0"; per-crate keywords; docs.rs metadata
└── src/
    ├── lib.rs        # re-exports; first line is the docsrs attribute
    ├── config.rs     # config struct(s) — NO I/O, NO protocol logic
    └── stream.rs     # the ONE place that performs I/O (sink.rs for sinks)
```

- **`lib.rs`** — re-export the config + the `Source`/`Sink` type. **The very
  first line must be** `#![cfg_attr(docsrs, feature(doc_cfg))]` so docs.rs
  renders per-item feature badges (see
  `.claude/rules/publishing.md`).
- **`config.rs`** — the config struct and its sub-enums (auth, format,
  pagination). Derive `Serialize + Deserialize + JsonSchema`. **No I/O and no
  protocol logic here** — this file must be trivially unit-testable and is what
  `faucet schema` / `faucet init` introspect.
- **`stream.rs` / `sink.rs`** — the only file that touches the network or disk.
  Create reusable clients/pools in `new()` and store them on the struct; never
  build a client per call (see [performance](./performance.md)).

Optional helper modules (`auth/`, `pagination/`, `extract/`, `convert.rs`,
`schema.rs`, `state.rs`, `serde_helpers.rs`) hold pure logic that you can unit
test without a network.

New crates start at **`version = "1.0.0"`** — never `0.x` (a hard workspace
rule). Set per-crate `keywords` with the system name first; keep
`categories.workspace = true`; add the `[package.metadata.docs.rs]` block.

## Implement the trait

Minimum viable source:

```rust
#[async_trait]
impl Source for FooSource {
    async fn fetch_with_context(&self, ctx: &HashMap<String, String>)
        -> Result<Vec<Value>, FaucetError> { /* … */ }

    fn config_schema(&self) -> Value { schema_for!(FooConfig) }
    fn connector_name(&self) -> &'static str { "foo" }  // friendly, non-empty
}
```

`fetch_with_context` is the required method. The default `stream_pages`
chunks its result — which materializes everything first. **If the underlying
system has a native paging primitive (cursor, offset, scroll, log position),
override `stream_pages`** so memory stays O(batch_size). See
[stream-pages](../architecture/stream-pages.md) for the contract and
[batching](../architecture/batching.md) for `batch_size` semantics.

`connector_name()` must return a non-empty `&'static str` — it becomes the
`connector` metric label. Empty strings fall back to `"unknown"`.

### Mark the fields that name a resource

A config field that names a local path, a URL or a program the connector runs
carries an `x-faucet-resource` annotation:

```rust
#[schemars(extend("x-faucet-resource" = "path"))]   // or "url" / "command"
pub path: String,
```

`faucet serve` reads it from the schema and checks the value against the
operator's [reference policy](../site/src/content/docs/reference/http-api.md#reference-policy)
before running a config a caller sent, so your connector is confined with no
serve code. A field that only looks like a resource (an object key inside a
configured bucket, a URL path appended to a checked `base_url`) goes in
`scripts/resource-annotation-allow.txt` with a reason instead. A path on the
connector's own remote server that it joins into the names it reads or writes
(an SFTP directory or file-name template) is annotated `"key"`: under a
caller's policy it may not hold a `..` segment, and a fan-out record value in
it must stay one name.
`cli/tests/resource_annotations.rs` fails on an unannotated field whose name
looks like a resource, and on an allow-list entry that no longer matches one.
A `url` field whose value is not a URL also names its grammar, so the server
reads it the way your client does: `"x-faucet-url-syntax" = "ado"` (an ADO.NET
connection string), `"oracle"` (an Oracle connect string), `"azure-conn"` (an
Azure Storage connection string) or `"url-list"` (a `,`-separated broker or
server list), added to the same `extend(...)`.
After adding an annotation, regenerate `schemas/faucet.schema.json`.

A connector whose own input can reach past its declared resources — a SQL
engine whose query can `ATTACH` a file or `read_csv` a path — needs a boolean
switch that confines it, marked so the server can find it:

```rust
#[schemars(extend("x-faucet-sandbox" = true))]
pub sandbox: bool,
```

`faucet serve` forces every field marked this way to `true` in a config it did
not load from its own triggers file, wherever the connector appears (template,
row override, topology node, fan-out source, DLQ sink, …).

A setting that turns off verification of the peer (accept any TLS certificate,
skip the SSH host-key check) is marked `x-faucet-unverified`, and one that
authenticates with credentials held by the host (OS authentication, a local
wallet) is marked `x-faucet-host-credentials`. `faucet serve` refuses a
caller's config that turns either on (the first only without
`--allow-unverified-tls`):

```rust
#[schemars(extend("x-faucet-unverified" = true))]
pub insecure_skip_verify: bool,
#[schemars(extend("x-faucet-unverified" = ["trust_server_certificate"]))]
pub mode: TlsMode,
```

The value is `true` (a boolean field, or an enum variant whose tag matches), a
list of string values, or, on a string map, an object of key → values. A
connector must also build its connections only from its config: never let a
driver fill a missing password, user or certificate from the process
environment (see `faucet_core::libpq` for the PostgreSQL drivers).

A field whose value is a SQL statement the connector runs as written (a
source's `query`) is marked so a server that places values it did not author
into a config can tell it from a field that only shares the name (a GraphQL
document, a search filter):

```rust
#[schemars(extend("x-faucet-sql" = true))]
pub query: String,
```

A webhook or object-arrival trigger refuses a sender-chosen value that would
be the whole of such a field.

A numeric field that bounds what the connector holds in memory (a staging
buffer, a message size, a receive window) carries the largest value a config
the server did not author may set; `faucet serve` refuses `null`, `0` and
anything above it in such a config:

```rust
#[schemars(extend("x-faucet-caller-max" = 1_000_000))]
pub max_staged_records: Option<usize>,
```

When such a field's default is no bound, add `"x-faucet-caller-set" = true`:
`faucet serve` then also refuses a config that leaves it out.

A field that opens a listener is annotated `x-faucet-resource: listen`, so a
server holds it to its `--allow-listen` ranges.


### Say where a sink writes

A sink config field that says *where* the sink writes (a table, topic, index,
path, and the server, account or bucket that holds it) carries
`x-faucet-destination`: `"object"`, `"object:ci"` (an object name the backend
resolves case-insensitively) or `"connection"`. A field that makes the
destination come from each record carries `x-faucet-destination-dynamic`:

```rust
#[schemars(extend("x-faucet-destination" = "object"))]
pub table_name: String,
```

When a template's parameters are bound, `faucet` compares the annotated fields
(and nothing else) to refuse two streams that write one destination. A sink
with no annotation is compared by its whole config; list it with a reason in
`scripts/destination-annotation-allow.txt`. A connection struct merged with
`#[serde(flatten)]` cannot carry the annotation (the schema drops it), so
annotate the sink only when its connection fields are top-level.

### Config schema quality

Tools read a connector's config schema: `faucet schema`, `faucet init`, editor
completion and generated typed SDKs. A field with no type or no description
becomes "any" with no documentation there. So every config schema must meet
five rules. The checker is `faucet_core::schema_quality`; it changes no Rust
type and no serde behaviour, only rustdoc and `#[schemars(extend(...))]`
attributes.

| Rule | What it asks | How to meet it |
|---|---|---|
| Described | Every property has its own non-empty description. | A `///` doc comment on the field. A doc comment on the type does not describe the field. |
| Typed | No field is "any JSON": `{}` / `true`, an object with no declared fields, or an array or map of those. | Give it a type, or mark it `x-faucet-opaque` with the reason. |
| Unions | A `oneOf` / `anyOf` with an object branch is told apart by a property with a distinct `const` in each object branch (serde's internal and adjacent tagging do this). | Tag it, or name its class with `x-faucet-union`. |
| Units | A number named like a duration or an instant says its unit. | `x-faucet-unit`. |
| Formats | A string named like a path, URL, host or command says what its text is. | `x-faucet-resource`, or `x-faucet-format`. |

A sixth check is a review item and never fails a run on its own: a plain string
whose description lists its values (``One of `a`, `b` ``) should be an `enum`.

**Descriptions.** Three properties take their description from the enum
variant they belong to, so document the variant: the `const` tag property, the
content property of an adjacently tagged variant (`config` in
`{ type: bearer, config: { … } }`), and the single key of an externally tagged
variant. The fields inside `config` are ordinary fields and need their own doc
comments.

**`x-faucet-opaque: "<reason>"`** marks a field that takes any JSON by design.
The reason is shown as the field's documentation in generated code. It may sit
on the field, or on the `items` / map values of the field. It is refused on a
field that is typed.

```rust
/// JSON body sent with every request.
#[schemars(extend("x-faucet-opaque" = "arbitrary HTTP JSON body"))]
pub body: Option<Value>,
```

**`x-faucet-union`** goes on the enum (the node that holds the `oneOf` /
`anyOf`). The checker verifies every class except the last:

| Value | Meaning | Verified as |
|---|---|---|
| `external` | serde's default tagging: each object variant is `{ <variant>: … }`, unit variants are strings | one distinct key per object branch, every other branch a string |
| `key:<name>` | the presence of `<name>` selects one branch; the others carry a `const` tag | exactly one branch declares and requires `<name>`; the rest share a distinct `const`; every branch is an object |
| `by-type` | the branches differ by JSON type (`true` or a settings block; a number or an object) | no two branches accept the same JSON type (integer and number count as one) |
| `untagged:<reason>` | nothing tells the branches apart; a reader tries each | not verified; the reason is required |

```rust
/// How records map to columns.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[schemars(extend("x-faucet-union" = "external"))]
pub enum ColumnMapping {
    /// One JSON column holding the whole record.
    Json { column: String },
    /// One column per top-level field.
    AutoMap,
}
```

**`x-faucet-unit`** is required on an integer or number field whose name ends
in `_secs`, `_seconds`, `_ms`, `_millis`, `_mins`, `_minutes`, `_hours` or
`_days`, or whose last word is `timeout`, `backoff`, `interval`, `delay`,
`cooldown`, `ttl`, `duration` or `lifetime`. Values: `seconds`, `milliseconds`,
`minutes`, `hours`, `days`, `unix-seconds`, `unix-milliseconds`. The unit must
agree with the suffix (`_ms` takes `milliseconds` or `unix-milliseconds`). A
field whose name only looks like a duration takes `none:<reason>`.

```rust
/// Give up on a request after this long.
#[serde(with = "faucet_core::config::duration_secs")]
#[schemars(with = "u64")]
#[schemars(extend("x-faucet-unit" = "seconds"))]
pub timeout: Duration,
```

**`x-faucet-format`** is required on a string field (or list of strings) whose
name looks like a resource (`path`, `url`, `host`, `endpoint`, `database`,
`*_path`, `*_url`, `*_file`, `*_host`, …; the same name test the
`x-faucet-resource` lint uses) and that carries no `x-faucet-resource`. Values:

| Value | The text is |
|---|---|
| `uri` | a URI |
| `host` | a host or `host:port`, or a comma-separated list of them |
| `path` | a filesystem path |
| `jsonpath` | a JSONPath expression |
| `json-pointer` | an RFC 6901 JSON Pointer |
| `duration` | a duration written as text |
| `email` | an email address |
| `object-key` | a key or name template inside a bucket or container |
| `name` | a plain name (a database, a warehouse, a region) |
| `pem` | inline PEM text |

```rust
/// JSONPath to the array of records in each response.
#[schemars(extend("x-faucet-format" = "jsonpath"))]
pub records_path: String,
```

`x-faucet-format` describes the text; it does not confine it. A field that
names a local path, a URL the connector calls or a program it runs still needs
`x-faucet-resource`, which is what `faucet serve` checks against its reference
policy. For that lint, a format other than `path` or `uri` settles a field
without an allow-list line.

**Run the check.** `faucet new` scaffolds the assertion into
`tests/conformance.rs`; add it to an existing connector:

```rust
use faucet_conformance::assert_config_schema_quality;

#[test]
fn conformance_config_schema_quality() {
    assert_config_schema_quality("foo", &source().config_schema());
}
```

It lists every broken rule with a JSON pointer into the schema. From a binary
that compiles the connector in (a plugin registered with `run_main` counts):

```bash
faucet conformance --schema foo        # one connector
faucet conformance --schema --kind sink --json
```

The exit code is the number of findings (review items excluded), capped at 255.

**In this repository** the gate is `cli/tests/schema_quality.rs`. It runs the
checker over every schema target (each source, sink, transform and state store,
and each config block), and adds three things a third-party crate does not
need:

- **The ledger**, `scripts/schema-quality-allow.txt`. Every annotation that
  states a reason instead of tightening the schema has a line
  `<check> <owner> <path>  # reason`, with `check` one of `opaque`, `union`
  (`untagged:`), `unit` (`none:`) or `enum` (a review item kept open). The
  reason must equal the annotation text. `owner` is `<class>:<name>`
  (`source:rest`, `block:sla`) or `def:<TypeName>` for a shared type, and
  `path` is the field path the gate prints in brackets. A line no schema needs
  any more fails the test.
- **Snapshots**, `schemas/targets/<class>/<name>.json`: one file per target.
  A missing or stale snapshot fails; under the full build the comparison is
  exact, key order included. Regenerate them, and the composed
  `schemas/faucet.schema.json`, after any config change:

  ```bash
  cargo test -p faucet-cli --all-features --test schema_quality -- --ignored regenerate
  cargo test -p faucet-cli --all-features --test schema_config -- --ignored regenerate
  ```

- **The breaking-change classifier**, `scripts/schema-breaking.py`, which
  compares the snapshots with the newest `faucet-cli-v*` release tag in CI. A
  removed field, a new required field, a narrowed type or a removed enum value
  fails until the break is accepted in `schemas/breaking-accepted.txt`. See
  [`schemas/targets/README.md`](../../schemas/targets/README.md).

### Resumability

If your source can resume, implement two methods:

- `state_key()` → a stable, non-empty key (validated by `validate_state_key`).
- `apply_start_bookmark(bookmark)` → seek to the position encoded in the
  bookmark the pipeline read from the [state store](../architecture/state-management.md).

The pipeline handles the rest: it persists the bookmark **only after** the sink
durably wrote and flushed the page. You never call `StateStore::put` yourself.

### Capability opt-ins (all defaulted — implement only what applies)

| Capability | Trait methods | Notes |
|---|---|---|
| Exactly-once (source) | `supports_exactly_once`, `replay_guarantee`, `capture_resume_position` | Only for deterministic-replay sources (CDC, Kafka). See [idempotency](../architecture/recovery.md). |
| Exactly-once (sink) | `supports_idempotent_writes`, `write_batch_idempotent`, `last_committed_token` | Commit records + the commit token **atomically**. |
| Upsert / delete | `supported_write_modes`, and use `faucet_core::write_mode::plan_writes` | See the [write-mode](../site/src/content/docs/cookbook/upsert.md) cookbook. |
| Discovery | `supports_discover`, `discover` | Read-only, cheap catalog introspection only. |
| Sharding | `is_shardable`, `enumerate_shards`, `apply_shard` | PK-range or hash-of-key. |
| Schema evolution (sink) | `current_schema`, `supports_schema_evolution`, `evolve_schema` | Additive/widening DDL. |

Every one of these has a default implementation, so existing connectors never
break when a new capability lands. That is the whole point of the
[progressive-trait design](../adr/0003-builder-pattern.md).

### Backend calls

Route every backend call through a `faucet_core::io::CallSlot` /
`CallContext::call` and build HTTP clients with `faucet_core::http::Client`;
the workspace `clippy.toml` refuses `reqwest::Client::new` / `builder` and
`tokio::time::sleep` outside sanctioned sites. See
[Backend calls](../site/src/content/docs/extending/authoring-connectors.md#backend-calls-callcontext-httpclient-batching).
Call `faucet_core::ensure_crypto_provider()` before any TLS connect that does
not go through `faucet_core::http::Client` (#971).

## Wiring checklist (CI enforces most of this)

Implementing the trait is half the job. A connector isn't shipped until it's
wired into every surface. Miss one and a CI job — or a downstream user — breaks:

- [ ] **Registry feature** — add `source-foo` / `sink-foo` (`dep:faucet-source-foo`)
      to `crates/registry/Cargo.toml` and to its `source` / `sink` aggregate.
- [ ] **Umbrella feature** — add `source-foo` / `sink-foo` to `faucet-stream/Cargo.toml`,
      forwarding `faucet-registry?/source-foo`.
- [ ] **CLI feature** — add the matching feature to `cli/Cargo.toml`, forwarding
      `faucet-registry/source-foo`.
- [ ] **Dispatch** — add the arm to `build_source`/`build_sink` (and the
      `*_schema` / `*_descriptions` / `validate_*` / descriptor helpers) in
      [`crates/registry/src/connectors.rs`](../../crates/registry/src/connectors.rs),
      and the kind to its `FIRST_PARTY_SOURCES` / `FIRST_PARTY_SINKS`.
- [ ] **Registry index** — add a verified entry to
      [`cli/connectors/registry.json`](../../cli/connectors/registry.json), or the CLI
      `registry_index` test panics under `--all-features` (and
      `first_party_kinds_match_the_verified_index` fails).
- [ ] **CI matrix** — add the connector to the `feature-check` matrix in
      `.github/workflows/ci.yml` (feature-isolation builds each connector alone).
- [ ] **Own dep-features** — the crate must enable in *its own* `Cargo.toml`
      every feature of a dependency it uses. Feature unification hides this
      locally but the isolation matrix catches it (see [common-mistakes](./common-mistakes.md)).
- [ ] **Schema quality**: every config field described, typed or marked
      opaque, with unit and format hints ([Config schema quality](#config-schema-quality));
      regenerate `schemas/targets/` and `schemas/faucet.schema.json`.
- [ ] **README** — crate `README.md` with config fields, auth, defaults.
- [ ] **Docs site** — the capability matrix in
      `docs/site/src/content/docs/reference/connectors.md`, plus a `cli/examples/*.yaml`.
- [ ] **Shipped example validates** — the example must pass the
      `cli_end_to_end` validate test (use literal hosts, not `${env:VAR}`
      unless the var is in the allowlist).

The full docs-sync trigger table is in
`.claude/rules/maintenance.md`.

## Related

- [Connector SDK](../architecture/connector-sdk.md)
- [Stream pages](../architecture/stream-pages.md)
- [State management](../architecture/state-management.md)
- [Performance](./performance.md)
- [Testing](./testing.md)
- [Common mistakes](./common-mistakes.md)
- [Connector spec (FCP v0)](../spec/faucet-connector-spec-v0.md)
