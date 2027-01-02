//! Configuration types for the Apache Iceberg sink.
//!
//! ## Write mode
//!
//! The `write_mode` field accepts the shared [`faucet_core::WriteMode`] enum
//! (`append` | `upsert` | `delete`). Only `append` is supported at runtime in
//! v1; `upsert` and `delete` deserialise successfully but are rejected by
//! [`IcebergSink::new`](crate::sink::IcebergSink::new) with a typed
//! `FaucetError::Config`. Equality-delete upsert is tracked in
//! [#179](https://github.com/faucet-hq/faucet-stream/issues/179) and is
//! blocked on upstream iceberg-rust adding a replace/overwrite transaction action.

use std::collections::HashMap;
use std::fmt;

use faucet_core::{FaucetError, WriteMode};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

// ── Catalog config ────────────────────────────────────────────────────────────

/// Configuration fields shared by every catalog variant.
///
/// Individual variants carry the same fields so `CatalogConfig` stays a
/// well-typed tagged enum without a separate inner struct (which would make
/// the JSON Schema less readable).
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[serde(deny_unknown_fields)]
pub struct CatalogInner {
    /// Catalog endpoint URI.
    ///
    /// For REST: `https://catalog.example.com`.
    /// For HMS: `thrift://hms:9083`.
    /// For SQL: the JDBC/SQLx connection string, e.g. `postgres://…`.
    #[serde(default)]
    #[schemars(extend("x-faucet-resource" = "url"))]
    pub uri: Option<String>,

    /// Object-storage warehouse root, e.g. `s3://lake/warehouse`.
    #[serde(default)]
    #[schemars(extend("x-faucet-resource" = "path"))]
    pub warehouse: Option<String>,

    /// REST bearer token or other catalog-specific credential.
    ///
    /// Redacted in `Debug` output — never logged.
    #[serde(default)]
    pub credential: Option<String>,

    /// Arbitrary catalog properties passed through to the catalog builder
    /// and the warehouse file IO (e.g. S3 region, endpoint, access key).
    /// Keys that name an endpoint (`*endpoint*`, `*uri`, `*url`, a proxy,
    /// `gcs.service.host`, `gcs.service.path`) or a local file (`*-file`, `*_file`, `*.file`,
    /// `warehouse`) are checked like the typed fields by a host that confines
    /// configs (`faucet serve`).
    #[serde(default)]
    #[schemars(extend("x-faucet-resource-keys" = {
        "*endpoint*": "url",
        "*uri": "url",
        "*url": "url",
        "*proxy*": "url",
        "gcs.service.host": "url",
        "gcs.service.path": "url",
        "*-file": "path",
        "*_file": "path",
        "*.file": "path",
        "warehouse": "path"
    }))]
    pub properties: HashMap<String, String>,

    /// REST catalog only: how the catalog should give faucet access to table
    /// storage. `vended_credentials` asks for short-lived storage credentials
    /// with each table (it sends `X-Iceberg-Access-Delegation:
    /// vended-credentials`). A catalog that hands them out unasked needs no
    /// setting. Refused on the `glue`, `sql` and `hms` catalogs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_delegation: Option<faucet_common_iceberg::AccessDelegation>,
}

/// Iceberg catalog type and its connection settings.
///
/// Uses serde's internally-tagged enum: the JSON/YAML `type` key selects the
/// variant. Each variant carries the same inner fields (`uri`, `warehouse`,
/// `credential`, `properties`); the relevant set differs per catalog type and
/// is documented in each variant.
///
/// | Variant | Cargo feature required   |
/// |---------|--------------------------|
/// | `rest`  | `catalog-rest` (default) |
/// | `glue`  | `catalog-glue`           |
/// | `sql`   | `catalog-sql`            |
/// | `hms`   | `catalog-hms`            |
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CatalogConfig {
    /// Apache Iceberg REST catalog. `uri` is the catalog endpoint; `credential`
    /// becomes the REST bearer token.
    Rest(CatalogInner),

    /// AWS Glue catalog. `warehouse` is the S3 root; AWS credentials are
    /// supplied via `properties` or the default AWS credential chain.
    Glue(CatalogInner),

    /// SQL-backed catalog (e.g. JDBC/postgres). `uri` is the connection string.
    Sql(CatalogInner),

    /// Hive Metastore catalog. `uri` is the Thrift endpoint
    /// (`thrift://hms:9083`).
    Hms(CatalogInner),
}

impl CatalogConfig {
    pub(crate) fn supports_guarded_tokens(&self) -> bool {
        matches!(self, Self::Rest(_) | Self::Sql(_))
    }

    pub(crate) fn inner(&self) -> &CatalogInner {
        match self {
            CatalogConfig::Rest(i)
            | CatalogConfig::Glue(i)
            | CatalogConfig::Sql(i)
            | CatalogConfig::Hms(i) => i,
        }
    }
}

// Redact credential and URI from Debug output.
impl fmt::Debug for CatalogConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let type_name = match self {
            CatalogConfig::Rest(_) => "rest",
            CatalogConfig::Glue(_) => "glue",
            CatalogConfig::Sql(_) => "sql",
            CatalogConfig::Hms(_) => "hms",
        };
        let inner = self.inner();
        // Redact the credential field entirely, and the uri (may contain userinfo/token).
        let uri_display = inner.uri.as_deref().map(|_| "***").unwrap_or("<none>");
        let cred_display = inner
            .credential
            .as_deref()
            .map(|_| "***")
            .unwrap_or("<none>");
        f.debug_struct("CatalogConfig")
            .field("type", &type_name)
            .field("uri", &uri_display)
            .field("warehouse", &inner.warehouse)
            .field("credential", &cred_display)
            .field(
                "properties_keys",
                &inner.properties.keys().collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl From<&CatalogConfig> for faucet_common_iceberg::CatalogConfig {
    fn from(c: &CatalogConfig) -> Self {
        let inner = |i: &CatalogInner| faucet_common_iceberg::CatalogInner {
            uri: i.uri.clone(),
            warehouse: i.warehouse.clone(),
            credential: i.credential.clone(),
            properties: i.properties.clone(),
            access_delegation: i.access_delegation,
        };
        match c {
            CatalogConfig::Rest(i) => Self::Rest(inner(i)),
            CatalogConfig::Glue(i) => Self::Glue(inner(i)),
            CatalogConfig::Sql(i) => Self::Sql(inner(i)),
            CatalogConfig::Hms(i) => Self::Hms(inner(i)),
        }
    }
}

// ── Partition spec ────────────────────────────────────────────────────────────

/// A single partition field: source column + transform.
///
/// Supported transforms: `identity`, `year`, `month`, `day`, `hour`, `void`,
/// and parameterized forms `bucket[N]` and `truncate[N]` (e.g. `bucket[16]`,
/// `truncate[8]`). Used only when `create_if_missing: true` and the table
/// does not yet exist.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PartitionField {
    /// Source column name in the table schema.
    pub source: String,

    /// Iceberg partition transform. One of: `identity`, `year`, `month`,
    /// `day`, `hour`, `void`, `bucket[N]`, `truncate[N]`.
    pub transform: String,
}

// ── Parquet options ───────────────────────────────────────────────────────────

/// Parquet-level compression and encoding options.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ParquetOpts {
    /// Parquet compression codec. Supported: `snappy` (default), `zstd`,
    /// `gzip`, `lz4`, `none`.
    #[serde(default = "default_compression")]
    pub compression: String,
}

fn default_compression() -> String {
    "snappy".to_string()
}

impl Default for ParquetOpts {
    fn default() -> Self {
        ParquetOpts {
            compression: default_compression(),
        }
    }
}

// ── Top-level sink config ─────────────────────────────────────────────────────

/// Configuration for the Apache Iceberg sink.
///
/// Records are buffered into Arrow batches, written as Parquet data files via
/// the iceberg-rust writer pipeline, and committed as a single snapshot per
/// `flush()` call using `Transaction::fast_append`.
///
/// ## Append-only (v1)
///
/// Only `write_mode: append` is supported at runtime. The `write_mode` field
/// accepts the shared [`faucet_core::WriteMode`] enum, so `upsert` and
/// `delete` deserialise without error but are rejected by
/// [`IcebergSink::new`](crate::sink::IcebergSink::new) with a `FaucetError::Config`. Configuring
/// `write_mode: overwrite` still produces a deserialization error (it is not
/// a recognised variant). Equality-delete upsert is tracked in #179.
///
/// ## Catalog feature gates
///
/// The REST catalog is included in the default build (`catalog-rest`). Glue,
/// SQL, and HMS each require their own Cargo feature (`catalog-glue`,
/// `catalog-sql`, `catalog-hms`). Configuring a disabled catalog type returns
/// `FaucetError::Config` at startup.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
// Serde aliases are invisible to schemars, and the registry's unknown-key gate
// (#654 H9) reads the schema — so a key serde accepts but the schema does not
// list would be rejected before it ever reached serde. Declared here so the
// two agree.
#[schemars(extend("x-faucet-aliases" = ["create_if_missing"]))]
pub struct IcebergSinkConfig {
    /// Iceberg catalog connection settings.
    #[schemars(extend("x-faucet-destination" = "connection"))]
    pub catalog: CatalogConfig,

    /// Multi-part namespace that contains the target table, e.g.
    /// `["analytics", "events"]`. Must be non-empty; no segment may be empty.
    #[schemars(extend("x-faucet-destination" = "object"))]
    pub namespace: Vec<String>,

    /// Name of the Iceberg table (without namespace), e.g. `"page_views"`.
    #[schemars(extend("x-faucet-destination" = "object"))]
    pub table: String,

    /// Create the table if it does not exist, inferring the schema from the
    /// first batch. When `false`, `load_table` is called at startup and an
    /// absent table causes a `FaucetError::Sink` immediately.
    ///
    /// Spelled `create_table` on the wire since #580, matching every other
    /// table sink; the historical `create_if_missing` stays accepted as an
    /// alias. Same default (`true`).
    #[serde(
        default = "default_create_if_missing",
        rename = "create_table",
        alias = "create_if_missing"
    )]
    pub create_if_missing: bool,

    /// Partition fields applied when creating the table. Ignored on writes to
    /// an existing table (the table's existing spec is used).
    #[serde(default)]
    pub partition_spec: Vec<PartitionField>,

    /// Write semantics. Uses the shared [`faucet_core::WriteMode`] enum
    /// (`append` | `upsert` | `delete`). Only `append` is supported at
    /// runtime; non-append modes are rejected by [`IcebergSink::new`](crate::sink::IcebergSink::new) with a
    /// `FaucetError::Config`. Upsert via equality-delete is tracked in #179.
    #[serde(default)]
    pub write_mode: WriteMode,

    /// Roll over to a new Parquet data file when the estimated file size
    /// (uncompressed Arrow bytes × 0.4) exceeds this threshold.
    #[serde(default = "default_target_file_size_mb")]
    pub target_file_size_mb: u64,

    /// Bound on the bytes a partitioned table's open writers may hold (MiB,
    /// default `512`, `1` to `65536`). The count is what the open data files
    /// currently hold (encoded row groups in progress plus bytes already handed
    /// to the object writer); it falls when a file rolls or a writer closes, so
    /// a long multi-partition load whose resident total stays below the bound
    /// never closes a file early. A wide partition fan-out keeps one
    /// Parquet encoder per partition; past this bound the largest writer is
    /// closed into a finished data file (committed with the rest at the next
    /// flush) and a later row of its partition opens a new file, so memory stays
    /// bounded at the cost of more, smaller files (a WARN and a counter say
    /// when that happens). An unpartitioned table has one writer and ignores it.
    #[serde(default = "default_max_buffered_write_mb")]
    #[schemars(extend("x-faucet-caller-max" = 1024))]
    pub max_buffered_write_mb: u64,

    /// Parquet codec settings.
    #[serde(default)]
    pub parquet: ParquetOpts,

    /// Key-value pairs written into the Iceberg snapshot summary.
    #[serde(default)]
    pub snapshot_properties: HashMap<String, String>,

    /// Maximum records buffered in memory before flushing a write to the
    /// iceberg writer pipeline. `0` = no limit (single batch). Default: 10 000.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,

    /// Delete this flush's uploaded Parquet files when the sink can confirm the commit was never submitted. Files are kept after a submitted or interrupted commit, including a catalog conflict, and when the table disappeared or was replaced. Default false. Use Iceberg's `remove_orphan_files` to reclaim abandoned files after confirming they are unreferenced.
    #[serde(default)]
    pub cleanup_orphans_on_failure: bool,
}

fn default_create_if_missing() -> bool {
    true
}

fn default_target_file_size_mb() -> u64 {
    256
}

fn default_max_buffered_write_mb() -> u64 {
    512
}

fn default_batch_size() -> usize {
    10_000
}

// ── Validation ────────────────────────────────────────────────────────────────

/// Known partition transforms (bare names).
const KNOWN_TRANSFORMS: &[&str] = &["identity", "year", "month", "day", "hour", "void"];

/// Returns `true` if the transform string is a valid Iceberg partition transform.
///
/// Accepts:
/// - Bare names: `identity`, `year`, `month`, `day`, `hour`, `void`
/// - Parameterized: `bucket[N]`, `truncate[N]` (N must be a positive integer)
fn is_valid_transform(t: &str) -> bool {
    if KNOWN_TRANSFORMS.contains(&t) {
        return true;
    }
    // bucket[N] or truncate[N]
    for prefix in &["bucket[", "truncate["] {
        if let Some(rest) = t.strip_prefix(prefix)
            && let Some(n_str) = rest.strip_suffix(']')
        {
            // `N` is a `u32` in the Iceberg spec; iceberg's own parser is the
            // single source of truth for what it accepts.
            return n_str.parse::<u32>().is_ok_and(|n| n > 0)
                && t.parse::<iceberg::spec::Transform>().is_ok();
        }
    }
    false
}

impl IcebergSinkConfig {
    /// Validate the configuration at load time.
    ///
    /// Checks:
    /// - `namespace` is non-empty and contains no empty segment.
    /// - `table` is non-empty.
    /// - Each `partition_spec[].transform` is a recognised Iceberg transform.
    /// - `batch_size` is within bounds (via [`faucet_core::validate_batch_size`]).
    pub fn validate(&self) -> Result<(), FaucetError> {
        // Namespace
        if self.namespace.is_empty() {
            return Err(FaucetError::Config(
                "iceberg: `namespace` must contain at least one segment".to_string(),
            ));
        }
        for seg in &self.namespace {
            if seg.is_empty() {
                return Err(FaucetError::Config(
                    "iceberg: `namespace` segments must not be empty".to_string(),
                ));
            }
        }

        // Table name
        if self.table.is_empty() {
            return Err(FaucetError::Config(
                "iceberg: `table` must not be empty".to_string(),
            ));
        }

        // Partition transforms
        for (i, pf) in self.partition_spec.iter().enumerate() {
            if pf.source.is_empty() {
                return Err(FaucetError::Config(format!(
                    "iceberg: partition_spec[{i}].source must not be empty"
                )));
            }
            if !is_valid_transform(&pf.transform) {
                return Err(FaucetError::Config(format!(
                    "iceberg: partition_spec[{i}].transform {:?} is not a recognised Iceberg \
                     transform; expected one of: {} or parameterized bucket[N] / truncate[N]",
                    pf.transform,
                    KNOWN_TRANSFORMS.join(", ")
                )));
            }
        }

        use faucet_core::idempotency::{ICEBERG_SCOPE_PROP, ICEBERG_TOKEN_PROP};
        if self.snapshot_properties.keys().any(|key| {
            key == ICEBERG_SCOPE_PROP
                || key == ICEBERG_TOKEN_PROP
                || key
                    .strip_prefix(ICEBERG_TOKEN_PROP)
                    .is_some_and(|tail| tail.starts_with('.'))
        }) {
            return Err(FaucetError::Config(
                "iceberg: snapshot_properties cannot set Faucet commit watermark properties".into(),
            ));
        }

        // Catalog connection: required URI + a warehouse scheme faucet can serve. (#181)
        faucet_common_iceberg::CatalogConfig::from(&self.catalog).validate_connection()?;

        // Parquet compression codec: named at load time, not on the first write.
        crate::writer::compression_from_str(&self.parquet.compression)?;

        // Target file size: 0 would make iceberg's rolling writer roll a new
        // (tiny) data file on every batch — almost certainly a misconfiguration.
        if self.target_file_size_mb == 0 {
            return Err(FaucetError::Config(
                "iceberg: `target_file_size_mb` must be > 0".to_string(),
            ));
        }

        if !(1..=65_536).contains(&self.max_buffered_write_mb) {
            return Err(FaucetError::Config(format!(
                "iceberg: `max_buffered_write_mb` must be between 1 and 65536, got {}",
                self.max_buffered_write_mb
            )));
        }

        // Batch size
        faucet_core::validate_batch_size(self.batch_size)?;

        // Append-only (v1). `upsert` / `delete` / `overwrite` all deserialize
        // (they are variants of the shared `WriteMode` enum) but iceberg only
        // supports `append` at runtime, so they are rejected here at config-load
        // rather than only inside `IcebergSink::new`. Equality-delete upsert is
        // tracked in #179; overwrite in #492/#179.
        if self.write_mode != WriteMode::Append {
            return Err(FaucetError::Config(format!(
                "iceberg: write_mode '{}' is not supported (append only; \
                 upsert is a version-gated follow-up tracked in #179 / #190)",
                self.write_mode.as_str()
            )));
        }

        Ok(())
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

impl IcebergSinkConfig {
    /// What a failed batch write leaves behind (#737): rows are staged and committed as a snapshot only at flush.
    pub fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        faucet_core::BatchAtomicity::PerRow
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn bucket_and_truncate_widths_are_u32_and_checked_by_iceberg() {
        assert!(is_valid_transform("bucket[16]"));
        assert!(is_valid_transform("truncate[10]"));
        assert!(!is_valid_transform("bucket[0]"));
        assert!(!is_valid_transform("bucket[4294967296]"));
        assert!(!is_valid_transform("truncate[-1]"));
        assert!(!is_valid_transform("bucket[x]"));
        assert!(is_valid_transform("bucket[4294967295]"));
    }

    #[test]
    fn an_unknown_parquet_compression_is_a_config_error_at_validate() {
        let mut cfg: IcebergSinkConfig = serde_json::from_value(serde_json::json!({
            "catalog": {"type": "rest", "uri": "http://localhost:8181", "warehouse": "s3://w/"},
            "namespace": ["n"],
            "table": "t"
        }))
        .unwrap();
        assert!(cfg.validate().is_ok());
        cfg.parquet.compression = "snappyy".into();
        assert!(cfg.validate().unwrap_err().to_string().contains("snappyy"));
    }

    #[test]
    fn snapshot_properties_reserve_watermark_keys() {
        for key in [
            "faucet.commit-scope",
            "faucet.commit-token",
            "faucet.commit-token.orders",
        ] {
            let config: super::IcebergSinkConfig = serde_json::from_value(serde_json::json!({
                "catalog": {"type": "rest", "uri": "http://localhost:8181"},
                "namespace": ["db"],
                "table": "events",
                "snapshot_properties": {(key): "reserved", "custom.owner": "valid"}
            }))
            .unwrap();
            let err = config.validate().unwrap_err();
            assert!(
                err.to_string()
                    .contains("cannot set Faucet commit watermark properties"),
                "{err}"
            );
        }
    }

    #[test]
    fn both_gcs_endpoint_names_are_url_resources() {
        use faucet_core::resolve::{ResourceKind, annotated_resources};
        let schema = serde_json::to_value(schemars::schema_for!(IcebergSinkConfig)).unwrap();
        for key in ["gcs.service.host", "gcs.service.path"] {
            let config = serde_json::json!({
                "catalog": {"type": "sql", "uri": "sqlite::memory:", "properties": {key: "http://10.0.0.8"}}
            });
            let found: Vec<(String, ResourceKind)> = annotated_resources(&schema, &config)
                .into_iter()
                .filter(|r| r.pointer.contains("gcs.service"))
                .map(|r| (r.pointer, r.kind))
                .collect();
            assert_eq!(
                found,
                vec![(format!("/catalog/properties/{key}"), ResourceKind::Url)]
            );
        }
    }

    #[test]
    fn catalog_properties_name_their_endpoints_and_files() {
        use faucet_core::resolve::{ReferencePolicy, ResourceKind, annotated_resources};
        let schema = serde_json::to_value(schemars::schema_for!(IcebergSinkConfig)).unwrap();
        let config = serde_json::json!({
            "catalog": {
                "type": "rest",
                "uri": "http://lake:8181",
                "properties": {
                    "s3.endpoint": "http://10.0.0.7:9000",
                    "gcs.service.path": "http://10.0.0.8",
                    "gcs.credentials-file": "/etc/key.json",
                    "s3.region": "us-east-1"
                }
            },
            "namespace": ["db"],
            "table": "t"
        });
        let mut found: Vec<(String, ResourceKind)> = annotated_resources(&schema, &config)
            .into_iter()
            .filter(|r| r.pointer.starts_with("/catalog/properties/"))
            .map(|r| (r.pointer, r.kind))
            .collect();
        found.sort();
        assert_eq!(
            found,
            vec![
                (
                    "/catalog/properties/gcs.credentials-file".into(),
                    ResourceKind::Path
                ),
                (
                    "/catalog/properties/gcs.service.path".into(),
                    ResourceKind::Url
                ),
                ("/catalog/properties/s3.endpoint".into(), ResourceKind::Url),
            ]
        );
        let policy = ReferencePolicy::open().with_url_hosts(["lake"]);
        let refused = annotated_resources(&schema, &config)
            .iter()
            .filter(|r| r.pointer.starts_with("/catalog/properties/"))
            .filter(|r| r.kind == ResourceKind::Url && policy.check(r).is_err())
            .count();
        assert_eq!(refused, 2);
    }
    use super::*;

    fn minimal_config_json() -> serde_json::Value {
        serde_json::json!({
            "catalog": { "type": "rest", "uri": "http://localhost:8181" },
            "namespace": ["analytics"],
            "table": "events"
        })
    }

    fn parse(v: serde_json::Value) -> IcebergSinkConfig {
        serde_json::from_value(v).expect("parse failed")
    }

    // ── defaults ──────────────────────────────────────────────────────────────

    #[test]
    fn defaults_are_applied() {
        let cfg = parse(minimal_config_json());
        assert!(cfg.create_if_missing);
        assert_eq!(cfg.target_file_size_mb, 256);
        assert_eq!(cfg.parquet.compression, "snappy");
        assert_eq!(cfg.write_mode, WriteMode::Append);
        assert_eq!(cfg.batch_size, 10_000);
        assert!(cfg.partition_spec.is_empty());
        assert!(cfg.snapshot_properties.is_empty());
    }

    // ── catalog tagged-enum round-trip ────────────────────────────────────────

    // ── write_mode ────────────────────────────────────────────────────────────

    #[test]
    fn write_mode_defaults_to_append() {
        let cfg = parse(minimal_config_json());
        assert_eq!(cfg.write_mode, WriteMode::Append);
    }

    #[test]
    fn write_mode_append_explicit() {
        let mut v = minimal_config_json();
        v["write_mode"] = serde_json::json!("append");
        let cfg = parse(v);
        assert_eq!(cfg.write_mode, WriteMode::Append);
    }

    #[test]
    fn write_mode_overwrite_is_rejected() {
        // `overwrite` is now a valid `WriteMode` variant (#492), so it
        // deserializes — but iceberg is append-only, so `validate()` rejects it
        // at config-load (same as upsert/delete).
        let mut v = minimal_config_json();
        v["write_mode"] = serde_json::json!("overwrite");
        let cfg = parse(v);
        assert_eq!(cfg.write_mode, WriteMode::Overwrite);
        let err = cfg.validate().unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("append only") && msg.contains("not supported"),
            "expected append-only rejection: {msg}"
        );
    }

    #[test]
    fn write_mode_upsert_is_rejected() {
        let mut v = minimal_config_json();
        v["write_mode"] = serde_json::json!("upsert");
        let err = parse(v).validate().unwrap_err();
        assert!(err.to_string().contains("append only"), "{err}");
    }

    // ── partition transform validation ────────────────────────────────────────

    #[test]
    fn valid_transforms_accepted() {
        let transforms = [
            "identity",
            "year",
            "month",
            "day",
            "hour",
            "void",
            "bucket[5]",
            "bucket[16]",
            "truncate[8]",
        ];
        for t in transforms {
            assert!(is_valid_transform(t), "{t} should be valid");
        }
    }

    #[test]
    fn invalid_transform_rejected_by_validate() {
        let mut v = minimal_config_json();
        v["partition_spec"] = serde_json::json!([{ "source": "col", "transform": "frobnicate" }]);
        let cfg = parse(v);
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
        let msg = err.to_string();
        assert!(
            msg.contains("frobnicate"),
            "error should mention the bad transform: {msg}"
        );
    }

    #[test]
    fn bucket_zero_is_rejected() {
        assert!(!is_valid_transform("bucket[0]"));
    }

    #[test]
    fn valid_partition_spec_passes_validate() {
        let mut v = minimal_config_json();
        v["partition_spec"] = serde_json::json!([
            { "source": "event_date", "transform": "day" },
            { "source": "tenant_id",  "transform": "identity" },
            { "source": "bucket_col", "transform": "bucket[16]" }
        ]);
        let cfg = parse(v);
        cfg.validate().expect("should pass");
    }

    // ── namespace / table required ────────────────────────────────────────────

    #[test]
    fn empty_namespace_is_rejected() {
        let mut v = minimal_config_json();
        v["namespace"] = serde_json::json!([]);
        let cfg = parse(v);
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
        let msg = err.to_string();
        assert!(msg.contains("namespace"), "should mention namespace: {msg}");
    }

    #[test]
    fn namespace_with_empty_segment_is_rejected() {
        let mut v = minimal_config_json();
        v["namespace"] = serde_json::json!(["analytics", "", "events"]);
        let cfg = parse(v);
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }

    #[test]
    fn empty_table_is_rejected() {
        let mut v = minimal_config_json();
        v["table"] = serde_json::json!("");
        let cfg = parse(v);
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
        let msg = err.to_string();
        assert!(msg.contains("table"), "should mention table: {msg}");
    }

    // ── catalog uri requirement ───────────────────────────────────────────────

    #[test]
    fn rest_catalog_without_uri_is_rejected() {
        let cfg = parse(serde_json::json!({
            "catalog": { "type": "rest" },
            "namespace": ["analytics"],
            "table": "events"
        }));
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
        assert!(err.to_string().contains("uri"), "should mention uri: {err}");
    }

    #[test]
    fn an_hms_catalog_is_accepted() {
        let cfg = parse(serde_json::json!({
            "catalog": { "type": "hms", "uri": "thrift://hms:9083", "warehouse": "s3://b/w" },
            "namespace": ["analytics"],
            "table": "events"
        }));
        cfg.validate()
            .expect("an HMS catalog with uri and warehouse is valid");
    }

    #[test]
    fn sql_and_hms_without_uri_are_rejected() {
        for ty in ["sql", "hms"] {
            let cfg = parse(serde_json::json!({
                "catalog": { "type": ty },
                "namespace": ["analytics"],
                "table": "events"
            }));
            assert!(cfg.validate().is_err(), "{ty} without uri should fail");
        }
    }

    #[test]
    fn rest_catalog_with_whitespace_uri_is_rejected() {
        let cfg = parse(serde_json::json!({
            "catalog": { "type": "rest", "uri": "   " },
            "namespace": ["analytics"],
            "table": "events"
        }));
        assert!(cfg.validate().is_err(), "whitespace-only uri should fail");
    }

    #[test]
    fn zero_target_file_size_is_rejected() {
        let mut v = minimal_config_json();
        v["target_file_size_mb"] = serde_json::json!(0);
        assert!(parse(v).validate().is_err());
    }

    #[test]
    fn glue_catalog_without_uri_is_allowed() {
        // Glue resolves its endpoint from AWS config, so no uri is required.
        let cfg = parse(serde_json::json!({
            "catalog": { "type": "glue", "warehouse": "s3://lake/wh" },
            "namespace": ["analytics"],
            "table": "events"
        }));
        assert!(cfg.validate().is_ok());
    }

    // ── warehouse scheme validation ───────────────────────────────────────────

    #[test]
    fn sql_catalog_rejects_unsupported_warehouse_scheme() {
        let cfg = parse(serde_json::json!({
            "catalog": { "type": "sql", "uri": "sqlite::memory:", "warehouse": "oss://bucket/wh" },
            "namespace": ["analytics"],
            "table": "events"
        }));
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
        let msg = err.to_string();
        assert!(msg.contains("oss"), "should name the bad scheme: {msg}");
    }

    #[test]
    fn sql_catalog_accepts_cloud_and_local_warehouses() {
        for w in [
            "s3://bucket/wh",
            "s3a://bucket/wh",
            "gs://bucket/wh",
            "file:///tmp/wh",
            "/tmp/wh",
        ] {
            let cfg = parse(serde_json::json!({
                "catalog": { "type": "sql", "uri": "sqlite::memory:", "warehouse": w },
                "namespace": ["analytics"],
                "table": "events"
            }));
            cfg.validate()
                .unwrap_or_else(|e| panic!("{w} should validate: {e}"));
        }
    }

    #[test]
    fn rest_catalog_allows_any_warehouse_scheme() {
        let cfg = parse(serde_json::json!({
            "catalog": { "type": "rest", "uri": "http://localhost:8181", "warehouse": "oss://bucket/wh" },
            "namespace": ["analytics"],
            "table": "events"
        }));
        cfg.validate()
            .expect("REST should accept any warehouse scheme");
    }

    // ── write_mode core-enum ──────────────────────────────────────────────────

    #[test]
    fn iceberg_config_parses_upsert_against_core_enum() {
        // Once the local WriteMode is replaced by faucet_core::WriteMode,
        // "upsert" must deserialise (the local enum only had Append, so this
        // would fail with "unknown variant 'upsert'" before the change).
        let cfg: IcebergSinkConfig = serde_json::from_value(serde_json::json!({
            "catalog": { "type": "rest", "uri": "http://localhost:8181" },
            "namespace": ["analytics"],
            "table": "events",
            "write_mode": "upsert"
        }))
        .expect("upsert parses against the core enum");
        assert_eq!(cfg.write_mode, faucet_core::WriteMode::Upsert);
    }

    // ── batch_size bounds ─────────────────────────────────────────────────────

    #[test]
    fn batch_size_above_max_is_rejected() {
        let mut v = minimal_config_json();
        v["batch_size"] = serde_json::json!(1_000_001usize);
        let cfg = parse(v);
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }

    #[test]
    fn batch_size_at_max_is_accepted() {
        let mut v = minimal_config_json();
        v["batch_size"] = serde_json::json!(1_000_000usize);
        let cfg = parse(v);
        cfg.validate().expect("max batch_size should be accepted");
    }

    #[test]
    fn batch_size_zero_is_accepted() {
        let mut v = minimal_config_json();
        v["batch_size"] = serde_json::json!(0usize);
        let cfg = parse(v);
        cfg.validate()
            .expect("batch_size=0 sentinel should be accepted");
    }

    #[test]
    fn catalog_rest_round_trip() {
        let v = serde_json::json!({
            "type": "rest",
            "uri": "https://catalog.example.com",
            "warehouse": "s3://lake/wh",
            "credential": "my-token",
            "properties": { "region": "us-east-1" }
        });
        let cat: CatalogConfig = serde_json::from_value(v).unwrap();
        assert!(matches!(cat, CatalogConfig::Rest(_)));
        let inner = cat.inner();
        assert_eq!(inner.uri.as_deref(), Some("https://catalog.example.com"));
        assert_eq!(inner.credential.as_deref(), Some("my-token"));
        assert_eq!(
            inner.properties.get("region").map(String::as_str),
            Some("us-east-1")
        );

        // Re-serialize and re-parse.
        let json = serde_json::to_value(&cat).unwrap();
        assert_eq!(json["type"], "rest");
        let _cat2: CatalogConfig = serde_json::from_value(json).unwrap();
    }

    #[test]
    fn catalog_glue_round_trip() {
        let v = serde_json::json!({ "type": "glue", "warehouse": "s3://lake/wh" });
        let cat: CatalogConfig = serde_json::from_value(v).unwrap();
        assert!(matches!(cat, CatalogConfig::Glue(_)));
    }

    #[test]
    fn catalog_sql_round_trip() {
        let v = serde_json::json!({
            "type": "sql",
            "uri": "postgres://localhost/meta",
            "warehouse": "s3://lake/wh"
        });
        let cat: CatalogConfig = serde_json::from_value(v).unwrap();
        assert!(matches!(cat, CatalogConfig::Sql(_)));
    }

    #[test]
    fn catalog_hms_round_trip() {
        let v = serde_json::json!({ "type": "hms", "uri": "thrift://hms:9083" });
        let cat: CatalogConfig = serde_json::from_value(v).unwrap();
        assert!(matches!(cat, CatalogConfig::Hms(_)));
    }

    #[test]
    fn debug_redacts_credential() {
        let v = serde_json::json!({
            "type": "rest",
            "uri": "https://catalog.example.com/api",
            "credential": "super-secret-token"
        });
        let cat: CatalogConfig = serde_json::from_value(v).unwrap();
        let debug_str = format!("{cat:?}");
        assert!(
            !debug_str.contains("super-secret-token"),
            "credential must be redacted: {debug_str}"
        );
        assert!(
            debug_str.contains("***"),
            "should show *** placeholder: {debug_str}"
        );
    }

    #[test]
    fn debug_redacts_uri() {
        let v = serde_json::json!({
            "type": "rest",
            "uri": "https://user:pass@catalog.example.com"
        });
        let cat: CatalogConfig = serde_json::from_value(v).unwrap();
        let debug_str = format!("{cat:?}");
        // The URI field is redacted to "***" when present.
        assert!(
            !debug_str.contains("user:pass"),
            "uri userinfo must be redacted: {debug_str}"
        );
    }

    #[test]
    fn converts_to_the_shared_catalog_config() {
        for ty in ["rest", "glue", "sql", "hms"] {
            let v = serde_json::json!({
                "type": ty, "uri": "u", "warehouse": "w", "credential": "c",
                "properties": { "k": "v" }
            });
            let cat: CatalogConfig = serde_json::from_value(v).unwrap();
            let shared = faucet_common_iceberg::CatalogConfig::from(&cat);
            assert_eq!(shared.kind(), ty);
            assert_eq!(
                serde_json::to_value(&shared).unwrap(),
                serde_json::to_value(&cat).unwrap()
            );
        }
    }

    #[test]
    fn batch_atomicity_matches_the_write_path() {
        let c: IcebergSinkConfig = serde_json::from_value(serde_json::json!({"catalog": {"type": "rest", "uri": "http://localhost:8181"}, "namespace": ["analytics"], "table": "events"})).unwrap();
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::PerRow);
    }
}
