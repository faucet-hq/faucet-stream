//! Configuration for the ClickHouse sink.

use faucet_common_clickhouse::ClickHouseConnection;
use faucet_core::{DEFAULT_BATCH_SIZE, FaucetError, validate_batch_size};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}

fn default_wait_for_async_insert() -> bool {
    true
}

/// Configuration for [`ClickHouseSink`](crate::ClickHouseSink).
/// Default of [`ClickHouseSinkConfig::max_insert_bytes`].
pub const DEFAULT_MAX_INSERT_BYTES: usize = 32 * 1024 * 1024;
const MIN_INSERT_BYTES: usize = 1024;
const MAX_INSERT_BYTES: usize = 1024 * 1024 * 1024;

fn default_max_insert_bytes() -> usize {
    DEFAULT_MAX_INSERT_BYTES
}

#[derive(Clone, Serialize, Deserialize, JsonSchema)]
pub struct ClickHouseSinkConfig {
    /// Connection settings (`url` or `host`, `database`, credentials).
    #[serde(flatten)]
    pub connection: ClickHouseConnection,
    /// Target table. May be schema-qualified (`db.table`); each identifier
    /// segment is quoted before use.
    pub table: String,
    /// Records per `INSERT` request. When the upstream `StreamPage` carries more
    /// records than `batch_size`, the sink splits it into `batch_size`-row
    /// chunks and issues one `INSERT … FORMAT JSONEachRow` per chunk. `0`
    /// forwards the whole page as a single request. Defaults to
    /// [`DEFAULT_BATCH_SIZE`].
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Create the target table if it does not exist, inferring the columns
    /// from the first written page (#580). Enabled by default: a first-ever
    /// sync cannot assume the destination already exists. The table is created
    /// with the `MergeTree` engine and `ORDER BY tuple()` — the neutral choice
    /// when faucet has no key to sort by; define the table yourself and set
    /// `create_table: false` when the sort key matters, which it does for any
    /// table you intend to query at scale.
    ///
    /// Every inferred column is `Nullable(…)`: a column present in page 1 is
    /// not required forever, and ClickHouse rejects a null into a non-nullable
    /// column, so inferring non-nullability would fail page 2.
    #[serde(default = "default_create_table")]
    pub create_table: bool,
    /// Commit-group size for the cross-page accumulator (#617).
    ///
    /// Warehouse loads are dominated by per-operation overhead, and
    /// `batch_size` can only ever *split* a page — it can never merge
    /// undersized ones, so a small source page meant one expensive warehouse
    /// operation per small page. Records now accumulate across `write_batch`
    /// calls and commit once per threshold, plus once at `flush`.
    ///
    /// When neither `commit_rows` nor `commit_bytes` is set, a group commits
    /// at 100,000 rows or ~256 MiB, whichever comes first, so a large load
    /// never buffers the whole run in memory. `0` means no row limit. A
    /// failed group commit keeps its uncommitted rows for the retry.
    ///
    /// Only the append path accumulates: `delivery: exactly_once` and the DLQ
    /// path commit per page, because a watermark must land with its own page
    /// and a DLQ must report which rows of *this* page failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_rows: Option<usize>,
    /// Estimated-bytes counterpart of [`commit_rows`](Self::commit_rows)
    /// (#617). Rows are a poor proxy for how much work a warehouse commit is;
    /// this bounds the buffered size. `0` means no byte limit; see
    /// [`commit_rows`](Self::commit_rows) for the default when both are unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_bytes: Option<usize>,
    /// Estimated serialized bytes after which an accumulated commit group is
    /// split into a further `INSERT` request (default 32 MiB, `1024` to 1 GiB).
    ///
    /// The accumulator exists to make few large inserts (each creating parts
    /// the server must merge); splitting a group at `batch_size` rows would
    /// undo it, so groups split by size only. A failed request fails the rows
    /// of its chunk (at most this many bytes), never more than the group.
    /// `batch_size` still bounds each request on the per-page paths
    /// (exactly-once, dead-letter queue, staging).
    #[serde(default = "default_max_insert_bytes")]
    #[schemars(extend("x-faucet-caller-max" = 67_108_864))]
    pub max_insert_bytes: usize,
    /// Enable ClickHouse [asynchronous inserts](https://clickhouse.com/docs/en/optimize/asynchronous-inserts)
    /// (`async_insert=1`): the server buffers rows and flushes them in the
    /// background, which greatly improves throughput for many small inserts.
    /// Defaults to `false`.
    #[serde(default)]
    pub async_insert: bool,
    /// When [`async_insert`](Self::async_insert) is enabled, whether the server
    /// waits for the buffered rows to be flushed before acknowledging the
    /// request (`wait_for_async_insert=1`). Keeping this `true` (the default)
    /// preserves faucet's at-least-once durability contract — the bookmark only
    /// advances after ClickHouse has durably accepted the batch. Ignored when
    /// `async_insert` is `false`.
    #[serde(default = "default_wait_for_async_insert")]
    pub wait_for_async_insert: bool,

    /// Staged bulk load (#528): stage each page to S3/GCS and have the
    /// ClickHouse server pull it with `s3()` / `gcs()` instead of an
    /// `INSERT … FORMAT JSONEachRow` body. Absent ⇒ the ordinary insert path.
    /// Requires the crate's `staging` feature at build time to execute.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging: Option<ClickHouseStagingConfig>,
}

/// Staged-load configuration for the ClickHouse sink (#528).
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ClickHouseStagingConfig {
    /// Shared object-store staging block (`location`, `format`, `compression`,
    /// `cleanup`). `location` must be `s3://…` or `gs://…`.
    #[serde(flatten)]
    pub spec: faucet_core::staging::StagingSpec,
    /// AWS region for the derived `s3()` URL (virtual-hosted). Ignored for `gs://`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// Explicit S3-compatible endpoint (`host[:port]`, path-style) — for MinIO /
    /// non-AWS stores. Overrides `region`. An `http://` or `https://` prefix
    /// is kept; without one the server fetches over `https://`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-resource" = "url"))]
    pub endpoint: Option<String>,
    /// Access key the ClickHouse server uses to **read** the staged objects
    /// (the `s3()`/`gcs()` credentials). Omit to rely on the server's own IAM /
    /// configured access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key: Option<String>,
    /// Secret paired with [`access_key`](Self::access_key).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_key: Option<String>,
}

impl std::fmt::Debug for ClickHouseStagingConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouseStagingConfig")
            .field("spec", &self.spec)
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            // Never print the object-store credentials.
            .field("access_key", &self.access_key.as_ref().map(|_| "***"))
            .field("secret_key", &self.secret_key.as_ref().map(|_| "***"))
            .finish()
    }
}

impl std::fmt::Debug for ClickHouseSinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut ds = f.debug_struct("ClickHouseSinkConfig");
        ds.field("connection", &self.connection)
            .field("table", &self.table)
            .field("batch_size", &self.batch_size)
            .field("async_insert", &self.async_insert)
            .field("wait_for_async_insert", &self.wait_for_async_insert);
        ds.field("staging", &self.staging);
        ds.finish()
    }
}

fn default_create_table() -> bool {
    true
}

impl ClickHouseSinkConfig {
    /// Build a config from a base URL and table, with defaults elsewhere.
    pub fn new(url: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            connection: ClickHouseConnection::from_url(url),
            table: table.into(),
            batch_size: default_batch_size(),
            create_table: default_create_table(),
            commit_rows: None,
            commit_bytes: None,
            max_insert_bytes: default_max_insert_bytes(),
            async_insert: false,
            wait_for_async_insert: default_wait_for_async_insert(),
            staging: None,
        }
    }

    /// Opt out of auto-creating a missing target table (#580).
    pub fn with_create_table(mut self, create: bool) -> Self {
        self.create_table = create;
        self
    }

    /// Set the per-request record count.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Enable ClickHouse asynchronous inserts.
    pub fn with_async_insert(mut self, async_insert: bool) -> Self {
        self.async_insert = async_insert;
        self
    }

    /// Validate connection, table, and batch size.
    pub fn validate(&self) -> Result<(), FaucetError> {
        self.connection.validate_for_sink()?;
        validate_batch_size(self.batch_size)?;
        if !(MIN_INSERT_BYTES..=MAX_INSERT_BYTES).contains(&self.max_insert_bytes) {
            return Err(FaucetError::Config(format!(
                "ClickHouse sink: `max_insert_bytes` must be between {MIN_INSERT_BYTES} and \
                 {MAX_INSERT_BYTES}, got {}",
                self.max_insert_bytes
            )));
        }
        if self.table.trim().is_empty() {
            return Err(FaucetError::Config(
                "ClickHouse sink requires a non-empty `table`".into(),
            ));
        }
        Ok(())
    }
}

impl ClickHouseSinkConfig {
    /// What a failed batch write leaves behind (#737): always best effort.
    /// ClickHouse commits an INSERT per block and partition, so a page that
    /// spans partitions, exceeds `max_insert_block_size`, or loads through
    /// staging can keep some parts when it fails.
    pub fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        faucet_core::BatchAtomicity::BestEffort
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn staging_debug_redacts_credentials() {
        let staging: ClickHouseStagingConfig = serde_json::from_value(json!({
            "location": "s3://bucket/stage",
            "format": "jsonl",
            "region": "us-east-1",
            "access_key": "AKIAEXAMPLE",
            "secret_key": "super-secret-value",
        }))
        .unwrap();
        let dbg = format!("{staging:?}");
        assert!(dbg.contains("***"), "creds should be masked: {dbg}");
        assert!(!dbg.contains("AKIAEXAMPLE"), "access_key leaked: {dbg}");
        assert!(
            !dbg.contains("super-secret-value"),
            "secret_key leaked: {dbg}"
        );
        assert!(dbg.contains("us-east-1"), "non-secret fields kept: {dbg}");
    }

    #[test]
    fn config_flattens_connection_and_defaults() {
        let cfg: ClickHouseSinkConfig = serde_json::from_value(json!({
            "url": "http://localhost:8123",
            "table": "events",
        }))
        .unwrap();
        assert_eq!(cfg.table, "events");
        assert_eq!(cfg.batch_size, DEFAULT_BATCH_SIZE);
        assert!(!cfg.async_insert);
        assert!(cfg.wait_for_async_insert, "wait defaults to true");
    }

    #[test]
    fn async_insert_parses() {
        let cfg: ClickHouseSinkConfig = serde_json::from_value(json!({
            "url": "http://h:8123",
            "table": "t",
            "async_insert": true,
            "wait_for_async_insert": false,
        }))
        .unwrap();
        assert!(cfg.async_insert);
        assert!(!cfg.wait_for_async_insert);
    }

    #[test]
    fn max_insert_bytes_is_bounded() {
        let mut cfg = ClickHouseSinkConfig::new("http://h:8123", "t");
        assert_eq!(cfg.max_insert_bytes, DEFAULT_MAX_INSERT_BYTES);
        assert!(cfg.validate().is_ok());
        cfg.max_insert_bytes = 0;
        assert!(
            cfg.validate()
                .unwrap_err()
                .to_string()
                .contains("max_insert_bytes")
        );
        cfg.max_insert_bytes = MAX_INSERT_BYTES + 1;
        assert!(cfg.validate().is_err());
        cfg.max_insert_bytes = MAX_INSERT_BYTES;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn validate_rejects_empty_table() {
        let cfg = ClickHouseSinkConfig::new("http://h:8123", "   ");
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn validate_rejects_bad_batch_size() {
        let cfg = ClickHouseSinkConfig::new("http://h:8123", "t")
            .with_batch_size(faucet_core::MAX_BATCH_SIZE + 1);
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn validate_rejects_missing_endpoint() {
        let mut cfg = ClickHouseSinkConfig::new("http://h:8123", "t");
        cfg.connection.url = None;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn debug_masks_password() {
        let mut cfg = ClickHouseSinkConfig::new("http://h:8123", "t");
        cfg.connection.password = Some("s3cret".into());
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("***"));
        assert!(!dbg.contains("s3cret"));
    }

    #[test]
    fn batch_atomicity_matches_the_write_path() {
        let c: ClickHouseSinkConfig = serde_json::from_value(
            serde_json::json!({"url": "http://localhost:8123", "table": "events"}),
        )
        .unwrap();
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::BestEffort);
        let c: ClickHouseSinkConfig = serde_json::from_value(
            serde_json::json!({"url": "http://localhost:8123", "table": "events", "batch_size": 0}),
        )
        .unwrap();
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::BestEffort);
    }
}
