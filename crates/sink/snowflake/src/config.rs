//! Snowflake sink configuration.

use faucet_core::staging::StagingCredentials;
use faucet_core::{AuthSpec, DEFAULT_BATCH_SIZE};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;

// Re-export the shared auth types so end-user imports remain stable
// (`use faucet_sink_snowflake::SnowflakeAuth;` keeps working).
pub use faucet_common_snowflake::SnowflakeAuth;

/// Configuration for the Snowflake sink.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SnowflakeSinkConfig {
    /// Snowflake account identifier (e.g. `"xy12345.us-east-1"`).
    #[schemars(extend("x-faucet-destination" = "connection"))]
    pub account: String,
    /// Warehouse to use for the session.
    #[schemars(extend("x-faucet-format" = "name"))]
    pub warehouse: String,
    /// Database name.
    #[schemars(extend("x-faucet-format" = "name", "x-faucet-destination" = "object"))]
    pub database: String,
    /// Schema name.
    #[schemars(extend("x-faucet-destination" = "object"))]
    pub schema: String,
    /// Target table name.
    #[schemars(extend("x-faucet-destination" = "object"))]
    pub table: String,
    /// Optional role to assume for the session; without it Snowflake uses the
    /// user's default role.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Server-side statement timeout, sent as the `timeout` field of every
    /// statement. Snowflake **cancels** a statement that runs longer. Defaults
    /// to `0`: Snowflake's maximum.
    #[serde(
        default = "default_statement_timeout",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub statement_timeout: Duration,
    /// Create the target table if it does not exist, inferring the column
    /// **names** from the first written page (#580), and add a nullable
    /// `STRING` column for any field a later page brings that the table lacks.
    /// Enabled by default: a first-ever sync cannot assume the destination
    /// already exists.
    ///
    /// Columns are created as nullable `STRING`, not as inferred types,
    /// because the insert path projects every value with `::string` — a
    /// `NUMBER` column would reject its own writer's cast. Define the table
    /// yourself and set `create_table: false` when you want typed columns;
    /// a record field the table lacks then fails the write naming the field.
    /// (`schema:` drift policies do not apply: this sink reports no schema.)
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
    /// Under `bulk_load` the columnar path accumulates Arrow batches into one
    /// Parquet file and `COPY INTO` per group only when either threshold is set
    /// (with neither, each batch is its own file, as before).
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
    /// Committing a columnar group concatenates its batches before encoding, so
    /// the peak is about two to three times the group size.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_bytes: Option<usize>,
    /// Authentication: either inline (`{ type, config }`) or a `{ ref: <name> }`
    /// pointer to a shared provider in the CLI's top-level `auth:` catalog.
    /// A shared provider must yield a `Bearer` or `Token` credential, which
    /// maps onto [`SnowflakeAuth::OAuth`]; key-pair JWT is always inline.
    pub auth: AuthSpec<SnowflakeAuth>,
    /// Maximum number of records sent per Snowflake SQL REST API request.
    /// Defaults to [`DEFAULT_BATCH_SIZE`] (1000), which matches the
    /// documented sweet spot for the SQL REST API.
    ///
    /// When `write_batch` is handed a slice larger than `batch_size`, the
    /// sink re-chunks it into `batch_size` slices and issues one INSERT per
    /// chunk. `batch_size = 0` is the **"no batching" sentinel** — the
    /// records slice is forwarded as a single INSERT, no matter how large,
    /// so upstream `StreamPage` framing flows through untouched.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Maximum wall-clock time to wait for an asynchronously-executed
    /// INSERT to finish. Snowflake's SQL REST API answers an accepted but
    /// not-yet-finished statement with HTTP 202 and a `statementHandle`;
    /// the sink polls `GET /api/v2/statements/{handle}` until the statement
    /// reports success before counting the rows as written. Without this
    /// the sink would report success the moment Snowflake *accepted* the
    /// statement, losing durability. The statement is cancelled server-side
    /// when the cap is reached. Defaults to 172800 seconds (48 hours,
    /// Snowflake's own maximum statement time), so a large commit group on a
    /// small warehouse is never cut short by the client. Set to `0` to poll
    /// indefinitely.
    #[serde(
        default = "default_poll_timeout",
        with = "faucet_core::config::duration_secs"
    )]
    #[schemars(with = "u64")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub poll_timeout: Duration,
    /// Arrow columnar **bulk-load** mode (#381): buffer Arrow `RecordBatch`es
    /// to Parquet, upload to an external cloud stage's backing storage, then
    /// `COPY INTO <table> FROM @stage FILE_FORMAT=(TYPE=PARQUET)` over the SQL
    /// REST API. Requires a binary built with this crate's `arrow` feature; a
    /// config that sets it on an `arrow`-off build is rejected at construction.
    ///
    /// This only drives the Arrow fast path the pipeline negotiates when the
    /// source *and* sink are both columnar and no `Value`-shaped stage
    /// (transforms, DLQ, exactly-once, masking, …) is configured. The regular
    /// row path (`INSERT … PARSE_JSON`) and the exactly-once watermark MERGE
    /// are unaffected — bulk-load is append-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bulk_load: Option<SnowflakeStageConfig>,
}

/// External-stage Parquet bulk-load configuration for the Arrow columnar path.
///
/// The named `stage` must already exist in Snowflake and point at the same
/// cloud location as `url`; the sink uploads Parquet files to `url` (via
/// `object_store`) and then references them as `@stage/<file>` in `COPY INTO`.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SnowflakeStageConfig {
    /// Named **external** stage in Snowflake — `MY_DB.MY_SCHEMA.MY_STAGE` or a
    /// schema-relative `MY_STAGE` (an identifier path; parts may be
    /// double-quoted; an optional leading `@` is accepted). Must already exist
    /// and reference `url`.
    /// (Internal named stages use the `PUT` driver command, which the SQL REST
    /// API does not support, so only external stages work here.)
    #[schemars(extend("x-faucet-format" = "name"))]
    pub stage: String,
    /// Object-store URL of the stage's backing location, e.g.
    /// `s3://bucket/prefix/`, `gs://bucket/prefix/`, or
    /// `azure://container/prefix/`. Uploaded Parquet files land here and are
    /// then loaded via `@stage/<file>`.
    #[schemars(extend("x-faucet-resource" = "url"))]
    pub url: String,
    /// Extra `object_store` config keys for the upload client (credentials,
    /// region, endpoint, …), applied verbatim — e.g. `aws_access_key_id`,
    /// `aws_secret_access_key`, `aws_region`, `google_service_account_key`.
    /// Prefer `${secret:…}` / `${env:…}` interpolation for secret values.
    ///
    /// Keys that name an endpoint (`*endpoint*`, `*_url`, `*_uri`, a proxy)
    /// or a local file (`*_file`, `*_path`, a service-account or
    /// application-credentials file) are checked like the typed fields by a
    /// host that confines configs (`faucet serve`).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[schemars(extend("x-faucet-resource-keys" = {
        "*endpoint*": "url",
        "*_url": "url",
        "*_uri": "url",
        "*_host": "url",
        "*proxy": "url",
        "*authority_host": "url",
        "*_file": "path",
        "*_path": "path",
        "*application_credentials": "path",
        "google_service_account": "path",
        "service_account": "path"
    }))]
    pub storage_options: HashMap<String, String>,
    /// How the upload client authenticates (default: the store's default
    /// chain, i.e. the identity of the host faucet runs on, unless
    /// `storage_options` names credentials). Keys in `storage_options` win.
    #[serde(default, skip_serializing_if = "StagingCredentials::is_default")]
    pub credentials: StagingCredentials,
    /// `MATCH_BY_COLUMN_NAME` COPY option — defaults to `CASE_INSENSITIVE` so
    /// Parquet columns map to table columns by name. Set to `NONE` for
    /// positional loading (rarely wanted for Parquet).
    #[serde(default = "default_match_by_column_name")]
    pub match_by_column_name: String,
    /// Append `PURGE = TRUE` so Snowflake removes staged files after a
    /// successful load. Default `false` (leave files for audit / debugging).
    #[serde(default)]
    pub purge: bool,
}

/// Manual `Debug` so `storage_options` values (which may carry cloud
/// credentials) are never printed — only the key names are shown.
impl SnowflakeStageConfig {
    /// The option map the upload client is built from: the credentials'
    /// keys, then `storage_options` (which win).
    pub fn effective_storage_options(&self) -> HashMap<String, String> {
        let mut options: HashMap<String, String> = self
            .credentials
            .store_options()
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        options.extend(self.storage_options.clone());
        options
    }
}

/// The field of a `bulk_load` block (a JSON object) that makes the upload
/// client authenticate with the identity of the host faucet runs on:
/// `bulk_load.storage_options.<key>` for a key naming a role, profile or
/// metadata endpoint, else `bulk_load.credentials` when neither the
/// credentials nor `storage_options` name a credential of the stage's store.
pub fn bulk_load_host_identity(stage: &faucet_core::Value) -> Option<String> {
    use faucet_core::resolve::{StoreKind, store_options_host_identity};
    let kind = StoreKind::from_url(stage.get("url")?.as_str()?)?;
    let mut options: Vec<(String, String)> = serde_json::from_value::<StagingCredentials>(
        stage.get("credentials").cloned().unwrap_or_default(),
    )
    .unwrap_or_default()
    .store_options()
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    if let Some(map) = stage.get("storage_options").and_then(|m| m.as_object()) {
        options.extend(
            map.iter()
                .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_string()))),
        );
    }
    store_options_host_identity(kind, options).map(|key| {
        if key == "credentials" {
            "bulk_load.credentials".to_string()
        } else {
            format!("bulk_load.storage_options.{key}")
        }
    })
}

impl std::fmt::Debug for SnowflakeStageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnowflakeStageConfig")
            .field("stage", &self.stage)
            .field("url", &self.url)
            .field(
                "storage_options",
                &self.storage_options.keys().collect::<Vec<_>>(),
            )
            .field("credentials", &self.credentials)
            .field("match_by_column_name", &self.match_by_column_name)
            .field("purge", &self.purge)
            .finish()
    }
}

fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}

/// `MATCH_BY_COLUMN_NAME` values Snowflake defines; the option is interpolated
/// into the COPY statement, so anything else is refused. Case-insensitive input
/// is normalised to the upper-case spelling. Pure.
pub(crate) fn normalize_match_by_column_name(
    value: &str,
) -> Result<String, faucet_core::FaucetError> {
    let upper = value.trim().to_ascii_uppercase();
    match upper.as_str() {
        "CASE_SENSITIVE" | "CASE_INSENSITIVE" | "NONE" => Ok(upper),
        _ => Err(faucet_core::FaucetError::Config(format!(
            "snowflake bulk_load: `match_by_column_name` must be CASE_SENSITIVE, \
             CASE_INSENSITIVE or NONE (got {value:?})"
        ))),
    }
}

/// Validate a stage reference (`@`-prefixed or not) and return it without the
/// `@`: one to three dot-separated parts, each either an unquoted identifier
/// (`[A-Za-z_][A-Za-z0-9_$]*`) or a double-quoted one (`""` escapes a quote).
/// The stage is written into `COPY INTO ... FROM @<stage>/<file>` verbatim, so
/// anything that is not an identifier path (`;`, `/`, whitespace, `(`, a stray
/// quote) is refused rather than reaching the statement.
pub(crate) fn normalize_stage_name(value: &str) -> Result<String, faucet_core::FaucetError> {
    let bad = || {
        faucet_core::FaucetError::Config(format!(
            "snowflake bulk_load: `stage` must be an identifier path such as `MY_STAGE`, \
             `SCHEMA.MY_STAGE` or `DB.SCHEMA.MY_STAGE` (parts may be \"double-quoted\"), \
             got {value:?}"
        ))
    };
    let name = value.trim();
    let name = name.strip_prefix('@').unwrap_or(name);
    let bytes = name.as_bytes();
    let (mut i, mut parts) = (0usize, 0usize);
    loop {
        match bytes.get(i) {
            Some(b'"') => {
                i += 1;
                let start = i;
                loop {
                    match bytes.get(i) {
                        None => return Err(bad()),
                        Some(b'"') if bytes.get(i + 1) == Some(&b'"') => i += 2,
                        Some(b'"') => break,
                        Some(_) => i += 1,
                    }
                }
                if i == start {
                    return Err(bad());
                }
                i += 1;
            }
            Some(b) if b.is_ascii_alphabetic() || *b == b'_' => {
                i += 1;
                while bytes
                    .get(i)
                    .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'$')
                {
                    i += 1;
                }
            }
            _ => return Err(bad()),
        }
        parts += 1;
        match bytes.get(i) {
            None => break,
            Some(b'.') => i += 1,
            Some(_) => return Err(bad()),
        }
    }
    if parts > 3 {
        return Err(bad());
    }
    Ok(name.to_string())
}

fn default_match_by_column_name() -> String {
    "CASE_INSENSITIVE".to_string()
}

/// Snowflake's maximum `STATEMENT_TIMEOUT_IN_SECONDS` (#862 M-051).
fn default_poll_timeout() -> Duration {
    Duration::from_secs(172_800)
}

fn default_create_table() -> bool {
    true
}

fn default_statement_timeout() -> Duration {
    Duration::ZERO
}

impl SnowflakeSinkConfig {
    /// Create a new config with required fields and sensible defaults.
    pub fn new(
        account: impl Into<String>,
        warehouse: impl Into<String>,
        database: impl Into<String>,
        schema: impl Into<String>,
        table: impl Into<String>,
        auth: SnowflakeAuth,
    ) -> Self {
        Self {
            account: account.into(),
            warehouse: warehouse.into(),
            database: database.into(),
            schema: schema.into(),
            table: table.into(),
            role: None,
            statement_timeout: default_statement_timeout(),
            create_table: default_create_table(),
            commit_rows: None,
            commit_bytes: None,
            auth: AuthSpec::Inline(auth),
            batch_size: DEFAULT_BATCH_SIZE,
            poll_timeout: default_poll_timeout(),
            bulk_load: None,
        }
    }

    /// Run the session under `role`.
    pub fn with_role(mut self, role: impl Into<String>) -> Self {
        self.role = Some(role.into());
        self
    }

    /// Set the server-side statement timeout (`Duration::ZERO` = Snowflake's
    /// maximum).
    pub fn with_statement_timeout(mut self, timeout: Duration) -> Self {
        self.statement_timeout = timeout;
        self
    }

    /// Opt out of auto-creating a missing target table (#580).
    pub fn with_create_table(mut self, create: bool) -> Self {
        self.create_table = create;
        self
    }

    /// Enable Arrow columnar bulk-load via an external Parquet stage (#381).
    pub fn with_bulk_load(mut self, stage: SnowflakeStageConfig) -> Self {
        self.bulk_load = Some(stage);
        self
    }

    /// Set the maximum wall-clock time spent polling an asynchronously
    /// executed INSERT for completion. Pass `Duration::ZERO` to poll forever.
    pub fn with_poll_timeout(mut self, timeout: Duration) -> Self {
        self.poll_timeout = timeout;
        self
    }

    /// Set the maximum number of records per Snowflake SQL REST API request.
    ///
    /// Pass `0` to opt out of re-chunking — the entire records slice handed
    /// to `write_batch` is sent in a single INSERT request, preserving
    /// upstream `StreamPage` framing.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }
}

impl SnowflakeSinkConfig {
    /// What a failed batch write leaves behind (#737): a commit group is one INSERT only when unchunked.
    pub fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        if self.batch_size == 0 {
            faucet_core::BatchAtomicity::Atomic
        } else {
            faucet_core::BatchAtomicity::BestEffort
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn stage_names_are_identifier_paths() {
        for ok in [
            "MY_STAGE",
            "@my_stage",
            "S.my_stage$1",
            "db.schema.stage",
            "\"My Stage\"",
            "db.\"a\"\"b\".stage",
            "_x",
        ] {
            assert_eq!(
                normalize_stage_name(ok).unwrap(),
                ok.trim_start_matches('@'),
                "{ok}"
            );
        }
        for bad in [
            "",
            "@",
            "x; DROP TABLE t",
            "s/../",
            "a b",
            "a(b)",
            "a.b.c.d",
            "a..b",
            ".a",
            "a.",
            "1abc",
            "\"\"",
            "\"unterminated",
            "a\"b\"",
            "stage'--",
        ] {
            assert!(normalize_stage_name(bad).is_err(), "{bad:?}");
        }
    }

    use super::*;

    fn sample_auth() -> SnowflakeAuth {
        SnowflakeAuth::OAuth {
            token: "tok".into(),
        }
    }

    fn sample_config() -> SnowflakeSinkConfig {
        SnowflakeSinkConfig::new(
            "xy12345",
            "COMPUTE_WH",
            "MY_DB",
            "PUBLIC",
            "events",
            sample_auth(),
        )
    }

    #[test]
    fn default_config() {
        let config = sample_config();
        assert_eq!(config.account, "xy12345");
        assert_eq!(config.warehouse, "COMPUTE_WH");
        assert_eq!(config.database, "MY_DB");
        assert_eq!(config.schema, "PUBLIC");
        assert_eq!(config.table, "events");
        assert_eq!(config.poll_timeout, Duration::from_secs(172_800));
    }

    #[test]
    fn batch_size_defaults_to_default_batch_size() {
        let config = sample_config();
        assert_eq!(config.batch_size, faucet_core::DEFAULT_BATCH_SIZE);
    }

    #[test]
    fn with_batch_size_overrides_default() {
        let config = sample_config().with_batch_size(250);
        assert_eq!(config.batch_size, 250);
    }

    #[test]
    fn batch_size_zero_is_accepted_as_no_batching_sentinel() {
        let config = sample_config().with_batch_size(0);
        assert_eq!(config.batch_size, 0);
        assert!(faucet_core::validate_batch_size(config.batch_size).is_ok());
    }

    #[test]
    fn batch_size_above_max_is_rejected_by_validate_batch_size() {
        let config = sample_config().with_batch_size(faucet_core::MAX_BATCH_SIZE + 1);
        assert!(faucet_core::validate_batch_size(config.batch_size).is_err());
    }

    #[test]
    fn with_bulk_load_sets_stage_and_defaults_deserialize() {
        let cfg = sample_config().with_bulk_load(SnowflakeStageConfig {
            stage: "STG".into(),
            url: "s3://b/p/".into(),
            storage_options: std::collections::HashMap::new(),
            match_by_column_name: default_match_by_column_name(),
            purge: false,
            credentials: Default::default(),
        });
        let stage = cfg.bulk_load.expect("bulk_load set");
        assert_eq!(stage.stage, "STG");
        assert_eq!(stage.match_by_column_name, "CASE_INSENSITIVE");
        assert!(!stage.purge);

        // JSON defaults: match_by_column_name + purge fall back sensibly.
        let json = r#"{ "stage": "S", "url": "gs://b/" }"#;
        let s: SnowflakeStageConfig = serde_json::from_str(json).unwrap();
        assert_eq!(s.match_by_column_name, "CASE_INSENSITIVE");
        assert!(!s.purge);
        assert!(s.storage_options.is_empty());
    }

    #[test]
    fn bulk_load_host_identity_follows_the_selected_credentials() {
        use serde_json::json;
        let host = |v: serde_json::Value| bulk_load_host_identity(&v);
        assert_eq!(
            host(json!({"stage": "S", "url": "s3://b/p/"})).as_deref(),
            Some("bulk_load.credentials")
        );
        assert_eq!(host(json!({"stage": "S", "url": "file:///tmp/x/"})), None);
        assert_eq!(
            host(json!({"stage": "S", "url": "s3://b/p/", "credentials": {
                "type": "access_key", "config": {"access_key_id": "a", "secret_access_key": "s"}}})),
            None
        );
        assert_eq!(
            host(
                json!({"stage": "S", "url": "s3://b/p/", "storage_options": {
                "aws_access_key_id": "a", "aws_secret_access_key": "s"}})
            ),
            None
        );
        assert_eq!(
            host(
                json!({"stage": "S", "url": "s3://b/p/", "storage_options": {
                "aws_access_key_id": "a", "aws_secret_access_key": "s", "aws_role_arn": "r"}})
            )
            .as_deref(),
            Some("bulk_load.storage_options.aws_role_arn")
        );
        assert_eq!(
            host(json!({"stage": "S", "url": "gs://b/p/", "credentials": {
                "type": "service_account_json_inline", "config": {"json": "{}"}}})),
            None
        );
        assert_eq!(
            host(json!({"stage": "S", "url": "azure://c/p/", "credentials": {
                "type": "sas_token", "config": {"sas_token": "?sv=1"}}})),
            None
        );
    }

    #[test]
    fn stage_debug_masks_storage_option_values() {
        let mut opts = std::collections::HashMap::new();
        opts.insert(
            "aws_secret_access_key".to_string(),
            "SUPER_SECRET".to_string(),
        );
        let stage = SnowflakeStageConfig {
            stage: "STG".into(),
            url: "s3://b/".into(),
            storage_options: opts,
            match_by_column_name: default_match_by_column_name(),
            purge: true,
            credentials: Default::default(),
        };
        let dbg = format!("{stage:?}");
        assert!(!dbg.contains("SUPER_SECRET"), "secret leaked: {dbg}");
        assert!(
            dbg.contains("aws_secret_access_key"),
            "key name shown: {dbg}"
        );
        assert!(dbg.contains("purge: true"), "{dbg}");
    }

    #[test]
    fn batch_size_deserializes_from_json() {
        let json = r#"{
            "account": "xy12345",
            "warehouse": "COMPUTE_WH",
            "database": "MY_DB",
            "schema": "PUBLIC",
            "table": "events",
            "auth": {"type": "oauth", "config": {"token": "tok"}},
            "batch_size": 250
        }"#;
        let config: SnowflakeSinkConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.batch_size, 250);
    }

    #[test]
    fn batch_size_defaults_when_absent_from_json() {
        let json = r#"{
            "account": "xy12345",
            "warehouse": "COMPUTE_WH",
            "database": "MY_DB",
            "schema": "PUBLIC",
            "table": "events",
            "auth": {"type": "oauth", "config": {"token": "tok"}}
        }"#;
        let config: SnowflakeSinkConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.batch_size, faucet_core::DEFAULT_BATCH_SIZE);
    }

    #[test]
    fn batch_atomicity_matches_the_write_path() {
        let c: SnowflakeSinkConfig = serde_json::from_value(serde_json::json!({"account": "xy12345", "warehouse": "W", "database": "D", "schema": "S", "table": "events", "auth": {"type": "oauth", "config": {"token": "tok"}}})).unwrap();
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::BestEffort);
        let c: SnowflakeSinkConfig = serde_json::from_value(serde_json::json!({"account": "xy12345", "warehouse": "W", "database": "D", "schema": "S", "table": "events", "auth": {"type": "oauth", "config": {"token": "tok"}}, "batch_size": 0})).unwrap();
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::Atomic);
    }

    #[test]
    fn match_by_column_name_is_a_validated_value() {
        for (input, want) in [
            ("case_sensitive", "CASE_SENSITIVE"),
            (" Case_Insensitive ", "CASE_INSENSITIVE"),
            ("NONE", "NONE"),
        ] {
            assert_eq!(normalize_match_by_column_name(input).unwrap(), want);
        }
        for bad in ["", "CASE_SENSITIVE; DROP TABLE t", "yes"] {
            assert!(normalize_match_by_column_name(bad).is_err(), "{bad:?}");
        }
    }
}
