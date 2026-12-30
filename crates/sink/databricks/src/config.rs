//! Databricks SQL warehouse sink configuration.

use faucet_core::staging::{StagingCleanup, StagingCredentials};
use faucet_core::{AuthSpec, DEFAULT_BATCH_SIZE, FaucetError, WriteMode, WriteSpec};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub use faucet_common_databricks::DatabricksAuth;

/// How a page is loaded into the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DatabricksLoadMethod {
    /// Stage the page when `staging` is configured and the page is at least
    /// `copy_threshold_bytes`; otherwise a multi-row `INSERT` (the default).
    #[default]
    Auto,
    /// Always a multi-row `INSERT … SELECT … FROM VALUES` through the
    /// Statement Execution API. No staging location needed.
    Insert,
    /// Always stage the page as Parquet, then `COPY INTO` (append) or read it
    /// with `read_files` (upsert / delete / exactly-once). Requires `staging`.
    CopyInto,
}

/// Where staged Parquet files are written before the warehouse loads them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DatabricksStagingConfig {
    /// Staging root. Either a Unity Catalog volume path
    /// (`/Volumes/<catalog>/<schema>/<volume>[/prefix]`, uploaded through the
    /// Files API with the sink's own credentials) or a cloud location the
    /// warehouse can read through an external location: `s3://bucket/prefix`,
    /// `gs://bucket/prefix`, or
    /// `abfss://container@account.dfs.core.windows.net/prefix`. Cloud locations
    /// need the crate's `staging` feature and ambient cloud credentials for the
    /// upload.
    #[schemars(extend("x-faucet-resource" = "url"))]
    pub location: String,
    /// When staged files are deleted after a load. Default `always`.
    #[serde(default)]
    pub cleanup: StagingCleanup,
    /// Extra `COPY_OPTIONS` entries appended verbatim to the append path's
    /// `COPY INTO`, e.g. `'mergeSchema' = 'false'`. The operator owns their
    /// correctness, except that `force` (anything but `'false'`) is refused: it
    /// disables the skip of already-loaded files that keeps a re-sent
    /// statement from loading a page twice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copy_options: Option<String>,
    /// How faucet authenticates to a cloud location when it uploads the
    /// files (default: the store's default chain, i.e. the identity of the
    /// host faucet runs on). Must stay unset for a volume, which uploads with
    /// the sink's own credentials.
    #[serde(default, skip_serializing_if = "StagingCredentials::is_default")]
    pub credentials: StagingCredentials,
}

fn default_true() -> bool {
    true
}
fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}
fn default_copy_threshold() -> usize {
    1024 * 1024
}
fn default_max_statement_bytes() -> usize {
    8 * 1024 * 1024
}
fn default_wait_timeout() -> u64 {
    50
}
fn default_poll_interval_ms() -> u64 {
    1000
}
fn default_statement_timeout() -> u64 {
    3600
}
fn default_max_retries() -> u32 {
    5
}
fn default_retry_backoff_ms() -> u64 {
    1000
}

/// Hard ceiling on one Statement Execution API request's statement text.
pub const STATEMENT_TEXT_LIMIT: usize = 16 * 1024 * 1024;

/// Configuration for the Databricks SQL warehouse sink.
///
/// Writes into a Delta table through a SQL warehouse's
/// [Statement Execution API](https://docs.databricks.com/api/workspace/statementexecution).
/// `write_mode` / `key` / `delete_marker` are flattened in from
/// [`WriteSpec`](faucet_core::WriteSpec).
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
pub struct DatabricksSinkConfig {
    /// Workspace base URL, e.g. `https://dbc-abc123.cloud.databricks.com`.
    #[schemars(extend("x-faucet-resource" = "url", "x-faucet-destination" = "connection"))]
    pub workspace_url: String,
    /// Target SQL warehouse id.
    pub warehouse_id: String,
    /// Authentication (PAT / OAuth bearer), inline or via a shared `auth: { ref }`
    /// (use an `oauth2` client-credentials provider for an M2M service principal).
    pub auth: AuthSpec<DatabricksAuth>,
    /// Unity Catalog catalog. When unset, the warehouse's default catalog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-destination" = "object"))]
    pub catalog: Option<String>,
    /// Target schema.
    #[schemars(extend("x-faucet-destination" = "object"))]
    pub schema: String,
    /// Target table.
    #[schemars(extend("x-faucet-destination" = "object"))]
    pub table: String,
    /// Create the table from the first page's inferred schema when it does not
    /// exist. Default `true`.
    #[serde(default = "default_true")]
    pub create_table: bool,
    /// Load path. Default `auto`.
    #[serde(default)]
    pub load_method: DatabricksLoadMethod,
    /// Staging location for `copy_into` / `auto`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging: Option<DatabricksStagingConfig>,
    /// `auto` stages a page whose estimated size is at least this many bytes.
    /// Default 1 MiB.
    #[serde(default = "default_copy_threshold")]
    pub copy_threshold_bytes: usize,
    /// Rows per `INSERT` / `MERGE` statement on the insert path (`0` = no row
    /// limit — statements are then bounded only by `max_statement_bytes`).
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Upper bound on one statement's SQL text on the insert path; a page is
    /// split into several statements above it. Default 8 MiB (the API accepts
    /// up to 16 MiB).
    #[serde(default = "default_max_statement_bytes")]
    pub max_statement_bytes: usize,
    /// Server-side wait before a statement goes async (`0` or `5`–`50` s).
    #[serde(default = "default_wait_timeout")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub wait_timeout_secs: u64,
    /// Poll cadence while a statement is queued or running (a serverless
    /// warehouse may take a minute to start). Default 1000 ms.
    #[serde(default = "default_poll_interval_ms")]
    #[schemars(extend("x-faucet-unit" = "milliseconds"))]
    pub poll_interval_ms: u64,
    /// Client deadline for one statement; the statement is cancelled when it
    /// is exceeded. `0` waits indefinitely. Default 3600 s.
    #[serde(default = "default_statement_timeout")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub statement_timeout_secs: u64,
    /// Retries on `429` / `503` and on Delta concurrent-write conflicts of
    /// idempotent statements. Default 5.
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    /// Base of the exponential retry backoff. Default 1000 ms.
    #[serde(default = "default_retry_backoff_ms")]
    #[schemars(extend("x-faucet-unit" = "milliseconds"))]
    pub retry_backoff_ms: u64,
    /// `write_mode` (`append` / `upsert` / `delete` / `overwrite`), `key`,
    /// `delete_marker`.
    #[serde(flatten)]
    pub write: WriteSpec,
}

impl std::fmt::Debug for DatabricksSinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabricksSinkConfig")
            .field("workspace_url", &self.workspace_url)
            .field("warehouse_id", &self.warehouse_id)
            .field("catalog", &self.catalog)
            .field("schema", &self.schema)
            .field("table", &self.table)
            .field("load_method", &self.load_method)
            .field("staging", &self.staging)
            .field("write", &self.write)
            .finish_non_exhaustive()
    }
}

impl DatabricksSinkConfig {
    /// What a failed write leaves behind: a page may span several statements,
    /// and the statements before the failing one have committed.
    pub fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        faucet_core::BatchAtomicity::BestEffort
    }

    /// A config with every optional field at its default.
    pub fn new(
        workspace_url: impl Into<String>,
        warehouse_id: impl Into<String>,
        schema: impl Into<String>,
        table: impl Into<String>,
        auth: DatabricksAuth,
    ) -> Self {
        Self {
            workspace_url: workspace_url.into(),
            warehouse_id: warehouse_id.into(),
            auth: AuthSpec::Inline(auth),
            catalog: None,
            schema: schema.into(),
            table: table.into(),
            create_table: true,
            load_method: DatabricksLoadMethod::Auto,
            staging: None,
            copy_threshold_bytes: default_copy_threshold(),
            batch_size: default_batch_size(),
            max_statement_bytes: default_max_statement_bytes(),
            wait_timeout_secs: default_wait_timeout(),
            poll_interval_ms: default_poll_interval_ms(),
            statement_timeout_secs: default_statement_timeout(),
            max_retries: default_max_retries(),
            retry_backoff_ms: default_retry_backoff_ms(),
            write: WriteSpec::default(),
        }
    }

    /// Validate the config at load time.
    pub fn validate(&self) -> Result<(), FaucetError> {
        for (name, v) in [
            ("workspace_url", &self.workspace_url),
            ("warehouse_id", &self.warehouse_id),
            ("schema", &self.schema),
            ("table", &self.table),
        ] {
            if v.trim().is_empty() {
                return Err(FaucetError::Config(format!(
                    "databricks sink: `{name}` must not be empty"
                )));
            }
        }
        if self.catalog.as_deref().is_some_and(|c| c.trim().is_empty()) {
            return Err(FaucetError::Config(
                "databricks sink: `catalog` must not be empty when set".into(),
            ));
        }
        if self.wait_timeout_secs != 0 && !(5..=50).contains(&self.wait_timeout_secs) {
            return Err(FaucetError::Config(format!(
                "databricks sink: `wait_timeout_secs` must be 0 or between 5 and 50 (got {})",
                self.wait_timeout_secs
            )));
        }
        faucet_core::validate_batch_size(self.batch_size)?;
        if self.poll_interval_ms == 0 {
            return Err(FaucetError::Config(
                "databricks sink: `poll_interval_ms` must be > 0 (0 would poll the workspace \
                 in a tight loop)"
                    .into(),
            ));
        }
        if self.max_statement_bytes == 0 || self.max_statement_bytes > STATEMENT_TEXT_LIMIT {
            return Err(FaucetError::Config(format!(
                "databricks sink: `max_statement_bytes` must be between 1 and {STATEMENT_TEXT_LIMIT}"
            )));
        }
        if self.load_method == DatabricksLoadMethod::CopyInto && self.staging.is_none() {
            return Err(FaucetError::Config(
                "databricks sink: `load_method: copy_into` requires a `staging` block".into(),
            ));
        }
        if let Some(s) = &self.staging {
            // A staged file name is unique per page, and `COPY INTO` skips a
            // file it already loaded: that is what makes a re-sent submit safe.
            // `force` turns that off, so the same file would load twice.
            if let Some(v) = s.copy_options.as_deref().and_then(copy_options_force)
                && v != "false"
            {
                return Err(FaucetError::Config(
                    "databricks sink: `staging.copy_options` must not set `force` (a staged file \
                     name is unique per page and `COPY INTO` skips files it already loaded, which \
                     keeps a re-sent statement from loading twice; `force` disables that)"
                        .into(),
                ));
            }
            let loc = crate::stage::StageLocation::parse(&s.location)?;
            if let Some(scheme) = loc.scheme() {
                s.credentials.check_scheme(scheme)?;
            } else if !s.credentials.is_default() {
                return Err(FaucetError::Config(
                    "databricks sink: a volume `staging.location` uploads with the sink's own \
                     credentials; remove `staging.credentials`"
                        .into(),
                ));
            }
        }
        self.write.validate()?;
        if self.write.write_mode == WriteMode::Overwrite && self.table.ends_with(OVW_SUFFIX) {
            return Err(FaucetError::Config(format!(
                "databricks sink: table names ending in `{OVW_SUFFIX}` are reserved for overwrite staging"
            )));
        }
        Ok(())
    }
}

/// The value of a `force` key in a `COPY_OPTIONS` text, if one is present.
///
/// A tolerant scan, not a parser: it looks for the word `force` (any case,
/// bare or quoted with `'`, `"` or backticks) followed by `=` and reads the
/// value token after it, ignoring everything else. Text it does not
/// understand yields `None` and is left to the operator. The accepted false
/// positive is the word `force =` inside another option's string value. Pure.
pub(crate) fn copy_options_force(text: &str) -> Option<String> {
    let b = text.as_bytes();
    let n = b.len();
    let is_word = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    let mut i = 0;
    while i < n {
        if !(b[i..].len() >= 5 && b[i..i + 5].eq_ignore_ascii_case(b"force")) {
            i += 1;
            continue;
        }
        // Not the tail of a longer word.
        let mut start = i;
        if start > 0 && is_word(b[start - 1]) {
            i += 1;
            continue;
        }
        let mut end = i + 5;
        if end < n && is_word(b[end]) {
            i += 1;
            continue;
        }
        // Optional closing quote after the key, optional opening quote before.
        if end < n && matches!(b[end], b'\'' | b'"' | b'`') {
            end += 1;
        }
        if start > 0 && matches!(b[start - 1], b'\'' | b'"' | b'`') {
            start -= 1;
        }
        let _ = start;
        let mut j = end;
        while j < n && b[j].is_ascii_whitespace() {
            j += 1;
        }
        if j >= n || b[j] != b'=' {
            i = end;
            continue;
        }
        j += 1;
        while j < n && b[j].is_ascii_whitespace() {
            j += 1;
        }
        let mut k = j;
        while k < n && !matches!(b[k], b',' | b')' | b' ' | b'\t' | b'\n' | b'\r') {
            k += 1;
        }
        let value = text[j..k].trim_matches(|c| matches!(c, '\'' | '"' | '`'));
        return Some(value.to_ascii_lowercase());
    }
    None
}

/// Overwrite staging-table suffix.
pub(crate) const OVW_SUFFIX: &str = faucet_core::idempotency::OVERWRITE_STAGING_SUFFIX;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn base() -> DatabricksSinkConfig {
        DatabricksSinkConfig::new(
            "https://x.cloud.databricks.com",
            "wh",
            "sales",
            "orders",
            DatabricksAuth::Pat { token: "t".into() },
        )
    }

    #[test]
    fn defaults_validate() {
        assert_eq!(
            base().batch_atomicity(),
            faucet_core::BatchAtomicity::BestEffort
        );
        let c = base();
        c.validate().unwrap();
        assert!(c.create_table);
        assert_eq!(c.load_method, DatabricksLoadMethod::Auto);
        assert_eq!(c.batch_size, DEFAULT_BATCH_SIZE);
        let d = format!("{c:?}");
        assert!(d.contains("orders") && !d.contains("\"t\""));
    }

    #[test]
    fn deserializes_full_shape_with_flattened_write_spec() {
        let c: DatabricksSinkConfig = serde_json::from_value(json!({
            "workspace_url": "https://x",
            "warehouse_id": "wh",
            "auth": {"type": "pat", "config": {"token": "t"}},
            "catalog": "main",
            "schema": "s",
            "table": "t",
            "load_method": "copy_into",
            "staging": {"location": "/Volumes/main/s/stage/faucet", "cleanup": "on_success"},
            "write_mode": "upsert",
            "key": ["id"]
        }))
        .unwrap();
        c.validate().unwrap();
        assert_eq!(c.write.write_mode, WriteMode::Upsert);
        assert_eq!(c.staging.unwrap().cleanup, StagingCleanup::OnSuccess);
    }

    #[test]
    fn rejects_invalid_configs() {
        type Mutate = Box<dyn Fn(&mut DatabricksSinkConfig)>;
        let cases: Vec<Mutate> = vec![
            Box::new(|c| c.workspace_url = " ".into()),
            Box::new(|c| c.warehouse_id = "".into()),
            Box::new(|c| c.schema = "".into()),
            Box::new(|c| c.table = "".into()),
            Box::new(|c| c.catalog = Some(" ".into())),
            Box::new(|c| c.wait_timeout_secs = 3),
            Box::new(|c| c.batch_size = faucet_core::MAX_BATCH_SIZE + 1),
            Box::new(|c| c.max_statement_bytes = 0),
            Box::new(|c| c.max_statement_bytes = STATEMENT_TEXT_LIMIT + 1),
            Box::new(|c| c.load_method = DatabricksLoadMethod::CopyInto),
            Box::new(|c| {
                c.staging = Some(DatabricksStagingConfig {
                    location: "ftp://nope".into(),
                    cleanup: StagingCleanup::Always,
                    copy_options: None,
                    credentials: Default::default(),
                })
            }),
            Box::new(|c| c.write.write_mode = WriteMode::Upsert),
            Box::new(|c| {
                c.staging = Some(DatabricksStagingConfig {
                    location: "/Volumes/a/b/c".into(),
                    cleanup: StagingCleanup::Always,
                    copy_options: None,
                    credentials: StagingCredentials::AccountKey {
                        account_key: "k".into(),
                    },
                })
            }),
            Box::new(|c| {
                c.staging = Some(DatabricksStagingConfig {
                    location: "gs://b/p".into(),
                    cleanup: StagingCleanup::Always,
                    copy_options: None,
                    credentials: StagingCredentials::AccountKey {
                        account_key: "k".into(),
                    },
                })
            }),
            Box::new(|c| {
                c.write.write_mode = WriteMode::Overwrite;
                c.table = "t__faucet_ovw".into();
            }),
        ];
        for (i, mutate) in cases.iter().enumerate() {
            let mut c = base();
            mutate(&mut c);
            assert!(c.validate().is_err(), "case {i} should be rejected");
        }
        let mut ok = base();
        ok.wait_timeout_secs = 0;
        ok.validate().unwrap();
    }

    #[test]
    fn force_in_copy_options_is_refused_unless_false() {
        for (text, want) in [
            ("'force' = 'true'", Some("true")),
            ("FORCE=TRUE", Some("true")),
            ("  \"Force\"  =  'True' ", Some("true")),
            ("`force` = true, 'mergeSchema' = 'false'", Some("true")),
            ("'mergeSchema' = 'false', 'force' = 'false'", Some("false")),
            ("'mergeSchema' = 'false'", None),
            ("'forceful' = 'true'", None),
            ("a_force = 'true'", None),
            ("garbage ((", None),
            ("", None),
        ] {
            assert_eq!(copy_options_force(text).as_deref(), want, "{text:?}");
        }
        let mut cfg = base();
        cfg.load_method = DatabricksLoadMethod::CopyInto;
        let staging = |opts: &str| DatabricksStagingConfig {
            location: "/Volumes/c/s/v".into(),
            cleanup: Default::default(),
            copy_options: Some(opts.into()),
            credentials: Default::default(),
        };
        cfg.staging = Some(staging("'force' = 'true'"));
        let e = cfg.validate().unwrap_err().to_string();
        assert!(e.contains("force"), "{e}");
        cfg.staging = Some(staging("'force' = 'false'"));
        cfg.validate().unwrap();
        cfg.staging = Some(staging("'mergeSchema' = 'false'"));
        cfg.validate().unwrap();
    }

    #[test]
    fn copy_options_force_skips_a_force_key_without_a_value() {
        assert_eq!(
            copy_options_force("'force' , FORCE = 'TRUE'").as_deref(),
            Some("true")
        );
        assert_eq!(copy_options_force("force"), None);
        assert_eq!(copy_options_force("force, other = 1"), None);
    }
}
