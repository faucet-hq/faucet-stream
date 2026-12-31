//! Databricks SQL query source configuration.

use faucet_core::{AuthSpec, DEFAULT_BATCH_SIZE, FaucetError};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// How the row path receives a statement's result (ignored under
/// `arrow_native`, which always uses external links).
#[derive(Clone, Copy, Debug, Serialize, Deserialize, JsonSchema, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResultDisposition {
    /// Chunks are downloaded from presigned cloud-storage URLs (no size cap;
    /// the client must be able to reach the workspace's storage). Default.
    #[default]
    ExternalLinks,
    /// Chunks are returned inside the API response. Databricks fails a
    /// statement whose result exceeds 25 MiB in this mode.
    Inline,
}

/// How the source replicates rows across runs.
///
/// Serializes as `{ type: full }` or
/// `{ type: incremental, column: "...", initial_value: ... }`.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, Default, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DatabricksReplication {
    /// Every run fetches the full result set (default).
    #[default]
    Full,
    /// Only rows not yet read, in `column` order, resuming from the stored
    /// bookmark (or `initial_value` on the first run).
    ///
    /// The source wraps the SQL as
    /// ``SELECT * FROM (<sql>) AS q WHERE q.`column` >= :_faucet_bookmark ORDER BY q.`column` ``
    /// and drops the rows it already emitted at the bookmark value, so rows
    /// that share a cursor value (ties, late commits) are never skipped.
    /// Every page carries a bookmark, so a crash replays at most one page.
    /// Write `${bookmark}` in the SQL (with `>=`) to apply the cursor further
    /// inside it; a strict `>` is refused. Rows whose `column` is NULL are
    /// never read.
    Incremental {
        /// Column whose value is the replication cursor (e.g. `updated_at`).
        column: String,
        /// Lower bound (inclusive) used on the first run, before any bookmark
        /// is stored.
        #[schemars(extend("x-faucet-opaque" = "cursor lower bound of any JSON type"))]
        initial_value: Value,
    },
}

fn default_wait_timeout() -> u64 {
    50
}

fn default_statement_timeout() -> u64 {
    3600
}

fn default_poll_interval() -> u64 {
    1
}

fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}

/// Authentication for the Databricks SQL Statement Execution API.
///
/// Both variants send `Authorization: Bearer <token>` — Databricks accepts a
/// Personal Access Token (PAT) or an OAuth machine-to-machine (M2M) access
/// token in the same header. Uses the project-wide adjacently-tagged
/// `{ type, config }` shape, e.g. `auth: { type: pat, config: { token: … } }`.
/// A shared `auth: { ref: <name> }` provider that yields a `Bearer`/`Token`
/// credential maps onto [`DatabricksAuth::Token`].
///
/// Same shape as [`faucet_common_databricks::DatabricksAuth`] (which the sink
/// uses); kept as this crate's own type so its public API is unchanged, and
/// converted with `From` where the shared client needs it.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "config", rename_all = "snake_case")]
pub enum DatabricksAuth {
    /// Databricks Personal Access Token.
    Pat {
        /// The token string (use `${env:…}` / `${vault:…}` to inject).
        token: String,
    },
    /// A pre-obtained OAuth (M2M) bearer token.
    Token {
        /// The bearer token string.
        token: String,
    },
}

impl std::fmt::Debug for DatabricksAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        faucet_common_databricks::DatabricksAuth::from(self.clone()).fmt(f)
    }
}

impl DatabricksAuth {
    /// The `Authorization` header value (`Bearer <token>`).
    pub fn authorization_value(&self) -> String {
        faucet_common_databricks::DatabricksAuth::from(self.clone()).authorization_value()
    }
}

impl From<DatabricksAuth> for faucet_common_databricks::DatabricksAuth {
    fn from(a: DatabricksAuth) -> Self {
        match a {
            DatabricksAuth::Pat { token } => Self::Pat { token },
            DatabricksAuth::Token { token } => Self::Token { token },
        }
    }
}

/// The shared-client form of an `auth` field.
pub(crate) fn shared_auth(
    auth: &AuthSpec<DatabricksAuth>,
) -> AuthSpec<faucet_common_databricks::DatabricksAuth> {
    match auth {
        AuthSpec::Inline(a) => AuthSpec::Inline(a.clone().into()),
        AuthSpec::Reference(r) => AuthSpec::Reference(r.clone()),
    }
}

/// A named SQL parameter passed to the statement (`:name` markers in the SQL).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DatabricksParam {
    /// Parameter name (the `:name` marker in the SQL, without the colon).
    pub name: String,
    /// Parameter value. Sent to Databricks as its string form; `null` binds a
    /// typed NULL.
    #[serde(default)]
    #[schemars(extend("x-faucet-opaque" = "bind value of any JSON type"))]
    pub value: Value,
    /// Optional Databricks SQL type (e.g. `INT`, `STRING`, `DATE`, `TIMESTAMP`).
    /// When omitted, Databricks treats the value as `STRING`.
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub param_type: Option<String>,
}

/// Configuration for the Databricks SQL query source.
///
/// Runs `sql` against a Databricks SQL Warehouse via the Statement Execution
/// REST API and streams the result rows as typed JSON objects.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DatabricksSourceConfig {
    /// Workspace base URL, e.g. `https://dbc-abc123.cloud.databricks.com`.
    #[schemars(extend("x-faucet-resource" = "url"))]
    pub workspace_url: String,
    /// Target SQL Warehouse id.
    pub warehouse_id: String,
    /// The SQL statement to run. May contain `:name` parameter markers (see
    /// [`parameters`](Self::parameters)) and a `${bookmark}` token for
    /// incremental replication.
    #[schemars(extend("x-faucet-sql" = true))]
    pub sql: String,
    /// Authentication (PAT / OAuth bearer), inline or via a shared `auth: { ref }`.
    pub auth: AuthSpec<DatabricksAuth>,
    /// Default Unity Catalog catalog for the statement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    /// Default schema for the statement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    /// Named SQL parameters (`:name` markers).
    #[serde(default)]
    pub parameters: Vec<DatabricksParam>,
    /// Server-side wait before the statement goes async (seconds). Databricks
    /// accepts `0` (fully async) or `5`–`50`. Defaults to `50`.
    #[serde(default = "default_wait_timeout")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub wait_timeout_secs: u64,
    /// Client poll cadence while the statement is `PENDING`/`RUNNING` (seconds).
    #[serde(default = "default_poll_interval")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub poll_interval_secs: u64,
    /// Client deadline for the statement to finish, in seconds; on expiry it is
    /// cancelled and the read fails. `0` waits indefinitely. Defaults to 3600.
    #[serde(default = "default_statement_timeout")]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub statement_timeout_secs: u64,
    /// Page size — rows accumulated before a `StreamPage` is emitted.
    /// Defaults to [`DEFAULT_BATCH_SIZE`](faucet_core::DEFAULT_BATCH_SIZE).
    ///
    /// `batch_size = 0` is the "no batching" sentinel: result chunks are fully
    /// drained and the entire result set is emitted in a single page. Useful
    /// for small lookup tables or for sinks (e.g. SQL `COPY`, BigQuery load
    /// jobs) that prefer one large request to many small ones.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Fetch results as Apache Arrow instead of JSON. When `true`, the
    /// statement is submitted with `EXTERNAL_LINKS` disposition +
    /// `ARROW_STREAM` format; each chunk's presigned link is fetched and
    /// decoded as an Arrow IPC stream. This enables the **columnar** fast path
    /// ([`Source::stream_batches`](faucet_core::Source::stream_batches)) so a
    /// `databricks → parquet`/`delta` chain skips the per-cell JSON decode.
    ///
    /// Requires the crate-local `arrow` feature, and (in this release) only
    /// [`DatabricksReplication::Full`] — the columnar path does not run the
    /// per-row cursor bookmark. Defaults to `false` (the
    /// `INLINE` + `JSON_ARRAY` row path, unchanged). RFC 0002 / #375.
    #[serde(default)]
    pub arrow_native: bool,
    /// Read the result as typed Arrow columns instead of one JSON object per
    /// row, when the destination is the Parquet file sink (default `false`).
    ///
    /// The columns equal the records the row path emits, value for value, and
    /// pages cut at the same `batch_size`, so the output does not change. It
    /// applies only to a full read with `batch_size` above `0` and only when
    /// every result column is a boolean, integer, float or text-rendered type
    /// (`STRING`, `DECIMAL`, dates, timestamps, ...); a statement with an
    /// `ARRAY`, `MAP` or `STRUCT` column (or a type unknown to the connector)
    /// is read on rows as a whole, and a cell that does not have its column's
    /// shape moves the rest of the statement to rows. Incremental reads always
    /// use rows. Not combinable with `arrow_native`, which has its own columnar
    /// read of `ARROW_STREAM` results. The source byte counters measure Arrow
    /// memory rather than the JSON estimate while a batch is read, so usage
    /// estimates differ between the two paths.
    #[serde(default)]
    pub columnar: bool,
    /// How the row path fetches results: `external_links` (default) downloads
    /// each chunk from a presigned URL, so results of any size stream;
    /// `inline` keeps them in the API response, which Databricks caps at
    /// 25 MiB. Use `inline` only when the client cannot reach the workspace's
    /// cloud storage.
    #[serde(default)]
    pub result_disposition: ResultDisposition,
    /// Replication mode. Defaults to [`DatabricksReplication::Full`].
    #[serde(default)]
    pub replication: DatabricksReplication,
    /// Explicit state-store key for the incremental bookmark. When unset, a key
    /// is derived from the workspace/warehouse and a query fingerprint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_key: Option<String>,
}

impl DatabricksSourceConfig {
    /// Validate the config; returns a human-readable error if invalid.
    pub fn validate(&self) -> Result<(), FaucetError> {
        if self.workspace_url.trim().is_empty() {
            return Err(FaucetError::Config(
                "databricks: `workspace_url` must not be empty".into(),
            ));
        }
        if self.warehouse_id.trim().is_empty() {
            return Err(FaucetError::Config(
                "databricks: `warehouse_id` must not be empty".into(),
            ));
        }
        if self.sql.trim().is_empty() {
            return Err(FaucetError::Config(
                "databricks: `sql` must not be empty".into(),
            ));
        }
        // Databricks accepts wait_timeout of 0 (async) or 5..=50 seconds.
        if self.wait_timeout_secs != 0 && !(5..=50).contains(&self.wait_timeout_secs) {
            return Err(FaucetError::Config(format!(
                "databricks: `wait_timeout_secs` must be 0 or between 5 and 50 (got {})",
                self.wait_timeout_secs
            )));
        }
        faucet_core::validate_batch_size(self.batch_size)?;
        if let DatabricksReplication::Incremental {
            column,
            initial_value,
        } = &self.replication
        {
            if column.trim().is_empty() {
                return Err(FaucetError::Config(
                    "databricks: incremental replication `column` must not be empty".into(),
                ));
            }
            if initial_value.is_null() {
                return Err(FaucetError::Config(
                    "databricks: incremental replication requires a non-null `initial_value`"
                        .into(),
                ));
            }
            if faucet_core::replication::cursor::strict_comparison(&self.sql, BOOKMARK_TOKEN) {
                return Err(FaucetError::Config(format!(
                    "databricks: compare `{BOOKMARK_TOKEN}` with `>=`, not `>`: the source \
                     re-reads the bookmark value and drops the rows it already emitted, and a \
                     strict comparison skips rows that share it"
                )));
            }
        }
        if self.columnar && self.arrow_native {
            return Err(FaucetError::Config(
                "databricks: `columnar` and `arrow_native` cannot be combined: `arrow_native` \
                 already reads the result as Arrow, `columnar` reads the JSON result as typed \
                 batches"
                    .into(),
            ));
        }
        if self.arrow_native {
            if !cfg!(feature = "arrow") {
                return Err(FaucetError::Config(
                    "databricks: `arrow_native` requires the crate-local `arrow` feature to be \
                     enabled"
                        .into(),
                ));
            }
            if !matches!(self.replication, DatabricksReplication::Full) {
                return Err(FaucetError::Config(
                    "databricks: `arrow_native` currently supports only `replication: full` — the \
                     columnar path does not track the cursor bookmark"
                        .into(),
                ));
            }
        }
        Ok(())
    }
}

/// The token SQL uses to read the incremental bookmark
/// (`WHERE updated_at >= ${bookmark}`).
pub const BOOKMARK_TOKEN: &str = "${bookmark}";

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn base() -> DatabricksSourceConfig {
        DatabricksSourceConfig {
            workspace_url: "https://x.cloud.databricks.com".into(),
            warehouse_id: "wh1".into(),
            sql: "SELECT 1".into(),
            auth: AuthSpec::Inline(DatabricksAuth::Pat { token: "t".into() }),
            catalog: None,
            schema: None,
            parameters: Vec::new(),
            wait_timeout_secs: default_wait_timeout(),
            poll_interval_secs: default_poll_interval(),
            statement_timeout_secs: default_statement_timeout(),
            batch_size: DEFAULT_BATCH_SIZE,
            arrow_native: false,
            columnar: false,
            result_disposition: ResultDisposition::default(),
            replication: DatabricksReplication::Full,
            state_key: None,
        }
    }

    #[test]
    fn valid_config_passes() {
        base().validate().unwrap();
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn arrow_native_full_passes_but_incremental_rejected() {
        let mut c = base();
        c.arrow_native = true;
        c.validate().unwrap();
        c.replication = DatabricksReplication::Incremental {
            column: "ts".into(),
            initial_value: json!("2026-01-01"),
        };
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("arrow_native"));
    }

    #[cfg(not(feature = "arrow"))]
    #[test]
    fn arrow_native_requires_feature() {
        let mut c = base();
        c.arrow_native = true;
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("arrow"));
    }

    #[test]
    fn auth_is_bearer_for_both_variants() {
        assert_eq!(
            DatabricksAuth::Pat {
                token: "abc".into()
            }
            .authorization_value(),
            "Bearer abc"
        );
        assert_eq!(
            DatabricksAuth::Token {
                token: "xyz".into()
            }
            .authorization_value(),
            "Bearer xyz"
        );
        let dbg = format!(
            "{:?}",
            DatabricksAuth::Token {
                token: "xyz".into()
            }
        );
        assert!(!dbg.contains("xyz"));
        let r = shared_auth(&AuthSpec::Reference(faucet_core::AuthReference {
            name: "p".into(),
        }));
        assert!(matches!(r, AuthSpec::Reference(_)));
    }

    #[test]
    fn rejects_empty_required_fields() {
        let mut c = base();
        c.workspace_url = "  ".into();
        assert!(c.validate().is_err());
        let mut c = base();
        c.warehouse_id = "".into();
        assert!(c.validate().is_err());
        let mut c = base();
        c.sql = "".into();
        assert!(c.validate().is_err());
    }

    #[test]
    fn rejects_bad_wait_timeout() {
        let mut c = base();
        c.wait_timeout_secs = 3; // not 0 and not in 5..=50
        assert!(c.validate().is_err());
        c.wait_timeout_secs = 51;
        assert!(c.validate().is_err());
        c.wait_timeout_secs = 0; // allowed (fully async)
        assert!(c.validate().is_ok());
    }

    #[test]
    fn rejects_bad_incremental_settings() {
        for (sql, column, initial, needle) in [
            ("SELECT * FROM t", " ", json!(0), "column"),
            ("SELECT * FROM t", "ts", json!(null), "initial_value"),
            (
                "SELECT * FROM t WHERE ts > ${bookmark}",
                "ts",
                json!(0),
                ">=",
            ),
        ] {
            let mut c = base();
            c.sql = sql.into();
            c.replication = DatabricksReplication::Incremental {
                column: column.into(),
                initial_value: initial,
            };
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains(needle), "{err}");
        }
    }

    #[test]
    fn rejects_oversized_batch() {
        let mut c = base();
        c.batch_size = faucet_core::MAX_BATCH_SIZE + 1;
        assert!(c.validate().is_err());
    }

    #[test]
    fn deserializes_full_shape() {
        let v = json!({
            "workspace_url": "https://x.cloud.databricks.com",
            "warehouse_id": "wh1",
            "sql": "SELECT * FROM t WHERE id > :min",
            "auth": { "type": "pat", "config": { "token": "tok" } },
            "catalog": "main",
            "schema": "sales",
            "parameters": [{ "name": "min", "value": 10, "type": "INT" }],
            "wait_timeout_secs": 30,
            "batch_size": 500
        });
        let c: DatabricksSourceConfig = serde_json::from_value(v).unwrap();
        assert_eq!(c.warehouse_id, "wh1");
        assert_eq!(c.catalog.as_deref(), Some("main"));
        assert_eq!(c.parameters.len(), 1);
        assert_eq!(c.parameters[0].name, "min");
        assert_eq!(c.parameters[0].param_type.as_deref(), Some("INT"));
        c.validate().unwrap();
    }

    #[test]
    fn columnar_is_off_by_default_and_refuses_arrow_native() {
        let cfg: DatabricksSourceConfig = serde_json::from_value(json!({
            "workspace_url": "https://x.cloud.databricks.com",
            "warehouse_id": "wh",
            "sql": "SELECT 1",
            "auth": { "type": "pat", "config": { "token": "t" } }
        }))
        .unwrap();
        assert!(!cfg.columnar);
        let mut c = base();
        c.columnar = true;
        c.validate().unwrap();
        c.arrow_native = true;
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("cannot be combined"), "{err}");
    }

    /// A `columnar`-only build (no `arrow`) offers the scalar read and still
    /// refuses `arrow_native`.
    #[cfg(all(feature = "columnar", not(feature = "arrow")))]
    #[test]
    fn columnar_only_build_refuses_arrow_native() {
        let mut c = base();
        c.arrow_native = true;
        assert!(c.validate().unwrap_err().to_string().contains("arrow"));
        let mut c = base();
        c.columnar = true;
        c.validate().unwrap();
    }
}
