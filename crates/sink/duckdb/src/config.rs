//! DuckDB sink configuration.

use faucet_core::DEFAULT_BATCH_SIZE;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// How to map JSON records to table columns.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[schemars(extend("x-faucet-union" = "external"))]
#[serde(rename_all = "snake_case")]
pub enum DuckdbColumnMapping {
    /// Insert each record as a single JSON text column.
    Json {
        /// Name of the text column each record is written to as JSON.
        column: String,
    },
    /// Map top-level JSON keys directly to table columns. A key with no
    /// matching column is added to the table (`ALTER TABLE … ADD COLUMN`)
    /// when `create_table` is true, and fails the write when it is false.
    AutoMap,
}

impl Default for DuckdbColumnMapping {
    fn default() -> Self {
        Self::Json {
            column: "data".into(),
        }
    }
}

/// Configuration for the DuckDB sink.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DuckdbSinkConfig {
    /// Path to the DuckDB database file, or `:memory:`. A `duckdb://` /
    /// `duckdb:` scheme prefix is accepted and stripped.
    #[schemars(extend("x-faucet-resource" = "path", "x-faucet-destination" = "connection"))]
    pub database: String,
    /// Target table name.
    #[schemars(extend("x-faucet-destination" = "object:ci"))]
    pub table_name: String,
    /// How to map JSON records to columns.
    #[serde(default)]
    pub column_mapping: DuckdbColumnMapping,
    /// Maximum number of rows per multi-row INSERT. Defaults to
    /// [`DEFAULT_BATCH_SIZE`] (1000). `batch_size = 0` writes the entire
    /// upstream slice as a single multi-row INSERT (no re-chunking).
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Create the target table if it does not exist, inferring the columns
    /// from the first written page (#580). Enabled by default: a first-ever
    /// sync cannot assume the destination already exists. Every inferred
    /// column is created nullable. Set `false` to require the table to
    /// pre-exist and fail fast when it is missing.
    #[serde(default = "default_create_table")]
    pub create_table: bool,
    /// Confine the connection to the target database: no file or network
    /// access, no extension install/autoload, and the configuration locked.
    /// The setting applies to the whole database instance, which sinks on the
    /// same file in one process share. Defaults to `false`. `faucet serve`
    /// forces it on for every config it did not load from its own triggers
    /// file.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[schemars(extend("x-faucet-sandbox" = true))]
    pub sandbox: bool,
}

fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}

fn default_create_table() -> bool {
    true
}

impl DuckdbSinkConfig {
    /// Create a new config with required fields and sensible defaults.
    pub fn new(database: impl Into<String>, table_name: impl Into<String>) -> Self {
        Self {
            database: database.into(),
            table_name: table_name.into(),
            column_mapping: DuckdbColumnMapping::default(),
            batch_size: DEFAULT_BATCH_SIZE,
            create_table: default_create_table(),
            sandbox: false,
        }
    }

    /// Confine the connection to the target database (see [`Self::sandbox`]).
    pub fn with_sandbox(mut self, sandbox: bool) -> Self {
        self.sandbox = sandbox;
        self
    }

    /// Opt out of auto-creating a missing target table (#580).
    pub fn with_create_table(mut self, create: bool) -> Self {
        self.create_table = create;
        self
    }

    /// Set the column mapping strategy.
    pub fn column_mapping(mut self, mapping: DuckdbColumnMapping) -> Self {
        self.column_mapping = mapping;
        self
    }

    /// Set the maximum number of rows per multi-row INSERT. `0` disables
    /// re-chunking.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// The filesystem path with any `duckdb://` / `duckdb:` scheme stripped.
    pub(crate) fn resolved_path(&self) -> &str {
        self.database
            .trim_start_matches("duckdb://")
            .trim_start_matches("duckdb:")
    }
}

impl DuckdbSinkConfig {
    /// The checks the constructor makes before it opens the database, so
    /// `faucet validate` reports them instead of the first run.
    pub fn validate(&self) -> Result<(), faucet_core::FaucetError> {
        faucet_core::validate_batch_size(self.batch_size).map(|_| ())
    }

    /// What a failed batch write leaves behind (#737): every chunk of a batch runs in one transaction.
    pub fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        faucet_core::BatchAtomicity::Atomic
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config() {
        let config = DuckdbSinkConfig::new(":memory:", "events");
        assert_eq!(config.table_name, "events");
        assert_eq!(config.batch_size, DEFAULT_BATCH_SIZE);
        assert!(matches!(
            config.column_mapping,
            DuckdbColumnMapping::Json { ref column } if column == "data"
        ));
    }

    #[test]
    fn builder_methods() {
        let config = DuckdbSinkConfig::new(":memory:", "events")
            .column_mapping(DuckdbColumnMapping::AutoMap)
            .with_batch_size(100);
        assert_eq!(config.batch_size, 100);
        assert!(matches!(
            config.column_mapping,
            DuckdbColumnMapping::AutoMap
        ));
    }

    #[test]
    fn batch_size_deserializes_and_defaults() {
        let json = r#"{ "database": ":memory:", "table_name": "events" }"#;
        let config: DuckdbSinkConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.batch_size, DEFAULT_BATCH_SIZE);
        let json2 = r#"{ "database": ":memory:", "table_name": "e", "batch_size": 250 }"#;
        let config2: DuckdbSinkConfig = serde_json::from_str(json2).unwrap();
        assert_eq!(config2.batch_size, 250);
    }

    #[test]
    fn batch_atomicity_matches_the_write_path() {
        let c: DuckdbSinkConfig = serde_json::from_value(
            serde_json::json!({"database": ":memory:", "table_name": "events"}),
        )
        .unwrap();
        assert_eq!(c.batch_atomicity(), faucet_core::BatchAtomicity::Atomic);
    }
}
