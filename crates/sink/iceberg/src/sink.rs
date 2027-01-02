//! `IcebergSink` — `faucet_core::Sink` implementation for Apache Iceberg.
//!
//! Records are accumulated as Arrow `RecordBatch`es, written via the iceberg
//! writer pipeline to Parquet data files, and committed in one
//! `Transaction::fast_append` snapshot per `flush()`.
//!
//! ## Flush contract
//!
//! Callers **must** call `flush()` when they are done writing. Unflushed data
//! files are abandoned: they are written to object storage but never committed
//! as an Iceberg snapshot. The pipeline (via `faucet-core`) calls `flush()`
//! automatically at the end of each `StreamPage`.
//!
//! ## Commit failure & conflict handling
//!
//! Iceberg commits use optimistic concurrency. `Transaction::commit` in
//! iceberg-rust 0.11.0 already handles benign races: on a retryable conflict it
//! reloads the table metadata and re-applies the `fast_append` against the
//! latest snapshot **without re-uploading the data files**, retrying with
//! exponential backoff. The retry budget is tunable via the standard
//! `commit.retry.*` table properties (e.g. `commit.retry.num-retries`), which
//! can be set through [`IcebergSinkConfig::snapshot_properties`] at table
//! creation. So a concurrent writer that commits between our load and our
//! commit does **not** abort the run — it is transparently retried.
//!
//! If the commit *definitively* fails after those retries are exhausted (a
//! competing writer won), the already-uploaded data files are orphaned —
//! written to object storage but never referenced by any snapshot. By default
//! the error propagates so the run aborts without advancing the bookmark, and
//! the orphans remain until you run Iceberg's standard `remove_orphan_files`
//! maintenance (e.g. via Spark / pyiceberg).
//!
//! Set [`IcebergSinkConfig::cleanup_orphans_on_failure`] to reclaim newly
//! uploaded files when the sink can confirm no commit was submitted. Once a
//! submission is attempted, the files remain available for catalog recovery.
//!
//! ## Schema management
//!
//! When `create_if_missing: true` (the default) and no table exists yet, the
//! Iceberg schema is inferred from the first batch using `infer_arrow_schema`
//! and `arrow_to_iceberg_schema`. On subsequent batches the table's existing
//! schema (converted back to Arrow with `iceberg_to_arrow_schema`) is used so
//! the writer and the table stay in sync.
//!
//! When `create_if_missing: false` the table is loaded at `new()` time; a
//! missing table produces a `FaucetError::Sink` immediately.

use faucet_core::CallExt as _;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use faucet_common_iceberg::{StorageReload, storage_reload, with_storage_of};
use faucet_core::driver::{
    CommitTokenDriver, DriverSink, PageWrite, RowPolicy, SchemaDriver, SinkDriver,
};
use faucet_core::{CallSlot, FaucetError};
use iceberg::io::FileIO;
use iceberg::spec::{DataFile, Transform, UnboundPartitionSpec};
use iceberg::table::Table;
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use serde_json::Value;
use tokio::sync::Mutex;

use crate::commit_guard::{CommitFailure, CommitGuard, CommitOutcome, Watermark};
use crate::config::{IcebergSinkConfig, PartitionField};
use crate::schema::{
    arrow_to_iceberg_schema, arrow_to_json_schema, iceberg_to_arrow_schema, infer_arrow_schema,
    json_to_record_batch,
};
use crate::writer::{TableWriter, compression_from_str};
use faucet_common_iceberg::build_catalog;

// ── Interior state ────────────────────────────────────────────────────────────

/// Interior-mutable state shared across `Sink` method calls.
///
/// All mutation goes through `Mutex<SinkState>`. The `Mutex` is `tokio::sync::Mutex`
/// so `await` inside the guard compiles without issue.
struct SinkState {
    /// `None` until the first `write_batch` call (deferred when `create_if_missing`).
    /// Set to `Some` on first write or at `new()` when not deferred.
    table: Option<Table>,

    /// Open writer, if any. `None` between rollovers and between flushes.
    writer: Option<TableWriter>,

    /// `DataFile`s accumulated from closed writers, awaiting the next commit.
    pending_files: Vec<DataFile>,

    /// Exactly-once commit token to stamp onto the next committed snapshot.
    /// Set by `write_batch_idempotent` and consumed (cleared) by `commit_pending`.
    pending_commit: Option<(String, String)>,

    /// Blocks reuse after a partial write or a consuming operation whose outcome is uncertain.
    poisoned: Option<String>,

    /// Record fields the table schema lacks, already warned about once.
    warned_fields: std::collections::HashSet<String>,

    /// The storage preflight ran on a handle of this instance.
    preflighted: bool,

    /// The handle kept after a commit could not carry the storage settings
    /// over: the next writer must reload the table, or fail.
    storage_stale: bool,
}

impl SinkState {
    fn new(preloaded: Option<Table>) -> Self {
        Self {
            table: preloaded,
            writer: None,
            pending_files: Vec::new(),
            pending_commit: None,
            poisoned: None,
            warned_fields: std::collections::HashSet::new(),
            preflighted: false,
            storage_stale: false,
        }
    }

    /// Keep `committed`'s metadata with `storage`'s `FileIO`; when the handle
    /// cannot be rebuilt keep `committed` and make the next writer reload.
    fn keep_committed(&mut self, committed: Table, storage: &Table) {
        self.table = Some(match with_storage_of(&committed, storage) {
            Ok(table) => table,
            Err(e) => {
                tracing::warn!(
                    table = %faucet_common_iceberg::preflight::table_name(&committed),
                    "iceberg: could not carry the storage settings over to the committed table \
                     handle ({e}); the next write reloads the table and fails if that reload fails"
                );
                self.storage_stale = true;
                committed
            }
        });
    }

    fn check_poisoned(&self) -> Result<(), FaucetError> {
        match &self.poisoned {
            Some(cause) => Err(FaucetError::Sink(format!(
                "iceberg: this sink cannot be reused after an incomplete operation ({cause}); \
                 start a fresh sink and resume from durable state"
            ))),
            None => Ok(()),
        }
    }

    fn check_untracked_write(&self) -> Result<(), FaucetError> {
        if self.pending_commit.is_some() {
            return Err(FaucetError::Sink(
                "iceberg: flush the pending tokened page before writing more rows".into(),
            ));
        }
        Ok(())
    }

    /// Discard everything uncommitted and refuse further writes.
    fn poison(&mut self, cause: &FaucetError) {
        self.writer = None;
        self.pending_files.clear();
        self.pending_commit = None;
        self.poisoned = Some(cause.to_string());
    }

    /// Warn once per record field the table schema does not have.
    fn warn_dropped_fields(&mut self, schema: &arrow::datatypes::SchemaRef, records: &[Value]) {
        for field in crate::schema::unknown_fields(schema, records) {
            if self.warned_fields.insert(field.to_string()) {
                tracing::warn!(
                    field = %field,
                    "iceberg sink: dropping a field the table schema does not have"
                );
            }
        }
    }
}

/// The table property that retains evidence of `scope`'s most recent commit
/// after its snapshot expires. A long
/// scope is shortened to a digest form, since catalogs cap property keys
/// (Glue at 255 bytes); shorter scopes keep their verbatim key.
pub(crate) fn token_property(scope: &str) -> String {
    format!(
        "{}.{}",
        faucet_core::idempotency::ICEBERG_TOKEN_PROP,
        faucet_core::idempotency::scope_key(scope, MAX_PROPERTY_SCOPE)
    )
}

/// The longest scope [`token_property`] keeps verbatim: 255 bytes minus the
/// `faucet.commit-token.` prefix.
const MAX_PROPERTY_SCOPE: usize = 200;

/// The key an earlier release wrote a long scope's token under.
fn legacy_token_property(scope: &str) -> String {
    format!("{}.{scope}", faucet_core::idempotency::ICEBERG_TOKEN_PROP)
}

// ── IcebergSink ───────────────────────────────────────────────────────────────

/// An Apache Iceberg sink.
///
/// Writes records to an Iceberg table via the `fast_append` transaction action,
/// creating one snapshot per `flush()` call.
pub struct IcebergSink {
    inner: DriverSink<IcebergDriver>,
}

/// The connector's I/O primitives (RFC 0014).
pub(crate) struct IcebergDriver {
    config: IcebergSinkConfig,
    catalog: Arc<dyn Catalog>,
    state: Mutex<SinkState>,
}

impl std::fmt::Debug for IcebergSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSink")
            .field("config", &self.inner.driver().config)
            .finish_non_exhaustive()
    }
}

impl IcebergSink {
    /// Create a new sink from the given configuration.
    ///
    /// Validates the config, builds the catalog client, and — when
    /// `create_if_missing: false` — loads and validates the target table.
    pub async fn new(config: IcebergSinkConfig) -> Result<Self, FaucetError> {
        Ok(Self {
            inner: DriverSink::new(IcebergDriver::new(config).await?),
        })
    }

    #[cfg(test)]
    fn build_partition_spec(
        pfs: &[PartitionField],
        iceberg_schema: &iceberg::spec::Schema,
    ) -> Result<Option<UnboundPartitionSpec>, FaucetError> {
        IcebergDriver::build_partition_spec(pfs, iceberg_schema)
    }
}

#[async_trait]
impl faucet_core::Sink for IcebergSink {
    faucet_core::forward_sink!(inner);
}

/// Whether `e` reports that the thing being created already exists.
fn is_already_exists(e: &iceberg::Error, kind: iceberg::ErrorKind) -> bool {
    e.kind() == kind
}

impl IcebergDriver {
    async fn new(config: IcebergSinkConfig) -> Result<Self, FaucetError> {
        // `validate()` enforces append-only (rejects upsert/delete/overwrite)
        // among the other config checks, before any catalog I/O.
        config.validate()?;

        let catalog = build_catalog(&(&config.catalog).into()).await?;

        let preloaded: Option<Table> = if !config.create_if_missing {
            // `create_if_missing = false`: load now so a missing table is caught
            // immediately at startup rather than silently on first write.
            let ns = NamespaceIdent::from_strs(config.namespace.iter().map(String::as_str))
                .map_err(|e| FaucetError::Sink(format!("iceberg: invalid namespace: {e}")))?;
            let tid = TableIdent::new(ns, config.table.clone());
            let table = catalog.load_table(&tid).await.map_err(|e| {
                FaucetError::Sink(format!(
                    "iceberg: table '{}' does not exist and create_if_missing is false: {e}",
                    config.table
                ))
            })?;
            Some(table)
        } else {
            None
        };

        let driver = Self {
            config,
            catalog,
            state: Mutex::new(SinkState::new(None)),
        };
        // The storage check runs, bounded, before the first writer opens.
        if let Some(table) = preloaded {
            driver.state.lock().await.table = Some(table);
        }
        Ok(driver)
    }

    /// The table's storage checked against the configured credentials.
    async fn storage_verdict(
        &self,
        table: &Table,
    ) -> faucet_common_iceberg::preflight::StorageVerdict {
        let inner = self.config.catalog.inner();
        let expect = faucet_common_iceberg::preflight::StorageExpectation::new(
            &inner.properties,
            inner.access_delegation,
        );
        faucet_common_iceberg::preflight::check_table_storage(table, &expect).await
    }

    /// Fail on a refusal, log a warning.
    fn apply_verdict(
        &self,
        verdict: faucet_common_iceberg::preflight::StorageVerdict,
    ) -> Result<(), FaucetError> {
        use faucet_common_iceberg::preflight::StorageVerdict;
        match verdict {
            StorageVerdict::Refuse(e) => Err(e),
            StorageVerdict::Warn(w) => {
                tracing::warn!(table = %self.config.table, "{w}");
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// `faucet doctor`'s `storage` probe: the table's storage checked with the
    /// credentials the catalog hands out, bounded by `ctx.timeout`.
    async fn storage_probe(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
        tid: &TableIdent,
    ) -> faucet_core::check::Probe {
        use faucet_common_iceberg::preflight::StorageVerdict;
        use faucet_core::check::Probe;
        let started = std::time::Instant::now();
        let hint = "Give the storage credentials: have the catalog vend them \
                    (catalog.access_delegation: vended_credentials) or set them in \
                    catalog.properties.";
        let checked = tokio::time::timeout(ctx.timeout, async {
            let table = self
                .catalog
                .load_table(tid)
                .within(calls, "catalog")
                .await?
                .map_err(|e| FaucetError::Sink(format!("iceberg: load_table failed: {e}")))?;
            calls
                .call_once("probe", async { Ok(self.storage_verdict(&table).await) })
                .await
        })
        .await;
        match checked {
            Ok(Ok(StorageVerdict::Refuse(e))) => {
                Probe::fail_hint("storage", started.elapsed(), e.to_string(), hint)
            }
            Ok(Ok(StorageVerdict::Warn(w))) => {
                Probe::fail_hint("storage", started.elapsed(), w, hint)
            }
            Ok(Ok(_)) => Probe::pass("storage", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint("storage", started.elapsed(), e.to_string(), hint),
            Err(_) => Probe::fail_hint(
                "storage",
                started.elapsed(),
                format!("iceberg storage probe timed out after {:?}", ctx.timeout),
                "Check network reachability to the object store.",
            ),
        }
    }

    /// Run the storage preflight once per instance, before its first writer.
    async fn preflight(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
        table: &Table,
    ) -> Result<(), FaucetError> {
        if state.preflighted {
            return Ok(());
        }
        let verdict = calls
            .call_once("probe", async { Ok(self.storage_verdict(table).await) })
            .await;
        match verdict {
            Ok(v) => self.apply_verdict(v)?,
            Err(e @ FaucetError::Cancelled { .. }) => return Err(e),
            Err(e) => tracing::warn!(
                table = %self.config.table,
                "iceberg: the storage check of table '{}' did not finish ({e}); the first write \
                 will show whether the storage works",
                self.config.table
            ),
        }
        state.preflighted = true;
        Ok(())
    }

    /// Reload the table only to take fresh storage settings: its metadata and
    /// metadata location stay those of `table`, so a catalog that lags behind a
    /// commit of this run can never bring an older schema back.
    async fn refresh_storage(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
        table: Table,
    ) -> Result<Table, FaucetError> {
        let ident = table.identifier().clone();
        let name = faucet_common_iceberg::preflight::table_name(&table);
        let reloaded = calls
            .call_once("catalog", async {
                Ok(self.catalog.load_table(&ident).await)
            })
            .await;
        let failure = match reloaded {
            Err(e @ FaucetError::Cancelled { .. }) => return Err(e),
            Err(e) => e.to_string(),
            Ok(loaded) => match storage_reload(&table, loaded) {
                StorageReload::Fresh(refreshed) => {
                    state.storage_stale = false;
                    state.table = Some(refreshed.clone());
                    return Ok(refreshed);
                }
                StorageReload::Replaced => {
                    return Err(FaucetError::Sink(format!(
                        "iceberg: table '{name}' was replaced by another table (uuid changed) \
                         during the run; nothing of this page was written"
                    )));
                }
                StorageReload::Gone => {
                    return Err(FaucetError::Sink(format!(
                        "iceberg: table '{name}' no longer exists in the catalog; nothing of this \
                         page was written"
                    )));
                }
                StorageReload::Failed(why) => why,
            },
        };
        if state.storage_stale {
            return Err(FaucetError::Sink(format!(
                "iceberg: could not reload table '{name}' to restore its storage settings: \
                 {failure}"
            )));
        }
        tracing::warn!(
            table = %name,
            "iceberg: could not refresh the storage credentials of table '{name}' before \
             writing ({failure}); continuing with the previous ones"
        );
        Ok(table)
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /// Build an `UnboundPartitionSpec` from the config's `partition_spec` list
    /// by looking up field IDs in `iceberg_schema`. Returns `None` when the
    /// partition spec is empty (unpartitioned table).
    fn build_partition_spec(
        pfs: &[PartitionField],
        iceberg_schema: &iceberg::spec::Schema,
    ) -> Result<Option<UnboundPartitionSpec>, FaucetError> {
        if pfs.is_empty() {
            return Ok(None);
        }

        let struct_type = iceberg_schema.as_struct();
        let mut builder = UnboundPartitionSpec::builder();

        for pf in pfs {
            // Look up the source field ID from the iceberg schema by name.
            let field_ref = struct_type.field_by_name(&pf.source).ok_or_else(|| {
                FaucetError::Config(format!(
                    "iceberg: partition source column {:?} not found in schema",
                    pf.source
                ))
            })?;

            let transform = Transform::from_str(&pf.transform).map_err(|e| {
                FaucetError::Config(format!(
                    "iceberg: invalid transform {:?}: {e}",
                    pf.transform
                ))
            })?;

            builder = builder
                .add_partition_field(field_ref.id, pf.source.clone(), transform)
                .map_err(|e| {
                    FaucetError::Config(format!(
                        "iceberg: could not add partition field {:?}: {e}",
                        pf.source
                    ))
                })?;
        }

        Ok(Some(builder.build()))
    }

    /// The table to write `records` to: loaded or created on the first write;
    /// before a new writer opens, its storage credentials are refreshed when
    /// the catalog vended them (they expire) or the handle lost them, and the
    /// storage is checked once per instance.
    async fn table_for_write(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
        records: &[Value],
    ) -> Result<Table, FaucetError> {
        let table = match state.table.clone() {
            None => {
                let table = calls
                    .call_once("catalog", self.load_or_create_table(records))
                    .await?;
                state.table = Some(table.clone());
                table
            }
            Some(table)
                if state.writer.is_none()
                    && (state.storage_stale
                        || faucet_common_iceberg::holds_vended_credentials(
                            table.file_io().config().props(),
                            &self.config.catalog.inner().properties,
                        )) =>
            {
                self.refresh_storage(calls, state, table).await?
            }
            Some(table) => table,
        };
        if state.writer.is_none() {
            self.preflight(calls, state, &table).await?;
        }
        Ok(table)
    }

    /// Load the target table, creating it (and its namespace) from `records`
    /// when it does not exist.
    async fn load_or_create_table(&self, records: &[Value]) -> Result<Table, FaucetError> {
        // Table not yet resolved — infer + create.
        let arrow_schema = infer_arrow_schema(records, records.len().min(100))?;
        let iceberg_schema = arrow_to_iceberg_schema(&arrow_schema)?;

        let ns = NamespaceIdent::from_strs(self.config.namespace.iter().map(String::as_str))
            .map_err(|e| FaucetError::Sink(format!("iceberg: invalid namespace: {e}")))?;
        let table_name = self.config.table.clone();

        let table_ident = TableIdent::new(ns.clone(), table_name.clone());

        let table = if self
            .catalog
            .table_exists(&table_ident)
            .await
            .map_err(|e| FaucetError::Sink(format!("iceberg: table_exists check failed: {e}")))?
        {
            // Table was created between `new()` and first write — just load it.
            self.catalog
                .load_table(&table_ident)
                .await
                .map_err(|e| FaucetError::Sink(format!("iceberg: load_table failed: {e}")))?
        } else {
            // Ensure the namespace exists before creating the table.
            // Some catalogs (e.g. REST when pre-configured, Glue) auto-create
            // namespaces; others (SQL, HMS) require an explicit
            // `create_namespace` call.  We call it unconditionally when
            // `create_if_missing: true` and swallow `AlreadyExists` errors so
            // the sink is idempotent whether or not the namespace pre-exists.
            let ns_exists = self.catalog.namespace_exists(&ns).await.map_err(|e| {
                FaucetError::Sink(format!("iceberg: namespace_exists check failed: {e}"))
            })?;
            if !ns_exists {
                match self
                    .catalog
                    .create_namespace(&ns, std::collections::HashMap::new())
                    .await
                {
                    Ok(_) => {}
                    // Another writer created it between the check and the
                    // create: that is the outcome we wanted.
                    Err(e) if is_already_exists(&e, iceberg::ErrorKind::NamespaceAlreadyExists) => {
                    }
                    Err(e) => {
                        // A catalog that does not map a unique-key violation
                        // to `NamespaceAlreadyExists` (the SQL catalog reports
                        // `Unexpected`) still lost the race to a writer that
                        // created it: look again before failing.
                        if !self.catalog.namespace_exists(&ns).await.unwrap_or(false) {
                            return Err(FaucetError::Sink(format!(
                                "iceberg: create_namespace {:?} failed: {e}",
                                self.config.namespace
                            )));
                        }
                    }
                }
            }

            // Build partition spec from config, resolving source column IDs.
            let partition_spec =
                Self::build_partition_spec(&self.config.partition_spec, &iceberg_schema)?;

            // The `TableCreation` TypedBuilder uses type-state, so the two
            // branches (with/without partition_spec) produce different builder
            // types. We fully build in each arm rather than trying to hold a
            // partially-built builder in a variable.
            let creation = if let Some(ps) = partition_spec {
                TableCreation::builder()
                    .name(table_name)
                    .schema(iceberg_schema)
                    .partition_spec(ps)
                    .properties(self.config.snapshot_properties.clone())
                    .build()
            } else {
                TableCreation::builder()
                    .name(table_name)
                    .schema(iceberg_schema)
                    .properties(self.config.snapshot_properties.clone())
                    .build()
            };

            match self.catalog.create_table(&ns, creation).await {
                Ok(table) => table,
                // A concurrent first writer created it: load theirs (this
                // is a create, so it is never retried, only reconciled).
                Err(e) if is_already_exists(&e, iceberg::ErrorKind::TableAlreadyExists) => {
                    self.catalog.load_table(&table_ident).await.map_err(|e| {
                        FaucetError::Sink(format!(
                            "iceberg: load_table after a concurrent create failed: {e}"
                        ))
                    })?
                }
                Err(e) => {
                    // As for the namespace: a create that failed because
                    // another writer's create won is not a failure.
                    if self
                        .catalog
                        .table_exists(&table_ident)
                        .await
                        .unwrap_or(false)
                    {
                        self.catalog.load_table(&table_ident).await.map_err(|e| {
                            FaucetError::Sink(format!(
                                "iceberg: load_table after a concurrent create failed: {e}"
                            ))
                        })?
                    } else {
                        return Err(FaucetError::Sink(format!(
                            "iceberg: create_table failed: {e}"
                        )));
                    }
                }
            }
        };
        Ok(table)
    }

    /// Ensure the writer in `state` is open for `table`. Opens a new
    /// `TableWriter` if none is currently open.
    async fn ensure_writer(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
        table: &Table,
    ) -> Result<(), FaucetError> {
        if state.writer.is_none() {
            let compression = compression_from_str(&self.config.parquet.compression)?;
            let writer = calls
                .call_once(
                    "write",
                    TableWriter::new(
                        table,
                        compression,
                        self.config.target_file_size_mb,
                        self.config
                            .max_buffered_write_mb
                            .saturating_mul(1024 * 1024),
                    ),
                )
                .await?;
            state.writer = Some(writer);
        }
        Ok(())
    }

    /// Write a page to the open writer, `chunk` records per Arrow batch (`0` =
    /// one batch). Every chunk is decoded before any is written, so a record
    /// that does not fit the table leaves nothing of the page behind; a writer
    /// failure part-way poisons the sink.
    async fn write_page(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
        records: &[Value],
        chunk: usize,
    ) -> Result<usize, FaucetError> {
        state.check_poisoned()?;
        if records.is_empty() {
            return Ok(0);
        }

        let table = self.table_for_write(calls, state, records).await?;
        self.ensure_writer(calls, state, &table).await?;

        // Convert to Arrow using the table's current schema.
        let arrow_schema = iceberg_to_arrow_schema(table.metadata().current_schema())?;
        state.warn_dropped_fields(&arrow_schema, records);
        let chunk = if chunk == 0 { records.len() } else { chunk };
        let batches = records
            .chunks(chunk)
            .map(|c| json_to_record_batch(c, &arrow_schema))
            .collect::<Result<Vec<_>, _>>()?;

        let mut row_count = 0;
        for batch in batches {
            row_count += batch.num_rows();
            let writer = state.writer.as_mut().expect("writer is set above");
            if let Err(e) = calls.call_once("write", writer.write(batch)).await {
                state.poison(&e);
                return Err(e);
            }
        }
        Ok(row_count)
    }

    async fn close_writer(calls: &CallSlot, state: &mut SinkState) -> Result<(), FaucetError> {
        let Some(writer) = state.writer.take() else {
            return Ok(());
        };
        state.poisoned = Some("closing the data writer did not complete".into());
        match calls.call_once("write", writer.close()).await {
            Ok(files) => {
                state.pending_files.extend(files);
                state.poisoned = None;
                Ok(())
            }
            Err(err) => {
                state.poison(&err);
                Err(err)
            }
        }
    }

    /// Load the table read-only from the catalog, without creating it.
    ///
    /// Returns `Ok(None)` if the table does not exist yet (first run before any
    /// data has been written), `Ok(Some(table))` if it exists, or `Err` on a
    /// catalog communication failure.
    async fn load_table_readonly(&self, calls: &CallSlot) -> Result<Option<Table>, FaucetError> {
        calls.call_once("catalog", self.read_table_readonly()).await
    }

    async fn read_table_readonly(&self) -> Result<Option<Table>, FaucetError> {
        let ns = NamespaceIdent::from_strs(self.config.namespace.iter().map(String::as_str))
            .map_err(|e| FaucetError::Sink(format!("iceberg: invalid namespace: {e}")))?;
        let tid = TableIdent::new(ns, self.config.table.clone());

        let exists =
            self.catalog.table_exists(&tid).await.map_err(|e| {
                FaucetError::Sink(format!("iceberg: table_exists check failed: {e}"))
            })?;

        if !exists {
            return Ok(None);
        }

        let table = self
            .catalog
            .load_table(&tid)
            .await
            .map_err(|e| FaucetError::Sink(format!("iceberg: load_table failed: {e}")))?;

        Ok(Some(table))
    }

    /// Commit all pending data files as a single `fast_append` snapshot.
    ///
    /// `Transaction::commit` in iceberg-rust 0.11.0 already includes an internal
    /// retry loop (reload metadata + re-apply the append against the latest
    /// snapshot, exponential back-off on retryable commit conflicts), so we do
    /// not add an outer retry. Returns `Ok(())` when the commit succeeds.
    ///
    /// On a commit failure the data files this flush uploaded are orphaned. When
    /// [`IcebergSinkConfig::cleanup_orphans_on_failure`] is set and the failure
    /// is known to precede submission those
    /// files are deleted before the error propagates; an ambiguous failure is
    /// never cleaned up. Either way the original error is returned so the run
    /// aborts without advancing the bookmark.
    async fn commit_pending(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
    ) -> Result<(), FaucetError> {
        let files = std::mem::take(&mut state.pending_files);

        let table = state
            .table
            .as_ref()
            .ok_or_else(|| {
                FaucetError::Sink(
                    "iceberg: flush called with pending files but no table loaded".to_string(),
                )
            })?
            .clone();

        // Capture the paths of the data files we are about to commit, before
        // they are moved into the transaction action, so we can clean them up
        // if the commit fails.
        let file_paths: Vec<String> = files.iter().map(|f| f.file_path().to_string()).collect();

        let tx = Transaction::new(&table);

        // Merge config snapshot properties with the exactly-once commit token (if any).
        // The token is taken out of state so it is stamped exactly once, atomically
        // with the data files in this fast_append commit.
        let mut props = self.config.snapshot_properties.clone();
        let carried = state.pending_commit.clone();
        if let Some((scope, token)) = state.pending_commit.take() {
            props.insert(
                faucet_core::idempotency::ICEBERG_SCOPE_PROP.to_string(),
                scope,
            );
            props.insert(
                faucet_core::idempotency::ICEBERG_TOKEN_PROP.to_string(),
                token,
            );
        }

        let mut action = tx.fast_append().add_data_files(files);
        if !props.is_empty() {
            action = action.set_snapshot_properties(props);
        }

        // Building the transaction fails locally, so its data files were
        // uploaded but definitively never committed.
        let prepared = match carried.as_ref() {
            Some((scope, token)) => tx
                .update_table_properties()
                .set(token_property(scope), token.clone())
                .apply(tx)
                .map_err(|e| format!("recording the commit token as a table property failed: {e}")),
            None => Ok(tx),
        }
        .and_then(|tx| {
            action
                .apply(tx)
                .map_err(|e| format!("fast_append apply failed: {e}"))
        });
        let updated_table = match prepared {
            Err(error) => {
                maybe_cleanup_orphans(
                    calls,
                    table.file_io(),
                    &self.config.table,
                    self.config.cleanup_orphans_on_failure,
                    true,
                    &file_paths,
                )
                .await;
                return Err(FaucetError::Sink(format!("iceberg: {error}")));
            }
            Ok(tx) => {
                let watermark = carried.as_ref().map(|(scope, token)| Watermark {
                    scope,
                    token,
                    read: &table_watermark,
                });
                let guard = CommitGuard::new(
                    self.catalog.as_ref(),
                    &self.config.catalog,
                    &table,
                    watermark,
                )?;
                let result = tx.commit(&guard).within(calls, "commit").await;
                let resolution = guard.resolve(result);
                match resolution.outcome {
                    Ok(CommitOutcome::Published(updated)) => updated,
                    Ok(CommitOutcome::AlreadyCommitted(updated)) => {
                        if resolution.never_submitted && self.config.cleanup_orphans_on_failure {
                            delete_data_files(calls, table.file_io(), &file_paths).await;
                        }
                        updated
                    }
                    Err(failure) => {
                        let identity_lost =
                            matches!(failure, CommitFailure::Missing | CommitFailure::Replaced);
                        let may_delete = resolution.never_submitted && !identity_lost;
                        let error = match failure {
                            CommitFailure::Missing => FaucetError::Sink(
                                "iceberg: commit stopped because the table disappeared after buffering".into(),
                            ),
                            CommitFailure::Replaced => FaucetError::Sink(
                                "iceberg: commit stopped because the table was replaced after buffering".into(),
                            ),
                            CommitFailure::Ahead => {
                                let (scope, token) = carried.as_ref().expect("watermark guard set");
                                faucet_core::idempotency::watermark_ahead_error(scope, token)
                            }
                            CommitFailure::Watermark(error) | CommitFailure::Interrupted(error) => error,
                            CommitFailure::Catalog(error) => FaucetError::Sink(format!(
                                "iceberg: transaction commit failed ({}): {error}", error.kind(),
                            )),
                        };
                        maybe_cleanup_orphans(
                            calls,
                            table.file_io(),
                            &self.config.table,
                            self.config.cleanup_orphans_on_failure,
                            may_delete,
                            &file_paths,
                        )
                        .await;
                        return Err(error);
                    }
                }
            }
        };

        // The committed metadata, with the storage settings of the handle the
        // data files were written through.
        state.keep_committed(updated_table, &table);
        Ok(())
    }
}

/// Best-effort orphan cleanup after a failed snapshot commit.
///
/// No-op (with a one-line warning) when cleanup is disabled (`enabled == false`)
/// or the failure is ambiguous (`definite_loss == false`); otherwise deletes
/// `file_paths` via `file_io`, each delete under `calls`. Errors are logged,
/// never propagated — the caller still returns the original commit error.
pub(crate) async fn maybe_cleanup_orphans(
    calls: &faucet_core::CallSlot,
    file_io: &FileIO,
    table_name: &str,
    enabled: bool,
    definite_loss: bool,
    file_paths: &[String],
) {
    if !enabled {
        tracing::warn!(
            table = %table_name,
            orphans = file_paths.len(),
            "iceberg: commit failed; {} data file(s) orphaned. Set \
             cleanup_orphans_on_failure to delete them automatically, or run \
             Iceberg's remove_orphan_files maintenance.",
            file_paths.len()
        );
        return;
    }

    if !definite_loss {
        tracing::warn!(
            table = %table_name,
            orphans = file_paths.len(),
            "iceberg: commit outcome ambiguous; NOT deleting {} data file(s) \
             (a possibly-succeeded commit may reference them). Run \
             remove_orphan_files if the commit is confirmed failed.",
            file_paths.len()
        );
        return;
    }

    let (deleted, failed) = delete_data_files(calls, file_io, file_paths).await;
    tracing::info!(
        table = %table_name,
        deleted,
        failed,
        "iceberg: cleaned up orphaned data files after a definitive commit failure"
    );
}

/// Map an iceberg error from the schema-evolution transaction (`update_schema`
/// apply or commit) to a sink error. Shared by both fallible steps so the
/// error surface is a single covered path.
fn evolve_schema_err(e: iceberg::Error) -> FaucetError {
    FaucetError::Sink(format!(
        "iceberg: schema evolution failed ({}): {e}",
        e.kind()
    ))
}

fn watermark_recovery_error(scope: &str, reason: &str) -> FaucetError {
    FaucetError::Sink(format!(
        "iceberg: cannot verify the commit watermark for scope {scope:?} ({reason}); \
         reconcile the destination and the saved source position before resuming"
    ))
}

fn active_watermark<'a>(
    scope: &str,
    tokens: impl IntoIterator<Item = (bool, Option<&'a str>)>,
) -> Result<Option<String>, FaucetError> {
    let mut highest = None;
    let mut active = false;
    let mut conflicting = false;
    for (on_main, token) in tokens {
        let token = token.ok_or_else(|| watermark_recovery_error(scope, "missing token"))?;
        let seq = faucet_core::idempotency::parse_token(token)
            .ok_or_else(|| watermark_recovery_error(scope, "invalid token"))?;
        match highest {
            Some((previous, _)) if seq < previous => {}
            Some((previous, value)) if seq == previous => {
                active |= on_main;
                conflicting |= token != value;
            }
            _ => {
                highest = Some((seq, token));
                active = on_main;
                conflicting = false;
            }
        }
    }
    match highest {
        None => Ok(None),
        Some((_, value)) if active && !conflicting => Ok(Some(value.to_owned())),
        Some(_) if conflicting => Err(watermark_recovery_error(scope, "conflicting tokens")),
        // Not repaired automatically on purpose: a token carried as a table
        // property outlives `expire_snapshots`, but it also outlives a
        // rolled-back commit, and the two cannot be told apart once the
        // snapshot is gone. Trusting it would skip pages after a rollback.
        Some(_) => Err(watermark_recovery_error(
            scope,
            "token outside retained main ancestry (its snapshot was expired, or the commit was \
             rolled back); if it was only expired, set the table's commit-token property for \
             this scope to the last confirmed token",
        )),
    }
}

fn table_watermark(
    meta: &iceberg::spec::TableMetadata,
    scope: &str,
) -> Result<Option<String>, FaucetError> {
    let mut ancestry = std::collections::HashSet::new();
    let mut next = meta.current_snapshot_id();
    if next.is_some_and(|id| meta.snapshot_by_id(id).is_none()) {
        return Err(watermark_recovery_error(scope, "missing main snapshot"));
    }
    while let Some(snapshot) = next.and_then(|id| meta.snapshot_by_id(id)) {
        if !ancestry.insert(snapshot.snapshot_id()) {
            return Err(watermark_recovery_error(scope, "cyclic main ancestry"));
        }
        next = snapshot.parent_snapshot_id();
    }

    let snapshots = meta.snapshots().filter_map(|snapshot| {
        let props = &snapshot.summary().additional_properties;
        (props.get(faucet_core::idempotency::ICEBERG_SCOPE_PROP)? == scope).then(|| {
            (
                ancestry.contains(&snapshot.snapshot_id()),
                props
                    .get(faucet_core::idempotency::ICEBERG_TOKEN_PROP)
                    .map(String::as_str),
            )
        })
    });
    let carried = [token_property(scope), legacy_token_property(scope)]
        .into_iter()
        .filter_map(|key| meta.properties().get(&key))
        .map(|token| (false, Some(token.as_str())));
    active_watermark(scope, snapshots.chain(carried))
}

/// Delete each path in `paths` via `file_io`, returning `(deleted, failed)`.
///
/// Best-effort: a delete error — including one that hits the call deadline or
/// a cancel — is logged and counted as `failed` but does not stop the
/// remaining deletes. The data files written by this sink have unique
/// (UUID-based) names, so deleting them can never remove a file a concurrent
/// writer references.
pub(crate) async fn delete_data_files(
    calls: &faucet_core::CallSlot,
    file_io: &FileIO,
    paths: &[String],
) -> (usize, usize) {
    let mut deleted = 0usize;
    let mut failed = 0usize;
    for path in paths {
        let outcome = calls
            .call_once("delete", async {
                file_io
                    .delete(path)
                    .await
                    .map_err(|e| FaucetError::Sink(e.to_string()))
            })
            .await;
        match outcome {
            Ok(()) => deleted += 1,
            Err(e) => {
                failed += 1;
                tracing::warn!(path = %path, error = %e, "iceberg: failed to delete orphaned data file");
            }
        }
    }
    (deleted, failed)
}

// ── Sink trait ────────────────────────────────────────────────────────────────

#[async_trait]
impl SinkDriver for IcebergDriver {
    /// Catalog calls, data-file writes and the snapshot commit run through
    /// the call context, once (#880).
    fn call_context(&self) -> faucet_core::CallContext {
        faucet_core::CallContext::new()
            .without_timeout()
            .without_retry()
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    fn connector_name(&self) -> &'static str {
        "iceberg"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(IcebergSinkConfig))
            .expect("schema serialization infallible")
    }

    fn dataset_uri(&self) -> String {
        use crate::config::CatalogConfig;
        let kind = match &self.config.catalog {
            CatalogConfig::Rest(_) => "rest",
            CatalogConfig::Glue(_) => "glue",
            CatalogConfig::Sql(_) => "sql",
            CatalogConfig::Hms(_) => "hms",
        };
        format!(
            "iceberg://{}/{}.{}",
            kind,
            self.config.namespace.join("."),
            self.config.table
        )
    }

    /// Preflight check (`faucet doctor`).
    ///
    /// Probes catalog connectivity and table existence without writing any data.
    /// Builds the namespace + table ident from config and calls `table_exists`,
    /// bounded by `ctx.timeout`. A catalog connection failure surfaces as `Fail`.
    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};

        let started = std::time::Instant::now();

        let ns_result = NamespaceIdent::from_strs(self.config.namespace.iter().map(String::as_str));
        let tid_result = ns_result.map(|ns| TableIdent::new(ns, self.config.table.clone()));

        let tid = match tid_result {
            Err(e) => {
                return Ok(CheckReport::single(Probe::fail(
                    "catalog",
                    started.elapsed(),
                    format!("iceberg: invalid namespace config: {e}"),
                )));
            }
            Ok(t) => t,
        };

        let probe_result = tokio::time::timeout(
            ctx.timeout,
            self.catalog.table_exists(&tid).within(calls, "catalog"),
        )
        .await
        .map(|r| match r {
            Ok(Ok(exists)) => Ok(exists),
            Ok(Err(e)) => Err(e.to_string()),
            Err(spent) => Err(spent.to_string()),
        });

        let exists = matches!(probe_result, Ok(Ok(true)));
        let probe = match probe_result {
            // The catalog responded — it's reachable, so the probe passes
            // whether or not the target table exists yet (create_if_missing
            // handles a missing table at run time).
            Ok(Ok(_exists)) => Probe::pass("catalog", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint(
                "catalog",
                started.elapsed(),
                format!("iceberg catalog probe failed: {e}"),
                "Verify the catalog URI, credentials, and network reachability.",
            ),
            Err(_elapsed) => Probe::fail_hint(
                "catalog",
                started.elapsed(),
                format!("iceberg catalog probe timed out after {:?}", ctx.timeout),
                "Check network reachability to the catalog endpoint.",
            ),
        };
        let catalog_passed = matches!(probe.status, faucet_core::check::ProbeStatus::Pass);
        let mut report = CheckReport::single(probe);
        if catalog_passed {
            report.probes.push(match exists {
                true => self.storage_probe(calls, ctx, &tid).await,
                false => Probe::skip(
                    "storage",
                    "the table does not exist yet; its storage is checked when the run creates it",
                ),
            });
        }
        Ok(report)
    }

    fn write_modes(&self) -> &'static [faucet_core::WriteMode] {
        // Append only — equality-delete upsert is version-gated on iceberg-rust
        // (tracked as a follow-up to #190 / #179).
        &[faucet_core::WriteMode::Append]
    }

    async fn write(
        &self,
        calls: &CallSlot,
        records: &[Value],
        policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        match policy {
            RowPolicy::PerRow => Ok(PageWrite::from_outcomes(
                self.write_rows(calls, records).await?,
            )),
            _ => Ok(PageWrite::accepted(
                self.write_records(calls, records).await?,
            )),
        }
    }

    /// Flush buffered data files to a committed Iceberg snapshot.
    ///
    /// 1. Close the open writer (if any) → collect `DataFile`s.
    /// 2. If no `DataFile`s accumulated → **no-op** (empty snapshot not committed).
    /// 3. Commit via `Transaction::fast_append`.
    async fn flush(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        let mut state = self.state.lock().await;
        state.check_poisoned()?;

        Self::close_writer(calls, &mut state).await?;
        if !state.pending_files.is_empty() {
            state.poisoned = Some("committing the buffered files did not complete".into());
            if let Err(err) = self.commit_pending(calls, &mut state).await {
                state.poison(&err);
                return Err(err);
            }
            state.poisoned = None;
        }

        tracing::debug!(table = %self.config.table, "iceberg: flush complete");
        Ok(())
    }

    fn commit_tokens(&self) -> Option<&dyn CommitTokenDriver> {
        self.config
            .catalog
            .supports_guarded_tokens()
            .then_some(self)
    }

    fn schema(&self) -> Option<&dyn SchemaDriver> {
        Some(self)
    }
}

#[async_trait]
impl CommitTokenDriver for IcebergDriver {
    async fn last_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        let table = match self.load_table_readonly(calls).await? {
            Some(t) => t,
            None => return Ok(None),
        };

        table_watermark(table.metadata(), scope)
    }

    async fn write_with_token(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        Ok(faucet_core::WriteReport::accepted(
            self.write_idempotent(calls, records, scope, token).await?,
        ))
    }
}

#[async_trait]
impl SchemaDriver for IcebergDriver {
    /// Report the live table schema as an `infer_schema`-shaped JSON object so
    /// the schema-drift policy (issue #194) can diff each page against the real
    /// destination.
    ///
    /// Loads the table read-only via the catalog; a not-yet-created table (or
    /// any "table absent" case) returns `Ok(None)` so drift handling stays inert
    /// until the table exists — only a genuine catalog communication failure
    /// surfaces as `Err`. On success the table's `current_schema()` is converted
    /// to Arrow (via `iceberg_to_arrow_schema`) and then to the JSON shape.
    ///
    async fn current_schema(&self, calls: &CallSlot) -> Result<Option<Value>, FaucetError> {
        let table = match self.load_table_readonly(calls).await? {
            Some(t) => t,
            None => return Ok(None),
        };
        let arrow_schema = iceberg_to_arrow_schema(table.metadata().current_schema())?;
        Ok(Some(arrow_to_json_schema(&arrow_schema)))
    }

    /// Additive schema evolution (#255). iceberg-rust 0.11.0 exposes a
    /// `Transaction::update_schema` action with `add_column`, so `on_drift:
    /// evolve` can add new (optional) columns to the destination table.
    fn evolvable(&self) -> bool {
        true
    }

    /// Apply an additive schema evolution by adding each new column as an
    /// **optional** field in a single `update_schema` transaction commit.
    /// The open writer is closed (its files stay pending for the next commit)
    /// and later writes decode against the evolved schema.
    ///
    /// iceberg-rust 0.11.0's `UpdateSchemaAction` exposes `add_column` /
    /// `delete_column` but **no** in-place type-promotion or nullability
    /// relaxation, so `widenings` / `relax_nullability` are not applicable yet
    /// and are rejected with a typed error rather than silently ignored (which
    /// would leave the table unable to accept the widened data). Row-level
    /// overwrite/upsert remain separately blocked upstream (#179 / #225).
    async fn evolve(
        &self,
        calls: &CallSlot,
        evolution: &faucet_core::SchemaEvolution,
    ) -> Result<(), FaucetError> {
        if !evolution.widenings.is_empty() || !evolution.relax_nullability.is_empty() {
            return Err(FaucetError::Sink(format!(
                "iceberg: additive schema evolution supports new columns only in iceberg-rust \
                 0.11.0 (no in-place type promotion or nullability relaxation); requested \
                 {} widening(s) + {} nullability relaxation(s)",
                evolution.widenings.len(),
                evolution.relax_nullability.len()
            )));
        }
        if evolution.additions.is_empty() {
            return Ok(());
        }
        // The table must exist to evolve it; if absent (e.g. a race with table
        // creation), stay inert — the create path lays down the full schema.
        let mut state = self.state.lock().await;
        state.check_poisoned()?;
        let table = match self.load_table_readonly(calls).await? {
            Some(t) => t,
            None => return Ok(()),
        };

        if let Some(buffered) = &state.table
            && (state.writer.is_some() || !state.pending_files.is_empty())
            && buffered.metadata().uuid() != table.metadata().uuid()
        {
            return Err(FaucetError::Sink(
                "iceberg: the table was replaced while buffered data awaited schema evolution"
                    .into(),
            ));
        }

        let tx = Transaction::new(&table);
        let mut action = tx.update_schema();
        for add in &evolution.additions {
            let field_type = crate::schema::json_fragment_to_iceberg_type(&add.to)?;
            action = action.add_column(AddColumn::optional(&add.name, field_type));
        }
        let tx = action.apply(tx).map_err(evolve_schema_err)?;
        let evolved = tx
            .commit(self.catalog.as_ref())
            .within(calls, "commit")
            .await?
            .map_err(evolve_schema_err)?;
        if evolved.metadata().uuid() != table.metadata().uuid() {
            let error =
                FaucetError::Sink("iceberg: the table was replaced during schema evolution".into());
            state.poison(&error);
            return Err(error);
        }
        Self::close_writer(calls, &mut state).await?;
        state.keep_committed(evolved, &table);
        Ok(())
    }
}

impl IcebergDriver {
    /// Write a batch of records to the Iceberg table.
    ///
    /// When `config.batch_size > 0` the records are re-chunked before writing.
    /// `batch_size = 0` passes the entire page through as a single chunk.
    async fn write_records(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<usize, FaucetError> {
        if records.is_empty() {
            return Ok(0);
        }

        let mut state = self.state.lock().await;
        state.check_untracked_write()?;
        let total = self
            .write_page(calls, &mut state, records, self.config.batch_size)
            .await?;

        tracing::debug!(
            table = %self.config.table,
            rows = total,
            "iceberg: write_batch complete"
        );

        Ok(total)
    }

    /// Write records, returning a per-row outcome for DLQ routing.
    ///
    /// Individual rows that fail Arrow conversion (type mismatch against the
    /// table schema) become `Err(FaucetError::Sink(...))` outcomes so the DLQ
    /// router can quarantine them without aborting the batch.
    ///
    /// A writer or commit failure (transport-level) fails the whole call as an
    /// outer `Err` because no rows are committed in that case.
    ///
    /// Note: unlike BigQuery's `skipInvalidRows` API, the iceberg writer
    /// processes a whole `RecordBatch` atomically — the only granularity at
    /// which we can surface per-row errors is the JSON→Arrow conversion step.
    /// Rows that fail that step are routed to DLQ; the remainder are written
    /// as a batch.
    async fn write_rows(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }

        let mut state = self.state.lock().await;
        state.check_untracked_write()?;
        state.check_poisoned()?;

        // Resolve table (and potentially create it) from the full record set so
        // schema inference uses all records.
        let table = self.table_for_write(calls, &mut state, records).await?;
        let arrow_schema = iceberg_to_arrow_schema(table.metadata().current_schema())?;
        state.warn_dropped_fields(&arrow_schema, records);

        let converted = faucet_core::columnar::convert_page_or_rows(records, |rows| {
            json_to_record_batch(rows, &arrow_schema)
        })?;
        let mut outcomes: Vec<faucet_core::RowOutcome> = records.iter().map(|_| Ok(())).collect();
        for (i, e) in converted.failed {
            outcomes[i] = Err(FaucetError::Sink(format!(
                "iceberg: row {i} failed Arrow conversion: {e}"
            )));
        }

        // Write the good records as a batch (outer-Err on transport failure).
        if let Some(batch) = converted.batch {
            self.ensure_writer(calls, &mut state, &table).await?;
            let writer = state.writer.as_mut().expect("writer set above");
            if let Err(e) = calls.call_once("write", writer.write(batch)).await {
                state.poison(&e);
                return Err(e);
            }
        }

        Ok(outcomes)
    }

    /// Write `records` and durably record the exactly-once `(scope, token)` in
    /// the same atomic `fast_append` snapshot commit.
    ///
    /// The token is stashed on `SinkState::pending_commit` here and merged into
    /// the snapshot's summary properties inside `commit_pending` (called from
    /// `flush`). Both the data files and the token properties land in the same
    /// `Transaction::fast_append` commit, so they are atomic by Iceberg's
    /// optimistic-concurrency guarantee.
    async fn write_idempotent(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<usize, FaucetError> {
        let mut state = self.state.lock().await;
        state.check_poisoned()?;
        if records.is_empty() {
            return Ok(0);
        }
        if state.pending_commit.is_some()
            || state.writer.is_some()
            || !state.pending_files.is_empty()
        {
            return Err(FaucetError::Sink(
                "iceberg: flush the pending rows before writing a tokened page".into(),
            ));
        }
        if faucet_core::idempotency::parse_token(token).is_none() {
            return Err(FaucetError::Sink(
                "iceberg: invalid page commit token".into(),
            ));
        }
        let written = self
            .write_page(calls, &mut state, records, self.config.batch_size)
            .await?;
        if written != 0 {
            state.pending_commit = Some((scope.to_string(), token.to_string()));
        }
        Ok(written)
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::FaucetError;

    // dataset_uri test is skipped: IcebergSink::new() requires a live catalog
    // connection (build_catalog in new()), and no offline constructor exists.

    fn minimal_config() -> IcebergSinkConfig {
        serde_json::from_value(serde_json::json!({
            "catalog": { "type": "rest", "uri": "http://localhost:8181" },
            "namespace": ["analytics"],
            "table": "events",
            "create_if_missing": true
        }))
        .unwrap()
    }

    // Verify that attempting to build a sink with a disabled catalog type
    // (Glue, SQL, HMS in default feature set) returns a Config error, not a
    // panic. This tests the `new()` code path without network.
    #[cfg(not(feature = "catalog-glue"))]
    #[tokio::test]
    async fn new_with_disabled_catalog_returns_config_error() {
        let config: IcebergSinkConfig = serde_json::from_value(serde_json::json!({
            "catalog": { "type": "glue", "warehouse": "s3://lake/wh" },
            "namespace": ["analytics"],
            "table": "events"
        }))
        .unwrap();

        let err = IcebergSink::new(config).await.unwrap_err();
        assert!(
            matches!(err, FaucetError::Config(_)),
            "expected Config error, got {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("catalog-glue"),
            "should mention the missing feature: {msg}"
        );
    }

    // Verify validate() catches an empty namespace before catalog init.
    #[tokio::test]
    async fn new_rejects_empty_namespace() {
        let config: IcebergSinkConfig = serde_json::from_value(serde_json::json!({
            "catalog": { "type": "rest", "uri": "http://localhost:8181" },
            "namespace": [],
            "table": "events"
        }))
        .unwrap();

        let err = IcebergSink::new(config).await.unwrap_err();
        assert!(
            matches!(err, FaucetError::Config(_)),
            "expected Config error, got {err:?}"
        );
    }

    // Verify validate() catches an empty table name.
    #[tokio::test]
    async fn new_rejects_empty_table_name() {
        let config: IcebergSinkConfig = serde_json::from_value(serde_json::json!({
            "catalog": { "type": "rest", "uri": "http://localhost:8181" },
            "namespace": ["ns"],
            "table": ""
        }))
        .unwrap();

        let err = IcebergSink::new(config).await.unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }

    // The compression helper is already tested in writer.rs; this test
    // ensures config→sink uses the right codec label.
    #[test]
    fn a_poisoned_state_drops_uncommitted_work_and_refuses_more() {
        let mut state = SinkState::new(None);
        state.pending_commit = Some(("s".into(), "t".into()));
        assert!(state.check_poisoned().is_ok());
        state.poison(&FaucetError::Sink("upload failed".into()));
        assert!(state.pending_commit.is_none() && state.pending_files.is_empty());
        let err = state.check_poisoned().unwrap_err();
        assert!(err.to_string().contains("upload failed"), "{err}");
        assert_eq!(token_property("p::r"), "faucet.commit-token.p::r");
        let long = "x".repeat(300);
        let key = token_property(&long);
        assert!(key.len() <= 255, "{}", key.len());
        assert_ne!(key, legacy_token_property(&long));
        assert_eq!(legacy_token_property("p::r"), token_property("p::r"));
    }

    #[test]
    fn default_compression_parses_ok() {
        let cfg = minimal_config();
        assert_eq!(cfg.parquet.compression, "snappy");
        assert!(crate::writer::compression_from_str("snappy").is_ok());
    }

    // Verify the partition spec builder returns None on an empty spec.
    #[test]
    fn build_partition_spec_empty_returns_none() {
        use crate::schema::{arrow_to_iceberg_schema, infer_arrow_schema};
        use serde_json::json;

        let records = vec![json!({"id": 1, "name": "alice"})];
        let arrow_schema = infer_arrow_schema(&records, 10).unwrap();
        let iceberg_schema = arrow_to_iceberg_schema(&arrow_schema).unwrap();

        let result = IcebergSink::build_partition_spec(&[], &iceberg_schema).unwrap();
        assert!(result.is_none(), "empty partition_spec should yield None");
    }

    // Verify the partition spec builder catches an unknown source column.
    #[test]
    fn build_partition_spec_unknown_column_errors() {
        use crate::schema::{arrow_to_iceberg_schema, infer_arrow_schema};
        use serde_json::json;

        let records = vec![json!({"id": 1})];
        let arrow_schema = infer_arrow_schema(&records, 10).unwrap();
        let iceberg_schema = arrow_to_iceberg_schema(&arrow_schema).unwrap();

        let pfs = vec![PartitionField {
            source: "nonexistent_col".to_string(),
            transform: "identity".to_string(),
        }];

        let err = IcebergSink::build_partition_spec(&pfs, &iceberg_schema).unwrap_err();
        assert!(
            matches!(err, FaucetError::Config(_)),
            "unknown column should give Config error: {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("nonexistent_col"),
            "error should name the bad column: {msg}"
        );
    }

    // ── Orphan cleanup (#193) ───────────────────────────────────────────────

    use iceberg::io::FileIO;

    /// Write `n` files via `io` under `dir`, returning their `file://` paths.
    async fn seed_files(io: &FileIO, dir: &std::path::Path, n: usize) -> Vec<String> {
        let mut paths = Vec::new();
        for i in 0..n {
            let p = format!("file://{}/orphan-{i}.parquet", dir.display());
            io.new_output(&p)
                .expect("new_output")
                .write(bytes::Bytes::from_static(b"parquet"))
                .await
                .expect("write orphan file");
            assert!(
                io.exists(&p).await.expect("exists check"),
                "seed file present"
            );
            paths.push(p);
        }
        paths
    }

    // delete_data_files removes every path and reports an accurate count.
    #[tokio::test]
    async fn delete_data_files_removes_all() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let io = FileIO::new_with_fs();
        let paths = seed_files(&io, dir.path(), 3).await;

        let (deleted, failed) =
            delete_data_files(&faucet_core::CallSlot::default(), &io, &paths).await;
        assert_eq!(deleted, 3);
        assert_eq!(failed, 0);
        for p in &paths {
            assert!(!io.exists(p).await.expect("exists check"), "file deleted");
        }
    }

    // Deleting a path that is already gone is idempotent on the local-FS
    // backend (`Ok`), so the whole batch is reported as deleted and the present
    // file is removed regardless of ordering. (A genuine delete error — e.g. an
    // object-store permission failure — is counted toward `failed`; that path
    // is exercised against real cloud backends in the S3 integration tests.)
    #[tokio::test]
    async fn delete_data_files_idempotent_on_missing() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let io = FileIO::new_with_fs();
        let mut paths = seed_files(&io, dir.path(), 1).await;
        let present = paths[0].clone();
        paths.push(format!(
            "file://{}/never-written.parquet",
            dir.path().display()
        ));

        let (deleted, failed) =
            delete_data_files(&faucet_core::CallSlot::default(), &io, &paths).await;
        assert_eq!(
            failed, 0,
            "idempotent delete of a missing file is not a failure"
        );
        assert_eq!(deleted, 2);
        assert!(
            !io.exists(&present).await.expect("exists check"),
            "the present file was deleted"
        );
    }

    // A delete runs under the call context: once it is cancelled the delete
    // ends as a counted failure and the file stays (#880).
    #[tokio::test]
    async fn delete_data_files_honours_the_call_context() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let io = FileIO::new_with_fs();
        let paths = seed_files(&io, dir.path(), 2).await;
        let token = faucet_core::CancellationToken::new();
        token.cancel();
        let calls = faucet_core::CallSlot::default();
        calls.install(faucet_core::CallContext::new().with_cancel(token));

        let (deleted, failed) = delete_data_files(&calls, &io, &paths).await;
        assert_eq!((deleted, failed), (0, 2));
        for p in &paths {
            assert!(
                io.exists(p).await.expect("exists check"),
                "cancelled → kept"
            );
        }
    }

    // Cleanup is a no-op when disabled: files survive.
    #[tokio::test]
    async fn maybe_cleanup_disabled_keeps_files() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let io = FileIO::new_with_fs();
        let paths = seed_files(&io, dir.path(), 2).await;

        maybe_cleanup_orphans(
            &faucet_core::CallSlot::default(),
            &io,
            "t",
            /*enabled=*/ false,
            /*definite=*/ true,
            &paths,
        )
        .await;

        for p in &paths {
            assert!(io.exists(p).await.expect("exists check"), "disabled → kept");
        }
    }

    // Cleanup is a no-op on an ambiguous failure even when enabled: deleting
    // could remove files a possibly-succeeded commit references.
    #[tokio::test]
    async fn maybe_cleanup_ambiguous_keeps_files() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let io = FileIO::new_with_fs();
        let paths = seed_files(&io, dir.path(), 2).await;

        maybe_cleanup_orphans(
            &faucet_core::CallSlot::default(),
            &io,
            "t",
            /*enabled=*/ true,
            /*definite=*/ false,
            &paths,
        )
        .await;

        for p in &paths {
            assert!(
                io.exists(p).await.expect("exists check"),
                "ambiguous → kept"
            );
        }
    }

    // Cleanup deletes files only when enabled AND the failure is definitive.
    #[tokio::test]
    async fn maybe_cleanup_enabled_definite_deletes_files() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let io = FileIO::new_with_fs();
        let paths = seed_files(&io, dir.path(), 2).await;

        maybe_cleanup_orphans(
            &faucet_core::CallSlot::default(),
            &io,
            "t",
            /*enabled=*/ true,
            /*definite=*/ true,
            &paths,
        )
        .await;

        for p in &paths {
            assert!(
                !io.exists(p).await.expect("exists check"),
                "enabled + definite → deleted"
            );
        }
    }

    // Verify the partition spec builder succeeds on a valid identity field.
    #[test]
    fn build_partition_spec_identity_succeeds() {
        use crate::schema::{arrow_to_iceberg_schema, infer_arrow_schema};
        use serde_json::json;

        let records = vec![json!({"id": 1, "ts": "2024-01-01"})];
        let arrow_schema = infer_arrow_schema(&records, 10).unwrap();
        let iceberg_schema = arrow_to_iceberg_schema(&arrow_schema).unwrap();

        let pfs = vec![PartitionField {
            source: "id".to_string(),
            transform: "identity".to_string(),
        }];

        let result = IcebergSink::build_partition_spec(&pfs, &iceberg_schema).unwrap();
        assert!(result.is_some(), "should produce a partition spec");
    }

    // ── Storage settings across commits (#1110) ─────────────────────────────

    fn local_table(location: &str, props: &[(&str, &str)]) -> Table {
        use iceberg::spec::{NestedField, PrimitiveType, Schema, TableMetadataBuilder, Type};
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::from_table_creation(
            TableCreation::builder()
                .name("t".to_string())
                .location(location.to_string())
                .schema(schema)
                .build(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let mut io = iceberg::io::FileIOBuilder::new(Arc::new(iceberg::io::LocalFsStorageFactory));
        for (k, v) in props {
            io = io.with_prop(*k, *v);
        }
        Table::builder()
            .identifier(TableIdent::from_strs(["ns", "t"]).unwrap())
            .metadata(metadata)
            .metadata_location(format!("{location}/metadata/v1.json"))
            .file_io(io.build())
            .runtime(iceberg::Runtime::try_current().unwrap())
            .build()
            .unwrap()
    }

    #[test]
    fn a_committed_handle_keeps_the_storage_or_marks_it_stale() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (committed, storage) = rt.block_on(async {
            (
                local_table("/tmp/wh/committed", &[]),
                local_table("/tmp/wh/storage", &[("s3.session-token", "vended")]),
            )
        });
        let token = |t: &Table| {
            t.file_io()
                .config()
                .props()
                .get("s3.session-token")
                .cloned()
        };

        let rebuilt = rt.block_on(async { with_storage_of(&committed, &storage).unwrap() });
        assert_eq!(rebuilt.metadata().uuid(), committed.metadata().uuid());
        assert_eq!(rebuilt.metadata_location(), committed.metadata_location());
        assert_eq!(token(&rebuilt).as_deref(), Some("vended"));

        let mut state = SinkState::new(None);
        rt.block_on(async { state.keep_committed(committed.clone(), &storage) });
        assert!(!state.storage_stale);
        assert_eq!(
            token(state.table.as_ref().unwrap()).as_deref(),
            Some("vended")
        );

        // Outside a runtime the handle cannot be rebuilt.
        let mut state = SinkState::new(None);
        state.keep_committed(committed.clone(), &storage);
        assert!(state.storage_stale, "the next writer must reload");
        let kept = state.table.as_ref().unwrap();
        assert_eq!(kept.metadata().uuid(), committed.metadata().uuid());
        assert_eq!(token(kept), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_reload_fails_the_write_only_when_the_handle_lost_its_storage() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"defaults": {}, "overrides": {}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        let config: IcebergSinkConfig = serde_json::from_value(serde_json::json!({
            "catalog": {"type": "rest", "uri": server.uri()},
            "namespace": ["ns"],
            "table": "t"
        }))
        .unwrap();
        let driver = IcebergDriver::new(config).await.unwrap();
        let calls = CallSlot::default();
        let table = local_table("/tmp/wh/t", &[]);

        let mut state = SinkState::new(None);
        let kept = driver
            .refresh_storage(&calls, &mut state, table.clone())
            .await
            .unwrap();
        assert_eq!(kept.metadata().uuid(), table.metadata().uuid());

        state.storage_stale = true;
        let err = driver
            .refresh_storage(&calls, &mut state, table)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("could not reload table 'ns.t'"), "{err}");
    }

    use faucet_core::idempotency::{format_token, format_token_with_bookmark};

    #[test]
    fn active_watermark_uses_largest_live_sequence_in_any_order() {
        let earlier = format_token(1);
        let current = format_token(10);
        let evidence = [
            (false, Some(current.as_str())),
            (true, Some(current.as_str())),
            (true, Some(earlier.as_str())),
        ];
        assert_eq!(active_watermark("a", evidence).unwrap(), Some(current));
        assert_eq!(active_watermark("b", []).unwrap(), None);
    }

    #[test]
    fn active_watermark_refuses_detached_or_expired_highest_token() {
        let earlier = format_token(1);
        let detached = format_token(10);
        for evidence in [
            vec![
                (true, Some(earlier.as_str())),
                (false, Some(detached.as_str())),
            ],
            vec![(false, Some(detached.as_str()))],
        ] {
            let err = active_watermark("orders", evidence)
                .unwrap_err()
                .to_string();
            assert!(err.contains("outside retained main ancestry"), "{err}");
            assert!(err.contains("orders"), "{err}");
            assert!(!err.contains(&detached), "{err}");
        }
    }

    #[test]
    fn active_watermark_refuses_conflicting_or_damaged_evidence() {
        let current = format_token_with_bookmark(8, Some(&serde_json::json!(42)));
        let conflict = format_token_with_bookmark(8, Some(&serde_json::json!(43)));
        let err = active_watermark(
            "a",
            [
                (true, Some(current.as_str())),
                (false, Some(conflict.as_str())),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("conflicting tokens"));
        for invalid in [None, Some("garbage")] {
            let err = active_watermark("a", [(true, Some(current.as_str())), (false, invalid)])
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("cannot verify the commit watermark")
            );
        }
    }

    #[test]
    fn already_exists_is_recognised_by_kind() {
        use iceberg::ErrorKind;
        let e = iceberg::Error::new(ErrorKind::TableAlreadyExists, "t");
        assert!(is_already_exists(&e, ErrorKind::TableAlreadyExists));
        assert!(!is_already_exists(&e, ErrorKind::NamespaceAlreadyExists));
        let other = iceberg::Error::new(ErrorKind::Unexpected, "x");
        assert!(!is_already_exists(&other, ErrorKind::TableAlreadyExists));
    }
}
