//! The Databricks SQL warehouse sink — the only module that performs I/O.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use faucet_common_databricks::{
    ErrorSide, StatementClient, StatementOptions, StatementParam, StatementRequest,
    StatementResponse, backoff_delay,
};
use faucet_core::drift::SchemaEvolution;
use faucet_core::driver::{
    CommitTokenDriver, DriverSink, PageWrite, RollbackDriver, RowPolicy, SchemaDriver, SinkDriver,
    StagingDriver,
};
use faucet_core::rollback::{RollbackOptions, RollbackOutcome};
use faucet_core::write_mode::{KeyTuple, WritePlan, plan_writes};
use faucet_core::{
    CallSlot, FaucetError, RowOutcome, SharedAuthProvider, Sink, WriteMode, WriteReport,
};
use serde_json::{Map, Value, json};

use crate::config::{DatabricksLoadMethod, DatabricksSinkConfig};
use crate::sql::{
    self, Matrix, OP_COL, Relation, TableColumn, TableRef, build_matrix_writable, chunk_ranges,
    generated_only_rows, missing_eo_columns,
};
use crate::stage::{self, FilesApiStager, StageLocation, StagedName, Stager};

/// Fixed statement text budgeted per chunk on top of the row literals.
const STATEMENT_OVERHEAD: usize = 4096;

/// Whether an already-accepted statement may be submitted again when its
/// submit failed ambiguously (transport error): only when re-running it
/// converges on the same result.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Replay {
    Safe,
    Unsafe,
}

/// Databricks SQL warehouse sink.
///
/// Built on the family-neutral sink driver (RFC 0014): `DatabricksDriver`
/// holds the statement paths and [`DriverSink`] drives the row writes, the
/// exactly-once commit, the overwrite lifecycle and schema evolution from
/// them.
pub struct DatabricksSink {
    inner: DriverSink<DatabricksDriver>,
}

/// The Databricks I/O primitives the sink runs on.
pub(crate) struct DatabricksDriver {
    config: DatabricksSinkConfig,
    http: reqwest::Client,
    endpoint_base: Option<String>,
    auth_provider: Option<SharedAuthProvider>,
    stage: Option<StageLocation>,
    stager_override: Option<Arc<dyn Stager>>,
    run_id: String,
    stage_seq: AtomicU64,
    columns: tokio::sync::Mutex<Option<Vec<TableColumn>>>,
    /// Generated columns already warned about (once each).
    generated_warned: std::sync::Mutex<std::collections::HashSet<String>>,
    token_table_ready: AtomicBool,
    /// The source's declared columns (#955).
    declared: faucet_core::DeclaredSlot,
    /// The overwrite run this instance belongs to: staging is then
    /// `<table>__faucet_ovw_<token>`, apart from any concurrent run's.
    overwrite_run: Option<String>,
}

impl DatabricksSink {
    /// Create the sink. Validates config; does no I/O.
    pub fn new(config: DatabricksSinkConfig) -> Result<Self, FaucetError> {
        Ok(Self {
            inner: DriverSink::new(DatabricksDriver::new(config)?),
        })
    }

    /// Attach a shared auth provider (takes precedence over inline auth).
    pub fn with_auth_provider(mut self, provider: SharedAuthProvider) -> Self {
        self.inner.driver_mut().auth_provider = Some(provider);
        self
    }

    /// Join the overwrite run `token`
    /// ([`faucet_core::idempotency::OVERWRITE_RUN_KEY`]): every instance of
    /// one run (begin, writers, commit) stages in `<table>__faucet_ovw_<token>`,
    /// so a concurrent overwrite run of the same table neither drops nor
    /// shares it.
    pub fn with_overwrite_run(mut self, token: &str) -> Result<Self, FaucetError> {
        faucet_core::idempotency::check_overwrite_run_token(token)?;
        self.inner.driver_mut().overwrite_run = Some(token.to_string());
        Ok(self)
    }

    /// Override the base URL (e.g. a mock server).
    pub fn with_endpoint_base(mut self, base: impl Into<String>) -> Self {
        self.inner.driver_mut().endpoint_base = Some(base.into());
        self
    }

    /// Upload cloud-location staged files through this store instead of one
    /// built from ambient credentials.
    #[cfg(feature = "staging")]
    pub fn with_object_store(mut self, store: Arc<dyn object_store::ObjectStore>) -> Self {
        self.inner.driver_mut().stager_override =
            Some(Arc::new(stage::ObjectStoreStager::new(store)));
        self
    }
}

#[cfg(test)]
impl DatabricksSink {
    fn target(&self) -> TableRef {
        self.inner.driver().target()
    }
    fn final_target(&self) -> TableRef {
        self.inner.driver().final_target()
    }
    fn use_staging(&self, bytes: usize) -> bool {
        self.inner.driver().use_staging(bytes)
    }
    fn first_failure(plan: &WritePlan) -> Option<FaucetError> {
        DatabricksDriver::first_failure(plan)
    }
    async fn write_keyed(
        &self,
        plan: &WritePlan,
        cols: &[TableColumn],
        eo: Option<(&str, u64)>,
    ) -> Result<(), FaucetError> {
        self.inner
            .driver()
            .write_keyed(self.inner.calls(), plan, cols, eo)
            .await
    }
}

#[async_trait]
impl Sink for DatabricksSink {
    faucet_core::forward_sink!(inner);
}

/// Rows in a VALUES relation (0 for any other).
fn rel_len(rel: &Relation<'_>) -> usize {
    match rel {
        Relation::Values(rows) => rows.len(),
        _ => 0,
    }
}

impl DatabricksDriver {
    fn new(config: DatabricksSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let stage = config
            .staging
            .as_ref()
            .map(|s| StageLocation::parse(&s.location))
            .transpose()?;
        if let Some(loc) = &stage
            && !loc.is_volume()
            && !cfg!(feature = "staging")
        {
            return Err(FaucetError::Config(
                "databricks sink: cloud staging locations need the `staging` feature; \
                 use a /Volumes/… location or rebuild with it"
                    .into(),
            ));
        }
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        Ok(Self {
            run_id: format!("{nanos:x}-{:x}", std::process::id()),
            config,
            http: faucet_common_databricks::http_client_for_writes()?,
            endpoint_base: None,
            auth_provider: None,
            stage,
            stager_override: None,
            stage_seq: AtomicU64::new(0),
            columns: tokio::sync::Mutex::new(None),
            generated_warned: std::sync::Mutex::new(std::collections::HashSet::new()),
            token_table_ready: AtomicBool::new(false),
            declared: faucet_core::DeclaredSlot::new(),
            overwrite_run: None,
        })
    }

    fn client(&self, calls: &CallSlot) -> StatementClient {
        let c = &self.config;
        StatementClient::new(
            self.http.clone(),
            self.endpoint_base
                .clone()
                .unwrap_or_else(|| c.workspace_url.clone()),
            c.warehouse_id.clone(),
            c.auth.clone(),
            self.auth_provider.clone(),
            StatementOptions {
                wait_timeout_secs: c.wait_timeout_secs,
                poll_interval: Duration::from_millis(c.poll_interval_ms),
                statement_timeout: (c.statement_timeout_secs > 0)
                    .then(|| Duration::from_secs(c.statement_timeout_secs)),
                max_retries: c.max_retries,
                retry_backoff: Duration::from_millis(c.retry_backoff_ms),
            },
            ErrorSide::Sink,
        )
        .with_call_context(calls.get())
    }

    fn final_target(&self) -> TableRef {
        TableRef::new(
            self.config.catalog.as_deref(),
            &self.config.schema,
            &self.config.table,
        )
    }

    /// Where this instance's writes land: the overwrite staging table during
    /// an overwrite run, else the target.
    /// The key a created table plans its columns around.
    fn created_key(&self) -> &[String] {
        if self.config.write.dedups_by_key() {
            &self.config.write.key
        } else {
            &[]
        }
    }

    /// A run that wrote nothing creates the declared destination (#955); an
    /// overwrite creates its staging, which the commit publishes (#975).
    async fn create_declared_target(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        let Some(declared) = self.declared.for_empty_run() else {
            return Ok(());
        };
        if !self.config.create_table || self.columns.lock().await.is_some() {
            return Ok(());
        }
        if !self.describe(calls, &self.final_target()).await?.is_empty() {
            return Ok(());
        }
        let target = self.target();
        if self.config.write.is_overwrite() && !self.describe(calls, &target).await?.is_empty() {
            return Ok(());
        }
        let Some(planned) =
            faucet_core::plan_table_declared(&[], self.created_key(), Some(&declared))
        else {
            return Ok(());
        };
        self.exec(
            calls,
            sql::create_table_sql(&target, &planned, false),
            Replay::Safe,
        )
        .await
        .map(|_| ())
    }

    fn target(&self) -> TableRef {
        if self.config.write.is_overwrite() {
            self.staging_ref(self.overwrite_run.as_deref())
        } else {
            self.final_target()
        }
    }

    /// The staging table of overwrite run `run` (the untokened name without one).
    fn staging_ref(&self, run: Option<&str>) -> TableRef {
        self.final_target().sibling(&format!(
            "{}{}",
            self.config.table,
            faucet_core::idempotency::overwrite_staging_suffix(run)
        ))
    }

    /// The schema's tables named like any run's tokened staging of the target.
    async fn tokened_staging(&self, calls: &CallSlot) -> Result<Vec<String>, FaucetError> {
        let target = self.final_target();
        let req = StatementRequest::new(sql::staging_tables_sql(target.catalog.as_deref()))
            .param(StatementParam::string("faucet_schema", &target.schema))
            .param(StatementParam::string(
                "faucet_prefix",
                faucet_core::idempotency::overwrite_staging_prefix(&self.config.table),
            ));
        let resp = self.run(calls, req, Replay::Safe).await?;
        Ok(resp
            .string_rows()
            .into_iter()
            .filter_map(|r| r.into_iter().next().flatten())
            .filter(|n| {
                faucet_core::idempotency::overwrite_staging_token(&self.config.table, n).is_some()
            })
            .collect())
    }

    /// At a tokened begin: drop the untokened staging an earlier release (or
    /// a run without a token) left, and every tokened staging another run
    /// abandoned ([`faucet_core::idempotency::abandoned_overwrite_staging`]).
    /// A live run's staging and this run's own are never touched.
    async fn sweep_staging(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        if self.overwrite_run.is_none() {
            return Ok(());
        }
        self.exec(
            calls,
            sql::drop_table_sql(&self.staging_ref(None)),
            Replay::Safe,
        )
        .await?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        for name in self.tokened_staging(calls).await? {
            if faucet_core::idempotency::abandoned_overwrite_staging(
                &self.config.table,
                &name,
                self.overwrite_run.as_deref(),
                now,
            ) {
                tracing::warn!(staging = %name, "databricks overwrite: dropping staging an earlier run abandoned");
                let stale = self.final_target().sibling(&name);
                self.exec(calls, sql::drop_table_sql(&stale), Replay::Safe)
                    .await?;
            }
        }
        Ok(())
    }

    async fn run(
        &self,
        calls: &CallSlot,
        req: StatementRequest,
        replay: Replay,
    ) -> Result<StatementResponse, FaucetError> {
        let client = self.client(calls);
        let mut req = req;
        req.catalog = self.config.catalog.clone();
        let mut attempt = 0u32;
        loop {
            match client.execute(&req).await {
                Ok(r) => return Ok(r),
                Err(e) => {
                    let msg = e.to_string();
                    let spent = matches!(
                        e,
                        FaucetError::Timeout { .. } | FaucetError::Cancelled { .. }
                    );
                    let conflict = msg.to_ascii_uppercase().contains("CONCURRENT");
                    let ambiguous = msg.contains("submit request failed");
                    let retry = !spent && (conflict || (ambiguous && replay == Replay::Safe));
                    if retry && attempt < self.config.max_retries {
                        tracing::debug!(attempt, error = %msg, "databricks sink: retrying statement");
                        client
                            .call_context()
                            .wait(backoff_delay(
                                Duration::from_millis(self.config.retry_backoff_ms),
                                attempt,
                            ))
                            .await?;
                        attempt += 1;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    async fn exec(
        &self,
        calls: &CallSlot,
        sql: String,
        replay: Replay,
    ) -> Result<StatementResponse, FaucetError> {
        self.run(calls, StatementRequest::new(sql), replay).await
    }

    async fn describe(
        &self,
        calls: &CallSlot,
        table: &TableRef,
    ) -> Result<Vec<TableColumn>, FaucetError> {
        let req = StatementRequest::new(sql::describe_sql(table.catalog.as_deref()))
            .param(StatementParam::string("faucet_schema", &table.schema))
            .param(StatementParam::string("faucet_table", &table.table));
        let resp = self.run(calls, req, Replay::Safe).await?;
        Ok(sql::columns_from_rows(resp.string_rows()))
    }

    /// One warning per generated column whose values were dropped.
    fn warn_dropped_generated(&self, dropped: &[String]) {
        for column in dropped {
            let first = self
                .generated_warned
                .lock()
                .map(|mut w| w.insert(column.clone()))
                .unwrap_or(false);
            if first {
                tracing::warn!(
                    table = %self.target().display(),
                    column = %column,
                    "databricks: the column is GENERATED ALWAYS (identity or generated); its \
                     values are dropped (warned once per column)"
                );
            }
        }
    }

    async fn invalidate_columns(&self) {
        *self.columns.lock().await = None;
    }

    /// The refusal for a page that cannot create the missing target: it
    /// carries no object field to plan a column from, so nothing would land.
    fn no_columns_error(&self) -> FaucetError {
        FaucetError::Sink(format!(
            "databricks sink: table {} does not exist and the page has no object fields \
             to create it from; nothing was written",
            self.target().display()
        ))
    }

    /// The destination's columns, creating the table from `records` when it
    /// is missing (and allowed). `None`: no table and nothing to infer from.
    async fn ensure_table(
        &self,
        calls: &CallSlot,
        records: &[Value],
        eo: bool,
    ) -> Result<Option<Vec<TableColumn>>, FaucetError> {
        let mut cache = self.columns.lock().await;
        if let Some(c) = cache.as_ref()
            && (!eo || missing_eo_columns(c).is_empty())
        {
            return Ok(Some(c.clone()));
        }
        let target = self.target();
        let mut cols = match cache.take() {
            Some(c) => c,
            None => self.describe(calls, &target).await?,
        };
        if cols.is_empty() {
            if !self.config.create_table {
                return Err(faucet_core::missing_target_error(
                    "databricks sink",
                    &target.display(),
                ));
            }
            let declared = self.declared.get();
            let Some(planned) = faucet_core::plan_table_declared_with(
                records,
                self.created_key(),
                declared.as_ref(),
                &|t, v| {
                    faucet_common_sql::SqlDialect::declared_fits(
                        &faucet_common_sql::dialects::Databricks,
                        t,
                        v,
                    )
                },
            ) else {
                return Ok(None);
            };
            self.exec(
                calls,
                sql::create_table_sql(&target, &planned, eo),
                Replay::Safe,
            )
            .await?;
            cols = sql::planned_table_columns(&planned, eo);
        } else if eo {
            let missing = missing_eo_columns(&cols);
            if !missing.is_empty() {
                match self
                    .exec(
                        calls,
                        sql::add_columns_sql(&target, &missing),
                        Replay::Unsafe,
                    )
                    .await
                {
                    Ok(_) => cols.extend(missing),
                    Err(e) => {
                        let now = self.describe(calls, &target).await?;
                        if !missing_eo_columns(&now).is_empty() {
                            return Err(e);
                        }
                        cols = now;
                    }
                }
            }
        }
        *cache = Some(cols.clone());
        Ok(Some(cols))
    }

    fn use_staging(&self, bytes: usize) -> bool {
        match self.config.load_method {
            DatabricksLoadMethod::Insert => false,
            DatabricksLoadMethod::CopyInto => true,
            DatabricksLoadMethod::Auto => {
                self.stage.is_some() && bytes >= self.config.copy_threshold_bytes
            }
        }
    }

    fn stager(
        &self,
        calls: &CallSlot,
        loc: &StageLocation,
    ) -> Result<Arc<dyn Stager>, FaucetError> {
        if let Some(s) = &self.stager_override {
            return Ok(Arc::clone(s));
        }
        if loc.is_volume() {
            return Ok(Arc::new(FilesApiStager::new(self.client(calls))));
        }
        #[cfg(feature = "staging")]
        {
            let credentials = self
                .config
                .staging
                .as_ref()
                .map(|s| s.credentials.clone())
                .unwrap_or_default();
            Ok(Arc::new(stage::ObjectStoreStager::new(
                stage::build_object_store(loc, &credentials)?,
            )))
        }
        #[cfg(not(feature = "staging"))]
        {
            Err(FaucetError::Config(
                "databricks sink: cloud staging locations need the `staging` feature".into(),
            ))
        }
    }

    /// Upload the matrix as Parquet, run `make_sql(uri, name)`, then clean up
    /// per policy (best-effort, logged).
    async fn staged<F>(
        &self,
        calls: &CallSlot,
        m: &Matrix,
        eo: Option<(&str, u64)>,
        make_sql: F,
    ) -> Result<(), FaucetError>
    where
        F: FnOnce(&StageLocation, &StagedName) -> (String, Replay),
    {
        let loc = self
            .stage
            .as_ref()
            .expect("staging presence is validated at construction");
        let names: Vec<String> = m.columns.iter().map(|c| c.name.clone()).collect();
        // The encode is CPU work on a whole page: keep it off the async worker
        // (`block_in_place` on a multi-thread runtime, inline on a current-thread one).
        let body = if matches!(
            tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()),
            Ok(tokio::runtime::RuntimeFlavor::MultiThread)
        ) {
            tokio::task::block_in_place(|| stage::encode_parquet(&names, &m.rows))?
        } else {
            stage::encode_parquet(&names, &m.rows)?
        };
        let name = match eo {
            Some((scope, seq)) => stage::eo_name(&self.config.table, scope, seq),
            None => stage::run_name(
                &self.config.table,
                &self.run_id,
                self.stage_seq.fetch_add(1, Ordering::Relaxed),
                &body,
            ),
        };
        let stager = self.stager(calls, loc)?;
        let path = loc.object_path(&name.rel());
        calls
            .get()
            .with_roundtrip_metering(false)
            .call_once("stage", stager.put(&path, body))
            .await?;
        let (sql, replay) = make_sql(loc, &name);
        let result = self.exec(calls, sql, replay).await;
        let cleanup = self
            .config
            .staging
            .as_ref()
            .map(|s| s.cleanup)
            .unwrap_or_default();
        if cleanup.should_delete(result.is_ok())
            && let Err(e) = stager.delete(&path).await
        {
            tracing::warn!(path = %path, error = %e, "databricks sink: staged file cleanup failed");
        }
        result.map(|_| ())
    }

    /// Append (or overwrite-stage) a page. `eo` switches to the exactly-once
    /// form keyed on `(scope, seq)`.
    async fn write_rows(
        &self,
        calls: &CallSlot,
        records: &[Value],
        cols: &[TableColumn],
        eo: Option<(&str, u64)>,
    ) -> Result<(), FaucetError> {
        self.write_rows_landed(calls, records, cols, eo, &mut 0)
            .await
    }

    /// [`write_rows`](Self::write_rows) that also says how many leading rows
    /// fully acknowledged VALUES statements already landed, so a later
    /// statement's failure does not erase them from the outcomes.
    async fn write_rows_landed(
        &self,
        calls: &CallSlot,
        records: &[Value],
        cols: &[TableColumn],
        eo: Option<(&str, u64)>,
        landed: &mut usize,
    ) -> Result<(), FaucetError> {
        let (m, dropped) = build_matrix_writable(records, cols, &[])?;
        self.warn_dropped_generated(&dropped);
        let target = self.target();
        if eo.is_some() {
            sql::check_replace_where_columns(&target, cols)?;
        }
        if self.use_staging(m.estimated_bytes()) {
            let copy_options = self
                .config
                .staging
                .as_ref()
                .and_then(|s| s.copy_options.clone());
            return self
                .staged(calls, &m, eo, |loc, name| match eo {
                    Some((scope, seq)) => (
                        sql::replace_where_sql(
                            &target,
                            cols,
                            &m.columns,
                            Relation::File(&loc.uri(&name.rel())),
                            scope,
                            seq,
                        ),
                        Replay::Safe,
                    ),
                    None => (
                        sql::copy_into_sql(
                            &target,
                            &m.columns,
                            &loc.uri(&name.dir),
                            &name.file,
                            copy_options.as_deref(),
                        ),
                        Replay::Safe,
                    ),
                })
                .await;
        }
        let ranges = chunk_ranges(
            &m.row_sizes(),
            self.config.batch_size,
            self.config.max_statement_bytes,
            STATEMENT_OVERHEAD,
        );
        for (i, r) in ranges.into_iter().enumerate() {
            let rel = Relation::Values(&m.rows[r]);
            let (sql, replay) = match eo {
                Some((scope, seq)) if i == 0 => (
                    sql::replace_where_sql(&target, cols, &m.columns, rel, scope, seq),
                    Replay::Safe,
                ),
                _ => (
                    sql::insert_sql(&target, &m.columns, rel, eo),
                    Replay::Unsafe,
                ),
            };
            let rows_in_range = rel_len(&rel);
            self.exec(calls, sql, replay).await?;
            *landed += rows_in_range;
        }
        Ok(())
    }

    /// Apply an upsert/delete plan with `MERGE`.
    /// A keyed page as ordered runs (R59/R60): a run never holds two keys the
    /// database may treat as equal, and a delete and a later upsert of one row
    /// apply in page order. The exactly-once token rides on the last run only;
    /// a replay re-runs the earlier (idempotent) runs.
    async fn write_keyed_runs(
        &self,
        calls: &CallSlot,
        records: &[Value],
        cols: &[TableColumn],
        eo: Option<(&str, u64)>,
    ) -> Result<(), FaucetError> {
        let plans = faucet_core::write_mode::plan_writes_runs_with(
            records,
            &self.config.write,
            faucet_core::write_mode::text_fold_exact,
        );
        let last = plans.len().saturating_sub(1);
        for (i, plan) in plans.iter().enumerate() {
            self.write_keyed(calls, plan, cols, if i == last { eo } else { None })
                .await?;
        }
        if plans.is_empty() && eo.is_some() {
            self.write_keyed(calls, &WritePlan::default(), cols, eo)
                .await?;
        }
        Ok(())
    }

    async fn write_keyed(
        &self,
        calls: &CallSlot,
        plan: &WritePlan,
        cols: &[TableColumn],
        eo: Option<(&str, u64)>,
    ) -> Result<(), FaucetError> {
        if plan.upserts.is_empty() && plan.deletes.is_empty() {
            return Ok(());
        }
        let mut rows: Vec<Value> = plan.upserts.clone();
        rows.extend(plan.deletes.iter().map(key_object));
        let (mut m, dropped) = build_matrix_writable(&rows, cols, &self.config.write.key)?;
        self.warn_dropped_generated(&dropped);
        let mut ops = vec![Some("u".to_owned()); plan.upserts.len()];
        ops.extend(vec![Some("d".to_owned()); plan.deletes.len()]);
        let merge_cols = m.columns.clone();
        m.push_column(TableColumn::new(OP_COL, "string"), ops);
        let key = &self.config.write.key;
        for (i, cells) in sql::presence_flags(&plan.upserts, plan.deletes.len(), &merge_cols, key)
            .into_iter()
            .enumerate()
        {
            m.push_column(TableColumn::new(sql::presence_col(i), "string"), cells);
        }
        let target = self.target();
        if self.use_staging(m.estimated_bytes()) {
            return self
                .staged(calls, &m, eo, |loc, name| {
                    (
                        sql::merge_sql(
                            &target,
                            &merge_cols,
                            key,
                            Relation::File(&loc.uri(&name.rel())),
                        ),
                        Replay::Safe,
                    )
                })
                .await;
        }
        let ranges = chunk_ranges(
            &m.row_sizes(),
            self.config.batch_size,
            self.config.max_statement_bytes,
            STATEMENT_OVERHEAD,
        );
        for r in ranges {
            let sql = sql::merge_sql(&target, &merge_cols, key, Relation::Values(&m.rows[r]));
            self.exec(calls, sql, Replay::Safe).await?;
        }
        Ok(())
    }

    async fn ensure_token_table(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        if self.token_table_ready.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.exec(
            calls,
            sql::token_table_ddl(&self.final_target()),
            Replay::Safe,
        )
        .await?;
        self.token_table_ready.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// The watermark row key for `scope` on this destination (R321).
    fn token_key(&self, scope: &str) -> String {
        faucet_core::idempotency::token_store_scope(scope, Some(&SinkDriver::dataset_uri(self)))
    }

    /// Read the token stored under the row key `key`.
    async fn read_token_row(
        &self,
        calls: &CallSlot,
        key: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.ensure_token_table(calls).await?;
        let req = StatementRequest::new(sql::token_select_sql(&self.final_target()))
            .param(StatementParam::string("scope", key));
        let resp = self.run(calls, req, Replay::Safe).await?;
        Ok(resp
            .string_rows()
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next().flatten()))
    }

    async fn put_token(
        &self,
        calls: &CallSlot,
        scope: &str,
        token: &str,
    ) -> Result<(), FaucetError> {
        let req = StatementRequest::new(sql::token_merge_sql(&self.final_target()))
            .param(StatementParam::string("scope", self.token_key(scope)))
            .param(StatementParam::string("token", token));
        self.run(calls, req, Replay::Safe).await.map(|_| ())
    }

    fn first_failure(plan: &WritePlan) -> Option<FaucetError> {
        plan.failed
            .first()
            .map(|(i, msg)| FaucetError::Sink(format!("databricks sink: record {i}: {msg}")))
    }
}

fn key_object(k: &KeyTuple) -> Value {
    let mut m = Map::new();
    for (name, v) in &k.0 {
        m.insert(name.clone(), v.clone());
    }
    Value::Object(m)
}

impl DatabricksDriver {
    async fn write_page(&self, calls: &CallSlot, records: &[Value]) -> Result<usize, FaucetError> {
        if records.is_empty() {
            return Ok(0);
        }
        let Some(cols) = self.ensure_table(calls, records, false).await? else {
            return Ok(0);
        };
        if self.config.write.dedups_by_key() {
            let plan = plan_writes(records, &self.config.write);
            if let Some(e) = Self::first_failure(&plan) {
                return Err(e);
            }
            self.write_keyed_runs(calls, records, &cols, None).await?;
        } else {
            self.write_rows(calls, records, &cols, None).await?;
        }
        Ok(records.len())
    }

    /// The append path's per-row outcomes for `records`: a later statement's
    /// failure keeps the outcome of the statements that already landed.
    async fn append_outcomes(
        &self,
        calls: &CallSlot,
        records: &[Value],
        cols: &[TableColumn],
    ) -> Result<Vec<RowOutcome>, FaucetError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let mut landed = 0usize;
        match self
            .write_rows_landed(calls, records, cols, None, &mut landed)
            .await
        {
            Ok(()) => Ok(records.iter().map(|_| Ok(())).collect()),
            // Nothing settled: the page failed as a whole.
            Err(e) if landed == 0 => Err(e),
            // Earlier statements landed: they keep their outcome and only
            // the rest fail (an INSERT is never retried, so the failed
            // statement's rows may or may not have landed).
            Err(e) => Ok((0..records.len())
                .map(|i| {
                    if i < landed {
                        Ok(())
                    } else {
                        Err(FaucetError::Sink(format!(
                            "databricks sink: a later statement failed ({e}); this row may \
                                 or may not have landed"
                        )))
                    }
                })
                .collect()),
        }
    }

    async fn write_partial(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<Vec<RowOutcome>, FaucetError> {
        if !self.config.write.dedups_by_key() {
            if records.is_empty() {
                return Ok(Vec::new());
            }
            let Some(cols) = self.ensure_table(calls, records, false).await? else {
                return Ok(records.iter().map(|_| Ok(())).collect());
            };
            // A record carrying only GENERATED ALWAYS columns fails its own row
            // (DLQ-routable); the rest of the page is written.
            let bad = generated_only_rows(records, &cols);
            if !bad.is_empty() {
                let kept: Vec<Value> = records
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| !bad.contains(i))
                    .map(|(_, r)| r.clone())
                    .collect();
                let mut inner = self.append_outcomes(calls, &kept, &cols).await?.into_iter();
                return Ok((0..records.len())
                    .map(|i| {
                        if bad.contains(&i) {
                            Err(FaucetError::Sink(
                                "databricks sink: a record carries only GENERATED ALWAYS \
                                 columns, which the table computes, so nothing of it can be \
                                 written"
                                    .into(),
                            ))
                        } else {
                            inner.next().unwrap_or(Ok(()))
                        }
                    })
                    .collect());
            }
            return self.append_outcomes(calls, records, &cols).await;
        }
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let plan = plan_writes(records, &self.config.write);
        if plan.failed.len() < records.len()
            && let Some(cols) = self.ensure_table(calls, records, false).await?
        {
            self.write_keyed_runs(calls, records, &cols, None).await?;
        }
        let mut out: Vec<RowOutcome> = records.iter().map(|_| Ok(())).collect();
        for (i, msg) in &plan.failed {
            out[*i] = Err(FaucetError::Sink(format!("databricks sink: {msg}")));
        }
        Ok(out)
    }

    /// The report for `n` rows written out of `offered`, as the row paths
    /// account for a keyed write.
    fn report(&self, offered: usize, n: usize) -> WriteReport {
        if self.config.write.dedups_by_key() {
            WriteReport::keyed(offered, n)
        } else {
            WriteReport::accepted(n)
        }
    }
}

#[async_trait]
impl SinkDriver for DatabricksDriver {
    fn capabilities(&self, derived: faucet_core::Capabilities) -> faucet_core::Capabilities {
        derived
            .to_builder()
            .declared_types(self.config.create_table)
            .build()
    }

    fn set_declared_columns(&self, columns: faucet_core::DeclaredColumns) {
        self.declared.set(columns);
    }

    async fn complete_run(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.create_declared_target(calls).await
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    fn call_context(&self) -> faucet_core::CallContext {
        faucet_core::CallContext::new()
            .without_timeout()
            .without_retry()
    }

    async fn write(
        &self,
        calls: &CallSlot,
        rows: &[Value],
        policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        match policy {
            RowPolicy::PerRow => Ok(PageWrite::from_outcomes(
                self.write_partial(calls, rows).await?,
            )),
            _ => {
                let n = self.write_page(calls, rows).await?;
                Ok(PageWrite::reported(self.report(rows.len(), n)))
            }
        }
    }

    fn dedups_by_key(&self) -> bool {
        self.config.write.dedups_by_key()
    }

    fn write_modes(&self) -> &'static [WriteMode] {
        &[
            WriteMode::Append,
            WriteMode::Upsert,
            WriteMode::Delete,
            WriteMode::Overwrite,
        ]
    }

    fn staged_load(&self) -> bool {
        true
    }

    fn staging(&self) -> Option<&dyn StagingDriver> {
        Some(self)
    }

    fn commit_tokens(&self) -> Option<&dyn CommitTokenDriver> {
        Some(self)
    }

    fn schema(&self) -> Option<&dyn SchemaDriver> {
        Some(self)
    }

    fn rollback(&self) -> Option<&dyn RollbackDriver> {
        Some(self)
    }

    fn readback_source(&self) -> Option<(String, Value)> {
        let auth = serde_json::to_value(&self.config.auth).ok()?;
        Some((
            "databricks".into(),
            json!({
                "workspace_url": self.config.workspace_url,
                "warehouse_id": self.config.warehouse_id,
                "auth": auth,
                "sql": format!("SELECT * FROM {}", self.final_target().sql()),
            }),
        ))
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(DatabricksSinkConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "databricks"
    }

    fn dataset_uri(&self) -> String {
        format!(
            "databricks://{}/{}",
            self.config
                .workspace_url
                .trim_start_matches("https://")
                .trim_start_matches("http://")
                .trim_end_matches('/'),
            self.final_target().display()
        )
    }

    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};
        let started = std::time::Instant::now();
        let warehouse = match tokio::time::timeout(
            ctx.timeout,
            self.run(calls, StatementRequest::new("SELECT 1"), Replay::Safe),
        )
        .await
        {
            Ok(Ok(_)) => Probe::pass("warehouse", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint(
                "warehouse",
                started.elapsed(),
                e.to_string(),
                "Verify workspace_url, warehouse_id, and token permissions (CAN USE).",
            ),
            Err(_) => Probe::fail_hint(
                "warehouse",
                started.elapsed(),
                format!("timed out after {:?}", ctx.timeout),
                "A serverless warehouse may still be starting; retry or raise the timeout.",
            ),
        };
        let target = self.final_target();
        let started = std::time::Instant::now();
        let table = match tokio::time::timeout(ctx.timeout, self.describe(calls, &target)).await {
            Ok(Ok(cols)) if !cols.is_empty() => Probe::pass("table", started.elapsed()),
            Ok(Ok(_)) if self.config.create_table => Probe::skip(
                "table",
                format!(
                    "{} does not exist yet; it will be created",
                    target.display()
                ),
            ),
            Ok(Ok(_)) => Probe::fail_hint(
                "table",
                started.elapsed(),
                format!("{} does not exist", target.display()),
                "Create the table or set `create_table: true`.",
            ),
            Ok(Err(e)) => Probe::fail("table", started.elapsed(), e.to_string()),
            Err(_) => Probe::fail(
                "table",
                started.elapsed(),
                format!("timed out after {:?}", ctx.timeout),
            ),
        };
        Ok(CheckReport {
            probes: vec![warehouse, table],
        })
    }
}

#[async_trait]
impl CommitTokenDriver for DatabricksDriver {
    /// The destination qualifies the token table's row key (R321). Only that
    /// key: the `_faucet_scope` / `_faucet_seq` data columns and the staged
    /// exactly-once file name keep the raw scope.
    fn token_qualifier(&self) -> Option<String> {
        Some(SinkDriver::dataset_uri(self))
    }

    async fn last_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.read_token_row(calls, &self.token_key(scope)).await
    }

    async fn legacy_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.read_token_row(calls, scope).await
    }

    /// Advance-only: one `MERGE` that inserts the qualified row or raises a
    /// lower token (tokens are fixed width, so text order is sequence order).
    async fn adopt_token(
        &self,
        calls: &CallSlot,
        scope: &str,
        legacy_token: &str,
    ) -> Result<(), FaucetError> {
        self.ensure_token_table(calls).await?;
        let req = StatementRequest::new(sql::token_adopt_sql(&self.final_target()))
            .param(StatementParam::string("scope", self.token_key(scope)))
            .param(StatementParam::string("token", legacy_token));
        self.run(calls, req, Replay::Safe).await.map(|_| ())
    }

    async fn write_with_token(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<WriteReport, FaucetError> {
        let seq = faucet_core::parse_token(token).ok_or_else(|| {
            FaucetError::Sink(format!(
                "databricks sink: unparseable commit token `{token}`"
            ))
        })?;
        match self.config.write.write_mode {
            WriteMode::Upsert | WriteMode::Delete => {
                if !records.is_empty() {
                    let plan = plan_writes(records, &self.config.write);
                    if let Some(e) = Self::first_failure(&plan) {
                        return Err(e);
                    }
                    let Some(cols) = self.ensure_table(calls, records, false).await? else {
                        return Err(self.no_columns_error());
                    };
                    self.write_keyed_runs(calls, records, &cols, Some((scope, seq)))
                        .await?;
                }
            }
            WriteMode::Append => {
                if records.is_empty() {
                    let cols = self.describe(calls, &self.target()).await?;
                    if !cols.is_empty() && missing_eo_columns(&cols).is_empty() {
                        self.exec(
                            calls,
                            sql::delete_eo_sql(&self.target(), scope, seq),
                            Replay::Safe,
                        )
                        .await?;
                    }
                } else {
                    // A page that names no column cannot create the missing
                    // table, so nothing would land: refuse it rather than
                    // advance the watermark past rows that were never written.
                    let Some(cols) = self.ensure_table(calls, records, true).await? else {
                        return Err(self.no_columns_error());
                    };
                    self.write_rows(calls, records, &cols, Some((scope, seq)))
                        .await?;
                }
            }
            _ => {
                return Err(FaucetError::Config(
                    "databricks sink: write_mode: overwrite cannot be combined with \
                     delivery: exactly_once"
                        .into(),
                ));
            }
        }
        self.ensure_token_table(calls).await?;
        self.put_token(calls, scope, token).await?;
        Ok(self.report(records.len(), records.len()))
    }
}

/// Rollback is not supported (`supports_rollback` is false); the driver only
/// rewinds the exactly-once watermark.
#[async_trait]
impl RollbackDriver for DatabricksDriver {
    fn enabled(&self) -> bool {
        false
    }

    async fn rollback_run(
        &self,
        _calls: &CallSlot,
        _run_id: &str,
        _opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        Err(FaucetError::Sink(
            "sink 'databricks' does not support rollback".into(),
        ))
    }

    async fn forget_run(&self, _calls: &CallSlot, _run_id: &str) -> Result<(), FaucetError> {
        Ok(())
    }

    async fn rewind_commit_token(
        &self,
        calls: &CallSlot,
        scope: &str,
        token: Option<&str>,
    ) -> Result<(), FaucetError> {
        self.ensure_token_table(calls).await?;
        match token {
            Some(t) => self.put_token(calls, scope, t).await?,
            None => {
                let req = StatementRequest::new(sql::token_delete_sql(&self.final_target()))
                    .param(StatementParam::string("scope", self.token_key(scope)));
                self.run(calls, req, Replay::Safe).await.map(|_| ())?
            }
        }
        // An explicit rewind also removes the legacy (unqualified) row: left at
        // its old value it would refuse the next run (state seq below it) or, for
        // a downgraded release, anchor the position the operator just rewound.
        let req = StatementRequest::new(sql::token_delete_sql(&self.final_target()))
            .param(StatementParam::string("scope", scope));
        self.run(calls, req, Replay::Safe).await.map(|_| ())
    }
}

#[async_trait]
impl SchemaDriver for DatabricksDriver {
    async fn current_schema(&self, calls: &CallSlot) -> Result<Option<Value>, FaucetError> {
        let cols = self.describe(calls, &self.target()).await?;
        Ok((!cols.is_empty()).then(|| sql::schema_from_columns(&cols)))
    }

    fn column_matching(&self) -> faucet_core::ColumnMatching {
        faucet_core::ColumnMatching::CaseInsensitive
    }

    fn evolvable(&self) -> bool {
        true
    }

    async fn evolve(
        &self,
        calls: &CallSlot,
        evolution: &SchemaEvolution,
    ) -> Result<(), FaucetError> {
        let target = self.target();
        let current = self.describe(calls, &target).await?;
        for stmt in sql::plan_evolution(&target, evolution, &current)? {
            self.exec(calls, stmt, Replay::Unsafe).await?;
        }
        self.invalidate_columns().await;
        Ok(())
    }
}

#[async_trait]
impl StagingDriver for DatabricksDriver {
    fn active(&self) -> bool {
        self.config.write.is_overwrite()
    }

    async fn stage(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        let target = self.final_target();
        let staging = self.target();
        self.exec(calls, sql::drop_table_sql(&staging), Replay::Safe)
            .await?;
        self.sweep_staging(calls).await?;
        if self.describe(calls, &target).await?.is_empty() {
            if !self.config.create_table {
                return Err(faucet_core::missing_target_error(
                    "databricks sink",
                    &target.display(),
                ));
            }
        } else {
            self.exec(
                calls,
                sql::create_like_sql(&staging, &target),
                Replay::Unsafe,
            )
            .await?;
        }
        self.invalidate_columns().await;
        Ok(())
    }

    async fn publish(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        let target = self.final_target();
        let staging = self.target();
        let target_exists = !self.describe(calls, &target).await?.is_empty();
        let mut staging_exists = !self.describe(calls, &staging).await?.is_empty();
        if !target_exists && !staging_exists && self.declared.for_empty_run().is_some() {
            self.create_declared_target(calls).await?;
            staging_exists = !self.describe(calls, &staging).await?.is_empty();
        }
        match (target_exists, staging_exists) {
            (true, true) => {
                let target_cols = self.describe(calls, &target).await?;
                self.exec(
                    calls,
                    sql::insert_overwrite_sql(&target, &staging, &target_cols),
                    Replay::Safe,
                )
                .await?;
                self.exec(calls, sql::drop_table_sql(&staging), Replay::Safe)
                    .await?;
            }
            (true, false) => {
                return Err(FaucetError::Sink(format!(
                    "databricks sink: overwrite staging table {} is missing; refusing to \
                     replace {}",
                    staging.display(),
                    target.display()
                )));
            }
            (false, true) => {
                self.exec(calls, sql::rename_sql(&staging, &target), Replay::Unsafe)
                    .await?;
            }
            (false, false) => {}
        }
        Ok(())
    }

    async fn discard(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.exec(calls, sql::drop_table_sql(&self.target()), Replay::Safe)
            .await
            .map(|_| ())
    }

    /// Whether this run's staging table exists (read-only); without a run
    /// token (the `faucet status` probe) the untokened staging or any run's.
    async fn staged(&self, calls: &CallSlot) -> Result<bool, FaucetError> {
        let staging = self.staging_ref(self.overwrite_run.as_deref());
        if !self.describe(calls, &staging).await?.is_empty() {
            return Ok(true);
        }
        Ok(self.overwrite_run.is_none() && !self.tokened_staging(calls).await?.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{DatabricksAuth, DatabricksStagingConfig};

    /// A keyed page is several statements (one per ordered run) with the commit
    /// token on the last. This models the table (upsert sets the carried
    /// columns, keeps the rest; delete removes the row) and shows that a crash
    /// after any run, followed by the replay of the whole page, converges to the
    /// state of one uninterrupted application, so a partial page without its
    /// token is repaired by the replay the missing token forces.
    #[test]
    fn replaying_a_partially_applied_page_converges() {
        use std::collections::BTreeMap;
        type Table = BTreeMap<String, BTreeMap<String, Value>>;
        fn apply(table: &mut Table, plan: &WritePlan) {
            for row in &plan.upserts {
                let obj = row.as_object().unwrap();
                let id = obj["id"].to_string();
                let entry = table.entry(id).or_default();
                for (k, v) in obj {
                    entry.insert(k.clone(), v.clone());
                }
            }
            for k in &plan.deletes {
                table.remove(&k.0[0].1.to_string());
            }
        }
        let spec: faucet_core::WriteSpec = serde_json::from_value(serde_json::json!({
            "write_mode": "upsert", "key": ["id"],
            "delete_marker": {"field": "op", "values": ["d"]}
        }))
        .unwrap();
        let page = vec![
            serde_json::json!({"id": 1, "a": 1}),
            serde_json::json!({"id": "1", "op": "d"}),
            serde_json::json!({"id": 1.0, "b": 2}),
            serde_json::json!({"id": 2, "a": 5}),
            serde_json::json!({"id": 3, "a": 9}),
            serde_json::json!({"id": 3, "op": "d"}),
        ];
        let plans = faucet_core::write_mode::plan_writes_runs_with(
            &page,
            &spec,
            faucet_core::write_mode::text_fold_exact,
        );
        assert!(plans.len() > 1, "the page needs several runs");
        let start: Table = BTreeMap::from([(
            "1".to_string(),
            BTreeMap::from([("z".to_string(), serde_json::json!(7))]),
        )]);
        let mut whole = start.clone();
        plans.iter().for_each(|p| apply(&mut whole, p));
        for crash_after in 0..plans.len() {
            let mut table = start.clone();
            plans[..crash_after]
                .iter()
                .for_each(|p| apply(&mut table, p));
            // no token was written: the next run replays the whole page
            plans.iter().for_each(|p| apply(&mut table, p));
            assert_eq!(table, whole, "crash after run {crash_after}");
        }
    }

    fn cfg() -> DatabricksSinkConfig {
        DatabricksSinkConfig::new(
            "https://x.cloud.databricks.com/",
            "wh",
            "s",
            "t",
            DatabricksAuth::Pat {
                token: "tok".into(),
            },
        )
    }

    #[test]
    fn targets_and_identity() {
        let s = DatabricksSink::new(cfg()).unwrap();
        assert_eq!(s.target().sql(), "`s`.`t`");
        assert_eq!(s.dataset_uri(), "databricks://x.cloud.databricks.com/s.t");
        assert_eq!(s.connector_name(), "databricks");
        assert!(s.supports_idempotent_writes());
        assert!(s.supports_schema_evolution());
        assert_eq!(
            s.column_matching(),
            faucet_core::ColumnMatching::CaseInsensitive
        );
        assert!(s.supports_staged_load());
        assert!(!s.dedups_by_key());
        assert!(!s.is_overwrite());
        assert_eq!(s.supported_write_modes().len(), 4);
        assert!(
            s.config_schema()["properties"]
                .get("warehouse_id")
                .is_some()
        );
        let (kind, rb) = s.readback_source().unwrap();
        assert_eq!(kind, "databricks");
        assert_eq!(rb["sql"], json!("SELECT * FROM `s`.`t`"));

        let mut c = cfg();
        c.catalog = Some("main".into());
        c.write.write_mode = WriteMode::Overwrite;
        let s = DatabricksSink::new(c).unwrap();
        assert!(s.is_overwrite());
        assert_eq!(s.target().sql(), "`main`.`s`.`t__faucet_ovw`");
        assert_eq!(s.final_target().sql(), "`main`.`s`.`t`");
    }

    #[test]
    fn load_method_selection() {
        let mut c = cfg();
        c.copy_threshold_bytes = 100;
        let no_stage = DatabricksSink::new(c.clone()).unwrap();
        assert!(!no_stage.use_staging(1_000_000));
        c.staging = Some(DatabricksStagingConfig {
            location: "/Volumes/m/s/v".into(),
            cleanup: Default::default(),
            copy_options: None,
            credentials: Default::default(),
        });
        let auto = DatabricksSink::new(c.clone()).unwrap();
        assert!(!auto.use_staging(99));
        assert!(auto.use_staging(100));
        c.load_method = DatabricksLoadMethod::Insert;
        assert!(
            !DatabricksSink::new(c.clone())
                .unwrap()
                .use_staging(1_000_000)
        );
        c.load_method = DatabricksLoadMethod::CopyInto;
        assert!(DatabricksSink::new(c).unwrap().use_staging(0));
    }

    #[cfg(not(feature = "staging"))]
    #[test]
    fn cloud_staging_needs_feature() {
        let mut c = cfg();
        c.staging = Some(DatabricksStagingConfig {
            location: "s3://b/p".into(),
            cleanup: Default::default(),
            copy_options: None,
            credentials: Default::default(),
        });
        assert!(DatabricksSink::new(c).is_err());
    }

    #[test]
    fn key_object_and_first_failure() {
        let k = KeyTuple(vec![("id".into(), json!(1)), ("r".into(), json!("x"))]);
        assert_eq!(key_object(&k), json!({"id": 1, "r": "x"}));
        let plan = WritePlan {
            failed: vec![(2, "missing key".into())],
            ..WritePlan::default()
        };
        let e = DatabricksSink::first_failure(&plan).unwrap().to_string();
        assert!(e.contains("record 2") && e.contains("missing key"));
        assert!(DatabricksSink::first_failure(&WritePlan::default()).is_none());
    }

    #[tokio::test]
    async fn empty_plan_writes_nothing() {
        let s = DatabricksSink::new(cfg())
            .unwrap()
            .with_endpoint_base("http://127.0.0.1:1");
        s.write_keyed(&WritePlan::default(), &[], None)
            .await
            .unwrap();
    }

    #[test]
    fn rejects_invalid_config() {
        let mut c = cfg();
        c.table = String::new();
        assert!(DatabricksSink::new(c).is_err());
    }

    #[test]
    fn rel_len_counts_only_a_values_relation() {
        let rows: Vec<Vec<Option<String>>> = vec![vec![Some("a".into())], vec![None]];
        assert_eq!(rel_len(&Relation::Values(&rows)), 2);
        assert_eq!(rel_len(&Relation::File("s3://b/k")), 0);
    }
}
