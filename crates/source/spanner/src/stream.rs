//! The Cloud Spanner [`Source`] implementation — client construction, query
//! execution, streaming, and incremental-replication bookkeeping.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use faucet_common_spanner::decode::row_to_json;
use faucet_common_spanner::quote_ident_spanner;
use faucet_common_spanner::types::{parse_spanner_type, spanner_type_to_json_schema};
use faucet_core::replication::cursor::{CursorBookmark, CursorTracker};
use faucet_core::shard::{
    PkShardBounds, ShardSpec, parse_pk_shard, pk_bounds_query, pk_shards_from_bounds,
};
use faucet_core::util::sql_scan::{
    Lex, replace_code_token, terminate_for_subquery, trim_statement,
};
use faucet_core::{FaucetError, Source, StreamPage};
use futures::{Stream, StreamExt};
use gcloud_googleapis::spanner::v1::TypeCode;
use gcloud_googleapis::spanner::v1::struct_type::Field;
use gcloud_spanner::client::Client;
use gcloud_spanner::statement::Statement;
use gcloud_spanner::transaction::QueryOptions;
use gcloud_spanner::transaction_ro::ReadOnlyTransaction;
use gcloud_spanner::value::TimestampBound;
use serde_json::Value;

use crate::config::{BOOKMARK_TOKEN, SpannerReplication, SpannerSourceConfig};

use faucet_core::CallExt as _;

/// The error a row that cannot be decoded raises, on the row path and the
/// scalar read alike.
pub(crate) fn decode_error(e: impl std::fmt::Display) -> FaucetError {
    FaucetError::Source(format!("spanner: row decode failed: {e}"))
}

/// One page of a read: rows, or (scalar columnar read) a batch.
enum ReadPage {
    Rows(StreamPage),
    #[cfg(feature = "arrow")]
    Batch(faucet_core::columnar::ColumnarPage),
}

impl ReadPage {
    /// Rows the page carries, for the completion log's count.
    fn rows(&self) -> usize {
        match self {
            Self::Rows(page) => page.records.len(),
            #[cfg(feature = "arrow")]
            Self::Batch(page) => page.batch.num_rows(),
        }
    }
}

#[cfg(feature = "arrow")]
impl From<faucet_core::columnar::ScalarReadPage> for ReadPage {
    fn from(page: faucet_core::columnar::ScalarReadPage) -> Self {
        match page {
            faucet_core::columnar::ScalarReadPage::Rows(page) => Self::Rows(page),
            faucet_core::columnar::ScalarReadPage::Batch(page) => Self::Batch(page),
        }
    }
}

/// Google Cloud Spanner query source.
pub struct SpannerSource {
    config: SpannerSourceConfig,
    client: Client,
    /// Bookmark loaded via [`Source::apply_start_bookmark`]; overrides the
    /// configured `initial_value` for incremental runs.
    start_bookmark: Mutex<Option<CursorBookmark>>,
    /// Shard applied by the cluster coordinator (Mode B), if any. `None` (or
    /// the whole-dataset shard) means the full query is streamed.
    applied_shard: Mutex<Option<PkShardBounds>>,
    /// Backend-call context (#880): the transaction begin, the query and
    /// every page of rows run through it.
    calls: faucet_core::CallSlot,
}

impl SpannerSource {
    /// Validate the config and build the Spanner client (session pool).
    pub async fn new(config: SpannerSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let client = config.connection.connect().await?;
        // A build without `arrow` cannot read columns: say so once instead of
        // silently reading rows (the other SQL sources do the same).
        #[cfg(not(feature = "arrow"))]
        if config.columnar {
            tracing::warn!(
                connector = "spanner",
                "columnar: true is ignored: this build has no `arrow` feature, so the read is on rows"
            );
        }
        Ok(Self {
            config,
            client,
            start_bookmark: Mutex::new(None),
            applied_shard: Mutex::new(None),
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
        })
    }

    fn current_start(&self) -> Option<CursorBookmark> {
        self.start_bookmark
            .lock()
            .expect("start_bookmark mutex poisoned")
            .clone()
    }

    /// Apply the currently-set shard (if any) to a resolved query string. The
    /// `@name` bind parameters inside the wrapped subquery are unaffected
    /// (they bind by name, not by position in the text).
    fn shard_wrap(&self, query: String) -> String {
        match &*self.applied_shard.lock().expect("shard mutex poisoned") {
            Some(bounds) => bounds.wrap(&spanner_subquery(&query), quote_ident_spanner),
            None => query,
        }
    }

    /// Open the single-use read-only transaction this run reads through,
    /// honoring `exact_staleness_secs`.
    async fn read_txn(&self) -> Result<ReadOnlyTransaction, FaucetError> {
        let begin = async {
            match self.config.exact_staleness_secs {
                Some(secs) => {
                    self.client
                        .single_with_timestamp_bound(TimestampBound::exact_staleness(
                            Duration::from_secs(secs),
                        ))
                        .await
                }
                None => self.client.single().await,
            }
        };
        begin
            .within(&self.calls, "begin")
            .await?
            .map_err(|e| FaucetError::Source(format!("spanner: transaction begin failed: {e}")))
    }

    /// The Spanner type of the cursor `column` in the query's output, read
    /// from the result metadata of a `LIMIT 0` probe.
    async fn cursor_type(
        &self,
        query: &str,
        params: &[(String, Value)],
        column: &str,
    ) -> Result<&'static str, FaucetError> {
        let probe = format!(
            "SELECT q.{} FROM ({query}\n) AS q LIMIT 0",
            quote_ident_spanner(column)
        );
        let map_err = |e: String| {
            FaucetError::Source(format!(
                "spanner: cannot read the type of the incremental cursor column {column:?} \
                 (it must be a column of the query's output): {e}"
            ))
        };
        let stmt = build_statement(&probe, params)?;
        let mut tx = self.read_txn().await?;
        let mut iter = tx
            .query(stmt)
            .within(&self.calls, "query")
            .await?
            .map_err(|e| map_err(e.to_string()))?;
        iter.next()
            .within(&self.calls, "read")
            .await?
            .map_err(|e| map_err(e.to_string()))?;
        cursor_cast_type(iter.columns_metadata(), column)
    }

    /// The read loop behind [`Source::stream_pages`] and
    /// [`Source::stream_scalar_pages`]: `scalar_batches` lets a full read build
    /// scalar Arrow batches (decided from the first row's column metadata).
    fn read_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        scalar_batches: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<ReadPage, FaucetError>> + Send + 'a>> {
        let batch_size = self.config.batch_size;
        let chunk = if batch_size == 0 {
            usize::MAX
        } else {
            batch_size
        };
        let cap = if batch_size == 0 { 1024 } else { batch_size };
        let start = self.current_start();
        let (query, params, incr) = build_query_and_params(&self.config, context, start.as_ref());
        let query = self.shard_wrap(query);

        Box::pin(async_stream::try_stream! {
            let (query, params) = match &incr {
                None => (query, params),
                Some(ic) => {
                    let ty = self.cursor_type(&query, &params, &ic.column).await?;
                    let (ty, params) = float32_bound(ty, params, &ic.start.value)?;
                    (cursor_wrap(&query, &ic.column, ty), params)
                }
            };
            let mut tracker = incr
                .as_ref()
                .map(|ic| CursorTracker::new(ic.column.clone(), ic.start.clone()));
            // The scalar columnar read (Full only: it keeps no bookmark),
            // decided from the column metadata before the first row is yielded.
            #[cfg(feature = "arrow")]
            let scalar_on = scalar_batches && tracker.is_none();
            #[cfg(feature = "arrow")]
            let mut scalar: Option<crate::columnar::ScalarState> = None;
            #[cfg(not(feature = "arrow"))]
            let _ = scalar_batches;
            let stmt = build_statement(&query, &params)?;
            let mut tx = self.read_txn().await?;
            // `enable_resume: false`: the resume path buffers up to 128 MiB
            // between resume tokens and makes `next()` non-cancel-safe — the
            // pipeline `select!`s pages against its cancel token, so
            // cancel-safety wins over transparent stream resumption here.
            let opts = QueryOptions {
                enable_resume: false,
                ..Default::default()
            };
            let mut iter = tx
                .query_with_option(stmt, opts)
                .within(&self.calls, "query")
                .await?
                .map_err(|e| FaucetError::Source(format!("spanner: query failed: {e}")))?;

            let mut fields: Option<std::sync::Arc<Vec<_>>> = None;
            let mut buffer: Vec<Value> = Vec::with_capacity(cap);
            let mut total = 0usize;
            let reads = self.calls.get().with_roundtrip_metering(false);

            loop {
            // A page of rows per call: the run's cancel and deadline end a
            // stalled stream without a per-row call.
            let rows = reads
                .call_once("read", async {
                    let mut rows = Vec::new();
                    while rows.len() < chunk {
                        match iter.next().await.map_err(|e| {
                            FaucetError::Source(format!("spanner: row stream failed: {e}"))
                        })? {
                            Some(row) => rows.push(row),
                            None => break,
                        }
                    }
                    Ok(rows)
                })
                .await?;
            let exhausted = rows.len() < chunk;
            for row in rows {
                let fields = fields.get_or_insert_with(|| iter.columns_metadata().clone());
                #[cfg(feature = "arrow")]
                if scalar_on {
                    let state = scalar.get_or_insert_with(|| {
                        crate::columnar::ScalarState::new(fields, batch_size, &self.calls.get())
                    });
                    if let Some(ready) = state.row(&row, fields, &self.calls.get())? {
                        let page = ReadPage::from(ready);
                        total += page.rows();
                        yield page;
                    }
                    continue;
                }
                let record = row_to_json(&row, fields).map_err(decode_error)?;
                if tracker.as_mut().is_none_or(|t| t.admit(&record)) {
                    buffer.push(record);
                }
                if buffer.len() >= chunk {
                    let page = std::mem::replace(&mut buffer, Vec::with_capacity(cap));
                    total += page.len();
                    let bookmark = tracker.as_ref().map(|t| t.bookmark().to_value());
                    yield ReadPage::Rows(StreamPage { records: page, bookmark });
                }
            }
            if exhausted {
                break;
            }
            }

            #[cfg(feature = "arrow")]
            let last = match scalar.as_mut() {
                Some(state) => state.finish()?,
                None => None,
            };
            #[cfg(feature = "arrow")]
            if let Some(ready) = last {
                let page = ReadPage::from(ready);
                total += page.rows();
                yield page;
            }

            // In incremental mode every page carries the position after its
            // last row (the final page carries one even when empty).
            total += buffer.len();
            if !buffer.is_empty() || tracker.is_some() {
                let bookmark = tracker.as_ref().map(|t| t.bookmark().to_value());
                yield ReadPage::Rows(StreamPage { records: buffer, bookmark });
            }
            if let Some(missing) = tracker.as_ref().map(CursorTracker::missing).filter(|n| *n > 0) {
                tracing::warn!(
                    missing,
                    "spanner incremental read: rows without a cursor value were emitted \
                     without moving the bookmark"
                );
            }

            tracing::info!(rows = total, query = %self.config.query, "spanner source stream complete");
        })
    }
}

/// Incremental-replication context resolved for one run.
#[derive(Debug, Clone, PartialEq)]
struct IncrementalCtx {
    column: String,
    start: CursorBookmark,
}

/// The type a bookmark parameter is cast to before it is compared with the
/// cursor column (Spanner does not coerce parameter types).
fn cursor_cast_type(fields: &[Field], column: &str) -> Result<&'static str, FaucetError> {
    let code = fields
        .first()
        .and_then(|f| f.r#type.as_ref())
        .and_then(|t| TypeCode::try_from(t.code).ok())
        .unwrap_or(TypeCode::Unspecified);
    Ok(match code {
        TypeCode::Int64 => "INT64",
        TypeCode::Float64 => "FLOAT64",
        TypeCode::Float32 => "FLOAT32",
        TypeCode::Numeric => "NUMERIC",
        TypeCode::String => "STRING",
        TypeCode::Bool => "BOOL",
        TypeCode::Date => "DATE",
        TypeCode::Timestamp => "TIMESTAMP",
        TypeCode::Bytes => "BYTES",
        other => {
            return Err(FaucetError::Config(format!(
                "spanner: the incremental cursor column {column:?} has type {}, which \
                 cannot order a cursor",
                other.as_str_name()
            )));
        }
    })
}

/// Wrap `query` so it reads only rows at or past the bookmark, in cursor
/// order: `SELECT * FROM (<query>) AS q WHERE q.<column> >= <bookmark> ORDER
/// BY q.<column>`. The bookmark binds as `@_faucet_bookmark`, cast to `ty`
/// (a BYTES bookmark is base64 text).
fn cursor_wrap(query: &str, column: &str, ty: &str) -> String {
    let c = quote_ident_spanner(column);
    let bookmark = if ty == "BYTES" {
        format!("FROM_BASE64(@{CURSOR_PARAM})")
    } else {
        format!("CAST(@{CURSOR_PARAM} AS {ty})")
    };
    let inner = trim_statement(query, Lex::GoogleSql);
    format!("SELECT * FROM ({inner}\n) AS q WHERE q.{c} >= {bookmark} ORDER BY q.{c}")
}

/// `q` ready to sit before the `)` of a derived table (a trailing `;` or
/// `-- comment` dropped).
fn spanner_subquery(q: &str) -> String {
    terminate_for_subquery(q, Lex::GoogleSql)
}

/// Named statement parameters.
type Params = Vec<(String, Value)>;

/// The cast type and parameters of the outer cursor filter. A FLOAT32
/// column with a non-integer bookmark compares in FLOAT64 with the bookmark's
/// single-precision bound (#1114), also bound to a user `@bookmark`; casting
/// the decimal to FLOAT32 instead can round it above the row.
fn float32_bound(
    ty: &'static str,
    mut params: Params,
    start: &Value,
) -> Result<(&'static str, Params), FaucetError> {
    let bound = if ty == "FLOAT32" {
        faucet_core::fidelity::f32_cursor_bound(start)?
    } else {
        None
    };
    let Some(bound) = bound else {
        params.push((CURSOR_PARAM.to_string(), start.clone()));
        return Ok((ty, params));
    };
    let bound = faucet_core::fidelity::float64(bound);
    for (name, value) in &mut params {
        if name == "bookmark" {
            *value = bound.clone();
        }
    }
    params.push((CURSOR_PARAM.to_string(), bound));
    Ok(("FLOAT64", params))
}

/// The parameter the outer cursor filter binds the bookmark as.
const CURSOR_PARAM: &str = "_faucet_bookmark";

/// Build the final query string, the named bind values, and (for incremental
/// runs) the client-side filter context.
///
/// Pure function (no client) so it is unit-testable. Named parameters:
/// `config.params` keep their user-chosen names, parent-context placeholders
/// become `@_faucet_ctx_N`, and the incremental cursor binds as `@bookmark`
/// (only when the query mentions it). The outer cursor filter is added by
/// [`cursor_wrap`].
fn build_query_and_params(
    config: &SpannerSourceConfig,
    context: &HashMap<String, Value>,
    start_bookmark: Option<&CursorBookmark>,
) -> (String, Vec<(String, Value)>, Option<IncrementalCtx>) {
    let mut params: Vec<(String, Value)> = config
        .params
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    // Deterministic bind order (HashMap iteration order is random).
    params.sort_by(|a, b| a.0.cmp(&b.0));

    let query = if context.is_empty() {
        config.query.clone()
    } else {
        let (q, ctx_values) =
            faucet_core::util::substitute_context_bind_params(&config.query, context, 1, |i| {
                format!("@_faucet_ctx_{i}")
            });
        for (i, v) in ctx_values.into_iter().enumerate() {
            params.push((format!("_faucet_ctx_{}", i + 1), v));
        }
        q
    };

    let incremental = match &config.replication {
        SpannerReplication::Full => None,
        SpannerReplication::Incremental {
            column,
            initial_value,
        } => {
            let start = start_bookmark
                .cloned()
                .unwrap_or_else(|| CursorBookmark::initial(initial_value.clone()));
            if replace_code_token(&query, BOOKMARK_TOKEN, Lex::GoogleSql, |_| String::new()).1 > 0 {
                params.push(("bookmark".to_string(), start.value.clone()));
            }
            Some(IncrementalCtx {
                column: column.clone(),
                start,
            })
        }
    };

    (query, params, incremental)
}

/// Bind one JSON scalar as a typed Spanner parameter. Spanner parameters are
/// typed, so each JSON scalar maps to the concrete Rust type whose
/// `ToKind::get_type` matches: string→STRING, integer→INT64, float→FLOAT64,
/// bool→BOOL. Non-scalar values are rejected (config validation catches
/// user params at load time; this also guards bookmark values at runtime).
fn bind_json_param(stmt: &mut Statement, name: &str, value: &Value) -> Result<(), FaucetError> {
    match value {
        Value::String(s) => stmt.add_param(name, s),
        Value::Bool(b) => stmt.add_param(name, b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                stmt.add_param(name, &i);
            } else if let Some(u) = n.as_u64() {
                let i = i64::try_from(u).map_err(|_| {
                    FaucetError::Config(format!(
                        "spanner: parameter `{name}` ({u}) overflows INT64"
                    ))
                })?;
                stmt.add_param(name, &i);
            } else {
                // Finite f64 (serde_json rejects NaN/Inf at parse time).
                stmt.add_param(name, &n.as_f64().unwrap_or(0.0));
            }
        }
        other => {
            return Err(FaucetError::Config(format!(
                "spanner: parameter `{name}` must be a scalar, got {other}"
            )));
        }
    }
    Ok(())
}

/// Build a [`Statement`] from a resolved query and named values.
fn build_statement(query: &str, params: &[(String, Value)]) -> Result<Statement, FaucetError> {
    let mut stmt = Statement::new(query);
    for (name, value) in params {
        bind_json_param(&mut stmt, name, value)?;
    }
    Ok(stmt)
}

/// One flattened `INFORMATION_SCHEMA.COLUMNS` row used by
/// [`Source::discover`]: `(table, column, spanner_type, is_nullable)`.
type CatalogRow = (String, String, String, bool);

/// Group flattened catalog rows (ordered by table, ordinal position) into one
/// [`DatasetDescriptor`](faucet_core::DatasetDescriptor) per table. Pure —
/// unit-testable without a live database. Spanner has no cheap row estimate
/// (no `reltuples` analogue), so descriptors carry none.
fn descriptors_from_catalog(rows: Vec<CatalogRow>) -> Vec<faucet_core::DatasetDescriptor> {
    /// In-progress per-table accumulator: `(table, columns)`.
    type PendingTable = (String, Vec<(String, Value)>);

    let mut out: Vec<faucet_core::DatasetDescriptor> = Vec::new();
    let mut current: Option<PendingTable> = None;

    let flush = |cur: Option<PendingTable>, out: &mut Vec<faucet_core::DatasetDescriptor>| {
        if let Some((table, cols)) = cur {
            let query = format!("SELECT * FROM {}", quote_ident_spanner(&table));
            out.push(
                faucet_core::DatasetDescriptor::new(
                    table,
                    "table",
                    serde_json::json!({ "query": query }),
                )
                .with_schema(faucet_core::columns_to_schema(cols)),
            );
        }
    };

    for (table, column, spanner_type, is_nullable) in rows {
        let same = current.as_ref().is_some_and(|(t, _)| *t == table);
        if !same {
            flush(current.take(), &mut out);
            current = Some((table, Vec::new()));
        }
        let fragment = spanner_type_to_json_schema(&parse_spanner_type(&spanner_type), is_nullable);
        if let Some((_, cols)) = current.as_mut() {
            cols.push((column, fragment));
        }
    }
    flush(current, &mut out);
    out
}

/// Derive a default state-store key from the database path + a query
/// fingerprint, stable across runs.
fn default_state_key(config: &SpannerSourceConfig) -> String {
    // Fixed FNV-1a: the key is durable and `DefaultHasher` is not stable across Rust releases.
    let fingerprint = faucet_core::shard::shard_hash(&config.query);
    // Project/instance/database ids are [a-z0-9-] by Spanner's naming rules;
    // sanitise defensively anyway (`:` is the key-segment separator).
    let path: String = format!(
        "{}.{}.{}",
        config.connection.project_id, config.connection.instance, config.connection.database
    )
    .chars()
    .map(|c| {
        if c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.') {
            c
        } else {
            '_'
        }
    })
    .collect();
    format!("spanner:{path}:{fingerprint:016x}")
}

#[async_trait]
impl Source for SpannerSource {
    async fn fetch_with_context(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok(self.collect_all(context).await?.0)
    }

    async fn fetch_with_context_incremental(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        self.collect_all(context).await
    }

    fn stream_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        Box::pin(self.read_pages(context, false).map(|page| match page? {
            ReadPage::Rows(page) => Ok(page),
            #[cfg(feature = "arrow")]
            ReadPage::Batch(_) => unreachable!("row read cannot emit scalar batches"),
        }))
    }

    /// `columnar: true` asks for scalar batches; the pipeline says why it does
    /// not take them when it cannot.
    fn scalar_batches_requested(&self) -> bool {
        self.config.columnar
    }

    #[cfg(feature = "arrow")]
    fn stream_scalar_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
        use faucet_core::columnar::ScalarReadPage;
        use faucet_core::columnar::scalar::{Gate, ScalarGate};

        match ScalarGate::decide(
            self.config.columnar,
            self.config.batch_size,
            !matches!(self.config.replication, SpannerReplication::Full),
        ) {
            Gate::Off => None,
            Gate::Rows(reason) => {
                crate::columnar::note_fallback(
                    &self.calls.get(),
                    reason,
                    "the read cannot be scalar batches",
                );
                None
            }
            Gate::Scalar => Some(Box::pin(self.read_pages(context, true).map(|page| {
                page.map(|page| match page {
                    ReadPage::Rows(page) => ScalarReadPage::Rows(page),
                    ReadPage::Batch(page) => ScalarReadPage::Batch(page),
                })
            })) as faucet_core::columnar::ScalarRead<'a>),
        }
    }

    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .scalar_columnar(
                cfg!(feature = "arrow")
                    && self.config.columnar
                    && self.config.batch_size != 0
                    && matches!(self.config.replication, SpannerReplication::Full),
            )
            .build()
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(SpannerSourceConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "spanner"
    }

    fn set_call_context(&self, ctx: faucet_core::io::CallContext) {
        self.calls.install(ctx);
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    fn dataset_uri(&self) -> String {
        format!(
            "spanner://{}/{}/{}?query={}",
            self.config.connection.project_id,
            self.config.connection.instance,
            self.config.connection.database,
            self.config.query
        )
    }

    fn state_key(&self) -> Option<String> {
        match &self.config.replication {
            SpannerReplication::Full => None,
            SpannerReplication::Incremental { .. } => Some(
                self.config
                    .state_key
                    .clone()
                    .unwrap_or_else(|| default_state_key(&self.config)),
            ),
        }
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        let start = CursorBookmark::from_state(bookmark)?;
        *self
            .start_bookmark
            .lock()
            .expect("start_bookmark mutex poisoned") = Some(start);
        Ok(())
    }

    fn supports_discover(&self) -> bool {
        true
    }

    /// Enumerate every base table in the database's default schema with
    /// column types from `INFORMATION_SCHEMA.COLUMNS` (catalog metadata only
    /// — no data scan). System schemas (`INFORMATION_SCHEMA`, `SPANNER_SYS`)
    /// carry a non-empty `TABLE_SCHEMA`, so filtering on the default (empty)
    /// schema excludes them. Spanner exposes no cheap row estimate, so
    /// descriptors carry none.
    async fn discover(&self) -> Result<Vec<faucet_core::DatasetDescriptor>, FaucetError> {
        const CATALOG_SQL: &str = "SELECT c.TABLE_NAME, c.COLUMN_NAME, c.SPANNER_TYPE, \
                c.IS_NULLABLE \
           FROM INFORMATION_SCHEMA.COLUMNS AS c \
           JOIN INFORMATION_SCHEMA.TABLES AS t \
             ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME \
          WHERE t.TABLE_TYPE = 'BASE TABLE' AND t.TABLE_SCHEMA = '' \
          ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION";

        let map_err =
            |e: String| FaucetError::Source(format!("spanner: catalog discovery failed: {e}"));

        let mut tx = self.read_txn().await?;
        let mut iter = tx
            .query(Statement::new(CATALOG_SQL))
            .within(&self.calls, "query")
            .await?
            .map_err(|e| map_err(e.to_string()))?;

        let mut catalog: Vec<CatalogRow> = Vec::new();
        while let Some(row) = iter
            .next()
            .within(&self.calls, "read")
            .await?
            .map_err(|e| map_err(e.to_string()))?
        {
            let table: String = row
                .column_by_name("TABLE_NAME")
                .map_err(|e| map_err(e.to_string()))?;
            let column: String = row
                .column_by_name("COLUMN_NAME")
                .map_err(|e| map_err(e.to_string()))?;
            let spanner_type: String = row
                .column_by_name("SPANNER_TYPE")
                .map_err(|e| map_err(e.to_string()))?;
            // Absent/odd IS_NULLABLE over-approximates to nullable.
            let nullable: String = row
                .column_by_name("IS_NULLABLE")
                .unwrap_or_else(|_| "YES".to_string());
            catalog.push((
                table,
                column,
                spanner_type,
                nullable.eq_ignore_ascii_case("YES"),
            ));
        }

        Ok(descriptors_from_catalog(catalog))
    }

    /// Shardable when a [`ShardConfig`](crate::config::ShardConfig) is set.
    fn is_shardable(&self) -> bool {
        self.config.shard.is_some()
    }

    /// Enumerate contiguous primary-key range shards by computing the `key`
    /// column's `MIN`/`MAX` over the (unsharded) base query and splitting
    /// that range into ~`target` slices. Returns a single whole-dataset shard
    /// when no `shard` config is set or the result set is empty.
    ///
    /// The base query is resolved through the same query builder as a normal
    /// fetch first, so a `@bookmark` parameter (incremental replication) is
    /// bound rather than left dangling — bounds are then computed over the
    /// not-yet-synced slice, which is exactly the data the shards will read.
    async fn enumerate_shards(&self, target: usize) -> Result<Vec<ShardSpec>, FaucetError> {
        let Some(shard_cfg) = &self.config.shard else {
            return Ok(vec![ShardSpec::whole()]);
        };

        let start = self.current_start();
        let (inner, params, _incr) =
            build_query_and_params(&self.config, &HashMap::new(), start.as_ref());
        let key = quote_ident_spanner(&shard_cfg.key);
        let bounds_sql = pk_bounds_query(&spanner_subquery(&inner), &key, "INT64");

        let map_err = |e: String| {
            FaucetError::Source(format!(
                "spanner: failed to compute shard bounds for key {:?} \
                 (it must be an INT64-typed column present in the query's output): {e}",
                shard_cfg.key
            ))
        };

        let stmt = build_statement(&bounds_sql, &params)?;
        let mut tx = self.read_txn().await?;
        let mut iter = tx
            .query(stmt)
            .within(&self.calls, "query")
            .await?
            .map_err(|e| map_err(e.to_string()))?;
        let row = iter
            .next()
            .within(&self.calls, "read")
            .await?
            .map_err(|e| map_err(e.to_string()))?;
        let Some(row) = row else {
            return Ok(vec![ShardSpec::whole()]);
        };
        let lo: Option<i64> = row
            .column_by_name("lo")
            .map_err(|e| map_err(e.to_string()))?;
        let hi: Option<i64> = row
            .column_by_name("hi")
            .map_err(|e| map_err(e.to_string()))?;
        Ok(pk_shards_from_bounds(&shard_cfg.key, lo, hi, target))
    }

    /// Narrow this source to a single PK-range shard. The whole-dataset shard
    /// clears any applied range (streams the full query).
    async fn apply_shard(&self, shard: &ShardSpec) -> Result<(), FaucetError> {
        let bounds = parse_pk_shard(shard, "spanner")?;
        *self.applied_shard.lock().expect("shard mutex poisoned") = bounds;
        Ok(())
    }
}

impl SpannerSource {
    /// Run the query and return all decoded rows plus (for incremental) the
    /// new bookmark. Used by the non-streaming convenience methods.
    async fn collect_all(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        use futures::TryStreamExt;
        let mut records: Vec<Value> = Vec::new();
        let mut bookmark: Option<Value> = None;
        let mut stream = self.stream_pages(context, self.config.batch_size);
        while let Some(page) = stream.try_next().await? {
            records.extend(page.records);
            if page.bookmark.is_some() {
                bookmark = page.bookmark;
            }
        }
        Ok((records, bookmark))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_counts_its_rows_whichever_shape_it_has() {
        let rows = ReadPage::Rows(StreamPage {
            records: vec![json!({"a": 1}), json!({"a": 2})],
            bookmark: None,
        });
        assert_eq!(rows.rows(), 2);
        #[cfg(feature = "arrow")]
        {
            use faucet_core::columnar::ScalarReadPage;
            let page = ReadPage::from(ScalarReadPage::Rows(StreamPage {
                records: vec![json!({"a": 1})],
                bookmark: None,
            }));
            assert_eq!(page.rows(), 1);
            let batch = faucet_core::columnar::values_to_record_batch_inferred(&[
                json!({"a": 1}),
                json!({"a": 2}),
                json!({"a": 3}),
            ])
            .unwrap();
            let page = ReadPage::Batch(faucet_core::columnar::ColumnarPage::new(batch, None));
            assert_eq!(page.rows(), 3);
        }
    }

    #[test]
    fn a_float32_cursor_compares_with_the_exact_bound() {
        let params = vec![
            ("bookmark".to_string(), json!(0.7)),
            ("x".to_string(), json!(1)),
        ];
        let (ty, got) = float32_bound("FLOAT32", params.clone(), &json!(0.7)).unwrap();
        let bound = json!(f64::from(0.7f32));
        assert_eq!(ty, "FLOAT64");
        assert_eq!(
            got,
            vec![
                ("bookmark".to_string(), bound.clone()),
                ("x".to_string(), json!(1)),
                (CURSOR_PARAM.to_string(), bound)
            ]
        );
        for (ty, start) in [
            ("FLOAT32", json!(7)),
            ("FLOAT64", json!(0.7)),
            ("STRING", json!("a")),
        ] {
            let (got_ty, got) = float32_bound(ty, params.clone(), &start).unwrap();
            assert_eq!(got_ty, ty);
            assert_eq!(got[0].1, json!(0.7));
            assert_eq!(got[2], (CURSOR_PARAM.to_string(), start));
        }
    }
    use faucet_core::shard::plan_pk_shards;
    use serde_json::json;

    fn base() -> SpannerSourceConfig {
        SpannerSourceConfig::new("proj", "inst", "db", "SELECT * FROM t")
    }

    #[test]
    fn build_full_returns_query_and_sorted_params() {
        let mut cfg = base();
        cfg.params.insert("zeta".into(), json!(1));
        cfg.params.insert("alpha".into(), json!("x"));
        let (q, p, incr) = build_query_and_params(&cfg, &HashMap::new(), None);
        assert_eq!(q, "SELECT * FROM t");
        assert_eq!(
            p,
            vec![
                ("alpha".to_string(), json!("x")),
                ("zeta".to_string(), json!(1))
            ],
            "params bind in deterministic (sorted) order"
        );
        assert!(incr.is_none());
    }

    fn field(code: TypeCode) -> Field {
        Field {
            name: "c".into(),
            r#type: Some(gcloud_googleapis::spanner::v1::Type {
                code: code as i32,
                ..Default::default()
            }),
        }
    }

    #[test]
    fn cursor_types_cast_the_bookmark() {
        for (code, ty) in [
            (TypeCode::Int64, "INT64"),
            (TypeCode::Float64, "FLOAT64"),
            (TypeCode::Float32, "FLOAT32"),
            (TypeCode::Numeric, "NUMERIC"),
            (TypeCode::String, "STRING"),
            (TypeCode::Bool, "BOOL"),
            (TypeCode::Date, "DATE"),
            (TypeCode::Timestamp, "TIMESTAMP"),
            (TypeCode::Bytes, "BYTES"),
        ] {
            assert_eq!(cursor_cast_type(&[field(code)], "c").unwrap(), ty);
        }
        for code in [TypeCode::Json, TypeCode::Array, TypeCode::Struct] {
            let err = cursor_cast_type(&[field(code)], "c")
                .unwrap_err()
                .to_string();
            assert!(err.contains("cannot order a cursor"), "{err}");
        }
        assert!(cursor_cast_type(&[], "c").is_err());
    }

    #[test]
    fn cursor_wrap_filters_and_orders_on_the_cast_bookmark() {
        assert_eq!(
            cursor_wrap(
                "SELECT * FROM t WHERE ts >= TIMESTAMP(@bookmark);\n",
                "ts",
                "TIMESTAMP"
            ),
            "SELECT * FROM (SELECT * FROM t WHERE ts >= TIMESTAMP(@bookmark)\n) AS q \
             WHERE q.`ts` >= CAST(@_faucet_bookmark AS TIMESTAMP) ORDER BY q.`ts`"
        );
        assert_eq!(
            cursor_wrap("SELECT * FROM t", "we`ird", "BYTES"),
            "SELECT * FROM (SELECT * FROM t\n) AS q WHERE q.`we\\`ird` >= \
             FROM_BASE64(@_faucet_bookmark) ORDER BY q.`we\\`ird`"
        );
    }

    #[test]
    fn build_incremental_binds_bookmark_param() {
        let mut cfg = base();
        cfg.query = "SELECT * FROM t WHERE updated_at >= @bookmark".into();
        cfg.replication = SpannerReplication::Incremental {
            column: "updated_at".into(),
            initial_value: json!("1970-01-01"),
        };
        let (q, p, incr) = build_query_and_params(&cfg, &HashMap::new(), None);
        assert_eq!(q, "SELECT * FROM t WHERE updated_at >= @bookmark");
        assert_eq!(p, vec![("bookmark".to_string(), json!("1970-01-01"))]);
        assert_eq!(
            incr,
            Some(IncrementalCtx {
                column: "updated_at".into(),
                start: CursorBookmark::initial(json!("1970-01-01"))
            })
        );
    }

    #[test]
    fn build_incremental_uses_stored_bookmark_over_initial() {
        let mut cfg = base();
        cfg.query = "SELECT * FROM t WHERE c >= @bookmark".into();
        cfg.replication = SpannerReplication::Incremental {
            column: "c".into(),
            initial_value: json!(0),
        };
        let stored = CursorBookmark::from_state(json!({"value": 500, "boundary": ["x"]})).unwrap();
        let (_q, p, incr) = build_query_and_params(&cfg, &HashMap::new(), Some(&stored));
        assert_eq!(p, vec![("bookmark".to_string(), json!(500))]);
        assert_eq!(incr.unwrap().start, stored);
    }

    #[test]
    fn build_incremental_without_token_still_returns_filter_ctx() {
        let mut cfg = base();
        cfg.replication = SpannerReplication::Incremental {
            column: "c".into(),
            initial_value: json!(0),
        };
        let (q, p, incr) = build_query_and_params(&cfg, &HashMap::new(), None);
        assert_eq!(q, "SELECT * FROM t");
        assert!(p.is_empty());
        assert!(incr.is_some(), "the outer cursor filter still applies");
    }

    #[test]
    fn build_context_binds_generated_named_params() {
        let mut cfg = base();
        cfg.query = "SELECT * FROM t WHERE tenant = {parent.id}".into();
        let mut ctx = HashMap::new();
        ctx.insert("parent.id".to_string(), json!(7));
        let (q, p, _incr) = build_query_and_params(&cfg, &ctx, None);
        assert_eq!(q, "SELECT * FROM t WHERE tenant = @_faucet_ctx_1");
        assert_eq!(p, vec![("_faucet_ctx_1".to_string(), json!(7))]);
    }

    #[test]
    fn build_statement_binds_scalars_and_rejects_containers() {
        let stmt = build_statement(
            "SELECT 1",
            &[
                ("s".to_string(), json!("x")),
                ("i".to_string(), json!(7)),
                ("f".to_string(), json!(1.5)),
                ("b".to_string(), json!(true)),
            ],
        );
        assert!(stmt.is_ok());

        let err = build_statement("SELECT 1", &[("o".to_string(), json!({"a": 1}))]);
        assert!(matches!(err, Err(FaucetError::Config(_))));
        let err = build_statement("SELECT 1", &[("n".to_string(), Value::Null)]);
        assert!(matches!(err, Err(FaucetError::Config(_))));
        let err = build_statement("SELECT 1", &[("u".to_string(), json!(u64::MAX))]);
        assert!(matches!(err, Err(FaucetError::Config(_))));
    }

    #[test]
    fn default_state_key_is_stable_and_valid() {
        let cfg = base();
        let k1 = default_state_key(&cfg);
        let k2 = default_state_key(&cfg);
        assert_eq!(k1, k2);
        assert!(k1.starts_with("spanner:proj.inst.db:"));
        assert!(k1.contains(&format!("{:x}", faucet_core::shard::shard_hash(&cfg.query))));
        faucet_core::state::validate_state_key(&k1).expect("derived key must be valid");
    }

    #[test]
    fn dataset_uri_shape() {
        let cfg = base();
        let uri = format!(
            "spanner://{}/{}/{}?query={}",
            cfg.connection.project_id, cfg.connection.instance, cfg.connection.database, cfg.query
        );
        assert_eq!(uri, "spanner://proj/inst/db?query=SELECT * FROM t");
    }

    // ── PK-range sharding (Mode B) ──────────────────────────────────────────

    #[test]
    fn shard_wrap_uses_backtick_quoting() {
        let spec = faucet_core::ShardSpec::new(
            "1",
            json!({"key": "id", "lo": 100, "hi": 200, "lo_unbounded": false, "hi_unbounded": false}),
        );
        let bounds = PkShardBounds::from_spec(&spec).unwrap();
        let sql = bounds.wrap("SELECT * FROM t", quote_ident_spanner);
        assert!(sql.contains("(SELECT * FROM t) AS _faucet_shard"), "{sql}");
        assert!(sql.contains("`id` >= 100"), "backtick-quoted key: {sql}");
        assert!(sql.contains("`id` < 200"), "half-open upper bound: {sql}");
    }

    #[test]
    fn wrappers_survive_trailing_comments_and_bookmark_lookalikes() {
        for q in [
            "SELECT * FROM t -- keep",
            "SELECT * FROM t # keep",
            "SELECT * FROM t;",
        ] {
            let w = cursor_wrap(q, "c", "INT64");
            assert!(w.contains("\n) AS q WHERE"), "{w}");
            assert!(!w.contains("keep"), "{w}");
            assert!(spanner_subquery(q).ends_with('\n'));
            assert!(!spanner_subquery(q).contains("keep"));
        }
        let mut cfg = base();
        cfg.query = "SELECT '@bookmark' AS a, @bookmark_old AS b FROM t".into();
        cfg.replication = SpannerReplication::Incremental {
            column: "c".into(),
            initial_value: json!(1),
        };
        let (_, params, _) = build_query_and_params(&cfg, &HashMap::new(), None);
        assert!(
            params.iter().all(|(n, _)| n != "bookmark"),
            "a token in a literal or a longer name binds nothing: {params:?}"
        );
    }

    #[test]
    fn last_shard_wrap_covers_null_keys() {
        let shards = plan_pk_shards("id", 0, 99, 3);
        let last = PkShardBounds::from_spec(shards.last().unwrap()).unwrap();
        let sql = last.wrap("SELECT * FROM t", quote_ident_spanner);
        assert!(
            sql.contains("`id` IS NULL"),
            "last shard must match NULL keys: {sql}"
        );
    }

    #[test]
    fn shard_wrap_preserves_named_bind_params() {
        // The @name parameters of a resolved incremental query survive the
        // wrap — Spanner binds them by name, not by textual position.
        let mut cfg = base();
        cfg.query = "SELECT * FROM t WHERE c >= @bookmark".into();
        cfg.replication = SpannerReplication::Incremental {
            column: "c".into(),
            initial_value: json!(0),
        };
        let (q, p, _incr) = build_query_and_params(&cfg, &HashMap::new(), None);
        let spec = faucet_core::ShardSpec::new(
            "0",
            json!({"key": "id", "lo": 0, "hi": 10, "lo_unbounded": false, "hi_unbounded": false}),
        );
        let wrapped = PkShardBounds::from_spec(&spec)
            .unwrap()
            .wrap(&q, quote_ident_spanner);
        assert!(
            wrapped.contains("@bookmark"),
            "bind param survives: {wrapped}"
        );
        assert_eq!(p.len(), 1, "one bound value for the bookmark");
    }

    #[test]
    fn bounds_query_uses_int64_cast() {
        let sql = pk_bounds_query("SELECT * FROM t", "`id`", "INT64");
        assert!(sql.contains("CAST(MIN(`id`) AS INT64) AS lo"), "{sql}");
        assert!(
            sql.contains("FROM (SELECT * FROM t) AS _faucet_bounds"),
            "{sql}"
        );
    }

    // ── discover: pure catalog-row grouping ─────────────────────────────────

    fn cat_row(t: &str, c: &str, ty: &str, nullable: bool) -> CatalogRow {
        (t.into(), c.into(), ty.into(), nullable)
    }

    #[test]
    fn descriptors_group_catalog_rows_per_table() {
        let rows = vec![
            cat_row("orders", "id", "INT64", false),
            cat_row("orders", "note", "STRING(MAX)", true),
            cat_row("users", "score", "FLOAT64", false),
        ];
        let ds = descriptors_from_catalog(rows);
        assert_eq!(ds.len(), 2);

        assert_eq!(ds[0].name, "orders");
        assert_eq!(ds[0].kind, "table");
        assert_eq!(ds[0].estimated_rows, None, "spanner has no cheap estimate");
        assert_eq!(ds[0].config_patch["query"], "SELECT * FROM `orders`");
        let schema = ds[0].schema.as_ref().unwrap();
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["properties"]["id"]["type"], "integer");
        assert_eq!(
            schema["properties"]["note"]["type"],
            json!(["string", "null"]),
            "nullable column"
        );

        assert_eq!(ds[1].name, "users");
        assert_eq!(
            ds[1].schema.as_ref().unwrap()["properties"]["score"]["type"],
            "number"
        );
    }

    #[test]
    fn descriptors_quote_hostile_identifiers() {
        let rows = vec![cat_row("we`ird", "id", "INT64", false)];
        let ds = descriptors_from_catalog(rows);
        let q = ds[0].config_patch["query"].as_str().unwrap();
        assert_eq!(
            q, "SELECT * FROM `we\\`ird`",
            "interior backtick must be backslash-escaped"
        );
    }

    #[test]
    fn descriptors_empty_catalog_is_empty() {
        assert!(descriptors_from_catalog(Vec::new()).is_empty());
    }
}
