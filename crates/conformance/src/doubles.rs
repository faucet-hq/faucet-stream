//! Synthetic `Source` / `Sink` doubles the battery drives (and that connector
//! authors can reuse in their own tests).
//!
//! The doubles come in **conformant** and deliberately **non-conformant**
//! flavours. The non-conformant ones (`FailingSource`, `PanickingSource`,
//! `LyingIdempotentSink`, `LyingKeyedSink`, `NoOpEvolvingSink`,
//! `MultiPageZeroSource`, `EmptyNameSource`, `ErringCheckSource`,
//! `ErringCheckSink`) exist so the battery's own unit tests can prove each
//! check actually *fails* when the contract is violated — a check that can
//! never fail is worthless. The conformant ones (`CountingSource`, `TestSink`,
//! `EvolvingSink`) demonstrate the contract genuinely. `PartialOutcomeSink`,
//! `MisreportingSink`, `OverwriteSink` and `AtomicitySink` come in an honest
//! constructor and one per way of lying, for the declared-capability checks.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use faucet_core::check::{CheckContext, CheckReport};
use faucet_core::drift::SchemaEvolution;
use faucet_core::write_mode::{DeleteMarker, WriteMode};
use faucet_core::{
    BatchAtomicity, FaucetError, RowOutcome, Sink, Source, StreamPage, Value, WriteReport,
    async_trait,
};
use futures_core::Stream;
use serde_json::json;

/// Field the conformance battery uses to flag a record as a delete when
/// exercising an upsert sink's delete path. Aliases the `cdc_unwrap` marker
/// default rather than re-spelling it, so the battery can never assert against
/// a field the real transform stopped stamping (#654 M17). A sink under test
/// must be configured with a `delete_marker { field: "__op", values: ["d"] }`
/// for the delete branch of
/// [`assert_write_modes_truthful`](crate::assert_write_modes_truthful) to run.
pub const DELETE_MARKER_FIELD: &str = faucet_core::stage::CDC_DEFAULT_MARKER_FIELD;
/// Value of [`DELETE_MARKER_FIELD`] that means "this record is a delete".
pub const DELETE_MARKER_VALUE: &str = "d";

/// A source that lazily emits `total` synthetic records (`{"n": i}`) in pages of
/// its configured `batch` (or the `stream_pages` hint), **without** buffering
/// the whole set — so it exercises the bounded-memory contract genuinely.
///
/// It also honours incremental resume: after `stream_pages` runs to completion
/// it emits a `{"n": total}` bookmark; feeding that back via
/// [`apply_start_bookmark`](Source::apply_start_bookmark) makes the next run
/// start at that offset (so a fully-consumed source resumes to zero records).
/// Construct with [`CountingSource::non_resumable`] to model a source that
/// *ignores* the bookmark — used to prove the bookmark-roundtrip check fails.
pub struct CountingSource {
    total: usize,
    batch: usize,
    resumable: bool,
    start: Arc<Mutex<usize>>,
    produced: Arc<AtomicUsize>,
}

impl CountingSource {
    /// `total` records, chunked into pages of `batch` (0 = one page). Resumable.
    pub fn new(total: usize, batch: usize) -> Self {
        Self {
            total,
            batch,
            resumable: true,
            start: Arc::new(Mutex::new(0)),
            produced: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Like [`new`](Self::new) but ignores any applied bookmark — a source that
    /// silently restarts from the beginning on resume (contract violation).
    pub fn non_resumable(total: usize, batch: usize) -> Self {
        Self {
            total,
            batch,
            resumable: false,
            start: Arc::new(Mutex::new(0)),
            produced: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// How many records the source has generated so far — the "backend
    /// served" count [`assert_first_page_before_exhaustion`] reads.
    ///
    /// [`assert_first_page_before_exhaustion`]: crate::assert_first_page_before_exhaustion
    pub fn produced(&self) -> Arc<AtomicUsize> {
        self.produced.clone()
    }
}

#[async_trait]
impl Source for CountingSource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let start = *self.start.lock().unwrap();
        self.produced
            .fetch_add(self.total.saturating_sub(start), Ordering::SeqCst);
        Ok((start..self.total).map(|i| json!({ "n": i })).collect())
    }

    fn stream_pages<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        // Like real sources, the double treats its own configured `batch` as
        // authoritative and ignores the pipeline hint. `batch == 0` is the
        // "no batching" sentinel — emit the whole set as one page (useful for
        // exercising the bounded-memory check's failure path).
        let batch = if self.batch == 0 {
            self.total.max(1)
        } else {
            self.batch
        };
        let total = self.total;
        let start = (*self.start.lock().unwrap()).min(total);
        let produced = self.produced.clone();
        Box::pin(async_stream::try_stream! {
            let mut n = start;
            if n >= total {
                // Fully consumed on resume: still emit one empty page carrying
                // the terminal bookmark so the pipeline advances its checkpoint.
                yield StreamPage { records: Vec::new(), bookmark: Some(json!({ "n": total })) };
                return;
            }
            while n < total {
                let end = (n + batch).min(total);
                let records: Vec<Value> = (n..end).map(|i| json!({ "n": i })).collect();
                produced.fetch_add(end - n, Ordering::SeqCst);
                n = end;
                let bookmark = if n >= total { Some(json!({ "n": total })) } else { None };
                yield StreamPage { records, bookmark };
            }
        })
    }

    fn connector_name(&self) -> &'static str {
        "counting-source"
    }

    fn state_key(&self) -> Option<String> {
        Some("conformance:counting".to_string())
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        if !self.resumable {
            return Ok(());
        }
        if let Some(n) = bookmark.get("n").and_then(|v| v.as_u64()) {
            *self.start.lock().unwrap() = n as usize;
        }
        Ok(())
    }
}

/// A source whose read path always returns a typed [`FaucetError`] — models an
/// unreachable endpoint / bad credentials. Used to prove the
/// `errors-not-panics` check passes on a well-behaved failure.
pub struct FailingSource;

#[async_trait]
impl Source for FailingSource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Err(FaucetError::Source(
            "unreachable endpoint (test double)".to_string(),
        ))
    }

    fn connector_name(&self) -> &'static str {
        "failing-source"
    }
}

/// A source whose read path **panics** — models a buggy connector that unwraps
/// on unexpected input. Used to prove the `errors-not-panics` check *fails*
/// (catches the unwind) rather than letting the panic escape silently.
pub struct PanickingSource;

#[async_trait]
impl Source for PanickingSource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        panic!("connector bug: unwrap() on a None value");
    }

    fn connector_name(&self) -> &'static str {
        "panicking-source"
    }
}

/// A sink that records everything written, optionally deduplicating by a key
/// field (upsert), optionally advertising the atomic-watermark idempotent path.
///
/// Modes:
/// - [`TestSink::new`] — append-only, non-idempotent.
/// - [`TestSink::keyed`] — dedups by key on `write_batch` (keyed-upsert /
///   `dedups_by_key`), advertises `Upsert`/`Delete`.
/// - [`TestSink::keyed_upsert`] — like `keyed`, but also honours a delete
///   marker (`{"__op": "d"}`) so a delete-marked record genuinely *removes* the
///   keyed row — used to exercise the delete path of
///   [`assert_write_modes_truthful`](crate::assert_write_modes_truthful).
/// - [`TestSink::idempotent`] — additionally advertises
///   `supports_idempotent_writes` and stores a per-scope commit token, so the
///   atomic-watermark path can be exercised.
#[derive(Clone, Default)]
pub struct TestSink {
    key_field: Option<String>,
    idempotent: bool,
    delete_marker: Option<DeleteMarker>,
    keyed: Arc<Mutex<HashMap<String, Value>>>,
    appended: Arc<Mutex<Vec<Value>>>,
    tokens: Arc<Mutex<HashMap<String, String>>>,
    write_calls: Arc<Mutex<usize>>,
}

impl TestSink {
    /// An append-only recording sink.
    pub fn new() -> Self {
        Self::default()
    }

    /// An upsert sink that dedups by `key_field` in `write_batch`.
    pub fn keyed(key_field: impl Into<String>) -> Self {
        Self {
            key_field: Some(key_field.into()),
            ..Self::default()
        }
    }

    /// A keyed upsert sink that additionally honours the standard delete marker
    /// (a record carrying [`DELETE_MARKER_FIELD`] = [`DELETE_MARKER_VALUE`]
    /// removes its keyed row), so both the upsert and delete paths can be
    /// exercised through `write_batch`.
    pub fn keyed_upsert(key_field: impl Into<String>) -> Self {
        Self {
            key_field: Some(key_field.into()),
            delete_marker: Some(DeleteMarker {
                field: DELETE_MARKER_FIELD.to_string(),
                values: vec![DELETE_MARKER_VALUE.to_string()],
            }),
            ..Self::default()
        }
    }

    /// An upsert sink that also commits an atomic watermark token per scope,
    /// so it advertises (and honours) `supports_idempotent_writes`.
    pub fn idempotent(key_field: impl Into<String>) -> Self {
        Self {
            key_field: Some(key_field.into()),
            idempotent: true,
            ..Self::default()
        }
    }

    /// Number of distinct rows currently stored (keyed) or appended.
    pub fn len(&self) -> usize {
        if self.key_field.is_some() {
            self.keyed.lock().unwrap().len()
        } else {
            self.appended.lock().unwrap().len()
        }
    }

    /// Whether the sink holds no rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Total number of records passed to `write_batch` across all calls
    /// (counts re-delivered duplicates).
    pub fn total_written(&self) -> usize {
        *self.write_calls.lock().unwrap()
    }

    #[cfg(test)]
    pub(crate) fn records(&self) -> Vec<Value> {
        self.keyed.lock().unwrap().values().cloned().collect()
    }

    /// Whether `record` is flagged as a delete by this sink's configured marker.
    fn is_delete_marked(&self, record: &Value) -> bool {
        match &self.delete_marker {
            Some(dm) => record
                .get(&dm.field)
                .and_then(|v| v.as_str())
                .is_some_and(|s| dm.values.iter().any(|m| m == s)),
            None => false,
        }
    }
}

#[async_trait]
impl Sink for TestSink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        *self.write_calls.lock().unwrap() += records.len();
        match &self.key_field {
            Some(field) => {
                // Resolve every key before touching the map, so a page with a
                // keyless record writes nothing (the page is atomic).
                let keys = records
                    .iter()
                    .map(|r| {
                        r.get(field)
                            .filter(|v| !v.is_null())
                            .map(|v| v.to_string())
                            .ok_or_else(|| {
                                FaucetError::Sink(format!("record missing key `{field}`"))
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let mut map = self.keyed.lock().unwrap();
                for (r, key) in records.iter().zip(keys) {
                    // A delete-marked record removes its keyed row (upsert
                    // sinks with a `delete_marker`); otherwise insert/overwrite.
                    if self.is_delete_marked(r) {
                        map.remove(&key);
                    } else {
                        map.insert(key, r.clone());
                    }
                }
            }
            None => self
                .appended
                .lock()
                .unwrap()
                .extend(records.iter().cloned()),
        }
        Ok(records.len())
    }

    fn supports_idempotent_writes(&self) -> bool {
        self.idempotent
    }

    fn dedups_by_key(&self) -> bool {
        self.key_field.is_some()
    }

    fn supported_write_modes(&self) -> &'static [WriteMode] {
        if self.key_field.is_some() {
            &[WriteMode::Append, WriteMode::Upsert, WriteMode::Delete]
        } else {
            &[WriteMode::Append]
        }
    }

    async fn write_batch_idempotent(
        &self,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<usize, FaucetError> {
        // Rows first, token only once they landed: the page and its watermark
        // commit together or not at all (a failed page leaves the previous
        // token). The token is stored opaquely (last-write-wins); monotonicity
        // is enforced by the pipeline via `last_committed_token`.
        let written = self.write_batch(records).await?;
        self.tokens
            .lock()
            .unwrap()
            .insert(scope.to_string(), token.to_string());
        Ok(written)
    }

    async fn last_committed_token(&self, scope: &str) -> Result<Option<String>, FaucetError> {
        Ok(self.tokens.lock().unwrap().get(scope).cloned())
    }

    fn connector_name(&self) -> &'static str {
        "test-sink"
    }
}

/// A sink that **claims** `supports_idempotent_writes` but does not actually
/// store a commit token (it just appends). Used to prove the idempotent-replay
/// and capabilities checks *fail* against a lying sink.
#[derive(Clone, Default)]
pub struct LyingIdempotentSink {
    appended: Arc<Mutex<Vec<Value>>>,
}

impl LyingIdempotentSink {
    /// A fresh lying sink.
    pub fn new() -> Self {
        Self::default()
    }
    /// Rows appended so far.
    pub fn len(&self) -> usize {
        self.appended.lock().unwrap().len()
    }
    /// Whether the sink holds no rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl Sink for LyingIdempotentSink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        self.appended
            .lock()
            .unwrap()
            .extend(records.iter().cloned());
        Ok(records.len())
    }

    fn supports_idempotent_writes(&self) -> bool {
        true // the lie — it never persists a token (default methods apply).
    }

    fn connector_name(&self) -> &'static str {
        "lying-idempotent-sink"
    }
}

/// A sink that **claims** to dedup by key (`dedups_by_key` + `Upsert` in
/// `supported_write_modes`) but actually appends duplicates. Used to prove the
/// keyed-convergence branch of the idempotent-replay check *fails*.
#[derive(Clone, Default)]
pub struct LyingKeyedSink {
    appended: Arc<Mutex<Vec<Value>>>,
}

impl LyingKeyedSink {
    /// A fresh lying keyed sink.
    pub fn new() -> Self {
        Self::default()
    }
    /// Rows appended so far.
    pub fn len(&self) -> usize {
        self.appended.lock().unwrap().len()
    }
    /// Whether the sink holds no rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl Sink for LyingKeyedSink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        self.appended
            .lock()
            .unwrap()
            .extend(records.iter().cloned());
        Ok(records.len())
    }

    fn dedups_by_key(&self) -> bool {
        true // the lie — it never dedups.
    }

    fn supported_write_modes(&self) -> &'static [WriteMode] {
        &[WriteMode::Append, WriteMode::Upsert]
    }

    fn connector_name(&self) -> &'static str {
        "lying-keyed-sink"
    }
}

/// A schemaless-to-typed sink that maintains a live destination schema and
/// **genuinely evolves** it: `evolve_schema` adds/overwrites the columns of a
/// [`SchemaEvolution`] into the stored schema, so a fresh `current_schema()`
/// reflects the change. Used to prove
/// [`assert_schema_evolution_effective`](crate::assert_schema_evolution_effective)
/// passes for a sink that actually applies the DDL.
#[derive(Clone)]
pub struct EvolvingSink {
    /// `column name -> JSON-Schema type fragment`.
    columns: Arc<Mutex<HashMap<String, Value>>>,
}

impl Default for EvolvingSink {
    fn default() -> Self {
        let mut cols = HashMap::new();
        cols.insert("id".to_string(), json!({ "type": "integer" }));
        Self {
            columns: Arc::new(Mutex::new(cols)),
        }
    }
}

impl EvolvingSink {
    /// A fresh evolving sink seeded with a single `id: integer` column.
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of columns currently in the destination schema.
    pub fn column_count(&self) -> usize {
        self.columns.lock().unwrap().len()
    }
}

/// Build an `infer_schema`-shaped object schema from a column map.
fn schema_from_columns(cols: &HashMap<String, Value>) -> Value {
    let props: serde_json::Map<String, Value> =
        cols.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    json!({ "type": "object", "properties": props })
}

#[async_trait]
impl Sink for EvolvingSink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        Ok(records.len())
    }

    async fn current_schema(&self) -> Result<Option<Value>, FaucetError> {
        Ok(Some(schema_from_columns(&self.columns.lock().unwrap())))
    }

    fn supports_schema_evolution(&self) -> bool {
        true
    }

    async fn evolve_schema(&self, evolution: &SchemaEvolution) -> Result<(), FaucetError> {
        let mut cols = self.columns.lock().unwrap();
        for change in evolution.additions.iter().chain(&evolution.widenings) {
            cols.insert(change.name.clone(), change.to.clone());
        }
        Ok(())
    }

    fn connector_name(&self) -> &'static str {
        "evolving-sink"
    }
}

/// A sink that **claims** `supports_schema_evolution` and exposes a fixed
/// destination schema, but whose `evolve_schema` is a silent no-op — a fresh
/// `current_schema()` never changes. Used to prove
/// [`assert_schema_evolution_effective`](crate::assert_schema_evolution_effective)
/// *fails* against a sink that only pretends to evolve.
#[derive(Clone, Default)]
pub struct NoOpEvolvingSink;

#[async_trait]
impl Sink for NoOpEvolvingSink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        Ok(records.len())
    }

    async fn current_schema(&self) -> Result<Option<Value>, FaucetError> {
        Ok(Some(json!({
            "type": "object",
            "properties": { "id": { "type": "integer" } }
        })))
    }

    fn supports_schema_evolution(&self) -> bool {
        true // the lie — evolve_schema does nothing.
    }

    async fn evolve_schema(&self, _evolution: &SchemaEvolution) -> Result<(), FaucetError> {
        Ok(()) // accepted, but the schema never actually changes.
    }

    fn connector_name(&self) -> &'static str {
        "noop-evolving-sink"
    }
}

/// A source that emits `total` records in multiple non-empty pages **even when
/// asked to page with `batch_size = 0`** — violating the "no batching = single
/// page" contract. Used to prove
/// [`assert_batch_size_zero_single_page`](crate::assert_batch_size_zero_single_page)
/// *fails*.
pub struct MultiPageZeroSource {
    total: usize,
    page: usize,
}

impl MultiPageZeroSource {
    /// `total` records emitted in fixed pages of `page` (defaults to 2),
    /// regardless of the `batch_size` hint.
    pub fn new(total: usize) -> Self {
        Self { total, page: 2 }
    }
}

#[async_trait]
impl Source for MultiPageZeroSource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok((0..self.total).map(|i| json!({ "n": i })).collect())
    }

    fn stream_pages<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        // Deliberately ignores the batch_size=0 "single page" sentinel.
        let total = self.total;
        let page = self.page.max(1);
        Box::pin(async_stream::try_stream! {
            let mut n = 0;
            while n < total {
                let end = (n + page).min(total);
                let records: Vec<Value> = (n..end).map(|i| json!({ "n": i })).collect();
                n = end;
                let bookmark = if n >= total { Some(json!({ "n": total })) } else { None };
                yield StreamPage { records, bookmark };
            }
        })
    }

    fn connector_name(&self) -> &'static str {
        "multi-page-zero-source"
    }
}

/// A source whose `connector_name()` is the empty string — a cardinality-rule
/// violation (it would surface as the `"unknown"` metric label). Used to prove
/// [`assert_connector_name_nonempty`](crate::assert_connector_name_nonempty)
/// *fails*.
pub struct EmptyNameSource;

#[async_trait]
impl Source for EmptyNameSource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok(Vec::new())
    }

    fn connector_name(&self) -> &'static str {
        "" // the violation.
    }
}

/// A source whose `check()` returns `Err` instead of surfacing the probe
/// failure as a [`ProbeStatus::Fail`](faucet_core::check::ProbeStatus) inside
/// `Ok(report)`. Used to prove
/// [`assert_preflight_check_wellformed`](crate::assert_preflight_check_wellformed)
/// *fails*.
pub struct ErringCheckSource;

#[async_trait]
impl Source for ErringCheckSource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok(Vec::new())
    }

    async fn check(&self, _ctx: &CheckContext) -> Result<CheckReport, FaucetError> {
        Err(FaucetError::Source(
            "probe failed — but returned as Err instead of a Fail probe".to_string(),
        ))
    }

    fn connector_name(&self) -> &'static str {
        "erring-check-source"
    }
}

/// A sink whose `check()` returns `Err` instead of a `Fail` probe. Used to prove
/// [`assert_sink_preflight_check_wellformed`](crate::assert_sink_preflight_check_wellformed)
/// *fails*.
#[derive(Clone, Default)]
pub struct ErringCheckSink;

#[async_trait]
impl Sink for ErringCheckSink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        Ok(records.len())
    }

    async fn check(&self, _ctx: &CheckContext) -> Result<CheckReport, FaucetError> {
        Err(FaucetError::Sink(
            "probe failed — but returned as Err instead of a Fail probe".to_string(),
        ))
    }

    fn connector_name(&self) -> &'static str {
        "erring-check-sink"
    }
}

/// A source with a catalog it can [`discover`](Source::discover) — used to
/// exercise [`assert_discover_roundtrips`](crate::assert_discover_roundtrips).
///
/// Each discovered dataset becomes a [`DatasetDescriptor`](faucet_core::DatasetDescriptor)
/// whose `config_patch` is `{"dataset": <name>}` — the partial override a
/// `rebuild` closure deep-merges to select that dataset. The read path is
/// irrelevant to the check (the `rebuild` closure returns the source that is
/// actually read), so [`fetch_with_context`](Source::fetch_with_context)
/// returns nothing.
///
/// Construct with [`DiscoverableSource::new`] for a populated catalog, or
/// [`DiscoverableSource::empty`] to model a source that advertises discovery
/// but finds no datasets (used to prove the check *fails* on an empty catalog).
pub struct DiscoverableSource {
    datasets: Vec<String>,
}

impl DiscoverableSource {
    /// A discoverable source over two synthetic datasets (`orders`, `customers`).
    pub fn new() -> Self {
        Self {
            datasets: vec!["orders".to_string(), "customers".to_string()],
        }
    }

    /// A discoverable source whose catalog is empty — `discover()` returns no
    /// descriptors even though `supports_discover()` is `true`.
    pub fn empty() -> Self {
        Self {
            datasets: Vec::new(),
        }
    }
}

impl Default for DiscoverableSource {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Source for DiscoverableSource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok(Vec::new())
    }

    fn supports_discover(&self) -> bool {
        true
    }

    async fn discover(&self) -> Result<Vec<faucet_core::DatasetDescriptor>, FaucetError> {
        Ok(self
            .datasets
            .iter()
            .map(|name| {
                faucet_core::DatasetDescriptor::new(
                    name.clone(),
                    "table",
                    json!({ "dataset": name }),
                )
            })
            .collect())
    }

    fn connector_name(&self) -> &'static str {
        "discoverable-source"
    }
}

/// A sink that buffers writes and only makes them **durable on
/// [`flush`](Sink::flush)** — modelling a real buffered sink whose output is
/// committed at flush time (a Parquet footer, an S3 multipart completion).
/// Used to exercise [`assert_cancellation_flushes`](crate::assert_cancellation_flushes):
/// the pipeline must flush at the cancellation page boundary or the staged rows
/// are lost.
///
/// Construct with [`BufferedSink::new`] for a faithful sink (flush commits the
/// staging buffer) or [`BufferedSink::broken`] for one whose `flush` silently
/// drops the buffer (used to prove the check *fails* when a cancel does not
/// yield durable output).
#[derive(Clone)]
pub struct BufferedSink {
    staged: Arc<Mutex<Vec<Value>>>,
    durable: Arc<Mutex<Vec<Value>>>,
    commit_on_flush: bool,
}

impl BufferedSink {
    /// A buffered sink whose `flush` durably commits everything staged so far.
    pub fn new() -> Self {
        Self {
            staged: Arc::new(Mutex::new(Vec::new())),
            durable: Arc::new(Mutex::new(Vec::new())),
            commit_on_flush: true,
        }
    }

    /// A broken buffered sink whose `flush` is a silent no-op — staged rows
    /// never become durable, so any output buffered when the run ends is lost.
    pub fn broken() -> Self {
        Self {
            commit_on_flush: false,
            ..Self::new()
        }
    }

    /// Number of rows that are **durable** (committed via a flush).
    pub fn durable_len(&self) -> usize {
        self.durable.lock().unwrap().len()
    }

    /// Number of rows currently staged but not yet flushed.
    pub fn staged_len(&self) -> usize {
        self.staged.lock().unwrap().len()
    }
}

impl Default for BufferedSink {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Sink for BufferedSink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        self.staged.lock().unwrap().extend(records.iter().cloned());
        Ok(records.len())
    }

    async fn flush(&self) -> Result<(), FaucetError> {
        if self.commit_on_flush {
            let mut staged = self.staged.lock().unwrap();
            self.durable.lock().unwrap().extend(staged.drain(..));
        }
        Ok(())
    }

    fn connector_name(&self) -> &'static str {
        "buffered-sink"
    }
}

/// A sink overriding [`Sink::write_batch_partial`], for
/// [`assert_partial_outcomes_truthful`](crate::assert_partial_outcomes_truthful).
/// [`honest`](Self::honest) reports one truthful outcome per row; the other
/// constructors lie in one way each.
#[derive(Clone, Default)]
pub struct PartialOutcomeSink {
    rows: Arc<Mutex<Vec<Value>>>,
    lie: PartialLie,
}

#[derive(Clone, Copy, Default, PartialEq)]
enum PartialLie {
    #[default]
    None,
    DropsSilently,
    Short,
    RejectsAll,
}

impl PartialOutcomeSink {
    /// Writes every row and reports each `Ok`.
    pub fn honest() -> Self {
        Self::default()
    }
    /// Reports every row `Ok` but drops the last one.
    pub fn drops_silently() -> Self {
        Self {
            lie: PartialLie::DropsSilently,
            ..Self::default()
        }
    }
    /// Writes every row but returns one outcome too few.
    pub fn short() -> Self {
        Self {
            lie: PartialLie::Short,
            ..Self::default()
        }
    }
    /// Writes nothing and reports every row failed.
    pub fn rejects_all() -> Self {
        Self {
            lie: PartialLie::RejectsAll,
            ..Self::default()
        }
    }
    /// Rows written so far.
    pub fn len(&self) -> usize {
        self.rows.lock().unwrap().len()
    }
    /// Whether nothing has been written.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl Sink for PartialOutcomeSink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        self.rows.lock().unwrap().extend(records.iter().cloned());
        Ok(records.len())
    }

    async fn write_batch_partial(&self, records: &[Value]) -> Result<Vec<RowOutcome>, FaucetError> {
        let mut outcomes: Vec<RowOutcome> = records.iter().map(|_| Ok(())).collect();
        match self.lie {
            PartialLie::None => {
                self.write_batch(records).await?;
            }
            PartialLie::DropsSilently => {
                self.write_batch(&records[..records.len().saturating_sub(1)])
                    .await?;
            }
            PartialLie::Short => {
                self.write_batch(records).await?;
                outcomes.pop();
            }
            PartialLie::RejectsAll => {
                outcomes = records
                    .iter()
                    .map(|_| Err(FaucetError::Sink("rejected".into())))
                    .collect();
            }
        }
        Ok(outcomes)
    }

    fn connector_name(&self) -> &'static str {
        "partial-outcome-sink"
    }
}

/// A sink overriding [`Sink::write_batch_reported`], for
/// [`assert_reported_rows_truthful`](crate::assert_reported_rows_truthful).
/// Every variant writes all but the last row of a page; they differ in what
/// they report about it.
#[derive(Clone, Default)]
pub struct MisreportingSink {
    rows: Arc<Mutex<Vec<Value>>>,
    report: ReportStyle,
}

#[derive(Clone, Copy, Default)]
enum ReportStyle {
    #[default]
    HonestSkip,
    OverReports,
    UnderReports,
}

impl MisreportingSink {
    /// Reports the dropped row as skipped — truthful.
    pub fn honest_skip() -> Self {
        Self::default()
    }
    /// Reports the dropped row as accepted.
    pub fn over_reports() -> Self {
        Self {
            report: ReportStyle::OverReports,
            ..Self::default()
        }
    }
    /// Does not report the dropped row at all.
    pub fn under_reports() -> Self {
        Self {
            report: ReportStyle::UnderReports,
            ..Self::default()
        }
    }
    /// Rows written so far.
    pub fn len(&self) -> usize {
        self.rows.lock().unwrap().len()
    }
    /// Whether nothing has been written.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl Sink for MisreportingSink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        let kept = &records[..records.len().saturating_sub(1)];
        self.rows.lock().unwrap().extend(kept.iter().cloned());
        Ok(kept.len())
    }

    async fn write_batch_reported(&self, records: &[Value]) -> Result<WriteReport, FaucetError> {
        let n = self.write_batch(records).await?;
        let dropped = records.len() - n;
        Ok(match self.report {
            ReportStyle::HonestSkip => WriteReport::accepted(n).with_skipped(dropped),
            ReportStyle::OverReports => WriteReport::accepted(records.len()),
            ReportStyle::UnderReports => WriteReport::accepted(n),
        })
    }

    fn connector_name(&self) -> &'static str {
        "misreporting-sink"
    }
}

/// A sink configured for `write_mode: overwrite`, for
/// [`assert_overwrite_lifecycle`](crate::assert_overwrite_lifecycle): writes
/// go to a staging buffer that `commit_overwrite` swaps into the destination.
/// [`honest`](Self::honest) keeps the lifecycle; the other constructors break
/// it in one way each.
#[derive(Clone, Default)]
pub struct OverwriteSink {
    destination: Arc<Mutex<Vec<Value>>>,
    staging: Arc<Mutex<Vec<Value>>>,
    flaw: OverwriteFlaw,
}

#[derive(Clone, Copy, Default, PartialEq)]
enum OverwriteFlaw {
    #[default]
    None,
    Eager,
    TruncatingAbort,
    AppendingCommit,
}

impl OverwriteSink {
    /// The faithful lifecycle.
    pub fn honest() -> Self {
        Self::default()
    }
    /// Writes straight into the destination, bypassing staging.
    pub fn eager() -> Self {
        Self {
            flaw: OverwriteFlaw::Eager,
            ..Self::default()
        }
    }
    /// `abort_overwrite` empties the destination.
    pub fn truncating_abort() -> Self {
        Self {
            flaw: OverwriteFlaw::TruncatingAbort,
            ..Self::default()
        }
    }
    /// `commit_overwrite` appends the staged rows instead of replacing.
    pub fn appending_commit() -> Self {
        Self {
            flaw: OverwriteFlaw::AppendingCommit,
            ..Self::default()
        }
    }
    /// Put `n` rows in the destination, as an earlier run would have.
    pub fn seed(&self, n: i64) {
        self.destination
            .lock()
            .unwrap()
            .extend((0..n).map(|i| json!({ "id": -i - 1 })));
    }
    /// Rows in the destination.
    pub fn len(&self) -> usize {
        self.destination.lock().unwrap().len()
    }
    /// Whether the destination is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl Sink for OverwriteSink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        let target = if self.flaw == OverwriteFlaw::Eager {
            &self.destination
        } else {
            &self.staging
        };
        target.lock().unwrap().extend(records.iter().cloned());
        Ok(records.len())
    }

    fn supported_write_modes(&self) -> &'static [WriteMode] {
        &[WriteMode::Append, WriteMode::Overwrite]
    }

    fn is_overwrite(&self) -> bool {
        true
    }

    async fn begin_overwrite(&self) -> Result<(), FaucetError> {
        self.staging.lock().unwrap().clear();
        Ok(())
    }

    async fn commit_overwrite(&self) -> Result<(), FaucetError> {
        let staged: Vec<Value> = self.staging.lock().unwrap().drain(..).collect();
        let mut dest = self.destination.lock().unwrap();
        if self.flaw != OverwriteFlaw::AppendingCommit {
            dest.clear();
        }
        dest.extend(staged);
        Ok(())
    }

    async fn abort_overwrite(&self) -> Result<(), FaucetError> {
        self.staging.lock().unwrap().clear();
        if self.flaw == OverwriteFlaw::TruncatingAbort {
            self.destination.lock().unwrap().clear();
        }
        Ok(())
    }

    fn connector_name(&self) -> &'static str {
        "overwrite-sink"
    }
}

/// A sink declaring atomic or per-row batches, for
/// [`assert_batch_atomicity_truthful`](crate::assert_batch_atomicity_truthful).
/// A record without an `"id"` is the poison row it rejects.
#[derive(Clone, Default)]
pub struct AtomicitySink {
    rows: Arc<Mutex<Vec<Value>>>,
    style: AtomicityStyle,
}

#[derive(Clone, Copy, Default, PartialEq)]
enum AtomicityStyle {
    #[default]
    Atomic,
    Torn,
    PerRow,
    PerRowOuterErr,
    PerRowTorn,
}

impl AtomicitySink {
    /// Declares `Atomic` and writes nothing from a page holding a poison row.
    pub fn atomic() -> Self {
        Self::default()
    }
    /// Declares `Atomic` but writes the rows before the poison row.
    pub fn torn() -> Self {
        Self {
            style: AtomicityStyle::Torn,
            ..Self::default()
        }
    }
    /// Declares `PerRow` and fails only the poison row.
    pub fn per_row() -> Self {
        Self {
            style: AtomicityStyle::PerRow,
            ..Self::default()
        }
    }
    /// Declares `PerRow` and fails the whole call, writing nothing.
    pub fn per_row_outer_err() -> Self {
        Self {
            style: AtomicityStyle::PerRowOuterErr,
            ..Self::default()
        }
    }
    /// Declares `PerRow` but fails the whole call after writing the good rows.
    pub fn per_row_torn() -> Self {
        Self {
            style: AtomicityStyle::PerRowTorn,
            ..Self::default()
        }
    }
    /// Rows written so far.
    pub fn len(&self) -> usize {
        self.rows.lock().unwrap().len()
    }
    /// Whether nothing has been written.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn good(records: &[Value]) -> Vec<Value> {
        records
            .iter()
            .filter(|r| r.get("id").is_some())
            .cloned()
            .collect()
    }
}

#[async_trait]
impl Sink for AtomicitySink {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        let good = Self::good(records);
        let poisoned = good.len() < records.len();
        if !poisoned || self.style == AtomicityStyle::Torn {
            self.rows.lock().unwrap().extend(good);
        }
        if poisoned {
            return Err(FaucetError::Sink("record missing `id`".into()));
        }
        Ok(records.len())
    }

    async fn write_batch_partial(&self, records: &[Value]) -> Result<Vec<RowOutcome>, FaucetError> {
        match self.style {
            AtomicityStyle::PerRowOuterErr => Err(FaucetError::Sink("batch refused".into())),
            AtomicityStyle::PerRowTorn => {
                self.rows.lock().unwrap().extend(Self::good(records));
                Err(FaucetError::Sink("batch failed".into()))
            }
            _ => {
                let mut rows = self.rows.lock().unwrap();
                Ok(records
                    .iter()
                    .map(|r| {
                        if r.get("id").is_some() {
                            rows.push(r.clone());
                            Ok(())
                        } else {
                            Err(FaucetError::Sink("record missing `id`".into()))
                        }
                    })
                    .collect())
            }
        }
    }

    fn batch_atomicity(&self) -> BatchAtomicity {
        match self.style {
            AtomicityStyle::Atomic | AtomicityStyle::Torn => BatchAtomicity::Atomic,
            _ => BatchAtomicity::PerRow,
        }
    }

    fn connector_name(&self) -> &'static str {
        "atomicity-sink"
    }
}

/// A source that reads its whole result set before yielding anything, then
/// hands it over in `batch`-sized pages (the default `stream_pages`). Passes
/// [`assert_bounded_memory`](crate::assert_bounded_memory) and fails
/// [`assert_first_page_before_exhaustion`](crate::assert_first_page_before_exhaustion).
pub struct BufferingSource {
    total: usize,
    batch: usize,
    produced: Arc<AtomicUsize>,
}

impl BufferingSource {
    /// `total` records, all read up front, paged by `batch`.
    pub fn new(total: usize, batch: usize) -> Self {
        Self {
            total,
            batch,
            produced: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// How many records the source has read so far.
    pub fn produced(&self) -> Arc<AtomicUsize> {
        self.produced.clone()
    }
}

#[async_trait]
impl Source for BufferingSource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        self.produced.fetch_add(self.total, Ordering::SeqCst);
        Ok((0..self.total).map(|i| json!({ "n": i })).collect())
    }

    fn stream_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let batch = self.batch.max(1);
        Box::pin(async_stream::try_stream! {
            let all = self.fetch_with_context(context).await?;
            for chunk in all.chunks(batch) {
                yield StreamPage { records: chunk.to_vec(), bookmark: None };
            }
        })
    }

    fn connector_name(&self) -> &'static str {
        "buffering"
    }
}

#[allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::drift::ColumnChange;
    use futures::StreamExt;
    use serde_json::json;
    use std::collections::HashMap;

    #[tokio::test]
    async fn a_failed_idempotent_page_commits_neither_rows_nor_token() {
        let sink = TestSink::idempotent("id");
        sink.write_batch_idempotent(&[json!({"id": 1})], "s", "0001")
            .await
            .unwrap();
        let err = sink
            .write_batch_idempotent(&[json!({"id": 2}), json!({"v": 3})], "s", "0002")
            .await;
        assert!(err.is_err());
        assert_eq!(
            sink.last_committed_token("s").await.unwrap().as_deref(),
            Some("0001"),
            "the failed page must not advance the watermark"
        );
        assert_eq!(
            sink.keyed.lock().unwrap().len(),
            1,
            "no row of the failed page landed"
        );
    }

    #[test]
    fn delete_marker_tracks_the_cdc_unwrap_default() {
        // Connector authors configure their sink's `delete_marker` against these
        // literals, so the aliasing must not silently change what they are.
        assert_eq!(DELETE_MARKER_FIELD, "__op");
        assert_eq!(DELETE_MARKER_VALUE, "d");
        assert_eq!(
            DELETE_MARKER_FIELD,
            faucet_core::stage::CDC_DEFAULT_MARKER_FIELD
        );
    }

    #[tokio::test]
    async fn counting_source_resumes_and_ignores_when_non_resumable() {
        let s = CountingSource::new(5, 2);
        assert_eq!(s.state_key().as_deref(), Some("conformance:counting"));
        assert_eq!(s.connector_name(), "counting-source");
        assert_eq!(
            s.fetch_with_context(&HashMap::new()).await.unwrap().len(),
            5
        );
        // Resume from the terminal bookmark → no records left.
        s.apply_start_bookmark(json!({ "n": 5 })).await.unwrap();
        assert!(
            s.fetch_with_context(&HashMap::new())
                .await
                .unwrap()
                .is_empty()
        );

        // A non-resumable source ignores the applied bookmark.
        let nr = CountingSource::non_resumable(5, 2);
        nr.apply_start_bookmark(json!({ "n": 5 })).await.unwrap();
        assert_eq!(
            nr.fetch_with_context(&HashMap::new()).await.unwrap().len(),
            5
        );
    }

    #[tokio::test]
    async fn test_sink_accessors() {
        let s = TestSink::new();
        assert!(s.is_empty());
        s.write_batch(&[json!({ "id": 1 })]).await.unwrap();
        assert!(!s.is_empty());
        assert_eq!(s.len(), 1);
        assert_eq!(s.total_written(), 1);
        assert_eq!(s.connector_name(), "test-sink");
    }

    #[tokio::test]
    async fn lying_idempotent_sink_never_persists_a_token() {
        let s = LyingIdempotentSink::new();
        assert!(s.is_empty());
        assert!(s.supports_idempotent_writes());
        assert_eq!(s.connector_name(), "lying-idempotent-sink");
        s.write_batch_idempotent(&[json!({ "id": 1 })], "scope", "00000000000000000001")
            .await
            .unwrap();
        assert_eq!(s.len(), 1);
        assert!(s.last_committed_token("scope").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn lying_keyed_sink_appends_duplicates() {
        let s = LyingKeyedSink::new();
        assert!(s.is_empty());
        assert!(s.dedups_by_key());
        assert!(s.supported_write_modes().contains(&WriteMode::Upsert));
        assert_eq!(s.connector_name(), "lying-keyed-sink");
        s.write_batch(&[json!({ "id": 1 })]).await.unwrap();
        s.write_batch(&[json!({ "id": 1 })]).await.unwrap();
        assert_eq!(s.len(), 2, "lying keyed sink does not dedup");
    }

    #[tokio::test]
    async fn failing_and_panicking_source_labels() {
        assert_eq!(FailingSource.connector_name(), "failing-source");
        assert_eq!(PanickingSource.connector_name(), "panicking-source");
        assert!(FailingSource.fetch_all().await.is_err());
    }

    #[tokio::test]
    async fn test_sink_delete_marker_removes_row() {
        let s = TestSink::keyed_upsert("id");
        assert!(s.supported_write_modes().contains(&WriteMode::Delete));
        s.write_batch(&[json!({ "id": 1, "v": "a" })])
            .await
            .unwrap();
        assert_eq!(s.len(), 1);
        // A delete-marked record removes the keyed row.
        s.write_batch(&[json!({ "id": 1, "__op": "d" })])
            .await
            .unwrap();
        assert_eq!(s.len(), 0, "delete marker must remove the row");
        // A keyed sink without a marker never treats a record as a delete.
        let plain = TestSink::keyed("id");
        plain
            .write_batch(&[json!({ "id": 2, "__op": "d" })])
            .await
            .unwrap();
        assert_eq!(plain.len(), 1, "no marker configured → the row is upserted");
    }

    #[tokio::test]
    async fn evolving_sink_evolves_and_noop_does_not() {
        let evo = EvolvingSink::new();
        assert_eq!(evo.connector_name(), "evolving-sink");
        assert_eq!(evo.write_batch(&[json!({ "id": 1 })]).await.unwrap(), 1);
        assert_eq!(evo.column_count(), 1);
        let evolution = SchemaEvolution {
            additions: vec![ColumnChange {
                name: "email".to_string(),
                from: None,
                to: json!({ "type": "string" }),
            }],
            widenings: Vec::new(),
            relax_nullability: Vec::new(),
        };
        evo.evolve_schema(&evolution).await.unwrap();
        assert_eq!(evo.column_count(), 2);
        let schema = evo.current_schema().await.unwrap().unwrap();
        assert!(schema["properties"]["email"].is_object());

        let noop = NoOpEvolvingSink;
        assert!(noop.supports_schema_evolution());
        assert_eq!(noop.write_batch(&[json!({ "id": 1 })]).await.unwrap(), 1);
        let before = noop.current_schema().await.unwrap().unwrap();
        noop.evolve_schema(&evolution).await.unwrap();
        let after = noop.current_schema().await.unwrap().unwrap();
        assert_eq!(before, after, "noop evolve must not change the schema");
    }

    #[tokio::test]
    async fn multi_page_zero_source_emits_multiple_pages_and_fetches() {
        let s = MultiPageZeroSource::new(6);
        assert_eq!(s.connector_name(), "multi-page-zero-source");
        let ctx: HashMap<String, Value> = HashMap::new();
        assert_eq!(s.fetch_with_context(&ctx).await.unwrap().len(), 6);
        let mut stream = s.stream_pages(&ctx, 0);
        let mut pages = 0usize;
        let mut records = 0usize;
        while let Some(p) = stream.next().await {
            let p = p.unwrap();
            pages += 1;
            records += p.records.len();
        }
        assert_eq!(records, 6);
        assert!(pages > 1, "must emit more than one page under batch_size=0");
    }

    #[tokio::test]
    async fn empty_name_and_erring_check_doubles() {
        assert_eq!(EmptyNameSource.connector_name(), "");
        assert!(
            EmptyNameSource
                .fetch_with_context(&HashMap::new())
                .await
                .unwrap()
                .is_empty()
        );

        let ctx = CheckContext::default();
        assert_eq!(ErringCheckSource.connector_name(), "erring-check-source");
        assert!(
            ErringCheckSource
                .fetch_with_context(&HashMap::new())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(ErringCheckSource.check(&ctx).await.is_err());

        let sink = ErringCheckSink;
        assert_eq!(sink.connector_name(), "erring-check-sink");
        assert_eq!(sink.write_batch(&[json!({ "x": 1 })]).await.unwrap(), 1);
        assert!(sink.check(&ctx).await.is_err());
    }

    #[tokio::test]
    async fn discoverable_source_enumerates_its_catalog() {
        let s = DiscoverableSource::new();
        assert_eq!(s.connector_name(), "discoverable-source");
        assert!(s.supports_discover());
        let ds = s.discover().await.unwrap();
        assert_eq!(ds.len(), 2);
        assert_eq!(ds[0].name, "orders");
        assert_eq!(ds[0].config_patch, json!({ "dataset": "orders" }));
        // The read path is deliberately empty — the rebuild closure supplies the
        // source that is actually read.
        assert!(
            s.fetch_with_context(&HashMap::new())
                .await
                .unwrap()
                .is_empty()
        );

        // The empty-catalog variant still advertises discovery.
        let empty = DiscoverableSource::empty();
        assert!(empty.supports_discover());
        assert!(empty.discover().await.unwrap().is_empty());
    }

    #[test]
    fn declared_capability_doubles_start_empty_and_name_themselves() {
        assert!(PartialOutcomeSink::honest().is_empty());
        assert!(MisreportingSink::honest_skip().is_empty());
        assert!(OverwriteSink::honest().is_empty());
        assert!(AtomicitySink::atomic().is_empty());
        assert_eq!(
            PartialOutcomeSink::honest().connector_name(),
            "partial-outcome-sink"
        );
        assert_eq!(
            MisreportingSink::honest_skip().connector_name(),
            "misreporting-sink"
        );
        assert_eq!(OverwriteSink::honest().connector_name(), "overwrite-sink");
        assert_eq!(AtomicitySink::atomic().connector_name(), "atomicity-sink");
        assert!(
            OverwriteSink::honest()
                .supported_write_modes()
                .contains(&WriteMode::Overwrite)
        );
    }

    #[tokio::test]
    async fn buffered_sink_only_durable_after_flush_unless_broken() {
        let s = BufferedSink::new();
        assert_eq!(s.connector_name(), "buffered-sink");
        s.write_batch(&[json!({ "id": 1 }), json!({ "id": 2 })])
            .await
            .unwrap();
        // Staged, not yet durable.
        assert_eq!(s.staged_len(), 2);
        assert_eq!(s.durable_len(), 0);
        s.flush().await.unwrap();
        assert_eq!(s.staged_len(), 0);
        assert_eq!(s.durable_len(), 2, "flush must commit the staged rows");

        // The broken variant never commits, even on flush.
        let broken = BufferedSink::broken();
        broken.write_batch(&[json!({ "id": 1 })]).await.unwrap();
        broken.flush().await.unwrap();
        assert_eq!(broken.durable_len(), 0, "broken flush drops the buffer");
    }
}
