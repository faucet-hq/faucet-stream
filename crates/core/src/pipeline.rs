//! Source-to-sink pipeline orchestration.
//!
//! The [`Pipeline`] struct connects any [`Source`] to any
//! [`Sink`] and handles moving data between them.
//!
//! # Batch mode
//!
//! Fetches all records from the source, then writes them to the sink in one
//! shot.  Supports incremental replication (returns a bookmark for the next
//! run).
//!
//! ```rust,no_run
//! use faucet_core::{Pipeline, Source, Sink};
//! # async fn example(source: impl Source, sink: impl Sink) -> Result<(), faucet_core::FaucetError> {
//! let result = Pipeline::new(&source, &sink).run().await?;
//! println!("wrote {} records", result.records_written);
//! // Persist result.bookmark for the next incremental run
//! # Ok(())
//! # }
//! ```
//!
//! # Streaming mode
//!
//! Writes records page-by-page as they arrive from a source's
//! [`stream_pages`](crate::Source::stream_pages) implementation, keeping
//! memory usage bounded.  [`Pipeline::run`] uses this internally; callers
//! that have already assembled a [`StreamPage`] stream can drive it directly
//! via [`run_stream`].
//!
//! ```rust,no_run
//! use faucet_core::{run_stream, RunStreamOptions, Sink, StreamPage, FaucetError};
//! use futures_core::Stream;
//! # async fn example(
//! #     pages: impl Stream<Item = Result<StreamPage, FaucetError>> + Unpin,
//! #     sink: impl Sink,
//! # ) -> Result<(), FaucetError> {
//! let result = run_stream(pages, &sink, RunStreamOptions::new()).await?;
//! # Ok(())
//! # }
//! ```

use crate::dlq::{DlqConfig, DlqStats};
use crate::error::FaucetError;
#[cfg(test)]
use crate::governance::apply::quarantine_drift_rows;
use crate::governance::apply::{
    GovernanceSpecs, GovernanceState, abort_with_envelopes, apply_governance, dlq_write_error,
};
use crate::governance::write as gate;
use crate::observability::RunStreamOptions;
use crate::state::{StateStore, validate_state_key};
use crate::traits::{Sink, Source};
use futures_core::Stream;
use serde_json::Value;
use std::pin::Pin;
use std::sync::Arc;
use tracing::Instrument as _;

tokio::task_local! {
    static LEASE_LOSS: Option<tokio_util::sync::CancellationToken>;
}

/// Refuse new governed writes and checkpoints after this invocation loses its lease.
#[doc(hidden)]
pub async fn with_lease_loss<F: std::future::Future>(
    lost: Option<tokio_util::sync::CancellationToken>,
    future: F,
) -> F::Output {
    LEASE_LOSS.scope(lost, future).await
}

/// The lease-loss token installed on the current task, if any, so a caller
/// that spawns its own tasks (the topology's node tasks) can install it there.
pub(crate) fn current_lease_loss() -> Option<tokio_util::sync::CancellationToken> {
    LEASE_LOSS.try_with(Clone::clone).ok().flatten()
}

pub(crate) fn check_lease_admission() -> Result<(), FaucetError> {
    if LEASE_LOSS
        .try_with(|lost| lost.as_ref().is_some_and(|token| token.is_cancelled()))
        .unwrap_or(false)
    {
        return Err(FaucetError::State(
            "run lease was lost before the write could start".into(),
        ));
    }
    Ok(())
}

/// Default page size used when a caller does not specify one.
///
/// Sources are free to override this from their own config when implementing
/// [`Source::stream_pages`]; the value passed
/// from the pipeline acts as a hint when no source-side preference exists.
pub const DEFAULT_BATCH_SIZE: usize = 1000;

/// Hard upper bound on `batch_size`. Values above this (other than the
/// special `0` "no batching" sentinel) are rejected at config validation
/// time to prevent accidental O(total) buffering in the default
/// implementation of [`Source::stream_pages`].
pub const MAX_BATCH_SIZE: usize = 1_000_000;

/// Validate a `batch_size` value against the global constraints.
///
/// `batch_size = 0` is the **opt-out-of-batching sentinel**: sources and
/// sinks should treat it as "emit / accept the entire result set in one
/// page." This is useful for small lookup tables or for sinks (e.g. SQL
/// `COPY`, BigQuery load jobs) that prefer one large request to many small
/// ones. Any non-zero value above [`MAX_BATCH_SIZE`] is rejected to prevent
/// accidental unbounded buffering through a typo.
///
/// Returns the unchanged value on success. Returns `FaucetError::Config`
/// only for values strictly greater than [`MAX_BATCH_SIZE`].
pub fn validate_batch_size(batch_size: usize) -> Result<usize, FaucetError> {
    if batch_size > MAX_BATCH_SIZE {
        return Err(FaucetError::Config(format!(
            "batch_size {batch_size} exceeds maximum {MAX_BATCH_SIZE} \
             (use 0 to opt out of batching entirely)"
        )));
    }
    Ok(batch_size)
}

/// One page emitted by [`Source::stream_pages`].
///
/// `records` is the chunk of records for this page. `bookmark` is `Some` only
/// when the source has a durable checkpoint to advance — most sources emit
/// `Some` only on the final page (max-replication-value semantics); CDC-style
/// sources emit `Some` per committed transaction. The pipeline flushes the
/// sink and persists the bookmark every time a page carries one, so a
/// mid-stream crash never advances past records the sink has not durably
/// written.
#[derive(Debug, Clone, Default)]
pub struct StreamPage {
    /// Records to write to the sink for this page.
    pub records: Vec<Value>,
    /// Optional bookmark to checkpoint after this page is durably written.
    pub bookmark: Option<Value>,
}

/// Result of a pipeline run.
#[derive(Debug, Clone)]
pub struct PipelineResult {
    /// Total number of records written to the sink.
    pub records_written: usize,
    /// Bookmark value for incremental replication.
    ///
    /// `Some(value)` when the source returned a bookmark on its final
    /// (or, for streaming CDC sources, most recent) page. Persist this and
    /// pass it back as `start_replication_value` on the next run; this is
    /// handled automatically when a [`StateStore`] is attached via
    /// [`Pipeline::with_state_store`].
    pub bookmark: Option<Value>,
    /// DLQ counters. `None` when no DLQ is configured.
    pub dlq: Option<DlqStats>,
}

/// A pipeline that moves data from a [`Source`] to a [`Sink`].
///
/// The pipeline is generic over the source and sink types — any combination
/// of connectors works as long as they implement the respective traits.
pub struct Pipeline<'a, So: Source + ?Sized, Si: Sink + ?Sized> {
    source: &'a So,
    sink: &'a Si,
    state_store: Option<Arc<dyn StateStore>>,
    name: Option<String>,
    metric_name: Option<String>,
    /// Whether the sink destination is static (no run-time tokens or params),
    /// which is what makes a legacy watermark's owner unambiguous (R321).
    destination_static: bool,
    row: Option<String>,
    run_id: Option<String>,
    dlq: Option<DlqConfig>,
    #[cfg(feature = "quality")]
    quality: Option<Arc<crate::quality::CompiledQuality>>,
    #[cfg(feature = "contract")]
    contract: Option<Arc<crate::contract::CompiledContract>>,
    #[cfg(feature = "masking")]
    masking: Option<Arc<crate::masking::CompiledMasking>>,
    adaptive: Option<crate::adaptive::AdaptiveBatchConfig>,
    cancel: Option<tokio_util::sync::CancellationToken>,
    delivery: crate::idempotency::DeliveryMode,
    resilience: Option<crate::resilience::ResiliencePolicy>,
    schema_drift: Option<crate::drift::SchemaDriftPolicy>,
    cleanup: Option<std::sync::Arc<crate::cleanup::CleanupPolicy>>,
    /// Usage meter (#704): records / estimated bytes / round trips / cost
    /// signals tallied by the observability decorators and the round-trip
    /// recorders. `None` = no counting beyond metrics.
    usage_meter: Option<Arc<crate::usage::UsageMeter>>,
    /// When `true`, `run()` skips the overwrite begin/commit/abort lifecycle
    /// even for an overwrite-configured sink — an external caller (the CLI
    /// executor) owns that lifecycle so it can run it **once per destination
    /// across a whole fan-out group** instead of once per invocation (#552).
    /// Writes still land in the sink's staging target (the sink routes there
    /// off its own `is_overwrite()` config, independent of this flag). Default
    /// `false`: a standalone `Pipeline::run` manages its own overwrite.
    suppress_overwrite_lifecycle: bool,
    /// Batch outcome counters the run fills in (#737).
    batch_outcomes: Option<Arc<crate::dlq::BatchOutcomeCounters>>,
    /// The caller accepts duplicates from `on_batch_error: dlq_all` on a
    /// best-effort sink (#737).
    allow_dlq_all_duplicates: bool,
    /// Receives the run's source-lag samples (#733).
    lag_observer: Option<Arc<crate::lag::LagObserver>>,
    /// Store bookmarks bare instead of in the versioned envelope (#736): a
    /// cluster member that predates the envelope is still live.
    legacy_state_writes: bool,
    /// The base the run's call contexts are built from (#880).
    call_context: Option<crate::io::CallContext>,
    /// Pipeline-owned governance (#875): the DLQ stack and path selection
    /// read it; the page passes it carries are copied into the fields above.
    governance: Option<crate::governance::Governance>,
    /// Per-run row accounting (#879).
    row_accounts: Option<Arc<crate::accounting::RowAccounts>>,
}

/// Build and install the source/sink round-trip recorders for one run (#638).
///
/// Split out of `Pipeline::run` so the label derivation is unit-testable
/// without driving a whole pipeline, and so the native/columnar run paths can
/// call the same thing.
pub(crate) fn install_roundtrip_recorders(
    source: &dyn Source,
    sink: &dyn Sink,
    pipeline: &str,
    row: &str,
    meter: Option<&Arc<crate::usage::UsageMeter>>,
) -> InstalledRecorders {
    use crate::observability::{RoundtripRecorder, RoundtripSide};
    let mut src = RoundtripRecorder::new(
        RoundtripSide::Source,
        pipeline.to_string(),
        row.to_string(),
        source.connector_name(),
    );
    let mut snk = RoundtripRecorder::new(
        RoundtripSide::Sink,
        pipeline.to_string(),
        row.to_string(),
        sink.connector_name(),
    );
    if let Some(m) = meter {
        src = src.with_meter(Arc::clone(m));
        snk = snk.with_meter(Arc::clone(m));
    }
    let throttle = src.throttle_tally();
    let (src, snk) = (Arc::new(src), Arc::new(snk));
    source.set_roundtrip_recorder(Arc::clone(&src));
    sink.set_roundtrip_recorder(Arc::clone(&snk));
    InstalledRecorders {
        throttle,
        source: src,
        sink: snk,
    }
}

/// The recorders [`install_roundtrip_recorders`] handed out.
pub(crate) struct InstalledRecorders {
    pub(crate) throttle: Arc<crate::observability::ThrottleTally>,
    pub(crate) source: Arc<crate::observability::RoundtripRecorder>,
    pub(crate) sink: Arc<crate::observability::RoundtripRecorder>,
}

/// Reconcile the state store with the sink's exactly-once watermark before the
/// first page (atomic-watermark mechanism). The decision is
/// [`crate::idempotency::reconcile`], the one rule shared with the topology
/// sink nodes: the token's embedded bookmark re-anchors the source only when
/// the state is `Absent`, an envelope, or a bare bookmark the source proves is
/// not newer than the token; otherwise the state's position stays and only the
/// sequence moves up. Returns the sequence the run starts from.
///
/// A bare state (written by an at-least-once run) is then re-expressed as the
/// exactly-once envelope, holding the decided pair, before any sink write: from
/// then on a bare state under a token that is ahead can only mean
/// exactly-once -> at-least-once -> exactly-once, and the crash window of the
/// first exactly-once page finds an envelope.
#[allow(clippy::too_many_arguments)]
async fn reconcile_watermark(
    source: &dyn Source,
    sink: &dyn Sink,
    state_store: Option<&dyn StateStore>,
    key: &str,
    state_shape: crate::idempotency::StateShape,
    state_bookmark: Option<Value>,
    start_seq: u64,
    destination_static: bool,
) -> Result<u64, FaucetError> {
    let reconciled = crate::idempotency::reconcile(
        sink,
        |a, b| source.position_le(a, b),
        key,
        state_shape,
        state_bookmark,
        start_seq,
        destination_static,
    )
    .await?;
    if reconciled.token_applied
        && let Some(bm) = reconciled.bookmark.clone()
    {
        source.apply_start_bookmark(bm).await?;
    }
    if state_shape == crate::idempotency::StateShape::Bare
        && let Some(store) = state_store
    {
        store
            .put(
                key,
                &crate::idempotency::wrap_state(reconciled.bookmark.as_ref(), reconciled.seq),
            )
            .await?;
    }
    Ok(reconciled.seq)
}

/// Build and install the run's call contexts (#880) from `base`: each side gets
/// its round-trip recorder, and the source gets the run's cancel token unless
/// it drains on cancel itself. The sink never gets the token — a cancelled run
/// still flushes it.
pub(crate) fn install_call_contexts(
    source: &dyn Source,
    sink: &dyn Sink,
    base: Option<&crate::io::CallContext>,
    recorders: &InstalledRecorders,
    source_cancel: Option<&tokio_util::sync::CancellationToken>,
) {
    let base = base.cloned().unwrap_or_default();
    let mut src = base.clone().with_recorder(Arc::clone(&recorders.source));
    if let Some(token) = source_cancel {
        src = src.with_cancel(token.clone());
    }
    source.set_call_context(src);
    sink.set_call_context(base.with_recorder(Arc::clone(&recorders.sink)));
}

impl<'a, So: Source + ?Sized, Si: Sink + ?Sized> Pipeline<'a, So, Si> {
    /// Create a new pipeline from a source and a sink.
    pub fn new(source: &'a So, sink: &'a Si) -> Self {
        Self {
            source,
            sink,
            state_store: None,
            name: None,
            metric_name: None,
            destination_static: false,
            row: None,
            run_id: None,
            dlq: None,
            #[cfg(feature = "quality")]
            quality: None,
            #[cfg(feature = "contract")]
            contract: None,
            #[cfg(feature = "masking")]
            masking: None,
            adaptive: None,
            cancel: None,
            delivery: crate::idempotency::DeliveryMode::AtLeastOnce,
            resilience: None,
            schema_drift: None,
            cleanup: None,
            usage_meter: None,
            suppress_overwrite_lifecycle: false,
            batch_outcomes: None,
            allow_dlq_all_duplicates: false,
            lag_observer: None,
            legacy_state_writes: false,
            call_context: None,
            governance: None,
            row_accounts: None,
        }
    }

    /// Attach every governance pass at once (RFC 0013, #875). The page passes
    /// (masking, quality, contract, schema drift), resilience, cancellation,
    /// metering and the DLQ come from `governance`; the sink-side layers
    /// (policy, profiling, metadata, budget) must already wrap the sink this
    /// pipeline was built with — build it with
    /// [`Governance::sink_builder`](crate::governance::Governance::sink_builder),
    /// or [`run`](Self::run) refuses to start. The DLQ is governed as a
    /// destination of its own (#870).
    pub fn with_governance(mut self, governance: crate::governance::Governance) -> Self {
        #[cfg(feature = "masking")]
        {
            self.masking = governance.masking().cloned();
        }
        #[cfg(feature = "quality")]
        {
            self.quality = governance.quality().cloned();
        }
        #[cfg(feature = "contract")]
        {
            self.contract = governance.contract().cloned();
        }
        self.schema_drift = governance.schema_drift();
        self.resilience = governance.resilience().cloned();
        self.cancel = governance.cancel().cloned();
        self.usage_meter = governance.usage_meter().cloned();
        self.dlq = governance.dlq().map(|d| d.config.clone());
        self.governance = Some(governance);
        self
    }

    /// Count every row of the run into `accounts` (#879): offered, accepted,
    /// coalesced, failed to the DLQ, quarantined, dropped. Complete when
    /// [`run`](Self::run) returns, `Err` included.
    pub fn with_row_accounts(mut self, accounts: Arc<crate::accounting::RowAccounts>) -> Self {
        self.row_accounts = Some(accounts);
        self
    }

    /// The DLQ this run writes to: governed when a governance value is
    /// attached (#870), metered whenever a usage meter is.
    fn effective_dlq(&self) -> Option<DlqConfig> {
        if let Some(g) = &self.governance {
            return g.governed_dlq();
        }
        let dlq = self.dlq.as_ref()?;
        Some(match &self.usage_meter {
            Some(m) => crate::governance::govern_dlq(
                &crate::governance::DlqGovernance::new(dlq.clone()),
                Some(m),
                None,
                None,
                #[cfg(feature = "policy")]
                None,
            ),
            None => dlq.clone(),
        })
    }

    /// Suppress the overwrite begin/commit/abort lifecycle inside `run()` so an
    /// external orchestrator can drive it **once per destination across a whole
    /// fan-out group** rather than once per invocation (#552). Only meaningful
    /// with a `write_mode: overwrite` sink; a no-op otherwise. The sink still
    /// writes into its staging target (it routes there off its own config), so
    /// the orchestrator must call `begin_overwrite` before, and
    /// `commit_overwrite`/`abort_overwrite` after, all the suppressed
    /// invocations that share the destination. A suppressed run does not
    /// persist its bookmark either (it would claim delivery before the swap):
    /// the orchestrator persists each invocation's [`PipelineResult::bookmark`]
    /// after `commit_overwrite` succeeds.
    pub fn with_suppress_overwrite(mut self, suppress: bool) -> Self {
        self.suppress_overwrite_lifecycle = suppress;
        self
    }

    /// Attach a [`StateStore`] for persistent incremental-replication bookmarks.
    ///
    /// When configured, `run()` will:
    /// 1. Read any previously stored bookmark at the source's
    ///    [`state_key`](Source::state_key) and call
    ///    [`apply_start_bookmark`](Source::apply_start_bookmark) on the source
    ///    so it can resume from that point.
    /// 2. Run the fetch + write as usual.
    /// 3. Persist the new bookmark **only after** the sink confirms the
    ///    batch was written and flushed.
    ///
    /// Sources that do not return a [`state_key`](Source::state_key) are
    /// unaffected — the store is consulted only when the source opts in.
    pub fn with_state_store(mut self, store: Arc<dyn StateStore>) -> Self {
        self.state_store = Some(store);
        self
    }

    /// Set the pipeline name used in spans and metric labels.
    /// Defaults to `"unnamed"` when unset.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// The `pipeline` label value of the run's metrics when it differs from
    /// [`with_name`](Self::with_name) (a multi-tenant host labels a tenant's
    /// run `{tenant}::{name}` so equal names stay apart). Spans, logs and DLQ
    /// envelopes keep the name.
    pub fn with_metric_name(mut self, name: impl Into<String>) -> Self {
        self.metric_name = Some(name.into());
        self
    }

    /// Declare the sink destination static: its config holds no run-time tokens
    /// (`${now.*}`, `${backfill.*}`, parent fields) and no `params:`, so a legacy
    /// (pre-qualification) watermark one page ahead of the state store can only
    /// be this destination's own crash-window page. Default `false`
    /// (conservative: such a watermark then stops the run instead of being
    /// adopted).
    pub fn with_destination_static(mut self, is_static: bool) -> Self {
        self.destination_static = is_static;
        self
    }

    /// Set the matrix row id used in spans and metric labels.
    /// Defaults to `""` (Prometheus treats empty labels as absent).
    pub fn with_row(mut self, row: impl Into<String>) -> Self {
        self.row = Some(row.into());
        self
    }

    /// Set an explicit run id (UUIDv7-shaped). When unset, `Pipeline::run`
    /// generates one. Used only as a tracing span attribute — never a metric
    /// label.
    pub fn with_run_id(mut self, run_id: impl Into<String>) -> Self {
        self.run_id = Some(run_id.into());
        self
    }

    /// Attach a DLQ for per-row failure routing.
    pub fn with_dlq(mut self, dlq: DlqConfig) -> Self {
        self.dlq = Some(dlq);
        self
    }

    /// Attach a compiled quality spec. Checks run after transforms, before the
    /// sink, per page.
    #[cfg(feature = "quality")]
    pub fn with_quality(mut self, quality: Arc<crate::quality::CompiledQuality>) -> Self {
        self.quality = Some(quality);
        self
    }

    /// Attach a compiled data contract (issue #204). The pass runs after the
    /// quality pass and before the schema-drift pass, per page.
    #[cfg(feature = "contract")]
    pub fn with_contract(mut self, contract: Arc<crate::contract::CompiledContract>) -> Self {
        self.contract = Some(contract);
        self
    }

    /// Attach a compiled masking policy (issue #206). The masking pass runs
    /// per page *first* — before quality/contract/drift and every sink write —
    /// so PII never reaches a sink, the DLQ, or a lineage sample unmasked.
    #[cfg(feature = "masking")]
    pub fn with_masking(mut self, masking: Arc<crate::masking::CompiledMasking>) -> Self {
        self.masking = Some(masking);
        self
    }

    /// The [`compat`](crate::compat) features this run has, for path
    /// selection (#883).
    fn compat_features(
        &self,
        is_overwrite: bool,
        dedups_by_key: bool,
        per_row_sink: bool,
    ) -> Vec<crate::compat::Feature> {
        use crate::compat::Feature as F;
        #[allow(unused_mut)]
        let mut on: Vec<(bool, F)> = vec![
            (self.schema_drift.is_some(), F::SchemaDrift),
            (
                self.schema_drift
                    .as_ref()
                    .is_some_and(|p| p.on_drift == crate::drift::OnDrift::Fail),
                F::SchemaDriftFail,
            ),
            (
                self.schema_drift
                    .as_ref()
                    .is_some_and(|p| p.on_drift == crate::drift::OnDrift::Evolve),
                F::SchemaDriftEvolve,
            ),
            (self.adaptive.is_some(), F::Adaptive),
            (self.resilience.is_some(), F::Resilience),
            (self.cleanup.is_some(), F::Cleanup),
            (dedups_by_key, F::KeyedWrites),
            (is_overwrite, F::Overwrite),
            (
                is_overwrite && self.suppress_overwrite_lifecycle,
                F::GroupedOverwrite,
            ),
            (
                self.delivery == crate::idempotency::DeliveryMode::ExactlyOnce,
                F::ExactlyOnce,
            ),
            (
                self.dlq
                    .as_ref()
                    .is_some_and(|d| d.on_batch_error == crate::dlq::OnBatchError::Propagate),
                F::DlqPropagate,
            ),
            (
                self.dlq
                    .as_ref()
                    .is_some_and(|d| d.on_batch_error != crate::dlq::OnBatchError::Propagate),
                F::DlqAll,
            ),
            (self.dlq.is_some() && per_row_sink, F::DlqPerRowSink),
        ];
        #[cfg(feature = "quality")]
        on.push((self.quality.is_some(), F::Quality));
        #[cfg(feature = "contract")]
        on.push((self.contract.is_some(), F::Contract));
        #[cfg(feature = "masking")]
        on.push((self.masking.is_some(), F::Masking));
        #[cfg(feature = "arrow")]
        on.push((self.masking_retypes_by_value(), F::MaskingRetypesByValue));
        let mut features: Vec<F> = on.into_iter().filter(|(c, _)| *c).map(|(_, f)| f).collect();
        if let Some(g) = &self.governance {
            features.extend(g.compat_features());
        }
        features
    }

    /// This run's per-page passes, as the governance gateway reads them.
    fn governance_specs<'s>(
        &'s self,
        pipeline: &'s str,
        envelope_pipeline: &'s str,
        row: &'s str,
        run_id: &'s str,
        sink_name: &'s str,
    ) -> GovernanceSpecs<'s> {
        GovernanceSpecs {
            #[cfg(feature = "masking")]
            masking: self.masking.as_ref(),
            #[cfg(feature = "quality")]
            quality: self.quality.as_ref(),
            #[cfg(feature = "contract")]
            contract: self.contract.as_ref(),
            schema_drift: self.schema_drift.as_ref(),
            pipeline,
            envelope_pipeline,
            row,
            run_id,
            sink_name,
            has_dlq: self.dlq.is_some(),
        }
    }

    /// A masking rule that re-types values page by page would change a
    /// column's Arrow type mid-run, so such a run takes the row path.
    #[cfg(feature = "arrow")]
    fn masking_retypes_by_value(&self) -> bool {
        #[cfg(feature = "masking")]
        {
            self.masking.as_ref().is_some_and(|m| m.retypes_by_value())
        }
        #[cfg(not(feature = "masking"))]
        {
            false
        }
    }

    /// Attach an adaptive batch-size controller (opt-in). When `enabled`, the
    /// pipeline reslices each source page into sub-batches whose size the
    /// controller tunes from observed sink latency + error rate.
    pub fn with_adaptive(mut self, cfg: crate::adaptive::AdaptiveBatchConfig) -> Self {
        self.adaptive = Some(cfg);
        self
    }

    /// Attach a cancellation token. When cancelled mid-run, the streaming loop
    /// stops at the next page boundary, flushes the sink(s) so buffered output
    /// (e.g. a Parquet footer) is durable, and returns the partial result
    /// instead of leaving the file unreadable (#146 H16).
    pub fn with_cancel(mut self, cancel: tokio_util::sync::CancellationToken) -> Self {
        self.cancel = Some(cancel);
        self
    }

    /// Set the delivery guarantee. `ExactlyOnce` requires a state store, an
    /// idempotent sink (`Sink::supports_idempotent_writes`), and a
    /// deterministic-replay source — otherwise `run` returns
    /// `FaucetError::Config`.
    pub fn with_delivery(mut self, mode: crate::idempotency::DeliveryMode) -> Self {
        self.delivery = mode;
        self
    }

    /// Attach a resilience policy (retry/backoff/circuit-breaker/poison-pill).
    pub fn with_resilience(mut self, policy: crate::resilience::ResiliencePolicy) -> Self {
        self.resilience = Some(policy);
        self
    }

    /// Attach a schema-drift policy. The drift pass runs after the quality pass
    /// and before the sink write, per page.
    pub fn with_schema_drift(mut self, policy: crate::drift::SchemaDriftPolicy) -> Self {
        self.schema_drift = Some(policy);
        self
    }

    /// Attach a scoped-cleanup policy (#478). After a fully successful,
    /// uncancelled run the sink is asked to delete rows in the claimed scope
    /// that this run did not write. See [`crate::cleanup`] for why the timing
    /// matters.
    pub fn with_cleanup(mut self, policy: std::sync::Arc<crate::cleanup::CleanupPolicy>) -> Self {
        self.cleanup = Some(policy);
        self
    }

    /// Set the base of the call contexts handed to the source and sink (#880):
    /// a default attempt timeout or a deadline for every backend call. The
    /// pipeline adds the round-trip recorders and, for the source, the cancel
    /// token; connector settings still take precedence.
    pub fn with_call_context(mut self, ctx: crate::io::CallContext) -> Self {
        self.call_context = Some(ctx);
        self
    }

    /// Attach a usage meter (#704): the run's records, estimated bytes,
    /// backend round trips and cost signals accumulate there for accounting
    /// and budgets. Without one, nothing is counted beyond the metrics.
    pub fn with_usage_meter(mut self, meter: Arc<crate::usage::UsageMeter>) -> Self {
        self.usage_meter = Some(meter);
        self
    }

    /// Count every sink write's outcome — committed, partly failed into the
    /// DLQ, routed whole by `dlq_all`, or failed — into `counters` (#737). The
    /// counts are complete when [`run`](Self::run) returns, `Err` included.
    pub fn with_batch_outcomes(mut self, counters: Arc<crate::dlq::BatchOutcomeCounters>) -> Self {
        self.batch_outcomes = Some(counters);
        self
    }

    /// Accept `on_batch_error: dlq_all` on a sink that may commit part of a
    /// failed batch (#737). Without it [`run`](Self::run) refuses that
    /// combination before reading anything, because a DLQ replay would write
    /// the already-committed rows a second time.
    pub fn allow_dlq_all_duplicates(mut self, allow: bool) -> Self {
        self.allow_dlq_all_duplicates = allow;
        self
    }

    /// Receive the run's source-lag samples (#733): the source's
    /// [`lag`](crate::Source::lag) is polled on the first page, at most every
    /// [`LAG_POLL_INTERVAL`](crate::lag::LAG_POLL_INTERVAL) after, and once
    /// when the run ends; the latest lands in `observer`. The
    /// `faucet_source_lag_*` gauges are exported either way.
    pub fn with_lag_observer(mut self, observer: Arc<crate::lag::LagObserver>) -> Self {
        self.lag_observer = Some(observer);
        self
    }

    /// Store bookmarks bare instead of in the versioned envelope (#736) — for
    /// a rolling upgrade in which a process that predates the envelope still
    /// reads this state. A source whose bookmark shape is past schema 0 is
    /// then refused, because such a reader would misread it.
    pub fn with_legacy_state_writes(mut self, legacy: bool) -> Self {
        self.legacy_state_writes = legacy;
        self
    }

    /// Give the sink the source's declared column types (#955). A masking pass
    /// rewrites values between the two, so its declaration goes over
    /// reshaped. A source that fails to declare leaves the sink inferring.
    async fn hand_declared_columns(&self, source: &dyn Source, sink: &dyn Sink) {
        match source
            .declared_columns(&std::collections::HashMap::new())
            .await
        {
            Ok(Some(declared)) => {
                #[cfg(feature = "masking")]
                let declared = if self.masking.is_some() {
                    declared.reshaped()
                } else {
                    declared
                };
                sink.set_declared_columns(declared);
            }
            Ok(None) => {}
            Err(e) => tracing::warn!(
                error = %e,
                "the source could not declare its column types; a created destination \
                 takes the types inferred from the first page"
            ),
        }
    }

    /// Run the pipeline in streaming mode.
    ///
    /// 1. Loads the stored bookmark and pushes it to the source (if a state
    ///    store is configured and the source returns a `state_key`).
    /// 2. Drives [`Source::stream_pages`] with [`DEFAULT_BATCH_SIZE`],
    ///    writing each page to the sink as it arrives via
    ///    [`Sink::write_batch`].
    /// 3. Whenever a page carries `Some(bookmark)`, flushes the sink and
    ///    persists the bookmark to the state store before polling the next
    ///    page. This makes per-page CDC checkpointing automatic.
    /// 4. Flushes the sink one final time after the stream completes.
    /// 5. Returns a [`PipelineResult`] with the total count and the last
    ///    bookmark observed.
    #[allow(deprecated)] // drives the overwrite lifecycle and the watermark read through `Sink` until faucet-core 2.0 (RFC 0014)
    pub async fn run(&self) -> Result<PipelineResult, FaucetError> {
        use crate::observability::{
            DurationGuard, InstrumentedSink, InstrumentedSource, InstrumentedStateStore, Labels,
        };
        use metrics::{Label, SharedString, counter, gauge};
        use tracing::Instrument;

        // Resolve identity for this run.
        let plain_name = self.name.clone().unwrap_or_else(|| "unnamed".to_string());
        let name = self
            .metric_name
            .clone()
            .unwrap_or_else(|| plain_name.clone());
        let row = self.row.clone().unwrap_or_default();
        let run_id = self
            .run_id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
        let obs_labels = Labels::new(name.clone(), row.clone(), run_id.clone());

        // Wrap source, sink, state-store.
        let mut wrapped_source = InstrumentedSource::new(self.source, obs_labels.clone());
        let mut wrapped_sink = InstrumentedSink::new(self.sink, obs_labels.clone());
        if let Some(m) = &self.usage_meter {
            wrapped_source = wrapped_source.with_meter(Arc::clone(m));
            wrapped_sink = wrapped_sink.with_meter(Arc::clone(m));
        }
        if wrapped_sink.is_overwrite() && wrapped_source.consumes_destructively() {
            return Err(FaucetError::Config(format!(
                "write_mode: overwrite cannot read from source '{}': it removes each page from \
                 its backend once the page is written into the staging copy, and a failed or \
                 cancelled run discards staging, losing those records for good",
                wrapped_source.connector_name()
            )));
        }

        // Hand each connector a pre-labelled round-trip recorder (#638). Done
        // here because the pipeline is the only place that knows the
        // pipeline/row/connector trio every other metric carries; the
        // decorators forward it down to the connector that does the I/O. A
        // connector that never records emits nothing.
        let run_started = std::time::Instant::now();
        let recorders = install_roundtrip_recorders(
            &wrapped_source,
            &wrapped_sink,
            &name,
            &row,
            self.usage_meter.as_ref(),
        );
        let source_drains_on_cancel = self
            .cancel
            .as_ref()
            .is_some_and(|token| wrapped_source.set_cancel(token.clone()));
        install_call_contexts(
            &wrapped_source,
            &wrapped_sink,
            self.call_context.as_ref(),
            &recorders,
            self.cancel.as_ref().filter(|_| !source_drains_on_cancel),
        );
        let throttle = recorders.throttle;
        let wrapped_state_store: Option<Arc<dyn StateStore>> = self.state_store.as_ref().map(|s| {
            Arc::new(InstrumentedStateStore::new(
                Arc::clone(s),
                obs_labels.clone(),
            )) as Arc<dyn StateStore>
        });

        // Pipeline-level span. Use .instrument(span) on the inner future so
        // the span correctly enters/exits across awaits.
        let span = tracing::info_span!(
            "faucet.pipeline.run",
            pipeline = %plain_name,
            row = %row,
            run_id = %run_id,
            source = %wrapped_source.connector_name(),
            sink = %wrapped_sink.connector_name(),
        );

        // Per-pipeline metric labels (pipeline + row).
        let base_labels: Vec<Label> = vec![
            Label::new("pipeline", SharedString::from(name.clone())),
            Label::new("row", SharedString::from(row.clone())),
        ];
        let run_labels: Vec<Label> = {
            let mut v = base_labels.clone();
            v.push(Label::new(
                "source",
                SharedString::from(wrapped_source.connector_name().to_string()),
            ));
            v.push(Label::new(
                "sink",
                SharedString::from(wrapped_sink.connector_name().to_string()),
            ));
            v
        };

        // RAII guard so the in-flight gauge stays consistent even on cancellation.
        struct InFlightGuard(Vec<Label>);
        impl Drop for InFlightGuard {
            fn drop(&mut self) {
                gauge!("faucet_pipeline_in_flight", self.0.clone()).decrement(1.0);
            }
        }
        gauge!("faucet_pipeline_in_flight", base_labels.clone()).increment(1.0);
        let _in_flight = InFlightGuard(base_labels.clone());

        // Stamp the start time so dashboards can compute uptime for long-running
        // (streaming / CDC) pipelines where `*_run_duration_seconds` never fires.
        let start_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        gauge!(
            "faucet_pipeline_start_time_unix_seconds",
            base_labels.clone()
        )
        .set(start_unix);

        // Histogram timer for the whole run.
        let _run_timer =
            DurationGuard::new("faucet_pipeline_run_duration_seconds", run_labels.clone());

        let lag_poller =
            crate::lag::LagPoller::new(&wrapped_source, &name, &row, self.lag_observer.clone());

        let dlq_effective = self.effective_dlq();
        // Run inside the span.
        let result = async {
            if let Some(g) = &self.governance
                && g.has_sink_layers()
                && !g.sink_built()
            {
                return Err(FaucetError::Config(
                    "governance has sink-side passes (policy, profiling, metadata columns or a \
                     budget) but the sink was not built with Governance::sink_builder, so they \
                     would not apply"
                        .into(),
                ));
            }
            // The combinations `compat::RULES` refuses are refused again here, so
            // an embedder that skips the CLI's load-time gate cannot run one
            // (CORE-PIPE-L5). Nothing has been staged or written yet.
            // Cleanup against a sink without it keeps its own check below (the
            // policy may be inert for a source that gives no completeness signal).
            if let Some((_, _, reason)) = crate::compat::refusals(
                &self.compat_features(
                    wrapped_sink.is_overwrite(),
                    wrapped_sink.dedups_by_key(),
                    wrapped_sink.batch_atomicity() == crate::dlq::BatchAtomicity::PerRow,
                ),
                Some(&wrapped_sink.capabilities()),
            )
            .iter()
            .find(|(f, t, _)| {
                !(*f == crate::compat::Feature::Cleanup
                    && matches!(t, crate::compat::Target::Capability(_)))
            }) {
                return Err(FaucetError::Config((*reason).to_owned()));
            }
            if let Some(dlq) = &self.dlq {
                crate::dlq::check_dlq_all_policy(
                    &wrapped_sink,
                    dlq.on_batch_error,
                    self.allow_dlq_all_duplicates,
                )?;
            }
            // Bookmark resume — goes through the wrapped state store so the
            // get is instrumented too.
            let state_key = self.source.state_key();
            // A key the source used to derive differently: move its bookmark
            // to the current key (raw, before the versioned envelope layer).
            if let (Some(store), Some(key)) = (wrapped_state_store.as_ref(), state_key.as_ref()) {
                crate::state_key::adopt_legacy_keys(store.as_ref(), key, &*self.source).await?;
            }
            let codec = crate::state_version::StateCodec::for_source(
                &wrapped_source,
                self.legacy_state_writes,
            );
            if codec.legacy && codec.schema > 0 {
                return Err(crate::state_version::incompatible(
                    state_key.as_deref().unwrap_or_default(),
                    format!(
                        "a reader that predates versioned state (bare '{}' bookmarks)",
                        codec.owner
                    ),
                    format!("'{}' state schema {}", codec.owner, codec.schema),
                ));
            }
            // Every bookmark write goes into the versioned envelope (#736).
            let wrapped_state_store: Option<Arc<dyn StateStore>> =
                match (wrapped_state_store.clone(), state_key.as_ref()) {
                    (Some(store), Some(key)) => Some(Arc::new(
                        crate::state_version::VersionedStateStore::new(store, key.clone(), codec),
                    )),
                    (store, _) => store,
                };
            // A complete-read cleanup (see `crate::cleanup`) needs the source's
            // signal; without one the policy can never fire.
            let complete_read = self
                .cleanup
                .as_ref()
                .filter(|p| p.trigger == crate::cleanup::CleanupTrigger::CompleteRead)
                .and_then(|_| wrapped_source.read_completeness());
            let holding = match (&complete_read, wrapped_state_store.clone()) {
                (Some(signal), Some(store)) => Some(Arc::new(
                    crate::cleanup::HoldingStateStore::new(store, signal.clone()),
                )),
                _ => None,
            };
            let wrapped_state_store: Option<Arc<dyn StateStore>> = match &holding {
                Some(h) => Some(Arc::clone(h) as Arc<dyn StateStore>),
                None => wrapped_state_store,
            };
            let mut start_seq = 0u64;
            // What the state store held, for the exactly-once reconciliation
            // with the sink's watermark below.
            let mut state_shape = crate::idempotency::StateShape::Absent;
            let mut state_bookmark: Option<Value> = None;
            if let (Some(store), Some(key)) = (wrapped_state_store.as_ref(), state_key.as_ref()) {
                validate_state_key(key)?;
                if let Some(stored) = store.get(key).await? {
                    // Refuse state this release or source cannot read before
                    // anything is read from the source; migrate an older shape.
                    let prior =
                        crate::state_version::resolve_for_source(key, &stored, &wrapped_source)?
                            .data;
                    if self.delivery == crate::idempotency::DeliveryMode::ExactlyOnce {
                        let (shape, bookmark, seq) =
                            crate::idempotency::classify_state(Some(&prior));
                        state_shape = shape;
                        state_bookmark = bookmark.clone();
                        start_seq = seq;
                        if let Some(bm) = bookmark {
                            wrapped_source.apply_start_bookmark(bm).await?;
                        }
                    } else {
                        if crate::idempotency::is_eo_envelope(&prior) {
                            tracing::info!(
                                state_key = %key,
                                "state was written by an exactly-once run; resuming at-least-once from its bookmark"
                            );
                        }
                        if let Some(bm) = crate::idempotency::resume_bookmark(prior) {
                            wrapped_source.apply_start_bookmark(bm).await?;
                        }
                    }
                }
            }

            // Sink-anchored resume (atomic-watermark mechanism): the sink's
            // committed watermark embeds the exact stream position of the last
            // committed page. In the crash window between "sink durably
            // committed" and "state store persisted" the sink is one page
            // ahead of the state store — recover that position from the sink
            // and re-anchor the source there, so nothing is re-written *and*
            // nothing depends on the source replaying identical page
            // boundaries (which log-positional sources like Kafka cannot
            // promise). Tokens written before bookmarks were embedded parse
            // with no bookmark and fall back to the skip-on-resume path.
            // A watermark an earlier release stored under the unqualified key is
            // adopted, ignored or refused before either token read below.
            // Only the watermark mechanism reads or writes a token; a keyed-upsert
            // run (a source that cannot replay deterministically) never touches
            // the watermark table, so it never adopts either.
            if self.delivery == crate::idempotency::DeliveryMode::ExactlyOnce
                && wrapped_sink.supports_idempotent_writes()
                && wrapped_source.replay_guarantee()
                    == crate::idempotency::ReplayGuarantee::Deterministic
                && let Some(key) = state_key.as_ref()
            {
                start_seq = reconcile_watermark(
                    &wrapped_source,
                    &wrapped_sink,
                    wrapped_state_store.as_deref(),
                    key,
                    state_shape,
                    state_bookmark,
                    start_seq,
                    self.destination_static,
                )
                .await?;
            }

            if wrapped_sink.capabilities().declared_types() {
                self.hand_declared_columns(&wrapped_source, &wrapped_sink)
                    .await;
            }

            // Native byte-passthrough fast path (#633) — the cheapest mechanism
            // (no `Value` and no Arrow materialization), so it is tried first.
            // When the source can emit its wire bytes in a format the sink can
            // bulk-load directly, and nothing needs `Value` access, stream the
            // bytes straight through. Any `Value`-shaped or per-page mechanism
            // (DLQ, exactly-once, quality/contract/masking/drift, cleanup,
            // adaptive, resilience) disqualifies it and falls through below.
            {
                let source_formats = wrapped_source.native_output_formats();
                // Pipeline mechanics that live in `run_stream` and would be
                // silently skipped by the byte path (mirrors the columnar guards).
                // Keyed writes need per-row keys bytes never carry; a grouped
                // fan-out overwrite must go through the shared staging table.
                let native_mechanics_ok = !source_formats.is_empty()
                    && crate::compat::path_allowed(
                        crate::compat::WritePath::Native,
                        &self.compat_features(
                            wrapped_sink.is_overwrite(),
                            wrapped_sink.dedups_by_key(),
                            wrapped_sink.batch_atomicity() == crate::dlq::BatchAtomicity::PerRow,
                        ),
                    );
                // No record pass is configured here (the planner refuses them), hence the clearance.
                let clearance = self
                    .governance_specs(
                        &name,
                        &plain_name,
                        &row,
                        &run_id,
                        wrapped_sink.connector_name(),
                    )
                    .clearance();
                let has_governance = clearance.is_none();
                if native_mechanics_ok {
                    let sink_caps = wrapped_sink.native_load_capabilities();
                    let write_mode = if wrapped_sink.is_overwrite() {
                        crate::write_mode::WriteMode::Overwrite
                    } else {
                        crate::write_mode::WriteMode::Append
                    };
                    let plan =
                        crate::native::plan_native_transfer(&crate::native::NativePlanInputs {
                            source_formats,
                            sink_caps: &sink_caps,
                            // Transforms are enforced by the wrapper not advertising
                            // native formats; the pipeline itself holds no transforms.
                            has_transforms: false,
                            has_governance,
                            delivery: self.delivery,
                            write_mode,
                            has_dlq: self.dlq.is_some(),
                        });
                    if let (Some(plan), Some(clearance)) = (plan, clearance) {
                        let state = match (wrapped_state_store.clone(), state_key.clone()) {
                            (Some(store), Some(key)) => Some((store, key)),
                            _ => None,
                        };
                        // Same scope derivation as the `Value` path: the state
                        // key (empty when none) — one meaning across paths.
                        let scope = state_key.clone().unwrap_or_default();
                        return Box::pin(run_stream_native(
                            &wrapped_source,
                            &wrapped_sink,
                            plan,
                            clearance,
                            write_mode,
                            state,
                            scope,
                            self.cancel.clone(),
                            (&name, &row, &run_id),
                            crate::dlq::BatchOutcomeSink::new(
                                &name,
                                &row,
                                wrapped_sink.connector_name(),
                                self.batch_outcomes.clone(),
                            ),
                            self.row_accounts.clone(),
                        ))
                        .await;
                    }
                }
            }

            // Columnar (Arrow) fast path — feature `arrow`, RFC 0002 / #375.
            // When both the source and sink speak Arrow *and* no `Value`-shaped
            // stage needs to observe the records, drive the columnar loop and
            // skip `Value` materialization entirely. Governance runs inside the
            // columnar loop; a feature that needs per-row outcomes (a DLQ in
            // front of a per-row sink, `dlq_all`, exactly-once, adaptive,
            // resilience — see `compat::RULES`) falls through to the `Value`
            // path below. Bookmark resume above already ran, so a columnar
            // source resumes correctly.
            let ctx = std::collections::HashMap::new();
            #[cfg(feature = "arrow")]
            let scalar_rows = {
                use crate::columnar::ScalarRoute;

                let features = self.compat_features(
                    wrapped_sink.is_overwrite(),
                    wrapped_sink.dedups_by_key(),
                    wrapped_sink.batch_atomicity() == crate::dlq::BatchAtomicity::PerRow,
                );
                // A read that asked for `columnar: true` but that the pipeline
                // itself rules out says so, once per run.
                if wrapped_source.scalar_batches_requested()
                    && let Some(reason) = crate::columnar::scalar::pipeline_fallback_reason(
                        &features,
                        wrapped_sink.accepts_scalar_batches(),
                    )
                {
                    let calls =
                        crate::io::CallContext::new().with_recorder(Arc::clone(&recorders.source));
                    calls.scalar_fallback(reason.as_str());
                    crate::columnar::scalar::log_fallback_once(
                        &calls,
                        wrapped_source.connector_name(),
                        reason,
                        "the pipeline cannot take scalar batches (transforms, DLQ, governance, \
                         write mode, or a sink that does not accept them)",
                    );
                }
                let scalar = if crate::compat::scalar_batches_allowed(&features)
                    && !source_drains_on_cancel
                    && !wrapped_source.consumes_destructively()
                    && wrapped_sink.accepts_scalar_batches()
                {
                    match wrapped_source.stream_scalar_pages(&ctx, DEFAULT_BATCH_SIZE) {
                        Some(pages) => Some(
                            crate::columnar::route_scalar_pages(pages, self.cancel.as_ref()).await,
                        ),
                        None => None,
                    }
                } else {
                    None
                };
                let (batches, rows) = match scalar {
                    Some(ScalarRoute::Batches(batches)) => {
                        tracing::debug!("using scalar columnar read");
                        (Some(batches), None)
                    }

                    Some(ScalarRoute::Rows(rows)) => (None, Some(rows)),
                    None if wrapped_source.supports_columnar()
                        && wrapped_sink.supports_columnar()
                        && crate::compat::path_allowed(
                            crate::compat::WritePath::Columnar,
                            &features,
                        ) =>
                    {
                        (
                            Some(Box::pin(futures::StreamExt::map(
                                wrapped_source.stream_batches(&ctx, DEFAULT_BATCH_SIZE),
                                |page| page.map(crate::columnar::ScalarReadPage::Batch),
                            ))
                                as crate::forward::__forward::Pages<
                                    '_,
                                    crate::columnar::ScalarReadPage,
                                >),
                            None,
                        )
                    }
                    None => (None, None),
                };
                if let Some(batches) = batches {
                    let state = match (wrapped_state_store.clone(), state_key.clone()) {
                        (Some(store), Some(key)) => Some((store, key)),
                        _ => None,
                    };
                    let sink_name = wrapped_sink.connector_name();
                    let row_accounts = self.row_accounts.clone();
                    let specs = self.governance_specs(&name, &plain_name, &row, &run_id, sink_name);
                    return Box::pin(run_stream_columnar(
                        wrapped_source.connector_name(),
                        batches,
                        &wrapped_sink,
                        state,
                        self.cancel.clone(),
                        &name,
                        &row,
                        &run_id,
                        specs,
                        dlq_effective.clone(),
                        row_accounts,
                        crate::dlq::BatchOutcomeSink::new(
                            &name,
                            &row,
                            sink_name,
                            self.batch_outcomes.clone(),
                        ),
                    ))
                    .await;
                }
                rows
            };
            #[cfg(feature = "arrow")]
            let raw_pages = scalar_rows
                .unwrap_or_else(|| wrapped_source.stream_pages(&ctx, DEFAULT_BATCH_SIZE));
            #[cfg(not(feature = "arrow"))]
            let raw_pages = wrapped_source.stream_pages(&ctx, DEFAULT_BATCH_SIZE);
            let lag_poller_ref = &lag_poller;
            let pages = Box::pin(futures::StreamExt::then(
                raw_pages,
                move |page| async move {
                    lag_poller_ref.poll(false).await;
                    page
                },
            ));

            let mut opts = RunStreamOptions::new()
                .with_name(name.clone())
                .with_row(row.clone())
                .with_run_id(run_id.clone());
            if let (Some(store), Some(key)) = (wrapped_state_store.clone(), state_key.clone()) {
                opts = opts.with_state(store, key);
            }
            if let Some(dlq) = dlq_effective.clone() {
                opts = opts.with_dlq(dlq);
            }
            #[cfg(feature = "quality")]
            if let Some(q) = self.quality.clone() {
                opts = opts.with_quality(q);
            }
            #[cfg(feature = "contract")]
            if let Some(c) = self.contract.clone() {
                opts = opts.with_contract(c);
            }
            #[cfg(feature = "masking")]
            if let Some(m) = self.masking.clone() {
                opts = opts.with_masking(m);
            }
            if let Some(ad) = self.adaptive.clone() {
                opts = opts.with_adaptive(ad);
            }
            if let Some(cancel) = self.cancel.clone() {
                opts = opts.with_cancel(cancel);
            }
            if let Some(policy) = self.resilience.clone() {
                opts = opts.with_resilience(policy);
            }
            if let Some(p) = self.schema_drift {
                opts = opts.with_schema_drift(p);
            }
            opts = opts
                .with_delivery(self.delivery)
                .with_start_seq(start_seq)
                .with_replay_guarantee(wrapped_source.replay_guarantee());

            // ── Scoped cleanup (#478) ────────────────────────────────────
            // The tracker wraps the sink so the written-key set is recorded by
            // the thing doing the writing, rather than by threading a second
            // concern through the page loop. It also keeps the policy off
            // `RunStreamOptions`, whose shape is public API.
            //
            // The delete fires here, after `run_stream` returns Ok, and only
            // when the run was not cancelled: a cancelled run read a partial set
            // of the scope, so "delete what I didn't see" would remove rows that
            // simply had not arrived yet.
            // ── Overwrite lifecycle (#492) ───────────────────────────────
            // Stage before the first write, swap only after a fully successful
            // uncancelled run, and abort (best-effort) otherwise — so a mid-run
            // failure or cancel never destroys the existing destination.
            // #552: when the lifecycle is suppressed, an external orchestrator
            // (the CLI executor) owns begin/commit/abort across the fan-out
            // group, so a per-invocation begin here would re-create (wipe) the
            // shared staging table each parent — the silent data-loss bug.
            let extras = StreamExtras {
                batch_outcomes: self.batch_outcomes.clone(),
                source_drains_on_cancel,
                row_accounts: self.row_accounts.clone(),
                envelope_pipeline: Some(plain_name.clone()),
            };
            let cleanup = self
                .cleanup
                .clone()
                .filter(|p| {
                    p.trigger != crate::cleanup::CleanupTrigger::CompleteRead
                        || complete_read.is_some()
                })
                .map(
                    |p| match complete_read.as_ref().and_then(|s| s.max_keys()) {
                        // The source's own ceiling (its config) wins for a complete read.
                        Some(max) if p.trigger == crate::cleanup::CleanupTrigger::CompleteRead => {
                            let mut p = (*p).clone();
                            p.max_keys = max;
                            Arc::new(p)
                        }
                        _ => p,
                    },
                );
            if cleanup.is_some() && !wrapped_sink.supports_cleanup() {
                return Err(FaucetError::Config(format!(
                    "cleanup is configured but sink '{}' does not support scoped cleanup",
                    wrapped_sink.connector_name()
                )));
            }
            let overwriting = wrapped_sink.is_overwrite() && !self.suppress_overwrite_lifecycle;
            if overwriting {
                wrapped_sink.begin_overwrite().await?;
            }

            let run_result = match cleanup {
                None => Box::pin(run_stream_with(pages, &wrapped_sink, opts, extras)).await,
                Some(policy) => {
                    let mut tracker = crate::cleanup::CleanupTracker::new(&wrapped_sink, &policy);
                    if let Some(signal) = complete_read.clone() {
                        tracker = tracker.gated_by(signal);
                    }
                    let result = Box::pin(run_stream_with(pages, &tracker, opts, extras)).await;
                    let read_state = complete_read.as_ref().map(|s| s.state());
                    match result {
                        Ok(r) => {
                            let cancelled = self.cancel.as_ref().is_some_and(|c| c.is_cancelled());
                            if cancelled {
                                tracing::warn!(
                                    "scoped cleanup skipped: the run was cancelled, so the \
                                     set of written keys is incomplete and a delete would \
                                     remove rows that were never read"
                                );
                                crate::observability::cleanup_run(&name, &row, "skipped_cancelled");
                            } else if read_state
                                .is_some_and(|s| s != crate::cleanup::ReadState::Complete)
                            {
                                if read_state == Some(crate::cleanup::ReadState::Reading) {
                                    tracing::warn!(
                                        "complete-read cleanup skipped: the run ended before the \
                                         source finished reading its whole dataset; its position \
                                         was not saved, so the next run reads it again"
                                    );
                                    crate::observability::cleanup_run(
                                        &name,
                                        &row,
                                        "skipped_incomplete",
                                    );
                                }
                            } else {
                                let tracked = tracker.tracked();
                                match tracker.finish(&policy).await {
                                    Ok(deleted) => {
                                        crate::observability::cleanup_deleted(
                                            &name,
                                            &row,
                                            wrapped_sink.connector_name(),
                                            deleted,
                                        );
                                        crate::observability::cleanup_run(&name, &row, "applied");
                                        if let Some(h) = &holding {
                                            h.release().await?;
                                        }
                                        tracing::info!(
                                            deleted,
                                            kept = tracked,
                                            "scoped cleanup complete: deleted destination rows \
                                             in the claimed scope that this run did not write"
                                        );
                                    }
                                    Err(e) => {
                                        let overflowed = tracker.overflowed();
                                        let outcome = if overflowed {
                                            "refused_overflow"
                                        } else {
                                            "failed"
                                        };
                                        crate::observability::cleanup_run(&name, &row, outcome);
                                        if overflowed && let Some(h) = &holding {
                                            // Keeping the position back would make
                                            // every later run read the whole dataset
                                            // again and overflow the same way. Save
                                            // it, skip the delete, and fail this run
                                            // once with the way out.
                                            h.release().await?;
                                            return Err(complete_read_overflow_error(
                                                policy.max_keys,
                                            ));
                                        }
                                        return Err(e);
                                    }
                                }
                            }
                            Ok(r)
                        }
                        Err(e) => Err(e),
                    }
                }
            };

            // Finalize the overwrite: swap staging → destination only on a
            // fully successful uncancelled run; otherwise discard staging and
            // leave the prior destination exactly as it was.
            if overwriting {
                let cancelled = self.cancel.as_ref().is_some_and(|c| c.is_cancelled());
                match &run_result {
                    Ok(_) if !cancelled => {
                        if let Err(e) = wrapped_sink.commit_overwrite().await {
                            // A failed swap leaves the staging copy behind:
                            // discard it now rather than leaving it to the
                            // abandoned-staging sweep (CORE-PIPE-L6). The commit
                            // error is the one returned. A commit whose outcome
                            // is unknown (a timeout, a cut connection) may still
                            // land, so its staging is left for the sweep that the
                            // next run's begin does: dropping it now could race
                            // the swap that is still in flight.
                            let outcome_unknown = matches!(
                                e,
                                FaucetError::Timeout { .. }
                                    | FaucetError::OutcomeUnknown { .. }
                                    | FaucetError::Cancelled { .. }
                            );
                            if outcome_unknown {
                                tracing::warn!(
                                    error = %e,
                                    "overwrite commit failed with an unknown outcome; the \
                                     staging copy is left for the next run to recover"
                                );
                            } else if let Err(abort) = wrapped_sink.abort_overwrite().await {
                                tracing::warn!(
                                    error = %abort,
                                    "failed to discard overwrite staging after a failed commit; \
                                     the destination is unchanged"
                                );
                            }
                            return Err(e);
                        }
                        if let Some(accounts) = self.row_accounts.as_deref() {
                            accounts.confirm();
                        }

                        // The swap succeeded, so the run's data is finally
                        // visible — only now may its bookmark become durable.
                        // `run_stream` deliberately held it back (#652): had it
                        // persisted per page, a commit that failed or aborted
                        // would leave the destination untouched while the state
                        // store claimed delivery, and the next incremental run
                        // would resume past rows the refresh never wrote.
                        if let (Some(store), Some(key), Ok(res)) = (
                            wrapped_state_store.as_ref(),
                            state_key.as_ref(),
                            &run_result,
                        ) && let Some(bm) = res.bookmark.as_ref()
                        {
                            store.put(key, bm).await?;
                        }
                        if let Ok(res) = &run_result
                            && let Some(bm) = res.bookmark.as_ref()
                        {
                            crate::observability::update_bookmark_lag(bm, &obs_labels);
                        }
                    }
                    _ => {
                        if let Err(e) = wrapped_sink.abort_overwrite().await {
                            tracing::warn!(
                                error = %e,
                                "failed to discard overwrite staging after an unsuccessful \
                                 or cancelled run; the destination is unchanged"
                            );
                        }
                    }
                }
            }
            run_result
        };
        let non_finite = crate::fidelity::NonFiniteCounter::new();
        let result = non_finite.scope(result.instrument(span)).await;
        settle_non_finite(&non_finite, self.row_accounts.as_deref(), &name, &row);
        // #753: finalize only a fully successful, uncancelled run, whichever
        // transfer path it took — a failed or cancelled run keeps the previous
        // output intact.
        let result = match result {
            Ok(r) if !self.cancel.as_ref().is_some_and(|c| c.is_cancelled()) => {
                wrapped_sink.complete_run().await.map(|()| r)
            }
            other => other,
        };
        if result.is_ok() {
            lag_poller.poll(true).await;
        }
        if let Some(msg) = crate::observability::throttle_warning(
            throttle.throttled(),
            throttle.wait(),
            run_started.elapsed(),
        ) {
            tracing::warn!(pipeline = %plain_name, row = %row, "{msg}");
        }

        // Final run-counter increment. On error, also attach a `kind` label
        // (matching the FaucetError variant) so dashboards can break out failed
        // runs by error type without spelunking the *_errors_total surfaces.
        let status = if result.is_ok() { "ok" } else { "err" };
        let mut final_labels = run_labels;
        final_labels.push(Label::new("status", SharedString::const_str(status)));
        if let Err(ref e) = result {
            final_labels.push(Label::new(
                "kind",
                SharedString::const_str(crate::observability::decorator::error_kind(e)),
            ));
        }
        counter!("faucet_pipeline_runs_total", final_labels).increment(1);

        result
    }
}

/// The governance pass that quarantined most of a page's envelopes, read from
/// each envelope's `reason`; ties go to the earlier pass in `ALL` order.
fn dominant_governance_reason(envelopes: &[Value]) -> crate::dlq::DlqReason {
    let candidates = [
        crate::dlq::DlqReason::Quality,
        crate::dlq::DlqReason::Contract,
        crate::dlq::DlqReason::SchemaDrift,
    ];
    let mut counts = [0usize; 3];
    for env in envelopes {
        let reason = env.get("reason").and_then(Value::as_str);
        if let Some(i) = candidates.iter().position(|c| Some(c.as_str()) == reason) {
            counts[i] += 1;
        }
    }
    let best = (0..candidates.len())
        .rev()
        .max_by_key(|&i| counts[i])
        .unwrap_or(0);
    candidates[best]
}

/// Fold the run's non-finite count (values with no JSON rendering written as
/// `null`, #885) into the row accounts and the metric, and say so once.
fn settle_non_finite(
    counter: &crate::fidelity::NonFiniteCounter,
    accounts: Option<&crate::accounting::RowAccounts>,
    pipeline: &str,
    row: &str,
) {
    let n = counter.count();
    if n == 0 {
        return;
    }
    if let Some(a) = accounts {
        a.add_non_finite(n);
    }
    metrics::counter!(
        "faucet_fidelity_non_finite_total",
        "pipeline" => pipeline.to_string(),
        "row" => row.to_string()
    )
    .increment(n);
    tracing::warn!(
        pipeline = %pipeline,
        row = %row,
        non_finite = n,
        "{n} NaN or infinite value(s) have no JSON representation and were written as null"
    );
}

/// Columnar (Arrow) fast path, driven by [`Pipeline::run`] when both the source
/// and sink advertise `supports_columnar()` and no `Value`-shaped stage is
/// configured (feature `arrow`, RFC 0002 / #375).
///
/// Checkpoints through the same core as the `Value` path —
/// `write_batch_columnar` → sink flush → DLQ flush → persist bookmark
/// ([ADR 0002](https://github.com/faucet-hq/faucet-stream/blob/main/docs/adr/0002-checkpoint-ordering.md)),
/// flushing both sinks on an error exit —
/// with cooperative, flush-completing cancellation at the page boundary
/// ([ADR 0011](https://github.com/faucet-hq/faucet-stream/blob/main/docs/adr/0011-cooperative-cancellation.md)).
/// Emits the source/sink record counters; the richer per-page histograms of the
/// `Value` path are not layered on this loop yet.
#[cfg(feature = "arrow")]
#[allow(clippy::too_many_arguments)]
async fn run_stream_columnar<Si>(
    source_name: &str,
    mut batches: crate::forward::__forward::Pages<'_, crate::columnar::ScalarReadPage>,
    sink: &Si,
    state: Option<(Arc<dyn StateStore>, String)>,
    cancel: Option<tokio_util::sync::CancellationToken>,
    pipeline: &str,
    row: &str,
    run_id: &str,
    specs: GovernanceSpecs<'_>,
    dlq: Option<crate::dlq::DlqConfig>,
    row_accounts: Option<Arc<crate::accounting::RowAccounts>>,
    outcomes: crate::dlq::BatchOutcomeSink,
) -> Result<PipelineResult, FaucetError>
where
    Si: Sink + ?Sized,
{
    use futures::StreamExt;
    use metrics::{Label, SharedString, counter};

    let labels = |connector: &str| -> Vec<Label> {
        vec![
            Label::new("pipeline", SharedString::from(pipeline.to_string())),
            Label::new("row", SharedString::from(row.to_string())),
            Label::new("connector", SharedString::from(connector.to_string())),
        ]
    };
    let src_labels = labels(source_name);
    let sink_labels = labels(sink.connector_name());
    let dlq_labels = dlq.as_ref().map(|cfg| {
        let mut labels = sink_labels.clone();
        labels.push(Label::new(
            "dlq_connector",
            cfg.sink.connector_name().to_owned(),
        ));
        labels
    });
    let ck = crate::checkpoint::Checkpointer::new(
        sink,
        dlq.as_ref().map(|d| &d.sink),
        state
            .as_ref()
            .map(|(store, key)| (store.as_ref(), key.as_str())),
        crate::checkpoint::Hold::None,
        (pipeline, row, run_id),
    )
    .with_row_accounts(row_accounts.as_deref());

    let mut records_written = 0usize;
    let mut last_bookmark: Option<Value> = None;
    let mut gov_state = GovernanceState::default();
    let mut dlq_stats = crate::dlq::DlqStats::default();
    // Top-level columns a name-based masking rule turns into strings; sticky
    // for the run. Rules that re-type by value never reach this loop.
    #[cfg_attr(not(feature = "masking"), allow(unused_mut))]
    let mut widened: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut cancelled = false;

    let body: Result<(), FaucetError> = async {
        loop {
            // Cooperative cancellation: race the next batch against the token so a
            // cancel stops at the boundary and still flushes (ADR 0011).
            let page = match &cancel {
                Some(token) => {
                    tokio::select! {
                        biased;
                        _ = token.cancelled() => {
                            cancelled = true;
                            break;
                        }
                        p = batches.next() => p,
                    }
                }
                None => batches.next().await,
            };
            let Some(page) = page else { break };
            let page = match page? {
                crate::columnar::ScalarReadPage::Batch(page) => page,
                // A source that demoted a scalar read after its first batch:
                // the rows page goes through the sink's own row entry, so the
                // writer's checks, errors and metrics are the row path's
                // (#1191). Source records, pages and sink counters of a rows
                // page are counted by the instrumented decorators, so the loop
                // counts none of them.
                crate::columnar::ScalarReadPage::Rows(rows_page) => {
                    let clearance = specs.clearance();
                    if dlq.is_some() || clearance.is_none() {
                        return Err(FaucetError::Config(
                            "a scalar columnar read cannot run with a governance pass or a DLQ \
                             configured"
                                .into(),
                        ));
                    }
                    let offered = rows_page.records.len();
                    let governed = crate::governance::GovernedPage::passthrough(
                        rows_page.records,
                        clearance.as_ref(),
                    )?;
                    let mut account = crate::accounting::PageAccount::new(offered);
                    if offered > 0 {
                        let report = outcomes.observe(gate::reported(sink, &governed).await)?;
                        records_written += report.accepted;
                        account.add_report(report);
                    }
                    account.settle(
                        row_accounts.as_deref(),
                        (pipeline, row, sink.connector_name()),
                    )?;
                    if let Some(bm) = rows_page.bookmark {
                        ck.page(&bm, crate::checkpoint::Stored::Bare).await?;
                        last_bookmark = Some(bm);
                    }
                    continue;
                }
            };
            let rows = page.num_rows();
            counter!("faucet_source_records_total", src_labels.clone()).increment(rows as u64);

            // Governance on the columnar path (#636): the same `apply_governance`
            // the `Value` loop runs; quarantined rows go to the DLQ, flushed at
            // each checkpoint.
            //
            // The batch is materialized to `Value` only when a policy is actually
            // configured; with none, the batch goes to the sink untouched and the
            // run stays pure-columnar end to end.
            // A quarantine abort (budget exceeded) is raised only after this page's
            // envelopes are durable and the bookmark has advanced — the same
            // deferral the `Value` path uses, so quarantined rows are never dropped
            // on the way out (#146 M4).
            let mut deferred: Option<FaucetError> = None;
            let mut account = crate::accounting::PageAccount::new(rows);
            let clearance = specs.clearance();
            let batch = if clearance.is_none() && rows > 0 {
                let records = crate::stage::run_blocking(page.batch.num_rows() >= 2048, || {
                    crate::columnar::record_batch_to_values(&page.batch)
                })?;
                let schema = page.batch.schema();
                #[cfg(feature = "masking")]
                if let Some(m) = specs.masking {
                    widened.extend(crate::columnar::masked_string_columns(&schema, &records, m));
                }
                let gov = apply_governance(records, &specs, &mut gov_state, sink).await?;
                if let Some(e) = gov.deferred_abort {
                    if let Some(dlq_cfg) = dlq.as_ref() {
                        abort_with_envelopes(dlq_cfg, &gov.envelopes, &mut dlq_stats).await?;
                    }
                    return Err(e);
                }

                if !gov.envelopes.is_empty() {
                    let (dlq_cfg, metric_labels) =
                        dlq.as_ref().zip(dlq_labels.as_ref()).ok_or_else(|| {
                            // Unreachable: a quarantining policy without a DLQ is
                            // rejected at run start. Fail loudly rather than drop rows.
                            FaucetError::Config(
                                "governance quarantined records but no DLQ sink is configured"
                                    .into(),
                            )
                        })?;
                    let page_failures = gov.envelopes.len();
                    // Budgets are shared across the run, exactly as on the `Value`
                    // path; the overshoot is written rather than dropped, because
                    // losing the rows is strictly worse than exceeding the budget.
                    if deferred.is_none()
                        && let Some(limit) = dlq_cfg.max_failures_per_page
                        && page_failures > limit
                    {
                        let mut labels = sink_labels.clone();
                        labels.push(Label::new("scope", "per_page"));
                        counter!("faucet_sink_dlq_budget_exceeded_total", labels).increment(1);
                        deferred = Some(FaucetError::Sink(format!(
                            "DLQ per-page budget exceeded: {page_failures} > {limit}"
                        )));
                    }
                    let new_total = dlq_stats.records_dlq + page_failures;
                    if deferred.is_none()
                        && let Some(limit) = dlq_cfg.max_failures_total
                        && new_total > limit
                    {
                        let mut labels = sink_labels.clone();
                        labels.push(Label::new("scope", "total"));
                        counter!("faucet_sink_dlq_budget_exceeded_total", labels).increment(1);
                        deferred = Some(FaucetError::Sink(format!(
                            "DLQ total budget exceeded: {new_total} > {limit}"
                        )));
                    }
                    let _timer = crate::observability::DurationGuard::new(
                        "faucet_sink_dlq_write_duration_seconds",
                        metric_labels.clone(),
                    );
                    gate::dlq(dlq_cfg.sink.as_ref(), &gov.envelopes)
                        .await
                        .map_err(|e| {
                            let mut labels = metric_labels.clone();
                            labels.push(Label::new(
                                "kind",
                                crate::observability::decorator::error_kind(&e),
                            ));
                            counter!("faucet_sink_dlq_errors_total", labels).increment(1);
                            dlq_write_error("DLQ write failed", e)
                        })?;
                    counter!("faucet_sink_dlq_records_total", metric_labels.clone())
                        .increment(page_failures as u64);
                    let mut page_labels = metric_labels.clone();
                    page_labels.push(Label::new(
                        "reason",
                        dominant_governance_reason(gov.envelopes.envelopes()).as_str(),
                    ));
                    counter!("faucet_sink_dlq_pages_total", page_labels).increment(1);
                    account.quarantined += page_failures;
                    dlq_stats.records_dlq += page_failures;
                    dlq_stats.pages_with_failures += 1;
                }

                // Re-encode against the *incoming* schema so a pass that only
                // removes rows cannot silently re-type a column via inference —
                // except the columns masking rewrote into strings, which are
                // widened to Utf8.
                let schema = crate::columnar::project_out(&schema, &gov.ignored_fields);
                let schema = crate::columnar::widen_to_utf8(&schema, &widened);
                crate::stage::run_blocking(gov.records.len() >= 2048, || {
                    crate::governance::GovernedBatch::encode(&gov.records, schema)
                })?
            } else {
                crate::governance::GovernedBatch::passthrough(page.batch, clearance.as_ref())?
            };
            let rows = batch.num_rows();

            if rows > 0 {
                let n = outcomes.observe(gate::columnar(sink, &batch).await)?;
                records_written += n;
                account.accepted += n;
                counter!("faucet_sink_records_total", sink_labels.clone()).increment(n as u64);
                counter!("faucet_sink_writes_total", sink_labels.clone()).increment(1);
            }
            account.settle(
                row_accounts.as_deref(),
                (pipeline, row, sink.connector_name()),
            )?;

            // Checkpoint: sink flush, DLQ flush, then the bookmark (ADR 0002) —
            // the state store is always at or behind both sinks.
            if let Some(bm) = page.bookmark {
                ck.page(&bm, crate::checkpoint::Stored::Bare).await?;
                last_bookmark = Some(bm);
            }

            // Now the page is fully durable — envelopes written, bookmark advanced
            // — so a deferred drift/budget abort can stop the run without
            // stranding anything.
            if let Some(e) = deferred {
                return Err(e);
            }
        }
        Ok(())
    }
    .await;

    if let Err(e) = body {
        return Err(ck.unwind(e).await);
    }
    ck.finish(cancelled).await?;
    Ok(PipelineResult {
        records_written,
        bookmark: last_bookmark,
        dlq: dlq.is_some().then_some(dlq_stats),
    })
}

/// Drive the **native byte-passthrough** fast path (#633): stream the source's
/// wire bytes via [`Source::stream_native`] and hand each batch to the sink's
/// [`Sink::load_native`], never materializing `Value` or Arrow. Selected in
/// [`Pipeline::run`] when [`plan_native_transfer`](crate::native::plan_native_transfer)
/// finds a qualifying mechanism.
///
/// Checkpoint ordering mirrors [`run_stream_columnar`] and the `Value` path
/// (flush → persist bookmark, ADR 0002; cooperative cancel at the batch
/// boundary, ADR 0011).
///
/// **Overwrite keeps the #492 atomicity guarantee.** The `Value`-based staging
/// swap cannot apply here — `load_native` carries bytes, not `Value` rows — so
/// the mechanism itself must be all-or-nothing: batches accumulate in the
/// sink's load session (truncate semantics keyed off
/// [`NativeLoadContext::first_batch`](crate::native::NativeLoadContext::first_batch))
/// and the session is finalized by exactly **one** terminal `flush`, issued
/// only after the stream completed successfully. Under overwrite this loop
/// therefore never flushes mid-run (a mid-run flush would commit the
/// truncate-load and turn the full refresh into truncate + partial appends),
/// holds any bookmark until after the terminal flush, and on cancellation or
/// error returns **without flushing** — nothing was finalized, so the prior
/// destination is untouched, matching the value path's `abort_overwrite`.
/// A sink whose native mechanism cannot satisfy "nothing is visible until the
/// terminal flush" must omit `Overwrite` from its capability `write_modes`.
#[allow(clippy::too_many_arguments)]
async fn run_stream_native<S, Si>(
    source: &S,
    sink: &Si,
    plan: crate::native::NativePlan,
    clearance: crate::governance::Clearance,
    write_mode: crate::write_mode::WriteMode,
    state: Option<(Arc<dyn StateStore>, String)>,
    scope: String,
    cancel: Option<tokio_util::sync::CancellationToken>,
    (pipeline, row, run_id): (&str, &str, &str),
    outcomes: crate::dlq::BatchOutcomeSink,
    row_accounts: Option<Arc<crate::accounting::RowAccounts>>,
) -> Result<PipelineResult, FaucetError>
where
    S: crate::Source + ?Sized,
    Si: Sink + ?Sized,
{
    use futures::StreamExt;
    use metrics::{Label, SharedString, counter};

    let labels = |connector: &str| -> Vec<Label> {
        vec![
            Label::new("pipeline", SharedString::from(pipeline.to_string())),
            Label::new("row", SharedString::from(row.to_string())),
            Label::new("connector", SharedString::from(connector.to_string())),
        ]
    };
    let src_labels = labels(source.connector_name());
    let sink_labels = labels(sink.connector_name());
    let overwrite = write_mode == crate::write_mode::WriteMode::Overwrite;
    let ck = crate::checkpoint::Checkpointer::new(
        sink,
        None,
        state
            .as_ref()
            .map(|(store, key)| (store.as_ref(), key.as_str())),
        if overwrite {
            crate::checkpoint::Hold::Overwrite
        } else {
            crate::checkpoint::Hold::None
        },
        (pipeline, row, run_id),
    )
    .with_row_accounts(row_accounts.as_deref())
    .without_unwind_sink_flush();

    tracing::info!(
        pipeline = %pipeline,
        row = %row,
        format = plan.format.as_str(),
        mechanism = plan.mechanism,
        "native byte-passthrough fast path selected"
    );
    let ctx = std::collections::HashMap::new();
    let mut batches = source.stream_native(&ctx, plan.format, DEFAULT_BATCH_SIZE);
    let mut records_written = 0usize;
    let mut last_bookmark: Option<Value> = None;
    // Under overwrite, bookmarks are held until the terminal flush — persisting
    // one before the load is finalized would let a resume skip past records
    // the (re-)truncate then wipes.
    let mut pending_bookmark: Option<Value> = None;
    let mut first_batch = true;
    let mut cancelled = false;
    let mut warned_unchecked = false;

    let body: Result<(), FaucetError> = async {
        loop {
            let next = match &cancel {
                Some(token) => {
                    tokio::select! {
                        biased;
                        _ = token.cancelled() => { cancelled = true; break },
                        p = batches.next() => p,
                    }
                }
                None => batches.next().await,
            };
            let Some(batch) = next else { break };
            let batch = batch?;
            if let Some(n) = batch.records {
                counter!("faucet_source_records_total", src_labels.clone()).increment(n);
            }
            let bookmark = batch.bookmark.clone();
            let load_ctx = crate::native::NativeLoadContext {
                write_mode,
                first_batch,
            };
            let offered = batch.records;
            let batch = crate::governance::GovernedNative::passthrough(batch, &clearance);
            let n = outcomes.observe(gate::native(sink, batch, &scope, load_ctx).await)?;
            first_batch = first_batch && overwrite && n == 0;
            // Every batch folds into the run's row accounts like the other paths;
            // a batch with no source count is credited as offered = loaded.
            let mut page = crate::accounting::PageAccount::new(offered.map_or(n, |o| o as usize));
            page.accepted = n;
            page.settle(
                row_accounts.as_deref(),
                (pipeline, row, sink.connector_name()),
            )?;
            match offered {
                Some(_) => {}
                None if !warned_unchecked => {
                    warned_unchecked = true;
                    tracing::warn!(
                        pipeline,
                        row,
                        connector = sink.connector_name(),
                        "native load: the source does not report a row count, so rows loaded \
                     cannot be checked against rows offered on this path"
                    );
                }
                None => {}
            }
            records_written += n;
            counter!("faucet_sink_records_total", sink_labels.clone()).increment(n as u64);
            counter!("faucet_sink_writes_total", sink_labels.clone()).increment(1);

            // Checkpoint: flush then persist the bookmark (ADR 0002).
            if let Some(bm) = bookmark {
                if overwrite {
                    pending_bookmark = Some(bm);
                } else {
                    ck.page(&bm, crate::checkpoint::Stored::Bare).await?;
                    last_bookmark = Some(bm);
                }
            }
        }
        Ok(())
    }
    .await;

    // An error exit leaves the load session unfinished: it can hold a partly
    // fed object, and the bookmark has not advanced past it.
    if let Err(e) = body {
        return Err(ck.unwind(e).await);
    }
    if overwrite && (cancelled || cancel.as_ref().is_some_and(|token| token.is_cancelled())) {
        // Nothing was finalized — the prior destination is untouched (the
        // native analogue of the value path's `abort_overwrite`). Report the
        // partial count with no bookmark; the caller classifies the run.
        return Ok(PipelineResult {
            records_written,
            bookmark: None,
            dlq: None,
        });
    }
    // Terminal flush: end-of-stream (or cancel under append, where committing
    // the partial batch is at-least-once-safe). For overwrite this is the
    // single point where the destination becomes visible.
    ck.finish(cancelled).await?;
    if overwrite && let Some(accounts) = row_accounts.as_deref() {
        accounts.confirm();
    }
    if let Some(bm) = pending_bookmark {
        ck.persist(&bm).await?;
        last_bookmark = Some(bm);
    }

    Ok(PipelineResult {
        records_written,
        bookmark: last_bookmark,
        dlq: None,
    })
}

/// Run a streaming pipeline, writing each [`StreamPage`] to the sink as it
/// arrives and persisting bookmarks per page.
///
/// This keeps memory usage bounded — only one page of records is held at a
/// time. The stream comes from [`Source::stream_pages`] (or any
/// `Stream<Item = Result<StreamPage, FaucetError>>` a caller assembles
/// directly).
///
/// Bookmark semantics: whenever a page carries `Some(bookmark)`, the sink is
/// flushed and the bookmark is persisted (when `state_store` and `state_key`
/// are both `Some`) before the next page is polled. Sources that only know
/// their bookmark after seeing every record emit `Some` on the final page;
/// CDC-style sources emit `Some` per committed transaction and get
/// per-transaction durability automatically.
///
/// Exception: when the sink [`is_overwrite`](Sink::is_overwrite), no bookmark
/// is persisted here, because the destination only becomes visible at the
/// staging swap. `run_stream` neither begins nor commits that swap: the caller
/// calls [`Sink::begin_overwrite`] before, [`Sink::commit_overwrite`] after a
/// successful return, and only then persists [`PipelineResult::bookmark`]
/// itself. [`Pipeline::run`] does all of this.
///
/// Returns the cumulative [`PipelineResult`] — `records_written` is the sum
/// across all pages and `bookmark` is the last per-page bookmark observed.
pub async fn run_stream<S, Si>(
    pages: S,
    sink: &Si,
    options: RunStreamOptions,
) -> Result<PipelineResult, FaucetError>
where
    S: Stream<Item = Result<StreamPage, FaucetError>> + Unpin,
    Si: Sink + ?Sized,
{
    run_stream_with(pages, sink, options, StreamExtras::default()).await
}

/// What [`Pipeline::run`] hands [`run_stream`] beyond the public
/// [`RunStreamOptions`], whose shape is frozen public API.
#[derive(Default)]
pub(crate) struct StreamExtras {
    pub(crate) batch_outcomes: Option<Arc<crate::dlq::BatchOutcomeCounters>>,
    /// The source answered [`Source::set_cancel`] with `true`: on cancel it
    /// yields what it buffered and ends, so the loop keeps polling to the end.
    pub(crate) source_drains_on_cancel: bool,
    /// Per-run row accounting (#879).
    pub(crate) row_accounts: Option<Arc<crate::accounting::RowAccounts>>,
    /// The pipeline name DLQ envelopes carry when the metric labels use
    /// another (see [`Pipeline::with_metric_name`]).
    pub(crate) envelope_pipeline: Option<String>,
}

#[allow(deprecated)] // drives the 1.x lifecycle hook until faucet-core 2.0 (RFC 0014)
pub(crate) async fn run_stream_with<S, Si>(
    mut pages: S,
    sink: &Si,
    options: RunStreamOptions,
    extras: StreamExtras,
) -> Result<PipelineResult, FaucetError>
where
    S: Stream<Item = Result<StreamPage, FaucetError>> + Unpin,
    Si: Sink + ?Sized,
{
    use crate::dlq::{BatchOutcome, DlqReason, DlqStats, OnBatchError, build_envelope};

    let state_store = options.state_store.clone();
    let state_key = options.state_key.clone();
    let pipeline_name = options.pipeline_name.unwrap_or_else(|| "unnamed".into());
    let envelope_pipeline = extras
        .envelope_pipeline
        .clone()
        .unwrap_or_else(|| pipeline_name.clone());
    let row = options.row.unwrap_or_default();
    let run_id = options.run_id.unwrap_or_default();
    let dlq = options.dlq.clone();
    let cancel = options.cancel.clone();
    let source_drains = extras.source_drains_on_cancel;
    let row_accounts = extras.row_accounts.clone();

    #[cfg(feature = "quality")]
    let quality = options.quality.clone();

    // Fail fast: quarantine requires a DLQ sink.
    #[cfg(feature = "quality")]
    if let Some(q) = quality.as_ref()
        && q.requires_dlq()
        && dlq.is_none()
    {
        return Err(FaucetError::Config(
            "quality: on_failure 'quarantine'/'quarantine_batch' requires a DLQ sink".into(),
        ));
    }

    #[cfg(feature = "contract")]
    let contract = options.contract.clone();
    // Fail fast: contract quarantine requires a DLQ (mirrors the quality guard).
    #[cfg(feature = "contract")]
    if let Some(c) = contract.as_ref()
        && c.requires_dlq()
        && dlq.is_none()
    {
        return Err(FaucetError::Config(
            "contract: on_breach 'quarantine' requires a DLQ sink".into(),
        ));
    }

    // Masking policy (issue #206). Applied *first* per page — before
    // quality/contract/drift and every sink — so PII never leaks to a sink,
    // the DLQ, or a lineage sample. Never quarantines, so no DLQ gate.
    #[cfg(feature = "masking")]
    let masking = options.masking.clone();

    // ── Schema-drift policy + lazy destination-schema cache (#194) ───────────
    let schema_drift = options.schema_drift;
    // Fail fast: quarantine drift requires a DLQ (mirrors the quality guard).
    if let Some(p) = schema_drift.as_ref()
        && p.requires_dlq()
        && dlq.is_none()
    {
        return Err(FaucetError::Config(
            "schema: on_drift 'quarantine' (or on_incompatible 'quarantine') requires a DLQ sink"
                .into(),
        ));
    }
    // Governance state carried across pages: the lazily-fetched destination
    // schema (inner `None` = "fetched, sink is schemaless"; outer `None` = "not
    // yet fetched") and the one-shot warning latches.
    let mut gov_state = GovernanceState::default();

    if let Some(key) = state_key.as_ref() {
        validate_state_key(key)?;
    }

    // ── Effectively-once mechanism selection + gates ─────────────────────────
    // `delivery: exactly_once` requests ≥ effectively-once; derive which
    // mechanism this topology actually provides (issue #292):
    //   1. atomic watermark — idempotent sink + positional-replay source
    //      (`replay` unknown = trusted, for direct `run_stream` callers);
    //   2. keyed upsert — the sink is configured to dedup by key, any source;
    //   3. neither → typed error naming the limiting side.
    let mechanism: Option<crate::idempotency::EffectivelyOnceMechanism> =
        if options.delivery == crate::idempotency::DeliveryMode::ExactlyOnce {
            let replay_ok = options
                .replay
                .is_none_or(|r| r == crate::idempotency::ReplayGuarantee::Deterministic);
            if sink.supports_idempotent_writes() && replay_ok {
                if state_store.is_none() || state_key.is_none() {
                    return Err(FaucetError::Config(
                        "delivery: exactly_once (atomic watermark) requires a state store".into(),
                    ));
                }
                if dlq.is_some() {
                    return Err(FaucetError::Config(crate::compat::EO_WITH_DLQ.into()));
                }
                if sink.is_overwrite() {
                    return Err(FaucetError::Config(crate::compat::EO_WITH_OVERWRITE.into()));
                }
                Some(crate::idempotency::EffectivelyOnceMechanism::AtomicWatermark)
            } else if sink.dedups_by_key() {
                Some(crate::idempotency::EffectivelyOnceMechanism::KeyedUpsert)
            } else if sink.supports_idempotent_writes() {
                // Atomic-capable sink, but the source does not replay
                // positionally and no keyed dedup is configured.
                return Err(FaucetError::Config(format!(
                    "delivery: exactly_once — the source does not replay deterministically from \
                     a bookmark, so the atomic-watermark mechanism cannot be used; configure \
                     `write_mode: upsert` with a `key` on sink '{}' for keyed-upsert \
                     effectively-once instead",
                    sink.connector_name()
                )));
            } else {
                return Err(FaucetError::Config(format!(
                    "delivery: exactly_once requires an idempotent (atomic-watermark) sink or a \
                     sink configured to dedup by key (`write_mode: upsert` + `key`), but '{}' \
                     provides neither",
                    sink.connector_name()
                )));
            }
        } else {
            None
        };
    // Only the atomic-watermark mechanism changes the write/skip/state path
    // below; keyed upsert delivers its idempotence inside the sink's own
    // keyed writes, over the ordinary write path.
    let exactly_once =
        mechanism == Some(crate::idempotency::EffectivelyOnceMechanism::AtomicWatermark);
    let scope = state_key.clone().unwrap_or_default();
    let mut next_seq = options.start_seq;
    let (committed_seq, token_has_bookmark) = if exactly_once {
        sink.last_committed_token(&scope)
            .await?
            .map(|token| crate::idempotency::read_watermark(&scope, &token))
            .transpose()?
            .map_or((0, true), |(seq, bookmark)| (seq, bookmark.is_some()))
    } else {
        (0, true)
    };
    // The legacy count-skip below is accepted for one page only (R391).
    crate::idempotency::count_skip_check(
        &scope,
        &pipeline_name,
        &row,
        committed_seq,
        options.start_seq,
        token_has_bookmark,
    )?;

    let mut records_written = 0usize;
    let mut last_bookmark: Option<Value> = None;
    let mut dlq_stats = DlqStats::default();

    // Under `write_mode: overwrite` the destination does not become visible
    // until the staging swap, which happens in `Pipeline::run` *after* this
    // function returns. Persisting a per-page bookmark before then is silent
    // data loss (#652): the swap can still fail or be aborted, leaving the
    // destination untouched while the state store claims the data was
    // delivered — so the next incremental run resumes past records the refresh
    // never wrote, permanently, with green runs thereafter.
    //
    // So hold every bookmark here and return the last one in
    // `PipelineResult.bookmark`; the caller persists it only once the swap has
    // succeeded. The native runner already works this way (see
    // `run_stream_native`'s `pending_bookmark`); this brings the value path in
    // line.
    //
    // Erring this way is the safe asymmetry: not persisting costs a redundant
    // re-read on the next run (at-least-once, which the destination's own
    // dedup or the full refresh absorbs), while persisting early costs rows
    // that are never read again.
    let defer_bookmarks = sink.is_overwrite();

    let adaptive_cfg = options.adaptive.clone().filter(|c| c.enabled);
    // Validate at the core boundary so library callers of `run_stream` (not
    // just the CLI, which validates earlier) reject an invalid adaptive config
    // — e.g. the rejected `respect_source_max=false` knob — up front.
    if let Some(cfg) = adaptive_cfg.as_ref() {
        cfg.validate()?;
    }
    let mut controller: Option<crate::adaptive::AimdController> = None;
    let mut warned_noop_sink = false;
    // One-shot warn guard for poison-pill `Drop` action (DLQ path).
    let mut warned_poison_drop = false;

    let sink_name = sink.connector_name();
    let outcomes = crate::dlq::BatchOutcomeSink::new(
        &pipeline_name,
        &row,
        sink_name,
        extras.batch_outcomes.clone(),
    );
    let dlq_sink_name = dlq.as_ref().map(|d| d.sink.connector_name()).unwrap_or("");

    // Drive the streaming loop inside an inner future so that EVERY early exit
    // (a source error, a `?`-propagated write/flush/state failure, or a DLQ
    // budget overflow) funnels through one place. On any error we best-effort
    // flush the sinks before propagating, so a buffered sink that only commits
    // on flush — Parquet writes its footer there; without it the whole file is
    // unreadable — does not lose everything written so far (#78/#3).
    // Set when the loop exits because the cancellation token fired (vs. the
    // stream ending naturally). Either way we fall through to the success-path
    // flush below, so a buffered sink (Parquet footer, S3 multipart) is made
    // durable — the difference from a dropped future, which flushes nothing.
    let mut cancelled = false;

    // ── Resilience policy (retry/backoff/circuit-breaker) ────────────────────
    // When no policy is attached, `retry_policy` is `None` and the `with_retry!`
    // macro falls through to a bare `$op.await`, leaving the write path
    // byte-for-byte identical to today. The breaker is bound for later tasks
    // (DLQ-path circuit breaking) and is unused by the default/exactly-once
    // paths wrapped here.
    let resilience = options.resilience.clone();
    let retry_policy = resilience.as_ref().map(|r| r.retry.clone());
    let mut breaker = resilience
        .as_ref()
        .and_then(|r| r.circuit_breaker)
        .map(|cb| {
            (
                crate::resilience::CircuitBreaker::new(cb.consecutive_failures),
                cb.cooldown,
            )
        });
    if breaker.is_some() {
        crate::observability::resilience::circuit_closed(&pipeline_name, &row);
    }
    // Poison-pill (per-row) policy, applied in the DLQ path only.
    let poison = resilience.as_ref().and_then(|r| r.poison);

    // Run a sink/state op under the retry policy, or bare if no policy is set.
    // A macro (not a closure) so it works across the differently-typed call
    // sites (`Result<usize, _>`, `Result<(), _>`) without boxing. `cancel` is
    // the `Option<CancellationToken>` already in scope; a cancel during a
    // backoff sleep returns the last error promptly so the caller can flush.
    //
    // Each call site tags its `op` (`"sink_write"` / `"flush"` / `"state_put"`)
    // so the resilience metrics (`faucet_resilience_retries_total{op,class}`,
    // `_retry_sleep_seconds{op}`, `_giveup_total{op}`) get the spec's labels via
    // the metered runner. The `RetryMetrics` (which clones the pipeline/row
    // strings) is built only when a policy is attached, so the no-policy path
    // stays allocation-free and byte-for-byte identical to today.
    macro_rules! with_retry {
        ($op_label:literal, $op:expr) => {
            match &retry_policy {
                Some(p) => {
                    let m = crate::resilience::RetryMetrics {
                        pipeline: pipeline_name.to_string(),
                        row: row.to_string(),
                        op: $op_label,
                    };
                    crate::resilience::execute_with_policy_metered(p, cancel.as_ref(), &m, || $op)
                        .await
                }
                None => $op.await,
            }
        };
    }

    // Retry wrapper for the **non-idempotent** write paths (`write_batch` /
    // `write_batch_partial`). A bare `write_batch` makes no atomicity promise:
    // if the request commits server-side but the response is lost, a
    // pipeline-level retry silently duplicates every row — the repo's #1 worst
    // bug class (F29/F32). So we only apply the retry policy when replaying
    // this sink's plain write actually converges
    // (`write_batch_is_replay_safe()`, which defaults to "configured for keyed
    // upsert/delete"); otherwise we fall through to a bare `$op.await`,
    // exactly as the pre-resilience code did.
    //
    // This deliberately does NOT gate on `supports_idempotent_writes()`: that
    // promises only that rows *and a commit token* commit together on the
    // `write_batch_idempotent` path, which says nothing about a plain
    // `write_batch`. Eleven sinks advertise the token protocol while their
    // ordinary write is a multi-row `INSERT`, so gating on it re-opened the
    // very duplication this wrapper exists to prevent.
    //
    // The idempotent exactly-once path (`write_batch_idempotent`) keeps using
    // `with_retry!`, through `eo_write_once`: every retry first re-reads the
    // committed token, so a page that committed before its response was lost
    // is not written again.
    macro_rules! with_retry_write {
        ($op_label:literal, $op:expr) => {
            if retry_policy.is_some() && sink.write_batch_is_replay_safe() {
                with_retry!($op_label, $op)
            } else {
                $op.await
            }
        };
    }

    let ck = crate::checkpoint::Checkpointer::new(
        sink,
        dlq.as_ref().map(|d| &d.sink),
        match (state_store.as_ref(), state_key.as_ref()) {
            (Some(store), Some(key)) => Some((store.as_ref(), key.as_str())),
            _ => None,
        },
        if defer_bookmarks {
            crate::checkpoint::Hold::Overwrite
        } else {
            crate::checkpoint::Hold::None
        },
        (&pipeline_name, &row, &run_id),
    )
    .with_row_accounts(row_accounts.as_deref())
    .with_retry(
        retry_policy
            .as_ref()
            .map(|policy| crate::checkpoint::Retry {
                policy,
                cancel: cancel.as_ref(),
            }),
    );

    let loop_result: Result<(), FaucetError> = async {
        loop {
            // Poll the next page, but if a cancellation token is wired, race it
            // so a cancel between pages stops the run promptly and cleanly
            // (#146 H16). `biased` checks cancellation first each iteration.
            let page = match &cancel {
                Some(token) if !source_drains => tokio::select! {
                    biased;
                    _ = token.cancelled() => {
                        cancelled = true;
                        break;
                    }
                    p = std::future::poll_fn(|cx| Pin::new(&mut pages).poll_next(cx)) => p,
                },
                _ => std::future::poll_fn(|cx| Pin::new(&mut pages).poll_next(cx)).await,
            };
            match page {
                Some(Ok(page)) => {
                    if page.records.is_empty() && page.bookmark.is_none() {
                        continue;
                    }
                    let mut account = crate::accounting::PageAccount::new(page.records.len());

                    // Governance passes — masking → quality → contract →
                    // schema drift — shared verbatim with the columnar loop
                    // (#636) so the two paths cannot drift apart.
                    let specs = GovernanceSpecs {
                        #[cfg(feature = "masking")]
                        masking: masking.as_ref(),
                        #[cfg(feature = "quality")]
                        quality: quality.as_ref(),
                        #[cfg(feature = "contract")]
                        contract: contract.as_ref(),
                        schema_drift: schema_drift.as_ref(),
                        pipeline: &pipeline_name,
                        envelope_pipeline: &envelope_pipeline,
                        row: &row,
                        run_id: &run_id,
                        sink_name,
                        has_dlq: dlq.is_some(),
                    };
                    let gov =
                        apply_governance(page.records, &specs, &mut gov_state, sink).await?;
                    let quality_envelopes = gov.envelopes;
                    let governed = gov.records;
                    let page_indices = gov.page_indices;
                    account.quarantined = quality_envelopes.len();
                    // A drift `fail` stops the run before anything from this
                    // page is written or bookmarked: only the page's quarantine
                    // envelopes are made durable first (CORE-20).
                    if let Some(e) = gov.deferred_abort {
                        if let Some(dlq_cfg) = dlq.as_ref() {
                            abort_with_envelopes(dlq_cfg, &quality_envelopes, &mut dlq_stats)
                                .await?;
                        }
                        return Err(e);
                    }

                    let bookmark = page.bookmark;

                    if let Some(ref dlq_cfg) = dlq {
                        // ── DLQ-enabled path ───────────────────────────────────
                        use metrics::{Label, SharedString, counter};
                        let metric_labels: Vec<Label> = vec![
                            Label::new("pipeline", SharedString::from(pipeline_name.clone())),
                            Label::new("row", SharedString::from(row.clone())),
                            Label::new("connector", SharedString::from(sink_name.to_string())),
                            Label::new(
                                "dlq_connector",
                                SharedString::from(dlq_sink_name.to_string()),
                            ),
                        ];
                        let span = tracing::info_span!(
                            "faucet.dlq.route",
                            pipeline = %pipeline_name,
                            row = %row,
                            run_id = %run_id,
                            connector = %sink_name,
                            dlq_connector = %dlq_sink_name,
                        );
                        // Instrument the branch future rather than holding an
                        // `Entered` guard across its awaits: a guard left on a
                        // worker's span stack after the task migrates leaks this
                        // span into whatever runs there next.
                        async {

                        // Reslice the page into sub-batches driven by the
                        // adaptive controller (or write the whole page in one
                        // shot when adaptive is disabled — same as before).
                        let mut envelopes = crate::governance::GovernedEnvelopes::new();
                        let mut page_success = 0usize;
                        let mut outer_err_recovered = false;
                        // True if any chunk reported genuine per-row sink `Err`s
                        // (as opposed to a chunk wholly synthesized from an outer
                        // error under `DlqAll`). Drives the `partial` label when a
                        // resliced page mixes the two failure modes.
                        let mut had_per_row_sink_failure = false;
                        let records_len = governed.len();
                        if adaptive_cfg.is_some() && records_len > 0 {
                            gate::admit(sink, &governed).await?;
                        }
                        let mut offset = 0usize;
                        while offset < records_len {
                            let size = match adaptive_cfg.as_ref() {
                                Some(cfg) => {
                                    let ctrl = controller.get_or_insert_with(|| {
                                        crate::adaptive::AimdController::new(cfg, records_len)
                                    });
                                    ctrl.current().max(1).min(records_len - offset)
                                }
                                None => records_len - offset, // whole page = today's behavior
                            };
                            if adaptive_cfg.is_some() {
                                maybe_warn_noop_sink(sink_name, &mut warned_noop_sink);
                            }
                            let chunk = governed.slice(offset..offset + size);
                            let t0 = std::time::Instant::now();
                            // Wrap the partial write with the retry policy so a
                            // whole-batch transient `Err` (a 5xx / connection
                            // drop the sink reports at the outer level) is
                            // retried before the `on_batch_error` decision.
                            // Inert when no policy is attached.
                            let chunk_outcomes_result =
                                with_retry_write!("sink_write", gate::partial(sink, &chunk));
                            let latency = t0.elapsed();
                            // `chunk_synthesized` is true only when this chunk's
                            // outcomes were fabricated from a single outer
                            // `write_batch_partial` error under `DlqAll` — as
                            // opposed to genuine per-row `Err`s the sink
                            // reported. Tracking it per chunk keeps the page
                            // `reason` label accurate when adaptive reslicing
                            // mixes a synthesized chunk with partial-failure
                            // chunks on the same page.
                            let (mut chunk_outcomes, chunk_synthesized): (
                                Vec<crate::RowOutcome>,
                                bool,
                            ) = match chunk_outcomes_result {
                                Ok(o) if o.len() != chunk.len() => {
                                    outcomes.record(BatchOutcome::Failed);
                                    return Err(crate::dlq::outcome_count_mismatch(
                                        sink_name,
                                        o.len(),
                                        chunk.len(),
                                    ));
                                }
                                Ok(o) => (o, false),
                                // A budget refusal or policy failure is not a sink
                                // failure of the rows: the page must not land in the
                                // DLQ with the bookmark moving past it (CORE-27).
                                Err(
                                    e @ (FaucetError::BudgetExceeded { .. }
                                    | FaucetError::PolicyViolation { .. }
                                    | FaucetError::RowsUnaccounted { .. }
                                    | FaucetError::ConsumerClosed { .. }
                                    | FaucetError::OutcomeUnknown { .. }),
                                ) => {
                                    outcomes.record(BatchOutcome::Failed);
                                    return Err(e);
                                }
                                Err(e) => match dlq_cfg.on_batch_error {
                                    OnBatchError::Propagate => {
                                        outcomes.record(BatchOutcome::Failed);
                                        return Err(e);
                                    }
                                    OnBatchError::DlqAll => {
                                        outer_err_recovered = true;
                                        let msg = e.to_string();
                                        let synth = (0..chunk.len())
                                            .map(|_| Err(FaucetError::Sink(msg.clone())))
                                            .collect();
                                        (synth, true)
                                    }
                                },
                            };

                            // ── Poison-pill: retry the still-failing,
                            // retriable-row subset before enveloping. A row that
                            // succeeds on retry becomes a success; one that keeps
                            // failing falls through to the terminal `action`
                            // applied in the per-row loop below. Only genuine
                            // per-row failures are retried (not a synthesized
                            // `DlqAll` chunk — there is no per-row sink to retry
                            // against). Inert when `poison` is `None`.
                            if let Some(pp) = poison
                                && !chunk_synthesized
                                && sink.write_batch_is_replay_safe()
                            {
                                let mut attempt = 1u32; // first attempt already done
                                while attempt < pp.max_row_attempts {
                                    let failing: Vec<usize> = chunk_outcomes
                                        .iter()
                                        .enumerate()
                                        .filter_map(|(j, o)| match o {
                                            Err(e)
                                                if retry_policy
                                                    .as_ref()
                                                    .map(|p| p.is_retriable(e))
                                                    .unwrap_or(false) =>
                                            {
                                                Some(j)
                                            }
                                            _ => None,
                                        })
                                        .collect();
                                    if failing.is_empty() {
                                        break;
                                    }
                                    let subset = chunk.select(&failing);
                                    // Bare resubmit — NOT through `with_retry_write!`.
                                    // The poison loop's `max_row_attempts` is the
                                    // sole bound on per-row resubmission; nesting the
                                    // resilience retry here would multiply submissions
                                    // to a non-idempotent partial sink up to
                                    // `(max_row_attempts - 1) * max_attempts`,
                                    // amplifying duplicate writes (F47).
                                    let retried = match gate::partial(sink, &subset).await {
                                        Ok(r) if r.len() != subset.len() => {
                                            outcomes.record(BatchOutcome::Failed);
                                            return Err(crate::dlq::outcome_count_mismatch(
                                                sink_name,
                                                r.len(),
                                                subset.len(),
                                            ));
                                        }
                                        Ok(r) => r,
                                        Err(e) => {
                                            outcomes.record(BatchOutcome::Failed);
                                            return Err(e);
                                        }
                                    };
                                    // `retried` aligns positionally with `failing`
                                    // (the subset was built in `failing` order).
                                    // Consume by value — `FaucetError` is not Clone.
                                    let mut retried = retried.into_iter();
                                    for (&j, o) in failing.iter().zip(retried.by_ref()) {
                                        chunk_outcomes[j] = o;
                                    }
                                    attempt += 1;
                                }
                            }

                            let mut chunk_errors = 0usize;
                            // Per-action poison counts for this chunk. Emitted to
                            // `faucet_resilience_poison_rows_total` only when a
                            // `poison` policy is configured — the default `Dlq`
                            // fallback (no policy) is ordinary DLQ traffic and must
                            // not inflate the poison metric.
                            let mut poison_dlq = 0u64;
                            let mut poison_drop = 0u64;
                            for (j, outcome) in chunk_outcomes.iter().enumerate() {
                                match outcome {
                                    Ok(()) => page_success += 1,
                                    Err(err) => {
                                        // Terminal poison action for a row that
                                        // remained failing after retries. With no
                                        // poison policy this is always the default
                                        // `Dlq` behavior (envelope).
                                        let action = poison
                                            .map(|pp| pp.action)
                                            .unwrap_or(crate::resilience::PoisonAction::Dlq);
                                        match action {
                                            crate::resilience::PoisonAction::Fail => {
                                                outcomes.record(BatchOutcome::Failed);
                                                crate::observability::resilience::poison_rows(
                                                    &pipeline_name,
                                                    &row,
                                                    "fail",
                                                    1,
                                                );
                                                return Err(FaucetError::Sink(format!(
                                                    "poison-pill row failed permanently: {err}"
                                                )));
                                            }
                                            crate::resilience::PoisonAction::Drop => {
                                                // Count + one-shot warn, discard the
                                                // row (no envelope).
                                                poison_drop += 1;
                                                if !warned_poison_drop {
                                                    tracing::warn!(
                                                        "poison-pill: dropping permanently-failing row(s) (action=drop); this warning fires once per run"
                                                    );
                                                    warned_poison_drop = true;
                                                }
                                            }
                                            crate::resilience::PoisonAction::Dlq => {
                                                poison_dlq += 1;
                                                chunk_errors += 1;
                                                if !chunk_synthesized {
                                                    had_per_row_sink_failure = true;
                                                }
                                                envelopes.push_failure(&chunk, j, |record| {
                                                    build_envelope(
                                                        record,
                                                        err,
                                                        if chunk_synthesized {
                                                            DlqReason::DlqAll
                                                        } else {
                                                            DlqReason::Partial
                                                        },
                                                        sink_name,
                                                        &envelope_pipeline,
                                                        &row,
                                                        crate::governance::apply::page_position(&page_indices, offset + j),
                                                    )
                                                });
                                            }
                                        }
                                    }
                                }
                            }
                            // Only attribute these to the poison metric when the
                            // policy is active (otherwise `Dlq` rows are plain DLQ
                            // traffic, already counted elsewhere).
                            if poison.is_some() {
                                crate::observability::resilience::poison_rows(
                                    &pipeline_name,
                                    &row,
                                    "dlq",
                                    poison_dlq,
                                );
                                crate::observability::resilience::poison_rows(
                                    &pipeline_name,
                                    &row,
                                    "drop",
                                    poison_drop,
                                );
                            }
                            account.failed += chunk_errors;
                            account.dropped += poison_drop as usize;
                            outcomes.record(if chunk_synthesized {
                                BatchOutcome::DlqAll
                            } else if chunk_errors > 0 || poison_drop > 0 {
                                BatchOutcome::DlqPartial
                            } else {
                                BatchOutcome::Committed
                            });
                            if let Some(ctrl) = controller.as_mut() {
                                let adj = ctrl.observe(crate::adaptive::Observation {
                                    batch_len: chunk.len(),
                                    errors: chunk_errors,
                                    latency,
                                });
                                emit_adaptive_metrics(ctrl, adj, &pipeline_name, &row);
                            }
                            offset += size;
                        }
                        // Quality-quarantined records share the DLQ budget/write.
                        // Capture the quality count BEFORE the splice — the splice
                        // moves `quality_envelopes`, so its length is unavailable
                        // afterward. Used below to pick the page `reason` label.
                        let quality_count = quality_envelopes.len();
                        let governance_reason = dominant_governance_reason(quality_envelopes.envelopes());
                        envelopes.prepend(quality_envelopes);
                        let page_failures = envelopes.len();

                        // Budget checks. `write_batch_partial` above already
                        // committed this page's survivors to the main sink, so
                        // we must NOT abort here: returning now would strand
                        // those committed survivors without advancing the
                        // bookmark (they would re-deliver on the next run) and
                        // drop this page's failures before they reach the DLQ
                        // (#146 M4). Instead, record the budget error, finish
                        // committing the page below (route failures to the DLQ,
                        // flush, persist the bookmark), and abort only once the
                        // page is fully durable. The failed rows that crossed
                        // the threshold are still written to the DLQ — losing
                        // them would be strictly worse than the small overshoot.
                        let mut budget_error: Option<FaucetError> = None;
                        // Circuit-breaker accounting: a page counts as a failure
                        // for the breaker when it was non-empty and nothing
                        // succeeded (everything went to the DLQ / dropped). Any
                        // success resets the consecutive counter. When the breaker
                        // opens, defer the abort to the same site as `budget_error`
                        // so the page's failures still reach the DLQ and the
                        // bookmark advances before the run stops. Inert when no
                        // breaker is configured.
                        let mut circuit_error: Option<FaucetError> = None;
                        if let Some((b, cooldown)) = breaker.as_mut() {
                            if records_len > 0 && page_success == 0 {
                                if b.record_failure() {
                                    crate::observability::resilience::circuit_opened(
                                        &pipeline_name,
                                        &row,
                                    );
                                    circuit_error = Some(FaucetError::CircuitOpen {
                                        failures: b.consecutive(),
                                        cooldown: *cooldown,
                                    });
                                }
                            } else if page_success > 0 {
                                b.record_success();
                                crate::observability::resilience::circuit_closed(
                                    &pipeline_name,
                                    &row,
                                );
                            }
                        }
                        if let Some(limit) = dlq_cfg.max_failures_per_page
                            && page_failures > limit
                        {
                            let mut lbl = metric_labels.clone();
                            lbl.retain(|l| l.key() != "dlq_connector");
                            lbl.push(Label::new("scope", SharedString::const_str("per_page")));
                            counter!("faucet_sink_dlq_budget_exceeded_total", lbl).increment(1);
                            budget_error = Some(FaucetError::Sink(format!(
                                "DLQ per-page budget exceeded: {page_failures} > {limit}"
                            )));
                        }
                        let new_total = dlq_stats.records_dlq + page_failures;
                        if budget_error.is_none()
                            && let Some(limit) = dlq_cfg.max_failures_total
                            && new_total > limit
                        {
                            let mut lbl = metric_labels.clone();
                            lbl.retain(|l| l.key() != "dlq_connector");
                            lbl.push(Label::new("scope", SharedString::const_str("total")));
                            counter!("faucet_sink_dlq_budget_exceeded_total", lbl).increment(1);
                            budget_error = Some(FaucetError::Sink(format!(
                                "DLQ total budget exceeded: {new_total} > {limit}"
                            )));
                        }

                        // Write to DLQ sink. Errors here are fatal, no recursion.
                        if !envelopes.is_empty() {
                            let _dlq_write_timer = crate::observability::DurationGuard::new(
                                "faucet_sink_dlq_write_duration_seconds",
                                metric_labels.clone(),
                            );
                            let dlq_sink = &dlq_cfg.sink;
                            let written = if retry_policy.is_some()
                                && dlq_sink.write_batch_is_replay_safe()
                            {
                                with_retry!("dlq_write", gate::dlq(dlq_sink.as_ref(), &envelopes))
                            } else {
                                gate::dlq(dlq_sink.as_ref(), &envelopes).await
                            };
                            written.map_err(|e| {
                                let mut lbl = metric_labels.clone();
                                lbl.push(Label::new(
                                    "kind",
                                    SharedString::const_str(
                                        crate::observability::decorator::error_kind(&e),
                                    ),
                                ));
                                counter!("faucet_sink_dlq_errors_total", lbl).increment(1);
                                dlq_write_error("DLQ sink write failed", e)
                            })?;
                            dlq_stats.records_dlq += page_failures;
                            dlq_stats.pages_with_failures += 1;

                            // Page `reason` label, 3-way (precedence: partial > dlq_all > quality):
                            //  - `partial`  — at least one chunk reported genuine
                            //    per-row sink `Err`s. Checked FIRST so a resliced
                            //    page that mixes a synthesized chunk (DlqAll) with
                            //    partial-failure chunks is labeled `partial` — the
                            //    real per-row failure dominates. (For a
                            //    non-resliced page this is equivalent to the old
                            //    `page_failures > quality_count` test, since a
                            //    single chunk is either all-synthesized or all
                            //    per-row.)
                            //  - `dlq_all`  — every sink-side failure on the page
                            //    was synthesized from an outer `write_batch_partial`
                            //    error (OnBatchError::DlqAll); no genuine per-row
                            //    failures occurred.
                            //  - `quality` / `contract` / `schema_drift` — every
                            //    envelope came from a governance pass (no sink-side
                            //    failures); the most frequent pass names the page.
                            // The per-row quality volume is separately exposed via
                            // `faucet_quality_records_quarantined_total`.
                            let reason_label = if had_per_row_sink_failure {
                                DlqReason::Partial.as_str()
                            } else if outer_err_recovered {
                                DlqReason::DlqAll.as_str()
                            } else if page_failures > quality_count {
                                DlqReason::Partial.as_str()
                            } else {
                                governance_reason.as_str()
                            };
                            counter!("faucet_sink_dlq_records_total", metric_labels.clone())
                                .increment(page_failures as u64);
                            let mut page_labels = metric_labels.clone();
                            page_labels
                                .push(Label::new("reason", SharedString::const_str(reason_label)));
                            counter!("faucet_sink_dlq_pages_total", page_labels).increment(1);
                        }

                        records_written += page_success;
                        account.accepted += page_success;
                        account.settle(
                            row_accounts.as_deref(),
                            (&pipeline_name, &row, sink_name),
                        )?;

                        if let Some(bookmark) = bookmark {
                            ck.page(&bookmark, crate::checkpoint::Stored::Bare).await?;
                            last_bookmark = Some(bookmark);
                        }

                        // The page is now durable — survivors committed to the
                        // main sink, failures routed to the DLQ, and (if the
                        // page carried one) the bookmark persisted. Honor a
                        // deferred DLQ-budget abort now, so the run still stops
                        // as a circuit breaker but never re-delivers this
                        // already-committed page (#146 M4).
                        if let Some(e) = budget_error {
                            return Err(e);
                        }
                        // Circuit breaker opened after the page was made durable.
                        if let Some(e) = circuit_error {
                            return Err(e);
                        }
                        Ok::<(), FaucetError>(())
                        }
                        .instrument(span)
                        .await?;
                    } else if exactly_once {
                        // ── Exactly-once path ──────────────────────────────────
                        // A token is issued only for bookmark-carrying pages, so
                        // (seq, bookmark) advance together and realign on resume.
                        if let Some(bookmark) = bookmark {
                            next_seq += 1;
                            // Embed the page's resume bookmark in the token so
                            // the committed watermark doubles as a durable
                            // record of the stream position — on resume the
                            // pipeline re-anchors the source there instead of
                            // relying on identical replayed page boundaries
                            // (see `Pipeline::run`).
                            let token = crate::idempotency::format_token_with_bookmark(
                                next_seq,
                                Some(&bookmark),
                            );
                            if next_seq <= committed_seq {
                                // Sink already durably committed this page. Skip
                                // the write; advance state so a later crash does
                                // not re-skip it.
                                use metrics::{Label, SharedString, counter};
                                let skip_labels: Vec<Label> = vec![
                                    Label::new(
                                        "pipeline",
                                        SharedString::from(pipeline_name.clone()),
                                    ),
                                    Label::new("row", SharedString::from(row.clone())),
                                ];
                                counter!("faucet_pipeline_pages_skipped_total", skip_labels)
                                    .increment(1);
                                account.accepted += governed.len();
                            } else {
                                // A retry after an ambiguous failure first asks the
                                // sink whether the page already committed: replaying
                                // it would insert its rows again.
                                let attempt = std::sync::atomic::AtomicU32::new(0);
                                // A short report fails the page in `settle`, before its bookmark is persisted (#879).
                                let report = outcomes.observe(with_retry!(
                                    "sink_write",
                                    eo_write_once(sink, &governed, &scope, &token, &attempt)
                                ))?;
                                records_written += report.accepted;
                                account.add_report(report);
                            }
                            account.settle(
                                row_accounts.as_deref(),
                                (&pipeline_name, &row, sink_name),
                            )?;
                            ck.page(&bookmark, crate::checkpoint::Stored::ExactlyOnce(next_seq))
                                .await?;
                            last_bookmark = Some(bookmark);
                        } else if !governed.is_empty() {
                            // No bookmark → not individually checkpointed; write
                            // as-is (rare for EO sources, which bookmark every
                            // page). Stays at-least-once for this page.
                            let report = outcomes.observe(with_retry_write!(
                                "sink_write",
                                gate::reported(sink, &governed)
                            ))?;
                            records_written += report.accepted;
                            account.add_report(report);
                            account.settle(
                                row_accounts.as_deref(),
                                (&pipeline_name, &row, sink_name),
                            )?;
                        }
                    } else {
                        // ── DLQ-disabled path (today's behaviour) ──────────────
                        debug_assert!(
                            quality_envelopes.is_empty(),
                            "quality quarantine without DLQ should have been rejected at run start"
                        );
                        if !governed.is_empty() {
                            if let Some(cfg) = adaptive_cfg.as_ref() {
                                gate::admit(sink, &governed).await?;
                                let ctrl = controller.get_or_insert_with(|| {
                                    crate::adaptive::AimdController::new(cfg, governed.len())
                                });
                                maybe_warn_noop_sink(sink_name, &mut warned_noop_sink);
                                let mut offset = 0;
                                while offset < governed.len() {
                                    let size = ctrl.current().max(1).min(governed.len() - offset);
                                    let chunk = governed.slice(offset..offset + size);
                                    let t0 = std::time::Instant::now();
                                    let report = outcomes.observe(with_retry_write!(
                                        "sink_write",
                                        gate::reported(sink, &chunk)
                                    ))?;
                                    let latency = t0.elapsed();
                                    let n = report.accepted;
                                    account.add_report(report);
                                    records_written += n;
                                    offset += size;
                                    let adj = ctrl.observe(crate::adaptive::Observation {
                                        batch_len: chunk.len(),
                                        errors: 0,
                                        latency,
                                    });
                                    emit_adaptive_metrics(ctrl, adj, &pipeline_name, &row);
                                }
                            } else {
                                let report = outcomes.observe(with_retry_write!(
                                    "sink_write",
                                    gate::reported(sink, &governed)
                                ))?;
                                records_written += report.accepted;
                                account.add_report(report);
                            }
                        }
                        account.settle(
                            row_accounts.as_deref(),
                            (&pipeline_name, &row, sink_name),
                        )?;
                        if let Some(bookmark) = bookmark {
                            ck.page(&bookmark, crate::checkpoint::Stored::Bare).await?;
                            last_bookmark = Some(bookmark);
                        }
                    }
                }
                Some(Err(e)) => return Err(e),
                None => {
                    cancelled |= source_drains && cancel.as_ref().is_some_and(|t| t.is_cancelled());
                    break;
                }
            }
        }
        Ok(())
    }
    .await;

    // Error/early-return unwind: best-effort flush (DLQ first, then the sink
    // unless the run holds its output), then propagate the ORIGINAL error.
    if let Err(e) = loop_result {
        return Err(ck.unwind(e).await);
    }

    // The DLQ is flushed before the main sink, so quarantined records are
    // durable even if the main sink's final flush fails.
    ck.finish(cancelled).await?;
    if cancelled && defer_bookmarks {
        tracing::info!(
            records_written,
            "pipeline run cancelled during overwrite; terminal flush skipped so the \
             destination is unchanged"
        );
    } else if cancelled {
        tracing::info!(
            records_written,
            "pipeline run cancelled cooperatively; sink flushed (partial output is durable)"
        );
    }

    tracing::info!(
        records_written,
        cancelled,
        has_bookmark = last_bookmark.is_some(),
        persisted = state_store.is_some() && state_key.is_some() && last_bookmark.is_some(),
        dlq_records = dlq_stats.records_dlq,
        "pipeline streaming run complete"
    );

    Ok(PipelineResult {
        records_written,
        bookmark: last_bookmark,
        dlq: dlq.is_some().then_some(dlq_stats),
    })
}

/// One attempt of an exactly-once page write. Every attempt after the first
/// re-reads the sink's committed token: the page counts as written only when
/// the stored token is this page's own; a different token at or past it is
/// another writer's commit and fails the page.
async fn eo_write_once<Si: Sink + ?Sized>(
    sink: &Si,
    page: &crate::governance::GovernedPage<'_>,
    scope: &str,
    token: &str,
    attempt: &std::sync::atomic::AtomicU32,
) -> Result<crate::accounting::WriteReport, FaucetError> {
    // The engine reads the watermark through `Sink` for every sink until 3b.
    #[allow(deprecated)]
    let committed = if attempt.fetch_add(1, std::sync::atomic::Ordering::Relaxed) > 0 {
        sink.last_committed_token(scope).await?
    } else {
        None
    };
    if let Some(stored) = committed.as_deref() {
        crate::idempotency::read_watermark(scope, stored)?;
    }
    match crate::idempotency::check_watermark(committed.as_deref(), token) {
        crate::idempotency::WatermarkCheck::Committed => {
            Ok(crate::accounting::WriteReport::accepted(page.len()))
        }
        crate::idempotency::WatermarkCheck::Ahead => {
            Err(crate::idempotency::watermark_ahead_error(scope, token))
        }
        _ => gate::idempotent(sink, page, scope, token).await,
    }
}

/// Emit the adaptive controller's current state + any adjustment as metrics.
/// Labels are `pipeline,row` only (the controller is pipeline-scoped).
fn emit_adaptive_metrics(
    ctrl: &crate::adaptive::AimdController,
    adj: Option<crate::adaptive::Adjustment>,
    pipeline: &str,
    row: &str,
) {
    use metrics::{Label, SharedString, counter, gauge};
    let base = vec![
        Label::new("pipeline", SharedString::from(pipeline.to_string())),
        Label::new("row", SharedString::from(row.to_string())),
    ];
    gauge!("faucet_pipeline_adaptive_batch_size", base.clone()).set(ctrl.current() as f64);
    gauge!(
        "faucet_pipeline_adaptive_batch_cooldown_active",
        base.clone()
    )
    .set(if ctrl.cooldown_active() { 1.0 } else { 0.0 });
    if let Some(p50) = ctrl.p50_latency_ms() {
        gauge!(
            "faucet_pipeline_adaptive_batch_p50_latency_ms",
            base.clone()
        )
        .set(p50 as f64);
    }
    if let Some(a) = adj {
        let mut lbl = base;
        lbl.push(Label::new(
            "direction",
            SharedString::const_str(a.direction.as_str()),
        ));
        lbl.push(Label::new(
            "reason",
            SharedString::const_str(a.reason.as_str()),
        ));
        counter!("faucet_pipeline_adaptive_batch_adjustments_total", lbl).increment(1);
    }
}

/// One-shot info when adaptive sizing targets a per-record sink that ignores
/// `batch_size` (its adjustments are harmless no-ops).
fn maybe_warn_noop_sink(sink_name: &str, warned: &mut bool) {
    if !*warned && matches!(sink_name, "jsonl" | "csv" | "stdout") {
        tracing::info!(
            sink = sink_name,
            "adaptive batch sizing is a no-op for this per-record sink"
        );
        *warned = true;
    }
}

#[allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;
    use async_trait::async_trait;
    use serde_json::json;

    // ── Mock Source ──────────────────────────────────────────────────────────

    struct MockSource(Vec<Value>);

    #[async_trait]
    impl Source for MockSource {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(self.0.clone())
        }
    }

    struct IncrementalSource {
        records: Vec<Value>,
        bookmark: Value,
    }

    #[async_trait]
    impl Source for IncrementalSource {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(self.records.clone())
        }
        async fn fetch_with_context_incremental(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
            Ok((self.records.clone(), Some(self.bookmark.clone())))
        }
    }

    struct FailingSource;

    #[async_trait]
    impl Source for FailingSource {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Err(FaucetError::Auth("no credentials".into()))
        }
    }

    // ── Mock Sink ───────────────────────────────────────────────────────────

    #[derive(Clone)]
    struct MockSink(Arc<std::sync::Mutex<Vec<Value>>>);

    impl MockSink {
        fn new() -> Self {
            Self(Arc::default())
        }
        fn written(&self) -> Vec<Value> {
            self.0.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl Sink for MockSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.0.lock().unwrap().extend(records.iter().cloned());
            Ok(records.len())
        }
    }

    struct FailingSink;

    #[async_trait]
    impl Sink for FailingSink {
        async fn write_batch(&self, _records: &[Value]) -> Result<usize, FaucetError> {
            Err(FaucetError::Sink("write failed".into()))
        }
    }

    /// Records the overwrite lifecycle call order (#492) so tests can assert the
    /// pipeline stages begin → writes → commit on success, and begin → abort on
    /// failure/cancel (never destroying the destination before commit).
    struct OverwriteRecordingSink {
        events: Arc<std::sync::Mutex<Vec<String>>>,
        is_overwrite: bool,
        fail_write: bool,
    }

    impl OverwriteRecordingSink {
        fn new(is_overwrite: bool, fail_write: bool) -> (Self, Arc<std::sync::Mutex<Vec<String>>>) {
            let events = Arc::new(std::sync::Mutex::new(Vec::new()));
            (
                Self {
                    events: events.clone(),
                    is_overwrite,
                    fail_write,
                },
                events,
            )
        }
        fn log(&self, s: &str) {
            self.events.lock().unwrap().push(s.to_string());
        }
    }

    #[async_trait]
    impl Sink for OverwriteRecordingSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.log(&format!("write:{}", records.len()));
            if self.fail_write {
                return Err(FaucetError::Sink("write failed".into()));
            }
            Ok(records.len())
        }
        fn is_overwrite(&self) -> bool {
            self.is_overwrite
        }
        async fn begin_overwrite(&self) -> Result<(), FaucetError> {
            self.log("begin");
            Ok(())
        }
        async fn commit_overwrite(&self) -> Result<(), FaucetError> {
            self.log("commit");
            Ok(())
        }
        async fn abort_overwrite(&self) -> Result<(), FaucetError> {
            self.log("abort");
            Ok(())
        }
        async fn complete_run(&self) -> Result<(), FaucetError> {
            self.log("complete");
            Ok(())
        }
    }

    /// #862 L-023: the overwrite + destructive-consume refusal holds for any
    /// caller of `Pipeline::run`, not only configs the CLI expands.
    #[tokio::test]
    async fn overwrite_refuses_a_source_that_consumes_destructively() {
        struct Queue(MockSource);
        #[async_trait]
        impl Source for Queue {
            async fn fetch_with_context(
                &self,
                ctx: &std::collections::HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                self.0.fetch_with_context(ctx).await
            }
            fn consumes_destructively(&self) -> bool {
                true
            }
        }
        let source = Queue(MockSource(vec![json!({"id": 1})]));
        let (sink, events) = OverwriteRecordingSink::new(true, false);
        let err = Pipeline::new(&source, &sink).run().await.unwrap_err();
        assert!(
            matches!(&err, FaucetError::Config(m) if m.contains("write_mode: overwrite")),
            "{err}"
        );
        assert!(events.lock().unwrap().is_empty());
        let (append, _) = OverwriteRecordingSink::new(false, false);
        assert_eq!(
            Pipeline::new(&source, &append)
                .run()
                .await
                .unwrap()
                .records_written,
            1
        );
    }

    #[tokio::test]
    async fn overwrite_lifecycle_begins_then_commits_on_success() {
        let source = MockSource(vec![json!({"id": 1}), json!({"id": 2})]);
        let (sink, events) = OverwriteRecordingSink::new(true, false);
        let accounts = Arc::new(crate::RowAccounts::default());
        Pipeline::new(&source, &sink)
            .with_row_accounts(Arc::clone(&accounts))
            .run()
            .await
            .unwrap();
        let rows = accounts.snapshot();
        assert_eq!((rows.accepted, rows.confirmed), (2, 2));
        let log = events.lock().unwrap().clone();
        assert_eq!(log.first().map(String::as_str), Some("begin"));
        assert_eq!(
            &log[log.len() - 2..],
            ["commit".to_string(), "complete".to_string()]
        );
        assert!(log.contains(&"write:2".to_string()));
        assert!(!log.contains(&"abort".to_string()));
    }

    #[tokio::test]
    async fn complete_run_is_called_only_after_a_successful_uncancelled_run() {
        let source = MockSource(vec![json!({"id": 1})]);
        let (ok, ok_events) = OverwriteRecordingSink::new(false, false);
        Pipeline::new(&source, &ok).run().await.unwrap();
        assert_eq!(
            ok_events.lock().unwrap().last().map(String::as_str),
            Some("complete")
        );

        let (failing, fail_events) = OverwriteRecordingSink::new(false, true);
        assert!(Pipeline::new(&source, &failing).run().await.is_err());
        assert!(
            !fail_events
                .lock()
                .unwrap()
                .contains(&"complete".to_string())
        );

        let (cancelled, cancel_events) = OverwriteRecordingSink::new(false, false);
        let token = crate::CancellationToken::new();
        token.cancel();
        Pipeline::new(&source, &cancelled)
            .with_cancel(token)
            .run()
            .await
            .unwrap();
        assert!(
            !cancel_events
                .lock()
                .unwrap()
                .contains(&"complete".to_string())
        );
    }

    /// Buffers its tail until the run is cancelled, then yields it and ends.
    struct DrainingSource {
        drains: bool,
        cancel: std::sync::Mutex<Option<crate::CancellationToken>>,
    }

    #[async_trait]
    impl Source for DrainingSource {
        async fn fetch_with_context(
            &self,
            _ctx: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![])
        }
        fn set_cancel(&self, cancel: crate::CancellationToken) -> bool {
            *self.cancel.lock().unwrap() = Some(cancel);
            self.drains
        }
        fn stream_pages<'a>(
            &'a self,
            _ctx: &'a std::collections::HashMap<String, Value>,
            _batch_size: usize,
        ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
            let token = self.cancel.lock().unwrap().clone().unwrap_or_default();
            Box::pin(async_stream::stream! {
                token.cancelled().await;
                yield Ok(StreamPage { records: vec![json!({"tail": 1}), json!({"tail": 2})], bookmark: None });
            })
        }
    }

    #[tokio::test]
    async fn a_source_that_drains_on_cancel_has_its_buffered_tail_written() {
        let source = DrainingSource {
            drains: true,
            cancel: std::sync::Mutex::new(None),
        };
        let (sink, events) = OverwriteRecordingSink::new(false, false);
        let token = crate::CancellationToken::new();
        let pipeline = Pipeline::new(&source, &sink).with_cancel(token.clone());
        let run = pipeline.run();
        let cancel_soon = async {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            token.cancel();
        };
        let (result, ()) = tokio::join!(run, cancel_soon);
        assert_eq!(result.unwrap().records_written, 2);
        let log = events.lock().unwrap().clone();
        assert!(log.contains(&"write:2".to_string()), "{log:?}");
        assert!(!log.contains(&"complete".to_string()), "{log:?}");
    }

    #[tokio::test]
    async fn a_source_that_ignores_cancel_is_stopped_at_the_page_boundary() {
        let source = DrainingSource {
            drains: false,
            cancel: std::sync::Mutex::new(None),
        };
        let sink = MockSink::new();
        let token = crate::CancellationToken::new();
        token.cancel();
        let result = Pipeline::new(&source, &sink)
            .with_cancel(token)
            .run()
            .await
            .unwrap();
        assert_eq!(result.records_written, 0);
        assert!(sink.written().is_empty());
    }

    #[tokio::test]
    async fn a_failing_complete_run_fails_the_run() {
        struct CompleteFails;
        #[async_trait]
        impl Sink for CompleteFails {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                Ok(records.len())
            }
            async fn complete_run(&self) -> Result<(), FaucetError> {
                Err(FaucetError::Sink("finalize failed".into()))
            }
        }
        let source = MockSource(vec![json!({"id": 1})]);
        let err = Pipeline::new(&source, &CompleteFails)
            .run()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("finalize failed"), "{err}");
    }

    #[tokio::test]
    async fn overwrite_lifecycle_aborts_on_write_failure() {
        let source = MockSource(vec![json!({"id": 1})]);
        let (sink, events) = OverwriteRecordingSink::new(true, true);
        let result = Pipeline::new(&source, &sink).run().await;
        assert!(result.is_err(), "a failed write must fail the run");
        let log = events.lock().unwrap().clone();
        assert_eq!(log.first().map(String::as_str), Some("begin"));
        assert!(
            log.contains(&"abort".to_string()),
            "failure must trigger abort_overwrite: {log:?}"
        );
        assert!(
            !log.contains(&"commit".to_string()),
            "a failed run must never commit the swap: {log:?}"
        );
    }

    /// CORE-PIPE-L5: `compat::RULES` refusals hold for a library caller too.
    #[tokio::test]
    async fn run_refuses_drift_fail_on_a_sink_that_drops_unknown_fields() {
        struct Drops(Arc<std::sync::Mutex<usize>>);
        #[async_trait]
        impl Sink for Drops {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                *self.0.lock().unwrap() += records.len();
                Ok(records.len())
            }
            fn capabilities(&self) -> crate::capabilities::Capabilities {
                crate::capabilities::Capabilities::builder()
                    .schema_report(crate::capabilities::SchemaReport::DropsUnknownFields)
                    .build()
            }
        }
        let written = Arc::new(std::sync::Mutex::new(0));
        let source = MockSource(vec![json!({"id": 1})]);
        let spec: crate::drift::SchemaDriftSpec =
            serde_json::from_value(json!({"on_drift": "fail"})).unwrap();
        let policy = crate::drift::SchemaDriftPolicy::compile(&spec);
        let err = Pipeline::new(&source, &Drops(written.clone()))
            .with_schema_drift(policy)
            .run()
            .await
            .unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)), "{err}");
        assert_eq!(*written.lock().unwrap(), 0, "nothing is written");
    }

    struct CommitFails(Arc<std::sync::Mutex<Vec<String>>>, fn() -> FaucetError);
    #[async_trait]
    impl Sink for CommitFails {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            Ok(records.len())
        }
        fn is_overwrite(&self) -> bool {
            true
        }
        fn supported_write_modes(&self) -> &'static [crate::write_mode::WriteMode] {
            &[
                crate::write_mode::WriteMode::Append,
                crate::write_mode::WriteMode::Overwrite,
            ]
        }
        async fn begin_overwrite(&self) -> Result<(), FaucetError> {
            Ok(())
        }
        async fn commit_overwrite(&self) -> Result<(), FaucetError> {
            self.0.lock().unwrap().push("commit".into());
            Err((self.1)())
        }
        async fn abort_overwrite(&self) -> Result<(), FaucetError> {
            self.0.lock().unwrap().push("abort".into());
            Ok(())
        }
    }
    /// CORE-PIPE-L6: a swap that fails leaves staging behind, so the run
    /// discards it and still returns the commit error.
    #[tokio::test]
    async fn a_failed_overwrite_commit_discards_staging() {
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let source = MockSource(vec![json!({"id": 1})]);
        let err = Pipeline::new(
            &source,
            &CommitFails(events.clone(), || FaucetError::Sink("swap failed".into())),
        )
        .run()
        .await
        .unwrap_err();
        assert!(err.to_string().contains("swap failed"), "{err}");
        assert_eq!(*events.lock().unwrap(), vec!["commit", "abort"]);
    }

    /// A commit with an unknown outcome may still land: its staging is left
    /// for the next run's recovery instead of being dropped under it.
    #[tokio::test]
    async fn an_overwrite_commit_with_an_unknown_outcome_keeps_staging() {
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let source = MockSource(vec![json!({"id": 1})]);
        let err = Pipeline::new(
            &source,
            &CommitFails(events.clone(), || FaucetError::OutcomeUnknown {
                operation: "swap".into(),
                message: "connection reset".into(),
            }),
        )
        .run()
        .await
        .unwrap_err();
        assert!(matches!(err, FaucetError::OutcomeUnknown { .. }), "{err}");
        assert_eq!(*events.lock().unwrap(), vec!["commit"]);
    }

    #[tokio::test]
    async fn overwrite_lifecycle_aborts_on_cancel() {
        let source = MockSource(vec![json!({"id": 1})]);
        let (sink, events) = OverwriteRecordingSink::new(true, false);
        let token = crate::CancellationToken::new();
        token.cancel(); // pre-cancelled: the run stops at the first page boundary
        let result = Pipeline::new(&source, &sink).with_cancel(token).run().await;
        assert!(result.is_ok(), "a cooperative cancel returns Ok(partial)");
        let log = events.lock().unwrap().clone();
        assert_eq!(log.first().map(String::as_str), Some("begin"));
        assert!(
            log.contains(&"abort".to_string()),
            "a cancelled overwrite run must abort, not commit: {log:?}"
        );
        assert!(!log.contains(&"commit".to_string()));
    }

    #[tokio::test]
    async fn non_overwrite_sink_skips_the_lifecycle() {
        let source = MockSource(vec![json!({"id": 1})]);
        let (sink, events) = OverwriteRecordingSink::new(false, false);
        let result = Pipeline::new(&source, &sink).run().await;
        assert!(result.is_ok());
        let log = events.lock().unwrap().clone();
        assert!(
            !log.iter()
                .any(|e| e == "begin" || e == "commit" || e == "abort"),
            "a non-overwrite sink must never see the overwrite lifecycle: {log:?}"
        );
        assert!(log.contains(&"write:1".to_string()));
    }

    #[tokio::test]
    async fn suppressed_overwrite_writes_but_skips_the_lifecycle() {
        // #552: with the lifecycle suppressed, an overwrite sink still receives
        // writes (they land in staging via the sink's own config) but the
        // pipeline must NOT call begin/commit/abort — the external orchestrator
        // owns those once per fan-out group.
        let source = MockSource(vec![json!({"id": 1}), json!({"id": 2})]);
        let (sink, events) = OverwriteRecordingSink::new(true, false);
        let accounts = Arc::new(crate::RowAccounts::default());
        Pipeline::new(&source, &sink)
            .with_suppress_overwrite(true)
            .with_row_accounts(Arc::clone(&accounts))
            .run()
            .await
            .unwrap();
        let rows = accounts.snapshot();
        assert_eq!((rows.accepted, rows.confirmed), (2, 0));
        let log = events.lock().unwrap().clone();
        assert!(
            log.contains(&"write:2".to_string()),
            "suppressed overwrite must still write: {log:?}"
        );
        assert!(
            !log.iter()
                .any(|e| e == "begin" || e == "commit" || e == "abort"),
            "suppressed overwrite must not drive the lifecycle: {log:?}"
        );
    }

    #[tokio::test]
    async fn overwrite_abort_failure_is_logged_not_propagated() {
        // When a run fails and `abort_overwrite` itself then fails, the pipeline
        // logs a warning and still surfaces the *original* run error — the abort
        // failure must not mask it (and never panics). Covers the abort-failure
        // warn branch in `Pipeline::run`.
        struct AbortFailSink;
        #[async_trait]
        impl Sink for AbortFailSink {
            async fn write_batch(&self, _records: &[Value]) -> Result<usize, FaucetError> {
                Err(FaucetError::Sink("write failed".into()))
            }
            fn is_overwrite(&self) -> bool {
                true
            }
            async fn begin_overwrite(&self) -> Result<(), FaucetError> {
                Ok(())
            }
            async fn commit_overwrite(&self) -> Result<(), FaucetError> {
                Ok(())
            }
            async fn abort_overwrite(&self) -> Result<(), FaucetError> {
                Err(FaucetError::Sink("abort failed".into()))
            }
        }
        let source = MockSource(vec![json!({"id": 1})]);
        let sink = AbortFailSink;
        let err = Pipeline::new(&source, &sink)
            .run()
            .await
            .expect_err("a failed write must fail the run");
        assert!(
            err.to_string().contains("write failed"),
            "the run error must be the write failure, not the abort failure: {err}"
        );
    }

    /// Records writes and how many times `flush` was called. Used to assert the
    /// pipeline flushes the sink on the error/early-return path so partial
    /// output (e.g. a Parquet footer) is made durable before the error
    /// propagates.
    struct FlushTrackingSink {
        written: std::sync::Mutex<Vec<Value>>,
        flush_count: std::sync::atomic::AtomicUsize,
    }

    impl FlushTrackingSink {
        fn new() -> Self {
            Self {
                written: std::sync::Mutex::new(Vec::new()),
                flush_count: std::sync::atomic::AtomicUsize::new(0),
            }
        }
        fn written(&self) -> Vec<Value> {
            self.written.lock().unwrap().clone()
        }
        fn flush_count(&self) -> usize {
            self.flush_count.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl Sink for FlushTrackingSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.written.lock().unwrap().extend(records.iter().cloned());
            Ok(records.len())
        }
        async fn flush(&self) -> Result<(), FaucetError> {
            self.flush_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    // ── Exactly-once test doubles ────────────────────────────────────────────

    /// In-memory sink that commits rows + a per-scope token atomically.
    struct IdempotentMockSink {
        rows: std::sync::Mutex<Vec<Value>>,
        tokens: std::sync::Mutex<std::collections::HashMap<String, String>>,
    }
    impl IdempotentMockSink {
        fn new() -> Self {
            Self {
                rows: std::sync::Mutex::new(Vec::new()),
                tokens: std::sync::Mutex::new(std::collections::HashMap::new()),
            }
        }
        fn rows(&self) -> Vec<Value> {
            self.rows.lock().unwrap().clone()
        }
    }
    #[async_trait]
    impl Sink for IdempotentMockSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.rows.lock().unwrap().extend(records.iter().cloned());
            Ok(records.len())
        }
        fn supports_idempotent_writes(&self) -> bool {
            true
        }
        async fn write_batch_idempotent(
            &self,
            records: &[Value],
            scope: &str,
            token: &str,
        ) -> Result<usize, FaucetError> {
            self.rows.lock().unwrap().extend(records.iter().cloned());
            self.tokens
                .lock()
                .unwrap()
                .insert(scope.to_string(), token.to_string());
            Ok(records.len())
        }
        async fn last_committed_token(&self, scope: &str) -> Result<Option<String>, FaucetError> {
            Ok(self.tokens.lock().unwrap().get(scope).cloned())
        }
    }

    fn eo_opts(store: Arc<dyn StateStore>, key: &str, start_seq: u64) -> RunStreamOptions {
        RunStreamOptions::new()
            .with_state(store, key)
            .with_delivery(crate::idempotency::DeliveryMode::ExactlyOnce)
            .with_start_seq(start_seq)
    }

    #[tokio::test]
    async fn exactly_once_refuses_an_overwrite_sink() {
        struct OverwriteIdem(IdempotentMockSink);
        #[async_trait]
        impl Sink for OverwriteIdem {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                self.0.write_batch(records).await
            }
            fn supports_idempotent_writes(&self) -> bool {
                true
            }
            fn is_overwrite(&self) -> bool {
                true
            }
        }
        let sink = OverwriteIdem(IdempotentMockSink::new());
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let pages = vec![Ok(StreamPage {
            records: vec![json!({"id": 1})],
            bookmark: Some(json!("b1")),
        })];
        let err = run_stream(
            futures::stream::iter(pages),
            &sink,
            eo_opts(store.clone(), "k", 0),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("write_mode: overwrite"), "{err}");
        assert!(sink.0.rows().is_empty());
        assert!(store.get("k").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn exactly_once_writes_pages_and_persists_wrapped_state() {
        let pages = vec![
            Ok(StreamPage {
                records: vec![json!({"id": 1})],
                bookmark: Some(json!("b1")),
            }),
            Ok(StreamPage {
                records: vec![json!({"id": 2})],
                bookmark: Some(json!("b2")),
            }),
        ];
        let sink = IdempotentMockSink::new();
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let r = run_stream(
            futures::stream::iter(pages),
            &sink,
            eo_opts(store.clone(), "k", 0),
        )
        .await
        .unwrap();
        assert_eq!(r.records_written, 2);
        let (bm, seq) = crate::idempotency::unwrap_state(&store.get("k").await.unwrap().unwrap());
        assert_eq!(bm, Some(json!("b2")));
        assert_eq!(seq, 2);
        // The committed token embeds the page's resume bookmark (sink-anchored
        // resume) — sequence and bookmark both recoverable from the sink.
        let token = sink.last_committed_token("k").await.unwrap().unwrap();
        assert_eq!(
            crate::idempotency::parse_token_parts(&token),
            Some((2, Some(json!("b2"))))
        );
    }

    #[tokio::test]
    async fn exactly_once_skips_already_committed_pages_on_resume() {
        let sink = IdempotentMockSink::new();
        // Run 1: commit page seq 1 directly (simulate crash: state lost).
        sink.write_batch_idempotent(
            &[json!({"id": 1})],
            "k",
            &crate::idempotency::format_token(1),
        )
        .await
        .unwrap();
        assert_eq!(sink.rows().len(), 1);
        // Run 2 (resume): fresh state, full replay. Page 1 must be skipped.
        let pages = vec![
            Ok(StreamPage {
                records: vec![json!({"id": 1})],
                bookmark: Some(json!("b1")),
            }),
            Ok(StreamPage {
                records: vec![json!({"id": 2})],
                bookmark: Some(json!("b2")),
            }),
        ];
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let r = run_stream(futures::stream::iter(pages), &sink, eo_opts(store, "k", 0))
            .await
            .unwrap();
        assert_eq!(r.records_written, 1);
        let rows = sink.rows();
        assert_eq!(
            rows.len(),
            2,
            "exactly one row per id — no duplicate of id=1"
        );
        assert_eq!(rows.iter().filter(|v| v["id"] == 1).count(), 1);
    }

    #[tokio::test]
    async fn exactly_once_rejects_non_idempotent_sink() {
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![];
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let r = run_stream(
            futures::stream::iter(pages),
            &MockSink::new(),
            eo_opts(store, "k", 0),
        )
        .await;
        assert!(matches!(r, Err(FaucetError::Config(_))));
    }

    #[tokio::test]
    async fn exactly_once_rejects_missing_state_store() {
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![];
        let opts =
            RunStreamOptions::new().with_delivery(crate::idempotency::DeliveryMode::ExactlyOnce);
        let r = run_stream(
            futures::stream::iter(pages),
            &IdempotentMockSink::new(),
            opts,
        )
        .await;
        assert!(matches!(r, Err(FaucetError::Config(_))));
    }

    /// A sink that is not atomic-watermark capable but is *configured* to
    /// dedup by key (`write_mode: upsert` + `key`).
    struct KeyedMockSink(MockSink);
    #[async_trait]
    impl Sink for KeyedMockSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.0.write_batch(records).await
        }
        fn dedups_by_key(&self) -> bool {
            true
        }
        fn supported_write_modes(&self) -> &'static [crate::write_mode::WriteMode] {
            &[
                crate::write_mode::WriteMode::Append,
                crate::write_mode::WriteMode::Upsert,
                crate::write_mode::WriteMode::Delete,
            ]
        }
    }

    #[tokio::test]
    async fn exactly_once_keyed_upsert_mechanism_uses_plain_write_path() {
        // A non-deterministic source + keyed-upsert sink is accepted under
        // `delivery: exactly_once` (effectively-once via keyed dedup, #292):
        // records flow through the ordinary write path and the bookmark is
        // persisted bare (no wrapped seq — there is no atomic watermark).
        let sink = KeyedMockSink(MockSink::new());
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let pages = vec![Ok(StreamPage {
            records: vec![json!({"id": 1})],
            bookmark: Some(json!("b1")),
        })];
        let opts = eo_opts(store.clone(), "k", 0)
            .with_replay_guarantee(crate::idempotency::ReplayGuarantee::NonDeterministic);
        let r = run_stream(futures::stream::iter(pages), &sink, opts)
            .await
            .unwrap();
        assert_eq!(r.records_written, 1);
        assert_eq!(sink.0.written(), vec![json!({"id": 1})]);
        // Bare bookmark, not the exactly-once wrapper.
        assert_eq!(
            store
                .get("k")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("b1"))
        );
    }

    #[tokio::test]
    async fn exactly_once_rejects_non_deterministic_source_without_keyed_dedup() {
        // Atomic-capable sink, but the declared replay guarantee is
        // non-deterministic and no keyed dedup is configured: page-skip
        // correctness cannot be upheld, so the run is rejected with a hint
        // toward keyed upsert.
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![];
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let opts = eo_opts(store, "k", 0)
            .with_replay_guarantee(crate::idempotency::ReplayGuarantee::NonDeterministic);
        let r = run_stream(
            futures::stream::iter(pages),
            &IdempotentMockSink::new(),
            opts,
        )
        .await;
        match r {
            Err(FaucetError::Config(msg)) => {
                assert!(msg.contains("write_mode: upsert"), "hint present: {msg}")
            }
            other => panic!("expected Config error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn exactly_once_rejects_plain_sink_with_mechanism_hint() {
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![];
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let r = run_stream(
            futures::stream::iter(pages),
            &MockSink::new(),
            eo_opts(store, "k", 0),
        )
        .await;
        match r {
            Err(FaucetError::Config(msg)) => assert!(
                msg.contains("provides neither"),
                "names both mechanisms: {msg}"
            ),
            other => panic!("expected Config error, got {other:?}"),
        }
    }

    /// A source whose natural key changed: it names the key it used before.
    struct RenamedKeySource {
        applied: std::sync::Mutex<Vec<Value>>,
    }
    #[async_trait]
    impl Source for RenamedKeySource {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![json!({"id": 1})])
        }
        fn state_key(&self) -> Option<String> {
            Some("src:new".to_string())
        }
        fn legacy_state_keys(&self) -> Vec<String> {
            vec!["src:old".to_string()]
        }
        async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
            self.applied.lock().unwrap().push(bookmark);
            Ok(())
        }
    }

    #[tokio::test]
    async fn pipeline_run_moves_a_bookmark_from_a_legacy_key() {
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        store.put("src:old", &json!("old-pos")).await.unwrap();
        let source = RenamedKeySource {
            applied: std::sync::Mutex::new(Vec::new()),
        };
        Pipeline::new(&source, &MockSink::new())
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();
        assert_eq!(*source.applied.lock().unwrap(), vec![json!("old-pos")]);
        assert!(
            store.get("src:old").await.unwrap().is_none(),
            "old key removed"
        );

        // The current key wins once it holds a bookmark.
        store.put("src:old", &json!("stale")).await.unwrap();
        let again = RenamedKeySource {
            applied: std::sync::Mutex::new(Vec::new()),
        };
        Pipeline::new(&again, &MockSink::new())
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();
        assert_ne!(*again.applied.lock().unwrap(), vec![json!("stale")]);
    }

    /// Deterministic-replay source that records every applied bookmark and
    /// then streams one page — used to prove sink-anchored resume.
    struct AnchorRecordingSource {
        applied: std::sync::Mutex<Vec<Value>>,
    }
    #[async_trait]
    impl Source for AnchorRecordingSource {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![json!({"id": 10})])
        }
        async fn fetch_with_context_incremental(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
            Ok((vec![json!({"id": 10})], Some(json!("after"))))
        }
        fn state_key(&self) -> Option<String> {
            Some("anchor_key".to_string())
        }
        async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
            self.applied.lock().unwrap().push(bookmark);
            Ok(())
        }
        fn supports_exactly_once(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn pipeline_run_anchors_resume_at_sink_embedded_bookmark() {
        // Crash window: the sink durably committed page seq 5 (token embeds
        // its bookmark) but the state store only persisted seq 4. On resume
        // the pipeline must re-anchor the source at the sink's embedded
        // position — the state bookmark is applied first, then overridden —
        // and continue numbering from the sink's sequence (no skips, no
        // duplicates, no reliance on replayed page boundaries).
        let source = AnchorRecordingSource {
            applied: std::sync::Mutex::new(Vec::new()),
        };
        let sink = IdempotentMockSink::new();
        sink.tokens.lock().unwrap().insert(
            "anchor_key".to_string(),
            crate::idempotency::format_token_with_bookmark(5, Some(&json!("sink-pos"))),
        );
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        store
            .put(
                "anchor_key",
                &crate::idempotency::wrap_state(Some(&json!("state-pos")), 4),
            )
            .await
            .unwrap();

        let r = Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .with_delivery(crate::idempotency::DeliveryMode::ExactlyOnce)
            .run()
            .await
            .unwrap();

        assert_eq!(
            *source.applied.lock().unwrap(),
            vec![json!("state-pos"), json!("sink-pos")],
            "state bookmark applied, then overridden by the sink anchor"
        );
        // The replayed page is written (it is *after* the anchored position),
        // committed at seq 6 — not skipped by the stale count.
        assert_eq!(r.records_written, 1);
        let token = sink
            .last_committed_token("anchor_key")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            crate::idempotency::parse_token_parts(&token),
            Some((6, Some(json!("after"))))
        );
        let (bm, seq) =
            crate::idempotency::unwrap_state(&store.get("anchor_key").await.unwrap().unwrap());
        assert_eq!((bm, seq), (Some(json!("after")), 6));
    }

    /// An idempotent sink that counts the adoption hook calls.
    struct AdoptionProbeSink {
        inner: IdempotentMockSink,
        legacy_reads: std::sync::atomic::AtomicUsize,
        keyed: bool,
    }
    #[async_trait]
    impl Sink for AdoptionProbeSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.inner.write_batch(records).await
        }
        fn supports_idempotent_writes(&self) -> bool {
            true
        }
        fn dedups_by_key(&self) -> bool {
            self.keyed
        }
        async fn write_batch_idempotent(
            &self,
            records: &[Value],
            scope: &str,
            token: &str,
        ) -> Result<usize, FaucetError> {
            self.inner
                .write_batch_idempotent(records, scope, token)
                .await
        }
        async fn last_committed_token(&self, scope: &str) -> Result<Option<String>, FaucetError> {
            self.inner.last_committed_token(scope).await
        }
        async fn legacy_committed_token(
            &self,
            _scope: &str,
        ) -> Result<Option<String>, FaucetError> {
            self.legacy_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(None)
        }
    }

    #[tokio::test]
    async fn a_keyed_upsert_run_never_calls_the_adoption_hooks() {
        // A source that cannot replay deterministically with a keyed sink is
        // the keyed-upsert mechanism: no watermark is read or written, so no
        // token table is created and no legacy row can refuse the run.
        struct NonReplayable;
        #[async_trait]
        impl Source for NonReplayable {
            async fn fetch_with_context(
                &self,
                _c: &std::collections::HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                Ok(vec![json!({"id": 1})])
            }
            fn state_key(&self) -> Option<String> {
                Some("keyed_key".to_string())
            }
        }
        let probe = |keyed| AdoptionProbeSink {
            inner: IdempotentMockSink::new(),
            legacy_reads: std::sync::atomic::AtomicUsize::new(0),
            keyed,
        };
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let keyed = probe(true);
        Pipeline::new(&NonReplayable, &keyed)
            .with_state_store(Arc::clone(&store))
            .with_delivery(crate::idempotency::DeliveryMode::ExactlyOnce)
            .run()
            .await
            .unwrap();
        assert_eq!(
            keyed.legacy_reads.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a keyed-upsert run must not read the legacy watermark"
        );

        // Control: the watermark mechanism (deterministic source) does.
        let source = AnchorRecordingSource {
            applied: std::sync::Mutex::new(Vec::new()),
        };
        let wm = probe(false);
        Pipeline::new(&source, &wm)
            .with_state_store(Arc::new(crate::state::MemoryStateStore::new()))
            .with_delivery(crate::idempotency::DeliveryMode::ExactlyOnce)
            .run()
            .await
            .unwrap();
        assert_eq!(wm.legacy_reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn pipeline_refuses_a_damaged_watermark_without_advancing_state() {
        let source = AnchorRecordingSource {
            applied: std::sync::Mutex::new(Vec::new()),
        };
        let sink = IdempotentMockSink::new();
        sink.tokens.lock().unwrap().insert(
            "anchor_key".to_string(),
            format!("{}#damaged-bookmark", crate::idempotency::format_token(5)),
        );
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let prior = crate::idempotency::wrap_state(Some(&json!("state-pos")), 4);
        store.put("anchor_key", &prior).await.unwrap();

        let Err(error) = Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .with_delivery(crate::idempotency::DeliveryMode::ExactlyOnce)
            .run()
            .await
        else {
            panic!("damaged watermark should fail the run");
        };

        let message = error.to_string();
        assert!(message.contains("watermark") && message.contains("malformed"));
        assert!(!message.contains("damaged-bookmark"));
        assert_eq!(store.get("anchor_key").await.unwrap(), Some(prior));
    }

    #[tokio::test]
    async fn pipeline_run_ignores_sink_token_behind_state_seq() {
        // Sink watermark at seq 4, state already at seq 4 — nothing to anchor;
        // the source resumes from the state bookmark only.
        let source = AnchorRecordingSource {
            applied: std::sync::Mutex::new(Vec::new()),
        };
        let sink = IdempotentMockSink::new();
        sink.tokens.lock().unwrap().insert(
            "anchor_key".to_string(),
            crate::idempotency::format_token_with_bookmark(4, Some(&json!("sink-pos"))),
        );
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        store
            .put(
                "anchor_key",
                &crate::idempotency::wrap_state(Some(&json!("state-pos")), 4),
            )
            .await
            .unwrap();
        Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .with_delivery(crate::idempotency::DeliveryMode::ExactlyOnce)
            .run()
            .await
            .unwrap();
        assert_eq!(*source.applied.lock().unwrap(), vec![json!("state-pos")]);
    }

    #[tokio::test]
    async fn pipeline_run_legacy_bare_token_falls_back_to_skip_path() {
        // A pre-upgrade watermark (bare seq, no embedded bookmark) cannot
        // anchor; the skip path applies: the replayed page (seq 1 ≤ committed
        // 1) is skipped, nothing double-written.
        let source = AnchorRecordingSource {
            applied: std::sync::Mutex::new(Vec::new()),
        };
        let sink = IdempotentMockSink::new();
        sink.tokens.lock().unwrap().insert(
            "anchor_key".to_string(),
            crate::idempotency::format_token(1),
        );
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let r = Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .with_delivery(crate::idempotency::DeliveryMode::ExactlyOnce)
            .run()
            .await
            .unwrap();
        assert!(source.applied.lock().unwrap().is_empty());
        assert_eq!(r.records_written, 0, "page 1 already committed → skipped");
        assert!(sink.rows().is_empty());
    }

    /// [`AnchorRecordingSource`] that orders its (numeric) positions.
    struct OrderedAnchorSource(AnchorRecordingSource);
    #[async_trait]
    impl Source for OrderedAnchorSource {
        async fn fetch_with_context(
            &self,
            context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            self.0.fetch_with_context(context).await
        }
        async fn fetch_with_context_incremental(
            &self,
            context: &std::collections::HashMap<String, Value>,
        ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
            self.0.fetch_with_context_incremental(context).await
        }
        fn state_key(&self) -> Option<String> {
            self.0.state_key()
        }
        async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
            self.0.apply_start_bookmark(bookmark).await
        }
        fn supports_exactly_once(&self) -> bool {
            true
        }
        fn position_le(&self, a: &Value, b: &Value) -> Option<bool> {
            Some(a.as_i64()? <= b.as_i64()?)
        }
    }

    /// An idempotent sink whose page write fails (a crash right after the run
    /// start): the state store shows what the run wrote before it.
    struct CrashingSink(IdempotentMockSink);
    #[async_trait]
    impl Sink for CrashingSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.0.write_batch(records).await
        }
        fn supports_idempotent_writes(&self) -> bool {
            true
        }
        async fn write_batch_idempotent(
            &self,
            _records: &[Value],
            _scope: &str,
            _token: &str,
        ) -> Result<usize, FaucetError> {
            Err(FaucetError::Sink("crash".into()))
        }
        async fn last_committed_token(&self, scope: &str) -> Result<Option<String>, FaucetError> {
            self.0.last_committed_token(scope).await
        }
    }

    fn ordered_source() -> OrderedAnchorSource {
        OrderedAnchorSource(AnchorRecordingSource {
            applied: std::sync::Mutex::new(Vec::new()),
        })
    }

    async fn exactly_once_run(
        source: &dyn Source,
        sink: &dyn Sink,
        store: &Arc<dyn StateStore>,
    ) -> Result<PipelineResult, FaucetError> {
        Pipeline::new(source, sink)
            .with_state_store(Arc::clone(store))
            .with_delivery(crate::idempotency::DeliveryMode::ExactlyOnce)
            .run()
            .await
    }

    /// R392: the normal at-least-once -> exactly-once migration. A bare state
    /// is rewritten as the envelope before the first sink write, so a crash
    /// after that page committed (token written, state not) finds an envelope
    /// and re-anchors at the token: no duplicate page.
    #[tokio::test]
    async fn an_at_least_once_to_exactly_once_crash_window_reanchors_without_duplicates() {
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        store.put("anchor_key", &json!(9)).await.unwrap();
        let crash = CrashingSink(IdempotentMockSink::new());
        assert!(
            exactly_once_run(&ordered_source(), &crash, &store)
                .await
                .is_err()
        );
        let (bm, seq) =
            crate::idempotency::unwrap_state(&store.get("anchor_key").await.unwrap().unwrap());
        assert_eq!((bm, seq), (Some(json!(9)), 0), "converted before the write");
        assert!(crate::idempotency::is_eo_envelope(
            &crate::state_version::peel_versioned(&store.get("anchor_key").await.unwrap().unwrap())
        ));

        // The page committed, but the process died before the state write.
        let sink = IdempotentMockSink::new();
        sink.tokens.lock().unwrap().insert(
            "anchor_key".to_string(),
            crate::idempotency::format_token_with_bookmark(1, Some(&json!(10))),
        );
        let source = ordered_source();
        exactly_once_run(&source, &sink, &store).await.unwrap();
        assert_eq!(
            *source.0.applied.lock().unwrap(),
            vec![json!(9), json!(10)],
            "re-anchored at the token's position"
        );
        let token = sink
            .last_committed_token("anchor_key")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            crate::idempotency::parse_token_parts(&token).map(|(seq, _)| seq),
            Some(2),
            "numbering continues past the committed page"
        );
    }

    /// R392: exactly-once -> at-least-once -> exactly-once. The state holds a
    /// bare bookmark newer than the (old) token: the source is not rewound.
    #[tokio::test]
    async fn returning_to_exactly_once_after_at_least_once_does_not_rewind_the_source() {
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        store.put("anchor_key", &json!(50)).await.unwrap();
        let sink = CrashingSink(IdempotentMockSink::new());
        sink.0.tokens.lock().unwrap().insert(
            "anchor_key".to_string(),
            crate::idempotency::format_token_with_bookmark(5, Some(&json!(20))),
        );
        let source = ordered_source();
        assert!(exactly_once_run(&source, &sink, &store).await.is_err());
        assert_eq!(*source.0.applied.lock().unwrap(), vec![json!(50)]);
        let (bm, seq) =
            crate::idempotency::unwrap_state(&store.get("anchor_key").await.unwrap().unwrap());
        assert_eq!(
            (bm, seq),
            (Some(json!(50)), 5),
            "the newer state position kept, the sink's sequence adopted"
        );

        // A bare state older than the token is the migration crash window of
        // an older binary: the token's position wins.
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        store.put("anchor_key", &json!(5)).await.unwrap();
        let source = ordered_source();
        assert!(exactly_once_run(&source, &sink, &store).await.is_err());
        assert_eq!(
            *source.0.applied.lock().unwrap(),
            vec![json!(5), json!(20)],
            "state at or before the token: re-anchored"
        );
    }

    /// R392: a source that cannot order positions never rewinds a bare state.
    #[tokio::test]
    async fn an_unordered_source_keeps_a_bare_state_and_adopts_the_sequence() {
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        store.put("anchor_key", &json!("state-pos")).await.unwrap();
        let sink = IdempotentMockSink::new();
        sink.tokens.lock().unwrap().insert(
            "anchor_key".to_string(),
            crate::idempotency::format_token_with_bookmark(5, Some(&json!("sink-pos"))),
        );
        let source = AnchorRecordingSource {
            applied: std::sync::Mutex::new(Vec::new()),
        };
        exactly_once_run(&source, &sink, &store).await.unwrap();
        assert_eq!(*source.applied.lock().unwrap(), vec![json!("state-pos")]);
        let token = sink
            .last_committed_token("anchor_key")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            crate::idempotency::parse_token_parts(&token).map(|(seq, _)| seq),
            Some(6)
        );
    }

    /// R391: a sequence-only watermark two or more pages ahead of the state is
    /// refused before anything is written or any state moves; one page ahead is
    /// the accepted legacy skip (covered by the tests above and the cli's
    /// legacy_watermark_resume).
    #[tokio::test]
    async fn run_stream_refuses_a_seq_only_watermark_three_pages_ahead() {
        let sink = IdempotentMockSink::new();
        sink.tokens
            .lock()
            .unwrap()
            .insert("k".to_string(), crate::idempotency::format_token(3));
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let pages = vec![Ok(StreamPage {
            records: vec![json!({"id": 1})],
            bookmark: Some(json!("b1")),
        })];
        let err = run_stream(
            futures::stream::iter(pages),
            &sink,
            eo_opts(Arc::clone(&store), "k", 0),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("3") && err.contains("resume position"),
            "{err}"
        );
        assert!(sink.rows().is_empty(), "nothing written");
        assert!(store.get("k").await.unwrap().is_none(), "no state change");
    }

    // ── StreamPage / batch_size tests ───────────────────────────────────────

    /// The usage meter (#704) sees every record and byte the source yielded
    /// and the sink accepted, through the instrumented decorators the
    /// pipeline installs — no connector code involved.
    #[tokio::test]
    async fn usage_meter_counts_records_and_bytes_through_the_run() {
        let records = vec![
            json!({"id": 1, "name": "alice"}),
            json!({"id": 2, "name": "bob"}),
        ];
        let source = MockSource(records.clone());
        let sink = MockSink::new();
        let meter = Arc::new(crate::usage::UsageMeter::new());
        Pipeline::new(&source, &sink)
            .with_name("p")
            .with_row("r")
            .with_usage_meter(Arc::clone(&meter))
            .run()
            .await
            .unwrap();
        let snap = meter.snapshot();
        assert_eq!(snap.records_read, 2);
        assert_eq!(snap.records_written, 2);
        let bytes = crate::usage::estimate_page_bytes(&records);
        assert_eq!(snap.bytes_read, bytes);
        assert_eq!(snap.bytes_written, bytes);
        assert_eq!(sink.written().len(), 2);
    }

    struct ThrottlingSource(crate::observability::RecorderSlot);

    #[async_trait]
    impl Source for ThrottlingSource {
        async fn fetch_with_context(
            &self,
            _ctx: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            self.0.throttled();
            if let Some(r) = self.0.recorder() {
                r.throttle_wait(std::time::Duration::from_secs(2));
            }
            Ok(vec![json!({"id": 1})])
        }
        fn set_roundtrip_recorder(&self, recorder: Arc<crate::observability::RoundtripRecorder>) {
            self.0.install(recorder);
        }
    }

    /// Throttling a connector reports reaches the run's usage meter, and a run
    /// that spent most of its time waiting takes the warning branch (#734).
    #[tokio::test]
    async fn source_throttling_lands_on_the_usage_meter() {
        let source = ThrottlingSource(crate::observability::RecorderSlot::new());
        let sink = MockSink::new();
        let meter = Arc::new(crate::usage::UsageMeter::new());
        Pipeline::new(&source, &sink)
            .with_name("p")
            .with_usage_meter(Arc::clone(&meter))
            .run()
            .await
            .unwrap();
        let snap = meter.snapshot();
        assert_eq!(snap.throttled, 1);
        assert!((snap.throttle_wait_secs - 2.0).abs() < 1e-9);
    }

    #[test]
    fn stream_page_constructs() {
        let page = StreamPage {
            records: vec![json!({"id": 1})],
            bookmark: Some(json!("2026-05-18")),
        };
        assert_eq!(page.records.len(), 1);
        assert_eq!(page.bookmark, Some(json!("2026-05-18")));
    }

    #[test]
    fn validate_batch_size_accepts_zero_as_no_batching_sentinel() {
        // 0 means "do not batch — emit/accept the whole result set in one page".
        assert_eq!(validate_batch_size(0).unwrap(), 0);
    }

    #[test]
    fn validate_batch_size_rejects_too_large() {
        let err = validate_batch_size(MAX_BATCH_SIZE + 1).unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }

    #[test]
    fn validate_batch_size_accepts_one() {
        assert_eq!(validate_batch_size(1).unwrap(), 1);
    }

    #[test]
    fn validate_batch_size_accepts_max() {
        assert_eq!(validate_batch_size(MAX_BATCH_SIZE).unwrap(), MAX_BATCH_SIZE);
    }

    // Compile-time invariant: DEFAULT_BATCH_SIZE must be within [1, MAX_BATCH_SIZE].
    const _: () = {
        assert!(DEFAULT_BATCH_SIZE >= 1);
        assert!(DEFAULT_BATCH_SIZE <= MAX_BATCH_SIZE);
    };

    // ── Batch mode tests ────────────────────────────────────────────────────

    #[tokio::test]
    async fn batch_pipeline_writes_all_records() {
        let source = MockSource(vec![json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]);
        let sink = MockSink::new();

        let result = Pipeline::new(&source, &sink).run().await.unwrap();

        assert_eq!(result.records_written, 3);
        assert!(result.bookmark.is_none());
        assert_eq!(sink.written().len(), 3);
    }

    #[tokio::test]
    async fn batch_pipeline_returns_bookmark() {
        let source = IncrementalSource {
            records: vec![json!({"id": 1, "ts": "2024-12-01"})],
            bookmark: json!("2024-12-01"),
        };
        let sink = MockSink::new();

        let result = Pipeline::new(&source, &sink).run().await.unwrap();

        assert_eq!(result.records_written, 1);
        assert_eq!(result.bookmark, Some(json!("2024-12-01")));
    }

    #[tokio::test]
    async fn batch_pipeline_empty_source() {
        let source = MockSource(vec![]);
        let sink = MockSink::new();

        let result = Pipeline::new(&source, &sink).run().await.unwrap();

        assert_eq!(result.records_written, 0);
        assert!(sink.written().is_empty());
    }

    #[tokio::test]
    async fn batch_pipeline_source_error_propagates() {
        let source = FailingSource;
        let sink = MockSink::new();

        let result = Pipeline::new(&source, &sink).run().await;
        assert!(result.is_err());
        assert!(sink.written().is_empty());
    }

    #[tokio::test]
    async fn batch_pipeline_sink_error_propagates() {
        let source = MockSource(vec![json!({"id": 1})]);
        let sink = FailingSink;

        let result = Pipeline::new(&source, &sink).run().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn batch_pipeline_with_trait_objects() {
        let source: Box<dyn Source> = Box::new(MockSource(vec![json!({"id": 1})]));
        let sink: Box<dyn Sink> = Box::new(MockSink::new());

        let result = Pipeline::new(source.as_ref(), sink.as_ref())
            .run()
            .await
            .unwrap();

        assert_eq!(result.records_written, 1);
    }

    // ── Streaming mode tests ────────────────────────────────────────────────

    #[tokio::test]
    async fn the_lease_loss_token_can_be_read_back_to_re_scope_spawned_tasks() {
        assert!(current_lease_loss().is_none());
        let lost = tokio_util::sync::CancellationToken::new();
        with_lease_loss(Some(lost.clone()), async {
            let seen = current_lease_loss().expect("installed");
            assert!(check_lease_admission().is_ok());
            lost.cancel();
            assert!(seen.is_cancelled());
            assert!(check_lease_admission().is_err());
            // A spawned task starts without it until it is re-scoped.
            let inner = tokio::spawn(async { current_lease_loss().is_none() })
                .await
                .unwrap();
            assert!(inner);
            let rescoped = tokio::spawn(with_lease_loss(Some(seen), async {
                check_lease_admission().is_err()
            }))
            .await
            .unwrap();
            assert!(rescoped);
        })
        .await;
    }

    #[tokio::test]
    async fn lease_loss_while_polling_refuses_the_page_and_terminal_flush() {
        let lost = tokio_util::sync::CancellationToken::new();
        let cooperative = tokio_util::sync::CancellationToken::new();
        let page = Box::pin(futures::stream::once(async {
            lost.cancel();
            cooperative.cancel();
            Ok(StreamPage {
                records: vec![json!({"id": 1})],
                bookmark: Some(json!(1)),
            })
        }));
        let sink = FlushTrackingSink::new();

        let result = with_lease_loss(
            Some(lost.clone()),
            run_stream(
                page,
                &sink,
                RunStreamOptions::new().with_cancel(cooperative.clone()),
            ),
        )
        .await;
        assert!(matches!(result, Err(FaucetError::State(_))), "{result:?}");
        assert!(sink.written().is_empty());
        assert_eq!(sink.flush_count(), 0);
    }

    #[tokio::test]
    async fn stream_pipeline_writes_pages() {
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![
            Ok(StreamPage {
                records: vec![json!({"id": 1}), json!({"id": 2})],
                bookmark: None,
            }),
            Ok(StreamPage {
                records: vec![json!({"id": 3})],
                bookmark: None,
            }),
        ];
        let stream = futures::stream::iter(pages);
        let sink = MockSink::new();

        let result = run_stream(stream, &sink, RunStreamOptions::new())
            .await
            .unwrap();

        assert_eq!(result.records_written, 3);
        assert!(result.bookmark.is_none());
        assert_eq!(sink.written().len(), 3);
    }

    #[tokio::test]
    async fn stream_pipeline_flushes_sink_on_source_error() {
        // Regression for #78/#3: a mid-stream source error must not skip the
        // sink flush. Without flushing, a buffered sink (e.g. Parquet, whose
        // footer is only written on flush) loses everything written so far.
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![
            Ok(StreamPage {
                records: vec![json!({"id": 1}), json!({"id": 2})],
                bookmark: None,
            }),
            Err(FaucetError::Source("transient blip mid-stream".into())),
        ];
        let stream = futures::stream::iter(pages);
        let sink = FlushTrackingSink::new();

        let result = run_stream(stream, &sink, RunStreamOptions::new()).await;

        // The original source error must still propagate.
        assert!(matches!(result, Err(FaucetError::Source(_))));
        // The good page must have been written before the error.
        assert_eq!(sink.written().len(), 2);
        // Crucially, the sink must have been flushed on the error path.
        assert!(
            sink.flush_count() >= 1,
            "sink must be flushed on the error path so partial output is durable"
        );
    }

    #[tokio::test]
    async fn stream_pipeline_flushes_sink_on_cancel() {
        // #146 H16: a cooperative cancellation mid-run must stop polling, flush
        // the sink (so a Parquet footer / S3 multipart is completed rather than
        // orphaned), and return the partial result — NOT drop the run future,
        // which would flush nothing.
        use tokio_util::sync::CancellationToken;

        // One page, then block forever — the only way out is the cancel token.
        let stream = Box::pin(async_stream::stream! {
            yield Ok(StreamPage {
                records: vec![json!({"id": 1}), json!({"id": 2})],
                bookmark: None,
            });
            futures::future::pending::<()>().await;
        });
        let sink = FlushTrackingSink::new();

        let token = CancellationToken::new();
        let canceller = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            canceller.cancel();
        });

        let result = run_stream(stream, &sink, RunStreamOptions::new().with_cancel(token))
            .await
            .expect("a cooperative cancel returns Ok with the partial result");

        // The page written before cancellation survives, and the sink was
        // flushed so that output is durable.
        assert_eq!(result.records_written, 2);
        assert_eq!(sink.written().len(), 2);
        assert!(
            sink.flush_count() >= 1,
            "sink must be flushed on the cancel path so partial output is durable"
        );
    }

    #[tokio::test]
    async fn stream_pipeline_empty() {
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![];
        let stream = futures::stream::iter(pages);
        let sink = MockSink::new();

        let result = run_stream(stream, &sink, RunStreamOptions::new())
            .await
            .unwrap();

        assert_eq!(result.records_written, 0);
    }

    #[tokio::test]
    async fn stream_pipeline_skips_empty_pages() {
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![
            Ok(StreamPage {
                records: vec![json!({"id": 1})],
                bookmark: None,
            }),
            Ok(StreamPage {
                records: vec![],
                bookmark: None,
            }),
            Ok(StreamPage {
                records: vec![json!({"id": 2})],
                bookmark: None,
            }),
        ];
        let stream = futures::stream::iter(pages);
        let sink = MockSink::new();

        let result = run_stream(stream, &sink, RunStreamOptions::new())
            .await
            .unwrap();

        assert_eq!(result.records_written, 2);
    }

    #[tokio::test]
    async fn stream_pipeline_error_in_page_propagates() {
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![
            Ok(StreamPage {
                records: vec![json!({"id": 1})],
                bookmark: None,
            }),
            Err(FaucetError::HttpStatus {
                status: 500,
                url: "https://example.com".into(),
                body: "Internal Server Error".into(),
            }),
        ];
        let stream = futures::stream::iter(pages);
        let sink = MockSink::new();

        let result = run_stream(stream, &sink, RunStreamOptions::new()).await;
        assert!(result.is_err());
        // First page was written before the error
        assert_eq!(sink.written().len(), 1);
    }

    #[tokio::test]
    async fn stream_pipeline_sink_error_propagates() {
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": 1})],
            bookmark: None,
        })];
        let stream = futures::stream::iter(pages);
        let sink = FailingSink;

        let result = run_stream(stream, &sink, RunStreamOptions::new()).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn stream_pipeline_with_trait_object_sink() {
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": 1})],
            bookmark: None,
        })];
        let stream = futures::stream::iter(pages);
        let sink: Box<dyn Sink> = Box::new(MockSink::new());

        let result = run_stream(stream, sink.as_ref(), RunStreamOptions::new())
            .await
            .unwrap();
        assert_eq!(result.records_written, 1);
    }

    #[tokio::test]
    async fn stream_pipeline_persists_bookmark_when_page_carries_one() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![
            Ok(StreamPage {
                records: vec![json!({"id": 1})],
                bookmark: None,
            }),
            Ok(StreamPage {
                records: vec![json!({"id": 2})],
                bookmark: Some(json!("checkpoint-final")),
            }),
        ];
        let stream = futures::stream::iter(pages);
        let sink = MockSink::new();

        let result = run_stream(
            stream,
            &sink,
            RunStreamOptions::new().with_state(Arc::clone(&store), "k"),
        )
        .await
        .unwrap();

        assert_eq!(result.records_written, 2);
        assert_eq!(result.bookmark, Some(json!("checkpoint-final")));
        assert_eq!(
            store
                .get("k")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("checkpoint-final"))
        );
    }

    #[tokio::test]
    async fn stream_pipeline_persists_per_page_bookmarks() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![
            Ok(StreamPage {
                records: vec![json!({"id": 1})],
                bookmark: Some(json!("tx-1")),
            }),
            Ok(StreamPage {
                records: vec![json!({"id": 2})],
                bookmark: Some(json!("tx-2")),
            }),
        ];
        let stream = futures::stream::iter(pages);
        let sink = MockSink::new();

        run_stream(
            stream,
            &sink,
            RunStreamOptions::new().with_state(Arc::clone(&store), "k"),
        )
        .await
        .unwrap();

        // Latest per-page bookmark wins.
        assert_eq!(
            store
                .get("k")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("tx-2"))
        );
    }

    // ── State-store integration tests ───────────────────────────────────────

    use crate::state::{FileStateStore, MemoryStateStore, StateStore};
    use std::sync::Arc;
    use tempfile::TempDir;

    /// Source that opts into state persistence. It records the bookmark it
    /// received via `apply_start_bookmark` so tests can verify the pipeline
    /// pushed the stored value back into it on resume.
    struct StatefulSource {
        key: String,
        records: Vec<Value>,
        new_bookmark: Value,
        seen_bookmark: std::sync::Mutex<Option<Value>>,
    }

    impl StatefulSource {
        fn new(key: &str, records: Vec<Value>, new_bookmark: Value) -> Self {
            Self {
                key: key.into(),
                records,
                new_bookmark,
                seen_bookmark: std::sync::Mutex::new(None),
            }
        }
        fn observed_start(&self) -> Option<Value> {
            self.seen_bookmark.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl Source for StatefulSource {
        async fn fetch_with_context(
            &self,
            _ctx: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(self.records.clone())
        }
        async fn fetch_with_context_incremental(
            &self,
            _ctx: &std::collections::HashMap<String, Value>,
        ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
            Ok((self.records.clone(), Some(self.new_bookmark.clone())))
        }
        fn state_key(&self) -> Option<String> {
            Some(self.key.clone())
        }
        async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
            *self.seen_bookmark.lock().unwrap() = Some(bookmark);
            Ok(())
        }
    }

    #[tokio::test]
    async fn pipeline_with_state_store_persists_bookmark_after_sink() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let source = StatefulSource::new(
            "github_issues",
            vec![json!({"id": 1, "ts": "2026-05-01"})],
            json!("2026-05-01"),
        );
        let sink = MockSink::new();
        let result = Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();

        assert_eq!(result.records_written, 1);
        assert_eq!(result.bookmark, Some(json!("2026-05-01")));
        // Stored value matches what the source returned.
        let stored = store
            .get("github_issues")
            .await
            .unwrap()
            .map(|v| crate::state_version::peel_versioned(&v));
        assert_eq!(stored, Some(json!("2026-05-01")));
    }

    #[tokio::test]
    async fn pipeline_with_state_store_resumes_from_stored_bookmark() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        store
            .put("github_issues", &json!("2026-04-30"))
            .await
            .unwrap();

        let source =
            StatefulSource::new("github_issues", vec![json!({"id": 2})], json!("2026-05-01"));
        let sink = MockSink::new();
        Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();

        // The pipeline pushed the previously-stored bookmark back into the source.
        assert_eq!(source.observed_start(), Some(json!("2026-04-30")));
        // And then overwrote it with the new value from this run.
        assert_eq!(
            store
                .get("github_issues")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("2026-05-01"))
        );
    }

    #[tokio::test]
    async fn an_exactly_once_state_resumes_an_at_least_once_run_from_its_bookmark() {
        for versioned in [false, true] {
            let source =
                StatefulSource::new("eo_then_alo", vec![json!({"id": 2})], json!("2026-05-02"));
            let eo = crate::idempotency::wrap_state(Some(&json!("2026-05-01")), 7);
            let stored = if versioned {
                crate::state_version::wrap_versioned(
                    source.connector_name(),
                    source.state_schema(),
                    &eo,
                )
            } else {
                eo
            };
            let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
            store.put("eo_then_alo", &stored).await.unwrap();
            let sink = MockSink::new();
            Pipeline::new(&source, &sink)
                .with_state_store(Arc::clone(&store))
                .run()
                .await
                .unwrap();
            assert_eq!(source.observed_start(), Some(json!("2026-05-01")));
        }
    }

    #[tokio::test]
    async fn an_exactly_once_state_without_a_bookmark_starts_an_at_least_once_run_fresh() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        store
            .put("eo_empty", &crate::idempotency::wrap_state(None, 3))
            .await
            .unwrap();
        let source = StatefulSource::new("eo_empty", vec![json!({"id": 1})], json!("b"));
        let sink = MockSink::new();
        Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();
        assert_eq!(source.observed_start(), None);
    }

    #[tokio::test]
    async fn a_bare_null_bookmark_still_reaches_the_source() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        store.put("bare_null", &Value::Null).await.unwrap();
        let source = StatefulSource::new("bare_null", vec![json!({"id": 1})], json!("b"));
        let sink = MockSink::new();
        Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();
        assert_eq!(source.observed_start(), Some(Value::Null));
    }

    #[tokio::test]
    async fn pipeline_with_state_store_does_not_persist_when_sink_fails() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let source = StatefulSource::new("k", vec![json!({"id": 1})], json!("2026-05-01"));
        let sink = FailingSink;

        let result = Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .run()
            .await;
        assert!(result.is_err());
        assert!(store.get("k").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn pipeline_with_state_store_no_state_key_means_no_persist() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let source = IncrementalSource {
            records: vec![json!({"id": 1})],
            bookmark: json!("ignored"),
        };
        let sink = MockSink::new();
        Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();
        // IncrementalSource doesn't override state_key, so nothing was persisted.
        // Cross-check that no keys exist by trying a likely one.
        assert!(store.get("anything").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn pipeline_with_state_store_skips_persist_when_bookmark_is_none() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        struct NoBookmarkSource;
        #[async_trait]
        impl Source for NoBookmarkSource {
            async fn fetch_with_context(
                &self,
                _ctx: &std::collections::HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                Ok(vec![json!({"id": 1})])
            }
            fn state_key(&self) -> Option<String> {
                Some("k".into())
            }
        }
        let source = NoBookmarkSource;
        let sink = MockSink::new();
        Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();
        assert!(store.get("k").await.unwrap().is_none());
    }

    // ── Pipeline::run drives stream_pages ──────────────────────────────────

    /// A source with a custom `stream_pages` impl that yields three pages.
    /// Used to prove `Pipeline::run` drives the streaming path.
    struct PagedSource;

    #[async_trait]
    impl Source for PagedSource {
        async fn fetch_with_context(
            &self,
            _ctx: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            // Should never be called when stream_pages is overridden.
            unreachable!("Pipeline::run must drive stream_pages, not fetch_with_context");
        }
        fn stream_pages<'a>(
            &'a self,
            _ctx: &'a std::collections::HashMap<String, Value>,
            _batch_size: usize,
        ) -> std::pin::Pin<
            Box<dyn futures_core::Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>,
        > {
            Box::pin(async_stream::try_stream! {
                yield StreamPage { records: vec![json!({"i": 1})], bookmark: None };
                yield StreamPage { records: vec![json!({"i": 2})], bookmark: None };
                yield StreamPage { records: vec![json!({"i": 3})], bookmark: Some(json!("final")) };
            })
        }
    }

    /// Sink that counts how many distinct write_batch calls happen.
    struct CountingSink {
        calls: std::sync::Mutex<Vec<usize>>,
    }

    impl CountingSink {
        fn new() -> Self {
            Self {
                calls: std::sync::Mutex::new(Vec::new()),
            }
        }
        fn call_count(&self) -> usize {
            self.calls.lock().unwrap().len()
        }
    }

    #[async_trait]
    impl Sink for CountingSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.calls.lock().unwrap().push(records.len());
            Ok(records.len())
        }
    }

    #[tokio::test]
    async fn pipeline_run_drives_stream_pages() {
        let source = PagedSource;
        let sink = CountingSink::new();

        let result = Pipeline::new(&source, &sink).run().await.unwrap();

        // Three pages of one record each → three sink calls, three records.
        assert_eq!(sink.call_count(), 3);
        assert_eq!(result.records_written, 3);
        assert_eq!(result.bookmark, Some(json!("final")));
    }

    #[tokio::test]
    async fn pipeline_with_file_state_store_round_trips_across_runs() {
        let dir = TempDir::new().unwrap();
        let store: Arc<dyn StateStore> = Arc::new(FileStateStore::new(dir.path()));

        // Run 1: nothing stored yet, persist new bookmark.
        let s1 = StatefulSource::new("k", vec![json!({"i": 1})], json!("v1"));
        let sink1 = MockSink::new();
        Pipeline::new(&s1, &sink1)
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();
        assert_eq!(s1.observed_start(), None);
        assert_eq!(
            store
                .get("k")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("v1"))
        );

        // Run 2: resume from v1, persist v2.
        let s2 = StatefulSource::new("k", vec![json!({"i": 2})], json!("v2"));
        let sink2 = MockSink::new();
        Pipeline::new(&s2, &sink2)
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();
        assert_eq!(s2.observed_start(), Some(json!("v1")));
        assert_eq!(
            store
                .get("k")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("v2"))
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn pipeline_run_increments_runs_total() {
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use metrics_util::debugging::DebugValue;
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();

        let source = MockSource(vec![json!({"i": 1})]);
        let sink = MockSink::new();
        let _ = Pipeline::new(&source, &sink)
            .with_name("test-pipeline")
            .with_row("rowA")
            .run()
            .await
            .unwrap();

        let snapshot = snap.snapshot();
        let found = snapshot.into_vec().into_iter().any(
            |(key, _u, _d, v): (metrics_util::CompositeKey, _, _, _)| {
                key.key().name() == "faucet_pipeline_runs_total"
                    && key.key().labels().any(|l: &metrics::Label| {
                        l.key() == "pipeline" && l.value() == "test-pipeline"
                    })
                    && key
                        .key()
                        .labels()
                        .any(|l: &metrics::Label| l.key() == "row" && l.value() == "rowA")
                    && key
                        .key()
                        .labels()
                        .any(|l: &metrics::Label| l.key() == "status" && l.value() == "ok")
                    && matches!(v, DebugValue::Counter(c) if c >= 1)
            },
        );
        assert!(
            found,
            "expected faucet_pipeline_runs_total{{pipeline=test-pipeline, row=rowA, status=ok}}"
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn pipeline_failure_attaches_kind_label_to_runs_total() {
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use metrics_util::debugging::DebugValue;
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();

        let source = FailingSource;
        let sink = MockSink::new();
        let _ = Pipeline::new(&source, &sink)
            .with_name("err-pipeline")
            .with_row("rowE")
            .run()
            .await;

        let snapshot = snap.snapshot();
        let found = snapshot.into_vec().into_iter().any(
            |(key, _u, _d, v): (metrics_util::CompositeKey, _, _, _)| {
                key.key().name() == "faucet_pipeline_runs_total"
                    && key.key().labels().any(|l: &metrics::Label| {
                        l.key() == "pipeline" && l.value() == "err-pipeline"
                    })
                    && key
                        .key()
                        .labels()
                        .any(|l: &metrics::Label| l.key() == "status" && l.value() == "err")
                    && key
                        .key()
                        .labels()
                        .any(|l: &metrics::Label| l.key() == "kind" && l.value() == "Auth")
                    && matches!(v, DebugValue::Counter(c) if c >= 1)
            },
        );
        assert!(
            found,
            "expected faucet_pipeline_runs_total{{status=err, kind=Auth}} for failing source"
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn pipeline_run_emits_start_time_gauge() {
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use metrics_util::debugging::DebugValue;
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();

        let source = MockSource(vec![json!({"i": 1})]);
        let sink = MockSink::new();
        let before = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        let _ = Pipeline::new(&source, &sink)
            .with_name("start-time-pipeline")
            .with_row("rowS")
            .run()
            .await
            .unwrap();

        let snapshot = snap.snapshot();
        let found = snapshot.into_vec().into_iter().any(
            |(key, _u, _d, v): (metrics_util::CompositeKey, _, _, _)| {
                if key.key().name() != "faucet_pipeline_start_time_unix_seconds" {
                    return false;
                }
                let labels_match = key.key().labels().any(|l: &metrics::Label| {
                    l.key() == "pipeline" && l.value() == "start-time-pipeline"
                }) && key
                    .key()
                    .labels()
                    .any(|l: &metrics::Label| l.key() == "row" && l.value() == "rowS");
                if !labels_match {
                    return false;
                }
                matches!(v, DebugValue::Gauge(g) if g.into_inner() >= before)
            },
        );
        assert!(
            found,
            "expected faucet_pipeline_start_time_unix_seconds gauge >= test-start timestamp"
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn register_build_info_sets_version_gauge() {
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use metrics_util::debugging::DebugValue;
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();

        crate::observability::register_build_info();

        let snapshot = snap.snapshot();
        let found = snapshot.into_vec().into_iter().any(
            |(key, _u, _d, v): (metrics_util::CompositeKey, _, _, _)| {
                key.key().name() == "faucet_build_info"
                    && key.key().labels().any(|l: &metrics::Label| {
                        l.key() == "version" && l.value() == env!("CARGO_PKG_VERSION")
                    })
                    && matches!(v, DebugValue::Gauge(g) if (g.into_inner() - 1.0).abs() < f64::EPSILON)
            },
        );
        assert!(
            found,
            "expected faucet_build_info{{version=CARGO_PKG_VERSION}} = 1.0 after register_build_info()"
        );
    }

    // ── DLQ routing tests ──────────────────────────────────────────────────

    use crate::dlq::{DlqConfig, OnBatchError};

    /// Sink that returns mixed per-row outcomes: failure indices come from
    /// the constructor; everything else succeeds. Captures the rows that
    /// *would* have committed to the main sink.
    struct PartialSink {
        fail_indices: std::sync::Mutex<Vec<usize>>,
        committed: std::sync::Mutex<Vec<Value>>,
    }

    impl PartialSink {
        fn new(fail_indices: Vec<usize>) -> Self {
            Self {
                fail_indices: std::sync::Mutex::new(fail_indices),
                committed: std::sync::Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl Sink for PartialSink {
        async fn write_batch(&self, _records: &[Value]) -> Result<usize, FaucetError> {
            unreachable!("PartialSink only overrides write_batch_partial");
        }
        async fn write_batch_partial(
            &self,
            records: &[Value],
        ) -> Result<Vec<crate::traits::RowOutcome>, FaucetError> {
            let fails: std::collections::HashSet<usize> =
                self.fail_indices.lock().unwrap().iter().copied().collect();
            let mut outcomes = Vec::with_capacity(records.len());
            for (i, rec) in records.iter().enumerate() {
                if fails.contains(&i) {
                    outcomes.push(Err(FaucetError::Sink(format!("row {i} rejected"))));
                } else {
                    self.committed.lock().unwrap().push(rec.clone());
                    outcomes.push(Ok(()));
                }
            }
            Ok(outcomes)
        }
    }

    #[tokio::test]
    async fn dlq_routes_only_failed_rows_for_partial_success_sink() {
        let main = PartialSink::new(vec![1, 3]); // 4 rows, indices 1 and 3 fail
        let dlq = std::sync::Arc::new(MockSink::new());
        let dlq_cfg = DlqConfig::new(dlq.clone());

        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: (0..4).map(|i| json!({"i": i})).collect(),
            bookmark: None,
        })];
        let stream = futures::stream::iter(pages);
        let result = run_stream(stream, &main, RunStreamOptions::new().with_dlq(dlq_cfg))
            .await
            .unwrap();

        assert_eq!(result.records_written, 2); // 0 and 2 committed
        assert_eq!(main.committed.lock().unwrap().len(), 2);
        let envelopes = dlq.0.lock().unwrap();
        assert_eq!(envelopes.len(), 2);
        assert_eq!(envelopes[0]["payload"]["i"], 1);
        assert_eq!(envelopes[0]["record_index"], 1);
        assert_eq!(envelopes[1]["payload"]["i"], 3);
        assert_eq!(envelopes[1]["record_index"], 3);
        let stats = result.dlq.unwrap();
        assert_eq!(stats.records_dlq, 2);
        assert_eq!(stats.pages_with_failures, 1);
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn a_metric_name_labels_metrics_while_envelopes_keep_the_name() {
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();
        let source = MockSource((0..2).map(|i| json!({"i": i})).collect());
        let main = PartialSink::new(vec![1]);
        let dlq = std::sync::Arc::new(MockSink::new());
        Pipeline::new(&source, &main)
            .with_name("metric-name-etl")
            .with_metric_name("tenant-a::metric-name-etl")
            .with_row("r")
            .with_dlq(DlqConfig::new(dlq.clone()))
            .run()
            .await
            .unwrap();
        assert_eq!(dlq.0.lock().unwrap()[0]["pipeline"], "metric-name-etl");
        let labels: Vec<String> = snap
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(k, ..)| k.key().name() == "faucet_pipeline_runs_total")
            .flat_map(|(k, ..)| {
                k.key()
                    .labels()
                    .filter(|l| l.key() == "pipeline")
                    .map(|l| l.value().to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert!(
            labels.iter().any(|l| l == "tenant-a::metric-name-etl"),
            "{labels:?}"
        );
        assert!(!labels.iter().any(|l| l == "metric-name-etl"), "{labels:?}");
    }

    #[cfg(feature = "masking")]
    #[tokio::test]
    async fn masking_runs_before_the_sink() {
        use crate::masking::{CompiledMasking, MaskingSpec};
        let sink = MockSink::new();
        let spec: MaskingSpec = serde_json::from_value(json!({
            "rules": [{ "match": { "value_detector": "email" },
                        "action": { "type": "redact" } }]
        }))
        .unwrap();
        let m = std::sync::Arc::new(CompiledMasking::compile(&spec).unwrap());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"email": "a@b.com", "name": "Al"})],
            bookmark: None,
        })];
        run_stream(
            futures::stream::iter(pages),
            &sink,
            RunStreamOptions::new().with_masking(m),
        )
        .await
        .unwrap();
        assert_eq!(sink.written()[0], json!({"email": "***", "name": "Al"}));
    }

    #[cfg(feature = "masking")]
    #[tokio::test]
    async fn masking_applies_before_the_dlq_envelope() {
        // The headline correctness claim: PII must be masked before it reaches
        // *any* sink — including the DLQ. Row 0 fails at the sink and is routed
        // to the DLQ; its envelope payload must already be masked.
        use crate::masking::{CompiledMasking, MaskingSpec};
        let main = PartialSink::new(vec![0]); // row 0 fails → DLQ
        let dlq = std::sync::Arc::new(MockSink::new());
        let spec: MaskingSpec = serde_json::from_value(json!({
            "rules": [{ "match": { "value_detector": "email" },
                        "action": { "type": "redact" } }]
        }))
        .unwrap();
        let m = std::sync::Arc::new(CompiledMasking::compile(&spec).unwrap());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![
                json!({"email": "secret@x.com"}),
                json!({"email": "ok@y.com"}),
            ],
            bookmark: None,
        })];
        let opts = RunStreamOptions::new()
            .with_masking(m)
            .with_dlq(DlqConfig::new(dlq.clone()));
        run_stream(futures::stream::iter(pages), &main, opts)
            .await
            .unwrap();
        // Row 0 → DLQ, masked; row 1 → committed to the main sink, masked.
        let env = dlq.0.lock().unwrap();
        assert_eq!(env.len(), 1);
        assert_eq!(
            env[0]["payload"]["email"], "***",
            "the DLQ payload must be masked, not raw PII"
        );
        assert_eq!(main.committed.lock().unwrap()[0]["email"], "***");
    }

    /// Without a governance value, a metered run still counts what it
    /// dead-letters.
    #[tokio::test]
    async fn a_metered_run_counts_its_dead_letters() {
        let source = MockSource(vec![json!({"id": 1}), json!({"id": 2})]);
        let main = PartialSink::new(vec![0]);
        let dlq = std::sync::Arc::new(MockSink::new());
        let meter = Arc::new(crate::usage::UsageMeter::new());
        Pipeline::new(&source, &main)
            .with_dlq(DlqConfig::new(dlq.clone()))
            .with_usage_meter(Arc::clone(&meter))
            .run()
            .await
            .unwrap();
        assert_eq!(dlq.0.lock().unwrap().len(), 1);
        assert_eq!(meter.snapshot().dlq_records_written, 1);
    }

    #[tokio::test]
    async fn dlq_propagate_policy_bubbles_outer_err() {
        let main = FailingSink;
        let dlq = std::sync::Arc::new(MockSink::new());
        let mut dlq_cfg = DlqConfig::new(dlq.clone());
        dlq_cfg.on_batch_error = OnBatchError::Propagate;

        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"i": 0}), json!({"i": 1})],
            bookmark: Some(json!("v1")),
        })];
        let stream = futures::stream::iter(pages);
        let store: std::sync::Arc<dyn StateStore> = std::sync::Arc::new(MemoryStateStore::new());
        let result = run_stream(
            stream,
            &main,
            RunStreamOptions::new()
                .with_dlq(dlq_cfg)
                .with_state(std::sync::Arc::clone(&store), "k"),
        )
        .await;
        assert!(matches!(result, Err(FaucetError::Sink(_))));
        assert!(dlq.0.lock().unwrap().is_empty());
        // Bookmark must NOT be persisted on a propagated failure.
        assert!(store.get("k").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn dlq_dlq_all_policy_routes_every_row_on_outer_err() {
        let main = FailingSink;
        let dlq = std::sync::Arc::new(MockSink::new());
        let mut dlq_cfg = DlqConfig::new(dlq.clone());
        dlq_cfg.on_batch_error = OnBatchError::DlqAll;

        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"i": 0}), json!({"i": 1}), json!({"i": 2})],
            bookmark: Some(json!("v1")),
        })];
        let stream = futures::stream::iter(pages);
        let store: std::sync::Arc<dyn StateStore> = std::sync::Arc::new(MemoryStateStore::new());
        let result = run_stream(
            stream,
            &main,
            RunStreamOptions::new()
                .with_dlq(dlq_cfg)
                .with_state(std::sync::Arc::clone(&store), "k"),
        )
        .await
        .unwrap();
        assert_eq!(result.records_written, 0);
        {
            let envelopes = dlq.0.lock().unwrap();
            assert_eq!(envelopes.len(), 3);
            // Every envelope's error.message includes the underlying message.
            for env in envelopes.iter() {
                let msg = env["error"]["message"].as_str().unwrap();
                assert!(msg.contains("write failed"), "got: {msg}");
            }
        }
        assert_eq!(
            store
                .get("k")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("v1"))
        );
        assert_eq!(result.dlq.unwrap().records_dlq, 3);
    }

    #[tokio::test]
    async fn dlq_per_page_budget_exceeded_aborts() {
        let main = PartialSink::new(vec![0, 1, 2]);
        let dlq = std::sync::Arc::new(MockSink::new());
        let mut dlq_cfg = DlqConfig::new(dlq.clone());
        dlq_cfg.max_failures_per_page = Some(2);

        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: (0..3).map(|i| json!({"i": i})).collect(),
            bookmark: None,
        })];
        let stream = futures::stream::iter(pages);
        let result = run_stream(stream, &main, RunStreamOptions::new().with_dlq(dlq_cfg)).await;
        assert!(
            matches!(&result, Err(FaucetError::Sink(m)) if m.contains("per-page budget exceeded")),
            "got: {result:?}"
        );
    }

    #[tokio::test]
    async fn dlq_total_budget_exceeded_aborts_on_later_page() {
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![
            Ok(StreamPage {
                records: (0..3).map(|i| json!({"i": i})).collect(),
                bookmark: None,
            }),
            Ok(StreamPage {
                records: (3..6).map(|i| json!({"i": i})).collect(),
                bookmark: None,
            }),
        ];
        // Fail every row across both pages.
        let main = PartialSink::new(vec![0, 1, 2]); // applied per page
        let dlq = std::sync::Arc::new(MockSink::new());
        let mut dlq_cfg = DlqConfig::new(dlq.clone());
        dlq_cfg.max_failures_total = Some(4);

        let stream = futures::stream::iter(pages);
        let result = run_stream(stream, &main, RunStreamOptions::new().with_dlq(dlq_cfg)).await;
        assert!(
            matches!(&result, Err(FaucetError::Sink(m)) if m.contains("total budget exceeded")),
            "got: {result:?}"
        );
    }

    #[tokio::test]
    async fn dlq_per_page_budget_exceeded_commits_page_before_aborting() {
        // M4 (#146): write_batch_partial already commits the survivors to the
        // main sink. When the per-page budget then trips, the run must finish
        // committing the page — route its failures to the DLQ and persist the
        // bookmark — BEFORE aborting, so the committed survivors do NOT
        // re-deliver on the next run and the failed rows are not lost.
        let main = PartialSink::new(vec![1, 2]); // rows 1,2 fail; row 0 commits
        let dlq = std::sync::Arc::new(MockSink::new());
        let mut dlq_cfg = DlqConfig::new(dlq.clone());
        dlq_cfg.max_failures_per_page = Some(1); // 2 failures > 1 → trips

        let store: std::sync::Arc<dyn StateStore> = std::sync::Arc::new(MemoryStateStore::new());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: (0..3).map(|i| json!({ "i": i })).collect(),
            bookmark: Some(json!("v1")),
        })];
        let stream = futures::stream::iter(pages);
        let result = run_stream(
            stream,
            &main,
            RunStreamOptions::new()
                .with_dlq(dlq_cfg)
                .with_state(std::sync::Arc::clone(&store), "k"),
        )
        .await;

        // Run still aborts with the budget error.
        assert!(
            matches!(&result, Err(FaucetError::Sink(m)) if m.contains("per-page budget exceeded")),
            "got: {result:?}"
        );
        // The survivor (row 0) was committed to the main sink.
        assert_eq!(main.committed.lock().unwrap().len(), 1);
        // The two failures were routed to the DLQ (not lost on abort).
        assert_eq!(dlq.0.lock().unwrap().len(), 2);
        // The bookmark was persisted, so the survivor will NOT re-deliver.
        assert_eq!(
            store
                .get("k")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("v1"))
        );
    }

    #[tokio::test]
    async fn dlq_total_budget_exceeded_commits_tripping_page_before_aborting() {
        // M4 (#146): same guarantee for the cumulative total budget — the page
        // that crosses the threshold is committed fully (failures→DLQ, bookmark
        // persisted) before the run aborts.
        let main = PartialSink::new(vec![1, 2]); // rows 1,2 fail; row 0 commits
        let dlq = std::sync::Arc::new(MockSink::new());
        let mut dlq_cfg = DlqConfig::new(dlq.clone());
        dlq_cfg.max_failures_total = Some(1); // 2 failures > 1 → trips

        let store: std::sync::Arc<dyn StateStore> = std::sync::Arc::new(MemoryStateStore::new());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: (0..3).map(|i| json!({ "i": i })).collect(),
            bookmark: Some(json!("v1")),
        })];
        let stream = futures::stream::iter(pages);
        let result = run_stream(
            stream,
            &main,
            RunStreamOptions::new()
                .with_dlq(dlq_cfg)
                .with_state(std::sync::Arc::clone(&store), "k"),
        )
        .await;

        assert!(
            matches!(&result, Err(FaucetError::Sink(m)) if m.contains("total budget exceeded")),
            "got: {result:?}"
        );
        assert_eq!(main.committed.lock().unwrap().len(), 1);
        assert_eq!(dlq.0.lock().unwrap().len(), 2);
        assert_eq!(
            store
                .get("k")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("v1"))
        );
    }

    /// DLQ sink that always fails. Used to assert the router does not
    /// recurse into itself.
    struct FailingDlqSink;
    #[async_trait]
    impl Sink for FailingDlqSink {
        async fn write_batch(&self, _records: &[Value]) -> Result<usize, FaucetError> {
            Err(FaucetError::Sink("dlq disk full".into()))
        }
    }

    /// DLQ sink that succeeds on write but fails on flush. Used to assert
    /// the router wraps DLQ flush errors and bails without persisting the
    /// bookmark.
    struct FailingFlushDlqSink {
        written: std::sync::Mutex<Vec<Value>>,
    }
    impl FailingFlushDlqSink {
        fn new() -> Self {
            Self {
                written: std::sync::Mutex::new(Vec::new()),
            }
        }
    }
    #[async_trait]
    impl Sink for FailingFlushDlqSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.written.lock().unwrap().extend(records.iter().cloned());
            Ok(records.len())
        }
        async fn flush(&self) -> Result<(), FaucetError> {
            Err(FaucetError::Sink("dlq flush failed".into()))
        }
    }

    #[tokio::test]
    async fn dlq_sink_failure_is_fatal_no_recursion() {
        let main = PartialSink::new(vec![0]);
        let dlq: std::sync::Arc<dyn Sink> = std::sync::Arc::new(FailingDlqSink);
        let dlq_cfg = DlqConfig::new(dlq);

        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"i": 0}), json!({"i": 1})],
            bookmark: Some(json!("v1")),
        })];
        let stream = futures::stream::iter(pages);
        let store: std::sync::Arc<dyn StateStore> = std::sync::Arc::new(MemoryStateStore::new());
        let result = run_stream(
            stream,
            &main,
            RunStreamOptions::new()
                .with_dlq(dlq_cfg)
                .with_state(std::sync::Arc::clone(&store), "k"),
        )
        .await;
        assert!(
            matches!(&result, Err(FaucetError::Sink(m)) if m.contains("DLQ sink write failed")),
            "got: {result:?}"
        );
        assert!(store.get("k").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn dlq_bookmark_advances_only_after_both_flushes() {
        let main = PartialSink::new(vec![1]); // row 1 fails, row 0 commits
        let dlq = std::sync::Arc::new(MockSink::new());
        let dlq_cfg = DlqConfig::new(dlq.clone());

        let store: std::sync::Arc<dyn StateStore> = std::sync::Arc::new(MemoryStateStore::new());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"i": 0}), json!({"i": 1})],
            bookmark: Some(json!("v1")),
        })];
        let stream = futures::stream::iter(pages);
        run_stream(
            stream,
            &main,
            RunStreamOptions::new()
                .with_dlq(dlq_cfg)
                .with_state(std::sync::Arc::clone(&store), "k"),
        )
        .await
        .unwrap();
        assert_eq!(
            store
                .get("k")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("v1"))
        );
        assert_eq!(dlq.0.lock().unwrap().len(), 1);
        assert_eq!(main.committed.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn dlq_disabled_pipeline_behaves_identically_to_today() {
        // Regression guard: omitting DLQ keeps existing behavior bit-identical.
        let main = MockSink::new();
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"i": 0}), json!({"i": 1})],
            bookmark: None,
        })];
        let stream = futures::stream::iter(pages);
        let result = run_stream(stream, &main, RunStreamOptions::new())
            .await
            .unwrap();
        assert_eq!(result.records_written, 2);
        assert!(result.dlq.is_none());
    }

    #[tokio::test]
    async fn dlq_per_page_flush_failure_is_fatal_and_blocks_bookmark() {
        // Per-page flush path: page carries a bookmark, row 1 fails, the
        // DLQ write succeeds but the DLQ flush at the bookmark gate errors.
        // The pipeline must bail with "DLQ sink flush failed" and the
        // bookmark must NOT be persisted.
        let main = PartialSink::new(vec![1]);
        let dlq: std::sync::Arc<dyn Sink> = std::sync::Arc::new(FailingFlushDlqSink::new());
        let dlq_cfg = DlqConfig::new(dlq);

        let store: std::sync::Arc<dyn StateStore> = std::sync::Arc::new(MemoryStateStore::new());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"i": 0}), json!({"i": 1})],
            bookmark: Some(json!("v1")),
        })];
        let stream = futures::stream::iter(pages);
        let result = run_stream(
            stream,
            &main,
            RunStreamOptions::new()
                .with_dlq(dlq_cfg)
                .with_state(std::sync::Arc::clone(&store), "k"),
        )
        .await;
        assert!(
            matches!(&result, Err(FaucetError::Sink(m)) if m.contains("DLQ sink flush failed")),
            "got: {result:?}"
        );
        assert!(store.get("k").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn dlq_end_of_stream_flush_failure_is_fatal() {
        // End-of-stream flush path: no page carries a bookmark, but DLQ
        // received envelopes during the run. The final post-loop flush of
        // the DLQ sink errors. The pipeline must bail with "DLQ sink flush
        // failed".
        let main = PartialSink::new(vec![1]);
        let dlq: std::sync::Arc<dyn Sink> = std::sync::Arc::new(FailingFlushDlqSink::new());
        let dlq_cfg = DlqConfig::new(dlq);

        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"i": 0}), json!({"i": 1})],
            bookmark: None,
        })];
        let stream = futures::stream::iter(pages);
        let result = run_stream(stream, &main, RunStreamOptions::new().with_dlq(dlq_cfg)).await;
        assert!(
            matches!(&result, Err(FaucetError::Sink(m)) if m.contains("DLQ sink flush failed")),
            "got: {result:?}"
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn dlq_emits_records_total_and_pages_total() {
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use metrics_util::debugging::DebugValue;

        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();

        let source = MockSource(vec![json!({"i": 0}), json!({"i": 1})]);
        let main = PartialSink::new(vec![1]);
        let dlq = std::sync::Arc::new(MockSink::new());
        let _ = Pipeline::new(&source, &main)
            .with_name("p_dlq_metrics")
            .with_row("r1")
            .with_dlq(DlqConfig::new(dlq.clone()))
            .run()
            .await
            .unwrap();

        let snapshot = snap.snapshot();
        let mut saw_records = false;
        let mut saw_pages = false;
        for (k, _u, _d, v) in snapshot.into_vec() {
            let key = k.key();
            let labels = key.labels().collect::<Vec<_>>();
            let has = |k: &str, v: &str| labels.iter().any(|l| l.key() == k && l.value() == v);
            if key.name() == "faucet_sink_dlq_records_total"
                && has("pipeline", "p_dlq_metrics")
                && has("row", "r1")
                && matches!(v, DebugValue::Counter(c) if c >= 1)
            {
                saw_records = true;
            }
            if key.name() == "faucet_sink_dlq_pages_total"
                && has("pipeline", "p_dlq_metrics")
                && matches!(v, DebugValue::Counter(c) if c >= 1)
            {
                saw_pages = true;
            }
        }
        assert!(saw_records, "faucet_sink_dlq_records_total not emitted");
        assert!(saw_pages, "faucet_sink_dlq_pages_total not emitted");
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn dlq_budget_exceeded_emits_counter() {
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use metrics_util::debugging::DebugValue;

        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();

        let source = MockSource((0..3).map(|i| json!({"i": i})).collect());
        let main = PartialSink::new(vec![0, 1, 2]);
        let dlq = std::sync::Arc::new(MockSink::new());
        let mut cfg = DlqConfig::new(dlq);
        cfg.max_failures_per_page = Some(1);
        let _ = Pipeline::new(&source, &main)
            .with_name("p_budget")
            .with_dlq(cfg)
            .run()
            .await;

        let snapshot = snap.snapshot();
        let saw = snapshot.into_vec().into_iter().any(|(k, _, _, v)| {
            k.key().name() == "faucet_sink_dlq_budget_exceeded_total"
                && k.key()
                    .labels()
                    .any(|l| l.key() == "scope" && l.value() == "per_page")
                && matches!(v, DebugValue::Counter(c) if c >= 1)
        });
        assert!(saw, "faucet_sink_dlq_budget_exceeded_total not emitted");
    }

    #[tokio::test]
    async fn pipeline_run_with_dlq_routes_partial_failures_end_to_end() {
        // Source: 3 records. Main sink: fails index 1. DLQ: in-memory.
        let source = MockSource(vec![json!({"i": 0}), json!({"i": 1}), json!({"i": 2})]);
        let main = PartialSink::new(vec![1]);
        let dlq = std::sync::Arc::new(MockSink::new());

        let result = Pipeline::new(&source, &main)
            .with_dlq(DlqConfig::new(dlq.clone()))
            .run()
            .await
            .unwrap();

        assert_eq!(result.records_written, 2);
        let stats = result.dlq.unwrap();
        assert_eq!(stats.records_dlq, 1);
        {
            let dlq_records = dlq.0.lock().unwrap();
            assert_eq!(dlq_records.len(), 1);
        }
    }

    // ── Quality routing tests ──────────────────────────────────────────────

    #[cfg(feature = "quality")]
    #[tokio::test]
    async fn quality_quarantines_to_dlq_and_writes_survivors() {
        use crate::dlq::DlqConfig;
        use crate::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};

        let main = Arc::new(MockSink::new());
        let dlq_sink = Arc::new(MockSink::new());
        let spec = QualitySpec {
            record: vec![RecordCheck::NotNull {
                field: "id".into(),
                treat_missing_as_null: true,
                on_failure: OnFailure::Quarantine,
            }],
            batch: vec![],
        };
        let quality = Arc::new(CompiledQuality::compile(&spec).unwrap());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": 1}), json!({"id": null}), json!({"id": 3})],
            bookmark: None,
        })];
        let opts = RunStreamOptions::new()
            .with_dlq(DlqConfig::new(dlq_sink.clone()))
            .with_quality(quality);
        let result = run_stream(futures::stream::iter(pages), main.as_ref(), opts)
            .await
            .unwrap();

        assert_eq!(result.records_written, 2); // survivors
        assert_eq!(main.written(), vec![json!({"id": 1}), json!({"id": 3})]);
        // one quarantined record reached the DLQ with a QualityFailure envelope
        let dlq = dlq_sink.written();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0]["error"]["kind"], "QualityFailure");
        assert_eq!(result.dlq.unwrap().records_dlq, 1);
    }

    #[test]
    fn governance_page_reason_follows_the_envelopes() {
        use crate::dlq::DlqReason;
        let env = |r: &str| json!({"reason": r});
        assert_eq!(
            dominant_governance_reason(&[env("contract"), env("contract"), env("quality")]),
            DlqReason::Contract
        );
        assert_eq!(
            dominant_governance_reason(&[env("schema_drift")]),
            DlqReason::SchemaDrift
        );
        assert_eq!(
            dominant_governance_reason(&[env("quality"), env("contract")]),
            DlqReason::Quality
        );
        assert_eq!(dominant_governance_reason(&[]), DlqReason::Quality);
    }

    #[cfg(feature = "quality")]
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn quality_only_page_emits_quality_reason() {
        // A page whose DLQ traffic is entirely quality-sourced (the main sink
        // accepts every survivor) must label `faucet_sink_dlq_pages_total`
        // with `reason="quality"`, not `partial`.
        use crate::dlq::DlqConfig;
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use crate::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};
        use metrics_util::debugging::DebugValue;

        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();

        // MockSink accepts everything → no sink-side failures, so the only DLQ
        // traffic comes from the quality quarantine.
        let main = Arc::new(MockSink::new());
        let dlq_sink = Arc::new(MockSink::new());
        let spec = QualitySpec {
            record: vec![RecordCheck::NotNull {
                field: "id".into(),
                treat_missing_as_null: true,
                on_failure: OnFailure::Quarantine,
            }],
            batch: vec![],
        };
        let quality = Arc::new(CompiledQuality::compile(&spec).unwrap());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": 1}), json!({"id": null}), json!({"id": 3})],
            bookmark: None,
        })];
        let opts = RunStreamOptions::new()
            .with_name("p_quality_reason")
            .with_dlq(DlqConfig::new(dlq_sink.clone()))
            .with_quality(quality);
        let _ = run_stream(futures::stream::iter(pages), main.as_ref(), opts)
            .await
            .unwrap();

        let snapshot = snap.snapshot();
        let saw_quality_reason = snapshot.into_vec().into_iter().any(|(k, _, _, v)| {
            k.key().name() == "faucet_sink_dlq_pages_total"
                && k.key()
                    .labels()
                    .any(|l| l.key() == "pipeline" && l.value() == "p_quality_reason")
                && k.key()
                    .labels()
                    .any(|l| l.key() == "reason" && l.value() == "quality")
                && matches!(v, DebugValue::Counter(c) if c >= 1)
        });
        assert!(
            saw_quality_reason,
            "expected faucet_sink_dlq_pages_total with reason=\"quality\""
        );
    }

    #[cfg(feature = "quality")]
    #[tokio::test]
    async fn quality_abort_fails_run() {
        use crate::quality::{BatchCheck, CompiledQuality, OnFailure, QualitySpec};
        let main = MockSink::new();
        let spec = QualitySpec {
            record: vec![],
            batch: vec![BatchCheck::RowCount {
                min: Some(5),
                max: None,
                on_failure: OnFailure::Abort,
            }],
        };
        let quality = Arc::new(CompiledQuality::compile(&spec).unwrap());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": 1})],
            bookmark: None,
        })];
        let opts = RunStreamOptions::new().with_quality(quality);
        let result = run_stream(futures::stream::iter(pages), &main, opts).await;
        assert!(matches!(result, Err(FaucetError::QualityFailure { .. })));
    }

    #[cfg(feature = "quality")]
    #[tokio::test]
    async fn quality_quarantine_without_dlq_is_rejected() {
        use crate::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};
        let main = MockSink::new();
        let spec = QualitySpec {
            record: vec![RecordCheck::NotNull {
                field: "id".into(),
                treat_missing_as_null: true,
                on_failure: OnFailure::Quarantine,
            }],
            batch: vec![],
        };
        let quality = Arc::new(CompiledQuality::compile(&spec).unwrap());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": null})],
            bookmark: None,
        })];
        // No .with_dlq(...) — must be rejected up front.
        let opts = RunStreamOptions::new().with_quality(quality);
        let result = run_stream(futures::stream::iter(pages), &main, opts).await;
        assert!(matches!(result, Err(FaucetError::Config(_))));
    }

    #[cfg(feature = "contract")]
    fn compiled_contract(on_breach: &str) -> Arc<crate::contract::CompiledContract> {
        let spec: crate::contract::ContractSpec = serde_json::from_value(json!({
            "version": "1.0.0",
            "on_breach": on_breach,
            "fields": [{ "name": "id", "type": "integer" }]
        }))
        .unwrap();
        Arc::new(crate::contract::CompiledContract::compile(&spec).unwrap())
    }

    #[cfg(feature = "contract")]
    #[tokio::test]
    async fn contract_quarantines_to_dlq_and_writes_survivors() {
        use crate::dlq::DlqConfig;
        let main = Arc::new(MockSink::new());
        let dlq_sink = Arc::new(MockSink::new());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": 1}), json!({"id": "bad"}), json!({"id": 3})],
            bookmark: None,
        })];
        let opts = RunStreamOptions::new()
            .with_dlq(DlqConfig::new(dlq_sink.clone()))
            .with_contract(compiled_contract("quarantine"));
        let result = run_stream(futures::stream::iter(pages), main.as_ref(), opts)
            .await
            .unwrap();

        assert_eq!(result.records_written, 2);
        assert_eq!(main.written(), vec![json!({"id": 1}), json!({"id": 3})]);
        let dlq = dlq_sink.written();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0]["error"]["kind"], "ContractViolation");
        assert_eq!(dlq[0]["payload"], json!({"id": "bad"}));
        // record_index is the position within the page (frozen contract).
        assert_eq!(dlq[0]["record_index"], 1);
        assert_eq!(result.dlq.unwrap().records_dlq, 1);
    }

    #[cfg(feature = "contract")]
    #[tokio::test]
    async fn contract_fail_aborts_run_and_writes_nothing() {
        let main = MockSink::new();
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": 1}), json!({"id": "bad"})],
            bookmark: None,
        })];
        let opts = RunStreamOptions::new().with_contract(compiled_contract("fail"));
        let result = run_stream(futures::stream::iter(pages), &main, opts).await;
        match result {
            Err(FaucetError::ContractViolation { version, message }) => {
                assert_eq!(version, "1.0.0");
                assert!(message.contains("id"), "message: {message}");
            }
            other => panic!("expected ContractViolation, got {other:?}"),
        }
        assert!(
            main.written().is_empty(),
            "a contract fail must not commit any of the page's records"
        );
    }

    #[cfg(feature = "contract")]
    #[tokio::test]
    async fn contract_warn_writes_everything() {
        let main = MockSink::new();
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": 1}), json!({"id": "bad"})],
            bookmark: None,
        })];
        let opts = RunStreamOptions::new().with_contract(compiled_contract("warn"));
        let result = run_stream(futures::stream::iter(pages), &main, opts)
            .await
            .unwrap();
        assert_eq!(result.records_written, 2);
        assert_eq!(main.written(), vec![json!({"id": 1}), json!({"id": "bad"})]);
    }

    #[cfg(feature = "contract")]
    #[tokio::test]
    async fn contract_quarantine_without_dlq_is_rejected() {
        let main = MockSink::new();
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": 1})],
            bookmark: None,
        })];
        // No .with_dlq(...) — must be rejected up front.
        let opts = RunStreamOptions::new().with_contract(compiled_contract("quarantine"));
        let result = run_stream(futures::stream::iter(pages), &main, opts).await;
        assert!(matches!(result, Err(FaucetError::Config(_))));
    }

    #[cfg(all(feature = "contract", feature = "quality"))]
    #[tokio::test]
    async fn contract_runs_after_quality_and_shares_dlq() {
        // Quality quarantines the null id; the contract then quarantines the
        // string id from the quality survivors. Both envelopes land in the
        // same DLQ write, each with its own error kind.
        use crate::dlq::DlqConfig;
        use crate::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};
        let main = Arc::new(MockSink::new());
        let dlq_sink = Arc::new(MockSink::new());
        let quality = Arc::new(
            CompiledQuality::compile(&QualitySpec {
                record: vec![RecordCheck::NotNull {
                    field: "id".into(),
                    treat_missing_as_null: true,
                    on_failure: OnFailure::Quarantine,
                }],
                batch: vec![],
            })
            .unwrap(),
        );
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"id": null}), json!({"id": "bad"}), json!({"id": 3})],
            bookmark: None,
        })];
        let opts = RunStreamOptions::new()
            .with_dlq(DlqConfig::new(dlq_sink.clone()))
            .with_quality(quality)
            .with_contract(compiled_contract("quarantine"));
        let result = run_stream(futures::stream::iter(pages), main.as_ref(), opts)
            .await
            .unwrap();

        assert_eq!(result.records_written, 1);
        assert_eq!(main.written(), vec![json!({"id": 3})]);
        let dlq = dlq_sink.written();
        assert_eq!(dlq.len(), 2);
        let kinds: Vec<&str> = dlq
            .iter()
            .map(|e| e["error"]["kind"].as_str().unwrap())
            .collect();
        assert!(kinds.contains(&"QualityFailure"), "kinds: {kinds:?}");
        assert!(kinds.contains(&"ContractViolation"), "kinds: {kinds:?}");
        assert_eq!(result.dlq.unwrap().records_dlq, 2);

        // #466 M1: the contract envelope's `record_index` must be the position in
        // the ORIGINAL page (1 — the `"bad"` record), not its position within the
        // quality-survivor slice (0, after the null id at page-index 0 was
        // removed). Before the fix this reported 0, silently pointing DLQ readers
        // at the wrong original row whenever quality also quarantined earlier.
        let contract_env = dlq
            .iter()
            .find(|e| e["error"]["kind"] == "ContractViolation")
            .expect("a contract envelope");
        assert_eq!(
            contract_env["record_index"], 1,
            "contract record_index must be the original page position: {contract_env}"
        );
        let quality_env = dlq
            .iter()
            .find(|e| e["error"]["kind"] == "QualityFailure")
            .expect("a quality envelope");
        assert_eq!(
            quality_env["record_index"], 0,
            "null id was at page index 0"
        );
    }

    /// Sink whose write_batch_partial fails every Nth record; drives the
    /// error-rate signal. Requires a DLQ in run_stream.
    struct FlakySink {
        every: usize,
        calls: std::sync::Mutex<Vec<usize>>,
    }
    impl FlakySink {
        fn new(every: usize) -> Self {
            Self {
                every,
                calls: std::sync::Mutex::new(Vec::new()),
            }
        }
        fn call_sizes(&self) -> Vec<usize> {
            self.calls.lock().unwrap().clone()
        }
    }
    #[async_trait]
    impl Sink for FlakySink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            Ok(records.len())
        }
        async fn write_batch_partial(
            &self,
            records: &[Value],
        ) -> Result<Vec<crate::RowOutcome>, FaucetError> {
            self.calls.lock().unwrap().push(records.len());
            Ok(records
                .iter()
                .enumerate()
                .map(|(i, _)| {
                    if (i + 1) % self.every == 0 {
                        Err(FaucetError::Sink("synthetic".into()))
                    } else {
                        Ok(())
                    }
                })
                .collect())
        }
    }

    #[tokio::test]
    async fn adaptive_shrinks_under_errors_on_dlq_path() {
        use crate::adaptive::AdaptiveBatchConfig;
        use crate::dlq::{DlqConfig, OnBatchError};
        // Three pages of 400 records each, matching the pattern used by
        // adaptive_shrinks_under_latency_target_then_smaller_chunks. After
        // page 1 (single 400-record chunk, 25% error rate > threshold 0.1),
        // the controller shrinks and subsequent pages get smaller sub-batches.
        let mk = || StreamPage {
            records: (0..400).map(|i| json!({"i": i})).collect(),
            bookmark: None,
        };
        let stream = futures::stream::iter(vec![Ok(mk()), Ok(mk()), Ok(mk())]);
        let sink = FlakySink::new(4); // 25% error rate > threshold 0.1
        let dlq_sink: Arc<dyn Sink> = Arc::new(MockSink::new());
        let dlq = DlqConfig {
            sink: dlq_sink,
            on_batch_error: OnBatchError::Propagate,
            max_failures_per_page: None,
            max_failures_total: None,
            include_original_payload: true,
        };
        let cfg: AdaptiveBatchConfig = serde_json::from_value(json!({
            "enabled": true, "min": 50, "max": 400,
            "decrease_factor": 0.5, "cooldown_batches": 0, "error_threshold": 0.1
        }))
        .unwrap();
        let opts = RunStreamOptions::new().with_dlq(dlq).with_adaptive(cfg);
        let result = run_stream(stream, &sink, opts).await.unwrap();
        // 3 × 400 = 1200 records total; FlakySink(4) fails every 4th record
        // per-chunk (floor(n/4)), so exact counts depend on chunk sizes due to
        // integer arithmetic. With the controller shrinking under 25% error
        // rate: page 1 = one 400-record chunk (300 written, 100 DLQ); pages
        // 2–3 = smaller sub-batches; overall >≈75% of 1200 commit and ~25% go
        // to the DLQ.
        assert!(
            result.records_written >= 900,
            "expected ≥900 written, got {}",
            result.records_written
        );
        let sizes = sink.call_sizes();
        assert_eq!(sizes[0], 400, "first chunk is the full page");
        assert!(
            sizes.last().unwrap() < &400,
            "controller should shrink under errors: {sizes:?}"
        );
        assert!(
            result.dlq.unwrap().records_dlq >= 250,
            "expected ≥250 DLQ records"
        );
    }

    // ── Adaptive batch-size tests ──────────────────────────────────────────

    /// A sink that records each write_batch call's size and reports a fixed
    /// per-call latency, so we can assert the adaptive controller resliced.
    struct RecordingSink {
        calls: std::sync::Mutex<Vec<usize>>,
        latency: std::time::Duration,
    }
    impl RecordingSink {
        fn new(latency_ms: u64) -> Self {
            Self {
                calls: std::sync::Mutex::new(Vec::new()),
                latency: std::time::Duration::from_millis(latency_ms),
            }
        }
        fn call_sizes(&self) -> Vec<usize> {
            self.calls.lock().unwrap().clone()
        }
    }
    #[async_trait]
    impl Sink for RecordingSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            tokio::time::sleep(self.latency).await;
            self.calls.lock().unwrap().push(records.len());
            Ok(records.len())
        }
    }

    #[cfg(feature = "policy")]
    fn contact_policy(action: &str) -> crate::governance::Governance {
        use crate::policy::{CompiledPolicy, PolicyScope, PolicySpec, SinkFacts};
        let spec: PolicySpec = serde_json::from_value(json!({
            "classifications": [
                {"label": "contact", "fields": ["email"]},
                {"label": "address", "value_detector": "email"}
            ],
            "rules": [
                {"name": "main", "when": {"label": "contact", "sink_kind": ["main"]},
                 "deny": true, "on_runtime": action},
                {"name": "dlq_mask", "when": {"label": "contact", "sink_kind": ["dlq"]},
                 "mask": ["redact"], "deny": true},
                {"name": "dlq_address", "when": {"label": "address", "sink_kind": ["dlq"]},
                 "deny": true}
            ]
        }))
        .unwrap();
        crate::governance::Governance::new().with_policy(crate::governance::PolicyGovernance::new(
            Arc::new(CompiledPolicy::compile(&spec).unwrap()),
            SinkFacts::new("main", "main", Default::default()),
            PolicyScope {
                pipeline: "p".into(),
                row: "row".into(),
            },
        ))
    }

    #[cfg(feature = "policy")]
    #[tokio::test]
    async fn adaptive_policy_fail_refuses_every_chunk_before_write() {
        for has_dlq in [false, true] {
            let main = MockSink::new();
            let dlq = Arc::new(MockSink::new());
            let governance = contact_policy("fail");
            let sink = governance.sink_builder().build(Box::new(main.clone()));
            let store: Arc<dyn StateStore> = Arc::new(crate::MemoryStateStore::new());
            let mut opts = RunStreamOptions::new()
                .with_state(store.clone(), "k")
                .with_adaptive(
                    serde_json::from_value(json!({"enabled": true, "min": 1, "max": 1})).unwrap(),
                );
            if has_dlq {
                opts = opts.with_dlq(DlqConfig::new(dlq.clone()));
            }
            let page = StreamPage {
                records: vec![json!({"id": 1}), json!({"email": "record@example.com"})],
                bookmark: Some(json!(2)),
            };
            let err = run_stream(futures::stream::iter([Ok(page)]), &sink, opts)
                .await
                .unwrap_err();
            assert!(matches!(err, FaucetError::PolicyViolation { .. }));
            assert!(main.written().is_empty());
            assert!(dlq.written().is_empty());
            assert_eq!(store.get("k").await.unwrap(), None);
        }
    }

    #[cfg(feature = "policy")]
    #[tokio::test]
    async fn adaptive_dlq_uses_final_masking_and_only_charges_each_row_once() {
        use crate::governance::DlqGovernance;
        use crate::masking::{CompiledMasking, MaskingSpec};
        let spec: MaskingSpec = serde_json::from_value(json!({
            "rules": [{"match": {"fields": ["email"]}, "action": {"type": "redact"}}]
        }))
        .unwrap();
        for limit in [2, 1] {
            let main = MockSink::new();
            let dlq = Arc::new(MockSink::new());
            let governance = contact_policy("quarantine")
                .with_dlq(
                    DlqGovernance::new(DlqConfig::new(dlq.clone()))
                        .with_facts(crate::policy::SinkFacts::new(
                            "dlq",
                            "dlq",
                            Default::default(),
                        ))
                        .with_masking(Arc::new(CompiledMasking::compile(&spec).unwrap())),
                )
                .with_budget(crate::BudgetSpec {
                    max_records: Some(limit),
                    ..Default::default()
                });
            let sink = governance.sink_builder().build(Box::new(main.clone()));
            let store: Arc<dyn StateStore> = Arc::new(crate::MemoryStateStore::new());
            let opts = RunStreamOptions::new()
                .with_state(store.clone(), "k")
                .with_dlq(governance.dlq_config().unwrap())
                .with_adaptive(
                    serde_json::from_value(json!({"enabled": true, "min": 1, "max": 1})).unwrap(),
                );
            let page = StreamPage {
                records: vec![json!({"email": "record@example.com"}), json!({"id": 2})],
                bookmark: Some(json!(2)),
            };
            let result = run_stream(futures::stream::iter([Ok(page)]), &sink, opts).await;
            assert_eq!(main.written(), vec![json!({"id": 2})]);
            if limit == 2 {
                assert_eq!(result.unwrap().records_written, 1);
                let envelopes = dlq.written();
                assert_eq!(envelopes.len(), 1);
                assert_eq!(envelopes[0]["payload"]["email"], "***");
                assert_eq!(store.get("k").await.unwrap(), Some(json!(2)));
            } else {
                assert!(matches!(result, Err(FaucetError::BudgetExceeded { .. })));
                assert!(dlq.written().is_empty());
                assert_eq!(store.get("k").await.unwrap(), None);
            }
        }
    }

    #[cfg(all(feature = "quality", feature = "contract"))]
    #[tokio::test]
    async fn adaptive_sink_failures_keep_indexes_after_quality_and_contract_quarantine() {
        use crate::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};
        let quality = CompiledQuality::compile(&QualitySpec {
            record: vec![RecordCheck::NotNull {
                field: "id".into(),
                treat_missing_as_null: true,
                on_failure: OnFailure::Quarantine,
            }],
            batch: vec![],
        })
        .unwrap();
        let dlq = Arc::new(MockSink::new());
        let opts = RunStreamOptions::new()
            .with_dlq(DlqConfig::new(dlq.clone()))
            .with_quality(Arc::new(quality))
            .with_contract(compiled_contract("quarantine"))
            .with_adaptive(
                serde_json::from_value(json!({"enabled": true, "min": 1, "max": 1})).unwrap(),
            );
        let page = StreamPage {
            records: vec![
                json!({"id": null}),
                json!({"id": 1}),
                json!({"id": "bad"}),
                json!({"id": 3}),
            ],
            bookmark: None,
        };
        run_stream(
            futures::stream::iter([Ok(page)]),
            &PartialSink::new(vec![0]),
            opts,
        )
        .await
        .unwrap();
        let indexes: Vec<_> = dlq
            .written()
            .iter()
            .map(|r| r["record_index"].as_u64().unwrap())
            .collect();
        assert_eq!(indexes, [0, 2, 1, 3]);
    }

    #[tokio::test]
    async fn adaptive_reslices_non_dlq_page_into_subbatches() {
        use crate::adaptive::AdaptiveBatchConfig;
        let page = StreamPage {
            records: (0..1000).map(|i| json!({ "i": i })).collect(),
            bookmark: None,
        };
        let stream = futures::stream::iter(vec![Ok(page)]);
        let sink = RecordingSink::new(0);
        let cfg: AdaptiveBatchConfig =
            serde_json::from_value(json!({"enabled": true, "min": 100, "max": 1000})).unwrap();
        let result = run_stream(stream, &sink, RunStreamOptions::new().with_adaptive(cfg))
            .await
            .unwrap();
        assert_eq!(result.records_written, 1000);
        // current starts at min(max, page_len)=1000 → one chunk (no regression).
        assert_eq!(sink.call_sizes(), vec![1000]);
    }

    #[tokio::test]
    async fn adaptive_shrinks_under_latency_target_then_smaller_chunks() {
        use crate::adaptive::AdaptiveBatchConfig;
        let mk = || StreamPage {
            records: (0..400).map(|i| json!({"i": i})).collect(),
            bookmark: None,
        };
        let stream = futures::stream::iter(vec![Ok(mk()), Ok(mk()), Ok(mk())]);
        let sink = RecordingSink::new(50);
        let cfg: AdaptiveBatchConfig = serde_json::from_value(json!({
            "enabled": true, "min": 50, "max": 400,
            "decrease_factor": 0.5, "cooldown_batches": 0,
            "target_latency_ms": 10, "latency_window": 1
        }))
        .unwrap();
        let result = run_stream(stream, &sink, RunStreamOptions::new().with_adaptive(cfg))
            .await
            .unwrap();
        assert_eq!(result.records_written, 1200);
        let sizes = sink.call_sizes();
        assert_eq!(sizes[0], 400);
        assert!(
            sizes.last().unwrap() < &400,
            "controller should have shrunk: {sizes:?}"
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn adaptive_emits_batch_size_and_adjustments_metrics() {
        // Mirror the same LOCK+snapshotter pattern used by
        // `pipeline_run_increments_runs_total` and `dlq_emits_records_total_and_pages_total`.
        use crate::adaptive::AdaptiveBatchConfig;
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use metrics_util::debugging::DebugValue;

        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();

        // Three pages of 400 records. RecordingSink(50) reports 50ms latency.
        // Config: target_latency_ms=10, latency_window=1, cooldown_batches=0 so
        // p50 (50ms) > 10*1.2=12ms on every batch → controller shrinks each time,
        // guaranteeing at least one `faucet_pipeline_adaptive_batch_adjustments_total`
        // is emitted.
        let mk = || StreamPage {
            records: (0..400).map(|i| json!({"i": i})).collect(),
            bookmark: None,
        };
        let stream = futures::stream::iter(vec![Ok(mk()), Ok(mk()), Ok(mk())]);
        let sink = RecordingSink::new(50);
        let cfg: AdaptiveBatchConfig = serde_json::from_value(json!({
            "enabled": true, "min": 50, "max": 400,
            "decrease_factor": 0.5, "cooldown_batches": 0,
            "target_latency_ms": 10, "latency_window": 1
        }))
        .unwrap();

        let _ = run_stream(
            stream,
            &sink,
            RunStreamOptions::new()
                .with_adaptive(cfg)
                .with_name("p")
                .with_row("r"),
        )
        .await
        .unwrap();

        let snapshot = snap.snapshot();
        let mut saw_batch_size = false;
        let mut saw_adjustments = false;
        for (k, _u, _d, v) in snapshot.into_vec() {
            let key = k.key();
            let labels = key.labels().collect::<Vec<_>>();
            let has = |k: &str, val: &str| labels.iter().any(|l| l.key() == k && l.value() == val);

            if key.name() == "faucet_pipeline_adaptive_batch_size"
                && has("pipeline", "p")
                && has("row", "r")
                && matches!(v, DebugValue::Gauge(_))
            {
                saw_batch_size = true;
            }
            if key.name() == "faucet_pipeline_adaptive_batch_adjustments_total"
                && has("pipeline", "p")
                && has("row", "r")
                && matches!(v, DebugValue::Counter(c) if c >= 1)
            {
                saw_adjustments = true;
            }
        }
        assert!(
            saw_batch_size,
            "expected faucet_pipeline_adaptive_batch_size gauge with pipeline=p, row=r"
        );
        assert!(
            saw_adjustments,
            "expected faucet_pipeline_adaptive_batch_adjustments_total counter with pipeline=p, row=r"
        );
    }

    // ── run_stream: exactly-once + DLQ incompatibility gate ─────────────────

    #[tokio::test]
    async fn exactly_once_rejects_dlq() {
        // Exactly-once must reject a configured DLQ (incompatible in this
        // version): the gate fires before any page is polled.
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let dlq_sink: Arc<dyn Sink> = Arc::new(MockSink::new());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![];
        let opts = eo_opts(store, "k", 0).with_dlq(DlqConfig::new(dlq_sink));
        let r = run_stream(
            futures::stream::iter(pages),
            &IdempotentMockSink::new(),
            opts,
        )
        .await;
        assert!(
            matches!(&r, Err(FaucetError::Config(m)) if m.contains("not compatible with a DLQ")),
            "got: {r:?}"
        );
    }

    // ── run_stream: exactly-once page with records but no bookmark ──────────

    #[tokio::test]
    async fn exactly_once_writes_unbookmarked_page_at_least_once() {
        // Under exactly-once, a page that carries records but NO bookmark is
        // not individually checkpointed: it falls through to a plain
        // `write_batch` (at-least-once for that page) and is NOT idempotently
        // tokened.
        let sink = IdempotentMockSink::new();
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let pages = vec![Ok(StreamPage {
            records: vec![json!({"id": 1}), json!({"id": 2})],
            bookmark: None,
        })];
        let r = run_stream(
            futures::stream::iter(pages),
            &sink,
            eo_opts(store.clone(), "k", 0),
        )
        .await
        .unwrap();
        assert_eq!(r.records_written, 2);
        assert_eq!(r.bookmark, None);
        // Rows were written via the plain (non-idempotent) write_batch path, so
        // no commit token was recorded for the scope.
        assert_eq!(sink.last_committed_token("k").await.unwrap(), None);
        // Nothing was persisted to the state store (no bookmark to checkpoint).
        assert!(store.get("k").await.unwrap().is_none());
        assert_eq!(sink.rows(), vec![json!({"id": 1}), json!({"id": 2})]);
    }

    // ── DLQ-with-bookmark success path: persist bookmark after routing ──────

    #[tokio::test]
    async fn dlq_with_bookmark_persists_after_routing_failures() {
        // A bookmark-carrying page whose main sink reports one per-row failure:
        // survivors commit, the failed row reaches the DLQ, the DLQ is flushed,
        // and the bookmark is persisted to the state store.
        let main = PartialSink::new(vec![1]); // 2 rows, index 1 fails
        let dlq = std::sync::Arc::new(MockSink::new());
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let pages: Vec<Result<StreamPage, FaucetError>> = vec![Ok(StreamPage {
            records: vec![json!({"i": 0}), json!({"i": 1})],
            bookmark: Some(json!("ckpt")),
        })];
        let result = run_stream(
            futures::stream::iter(pages),
            &main,
            RunStreamOptions::new()
                .with_dlq(DlqConfig::new(dlq.clone()))
                .with_state(Arc::clone(&store), "k"),
        )
        .await
        .unwrap();

        assert_eq!(result.records_written, 1); // row 0 committed
        assert_eq!(result.bookmark, Some(json!("ckpt")));
        // Bookmark was persisted after the page was made durable.
        assert_eq!(
            store
                .get("k")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!("ckpt"))
        );
        // The single failed row reached the DLQ.
        let envelopes = dlq.0.lock().unwrap();
        assert_eq!(envelopes.len(), 1);
        assert_eq!(envelopes[0]["payload"]["i"], 1);
    }

    // ── run_stream drives exactly-once with resume from start_seq ───────────

    #[tokio::test]
    async fn exactly_once_resumes_sequence_from_start_seq() {
        // A resume run starts at start_seq (the persisted seq) and continues
        // numbering tokens from there; the next bookmark-carrying page is
        // committed at seq = start_seq + 1.
        let sink = IdempotentMockSink::new();
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let pages = vec![Ok(StreamPage {
            records: vec![json!({"id": 9})],
            bookmark: Some(json!("bm-after-resume")),
        })];
        let r = run_stream(
            futures::stream::iter(pages),
            &sink,
            eo_opts(store.clone(), "eo_key", 7),
        )
        .await
        .unwrap();

        assert_eq!(r.records_written, 1);
        let (bm, seq) =
            crate::idempotency::unwrap_state(&store.get("eo_key").await.unwrap().unwrap());
        assert_eq!(bm, Some(json!("bm-after-resume")));
        assert_eq!(seq, 8, "sequence resumes at start_seq + 1");
        let token = sink.last_committed_token("eo_key").await.unwrap().unwrap();
        assert_eq!(
            crate::idempotency::parse_token_parts(&token),
            Some((8, Some(json!("bm-after-resume"))))
        );
    }

    // ── Pipeline::run with quality wired through the builder ────────────────

    #[cfg(feature = "quality")]
    #[tokio::test]
    async fn pipeline_run_with_quality_aborts_on_failed_batch_check() {
        use crate::quality::{BatchCheck, CompiledQuality, OnFailure, QualitySpec};
        let source = MockSource(vec![json!({"id": 1})]);
        let main = MockSink::new();
        let spec = QualitySpec {
            record: vec![],
            batch: vec![BatchCheck::RowCount {
                min: Some(5),
                max: None,
                on_failure: OnFailure::Abort,
            }],
        };
        let quality = Arc::new(CompiledQuality::compile(&spec).unwrap());
        let result = Pipeline::new(&source, &main)
            .with_quality(quality)
            .run()
            .await;
        assert!(matches!(result, Err(FaucetError::QualityFailure { .. })));
        // The abort fired before the sink committed.
        assert!(main.written().is_empty());
    }

    // ── Pipeline::run with adaptive wired through the builder ───────────────

    #[tokio::test]
    async fn pipeline_run_with_adaptive_reslices_page() {
        use crate::adaptive::AdaptiveBatchConfig;
        let source = MockSource((0..1000).map(|i| json!({ "i": i })).collect());
        let sink = MockSink::new();
        let cfg: AdaptiveBatchConfig =
            serde_json::from_value(json!({"enabled": true, "min": 100, "max": 1000})).unwrap();
        let result = Pipeline::new(&source, &sink)
            .with_adaptive(cfg)
            .run()
            .await
            .unwrap();
        assert_eq!(result.records_written, 1000);
        assert_eq!(sink.written().len(), 1000);
    }

    // ── Adaptive no-op warning for per-record sinks (jsonl/csv/stdout) ──────

    #[tokio::test]
    async fn adaptive_noop_sink_name_is_handled() {
        use crate::adaptive::AdaptiveBatchConfig;

        // A sink whose connector_name() is one of the per-record names triggers
        // the one-shot "no-op for this per-record sink" info path.
        struct JsonlNamedSink(std::sync::Mutex<usize>);
        #[async_trait]
        impl Sink for JsonlNamedSink {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                *self.0.lock().unwrap() += records.len();
                Ok(records.len())
            }
            fn connector_name(&self) -> &'static str {
                "jsonl"
            }
        }

        let page = StreamPage {
            records: (0..10).map(|i| json!({ "i": i })).collect(),
            bookmark: None,
        };
        let stream = futures::stream::iter(vec![Ok(page)]);
        let sink = JsonlNamedSink(std::sync::Mutex::new(0));
        let cfg: AdaptiveBatchConfig =
            serde_json::from_value(json!({"enabled": true, "min": 5, "max": 10})).unwrap();
        let result = run_stream(stream, &sink, RunStreamOptions::new().with_adaptive(cfg))
            .await
            .unwrap();
        assert_eq!(result.records_written, 10);
        assert_eq!(*sink.0.lock().unwrap(), 10);
    }

    #[tokio::test]
    async fn resilience_retries_transient_sink_write() {
        use crate::resilience::{BackoffKind, ResiliencePolicy, RetryPolicy};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;

        struct TransientFlakySink {
            attempts: Arc<AtomicU32>,
            written: Arc<AtomicU32>,
        }
        #[async_trait::async_trait]
        impl Sink for TransientFlakySink {
            async fn write_batch(
                &self,
                records: &[serde_json::Value],
            ) -> Result<usize, FaucetError> {
                let n = self.attempts.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    return Err(FaucetError::HttpStatus {
                        status: 503,
                        url: "u".into(),
                        body: "".into(),
                    });
                }
                self.written
                    .fetch_add(records.len() as u32, Ordering::SeqCst);
                Ok(records.len())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
            // Declares its plain write replay-safe, which is what now opens the
            // F29 gate. (This used to say `supports_idempotent_writes`, but
            // that promises only rows+token atomicity on the *idempotent*
            // path — using it here is what let the pipeline retry ordinary
            // INSERTs. The behaviour under test — retry a transient write and
            // succeed — is unchanged.)
            fn write_batch_is_replay_safe(&self) -> bool {
                true
            }
        }

        let attempts = Arc::new(AtomicU32::new(0));
        let written = Arc::new(AtomicU32::new(0));
        let sink = TransientFlakySink {
            attempts: attempts.clone(),
            written: written.clone(),
        };
        let pages = futures::stream::iter(vec![Ok(StreamPage {
            records: vec![serde_json::json!({"a": 1})],
            bookmark: None,
        })]);
        let policy = ResiliencePolicy {
            retry: RetryPolicy {
                max_attempts: 5,
                backoff: BackoffKind::None,
                base: Duration::ZERO,
                max: Duration::ZERO,
                jitter: false,
                ..RetryPolicy::default()
            },
            ..ResiliencePolicy::default()
        };
        let res = run_stream(
            pages,
            &sink,
            RunStreamOptions::new().with_resilience(policy),
        )
        .await
        .unwrap();
        assert_eq!(written.load(Ordering::SeqCst), 1);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        assert_eq!(res.records_written, 1);
    }

    #[tokio::test]
    async fn an_exactly_once_retry_after_an_ambiguous_commit_does_not_rewrite() {
        use crate::resilience::{BackoffKind, ResiliencePolicy, RetryPolicy};
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;
        // Commits the page and its token, then reports a transient failure —
        // the response of a committed transaction lost on the way back.
        struct CommitsThenFails {
            inner: IdempotentMockSink,
            calls: AtomicU32,
        }
        #[async_trait]
        impl Sink for CommitsThenFails {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                self.inner.write_batch(records).await
            }
            fn supports_idempotent_writes(&self) -> bool {
                true
            }
            async fn write_batch_idempotent(
                &self,
                records: &[Value],
                scope: &str,
                token: &str,
            ) -> Result<usize, FaucetError> {
                self.inner
                    .write_batch_idempotent(records, scope, token)
                    .await?;
                if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(FaucetError::HttpStatus {
                        status: 503,
                        url: "u".into(),
                        body: "".into(),
                    });
                }
                Ok(records.len())
            }
            async fn last_committed_token(
                &self,
                scope: &str,
            ) -> Result<Option<String>, FaucetError> {
                self.inner.last_committed_token(scope).await
            }
        }
        let sink = CommitsThenFails {
            inner: IdempotentMockSink::new(),
            calls: AtomicU32::new(0),
        };
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let pages = futures::stream::iter(vec![Ok(StreamPage {
            records: vec![json!({"id": 1}), json!({"id": 2})],
            bookmark: Some(json!("b1")),
        })]);
        let policy = ResiliencePolicy {
            retry: RetryPolicy {
                max_attempts: 3,
                backoff: BackoffKind::None,
                base: Duration::ZERO,
                max: Duration::ZERO,
                jitter: false,
                ..RetryPolicy::default()
            },
            ..ResiliencePolicy::default()
        };
        let res = run_stream(
            pages,
            &sink,
            eo_opts(store, "eo-k", 0).with_resilience(policy),
        )
        .await
        .unwrap();
        assert_eq!(sink.inner.rows().len(), 2, "the page is written once");
        assert_eq!(
            sink.calls.load(Ordering::SeqCst),
            1,
            "the retry did not write"
        );
        assert_eq!(res.records_written, 2);
    }

    #[tokio::test]
    async fn resilience_does_not_retry_a_token_capable_sink_with_a_plain_insert() {
        // The regression this pins: gating the retry on
        // `supports_idempotent_writes()` retried these sinks' plain
        // `write_batch`. That method only promises rows+token commit together
        // on the `write_batch_idempotent` path — eleven sinks advertise it
        // while their ordinary write is a bare multi-row INSERT, so a
        // lost-response retry duplicated every row. The gate is now
        // `write_batch_is_replay_safe()`, which this sink leaves false.
        use crate::resilience::{BackoffKind, ResiliencePolicy, RetryPolicy};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;

        struct TokenCapableButPlainInsertSink {
            attempts: Arc<AtomicU32>,
        }
        #[async_trait::async_trait]
        impl Sink for TokenCapableButPlainInsertSink {
            async fn write_batch(&self, _r: &[Value]) -> Result<usize, FaucetError> {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                Err(FaucetError::HttpStatus {
                    status: 503,
                    url: "u".into(),
                    body: String::new(),
                })
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
            /// Advertises the commit-token protocol, like the SQL sinks do…
            fn supports_idempotent_writes(&self) -> bool {
                true
            }
            // …but its plain write is an INSERT, so replay is NOT safe and
            // `write_batch_is_replay_safe()` stays at its conservative default.
        }

        let attempts = Arc::new(AtomicU32::new(0));
        let sink = TokenCapableButPlainInsertSink {
            attempts: attempts.clone(),
        };
        // State the premise the regression turned on: this sink DOES advertise
        // the commit-token protocol, and its plain write is still NOT
        // replay-safe. Gating on the former is what caused the duplication.
        assert!(sink.supports_idempotent_writes());
        assert!(!sink.write_batch_is_replay_safe());
        let pages = futures::stream::iter(vec![Ok(StreamPage {
            records: vec![json!({"a": 1})],
            bookmark: None,
        })]);
        let policy = ResiliencePolicy {
            retry: RetryPolicy {
                max_attempts: 5,
                backoff: BackoffKind::None,
                base: Duration::ZERO,
                max: Duration::ZERO,
                jitter: false,
                ..RetryPolicy::default()
            },
            ..ResiliencePolicy::default()
        };
        let err = run_stream(
            pages,
            &sink,
            RunStreamOptions::new().with_resilience(policy),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, FaucetError::HttpStatus { status: 503, .. }));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "a token-capable sink's PLAIN write must not be retried — replaying \
             it after a server-side commit duplicates every row"
        );
    }

    #[tokio::test]
    async fn resilience_does_retry_a_replay_safe_write_batch() {
        // The other half of the gate: a sink configured for keyed upsert
        // converges on replay, so retrying is both safe and desirable — a
        // transient 503 must not fail the run.
        use crate::resilience::{BackoffKind, ResiliencePolicy, RetryPolicy};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;

        struct KeyedUpsertSink {
            attempts: Arc<AtomicU32>,
        }
        #[async_trait::async_trait]
        impl Sink for KeyedUpsertSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                // Fail once, then succeed.
                if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(FaucetError::HttpStatus {
                        status: 503,
                        url: "u".into(),
                        body: String::new(),
                    });
                }
                Ok(r.len())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
            /// Configured `write_mode: upsert` + `key`, so a replayed page
            /// converges on the same rows instead of duplicating them.
            fn dedups_by_key(&self) -> bool {
                true
            }
        }

        let attempts = Arc::new(AtomicU32::new(0));
        let sink = KeyedUpsertSink {
            attempts: attempts.clone(),
        };
        let pages = futures::stream::iter(vec![Ok(StreamPage {
            records: vec![json!({"a": 1})],
            bookmark: None,
        })]);
        let policy = ResiliencePolicy {
            retry: RetryPolicy {
                max_attempts: 5,
                backoff: BackoffKind::None,
                base: Duration::ZERO,
                max: Duration::ZERO,
                jitter: false,
                ..RetryPolicy::default()
            },
            ..ResiliencePolicy::default()
        };
        let res = run_stream(
            pages,
            &sink,
            RunStreamOptions::new().with_resilience(policy),
        )
        .await
        .expect("a replay-safe write is retried through the transient error");
        assert_eq!(res.records_written, 1);
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            2,
            "one failure then one successful retry"
        );
    }

    #[tokio::test]
    async fn resilience_does_not_retry_non_idempotent_write_batch() {
        // F29/F32: a non-idempotent `write_batch` must NOT be pipeline-retried —
        // a lost-response retry would silently duplicate rows. The first error
        // propagates after a single attempt.
        use crate::resilience::{BackoffKind, ResiliencePolicy, RetryPolicy};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;

        struct NonIdempotentFlakySink {
            attempts: Arc<AtomicU32>,
        }
        #[async_trait::async_trait]
        impl Sink for NonIdempotentFlakySink {
            async fn write_batch(&self, _r: &[Value]) -> Result<usize, FaucetError> {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                Err(FaucetError::HttpStatus {
                    status: 503,
                    url: "u".into(),
                    body: "".into(),
                })
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
            // supports_idempotent_writes() defaults to false.
        }

        let attempts = Arc::new(AtomicU32::new(0));
        let sink = NonIdempotentFlakySink {
            attempts: attempts.clone(),
        };
        let pages = futures::stream::iter(vec![Ok(StreamPage {
            records: vec![json!({"a": 1})],
            bookmark: None,
        })]);
        let policy = ResiliencePolicy {
            retry: RetryPolicy {
                max_attempts: 5,
                backoff: BackoffKind::None,
                base: Duration::ZERO,
                max: Duration::ZERO,
                jitter: false,
                ..RetryPolicy::default()
            },
            ..ResiliencePolicy::default()
        };
        let err = run_stream(
            pages,
            &sink,
            RunStreamOptions::new().with_resilience(policy),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, FaucetError::HttpStatus { status: 503, .. }));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "non-idempotent write_batch must be attempted exactly once (no retry)"
        );
    }

    #[tokio::test]
    async fn resilience_circuit_opens_after_consecutive_failed_pages() {
        use crate::dlq::{DlqConfig, OnBatchError};
        use crate::resilience::{BackoffKind, CircuitBreakerConfig, ResiliencePolicy, RetryPolicy};
        use std::sync::Arc;
        use std::time::Duration;

        // A sink whose write_batch_partial always fully fails (outer Err).
        struct DeadSink;
        #[async_trait]
        impl Sink for DeadSink {
            async fn write_batch(&self, _r: &[Value]) -> Result<usize, FaucetError> {
                Err(FaucetError::Sink("down".into()))
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
        }
        // DLQ sink that accepts everything.
        struct NullSink;
        #[async_trait]
        impl Sink for NullSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
        }

        let pages = futures::stream::iter((0..10).map(|i| {
            Ok(StreamPage {
                records: vec![json!({"i": i})],
                bookmark: None,
            })
        }));
        let dlq = DlqConfig {
            on_batch_error: OnBatchError::DlqAll,
            ..DlqConfig::new(Arc::new(NullSink))
        };
        let policy = ResiliencePolicy {
            retry: RetryPolicy {
                max_attempts: 1,
                backoff: BackoffKind::None,
                base: Duration::ZERO,
                max: Duration::ZERO,
                jitter: false,
                ..RetryPolicy::default()
            },
            circuit_breaker: Some(CircuitBreakerConfig {
                consecutive_failures: 3,
                cooldown: Duration::from_secs(60),
            }),
            poison: None,
        };
        let err = run_stream(
            pages,
            &DeadSink,
            RunStreamOptions::new()
                .with_dlq(dlq)
                .with_resilience(policy),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, FaucetError::CircuitOpen { failures: 3, .. }),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn resilience_poison_retries_only_replay_safe_rows() {
        use crate::dlq::DlqConfig;
        use crate::resilience::{
            BackoffKind, PoisonAction, PoisonPolicy, ResiliencePolicy, RetryPolicy,
        };
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        // Sink: row {"bad":true} always fails; others succeed. Counts attempts
        // on the bad row.
        struct PickySink {
            bad_attempts: Arc<Mutex<u32>>,
            replay_safe: bool,
        }
        #[async_trait]
        impl Sink for PickySink {
            fn write_batch_is_replay_safe(&self) -> bool {
                self.replay_safe
            }

            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            async fn write_batch_partial(
                &self,
                records: &[Value],
            ) -> Result<Vec<crate::RowOutcome>, FaucetError> {
                Ok(records
                    .iter()
                    .map(|rec| {
                        if rec.get("bad").and_then(|v| v.as_bool()).unwrap_or(false) {
                            *self.bad_attempts.lock().unwrap() += 1;
                            Err(FaucetError::HttpStatus {
                                status: 503,
                                url: "u".into(),
                                body: "".into(),
                            })
                        } else {
                            Ok(())
                        }
                    })
                    .collect())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
        }
        struct CaptureSink(Arc<Mutex<Vec<Value>>>);
        #[async_trait]
        impl Sink for CaptureSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                self.0.lock().unwrap().extend_from_slice(r);
                Ok(r.len())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
        }

        for (replay_safe, expected_attempts) in [(false, 1), (true, 3)] {
            let captured = Arc::new(Mutex::new(Vec::new()));
            let bad_attempts = Arc::new(Mutex::new(0u32));
            let sink = PickySink {
                bad_attempts: bad_attempts.clone(),
                replay_safe,
            };
            let pages = futures::stream::iter(vec![Ok(StreamPage {
                records: vec![json!({"ok": 1}), json!({"bad": true})],
                bookmark: None,
            })]);
            let policy = ResiliencePolicy {
                retry: RetryPolicy {
                    max_attempts: 1,
                    backoff: BackoffKind::None,
                    base: Duration::ZERO,
                    max: Duration::ZERO,
                    jitter: false,
                    ..RetryPolicy::default()
                },
                circuit_breaker: None,
                poison: Some(PoisonPolicy {
                    max_row_attempts: 3,
                    action: PoisonAction::Dlq,
                }),
            };
            let res = run_stream(
                pages,
                &sink,
                RunStreamOptions::new()
                    .with_dlq(DlqConfig::new(Arc::new(CaptureSink(captured.clone()))))
                    .with_resilience(policy),
            )
            .await
            .unwrap();

            assert_eq!(
                *bad_attempts.lock().unwrap(),
                expected_attempts,
                "replay_safe={replay_safe}"
            );
            assert_eq!(res.records_written, 1, "the ok row");
            let dlq = captured.lock().unwrap();
            assert_eq!(dlq.len(), 1, "one row to DLQ");
            assert_eq!(dlq[0]["payload"]["bad"], json!(true));
        }
    }

    #[tokio::test]
    async fn poison_loop_does_not_nest_resilience_retry_on_subset_resubmit() {
        // F47: with both `retry` and `poison` configured against an *idempotent*
        // sink, the poison loop's per-row resubmit must be a BARE
        // `write_batch_partial` — NOT wrapped in `with_retry!`. Otherwise an
        // outer-`Err` resubmit is retried `max_attempts` times *inside each*
        // poison iteration, multiplying submissions to the sink. We force the
        // subset (single bad row) call to return an outer retriable `Err` and
        // count how many times the sink is hit with that one-row subset.
        use crate::dlq::DlqConfig;
        use crate::resilience::{
            BackoffKind, PoisonAction, PoisonPolicy, ResiliencePolicy, RetryPolicy,
        };
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        struct OuterErrOnSubsetSink {
            subset_calls: Arc<Mutex<u32>>,
        }
        #[async_trait]
        impl Sink for OuterErrOnSubsetSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            async fn write_batch_partial(
                &self,
                records: &[Value],
            ) -> Result<Vec<crate::RowOutcome>, FaucetError> {
                // The full chunk has 2 rows; the poison subset is the 1 bad row.
                if records.len() == 1 {
                    *self.subset_calls.lock().unwrap() += 1;
                    return Err(FaucetError::HttpStatus {
                        status: 503,
                        url: "u".into(),
                        body: "".into(),
                    });
                }
                Ok(records
                    .iter()
                    .map(|rec| {
                        if rec.get("bad").and_then(|v| v.as_bool()).unwrap_or(false) {
                            Err(FaucetError::HttpStatus {
                                status: 503,
                                url: "u".into(),
                                body: "".into(),
                            })
                        } else {
                            Ok(())
                        }
                    })
                    .collect())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
            fn write_batch_is_replay_safe(&self) -> bool {
                true
            }
        }
        struct CaptureSink(Arc<Mutex<Vec<Value>>>);
        #[async_trait]
        impl Sink for CaptureSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                self.0.lock().unwrap().extend_from_slice(r);
                Ok(r.len())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
        }

        let subset_calls = Arc::new(Mutex::new(0u32));
        let sink = OuterErrOnSubsetSink {
            subset_calls: subset_calls.clone(),
        };
        let pages = futures::stream::iter(vec![Ok(StreamPage {
            records: vec![json!({"ok": 1}), json!({"bad": true})],
            bookmark: None,
        })]);
        let policy = ResiliencePolicy {
            retry: RetryPolicy {
                max_attempts: 4, // would-be 4× amplification per poison iteration
                backoff: BackoffKind::None,
                base: Duration::ZERO,
                max: Duration::ZERO,
                jitter: false,
                ..RetryPolicy::default()
            },
            circuit_breaker: None,
            poison: Some(PoisonPolicy {
                max_row_attempts: 3,
                action: PoisonAction::Dlq,
            }),
        };
        let res = run_stream(
            pages,
            &sink,
            RunStreamOptions::new()
                .with_dlq(DlqConfig::new(Arc::new(CaptureSink(Arc::new(Mutex::new(
                    Vec::new(),
                ))))))
                .with_resilience(policy),
        )
        .await;

        // The outer-`Err` subset resubmit propagates and aborts the run.
        assert!(matches!(
            res,
            Err(FaucetError::HttpStatus { status: 503, .. })
        ));
        // Exactly ONE subset submission — the bare call. With the bug it would be
        // `max_attempts` (4) due to the nested `with_retry!`.
        assert_eq!(
            *subset_calls.lock().unwrap(),
            1,
            "poison subset resubmit must be bare (no nested resilience retry)"
        );
    }

    #[tokio::test]
    async fn resilience_retries_transient_flush_and_state_on_dlq_path() {
        // The DLQ path's `sink.flush()` and `store.put()` must be retry-wrapped
        // like the default/exactly-once paths: a transient failure on either is
        // retried before the run aborts. Drive a bookmark-carrying page through
        // the DLQ path (one row routed to the DLQ via a partial-write failure),
        // with both the main-sink flush and the state put failing twice then
        // succeeding.
        use crate::dlq::DlqConfig;
        use crate::resilience::{BackoffKind, ResiliencePolicy, RetryPolicy};
        use crate::state::StateStore;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;

        fn transient_503() -> FaucetError {
            FaucetError::HttpStatus {
                status: 503,
                url: "u".into(),
                body: "".into(),
            }
        }

        // Main sink: one row fails per-row (→ DLQ), the rest succeed; flush()
        // fails transiently the first two calls, then succeeds.
        struct FlakyFlushSink {
            flush_attempts: Arc<AtomicU32>,
        }
        #[async_trait]
        impl Sink for FlakyFlushSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            async fn write_batch_partial(
                &self,
                records: &[Value],
            ) -> Result<Vec<crate::RowOutcome>, FaucetError> {
                Ok(records
                    .iter()
                    .map(|rec| {
                        if rec.get("bad").and_then(|v| v.as_bool()).unwrap_or(false) {
                            Err(transient_503())
                        } else {
                            Ok(())
                        }
                    })
                    .collect())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                let n = self.flush_attempts.fetch_add(1, Ordering::SeqCst);
                if n < 2 { Err(transient_503()) } else { Ok(()) }
            }
        }
        struct NullSink;
        #[async_trait]
        impl Sink for NullSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
        }

        // State store whose put() fails transiently the first two calls.
        struct FlakyStore {
            put_attempts: Arc<AtomicU32>,
            value: Arc<std::sync::Mutex<Option<Value>>>,
        }
        #[async_trait]
        impl StateStore for FlakyStore {
            async fn get(&self, _key: &str) -> Result<Option<Value>, FaucetError> {
                Ok(self.value.lock().unwrap().clone())
            }
            async fn put(&self, _key: &str, value: &Value) -> Result<(), FaucetError> {
                let n = self.put_attempts.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    return Err(transient_503());
                }
                *self.value.lock().unwrap() = Some(value.clone());
                Ok(())
            }
            async fn delete(&self, _key: &str) -> Result<(), FaucetError> {
                Ok(())
            }
        }

        let flush_attempts = Arc::new(AtomicU32::new(0));
        let put_attempts = Arc::new(AtomicU32::new(0));
        let stored = Arc::new(std::sync::Mutex::new(None));
        let sink = FlakyFlushSink {
            flush_attempts: flush_attempts.clone(),
        };
        let store: Arc<dyn StateStore> = Arc::new(FlakyStore {
            put_attempts: put_attempts.clone(),
            value: stored.clone(),
        });
        let pages = futures::stream::iter(vec![Ok(StreamPage {
            records: vec![json!({"ok": 1}), json!({"bad": true})],
            bookmark: Some(json!({"cursor": 42})),
        })]);
        let policy = ResiliencePolicy {
            retry: RetryPolicy {
                max_attempts: 5,
                backoff: BackoffKind::None,
                base: Duration::ZERO,
                max: Duration::ZERO,
                jitter: false,
                ..RetryPolicy::default()
            },
            ..ResiliencePolicy::default()
        };
        let res = run_stream(
            pages,
            &sink,
            RunStreamOptions::new()
                .with_dlq(DlqConfig::new(Arc::new(NullSink)))
                .with_state(store, "k")
                .with_resilience(policy),
        )
        .await
        .unwrap();

        // Page-gate flush: 2 transient failures retried, success on the 3rd
        // call — proving the DLQ-path `sink.flush()` is retry-wrapped. A 4th
        // call is the (already-succeeding) end-of-stream final flush.
        assert_eq!(
            flush_attempts.load(Ordering::SeqCst),
            4,
            "page-gate flush retried past two transient failures (3) + 1 final flush"
        );
        // State put succeeded on the 3rd call (2 transient failures retried).
        assert_eq!(
            put_attempts.load(Ordering::SeqCst),
            3,
            "state put retried past two transient failures"
        );
        assert_eq!(*stored.lock().unwrap(), Some(json!({"cursor": 42})));
        assert_eq!(res.records_written, 1, "the ok row");
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn resilience_emits_retries_total_with_op_and_class_labels() {
        // Drive the flaky-sink retry path under a recorder and assert the
        // metered runner emitted `faucet_resilience_retries_total` with the
        // spec's `{op, class}` labels.
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use crate::resilience::{BackoffKind, ResiliencePolicy, RetryPolicy};
        use metrics_util::debugging::DebugValue;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;

        struct RetryProbeSink {
            attempts: Arc<AtomicU32>,
        }
        #[async_trait]
        impl Sink for RetryProbeSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                let n = self.attempts.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    return Err(FaucetError::HttpStatus {
                        status: 503,
                        url: "u".into(),
                        body: "".into(),
                    });
                }
                Ok(r.len())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
            // Unique connector name unused for resilience metrics (they carry
            // pipeline/row/op only) but keeps the debug_assert happy.
            fn connector_name(&self) -> &'static str {
                "retry-probe"
            }
            // Declares its plain write replay-safe, which is what now opens the
            // F29 gate. (This used to say `supports_idempotent_writes`, but
            // that promises only rows+token atomicity on the *idempotent*
            // path — using it here is what let the pipeline retry ordinary
            // INSERTs. The behaviour under test — retry a transient write and
            // succeed — is unchanged.)
            fn write_batch_is_replay_safe(&self) -> bool {
                true
            }
        }

        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();

        let attempts = Arc::new(AtomicU32::new(0));
        let sink = RetryProbeSink {
            attempts: attempts.clone(),
        };
        let pages = futures::stream::iter(vec![Ok(StreamPage {
            records: vec![json!({"a": 1})],
            bookmark: None,
        })]);
        let policy = ResiliencePolicy {
            retry: RetryPolicy {
                max_attempts: 5,
                backoff: BackoffKind::None,
                base: Duration::ZERO,
                max: Duration::ZERO,
                jitter: false,
                ..RetryPolicy::default()
            },
            ..ResiliencePolicy::default()
        };
        run_stream(
            pages,
            &sink,
            RunStreamOptions::new()
                .with_name("retry-metrics-pipeline")
                .with_resilience(policy),
        )
        .await
        .unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 3);

        let snapshot = snap.snapshot();
        let retries: u64 = snapshot
            .into_vec()
            .into_iter()
            .filter_map(|(key, _u, _d, v): (metrics_util::CompositeKey, _, _, _)| {
                if key.key().name() == "faucet_resilience_retries_total"
                    && key.key().labels().any(|l: &metrics::Label| {
                        l.key() == "pipeline" && l.value() == "retry-metrics-pipeline"
                    })
                    && key
                        .key()
                        .labels()
                        .any(|l: &metrics::Label| l.key() == "op" && l.value() == "sink_write")
                    && key
                        .key()
                        .labels()
                        .any(|l: &metrics::Label| l.key() == "class" && l.value() == "http_5xx")
                    && let DebugValue::Counter(c) = v
                {
                    Some(c)
                } else {
                    None
                }
            })
            .sum();
        assert_eq!(
            retries, 2,
            "expected 2 retries (2 transient 503s) counted with op=sink_write, class=http_5xx"
        );
    }

    // ── Schema-drift pass (#194) ─────────────────────────────────────────────

    /// Sink that reports a fixed `current_schema` and records evolve calls.
    struct SchemaSink {
        schema: Value,
        written: std::sync::Mutex<Vec<Value>>,
        evolutions: std::sync::Mutex<Vec<crate::drift::SchemaEvolution>>,
        evolvable: bool,
    }
    impl SchemaSink {
        fn new(schema: Value, evolvable: bool) -> Self {
            Self {
                schema,
                written: std::sync::Mutex::new(Vec::new()),
                evolutions: std::sync::Mutex::new(Vec::new()),
                evolvable,
            }
        }
        fn written(&self) -> Vec<Value> {
            self.written.lock().unwrap().clone()
        }
    }
    #[async_trait]
    impl Sink for SchemaSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.written.lock().unwrap().extend(records.iter().cloned());
            Ok(records.len())
        }
        async fn current_schema(&self) -> Result<Option<Value>, FaucetError> {
            Ok(Some(self.schema.clone()))
        }
        fn supports_schema_evolution(&self) -> bool {
            self.evolvable
        }
        async fn evolve_schema(
            &self,
            evo: &crate::drift::SchemaEvolution,
        ) -> Result<(), FaucetError> {
            if !self.evolvable {
                return Err(FaucetError::Sink("not evolvable".into()));
            }
            self.evolutions.lock().unwrap().push(evo.clone());
            Ok(())
        }
    }

    fn drift_opts(policy: crate::drift::SchemaDriftPolicy) -> RunStreamOptions {
        RunStreamOptions::new().with_schema_drift(policy)
    }

    fn one_page(
        records: Vec<Value>,
    ) -> impl futures_core::Stream<Item = Result<StreamPage, FaucetError>> + Unpin {
        Box::pin(futures::stream::iter(vec![Ok(StreamPage {
            records,
            bookmark: None,
        })]))
    }

    #[tokio::test]
    async fn drift_warn_writes_unchanged() {
        let sink = SchemaSink::new(
            json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            false,
        );
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Warn,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let pages = one_page(vec![json!({"id": 1, "email": "a@x.com"})]);
        let res = run_stream(pages, &sink, drift_opts(policy)).await.unwrap();
        assert_eq!(res.records_written, 1);
        // Unknown field is NOT stripped under warn.
        assert_eq!(sink.written()[0], json!({"id": 1, "email": "a@x.com"}));
    }

    #[tokio::test]
    async fn drift_ignore_strips_unknown_fields() {
        let sink = SchemaSink::new(
            json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            false,
        );
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Ignore,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let pages = one_page(vec![json!({"id": 1, "email": "a@x.com"})]);
        let res = run_stream(pages, &sink, drift_opts(policy)).await.unwrap();
        assert_eq!(res.records_written, 1);
        assert_eq!(
            sink.written()[0],
            json!({"id": 1}),
            "email must be stripped"
        );
    }

    #[tokio::test]
    async fn drift_fail_raises_schema_drift() {
        let sink = SchemaSink::new(
            json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            false,
        );
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Fail,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let pages = one_page(vec![json!({"id": 1, "email": "a@x.com"})]);
        let err = run_stream(pages, &sink, drift_opts(policy))
            .await
            .unwrap_err();
        assert!(matches!(err, FaucetError::SchemaDrift { .. }));
    }

    #[tokio::test]
    async fn drift_evolve_calls_sink_then_writes() {
        let sink = SchemaSink::new(
            json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            true,
        );
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Evolve,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let pages = one_page(vec![json!({"id": 1, "email": "a@x.com"})]);
        let res = run_stream(pages, &sink, drift_opts(policy)).await.unwrap();
        assert_eq!(res.records_written, 1);
        let evos = sink.evolutions.lock().unwrap();
        assert_eq!(evos.len(), 1);
        assert_eq!(evos[0].additions.len(), 1);
        assert_eq!(evos[0].additions[0].name, "email");
        // Page is written through (with the unknown field — destination now has it).
        assert_eq!(sink.written()[0], json!({"id": 1, "email": "a@x.com"}));
    }

    #[tokio::test]
    async fn drift_evolve_does_not_relax_not_null_for_merely_absent_column() {
        // Destination has a NOT NULL `legacy` column the page omits. By default
        // (relax_nullability_on_missing=false) the constraint must NOT be
        // dropped — a transiently-omitted column is not evidence of optionality
        // (F28). The evolution is empty, so evolve_schema is never called.
        let sink = SchemaSink::new(
            json!({"type":"object","properties":{
                "id":{"type":"integer"},
                "legacy":{"type":"string"}
            }}),
            true,
        );
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Evolve,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let pages = one_page(vec![json!({"id": 1})]);
        let res = run_stream(pages, &sink, drift_opts(policy)).await.unwrap();
        assert_eq!(res.records_written, 1);
        assert!(
            sink.evolutions.lock().unwrap().is_empty(),
            "NOT NULL must not be relaxed for a merely-absent column"
        );
    }

    #[tokio::test]
    async fn drift_evolve_relaxes_absent_column_only_with_opt_in() {
        // Same scenario, but the operator explicitly opted in.
        let sink = SchemaSink::new(
            json!({"type":"object","properties":{
                "id":{"type":"integer"},
                "legacy":{"type":"string"}
            }}),
            true,
        );
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Evolve,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: true,
        };
        let pages = one_page(vec![json!({"id": 1})]);
        let res = run_stream(pages, &sink, drift_opts(policy)).await.unwrap();
        assert_eq!(res.records_written, 1);
        let evos = sink.evolutions.lock().unwrap();
        assert_eq!(evos.len(), 1);
        assert_eq!(evos[0].relax_nullability, vec!["legacy".to_string()]);
    }

    fn not_null_legacy_sink() -> SchemaSink {
        SchemaSink::new(
            json!({"type":"object","properties":{
                "id":{"type":"integer"},
                "legacy":{"type":"string"}
            }}),
            true,
        )
    }

    fn evolve_policy(relax_on_missing: bool) -> crate::drift::SchemaDriftPolicy {
        crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Evolve,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: relax_on_missing,
        }
    }

    /// A column present in some rows and omitted from others is a widening that
    /// adds `null`, but a merely omitted field never drops NOT NULL without the
    /// flag (R551).
    #[tokio::test]
    async fn partial_omission_does_not_relax_not_null_without_flag() {
        let sink = not_null_legacy_sink();
        let pages = one_page(vec![json!({"id": 1, "legacy": "x"}), json!({"id": 2})]);
        run_stream(pages, &sink, drift_opts(evolve_policy(false)))
            .await
            .unwrap();
        for evo in sink.evolutions.lock().unwrap().iter() {
            assert!(
                evo.relax_nullability.is_empty(),
                "an omitted field must not relax NOT NULL: {evo:?}"
            );
        }
    }

    /// An explicit `null` cannot be written to a NOT NULL column, so relaxing
    /// it is what `evolve` promises, flag or not (R551).
    #[tokio::test]
    async fn explicit_null_relaxes_not_null() {
        let sink = not_null_legacy_sink();
        let pages = one_page(vec![
            json!({"id": 1, "legacy": "x"}),
            json!({"id": 2, "legacy": null}),
        ]);
        run_stream(pages, &sink, drift_opts(evolve_policy(false)))
            .await
            .unwrap();
        let evos = sink.evolutions.lock().unwrap();
        assert_eq!(evos.len(), 1, "{evos:?}");
        assert_eq!(evos[0].relax_nullability, vec!["legacy".to_string()]);
    }

    #[tokio::test]
    async fn flag_on_relaxes_for_omission() {
        let sink = not_null_legacy_sink();
        let pages = one_page(vec![json!({"id": 1, "legacy": "x"}), json!({"id": 2})]);
        run_stream(pages, &sink, drift_opts(evolve_policy(true)))
            .await
            .unwrap();
        let evos = sink.evolutions.lock().unwrap();
        assert_eq!(evos.len(), 1, "{evos:?}");
        assert_eq!(evos[0].relax_nullability, vec!["legacy".to_string()]);
    }

    /// A sink that has no schema until its first write creates the target.
    struct CreatingSink {
        created: std::sync::atomic::AtomicBool,
        evolutions: std::sync::Mutex<Vec<crate::drift::SchemaEvolution>>,
    }
    #[async_trait]
    impl Sink for CreatingSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.created
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(records.len())
        }
        async fn current_schema(&self) -> Result<Option<Value>, FaucetError> {
            Ok(self
                .created
                .load(std::sync::atomic::Ordering::SeqCst)
                .then(|| json!({"type":"object","properties":{"id":{"type":"integer"}}})))
        }
        fn supports_schema_evolution(&self) -> bool {
            true
        }
        async fn evolve_schema(
            &self,
            evo: &crate::drift::SchemaEvolution,
        ) -> Result<(), FaucetError> {
            self.evolutions.lock().unwrap().push(evo.clone());
            Ok(())
        }
    }

    #[tokio::test]
    async fn drift_baseline_is_fetched_once_the_sink_created_the_target() {
        // #862 M-054: page 1 creates the table; page 2's new field evolves it.
        let sink = CreatingSink {
            created: std::sync::atomic::AtomicBool::new(false),
            evolutions: std::sync::Mutex::new(Vec::new()),
        };
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Evolve,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let pages = Box::pin(futures::stream::iter(vec![
            Ok(StreamPage {
                records: vec![json!({"id": 1})],
                bookmark: None,
            }),
            Ok(StreamPage {
                records: vec![json!({"id": 2, "email": "a@x.com"})],
                bookmark: None,
            }),
        ]));
        let res = run_stream(pages, &sink, drift_opts(policy)).await.unwrap();
        assert_eq!(res.records_written, 2);
        let evos = sink.evolutions.lock().unwrap();
        assert_eq!(evos.len(), 1);
        assert_eq!(evos[0].additions[0].name, "email");
    }

    #[tokio::test]
    async fn drift_inert_when_sink_reports_no_schema() {
        // MockSink::current_schema defaults to None → pass is inert.
        let sink = MockSink::new();
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Fail, // would fail IF a schema were known
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let pages = one_page(vec![json!({"id": 1, "anything": true})]);
        let res = run_stream(pages, &sink, drift_opts(policy)).await.unwrap();
        assert_eq!(res.records_written, 1);
    }

    #[tokio::test]
    async fn drift_quarantine_routes_drift_rows_to_dlq() {
        let sink = SchemaSink::new(
            json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            false,
        );
        let dlq_sink = std::sync::Arc::new(MockSink::new());
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Quarantine,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let pages = one_page(vec![
            json!({"id": 1}),               // conforms → written
            json!({"id": 2, "email": "x"}), // drift → DLQ
        ]);
        let opts = RunStreamOptions::new()
            .with_schema_drift(policy)
            .with_dlq(crate::dlq::DlqConfig::new(dlq_sink.clone()));
        let res = run_stream(pages, &sink, opts).await.unwrap();
        assert_eq!(res.records_written, 1, "only the conforming row is written");
        assert_eq!(sink.written(), vec![json!({"id": 1})]);
        // The drifting row is enveloped in the DLQ.
        let dlq = dlq_sink.written();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0]["payload"], json!({"id": 2, "email": "x"}));
        assert_eq!(dlq[0]["error"]["kind"], "SchemaDrift");
    }

    #[test]
    fn quarantine_drift_rows_covers_widening_and_droppable_required() {
        use crate::drift::{ColumnChange, SchemaDiff};
        // Widening on `amount`; required `legacy` column dropped from the page.
        let diff = SchemaDiff {
            additions: vec![],
            widenings: vec![ColumnChange {
                name: "amount".into(),
                from: Some(json!({"type":"integer"})),
                to: json!({"type":"number"}),
            }],
            incompatible: vec![],
            droppable_required: vec!["legacy".into()],
        };
        let records = vec![
            json!({"id": 1, "amount": 1.5, "legacy": "x"}), // value needs the widening → DLQ
            json!({"id": 2, "amount": 7, "legacy": "y"}),   // integer fits the column → kept
            json!({"id": 3, "legacy": "z"}),                // no widened col, has legacy → kept
            json!({"id": 4}),                               // missing required `legacy` → DLQ
        ];
        // page_indices offset by 10 to prove the envelope carries the TRUE page
        // index, not the survivor-relative one (#321 L6).
        let mut page_indices = Some(vec![10, 11, 12, 13]);
        let (kept, env) = quarantine_drift_rows(
            &diff,
            &json!({}),
            crate::ColumnMatching::Exact,
            records,
            &mut page_indices,
            "sink",
            "pl",
            "",
        );
        assert_eq!(
            kept,
            vec![
                json!({"id": 2, "amount": 7, "legacy": "y"}),
                json!({"id": 3, "legacy": "z"})
            ]
        );
        assert_eq!(
            env.len(),
            2,
            "the row whose value needs the widening + the missing-required row"
        );
        assert_eq!(page_indices, Some(vec![11, 12]));
        // The quarantined rows are at page positions 10 and 13.
        let indices: Vec<i64> = env
            .iter()
            .map(|e| e["record_index"].as_i64().unwrap())
            .collect();
        assert_eq!(indices, vec![10, 13]);
    }

    #[tokio::test]
    async fn drift_quarantine_without_dlq_is_rejected() {
        let sink = SchemaSink::new(json!({"type":"object","properties":{}}), false);
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Quarantine,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let pages = one_page(vec![json!({"id": 1})]);
        let err = run_stream(pages, &sink, drift_opts(policy))
            .await
            .unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }

    /// Regression: a drift `fail` abort must NOT discard a co-resident
    /// quality-quarantine envelope. With a DLQ present the abort is deferred
    /// (like the budget/circuit aborts) so the quarantined row reaches the DLQ
    /// before the run stops — dropping it on an early `return` would silently
    /// lose data.
    #[cfg(feature = "quality")]
    #[tokio::test]
    async fn drift_fail_with_dlq_still_routes_quality_quarantine() {
        use crate::dlq::DlqConfig;
        use crate::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};

        // Destination knows only `id`; the page carries an unknown `email`
        // column → drift, and one record fails the `name` NotNull check.
        let sink = SchemaSink::new(
            json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            false,
        );
        let dlq_sink = std::sync::Arc::new(MockSink::new());
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Fail,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let spec = QualitySpec {
            record: vec![RecordCheck::NotNull {
                field: "name".into(),
                treat_missing_as_null: true,
                on_failure: OnFailure::Quarantine,
            }],
            batch: vec![],
        };
        let quality = std::sync::Arc::new(CompiledQuality::compile(&spec).unwrap());
        let pages = one_page(vec![
            json!({"id": 1, "name": "ok", "email": "a@x"}), // survives quality, drifts
            json!({"id": 2, "email": "b@x"}),               // quarantined (no name)
        ]);
        let opts = RunStreamOptions::new()
            .with_schema_drift(policy)
            .with_quality(quality)
            .with_dlq(DlqConfig::new(dlq_sink.clone()));
        let err = run_stream(pages, &sink, opts).await.unwrap_err();
        // The run still aborts on drift.
        assert!(
            matches!(err, FaucetError::SchemaDrift { .. }),
            "got {err:?}"
        );
        // …but the quality-quarantined row was written to the DLQ first, not lost.
        let dlq = dlq_sink.written();
        assert_eq!(
            dlq.len(),
            1,
            "quarantined row must reach the DLQ before abort"
        );
        assert_eq!(dlq[0]["payload"], json!({"id": 2, "email": "b@x"}));
        assert_eq!(dlq[0]["error"]["kind"], "QualityFailure");
        // Nothing from the drifting page reaches the main sink (CORE-20).
        assert!(sink.written().is_empty());
    }

    /// CORE-20: a drift `fail` with a DLQ writes neither the page's survivors
    /// nor its bookmark.
    #[tokio::test]
    async fn drift_fail_with_dlq_persists_no_bookmark() {
        use crate::dlq::DlqConfig;
        let sink = SchemaSink::new(
            json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            false,
        );
        let dlq_sink = std::sync::Arc::new(MockSink::new());
        let store = std::sync::Arc::new(crate::state::MemoryStateStore::new());
        let policy = crate::drift::SchemaDriftPolicy {
            on_drift: crate::drift::OnDrift::Fail,
            allow_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        };
        let pages = Box::pin(futures::stream::iter(vec![Ok(StreamPage {
            records: vec![json!({"id": 1, "email": "a@x"})],
            bookmark: Some(json!({"cursor": 1})),
        })]));
        let opts = RunStreamOptions::new()
            .with_schema_drift(policy)
            .with_dlq(DlqConfig::new(dlq_sink.clone()))
            .with_state(store.clone(), "k");
        let err = run_stream(pages, &sink, opts).await.unwrap_err();
        assert!(matches!(err, FaucetError::SchemaDrift { .. }), "{err:?}");
        assert!(sink.written().is_empty());
        assert!(dlq_sink.written().is_empty());
        assert_eq!(store.get("k").await.unwrap(), None);
    }

    /// CORE-27: a budget refusal under `on_batch_error: dlq_all` stops the run;
    /// the page is not DLQ'd as sink failures and the bookmark does not move.
    #[tokio::test]
    async fn budget_refusal_under_dlq_all_is_not_dlqd() {
        use crate::dlq::{DlqConfig, OnBatchError};
        struct RefusingSink;
        #[async_trait]
        impl Sink for RefusingSink {
            async fn write_batch(&self, _r: &[Value]) -> Result<usize, FaucetError> {
                unreachable!()
            }
            async fn write_batch_partial(
                &self,
                _r: &[Value],
            ) -> Result<Vec<crate::RowOutcome>, FaucetError> {
                Err(FaucetError::BudgetExceeded {
                    budget: "max_records".into(),
                    limit: 1,
                    actual: 2,
                })
            }
            fn batch_atomicity(&self) -> crate::dlq::BatchAtomicity {
                crate::dlq::BatchAtomicity::Atomic
            }
        }
        let dlq_sink = std::sync::Arc::new(MockSink::new());
        let store = std::sync::Arc::new(crate::state::MemoryStateStore::new());
        let mut dlq = DlqConfig::new(dlq_sink.clone());
        dlq.on_batch_error = OnBatchError::DlqAll;
        let pages = Box::pin(futures::stream::iter(vec![Ok(StreamPage {
            records: vec![json!({"id": 1}), json!({"id": 2})],
            bookmark: Some(json!({"cursor": 2})),
        })]));
        let opts = RunStreamOptions::new()
            .with_dlq(dlq)
            .with_state(store.clone(), "k");
        let err = run_stream(pages, &RefusingSink, opts).await.unwrap_err();
        assert!(matches!(err, FaucetError::BudgetExceeded { .. }), "{err:?}");
        assert!(dlq_sink.written().is_empty());
        assert_eq!(store.get("k").await.unwrap(), None);
    }

    /// #1168 R251 / N2: a closed consumer and an unknown-outcome failure are
    /// exempt from `dlq_all` like a budget refusal: the run fails, the DLQ stays
    /// empty and the bookmark does not move.
    #[tokio::test]
    async fn consumer_closed_and_unknown_outcome_under_dlq_all_are_not_dlqd() {
        use crate::dlq::{DlqConfig, OnBatchError};
        struct FailingSink(fn() -> FaucetError);
        #[async_trait]
        impl Sink for FailingSink {
            async fn write_batch(&self, _r: &[Value]) -> Result<usize, FaucetError> {
                unreachable!()
            }
            async fn write_batch_partial(
                &self,
                _r: &[Value],
            ) -> Result<Vec<crate::RowOutcome>, FaucetError> {
                Err((self.0)())
            }
            fn batch_atomicity(&self) -> crate::dlq::BatchAtomicity {
                crate::dlq::BatchAtomicity::Atomic
            }
        }
        let cases: [fn() -> FaucetError; 2] = [
            || FaucetError::ConsumerClosed {
                sink: "stdout".into(),
            },
            || FaucetError::OutcomeUnknown {
                operation: "sqs send".into(),
                message: "timed out".into(),
            },
        ];
        for make in cases {
            let dlq_sink = std::sync::Arc::new(MockSink::new());
            let store = std::sync::Arc::new(crate::state::MemoryStateStore::new());
            let mut dlq = DlqConfig::new(dlq_sink.clone());
            dlq.on_batch_error = OnBatchError::DlqAll;
            let pages = Box::pin(futures::stream::iter(vec![Ok(StreamPage {
                records: vec![json!({"id": 1}), json!({"id": 2})],
                bookmark: Some(json!({"cursor": 2})),
            })]));
            let opts = RunStreamOptions::new()
                .with_dlq(dlq)
                .with_state(store.clone(), "k");
            let err = run_stream(pages, &FailingSink(make), opts)
                .await
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    FaucetError::ConsumerClosed { .. } | FaucetError::OutcomeUnknown { .. }
                ),
                "{err:?}"
            );
            assert!(dlq_sink.written().is_empty());
            assert_eq!(store.get("k").await.unwrap(), None);
        }
    }

    /// CORE-58: a sink returning fewer outcomes than rows fails the page.
    #[tokio::test]
    async fn short_outcome_vector_fails_the_page() {
        use crate::dlq::DlqConfig;
        struct ShortSink;
        #[async_trait]
        impl Sink for ShortSink {
            async fn write_batch(&self, _r: &[Value]) -> Result<usize, FaucetError> {
                unreachable!()
            }
            async fn write_batch_partial(
                &self,
                _r: &[Value],
            ) -> Result<Vec<crate::RowOutcome>, FaucetError> {
                Ok(vec![Ok(())])
            }
        }
        let dlq_sink = std::sync::Arc::new(MockSink::new());
        let pages = Box::pin(futures::stream::iter(vec![Ok(StreamPage {
            records: vec![json!({"id": 1}), json!({"id": 2})],
            bookmark: None,
        })]));
        let opts = RunStreamOptions::new().with_dlq(DlqConfig::new(dlq_sink));
        let err = run_stream(pages, &ShortSink, opts).await.unwrap_err();
        assert!(
            err.to_string().contains("1 per-row outcomes for 2 rows"),
            "{err}"
        );
    }

    // ── #737 batch atomicity + outcomes, #733 source lag ─────────────────────

    struct AlwaysFailPartialSink;

    #[async_trait]
    impl Sink for AlwaysFailPartialSink {
        async fn write_batch(&self, _r: &[Value]) -> Result<usize, FaucetError> {
            Err(FaucetError::Sink("batch rejected".into()))
        }
    }

    struct AtomicSink(MockSink);

    #[async_trait]
    impl Sink for AtomicSink {
        async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
            self.0.write_batch(r).await
        }
        fn batch_atomicity(&self) -> crate::dlq::BatchAtomicity {
            crate::dlq::BatchAtomicity::Atomic
        }
    }

    fn records(n: usize) -> Vec<Value> {
        (0..n).map(|i| json!({"i": i})).collect()
    }

    #[tokio::test]
    async fn run_refuses_dlq_all_on_a_best_effort_sink() {
        let source = MockSource(records(2));
        let sink = MockSink::new();
        let dlq = DlqConfig {
            on_batch_error: OnBatchError::DlqAll,
            ..DlqConfig::new(Arc::new(MockSink::new()))
        };
        let err = Pipeline::new(&source, &sink)
            .with_dlq(dlq)
            .run()
            .await
            .unwrap_err();
        assert!(
            matches!(err, FaucetError::Config(ref m) if m.contains("dlq_all")),
            "{err}"
        );
        assert!(sink.written().is_empty(), "nothing may be read or written");
    }

    #[tokio::test]
    async fn run_accepts_dlq_all_on_an_atomic_sink_or_with_the_opt_in() {
        let source = MockSource(records(2));
        let atomic = AtomicSink(MockSink::new());
        let dlq = || DlqConfig {
            on_batch_error: OnBatchError::DlqAll,
            ..DlqConfig::new(Arc::new(MockSink::new()))
        };
        Pipeline::new(&source, &atomic)
            .with_dlq(dlq())
            .run()
            .await
            .unwrap();
        assert_eq!(atomic.0.written().len(), 2);
        let best = MockSink::new();
        Pipeline::new(&source, &best)
            .with_dlq(dlq())
            .allow_dlq_all_duplicates(true)
            .run()
            .await
            .unwrap();
        assert_eq!(best.written().len(), 2);
    }

    #[tokio::test]
    async fn batch_outcomes_count_every_write_path() {
        use crate::dlq::{BatchOutcomeCounters, BatchOutcomes};
        let source = MockSource(records(3));

        let committed = Arc::new(BatchOutcomeCounters::new());
        Pipeline::new(&source, &MockSink::new())
            .with_batch_outcomes(Arc::clone(&committed))
            .run()
            .await
            .unwrap();
        assert_eq!(committed.snapshot().committed, 1);

        let failed = Arc::new(BatchOutcomeCounters::new());
        assert!(
            Pipeline::new(&source, &FailingSink)
                .with_batch_outcomes(Arc::clone(&failed))
                .run()
                .await
                .is_err()
        );
        assert_eq!(failed.snapshot().failed, 1);

        let partial = Arc::new(BatchOutcomeCounters::new());
        Pipeline::new(&source, &PartialSink::new(vec![1]))
            .with_dlq(DlqConfig::new(Arc::new(MockSink::new())))
            .with_batch_outcomes(Arc::clone(&partial))
            .run()
            .await
            .unwrap();
        assert_eq!(partial.snapshot().dlq_partial, 1);

        let routed = Arc::new(BatchOutcomeCounters::new());
        let dlq_sink = Arc::new(MockSink::new());
        Pipeline::new(&source, &AlwaysFailPartialSink)
            .with_dlq(DlqConfig {
                on_batch_error: OnBatchError::DlqAll,
                ..DlqConfig::new(dlq_sink.clone())
            })
            .allow_dlq_all_duplicates(true)
            .with_batch_outcomes(Arc::clone(&routed))
            .run()
            .await
            .unwrap();
        assert_eq!(
            routed.snapshot(),
            BatchOutcomes {
                attempted: 1,
                dlq_all: 1,
                ..Default::default()
            }
        );
        assert_eq!(dlq_sink.written().len(), 3);
        assert!(
            dlq_sink.written().iter().all(|e| e["reason"] == "dlq_all"),
            "a whole routed batch is labelled dlq_all, not partial"
        );

        let propagated = Arc::new(BatchOutcomeCounters::new());
        assert!(
            Pipeline::new(&source, &AlwaysFailPartialSink)
                .with_dlq(DlqConfig::new(Arc::new(MockSink::new())))
                .with_batch_outcomes(Arc::clone(&propagated))
                .run()
                .await
                .is_err()
        );
        assert_eq!(propagated.snapshot().failed, 1);
    }

    #[tokio::test]
    async fn batch_outcomes_count_adaptive_and_exactly_once_writes() {
        use crate::dlq::BatchOutcomeCounters;
        let counters = Arc::new(BatchOutcomeCounters::new());
        let pages = futures::stream::iter(vec![Ok(StreamPage {
            records: records(4),
            bookmark: None,
        })]);
        run_stream_with(
            pages,
            &MockSink::new(),
            RunStreamOptions::new().with_adaptive(
                serde_json::from_value(json!({"enabled": true, "min": 1, "max": 2})).unwrap(),
            ),
            StreamExtras {
                batch_outcomes: Some(Arc::clone(&counters)),
                ..StreamExtras::default()
            },
        )
        .await
        .unwrap();
        assert!(
            counters.snapshot().committed >= 2,
            "{:?}",
            counters.snapshot()
        );

        let eo = Arc::new(BatchOutcomeCounters::new());
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let sink = IdempotentMockSink::new();
        let pages = futures::stream::iter(vec![
            Ok(StreamPage {
                records: records(1),
                bookmark: Some(json!(1)),
            }),
            Ok(StreamPage {
                records: records(1),
                bookmark: None,
            }),
        ]);
        run_stream_with(
            pages,
            &sink,
            RunStreamOptions::new()
                .with_state(store, "k".to_string())
                .with_delivery(crate::idempotency::DeliveryMode::ExactlyOnce),
            StreamExtras {
                batch_outcomes: Some(Arc::clone(&eo)),
                ..StreamExtras::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(eo.snapshot().committed, 2);
    }

    struct LaggingSource {
        polls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl Source for LaggingSource {
        async fn fetch_with_context(
            &self,
            _: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(records(3))
        }
        async fn lag(&self) -> Result<Option<crate::lag::SourceLag>, FaucetError> {
            let n = self
                .polls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(Some(crate::lag::SourceLag::events(100 - n as u64)))
        }
    }

    #[tokio::test]
    async fn lag_is_polled_on_the_first_page_and_at_the_end() {
        let source = LaggingSource {
            polls: std::sync::atomic::AtomicUsize::new(0),
        };
        let observer = Arc::new(crate::lag::LagObserver::new());
        Pipeline::new(&source, &MockSink::new())
            .with_lag_observer(Arc::clone(&observer))
            .run()
            .await
            .unwrap();
        assert_eq!(source.polls.load(std::sync::atomic::Ordering::Relaxed), 2);
        assert_eq!(observer.last(), Some(crate::lag::SourceLag::events(99)));
    }
}

/// The error a complete read fails with when it wrote more keys than its
/// cleanup can track. The run's position has been saved, so the next run
/// resumes instead of reading the whole dataset again.
fn complete_read_overflow_error(max_keys: usize) -> FaucetError {
    // A runtime outcome of the data's size, not a configuration mistake.
    FaucetError::Sink(format!(
        "cleanup: the complete read wrote more than {max_keys} distinct keys, so it could not \
         tell which destination rows are absent from the source. Nothing was deleted, and the \
         run's position was saved so the next run resumes instead of reading the whole dataset \
         again; destination rows of items deleted at the source are kept. Raise the source's \
         complete-read key ceiling (DynamoDB: `resnapshot_max_keys`) or rebuild the destination \
         with an overwrite snapshot to remove them"
    ))
}

#[cfg(test)]
mod cleanup_tests {
    //! Pipeline wiring for scoped cleanup (#478). The pure policy/accumulator
    //! logic lives in `crate::cleanup`; these cover the *timing*, which is the
    //! whole safety argument: when the delete fires, when it must not, and which
    //! records count as "written".
    use super::*;
    use crate::cleanup::{CleanupPolicy, CleanupTracker, SeenKeys};
    use async_trait::async_trait;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};
    use tokio_util::sync::CancellationToken;

    /// Records what `cleanup_scope` was asked to do, so a test can assert both
    /// that it fired and with which key set.
    #[derive(Default)]
    struct CleanupSink {
        written: Mutex<Vec<Value>>,
        cleanup_calls: Mutex<Vec<Vec<String>>>,
        supports: bool,
        fail_writes: bool,
        whole_destination: bool,
        fail_cleanup: bool,
    }

    impl CleanupSink {
        fn whole() -> Self {
            Self {
                supports: true,
                whole_destination: true,
                ..Default::default()
            }
        }
        fn new() -> Self {
            Self {
                supports: true,
                ..Default::default()
            }
        }
        fn unsupported() -> Self {
            Self::default()
        }
        fn failing() -> Self {
            Self {
                supports: true,
                fail_writes: true,
                ..Default::default()
            }
        }
        fn calls(&self) -> Vec<Vec<String>> {
            self.cleanup_calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl Sink for CleanupSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            if self.fail_writes {
                return Err(FaucetError::Sink("boom".into()));
            }
            self.written.lock().unwrap().extend(records.iter().cloned());
            Ok(records.len())
        }
        fn supports_cleanup(&self) -> bool {
            self.supports
        }
        async fn cleanup_scope(
            &self,
            scope: &BTreeMap<String, Value>,
            seen: &SeenKeys,
        ) -> Result<u64, FaucetError> {
            assert!(
                self.whole_destination || !scope.is_empty(),
                "a scoped policy must never pass an empty scope"
            );
            if self.fail_cleanup {
                return Err(FaucetError::Sink("cleanup failed".into()));
            }
            let mut ids: Vec<String> = seen
                .keys()
                .iter()
                .map(|k| {
                    k.0.iter()
                        .map(|(_, v)| v.to_string())
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect();
            ids.sort();
            self.cleanup_calls.lock().unwrap().push(ids);
            Ok(3)
        }
    }

    fn policy(max_keys: usize) -> Arc<CleanupPolicy> {
        Arc::new(
            CleanupPolicy::new(
                BTreeMap::from([("contact_id".to_string(), json!(7))]),
                vec!["id".to_string()],
                max_keys,
            )
            .unwrap(),
        )
    }

    /// Minimal source: yields one page of `records`.
    struct VecSource(Vec<Value>);

    #[async_trait]
    impl Source for VecSource {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(self.0.clone())
        }
    }

    fn src(records: Vec<Value>) -> VecSource {
        VecSource(records)
    }

    // ── Complete-read cleanup ────────────────────────────────────────────────

    /// Yields `[{id:1}]` then `[{id:2}]` (each with a bookmark), driving the
    /// complete-read signal through `begin` (before the first page) and, when
    /// `finish`, `complete` (after the last).
    struct CompleteReadSource {
        signal: crate::cleanup::ReadCompleteness,
        begin: bool,
        finish: bool,
    }

    #[async_trait]
    impl Source for CompleteReadSource {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(Vec::new())
        }
        fn stream_pages<'a>(
            &'a self,
            _context: &'a std::collections::HashMap<String, Value>,
            _batch_size: usize,
        ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
            Box::pin(async_stream::try_stream! {
                self.signal.reset();
                if self.begin {
                    self.signal.begin();
                }
                yield StreamPage { records: vec![json!({"id": 1})], bookmark: Some(json!(1)) };
                yield StreamPage { records: vec![json!({"id": 2})], bookmark: Some(json!(2)) };
                if self.finish {
                    self.signal.complete();
                }
            })
        }
        fn state_key(&self) -> Option<String> {
            Some("cr".into())
        }
        fn read_completeness(&self) -> Option<crate::cleanup::ReadCompleteness> {
            Some(self.signal.clone())
        }
    }

    fn complete_read_source(begin: bool, finish: bool) -> CompleteReadSource {
        CompleteReadSource {
            signal: crate::cleanup::ReadCompleteness::new(),
            begin,
            finish,
        }
    }

    fn whole_policy() -> Arc<CleanupPolicy> {
        Arc::new(CleanupPolicy::for_complete_read(vec!["id".into()], 100).unwrap())
    }

    async fn stored(store: &Arc<dyn StateStore>) -> Option<Value> {
        store
            .get("cr")
            .await
            .unwrap()
            .map(|v| crate::state_version::peel_versioned(&v))
    }

    #[tokio::test]
    async fn a_complete_read_deletes_what_it_did_not_write_then_saves_its_position() {
        let sink = CleanupSink::whole();
        let source = complete_read_source(true, true);
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .with_cleanup(whole_policy())
            .run()
            .await
            .expect("run succeeds");
        assert_eq!(sink.calls(), vec![vec!["1".to_string(), "2".to_string()]]);
        assert_eq!(stored(&store).await, Some(json!(2)));
    }

    #[tokio::test]
    async fn an_ordinary_run_neither_deletes_nor_holds_its_position() {
        let sink = CleanupSink::whole();
        let source = complete_read_source(false, false);
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .with_cleanup(whole_policy())
            .run()
            .await
            .expect("run succeeds");
        assert!(sink.calls().is_empty());
        assert_eq!(stored(&store).await, Some(json!(2)));
    }

    #[tokio::test]
    async fn an_unfinished_complete_read_keeps_the_previous_position() {
        let sink = CleanupSink::whole();
        let source = complete_read_source(true, false);
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .with_cleanup(whole_policy())
            .run()
            .await
            .expect("run succeeds");
        assert!(sink.calls().is_empty());
        assert_eq!(stored(&store).await, None, "the next run must read again");
    }

    #[tokio::test]
    async fn a_failed_complete_read_cleanup_keeps_the_previous_position() {
        let sink = CleanupSink {
            fail_cleanup: true,
            ..CleanupSink::whole()
        };
        let source = complete_read_source(true, true);
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let err = Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .with_cleanup(whole_policy())
            .run()
            .await
            .expect_err("the failed delete fails the run");
        assert!(err.to_string().contains("cleanup failed"), "{err}");
        assert_eq!(stored(&store).await, None);
    }

    #[tokio::test]
    async fn an_overflowing_complete_read_saves_its_position_and_fails_once() {
        let sink = CleanupSink::whole();
        let source = complete_read_source(true, true);
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let tight = Arc::new(CleanupPolicy::for_complete_read(vec!["id".into()], 1).unwrap());
        let err = Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .with_cleanup(tight)
            .run()
            .await
            .expect_err("an overflow fails the run");
        assert!(
            matches!(err, FaucetError::Sink(_)),
            "a runtime outcome, not a configuration error: {err:?}"
        );
        let msg = err.to_string();
        assert!(msg.contains("more than 1 distinct keys"), "{msg}");
        assert!(msg.contains("position was saved"), "{msg}");
        assert!(sink.calls().is_empty(), "nothing is deleted");
        assert_eq!(
            stored(&store).await,
            Some(json!(2)),
            "the position is saved so the next run does not read everything again"
        );
    }

    #[tokio::test]
    async fn the_source_ceiling_replaces_the_policy_ceiling_for_a_complete_read() {
        let sink = CleanupSink::whole();
        let mut source = complete_read_source(true, true);
        source.signal = crate::cleanup::ReadCompleteness::new().with_max_keys(1);
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let err = Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .with_cleanup(whole_policy())
            .run()
            .await
            .expect_err("the source's ceiling of 1 is exceeded by 2 keys");
        assert!(
            err.to_string().contains("more than 1 distinct keys"),
            "{err}"
        );

        let sink = CleanupSink::whole();
        let mut source = complete_read_source(true, true);
        source.signal = crate::cleanup::ReadCompleteness::new().with_max_keys(5);
        let tight = Arc::new(CleanupPolicy::for_complete_read(vec!["id".into()], 1).unwrap());
        Pipeline::new(&source, &sink)
            .with_cleanup(tight)
            .run()
            .await
            .expect("the source raised the ceiling above the policy's");
        assert_eq!(sink.calls(), vec![vec!["1".to_string(), "2".to_string()]]);
    }

    #[test]
    fn read_completeness_floors_its_ceiling() {
        assert_eq!(crate::cleanup::ReadCompleteness::new().max_keys(), None);
        assert_eq!(
            crate::cleanup::ReadCompleteness::new()
                .with_max_keys(0)
                .max_keys(),
            Some(1)
        );
    }

    #[tokio::test]
    async fn a_complete_read_policy_is_inert_for_a_source_without_the_signal() {
        let sink = CleanupSink::unsupported();
        let source = src(vec![json!({"id": 1})]);
        Pipeline::new(&source, &sink)
            .with_cleanup(whole_policy())
            .run()
            .await
            .expect("no signal, no cleanup — and no cleanup-capable sink needed");
        assert!(sink.calls().is_empty());
    }

    #[test]
    fn a_complete_read_policy_needs_a_key() {
        assert!(CleanupPolicy::for_complete_read(Vec::new(), 1).is_err());
        let p = CleanupPolicy::for_complete_read(vec!["id".into()], 0).unwrap();
        assert!(p.scope.is_empty() && p.max_keys == 1);
        assert_eq!(p.trigger, crate::cleanup::CleanupTrigger::CompleteRead);
    }

    // ── CleanupTracker (the accumulator half) ────────────────────────────────

    #[tokio::test]
    async fn tracker_counts_rows_that_fail_into_the_dlq() {
        // A row handed to the sink that fails is still a record the source
        // claimed present, so it must count as seen — otherwise cleanup would
        // delete its destination row.
        let sink = CleanupSink::new();
        let p = policy(100);
        let tracker = CleanupTracker::new(&sink, &p);
        let page = vec![json!({"id": 1}), json!({"id": 2})];
        // The default `write_batch_partial` delegates to `write_batch`.
        tracker.write_batch_partial(&page).await.unwrap();
        assert_eq!(tracker.tracked(), 2);
    }

    #[tokio::test]
    async fn tracker_counts_a_page_whose_whole_batch_failed() {
        let sink = CleanupSink::failing();
        let p = policy(100);
        let tracker = CleanupTracker::new(&sink, &p);
        let page = vec![json!({"id": 1}), json!({"id": 2})];
        assert!(tracker.write_batch_partial(&page).await.is_err());
        assert_eq!(tracker.tracked(), 2);
    }

    #[tokio::test]
    async fn cleanup_keeps_rows_of_a_page_routed_to_the_dlq_by_dlq_all() {
        use crate::dlq::{DlqConfig, OnBatchError};
        let sink = CleanupSink::failing();
        let dlq_sink: Arc<dyn Sink> = Arc::new(CleanupSink::new());
        let dlq = DlqConfig {
            on_batch_error: OnBatchError::DlqAll,
            ..DlqConfig::new(dlq_sink)
        };
        let source = src(vec![json!({"id": 1}), json!({"id": 2})]);
        Pipeline::new(&source, &sink)
            .with_dlq(dlq)
            .allow_dlq_all_duplicates(true)
            .with_cleanup(policy(100))
            .run()
            .await
            .expect("the failed page is routed to the DLQ and the run succeeds");
        assert_eq!(sink.calls(), vec![vec!["1".to_string(), "2".to_string()]]);
    }

    #[tokio::test]
    async fn tracker_refuses_to_delete_after_an_overflow() {
        let sink = CleanupSink::new();
        let p = policy(1);
        let tracker = CleanupTracker::new(&sink, &p);
        tracker
            .write_batch(&[json!({"id": 1}), json!({"id": 2})])
            .await
            .unwrap();
        let err = tracker
            .finish(&p)
            .await
            .expect_err("an overflowed tracker must refuse");
        assert!(matches!(err, FaucetError::Sink(_)), "{err:?}");
        assert!(err.to_string().contains("Nothing was deleted"), "{err}");
        assert!(
            sink.calls().is_empty(),
            "the sink must never be asked to delete"
        );
    }

    // ── Pipeline timing (the firing half) ────────────────────────────────────

    #[tokio::test]
    async fn fires_once_at_a_natural_end_with_every_written_key() {
        let sink = CleanupSink::new();
        let source = src(vec![json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]);
        let result = Pipeline::new(&source, &sink)
            .with_cleanup(policy(100))
            .run()
            .await
            .expect("run succeeds");
        assert_eq!(result.records_written, 3);
        let calls = sink.calls();
        assert_eq!(calls.len(), 1, "exactly one cleanup per run");
        assert_eq!(calls[0], vec!["1", "2", "3"]);
    }

    #[tokio::test]
    async fn empty_result_set_still_fires_with_no_keys() {
        // THE motivating case: a scope whose records all disappeared. The fetch
        // returns nothing, so the delete must clear the scope. A design that
        // inferred scopes from observed records would never fire here.
        let sink = CleanupSink::new();
        let source = src(vec![]);
        Pipeline::new(&source, &sink)
            .with_cleanup(policy(100))
            .run()
            .await
            .unwrap();
        let calls = sink.calls();
        assert_eq!(calls.len(), 1, "must still fire on an empty fetch");
        assert!(
            calls[0].is_empty(),
            "no keys written → delete the whole scope"
        );
    }

    #[tokio::test]
    async fn skipped_when_the_run_was_cancelled() {
        let sink = CleanupSink::new();
        let source = src(vec![json!({"id": 1})]);
        let token = CancellationToken::new();
        token.cancel();
        Pipeline::new(&source, &sink)
            .with_cleanup(policy(100))
            .with_cancel(token)
            .run()
            .await
            .expect("a cancelled run still returns Ok with partial output flushed");
        assert!(
            sink.calls().is_empty(),
            "cleanup must not run after a cancellation"
        );
    }

    #[tokio::test]
    async fn not_fired_when_the_run_failed() {
        let sink = CleanupSink::failing();
        let source = src(vec![json!({"id": 1})]);
        let err = Pipeline::new(&source, &sink)
            .with_cleanup(policy(100))
            .run()
            .await
            .expect_err("the write failure must propagate");
        assert!(err.to_string().contains("boom"), "{err}");
        assert!(
            sink.calls().is_empty(),
            "a failed run never wrote the authoritative set"
        );
    }

    #[tokio::test]
    async fn refuses_and_deletes_nothing_when_the_key_ceiling_is_breached() {
        let sink = CleanupSink::new();
        let source = src(vec![json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]);
        let err = Pipeline::new(&source, &sink)
            .with_cleanup(policy(2))
            .run()
            .await
            .expect_err("must fail rather than partially delete");
        assert!(err.to_string().contains("Nothing was deleted"), "{err}");
        assert!(sink.calls().is_empty());
    }

    #[tokio::test]
    async fn rejects_a_sink_that_does_not_support_cleanup() {
        let sink = CleanupSink::unsupported();
        let source = src(vec![json!({"id": 1})]);
        let err = Pipeline::new(&source, &sink)
            .with_cleanup(policy(100))
            .run()
            .await
            .expect_err("unsupported sink must be rejected");
        assert!(
            err.to_string().contains("does not support scoped cleanup"),
            "{err}"
        );
        assert!(
            sink.written.lock().unwrap().is_empty(),
            "must fail before writing anything"
        );
    }

    #[tokio::test]
    async fn unsupported_cleanup_is_refused_before_overwrite_staging_begins() {
        struct OverwriteNoCleanup(Arc<Mutex<Vec<String>>>);
        #[async_trait]
        impl Sink for OverwriteNoCleanup {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                Ok(records.len())
            }
            fn is_overwrite(&self) -> bool {
                true
            }
            async fn begin_overwrite(&self) -> Result<(), FaucetError> {
                self.0.lock().unwrap().push("begin".into());
                Ok(())
            }
            async fn abort_overwrite(&self) -> Result<(), FaucetError> {
                self.0.lock().unwrap().push("abort".into());
                Ok(())
            }
        }
        let events = Arc::new(Mutex::new(Vec::new()));
        let sink = OverwriteNoCleanup(events.clone());
        let source = src(vec![json!({"id": 1})]);
        let err = Pipeline::new(&source, &sink)
            .with_cleanup(policy(100))
            .run()
            .await
            .expect_err("unsupported sink must be rejected");
        assert!(
            matches!(&err, FaucetError::Config(m) if m.contains("scoped cleanup")),
            "{err}"
        );
        assert!(
            events.lock().unwrap().is_empty(),
            "no staging may be created"
        );
    }

    #[tokio::test]
    async fn no_policy_leaves_the_write_path_untouched() {
        let sink = CleanupSink::new();
        let source = src(vec![json!({"id": 1})]);
        let result = Pipeline::new(&source, &sink).run().await.unwrap();
        assert_eq!(result.records_written, 1);
        assert!(sink.calls().is_empty(), "no policy → no cleanup");
    }

    #[tokio::test]
    async fn rows_missing_the_key_are_not_tracked_but_do_not_break_the_pass() {
        let sink = CleanupSink::new();
        let source = src(vec![json!({"id": 1}), json!({"no_key": true})]);
        Pipeline::new(&source, &sink)
            .with_cleanup(policy(100))
            .run()
            .await
            .unwrap();
        assert_eq!(sink.calls()[0], vec!["1"]);
    }

    // ── Native byte-passthrough fast path (#633) ─────────────────────────────

    /// A source that emits CSV bytes natively and also supports the `Value`
    /// path (so a fallback test can exercise both).
    struct NativeCsvSource {
        batches: usize,
        /// Emit a bookmark on every batch (CDC-style) instead of only the last.
        bookmark_every: bool,
        /// Natural state key, when resumability should be exercised.
        key: Option<&'static str>,
        /// Fail the stream instead of yielding this batch.
        fail_at: Option<usize>,
        empty_first: bool,
        cancel_at_eof: Option<crate::CancellationToken>,
    }

    impl NativeCsvSource {
        fn new(batches: usize) -> Self {
            Self {
                batches,
                bookmark_every: false,
                key: None,
                fail_at: None,
                empty_first: false,
                cancel_at_eof: None,
            }
        }
    }

    #[async_trait]
    impl Source for NativeCsvSource {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![json!({"a": 1})])
        }
        fn state_key(&self) -> Option<String> {
            self.key.map(str::to_string)
        }
        fn native_output_formats(&self) -> &'static [crate::native::NativeFormat] {
            &[crate::native::NativeFormat::Csv]
        }
        fn stream_native<'a>(
            &'a self,
            _context: &'a std::collections::HashMap<String, Value>,
            format: crate::native::NativeFormat,
            _batch_size: usize,
        ) -> Pin<Box<dyn Stream<Item = Result<crate::native::NativeBatch, FaucetError>> + Send + 'a>>
        {
            assert_eq!(format, crate::native::NativeFormat::Csv);
            let n = self.batches;
            let every = self.bookmark_every;
            let fail_at = self.fail_at;
            let empty_first = self.empty_first;
            let cancel_at_eof = self.cancel_at_eof.clone();
            Box::pin(async_stream::stream! {
                if empty_first {
                    yield Ok(crate::native::NativeBatch::bytes(format, Vec::new())
                        .with_records(Some(0)));
                }
                for i in 0..n {
                    if fail_at == Some(i) {
                        yield Err(FaucetError::Source("connection lost".into()));
                        return;
                    }
                    let last = i + 1 == n;
                    let bytes = format!("h\nrow{i}\n").into_bytes();
                    let bm = if every || last { Some(json!({"page": i})) } else { None };
                    yield Ok(crate::native::NativeBatch::bytes(
                        crate::native::NativeFormat::Csv, bytes,
                    ).with_records(Some(1)).with_bookmark(bm));
                }
                if let Some(token) = cancel_at_eof {
                    token.cancel();
                }
            })
        }
    }

    /// A sink advertising a BigQuery-like native CSV load capability, recording
    /// every `load_native` call, flushes, and the overwrite lifecycle.
    struct NativeRecordingSink {
        loads: Arc<std::sync::Mutex<Vec<(usize, bool)>>>, // (rows, first_batch)
        modes: Arc<std::sync::Mutex<Vec<crate::write_mode::WriteMode>>>,
        events: Arc<std::sync::Mutex<Vec<String>>>,
        overwrite: bool,
        dedups: bool,
    }

    impl NativeRecordingSink {
        fn new(overwrite: bool) -> Self {
            Self {
                loads: Arc::new(std::sync::Mutex::new(Vec::new())),
                modes: Arc::new(std::sync::Mutex::new(Vec::new())),
                events: Arc::new(std::sync::Mutex::new(Vec::new())),
                overwrite,
                dedups: false,
            }
        }

        /// An upsert-configured sink (`write_mode: upsert` + key).
        fn upserting() -> Self {
            Self {
                dedups: true,
                ..Self::new(false)
            }
        }
    }

    #[async_trait]
    impl Sink for NativeRecordingSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.events
                .lock()
                .unwrap()
                .push(format!("write:{}", records.len()));
            Ok(records.len())
        }
        fn native_load_capabilities(&self) -> Vec<crate::native::NativeLoadCapability> {
            vec![crate::native::NativeLoadCapability {
                format: crate::native::NativeFormat::Csv,
                mechanism: "mock-load",
                write_modes: &[
                    crate::write_mode::WriteMode::Append,
                    crate::write_mode::WriteMode::Overwrite,
                ],
            }]
        }
        async fn load_native(
            &self,
            batch: crate::native::NativeBatch,
            _scope: &str,
            ctx: crate::native::NativeLoadContext,
        ) -> Result<usize, FaucetError> {
            // Drain the payload to prove the sink consumes bytes, not `Value`.
            let rows = match batch.payload {
                crate::native::NativePayload::Bytes(b) => {
                    assert_eq!(b.is_empty(), batch.records == Some(0));
                    batch.records.unwrap_or(0) as usize
                }
                crate::native::NativePayload::Stream(mut s) => {
                    use futures::StreamExt;
                    let mut got = false;
                    while let Some(chunk) = s.next().await {
                        chunk?;
                        got = true;
                    }
                    assert!(got);
                    batch.records.unwrap_or(0) as usize
                }
            };
            self.loads.lock().unwrap().push((rows, ctx.first_batch));
            self.modes.lock().unwrap().push(ctx.write_mode);
            Ok(rows)
        }
        async fn flush(&self) -> Result<(), FaucetError> {
            self.events.lock().unwrap().push("flush".into());
            Ok(())
        }
        fn is_overwrite(&self) -> bool {
            self.overwrite
        }
        fn dedups_by_key(&self) -> bool {
            self.dedups
        }
        async fn begin_overwrite(&self) -> Result<(), FaucetError> {
            self.events.lock().unwrap().push("begin".into());
            Ok(())
        }
        async fn commit_overwrite(&self) -> Result<(), FaucetError> {
            self.events.lock().unwrap().push("commit".into());
            Ok(())
        }
        async fn abort_overwrite(&self) -> Result<(), FaucetError> {
            self.events.lock().unwrap().push("abort".into());
            Ok(())
        }
    }

    /// Events that indicate the `Value` write path or the generic overwrite
    /// lifecycle ran (flushes are recorded too but are legitimate on the
    /// native path).
    fn value_path_events(events: &std::sync::Mutex<Vec<String>>) -> Vec<String> {
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e != "flush")
            .cloned()
            .collect()
    }

    fn flush_count(events: &std::sync::Mutex<Vec<String>>) -> usize {
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "flush")
            .count()
    }

    #[tokio::test]
    async fn native_path_selected_and_appends() {
        let source = NativeCsvSource::new(2);
        let sink = NativeRecordingSink::new(false);
        let loads = sink.loads.clone();
        let events = sink.events.clone();
        let result = Pipeline::new(&source, &sink).run().await.unwrap();
        // Two native loads, first flagged first_batch, second not.
        let loads = loads.lock().unwrap().clone();
        assert_eq!(loads, vec![(1, true), (1, false)]);
        assert_eq!(result.records_written, 2);
        assert_eq!(result.bookmark, Some(json!({"page": 1})));
        // The `Value` write path was never used.
        assert!(
            value_path_events(&events).is_empty(),
            "no Value writes: {events:?}"
        );
    }

    #[tokio::test]
    async fn native_path_fills_the_run_row_accounts() {
        let source = NativeCsvSource::new(3);
        let sink = NativeRecordingSink::new(false);
        let accounts = Arc::new(crate::accounting::RowAccounts::default());
        let result = Pipeline::new(&source, &sink)
            .with_row_accounts(Arc::clone(&accounts))
            .run()
            .await
            .unwrap();
        assert_eq!(result.records_written, 3);
        let snap = accounts.snapshot();
        assert_eq!((snap.offered, snap.accepted, snap.unaccounted), (3, 3, 0));
    }

    /// Fails its second flush; forwards everything else.
    struct SecondFlushFails<S>(S, std::sync::atomic::AtomicUsize);

    #[async_trait]
    impl<S: Sink> Sink for SecondFlushFails<S> {
        crate::forward_sink!(0; except flush);
        async fn flush(&self) -> Result<(), FaucetError> {
            match self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                1 => Err(FaucetError::Sink("store refused".into())),
                _ => self.0.flush().await,
            }
        }
    }

    #[tokio::test]
    async fn a_failed_native_run_confirms_the_rows_of_completed_checkpoints() {
        let mut source = NativeCsvSource::new(3);
        source.bookmark_every = true;
        let sink = SecondFlushFails(NativeRecordingSink::new(false), Default::default());
        let accounts = Arc::new(crate::accounting::RowAccounts::default());
        let err = Pipeline::new(&source, &sink)
            .with_row_accounts(Arc::clone(&accounts))
            .run()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("store refused"), "{err}");
        assert!(
            !sink.0.loads.lock().unwrap().is_empty(),
            "the native path ran"
        );
        let rows = accounts.snapshot();
        assert_eq!((rows.accepted, rows.confirmed), (2, 1));
    }

    #[tokio::test]
    async fn a_failed_row_run_confirms_the_rows_of_completed_checkpoints() {
        struct Bookmarked;
        #[async_trait]
        impl Source for Bookmarked {
            async fn fetch_with_context(
                &self,
                _ctx: &std::collections::HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                unreachable!()
            }
            fn stream_pages<'a>(
                &'a self,
                _ctx: &'a std::collections::HashMap<String, Value>,
                _batch_size: usize,
            ) -> std::pin::Pin<
                Box<dyn futures_core::Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>,
            > {
                Box::pin(async_stream::try_stream! {
                    yield StreamPage { records: vec![json!({"i": 1}), json!({"i": 2})], bookmark: Some(json!(1)) };
                    yield StreamPage { records: vec![json!({"i": 3})], bookmark: Some(json!(2)) };
                    yield StreamPage { records: vec![json!({"i": 4})], bookmark: Some(json!(3)) };
                })
            }
        }
        struct Plain;
        #[async_trait]
        impl Sink for Plain {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                Ok(records.len())
            }
        }
        let sink = SecondFlushFails(Plain, Default::default());
        let accounts = Arc::new(crate::accounting::RowAccounts::default());
        let err = Pipeline::new(&Bookmarked, &sink)
            .with_row_accounts(Arc::clone(&accounts))
            .run()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("store refused"), "{err}");
        let rows = accounts.snapshot();
        assert_eq!((rows.accepted, rows.confirmed), (3, 2));
    }

    /// A source whose native batches carry no row count.
    struct UncountedNativeSource;

    #[async_trait]
    impl Source for UncountedNativeSource {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![])
        }
        fn native_output_formats(&self) -> &'static [crate::native::NativeFormat] {
            &[crate::native::NativeFormat::Csv]
        }
        fn stream_native<'a>(
            &'a self,
            _context: &'a std::collections::HashMap<String, Value>,
            _format: crate::native::NativeFormat,
            _batch_size: usize,
        ) -> Pin<Box<dyn Stream<Item = Result<crate::native::NativeBatch, FaucetError>> + Send + 'a>>
        {
            Box::pin(futures::stream::iter((0..2).map(|i| {
                Ok(crate::native::NativeBatch::bytes(
                    crate::native::NativeFormat::Csv,
                    format!("h\nrow{i}\n").into_bytes(),
                )
                .with_bookmark((i == 1).then(|| json!({"page": i}))))
            })))
        }
    }

    /// Hands every hook, `load_native` included, to the recording sink.
    struct ForwardingNative(NativeRecordingSink);

    #[async_trait]
    impl Sink for ForwardingNative {
        crate::forward_sink!(0);
    }

    /// Loads nothing of what it is offered.
    struct DroppingNative(NativeRecordingSink);

    #[async_trait]
    impl Sink for DroppingNative {
        crate::forward_sink!(0; except load_native);
        async fn load_native(
            &self,
            _batch: crate::native::NativeBatch,
            _scope: &str,
            _ctx: crate::native::NativeLoadContext,
        ) -> Result<usize, FaucetError> {
            Ok(0)
        }
    }

    /// An uncounted native batch is loaded unchecked (a forwarding wrapper
    /// passes the load through); a counted one the sink only partly accepts
    /// fails the run with the rows unaccounted for.
    #[tokio::test]
    async fn native_loads_are_checked_against_the_rows_offered() {
        let sink = ForwardingNative(NativeRecordingSink::new(false));
        let result = Pipeline::new(&UncountedNativeSource, &sink)
            .run()
            .await
            .unwrap();
        assert_eq!(sink.0.loads.lock().unwrap().len(), 2);
        assert_eq!(result.bookmark, Some(json!({"page": 1})));

        let short = DroppingNative(NativeRecordingSink::new(false));
        let err = Pipeline::new(&NativeCsvSource::new(1), &short)
            .run()
            .await
            .unwrap_err();
        assert!(
            matches!(err, FaucetError::RowsUnaccounted { .. }),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn native_path_persists_bookmark() {
        let source = NativeCsvSource {
            key: Some("native-test"),
            ..NativeCsvSource::new(1)
        };
        let sink = NativeRecordingSink::new(false);
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();
        assert_eq!(sink.loads.lock().unwrap().len(), 1);
        // The final batch's bookmark landed in the state store under the
        // source's natural key.
        assert_eq!(
            store
                .get("native-test")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!({"page": 0}))
        );
    }

    #[tokio::test]
    async fn native_path_overwrite_owned_by_mechanism_via_first_batch() {
        // An overwrite sink whose native mechanism lists `Overwrite` owns the
        // truncate/append itself via `NativeLoadContext` — the pipeline does NOT
        // drive the generic begin/commit staging lifecycle (that path is
        // `Value`-based and can't apply to byte loads).
        let source = NativeCsvSource::new(2);
        let sink = NativeRecordingSink::new(true);
        let modes = sink.modes.clone();
        let loads = sink.loads.clone();
        let events = sink.events.clone();
        let accounts = Arc::new(crate::RowAccounts::default());
        Pipeline::new(&source, &sink)
            .with_row_accounts(Arc::clone(&accounts))
            .run()
            .await
            .unwrap();
        let rows = accounts.snapshot();
        assert_eq!((rows.accepted, rows.confirmed), (2, 2));
        // Every load saw write_mode=Overwrite; the sink keys truncate off
        // first_batch (true then false).
        assert_eq!(
            *modes.lock().unwrap(),
            vec![
                crate::write_mode::WriteMode::Overwrite,
                crate::write_mode::WriteMode::Overwrite
            ]
        );
        assert_eq!(*loads.lock().unwrap(), vec![(1, true), (1, false)]);
        // The generic overwrite lifecycle was never invoked.
        assert!(
            value_path_events(&events).is_empty(),
            "no begin/commit: {events:?}"
        );
    }

    #[tokio::test]
    async fn native_empty_load_preserves_the_first_overwrite_batch() {
        let source = NativeCsvSource {
            empty_first: true,
            ..NativeCsvSource::new(2)
        };
        for overwrite in [true, false] {
            let sink = NativeRecordingSink::new(overwrite);
            let result = Pipeline::new(&source, &sink).run().await.unwrap();

            assert_eq!(result.records_written, 2);
            assert_eq!(
                *sink.loads.lock().unwrap(),
                vec![(0, true), (1, overwrite), (1, false)]
            );
        }
    }

    #[tokio::test]
    async fn native_overwrite_flushes_exactly_once_despite_midrun_bookmarks() {
        // A checkpointing source under overwrite must NOT trigger a mid-run
        // flush — that would finalize the truncate-load and turn the full
        // refresh into truncate + partial appends. One terminal flush only,
        // and the bookmark is persisted only after it.
        let source = NativeCsvSource {
            bookmark_every: true,
            key: Some("ovw-key"),
            ..NativeCsvSource::new(3)
        };
        let sink = NativeRecordingSink::new(true);
        let events = sink.events.clone();
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());
        let result = Pipeline::new(&source, &sink)
            .with_state_store(Arc::clone(&store))
            .run()
            .await
            .unwrap();
        assert_eq!(flush_count(&events), 1, "one terminal flush: {events:?}");
        assert_eq!(result.bookmark, Some(json!({"page": 2})));
        assert_eq!(
            store
                .get("ovw-key")
                .await
                .unwrap()
                .map(|v| crate::state_version::peel_versioned(&v)),
            Some(json!({"page": 2})),
            "bookmark persisted after the terminal flush"
        );
    }

    #[tokio::test]
    async fn native_overwrite_cancel_commits_nothing() {
        // Cancellation under overwrite must return WITHOUT flushing — nothing
        // is finalized, so the prior destination stays untouched (the native
        // analogue of abort_overwrite). A cancelled flush here would commit a
        // partial truncate-load as if it were the full refresh.
        let source = NativeCsvSource::new(2);
        let sink = NativeRecordingSink::new(true);
        let events = sink.events.clone();
        let token = crate::CancellationToken::new();
        token.cancel(); // cancelled before the first batch is polled
        let result = Pipeline::new(&source, &sink)
            .with_cancel(token)
            .run()
            .await
            .unwrap();
        assert_eq!(flush_count(&events), 0, "no flush on cancel: {events:?}");
        assert_eq!(result.records_written, 0);
        assert_eq!(result.bookmark, None);
    }

    #[tokio::test]
    async fn native_overwrite_cancelled_by_eof_holds_output_and_bookmark() {
        let token = crate::CancellationToken::new();
        let source = NativeCsvSource {
            key: Some("native-cancel-at-eof"),
            cancel_at_eof: Some(token.clone()),
            ..NativeCsvSource::new(1)
        };
        let sink = NativeRecordingSink::new(true);
        let store: Arc<dyn StateStore> = Arc::new(crate::state::MemoryStateStore::new());

        let accounts = Arc::new(crate::RowAccounts::default());
        let result = Pipeline::new(&source, &sink)
            .with_row_accounts(Arc::clone(&accounts))
            .with_state_store(Arc::clone(&store))
            .with_cancel(token.clone())
            .run()
            .await
            .unwrap();

        let rows = accounts.snapshot();
        assert_eq!((rows.accepted, rows.confirmed), (1, 0));
        assert!(token.is_cancelled());
        assert_eq!(result.records_written, 1);
        assert_eq!(result.bookmark, None);
        assert_eq!(flush_count(&sink.events), 0);
        assert_eq!(store.get("native-cancel-at-eof").await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_native_error_never_flushes_the_sink() {
        for overwrite in [false, true] {
            let source = NativeCsvSource {
                fail_at: Some(1),
                ..NativeCsvSource::new(3)
            };
            let sink = NativeRecordingSink::new(overwrite);
            let events = sink.events.clone();
            let err = Pipeline::new(&source, &sink).run().await.unwrap_err();
            assert!(err.to_string().contains("connection lost"), "{err}");
            assert_eq!(flush_count(&events), 0, "overwrite={overwrite}: {events:?}");
        }
    }

    #[tokio::test]
    async fn native_append_cancel_still_flushes() {
        // Under append, committing the partial batch on cancel is
        // at-least-once-safe and mirrors the Value path's flush-on-cancel.
        let source = NativeCsvSource::new(2);
        let sink = NativeRecordingSink::new(false);
        let events = sink.events.clone();
        let token = crate::CancellationToken::new();
        token.cancel();
        Pipeline::new(&source, &sink)
            .with_cancel(token)
            .run()
            .await
            .unwrap();
        assert_eq!(flush_count(&events), 1, "terminal flush: {events:?}");
    }

    #[tokio::test]
    async fn native_path_falls_back_to_value_for_upsert_sink() {
        // An upsert-configured sink (dedups_by_key) needs per-row keys, which
        // bytes never carry — core must fall back to the Value path rather
        // than misreport the mode as Append and append duplicates.
        let source = NativeCsvSource::new(1);
        let sink = NativeRecordingSink::upserting();
        let loads = sink.loads.clone();
        let events = sink.events.clone();
        Pipeline::new(&source, &sink).run().await.unwrap();
        assert!(loads.lock().unwrap().is_empty(), "native path must not run");
        assert!(
            value_path_events(&events)
                .iter()
                .any(|e| e.starts_with("write:")),
            "Value path must run: {events:?}"
        );
    }

    #[tokio::test]
    async fn native_path_falls_back_when_overwrite_lifecycle_suppressed() {
        // Grouped fan-out overwrite (#552): the executor owns one staging
        // begin/commit per destination — a native truncate-load would bypass
        // the staging table and truncate the live one.
        let source = NativeCsvSource::new(1);
        let sink = NativeRecordingSink::new(true);
        let loads = sink.loads.clone();
        let events = sink.events.clone();
        Pipeline::new(&source, &sink)
            .with_suppress_overwrite(true)
            .run()
            .await
            .unwrap();
        assert!(loads.lock().unwrap().is_empty(), "native path must not run");
        assert!(
            value_path_events(&events)
                .iter()
                .any(|e| e.starts_with("write:")),
            "Value path must run: {events:?}"
        );
    }

    #[tokio::test]
    async fn value_path_overwrite_runs_the_generic_staging_lifecycle() {
        // An overwrite sink that ALSO dedups by key is refused by the native
        // planner, so the run takes the `Value` path — where the generic
        // begin → write → commit staging lifecycle applies.
        let source = NativeCsvSource::new(1);
        let sink = NativeRecordingSink {
            overwrite: true,
            dedups: true,
            ..NativeRecordingSink::new(true)
        };
        let events = sink.events.clone();
        Pipeline::new(&source, &sink).run().await.unwrap();
        let seen = value_path_events(&events);
        assert_eq!(seen.first().map(String::as_str), Some("begin"));
        assert_eq!(seen.last().map(String::as_str), Some("commit"));
        assert!(seen.iter().any(|e| e.starts_with("write:")));
        assert!(!seen.iter().any(|e| e == "abort"));
    }

    #[tokio::test]
    async fn value_path_overwrite_aborts_staging_when_the_source_fails() {
        // A mid-run failure must discard staging (best-effort abort) and never
        // commit — the prior destination stays intact.
        struct FailingSource;
        #[async_trait]
        impl Source for FailingSource {
            async fn fetch_with_context(
                &self,
                _context: &std::collections::HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                Err(FaucetError::Source("boom".into()))
            }
        }
        let sink = NativeRecordingSink {
            overwrite: true,
            dedups: true,
            ..NativeRecordingSink::new(true)
        };
        let events = sink.events.clone();
        let err = Pipeline::new(&FailingSource, &sink)
            .run()
            .await
            .expect_err("source failure propagates");
        assert!(err.to_string().contains("boom"), "{err}");
        let seen = value_path_events(&events);
        assert!(seen.contains(&"abort".to_string()), "{seen:?}");
        assert!(!seen.contains(&"commit".to_string()), "{seen:?}");
    }

    #[tokio::test]
    async fn native_path_falls_back_to_value_when_dlq_present() {
        // A DLQ trips the pipeline-owned gate → the planner returns None →
        // the pipeline uses the `Value` write path, never `load_native`.
        use crate::dlq::OnBatchError;
        let source = NativeCsvSource::new(1);
        let sink = NativeRecordingSink::new(false);
        let loads = sink.loads.clone();
        let events = sink.events.clone();
        let dlq_sink: Arc<dyn Sink> = Arc::new(NativeRecordingSink::new(false));
        let dlq = DlqConfig {
            on_batch_error: OnBatchError::DlqAll,
            ..DlqConfig::new(dlq_sink)
        };
        Pipeline::new(&source, &sink)
            .with_dlq(dlq)
            .allow_dlq_all_duplicates(true)
            .run()
            .await
            .unwrap();
        assert!(loads.lock().unwrap().is_empty(), "native path must not run");
        assert!(
            value_path_events(&events)
                .iter()
                .any(|e| e.starts_with("write:")),
            "Value path must run: {events:?}"
        );
    }
}

#[cfg(test)]
mod dlq_span_tests {
    use super::*;
    use crate::dlq::DlqConfig;
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    thread_local! {
        static ENTERED: std::cell::RefCell<Vec<u64>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    #[derive(Default)]
    struct StackSubscriber {
        next: AtomicU64,
        names: Mutex<std::collections::HashMap<u64, &'static str>>,
    }

    impl StackSubscriber {
        fn entered_names(&self) -> Vec<&'static str> {
            let names = self.names.lock().unwrap();
            ENTERED.with(|s| {
                s.borrow()
                    .iter()
                    .filter_map(|id| names.get(id).copied())
                    .collect()
            })
        }
    }

    impl Subscriber for StackSubscriber {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, attrs: &Attributes<'_>) -> Id {
            let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
            self.names
                .lock()
                .unwrap()
                .insert(id, attrs.metadata().name());
            Id::from_u64(id)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, _: &Event<'_>) {}
        fn enter(&self, id: &Id) {
            ENTERED.with(|s| s.borrow_mut().push(id.into_u64()));
        }
        fn exit(&self, id: &Id) {
            ENTERED.with(|s| {
                let mut s = s.borrow_mut();
                if let Some(pos) = s.iter().rposition(|x| *x == id.into_u64()) {
                    s.remove(pos);
                }
            });
        }
    }

    struct OneRow;

    #[async_trait]
    impl Source for OneRow {
        async fn fetch_with_context(
            &self,
            _ctx: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![json!({"id": 1})])
        }
    }

    struct GatedSink(Arc<tokio::sync::Notify>);

    #[async_trait]
    impl Sink for GatedSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.0.notified().await;
            Ok(records.len())
        }
    }

    struct NullSink;

    #[async_trait]
    impl Sink for NullSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            Ok(records.len())
        }
    }

    #[tokio::test]
    async fn a_suspended_dlq_write_leaves_no_span_entered_on_the_polling_thread() {
        let subscriber = Arc::new(StackSubscriber::default());
        let _default = tracing::subscriber::set_default(subscriber.clone());
        let gate = Arc::new(tokio::sync::Notify::new());
        let sink = GatedSink(gate.clone());
        let dlq_sink: Arc<dyn Sink> = Arc::new(NullSink);
        let source = OneRow;
        let pipeline = Pipeline::new(&source, &sink).with_dlq(DlqConfig::new(dlq_sink));
        let mut run = Box::pin(pipeline.run());
        assert!(futures::poll!(&mut run).is_pending());
        assert!(
            !subscriber.entered_names().contains(&"faucet.dlq.route"),
            "the DLQ span stayed entered after the run yielded: {:?}",
            subscriber.entered_names()
        );
        gate.notify_one();
        let result = run.await.unwrap();
        assert_eq!(result.records_written, 1);
        assert!(subscriber.entered_names().is_empty());
    }
}

#[cfg(test)]
mod overwrite_flush_tests {
    use super::*;
    use crate::dlq::{DlqConfig, OnBatchError};
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    struct Pages {
        fail_on_page: Option<usize>,
    }

    #[async_trait]
    impl Source for Pages {
        async fn fetch_with_context(
            &self,
            _ctx: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            unreachable!("Pipeline::run drives stream_pages")
        }
        fn stream_pages<'a>(
            &'a self,
            _ctx: &'a std::collections::HashMap<String, Value>,
            _batch_size: usize,
        ) -> std::pin::Pin<
            Box<dyn futures_core::Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>,
        > {
            let fail = self.fail_on_page;
            Box::pin(async_stream::try_stream! {
                for page in 1..=3usize {
                    if fail == Some(page) {
                        Err(FaucetError::Source(format!("page {page} failed")))?;
                    }
                    yield StreamPage {
                        records: vec![json!({"i": page})],
                        bookmark: Some(json!(page)),
                    };
                }
            })
        }
    }

    struct Recorder {
        events: Arc<Mutex<Vec<String>>>,
        overwrite: bool,
    }

    impl Recorder {
        fn new(overwrite: bool) -> (Self, Arc<Mutex<Vec<String>>>) {
            let events = Arc::new(Mutex::new(Vec::new()));
            (
                Self {
                    events: events.clone(),
                    overwrite,
                },
                events,
            )
        }
    }

    #[async_trait]
    impl Sink for Recorder {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.events.lock().unwrap().push("write".into());
            Ok(records.len())
        }
        async fn flush(&self) -> Result<(), FaucetError> {
            self.events.lock().unwrap().push("flush".into());
            Ok(())
        }
        fn is_overwrite(&self) -> bool {
            self.overwrite
        }
        async fn begin_overwrite(&self) -> Result<(), FaucetError> {
            self.events.lock().unwrap().push("begin".into());
            Ok(())
        }
        async fn commit_overwrite(&self) -> Result<(), FaucetError> {
            self.events.lock().unwrap().push("commit".into());
            Ok(())
        }
        async fn abort_overwrite(&self) -> Result<(), FaucetError> {
            self.events.lock().unwrap().push("abort".into());
            Ok(())
        }
    }

    fn flushes(events: &Arc<Mutex<Vec<String>>>) -> usize {
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "flush")
            .count()
    }

    #[tokio::test]
    async fn a_failed_overwrite_never_flushes_the_main_sink() {
        let source = Pages {
            fail_on_page: Some(2),
        };
        let (sink, events) = Recorder::new(true);
        assert!(Pipeline::new(&source, &sink).run().await.is_err());
        let log = events.lock().unwrap().clone();
        assert_eq!(flushes(&events), 0, "{log:?}");
        assert!(log.contains(&"abort".to_string()));
        assert!(!log.contains(&"commit".to_string()));
    }

    #[tokio::test]
    async fn a_failed_overwrite_with_a_dlq_never_flushes_the_main_sink() {
        let source = Pages {
            fail_on_page: Some(2),
        };
        let (sink, events) = Recorder::new(true);
        let (dlq_sink, _) = Recorder::new(false);
        let dlq = DlqConfig {
            on_batch_error: OnBatchError::Propagate,
            ..DlqConfig::new(Arc::new(dlq_sink))
        };
        assert!(
            Pipeline::new(&source, &sink)
                .with_dlq(dlq)
                .run()
                .await
                .is_err()
        );
        assert_eq!(flushes(&events), 0, "{:?}", events.lock().unwrap());
    }

    #[tokio::test]
    async fn an_overwrite_flushes_once_at_the_end_despite_intermediate_bookmarks() {
        let source = Pages { fail_on_page: None };
        let (sink, events) = Recorder::new(true);
        let result = Pipeline::new(&source, &sink).run().await.unwrap();
        assert_eq!(result.records_written, 3);
        let log = events.lock().unwrap().clone();
        assert_eq!(flushes(&events), 1, "{log:?}");
        let flush_at = log.iter().position(|e| e == "flush").unwrap();
        let last_write = log.iter().rposition(|e| e == "write").unwrap();
        let commit_at = log.iter().position(|e| e == "commit").unwrap();
        assert!(last_write < flush_at && flush_at < commit_at, "{log:?}");
    }

    #[tokio::test]
    async fn an_overwrite_with_a_dlq_flushes_once_at_the_end() {
        let source = Pages { fail_on_page: None };
        let (sink, events) = Recorder::new(true);
        let (dlq_sink, _) = Recorder::new(false);
        Pipeline::new(&source, &sink)
            .with_dlq(DlqConfig::new(Arc::new(dlq_sink)))
            .run()
            .await
            .unwrap();
        assert_eq!(flushes(&events), 1, "{:?}", events.lock().unwrap());
    }

    #[tokio::test]
    async fn an_append_still_flushes_on_every_bookmark_and_on_failure() {
        let (sink, events) = Recorder::new(false);
        Pipeline::new(&Pages { fail_on_page: None }, &sink)
            .run()
            .await
            .unwrap();
        assert_eq!(flushes(&events), 4);

        let (failing, fail_events) = Recorder::new(false);
        let failing_source = Pages {
            fail_on_page: Some(2),
        };
        assert!(
            Pipeline::new(&failing_source, &failing)
                .run()
                .await
                .is_err()
        );
        assert_eq!(flushes(&fail_events), 2);
    }
}

#[cfg(test)]
mod call_context_tests {
    use super::*;
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Seen(Mutex<Option<crate::io::CallContext>>);

    struct CtxSource {
        seen: Seen,
        drains: bool,
    }

    #[async_trait]
    impl Source for CtxSource {
        async fn fetch_with_context(
            &self,
            _ctx: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![json!({"a": 1})])
        }
        fn set_cancel(&self, _cancel: crate::CancellationToken) -> bool {
            self.drains
        }
        fn set_call_context(&self, ctx: crate::io::CallContext) {
            *self.seen.0.lock().unwrap() = Some(ctx);
        }
    }

    #[derive(Default)]
    struct CtxSink(Seen);

    #[async_trait]
    impl Sink for CtxSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            Ok(records.len())
        }
        fn set_call_context(&self, ctx: crate::io::CallContext) {
            *self.0.0.lock().unwrap() = Some(ctx);
        }
    }

    #[tokio::test]
    async fn the_run_installs_call_contexts() {
        for drains in [false, true] {
            let source = CtxSource {
                seen: Seen::default(),
                drains,
            };
            let sink = CtxSink::default();
            let token = crate::CancellationToken::new();
            Pipeline::new(&source, &sink)
                .with_cancel(token)
                .with_call_context(
                    crate::io::CallContext::new().with_timeout(std::time::Duration::from_secs(7)),
                )
                .run()
                .await
                .unwrap();
            let src = source.seen.0.lock().unwrap().clone().unwrap();
            let snk = sink.0.0.lock().unwrap().clone().unwrap();
            assert_eq!(
                src.cancel().is_some(),
                !drains,
                "draining sources keep their own cancel"
            );
            assert!(
                snk.cancel().is_none(),
                "a sink is never cancelled mid-flush"
            );
            assert!(src.recorder().is_some() && snk.recorder().is_some());
            assert_eq!(src.timeout(), Some(std::time::Duration::from_secs(7)));
            assert_eq!(snk.timeout(), Some(std::time::Duration::from_secs(7)));
            assert!(src.retry().is_none() && snk.retry().is_none());
        }
        let source = CtxSource {
            seen: Seen::default(),
            drains: false,
        };
        let sink = CtxSink::default();
        Pipeline::new(&source, &sink).run().await.unwrap();
        let src = source.seen.0.lock().unwrap().clone().unwrap();
        assert!(src.cancel().is_none());
        assert_eq!(src.timeout(), Some(crate::io::DEFAULT_CALL_TIMEOUT));
    }
}

#[cfg(test)]
mod declared_columns_tests {
    use super::*;
    use crate::declared::{DeclaredColumn, DeclaredColumns, LogicalType};
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Declaring {
        asked: AtomicUsize,
        fail: bool,
    }

    #[async_trait]
    impl Source for Declaring {
        async fn fetch_with_context(
            &self,
            _ctx: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![json!({"id": 1})])
        }
        async fn declared_columns(
            &self,
            _ctx: &std::collections::HashMap<String, Value>,
        ) -> Result<Option<DeclaredColumns>, FaucetError> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            if self.fail {
                return Err(FaucetError::Source("describe failed".into()));
            }
            Ok(Some(DeclaredColumns::new([DeclaredColumn::new(
                "id",
                LogicalType::Int64,
                false,
            )])))
        }
    }

    #[derive(Default)]
    struct Typed {
        declared_types: bool,
        got: Mutex<Option<DeclaredColumns>>,
    }

    #[async_trait]
    impl Sink for Typed {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            Ok(records.len())
        }
        fn capabilities(&self) -> crate::Capabilities {
            crate::Capabilities::of_sink(self)
                .to_builder()
                .declared_types(self.declared_types)
                .build()
        }
        fn set_declared_columns(&self, columns: DeclaredColumns) {
            *self.got.lock().unwrap() = Some(columns);
        }
    }

    fn source(fail: bool) -> Declaring {
        Declaring {
            asked: AtomicUsize::new(0),
            fail,
        }
    }

    #[tokio::test]
    async fn a_typing_sink_receives_the_declaration_once() {
        let src = source(false);
        let sink = Typed {
            declared_types: true,
            ..Default::default()
        };
        Pipeline::new(&src, &sink).run().await.unwrap();
        assert_eq!(src.asked.load(Ordering::SeqCst), 1);
        let got = sink.got.lock().unwrap().clone().expect("declared");
        assert!(got.is_complete());
        assert_eq!(got.get("id").unwrap().logical_type, LogicalType::Int64);
    }

    #[tokio::test]
    async fn a_sink_that_does_not_type_is_never_asked_for() {
        let src = source(false);
        let sink = Typed::default();
        Pipeline::new(&src, &sink).run().await.unwrap();
        assert_eq!(src.asked.load(Ordering::SeqCst), 0);
        assert!(sink.got.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn a_failed_declaration_leaves_the_run_inferring() {
        let src = source(true);
        let sink = Typed {
            declared_types: true,
            ..Default::default()
        };
        let res = Pipeline::new(&src, &sink).run().await.unwrap();
        assert_eq!(res.records_written, 1);
        assert!(sink.got.lock().unwrap().is_none());
    }

    #[cfg(feature = "masking")]
    #[tokio::test]
    async fn masking_reshapes_the_declaration() {
        use crate::masking::{CompiledMasking, MaskingSpec};
        let spec: MaskingSpec = serde_json::from_value(json!({
            "rules": [{ "match": { "fields": ["id"] }, "action": { "type": "hash" } }]
        }))
        .unwrap();
        let src = source(false);
        let sink = Typed {
            declared_types: true,
            ..Default::default()
        };
        Pipeline::new(&src, &sink)
            .with_masking(Arc::new(CompiledMasking::compile(&spec).unwrap()))
            .run()
            .await
            .unwrap();
        assert!(!sink.got.lock().unwrap().clone().unwrap().is_complete());
    }

    /// A Rows page that reaches the columnar loop of a run with a DLQ is a typed
    /// `Config` error, in debug builds as in release (never a panic).
    #[cfg(feature = "arrow")]
    #[tokio::test]
    async fn a_rows_page_in_a_dlq_run_is_a_config_error() {
        struct Quiet;
        #[async_trait]
        impl Sink for Quiet {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
        }
        let pages: crate::forward::__forward::Pages<'_, crate::columnar::ScalarReadPage> = Box::pin(
            futures::stream::iter([Ok(crate::columnar::ScalarReadPage::Rows(StreamPage {
                records: vec![json!({"id": 1})],
                bookmark: None,
            }))]),
        );
        let specs = GovernanceSpecs {
            #[cfg(feature = "masking")]
            masking: None,
            #[cfg(feature = "quality")]
            quality: None,
            #[cfg(feature = "contract")]
            contract: None,
            schema_drift: None,
            pipeline: "p",
            envelope_pipeline: "p",
            row: "r",
            run_id: "id",
            sink_name: "quiet",
            has_dlq: true,
        };
        let dlq = crate::dlq::DlqConfig::new(Arc::new(Quiet));
        let err = run_stream_columnar(
            "src",
            pages,
            &Quiet,
            None,
            None,
            "p",
            "r",
            "id",
            specs,
            Some(dlq),
            None,
            crate::dlq::BatchOutcomeSink::new("p", "r", "quiet", None),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)), "{err}");
    }
}

/// COLUMNAR-L2: a source that asked for `columnar: true` says, once per run,
/// why the pipeline serves it on rows.
#[cfg(all(test, feature = "arrow"))]
mod scalar_fallback_reason_tests {
    use super::*;
    use crate::observability::decorator::source_tests::{LOCK, snapshotter};
    use async_trait::async_trait;
    use metrics_util::debugging::DebugValue;
    use serde_json::json;

    struct AsksForBatches;

    #[async_trait]
    impl Source for AsksForBatches {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![json!({"id": 1})])
        }
        fn scalar_batches_requested(&self) -> bool {
            true
        }
    }

    struct RowsOnly;

    #[async_trait]
    impl Sink for RowsOnly {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            Ok(records.len())
        }
    }

    // The lock only serialises tests that share the process-wide recorder.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn a_sink_that_takes_no_batches_is_counted_as_the_reason() {
        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();
        let source = AsksForBatches;
        let sink = RowsOnly;
        Pipeline::new(&source, &sink).run().await.unwrap();
        let counted = snap
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(k, _, _, _)| {
                k.key().name() == "faucet_source_scalar_fallback_total"
                    && k.key()
                        .labels()
                        .any(|l| l.key() == "reason" && l.value() == "sink_not_columnar")
            })
            .any(|(_, _, _, v)| matches!(v, DebugValue::Counter(n) if n >= 1));
        let all: Vec<String> = snap
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(k, _, _, _)| k.key().name() == "faucet_source_scalar_fallback_total")
            .map(|(k, _, _, _)| format!("{:?}", k.key()))
            .collect();
        assert!(
            counted,
            "the pipeline-level fallback is counted with its reason: {all:?}"
        );
    }
}
