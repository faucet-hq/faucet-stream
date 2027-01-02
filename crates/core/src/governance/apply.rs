//! The per-page governance passes (masking → quality → contract → schema
//! drift) and the governed DLQ writer. They live beside [`GovernedPage`] so
//! that the only code able to mint one is the code that ran the passes
//! (RFC 0014).

use super::page::{GovernedEnvelopes, GovernedPage};
use crate::dlq::DlqStats;
use crate::error::FaucetError;
use crate::traits::Sink;
use serde_json::Value;
#[cfg(any(feature = "masking", feature = "quality", feature = "contract"))]
use std::sync::Arc;

/// Compiled governance specs for one run, borrowed per page.
///
/// Bundled into a struct rather than passed as loose arguments because the set
/// is feature-gated: a `#[cfg]` on a function parameter is not expressible, and
/// threading five `Option`s through two call sites invites them being passed in
/// the wrong order.
pub(crate) struct GovernanceSpecs<'a> {
    #[cfg(feature = "masking")]
    pub masking: Option<&'a Arc<crate::masking::CompiledMasking>>,
    #[cfg(feature = "quality")]
    pub quality: Option<&'a Arc<crate::quality::CompiledQuality>>,
    #[cfg(feature = "contract")]
    pub contract: Option<&'a Arc<crate::contract::CompiledContract>>,
    pub schema_drift: Option<&'a crate::drift::SchemaDriftPolicy>,
    pub pipeline: &'a str,
    /// The pipeline name DLQ envelopes carry (`pipeline` labels metrics).
    pub envelope_pipeline: &'a str,
    pub row: &'a str,
    /// Only read by the masking/quality/contract label builders, so it is
    /// dead under a build with none of those features.
    #[cfg_attr(
        not(any(feature = "masking", feature = "quality", feature = "contract")),
        allow(dead_code)
    )]
    pub run_id: &'a str,
    pub sink_name: &'a str,
    /// Whether a DLQ is configured. A drift/incompatible `fail` is **deferred**
    /// when it is, so this page's already-built quarantine envelopes still
    /// reach the DLQ before the run stops (#146 M4); the page's survivors and
    /// bookmark are never written (CORE-20).
    pub has_dlq: bool,
}

impl GovernanceSpecs<'_> {
    /// Proof that no record pass is configured, so a page is governed without
    /// being materialized: the columnar and native paths hand it through.
    pub(crate) fn clearance(&self) -> Option<super::page::Clearance> {
        #[allow(unused_mut)]
        let mut any = self.schema_drift.is_some();
        #[cfg(feature = "masking")]
        {
            any |= self.masking.is_some();
        }
        #[cfg(feature = "quality")]
        {
            any |= self.quality.is_some();
        }
        #[cfg(feature = "contract")]
        {
            any |= self.contract.is_some();
        }
        (!any).then_some(super::page::Clearance(()))
    }
}

/// State the governance passes carry **across** pages of one run: the lazily
/// fetched destination schema and the one-shot warning latches.
#[derive(Default)]
pub(crate) struct GovernanceState {
    pub dest_schema_cache: Option<Option<Value>>,
    pub warned_drift_inert: bool,
    pub warned_drift: bool,
    #[cfg(feature = "contract")]
    pub warned_contract_breach: bool,
}

/// What one page's governance passes produced.
pub(crate) struct GovernanceOutcome {
    /// Records that survived every pass and should be written.
    pub records: GovernedPage<'static>,
    pub page_indices: Option<Vec<usize>>,
    /// DLQ envelopes from quality + contract + drift quarantine, merged in that
    /// order so the caller writes them as one batch.
    pub envelopes: GovernedEnvelopes,
    /// A drift `fail` / incompatible-`fail` abort to raise once the envelopes
    /// are durable, without writing `records` or the page's bookmark. `None`
    /// when there is nothing to defer; with no DLQ configured the error is
    /// returned directly instead.
    pub deferred_abort: Option<FaucetError>,
    /// Top-level fields `on_drift: ignore` removed from the page. The columnar
    /// path re-encodes against the incoming schema, so it projects these out
    /// rather than handing the sink an all-null column for each.
    #[cfg_attr(not(feature = "arrow"), allow(dead_code))]
    pub ignored_fields: Vec<String>,
}

/// Run the per-page governance passes in their load-bearing order —
/// **masking → quality → contract → schema drift** — and return the survivors
/// plus any DLQ envelopes.
///
/// Extracted from `run_stream` so the columnar loop runs the *same* code rather
/// than a second copy (#636). The ordering and the page-index bookkeeping are
/// the subtle parts and must not be duplicated: masking runs first so PII never
/// reaches a sink, the DLQ, or a lineage sample; quality and contract each
/// remove rows, and `page_indices` is carried in lockstep so a later drift
/// quarantine annotates an envelope with the record's **true** page position
/// rather than a survivor-relative one (#321 L6, #466 M1).
/// Pages of at least this many rows run their CPU-bound passes through
/// `block_in_place`, so one large masked or validated page does not pin a
/// runtime worker (CORE-PIPE-L4). Default batches (1,000 rows) stay inline.
#[cfg_attr(
    not(any(feature = "masking", feature = "quality", feature = "contract")),
    allow(dead_code)
)]
const LARGE_PAGE_ROWS: usize = 2048;

#[cfg_attr(
    not(any(feature = "masking", feature = "quality", feature = "contract")),
    allow(dead_code)
)]
fn heavy(rows: usize) -> bool {
    rows >= LARGE_PAGE_ROWS
}

pub(crate) async fn apply_governance<Si: Sink + ?Sized>(
    records: Vec<Value>,
    specs: &GovernanceSpecs<'_>,
    state: &mut GovernanceState,
    sink: &Si,
) -> Result<GovernanceOutcome, FaucetError> {
    // Envelope construction is entirely feature-gated (quality/contract), so
    // this import is too — otherwise a bare `arrow` build warns.
    #[cfg(any(feature = "quality", feature = "contract"))]
    use crate::dlq::{DlqReason, build_envelope};

    let pipeline_name = specs.pipeline;
    #[cfg_attr(
        not(any(feature = "quality", feature = "contract")),
        allow(unused_variables)
    )]
    let envelope_pipeline = specs.envelope_pipeline;
    let row = specs.row;
    let sink_name = specs.sink_name;

    // ── Masking pass (FIRST — before quality/contract/drift and every sink
    // write) ────────────────────────────────────────────────────────────────
    // Runs ahead of everything so PII never reaches a sink, the DLQ (quarantine
    // envelopes are built downstream from these already-masked records), or the
    // sink-side lineage sample.
    #[cfg(feature = "masking")]
    let records = if let Some(m) = specs.masking {
        let labels = crate::observability::Labels::new(pipeline_name, row, specs.run_id);
        let heavy = heavy(records.len());
        crate::stage::run_blocking(heavy, || {
            crate::observability::instrumented_apply_masking_records(records, m, &labels)
        })
    } else {
        records
    };

    // True page positions of the records currently flowing, kept in lockstep as
    // quality/contract remove rows.
    #[cfg(feature = "quality")]
    let page_len = records.len();

    // ── Quality pass ────────────────────────────────────────────────────────
    #[cfg(feature = "quality")]
    let (records, quality_envelopes, page_indices): (
        Vec<Value>,
        Vec<Value>,
        Option<Vec<usize>>,
    ) = if let Some(q) = specs.quality {
        let labels = crate::observability::Labels::new(pipeline_name, row, specs.run_id);
        let heavy = heavy(records.len());
        let outcome = crate::stage::run_blocking(heavy, || {
            crate::observability::instrumented_apply_quality(records, q, &labels)
        })?;
        let quarantined_idx: std::collections::HashSet<usize> =
            outcome.quarantined.iter().map(|qr| qr.page_index).collect();
        let envelopes: Vec<Value> = outcome
            .quarantined
            .iter()
            .map(|qr| {
                let err = FaucetError::QualityFailure {
                    check: qr.check.to_string(),
                    message: qr.message.clone(),
                };
                // `record_index` is the position within the PAGE (the frozen
                // envelope contract), not the index in the quarantine list.
                build_envelope(
                    &qr.record,
                    &err,
                    DlqReason::Quality,
                    sink_name,
                    envelope_pipeline,
                    row,
                    qr.page_index,
                )
            })
            .collect();
        let survivor_idx = (!quarantined_idx.is_empty()).then(|| {
            (0..page_len)
                .filter(|i| !quarantined_idx.contains(i))
                .collect()
        });
        (outcome.survivors, envelopes, survivor_idx)
    } else {
        (records, Vec::new(), None)
    };
    #[cfg(not(feature = "quality"))]
    let (records, quality_envelopes, page_indices): (
        Vec<Value>,
        Vec<Value>,
        Option<Vec<usize>>,
    ) = (records, Vec::new(), None);

    // ── Contract pass ───────────────────────────────────────────────────────
    // `fail` mirrors a quality `abort`: the breach error propagates immediately
    // and nothing from this page is written.
    #[cfg(feature = "contract")]
    let (records, contract_envelopes, page_indices): (
        Vec<Value>,
        Vec<Value>,
        Option<Vec<usize>>,
    ) = if let Some(c) = specs.contract {
        let offered = records.len();
        let labels = crate::observability::Labels::new(pipeline_name, row, specs.run_id);
        let heavy = heavy(offered);
        let outcome = crate::stage::run_blocking(heavy, || {
            crate::observability::instrumented_apply_contract(records, c, &labels)
        })?;
        if !outcome.warned.is_empty() && !state.warned_contract_breach {
            tracing::warn!(
                version = %c.version,
                breaches = outcome.warned.len(),
                first = %outcome.warned[0].describe(),
                "contract: breaching records written unchanged (on_breach=warn); \
                 this warning fires once per run"
            );
            state.warned_contract_breach = true;
        }
        let envelopes: Vec<Value> = outcome
            .quarantined
            .iter()
            .map(|vr| {
                let err = FaucetError::ContractViolation {
                    version: c.version.clone(),
                    message: vr.violation.describe(),
                };
                // `vr.violation.page_index` is the position within *this
                // pass's input* — the quality survivors — which is aligned
                // with `page_indices`, so translate through it (#466 M1).
                let page_index = page_position(&page_indices, vr.violation.page_index);
                build_envelope(
                    &vr.record,
                    &err,
                    DlqReason::Contract,
                    sink_name,
                    envelope_pipeline,
                    row,
                    page_index,
                )
            })
            .collect();
        let contract_quarantined: std::collections::HashSet<usize> = outcome
            .quarantined
            .iter()
            .map(|vr| vr.violation.page_index)
            .collect();
        let survivor_idx = if contract_quarantined.is_empty() {
            page_indices
        } else {
            Some(
                (0..offered)
                    .filter(|pos| !contract_quarantined.contains(pos))
                    .map(|pos| page_position(&page_indices, pos))
                    .collect(),
            )
        };
        (outcome.survivors, envelopes, survivor_idx)
    } else {
        (records, Vec::new(), page_indices)
    };

    let mut page_indices = page_indices;

    // ── Schema-drift pass ───────────────────────────────────────────────────
    let mut drift_envelopes: Vec<Value> = Vec::new();
    let mut ignored_fields: Vec<String> = Vec::new();
    let (records, drift_abort): (Vec<Value>, Option<FaucetError>) = if let Some(policy) =
        specs.schema_drift.filter(|_| !records.is_empty())
    {
        // Re-ask while the sink reports none: a target the sink creates on
        // the first page has a schema from the second page on, and a
        // cached `None` would leave drift inert for the rest of a first
        // run (#862 M-054).
        if !matches!(state.dest_schema_cache, Some(Some(_))) {
            state.dest_schema_cache = Some(sink.current_schema().await?);
        }
        let dest = state.dest_schema_cache.as_ref().and_then(|o| o.as_ref());
        match dest {
            None => {
                if !state.warned_drift_inert {
                    tracing::info!(
                        connector = sink_name,
                        "schema-drift: sink reports no destination schema yet; \
                             drift handling is inert until it does"
                    );
                    state.warned_drift_inert = true;
                }
                (records, None)
            }
            Some(dest) => {
                let matching = sink.column_matching();
                let inferred = crate::drift::infer_page_schema_matching(dest, &records, matching);
                let diff = crate::drift::diff_schema_matching(
                    dest,
                    &inferred,
                    policy.allow_widening,
                    matching,
                );
                if diff.is_empty() {
                    (records, None)
                } else {
                    #[cfg(feature = "contract")]
                    if policy.on_drift == crate::drift::OnDrift::Ignore
                        && let Some(contract) = specs.contract
                    {
                        let columns = crate::drift::destination_columns(dest);
                        if let Some(field) = contract.fields.iter().find(|field| {
                            field.required
                                && crate::columns::column_for_field(&field.name, &columns, matching)
                                    .is_none()
                                && records
                                    .iter()
                                    .any(|record| record.get(&field.name).is_some())
                        }) {
                            return Err(FaucetError::Config(format!(
                                "schema.on_drift=ignore would drop required contract field '{}'",
                                field.name
                            )));
                        }
                    }
                    // The cache may be replaced inside the evolve arm; `dest`
                    // borrows it, so re-clone before the call to drop the borrow.
                    let dest_owned = dest.clone();
                    apply_drift_policy(
                        policy,
                        &diff,
                        &dest_owned,
                        matching,
                        records,
                        &mut page_indices,
                        sink,
                        sink_name,
                        pipeline_name,
                        envelope_pipeline,
                        row,
                        &mut state.dest_schema_cache,
                        &mut drift_envelopes,
                        &mut ignored_fields,
                        &mut state.warned_drift,
                    )
                    .await?
                }
            }
        }
    } else {
        (records, None)
    };

    // Merge quality + contract + drift envelopes so the caller writes one batch.
    let mut envelopes = quality_envelopes;
    #[cfg(feature = "contract")]
    envelopes.extend(contract_envelopes);
    envelopes.append(&mut drift_envelopes);

    // With no DLQ there are no envelopes to strand (a no-DLQ quarantine config
    // is rejected at run start), so a drift abort is raised immediately.
    let mut drift_abort = drift_abort;
    if !specs.has_dlq
        && let Some(e) = drift_abort.take()
    {
        return Err(e);
    }

    Ok(GovernanceOutcome {
        records: GovernedPage::sealed(records),
        page_indices,
        envelopes: GovernedEnvelopes::sealed(envelopes),
        deferred_abort: drift_abort,
        ignored_fields,
    })
}

/// Make a page's quarantine envelopes durable ahead of a drift `fail` abort, so
/// the run stops without writing the page's survivors or its bookmark while the
/// rows already routed to the DLQ are not lost.
pub(crate) async fn abort_with_envelopes(
    dlq_cfg: &crate::dlq::DlqConfig,
    envelopes: &GovernedEnvelopes,
    dlq_stats: &mut DlqStats,
) -> Result<(), FaucetError> {
    if envelopes.is_empty() {
        return Ok(());
    }
    super::write::dlq(dlq_cfg.sink.as_ref(), envelopes)
        .await
        .map_err(|e| dlq_write_error("DLQ sink write failed", e))?;
    dlq_cfg
        .sink
        .flush()
        .await
        .map_err(|e| FaucetError::Sink(format!("DLQ sink flush failed: {e}")))?;
    dlq_stats.records_dlq += envelopes.len();
    dlq_stats.pages_with_failures += 1;
    Ok(())
}

/// A failed DLQ write. A refusal by the DLQ's own governance — its policy, the
/// run budget, or row accounting (#870, #879) — keeps its type so the run fails
/// with the real reason; anything else is a DLQ sink failure.
pub(crate) fn dlq_write_error(context: &str, e: FaucetError) -> FaucetError {
    match e {
        e @ (FaucetError::PolicyViolation { .. }
        | FaucetError::BudgetExceeded { .. }
        | FaucetError::RowsUnaccounted { .. }
        | FaucetError::ConsumerClosed { .. }
        | FaucetError::OutcomeUnknown { .. }) => e,
        e => FaucetError::Sink(format!("{context}: {e}")),
    }
}

/// Apply the schema-drift policy to a page (#194). Returns the (possibly
/// trimmed) records and an optional deferred abort error. The page is never
/// written when it is set: with a DLQ the caller first makes the page's
/// quality/drift quarantine envelopes durable, then raises it; with no DLQ —
/// where no envelopes can exist — it is raised immediately.
/// Appends drift quarantine envelopes to `drift_envelopes`.
/// The true page position of the record at `pos` among the records still
/// flowing; `None` = no pass has removed a row, so it is `pos` itself.
pub(crate) fn page_position(page_indices: &Option<Vec<usize>>, pos: usize) -> usize {
    page_indices
        .as_ref()
        .and_then(|idx| idx.get(pos).copied())
        .unwrap_or(pos)
}

#[allow(clippy::too_many_arguments)]
async fn apply_drift_policy<Si: Sink + ?Sized>(
    policy: &crate::drift::SchemaDriftPolicy,
    diff: &crate::drift::SchemaDiff,
    dest: &Value,
    matching: crate::ColumnMatching,
    records: Vec<Value>,
    page_indices: &mut Option<Vec<usize>>,
    sink: &Si,
    sink_name: &str,
    pipeline_name: &str,
    envelope_pipeline: &str,
    row: &str,
    dest_schema_cache: &mut Option<Option<Value>>,
    drift_envelopes: &mut Vec<Value>,
    ignored_fields: &mut Vec<String>,
    warned_drift: &mut bool,
) -> Result<(Vec<Value>, Option<FaucetError>), FaucetError> {
    use crate::drift::{OnDrift, OnIncompatible};
    use crate::observability::schema_drift as emit_drift;

    let mode = match policy.on_drift {
        OnDrift::Warn => "warn",
        OnDrift::Ignore => "ignore",
        OnDrift::Quarantine => "quarantine",
        OnDrift::Fail => "fail",
        OnDrift::Evolve => "evolve",
    };
    emit_drift(
        pipeline_name,
        row,
        sink_name,
        mode,
        "added",
        diff.additions.len() as u64,
    );
    emit_drift(
        pipeline_name,
        row,
        sink_name,
        mode,
        "widened",
        diff.widenings.len() as u64,
    );
    emit_drift(
        pipeline_name,
        row,
        sink_name,
        mode,
        "narrowed",
        diff.incompatible.len() as u64,
    );
    emit_drift(
        pipeline_name,
        row,
        sink_name,
        mode,
        "dropped",
        diff.droppable_required.len() as u64,
    );

    match policy.on_drift {
        OnDrift::Warn => {
            if !*warned_drift {
                tracing::warn!(
                    connector = sink_name,
                    columns = ?diff.changed_columns(),
                    "schema-drift detected (on_drift=warn); writing pages unchanged \
                     (logged once per run; faucet_schema_drift_total counts every page)"
                );
                *warned_drift = true;
            }
            Ok((records, None))
        }
        OnDrift::Fail => Ok((
            records,
            Some(FaucetError::SchemaDrift {
                columns: diff.changed_columns(),
                message: "schema drift detected (on_drift=fail)".to_string(),
            }),
        )),
        OnDrift::Ignore => {
            // Drop fields that address no destination column under the sink's
            // matching rule; a case variant of a column is kept for the write
            // path to map.
            let columns = crate::drift::destination_columns(dest);
            let mut dropped: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
            let trimmed = records
                .into_iter()
                .map(|r| match r {
                    Value::Object(map) => Value::Object(
                        map.into_iter()
                            .filter(|(k, _)| {
                                let keep = crate::columns::column_for_field(k, &columns, matching)
                                    .is_some();
                                if !keep && !dropped.contains(k) {
                                    dropped.insert(k.clone());
                                }
                                keep
                            })
                            .collect(),
                    ),
                    other => other,
                })
                .collect();
            ignored_fields.extend(dropped);
            Ok((trimmed, None))
        }
        OnDrift::Quarantine => {
            let (kept, env) = quarantine_drift_rows(
                diff,
                dest,
                matching,
                records,
                page_indices,
                sink_name,
                envelope_pipeline,
                row,
            );
            drift_envelopes.extend(env);
            Ok((kept, None))
        }
        OnDrift::Evolve => {
            // A widening that only adds `null` relaxes NOT NULL when the page
            // holds an explicit `null` for the column (it cannot be written
            // otherwise), or when `relax_nullability_on_missing` opts in. A
            // column merely omitted from some rows never does: a partial page
            // would otherwise irreversibly weaken the destination (R551).
            let explicit_nulls =
                explicit_null_columns(&records, &crate::drift::destination_columns(dest), matching);
            let evolution = crate::drift::SchemaEvolution {
                additions: diff.additions.clone(),
                widenings: diff
                    .widenings
                    .iter()
                    .filter(|c| {
                        c.from
                            .as_ref()
                            .map(|f| crate::drift::base_widened(f, &c.to))
                            .unwrap_or(false)
                    })
                    .cloned()
                    .collect(),
                relax_nullability: diff
                    .droppable_required
                    .iter()
                    // A column merely *absent* from this page only relaxes its
                    // NOT NULL constraint when explicitly opted in — otherwise a
                    // transient/partial page would silently and irreversibly
                    // weaken the destination schema (F28).
                    .filter(|_| policy.relax_nullability_on_missing)
                    .cloned()
                    .chain(
                        diff.widenings
                            .iter()
                            .filter(|c| {
                                c.from
                                    .as_ref()
                                    .map(|f| crate::drift::adds_null(f, &c.to))
                                    .unwrap_or(false)
                            })
                            .filter(|c| {
                                policy.relax_nullability_on_missing
                                    || explicit_nulls.contains(&c.name)
                            })
                            .map(|c| c.name.clone()),
                    )
                    .collect(),
            };
            if !evolution.is_empty() {
                sink.evolve_schema(&evolution).await?;
                // Refresh the cached destination schema so later pages diff
                // against the evolved shape (re-introspect authoritatively).
                *dest_schema_cache = Some(sink.current_schema().await?);
            }
            // Handle the incompatible residue.
            if diff.incompatible.is_empty() {
                Ok((records, None))
            } else {
                match policy.on_incompatible {
                    OnIncompatible::Fail => Ok((
                        records,
                        Some(FaucetError::SchemaDrift {
                            columns: diff.incompatible.iter().map(|c| c.name.clone()).collect(),
                            message: "incompatible type change cannot be auto-evolved \
                                      (on_incompatible=fail)"
                                .into(),
                        }),
                    )),
                    OnIncompatible::Quarantine => {
                        // Build a diff carrying only the incompatible columns.
                        let incompat_only = crate::drift::SchemaDiff {
                            incompatible: diff.incompatible.clone(),
                            ..Default::default()
                        };
                        let (kept, env) = quarantine_drift_rows(
                            &incompat_only,
                            dest,
                            matching,
                            records,
                            page_indices,
                            sink_name,
                            envelope_pipeline,
                            row,
                        );
                        drift_envelopes.extend(env);
                        Ok((kept, None))
                    }
                }
            }
        }
    }
}

/// Partition records: those exhibiting any drift column go to the DLQ; the rest
/// are kept. Returns `(kept, envelopes)`.
///
/// A row "exhibits drift" if it either **contains** a column the destination
/// lacks (an addition), **holds a value** that does not fit its destination
/// column's type (the rows behind a widening or incompatible change), or **omits** a `droppable_required` column (a destination NOT NULL
/// column absent from the page). All four buckets must be covered: a widening or
/// droppable-required column written to a *non-evolved* destination is exactly
/// the silent corruption `quarantine` exists to prevent.
#[allow(clippy::too_many_arguments)]
pub(crate) fn quarantine_drift_rows(
    diff: &crate::drift::SchemaDiff,
    dest: &Value,
    matching: crate::ColumnMatching,
    records: Vec<Value>,
    page_indices: &mut Option<Vec<usize>>,
    sink_name: &str,
    pipeline_name: &str,
    row: &str,
) -> (Vec<Value>, Vec<Value>) {
    use crate::dlq::{DlqReason, build_envelope};
    // Columns that taint a row by their PRESENCE in the record.
    let present_cols: std::collections::HashSet<&str> =
        diff.additions.iter().map(|c| c.name.as_str()).collect();
    // Columns the page diverges on: a row is tainted only when its OWN value
    // does not fit the destination column (one 1.5 in an INTEGER column must
    // not divert every row that carries an integer there).
    let typed_cols: Vec<(&str, &Value)> = diff
        .widenings
        .iter()
        .chain(&diff.incompatible)
        .filter_map(|c| c.from.as_ref().map(|dest| (c.name.as_str(), dest)))
        .collect();
    // Required destination columns that taint a row by their ABSENCE.
    let required_cols: std::collections::HashSet<&str> =
        diff.droppable_required.iter().map(|s| s.as_str()).collect();
    let columns = crate::drift::destination_columns(dest);
    let mut kept = Vec::new();
    let mut kept_indices = Vec::new();
    let mut envelopes = Vec::new();
    for (idx, rec) in records.into_iter().enumerate() {
        let exhibits = rec
            .as_object()
            .map(|m| {
                // Judge the record as the destination sees it: each written
                // field under its column's spelling, shadowed twins dropped.
                let canonical;
                let m = if matching == crate::ColumnMatching::Exact {
                    m
                } else {
                    canonical = crate::columns::canonical_record(m, &columns, matching);
                    &canonical
                };
                m.keys().any(|k| present_cols.contains(k.as_str()))
                    || typed_cols.iter().any(|(name, dest)| {
                        m.get(*name)
                            .is_some_and(|v| !crate::drift::value_fits(dest, name, v))
                    })
                    || required_cols.iter().any(|c| !m.contains_key(*c))
            })
            .unwrap_or(false);
        if exhibits {
            let err = FaucetError::SchemaDrift {
                columns: diff.changed_columns(),
                message: "row exhibits schema drift (on_drift=quarantine)".into(),
            };
            // Map the survivor-relative position back to the record's true page
            // index so the envelope annotation matches quality/contract (#321 L6).
            let page_index = page_position(page_indices, idx);
            envelopes.push(build_envelope(
                &rec,
                &err,
                DlqReason::SchemaDrift,
                sink_name,
                pipeline_name,
                row,
                page_index,
            ));
        } else {
            kept_indices.push(page_position(page_indices, idx));
            kept.push(rec);
        }
    }
    if !envelopes.is_empty() {
        *page_indices = Some(kept_indices);
    }
    (kept, envelopes)
}

/// The destination columns (in the destination's spelling, per the sink's
/// matching rule) that some record carries an explicit `null` for.
fn explicit_null_columns(
    records: &[Value],
    columns: &[String],
    matching: crate::columns::ColumnMatching,
) -> std::collections::HashSet<String> {
    let mut out = std::collections::HashSet::new();
    for record in records {
        let Value::Object(map) = record else {
            continue;
        };
        for (field, value) in map {
            if value.is_null()
                && let Some(column) = crate::columns::column_for_field(field, columns, matching)
            {
                out.insert(column.to_string());
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct Null;
    #[async_trait::async_trait]
    impl Sink for Null {
        async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
            Ok(r.len())
        }
    }

    /// CORE-PIPE-L4: a heavy pass hands its worker's other tasks off, so a task
    /// on a one-worker runtime that the blocked one waits for can still run.
    #[test]
    fn a_large_page_pass_does_not_pin_the_only_worker() {
        assert!(!heavy(1000) && heavy(LARGE_PAGE_ROWS));
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let (tx, rx) = std::sync::mpsc::channel::<u8>();
            let sender = tokio::spawn(async move {
                tx.send(7).unwrap();
            });
            let got = tokio::spawn(async move {
                crate::stage::run_blocking(true, || {
                    rx.recv_timeout(std::time::Duration::from_secs(5))
                })
            });
            let got = tokio::time::timeout(std::time::Duration::from_secs(10), got)
                .await
                .expect("the worker was handed off")
                .unwrap();
            assert_eq!(got, Ok(7));
            sender.await.unwrap();
        });
    }

    /// #1168 R251 / N2: the refusals and stops that must keep their type when
    /// the DLQ sink's own write fails; any other error is a DLQ sink failure.
    #[test]
    fn a_failed_dlq_write_keeps_the_typed_refusals() {
        let typed = [
            FaucetError::BudgetExceeded {
                budget: "max_records".into(),
                limit: 1,
                actual: 2,
            },
            FaucetError::RowsUnaccounted {
                offered: 2,
                accepted: 1,
            },
            FaucetError::ConsumerClosed {
                sink: "stdout".into(),
            },
            FaucetError::OutcomeUnknown {
                operation: "sqs send".into(),
                message: "timed out".into(),
            },
        ];
        for e in typed {
            let kept = dlq_write_error("DLQ write failed", e);
            assert!(
                !matches!(kept, FaucetError::Sink(_)),
                "a typed refusal must not be flattened: {kept:?}"
            );
        }
        assert!(matches!(
            dlq_write_error("DLQ write failed", FaucetError::Transform("x".into())),
            FaucetError::Sink(m) if m.contains("DLQ write failed")
        ));
    }

    #[cfg(feature = "contract")]
    #[test]
    fn a_page_no_pass_thinned_keeps_every_record_at_its_own_position() {
        assert_eq!(page_position(&None, 0), 0);
        assert_eq!(page_position(&None, 7), 7);
        let thinned = Some(vec![2, 5, 9]);
        assert_eq!(page_position(&thinned, 0), 2);
        assert_eq!(page_position(&thinned, 2), 9);
        assert_eq!(page_position(&thinned, 3), 3);
    }

    #[tokio::test]
    async fn drift_warn_latches_after_the_first_page() {
        let policy = crate::drift::SchemaDriftPolicy::compile(&crate::drift::SchemaDriftSpec {
            on_drift: crate::drift::OnDrift::Warn,
            allow_type_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        });
        let dest = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
        let page = vec![json!({"id": 1, "extra": "x"})];
        let inferred = crate::drift::infer_page_schema(&dest, &page);
        let diff = crate::drift::diff_schema(&dest, &inferred, true);
        assert!(!diff.is_empty());
        let mut cache = None;
        let mut envelopes = Vec::new();
        let mut warned = false;
        for _ in 0..2 {
            let (out, abort) = apply_drift_policy(
                &policy,
                &diff,
                &dest,
                crate::ColumnMatching::Exact,
                page.clone(),
                &mut None,
                &Null,
                "null",
                "p",
                "p",
                "",
                &mut cache,
                &mut envelopes,
                &mut Vec::new(),
                &mut warned,
            )
            .await
            .unwrap();
            assert_eq!(out, page);
            assert!(abort.is_none());
            assert!(warned, "the warning latch is set once and stays set");
        }
    }

    fn policy(on_drift: crate::drift::OnDrift) -> crate::drift::SchemaDriftPolicy {
        crate::drift::SchemaDriftPolicy::compile(&crate::drift::SchemaDriftSpec {
            on_drift,
            allow_type_widening: true,
            on_incompatible: crate::drift::OnIncompatible::Fail,
            relax_nullability_on_missing: false,
        })
    }

    async fn run_drift(
        on_drift: crate::drift::OnDrift,
        dest: &Value,
        page: Vec<Value>,
        m: crate::ColumnMatching,
    ) -> (Vec<Value>, Vec<Value>) {
        let inferred = crate::drift::infer_page_schema_matching(dest, &page, m);
        let diff = crate::drift::diff_schema_matching(dest, &inferred, true, m);
        let mut envelopes = Vec::new();
        let (out, abort) = apply_drift_policy(
            &policy(on_drift),
            &diff,
            dest,
            m,
            page,
            &mut None,
            &Null,
            "null",
            "p",
            "p",
            "",
            &mut None,
            &mut envelopes,
            &mut Vec::new(),
            &mut false,
        )
        .await
        .unwrap();
        assert!(abort.is_none());
        (out, envelopes)
    }

    #[cfg(feature = "contract")]
    #[tokio::test]
    async fn ignore_refuses_to_project_out_a_required_contract_field() {
        struct Destination;
        #[async_trait::async_trait]
        impl Sink for Destination {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                Ok(records.len())
            }

            async fn current_schema(&self) -> Result<Option<Value>, FaucetError> {
                Ok(Some(
                    json!({"type": "object", "properties": {"id": {"type": "integer"}}}),
                ))
            }
        }
        let spec = serde_json::from_value(json!({
            "version": "1", "fields": [{"name": "name", "type": "string", "required": true}]
        }))
        .unwrap();
        let contract = Arc::new(crate::contract::CompiledContract::compile(&spec).unwrap());
        let result = crate::governance::Governance::new()
            .with_schema_drift(policy(crate::drift::OnDrift::Ignore))
            .with_contract(contract)
            .govern(vec![json!({"id": 1, "name": "record"})], &Destination)
            .await;
        assert!(
            matches!(result, Err(FaucetError::Config(message)) if message.contains("required contract field 'name'"))
        );
    }

    /// A required contract field the destination has is kept by `ignore`, so
    /// the contract does not block the pass.
    #[cfg(feature = "contract")]
    #[tokio::test]
    async fn ignore_accepts_a_required_contract_field_the_destination_has() {
        struct Destination;
        #[async_trait::async_trait]
        impl Sink for Destination {
            async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
                Ok(records.len())
            }

            async fn current_schema(&self) -> Result<Option<Value>, FaucetError> {
                Ok(Some(json!({"type": "object", "properties": {
                    "id": {"type": "integer"}, "name": {"type": "string"}
                }})))
            }
        }
        assert_eq!(Destination.write_batch(&[json!({})]).await.unwrap(), 1);
        let spec = serde_json::from_value(json!({
            "version": "1", "fields": [{"name": "name", "type": "string", "required": true}]
        }))
        .unwrap();
        let contract = Arc::new(crate::contract::CompiledContract::compile(&spec).unwrap());
        let out = crate::governance::Governance::new()
            .with_schema_drift(policy(crate::drift::OnDrift::Ignore))
            .with_contract(contract)
            .govern(
                vec![json!({"id": 1, "name": "record", "junk": true})],
                &Destination,
            )
            .await
            .unwrap();
        assert_eq!(out.page.records(), &[json!({"id": 1, "name": "record"})]);
    }

    #[tokio::test]
    async fn ignore_keeps_a_case_variant_of_a_column() {
        let dest = json!({"type": "object", "properties": {
            "id": {"type": "integer"}, "Email": {"type": ["string", "null"]}
        }});
        let page = vec![json!({"id": 1, "email": "a@x", "junk": true})];
        let (out, _) = run_drift(
            crate::drift::OnDrift::Ignore,
            &dest,
            page.clone(),
            crate::ColumnMatching::CaseInsensitive,
        )
        .await;
        assert_eq!(out, vec![json!({"id": 1, "email": "a@x"})]);
        let (out, _) = run_drift(
            crate::drift::OnDrift::Ignore,
            &dest,
            page,
            crate::ColumnMatching::Exact,
        )
        .await;
        assert_eq!(out, vec![json!({"id": 1})]);
    }

    #[tokio::test]
    async fn quarantine_judges_rows_through_the_matching_rule() {
        let dest = json!({"type": "object", "properties": {
            "ID": {"type": "integer"}, "EMAIL": {"type": "string"}
        }});
        let page = vec![
            json!({"id": 1, "email": "a@x"}),
            json!({"id": 2}),
            json!({"id": 3, "email": "c@x", "extra": 1}),
        ];
        let (kept, env) = run_drift(
            crate::drift::OnDrift::Quarantine,
            &dest,
            page,
            crate::ColumnMatching::UpperFold,
        )
        .await;
        assert_eq!(
            kept,
            vec![json!({"id": 1, "email": "a@x"}), json!({"id": 2})]
        );
        assert_eq!(env.len(), 1, "only the row with a field no column takes");
        let (kept, env) = run_drift(
            crate::drift::OnDrift::Quarantine,
            &dest,
            vec![json!({"id": 4})],
            crate::ColumnMatching::UpperFold,
        )
        .await;
        assert!(kept.is_empty(), "a page without the required EMAIL");
        assert_eq!(env.len(), 1);
    }

    #[test]
    fn explicit_null_columns_skip_non_objects_and_resolve_case() {
        let records = vec![
            json!("not an object"),
            json!({"Email": null, "name": "x", "other": null}),
            json!(7),
        ];
        let columns = vec!["email".to_string(), "name".to_string()];
        let got = explicit_null_columns(
            &records,
            &columns,
            crate::columns::ColumnMatching::CaseInsensitive,
        );
        assert_eq!(got, ["email".to_string()].into_iter().collect());
    }
}
