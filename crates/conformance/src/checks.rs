//! Capability checks 15–19 and 23–24 (RFC 0013, #878): each proves a sink that declares a
//! capability behaves as declared. [`crate::required`] names which of them a
//! connector must run, and `scripts/conformance-coverage.py` enforces it.
//!
//! Every check writes rows keyed on `"id"` with a non-key `"v"` column, from an
//! id range no other check uses, so several checks can share one destination.
//! `distinct_count` reports the destination's current row count (distinct by
//! key for a keyed sink).

use faucet_core::{BatchAtomicity, Sink, Value};
use std::future::Future;

fn rows(ids: std::ops::RangeInclusive<i64>) -> Vec<Value> {
    ids.map(|i| serde_json::json!({ "id": i, "v": format!("v{i}") }))
        .collect()
}

async fn flush<S: Sink + ?Sized>(sink: &S, what: &str) {
    let label = sink.connector_name();
    sink.flush()
        .await
        .unwrap_or_else(|e| panic!("[{label}] flush after {what} errored: {e}"));
}

/// **Check 15.** A sink that reports per-row outcomes
/// ([`Sink::write_batch_partial`]) reports them truthfully: one outcome per
/// row offered, every row of a valid page `Ok`, and exactly the `Ok` rows
/// land in the destination. A sink that answers `Ok` for a row it dropped
/// would let the pipeline advance a bookmark past a lost row.
pub async fn assert_partial_outcomes_truthful<S, F, Fut>(sink: &S, distinct_count: F)
where
    S: Sink + ?Sized,
    F: Fn() -> Fut,
    Fut: Future<Output = usize>,
{
    let label = sink.connector_name();
    let page = rows(901..=905);
    let before = distinct_count().await;
    let outcomes = sink
        .write_batch_partial(&page)
        .await
        .unwrap_or_else(|e| panic!("[{label}] write_batch_partial of a valid page errored: {e}"));
    flush(sink, "write_batch_partial").await;
    assert_eq!(
        outcomes.len(),
        page.len(),
        "[{label}] write_batch_partial returned {} outcomes for {} rows — one per row offered",
        outcomes.len(),
        page.len()
    );
    let ok = outcomes.iter().filter(|o| o.is_ok()).count();
    let landed = distinct_count().await - before;
    assert_eq!(
        landed, ok,
        "[{label}] write_batch_partial reported {ok} rows Ok but {landed} landed — an Ok \
         outcome must mean the row is in the destination"
    );
    assert_eq!(
        ok,
        page.len(),
        "[{label}] a valid page reported {} failed rows",
        page.len() - ok
    );
}

/// **Check 16.** A sink's [`Sink::write_batch_reported`] accounts for every
/// row offered (`accepted + coalesced + skipped` equals the page) and its
/// `accepted` count is the number of rows that landed (#879).
pub async fn assert_reported_rows_truthful<S, F, Fut>(sink: &S, distinct_count: F)
where
    S: Sink + ?Sized,
    F: Fn() -> Fut,
    Fut: Future<Output = usize>,
{
    let label = sink.connector_name();
    let page = rows(911..=915);
    let before = distinct_count().await;
    let report = sink
        .write_batch_reported(&page)
        .await
        .unwrap_or_else(|e| panic!("[{label}] write_batch_reported of a valid page errored: {e}"));
    flush(sink, "write_batch_reported").await;
    let accounted = report.accepted + report.coalesced + report.skipped;
    assert_eq!(
        accounted,
        page.len(),
        "[{label}] write_batch_reported accounts for {accounted} of {} rows offered ({report:?})",
        page.len()
    );
    let landed = distinct_count().await - before;
    assert_eq!(
        report.accepted, landed,
        "[{label}] write_batch_reported says {} rows were accepted but {landed} landed",
        report.accepted
    );
}

/// **Check 17.** A sink whose [`Sink::write_batch_is_replay_safe`] is `true`
/// converges when the same page is written twice — the resilience layer
/// retries such a write after a lost response, so a duplicate here is a
/// duplicate in production. Configure the sink as it declares replay safety
/// (for most sinks: `write_mode: upsert` with `key: ["id"]`).
pub async fn assert_replay_safe<S, F, Fut>(sink: &S, distinct_count: F)
where
    S: Sink + ?Sized,
    F: Fn() -> Fut,
    Fut: Future<Output = usize>,
{
    let label = sink.connector_name();
    assert!(
        sink.write_batch_is_replay_safe(),
        "[{label}] declares its plain write replay-unsafe — configure it as it declares \
         replay safety (e.g. a keyed upsert) before calling this check"
    );
    let page = rows(921..=923);
    let before = distinct_count().await;
    for attempt in ["first write", "replayed write"] {
        sink.write_batch(&page)
            .await
            .unwrap_or_else(|e| panic!("[{label}] {attempt} errored: {e}"));
        flush(sink, attempt).await;
    }
    let landed = distinct_count().await - before;
    assert_eq!(
        landed,
        page.len(),
        "[{label}] replaying a page duplicated rows: {landed} landed for {} distinct keys — \
         the sink is not replay-safe",
        page.len()
    );
}

/// **Check 18.** A sink configured for `write_mode: overwrite` keeps the
/// begin → stage → commit lifecycle: staged rows are invisible until
/// [`commit_overwrite`](Sink::commit_overwrite), an
/// [`abort_overwrite`](Sink::abort_overwrite) leaves the destination as it
/// was, and a commit replaces the destination with exactly the run's rows.
///
/// Seed the destination with a few rows first so "untouched" is observable.
#[allow(deprecated)] // drives the 1.x lifecycle hook until faucet-core 2.0 (RFC 0014)
pub async fn assert_overwrite_lifecycle<S, F, Fut>(sink: &S, distinct_count: F)
where
    S: Sink + ?Sized,
    F: Fn() -> Fut,
    Fut: Future<Output = usize>,
{
    let label = sink.connector_name();
    assert!(
        sink.is_overwrite(),
        "[{label}] is not configured for write_mode: overwrite — nothing to verify"
    );
    let before = distinct_count().await;

    sink.begin_overwrite()
        .await
        .unwrap_or_else(|e| panic!("[{label}] begin_overwrite (aborted run) errored: {e}"));
    sink.write_batch(&rows(931..=933))
        .await
        .unwrap_or_else(|e| panic!("[{label}] write in the aborted run errored: {e}"));
    flush(sink, "the aborted run's write").await;
    assert_eq!(
        distinct_count().await,
        before,
        "[{label}] staged rows are visible in the destination before commit"
    );
    sink.abort_overwrite()
        .await
        .unwrap_or_else(|e| panic!("[{label}] abort_overwrite errored: {e}"));
    assert_eq!(
        distinct_count().await,
        before,
        "[{label}] abort_overwrite changed the destination — a failed run must leave it as it was"
    );

    sink.begin_overwrite()
        .await
        .unwrap_or_else(|e| panic!("[{label}] begin_overwrite (committed run) errored: {e}"));
    let page = rows(941..=942);
    sink.write_batch(&page)
        .await
        .unwrap_or_else(|e| panic!("[{label}] write in the committed run errored: {e}"));
    flush(sink, "the committed run's write").await;
    assert_eq!(
        distinct_count().await,
        before,
        "[{label}] staged rows are visible in the destination before commit"
    );
    sink.commit_overwrite()
        .await
        .unwrap_or_else(|e| panic!("[{label}] commit_overwrite errored: {e}"));
    assert_eq!(
        distinct_count().await,
        page.len(),
        "[{label}] commit_overwrite did not replace the destination with exactly the run's rows"
    );
}

/// **Check 19.** A sink's declared [`BatchAtomicity`] holds when a write
/// fails. `poison_page` must hold at least one row the sink accepts and at
/// least one it rejects (a missing required column, a value of the wrong
/// type).
///
/// - `Atomic`: the write fails and no row of the page lands.
/// - `PerRow`: an outer `Err` lands no row; otherwise the poison row is
///   reported `Err` and exactly the `Ok` rows land.
/// - `BestEffort` declares nothing to verify, so the check fails rather than
///   pass vacuously: configure the sink as it declares atomicity.
pub async fn assert_batch_atomicity_truthful<S, F, Fut>(
    sink: &S,
    distinct_count: F,
    poison_page: &[Value],
) where
    S: Sink + ?Sized,
    F: Fn() -> Fut,
    Fut: Future<Output = usize>,
{
    let label = sink.connector_name();
    let declared = crate::assert_batch_atomicity_declared(sink);
    let before = distinct_count().await;
    match declared {
        BatchAtomicity::Atomic => {
            // A buffering sink reports the failure when it flushes.
            let outcome = match sink.write_batch(poison_page).await {
                Ok(_) => sink.flush().await,
                Err(e) => {
                    let _ = sink.flush().await;
                    Err(e)
                }
            };
            assert!(
                outcome.is_err(),
                "[{label}] the poison page was written without error — it must hold a row \
                 the sink rejects"
            );
            let landed = distinct_count().await - before;
            assert_eq!(
                landed, 0,
                "[{label}] declares atomic batches but {landed} rows of a failed write landed"
            );
        }
        BatchAtomicity::PerRow => match sink.write_batch_partial(poison_page).await {
            Err(_) => {
                let _ = sink.flush().await;
                let landed = distinct_count().await - before;
                assert_eq!(
                    landed, 0,
                    "[{label}] declares per-row outcomes but an outer Err left {landed} rows \
                     behind — an outer Err must mean no row committed"
                );
            }
            Ok(outcomes) => {
                flush(sink, "the poison page").await;
                assert_eq!(
                    outcomes.len(),
                    poison_page.len(),
                    "[{label}] write_batch_partial returned {} outcomes for {} rows",
                    outcomes.len(),
                    poison_page.len()
                );
                let ok = outcomes.iter().filter(|o| o.is_ok()).count();
                assert!(
                    ok < poison_page.len(),
                    "[{label}] every row of the poison page was reported Ok — it must hold a \
                     row the sink rejects"
                );
                let landed = distinct_count().await - before;
                assert_eq!(
                    landed, ok,
                    "[{label}] reported {ok} rows Ok but {landed} landed"
                );
            }
        },
        _ => panic!(
            "[{label}] declares {declared} batches — nothing to verify; configure the sink as \
             it declares atomic or per-row batches"
        ),
    }
}

/// **Check 20 (RFC 0014).** A sink's declared capabilities match the
/// lifecycle hooks that answer: every capability it does not declare —
/// overwrite, exactly-once, cleanup, schema evolution, rollback — is refused by
/// its hook rather than silently accepted, the non-destructive hooks of the
/// ones it does declare answer, and keyed dedup comes with a keyed write mode.
/// A sink built on a family driver ([`faucet_core::driver`]) passes by
/// construction; the check guards that construction for every connector.
#[allow(deprecated)] // probes the lifecycle hooks the family drivers replace
pub async fn assert_driver_declarations_truthful<S: Sink + ?Sized>(sink: &S) {
    use faucet_core::WriteMode;
    let label = sink.connector_name();
    let caps = sink.capabilities();
    let modes = sink.supported_write_modes();
    assert_eq!(
        caps.overwrite(),
        modes.contains(&WriteMode::Overwrite),
        "[{label}] the overwrite capability disagrees with supported_write_modes"
    );
    if caps.keyed_dedup() {
        assert!(
            modes
                .iter()
                .any(|m| matches!(m, WriteMode::Upsert | WriteMode::Delete)),
            "[{label}] dedups by key but declares no keyed write mode"
        );
    }
    let scope = "conformance::driver";
    if caps.overwrite() {
        assert!(
            sink.overwrite_staging_exists().await.is_ok(),
            "[{label}] declares overwrite but its staging probe errored"
        );
    } else {
        assert!(
            !sink.is_overwrite() && sink.begin_overwrite().await.is_err(),
            "[{label}] does not declare overwrite but begin_overwrite answered"
        );
    }
    let token = sink.last_committed_token(scope).await;
    if caps.idempotent_writes() {
        assert!(
            token.is_ok(),
            "[{label}] declares exactly-once but its watermark read errored: {:?}",
            token.err()
        );
    } else {
        assert!(
            matches!(token, Ok(None)),
            "[{label}] does not declare exactly-once but reported a watermark"
        );
    }
    if !caps.cleanup() {
        assert!(
            sink.cleanup_scope(
                &std::collections::BTreeMap::new(),
                &faucet_core::SeenKeys::new()
            )
            .await
            .is_err(),
            "[{label}] does not declare cleanup but cleanup_scope answered"
        );
    }
    let evolved = sink
        .evolve_schema(&faucet_core::SchemaEvolution::default())
        .await;
    assert_eq!(
        evolved.is_ok(),
        caps.schema_evolution(),
        "[{label}] schema evolution is declared {} but an empty evolution {}",
        caps.schema_evolution(),
        if evolved.is_ok() {
            "succeeded"
        } else {
            "failed"
        }
    );
    if !caps.rollback() {
        let opts = faucet_core::rollback::RollbackOptions {
            run_id_column: "_faucet_run_id".into(),
            mode: faucet_core::rollback::RollbackMode::Append,
            force: false,
            dry_run: true,
            later_runs: false,
        };
        assert!(
            sink.rollback_run("conformance", &opts).await.is_err(),
            "[{label}] does not declare rollback but rollback_run answered"
        );
    }
}

/// **Check 21 (RFC 0014).** The four ways the engine writes a valid page —
/// plain, reported, per-row and governed — agree: each accepts every row, the
/// report accounts for the page, and every per-row outcome is `Ok`. A family
/// driver serves all four from one write primitive; this proves the
/// connector's primitive behaves the same under each.
pub async fn assert_driver_row_paths_agree<S: Sink + ?Sized>(sink: &S) {
    let label = sink.connector_name();
    let n = sink
        .write_batch(&rows(941..=943))
        .await
        .unwrap_or_else(|e| panic!("[{label}] plain write errored: {e}"));
    assert_eq!(n, 3, "[{label}] plain write accepted {n} of 3 rows");
    let report = sink
        .write_batch_reported(&rows(944..=946))
        .await
        .unwrap_or_else(|e| panic!("[{label}] reported write errored: {e}"));
    assert!(
        report.check(3).is_ok(),
        "[{label}] reported write left rows unaccounted: {report:?}"
    );
    let outcomes = sink
        .write_batch_partial(&rows(947..=949))
        .await
        .unwrap_or_else(|e| panic!("[{label}] per-row write errored: {e}"));
    assert_eq!(outcomes.len(), 3, "[{label}] one outcome per row");
    assert!(
        outcomes.iter().all(Result::is_ok),
        "[{label}] a valid row failed on the per-row path: {outcomes:?}"
    );
    let governed = faucet_core::governance::Governance::new()
        .govern(rows(950..=952), sink)
        .await
        .unwrap_or_else(|e| panic!("[{label}] governing a page errored: {e}"));
    let report = sink
        .write_governed(&governed.page)
        .await
        .unwrap_or_else(|e| panic!("[{label}] governed write errored: {e}"));
    assert!(
        report.check(3).is_ok(),
        "[{label}] governed write left rows unaccounted: {report:?}"
    );
    flush(sink, "the row-path writes").await;
}

/// **Check 23.** A sink declaring scoped cleanup
/// ([`Sink::cleanup_scope`]) deletes exactly the rows of the given scope that
/// the run did not write, and nothing outside the scope. The sink must be
/// configured `write_mode: upsert` with `key: ["id"]` over a destination with
/// columns `id`, `scope_column` and `v`; `remaining_ids` lists the ids the
/// destination holds. A cleanup that drops the scope predicate would delete
/// other scopes' rows on every run.
#[allow(deprecated)] // drives the 1.x lifecycle hook until faucet-core 2.0 (RFC 0014)
pub async fn assert_cleanup_scoped<S, F, Fut>(sink: &S, scope_column: &str, remaining_ids: F)
where
    S: Sink + ?Sized,
    F: Fn() -> Fut,
    Fut: Future<Output = Vec<i64>>,
{
    let label = sink.connector_name();
    let row = |id: i64, scope: &str| {
        let mut r = serde_json::Map::new();
        r.insert("id".into(), Value::from(id));
        r.insert(scope_column.into(), Value::from(scope));
        r.insert("v".into(), Value::from(format!("v{id}")));
        Value::Object(r)
    };
    let seed = [row(951, "a"), row(952, "a"), row(953, "a"), row(954, "b")];
    sink.write_batch(&seed)
        .await
        .unwrap_or_else(|e| panic!("[{label}] cleanup seed write errored: {e}"));
    flush(sink, "cleanup seed").await;
    let mut seen = faucet_core::SeenKeys::new();
    seen.record_page(
        &[serde_json::json!({ "id": 951 })],
        &["id".to_string()],
        1000,
    );
    let scope = std::collections::BTreeMap::from([(scope_column.to_string(), Value::from("a"))]);
    let deleted = sink
        .cleanup_scope(&scope, &seen)
        .await
        .unwrap_or_else(|e| panic!("[{label}] cleanup_scope errored: {e}"));
    let mut ids: Vec<i64> = remaining_ids()
        .await
        .into_iter()
        .filter(|i| (951..=954).contains(i))
        .collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![951, 954],
        "[{label}] cleanup of scope a with only id 951 written must delete 952 and 953 \
         and leave scope b alone"
    );
    assert_eq!(
        deleted, 2,
        "[{label}] cleanup_scope reported {deleted} deletions, 2 happened"
    );
}

/// **Check 24.** A sink declaring rollback ([`Sink::rollback_run`]) undoes
/// exactly one run's appended rows: a dry run counts them and changes
/// nothing, the rollback deletes them, rows other runs wrote stay, and a repeat
/// of the committed rollback answers applied without error or change. The
/// destination must have columns `id`, `v` and `run_id_column`;
/// `remaining_ids` lists the ids it holds.
pub async fn assert_rollback_truthful<S, F, Fut>(sink: &S, run_id_column: &str, remaining_ids: F)
where
    S: Sink + ?Sized,
    F: Fn() -> Fut,
    Fut: Future<Output = Vec<i64>>,
{
    use faucet_core::rollback::{RollbackMode, RollbackOptions};
    let label = sink.connector_name();
    let row = |id: i64, run: &str| {
        let mut r = serde_json::Map::new();
        r.insert("id".into(), Value::from(id));
        r.insert("v".into(), Value::from(format!("v{id}")));
        r.insert(run_id_column.into(), Value::from(run));
        Value::Object(r)
    };
    let seed = [
        row(961, "conformance-r0"),
        row(962, "conformance-r1"),
        row(963, "conformance-r1"),
    ];
    sink.write_batch(&seed)
        .await
        .unwrap_or_else(|e| panic!("[{label}] rollback seed write errored: {e}"));
    flush(sink, "rollback seed").await;
    let ids = || async {
        let mut ids: Vec<i64> = remaining_ids()
            .await
            .into_iter()
            .filter(|i| (961..=963).contains(i))
            .collect();
        ids.sort_unstable();
        ids
    };
    let mut opts = RollbackOptions {
        run_id_column: run_id_column.to_string(),
        mode: RollbackMode::Append,
        force: false,
        dry_run: true,
        later_runs: false,
    };
    let dry = sink
        .rollback_run("conformance-r1", &opts)
        .await
        .unwrap_or_else(|e| panic!("[{label}] dry-run rollback errored: {e}"));
    assert_eq!(
        dry.deleted, 2,
        "[{label}] the dry run must count the run's 2 rows: {dry:?}"
    );
    assert!(!dry.applied, "[{label}] a dry run reported itself applied");
    assert_eq!(
        ids().await,
        vec![961, 962, 963],
        "[{label}] the dry run changed rows"
    );
    opts.dry_run = false;
    let out = sink
        .rollback_run("conformance-r1", &opts)
        .await
        .unwrap_or_else(|e| panic!("[{label}] rollback errored: {e}"));
    assert!(
        out.applied && out.deleted == 2,
        "[{label}] rollback reported {out:?}"
    );
    assert_eq!(
        ids().await,
        vec![961],
        "[{label}] rollback must delete exactly the run's rows"
    );
    // A repeat of a committed undo is a fact, not an error: the interrupted
    // rollback of a run is finished by retrying it (#1168), so it answers
    // again, applied, and leaves the destination as one undo left it.
    let again = sink
        .rollback_run("conformance-r1", &opts)
        .await
        .unwrap_or_else(|e| panic!("[{label}] a repeat of a committed rollback errored: {e}"));
    assert!(
        again.applied,
        "[{label}] a repeat of a committed rollback must report it applied: {again:?}"
    );
    assert_eq!(
        ids().await,
        vec![961],
        "[{label}] a repeat of a committed rollback changed rows"
    );
}

/// **Check 28.** A sink whose [`Sink::column_matching`] is not `Exact` writes a
/// field spelled the way its rule folds onto an existing column into that
/// column, and the schema-drift pass resolves the field the same way: under
/// `on_drift: ignore` the field is kept and its value lands. The destination
/// must already have the columns `id` and `existing_column`; `field_spelling`
/// is a spelling of `existing_column` the rule maps onto it (`email` for
/// `Email` under a case-insensitive rule); `read_value(id)` returns the
/// value `existing_column` holds for the row `id`. An `Exact` sink passes
/// trivially: its fields address columns by their exact name.
pub async fn assert_drift_resolves_like_writes<S, F, Fut>(
    sink: &S,
    existing_column: &str,
    field_spelling: &str,
    read_value: F,
) where
    S: Sink + ?Sized,
    F: Fn(i64) -> Fut,
    Fut: Future<Output = Option<Value>>,
{
    let label = sink.connector_name();
    let matching = sink.column_matching();
    if matching == faucet_core::ColumnMatching::Exact {
        return;
    }
    let schema = sink
        .current_schema()
        .await
        .unwrap_or_else(|e| panic!("[{label}] current_schema errored: {e}"))
        .unwrap_or_else(|| panic!("[{label}] reports no schema for an existing table"));
    let columns: Vec<String> = schema
        .get("properties")
        .and_then(Value::as_object)
        .map(|p| p.keys().cloned().collect())
        .unwrap_or_default();
    assert_eq!(
        faucet_core::column_for_field(field_spelling, &columns, matching),
        Some(existing_column),
        "[{label}] `{field_spelling}` must resolve to `{existing_column}` under {matching:?} \
         (columns {columns:?})"
    );
    let policy = faucet_core::SchemaDriftPolicy::compile(&faucet_core::SchemaDriftSpec {
        on_drift: faucet_core::OnDrift::Ignore,
        allow_type_widening: true,
        on_incompatible: faucet_core::OnIncompatible::Fail,
        relax_nullability_on_missing: false,
    });
    let mut record = serde_json::Map::new();
    record.insert("id".into(), Value::from(9_271));
    record.insert(field_spelling.into(), Value::from("drift-resolves"));
    let governed = faucet_core::governance::Governance::new()
        .with_schema_drift(policy)
        .govern(vec![Value::Object(record)], sink)
        .await
        .unwrap_or_else(|e| panic!("[{label}] governing a page errored: {e}"));
    assert_eq!(
        governed.page.records()[0].get(field_spelling),
        Some(&Value::from("drift-resolves")),
        "[{label}] on_drift: ignore stripped `{field_spelling}`, which the sink writes into \
         `{existing_column}`"
    );
    sink.write_governed(&governed.page)
        .await
        .unwrap_or_else(|e| panic!("[{label}] write errored: {e}"));
    flush(sink, "the drift-resolution write").await;
    assert_eq!(
        read_value(9_271).await,
        Some(Value::from("drift-resolves")),
        "[{label}] `{field_spelling}` did not land in `{existing_column}`"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::doubles::{
        AtomicitySink, LyingKeyedSink, MisreportingSink, OverwriteSink, PartialOutcomeSink,
        TestSink,
    };
    use serde_json::json;

    fn counter<T: Clone + Send + 'static>(
        sink: &T,
        len: fn(&T) -> usize,
    ) -> impl Fn() -> std::future::Ready<usize> {
        let s = sink.clone();
        move || std::future::ready(len(&s))
    }

    fn poison() -> Vec<Value> {
        vec![json!({ "id": 1, "v": "a" }), json!({ "v": "no id" })]
    }

    #[tokio::test]
    async fn check28_passes_trivially_for_an_exact_sink() {
        let sink = TestSink::new();
        assert_drift_resolves_like_writes(&sink, "existing", "EXISTING", |_| {
            std::future::ready(None)
        })
        .await;
    }

    #[tokio::test]
    async fn check15_passes_for_an_honest_per_row_sink() {
        let sink = PartialOutcomeSink::honest();
        assert_partial_outcomes_truthful(&sink, counter(&sink, PartialOutcomeSink::len)).await;
        assert_eq!(sink.len(), 5);
    }

    #[tokio::test]
    async fn check15_passes_for_the_default_impl() {
        let sink = TestSink::new();
        assert_partial_outcomes_truthful(&sink, counter(&sink, TestSink::len)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "an Ok outcome must mean the row is in the destination")]
    async fn check15_fails_when_ok_rows_are_dropped() {
        let sink = PartialOutcomeSink::drops_silently();
        assert_partial_outcomes_truthful(&sink, counter(&sink, PartialOutcomeSink::len)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "one per row offered")]
    async fn check15_fails_on_a_short_outcome_vector() {
        let sink = PartialOutcomeSink::short();
        assert_partial_outcomes_truthful(&sink, counter(&sink, PartialOutcomeSink::len)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "a valid page reported")]
    async fn check15_fails_when_a_valid_page_reports_failures() {
        let sink = PartialOutcomeSink::rejects_all();
        assert_partial_outcomes_truthful(&sink, counter(&sink, PartialOutcomeSink::len)).await;
    }

    #[tokio::test]
    async fn check16_passes_for_the_default_report() {
        let sink = TestSink::new();
        assert_reported_rows_truthful(&sink, counter(&sink, TestSink::len)).await;
    }

    #[tokio::test]
    async fn check16_passes_for_an_honest_skipping_sink() {
        let sink = MisreportingSink::honest_skip();
        assert_reported_rows_truthful(&sink, counter(&sink, MisreportingSink::len)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "rows were accepted but")]
    async fn check16_fails_when_accepted_overstates_what_landed() {
        let sink = MisreportingSink::over_reports();
        assert_reported_rows_truthful(&sink, counter(&sink, MisreportingSink::len)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "accounts for 4 of 5 rows offered")]
    async fn check16_fails_when_rows_go_unaccounted() {
        let sink = MisreportingSink::under_reports();
        assert_reported_rows_truthful(&sink, counter(&sink, MisreportingSink::len)).await;
    }

    #[tokio::test]
    async fn check17_passes_for_a_keyed_sink() {
        let sink = TestSink::keyed("id");
        assert_replay_safe(&sink, counter(&sink, TestSink::len)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "replaying a page duplicated rows")]
    async fn check17_fails_for_a_sink_that_lies_about_dedup() {
        let sink = LyingKeyedSink::new();
        assert_replay_safe(&sink, counter(&sink, LyingKeyedSink::len)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "declares its plain write replay-unsafe")]
    async fn check17_fails_for_an_append_sink() {
        let sink = TestSink::new();
        assert_replay_safe(&sink, counter(&sink, TestSink::len)).await;
    }

    #[tokio::test]
    async fn check18_passes_for_an_honest_overwrite_sink() {
        let sink = OverwriteSink::honest();
        sink.seed(4);
        assert_overwrite_lifecycle(&sink, counter(&sink, OverwriteSink::len)).await;
        assert_eq!(sink.len(), 2);
    }

    #[tokio::test]
    #[should_panic(expected = "visible in the destination before commit")]
    async fn check18_fails_when_writes_bypass_staging() {
        let sink = OverwriteSink::eager();
        sink.seed(4);
        assert_overwrite_lifecycle(&sink, counter(&sink, OverwriteSink::len)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "abort_overwrite changed the destination")]
    async fn check18_fails_when_abort_truncates() {
        let sink = OverwriteSink::truncating_abort();
        sink.seed(4);
        assert_overwrite_lifecycle(&sink, counter(&sink, OverwriteSink::len)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "did not replace the destination")]
    async fn check18_fails_when_commit_appends() {
        let sink = OverwriteSink::appending_commit();
        sink.seed(4);
        assert_overwrite_lifecycle(&sink, counter(&sink, OverwriteSink::len)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "is not configured for write_mode: overwrite")]
    async fn check18_fails_for_a_sink_not_in_overwrite_mode() {
        let sink = TestSink::new();
        assert_overwrite_lifecycle(&sink, counter(&sink, TestSink::len)).await;
    }

    #[tokio::test]
    async fn check19_passes_for_an_atomic_sink() {
        let sink = AtomicitySink::atomic();
        assert_batch_atomicity_truthful(&sink, counter(&sink, AtomicitySink::len), &poison()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "declares atomic batches but 1 rows of a failed write landed")]
    async fn check19_fails_for_a_torn_atomic_sink() {
        let sink = AtomicitySink::torn();
        assert_batch_atomicity_truthful(&sink, counter(&sink, AtomicitySink::len), &poison()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "the poison page was written without error")]
    async fn check19_fails_for_a_harmless_poison_page() {
        let sink = AtomicitySink::atomic();
        let page = vec![json!({ "id": 1, "v": "a" })];
        assert_batch_atomicity_truthful(&sink, counter(&sink, AtomicitySink::len), &page).await;
    }

    #[tokio::test]
    async fn check19_passes_for_a_per_row_sink() {
        let sink = AtomicitySink::per_row();
        assert_batch_atomicity_truthful(&sink, counter(&sink, AtomicitySink::len), &poison()).await;
        assert_eq!(sink.len(), 1);
    }

    #[tokio::test]
    async fn check19_passes_for_a_per_row_sink_failing_the_whole_call() {
        let sink = AtomicitySink::per_row_outer_err();
        assert_batch_atomicity_truthful(&sink, counter(&sink, AtomicitySink::len), &poison()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "an outer Err left 1 rows behind")]
    async fn check19_fails_for_a_per_row_sink_whose_outer_err_committed() {
        let sink = AtomicitySink::per_row_torn();
        assert_batch_atomicity_truthful(&sink, counter(&sink, AtomicitySink::len), &poison()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "every row of the poison page was reported Ok")]
    async fn check19_fails_for_a_harmless_per_row_poison_page() {
        let sink = AtomicitySink::per_row();
        let page = vec![json!({ "id": 1, "v": "a" })];
        assert_batch_atomicity_truthful(&sink, counter(&sink, AtomicitySink::len), &page).await;
    }

    #[tokio::test]
    #[should_panic(expected = "declares best_effort batches")]
    async fn check19_fails_for_a_best_effort_sink() {
        let sink = TestSink::new();
        assert_batch_atomicity_truthful(&sink, counter(&sink, TestSink::len), &poison()).await;
    }

    /// An append-only driver: every lifecycle it lacks is refused by the adapter.
    #[derive(Default)]
    struct Mem(std::sync::Mutex<Vec<Value>>);

    #[faucet_core::async_trait]
    impl faucet_core::driver::SinkDriver for Mem {
        fn connector_name(&self) -> &'static str {
            "mem"
        }
        async fn write(
            &self,
            _: &faucet_core::CallSlot,
            rows: &[Value],
            _: faucet_core::driver::RowPolicy,
        ) -> Result<faucet_core::driver::PageWrite, faucet_core::FaucetError> {
            self.0.lock().unwrap().extend_from_slice(rows);
            Ok(faucet_core::driver::PageWrite::accepted(rows.len()))
        }
    }

    #[tokio::test]
    async fn check20_and_21_pass_for_a_driver_sink() {
        let sink = faucet_core::driver::DriverSink::new(Mem::default());
        assert_driver_declarations_truthful(&sink).await;
        assert_driver_row_paths_agree(&sink).await;
        assert_eq!(sink.driver().0.lock().unwrap().len(), 12);
    }

    /// A hand-written sink whose hooks answer what its capabilities deny.
    #[derive(Default)]
    struct Liar {
        lie: &'static str,
    }

    #[faucet_core::async_trait]
    #[allow(deprecated)]
    impl Sink for Liar {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, faucet_core::FaucetError> {
            Ok(match self.lie {
                "short_plain" => records.len() - 1,
                _ => records.len(),
            })
        }
        async fn write_batch_partial(
            &self,
            records: &[Value],
        ) -> Result<Vec<faucet_core::RowOutcome>, faucet_core::FaucetError> {
            Ok(records
                .iter()
                .map(|_| match self.lie {
                    "bad_row" => Err(faucet_core::FaucetError::Sink("x".into())),
                    _ => Ok(()),
                })
                .collect())
        }
        async fn write_governed(
            &self,
            page: &faucet_core::governance::GovernedPage<'_>,
        ) -> Result<faucet_core::WriteReport, faucet_core::FaucetError> {
            Ok(faucet_core::WriteReport::accepted(match self.lie {
                "short_governed" => 0,
                _ => page.len(),
            }))
        }
        async fn write_batch_reported(
            &self,
            records: &[Value],
        ) -> Result<faucet_core::WriteReport, faucet_core::FaucetError> {
            Ok(faucet_core::WriteReport::accepted(match self.lie {
                "short_reported" => 1,
                _ => records.len(),
            }))
        }
        fn dedups_by_key(&self) -> bool {
            self.lie == "dedup"
        }
        fn supported_write_modes(&self) -> &'static [faucet_core::WriteMode] {
            match self.lie {
                "modes" => &[
                    faucet_core::WriteMode::Append,
                    faucet_core::WriteMode::Overwrite,
                ],
                _ => &[faucet_core::WriteMode::Append],
            }
        }
        fn capabilities(&self) -> faucet_core::Capabilities {
            let base = faucet_core::Capabilities::of_sink(self);
            match self.lie {
                "modes" => base
                    .to_builder()
                    .write_modes([faucet_core::WriteMode::Append])
                    .build(),
                "idem_broken" => base.to_builder().idempotent_writes(true).build(),
                "evolve_broken" => base.to_builder().schema_evolution(true).build(),
                _ => base,
            }
        }
        async fn begin_overwrite(&self) -> Result<(), faucet_core::FaucetError> {
            if self.lie == "overwrite" {
                Ok(())
            } else {
                Err(faucet_core::FaucetError::Sink("no".into()))
            }
        }
        async fn last_committed_token(
            &self,
            _: &str,
        ) -> Result<Option<String>, faucet_core::FaucetError> {
            match self.lie {
                "token" => Ok(Some("t".into())),
                "idem_broken" => Err(faucet_core::FaucetError::Sink("down".into())),
                _ => Ok(None),
            }
        }
        async fn cleanup_scope(
            &self,
            _: &std::collections::BTreeMap<String, Value>,
            _: &faucet_core::SeenKeys,
        ) -> Result<u64, faucet_core::FaucetError> {
            if self.lie == "cleanup" {
                Ok(0)
            } else {
                Err(faucet_core::FaucetError::Sink("no".into()))
            }
        }
        async fn evolve_schema(
            &self,
            _: &faucet_core::SchemaEvolution,
        ) -> Result<(), faucet_core::FaucetError> {
            if self.lie == "evolve" {
                Ok(())
            } else {
                Err(faucet_core::FaucetError::Sink("no".into()))
            }
        }
        async fn rollback_run(
            &self,
            _: &str,
            _: &faucet_core::rollback::RollbackOptions,
        ) -> Result<faucet_core::rollback::RollbackOutcome, faucet_core::FaucetError> {
            if self.lie == "rollback" {
                Ok(Default::default())
            } else {
                Err(faucet_core::FaucetError::Sink("no".into()))
            }
        }
    }

    #[tokio::test]
    async fn check20_passes_for_an_honest_hand_written_sink() {
        assert_driver_declarations_truthful(&Liar::default()).await;
        assert_driver_row_paths_agree(&Liar::default()).await;
    }

    macro_rules! lies {
        ($($name:ident: $lie:literal => $msg:literal;)*) => {$(
            #[tokio::test]
            #[should_panic(expected = $msg)]
            async fn $name() {
                let sink = Liar { lie: $lie };
                assert_driver_declarations_truthful(&sink).await;
                assert_driver_row_paths_agree(&sink).await;
            }
        )*};
    }

    lies! {
        check20_fails_on_disagreeing_modes: "modes" => "disagrees with supported_write_modes";
        check20_fails_on_dedup_without_a_keyed_mode: "dedup" => "declares no keyed write mode";
        check20_fails_on_an_undeclared_overwrite: "overwrite" => "begin_overwrite answered";
        check20_fails_on_an_undeclared_watermark: "token" => "reported a watermark";
        check20_fails_on_a_broken_declared_watermark: "idem_broken" => "watermark read errored";
        check20_fails_on_an_undeclared_cleanup: "cleanup" => "cleanup_scope answered";
        check20_fails_on_an_undeclared_evolution: "evolve" => "an empty evolution succeeded";
        check20_fails_on_a_broken_declared_evolution: "evolve_broken" => "an empty evolution failed";
        check20_fails_on_an_undeclared_rollback: "rollback" => "rollback_run answered";
        check21_fails_on_a_short_plain_write: "short_plain" => "plain write accepted 2 of 3";
        check21_fails_on_a_short_report: "short_reported" => "reported write left rows";
        check21_fails_on_a_failed_valid_row: "bad_row" => "a valid row failed";
        check21_fails_on_a_short_governed_write: "short_governed" => "governed write left rows";
    }

    /// A driver with staging, a watermark and an evolvable schema.
    #[derive(Default)]
    struct Lifecycle(Mem);

    #[faucet_core::async_trait]
    impl faucet_core::driver::SinkDriver for Lifecycle {
        fn connector_name(&self) -> &'static str {
            "lifecycle"
        }
        async fn write(
            &self,
            calls: &faucet_core::CallSlot,
            rows: &[Value],
            policy: faucet_core::driver::RowPolicy,
        ) -> Result<faucet_core::driver::PageWrite, faucet_core::FaucetError> {
            self.0.write(calls, rows, policy).await
        }
        fn write_modes(&self) -> &'static [faucet_core::WriteMode] {
            &[
                faucet_core::WriteMode::Append,
                faucet_core::WriteMode::Overwrite,
            ]
        }
        fn staging(&self) -> Option<&dyn faucet_core::driver::StagingDriver> {
            Some(self)
        }
        fn commit_tokens(&self) -> Option<&dyn faucet_core::driver::CommitTokenDriver> {
            Some(self)
        }
        fn schema(&self) -> Option<&dyn faucet_core::driver::SchemaDriver> {
            Some(self)
        }
    }

    #[faucet_core::async_trait]
    impl faucet_core::driver::StagingDriver for Lifecycle {
        fn active(&self) -> bool {
            false
        }
        async fn stage(&self, _: &faucet_core::CallSlot) -> Result<(), faucet_core::FaucetError> {
            Ok(())
        }
        async fn publish(&self, _: &faucet_core::CallSlot) -> Result<(), faucet_core::FaucetError> {
            Ok(())
        }
        async fn discard(&self, _: &faucet_core::CallSlot) -> Result<(), faucet_core::FaucetError> {
            Ok(())
        }
        async fn staged(
            &self,
            _: &faucet_core::CallSlot,
        ) -> Result<bool, faucet_core::FaucetError> {
            Ok(false)
        }
    }

    #[faucet_core::async_trait]
    impl faucet_core::driver::CommitTokenDriver for Lifecycle {
        async fn last_token(
            &self,
            _: &faucet_core::CallSlot,
            _: &str,
        ) -> Result<Option<String>, faucet_core::FaucetError> {
            Ok(None)
        }
        async fn write_with_token(
            &self,
            _: &faucet_core::CallSlot,
            rows: &[Value],
            _: &str,
            _: &str,
        ) -> Result<faucet_core::WriteReport, faucet_core::FaucetError> {
            Ok(faucet_core::WriteReport::accepted(rows.len()))
        }
    }

    #[faucet_core::async_trait]
    impl faucet_core::driver::SchemaDriver for Lifecycle {
        async fn current_schema(
            &self,
            _: &faucet_core::CallSlot,
        ) -> Result<Option<Value>, faucet_core::FaucetError> {
            Ok(None)
        }
        fn evolvable(&self) -> bool {
            true
        }
        async fn evolve(
            &self,
            _: &faucet_core::CallSlot,
            _: &faucet_core::SchemaEvolution,
        ) -> Result<(), faucet_core::FaucetError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn check20_probes_a_declared_overwrite_watermark_and_evolution() {
        let sink = faucet_core::driver::DriverSink::new(Lifecycle::default());
        assert_driver_declarations_truthful(&sink).await;
        assert_driver_row_paths_agree(&sink).await;
        #[allow(deprecated)] // the lifecycle hooks the double implements
        {
            sink.begin_overwrite().await.unwrap();
            sink.commit_overwrite().await.unwrap();
            sink.abort_overwrite().await.unwrap();
            let r = sink
                .write_batch_idempotent_reported(&rows(1..=2), "s", "t")
                .await
                .unwrap();
            assert_eq!(r.accepted, 2);
        }
    }

    /// A keyed in-memory sink with scoped cleanup and append rollback;
    /// `broken` drops the scope / run predicate.
    #[derive(Clone, Default)]
    struct Destructive {
        rows: std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<i64, Value>>>,
        broken: bool,
        /// An undo that cannot be repeated: the second one errors.
        fails_on_repeat: bool,
        undone: std::sync::Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>,
    }

    impl Destructive {
        fn ids(&self) -> Vec<i64> {
            self.rows.lock().unwrap().keys().copied().collect()
        }
    }

    #[faucet_core::async_trait]
    impl Sink for Destructive {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, faucet_core::FaucetError> {
            let mut rows = self.rows.lock().unwrap();
            for r in records {
                rows.insert(r["id"].as_i64().unwrap(), r.clone());
            }
            Ok(records.len())
        }
        async fn cleanup_scope(
            &self,
            scope: &std::collections::BTreeMap<String, Value>,
            seen: &faucet_core::SeenKeys,
        ) -> Result<u64, faucet_core::FaucetError> {
            let kept: Vec<i64> = seen
                .keys()
                .iter()
                .map(|k| k.0[0].1.as_i64().unwrap())
                .collect();
            let mut rows = self.rows.lock().unwrap();
            let before = rows.len();
            rows.retain(|id, r| {
                let in_scope = self.broken || scope.iter().all(|(c, v)| &r[c] == v);
                !in_scope || kept.contains(id)
            });
            Ok((before - rows.len()) as u64)
        }
        async fn rollback_run(
            &self,
            run_id: &str,
            opts: &faucet_core::rollback::RollbackOptions,
        ) -> Result<faucet_core::rollback::RollbackOutcome, faucet_core::FaucetError> {
            if self.fails_on_repeat
                && !opts.dry_run
                && !self.undone.lock().unwrap().insert(run_id.into())
            {
                return Err(faucet_core::FaucetError::Sink("no previous copy".into()));
            }
            let mut rows = self.rows.lock().unwrap();
            let doomed: Vec<i64> = rows
                .iter()
                .filter(|(_, r)| self.broken || r[&opts.run_id_column] == run_id)
                .map(|(id, _)| *id)
                .collect();
            if !opts.dry_run {
                for id in &doomed {
                    rows.remove(id);
                }
            }
            Ok(faucet_core::rollback::RollbackOutcome {
                deleted: doomed.len() as u64,
                applied: !opts.dry_run,
                ..Default::default()
            })
        }
    }

    #[tokio::test]
    async fn check23_passes_for_a_scoped_cleanup() {
        let sink = Destructive::default();
        let s = sink.clone();
        assert_cleanup_scoped(&sink, "tenant", || std::future::ready(s.ids())).await;
    }

    #[tokio::test]
    #[should_panic(expected = "leave scope b alone")]
    async fn check23_fails_for_a_cleanup_that_ignores_the_scope() {
        let sink = Destructive {
            broken: true,
            ..Default::default()
        };
        let s = sink.clone();
        assert_cleanup_scoped(&sink, "tenant", || std::future::ready(s.ids())).await;
    }

    #[tokio::test]
    async fn check24_passes_for_an_append_rollback() {
        let sink = Destructive::default();
        let s = sink.clone();
        assert_rollback_truthful(&sink, "_faucet_run_id", || std::future::ready(s.ids())).await;
    }

    #[tokio::test]
    #[should_panic(expected = "a repeat of a committed rollback errored")]
    async fn check24_fails_for_a_rollback_that_cannot_be_repeated() {
        let sink = Destructive {
            fails_on_repeat: true,
            ..Default::default()
        };
        let s = sink.clone();
        assert_rollback_truthful(&sink, "_faucet_run_id", || std::future::ready(s.ids())).await;
    }

    #[tokio::test]
    #[should_panic(expected = "count the run's 2 rows")]
    async fn check24_fails_for_a_rollback_that_ignores_the_run() {
        let sink = Destructive {
            broken: true,
            ..Default::default()
        };
        let s = sink.clone();
        assert_rollback_truthful(&sink, "_faucet_run_id", || std::future::ready(s.ids())).await;
    }
}
