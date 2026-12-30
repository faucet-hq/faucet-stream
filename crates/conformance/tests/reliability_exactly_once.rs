//! #651 Category A2 — exactly-once delivery, both mechanisms.
//!
//! Two independent mechanisms satisfy `delivery: exactly_once`, and they fail
//! in different ways, so each needs its own end-to-end proof:
//!
//! - **Atomic watermark** — the sink commits the page's rows *and* a commit
//!   token in one transaction. The dangerous window is between that commit and
//!   the state-store `put`: a crash there leaves the sink ahead of the state
//!   store, and a naive resume re-writes pages that already landed.
//! - **Keyed upsert** — no watermark at all; the write is simply convergent, so
//!   replaying a whole window is harmless.
//!
//! The tests below inject a failure in exactly that window and assert the
//! stronger property: **zero duplicates**, not merely "the run recovered".

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use std::sync::Arc;

use faucet_conformance::scripted::{
    Boundary, Event, EventLog, PagedSource, ScriptedSink, assert_bookmarks_backed_by_writes,
};
use faucet_core::idempotency::DeliveryMode;
use faucet_core::{Pipeline, Sink};

/// Records covered by pages `0..=p`.
fn records_through_page(p: usize, per_page: usize) -> usize {
    (p + 1) * per_page
}

/// Commit tokens the sink stored, in order.
fn tokens(log: &EventLog) -> Vec<String> {
    log.events()
        .into_iter()
        .filter_map(|e| match e {
            Event::IdempotentWrite { token, .. } => Some(token),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn exactly_once_routes_writes_through_the_idempotent_path() {
    // The precondition for everything else: if the engine silently used the
    // plain `write_batch`, no token would exist and every test below would be
    // asserting nothing.
    let log = EventLog::new();
    let sink = ScriptedSink::new(log.clone()).idempotent();
    let store = Arc::new(sink.state_store());
    let source = PagedSource::new(3, 4);

    let result = Pipeline::new(&source, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("a clean exactly-once run succeeds");

    assert_eq!(result.records_written, 12);
    assert!(
        !log.any(|e| matches!(e, Event::Write(_))),
        "exactly-once must not use the plain write path: {:?}",
        log.events()
    );
    let t = tokens(&log);
    assert_eq!(t.len(), 3, "one commit token per page: {t:?}");

    // Tokens must be strictly increasing, since the resume logic compares them
    // ordinally to decide what has already landed.
    let mut sorted = t.clone();
    sorted.sort();
    assert_eq!(t, sorted, "commit tokens must be monotonic: {t:?}");
    assert_eq!(
        t.iter().collect::<std::collections::BTreeSet<_>>().len(),
        t.len(),
        "commit tokens must be distinct: {t:?}"
    );

    assert_bookmarks_backed_by_writes(&log, |b| {
        let bare = faucet_core::idempotency::unwrap_state(b)
            .0
            .unwrap_or(b.clone());
        records_through_page(bare["page"].as_u64().expect("page") as usize, 4)
    });
}

#[tokio::test]
async fn a_crash_between_sink_commit_and_state_put_replays_nothing() {
    // The exactly-once window. Run 1's second bookmark `put` fails *after* the
    // sink has durably committed page 1 and its token. The sink is therefore
    // ahead of the state store.
    let per_page = 4;
    let log = EventLog::new();
    let sink = ScriptedSink::new(log.clone())
        .idempotent()
        .failing_at(Boundary::StatePut(1));
    let store = Arc::new(sink.state_store());

    let source1 = PagedSource::new(5, per_page);
    let run1 = Pipeline::new(&source1, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await;

    assert!(
        run1.is_err(),
        "run 1 must fail at its second bookmark write"
    );
    assert!(
        log.any(|e| matches!(e, Event::StatePutFailed { .. })),
        "the state-put failure must have been exercised: {:?}",
        log.events()
    );
    assert!(
        log.any(|e| matches!(e, Event::IdempotentWrite { .. })),
        "run 1 must have committed at least one page: {:?}",
        log.events()
    );
    let committed_run1 = log.records_written();
    let token_after_run1 = sink
        .last_committed_token("scripted:paged")
        .await
        .expect("token read")
        .expect("run 1 committed a token");

    // Run 2 on the SAME sink — so its commit tokens survive, exactly as a real
    // destination's would across a restart — with the failure disarmed.
    sink.rearm(Boundary::Never);
    let log_before_run2 = log.events().len();
    let source2 = PagedSource::new(5, per_page);
    Pipeline::new(&source2, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("run 2 completes");

    let run2_events = &log.events()[log_before_run2..];
    let run2_records: usize = run2_events
        .iter()
        .map(|e| match e {
            Event::IdempotentWrite { records, .. } => *records,
            _ => 0,
        })
        .sum();

    // The guarantee: across both runs the destination received each record
    // exactly once. Under at-least-once this total would exceed the dataset.
    let total = source1.total_records();
    assert_eq!(
        committed_run1 + run2_records,
        total,
        "exactly-once must deliver {total} records across the two runs, not \
         {} — run 1 committed {committed_run1}, run 2 committed {run2_records}.\n\
         token after run 1: {token_after_run1}",
        committed_run1 + run2_records
    );
}

#[tokio::test]
async fn re_running_a_completed_exactly_once_pipeline_writes_nothing() {
    // Replay idempotence of the whole pipeline: the strongest single statement
    // of the guarantee, and the one an operator actually relies on when they
    // re-trigger a run they are unsure completed.
    let log = EventLog::new();
    let sink = ScriptedSink::new(log.clone()).idempotent();
    let store = Arc::new(sink.state_store());

    let first = PagedSource::new(4, 3);
    Pipeline::new(&first, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("first run");
    let after_first = log.records_written();
    assert_eq!(after_first, 12);

    let second = PagedSource::new(4, 3);
    let result = Pipeline::new(&second, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("second run");

    assert_eq!(
        log.records_written(),
        after_first,
        "a re-run of a completed exactly-once pipeline wrote {} extra records",
        log.records_written() - after_first
    );
    assert_eq!(result.records_written, 0);
}

#[tokio::test]
async fn the_keyed_upsert_mechanism_converges_without_any_watermark() {
    // The second mechanism. No commit token is involved: the sink dedups by
    // key, so replaying the full window must leave the destination identical.
    let log = EventLog::new();
    let sink = ScriptedSink::new(log.clone()).keyed();
    assert!(
        !sink.supports_idempotent_writes(),
        "this arm must exercise the keyed path, not the watermark path"
    );
    assert!(sink.dedups_by_key());

    let store = Arc::new(sink.state_store());
    let source = PagedSource::new(3, 5);
    Pipeline::new(&source, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("keyed exactly-once run succeeds");

    // Replay the same window from scratch against the same sink.
    let replay_store = Arc::new(faucet_core::state::MemoryStateStore::default());
    let replay_source = PagedSource::new(3, 5);
    Pipeline::new(&replay_source, &sink)
        .with_state_store(replay_store)
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("a full replay succeeds");

    // The keyed mechanism's contract is convergence at the destination, not a
    // suppressed write — so the assertion is that the write path stayed the
    // plain (convergent) one throughout, never the watermark path.
    assert!(
        !log.any(|e| matches!(e, Event::IdempotentWrite { .. })),
        "the keyed mechanism must not use the commit-token path: {:?}",
        log.events()
    );
    assert!(log.any(|e| matches!(e, Event::Write(_))));
}

#[tokio::test]
async fn a_failed_idempotent_write_leaves_no_token_to_skip_on() {
    // If a failed write left its token behind, the resumed run would treat the
    // page as already landed and skip it — silent loss, and the worst possible
    // outcome for a feature whose entire purpose is correctness.
    let log = EventLog::new();
    let sink = ScriptedSink::new(log.clone())
        .idempotent()
        .failing_at(Boundary::Write(0));
    let store = Arc::new(sink.state_store());
    let source = PagedSource::new(3, 2);

    Pipeline::new(&source, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect_err("the first page's write fails");

    assert_eq!(
        sink.last_committed_token("scripted:paged")
            .await
            .expect("token read"),
        None,
        "a failed write must not leave a commit token behind"
    );
    assert_eq!(
        store.stored("scripted:paged"),
        None,
        "and no bookmark either"
    );

    // Recovery must then deliver the full dataset.
    sink.rearm(Boundary::Never);
    let retry_source = PagedSource::new(3, 2);
    Pipeline::new(&retry_source, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("retry succeeds");
    assert_eq!(
        log.records_written(),
        6,
        "the retry must deliver every record exactly once: {:?}",
        log.events()
    );
}

#[tokio::test]
async fn at_least_once_is_the_control_arm_and_does_duplicate() {
    // Proves the exactly-once assertions above are measuring something real:
    // the identical failure under the default delivery mode *does* re-deliver
    // the unconfirmed page. If this test ever stopped duplicating, the
    // exactly-once tests would no longer be distinguishing anything.
    let per_page = 4;

    // Same injected failure as the exactly-once crash test: the bookmark `put`
    // after page 1 fails, leaving the sink ahead of the state store.
    let al_log = EventLog::new();
    let al_sink = ScriptedSink::new(al_log.clone()).failing_at(Boundary::StatePut(1));
    let al_store = Arc::new(al_sink.state_store());
    let source1 = PagedSource::new(5, per_page);
    let _ = Pipeline::new(&source1, &al_sink)
        .with_state_store(al_store.clone())
        .run()
        .await;
    assert!(
        al_log.any(|e| matches!(e, Event::StatePutFailed { .. })),
        "the control arm must actually hit the injected failure: {:?}",
        al_log.events()
    );

    al_sink.rearm(Boundary::Never);
    let source2 = PagedSource::new(5, per_page);
    Pipeline::new(&source2, &al_sink)
        .with_state_store(al_store.clone())
        .run()
        .await
        .expect("run 2 completes");

    let total = source1.total_records();
    let at_least_once_delivered = al_log.records_written();
    assert!(
        at_least_once_delivered >= total,
        "at-least-once must never lose data: delivered {at_least_once_delivered} of {total}"
    );
    assert!(
        at_least_once_delivered > total,
        "at-least-once is expected to re-deliver the unconfirmed page — it delivered \
         exactly {at_least_once_delivered}. If this stops duplicating, the exactly-once \
         tests above are no longer distinguishing the two modes and the comparison is \
         vacuous."
    );

    // Now the same failure under exactly-once, for the side-by-side.
    let eo_log = EventLog::new();
    let eo_sink = ScriptedSink::new(eo_log.clone())
        .idempotent()
        .failing_at(Boundary::StatePut(1));
    let eo_store = Arc::new(eo_sink.state_store());
    let eo_source1 = PagedSource::new(5, per_page);
    let _ = Pipeline::new(&eo_source1, &eo_sink)
        .with_state_store(eo_store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await;
    assert!(
        eo_log.any(|e| matches!(e, Event::StatePutFailed { .. })),
        "the exactly-once arm must hit the same state-put failure: {:?}",
        eo_log.events()
    );
    eo_sink.rearm(Boundary::Never);
    let eo_source2 = PagedSource::new(5, per_page);
    Pipeline::new(&eo_source2, &eo_sink)
        .with_state_store(eo_store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("exactly-once run 2 completes");

    assert_eq!(
        eo_log.records_written(),
        total,
        "under the identical failure, exactly-once delivered {} records where \
         at-least-once delivered {at_least_once_delivered} — it must deliver exactly {total}",
        eo_log.records_written()
    );
}

/// An idempotent sink that commits a page's token while writing one row
/// fewer than it was offered — silently, or saying so.
struct ShortSink {
    inner: ScriptedSink,
    explains: bool,
}

#[faucet_core::async_trait]
impl Sink for ShortSink {
    faucet_core::forward_sink!(inner; except write_batch_idempotent, write_batch_idempotent_reported);

    async fn write_batch_idempotent(
        &self,
        records: &[faucet_core::Value],
        scope: &str,
        token: &str,
    ) -> Result<usize, faucet_core::FaucetError> {
        self.write_batch_idempotent_reported(records, scope, token)
            .await
            .map(|r| r.accepted)
    }

    async fn write_batch_idempotent_reported(
        &self,
        records: &[faucet_core::Value],
        scope: &str,
        token: &str,
    ) -> Result<faucet_core::WriteReport, faucet_core::FaucetError> {
        let kept = &records[..records.len().saturating_sub(1)];
        let n = self
            .inner
            .write_batch_idempotent(kept, scope, token)
            .await?;
        let report = faucet_core::WriteReport::accepted(n);
        Ok(if self.explains {
            report.with_skipped(records.len() - kept.len())
        } else {
            report
        })
    }
}

#[tokio::test]
async fn an_unexplained_shortfall_fails_the_page_before_its_bookmark() {
    // #879: the idempotent write returns a count, and the page's token is
    // already committed — a shortfall the sink does not explain is a silent
    // loss, so it fails the run instead of being booked as skipped.
    let log = EventLog::new();
    let sink = ShortSink {
        inner: ScriptedSink::new(log.clone()).idempotent(),
        explains: false,
    };
    let store = Arc::new(sink.inner.state_store());
    let source = PagedSource::new(2, 3);

    let err = Pipeline::new(&source, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect_err("a silent shortfall is not a green run");
    assert!(
        matches!(
            err,
            faucet_core::FaucetError::RowsUnaccounted {
                offered: 3,
                accepted: 2
            }
        ),
        "{err:?}"
    );
    assert_eq!(
        store.stored("scripted:paged"),
        None,
        "the page's bookmark is not persisted"
    );
    assert!(
        sink.last_committed_token("scripted:paged")
            .await
            .expect("token read")
            .is_some(),
        "the sink committed the page's token; the next run resumes from it"
    );
}

#[tokio::test]
async fn a_shortfall_the_sink_reports_as_skipped_completes_the_run() {
    let log = EventLog::new();
    let sink = ShortSink {
        inner: ScriptedSink::new(log.clone()).idempotent(),
        explains: true,
    };
    let store = Arc::new(sink.inner.state_store());
    let source = PagedSource::new(2, 3);

    let result = Pipeline::new(&source, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("a declared skip is accounted for");
    assert_eq!(result.records_written, 4);
    assert!(store.stored("scripted:paged").is_some());
}

/// An idempotent sink whose first write of page 0 times out after another
/// writer (an orphaned earlier attempt) committed page 0 — with this page's
/// own token, or with a different bookmark.
struct OrphanSink {
    inner: ScriptedSink,
    orphan_token_is_ours: bool,
    fired: std::sync::atomic::AtomicBool,
}

#[faucet_core::async_trait]
impl Sink for OrphanSink {
    faucet_core::forward_sink!(inner; except write_batch_idempotent, write_batch_idempotent_reported);

    async fn write_batch_idempotent(
        &self,
        records: &[faucet_core::Value],
        scope: &str,
        token: &str,
    ) -> Result<usize, faucet_core::FaucetError> {
        if !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let orphan = if self.orphan_token_is_ours {
                token.to_string()
            } else {
                let (seq, _) = faucet_core::parse_token_parts(token).expect("token");
                faucet_core::format_token_with_bookmark(
                    seq,
                    Some(&faucet_core::json!({"elsewhere": true})),
                )
            };
            self.inner
                .write_batch_idempotent(records, scope, &orphan)
                .await?;
            return Err(faucet_core::FaucetError::Timeout {
                operation: "scripted write".into(),
                after: std::time::Duration::from_millis(1),
            });
        }
        self.inner
            .write_batch_idempotent(records, scope, token)
            .await
    }

    async fn write_batch_idempotent_reported(
        &self,
        records: &[faucet_core::Value],
        scope: &str,
        token: &str,
    ) -> Result<faucet_core::WriteReport, faucet_core::FaucetError> {
        self.write_batch_idempotent(records, scope, token)
            .await
            .map(faucet_core::WriteReport::accepted)
    }
}

async fn run_with_orphan(
    ours: bool,
) -> (
    Result<faucet_core::PipelineResult, faucet_core::FaucetError>,
    EventLog,
) {
    let log = EventLog::new();
    let sink = OrphanSink {
        inner: ScriptedSink::new(log.clone()).idempotent(),
        orphan_token_is_ours: ours,
        fired: std::sync::atomic::AtomicBool::new(false),
    };
    let store = Arc::new(sink.inner.state_store());
    let source = PagedSource::new(2, 2);
    let retry = faucet_core::resilience::RetryPolicy {
        max_attempts: 3,
        base: std::time::Duration::from_millis(1),
        max: std::time::Duration::from_millis(2),
        jitter: false,
        ..Default::default()
    };
    let result = Pipeline::new(&source, &sink)
        .with_state_store(store)
        .with_delivery(DeliveryMode::ExactlyOnce)
        .with_resilience(faucet_core::resilience::ResiliencePolicy {
            retry,
            ..Default::default()
        })
        .run()
        .await;
    (result, log)
}

#[tokio::test]
async fn a_retry_counts_an_earlier_attempts_commit_only_when_the_token_is_its_own() {
    let (result, log) = run_with_orphan(true).await;
    let result = result.expect("the earlier attempt committed this exact page");
    assert_eq!(result.records_written, 4);
    assert_eq!(log.records_written(), 4, "no page is written twice");
}

#[tokio::test]
async fn a_retry_fails_when_another_writer_committed_the_page_with_another_token() {
    let (result, log) = run_with_orphan(false).await;
    let err = result.expect_err("another writer's commit is not this page's");
    assert!(!err.is_retriable(), "{err:?}");
    assert!(
        err.to_string()
            .contains("already holds a commit at or past page 1"),
        "{err}"
    );
    assert_eq!(
        log.records_written(),
        2,
        "only the other writer's page landed"
    );
}

/// Records the sink committed through the idempotent path after `from` events.
fn idempotent_records_after(log: &EventLog, from: usize) -> usize {
    log.events()[from..]
        .iter()
        .map(|e| match e {
            Event::IdempotentWrite { records, .. } => *records,
            _ => 0,
        })
        .sum()
}

#[tokio::test]
async fn returning_to_exactly_once_after_an_at_least_once_stretch_does_not_rewind() {
    // exactly_once -> at_least_once -> exactly_once (R392). The at-least-once
    // run advanced the state past the sink's old token; the bare bookmark it
    // left must win over that token, or the source is rewound and every page
    // the at-least-once run delivered is written again.
    let log = EventLog::new();
    let sink = ScriptedSink::new(log.clone()).idempotent();
    let store = Arc::new(sink.state_store());

    let first = PagedSource::new(3, 2);
    Pipeline::new(&first, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("exactly-once run");

    let middle = PagedSource::new(5, 2);
    Pipeline::new(&middle, &sink)
        .with_state_store(store.clone())
        .run()
        .await
        .expect("at-least-once stretch");
    assert_eq!(middle.emitted_pages(), vec![3, 4]);

    let before = log.events().len();
    let last = PagedSource::new(5, 2);
    Pipeline::new(&last, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("back to exactly-once");
    assert!(
        last.emitted_pages().is_empty(),
        "the source must not be rewound to the old token: {:?}",
        last.emitted_pages()
    );
    assert_eq!(idempotent_records_after(&log, before), 0);
}

#[tokio::test]
async fn a_crash_in_the_first_exactly_once_page_after_at_least_once_replays_nothing() {
    // at_least_once -> exactly_once (R392). The state is a bare bookmark; the
    // exactly-once run rewrites it as the envelope before its first write, so
    // a crash after page 2 committed (token written, state not) re-anchors at
    // the token and writes only what follows.
    let log = EventLog::new();
    let sink = ScriptedSink::new(log.clone()).idempotent();
    let store = Arc::new(sink.state_store());

    let al = PagedSource::new(2, 3);
    Pipeline::new(&al, &sink)
        .with_state_store(store.clone())
        .run()
        .await
        .expect("at-least-once run");

    // put #0 is the conversion, put #1 the first page's bookmark: it fails
    // after the sink committed the page.
    sink.rearm(Boundary::StatePut(1));
    let crashed = PagedSource::new(4, 3);
    let run = Pipeline::new(&crashed, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await;
    assert!(run.is_err(), "the first page's state write fails");
    assert!(log.any(|e| matches!(e, Event::IdempotentWrite { .. })));

    sink.rearm(Boundary::Never);
    let before = log.events().len();
    let resumed = PagedSource::new(4, 3);
    Pipeline::new(&resumed, &sink)
        .with_state_store(store.clone())
        .with_delivery(DeliveryMode::ExactlyOnce)
        .run()
        .await
        .expect("resumed run");
    assert_eq!(
        resumed.emitted_pages(),
        vec![3],
        "re-anchored at the committed page, nothing replayed"
    );
    assert_eq!(idempotent_records_after(&log, before), 3);
}
