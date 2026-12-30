//! Background delivery of notifications.
//!
//! A run hands its events to [`dispatch`] and moves on: delivery happens on a
//! task, so a slow or dead channel never holds a run (or its serve slot).
//! Batches of one lane — a tenant's pipeline row, the incident key — are
//! delivered in the order they were dispatched, so a failure trigger always
//! precedes the success that resolves it. The queue is bounded per lane and in
//! total, each batch has a deadline, and [`flush`] waits for what is pending
//! (a short-lived process calls it before exiting).

use super::event::NotifyEvent;
use super::{Notifier, metrics};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, oneshot};
use tracing::Instrument;

/// Batches queued or being delivered, in total.
pub const MAX_PENDING_BATCHES: usize = 1024;
/// Batches queued or being delivered on one lane: a broken channel on one
/// frequently-run row cannot take the whole queue.
pub const MAX_LANE_BATCHES: usize = 16;
/// The delivery budget of one batch, counted from when its own delivery
/// starts (not from dispatch: a batch first waits for its lane predecessor);
/// events left after it are dropped. A lane holds at most `MAX_LANE_BATCHES`
/// batches, so the last one waits at most that many budgets.
pub const BATCH_DEADLINE: Duration = Duration::from_secs(120);
/// How long a process waits for pending notifications at exit.
pub const FLUSH_TIMEOUT: Duration = Duration::from_secs(30);
/// How long it waits after an interrupt (Ctrl-C).
pub const INTERRUPTED_FLUSH_TIMEOUT: Duration = Duration::from_secs(3);

/// The ordering key of a batch: `(tenant, pipeline, row)`.
pub type Lane = (Option<String>, String, String);

#[derive(Default)]
struct LaneState {
    /// Resolves when the newest batch of the lane is done.
    tail: Option<oneshot::Receiver<()>>,
    /// Batches of the lane queued or being delivered.
    queued: usize,
}

struct Queue {
    /// Batches queued or being delivered, in total, before new ones are refused.
    max_pending: usize,
    lanes: Mutex<HashMap<Lane, LaneState>>,
    /// Batches queued or being delivered. Written only with `lanes` held, so
    /// the gauge publishes the value of the last update (#1168 R504).
    pending: AtomicUsize,
    /// Events in those batches, for the exit warning (R503).
    pending_events: AtomicUsize,
    idle: Notify,
}

impl Queue {
    fn new(max_pending: usize) -> Self {
        Queue {
            max_pending,
            lanes: Mutex::new(HashMap::new()),
            pending: AtomicUsize::new(0),
            pending_events: AtomicUsize::new(0),
            idle: Notify::new(),
        }
    }
}

static QUEUE: LazyLock<Queue> = LazyLock::new(|| Queue::new(MAX_PENDING_BATCHES));

/// Deliver `events` through `notifier` on a background task, after every
/// earlier batch of `lane`. Returns `false` (and counts the drop) when the
/// lane or the whole queue is full. Must be called inside a Tokio runtime.
pub fn dispatch(notifier: &Arc<Notifier>, lane: Lane, events: Vec<NotifyEvent>) -> bool {
    dispatch_with(notifier, lane, events, BATCH_DEADLINE)
}

fn dispatch_with(
    notifier: &Arc<Notifier>,
    lane: Lane,
    events: Vec<NotifyEvent>,
    deadline: Duration,
) -> bool {
    dispatch_in(&QUEUE, notifier, lane, events, deadline)
}

fn dispatch_in(
    q: &'static Queue,
    notifier: &Arc<Notifier>,
    lane: Lane,
    events: Vec<NotifyEvent>,
    deadline: Duration,
) -> bool {
    if events.is_empty() {
        return true;
    }
    let event_count = events.len();
    let (done, prev) = {
        let mut lanes = q.lanes.lock().unwrap_or_else(|e| e.into_inner());
        // Admission first: a lane entry exists only while it holds an admitted
        // batch, so a rejected dispatch leaves nothing behind (R87).
        let queued = lanes.get(&lane).map_or(0, |s| s.queued);
        let lane_full = queued >= MAX_LANE_BATCHES;
        if lane_full || q.pending.load(Ordering::SeqCst) >= q.max_pending {
            drop(lanes);
            metrics::record_dropped_n("*", "queue_full", event_count);
            tracing::warn!(
                pipeline = %lane.1,
                row = %lane.2,
                events = event_count,
                reason = if lane_full { "lane" } else { "global" },
                "notification queue is full; dropping this run's notifications"
            );
            return false;
        }
        let state = lanes.entry(lane.clone()).or_default();
        state.queued += 1;
        let (tx, rx) = oneshot::channel();
        let prev = state.tail.replace(rx);
        let now = q.pending.fetch_add(1, Ordering::SeqCst) + 1;
        q.pending_events.fetch_add(event_count, Ordering::SeqCst);
        metrics::set_pending(now);
        (tx, prev)
    };
    let notifier = Arc::clone(notifier);
    let release = Finish {
        q,
        lane,
        events: event_count,
    };
    let task = async move {
        let _release = release;
        // Strictly ordered: a batch never stops waiting for its predecessor,
        // because releasing the chain early would let a later success resolve
        // overtake a failure trigger still in flight. Its delivery budget
        // starts when its own delivery starts (R503).
        if let Some(prev) = prev {
            let _ = prev.await;
        }
        deliver(&notifier, events, deadline).await;
        drop(done);
    };
    tokio::spawn(faucet_core::http::inherit_reference_policy(task).in_current_span());
    true
}

async fn deliver(notifier: &Notifier, events: Vec<NotifyEvent>, deadline: Duration) {
    let until = tokio::time::Instant::now() + deadline;
    let mut events = events.into_iter();
    while let Some(event) = events.next() {
        if tokio::time::timeout_at(until, notifier.emit(event))
            .await
            .is_err()
        {
            let left = 1 + events.len();
            metrics::record_dropped_n("*", "deadline", left);
            tracing::warn!(
                events = left,
                "notification batch passed its delivery deadline; dropping the rest"
            );
            return;
        }
    }
}

/// Releases a batch's lane and queue slot when its task ends, panics or is
/// dropped.
struct Finish {
    q: &'static Queue,
    lane: Lane,
    events: usize,
}

impl Drop for Finish {
    fn drop(&mut self) {
        finish(self.q, &self.lane, self.events);
    }
}

fn finish(q: &Queue, lane: &Lane, events: usize) {
    {
        let mut lanes = q.lanes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(state) = lanes.get_mut(lane) {
            state.queued = state.queued.saturating_sub(1);
            if state.queued == 0 {
                lanes.remove(lane);
            }
        }
        // Counter and gauge move inside the lock, so the last gauge write is
        // always the last update (R504).
        let left = q.pending.fetch_sub(1, Ordering::SeqCst).saturating_sub(1);
        let _ = q
            .pending_events
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                Some(v.saturating_sub(events))
            });
        metrics::set_pending(left);
    }
    q.idle.notify_waiters();
}

/// Batches queued or being delivered.
pub fn pending() -> usize {
    QUEUE.pending.load(Ordering::SeqCst)
}

/// Events in the batches queued or being delivered.
pub fn pending_events() -> usize {
    QUEUE.pending_events.load(Ordering::SeqCst)
}

/// Wait until every pending batch is delivered, at most `timeout`. Returns
/// the number still pending (and logs a warning) when the time runs out.
pub async fn flush(timeout: Duration) -> usize {
    flush_in(&QUEUE, timeout).await
}

async fn flush_in(q: &Queue, timeout: Duration) -> usize {
    let until = tokio::time::Instant::now() + timeout;
    loop {
        let idle = q.idle.notified();
        let left = q.pending.load(Ordering::SeqCst);
        if left == 0 {
            return 0;
        }
        if tokio::time::timeout_at(until, idle).await.is_err() {
            let left = q.pending.load(Ordering::SeqCst);
            if left > 0 {
                let events = q.pending_events.load(Ordering::SeqCst);
                tracing::warn!(
                    batches = left,
                    events,
                    "exiting with {events} notification(s) in {left} batch(es) still being delivered; they are dropped"
                );
            }
            return left;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::notify::{ChannelSpec, NotificationSpec, WebhookConfig};
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    async fn webhook_notifier(server: &MockServer) -> Arc<Notifier> {
        let spec: NotificationSpec = serde_json::from_value(serde_json::json!({
            "name": "hook",
            "on": ["run_failure", "run_success"],
            "channel": {"type": "webhook", "config": {"url": format!("{}/hook", server.uri())}}
        }))
        .unwrap();
        assert!(matches!(
            spec.channel,
            ChannelSpec::Webhook(WebhookConfig { .. })
        ));
        Notifier::from_specs(&[spec]).unwrap().unwrap()
    }

    fn lane(row: &str) -> Lane {
        (None, "queue-test".into(), row.into())
    }

    fn events(server_row: &str, n: usize) -> Vec<NotifyEvent> {
        (0..n)
            .map(|i| {
                NotifyEvent::run_failure("queue-test", server_row, "sink", format!("boom {i}"))
            })
            .collect()
    }

    #[tokio::test]
    async fn batches_of_one_lane_arrive_in_dispatch_order() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(200)))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        assert!(dispatch(
            &notifier,
            lane("ordered"),
            vec![NotifyEvent::run_failure(
                "queue-test",
                "ordered",
                "sink",
                "first"
            )]
        ));
        assert!(dispatch(
            &notifier,
            lane("ordered"),
            vec![NotifyEvent::run_success("queue-test", "ordered", 1)]
        ));
        assert_eq!(flush(Duration::from_secs(10)).await, 0);
        let got: Vec<String> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| {
                serde_json::from_slice::<serde_json::Value>(&r.body).unwrap()["event"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string()
            })
            .collect();
        assert_eq!(got, ["run_failure", "run_success"]);
    }

    #[tokio::test]
    async fn dispatch_returns_before_delivery_and_flush_waits_for_it() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(300)))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        let started = std::time::Instant::now();
        assert!(dispatch(&notifier, lane("bg"), events("bg", 1)));
        assert!(started.elapsed() < Duration::from_millis(200));
        assert_eq!(flush(Duration::from_secs(10)).await, 0);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_full_lane_drops_new_batches() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(500)))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        let accepted = (0..MAX_LANE_BATCHES + 3)
            .filter(|_| dispatch(&notifier, lane("full"), events("full", 1)))
            .count();
        assert_eq!(accepted, MAX_LANE_BATCHES);
        assert!(dispatch(&notifier, lane("other"), events("other", 1)));
        flush(Duration::from_secs(30)).await;
    }

    #[tokio::test]
    async fn a_batch_past_its_deadline_drops_the_rest() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(400)))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        assert!(dispatch_with(
            &notifier,
            lane("deadline"),
            events("deadline", 3),
            Duration::from_millis(100)
        ));
        assert_eq!(flush(Duration::from_secs(10)).await, 0);
        assert!(server.received_requests().await.unwrap().len() <= 1);
    }

    fn lane_is_free(l: &Lane) -> bool {
        !QUEUE
            .lanes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(l)
    }

    #[tokio::test]
    async fn a_batch_task_that_panics_frees_its_lane() {
        let l = lane("panics");
        QUEUE
            .lanes
            .lock()
            .unwrap()
            .entry(l.clone())
            .or_default()
            .queued += 1;
        QUEUE.pending.fetch_add(1, Ordering::SeqCst);
        let release = Finish {
            q: &QUEUE,
            lane: l.clone(),
            events: 0,
        };
        let joined = tokio::spawn(async move {
            let _release = release;
            panic!("delivery failed");
        })
        .await;
        assert!(joined.is_err());
        assert!(lane_is_free(&l));
    }

    #[test]
    #[allow(clippy::disallowed_methods)] // lets the batch task start before the runtime goes
    fn a_batch_dropped_with_its_runtime_frees_its_lane() {
        let host = tokio::runtime::Runtime::new().unwrap();
        let (server, notifier) = host.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
                .mount(&server)
                .await;
            let notifier = webhook_notifier(&server).await;
            (server, notifier)
        });
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            assert!(dispatch(&notifier, lane("dropped"), events("dropped", 1)));
            tokio::time::sleep(Duration::from_millis(50)).await;
        });
        assert!(!lane_is_free(&lane("dropped")));
        drop(rt);
        assert!(lane_is_free(&lane("dropped")));
        host.block_on(async move { drop(server) });
    }

    #[tokio::test]
    async fn flush_gives_up_after_its_timeout() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(2)))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        assert!(dispatch(&notifier, lane("slow"), events("slow", 1)));
        assert!(flush(Duration::from_millis(50)).await >= 1);
        flush(Duration::from_secs(10)).await;
    }

    // ── #1168 R87, R499, R503, R504, R505 ────────────────────────────────

    fn private_queue(max_pending: usize) -> &'static Queue {
        Box::leak(Box::new(Queue::new(max_pending)))
    }

    fn lane_stored(q: &Queue, l: &Lane) -> bool {
        q.lanes.lock().unwrap().contains_key(l)
    }

    fn dispatch_to(
        q: &'static Queue,
        notifier: &Arc<Notifier>,
        row: &str,
        events: Vec<NotifyEvent>,
    ) -> bool {
        dispatch_in(q, notifier, lane(row), events, BATCH_DEADLINE)
    }

    fn counter_total(
        snapshotter: &metrics_util::debugging::Snapshotter,
        name: &str,
        reason: Option<&str>,
    ) -> u64 {
        use metrics_util::debugging::DebugValue;
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(k, ..)| k.key().name() == name)
            .filter(|(k, ..)| {
                reason.is_none_or(|r| {
                    k.key()
                        .labels()
                        .any(|l| l.key() == "reason" && l.value() == r)
                })
            })
            .map(|(_, _, _, v)| match v {
                DebugValue::Counter(c) => c,
                _ => 0,
            })
            .sum()
    }

    /// R87: a rejected dispatch leaves no lane behind.
    #[tokio::test]
    async fn rejected_batches_leave_no_lane_entries() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(400)))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        let q = private_queue(2);
        assert!(dispatch_to(q, &notifier, "a", events("a", 1)));
        assert!(dispatch_to(q, &notifier, "b", events("b", 1)));
        for i in 0..100 {
            let row = format!("rejected-{i}");
            assert!(!dispatch_to(q, &notifier, &row, events(&row, 1)));
            assert!(!lane_stored(q, &lane(&row)));
        }
        assert_eq!(q.lanes.lock().unwrap().len(), 2);
        assert_eq!(flush_in(q, Duration::from_secs(10)).await, 0);
        assert_eq!(q.lanes.lock().unwrap().len(), 0);
        assert_eq!(q.pending.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_lane_limit_rejection_leaves_exactly_its_own_entry() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(100)))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        let q = private_queue(MAX_PENDING_BATCHES);
        let accepted = (0..MAX_LANE_BATCHES + 2)
            .filter(|_| dispatch_to(q, &notifier, "only", events("only", 1)))
            .count();
        assert_eq!(accepted, MAX_LANE_BATCHES);
        assert_eq!(q.lanes.lock().unwrap().len(), 1);
        assert_eq!(flush_in(q, Duration::from_secs(30)).await, 0);
        assert_eq!(q.lanes.lock().unwrap().len(), 0);
    }

    /// R499: a delivery cut off at the batch deadline must not suppress the
    /// next identical event.
    #[tokio::test]
    async fn a_delivery_dropped_at_the_deadline_does_not_coalesce_the_next_event() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
            .mount(&server)
            .await;
        let spec: NotificationSpec = serde_json::from_value(serde_json::json!({
            "name": "hook",
            "on": ["run_failure"],
            "dedupe_window_secs": 60,
            "channel": {"type": "webhook", "config": {"url": format!("{}/hook", server.uri())}}
        }))
        .unwrap();
        let notifier = Notifier::from_specs(&[spec]).unwrap().unwrap();
        let q = private_queue(MAX_PENDING_BATCHES);
        let event = || NotifyEvent::run_failure("queue-test", "coalesce", "sink", "boom");
        assert!(dispatch_in(
            q,
            &notifier,
            lane("coalesce"),
            vec![event()],
            Duration::from_millis(100)
        ));
        assert_eq!(flush_in(q, Duration::from_secs(10)).await, 0);
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        assert!(dispatch_to(q, &notifier, "coalesce", vec![event()]));
        assert_eq!(flush_in(q, Duration::from_secs(10)).await, 0);
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            1,
            "the identical event after the abandoned one is delivered"
        );
    }

    /// R503: batches behind a slow predecessor are delivered, in order, each
    /// under its own fresh budget.
    #[tokio::test]
    async fn waiting_batches_are_delivered_in_order_under_a_fresh_budget() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(300)))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        let q = private_queue(MAX_PENDING_BATCHES);
        let started = std::time::Instant::now();
        // Each delivery takes 300 ms and the budget is 500 ms: counted from
        // dispatch, B and C would be cut off; counted from their own start
        // they are delivered.
        for msg in ["first", "second", "third"] {
            assert!(dispatch_in(
                q,
                &notifier,
                lane("chain"),
                vec![NotifyEvent::run_failure("queue-test", "chain", "sink", msg)],
                Duration::from_millis(500)
            ));
        }
        assert_eq!(q.pending_events.load(Ordering::SeqCst), 3);
        assert_eq!(flush_in(q, Duration::from_secs(10)).await, 0);
        assert!(started.elapsed() >= Duration::from_millis(850));
        let got: Vec<String> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| {
                serde_json::from_slice::<serde_json::Value>(&r.body).unwrap()["message"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string()
            })
            .collect();
        assert_eq!(got.len(), 3, "{got:?}");
        assert!(got[0].contains("first") && got[1].contains("second") && got[2].contains("third"));
        assert_eq!(q.pending_events.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn flush_reports_events_still_pending() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(2)))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        let q = private_queue(MAX_PENDING_BATCHES);
        assert!(dispatch_to(q, &notifier, "a", events("a", 2)));
        assert!(dispatch_to(q, &notifier, "b", events("b", 1)));
        assert_eq!(flush_in(q, Duration::from_millis(50)).await, 2);
        assert_eq!(q.pending_events.load(Ordering::SeqCst), 3);
        assert_eq!(flush_in(q, Duration::from_secs(20)).await, 0);
    }

    /// R504: the gauge's last write is the last update.
    #[tokio::test(flavor = "current_thread")]
    async fn the_pending_gauge_is_zero_after_a_drain() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _local = ::metrics::set_default_local_recorder(&recorder);
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        for _ in 0..10 {
            let q = private_queue(MAX_PENDING_BATCHES);
            for i in 0..200 {
                let row = format!("lane-{}", i % 20);
                assert!(dispatch_to(q, &notifier, &row, events(&row, 1)));
            }
            assert_eq!(flush_in(q, Duration::from_secs(60)).await, 0);
            let gauge = snapshotter
                .snapshot()
                .into_vec()
                .into_iter()
                .find(|(k, ..)| k.key().name() == "faucet_notifications_pending")
                .map(|(_, _, _, v)| match v {
                    DebugValue::Gauge(g) => g.into_inner(),
                    _ => f64::NAN,
                })
                .unwrap();
            assert_eq!(gauge, 0.0);
        }
    }

    /// R505: a full queue counts the events it refused, not the batches.
    #[tokio::test(flavor = "current_thread")]
    async fn queue_full_counts_events() {
        use metrics_util::debugging::DebuggingRecorder;
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _local = ::metrics::set_default_local_recorder(&recorder);
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(300)))
            .mount(&server)
            .await;
        let notifier = webhook_notifier(&server).await;
        let q = private_queue(1);
        assert!(dispatch_to(q, &notifier, "held", events("held", 1)));
        assert!(!dispatch_to(q, &notifier, "refused", events("refused", 3)));
        assert_eq!(
            counter_total(
                &snapshotter,
                "faucet_notifications_dropped_total",
                Some("queue_full")
            ),
            3
        );
        assert_eq!(flush_in(q, Duration::from_secs(10)).await, 0);
    }
}
