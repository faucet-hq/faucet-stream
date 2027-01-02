//! Source lag (#733): how far a CDC / streaming pipeline is behind its source.
//!
//! A source that has a notion of "the head" (a WAL position, a binlog end, a
//! partition high watermark) reports the distance from where it has read to
//! that head through [`Source::lag`](crate::Source::lag). The pipeline polls it
//! at page boundaries and exports `faucet_source_lag_bytes`,
//! `faucet_source_lag_events` and `faucet_source_lag_seconds`.

use metrics::{Label, gauge};
use serde::{Deserialize, Serialize};

/// Distance from the source's head, in whichever units the source can measure.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct SourceLag {
    /// Bytes of unread change log (Postgres WAL, MySQL binlog).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// Unread events / messages (Kafka offsets, SQL Server change rows).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub events: Option<u64>,
    /// Age of the oldest unread change, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seconds: Option<f64>,
}

impl SourceLag {
    /// Lag measured in bytes.
    pub fn bytes(n: u64) -> Self {
        Self {
            bytes: Some(n),
            ..Default::default()
        }
    }

    /// Lag measured in events.
    pub fn events(n: u64) -> Self {
        Self {
            events: Some(n),
            ..Default::default()
        }
    }

    /// Lag measured in seconds (negative clock skew clamps to zero).
    pub fn seconds(s: f64) -> Self {
        Self {
            seconds: Some(if s.is_finite() { s.max(0.0) } else { 0.0 }),
            ..Default::default()
        }
    }

    /// Whether no unit carries a value.
    pub fn is_empty(&self) -> bool {
        self.bytes.is_none() && self.events.is_none() && self.seconds.is_none()
    }

    /// A compact human rendering: `412 MiB`, `1,204 events`, `3m 20s`, joined.
    pub fn human(&self) -> String {
        let mut parts = Vec::new();
        if let Some(b) = self.bytes {
            parts.push(human_bytes(b));
        }
        if let Some(e) = self.events {
            parts.push(format!("{e} event{}", if e == 1 { "" } else { "s" }));
        }
        if let Some(s) = self.seconds {
            parts.push(human_seconds(s));
        }
        parts.join(" · ")
    }
}

fn human_bytes(b: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = b as f64;
    let mut i = 0;
    while v >= 1024.0 && i + 1 < UNITS.len() {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{b} B")
    } else {
        format!("{v:.0} {}", UNITS[i])
    }
}

fn human_seconds(s: f64) -> String {
    let s = s.max(0.0);
    if s < 60.0 {
        return format!("{s:.0}s");
    }
    let total = s as u64;
    let (h, m, sec) = (total / 3600, (total % 3600) / 60, total % 60);
    if h > 0 {
        format!("{h}h {m}m")
    } else {
        format!("{m}m {sec}s")
    }
}

/// The latest lag sample of one run, shared with the caller (#733). Attach
/// with [`Pipeline::with_lag_observer`](crate::Pipeline::with_lag_observer).
#[derive(Debug, Default)]
pub struct LagObserver {
    last: std::sync::Mutex<Option<SourceLag>>,
}

impl LagObserver {
    /// An observer with no sample yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Replace the latest sample.
    pub fn record(&self, lag: SourceLag) {
        if let Ok(mut g) = self.last.lock() {
            *g = Some(lag);
        }
    }

    /// The latest sample, if the source reported one.
    pub fn last(&self) -> Option<SourceLag> {
        self.last.lock().ok().and_then(|g| *g)
    }
}

/// Export one lag sample as the `faucet_source_lag_*` gauges.
pub fn record_lag_gauges(labels: &[Label], lag: &SourceLag) {
    if let Some(b) = lag.bytes {
        gauge!("faucet_source_lag_bytes", labels.to_vec()).set(b as f64);
    }
    if let Some(e) = lag.events {
        gauge!("faucet_source_lag_events", labels.to_vec()).set(e as f64);
    }
    if let Some(s) = lag.seconds {
        gauge!("faucet_source_lag_seconds", labels.to_vec()).set(s);
    }
}

/// How often the pipeline asks a source for its lag while pages flow.
pub const LAG_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(15);

/// How long one lag query may take before it is abandoned (logged once). After
/// a timeout the run stops asking for [`LAG_BACKOFF_START`] (doubling on each
/// further timeout, up to [`LAG_BACKOFF_MAX`]), so a hung query stalls at most
/// one page per backoff period.
pub const LAG_POLL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Pause after the first lag query timeout.
pub const LAG_BACKOFF_START: std::time::Duration = std::time::Duration::from_secs(300);

/// Longest pause between lag queries after repeated timeouts.
pub const LAG_BACKOFF_MAX: std::time::Duration = std::time::Duration::from_secs(3600);

/// Mark the `faucet_source_lag_*` gauges stale (`1`) or fresh (`0`).
fn record_lag_stale(labels: &[Label], stale: bool) {
    gauge!("faucet_source_lag_stale", labels.to_vec()).set(if stale { 1.0 } else { 0.0 });
}

/// Polls [`Source::lag`](crate::Source::lag) for one run: on the first page,
/// then at most every [`LAG_POLL_INTERVAL`], and once more when the run ends.
/// A failing query is logged once and never fails the run; a slow one (over
/// [`LAG_POLL_TIMEOUT`]) is abandoned and polling pauses with an exponential
/// backoff, since every poll waits on the page path. While paused the
/// `faucet_source_lag_stale` gauge reads `1`, so the frozen lag gauges are
/// not mistaken for a current value.
pub(crate) struct LagPoller<'a> {
    source: &'a dyn crate::Source,
    labels: Vec<Label>,
    observer: Option<std::sync::Arc<LagObserver>>,
    interval: std::time::Duration,
    timeout: std::time::Duration,
    last_poll: std::sync::Mutex<Option<std::time::Instant>>,
    warned: std::sync::atomic::AtomicBool,
    /// A lag was recorded at least once: only then can a later failure or
    /// empty answer leave the gauges stale.
    reported: std::sync::atomic::AtomicBool,
    /// After a timeout: no poll before this instant, and the next pause.
    backoff: std::sync::Mutex<(Option<std::time::Instant>, std::time::Duration)>,
    backoff_max: std::time::Duration,
}

impl<'a> LagPoller<'a> {
    pub(crate) fn new(
        source: &'a dyn crate::Source,
        pipeline: &str,
        row: &str,
        observer: Option<std::sync::Arc<LagObserver>>,
    ) -> Self {
        use metrics::SharedString;
        Self {
            labels: vec![
                Label::new("pipeline", SharedString::from(pipeline.to_string())),
                Label::new("row", SharedString::from(row.to_string())),
                Label::new(
                    "connector",
                    SharedString::from(source.connector_name().to_string()),
                ),
            ],
            source,
            observer,
            interval: LAG_POLL_INTERVAL,
            timeout: LAG_POLL_TIMEOUT,
            last_poll: std::sync::Mutex::new(None),
            warned: std::sync::atomic::AtomicBool::new(false),
            reported: std::sync::atomic::AtomicBool::new(false),
            backoff: std::sync::Mutex::new((None, LAG_BACKOFF_START)),
            backoff_max: LAG_BACKOFF_MAX,
        }
    }

    #[cfg(test)]
    fn with_backoff(self, start: std::time::Duration, max: std::time::Duration) -> Self {
        if let Ok(mut b) = self.backoff.lock() {
            b.1 = start;
        }
        Self {
            backoff_max: max,
            ..self
        }
    }

    fn paused(&self, now: std::time::Instant) -> bool {
        self.backoff
            .lock()
            .map(|b| b.0.is_some_and(|until| now < until))
            .unwrap_or(false)
    }

    #[cfg(test)]
    fn with_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = timeout;
        self
    }

    #[cfg(test)]
    fn with_interval(mut self, interval: std::time::Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Poll unless the last poll was under the interval ago (`force` skips
    /// the throttle).
    pub(crate) async fn poll(&self, force: bool) {
        let now = std::time::Instant::now();
        if self.paused(now) {
            return;
        }
        {
            let Ok(mut last) = self.last_poll.lock() else {
                return;
            };
            if !force && last.is_some_and(|t| now.duration_since(t) < self.interval) {
                return;
            }
            *last = Some(now);
        }
        let result = match tokio::time::timeout(self.timeout, self.source.lag()).await {
            Ok(r) => r,
            Err(_) => {
                let pause = match self.backoff.lock() {
                    Ok(mut b) => {
                        let pause = b.1;
                        b.0 = Some(std::time::Instant::now() + pause);
                        b.1 = (pause * 2).min(self.backoff_max);
                        pause
                    }
                    Err(_) => self.backoff_max,
                };
                record_lag_stale(&self.labels, true);
                Err(crate::FaucetError::Source(format!(
                    "lag query did not answer within {:?}; not polled again for {pause:?}",
                    self.timeout
                )))
            }
        };
        match result {
            Ok(Some(lag)) if !lag.is_empty() => {
                record_lag_gauges(&self.labels, &lag);
                record_lag_stale(&self.labels, false);
                self.reported
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                if let Some(o) = &self.observer {
                    o.record(lag);
                }
            }
            Ok(_) => {
                // No lag now: what was reported before is no longer current.
                if self.reported.load(std::sync::atomic::Ordering::Relaxed) {
                    record_lag_stale(&self.labels, true);
                }
            }
            Err(e) => {
                record_lag_stale(&self.labels, true);
                if !self.warned.swap(true, std::sync::atomic::Ordering::Relaxed) {
                    tracing::warn!(
                        connector = self.source.connector_name(),
                        error = %e,
                        "source lag query failed; lag may not be reported for this run (logged once)"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constructors_and_rendering() {
        assert_eq!(SourceLag::bytes(10).bytes, Some(10));
        assert_eq!(SourceLag::events(3).events, Some(3));
        assert_eq!(SourceLag::seconds(-4.0).seconds, Some(0.0));
        assert_eq!(SourceLag::seconds(f64::NAN).seconds, Some(0.0));
        assert!(SourceLag::default().is_empty());
        assert!(!SourceLag::bytes(0).is_empty());
        assert_eq!(SourceLag::bytes(512).human(), "512 B");
        assert_eq!(SourceLag::bytes(412 * 1024 * 1024).human(), "412 MiB");
        assert_eq!(SourceLag::events(1).human(), "1 event");
        assert_eq!(SourceLag::events(5).human(), "5 events");
        assert_eq!(SourceLag::seconds(42.0).human(), "42s");
        assert_eq!(SourceLag::seconds(200.0).human(), "3m 20s");
        assert_eq!(SourceLag::seconds(7300.0).human(), "2h 1m");
        let both = SourceLag {
            bytes: Some(2048),
            seconds: Some(5.0),
            events: None,
        };
        assert_eq!(both.human(), "2 KiB · 5s");
    }

    struct LagSource {
        calls: std::sync::atomic::AtomicUsize,
        result: Result<Option<SourceLag>, ()>,
    }

    #[async_trait::async_trait]
    impl crate::Source for LagSource {
        async fn fetch_with_context(
            &self,
            _: &std::collections::HashMap<String, serde_json::Value>,
        ) -> Result<Vec<serde_json::Value>, crate::FaucetError> {
            Ok(Vec::new())
        }
        async fn lag(&self) -> Result<Option<SourceLag>, crate::FaucetError> {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.result
                .map_err(|_| crate::FaucetError::Source("lag query failed".into()))
        }
    }

    fn lag_source(result: Result<Option<SourceLag>, ()>) -> LagSource {
        LagSource {
            calls: std::sync::atomic::AtomicUsize::new(0),
            result,
        }
    }

    #[tokio::test]
    async fn poller_throttles_records_and_forces() {
        let src = lag_source(Ok(Some(SourceLag::bytes(7))));
        let obs = std::sync::Arc::new(LagObserver::new());
        assert_eq!(obs.last(), None);
        let p = LagPoller::new(&src, "p", "r", Some(std::sync::Arc::clone(&obs)))
            .with_interval(std::time::Duration::from_secs(3600));
        p.poll(false).await;
        p.poll(false).await;
        assert_eq!(src.calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        p.poll(true).await;
        assert_eq!(src.calls.load(std::sync::atomic::Ordering::Relaxed), 2);
        assert_eq!(obs.last(), Some(SourceLag::bytes(7)));
    }

    #[tokio::test]
    async fn poller_ignores_empty_and_failing_lag() {
        let obs = std::sync::Arc::new(LagObserver::new());
        let empty = lag_source(Ok(Some(SourceLag::default())));
        LagPoller::new(&empty, "p", "r", Some(std::sync::Arc::clone(&obs)))
            .poll(true)
            .await;
        let none = lag_source(Ok(None));
        LagPoller::new(&none, "p", "r", Some(std::sync::Arc::clone(&obs)))
            .poll(true)
            .await;
        let failing = lag_source(Err(()));
        let p = LagPoller::new(&failing, "p", "r", Some(std::sync::Arc::clone(&obs)));
        p.poll(true).await;
        p.poll(true).await;
        assert_eq!(failing.calls.load(std::sync::atomic::Ordering::Relaxed), 2);
        assert_eq!(obs.last(), None);
        LagPoller::new(&none, "p", "r", None).poll(true).await;
        use crate::Source;
        assert!(
            none.fetch_with_context(&Default::default())
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// G-CORE-A-L6: only a poller that reported a lag can leave it stale.
    #[tokio::test]
    async fn the_poller_remembers_that_it_reported() {
        use std::sync::atomic::Ordering::Relaxed;
        let none = lag_source(Ok(None));
        let p = LagPoller::new(&none, "p", "r", None);
        p.poll(true).await;
        assert!(!p.reported.load(Relaxed));
        let failing = lag_source(Err(()));
        let p = LagPoller::new(&failing, "p", "r", None);
        p.poll(true).await;
        assert!(!p.reported.load(Relaxed));
        let some = lag_source(Ok(Some(SourceLag::events(2))));
        let p = LagPoller::new(&some, "p", "r", None);
        p.poll(true).await;
        assert!(p.reported.load(Relaxed));
    }

    #[test]
    fn gauges_record_without_a_recorder() {
        record_lag_gauges(
            &[],
            &SourceLag {
                bytes: Some(1),
                events: Some(2),
                seconds: Some(3.0),
            },
        );
        record_lag_gauges(&[], &SourceLag::default());
    }

    #[tokio::test]
    async fn a_hung_lag_query_is_abandoned() {
        struct Hangs;
        #[async_trait::async_trait]
        impl crate::Source for Hangs {
            async fn fetch_with_context(
                &self,
                _: &std::collections::HashMap<String, serde_json::Value>,
            ) -> Result<Vec<serde_json::Value>, crate::FaucetError> {
                Ok(Vec::new())
            }
            async fn lag(&self) -> Result<Option<SourceLag>, crate::FaucetError> {
                std::future::pending().await
            }
        }
        let obs = std::sync::Arc::new(LagObserver::new());
        let p = LagPoller::new(&Hangs, "p", "r", Some(std::sync::Arc::clone(&obs)))
            .with_timeout(std::time::Duration::from_millis(20));
        tokio::time::timeout(std::time::Duration::from_secs(5), p.poll(true))
            .await
            .expect("poll must return after its timeout");
        assert!(p.warned.load(std::sync::atomic::Ordering::Relaxed));
        // Once a query has hung, later polls (periodic or forced) return at
        // once instead of holding another page for the whole timeout.
        let p = p.with_timeout(std::time::Duration::from_secs(3600));
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            p.poll(true).await;
            p.poll(false).await;
        })
        .await
        .expect("a poller that gave up never waits again");
        assert_eq!(obs.last(), None);
        assert!(p.paused(std::time::Instant::now()));
        use crate::Source;
        assert!(
            Hangs
                .fetch_with_context(&Default::default())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn polling_resumes_after_the_backoff() {
        struct SlowOnce(std::sync::atomic::AtomicUsize);
        #[async_trait::async_trait]
        impl crate::Source for SlowOnce {
            async fn fetch_with_context(
                &self,
                _: &std::collections::HashMap<String, serde_json::Value>,
            ) -> Result<Vec<serde_json::Value>, crate::FaucetError> {
                Ok(Vec::new())
            }
            async fn lag(&self) -> Result<Option<SourceLag>, crate::FaucetError> {
                if self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
                    std::future::pending::<()>().await;
                }
                Ok(Some(SourceLag::seconds(9.0)))
            }
        }
        let src = SlowOnce(std::sync::atomic::AtomicUsize::new(0));
        let obs = std::sync::Arc::new(LagObserver::new());
        let p = LagPoller::new(&src, "p", "r", Some(std::sync::Arc::clone(&obs)))
            .with_timeout(std::time::Duration::from_millis(20))
            .with_interval(std::time::Duration::ZERO)
            .with_backoff(
                std::time::Duration::from_millis(50),
                std::time::Duration::from_millis(80),
            );
        p.poll(true).await;
        assert!(p.paused(std::time::Instant::now()));
        p.poll(true).await;
        assert_eq!(
            src.0.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "paused"
        );
        assert_eq!(
            p.backoff.lock().unwrap().1,
            std::time::Duration::from_millis(80),
            "the next pause doubles, capped at the maximum"
        );
        #[allow(clippy::disallowed_methods)] // a test waits out a real backoff
        tokio::time::sleep(std::time::Duration::from_millis(70)).await;
        p.poll(true).await;
        assert_eq!(obs.last(), Some(SourceLag::seconds(9.0)), "polling resumed");
    }
}
