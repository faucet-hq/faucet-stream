//! The notifier: match events to rules, coalesce, deliver, and correlate
//! PagerDuty resolves (#280).
//!
//! A [`Notifier`] is built once per process (`from_specs`) and shared via
//! `Arc`. It holds the compiled rules, a reqwest client, and two pieces of
//! in-process state: a leading-edge coalesce map and the set of PagerDuty
//! incidents it opened. A `run_success` sends a `resolve` on its incident key
//! through every PagerDuty rule that could have opened one, whether or not
//! this process saw the failure (PagerDuty ignores a resolve with nothing
//! open), so one-shot runs and serve close incidents too.
//!
//! **`emit` never fails or blocks the pipeline.** Every delivery is bounded by
//! a per-attempt timeout and a small retry; a channel outage is logged, counted
//! (`faucet_notifications_dropped_total`), and swallowed.

use super::channels::{self, Class, SendError};
use super::event::NotifyEvent;
use super::metrics;
use super::render::PdAction;
use super::spec::{ChannelSpec, EventKind, NotificationSpec, validate_all};
use crate::error::CliResult;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Per-attempt delivery timeout.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
/// Total attempts per delivery (1 try + retries).
const MAX_ATTEMPTS: u32 = 2;
/// Fixed backoff between delivery attempts.
const RETRY_BACKOFF: Duration = Duration::from_millis(250);
/// The coalesce map is pruned of expired entries once it holds this many.
const DEDUPE_PRUNE_AT: usize = 1024;

/// A compiled, ready-to-fire set of notification rules.
pub struct Notifier {
    rules: Vec<NotificationSpec>,
    client: faucet_core::http::Client,
    timeout: Duration,
    /// (rule.name + dedupe_key) → last leading-edge send instant and the
    /// rule's window (so pruning needs no global window).
    dedupe: Mutex<HashMap<String, (Instant, Duration)>>,
    /// (rule.name + incident_key) → the PagerDuty `dedup_key`s triggered for
    /// that (pipeline, row) and not yet resolved.
    incidents: Mutex<HashMap<String, HashSet<String>>>,
}

/// The coalesce decision for one (rule, event).
enum Coalesce<'a> {
    /// An identical event fired within the rule's window: drop this one.
    Coalesced,
    /// Deliver it. Holds the window reservation, when the rule has one.
    Open(Option<Reservation<'a>>),
}

/// A leading-edge coalesce reservation. It is kept only when its delivery
/// succeeded ([`Self::commit`]); an error, a panic or a dropped future (a
/// batch deadline) releases it, so an identical later event is not suppressed
/// by a delivery that never happened (#1168 R499).
struct Reservation<'a> {
    notifier: &'a Notifier,
    key: String,
    at: Instant,
    committed: bool,
}

impl Reservation<'_> {
    /// Keep the reservation: the delivery succeeded. Idempotent.
    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let mut map = self
            .notifier
            .dedupe
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // Only our own entry: a newer successful reservation stays.
        if map.get(&self.key).is_some_and(|(at, _)| *at == self.at) {
            map.remove(&self.key);
        }
    }
}

impl Notifier {
    /// Build a notifier from the config `notifications:` list. Returns `Ok(None)`
    /// when the list is empty (no overhead / no client). Validates the rules
    /// fail-fast (duplicate names, empty channel fields).
    pub fn from_specs(specs: &[NotificationSpec]) -> CliResult<Option<Arc<Notifier>>> {
        Self::build(
            specs,
            DEFAULT_TIMEOUT,
            faucet_core::http::current_reference_policy(),
        )
    }

    /// [`Self::from_specs`] whose requests, redirect hops and DNS answers are
    /// held to `policy` wherever the notifier is used. A notifier outlives the
    /// run scope it is built in (it delivers from a background queue, on a
    /// peer, or for a tenant outside any run), so the policy is carried by the
    /// client itself rather than read from the task.
    pub fn from_specs_under(
        specs: &[NotificationSpec],
        policy: Option<Arc<faucet_core::resolve::ReferencePolicy>>,
    ) -> CliResult<Option<Arc<Notifier>>> {
        Self::build(specs, DEFAULT_TIMEOUT, policy)
    }

    /// [`Self::from_specs`] with a chosen per-attempt timeout (tests).
    #[cfg(test)]
    pub fn with_timeout(
        specs: &[NotificationSpec],
        timeout: Duration,
    ) -> CliResult<Option<Arc<Notifier>>> {
        Self::build(specs, timeout, None)
    }

    fn build(
        specs: &[NotificationSpec],
        timeout: Duration,
        policy: Option<Arc<faucet_core::resolve::ReferencePolicy>>,
    ) -> CliResult<Option<Arc<Notifier>>> {
        if specs.is_empty() {
            return Ok(None);
        }
        validate_all(specs)?;
        let mut builder = faucet_core::http::Client::builder()
            // A generous ceiling; the per-attempt `timeout` below is the real
            // bound. Never let a hung notifier wedge the process on drop.
            .timeout(timeout * MAX_ATTEMPTS + Duration::from_secs(5));
        if let Some(p) = policy {
            builder = builder.reference_policy(p);
        }
        let client = builder
            .build()
            .map_err(|e| crate::error::CliError::Internal(format!("notify http client: {e}")))?;
        Ok(Some(Arc::new(Notifier {
            rules: specs.to_vec(),
            client,
            timeout,
            dedupe: Mutex::new(HashMap::new()),
            incidents: Mutex::new(HashMap::new()),
        })))
    }

    /// Fire an event at every matching rule. Infallible.
    pub async fn emit(&self, event: NotifyEvent) {
        let _ = self.emit_report(event).await;
    }

    /// [`Self::emit`], returning what happened per rule (deliveries, resolves,
    /// coalesced drops). Still infallible: a failed delivery is an outcome.
    pub async fn emit_report(&self, event: NotifyEvent) -> Vec<DeliveryOutcome> {
        let mut out = Vec::new();
        // Coalescing is decided synchronously, before anything is sent.
        let mut due: Vec<(&NotificationSpec, Option<Reservation<'_>>)> = Vec::new();
        for rule in &self.rules {
            if !rule_matches(rule, &event) {
                continue;
            }
            let channel = rule.channel.kind();
            // PagerDuty is incident-oriented: a `run_success` is expressed as a
            // `resolve`, never as a `trigger`.
            if matches!(rule.channel, ChannelSpec::Pagerduty(_)) && event.closes_incident() {
                continue;
            }
            match self.coalesce(rule, &event) {
                Coalesce::Coalesced => {
                    metrics::record_dropped(channel, "coalesced");
                    tracing::debug!(rule = %rule.name, kind = event.kind.as_str(), "notification coalesced");
                    out.push(DeliveryOutcome::new(rule, "coalesced", None));
                }
                Coalesce::Open(reservation) => due.push((rule, reservation)),
            }
        }

        // A success closes any incident a failure opened on the same (pipeline,
        // row) — including one opened by another process (one-shot runs,
        // serve), so the resolve does not depend on this notifier having seen
        // the failure. It runs concurrently with the channel deliveries, so a
        // slow PagerDuty cannot delay Slack or a webhook (#1168 R502). Outcomes
        // keep the resolve-first order.
        let deliveries = futures::future::join_all(due.iter_mut().map(|(rule, reservation)| {
            let event = &event;
            let rule: &NotificationSpec = rule;
            async move {
                // One id per (event, rule) delivery, reused by every attempt.
                let id = uuid::Uuid::new_v4().to_string();
                let res = self.deliver(rule, event, &id).await;
                if res.is_ok()
                    && let Some(r) = reservation.as_mut()
                {
                    r.commit();
                }
                res
            }
        }));
        let (resolved, results) = if event.closes_incident() {
            futures::future::join(self.resolve(&event), deliveries).await
        } else {
            (Vec::new(), deliveries.await)
        };
        out.splice(0..0, resolved);
        // `due` still holds the reservations; a failed delivery already left
        // its own uncommitted, which drops (releases) with `due`.
        for ((rule, _), res) in due.iter().zip(results) {
            out.push(DeliveryOutcome::new(rule, "trigger", res.err()));
        }
        out
    }

    /// Deliver a single (rule, event) as a trigger, then record incident state.
    async fn deliver(
        &self,
        rule: &NotificationSpec,
        event: &NotifyEvent,
        id: &str,
    ) -> Result<(), String> {
        let channel = rule.channel.kind();
        let start = Instant::now();
        let pd_key = event.pagerduty_key();
        let res = self
            .send_with_retry(rule, event, PdAction::Trigger, &pd_key, id)
            .await;
        metrics::record_duration(channel, start.elapsed().as_secs_f64());
        match &res {
            Ok(()) => {
                metrics::record_sent(channel, event.kind.as_str(), true);
                if matches!(rule.channel, ChannelSpec::Pagerduty(_)) {
                    self.incidents
                        .lock()
                        .unwrap()
                        .entry(incident_id(&rule.name, event))
                        .or_default()
                        .insert(pd_key);
                }
            }
            Err(e) => {
                // The caller's reservation is not committed, so the coalesce
                // timestamp rolls back: a retry of an identical event within
                // the window is NOT silently dropped (audit #321 L4).
                metrics::record_sent(channel, event.kind.as_str(), false);
                metrics::record_dropped(channel, "channel_error");
                tracing::warn!(rule = %rule.name, channel, error = %e, "notification delivery failed");
            }
        }
        res
    }

    /// Send a PagerDuty `resolve` for every incident this event's (pipeline,
    /// row) may have open: each key this notifier triggered, and — because a
    /// resolve is stateless (PagerDuty ignores one for a key with nothing
    /// open) — the key of every incident-opening kind the rule's selector
    /// admits, so incidents opened by another process (a previous
    /// `faucet run`, a serve run) close too.
    pub async fn resolve(&self, event: &NotifyEvent) -> Vec<DeliveryOutcome> {
        let open: Vec<(usize, String)> = {
            let inc = self.incidents.lock().unwrap();
            let mut open = Vec::new();
            for (i, r) in self.rules.iter().enumerate() {
                if !matches!(r.channel, ChannelSpec::Pagerduty(_)) {
                    continue;
                }
                let mut keys: std::collections::BTreeSet<String> =
                    stateless_resolve_keys(r, event).into_iter().collect();
                if let Some(tracked) = inc.get(&incident_id(&r.name, event)) {
                    keys.extend(tracked.iter().cloned());
                }
                for kind in &event.keeps_open {
                    keys.remove(
                        &NotifyEvent {
                            kind: *kind,
                            ..event.clone()
                        }
                        .pagerduty_key(),
                    );
                }
                open.extend(keys.into_iter().map(|k| (i, k)));
            }
            open
        };
        let sends = open.iter().map(|(idx, key)| {
            let id = uuid::Uuid::new_v4().to_string();
            async move {
                self.send_with_retry(&self.rules[*idx], event, PdAction::Resolve, key, &id)
                    .await
            }
        });
        let results = futures::future::join_all(sends).await;
        let mut out = Vec::new();
        for ((idx, key), res) in open.into_iter().zip(results) {
            let rule = &self.rules[idx];
            match &res {
                Ok(()) => {
                    let id = incident_id(&rule.name, event);
                    let mut inc = self.incidents.lock().unwrap();
                    if let Some(keys) = inc.get_mut(&id) {
                        keys.remove(&key);
                        if keys.is_empty() {
                            inc.remove(&id);
                        }
                    }
                    drop(inc);
                    // The incident is closed: a new failure must open a new
                    // one, so the coalesce entries of the kinds this resolve
                    // closed go (#1168 R498). A failed resolve keeps them (the
                    // incident is still open).
                    self.release_coalesced(rule, event, &key);
                    metrics::record_sent(rule.channel.kind(), "resolve", true);
                }
                Err(e) => {
                    metrics::record_sent(rule.channel.kind(), "resolve", false);
                    metrics::record_dropped(rule.channel.kind(), "channel_error");
                    tracing::warn!(rule = %rule.name, error = %e, "notification resolve failed");
                }
            }
            out.push(DeliveryOutcome::new(rule, "resolve", res.err()));
        }
        out
    }

    /// Drop the coalesce entries of `rule` for every incident-closing kind
    /// whose PagerDuty key is `key`.
    fn release_coalesced(&self, rule: &NotificationSpec, event: &NotifyEvent, key: &str) {
        if rule.dedupe_window_secs.filter(|w| *w > 0).is_none() {
            return;
        }
        let mut map = self.dedupe.lock().unwrap_or_else(|e| e.into_inner());
        for kind in SUCCESS_CLOSES {
            let closed = NotifyEvent {
                kind,
                ..event.clone()
            };
            if closed.pagerduty_key() == key {
                map.remove(&format!("{}::{}", rule.name, closed.dedupe_key()));
            }
        }
    }

    /// Bounded-retry, per-attempt-timeout delivery of one message, classified
    /// by what a failure says about trying again (#1168 R501):
    /// a permanent refusal stops at once, a throttled answer waits its stated
    /// time, a transient or ambiguous failure retries after a short backoff.
    /// An ambiguous send is retried too — a duplicate is cheaper than a loss —
    /// and carries the same delivery `id` so a receiver can dedupe it.
    async fn send_with_retry(
        &self,
        rule: &NotificationSpec,
        event: &NotifyEvent,
        action: PdAction,
        dedup_key: &str,
        id: &str,
    ) -> Result<(), String> {
        let calls = faucet_core::CallContext::new().with_timeout(self.timeout);
        let mut last = SendError::new(Class::Transient, "no attempt made");
        for attempt in 0..MAX_ATTEMPTS {
            let fut = self.dispatch_once(rule, event, action, dedup_key, id);
            last = match calls.call_once("notify", async { Ok(fut.await) }).await {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(e)) => e,
                // The per-attempt timeout: the request may have been acted on.
                Err(_) => SendError::new(
                    Class::Ambiguous,
                    format!("timed out after {:?}", self.timeout),
                ),
            };
            if attempt + 1 == MAX_ATTEMPTS || last.class == Class::Permanent {
                break;
            }
            let wait = match last.class {
                Class::Throttled(w) => w,
                _ => RETRY_BACKOFF,
            };
            // No cancel token or deadline: the wait always completes.
            let _ = calls.wait(wait).await;
        }
        if last.class == Class::Ambiguous {
            Err(format!(
                "delivery unconfirmed after {MAX_ATTEMPTS} attempts: {}",
                last.message
            ))
        } else {
            Err(last.message)
        }
    }

    /// One HTTP request to the rule's channel.
    async fn dispatch_once(
        &self,
        rule: &NotificationSpec,
        event: &NotifyEvent,
        action: PdAction,
        dedup_key: &str,
        id: &str,
    ) -> Result<(), SendError> {
        match &rule.channel {
            ChannelSpec::Slack(c) => {
                channels::send_slack_classified(&self.client, c, event, Some(id)).await
            }
            ChannelSpec::Webhook(c) => {
                channels::send_webhook_classified(&self.client, c, event, Some(id)).await
            }
            ChannelSpec::Pagerduty(c) => {
                channels::send_pagerduty_classified(
                    &self.client,
                    c,
                    event,
                    action,
                    dedup_key,
                    Some(id),
                )
                .await
            }
        }
    }

    /// Leading-edge coalesce decision: [`Coalesce::Coalesced`] when an
    /// identical event fired within the rule's window; otherwise the event is
    /// delivered and, with a window, holds a [`Reservation`] on it.
    fn coalesce(&self, rule: &NotificationSpec, event: &NotifyEvent) -> Coalesce<'_> {
        let Some(window) = rule.dedupe_window_secs.filter(|w| *w > 0) else {
            return Coalesce::Open(None);
        };
        let window = Duration::from_secs(window);
        let key = format!("{}::{}", rule.name, event.dedupe_key());
        let now = Instant::now();
        let mut map = self.dedupe.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((last, _)) = map.get(&key)
            && now.duration_since(*last) < window
        {
            return Coalesce::Coalesced;
        }
        if map.len() >= DEDUPE_PRUNE_AT {
            map.retain(|_, (at, w)| now.duration_since(*at) < *w);
        }
        map.insert(key.clone(), (now, window));
        drop(map);
        Coalesce::Open(Some(Reservation {
            notifier: self,
            key,
            at: now,
            committed: false,
        }))
    }

    /// Test-only view of open incidents.
    #[cfg(test)]
    fn open_incident_count(&self) -> usize {
        self.incidents
            .lock()
            .unwrap()
            .values()
            .map(HashSet::len)
            .sum()
    }
}

/// What one rule did with one event (`faucet notify test` reports these).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryOutcome {
    pub rule: String,
    pub channel: &'static str,
    /// `trigger`, `resolve` or `coalesced`.
    pub action: &'static str,
    /// The delivery error, when it failed.
    pub error: Option<String>,
}

impl DeliveryOutcome {
    fn new(rule: &NotificationSpec, action: &'static str, error: Option<String>) -> Self {
        Self {
            rule: rule.name.clone(),
            channel: rule.channel.kind(),
            action,
            error,
        }
    }
}

/// Every kind a PagerDuty trigger can carry, i.e. all but `run_success`.
const TRIGGER_KINDS: [EventKind; 13] = [
    EventKind::RunFailure,
    EventKind::SlaBreach,
    EventKind::CircuitOpen,
    EventKind::ContractAbort,
    EventKind::DlqThreshold,
    EventKind::SchedulerStuck,
    EventKind::ProfileDrift,
    EventKind::ChangeRequested,
    EventKind::BudgetExceeded,
    EventKind::ConnectionNeedsReauth,
    EventKind::LogExportFailed,
    EventKind::FeedNearFull,
    EventKind::FeedStalled,
];

/// Kinds whose incident a successful run closes: the failure class (one shared
/// key per row) and an SLA breach. Others (drift, a pending change, a
/// re-auth) are not answered by a success, so they are resolved only when
/// this process opened them.
const SUCCESS_CLOSES: [EventKind; 5] = [
    EventKind::RunFailure,
    EventKind::CircuitOpen,
    EventKind::ContractAbort,
    EventKind::BudgetExceeded,
    EventKind::SlaBreach,
];

/// The PagerDuty dedup key of every incident `rule` could have opened for
/// `event`'s (pipeline, row): one per kind its selector admits, failure-class
/// kinds sharing the row's failure key.
fn stateless_resolve_keys(rule: &NotificationSpec, event: &NotifyEvent) -> Vec<String> {
    let kinds: Vec<EventKind> = if rule.on.is_empty() {
        TRIGGER_KINDS.to_vec()
    } else {
        rule.on.clone()
    };
    let kinds = kinds.into_iter().filter(|k| SUCCESS_CLOSES.contains(k));
    let mut keys: Vec<String> = kinds
        .map(|kind| {
            NotifyEvent {
                kind,
                ..event.clone()
            }
            .pagerduty_key()
        })
        .collect();
    keys.sort();
    keys.dedup();
    keys
}

fn incident_id(rule_name: &str, event: &NotifyEvent) -> String {
    format!("{rule_name}::{}", event.incident_key())
}

/// Pure rule/event match: kind selector + severity floor + DLQ threshold.
fn rule_matches(rule: &NotificationSpec, event: &NotifyEvent) -> bool {
    // Every failure-class event is a run failure, so `on: [run_failure]`
    // hears a budget / circuit / contract failure too (#789 CLI-123).
    let failure = event.opens_incident() && rule.on.contains(&EventKind::RunFailure);
    if !rule.on.is_empty() && !rule.on.contains(&event.kind) && !failure {
        return false;
    }
    if event.severity < rule.min_severity {
        return false;
    }
    if event.kind == EventKind::DlqThreshold {
        let count = event
            .details
            .get("records_dlq")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        if count < rule.dlq_threshold.unwrap_or(1) {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::notify::spec::{ChannelSpec, PagerdutyConfig, Severity, SlackConfig, WebhookConfig};

    fn rule(name: &str, on: Vec<EventKind>, channel: ChannelSpec) -> NotificationSpec {
        NotificationSpec {
            name: name.into(),
            on,
            min_severity: Severity::Info,
            dedupe_window_secs: None,
            dlq_threshold: None,
            channel,
        }
    }

    fn slack() -> ChannelSpec {
        ChannelSpec::Slack(SlackConfig {
            webhook_url: "http://x".into(),
            channel: None,
            username: None,
        })
    }

    #[test]
    fn matches_on_kind_selector() {
        let r = rule("a", vec![EventKind::RunFailure], slack());
        assert!(rule_matches(
            &r,
            &NotifyEvent::run_failure("p", "", "s", "m")
        ));
        assert!(!rule_matches(&r, &NotifyEvent::run_success("p", "", 1)));
    }

    #[test]
    fn empty_selector_matches_all() {
        let r = rule("a", vec![], slack());
        assert!(rule_matches(&r, &NotifyEvent::run_success("p", "", 1)));
        assert!(rule_matches(&r, &NotifyEvent::circuit_open("p", "", 3, 5)));
    }

    #[test]
    fn severity_floor_gates() {
        let mut r = rule("a", vec![], slack());
        r.min_severity = Severity::Error;
        // run_success is Info < Error → gated
        assert!(!rule_matches(&r, &NotifyEvent::run_success("p", "", 1)));
        // circuit_open is Critical ≥ Error → passes
        assert!(rule_matches(&r, &NotifyEvent::circuit_open("p", "", 3, 5)));
        // sla_breach is Warning < Error → gated
        assert!(!rule_matches(
            &r,
            &NotifyEvent::sla_breach("p", "", "staleness", "x")
        ));
    }

    #[test]
    fn dlq_threshold_gates_below_count() {
        let mut r = rule("a", vec![EventKind::DlqThreshold], slack());
        r.dlq_threshold = Some(100);
        assert!(!rule_matches(&r, &NotifyEvent::dlq_threshold("p", "", 50)));
        assert!(rule_matches(&r, &NotifyEvent::dlq_threshold("p", "", 100)));
        assert!(rule_matches(&r, &NotifyEvent::dlq_threshold("p", "", 250)));
    }

    #[test]
    fn dlq_threshold_defaults_to_one() {
        let r = rule("a", vec![EventKind::DlqThreshold], slack());
        assert!(rule_matches(&r, &NotifyEvent::dlq_threshold("p", "", 1)));
        assert!(!rule_matches(&r, &NotifyEvent::dlq_threshold("p", "", 0)));
    }

    #[test]
    fn from_specs_empty_is_none() {
        assert!(Notifier::from_specs(&[]).unwrap().is_none());
    }

    #[test]
    fn from_specs_rejects_duplicate_names() {
        let list = vec![rule("dup", vec![], slack()), rule("dup", vec![], slack())];
        assert!(Notifier::from_specs(&list).is_err());
    }

    #[test]
    fn coalesce_drops_within_window() {
        let mut r = rule("a", vec![], slack());
        r.dedupe_window_secs = Some(3600);
        let n = Notifier::from_specs(&[r.clone()]).unwrap().unwrap();
        let e = NotifyEvent::run_failure("p", "", "s", "m");
        // first: not coalesced (reserves the window); second: coalesced
        let Coalesce::Open(Some(mut first)) = n.coalesce(&r, &e) else {
            panic!("the leading edge is not coalesced");
        };
        first.commit();
        assert!(matches!(n.coalesce(&r, &e), Coalesce::Coalesced));
    }

    #[test]
    fn coalesce_disabled_never_drops() {
        let r = rule("a", vec![], slack()); // no window
        let n = Notifier::from_specs(std::slice::from_ref(&r))
            .unwrap()
            .unwrap();
        let e = NotifyEvent::run_failure("p", "", "s", "m");
        assert!(matches!(n.coalesce(&r, &e), Coalesce::Open(None)));
        assert!(matches!(n.coalesce(&r, &e), Coalesce::Open(None)));
    }

    #[test]
    fn a_released_reservation_lets_the_next_event_retry_after_failure() {
        // #321 L4: a leading-edge failure rolls the coalesce timestamp back, so
        // the next identical event is delivered rather than silently coalesced.
        let mut r = rule("a", vec![], slack());
        r.dedupe_window_secs = Some(3600);
        let n = Notifier::from_specs(&[r.clone()]).unwrap().unwrap();
        let e = NotifyEvent::run_failure("p", "", "s", "m");
        // Simulate the delivery having failed (or its future being dropped):
        // the uncommitted reservation drops.
        let first = n.coalesce(&r, &e);
        assert!(matches!(first, Coalesce::Open(Some(_))));
        drop(first);
        // The next identical event must NOT be coalesced (retry allowed).
        let Coalesce::Open(Some(mut second)) = n.coalesce(&r, &e) else {
            panic!("after a release the next event retries instead of being dropped");
        };
        // And one whose leading edge succeeded does coalesce the next.
        second.commit();
        assert!(matches!(n.coalesce(&r, &e), Coalesce::Coalesced));
    }

    /// R499: releasing a reservation must not delete a newer one.
    #[test]
    fn releasing_a_reservation_keeps_a_newer_successful_one() {
        let mut r = rule("a", vec![], slack());
        r.dedupe_window_secs = Some(3600);
        let n = Notifier::from_specs(&[r.clone()]).unwrap().unwrap();
        let e = NotifyEvent::run_failure("p", "", "s", "m");
        let Coalesce::Open(Some(stale)) = n.coalesce(&r, &e) else {
            panic!()
        };
        // A newer reservation replaced the entry (as a concurrent identical
        // event after a window expiry would).
        let key = format!("{}::{}", r.name, e.dedupe_key());
        let newer = Instant::now() + Duration::from_millis(5);
        n.dedupe
            .lock()
            .unwrap()
            .insert(key.clone(), (newer, Duration::from_secs(3600)));
        drop(stale);
        assert_eq!(n.dedupe.lock().unwrap().get(&key).map(|v| v.0), Some(newer));
    }

    #[test]
    fn the_coalesce_map_prunes_expired_entries_on_insert() {
        let mut r = rule("a", vec![], slack());
        r.dedupe_window_secs = Some(3600);
        let n = Notifier::from_specs(&[r.clone()]).unwrap().unwrap();
        {
            let mut map = n.dedupe.lock().unwrap();
            let old = Instant::now() - Duration::from_secs(10);
            for i in 0..DEDUPE_PRUNE_AT {
                map.insert(format!("k{i}"), (old, Duration::from_secs(1)));
            }
        }
        let e = NotifyEvent::run_failure("p", "", "s", "m");
        let Coalesce::Open(Some(mut res)) = n.coalesce(&r, &e) else {
            panic!()
        };
        res.commit();
        assert_eq!(n.dedupe.lock().unwrap().len(), 1);
    }

    #[test]
    fn incident_id_is_stable_per_rule_and_key() {
        let f = NotifyEvent::run_failure("p", "r1", "s", "m");
        assert_eq!(incident_id("pd", &f), "pd::p:r1");
    }

    #[tokio::test]
    async fn resolve_only_touches_open_incidents() {
        // A notifier with a PD rule; manually mark an incident open, then emit a
        // success and confirm the resolve path tries to clear it. We can't hit a
        // real PD endpoint, so point at an unroutable endpoint: the resolve send
        // fails, so the incident stays open (delivery failure must not silently
        // drop the incident).
        let pd = ChannelSpec::Pagerduty(PagerdutyConfig {
            routing_key: "rk".into(),
            source: None,
            endpoint: Some("http://127.0.0.1:0/enqueue".into()),
        });
        let mut r = rule("pd", vec![EventKind::RunFailure], pd);
        r.min_severity = Severity::Info;
        let n = Notifier::from_specs(&[r]).unwrap().unwrap();
        n.incidents
            .lock()
            .unwrap()
            .entry("pd::p:r1".to_string())
            .or_default()
            .insert("p:r1".to_string());
        assert_eq!(n.open_incident_count(), 1);
        n.emit(NotifyEvent::run_success("p", "r1", 1)).await;
        // resolve delivery failed (bad endpoint) → incident intentionally kept.
        assert_eq!(n.open_incident_count(), 1);
    }

    /// A success resolves on the PagerDuty dedup key even when this notifier
    /// never saw the failure (one-shot runs and serve build a fresh notifier
    /// per run), on the key of each incident the rule's selector could open.
    #[tokio::test]
    async fn a_fresh_notifier_resolves_on_success() {
        use wiremock::matchers::{body_partial_json, method};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        for key in ["p:r1", "sla_breach:p:r1"] {
            Mock::given(method("POST"))
                .and(body_partial_json(serde_json::json!({
                    "event_action": "resolve",
                    "dedup_key": key
                })))
                .respond_with(ResponseTemplate::new(202))
                .expect(1)
                .mount(&server)
                .await;
        }
        let pd = |name: &str, on: Vec<EventKind>| {
            rule(
                name,
                on,
                ChannelSpec::Pagerduty(PagerdutyConfig {
                    routing_key: "rk".into(),
                    source: None,
                    endpoint: Some(format!("{}/enqueue", server.uri())),
                }),
            )
        };
        let n = Notifier::from_specs(&[
            pd("pd", vec![EventKind::RunFailure]),
            pd("drift-only", vec![EventKind::SlaBreach]),
        ])
        .unwrap()
        .unwrap();
        let out = n.emit_report(NotifyEvent::run_success("p", "r1", 1)).await;
        let rules: Vec<(&str, &str, bool)> = out
            .iter()
            .map(|o| (o.rule.as_str(), o.action, o.error.is_none()))
            .collect();
        assert_eq!(
            rules,
            vec![("pd", "resolve", true), ("drift-only", "resolve", true)],
            "{out:?}"
        );
    }

    /// Matching rules are delivered concurrently: two slow channels cost one
    /// delivery's time, not two.
    #[tokio::test]
    async fn rules_are_delivered_concurrently() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(800)))
            .expect(2)
            .mount(&server)
            .await;
        let hook = |name: &str| {
            rule(
                name,
                vec![],
                ChannelSpec::Webhook(
                    serde_json::from_value(serde_json::json!({"url": server.uri()})).unwrap(),
                ),
            )
        };
        let n = Notifier::from_specs(&[hook("a"), hook("b")])
            .unwrap()
            .unwrap();
        let started = Instant::now();
        let out = n
            .emit_report(NotifyEvent::run_failure("p", "", "s", "m"))
            .await;
        assert!(out.iter().all(|o| o.error.is_none()), "{out:?}");
        assert_eq!(out.len(), 2);
        assert!(
            started.elapsed() < Duration::from_millis(1500),
            "{:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn emit_report_names_failed_and_coalesced_deliveries() {
        let mut r = rule(
            "s",
            vec![],
            ChannelSpec::Slack(SlackConfig {
                webhook_url: "http://127.0.0.1:1/x".into(),
                channel: None,
                username: None,
            }),
        );
        r.dedupe_window_secs = Some(3600);
        let n = Notifier::from_specs(&[r.clone()]).unwrap().unwrap();
        let e = NotifyEvent::run_failure("p", "", "s", "m");
        let Coalesce::Open(Some(mut held)) = n.coalesce(&r, &e) else {
            panic!()
        };
        held.commit();
        let out = n.emit_report(e.clone()).await;
        assert_eq!(out[0].action, "coalesced");
        n.dedupe.lock().unwrap().clear();
        let out = n.emit_report(e.clone()).await;
        assert_eq!(out[0].action, "trigger");
        assert!(out[0].error.is_some(), "{out:?}");
        // The failed delivery released its reservation: the next event retries.
        let out = n.emit_report(e).await;
        assert_eq!(out[0].action, "trigger", "{out:?}");
    }

    #[test]
    fn run_failure_rules_hear_every_failure_class_event() {
        let r = rule("r", vec![EventKind::RunFailure], slack());
        assert!(rule_matches(
            &r,
            &NotifyEvent::budget_exceeded("p", "r", "records", 1, 2)
        ));
        assert!(!rule_matches(
            &r,
            &NotifyEvent::sla_breach("p", "r", "staleness", "m")
        ));
    }

    #[test]
    fn a_success_resolves_only_the_incidents_a_success_closes() {
        let r = rule("pd", vec![], slack());
        let keys = stateless_resolve_keys(&r, &NotifyEvent::run_success("p", "r", 1));
        assert_eq!(
            keys,
            vec!["p:r".to_string(), "sla_breach:p:r".to_string()],
            "{keys:?}"
        );
        let drift_only = rule("pd", vec![EventKind::ProfileDrift], slack());
        assert!(
            stateless_resolve_keys(&drift_only, &NotifyEvent::run_success("p", "r", 1)).is_empty()
        );
    }

    #[tokio::test]
    async fn a_success_that_still_breaches_its_sla_keeps_the_sla_incident_open() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(202))
            .mount(&server)
            .await;
        let pd = ChannelSpec::Pagerduty(PagerdutyConfig {
            routing_key: "rk".into(),
            source: None,
            endpoint: Some(format!("{}/enqueue", server.uri())),
        });
        let on = vec![EventKind::RunFailure, EventKind::SlaBreach];
        let n = Notifier::from_specs(&[rule("pd", on, pd)])
            .unwrap()
            .unwrap();
        n.emit(NotifyEvent::sla_breach("p", "r1", "min_rows", "m"))
            .await;
        let out = n
            .emit_report(NotifyEvent::run_success("p", "r1", 1).keeping_open(EventKind::SlaBreach))
            .await;
        assert_eq!(out.len(), 1, "only the failure key is resolved: {out:?}");
        assert_eq!(n.open_incident_count(), 1, "the SLA incident stays open");
        let resolved: Vec<String> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| serde_json::from_slice::<serde_json::Value>(&r.body).unwrap())
            .filter(|b| b["event_action"] == "resolve")
            .map(|b| b["dedup_key"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(resolved, vec!["p:r1".to_string()]);

        n.emit(NotifyEvent::run_success("p", "r1", 1)).await;
        assert_eq!(n.open_incident_count(), 0, "a clean success closes it");
    }

    #[tokio::test]
    async fn success_resolves_every_triggered_pagerduty_key() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(202))
            .mount(&server)
            .await;
        let pd = ChannelSpec::Pagerduty(PagerdutyConfig {
            routing_key: "rk".into(),
            source: None,
            endpoint: Some(format!("{}/enqueue", server.uri())),
        });
        let on = vec![
            EventKind::RunFailure,
            EventKind::BudgetExceeded,
            EventKind::SlaBreach,
        ];
        let n = Notifier::from_specs(&[rule("pd", on, pd)])
            .unwrap()
            .unwrap();
        n.emit(NotifyEvent::budget_exceeded("p", "r1", "records", 1, 2))
            .await;
        n.emit(NotifyEvent::sla_breach("p", "r1", "staleness", "m"))
            .await;
        assert_eq!(n.open_incident_count(), 2);
        n.emit(NotifyEvent::run_success("p", "r1", 1)).await;
        assert_eq!(n.open_incident_count(), 0);

        let bodies: Vec<serde_json::Value> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .collect();
        let mut pairs: Vec<(String, String)> = bodies
            .iter()
            .map(|b| {
                (
                    b["event_action"].as_str().unwrap().to_string(),
                    b["dedup_key"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        pairs[2..].sort();
        assert_eq!(
            pairs,
            vec![
                ("trigger".to_string(), "p:r1".to_string()),
                ("trigger".to_string(), "sla_breach:p:r1".to_string()),
                ("resolve".to_string(), "p:r1".to_string()),
                ("resolve".to_string(), "sla_breach:p:r1".to_string()),
            ]
        );
    }

    #[test]
    fn webhook_channel_variant_builds() {
        let wh = ChannelSpec::Webhook(WebhookConfig {
            url: "http://x".into(),
            method: "POST".into(),
            headers: Default::default(),
            hmac_secret: Some("s".into()),
            signature_header: "X-Faucet-Signature".into(),
            extra_fields: Default::default(),
        });
        assert!(
            Notifier::from_specs(&[rule("w", vec![], wh)])
                .unwrap()
                .is_some()
        );
    }

    // ── #1168 R498-R502 ──────────────────────────────────────────────────

    use wiremock::matchers::{body_partial_json, method};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn pd_to(server: &MockServer) -> ChannelSpec {
        ChannelSpec::Pagerduty(PagerdutyConfig {
            routing_key: "rk".into(),
            source: None,
            endpoint: Some(format!("{}/enqueue", server.uri())),
        })
    }

    fn hook_to(server: &MockServer) -> ChannelSpec {
        ChannelSpec::Webhook(
            serde_json::from_value(serde_json::json!({"url": format!("{}/hook", server.uri())}))
                .unwrap(),
        )
    }

    async fn actions(server: &MockServer) -> Vec<String> {
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| {
                serde_json::from_slice::<serde_json::Value>(&r.body).unwrap()["event_action"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string()
            })
            .collect()
    }

    /// R498: after a successful resolve a new failure inside the coalescing
    /// window opens a new incident.
    #[tokio::test]
    async fn a_resolved_incident_can_reopen_inside_the_coalescing_window() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(202))
            .mount(&server)
            .await;
        let mut r = rule(
            "pd",
            vec![EventKind::RunFailure, EventKind::RunSuccess],
            pd_to(&server),
        );
        r.dedupe_window_secs = Some(300);
        let n = Notifier::from_specs(&[r]).unwrap().unwrap();
        n.emit(NotifyEvent::run_failure("p", "r1", "sink", "boom"))
            .await;
        n.emit(NotifyEvent::run_success("p", "r1", 1)).await;
        n.emit(NotifyEvent::run_failure("p", "r1", "sink", "boom"))
            .await;
        assert_eq!(actions(&server).await, ["trigger", "resolve", "trigger"]);
    }

    /// R498: a failed resolve leaves the incident open, so the repeat trigger
    /// stays coalesced.
    #[tokio::test]
    async fn a_failed_resolve_keeps_the_coalesce_entry() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_partial_json(
                serde_json::json!({"event_action": "trigger"}),
            ))
            .respond_with(ResponseTemplate::new(202))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(body_partial_json(
                serde_json::json!({"event_action": "resolve"}),
            ))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;
        let mut r = rule(
            "pd",
            vec![EventKind::RunFailure, EventKind::RunSuccess],
            pd_to(&server),
        );
        r.dedupe_window_secs = Some(300);
        let n = Notifier::from_specs(&[r]).unwrap().unwrap();
        n.emit(NotifyEvent::run_failure("p", "r1", "sink", "boom"))
            .await;
        n.emit(NotifyEvent::run_success("p", "r1", 1)).await;
        let out = n
            .emit_report(NotifyEvent::run_failure("p", "r1", "sink", "boom"))
            .await;
        assert_eq!(out[0].action, "coalesced", "{out:?}");
        let acts = actions(&server).await;
        assert_eq!(
            acts.iter().filter(|a| *a == "trigger").count(),
            1,
            "{acts:?}"
        );
    }

    /// R498: a Slack rule with the same window still coalesces after a success.
    #[tokio::test]
    async fn a_slack_rule_still_coalesces_after_a_success() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let mut r = rule(
            "hook",
            vec![EventKind::RunFailure, EventKind::RunSuccess],
            hook_to(&server),
        );
        r.dedupe_window_secs = Some(300);
        let n = Notifier::from_specs(&[r]).unwrap().unwrap();
        n.emit(NotifyEvent::run_failure("p", "r1", "sink", "boom"))
            .await;
        n.emit(NotifyEvent::run_success("p", "r1", 1)).await;
        let out = n
            .emit_report(NotifyEvent::run_failure("p", "r1", "sink", "boom"))
            .await;
        assert_eq!(out[0].action, "coalesced", "{out:?}");
    }

    /// R502: a slow PagerDuty resolve does not delay an independent channel,
    /// and the outcomes keep the resolve first.
    #[tokio::test]
    async fn a_slow_resolve_does_not_delay_other_channels() {
        let pd = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(202).set_delay(Duration::from_secs(3)))
            .mount(&pd)
            .await;
        let slack = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&slack)
            .await;
        let n = Notifier::from_specs(&[
            rule("pd", vec![EventKind::RunFailure], pd_to(&pd)),
            rule("hook", vec![EventKind::RunSuccess], hook_to(&slack)),
        ])
        .unwrap()
        .unwrap();
        let started = Instant::now();
        let n2 = n.clone();
        let task =
            tokio::spawn(
                async move { n2.emit_report(NotifyEvent::run_success("p", "r1", 1)).await },
            );
        loop {
            if !slack.received_requests().await.unwrap().is_empty() {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "slack waited for pd"
            );
            faucet_core::CallContext::new()
                .wait(Duration::from_millis(20))
                .await
                .unwrap();
        }
        assert!(started.elapsed() < Duration::from_millis(1500));
        let out = task.await.unwrap();
        assert_eq!(out[0].action, "resolve", "{out:?}");
        assert!(out.iter().any(|o| o.action == "trigger"), "{out:?}");
    }

    async fn counting_responses(
        server: &MockServer,
        first: ResponseTemplate,
        then: ResponseTemplate,
    ) {
        Mock::given(method("POST"))
            .respond_with(first)
            .up_to_n_times(1)
            .with_priority(1)
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .respond_with(then)
            .with_priority(2)
            .mount(server)
            .await;
    }

    async fn one_failure(server: &MockServer) -> (Vec<DeliveryOutcome>, Duration) {
        let n = Notifier::from_specs(&[rule("hook", vec![], hook_to(server))])
            .unwrap()
            .unwrap();
        let started = Instant::now();
        let out = n
            .emit_report(NotifyEvent::run_failure("p", "r1", "sink", "boom"))
            .await;
        (out, started.elapsed())
    }

    #[tokio::test]
    async fn a_429_with_retry_after_waits_the_stated_time() {
        let server = MockServer::start().await;
        counting_responses(
            &server,
            ResponseTemplate::new(429).insert_header("Retry-After", "1"),
            ResponseTemplate::new(200),
        )
        .await;
        let (out, took) = one_failure(&server).await;
        assert!(out[0].error.is_none(), "{out:?}");
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
        assert!(took >= Duration::from_millis(900), "{took:?}");
    }

    #[tokio::test]
    async fn a_bare_429_and_a_garbage_retry_after_are_still_retried_after_a_second() {
        for header in [None, Some("soon")] {
            let server = MockServer::start().await;
            let mut first = ResponseTemplate::new(429);
            if let Some(h) = header {
                first = first.insert_header("Retry-After", h);
            }
            counting_responses(&server, first, ResponseTemplate::new(200)).await;
            let (out, took) = one_failure(&server).await;
            assert!(out[0].error.is_none(), "{header:?} {out:?}");
            assert_eq!(server.received_requests().await.unwrap().len(), 2);
            assert!(took >= Duration::from_millis(900), "{header:?} {took:?}");
        }
    }

    #[tokio::test]
    async fn a_permanent_rejection_is_not_retried() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(400).set_body_string("bad payload"))
            .mount(&server)
            .await;
        let (out, _) = one_failure(&server).await;
        let err = out[0].error.as_deref().unwrap();
        assert!(err.starts_with("HTTP 400"), "{err}");
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_server_error_is_retried_once() {
        for status in [500, 502, 504, 408] {
            let server = MockServer::start().await;
            counting_responses(
                &server,
                ResponseTemplate::new(status),
                ResponseTemplate::new(200),
            )
            .await;
            let (out, _) = one_failure(&server).await;
            assert!(out[0].error.is_none(), "{status} {out:?}");
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                2,
                "{status}"
            );
        }
    }

    /// An attempt that times out may have been acted on: it is retried, and the
    /// final outcome says the delivery is unconfirmed.
    #[tokio::test]
    async fn a_per_attempt_timeout_is_retried_and_reported_unconfirmed() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(3)))
            .mount(&server)
            .await;
        let slack = ChannelSpec::Slack(SlackConfig {
            webhook_url: format!("{}/slack", server.uri()),
            channel: None,
            username: None,
        });
        for (name, channel) in [
            ("slack", slack),
            ("hook", hook_to(&server)),
            ("pd", pd_to(&server)),
        ] {
            server.reset().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(3)))
                .mount(&server)
                .await;
            let n =
                Notifier::with_timeout(&[rule(name, vec![], channel)], Duration::from_millis(150))
                    .unwrap()
                    .unwrap();
            let out = n
                .emit_report(NotifyEvent::run_failure("p", "r1", "sink", "boom"))
                .await;
            let err = out[0].error.as_deref().unwrap();
            assert!(
                err.contains("unconfirmed after 2 attempts"),
                "{name}: {err}"
            );
            assert_eq!(server.received_requests().await.unwrap().len(), 2, "{name}");
        }
    }

    fn header_values(req: &wiremock::Request, name: &str) -> Vec<String> {
        req.headers
            .get_all(name)
            .iter()
            .map(|v| v.to_str().unwrap().to_string())
            .collect()
    }

    /// Both attempts of one delivery carry the same id; two events get
    /// different ids; the id is a header, never a body key; an operator header
    /// of that name is replaced by the minted value.
    #[tokio::test]
    async fn a_delivery_carries_one_stable_id_in_headers_only() {
        let server = MockServer::start().await;
        counting_responses(
            &server,
            ResponseTemplate::new(500),
            ResponseTemplate::new(200),
        )
        .await;
        let mut wh: WebhookConfig =
            serde_json::from_value(serde_json::json!({"url": format!("{}/hook", server.uri())}))
                .unwrap();
        wh.headers
            .insert("idempotency-key".into(), "operator".into());
        let n = Notifier::from_specs(&[rule("hook", vec![], ChannelSpec::Webhook(wh))])
            .unwrap()
            .unwrap();
        n.emit(NotifyEvent::run_failure("p", "r1", "sink", "boom"))
            .await;
        n.emit(NotifyEvent::run_failure("p", "r2", "sink", "boom"))
            .await;
        let reqs = server.received_requests().await.unwrap();
        assert_eq!(reqs.len(), 3, "first event retried once, second sent once");
        let id = |r: &wiremock::Request| header_values(r, "idempotency-key");
        assert_eq!(id(&reqs[0]).len(), 1, "one Idempotency-Key on the wire");
        assert_ne!(id(&reqs[0])[0], "operator");
        assert_eq!(id(&reqs[0]), id(&reqs[1]));
        assert_eq!(header_values(&reqs[0], "x-faucet-event-id"), id(&reqs[0]));
        assert_ne!(id(&reqs[2]), id(&reqs[0]));
        let body: serde_json::Value = serde_json::from_slice(&reqs[0].body).unwrap();
        assert!(body.get("event_id").is_none(), "{body}");
    }

    /// R505: a failed resolve also counts as a `channel_error` drop.
    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_resolve_counts_a_channel_error_drop() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _local = ::metrics::set_default_local_recorder(&recorder);
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(400))
            .mount(&server)
            .await;
        let n = Notifier::from_specs(&[rule("pd", vec![EventKind::RunFailure], pd_to(&server))])
            .unwrap()
            .unwrap();
        n.emit(NotifyEvent::run_success("p", "r1", 1)).await;
        let dropped: u64 = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(k, ..)| k.key().name() == "faucet_notifications_dropped_total")
            .filter(|(k, ..)| {
                k.key()
                    .labels()
                    .any(|l| l.key() == "channel" && l.value() == "pagerduty")
                    && k.key()
                        .labels()
                        .any(|l| l.key() == "reason" && l.value() == "channel_error")
            })
            .map(|(_, _, _, v)| match v {
                DebugValue::Counter(c) => c,
                _ => 0,
            })
            .sum();
        assert!(dropped >= 1, "{dropped}");
    }

    /// #1194 review (S3): a notifier built under a tenant's private-network
    /// refusal never sends to a loopback receiver, whatever task it runs on;
    /// the same notifier without the policy does.
    #[tokio::test]
    async fn a_notifier_under_a_private_network_refusal_sends_nothing_there() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let mut r = rule("w", vec![], hook_to(&server));
        r.on = vec![EventKind::RunFailure];
        let refusing = std::sync::Arc::new(
            faucet_core::resolve::ReferencePolicy::open().with_local_hosts_refused([]),
        );
        let n = Notifier::from_specs_under(std::slice::from_ref(&r), Some(refusing))
            .unwrap()
            .unwrap();
        let out = n
            .emit_report(NotifyEvent::run_failure("p", "", "s", "m"))
            .await;
        assert!(out[0].error.is_some(), "{out:?}");
        assert!(
            out[0]
                .error
                .as_deref()
                .unwrap()
                .contains("reference policy"),
            "{out:?}"
        );
        assert!(server.received_requests().await.unwrap().is_empty());
        let open = Notifier::from_specs_under(std::slice::from_ref(&r), None)
            .unwrap()
            .unwrap();
        let out = open
            .emit_report(NotifyEvent::run_failure("p", "", "s", "m"))
            .await;
        assert!(out[0].error.is_none(), "{out:?}");
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}
