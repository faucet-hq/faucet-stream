//! `POST/PUT /v1/triggers/{name}` — the webhook trigger endpoint. Looks the name
//! up in the `TriggersHandle` webhook table, checks the method allowlist, applies
//! a leading-edge debounce (coalesce fires that arrive within `debounce_secs` of
//! the last accepted fire), builds a `TriggerEvent::Webhook`, and fires. Bearer
//! auth is inherited from the `/v1` route_layer.

use super::context::TriggerEvent;
use super::enqueue::{self, FireOutcome};
use super::health::Arm;
use crate::serve::error::ServeError;
use crate::serve::state::ServerState;
use crate::serve::triggers::spec::TriggerKind;
use axum::Json;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, Method, StatusCode};
use serde_json::json;
use std::collections::BTreeMap;

pub async fn handle(
    State(state): State<ServerState>,
    Path(name): Path<String>,
    method: Method,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
    body: String,
) -> Result<(StatusCode, Json<serde_json::Value>), ServeError> {
    let compiled = state
        .triggers()
        .webhook(&name)
        .ok_or(ServeError::NotFound)?;

    let (methods, dedupe_header, debounce_secs, content_types) = match &compiled.spec.kind {
        TriggerKind::Webhook {
            methods,
            dedupe_header,
            debounce_secs,
            content_types,
        } => (methods, dedupe_header, *debounce_secs, content_types),
        _ => return Err(ServeError::NotFound),
    };
    if !crate::serve::guard::content_type_accepted(&headers, body.is_empty(), content_types) {
        return Err(ServeError::UnsupportedMediaType(format!(
            "webhook trigger '{name}' accepts a body sent as {}; set the trigger's \
             `content_types` to accept another",
            content_types.join(", ")
        )));
    }
    let m = method.as_str().to_ascii_uppercase();
    if !methods
        .iter()
        .any(|allowed| allowed.to_ascii_uppercase() == m)
    {
        return Err(ServeError::BadConfig(format!(
            "method {m} not allowed for webhook trigger '{name}'"
        )));
    }
    // Nothing is admitted while the run history is unreachable (#1050): the
    // sender retries, and the trigger stays healthy.
    crate::runtime::server::refuse_while_unavailable(&state)?;

    // Leading-edge debounce: coalesce fires that arrive within `debounce_secs` of
    // the last accepted fire for this trigger. The first fire (and any after the
    // window has fully elapsed) is accepted; the rest return `coalesced` once
    // that fire is committed, and are asked to retry while it is still being
    // submitted (it may not go through). The window is armed now and settled by
    // a guard, so a fire that fails — or whose request is abandoned — is undone.
    let mut armed: Option<Armed> = None;
    if debounce_secs > 0 {
        let now_ms = chrono::Utc::now().timestamp_millis();
        match state
            .triggers()
            .arm(&name, (debounce_secs as i64) * 1000, now_ms)
        {
            Arm::Fire { previous } => {
                armed = Some(Armed {
                    state: state.clone(),
                    name: name.clone(),
                    at: now_ms,
                    previous,
                    committed: false,
                })
            }
            Arm::Coalesce => {
                crate::serve::triggers::metrics::coalesced(&name);
                return Ok((StatusCode::OK, Json(json!({ "status": "coalesced" }))));
            }
            Arm::Busy => {
                return Err(ServeError::Unavailable(format!(
                    "webhook trigger '{name}' is still submitting the fire this request would \
                     join; retry shortly"
                )));
            }
        }
    }
    // The window is cluster-wide when the history is shared: the local window
    // is the fast path, the history's stamp arbitrates between replicas
    // (#1190, SERVE-AUTO-L22).
    let mut shared: Option<(i64, Option<String>)> = None;
    if let Some(a) = armed.as_mut() {
        match claim_shared_window(&state, &name, debounce_secs, a.at).await? {
            SharedWindow::Mine { previous, stamp } => shared = Some((stamp, previous)),
            SharedWindow::NotShared => {}
            SharedWindow::Held {
                local_stamp,
                in_flight,
            } => {
                // Another replica fired inside the window. Undo the local arm.
                drop(armed.take());
                if in_flight {
                    // Its fire may still fail: coalescing into it could
                    // acknowledge an event that never runs. Ask for a retry,
                    // as the local window does.
                    return Err(ServeError::Unavailable(format!(
                        "webhook trigger '{name}' is still submitting the fire this request \
                         would join on another replica; retry shortly"
                    )));
                }
                // Committed: learn the stored stamp so the rest of the window
                // is answered here without another history call.
                state.triggers().adopt_stamp(&name, local_stamp);
                crate::serve::triggers::metrics::coalesced(&name);
                return Ok((StatusCode::OK, Json(json!({ "status": "coalesced" }))));
            }
        }
    }
    // Idempotency key: dedupe header value, else a per-request UUID. An empty
    // or whitespace-only value is no value: every such request would
    // otherwise share one key and the second would be dropped as a replay
    // (#1190, SERVE-AUTO-L23).
    let idem = dedupe_header
        .as_ref()
        .and_then(|h| headers.get(h.as_str()))
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

    let header_map: BTreeMap<String, String> = headers
        .iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|val| (k.as_str().to_ascii_lowercase(), val.to_string()))
        })
        .collect();
    let query_map = parse_query(raw_query.as_deref());

    let event = TriggerEvent::Webhook {
        method: m,
        body,
        headers: header_map,
        query: query_map,
        idem,
    };
    let fired_at = chrono::Utc::now().to_rfc3339();
    // The fire runs on its own task, which also settles the debounce window:
    // a request abandoned while its fire is submitting (a client or proxy
    // timeout) neither cancels a run that is already recorded nor undoes the
    // window that run holds, so the sender's retry is coalesced.
    let fire = tokio::spawn({
        let state = state.clone();
        let fired_at = fired_at.clone();
        async move {
            let outcome = enqueue::fire(&state, &compiled, event, &fired_at).await;
            if let Some(mut a) = armed {
                a.committed = outcome.committed();
                // The shared window settles with the fire: a fire that did not
                // go through gives it back (only while the stamp is still this
                // request's); one that did clears its in-flight marker.
                if let Some((stamp, previous)) = shared {
                    settle_shared_window(&state, &a.name, stamp, previous, a.committed).await;
                }
            }
            outcome
        }
    });
    let outcome = fire
        .await
        .map_err(|e| ServeError::Internal(format!("webhook fire task failed: {e}")))?;
    match outcome {
        FireOutcome::Enqueued(run_id) => {
            state.triggers().record_ok(&name, Some(fired_at));
            Ok((
                StatusCode::ACCEPTED,
                Json(json!({ "run_id": run_id, "status": "queued" })),
            ))
        }
        FireOutcome::Coalesced => Ok((StatusCode::OK, Json(json!({ "status": "coalesced" })))),
        FireOutcome::Dropped(reason) => {
            tracing::warn!(trigger = %name, %reason, "webhook fire dropped");
            Err(ServeError::QueueFull {
                retry_after_secs: 5,
            })
        }
        // The request itself cannot run (a value it sent is refused where the
        // config places it, or one the config needs is missing): the
        // caller's error, not the trigger's.
        FireOutcome::Refused(msg) => Err(ServeError::Unprocessable {
            message: msg,
            details: None,
        }),
        // The trigger cannot run whatever is sent (its config does not
        // validate, its template or tenant is gone, a policy refuses it): the
        // operator's to fix, so the trigger reports unhealthy.
        FireOutcome::Failed(msg) | FireOutcome::Error(msg) => {
            state
                .triggers()
                .record_err(&name, msg.clone(), super::watcher::UNHEALTHY_THRESHOLD);
            Err(ServeError::Internal(msg))
        }
    }
}

/// The history key of a webhook trigger's cluster-wide debounce stamp.
fn window_key(name: &str) -> String {
    format!("trigger_debounce:{name}")
}

/// How long a claim marked in flight is believed. A fire is submitted in
/// well under this; past it the claim is abandoned (its replica died, or the
/// store refused the settling write) and another request may take over.
const IN_FLIGHT_GRACE_MS: i64 = 60_000;

/// What a stored stamp says: when (database clock, ms) and whether that fire
/// is still being submitted. The state lives in the value itself
/// (`<ms>:p` in flight, `<ms>:c` committed, a bare `<ms>` committed), so
/// claiming the window is ONE compare-and-set and no second write can fail
/// and leave a claim that looks committed.
fn parse_stamp(stored: &str) -> Option<(i64, bool)> {
    match stored.split_once(':') {
        None => stored.parse().ok().map(|ms| (ms, false)),
        Some((ms, "p")) => ms.parse().ok().map(|ms| (ms, true)),
        Some((ms, "c")) => ms.parse().ok().map(|ms| (ms, false)),
        Some(_) => None,
    }
}

/// What the cluster-wide window said about a request the local window let through.
enum SharedWindow {
    /// The history is not shared: the local window is the whole answer.
    NotShared,
    /// This request's stamp (database clock, ms) was stored, marked in
    /// flight; `previous` is what it replaced.
    Mine {
        stamp: i64,
        previous: Option<String>,
    },
    /// Another replica's stamp is inside the window. `local_stamp` is its
    /// database-clock instant on this replica's clock; `in_flight` says its
    /// fire has not settled yet.
    Held { local_stamp: i64, in_flight: bool },
}

/// Take the cluster-wide window with a compare-and-set on the history, or
/// learn that another replica holds it. The window is measured on the
/// database's clock, so replicas with skewed clocks agree on it. A history
/// error answers 503: nothing is admitted that the cluster cannot arbitrate.
///
/// The claim writes `<ms>:p` (in flight). If the settling write later fails,
/// the stamp stays in flight: requests inside the window get a retry (503),
/// never a coalesce into a fire that did not happen, and after
/// [`IN_FLIGHT_GRACE_MS`] the claim is taken over.
async fn claim_shared_window(
    state: &ServerState,
    name: &str,
    debounce_secs: u64,
    local_now_ms: i64,
) -> Result<SharedWindow, ServeError> {
    if !state.persistent_history() && !state.cluster().enabled() {
        return Ok(SharedWindow::NotShared);
    }
    let window_ms = (debounce_secs as i64).saturating_mul(1000);
    let key = window_key(name);
    // The one mapping of a history error: unreachable is 503, anything else 500.
    let unavailable = ServeError::from;
    let now_ms = state
        .history()
        .db_now()
        .await
        .map_err(unavailable)?
        .timestamp_millis();
    let offset = now_ms.saturating_sub(local_now_ms);
    for _ in 0..3 {
        let stored = state.history().meta_get(&key).await.map_err(unavailable)?;
        if let Some((stamp, pending)) = stored.as_deref().and_then(parse_stamp)
            && now_ms.saturating_sub(stamp) < window_ms
            && stamp <= now_ms.saturating_add(window_ms)
            && !(pending && now_ms.saturating_sub(stamp) >= IN_FLIGHT_GRACE_MS)
        {
            return Ok(SharedWindow::Held {
                local_stamp: stamp.saturating_sub(offset),
                in_flight: pending,
            });
        }
        if state
            .history()
            .meta_compare_and_set(&key, stored.as_deref(), &format!("{now_ms}:p"))
            .await
            .map_err(unavailable)?
        {
            return Ok(SharedWindow::Mine {
                stamp: now_ms,
                previous: stored,
            });
        }
    }
    Err(ServeError::Unavailable(format!(
        "webhook trigger '{name}': the debounce window kept changing; retry shortly"
    )))
}

/// End a fire that held the shared window: mark its stamp committed, or, when
/// the fire did not go through, give the window back (the stamp returns to
/// what it replaced, but only while it is still ours). A failed write here is
/// logged and leaves the stamp in flight, which fails safe (see
/// [`claim_shared_window`]).
async fn settle_shared_window(
    state: &ServerState,
    name: &str,
    stamp: i64,
    previous: Option<String>,
    committed: bool,
) {
    let next = if committed {
        format!("{stamp}:c")
    } else {
        previous.unwrap_or_else(|| i64::MIN.to_string())
    };
    let settled = state
        .history()
        .meta_compare_and_set(&window_key(name), Some(&format!("{stamp}:p")), &next)
        .await;
    if let Err(error) = settled {
        tracing::warn!(
            trigger = %name, %error,
            "could not settle the shared debounce window; it stays in flight until its grace passes"
        );
    }
}

/// A debounce window this request armed; settled when its fire ends — kept
/// when the fire was committed, undone otherwise (a failed fire, or a fire
/// task that panicked).
struct Armed {
    state: ServerState,
    name: String,
    at: i64,
    previous: i64,
    committed: bool,
}

impl Drop for Armed {
    fn drop(&mut self) {
        self.state
            .triggers()
            .settle_fire(&self.name, self.at, self.previous, self.committed);
    }
}

fn parse_query(raw: Option<&str>) -> BTreeMap<String, String> {
    let mut m = BTreeMap::new();
    if let Some(q) = raw {
        for pair in q.split('&').filter(|s| !s.is_empty()) {
            let mut it = pair.splitn(2, '=');
            let k = form_decode(it.next().unwrap_or_default());
            let v = form_decode(it.next().unwrap_or_default());
            m.insert(k, v);
        }
    }
    m
}

/// `application/x-www-form-urlencoded` decoding: `+` is a space, `%XX` a
/// byte; a malformed escape is kept as written.
fn form_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                let hex = |b: u8| (b as char).to_digit(16);
                match (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                    (Some(h), Some(l)) => {
                        out.push((h * 16 + l) as u8);
                        i += 2;
                    }
                    _ => out.push(b'%'),
                }
            }
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_query_pairs() {
        let q = parse_query(Some("mode=full&tenant=acme"));
        assert_eq!(q.get("mode").map(String::as_str), Some("full"));
        assert_eq!(q.get("tenant").map(String::as_str), Some("acme"));
        assert!(parse_query(None).is_empty());
    }

    #[test]
    fn decodes_percent_escapes_and_plus() {
        let q = parse_query(Some(
            "path=in%2F2026&n=a+b&k%3D=%E2%82%AC&bad=%zz&tail=%4&u=%éx",
        ));
        assert_eq!(q["path"], "in/2026");
        assert_eq!(q["n"], "a b");
        assert_eq!(q["k="], "€");
        assert_eq!(q["bad"], "%zz");
        assert_eq!(q["tail"], "%4");
        assert_eq!(q["u"], "%éx");
    }

    /// PR #1194 review (A-7): a request inside another replica's window is
    /// told to retry while that fire is in flight, coalesced once it
    /// committed, and takes the window over when the fire failed.
    #[tokio::test]
    async fn the_shared_window_never_coalesces_into_an_in_flight_fire() {
        let state = crate::serve::test_support::test_state_clustered();
        let now = chrono::Utc::now().timestamp_millis();

        // Replica A claims the window: its fire is in flight.
        let SharedWindow::Mine { stamp, previous } =
            claim_shared_window(&state, "hook", 60, now).await.unwrap()
        else {
            panic!("the first request takes the window");
        };
        assert_eq!(previous, None);
        match claim_shared_window(&state, "hook", 60, now).await.unwrap() {
            SharedWindow::Held { in_flight, .. } => {
                assert!(in_flight, "another replica's request must not coalesce")
            }
            _ => panic!("the window is held"),
        }

        // A's fire committed: later requests coalesce.
        settle_shared_window(&state, "hook", stamp, previous, true).await;
        match claim_shared_window(&state, "hook", 60, now).await.unwrap() {
            SharedWindow::Held { in_flight, .. } => assert!(!in_flight),
            _ => panic!("the window is still held"),
        }
    }

    /// PR #1194 round 3 (R3-4, closing R2C1): the claim is ONE write, so there
    /// is no second write whose failure leaves a stamp that looks committed.
    /// When the settling write also fails the stamp stays in flight: a retry
    /// inside the window is told to retry, never coalesced.
    #[tokio::test]
    async fn a_failed_commit_write_leaves_the_claim_in_flight() {
        let (state, writes_down) = crate::serve::test_support::flaky_state_with_writes();
        let now = chrono::Utc::now().timestamp_millis();
        let SharedWindow::Mine { stamp, previous } =
            claim_shared_window(&state, "hook", 60, now).await.unwrap()
        else {
            panic!("the first request takes the window");
        };
        writes_down.store(true, std::sync::atomic::Ordering::Release);
        settle_shared_window(&state, "hook", stamp, previous, true).await;
        writes_down.store(false, std::sync::atomic::Ordering::Release);
        match claim_shared_window(&state, "hook", 60, now).await.unwrap() {
            SharedWindow::Held { in_flight, .. } => assert!(
                in_flight,
                "an unsettled claim must be retried, not coalesced into"
            ),
            _ => panic!("the window is still held"),
        }
    }

    /// The same for a fire that failed: its release write failing keeps the
    /// claim in flight rather than committed.
    #[tokio::test]
    async fn a_failed_release_write_leaves_the_claim_in_flight() {
        let (state, writes_down) = crate::serve::test_support::flaky_state_with_writes();
        let now = chrono::Utc::now().timestamp_millis();
        let SharedWindow::Mine { stamp, previous } =
            claim_shared_window(&state, "hook", 60, now).await.unwrap()
        else {
            panic!("the first request takes the window");
        };
        writes_down.store(true, std::sync::atomic::Ordering::Release);
        settle_shared_window(&state, "hook", stamp, previous, false).await;
        writes_down.store(false, std::sync::atomic::Ordering::Release);
        assert!(matches!(
            claim_shared_window(&state, "hook", 60, now).await.unwrap(),
            SharedWindow::Held {
                in_flight: true,
                ..
            }
        ));
    }

    /// A claim nobody settled (its replica died) is taken over once the
    /// in-flight grace has passed, though the window is still open.
    #[tokio::test]
    async fn an_abandoned_claim_is_taken_over_after_the_grace() {
        let state = crate::serve::test_support::test_state_clustered();
        let db_now = state.history().db_now().await.unwrap().timestamp_millis();
        let key = window_key("hook");
        // Inside the grace: held and in flight.
        state
            .history()
            .meta_put(&key, &format!("{}:p", db_now - 1_000))
            .await
            .unwrap();
        assert!(matches!(
            claim_shared_window(&state, "hook", 600, db_now)
                .await
                .unwrap(),
            SharedWindow::Held {
                in_flight: true,
                ..
            }
        ));
        // Past the grace, still inside the window: taken over.
        let abandoned = format!("{}:p", db_now - IN_FLIGHT_GRACE_MS - 1_000);
        state.history().meta_put(&key, &abandoned).await.unwrap();
        match claim_shared_window(&state, "hook", 600, db_now)
            .await
            .unwrap()
        {
            SharedWindow::Mine { previous, .. } => assert_eq!(previous, Some(abandoned)),
            _ => panic!("an abandoned claim is taken over"),
        }
        // A committed stamp is never taken over inside its window, however old.
        state
            .history()
            .meta_put(&key, &format!("{}:c", db_now - IN_FLIGHT_GRACE_MS - 1_000))
            .await
            .unwrap();
        assert!(matches!(
            claim_shared_window(&state, "hook", 600, db_now)
                .await
                .unwrap(),
            SharedWindow::Held {
                in_flight: false,
                ..
            }
        ));
    }

    /// A stamp in the bare form an earlier build wrote reads as committed.
    #[tokio::test]
    async fn a_plain_stamp_reads_as_committed() {
        let state = crate::serve::test_support::test_state_clustered();
        let db_now = state.history().db_now().await.unwrap().timestamp_millis();
        state
            .history()
            .meta_put(&window_key("hook"), &(db_now - 1_000).to_string())
            .await
            .unwrap();
        assert!(matches!(
            claim_shared_window(&state, "hook", 600, db_now)
                .await
                .unwrap(),
            SharedWindow::Held {
                in_flight: false,
                ..
            }
        ));
        assert_eq!(parse_stamp("12:p"), Some((12, true)));
        assert_eq!(parse_stamp("12:c"), Some((12, false)));
        assert_eq!(parse_stamp("12"), Some((12, false)));
        assert_eq!(parse_stamp("12:x"), None);
        assert_eq!(parse_stamp("x:p"), None);
    }

    #[tokio::test]
    async fn a_failed_fire_gives_the_shared_window_back() {
        let state = crate::serve::test_support::test_state_clustered();
        let now = chrono::Utc::now().timestamp_millis();
        let SharedWindow::Mine { stamp, previous } =
            claim_shared_window(&state, "hook", 60, now).await.unwrap()
        else {
            panic!("the first request takes the window");
        };
        settle_shared_window(&state, "hook", stamp, previous, false).await;
        assert!(
            matches!(
                claim_shared_window(&state, "hook", 60, now).await.unwrap(),
                SharedWindow::Mine { .. }
            ),
            "a failed fire leaves the window free"
        );
    }

    /// The window is measured on the database clock: a replica whose own
    /// clock is an hour slow still sees a fresh stamp as inside the window.
    #[tokio::test]
    async fn the_shared_window_uses_the_database_clock() {
        let state = crate::serve::test_support::test_state_clustered();
        let db_now = state.history().db_now().await.unwrap().timestamp_millis();
        let slow_local = db_now - 3_600_000;
        assert!(matches!(
            claim_shared_window(&state, "hook", 60, slow_local)
                .await
                .unwrap(),
            SharedWindow::Mine { .. }
        ));
        // Another replica with a correct clock, moments later, is inside it.
        assert!(matches!(
            claim_shared_window(&state, "hook", 60, db_now)
                .await
                .unwrap(),
            SharedWindow::Held { .. }
        ));
    }

    fn debounced_webhook(name: &str) -> crate::serve::triggers::compiled::CompiledTrigger {
        use crate::serve::triggers::spec::{PipelineRef, RunTemplate, TriggerSpec};
        crate::serve::triggers::compiled::CompiledTrigger {
            spec: TriggerSpec {
                name: name.into(),
                enabled: true,
                config: Some(PipelineRef::Path("x.yaml".into())),
                template: None,
                tenants: None,
                run: RunTemplate::default(),
                kind: TriggerKind::Webhook {
                    methods: vec!["POST".into()],
                    dedupe_header: None,
                    debounce_secs: 60,
                    content_types: crate::serve::triggers::spec::default_webhook_content_types(),
                },
            },
            webhook_path: Some(format!("/v1/triggers/{name}")),
        }
    }

    async fn post(
        state: &ServerState,
        name: &str,
    ) -> Result<(StatusCode, Json<serde_json::Value>), ServeError> {
        handle(
            State(state.clone()),
            Path(name.to_string()),
            Method::POST,
            HeaderMap::new(),
            RawQuery(None),
            String::new(),
        )
        .await
    }

    /// A request inside another replica's window: told to retry while that
    /// fire is in flight, answered `coalesced` once it committed (and then
    /// from the local window, without another history call).
    #[tokio::test]
    async fn a_request_inside_another_replicas_window_is_retried_then_coalesced() {
        let handle =
            crate::serve::triggers::health::TriggersHandle::from_compiled(&[debounced_webhook(
                "hook",
            )]);
        let state = crate::serve::test_support::clustered_state_with_triggers(handle);
        let now = chrono::Utc::now().timestamp_millis();
        // Another replica claims the shared window; its fire is in flight.
        let SharedWindow::Mine { stamp, previous } =
            claim_shared_window(&state, "hook", 60, now).await.unwrap()
        else {
            panic!("the first claim takes the window");
        };
        let err = post(&state, "hook").await.unwrap_err();
        assert!(
            matches!(&err, ServeError::Unavailable(m) if m.contains("another replica")),
            "{err:?}"
        );
        // Its fire committed: this replica coalesces, and learns the stamp.
        settle_shared_window(&state, "hook", stamp, previous, true).await;
        let (status, Json(body)) = post(&state, "hook").await.unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "coalesced");
        // Now the local window answers on its own.
        let (status, Json(body)) = post(&state, "hook").await.unwrap();
        assert_eq!(
            (status, body["status"].as_str()),
            (StatusCode::OK, Some("coalesced"))
        );
    }
}
