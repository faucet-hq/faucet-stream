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
    let mut shared_stamp: Option<Option<String>> = None;
    if let Some(a) = armed.as_mut() {
        match claim_shared_window(&state, &name, debounce_secs, a.at).await? {
            SharedWindow::Mine { previous } => shared_stamp = Some(previous),
            SharedWindow::NotShared => {}
            SharedWindow::Held(stamp) => {
                // Another replica fired inside the window. Undo the local arm,
                // then learn the stored stamp so the rest of the window is
                // answered here without another history call.
                drop(armed.take());
                state.triggers().adopt_stamp(&name, stamp);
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
                // A fire that did not go through gives the shared window back,
                // only while the stamp is still this request's.
                if !a.committed
                    && let Some(previous) = shared_stamp
                {
                    release_shared_window(&state, &a.name, a.at, previous).await;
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

/// What the cluster-wide window said about a request the local window let through.
enum SharedWindow {
    /// The history is not shared: the local window is the whole answer.
    NotShared,
    /// This request's stamp was stored; `previous` is what it replaced.
    Mine { previous: Option<String> },
    /// Another replica's stamp (ms) is inside the window.
    Held(i64),
}

/// Take the cluster-wide window with a compare-and-set on the history, or
/// learn that another replica holds it. A history error answers 503: nothing
/// is admitted that the cluster cannot arbitrate.
async fn claim_shared_window(
    state: &ServerState,
    name: &str,
    debounce_secs: u64,
    now_ms: i64,
) -> Result<SharedWindow, ServeError> {
    if !state.persistent_history() && !state.cluster().enabled() {
        return Ok(SharedWindow::NotShared);
    }
    let window_ms = (debounce_secs as i64).saturating_mul(1000);
    let key = window_key(name);
    let unavailable = |e: crate::serve::history::HistoryError| {
        ServeError::Unavailable(format!("webhook trigger '{name}': {e}"))
    };
    for _ in 0..3 {
        let stored = state.history().meta_get(&key).await.map_err(unavailable)?;
        if let Some(stamp) = stored.as_deref().and_then(|s| s.parse::<i64>().ok())
            && now_ms.saturating_sub(stamp) < window_ms
            && stamp <= now_ms.saturating_add(window_ms)
        {
            return Ok(SharedWindow::Held(stamp));
        }
        if state
            .history()
            .meta_compare_and_set(&key, stored.as_deref(), &now_ms.to_string())
            .await
            .map_err(unavailable)?
        {
            return Ok(SharedWindow::Mine { previous: stored });
        }
    }
    Err(ServeError::Unavailable(format!(
        "webhook trigger '{name}': the debounce window kept changing; retry shortly"
    )))
}

/// Give the shared window back after a fire that did not go through: the
/// stamp returns to what it replaced, but only while it is still ours.
async fn release_shared_window(state: &ServerState, name: &str, at: i64, previous: Option<String>) {
    let restored = previous.unwrap_or_else(|| i64::MIN.to_string());
    let _ = state
        .history()
        .meta_compare_and_set(&window_key(name), Some(&at.to_string()), &restored)
        .await;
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
}
