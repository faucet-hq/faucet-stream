//! `GET /v1/runs/{id}/logs` — a run's captured log lines.
//!
//! Default (no `format`): a Server-Sent Events stream that replays the ephemeral
//! ring then forwards the live tail until the run ends. With `?format=jsonl` or
//! `?format=text` (#529): the **persisted** logs from the history backend,
//! paginated with `?after=<seq>&limit=<n>` — fetchable any time after the run
//! ends, past the SSE drain window. Thin glue over [`crate::serve::logs`] and
//! `RunHistory::list_run_logs`.

use crate::serve::error::ServeError;
use crate::serve::logs::{LogEvent, log_events};
use crate::serve::state::ServerState;
use axum::extract::{Path, Query, State};
use axum::response::sse::{Event, KeepAlive};
use axum::response::{IntoResponse, Response, Sse};
use futures::StreamExt;
use serde::Deserialize;
use std::time::Duration;
use tokio::sync::broadcast;

/// Keep-alive comment interval — defeats idle-timeout proxies on a quiet stream.
const KEEP_ALIVE_SECS: u64 = 15;

/// Default / maximum page size for the persisted-log read.
const DEFAULT_LOG_LIMIT: usize = 1_000;
const MAX_LOG_LIMIT: usize = 10_000;

/// Query params for `GET /v1/runs/{id}/logs`.
#[derive(Debug, Deserialize)]
pub struct LogQuery {
    /// `jsonl` / `text` select the persisted read; absent = the SSE stream.
    #[serde(default)]
    pub format: Option<String>,
    /// Return only lines with `seq > after` (persisted read pagination).
    #[serde(default)]
    pub after: Option<u64>,
    /// Max lines per page (persisted read), capped at `MAX_LOG_LIMIT`.
    #[serde(default)]
    pub limit: Option<usize>,
}

/// `GET /v1/runs/{id}/logs`.
///
/// - Default → `text/event-stream`: `event: log` / `truncated` / `end`.
/// - `?format=jsonl` → `application/x-ndjson`, one `{seq,ts,level,line}` per line,
///   oldest-first, `?after`/`?limit` paginated; a trailing `{"truncated":true}`
///   record when earlier lines were dropped by the per-run cap.
/// - `?format=text` → `text/plain`, the lines concatenated.
///
/// 404 if the run is entirely unknown.
pub async fn stream_logs(
    State(state): State<ServerState>,
    axum::extract::Extension(actor): axum::extract::Extension<crate::serve::rbac::AuthContext>,
    Path(id): Path<String>,
    Query(q): Query<LogQuery>,
) -> Result<Response, ServeError> {
    crate::serve::handlers::runs::ensure_visible(&state, &actor, &id).await?;
    match q.format.as_deref() {
        None => stream_logs_sse(state, id).await,
        Some("jsonl") | Some("text") => persisted_logs(state, id, q).await,
        Some(other) => Err(ServeError::BadConfig(format!(
            "unknown log format '{other}'; use 'jsonl' or 'text' (or omit for the SSE stream)"
        ))),
    }
}

/// The persisted (durable) log read (#529).
async fn persisted_logs(
    state: ServerState,
    id: String,
    q: LogQuery,
) -> Result<Response, ServeError> {
    // A completely unknown run is a 404 (mirrors the SSE path).
    let rec = state
        .history()
        .get(&id)
        .await
        .map_err(ServeError::from)?
        .ok_or(ServeError::NotFound)?;
    let limit = q.limit.unwrap_or(DEFAULT_LOG_LIMIT).clamp(1, MAX_LOG_LIMIT);
    // Ask for one more line than the page holds, so "is there more" is known
    // (#1168, R413).
    let mut page = state
        .history()
        .list_run_logs(&id, q.after, limit + 1)
        .await
        .map_err(ServeError::from)?;
    let more = page.lines.len() > limit;
    page.lines.truncate(limit);
    let last_seq = page.lines.last().map(|l| l.seq);
    // The local copy aged out (#806): point at the log service instead of
    // answering with nothing, but only for a finished run that captured logs
    // (#1168, R414).
    let aged_out_link = if page.lines.is_empty() && q.after.is_none() {
        aged_out_link(&state, &rec).await
    } else {
        None
    };

    if q.format.as_deref() == Some("text") {
        let mut body = String::new();
        for l in &page.lines {
            body.push_str(&l.line);
            body.push('\n');
        }
        if page.truncated {
            body.push_str("… (earlier lines truncated: per-run cap reached)\n");
        }
        if let Some(link) = &aged_out_link {
            body.push_str(&format!(
                "The local copy of this run's logs has aged out; view them in the log service: {link}\n"
            ));
        }
        let mut resp = (
            [(
                axum::http::header::CONTENT_TYPE,
                "text/plain; charset=utf-8",
            )],
            body,
        )
            .into_response();
        continuation_headers(&mut resp, last_seq, more);
        return Ok(resp);
    }

    // jsonl (NDJSON): one JSON object per line, then a trailing truncation marker.
    let mut body = String::new();
    for l in &page.lines {
        body.push_str(&serde_json::to_string(l).unwrap_or_default());
        body.push('\n');
    }
    if page.truncated {
        body.push_str(r#"{"truncated":true}"#);
        body.push('\n');
    }
    if let Some(link) = aged_out_link {
        body.push_str(&serde_json::json!({"aged_out": true, "link": link}).to_string());
        body.push('\n');
    }
    let mut resp = (
        [(axum::http::header::CONTENT_TYPE, "application/x-ndjson")],
        body,
    )
        .into_response();
    continuation_headers(&mut resp, last_seq, more);
    Ok(resp)
}

/// `X-Faucet-Last-Seq` / `X-Faucet-More`: how a plain-text page continues (its
/// body carries no sequence numbers).
fn continuation_headers(resp: &mut Response, last_seq: Option<u64>, more: bool) {
    let headers = resp.headers_mut();
    if let Some(seq) = last_seq
        && let Ok(v) = axum::http::HeaderValue::from_str(&seq.to_string())
    {
        headers.insert("x-faucet-last-seq", v);
    }
    headers.insert(
        "x-faucet-more",
        axum::http::HeaderValue::from_static(if more { "true" } else { "false" }),
    );
}

/// The log-service link for a run whose local logs aged out: the run is
/// finished, it captured logs, and a link template is configured. A queued or
/// running run, or one that never captured a line, has no logs to have aged
/// out.
async fn aged_out_link(
    state: &ServerState,
    rec: &crate::serve::history::RunRecord,
) -> Option<String> {
    if !rec.status.is_terminal() {
        return None;
    }
    let link = state.log_export().link(rec)?;
    let captured =
        match crate::serve::log_export::LogExport::delivery(state.history().as_ref(), &rec.run_id)
            .await
        {
            Ok((row, st)) => row.is_some() || st.total_seq.is_some() || st.dropped_lines > 0,
            Err(_) => false,
        };
    captured.then_some(link)
}

/// The live SSE stream (unchanged behavior).
async fn stream_logs_sse(state: ServerState, id: String) -> Result<Response, ServeError> {
    let (snapshot, rx, ended) = match state.log_hub().reader(&id) {
        Some(reader) => reader,
        None => {
            // No buffer: 404 for an unknown run, or an immediate `end` for a known
            // run whose logs have already been dropped after the drain window.
            let known = state
                .history()
                .get(&id)
                .await
                .map_err(ServeError::from)?
                .is_some();
            if !known {
                return Err(ServeError::NotFound);
            }
            // The local copy aged out (#806): lead with the log-service link,
            // for a finished run that captured logs (#1168, R414).
            let link = match state.history().get(&id).await {
                Ok(Some(rec)) => aged_out_link(&state, &rec).await,
                _ => None,
            };
            if let Some(link) = link {
                let persisted = state
                    .history()
                    .list_run_logs(&id, None, 1)
                    .await
                    .map(|p| p.lines.is_empty())
                    .unwrap_or(false);
                if persisted {
                    let ev = futures::stream::iter(vec![
                        Ok::<Event, std::convert::Infallible>(
                            Event::default().event("link").data(link),
                        ),
                        Ok(to_sse_event(LogEvent::End)),
                    ]);
                    return Ok(Sse::new(ev)
                        .keep_alive(KeepAlive::new().interval(Duration::from_secs(KEEP_ALIVE_SECS)))
                        .into_response());
                }
            }
            // A dropped sender's receiver is never polled (ended == true).
            (Vec::new(), broadcast::channel(1).1, true)
        }
    };

    let stream = log_events(snapshot, rx, ended)
        .map(|ev| Ok::<Event, std::convert::Infallible>(to_sse_event(ev)));
    Ok(Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(KEEP_ALIVE_SECS)))
        .into_response())
}

/// Map an internal [`LogEvent`] to an SSE wire event.
fn to_sse_event(ev: LogEvent) -> Event {
    match ev {
        LogEvent::Log(line) => Event::default().event("log").data(line),
        LogEvent::Truncated(n) => Event::default().event("truncated").data(format!(
            "{n} log line(s) dropped; rely on the persisted logs (?format=jsonl) or the centralized log sink"
        )),
        LogEvent::End => Event::default().event("end").data("done"),
    }
}
