//! Integration tests against an in-process tokio-tungstenite server.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use faucet_core::{
    AuthProvider, AuthReference, AuthSpec, Credential, FaucetError, SharedAuthProvider, Source,
};
use faucet_source_websocket::{
    OnParseError, WebsocketAuth, WebsocketSource, WebsocketSourceConfig, WsMessageFormat,
};
use futures::{SinkExt, StreamExt};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

fn base_config(url: &str) -> WebsocketSourceConfig {
    WebsocketSourceConfig {
        url: url.to_string(),
        auth: AuthSpec::Inline(WebsocketAuth::None),
        subscribe_messages: vec![],
        message_format: WsMessageFormat::Json,
        on_parse_error: OnParseError::Fail,
        envelope: false,
        ping_interval: None,
        max_messages: None,
        idle_timeout: None,
        reconnect: false,
        reconnect_backoff: Duration::from_millis(50),
        max_reconnect_attempts: None,
        max_message_bytes: None,
        batch_size: 1000,
        connect_timeout: Duration::from_secs(30),
    }
}

/// Spawn a server that pushes `messages` then holds the connection open.
async fn spawn_pushing_server(messages: Vec<String>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            for m in messages {
                if ws.send(Message::Text(m.into())).await.is_err() {
                    return;
                }
            }
            // Keep the connection open so the client terminates via its own
            // limit, not a server close.
            loop {
                if ws.next().await.is_none() {
                    break;
                }
            }
        }
    });
    format!("ws://{addr}")
}

#[tokio::test]
async fn collects_up_to_max_messages() {
    let url = spawn_pushing_server(vec![
        r#"{"id":1}"#.into(),
        r#"{"id":2}"#.into(),
        r#"{"id":3}"#.into(),
    ])
    .await;
    let mut cfg = base_config(&url);
    cfg.max_messages = Some(3);
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let src = WebsocketSource::new(cfg).unwrap();
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0]["id"], 1);
    assert_eq!(records[2]["id"], 3);
}

#[tokio::test]
async fn idle_timeout_terminates_quiet_stream() {
    // Server pushes 2 then goes silent; idle_timeout ends the run.
    let url = spawn_pushing_server(vec![r#"{"id":1}"#.into(), r#"{"id":2}"#.into()]).await;
    let mut cfg = base_config(&url);
    cfg.idle_timeout = Some(Duration::from_millis(300));
    let src = WebsocketSource::new(cfg).unwrap();
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records.len(), 2);
}

#[tokio::test]
async fn binary_frames_base64_encoded() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = ws.send(Message::Binary(b"hello".to_vec().into())).await;
            loop {
                if ws.next().await.is_none() {
                    break;
                }
            }
        }
    });
    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.message_format = WsMessageFormat::Binary;
    cfg.max_messages = Some(1);
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let src = WebsocketSource::new(cfg).unwrap();
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0], serde_json::json!("aGVsbG8="));
}

/// `raw_string` keeps text frames as written (JSON stays text) and decodes a
/// binary frame as UTF-8 (#967).
#[tokio::test]
async fn raw_string_frames_are_kept_as_text() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = ws.send(Message::Text(r#"{"id":1}"#.into())).await;
            let _ = ws.send(Message::Text("not json".into())).await;
            let _ = ws
                .send(Message::Binary("caf\u{e9}".as_bytes().to_vec().into()))
                .await;
            while ws.next().await.is_some() {}
        }
    });
    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.message_format = WsMessageFormat::RawString;
    cfg.max_messages = Some(3);
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let records = WebsocketSource::new(cfg)
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(
        records,
        vec![
            serde_json::json!("{\"id\":1}"),
            serde_json::json!("not json"),
            serde_json::json!("caf\u{e9}"),
        ]
    );
}

#[tokio::test]
async fn envelope_mode_wraps_record() {
    let url = spawn_pushing_server(vec![r#"{"id":1}"#.into()]).await;
    let mut cfg = base_config(&url);
    cfg.envelope = true;
    cfg.max_messages = Some(1);
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let src = WebsocketSource::new(cfg).unwrap();
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records[0]["data"], serde_json::json!({"id": 1}));
    assert!(records[0]["received_at"].is_number());
    assert_eq!(records[0]["url"], url);
}

#[tokio::test]
async fn envelope_url_never_carries_query_credentials() {
    let url = spawn_pushing_server(vec![r#"{"id":1}"#.into()]).await;
    let mut cfg = base_config(&format!("{url}/feed?token=s3cret-token"));
    cfg.envelope = true;
    cfg.max_messages = Some(1);
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let src = WebsocketSource::new(cfg).unwrap();
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records[0]["url"], format!("{url}/feed"));
}

#[tokio::test]
async fn skip_drops_malformed_json() {
    let url = spawn_pushing_server(vec!["not json".into(), r#"{"id":2}"#.into()]).await;
    let mut cfg = base_config(&url);
    cfg.on_parse_error = OnParseError::Skip;
    cfg.max_messages = Some(1); // the one valid record
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let src = WebsocketSource::new(cfg).unwrap();
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["id"], 2);
}

#[tokio::test]
async fn skipped_frames_reset_idle_timeout() {
    // M9 (#146): with on_parse_error=Skip, an unparseable frame yields no
    // record but the connection is demonstrably alive — receiving any frame
    // must reset the idle timer. Here the server sends one skippable frame at
    // ~300ms (within the 400ms idle window), then a valid record at ~600ms.
    // Before the fix the skip frame didn't reset `last_message_at`, so the run
    // idle-timed-out at ~400ms and the valid record was never received (0
    // records). After the fix the skip frame resets the timer, so the run stays
    // alive long enough to receive the record.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
            let _ = ws.send(Message::Text("not json".into())).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            let _ = ws.send(Message::Text(r#"{"id":99}"#.into())).await;
            loop {
                if ws.next().await.is_none() {
                    break;
                }
            }
        }
    });
    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.on_parse_error = OnParseError::Skip;
    cfg.idle_timeout = Some(Duration::from_millis(400));
    cfg.max_messages = Some(1);
    let src = WebsocketSource::new(cfg).unwrap();
    let records = src.fetch_all().await.unwrap();
    assert_eq!(
        records.len(),
        1,
        "a skipped frame must reset idle_timeout so the later valid record is still received"
    );
    assert_eq!(records[0]["id"], 99);
}

#[tokio::test]
async fn auth_header_is_sent() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(AtomicUsize::new(0));
    let seen2 = Arc::clone(&seen);
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            // The `accept_hdr_async` callback's return type is fixed by the
            // tungstenite `Callback` trait (`Response<Option<String>>` is large
            // by value); we cannot box it here, so allow the lint test-side.
            #[allow(clippy::result_large_err)]
            let callback = |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                            resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                if req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    == Some("Bearer secret")
                {
                    seen2.store(1, Ordering::SeqCst);
                }
                Ok(resp)
            };
            let mut ws = tokio_tungstenite::accept_hdr_async(stream, callback)
                .await
                .unwrap();
            let _ = ws.send(Message::Text(r#"{"id":1}"#.into())).await;
            loop {
                if ws.next().await.is_none() {
                    break;
                }
            }
        }
    });
    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.auth = AuthSpec::Inline(WebsocketAuth::Bearer {
        token: "secret".into(),
    });
    cfg.max_messages = Some(1);
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let src = WebsocketSource::new(cfg).unwrap();
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        seen.load(Ordering::SeqCst),
        1,
        "server did not see the Authorization header"
    );
}

#[tokio::test]
async fn reconnect_resumes_after_drop() {
    // Server closes after the first message on the first connection, then
    // serves a second message on the next connection. Count connections.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut conn = 0u32;
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            conn += 1;
            let n = conn;
            tokio::spawn(async move {
                let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                // Each connection sends one message tagged with the conn number,
                // then closes (drops) to force the client to reconnect.
                let _ = ws
                    .send(Message::Text(format!(r#"{{"conn":{n}}}"#).into()))
                    .await;
                let _ = ws.close(None).await;
            });
        }
    });
    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.reconnect = true;
    cfg.reconnect_backoff = Duration::from_millis(20);
    cfg.max_messages = Some(2);
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let src = WebsocketSource::new(cfg).unwrap();
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["conn"], 1);
    assert_eq!(records[1]["conn"], 2);
}

#[tokio::test]
async fn custom_headers_auth_is_sent() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(AtomicUsize::new(0));
    let seen2 = Arc::clone(&seen);
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            // The `accept_hdr_async` callback's return type is fixed by the
            // tungstenite `Callback` trait (`Response<Option<String>>` is large
            // by value); we cannot box it here, so allow the lint test-side.
            #[allow(clippy::result_large_err)]
            let callback = |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                            resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                if req.headers().get("x-api-key").and_then(|v| v.to_str().ok()) == Some("k123") {
                    seen2.store(1, Ordering::SeqCst);
                }
                Ok(resp)
            };
            let mut ws = tokio_tungstenite::accept_hdr_async(stream, callback)
                .await
                .unwrap();
            let _ = ws.send(Message::Text(r#"{"id":1}"#.into())).await;
            loop {
                if ws.next().await.is_none() {
                    break;
                }
            }
        }
    });
    let mut headers = BTreeMap::new();
    headers.insert("x-api-key".to_string(), "k123".to_string());
    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.auth = AuthSpec::Inline(WebsocketAuth::Custom { headers });
    cfg.max_messages = Some(1);
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let src = WebsocketSource::new(cfg).unwrap();
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        seen.load(Ordering::SeqCst),
        1,
        "server did not see the custom x-api-key header"
    );
}

#[tokio::test]
async fn ping_keepalive_is_sent() {
    // Server reads incoming control frames and records whether it sees a Ping.
    // It sends no data, so the client never hits max_messages; it terminates
    // via idle_timeout. The ping_interval (~100ms) fires before idle_timeout,
    // so the server must observe a Ping.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let saw_ping = Arc::new(AtomicUsize::new(0));
    let saw_ping2 = Arc::clone(&saw_ping);
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            // Drain incoming frames; flag the first Ping we observe.
            while let Some(msg) = ws.next().await {
                match msg {
                    Ok(Message::Ping(_)) => {
                        saw_ping2.store(1, Ordering::SeqCst);
                    }
                    Ok(Message::Close(_)) | Err(_) => break,
                    _ => {}
                }
            }
        }
    });
    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.ping_interval = Some(Duration::from_millis(100));
    cfg.idle_timeout = Some(Duration::from_secs(1));
    cfg.max_messages = Some(1); // server sends nothing, so this never fires
    let src = WebsocketSource::new(cfg).unwrap();
    let _ = src.fetch_all().await.unwrap();
    assert_eq!(
        saw_ping.load(Ordering::SeqCst),
        1,
        "server did not observe a keepalive Ping within the idle window"
    );
}

// ── Shared AuthProvider tests ─────────────────────────────────────────────────

#[derive(Debug)]
struct FixedBearer(&'static str);

#[async_trait::async_trait]
impl AuthProvider for FixedBearer {
    async fn credential(&self) -> Result<Credential, FaucetError> {
        Ok(Credential::Bearer(self.0.to_string()))
    }
    fn provider_name(&self) -> &'static str {
        "fixed-bearer"
    }
}

/// Injecting a `FixedBearer` provider causes the handshake to carry the token.
#[tokio::test]
async fn injected_provider_supplies_bearer_token() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(AtomicUsize::new(0));
    let seen2 = Arc::clone(&seen);
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            #[allow(clippy::result_large_err)]
            let callback = |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                            resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                if req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    == Some("Bearer INJECTED")
                {
                    seen2.store(1, Ordering::SeqCst);
                }
                Ok(resp)
            };
            let mut ws = tokio_tungstenite::accept_hdr_async(stream, callback)
                .await
                .unwrap();
            let _ = ws
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    r#"{"id":1}"#.into(),
                ))
                .await;
            loop {
                if ws.next().await.is_none() {
                    break;
                }
            }
        }
    });

    let provider: SharedAuthProvider = Arc::new(FixedBearer("INJECTED"));
    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.max_messages = Some(1);
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let src = WebsocketSource::new(cfg)
        .unwrap()
        .with_auth_provider(provider);
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        seen.load(Ordering::SeqCst),
        1,
        "server did not see the Authorization: Bearer INJECTED header"
    );
}

/// A `{ ref: name }` auth with no provider supplied must error at connect time.
#[tokio::test]
async fn unresolved_auth_reference_errors() {
    // We need a valid WS server for the connect attempt, but the error should
    // fire before the network round-trip, so the listener never has to accept.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.auth = AuthSpec::Reference(AuthReference {
        name: "missing".into(),
    });
    cfg.max_messages = Some(1);
    cfg.idle_timeout = Some(Duration::from_millis(500));
    let src = WebsocketSource::new(cfg).unwrap();
    let err = src.fetch_all().await.unwrap_err();
    assert!(
        matches!(err, FaucetError::Auth(_)),
        "expected Auth error, got {err:?}"
    );
}

#[tokio::test]
async fn pages_flush_at_batch_size() {
    // Server pushes 5 JSON messages; batch_size=2 should yield pages of 2,2,1.
    let url = spawn_pushing_server(vec![
        r#"{"id":1}"#.into(),
        r#"{"id":2}"#.into(),
        r#"{"id":3}"#.into(),
        r#"{"id":4}"#.into(),
        r#"{"id":5}"#.into(),
    ])
    .await;
    let mut cfg = base_config(&url);
    cfg.batch_size = 2;
    cfg.max_messages = Some(5);
    cfg.idle_timeout = Some(Duration::from_secs(1));
    let src = WebsocketSource::new(cfg).unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = src.stream_pages(&ctx, 2);
    let mut page_sizes = Vec::new();
    let mut total = 0usize;
    while let Some(page) = pages.next().await {
        let page = page.unwrap();
        total += page.records.len();
        assert_eq!(
            page.bookmark,
            Some(serde_json::json!({"received": total})),
            "every page carries the flush-only bookmark"
        );
        page_sizes.push(page.records.len());
    }
    assert_eq!(total, 5, "all 5 records must arrive");
    assert!(
        page_sizes.len() >= 2,
        "batch_size=2 over 5 records must produce multiple pages, got {page_sizes:?}"
    );
    assert_eq!(page_sizes, vec![2, 2, 1]);
}

/// A shared provider whose current token the server has revoked: `invalidate`
/// refreshes it unless a newer one was already handed out (#789 API-06).
#[derive(Debug, Default)]
struct RevokedThenRefreshed {
    token: std::sync::Mutex<u32>,
}

#[async_trait::async_trait]
impl AuthProvider for RevokedThenRefreshed {
    async fn credential(&self) -> Result<Credential, FaucetError> {
        Ok(Credential::Bearer(format!(
            "t{}",
            self.token.lock().unwrap()
        )))
    }
    async fn invalidate(&self, stale: &Credential) -> Result<Credential, FaucetError> {
        let mut t = self.token.lock().unwrap();
        let current = format!("t{t}");
        if !matches!(stale, Credential::Bearer(s) if *s != current) {
            *t += 1;
        }
        Ok(Credential::Bearer(format!("t{t}")))
    }
    fn provider_name(&self) -> &'static str {
        "revoked-then-refreshed"
    }
}

/// A handshake rejected with `401` re-authenticates the shared provider and
/// connects again with the fresh token.
#[tokio::test]
#[allow(clippy::result_large_err)]
async fn a_rejected_handshake_refreshes_the_shared_token() {
    use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let accepted = tokio_tungstenite::accept_hdr_async(
                stream,
                |req: &Request, resp: Response| -> Result<Response, ErrorResponse> {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok());
                    if auth == Some("Bearer t1") {
                        Ok(resp)
                    } else {
                        let mut reject = ErrorResponse::new(None);
                        *reject.status_mut() =
                            tokio_tungstenite::tungstenite::http::StatusCode::UNAUTHORIZED;
                        Err(reject)
                    }
                },
            )
            .await;
            if let Ok(mut ws) = accepted {
                let _ = ws.send(Message::Text(r#"{"id":1}"#.into())).await;
                while ws.next().await.is_some() {}
            }
        }
    });

    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.max_messages = Some(1);
    cfg.idle_timeout = Some(Duration::from_secs(5));
    let src = WebsocketSource::new(cfg)
        .unwrap()
        .with_auth_provider(Arc::new(RevokedThenRefreshed::default()));
    let records = src.fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
}

/// A server that completes the upgrade, then closes with `code`.
async fn spawn_accept_then_close(
    code: u16,
) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = std::sync::Arc::new(AtomicUsize::new(0));
    let seen = accepted.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            seen.fetch_add(1, Ordering::SeqCst);
            if let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await {
                let _ = ws
                    .close(Some(CloseFrame {
                        code: code.into(),
                        reason: "nope".into(),
                    }))
                    .await;
            }
        }
    });
    (format!("ws://{addr}/feed"), accepted)
}

/// API-33: a server that accepts the handshake and then closes used to reset
/// the attempt counter every time, so the cap never tripped.
#[tokio::test]
async fn accept_then_close_loops_hit_the_reconnect_cap() {
    let (url, accepted) = spawn_accept_then_close(1011).await;
    let mut cfg = base_config(&url);
    cfg.reconnect = true;
    cfg.reconnect_backoff = Duration::from_millis(5);
    cfg.max_reconnect_attempts = Some(2);
    cfg.idle_timeout = Some(Duration::from_secs(30));
    let source = WebsocketSource::new(cfg).unwrap();
    let err = tokio::time::timeout(Duration::from_secs(20), source.fetch_all())
        .await
        .expect("must not loop forever")
        .unwrap_err();
    assert!(err.to_string().contains("max_reconnect_attempts"), "{err}");
    assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 3);
}

/// API-33: a policy / application close rejects the session; reconnecting
/// cannot fix it.
#[tokio::test]
async fn a_rejecting_close_code_is_fatal() {
    let (url, accepted) = spawn_accept_then_close(4001).await;
    let mut cfg = base_config(&url);
    cfg.reconnect = true;
    cfg.idle_timeout = Some(Duration::from_secs(30));
    let err = WebsocketSource::new(cfg)
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("4001"), "{err}");
    assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// API-34 / API-53: a peer that accepts TCP and never answers the upgrade
/// times out, and the error never carries the URL's query token.
#[tokio::test]
async fn a_stalled_upgrade_times_out_without_leaking_the_url_query() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((s, _)) = listener.accept().await {
            held.push(s);
        }
    });
    let mut cfg = base_config(&format!("ws://{addr}/feed?token=s3cret"));
    cfg.connect_timeout = Duration::from_millis(300);
    cfg.max_messages = Some(1);
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        WebsocketSource::new(cfg).unwrap().fetch_all(),
    )
    .await
    .expect("connect must time out")
    .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("timed out"), "{msg}");
    assert!(!msg.contains("s3cret"), "{msg}");
}

#[derive(Default)]
struct CapturingSink(std::sync::Mutex<Vec<serde_json::Value>>);

#[async_trait::async_trait]
impl faucet_core::Sink for CapturingSink {
    async fn write_batch(&self, records: &[serde_json::Value]) -> Result<usize, FaucetError> {
        self.0.lock().unwrap().extend(records.iter().cloned());
        Ok(records.len())
    }
}

#[tokio::test]
async fn a_cancelled_run_writes_the_buffered_tail() {
    let url = spawn_pushing_server(vec![
        r#"{"id":1}"#.into(),
        r#"{"id":2}"#.into(),
        r#"{"id":3}"#.into(),
    ])
    .await;
    let mut cfg = base_config(&url);
    cfg.idle_timeout = Some(Duration::from_secs(60));
    let src = WebsocketSource::new(cfg).unwrap();
    let sink = CapturingSink::default();
    let token = faucet_core::CancellationToken::new();
    let pipeline = faucet_core::Pipeline::new(&src, &sink).with_cancel(token.clone());
    let cancel_later = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        token.cancel();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(pipeline.run(), cancel_later)
    })
    .await
    .expect("a cancelled run ends promptly");
    assert_eq!(result.unwrap().records_written, 3);
    let ids: Vec<i64> = sink
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![1, 2, 3]);
}

#[tokio::test]
async fn a_cancel_during_a_reconnect_wait_ends_the_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    drop(listener);
    let mut cfg = base_config(&url);
    cfg.reconnect = true;
    cfg.reconnect_backoff = Duration::from_secs(30);
    cfg.idle_timeout = Some(Duration::from_secs(600));
    let src = WebsocketSource::new(cfg).unwrap();
    let token = faucet_core::CancellationToken::new();
    assert!(src.set_cancel(token.clone()));
    let ctx = std::collections::HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1000);
    let canceller = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        token.cancel();
    });
    let next = tokio::time::timeout(Duration::from_secs(10), pages.next())
        .await
        .expect("the reconnect wait is cut short by the cancel");
    assert!(next.is_none(), "nothing was buffered: {next:?}");
    canceller.await.unwrap();
}

#[tokio::test]
async fn a_cancel_before_streaming_yields_nothing() {
    let url = spawn_pushing_server(vec![r#"{"id":1}"#.into()]).await;
    let mut cfg = base_config(&url);
    cfg.idle_timeout = Some(Duration::from_secs(60));
    let src = WebsocketSource::new(cfg).unwrap();
    let token = faucet_core::CancellationToken::new();
    token.cancel();
    assert!(src.set_cancel(token));
    let ctx = std::collections::HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1000);
    let next = tokio::time::timeout(Duration::from_secs(5), pages.next())
        .await
        .expect("ends at once");
    assert!(next.is_none());
}

/// Messages received before the connection ends in an error are emitted
/// before the error, as they are on a cancel.
#[tokio::test]
async fn buffered_messages_are_emitted_before_a_closing_error() {
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            for i in 0..3 {
                ws.send(Message::Text(format!("{{\"n\":{i}}}").into()))
                    .await
                    .unwrap();
            }
            let _ = ws
                .close(Some(CloseFrame {
                    code: 1001u16.into(),
                    reason: "going away".into(),
                }))
                .await;
        }
    });
    let mut cfg = base_config(&format!("ws://{addr}"));
    cfg.idle_timeout = Some(Duration::from_secs(30));
    let source = WebsocketSource::new(cfg).unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1000);
    let first = pages.next().await.expect("a page").expect("buffered page");
    assert_eq!(first.records.len(), 3);
    let err = pages.next().await.expect("then the error").unwrap_err();
    assert!(err.to_string().contains("reconnect=false"), "{err}");
}

/// A sink counting rows and `flush` calls.
#[derive(Default)]
struct FlushCounter {
    rows: AtomicUsize,
    flushes: AtomicUsize,
}

#[async_trait::async_trait]
impl faucet_core::Sink for FlushCounter {
    async fn write_batch(&self, records: &[serde_json::Value]) -> Result<usize, FaucetError> {
        self.rows.fetch_add(records.len(), Ordering::SeqCst);
        Ok(records.len())
    }

    async fn flush(&self) -> Result<(), FaucetError> {
        self.flushes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// The source under a fixed state key, as the CLI runs it.
struct Keyed(WebsocketSource);

#[async_trait::async_trait]
impl Source for Keyed {
    async fn fetch_with_context(
        &self,
        context: &std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<Vec<serde_json::Value>, FaucetError> {
        Source::fetch_with_context(&self.0, context).await
    }

    fn stream_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, serde_json::Value>,
        batch_size: usize,
    ) -> std::pin::Pin<
        Box<dyn futures::Stream<Item = Result<faucet_core::StreamPage, FaucetError>> + Send + 'a>,
    > {
        self.0.stream_pages(context, batch_size)
    }

    async fn apply_start_bookmark(&self, bookmark: serde_json::Value) -> Result<(), FaucetError> {
        self.0.apply_start_bookmark(bookmark).await
    }

    fn connector_name(&self) -> &'static str {
        self.0.connector_name()
    }

    fn state_key(&self) -> Option<String> {
        Some("ws-feed".into())
    }
}

/// Each page makes the pipeline flush the sink and store the flush bookmark;
/// a later run ignores it and takes the feed from where it now is.
#[tokio::test]
async fn every_page_flushes_the_sink_and_a_stored_bookmark_is_not_resumed() {
    let store: Arc<dyn faucet_core::StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
    for _ in 0..2 {
        let messages = (1..=5).map(|i| format!(r#"{{"id":{i}}}"#)).collect();
        let url = spawn_pushing_server(messages).await;
        let mut cfg = base_config(&url);
        cfg.batch_size = 2;
        cfg.max_messages = Some(5);
        cfg.idle_timeout = Some(Duration::from_secs(5));
        let source = Keyed(WebsocketSource::new(cfg).unwrap());
        let sink = FlushCounter::default();
        faucet_core::Pipeline::new(&source, &sink)
            .with_state_store(store.clone())
            .run()
            .await
            .unwrap();
        assert_eq!(sink.rows.load(Ordering::SeqCst), 5);
        assert!(sink.flushes.load(Ordering::SeqCst) >= 3);
        let stored = store.get("ws-feed").await.unwrap().expect("stored");
        assert!(stored.to_string().contains("received"), "{stored}");
    }
}

/// A slow feed yields a partial page after a few seconds instead of holding
/// it until a full page arrives.
#[tokio::test]
async fn a_partial_page_is_yielded_while_the_feed_is_quiet() {
    let url = spawn_pushing_server(vec![r#"{"id":1}"#.into()]).await;
    let mut cfg = base_config(&url);
    cfg.batch_size = 1000;
    cfg.idle_timeout = Some(Duration::from_secs(60));
    let src = WebsocketSource::new(cfg).unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1000);
    let page = tokio::time::timeout(Duration::from_secs(15), pages.next())
        .await
        .expect("a partial page before the idle timeout")
        .expect("a page")
        .unwrap();
    assert_eq!(page.records.len(), 1);
    assert_eq!(page.bookmark, Some(serde_json::json!({"received": 1})));
}

#[tokio::test]
async fn dataset_uri_drops_url_credentials() {
    let mut cfg = base_config("ws://user:s3cret@127.0.0.1:9/feed");
    cfg.max_messages = Some(1);
    let source = WebsocketSource::new(cfg).unwrap();
    let uri = source.dataset_uri();
    assert!(!uri.contains("s3cret"), "{uri}");
    assert!(uri.contains("127.0.0.1:9/feed"), "{uri}");
}

/// A server that sends `frames`, drops the connection and then stops
/// listening, so every replacement handshake is refused.
async fn spawn_send_drop_then_vanish(frames: Vec<String>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            for m in frames {
                let _ = ws.send(Message::Text(m.into())).await;
            }
            let _ = ws.flush().await;
        }
        drop(listener);
    });
    format!("ws://{addr}")
}

/// The records buffered before a reconnect gap are delivered, and the later
/// connect failure ends the read with an error (R92).
#[tokio::test]
async fn partial_page_is_delivered_before_a_failed_reconnect() {
    let url = spawn_send_drop_then_vanish(vec![r#"{"id":1}"#.into(), r#"{"id":2}"#.into()]).await;
    let mut cfg = base_config(&url);
    cfg.reconnect = true;
    cfg.reconnect_backoff = Duration::from_millis(10);
    cfg.max_reconnect_attempts = Some(1);
    cfg.idle_timeout = Some(Duration::from_secs(30));
    let src = WebsocketSource::new(cfg).unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1000);
    let mut got = Vec::new();
    let mut failed = false;
    while let Some(page) = tokio::time::timeout(Duration::from_secs(20), pages.next())
        .await
        .expect("the read ends")
    {
        match page {
            Ok(p) => got.extend(p.records),
            Err(_) => failed = true,
        }
    }
    assert_eq!(got.len(), 2, "the buffered tail survives: {got:?}");
    assert!(failed, "the exhausted reconnect is still an error");
}

/// With `reconnect: false` the closing error still follows the flushed tail.
#[tokio::test]
async fn reconnect_false_terminal_error_still_flushes() {
    let url = spawn_send_drop_then_vanish(vec![r#"{"id":1}"#.into()]).await;
    let mut cfg = base_config(&url);
    cfg.reconnect = false;
    cfg.idle_timeout = Some(Duration::from_secs(30));
    let src = WebsocketSource::new(cfg).unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1000);
    let mut got = 0;
    let mut failed = false;
    while let Some(page) = tokio::time::timeout(Duration::from_secs(20), pages.next())
        .await
        .expect("the read ends")
    {
        match page {
            Ok(p) => got += p.records.len(),
            Err(_) => failed = true,
        }
    }
    assert_eq!(got, 1);
    assert!(failed);
}

/// The tail is flushed at the gap, before the backoff sleep, so a cancel that
/// lands during the backoff cannot lose it.
#[tokio::test]
async fn partial_page_is_flushed_before_reconnect_backoff() {
    let url = spawn_send_drop_then_vanish(vec![r#"{"id":1}"#.into()]).await;
    let mut cfg = base_config(&url);
    cfg.reconnect = true;
    cfg.reconnect_backoff = Duration::from_secs(60);
    cfg.idle_timeout = Some(Duration::from_secs(600));
    let src = WebsocketSource::new(cfg).unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1000);
    let first = tokio::time::timeout(Duration::from_secs(10), pages.next())
        .await
        .expect("the tail arrives without waiting out the backoff")
        .expect("a page")
        .expect("ok");
    assert_eq!(first.records.len(), 1);
}
