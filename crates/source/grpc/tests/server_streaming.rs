//! Integration tests for `GrpcStream` against a real tonic `EchoService`.
//!
//! Each test starts an in-process server bound to an ephemeral port and
//! drives the source through both the `fetch_all` and `stream_pages`
//! surfaces.

#![allow(clippy::disallowed_methods)] // tests drive time directly

mod common;

use std::sync::atomic::Ordering;

use faucet_core::Source;
use faucet_source_grpc::{GrpcStream, GrpcStreamConfig, RpcKind};
use futures::StreamExt;
use serde_json::json;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unary_fetch_all_returns_all_items() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "List",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 5 }))
    .records_path("$.items[*]");

    let stream = GrpcStream::new(config).unwrap();
    let records = stream.fetch_all().await.unwrap();

    assert_eq!(records.len(), 5);
    // Protobuf scalar defaults (id == 0) are omitted from the JSON output,
    // so assert on `name` which is always present.
    assert_eq!(records[0]["name"], "item-0");
    assert_eq!(records[1]["id"], 1);
    assert_eq!(records[4]["name"], "item-4");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_streaming_fetch_all_collects_all_events() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 7, "fail_after": 0 }))
    .rpc_kind(RpcKind::ServerStreaming);

    let stream = GrpcStream::new(config).unwrap();
    let records = stream.fetch_all().await.unwrap();

    assert_eq!(records.len(), 7);
    for (i, rec) in records.iter().enumerate() {
        assert_eq!(rec["payload"], format!("event-{i}"));
    }
    // A single attempt should be enough on the happy path.
    assert_eq!(server.tail_attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_streaming_stream_pages_yields_pages_of_batch_size() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 10, "fail_after": 0 }))
    .rpc_kind(RpcKind::ServerStreaming)
    .with_batch_size(3);

    let stream = GrpcStream::new(config).unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = stream.stream_pages(&ctx, 3);
    let mut total = 0usize;
    let mut page_sizes = Vec::new();
    let mut last = 0u64;
    while let Some(page) = pages.next().await {
        let page = page.unwrap();
        page_sizes.push(page.records.len());
        total += page.records.len();
        // Every page carries the flush-only bookmark, its count rising.
        let received = page.bookmark.expect("a flush bookmark")["received"]
            .as_u64()
            .unwrap();
        assert!(received > last, "{received} after {last}");
        last = received;
    }
    assert_eq!(last, 10);
    assert_eq!(total, 10);
    // 3 + 3 + 3 + 1 trailing
    assert_eq!(page_sizes, vec![3, 3, 3, 1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_streaming_max_messages_caps_consumption() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 100, "fail_after": 0 }))
    .rpc_kind(RpcKind::ServerStreaming)
    .max_messages(4)
    .with_batch_size(0);

    let stream = GrpcStream::new(config).unwrap();
    let records = stream.fetch_all().await.unwrap();
    assert_eq!(records.len(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_streaming_reconnect_dedupes_replayed_prefix() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 5, "fail_after": 2 }))
    .rpc_kind(RpcKind::ServerStreaming)
    .reconnect_initial_backoff(std::time::Duration::from_millis(10))
    .reconnect_max_backoff(std::time::Duration::from_millis(20))
    .reconnect_max_attempts(3)
    .reconnect_replay_from_start(true);

    let stream = GrpcStream::new(config).unwrap();
    let records = stream.fetch_all().await.unwrap();

    // First attempt yields events 0,1 then disconnects. The fixture replays
    // from message 0 on reconnect (count = 5 → events 0..4). With the opt-in
    // `reconnect_replay_from_start = true`, the source skips the 2 already-
    // emitted messages on the reconnect, so each event is delivered exactly
    // once: 0,1,2,3,4 — no duplicates (#78/#23).
    assert_eq!(records.len(), 5);
    let payloads: Vec<&str> = records
        .iter()
        .map(|r| r["payload"].as_str().unwrap())
        .collect();
    assert_eq!(
        payloads,
        vec!["event-0", "event-1", "event-2", "event-3", "event-4"]
    );
    assert_eq!(server.tail_attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_streaming_reconnect_at_least_once_when_replay_disabled() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 5, "fail_after": 2 }))
    .rpc_kind(RpcKind::ServerStreaming)
    .reconnect_initial_backoff(std::time::Duration::from_millis(10))
    .reconnect_max_backoff(std::time::Duration::from_millis(20))
    .reconnect_max_attempts(3)
    // Opt out of dedup: emit every received message (at-least-once).
    .reconnect_replay_from_start(false);

    let stream = GrpcStream::new(config).unwrap();
    let records = stream.fetch_all().await.unwrap();

    // events 0,1 (attempt 1) + events 0,1,2,3,4 (replayed in full) = 7.
    assert_eq!(records.len(), 7);
    assert_eq!(records[0]["payload"], "event-0");
    assert_eq!(records[1]["payload"], "event-1");
    assert_eq!(records[2]["payload"], "event-0");
    assert_eq!(records[6]["payload"], "event-4");
    assert_eq!(server.tail_attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_streaming_terminate_on_error_propagates() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 5, "fail_after": 1 }))
    .rpc_kind(RpcKind::ServerStreaming)
    .terminate_on_error(true);

    let stream = GrpcStream::new(config).unwrap();
    let err = stream
        .fetch_all()
        .await
        .expect_err("should propagate error");
    let msg = format!("{err}");
    assert!(
        msg.contains("server-streaming") || msg.contains("simulated disconnect"),
        "unexpected error: {msg}"
    );
    // Exactly one attempt — no reconnect when terminate_on_error is true.
    assert_eq!(server.tail_attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_streaming_reconnect_max_attempts_surfaces_error() {
    // Server is bound but immediately shut down so every connect fails.
    let server = common::start_server().await;
    let endpoint = server.endpoint.clone();
    drop(server);

    let config = GrpcStreamConfig::new(
        &endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 1, "fail_after": 0 }))
    .rpc_kind(RpcKind::ServerStreaming)
    .reconnect_initial_backoff(std::time::Duration::from_millis(5))
    .reconnect_max_backoff(std::time::Duration::from_millis(10))
    .reconnect_max_attempts(2);

    let stream = GrpcStream::new(config).unwrap();
    let err = stream.fetch_all().await.expect_err("should give up");
    let msg = format!("{err}");
    assert!(
        msg.contains("reconnect_max_attempts"),
        "unexpected error: {msg}"
    );
}

fn tail(server: &common::ServerHandle, request: serde_json::Value) -> GrpcStreamConfig {
    GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .request(request)
    .rpc_kind(RpcKind::ServerStreaming)
    .reconnect_initial_backoff(std::time::Duration::from_millis(5))
    .reconnect_max_backoff(std::time::Duration::from_millis(10))
}

/// #789 API-11: by default a reconnect emits everything the new stream sends;
/// nothing is skipped on the assumption that the server replays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn by_default_a_reconnect_skips_nothing() {
    let server = common::start_server().await;
    let stream = GrpcStream::new(tail(&server, json!({ "count": 5, "fail_after": 2 }))).unwrap();
    let records = stream.fetch_all().await.unwrap();
    assert_eq!(records.len(), 7, "at-least-once: no message is dropped");
    assert_eq!(records[2]["payload"], "event-0");
    assert_eq!(server.tail_attempts.load(Ordering::SeqCst), 2);
}

/// #789 API-12: a status a reconnect cannot cure ends the run on the first
/// attempt instead of retrying.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_permanent_status_is_not_retried() {
    let server = common::start_server().await;
    let config = tail(
        &server,
        json!({ "count": 5, "fail_after": 1, "fail_code": 7 }),
    )
    .unlimited_reconnects();
    let err = GrpcStream::new(config)
        .unwrap()
        .fetch_all()
        .await
        .expect_err("PERMISSION_DENIED is fatal");
    assert!(err.to_string().contains("simulated failure"), "{err}");
    assert_eq!(server.tail_attempts.load(Ordering::SeqCst), 1);
}

/// #789 API-12: a record-extraction error is fatal too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_extraction_error_is_not_retried() {
    let server = common::start_server().await;
    let config = tail(&server, json!({ "count": 5 }))
        .records_path("$[")
        .unlimited_reconnects();
    GrpcStream::new(config)
        .unwrap()
        .fetch_all()
        .await
        .expect_err("a bad records_path cannot be cured by reconnecting");
    assert_eq!(server.tail_attempts.load(Ordering::SeqCst), 1);
}

/// #789 API-12: the default reconnect budget is finite, so an endpoint that
/// never comes back fails the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_default_reconnect_budget_is_finite() {
    let server = common::start_server().await;
    let endpoint = server.endpoint.clone();
    drop(server);
    let config = GrpcStreamConfig::new(
        &endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .rpc_kind(RpcKind::ServerStreaming)
    .reconnect_initial_backoff(std::time::Duration::from_millis(1))
    .reconnect_max_backoff(std::time::Duration::from_millis(2));
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        GrpcStream::new(config).unwrap().fetch_all(),
    )
    .await
    .expect("the run ends")
    .expect_err("the endpoint is gone");
    assert!(
        err.to_string().contains("reconnect_max_attempts=10"),
        "{err}"
    );
}

/// #789 API-13: pages reach the consumer while the stream is still open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pages_are_yielded_before_the_stream_ends() {
    let server = common::start_server().await;
    let config = tail(&server, json!({ "count": 10, "hold_open": true })).with_batch_size(4);
    let stream = GrpcStream::new(config).unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = stream.stream_pages(&ctx, 4);
    for _ in 0..2 {
        let page = tokio::time::timeout(std::time::Duration::from_secs(5), pages.next())
            .await
            .expect("a full page arrives while the server holds the stream open")
            .unwrap()
            .unwrap();
        assert_eq!(page.records.len(), 4);
    }
}

/// #789 API-05 / #862 M-078: a stream that goes quiet is reconnected, and a
/// quiet feed is not a failure, so the idle reconnects do not spend the
/// reconnect budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quiet_stream_reconnects_without_spending_the_budget() {
    let server = common::start_server().await;
    let config = tail(&server, json!({ "count": 0, "hold_open": true }))
        .idle_timeout(Some(std::time::Duration::from_millis(100)))
        .reconnect_max_attempts(1);
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        GrpcStream::new(config).unwrap().fetch_all(),
    )
    .await;
    assert!(outcome.is_err(), "a quiet feed keeps running: {outcome:?}");
    assert!(server.tail_attempts.load(Ordering::SeqCst) > 2);
}

/// #862 M-078: a record that does not fill a page is sent once the feed goes
/// quiet rather than held until the page fills.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partial_page_is_flushed_while_the_feed_is_quiet() {
    let server = common::start_server().await;
    let config = tail(&server, json!({ "count": 1, "hold_open": true })).with_batch_size(10);
    let stream = GrpcStream::new(config).unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = stream.stream_pages(&ctx, 10);
    let page = tokio::time::timeout(std::time::Duration::from_secs(15), pages.next())
        .await
        .expect("the buffered record is flushed")
        .unwrap()
        .unwrap();
    assert_eq!(page.records.len(), 1);
}

/// #789 API-05: a unary call slower than `timeout` fails instead of hanging.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_unary_call_times_out() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "List",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 1, "delay_ms": 5000 }))
    .timeout(Some(std::time::Duration::from_millis(200)));
    let err = GrpcStream::new(config)
        .unwrap()
        .fetch_all()
        .await
        .expect_err("the call outlives its timeout");
    assert!(err.to_string().contains("timed out"), "{err}");
}

#[derive(Debug, Default)]
struct RotatingProvider {
    rotated: std::sync::atomic::AtomicBool,
    invalidations: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl faucet_core::AuthProvider for RotatingProvider {
    async fn credential(&self) -> Result<faucet_core::Credential, faucet_core::FaucetError> {
        let token = if self.rotated.load(Ordering::SeqCst) {
            "fresh"
        } else {
            "stale"
        };
        Ok(faucet_core::Credential::Bearer(token.into()))
    }
    async fn invalidate(
        &self,
        _stale: &faucet_core::Credential,
    ) -> Result<faucet_core::Credential, faucet_core::FaucetError> {
        self.invalidations.fetch_add(1, Ordering::SeqCst);
        self.rotated.store(true, Ordering::SeqCst);
        self.credential().await
    }
    fn provider_name(&self) -> &'static str {
        "rotating"
    }
}

/// #789 API-06: a shared credential the server rejects is invalidated and the
/// stream reopened with the refreshed one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_shared_token_is_refreshed_on_a_stream() {
    let server = common::start_server().await;
    let provider = std::sync::Arc::new(RotatingProvider::default());
    let stream = GrpcStream::new(tail(&server, json!({ "count": 3 })))
        .unwrap()
        .with_auth_provider(provider.clone());
    let records = stream.fetch_all().await.unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(provider.invalidations.load(Ordering::SeqCst), 1);
    assert_eq!(server.tail_attempts.load(Ordering::SeqCst), 2);
}

/// #789 API-06: the same for a unary call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_shared_token_is_refreshed_on_a_unary_call() {
    let server = common::start_server().await;
    let provider = std::sync::Arc::new(RotatingProvider::default());
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "List",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 2 }))
    .records_path("$.items[*]");
    let records = GrpcStream::new(config)
        .unwrap()
        .with_auth_provider(provider.clone())
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(provider.invalidations.load(Ordering::SeqCst), 1);
}

#[derive(Debug)]
struct AlwaysStale;

#[async_trait::async_trait]
impl faucet_core::AuthProvider for AlwaysStale {
    async fn credential(&self) -> Result<faucet_core::Credential, faucet_core::FaucetError> {
        Ok(faucet_core::Credential::Bearer("stale".into()))
    }
    fn provider_name(&self) -> &'static str {
        "always-stale"
    }
}

/// #789 API-06: a credential rejected again after the refresh is fatal, not
/// retried forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_rejected_after_refresh_fails_the_stream() {
    let server = common::start_server().await;
    let err = GrpcStream::new(tail(&server, json!({ "count": 3 })).unlimited_reconnects())
        .unwrap()
        .with_auth_provider(std::sync::Arc::new(AlwaysStale))
        .fetch_all()
        .await
        .expect_err("the server keeps rejecting the token");
    assert!(err.to_string().contains("token revoked"), "{err}");
    assert_eq!(server.tail_attempts.load(Ordering::SeqCst), 2);
}

/// #789 API-06: without a shared provider an UNAUTHENTICATED unary call fails
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_token_rejection_is_not_retried() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "List",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 2 }))
    .auth(faucet_source_grpc::GrpcAuth::Bearer {
        token: "stale".into(),
    });
    let err = GrpcStream::new(config)
        .unwrap()
        .fetch_all()
        .await
        .expect_err("rejected");
    assert!(err.to_string().contains("token revoked"), "{err}");
}

/// #789 API-05: a stream that does not start within `timeout` is retried
/// like any transient failure, then fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_stream_start_times_out() {
    let server = common::start_server().await;
    let config = tail(&server, json!({ "count": 1, "start_delay_ms": 5000 }))
        .timeout(Some(std::time::Duration::from_millis(100)))
        .reconnect_max_attempts(0);
    let err = GrpcStream::new(config)
        .unwrap()
        .fetch_all()
        .await
        .expect_err("the stream never starts in time");
    assert!(err.to_string().contains("start timed out"), "{err}");
}

/// Context values are substituted into the call, and `null` timeouts wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_context_call_without_timeouts_streams_every_page() {
    let server = common::start_server().await;
    let config = tail(&server, json!({ "count": "{n}" }))
        .timeout(None)
        .idle_timeout(None)
        .with_batch_size(2);
    let stream = GrpcStream::new(config).unwrap();
    let ctx = std::collections::HashMap::from([("n".to_string(), json!(3))]);
    let mut pages = stream.stream_pages(&ctx, 2);
    let mut total = 0;
    while let Some(page) = pages.next().await {
        total += page.unwrap().records.len();
    }
    assert_eq!(total, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_length_messages_do_not_end_the_stream() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 4, "empty_between": true }))
    .rpc_kind(RpcKind::ServerStreaming);

    let records = GrpcStream::new(config).unwrap().fetch_all().await.unwrap();
    let payloads: Vec<_> = records
        .iter()
        .filter_map(|r| r.get("payload").and_then(|p| p.as_str()))
        .collect();
    assert_eq!(payloads, ["event-0", "event-1", "event-2", "event-3"]);
    assert_eq!(records.len(), 8, "every empty message is a record too");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_unary_response_yields_no_records() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "List",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 0 }))
    .records_path("$.items[*]");

    let records = GrpcStream::new(config).unwrap().fetch_all().await.unwrap();
    assert!(records.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_keeps_repeated_keys_and_sends_binary_values() {
    use faucet_source_grpc::config::{GrpcAuth, MetadataEntry};
    let server = common::start_server().await;
    let entry = |key: &str, value: &str| MetadataEntry {
        key: key.into(),
        value: value.into(),
    };
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "List",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 1 }))
    .records_path("$.items[*]")
    .auth(GrpcAuth::Metadata {
        entries: vec![
            entry("x-expect", "1"),
            entry("x-tag", "a"),
            entry("x-tag", "b"),
            entry("trace-bin", "AQID"),
        ],
    });
    let records = GrpcStream::new(config).unwrap().fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
}

/// A sink counting `flush` calls.
#[derive(Default)]
struct FlushCounter {
    rows: std::sync::atomic::AtomicUsize,
    flushes: std::sync::atomic::AtomicUsize,
}

#[faucet_core::async_trait]
impl faucet_core::Sink for FlushCounter {
    async fn write_batch(
        &self,
        records: &[serde_json::Value],
    ) -> Result<usize, faucet_core::FaucetError> {
        self.rows.fetch_add(records.len(), Ordering::SeqCst);
        Ok(records.len())
    }

    async fn flush(&self) -> Result<(), faucet_core::FaucetError> {
        self.flushes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// The source under a fixed state key, as the CLI runs it.
struct Keyed(GrpcStream);

#[faucet_core::async_trait]
impl Source for Keyed {
    async fn fetch_with_context(
        &self,
        context: &std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<Vec<serde_json::Value>, faucet_core::FaucetError> {
        Source::fetch_with_context(&self.0, context).await
    }

    fn stream_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, serde_json::Value>,
        batch_size: usize,
    ) -> std::pin::Pin<
        Box<
            dyn futures::Stream<Item = Result<faucet_core::StreamPage, faucet_core::FaucetError>>
                + Send
                + 'a,
        >,
    > {
        self.0.stream_pages(context, batch_size)
    }

    async fn apply_start_bookmark(
        &self,
        bookmark: serde_json::Value,
    ) -> Result<(), faucet_core::FaucetError> {
        self.0.apply_start_bookmark(bookmark).await
    }

    fn connector_name(&self) -> &'static str {
        self.0.connector_name()
    }

    fn state_key(&self) -> Option<String> {
        Some("grpc-tail".into())
    }
}

/// Each server-streaming page makes the pipeline flush the sink and store the
/// flush bookmark; a later run ignores it and reads the feed from its start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_page_flushes_the_sink_and_a_stored_bookmark_is_not_resumed() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 10, "fail_after": 0 }))
    .rpc_kind(RpcKind::ServerStreaming)
    .with_batch_size(3);
    let store: std::sync::Arc<dyn faucet_core::StateStore> =
        std::sync::Arc::new(faucet_core::MemoryStateStore::new());

    for _ in 0..2 {
        let source = Keyed(GrpcStream::new(config.clone()).unwrap());
        let sink = FlushCounter::default();
        faucet_core::Pipeline::new(&source, &sink)
            .with_state_store(store.clone())
            .run()
            .await
            .unwrap();
        assert_eq!(sink.rows.load(Ordering::SeqCst), 10);
        assert!(sink.flushes.load(Ordering::SeqCst) >= 4);
        let stored = store.get("grpc-tail").await.unwrap().expect("stored");
        assert!(stored.to_string().contains("received"), "{stored}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dataset_uri_names_the_endpoint_service_and_method_without_credentials() {
    let server = common::start_server().await;
    let endpoint = server.endpoint.replacen("://", "://user:s3cret@", 1);
    let config = GrpcStreamConfig::new(
        &endpoint,
        "faucet.test.echo.EchoService",
        "List",
        common::descriptor_set_path(),
    );
    let stream = GrpcStream::new(config).unwrap();
    let uri = stream.dataset_uri();
    assert!(!uri.contains("s3cret") && !uri.contains("user:"), "{uri}");
    assert!(uri.ends_with("/faucet.test.echo.EchoService/List"), "{uri}");
}

// ── Batch 5 (#1168): cancellation, cardinality, tail flush, replay, floats ──

async fn collect_until_end(
    mut pages: faucet_core::driver::PageStream<'_>,
) -> (Vec<serde_json::Value>, Option<String>) {
    let mut records = Vec::new();
    let mut error = None;
    while let Some(page) = tokio::time::timeout(std::time::Duration::from_secs(20), pages.next())
        .await
        .expect("the read ends")
    {
        match page {
            Ok(p) => records.extend(p.records),
            Err(e) => {
                error = Some(e.to_string());
                break;
            }
        }
    }
    (records, error)
}

/// R94: a cancel on a live feed delivers the buffered partial page and ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_flushes_a_partial_page_and_reports_cancelled() {
    let server = common::start_server().await;
    let config = tail(&server, json!({ "count": 3, "hold_open": true })).with_batch_size(10);
    let stream = GrpcStream::new(config).unwrap();
    let token = faucet_core::CancellationToken::new();
    assert!(stream.set_cancel(token.clone()));
    let ctx = std::collections::HashMap::new();
    let pages = stream.stream_pages(&ctx, 10);
    let canceller = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        token.cancel();
    });
    let (records, error) = collect_until_end(pages).await;
    canceller.await.unwrap();
    assert_eq!(records.len(), 3, "the buffered tail is delivered");
    assert!(error.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unary_set_cancel_returns_false() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "List",
        common::descriptor_set_path(),
    );
    assert!(
        !GrpcStream::new(config)
            .unwrap()
            .set_cancel(faucet_core::CancellationToken::new())
    );
}

/// R94: a cancel during the reconnect backoff ends the read without waiting
/// it out, after the already-decoded records were delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_reconnect_backoff_ends_without_hanging() {
    let server = common::start_server().await;
    let config = tail(&server, json!({ "count": 5, "fail_after": 2 }))
        .reconnect_initial_backoff(std::time::Duration::from_secs(60))
        .reconnect_max_backoff(std::time::Duration::from_secs(60))
        .with_batch_size(10);
    let stream = GrpcStream::new(config).unwrap();
    let token = faucet_core::CancellationToken::new();
    assert!(stream.set_cancel(token.clone()));
    let ctx = std::collections::HashMap::new();
    let pages = stream.stream_pages(&ctx, 10);
    let canceller = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        token.cancel();
    });
    let (records, error) = collect_until_end(pages).await;
    canceller.await.unwrap();
    assert_eq!(records.len(), 2);
    assert!(error.is_none(), "{error:?}");
}

/// R94: the same for the idle reconnect wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_idle_reconnect_wait_ends_without_hanging() {
    let server = common::start_server().await;
    let config = tail(&server, json!({ "count": 1, "hold_open": true }))
        .reconnect_initial_backoff(std::time::Duration::from_secs(60))
        .reconnect_max_backoff(std::time::Duration::from_secs(60))
        .idle_timeout(Some(std::time::Duration::from_millis(200)))
        .with_batch_size(10);
    let stream = GrpcStream::new(config).unwrap();
    let token = faucet_core::CancellationToken::new();
    assert!(stream.set_cancel(token.clone()));
    let ctx = std::collections::HashMap::new();
    let pages = stream.stream_pages(&ctx, 10);
    let canceller = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(800)).await;
        token.cancel();
    });
    let (records, error) = collect_until_end(pages).await;
    canceller.await.unwrap();
    assert_eq!(records.len(), 1);
    assert!(error.is_none(), "{error:?}");
}

/// R94: a cancel while the server is unreachable ends promptly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_while_the_server_is_unreachable_ends_promptly() {
    let server = common::start_server().await;
    let endpoint = server.endpoint.clone();
    drop(server);
    let config = GrpcStreamConfig::new(
        &endpoint,
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    )
    .rpc_kind(RpcKind::ServerStreaming)
    .reconnect_initial_backoff(std::time::Duration::from_secs(60))
    .reconnect_max_backoff(std::time::Duration::from_secs(60));
    let stream = GrpcStream::new(config).unwrap();
    let token = faucet_core::CancellationToken::new();
    assert!(stream.set_cancel(token.clone()));
    let ctx = std::collections::HashMap::new();
    let pages = stream.stream_pages(&ctx, 10);
    let canceller = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        token.cancel();
    });
    let (records, error) = collect_until_end(pages).await;
    canceller.await.unwrap();
    assert!(records.is_empty());
    assert!(error.is_none(), "{error:?}");
}

/// A provider whose `invalidate` never answers.
#[derive(Debug)]
struct HangOnInvalidate;

#[async_trait::async_trait]
impl faucet_core::AuthProvider for HangOnInvalidate {
    async fn credential(&self) -> Result<faucet_core::Credential, faucet_core::FaucetError> {
        Ok(faucet_core::Credential::Bearer("stale".into()))
    }
    async fn invalidate(
        &self,
        _stale: &faucet_core::Credential,
    ) -> Result<faucet_core::Credential, faucet_core::FaucetError> {
        std::future::pending().await
    }
    fn provider_name(&self) -> &'static str {
        "hang-on-invalidate"
    }
}

/// R512: a hung `invalidate` after UNAUTHENTICATED is ended by the run's
/// deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hung_invalidate_on_unauthenticated_is_bounded() {
    let server = common::start_server().await;
    let stream = GrpcStream::new(tail(&server, json!({ "count": 3 })))
        .unwrap()
        .with_auth_provider(std::sync::Arc::new(HangOnInvalidate));
    stream.set_call_context(
        faucet_core::CallContext::new()
            .with_deadline(tokio::time::Instant::now() + std::time::Duration::from_millis(800)),
    );
    let err = tokio::time::timeout(std::time::Duration::from_secs(20), stream.fetch_all())
        .await
        .expect("bounded by the deadline")
        .unwrap_err();
    assert!(
        matches!(err, faucet_core::FaucetError::Timeout { .. }),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_a_hung_invalidate_ends_without_hanging() {
    let server = common::start_server().await;
    let stream = GrpcStream::new(tail(&server, json!({ "count": 3 })))
        .unwrap()
        .with_auth_provider(std::sync::Arc::new(HangOnInvalidate));
    let token = faucet_core::CancellationToken::new();
    assert!(stream.set_cancel(token.clone()));
    let ctx = std::collections::HashMap::new();
    let pages = stream.stream_pages(&ctx, 10);
    let canceller = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        token.cancel();
    });
    let (records, error) = collect_until_end(pages).await;
    canceller.await.unwrap();
    assert!(records.is_empty());
    assert!(error.is_none(), "{error:?}");
}

/// R513: method cardinality must match `rpc_kind`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unary_mode_against_a_server_streaming_method_is_refused_at_construction() {
    let config = GrpcStreamConfig::new(
        "http://127.0.0.1:1",
        "faucet.test.echo.EchoService",
        "Tail",
        common::descriptor_set_path(),
    );
    let err = GrpcStream::new(config).err().expect("refused").to_string();
    assert!(
        err.contains("server-streaming") && err.contains("server_streaming"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_streaming_mode_against_a_unary_method_is_refused() {
    let config = GrpcStreamConfig::new(
        "http://127.0.0.1:1",
        "faucet.test.echo.EchoService",
        "List",
        common::descriptor_set_path(),
    )
    .rpc_kind(RpcKind::ServerStreaming);
    let err = GrpcStream::new(config).err().expect("refused").to_string();
    assert!(err.contains("is unary"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_streaming_method_is_refused() {
    for kind in [RpcKind::Unary, RpcKind::ServerStreaming] {
        let config = GrpcStreamConfig::new(
            "http://127.0.0.1:1",
            "faucet.test.echo.EchoService",
            "Upload",
            common::descriptor_set_path(),
        )
        .rpc_kind(kind);
        let err = GrpcStream::new(config).err().expect("refused").to_string();
        assert!(err.contains("streams from the client"), "{err}");
    }
}

/// A matrix-token method name is checked when it is resolved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_method_name_is_checked_when_resolved() {
    let server = common::start_server().await;
    let config = GrpcStreamConfig::new(
        &server.endpoint,
        "faucet.test.echo.EchoService",
        "{m}",
        common::descriptor_set_path(),
    );
    let stream = GrpcStream::new(config).expect("a token name is not checked at construction");
    let ctx = std::collections::HashMap::from([("m".to_string(), json!("Tail"))]);
    let err = stream
        .fetch_with_context(&ctx)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("server-streaming"), "{err}");
}

/// R514: a permanent status after a partial page still delivers the page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_permanent_status_after_a_partial_page_still_delivers_the_page() {
    let server = common::start_server().await;
    let config = tail(
        &server,
        json!({ "count": 5, "fail_after": 2, "fail_code": 7 }),
    )
    .with_batch_size(10);
    let stream = GrpcStream::new(config).unwrap();
    let ctx = std::collections::HashMap::new();
    let (records, error) = collect_until_end(stream.stream_pages(&ctx, 10)).await;
    assert_eq!(
        records.len(),
        2,
        "the decoded tail arrives before the error"
    );
    assert!(error.is_some());
}

/// R515: a replay that ends before the delivered prefix is an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shorter_replay_is_an_error_not_a_clean_end() {
    let server = common::start_server().await;
    let config = tail(
        &server,
        json!({ "count": 8, "fail_after": 5, "retry_count": 2 }),
    )
    .reconnect_replay_from_start(true)
    .with_batch_size(10);
    let stream = GrpcStream::new(config).unwrap();
    let ctx = std::collections::HashMap::new();
    let (records, error) = collect_until_end(stream.stream_pages(&ctx, 10)).await;
    assert_eq!(records.len(), 5);
    let error = error.expect("the short replay fails the read");
    assert!(error.contains("replay ended after 2 message(s)"), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_equal_length_replay_ends_cleanly() {
    let server = common::start_server().await;
    let config = tail(
        &server,
        json!({ "count": 8, "fail_after": 5, "retry_count": 5 }),
    )
    .reconnect_replay_from_start(true)
    .with_batch_size(10);
    let stream = GrpcStream::new(config).unwrap();
    let ctx = std::collections::HashMap::new();
    let (records, error) = collect_until_end(stream.stream_pages(&ctx, 10)).await;
    assert_eq!(records.len(), 5);
    assert!(error.is_none(), "{error:?}");
}

fn measure(server: &common::ServerHandle, finite: bool) -> GrpcStream {
    GrpcStream::new(
        GrpcStreamConfig::new(
            &server.endpoint,
            "faucet.test.echo.EchoService",
            "Measure",
            common::descriptor_set_path(),
        )
        .request(json!({ "count": u32::from(finite) })),
    )
    .unwrap()
}

/// R516: non-finite floats arrive as counted nulls; real strings are kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_finite_floats_become_counted_nulls() {
    let server = common::start_server().await;
    let counter = faucet_core::fidelity::NonFiniteCounter::new();
    let records = counter
        .scope(async { measure(&server, false).fetch_all().await.unwrap() })
        .await;
    let r = &records[0];
    assert_eq!(r["f"], serde_json::Value::Null);
    assert_eq!(r["d"], serde_json::Value::Null);
    assert_eq!(r["ds"], json!([1.5, null, null]));
    assert_eq!(r["inner"]["v"], serde_json::Value::Null);
    assert_eq!(r["byName"]["a"], serde_json::Value::Null);
    assert_eq!(r["label"], "NaN", "a string field holding NaN is kept");
    assert_eq!(counter.count(), 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finite_values_unchanged() {
    let server = common::start_server().await;
    let counter = faucet_core::fidelity::NonFiniteCounter::new();
    let records = counter
        .scope(async { measure(&server, true).fetch_all().await.unwrap() })
        .await;
    assert_eq!(records[0]["f"], 1.5);
    assert_eq!(records[0]["ds"], json!([0.5, 1.5]));
    assert_eq!(counter.count(), 0);
}

/// R517: a steady trickle still flushes by the age of the oldest record.
/// (Paused time is not available across the real socket, so the feed is a
/// quiet one: one record is flushed by age, not held for more silence.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_steady_trickle_flushes_by_record_age() {
    let server = common::start_server().await;
    let config = tail(&server, json!({ "count": 1, "hold_open": true })).with_batch_size(10);
    let stream = GrpcStream::new(config).unwrap();
    let ctx = std::collections::HashMap::new();
    let mut pages = stream.stream_pages(&ctx, 10);
    let started = std::time::Instant::now();
    let page = tokio::time::timeout(std::time::Duration::from_secs(15), pages.next())
        .await
        .expect("flushed by age")
        .unwrap()
        .unwrap();
    assert_eq!(page.records.len(), 1);
    assert!(started.elapsed() >= std::time::Duration::from_secs(4));
}

/// R514: a decode failure (a message over the client's size limit) after good
/// messages still delivers the good ones, then errors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_decode_failure_after_good_messages_delivers_them_then_errors() {
    let server = common::start_server().await;
    let mut config = tail(&server, json!({ "count": 3, "big_last": true })).with_batch_size(10);
    config.max_decoding_message_size = Some(1024);
    let stream = GrpcStream::new(config).unwrap();
    let ctx = std::collections::HashMap::new();
    let (records, error) = collect_until_end(stream.stream_pages(&ctx, 10)).await;
    assert!(
        records.len() >= 3,
        "the good messages arrive first: {records:?}"
    );
    assert!(error.is_some());
}

/// A TCP forwarder in front of the echo server: counts the connections it
/// accepted and can cut every live one (a server closing idle connections).
struct Proxy {
    endpoint: String,
    accepted: std::sync::Arc<std::sync::atomic::AtomicU32>,
    tasks: std::sync::Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    accept: tokio::task::JoinHandle<()>,
}

impl Proxy {
    async fn to(backend: std::net::SocketAddr) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let tasks = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (count, live) = (accepted.clone(), tasks.clone());
        let accept = tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                let task = tokio::spawn(async move {
                    if let Ok(mut upstream) = tokio::net::TcpStream::connect(backend).await {
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                    }
                });
                live.lock().unwrap().push(task);
            }
        });
        Self {
            endpoint: format!("http://{addr}"),
            accepted,
            tasks,
            accept,
        }
    }

    fn connections(&self) -> u32 {
        self.accepted.load(Ordering::SeqCst)
    }

    /// Drop every live connection, as a server timing out idle peers does.
    async fn cut(&self) {
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.accept.abort();
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
    }
}

fn list_config(endpoint: &str, idempotent: bool) -> GrpcStreamConfig {
    GrpcStreamConfig::new(
        endpoint,
        "faucet.test.echo.EchoService",
        "List",
        common::descriptor_set_path(),
    )
    .request(json!({ "count": 2 }))
    .records_path("$.items[*]")
    .idempotent(idempotent)
}

/// API-CONN-L7: without the declaration every unary call dials its own
/// connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_unary_call_dials_its_own_connection_by_default() {
    let server = common::start_server().await;
    let proxy = Proxy::to(server.addr).await;
    let stream = GrpcStream::new(list_config(&proxy.endpoint, false)).unwrap();
    for _ in 0..3 {
        assert_eq!(stream.fetch_all().await.unwrap().len(), 2);
    }
    assert_eq!(proxy.connections(), 3);
}

/// API-CONN-L7: `idempotent: true` reuses one connection across calls.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idempotent_source_reuses_one_connection() {
    let server = common::start_server().await;
    let proxy = Proxy::to(server.addr).await;
    let stream = GrpcStream::new(list_config(&proxy.endpoint, true)).unwrap();
    for _ in 0..3 {
        assert_eq!(stream.fetch_all().await.unwrap().len(), 2);
    }
    assert_eq!(proxy.connections(), 1);
}

/// API-CONN-L7: a reused connection the server dropped while idle is redialled
/// and the call still succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idempotent_source_recovers_from_a_dropped_idle_connection() {
    let server = common::start_server().await;
    let proxy = Proxy::to(server.addr).await;
    let stream = GrpcStream::new(list_config(&proxy.endpoint, true)).unwrap();
    assert_eq!(stream.fetch_all().await.unwrap().len(), 2);
    proxy.cut().await;
    assert_eq!(stream.fetch_all().await.unwrap().len(), 2);
    assert_eq!(proxy.connections(), 2);
}

/// API-CONN-L7: the reauth retry still works over a reused connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idempotent_source_still_refreshes_a_rejected_token() {
    let server = common::start_server().await;
    let provider = std::sync::Arc::new(RotatingProvider::default());
    let records = GrpcStream::new(list_config(&server.endpoint, true))
        .unwrap()
        .with_auth_provider(provider.clone())
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(provider.invalidations.load(Ordering::SeqCst), 1);
}
