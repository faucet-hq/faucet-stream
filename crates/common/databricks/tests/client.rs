//! Wiremock tests for the shared Statement Execution API client.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use faucet_common_databricks::{
    DatabricksAuth, ErrorSide, StatementClient, StatementOptions, StatementRequest,
};
use faucet_core::{AuthSpec, FaucetError};
use serde_json::{Value, json};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

fn opts() -> StatementOptions {
    StatementOptions {
        wait_timeout_secs: 5,
        poll_interval: Duration::from_millis(1),
        statement_timeout: None,
        max_retries: 2,
        retry_backoff: Duration::from_millis(1),
    }
}

fn client(uri: &str, o: StatementOptions) -> StatementClient {
    StatementClient::new(
        reqwest::Client::new(),
        uri,
        "wh",
        AuthSpec::Inline(DatabricksAuth::Pat { token: "t".into() }),
        None,
        o,
        ErrorSide::Sink,
    )
}

fn ok(id: &str) -> Value {
    json!({"statement_id": id, "status": {"state": "SUCCEEDED"}})
}

/// Replies with each template in turn, then repeats the last.
struct Seq(Vec<ResponseTemplate>, AtomicUsize);

impl Respond for Seq {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let i = self.1.fetch_add(1, Ordering::SeqCst);
        self.0[i.min(self.0.len() - 1)].clone()
    }
}

fn seq(v: Vec<ResponseTemplate>) -> Seq {
    Seq(v, AtomicUsize::new(0))
}

#[tokio::test]
async fn submit_succeeds_with_bearer_and_body() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(header("Authorization", "Bearer t"))
        .respond_with(ResponseTemplate::new(200).set_body_json(ok("a")))
        .expect(1)
        .mount(&server)
        .await;
    let c = client(&server.uri(), opts());
    let r = c.execute(&StatementRequest::new("SELECT 1")).await.unwrap();
    assert_eq!(r.statement_id.as_deref(), Some("a"));
    let body: Value = server.received_requests().await.unwrap()[0]
        .body_json()
        .unwrap();
    assert_eq!(body["statement"], json!("SELECT 1"));
    assert_eq!(body["warehouse_id"], json!("wh"));
}

#[tokio::test]
async fn submit_retries_429_and_503_then_succeeds() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(seq(vec![
            ResponseTemplate::new(429).insert_header("Retry-After", "0"),
            ResponseTemplate::new(503),
            ResponseTemplate::new(200).set_body_json(ok("b")),
        ]))
        .expect(3)
        .mount(&server)
        .await;
    let r = client(&server.uri(), opts())
        .execute(&StatementRequest::new("SELECT 1"))
        .await
        .unwrap();
    assert_eq!(r.statement_id.as_deref(), Some("b"));
}

#[tokio::test]
async fn submit_gives_up_after_max_retries() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503).set_body_string("warming up"))
        .expect(3)
        .mount(&server)
        .await;
    let err = client(&server.uri(), opts())
        .execute(&StatementRequest::new("SELECT 1"))
        .await
        .unwrap_err();
    assert!(matches!(err, FaucetError::Sink(_)));
    assert!(err.to_string().contains("503"), "{err}");
    assert!(err.to_string().contains("warming up"), "{err}");
}

#[tokio::test]
async fn a_stated_wait_above_the_ceiling_fails_without_retrying() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "3600"))
        .expect(1)
        .mount(&server)
        .await;
    let err = client(&server.uri(), opts())
        .execute(&StatementRequest::new("SELECT 1"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("asks to wait 3600s"), "{err}");
}

#[tokio::test]
async fn an_http_date_retry_after_is_honoured() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(seq(vec![
            ResponseTemplate::new(503)
                .insert_header("Retry-After", "Wed, 21 Oct 2015 07:28:00 GMT"),
            ResponseTemplate::new(200).set_body_json(ok("d")),
        ]))
        .expect(2)
        .mount(&server)
        .await;
    let r = client(&server.uri(), opts())
        .execute(&StatementRequest::new("SELECT 1"))
        .await
        .unwrap();
    assert_eq!(r.statement_id.as_deref(), Some("d"));
}

#[tokio::test]
async fn a_large_error_body_is_truncated() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_string("x".repeat(100_000)))
        .mount(&server)
        .await;
    let err = client(&server.uri(), opts())
        .execute(&StatementRequest::new("SELECT 1"))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.ends_with("...(truncated)"),
        "{}",
        &err[err.len() - 40..]
    );
    assert!(err.len() < 3000, "{}", err.len());
}

#[tokio::test]
async fn submit_500_is_not_retried() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(1)
        .mount(&server)
        .await;
    assert!(
        client(&server.uri(), opts())
            .execute(&StatementRequest::new("INSERT"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn polls_through_pending_with_get_retries() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "p", "status": {"state": "PENDING"}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/p"))
        .respond_with(seq(vec![
            ResponseTemplate::new(502),
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "p", "status": {"state": "RUNNING"}})),
            ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "p",
                "status": {"state": "SUCCEEDED"},
                "result": {"data_array": [["1"]]}
            })),
        ]))
        .mount(&server)
        .await;
    let r = client(&server.uri(), opts())
        .execute(&StatementRequest::new("SELECT 1"))
        .await
        .unwrap();
    assert_eq!(r.string_rows(), vec![vec![Some("1".to_string())]]);
}

#[tokio::test]
async fn failed_statement_reports_code_and_message() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "f",
            "status": {"state": "FAILED", "error": {"error_code": "BAD_REQUEST", "message": "nope"}}
        })))
        .mount(&server)
        .await;
    let err = client(&server.uri(), opts())
        .execute(&StatementRequest::new("x"))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("FAILED") && err.contains("BAD_REQUEST") && err.contains("nope"));
}

fn large_rows() -> (Value, Vec<u8>) {
    let rows: Vec<Vec<String>> = (0..150_000).map(|i| vec![i.to_string()]).collect();
    let value = json!({ "data_array": rows });
    let body = serde_json::to_vec(&value).unwrap();
    assert!(body.len() >= faucet_core::http::BLOCKING_DECODE_BYTES);
    (value, body)
}

#[tokio::test]
async fn a_large_response_decodes_whole_and_a_broken_one_is_a_sink_error() {
    let server = MockServer::start().await;
    let (value, body) = large_rows();
    let mut broken = body.clone();
    broken.truncate(faucet_core::http::BLOCKING_DECODE_BYTES + 1);
    let inline = serde_json::from_slice::<Value>(&broken).unwrap_err();
    Mock::given(method("GET"))
        .and(path("/chunks/1"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/chunks/2"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(broken))
        .mount(&server)
        .await;
    let c = client(&server.uri(), opts());
    assert_eq!(c.fetch_chunk("/chunks/1").await.unwrap(), value);
    let err = c.fetch_chunk("/chunks/2").await.unwrap_err();
    assert!(matches!(err, FaucetError::Sink(_)), "{err:?}");
    assert!(
        err.to_string()
            .ends_with(&format!("databricks: could not parse response: {inline}")),
        "{err}"
    );
}

#[tokio::test]
async fn unknown_state_and_missing_id_are_errors() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(seq(vec![
            ResponseTemplate::new(200).set_body_json(json!({"status": {"state": "WEIRD"}})),
            ResponseTemplate::new(200).set_body_json(json!({"status": {"state": "PENDING"}})),
            ResponseTemplate::new(200).set_body_string("not json"),
        ]))
        .mount(&server)
        .await;
    let c = client(&server.uri(), opts());
    let e1 = c.execute(&StatementRequest::new("x")).await.unwrap_err();
    assert!(e1.to_string().contains("WEIRD"));
    let e2 = c.execute(&StatementRequest::new("x")).await.unwrap_err();
    assert!(e2.to_string().contains("statement_id"));
    let e3 = c.execute(&StatementRequest::new("x")).await.unwrap_err();
    assert!(e3.to_string().contains("could not parse"));
}

#[tokio::test]
async fn deadline_cancels_the_statement() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "slow", "status": {"state": "RUNNING"}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "slow", "status": {"state": "RUNNING"}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/slow/cancel"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let mut o = opts();
    o.statement_timeout = Some(Duration::from_millis(20));
    o.poll_interval = Duration::from_millis(5);
    let err = client(&server.uri(), o)
        .execute(&StatementRequest::new("x"))
        .await
        .unwrap_err();
    // The statement is cancelled and its last state read once; the message
    // names that (it replaced the old "cancelled", which asserted a result the
    // run could not know: the cancel may lose a race with completion).
    assert!(err.to_string().contains("did not finish"), "{err}");
    assert!(err.to_string().contains("cancel requested"), "{err}");
}

/// A poll that fails after the statement started still cancels it, so the
/// warehouse does not keep running (and maybe commit) a write the run reported
/// as failed.
#[tokio::test]
async fn a_failed_poll_cancels_the_statement() {
    for poll_reply in [
        ResponseTemplate::new(502).set_body_string("bad gateway"),
        ResponseTemplate::new(200).set_body_string("not json"),
        ResponseTemplate::new(200)
            .set_body_json(json!({"statement_id": "s", "status": {"state": "WEIRD"}})),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"statement_id": "s", "status": {"state": "RUNNING"}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/2.0/sql/statements/s"))
            .respond_with(poll_reply)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements/s/cancel"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        assert!(
            client(&server.uri(), opts())
                .execute(&StatementRequest::new("MERGE"))
                .await
                .is_err()
        );
        server.verify().await;
    }
}

#[tokio::test]
async fn cancel_failure_is_only_logged() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "s", "status": {"state": "PENDING"}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/s/cancel"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/s"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "s", "status": {"state": "RUNNING"}})),
        )
        .mount(&server)
        .await;
    // A zero statement timeout would end the submit request itself (every
    // request of a statement ends at its deadline, R225); a short one lets the
    // statement start and then run out.
    let mut o = opts();
    o.statement_timeout = Some(Duration::from_millis(100));
    let err = client(&server.uri(), o)
        .execute(&StatementRequest::new("x"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("did not finish"));

    let dead = client("http://127.0.0.1:1", {
        let mut o = opts();
        o.statement_timeout = Some(Duration::ZERO);
        o
    });
    assert!(dead.execute(&StatementRequest::new("x")).await.is_err());
}

#[tokio::test]
async fn transport_errors_on_submit_fail_fast_and_on_get_retry() {
    let c = client("http://127.0.0.1:1", opts());
    let e = c.execute(&StatementRequest::new("x")).await.unwrap_err();
    assert!(e.to_string().contains("submit request failed"), "{e}");
    let e = c.fetch_chunk("/api/2.0/x").await.unwrap_err();
    assert!(e.to_string().contains("poll request failed"), "{e}");
}

#[tokio::test]
async fn fetch_chunk_returns_raw_json() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/x/result/chunks/1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data_array": [["2"]]})))
        .mount(&server)
        .await;
    let v = client(&server.uri(), opts())
        .fetch_chunk("/api/2.0/sql/statements/x/result/chunks/1")
        .await
        .unwrap();
    assert_eq!(v["data_array"][0][0], json!("2"));
}

#[tokio::test]
async fn oauth_m2m_provider_is_used_and_refreshed_on_401() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(seq(vec![
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token": "m2m-1", "expires_in": 3600})),
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token": "m2m-2", "expires_in": 3600})),
        ]))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(header("Authorization", "Bearer m2m-1"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(header("Authorization", "Bearer m2m-2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(ok("m")))
        .mount(&server)
        .await;
    let provider = faucet_auth::build_provider(&json!({
        "type": "oauth2",
        "config": {
            "token_url": format!("{}/oidc/v1/token", server.uri()),
            "client_id": "sp",
            "client_secret": "secret",
            "scopes": ["all-apis"]
        }
    }))
    .unwrap();
    let c = StatementClient::new(
        reqwest::Client::new(),
        server.uri(),
        "wh",
        AuthSpec::Inline(DatabricksAuth::Pat {
            token: "unused".into(),
        }),
        Some(Arc::clone(&provider)),
        opts(),
        ErrorSide::Source,
    );
    let r = c.execute(&StatementRequest::new("SELECT 1")).await.unwrap();
    assert_eq!(r.statement_id.as_deref(), Some("m"));
}

/// A shared provider whose token another holder already rotated: a `401` for
/// the token this request sent names that token, so the provider's
/// compare-and-set refreshes nothing (PR #1194 review, B1-12). Naming the
/// provider's current token would force a second rotation.
#[derive(Debug, Default)]
struct Rotating {
    token: std::sync::Mutex<u32>,
    refreshes: AtomicUsize,
}

impl Rotating {
    fn current(&self) -> faucet_core::Credential {
        faucet_core::Credential::Bearer(format!("t{}", *self.token.lock().unwrap()))
    }
    fn rotate_if(&self, stale: &faucet_core::Credential) {
        let mut t = self.token.lock().unwrap();
        if *stale == faucet_core::Credential::Bearer(format!("t{t}")) {
            *t += 1;
            self.refreshes.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[faucet_core::async_trait]
impl faucet_core::AuthProvider for Rotating {
    async fn credential(&self) -> Result<faucet_core::Credential, FaucetError> {
        Ok(self.current())
    }
    async fn invalidate(
        &self,
        stale: &faucet_core::Credential,
    ) -> Result<faucet_core::Credential, FaucetError> {
        self.rotate_if(stale);
        Ok(self.current())
    }
    fn provider_name(&self) -> &'static str {
        "rotating"
    }
}

/// Answers `401` to the first token and, while doing so, lets another holder
/// rotate the provider (as a concurrent row would).
struct RejectAndRotate(Arc<Rotating>);

impl Respond for RejectAndRotate {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        if req
            .headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            == Some("Bearer t0")
        {
            self.0
                .rotate_if(&faucet_core::Credential::Bearer("t0".into()));
            ResponseTemplate::new(401)
        } else {
            ResponseTemplate::new(200).set_body_json(ok("rotated"))
        }
    }
}

#[tokio::test]
async fn a_401_names_the_credential_that_was_sent_not_the_current_one() {
    let provider = Arc::new(Rotating::default());
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(RejectAndRotate(provider.clone()))
        .mount(&server)
        .await;
    let shared: faucet_core::SharedAuthProvider = provider.clone();
    let c = StatementClient::new(
        reqwest::Client::new(),
        server.uri(),
        "wh",
        AuthSpec::Inline(DatabricksAuth::Pat {
            token: "unused".into(),
        }),
        Some(shared),
        opts(),
        ErrorSide::Sink,
    );
    let r = c.execute(&StatementRequest::new("SELECT 1")).await.unwrap();
    assert_eq!(r.statement_id.as_deref(), Some("rotated"));
    assert_eq!(
        provider.refreshes.load(Ordering::SeqCst),
        1,
        "the other holder's rotation is adopted, not rotated again"
    );
}

#[tokio::test]
async fn a_spent_call_context_ends_the_poll_and_cancels_the_statement() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "s1", "status": {"state": "RUNNING"}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/s1/cancel"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let mut o = opts();
    o.poll_interval = Duration::from_secs(60);
    let token = faucet_core::CancellationToken::new();
    let c = client(&server.uri(), o)
        .with_call_context(faucet_core::CallContext::new().with_cancel(token.clone()));
    assert!(c.call_context().cancel().is_some());
    let cancel = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        token.cancel();
    };
    let req = StatementRequest::new("SELECT 1");
    let (result, ()) = tokio::join!(c.execute(&req), cancel);
    assert!(
        matches!(result, Err(FaucetError::Cancelled { .. })),
        "{result:?}"
    );
}

/// A future dropped while its statement runs (a cancelled run drops the
/// stream) cancels the statement on a spawned task instead of leaving it
/// running on the warehouse.
#[tokio::test]
async fn a_dropped_execute_cancels_the_running_statement() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "dropped", "status": {"state": "RUNNING"}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/dropped"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "dropped", "status": {"state": "RUNNING"}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/dropped/cancel"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let c = client(&server.uri(), opts());
    let req = StatementRequest::new("SELECT 1");
    let timed = tokio::time::timeout(Duration::from_millis(200), c.execute(&req)).await;
    assert!(timed.is_err(), "the statement is still running");
    // The cancel goes out on a spawned task: give it a moment.
    tokio::time::sleep(Duration::from_millis(300)).await;
    server.verify().await;
}

#[tokio::test]
async fn a_deadline_ends_a_hung_submit() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(60)))
        .mount(&server)
        .await;
    let c = client(&server.uri(), opts()).with_call_context(
        faucet_core::CallContext::new()
            .with_deadline(tokio::time::Instant::now() + Duration::from_millis(200)),
    );
    let result = c.execute(&StatementRequest::new("SELECT 1")).await;
    assert!(
        matches!(result, Err(FaucetError::Timeout { .. })),
        "{result:?}"
    );
}

/// Answers the statement submit with a still-pending statement and drops the
/// connection on any other request without a response.
async fn submit_then_hang_up() -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let n = match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&chunk[..n]);
                    let Some(h) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&buf[..h]).to_ascii_lowercase();
                    let len = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if buf.len() < h + 4 + len {
                        continue;
                    }
                    // Submit and polls are answered; the cancel is hung up on.
                    let submit = head.starts_with("post /api/2.0/sql/statements ");
                    if !submit && !head.starts_with("get /api/2.0/sql/statements/s ") {
                        return;
                    }
                    let body = r#"{"statement_id":"s","status":{"state":"PENDING"}}"#;
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(reply.as_bytes()).await;
                    buf.drain(..h + 4 + len);
                }
            });
        }
    });
    format!("http://{addr}")
}

/// A cancel request that cannot be sent is only logged, and it is still
/// metered on the context's recorder.
#[tokio::test]
async fn a_cancel_lost_in_transport_is_logged_and_metered() {
    let uri = submit_then_hang_up().await;
    let meter = Arc::new(faucet_core::UsageMeter::new());
    let recorder = Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Sink,
            "p",
            "r",
            "databricks",
        )
        .with_meter(meter.clone()),
    );
    let mut o = opts();
    o.statement_timeout = Some(Duration::from_millis(100));
    let c =
        client(&uri, o).with_call_context(faucet_core::CallContext::new().with_recorder(recorder));
    let err = c
        .execute(&StatementRequest::new("SELECT 1"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("did not finish"), "{err}");
    let trips = meter.snapshot().sink_roundtrips;
    assert_eq!(trips.get("cancel"), Some(&1), "{trips:?}");
}

#[tokio::test]
async fn chunk_links_to_other_origins_carry_no_credentials() {
    let workspace = MockServer::start().await;
    let other = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"chunk_index": 1})))
        .mount(&other)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/s/result/chunks/1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"chunk_index": 1})))
        .mount(&workspace)
        .await;
    let c = client(&workspace.uri(), opts());
    let host = other.address().to_string();
    for link in [
        format!("http://{host}/x"),
        format!("//{host}/x"),
        format!("@{host}/x"),
        format!("/\\\\{host}/x"),
        format!("/http://{host}/x"),
        "api/2.0/x".to_string(),
    ] {
        let err = c.fetch_chunk(&link).await.unwrap_err();
        assert!(err.to_string().contains("refused"), "{link}: {err}");
    }
    assert!(other.received_requests().await.unwrap().is_empty());
    let chunk = c
        .fetch_chunk("/api/2.0/sql/statements/s/result/chunks/1")
        .await
        .unwrap();
    assert_eq!(chunk["chunk_index"], 1);
}

#[tokio::test]
async fn chunk_links_keep_a_workspace_path_prefix() {
    let workspace = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/proxy/api/2.0/c"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok": true})))
        .mount(&workspace)
        .await;
    let c = client(&format!("{}/proxy/", workspace.uri()), opts());
    assert_eq!(c.fetch_chunk("/api/2.0/c").await.unwrap()["ok"], true);
}

#[tokio::test]
async fn an_oversized_response_body_is_a_typed_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "{{\"statement_id\":\"s\",\"pad\":\"{}\"}}",
            "x".repeat(4096)
        )))
        .mount(&server)
        .await;
    let c = client(&server.uri(), opts()).with_max_response_bytes(Some(1024));
    let err = c
        .execute(&StatementRequest::new("SELECT 1"))
        .await
        .unwrap_err();
    let FaucetError::Custom(inner) = &err else {
        panic!("{err:?}");
    };
    let too_large = inner
        .downcast_ref::<faucet_core::http::ResponseTooLarge>()
        .expect("ResponseTooLarge");
    assert_eq!(too_large.limit, 1024);
}

/// RUNNING until `after` has passed since creation, then SUCCEEDED.
struct Flip(std::time::Instant, Duration);

impl Respond for Flip {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let state = if self.0.elapsed() >= self.1 {
            "SUCCEEDED"
        } else {
            "RUNNING"
        };
        ResponseTemplate::new(200)
            .set_body_json(json!({"statement_id": "f", "status": {"state": state}}))
    }
}

#[tokio::test]
async fn a_statement_that_finishes_during_the_cancel_is_returned() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "f", "status": {"state": "RUNNING"}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/f/cancel"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(Flip(std::time::Instant::now(), Duration::from_millis(40)))
        .mount(&server)
        .await;
    let mut o = opts();
    // The first poll sees RUNNING; the pause outlasts both the deadline and
    // the flip, so the deadline read finds the statement finished.
    o.statement_timeout = Some(Duration::from_millis(60));
    o.poll_interval = Duration::from_millis(100);
    let done = client(&server.uri(), o)
        .execute(&StatementRequest::new("x"))
        .await
        .unwrap();
    assert_eq!(done.statement_id.as_deref(), Some("f"));
}

#[tokio::test]
async fn a_whole_second_deadline_is_reported_in_seconds_with_the_last_state() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "s", "status": {"state": "RUNNING"}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/s/cancel"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"statement_id": "s", "status": {"state": "RUNNING"}})),
        )
        .mount(&server)
        .await;
    let mut o = opts();
    o.statement_timeout = Some(Duration::from_secs(1));
    o.poll_interval = Duration::from_millis(50);
    let err = client(&server.uri(), o)
        .execute(&StatementRequest::new("x"))
        .await
        .unwrap_err();
    let text = err.to_string();
    assert!(text.contains("within 1s"), "{text}");
    assert!(text.contains("last known state RUNNING"), "{text}");
}

/// The bearer rotates while a statement runs (a 401 on a poll re-reads the
/// credential): the cancel of an abandoned statement carries the new token,
/// not the one captured when the guard was armed.
#[tokio::test]
async fn a_dropped_execute_cancels_with_the_rotated_token() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oidc/v1/token"))
        .respond_with(seq(vec![
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token": "m2m-1", "expires_in": 3600})),
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token": "m2m-2", "expires_in": 3600})),
        ]))
        .mount(&server)
        .await;
    let running = json!({"statement_id": "rot", "status": {"state": "RUNNING"}});
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(running.clone()))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/rot"))
        .and(header("Authorization", "Bearer m2m-1"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/rot"))
        .and(header("Authorization", "Bearer m2m-2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(running))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements/rot/cancel"))
        .and(header("Authorization", "Bearer m2m-2"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let provider = faucet_auth::build_provider(&json!({
        "type": "oauth2",
        "config": {
            "token_url": format!("{}/oidc/v1/token", server.uri()),
            "client_id": "sp",
            "client_secret": "secret",
            "scopes": ["all-apis"]
        }
    }))
    .unwrap();
    let c = StatementClient::new(
        reqwest::Client::new(),
        server.uri(),
        "wh",
        AuthSpec::Inline(DatabricksAuth::Pat {
            token: "unused".into(),
        }),
        Some(provider),
        opts(),
        ErrorSide::Source,
    );
    let req = StatementRequest::new("SELECT 1");
    let timed = tokio::time::timeout(Duration::from_millis(400), c.execute(&req)).await;
    assert!(timed.is_err(), "the statement is still running");
    tokio::time::sleep(Duration::from_millis(300)).await;
    server.verify().await;
}
