//! HTTP delivery for each channel (#280).
//!
//! Thin I/O shims: take a rendered JSON body + the channel config, POST it, and
//! map the HTTP outcome to `Result<(), String>` (the `Err` string is logged,
//! never surfaced to the pipeline). All retry / timeout / dedupe policy lives in
//! [`mod@crate::notify::dispatch`]; these functions do exactly one request each.

use super::render::{self, PdAction};
use super::spec::{PagerdutyConfig, SlackConfig, WebhookConfig};
use crate::notify::event::NotifyEvent;
use faucet_core::http::Client;
use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::Sha256;
use std::time::Duration;

/// Default PagerDuty Events API v2 endpoint (global).
pub const PAGERDUTY_ENDPOINT: &str = "https://events.pagerduty.com/v2/enqueue";

/// Request header carrying one delivery's stable id (the IETF name).
pub const IDEMPOTENCY_HEADER: &str = "Idempotency-Key";
/// Request header carrying the same id under a faucet-specific name.
pub const EVENT_ID_HEADER: &str = "X-Faucet-Event-Id";
/// The longest wait a `Retry-After` can ask for.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(30);
/// The wait for a throttling answer that states none.
pub const DEFAULT_THROTTLE_WAIT: Duration = Duration::from_secs(1);
/// How many bytes of an error response are read for the diagnostic excerpt.
const ERROR_EXCERPT_BYTES: usize = 512;
/// How long reading that excerpt may take: the status is already known.
const ERROR_EXCERPT_TIMEOUT: Duration = Duration::from_secs(2);

/// What a failed request says about trying again (#1168 R501).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// The receiver asked us to slow down (429, 503): wait, then retry.
    Throttled(Duration),
    /// The request provably did not take effect (connect failure, 5xx, 408).
    Transient,
    /// The request may have taken effect (timeout or reset after connect).
    /// Retried anyway: a duplicate alert is cheaper than a lost one.
    Ambiguous,
    /// The receiver refused it (other 4xx, a refused URL): retrying cannot help.
    Permanent,
}

/// A failed delivery attempt: its retry class and the loggable text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendError {
    pub class: Class,
    pub message: String,
}

impl SendError {
    pub fn new(class: Class, message: impl Into<String>) -> Self {
        Self {
            class,
            message: message.into(),
        }
    }
}

/// Deliver a Slack message.
pub async fn send_slack(
    client: &Client,
    cfg: &SlackConfig,
    event: &NotifyEvent,
) -> Result<(), String> {
    send_slack_classified(client, cfg, event, None)
        .await
        .map_err(|e| e.message)
}

/// [`send_slack`] with the delivery id and a classified failure.
pub async fn send_slack_classified(
    client: &Client,
    cfg: &SlackConfig,
    event: &NotifyEvent,
    id: Option<&str>,
) -> Result<(), SendError> {
    let body = render::slack(cfg, event);
    post_json(client, &cfg.webhook_url, &body, id).await
}

/// Deliver a PagerDuty trigger or resolve.
pub async fn send_pagerduty(
    client: &Client,
    cfg: &PagerdutyConfig,
    event: &NotifyEvent,
    action: PdAction,
    dedup_key: &str,
) -> Result<(), String> {
    send_pagerduty_classified(client, cfg, event, action, dedup_key, None)
        .await
        .map_err(|e| e.message)
}

/// [`send_pagerduty`] with the delivery id and a classified failure.
pub async fn send_pagerduty_classified(
    client: &Client,
    cfg: &PagerdutyConfig,
    event: &NotifyEvent,
    action: PdAction,
    dedup_key: &str,
    id: Option<&str>,
) -> Result<(), SendError> {
    let body = render::pagerduty(cfg, event, action, dedup_key);
    let url = cfg.endpoint.as_deref().unwrap_or(PAGERDUTY_ENDPOINT);
    post_json(client, url, &body, id).await
}

/// Deliver a generic webhook, optionally HMAC-signed.
pub async fn send_webhook(
    client: &Client,
    cfg: &WebhookConfig,
    event: &NotifyEvent,
) -> Result<(), String> {
    send_webhook_classified(client, cfg, event, None)
        .await
        .map_err(|e| e.message)
}

/// [`send_webhook`] with the delivery id and a classified failure.
///
/// The id travels as headers only, outside the HMAC (which covers the body).
/// An operator header of the same name is replaced by the minted value, so one
/// value of each is sent.
pub async fn send_webhook_classified(
    client: &Client,
    cfg: &WebhookConfig,
    event: &NotifyEvent,
    id: Option<&str>,
) -> Result<(), SendError> {
    let permanent = |m: String| SendError::new(Class::Permanent, m);
    let body = render::webhook(cfg, event);
    let raw = serde_json::to_vec(&body)
        .map_err(|e| permanent(format!("serializing webhook body: {e}")))?;

    let mut headers: Vec<(String, String)> = cfg
        .headers
        .iter()
        .filter(|(k, _)| id.is_none() || !is_delivery_id_header(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if let Some(secret) = &cfg.hmac_secret {
        headers.push((
            cfg.signature_header.clone(),
            hmac_sha256_hex(secret.as_bytes(), &raw),
        ));
    }

    let method = reqwest::Method::from_bytes(cfg.method.trim().to_ascii_uppercase().as_bytes())
        .map_err(|_| permanent(format!("invalid HTTP method `{}`", cfg.method)))?;
    let mut req = client
        .request(method, &cfg.url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(raw);
    for (k, v) in &headers {
        req = req.header(k, v);
    }
    req = with_delivery_id(req, id);
    let resp = client.send(req).await.map_err(request_failed)?;
    check_status(resp).await
}

/// Whether `name` is one of the two headers faucet mints per delivery.
pub fn is_delivery_id_header(name: &str) -> bool {
    name.eq_ignore_ascii_case(IDEMPOTENCY_HEADER) || name.eq_ignore_ascii_case(EVENT_ID_HEADER)
}

fn with_delivery_id(req: reqwest::RequestBuilder, id: Option<&str>) -> reqwest::RequestBuilder {
    match id {
        Some(id) => req
            .header(IDEMPOTENCY_HEADER, id)
            .header(EVENT_ID_HEADER, id),
        None => req,
    }
}

/// POST a JSON body.
async fn post_json(
    client: &Client,
    url: &str,
    body: &Value,
    id: Option<&str>,
) -> Result<(), SendError> {
    let req = with_delivery_id(client.post(url).json(body), id);
    let resp = client.send(req).await.map_err(request_failed)?;
    check_status(resp).await
}

/// A failed request, without the request URL: a channel URL (a Slack
/// incoming webhook) is itself a credential, and this text is logged. Sent
/// through [`Client::send`], so the reference policy in scope (a run a caller
/// submitted to `faucet serve`) applies to every channel URL and redirect.
fn request_failed(e: faucet_core::FaucetError) -> SendError {
    match e {
        faucet_core::FaucetError::Http(e) => {
            // A connect failure (a connect timeout included) means the request
            // never left; anything later may have been acted on.
            let class = if e.is_connect() {
                Class::Transient
            } else if e.is_builder() || e.is_redirect() {
                // Refused locally (a request that cannot be built, a redirect
                // the policy stops): nothing reached the receiver, and a retry
                // would fail the same way.
                Class::Permanent
            } else {
                Class::Ambiguous
            };
            SendError::new(class, format!("request failed: {}", e.without_url()))
        }
        faucet_core::FaucetError::Config(_) => SendError::new(
            Class::Permanent,
            "request refused: the channel URL is outside the server's reference policy",
        ),
        _ => SendError::new(Class::Ambiguous, "request failed"),
    }
}

/// The wait a `Retry-After` value asks for: delta-seconds or an HTTP date,
/// capped at [`MAX_RETRY_AFTER`]. `None` when it is neither.
pub fn parse_retry_after(value: &str, now: chrono::DateTime<chrono::Utc>) -> Option<Duration> {
    let value = value.trim();
    let wait = if let Ok(secs) = value.parse::<u64>() {
        Duration::from_secs(secs)
    } else {
        let at = chrono::DateTime::parse_from_rfc2822(value).ok()?;
        (at.with_timezone(&chrono::Utc) - now)
            .to_std()
            .unwrap_or(Duration::ZERO)
    };
    Some(wait.min(MAX_RETRY_AFTER))
}

/// The retry class of a non-2xx status.
fn classify_status(
    status: reqwest::StatusCode,
    retry_after: Option<&str>,
    now: chrono::DateTime<chrono::Utc>,
) -> Class {
    match status.as_u16() {
        429 | 503 => Class::Throttled(
            retry_after
                .and_then(|v| parse_retry_after(v, now))
                .unwrap_or(DEFAULT_THROTTLE_WAIT),
        ),
        408 | 500..=599 => Class::Transient,
        _ => Class::Permanent,
    }
}

/// A 2xx is success; anything else is an error carrying the status + a short
/// body excerpt (helps diagnose a bad Slack/PD token without leaking much).
/// The excerpt is bounded in bytes and time and can never replace the status.
async fn check_status(resp: reqwest::Response) -> Result<(), SendError> {
    let status = resp.status();
    if status.is_success() {
        return Ok(());
    }
    let retry_after = resp
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let class = classify_status(status, retry_after.as_deref(), chrono::Utc::now());
    let body = tokio::time::timeout(
        ERROR_EXCERPT_TIMEOUT,
        faucet_core::http::bounded_error_text(resp, ERROR_EXCERPT_BYTES),
    )
    .await
    .unwrap_or_default();
    let excerpt: String = body.chars().take(200).collect();
    Err(SendError::new(
        class,
        format!("HTTP {status}: {}", faucet_core::redact::redact(&excerpt)),
    ))
}

/// Lowercase-hex HMAC-SHA256 of `data` under `key`.
fn hmac_sha256_hex(key: &[u8], data: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    let bytes = mac.finalize().into_bytes();
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
    }
    out
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;

    #[test]
    fn other_request_errors_carry_no_detail() {
        assert_eq!(
            request_failed(faucet_core::FaucetError::Source("at http://secret".into())).message,
            "request failed"
        );
        assert!(
            request_failed(faucet_core::FaucetError::Config("x".into()))
                .message
                .contains("policy")
        );
    }

    #[tokio::test]
    async fn a_transport_error_does_not_carry_the_webhook_url() {
        let cfg = crate::notify::spec::SlackConfig {
            webhook_url: "http://127.0.0.1:1/services/T000/B000/SECRETTOKEN".into(),
            channel: None,
            username: None,
        };
        let err = send_slack(
            &Client::new().unwrap(),
            &cfg,
            &crate::notify::NotifyEvent::run_failure("p", "", "s", "m"),
        )
        .await
        .unwrap_err();
        assert!(err.starts_with("request failed"), "{err}");
        assert!(!err.contains("SECRETTOKEN"), "{err}");
        assert!(!err.contains("127.0.0.1"), "{err}");
    }

    /// A channel URL outside the reference policy in scope is refused
    /// before any request is made.
    #[tokio::test]
    async fn a_channel_url_outside_the_scoped_reference_policy_is_refused() {
        let cfg: WebhookConfig = serde_json::from_value(serde_json::json!({
            "url": "http://169.254.169.254/latest/meta-data/",
            "method": "POST"
        }))
        .unwrap();
        let policy = std::sync::Arc::new(faucet_core::resolve::ReferencePolicy::deny_all());
        let err = faucet_core::http::with_reference_policy(
            policy,
            send_webhook(
                &Client::new().unwrap(),
                &cfg,
                &crate::notify::NotifyEvent::run_failure("p", "", "s", "m"),
            ),
        )
        .await
        .unwrap_err();
        assert!(err.starts_with("request refused"), "{err}");
        assert!(!err.contains("169.254"), "{err}");
    }

    #[test]
    fn hmac_matches_known_vector() {
        // RFC 4231 test case 1: key = 0x0b*20, data = "Hi There".
        let key = [0x0bu8; 20];
        let got = hmac_sha256_hex(&key, b"Hi There");
        assert_eq!(
            got,
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
    }

    #[test]
    fn hmac_is_deterministic() {
        let a = hmac_sha256_hex(b"secret", b"payload");
        let b = hmac_sha256_hex(b"secret", b"payload");
        assert_eq!(a, b);
        assert_ne!(a, hmac_sha256_hex(b"secret", b"other"));
        assert_eq!(a.len(), 64); // 32 bytes hex
    }

    // ── #1168 R500, R501 ─────────────────────────────────────────────────

    fn at(secs_after_epoch: i64) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp(secs_after_epoch, 0).unwrap()
    }

    #[test]
    fn retry_after_parses_seconds_dates_and_garbage() {
        let now = at(1_700_000_000);
        assert_eq!(parse_retry_after("7", now), Some(Duration::from_secs(7)));
        assert_eq!(parse_retry_after(" 0 ", now), Some(Duration::ZERO));
        assert_eq!(parse_retry_after("soon", now), None);
        assert_eq!(parse_retry_after("", now), None);
        // An HTTP date 5 s ahead of `now`.
        let date = (now + chrono::Duration::seconds(5)).to_rfc2822();
        assert_eq!(parse_retry_after(&date, now), Some(Duration::from_secs(5)));
        // A date in the past means "now".
        let past = (now - chrono::Duration::seconds(50)).to_rfc2822();
        assert_eq!(parse_retry_after(&past, now), Some(Duration::ZERO));
        // Over the cap.
        assert_eq!(parse_retry_after("3600", now), Some(MAX_RETRY_AFTER));
    }

    #[test]
    fn statuses_classify_by_what_a_retry_could_do() {
        use reqwest::StatusCode as S;
        let now = at(1_700_000_000);
        let c = |code: u16, ra: Option<&str>| classify_status(S::from_u16(code).unwrap(), ra, now);
        assert_eq!(c(429, Some("3")), Class::Throttled(Duration::from_secs(3)));
        assert_eq!(c(429, None), Class::Throttled(DEFAULT_THROTTLE_WAIT));
        assert_eq!(
            c(503, Some("junk")),
            Class::Throttled(DEFAULT_THROTTLE_WAIT)
        );
        for code in [408, 500, 502, 504] {
            assert_eq!(c(code, None), Class::Transient, "{code}");
        }
        for code in [400, 401, 403, 404, 422] {
            assert_eq!(c(code, None), Class::Permanent, "{code}");
        }
    }

    /// A raw server answering `head` and then `body`, optionally stalling.
    async fn raw_server(head: &'static str, body: Vec<u8>, stall: bool) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let body = body.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                    if stall {
                        std::future::pending::<()>().await;
                    }
                });
            }
        });
        format!("http://{addr}/x")
    }

    fn slack_cfg(url: String) -> SlackConfig {
        SlackConfig {
            webhook_url: url,
            channel: None,
            username: None,
        }
    }

    fn event() -> crate::notify::NotifyEvent {
        crate::notify::NotifyEvent::run_failure("p", "", "s", "m")
    }

    /// A huge error body is read only up to its bound.
    #[tokio::test]
    async fn a_huge_error_body_is_bounded() {
        let url = raw_server(
            "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 5242880\r\n\r\n",
            vec![b'x'; 5 * 1024 * 1024],
            false,
        )
        .await;
        let started = std::time::Instant::now();
        let err = send_slack_classified(&Client::new().unwrap(), &slack_cfg(url), &event(), None)
            .await
            .unwrap_err();
        assert_eq!(err.class, Class::Transient);
        assert!(err.message.starts_with("HTTP 500"), "{}", err.message);
        // "HTTP 500 Internal Server Error: " plus the 200-char excerpt.
        assert!(
            err.message.chars().count() <= 32 + 200,
            "{}",
            err.message.len()
        );
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    /// A status whose body never finishes still yields its status, not a
    /// timeout.
    #[tokio::test]
    async fn a_stalled_error_body_keeps_the_status() {
        let url = raw_server(
            "HTTP/1.1 429 Too Many Requests\r\ncontent-length: 1000\r\nretry-after: 2\r\n\r\n",
            b"slow down".to_vec(),
            true,
        )
        .await;
        let started = std::time::Instant::now();
        let err = send_slack_classified(&Client::new().unwrap(), &slack_cfg(url), &event(), None)
            .await
            .unwrap_err();
        assert!(err.message.starts_with("HTTP 429"), "{}", err.message);
        assert_eq!(err.class, Class::Throttled(Duration::from_secs(2)));
        assert!(
            started.elapsed() < Duration::from_millis(3500),
            "{:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn a_refused_connection_is_transient() {
        let err = send_slack_classified(
            &Client::new().unwrap(),
            &slack_cfg("http://127.0.0.1:1/x".into()),
            &event(),
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(err.class, Class::Transient, "{}", err.message);
    }

    /// A read timeout after the connection was made may have been acted on.
    #[tokio::test]
    async fn a_read_timeout_after_connect_is_ambiguous() {
        let url = raw_server("", Vec::new(), true).await;
        let client = Client::builder()
            .timeout(Duration::from_millis(300))
            .build()
            .unwrap();
        let err = send_slack_classified(&client, &slack_cfg(url), &event(), None)
            .await
            .unwrap_err();
        assert_eq!(err.class, Class::Ambiguous, "{}", err.message);
    }
}
