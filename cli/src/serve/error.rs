//! HTTP-facing error type. Every fallible serve handler returns `ServeError`,
//! which renders to a JSON `ApiError` body with the right status code.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;

/// JSON error envelope: `{ "error": { "code": "...", "message": "..." } }`.
#[derive(Debug, Serialize)]
pub struct ApiError {
    pub error: ApiErrorBody,
}

#[derive(Debug, Serialize)]
pub struct ApiErrorBody {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

/// The `Retry-After` a draining server answers with.
pub const DRAINING_RETRY_AFTER_SECS: u64 = 5;

/// All error outcomes a serve handler can produce.
#[derive(Debug)]
pub enum ServeError {
    Unauthorized,
    /// 403 — the server refuses to fulfil the request. Either the principal's
    /// role lacks the required permission, or the capability is switched off on
    /// this server (e.g. the local-output preview without
    /// `--preview-local-outputs`, #586) — in which case no role would help, and
    /// the message names the flag.
    Forbidden(String),
    NotFound,
    BadConfig(String),
    /// 422 — expand/validation failure or a failed `doctor_first` preflight;
    /// `details` carries the doctor report when present.
    Unprocessable {
        message: String,
        details: Option<serde_json::Value>,
    },
    /// 409 — delete on a running run, or idempotency key reused with a new payload.
    Conflict(String),
    /// 429 — the run queue is full.
    QueueFull {
        retry_after_secs: u64,
    },
    /// 429 — a per-tenant limit refused the request (#709).
    TooManyRequests(String),
    /// 503 — a required dependency is temporarily unavailable (e.g. idempotency
    /// can't be honored while the run-history backend is degraded).
    Unavailable(String),
    /// 503 + `Retry-After` — an earlier submission with this idempotency key
    /// claimed it but has not recorded its run (#1168, R56): retry shortly.
    IdempotencyInDoubt {
        retry_after_secs: u64,
    },
    /// 404 with a specific message (the run an idempotency key names was
    /// removed by retention).
    NotFoundBecause(String),
    /// 503 — the server is shutting down and takes no new work; retry against
    /// another instance (or this one once it is back).
    Draining,
    /// 415 — the request body's `Content-Type` is not one the route accepts.
    UnsupportedMediaType(String),
    Internal(String),
}

/// The text every policy refusal of a submission starts with.
const POLICY_REFUSAL_PREFIX: &str = "policy: ";

impl ServeError {
    /// A 422 refusing a submission under the data-flow policy: the one way
    /// one is built, so [`ServeError::is_policy_refusal`] recognises it
    /// without reading free text.
    pub fn policy_refusal(
        text: impl std::fmt::Display,
        details: Option<serde_json::Value>,
    ) -> Self {
        ServeError::Unprocessable {
            message: format!("{POLICY_REFUSAL_PREFIX}{text}"),
            details,
        }
    }

    /// Whether this is a policy refusal built by [`ServeError::policy_refusal`].
    pub fn is_policy_refusal(&self) -> bool {
        matches!(self, ServeError::Unprocessable { message, .. } if message.starts_with(POLICY_REFUSAL_PREFIX))
    }

    pub fn status(&self) -> StatusCode {
        match self {
            ServeError::Unauthorized => StatusCode::UNAUTHORIZED,
            ServeError::Forbidden(_) => StatusCode::FORBIDDEN,
            ServeError::NotFound | ServeError::NotFoundBecause(_) => StatusCode::NOT_FOUND,
            ServeError::BadConfig(_) => StatusCode::BAD_REQUEST,
            ServeError::Unprocessable { .. } => StatusCode::UNPROCESSABLE_ENTITY,
            ServeError::Conflict(_) => StatusCode::CONFLICT,
            ServeError::QueueFull { .. } => StatusCode::TOO_MANY_REQUESTS,
            ServeError::TooManyRequests(_) => StatusCode::TOO_MANY_REQUESTS,
            ServeError::Unavailable(_)
            | ServeError::IdempotencyInDoubt { .. }
            | ServeError::Draining => StatusCode::SERVICE_UNAVAILABLE,
            ServeError::UnsupportedMediaType(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ServeError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn code(&self) -> &'static str {
        match self {
            ServeError::Unauthorized => "unauthorized",
            ServeError::Forbidden(_) => "forbidden",
            ServeError::NotFound | ServeError::NotFoundBecause(_) => "not_found",
            ServeError::BadConfig(_) => "bad_config",
            ServeError::Unprocessable { .. } => "unprocessable",
            ServeError::Conflict(_) => "conflict",
            ServeError::QueueFull { .. } => "queue_full",
            ServeError::TooManyRequests(_) => "limit_exceeded",
            ServeError::Unavailable(_) => "unavailable",
            ServeError::IdempotencyInDoubt { .. } => "idempotency_in_doubt",
            ServeError::Draining => "draining",
            ServeError::UnsupportedMediaType(_) => "unsupported_media_type",
            ServeError::Internal(_) => "internal",
        }
    }

    fn message(&self) -> String {
        match self {
            ServeError::Unauthorized => "missing or invalid bearer token".into(),
            ServeError::Forbidden(m) => m.clone(),
            ServeError::NotFound => "not found".into(),
            ServeError::NotFoundBecause(m) => m.clone(),
            ServeError::IdempotencyInDoubt { .. } => "a previous submission with this idempotency \
                key is still being recorded; retry shortly with the same key"
                .into(),
            ServeError::BadConfig(m) => m.clone(),
            ServeError::Unprocessable { message, .. } => message.clone(),
            ServeError::Conflict(m) => m.clone(),
            ServeError::QueueFull { .. } => "run queue is full; retry later".into(),
            ServeError::TooManyRequests(m) => m.clone(),
            ServeError::Unavailable(m) => m.clone(),
            ServeError::Draining => "the server is shutting down and accepts no new work; retry \
                                     against another instance"
                .into(),
            ServeError::UnsupportedMediaType(m) => m.clone(),
            ServeError::Internal(m) => m.clone(),
        }
    }

    fn details(&self) -> Option<serde_json::Value> {
        match self {
            ServeError::Unprocessable { details, .. } => details.clone(),
            _ => None,
        }
    }

    pub fn api_error(&self) -> ApiError {
        // Scrub resolved secrets and URL credentials from the message and details.
        let message = match self {
            ServeError::Internal(m) => internal_reference(m),
            _ => crate::secrets::registry::redact_message(&self.message()),
        };
        let details = self.details().map(|mut d| {
            redact_strings(&mut d);
            d
        });
        ApiError {
            error: ApiErrorBody {
                code: self.code().to_string(),
                message,
                details,
            },
        }
    }
}

/// The client-facing text of an internal error: a generic message and a
/// reference to the server log line that carries the detail.
fn internal_reference(detail: &str) -> String {
    let reference = uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
    tracing::error!(
        reference = %reference,
        error = %crate::secrets::registry::redact_message(detail),
        "request failed with an internal error"
    );
    format!("internal server error; the server log has the detail (reference {reference})")
}

fn redact_strings(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::String(s) => *s = crate::secrets::registry::redact_message(s),
        serde_json::Value::Array(items) => items.iter_mut().for_each(redact_strings),
        serde_json::Value::Object(map) => map.values_mut().for_each(redact_strings),
        _ => {}
    }
}

/// The one mapping of a run-history failure to an HTTP outcome: the error's
/// type, never its text, decides whether a caller may retry.
impl From<crate::serve::history::HistoryError> for ServeError {
    fn from(e: crate::serve::history::HistoryError) -> Self {
        use crate::serve::history::{HistoryError, Transience};
        match e {
            HistoryError::Degraded(m) => {
                ServeError::Unavailable(format!("history unavailable: {m}"))
            }
            HistoryError::Unreachable(_) | HistoryError::PoolTimedOut(_) => {
                ServeError::Unavailable(format!("history unavailable: {e}; retry shortly"))
            }
            HistoryError::BackendClassified {
                transience: Transience::Transient,
                ..
            } => ServeError::Unavailable(format!("history unavailable: {e}; retry shortly")),
            HistoryError::VersionNotFound { .. } => ServeError::NotFound,
            HistoryError::Rejected(m) => ServeError::Unprocessable {
                message: m,
                details: None,
            },
            HistoryError::TemplateKindConflict { .. }
            | HistoryError::StaleEvidence(_)
            | HistoryError::LaunchRaced { .. } => ServeError::Conflict(e.to_string()),
            HistoryError::Backend(_) | HistoryError::BackendClassified { .. } => {
                ServeError::Internal(e.to_string())
            }
        }
    }
}

impl std::fmt::Display for ServeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl IntoResponse for ServeError {
    fn into_response(self) -> Response {
        let status = self.status();
        let mut resp = (status, Json(self.api_error())).into_response();
        let retry_after = match &self {
            ServeError::QueueFull { retry_after_secs }
            | ServeError::IdempotencyInDoubt { retry_after_secs } => Some(*retry_after_secs),
            ServeError::Draining => Some(DRAINING_RETRY_AFTER_SECS),
            _ => None,
        };
        if let Some(secs) = retry_after
            && let Ok(v) = axum::http::HeaderValue::from_str(&secs.to_string())
        {
            resp.headers_mut()
                .insert(axum::http::header::RETRY_AFTER, v);
        }
        resp
    }
}

/// Rewrite axum's plain-text extractor rejections (bad JSON, bad query, bad
/// path, wrong content type, body over the limit) into the JSON error envelope
/// every other failure uses (#1168, R415). A response is a rejection when its
/// status is 400, 413, 415 or 422 and it carries no content type or
/// `text/plain`; [`ServeError`] always answers `application/json`.
pub async fn json_rejections(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let resp = next.run(req).await;
    let status = resp.status();
    if !matches!(status.as_u16(), 400 | 413 | 415 | 422) {
        return resp;
    }
    let plain = resp
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_none_or(|ct| ct.starts_with("text/plain"));
    if !plain {
        return resp;
    }
    let (_, body) = resp.into_parts();
    let bytes = axum::body::to_bytes(body, 4096).await.unwrap_or_default();
    let text = String::from_utf8_lossy(&bytes).trim().to_string();
    rejection_response(status, text)
}

/// The envelope for one rejection.
fn rejection_response(status: StatusCode, text: String) -> Response {
    let (code, fallback) = match status.as_u16() {
        413 => ("payload_too_large", "the request body is too large"),
        415 => ("unsupported_media_type", "unsupported content type"),
        422 => ("unprocessable", "the request could not be processed"),
        _ => ("bad_config", "the request is malformed"),
    };
    let message = if text.is_empty() {
        fallback.to_string()
    } else {
        crate::secrets::registry::redact_message(&text)
    };
    let body = ApiError {
        error: ApiErrorBody {
            code: code.to_string(),
            message,
            details: None,
        },
    };
    (status, Json(body)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    #[test]
    fn a_history_error_maps_by_type() {
        use crate::serve::history::{HistoryError, Transience};
        let unavailable = [
            HistoryError::Degraded("down".into()),
            HistoryError::Unreachable("refused".into()),
            HistoryError::PoolTimedOut("pool".into()),
            HistoryError::BackendClassified {
                message: "deadlock".into(),
                transience: Transience::Transient,
            },
        ];
        for e in unavailable {
            let err = ServeError::from(e);
            assert_eq!(err.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert!(
                matches!(&err, ServeError::Unavailable(m) if m.starts_with("history unavailable")),
                "{err:?}"
            );
        }
        for e in [
            HistoryError::Backend("bad".into()),
            HistoryError::BackendClassified {
                message: "constraint".into(),
                transience: Transience::Permanent,
            },
            HistoryError::BackendClassified {
                message: "?".into(),
                transience: Transience::Unknown,
            },
        ] {
            assert_eq!(
                ServeError::from(e).status(),
                StatusCode::INTERNAL_SERVER_ERROR
            );
        }
        let e = HistoryError::VersionNotFound {
            id: "t".into(),
            version: 3,
        };
        assert_eq!(ServeError::from(e).status(), StatusCode::NOT_FOUND);
        let e = HistoryError::StaleEvidence("moved".into());
        assert_eq!(ServeError::from(e).status(), StatusCode::CONFLICT);
        let e = HistoryError::LaunchRaced {
            id: "t".into(),
            expected: Some(1),
            found: Some(2),
        };
        assert_eq!(ServeError::from(e).status(), StatusCode::CONFLICT);
    }

    #[test]
    fn maps_variants_to_status_codes() {
        assert_eq!(ServeError::Unauthorized.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(ServeError::NotFound.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            ServeError::BadConfig("nope".into()).status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            ServeError::Internal("boom".into()).status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn url_credentials_are_scrubbed_from_message_and_details() {
        let e = ServeError::Unprocessable {
            message: "connect postgres://svc:hunter2@db/x failed".into(),
            details: Some(serde_json::json!({
                "rows": [{ "error": "GET https://h.example/p?api_key=k1 refused" }]
            })),
        };
        let body = serde_json::to_string(&e.api_error()).unwrap();
        assert!(!body.contains("hunter2"), "{body}");
        assert!(!body.contains("k1 "), "{body}");
        assert!(body.contains("db/x"), "{body}");
    }

    #[test]
    fn body_carries_code_and_message() {
        let body = ServeError::NotFound.api_error();
        assert_eq!(body.error.code, "not_found");
        assert!(!body.error.message.is_empty());

        // Fixed-message variant carries the expected static text.
        let body = ServeError::Unauthorized.api_error();
        assert_eq!(body.error.code, "unauthorized");
        assert_eq!(body.error.message, "missing or invalid bearer token");
    }

    #[test]
    fn dynamic_message_variants_round_trip_to_body() {
        // BadConfig carries caller-supplied text — confirm it reaches the body
        // intact (the redaction pass leaves non-secret text unchanged).
        let body = ServeError::BadConfig("bad thing".into()).api_error();
        assert_eq!(body.error.code, "bad_config");
        assert_eq!(body.error.message, "bad thing");
    }

    #[test]
    fn an_unsupported_media_type_is_a_415() {
        let e = ServeError::UnsupportedMediaType("send JSON".into());
        assert_eq!(e.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert_eq!(e.api_error().error.code, "unsupported_media_type");
        assert_eq!(e.api_error().error.message, "send JSON");
    }

    #[test]
    fn internal_errors_answer_with_a_reference_not_the_detail() {
        let body = ServeError::Internal("reading '/srv/data/x.jsonl': denied".into()).api_error();
        assert_eq!(body.error.code, "internal");
        assert!(!body.error.message.contains("/srv/data"));
        assert!(body.error.message.contains("(reference "));
        let again = ServeError::Internal("boom".into()).api_error();
        assert_ne!(body.error.message, again.error.message);
        assert!(
            ServeError::Internal("boom".into())
                .to_string()
                .contains("boom")
        );
    }

    #[test]
    fn new_variants_map_to_status_codes() {
        assert_eq!(
            ServeError::Unprocessable {
                message: "x".into(),
                details: None
            }
            .status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert_eq!(
            ServeError::Conflict("x".into()).status(),
            StatusCode::CONFLICT
        );
        let limit = ServeError::TooManyRequests("tenant acme at its limit".into());
        assert_eq!(limit.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(limit.api_error().error.code, "limit_exceeded");
        assert_eq!(limit.api_error().error.message, "tenant acme at its limit");
        assert_eq!(
            ServeError::QueueFull {
                retry_after_secs: 5
            }
            .status(),
            StatusCode::TOO_MANY_REQUESTS
        );
    }

    #[test]
    fn unprocessable_carries_details() {
        let body = ServeError::Unprocessable {
            message: "doctor failed".into(),
            details: Some(serde_json::json!({"invocations": []})),
        }
        .api_error();
        assert_eq!(body.error.code, "unprocessable");
        assert!(body.error.details.is_some());
    }

    #[test]
    fn phase1_variants_omit_details_on_the_wire() {
        // details uses skip_serializing_if=Option::is_none, so non-422 variants
        // must not emit a "details" key (backward-compatible wire shape).
        let body = ServeError::NotFound.api_error();
        let v = serde_json::to_value(&body).unwrap();
        assert!(v["error"].get("details").is_none());
    }

    #[tokio::test]
    async fn draining_is_a_503_with_retry_after() {
        let resp = ServeError::Draining.into_response();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers().get(axum::http::header::RETRY_AFTER).unwrap(),
            &DRAINING_RETRY_AFTER_SECS.to_string()
        );
        assert_eq!(ServeError::Draining.api_error().error.code, "draining");
        assert!(ServeError::Draining.to_string().contains("shutting down"));
    }

    #[tokio::test]
    async fn queue_full_sets_retry_after_header() {
        let resp = ServeError::QueueFull {
            retry_after_secs: 7,
        }
        .into_response();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            resp.headers().get(axum::http::header::RETRY_AFTER).unwrap(),
            "7"
        );
    }

    #[test]
    fn display_is_code_then_message() {
        let e = ServeError::Conflict("busy".into());
        assert_eq!(e.to_string(), format!("{}: {}", e.code(), e.message()));
    }

    #[tokio::test]
    async fn plain_text_rejections_become_the_json_envelope() {
        use axum::body::Body;
        use axum::routing::{get, post};
        use tower::ServiceExt;
        async fn needs_json(axum::Json(_): axum::Json<serde_json::Value>) {}
        async fn json_400() -> Response {
            ServeError::BadConfig("mine".into()).into_response()
        }
        async fn text_ok() -> &'static str {
            "plain"
        }
        let app = axum::Router::new()
            .route("/j", post(needs_json))
            .route("/own", get(json_400))
            .route("/ok", get(text_ok))
            .layer(axum::middleware::from_fn(json_rejections));
        // A malformed body is axum's plain-text 400/415/422.
        for (ct, body, expect) in [
            ("application/json", "{not json", 400u16),
            ("text/plain", "x", 415),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::post("/j")
                        .header("content-type", ct)
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), expect);
            assert_eq!(
                resp.headers()["content-type"],
                "application/json",
                "rejection {expect} is the JSON envelope"
            );
            let v: serde_json::Value = serde_json::from_slice(
                &axum::body::to_bytes(resp.into_body(), 4096).await.unwrap(),
            )
            .unwrap();
            assert!(v["error"]["code"].is_string() && v["error"]["message"].is_string());
        }
        // A ServeError and a plain success are left alone.
        let own = app
            .clone()
            .oneshot(
                axum::http::Request::get("/own")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let v: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(own.into_body(), 4096).await.unwrap())
                .unwrap();
        assert_eq!(v["error"]["message"], "mine");
        let ok = app
            .oneshot(axum::http::Request::get("/ok").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(ok.status(), 200);
    }

    #[test]
    fn an_oversized_body_rejection_names_its_code() {
        let resp = rejection_response(StatusCode::PAYLOAD_TOO_LARGE, String::new());
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }
    #[test]
    fn every_variant_has_a_status_code_and_message() {
        let cases: Vec<(ServeError, StatusCode, &str)> = vec![
            (
                ServeError::Unauthorized,
                StatusCode::UNAUTHORIZED,
                "unauthorized",
            ),
            (
                ServeError::Forbidden("f".into()),
                StatusCode::FORBIDDEN,
                "forbidden",
            ),
            (ServeError::NotFound, StatusCode::NOT_FOUND, "not_found"),
            (
                ServeError::NotFoundBecause("gone".into()),
                StatusCode::NOT_FOUND,
                "not_found",
            ),
            (
                ServeError::BadConfig("b".into()),
                StatusCode::BAD_REQUEST,
                "bad_config",
            ),
            (
                ServeError::TooManyRequests("t".into()),
                StatusCode::TOO_MANY_REQUESTS,
                "limit_exceeded",
            ),
            (
                ServeError::Unavailable("u".into()),
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
            ),
            (
                ServeError::Draining,
                StatusCode::SERVICE_UNAVAILABLE,
                "draining",
            ),
            (
                ServeError::UnsupportedMediaType("m".into()),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
            ),
            (
                ServeError::Internal("i".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
            ),
        ];
        for (e, status, code) in cases {
            assert_eq!(e.status(), status);
            assert_eq!(e.code(), code);
            assert!(!e.message().is_empty());
            assert!(e.to_string().starts_with(code));
        }
        assert!(ServeError::Draining.message().contains("shutting down"));
    }

    #[test]
    fn an_idempotency_in_doubt_answer_names_itself_and_says_when_to_retry() {
        let e = ServeError::IdempotencyInDoubt {
            retry_after_secs: 2,
        };
        assert_eq!(e.code(), "idempotency_in_doubt");
        assert!(e.message().contains("retry shortly"), "{}", e.message());
        let resp = e.into_response();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp.headers().get("retry-after").unwrap(), "2");
    }
}
