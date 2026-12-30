//! Export a batch of buffered lines as an OTLP `ExportLogsServiceRequest`
//! (#806), over gRPC or HTTP/protobuf. A batch counts as delivered only on a
//! successful response; the caller advances its watermark after that.

use crate::logship::ShipLine;
use crate::logship::record::severity_number;
use faucet_core::{OtelConfig, OtelProtocol};
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost_otlp::Message as _;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

/// Lines per export request.
pub const BATCH_LINES: usize = 512;
/// Approximate bytes per export request.
pub const BATCH_BYTES: u64 = 1024 * 1024;
/// The most of an acknowledgment body that is read.
pub const MAX_ACK_BYTES: usize = 1024 * 1024;
/// Consecutive undecodable acknowledgments after which the exporter accepts
/// them (see [`AckLearning`]).
pub const UNDECODABLE_ACKS_BEFORE_ACCEPT: u32 = 3;

/// What an exporter has learned about how its collector acknowledges: a 2xx
/// proves the request was accepted and only the rejected count is unknown, so
/// retrying an unreadable acknowledgment forever would duplicate a stream at a
/// collector that took every batch. The first
/// [`UNDECODABLE_ACKS_BEFORE_ACCEPT`] consecutive undecodable acknowledgments
/// are failures (retried with the normal backoff); after that the exporter is
/// marked "acks unverifiable" and accepts them with one WARN and a counter. Any
/// decodable (or empty) acknowledgment clears the mark. In memory and per
/// exporter: a restart or another instance learns again (a few extra
/// duplicates at most).
#[derive(Debug, Default)]
pub struct AckLearning {
    consecutive: AtomicU32,
    unverifiable: AtomicBool,
}

impl AckLearning {
    /// A decodable or empty acknowledgment: forget everything.
    fn clear(&self) {
        self.consecutive.store(0, Ordering::SeqCst);
        self.unverifiable.store(false, Ordering::SeqCst);
    }

    /// An undecodable 2xx acknowledgment: `true` when it is to be accepted.
    fn undecodable(&self) -> bool {
        if self.unverifiable.load(Ordering::SeqCst) {
            return true;
        }
        let n = self.consecutive.fetch_add(1, Ordering::SeqCst) + 1;
        if n >= UNDECODABLE_ACKS_BEFORE_ACCEPT {
            self.unverifiable.store(true, Ordering::SeqCst);
            tracing::warn!(
                "the OTLP/HTTP collector's acknowledgments cannot be decoded; accepting them from now on when they declare a protobuf or JSON type, or none (a 2xx proves delivery, only the rejected-record count is unknown)"
            );
        }
        false
    }
}

/// Whether an undecodable 2xx may still be accepted as an acknowledgment once
/// the exporter learned its collector answers that way: only when the answer
/// declares a type an OTLP response uses (protobuf or JSON) or none at all.
/// An auth gateway, captive portal or CDN can answer 200 with an HTML or plain
/// text page ("Login required") without forwarding anything, and accepting it
/// would advance the spool past lines no collector received: silent loss. A
/// refused acknowledgment is retried and visible (counted, alerted, and bounded
/// by the buffer's `max_age` / `max_bytes` drops), so it is the safe side.
fn acceptable_ack_type(content_type: &str) -> bool {
    let t = content_type.trim().to_ascii_lowercase();
    t.is_empty() || t.contains("protobuf") || t.contains("json")
}

/// The top-level keys an OTLP/JSON `ExportLogsServiceResponse` can carry.
const OTLP_JSON_RESPONSE_KEYS: [&str; 2] = ["partialSuccess", "partial_success"];

/// One OTLP/HTTP acknowledgment body, decoded.
#[derive(Debug, PartialEq, Eq)]
enum Ack {
    /// An empty body: a full-success acknowledgment (the proto3 default).
    Empty,
    /// The number of records the collector rejected.
    Rejected(u64),
    /// Not an `ExportLogsServiceResponse` (protobuf or JSON).
    Undecodable,
}

/// Decode an acknowledgment: empty, protobuf, or JSON (`partialSuccess`).
fn parse_ack(body: &[u8], content_type: &str) -> Ack {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ack::Empty;
    }
    let jsonish = content_type.to_ascii_lowercase().contains("json")
        || body.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'{');
    if jsonish {
        let Ok(v) = serde_json::from_slice::<serde_json::Value>(body) else {
            return Ack::Undecodable;
        };
        // Only an object an OTLP response could be: `{"error": "unauthorized"}`
        // from a gateway is no acknowledgment, even with a 200.
        let Some(obj) = v.as_object() else {
            return Ack::Undecodable;
        };
        if obj
            .keys()
            .any(|k| !OTLP_JSON_RESPONSE_KEYS.contains(&k.as_str()))
        {
            return Ack::Undecodable;
        }
        let rejected = obj
            .get("partialSuccess")
            .or_else(|| obj.get("partial_success"))
            .map_or(&serde_json::Value::Null, |p| {
                p.get("rejectedLogRecords")
                    .or_else(|| p.get("rejected_log_records"))
                    .unwrap_or(&serde_json::Value::Null)
            });
        return match rejected {
            serde_json::Value::Null => Ack::Rejected(0),
            serde_json::Value::Number(n) => Ack::Rejected(n.as_i64().unwrap_or(0).max(0) as u64),
            // Proto3 JSON writes int64 as a string.
            serde_json::Value::String(t) => t
                .parse::<i64>()
                .map(|n| Ack::Rejected(n.max(0) as u64))
                .unwrap_or(Ack::Undecodable),
            _ => Ack::Undecodable,
        };
    }
    match ExportLogsServiceResponse::decode(body) {
        Ok(r) => Ack::Rejected(
            r.partial_success
                .map(|p| p.rejected_log_records.max(0) as u64)
                .unwrap_or(0),
        ),
        Err(_) => Ack::Undecodable,
    }
}

/// Read at most `max` bytes of a response body. `Err` when the body could not
/// be read to its end (a transport error mid-body): the acknowledgment is
/// then unproven.
async fn read_body_bounded(
    mut r: reqwest::Response,
    max: usize,
) -> Result<Vec<u8>, reqwest::Error> {
    let mut out = Vec::new();
    while let Some(chunk) = r.chunk().await? {
        let room = max.saturating_sub(out.len());
        out.extend_from_slice(&chunk[..chunk.len().min(room)]);
        if out.len() >= max {
            break;
        }
    }
    Ok(out)
}

fn kv(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        key_strindex: 0,
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.to_string())),
        }),
    }
}

fn kv_int(key: &str, value: i64) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        key_strindex: 0,
        value: Some(AnyValue {
            value: Some(any_value::Value::IntValue(value)),
        }),
    }
}

fn hex_bytes(s: &str, len: usize) -> Vec<u8> {
    if s.len() != len * 2 {
        return Vec::new();
    }
    (0..len)
        .map(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16))
        .collect::<Result<Vec<u8>, _>>()
        .unwrap_or_default()
}

fn unix_nanos(ts: &str) -> u64 {
    chrono::DateTime::parse_from_rfc3339(ts)
        .ok()
        .and_then(|t| t.timestamp_nanos_opt())
        .map(|n| n.max(0) as u64)
        .unwrap_or(0)
}

/// Build the request for one run's batch. `run_attrs` (run id, pipeline,
/// tenant) go on every record; the batch's sequence range goes on the scope
/// so a backend can recognise a re-sent batch.
pub fn build_request(
    service_name: &str,
    run_attrs: &BTreeMap<String, String>,
    lines: &[ShipLine],
) -> ExportLogsServiceRequest {
    let observed = chrono::Utc::now()
        .timestamp_nanos_opt()
        .map(|n| n.max(0) as u64)
        .unwrap_or(0);
    let records = lines
        .iter()
        .map(|l| {
            let mut attributes: Vec<KeyValue> = run_attrs
                .iter()
                .filter(|(k, _)| !l.attrs.contains_key(*k))
                .map(|(k, v)| kv(k, v))
                .collect();
            attributes.extend(
                l.attrs
                    .iter()
                    .filter(|(k, _)| !matches!(k.as_str(), "trace_id" | "span_id" | "log_run_id"))
                    .map(|(k, v)| kv(k, v)),
            );
            attributes.push(kv_int("faucet.seq", l.seq as i64));
            LogRecord {
                time_unix_nano: unix_nanos(&l.ts),
                observed_time_unix_nano: observed,
                severity_number: severity_number(&l.level),
                severity_text: l.level.clone(),
                body: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(l.body.clone())),
                }),
                attributes,
                dropped_attributes_count: 0,
                flags: 0,
                trace_id: l
                    .attrs
                    .get("trace_id")
                    .map(|t| hex_bytes(t, 16))
                    .unwrap_or_default(),
                span_id: l
                    .attrs
                    .get("span_id")
                    .map(|s| hex_bytes(s, 8))
                    .unwrap_or_default(),
                event_name: String::new(),
            }
        })
        .collect();
    let mut scope_attrs = Vec::new();
    if let (Some(first), Some(last)) = (lines.first(), lines.last()) {
        scope_attrs.push(kv_int("faucet.batch.first_seq", first.seq as i64));
        scope_attrs.push(kv_int("faucet.batch.last_seq", last.seq as i64));
    }
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![kv("service.name", service_name)],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope {
                    name: "faucet".to_string(),
                    version: env!("CARGO_PKG_VERSION").to_string(),
                    attributes: scope_attrs,
                    dropped_attributes_count: 0,
                }),
                log_records: records,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

/// The OTLP logs client for one collector.
#[derive(Clone)]
pub struct OtlpLogExporter {
    service_name: String,
    timeout: Duration,
    transport: Transport,
    headers: Vec<(String, String)>,
    learning: Arc<AckLearning>,
}

#[derive(Clone)]
enum Transport {
    Grpc(LogsServiceClient<tonic_otlp::transport::Channel>),
    Http {
        client: reqwest::Client,
        url: String,
    },
}

/// `<base>/v1/logs` unless the endpoint already names the path.
pub fn http_logs_endpoint(base: &str) -> String {
    let trimmed = base.trim_end_matches('/');
    if trimmed.ends_with("/v1/logs") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/v1/logs")
    }
}

impl OtlpLogExporter {
    /// A client for `cfg`'s endpoint. Connects lazily, so a collector that is
    /// down at startup is retried on every export.
    pub fn new(cfg: &OtelConfig) -> Result<Self, String> {
        let endpoint = cfg.resolve_endpoint();
        let timeout = Duration::from_secs(cfg.timeout_secs.max(1));
        let transport = match cfg.protocol {
            OtelProtocol::Grpc => {
                let channel = tonic_otlp::transport::Endpoint::from_shared(endpoint.clone())
                    .map_err(|e| format!("otel.endpoint {endpoint}: {e}"))?
                    .connect_timeout(timeout)
                    .timeout(timeout)
                    .connect_lazy();
                Transport::Grpc(LogsServiceClient::new(channel))
            }
            OtelProtocol::Http => Transport::Http {
                client: faucet_core::http::Client::builder()
                    .timeout(timeout)
                    .build_reqwest()
                    .map_err(|e| format!("building the OTLP HTTP client: {e}"))?,
                url: http_logs_endpoint(&endpoint),
            },
        };
        for (k, v) in &cfg.headers {
            tonic_otlp::metadata::MetadataKey::<tonic_otlp::metadata::Ascii>::from_bytes(
                k.to_ascii_lowercase().as_bytes(),
            )
            .map_err(|e| format!("otel.headers: invalid header name '{k}': {e}"))?;
            tonic_otlp::metadata::MetadataValue::<tonic_otlp::metadata::Ascii>::try_from(
                v.as_str(),
            )
            .map_err(|e| format!("otel.headers: invalid value for header '{k}': {e}"))?;
        }
        Ok(Self {
            service_name: cfg.service_name.clone(),
            timeout,
            transport,
            headers: cfg
                .headers
                .iter()
                .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
                .collect(),
            learning: Arc::new(AckLearning::default()),
        })
    }

    /// Export `lines` (one run's batch). `Ok` means the collector acknowledged
    /// it; the number of records it rejected outright is returned. The error
    /// is the sanitized message ([`ExportError::message`]).
    pub async fn export(
        &self,
        run_attrs: &BTreeMap<String, String>,
        lines: &[ShipLine],
    ) -> Result<u64, String> {
        self.export_classified(run_attrs, lines)
            .await
            .map_err(|e| e.message)
    }

    /// [`export`](Self::export), with the failure classified.
    pub async fn export_classified(
        &self,
        run_attrs: &BTreeMap<String, String>,
        lines: &[ShipLine],
    ) -> Result<u64, ExportError> {
        if lines.is_empty() {
            return Ok(0);
        }
        let req = build_request(&self.service_name, run_attrs, lines);
        let resp = match &self.transport {
            Transport::Grpc(client) => {
                let mut client = client.clone();
                let mut request = tonic_otlp::Request::new(req);
                request.set_timeout(self.timeout);
                for (k, v) in &self.headers {
                    if let (Ok(key), Ok(val)) = (
                        tonic_otlp::metadata::MetadataKey::from_bytes(k.as_bytes()),
                        tonic_otlp::metadata::MetadataValue::try_from(v.as_str()),
                    ) {
                        request.metadata_mut().insert(key, val);
                    }
                }
                client
                    .export(request)
                    .await
                    .map_err(|s| ExportError {
                        payload_rejected: s.code() == tonic_otlp::Code::InvalidArgument,
                        message: format!("OTLP gRPC export failed: {}", s.code()),
                        detail: format!("OTLP gRPC export failed: {} ({})", s.message(), s.code()),
                    })?
                    .into_inner()
            }
            Transport::Http { client, url } => {
                let mut rb = client
                    .post(url)
                    .header("content-type", "application/x-protobuf")
                    .body(req.encode_to_vec());
                for (k, v) in &self.headers {
                    rb = rb.header(k.as_str(), v.as_str());
                }
                let r = rb.send().await.map_err(|e| ExportError {
                    payload_rejected: false,
                    message: format!("OTLP HTTP export failed: {}", transport_failure(&e)),
                    detail: format!("OTLP HTTP export to {url} failed: {e}"),
                })?;
                let status = r.status();
                let content_type = r
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                if !status.is_success() {
                    let body = read_body_bounded(r, 256).await.unwrap_or_default();
                    return Err(ExportError {
                        payload_rejected: payload_rejected_status(status.as_u16()),
                        message: format!("OTLP HTTP export returned {status}"),
                        detail: format!(
                            "OTLP HTTP export to {url} returned {status}: {}",
                            String::from_utf8_lossy(&body[..body.len().min(256)])
                        ),
                    });
                }
                // A 2xx whose body cannot be read leaves delivery unproven:
                // always a retriable failure.
                let body = read_body_bounded(r, MAX_ACK_BYTES)
                    .await
                    .map_err(|e| ExportError {
                        payload_rejected: false,
                        message: "OTLP HTTP export acknowledgment unreadable".into(),
                        detail: format!(
                            "OTLP HTTP export to {url}: reading the acknowledgment failed: {e}"
                        ),
                    })?;
                match parse_ack(&body, &content_type) {
                    Ack::Empty => {
                        self.learning.clear();
                        ExportLogsServiceResponse::default()
                    }
                    Ack::Rejected(n) => {
                        self.learning.clear();
                        ExportLogsServiceResponse {
                            partial_success: Some(
                                opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess {
                                    rejected_log_records: n as i64,
                                    error_message: String::new(),
                                },
                            ),
                        }
                    }
                    Ack::Undecodable => {
                        let learned = self.learning.undecodable();
                        if learned && acceptable_ack_type(&content_type) {
                            // Accepted: the 2xx proves delivery (counted as
                            // accepted, not as an export failure).
                            crate::logship::metrics::unreadable_ack_accepted();
                            ExportLogsServiceResponse::default()
                        } else if learned {
                            crate::logship::metrics::unreadable_ack_refused();
                            return Err(ExportError {
                                payload_rejected: false,
                                message: "OTLP HTTP export acknowledgment undecodable".into(),
                                detail: format!(
                                    "OTLP HTTP export to {url}: a 2xx answered with content type \
                                     {content_type:?}, which is not an OTLP response, so delivery \
                                     is unproven: {}",
                                    String::from_utf8_lossy(&body[..body.len().min(128)])
                                ),
                            });
                        } else {
                            return Err(ExportError {
                                payload_rejected: false,
                                message: "OTLP HTTP export acknowledgment undecodable".into(),
                                detail: format!(
                                    "OTLP HTTP export to {url}: the acknowledgment is not an \
                                     ExportLogsServiceResponse: {}",
                                    String::from_utf8_lossy(&body[..body.len().min(128)])
                                ),
                            });
                        }
                    }
                }
            }
        };
        let rejected = resp
            .partial_success
            .map(|p| p.rejected_log_records.max(0) as u64)
            .unwrap_or(0);
        if rejected > 0 {
            crate::logship::metrics::export_error();
        }
        Ok(rejected)
    }

    /// Export `lines`, isolating a line the collector rejects as malformed:
    /// a rejected batch is split in halves and retried, down to the single
    /// line, which is dropped (so one poisoned line never blocks the run).
    ///
    /// A line is dropped only once the collector has accepted another part of
    /// the batch: a collector that rejects everything (a wrong path, a gateway
    /// missing a tenant header) is a delivery failure, so the lines stay
    /// buffered and are retried. Any other failure stops at the first line it
    /// could not deliver.
    pub async fn export_isolating(
        &self,
        run_attrs: &BTreeMap<String, String>,
        lines: &[ShipLine],
    ) -> ExportOutcome {
        let mut out = ExportOutcome::default();
        let mut accepted_any = false;
        // Leading single lines rejected before anything was accepted.
        let mut unproven = 0usize;
        let mut last_rejection = None;
        let mut probed = false;
        // The batch's last line, delivered out of order by the probe: it
        // joins `handled` only once every line before it is handled, so
        // `handled` stays a delivered prefix.
        let mut tail: Option<u64> = None;
        let mut stack: Vec<&[ShipLine]> = vec![lines];
        while let Some(part) = stack.pop() {
            if part.is_empty() {
                continue;
            }
            match self.export_classified(run_attrs, part).await {
                Ok(rejected) => {
                    if !accepted_any {
                        accepted_any = true;
                        out.handled += unproven;
                        out.dropped += unproven as u64;
                        unproven = 0;
                    }
                    out.handled += part.len();
                    out.dropped += rejected.min(part.len() as u64);
                }
                Err(e) if e.payload_rejected && part.len() > 1 => {
                    let (a, b) = part.split_at(part.len() / 2);
                    stack.push(b);
                    stack.push(a);
                    last_rejection = Some(e);
                }
                Err(e) if e.payload_rejected && accepted_any => {
                    out.handled += 1;
                    out.dropped += 1;
                }
                Err(e) if e.payload_rejected => {
                    unproven += 1;
                    last_rejection = Some(e);
                    if unproven < 2 {
                        continue;
                    }
                    // Two lines in a row rejected and none accepted: either
                    // the collector refuses every payload or the batch opens
                    // with two bad lines. The batch's last line, on its own,
                    // tells them apart (once).
                    let last = &lines[lines.len() - 1..];
                    let pending_last = stack
                        .first()
                        .is_some_and(|p| p.as_ptr_range().end == lines.as_ptr_range().end);
                    if probed || !pending_last {
                        break;
                    }
                    probed = true;
                    match self.export_classified(run_attrs, last).await {
                        Ok(rejected) => {
                            accepted_any = true;
                            out.handled += unproven;
                            out.dropped += unproven as u64;
                            tail = Some(rejected.min(1));
                            unproven = 0;
                            let bottom = stack[0];
                            stack[0] = &bottom[..bottom.len() - 1];
                        }
                        Err(e) if e.payload_rejected => break,
                        Err(e) => {
                            out.error = Some(e);
                            break;
                        }
                    }
                }
                Err(e) => {
                    out.error = Some(e);
                    break;
                }
            }
        }
        if let Some(dropped) = tail
            && out.error.is_none()
            && out.handled + 1 == lines.len()
        {
            out.handled += 1;
            out.dropped += dropped;
        }
        if !accepted_any && unproven > 0 && out.error.is_none() {
            out.error = last_rejection.map(|e| ExportError {
                message: format!("{} (the collector accepted no line)", e.message),
                ..e
            });
        }
        out
    }
}

pub use super::{ExportError, ExportOutcome};

/// An HTTP status the collector answers when the payload itself is bad.
fn payload_rejected_status(status: u16) -> bool {
    matches!(status, 400 | 413 | 422)
}

/// A transport failure, without the URL `reqwest` puts in its message.
fn transport_failure(e: &reqwest::Error) -> &'static str {
    if e.is_timeout() {
        "timed out"
    } else if e.is_connect() {
        "could not connect"
    } else {
        "request error"
    }
}

/// Split `lines` into export batches by count and size.
pub fn batches(lines: Vec<ShipLine>) -> Vec<Vec<ShipLine>> {
    let mut out = Vec::new();
    let mut cur = Vec::new();
    let mut bytes = 0u64;
    for l in lines {
        let sz = l.size();
        if !cur.is_empty() && (cur.len() >= BATCH_LINES || bytes + sz > BATCH_BYTES) {
            out.push(std::mem::take(&mut cur));
            bytes = 0;
        }
        bytes += sz;
        cur.push(l);
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn line(seq: u64, attrs: &[(&str, &str)]) -> ShipLine {
        ShipLine {
            seq,
            ts: "2026-01-01T00:00:00.000Z".into(),
            level: "INFO".into(),
            body: format!("line {seq}"),
            attrs: attrs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    #[test]
    fn request_carries_attributes_trace_context_and_seq_range() {
        let run: BTreeMap<String, String> = [("run_id", "r1"), ("pipeline", "p"), ("row", "outer")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let req = build_request(
            "svc",
            &run,
            &[
                line(
                    1,
                    &[
                        ("row", "inner"),
                        ("trace_id", "0123456789abcdef0123456789abcdef"),
                        ("span_id", "0123456789abcdef"),
                        ("log_run_id", "x"),
                    ],
                ),
                line(2, &[("trace_id", "bad")]),
            ],
        );
        let rl = &req.resource_logs[0];
        assert_eq!(
            rl.resource.as_ref().unwrap().attributes[0].key,
            "service.name"
        );
        let sl = &rl.scope_logs[0];
        let scope = sl.scope.as_ref().unwrap();
        assert_eq!(scope.attributes[0].key, "faucet.batch.first_seq");
        assert_eq!(scope.attributes[1].key, "faucet.batch.last_seq");
        let r0 = &sl.log_records[0];
        assert_eq!(r0.severity_number, 9);
        assert_eq!(r0.trace_id.len(), 16);
        assert_eq!(r0.span_id.len(), 8);
        assert!(r0.time_unix_nano > 0);
        let keys: Vec<&str> = r0.attributes.iter().map(|a| a.key.as_str()).collect();
        assert!(keys.contains(&"run_id") && keys.contains(&"pipeline"));
        assert!(!keys.contains(&"trace_id") && !keys.contains(&"log_run_id"));
        let rows: Vec<_> = r0.attributes.iter().filter(|a| a.key == "row").collect();
        assert_eq!(rows.len(), 1, "line attrs win over run attrs");
        assert!(sl.log_records[1].trace_id.is_empty());
        assert!(
            build_request("svc", &run, &[]).resource_logs[0].scope_logs[0]
                .scope
                .as_ref()
                .unwrap()
                .attributes
                .is_empty()
        );
        assert_eq!(unix_nanos("garbage"), 0);
        assert!(hex_bytes("zz", 1).is_empty());
    }

    #[test]
    fn batching_splits_by_count_and_size() {
        let lines: Vec<ShipLine> = (0..(BATCH_LINES as u64 * 2 + 1))
            .map(|i| line(i, &[]))
            .collect();
        let b = batches(lines);
        assert_eq!(b.len(), 3);
        assert_eq!(b[0].len(), BATCH_LINES);
        let mut big = line(1, &[]);
        big.body = "x".repeat(BATCH_BYTES as usize);
        let b = batches(vec![big.clone(), big]);
        assert_eq!(b.len(), 2);
        assert!(batches(Vec::new()).is_empty());
    }

    #[test]
    fn endpoints_and_header_validation() {
        assert_eq!(http_logs_endpoint("http://c:4318"), "http://c:4318/v1/logs");
        assert_eq!(
            http_logs_endpoint("http://c:4318/v1/logs/"),
            "http://c:4318/v1/logs"
        );
        let mut cfg = OtelConfig {
            protocol: OtelProtocol::Http,
            ..Default::default()
        };
        cfg.headers.insert("bad header".into(), "v".into());
        assert!(OtlpLogExporter::new(&cfg).is_err());
        cfg.headers.clear();
        cfg.headers.insert("x-ok".into(), "line\nbreak".into());
        assert!(OtlpLogExporter::new(&cfg).is_err());
        let grpc = OtelConfig {
            endpoint: "not a uri".into(),
            ..Default::default()
        };
        assert!(OtlpLogExporter::new(&grpc).is_err());
    }

    #[test]
    fn only_a_malformed_payload_is_classified_as_rejected() {
        for st in [400, 413, 422] {
            assert!(payload_rejected_status(st), "{st}");
        }
        for st in [401, 403, 404, 408, 429, 500, 503] {
            assert!(!payload_rejected_status(st), "{st}");
        }
    }

    /// A collector that answers 400 to any batch containing `line 3`.
    async fn picky_collector() -> String {
        rejecting_collector(
            |buf| buf.windows(6).any(|w| w == b"line 3"),
            Default::default(),
        )
        .await
    }

    /// A collector that answers 400 to any request body `reject` matches,
    /// counting requests in `hits`.
    pub(crate) async fn rejecting_collector(
        reject: fn(&[u8]) -> bool,
        hits: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> String {
        let respond: Respond = Box::new(move |buf| {
            if reject(buf) {
                b"HTTP/1.1 400 Bad Request\r\nconnection: close\r\ncontent-length: 7\r\n\r\nbad req"
                    .to_vec()
            } else {
                b"HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 0\r\n\r\n".to_vec()
            }
        });
        scripted_collector(std::sync::Arc::new(respond), hits).await
    }

    type Respond = Box<dyn Fn(&[u8]) -> Vec<u8> + Send + Sync>;

    /// A collector that answers each request body with `respond`'s raw bytes.
    async fn scripted_collector(
        respond: std::sync::Arc<Respond>,
        hits: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let respond = respond.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    loop {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        let text = String::from_utf8_lossy(&buf).to_string();
                        if let Some(h) = text.find("\r\n\r\n") {
                            let len = text[..h]
                                .lines()
                                .find_map(|l| {
                                    l.to_ascii_lowercase()
                                        .strip_prefix("content-length:")
                                        .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                                })
                                .unwrap_or(0);
                            if buf.len() >= h + 4 + len {
                                break;
                            }
                        }
                    }
                    let resp = respond(&buf);
                    let _ = sock.write_all(&resp).await;
                });
            }
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn a_rejected_line_is_isolated_and_dropped_and_the_rest_delivered() {
        let ex = OtlpLogExporter::new(&OtelConfig {
            endpoint: picky_collector().await,
            protocol: OtelProtocol::Http,
            timeout_secs: 5,
            ..Default::default()
        })
        .unwrap();
        let lines: Vec<ShipLine> = (1..=5).map(|i| line(i, &[])).collect();
        let e = ex
            .export_classified(&BTreeMap::new(), &lines)
            .await
            .unwrap_err();
        assert!(e.payload_rejected);
        assert_eq!(e.message, "OTLP HTTP export returned 400 Bad Request");
        assert!(e.detail.contains("bad req"));
        let out = ex.export_isolating(&BTreeMap::new(), &lines).await;
        assert_eq!((out.handled, out.dropped), (5, 1));
        assert!(out.error.is_none());
    }

    #[tokio::test]
    async fn records_the_collector_rejects_in_a_partial_success_count_as_dropped() {
        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess;
        let respond: Respond = Box::new(|_| {
            let body = ExportLogsServiceResponse {
                partial_success: Some(ExportLogsPartialSuccess {
                    rejected_log_records: 2,
                    error_message: "attribute limit".into(),
                }),
            }
            .encode_to_vec();
            let mut resp = format!(
                "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-type: application/x-protobuf\r\ncontent-length: {}\r\n\r\n",
                body.len()
            )
            .into_bytes();
            resp.extend_from_slice(&body);
            resp
        });
        let endpoint = scripted_collector(std::sync::Arc::new(respond), Default::default()).await;
        let ex = OtlpLogExporter::new(&OtelConfig {
            endpoint,
            protocol: OtelProtocol::Http,
            timeout_secs: 5,
            ..Default::default()
        })
        .unwrap();
        let lines: Vec<ShipLine> = (1..=5).map(|i| line(i, &[])).collect();
        let out = ex.export_isolating(&BTreeMap::new(), &lines).await;
        assert_eq!((out.handled, out.dropped), (5, 2));
        assert!(out.error.is_none());
    }

    /// A collector that rejects every payload keeps the lines buffered: no
    /// line is dropped without the collector having accepted another one.
    #[tokio::test]
    async fn a_collector_rejecting_everything_drops_nothing() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let endpoint = rejecting_collector(|_| true, hits.clone()).await;
        let ex = OtlpLogExporter::new(&OtelConfig {
            endpoint,
            protocol: OtelProtocol::Http,
            timeout_secs: 5,
            ..Default::default()
        })
        .unwrap();
        let lines: Vec<ShipLine> = (1..=64).map(|i| line(i, &[])).collect();
        let out = ex.export_isolating(&BTreeMap::new(), &lines).await;
        assert_eq!((out.handled, out.dropped), (0, 0));
        let e = out.error.expect("a delivery failure");
        assert!(e.message.contains("accepted no line"), "{}", e.message);
        assert!(e.payload_rejected);
        // Bisects down one spine, not the whole batch.
        assert!(hits.load(std::sync::atomic::Ordering::SeqCst) < 16);
        // A single line alone is retried, not dropped, too.
        let one = ex.export_isolating(&BTreeMap::new(), &lines[..1]).await;
        assert_eq!((one.handled, one.dropped), (0, 0));
        assert!(one.error.is_some());
    }

    /// Two bad lines at the head of a batch are dropped once the collector
    /// takes the batch's last line; the rest are delivered.
    #[tokio::test]
    async fn two_bad_head_lines_do_not_hold_back_the_batch() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let endpoint = rejecting_collector(
            |buf| buf.windows(6).any(|w| w == b"line 1" || w == b"line 2"),
            hits.clone(),
        )
        .await;
        let ex = OtlpLogExporter::new(&OtelConfig {
            endpoint,
            protocol: OtelProtocol::Http,
            timeout_secs: 5,
            ..Default::default()
        })
        .unwrap();
        let lines: Vec<ShipLine> = (1..=8).map(|i| line(i, &[])).collect();
        let out = ex.export_isolating(&BTreeMap::new(), &lines).await;
        assert!(out.error.is_none(), "{:?}", out.error.map(|e| e.message));
        assert_eq!((out.handled, out.dropped), (8, 2));
    }

    /// A collector that rejects lines 1 and 2 and fails transiently on any
    /// request carrying line 3: the probe delivers line 8 out of order,
    /// then the export of line 3 fails.
    pub(crate) async fn probe_then_transient_collector() -> String {
        let respond: Respond = Box::new(|buf| {
            let has = |n: &[u8]| buf.windows(n.len()).any(|w| w == n);
            if has(b"line 1") || has(b"line 2") {
                b"HTTP/1.1 400 Bad Request\r\nconnection: close\r\ncontent-length: 7\r\n\r\nbad req"
                    .to_vec()
            } else if has(b"line 3") {
                b"HTTP/1.1 503 Service Unavailable\r\nconnection: close\r\ncontent-length: 0\r\n\r\n"
                    .to_vec()
            } else {
                b"HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 0\r\n\r\n".to_vec()
            }
        });
        scripted_collector(std::sync::Arc::new(respond), Default::default()).await
    }

    /// `handled` is a delivered prefix: a failure after the probe leaves the
    /// probed last line outside it, so nothing between is skipped.
    #[tokio::test]
    async fn a_failure_after_the_probe_keeps_handled_a_delivered_prefix() {
        let ex = OtlpLogExporter::new(&OtelConfig {
            endpoint: probe_then_transient_collector().await,
            protocol: OtelProtocol::Http,
            timeout_secs: 5,
            ..Default::default()
        })
        .unwrap();
        let lines: Vec<ShipLine> = (1..=8).map(|i| line(i, &[])).collect();
        let out = ex.export_isolating(&BTreeMap::new(), &lines).await;
        let e = out.error.expect("line 3 failed");
        assert!(!e.payload_rejected);
        assert_eq!((out.handled, out.dropped), (2, 2));
    }

    #[tokio::test]
    async fn a_dead_collector_error_names_neither_the_url_nor_a_body() {
        let ex = OtlpLogExporter::new(&OtelConfig {
            endpoint: "http://127.0.0.1:1/secret-path".into(),
            protocol: OtelProtocol::Http,
            timeout_secs: 1,
            ..Default::default()
        })
        .unwrap();
        let e = ex
            .export_classified(&BTreeMap::new(), &[line(1, &[])])
            .await
            .unwrap_err();
        assert!(!e.payload_rejected);
        assert!(!e.message.contains("secret-path"), "{}", e.message);
        assert!(e.detail.contains("secret-path"), "{}", e.detail);
        let out = ex
            .export_isolating(&BTreeMap::new(), &[line(1, &[]), line(2, &[])])
            .await;
        assert_eq!((out.handled, out.dropped), (0, 0));
        assert!(out.error.is_some());
    }

    #[tokio::test]
    async fn an_empty_batch_is_a_no_op_and_a_dead_collector_fails() {
        let cfg = OtelConfig {
            endpoint: "http://127.0.0.1:1".into(),
            protocol: OtelProtocol::Http,
            timeout_secs: 1,
            ..Default::default()
        };
        let ex = OtlpLogExporter::new(&cfg).unwrap();
        assert_eq!(ex.export(&BTreeMap::new(), &[]).await.unwrap(), 0);
        assert!(ex.export(&BTreeMap::new(), &[line(1, &[])]).await.is_err());
        let grpc = OtlpLogExporter::new(&OtelConfig {
            endpoint: "http://127.0.0.1:1".into(),
            timeout_secs: 1,
            ..Default::default()
        })
        .unwrap();
        assert!(
            grpc.export(&BTreeMap::new(), &[line(1, &[])])
                .await
                .is_err()
        );
    }

    // ── #1168 R298 ───────────────────────────────────────────────────────

    fn http_exporter(url: String) -> OtlpLogExporter {
        OtlpLogExporter::new(&OtelConfig {
            endpoint: url,
            protocol: OtelProtocol::Http,
            timeout_secs: 5,
            ..Default::default()
        })
        .unwrap()
    }

    fn answer(status_and_headers: &str, body: &[u8]) -> Vec<u8> {
        let mut r = format!(
            "HTTP/1.1 {status_and_headers}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
        r.extend_from_slice(body);
        r
    }

    async fn fixed_collector(resp: Vec<u8>) -> String {
        let respond: Respond = Box::new(move |_| resp.clone());
        scripted_collector(std::sync::Arc::new(respond), Default::default()).await
    }

    #[test]
    fn a_json_acknowledgment_with_an_unusable_count_is_undecodable() {
        assert_eq!(
            parse_ack(
                b"{\"partialSuccess\":{\"rejectedLogRecords\":\"many\"}}",
                "application/json"
            ),
            Ack::Undecodable
        );
        assert_eq!(
            parse_ack(b"{\"partialSuccess\":{\"rejectedLogRecords\":true}}", ""),
            Ack::Undecodable
        );
        assert_eq!(
            parse_ack(b"{\"partialSuccess\":{\"rejectedLogRecords\":\"-4\"}}", ""),
            Ack::Rejected(0),
            "a negative count is clamped"
        );
    }

    #[test]
    fn acknowledgment_bodies_decode_as_empty_protobuf_or_json() {
        assert_eq!(parse_ack(b"", ""), Ack::Empty);
        assert_eq!(parse_ack(b"  \n", ""), Ack::Empty);
        // A gateway's JSON error with a 200 is no acknowledgment.
        assert_eq!(
            parse_ack(b"{\"error\":\"unauthorized\"}", "application/json"),
            Ack::Undecodable
        );
        assert_eq!(
            parse_ack(b"{\"error\":\"unauthorized\"}", "text/plain"),
            Ack::Undecodable
        );
        assert_eq!(parse_ack(b"[1]", "application/json"), Ack::Undecodable);
        assert_eq!(
            parse_ack(b"{\"partial_success\":{\"rejected_log_records\":2}}", ""),
            Ack::Rejected(2)
        );
        assert_eq!(parse_ack(b"{}", "application/json"), Ack::Rejected(0));
        assert_eq!(parse_ack(b"{\"partialSuccess\":{}}", ""), Ack::Rejected(0));
        assert_eq!(
            parse_ack(
                b"{\"partialSuccess\":{\"rejectedLogRecords\":2}}",
                "application/json"
            ),
            Ack::Rejected(2)
        );
        assert_eq!(
            parse_ack(b"{\"partialSuccess\":{\"rejectedLogRecords\":\"3\"}}", ""),
            Ack::Rejected(3)
        );
        assert_eq!(
            parse_ack(b"{not json", "application/json"),
            Ack::Undecodable
        );
        assert_eq!(parse_ack(b"not protobuf", "text/plain"), Ack::Undecodable);
        assert_eq!(
            parse_ack(b"<html>502</html>", "text/html"),
            Ack::Undecodable
        );
    }

    #[tokio::test]
    async fn an_empty_or_json_acknowledgment_is_a_full_or_partial_success() {
        let lines = [line(1, &[])];
        let ex = http_exporter(fixed_collector(answer("200 OK", b"")).await);
        assert_eq!(ex.export(&BTreeMap::new(), &lines).await, Ok(0));
        let ex = http_exporter(
            fixed_collector(answer("200 OK\r\ncontent-type: application/json", b"{}")).await,
        );
        assert_eq!(ex.export(&BTreeMap::new(), &lines).await, Ok(0));
        let ex = http_exporter(
            fixed_collector(answer(
                "200 OK\r\ncontent-type: application/json",
                b"{\"partialSuccess\":{\"rejectedLogRecords\":2}}",
            ))
            .await,
        );
        assert_eq!(ex.export(&BTreeMap::new(), &lines).await, Ok(2));
    }

    /// An undecodable acknowledgment is a failure three times, then the
    /// exporter has learned its collector and accepts it; a decodable answer
    /// forgets the lesson.
    #[tokio::test]
    async fn undecodable_acknowledgments_are_retried_three_times_then_accepted() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut scripted = vec![answer("200 OK", b"not protobuf"); 3];
        scripted.push(answer("200 OK", b"not protobuf"));
        scripted.push(answer("200 OK", b""));
        scripted.extend(vec![answer("200 OK", b"not protobuf"); 3]);
        let queue = std::sync::Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from(
            scripted,
        )));
        let respond: Respond = Box::new(move |_| {
            queue
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| answer("200 OK", b""))
        });
        let ex = http_exporter(scripted_collector(std::sync::Arc::new(respond), hits).await);
        let lines = [line(1, &[])];
        let run = BTreeMap::new();
        for n in 1..=3 {
            let e = ex.export_classified(&run, &lines).await.unwrap_err();
            assert!(!e.payload_rejected, "attempt {n}");
            assert_eq!(e.message, "OTLP HTTP export acknowledgment undecodable");
        }
        assert_eq!(ex.export(&run, &lines).await, Ok(0), "the 4th is accepted");
        // An empty acknowledgment clears the mark: three failures again.
        assert_eq!(ex.export(&run, &lines).await, Ok(0));
        for _ in 0..3 {
            assert!(ex.export(&run, &lines).await.is_err());
        }
    }

    /// After the learning bound an undecodable 2xx is accepted only for a
    /// protobuf, JSON or absent content type: an HTML page from a gateway or
    /// captive portal stays a retriable failure forever.
    #[tokio::test]
    async fn an_html_acknowledgment_is_never_accepted() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let respond: Respond =
            Box::new(|_| answer("200 OK\r\ncontent-type: text/html", b"<html>sign in</html>"));
        let ex = http_exporter(scripted_collector(std::sync::Arc::new(respond), hits).await);
        let lines = [line(1, &[])];
        let run = BTreeMap::new();
        for n in 1..=6 {
            let e = ex.export_classified(&run, &lines).await.unwrap_err();
            assert!(!e.payload_rejected, "attempt {n}");
            assert_eq!(e.message, "OTLP HTTP export acknowledgment undecodable");
            if n > UNDECODABLE_ACKS_BEFORE_ACCEPT as usize {
                assert!(e.detail.contains("not an OTLP response"), "{}", e.detail);
            }
        }
    }

    #[test]
    fn only_protobuf_json_or_no_content_type_may_be_accepted_unread() {
        for ok in [
            "",
            " ",
            "application/x-protobuf",
            "application/protobuf",
            "application/json; charset=utf-8",
            "application/problem+json",
        ] {
            assert!(acceptable_ack_type(ok), "{ok:?}");
        }
        for bad in [
            "text/html",
            "text/html; charset=utf-8",
            " TEXT/HTML",
            "application/xhtml+xml",
            "text/plain",
            "text/plain; charset=utf-8",
            "application/xml",
        ] {
            assert!(!acceptable_ack_type(bad), "{bad:?}");
        }
    }

    /// A body cut off mid-stream is always a retriable failure.
    #[tokio::test]
    async fn a_cut_off_acknowledgment_is_always_a_failure() {
        let ex = http_exporter(
            fixed_collector(
                b"HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 100\r\n\r\nshort"
                    .to_vec(),
            )
            .await,
        );
        for _ in 0..5 {
            let e = ex
                .export_classified(&BTreeMap::new(), &[line(1, &[])])
                .await
                .unwrap_err();
            assert!(!e.payload_rejected);
            assert_eq!(e.message, "OTLP HTTP export acknowledgment unreadable");
        }
    }
}
