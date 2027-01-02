//! OpenTelemetry (OTLP) export of traces + metrics (#201).
//!
//! `OtelConfig` and its enums are pure data (no opentelemetry types) so they
//! compile unconditionally. Everything that touches the OTel SDK is gated on
//! `#[cfg(feature = "otel")]` further down this file.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// OTLP transport protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum OtelProtocol {
    /// gRPC over tonic (default OTLP port 4317). Must be initialised inside a
    /// tokio runtime.
    #[default]
    Grpc,
    /// HTTP/protobuf (default OTLP port 4318).
    Http,
}

/// A telemetry signal that can be exported over OTLP.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum OtelSignal {
    Traces,
    Metrics,
    /// Run logs, shipped from a durable local buffer by the CLI runtimes
    /// (`faucet run` / `schedule` / `serve`, #806). The SDK installer in this
    /// crate does not export them.
    Logs,
}

fn default_protocol() -> OtelProtocol {
    OtelProtocol::Grpc
}
fn default_sample_ratio() -> f64 {
    1.0
}
fn default_export() -> Vec<OtelSignal> {
    vec![OtelSignal::Traces, OtelSignal::Metrics]
}
fn default_service_name() -> String {
    "faucet".to_string()
}
fn default_timeout_secs() -> u64 {
    10
}
fn default_metric_interval_secs() -> u64 {
    60
}

/// Pure-data OTLP export configuration. Contains no opentelemetry types.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OtelConfig {
    /// Collector endpoint. When empty, resolved per protocol
    /// (`http://localhost:4317` grpc / `:4318` http) by [`OtelConfig::resolve_endpoint`].
    #[serde(default)]
    pub endpoint: String,
    #[serde(default = "default_protocol")]
    pub protocol: OtelProtocol,
    /// Extra headers sent on every export (e.g. backend auth tokens).
    #[serde(default)]
    pub headers: std::collections::HashMap<String, String>,
    /// Head-based trace sampling ratio, 0.0..=1.0.
    #[serde(default = "default_sample_ratio")]
    pub sample_ratio: f64,
    /// Which signals to export.
    #[serde(default = "default_export")]
    pub export: Vec<OtelSignal>,
    /// OTel resource `service.name`.
    #[serde(default = "default_service_name")]
    pub service_name: String,
    /// Per-export timeout (seconds).
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    /// Metric push interval (seconds).
    #[serde(default = "default_metric_interval_secs")]
    pub metric_interval_secs: u64,
}

impl Default for OtelConfig {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            protocol: default_protocol(),
            headers: std::collections::HashMap::new(),
            sample_ratio: default_sample_ratio(),
            export: default_export(),
            service_name: default_service_name(),
            timeout_secs: default_timeout_secs(),
            metric_interval_secs: default_metric_interval_secs(),
        }
    }
}

impl OtelConfig {
    /// Whether the given signal is in the export list.
    pub fn exports(&self, signal: OtelSignal) -> bool {
        self.export.contains(&signal)
    }

    /// The collector endpoint, filling in the protocol-specific default when
    /// `endpoint` is empty.
    pub fn resolve_endpoint(&self) -> String {
        if !self.endpoint.is_empty() {
            return self.endpoint.clone();
        }
        match self.protocol {
            OtelProtocol::Grpc => "http://localhost:4317".to_string(),
            OtelProtocol::Http => "http://localhost:4318".to_string(),
        }
    }

    /// Validate ranges + endpoint URL at config-load time. Returns a message on
    /// the first problem.
    pub fn validate(&self) -> Result<(), String> {
        if !(0.0..=1.0).contains(&self.sample_ratio) {
            return Err(format!(
                "otel.sample_ratio must be in 0.0..=1.0, got {}",
                self.sample_ratio
            ));
        }
        if self.timeout_secs == 0 {
            return Err("otel.timeout_secs must be > 0".to_string());
        }
        if self.metric_interval_secs == 0 {
            return Err("otel.metric_interval_secs must be > 0".to_string());
        }
        // resolve_endpoint() always yields a value; validate the effective URL.
        let ep = self.resolve_endpoint();
        url::Url::parse(&ep).map_err(|e| {
            format!(
                "otel.endpoint is not a valid URL ({}): {e}",
                crate::util::redact_uri_credentials(&ep)
            )
        })?;
        Ok(())
    }
}

/// opentelemetry-otlp uses a programmatic HTTP endpoint verbatim (it only
/// appends the per-signal path for the `OTEL_EXPORTER_OTLP_ENDPOINT` env-var
/// form). Users naturally configure the base endpoint, so for HTTP we append the
/// conventional per-signal path ourselves when it is not already present.
// Always compiled (unit-testable without the feature); only *called* from the
// otel-gated `mod sdk`, so it reads as dead code in a no-otel non-test build.
#[cfg_attr(not(feature = "otel"), allow(dead_code))]
pub(crate) fn http_signal_endpoint(base: &str, signal_path: &str) -> String {
    let trimmed = base.trim_end_matches('/');
    if trimmed.ends_with(signal_path) {
        trimmed.to_string()
    } else {
        format!("{trimmed}{signal_path}")
    }
}

/// Map an `opentelemetry*` tracing event target to a `signal` label for the
/// `faucet_otel_export_failures_total` counter. Pure — unit-testable without a
/// tracing `Context`.
// Always compiled (unit-testable without the feature); only *called* from the
// otel-gated `mod layer`, so it reads as dead code in a no-otel non-test build.
#[cfg_attr(not(feature = "otel"), allow(dead_code))]
pub(crate) fn otel_signal_label(target: &str) -> &'static str {
    if target.contains("metric") {
        "metrics"
    } else if target.contains("logs") {
        "logs"
    } else if target.contains("trace") || target.contains("span") {
        "traces"
    } else {
        "export"
    }
}

/// Register HELP text for the OTLP export metric. Called from
/// `install_observability` (a `describe!` into a not-yet-installed recorder is a
/// no-op, so ordering is forgiving).
pub fn describe() {
    metrics::describe_counter!(
        "faucet_otel_export_failures_total",
        "OTLP export attempts that failed (collector unreachable, serialization error, etc.)."
    );
}

#[cfg(feature = "otel")]
mod layer {
    use super::otel_signal_label;
    use tracing::{Event, Level, Subscriber};
    use tracing_subscriber::layer::{Context, Layer};

    /// A `tracing` layer that counts ERROR/WARN events emitted by the
    /// opentelemetry SDK (its only error channel since the 0.31 line, when
    /// `global::set_error_handler` was removed) into
    /// `faucet_otel_export_failures_total{signal}`.
    pub struct OtelErrorCountLayer;

    impl<S: Subscriber> Layer<S> for OtelErrorCountLayer {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            let meta = event.metadata();
            let target = meta.target();
            if target.starts_with("opentelemetry")
                && matches!(*meta.level(), Level::ERROR | Level::WARN)
            {
                metrics::counter!(
                    "faucet_otel_export_failures_total",
                    "signal" => otel_signal_label(target),
                )
                .increment(1);
            }
        }
    }
}

#[cfg(feature = "otel")]
pub use layer::OtelErrorCountLayer;

#[cfg(feature = "otel")]
mod sdk {
    use super::{OtelConfig, OtelProtocol};
    use opentelemetry_otlp::{WithExportConfig, WithHttpConfig, WithTonicConfig};
    use opentelemetry_sdk::Resource;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
    use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
    use std::sync::OnceLock;
    use std::time::Duration;

    pub type OtelError = Box<dyn std::error::Error + Send + Sync>;

    fn resource(cfg: &OtelConfig) -> Resource {
        Resource::builder()
            .with_service_name(cfg.service_name.clone())
            .build()
    }

    fn header_map(cfg: &OtelConfig) -> std::collections::HashMap<String, String> {
        cfg.headers.clone()
    }

    /// The configured headers as gRPC metadata, for the tonic exporters.
    pub(super) fn header_metadata(
        cfg: &OtelConfig,
    ) -> Result<opentelemetry_otlp::tonic_types::metadata::MetadataMap, OtelError> {
        use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
        let mut headers = HeaderMap::new();
        for (k, v) in &cfg.headers {
            let name = HeaderName::from_bytes(k.to_ascii_lowercase().as_bytes())
                .map_err(|e| format!("otel.headers: invalid header name '{k}': {e}"))?;
            let value = HeaderValue::from_str(v)
                .map_err(|e| format!("otel.headers: invalid value for header '{k}': {e}"))?;
            headers.insert(name, value);
        }
        Ok(opentelemetry_otlp::tonic_types::metadata::MetadataMap::from_headers(headers))
    }

    /// Build a batch-exporting tracer provider. NOTE: with grpc-tonic this MUST
    /// be called inside a tokio runtime (the CLI is `#[tokio::main]`).
    pub fn build_trace_provider(cfg: &OtelConfig) -> Result<SdkTracerProvider, OtelError> {
        let endpoint = cfg.resolve_endpoint();
        let timeout = Duration::from_secs(cfg.timeout_secs);
        let exporter = match cfg.protocol {
            OtelProtocol::Grpc => opentelemetry_otlp::SpanExporter::builder()
                .with_tonic()
                .with_endpoint(&endpoint)
                .with_metadata(header_metadata(cfg)?)
                .with_timeout(timeout)
                .build()?,
            OtelProtocol::Http => opentelemetry_otlp::SpanExporter::builder()
                .with_http()
                .with_endpoint(super::http_signal_endpoint(&endpoint, "/v1/traces"))
                .with_headers(header_map(cfg))
                .with_timeout(timeout)
                .build()?,
        };
        let provider = SdkTracerProvider::builder()
            .with_batch_exporter(RedactingSpanExporter(exporter))
            .with_sampler(Sampler::TraceIdRatioBased(cfg.sample_ratio))
            .with_resource(resource(cfg))
            .build();
        Ok(provider)
    }

    /// A span exporter that passes every string a span carries (its name,
    /// attribute values, event names and attributes, error description)
    /// through the process redactor (`crate::redact`) before it leaves.
    #[derive(Debug)]
    pub(super) struct RedactingSpanExporter<E>(pub(super) E);

    type Scrub<'a> = &'a dyn Fn(&str) -> String;

    fn redact_value(v: &mut opentelemetry::Value, scrub: Scrub<'_>) {
        use opentelemetry::{Array, StringValue, Value};
        let one = |s: &mut StringValue| {
            let clean = scrub(s.as_str());
            if clean != s.as_str() {
                *s = StringValue::from(clean);
            }
        };
        match v {
            Value::String(s) => one(s),
            Value::Array(Array::String(items)) => items.iter_mut().for_each(one),
            _ => {}
        }
    }

    fn redact_cow(text: &mut std::borrow::Cow<'static, str>, scrub: Scrub<'_>) {
        let clean = scrub(text);
        if clean != *text {
            *text = std::borrow::Cow::Owned(clean);
        }
    }

    pub(super) fn redact_span(span: &mut opentelemetry_sdk::trace::SpanData, scrub: Scrub<'_>) {
        redact_cow(&mut span.name, scrub);
        for kv in &mut span.attributes {
            redact_value(&mut kv.value, scrub);
        }
        for event in &mut span.events.events {
            redact_cow(&mut event.name, scrub);
            for kv in &mut event.attributes {
                redact_value(&mut kv.value, scrub);
            }
        }
        if let opentelemetry::trace::Status::Error { description } = &mut span.status {
            redact_cow(description, scrub);
        }
    }

    impl<E: opentelemetry_sdk::trace::SpanExporter> opentelemetry_sdk::trace::SpanExporter
        for RedactingSpanExporter<E>
    {
        fn export(
            &self,
            mut batch: Vec<opentelemetry_sdk::trace::SpanData>,
        ) -> impl std::future::Future<Output = opentelemetry_sdk::error::OTelSdkResult> + Send
        {
            for span in &mut batch {
                redact_span(span, &crate::redact::redact);
            }
            self.0.export(batch)
        }

        fn shutdown_with_timeout(
            &self,
            timeout: Duration,
        ) -> opentelemetry_sdk::error::OTelSdkResult {
            self.0.shutdown_with_timeout(timeout)
        }

        fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
            self.0.force_flush()
        }

        fn set_resource(&mut self, resource: &Resource) {
            self.0.set_resource(resource);
        }
    }

    /// The `metrics`-facade recorder that forwards every counter, gauge and
    /// histogram to an OpenTelemetry meter (counter → monotonic `u64` sum, gauge →
    /// `f64` gauge, histogram → `f64` histogram with the SDK's default buckets;
    /// labels become attributes). Faucet-owned so the bridge crate behind it
    /// (`metrics-opentelemetry`) stays an implementation detail of this module.
    #[derive(Clone)]
    pub struct OtelRecorder(std::sync::Arc<metrics_opentelemetry::OpenTelemetryRecorder>);

    impl std::fmt::Debug for OtelRecorder {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("OtelRecorder").finish_non_exhaustive()
        }
    }

    impl metrics::Recorder for OtelRecorder {
        fn describe_counter(
            &self,
            key: metrics::KeyName,
            unit: Option<metrics::Unit>,
            description: metrics::SharedString,
        ) {
            self.0.describe_counter(key, unit, description)
        }
        fn describe_gauge(
            &self,
            key: metrics::KeyName,
            unit: Option<metrics::Unit>,
            description: metrics::SharedString,
        ) {
            self.0.describe_gauge(key, unit, description)
        }
        fn describe_histogram(
            &self,
            key: metrics::KeyName,
            unit: Option<metrics::Unit>,
            description: metrics::SharedString,
        ) {
            self.0.describe_histogram(key, unit, description)
        }
        fn register_counter(
            &self,
            key: &metrics::Key,
            metadata: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            self.0.register_counter(key, metadata)
        }
        fn register_gauge(
            &self,
            key: &metrics::Key,
            metadata: &metrics::Metadata<'_>,
        ) -> metrics::Gauge {
            self.0.register_gauge(key, metadata)
        }
        fn register_histogram(
            &self,
            key: &metrics::Key,
            metadata: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            self.0.register_histogram(key, metadata)
        }
    }

    /// Bridge the `metrics` facade onto a meter of `provider`, scoped
    /// `scope_name`. The only place the bridge crate is named.
    pub(super) fn bridge(provider: &SdkMeterProvider, scope_name: &str) -> OtelRecorder {
        use opentelemetry::InstrumentationScope;
        use opentelemetry::metrics::MeterProvider as _;
        let meter =
            provider.meter_with_scope(InstrumentationScope::builder(scope_name.to_owned()).build());
        OtelRecorder(std::sync::Arc::new(
            metrics_opentelemetry::OpenTelemetryRecorder::new(
                metrics_opentelemetry::OpenTelemetryMetrics::new(meter),
            ),
        ))
    }

    /// Build a NON-global metrics recorder bridging the `metrics` facade to an
    /// OTLP PeriodicReader, plus its meter provider (kept alive by the caller).
    pub fn build_meter_provider(
        cfg: &OtelConfig,
    ) -> Result<(SdkMeterProvider, OtelRecorder), OtelError> {
        let endpoint = cfg.resolve_endpoint();
        let timeout = Duration::from_secs(cfg.timeout_secs);
        let exporter = match cfg.protocol {
            OtelProtocol::Grpc => opentelemetry_otlp::MetricExporter::builder()
                .with_tonic()
                .with_endpoint(&endpoint)
                .with_metadata(header_metadata(cfg)?)
                .with_timeout(timeout)
                .build()?,
            OtelProtocol::Http => opentelemetry_otlp::MetricExporter::builder()
                .with_http()
                .with_endpoint(super::http_signal_endpoint(&endpoint, "/v1/metrics"))
                .with_headers(header_map(cfg))
                .with_timeout(timeout)
                .build()?,
        };
        let reader = PeriodicReader::builder(exporter)
            .with_interval(Duration::from_secs(cfg.metric_interval_secs))
            .build();
        let provider = SdkMeterProvider::builder()
            .with_reader(reader)
            .with_resource(resource(cfg))
            .build();
        let recorder = bridge(&provider, &cfg.service_name);
        Ok((provider, recorder))
    }

    pub struct OtelGuard {
        pub tracer: Option<SdkTracerProvider>,
        pub meter: Option<SdkMeterProvider>,
    }

    static GUARD: OnceLock<OtelGuard> = OnceLock::new();

    /// Store providers for the process lifetime. Returns false if already set.
    pub fn set_guard(guard: OtelGuard) -> bool {
        GUARD.set(guard).is_ok()
    }

    static EXTRA_METER: OnceLock<SdkMeterProvider> = OnceLock::new();

    /// Keep a meter provider a host installed outside
    /// [`install_observability`](crate::install_observability) alive for the
    /// process, so [`shutdown_otel`] flushes it. A second one is shut down.
    pub(crate) fn keep_meter_provider(mp: SdkMeterProvider) {
        if let Err(mp) = EXTRA_METER.set(mp) {
            let _ = mp.shutdown();
        }
    }

    /// Flush + shut down installed providers. Idempotent.
    pub fn shutdown_otel() {
        if let Some(m) = EXTRA_METER.get() {
            let _ = m.force_flush();
            let _ = m.shutdown();
        }
        if let Some(g) = GUARD.get() {
            if let Some(t) = g.tracer.as_ref() {
                let _ = t.force_flush();
                let _ = t.shutdown();
            }
            if let Some(m) = g.meter.as_ref() {
                let _ = m.force_flush();
                let _ = m.shutdown();
            }
        }
    }

    /// The OTLP trace layer [`install_observability`](crate::install_observability)
    /// builds, typed for the bottom of a [`tracing_subscriber::Registry`] stack.
    pub type TraceLayer =
        Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync>;

    type TraceSlot = Box<dyn Fn(TraceLayer) -> Result<(), TraceLayer> + Send + Sync>;
    static TRACE_SLOT: OnceLock<TraceSlot> = OnceLock::new();

    /// Register where the OTLP trace layer goes when the host installed its own
    /// global subscriber first (the CLI does, before any config is loaded): a
    /// `tracing_subscriber::reload` slot at the bottom of that subscriber. The
    /// closure returns the layer back when it cannot take it. Returns `false`
    /// when a slot was already registered.
    pub fn register_trace_layer_slot(
        slot: impl Fn(TraceLayer) -> Result<(), TraceLayer> + Send + Sync + 'static,
    ) -> bool {
        TRACE_SLOT.set(Box::new(slot)).is_ok()
    }

    /// Whether the slot holds a layer (a trace layer, or the counter alone).
    static SLOT_FILLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

    /// Hand `layer` to the registered slot; gives it back when there is none
    /// or the slot refused it.
    pub(crate) fn fill_trace_slot(layer: TraceLayer) -> Result<(), TraceLayer> {
        match TRACE_SLOT.get() {
            Some(slot) => {
                let res = slot(layer);
                if res.is_ok() {
                    SLOT_FILLED.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                res
            }
            None => Err(layer),
        }
    }

    /// Put the OTLP export-error counter alone in `fill` (a metrics-only
    /// configuration has no trace layer to carry it), once: `false` when
    /// `filled` already says the slot holds a layer or `fill` refuses.
    pub(crate) fn install_counter_with(
        fill: impl FnOnce(TraceLayer) -> Result<(), TraceLayer>,
        filled: &std::sync::atomic::AtomicBool,
    ) -> bool {
        use std::sync::atomic::Ordering;
        if filled
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return false;
        }
        if fill(Box::new(super::layer::OtelErrorCountLayer)).is_ok() {
            true
        } else {
            filled.store(false, Ordering::SeqCst);
            false
        }
    }

    /// Install the export-error counter into the trace-layer slot when a
    /// metrics-only (or logs-only) OTLP configuration has no trace layer, so
    /// `faucet_otel_export_failures_total{signal="metrics"}` still moves on
    /// export errors. Returns `false` when there is no slot (a host that owns
    /// its subscriber installs `OtelErrorCountLayer` itself) or the slot
    /// already holds a layer: a real trace layer already contains the counter.
    pub fn install_export_error_counter() -> bool {
        match TRACE_SLOT.get() {
            Some(slot) => install_counter_with(slot, &SLOT_FILLED),
            None => false,
        }
    }

    /// Whether a trace provider is already installed for this process.
    pub(crate) fn tracer_installed() -> bool {
        GUARD.get().is_some_and(|g| g.tracer.is_some())
    }

    /// Install the W3C trace-context propagator globally (#230 groundwork).
    pub fn install_propagator() {
        use opentelemetry_sdk::propagation::TraceContextPropagator;
        opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
    }
}

#[cfg(feature = "otel")]
pub use sdk::{
    OtelError, OtelGuard, OtelRecorder, TraceLayer, build_meter_provider, build_trace_provider,
    install_export_error_counter, install_propagator, register_trace_layer_slot, set_guard,
    shutdown_otel,
};
#[cfg(feature = "otel")]
pub(crate) use sdk::{fill_trace_slot, keep_meter_provider, tracer_installed};

/// No-op `shutdown_otel` when the `otel` feature is disabled, so CLI call sites
/// compile in every build.
#[cfg(not(feature = "otel"))]
pub fn shutdown_otel() {}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "otel")]
    fn span(name: &str, url: &str, detail: &str) -> opentelemetry_sdk::trace::SpanData {
        use opentelemetry::KeyValue;
        use opentelemetry::trace::{SpanContext, SpanId, SpanKind, Status};
        let mut events = opentelemetry_sdk::trace::SpanEvents::default();
        events.events.push(opentelemetry::trace::Event::new(
            format!("retry {detail}"),
            std::time::SystemTime::now(),
            vec![KeyValue::new("error", detail.to_string())],
            0,
        ));
        opentelemetry_sdk::trace::SpanData {
            span_context: SpanContext::empty_context(),
            parent_span_id: SpanId::INVALID,
            parent_span_is_remote: false,
            span_kind: SpanKind::Internal,
            name: name.to_string().into(),
            start_time: std::time::SystemTime::now(),
            end_time: std::time::SystemTime::now(),
            attributes: vec![
                KeyValue::new("url", url.to_string()),
                KeyValue::new("rows", 3_i64),
                KeyValue::new(
                    "hosts",
                    opentelemetry::Value::Array(opentelemetry::Array::String(vec![
                        url.to_string().into(),
                    ])),
                ),
            ],
            dropped_attributes_count: 0,
            events,
            links: Default::default(),
            status: Status::error(detail.to_string()),
            instrumentation_scope: opentelemetry::InstrumentationScope::builder("t").build(),
        }
    }

    #[cfg(feature = "otel")]
    #[test]
    fn exported_spans_have_every_string_scrubbed() {
        let scrub = |s: &str| s.replace("dummy-secret", "***");
        let mut data = span(
            "fetch dummy-secret",
            "https://u:dummy-secret@h.example/x",
            "denied for dummy-secret",
        );
        sdk::redact_span(&mut data, &scrub);
        let text = format!("{data:?}");
        assert!(!text.contains("dummy-secret"), "{text}");
        assert_eq!(data.attributes[1].value, opentelemetry::Value::I64(3));
        assert_eq!(data.name, "fetch ***");
    }

    #[cfg(feature = "otel")]
    #[test]
    fn the_redacting_exporter_forwards_to_the_inner_one() {
        use opentelemetry_sdk::trace::{SpanData, SpanExporter};
        use std::sync::{Arc, Mutex};
        #[derive(Debug, Clone, Default)]
        struct Capture(Arc<Mutex<Vec<SpanData>>>);
        impl SpanExporter for Capture {
            async fn export(
                &self,
                batch: Vec<SpanData>,
            ) -> opentelemetry_sdk::error::OTelSdkResult {
                self.0.lock().unwrap().extend(batch);
                Ok(())
            }
        }
        let inner = Capture::default();
        let mut exporter = sdk::RedactingSpanExporter(inner.clone());
        futures::executor::block_on(exporter.export(vec![span("plain", "https://h.example", "x")]))
            .unwrap();
        let got = inner.0.lock().unwrap().clone();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].name, "plain");
        exporter.set_resource(&opentelemetry_sdk::Resource::builder().build());
        exporter.force_flush().unwrap();
        exporter.shutdown().unwrap();
    }

    #[cfg(feature = "otel")]
    #[test]
    fn grpc_exports_carry_the_configured_headers() {
        let mut cfg: OtelConfig = serde_json::from_value(serde_json::json!({
            "headers": {"Authorization": "Bearer t0k", "x-tenant": "acme"}
        }))
        .unwrap();
        let md = sdk::header_metadata(&cfg).unwrap();
        assert_eq!(md.get("authorization").unwrap(), "Bearer t0k");
        assert_eq!(md.get("x-tenant").unwrap(), "acme");
        cfg.headers.insert("bad header".into(), "v".into());
        assert!(sdk::header_metadata(&cfg).is_err());
        cfg.headers.clear();
        cfg.headers.insert("ok".into(), "line\nbreak".into());
        assert!(sdk::header_metadata(&cfg).is_err());
    }

    #[cfg(feature = "otel")]
    #[test]
    fn error_layer_increments_export_failures_counter() {
        // Validates the failure-isolation acceptance criterion end-to-end: an
        // ERROR event from an `opentelemetry*` target, routed through
        // `OtelErrorCountLayer`, bumps `faucet_otel_export_failures_total` with
        // the classified `signal` label. Reuses the crate-wide shared debugging
        // recorder + LOCK (same pattern as the decorator metric tests).
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use metrics_util::debugging::DebugValue;
        use tracing_subscriber::layer::SubscriberExt;

        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();

        let subscriber = tracing_subscriber::registry().with(OtelErrorCountLayer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::error!(
                target: "opentelemetry_sdk::metrics::periodic_reader",
                "simulated export failure"
            );
        });

        let found = snap.snapshot().into_vec().into_iter().any(
            |(key, _u, _d, v): (metrics_util::CompositeKey, _, _, _)| {
                key.key().name() == "faucet_otel_export_failures_total"
                    && key
                        .key()
                        .labels()
                        .any(|l: &metrics::Label| l.key() == "signal" && l.value() == "metrics")
                    && matches!(v, DebugValue::Counter(c) if c >= 1)
            },
        );
        assert!(
            found,
            "OtelErrorCountLayer must increment faucet_otel_export_failures_total{{signal=metrics}}"
        );
    }

    /// R304: a metrics-only configuration puts the counter alone in the slot,
    /// once; an export error then reaches the counter.
    #[cfg(feature = "otel")]
    #[test]
    fn the_counter_alone_fills_an_empty_slot_once() {
        use crate::observability::decorator::source_tests::{LOCK, snapshotter};
        use metrics_util::debugging::DebugValue;
        use std::sync::atomic::AtomicBool;
        use tracing_subscriber::layer::SubscriberExt;

        let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let snap = snapshotter();
        let filled = AtomicBool::new(false);
        let held = std::sync::Mutex::new(None);
        assert!(sdk::install_counter_with(
            |l| {
                *held.lock().unwrap() = Some(l);
                Ok(())
            },
            &filled
        ));
        assert!(
            !sdk::install_counter_with(Err, &filled),
            "a filled slot is left alone"
        );
        let layer = held
            .lock()
            .unwrap()
            .take()
            .expect("the slot got the counter");
        let subscriber = tracing_subscriber::registry().with(layer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::error!(
                target: "opentelemetry_sdk::metrics::periodic_reader",
                "simulated export failure"
            );
        });
        let found = snap.snapshot().into_vec().into_iter().any(
            |(key, _u, _d, v): (metrics_util::CompositeKey, _, _, _)| {
                key.key().name() == "faucet_otel_export_failures_total"
                    && key
                        .key()
                        .labels()
                        .any(|l: &metrics::Label| l.key() == "signal" && l.value() == "metrics")
                    && matches!(v, DebugValue::Counter(c) if c >= 1)
            },
        );
        assert!(
            found,
            "the counter-only layer counts a metrics export error"
        );
    }

    /// A refused fill leaves the slot free for a later attempt.
    #[cfg(feature = "otel")]
    #[test]
    fn a_refused_fill_leaves_the_slot_available() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let filled = AtomicBool::new(false);
        assert!(!sdk::install_counter_with(Err, &filled));
        assert!(!filled.load(Ordering::SeqCst));
        assert!(sdk::install_counter_with(|_| Ok(()), &filled));
    }

    #[cfg(feature = "otel")]
    #[tokio::test]
    async fn build_providers_construct_without_a_live_collector() {
        let cfg = OtelConfig {
            endpoint: "http://localhost:4317".into(),
            protocol: OtelProtocol::Grpc,
            ..Default::default()
        };
        let tp = build_trace_provider(&cfg).expect("trace provider builds");
        let (mp, _recorder) = build_meter_provider(&cfg).expect("meter provider builds");
        let _ = tp.force_flush();
        let _ = mp.force_flush();
        let _ = tp.shutdown();
        let _ = mp.shutdown();
    }

    #[test]
    fn http_signal_endpoint_appends_path_when_absent() {
        assert_eq!(
            http_signal_endpoint("http://c:4318", "/v1/traces"),
            "http://c:4318/v1/traces"
        );
        assert_eq!(
            http_signal_endpoint("http://c:4318/", "/v1/traces"),
            "http://c:4318/v1/traces"
        );
        // idempotent: already has the path
        assert_eq!(
            http_signal_endpoint("http://c:4318/v1/traces", "/v1/traces"),
            "http://c:4318/v1/traces"
        );
        assert_eq!(
            http_signal_endpoint("http://c:4318", "/v1/metrics"),
            "http://c:4318/v1/metrics"
        );
    }

    #[test]
    fn record_otel_error_classifies_signal_by_target() {
        assert_eq!(
            otel_signal_label("opentelemetry_sdk::metrics::periodic_reader"),
            "metrics"
        );
        assert_eq!(
            otel_signal_label("opentelemetry_sdk::trace::span_processor"),
            "traces"
        );
        assert_eq!(otel_signal_label("opentelemetry_otlp::exporter"), "export");
        assert_eq!(otel_signal_label("opentelemetry_sdk::logs::batch"), "logs");
        assert_eq!(otel_signal_label("opentelemetry"), "export");
    }

    #[test]
    fn config_defaults_are_applied_from_empty_yaml() {
        let cfg: OtelConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(cfg.protocol, OtelProtocol::Grpc);
        assert_eq!(cfg.sample_ratio, 1.0);
        assert_eq!(cfg.export, vec![OtelSignal::Traces, OtelSignal::Metrics]);
        assert_eq!(cfg.service_name, "faucet");
        assert_eq!(cfg.timeout_secs, 10);
        assert_eq!(cfg.metric_interval_secs, 60);
        assert!(cfg.exports(OtelSignal::Traces));
        assert!(cfg.exports(OtelSignal::Metrics));
        assert!(!cfg.exports(OtelSignal::Logs));
        let logs: OtelConfig = serde_json::from_str(r#"{"export":["traces","logs"]}"#).unwrap();
        assert!(logs.exports(OtelSignal::Logs));
    }

    #[test]
    fn resolve_endpoint_defaults_per_protocol() {
        let mut cfg = OtelConfig::default();
        assert_eq!(cfg.resolve_endpoint(), "http://localhost:4317");
        cfg.protocol = OtelProtocol::Http;
        assert_eq!(cfg.resolve_endpoint(), "http://localhost:4318");
        cfg.endpoint = "http://collector:4317".into();
        assert_eq!(cfg.resolve_endpoint(), "http://collector:4317");
    }

    #[test]
    fn validate_rejects_bad_values() {
        let mut cfg = OtelConfig::default();
        assert!(cfg.validate().is_ok());

        cfg.sample_ratio = 1.5;
        assert!(cfg.validate().is_err());
        cfg.sample_ratio = -0.1;
        assert!(cfg.validate().is_err());
        cfg.sample_ratio = 0.5;
        assert!(cfg.validate().is_ok());

        cfg.timeout_secs = 0;
        assert!(cfg.validate().is_err());
        cfg.timeout_secs = 10;

        cfg.metric_interval_secs = 0;
        assert!(cfg.validate().is_err());
        cfg.metric_interval_secs = 60;

        cfg.endpoint = "not a url".into();
        assert!(cfg.validate().is_err());
    }
}
