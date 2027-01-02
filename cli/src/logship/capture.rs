//! Turn a `tracing` event into a buffered line: the rendered message, the
//! attributes of the spans it happened in, and the trace context. Shared by the
//! serve run-log layer and the spool layer of `faucet run` / `schedule`.

use std::collections::BTreeMap;
use tracing::field::{Field, Visit};
use tracing::span::Attributes;
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;

/// Span field → line attribute. `run_id` on a pipeline span is that
/// invocation's id, so it becomes `invocation_id`.
const SPAN_FIELDS: &[(&str, &str)] = &[
    ("pipeline", "pipeline"),
    ("row", "row"),
    ("connector", "connector"),
    ("shard", "shard"),
    ("tenant", "tenant"),
    ("run_id", "invocation_id"),
    ("serve_run_id", "serve_run_id"),
    ("log_run_id", "log_run_id"),
];

/// The span fields kept for log attributes, stored as a span extension.
#[derive(Clone, Debug, Default)]
pub struct SpanFields(pub BTreeMap<&'static str, String>);

#[derive(Default)]
struct FieldVisitor(BTreeMap<&'static str, String>);

impl FieldVisitor {
    fn put(&mut self, field: &Field, value: String) {
        if let Some((_, attr)) = SPAN_FIELDS.iter().find(|(f, _)| *f == field.name()) {
            self.0.insert(attr, value);
        }
    }
}

impl Visit for FieldVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field, value.to_string());
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.put(field, format!("{value:?}"));
    }
}

/// Remember the attribute-bearing fields of a new span.
pub fn on_new_span<S>(attrs: &Attributes<'_>, id: &tracing::span::Id, ctx: &Context<'_, S>)
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    let mut v = FieldVisitor::default();
    attrs.record(&mut v);
    if v.0.is_empty() {
        return;
    }
    if let Some(span) = ctx.span(id) {
        let mut ext = span.extensions_mut();
        if ext.get_mut::<SpanFields>().is_none() {
            ext.insert(SpanFields(v.0));
        }
    }
}

/// Remember attribute-bearing fields recorded on a span after it was created
/// (`span.record("log_run_id", …)`).
pub fn on_record<S>(
    id: &tracing::span::Id,
    values: &tracing::span::Record<'_>,
    ctx: &Context<'_, S>,
) where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    let mut v = FieldVisitor::default();
    values.record(&mut v);
    if v.0.is_empty() {
        return;
    }
    if let Some(span) = ctx.span(id) {
        let mut ext = span.extensions_mut();
        match ext.get_mut::<SpanFields>() {
            Some(f) => f.0.extend(v.0),
            None => ext.insert(SpanFields(v.0)),
        }
    }
}

/// The most a captured event formats before it is cut: twice the line cap
/// (`logship::truncate_line`), so what the cap keeps is always formatted in
/// full, while a multi-megabyte field costs 32 KiB, not its whole size, and the
/// redaction pass runs over bounded text (#1190 G-CLI-OTHER-A-L5).
const FORMAT_BUDGET: usize = 32 * 1024;

/// A string that stops growing at a budget (on a character boundary) and then
/// fails further writes, so a formatter producing more stops early.
#[derive(Default)]
struct BoundedString {
    text: String,
    full: bool,
}

impl std::fmt::Write for BoundedString {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        if self.full {
            return Err(std::fmt::Error);
        }
        let room = FORMAT_BUDGET.saturating_sub(self.text.len());
        if s.len() <= room {
            self.text.push_str(s);
            return Ok(());
        }
        let mut end = room;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        self.text.push_str(&s[..end]);
        self.full = true;
        Err(std::fmt::Error)
    }
}

/// Formats an event's fields: the `message`, then the other `key=value` fields.
#[derive(Default)]
struct EventLineVisitor {
    message: BoundedString,
    fields: BoundedString,
}

impl Visit for EventLineVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            let _ = write!(self.fields, " {}={:?}", field.name(), value);
        }
    }
}

/// A captured event.
#[derive(Debug, Clone)]
pub struct CapturedEvent {
    pub ts: String,
    pub level: &'static str,
    pub target: String,
    /// Message + fields, redacted and size-capped.
    pub body: String,
    /// Span attributes + `target` + trace context, values redacted.
    pub attrs: BTreeMap<String, String>,
}

impl CapturedEvent {
    /// `<ts> <LEVEL> <target>: <body>` — the serve log store's line format.
    pub fn rendered(&self) -> String {
        format!("{} {} {}: {}", self.ts, self.level, self.target, self.body)
    }

    /// A span attribute, if the event happened inside a span that set it.
    pub fn attr(&self, key: &str) -> Option<&str> {
        self.attrs.get(key).map(String::as_str)
    }
}

/// Capture `event`: render it and gather the attributes of its span scope
/// (inner spans win).
pub fn capture<S>(event: &Event<'_>, ctx: &Context<'_, S>) -> CapturedEvent
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    let mut v = EventLineVisitor::default();
    event.record(&mut v);
    let meta = event.metadata();
    let mut body = v.message.text;
    body.push_str(&v.fields.text);
    // A NUL is unstorable in a Postgres TEXT column and breaks an OTLP string.
    let body = crate::logship::no_nul(body);
    let redacted = match crate::secrets::registry::redact(&body) {
        std::borrow::Cow::Owned(redacted) => Some(redacted),
        std::borrow::Cow::Borrowed(_) => None,
    };
    let body = crate::logship::truncate_line(redacted.unwrap_or(body));
    let mut attrs = BTreeMap::new();
    if let Some(scope) = ctx.event_scope(event) {
        for span in scope.from_root() {
            let ext = span.extensions();
            if let Some(f) = ext.get::<SpanFields>() {
                for (k, val) in &f.0 {
                    attrs.insert(
                        (*k).to_string(),
                        crate::secrets::registry::redact(val).into_owned(),
                    );
                }
            }
        }
    }
    trace_context(&mut attrs);
    attrs.insert("target".to_string(), meta.target().to_string());
    CapturedEvent {
        ts: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        level: meta.level().as_str(),
        target: meta.target().to_string(),
        body,
        attrs,
    }
}

/// The trace and span id of the OpenTelemetry context the event was emitted
/// in. The OTLP trace layer activates a span's context while it is entered, so
/// this reads the innermost entered span — also when that layer sits behind a
/// `reload` slot, which a per-span lookup could not see through.
#[cfg(feature = "otel")]
fn trace_context(attrs: &mut BTreeMap<String, String>) {
    use opentelemetry::trace::TraceContextExt as _;
    let cx = opentelemetry::Context::current();
    let span = cx.span();
    let sc = span.span_context();
    if sc.is_valid() {
        attrs.insert("trace_id".to_string(), sc.trace_id().to_string());
        attrs.insert("span_id".to_string(), sc.span_id().to_string());
    }
}

#[cfg(not(feature = "otel"))]
fn trace_context(_attrs: &mut BTreeMap<String, String>) {}

/// Targets whose events are never captured: the shipper and its transports
/// would otherwise log about shipping into the logs being shipped.
pub fn is_shipping_noise(target: &str) -> bool {
    const NOISE: &[&str] = &[
        "faucet_cli::logship",
        "faucet_cli::serve::log_export",
        "h2",
        "hyper",
        "hyper_util",
        "tonic",
        "tower",
        "reqwest",
        "opentelemetry",
        "rustls",
    ];
    NOISE.iter().any(|n| {
        target
            .strip_prefix(n)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::SubscriberExt;

    struct Grab(Arc<Mutex<Vec<CapturedEvent>>>);

    impl<S> Layer<S> for Grab
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        fn on_new_span(&self, a: &Attributes<'_>, id: &tracing::span::Id, ctx: Context<'_, S>) {
            on_new_span(a, id, &ctx);
        }
        fn on_record(
            &self,
            id: &tracing::span::Id,
            v: &tracing::span::Record<'_>,
            ctx: Context<'_, S>,
        ) {
            on_record(id, v, &ctx);
        }
        fn on_event(&self, e: &Event<'_>, ctx: Context<'_, S>) {
            self.0.lock().unwrap().push(capture(e, &ctx));
        }
    }

    #[test]
    fn a_huge_field_is_formatted_only_up_to_the_budget_on_a_char_boundary() {
        use std::fmt::Write;
        let mut bounded = BoundedString::default();
        let unit = "é".repeat(10_000); // 20,000 bytes
        assert!(write!(bounded, "{unit}").is_ok());
        assert!(
            write!(bounded, "{unit}").is_err(),
            "the second write crosses the budget"
        );
        assert!(bounded.full);
        assert!(bounded.text.len() <= FORMAT_BUDGET);
        assert!(std::str::from_utf8(bounded.text.as_bytes()).is_ok());
        assert!(
            write!(bounded, "more").is_err(),
            "a full string takes nothing"
        );
        // Captured through the layer: a 10 MiB field costs the budget, and the
        // line cap still holds.
        let seen = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(Grab(seen.clone()));
        tracing::subscriber::with_default(subscriber, || {
            let huge = "x".repeat(10 * 1024 * 1024);
            tracing::info!(payload = %huge, "big event");
        });
        let events = seen.lock().unwrap();
        assert!(
            events[0].body.len() <= crate::logship::MAX_LINE_BYTES + 64,
            "{}",
            events[0].body.len()
        );
        assert!(events[0].body.starts_with("big event payload="));
    }

    #[test]
    fn noise_targets_match_whole_path_segments() {
        let reference = |target: &str| {
            [
                "faucet_cli::logship",
                "faucet_cli::serve::log_export",
                "h2",
                "hyper",
                "hyper_util",
                "tonic",
                "tower",
                "reqwest",
                "opentelemetry",
                "rustls",
            ]
            .iter()
            .any(|n| target == *n || target.starts_with(&format!("{n}::")))
        };
        for target in [
            "h2",
            "h2::proto",
            "h2x",
            "h2:",
            "hyper",
            "hyper_util::client",
            "hyperion::x",
            "faucet_cli::logship",
            "faucet_cli::logship::session",
            "faucet_cli::logshipper",
            "faucet_cli::serve::log_export::x",
            "faucet_cli::serve",
            "tower",
            "tower_http::trace",
            "rustls::conn",
            "opentelemetry_sdk",
            "",
            "::h2",
        ] {
            assert_eq!(is_shipping_noise(target), reference(target), "{target:?}");
        }
        assert!(is_shipping_noise("tonic::transport"));
        assert!(!is_shipping_noise("tower_http::trace"));
    }

    #[test]
    fn span_fields_become_attributes_inner_wins() {
        let got = Arc::new(Mutex::new(Vec::new()));
        let sub = tracing_subscriber::registry().with(Grab(got.clone()));
        tracing::subscriber::with_default(sub, || {
            let outer = tracing::info_span!(
                "o",
                pipeline = "pipe-capture-a",
                row = "row-capture-1",
                run_id = "inv-capture-1"
            );
            let _o = outer.enter();
            let inner = tracing::info_span!(
                "i",
                row = "row-capture-2",
                connector = %"conn-capture",
                other = 1
            );
            let _i = inner.enter();
            tracing::warn!(nnn = 31337, "zqx-capture-msg");
        });
        let e = got.lock().unwrap().pop().unwrap();
        // Other tests register secrets process-wide; compare against the
        // redacted form so a short registered value cannot flake this.
        let r = |v: &str| crate::secrets::registry::redact(v).into_owned();
        assert_eq!(e.level, "WARN");
        assert_eq!(e.body, r("zqx-capture-msg nnn=31337"));
        assert_eq!(e.attr("pipeline"), Some(r("pipe-capture-a").as_str()));
        assert_eq!(e.attr("row"), Some(r("row-capture-2").as_str()));
        assert_eq!(e.attr("connector"), Some(r("conn-capture").as_str()));
        assert_eq!(e.attr("invocation_id"), Some(r("inv-capture-1").as_str()));
        assert!(e.attr("other").is_none());
        assert_eq!(e.attr("target"), Some(e.target.as_str()));
        assert!(e.rendered().contains(" WARN "));
        assert!(e.rendered().ends_with(&r("zqx-capture-msg nnn=31337")));
    }

    #[cfg(feature = "otel")]
    #[test]
    fn trace_context_rides_on_the_line() {
        use opentelemetry::trace::TracerProvider as _;
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let tracer = provider.tracer("t");
        let got = Arc::new(Mutex::new(Vec::new()));
        let sub = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(tracer))
            .with(Grab(got.clone()));
        tracing::subscriber::with_default(sub, || {
            let s = tracing::info_span!("traced", pipeline = "p");
            let _g = s.enter();
            tracing::info!("inside a trace");
        });
        let e = got.lock().unwrap().pop().unwrap();
        assert_eq!(e.attr("trace_id").map(str::len), Some(32), "{:?}", e.attrs);
        assert_eq!(e.attr("span_id").map(str::len), Some(16));
    }

    #[test]
    fn fields_recorded_later_are_kept() {
        let got = Arc::new(Mutex::new(Vec::new()));
        let sub = tracing_subscriber::registry().with(Grab(got.clone()));
        tracing::subscriber::with_default(sub, || {
            let s = tracing::info_span!(
                "tick",
                log_run_id = tracing::field::Empty,
                shard = tracing::field::Empty
            );
            s.record("log_run_id", "tick-capture-1");
            s.record("shard", "shard-capture-2");
            let plain = tracing::info_span!("plain", other = tracing::field::Empty);
            plain.record("other", 1);
            let _p = plain.enter();
            let _g = s.enter();
            tracing::info!("in the tick");
        });
        let e = got.lock().unwrap().pop().unwrap();
        let r = |v: &str| crate::secrets::registry::redact(v).into_owned();
        assert_eq!(e.attr("log_run_id"), Some(r("tick-capture-1").as_str()));
        assert_eq!(e.attr("shard"), Some(r("shard-capture-2").as_str()));
    }

    #[test]
    fn recording_extends_and_ignores_unrelated_fields() {
        let got = Arc::new(Mutex::new(Vec::new()));
        let sub = tracing_subscriber::registry().with(Grab(got.clone()));
        tracing::subscriber::with_default(sub, || {
            let s = tracing::info_span!(
                "s",
                pipeline = "pipe-rec-x",
                row = tracing::field::Empty,
                other = tracing::field::Empty
            );
            s.record("other", 3);
            s.record("row", "row-rec-x");
            let _g = s.enter();
            tracing::info!("x");
        });
        let e = got.lock().unwrap().pop().unwrap();
        let r = |v: &str| crate::secrets::registry::redact(v).into_owned();
        assert_eq!(e.attr("pipeline"), Some(r("pipe-rec-x").as_str()));
        assert_eq!(e.attr("row"), Some(r("row-rec-x").as_str()));
        assert!(e.attr("other").is_none());
    }

    #[test]
    fn registered_secrets_never_reach_a_captured_line() {
        crate::secrets::registry::register("s3cr3t-capture-value");
        let got = Arc::new(Mutex::new(Vec::new()));
        let sub = tracing_subscriber::registry().with(Grab(got.clone()));
        tracing::subscriber::with_default(sub, || {
            let s = tracing::info_span!("o", pipeline = "s3cr3t-capture-value");
            let _g = s.enter();
            tracing::info!(token = "s3cr3t-capture-value", "using s3cr3t-capture-value");
        });
        let e = got.lock().unwrap().pop().unwrap();
        assert!(!e.body.contains("s3cr3t-capture-value"), "{}", e.body);
        assert!(!e.attr("pipeline").unwrap().contains("s3cr3t-capture-value"));
    }

    #[test]
    fn plain_message_and_noise_filter() {
        let got = Arc::new(Mutex::new(Vec::new()));
        let sub = tracing_subscriber::registry().with(Grab(got.clone()));
        tracing::subscriber::with_default(sub, || tracing::info!("bare"));
        assert_eq!(got.lock().unwrap()[0].body, "bare");
        assert!(is_shipping_noise("h2::proto"));
        assert!(is_shipping_noise("tonic"));
        assert!(is_shipping_noise("faucet_cli::logship::session"));
        assert!(!is_shipping_noise("h2o"));
        assert!(!is_shipping_noise("faucet_core::pipeline"));
    }
}
