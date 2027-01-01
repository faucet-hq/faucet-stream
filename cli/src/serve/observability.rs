//! serve-owned observability: install the Prometheus recorder (returning a
//! render handle for the `/metrics` route) and a tracing subscriber whose fmt
//! layer routes through the secret-redacting writer and whose `RunLogLayer`
//! feeds the per-run SSE log buffers. Both are process-global and set-once; a
//! second install in the same process is tolerated (returns no handle / leaves
//! the existing subscriber). The returned [`LogHub`] is shared with
//! `ServerState` so the `/logs` handler reads the same buffers the layer writes.

use crate::serve::logs::LogHub;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use std::sync::OnceLock;

/// The tracing subscriber is process-global and set-once, so the [`LogHub`] wired
/// into it is too. A second `serve` in the same process (e.g. multiple tests)
/// reuses this hub rather than getting a detached one whose lines are never
/// captured by the live subscriber.
static LOG_HUB: OnceLock<LogHub> = OnceLock::new();

/// Install the recorder + tracing subscriber, and OTLP export when `otel` is
/// set (`--otel-config`). Returns the Prometheus render handle (when this
/// call installed the recorder; `None` if one was already present) and the
/// process-global [`LogHub`] wired into the subscriber's `RunLogLayer`.
pub fn install(
    level: &str,
    format: crate::cli::LogFormat,
    otel: Option<&faucet_core::OtelConfig>,
) -> (Option<PrometheusHandle>, LogHub) {
    install_with(level, format, otel, None)
}

/// [`install`] with an idle timeout for counter and histogram series
/// (`--metrics-idle-timeout-secs`).
pub fn install_with(
    level: &str,
    format: crate::cli::LogFormat,
    otel: Option<&faucet_core::OtelConfig>,
    idle_timeout: Option<std::time::Duration>,
) -> (Option<PrometheusHandle>, LogHub) {
    crate::set_build_version();
    let handle = install_recorder(otel, idle_timeout);
    // Register faucet_build_info into whatever recorder is now global.
    faucet_core::register_build_info();

    let hub = LOG_HUB.get_or_init(LogHub::new).clone();
    // Only the first call's `try_init` succeeds; subsequent calls leave the
    // already-installed subscriber (which holds this same hub) in place.
    install_subscriber(level, format, hub.clone());
    if let Some(otel) = otel {
        install_otel_traces(otel);
    }
    (handle, hub)
}

/// The Prometheus recorder `/metrics` renders — fanned out to the OTLP
/// exporter when `otel` exports metrics.
fn install_recorder(
    otel: Option<&faucet_core::OtelConfig>,
    idle_timeout: Option<std::time::Duration>,
) -> Option<PrometheusHandle> {
    #[cfg(feature = "otel")]
    if let Some(otel) = otel.filter(|o| o.exports(faucet_core::OtelSignal::Metrics)) {
        let recorder = bucketed_builder(idle_timeout).build_recorder();
        let handle = recorder.handle();
        return match faucet_core::observability::install_prometheus_with_otel_metrics(
            recorder, otel,
        ) {
            Ok(exported) => {
                if exported {
                    tracing::info!("OTLP export enabled: metrics");
                }
                Some(handle)
            }
            Err(e) => {
                tracing::warn!("Prometheus recorder already installed or failed: {e}");
                None
            }
        };
    }
    let _ = otel;
    match bucketed_builder(idle_timeout).install_recorder() {
        Ok(h) => Some(h),
        Err(e) => {
            tracing::warn!("Prometheus recorder already installed or failed: {e}");
            None
        }
    }
}

/// A builder with faucet's default histogram buckets, so `/metrics` exposes
/// `_bucket` series rather than summaries.
fn bucketed_builder(idle_timeout: Option<std::time::Duration>) -> PrometheusBuilder {
    let builder = faucet_core::observability::with_default_buckets(PrometheusBuilder::new())
        .expect("faucet's default histogram buckets are non-empty");
    faucet_core::observability::with_idle_timeout(builder, idle_timeout)
}

/// OTLP traces through the trace-layer slot at the bottom of the serve
/// subscriber.
#[cfg(feature = "otel")]
fn install_otel_traces(otel: &faucet_core::OtelConfig) {
    if !otel.exports(faucet_core::OtelSignal::Traces) {
        // Metrics only: no trace layer carries the export-error counter, so
        // put it alone in the slot (#1168 R304).
        if otel.exports(faucet_core::OtelSignal::Metrics) {
            faucet_core::observability::otel::install_export_error_counter();
        }
        return;
    }
    let cfg = faucet_core::ObservabilityConfig {
        otel: Some(faucet_core::OtelConfig {
            export: vec![faucet_core::OtelSignal::Traces],
            ..otel.clone()
        }),
        ..Default::default()
    };
    match faucet_core::install_observability(&cfg) {
        Ok(report) if report.otel_signals.contains(&"traces") => {
            tracing::info!("OTLP export enabled: traces");
        }
        Ok(_) => {}
        Err(e) => tracing::warn!("OTLP trace export not installed: {e}"),
    }
}

#[cfg(not(feature = "otel"))]
fn install_otel_traces(_otel: &faucet_core::OtelConfig) {
    tracing::warn!(
        "--otel-config is set but this binary was built without --features otel; OTLP export is disabled"
    );
}

/// The level per-run logs are captured at when `--run-log-level` is set;
/// `None` (the default) leaves them following the server's own log level.
static RUN_LOG_LEVEL: std::sync::OnceLock<Option<tracing::level_filters::LevelFilter>> =
    std::sync::OnceLock::new();

/// Record `--run-log-level` for the subscriber (first call wins, like the
/// subscriber itself). An unparseable value is ignored here: the flag was
/// validated when the config was built.
pub fn set_run_log_level(level: Option<&str>) {
    let _ =
        RUN_LOG_LEVEL.set(level.and_then(|l| crate::serve::config::parse_run_log_level(l).ok()));
}

/// The per-layer filter of the run-log layer: events at `level`, and the
/// `info` spans that scope them (a run's `faucet.serve.run` span) even when
/// the events are quieter, so a line is still attributed to its run.
#[cfg(feature = "observability")]
fn run_log_filter(
    level: tracing::level_filters::LevelFilter,
) -> tracing_subscriber::filter::FilterFn<impl Fn(&tracing::Metadata<'_>) -> bool + Clone> {
    use tracing::level_filters::LevelFilter;
    let spans = level.max(LevelFilter::INFO);
    tracing_subscriber::filter::filter_fn(move |meta| {
        if level == LevelFilter::OFF {
            return false;
        }
        if meta.is_span() {
            *meta.level() <= spans
        } else {
            *meta.level() <= level
        }
    })
}

#[cfg(feature = "observability")]
fn install_subscriber(level: &str, format: crate::cli::LogFormat, hub: LogHub) {
    use crate::secrets::registry::RedactingMakeWriter;
    use crate::serve::logs::RunLogLayer;
    use tracing_subscriber::EnvFilter;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let filter = EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"));
    // With `--run-log-level` the run-log layer has its own filter, and the
    // server's level becomes per-layer for the others: quieting stderr no
    // longer empties the per-run logs (#1190, SERVE-AUTO-M3).
    if let Some(Some(run_level)) = RUN_LOG_LEVEL.get().copied() {
        use tracing_subscriber::Layer;
        let other = || EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"));
        let stderr_layer = tracing_subscriber::fmt::layer().with_writer(RedactingMakeWriter);
        let initialised = match format {
            crate::cli::LogFormat::Text => tracing_subscriber::registry()
                .with(crate::trace_layer_slot().with_filter(filter))
                .with(stderr_layer.with_filter(other()))
                .with(RunLogLayer::new(hub).with_filter(run_log_filter(run_level)))
                .try_init(),
            crate::cli::LogFormat::Json => tracing_subscriber::registry()
                .with(crate::trace_layer_slot().with_filter(filter))
                .with(
                    stderr_layer
                        .json()
                        .flatten_event(true)
                        .with_current_span(true)
                        .with_span_list(false)
                        .with_filter(other()),
                )
                .with(RunLogLayer::new(hub).with_filter(run_log_filter(run_level)))
                .try_init(),
        };
        if initialised.is_err() {
            tracing::warn!("tracing subscriber already installed; continuing");
        }
        crate::registry::warn_undescribed_plugins();
        return;
    }
    // `RunLogLayer` is unaffected by the format: it captures the run's records
    // into the SSE ring with its own structured columns, which the console
    // renders. This flag governs the *stderr* stream an orchestrator ingests.
    let stderr_layer = tracing_subscriber::fmt::layer().with_writer(RedactingMakeWriter);
    let initialised = match format {
        crate::cli::LogFormat::Text => tracing_subscriber::registry()
            .with(crate::trace_layer_slot())
            .with(filter)
            .with(stderr_layer)
            .with(RunLogLayer::new(hub))
            .try_init(),
        crate::cli::LogFormat::Json => tracing_subscriber::registry()
            .with(crate::trace_layer_slot())
            .with(filter)
            .with(
                stderr_layer
                    .json()
                    .flatten_event(true)
                    .with_current_span(true)
                    .with_span_list(false),
            )
            .with(RunLogLayer::new(hub))
            .try_init(),
    };
    if initialised.is_err() {
        tracing::warn!("tracing subscriber already installed; continuing");
    }
    crate::registry::warn_undescribed_plugins();
}

#[cfg(not(feature = "observability"))]
fn install_subscriber(_level: &str, _format: crate::cli::LogFormat, _hub: LogHub) {}

#[cfg(all(test, feature = "observability"))]
mod run_log_level_tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing::level_filters::LevelFilter;
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::SubscriberExt;

    #[derive(Clone, Default)]
    struct Count {
        events: Arc<AtomicUsize>,
        spans: Arc<AtomicUsize>,
    }

    impl<S: tracing::Subscriber> Layer<S> for Count {
        fn on_event(&self, _e: &tracing::Event<'_>, _c: tracing_subscriber::layer::Context<'_, S>) {
            self.events.fetch_add(1, Ordering::Relaxed);
        }
        fn on_new_span(
            &self,
            _a: &tracing::span::Attributes<'_>,
            _i: &tracing::span::Id,
            _c: tracing_subscriber::layer::Context<'_, S>,
        ) {
            self.spans.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn run(level: LevelFilter) -> (usize, usize) {
        let count = Count::default();
        let sub =
            tracing_subscriber::registry().with(count.clone().with_filter(run_log_filter(level)));
        tracing::subscriber::with_default(sub, || {
            let span = tracing::info_span!("faucet.serve.run");
            let _g = span.enter();
            tracing::info!("an info line");
            tracing::warn!("a warn line");
            tracing::debug!("a debug line");
        });
        (
            count.events.load(Ordering::Relaxed),
            count.spans.load(Ordering::Relaxed),
        )
    }

    /// #1190 SERVE-AUTO-M3: the run-log layer has its own level, and the info
    /// span that scopes a run's lines stays enabled when the events are quieter.
    #[test]
    fn the_run_log_level_filters_events_and_keeps_the_run_span() {
        assert_eq!(run(LevelFilter::INFO), (2, 1));
        assert_eq!(run(LevelFilter::DEBUG), (3, 1));
        assert_eq!(
            run(LevelFilter::WARN),
            (1, 1),
            "quieter events, the span stays"
        );
        assert_eq!(run(LevelFilter::OFF), (0, 0));
    }
}
