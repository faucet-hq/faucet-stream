//! Pipeline-internal observability: tracing spans and `metrics` counters/
//! histograms wired automatically around every source, sink, transform, and
//! state-store operation. See
//! `docs/superpowers/specs/2026-05-23-observability-otel-prometheus-design.md`.

mod bookmark;
mod cleanup;
#[cfg(feature = "contract")]
mod contract;
pub(crate) mod decorator;
mod drift;
mod handles;
mod install;
mod labels;
#[cfg(feature = "masking")]
mod masking;
mod options;
pub mod otel;
#[cfg(feature = "quality")]
mod quality;
pub mod resilience;
mod roundtrip;
mod state;
mod strip;
mod timer;
mod transform;

pub use bookmark::update_bookmark_lag;
pub use cleanup::{cleanup_deleted, cleanup_run};
#[cfg(feature = "contract")]
pub use contract::instrumented_apply_contract;
pub use decorator::{InstrumentedSink, InstrumentedSource};
pub use drift::schema_drift;
#[cfg(all(feature = "observability-install", feature = "otel"))]
pub use install::install_prometheus_with_otel_metrics;
pub use install::{
    InstallError, InstallReport, ObservabilityConfig, PrometheusConfig, TracingConfig,
    build_version, install_observability, register_build_info, set_build_version,
};
#[cfg(feature = "observability-install")]
pub use install::{prune_idle_series, prune_interval, with_default_buckets, with_idle_timeout};
pub use labels::Labels;
#[cfg(feature = "masking")]
pub use masking::{instrumented_apply_masking, instrumented_apply_masking_records};
pub use options::RunStreamOptions;
#[cfg(feature = "quality")]
pub use quality::instrumented_apply_quality;
pub use roundtrip::{
    RecorderSlot, RoundtripRecorder, RoundtripSide, ThrottleTally, ThrottleWait,
    describe_roundtrip_metrics, throttle_sleep, throttle_warning,
};
pub use state::InstrumentedStateStore;
pub use strip::strip_type_name;
pub use timer::DurationGuard;
pub(crate) use transform::apply_stages_async;
pub use transform::instrumented_apply_stages;
