//! WASM-transform metrics. Emitted directly via the `metrics` facade; the
//! recorder is installed by the pipeline's observability layer. The `module`
//! label is the module file basename — low cardinality, user-controlled.

use metrics::{counter, gauge, histogram};

/// The per-record metrics of one page. The duration histogram handle is
/// resolved once, and the counters are tallied in plain integers and flushed
/// when the page ends (also on an early `Err` return), so a record costs no
/// registry lookup or label allocation. Names, labels and units are unchanged.
pub(crate) struct PageMetrics {
    module: String,
    duration: metrics::Histogram,
    fuel: u64,
    ok: u64,
    filter: u64,
    error: u64,
}

impl PageMetrics {
    pub(crate) fn new(module: &str) -> Self {
        Self {
            module: module.to_string(),
            duration: histogram!(
                "faucet_wasm_invocation_duration_seconds",
                "module" => module.to_string(),
            ),
            fuel: 0,
            ok: 0,
            filter: 0,
            error: 0,
        }
    }

    /// Wall-clock duration of one `transform` call (seconds).
    pub(crate) fn duration(&self, secs: f64) {
        self.duration.record(secs);
    }

    /// Fuel consumed by one `transform` call.
    pub(crate) fn fuel(&mut self, fuel: u64) {
        self.fuel = self.fuel.saturating_add(fuel);
    }

    /// One invocation with its terminal outcome (`ok` / `filter` / `error`).
    /// `filter` is the module returning the drop sentinel.
    pub(crate) fn outcome(&mut self, outcome: &'static str) {
        match outcome {
            "ok" => self.ok += 1,
            "filter" => self.filter += 1,
            _ => self.error += 1,
        }
    }
}

impl Drop for PageMetrics {
    fn drop(&mut self) {
        for (outcome, n) in [
            ("ok", self.ok),
            ("filter", self.filter),
            ("error", self.error),
        ] {
            if n > 0 {
                counter!(
                    "faucet_wasm_invocations_total",
                    "module" => self.module.clone(),
                    "outcome" => outcome,
                )
                .increment(n);
            }
        }
        if self.fuel > 0 {
            counter!(
                "faucet_wasm_fuel_consumed_total",
                "module" => self.module.clone(),
            )
            .increment(self.fuel);
        }
    }
}

/// Peak linear-memory size observed for the page's instance (bytes).
pub(crate) fn memory_bytes(module: &str, bytes: u64) {
    gauge!(
        "faucet_wasm_memory_bytes",
        "module" => module.to_string(),
    )
    .set(bytes as f64);
}

/// Cost of compiling the module (seconds) — hot-reload visibility.
pub(crate) fn compile_duration(module: &str, secs: f64) {
    histogram!(
        "faucet_wasm_compile_duration_seconds",
        "module" => module.to_string(),
    )
    .record(secs);
}
