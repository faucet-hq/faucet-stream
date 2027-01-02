//! Data Movement Catalog (#279) — the CLI-side write path.
//!
//! The catalog accumulates, run over run, the operational history of every
//! dataset a pipeline touches: identity, a deduplicated schema timeline,
//! volume/freshness stats, and lineage edges. Storage rides the serve
//! run-history backends (`crate::serve::history`); this module is the glue
//! the executor calls after every successful **root** invocation:
//!
//! - [`spec`] — the top-level `catalog:` config block (`faucet schema catalog`).
//! - [`model`] — pure URI canonicalization + sample-schema inference.
//! - [`CatalogHandle`] / [`connect_from_spec`] — the store handle carried on
//!   `ExecuteOptions` (serve passes its own history backend; the CLI runtimes
//!   connect from the `catalog:` block).
//! - [`record`] — the never-fails-the-run write (mirrors the SLA / lineage
//!   "log-and-continue" contract).
//!
//! Gated on the `catalog` Cargo feature (implies `serve` for the storage
//! backends and `lineage` for record sampling + column-lineage derivation).

pub mod model;
pub mod snapshot;
pub mod spec;

pub use spec::CatalogSpec;

use crate::error::{CliError, CliResult};
use crate::serve::config::HistoryBackendSpec;
use crate::serve::history::catalog::ConfigSnapshot;
use crate::serve::history::{self, RunHistory, catalog::CatalogUpdate};
use std::sync::Arc;
use std::time::Duration;

/// Default per-side schema-inference sample cap when no `catalog:` block set
/// one (the serve write path, which has no block).
pub const DEFAULT_SAMPLE_RECORDS: usize = 100;

/// The catalog store handle carried on `ExecuteOptions`. Cheaply cloneable.
#[derive(Clone)]
pub struct CatalogHandle {
    pub store: Arc<dyn RunHistory>,
    /// Provenance run id recorded on every catalog row this run produces —
    /// the serve run id when running under `faucet serve`, `None` for CLI
    /// runtimes (each invocation then stamps its own observability run id).
    pub run_id: Option<String>,
    /// Per-side schema-inference sample cap.
    pub sample_records: usize,
    /// Dataset annotations from the `catalog.datasets:` block (#707), merged
    /// into each matching dataset after its observation is recorded.
    pub annotations: Vec<spec::DatasetAnnotationSpec>,
    /// The tenant a `faucet serve` run belongs to (#709). Its catalog rows
    /// are recorded under `{tenant}::{pipeline}`, the same namespace its
    /// state keys use, so deleting the tenant can purge them (#789 SERVE-51).
    pub tenant: Option<String>,
}

impl CatalogHandle {
    /// The pipeline name catalog rows are recorded under.
    pub fn scoped_pipeline(&self, pipeline: &str) -> String {
        faucet_core::StateKey::pipeline(pipeline)
            .with_tenant(self.tenant.as_deref())
            .namespace()
    }
}

impl std::fmt::Debug for CatalogHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogHandle")
            .field("run_id", &self.run_id)
            .field("sample_records", &self.sample_records)
            .finish_non_exhaustive()
    }
}

/// Build a catalog store from the `catalog:` block. Errors are config-level
/// (bad scheme / missing build feature) and fail fast at load time; an
/// *unreachable* SQL backend degrades to in-memory via `FallbackHistory`
/// (logged, run unaffected) exactly like `faucet serve --history`.
pub async fn connect_from_spec(spec: &CatalogSpec) -> CliResult<CatalogHandle> {
    let backend = parse_url(&spec.url)?;
    let store = history::connect(
        &backend,
        // Idempotency claims + run leases are run-history concerns; the
        // catalog-only connection never uses them.
        Duration::from_secs(3600),
        Duration::from_secs(30),
        &uuid::Uuid::now_v7().to_string(),
    )
    .await?;
    if store.degraded() {
        // A writer never aborts a pipeline over a monitoring store, but the
        // records of this run are going to the in-memory fallback.
        tracing::warn!(
            catalog = %crate::secrets::registry::redact(&faucet_core::util::redact_uri_credentials(&spec.url)),
            since = ?store.degraded_since(),
            "catalog store is unreachable; catalog records for this run will be lost"
        );
    }
    Ok(CatalogHandle {
        store,
        run_id: None,
        sample_records: spec.sample_records,
        annotations: spec.datasets.clone(),
        tenant: None,
    })
}

/// The refusal text for a catalog store that is in its in-memory fallback.
fn unavailable_message(url: Option<&str>, since: Option<chrono::DateTime<chrono::Utc>>) -> String {
    let store = url
        .map(|u| {
            format!(
                " `{}`",
                crate::secrets::registry::redact(&faucet_core::util::redact_uri_credentials(u))
            )
        })
        .unwrap_or_default();
    let since = since
        .map(|t| format!(" since {}", t.to_rfc3339()))
        .unwrap_or_default();
    format!(
        "the catalog store{store} is unreachable{since}; this command would read the empty \
         in-memory fallback instead of the real catalog"
    )
}

/// Fail with [`CliError::HistoryUnavailable`] when `store` is serving its
/// in-memory fallback (an unreachable backend at connect, or a trip mid-read).
pub fn ensure_readable(store: &dyn RunHistory, url: Option<&str>) -> CliResult<()> {
    if store.degraded() {
        return Err(CliError::HistoryUnavailable(unavailable_message(
            url,
            store.degraded_since(),
        )));
    }
    Ok(())
}

/// [`connect_from_spec`] for a command that **reads** the catalog (or gates on
/// it): an unreachable backend is an error rather than an empty in-memory
/// answer (R193). Writers keep [`connect_from_spec`], which only warns.
pub async fn connect_for_read(spec: &CatalogSpec) -> CliResult<CatalogHandle> {
    let handle = connect_from_spec(spec).await?;
    ensure_readable(handle.store.as_ref(), Some(&spec.url))?;
    Ok(handle)
}

/// Run a multi-call catalog read and refuse its answer when the store switched
/// between the persistent backend and its fallback while it ran, or is
/// degraded when it ends, so a half-persistent half-fallback answer is never
/// shown.
pub async fn read_consistently<T>(
    handle: &CatalogHandle,
    read: impl std::future::Future<Output = CliResult<T>>,
) -> CliResult<T> {
    let before = handle.store.store_generation();
    let out = read.await;
    if handle.store.store_generation() != before {
        return Err(CliError::HistoryUnavailable(unavailable_message(
            None,
            handle.store.degraded_since(),
        )));
    }
    ensure_readable(handle.store.as_ref(), None)?;
    out
}

/// Parse the `catalog.url` field into a history-backend selection.
fn parse_url(url: &str) -> CliResult<HistoryBackendSpec> {
    match url {
        "memory" => Ok(HistoryBackendSpec::Memory),
        u if u.starts_with("postgres://") || u.starts_with("postgresql://") => {
            Ok(HistoryBackendSpec::Postgres(u.to_string()))
        }
        u if u.starts_with("sqlite:") => Ok(HistoryBackendSpec::Sqlite(u.to_string())),
        other => Err(CliError::Config(format!(
            "catalog.url '{}' is not recognised — expected 'memory', 'sqlite:<path>', \
             or a 'postgres://…' URL",
            faucet_core::util::redact_uri_credentials(other)
        ))),
    }
}

/// Persist one run's catalog update. Monitoring must never take down the run
/// it observes: any backend error is logged once per call and swallowed.
pub async fn record(handle: &CatalogHandle, update: &CatalogUpdate) {
    let scoped;
    let update = if handle.tenant.is_some() {
        scoped = CatalogUpdate {
            pipeline: handle.scoped_pipeline(&update.pipeline),
            ..update.clone()
        };
        &scoped
    } else {
        update
    };
    if let Err(e) = handle.store.catalog_record(update).await {
        tracing::warn!(
            pipeline = %update.pipeline,
            row = %update.row,
            error = %e,
            "catalog write failed — run unaffected"
        );
        return;
    }
    // Owners / consumers declared in `catalog.datasets:` (#707) — merged after
    // the observation so a first run creates the dataset the annotation lands
    // on. Same never-fails-the-run contract.
    if handle.annotations.is_empty() {
        return;
    }
    let now = update.recorded_at;
    for obs in update.sources.iter().chain(std::iter::once(&update.sink)) {
        let id = crate::serve::history::catalog::dataset_id(&obs.uri);
        for ann in handle
            .annotations
            .iter()
            .filter(|a| a.matches(&id, &obs.uri))
        {
            if let Err(e) = handle
                .store
                .catalog_annotate(&id, &ann.to_annotation(now))
                .await
            {
                tracing::warn!(
                    dataset = %obs.uri,
                    error = %e,
                    "catalog annotation write failed — run unaffected"
                );
            }
        }
    }
}

/// Persist one run's column profile for a dataset (#708). Best-effort, same
/// never-fails-the-run contract as [`record`].
pub async fn record_profile(
    handle: &CatalogHandle,
    dataset_id: &str,
    record: &crate::serve::history::catalog::CatalogProfileRecord,
) {
    let scoped;
    let record = if handle.tenant.is_some() {
        scoped = crate::serve::history::catalog::CatalogProfileRecord {
            pipeline: handle.scoped_pipeline(&record.pipeline),
            ..record.clone()
        };
        &scoped
    } else {
        record
    };
    if let Err(e) = handle
        .store
        .catalog_record_profile(dataset_id, record)
        .await
    {
        tracing::warn!(
            pipeline = %record.pipeline,
            row = %record.row,
            error = %e,
            "catalog profile write failed — run unaffected"
        );
    }
}

/// Persist the latest resolved+expanded config snapshot for `faucet plan --diff`
/// (#374). Best-effort, same never-fails-the-run contract as [`record`].
pub async fn record_config_snapshot(handle: &CatalogHandle, snapshot: &ConfigSnapshot) {
    let scoped;
    let snapshot = if handle.tenant.is_some() {
        scoped = ConfigSnapshot {
            pipeline: handle.scoped_pipeline(&snapshot.pipeline),
            ..snapshot.clone()
        };
        &scoped
    } else {
        snapshot
    };
    if let Err(e) = handle.store.catalog_record_config_snapshot(snapshot).await {
        tracing::warn!(
            pipeline = %snapshot.pipeline,
            error = %e,
            "config-snapshot write failed — run unaffected"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unrecognised_catalog_url_is_reported_without_its_password() {
        let err = parse_url("mysql://app:hunter2-secret@db.example/x")
            .unwrap_err()
            .to_string();
        assert!(err.contains("not recognised"), "{err}");
        assert!(!err.contains("hunter2-secret"), "{err}");
    }

    #[tokio::test]
    async fn connect_memory_and_reject_unknown_scheme() {
        let handle = connect_from_spec(&CatalogSpec {
            url: "memory".into(),
            sample_records: 25,
            datasets: Vec::new(),
        })
        .await
        .unwrap();
        assert_eq!(handle.sample_records, 25);
        assert!(handle.run_id.is_none());

        let err = connect_from_spec(&CatalogSpec {
            url: "mysql://nope".into(),
            sample_records: 100,
            datasets: Vec::new(),
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("catalog.url"), "{err}");
    }

    fn fallback_handle() -> (
        std::sync::Arc<crate::serve::history::fallback::FallbackHistory>,
        CatalogHandle,
    ) {
        use crate::serve::history::fallback::FallbackHistory;
        use crate::serve::history::memory::MemoryHistory;
        let fb = std::sync::Arc::new(FallbackHistory::healthy(
            Box::new(MemoryHistory::new(Duration::from_secs(60))),
            Duration::from_secs(60),
            "sqlite",
        ));
        let handle = CatalogHandle {
            store: fb.clone(),
            run_id: None,
            sample_records: 1,
            annotations: Vec::new(),
            tenant: None,
        };
        (fb, handle)
    }

    /// A read that ends on a healthy store passes through; one during which the
    /// store tripped to its fallback is refused whatever it returned, so a
    /// half-persistent half-fallback answer is never shown (R193).
    #[tokio::test]
    async fn read_consistently_refuses_a_store_that_tripped_mid_read() {
        let (fb, handle) = fallback_handle();
        let ok = read_consistently(&handle, async { Ok(7) }).await.unwrap();
        assert_eq!(ok, 7);
        let err = read_consistently(&handle, async {
            fb.mark_unreachable();
            Ok(7)
        })
        .await
        .unwrap_err();
        assert!(matches!(err, CliError::HistoryUnavailable(_)), "{err}");
        assert!(err.to_string().contains("unreachable"), "{err}");
        // Already degraded when the read starts: refused too, even though the
        // generation did not move during it.
        let err = read_consistently(&handle, async { Ok(7) })
            .await
            .unwrap_err();
        assert!(matches!(err, CliError::HistoryUnavailable(_)), "{err}");
        // The read's own error still surfaces on a healthy store.
        let (_fb2, healthy) = fallback_handle();
        let err = read_consistently::<u8>(&healthy, async { Err(CliError::Config("boom".into())) })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("boom"));
    }

    #[test]
    fn ensure_readable_names_the_redacted_store() {
        let (fb, handle) = fallback_handle();
        ensure_readable(handle.store.as_ref(), Some("sqlite:./a.db")).unwrap();
        fb.mark_unreachable();
        let err = ensure_readable(handle.store.as_ref(), Some("postgres://u:hunter2-pw@h/db"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("unreachable"), "{err}");
        assert!(!err.contains("hunter2-pw"), "{err}");
    }

    #[test]
    fn parse_url_recognises_all_three_schemes() {
        assert!(matches!(
            parse_url("sqlite:./cat.db"),
            Ok(HistoryBackendSpec::Sqlite(u)) if u == "sqlite:./cat.db"
        ));
        assert!(matches!(
            parse_url("postgres://h/db"),
            Ok(HistoryBackendSpec::Postgres(_))
        ));
        assert!(matches!(
            parse_url("postgresql://h/db"),
            Ok(HistoryBackendSpec::Postgres(_))
        ));
        assert!(matches!(
            parse_url("memory"),
            Ok(HistoryBackendSpec::Memory)
        ));
        assert!(parse_url("bogus").is_err());
    }

    #[tokio::test]
    async fn handle_debug_never_prints_the_store() {
        let handle = connect_from_spec(&CatalogSpec {
            url: "memory".into(),
            sample_records: 7,
            datasets: Vec::new(),
        })
        .await
        .unwrap();
        let dbg = format!("{handle:?}");
        assert!(dbg.contains("sample_records: 7"), "{dbg}");
        assert!(dbg.contains(".."), "non-exhaustive marker expected: {dbg}");
    }

    #[tokio::test]
    async fn a_tenant_handle_records_under_its_namespace() {
        use crate::serve::history::catalog::{
            CatalogProfileRecord, DatasetObservation, DatasetRole, dataset_id,
        };
        let mut handle = connect_from_spec(&CatalogSpec {
            url: "memory".into(),
            sample_records: 7,
            datasets: Vec::new(),
        })
        .await
        .unwrap();
        handle.tenant = Some("acme".into());
        assert_eq!(handle.scoped_pipeline("p"), "acme::p");
        let obs = |uri: &str, role| DatasetObservation {
            uri: uri.into(),
            kind: "csv".into(),
            role,
            schema: None,
            records: 1,
        };
        record(
            &handle,
            &CatalogUpdate {
                run_id: "r".into(),
                pipeline: "p".into(),
                row: "default".into(),
                recorded_at: chrono::Utc::now(),
                sources: vec![obs("csv://in", DatasetRole::Source)],
                sink: obs("csv://out", DatasetRole::Sink),
                column_lineage: None,
            },
        )
        .await;
        let edges = handle.store.catalog_lineage(None, 3).await.unwrap();
        assert_eq!(edges[0].pipeline, "acme::p");
        let mut profiler = faucet_core::Profiler::new(faucet_core::ProfilingSpec::default());
        profiler.observe_page(&[serde_json::json!({"a": 1})]);
        record_profile(
            &handle,
            &dataset_id("csv://out"),
            &CatalogProfileRecord {
                run_id: "r".into(),
                pipeline: "p".into(),
                row: "default".into(),
                recorded_at: chrono::Utc::now(),
                profile: profiler.finish(),
                drift: Vec::new(),
                baseline_runs: 0,
            },
        )
        .await;
        let profiles = handle
            .store
            .catalog_profile_history(&dataset_id("csv://out"), 5)
            .await
            .unwrap();
        assert_eq!(profiles[0].pipeline, "acme::p");
        record_config_snapshot(
            &handle,
            &ConfigSnapshot {
                pipeline: "p".into(),
                recorded_at: chrono::Utc::now(),
                faucet_version: "t".into(),
                rows: Default::default(),
            },
        )
        .await;
        let store = &handle.store;
        assert!(
            store
                .catalog_last_config_snapshot("p")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .catalog_last_config_snapshot("acme::p")
                .await
                .unwrap()
                .is_some()
        );
    }
}
