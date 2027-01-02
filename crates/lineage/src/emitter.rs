//! Builds OpenLineage events from a `RunLifecycle` and dispatches them via the
//! configured transport. Emission failures NEVER fail the pipeline run — they
//! are logged and counted, then dropped.

use crate::column::ColumnLineage;
use crate::config::{LineageConfig, Transport};
use crate::event::*;
use crate::lifecycle::{InferredSchema, RunLifecycle};
use crate::transport::{Transport as TransportTrait, file::FileTransport, http::HttpTransport};
use faucet_core::{FaucetError, redact_uri_credentials};
use metrics::{counter, histogram};
use std::sync::Arc;

pub struct LineageEmitter {
    cfg: LineageConfig,
    transport: Arc<dyn TransportTrait>,
}

/// The shortest heartbeat interval the emitter will tick at.
const MIN_HEARTBEAT: std::time::Duration = std::time::Duration::from_millis(1);

impl LineageEmitter {
    pub fn new(cfg: LineageConfig) -> Result<Arc<Self>, FaucetError> {
        cfg.validate()?;
        if cfg.include_source_code_facet {
            tracing::warn!(
                "lineage.include_source_code_facet is enabled — the resolved config may \
                 contain secrets that will be emitted in the SourceCode facet"
            );
        }
        if let Some(p) = &cfg.parent_job
            && p.run_id.is_none()
        {
            tracing::warn!(
                parent = %p.name,
                "lineage.parent_job has no run_id — OpenLineage's parent facet needs the \
                 parent's run id, so no parent facet is emitted"
            );
        }
        let transport: Arc<dyn TransportTrait> = match &cfg.transport {
            Transport::Http {
                url,
                timeout_secs,
                auth,
            } => Arc::new(HttpTransport::new(
                url.clone(),
                *timeout_secs,
                auth.clone(),
            )?),
            Transport::File { path } => Arc::new(FileTransport::new(path.clone())),
            #[cfg(feature = "transport-kafka")]
            Transport::Kafka { brokers, topic } => Arc::new(
                crate::transport::kafka::KafkaTransport::new(brokers, topic.clone())?,
            ),
        };
        Ok(Arc::new(Self { cfg, transport }))
    }

    fn enabled(&self, ev: EventType) -> bool {
        let e = &self.cfg.emit_on;
        match ev {
            EventType::Start => e.start,
            EventType::Running => e.running,
            EventType::Complete => e.complete,
            EventType::Abort => e.abort,
            EventType::Fail => e.fail,
        }
    }

    /// Emit one lifecycle event. Never returns an error — failures are logged
    /// and counted via `faucet_lineage_dropped_total`. An event turned off by
    /// `emit_on` is not a failure: it is counted in
    /// `faucet_lineage_events_skipped_total` instead.
    pub async fn emit(&self, ev: EventType, ctx: &RunLifecycle) {
        self.emit_with(ev, ctx, true).await;
    }

    /// [`emit`](Self::emit); `running_stats = false` leaves `outputStatistics`
    /// off a RUNNING event (a liveness beat that has no count to report).
    async fn emit_with(&self, ev: EventType, ctx: &RunLifecycle, running_stats: bool) {
        if !self.enabled(ev) {
            counter!("faucet_lineage_events_skipped_total", "event_type" => event_label(ev))
                .increment(1);
            return;
        }
        let event = self.build_with(ev, ctx, running_stats);
        let body = match serde_json::to_vec(&event) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(error = %e, "lineage event serialization failed; dropping");
                counter!("faucet_lineage_dropped_total", "reason" => "transport_error")
                    .increment(1);
                return;
            }
        };
        let label = event_label(ev);
        let start = std::time::Instant::now();
        // Keyed by the run id: one run's events stay together and in order.
        let result = self.transport.send_keyed(&ctx.run_id, body).await;
        histogram!("faucet_lineage_emit_duration_seconds", "event_type" => label)
            .record(start.elapsed().as_secs_f64());
        match result {
            Ok(()) => {
                counter!("faucet_lineage_events_total", "event_type" => label, "outcome" => "ok")
                    .increment(1);
            }
            Err(e) => {
                tracing::warn!(error = %e, event_type = label, "lineage emission failed; dropping");
                counter!("faucet_lineage_events_total", "event_type" => label, "outcome" => "err")
                    .increment(1);
                counter!("faucet_lineage_dropped_total", "reason" => "transport_error")
                    .increment(1);
            }
        }
    }

    #[cfg(test)]
    fn build(&self, ev: EventType, ctx: &RunLifecycle) -> RunEvent {
        self.build_with(ev, ctx, true)
    }

    fn build_with(&self, ev: EventType, ctx: &RunLifecycle, running_stats: bool) -> RunEvent {
        let terminal = matches!(ev, EventType::Complete | EventType::Abort | EventType::Fail);

        // Run facets.
        let parent = ctx.parent.as_ref().and_then(|p| {
            let run_id = p.run_id.clone()?;
            Some(ParentRunFacet {
                producer: PRODUCER.into(),
                schema_url: PARENT_RUN_FACET_URL.into(),
                run: ParentRunRef { run_id },
                job: ParentJobRef {
                    namespace: p.namespace.clone(),
                    name: p.name.clone(),
                },
            })
        });
        let error_message = ctx
            .error
            .as_deref()
            .filter(|_| matches!(ev, EventType::Fail | EventType::Abort))
            .map(|e| ErrorMessageRunFacet::new(faucet_core::redact::redact(e)));
        let nominal_time = Some(NominalTimeRunFacet {
            producer: PRODUCER.into(),
            schema_url: NOMINAL_TIME_FACET_URL.into(),
            nominal_start_time: ctx.started_at.to_rfc3339(),
            nominal_end_time: ctx.finished_at.map(|t| t.to_rfc3339()),
        });

        // Job facets.
        let source_code = ctx.source_code.as_ref().map(|src| SourceCodeJobFacet {
            producer: PRODUCER.into(),
            schema_url: SOURCE_CODE_FACET_URL.into(),
            language: "yaml".into(),
            source_code: src.clone(),
        });

        // Input datasets (+ schema on terminal events). Several when a topology
        // sink is fed by a merge or join (#459); `input_schemas` aligns
        // positionally and may be shorter than `inputs`.
        let inputs: Vec<Dataset> = ctx
            .inputs
            .iter()
            .enumerate()
            .map(|(i, r)| {
                let mut ds = Dataset::new(r.namespace.clone(), redact_uri_credentials(&r.name));
                if terminal
                    && self.cfg.include_schema_facet
                    && let Some(Some(s)) = ctx.input_schemas.get(i)
                {
                    ds.facets.schema = Some(schema_facet(s));
                }
                ds
            })
            .collect();

        // Output dataset (+ schema + column lineage on terminal events).
        let mut output = Dataset::new(
            ctx.output.namespace.clone(),
            redact_uri_credentials(&ctx.output.name),
        );
        if terminal
            && self.cfg.include_schema_facet
            && let Some(s) = &ctx.output_schema
        {
            output.facets.schema = Some(schema_facet(s));
        }
        if terminal || (matches!(ev, EventType::Running) && running_stats) {
            output.output_facets.output_statistics = Some(OutputStatisticsFacet::new(ctx.records));
        }
        // Column lineage references a single input's fields, and the derivation
        // models one transform chain — so emit it only when there is exactly one
        // input. A merge/join is opaque to it, and inventing an input to point at
        // would be worse than omitting the facet (the same "never fabricate"
        // rule the opaque-transform list follows).
        if terminal
            && self.cfg.include_column_lineage
            && let Some(cl) = &ctx.column_lineage
            && let [only] = ctx.inputs.as_slice()
        {
            output.facets.column_lineage = Some(column_facet(
                cl,
                &only.namespace,
                &redact_uri_credentials(&only.name),
            ));
        }

        RunEvent {
            event_type: ev,
            // A RUNNING heartbeat is stamped when it is sent; START and the
            // terminal events carry the run's own start / finish times.
            event_time: match ev {
                EventType::Running => chrono::Utc::now(),
                _ => ctx.finished_at.unwrap_or(ctx.started_at),
            }
            .to_rfc3339(),
            run: Run {
                run_id: ctx.run_id.clone(),
                facets: RunFacets {
                    parent,
                    nominal_time,
                    error_message,
                },
            },
            job: Job {
                namespace: ctx.job_namespace.clone(),
                name: ctx.job_name.clone(),
                facets: JobFacets { source_code },
            },
            inputs,
            outputs: vec![output],
            producer: PRODUCER.into(),
            schema_url: OL_SCHEMA_URL.into(),
        }
    }
}

/// A running RUNNING-heartbeat task. Dropping the guard stops the task, so a
/// run whose future is dropped (timeout, cancellation, panic) stops emitting.
#[derive(Debug)]
pub struct HeartbeatGuard(tokio::task::JoinHandle<()>);

impl HeartbeatGuard {
    /// Whether the heartbeat task has stopped.
    pub fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

impl Drop for HeartbeatGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl LineageEmitter {
    /// Emit a RUNNING event every `interval` (skipping the first, immediate
    /// tick) until the returned guard is dropped. `records` is read before each
    /// beat to refresh the record count; a beat for which it returns `None` has
    /// no `outputStatistics` (a count that is not known is not reported as 0).
    pub fn spawn_heartbeat(
        self: &Arc<Self>,
        interval: std::time::Duration,
        mut ctx: RunLifecycle,
        records: impl Fn() -> Option<u64> + Send + 'static,
    ) -> HeartbeatGuard {
        use tracing::Instrument as _;
        let em = Arc::clone(self);
        // A zero interval cannot tick (it panics the task): floor it.
        let interval = interval.max(MIN_HEARTBEAT);
        // The task keeps the run's span and the caller's reference policy,
        // which a bare spawn would drop.
        let beat = async move {
            let mut tick = tokio::time::interval(interval);
            // After a slow send the next beat is a full interval later, so the
            // cadence is never burstier than configured.
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tick.tick().await;
                let known = records();
                if let Some(n) = known {
                    ctx.records = n;
                }
                em.emit_with(EventType::Running, &ctx, known.is_some())
                    .await;
            }
        };
        HeartbeatGuard(tokio::spawn(
            faucet_core::http::inherit_reference_policy(beat).in_current_span(),
        ))
    }

    /// A RUNNING heartbeat that only proves the run is alive: every beat omits
    /// `outputStatistics`. For a run with no live record counter (a topology).
    pub fn spawn_heartbeat_liveness(
        self: &Arc<Self>,
        interval: std::time::Duration,
        ctx: RunLifecycle,
    ) -> HeartbeatGuard {
        self.spawn_heartbeat(interval, ctx, || None)
    }
}

fn schema_facet(s: &InferredSchema) -> SchemaDatasetFacet {
    SchemaDatasetFacet::new(
        s.fields
            .iter()
            .map(|(n, t)| SchemaField {
                name: n.clone(),
                type_: t.clone(),
            })
            .collect(),
    )
}

fn column_facet(cl: &ColumnLineage, in_ns: &str, in_name: &str) -> ColumnLineageDatasetFacet {
    let mut fields = std::collections::BTreeMap::new();
    for (out_field, sources) in &cl.edges {
        if sources.is_empty() {
            continue; // literal field: no upstream edge
        }
        fields.insert(
            out_field.clone(),
            ColumnLineageFieldEntry {
                input_fields: sources
                    .iter()
                    .map(|src| ColumnLineageInputField {
                        namespace: in_ns.to_string(),
                        name: in_name.to_string(),
                        field: src.clone(),
                    })
                    .collect(),
            },
        );
    }
    ColumnLineageDatasetFacet {
        producer: PRODUCER.into(),
        schema_url: COLUMN_LINEAGE_FACET_URL.into(),
        fields,
    }
}

fn event_label(ev: EventType) -> &'static str {
    match ev {
        EventType::Start => "start",
        EventType::Running => "running",
        EventType::Complete => "complete",
        EventType::Abort => "abort",
        EventType::Fail => "fail",
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;
    use crate::config::{EmitOn, LineageConfig, Transport};
    use crate::event::EventType;
    use crate::lifecycle::{DatasetRef, RunLifecycle};
    use chrono::Utc;
    use std::path::PathBuf;

    fn cfg(path: PathBuf) -> LineageConfig {
        LineageConfig {
            kind: Default::default(),
            namespace: "ns".into(),
            transport: Transport::File { path },
            job_name: "j".into(),
            parent_job: None,
            include_column_lineage: false,
            include_schema_facet: false,
            include_source_code_facet: false,
            emit_on: EmitOn::default(),
            sample_records: 100,
            heartbeat_interval: std::time::Duration::from_secs(30),
        }
    }

    fn lifecycle() -> RunLifecycle {
        RunLifecycle {
            job_namespace: "ns".into(),
            job_name: "j".into(),
            run_id: "r1".into(),
            parent: None,
            inputs: vec![DatasetRef {
                namespace: "ns".into(),
                name: "postgres://h/db".into(),
            }],
            output: DatasetRef {
                namespace: "ns".into(),
                name: "bigquery://p.d.t".into(),
            },
            started_at: Utc::now(),
            finished_at: None,
            records: 0,
            error: None,
            input_schemas: Vec::new(),
            output_schema: None,
            column_lineage: None,
            source_code: None,
        }
    }

    #[test]
    fn event_time_spelling_is_frozen() {
        let dir = tempfile::tempdir().unwrap();
        let em = LineageEmitter::new(cfg(dir.path().join("ol.jsonl"))).unwrap();
        let mut ctx = lifecycle();
        for (at, want) in [
            ("2026-11-25T10:00:00Z", "2026-11-25T10:00:00+00:00"),
            ("2026-11-25T10:00:00.5Z", "2026-11-25T10:00:00.500+00:00"),
            (
                "2026-11-25T10:00:00.123456789Z",
                "2026-11-25T10:00:00.123456789+00:00",
            ),
        ] {
            ctx.started_at = chrono::DateTime::parse_from_rfc3339(at).unwrap().to_utc();
            ctx.finished_at = None;
            assert_eq!(em.build(EventType::Start, &ctx).event_time, want, "{at}");
            ctx.finished_at = Some(ctx.started_at);
            assert_eq!(em.build(EventType::Complete, &ctx).event_time, want, "{at}");
        }
    }

    #[test]
    fn running_events_carry_the_send_time_and_facets_their_own_schema() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = cfg(dir.path().join("ol.jsonl"));
        c.include_column_lineage = true;
        c.include_schema_facet = true;
        let em = LineageEmitter::new(c).unwrap();
        let mut ctx = lifecycle();
        ctx.started_at = Utc::now() - chrono::Duration::hours(2);
        let before = Utc::now();
        let running = em.build(EventType::Running, &ctx);
        let at = chrono::DateTime::parse_from_rfc3339(&running.event_time).unwrap();
        assert!(
            at >= before,
            "a heartbeat is stamped when sent, not at run start"
        );
        let start = em.build(EventType::Start, &ctx);
        assert_eq!(start.event_time, ctx.started_at.to_rfc3339());
        let nominal = running.run.facets.nominal_time.unwrap();
        assert_eq!(nominal.schema_url, NOMINAL_TIME_FACET_URL);
        assert_eq!(
            schema_facet(&InferredSchema {
                fields: vec![("a".into(), "string".into())]
            })
            .schema_url,
            SCHEMA_FACET_URL
        );
        let cl = column_facet(
            &ColumnLineage {
                edges: Default::default(),
            },
            "ns",
            "n",
        );
        assert_eq!(cl.schema_url, COLUMN_LINEAGE_FACET_URL);
    }

    #[tokio::test]
    async fn emits_start_to_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ol.jsonl");
        let em = LineageEmitter::new(cfg(path.clone())).unwrap();
        em.emit(EventType::Start, &lifecycle()).await;
        let body = std::fs::read_to_string(&path).unwrap();
        let v: serde_json::Value = serde_json::from_str(body.lines().next().unwrap()).unwrap();
        assert_eq!(v["eventType"], "START");
        assert_eq!(v["inputs"][0]["name"], "postgres://h/db");
    }

    #[tokio::test]
    async fn dataset_names_never_carry_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ol.jsonl");
        let mut c = cfg(path.clone());
        c.include_column_lineage = true;
        let em = LineageEmitter::new(c).unwrap();
        let mut ctx = lifecycle();
        ctx.inputs[0].name = "nats://user:s3cret@broker:4222/orders".into();
        ctx.output.name = "https://h/ingest?token=abc".into();
        ctx.column_lineage = crate::column::derive(&["a".to_string()], &[]);
        ctx.finished_at = Some(Utc::now());
        em.emit(EventType::Complete, &ctx).await;
        let body = std::fs::read_to_string(&path).unwrap();
        assert!(!body.contains("s3cret"), "{body}");
        assert!(!body.contains("abc"), "{body}");
        let v: serde_json::Value = serde_json::from_str(body.lines().next().unwrap()).unwrap();
        assert_eq!(v["inputs"][0]["name"], "nats://broker:4222/orders");
    }

    #[tokio::test]
    async fn respects_emit_on_toggles() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ol.jsonl");
        let mut c = cfg(path.clone());
        c.emit_on.running = false;
        let em = LineageEmitter::new(c).unwrap();
        em.emit(EventType::Running, &lifecycle()).await; // disabled → nothing written
        assert!(!path.exists() || std::fs::read_to_string(&path).unwrap().is_empty());
    }

    #[test]
    fn disabled_event_counts_as_skipped_not_dropped() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        let dir = tempfile::tempdir().unwrap();
        let mut c = cfg(dir.path().join("ol.jsonl"));
        c.emit_on.start = false;
        let em = LineageEmitter::new(c).unwrap();
        let recorder = DebuggingRecorder::new();
        let snap = recorder.snapshotter();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        metrics::with_local_recorder(&recorder, || {
            rt.block_on(em.emit(EventType::Start, &lifecycle()));
            // An enabled event records a histogram beside the counters.
            rt.block_on(em.emit(EventType::Complete, &lifecycle()));
        });
        let counters: Vec<(String, Vec<String>, u64)> = snap
            .snapshot()
            .into_vec()
            .into_iter()
            .filter_map(|(k, _, _, v)| match v {
                DebugValue::Counter(n) => Some((
                    k.key().name().to_string(),
                    k.key().labels().map(|l| l.value().to_string()).collect(),
                    n,
                )),
                _ => None,
            })
            .collect();
        assert!(
            !counters
                .iter()
                .any(|(name, _, _)| name == "faucet_lineage_dropped_total"),
            "{counters:?}"
        );
        assert!(
            counters.iter().any(
                |(name, labels, n)| name == "faucet_lineage_events_skipped_total"
                    && labels == &["start".to_string()]
                    && *n == 1
            ),
            "{counters:?}"
        );
    }

    async fn emitted(
        c: LineageConfig,
        path: &std::path::Path,
        ev: EventType,
        ctx: &RunLifecycle,
    ) -> serde_json::Value {
        LineageEmitter::new(c).unwrap().emit(ev, ctx).await;
        let body = std::fs::read_to_string(path).unwrap();
        serde_json::from_str(body.lines().last().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn a_parent_without_run_id_emits_no_parent_facet() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ol.jsonl");
        let parent = crate::config::ParentJob {
            namespace: "airflow".into(),
            name: "dag".into(),
            run_id: None,
        };
        let mut c = cfg(path.clone());
        c.parent_job = Some(parent.clone());
        let mut ctx = lifecycle();
        ctx.parent = Some(parent.clone());
        let v = emitted(c.clone(), &path, EventType::Start, &ctx).await;
        assert!(v["run"]["facets"].get("parent").is_none(), "{v}");

        let mut with_id = parent;
        with_id.run_id = Some("p-1".into());
        ctx.parent = Some(with_id);
        let v = emitted(c, &path, EventType::Start, &ctx).await;
        assert_eq!(v["run"]["facets"]["parent"]["run"]["runId"], "p-1");
    }

    #[tokio::test]
    async fn failure_and_volume_reach_the_events() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ol.jsonl");
        let mut ctx = lifecycle();
        ctx.records = 42;
        ctx.error = Some("sink refused the page".into());
        ctx.finished_at = Some(Utc::now());

        let v = emitted(cfg(path.clone()), &path, EventType::Fail, &ctx).await;
        let facet = &v["run"]["facets"]["errorMessage"];
        assert_eq!(facet["message"], "sink refused the page");
        assert_eq!(facet["programmingLanguage"], "rust");
        assert_eq!(
            v["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"],
            42
        );

        ctx.error = None;
        let v = emitted(cfg(path.clone()), &path, EventType::Complete, &ctx).await;
        assert!(v["run"]["facets"].get("errorMessage").is_none(), "{v}");
        assert_eq!(
            v["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"],
            42
        );

        let mut running = cfg(path.clone());
        running.emit_on.running = true;
        let v = emitted(running, &path, EventType::Running, &ctx).await;
        assert_eq!(
            v["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"],
            42
        );
        let v = emitted(cfg(path.clone()), &path, EventType::Start, &ctx).await;
        assert!(v["outputs"][0].get("outputFacets").is_none(), "{v}");
    }

    #[tokio::test]
    async fn dropping_the_heartbeat_guard_stops_the_beats() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ol.jsonl");
        let mut c = cfg(path.clone());
        c.emit_on.running = true;
        let em = LineageEmitter::new(c).unwrap();
        let guard = em.spawn_heartbeat(std::time::Duration::from_millis(10), lifecycle(), || {
            Some(7)
        });
        let lines = |p: &std::path::Path| {
            std::fs::read_to_string(p)
                .map(|b| b.lines().count())
                .unwrap_or(0)
        };
        for _ in 0..200 {
            if lines(&path) >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let body = std::fs::read_to_string(&path).unwrap();
        let v: serde_json::Value = serde_json::from_str(body.lines().next().unwrap()).unwrap();
        assert_eq!(v["eventType"], "RUNNING");
        assert_eq!(
            v["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"],
            7
        );

        drop(guard);
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let after_drop = lines(&path);
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        assert_eq!(lines(&path), after_drop, "beats continued after drop");
    }

    #[tokio::test]
    async fn transport_error_never_panics() {
        // File transport pointed at an un-creatable path (parent is a file).
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, "x").unwrap();
        let path = blocker.join("ol.jsonl"); // parent is a regular file → mkdir fails
        let em = LineageEmitter::new(cfg(path)).unwrap();
        em.emit(EventType::Start, &lifecycle()).await; // must not panic / must return
    }

    // ── #1168 R308, R309 ─────────────────────────────────────────────────

    /// A transport that records the key of every event it is sent.
    #[derive(Default)]
    struct Recording {
        keyed: std::sync::Mutex<Vec<(String, serde_json::Value)>>,
        unkeyed: std::sync::Mutex<Vec<serde_json::Value>>,
    }

    #[async_trait::async_trait]
    impl TransportTrait for Recording {
        async fn send(&self, event_json: Vec<u8>) -> Result<(), FaucetError> {
            self.unkeyed
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&event_json).unwrap());
            Ok(())
        }
        async fn send_keyed(&self, key: &str, event_json: Vec<u8>) -> Result<(), FaucetError> {
            self.keyed.lock().unwrap().push((
                key.to_string(),
                serde_json::from_slice(&event_json).unwrap(),
            ));
            Ok(())
        }
    }

    /// A transport that implements only `send`.
    #[derive(Default)]
    struct SendOnly(std::sync::Mutex<usize>);

    #[async_trait::async_trait]
    impl TransportTrait for SendOnly {
        async fn send(&self, _event_json: Vec<u8>) -> Result<(), FaucetError> {
            *self.0.lock().unwrap() += 1;
            Ok(())
        }
    }

    fn emitter_over(t: Arc<dyn TransportTrait>) -> LineageEmitter {
        let mut c = cfg(PathBuf::from("unused"));
        c.emit_on.running = true;
        LineageEmitter {
            cfg: c,
            transport: t,
        }
    }

    #[tokio::test]
    async fn every_event_of_a_run_is_sent_keyed_by_the_run_id() {
        let rec = Arc::new(Recording::default());
        let em = emitter_over(rec.clone());
        let ctx = lifecycle();
        for ev in [EventType::Start, EventType::Running, EventType::Complete] {
            em.emit(ev, &ctx).await;
        }
        let keyed = rec.keyed.lock().unwrap();
        assert_eq!(keyed.len(), 3);
        assert!(keyed.iter().all(|(k, _)| k == "r1"), "{keyed:?}");
        assert!(rec.unkeyed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_transport_implementing_only_send_still_receives_events() {
        let t = Arc::new(SendOnly::default());
        let em = emitter_over(t.clone());
        em.emit(EventType::Start, &lifecycle()).await;
        assert_eq!(*t.0.lock().unwrap(), 1);
    }

    #[test]
    fn a_running_event_with_an_unknown_count_has_no_statistics() {
        let dir = tempfile::tempdir().unwrap();
        let em = LineageEmitter::new(cfg(dir.path().join("ol.jsonl"))).unwrap();
        let ctx = lifecycle();
        let unknown = serde_json::to_value(em.build_with(EventType::Running, &ctx, false)).unwrap();
        assert!(
            unknown["outputs"][0].get("outputFacets").is_none(),
            "{unknown}"
        );
        let known = serde_json::to_value(em.build_with(EventType::Running, &ctx, true)).unwrap();
        assert_eq!(
            known["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"],
            0
        );
        // A terminal event always reports its count.
        let done = serde_json::to_value(em.build_with(EventType::Complete, &ctx, false)).unwrap();
        assert!(done["outputs"][0]["outputFacets"]["outputStatistics"].is_object());
    }

    #[tokio::test]
    async fn the_liveness_heartbeat_beats_without_statistics() {
        let rec = Arc::new(Recording::default());
        let em = Arc::new(emitter_over(rec.clone()));
        let guard = em.spawn_heartbeat_liveness(std::time::Duration::from_millis(10), lifecycle());
        for _ in 0..200 {
            if rec.keyed.lock().unwrap().len() >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        drop(guard);
        let keyed = rec.keyed.lock().unwrap();
        assert!(keyed.len() >= 2, "{keyed:?}");
        for (key, ev) in keyed.iter() {
            assert_eq!(key, "r1");
            assert_eq!(ev["eventType"], "RUNNING");
            assert!(ev["outputs"][0].get("outputFacets").is_none(), "{ev}");
        }
    }

    #[tokio::test]
    async fn a_heartbeat_whose_counter_has_nothing_reports_no_statistics() {
        let rec = Arc::new(Recording::default());
        let em = Arc::new(emitter_over(rec.clone()));
        let guard = em.spawn_heartbeat(std::time::Duration::from_millis(10), lifecycle(), || None);
        for _ in 0..200 {
            if !rec.keyed.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        drop(guard);
        let keyed = rec.keyed.lock().unwrap();
        assert!(keyed[0].1["outputs"][0].get("outputFacets").is_none());
    }
}
