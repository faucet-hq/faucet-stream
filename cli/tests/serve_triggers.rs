//! Integration tests for event-driven triggers (#196). Drive the serve runner
//! in-process against an in-memory history backend.
#![cfg(all(feature = "triggers", feature = "source-csv", feature = "sink-jsonl"))]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use std::sync::Arc;
use std::time::Duration;

use faucet_cli::serve::config::{AuthMode, HistoryBackendSpec, ServeConfig};
use faucet_cli::serve::history::memory::MemoryHistory;
use faucet_cli::serve::history::{ListFilter, RunHistory, RunStatus};
use faucet_cli::serve::logs::LogHub;
use faucet_cli::serve::state::ServerState;
use faucet_cli::serve::triggers::compiled::CompiledTriggers;
use faucet_cli::serve::triggers::health::TriggersHandle;
use tokio_util::sync::CancellationToken;

fn test_config() -> ServeConfig {
    ServeConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        log_format: Default::default(),
        auth: AuthMode::None,
        max_concurrent_runs: 4,
        max_queued_runs: 16,
        max_run_concurrency: 1024,
        run_log_level: None,
        http: Default::default(),
        callback_limits: Default::default(),
        refuse_trigger_loops: false,
        default_config_path: None,
        history: HistoryBackendSpec::Memory,
        cors_origins: vec![],
        body_limit_bytes: 1_048_576,
        shutdown_grace: Duration::from_secs(5),
        shutdown_inline_grace: Duration::from_secs(30),
        retain_terminal_runs: Duration::from_secs(60),
        idempotency_retention: Duration::from_secs(60),
        log_retention: Duration::from_secs(0),
        log_max_lines_per_run: 100_000,
        log_buffer: Default::default(),
        local_output_retention_days: 7,
        local_output_in_flight_grace: Duration::from_secs(60),
        preview: faucet_cli::serve::preview::PreviewConfig::default(),
        lease_ttl: Duration::from_secs(30),
        metrics_idle_timeout: None,
        probe_timeout: Duration::from_secs(10),
        env_file: None,
        no_env_file: false,
        log_level: "warn".into(),
        ui_enabled: false,
        cluster: faucet_cli::serve::cluster::ClusterConfig::disabled(),
        triggers_path: None,
        schedules: Default::default(),
        feeds: Default::default(),
        templates_sync_path: None,
        policy_path: None,
        policy_store: Default::default(),
        otel: None,
        callback_allow_hosts: Vec::new(),
        request_guard: Default::default(),
        require_approval: Vec::new(),
        approval_expiry: std::time::Duration::from_secs(86_400),
        vault: None,
        connect_providers_path: None,
        allow_subprocess_connectors: false,
        grafana_url: None,
        references: Default::default(),
    }
}

/// A trivial pipeline (CSV from a temp file → jsonl to a temp file) embedded
/// inline so the webhook test needs no external services. `append: true` so
/// multiple concurrent runs that write to the same path don't conflict.
fn inline_pipeline(csv_path: &str, out_path: &str) -> serde_json::Value {
    serde_json::json!({
        "version": 1,
        "pipeline": {
            "source": { "type": "csv", "config": { "path": csv_path } },
            "sink": { "type": "jsonl", "config": { "path": out_path, "append": true } }
        }
    })
}

fn build_state(triggers: &CompiledTriggers) -> ServerState {
    let history = Arc::new(MemoryHistory::new(Duration::from_secs(60))) as Arc<dyn RunHistory>;
    let handle = TriggersHandle::from_compiled(&triggers.triggers);
    ServerState::new(
        &test_config(),
        None,
        CancellationToken::new(),
        history,
        LogHub::new(),
        None,
        handle,
    )
}

/// Poll `list` until at least `want` terminal runs are present, then return.
async fn wait_for_runs(state: &ServerState, want: usize) {
    for _ in 0..200 {
        let page = state
            .history()
            .list(&ListFilter {
                limit: 1_000,
                ..Default::default()
            })
            .await
            .unwrap();
        let terminal = page
            .runs
            .iter()
            .filter(|r| {
                matches!(
                    r.status,
                    RunStatus::Completed | RunStatus::Failed | RunStatus::Cancelled
                )
            })
            .count();
        if terminal >= want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let page = state
        .history()
        .list(&ListFilter {
            limit: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
    let statuses: Vec<_> = page
        .runs
        .iter()
        .map(|r| format!("{}:{}", r.run_id, r.status.as_str()))
        .collect();
    panic!(
        "timed out waiting for {want} terminal run(s); have {} total: {statuses:?}",
        page.runs.len()
    );
}

#[tokio::test]
async fn webhook_trigger_enqueues_exactly_one_run() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a,b\n1,2\n").unwrap();
    let out = dir.path().join("out.jsonl");

    let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: hook\n    type: webhook\n    dedupe_header: Idempotency-Key\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);

    // Fire via the enqueue path directly.
    let event = faucet_cli::serve::triggers::context::TriggerEvent::Webhook {
        method: "POST".into(),
        body: "{}".into(),
        headers: Default::default(),
        query: Default::default(),
        idem: "evt-1".into(),
    };
    let now = chrono::Utc::now().to_rfc3339();
    let outcome =
        faucet_cli::serve::triggers::enqueue::fire(&state, &compiled.triggers[0], event, &now)
            .await;
    assert!(
        matches!(
            outcome,
            faucet_cli::serve::triggers::enqueue::FireOutcome::Enqueued(_)
        ),
        "expected Enqueued, got {outcome:?}"
    );

    // Wait for the run to finish, then assert exactly one terminal run exists.
    wait_for_runs(&state, 1).await;
    let page = state
        .history()
        .list(&ListFilter {
            limit: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        page.runs.len(),
        1,
        "expected exactly 1 run, got {}",
        page.runs.len()
    );

    // A second fire with the SAME idempotency key must NOT create a second run.
    let event2 = faucet_cli::serve::triggers::context::TriggerEvent::Webhook {
        method: "POST".into(),
        body: "{}".into(),
        headers: Default::default(),
        query: Default::default(),
        idem: "evt-1".into(),
    };
    let _ = faucet_cli::serve::triggers::enqueue::fire(&state, &compiled.triggers[0], event2, &now)
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let page2 = state
        .history()
        .list(&ListFilter {
            limit: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        page2.runs.len(),
        1,
        "idempotency must dedupe the replay — got {} runs",
        page2.runs.len()
    );

    // The same event id delivered to a second webhook trigger runs that
    // trigger's pipeline too: keys are namespaced by trigger (#789 SERVE-37).
    let out2 = dir.path().join("out2.jsonl");
    let inline2 = inline_pipeline(csv.to_str().unwrap(), out2.to_str().unwrap());
    let file2: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: hook2\n    type: webhook\n    dedupe_header: Idempotency-Key\n    config: {}\n",
        serde_json::to_string(&inline2).unwrap()
    ))
    .unwrap();
    let compiled2 = CompiledTriggers::compile(file2).unwrap();
    let event3 = faucet_cli::serve::triggers::context::TriggerEvent::Webhook {
        method: "POST".into(),
        body: "{}".into(),
        headers: Default::default(),
        query: Default::default(),
        idem: "evt-1".into(),
    };
    let outcome =
        faucet_cli::serve::triggers::enqueue::fire(&state, &compiled2.triggers[0], event3, &now)
            .await;
    assert!(
        matches!(
            outcome,
            faucet_cli::serve::triggers::enqueue::FireOutcome::Enqueued(_)
        ),
        "expected Enqueued, got {outcome:?}"
    );
    wait_for_runs(&state, 2).await;
    assert!(out2.exists(), "the second trigger's pipeline ran");
}

fn webhook_event(query: &[(&str, &str)]) -> faucet_cli::serve::triggers::context::TriggerEvent {
    faucet_cli::serve::triggers::context::TriggerEvent::Webhook {
        method: "POST".into(),
        body: "{\"dataset\":\"orders\"}".into(),
        headers: Default::default(),
        query: query
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        idem: "cookbook-1".into(),
    }
}

/// SERVE-09: the cookbook's trigger configs — tokens inside quoted scalars and
/// embedded in longer strings — substitute to the raw value.
#[tokio::test]
async fn cookbook_trigger_configs_substitute_into_quoted_and_embedded_scalars() {
    use faucet_cli::serve::triggers::context::TriggerEvent;
    use faucet_cli::serve::triggers::enqueue::resolve_config_text;
    use faucet_cli::serve::triggers::spec::PipelineRef;

    let dir = tempfile::tempdir().unwrap();
    let s3_load = dir.path().join("s3_load.yaml");
    std::fs::write(
        &s3_load,
        r#"version: 1
name: s3-load
pipeline:
  source:
    type: s3
    config:
      bucket: "${trigger.bucket}"
      prefix: "${trigger.object_key}"   # exact key → single-object read
      region: us-east-1
      file_format: json_lines
  sink:
    type: postgres
    config:
      connection_url: "${env:PG_URL}"
      table_name: events_raw
      column_mapping: { jsonb: { column: payload } }
"#,
    )
    .unwrap();
    let object = TriggerEvent::Object {
        bucket: "my-bucket".into(),
        key: "incoming/2026/10/06/data:part-1.jsonl".into(),
        size: 10,
        last_modified: "2026-10-06T00:00:00Z".into(),
        etag: None,
        key_v: 1,
    };
    let text = resolve_config_text(
        &PipelineRef::Path(s3_load.display().to_string()),
        &object,
        "load-dropped-files",
        "2026-10-06T00:00:01Z",
    )
    .await
    .unwrap();
    let v: serde_json::Value = faucet_cli::yaml::from_str(&text).unwrap();
    assert_eq!(v["pipeline"]["source"]["config"]["bucket"], "my-bucket");
    assert_eq!(
        v["pipeline"]["source"]["config"]["prefix"],
        "incoming/2026/10/06/data:part-1.jsonl"
    );
    assert_eq!(
        v["pipeline"]["sink"]["config"]["connection_url"], "${env:PG_URL}",
        "other directives are left for the loader"
    );

    let sync = dir.path().join("sync.yaml");
    std::fs::write(
        &sync,
        r#"# pipeline that uses the request body as a REST source filter
pipeline:
  source:
    type: rest
    config:
      url: "https://api.example.com/orders?dataset=${trigger.query.dataset}"
      auth: { type: bearer, config: { token: "${env:API_TOKEN}" } }
  sink:
    type: file
    config:
      path: "./out/${trigger.fired_at}.jsonl"
"#,
    )
    .unwrap();
    let text = resolve_config_text(
        &PipelineRef::Path(sync.display().to_string()),
        &webhook_event(&[("dataset", "orders")]),
        "sync-hook",
        "2026-10-06T00:00:01Z",
    )
    .await
    .unwrap();
    let v: serde_json::Value = faucet_cli::yaml::from_str(&text).unwrap();
    assert_eq!(
        v["pipeline"]["source"]["config"]["url"],
        "https://api.example.com/orders?dataset=orders"
    );
    assert_eq!(
        v["pipeline"]["sink"]["config"]["path"],
        "./out/2026-10-06T00:00:01Z.jsonl"
    );
}

/// SERVE-09 end to end: a webhook fire whose pipeline uses quoted and embedded
/// `${trigger.*}` tokens runs and writes where the tokens say.
#[tokio::test]
async fn a_webhook_fire_with_quoted_and_embedded_tokens_runs() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("in.csv"), "a,b\n1,2\n").unwrap();
    let pipeline = dir.path().join("sync.yaml");
    std::fs::write(
        &pipeline,
        "version: 1\nname: sync\npipeline:\n  source:\n    type: csv\n    config:\n      path: \"${trigger.query.dir}/in.csv\"\n  sink:\n    type: jsonl\n    config:\n      path: ${trigger.query.dir}/out-${trigger.query.dataset}.jsonl\n",
    )
    .unwrap();
    let file: faucet_cli::serve::triggers::spec::TriggersFile =
        faucet_cli::yaml::from_str(&format!(
            "version: 1\ntriggers:\n  - name: sync-hook\n    type: webhook\n    config: {}\n",
            pipeline.display()
        ))
        .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let event = webhook_event(&[("dir", dir.path().to_str().unwrap()), ("dataset", "orders")]);
    let now = chrono::Utc::now().to_rfc3339();
    let outcome =
        faucet_cli::serve::triggers::enqueue::fire(&state, &compiled.triggers[0], event, &now)
            .await;
    assert!(
        matches!(
            outcome,
            faucet_cli::serve::triggers::enqueue::FireOutcome::Enqueued(_)
        ),
        "expected Enqueued, got {outcome:?}"
    );
    wait_for_runs(&state, 1).await;
    let written = std::fs::read_to_string(dir.path().join("out-orders.jsonl")).unwrap();
    assert_eq!(written.lines().count(), 1, "{written}");
}

/// The object_arrival cursor survives a restart: an object that arrived
/// while the server was down is still fired (`start_at: now` applies to the
/// first start only), and an object already fired is not fired again.
#[cfg(feature = "triggers-object-store")]
#[tokio::test]
async fn object_arrival_cursor_survives_a_restart() {
    use faucet_cli::serve::triggers::object_arrival::ObjectArrivalWatcher;
    use faucet_cli::serve::triggers::spec::{ArrivalMode, StartAt};
    use faucet_cli::serve::triggers::watcher::Watcher;
    use object_store::memory::InMemory;
    use object_store::path::Path as OPath;
    use object_store::{ObjectStore, ObjectStoreExt};

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drop\n    type: object_arrival\n    store: {{ type: s3, bucket: b }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let watcher = |now| {
        ObjectArrivalWatcher::new(
            Arc::new(compiled.triggers[0].clone()),
            store.clone(),
            "b".into(),
            None,
            ArrivalMode::PerObject,
            Duration::from_secs(30),
            StartAt::Now,
            now,
        )
    };

    let mut first = watcher(chrono::Utc::now() - chrono::Duration::seconds(60));
    assert!(!first.poll(&state).await.unwrap(), "nothing there yet");
    drop(first);
    // Lands while no watcher runs; the next start's clock is past it.
    store
        .put(&OPath::from("incoming/a.json"), b"{}".to_vec().into())
        .await
        .unwrap();
    let mut second = watcher(chrono::Utc::now() + chrono::Duration::seconds(60));
    assert!(
        second.poll(&state).await.unwrap(),
        "an object that arrived while down is fired"
    );
    wait_for_runs(&state, 1).await;
    drop(second);
    let mut third = watcher(chrono::Utc::now() + chrono::Duration::seconds(120));
    assert!(
        !third.poll(&state).await.unwrap(),
        "a fired object is not fired again"
    );
}

/// #1168 CORE-R22 / CORE-R21: a backlog larger than `max_objects_per_poll`
/// fires over successive polls, oldest first and never more than the cap at a
/// time, and every object fires once (distinct keys by ETag).
#[cfg(feature = "triggers-object-store")]
#[tokio::test]
async fn object_arrival_drains_a_backlog_in_bounded_polls() {
    use faucet_cli::serve::triggers::object_arrival::ObjectArrivalWatcher;
    use faucet_cli::serve::triggers::spec::{ArrivalMode, StartAt};
    use faucet_cli::serve::triggers::watcher::Watcher;
    use object_store::memory::InMemory;
    use object_store::path::Path as OPath;
    use object_store::{ObjectStore, ObjectStoreExt};

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drop\n    type: object_arrival\n    max_objects_per_poll: 2\n    store: {{ type: s3, bucket: b }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for i in 0..5 {
        store
            .put(
                &OPath::from(format!("incoming/{i}.json")),
                format!("{{\"n\":{i}}}").into_bytes().into(),
            )
            .await
            .unwrap();
    }
    let mut w = ObjectArrivalWatcher::new(
        Arc::new(compiled.triggers[0].clone()),
        store.clone(),
        "b".into(),
        None,
        ArrivalMode::PerObject,
        Duration::from_secs(30),
        StartAt::Beginning,
        chrono::Utc::now(),
    )
    .with_max_objects(Some(2));
    for expected in [2usize, 4, 5] {
        assert!(
            w.poll(&state).await.unwrap(),
            "a poll fires the next objects"
        );
        wait_for_runs(&state, expected).await;
    }
    assert!(!w.poll(&state).await.unwrap(), "the backlog is drained");
    let page = state
        .history()
        .list(&ListFilter {
            limit: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.runs.len(), 5, "each object fired exactly once");
}

/// An object store whose listing yields one entry per `delay`, or never
/// yields at all (`stall`): a large prefix vs. a hung request.
#[cfg(feature = "triggers-object-store")]
#[derive(Debug)]
struct Paced {
    inner: object_store::memory::InMemory,
    delay: Duration,
    stall: bool,
}

#[cfg(feature = "triggers-object-store")]
impl std::fmt::Display for Paced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Paced")
    }
}

#[cfg(feature = "triggers-object-store")]
#[async_trait::async_trait]
impl object_store::ObjectStore for Paced {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        use futures::StreamExt;
        if self.stall {
            return futures::stream::pending().boxed();
        }
        let delay = self.delay;
        self.inner
            .list(prefix)
            .then(move |item| async move {
                tokio::time::sleep(delay).await;
                item
            })
            .boxed()
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A listing that keeps progressing is never cut off however long it takes
/// in total; a listing whose next page never arrives fails the poll.
#[cfg(feature = "triggers-object-store")]
#[tokio::test]
async fn object_arrival_bounds_each_listing_page_not_the_whole_poll() {
    use faucet_cli::serve::triggers::object_arrival::ObjectArrivalWatcher;
    use faucet_cli::serve::triggers::spec::{ArrivalMode, StartAt};
    use faucet_cli::serve::triggers::watcher::{Watcher, poll_bounded};
    use object_store::path::Path as OPath;
    use object_store::{ObjectStore, ObjectStoreExt};

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drop\n    type: object_arrival\n    mode: batch\n    store: {{ type: s3, bucket: b }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let inner = object_store::memory::InMemory::new();
    for i in 0..4 {
        inner
            .put(
                &OPath::from(format!("incoming/{i}.json")),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
    }
    let watcher = |store: Arc<dyn ObjectStore>| {
        ObjectArrivalWatcher::new(
            Arc::new(compiled.triggers[0].clone()),
            store,
            "b".into(),
            None,
            ArrivalMode::Batch,
            Duration::from_secs(1),
            StartAt::Beginning,
            chrono::Utc::now(),
        )
        .with_page_timeout(Duration::from_millis(600))
    };
    let shutdown = CancellationToken::new();

    let slow: Arc<dyn ObjectStore> = Arc::new(Paced {
        inner,
        delay: Duration::from_millis(250),
        stall: false,
    });
    let mut w = watcher(slow);
    assert_eq!(w.poll_timeout(), None, "no whole-poll limit by default");
    let started = std::time::Instant::now();
    let fired = {
        let limit = w.poll_timeout();
        poll_bounded(&mut w, &state, limit, &shutdown)
    }
    .await
    .expect("not shut down")
    .expect("a listing that keeps progressing is not cut off");
    assert!(fired);
    assert!(
        started.elapsed() > Duration::from_millis(600),
        "the listing took longer than one page's limit in total"
    );

    let hung: Arc<dyn ObjectStore> = Arc::new(Paced {
        inner: object_store::memory::InMemory::new(),
        delay: Duration::ZERO,
        stall: true,
    });
    let mut w = watcher(hung);
    let err = {
        let limit = w.poll_timeout();
        poll_bounded(&mut w, &state, limit, &shutdown)
    }
    .await
    .expect("not shut down")
    .unwrap_err();
    assert!(
        err.message.contains("no response from the store within"),
        "{err}"
    );

    let mut w = watcher(Arc::new(object_store::memory::InMemory::new()))
        .with_poll_timeout(Some(Duration::from_secs(5)));
    assert_eq!(w.poll_timeout(), Some(Duration::from_secs(5)));
    assert!(
        !{
            let limit = w.poll_timeout();
            poll_bounded(&mut w, &state, limit, &shutdown)
        }
        .await
        .unwrap()
        .unwrap()
    );
}

#[cfg(feature = "triggers-object-store")]
#[tokio::test]
async fn object_arrival_enqueues_one_run_per_object_and_dedupes() {
    use faucet_cli::serve::triggers::object_arrival::{Cursor, ListedObject, ObjectArrivalWatcher};
    use faucet_cli::serve::triggers::watcher::Watcher;
    use object_store::memory::InMemory;
    use object_store::path::Path as OPath;
    use object_store::{ObjectStore, ObjectStoreExt};

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    // Inline pipeline: the run just needs to complete; we don't use
    // ${trigger.object_key} here — we're testing enqueue count not data flow.
    let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());

    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drop\n    type: object_arrival\n    store: {{ type: s3, bucket: b }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);

    // InMemory object store with one object.
    let store = InMemory::new();
    store
        .put(&OPath::from("incoming/a.json"), b"{}".to_vec().into())
        .await
        .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(store);

    let mut watcher = ObjectArrivalWatcher::new(
        Arc::new(compiled.triggers[0].clone()),
        store.clone(),
        "b".into(),
        None,
        faucet_cli::serve::triggers::spec::ArrivalMode::PerObject,
        Duration::from_secs(30),
        faucet_cli::serve::triggers::spec::StartAt::Beginning,
        chrono::Utc::now(),
    );

    // One poll → exactly one run enqueued.
    let fired = watcher.poll(&state).await.unwrap();
    assert!(fired, "expected first poll to fire");
    wait_for_runs(&state, 1).await;
    let page = state
        .history()
        .list(&ListFilter {
            limit: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.runs.len(), 1, "expected 1 run after first poll");

    // Second poll with same object → cursor committed → no new run.
    let fired2 = watcher.poll(&state).await.unwrap();
    assert!(
        !fired2,
        "expected second poll to be idle (cursor committed)"
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    let page2 = state
        .history()
        .list(&ListFilter {
            limit: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        page2.runs.len(),
        1,
        "cursor dedup must prevent a second run"
    );

    // Ensure these public types are reachable (exercises re-exports).
    let _ = (
        Cursor::starting_beginning(),
        ListedObject {
            key: "x".into(),
            last_modified: chrono::Utc::now(),
            size: 0,
            etag: None,
        },
    );
}

// Compiled only with a queue backend: without one the test is absent, not
// reported green with nothing run.
#[cfg(any(feature = "triggers-redis", feature = "triggers-kafka"))]
/// A queue_depth watcher spawned from the triggers file builds its probe
/// with a budget inside the poll limit (#1168 R427), and a broker it cannot
/// reach is recorded as a poll error rather than hanging the watcher.
#[cfg(feature = "triggers-redis")]
#[tokio::test]
async fn a_spawned_queue_depth_watcher_records_an_unreachable_broker() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drain\n    type: queue_depth\n    threshold: 5\n    poll_interval_secs: 1\n    poll_timeout_secs: 2\n    queue: {{ type: redis, url: \"redis://127.0.0.1:1\", key: jobs }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let shutdown = CancellationToken::new();
    let handles =
        faucet_cli::serve::triggers::spawn_watchers(state.clone(), &compiled, shutdown.clone());
    assert_eq!(handles.len(), 1, "one watcher per queue_depth trigger");
    let mut recorded = None;
    for _ in 0..100 {
        recorded = state
            .triggers()
            .snapshot()
            .into_iter()
            .find_map(|h| h.last_error);
        if recorded.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    shutdown.cancel();
    for h in handles {
        let _ = tokio::time::timeout(Duration::from_secs(5), h).await;
    }
    let err = recorded.expect("the first poll records the unreachable broker");
    assert!(!err.is_empty());
}

#[tokio::test]
async fn queue_depth_fires_once_on_rising_edge() {
    {
        use async_trait::async_trait;
        use faucet_cli::serve::triggers::queue_depth::{DepthProbe, QueueDepthWatcher};
        use faucet_cli::serve::triggers::watcher::Watcher;
        use std::sync::atomic::{AtomicU64, Ordering};

        struct FakeProbe {
            readings: Arc<Vec<u64>>,
            idx: Arc<AtomicU64>,
        }

        #[async_trait]
        impl DepthProbe for FakeProbe {
            async fn depth(&self) -> Result<u64, String> {
                let i = self.idx.fetch_add(1, Ordering::SeqCst) as usize;
                Ok(*self.readings.get(i).unwrap_or(&0))
            }
            fn queue_label(&self) -> String {
                "jobs".into()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("in.csv");
        std::fs::write(&csv, "a\n1\n").unwrap();
        let out = dir.path().join("out.jsonl");
        let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
        let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
            "version: 1\ntriggers:\n  - name: drain\n    type: queue_depth\n    threshold: 5\n    queue: {{ type: redis, url: \"redis://x\", key: jobs }}\n    config: {}\n",
            serde_json::to_string(&inline).unwrap()
        ))
        .unwrap();
        let compiled = CompiledTriggers::compile(file).unwrap();
        let state = build_state(&compiled);

        let probe = FakeProbe {
            readings: Arc::new(vec![0, 9, 9, 0, 7]),
            idx: Arc::new(AtomicU64::new(0)),
        };
        let w = QueueDepthWatcher::new(
            Arc::new(compiled.triggers[0].clone()),
            Box::new(probe),
            5,
            Duration::from_secs(30),
        );
        assert_eq!(
            w.poll_timeout(),
            Some(Duration::from_secs(60)),
            "default: max(poll interval, 60s)"
        );
        let mut w = w.with_poll_timeout(Some(Duration::from_secs(90)));
        assert_eq!(w.poll_timeout(), Some(Duration::from_secs(90)));

        assert!(!w.poll(&state).await.unwrap(), "depth 0: no fire");
        assert!(w.poll(&state).await.unwrap(), "depth 9: rising edge fires");
        assert!(!w.poll(&state).await.unwrap(), "depth 9 again: suppressed");
        assert!(!w.poll(&state).await.unwrap(), "depth 0: re-arm, no fire");
        assert!(
            w.poll(&state).await.unwrap(),
            "depth 7: second rising edge fires"
        );

        wait_for_runs(&state, 2).await;
        let page = state
            .history()
            .list(&ListFilter {
                limit: 1_000,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            page.runs.len(),
            2,
            "expected 2 runs (one per rising edge), got {}",
            page.runs.len()
        );
    }
}

/// #1168 CORE-R19: a crossing that was submitted is settled in the shared
/// edge, so a restarted watcher (a new instance over the same history) with
/// the queue still above the threshold does not fire it again, and the next
/// real crossing still fires.
#[cfg(any(feature = "triggers-redis", feature = "triggers-kafka"))]
#[tokio::test]
async fn a_submitted_crossing_is_not_fired_again_after_a_restart() {
    use async_trait::async_trait;
    use faucet_cli::serve::triggers::queue_depth::{DepthProbe, QueueDepthWatcher};
    use faucet_cli::serve::triggers::watcher::Watcher;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct Scripted(Arc<AtomicU64>, Vec<u64>);
    #[async_trait]
    impl DepthProbe for Scripted {
        async fn depth(&self) -> Result<u64, String> {
            let i = self.0.fetch_add(1, Ordering::SeqCst) as usize;
            Ok(*self.1.get(i).unwrap_or(&self.1[self.1.len() - 1]))
        }
        fn queue_label(&self) -> String {
            "jobs".into()
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drain\n    type: queue_depth\n    threshold: 5\n    queue: {{ type: redis, url: \"redis://x\", key: jobs }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let watcher = |readings: Vec<u64>| {
        QueueDepthWatcher::new(
            Arc::new(compiled.triggers[0].clone()),
            Box::new(Scripted(Arc::new(AtomicU64::new(0)), readings)),
            5,
            Duration::from_secs(30),
        )
    };
    let mut first = watcher(vec![9]);
    assert!(first.poll(&state).await.unwrap(), "the crossing fires");
    assert_eq!(
        state.history().trigger_edge_pending("drain").await.unwrap(),
        None,
        "the crossing is settled in the shared edge"
    );
    // A restart: a new watcher over the same history, queue still deep.
    let mut restarted = watcher(vec![9, 9, 0, 9]);
    assert!(!restarted.poll(&state).await.unwrap(), "no second fire");
    assert!(!restarted.poll(&state).await.unwrap());
    assert!(!restarted.poll(&state).await.unwrap(), "drained: re-arm");
    assert!(
        restarted.poll(&state).await.unwrap(),
        "the next real crossing fires"
    );
    wait_for_runs(&state, 2).await;
    let page = state
        .history()
        .list(&ListFilter {
            limit: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.runs.len(), 2, "one run per crossing, not per watcher");
}

/// A queue_depth fire whose config cannot be built (here an unknown trigger
/// token) runs nothing and reports a poll error, so the watcher backs off
/// instead of reporting healthy.
#[cfg(any(feature = "triggers-redis", feature = "triggers-kafka"))]
#[tokio::test]
async fn queue_depth_fire_that_cannot_start_is_a_poll_error() {
    use async_trait::async_trait;
    use faucet_cli::serve::triggers::queue_depth::{DepthProbe, QueueDepthWatcher};
    use faucet_cli::serve::triggers::watcher::Watcher;

    struct Deep;
    #[async_trait]
    impl DepthProbe for Deep {
        async fn depth(&self) -> Result<u64, String> {
            Ok(9)
        }
        fn queue_label(&self) -> String {
            "jobs".into()
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let mut inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    inline["name"] = serde_json::json!("drain ${trigger.no_such_token}");
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drain\n    type: queue_depth\n    threshold: 5\n    queue: {{ type: redis, url: \"redis://x\", key: jobs }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let mut w = QueueDepthWatcher::new(
        Arc::new(compiled.triggers[0].clone()),
        Box::new(Deep),
        5,
        Duration::from_secs(30),
    );
    let err = w.poll(&state).await.unwrap_err();
    assert!(
        format!("{err:?}").contains("queue_depth run cannot start"),
        "{err:?}"
    );
    let page = state.history().list(&ListFilter::default()).await.unwrap();
    assert!(
        page.runs.is_empty(),
        "a fire that cannot start runs nothing"
    );
}

/// SERVE-11: a queue_depth edge ordinal is durable and shared. After a
/// restart the next crossing gets a new key (it is not swallowed by the old
/// claim), and two instances watching the same queue fire a crossing once.
#[cfg(all(
    feature = "serve-history-sqlite",
    any(feature = "triggers-redis", feature = "triggers-kafka")
))]
#[tokio::test]
async fn queue_depth_edges_survive_a_restart_and_fire_once_across_instances() {
    use async_trait::async_trait;
    use faucet_cli::serve::history::sqlite::SqliteHistory;
    use faucet_cli::serve::triggers::queue_depth::{DepthProbe, QueueDepthWatcher};
    use faucet_cli::serve::triggers::watcher::Watcher;
    use std::sync::Mutex;

    struct Depths(Mutex<Vec<u64>>);
    #[async_trait]
    impl DepthProbe for Depths {
        async fn depth(&self) -> Result<u64, String> {
            let mut v = self.0.lock().unwrap();
            Ok(if v.is_empty() { 0 } else { v.remove(0) })
        }
        fn queue_label(&self) -> String {
            "jobs".into()
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drain\n    type: queue_depth\n    threshold: 5\n    queue: {{ type: redis, url: \"redis://x\", key: jobs }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let url = format!("sqlite:{}", dir.path().join("h.db").display());
    let instance = |id: &'static str| {
        let url = url.clone();
        let compiled = &compiled;
        async move {
            let history = Arc::new(
                SqliteHistory::connect(
                    &url,
                    Duration::from_secs(3600),
                    Duration::from_secs(30),
                    id.into(),
                )
                .await
                .unwrap(),
            ) as Arc<dyn RunHistory>;
            ServerState::new(
                &test_config(),
                None,
                CancellationToken::new(),
                history,
                LogHub::new(),
                None,
                TriggersHandle::from_compiled(&compiled.triggers),
            )
        }
    };
    let watcher = |depths: Vec<u64>| {
        QueueDepthWatcher::new(
            Arc::new(compiled.triggers[0].clone()),
            Box::new(Depths(Mutex::new(depths))),
            5,
            Duration::from_secs(30),
        )
    };

    let first = instance("a").await;
    let mut w = watcher(vec![9]);
    assert!(w.poll(&first).await.unwrap(), "first crossing fires");
    wait_for_runs(&first, 1).await;

    let restarted = instance("a").await;
    let mut w = watcher(vec![0, 9]);
    assert!(!w.poll(&restarted).await.unwrap(), "drained: re-arm");
    assert!(
        w.poll(&restarted).await.unwrap(),
        "the next crossing after a restart gets a new key and fires"
    );
    wait_for_runs(&restarted, 2).await;

    let peer = instance("b").await;
    let mut a = watcher(vec![0, 9]);
    let mut b = watcher(vec![0, 9]);
    assert!(!a.poll(&restarted).await.unwrap());
    assert!(!b.poll(&peer).await.unwrap());
    assert!(a.poll(&restarted).await.unwrap(), "one instance fires");
    assert!(
        !b.poll(&peer).await.unwrap(),
        "the peer sees the crossing taken"
    );
    wait_for_runs(&restarted, 3).await;
    let page = restarted
        .history()
        .list(&ListFilter {
            limit: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.runs.len(), 3, "one run per crossing");

    // #862 M-006: a crossing that rose but never fired (the process died
    // between the two) is fired by the next poll instead of wedging the edge.
    let mut drain = watcher(vec![0]);
    assert!(!drain.poll(&restarted).await.unwrap(), "drained: re-arm");
    let lost = restarted
        .history()
        .trigger_edge_rise("drain")
        .await
        .unwrap();
    assert!(lost.is_some());
    let mut fresh = watcher(vec![9, 9]);
    assert!(
        !fresh.poll(&restarted).await.unwrap(),
        "re-fire of the lost edge"
    );
    wait_for_runs(&restarted, 4).await;
    assert!(!fresh.poll(&restarted).await.unwrap(), "fired once");
    let page = restarted
        .history()
        .list(&ListFilter {
            limit: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.runs.len(), 4, "the lost crossing ran exactly once");
}

// ── HTTP-boundary tests ───────────────────────────────────────────────────────
//
// These drive the REAL `faucet serve` HTTP listener (spawned via `run_server`,
// modelled on `cli/tests/serve_lifecycle.rs`) so the request flows through the
// bearer-auth middleware and the actual `webhook::handle` route — not the
// `enqueue::fire` helper directly. The `triggers` file is written to a temp path
// (inline csv→jsonl pipeline) and passed via `ServeArgs.triggers`.

use faucet_cli::cli::ServeArgs;

#[path = "support/ports.rs"]
mod ports;
use ports::free_port;

/// Spawn a real `faucet serve` instance with the given triggers file and bearer
/// token, then wait for `/healthz`. Returns the base URL.
async fn spawn_serve_with_triggers(
    port: u16,
    token: Option<&str>,
    triggers_path: &std::path::Path,
) -> String {
    let args = ServeArgs {
        listen: format!("127.0.0.1:{port}"),
        auth_token: token.map(|t| t.to_string()),
        auth_config: None,
        read_token: None,
        write_token: None,
        admin_token: None,
        no_auth: token.is_none(),
        allow_unauthenticated_network: false,
        max_concurrent_runs: Some(4),
        max_queued_runs: Some(16),
        default_config: None,
        history: Some("memory".into()),
        cors_origin: vec![],
        body_limit_bytes: 1_048_576,
        shutdown_grace_secs: 5,
        shutdown_inline_grace_secs: 30,
        retain_terminal_runs_secs: 604_800,
        idempotency_retention_secs: 86_400,
        log_retention_secs: 604_800,
        log_max_lines_per_run: 100_000,
        log_buffer: Default::default(),
        local_output_retention_days: 7,
        local_output_in_flight_grace_secs: 60,
        preview_local_outputs: false,
        preview_default_rows: 500,
        preview_max_rows: 5_000,
        lease_ttl_secs: 30,
        metrics_idle_timeout_secs: 86_400,
        probe_timeout_secs: 5,
        env_file: None,
        no_env_file: true,
        no_ui: false,
        cluster: false,
        cluster_poll_secs: 2,
        cluster_max_attempts: 3,
        triggers: Some(triggers_path.to_path_buf()),
        schedules: Default::default(),
        feeds: Default::default(),
        templates_sync: None,
        policy: None,
        policy_store: Default::default(),
        otel_config: None,
        callback_allow_host: Vec::new(),
        origins: Default::default(),
        mcp: false,
        mcp_allow_mutations: false,
        require_approval: Vec::new(),
        approval_expiry_secs: 86_400,
        vault_key: None,
        vault_previous_key: Vec::new(),
        connect_providers: None,
        allow_subprocess_connectors: false,
        grafana_url: None,
        references: Default::default(),
        pools: Default::default(),
        limits: Default::default(),
    };
    let mut config = ServeConfig::from_args(args).unwrap();
    config.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::new();
    // 30s: this polls a server starting up next to the whole
    // workspace test suite, so the budget has to survive a loaded
    // runner. Costs nothing when it is already up.
    for _ in 0..1200 {
        if client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            return base;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("server did not become healthy on port {port}");
}

/// Count the runs currently in history via the public `GET /v1/runs` API.
async fn http_run_count(base: &str, token: &str) -> usize {
    let client = reqwest::Client::new();
    let resp = client
        .get(format!("{base}/v1/runs?limit=1000"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "GET /v1/runs must succeed");
    let body: serde_json::Value = resp.json().await.unwrap();
    body["runs"].as_array().map(|a| a.len()).unwrap_or(0)
}

/// Write a triggers file with a single inline-pipeline webhook trigger. `extra`
/// is injected as additional trigger-level YAML (e.g. `    debounce_secs: 60\n`).
fn write_triggers_file(
    dir: &std::path::Path,
    name: &str,
    csv: &std::path::Path,
    out: &std::path::Path,
    extra: &str,
) -> std::path::PathBuf {
    let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    let yaml = format!(
        "version: 1\ntriggers:\n  - name: {name}\n    type: webhook\n    methods: [POST]\n{extra}    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    );
    let path = dir.join("triggers.yaml");
    std::fs::write(&path, yaml).unwrap();
    path
}

#[tokio::test(flavor = "multi_thread")]
async fn webhook_http_boundary_enforces_bearer_auth_and_enqueues() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a,b\n1,2\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let triggers = write_triggers_file(dir.path(), "hook", &csv, &out, "");

    let token = "test-token";
    let port = free_port();
    let base = spawn_serve_with_triggers(port, Some(token), &triggers).await;
    let client = reqwest::Client::new();
    let url = format!("{base}/v1/triggers/hook");

    // Without the bearer token → 401 (auth middleware rejects before the handler).
    let unauthorized = client
        .post(&url)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        unauthorized.status(),
        401,
        "missing bearer token must yield 401"
    );

    // With the correct token → 202 and a run is enqueued.
    let ok = client
        .post(&url)
        .bearer_auth(token)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), 202, "authorized fire must yield 202");
    let body: serde_json::Value = ok.json().await.unwrap();
    assert_eq!(body["status"].as_str(), Some("queued"));
    assert!(body["run_id"].is_string(), "response must carry a run_id");

    // The run lands in history (poll until it appears).
    let mut count = 0;
    for _ in 0..200 {
        count = http_run_count(&base, token).await;
        if count >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(count, 1, "exactly one run must be enqueued by the fire");
}

#[tokio::test(flavor = "multi_thread")]
async fn webhook_triggers_accept_only_their_content_types() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a,b\n1,2\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let token = "test-token";
    let client = reqwest::Client::new();

    let triggers = write_triggers_file(dir.path(), "hook", &csv, &out, "");
    let base = spawn_serve_with_triggers(free_port(), Some(token), &triggers).await;
    let url = format!("{base}/v1/triggers/hook");
    let send = |ct: Option<&'static str>, body: &'static str| {
        let mut req = client.post(&url).bearer_auth(token).body(body);
        if let Some(ct) = ct {
            req = req.header("content-type", ct);
        }
        req.send()
    };
    assert_eq!(send(Some("text/plain"), "{}").await.unwrap().status(), 415);
    assert_eq!(send(None, "{}").await.unwrap().status(), 415);
    assert_eq!(
        send(Some("application/json; charset=utf-8"), "{}")
            .await
            .unwrap()
            .status(),
        202
    );

    let dir2 = tempfile::tempdir().unwrap();
    let triggers = write_triggers_file(
        dir2.path(),
        "form",
        &csv,
        &dir2.path().join("out.jsonl"),
        "    content_types: [application/x-www-form-urlencoded]\n",
    );
    let base = spawn_serve_with_triggers(free_port(), Some(token), &triggers).await;
    let form = client
        .post(format!("{base}/v1/triggers/form"))
        .bearer_auth(token)
        .header("content-type", "application/x-www-form-urlencoded")
        .body("a=1")
        .send()
        .await
        .unwrap();
    assert_eq!(form.status(), 202);
}

#[tokio::test(flavor = "multi_thread")]
async fn webhook_debounce_coalesces_second_fire() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a,b\n1,2\n").unwrap();
    let out = dir.path().join("out.jsonl");
    // 60 s leading-edge debounce; no dedupe_header so each request gets a fresh
    // UUID idempotency key — proving the coalesce is debounce, not idempotency.
    let triggers = write_triggers_file(dir.path(), "hook", &csv, &out, "    debounce_secs: 60\n");

    let token = "test-token";
    let port = free_port();
    let base = spawn_serve_with_triggers(port, Some(token), &triggers).await;
    let client = reqwest::Client::new();
    let url = format!("{base}/v1/triggers/hook");

    // First fire is accepted (leading edge) → 202.
    let first = client
        .post(&url)
        .bearer_auth(token)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 202, "first fire (enqueued) must yield 202");
    let first_body: serde_json::Value = first.json().await.unwrap();
    assert_eq!(
        first_body["status"].as_str(),
        Some("queued"),
        "first fire must enqueue: {first_body}"
    );

    // Second fire within the window is coalesced (no second run) → 200.
    let second = client
        .post(&url)
        .bearer_auth(token)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200, "coalesced fire must yield 200");
    let second_body: serde_json::Value = second.json().await.unwrap();
    assert_eq!(
        second_body["status"].as_str(),
        Some("coalesced"),
        "second fire within debounce window must coalesce: {second_body}"
    );

    // Give the first run time to land, then confirm the count stays at 1.
    for _ in 0..200 {
        if http_run_count(&base, token).await >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        http_run_count(&base, token).await,
        1,
        "debounce must coalesce the second fire — exactly one run expected"
    );
}

/// A fire that does not go through leaves the debounce window open: the
/// caller's retry is attempted again rather than answered `coalesced`.
#[tokio::test(flavor = "multi_thread")]
async fn webhook_debounce_is_not_consumed_by_a_failed_fire() {
    let dir = tempfile::tempdir().unwrap();
    // A config version this binary refuses: the submit fails, no run starts.
    let inline = serde_json::json!({
        "version": 99,
        "pipeline": {
            "source": { "type": "csv", "config": { "path": "in.csv" } },
            "sink": { "type": "stdout", "config": {} }
        }
    });
    let yaml = format!(
        "version: 1\ntriggers:\n  - name: hook\n    type: webhook\n    methods: [POST]\n    debounce_secs: 60\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    );
    let triggers = dir.path().join("triggers.yaml");
    std::fs::write(&triggers, yaml).unwrap();

    let token = "test-token";
    let base = spawn_serve_with_triggers(free_port(), Some(token), &triggers).await;
    let client = reqwest::Client::new();
    let url = format!("{base}/v1/triggers/hook");
    for attempt in 0..2 {
        let resp = client
            .post(&url)
            .bearer_auth(token)
            .json(&serde_json::json!({}))
            .send()
            .await
            .unwrap();
        let status = resp.status();
        let body = resp.text().await.unwrap();
        assert!(
            status.is_server_error() || status.is_client_error(),
            "attempt {attempt}: a failed fire must not be acknowledged: {status} {body}"
        );
        assert!(!body.contains("coalesced"), "attempt {attempt}: {body}");
    }
}

/// A trigger whose own config cannot run answers a server error and turns
/// unhealthy: the sender did nothing wrong and must not be told it did.
#[tokio::test(flavor = "multi_thread")]
async fn webhook_trigger_that_cannot_run_reports_unhealthy_not_the_callers_error() {
    let dir = tempfile::tempdir().unwrap();
    let inline = serde_json::json!({
        "version": 99,
        "pipeline": {
            "source": { "type": "csv", "config": { "path": "in.csv" } },
            "sink": { "type": "stdout", "config": {} }
        }
    });
    let yaml = format!(
        "version: 1\ntriggers:\n  - name: hook\n    type: webhook\n    methods: [POST]\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    );
    let triggers = dir.path().join("triggers.yaml");
    std::fs::write(&triggers, yaml).unwrap();
    let token = "test-token";
    let base = spawn_serve_with_triggers(free_port(), Some(token), &triggers).await;
    let client = reqwest::Client::new();
    for attempt in 0..3 {
        let resp = client
            .post(format!("{base}/v1/triggers/hook"))
            .bearer_auth(token)
            .json(&serde_json::json!({}))
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_server_error(),
            "attempt {attempt}: {}",
            resp.status()
        );
    }
    let ready: serde_json::Value = client
        .get(format!("{base}/readyz"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let hook = ready["triggers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == faucet_cli::serve::opaque_id("hook").as_str())
        .unwrap()
        .clone();
    // `/readyz` is anonymous: the trigger's name is an opaque id there.
    assert_eq!(hook["healthy"], false, "{ready}");
    assert!(!ready.to_string().contains("\"hook\""), "{ready}");
}

#[tokio::test(flavor = "multi_thread")]
async fn webhook_query_values_are_percent_decoded() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a,b\n1,2\n").unwrap();
    let triggers = write_triggers_file(
        dir.path(),
        "hook",
        &csv,
        std::path::Path::new("${trigger.query.out}"),
        "",
    );
    let token = "test-token";
    let port = free_port();
    let base = spawn_serve_with_triggers(port, Some(token), &triggers).await;
    let target = dir.path().join("sub dir").join("out.jsonl");
    let encoded: String = target
        .to_str()
        .unwrap()
        .replace('%', "%25")
        .replace('/', "%2F")
        .replace(' ', "+");
    let ok = reqwest::Client::new()
        .post(format!("{base}/v1/triggers/hook?out={encoded}"))
        .bearer_auth(token)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), 202);
    for _ in 0..400 {
        if target.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(target.exists(), "the decoded path was written");
    // A path the sender chose is held to the caller reference policy: one
    // outside the allowed roots is refused with 422, and the trigger stays
    // healthy (the request was at fault, not the trigger).
    let refused = reqwest::Client::new()
        .post(format!(
            "{base}/v1/triggers/hook?out=%2Fopt%2Ffaucet-elsewhere%2Fout.jsonl"
        ))
        .bearer_auth(token)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 422);
    let body = refused.text().await.unwrap();
    assert!(body.contains("trigger.query.out"), "{body}");
    // A value the config needs but the request left out is also the
    // sender's error.
    let missing = reqwest::Client::new()
        .post(format!("{base}/v1/triggers/hook"))
        .bearer_auth(token)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 422);
    for _ in 0..3 {
        let again = reqwest::Client::new()
            .post(format!("{base}/v1/triggers/hook?out=%2Fopt%2Fx"))
            .bearer_auth(token)
            .json(&serde_json::json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(again.status(), 422);
    }
    let ready: serde_json::Value = reqwest::Client::new()
        .get(format!("{base}/readyz"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        ready["triggers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["healthy"] == true),
        "{ready}"
    );
}

/// #789 SERVE-21: an object whose run cannot start is skipped and reported —
/// the objects after it still fire, and the poll returns the error so the
/// supervisor backs off and marks the watcher unhealthy.
#[cfg(feature = "triggers-object-store")]
#[tokio::test]
async fn a_bad_object_is_skipped_and_reported_instead_of_blocking_the_prefix() {
    use faucet_cli::serve::triggers::object_arrival::ObjectArrivalWatcher;
    use faucet_cli::serve::triggers::watcher::Watcher;
    use object_store::memory::InMemory;
    use object_store::path::Path as OPath;
    use object_store::{ObjectStore, ObjectStoreExt};

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    // The object key is the delivery mode: `bogus` does not parse.
    let mut inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    inline["delivery"] = serde_json::json!("${trigger.object_key}");
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drop\n    type: object_arrival\n    store: {{ type: s3, bucket: b }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let store = InMemory::new();
    store
        .put(&OPath::from("bogus"), b"{}".to_vec().into())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    store
        .put(&OPath::from("at_least_once"), b"{}".to_vec().into())
        .await
        .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(store);
    let mut watcher = ObjectArrivalWatcher::new(
        Arc::new(compiled.triggers[0].clone()),
        store,
        "b".into(),
        None,
        faucet_cli::serve::triggers::spec::ArrivalMode::PerObject,
        Duration::from_secs(30),
        faucet_cli::serve::triggers::spec::StartAt::Beginning,
        chrono::Utc::now(),
    );
    let err = watcher.poll(&state).await.unwrap_err();
    assert!(err.message.contains("'bogus' skipped"), "{err}");
    wait_for_runs(&state, 1).await;
    assert!(out.exists(), "the object after the bad one still ran");
    assert!(!watcher.poll(&state).await.unwrap(), "nothing left to fire");
}

/// #862 H-01: a `${file:}` reference that cannot be read right now is a
/// transient failure — the object stays uncommitted and fires on the next
/// poll once the file is readable, instead of being skipped for good.
#[cfg(feature = "triggers-object-store")]
#[tokio::test]
async fn an_object_whose_reference_is_briefly_unreadable_is_retried() {
    use faucet_cli::serve::triggers::object_arrival::ObjectArrivalWatcher;
    use faucet_cli::serve::triggers::watcher::Watcher;
    use object_store::memory::InMemory;
    use object_store::path::Path as OPath;
    use object_store::{ObjectStore, ObjectStoreExt};

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let pointer = dir.path().join("sink-path");
    let mut inline = inline_pipeline(csv.to_str().unwrap(), "unused");
    inline["pipeline"]["sink"]["config"]["path"] =
        serde_json::json!(format!("${{file:{}}}", pointer.display()));
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drop\n    type: object_arrival\n    store: {{ type: s3, bucket: b }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let store = InMemory::new();
    store
        .put(&OPath::from("a.csv"), b"{}".to_vec().into())
        .await
        .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(store);
    let mut watcher = ObjectArrivalWatcher::new(
        Arc::new(compiled.triggers[0].clone()),
        store,
        "b".into(),
        None,
        faucet_cli::serve::triggers::spec::ArrivalMode::PerObject,
        Duration::from_secs(30),
        faucet_cli::serve::triggers::spec::StartAt::Beginning,
        chrono::Utc::now(),
    );
    // An unreadable `${file:}` reference is a fire the server cannot submit
    // right now: it is kept (not skipped, not an error) and retried.
    assert!(
        !watcher.poll(&state).await.unwrap(),
        "nothing fires while the reference is unreadable"
    );
    std::fs::write(&pointer, out.to_str().unwrap()).unwrap();
    assert!(
        watcher.poll(&state).await.unwrap(),
        "the object fires once readable"
    );
    wait_for_runs(&state, 1).await;
    assert!(out.exists());
    assert!(!watcher.poll(&state).await.unwrap(), "nothing left to fire");
}

/// #789 SERVE-34: a watcher whose client cannot be built is reported
/// unhealthy with the reason instead of staying green.
#[tokio::test]
async fn an_unbuildable_watcher_is_reported_unhealthy() {
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(
        "version: 1\ntriggers:\n  - name: broken\n    type: webhook\n    config: { version: 1 }\n",
    )
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    assert!(state.triggers().snapshot()[0].healthy);
    faucet_cli::serve::triggers::mark_unbuildable(
        state.triggers(),
        "broken",
        "object store: bad endpoint".into(),
    );
    let row = state.triggers().snapshot().remove(0);
    assert!(!row.healthy, "{row:?}");
    assert_eq!(
        row.last_error.as_deref(),
        Some("object store: bad endpoint")
    );
}

/// An object_arrival trigger is spawned as a supervised watcher with its
/// configured look-back window, and stops on shutdown.
#[cfg(feature = "triggers-object-store")]
#[tokio::test]
async fn an_object_arrival_trigger_spawns_a_watcher_with_its_lookback() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let inline = inline_pipeline(
        csv.to_str().unwrap(),
        dir.path().join("o.jsonl").to_str().unwrap(),
    );
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drop\n    type: object_arrival\n    store: {{ type: s3, bucket: b, region: us-east-1, endpoint: \"http://127.0.0.1:9\" }}\n    lookback_secs: 3600\n    poll_interval_secs: 3600\n    poll_timeout_secs: 120\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let shutdown = CancellationToken::new();
    let handles =
        faucet_cli::serve::triggers::spawn_watchers(state.clone(), &compiled, shutdown.clone());
    assert_eq!(handles.len(), 1, "one supervised object_arrival watcher");
    shutdown.cancel();
    for h in handles {
        tokio::time::timeout(Duration::from_secs(30), h)
            .await
            .expect("the watcher stops on shutdown")
            .unwrap();
    }
}

/// A webhook request abandoned while its fire is still submitting (a client
/// or proxy timeout) does not cancel the fire or undo its debounce window:
/// the run is still recorded, and the sender's retry is coalesced instead of
/// starting a second run.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_webhook_request_keeps_its_fire_and_its_debounce_window() {
    use axum::extract::{Path, RawQuery, State};
    use axum::http::{HeaderMap, Method, StatusCode};
    use faucet_cli::serve::triggers::webhook::handle;

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a,b\n1,2\n").unwrap();
    let out = dir.path().join("out.jsonl");
    // The pipeline config is a FIFO: reading it blocks until the test writes
    // it, which holds the fire mid-submit while the request is abandoned.
    let fifo = dir.path().join("pipeline.yaml");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: hook\n    type: webhook\n    methods: [POST]\n    debounce_secs: 60\n    config: {}\n",
        fifo.display()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let call = |state: ServerState| {
        handle(
            State(state),
            Path("hook".to_string()),
            Method::POST,
            HeaderMap::new(),
            RawQuery(None),
            String::new(),
        )
    };
    // The request gives up while the fire waits on its config.
    assert!(
        tokio::time::timeout(Duration::from_millis(300), call(state.clone()))
            .await
            .is_err()
    );
    let text = faucet_cli::yaml::to_string(&inline_pipeline(
        csv.to_str().unwrap(),
        out.to_str().unwrap(),
    ))
    .unwrap();
    let fifo_w = fifo.clone();
    tokio::task::spawn_blocking(move || std::fs::write(fifo_w, text))
        .await
        .unwrap()
        .unwrap();
    // The abandoned fire still records its run.
    let mut runs = 0;
    for _ in 0..200 {
        runs = state
            .history()
            .list(&ListFilter {
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .len();
        if runs > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(runs, 1, "the abandoned request's fire went through");
    // The retry inside the window is coalesced (it may first be asked to
    // wait while the fire settles), never fired again.
    let mut answer = None;
    for _ in 0..200 {
        match tokio::time::timeout(Duration::from_secs(2), call(state.clone()))
            .await
            .expect("the retry is answered without reading the config again")
        {
            Ok((status, body)) => {
                answer = Some((status, body.0));
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    }
    let (status, body) = answer.expect("the retry was answered");
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "coalesced", "{body}");
}

/// A template trigger's params are held to the same checks as a config
/// trigger's values: a URL the sender put in a header is refused with 422
/// before any template is looked up.
#[cfg(feature = "templates")]
#[tokio::test(flavor = "multi_thread")]
async fn a_template_trigger_refuses_a_sender_url_its_policy_does_not_allow() {
    let dir = tempfile::tempdir().unwrap();
    let triggers = dir.path().join("triggers.yaml");
    std::fs::write(
        &triggers,
        "version: 1\ntriggers:\n  - name: hook\n    type: webhook\n    methods: [POST]\n    template:\n      id: rest-tpl\n      params:\n        api_root: \"${trigger.header.x-host}\"\n",
    )
    .unwrap();
    let token = "test-token";
    let base = spawn_serve_with_triggers(free_port(), Some(token), &triggers).await;
    let resp = reqwest::Client::new()
        .post(format!("{base}/v1/triggers/hook"))
        .bearer_auth(token)
        .header("x-host", "http://169.254.169.254/latest")
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 422);
    let body = resp.text().await.unwrap();
    assert!(body.contains("trigger.header.x-host"), "{body}");
}

/// A failed poll is tallied once in `GET /v1/triggers`: an uncounted poll
/// error adds one, a fire the fire path already counted adds none.
#[tokio::test]
async fn a_failed_poll_is_tallied_once_in_the_trigger_list() {
    use faucet_cli::serve::triggers::watcher::{PollError, Watcher, run_supervised};

    struct Failing(u32);
    #[async_trait::async_trait]
    impl Watcher for Failing {
        fn name(&self) -> &str {
            "hook"
        }
        fn kind(&self) -> &'static str {
            "webhook"
        }
        fn poll_interval(&self) -> Duration {
            Duration::from_millis(5)
        }
        async fn poll(&mut self, _: &ServerState) -> Result<bool, PollError> {
            self.0 += 1;
            match self.0 {
                1 => Err(PollError::from("backend unreachable".to_string())),
                2 => Err(PollError::fired("fire refused")),
                _ => Ok(false),
            }
        }
    }

    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(
        "version: 1\ntriggers:\n  - name: hook\n    type: webhook\n    config: { version: 1 }\n",
    )
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(run_supervised(
        Failing(0),
        state.clone(),
        state.triggers().clone(),
        shutdown.clone(),
    ));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let row = state
            .triggers()
            .list()
            .into_iter()
            .find(|t| t.name == "hook")
            .unwrap();
        if row.healthy && row.errors_total > 0 || tokio::time::Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    task.await.unwrap();
    let row = state
        .triggers()
        .list()
        .into_iter()
        .find(|t| t.name == "hook")
        .unwrap();
    assert_eq!(row.errors_total, 1, "{row:?}");
}

/// #1168 CORE-R21: the version-2 key is adopted only after several polls in a
/// row and then recorded for good, and a version-2 fire also claims its
/// original key, so a peer deriving original keys cannot fire the event again.
#[cfg(feature = "triggers-object-store")]
#[tokio::test]
async fn object_keys_move_to_version_two_once_and_claim_the_original_key() {
    use faucet_cli::serve::history::Claim;
    use faucet_cli::serve::triggers::object_arrival::ObjectArrivalWatcher;
    use faucet_cli::serve::triggers::spec::{ArrivalMode, StartAt};
    use faucet_cli::serve::triggers::watcher::Watcher;
    use object_store::memory::InMemory;
    use object_store::path::Path as OPath;
    use object_store::{ObjectStore, ObjectStoreExt};

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("in.csv");
    std::fs::write(&csv, "a\n1\n").unwrap();
    let out = dir.path().join("out.jsonl");
    let inline = inline_pipeline(csv.to_str().unwrap(), out.to_str().unwrap());
    let file: faucet_cli::serve::triggers::spec::TriggersFile = faucet_cli::yaml::from_str(&format!(
        "version: 1\ntriggers:\n  - name: drop\n    type: object_arrival\n    store: {{ type: s3, bucket: b }}\n    config: {}\n",
        serde_json::to_string(&inline).unwrap()
    ))
    .unwrap();
    let compiled = CompiledTriggers::compile(file).unwrap();
    let state = build_state(&compiled);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut w = ObjectArrivalWatcher::new(
        Arc::new(compiled.triggers[0].clone()),
        store.clone(),
        "b".into(),
        None,
        ArrivalMode::PerObject,
        Duration::from_secs(30),
        StartAt::Beginning,
        chrono::Utc::now(),
    );
    // Polls 1 and 2 are still on the original keys; poll 3 ratchets.
    for i in 0..3 {
        store
            .put(&OPath::from(format!("in/{i}.json")), b"{}".to_vec().into())
            .await
            .unwrap();
        assert!(w.poll(&state).await.unwrap());
        let ratcheted = state.history().meta_get("trigger_keyv:drop").await.unwrap();
        assert_eq!(ratcheted.is_some(), i == 2, "poll {i}");
    }
    wait_for_runs(&state, 3).await;
    // The v2 fire left a marker on the original key of its object.
    let page = state
        .history()
        .list(&ListFilter {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    let v2 = page
        .runs
        .iter()
        .filter_map(|r| r.idempotency_key.clone())
        .find(|k| k.matches(':').count() >= 4 && k.ends_with(|c: char| c != 'Z'))
        .expect("a version-2 key (it ends with the ETag)");
    let legacy = v2.rsplit_once(':').unwrap().0.to_string();
    let claim = state
        .history()
        .claim_idempotency(&legacy, "someone-else", "run-x", Duration::from_secs(60))
        .await
        .unwrap();
    assert!(
        !matches!(claim, Claim::Fresh),
        "the original key is taken: {claim:?}"
    );
}
