use super::*;
use crate::config::PipelineConfig;
use crate::pipeline_state::outcome::OutcomeEvent;
use faucet_core::MemoryStateStore;
use faucet_core::idempotency::wrap_state;
use serde_json::json;
use std::path::Path;

fn target(extra_top: &str, rows: &str) -> PipelineTarget {
    let text = format!(
        r#"version: 1
name: orders
pipeline:
  source: {{ type: csv, config: {{ path: in.csv }} }}
  sink: {{ type: stdout, config: {{}} }}
  state: {{ type: file, config: {{ path: ./unused-state }} }}
{extra_top}
matrix:
  - id: a
{rows}"#
    );
    let cfg = PipelineConfig::from_text(&text, Path::new("t.yaml")).unwrap();
    PipelineTarget::resolve(&cfg, "orders").unwrap()
}

async fn stores(t: &PipelineTarget) -> (Stores, Arc<dyn StateStore>) {
    let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
    (
        Stores::build(t, Some(Arc::clone(&store))).await.unwrap(),
        store,
    )
}

fn inputs(auth: &AuthCatalog) -> StatusInputs<'_> {
    StatusInputs {
        now: Utc::now(),
        row: None,
        probe: false,
        auth,
        history: Vec::new(),
        active_runs: Vec::new(),
    }
}

fn ev(ago_secs: i64, err: Option<&str>) -> OutcomeEvent {
    OutcomeEvent {
        at: Utc::now() - chrono::Duration::seconds(ago_secs),
        run_id: format!("r{ago_secs}"),
        records: 10,
        duration_ms: 5,
        error_kind: err.map(|_| "Sink".into()),
        error: err.map(str::to_owned),
        batches: None,
        lag: None,
    }
}

async fn put_outcome(store: &dyn StateStore, base: &str, events: Vec<OutcomeEvent>) {
    for e in events {
        outcome::record(store, base, e).await;
    }
}

#[tokio::test]
async fn warming_ok_and_failed_rows() {
    let t = target("", "  - id: b\n  - id: c\n");
    let (s, store) = stores(&t).await;
    let auth = AuthCatalog::new();
    store
        .put("orders::b", &json!({"updated_at": "2026-09-26"}))
        .await
        .unwrap();
    put_outcome(store.as_ref(), "orders::b", vec![ev(7200, None)]).await;
    store
        .put("orders::c", &json!({"lsn": "0/1"}))
        .await
        .unwrap();
    put_outcome(
        store.as_ref(),
        "orders::c",
        vec![ev(9000, None), ev(100, Some("deadlock detected"))],
    )
    .await;
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    let by = |id: &str| r.rows.iter().find(|x| x.row == id).unwrap();
    assert_eq!(by("a").health, Health::Warming);
    assert_eq!(by("a").resume, "full snapshot");
    assert_eq!(by("b").health, Health::Ok);
    assert_eq!(by("b").resume, "updated_at=2026-09-26");
    assert!(by("b").bookmark_age_secs.unwrap() >= 7200);
    let c = by("c");
    assert_eq!(c.health, Health::Failed);
    assert!(c.reasons[0].contains("deadlock"));
    assert_eq!(c.consecutive_failures, 1);
    assert_eq!(r.health, Health::Failed);
    assert_eq!(r.exit_code, 2);
    let text = render::render(&r);
    assert!(text.contains("FAILED"), "{text}");
    assert!(
        text.contains("last error: Sink: deadlock detected"),
        "{text}"
    );
    assert!(text.contains("never"), "{text}");
}

#[tokio::test]
async fn degraded_by_sla_dlq_drift_and_a_stale_lease() {
    let dir = tempfile::tempdir().unwrap();
    let dlq = dir.path().join("dlq.jsonl");
    std::fs::write(
        &dlq,
        json!({"payload": {}, "pipeline": "orders", "row": "a", "ts_ms": 1000}).to_string(),
    )
    .unwrap();
    let t = target(
        &format!(
            "  dlq:\n    sink: {{ type: jsonl, config: {{ path: {} }} }}\nsla:\n  max_staleness_secs: 60\n  min_rows_per_run: 100\nprofiling:\n  min_history: 2\n",
            dlq.display()
        ),
        "",
    );
    let (s, store) = stores(&t).await;
    let auth = AuthCatalog::new();
    put_outcome(store.as_ref(), "orders::a", vec![ev(3600, None)]).await;
    store
        .put(
            "orders::a::__sla__",
            &json!({"last_success_unix": (Utc::now().timestamp() - 3600), "volumes": [10]}),
        )
        .await
        .unwrap();
    store
        .put(
            "orders::a::__profiling__",
            &json!({"runs": [{"run_id": "x", "recorded_at": Utc::now(), "profile": {"rows": 1, "columns": {}}, "drift": [{"column": "c", "metric": "null_rate", "observed": 1.0, "baseline": 0.0, "detail": "d"}]}]}),
        )
        .await
        .unwrap();
    store
        .put(
            "orders::a::__lease__",
            &json!({"run_id": "dead", "pid": 1, "acquired_at": Utc::now(), "expires_at": Utc::now() - chrono::Duration::seconds(5)}),
        )
        .await
        .unwrap();
    store
        .put("orders::a::__rollback__", &json!({"runs": ["r1", "r2"]}))
        .await
        .unwrap();
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    let a = &r.rows[0];
    assert_eq!(a.health, Health::Degraded, "{:?}", a.reasons);
    assert_eq!(a.dlq.count, 1);
    assert_eq!(a.sla.len(), 2, "{:?}", a.sla);
    assert_eq!(a.rollback.undoable_runs, 2);
    assert!(a.reasons.iter().any(|x| x.contains("has a stale lease")));
    assert_eq!(r.exit_code, 1);
    let text = render::render(&r);
    assert!(
        text.contains("DEGRADED")
            && text.contains("DLQ: 1 record")
            && text.contains("has a stale lease"),
        "{text}"
    );
    assert!(text.contains("rollback: 2 undoable"), "{text}");
}

#[tokio::test]
async fn running_rows_and_history_merges() {
    let t = target("", "  - id: b\n");
    let (s, store) = stores(&t).await;
    let auth = AuthCatalog::new();
    let g = crate::pipeline_state::lease::acquire(Arc::clone(&store), "orders::a", "live")
        .await
        .unwrap();
    put_outcome(store.as_ref(), "orders::a", vec![ev(60, None)]).await;
    let mut inp = inputs(&auth);
    inp.history = vec![
        HistoryRun {
            run_id: "h2".into(),
            row: "b".into(),
            at: Utc::now() - chrono::Duration::seconds(10),
            records: 0,
            error: Some("boom".into()),
        },
        HistoryRun {
            run_id: "h1".into(),
            row: "b".into(),
            at: Utc::now() - chrono::Duration::seconds(100),
            records: 5,
            error: None,
        },
    ];
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows[0].health, Health::Running);
    assert_eq!(r.rows[1].health, Health::Failed);
    assert_eq!(r.rows[1].last_success.as_ref().unwrap().source, "history");
    let text = render::render(&r);
    assert!(text.contains("running: run live"), "{text}");
    g.release().await;

    let mut inp = inputs(&auth);
    inp.active_runs = vec!["srv-1".into()];
    inp.row = Some("a");
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows.len(), 1);
    assert_eq!(r.rows[0].health, Health::Running);
    assert!(r.rows[0].reasons.iter().any(|x| x.contains("srv-1")));
}

#[tokio::test]
async fn memory_state_and_unreachable_backends_are_unknown() {
    let text = "version: 1\nname: m\npipeline:\n  source: { type: csv, config: { path: a } }\n  sink: { type: stdout, config: {} }\n  state: { type: memory, config: {} }\n";
    let cfg = PipelineConfig::from_text(text, Path::new("t.yaml")).unwrap();
    let t = PipelineTarget::resolve(&cfg, "m").unwrap();
    let s = Stores::build(&t, None).await.unwrap();
    let auth = AuthCatalog::new();
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    assert_eq!(r.rows[0].health, Health::Unknown);
    assert!(!r.state.durable);
    assert!(r.state.note.as_ref().unwrap().contains("no durable state"));
    assert_eq!(r.exit_code, 1);
    assert!(render::render(&r).contains("unknown between runs"));

    let t = target("", "");
    let r = assemble(&t, Err("connection refused".into()), &inputs(&auth))
        .await
        .unwrap();
    assert_eq!(r.rows[0].health, Health::Unknown);
    assert!(r.rows[0].errors[0].contains("connection refused"));
    assert!(r.state.note.unwrap().contains("unreachable"));
}

#[tokio::test]
async fn an_active_run_marks_only_the_rows_it_selected_and_never_hides_unknown() {
    let t = target("", "  - id: b\n");
    let (s, store) = stores(&t).await;
    let auth = AuthCatalog::new();
    put_outcome(store.as_ref(), "orders::a", vec![ev(60, None)]).await;
    put_outcome(store.as_ref(), "orders::b", vec![ev(60, None)]).await;
    let mut inp = inputs(&auth);
    inp.active_runs = vec![ActiveRun {
        run_id: "srv-1".into(),
        selection: Some(crate::select::SelectionRequest {
            only: vec!["a".into()],
            ..Default::default()
        }),
    }];
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows[0].health, Health::Running);
    assert_eq!(r.rows[1].health, Health::Ok, "{:?}", r.rows[1].reasons);

    let text = "version: 1\nname: m\npipeline:\n  source: { type: csv, config: { path: a } }\n  sink: { type: stdout, config: {} }\n  state: { type: memory, config: {} }\n";
    let cfg = PipelineConfig::from_text(text, Path::new("t.yaml")).unwrap();
    let t = PipelineTarget::resolve(&cfg, "m").unwrap();
    let s = Stores::build(&t, None).await.unwrap();
    let mut inp = inputs(&auth);
    inp.active_runs = vec!["srv-2".into()];
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows[0].health, Health::Unknown);
    assert_eq!(r.exit_code, 1);
}

#[test]
fn active_run_selection_membership() {
    use crate::select::SelectionRequest;
    let run = |sel: SelectionRequest| ActiveRun {
        run_id: "r".into(),
        selection: Some(sel),
    };
    assert!(ActiveRun::from("r").may_include("x"));
    let skip = run(SelectionRequest {
        skip: vec!["b*".into()],
        ..Default::default()
    });
    assert!(skip.may_include("a") && !skip.may_include("b1"));
    let select = run(SelectionRequest {
        select: vec!["a".into()],
        ..Default::default()
    });
    assert!(select.may_include("a") && !select.may_include("b"));
    let tagged = run(SelectionRequest {
        select: vec!["a".into()],
        tags: vec!["t".into()],
        ..Default::default()
    });
    assert!(
        tagged.may_include("b"),
        "a tag filter cannot be decided by id"
    );
}

#[tokio::test]
async fn children_aggregate_under_their_parent() {
    let t = target("", "  - id: kid\n    parent: a\n    parent_key: id\n");
    let (s, store) = stores(&t).await;
    let auth = AuthCatalog::new();
    put_outcome(store.as_ref(), "orders::a", vec![ev(60, None)]).await;
    store.put("orders::kid::1", &json!(1)).await.unwrap();
    store.put("orders::kid::2", &json!(2)).await.unwrap();
    put_outcome(store.as_ref(), "orders::kid::1", vec![ev(30, Some("bad"))]).await;
    put_outcome(store.as_ref(), "orders::kid::2", vec![ev(30, None)]).await;
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    assert_eq!(r.rows.len(), 1, "children fold under the parent");
    let a = &r.rows[0];
    assert_eq!(a.children[0].bookmarks, 2);
    assert_eq!(a.children[0].failed, 1);
    assert_eq!(a.health, Health::Failed);
    assert!(render::render(&r).contains("children 'kid': 2 bookmark(s), 1 failed"));
    // A child invocation in flight makes the children `running`.
    let g = crate::pipeline_state::lease::acquire(Arc::clone(&store), "orders::kid::2", "c")
        .await
        .unwrap();
    put_outcome(store.as_ref(), "orders::kid::1", vec![ev(1, None)]).await;
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    assert_eq!(r.rows[0].children[0].worst, Health::Running);
    g.release().await;
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    assert_eq!(r.rows[0].children[0].worst, Health::Ok);
    let mut inp = inputs(&auth);
    inp.row = Some("kid");
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows[0].row, "kid");
}

#[tokio::test]
async fn exactly_once_resume_and_probe_errors() {
    let t = target("", "");
    let (s, store) = stores(&t).await;
    let auth = AuthCatalog::new();
    store
        .put("orders::a", &wrap_state(Some(&json!({"lsn": "0/9"})), 4))
        .await
        .unwrap();
    put_outcome(store.as_ref(), "orders::a", vec![ev(10, None)]).await;
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    let eo = r.rows[0].exactly_once.as_ref().unwrap();
    assert_eq!((eo.state_seq, eo.agreement), (4, Agreement::NotProbed));
    assert_eq!(r.rows[0].resume, "lsn=0/9");

    let mut inp = inputs(&auth);
    inp.probe = true;
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    let eo = r.rows[0].exactly_once.as_ref().unwrap();
    assert_eq!(eo.agreement, Agreement::NoToken);
    assert!(r.rows[0].resume.contains("sink holds no watermark"));

    let mut broken = t.clone();
    broken.rows[0].sink_kind = "nope".into();
    let r = assemble(&broken, Ok(&s), &inp).await.unwrap();
    let eo = r.rows[0].exactly_once.as_ref().unwrap();
    assert!(eo.probe_error.is_some());
    assert!(render::render(&r).contains("watermark probe failed"));
}

#[tokio::test]
async fn overwrite_failures_flag_possible_staging() {
    let text = "version: 1\nname: o\npipeline:\n  source: { type: csv, config: { path: a } }\n  sink: { type: sqlite, config: { database_url: 'sqlite://x.db', table_name: t, write_mode: overwrite } }\n  state: { type: file, config: { path: ./x } }\n";
    let cfg = PipelineConfig::from_text(text, Path::new("t.yaml")).unwrap();
    let t = PipelineTarget::resolve(&cfg, "o").unwrap();
    let (s, store) = stores(&t).await;
    put_outcome(store.as_ref(), "o::row-0", vec![ev(10, Some("boom"))]).await;
    let auth = AuthCatalog::new();
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    let sg = r.rows[0].overwrite_staging.as_ref().unwrap();
    assert_eq!((sg.state, sg.verified), ("unknown", false));
    assert_eq!(sg.object, "t__faucet_ovw");
    assert!(sg.note.contains("unverified"));
    assert!(render::render(&r).contains("overwrite staging: unknown"));

    // --probe asks the sink: a fresh database holds no staging.
    let dir = tempfile::tempdir().unwrap();
    let mut probed = t.clone();
    probed.rows[0].sink_config["database_url"] = serde_json::json!(format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("x.db").display()
    ));
    probed.rows[0].sink_config["column_mapping"] = serde_json::json!("auto_map");
    let mut inp = inputs(&auth);
    inp.probe = true;
    let r = assemble(&probed, Ok(&s), &inp).await.unwrap();
    let sg = r.rows[0].overwrite_staging.as_ref().unwrap();
    assert_eq!((sg.state, sg.verified), ("absent", true), "{}", sg.note);
    // A sink that cannot be built, or cannot tell, is unknown.
    let mut broken = probed.clone();
    broken.rows[0].sink_kind = "nope".into();
    let r = assemble(&broken, Ok(&s), &inp).await.unwrap();
    let sg = r.rows[0].overwrite_staging.as_ref().unwrap();
    assert_eq!(sg.state, "unknown");
    assert!(sg.note.contains("probe failed"));
    let mut silent = probed.clone();
    silent.rows[0].sink_kind = "stdout".into();
    silent.rows[0].sink_config = serde_json::json!({});
    let r = assemble(&silent, Ok(&s), &inp).await.unwrap();
    let sg = r.rows[0].overwrite_staging.as_ref().unwrap();
    assert!(sg.note.contains("cannot report"), "{}", sg.note);
}

#[tokio::test]
async fn topology_resume_needs_agreeing_sink_bookmarks() {
    let text = r#"version: 1
name: topo
pipeline:
  sources: { src: { type: csv, config: { path: in.csv } } }
  sinks:
    a: { type: stdout, config: {} }
  state: { type: file, config: { path: ./s } }
  nodes:
    read: { kind: source, ref: src }
    fan: { kind: tee, fanout: 2 }
    left: { kind: sink, ref: a }
    right: { kind: sink, ref: a }
  edges:
    - { from: read, to: fan }
    - { from: fan, to: left }
    - { from: fan, to: right }
"#;
    let cfg = PipelineConfig::from_text(text, Path::new("t.yaml")).unwrap();
    let t = PipelineTarget::resolve(&cfg, "topo").unwrap();
    let (s, store) = stores(&t).await;
    let auth = AuthCatalog::new();
    store.put("topo::left", &json!({"id": 1})).await.unwrap();
    store.put("topo::right", &json!({"id": 2})).await.unwrap();
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    assert!(r.topology);
    assert!(
        r.rows[0].resume.contains("disagree"),
        "{}",
        r.rows[0].resume
    );
    store.put("topo::right", &json!({"id": 1})).await.unwrap();
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    assert_eq!(r.rows[1].resume, "id=1");
    assert!(render::render(&r).contains("2 sink nodes"));
}

#[test]
fn health_codes_and_bookmark_text() {
    assert_eq!(Health::Ok.exit_code(), 0);
    assert_eq!(Health::Running.exit_code(), 0);
    assert_eq!(Health::Warming.exit_code(), 0);
    assert_eq!(Health::Unknown.exit_code(), 1);
    assert_eq!(Health::Degraded.exit_code(), 1);
    assert_eq!(Health::Failed.exit_code(), 2);
    assert!(Health::Failed > Health::Degraded && Health::Degraded > Health::Ok);
    assert_eq!(bookmark_text(&json!({"a": 1, "b": "x"})), "a=1 b=x");
    assert_eq!(bookmark_text(&json!("s")), "s");
    assert_eq!(bookmark_text(&json!(5)), "5");
}

#[tokio::test]
async fn last_run_batches_and_lag_surface_and_breach_the_lag_sla() {
    let t = target("sla:\n  max_lag_bytes: 1000\n", "");
    let (s, store) = stores(&t).await;
    let auth = AuthCatalog::new();
    let mut e = ev(60, None);
    e.batches = Some(faucet_core::BatchOutcomes {
        attempted: 4,
        committed: 2,
        dlq_partial: 1,
        dlq_all: 1,
        failed: 0,
    });
    e.lag = Some(faucet_core::SourceLag::bytes(4096));
    put_outcome(store.as_ref(), "orders::a", vec![e]).await;
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    let row = &r.rows[0];
    assert_eq!(row.batches.unwrap().dlq_all, 1);
    let lag = row.lag.as_ref().unwrap();
    assert_eq!(lag.measured, "last_run");
    assert_eq!(lag.lag.bytes, Some(4096));
    assert_eq!(lag.human, "4 KiB");
    assert_eq!(row.health, Health::Degraded);
    assert!(row.sla.iter().any(|v| v.kind == "lag"), "{:?}", row.sla);
    assert!(
        row.reasons
            .iter()
            .any(|r| r.contains("went to the DLQ whole")),
        "{:?}",
        row.reasons
    );
    let text = render::render(&r);
    assert!(text.contains("4 KiB"), "{text}");
    assert!(text.contains("at the end of the last run"), "{text}");
    assert!(text.contains("1 partly"), "{text}");
    let json = serde_json::to_value(&r).unwrap();
    assert_eq!(json["rows"][0]["lag"]["bytes"], 4096);
    assert_eq!(json["rows"][0]["batches"]["dlq_partial"], 1);
}

#[test]
fn batch_note_names_every_unclean_outcome() {
    let all = faucet_core::BatchOutcomes {
        attempted: 3,
        committed: 3,
        ..Default::default()
    };
    assert_eq!(
        batch_note(&all),
        "last run: of 3 sink write(s), all committed"
    );
    let failed = faucet_core::BatchOutcomes {
        attempted: 2,
        committed: 1,
        failed: 1,
        ..Default::default()
    };
    assert!(batch_note(&failed).ends_with("1 failed"));
}

#[tokio::test]
async fn probe_asks_a_lag_capable_source_and_reports_failure_as_unreadable() {
    let text = r#"version: 1
name: cdc
pipeline:
  source: { type: kafka, config: { brokers: "127.0.0.1:1", topics: [t], group_id: g } }
  sink: { type: stdout, config: {} }
  state: { type: file, config: { path: ./unused-state } }
"#;
    let cfg = PipelineConfig::from_text(text, Path::new("t.yaml")).unwrap();
    let t = PipelineTarget::resolve(&cfg, "cdc").unwrap();
    let (s, store) = stores(&t).await;
    let base = t.base_key(&t.rows[0].id);
    put_outcome(store.as_ref(), &base, vec![ev(10, None)]).await;
    let auth = AuthCatalog::new();
    let mut i = inputs(&auth);
    i.probe = true;
    let r = assemble(&t, Ok(&s), &i).await.unwrap();
    if crate::registry::source_kinds().contains(&"kafka") {
        assert!(
            r.rows[0].errors.iter().any(|e| e.starts_with("lag probe:")),
            "{:?}",
            r.rows[0].errors
        );
    }
}

#[tokio::test]
async fn a_failing_backend_surfaces_every_read_error() {
    struct Broken;
    #[faucet_core::async_trait]
    impl StateStore for Broken {
        async fn get(&self, _: &str) -> Result<Option<Value>, faucet_core::FaucetError> {
            Err(faucet_core::FaucetError::State("backend down".into()))
        }
        async fn put(&self, _: &str, _: &Value) -> Result<(), faucet_core::FaucetError> {
            Err(faucet_core::FaucetError::State("backend down".into()))
        }
        async fn delete(&self, _: &str) -> Result<(), faucet_core::FaucetError> {
            Err(faucet_core::FaucetError::State("backend down".into()))
        }
    }
    assert!(Broken.put("k", &json!(1)).await.is_err());
    assert!(Broken.delete("k").await.is_err());
    let t = target(
        "profiling: {}\n",
        "  - id: kid\n    parent: a\n    parent_key: id\n",
    );
    let store: Arc<dyn StateStore> = Arc::new(Broken);
    let s = Stores::build(&t, Some(store)).await.unwrap();
    let auth = AuthCatalog::new();
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    let errors = r.rows[0].errors.join("\n");
    for want in [
        "bookmark: ",
        "run outcomes: ",
        "SLA history: ",
        "run lease: ",
        "profiling history: ",
        "rollback markers: ",
        "child row 'kid': this state store cannot enumerate per-parent bookmarks",
    ] {
        assert!(errors.contains(want), "missing {want:?} in {errors}");
    }
}

#[tokio::test]
async fn a_row_without_a_state_block_is_unknown_between_runs() {
    let text = "version: 1\nname: n\npipeline:\n  source: { type: csv, config: { path: a } }\n  sink: { type: stdout, config: {} }\n";
    let cfg = PipelineConfig::from_text(text, Path::new("t.yaml")).unwrap();
    let t = PipelineTarget::resolve(&cfg, "n").unwrap();
    let s = Stores::build(&t, None).await.unwrap();
    let auth = AuthCatalog::new();
    let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    assert_eq!(r.rows[0].health, Health::Unknown);
    assert!(
        r.rows[0]
            .reasons
            .iter()
            .any(|x| x.contains("no `state:` block")),
        "{:?}",
        r.rows[0].reasons
    );
}

#[tokio::test]
async fn render_covers_unreadable_dlqs_repeat_failures_and_probed_lag() {
    let t = target("", "");
    let (s, store) = stores(&t).await;
    let auth = AuthCatalog::new();
    put_outcome(
        store.as_ref(),
        "orders::a",
        vec![ev(300, Some("timeout")), ev(200, Some("timeout"))],
    )
    .await;
    let mut r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    assert_eq!(r.rows[0].consecutive_failures, 2);
    r.state.kinds.clear();
    let row = &mut r.rows[0];
    row.dlq.configured = true;
    row.dlq.readable = false;
    row.dlq.note = Some("remote DLQ — backlog not readable".into());
    row.lag = Some(LagStatus::new(
        faucet_core::SourceLag::seconds(90.0),
        "probe",
        Utc::now(),
    ));
    let text = render::render(&r);
    assert!(text.contains("state: none"), "{text}");
    assert!(text.contains(" · 2 consecutive failures"), "{text}");
    assert!(
        text.contains("DLQ: remote DLQ — backlog not readable"),
        "{text}"
    );
    assert!(text.contains("lag: 1m 30s (queried now"), "{text}");
    assert!(text.contains('?'), "{text}");
}

/// A warming or running child worsens its parent without claiming failed
/// invocations; a failed or degraded one is named (#789 CLI-168).
#[test]
fn child_reasons_follow_the_childs_own_health() {
    use super::{Health, child_reason};
    assert_eq!(child_reason(Health::Warming, "kid", 0), None);
    assert_eq!(child_reason(Health::Running, "kid", 0), None);
    assert_eq!(
        child_reason(Health::Failed, "kid", 2).as_deref(),
        Some("child row 'kid': 2 of its invocations failed")
    );
    assert_eq!(
        child_reason(Health::Degraded, "kid", 0).as_deref(),
        Some("child row 'kid' is degraded")
    );
}

#[test]
fn staging_object_matches_the_sinks_name() {
    assert_eq!(staging_object("sqlite", "t"), "t__faucet_ovw");
    #[cfg(feature = "sink-postgres")]
    {
        let long = "x".repeat(60);
        let name = staging_object("postgres", &long);
        assert!(name.len() <= 63, "{name}");
        assert_eq!(
            name,
            faucet_sink_postgres::sink::overwrite_staging_table_name(&long)
        );
        assert_eq!(staging_object("postgres", "t"), "t__faucet_ovw");
    }
}

fn hrun(run_id: &str, ago_secs: i64, error: Option<&str>) -> HistoryRun {
    HistoryRun {
        run_id: run_id.into(),
        row: "a".into(),
        at: Utc::now() - chrono::Duration::seconds(ago_secs),
        records: 1,
        error: error.map(str::to_owned),
    }
}

/// A store whose reads fail for keys containing `fail_on`.
struct FailingReads {
    inner: MemoryStateStore,
    fail_on: &'static str,
}

#[faucet_core::async_trait]
impl StateStore for FailingReads {
    async fn get(&self, key: &str) -> Result<Option<Value>, faucet_core::FaucetError> {
        if key.contains(self.fail_on) {
            return Err(faucet_core::FaucetError::State("backend down".into()));
        }
        self.inner.get(key).await
    }
    async fn put(&self, key: &str, value: &Value) -> Result<(), faucet_core::FaucetError> {
        self.inner.put(key, value).await
    }
    async fn delete(&self, key: &str) -> Result<(), faucet_core::FaucetError> {
        self.inner.delete(key).await
    }
}

/// The bookmark read fails while run history reports a success: the row is
/// `unknown`, never healthy, and never claims a full snapshot (R190).
#[tokio::test]
async fn an_unreadable_bookmark_is_unknown_even_with_a_history_success() {
    let t = target("", "");
    let store: Arc<dyn StateStore> = Arc::new(FailingReads {
        inner: MemoryStateStore::new(),
        fail_on: "orders::a",
    });
    let s = Stores::build(&t, Some(store)).await.unwrap();
    let auth = AuthCatalog::new();
    let mut inp = inputs(&auth);
    inp.history = vec![hrun("h1", 60, None)];
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows[0].health, Health::Unknown);
    assert_eq!(r.rows[0].health.exit_code(), 1);
    assert_eq!(r.rows[0].resume, "unknown (state could not be read)");
    assert!(r.rows[0].resume_bookmark.is_none());
}

/// A known failure stays `failed`, the worse signal (R190).
#[tokio::test]
async fn an_unreadable_bookmark_does_not_hide_a_known_failure() {
    let t = target("", "");
    let store: Arc<dyn StateStore> = Arc::new(FailingReads {
        inner: MemoryStateStore::new(),
        fail_on: "orders::a",
    });
    let s = Stores::build(&t, Some(store)).await.unwrap();
    let auth = AuthCatalog::new();
    let mut inp = inputs(&auth);
    inp.history = vec![hrun("h1", 60, Some("boom"))];
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows[0].health, Health::Failed);
}

/// Failing profiling and rollback reads leave a row with a readable bookmark
/// and a success healthy (R190).
#[tokio::test]
async fn unreadable_side_records_do_not_drive_health() {
    for fail_on in ["__profiling__", "__rollback__"] {
        let t = target("profiling: {}\n", "");
        let inner = MemoryStateStore::new();
        inner
            .put("orders::a", &json!({"updated_at": "2026-09-26"}))
            .await
            .unwrap();
        put_outcome(&inner, "orders::a", vec![ev(60, None)]).await;
        let store: Arc<dyn StateStore> = Arc::new(FailingReads { inner, fail_on });
        let s = Stores::build(&t, Some(store)).await.unwrap();
        let auth = AuthCatalog::new();
        let r = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
        assert_eq!(
            r.rows[0].health,
            Health::Ok,
            "{fail_on}: {:?}",
            r.rows[0].reasons
        );
        assert!(
            !r.rows[0].errors.is_empty(),
            "{fail_on} read error is still shown"
        );
    }
}

/// An outcome-record read failure alone is unknown (R190).
#[tokio::test]
async fn an_unreadable_outcome_record_alone_is_unknown() {
    let t = target("", "");
    let inner = MemoryStateStore::new();
    inner
        .put("orders::a", &json!({"updated_at": "2026-09-26"}))
        .await
        .unwrap();
    // The outcome marker key is the `Status` suffix.
    let store: Arc<dyn StateStore> = Arc::new(FailingReads {
        inner,
        fail_on: "__status__",
    });
    let s = Stores::build(&t, Some(store)).await.unwrap();
    let auth = AuthCatalog::new();
    let mut inp = inputs(&auth);
    inp.history = vec![hrun("h1", 60, None)];
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows[0].health, Health::Unknown);
}

/// Local state says failing but run history holds a newer success: the row is
/// healthy (R194).
#[tokio::test]
async fn a_newer_history_success_overrides_a_stale_local_failure() {
    let t = target("", "");
    let (s, store) = stores(&t).await;
    store
        .put("orders::a", &json!({"updated_at": "2026-09-26"}))
        .await
        .unwrap();
    put_outcome(
        store.as_ref(),
        "orders::a",
        vec![ev(600, Some("old failure"))],
    )
    .await;
    let auth = AuthCatalog::new();
    let mut inp = inputs(&auth);
    inp.history = vec![hrun("h-new", 10, None)];
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows[0].health, Health::Ok, "{:?}", r.rows[0].reasons);
}

/// History is listed in submission order; the run that *finished* last wins,
/// whichever it was submitted (R194).
#[tokio::test]
async fn the_newest_finished_history_run_decides_health() {
    let t = target("", "");
    let (s, store) = stores(&t).await;
    store
        .put("orders::a", &json!({"updated_at": "2026-09-26"}))
        .await
        .unwrap();
    let auth = AuthCatalog::new();
    let mut inp = inputs(&auth);
    // Listed first (submitted last) but finished earlier: a failure at -300s
    // then a success at -10s.
    inp.history = vec![
        hrun("failed-early", 300, Some("boom")),
        hrun("ok-late", 10, None),
    ];
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows[0].health, Health::Ok, "{:?}", r.rows[0].reasons);
    assert_eq!(
        r.rows[0].last_success.as_ref().unwrap().run_id.as_deref(),
        Some("ok-late")
    );
}

fn two_sink_topology() -> PipelineTarget {
    let text = r#"version: 1
name: topo
pipeline:
  sources: { src: { type: csv, config: { path: in.csv } } }
  sinks:
    a: { type: stdout, config: {} }
  state: { type: file, config: { path: ./s } }
  nodes:
    read: { kind: source, ref: src }
    fan: { kind: tee, fanout: 2 }
    left: { kind: sink, ref: a }
    right: { kind: sink, ref: a }
  edges:
    - { from: read, to: fan }
    - { from: fan, to: left }
    - { from: fan, to: right }
"#;
    let cfg = PipelineConfig::from_text(text, Path::new("t.yaml")).unwrap();
    PipelineTarget::resolve(&cfg, "topo").unwrap()
}

/// `--row left` and no `--row` print the same graph-wide resume (R195).
#[tokio::test]
async fn topology_resume_is_graph_wide_for_any_row_selection() {
    let t = two_sink_topology();
    let (s, store) = stores(&t).await;
    let auth = AuthCatalog::new();
    store.put("topo::left", &json!({"id": 1})).await.unwrap();
    store.put("topo::right", &json!({"id": 2})).await.unwrap();
    let all = assemble(&t, Ok(&s), &inputs(&auth)).await.unwrap();
    let mut inp = inputs(&auth);
    inp.row = Some("left");
    let one = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(one.rows.len(), 1);
    assert_eq!(one.rows[0].resume, all.rows[0].resume);
    assert!(
        one.rows[0].resume.contains("disagree"),
        "{}",
        one.rows[0].resume
    );
}

/// An unselected sink whose state cannot be read makes the resume a full
/// replay rather than a wrong bookmark (R195).
#[tokio::test]
async fn an_unreadable_unselected_sink_makes_the_resume_a_full_replay() {
    let t = two_sink_topology();
    let inner = MemoryStateStore::new();
    inner.put("topo::left", &json!({"id": 1})).await.unwrap();
    inner.put("topo::right", &json!({"id": 1})).await.unwrap();
    let store: Arc<dyn StateStore> = Arc::new(FailingReads {
        inner,
        fail_on: "topo::right",
    });
    let s = Stores::build(&t, Some(store)).await.unwrap();
    let auth = AuthCatalog::new();
    let mut inp = inputs(&auth);
    inp.row = Some("left");
    let r = assemble(&t, Ok(&s), &inp).await.unwrap();
    assert_eq!(r.rows[0].resume, "full replay (sink node state unreadable)");
}
