//! `faucet serve` log shipping (#806): the run-history log store as the
//! durable buffer, the delivery watermark + lease in both history backends,
//! delivery-aware retention and bounds, cluster takeover on SQLite, a restart
//! mid-outage, and the run API / log endpoint surfaces against a mock OTLP
//! collector.
#![cfg(all(feature = "serve", feature = "otel", feature = "serve-history-sqlite"))]
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

#[path = "support/otlp_mock.rs"]
mod otlp_mock;

use faucet_cli::cli::ServeArgs;
use faucet_cli::logship::LogExportStatus;
use faucet_cli::serve::ServeConfig;
use faucet_cli::serve::history::memory::MemoryHistory;
use faucet_cli::serve::history::sqlite::SqliteHistory;
use faucet_cli::serve::history::{RunHistory, RunLogLine, RunRecord, RunStatus};
use faucet_cli::serve::log_export::{LogExport, seq_at};
use otlp_mock::{start_grpc, start_http};
use std::collections::BTreeMap;
use std::time::Duration;

fn args(port: u16) -> ServeArgs {
    ServeArgs {
        listen: format!("127.0.0.1:{port}"),
        auth_token: None,
        auth_config: None,
        read_token: None,
        write_token: None,
        admin_token: None,
        no_auth: true,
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
        log_retention_secs: 86_400,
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
        no_ui: true,
        cluster: false,
        cluster_poll_secs: 2,
        cluster_max_attempts: 3,
        triggers: None,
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
    }
}

fn otel(endpoint: &str, protocol: faucet_core::OtelProtocol) -> faucet_core::OtelConfig {
    let mut c: faucet_core::OtelConfig =
        serde_json::from_value(serde_json::json!({ "export": ["logs"], "timeout_secs": 2 }))
            .unwrap();
    c.endpoint = endpoint.to_string();
    c.protocol = protocol;
    c
}

fn export_config(otel: Option<faucet_core::OtelConfig>) -> ServeConfig {
    let mut c = ServeConfig::from_args(args(0)).unwrap();
    c.otel = otel;
    c.lease_ttl = Duration::from_secs(30);
    c
}

async fn sqlite(path: &std::path::Path, instance: &str, lease: Duration) -> SqliteHistory {
    SqliteHistory::connect(
        &format!("sqlite:{}", path.display()),
        Duration::from_secs(3600),
        lease,
        instance.to_string(),
    )
    .await
    .unwrap()
}

fn line(seq: u64, text: &str) -> RunLogLine {
    let ts = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let mut attrs = BTreeMap::new();
    attrs.insert("target".to_string(), "faucet_core::pipeline".to_string());
    attrs.insert("row".to_string(), "r1".to_string());
    RunLogLine {
        seq,
        line: format!("{ts} INFO faucet_core::pipeline: {text}"),
        ts,
        level: "INFO".into(),
        attrs,
    }
}

/// `n` lines captured `age` ago.
fn lines_at(age: Duration, n: u64, text: &str) -> Vec<RunLogLine> {
    let base = seq_at(chrono::Utc::now() - chrono::Duration::from_std(age).unwrap()) & !0xFFF;
    (0..n)
        .map(|i| line(base + i, &format!("{text} {i}")))
        .collect()
}

async fn record_run(h: &dyn RunHistory, id: &str, name: &str, tenant: Option<&str>) {
    let mut rec = RunRecord::queued(
        id.into(),
        Some(name.into()),
        Default::default(),
        None,
        chrono::Utc::now(),
    );
    rec.tenant = tenant.map(str::to_string);
    h.upsert(&rec).await.unwrap();
}

/// The delivery bookkeeping contract, shared by both backends.
async fn delivery_contract(h: &dyn RunHistory) {
    assert!(h.log_ship_row("none").await.unwrap().is_none());
    assert!(
        !h.log_ship_claim("none", Duration::from_secs(5))
            .await
            .unwrap()
    );
    let lines = lines_at(Duration::from_secs(10), 4, "l");
    h.record_run_logs("r", &lines).await.unwrap();
    let page = h.list_run_logs("r", None, 10).await.unwrap();
    assert_eq!(
        page.lines[0].attrs.get("row").map(String::as_str),
        Some("r1")
    );
    let row = h.log_ship_row("r").await.unwrap().unwrap();
    assert_eq!(row.total_seq, lines[3].seq);
    assert!(row.has_pending());
    assert_eq!(h.log_ship_rows(true).await.unwrap().len(), 1);
    let st = h.run_log_stats("r", None, None).await.unwrap();
    assert_eq!(st.lines, 4);
    assert!(st.bytes > 0);
    assert_eq!(st.min_seq, Some(lines[0].seq));
    assert_eq!(st.max_seq, Some(lines[3].seq));
    let st = h
        .run_log_stats("r", Some(lines[0].seq), Some(lines[2].seq))
        .await
        .unwrap();
    assert_eq!(st.lines, 2);

    // Lease-fenced writes need the lease.
    assert!(!h.log_ship_ack("r", lines[1].seq).await.unwrap());
    assert!(!h.log_ship_fail("r", "x").await.unwrap());
    assert!(h.log_ship_claim("r", Duration::from_secs(5)).await.unwrap());
    assert!(h.log_ship_fail("r", "collector down").await.unwrap());
    let row = h.log_ship_row("r").await.unwrap().unwrap();
    assert_eq!(row.last_error.as_deref(), Some("collector down"));
    assert!(row.failing_since.is_some());
    h.log_ship_mark_notified("r", true, false).await.unwrap();
    assert!(h.log_ship_row("r").await.unwrap().unwrap().notified_failure);
    assert!(h.log_ship_ack("r", lines[1].seq).await.unwrap());
    let row = h.log_ship_row("r").await.unwrap().unwrap();
    assert_eq!(row.delivered_seq, Some(lines[1].seq));
    assert!(row.last_error.is_none() && row.failing_since.is_none());
    assert!(
        !row.notified_failure,
        "a success re-arms the failure notification"
    );
    // The watermark only moves forward: a stale ack never rewinds delivery.
    assert!(!h.log_ship_ack("r", lines[0].seq).await.unwrap());
    assert!(!h.log_ship_ack("r", lines[1].seq).await.unwrap());
    assert_eq!(
        h.log_ship_row("r").await.unwrap().unwrap().delivered_seq,
        Some(lines[1].seq)
    );
    h.log_ship_release("r").await.unwrap();
    assert!(h.log_ship_row("r").await.unwrap().unwrap().owner.is_none());

    h.log_ship_add_dropped("r", 3).await.unwrap();
    h.log_ship_add_dropped("r", 2).await.unwrap();
    assert_eq!(h.log_ship_row("r").await.unwrap().unwrap().dropped, 5);
    assert_eq!(
        h.delete_run_logs_through("r", lines[1].seq).await.unwrap(),
        2
    );
    assert_eq!(h.run_log_stats("r", None, None).await.unwrap().lines, 2);
    assert_eq!(h.log_ship_rows(false).await.unwrap().len(), 1);
    h.log_ship_forget("r").await.unwrap();
    assert!(h.log_ship_row("r").await.unwrap().is_none());
}

/// The per-instance persisted watermark (#862 M-099), shared by both backends.
async fn writer_contract(h: &dyn RunHistory) {
    let live = Duration::from_secs(60);
    assert_eq!(h.log_ship_writer_floor("w", live).await.unwrap(), None);
    h.log_ship_writer_mark("w", 10).await.unwrap();
    h.log_ship_writer_mark("w", 5).await.unwrap();
    assert_eq!(
        h.log_ship_writer_floor("w", live).await.unwrap(),
        Some(10),
        "monotonic"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        h.log_ship_writer_floor("w", Duration::ZERO).await.unwrap(),
        None,
        "a writer that stopped marking no longer holds delivery back"
    );
    h.log_ship_writer_done("w").await.unwrap();
    assert_eq!(h.log_ship_writer_floor("w", live).await.unwrap(), None);
    let lines = lines_at(Duration::from_secs(5), 3, "w");
    h.record_run_logs("w", &lines).await.unwrap();
    assert_eq!(
        h.log_ship_writer_floor("w", live).await.unwrap(),
        Some(lines[2].seq),
        "a persisted batch advances the watermark"
    );
    h.log_ship_forget("w").await.unwrap();
    assert_eq!(h.log_ship_writer_floor("w", live).await.unwrap(), None);
}

#[tokio::test]
async fn writer_contract_memory() {
    writer_contract(&MemoryHistory::new(Duration::from_secs(60))).await;
}

#[tokio::test]
async fn writer_contract_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    writer_contract(&sqlite(&dir.path().join("w.db"), "a", Duration::from_secs(30)).await).await;
}

/// #862 M-099: two instances log one run; B persists a line late, after A's
/// later lines are already stored. Delivery stops at B's watermark, so the late
/// line is shipped instead of being left below the acknowledged watermark.
#[tokio::test]
async fn a_line_persisted_late_by_another_instance_is_still_shipped() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("two.db");
    let a = sqlite(&db, "instance-a", Duration::from_secs(30)).await;
    let b = sqlite(&db, "instance-b", Duration::from_secs(30)).await;
    let early = lines_at(Duration::from_secs(12), 1, "b-early");
    let late = lines_at(Duration::from_secs(10), 1, "b-late");
    let a_lines = lines_at(Duration::from_secs(8), 3, "a");
    b.record_run_logs("run", &early).await.unwrap();
    a.record_run_logs("run", &a_lines).await.unwrap();

    let (col, ep) = start_grpc().await;
    let ex = LogExport::from_config(&export_config(Some(otel(
        &ep,
        faucet_core::OtelProtocol::Grpc,
    ))));
    assert_eq!(
        ex.ship_once(&a).await.unwrap().shipped,
        1,
        "only up to the slower instance's watermark"
    );
    b.record_run_logs("run", &late).await.unwrap();
    assert_eq!(ex.ship_once(&a).await.unwrap().shipped, 1, "the late line");
    b.log_ship_writer_done("run").await.unwrap();
    assert_eq!(ex.ship_once(&a).await.unwrap().shipped, 3);
    a.log_ship_writer_done("run").await.unwrap();
    assert_eq!(ex.ship_once(&a).await.unwrap().shipped, 0);
    let bodies: Vec<String> = col.records().iter().map(|r| r.body.clone()).collect();
    assert_eq!(bodies.len(), 5, "{bodies:?}");
    assert!(bodies.iter().any(|b| b.contains("b-late")), "{bodies:?}");
    let row = a.log_ship_row("run").await.unwrap().unwrap();
    assert!(!row.has_pending());
}

/// Review of #868 (cli F5): an instance logging a run for the first time
/// holds delivery back from its first captured line on, before that line's
/// batch is stored — a first batch that lands late is not skipped.
#[tokio::test]
async fn a_writers_first_line_holds_delivery_back_before_it_is_stored() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("first.db");
    let a = sqlite(&db, "instance-a", Duration::from_secs(30)).await;
    let b = std::sync::Arc::new(sqlite(&db, "instance-b", Duration::from_secs(30)).await);
    let hub = faucet_cli::serve::logs::LogHub::new();
    hub.enable_persistence(b.clone(), 100);
    let before = seq_at(chrono::Utc::now()) & !0xFFF;
    hub.capture("run", "INFO", "t".into(), "b-first".into());
    let live = Duration::from_secs(30);
    let mut floor = None;
    for _ in 0..50 {
        floor = a.log_ship_writer_floor("run", live).await.unwrap();
        if floor.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let floor = floor.expect("instance B is registered as a writer of the run");
    assert!(floor + 1 >= before, "{floor} vs {before}");
    hub.shutdown_persistence(Duration::from_secs(5)).await;
}

#[tokio::test]
async fn delivery_contract_memory() {
    delivery_contract(&MemoryHistory::new(Duration::from_secs(60))).await;
}

#[tokio::test]
async fn delivery_contract_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    delivery_contract(&sqlite(&dir.path().join("h.db"), "a", Duration::from_secs(30)).await).await;
}

#[tokio::test]
async fn cluster_one_instance_ships_a_run_and_a_peer_takes_over_after_its_lease() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cluster.db");
    let a = sqlite(&db, "instance-a", Duration::from_secs(1)).await;
    let b = sqlite(&db, "instance-b", Duration::from_secs(1)).await;
    a.record_run_logs("run", &lines_at(Duration::from_secs(10), 3, "x"))
        .await
        .unwrap();
    assert!(
        a.log_ship_claim("run", Duration::from_secs(1))
            .await
            .unwrap()
    );
    assert!(
        !b.log_ship_claim("run", Duration::from_secs(1))
            .await
            .unwrap(),
        "no second shipper while the lease is live"
    );
    assert!(
        a.log_ship_claim("run", Duration::from_secs(1))
            .await
            .unwrap(),
        "the holder renews"
    );
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(
        b.log_ship_claim("run", Duration::from_secs(1))
            .await
            .unwrap(),
        "a peer takes over once the lease lapses"
    );
    assert!(
        !a.log_ship_ack("run", 1).await.unwrap(),
        "the old holder is fenced"
    );

    // The shipper of a live-leased run skips it; once B ships, A has nothing.
    let (col, ep) = start_grpc().await;
    let mut cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Grpc)));
    cfg.lease_ttl = Duration::from_secs(30);
    let ex = LogExport::from_config(&cfg);
    let s = ex.ship_once(&a).await.unwrap();
    assert_eq!(s.skipped, 1);
    assert_eq!(col.request_count(), 0);
    let s = ex.ship_once(&b).await.unwrap();
    assert_eq!(s.shipped, 3);
    assert_eq!(ex.ship_once(&a).await.unwrap().shipped, 0);
    assert_eq!(col.records().len(), 3);
}

#[tokio::test]
async fn outage_then_restart_delivers_every_line_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("restart.db");
    let (col, ep, _srv) = start_http().await;
    col.set_down(true);
    let cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Http)));
    {
        let h = sqlite(&db, "before", Duration::from_secs(1)).await;
        record_run(&h, "run-1", "orders", Some("acme")).await;
        h.record_run_logs("run-1", &lines_at(Duration::from_secs(10), 700, "line"))
            .await
            .unwrap();
        let ex = LogExport::from_config(&cfg);
        let s = ex.ship_once(&h).await.unwrap();
        assert!(s.failed);
        let rec = h.get("run-1").await.unwrap().unwrap();
        let v = ex.view(&h, &rec).await;
        assert_eq!(v.status, LogExportStatus::Failed);
        assert_eq!(v.pending_lines, 700);
        assert!(v.last_error.is_some());
    }
    // A restarted server (a new instance on the same database) resumes.
    col.set_down(false);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let h = sqlite(&db, "after", Duration::from_secs(30)).await;
    let ex = LogExport::from_config(&cfg);
    let s = ex.ship_once(&h).await.unwrap();
    assert_eq!(s.shipped, 700);
    assert_eq!(ex.ship_once(&h).await.unwrap().shipped, 0);
    let recs = col.records();
    assert_eq!(recs.len(), 700);
    let seqs: std::collections::BTreeSet<&str> =
        recs.iter().filter_map(|r| r.attr("faucet.seq")).collect();
    assert_eq!(seqs.len(), 700, "each line once");
    let r = &recs[0];
    assert_eq!(r.attr("serve_run_id"), Some("run-1"));
    assert_eq!(r.attr("pipeline"), Some("orders"));
    assert_eq!(r.attr("tenant"), Some("acme"));
    assert_eq!(r.attr("row"), Some("r1"));
    assert!(
        r.body.starts_with("line "),
        "body without the rendered prefix: {}",
        r.body
    );
    let rec = h.get("run-1").await.unwrap().unwrap();
    let v = ex.view(&h, &rec).await;
    assert_eq!(v.status, LogExportStatus::Exported);
    assert_eq!(v.pending_lines, 0);
    assert!(v.delivered_at.is_some());
}

/// The watermark only moves over a delivered prefix: when the collector
/// rejects the first two lines, takes the batch's last line on its own and
/// then fails on the third, lines 3 onward stay pending.
#[tokio::test]
async fn a_failure_after_the_last_line_probe_keeps_the_middle_pending() {
    let (col, ep, _srv) = start_http().await;
    *col.status_for.lock().unwrap() = Some(|body: &[u8]| {
        let has = |n: &[u8]| body.windows(n.len()).any(|w| w == n);
        if has(b"rejected-line") {
            Some(400)
        } else if has(b"flaky-line") {
            Some(503)
        } else {
            None
        }
    });
    let h = MemoryHistory::new(Duration::from_secs(60));
    record_run(&h, "run-p", "orders", None).await;
    let base = seq_at(chrono::Utc::now() - chrono::Duration::seconds(10)) & !0xFFF;
    let texts = [
        "rejected-line a",
        "rejected-line b",
        "flaky-line",
        "ok 3",
        "ok 4",
        "ok 5",
        "ok 6",
        "ok 7",
    ];
    let lines: Vec<RunLogLine> = texts
        .iter()
        .enumerate()
        .map(|(i, t)| line(base + i as u64, t))
        .collect();
    h.record_run_logs("run-p", &lines).await.unwrap();
    let cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Http)));
    let ex = LogExport::from_config(&cfg);
    let s = ex.ship_once(&h).await.unwrap();
    assert!(s.failed);
    let rec = h.get("run-p").await.unwrap().unwrap();
    let v = ex.view(&h, &rec).await;
    assert_eq!(v.dropped_lines, 2);
    assert_eq!(v.pending_lines, 6, "flaky-line and everything after it");
    // Once the collector recovers, every remaining line is delivered.
    *col.status_for.lock().unwrap() = Some(|body: &[u8]| {
        body.windows(13)
            .any(|w| w == b"rejected-line")
            .then_some(400)
    });
    ex.ship_once(&h).await.unwrap();
    let v = ex.view(&h, &h.get("run-p").await.unwrap().unwrap()).await;
    assert_eq!(v.pending_lines, 0);
    let bodies: Vec<String> = col.records().into_iter().map(|r| r.body).collect();
    assert!(
        bodies.iter().any(|b| b.contains("flaky-line")),
        "{bodies:?}"
    );
}

#[tokio::test]
async fn retention_follows_delivery_and_bounds_drop_the_oldest() {
    let (col, ep) = start_grpc().await;
    let h = MemoryHistory::new(Duration::from_secs(60));
    let mut cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Grpc)));
    cfg.log_retention = Duration::ZERO;
    cfg.log_buffer.max_age = Duration::from_secs(3600);
    cfg.log_buffer.max_bytes = 1_000_000;
    let ex = LogExport::from_config(&cfg);

    // Delivered lines go once retention (0 here) passes.
    record_run(&h, "done", "p", None).await;
    h.record_run_logs("done", &lines_at(Duration::from_secs(10), 3, "d"))
        .await
        .unwrap();
    ex.ship_once(&h).await.unwrap();
    assert_eq!(col.records().len(), 3);
    let m = ex.maintain(&h).await.unwrap();
    assert_eq!(m.purged, 3);
    assert_eq!(h.run_log_stats("done", None, None).await.unwrap().lines, 0);

    // Undelivered past max_age: dropped, counted, partially_dropped.
    col.set_down(true);
    record_run(&h, "old", "p", None).await;
    h.record_run_logs("old", &lines_at(Duration::from_secs(7200), 4, "o"))
        .await
        .unwrap();
    h.record_run_logs("old", &lines_at(Duration::from_secs(10), 2, "n"))
        .await
        .unwrap();
    let m = ex.maintain(&h).await.unwrap();
    assert_eq!(m.dropped_max_age, 4);
    assert_eq!(m.gauges.lines, 2);
    let rec = h.get("old").await.unwrap().unwrap();
    let v = ex.view(&h, &rec).await;
    assert_eq!(v.status, LogExportStatus::PartiallyDropped);
    assert_eq!(v.dropped_lines, 4);
    assert_eq!(v.pending_lines, 2);

    // Over max_bytes: the oldest undelivered lines go first.
    let mut tight = cfg.clone();
    tight.log_buffer.max_bytes = 1;
    let ex2 = LogExport::from_config(&tight);
    let m = ex2.maintain(&h).await.unwrap();
    assert!(m.dropped_max_bytes >= 1);
    assert_eq!(
        h.run_log_stats("old", None, None).await.unwrap().lines,
        2 - m.dropped_max_bytes
    );

    // A run whose record and lines are gone loses its delivery row.
    h.record_run_logs("ghost", &lines_at(Duration::from_secs(10), 1, "g"))
        .await
        .unwrap();
    h.delete_run_logs_through("ghost", u64::MAX - 1)
        .await
        .unwrap();
    ex.maintain(&h).await.unwrap();
    assert!(h.log_ship_row("ghost").await.unwrap().is_none());
}

#[tokio::test]
async fn without_an_exporter_retention_is_time_based() {
    let h = MemoryHistory::new(Duration::from_secs(60));
    let mut cfg = export_config(None);
    cfg.log_retention = Duration::from_secs(60);
    let ex = LogExport::from_config(&cfg);
    assert!(!ex.configured());
    let old = chrono::Utc::now() - chrono::Duration::hours(2);
    let mut l = line(1, "ancient");
    l.ts = old.to_rfc3339();
    h.record_run_logs("r", &[l]).await.unwrap();
    let m = ex.maintain(&h).await.unwrap();
    assert_eq!(m.purged, 1);
    assert!(h.log_ship_row("r").await.unwrap().is_none());
    assert_eq!(ex.ship_once(&h).await.unwrap(), Default::default());
    record_run(&h, "x", "p", None).await;
    let rec = h.get("x").await.unwrap().unwrap();
    assert_eq!(
        ex.view(&h, &rec).await.status,
        LogExportStatus::NotConfigured
    );
    faucet_cli::serve::log_export::final_flush(&ex, &h, Duration::from_secs(1)).await;
}

#[cfg(feature = "notify")]
#[tokio::test]
async fn failing_exports_and_drops_notify_the_runs_channels() {
    let hook = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .respond_with(wiremock::ResponseTemplate::new(200))
        .mount(&hook)
        .await;
    let (col, ep) = start_grpc().await;
    col.set_down(true);
    let h = MemoryHistory::new(Duration::from_secs(60));
    let mut cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Grpc)));
    cfg.log_buffer.notify_after = Duration::ZERO;
    cfg.log_buffer.max_age = Duration::from_secs(60);
    cfg.log_buffer.link_template =
        Some("https://logs.example/explore?run={run_id}&t={tenant}".into());
    let ex = LogExport::from_config(&cfg);
    let mut rec = RunRecord::queued(
        "n-1".into(),
        Some("orders".into()),
        Default::default(),
        None,
        chrono::Utc::now(),
    );
    rec.config_body = Some(format!(
        "version: 1\nnotifications:\n  - name: hook\n    on: [log_export_failed]\n    channel: {{ type: webhook, config: {{ url: \"{}/hook\" }} }}\n",
        hook.uri()
    ));
    h.upsert(&rec).await.unwrap();
    h.record_run_logs("n-1", &lines_at(Duration::from_secs(10), 2, "a"))
        .await
        .unwrap();
    ex.ship_once(&h).await.unwrap();
    let sent = hook.received_requests().await.unwrap_or_default();
    assert_eq!(sent.len(), 1, "a failing export notifies once");
    assert!(String::from_utf8_lossy(&sent[0].body).contains("log_export_failed"));
    let row = h.log_ship_row("n-1").await.unwrap().unwrap();
    assert!(row.notified_failure);
    ex.ship_once(&h).await.unwrap();

    h.record_run_logs("n-1", &lines_at(Duration::from_secs(3600), 1, "stale"))
        .await
        .unwrap();
    ex.maintain(&h).await.unwrap();
    assert!(h.log_ship_row("n-1").await.unwrap().unwrap().notified_drop);
    let v = ex.view(&h, &rec).await;
    assert_eq!(
        v.link.as_deref(),
        Some("https://logs.example/explore?run=n-1&t=")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn serve_ships_a_runs_logs_and_reports_it_on_the_run() {
    let (col, ep) = start_grpc().await;
    let dir = tempfile::tempdir().unwrap();
    let otel_path = dir.path().join("otel.yaml");
    std::fs::write(
        &otel_path,
        format!("endpoint: \"{ep}\"\nexport: [logs]\nservice_name: faucet-serve-test\n"),
    )
    .unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut a = args(port);
    a.otel_config = Some(otel_path);
    a.history = Some(format!("sqlite:{}", dir.path().join("h.db").display()));
    a.log_buffer.log_link_template = Some("https://g/explore?q={run_id}".into());
    let mut config = ServeConfig::from_args(a).unwrap();
    config.log_level = "info".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(config, Default::default()).await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::new();
    assert!(
        wait_for_async(30, || {
            let c = client.clone();
            let u = format!("{base}/healthz");
            async move {
                c.get(u)
                    .send()
                    .await
                    .map(|r| r.status().is_success())
                    .unwrap_or(false)
            }
        })
        .await
    );
    let input = dir.path().join("in.csv");
    std::fs::write(&input, "id\n1\n2\n").unwrap();
    let yaml = format!(
        "version: 1\nname: served\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
        input.display(),
        dir.path().join("out.jsonl").display()
    );
    let submit: serde_json::Value = client
        .post(format!("{base}/v1/runs"))
        .json(&serde_json::json!({ "config": yaml, "name": "served" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = submit["run_id"].as_str().unwrap().to_string();
    let mut last = serde_json::Value::Null;
    for _ in 0..300 {
        last = client
            .get(format!("{base}/v1/runs/{id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if last["log_export"]["status"] == "exported" && last["status"] == "completed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(last["log_export"]["status"], "exported", "{last}");
    assert_eq!(
        last["log_export"]["link"],
        format!("https://g/explore?q={id}")
    );
    let recs = col.records_where("serve_run_id", &id);
    assert!(!recs.is_empty());
    assert!(recs.iter().all(|r| r.service == "faucet-serve-test"));
    assert!(
        recs.iter().all(|r| r.attr("pipeline") == Some("served")),
        "{:?}",
        recs.iter()
            .map(|r| (r.attr("pipeline"), &r.body))
            .collect::<Vec<_>>()
    );

    // While lines are local, the persisted read serves them (no link).
    let body = client
        .get(format!("{base}/v1/runs/{id}/logs?format=jsonl"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!body.contains("aged_out"), "{body}");
    assert!(
        body.contains("\"attrs\""),
        "lines carry their attributes: {body}"
    );

    // A known run with no local lines left answers with the link.
    let h = sqlite(&dir.path().join("h.db"), "probe", Duration::from_secs(30)).await;
    h.delete_run_logs_through(&id, u64::MAX - 1).await.unwrap();
    let body = client
        .get(format!("{base}/v1/runs/{id}/logs?format=jsonl"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(body.contains("\"aged_out\":true"), "{body}");
    let text = client
        .get(format!("{base}/v1/runs/{id}/logs?format=text"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(text.contains("https://g/explore"), "{text}");

    // A finished run that captured logs but has neither a live buffer nor local
    // lines opens its SSE stream with the log-service link. (A queued run, or
    // one that never captured a line, has nothing to have aged out: #1168 R414,
    // so the run is terminal and has a delivery row.)
    record_run(&h, "aged-1", "old", None).await;
    let mut aged = h.get("aged-1").await.unwrap().unwrap();
    aged.status = faucet_cli::serve::history::RunStatus::Completed;
    h.upsert(&aged).await.unwrap();
    // Capturing logs leaves a delivery row; the local lines then age out.
    h.record_run_logs("aged-1", &lines_at(Duration::from_secs(10), 2, "x"))
        .await
        .unwrap();
    assert!(
        h.log_ship_claim("aged-1", Duration::from_secs(5))
            .await
            .unwrap()
    );
    h.delete_run_logs_through("aged-1", u64::MAX - 1)
        .await
        .unwrap();
    let sse = client
        .get(format!("{base}/v1/runs/aged-1/logs"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(sse.contains("event: link"), "{sse}");
    assert!(sse.contains("https://g/explore?q=aged-1"), "{sse}");
    assert!(sse.contains("event: end"), "{sse}");
}

#[tokio::test]
async fn the_shipper_loop_backs_off_and_keeps_retention_running() {
    let (col, ep) = start_grpc().await;
    col.set_down(true);
    let h: std::sync::Arc<dyn RunHistory> =
        std::sync::Arc::new(MemoryHistory::new(Duration::from_secs(60)));
    let mut cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Grpc)));
    cfg.log_retention = Duration::ZERO;
    let ex = std::sync::Arc::new(LogExport::from_config(&cfg));
    assert!(!LogExport::unsupported(&cfg));
    record_run(h.as_ref(), "loop", "p", None).await;
    h.record_run_logs("loop", &lines_at(Duration::from_secs(10), 2, "l"))
        .await
        .unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let task = tokio::spawn(faucet_cli::serve::log_export::run_loop(
        ex.clone(),
        h.clone(),
        stop.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(500)).await;
    col.set_down(false);
    for _ in 0..100 {
        if col.records().len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.cancel();
    task.await.unwrap();
    assert_eq!(
        col.records().len(),
        2,
        "delivered once the collector returned"
    );

    // The tail ships at shutdown without the settle window.
    h.record_run_logs("loop", &lines_at(Duration::ZERO, 1, "tail"))
        .await
        .unwrap();
    faucet_cli::serve::log_export::final_flush(&ex, h.as_ref(), Duration::from_secs(5)).await;
    assert_eq!(col.records().len(), 3);

    // An exporter that cannot be built leaves the buffer alone.
    let mut bad = otel(&ep, faucet_core::OtelProtocol::Grpc);
    bad.headers.insert("bad header".into(), "v".into());
    let broken = LogExport::from_config(&export_config(Some(bad)));
    h.record_run_logs("loop", &lines_at(Duration::from_secs(10), 1, "x"))
        .await
        .unwrap();
    assert_eq!(broken.ship_once(h.as_ref()).await.unwrap().shipped, 0);
}

#[cfg(feature = "notify")]
#[tokio::test]
async fn a_registered_notifier_wins_over_the_stored_config() {
    let hook = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .respond_with(wiremock::ResponseTemplate::new(200))
        .mount(&hook)
        .await;
    let (col, ep) = start_grpc().await;
    col.set_down(true);
    let h = MemoryHistory::new(Duration::from_secs(60));
    let mut cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Grpc)));
    cfg.log_buffer.notify_after = Duration::ZERO;
    let ex = LogExport::from_config(&cfg);
    let specs: Vec<faucet_cli::notify::NotificationSpec> =
        serde_json::from_value(serde_json::json!([{
            "name": "hook",
            "on": ["log_export_failed"],
            "channel": { "type": "webhook", "config": { "url": format!("{}/r", hook.uri()) } }
        }]))
        .unwrap();
    let n = faucet_cli::notify::Notifier::from_specs(&specs)
        .unwrap()
        .unwrap();
    ex.register_notifier("reg", n);
    record_run(&h, "reg", "p", None).await;
    h.record_run_logs("reg", &lines_at(Duration::from_secs(10), 1, "a"))
        .await
        .unwrap();
    ex.ship_once(&h).await.unwrap();
    assert_eq!(hook.received_requests().await.unwrap().len(), 1);
    // Many runs over the byte bound: the oldest go first, across pages.
    let mut tight = cfg.clone();
    tight.log_buffer.max_bytes = 1;
    for i in 0..3 {
        let id = format!("bulk-{i}");
        record_run(&h, &id, "p", None).await;
        h.record_run_logs(&id, &lines_at(Duration::from_secs(100 - i), 1200, "b"))
            .await
            .unwrap();
    }
    let m = LogExport::from_config(&tight).maintain(&h).await.unwrap();
    assert!(m.dropped_max_bytes >= 3599, "{m:?}");
}

#[tokio::test]
async fn headers_ride_along_and_partial_success_counts_as_acknowledged() {
    let (grpc, gep) = start_grpc().await;
    let (http, hep, _srv) = start_http().await;
    for (col, ep, proto) in [
        (&grpc, gep.as_str(), faucet_core::OtelProtocol::Grpc),
        (&http, hep.as_str(), faucet_core::OtelProtocol::Http),
    ] {
        col.reject.store(true, std::sync::atomic::Ordering::SeqCst);
        let mut cfg = otel(ep, proto);
        cfg.headers.insert("X-Tenant".into(), "acme".into());
        let ex = faucet_cli::logship::otlp::OtlpLogExporter::new(&cfg).unwrap();
        let line = faucet_cli::logship::ShipLine {
            seq: 1,
            ts: chrono::Utc::now().to_rfc3339(),
            level: "INFO".into(),
            body: "b".into(),
            attrs: BTreeMap::new(),
        };
        assert_eq!(ex.export(&BTreeMap::new(), &[line]).await.unwrap(), 1);
        assert_eq!(col.request_count(), 1);
    }
    let sent = _srv.received_requests().await.unwrap();
    assert_eq!(
        sent[0].headers.get("x-tenant").map(|v| v.to_str().unwrap()),
        Some("acme")
    );
}

#[test]
fn zero_buffer_bounds_are_refused() {
    let mut a = args(0);
    a.log_buffer.log_buffer_max_age_secs = 0;
    assert!(ServeConfig::from_args(a).is_err());
    let mut a = args(0);
    a.log_buffer.log_buffer_max_bytes = 0;
    assert!(ServeConfig::from_args(a).is_err());
    let mut a = args(0);
    a.log_buffer.log_link_template = Some("  ".into());
    assert!(
        ServeConfig::from_args(a)
            .unwrap()
            .log_buffer
            .link_template
            .is_none()
    );
}

#[tokio::test]
async fn persisted_lines_reach_the_store_while_the_run_is_live() {
    let h: std::sync::Arc<dyn RunHistory> =
        std::sync::Arc::new(MemoryHistory::new(Duration::from_secs(60)));
    let hub = faucet_cli::serve::logs::LogHub::new();
    hub.enable_persistence(h.clone(), 2);
    let ts = chrono::Utc::now().to_rfc3339();
    let mut attrs = BTreeMap::new();
    attrs.insert("row".to_string(), "r9".to_string());
    hub.capture_with_attrs("live", "INFO", ts.clone(), "one".into(), attrs);
    hub.capture("live", "INFO", ts.clone(), "two".into());
    hub.capture("live", "INFO", ts, "three (over the cap)".into());
    let mut got = 0;
    for _ in 0..40 {
        got = h.list_run_logs("live", None, 10).await.unwrap().lines.len();
        if got == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(got, 2, "the periodic flush persists before the run ends");
    hub.finish("live");
    for _ in 0..40 {
        if h.log_ship_row("live")
            .await
            .unwrap()
            .is_some_and(|r| r.dropped == 1)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(h.log_ship_row("live").await.unwrap().unwrap().dropped, 1);
    let page = h.list_run_logs("live", None, 10).await.unwrap();
    assert_eq!(
        page.lines[0].attrs.get("row").map(String::as_str),
        Some("r9")
    );
}

async fn wait_for_async<F, Fut>(secs: u64, mut cond: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    while std::time::Instant::now() < deadline {
        if cond().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[cfg(all(feature = "notify", feature = "encryption"))]
#[tokio::test]
async fn a_sealed_runs_stored_notifications_are_unsealed_or_skipped() {
    use faucet_cli::serve::sealed;
    use faucet_cli::serve::vault::Vault;
    use std::sync::Arc;
    let hook = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .respond_with(wiremock::ResponseTemplate::new(200))
        .mount(&hook)
        .await;
    let (col, ep) = start_grpc().await;
    col.set_down(true);
    let mut cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Grpc)));
    cfg.log_buffer.notify_after = Duration::ZERO;
    let vault = Arc::new(Vault::new("log-export-vault-key-0123456789abcdef0123", &[]).unwrap());
    let url = format!("{}/sealed-hook", hook.uri());
    let plain = serde_json::json!({
        "version": 1,
        "notifications": [{
            "name": "hook", "on": ["log_export_failed"],
            "channel": { "type": "webhook", "config": { "url": url } }
        }]
    })
    .to_string();
    let sp = sealed::tokenize(&plain, std::slice::from_ref(&url))
        .unwrap()
        .unwrap();
    assert!(!sp.body().contains("sealed-hook"));

    let h = MemoryHistory::new(Duration::from_secs(60));
    for id in ["s-open", "s-nokey"] {
        let mut rec = RunRecord::queued(
            id.into(),
            Some("p".into()),
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        rec.config_body = Some(sp.body().to_string());
        h.upsert(&rec).await.unwrap();
        h.run_secrets_put(
            id,
            &vault.seal_for(
                &serde_json::json!({ "values": sp.values() }),
                &sealed::context(id),
            ),
        )
        .await
        .unwrap();
        h.record_run_logs(id, &lines_at(Duration::from_secs(10), 1, "a"))
            .await
            .unwrap();
    }

    let without_key = LogExport::from_config(&cfg);
    without_key.ship_once(&h).await.unwrap();
    assert!(
        hook.received_requests().await.unwrap().is_empty(),
        "no key: the fallback is skipped, never sent to a token"
    );

    let h2 = MemoryHistory::new(Duration::from_secs(60));
    let mut rec = RunRecord::queued(
        "s-open".into(),
        Some("p".into()),
        Default::default(),
        None,
        chrono::Utc::now(),
    );
    rec.config_body = Some(sp.body().to_string());
    h2.upsert(&rec).await.unwrap();
    h2.run_secrets_put(
        "s-open",
        &vault.seal_for(
            &serde_json::json!({ "values": sp.values() }),
            &sealed::context("s-open"),
        ),
    )
    .await
    .unwrap();
    h2.record_run_logs("s-open", &lines_at(Duration::from_secs(10), 1, "a"))
        .await
        .unwrap();
    let with_key = LogExport::from_config(&cfg);
    with_key.set_vault(Some(vault));
    with_key.ship_once(&h2).await.unwrap();
    let sent = hook.received_requests().await.unwrap();
    assert_eq!(sent.len(), 1, "the unsealed channel is notified");
    assert_eq!(sent[0].url.path(), "/sealed-hook");
}

async fn damage(path: &std::path::Path, sql: &str) {
    use sqlx::Connection as _;
    let mut conn = sqlx::SqliteConnection::connect(&format!("sqlite:{}", path.display()))
        .await
        .unwrap();
    let done = sqlx::query(sql).execute(&mut conn).await.unwrap();
    assert!(done.rows_affected() >= 1, "{sql}");
}

/// #1126: an unreadable delivery position is neither re-shipped from the
/// start nor held for ever. Whichever loop sees the row resets it once; the
/// lines it passes are counted as dropped and the run ships its new lines.
#[tokio::test]
async fn an_unreadable_delivery_position_is_reset_and_shipping_resumes() {
    let (col, ep) = start_grpc().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("h.db");
    let h = sqlite(&path, "a", Duration::from_secs(30)).await;
    let mut cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Grpc)));
    cfg.log_retention = Duration::from_secs(3600);
    let ex = LogExport::from_config(&cfg);

    record_run(&h, "high", "p", None).await;
    h.record_run_logs("high", &lines_at(Duration::from_secs(10), 3, "h"))
        .await
        .unwrap();
    ex.ship_with(&h, Duration::ZERO).await.unwrap();
    assert_eq!(col.records_where("serve_run_id", "high").len(), 3);
    damage(
        &path,
        "UPDATE faucet_serve_log_ship SET delivered_seq = 'zzz' WHERE run_id = 'high'",
    )
    .await;
    ex.ship_with(&h, Duration::ZERO).await.unwrap();
    assert_eq!(
        col.records_where("serve_run_id", "high").len(),
        3,
        "nothing is shipped again"
    );
    assert!(h.log_ship_row("high").await.unwrap().unwrap().damaged);
    let mut rec = h.get("high").await.unwrap().unwrap();
    rec.status = RunStatus::Completed;
    h.upsert(&rec).await.unwrap();
    h.log_ship_writer_done("high").await.unwrap();
    let m = ex.maintain(&h).await.unwrap();
    assert_eq!(m.dropped_position_lost, 3);
    assert_eq!(m.purged, 0, "the passed lines wait for retention");
    let row = h.log_ship_row("high").await.unwrap().unwrap();
    assert!(!row.damaged && row.owner.is_none());
    assert_eq!((row.dropped, row.notified_drop), (3, true));
    h.record_run_logs("high", &lines_at(Duration::ZERO, 2, "new"))
        .await
        .unwrap();
    ex.ship_with(&h, Duration::ZERO).await.unwrap();
    assert_eq!(col.records_where("serve_run_id", "high").len(), 5);
    let rec = h.get("high").await.unwrap().unwrap();
    let v = ex.view(&h, &rec).await;
    assert_eq!((v.dropped_lines, v.pending_lines), (3, 0));

    record_run(&h, "low", "p", None).await;
    h.record_run_logs("low", &lines_at(Duration::from_secs(10), 2, "l"))
        .await
        .unwrap();
    damage(
        &path,
        "UPDATE faucet_serve_log_ship SET delivered_seq = '!' WHERE run_id = 'low'",
    )
    .await;
    ex.ship_with(&h, Duration::ZERO).await.unwrap();
    assert!(
        col.records_where("serve_run_id", "low").is_empty(),
        "lines of unknown delivery are not sent again"
    );
    let row = h.log_ship_row("low").await.unwrap().unwrap();
    assert_eq!((row.damaged, row.dropped), (true, 0));
    h.log_ship_writer_done("low").await.unwrap();
    assert_eq!(ex.maintain(&h).await.unwrap().dropped_position_lost, 0);
    let mut rec = h.get("low").await.unwrap().unwrap();
    rec.status = RunStatus::Completed;
    h.upsert(&rec).await.unwrap();
    ex.ship_with(&h, Duration::ZERO).await.unwrap();
    let row = h.log_ship_row("low").await.unwrap().unwrap();
    assert_eq!((row.damaged, row.dropped), (false, 2));
    assert_eq!(ex.maintain(&h).await.unwrap().dropped_position_lost, 0);
}

/// #1126: a line whose stored sequence is unreadable is never exported; the
/// retention pass deletes and counts it, and the readable lines ship.
#[tokio::test]
async fn lines_with_an_unreadable_sequence_are_dropped_and_the_rest_ship() {
    let (col, ep) = start_grpc().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("h.db");
    let h = sqlite(&path, "a", Duration::from_secs(30)).await;
    let cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Grpc)));
    let ex = LogExport::from_config(&cfg);
    record_run(&h, "mix", "p", None).await;
    let lines = lines_at(Duration::from_secs(10), 4, "m");
    h.record_run_logs("mix", &lines).await.unwrap();
    damage(
        &path,
        &format!(
            "UPDATE faucet_serve_run_logs SET seq = 'not-a-seq' WHERE run_id = 'mix' AND seq = '{:020}'",
            lines[1].seq
        ),
    )
    .await;
    ex.ship_with(&h, Duration::ZERO).await.unwrap();
    assert_eq!(col.records_where("serve_run_id", "mix").len(), 3);
    let rec = h.get("mix").await.unwrap().unwrap();
    assert_eq!(ex.view(&h, &rec).await.pending_lines, 0);
    let m = ex.maintain(&h).await.unwrap();
    assert_eq!((m.dropped_position_lost, m.purged), (1, 1));
    assert_eq!(h.log_ship_row("mix").await.unwrap().unwrap().dropped, 1);
    assert_eq!(ex.maintain(&h).await.unwrap().dropped_position_lost, 0);
}

/// #1168 R303: a shipping pass cut between claim and release (the shutdown
/// flush's timeout drops the future) leaves no lease behind: the exit path
/// releases it, and a peer ships the run at once instead of waiting out the TTL.
#[tokio::test]
async fn a_cut_shipping_pass_releases_its_lease_at_exit() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cut.db");
    let a = sqlite(&db, "instance-a", Duration::from_secs(300)).await;
    let b = sqlite(&db, "instance-b", Duration::from_secs(300)).await;
    record_run(&a, "run", "orders", None).await;
    a.record_run_logs("run", &lines_at(Duration::from_secs(10), 3, "line"))
        .await
        .unwrap();
    // A collector that answers far too slowly for the flush grace.
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_delay(Duration::from_secs(20)))
        .mount(&server)
        .await;
    let mut cfg = export_config(Some(otel(&server.uri(), faucet_core::OtelProtocol::Http)));
    cfg.lease_ttl = Duration::from_secs(300);
    let ex = LogExport::from_config(&cfg);
    faucet_cli::serve::log_export::final_flush(&ex, &a, Duration::from_millis(400)).await;
    assert!(ex.held_runs().is_empty(), "{:?}", ex.held_runs());
    let row = a.log_ship_row("run").await.unwrap().unwrap();
    assert!(row.owner.is_none(), "the lease was released: {row:?}");
    assert!(
        b.log_ship_claim("run", Duration::from_secs(300))
            .await
            .unwrap(),
        "a peer claims the run without waiting for the TTL"
    );
}

/// A normal pass leaves nothing held.
#[tokio::test]
async fn a_normal_pass_leaves_no_lease_held() {
    let h = MemoryHistory::new(Duration::from_secs(60));
    record_run(&h, "run", "orders", None).await;
    h.record_run_logs("run", &lines_at(Duration::from_secs(10), 2, "line"))
        .await
        .unwrap();
    let (_col, ep) = start_grpc().await;
    let ex = LogExport::from_config(&export_config(Some(otel(
        &ep,
        faucet_core::OtelProtocol::Grpc,
    ))));
    assert_eq!(ex.ship_once(&h).await.unwrap().shipped, 2);
    assert!(ex.held_runs().is_empty());
}

/// #1168 R299: two instances log one run; A registers its writer when the run
/// opens and holds its writer back; B persists and ships a newer line. B's pass
/// does not advance past A's registered floor, and once A's older line is
/// stored it is exported exactly once, in order.
#[tokio::test]
async fn a_run_opened_on_one_instance_holds_delivery_back_before_its_first_line() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("open.db");
    let a = std::sync::Arc::new(sqlite(&db, "instance-a", Duration::from_secs(30)).await);
    let b = sqlite(&db, "instance-b", Duration::from_secs(30)).await;
    let (col, ep) = start_grpc().await;
    let ex = LogExport::from_config(&export_config(Some(otel(
        &ep,
        faucet_core::OtelProtocol::Grpc,
    ))));
    let hub = faucet_cli::serve::logs::LogHub::new();
    hub.enable_persistence(a.clone(), 100);
    hub.open_run("run").await;
    let mark = b
        .log_ship_writer_floor("run", Duration::from_secs(30))
        .await
        .unwrap()
        .expect("A registered before logging");
    // Keys after A's registered mark: A may still write the older one, B has
    // already stored the newer one.
    let a_older = mark + (50 << 12);
    let b_newer = mark + (100 << 12);
    b.record_run_logs("run", &[line(b_newer, "b-newer")])
        .await
        .unwrap();
    assert_eq!(
        b.log_ship_writer_floor("run", Duration::from_secs(30))
            .await
            .unwrap(),
        Some(mark),
        "A's mark, not B's newer line, is the floor"
    );
    assert_eq!(
        ex.ship_with(&b, Duration::ZERO).await.unwrap().shipped,
        0,
        "B's newer line stays behind A's registered floor"
    );
    // A's older line is stored late; A is done.
    a.record_run_logs("run", &[line(a_older, "a-older")])
        .await
        .unwrap();
    a.log_ship_writer_done("run").await.unwrap();
    assert_eq!(ex.ship_with(&b, Duration::ZERO).await.unwrap().shipped, 2);
    let bodies: Vec<String> = col.records().iter().map(|r| r.body.clone()).collect();
    assert_eq!(bodies.len(), 2, "{bodies:?}");
    assert!(
        bodies[0].contains("a-older") && bodies[1].contains("b-newer"),
        "{bodies:?}"
    );
    hub.shutdown_persistence(Duration::from_secs(5)).await;
}

/// A history that answers the delivery-lease calls from a real in-memory
/// store, except where told to fail or stall.
struct ShipFaults {
    inner: MemoryHistory,
    claim: ClaimMode,
    row_fails: bool,
    release_fails: bool,
}

#[derive(Clone, Copy)]
enum ClaimMode {
    Pass,
    Fail,
    Stall,
}

#[async_trait::async_trait]
impl RunHistory for ShipFaults {
    async fn claim_idempotency(
        &self,
        k: &str,
        f: &str,
        r: &str,
        w: Duration,
    ) -> Result<faucet_cli::serve::history::Claim, faucet_cli::serve::history::HistoryError> {
        self.inner.claim_idempotency(k, f, r, w).await
    }
    async fn upsert(
        &self,
        rec: &RunRecord,
    ) -> Result<(), faucet_cli::serve::history::HistoryError> {
        self.inner.upsert(rec).await
    }
    async fn get(
        &self,
        id: &str,
    ) -> Result<Option<RunRecord>, faucet_cli::serve::history::HistoryError> {
        self.inner.get(id).await
    }
    async fn list(
        &self,
        f: &faucet_cli::serve::history::ListFilter,
    ) -> Result<faucet_cli::serve::history::ListPage, faucet_cli::serve::history::HistoryError>
    {
        self.inner.list(f).await
    }
    async fn delete(
        &self,
        id: &str,
    ) -> Result<faucet_cli::serve::history::DeleteOutcome, faucet_cli::serve::history::HistoryError>
    {
        self.inner.delete(id).await
    }
    async fn purge_expired(
        &self,
        d: Duration,
    ) -> Result<usize, faucet_cli::serve::history::HistoryError> {
        self.inner.purge_expired(d).await
    }
    async fn recover_orphans(&self) -> Result<usize, faucet_cli::serve::history::HistoryError> {
        Ok(0)
    }
    fn degraded(&self) -> bool {
        false
    }
    async fn log_ship_rows(
        &self,
        pending_only: bool,
    ) -> Result<Vec<faucet_cli::serve::history::LogShipRow>, faucet_cli::serve::history::HistoryError>
    {
        self.inner.log_ship_rows(pending_only).await
    }
    async fn log_ship_row(
        &self,
        run_id: &str,
    ) -> Result<
        Option<faucet_cli::serve::history::LogShipRow>,
        faucet_cli::serve::history::HistoryError,
    > {
        if self.row_fails {
            return Err(faucet_cli::serve::history::HistoryError::Backend(
                "row read failed".into(),
            ));
        }
        self.inner.log_ship_row(run_id).await
    }
    async fn log_ship_claim(
        &self,
        run_id: &str,
        ttl: Duration,
    ) -> Result<bool, faucet_cli::serve::history::HistoryError> {
        match self.claim {
            ClaimMode::Pass => self.inner.log_ship_claim(run_id, ttl).await,
            ClaimMode::Fail => Err(faucet_cli::serve::history::HistoryError::Backend(
                "claim failed".into(),
            )),
            ClaimMode::Stall => {
                std::future::pending::<()>().await;
                unreachable!()
            }
        }
    }
    async fn log_ship_release(
        &self,
        run_id: &str,
    ) -> Result<(), faucet_cli::serve::history::HistoryError> {
        if self.release_fails {
            return Err(faucet_cli::serve::history::HistoryError::Backend(
                "release failed".into(),
            ));
        }
        self.inner.log_ship_release(run_id).await
    }
}

async fn faulty(claim: ClaimMode, row_fails: bool, release_fails: bool) -> ShipFaults {
    let inner = MemoryHistory::new(Duration::from_secs(60));
    record_run(&inner, "run", "orders", None).await;
    inner
        .record_run_logs("run", &lines_at(Duration::from_secs(10), 2, "line"))
        .await
        .unwrap();
    ShipFaults {
        inner,
        claim,
        row_fails,
        release_fails,
    }
}

/// A failing lease claim or delivery-row read ends the pass with that error
/// and leaves nothing held.
#[tokio::test]
async fn a_failed_claim_or_row_read_ends_the_pass_and_holds_nothing() {
    let (_col, ep) = start_grpc().await;
    let cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Grpc)));
    let ex = LogExport::from_config(&cfg);

    let claim_fails = faulty(ClaimMode::Fail, false, false).await;
    let err = ex.ship_once(&claim_fails).await.unwrap_err();
    assert!(err.to_string().contains("claim failed"), "{err}");
    assert!(ex.held_runs().is_empty(), "{:?}", ex.held_runs());

    let row_fails = faulty(ClaimMode::Pass, true, false).await;
    let err = ex.ship_once(&row_fails).await.unwrap_err();
    assert!(err.to_string().contains("row read failed"), "{err}");
    assert!(ex.held_runs().is_empty(), "{:?}", ex.held_runs());
}

/// A pass cut while its claim is in flight leaves a hold; the shutdown flush
/// releases it, and a failing release is logged, not fatal.
#[tokio::test]
async fn the_shutdown_flush_releases_a_hold_a_cut_pass_left_even_when_release_fails() {
    let (_col, ep) = start_grpc().await;
    let cfg = export_config(Some(otel(&ep, faucet_core::OtelProtocol::Grpc)));
    let ex = LogExport::from_config(&cfg);
    let h = faulty(ClaimMode::Stall, false, true).await;
    faucet_cli::serve::log_export::final_flush(&ex, &h, Duration::from_millis(300)).await;
    assert!(
        ex.held_runs().is_empty(),
        "the hold is dropped from the books: {:?}",
        ex.held_runs()
    );
}

/// Two passes over one run overlap (the shipper beside the shutdown flush):
/// the lease is re-entrant, each pass drops only its own hold, and nothing is
/// left held.
#[tokio::test]
async fn overlapping_passes_each_drop_only_their_own_hold() {
    let h = MemoryHistory::new(Duration::from_secs(60));
    record_run(&h, "run", "orders", None).await;
    h.record_run_logs("run", &lines_at(Duration::from_secs(10), 2, "line"))
        .await
        .unwrap();
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_delay(Duration::from_millis(400)))
        .mount(&server)
        .await;
    let ex = LogExport::from_config(&export_config(Some(otel(
        &server.uri(),
        faucet_core::OtelProtocol::Http,
    ))));
    let (a, b) = tokio::join!(ex.ship_once(&h), ex.ship_once(&h));
    a.unwrap();
    b.unwrap();
    assert!(ex.held_runs().is_empty(), "{:?}", ex.held_runs());
}
