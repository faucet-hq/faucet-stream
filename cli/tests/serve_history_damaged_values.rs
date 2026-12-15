//! A stored number that is no number (#1126): it reads as the value that
//! causes no side effect (or the read is refused), it is named once in the
//! log, and every read of it is counted.
#![cfg(feature = "serve-history-sqlite")]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use faucet_cli::serve::history::sqlite::SqliteHistory;
use faucet_cli::serve::history::templates::{DeprecationRecord, TemplateDraft, TemplateId};
use faucet_cli::serve::history::{
    InstanceHeartbeat, RunHistory, RunLogLine, RunRecord, RunStatus, ShardInsert, sql,
};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use sqlx::{Connection as _, Row as _};
use tracing_subscriber::layer::SubscriberExt as _;

const VALUES: &str = "faucet_serve_history_unparseable_values_total";

struct Db {
    _dir: tempfile::TempDir,
    url: String,
    store: SqliteHistory,
}

async fn connect(url: &str, instance: &str, lease: Duration) -> SqliteHistory {
    SqliteHistory::connect(url, Duration::from_secs(3600), lease, instance.to_string())
        .await
        .unwrap()
}

async fn db_with(lease: Duration) -> Db {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("h.db").display());
    let store = connect(&url, "inst", lease).await;
    Db {
        _dir: dir,
        url,
        store,
    }
}

async fn db() -> Db {
    db_with(Duration::from_secs(3600)).await
}

impl Db {
    async fn execute(&self, sql: &str) -> u64 {
        let mut conn = sqlx::SqliteConnection::connect(&self.url).await.unwrap();
        sqlx::query(sql)
            .execute(&mut conn)
            .await
            .unwrap()
            .rows_affected()
    }

    async fn damage(&self, sql: &str) {
        assert!(self.execute(sql).await >= 1, "{sql}");
    }

    async fn connected(&self) -> Arc<dyn RunHistory> {
        use faucet_cli::serve::{config::HistoryBackendSpec, history};
        history::connect(
            &HistoryBackendSpec::Sqlite(self.url.clone()),
            Duration::from_secs(3600),
            Duration::from_secs(60),
            "history",
        )
        .await
        .unwrap()
    }

    async fn text(&self, sql: &str) -> Option<String> {
        let mut conn = sqlx::SqliteConnection::connect(&self.url).await.unwrap();
        let row = sqlx::query(sql).fetch_one(&mut conn).await.unwrap();
        row.try_get::<Option<String>, _>(0).unwrap()
    }
}

#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

struct Message(String);

impl tracing::field::Visit for Message {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if *event.metadata().level() != tracing::Level::WARN {
            return;
        }
        let mut m = Message(String::new());
        event.record(&mut m);
        if m.0.starts_with("run history:") {
            self.0.lock().unwrap().push(m.0);
        }
    }
}

/// What two reads of a damaged value did.
struct Seen<T> {
    value: T,
    /// The damage warnings logged.
    warnings: Vec<String>,
    /// Reads counted under the table and column.
    counted: u64,
}

/// Run `read` twice: both reads agree, and the warnings and the counter of
/// `table` / `column` are returned.
fn read_twice<T: PartialEq + std::fmt::Debug>(
    table: &str,
    column: &str,
    read: impl Fn() -> T,
) -> Seen<T> {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let warnings = Warnings::default();
    let subscriber = tracing_subscriber::registry().with(warnings.clone());
    let (first, second) = tracing::subscriber::with_default(subscriber, || {
        metrics::with_local_recorder(&recorder, || (read(), read()))
    });
    assert_eq!(first, second, "the reading must not change between reads");
    let counted = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| {
            let labels: BTreeMap<_, _> = key.key().labels().map(|l| (l.key(), l.value())).collect();
            key.key().name() == VALUES
                && labels.get("table") == Some(&table)
                && labels.get("column") == Some(&column)
        })
        .map(|(.., value)| match value {
            DebugValue::Counter(n) => n,
            other => panic!("{other:?}"),
        })
        .sum();
    let warnings = warnings.0.lock().unwrap().clone();
    Seen {
        value: first,
        warnings,
        counted,
    }
}

fn block<F: std::future::Future>(f: F) -> F::Output {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(f))
}

fn line(seq: u64) -> RunLogLine {
    RunLogLine {
        seq,
        ts: Utc::now().to_rfc3339(),
        level: "INFO".into(),
        line: format!("line {seq}"),
        attrs: Default::default(),
    }
}

fn draft(id: &str) -> TemplateDraft {
    TemplateDraft {
        id: TemplateId::parse(id).unwrap(),
        name: Some(id.to_string()),
        description: None,
        body: format!("version: 1\nname: {id}\n"),
        format: faucet_cli::serve::load::ConfigFormat::Yaml,
        params: Default::default(),
        created_by: None,
        kind: faucet_cli::hub::TemplateKind::Pipeline,
    }
}

async fn sharded_run(h: &SqliteHistory, id: &str, sizes: &[Option<u64>]) {
    let mut parent = RunRecord::queued(id.into(), None, BTreeMap::new(), None, Utc::now());
    parent.status = RunStatus::Sharded;
    parent.config_body = Some("version: 1".into());
    h.upsert(&parent).await.unwrap();
    let shards: Vec<ShardInsert> = sizes
        .iter()
        .enumerate()
        .map(|(i, size)| ShardInsert {
            shard_id: i.to_string(),
            descriptor: serde_json::json!({}),
            size_estimate: *size,
        })
        .collect();
    h.insert_shards(id, &shards).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_delivery_position_is_reset_once_under_the_lease() {
    let db = db().await;
    let s = db.connected().await;
    s.record_run_logs("dp", &[line(1), line(2), line(3)])
        .await
        .unwrap();
    db.damage("UPDATE faucet_serve_log_ship SET delivered_seq = 'zzz' WHERE run_id = 'dp'")
        .await;

    let seen = read_twice("log_ship", "delivered_seq", || {
        block(s.log_ship_row("dp")).unwrap().unwrap()
    });
    assert!(seen.value.damaged);
    assert_eq!(
        seen.value.delivered_seq, None,
        "never read as a position that was acknowledged"
    );
    assert_eq!(seen.warnings.len(), 1, "{:?}", seen.warnings);
    assert_eq!(seen.counted, 2);

    let unowned = s.log_ship_repair("dp").await.unwrap();
    assert!(!unowned.position_reset);
    assert_eq!(
        db.text("SELECT delivered_seq FROM faucet_serve_log_ship WHERE run_id = 'dp'")
            .await
            .as_deref(),
        Some("zzz")
    );

    assert!(
        s.log_ship_claim("dp", Duration::from_secs(60))
            .await
            .unwrap()
    );
    assert!(!s.log_ship_repair("dp").await.unwrap().position_reset);
    s.record_run_logs("dp", &[line(0)]).await.unwrap();
    s.log_ship_writer_done("dp").await.unwrap();
    db.damage("UPDATE faucet_serve_log_ship SET lease_expires_at = '1970-01-01T00:00:00.000000Z' WHERE run_id = 'dp'")
        .await;
    assert!(!s.log_ship_repair("dp").await.unwrap().position_reset);
    assert!(
        s.log_ship_claim("dp", Duration::from_secs(60))
            .await
            .unwrap()
    );
    let done = s.log_ship_repair("dp").await.unwrap();
    assert!(done.position_reset);
    assert_eq!(done.lost_lines, 4, "the buffered lines are counted");
    let row = s.log_ship_row("dp").await.unwrap().unwrap();
    assert!(!row.damaged);
    assert_eq!(row.delivered_seq, Some(3));
    assert_eq!(row.dropped, 4);
    assert!(
        row.delivered_at.is_some(),
        "retention can purge the passed lines"
    );
    assert_eq!(
        s.log_ship_repair("dp").await.unwrap(),
        Default::default(),
        "a repaired row is left alone"
    );

    s.record_run_logs("dp", &[line(4)]).await.unwrap();
    let next = s.list_run_logs("dp", row.delivered_seq, 10).await.unwrap();
    assert_eq!(
        next.lines.iter().map(|l| l.seq).collect::<Vec<_>>(),
        vec![4]
    );
    assert!(s.log_ship_ack("dp", 4).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_total_is_recomputed_from_the_buffered_lines() {
    let db = db().await;
    let s = &db.store;
    s.record_run_logs("tot", &[line(5), line(9)]).await.unwrap();
    db.damage("UPDATE faucet_serve_log_ship SET total_seq = '9' WHERE run_id = 'tot'")
        .await;
    let seen = read_twice("log_ship", "total_seq", || {
        block(s.log_ship_row("tot")).unwrap().unwrap()
    });
    assert!(
        seen.value.damaged,
        "an unpadded sequence compares wrongly as text"
    );
    assert_eq!(seen.value.total_seq, 0);
    assert_eq!((seen.warnings.len(), seen.counted), (1, 2));

    assert!(
        s.log_ship_claim("tot", Duration::from_secs(60))
            .await
            .unwrap()
    );
    let done = s.log_ship_repair("tot").await.unwrap();
    assert!(done.total_reset && !done.position_reset);
    let row = s.log_ship_row("tot").await.unwrap().unwrap();
    assert_eq!((row.total_seq, row.damaged, row.dropped), (9, false, 0));
    assert_eq!(row.delivered_seq, None, "nothing was passed over");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_dropped_count_reads_zero_and_the_next_drop_replaces_it() {
    let db = db().await;
    let s = &db.store;
    s.record_run_logs("dr", &[line(1), line(2)]).await.unwrap();
    s.log_ship_add_dropped("dr", 2).await.unwrap();
    s.log_ship_add_dropped("dr", 3).await.unwrap();
    assert_eq!(
        s.log_ship_row("dr").await.unwrap().unwrap().dropped,
        5,
        "a readable count still adds"
    );

    db.damage("UPDATE faucet_serve_log_ship SET dropped = 'many' WHERE run_id = 'dr'")
        .await;
    let seen = read_twice("log_ship", "dropped", || {
        block(s.log_ship_row("dr")).unwrap().unwrap()
    });
    assert_eq!(seen.value.dropped, 0);
    assert!(!seen.value.damaged, "delivery does not wait on this figure");
    assert_eq!((seen.warnings.len(), seen.counted), (1, 2));

    assert!(
        s.log_ship_claim("dr", Duration::from_secs(60))
            .await
            .unwrap()
    );
    s.log_ship_add_dropped("dr", 4).await.unwrap();
    assert!(s.log_ship_ack("dr", 2).await.unwrap());
    let row = s.log_ship_row("dr").await.unwrap().unwrap();
    assert_eq!((row.dropped, row.delivered_seq), (4, Some(2)));
    s.log_ship_add_dropped("dr", u64::MAX).await.unwrap();
    s.log_ship_add_dropped("dr", 1).await.unwrap();
    assert_eq!(
        s.log_ship_row("dr").await.unwrap().unwrap().dropped,
        999_999_999_999_999_999
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_lease_is_cleared_and_a_live_one_is_not() {
    let db = db().await;
    let a = &db.store;
    let b = connect(&db.url, "peer", Duration::from_secs(3600)).await;
    a.record_run_logs("stuck", &[line(1)]).await.unwrap();
    a.record_run_logs("live", &[line(1)]).await.unwrap();
    for run in ["stuck", "live"] {
        assert!(
            a.log_ship_claim(run, Duration::from_secs(600))
                .await
                .unwrap()
        );
    }
    let live = db
        .text("SELECT lease_expires_at FROM faucet_serve_log_ship WHERE run_id = 'live'")
        .await;
    db.damage(
        "UPDATE faucet_serve_log_ship SET lease_expires_at = '~never' WHERE run_id = 'stuck'",
    )
    .await;
    assert!(
        !b.log_ship_claim("stuck", Duration::from_secs(60))
            .await
            .unwrap(),
        "the stored text never compares as expired"
    );

    let rows = b.log_ship_rows(false).await.unwrap();
    assert!(
        rows.iter()
            .all(|r| r.lease_expires_at.is_none() || r.run_id == "live")
    );
    assert_eq!(
        db.text("SELECT lease_expires_at FROM faucet_serve_log_ship WHERE run_id = 'stuck'")
            .await,
        None
    );
    assert_eq!(
        db.text("SELECT lease_expires_at FROM faucet_serve_log_ship WHERE run_id = 'live'")
            .await,
        live,
        "a readable lease is left alone"
    );
    assert!(
        b.log_ship_claim("stuck", Duration::from_secs(60))
            .await
            .unwrap()
    );
    assert!(
        !b.log_ship_claim("live", Duration::from_secs(60))
            .await
            .unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_writer_watermark_holds_delivery_until_the_writer_marks_again() {
    let db = db().await;
    let s = &db.store;
    let peer = connect(&db.url, "peer", Duration::from_secs(3600)).await;
    s.record_run_logs("w", &[line(7)]).await.unwrap();
    peer.log_ship_writer_mark("w", 50).await.unwrap();
    db.damage(
        "UPDATE faucet_serve_log_writers SET persisted_seq = 'zz' \
         WHERE run_id = 'w' AND instance = 'peer'",
    )
    .await;
    let seen = read_twice("log_writers", "persisted_seq", || {
        block(s.log_ship_writer_floor("w", Duration::from_secs(120))).unwrap()
    });
    assert_eq!(
        seen.value,
        Some(0),
        "nothing is known persisted, so nothing is acknowledged past it"
    );
    assert_eq!((seen.warnings.len(), seen.counted), (1, 2));

    peer.log_ship_writer_mark("w", 60).await.unwrap();
    assert_eq!(
        s.log_ship_writer_floor("w", Duration::from_secs(120))
            .await
            .unwrap(),
        Some(7),
        "the writer's next mark replaces the unreadable one"
    );
    peer.log_ship_writer_mark("w", 55).await.unwrap();
    assert_eq!(
        db.text(
            "SELECT persisted_seq FROM faucet_serve_log_writers \
             WHERE run_id = 'w' AND instance = 'peer'"
        )
        .await,
        Some(sql::pad_seq(60)),
        "a readable watermark still only rises"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn lines_with_a_damaged_sequence_are_skipped_counted_and_deleted() {
    let db = db().await;
    let s = db.connected().await;
    let good: Vec<RunLogLine> = (1..=6).map(line).collect();
    s.record_run_logs("lg", &good).await.unwrap();
    for (seq, bad) in [
        (1, "'!a'"),
        (2, "'!b'"),
        (3, "'00000' || char(0) || 'abcdefghijklmn'"),
    ] {
        db.damage(&format!(
            "UPDATE faucet_serve_run_logs SET seq = {bad} WHERE run_id = 'lg' AND seq = '{}'",
            sql::pad_seq(seq)
        ))
        .await;
    }

    let seen = read_twice("run_logs", "seq", || {
        block(s.list_run_logs("lg", None, 2))
            .unwrap()
            .lines
            .iter()
            .map(|l| l.seq)
            .collect::<Vec<_>>()
    });
    assert_eq!(
        seen.value,
        vec![4, 5],
        "a page of unreadable keys does not end the listing"
    );
    assert_eq!(seen.warnings.len(), 1, "one warning per run, not per line");
    assert_eq!(seen.counted, 6, "three lines, read twice");

    let stats = s.run_log_stats("lg", None, None).await.unwrap();
    assert_eq!(
        (stats.lines, stats.min_seq, stats.max_seq),
        (3, Some(4), Some(6)),
        "a line that can never ship is not pending"
    );

    assert_eq!(s.delete_damaged_run_logs("lg").await.unwrap(), 0);
    assert!(
        s.log_ship_claim("lg", Duration::from_secs(60))
            .await
            .unwrap()
    );
    db.execute(
        "CREATE TRIGGER refuse_drop_count BEFORE UPDATE OF dropped ON faucet_serve_log_ship
         BEGIN SELECT RAISE(ABORT, 'test interruption'); END",
    )
    .await;
    assert!(s.delete_damaged_run_logs("lg").await.is_err());
    assert_eq!(
        db.text("SELECT CAST(COUNT(*) AS TEXT) FROM faucet_serve_run_logs WHERE run_id = 'lg'")
            .await
            .as_deref(),
        Some("6")
    );
    db.execute("DROP TRIGGER refuse_drop_count").await;
    assert_eq!(s.delete_damaged_run_logs("lg").await.unwrap(), 3);
    assert_eq!(s.log_ship_row("lg").await.unwrap().unwrap().dropped, 3);
    assert_eq!(s.delete_damaged_run_logs("lg").await.unwrap(), 0);
    assert_eq!(
        s.list_run_logs("lg", None, 10).await.unwrap().lines.len(),
        3
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shard_with_a_damaged_attempt_count_is_failed_not_retried() {
    let db = db_with(Duration::ZERO).await;
    let s = &db.store;
    sharded_run(s, "sh", &[Some(1), Some(1)]).await;
    let pools = faucet_cli::serve::pools::default_only();
    assert_eq!(s.claim_shards(10, &pools).await.unwrap().len(), 2);
    db.damage(
        "UPDATE faucet_serve_shards SET attempt = 'two' WHERE run_id = 'sh' AND shard_id = '0'",
    )
    .await;

    let recorder = DebuggingRecorder::new();
    let report = metrics::with_local_recorder(&recorder, || block(s.reclaim_shards(5))).unwrap();
    assert_eq!(
        (report.failed, report.requeued),
        (1, 1),
        "the unreadable count is at the limit; the readable one retries"
    );
    let progress = s.shard_progress("sh").await.unwrap();
    assert_eq!((progress.failed, progress.pending), (1, 1));
    let counted: u64 = recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| {
            key.key().name() == VALUES && key.key().labels().any(|l| l.value() == "attempt")
        })
        .map(|(.., v)| match v {
            DebugValue::Counter(n) => n,
            other => panic!("{other:?}"),
        })
        .sum();
    assert_eq!(counted, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_size_estimate_orders_last_and_does_not_fail_the_claim() {
    let db = db().await;
    let s = &db.store;
    sharded_run(s, "sz", &[Some(5), Some(9), Some(7)]).await;
    db.damage("UPDATE faucet_serve_shards SET size_estimate = 'big' WHERE shard_id = '1'")
        .await;
    let claimed = s
        .claim_shards(10, &faucet_cli::serve::pools::default_only())
        .await
        .unwrap();
    assert_eq!(
        claimed
            .iter()
            .map(|c| c.shard_id.as_str())
            .collect::<Vec<_>>(),
        vec!["2", "0", "1"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn damaged_member_numbers_read_as_zero_or_absent() {
    let db = db().await;
    let s = &db.store;
    s.heartbeat_instance(&InstanceHeartbeat {
        started_at: Utc::now(),
        listen: None,
        max_concurrent: 4,
        in_flight: 2,
        state_format: faucet_core::state_version::STATE_FORMAT,
        pools: faucet_cli::serve::pools::default_only(),
        capabilities: Vec::new(),
        clock_offset_ms: Some(12),
    })
    .await
    .unwrap();
    db.damage("UPDATE faucet_serve_instances SET max_concurrent = 'x', in_flight = ''")
        .await;
    db.damage(
        "UPDATE faucet_serve_instance_caps SET state_format = 'v2', clock_offset_ms = 'soon'",
    )
    .await;
    for column in [
        "max_concurrent",
        "in_flight",
        "state_format",
        "clock_offset_ms",
    ] {
        let seen = read_twice("instances", column, || {
            block(s.live_instances(Duration::from_secs(60)))
                .unwrap()
                .into_iter()
                .map(|m| {
                    (
                        m.max_concurrent,
                        m.in_flight,
                        m.state_format,
                        m.clock_offset_ms,
                    )
                })
                .collect::<Vec<_>>()
        });
        assert_eq!(
            seen.value,
            vec![(0, 0, 0, None)],
            "state format 0 keeps the cluster on the format every member reads"
        );
        assert_eq!(seen.counted, 2, "{column}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_statistics_count_leaves_the_point_out() {
    use faucet_cli::serve::history::catalog::{
        CatalogListFilter, CatalogUpdate, DatasetObservation, DatasetRole,
    };
    let db = db().await;
    let s = &db.store;
    let obs = |uri: &str, role| DatasetObservation {
        uri: uri.into(),
        kind: "csv".into(),
        role,
        schema: None,
        records: 7,
    };
    for run in ["r1", "r2"] {
        s.catalog_record(&CatalogUpdate {
            run_id: run.into(),
            pipeline: "p".into(),
            row: "default".into(),
            recorded_at: Utc::now(),
            sources: vec![obs("csv://a", DatasetRole::Source)],
            sink: obs("csv://b", DatasetRole::Sink),
            column_lineage: None,
        })
        .await
        .unwrap();
    }
    let listed = s
        .catalog_list_datasets(&CatalogListFilter {
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let id = listed
        .datasets
        .iter()
        .find(|d| d.uri == "csv://b")
        .unwrap()
        .id
        .clone();
    db.damage(&format!(
        "UPDATE faucet_catalog_stats SET records = 'lots' \
         WHERE dataset_id = '{id}' AND run_id = 'r1'"
    ))
    .await;
    let seen = read_twice("catalog_stats", "records", || {
        block(s.catalog_get_dataset(&id))
            .unwrap()
            .unwrap()
            .stats
            .into_iter()
            .map(|p| (p.run_id, p.records))
            .collect::<Vec<_>>()
    });
    assert_eq!(
        seen.value,
        vec![("r2".to_string(), 7)],
        "never shown as an empty run"
    );
    assert_eq!((seen.warnings.len(), seen.counted), (1, 2));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_schema_version_refuses_to_start() {
    use faucet_cli::serve::config::HistoryBackendSpec;
    let db = db().await;
    db.damage("UPDATE faucet_serve_schema SET version = 'ten' WHERE id = 'schema'")
        .await;
    let err = SqliteHistory::connect(
        &db.url,
        Duration::from_secs(3600),
        Duration::from_secs(30),
        "again".into(),
    )
    .await
    .err()
    .expect("a version that is no number is refused");
    assert!(sql::schema_version_damaged(&err), "{err}");
    assert!(!err.is_retriable());
    let text = err.to_string();
    assert!(text.contains("'ten'"), "{text}");
    assert!(
        text.contains("UPDATE faucet_serve_schema SET version='<N>' WHERE id='schema'"),
        "{text}"
    );

    let started = faucet_cli::serve::history::connect(
        &HistoryBackendSpec::Sqlite(db.url.clone()),
        Duration::from_secs(3600),
        Duration::from_secs(30),
        "again",
    )
    .await;
    let refusal = started.err().expect("startup is refused").to_string();
    assert!(refusal.contains("is not a number"), "{refusal}");
    assert_eq!(
        db.text("SELECT version FROM faucet_serve_schema WHERE id = 'schema'")
            .await
            .as_deref(),
        Some("ten"),
        "the stored text is left for the operator"
    );

    db.damage(&format!(
        "UPDATE faucet_serve_schema SET version = '{}' WHERE id = 'schema'",
        sql::SCHEMA_VERSION
    ))
    .await;
    connect(&db.url, "again", Duration::from_secs(30)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_oldest_readable_version_is_restamped() {
    let db = db().await;
    db.damage("UPDATE faucet_serve_schema SET version = 'six' WHERE id = 'min_readable'")
        .await;
    let seen = read_twice("schema", "version", || {
        block(SqliteHistory::connect(
            &db.url,
            Duration::from_secs(3600),
            Duration::from_secs(30),
            "again".into(),
        ))
        .is_ok()
    });
    assert!(seen.value);
    assert_eq!(seen.counted, 1, "the first connect repairs it");
    assert_eq!(seen.warnings.len(), 1);
    assert_eq!(
        db.text("SELECT version FROM faucet_serve_schema WHERE id = 'min_readable'")
            .await,
        Some(sql::MIN_READABLE_SCHEMA.to_string())
    );
    assert_eq!(
        db.text("SELECT version FROM faucet_serve_schema WHERE id = 'schema'")
            .await,
        Some(sql::SCHEMA_VERSION.to_string())
    );
}

/// A template with two versions, one launched, a channel, a retired version.
async fn template(s: &SqliteHistory, id: &str) {
    for _ in 0..2 {
        s.template_register(&draft(id)).await.unwrap();
    }
    s.template_launch(id, 1, Some("ci"), None).await.unwrap();
    s.template_set_tag(id, "prod", 1, None).await.unwrap();
    let marker = DeprecationRecord {
        deprecated_at: Utc::now(),
        deprecated_by: Some("admin".into()),
        reason: None,
    };
    s.template_set_version_deprecation(id, 2, Some(&marker))
        .await
        .unwrap();
}

/// The refusal of a read of one template names the row, the column and the
/// stored text.
fn refused<T: std::fmt::Debug>(
    read: Result<T, faucet_cli::serve::history::HistoryError>,
    row: &str,
    stored: &str,
) {
    let err = read.expect_err("the read is refused");
    assert!(sql::stored_number_damaged(&err), "{err}");
    let text = err.to_string();
    assert!(text.contains(row) && text.contains(stored), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_template_with_a_damaged_number_is_refused_not_resolved() {
    let db = db().await;
    let s = &db.store;

    template(s, "launches").await;
    db.damage("UPDATE faucet_template_launches SET version = 'one' WHERE id = 'launches'")
        .await;
    let seen = read_twice("template_launches", "version", || {
        block(s.template_launches("launches"))
            .map(|_| ())
            .map_err(|e| e.to_string())
    });
    assert!(seen.value.is_err());
    assert_eq!((seen.warnings.len(), seen.counted), (1, 2));
    refused(s.template_state("launches").await, "launches", "'one'");
    refused(
        s.template_launch("launches", 2, None, None).await,
        "launches",
        "'one'",
    );

    template(s, "seqs").await;
    db.damage("UPDATE faucet_template_launches SET seq = '#1' WHERE id = 'seqs'")
        .await;
    refused(s.template_launches("seqs").await, "seqs", "'#1'");

    template(s, "versions").await;
    db.damage(
        "UPDATE faucet_templates SET version = 'two' WHERE id = 'versions' AND version = '2'",
    )
    .await;
    refused(s.template_versions("versions").await, "versions", "'two'");
    refused(
        s.template_register(&draft("versions")).await,
        "versions",
        "'two'",
    );

    template(s, "tags").await;
    db.damage("UPDATE faucet_template_tags SET version = 'v1' WHERE id = 'tags'")
        .await;
    refused(s.template_tags("tags").await, "tags:prod", "'v1'");
    refused(s.template_tag_records("tags").await, "tags:prod", "'v1'");

    template(s, "retired").await;
    db.damage(
        "UPDATE faucet_template_version_deprecations SET version = '2nd' WHERE id = 'retired'",
    )
    .await;
    refused(
        s.template_version_deprecations("retired").await,
        "retired",
        "'2nd'",
    );

    template(s, "results").await;
    let mut conn = sqlx::SqliteConnection::connect(&db.url).await.unwrap();
    sqlx::query(
        "INSERT INTO faucet_template_test_results (result_id, id, version, recorded_at, body) \
         VALUES ('res-1', 'results', 'first', '2026-11-27T00:00:00Z', '{')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    refused(
        s.template_test_results("results", None, 10).await,
        "results",
        "'first'",
    );
    let (results, broken) = s.template_test_results_lenient("results").await.unwrap();
    assert!(results.is_empty() && broken.is_empty());

    template(s, "fine").await;
    assert_eq!(s.template_state("fine").await.unwrap().stable, Some(1));
}

#[tokio::test]
async fn template_evidence_requires_the_stored_and_body_versions_to_agree() {
    use faucet_cli::template_tests::result::{BundleOutcome, TemplateTestResult};

    let db = db().await;
    let s = &db.store;
    let record = s.template_register(&draft("evidence")).await.unwrap();
    let mut result = TemplateTestResult::new(
        "evidence",
        record.version,
        String::new(),
        BundleOutcome::default(),
        None,
    );
    result.passed = true;
    s.template_record_test(&result).await.unwrap();
    assert_eq!(
        s.template_test_results("evidence", Some(record.version), 1)
            .await
            .unwrap(),
        vec![result]
    );

    db.damage("UPDATE faucet_template_test_results SET version = '2' WHERE id = 'evidence'")
        .await;
    let (results, broken) = s.template_test_results_lenient("evidence").await.unwrap();
    assert!(results.is_empty());
    assert_eq!(broken.into_iter().collect::<Vec<_>>(), vec![2]);
    assert!(
        s.template_test_results("evidence", Some(2), 1)
            .await
            .unwrap_err()
            .to_string()
            .contains("differs from its row")
    );

    db.damage("UPDATE faucet_template_test_results SET version = '+1' WHERE id = 'evidence'")
        .await;
    let (results, broken) = s.template_test_results_lenient("evidence").await.unwrap();
    assert!(results.is_empty() && broken.is_empty());
    refused(
        s.template_test_results("evidence", None, 1).await,
        "evidence",
        "'+1'",
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_version_high_water_mark_refuses_a_new_version() {
    let db = db().await;
    let s = &db.store;
    s.template_register(&draft("hwm")).await.unwrap();
    db.damage("UPDATE faucet_serve_meta SET value = 'high' WHERE key = 'template_hwm:hwm'")
        .await;
    let seen = read_twice("templates", "version_high_water_mark", || {
        block(s.template_register(&draft("hwm")))
            .map(|_| ())
            .map_err(|e| e.to_string())
    });
    let text = seen.value.expect_err("no version is handed out");
    assert!(text.contains("hwm") && text.contains("'high'"), "{text}");
    assert_eq!((seen.warnings.len(), seen.counted), (1, 2));
    assert_eq!(s.template_versions("hwm").await.unwrap(), vec![1]);
}

#[cfg(feature = "templates")]
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_leaves_out_the_damaged_template_and_keeps_the_others() {
    let db = db().await;
    template(&db.store, "broken").await;
    template(&db.store, "sound").await;
    db.damage("UPDATE faucet_template_launches SET version = 'one' WHERE id = 'broken'")
        .await;
    let store: faucet_cli::templates::TemplateStore = Arc::new(db.store);
    let listed = faucet_cli::templates::list_with_state(&store)
        .await
        .unwrap();
    assert_eq!(
        listed.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        vec!["sound"]
    );
    assert!(
        faucet_cli::templates::template_state(&store, "broken")
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_trigger_edge_ordinal_is_an_error_not_a_restart() {
    let db = db().await;
    let s = &db.store;
    let first = s.trigger_edge_rise("depth").await.unwrap().unwrap();
    s.trigger_edge_rearm("depth").await.unwrap();
    assert_eq!(s.trigger_edge_rise("depth").await.unwrap(), Some(first + 1));
    assert_eq!(
        s.trigger_edge_rise("depth").await.unwrap(),
        None,
        "an edge that is already up does not rise again"
    );

    s.trigger_edge_rearm("depth").await.unwrap();
    db.damage("UPDATE faucet_serve_trigger_edges SET ordinal = 'next'")
        .await;
    let seen = read_twice("trigger_edges", "ordinal", || {
        block(s.trigger_edge_rise("depth")).map_err(|e| e.to_string())
    });
    let text = seen.value.expect_err("the edge is not raised");
    assert!(text.contains("'next'") && text.contains("depth"), "{text}");
    assert_eq!((seen.warnings.len(), seen.counted), (1, 2));
    assert_eq!(
        db.text("SELECT ordinal FROM faucet_serve_trigger_edges")
            .await
            .as_deref(),
        Some("next"),
        "never restarted from 1"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn absent_values_are_not_damage() {
    let db = db().await;
    let s = &db.store;
    s.record_run_logs("fresh", &[line(1)]).await.unwrap();
    s.heartbeat_instance(&InstanceHeartbeat {
        started_at: Utc::now(),
        listen: None,
        max_concurrent: 1,
        in_flight: 0,
        state_format: 1,
        pools: faucet_cli::serve::pools::default_only(),
        capabilities: Vec::new(),
        clock_offset_ms: None,
    })
    .await
    .unwrap();
    for (table, column) in [
        ("log_ship", "delivered_seq"),
        ("log_ship", "dropped"),
        ("log_writers", "persisted_seq"),
        ("instances", "clock_offset_ms"),
    ] {
        let seen = read_twice(table, column, || {
            let row = block(s.log_ship_row("fresh")).unwrap().unwrap();
            let floor = block(s.log_ship_writer_floor("fresh", Duration::from_secs(120))).unwrap();
            let members = block(s.live_instances(Duration::from_secs(60))).unwrap();
            (row, floor, members.len())
        });
        assert!(!seen.value.0.damaged);
        assert_eq!(
            (seen.value.0.delivered_seq, seen.value.0.dropped),
            (None, 0)
        );
        assert_eq!(seen.value.1, Some(1));
        assert!(seen.warnings.is_empty(), "{:?}", seen.warnings);
        assert_eq!(seen.counted, 0, "{table}.{column}");
    }
}
