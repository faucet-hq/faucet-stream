//! The store conformance suite against the SQLite backend.

use async_trait::async_trait;
use faucet_common_feed::conformance::{self, Backend, CHECKS};
use faucet_common_feed::{
    FeedError, FeedStore, FeedUid, Result, Seq, SqliteFeedStore, SqliteOptions,
};
use sqlx::Row;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions, Connection};
use std::path::PathBuf;
use std::sync::Arc;

struct SqliteBackend {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl SqliteBackend {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("feeds.db");
        Self { _dir: dir, path }
    }

    async fn raw(&self) -> Result<SqliteConnection> {
        SqliteConnectOptions::new()
            .filename(&self.path)
            .connect()
            .await
            .map_err(|e| FeedError::Backend(e.to_string()))
    }
}

#[async_trait]
impl Backend for SqliteBackend {
    async fn open(&self) -> Result<Arc<dyn FeedStore>> {
        Ok(Arc::new(
            SqliteFeedStore::open(&self.path, &SqliteOptions::new()).await?,
        ))
    }

    async fn schema_version(&self) -> Result<i64> {
        let mut conn = self.raw().await?;
        let row = sqlx::query("SELECT v FROM faucet_feed_meta WHERE k = 'schema_version'")
            .fetch_one(&mut conn)
            .await
            .map_err(|e| FeedError::Backend(e.to_string()))?;
        let version = row
            .try_get(0)
            .map_err(|e| FeedError::Backend(e.to_string()))?;
        conn.close()
            .await
            .map_err(|e| FeedError::Backend(e.to_string()))?;
        Ok(version)
    }

    async fn set_schema_version(&self, version: i64) -> Result<()> {
        let mut conn = self.raw().await?;
        sqlx::query("UPDATE faucet_feed_meta SET v = ? WHERE k = 'schema_version'")
            .bind(version)
            .execute(&mut conn)
            .await
            .map_err(|e| FeedError::Backend(e.to_string()))?;
        conn.close()
            .await
            .map_err(|e| FeedError::Backend(e.to_string()))
    }

    async fn older_release_append(&self, feed: &FeedUid, seq: Seq, size: u64) -> Result<bool> {
        let mut conn = self.raw().await?;
        let be = |e: sqlx::Error| FeedError::Backend(e.to_string());
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut conn)
            .await
            .map_err(be)?;
        sqlx::query(
            "INSERT INTO faucet_feed_events (feed, lane, seq, id, received_at, stored_at, \
             content_type, headers, payload, size, sealed, dedupe_key) \
             VALUES (?, 0, ?, ?, 0, 0, 'application/octet-stream', '{}', ?, ?, 0, NULL)",
        )
        .bind(feed.as_str())
        .bind(seq.get() as i64)
        .bind(format!("old-{}-{feed}", seq.get()))
        .bind(vec![b'x'; size as usize])
        .bind(size as i64)
        .execute(&mut conn)
        .await
        .map_err(be)?;
        sqlx::query("UPDATE faucet_feed_heads SET head = ?, bytes = bytes + ? WHERE feed = ?")
            .bind(seq.get() as i64)
            .bind(size as i64)
            .bind(feed.as_str())
            .execute(&mut conn)
            .await
            .map_err(be)?;
        sqlx::query("COMMIT").execute(&mut conn).await.map_err(be)?;
        conn.close().await.map_err(be)?;
        Ok(true)
    }
}

const COVERED: &[&str] = &[
    "append_is_durable_ordered_and_gap_free",
    "append_by_reference_stores_what_append_stores",
    "concurrent_appends_never_expose_a_gap",
    "dedupe_within_the_window",
    "dedupe_replaces_an_expired_row",
    "dedupe_under_concurrent_retries",
    "limits_refuse_and_store_nothing",
    "one_claimer_wins",
    "an_expired_claim_is_gone",
    "attach_fences_the_earlier_holder",
    "commit_is_fenced_and_bounded",
    "cursor_moves_are_guarded_and_recorded",
    "trim_respects_age_cursors_and_claims",
    "bound_seq_at_and_heads",
    "delivery_start_delete_and_purge",
    "state_survives_a_restart",
    "a_newer_schema_is_refused",
    "one_maintenance_holder",
    "a_release_without_the_counter_never_makes_it_lie",
    "the_undelivered_bytes_limit_ignores_the_counter",
];

macro_rules! conformance {
    ($($name:ident),* $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            assert!(COVERED.contains(&stringify!($name)));
            conformance::run(&SqliteBackend::new(), stringify!($name)).await;
        }
    )*};
}

conformance!(
    append_is_durable_ordered_and_gap_free,
    append_by_reference_stores_what_append_stores,
    concurrent_appends_never_expose_a_gap,
    dedupe_within_the_window,
    dedupe_replaces_an_expired_row,
    dedupe_under_concurrent_retries,
    limits_refuse_and_store_nothing,
    one_claimer_wins,
    an_expired_claim_is_gone,
    attach_fences_the_earlier_holder,
    commit_is_fenced_and_bounded,
    cursor_moves_are_guarded_and_recorded,
    trim_respects_age_cursors_and_claims,
    bound_seq_at_and_heads,
    delivery_start_delete_and_purge,
    state_survives_a_restart,
    a_newer_schema_is_refused,
    one_maintenance_holder,
    a_release_without_the_counter_never_makes_it_lie,
    the_undelivered_bytes_limit_ignores_the_counter,
);

#[test]
fn every_check_of_the_suite_runs_here() {
    let suite: Vec<&str> = CHECKS.iter().map(|c| c.name).collect();
    assert_eq!(suite, COVERED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_sqlite_store_is_not_cluster_safe() {
    let backend = SqliteBackend::new();
    let store = backend.open().await.expect("open");
    let caps = store.capabilities();
    assert_eq!(caps.backend, "sqlite");
    assert!(!caps.cluster_safe);
    let none = faucet_common_feed::FeedUid::generate();
    assert_eq!(
        store
            .bytes_from(
                &faucet_core::io::CallContext::new(),
                &none,
                faucet_common_feed::Seq(1)
            )
            .await
            .expect("bytes_from"),
        Some(0),
        "the backend sums retained bytes itself"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_stores_have_different_identities() {
    let (one, two) = (SqliteBackend::new(), SqliteBackend::new());
    let (a, b) = (
        one.open().await.expect("open"),
        two.open().await.expect("open"),
    );
    let (a, b) = (a.store_id().expect("an id"), b.store_id().expect("an id"));
    assert_ne!(a, b);
    assert_eq!(one.open().await.expect("reopen").store_id(), Some(a));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_store_answers_unavailable() {
    use faucet_common_feed::{FeedUid, StoreLimits};
    use faucet_core::io::CallContext;
    let backend = SqliteBackend::new();
    let store = SqliteFeedStore::open(&backend.path, &SqliteOptions::new())
        .await
        .expect("open");
    store.close().await;
    let err = store
        .ensure_feed(
            &CallContext::new(),
            &FeedUid::generate(),
            None,
            &StoreLimits::new(),
        )
        .await
        .expect_err("a closed store refuses");
    assert!(matches!(err, FeedError::Unavailable(_)), "{err}");
    assert!(err.is_transient());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_call_is_a_typed_call_error() {
    use faucet_common_feed::FeedUid;
    use faucet_core::CancellationToken;
    use faucet_core::io::CallContext;
    let backend = SqliteBackend::new();
    let store = backend.open().await.expect("open");
    let cancel = CancellationToken::new();
    cancel.cancel();
    let calls = CallContext::new().with_cancel(cancel);
    let err = store
        .heads(&calls, &[FeedUid::generate()])
        .await
        .expect_err("a cancelled call fails");
    assert!(matches!(err, FeedError::Call(_)), "{err}");
    let core: faucet_core::FaucetError = err.into();
    assert!(matches!(core, faucet_core::FaucetError::Cancelled { .. }));
    let typed: faucet_core::FaucetError = FeedError::FeedNotFound(FeedUid::generate()).into();
    match typed {
        faucet_core::FaucetError::Custom(inner) => {
            assert!(inner.downcast_ref::<FeedError>().is_some());
        }
        other => panic!("expected a custom error, got {other}"),
    }
}

mod broken {
    //! A store whose watermark runs one ahead of its events, to prove the
    //! reordering check can fail.

    use super::*;
    use faucet_common_feed::{
        AppendAck, Batch, BatchLimits, Claim, ClaimId, ClaimOwner, DeliveryState, DeliveryUid,
        Epoch, FeedUid, Gap, Head, Holder, Move, NewEvent, PurgeStats, Seq, Start, StoreCaps,
        StoreLimits, TenantId, Timestamp, TrimStats,
    };
    use faucet_core::io::CallContext;
    use std::time::Duration;

    struct WatermarkAhead(Arc<dyn FeedStore>);

    #[async_trait]
    impl FeedStore for WatermarkAhead {
        async fn ensure_feed(
            &self,
            calls: &CallContext,
            feed: &FeedUid,
            tenant: Option<&TenantId>,
            limits: &StoreLimits,
        ) -> Result<()> {
            self.0.ensure_feed(calls, feed, tenant, limits).await
        }
        async fn ensure_delivery(
            &self,
            calls: &CallContext,
            delivery: &DeliveryUid,
            start: Start,
        ) -> Result<DeliveryState> {
            self.0.ensure_delivery(calls, delivery, start).await
        }
        async fn delete_delivery(&self, calls: &CallContext, delivery: &DeliveryUid) -> Result<()> {
            self.0.delete_delivery(calls, delivery).await
        }
        async fn purge_feed(&self, calls: &CallContext, feed: &FeedUid) -> Result<PurgeStats> {
            self.0.purge_feed(calls, feed).await
        }
        async fn append(
            &self,
            calls: &CallContext,
            feed: &FeedUid,
            events: Vec<NewEvent>,
        ) -> Result<AppendAck> {
            self.0.append(calls, feed, events).await
        }
        async fn heads(&self, calls: &CallContext, feeds: &[FeedUid]) -> Result<Vec<Head>> {
            let mut heads = self.0.heads(calls, feeds).await?;
            for head in &mut heads {
                if head.watermark > Seq(0) {
                    head.watermark = head.watermark.next();
                }
            }
            Ok(heads)
        }
        async fn read(
            &self,
            calls: &CallContext,
            feed: &FeedUid,
            from: Seq,
            to: Seq,
        ) -> Result<Batch> {
            self.0.read(calls, feed, from, to).await
        }
        async fn bound(
            &self,
            calls: &CallContext,
            feed: &FeedUid,
            from: Seq,
            max: BatchLimits,
        ) -> Result<Seq> {
            self.0.bound(calls, feed, from, max).await
        }
        async fn seq_at(
            &self,
            calls: &CallContext,
            feed: &FeedUid,
            time: Timestamp,
        ) -> Result<Seq> {
            self.0.seq_at(calls, feed, time).await
        }
        async fn claim(
            &self,
            calls: &CallContext,
            delivery: &DeliveryUid,
            expected_cursor: Seq,
            to: Seq,
            owner: &ClaimOwner,
            ttl: Duration,
        ) -> Result<Option<Claim>> {
            self.0
                .claim(calls, delivery, expected_cursor, to, owner, ttl)
                .await
        }
        async fn attach(&self, calls: &CallContext, claim: &ClaimId) -> Result<Holder> {
            self.0.attach(calls, claim).await
        }
        async fn renew(&self, calls: &CallContext, holder: &Holder, ttl: Duration) -> Result<bool> {
            self.0.renew(calls, holder, ttl).await
        }
        async fn renew_claim(
            &self,
            calls: &CallContext,
            claim: &ClaimId,
            ttl: Duration,
        ) -> Result<bool> {
            self.0.renew_claim(calls, claim, ttl).await
        }
        async fn commit(
            &self,
            calls: &CallContext,
            holder: &Holder,
            expected: Seq,
            new: Seq,
        ) -> Result<()> {
            self.0.commit(calls, holder, expected, new).await
        }
        async fn release(&self, calls: &CallContext, claim: &ClaimId) -> Result<()> {
            self.0.release(calls, claim).await
        }
        async fn move_cursor(
            &self,
            calls: &CallContext,
            delivery: &DeliveryUid,
            expected: Seq,
            new: Seq,
            why: Move,
        ) -> Result<Epoch> {
            self.0
                .move_cursor(calls, delivery, expected, new, why)
                .await
        }
        async fn gaps(
            &self,
            calls: &CallContext,
            feed: &FeedUid,
            delivery: Option<&DeliveryUid>,
        ) -> Result<Vec<Gap>> {
            self.0.gaps(calls, feed, delivery).await
        }
        async fn trim(
            &self,
            calls: &CallContext,
            feed: &FeedUid,
            max_rows: u32,
        ) -> Result<TrimStats> {
            self.0.trim(calls, feed, max_rows).await
        }
        async fn purge_dedupe(
            &self,
            calls: &CallContext,
            feed: &FeedUid,
            max_rows: u32,
        ) -> Result<u64> {
            self.0.purge_dedupe(calls, feed, max_rows).await
        }
        async fn maintenance(
            &self,
            calls: &CallContext,
            feed: &FeedUid,
            owner: &ClaimOwner,
            ttl: Duration,
        ) -> Result<bool> {
            self.0.maintenance(calls, feed, owner, ttl).await
        }
        fn capabilities(&self) -> StoreCaps {
            self.0.capabilities()
        }
    }

    struct BrokenBackend(SqliteBackend);

    #[async_trait]
    impl Backend for BrokenBackend {
        async fn open(&self) -> Result<Arc<dyn FeedStore>> {
            Ok(Arc::new(WatermarkAhead(self.0.open().await?)))
        }
        async fn schema_version(&self) -> Result<i64> {
            self.0.schema_version().await
        }
        async fn set_schema_version(&self, version: i64) -> Result<()> {
            self.0.set_schema_version(version).await
        }
    }

    /// A store that leaves the optional reads to the trait answers "cannot
    /// say" for each, which is what callers fall back on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_store_without_the_optional_reads_answers_none() {
        let store = BrokenBackend(SqliteBackend::new())
            .open()
            .await
            .expect("open");
        let calls = CallContext::default();
        let feed = FeedUid::generate();
        assert_eq!(store.bytes_from(&calls, &feed, Seq(1)).await.unwrap(), None);
        assert_eq!(store.hourly_counts(&calls, &feed, 24).await.unwrap(), None);
        assert_eq!(
            store
                .newest_received(&calls, std::slice::from_ref(&feed))
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[should_panic(expected = "the reader finished")]
    async fn a_watermark_ahead_of_its_events_fails_the_reordering_check() {
        conformance::run(
            &BrokenBackend(SqliteBackend::new()),
            "concurrent_appends_never_expose_a_gap",
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_stored_format_is_frozen() {
    let backend = SqliteBackend::new();
    drop(backend.open().await.expect("open"));
    let mut conn = backend.raw().await.expect("a connection");
    let rows = sqlx::query(
        "SELECT m.name, p.name, p.type, p.\"notnull\", p.pk \
         FROM sqlite_master m JOIN pragma_table_info(m.name) p \
         WHERE m.type = 'table' AND m.name LIKE 'faucet_feed_%' ORDER BY m.name, p.cid",
    )
    .fetch_all(&mut conn)
    .await
    .expect("the schema");
    let mut tables = serde_json::Map::new();
    for row in rows {
        let table: String = row.try_get(0).expect("table");
        let column: String = row.try_get(1).expect("column");
        let kind: String = row.try_get(2).expect("type");
        let not_null: i64 = row.try_get(3).expect("notnull");
        let key: i64 = row.try_get(4).expect("pk");
        tables
            .entry(table)
            .or_insert_with(|| serde_json::json!([]))
            .as_array_mut()
            .expect("an array")
            .push(serde_json::json!({
                "column": column, "type": kind, "not_null": not_null == 1, "key": key,
            }));
    }
    let found = serde_json::json!({
        "schema_version": backend.schema_version().await.expect("schema_version"),
        "tables": tables,
    });
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/sqlite-store-v2.json"
    );
    if std::env::var_os("FAUCET_FEED_WRITE_FIXTURES").is_some() {
        let text = serde_json::to_string_pretty(&found).expect("json") + "\n";
        std::fs::write(path, text).expect("write the fixture");
    }
    let frozen: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).expect("the frozen fixture"))
            .expect("fixture json");
    assert_eq!(
        found, frozen,
        "the store's tables changed: bump SCHEMA_VERSION, migrate, and add a new fixture"
    );
    assert_eq!(
        found["schema_version"],
        serde_json::json!(faucet_common_feed::SCHEMA_VERSION)
    );
}

#[tokio::test]
async fn a_store_that_keeps_no_identity_or_byte_totals_reports_none() {
    let store = faucet_common_feed::StalledStore::new();
    assert_eq!(store.store_id(), None);
    let tenant = faucet_common_feed::TenantId::new("t-none".to_string()).expect("a tenant id");
    assert_eq!(
        store
            .tenant_bytes(&faucet_core::io::CallContext::new(), &tenant)
            .await
            .unwrap(),
        None
    );
}

/// A store written by the first release (format 1: no counter columns) opens
/// under this one: the columns are added, the version moves to 2, the old
/// rows keep working, and the undelivered-bytes limit stays exact while the
/// counter is on and the backlog still holds rows without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_format_1_store_is_migrated_and_its_old_rows_fall_back_to_the_exact_sum() {
    use faucet_common_feed::{NewEvent, Seq, Start, StoreLimits};
    use faucet_core::io::CallContext;
    let backend = SqliteBackend::new();
    let feed = FeedUid::generate();
    let mut conn = SqliteConnectOptions::new()
        .filename(&backend.path)
        .create_if_missing(true)
        .connect()
        .await
        .expect("a connection");
    for ddl in [
        "CREATE TABLE faucet_feed_meta (k TEXT PRIMARY KEY, v BIGINT NOT NULL)",
        "CREATE TABLE faucet_feed_heads (feed TEXT PRIMARY KEY, tenant TEXT, head BIGINT NOT NULL, \
         bytes BIGINT NOT NULL, max_age_ms BIGINT NOT NULL, dedupe_window_ms BIGINT NOT NULL, \
         tenant_max_bytes BIGINT, undelivered_max_events BIGINT, undelivered_max_bytes BIGINT, \
         undelivered_max_age_ms BIGINT, maintenance_owner TEXT, maintenance_expires_at BIGINT)",
        "CREATE TABLE faucet_feed_events (feed TEXT NOT NULL, lane INTEGER NOT NULL DEFAULT 0, \
         seq BIGINT NOT NULL, id TEXT NOT NULL, received_at BIGINT NOT NULL, \
         stored_at BIGINT NOT NULL, content_type TEXT NOT NULL, headers TEXT NOT NULL, \
         payload BLOB NOT NULL, size BIGINT NOT NULL, sealed BOOLEAN NOT NULL, dedupe_key TEXT, \
         PRIMARY KEY (feed, lane, seq))",
        "INSERT INTO faucet_feed_meta (k, v) VALUES ('schema_version', 1), ('store_id', 7)",
    ] {
        sqlx::query(ddl)
            .execute(&mut conn)
            .await
            .expect("v1 schema");
    }
    sqlx::query(
        "INSERT INTO faucet_feed_heads (feed, head, bytes, max_age_ms, dedupe_window_ms, \
         undelivered_max_bytes) VALUES (?, 2, 90, 86400000, 0, 100)",
    )
    .bind(feed.as_str())
    .execute(&mut conn)
    .await
    .expect("a v1 feed");
    for (seq, size) in [(1i64, 60i64), (2, 30)] {
        sqlx::query(
            "INSERT INTO faucet_feed_events (feed, lane, seq, id, received_at, stored_at, \
             content_type, headers, payload, size, sealed) \
             VALUES (?, 0, ?, ?, 0, 0, 'application/octet-stream', '{}', ?, ?, 0)",
        )
        .bind(feed.as_str())
        .bind(seq)
        .bind(format!("v1-{seq}"))
        .bind(vec![b'x'; size as usize])
        .bind(size)
        .execute(&mut conn)
        .await
        .expect("a v1 event");
    }
    conn.close().await.expect("close");

    let store = backend.open().await.expect("a format 1 store opens");
    store.set_undelivered_hint(true);
    // The stored version is the one the previous release supports: it keeps
    // opening the store while replicas are upgraded one by one.
    const PREVIOUS_RELEASE_SUPPORTS: i64 = 1;
    assert!(backend.schema_version().await.unwrap() <= PREVIOUS_RELEASE_SUPPORTS);
    assert_eq!(store.store_id(), Some(7), "the identity is kept");
    let calls = CallContext::new();
    let delivery = faucet_common_feed::DeliveryUid::generate(feed.clone());
    store
        .ensure_delivery(&calls, &delivery, Start::Earliest)
        .await
        .expect("ensure_delivery");
    let event = |n: usize| NewEvent::new("application/octet-stream", vec![b'y'; n]);
    store
        .append(&calls, &feed, vec![event(5)])
        .await
        .expect("95 of 100");
    let refused = store.append(&calls, &feed, vec![event(10)]).await;
    assert!(
        matches!(
            refused,
            Err(FeedError::Full {
                limit: faucet_common_feed::FullLimit::UndeliveredBytes,
                ..
            })
        ),
        "{refused:?}"
    );
    let read = store
        .read(&calls, &feed, Seq(1), Seq(10))
        .await
        .expect("read");
    assert_eq!(read.events.len(), 3, "the old rows are intact");
    // Reopening the migrated store changes nothing.
    drop(backend.open().await.expect("reopen"));
    assert!(backend.schema_version().await.unwrap() <= PREVIOUS_RELEASE_SUPPORTS);
    let _ = StoreLimits::new();
}
