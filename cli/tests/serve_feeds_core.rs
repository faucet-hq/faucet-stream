//! Feeds end to end, in process (#1034): definitions, the delivery scheduler,
//! the run binding and the operator's moves, over a real SQLite history and
//! feed store. Events are appended straight to the store (the ingest route
//! is a later stage); the scheduler is ticked by hand so the tests do not
//! wait on its timers.
#![cfg(all(
    feature = "feeds",
    feature = "sink-file",
    feature = "encryption",
    feature = "tenants",
    feature = "source-rest",
    feature = "serve-history-postgres"
))]
#![allow(clippy::disallowed_methods)] // tests pace their own polling
#![allow(unsafe_code)] // two tests lower the stall floor through the environment

use clap::Parser;
use faucet_cli::serve::config::ServeConfig;
use faucet_cli::serve::error::ServeError;
use faucet_cli::serve::feeds::runner::{self, Scheduler};
use faucet_cli::serve::feeds::status::{self, DeliveryStatus, Health};
use faucet_cli::serve::feeds::{FeedsRuntime, service, spec, store_calls, stores};
use faucet_cli::serve::history::feeds::FeedSpec;
use faucet_cli::serve::rbac::{AuthContext, Role};
use faucet_cli::serve::state::ServerState;
use faucet_common_feed::{FeedBinding, FeedStore, FeedUid, NewEvent, Seq};

#[path = "support/ports.rs"]
mod ports;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const VAULT_KEY: &str = "test-vault-key-0123456789abcdef0123";

fn admin() -> AuthContext {
    AuthContext {
        principal: "alice".into(),
        role: Role::Admin,
        source_ip: None,
        tenant: None,
    }
}

fn config(dir: &Path, history: &str, extra: &[&str]) -> ServeConfig {
    try_config(dir, history, "127.0.0.1:0", extra).unwrap()
}

fn try_config(
    dir: &Path,
    history: &str,
    listen: &str,
    extra: &[&str],
) -> faucet_cli::error::CliResult<ServeConfig> {
    let root = dir.display().to_string();
    let mut argv = vec![
        "faucet",
        "serve",
        "--listen",
        listen,
        "--no-auth",
        "--no-env-file",
        "--no-ui",
        "--history",
        history,
        "--vault-key",
        VAULT_KEY,
        "--allow-path-root",
        &root,
    ];
    argv.extend_from_slice(extra);
    let cli = faucet_cli::cli::Cli::try_parse_from(argv).unwrap();
    let faucet_cli::cli::Command::Serve(args) = cli.command else {
        panic!("not a serve command");
    };
    ServeConfig::from_args(*args)
}

struct Srv {
    state: ServerState,
    scheduler: Scheduler,
    config: ServeConfig,
}

/// What a test looks at between ticks.
#[derive(Debug)]
struct Pos {
    cursor: u64,
    claimed: bool,
    status: DeliveryStatus,
}

impl Srv {
    async fn over(config: &ServeConfig) -> Self {
        let history = faucet_cli::serve::history::connect(
            &config.history,
            config.idempotency_retention,
            config.lease_ttl,
            &uuid::Uuid::new_v4().to_string(),
        )
        .await
        .unwrap();
        let state = ServerState::new(
            config,
            None,
            tokio_util::sync::CancellationToken::new(),
            history,
            faucet_cli::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            faucet_cli::serve::triggers::health::TriggersHandle::empty(),
        );
        state.set_vault(Some(Arc::new(
            faucet_cli::serve::vault::Vault::new(VAULT_KEY, &[]).unwrap(),
        )));
        if let Some(path) = &config.feeds.path {
            let file = spec::load_file(path).await.unwrap();
            state.set_feeds(FeedsRuntime::new(
                config.feeds.clone(),
                file,
                stores::Stores::from_config(config),
            ));
        }
        Self {
            state,
            scheduler: Scheduler::default(),
            config: config.clone(),
        }
    }

    /// Serve the full router on a loopback port; returns its base URL.
    async fn http(&self) -> String {
        let router = faucet_cli::serve::server::build_router(
            self.state.clone(),
            &self.config,
            &Default::default(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await
            .unwrap();
        });
        format!("http://{addr}")
    }

    async fn start(dir: &Path, extra: &[&str]) -> Self {
        let history = format!("sqlite:{}", dir.join("history.db").display());
        Self::over(&config(dir, &history, extra)).await
    }

    async fn tick(&mut self) -> runner::TickReport {
        self.scheduler.invalidate();
        self.scheduler.tick(&self.state).await
    }

    async fn store(&self, feed: &str) -> (Arc<dyn FeedStore>, FeedUid) {
        let found = service::find(&self.state, None, feed).await.unwrap();
        let store = self.state.feeds().store_for(&found.feed).await.unwrap();
        (store, found.feed.uid.clone())
    }

    async fn append(&self, feed: &str, ids: std::ops::RangeInclusive<u64>) {
        let (store, uid) = self.store(feed).await;
        let events = ids
            .map(|i| NewEvent::new("application/json", format!("{{\"id\":{i}}}").into_bytes()))
            .collect();
        store.append(&store_calls(), &uid, events).await.unwrap();
    }

    async fn pos(&self, feed: &str, delivery: &str) -> Pos {
        let found = service::find(&self.state, None, feed).await.unwrap();
        let dref = found.feed.delivery(delivery).unwrap().clone();
        let store = self.state.feeds().store_for(&found.feed).await.unwrap();
        let head = store
            .heads(&store_calls(), std::slice::from_ref(&found.feed.uid))
            .await
            .unwrap()
            .remove(0);
        let dh = head
            .deliveries
            .iter()
            .find(|d| d.delivery == dref.uid)
            .unwrap();
        let status = status::read(
            &*self.state.history(),
            found.feed.uid.as_str(),
            dref.uid.id(),
        )
        .await
        .unwrap();
        Pos {
            cursor: dh.cursor.get(),
            claimed: dh.claim.is_some(),
            status,
        }
    }

    /// Tick until `done`; with `no_backoff` a failure's back-off is cleared
    /// between ticks so the test does not wait it out.
    async fn until(
        &mut self,
        feed: &str,
        delivery: &str,
        no_backoff: bool,
        what: &str,
        done: impl Fn(&Pos) -> bool,
    ) -> Pos {
        for _ in 0..600 {
            self.tick().await;
            let pos = self.pos(feed, delivery).await;
            if done(&pos) {
                return pos;
            }
            if no_backoff && pos.status.backoff_until.is_some() {
                let found = service::find(&self.state, None, feed).await.unwrap();
                let id = found.feed.delivery(delivery).unwrap().uid.id().to_string();
                status::update(&*self.state.history(), found.feed.uid.as_str(), &id, |s| {
                    s.backoff_until = None;
                    true
                })
                .await
                .unwrap();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "timed out waiting for: {what}; last: {:?}",
            self.pos(feed, delivery).await
        );
    }

    async fn delivered(&mut self, feed: &str, delivery: &str, cursor: u64) -> Pos {
        self.until(feed, delivery, false, &format!("cursor {cursor}"), |p| {
            p.cursor == cursor && !p.claimed && p.status.claim.is_none()
        })
        .await
    }
}

async fn register(state: &ServerState, id: &str, state_dir: &Path) {
    let body = format!(
        "version: 1\nkind: pipeline\nname: {id}\nparams:\n  out: {{ type: string, required: true }}\npipeline:\n  source: {{ type: feed }}\n  sink: {{ type: file, config: {{ path: \"${{param.out}}\", format: json_lines, if_exists: append }} }}\n  state: {{ type: file, config: {{ path: \"{}\" }} }}\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        state_dir.display()
    );
    faucet_cli::templates::register(
        &state.history(),
        faucet_cli::templates::store::RegisterRequest {
            id: Some(id.into()),
            body,
            format: faucet_cli::serve::load::ConfigFormat::Yaml,
            description: None,
            tags: Vec::new(),
            launch: true,
            created_by: None,
        },
    )
    .await
    .unwrap();
}

fn feed_spec(name: &str, deliveries: Value) -> FeedSpec {
    serde_json::from_value(json!({
        "name": name,
        "ingest": {"auth": {"tokens": "managed"}},
        "deliveries": deliveries
    }))
    .unwrap()
}

fn delivery(name: &str, template: &str, out: &Path) -> Value {
    json!({
        "name": name,
        "template": {"id": template, "params": {"out": out.display().to_string()}},
        "flush": {"max_events": 1, "min_interval": "0s"}
    })
}

fn lines(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn ids(path: &Path) -> Vec<u64> {
    lines(path)
        .iter()
        .map(|v| v["id"].as_u64().unwrap())
        .collect()
}

fn message(e: ServeError) -> String {
    e.api_error().error.message
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deliveries_run_move_their_cursors_and_never_share_state() {
    let dir = tempfile::tempdir().unwrap();
    let (root, state_dir) = (dir.path(), dir.path().join("state"));
    let mut srv = Srv::start(root, &[]).await;
    let rt = srv.state.feeds();
    let feeds_db = root.join("feeds.db");

    // Nothing runs, and no store file exists, until a feed does.
    rt.lease_tick(&srv.state).await;
    assert!(!rt.started());
    assert!(!feeds_db.exists());
    assert!(
        service::list(&srv.state, &admin(), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(!feeds_db.exists(), "listing opens no store");

    register(&srv.state, "orders_lake", &state_dir).await;
    let (lake, audit) = (root.join("lake.jsonl"), root.join("audit.jsonl"));
    let created = service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec(
            "orders",
            json!([
                delivery("lake", "orders_lake", &lake),
                delivery("audit", "orders_lake", &audit)
            ]),
        ),
    )
    .await
    .unwrap();
    assert!(rt.started(), "the first feed starts the scheduler");
    // The server's own scheduler, started by the first feed, would race the
    // manual ticks below for each range (one of the two then reports
    // `claim_lost`); this test drives the ticks itself.
    srv.state.feeds().stop_scheduling();
    assert!(feeds_db.exists() && root.join("feeds.db.lock").exists());
    assert_eq!(created.deliveries.len(), 2);
    assert_eq!(created.deliveries[0].position, Some(1));

    // The same name again is refused; so is another server's lock on the file.
    let again = service::create(&srv.state, &admin(), None, feed_spec("orders", json!([]))).await;
    assert!(matches!(again, Err(ServeError::Conflict(_))));

    srv.append("orders", 1..=3).await;
    srv.delivered("orders", "lake", 4).await;
    let after = srv.delivered("orders", "audit", 4).await;
    assert_eq!(after.status.last_run.as_ref().unwrap().outcome, "delivered");
    assert_eq!(after.status.health, Health::Ok);
    assert_eq!(ids(&lake), vec![1, 2, 3]);
    assert_eq!(ids(&audit), vec![1, 2, 3]);
    let first = &lines(&lake)[0];
    assert_eq!(first["_feed"]["seq"], 1);
    assert!(first["_feed"]["id"].is_string());

    // Two deliveries of one template keep separate state: one bookmark each,
    // under a pipeline name that ends in the delivery's short id.
    let found = service::find(&srv.state, None, "orders").await.unwrap();
    let mut states: Vec<String> = std::fs::read_dir(&state_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| !n.contains("__"))
        .collect();
    states.sort();
    assert_eq!(states.len(), 2, "{states:?}");
    for (name, dref) in &found.feed.deliveries {
        let short = dref.short_id();
        assert_eq!(short.len(), 12);
        assert!(
            states
                .iter()
                .any(|s| s.contains(&format!("orders_lake.{short}"))),
            "{name}: {short} not in {states:?}"
        );
    }

    // The runs carry the reserved labels and their binding.
    let run_id = after
        .status
        .last_run
        .as_ref()
        .unwrap()
        .run_id
        .clone()
        .unwrap();
    let rec = srv.state.history().get(&run_id).await.unwrap().unwrap();
    assert_eq!(rec.labels["feed"], "orders");
    assert_eq!(rec.labels["feed_delivery"], "audit");
    assert_eq!(rec.labels["feed_claim"], rec.feed.as_ref().unwrap().claim);
    assert_eq!(rec.pipeline_name_suffix.as_deref().map(str::len), Some(12));
    assert!(rec.idempotency_key.as_deref().unwrap().starts_with("feed:"));
    assert_eq!(rec.submitted_by.as_deref(), Some("feed:orders"));

    // A paused delivery keeps its position; resuming delivers what waited.
    service::pause(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        Some("maintenance".into()),
    )
    .await
    .unwrap();
    srv.append("orders", 4..=5).await;
    srv.delivered("orders", "audit", 6).await;
    for _ in 0..5 {
        srv.tick().await;
    }
    let paused = srv.pos("orders", "lake").await;
    assert_eq!(paused.cursor, 4);
    assert_eq!(paused.status.paused.as_ref().unwrap().by, "alice");
    let detail = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(detail.feed.deliveries[0].status, "paused");
    assert_eq!(
        detail.feed.deliveries[0].pause_reason.as_deref(),
        Some("maintenance")
    );
    assert_eq!(detail.feed.deliveries[0].lag, Some(2));
    assert_eq!(detail.feed.watermark, Some(5));
    assert_eq!(detail.changes[0].action, "created");
    service::resume(&srv.state, &admin(), None, "orders", "lake")
        .await
        .unwrap();
    srv.delivered("orders", "lake", 6).await;
    assert_eq!(ids(&lake), vec![1, 2, 3, 4, 5]);

    // A replay goes back and delivers retained events again.
    let moved = service::replay(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        service::Position::Seq(4),
    )
    .await
    .unwrap();
    assert_eq!((moved.from, moved.to), (6, 4));
    assert!(moved.epoch >= 1, "a cursor move starts a new epoch");
    srv.delivered("orders", "lake", 6).await;
    assert_eq!(ids(&lake), vec![1, 2, 3, 4, 5, 4, 5]);
    let forward = service::replay(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        service::Position::Seq(9),
    )
    .await;
    assert!(message(forward.unwrap_err()).contains("a replay goes back"));

    // A run asked for now does not wait for the flush policy.
    let mut slow = service::find(&srv.state, None, "orders")
        .await
        .unwrap()
        .record
        .unwrap()
        .spec;
    slow.deliveries[0].flush.max_events = 1_000;
    slow.deliveries[0].flush.max_age = spec::Span(3_600);
    slow.description = Some("orders from the shop".into());
    let updated = service::update(&srv.state, &admin(), None, "orders", slow)
        .await
        .unwrap();
    assert_eq!(updated.revision, 2);
    srv.append("orders", 6..=6).await;
    srv.delivered("orders", "audit", 7).await;
    for _ in 0..5 {
        srv.tick().await;
    }
    assert_eq!(
        srv.pos("orders", "lake").await.cursor,
        6,
        "the flush policy is not met"
    );
    service::deliver_now(&srv.state, &admin(), None, "orders", "lake")
        .await
        .unwrap();
    srv.delivered("orders", "lake", 7).await;

    // Tokens: shown once, listed without their text, revoked for good.
    let (token, text) = service::token_create(&srv.state, &admin(), None, "orders", "ci", None)
        .await
        .unwrap();
    assert!(text.starts_with("fdt_") && text.len() == 68);
    assert_eq!(token.prefix, &text[..10]);
    let snapshot = rt.snapshot();
    let stored = snapshot.token(&service::token_hash(&text)).unwrap();
    assert_eq!(stored.id, token.id);
    let listed = service::token_list(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert!(
        !serde_json::to_string(&listed)
            .unwrap()
            .contains(&text[10..])
    );
    let revoked = service::token_revoke(&srv.state, &admin(), None, "orders", &token.id)
        .await
        .unwrap();
    assert!(revoked.revoked_at.is_some());
    assert!(rt.snapshot().token(&service::token_hash(&text)).is_none());
    let again = service::token_revoke(&srv.state, &admin(), None, "orders", &token.id)
        .await
        .unwrap();
    assert_eq!(again.revoked_at, revoked.revoked_at);
    assert!(matches!(
        service::token_revoke(&srv.state, &admin(), None, "orders", "nope").await,
        Err(ServeError::NotFound)
    ));
    let past = service::token_create(
        &srv.state,
        &admin(),
        None,
        "orders",
        "old",
        Some(chrono::Utc::now() - chrono::Duration::seconds(1)),
    )
    .await;
    assert!(message(past.unwrap_err()).contains("in the past"));

    // Removing a delivery removes its position, status and state.
    let before = service::find(&srv.state, None, "orders").await.unwrap();
    let audit_uid = before.feed.delivery("audit").unwrap().clone();
    let trimmed = service::delete_delivery(&srv.state, &admin(), None, "orders", "audit")
        .await
        .unwrap();
    assert_eq!(trimmed.deliveries.len(), 1);
    let (store, uid) = srv.store("orders").await;
    let head = store
        .heads(&store_calls(), std::slice::from_ref(&uid))
        .await
        .unwrap()
        .remove(0);
    assert!(head.deliveries.iter().all(|d| d.delivery != audit_uid.uid));
    let left: Vec<String> = std::fs::read_dir(&state_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(&audit_uid.short_id()))
        .collect();
    assert!(left.is_empty(), "{left:?}");
    assert!(matches!(
        service::delete_delivery(&srv.state, &admin(), None, "orders", "audit").await,
        Err(ServeError::NotFound)
    ));
    // Adding one back starts it at the feed's oldest retained event.
    let back = service::set_delivery(
        &srv.state,
        &admin(),
        None,
        "orders",
        serde_json::from_value(delivery("audit", "orders_lake", &root.join("audit2.jsonl")))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(back.deliveries.len(), 2);
    srv.delivered("orders", "audit", 7).await;
    assert_eq!(ids(&root.join("audit2.jsonl")), vec![1, 2, 3, 4, 5, 6]);

    // The scheduler reports what it sees.
    let ready = rt.readiness();
    assert!(ready.started && ready.store_ok);
    assert_eq!(
        (ready.feeds, ready.stalled.len(), ready.held.len()),
        (1, 0, 0)
    );

    // A replay by time goes back to the first event stored at or after it.
    let by_time = service::replay(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        service::Position::Time(chrono::Utc::now() - chrono::Duration::hours(1)),
    )
    .await
    .unwrap();
    assert_eq!((by_time.from, by_time.to), (7, 1));
    service::pause(&srv.state, &admin(), None, "orders", "lake", None)
        .await
        .unwrap();
    service::pause(&srv.state, &admin(), None, "orders", "audit", None)
        .await
        .unwrap();
    srv.until("orders", "lake", false, "no run in flight", |p| {
        !p.claimed && p.status.claim.is_none()
    })
    .await;
    srv.until("orders", "audit", false, "no run in flight", |p| {
        !p.claimed && p.status.claim.is_none()
    })
    .await;

    // Deleting the feed removes its events, tokens and definition.
    service::delete(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert!(
        store
            .heads(&store_calls(), std::slice::from_ref(&uid))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        srv.state
            .history()
            .feed_token_list(None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        service::get(&srv.state, &admin(), None, "orders").await,
        Err(ServeError::NotFound)
    ));
    assert_eq!(srv.tick().await.feeds, 0);
}

/// One pending event whose run keeps failing holds nothing back: the
/// delivery keeps retrying (`failing`) and never stalls, even with no
/// minimum stall time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lone_failing_event_keeps_retrying_and_never_stalls() {
    unsafe { std::env::set_var(faucet_cli::serve::feeds::status::TEST_MIN_STALL_ENV, "0") };
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let blocker = root.join("blocked");
    std::fs::write(&blocker, "not a directory").unwrap();
    let mut d = delivery("lake", "orders_lake", &blocker.join("lake.jsonl"));
    d["retries"] = json!(2);
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([d])))
        .await
        .unwrap();
    srv.append("orders", 1..=1).await;
    let retried = srv
        .until("orders", "lake", true, "six failed runs", |p| {
            p.status.consecutive_failures >= 6
        })
        .await;
    assert_eq!(retried.status.health, Health::Failing);
    assert_eq!(retried.status.failures_at_one, 0);
    assert_eq!(retried.cursor, 1);

    // Another event arrives behind it: now the failing event holds it back.
    srv.append("orders", 2..=2).await;
    let stalled = srv
        .until("orders", "lake", true, "stalled", |p| {
            p.status.health == Health::Stalled
        })
        .await;
    assert_eq!((stalled.cursor, stalled.status.failures_at_one), (1, 2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_sink_halves_the_batch_until_one_event_stalls_and_a_skip_moves_on() {
    // A stall needs only `retries` failures here, not minutes of them.
    unsafe { std::env::set_var(faucet_cli::serve::feeds::status::TEST_MIN_STALL_ENV, "0") };
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    srv.state.feeds().stop_scheduling();
    register(&srv.state, "orders_lake", &root.join("state")).await;
    // The sink's directory is a file: every write fails.
    let blocker = root.join("blocked");
    std::fs::write(&blocker, "not a directory").unwrap();
    let out = blocker.join("lake.jsonl");
    let mut d = delivery("lake", "orders_lake", &out);
    d["max_batch"] = json!({"events": 4});
    d["retries"] = json!(2);
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([d])))
        .await
        .unwrap();
    srv.append("orders", 1..=4).await;

    let failing = srv
        .until("orders", "lake", true, "failing", |p| {
            p.status.health == Health::Failing
        })
        .await;
    assert_eq!(failing.cursor, 1, "nothing was delivered");
    assert!(failing.status.batch_events.unwrap() <= 1);
    assert!(failing.status.consecutive_failures >= 3);

    let stalled = srv
        .until("orders", "lake", true, "stalled", |p| {
            p.status.health == Health::Stalled
        })
        .await;
    assert_eq!((stalled.cursor, stalled.status.failures_at_one), (1, 2));
    let last = stalled.status.last_run.as_ref().unwrap();
    assert_eq!(
        (last.from, last.to, last.outcome.as_str()),
        (1, 2, "failed")
    );
    assert!(stalled.status.last_error.is_some());
    // A stalled delivery starts nothing.
    let stalled_at = srv
        .pos("orders", "lake")
        .await
        .status
        .last_run
        .unwrap()
        .claim;
    for _ in 0..5 {
        let report = srv.tick().await;
        assert_eq!(report.claims, 0);
    }
    assert_eq!(
        srv.pos("orders", "lake")
            .await
            .status
            .last_run
            .unwrap()
            .claim,
        stalled_at
    );
    let ready = srv.state.feeds().readiness();
    assert_eq!(ready.stalled, vec!["orders/lake".to_string()]);
    let view = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(view.feed.deliveries[0].status, "stalled");

    // The sink is fixed; the poison event is skipped, with a reason.
    assert!(
        message(
            service::skip(
                &srv.state,
                &admin(),
                None,
                "orders",
                "lake",
                None,
                None,
                " "
            )
            .await
            .unwrap_err()
        )
        .contains("needs a reason")
    );
    assert!(
        message(
            service::skip(
                &srv.state,
                &admin(),
                None,
                "orders",
                "lake",
                None,
                Some(99),
                "x"
            )
            .await
            .unwrap_err()
        )
        .contains("past the feed's end")
    );
    assert!(
        message(
            service::skip(
                &srv.state,
                &admin(),
                None,
                "orders",
                "lake",
                None,
                Some(1),
                "x"
            )
            .await
            .unwrap_err()
        )
        .contains("a skip goes forward")
    );
    std::fs::remove_file(&blocker).unwrap();
    let moved = service::skip(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        None,
        None,
        "event 1 is malformed",
    )
    .await
    .unwrap();
    assert_eq!((moved.from, moved.to), (1, 2));
    let detail = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(detail.gaps.len(), 1);
    let gap = &detail.gaps[0];
    assert_eq!(
        (gap.from, gap.reason.as_str(), gap.by.as_str()),
        (1, "event 1 is malformed", "alice")
    );
    assert_eq!(gap.delivery.as_deref(), Some("lake"));

    srv.delivered("orders", "lake", 5).await;
    assert_eq!(
        ids(&out),
        vec![2, 3, 4],
        "the skipped event is not delivered"
    );
    let ok = srv.pos("orders", "lake").await;
    assert_eq!(
        (ok.status.health, ok.status.consecutive_failures),
        (Health::Ok, 0)
    );

    // A recover keeps a valid position and records a gap.
    let recovered = service::recover(&srv.state, &admin(), None, "orders", "lake")
        .await
        .unwrap();
    assert_eq!((recovered.from, recovered.to), (5, 5));
    assert!(
        recovered.epoch > moved.epoch,
        "a recover starts a new epoch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feed_source_runs_only_as_a_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");

    // A submitted config that reads a feed is refused at once.
    let config = format!(
        "version: 1\nname: sneaky\npipeline:\n  source: {{ type: feed }}\n  sink: {{ type: file, config: {{ path: \"{}\", if_exists: append }} }}\n",
        out.display()
    );
    let req = serde_json::from_value(json!({"config": config})).unwrap();
    let principal = faucet_cli::runtime::Principal::caller(&srv.state, admin());
    let refused = faucet_cli::runtime::server::submit(
        &srv.state,
        &principal,
        req,
        faucet_cli::runtime::server::Approval::Required,
    )
    .await
    .unwrap_err();
    assert!(message(refused).contains("runs only as a delivery of a feed"));

    // A registered template that reads a feed, triggered on its own, is
    // refused when it runs: no delivery bound it to a range.
    let body = faucet_cli::serve::handlers::templates::TriggerBody {
        params: [("out".to_string(), json!(out.display().to_string()))].into(),
        ..Default::default()
    };
    let outcome = faucet_cli::runtime::server::trigger_template(
        srv.state.clone(),
        faucet_cli::runtime::Principal::new(admin(), faucet_cli::runtime::Origin::Trusted),
        "orders_lake".into(),
        body,
    )
    .await
    .unwrap();
    let faucet_cli::runtime::server::TriggerOutcome::Run(run) = outcome else {
        panic!("expected a run");
    };
    let mut rec = None;
    for _ in 0..400 {
        let r = srv
            .state
            .history()
            .get(&run.run.run_id)
            .await
            .unwrap()
            .unwrap();
        if r.status.is_terminal() {
            rec = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let rec = rec.expect("the run ends");
    assert_eq!(rec.status.as_str(), "failed");
    assert!(rec.feed.is_none() && rec.pipeline_name_suffix.is_none());
    let why = format!("{:?} {:?}", rec.error, rec.invocations);
    assert!(why.contains("runs only as a delivery"), "{why}");
    assert!(!out.exists());

    // A delivery whose pipeline does not read the feed is refused when made.
    let plain = "version: 1\nkind: pipeline\nname: plain\nparams:\n  out: { type: string, required: true }\npipeline:\n  source: { type: rest, config: { base_url: \"http://127.0.0.1:9\", path: \"/x\" } }\n  sink: { type: file, config: { path: \"${param.out}\", format: json_lines, if_exists: append } }\ntests:\n  suite:\n    auto: { defaults_baseline: true }\n";
    faucet_cli::templates::register(
        &srv.state.history(),
        faucet_cli::templates::store::RegisterRequest {
            id: Some("plain".into()),
            body: plain.into(),
            format: faucet_cli::serve::load::ConfigFormat::Yaml,
            description: None,
            tags: Vec::new(),
            launch: true,
            created_by: None,
        },
    )
    .await
    .unwrap();
    let wrong = service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("wrong", json!([delivery("d", "plain", &out)])),
    )
    .await
    .unwrap_err();
    assert!(message(wrong).contains("must read the feed"));
    let missing = service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("missing", json!([delivery("d", "no_such_template", &out)])),
    )
    .await;
    assert!(missing.is_err());
    // A path outside what a caller may reach is refused as the caller's.
    let outside = service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec(
            "outside",
            json!([delivery(
                "d",
                "orders_lake",
                Path::new("/etc/faucet-feed-out.jsonl")
            )]),
        ),
    )
    .await;
    assert!(outside.is_err());
    assert!(
        service::list(&srv.state, &admin(), None)
            .await
            .unwrap()
            .is_empty()
    );

    // Rules of the definition itself.
    let pipeline_file = service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("p", json!([{"name": "d", "pipeline": "p.yaml"}])),
    )
    .await
    .unwrap_err();
    assert!(message(pipeline_file).contains("only for a delivery in the --feeds file"));
    let operator = AuthContext {
        role: Role::Operator,
        ..admin()
    };
    let mut other_store = feed_spec("s", json!([]));
    other_store.store = "big".into();
    assert!(matches!(
        service::create(&srv.state, &operator, None, other_store.clone()).await,
        Err(ServeError::Forbidden(_))
    ));
    assert!(
        message(
            service::create(&srv.state, &admin(), None, other_store)
                .await
                .unwrap_err()
        )
        .contains("is not defined on this server")
    );
    let mut tenant_feed = feed_spec("t", json!([]));
    tenant_feed.tenant = Some("acme".into());
    assert!(
        message(
            service::create(&srv.state, &admin(), None, tenant_feed)
                .await
                .unwrap_err()
        )
        .contains("under the tenant")
    );

    // A template that disappears is a refusal someone fixes elsewhere (they
    // register it again): it is held and reported, not counted toward a stall
    // (SERVE-AUTO-L17).
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("orders", json!([delivery("lake", "orders_lake", &out)])),
    )
    .await
    .unwrap();
    srv.state
        .history()
        .template_delete("orders_lake", None)
        .await
        .unwrap();
    srv.append("orders", 1..=2).await;
    let refused = srv
        .until("orders", "lake", true, "a held refusal", |p| {
            p.status.last_error.is_some()
        })
        .await;
    assert_eq!(refused.cursor, 1);
    assert!(!refused.claimed, "the claimer released its own claim");
    assert_eq!(
        refused.status.consecutive_failures, 0,
        "a held refusal is not counted"
    );
    assert_eq!(
        refused.status.last_error.as_deref(),
        Some("the template was not found")
    );
    assert_eq!(refused.status.last_run.as_ref().unwrap().outcome, "refused");
    assert!(refused.status.last_run.as_ref().unwrap().run_id.is_none());

    // An update may not rename the feed or move it to another store.
    let mut renamed = feed_spec("orders2", json!([]));
    renamed.description = None;
    assert!(
        message(
            service::update(&srv.state, &admin(), None, "orders", renamed)
                .await
                .unwrap_err()
        )
        .contains("cannot be renamed")
    );
    let mut moved = feed_spec("orders", json!([]));
    moved.store = "big".into();
    assert!(
        message(
            service::update(&srv.state, &admin(), None, "orders", moved)
                .await
                .unwrap_err()
        )
        .contains("another store")
    );
}

/// A recovered claim whose run finished before any scheduler looked at it
/// is recorded as delivered: progress is measured from the claim's start,
/// which the run's own record keeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovered_claim_whose_run_already_finished_is_recorded_as_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    srv.state.feeds().stop_scheduling();
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("orders", json!([delivery("lake", "orders_lake", &out)])),
    )
    .await
    .unwrap();
    srv.append("orders", 1..=2).await;
    let rt = srv.state.feeds();
    let found = service::find(&srv.state, None, "orders").await.unwrap();
    let dref = found.feed.delivery("lake").unwrap().clone();
    let (store, _) = srv.store("orders").await;
    let claim = store
        .claim(
            &store_calls(),
            &dref.uid,
            Seq(1),
            Seq(3),
            rt.owner(),
            runner::CLAIM_TTL,
        )
        .await
        .unwrap()
        .unwrap();
    let binding = FeedBinding::new(
        dref.uid.clone(),
        claim.epoch,
        claim.id.clone(),
        claim.from,
        claim.to,
        "default",
    );
    let run_id = runner::submit(
        &srv.state,
        &rt,
        &found.feed,
        &found.feed.spec.deliveries[0],
        &binding,
    )
    .await
    .unwrap();
    let history = srv.state.history();
    let ended = || async {
        let rec = history.get(&run_id).await.unwrap().unwrap();
        rec.status.is_terminal()
    };
    for _ in 0..600 {
        if ended().await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ended().await, "the run ends");

    let done = srv.delivered("orders", "lake", 3).await;
    let last = done.status.last_run.unwrap();
    assert_eq!(last.outcome, "delivered");
    assert_eq!((last.from, last.to), (1, 3));
    assert_eq!(last.run_id.as_deref(), Some(run_id.as_str()));
    assert_eq!(done.status.consecutive_failures, 0);
    assert_eq!(ids(&out), vec![1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_between_submit_and_the_status_write_is_recovered_by_the_claim_label() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("orders", json!([delivery("lake", "orders_lake", &out)])),
    )
    .await
    .unwrap();
    // Paused, so only this test claims: a pause starts no run but a claim
    // that exists is still followed to its end.
    service::pause(&srv.state, &admin(), None, "orders", "lake", None)
        .await
        .unwrap();
    srv.append("orders", 1..=2).await;

    // The claim and the submit happened; the status write did not.
    let rt = srv.state.feeds();
    let found = service::find(&srv.state, None, "orders").await.unwrap();
    let dref = found.feed.delivery("lake").unwrap().clone();
    let (store, _) = srv.store("orders").await;
    let claim = store
        .claim(
            &store_calls(),
            &dref.uid,
            Seq(1),
            Seq(3),
            rt.owner(),
            runner::CLAIM_TTL,
        )
        .await
        .unwrap()
        .unwrap();
    let binding = FeedBinding::new(
        dref.uid.clone(),
        claim.epoch,
        claim.id.clone(),
        claim.from,
        claim.to,
        "default",
    );
    let run_id = runner::submit(
        &srv.state,
        &rt,
        &found.feed,
        &found.feed.spec.deliveries[0],
        &binding,
    )
    .await
    .unwrap();
    assert!(srv.pos("orders", "lake").await.status.claim.is_none());
    // The same claim submitted again is the same run.
    let replay = runner::submit(
        &srv.state,
        &rt,
        &found.feed,
        &found.feed.spec.deliveries[0],
        &binding,
    )
    .await
    .unwrap();
    assert_eq!(replay, run_id);

    let done = srv.delivered("orders", "lake", 3).await;
    let last = done.status.last_run.unwrap();
    assert_eq!(last.outcome, "delivered");
    assert_eq!(last.run_id.as_deref(), Some(run_id.as_str()));
    assert_eq!(last.claim, claim.id.as_str());
    assert_eq!(ids(&out), vec![1, 2]);

    // A claim nobody submitted a run for is left to its time limit, and a
    // drain's claim is never touched.
    srv.append("orders", 3..=3).await;
    let orphan = store
        .claim(
            &store_calls(),
            &dref.uid,
            Seq(3),
            Seq(4),
            rt.owner(),
            Duration::from_secs(2),
        )
        .await
        .unwrap()
        .unwrap();
    for _ in 0..3 {
        srv.tick().await;
    }
    let held = srv.pos("orders", "lake").await;
    assert!(held.claimed && held.cursor == 3, "{held:?}");
    assert_ne!(
        held.status.last_run.as_ref().unwrap().claim,
        orphan.id.as_str()
    );
    // Once it expires the range is claimed again and delivered.
    service::resume(&srv.state, &admin(), None, "orders", "lake")
        .await
        .unwrap();
    srv.delivered("orders", "lake", 4).await;
    assert_eq!(ids(&out), vec![1, 2, 3]);

    // Rolling back a delivery run pauses the delivery and says what a resume does.
    let rec = srv.state.history().get(&run_id).await.unwrap().unwrap();
    let bound = rec.feed.clone().unwrap();
    let note = service::pause_for_rollback(&srv.state, &admin(), &run_id, &bound)
        .await
        .unwrap();
    assert!(
        note.contains("delivery 'lake' of feed 'orders' is paused"),
        "{note}"
    );
    assert!(note.contains("replay the delivery from event 1"), "{note}");
    let paused = srv.pos("orders", "lake").await;
    assert!(
        paused
            .status
            .paused
            .as_ref()
            .unwrap()
            .reason
            .as_deref()
            .unwrap()
            .contains("rolled back")
    );
    let mut lost = bound.clone();
    lost.to = 9;
    let note = service::pause_for_rollback(&srv.state, &admin(), &run_id, &lost)
        .await
        .unwrap();
    assert!(
        note.contains("resuming the delivery redelivers these events"),
        "{note}"
    );
    let mut gone = bound.clone();
    gone.delivery = "nope".into();
    assert!(
        service::pause_for_rollback(&srv.state, &admin(), &run_id, &gone)
            .await
            .is_none()
    );
    let audit = srv
        .state
        .history()
        .list_audit(&faucet_cli::serve::history::AuditFilter {
            action: Some("feed.pause".into()),
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!audit.is_empty(), "the pause is audited");
    srv.append("orders", 4..=4).await;
    for _ in 0..5 {
        srv.tick().await;
    }
    let still = srv.pos("orders", "lake").await;
    assert!(still.cursor == 4 && !still.claimed, "{still:?}");
}

/// A `--feeds` file holds its delivery params as written: views show a
/// param its template declares secret as the keep marker and a string that
/// held a `${…}` reference as the reference, and a file-read value is
/// scrubbed from the logs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feeds_file_shows_its_secret_and_referenced_params_masked() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    unsafe { std::env::set_var("FEED_TEST_REGION", "region-from-env") };
    let token_file = root.join("token");
    std::fs::write(&token_file, "file-held-bearer-value").unwrap();
    let feeds = root.join("feeds.yaml");
    std::fs::write(
        &feeds,
        format!(
            "version: 1\nfeeds:\n  - name: orders\n    ingest: {{ auth: {{ tokens: managed }} }}\n    deliveries:\n      - name: lake\n        template:\n          id: secret_lake\n          params:\n            out: \"{}\"\n            api_key: literal-api-key-value\n            region: \"${{env:FEED_TEST_REGION}}\"\n            header: \"Bearer ${{file:{}}}\"\n",
            root.join("lake.jsonl").display(),
            token_file.display()
        ),
    )
    .unwrap();
    let feeds_arg = feeds.display().to_string();
    let history = format!("sqlite:{}", root.join("history.db").display());
    let cfg = config(root, &history, &["--feeds", &feeds_arg]);
    let srv = Srv::over(&cfg).await;
    srv.state.feeds().stop_scheduling();
    register_with_secret(&srv.state, "secret_lake", &root.join("state")).await;
    srv.state.feeds().refresh(&srv.state).await.unwrap();

    let view = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    let params = &view.feed.spec.deliveries[0]
        .template
        .as_ref()
        .unwrap()
        .params;
    assert_eq!(params["api_key"], json!({"$sealed": true}));
    assert_eq!(params["region"], json!("${env:FEED_TEST_REGION}"));
    assert_eq!(
        params["header"],
        json!(format!("Bearer ${{file:{}}}", token_file.display()))
    );
    assert_eq!(
        params["out"],
        json!(root.join("lake.jsonl").display().to_string())
    );
    let shown = serde_json::to_string(&view).unwrap();
    for value in [
        "literal-api-key-value",
        "region-from-env",
        "file-held-bearer-value",
    ] {
        assert!(!shown.contains(value), "{value} in {shown}");
    }
    // What the delivery runs with is the resolved value.
    let snapshot = srv.state.feeds().snapshot();
    let feed = snapshot.feed(None, "orders").unwrap();
    let runs_with = &feed.spec.deliveries[0].template.as_ref().unwrap().params;
    assert_eq!(runs_with["region"], json!("region-from-env"));
    for value in ["literal-api-key-value", "file-held-bearer-value"] {
        assert!(
            !faucet_cli::secrets::registry::redact(&format!("log {value}")).contains(value),
            "{value} is scrubbed from logs"
        );
    }
}

/// A feed store name redefined to another database leaves the feed's
/// events behind: the feed is blocked (no rows are created in the new
/// store, senders get 503) until an admin adopts the new store, which starts
/// it empty there, its old positions forgotten even after a replay bumped
/// their epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feed_whose_store_changed_is_blocked_until_its_new_store_is_adopted() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let history = format!("sqlite:{}", root.join("history.db").display());
    let first = format!("x=sqlite:{}", root.join("x1.db").display());
    let mut srv = Srv::over(&config(root, &history, &["--feed-store", &first])).await;
    srv.state.feeds().stop_scheduling();
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    let mut spec = feed_spec("orders", json!([delivery("lake", "orders_lake", &out)]));
    spec.store = "x".into();
    service::create(&srv.state, &admin(), None, spec)
        .await
        .unwrap();
    srv.append("orders", 1..=2).await;
    srv.delivered("orders", "lake", 3).await;
    service::replay(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        service::Position::Seq(1),
    )
    .await
    .unwrap();
    srv.delivered("orders", "lake", 3).await;
    assert_eq!(ids(&out), vec![1, 2, 1, 2]);
    let uid = service::find(&srv.state, None, "orders")
        .await
        .unwrap()
        .feed
        .uid
        .clone();
    drop(srv);

    // The name `x` now points to another, empty database.
    let second_db = root.join("x2.db");
    let second = format!("x=sqlite:{}", second_db.display());
    let cfg = config(root, &history, &["--feed-store", &second]);
    let mut srv = Srv::over(&cfg).await;
    srv.state.feeds().stop_scheduling();
    srv.state.feeds().refresh(&srv.state).await.unwrap();
    let view = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(view.feed.status, "store_moved");
    assert!(
        view.feed.warnings.iter().any(|w| w.contains("adopt")),
        "{:?}",
        view.feed.warnings
    );
    assert_eq!(
        srv.state.feeds().readiness().store_moved,
        vec!["orders".to_string()]
    );
    for _ in 0..3 {
        srv.tick().await;
    }
    let raw = srv.state.feeds().stores().get("x").await.unwrap();
    assert!(
        raw.heads(&store_calls(), std::slice::from_ref(&uid))
            .await
            .unwrap()
            .is_empty(),
        "nothing is created in the new store"
    );
    let (_, token) = service::token_create(&srv.state, &admin(), None, "orders", "s", None)
        .await
        .unwrap();
    let base = srv.http().await;
    let refused = reqwest::Client::new()
        .post(format!("{base}/v1/feeds/orders/events"))
        .bearer_auth(&token)
        .header("content-type", "application/json")
        .body("{\"id\": 9}")
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status().as_u16(), 503);
    assert!(refused.headers().get("retry-after").is_some());
    assert!(
        service::adopt_store(&srv.state, &admin(), None, "nope")
            .await
            .is_err()
    );

    // Adopted: empty in the new store, delivering from its start.
    let adopted = service::adopt_store(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(
        (adopted.store.as_str(), adopted.abandoned_store.as_str()),
        ("x", "x")
    );
    assert_ne!(adopted.store_id, adopted.abandoned_store_id);
    assert!(matches!(
        service::adopt_store(&srv.state, &admin(), None, "orders").await,
        Err(ServeError::Conflict(_))
    ));
    let view = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_ne!(view.feed.status, "store_moved");
    srv.append("orders", 3..=3).await;
    let pos = srv.delivered("orders", "lake", 2).await;
    assert_ne!(pos.status.health, Health::Held, "the old bookmark is gone");
    assert_eq!(ids(&out), vec![1, 2, 1, 2, 3]);

    // Deleting the feed forgets which store held it.
    let binding = format!("feed_store:{uid}");
    assert!(
        srv.state
            .history()
            .meta_get(&binding)
            .await
            .unwrap()
            .is_some()
    );
    service::delete(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(srv.state.history().meta_get(&binding).await.unwrap(), None);
}

/// A `--feeds` file feed whose store changed fails the server's start,
/// naming the feed and the remedy; adopting every moved feed of the store at
/// once lets it start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feeds_file_feed_moved_to_another_store_fails_the_start_until_adopted() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let feeds = root.join("feeds.yaml");
    std::fs::write(
        &feeds,
        "version: 1\nfeeds:\n  - name: orders\n    store: x\n    ingest: { auth: { tokens: managed } }\n  - name: refunds\n    store: x\n    ingest: { auth: { tokens: managed } }\n",
    )
    .unwrap();
    let feeds_arg = feeds.display().to_string();
    let history = format!("sqlite:{}", root.join("history.db").display());
    let start = |db: &str| {
        let store = format!("x=sqlite:{}", root.join(db).display());
        config(
            root,
            &history,
            &["--feeds", &feeds_arg, "--feed-store", &store],
        )
    };
    let srv = Srv::over(&start("x1.db")).await;
    srv.state.feeds().stop_scheduling();
    service::refuse_moved_file_feeds(&srv.state).await.unwrap();
    srv.append("orders", 1..=2).await;
    drop(srv);

    let srv = Srv::over(&start("x2.db")).await;
    srv.state.feeds().stop_scheduling();
    let refused = service::refuse_moved_file_feeds(&srv.state)
        .await
        .unwrap_err();
    for want in ["'orders'", "'refunds'", "adopt-store", "different store"] {
        assert!(refused.contains(want), "{want}: {refused}");
    }
    let (done, failed) = service::adopt_store_all(&srv.state, &admin(), Some("x"))
        .await
        .unwrap();
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(done.len(), 2);
    service::refuse_moved_file_feeds(&srv.state).await.unwrap();
    let (store, uid) = srv.store("orders").await;
    let head = store
        .heads(&store_calls(), std::slice::from_ref(&uid))
        .await
        .unwrap()
        .remove(0);
    assert_eq!(head.watermark.get(), 0, "it starts empty");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feeds_file_delivers_a_pipeline_file_and_is_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let out = root.join("lake.jsonl");
    std::fs::write(
        root.join("lake.yaml"),
        format!(
            "version: 1\nname: file_lake\npipeline:\n  source: {{ type: feed }}\n  sink: {{ type: file, config: {{ path: \"{}\", if_exists: append }} }}\n  state: {{ type: file, config: {{ path: \"{}\" }} }}\n",
            out.display(),
            root.join("state").display()
        ),
    )
    .unwrap();
    let feeds = root.join("feeds.yaml");
    std::fs::write(
        &feeds,
        "version: 1\nfeeds:\n  - name: orders\n    ingest: { auth: { signature: { header: X-Signature, secret: file-hmac-secret } } }\n    deliveries:\n      - name: lake\n        pipeline: lake.yaml\n        flush: { max_events: 1, min_interval: 0s }\n",
    )
    .unwrap();
    let feeds_arg = feeds.display().to_string();
    let history = format!("sqlite:{}", root.join("history.db").display());
    let cfg = config(root, &history, &["--feeds", &feeds_arg]);
    let mut srv = Srv::over(&cfg).await;
    let rt = srv.state.feeds();
    rt.lease_tick(&srv.state).await;
    assert!(
        rt.started(),
        "a feeds file with a feed starts the scheduler"
    );
    srv.tick().await;

    service::check_file_deliveries(&srv.state).await.unwrap();
    let listed = service::list(&srv.state, &admin(), None).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(serde_json::to_value(listed[0].source).unwrap(), "file");
    assert_eq!(
        listed[0]
            .spec
            .ingest
            .auth
            .signature
            .as_ref()
            .unwrap()
            .secret,
        "$sealed"
    );
    let snapshot = rt.snapshot();
    let feed = snapshot.feed(None, "orders").unwrap();
    assert_eq!(
        feed.spec.ingest.auth.signature.as_ref().unwrap().secret,
        "file-hmac-secret"
    );
    let uid = feed.uid.clone();

    srv.append("orders", 1..=2).await;
    srv.delivered("orders", "lake", 3).await;
    assert_eq!(ids(&out), vec![1, 2]);
    let state_files: Vec<String> = std::fs::read_dir(root.join("state"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    let short = feed.delivery("lake").unwrap().short_id();
    assert!(
        state_files
            .iter()
            .any(|f| f.contains(&format!("file_lake.{short}"))),
        "{state_files:?}"
    );

    // The file's feed is read-only, and its name is taken.
    for refusal in [
        service::update(
            &srv.state,
            &admin(),
            None,
            "orders",
            feed_spec("orders", json!([])),
        )
        .await
        .err(),
        service::delete(&srv.state, &admin(), None, "orders")
            .await
            .err(),
        service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
            .await
            .err(),
    ] {
        let m = message(refusal.unwrap());
        assert!(m.contains("--feeds file"), "{m}");
    }
    assert!(
        message(
            service::token_create(&srv.state, &admin(), None, "orders", "ci", None)
                .await
                .unwrap_err()
        )
        .contains("does not use tokens")
    );
    // It can still be paused and resumed at run time.
    service::pause(&srv.state, &admin(), None, "orders", "lake", None)
        .await
        .unwrap();
    srv.append("orders", 3..=3).await;
    for _ in 0..5 {
        srv.tick().await;
    }
    assert_eq!(srv.pos("orders", "lake").await.cursor, 3);
    service::resume(&srv.state, &admin(), None, "orders", "lake")
        .await
        .unwrap();
    srv.delivered("orders", "lake", 4).await;
    // A restart with a changed file keeps the feed's uid and position; a
    // delivery the file no longer lists is removed from the store. (The
    // store handle is carried over: one process holds its lock.)
    let (store, _) = srv.store("orders").await;
    std::fs::write(
        &feeds,
        "version: 1\nfeeds:\n  - name: orders\n    ingest: { auth: { tokens: managed } }\n",
    )
    .unwrap();
    let reloaded = spec::load_file(&feeds).await.unwrap();
    let next = stores::Stores::from_config(&cfg);
    next.install("default", store.clone()).await;
    srv.state
        .set_feeds(FeedsRuntime::new(cfg.feeds.clone(), reloaded, next));
    srv.tick().await;
    let (_, same) = srv.store("orders").await;
    assert_eq!(same, uid);
    let ids_doc = srv
        .state
        .history()
        .meta_get("feed_uid:-/orders")
        .await
        .unwrap()
        .unwrap();
    assert!(
        ids_doc.contains(uid.as_str()) && !ids_doc.contains("lake"),
        "{ids_doc}"
    );
    let head = store
        .heads(&store_calls(), std::slice::from_ref(&same))
        .await
        .unwrap()
        .remove(0);
    assert_eq!(head.watermark, Seq(3));
    assert!(head.deliveries.is_empty(), "the dropped delivery is gone");
    let (_, text) = service::token_create(&srv.state, &admin(), None, "orders", "ci", None)
        .await
        .unwrap();
    assert!(
        srv.state
            .feeds()
            .snapshot()
            .token(&service::token_hash(&text))
            .is_some()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenants_feeds_are_scoped_limited_sealed_and_purged_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let srv = Srv::start(root, &[]).await;
    let history = srv.state.history();
    let now = chrono::Utc::now();
    for (id, limits) in [
        ("acme", json!({"max_feeds": 1, "max_feed_bytes": 4096})),
        ("globex", json!({})),
    ] {
        let rec = serde_json::from_value(json!({
            "id": id, "limits": limits, "created_at": now, "updated_at": now, "created_by": "alice"
        }))
        .unwrap();
        history.tenant_upsert(&rec).await.unwrap();
    }
    let acme = AuthContext {
        principal: "acme-app".into(),
        role: Role::Operator,
        source_ip: None,
        tenant: Some("acme".into()),
    };
    let signed: FeedSpec = serde_json::from_value(json!({
        "name": "orders",
        "ingest": {"auth": {"tokens": "managed", "signature": {"header": "X-Signature", "secret": "tenant-hmac"}}}
    }))
    .unwrap();
    let made = service::create(&srv.state, &acme, None, signed)
        .await
        .unwrap();
    assert_eq!(made.tenant.as_deref(), Some("acme"));
    assert_eq!(
        made.spec.ingest.auth.signature.as_ref().unwrap().secret,
        "$sealed"
    );
    // Stored sealed; opened only in the server's own snapshot.
    let stored = history.feed_get("acme/orders").await.unwrap().unwrap();
    let secret = &stored.spec.ingest.auth.signature.as_ref().unwrap().secret;
    assert!(secret.starts_with("$sealed:") && !secret.contains("tenant-hmac"));
    let snapshot = srv.state.feeds().snapshot();
    let feed = snapshot.feed(Some("acme"), "orders").unwrap();
    assert_eq!(
        feed.spec.ingest.auth.signature.as_ref().unwrap().secret,
        "tenant-hmac"
    );
    assert!(
        feed.spec.sealed(),
        "a tenant feed seals payloads by default"
    );
    assert_eq!(feed.label(), "acme/orders");

    // The tenant's quota, and its walls.
    let second = service::create(&srv.state, &acme, None, feed_spec("more", json!([]))).await;
    assert!(message(second.unwrap_err()).contains("max_feeds: 1"));
    assert!(matches!(
        service::get(&srv.state, &acme, Some("globex"), "orders").await,
        Err(ServeError::NotFound)
    ));
    assert_eq!(
        service::list(&srv.state, &acme, None).await.unwrap().len(),
        1
    );
    assert!(
        service::list(&srv.state, &admin(), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        service::list(&srv.state, &admin(), Some("acme"))
            .await
            .unwrap()
            .len(),
        1
    );
    let mut wrong = feed_spec("x", json!([]));
    wrong.tenant = Some("globex".into());
    assert!(matches!(
        service::create(&srv.state, &acme, None, wrong).await,
        Err(ServeError::Forbidden(_))
    ));
    let ghost = service::create(
        &srv.state,
        &admin(),
        Some("nobody"),
        feed_spec("x", json!([])),
    )
    .await;
    assert!(message(ghost.unwrap_err()).contains("does not exist"));

    // The stored-bytes quota is checked by the store when events arrive.
    let store = srv.state.feeds().store_for(&feed).await.unwrap();
    let big = NewEvent::new("application/json", vec![b'x'; 3000]);
    store
        .append(&store_calls(), &feed.uid, vec![big.clone()])
        .await
        .unwrap();
    let full = store
        .append(&store_calls(), &feed.uid, vec![big])
        .await
        .unwrap_err();
    assert!(full.to_string().contains("is full"), "{full}");
    let (_, token) = service::token_create(&srv.state, &acme, None, "orders", "ci", None)
        .await
        .unwrap();

    // The signature secret is kept across an edit that sends the marker back.
    let mut edit = made.spec.clone();
    edit.description = Some("edited".into());
    let edited = service::update(&srv.state, &acme, None, "orders", edit)
        .await
        .unwrap();
    assert_eq!(edited.revision, 2);
    let kept = history.feed_get("acme/orders").await.unwrap().unwrap();
    assert_eq!(
        &kept.spec.ingest.auth.signature.as_ref().unwrap().secret,
        secret
    );

    // Deleting the tenant purges its feeds: events, tokens, definitions.
    let report = faucet_cli::serve::tenants::delete_tenant(&srv.state, "acme")
        .await
        .unwrap();
    assert_eq!(report.feeds, 1);
    assert!(
        store
            .heads(&store_calls(), std::slice::from_ref(&feed.uid))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(history.feed_get("acme/orders").await.unwrap().is_none());
    assert!(history.feed_token_list(None).await.unwrap().is_empty());
    srv.state.feeds().refresh(&srv.state).await.unwrap();
    assert!(
        srv.state
            .feeds()
            .snapshot()
            .token(&service::token_hash(&token))
            .is_none()
    );
    assert_eq!(
        service::purge_tenant(&srv.state, "globex").await.unwrap(),
        0
    );
}

/// The feed methods of a run-history backend.
async fn history_round_trip(h: Arc<dyn faucet_cli::serve::history::RunHistory>) {
    use faucet_cli::serve::history::feeds::{FeedRecord, FeedTokenRecord};
    let now = chrono::Utc::now();
    assert_eq!(h.feed_count().await.unwrap(), 0);
    let rec = FeedRecord::new(
        feed_spec("orders", json!([{"name": "lake", "template": {"id": "t"}}])),
        "alice",
        now,
    );
    assert!(h.feed_insert(&rec).await.unwrap());
    assert!(!h.feed_insert(&rec).await.unwrap(), "the key is taken");
    let mut tenant = feed_spec("orders", json!([]));
    tenant.tenant = Some("acme".into());
    let other = FeedRecord::new(tenant, "bob", now);
    assert!(
        h.feed_insert(&other).await.unwrap(),
        "a tenant's feed has its own key"
    );
    assert_eq!(h.feed_count().await.unwrap(), 2);
    assert_eq!(
        h.feed_list()
            .await
            .unwrap()
            .iter()
            .map(|r| r.key())
            .collect::<Vec<_>>(),
        ["-/orders", "acme/orders"]
    );

    let mut spec = rec.spec.clone();
    spec.description = Some("d".into());
    let (next, _) = rec.revised(spec, "alice", now, "updated", vec![]);
    assert!(h.feed_replace(&rec, &next).await.unwrap());
    assert!(
        !h.feed_replace(&rec, &next).await.unwrap(),
        "the stored record moved on"
    );
    let moved_key = FeedRecord::new(feed_spec("elsewhere", json!([])), "alice", now);
    assert!(!h.feed_replace(&next, &moved_key).await.unwrap());
    let got = h.feed_get("-/orders").await.unwrap().unwrap();
    assert_eq!(
        (got.revision, got.spec.description.as_deref()),
        (2, Some("d"))
    );
    assert_eq!(got.deliveries["lake"].uid, rec.deliveries["lake"].uid);
    assert!(h.feed_get("-/nope").await.unwrap().is_none());

    let token = |id: &str, feed: &str| FeedTokenRecord {
        id: id.into(),
        feed: feed.into(),
        name: "ci".into(),
        hash: service::token_hash(id),
        prefix: "fdt_".into(),
        created_at: now,
        created_by: "alice".into(),
        expires_at: None,
        revoked_at: None,
        revoked_by: None,
        last_used_at: None,
    };
    let (a, b) = (token("t1", &rec.uid), token("t2", &other.uid));
    assert!(h.feed_token_insert(&a).await.unwrap());
    assert!(!h.feed_token_insert(&a).await.unwrap());
    assert!(h.feed_token_insert(&b).await.unwrap());
    assert_eq!(h.feed_token_list(None).await.unwrap().len(), 2);
    assert_eq!(
        h.feed_token_list(Some(&rec.uid)).await.unwrap(),
        vec![a.clone()]
    );
    let mut used = a.clone();
    used.last_used_at = Some(now);
    assert!(h.feed_token_replace(&a, &used).await.unwrap());
    assert!(!h.feed_token_replace(&a, &used).await.unwrap());
    assert!(
        !h.feed_token_replace(&used, &b).await.unwrap(),
        "a token keeps its id"
    );

    // Deleting a feed takes its tokens; deleting a tenant takes its feeds.
    assert!(h.feed_delete("-/orders").await.unwrap());
    assert!(!h.feed_delete("-/orders").await.unwrap());
    assert_eq!(h.feed_token_list(None).await.unwrap(), vec![b.clone()]);

    // A compare-and-delete removes only the exact record, with its tokens.
    assert!(h.feed_insert(&next).await.unwrap());
    assert!(h.feed_token_insert(&a).await.unwrap());
    assert!(!h.feed_remove(&rec).await.unwrap(), "the record moved on");
    assert_eq!(h.feed_token_list(None).await.unwrap().len(), 2);
    assert!(h.feed_remove(&next).await.unwrap());
    assert!(!h.feed_remove(&next).await.unwrap());
    assert_eq!(h.feed_token_list(None).await.unwrap(), vec![b]);
    h.tenant_delete("acme").await.unwrap();
    assert_eq!(h.feed_count().await.unwrap(), 0);
    assert!(h.feed_token_list(None).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feed_definition_and_its_tokens_round_trip_through_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &[]).await;
    history_round_trip(srv.state.history()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_servers_on_one_postgres_deliver_each_range_once() {
    use testcontainers::runners::AsyncRunner;
    let pg = testcontainers_modules::postgres::Postgres::default()
        .start()
        .await
        .expect("a PostgreSQL container (Docker)");
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let cfg = config(root, &url, &[]);
    let mut a = Srv::over(&cfg).await;
    let mut b = Srv::over(&cfg).await;
    history_round_trip(a.state.history()).await;
    register(&a.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    let mut d = delivery("lake", "orders_lake", &out);
    d["max_batch"] = json!({"events": 2});
    service::create(&a.state, &admin(), None, feed_spec("orders", json!([d])))
        .await
        .unwrap();

    // The second server learns of the feed from the shared history, and
    // each server reads the store through its own handle.
    assert!(!b.state.feeds().started());
    b.state.feeds().lease_tick(&b.state).await;
    assert!(b.state.feeds().started());
    b.tick().await;
    let (store_a, uid) = a.store("orders").await;
    let (store_b, _) = b.store("orders").await;
    assert!(!Arc::ptr_eq(&store_a, &store_b));
    assert_eq!(store_a.capabilities().backend, "postgres");
    assert_ne!(a.state.feeds().owner(), b.state.feeds().owner());

    a.append("orders", 1..=7).await;
    for _ in 0..600 {
        a.tick().await;
        b.tick().await;
        let p = a.pos("orders", "lake").await;
        if p.cursor == 8 && !p.claimed && p.status.claim.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert_eq!(
        ids(&out),
        vec![1, 2, 3, 4, 5, 6, 7],
        "every event once, in order"
    );

    // One run per claimed range, whichever server claimed it.
    let runs = a
        .state
        .history()
        .list(&faucet_cli::serve::history::ListFilter {
            labels: vec![faucet_cli::serve::history::labels::LabelFilter {
                key: "feed".into(),
                value: Some("orders".into()),
            }],
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .runs;
    let mut ranges: Vec<(u64, u64)> = runs
        .iter()
        .map(|r| {
            let f = r.feed.as_ref().unwrap();
            (f.from, f.to)
        })
        .collect();
    ranges.sort();
    assert_eq!(ranges, vec![(1, 3), (3, 5), (5, 7), (7, 8)]);
    let head = store_b
        .heads(&store_calls(), std::slice::from_ref(&uid))
        .await
        .unwrap()
        .remove(0);
    assert_eq!(head.deliveries[0].cursor, Seq(8));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_started_server_delivers_a_feeds_file_and_reports_feeds_in_readyz() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let out = root.join("lake.jsonl");
    std::fs::write(
        root.join("lake.yaml"),
        format!(
            "version: 1\nname: file_lake\npipeline:\n  source: {{ type: feed }}\n  sink: {{ type: file, config: {{ path: \"{}\", if_exists: append }} }}\n",
            out.display()
        ),
    )
    .unwrap();
    let feeds = root.join("feeds.yaml");
    std::fs::write(
        &feeds,
        "version: 1\nfeeds:\n  - name: orders\n    ingest: { auth: { tokens: managed } }\n    deliveries:\n      - name: lake\n        pipeline: lake.yaml\n        flush: { max_events: 1, min_interval: 0s }\n",
    )
    .unwrap();
    let feeds_arg = feeds.display().to_string();
    let history = format!("sqlite:{}", root.join("history.db").display());

    // What could lose or split feeds is refused before anything starts.
    let memory = try_config(root, "memory", "127.0.0.1:0", &["--feeds", &feeds_arg]).unwrap_err();
    assert!(memory.to_string().contains("--history memory"), "{memory}");
    let cluster = try_config(
        root,
        &history,
        "127.0.0.1:0",
        &["--feeds", &feeds_arg, "--cluster"],
    )
    .unwrap_err();
    assert!(cluster.to_string().contains("SQLite"), "{cluster}");
    for bad in [
        vec!["--feed-store", "nope"],
        vec!["--feed-store", "=sqlite:/x.db"],
        vec!["--feed-store", "default=sqlite:/x.db"],
        vec![
            "--feed-store",
            "a=sqlite:/x.db",
            "--feed-store",
            "a=sqlite:/y.db",
        ],
        vec!["--feed-store", "a=mysql://h/db"],
    ] {
        assert!(
            try_config(root, &history, "127.0.0.1:0", &bad).is_err(),
            "{bad:?}"
        );
    }
    let named = try_config(
        root,
        &history,
        "127.0.0.1:0",
        &["--feed-store", "big=sqlite:/data/big.db"],
    )
    .unwrap();
    assert_eq!(named.feeds.stores["big"], "sqlite:/data/big.db");

    let port = ports::free_port();
    let listen = format!("127.0.0.1:{port}");
    let mut cfg = try_config(root, &history, &listen, &["--feeds", &feeds_arg]).unwrap();
    cfg.log_level = "warn".into();
    tokio::spawn(async move {
        let _ = faucet_cli::serve::run_server(
            cfg,
            faucet_cli::serve::McpServeSettings {
                enabled: false,
                allow_mutations: false,
            },
        )
        .await;
    });
    let client = reqwest::Client::new();
    let ready = format!("http://{listen}/readyz");
    let mut body = Value::Null;
    for _ in 0..400 {
        if let Ok(r) = client.get(&ready).send().await
            && let Ok(v) = r.json::<Value>().await
            && v["feeds"]["feeds"] == 1
        {
            body = v;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(body["feeds"]["started"], true, "{body}");
    assert_eq!(body["feeds"]["store_ok"], true, "{body}");
    // The anonymous endpoint reports opaque ids and counts, never names. (The
    // old assertions only pinned empty lists; the lists stay arrays.)
    assert_eq!(body["feeds"]["stalled"], json!([]));
    assert_eq!(body["feeds"]["held"], json!([]));
    assert_eq!(body["feeds"]["stalled_count"], 0);
    assert_eq!(body["feeds"]["held_count"], 0);
    assert_eq!(body["status"], "ready");

    // Events appended to the store are delivered by the server's own loop.
    let h = faucet_cli::serve::history::connect(
        &faucet_cli::serve::config::HistoryBackendSpec::Sqlite(history.clone()),
        Duration::from_secs(60),
        Duration::from_secs(30),
        "reader",
    )
    .await
    .unwrap();
    let ids_doc: Value =
        serde_json::from_str(&h.meta_get("feed_uid:-/orders").await.unwrap().unwrap()).unwrap();
    let uid = FeedUid::new(ids_doc["uid"].as_str().unwrap()).unwrap();
    let store = faucet_common_feed::SqliteFeedStore::open(
        root.join("feeds.db"),
        &faucet_common_feed::SqliteOptions::new(),
    )
    .await
    .unwrap();
    let events = (1..=2)
        .map(|i| NewEvent::new("application/json", format!("{{\"id\":{i}}}").into_bytes()))
        .collect();
    store.append(&store_calls(), &uid, events).await.unwrap();
    for _ in 0..600 {
        if ids(&out).len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(ids(&out), vec![1, 2]);
    // The claim is released once the run is over.
    let mut released = false;
    for _ in 0..400 {
        let head = store
            .heads(&store_calls(), std::slice::from_ref(&uid))
            .await
            .unwrap()
            .remove(0);
        if head.deliveries[0].cursor == Seq(3) && head.deliveries[0].claim.is_none() {
            released = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        released,
        "the scheduler releases the claim of a finished run"
    );
}

fn bob() -> AuthContext {
    AuthContext {
        principal: "bob".into(),
        role: Role::Admin,
        source_ip: None,
        tenant: None,
    }
}

async fn register_with_secret(state: &ServerState, id: &str, state_dir: &Path) {
    let body = format!(
        "version: 1\nkind: pipeline\nname: {id}\nparams:\n  out: {{ type: string, required: true }}\n  api_key: {{ type: string, secret: true, default: none }}\npipeline:\n  source: {{ type: feed }}\n  sink: {{ type: file, config: {{ path: \"${{param.out}}\", format: json_lines, if_exists: append }} }}\n  state: {{ type: file, config: {{ path: \"{}\" }} }}\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        state_dir.display()
    );
    faucet_cli::templates::register(
        &state.history(),
        faucet_cli::templates::store::RegisterRequest {
            id: Some(id.into()),
            body,
            format: faucet_cli::serve::load::ConfigFormat::Yaml,
            description: None,
            tags: Vec::new(),
            launch: true,
            created_by: None,
        },
    )
    .await
    .unwrap();
}

fn pending(changed: service::Changed) -> faucet_cli::serve::changes::ChangeRequest {
    match changed {
        service::Changed::Pending(c) => *c,
        service::Changed::Applied(v) => panic!("applied without approval: {v:?}"),
    }
}

fn applied(changed: service::Changed) -> Option<service::FeedView> {
    match changed {
        service::Changed::Applied(v) => v.map(|v| *v),
        service::Changed::Pending(c) => panic!("unexpectedly gated: {}", c.id),
    }
}

/// Under `--require-approval run` a feed change that adds or edits a delivery
/// is a change request; only an approved one makes a feed whose deliveries
/// run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn under_run_approval_a_delivery_change_is_a_change_request() {
    use faucet_cli::serve::changes::{self, ChangeKind, ChangeStatus};
    use service::{ChangeAction, ChangePayload};
    let dir = tempfile::tempdir().unwrap();
    let (root, state_dir) = (dir.path(), dir.path().join("state"));
    let mut srv = Srv::start(root, &["--require-approval", "run"]).await;
    register_with_secret(&srv.state, "orders_lake", &state_dir).await;
    let lake = root.join("lake.jsonl");
    let mut spec = feed_spec(
        "orders",
        json!([{
            "name": "lake",
            "template": {"id": "orders_lake", "version": 1,
                         "params": {"out": lake.display().to_string(), "api_key": "hunter2-key"}},
            "flush": {"max_events": 1, "min_interval": "0s"}
        }]),
    );
    spec.ingest.auth.signature = Some(
        serde_json::from_value(json!({"header": "X-Signature", "secret": "hmac-plain-secret"}))
            .unwrap(),
    );

    // A feed with no delivery starts no runs: it is made at once.
    let bare = applied(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(
                ChangeAction::Create,
                None,
                "bare",
                Some(feed_spec("bare", json!([]))),
            ),
            None,
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(!bare.approved);

    let change = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(ChangeAction::Create, None, "orders", Some(spec.clone())),
            Some("new lake delivery".into()),
        )
        .await
        .unwrap(),
    );
    assert_eq!(change.kind, ChangeKind::Feed);
    assert_eq!(change.status, ChangeStatus::Pending);
    assert_eq!(change.reason.as_deref(), Some("new lake delivery"));
    assert!(
        service::find(&srv.state, None, "orders").await.is_err(),
        "nothing is stored before the approval"
    );
    // The stored request names the feed and its delivery and holds every
    // secret sealed; a reader sees markers only.
    let stored = serde_json::to_string(&change.payload).unwrap();
    assert!(!stored.contains("hunter2-key") && !stored.contains("hmac-plain-secret"));
    let feed_uid = change.payload["feed_uid"].as_str().unwrap().to_string();
    let lake_uid = change.payload["delivery_uids"]["lake"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(change.payload["starts_runs"], true);
    assert!(
        change.payload["spec"]["ingest"]["auth"]["signature"]["secret"]
            .as_str()
            .unwrap()
            .starts_with("$sealed:")
    );
    let shown = change.clone().redacted_for(&bob());
    assert_eq!(
        shown.payload["spec"]["ingest"]["auth"]["signature"]["secret"],
        "$sealed"
    );
    assert_eq!(
        shown.payload["spec"]["deliveries"][0]["template"]["params"]["api_key"],
        json!({"$sealed": true})
    );
    let rows = &change.plan.as_ref().unwrap().rows;
    assert_eq!(rows[0]["action"], "create");
    assert!(!serde_json::to_string(rows).unwrap().contains("$sealed:"));

    // A payload that carries a plain secret is never planned as stored.
    let plain = ChangePayload {
        feed_uid: Some(feed_uid.clone()),
        ..ChangePayload::new(ChangeAction::Create, None, "orders", Some(spec.clone()))
    };
    let refused = service::plan(&srv.state, &admin(), &plain)
        .await
        .unwrap_err();
    assert!(message(refused).contains("sealed, never as sent"));

    let done = changes::approve(&srv.state, &bob(), &change.id, None)
        .await
        .unwrap();
    assert_eq!(done.status, ChangeStatus::Executed, "{:?}", done.error);
    let found = service::find(&srv.state, None, "orders").await.unwrap();
    let record = found.record.clone().unwrap();
    assert!(record.approved);
    assert_eq!(record.uid, feed_uid);
    assert_eq!(record.deliveries["lake"].uid, lake_uid);
    assert_eq!(
        found
            .feed
            .spec
            .ingest
            .auth
            .signature
            .as_ref()
            .unwrap()
            .secret,
        "hmac-plain-secret",
        "the sealed secret opens for the feed it was sealed to"
    );
    let audit = srv
        .state
        .history()
        .list_audit(&faucet_cli::serve::history::AuditFilter {
            action: Some("feed.create".into()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        audit
            .iter()
            .any(|a| a.action == "feed.create" && a.principal == "alice"),
        "{audit:?}"
    );

    // The approved delivery runs, with its sealed param opened for the run.
    srv.append("orders", 1..=2).await;
    let after = srv.delivered("orders", "lake", 3).await;
    assert!(after.status.needs_approval.is_none());
    assert_eq!(ids(&lake), vec![1, 2]);

    // A change that touches no delivery is applied at once and keeps the
    // approval; one that edits a delivery is gated again.
    let mut described = secrets_masked(&record.spec);
    described.description = Some("orders".into());
    let view = applied(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(
                ChangeAction::Update,
                None,
                "orders",
                Some(described.clone()),
            ),
            None,
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(view.approved);
    let mut slower = described.clone();
    slower.deliveries[0].flush.max_events = 2;
    let edit = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(ChangeAction::Update, None, "orders", Some(slower.clone())),
            None,
        )
        .await
        .unwrap(),
    );
    assert_eq!(edit.payload["feed_uid"], feed_uid.as_str());
    assert!(
        edit.payload.get("delivery_uids").is_none(),
        "no new delivery"
    );

    // An edit that lands first invalidates the approval.
    let mut other = described.clone();
    other.description = Some("changed meanwhile".into());
    service::update(&srv.state, &admin(), None, "orders", other)
        .await
        .unwrap();
    let stale = changes::approve(&srv.state, &bob(), &edit.id, None)
        .await
        .unwrap();
    assert_eq!(stale.status, ChangeStatus::Invalidated, "{:?}", stale.error);
    assert_eq!(
        service::find(&srv.state, None, "orders")
            .await
            .unwrap()
            .feed
            .spec
            .deliveries[0]
            .flush
            .max_events,
        1
    );

    // A delivery edited around the gate loses the approval: its runs wait,
    // and it cannot be resumed.
    let mut current = secrets_masked(
        &service::find(&srv.state, None, "orders")
            .await
            .unwrap()
            .record
            .unwrap()
            .spec,
    );
    current.deliveries[0].flush.max_events = 3;
    let unapproved = service::update(&srv.state, &admin(), None, "orders", current.clone())
        .await
        .unwrap();
    assert!(!unapproved.approved);
    srv.append("orders", 3..=6).await;
    let waiting = srv
        .until("orders", "lake", false, "needs approval", |p| {
            p.status.needs_approval.is_some()
        })
        .await;
    assert_eq!(waiting.cursor, 3);
    let resumed = service::resume(&srv.state, &admin(), None, "orders", "lake").await;
    let why = message(resumed.unwrap_err());
    assert!(
        why.contains("cannot be resumed") && why.contains("--require-approval run"),
        "{why}"
    );

    // Approving the same definition makes it run again.
    let again = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(
                ChangeAction::Update,
                None,
                "orders",
                Some({
                    let mut s = current.clone();
                    s.deliveries[0].flush.max_events = 1;
                    s
                }),
            ),
            None,
        )
        .await
        .unwrap(),
    );
    let done = changes::approve(&srv.state, &bob(), &again.id, None)
        .await
        .unwrap();
    assert_eq!(done.status, ChangeStatus::Executed, "{:?}", done.error);
    service::resume(&srv.state, &admin(), None, "orders", "lake")
        .await
        .unwrap();
    srv.delivered("orders", "lake", 7).await;

    // Deleting a feed starts no run: under `run` alone it is not gated.
    assert!(
        applied(
            service::change(
                &srv.state,
                &admin(),
                ChangePayload::new(ChangeAction::Delete, None, "bare", None),
                None,
            )
            .await
            .unwrap()
        )
        .is_none()
    );
}

fn secrets_masked(spec: &FeedSpec) -> FeedSpec {
    faucet_cli::serve::feeds::secrets::masked(spec)
}

/// Under `--require-approval feed` every feed change is a change request,
/// and one proposed for a feed that was replaced since is invalidated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn under_feed_approval_every_change_waits_and_names_its_feed() {
    use faucet_cli::serve::changes::{self, ChangeStatus, NewChange};
    use service::{ChangeAction, ChangePayload};
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &["--require-approval", "feed"]).await;
    let create = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(
                ChangeAction::Create,
                None,
                "orders",
                Some(feed_spec("orders", json!([]))),
            ),
            None,
        )
        .await
        .unwrap(),
    );
    assert!(create.payload.get("starts_runs").is_none());
    // The same proposal through `POST /v1/changes` is prepared the same way,
    // whatever ids the client sent.
    let direct = changes::create(
        &srv.state,
        &admin(),
        NewChange {
            kind: changes::ChangeKind::Feed,
            payload: json!({
                "action": "create", "name": "orders", "feed_uid": "chosen-by-the-client",
                "spec": {"name": "orders", "ingest": {"auth": {"tokens": "managed"}}}
            }),
            reason: None,
            budget: None,
            trusted_config: false,
            caller_params: Default::default(),
        },
    )
    .await
    .unwrap();
    assert_ne!(direct.payload["feed_uid"], "chosen-by-the-client");
    let bad = changes::create(
        &srv.state,
        &admin(),
        NewChange {
            kind: changes::ChangeKind::Feed,
            payload: json!({"action": "create", "name": "orders"}),
            reason: None,
            budget: None,
            trusted_config: false,
            caller_params: Default::default(),
        },
    )
    .await;
    assert!(message(bad.unwrap_err()).contains("create needs `spec`"));

    let done = changes::approve(&srv.state, &bob(), &create.id, None)
        .await
        .unwrap();
    assert_eq!(done.status, ChangeStatus::Executed, "{:?}", done.error);
    // The second proposal for the same name is now stale.
    let dup = changes::approve(&srv.state, &bob(), &direct.id, None)
        .await
        .unwrap();
    assert_eq!(dup.status, ChangeStatus::Invalidated, "{:?}", dup.error);

    let first_uid = service::find(&srv.state, None, "orders")
        .await
        .unwrap()
        .feed
        .uid
        .as_str()
        .to_string();
    let delete = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(ChangeAction::Delete, None, "orders", None),
            None,
        )
        .await
        .unwrap(),
    );
    assert_eq!(delete.payload["feed_uid"], first_uid.as_str());
    // The feed is deleted and made again before the approval: the change
    // was for the first one.
    service::delete(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
    let stale = changes::approve(&srv.state, &bob(), &delete.id, None)
        .await
        .unwrap();
    assert_eq!(stale.status, ChangeStatus::Invalidated, "{:?}", stale.error);
    assert!(stale.error.unwrap().contains("replaced since"));
    assert!(service::find(&srv.state, None, "orders").await.is_ok());

    // An approved delete removes it.
    let delete = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(ChangeAction::Delete, None, "orders", None),
            None,
        )
        .await
        .unwrap(),
    );
    let done = changes::approve(&srv.state, &bob(), &delete.id, None)
        .await
        .unwrap();
    assert_eq!(done.status, ChangeStatus::Executed, "{:?}", done.error);
    assert!(service::find(&srv.state, None, "orders").await.is_err());
    let unknown = service::change(
        &srv.state,
        &admin(),
        ChangePayload::new(ChangeAction::Delete, None, "orders", None),
        None,
    )
    .await;
    assert!(matches!(unknown, Err(ServeError::NotFound)));
}

/// An approved feed change whose write landed before its execution was
/// interrupted (the change was never saved as executed) ends executed, with
/// its audit entry, when it runs again, instead of invalidated by its own
/// write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_approved_feed_change_interrupted_after_its_write_is_executed() {
    use faucet_cli::serve::changes::{self, ChangeStatus};
    use service::{ChangeAction, ChangePayload};
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &["--require-approval", "feed"]).await;
    // No background scheduler: it would finish the marked removal itself.
    srv.state
        .set_feeds(FeedsRuntime::from_config(&srv.config).offline());
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
    let mut edited = feed_spec("orders", json!([]));
    edited.description = Some("edited".into());
    for (action, spec) in [
        (ChangeAction::Update, Some(edited)),
        (ChangeAction::Delete, None),
    ] {
        let proposed = pending(
            service::change(
                &srv.state,
                &admin(),
                ChangePayload::new(action, None, "orders", spec),
                None,
            )
            .await
            .unwrap(),
        );
        // The execution's write lands; the server stops before saving the
        // change (a delete stops once the feed is marked deleted).
        let p: ChangePayload = serde_json::from_value(proposed.payload.clone()).unwrap();
        let deleting = matches!(p.action, ChangeAction::Delete);
        if deleting {
            srv.state
                .feeds()
                .stop_removals_after(Some(faucet_cli::serve::feeds::StopAfter::Marked));
        }
        let _ = service::apply(&srv.state, &admin(), p, true, Some(&proposed.id)).await;
        srv.state.feeds().stop_removals_after(None);
        let done = changes::approve(&srv.state, &bob(), &proposed.id, None)
            .await
            .unwrap();
        assert_eq!(done.status, ChangeStatus::Executed, "{:?}", done.error);
    }
    assert!(service::find(&srv.state, None, "orders").await.is_err());
    let audit = srv
        .state
        .history()
        .list_audit(&faucet_cli::serve::history::AuditFilter {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    for action in ["feed.update", "feed.delete"] {
        assert!(
            audit.iter().any(|e| e.action == action
                && e.detail.as_deref().is_some_and(|d| d.contains("recovered"))),
            "{action}: {audit:?}"
        );
    }
}

/// An interrupted delete whose removal a scheduler finished first ends executed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_approved_delete_interrupted_and_finished_elsewhere_is_executed() {
    use faucet_cli::serve::changes::{self, ChangeStatus};
    use service::{ChangeAction, ChangePayload};
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &["--require-approval", "feed"]).await;
    srv.state
        .set_feeds(FeedsRuntime::from_config(&srv.config).offline());
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
    let proposed = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(ChangeAction::Delete, None, "orders", None),
            None,
        )
        .await
        .unwrap(),
    );
    let p: ChangePayload = serde_json::from_value(proposed.payload.clone()).unwrap();
    let uid = p.feed_uid.clone().unwrap();
    srv.state
        .feeds()
        .stop_removals_after(Some(faucet_cli::serve::feeds::StopAfter::Marked));
    let _ = service::apply(&srv.state, &admin(), p, true, Some(&proposed.id)).await;
    srv.state.feeds().stop_removals_after(None);
    let history = srv.state.history();
    let marked = history
        .feed_list()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.name() == "orders")
        .unwrap();
    assert!(!marked.live());
    service::finish_delete(&srv.state, &marked).await.unwrap();
    assert!(history.feed_list().await.unwrap().is_empty());
    let proof = service::deleted_by_key(&uid);
    assert_eq!(
        history.meta_get(&proof).await.unwrap().as_deref(),
        Some(proposed.id.as_str())
    );
    let done = changes::approve(&srv.state, &bob(), &proposed.id, None)
        .await
        .unwrap();
    assert_eq!(done.status, ChangeStatus::Executed, "{:?}", done.error);
    let audit = history
        .list_audit(&faucet_cli::serve::history::AuditFilter {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        audit.iter().any(|e| e.action == "feed.delete"
            && e.detail.as_deref().is_some_and(|d| d.contains("recovered"))),
        "{audit:?}"
    );
    assert_eq!(history.meta_get(&proof).await.unwrap(), None);
}

/// An approved delete that runs through leaves no proof of itself behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_approved_delete_leaves_no_proof_behind() {
    use faucet_cli::serve::changes::{self, ChangeStatus};
    use service::{ChangeAction, ChangePayload};
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &["--require-approval", "feed"]).await;
    srv.state
        .set_feeds(FeedsRuntime::from_config(&srv.config).offline());
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
    let proposed = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(ChangeAction::Delete, None, "orders", None),
            None,
        )
        .await
        .unwrap(),
    );
    let p: ChangePayload = serde_json::from_value(proposed.payload.clone()).unwrap();
    let done = changes::approve(&srv.state, &bob(), &proposed.id, None)
        .await
        .unwrap();
    assert_eq!(done.status, ChangeStatus::Executed, "{:?}", done.error);
    let history = srv.state.history();
    assert!(history.feed_list().await.unwrap().is_empty());
    let proof = service::deleted_by_key(p.feed_uid.as_deref().unwrap());
    assert_eq!(history.meta_get(&proof).await.unwrap(), None);
}

/// A recovered delete leaves no proof once a scheduler finishes the removal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovered_delete_finished_later_leaves_no_proof() {
    use faucet_cli::serve::changes::{self, ChangeStatus};
    use service::{ChangeAction, ChangePayload};
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &["--require-approval", "feed"]).await;
    srv.state
        .set_feeds(FeedsRuntime::from_config(&srv.config).offline());
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
    let proposed = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(ChangeAction::Delete, None, "orders", None),
            None,
        )
        .await
        .unwrap(),
    );
    let p: ChangePayload = serde_json::from_value(proposed.payload.clone()).unwrap();
    let proof = service::deleted_by_key(p.feed_uid.as_deref().unwrap());
    let stop = faucet_cli::serve::feeds::StopAfter::Marked;
    srv.state.feeds().stop_removals_after(Some(stop));
    let _ = service::apply(&srv.state, &admin(), p, true, Some(&proposed.id)).await;
    let done = changes::approve(&srv.state, &bob(), &proposed.id, None)
        .await
        .unwrap();
    assert_eq!(done.status, ChangeStatus::Executed, "{:?}", done.error);
    srv.state.feeds().stop_removals_after(None);
    let history = srv.state.history();
    let marked = history.feed_list().await.unwrap().remove(0);
    service::finish_delete(&srv.state, &marked).await.unwrap();
    assert!(history.feed_list().await.unwrap().is_empty());
    assert_eq!(history.meta_get(&proof).await.unwrap(), None);
}

/// A delete finished by a scheduler after its change was saved leaves no proof.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_approved_delete_finished_by_a_scheduler_leaves_no_proof() {
    use faucet_cli::serve::changes::{self, ChangeStatus};
    use service::{ChangeAction, ChangePayload};
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &["--require-approval", "feed"]).await;
    srv.state
        .set_feeds(FeedsRuntime::from_config(&srv.config).offline());
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
    let proposed = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(ChangeAction::Delete, None, "orders", None),
            None,
        )
        .await
        .unwrap(),
    );
    let p: ChangePayload = serde_json::from_value(proposed.payload.clone()).unwrap();
    let proof = service::deleted_by_key(p.feed_uid.as_deref().unwrap());
    let stop = faucet_cli::serve::feeds::StopAfter::Marked;
    srv.state.feeds().stop_removals_after(Some(stop));
    let done = changes::approve(&srv.state, &bob(), &proposed.id, None)
        .await
        .unwrap();
    assert_eq!(done.status, ChangeStatus::Executed, "{:?}", done.error);
    srv.state.feeds().stop_removals_after(None);
    let history = srv.state.history();
    let marked = history.feed_list().await.unwrap().remove(0);
    assert!(!marked.live());
    service::finish_delete(&srv.state, &marked).await.unwrap();
    assert!(history.feed_list().await.unwrap().is_empty());
    assert_eq!(history.meta_get(&proof).await.unwrap(), None);
}

/// A delete change whose feed was deleted and remade elsewhere is not executed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_approved_delete_of_a_feed_deleted_elsewhere_and_remade_is_not_executed() {
    use faucet_cli::serve::changes::{self, ChangeStatus};
    use service::{ChangeAction, ChangePayload};
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &["--require-approval", "feed"]).await;
    srv.state
        .set_feeds(FeedsRuntime::from_config(&srv.config).offline());
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
    let proposed = pending(
        service::change(
            &srv.state,
            &admin(),
            ChangePayload::new(ChangeAction::Delete, None, "orders", None),
            None,
        )
        .await
        .unwrap(),
    );
    service::delete(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
    let remade = service::find(&srv.state, None, "orders").await.unwrap();
    let done = changes::approve(&srv.state, &bob(), &proposed.id, None)
        .await
        .unwrap();
    assert_eq!(done.status, ChangeStatus::Invalidated, "{:?}", done.error);
    let still = service::find(&srv.state, None, "orders").await.unwrap();
    assert_eq!(still.feed.uid, remade.feed.uid);
}

/// A stall and a crossing of a `warn_at` threshold each send one
/// notification through the delivery template's `notifications:`, however
/// often the scheduler looks again.
#[cfg(feature = "notify")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stall_and_a_nearly_full_feed_each_notify_once() {
    unsafe { std::env::set_var(faucet_cli::serve::feeds::status::TEST_MIN_STALL_ENV, "0") };
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let hook = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&hook)
        .await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    let body = format!(
        "version: 1\nkind: pipeline\nname: noisy\nparams:\n  out: {{ type: string, required: true }}\npipeline:\n  source: {{ type: feed }}\n  sink: {{ type: file, config: {{ path: \"${{param.out}}\", format: json_lines, if_exists: append }} }}\n  state: {{ type: file, config: {{ path: \"{}\" }} }}\nnotifications:\n  - name: ops\n    on: [feed_stalled, feed_near_full]\n    channel:\n      type: webhook\n      config:\n        url: \"{}/hook\"\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
        root.join("state").display(),
        hook.uri()
    );
    faucet_cli::templates::register(
        &srv.state.history(),
        faucet_cli::templates::store::RegisterRequest {
            id: Some("noisy".into()),
            body,
            format: faucet_cli::serve::load::ConfigFormat::Yaml,
            description: None,
            tags: Vec::new(),
            launch: true,
            created_by: None,
        },
    )
    .await
    .unwrap();
    let blocker = root.join("blocked");
    std::fs::write(&blocker, "not a directory").unwrap();
    let mut d = delivery("lake", "noisy", &blocker.join("lake.jsonl"));
    d["max_batch"] = json!({"events": 2});
    d["retries"] = json!(1);
    // Two deliveries share the template: its channel is told once.
    let mut twin = d.clone();
    twin["name"] = json!("twin");
    twin["paused"] = json!(true);
    let mut spec = feed_spec("orders", json!([d, twin]));
    spec.retention.undelivered.max_bytes = spec::Size(100);
    spec.retention.warn_at = vec![0.5];
    // Only the test's own scheduler runs: a background one would record the
    // crossing count at times of its own.
    srv.state
        .set_feeds(FeedsRuntime::from_config(&srv.config).offline());
    service::create(&srv.state, &admin(), None, spec)
        .await
        .unwrap();
    srv.append("orders", 1..=8).await;
    srv.until("orders", "lake", true, "stalled", |p| {
        p.status.health == Health::Stalled
    })
    .await;
    for _ in 0..5 {
        srv.tick().await;
    }
    let events = async || -> Vec<Value> {
        hook.received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .collect()
    };
    let mut seen;
    for _ in 0..100 {
        seen = events().await;
        if seen.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    seen = events().await;
    let kinds: Vec<&str> = seen.iter().map(|e| e["event"].as_str().unwrap()).collect();
    assert_eq!(
        kinds.iter().filter(|k| **k == "feed_stalled").count(),
        1,
        "{kinds:?}"
    );
    assert_eq!(
        kinds.iter().filter(|k| **k == "feed_near_full").count(),
        1,
        "{kinds:?}"
    );
    let stalled = seen.iter().find(|e| e["event"] == "feed_stalled").unwrap();
    assert_eq!(stalled["pipeline"], "orders");
    assert_eq!(stalled["row"], "lake");
    assert_eq!(stalled["details"]["seq"], 1);
    assert_eq!(stalled["severity"], "error");
    let full = seen
        .iter()
        .find(|e| e["event"] == "feed_near_full")
        .unwrap();
    assert_eq!(full["details"]["threshold"], 0.5);
    assert!(full["details"]["ratio"].as_f64().unwrap() >= 0.5);

    // Another server that sees the same crossing sends nothing; once the
    // feed drains and fills again, the crossing is told again.
    let uid = service::find(&srv.state, None, "orders")
        .await
        .unwrap()
        .feed
        .uid
        .as_str()
        .to_string();
    let history = srv.state.history();
    use faucet_cli::serve::feeds::notify::crossing;
    assert!(!crossing(&*history, &uid, 1).await.unwrap());
    assert!(!crossing(&*history, &uid, 0).await.unwrap());
    assert!(crossing(&*history, &uid, 1).await.unwrap());
}

/// Rolling back a delivery run through the API removes the run's rows from
/// the sink, pauses the delivery (audited) and says whether a replay is
/// needed; the feed's position is left alone.
#[cfg(feature = "sink-sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rolling_back_a_delivery_run_through_the_api_pauses_the_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    let db = root.join("lake.db");
    let config = format!(
        "version: 1\nkind: pipeline\nname: orders_db\npipeline:\n  source: {{ type: feed, config: {{ include_metadata: false }} }}\n  sink:\n    type: sqlite\n    config:\n      database_url: \"sqlite:{}?mode=rwc\"\n      table_name: orders\n      column_mapping: auto_map\n  state: {{ type: file, config: {{ path: \"{}\" }} }}\nrollback: {{}}\n",
        db.display(),
        root.join("state").display()
    );
    faucet_cli::templates::register(
        &srv.state.history(),
        faucet_cli::templates::store::RegisterRequest {
            id: Some("orders_db".into()),
            body: format!("{config}tests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n"),
            format: faucet_cli::serve::load::ConfigFormat::Yaml,
            description: None,
            tags: Vec::new(),
            launch: true,
            created_by: None,
        },
    )
    .await
    .unwrap();
    let d = json!({
        "name": "db",
        "template": {"id": "orders_db"},
        "flush": {"max_events": 1, "min_interval": "0s"}
    });
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([d])))
        .await
        .unwrap();
    srv.append("orders", 1..=2).await;
    let first = srv.delivered("orders", "db", 3).await;
    let first_run = first.status.last_run.unwrap().run_id.unwrap();
    srv.append("orders", 3..=3).await;
    let second = srv.delivered("orders", "db", 4).await;
    let second_run = second.status.last_run.unwrap().run_id.unwrap();
    let rows = |db: std::path::PathBuf| async move {
        let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", db.display()))
            .await
            .unwrap();
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM orders ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
        pool.close().await;
        ids
    };
    assert_eq!(rows(db.clone()).await, vec![1, 2, 3]);

    let base = srv.http().await;
    let client = reqwest::Client::new();
    let rollback = |run: String, dry_run: bool| {
        let (client, base, config) = (client.clone(), base.clone(), config.clone());
        async move {
            let resp = client
                .post(format!("{base}/v1/runs/{run}/rollback"))
                .json(&json!({"config": config, "config_format": "yaml", "dry_run": dry_run}))
                .send()
                .await
                .unwrap();
            let status = resp.status().as_u16();
            (status, resp.json::<Value>().await.unwrap())
        }
    };
    // A dry run changes nothing and pauses nothing.
    let (status, dry) = rollback(second_run.clone(), true).await;
    assert_eq!(status, 200, "{dry}");
    assert_eq!(dry["deleted"], 1, "{dry}");
    assert!(srv.pos("orders", "db").await.status.paused.is_none());
    assert_eq!(rows(db.clone()).await, vec![1, 2, 3]);

    // The newest run: its row goes, the delivery is paused, and since the
    // delivery already moved past the run's events a replay is named.
    let (status, report) = rollback(second_run.clone(), false).await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["applied"], true, "{report}");
    assert_eq!(report["deleted"], 1, "{report}");
    assert_eq!(rows(db.clone()).await, vec![1, 2]);
    let note = report["note"].as_str().unwrap();
    assert!(
        note.contains("delivery 'db' of feed 'orders' is paused")
            && note.contains("replay the delivery from event 3"),
        "{note}"
    );
    let paused = srv.pos("orders", "db").await;
    assert_eq!(paused.cursor, 4, "the feed's position is left alone");
    let pause = paused.status.paused.unwrap();
    assert_eq!(
        pause.reason.as_deref(),
        Some(format!("its run {second_run} was rolled back").as_str())
    );
    let audit = srv
        .state
        .history()
        .list_audit(&faucet_cli::serve::history::AuditFilter {
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    let paused_entry = audit
        .iter()
        .find(|a| a.action == "feed.pause")
        .expect("the pause is audited");
    assert_eq!(paused_entry.target.as_deref(), Some("feed:orders/db"));
    assert!(
        paused_entry
            .detail
            .as_deref()
            .unwrap()
            .contains(&second_run)
    );
    assert!(
        audit
            .iter()
            .any(|a| a.action == "run.rollback" && a.run_id.as_deref() == Some(&second_run))
    );

    // Paused: new events wait. A replay then a resume delivers the rolled
    // back event again.
    srv.append("orders", 4..=4).await;
    for _ in 0..5 {
        srv.tick().await;
    }
    assert_eq!(srv.pos("orders", "db").await.cursor, 4);
    service::replay(
        &srv.state,
        &admin(),
        None,
        "orders",
        "db",
        service::Position::Seq(3),
    )
    .await
    .unwrap();
    service::resume(&srv.state, &admin(), None, "orders", "db")
        .await
        .unwrap();
    srv.delivered("orders", "db", 5).await;
    assert_eq!(rows(db.clone()).await, vec![1, 2, 3, 4]);

    // An older run is refused while later runs wrote the destination: a
    // rollback that did nothing pauses nothing.
    let (status, blocked) = rollback(first_run.clone(), false).await;
    assert_eq!(status, 200, "{blocked}");
    assert_eq!(
        (&blocked["applied"], &blocked["blocked"]),
        (&json!(false), &json!(true))
    );
    assert!(srv.pos("orders", "db").await.status.paused.is_none());
    assert_eq!(rows(db.clone()).await, vec![1, 2, 3, 4]);
    // Forced, it removes that run's rows and pauses the delivery again.
    let resp = client
        .post(format!("{base}/v1/runs/{first_run}/rollback"))
        .json(&json!({"config": config, "config_format": "yaml", "force": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    let older: Value = resp.json().await.unwrap();
    assert_eq!(older["applied"], true, "{older}");
    assert_eq!(rows(db.clone()).await, vec![3, 4]);
    assert!(
        older["note"]
            .as_str()
            .unwrap()
            .contains("replay the delivery from event 1")
    );
    assert!(srv.pos("orders", "db").await.status.paused.is_some());
}

/// A submit refused for a reason that passes with time (the server is
/// draining) backs off without counting as a failure, and the same events
/// are delivered once the server takes runs again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transient_submit_refusal_backs_off_and_does_not_count_as_failing() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let config = config(
        root,
        &format!("sqlite:{}", root.join("history.db").display()),
        &["--max-queued-runs", "1"],
    );
    let mut srv = Srv::over(&config).await;
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    let mut d = delivery("lake", "orders_lake", &out);
    d["retries"] = json!(1);
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([d])))
        .await
        .unwrap();
    // The one queue slot is taken: the queue is full.
    assert!(srv.state.registry().try_reserve());
    srv.append("orders", 1..=3).await;
    let mut refused = 0;
    for _ in 0..8 {
        let pos = srv
            .until("orders", "lake", false, "a refused submit", |p| {
                p.status.backoff_until.is_some() && p.status.claim.is_none() && !p.claimed
            })
            .await;
        assert_eq!(pos.cursor, 1);
        assert!(!pos.claimed, "the claim of a refused submit is released");
        assert_eq!(pos.status.health, Health::Ok);
        assert_eq!(pos.status.consecutive_failures, 0);
        assert_eq!(pos.status.failures_at_one, 0);
        assert_eq!(pos.status.batch_events, None, "the batch is not halved");
        let last = pos.status.last_run.as_ref().unwrap();
        assert_eq!(last.outcome, "refused");
        assert!(
            pos.status.last_error.as_deref().unwrap().contains("queue"),
            "{pos:?}"
        );
        refused += 1;
        let found = service::find(&srv.state, None, "orders").await.unwrap();
        let id = found.feed.delivery("lake").unwrap().uid.id().to_string();
        status::update(&*srv.state.history(), found.feed.uid.as_str(), &id, |s| {
            s.backoff_until = None;
            true
        })
        .await
        .unwrap();
    }
    assert_eq!(refused, 8, "far past `retries` and the failing threshold");
    assert!(srv.state.feeds().readiness().stalled.is_empty());
    srv.state.registry().release_reservation();
    srv.delivered("orders", "lake", 4).await;
    assert_eq!(ids(&out), vec![1, 2, 3]);
}

/// A `--feeds` file whose `pipeline:` file cannot be a delivery fails the
/// server's start, naming the feed and the delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feeds_file_pipeline_that_cannot_deliver_fails_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let history = format!("sqlite:{}", root.join("history.db").display());
    let feeds = root.join("feeds.yaml");
    let feeds_arg = feeds.display().to_string();
    let write = |pipeline: &str, tenant: &str| {
        std::fs::write(root.join("lake.yaml"), pipeline).unwrap();
        std::fs::write(
            &feeds,
            format!("version: 1\nfeeds:\n  - name: orders\n{tenant}    ingest: {{ auth: {{ tokens: managed }} }}\n    deliveries:\n      - name: ok\n        template: {{ id: not-registered-yet }}\n      - name: lake\n        pipeline: lake.yaml\n"),
        )
        .unwrap();
    };
    let out = root.join("out.jsonl").display().to_string();
    let reads_rest = format!(
        "version: 1\nname: lake\npipeline:\n  source: {{ type: rest, config: {{ base_url: \"http://127.0.0.1:9\", path: /x }} }}\n  sink: {{ type: file, config: {{ path: \"{out}\", format: json_lines, if_exists: append }} }}\n"
    );
    let cases = [
        (reads_rest.as_str(), "must read the feed"),
        ("version: 1\npipeline: [\n", "delivery 'lake'"),
        (
            &format!(
                "version: 1\nname: lake\npipeline:\n  source: {{ type: feed, config: {{ feed: other }} }}\n  sink: {{ type: file, config: {{ path: \"{out}\", format: json_lines, if_exists: append }} }}\n"
            ),
            "sets the source's `feed`",
        ),
    ];
    for (pipeline, want) in cases {
        write(pipeline, "");
        let cfg = config(root, &history, &["--feeds", &feeds_arg]);
        let srv = Srv::over(&cfg).await;
        let err = service::check_file_deliveries(&srv.state)
            .await
            .unwrap_err();
        assert!(
            err.starts_with("feeds: 'orders': delivery 'lake': ") && err.contains(want),
            "{want}: {err}"
        );
    }
    // The server itself refuses to start.
    let port = ports::free_port();
    let mut cfg = try_config(
        root,
        &history,
        &format!("127.0.0.1:{port}"),
        &["--feeds", &feeds_arg],
    )
    .unwrap();
    cfg.log_level = "error".into();
    let started = tokio::time::timeout(
        Duration::from_secs(60),
        faucet_cli::serve::run_server(
            cfg,
            faucet_cli::serve::McpServeSettings {
                enabled: false,
                allow_mutations: false,
            },
        ),
    )
    .await
    .expect("the server refuses at once");
    let err = started.unwrap_err().to_string();
    assert!(err.contains("feeds: 'orders': delivery 'lake'"), "{err}");

    // A tenant that does not exist yet does not hold the start.
    write(&reads_rest, "    tenant: later\n");
    let cfg = config(root, &history, &["--feeds", &feeds_arg]);
    let srv = Srv::over(&cfg).await;
    service::check_file_deliveries(&srv.state).await.unwrap();
}

/// `faucet feed`: every verb works straight on the stores a server uses,
/// through the same rules, and starts no delivery itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_feed_verbs_manage_feeds_straight_in_their_stores() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let history = format!("sqlite:{}", root.join("history.db").display());
    {
        let srv = Srv::start(root, &[]).await;
        register(&srv.state, "orders_lake", &root.join("state")).await;
    }
    let feed = |args: &[&str]| {
        let mut argv = vec![
            "faucet",
            "feed",
            "--store",
            &history,
            "--vault-key",
            VAULT_KEY,
        ];
        argv.extend_from_slice(args);
        let cli = faucet_cli::cli::Cli::try_parse_from(argv).unwrap();
        let faucet_cli::cli::Command::Feed(args) = cli.command else {
            panic!("not a feed command");
        };
        async move {
            faucet_cli::commands::feed::run(args)
                .await
                .map_err(|e| e.to_string())
        }
    };
    let out = root.join("lake.jsonl");
    let definition = root.join("orders.yaml");
    let write = |description: &str| {
        std::fs::write(
            &definition,
            format!(
                "name: orders\ndescription: {description}\ningest:\n  auth:\n    tokens: managed\n    signature: {{ header: X-Sig, secret: cli-hmac }}\n  dedupe: {{ header: X-Event-Id }}\ndeliveries:\n  - name: lake\n    template: {{ id: orders_lake, params: {{ out: \"{}\" }} }}\n    flush: {{ max_events: 1, min_interval: 0s }}\n",
                out.display()
            ),
        )
        .unwrap();
    };
    write("first");
    let file = definition.display().to_string();

    assert!(feed(&["list"]).await.is_ok());
    feed(&["create", "-f", &file]).await.unwrap();
    let again = feed(&["create", "-f", &file]).await.unwrap_err();
    assert!(again.contains("already exists"), "{again}");
    write("second");
    feed(&["apply", "-f", &file, "--json"]).await.unwrap();
    let json = root.join("more.json");
    std::fs::write(
        &json,
        r#"{"name": "more", "ingest": {"auth": {"tokens": "managed"}}}"#,
    )
    .unwrap();
    feed(&["apply", "-f", &json.display().to_string()])
        .await
        .unwrap();
    feed(&["list", "--json"]).await.unwrap();
    feed(&["show", "orders"]).await.unwrap();
    assert!(feed(&["show", "nope"]).await.is_err());
    let bad = root.join("bad.yaml");
    std::fs::write(&bad, "name: [").unwrap();
    assert!(
        feed(&["create", "-f", &bad.display().to_string()])
            .await
            .unwrap_err()
            .contains("feed definition")
    );

    // Tokens.
    feed(&["token", "create", "orders", "shop"]).await.unwrap();
    feed(&[
        "token",
        "create",
        "orders",
        "old",
        "--expires-at",
        "2099-01-01T00:00:00Z",
        "--json",
    ])
    .await
    .unwrap();
    assert!(
        feed(&["token", "create", "orders", "x", "--expires-at", "soon"])
            .await
            .unwrap_err()
            .contains("--expires-at")
    );
    feed(&["token", "list", "orders"]).await.unwrap();
    let old = {
        let cfg = config(root, &history, &[]);
        let h = faucet_cli::serve::history::connect(
            &cfg.history,
            cfg.idempotency_retention,
            cfg.lease_ttl,
            "test",
        )
        .await
        .unwrap();
        let tokens = h.feed_token_list(None).await.unwrap();
        tokens.iter().find(|t| t.name == "old").unwrap().id.clone()
    };
    feed(&["token", "revoke", "orders", &old, "--json"])
        .await
        .unwrap();
    feed(&["token", "revoke", "orders", &old]).await.unwrap();
    assert!(feed(&["token", "revoke", "orders", "nope"]).await.is_err());

    // Events pushed straight to the store, with the route's checks.
    let events = root.join("events.ndjson");
    std::fs::write(&events, "{\"id\": 1}\n{\"id\": 2}\n{\"id\": 3}\n").unwrap();
    let events_arg = events.display().to_string();
    let push = [
        "push",
        "orders",
        &events_arg,
        "--content-type",
        "application/x-ndjson",
        "--dedupe-key",
        "batch-1",
    ];
    feed(&push).await.unwrap();
    feed(&[&push[..], &["--json"]].concat()).await.unwrap();
    std::fs::write(&events, "{").unwrap();
    assert!(
        feed(&["push", "orders", &events_arg])
            .await
            .unwrap_err()
            .contains("not JSON")
    );
    feed(&["events", "orders", "--limit", "2"]).await.unwrap();
    feed(&["events", "orders", "--from", "1", "--json"])
        .await
        .unwrap();

    // The delivery's moves.
    feed(&["pause", "orders", "lake", "--reason", "maintenance"])
        .await
        .unwrap();
    feed(&[
        "skip", "orders", "lake", "--to", "3", "--reason", "bad rows",
    ])
    .await
    .unwrap();
    assert!(
        feed(&["skip", "orders", "lake", "--reason", " "])
            .await
            .unwrap_err()
            .contains("needs a reason")
    );
    feed(&["replay", "orders", "lake", "--to-seq", "2"])
        .await
        .unwrap();
    feed(&[
        "replay",
        "orders",
        "lake",
        "--to-time",
        "2020-01-01T00:00:00Z",
        "--json",
    ])
    .await
    .unwrap();
    for bad in [
        vec!["replay", "orders", "lake"],
        vec![
            "replay",
            "orders",
            "lake",
            "--to-seq",
            "1",
            "--to-time",
            "2020-01-01T00:00:00Z",
        ],
        vec!["replay", "orders", "lake", "--to-time", "yesterday"],
    ] {
        assert!(feed(&bad).await.is_err(), "{bad:?}");
    }
    feed(&["recover", "orders", "lake"]).await.unwrap();
    feed(&["resume", "orders", "lake"]).await.unwrap();
    feed(&["deliver-now", "orders", "lake", "--json"])
        .await
        .unwrap();
    feed(&["show", "orders", "--json"]).await.unwrap();

    // What a server sees afterwards: the CLI changed the stores and ran
    // nothing; the server delivers.
    {
        let mut srv = Srv::start(root, &[]).await;
        let detail = service::get(&srv.state, &admin(), None, "orders")
            .await
            .unwrap();
        assert_eq!(detail.feed.spec.description.as_deref(), Some("second"));
        assert_eq!(
            detail.feed.watermark,
            Some(3),
            "the retried batch was stored once"
        );
        assert_eq!(detail.tokens.len(), 2);
        assert!(
            detail
                .gaps
                .iter()
                .any(|g| g.reason == "bad rows" && g.by == "cli")
        );
        assert_eq!(detail.feed.deliveries[0].position, Some(1));
        assert!(!out.exists(), "the verbs start no run");
        let found = service::find(&srv.state, None, "orders").await.unwrap();
        assert_eq!(
            found
                .feed
                .spec
                .ingest
                .auth
                .signature
                .as_ref()
                .unwrap()
                .secret,
            "cli-hmac"
        );
        srv.delivered("orders", "lake", 4).await;
        assert_eq!(ids(&out), vec![1, 2, 3]);
        assert!(detail.tokens.iter().any(|t| t.revoked_at.is_some()));
    }
    // That server's scheduler still holds the SQLite feed store: a verb that
    // needs it says so instead of writing beside it.
    let held = feed(&["delete", "orders"]).await.unwrap_err();
    assert!(
        held.contains("another faucet server is using the feed store"),
        "{held}"
    );
}

/// The verbs that remove things, and the one flag every verb needs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_feed_verbs_delete_feeds_and_need_a_store() {
    let dir = tempfile::tempdir().unwrap();
    let history = format!("sqlite:{}", dir.path().join("history.db").display());
    let feed = |args: &[&str]| {
        let mut argv = vec!["faucet", "feed", "--store", &history];
        argv.extend_from_slice(args);
        let cli = faucet_cli::cli::Cli::try_parse_from(argv).unwrap();
        let faucet_cli::cli::Command::Feed(args) = cli.command else {
            panic!("not a feed command");
        };
        async move {
            faucet_cli::commands::feed::run(args)
                .await
                .map_err(|e| e.to_string())
        }
    };
    let json = dir.path().join("more.json");
    std::fs::write(
        &json,
        r#"{"name": "more", "ingest": {"auth": {"tokens": "managed"}}}"#,
    )
    .unwrap();
    feed(&["create", "-f", &json.display().to_string()])
        .await
        .unwrap();
    feed(&["delete", "more", "--json"]).await.unwrap();
    assert!(feed(&["delete", "more"]).await.is_err());

    // Without a store there is nothing to manage.
    let cli = faucet_cli::cli::Cli::try_parse_from(["faucet", "feed", "list"]).unwrap();
    let faucet_cli::cli::Command::Feed(args) = cli.command else {
        panic!("not a feed command");
    };
    if args.store.is_none() {
        let err = faucet_cli::commands::feed::run(args).await.unwrap_err();
        assert!(err.to_string().contains("pass --store"), "{err}");
    }
}

async fn delivery_ids(store: &Arc<dyn FeedStore>, uid: &FeedUid) -> Vec<String> {
    store
        .heads(&store_calls(), std::slice::from_ref(uid))
        .await
        .unwrap()
        .remove(0)
        .deliveries
        .iter()
        .map(|d| d.delivery.id().to_string())
        .collect()
}

/// A change that dropped a delivery's id and stopped before deleting its
/// store row leaves a position nothing reads; the scheduler removes it, for
/// a stored feed and for a `--feeds` file feed, and never a row the stored
/// ids still list.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delivery_position_no_definition_lists_is_removed_from_the_store() {
    use faucet_common_feed::{DeliveryUid, Start};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(
        root.join("lake.yaml"),
        format!(
            "version: 1\nname: file_lake\npipeline:\n  source: {{ type: feed }}\n  sink: {{ type: file, config: {{ path: \"{}\", if_exists: append }} }}\n  state: {{ type: file, config: {{ path: \"{}\" }} }}\n",
            root.join("lake.jsonl").display(),
            root.join("state").display()
        ),
    )
    .unwrap();
    let feeds = root.join("feeds.yaml");
    std::fs::write(
        &feeds,
        "version: 1\nfeeds:\n  - name: filed\n    ingest: { auth: { signature: { header: X-Signature, secret: file-hmac-secret } } }\n    deliveries:\n      - name: lake\n        pipeline: lake.yaml\n        flush: { max_events: 1000, min_interval: 0s }\n",
    )
    .unwrap();
    let feeds_arg = feeds.display().to_string();
    let history = format!("sqlite:{}", root.join("history.db").display());
    let mut srv = Srv::over(&config(root, &history, &["--feeds", &feeds_arg])).await;
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let mut wide = delivery("lake", "orders_lake", &root.join("api.jsonl"));
    wide["flush"]["max_events"] = json!(1000);
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("stored", json!([wide])),
    )
    .await
    .unwrap();
    srv.tick().await;

    for feed in ["stored", "filed"] {
        let (store, uid) = srv.store(feed).await;
        let defined = delivery_ids(&store, &uid).await;
        assert_eq!(defined.len(), 1, "{feed}");
        let orphan = DeliveryUid::new(uid.clone(), "0123456789abcdef0123456789abcdef").unwrap();
        store
            .ensure_delivery(&store_calls(), &orphan, Start::Earliest)
            .await
            .unwrap();
        assert_eq!(delivery_ids(&store, &uid).await.len(), 2);
        srv.tick().await;
        assert_eq!(delivery_ids(&store, &uid).await, defined, "{feed}");
    }

    // An id the stored record lists is another server's newer definition.
    let (store, uid) = srv.store("filed").await;
    let key = faucet_cli::serve::feeds::file_ids_key(&faucet_cli::serve::history::feeds::feed_key(
        None, "filed",
    ));
    let history = srv.state.history();
    let raw = history.meta_get(&key).await.unwrap().unwrap();
    let mut ids: faucet_cli::serve::feeds::FileIds = serde_json::from_str(&raw).unwrap();
    let newer = "fedcba9876543210fedcba9876543210";
    ids.deliveries.insert("later".into(), newer.into());
    history
        .meta_put(&key, &serde_json::to_string(&ids).unwrap())
        .await
        .unwrap();
    store
        .ensure_delivery(
            &store_calls(),
            &DeliveryUid::new(uid.clone(), newer).unwrap(),
            Start::Earliest,
        )
        .await
        .unwrap();
    srv.tick().await;
    assert!(delivery_ids(&store, &uid).await.iter().any(|d| d == newer));
}

/// A tenant's stored-bytes quota reaches the feeds it already has when it
/// is raised or lowered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_tenant_byte_quota_reaches_its_existing_feeds() {
    let dir = tempfile::tempdir().unwrap();
    let mut srv = Srv::start(dir.path(), &[]).await;
    let history = srv.state.history();
    let now = chrono::Utc::now();
    let tenant = |bytes: u64| -> faucet_cli::serve::history::tenants::TenantRecord {
        serde_json::from_value(json!({
            "id": "acme", "limits": {"max_feed_bytes": bytes},
            "created_at": now, "updated_at": now, "created_by": "alice"
        }))
        .unwrap()
    };
    history.tenant_upsert(&tenant(4096)).await.unwrap();
    let spec: FeedSpec = serde_json::from_value(json!({
        "name": "orders", "seal": false, "ingest": {"auth": {"tokens": "managed"}}
    }))
    .unwrap();
    service::create(&srv.state, &admin(), Some("acme"), spec)
        .await
        .unwrap();
    let feed = srv
        .state
        .feeds()
        .snapshot()
        .feed(Some("acme"), "orders")
        .unwrap();
    let store = srv.state.feeds().store_for(&feed).await.unwrap();
    let big = || vec![NewEvent::new("application/json", vec![b'x'; 3000])];
    let calls = store_calls();
    store.append(&calls, &feed.uid, big()).await.unwrap();
    srv.tick().await;
    assert!(store.append(&calls, &feed.uid, big()).await.is_err());

    history.tenant_upsert(&tenant(100_000)).await.unwrap();
    srv.tick().await;
    store.append(&calls, &feed.uid, big()).await.unwrap();

    history.tenant_upsert(&tenant(6000)).await.unwrap();
    srv.tick().await;
    let full = store.append(&calls, &feed.uid, big()).await.unwrap_err();
    assert!(full.to_string().contains("is full"), "{full}");

    // Nothing waits to be delivered, yet the feed is over the tenant's
    // quota: the quota counts what the store keeps, and the view says so.
    let listed = service::overview(&srv.state, &admin(), Some("acme"), Default::default())
        .await
        .unwrap();
    let quotas = listed.quotas.unwrap();
    let view = service::get(&srv.state, &admin(), Some("acme"), "orders")
        .await
        .unwrap();
    assert_eq!(view.feed.status, "over_quota", "{quotas:?}");
    assert_eq!((quotas.feeds, quotas.stored_bytes), (1, 6000));
    assert_eq!(quotas.max_feed_bytes, Some(6000));
    assert!(quotas.stored_bytes_by_store.is_empty());
}

/// A delivery whose definition was stored but whose store position was
/// not (the store call failed) is shown as being set up, never `ok`, and
/// the scheduler creates the position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_defined_delivery_without_a_store_position_is_set_up_by_the_scheduler() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    srv.state.feeds().stop_scheduling();
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    let mut lake = delivery("lake", "orders_lake", &out);
    lake["start"] = json!("earliest");
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("orders", json!([lake])),
    )
    .await
    .unwrap();
    let (store, uid) = srv.store("orders").await;
    let found = service::find(&srv.state, None, "orders").await.unwrap();
    let dref = found.feed.delivery("lake").unwrap().clone();
    store
        .delete_delivery(&store_calls(), &dref.uid)
        .await
        .unwrap();
    srv.append("orders", 1..=2).await;
    let status = |detail: &service::FeedDetail| detail.feed.deliveries[0].status.clone();
    let before = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(status(&before), "setting_up");

    srv.tick().await;
    assert_eq!(delivery_ids(&store, &uid).await, [dref.uid.id()]);
    let after = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(status(&after), "ok");
    srv.delivered("orders", "lake", 3).await;
    assert_eq!(ids(&out), [1, 2]);
}

/// A delivery's dead-lettered records are replayed through its own config:
/// the replay swaps the `feed` source for the DLQ, so nothing reads a feed.
/// The same config still cannot be run, and may not name a store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deliverys_dlq_is_replayed_through_its_feed_config() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let srv = Srv::start(root, &[]).await;
    let (out, dlq) = (root.join("lake.jsonl"), root.join("dlq.jsonl"));
    let envelope = |id: u64| {
        json!({
            "error": {"kind": "Sink", "message": "boom"}, "reason": "sink_error",
            "payload": {"id": id}, "ts_ms": 1_751_760_000_000i64,
            "sink": "file", "pipeline": "orders_lake", "row": "", "record_index": 0,
        })
        .to_string()
    };
    std::fs::write(&dlq, format!("{}\n{}\n", envelope(1), envelope(2))).unwrap();
    let config = |source: &str| {
        format!(
            "version: 1\nname: orders_lake\npipeline:\n  source: {source}\n  sink: {{ type: file, config: {{ path: \"{}\", format: json_lines, if_exists: append }} }}\n  dlq:\n    sink: {{ type: file, config: {{ path: \"{}\", format: json_lines, if_exists: append }} }}\n",
            out.display(),
            dlq.display()
        )
    };
    let principal = faucet_cli::runtime::Principal::caller(&srv.state, admin());
    let replay = |config: String| {
        let req = serde_json::from_value(json!({
            "config": config, "from": dlq.display().to_string(), "all_rows": true,
            "failed_dlq": root.join("failed.jsonl").display().to_string()
        }))
        .unwrap();
        faucet_cli::runtime::server::replay_dlq(&srv.state, &principal, req)
    };
    let done = replay(config("{ type: feed }")).await.unwrap();
    assert_eq!(done["records_written"], 2, "{done}");
    assert_eq!(ids(&out), [1, 2]);

    let placed = replay(config(
        "{ type: feed, config: { store: /tmp/other.db, feed: f, delivery: d } }",
    ))
    .await
    .unwrap_err();
    assert!(message(placed).contains("may not set"));
    let req = serde_json::from_value(json!({"config": config("{ type: feed }")})).unwrap();
    let run = faucet_cli::runtime::server::submit(
        &srv.state,
        &principal,
        req,
        faucet_cli::runtime::server::Approval::Required,
    )
    .await
    .unwrap_err();
    assert!(message(run).contains("runs only as a delivery of a feed"));
}

/// A delivery is held only when its `feed` source says so: a bookmark that
/// names an event the store does not have (a restored store) holds it
/// through a real run, by the failure's kind and not its wording.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bookmark_past_the_store_holds_the_delivery_by_the_sources_own_word() {
    let dir = tempfile::tempdir().unwrap();
    let (root, state_dir) = (dir.path(), dir.path().join("state"));
    let mut srv = Srv::start(root, &[]).await;
    register(&srv.state, "orders_lake", &state_dir).await;
    let out = root.join("lake.jsonl");
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("orders", json!([delivery("lake", "orders_lake", &out)])),
    )
    .await
    .unwrap();
    srv.append("orders", 1..=2).await;
    srv.delivered("orders", "lake", 3).await;

    let mut edited = 0;
    for entry in std::fs::read_dir(&state_dir).unwrap() {
        let path = entry.unwrap().path();
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        if text.contains("\"next\":3") {
            std::fs::write(&path, text.replace("\"next\":3", "\"next\":9")).unwrap();
            edited += 1;
        }
    }
    assert_eq!(edited, 1, "the delivery's bookmark file");
    srv.append("orders", 3..=3).await;
    let pos = srv
        .until("orders", "lake", true, "held", |p| {
            p.status.health == Health::Held
        })
        .await;
    assert_eq!(pos.cursor, 3, "nothing was read or skipped");
    let run_id = pos
        .status
        .last_run
        .as_ref()
        .unwrap()
        .run_id
        .clone()
        .unwrap();
    let rec = srv.state.history().get(&run_id).await.unwrap().unwrap();
    assert_eq!(
        rec.invocations[0].feed_error,
        Some(faucet_cli::serve::history::FeedFailure::Held)
    );
}

/// A store that is slow to open holds up nobody who asks for another store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_store_open_does_not_block_another_store() {
    let dir = tempfile::tempdir().unwrap();
    // A listener that accepts and never answers: the open hangs on it.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let targets = [
        (
            "slow".to_string(),
            stores::StoreTarget::Postgres(format!("postgres://u:p@127.0.0.1:{port}/db")),
        ),
        (
            "default".to_string(),
            stores::StoreTarget::Sqlite(dir.path().join("feeds.db")),
        ),
    ]
    .into_iter()
    .collect();
    let all = Arc::new(stores::Stores::new(targets, false));
    let slow = all.clone();
    let hung = tokio::spawn(async move { slow.get("slow").await.map(|_| ()) });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!hung.is_finished(), "the slow open is still going");
    let (a, b) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(all.get("default"), all.get("default"))
    })
    .await
    .expect("another store opens while the slow one hangs");
    assert!(Arc::ptr_eq(&a.unwrap(), &b.unwrap()), "one open, shared");
    hung.abort();
}

/// Delivered events kept for replay are retained bytes, not undelivered
/// ones: a feed whose deliveries caught up is not full, however much it
/// keeps, and the views say both numbers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delivered_events_kept_for_replay_do_not_count_as_undelivered() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    let mut spec = feed_spec("orders", json!([delivery("lake", "orders_lake", &out)]));
    spec.retention = serde_json::from_value(json!({"undelivered": {"max_bytes": 40}})).unwrap();
    service::create(&srv.state, &admin(), None, spec)
        .await
        .unwrap();
    // 8 bytes each: three delivered events are 24 bytes kept for replay.
    srv.append("orders", 1..=3).await;
    srv.delivered("orders", "lake", 4).await;
    service::pause(&srv.state, &admin(), None, "orders", "lake", None)
        .await
        .unwrap();
    srv.append("orders", 4..=5).await;
    srv.tick().await;

    let view = &service::list(&srv.state, &admin(), None).await.unwrap()[0];
    assert_eq!(view.retained_bytes, Some(40));
    assert_eq!(view.undelivered_bytes, Some(16));
    assert!(view.undelivered_ratio.unwrap() < 0.5, "{view:?}");
    assert_ne!(view.status, "full");
    // The store agrees: the limit counts from the lowest position.
    srv.append("orders", 6..=7).await;
    let after = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(after.feed.retained_bytes, Some(56));
    assert_eq!(after.feed.undelivered_bytes, Some(32));
    assert_eq!(after.hourly_24h.iter().sum::<u64>(), 7);
    assert!(after.feed.last_event_at.is_some());
}

/// One call lists the server's feeds and every tenant's for a principal
/// that is not confined to a tenant, a page at a time; a tenant's principal
/// asking for everything still gets its own.
/// A reload that started before a feed was made never replaces the reload
/// that saw it: once `create` returns, the server knows the feed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_in_flight_never_hides_a_feed_just_made() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &[]).await;
    srv.state.feeds().stop_scheduling();
    let stop = tokio_util::sync::CancellationToken::new();
    let reloads: Vec<_> = (0..8)
        .map(|_| {
            let (state, stop) = (srv.state.clone(), stop.clone());
            tokio::spawn(async move {
                while !stop.is_cancelled() {
                    state.feeds().refresh(&state).await.unwrap();
                }
            })
        })
        .collect();
    for i in 0..150 {
        let name = format!("f{i}");
        service::create(&srv.state, &admin(), None, feed_spec(&name, json!([])))
            .await
            .unwrap();
        assert!(
            srv.state.feeds().snapshot().feed(None, &name).is_some(),
            "feed {name} is known as soon as it is made"
        );
    }
    stop.cancel();
    for task in reloads {
        task.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_tenants_feeds_are_listed_in_one_paged_call() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &[]).await;
    let now = chrono::Utc::now();
    for id in ["acme", "globex"] {
        let rec = serde_json::from_value(json!({
            "id": id, "limits": {}, "created_at": now, "updated_at": now, "created_by": "alice"
        }))
        .unwrap();
        srv.state.history().tenant_upsert(&rec).await.unwrap();
    }
    for (tenant, name) in [(None, "ops"), (Some("acme"), "a1"), (Some("globex"), "g1")] {
        service::create(&srv.state, &admin(), tenant, feed_spec(name, json!([])))
            .await
            .unwrap();
    }
    let names = |feeds: &[service::FeedView]| -> Vec<String> {
        feeds.iter().map(|f| f.name.clone()).collect()
    };
    let all = service::list(&srv.state, &admin(), Some(service::ALL_TENANTS))
        .await
        .unwrap();
    assert_eq!(names(&all), ["ops", "a1", "g1"]);
    let page = |after: Option<String>| service::Page {
        after,
        limit: Some(2),
    };
    let (first, next) = service::list_page(
        &srv.state,
        &admin(),
        Some(service::ALL_TENANTS),
        &page(None),
    )
    .await
    .unwrap();
    assert_eq!(names(&first), ["ops", "a1"]);
    let (rest, end) = service::list_page(
        &srv.state,
        &admin(),
        Some(service::ALL_TENANTS),
        &page(next),
    )
    .await
    .unwrap();
    assert_eq!(names(&rest), ["g1"]);
    assert!(end.is_none());

    let acme = AuthContext {
        principal: "acme-app".into(),
        role: Role::Operator,
        source_ip: None,
        tenant: Some("acme".into()),
    };
    let own = service::overview(
        &srv.state,
        &acme,
        Some(service::ALL_TENANTS),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(names(&own.feeds), ["a1"]);
    assert_eq!(own.quotas.unwrap().tenant, "acme");
    let whole = service::overview(
        &srv.state,
        &admin(),
        Some(service::ALL_TENANTS),
        Default::default(),
    )
    .await
    .unwrap();
    assert!(whole.quotas.is_none() && whole.feeds.len() == 3);
}

/// A feed's own page says each delivery's guarantee, derived from its
/// template, and its history lists what was done to its deliveries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feeds_page_carries_each_deliverys_guarantee_and_its_moves() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let srv = Srv::start(root, &[]).await;
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("orders", json!([delivery("lake", "orders_lake", &out)])),
    )
    .await
    .unwrap();
    let base = srv.http().await;
    let client = reqwest::Client::new();
    let paused = client
        .post(format!("{base}/v1/feeds/orders/deliveries/lake/pause"))
        .json(&json!({"reason": "maintenance"}))
        .send()
        .await
        .unwrap();
    assert_eq!(paused.status(), 200);
    let detail = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    assert_eq!(
        detail.feed.deliveries[0].guarantee.as_deref(),
        Some("at-least-once")
    );
    let pause = detail
        .changes
        .iter()
        .find(|c| c.action == "pause")
        .expect("the pause is in the feed's history");
    assert_eq!(pause.detail[0], "delivery lake");
    assert!(pause.detail.iter().any(|d| d == "maintenance"));
    let listed = service::list(&srv.state, &admin(), None).await.unwrap();
    assert!(listed[0].deliveries[0].guarantee.is_none());
}

/// A feed's own page says, per delivery, when a run last moved it, how many
/// bytes wait from its position on and, after a failed run, when the next
/// one may start. A list leaves the byte count out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feeds_page_carries_each_deliverys_last_delivery_waiting_bytes_and_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let history = format!("sqlite:{}", root.join("history.db").display());
    let mut srv = hand_driven(&config(root, &history, &[])).await;
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let blocker = root.join("blocked");
    std::fs::write(&blocker, "not a directory").unwrap();
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec(
            "orders",
            json!([
                delivery("lake", "orders_lake", &root.join("lake.jsonl")),
                delivery("stuck", "orders_lake", &blocker.join("stuck.jsonl")),
            ]),
        ),
    )
    .await
    .unwrap();
    let before = chrono::Utc::now();
    srv.append("orders", 1..=3).await;
    srv.delivered("orders", "lake", 4).await;
    srv.until("orders", "stuck", false, "a failed run", |p| {
        p.status.consecutive_failures >= 1 && p.status.claim.is_none()
    })
    .await;
    service::pause(&srv.state, &admin(), None, "orders", "lake", None)
        .await
        .unwrap();
    srv.append("orders", 4..=5).await;

    let detail = service::get(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    let of = |name: &str| {
        detail
            .feed
            .deliveries
            .iter()
            .find(|d| d.name == name)
            .unwrap()
    };
    let lake = of("lake");
    assert!(lake.last_delivered_at.is_some_and(|t| t >= before));
    assert_eq!(lake.next_run_at, None);
    assert_eq!(lake.undelivered_bytes, Some(16), "events 4 and 5");
    let stuck = of("stuck");
    assert_eq!(stuck.last_delivered_at, None);
    assert!(stuck.next_run_at.is_some_and(|t| t > before));
    assert_eq!(stuck.undelivered_bytes, detail.feed.retained_bytes);
    assert_eq!(stuck.undelivered_bytes, Some(40));

    let listed = service::list(&srv.state, &admin(), None).await.unwrap();
    assert!(
        listed[0]
            .deliveries
            .iter()
            .all(|d| d.undelivered_bytes.is_none())
    );
    assert!(listed[0].deliveries.iter().any(|d| d.next_run_at.is_some()));
}

fn files_in(dir: &Path) -> usize {
    std::fs::read_dir(dir).map(|d| d.count()).unwrap_or(0)
}

async fn meta_set(state: &ServerState, key: &str) -> bool {
    state
        .history()
        .meta_get(key)
        .await
        .unwrap()
        .is_some_and(|v| !v.is_empty())
}

async fn has_head(store: &Arc<dyn FeedStore>, uid: &FeedUid) -> bool {
    !store
        .heads(&store_calls(), std::slice::from_ref(uid))
        .await
        .unwrap()
        .is_empty()
}

use faucet_cli::serve::feeds::StopAfter;

const STOPS: [StopAfter; 4] = [
    StopAfter::Marked,
    StopAfter::State,
    StopAfter::Store,
    StopAfter::Statuses,
];

/// A server whose only scheduler is the test's.
async fn hand_driven(config: &ServeConfig) -> Srv {
    let srv = Srv::over(config).await;
    srv.state
        .set_feeds(FeedsRuntime::from_config(config).offline());
    srv
}

/// Let the removals `srv` stopped be finished: by `other`'s scheduler, or
/// by `srv`'s own after a restart. Returns how many the pass finished.
async fn finish(srv: &mut Srv, other: Option<&mut Srv>) -> usize {
    let finished = match other {
        Some(o) => o.tick().await.removals,
        None => {
            srv.state.feeds().stop_removals_after(None);
            srv.scheduler = Scheduler::default();
            srv.tick().await.removals
        }
    };
    srv.state.feeds().stop_removals_after(None);
    finished
}

/// Delete feed `orders` on `srv`, stopping after `stop`; check what its
/// users see meanwhile and what is left once the removal was finished.
async fn feed_delete_case(
    srv: &mut Srv,
    mut other: Option<&mut Srv>,
    root: &Path,
    base: &str,
    case: usize,
    stop: StopAfter,
) {
    use faucet_cli::serve::feeds::notify::{crossing, warned_key};
    let history = srv.state.history();
    let states = root.join(format!("state{case}"));
    let template = format!("lake{case}");
    register(&srv.state, &template, &states).await;
    let out = root.join(format!("out{case}.jsonl"));
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("orders", json!([delivery("lake", &template, &out)])),
    )
    .await
    .unwrap();
    let (_, token) = service::token_create(&srv.state, &admin(), None, "orders", "ci", None)
        .await
        .unwrap();
    let client = reqwest::Client::new();
    let push = || {
        client
            .post(format!("{base}/v1/feeds/orders/events"))
            .bearer_auth(&token)
            .header("content-type", "application/json")
            .body("{\"id\":9}")
            .send()
    };
    assert!(push().await.unwrap().status().is_success());
    srv.append("orders", 1..=2).await;
    srv.delivered("orders", "lake", 4).await;
    let found = service::find(&srv.state, None, "orders").await.unwrap();
    let (store, uid) = srv.store("orders").await;
    let status_key =
        status::status_key(uid.as_str(), found.feed.delivery("lake").unwrap().uid.id());
    crossing(&*history, uid.as_str(), 1).await.unwrap();
    assert!(files_in(&states) > 0, "{stop:?}: the run kept its state");
    assert!(meta_set(&srv.state, &status_key).await);
    if let Some(o) = other.as_deref_mut() {
        assert_eq!(o.tick().await.feeds, 1);
    }

    srv.state.feeds().stop_removals_after(Some(stop));
    service::delete(&srv.state, &admin(), None, "orders")
        .await
        .unwrap();
    let left = history.feed_get("-/orders").await.unwrap().unwrap();
    assert!(left.deleting.is_some(), "{stop:?}");
    assert!(matches!(
        service::get(&srv.state, &admin(), None, "orders").await,
        Err(ServeError::NotFound)
    ));
    assert!(
        service::list(&srv.state, &admin(), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        service::delete(&srv.state, &admin(), None, "orders").await,
        Err(ServeError::NotFound)
    ));
    assert_eq!(push().await.unwrap().status(), 401, "{stop:?}");
    let purged = matches!(stop, StopAfter::Store | StopAfter::Statuses);
    assert_eq!(has_head(&store, &uid).await, !purged, "{stop:?}");
    // The stopped server does not set the feed up again.
    let report = srv.tick().await;
    assert_eq!((report.feeds, report.removals), (0, 0), "{stop:?}");
    assert_eq!(has_head(&store, &uid).await, !purged, "{stop:?}");
    let again = service::create(&srv.state, &admin(), None, feed_spec("orders", json!([]))).await;
    assert!(
        message(again.unwrap_err()).contains("still being removed"),
        "{stop:?}"
    );

    assert_eq!(finish(srv, other).await, 1, "{stop:?}");
    assert!(history.feed_get("-/orders").await.unwrap().is_none());
    assert!(!has_head(&store, &uid).await, "{stop:?}");
    assert!(!meta_set(&srv.state, &status_key).await, "{stop:?}");
    assert!(!meta_set(&srv.state, &warned_key(uid.as_str())).await);
    assert!(
        history
            .feed_token_list(Some(uid.as_str()))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(files_in(&states), 0, "{stop:?}: the state keys are gone");
    assert_eq!(srv.tick().await.removals, 0);
}

/// Drop delivery `twin` of feed `orders` on `srv`, stopping after `stop`.
async fn delivery_removal_case(
    srv: &mut Srv,
    other: Option<&mut Srv>,
    root: &Path,
    case: usize,
    stop: StopAfter,
    sent: u64,
) {
    let history = srv.state.history();
    let (store, uid) = srv.store("orders").await;
    let states = root.join(format!("twin-state{case}"));
    let template = format!("twin{case}");
    register(&srv.state, &template, &states).await;
    let twin = serde_json::from_value(delivery(
        "twin",
        &template,
        &root.join(format!("twin{case}.jsonl")),
    ))
    .unwrap();
    service::set_delivery(&srv.state, &admin(), None, "orders", twin)
        .await
        .unwrap();
    srv.tick().await;
    srv.append("orders", sent..=sent).await;
    srv.delivered("orders", "lake", sent + 1).await;
    srv.delivered("orders", "twin", sent + 1).await;
    let found = service::find(&srv.state, None, "orders").await.unwrap();
    let twin_id = found.feed.delivery("twin").unwrap().uid.id().to_string();
    let status_key = status::status_key(uid.as_str(), &twin_id);
    assert!(files_in(&states) > 0, "{stop:?}");
    assert!(meta_set(&srv.state, &status_key).await);

    srv.state.feeds().stop_removals_after(Some(stop));
    let view = service::delete_delivery(&srv.state, &admin(), None, "orders", "twin")
        .await
        .unwrap();
    assert_eq!(view.deliveries.len(), 1, "{stop:?}");
    let left = history.feed_get("-/orders").await.unwrap().unwrap();
    assert_eq!(left.removed.len(), 1, "{stop:?}");
    assert_eq!(left.removed[0].uid, twin_id);
    if stop == StopAfter::Marked {
        assert!(files_in(&states) > 0, "nothing was removed yet");
    }

    assert_eq!(finish(srv, other).await, 1, "{stop:?}");
    let done = history.feed_get("-/orders").await.unwrap().unwrap();
    assert!(done.removed.is_empty(), "{stop:?}");
    assert_eq!(done.revision, left.revision, "a clean-up is not an edit");
    assert!(!delivery_ids(&store, &uid).await.contains(&twin_id));
    assert!(!meta_set(&srv.state, &status_key).await, "{stop:?}");
    assert_eq!(files_in(&states), 0, "{stop:?}: the state keys are gone");
    assert!(files_in(&root.join("kept")) > 0, "{stop:?}");
    assert_eq!(srv.tick().await.removals, 0);
}

async fn orders_with_lake(srv: &Srv, root: &Path) {
    register(&srv.state, "kept", &root.join("kept")).await;
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec(
            "orders",
            json!([delivery("lake", "kept", &root.join("lake.jsonl"))]),
        ),
    )
    .await
    .unwrap();
}

/// Delete tenant `tenant` (two feeds) on `srv`, stopping after `stop`.
async fn tenant_delete_case(srv: &mut Srv, other: Option<&mut Srv>, tenant: &str, stop: StopAfter) {
    let history = srv.state.history();
    let now = chrono::Utc::now();
    let rec = serde_json::from_value(json!({
        "id": tenant, "limits": {}, "created_at": now, "updated_at": now, "created_by": "alice"
    }))
    .unwrap();
    history.tenant_upsert(&rec).await.unwrap();
    for name in ["orders", "refunds"] {
        service::create(
            &srv.state,
            &admin(),
            Some(tenant),
            feed_spec(name, json!([])),
        )
        .await
        .unwrap();
    }
    let snapshot = srv.state.feeds().snapshot();
    let feed = snapshot.feed(Some(tenant), "orders").unwrap();
    let store = srv.state.feeds().store_for(&feed).await.unwrap();
    let event = NewEvent::new("application/json", b"{\"id\":1}".to_vec());
    store
        .append(&store_calls(), &feed.uid, vec![event])
        .await
        .unwrap();

    srv.state.feeds().stop_removals_after(Some(stop));
    let refused = faucet_cli::serve::tenants::delete_tenant(&srv.state, tenant).await;
    assert!(
        matches!(refused, Err(ServeError::Unavailable(_))),
        "{stop:?}"
    );
    for name in ["orders", "refunds"] {
        let left = history
            .feed_get(&format!("{tenant}/{name}"))
            .await
            .unwrap()
            .unwrap();
        assert!(left.deleting.is_some(), "{stop:?} {name}");
    }
    assert!(
        service::list(&srv.state, &admin(), Some(tenant))
            .await
            .unwrap()
            .is_empty()
    );
    // The stopped server does not set a purged feed up again.
    let before = has_head(&store, &feed.uid).await;
    assert_eq!(before, matches!(stop, StopAfter::Marked | StopAfter::State));
    assert_eq!(srv.tick().await.removals, 0, "{stop:?}");
    assert_eq!(has_head(&store, &feed.uid).await, before, "{stop:?}");

    assert_eq!(finish(srv, other).await, 2, "{stop:?}");
    assert!(!has_head(&store, &feed.uid).await, "{stop:?}");
    assert!(
        history
            .feed_list()
            .await
            .unwrap()
            .iter()
            .all(|r| r.tenant() != Some(tenant))
    );
    let report = faucet_cli::serve::tenants::delete_tenant(&srv.state, tenant)
        .await
        .unwrap();
    assert_eq!(report.feeds, 0, "{stop:?}: already removed");
    assert!(history.tenant_get(tenant).await.unwrap().is_none());
}

/// A feed delete that stops after any step (a crash, a store failure) has
/// already taken the feed away from its users: it is not listed, takes no
/// events and is not set up again. The scheduler of the restarted server
/// removes what is left: the events, the delivery's status, the warning
/// count, the tokens, the run's state keys and the record. Then the name
/// is free again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feed_delete_that_stops_midway_is_finished_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let history = format!("sqlite:{}", root.join("history.db").display());
    let mut srv = hand_driven(&config(root, &history, &[])).await;
    let base = srv.http().await;
    for (case, stop) in STOPS.into_iter().enumerate() {
        feed_delete_case(&mut srv, None, root, &base, case, stop).await;
    }
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
}

/// Dropping a delivery records what it left in the feed's definition, so a
/// removal that stops after any step is finished after a restart: the store
/// position, the status and the state keys of the dropped delivery go; the
/// delivery that stays keeps its own and goes on delivering.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delivery_removal_that_stops_midway_is_finished_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let history = format!("sqlite:{}", root.join("history.db").display());
    let mut srv = hand_driven(&config(root, &history, &[])).await;
    orders_with_lake(&srv, root).await;
    let mut sent = 0;
    for (case, stop) in STOPS.into_iter().enumerate() {
        sent += 1;
        delivery_removal_case(&mut srv, None, root, case, stop, sent).await;
    }
    sent += 1;
    srv.append("orders", sent..=sent).await;
    srv.delivered("orders", "lake", sent + 1).await;
}

/// Deleting a tenant marks each of its feeds deleted before anything is
/// removed, so a delete that stops midway leaves nothing a server would set
/// up again; the restarted server finishes the feeds and the repeated
/// tenant delete goes through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_delete_that_stops_midway_leaves_its_feeds_to_be_finished() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let history = format!("sqlite:{}", root.join("history.db").display());
    let mut srv = hand_driven(&config(root, &history, &[])).await;
    for (case, stop) in STOPS.into_iter().enumerate() {
        tenant_delete_case(&mut srv, None, &format!("acme{case}"), stop).await;
    }
}

/// On a shared history and store, the removals one server stopped in are
/// finished by the other server's scheduler: a feed delete, a delivery
/// removal and a tenant delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_server_finishes_the_removals_a_server_stopped_in() {
    use testcontainers::runners::AsyncRunner;
    let pg = testcontainers_modules::postgres::Postgres::default()
        .start()
        .await
        .expect("a PostgreSQL container (Docker)");
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let cfg = config(root, &url, &[]);
    let mut a = hand_driven(&cfg).await;
    let mut b = hand_driven(&cfg).await;
    let base = a.http().await;
    feed_delete_case(&mut a, Some(&mut b), root, &base, 0, StopAfter::Marked).await;
    feed_delete_case(&mut a, Some(&mut b), root, &base, 1, StopAfter::Store).await;
    orders_with_lake(&a, root).await;
    delivery_removal_case(&mut a, Some(&mut b), root, 0, StopAfter::Marked, 1).await;
    delivery_removal_case(&mut a, Some(&mut b), root, 1, StopAfter::Store, 2).await;
    tenant_delete_case(&mut a, Some(&mut b), "acme", StopAfter::State).await;
}

/// A deleted feed's record goes only while it is still the record that was
/// marked: a feed made under the same name meanwhile is left alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finished_delete_never_removes_a_feed_made_under_the_same_name() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &[]).await;
    let history = srv.state.history();
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
    let old = history.feed_get("-/orders").await.unwrap().unwrap();
    let marked = old.tombstoned("alice", chrono::Utc::now());
    assert!(history.feed_replace(&old, &marked).await.unwrap());
    service::finish_delete(&srv.state, &marked).await.unwrap();
    let made = service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();
    // A server that still holds the old mark finishes it again.
    service::finish_delete(&srv.state, &marked).await.unwrap();
    let kept = history.feed_get("-/orders").await.unwrap().unwrap();
    assert!(kept.live());
    assert_eq!(kept.uid, made.uid);
    let (store, uid) = srv.store("orders").await;
    assert!(has_head(&store, &uid).await);
}

/// The in-memory backend's feed methods.
#[tokio::test]
async fn a_feed_definition_and_its_tokens_round_trip_through_memory() {
    history_round_trip(Arc::new(
        faucet_cli::serve::history::memory::MemoryHistory::new(Duration::from_secs(60)),
    ))
    .await;
}

/// Retention keeps up with a busy feed: one maintenance pass removes every
/// expired event and dedupe key, in short calls, however many there are,
/// and a pass that runs out of time leaves the feed due again soon.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_removes_everything_due_in_one_pass() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &[]).await;
    srv.state.feeds().stop_scheduling();
    let spec: FeedSpec = serde_json::from_value(json!({
        "name": "busy",
        "ingest": {"auth": {"tokens": "managed"}, "dedupe": {"header": "X-Event-Id", "window": "1s"}},
        "retention": {"max_age": "0s"}
    }))
    .unwrap();
    service::create(&srv.state, &admin(), None, spec)
        .await
        .unwrap();
    let (store, uid) = srv.store("busy").await;
    let calls = store_calls();
    for chunk in 0..6u64 {
        let events = (0..2_000u64)
            .map(|i| {
                NewEvent::new("application/json", b"{}".to_vec())
                    .dedupe_key(format!("k{}", chunk * 2_000 + i))
            })
            .collect();
        store.append(&calls, &uid, events).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1_200)).await;

    // Out of time: nothing is lost, the feed is behind and due again soon.
    let feed = srv.state.feeds().snapshot().feed(None, "busy").unwrap();
    let rt = srv.state.feeds();
    assert_eq!(
        runner::maintain_feed(&rt, &*store, &feed, std::time::Instant::now()).await,
        runner::Maintained::Behind
    );

    let mut maintenance = runner::Maintenance::default();
    let pass = maintenance
        .pass(&srv.state, runner::MAINTENANCE_BUDGET)
        .await;
    assert_eq!((pass.maintained, pass.behind.len()), (1, 0), "{pass:?}");
    let head = store
        .heads(&calls, std::slice::from_ref(&uid))
        .await
        .unwrap()
        .remove(0);
    assert_eq!((head.watermark.get(), head.oldest.get()), (12_000, 12_001));
    assert_eq!(head.bytes, 0);
    assert_eq!(
        store.purge_dedupe(&calls, &uid, 100_000).await.unwrap(),
        0,
        "every expired dedupe key is gone"
    );
    // Kept up: not due again for a while.
    let again = maintenance
        .pass(&srv.state, runner::MAINTENANCE_BUDGET)
        .await;
    assert_eq!(again.maintained, 0);
}

/// A feed another server is maintaining is left to it; a pass already out
/// of time leaves the feed behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_held_by_another_server_is_left_to_it() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &[]).await;
    srv.state.feeds().stop_scheduling();
    let spec: FeedSpec = serde_json::from_value(json!({
        "name": "held",
        "ingest": {"auth": {"tokens": "managed"}},
        "retention": {"max_age": "1h"}
    }))
    .unwrap();
    service::create(&srv.state, &admin(), None, spec)
        .await
        .unwrap();
    let (store, uid) = srv.store("held").await;
    let feed = srv.state.feeds().snapshot().feed(None, "held").unwrap();
    let rt = srv.state.feeds();
    let later = std::time::Instant::now() + Duration::from_secs(30);
    let other = faucet_common_feed::ClaimOwner::new("serve:other").unwrap();
    assert!(
        store
            .maintenance(&store_calls(), &uid, &other, Duration::from_secs(600))
            .await
            .unwrap()
    );
    assert_eq!(
        runner::maintain_feed(&rt, &*store, &feed, later).await,
        runner::Maintained::NotOwner
    );
}

/// Make the state a crashed scheduler leaves behind for a range
/// `from..to`: a store claim held by this server, a run record that ended
/// as `status` and a status document naming both. Returns the claim id.
#[allow(clippy::too_many_arguments)] // one per fact of the state it builds
async fn left_by_a_run(
    srv: &Srv,
    feed: &str,
    delivery: &str,
    from: u64,
    to: u64,
    committed_to: u64,
    status: faucet_cli::serve::history::RunStatus,
    run_id: &str,
) -> String {
    use faucet_cli::serve::history::RunRecord;
    let rt = srv.state.feeds();
    let found = service::find(&srv.state, None, feed).await.unwrap();
    let dref = found.feed.delivery(delivery).unwrap().clone();
    let (store, _) = srv.store(feed).await;
    let calls = store_calls();
    let claim = store
        .claim(
            &calls,
            &dref.uid,
            Seq(from),
            Seq(to),
            rt.owner(),
            runner::CLAIM_TTL,
        )
        .await
        .unwrap()
        .unwrap();
    if committed_to > from {
        let holder = store.attach(&calls, &claim.id).await.unwrap();
        store
            .commit(&calls, &holder, Seq(from), Seq(committed_to))
            .await
            .unwrap();
    }
    let mut rec = RunRecord::queued(
        run_id.into(),
        Some("feed delivery".into()),
        Default::default(),
        None,
        chrono::Utc::now(),
    );
    rec.status = status;
    rec.finished_at = Some(chrono::Utc::now());
    rec.error = Some("the run ended".into());
    srv.state.history().upsert(&rec).await.unwrap();
    let claim_id = claim.id.as_str().to_string();
    let live = status::LiveClaim {
        id: claim_id.clone(),
        from,
        to,
        run_id: Some(run_id.into()),
        claimed_at: chrono::Utc::now(),
        blocking: false,
        no: 0,
        epoch: claim.epoch.0,
        progressed_to: None,
    };
    status::update(
        &*srv.state.history(),
        found.feed.uid.as_str(),
        dref.uid.id(),
        |s| {
            s.adopt_claim(live.clone());
            true
        },
    )
    .await
    .unwrap();
    claim_id
}

/// #1168 R387: a run that fails or is cancelled after part of its range was
/// committed is not reported as delivered, a cancel never pauses the
/// delivery, and a run whose cursor reached the end of its range is
/// delivered whatever the run record says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_progress_is_recorded_and_a_cancel_never_pauses() {
    use faucet_cli::serve::history::RunStatus;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    srv.state.feeds().stop_scheduling();
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec(
            "orders",
            json!([{
                "name": "lake",
                "template": {"id": "orders_lake", "params": {"out": out.display().to_string()}},
                "flush": {"max_events": 100000, "max_age": "30d", "min_interval": "0s"}
            }]),
        ),
    )
    .await
    .unwrap();
    srv.append("orders", 1..=12).await;
    let start = srv.pos("orders", "lake").await.cursor;

    // Cancelled after 3 of 6 events were committed: a partial, no pause.
    left_by_a_run(
        &srv,
        "orders",
        "lake",
        start,
        start + 6,
        start + 3,
        RunStatus::Cancelled,
        "run-partial",
    )
    .await;
    srv.tick().await;
    let pos = srv.pos("orders", "lake").await;
    assert_eq!(pos.cursor, start + 3);
    let last = pos.status.last_run.clone().expect("the run is recorded");
    assert_eq!(last.outcome, "partial", "{last:?}");
    assert_eq!(last.progressed, 3);
    assert!(
        pos.status.paused.is_none(),
        "a cancel never pauses a delivery"
    );
    assert_eq!(pos.status.consecutive_failures, 0);
    assert!(pos.status.last_delivered_at.is_some());
    assert!(
        pos.status.claim.is_none() && !pos.claimed,
        "the claim is released"
    );

    // Failed after 2 of 6 events were committed: not delivered, counted at
    // the 4 events that remain.
    let from = pos.cursor;
    left_by_a_run(
        &srv,
        "orders",
        "lake",
        from,
        from + 6,
        from + 2,
        RunStatus::Failed,
        "run-failed",
    )
    .await;
    srv.tick().await;
    let pos = srv.pos("orders", "lake").await;
    assert_eq!(pos.cursor, from + 2);
    let last = pos.status.last_run.clone().unwrap();
    assert_eq!(last.outcome, "failed", "{last:?}");
    assert_eq!(last.progressed, 2);
    assert_eq!(pos.status.consecutive_failures, 1);
    assert_eq!(
        pos.status.batch_events,
        Some(2),
        "halved from the 4 that remain"
    );

    // The cursor reached the end of the range, then the run is marked failed:
    // delivered, and the failure never counts against the delivery.
    let from = pos.cursor;
    left_by_a_run(
        &srv,
        "orders",
        "lake",
        from,
        from + 2,
        from + 2,
        RunStatus::Failed,
        "run-late",
    )
    .await;
    srv.tick().await;
    let pos = srv.pos("orders", "lake").await;
    assert_eq!(pos.cursor, from + 2);
    assert_eq!(pos.status.last_run.as_ref().unwrap().outcome, "delivered");
    assert_eq!(pos.status.consecutive_failures, 0);
    assert_eq!(pos.status.health, Health::Ok);
}

/// #1168 R390 / CORE-R16: a replay to the delivery's own position is a
/// no-op, and a skip carrying the position it read is safe to retry: the
/// same request answers with its result, a delivery that moved is a
/// conflict, and the status reset follows the store's epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn skip_retries_with_from_are_idempotent_and_replay_to_the_position_is_a_no_op() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    srv.state.feeds().stop_scheduling();
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec("orders", json!([delivery("lake", "orders_lake", &out)])),
    )
    .await
    .unwrap();
    srv.append("orders", 1..=6).await;
    let c = srv.pos("orders", "lake").await.cursor;

    let first = service::skip(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        Some(c),
        None,
        "bad event",
    )
    .await
    .expect("skips one event");
    assert_eq!((first.from, first.to), (c, c + 1));
    // The same request again (a retry after a lost response).
    let again = service::skip(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        Some(c),
        None,
        "bad event",
    )
    .await
    .expect("the retry answers with the original result");
    assert_eq!((again.from, again.to), (c, c + 1));
    assert_eq!(
        srv.pos("orders", "lake").await.cursor,
        c + 1,
        "one event skipped, not two"
    );
    // A different skip from a position the delivery has left.
    let err = service::skip(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        Some(c),
        Some(c + 3),
        "other",
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ServeError::Conflict(_)), "{err:?}");
    // The bare form still works (relative to the position).
    let bare = service::skip(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        None,
        None,
        "bare",
    )
    .await
    .unwrap();
    assert_eq!((bare.from, bare.to), (c + 1, c + 2));

    // Replay to where the delivery already is: 200, nothing moves.
    let here = srv.pos("orders", "lake").await;
    let noop = service::replay(
        &srv.state,
        &admin(),
        None,
        "orders",
        "lake",
        service::Position::Seq(here.cursor),
    )
    .await
    .expect("a replay to the current position is not an error");
    assert_eq!((noop.from, noop.to), (here.cursor, here.cursor));
    assert_eq!(srv.pos("orders", "lake").await.cursor, here.cursor);

    // The move noted its epoch in the status.
    let found = service::find(&srv.state, None, "orders").await.unwrap();
    let dref = found.feed.delivery("lake").unwrap().clone();
    let doc = status::read(
        &*srv.state.history(),
        found.feed.uid.as_str(),
        dref.uid.id(),
    )
    .await
    .unwrap();
    assert!(doc.seen_epoch.is_some());
    // A failure left over from before the move is reset lazily by the scheduler
    // when the status write after a move did not land.
    status::update(
        &*srv.state.history(),
        found.feed.uid.as_str(),
        dref.uid.id(),
        |s| {
            s.consecutive_failures = 5;
            s.seen_epoch = Some(0);
            true
        },
    )
    .await
    .unwrap();
    srv.tick().await;
    let healed = srv.pos("orders", "lake").await.status;
    assert_eq!(
        healed.consecutive_failures, 0,
        "the next tick saw the moved epoch"
    );
}

/// #1168 CORE-R23: the byte threshold alone starts a run at exactly the
/// threshold and for one event larger than it, and does not while the pending
/// bytes fall short.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_byte_threshold_alone_starts_a_run_at_the_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut srv = Srv::start(root, &[]).await;
    srv.state.feeds().stop_scheduling();
    register(&srv.state, "orders_lake", &root.join("state")).await;
    let out = root.join("lake.jsonl");
    // {"id":N} is 8 bytes: a threshold of 24 is three events.
    service::create(
        &srv.state,
        &admin(),
        None,
        feed_spec(
            "orders",
            json!([{
                "name": "lake",
                "template": {"id": "orders_lake", "params": {"out": out.display().to_string()}},
                "flush": {"max_events": 100000, "max_age": "30d", "max_bytes": 24, "min_interval": "0s"}
            }]),
        ),
    )
    .await
    .unwrap();
    srv.append("orders", 1..=2).await;
    let report = srv.tick().await;
    assert_eq!(report.claims, 0, "16 bytes pending, 24 needed");
    srv.append("orders", 3..=3).await;
    srv.until(
        "orders",
        "lake",
        false,
        "the run at exactly the threshold",
        |p| p.cursor >= 4 && !p.claimed && p.status.claim.is_none(),
    )
    .await;
    assert_eq!(ids(&out), vec![1, 2, 3]);
}

/// PR #1194 review (A-2, SERVE-AUTO-L25): a feed holds at most 50 usable
/// tokens, and a token revoked or expired for more than the keep window is
/// deleted by the maintenance pass (a token retired recently, and a usable
/// one, stay).
#[tokio::test]
async fn a_feed_caps_its_usable_tokens_and_purges_retired_ones() {
    use faucet_cli::serve::history::feeds::FeedTokenRecord;
    let dir = tempfile::tempdir().unwrap();
    let srv = Srv::start(dir.path(), &[]).await;
    service::create(&srv.state, &admin(), None, feed_spec("orders", json!([])))
        .await
        .unwrap();

    let mut first = None;
    for i in 0..service::MAX_ACTIVE_TOKENS_PER_FEED {
        let (token, _) =
            service::token_create(&srv.state, &admin(), None, "orders", &format!("t{i}"), None)
                .await
                .unwrap();
        first.get_or_insert(token.id);
    }
    let over = service::token_create(&srv.state, &admin(), None, "orders", "one-more", None).await;
    assert!(
        message(over.unwrap_err()).contains("at most 50"),
        "the 51st usable token is refused"
    );
    service::token_revoke(&srv.state, &admin(), None, "orders", &first.unwrap())
        .await
        .unwrap();
    service::token_create(&srv.state, &admin(), None, "orders", "one-more", None)
        .await
        .expect("a revoked token frees a slot");

    // Retired tokens of different ages, written straight to the history.
    let found = service::find(&srv.state, None, "orders").await.unwrap();
    let uid = found.feed.uid.as_str().to_string();
    let now = chrono::Utc::now();
    let record =
        |id: &str, revoked: Option<chrono::Duration>, expires: Option<chrono::Duration>| {
            FeedTokenRecord {
                id: id.into(),
                feed: uid.clone(),
                name: id.into(),
                hash: format!("{id:0>64}"),
                prefix: "fdt_".into(),
                created_at: now - chrono::Duration::days(90),
                created_by: "alice".into(),
                expires_at: expires.map(|d| now - d),
                revoked_at: revoked.map(|d| now - d),
                revoked_by: revoked.map(|_| "alice".into()),
                last_used_at: None,
            }
        };
    for r in [
        record("old-revoked", Some(chrono::Duration::days(40)), None),
        record("old-expired", None, Some(chrono::Duration::days(40))),
        record("new-revoked", Some(chrono::Duration::days(1)), None),
    ] {
        assert!(srv.state.history().feed_token_insert(&r).await.unwrap());
    }
    let snapshot = srv.state.feeds().refresh_now(&srv.state).await.unwrap();
    let mut due: Vec<_> = snapshot
        .retired_tokens(&uid, now - chrono::Duration::days(30))
        .into_iter()
        .map(|t| t.id)
        .collect();
    due.sort();
    assert_eq!(due, vec!["old-expired", "old-revoked"]);

    runner::purge_retired_tokens(&srv.state, &snapshot, &found.feed).await;
    let left: std::collections::BTreeSet<String> = srv
        .state
        .history()
        .feed_token_list(Some(&uid))
        .await
        .unwrap()
        .into_iter()
        .map(|t| t.id)
        .collect();
    assert!(left.contains("new-revoked"), "recently retired stays");
    assert!(!left.contains("old-revoked") && !left.contains("old-expired"));
    assert_eq!(
        left.len(),
        service::MAX_ACTIVE_TOKENS_PER_FEED + 2,
        "the 50 usable tokens, the revoked first one and the recent revoked one"
    );
}

/// MSG-L5: the undelivered-bytes counter may answer a store's limit only while
/// every live member keeps it; the lease tick switches each opened store.
#[tokio::test]
async fn the_lease_tick_enables_the_bytes_counter_only_while_every_member_keeps_it() {
    use faucet_cli::serve::history::InstanceHeartbeat;
    use faucet_common_feed::{ClaimOwner, DeliveryUid, Start, StoreLimits};
    let dir = tempfile::tempdir().unwrap();
    let feeds = dir.path().join("feeds.yaml");
    std::fs::write(
        &feeds,
        "version: 1\nfeeds:\n  - name: orders\n    ingest: { auth: { tokens: managed } }\n",
    )
    .unwrap();
    let history = format!("sqlite:{}", dir.path().join("history.db").display());
    let mut cfg = config(dir.path(), &history, &["--feeds", feeds.to_str().unwrap()]);
    // Membership is what the gate reads; the SQLite store is refused by a
    // real `--cluster`, so the flag is set on the parsed config.
    cfg.cluster.enabled = true;
    let srv = Srv::over(&cfg).await;
    let store: Arc<dyn FeedStore> = Arc::new(
        faucet_common_feed::SqliteFeedStore::open(
            dir.path().join("counter.db"),
            &faucet_common_feed::SqliteOptions::new(),
        )
        .await
        .unwrap(),
    );
    srv.state
        .feeds()
        .stores()
        .install("default", store.clone())
        .await;

    // A feed whose next append nears the limit with the backlog delivered: the
    // counter (when on) answers "room" instead of the exact sum.
    let room_answers = |store: Arc<dyn FeedStore>| async move {
        let feed = FeedUid::generate();
        store
            .ensure_feed(
                &store_calls(),
                &feed,
                None,
                &StoreLimits::new().undelivered_max_bytes(50),
            )
            .await
            .unwrap();
        let delivery = DeliveryUid::generate(feed.clone());
        let calls = store_calls();
        store
            .ensure_delivery(&calls, &delivery, Start::Earliest)
            .await
            .unwrap();
        let bytes = |n: usize| NewEvent::new("application/octet-stream", vec![b'x'; n]);
        store.append(&calls, &feed, vec![bytes(40)]).await.unwrap();
        let owner = ClaimOwner::new("test:counter").unwrap();
        let claim = store
            .claim(
                &calls,
                &delivery,
                Seq(1),
                Seq(2),
                &owner,
                Duration::from_secs(60),
            )
            .await
            .unwrap()
            .expect("the claim is granted");
        let holder = store.attach(&calls, &claim.id).await.unwrap();
        store.commit(&calls, &holder, Seq(1), Seq(2)).await.unwrap();
        store.release(&calls, &claim.id).await.unwrap();
        let before = faucet_common_feed::undelivered_hint_answers();
        store.append(&calls, &feed, vec![bytes(30)]).await.unwrap();
        faucet_common_feed::undelivered_hint_answers() - before
    };

    assert_eq!(
        room_answers(store.clone()).await,
        0,
        "off until a tick proves the members"
    );
    srv.state.feeds().lease_tick(&srv.state).await;
    assert!(
        room_answers(store.clone()).await >= 1,
        "every member keeps the counter"
    );

    // A member that predates the counter is live.
    let old = InstanceHeartbeat {
        started_at: chrono::Utc::now(),
        listen: None,
        max_concurrent: 1,
        in_flight: 0,
        state_format: faucet_core::state_version::STATE_FORMAT,
        pools: faucet_cli::serve::pools::default_only(),
        capabilities: Vec::new(),
        clock_offset_ms: None,
    };
    srv.state.history().heartbeat_instance(&old).await.unwrap();
    // What the lease loop's membership refresh does before the feeds tick.
    let live = srv
        .state
        .history()
        .live_instances(Duration::from_secs(60))
        .await
        .unwrap();
    srv.state.cluster().set_live_members(live);
    srv.state.feeds().lease_tick(&srv.state).await;
    assert_eq!(
        room_answers(store.clone()).await,
        0,
        "back to the exact sum"
    );
}
