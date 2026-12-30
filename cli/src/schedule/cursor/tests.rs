use super::*;
use crate::schedule::spec::ScheduleSpec;
use chrono::TimeZone;
use faucet_core::MemoryStateStore;
use serde_json::json;

fn compiled(yaml: &str) -> CompiledSchedule {
    let spec: ScheduleSpec = crate::yaml::from_str(yaml).unwrap();
    CompiledSchedule::compile(&spec).unwrap()
}

fn at(y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(y, mo, d, h, mi, s).unwrap()
}

fn cursor(c: &CompiledSchedule, last: DateTime<Utc>) -> ScheduleCursor {
    ScheduleCursor::fresh(c, last)
}

#[test]
fn the_key_is_a_pipeline_level_state_key() {
    assert_eq!(cursor_key("orders"), "orders::__schedule__");
}

#[test]
fn a_first_start_has_nothing_missed_and_starts_counting_now() {
    let c = compiled("cron: \"0 * * * *\"");
    let now = at(2026, 12, 1, 10, 30, 0);
    let s = settle(None, &c, now, "me").unwrap();
    assert_eq!(s.dispatch, None);
    assert_eq!(s.cursor.last_tick, now);
    assert_eq!(s.cursor.successful_runs, 0);
    assert_eq!(s.cursor.cron_hash, schedule_hash(&c));
    assert!(s.reset.is_none() && !s.clock_back && !s.peer);
}

#[test]
fn no_missed_tick_keeps_the_cursor_as_stored() {
    let c = compiled("cron: \"0 * * * *\"");
    let stored = cursor(&c, at(2026, 12, 1, 10, 0, 0));
    let s = settle(Some(&stored), &c, at(2026, 12, 1, 10, 59, 59), "me").unwrap();
    assert_eq!(s.dispatch, None);
    assert_eq!(s.cursor, stored);
}

#[test]
fn missed_ticks_run_the_latest_once_and_record_the_range() {
    let c = compiled("cron: \"0 * * * *\"");
    let stored = cursor(&c, at(2026, 12, 1, 7, 0, 0));
    let now = at(2026, 12, 1, 10, 30, 0);
    let s = settle(Some(&stored), &c, now, "me").unwrap();
    assert_eq!(s.dispatch, Some(at(2026, 12, 1, 10, 0, 0)));
    let range = s.missed.clone().unwrap();
    assert_eq!(range.from, at(2026, 12, 1, 8, 0, 0));
    assert_eq!(range.to, at(2026, 12, 1, 10, 0, 0));
    assert_eq!(
        (range.count, range.at_least, range.caught_up),
        (3, false, true)
    );
    assert_eq!(s.cursor.last_tick, at(2026, 12, 1, 10, 0, 0));
    assert_eq!(s.cursor.missed, vec![range]);
    let claim = s.cursor.claim.unwrap();
    assert_eq!(
        (claim.tick, claim.owner.as_str()),
        (at(2026, 12, 1, 10, 0, 0), "me")
    );
}

#[test]
fn a_long_outage_runs_the_tick_just_gone_not_the_thousandth() {
    // A per-minute cron down 17 hours: 1,020 ticks, counted to the cap, but the
    // run is the one at the end of the outage.
    let c = compiled("cron: \"* * * * *\"");
    let stored = cursor(&c, at(2026, 12, 1, 0, 0, 0));
    let now = at(2026, 12, 1, 17, 0, 30);
    let s = settle(Some(&stored), &c, now, "me").unwrap();
    assert_eq!(s.dispatch, Some(at(2026, 12, 1, 17, 0, 0)));
    let r = s.missed.unwrap();
    assert_eq!(r.count, MAX_SCAN);
    assert!(r.at_least);
    assert_eq!(r.to, at(2026, 12, 1, 17, 0, 0));
}

#[test]
fn a_changed_cron_or_timezone_resets_without_catching_up() {
    let c = compiled("cron: \"0 * * * *\"");
    let other = compiled("cron: \"30 * * * *\"");
    let stored = cursor(&other, at(2026, 12, 1, 0, 0, 0));
    let now = at(2026, 12, 1, 10, 30, 0);
    let s = settle(Some(&stored), &c, now, "me").unwrap();
    assert_eq!(s.reset, Some(ResetReason::ScheduleChanged));
    assert_eq!(s.dispatch, None);
    assert_eq!(s.cursor.last_tick, now);
    assert_eq!(s.cursor.cron_hash, schedule_hash(&c));
    let tz = compiled("cron: \"0 * * * *\"\ntimezone: Europe/Berlin");
    assert_ne!(schedule_hash(&c), schedule_hash(&tz));
    let s = settle(Some(&cursor(&c, now)), &tz, now, "me").unwrap();
    assert_eq!(s.reset, Some(ResetReason::ScheduleChanged));
    // The hash ignores whitespace in the expression.
    assert_eq!(
        schedule_hash(&compiled("cron: \"0   *  * * *\"")),
        schedule_hash(&c)
    );
}

#[test]
fn a_cursor_ahead_of_the_clock_is_kept_and_never_caught_up() {
    let c = compiled("cron: \"0 * * * *\"");
    let stored = cursor(&c, at(2026, 12, 1, 12, 0, 0));
    let s = settle(Some(&stored), &c, at(2026, 12, 1, 10, 0, 0), "me").unwrap();
    assert!(s.clock_back);
    assert_eq!((s.dispatch, s.cursor), (None, stored));
}

#[test]
fn the_missed_list_is_capped_oldest_first() {
    let c = compiled("cron: \"0 * * * *\"");
    let mut cur = cursor(&c, at(2026, 12, 1, 0, 0, 0));
    for i in 0..(MAX_MISSED as u64 + 5) {
        cur.push_missed(MissedRange {
            from: at(2026, 1, 1, 0, 0, 0),
            to: at(2026, 1, 1, 0, 0, 0),
            count: i,
            at_least: false,
            caught_up: true,
        });
    }
    assert_eq!(cur.missed.len(), MAX_MISSED);
    assert_eq!(cur.missed[0].count, 5);
}

#[test]
fn the_latest_tick_is_found_for_rare_schedules() {
    let now = at(2026, 12, 30, 12, 0, 0);
    let yearly = compiled("cron: \"0 0 1 1 *\"");
    assert_eq!(
        yearly.latest_tick_at_or_before(now).unwrap(),
        Some(at(2026, 1, 1, 0, 0, 0))
    );
    // Feb 29 last happened in 2024: found, within the 8-year look-back.
    let leap = compiled("cron: \"0 0 29 2 *\"");
    assert_eq!(
        leap.latest_tick_at_or_before(now).unwrap(),
        Some(at(2024, 2, 29, 0, 0, 0))
    );
    let minutely = compiled("cron: \"* * * * *\"");
    assert_eq!(
        minutely
            .latest_tick_at_or_before(at(2026, 12, 1, 17, 0, 30))
            .unwrap(),
        Some(at(2026, 12, 1, 17, 0, 0))
    );
    // On a tick, that tick.
    assert_eq!(
        minutely
            .latest_tick_at_or_before(at(2026, 12, 1, 17, 0, 0))
            .unwrap(),
        Some(at(2026, 12, 1, 17, 0, 0))
    );
    let (n, capped) = minutely
        .count_ticks(at(2026, 12, 1, 0, 0, 0), at(2026, 12, 1, 0, 10, 0), 1000)
        .unwrap();
    assert_eq!((n, capped), (10, false));
}

#[tokio::test]
async fn catch_up_counts_ticks_across_a_spring_forward_gap_like_the_live_loop() {
    // Berlin skips 02:00-03:00 on 2026-03-29: a fixed-time job runs once, at
    // 03:00, and an hourly interval job has no 02:00 tick.
    let fixed = compiled("cron: \"30 2 * * *\"\ntimezone: Europe/Berlin");
    let after = at(2026, 3, 28, 12, 0, 0);
    let upto = at(2026, 3, 29, 12, 0, 0);
    let live = fixed.try_next_after(after).unwrap().unwrap();
    assert_eq!(fixed.count_ticks(after, upto, 10).unwrap(), (1, false));
    assert!(live > after && live <= upto);
    let hourly = compiled("cron: \"0 * * * *\"\ntimezone: Europe/Berlin");
    // 24 real hours apart: every hour has its tick (local 02:00 does not exist,
    // but the hour after it, 03:00, does), so the count is the elapsed hours.
    let (n, _) = hourly.count_ticks(after, upto, 100).unwrap();
    assert_eq!(n, 24);
}

#[tokio::test]
async fn settle_store_runs_the_missed_tick_once_and_a_second_process_finds_it_taken() {
    let store = MemoryStateStore::new();
    let c = compiled("cron: \"0 * * * *\"");
    let key = cursor_key("p");
    let now = at(2026, 12, 1, 10, 30, 0);
    // First start: nothing missed; the cursor is created.
    let first = settle_store(&store, &key, &c, now, "a").await.unwrap();
    assert_eq!(first.dispatch, None);
    let stored = store.get(&key).await.unwrap().unwrap();
    assert_eq!(stored["version"], 1);
    assert_eq!(stored["last_tick"], json!(now));

    // It went down; three hours later two processes start together.
    let later = at(2026, 12, 1, 13, 30, 0);
    let a = settle_store(&store, &key, &c, later, "a").await.unwrap();
    assert_eq!(a.dispatch, Some(at(2026, 12, 1, 13, 0, 0)));
    let b = settle_store(&store, &key, &c, later, "b").await.unwrap();
    assert_eq!(b.dispatch, None, "the tick is claimed");
    let kept = ScheduleCursor::from_value(&store.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!(kept.claim.unwrap().owner, "a");
    assert_eq!(kept.missed.len(), 1);
}

#[tokio::test]
async fn a_peer_that_wins_between_the_reads_is_reported() {
    // A store whose first compare-and-put loses to a peer's write.
    struct Raced(
        MemoryStateStore,
        std::sync::atomic::AtomicBool,
        ScheduleCursor,
    );
    #[faucet_core::async_trait]
    impl StateStore for Raced {
        async fn get(&self, k: &str) -> Result<Option<Value>, FaucetError> {
            self.0.get(k).await
        }
        async fn put(&self, k: &str, v: &Value) -> Result<(), FaucetError> {
            self.0.put(k, v).await
        }
        async fn delete(&self, k: &str) -> Result<(), FaucetError> {
            self.0.delete(k).await
        }
        fn supports_compare_and_put(&self) -> bool {
            true
        }
        async fn compare_and_put(
            &self,
            k: &str,
            e: Option<&Value>,
            v: &Value,
        ) -> Result<bool, FaucetError> {
            if !self.1.swap(true, std::sync::atomic::Ordering::SeqCst) {
                // The peer claims the tick first.
                self.0
                    .put(k, &serde_json::to_value(&self.2).unwrap())
                    .await?;
                return Ok(false);
            }
            self.0.compare_and_put(k, e, v).await
        }
    }
    let c = compiled("cron: \"0 * * * *\"");
    let key = cursor_key("p");
    let old = cursor(&c, at(2026, 12, 1, 7, 0, 0));
    let mut won = old.clone();
    won.last_tick = at(2026, 12, 1, 10, 0, 0);
    let store = Raced(MemoryStateStore::new(), Default::default(), won);
    store
        .0
        .put(&key, &serde_json::to_value(&old).unwrap())
        .await
        .unwrap();
    let s = settle_store(&store, &key, &c, at(2026, 12, 1, 10, 30, 0), "me")
        .await
        .unwrap();
    assert_eq!(s.dispatch, None);
    assert!(s.peer);
}

#[tokio::test]
async fn a_store_without_compare_and_put_and_a_damaged_cursor_fail_closed() {
    struct NoCas;
    #[faucet_core::async_trait]
    impl StateStore for NoCas {
        async fn get(&self, _: &str) -> Result<Option<Value>, FaucetError> {
            Ok(None)
        }
        async fn put(&self, _: &str, _: &Value) -> Result<(), FaucetError> {
            Ok(())
        }
        async fn delete(&self, _: &str) -> Result<(), FaucetError> {
            Ok(())
        }
    }
    let c = compiled("cron: \"0 * * * *\"");
    let err = settle_store(&NoCas, "p::__schedule__", &c, Utc::now(), "me")
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("compare-and-put"), "{err}");

    let store = MemoryStateStore::new();
    store.put("k", &json!({"garbage": true})).await.unwrap();
    let err = settle_store(&store, "k", &c, Utc::now(), "me")
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("unreadable"), "{err}");
    store
        .put(
            "k",
            &json!({"version": 9, "last_tick": Utc::now(), "cron_hash": "x", "timezone": "UTC"}),
        )
        .await
        .unwrap();
    let err = settle_store(&store, "k", &c, Utc::now(), "me")
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("newer faucet"), "{err}");
}

#[tokio::test]
async fn the_first_process_to_claim_a_tick_owns_it_and_last_tick_never_moves_back() {
    let store = MemoryStateStore::new();
    let c = compiled("cron: \"0 * * * *\"");
    let key = cursor_key("p");
    let now = at(2026, 12, 1, 10, 0, 5);
    let t10 = at(2026, 12, 1, 10, 0, 0);
    assert_eq!(
        claim_tick(&store, &key, &c, t10, "a", now).await.unwrap(),
        Claim::Won
    );
    assert_eq!(
        claim_tick(&store, &key, &c, t10, "b", now).await.unwrap(),
        Claim::Peer
    );
    // An older tick is never claimed over a newer one.
    let t09 = at(2026, 12, 1, 9, 0, 0);
    assert_eq!(
        claim_tick(&store, &key, &c, t09, "b", now).await.unwrap(),
        Claim::Peer
    );
    let t11 = at(2026, 12, 1, 11, 0, 0);
    assert_eq!(
        claim_tick(&store, &key, &c, t11, "b", now).await.unwrap(),
        Claim::Won
    );
    let cur = ScheduleCursor::from_value(&store.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!(
        (cur.last_tick, cur.claim.unwrap().owner),
        (t11, "b".to_string())
    );
}

#[tokio::test]
async fn successes_accumulate_without_clobbering_the_tick_and_a_reload_resets_on_change() {
    let store = MemoryStateStore::new();
    let c = compiled("cron: \"0 * * * *\"");
    let key = cursor_key("p");
    let now = at(2026, 12, 1, 10, 0, 5);
    let t = at(2026, 12, 1, 10, 0, 0);
    claim_tick(&store, &key, &c, t, "a", now).await.unwrap();
    assert_eq!(record_success(&store, &key, &c, now).await.unwrap(), 1);
    assert_eq!(record_success(&store, &key, &c, now).await.unwrap(), 2);
    assert_eq!(stored_successes(&store, &key).await.unwrap(), 2);
    let cur = ScheduleCursor::from_value(&store.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!(cur.last_tick, t);
    // Unchanged schedule: no reset. Changed cron: fresh cursor, no catch-up.
    assert!(!reset_if_changed(&store, &key, &c, now).await.unwrap());
    let other = compiled("cron: \"15 * * * *\"");
    assert!(reset_if_changed(&store, &key, &other, now).await.unwrap());
    let cur = ScheduleCursor::from_value(&store.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!(
        (cur.successful_runs, cur.last_tick, cur.cron_hash),
        (0, now, schedule_hash(&other))
    );
    // A vanished cursor is recreated by a claim, and counts a success from zero.
    store.delete(&key).await.unwrap();
    assert_eq!(
        claim_tick(&store, &key, &c, t, "a", now).await.unwrap(),
        Claim::Won
    );
    store.delete(&key).await.unwrap();
    assert_eq!(record_success(&store, &key, &c, now).await.unwrap(), 1);
    assert_eq!(stored_successes(&store, "absent").await.unwrap(), 0);
}

#[tokio::test]
async fn update_gives_up_after_repeated_lost_writes() {
    struct AlwaysLoses(MemoryStateStore);
    #[faucet_core::async_trait]
    impl StateStore for AlwaysLoses {
        async fn get(&self, k: &str) -> Result<Option<Value>, FaucetError> {
            self.0.get(k).await
        }
        async fn put(&self, k: &str, v: &Value) -> Result<(), FaucetError> {
            self.0.put(k, v).await
        }
        async fn delete(&self, k: &str) -> Result<(), FaucetError> {
            self.0.delete(k).await
        }
        fn supports_compare_and_put(&self) -> bool {
            true
        }
        async fn compare_and_put(
            &self,
            _: &str,
            _: Option<&Value>,
            _: &Value,
        ) -> Result<bool, FaucetError> {
            Ok(false)
        }
    }
    let c = compiled("cron: \"0 * * * *\"");
    let err = claim_tick(
        &AlwaysLoses(MemoryStateStore::new()),
        "k",
        &c,
        Utc::now(),
        "a",
        Utc::now(),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(err.contains("lost to another process"), "{err}");
}

#[tokio::test]
async fn the_start_window_absorbs_a_short_outage_and_fails_after_a_long_one() {
    let calls = std::sync::atomic::AtomicU32::new(0);
    let ok = retry_window(
        Duration::from_secs(5),
        Duration::from_millis(1),
        Duration::from_millis(2),
        || async {
            if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
                Err(CliError::Internal("down".into()))
            } else {
                Ok(7)
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(
        (ok, calls.load(std::sync::atomic::Ordering::SeqCst)),
        (7, 3)
    );
    let err = retry_window(
        Duration::from_millis(20),
        Duration::from_millis(5),
        Duration::from_millis(5),
        || async { Err::<(), _>(CliError::Internal("still down".into())) },
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(err.contains("still down"));
    // A config error is not retried.
    let n = std::sync::atomic::AtomicU32::new(0);
    let err = retry_window(
        Duration::from_secs(5),
        Duration::from_millis(1),
        Duration::from_millis(1),
        || async {
            n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err::<(), _>(CliError::Config("bad".into()))
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CliError::Config(_)));
    assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 1);
}

fn config_with(schedule: &str, state: &str, matrix: &str) -> crate::config::PipelineConfig {
    let yaml = format!(
        "version: 1\nname: p\nschedule:\n  cron: \"0 * * * *\"\n{schedule}\npipeline:\n  source: {{ type: csv, config: {{ path: in.csv }} }}\n  sink: {{ type: jsonl, config: {{ path: out.jsonl }} }}\n{state}{matrix}"
    );
    crate::config::PipelineConfig::from_text(&yaml, std::path::Path::new("p.yaml")).unwrap()
}

#[test]
fn catch_up_needs_one_durable_state_store() {
    let file = "  state: { type: file, config: { path: /tmp/faucet-cursor-test } }\n";
    // Off: nothing is checked.
    assert!(check_catch_up(&config_with("", "", "")).is_ok());
    let on = "  catch_up: true";
    assert!(check_catch_up(&config_with(on, file, "")).is_ok());
    let err = check_catch_up(&config_with(on, "", ""))
        .unwrap_err()
        .to_string();
    assert!(err.contains("durable"), "{err}");
    let mem = "  state: { type: memory }\n";
    let err = check_catch_up(&config_with(on, mem, ""))
        .unwrap_err()
        .to_string();
    assert!(err.contains("memory"), "{err}");
    // A kind with no atomic compare-and-put is refused at load.
    let odd = "  state: { type: plugin-store, config: {} }\n";
    let err = check_catch_up(&config_with(on, odd, ""))
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("compare-and-put") && err.contains("plugin-store"),
        "{err}"
    );
    let same = "matrix:\n  - id: a\n    state: { type: file, config: { path: /tmp/faucet-cursor-test } }\n";
    assert!(check_catch_up(&config_with(on, file, same)).is_ok());
    let other = "matrix:\n  - id: a\n    state: { type: file, config: { path: /tmp/elsewhere } }\n";
    let err = check_catch_up(&config_with(on, file, other))
        .unwrap_err()
        .to_string();
    assert!(err.contains("row 'a'"), "{err}");
    // No schedule block at all.
    let no_sched = crate::config::PipelineConfig::from_text(
        "version: 1\npipeline:\n  source: { type: csv, config: { path: in.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n",
        std::path::Path::new("p.yaml"),
    )
    .unwrap();
    assert!(check_catch_up(&no_sched).is_ok());
}

/// `start_immediately` with the cursor: a first start (and a start after a
/// reset) runs the latest occurrence once; across processes exactly one wins.
#[tokio::test]
async fn start_immediately_runs_once_on_a_first_start_and_after_a_reset() {
    let c = compiled("cron: \"0 9 * * *\"\nstart_immediately: true");
    let now = at(2026, 12, 1, 15, 0, 0);
    let latest = at(2026, 12, 1, 9, 0, 0);
    // The fresh cursor sits just below the immediate occurrence.
    let s = settle(None, &c, now, "me").unwrap();
    assert!(s.dispatch.is_none());
    assert_eq!(
        s.cursor.last_tick,
        latest - chrono::Duration::nanoseconds(1)
    );
    // Without start_immediately a first start counts from now.
    let plain = compiled("cron: \"0 9 * * *\"");
    assert_eq!(
        settle(None, &plain, now, "me").unwrap().cursor.last_tick,
        now
    );
    // After a cron change the cursor restarts the same way.
    let other = compiled("cron: \"0 8 * * *\"\nstart_immediately: true");
    let stored = cursor(&other, at(2026, 11, 30, 0, 0, 0));
    let reset = settle(Some(&stored), &c, now, "me").unwrap();
    assert!(reset.reset.is_some());
    assert_eq!(
        reset.cursor.last_tick,
        latest - chrono::Duration::nanoseconds(1)
    );

    // Two processes on one store: one claims the occurrence, the other loses.
    let store = MemoryStateStore::new();
    let key = cursor_key("p");
    let first = settle_store(&store, &key, &c, now, "p1").await.unwrap();
    assert!(first.dispatch.is_none());
    let won = claim_tick(&store, &key, &c, latest, "p1", now)
        .await
        .unwrap();
    assert_eq!(won, Claim::Won);
    let second = settle_store(&store, &key, &c, now, "p2").await.unwrap();
    assert!(second.dispatch.is_none());
    let lost = claim_tick(&store, &key, &c, latest, "p2", now)
        .await
        .unwrap();
    assert_eq!(lost, Claim::Peer);
}

#[tokio::test]
async fn a_failing_store_surfaces_a_typed_error() {
    struct Down;
    #[faucet_core::async_trait]
    impl StateStore for Down {
        async fn get(&self, _: &str) -> Result<Option<Value>, FaucetError> {
            Err(FaucetError::State("down".into()))
        }
        async fn put(&self, _: &str, _: &Value) -> Result<(), FaucetError> {
            Err(FaucetError::State("down".into()))
        }
        async fn delete(&self, _: &str) -> Result<(), FaucetError> {
            Err(FaucetError::State("down".into()))
        }
        fn supports_compare_and_put(&self) -> bool {
            true
        }
    }
    let c = compiled("cron: \"0 * * * *\"");
    let err = stored_successes(&Down, "k").await.unwrap_err().to_string();
    assert!(
        err.contains("schedule cursor") && err.contains("down"),
        "{err}"
    );
    assert!(
        settle_store(&Down, "k", &c, at(2026, 12, 1, 10, 0, 0), "me")
            .await
            .is_err()
    );
}

/// A store that never answers.
struct Silent;

#[faucet_core::async_trait]
impl StateStore for Silent {
    async fn get(&self, _key: &str) -> Result<Option<Value>, faucet_core::FaucetError> {
        std::future::pending().await
    }
    async fn put(&self, _key: &str, _value: &Value) -> Result<(), faucet_core::FaucetError> {
        std::future::pending().await
    }
    async fn delete(&self, _key: &str) -> Result<(), faucet_core::FaucetError> {
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn a_store_that_never_answers_fails_the_read_after_the_call_bound() {
    let err = stored_successes(&Silent, "p::__schedule__")
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("schedule cursor: read: the state store did not answer within 15s"),
        "{err}"
    );
}
