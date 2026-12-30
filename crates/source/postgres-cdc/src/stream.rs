//! `PostgresCdcSource` — public `Source` implementation.

use crate::config::PostgresCdcSourceConfig;
use crate::pgoutput::decoder::decode_message;
use crate::pgoutput::messages::{
    Delete, Insert, Message, Relation, Truncate, TupleCell, TupleData, Update,
};
use crate::pgoutput::registry::RelationRegistry;
use crate::pgoutput::values::text_into_json_with;
use crate::replication::{
    self, ReplicationEvent, ReplicationParams, StreamItem, postgres_clock_to_unix_ms, recv_item,
    send_status_update,
};
use crate::state::{Bookmark, format_lsn, parse_lsn, state_key};
use async_trait::async_trait;
use faucet_core::{FaucetError, Source, Stream, StreamPage};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::pin::Pin;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// Field added to a `before`/`after` image listing the columns Postgres elided
/// because their out-of-line (TOAST) value wasn't rewritten by the change.
///
/// Reserved, and **part of the emitted record** — it is an ordinary key in the
/// row image, so a downstream sink in `auto_map` mode sees it as a column and a
/// schema-drift policy sees it as an addition. Named here rather than inlined at
/// the insertion site so the reserved key has one definition and a consumer can
/// filter on it (#654 L27). Postgres-specific (TOAST is a Postgres storage
/// concept), so it lives in this crate rather than `faucet-core`.
pub const UNCHANGED_TOAST_FIELD: &str = "__unchanged_toast__";

/// Envelope field naming the partitioned table (`schema.table`) a change to a
/// leaf partition belongs to; present only for partition changes. Multi-table
/// mirrors route by it, since discovery lists the root, not its partitions.
pub const PARTITION_ROOT_FIELD: &str = "partition_root";

pub struct PostgresCdcSource {
    config: PostgresCdcSourceConfig,
    state_key_value: String,
    /// Bookmark provided by `apply_start_bookmark`, applied at the start of
    /// the next fetch cycle. Becomes the new "confirmed_flush_lsn" we
    /// advertise to Postgres.
    pending_bookmark: Mutex<Option<Bookmark>>,
    /// Last LSN we have told Postgres is durable (advertised as the slot's
    /// `confirmed_flush_lsn`, which authorises WAL recycling up to it).
    ///
    /// Advanced **only** by `apply_start_bookmark` — i.e. after the pipeline
    /// has durably persisted a bookmark — or seeded from `start_lsn` config.
    /// It is never advanced from decoded WAL (commit-decode time) or from
    /// keepalive `wal_end`, because those positions are not yet durable
    /// downstream; doing so would let Postgres discard WAL for unwritten
    /// changes and lose data on a crash (#78/#1).
    confirmed_lsn: Mutex<u64>,
    /// Highest LSN handed to the pipeline on a page bookmark this run — the
    /// position [`Source::lag`] measures from while the slot's
    /// `confirmed_flush_lsn` still trails (#733).
    emitted_lsn: std::sync::atomic::AtomicU64,
    /// Partition root of every relation oid looked up so far (`None`: not a
    /// partition), kept across fetch cycles so each oid is queried once.
    partition_roots: std::sync::Mutex<HashMap<u32, Option<String>>>,
    /// Backend-call context (#880): the run's deadline, cancel token and
    /// round-trip recorder for the connect, slot and catalog calls and the
    /// replication stream.
    calls: faucet_core::CallSlot,
}

/// Split `oids` into the roots already known from `cache` and the oids still
/// to look up.
fn cached_roots(
    cache: &HashMap<u32, Option<String>>,
    oids: &[u32],
) -> (HashMap<u32, String>, Vec<u32>) {
    let mut known = HashMap::new();
    let mut missing = Vec::new();
    for oid in oids {
        match cache.get(oid) {
            Some(Some(root)) => {
                known.insert(*oid, root.clone());
            }
            Some(None) => {}
            None => missing.push(*oid),
        }
    }
    (known, missing)
}

/// Unread WAL: the server's current position minus the furthest point the
/// consumer is known to have reached — the slot's `confirmed_flush_lsn` or,
/// when ahead of it, this run's own position.
fn slot_lag_bytes(current_wal: u64, slot_confirmed: Option<u64>, local: u64) -> u64 {
    current_wal.saturating_sub(slot_confirmed.unwrap_or(0).max(local))
}

impl PostgresCdcSource {
    pub async fn new(mut config: PostgresCdcSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        config.tls = config.effective_tls()?;
        match &config.tls {
            crate::config::CdcTls::Disable => tracing::warn!(
                slot = %config.slot_name,
                "postgres-cdc: the replication connection is plaintext — credentials and every \
                 row change travel unencrypted; set `sslmode` in connection_url or `tls.mode`"
            ),
            crate::config::CdcTls::Require | crate::config::CdcTls::Prefer => tracing::warn!(
                slot = %config.slot_name,
                "postgres-cdc: TLS without certificate verification (`require` / `prefer`) — \
                 use `verify_full` to authenticate the server"
            ),
            _ => {}
        }
        let key = state_key(&config.slot_name);
        let initial_lsn = match config.start_lsn.as_deref() {
            Some(s) => parse_lsn(s)?,
            None => 0,
        };
        Ok(Self {
            config,
            state_key_value: key,
            pending_bookmark: Mutex::new(None),
            confirmed_lsn: Mutex::new(initial_lsn),
            emitted_lsn: std::sync::atomic::AtomicU64::new(0),
            partition_roots: std::sync::Mutex::new(HashMap::new()),
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
        })
    }

    /// The partition roots of `oids`, from the cache or, for oids not yet
    /// seen, through one control connection opened at most once per cycle.
    async fn resolve_partition_roots(
        &self,
        oids: &[u32],
        control: &mut Option<sqlx::PgConnection>,
    ) -> Result<HashMap<u32, String>, FaucetError> {
        let (mut known, missing) = {
            let cache = self.partition_roots.lock().map_err(|_| {
                FaucetError::Source("postgres-cdc: partition cache poisoned".into())
            })?;
            cached_roots(&cache, oids)
        };
        if missing.is_empty() {
            return Ok(known);
        }
        let conn = match control {
            Some(conn) => conn,
            None => control.insert(
                replication::control_connection(&self.config.connection_url, &self.config.tls)
                    .await?,
            ),
        };
        let found = replication::partition_roots_on(conn, &missing).await?;
        if let Ok(mut cache) = self.partition_roots.lock() {
            for oid in &missing {
                cache.insert(*oid, found.get(oid).cloned());
            }
        }
        known.extend(found);
        Ok(known)
    }

    /// Drop this source's replication slot on the server, freeing the WAL it
    /// pins. A no-op if the slot doesn't exist; errors if the slot is still
    /// active (in use by a live replication connection). Call this when
    /// decommissioning a `permanent` slot so it doesn't leak WAL (#78/#12).
    pub async fn drop_slot(&self) -> Result<(), FaucetError> {
        self.calls
            .call_once(
                "slot",
                replication::drop_slot(
                    &self.config.connection_url,
                    &self.config.slot_name,
                    &self.config.tls,
                ),
            )
            .await
    }
}

#[async_trait]
impl Source for PostgresCdcSource {
    fn set_call_context(&self, ctx: faucet_core::CallContext) {
        self.calls.install(ctx);
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    async fn fetch_with_context(
        &self,
        ctx: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let (records, _bookmark) = self.fetch_with_context_incremental(ctx).await?;
        Ok(records)
    }

    /// Drain the replication stream into a single `Vec<Value>` plus the
    /// bookmark of the most recent COMMIT.
    ///
    /// Implemented by collecting [`Source::stream_pages`] with the
    /// `batch_size = 0` sentinel — that sentinel coalesces every transaction
    /// in the run window into a single trailing page, which exactly matches
    /// the historical `fetch_with_context_incremental` contract (one
    /// aggregated buffer, one max-LSN bookmark). The streaming pipeline
    /// (`Pipeline::run` / `run_stream`) drives `stream_pages` directly with
    /// the per-source `batch_size` config field instead so it gets
    /// per-transaction durability.
    async fn fetch_with_context_incremental(
        &self,
        ctx: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        use futures::StreamExt;
        let mut pages = self.stream_pages_with_batch_size(ctx, 0);
        let mut all: Vec<Value> = Vec::new();
        let mut bookmark: Option<Value> = None;
        while let Some(page) = pages.next().await {
            let page = page?;
            all.extend(page.records);
            if page.bookmark.is_some() {
                bookmark = page.bookmark;
            }
        }
        Ok((all, bookmark))
    }

    /// Transaction-safe streaming.
    ///
    /// Committed transactions are coalesced into [`StreamPage`]s of up to
    /// `batch_size` records (or `status_update_interval`), each with
    /// `bookmark = Some(end_lsn)` of its last transaction. Because the
    /// pipeline flushes the sink and persists the bookmark on every page
    /// that carries one, a mid-stream crash recovers from the last fully-
    /// committed transaction with no partial-transaction leakage.
    ///
    /// **Atomic transactions.** A transaction is never split across pages.
    /// If a single transaction's record count exceeds
    /// [`PostgresCdcSourceConfig::batch_size`] it is still emitted as one
    /// page; `batch_size` is advisory.
    ///
    /// **`batch_size = 0`** is the "no batching" sentinel: every committed
    /// transaction during the run window is accumulated into a single
    /// trailing page with the last transaction's `end_lsn`. Only useful for
    /// tests / initial snapshot runs.
    ///
    /// The trait-level `batch_size` argument is intentionally ignored in
    /// favour of the config field (matches the convention used by the
    /// query-mode postgres source and the rest source).
    fn stream_pages<'a>(
        &'a self,
        ctx: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        self.stream_pages_with_batch_size(ctx, self.config.batch_size)
    }

    fn config_schema(&self) -> Value {
        let schema = schemars::schema_for!(PostgresCdcSourceConfig);
        serde_json::to_value(&schema).unwrap_or(Value::Null)
    }

    fn state_key(&self) -> Option<String> {
        Some(self.state_key_value.clone())
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        let parsed = Bookmark::from_value(bookmark)?;
        // Update confirmed_lsn so the next initial status update (in the next
        // fetch cycle) advertises the correct position.
        *self.confirmed_lsn.lock().await = parsed.as_u64()?;
        *self.pending_bookmark.lock().await = Some(parsed);
        Ok(())
    }

    async fn capture_resume_position(&self) -> Result<Option<Value>, FaucetError> {
        // A temporary slot is dropped when the capture connection closes, so it
        // cannot retain WAL across the snapshot — require a permanent slot.
        if matches!(self.config.slot_type, crate::config::SlotType::Temporary) {
            return Err(FaucetError::Config(
                "postgres-cdc: replication snapshot handoff requires a permanent slot \
                 (slot_type: permanent) so WAL is retained across the snapshot — a \
                 temporary slot is dropped when the capture connection closes"
                    .into(),
            ));
        }
        let lsn = self
            .calls
            .call_once(
                "slot",
                replication::ensure_slot_and_current_lsn(
                    &self.config.connection_url,
                    &self.config.slot_name,
                    self.config.create_slot_if_missing,
                    self.config.slot_type,
                    &self.config.tls,
                ),
            )
            .await?;
        Ok(Some(crate::state::Bookmark::from_u64(lsn).to_value()?))
    }

    async fn lag(&self) -> Result<Option<faucet_core::SourceLag>, FaucetError> {
        let local = (*self.confirmed_lsn.lock().await)
            .max(self.emitted_lsn.load(std::sync::atomic::Ordering::Relaxed));
        let positions = self
            .calls
            .call_once(
                "query",
                replication::slot_positions(
                    &self.config.connection_url,
                    &self.config.slot_name,
                    &self.config.tls,
                ),
            )
            .await?;
        Ok(positions.map(|(current, confirmed)| {
            faucet_core::SourceLag::bytes(slot_lag_bytes(current, confirmed, local))
        }))
    }

    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .reports_lag(true)
            .table_routing(true)
            .read_side_effects(true)
            .build()
    }

    fn supports_exactly_once(&self) -> bool {
        // Durable monotonic LSN + deterministic replay from it + per-transaction
        // (per-page) bookmarks persisted only after the sink confirms — the
        // requirements for exactly-once delivery.
        true
    }

    fn connector_name(&self) -> &'static str {
        "postgres-cdc"
    }

    fn record_table(&self, record: &Value) -> Option<String> {
        schema_table(record)
    }

    fn position_le(&self, a: &Value, b: &Value) -> Option<bool> {
        let lsn = |v: &Value| Bookmark::from_value(v.clone()).ok()?.as_u64().ok();
        Some(lsn(a)? <= lsn(b)?)
    }

    fn record_covered(&self, record: &Value, position: &Value) -> Option<bool> {
        // A position is a commit's end_lsn: every later commit record sits at or past it.
        let commit = parse_lsn(record.get("lsn")?.as_str()?).ok()?;
        let position = Bookmark::from_value(position.clone()).ok()?.as_u64().ok()?;
        Some(commit < position)
    }

    fn dataset_uri(&self) -> String {
        publication_uri(&self.config.connection_url, &self.config.publication_name)
    }

    /// Preflight probe that does **not** start replication.
    ///
    /// The default [`Source::check`] would call `stream_pages`, which opens the
    /// replication stream and consumes/holds WAL (a side effect that pins server
    /// resources) — unacceptable as a preflight. Instead we open a *normal*
    /// (non-replication) SQL connection — the same connection style
    /// `ensure_slot` uses — and inspect the slot catalog without touching the
    /// replication protocol:
    ///
    /// - connection fails → `auth` probe `Fail` (could not connect / authenticate),
    /// - connected but the slot row is absent → `slot` probe `Skip`
    ///   (faucet can create it on the first run),
    /// - slot present → `slot` probe `Pass`.
    ///
    /// The whole call is bounded by `ctx.timeout`.
    async fn check(
        &self,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};
        use sqlx::ConnectOptions as _;
        use sqlx::postgres::{PgConnectOptions, PgConnection};

        let start = std::time::Instant::now();

        // A bad connection URL is a config error, not an unreachable server.
        let opts: PgConnectOptions =
            match crate::replication::control_options(&self.config.connection_url) {
                // The probe authenticates under the same TLS policy as every other
                // connection, never sqlx's downgradable default (#789 SQL-87).
                Ok(o) => crate::replication::apply_cdc_tls(o, &self.config.tls),
                Err(e) => {
                    return Ok(CheckReport::single(Probe::fail_hint(
                        "auth",
                        start.elapsed(),
                        format!("invalid connection URL: {e}"),
                        "connection_url must be a valid postgres:// URL",
                    )));
                }
            };

        // Bound the whole connect+query under ctx.timeout so an unreachable
        // host doesn't hang the probe.
        let probe = async {
            let mut conn: PgConnection = opts.connect().await.map_err(|e| {
                Probe::fail_hint(
                    "auth",
                    start.elapsed(),
                    format!("could not connect: {e}"),
                    "verify the host is reachable and credentials are valid",
                )
            })?;

            let version = match sqlx::query_scalar::<_, String>(
                "SELECT current_setting('server_version_num')",
            )
            .fetch_one(&mut conn)
            .await
            {
                Ok(v) => server_version_probe(&v, start.elapsed()),
                Err(e) => Probe::fail(
                    "server_version",
                    start.elapsed(),
                    format!("could not read server_version_num: {e}"),
                ),
            };

            let row: Option<(String,)> = sqlx::query_as(
                "SELECT slot_name::text FROM pg_replication_slots WHERE slot_name = $1",
            )
            .bind(&self.config.slot_name)
            .fetch_optional(&mut conn)
            .await
            .map_err(|e| {
                Probe::fail(
                    "slot",
                    start.elapsed(),
                    format!("could not query pg_replication_slots: {e}"),
                )
            })?;

            Ok::<Vec<Probe>, Probe>(vec![
                version,
                match row {
                    Some(_) => Probe::pass("slot", start.elapsed()),
                    None => Probe::skip(
                        "slot",
                        format!(
                            "replication slot {} does not exist yet (faucet run can create it)",
                            self.config.slot_name
                        ),
                    ),
                },
            ])
        };

        let probes = match tokio::time::timeout(ctx.timeout, probe).await {
            Ok(Ok(p)) => p,
            Ok(Err(p)) => vec![p],
            Err(_elapsed) => vec![Probe::fail_hint(
                "auth",
                start.elapsed(),
                "connection timed out",
                "the database did not respond within the check timeout",
            )],
        };
        Ok(CheckReport { probes })
    }
}

/// Oldest server the replication protocol works against: `START_REPLICATION`
/// passes the pgoutput `messages` option, which PostgreSQL 13 rejects (SQL-153).
const MIN_SERVER_VERSION_NUM: i64 = 140_000;

/// The `server_version` doctor probe for a `server_version_num` value.
fn server_version_probe(
    version_num: &str,
    elapsed: std::time::Duration,
) -> faucet_core::check::Probe {
    use faucet_core::check::Probe;
    match version_num.trim().parse::<i64>() {
        Ok(n) if n >= MIN_SERVER_VERSION_NUM => Probe::pass("server_version", elapsed),
        Ok(n) => Probe::fail_hint(
            "server_version",
            elapsed,
            format!("PostgreSQL server_version_num {n} is older than 14"),
            "postgres-cdc needs PostgreSQL 14 or newer (pgoutput `messages` option)",
        ),
        Err(_) => Probe::fail(
            "server_version",
            elapsed,
            format!("unreadable server_version_num `{version_num}`"),
        ),
    }
}

impl PostgresCdcSource {
    /// Shared streaming implementation used by both `stream_pages` (per-
    /// transaction page emission when `batch_size > 0`) and the legacy
    /// `fetch_with_context_incremental` (single-page aggregation when
    /// `batch_size == 0`).
    ///
    /// The slot lifecycle (`connect` → `ensure_slot` → `start_replication`)
    /// and Standby Status Update bootstrap are identical to the pre-Plan-15
    /// behaviour. The only difference is when records cross the page
    /// boundary: on every COMMIT (`batch_size > 0`) or once at the end of
    /// the run window (`batch_size == 0`).
    fn stream_pages_with_batch_size<'a>(
        &'a self,
        _ctx: &'a HashMap<String, Value>,
        batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let max_messages = self.config.max_messages.unwrap_or(usize::MAX);
        let idle_timeout = self.config.idle_timeout;
        let max_cycle = self.config.max_cycle_duration;
        let per_transaction = batch_size != 0;

        Box::pin(async_stream::try_stream! {
            // 1. Resolve start_lsn for THIS fetch cycle.
            let pending = {
                let mut g = self.pending_bookmark.lock().await;
                g.take()
            };
            let start_lsn = if let Some(b) = pending.as_ref() {
                let lsn = b.as_u64()?;
                *self.confirmed_lsn.lock().await = lsn;
                Some(lsn)
            } else {
                self.config
                    .start_lsn
                    .as_deref()
                    .map(parse_lsn)
                    .transpose()?
            };

            // 2. Open replication connection + ensure slot + START_REPLICATION.
            let params = ReplicationParams {
                connection_url: &self.config.connection_url,
                slot_name: &self.config.slot_name,
                publication_name: &self.config.publication_name,
                proto_version: self.config.proto_version,
                create_slot_if_missing: self.config.create_slot_if_missing,
                start_lsn,
                status_update_interval: self.config.status_update_interval,
                tcp_keepalive: self.config.tcp_keepalive,
                slot_type: self.config.slot_type,
                tls: &self.config.tls,
                max_buffered_events: self.config.max_buffered_events,
                max_buffered_bytes: self.config.max_buffered_bytes,
            };
            let calls = self.calls.get();
            // Only a run that resumes from a durable bookmark treats a missing
            // or advanced slot as a mismatch (R32); a `start_lsn` override or a
            // first run has no bookmark to protect.
            let resume_policy = pending.as_ref().map(|_| self.config.on_slot_mismatch);
            let client = calls.call_once("connect", replication::connect(&params)).await?;
            calls
                .call_once(
                    "slot",
                    replication::ensure_slot_resuming(
                        &client,
                        &self.config.connection_url,
                        &self.config.slot_name,
                        self.config.create_slot_if_missing,
                        self.config.slot_type,
                        &self.config.tls,
                        resume_policy,
                    ),
                )
                .await?;

            // Advance the slot's confirmed_flush_lsn to the durable resume
            // point BEFORE opening the stream. For a logical slot,
            // START_REPLICATION resumes decoding from confirmed_flush_lsn (the
            // client-supplied start LSN does not skip already-committed
            // transactions), so this is the only way to skip changes we have
            // already consumed and durably persisted. `start_lsn` is set only
            // from a durable bookmark (apply_start_bookmark) or the start_lsn
            // config override; when it is `None` (no durable resume point) we
            // do NOT advance, so an interrupted run with no persisted bookmark
            // redelivers rather than loses data (#78/#1).
            if let Some(lsn) = start_lsn {
                // Both the slot advance and START_REPLICATION require the slot
                // to be inactive; on a rapid re-run the prior connection may not
                // have released it yet ("slot is active"). Retry with bounded
                // backoff instead of failing the whole run (#146 M12).
                replication::retry_on_slot_active_in(&calls, "slot", self.config.slot_acquire_retries, || {
                    replication::advance_slot_resuming(
                        &self.config.connection_url,
                        &self.config.slot_name,
                        lsn,
                        &self.config.tls,
                        resume_policy,
                    )
                })
                .await?;
            }

            let mut duplex = replication::retry_on_slot_active_in(
                &calls,
                "start",
                self.config.slot_acquire_retries,
                || async {
                    replication::ensure_slot_inactive(
                        &self.config.connection_url,
                        &self.config.slot_name,
                        &self.config.tls,
                    )
                    .await?;
                    replication::start_replication(&client, &params).await
                },
            )
            .await?;

            // Send an initial Standby Status Update advertising the same
            // durable position so the server's bookkeeping is consistent.
            let initial_confirmed = *self.confirmed_lsn.lock().await;
            send_status_update(&mut duplex, initial_confirmed, false).await?;

            // 4. Drain the replication stream until idle_timeout, ctrl_c, or
            //    max_messages. With `batch_size > 0` committed transactions
            //    are coalesced into pages carrying `bookmark = Some(end_lsn)`;
            //    `batch_size == 0` emits a single trailing page.
            let mut registry = RelationRegistry::new();
            let mut control: Option<sqlx::PgConnection> = None;
            let money_fraction_digits = calls
                .call_once(
                    "query",
                    replication::money_fraction_digits(
                        &self.config.connection_url,
                        &self.config.tls,
                    ),
                )
                .await?;
            let mut state = TxnState {
                max_staged_records: self.config.max_staged_records,
                money_fraction_digits: Some(money_fraction_digits),
                ..TxnState::default()
            };
            let mut agg_records: Vec<Value> = Vec::new();
            let mut total_records: usize = 0;
            let mut last_message_at = Instant::now();
            let cycle_started = Instant::now();
            // Committed transactions waiting to go out as one page (#789
            // SQL-118): pages are cut at `batch_size` records — never inside a
            // transaction — or after `status_update_interval`, so a stream of
            // small (or empty) commits costs one flush + state put per page,
            // not per commit.
            let mut batch = CommitBatch::default();
            let flush_after = self.config.status_update_interval;
            let mut ctrl_c = Box::pin(futures::FutureExt::fuse(tokio::signal::ctrl_c()));
            // The newest position a bookmark of this cycle has claimed (or the
            // durable start). A keepalive past it while no transaction is open
            // becomes a bookmark-only page, so a slot whose published tables
            // are idle still advances past WAL the publication does not cover.
            let mut claimed = start_lsn.unwrap_or(0);
            let mut idle_lsn: Option<u64> = None;

            loop {
                // The run's deadline and cancel token end the stream with an
                // error (#880); the pipeline has already stopped reading.
                if calls
                    .deadline()
                    .is_some_and(|d| tokio::time::Instant::now() >= d)
                {
                    Err(FaucetError::Timeout {
                        operation: "postgres-cdc replication stream (deadline)".into(),
                        after: Duration::ZERO,
                    })?;
                }
                let idle_deadline = last_message_at + idle_timeout;
                // The cycle bound wakes a quiet read too, but only outside a
                // transaction (inside one it is re-evaluated by the next event,
                // and a zero budget would spin) (R396).
                let cycle_deadline = (!max_cycle.is_zero() && !state.in_txn)
                    .then(|| cycle_started + max_cycle);
                let deadline = next_wake(idle_deadline, batch.deadline(flush_after), cycle_deadline);
                let budget = deadline
                    .checked_duration_since(Instant::now())
                    .unwrap_or(Duration::ZERO);

                // Tracks per-iteration outcomes that we cannot propagate
                // directly from inside `tokio::select!` arms while remaining
                // inside `try_stream!`.
                let mut stop = false;
                let mut just_committed: Option<(u64, Vec<Value>)> = None;
                let mut fatal: Option<FaucetError> = None;
                let mut unexpected_end = false;
                tokio::select! {
                    biased;
                    _ = &mut ctrl_c => {
                        tracing::info!("postgres-cdc: ctrl_c received, stopping cleanly");
                        stop = true;
                    }
                    _ = async {
                        match calls.cancel() {
                            Some(token) => token.cancelled().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        fatal = Some(FaucetError::Cancelled {
                            operation: "postgres-cdc replication stream".into(),
                        });
                    }
                    ev = recv_item(&mut duplex) => {
                        match ev {
                            Ok(Some(StreamItem::KeepAlive { wal_end })) => {
                                // Not activity: idle_timeout keeps counting.
                                if let Some(lsn) = quiet_position(wal_end, state.in_txn, claimed.max(batch.lsn.unwrap_or(0))) {
                                    idle_lsn = Some(lsn);
                                    if per_transaction {
                                        batch.push(lsn, Vec::new());
                                    }
                                }
                            }
                            Ok(Some(StreamItem::Event(event))) => {
                                // Reset on any server activity, not just committed
                                // output, so idle_timeout never fires mid-transaction
                                // while WAL is still flowing.
                                last_message_at = Instant::now();
                                let was_in_txn = state.in_txn;
                                let pre_commit_count = state.last_committed;
                                let mut committed_records: Vec<Value> = Vec::new();
                                if let Err(e) = handle_event(
                                    event,
                                    &mut registry,
                                    &mut state,
                                    &mut committed_records,
                                ) {
                                    fatal = Some(e);
                                } else if was_in_txn
                                    && !state.in_txn
                                    && state.last_committed != pre_commit_count
                                {
                                    // A COMMIT was just processed and
                                    // `committed_records` holds the drained
                                    // staged records.
                                    let lsn = state.last_committed
                                        .expect("last_committed set on commit");
                                    total_records += committed_records.len();
                                    just_committed = Some((lsn, committed_records));
                                }
                            }
                            Ok(None) => {
                                unexpected_end = true;
                            }
                            Err(e) => {
                                fatal = Some(e);
                            }
                        }
                    }
                    waited = calls.wait(budget) => {
                        match waited {
                            Ok(()) if Instant::now() < idle_deadline => {}
                            Ok(()) => {
                                tracing::debug!(
                                    "postgres-cdc: idle_timeout reached, stopping"
                                );
                                stop = true;
                            }
                            Err(e) => fatal = Some(e),
                        }
                    }
                }

                if let Some(e) = fatal {
                    Err(e)?;
                }
                let unresolved = registry.take_unresolved();
                if !unresolved.is_empty() {
                    let roots = calls
                        .call_once("query", self.resolve_partition_roots(&unresolved, &mut control))
                        .await?;
                    registry.set_roots(&unresolved, roots);
                }
                if unexpected_end {
                    Err(FaucetError::Source(
                        "postgres-cdc: replication stream ended unexpectedly".into(),
                    ))?;
                }
                if let Some((lsn, drained)) = just_committed {
                    // NOTE: we deliberately do NOT advance `confirmed_lsn` here.
                    // `confirmed_lsn` is the position advertised to Postgres as
                    // `confirmed_flush_lsn` (which lets the server recycle WAL),
                    // and it must only ever reflect data the consumer has
                    // *durably* persisted. The only durable signal is the
                    // bookmark the pipeline persists after the sink flush, which
                    // arrives back via `apply_start_bookmark` at the start of the
                    // next run. Advancing here at commit-decode time would tell
                    // Postgres to discard WAL for changes that were never written
                    // downstream — a crash in that window loses data (#78/#1).
                    if per_transaction {
                        batch.push(lsn, drained);
                    } else {
                        agg_records.extend(drained);
                    }
                    if total_records >= max_messages {
                        stop = true;
                    }
                }
                // End the cycle at a transaction boundary once it has run for
                // max_cycle_duration, so the next cycle advances the slot from
                // the bookmark this one persisted (#789 SQL-08).
                if cycle_ended(max_cycle, cycle_started.elapsed(), state.in_txn) {
                    tracing::debug!("postgres-cdc: max_cycle_duration reached, stopping");
                    stop = true;
                }

                if per_transaction
                    && (stop || batch.is_due(batch_size, flush_after))
                    && let Some((records, lsn)) = batch.take()
                {
                    self.emitted_lsn
                        .fetch_max(lsn, std::sync::atomic::Ordering::Relaxed);
                    claimed = claimed.max(lsn);
                    let bookmark = Some(Bookmark::from_u64(lsn).to_value()?);
                    yield StreamPage { records, bookmark };
                }

                if stop {
                    break;
                }
            }

            // 5. In aggregated mode emit the single trailing page (carrying
            //    the max LSN seen). In per-transaction mode the trailing
            //    `state.staged` is an *uncommitted* partial transaction and
            //    must be dropped — Postgres will redeliver after the next
            //    START_REPLICATION.
            if !per_transaction
                && let Some(lsn) = state.last_committed.max(idle_lsn)
            {
                self.emitted_lsn
                    .fetch_max(lsn, std::sync::atomic::Ordering::Relaxed);
                let bookmark = Some(Bookmark::from_u64(lsn).to_value()?);
                yield StreamPage {
                    records: agg_records,
                    bookmark,
                };
            }

            tracing::info!(
                records = total_records,
                batch_size,
                "postgres-cdc: stream complete",
            );
        })
    }
}

/// The position a keepalive lets a bookmark claim: its `wal_end` when no
/// transaction is open on our side and it is past everything claimed so far.
/// Every transaction committed below a keepalive's position has already been
/// sent, so a bookmark there skips nothing on resume. Pure.
fn quiet_position(wal_end: u64, in_txn: bool, claimed: u64) -> Option<u64> {
    (!in_txn && wal_end > claimed).then_some(wal_end)
}

/// Committed transactions collected into the next page.
#[derive(Default)]
struct CommitBatch {
    records: Vec<Value>,
    lsn: Option<u64>,
    since: Option<Instant>,
}

impl CommitBatch {
    /// Add one committed transaction (possibly empty — its LSN still moves
    /// the bookmark).
    fn push(&mut self, lsn: u64, records: Vec<Value>) {
        self.records.extend(records);
        self.lsn = Some(self.lsn.map_or(lsn, |l| l.max(lsn)));
        self.since.get_or_insert_with(Instant::now);
    }

    /// When the batch must go out by, if it holds anything.
    fn deadline(&self, flush_after: Duration) -> Option<Instant> {
        self.since.map(|t| t + flush_after)
    }

    /// Full (`batch_size` records, `0` = cut at every commit) or old enough.
    fn is_due(&self, batch_size: usize, flush_after: Duration) -> bool {
        self.lsn.is_some()
            && (batch_size == 0
                || self.records.len() >= batch_size
                || self.since.is_some_and(|t| t.elapsed() >= flush_after))
    }

    /// The batch's records and commit LSN, emptying it.
    fn take(&mut self) -> Option<(Vec<Value>, u64)> {
        let lsn = self.lsn.take()?;
        self.since = None;
        Some((std::mem::take(&mut self.records), lsn))
    }
}

/// One decoded tuple, split into its values and the names of any unchanged
/// (large/TOAST) columns whose value the server didn't re-send.
struct TupleRow {
    values: Map<String, Value>,
    unchanged_toast: Vec<String>,
}

/// In-flight transaction state while draining the replication stream.
#[derive(Default)]
struct TxnState {
    /// Records produced inside the current BEGIN..COMMIT, buffered until
    /// COMMIT is seen so partial transactions never leak into the output.
    /// On COMMIT, `handle_event` drains this into the caller-supplied
    /// `out: &mut Vec<Value>`.
    staged: Vec<Value>,
    /// commit_lsn of the most recently fully-applied transaction.
    last_committed: Option<u64>,
    /// commit_ts (Postgres epoch micros) of the in-progress transaction,
    /// set by BEGIN.
    in_progress_ts: i64,
    /// commit_lsn announced by the in-progress BEGIN (== final_lsn).
    in_progress_lsn: u64,
    /// Whether we are currently inside a BEGIN..COMMIT pair.
    in_txn: bool,
    /// Optional cap on `staged.len()` for a single transaction. `None` means
    /// unbounded. Exceeding it aborts the run with a typed error instead of
    /// risking an OOM-kill on a huge bulk transaction (see
    /// [`PostgresCdcSourceConfig::max_staged_records`]).
    max_staged_records: Option<usize>,
    /// Fractional digits of the server's `money` rendering; `None` infers
    /// the decimal separator from each value.
    money_fraction_digits: Option<u32>,
}

impl TxnState {
    /// Stage one decoded change record, enforcing
    /// [`max_staged_records`](Self::max_staged_records).
    fn push_staged(&mut self, record: Value) -> Result<(), FaucetError> {
        if let Some(max) = self.max_staged_records
            && self.staged.len() >= max
        {
            return Err(FaucetError::Source(format!(
                "postgres-cdc: in-progress transaction exceeded max_staged_records ({max}); \
                 aborting to avoid unbounded memory growth. Raise max_staged_records or \
                 reduce the size of the source transaction."
            )));
        }
        self.staged.push(record);
        Ok(())
    }
}

fn handle_event(
    event: ReplicationEvent,
    registry: &mut RelationRegistry,
    state: &mut TxnState,
    out: &mut Vec<Value>,
) -> Result<(), FaucetError> {
    match event {
        ReplicationEvent::Begin {
            final_lsn,
            commit_time_micros,
            xid: _,
        } => {
            if state.in_txn {
                // A second BEGIN without an intervening COMMIT is a protocol
                // desync: silently discarding the staged records would drop
                // committed-but-unemitted changes. Fail fast so the run
                // restarts cleanly from the durable bookmark (#78/#46).
                return Err(FaucetError::Source(format!(
                    "postgres-cdc: BEGIN received while a previous transaction was still \
                     in progress ({} records staged) — replication stream desync",
                    state.staged.len()
                )));
            }
            state.in_txn = true;
            state.in_progress_lsn = final_lsn.as_u64();
            state.in_progress_ts = commit_time_micros;
            state.staged.clear();
        }
        ReplicationEvent::Commit {
            lsn: _,
            commit_time_micros: _,
            end_lsn,
        } => {
            if !state.in_txn {
                return Err(FaucetError::Source(
                    "postgres-cdc: COMMIT without BEGIN".into(),
                ));
            }
            // Drain staged records into the caller-supplied output buffer.
            // The caller is responsible for emitting a StreamPage with these
            // records and the bookmark.
            //
            // The bookmark is the commit's `end_lsn` — the WAL position
            // immediately AFTER the commit record — not the commit_lsn. To
            // resume *past* a consumed transaction the slot's
            // confirmed_flush_lsn must be set to a position beyond the commit
            // record; advancing only to commit_lsn leaves the commit record
            // unconfirmed and Postgres redelivers the whole transaction
            // (#78/#1). `end_lsn` is the position a standby reports as flushed.
            //
            // The exactly-once-across-resume boundary (a transaction whose
            // commit lands exactly at the persisted bookmark is delivered once,
            // not skipped or duplicated) is exercised by the Docker integration
            // tests `resume_from_bookmark_skips_already_consumed` and
            // `lsn_not_advanced_without_durable_bookmark_redelivers` (#78 LOW).
            out.append(&mut state.staged);
            state.last_committed = Some(end_lsn.as_u64());
            state.in_txn = false;
        }
        ReplicationEvent::XLogData { data, .. } => {
            let msg = decode_message(&data)?;
            handle_pgoutput(msg, registry, state)?;
        }
        ReplicationEvent::Message { .. } => {
            // pg_logical_emit_message — a user-emitted logical message, never a
            // table change. Intentionally ignored by this row-oriented source.
        }
        // KeepAlive and StoppedAt are filtered inside recv(). Any other variant
        // is one this decoder doesn't understand — it may carry table data, so
        // dropping it silently risks data loss. Fail fast instead (#78/#46).
        other => {
            return Err(FaucetError::Source(format!(
                "postgres-cdc: unhandled ReplicationEvent variant {other:?} — refusing to \
                 continue rather than risk silently dropping change data"
            )));
        }
    }
    Ok(())
}

fn handle_pgoutput(
    msg: Message,
    registry: &mut RelationRegistry,
    state: &mut TxnState,
) -> Result<(), FaucetError> {
    match msg {
        Message::Relation(r) => registry.insert(r),
        Message::Origin | Message::Type => {} // ignored
        Message::Insert(i) => stage_insert(state, registry, i)?,
        Message::Update(u) => stage_update(state, registry, u)?,
        Message::Delete(d) => stage_delete(state, registry, d)?,
        Message::Truncate(t) => stage_truncate(state, registry, t)?,
        // Begin/Commit pgoutput messages should never arrive here — the
        // pgwire-replication library decodes them into structured
        // ReplicationEvent::Begin / Commit variants, handled in handle_event.
        // If we see one, log a warning and ignore.
        Message::Begin(_) | Message::Commit(_) => {
            tracing::warn!(
                "postgres-cdc: pgoutput Begin/Commit reached pgoutput decoder; \
                 pgwire-replication should have intercepted it"
            );
        }
    }
    Ok(())
}

fn stage_insert(
    state: &mut TxnState,
    registry: &RelationRegistry,
    i: Insert,
) -> Result<(), FaucetError> {
    let rel = registry.get(i.relation_oid)?;
    let after = tuple_to_object(rel, i.new, state.money_fraction_digits)?;
    let r = record(
        rel,
        registry.root(rel.oid),
        "insert",
        state,
        None,
        Some(after),
    );
    state.push_staged(r)
}

fn stage_update(
    state: &mut TxnState,
    registry: &RelationRegistry,
    u: Update,
) -> Result<(), FaucetError> {
    let rel = registry.get(u.relation_oid)?;
    let before = match u.old {
        Some(t) => Some(tuple_to_object(rel, t, state.money_fraction_digits)?),
        None => None,
    };
    let after = tuple_to_object(rel, u.new, state.money_fraction_digits)?;
    let r = record(
        rel,
        registry.root(rel.oid),
        "update",
        state,
        before,
        Some(after),
    );
    state.push_staged(r)
}

fn stage_delete(
    state: &mut TxnState,
    registry: &RelationRegistry,
    d: Delete,
) -> Result<(), FaucetError> {
    let rel = registry.get(d.relation_oid)?;
    let before = Some(tuple_to_object(rel, d.old, state.money_fraction_digits)?);
    let r = record(rel, registry.root(rel.oid), "delete", state, before, None);
    state.push_staged(r)
}

fn stage_truncate(
    state: &mut TxnState,
    registry: &RelationRegistry,
    t: Truncate,
) -> Result<(), FaucetError> {
    for oid in &t.relation_oids {
        let rel = registry.get(*oid)?;
        let r = record(rel, registry.root(rel.oid), "truncate", state, None, None);
        state.push_staged(r)?;
    }
    Ok(())
}

fn record(
    rel: &Relation,
    partition_root: Option<&str>,
    op: &str,
    state: &TxnState,
    before: Option<TupleRow>,
    after: Option<TupleRow>,
) -> Value {
    fn to_value(row: TupleRow) -> Value {
        let mut o = row.values;
        if !row.unchanged_toast.is_empty() {
            o.insert(UNCHANGED_TOAST_FIELD.into(), json!(row.unchanged_toast));
        }
        Value::Object(o)
    }
    let mut obj = Map::new();
    obj.insert("op".into(), json!(op));
    obj.insert("schema".into(), json!(rel.namespace));
    obj.insert("table".into(), json!(rel.name));
    if let Some(root) = partition_root {
        obj.insert(PARTITION_ROOT_FIELD.into(), json!(root));
    }
    obj.insert("lsn".into(), json!(format_lsn(state.in_progress_lsn)));
    obj.insert(
        "ts_ms".into(),
        json!(postgres_clock_to_unix_ms(state.in_progress_ts)),
    );
    obj.insert("before".into(), before.map(to_value).unwrap_or(Value::Null));
    obj.insert("after".into(), after.map(to_value).unwrap_or(Value::Null));
    Value::Object(obj)
}

/// Convert a tuple's text cells to a [`TupleRow`].
fn tuple_to_object(
    rel: &Relation,
    tup: TupleData,
    money_fraction_digits: Option<u32>,
) -> Result<TupleRow, FaucetError> {
    if tup.cells.len() != rel.columns.len() {
        return Err(FaucetError::Source(format!(
            "postgres-cdc: tuple has {} cells but relation {}.{} has {} columns",
            tup.cells.len(),
            rel.namespace,
            rel.name,
            rel.columns.len()
        )));
    }
    let mut values = Map::with_capacity(rel.columns.len());
    let mut unchanged_toast = Vec::new();
    for (col, cell) in rel.columns.iter().zip(tup.cells) {
        match cell {
            TupleCell::Null => {
                values.insert(col.name.clone(), Value::Null);
            }
            TupleCell::UnchangedToast => {
                unchanged_toast.push(col.name.clone());
            }
            TupleCell::Text(s) => {
                values.insert(
                    col.name.clone(),
                    text_into_json_with(col.type_oid, s, money_fraction_digits)?,
                );
            }
        }
    }
    Ok(TupleRow {
        values,
        unchanged_toast,
    })
}

/// `schema.table` of a change envelope, the name the `postgres` source's
/// discovery reports for the same table.
fn schema_table(record: &Value) -> Option<String> {
    if let Some(root) = record.get(PARTITION_ROOT_FIELD).and_then(Value::as_str) {
        return Some(root.to_owned());
    }
    let schema = record.get("schema")?.as_str()?;
    let table = record.get("table")?.as_str()?;
    Some(format!("{schema}.{table}"))
}

/// When the read next wakes without an event: the earliest of the idle
/// deadline, the pending page's flush deadline and (outside a transaction) the
/// cycle bound.
fn next_wake(
    idle_deadline: Instant,
    batch_deadline: Option<Instant>,
    cycle_deadline: Option<Instant>,
) -> Instant {
    [Some(idle_deadline), batch_deadline, cycle_deadline]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(idle_deadline)
}

/// Whether a fetch cycle that has run for `elapsed` should end now: only
/// outside a transaction, and never when the bound is `0`.
fn cycle_ended(max_cycle: Duration, elapsed: Duration, in_txn: bool) -> bool {
    !max_cycle.is_zero() && !in_txn && elapsed >= max_cycle
}

/// The lineage identity of a publication: the server/database URL without
/// credentials or connection parameters, plus the publication name.
fn publication_uri(connection_url: &str, publication: &str) -> String {
    const SEGMENT: &percent_encoding::AsciiSet = &percent_encoding::CONTROLS
        .add(b' ')
        .add(b'#')
        .add(b'%')
        .add(b'/')
        .add(b'?');
    match crate::replication::parse_url(connection_url) {
        Ok(c) => format!(
            "postgres://{}:{}/{}?publication={publication}",
            c.host,
            c.port,
            percent_encoding::utf8_percent_encode(&c.dbname, SEGMENT)
        ),
        // The source refuses such a URL when it connects; name it without
        // credentials or connection parameters meanwhile.
        Err(_) => {
            let redacted = faucet_core::redact_uri_credentials(connection_url);
            let base = redacted
                .split(['?', '#'])
                .next()
                .unwrap_or(redacted.as_str())
                .to_string();
            format!("{base}?publication={publication}")
        }
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn cached_roots_query_only_unseen_oids() {
        use super::cached_roots;
        use std::collections::HashMap;
        let cache = HashMap::from([(1, Some("public.parted".to_string())), (2, None)]);
        let (known, missing) = cached_roots(&cache, &[1, 2, 3]);
        assert_eq!(known, HashMap::from([(1, "public.parted".to_string())]));
        assert_eq!(missing, vec![3]);
    }

    #[test]
    fn server_version_probe_requires_postgres_14() {
        use faucet_core::check::ProbeStatus;
        let d = std::time::Duration::ZERO;
        assert!(matches!(
            super::server_version_probe("140000", d).status,
            ProbeStatus::Pass
        ));
        assert!(matches!(
            super::server_version_probe(" 160004", d).status,
            ProbeStatus::Pass
        ));
        let old = super::server_version_probe("130012", d);
        assert!(
            matches!(&old.status, ProbeStatus::Fail { reason } if reason.contains("130012")),
            "{old:?}"
        );
        assert!(matches!(
            super::server_version_probe("x", d).status,
            ProbeStatus::Fail { .. }
        ));
    }

    #[tokio::test]
    async fn routes_by_schema_table_and_orders_by_lsn() {
        let src = PostgresCdcSource::new(
            serde_json::from_value(json!({
                "connection_url": "postgres://u:p@localhost/db",
                "slot_name": "s",
                "publication_name": "p"
            }))
            .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(
            src.record_table(&json!({"schema": "public", "table": "orders"})),
            Some("public.orders".into())
        );
        assert_eq!(src.record_table(&json!({"table": "orders"})), None);
        assert_eq!(
            src.record_table(&json!({
                "schema": "public",
                "table": "parted_eu",
                "partition_root": "public.parted"
            })),
            Some("public.parted".into())
        );
        let a = json!({"last_lsn": "0/16A4F88"});
        let b = json!({"last_lsn": "1/0"});
        assert_eq!(src.position_le(&a, &b), Some(true));
        assert_eq!(src.position_le(&b, &a), Some(false));
        assert_eq!(src.position_le(&a, &a), Some(true));
        assert_eq!(src.position_le(&a, &json!({"last_lsn": "bad"})), None);
        assert_eq!(src.position_min(&[b.clone(), a.clone()]), Some(a));
    }

    #[tokio::test]
    async fn a_record_is_covered_once_its_commit_lies_below_the_position() {
        let src = PostgresCdcSource::new(
            serde_json::from_value(json!({
                "connection_url": "postgres://u:p@localhost/db",
                "slot_name": "s",
                "publication_name": "p"
            }))
            .unwrap(),
        )
        .await
        .unwrap();
        let at = json!({"last_lsn": "0/16A4FB0"});
        let rec = |lsn: &str| json!({"op": "insert", "lsn": lsn});
        assert_eq!(src.record_covered(&rec("0/16A4FA0"), &at), Some(true));
        assert_eq!(
            src.record_covered(&rec("0/16A4FB0"), &at),
            Some(false),
            "a commit starting at the position is the next transaction"
        );
        assert_eq!(src.record_covered(&rec("0/16A5000"), &at), Some(false));
        assert_eq!(src.record_covered(&json!({"op": "insert"}), &at), None);
        assert_eq!(src.record_covered(&rec("bad"), &at), None);
        assert_eq!(
            src.record_covered(&rec("0/1"), &json!({"last_lsn": "bad"})),
            None
        );
    }

    #[test]
    fn slot_lag_bytes_measures_from_the_furthest_known_position() {
        assert_eq!(slot_lag_bytes(1000, Some(400), 0), 600);
        assert_eq!(slot_lag_bytes(1000, Some(400), 900), 100);
        assert_eq!(slot_lag_bytes(1000, None, 250), 750);
        assert_eq!(slot_lag_bytes(1000, Some(1200), 0), 0);
    }

    use super::*;

    #[test]
    fn a_keepalive_claims_its_position_only_outside_a_transaction() {
        assert_eq!(quiet_position(500, false, 100), Some(500));
        assert_eq!(
            quiet_position(500, true, 100),
            None,
            "a transaction is open"
        );
        assert_eq!(quiet_position(100, false, 100), None, "nothing new");
        assert_eq!(quiet_position(90, false, 100), None);
        // A later keepalive never moves a batch's position back.
        let mut b = CommitBatch::default();
        b.push(500, Vec::new());
        b.push(400, Vec::new());
        assert_eq!(b.take().map(|(_, l)| l), Some(500));
    }

    #[test]
    fn commit_batch_cuts_whole_transactions_by_size_or_age() {
        let mut b = CommitBatch::default();
        assert!(!b.is_due(2, Duration::from_secs(60)));
        assert!(b.deadline(Duration::from_secs(1)).is_none());
        b.push(10, vec![serde_json::json!(1)]);
        assert!(!b.is_due(2, Duration::from_secs(60)));
        b.push(11, vec![]);
        assert!(
            !b.is_due(2, Duration::from_secs(60)),
            "an empty commit only moves the bookmark"
        );
        b.push(12, vec![serde_json::json!(2), serde_json::json!(3)]);
        assert!(b.is_due(2, Duration::from_secs(60)));
        assert_eq!(
            b.take(),
            Some((
                vec![
                    serde_json::json!(1),
                    serde_json::json!(2),
                    serde_json::json!(3)
                ],
                12
            ))
        );
        assert_eq!(b.take(), None);
        b.push(13, vec![]);
        assert!(b.deadline(Duration::from_secs(1)).is_some());
        assert!(b.is_due(100, Duration::ZERO), "old enough");
        assert!(b.is_due(0, Duration::from_secs(60)));
    }

    #[test]
    fn a_cycle_ends_at_its_bound_only_outside_a_transaction() {
        let five = Duration::from_secs(5);
        let t0 = Instant::now();
        let idle = t0 + Duration::from_secs(30);
        let cycle = Some(t0 + Duration::from_secs(5));
        // The cycle bound wakes a quiet read before the idle deadline.
        assert_eq!(next_wake(idle, None, cycle), t0 + Duration::from_secs(5));
        // A pending page's flush deadline still wins when it is earlier.
        assert_eq!(
            next_wake(idle, Some(t0 + Duration::from_secs(1)), cycle),
            t0 + Duration::from_secs(1)
        );
        // In a transaction (no cycle deadline) or with a zero bound: idle only.
        assert_eq!(next_wake(idle, None, None), idle);
        assert!(!cycle_ended(five, Duration::from_secs(4), false));
        assert!(cycle_ended(five, Duration::from_secs(5), false));
        assert!(!cycle_ended(five, Duration::from_secs(9), true));
        assert!(!cycle_ended(
            Duration::ZERO,
            Duration::from_secs(999),
            false
        ));
    }
    use crate::pgoutput::messages::{ColumnDesc, ReplicaIdentity};
    use crate::replication::ReplicationEvent;
    use pgwire_replication::Lsn;

    fn rel_users() -> Relation {
        Relation {
            oid: 16384,
            namespace: "public".into(),
            name: "users".into(),
            replica_identity: ReplicaIdentity::Default,
            columns: vec![
                ColumnDesc {
                    flags: 1,
                    name: "id".into(),
                    type_oid: 23,
                    type_modifier: -1,
                },
                ColumnDesc {
                    flags: 0,
                    name: "name".into(),
                    type_oid: 25,
                    type_modifier: -1,
                },
            ],
        }
    }

    fn xlogdata(payload: Vec<u8>) -> ReplicationEvent {
        ReplicationEvent::XLogData {
            wal_start: Lsn::from_u64(0),
            wal_end: Lsn::from_u64(0x16A_4F88),
            server_time_micros: 0,
            data: bytes::Bytes::from(payload),
        }
    }

    fn insert_payload(relation_oid: u32, cells: &[(&str, &str)]) -> Vec<u8> {
        let mut buf: Vec<u8> = Vec::new();
        buf.push(b'I');
        buf.extend_from_slice(&relation_oid.to_be_bytes());
        buf.push(b'N');
        buf.extend_from_slice(&(cells.len() as u16).to_be_bytes());
        for (_, val) in cells {
            text_cell(&mut buf, val);
        }
        buf
    }

    /// 'U' relation 'O' fullold 'N' new — exercises REPLICA IDENTITY FULL.
    fn update_full_payload(
        relation_oid: u32,
        old_cells: &[(&str, &str)],
        new_cells: &[(&str, &str)],
    ) -> Vec<u8> {
        let mut buf: Vec<u8> = Vec::new();
        buf.push(b'U');
        buf.extend_from_slice(&relation_oid.to_be_bytes());
        buf.push(b'O');
        buf.extend_from_slice(&(old_cells.len() as u16).to_be_bytes());
        for (_, val) in old_cells {
            text_cell(&mut buf, val);
        }
        buf.push(b'N');
        buf.extend_from_slice(&(new_cells.len() as u16).to_be_bytes());
        for (_, val) in new_cells {
            text_cell(&mut buf, val);
        }
        buf
    }

    /// 'D' relation 'O' fullold — REPLICA IDENTITY FULL delete.
    fn delete_full_payload(relation_oid: u32, old_cells: &[(&str, &str)]) -> Vec<u8> {
        let mut buf: Vec<u8> = Vec::new();
        buf.push(b'D');
        buf.extend_from_slice(&relation_oid.to_be_bytes());
        buf.push(b'O');
        buf.extend_from_slice(&(old_cells.len() as u16).to_be_bytes());
        for (_, val) in old_cells {
            text_cell(&mut buf, val);
        }
        buf
    }

    /// 'T' flags=0 oids... — truncate without cascade/restart_identity.
    fn truncate_payload(relation_oids: &[u32]) -> Vec<u8> {
        let mut buf: Vec<u8> = Vec::new();
        buf.push(b'T');
        buf.extend_from_slice(&(relation_oids.len() as u32).to_be_bytes());
        buf.push(0u8); // flags
        for oid in relation_oids {
            buf.extend_from_slice(&oid.to_be_bytes());
        }
        buf
    }

    fn text_cell(buf: &mut Vec<u8>, val: &str) {
        buf.push(b't');
        buf.extend_from_slice(&(val.len() as u32).to_be_bytes());
        buf.extend_from_slice(val.as_bytes());
    }

    fn begin_event(final_lsn: u64) -> ReplicationEvent {
        ReplicationEvent::Begin {
            final_lsn: Lsn::from_u64(final_lsn),
            xid: 1,
            commit_time_micros: 0,
        }
    }

    fn commit_event(lsn: u64) -> ReplicationEvent {
        ReplicationEvent::Commit {
            lsn: Lsn::from_u64(lsn),
            end_lsn: Lsn::from_u64(lsn + 0x10),
            commit_time_micros: 0,
        }
    }

    #[test]
    fn a_leaf_partition_change_names_its_root() {
        let mut registry = RelationRegistry::new();
        registry.insert(rel_users());
        let pending = registry.take_unresolved();
        registry.set_roots(
            &pending,
            HashMap::from([(16384, "public.parted".to_string())]),
        );
        let mut state = TxnState::default();
        let mut out = vec![];
        handle_event(begin_event(0x10), &mut registry, &mut state, &mut out).unwrap();
        handle_event(
            xlogdata(insert_payload(16384, &[("id", "1"), ("name", "a")])),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();
        handle_event(commit_event(0x10), &mut registry, &mut state, &mut out).unwrap();
        assert_eq!(out[0]["table"], "users");
        assert_eq!(out[0][PARTITION_ROOT_FIELD], "public.parted");
        assert_eq!(schema_table(&out[0]).as_deref(), Some("public.parted"));
    }

    #[test]
    fn full_transaction_promotes_to_output_on_commit() {
        let mut registry = RelationRegistry::new();
        registry.insert(rel_users());
        let mut state = TxnState::default();
        let mut out = vec![];

        handle_event(begin_event(0x16A_4F88), &mut registry, &mut state, &mut out).unwrap();
        assert!(out.is_empty());

        handle_event(
            xlogdata(insert_payload(16384, &[("id", "1"), ("name", "alice")])),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();
        assert!(out.is_empty(), "records stay staged until COMMIT");

        handle_event(
            commit_event(0x16A_4F88),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();

        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["op"], "insert");
        assert_eq!(out[0]["schema"], "public");
        assert_eq!(out[0]["table"], "users");
        assert_eq!(out[0]["lsn"], "0/16A4F88");
        assert_eq!(out[0]["after"]["id"], 1);
        assert_eq!(out[0]["after"]["name"], "alice");
        assert_eq!(out[0]["before"], Value::Null);

        // The bookmark is the commit's `end_lsn` (the resume position just
        // past the commit record), not the commit_lsn. `commit_event` sets
        // end_lsn = commit_lsn + 0x10. The record's own "lsn" field above is
        // still the commit_lsn (display/identity), which is intentional.
        assert_eq!(state.last_committed, Some(0x16A_4F88 + 0x10));
    }

    #[test]
    fn staging_beyond_max_staged_records_aborts() {
        // Regression for #78/#2: a single transaction that stages more records
        // than `max_staged_records` must abort with a typed error rather than
        // buffering unboundedly (OOM risk).
        let mut registry = RelationRegistry::new();
        registry.insert(rel_users());
        let mut state = TxnState {
            max_staged_records: Some(2),
            ..TxnState::default()
        };
        let mut out = vec![];

        handle_event(begin_event(0x16A_4F88), &mut registry, &mut state, &mut out).unwrap();
        // First two inserts stage fine.
        for id in ["1", "2"] {
            handle_event(
                xlogdata(insert_payload(16384, &[("id", id), ("name", "x")])),
                &mut registry,
                &mut state,
                &mut out,
            )
            .unwrap();
        }
        // The third exceeds the cap and must error.
        let err = handle_event(
            xlogdata(insert_payload(16384, &[("id", "3"), ("name", "x")])),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap_err();
        assert!(
            format!("{err}").contains("max_staged_records"),
            "error must name the cap: {err}"
        );
        assert!(matches!(err, FaucetError::Source(_)));
    }

    #[test]
    fn no_cap_allows_large_transactions() {
        // With max_staged_records = None (default) an arbitrarily large
        // transaction stages without error.
        let mut registry = RelationRegistry::new();
        registry.insert(rel_users());
        let mut state = TxnState::default();
        let mut out = vec![];

        handle_event(begin_event(0x16A_4F88), &mut registry, &mut state, &mut out).unwrap();
        for id in 0..50 {
            handle_event(
                xlogdata(insert_payload(
                    16384,
                    &[("id", &id.to_string()), ("name", "x")],
                )),
                &mut registry,
                &mut state,
                &mut out,
            )
            .unwrap();
        }
        handle_event(
            commit_event(0x16A_4F88),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.len(), 50);
    }

    #[test]
    fn commit_without_begin_errors() {
        let mut registry = RelationRegistry::new();
        let mut state = TxnState::default();
        let mut out = vec![];

        let err = handle_event(
            ReplicationEvent::Commit {
                lsn: Lsn::from_u64(1),
                end_lsn: Lsn::from_u64(2),
                commit_time_micros: 0,
            },
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap_err();
        assert!(format!("{err}").contains("COMMIT without BEGIN"));
    }

    #[test]
    fn double_begin_errors() {
        // Regression for #78/#46: a second BEGIN without an intervening COMMIT
        // is a stream desync and must abort, not silently discard staged rows.
        let mut registry = RelationRegistry::new();
        registry.insert(rel_users());
        let mut state = TxnState::default();
        let mut out = vec![];

        handle_event(begin_event(0x100), &mut registry, &mut state, &mut out).unwrap();
        handle_event(
            xlogdata(insert_payload(16384, &[("id", "1"), ("name", "alice")])),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();

        let err =
            handle_event(begin_event(0x200), &mut registry, &mut state, &mut out).unwrap_err();
        assert!(format!("{err}").contains("desync"), "{err}");
    }

    #[test]
    fn unknown_relation_in_insert_errors() {
        let mut registry = RelationRegistry::new();
        let mut state = TxnState::default();
        let mut out = vec![];

        handle_event(begin_event(1), &mut registry, &mut state, &mut out).unwrap();
        // Insert references relation 99999 which is not in the registry.
        let err = handle_event(
            xlogdata(insert_payload(99999, &[("id", "1"), ("name", "alice")])),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap_err();
        assert!(format!("{err}").contains("99999"));
    }

    #[test]
    fn update_with_replica_identity_full_emits_before_and_after() {
        let mut registry = RelationRegistry::new();
        registry.insert(rel_users());
        let mut state = TxnState::default();
        let mut out = vec![];

        handle_event(begin_event(0x16A_4F88), &mut registry, &mut state, &mut out).unwrap();
        handle_event(
            xlogdata(update_full_payload(
                16384,
                &[("id", "1"), ("name", "alice")],
                &[("id", "1"), ("name", "alice2")],
            )),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();
        handle_event(
            commit_event(0x16A_4F88),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();

        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["op"], "update");
        assert_eq!(out[0]["before"]["id"], 1);
        assert_eq!(out[0]["before"]["name"], "alice");
        assert_eq!(out[0]["after"]["name"], "alice2");
    }

    #[test]
    fn delete_with_replica_identity_full_emits_before_only() {
        let mut registry = RelationRegistry::new();
        registry.insert(rel_users());
        let mut state = TxnState::default();
        let mut out = vec![];

        handle_event(begin_event(0x16A_4F88), &mut registry, &mut state, &mut out).unwrap();
        handle_event(
            xlogdata(delete_full_payload(
                16384,
                &[("id", "1"), ("name", "alice")],
            )),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();
        handle_event(
            commit_event(0x16A_4F88),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();

        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["op"], "delete");
        assert_eq!(out[0]["before"]["id"], 1);
        assert_eq!(out[0]["before"]["name"], "alice");
        assert_eq!(out[0]["after"], Value::Null);
    }

    #[test]
    fn truncate_emits_one_record_per_relation() {
        let mut registry = RelationRegistry::new();
        registry.insert(rel_users());
        // Build a second relation so the truncate-list has two known OIDs.
        let mut second = rel_users();
        second.oid = 16385;
        second.name = "orders".into();
        registry.insert(second);

        let mut state = TxnState::default();
        let mut out = vec![];

        handle_event(begin_event(0x16A_4F88), &mut registry, &mut state, &mut out).unwrap();
        handle_event(
            xlogdata(truncate_payload(&[16384, 16385])),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();
        handle_event(
            commit_event(0x16A_4F88),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();

        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|r| r["op"] == "truncate"));
        let tables: Vec<_> = out.iter().map(|r| r["table"].as_str().unwrap()).collect();
        assert!(tables.contains(&"users"));
        assert!(tables.contains(&"orders"));
    }

    #[test]
    fn unchanged_toast_in_before_surfaces_via_metadata() {
        // Exercise Fix 1: a REPLICA IDENTITY FULL update with an UnchangedToast
        // cell in the old tuple must record the column name in
        // before.__unchanged_toast__.
        let mut registry = RelationRegistry::new();
        registry.insert(rel_users());
        let mut state = TxnState::default();
        let mut out = vec![];

        handle_event(begin_event(0x16A_4F88), &mut registry, &mut state, &mut out).unwrap();
        // Hand-build an UPDATE where the OLD tuple's `name` cell is 'u' (unchanged TOAST).
        let mut buf: Vec<u8> = Vec::new();
        buf.push(b'U');
        buf.extend_from_slice(&16384u32.to_be_bytes());
        buf.push(b'O');
        buf.extend_from_slice(&2u16.to_be_bytes());
        // id = text "1"
        text_cell(&mut buf, "1");
        // name = unchanged TOAST
        buf.push(b'u');
        // New tuple: id=1, name="alice2"
        buf.push(b'N');
        buf.extend_from_slice(&2u16.to_be_bytes());
        text_cell(&mut buf, "1");
        text_cell(&mut buf, "alice2");
        handle_event(xlogdata(buf), &mut registry, &mut state, &mut out).unwrap();
        handle_event(
            commit_event(0x16A_4F88),
            &mut registry,
            &mut state,
            &mut out,
        )
        .unwrap();

        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["before"]["__unchanged_toast__"], json!(["name"]));
        assert!(out[0]["before"].get("name").is_none());
        assert_eq!(out[0]["before"]["id"], 1);
        assert_eq!(out[0]["after"]["name"], "alice2");
    }

    #[test]
    fn unchanged_toast_field_name_is_pinned() {
        // The name is part of the emitted record, so downstream configs (a sink
        // column list, a contract, a drift allowlist) are written against this
        // literal — renaming it is a wire-format change, not a refactor.
        assert_eq!(UNCHANGED_TOAST_FIELD, "__unchanged_toast__");
        // `faucet-core` cannot depend on a connector, so `cdc_unwrap` carries
        // its own copy of this reserved name to strip. If the two ever drift,
        // the marker silently reaches the sink as a real column (#670 L27).
        assert_eq!(
            UNCHANGED_TOAST_FIELD,
            faucet_core::stage::CDC_UNCHANGED_TOAST_FIELD
        );
    }

    #[test]
    fn dataset_uri_strips_credentials() {
        assert_eq!(
            publication_uri("postgres://u:p@h:5432/db", "my_pub"),
            "postgres://h:5432/db?publication=my_pub"
        );
    }

    #[test]
    fn dataset_uri_drops_connection_parameters() {
        assert_eq!(
            publication_uri(
                "postgres://u:p@h/db?sslmode=verify-full&sslrootcert=/ca&password=x",
                "pub"
            ),
            "postgres://h:5432/db?publication=pub"
        );
        assert_eq!(
            publication_uri("postgres://u@h/db?sslmode=require#frag", "pub"),
            "postgres://h:5432/db?publication=pub"
        );
    }

    #[test]
    fn dataset_uri_names_the_effective_database() {
        let a = publication_uri("postgres://u@h/?dbname=a", "p");
        let b = publication_uri("postgres://u@h/?dbname=b", "p");
        assert_eq!(a, "postgres://h:5432/a?publication=p");
        assert_ne!(a, b, "two databases are two datasets");
        assert_eq!(
            publication_uri("postgres://u@h:5432/app", "p"),
            publication_uri("postgres://u@h/app", "p"),
            "the default port names the same dataset"
        );
        assert_eq!(
            publication_uri("postgres://u@h", "p"),
            "postgres://h:5432/postgres?publication=p"
        );
        assert_eq!(
            publication_uri("postgres://u@h/my%20db", "p"),
            "postgres://h:5432/my%20db?publication=p"
        );
        assert_eq!(
            publication_uri("postgres://:p@h/db?sslmode=require", "p"),
            "postgres://h/db?publication=p",
            "an unusable URL still drops credentials and parameters"
        );
    }
}
