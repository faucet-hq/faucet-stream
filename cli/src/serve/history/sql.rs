//! Shared SQL run-history machinery for the Postgres and SQLite backends
//! (Phase 5, #127). Both backends are identical except for the connection setup
//! and the placeholder dialect (`$n` vs `?`), so the schema, prepared-statement
//! text, pure helpers, and the entire `RunHistory` impl live here once and are
//! instantiated for each concrete `sqlx` pool via the `impl_sql_history!` macro.
//!
//! **Portability:** every column is `TEXT` (timestamps are stored as fixed-width
//! RFC3339 with nanosecond precision + `Z`, which sorts lexicographically in
//! chronological order, so keyset pagination and expiry comparisons work without
//! any database date type — and thus without the `sqlx` `chrono` feature). The
//! whole `RunRecord` is serialized into the `body` column (the source of truth on
//! read); the dedicated columns exist only for filtering, ordering, and expiry.
//!
//! **Idempotency** lives in a separate `faucet_serve_idem` table whose `key`
//! primary key is the required unique index (spec §10/§11). The claim is atomic
//! via `INSERT … ON CONFLICT DO NOTHING` plus an optimistic, expiry-guarded
//! takeover `UPDATE`, mirroring the memory backend's shard-locked semantics.

use super::{HistoryError, RunRecord, RunStatus, Transience};
use chrono::{DateTime, Utc};
use std::time::Duration;

/// One `faucet_serve_audit` row (joined with its tenant) as an entry.
pub fn decode_audit_row<R>(
    r: &R,
) -> Result<crate::serve::history::AuditEntry, crate::serve::history::HistoryError>
where
    R: sqlx::Row,
    for<'a> &'a str: sqlx::ColumnIndex<R>,
    for<'a> String: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
    for<'a> Option<String>: sqlx::Decode<'a, R::Database> + sqlx::Type<R::Database>,
{
    let backend = classify_backend_error;
    let ts: String = r.try_get("ts").map_err(backend)?;
    let id: String = r.try_get("id").map_err(backend)?;
    Ok(crate::serve::history::AuditEntry {
        timestamp: parse_stored_ts(&ts, StoredTs::Audit, &id),
        id,
        principal: r.try_get("principal").map_err(backend)?,
        role: r.try_get("role").map_err(backend)?,
        action: r.try_get("action").map_err(backend)?,
        run_id: r.try_get("run_id").map_err(backend)?,
        config_fingerprint: r.try_get("config_fingerprint").map_err(backend)?,
        source_ip: r.try_get("source_ip").map_err(backend)?,
        tenant: r.try_get("tenant").map_err(backend)?,
        target: r.try_get("target").map_err(backend)?,
        detail: r.try_get("detail").map_err(backend)?,
        result: r.try_get("result").map_err(backend)?,
    })
}

/// The `LIKE` pattern matching a run body whose usage record names the
/// dataset `id` (#998). `serde_json` writes the field without spaces.
pub fn dataset_like(id: &str) -> String {
    debug_assert!(crate::serve::history::is_dataset_id(id));
    format!("%\"dataset_id\":\"{id}\"%")
}

/// The `LIKE` pattern (with `ESCAPE '\\'`) matching a run body that holds the
/// JSON string `id`, as an element of `upstream_runs` does (#1184): the id in
/// its JSON form, with `LIKE` wildcards and the escape character escaped.
pub fn upstream_like(id: &str) -> String {
    let json = serde_json::to_string(id).unwrap_or_default();
    let mut out = String::from("%");
    for c in json.chars() {
        if matches!(c, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('%');
    out
}

/// The schema version this binary writes (#789 SERVE-33 / SUPPLY-19), kept
/// in `faucet_serve_schema`. A database stamped with a newer version is
/// refused at startup instead of being written by code that does not know
/// its columns.
pub const SCHEMA_VERSION: u32 = 14;

/// The oldest binary schema version that can still read a database this
/// binary writes, kept as the `min_readable` row of `faucet_serve_schema`.
/// Raised only by a migration an older binary cannot read past (a column
/// rename, a changed body shape) — never by an additive one — so a release
/// can be rolled back onto a database a newer one already migrated.
pub const MIN_READABLE_SCHEMA: u32 = 6;

/// Columns added to a table after it first shipped, with the schema version
/// that added them. `CREATE TABLE IF NOT EXISTS` never alters an existing
/// table, so the connect-time migration adds each missing one with `ALTER TABLE`.
pub const ADDED_COLUMNS: &[(u32, &str, &str)] = &[
    (1, "faucet_serve_runs", "cancel_requested"),
    (2, "faucet_usage", "tenant"),
    (2, "faucet_serve_changes", "tenant"),
    (3, "faucet_serve_audit", "target"),
    (4, "faucet_serve_run_logs", "attrs"),
    (5, "faucet_serve_audit", "detail"),
    (6, "faucet_template_tags", "evidence"),
    (6, "faucet_template_launches", "evidence"),
    (7, "faucet_serve_runs", "pool"),
    (7, "faucet_serve_instance_caps", "pools"),
    (8, "faucet_serve_runs", "submitted_by"),
    (9, "faucet_serve_instance_caps", "capabilities"),
    (10, "faucet_serve_instance_caps", "clock_offset_ms"),
    // The per-claim token and its started marker (#1168 R24-R26), and the
    // idempotency claim's phase (R56). All nullable: an older binary never
    // writes them and a NULL reads as "not claimed by a new binary".
    (11, "faucet_serve_runs", "claim"),
    (11, "faucet_serve_runs", "claim_started"),
    (11, "faucet_serve_shards", "claim"),
    (11, "faucet_serve_shards", "claim_started"),
    (11, "faucet_serve_idem", "phase"),
    // Whether a run's label rows are complete (`'1'`), written in the same
    // transaction as the labels; the startup pass and the periodic repair index
    // every run where it is NULL (#1168, R438/R439). Nullable: a v11 peer never
    // writes it.
    (12, "faucet_serve_runs", "labels_v"),
    // The submission of a queue-depth crossing was confirmed (#1168, CORE-R19).
    (12, "faucet_serve_trigger_edges", "confirmed"),
    // When a run's dataset-update events were decided (#1184): set by every
    // terminal write of a release that records them, including a write with no
    // dataset. A completed run where it is NULL was finalized by an older
    // release, and the upgrade sweep records its events.
    (13, "faucet_serve_runs", "dataset_events_at"),
    // The datasets a shard wrote, as JSON (`[]` when it wrote none): NULL only
    // from a release that does not record them (#1184).
    (13, "faucet_serve_shards", "datasets"),
    // The digest of the request that made an idempotency claim, tagged with the
    // run it was written for (`<run id>:<digest>`), so a replay can be answered
    // before its config is loaded (#1190, SERVE-CORE-L13). Nullable: an older
    // binary never writes it, and its takeover changes the run id, which
    // orphans the tag.
    (14, "faucet_serve_idem", "request_digest"),
    // The receiver host of a completion callback (canonical, as the host
    // limiter compares it), so the claim can leave out a host at its limit
    // (#1194 round 4, R4-4). Nullable: an older binary never writes it and a
    // NULL row is claimed like any other.
    (14, "faucet_serve_completion_callbacks", "host"),
];

/// The columns of a `faucet_serve_log_ship` row, in [`decode_log_ship`] order.
pub const LOG_SHIP_SELECT: &str = "SELECT run_id, total_seq, delivered_seq, delivered_at, \
    dropped, last_error, last_attempt_at, failing_since, owner, lease_expires_at, notified \
    FROM faucet_serve_log_ship";

/// The raw TEXT columns of a `faucet_serve_log_ship` row.
pub struct LogShipColumns {
    pub run_id: String,
    pub total_seq: String,
    pub delivered_seq: Option<String>,
    pub delivered_at: Option<String>,
    pub dropped: Option<String>,
    pub last_error: Option<String>,
    pub last_attempt_at: Option<String>,
    pub failing_since: Option<String>,
    pub owner: Option<String>,
    pub lease_expires_at: Option<String>,
    pub notified: Option<String>,
}

/// Decode a `faucet_serve_log_ship` row.
pub fn decode_log_ship(c: LogShipColumns) -> crate::serve::history::LogShipRow {
    // Damaged: absent, except `failing_since` (epoch keeps the notification).
    let run = c.run_id.clone();
    let ts = |v: Option<String>| {
        v.as_deref()
            .and_then(|raw| parse_stored_ts_opt(raw, StoredTs::LogShip, &run))
    };
    let failing_since = c
        .failing_since
        .as_deref()
        .map(|raw| parse_stored_ts(raw, StoredTs::LogShip, &run));
    let notified = c.notified.unwrap_or_default();
    let total_seq = parse_stored_seq(&c.total_seq, StoredRow::LogShip, "total_seq", &run);
    let delivered_seq = c
        .delivered_seq
        .as_deref()
        .map(|raw| parse_stored_seq(raw, StoredRow::LogShip, "delivered_seq", &run));
    let dropped = c.dropped.as_deref().and_then(|raw| {
        if (1..=18).contains(&raw.len()) && raw.bytes().all(|byte| byte.is_ascii_digit()) {
            raw.parse().ok()
        } else {
            note_unparseable_value(StoredRow::LogShip, "dropped", &run, raw);
            None
        }
    });
    crate::serve::history::LogShipRow {
        run_id: c.run_id,
        damaged: total_seq.is_none() || delivered_seq == Some(None),
        total_seq: total_seq.unwrap_or(0),
        delivered_seq: delivered_seq.flatten(),
        delivered_at: ts(c.delivered_at),
        dropped: dropped.unwrap_or(0),
        last_error: c.last_error,
        last_attempt_at: ts(c.last_attempt_at),
        failing_since,
        owner: c.owner,
        lease_expires_at: ts(c.lease_expires_at),
        notified_failure: notified.contains('f'),
        notified_drop: notified.contains('d'),
    }
}

/// Encode the notified flags (`f` failure, `d` drop).
pub fn notified_flags(failure: bool, drop: bool) -> String {
    format!(
        "{}{}",
        if failure { "f" } else { "" },
        if drop { "d" } else { "" }
    )
}

/// DDL that needs the [`ADDED_COLUMNS`] in place (indexes on them).
pub const POST_MIGRATION_DDL: &[&str] = &[
    "CREATE INDEX IF NOT EXISTS faucet_usage_tenant_idx \
        ON faucet_usage (tenant, recorded_at)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_changes_tenant_idx \
        ON faucet_serve_changes (tenant, created_at)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_runs_pool_idx \
        ON faucet_serve_runs (status, pool, submitted_at)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_runs_submitted_by_idx \
        ON faucet_serve_runs (submitted_by, submitted_at)",
    // Created after the label backfill, so the first upgrade does not index
    // every run (#1168, R438).
    "CREATE INDEX IF NOT EXISTS faucet_serve_runs_labels_pending \
        ON faucet_serve_runs (run_id) WHERE labels_v IS NULL",
    // Neighbourhood reads of the lineage graph go by either end of an edge
    // (#1168, R412).
    "CREATE INDEX IF NOT EXISTS faucet_catalog_edges_dst \
        ON faucet_catalog_edges (dst_id)",
    // The upgrade sweep's scan (#1184): completed runs no release has decided
    // dataset events for.
    "CREATE INDEX IF NOT EXISTS faucet_serve_runs_events_pending \
        ON faucet_serve_runs (finished_at) \
        WHERE status = 'completed' AND dataset_events_at IS NULL",
    // The retention purge's scan: terminal runs older than the cutoff
    // (#1190, SERVE-HIST-L4).
    "CREATE INDEX IF NOT EXISTS faucet_serve_runs_terminal_finished_idx \
        ON faucet_serve_runs (finished_at) \
        WHERE status IN ('completed', 'failed', 'cancelled')",
    // The completion-callback claim skips rows of receivers at their limit by
    // `host` and of leased rows by `lease_until`: both sit in the index so a
    // hung receiver's backlog is rejected from the index, not the table
    // (#1190, PR #1194 review R5-1; measured on Postgres 17 with 100k rows of
    // one excluded host: an index-only scan with no heap fetches, 820 buffers
    // against 7,640 through `due_idx`). Plain trailing columns, because
    // SQLite has no INCLUDE. `lease_until` in the key means a claim and a
    // settle also write this index (no HOT update); accepted for a table that
    // holds only pending callbacks.
    "CREATE INDEX IF NOT EXISTS faucet_serve_completion_callbacks_claim_idx \
        ON faucet_serve_completion_callbacks (state, due_at, run_id, lease_until, host)",
    // The catalog dataset listing orders by `last_seen DESC, id DESC`, alone
    // or within a kind (#1190, SERVE-HIST-L2).
    "CREATE INDEX IF NOT EXISTS faucet_catalog_datasets_seen_idx \
        ON faucet_catalog_datasets (last_seen, id)",
    "CREATE INDEX IF NOT EXISTS faucet_catalog_datasets_kind_seen_idx \
        ON faucet_catalog_datasets (kind, last_seen, id)",
    // Audit filters by principal, action and tenant (#1190, SERVE-HIST-L5).
    "CREATE INDEX IF NOT EXISTS faucet_serve_audit_principal_idx \
        ON faucet_serve_audit (principal, ts)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_audit_action_idx \
        ON faucet_serve_audit (action, ts)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_audit_tenants_tenant_idx \
        ON faucet_serve_audit_tenants (tenant)",
    // The orphan dataset-event purge filters by `finished_at` (PR #1194).
    "CREATE INDEX IF NOT EXISTS faucet_serve_dataset_events_finished_idx \
        ON faucet_serve_dataset_events (finished_at)",
];

/// The audit listing for `filter`: only the filters that are present, each as
/// a plain predicate the indexes on `principal`, `action`, `ts` and the
/// tenant table can serve (a catch-all `($n IS NULL OR col = $m)` predicate
/// cannot be planned onto an index), newest first. Returns the statement and
/// its string binds in order (#1190, SERVE-HIST-L5).
pub fn audit_query(
    dialect: Dialect,
    filter: &crate::serve::history::AuditFilter,
) -> (String, Vec<String>) {
    let mark = |n: usize| match dialect {
        Dialect::Postgres => format!("${n}"),
        Dialect::Sqlite => "?".to_string(),
    };
    let mut binds: Vec<String> = Vec::new();
    let mut clauses: Vec<String> = Vec::new();
    #[allow(clippy::type_complexity)]
    let mut add = |clause: &dyn Fn(&dyn Fn(usize) -> String, usize) -> String,
                   values: &[String]| {
        let first = binds.len() + 1;
        clauses.push(clause(&mark, first));
        binds.extend(values.iter().cloned());
    };
    if let Some(p) = &filter.principal {
        add(
            &|m, n| format!("principal = {}", m(n)),
            std::slice::from_ref(p),
        );
    }
    if let Some(a) = &filter.action {
        add(
            &|m, n| format!("action = {}", m(n)),
            std::slice::from_ref(a),
        );
    }
    if let Some(t) = filter.since {
        add(&|m, n| format!("ts >= {}", m(n)), &[fmt_ts(t)]);
    }
    if let Some(t) = filter.until {
        add(&|m, n| format!("ts <= {}", m(n)), &[fmt_ts(t)]);
    }
    if let Some(t) = &filter.tenant {
        add(
            &|m, n| {
                format!(
                    "a.id IN (SELECT id FROM faucet_serve_audit_tenants WHERE tenant = {})",
                    m(n)
                )
            },
            std::slice::from_ref(t),
        );
    }
    if let Some(r) = &filter.result {
        add(
            &|m, n| format!("result = {}", m(n)),
            std::slice::from_ref(r),
        );
    }
    if let Some(b) = &filter.before {
        add(
            &|m, n| {
                format!(
                    "(a.ts < (SELECT ts FROM faucet_serve_audit WHERE id = {}) \
                     OR (a.ts = (SELECT ts FROM faucet_serve_audit WHERE id = {}) AND a.id < {}))",
                    m(n),
                    m(n + 1),
                    m(n + 2)
                )
            },
            &[b.clone(), b.clone(), b.clone()],
        );
    }
    let filters = if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    };
    let text = format!(
        "SELECT a.id AS id, ts, principal, role, action, run_id, config_fingerprint, source_ip, \
         result, a.target AS target, a.detail AS detail, t.tenant AS tenant \
         FROM faucet_serve_audit a LEFT JOIN faucet_serve_audit_tenants t ON t.id = a.id{filters} \
         ORDER BY a.ts DESC, a.id DESC LIMIT {}",
        filter.limit.max(1)
    );
    (text, binds)
}

/// `SELECT COUNT(*)` of the `policy.denied` audit rows since `since` (for
/// `tenant` when given), all of them or only the submit-phase ones (#1190,
/// SERVE-API-L15). It reads the phase from the stored detail text with `LIKE`
/// (never a JSON cast, which one malformed row could abort); a row with no
/// phase is a submit unless its principal is `runtime`, as the listing reads it.
pub fn refusal_count_query(
    dialect: Dialect,
    tenant: Option<&str>,
    since: chrono::DateTime<chrono::Utc>,
    submit_only: bool,
) -> (String, Vec<String>) {
    let mark = |n: usize| match dialect {
        Dialect::Postgres => format!("${n}"),
        Dialect::Sqlite => "?".to_string(),
    };
    let mut binds = vec![fmt_ts(since)];
    let mut sql = format!(
        "SELECT COUNT(*) AS n FROM faucet_serve_audit a WHERE action = 'policy.denied' \
         AND ts >= {} AND (a.target IS NULL OR a.target <> 'template params')",
        mark(1)
    );
    if let Some(t) = tenant {
        binds.push(t.to_string());
        sql.push_str(&format!(
            " AND a.id IN (SELECT id FROM faucet_serve_audit_tenants WHERE tenant = {})",
            mark(2)
        ));
    }
    if submit_only {
        // A detail that is not a whole JSON object (truncated, damaged) has no
        // readable phase, as in the in-memory reading: the principal decides.
        // Nothing here casts, so one malformed row never aborts the count.
        sql.push_str(
            " AND ((COALESCE(a.detail, '') LIKE '{%}' AND a.detail LIKE '%\"phase\":\"submit\"%') \
             OR ((COALESCE(a.detail, '') NOT LIKE '{%}' OR a.detail NOT LIKE '%\"phase\":\"%') \
             AND principal <> 'runtime'))",
        );
    }
    (sql, binds)
}

/// `%q%` for a `LIKE ... ESCAPE '\'` substring match: ASCII-lower-cased, with
/// `%`, `_` and `\` in `q` escaped so they match themselves (#1190,
/// SERVE-HIST-L3).
pub fn like_contains(q: &str) -> String {
    let mut out = String::with_capacity(q.len() + 2);
    out.push('%');
    for c in q.to_ascii_lowercase().chars() {
        if matches!(c, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('%');
    out
}

/// How often a process runs the whole-table orphan sweeps when no purge
/// removed rows (#1190, SERVE-HIST-L4).
pub const ORPHAN_SWEEP_EVERY_MS: i64 = 30 * 60 * 1000;

static LAST_ORPHAN_SWEEP_MS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Whether the orphan sweeps run now: `removed` (a purge just removed runs)
/// or the cadence elapsed since this process last swept. Taking the slot is
/// atomic, so concurrent purges in one process sweep once.
pub fn orphan_sweep_due(removed: bool, now_ms: i64) -> bool {
    orphan_sweep_due_with(
        &LAST_ORPHAN_SWEEP_MS,
        removed,
        now_ms,
        ORPHAN_SWEEP_EVERY_MS,
    )
}

fn orphan_sweep_due_with(
    last: &std::sync::atomic::AtomicI64,
    removed: bool,
    now_ms: i64,
    every_ms: i64,
) -> bool {
    use std::sync::atomic::Ordering;
    let seen = last.load(Ordering::SeqCst);
    if !removed && now_ms.saturating_sub(seen) < every_ms {
        return false;
    }
    if removed {
        last.store(now_ms, Ordering::SeqCst);
        return true;
    }
    last.compare_exchange(seen, now_ms, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok()
}

/// The post-migration statements for `dialect`. On Postgres an index is
/// built `CONCURRENTLY`, so the build does not hold a write lock on a large
/// table (the migration pool autocommits each statement, which
/// `CONCURRENTLY` needs); SQLite keeps the plain statement (#1190).
pub fn post_migration_statements(dialect: Dialect) -> Vec<String> {
    POST_MIGRATION_DDL
        .iter()
        .map(|stmt| match dialect {
            Dialect::Postgres => stmt.replacen(
                "CREATE INDEX IF NOT EXISTS",
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS",
                1,
            ),
            Dialect::Sqlite => (*stmt).to_string(),
        })
        .collect()
}

/// The name of the index a `CREATE INDEX [CONCURRENTLY] IF NOT EXISTS <name>`
/// statement creates.
pub fn created_index_name(stmt: &str) -> Option<&str> {
    let after = stmt.split("IF NOT EXISTS").nth(1)?;
    after.split_whitespace().next()
}

/// Decode `faucet_template_test_results` bodies.
pub fn decode_test_bodies(
    bodies: &[String],
) -> Result<Vec<super::templates::TemplateTestResult>, HistoryError> {
    bodies
        .iter()
        .map(|b| decode_json(b, "template test result"))
        .collect()
}

/// The marker [`schema_too_new`] recognises.
const SCHEMA_TOO_NEW: &str = "is newer than this faucet binary";

/// Whether a connect error is a database written by a newer binary — fatal
/// at startup rather than a reason to degrade to memory.
pub fn schema_too_new(e: &HistoryError) -> bool {
    e.to_string().contains(SCHEMA_TOO_NEW)
}

/// The marker [`schema_version_damaged`] recognises.
const SCHEMA_VERSION_DAMAGED: &str = "stored run-history schema version";

/// Whether a connect error is a stored schema version that is no number:
/// fatal at startup, like [`schema_too_new`].
pub fn schema_version_damaged(e: &HistoryError) -> bool {
    e.to_string().contains(SCHEMA_VERSION_DAMAGED)
}

/// The `faucet_serve_schema` version of the `schema` row. Text that is no
/// number is refused: reading it as 0 would skip the newer-schema refusal.
pub fn stored_schema_version(raw: &str) -> Result<u32, HistoryError> {
    parse_stored_num(raw, StoredRow::Schema, "version", "schema").ok_or_else(|| {
        HistoryError::BackendClassified {
            message: format!(
                "the {SCHEMA_VERSION_DAMAGED} is not a number ('{}'). Set it to the schema \
                 version of the newest faucet release that wrote this database (this binary \
                 writes v{SCHEMA_VERSION}): UPDATE faucet_serve_schema SET version='<N>' \
                 WHERE id='schema'",
                shown_stored(raw)
            ),
            transience: Transience::Permanent,
        }
    })
}

/// The refusal for a database stamped `found` (> [`SCHEMA_VERSION`]).
pub fn newer_schema_error(found: u32) -> HistoryError {
    HistoryError::Backend(format!(
        "the run-history database schema (v{found}) {SCHEMA_TOO_NEW} (v{SCHEMA_VERSION}); \
         upgrade faucet, or point --history at another database"
    ))
}

/// Whether a database stamped newer than this binary can still be read by it:
/// it records a `min_readable` version this binary meets. A newer database
/// without that row is refused.
pub fn readable_by_this_binary(min_readable: Option<u32>) -> bool {
    min_readable.is_some_and(|m| m <= SCHEMA_VERSION)
}

/// Bring a database up to [`SCHEMA_VERSION`]: create every table, add the
/// columns later versions introduced, backfill the tenant columns from each
/// row's body, create their indexes and stamp the version. Idempotent; a lost
/// `ALTER TABLE` race is re-probed, and on Postgres the caller serializes the
/// whole migration across instances (`postgres::migrate_serialized`, #914).
macro_rules! migrate {
    ($pool:expr, $begin_write:expr) => {{
        use sqlx::Row as _;
        use $crate::serve::history::sql::{
            ADDED_COLUMNS, DDL, MIN_READABLE_SCHEMA, SCHEMA_VERSION,
            classify_backend_error_with_context as ctx,
        };
        async {
            // Read the compatibility stamps first, read-only, so a database
            // this binary refuses receives no `CREATE` / `ALTER` (#1168, R443).
            // A missing stamp table is a fresh database; any other failure
            // (including connectivity) is an error.
            let stamps_exist = $crate::serve::history::sql::stamp_table_exists!($pool)?;
            let (found, readable): (u32, Option<u32>) = if stamps_exist {
                let found: Option<String> =
                    sqlx::query("SELECT version FROM faucet_serve_schema WHERE id='schema'")
                        .fetch_optional($pool)
                        .await
                        .map_err(|e| ctx("reading the run-history schema version", e))?
                        .map(|r| r.try_get::<String, _>("version"))
                        .transpose()
                        .map_err(|e| ctx("reading the run-history schema version", e))?;
                let found: u32 = match found {
                    None => 0,
                    Some(raw) => $crate::serve::history::sql::stored_schema_version(&raw)?,
                };
                let readable: Option<u32> =
                    sqlx::query("SELECT version FROM faucet_serve_schema WHERE id='min_readable'")
                        .fetch_optional($pool)
                        .await
                        .map_err(|e| ctx("reading the run-history schema version", e))?
                        .and_then(|r| r.try_get::<String, _>("version").ok())
                        .and_then(|raw| {
                            $crate::serve::history::sql::parse_stored_num(
                                &raw,
                                $crate::serve::history::sql::StoredRow::Schema,
                                "version",
                                "min_readable",
                            )
                        });
                (found, readable)
            } else {
                (0, None)
            };
            if found > SCHEMA_VERSION {
                if !$crate::serve::history::sql::readable_by_this_binary(readable) {
                    return Err($crate::serve::history::sql::newer_schema_error(found));
                }
            }
            for stmt in DDL {
                $crate::serve::history::sql::run_ddl!($pool, *stmt, "creating run-history schema")?;
            }
            for (_, table, column) in ADDED_COLUMNS {
                let probe = format!("SELECT {column} FROM {table} WHERE 1=0");
                if sqlx::query(&probe).fetch_optional($pool).await.is_ok() {
                    continue;
                }
                let alter = format!("ALTER TABLE {table} ADD COLUMN {column} TEXT");
                if let Err(e) = $crate::serve::history::sql::run_ddl!(
                    $pool,
                    &alter,
                    &format!("adding {table}.{column}")
                ) && sqlx::query(&probe).fetch_optional($pool).await.is_err()
                {
                    return Err(e);
                }
            }
            if found < 13 {
                // The upgrade sweep recovers completions of releases that do
                // not record dataset events, but only from this moment on:
                // history from before the upgrade is never replayed (#1184).
                // Written once, on the database's clock.
                let since: i64 = {
                    let stmts = $crate::serve::history::sql::Stmts::new(
                        $crate::serve::history::sql::dialect_of(&*$pool),
                    );
                    sqlx::query(&stmts.db_now)
                        .fetch_one($pool)
                        .await
                        .map_err(|e| ctx("reading the database clock", e))?
                        .try_get::<i64, _>("now_us")
                        .map_err(|e| ctx("reading the database clock", e))?
                };
                let since = $crate::serve::history::sql::fmt_ts(
                    $crate::serve::history::sql::from_epoch_micros(since)?,
                );
                $crate::serve::history::sql::retrying_locks("recording the dataset-event start", || async {
                    sqlx::query(&format!(
                        "INSERT INTO faucet_serve_meta (key, value, updated_at) \
                         VALUES ('dataset_events_since', {}, {}) ON CONFLICT (key) DO NOTHING",
                        $crate::serve::history::sql::bind_mark(&*$pool, 1),
                        $crate::serve::history::sql::bind_mark(&*$pool, 2),
                    ))
                    .bind(&since)
                    .bind(&since)
                    .execute($pool)
                    .await
                    .map(|_| ())
                    .map_err(|e| ctx("recording the dataset-event start", e))
                })
                .await?;
            }
            if found < 12 {
                // A crossing that was disarmed before confirmations were
                // stored had its run submitted: settle it, or the first poll
                // after the upgrade fires it again (#1168, CORE-R19).
                $crate::serve::history::sql::retrying_locks("settling queue crossings", || async {
                    sqlx::query(
                        "UPDATE faucet_serve_trigger_edges SET confirmed = ordinal \
                         WHERE armed = '0' AND confirmed IS NULL",
                    )
                    .execute($pool)
                    .await
                    .map(|_| ())
                    .map_err(|e| ctx("settling queue crossings", e))
                })
                .await?;
            }
            if found < 2 {
                // Keyset batches: only a small page of bodies is in memory at
                // once (#1168, R440).
                let mut after = (String::new(), String::new());
                loop {
                    let rows = sqlx::query(&format!(
                        "SELECT run_id, row_id, body FROM faucet_usage WHERE tenant IS NULL \
                         AND (run_id, row_id) > ({}, {}) ORDER BY run_id, row_id LIMIT {}",
                        $crate::serve::history::sql::bind_mark(&*$pool, 1),
                        $crate::serve::history::sql::bind_mark(&*$pool, 2),
                        $crate::serve::history::sql::MIGRATION_BATCH
                    ))
                    .bind(&after.0)
                    .bind(&after.1)
                    .fetch_all($pool)
                    .await
                    .map_err(|e| ctx("backfilling usage tenants", e))?;
                    if rows.is_empty() {
                        break;
                    }
                    for row in rows {
                        let body: String = row.try_get("body").unwrap_or_default();
                        let run_id: String = row.try_get("run_id").unwrap_or_default();
                        let row_id: String = row.try_get("row_id").unwrap_or_default();
                        after = (run_id.clone(), row_id.clone());
                        let Some(t) = $crate::serve::history::sql::body_tenant(&body) else {
                            continue;
                        };
                        $crate::serve::history::sql::retrying_locks("backfilling usage tenants", || async {
                            sqlx::query(&format!(
                                "UPDATE faucet_usage SET tenant={} WHERE run_id={} AND row_id={}",
                                $crate::serve::history::sql::bind_mark(&*$pool, 1),
                                $crate::serve::history::sql::bind_mark(&*$pool, 2),
                                $crate::serve::history::sql::bind_mark(&*$pool, 3),
                            ))
                            .bind(t.clone())
                            .bind(run_id.clone())
                            .bind(row_id.clone())
                            .execute($pool)
                            .await
                            .map_err(|e| ctx("backfilling usage tenants", e))
                        })
                        .await?;
                    }
                }
                let mut after = String::new();
                loop {
                    let rows = sqlx::query(&format!(
                        "SELECT id, body FROM faucet_serve_changes WHERE tenant IS NULL \
                         AND id > {} ORDER BY id LIMIT {}",
                        $crate::serve::history::sql::bind_mark(&*$pool, 1),
                        $crate::serve::history::sql::MIGRATION_BATCH
                    ))
                    .bind(&after)
                    .fetch_all($pool)
                    .await
                    .map_err(|e| ctx("backfilling change tenants", e))?;
                    if rows.is_empty() {
                        break;
                    }
                    for row in rows {
                        let body: String = row.try_get("body").unwrap_or_default();
                        let id: String = row.try_get("id").unwrap_or_default();
                        after = id.clone();
                        let Some(t) = $crate::serve::history::sql::body_tenant(&body) else {
                            continue;
                        };
                        $crate::serve::history::sql::retrying_locks("backfilling change tenants", || async {
                            sqlx::query(&format!(
                                "UPDATE faucet_serve_changes SET tenant={} WHERE id={}",
                                $crate::serve::history::sql::bind_mark(&*$pool, 1),
                                $crate::serve::history::sql::bind_mark(&*$pool, 2),
                            ))
                            .bind(t.clone())
                            .bind(id.clone())
                            .execute($pool)
                            .await
                            .map_err(|e| ctx("backfilling change tenants", e))
                        })
                        .await?;
                    }
                }
            }
            // Every run whose label rows are not marked complete gets them
            // from its body, a small batch per transaction, until none is
            // left. The server does not start serving before this finishes, so
            // a label filter is complete from the first request (#1168,
            // R438/R439).
            let mut after = String::new();
            let mut indexed = 0usize;
            loop {
                let (n, last) =
                    $crate::serve::history::sql::retrying_locks("indexing run labels", || async {
                        $crate::serve::history::sql::label_batch!(
                            $pool,
                            $begin_write,
                            &after,
                            $crate::serve::history::sql::LABEL_BATCH
                        )
                    })
                    .await?;
                if n == 0 {
                    break;
                }
                indexed += n;
                after = last.unwrap_or(after);
            }
            if indexed > 0 {
                tracing::info!(
                    runs = indexed,
                    "run history: indexed the labels of existing runs"
                );
            }
            let dialect = $crate::serve::history::sql::dialect_of(&*$pool);
            for stmt in $crate::serve::history::sql::post_migration_statements(dialect) {
                if dialect != $crate::serve::history::sql::Dialect::Postgres {
                    $crate::serve::history::sql::run_ddl!(
                        $pool,
                        stmt.as_str(),
                        "creating run-history schema"
                    )?;
                    continue;
                }
                // `CREATE INDEX CONCURRENTLY` waits for every older
                // transaction, and that wait obeys `lock_timeout`: on one
                // connection of its own it gets a generous timeout, and an
                // attempt that gave up (or an interrupted build) leaves an
                // INVALID index that `IF NOT EXISTS` would accept, so the
                // check-and-drop runs before every attempt.
                let mut conn = $pool
                    .acquire()
                    .await
                    .map_err(|e| ctx("creating run-history schema", e))?;
                sqlx::query(&$crate::serve::history::sql::set_lock_timeout_sql(
                    $crate::serve::history::sql::CONCURRENT_INDEX_LOCK_TIMEOUT_MS,
                ))
                .execute(&mut *conn)
                .await
                .map_err(|e| ctx("creating run-history schema", e))?;
                let name = $crate::serve::history::sql::created_index_name(&stmt)
                    .map(str::to_string);
                let attempts = $crate::serve::history::sql::ddl_lock_attempts().max(1);
                let mut attempt = 1u32;
                loop {
                    if let Some(name) = &name {
                        let invalid: Option<i32> = sqlx::query_scalar(
                            "SELECT 1 FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid \
                             WHERE c.relname = $1 AND NOT i.indisvalid",
                        )
                        .bind(name)
                        .fetch_optional(&mut *conn)
                        .await
                        .map_err(|e| ctx("checking for an interrupted index build", e))?;
                        if invalid.is_some() {
                            tracing::warn!(index = %name, "run history: dropping an index left invalid by an interrupted build; it is rebuilt");
                            sqlx::query(&format!("DROP INDEX CONCURRENTLY IF EXISTS {name}"))
                                .execute(&mut *conn)
                                .await
                                .map_err(|e| ctx("dropping an invalid run-history index", e))?;
                        }
                    }
                    match sqlx::query(stmt.as_str()).execute(&mut *conn).await {
                        Ok(_) => break,
                        Err(e) => match $crate::serve::history::sql::ddl_failure(
                            e,
                            "creating run-history schema",
                            attempt,
                            attempts,
                        ) {
                            $crate::serve::history::sql::DdlStep::Retry => {
                                $crate::serve::history::sql::lock_backoff(attempt).await;
                                attempt += 1;
                            }
                            $crate::serve::history::sql::DdlStep::Fail(err) => return Err(err),
                        },
                    }
                }
                sqlx::query(&$crate::serve::history::sql::restore_lock_timeout_sql())
                    .execute(&mut *conn)
                    .await
                    .map_err(|e| ctx("creating run-history schema", e))?;
            }
            // Both stamps only ever rise, so an older binary racing a newer
            // one cannot lower them.
            for (id, version) in [
                ("schema", SCHEMA_VERSION),
                ("min_readable", MIN_READABLE_SCHEMA),
            ] {
                $crate::serve::history::sql::retrying_locks("stamping the schema version", || async {
                    sqlx::query(&format!(
                        "INSERT INTO faucet_serve_schema (id, version) VALUES ({}, {}) \
                         ON CONFLICT (id) DO UPDATE SET version = CASE WHEN {} THEN \
                         CASE WHEN CAST(faucet_serve_schema.version AS BIGINT) \
                         < CAST(excluded.version AS BIGINT) \
                         THEN excluded.version ELSE faucet_serve_schema.version END \
                         WHEN faucet_serve_schema.id = 'min_readable' THEN excluded.version \
                         ELSE faucet_serve_schema.version END",
                        $crate::serve::history::sql::bind_mark(&*$pool, 1),
                        $crate::serve::history::sql::bind_mark(&*$pool, 2),
                        $crate::serve::history::sql::is_count(
                            $crate::serve::history::sql::dialect_of(&*$pool),
                            "faucet_serve_schema.version"
                        )
                    ))
                    .bind(id)
                    .bind(version.to_string())
                    .execute($pool)
                    .await
                    .map(|_| ())
                    .map_err(|e| ctx("stamping the run-history schema version", e))
                })
                .await?;
            }
            Ok::<(), $crate::serve::history::HistoryError>(())
        }
        .await
    }};
}
pub(crate) use migrate;

/// Rows per page of the tenant backfills, which hold one page of bodies at a
/// time (#1168, R440).
pub const MIGRATION_BATCH: usize = 200;

/// Runs per transaction of the label backfill (#1168, R438).
pub const LABEL_BATCH: usize = 50;

/// Index the label rows of up to `$limit` runs whose `labels_v` is NULL and
/// whose id is after `$after`, in one transaction. Each run's body is re-read
/// inside the transaction (row-locked on Postgres, under `BEGIN IMMEDIATE` on
/// SQLite), so a peer rewriting its labels meanwhile cannot leave a stale set;
/// the run's label rows are replaced, not merged, and marked complete in the
/// same transaction. Yields `(runs processed, last run id)`; a body that does
/// not decode has no labels and is marked done.
macro_rules! label_batch {
    ($pool:expr, $begin_write:expr, $after:expr, $limit:expr) => {{
        use sqlx::Row as _;
        use $crate::serve::history::sql::{
            Dialect, bind_mark, classify_backend_error_with_context as ctx, dialect_of,
        };
        async {
            let ids: Vec<String> = sqlx::query(&format!(
                "SELECT run_id FROM faucet_serve_runs WHERE labels_v IS NULL AND run_id > {} \
                 ORDER BY run_id LIMIT {}",
                bind_mark(&*$pool, 1),
                $limit
            ))
            .bind($after)
            .fetch_all($pool)
            .await
            .map_err(|e| ctx("indexing run labels", e))?
            .iter()
            .filter_map(|r| r.try_get::<String, _>("run_id").ok())
            .collect();
            if ids.is_empty() {
                return Ok::<(usize, Option<String>), $crate::serve::history::HistoryError>((
                    0, None,
                ));
            }
            let lock = if matches!(dialect_of(&*$pool), Dialect::Postgres) {
                " FOR UPDATE"
            } else {
                ""
            };
            let mut tx = $pool
                .begin_with($begin_write)
                .await
                .map_err(|e| ctx("indexing run labels", e))?;
            for id in &ids {
                let Some(row) = sqlx::query(&format!(
                    "SELECT body FROM faucet_serve_runs WHERE run_id = {}{lock}",
                    bind_mark(&*$pool, 1)
                ))
                .bind(id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| ctx("indexing run labels", e))?
                else {
                    continue;
                };
                let body: String = row.try_get("body").unwrap_or_default();
                sqlx::query(&format!(
                    "DELETE FROM faucet_serve_run_labels WHERE run_id = {}",
                    bind_mark(&*$pool, 1)
                ))
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(|e| ctx("indexing run labels", e))?;
                for (k, v) in $crate::serve::history::sql::body_labels(&body) {
                    sqlx::query(&format!(
                        "INSERT INTO faucet_serve_run_labels (run_id, key, value) \
                         VALUES ({}, {}, {}) ON CONFLICT (run_id, key) DO NOTHING",
                        bind_mark(&*$pool, 1),
                        bind_mark(&*$pool, 2),
                        bind_mark(&*$pool, 3),
                    ))
                    .bind(id)
                    .bind(k)
                    .bind(v)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| ctx("indexing run labels", e))?;
                }
                sqlx::query(&format!(
                    "UPDATE faucet_serve_runs SET labels_v = '1' WHERE run_id = {}",
                    bind_mark(&*$pool, 1)
                ))
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(|e| ctx("indexing run labels", e))?;
            }
            tx.commit()
                .await
                .map_err(|e| ctx("indexing run labels", e))?;
            Ok((ids.len(), ids.last().cloned()))
        }
        .await
    }};
}
pub(crate) use label_batch;

/// The query that tells whether the schema stamp table exists, per dialect.
pub fn stamp_table_probe(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Postgres => {
            "SELECT 1 AS present FROM information_schema.tables \
             WHERE table_schema = current_schema() AND table_name = 'faucet_serve_schema'"
        }
        Dialect::Sqlite => {
            "SELECT 1 AS present FROM sqlite_master \
             WHERE type = 'table' AND name = 'faucet_serve_schema'"
        }
    }
}

/// Whether the schema stamp table exists. Only "missing" is a fresh database;
/// a failed probe is an error, never "fresh" (#1168, R443).
macro_rules! stamp_table_exists {
    ($pool:expr) => {{
        async {
            sqlx::query($crate::serve::history::sql::stamp_table_probe(
                $crate::serve::history::sql::dialect_of(&*$pool),
            ))
            .fetch_optional($pool)
            .await
            .map(|r| r.is_some())
            .map_err(|e| {
                $crate::serve::history::sql::classify_backend_error_with_context(
                    "probing the run-history schema",
                    e,
                )
            })
        }
        .await
    }};
}
pub(crate) use stamp_table_exists;

/// Attempts a migration statement makes when it cannot get its table lock
/// (#1168, R441). Debug builds read `FAUCET_TEST_MIGRATION_LOCK_ATTEMPTS`.
pub fn ddl_lock_attempts() -> u32 {
    #[cfg(debug_assertions)]
    if let Some(n) = std::env::var("FAUCET_TEST_MIGRATION_LOCK_ATTEMPTS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        return n;
    }
    10
}

/// The `lock_timeout` of the migration's own connections, in milliseconds.
/// Short, so a queued `ALTER TABLE` never keeps peers' queries waiting behind
/// it for long (#1168, R441). Debug builds read
/// `FAUCET_TEST_MIGRATION_LOCK_TIMEOUT_MS`.
pub fn migration_lock_timeout_ms() -> u64 {
    #[cfg(debug_assertions)]
    if let Some(n) = std::env::var("FAUCET_TEST_MIGRATION_LOCK_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        return n;
    }
    3_000
}

/// The `lock_timeout` of the connection a `CREATE INDEX CONCURRENTLY` runs on,
/// in milliseconds: far above the migration pool's, because the build waits
/// for every older transaction and a timeout leaves an invalid index.
pub const CONCURRENT_INDEX_LOCK_TIMEOUT_MS: u64 = 600_000;

/// `SET lock_timeout` for a `lock_timeout` in milliseconds.
pub fn set_lock_timeout_sql(ms: u64) -> String {
    format!("SET lock_timeout = '{ms}ms'")
}

/// Puts a migration connection back on the migration's own short
/// `lock_timeout`, so the long one a concurrent index build used does not
/// follow the connection into the version stamps that reuse the pool.
pub fn restore_lock_timeout_sql() -> String {
    set_lock_timeout_sql(migration_lock_timeout_ms())
}

/// Whether a driver error is Postgres's `lock_not_available` (55P03).
pub fn is_lock_timeout(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::Database(db) if db.code().as_deref() == Some("55P03"))
}

/// Pause between lock attempts: 1 s growing to 15 s, with jitter.
pub async fn lock_backoff(attempt: u32) {
    let base_ms = (1_000u64 << attempt.min(4)).min(15_000);
    let jitter = u64::from(uuid::Uuid::new_v4().as_bytes()[0]) * 4;
    #[cfg(debug_assertions)]
    let base_ms = if std::env::var_os("FAUCET_TEST_MIGRATION_LOCK_ATTEMPTS").is_some() {
        50
    } else {
        base_ms
    };
    #[allow(clippy::disallowed_methods)] // a bounded retry pause outside any backend call context
    tokio::time::sleep(Duration::from_millis(base_ms + jitter)).await;
}

/// Added to the text of a PostgreSQL lock-not-available error (SQLSTATE
/// 55P03), so a migration retry recognises it by code rather than by the
/// server's wording.
pub const LOCK_TIMEOUT_TAG: &str = "SQLSTATE 55P03";

/// Run a migration step, retrying it when the database says it could not take
/// a row or table lock within the migration's short `lock_timeout` (a busy
/// peer holding a run row): the same bounded retries as `run_ddl`, so a
/// peer's transaction cannot abort startup (#1168, R441).
pub async fn retrying_locks<T, F, Fut>(what: &str, mut step: F) -> Result<T, HistoryError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, HistoryError>>,
{
    let attempts = ddl_lock_attempts().max(1);
    for attempt in 1..=attempts {
        match step().await {
            Err(e) if attempt < attempts && e.to_string().contains(LOCK_TIMEOUT_TAG) => {
                tracing::warn!(
                    attempt,
                    what,
                    "run history: migration step waiting for a lock"
                );
                lock_backoff(attempt).await;
            }
            other => return other,
        }
    }
    unreachable!("the loop returns on its last attempt")
}

/// What a failed migration attempt does next.
pub enum DdlStep {
    /// Pause, then try again.
    Retry,
    /// Give up with this error.
    Fail(HistoryError),
}

/// Decide the next step after attempt `attempt` of `attempts` failed with `e`:
/// only a lock timeout is retried, and the last attempt fails with a message
/// naming the wait (#1168, R441).
pub fn ddl_failure(e: sqlx::Error, what: &str, attempt: u32, attempts: u32) -> DdlStep {
    if is_lock_timeout(&e) {
        if attempt >= attempts {
            return DdlStep::Fail(HistoryError::Backend(format!(
                "migration blocked waiting for a lock ({what}; {attempts} attempts); a \
                 long-running session is holding it"
            )));
        }
        tracing::warn!(
            attempt,
            what,
            "run history: migration waiting for a table lock"
        );
        return DdlStep::Retry;
    }
    DdlStep::Fail(classify_backend_error_with_context(what, e))
}

/// Run one migration statement, retrying while its table lock cannot be taken.
/// Each attempt waits at most the connection's short `lock_timeout`; after
/// [`ddl_lock_attempts`] the migration fails (startup refuses) instead of
/// stalling peers behind a queued lock request (#1168, R441).
macro_rules! run_ddl {
    ($pool:expr, $stmt:expr, $what:expr) => {{
        async {
            let attempts = $crate::serve::history::sql::ddl_lock_attempts().max(1);
            let mut attempt = 1u32;
            loop {
                match sqlx::query($stmt).execute($pool).await {
                    Ok(_) => break Ok(()),
                    Err(e) => {
                        match $crate::serve::history::sql::ddl_failure(e, $what, attempt, attempts)
                        {
                            $crate::serve::history::sql::DdlStep::Retry => {
                                $crate::serve::history::sql::lock_backoff(attempt).await;
                                attempt += 1;
                            }
                            $crate::serve::history::sql::DdlStep::Fail(err) => break Err(err),
                        }
                    }
                }
            }
        }
        .await
    }};
}
pub(crate) use run_ddl;

/// The `tenant` a stored JSON body carries, if any.
pub fn body_tenant(body: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()?
        .get("tenant")?
        .as_str()
        .map(str::to_string)
}

/// The `labels` a stored JSON run body carries (empty when unreadable).
pub fn body_labels(body: &str) -> Vec<(String, String)> {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|v| v.get("labels").and_then(|l| l.as_object()).cloned())
        .map(|m| {
            m.into_iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k, s.to_string())))
                .collect()
        })
        .unwrap_or_default()
}

/// The positional placeholder of a pool's dialect.
pub trait BindMark {
    fn mark(&self, n: usize) -> String;
}

#[cfg(feature = "serve-history-postgres")]
impl BindMark for sqlx::PgPool {
    fn mark(&self, n: usize) -> String {
        format!("${n}")
    }
}

#[cfg(feature = "serve")]
impl BindMark for sqlx::SqlitePool {
    fn mark(&self, _n: usize) -> String {
        "?".to_string()
    }
}

/// [`BindMark::mark`] as a function (macro-friendly).
pub fn bind_mark<P: BindMark + ?Sized>(pool: &P, n: usize) -> String {
    pool.mark(n)
}

/// `n` placeholders of a pool's dialect numbered from `start`: `$3, $4` or `?, ?`.
pub fn in_list<P: BindMark + ?Sized>(pool: &P, start: usize, n: usize) -> String {
    (start..start + n)
        .map(|i| pool.mark(i))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The SQL that reads a catalog edge's `body` without its writers' facets
/// (#1190, SERVE-HIST-L7): what an external view needs, at a fraction of the
/// bytes. A body that is not valid JSON makes the statement fail; callers run
/// the plain statement then, which handles each row on its own.
pub fn slim_edge_body<P: BindMark + ?Sized>(pool: &P) -> &'static str {
    match dialect_of(pool) {
        Dialect::Postgres => {
            "(body::jsonb || jsonb_build_object('writers', COALESCE((SELECT jsonb_agg(w - 'column_lineage' - 'facet_oversize') FROM jsonb_array_elements(COALESCE(body::jsonb->'writers', '[]'::jsonb)) AS w), '[]'::jsonb)))::text"
        }
        Dialect::Sqlite => {
            "json_set(body, '$.writers', (SELECT COALESCE(json_group_array(json(json_remove(value, '$.column_lineage', '$.facet_oversize'))), json('[]')) FROM json_each(body, '$.writers')))"
        }
    }
}

/// Ids per statement of a neighbourhood edge read (#1168, R412).
pub const EDGE_CHUNK: usize = 200;

/// The dialect a pool speaks.
pub fn dialect_of<P: BindMark + ?Sized>(pool: &P) -> Dialect {
    if pool.mark(1).starts_with('$') {
        Dialect::Postgres
    } else {
        Dialect::Sqlite
    }
}

/// DDL run at connect time. Valid verbatim on both Postgres and SQLite (only
/// `TEXT` columns, `IF NOT EXISTS`, and standard indexes).
pub const DDL: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS faucet_serve_schema (\
        id TEXT PRIMARY KEY,\
        version TEXT NOT NULL)",
    // `owner` is the id of the serve instance that owns the run; `lease_expires_at`
    // is the RFC3339 instant past which that ownership is presumed dead. Together
    // they fence orphan recovery: an instance only fails a non-terminal run whose
    // lease has expired, never another live instance's heartbeated runs (#146 H7).
    "CREATE TABLE IF NOT EXISTS faucet_serve_runs (\
        run_id TEXT PRIMARY KEY,\
        name TEXT,\
        status TEXT NOT NULL,\
        submitted_at TEXT NOT NULL,\
        finished_at TEXT,\
        idempotency_key TEXT,\
        owner TEXT,\
        lease_expires_at TEXT,\
        cancel_requested TEXT,\
        body TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS faucet_serve_completion_callbacks ( \
        run_id TEXT PRIMARY KEY, \
        tenant TEXT, \
        state TEXT NOT NULL, \
        due_at BIGINT NOT NULL, \
        claim TEXT, \
        lease_until BIGINT, \
        attempts INTEGER NOT NULL DEFAULT 0, \
        error TEXT, \
        body TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_completion_callbacks_due_idx \
        ON faucet_serve_completion_callbacks (state, due_at, run_id)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_completion_callbacks_tenant_idx \
        ON faucet_serve_completion_callbacks (tenant)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_runs_submitted_idx \
        ON faucet_serve_runs (submitted_at)",
    // Speeds the per-tick orphan scan / lease renewal, which filter on
    // (status, owner, lease_expires_at).
    "CREATE INDEX IF NOT EXISTS faucet_serve_runs_status_lease_idx \
        ON faucet_serve_runs (status, lease_expires_at)",
    // Speeds the cluster dispatcher's pending-run query (ordered by submitted_at).
    "CREATE INDEX IF NOT EXISTS faucet_serve_runs_pending_idx \
        ON faucet_serve_runs (status, submitted_at)",
    "CREATE TABLE IF NOT EXISTS faucet_serve_instances (\
        instance_id TEXT PRIMARY KEY,\
        started_at TEXT NOT NULL,\
        last_heartbeat TEXT NOT NULL,\
        listen TEXT,\
        max_concurrent TEXT,\
        in_flight TEXT)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_instances_hb_idx \
        ON faucet_serve_instances (last_heartbeat)",
    // What each member can read (#736). A separate table so members that
    // predate it keep heartbeating unchanged; their missing row reads as 0.
    "CREATE TABLE IF NOT EXISTS faucet_serve_instance_caps (\
        instance_id TEXT PRIMARY KEY,\
        state_format TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS faucet_serve_idem (\
        key TEXT PRIMARY KEY,\
        run_id TEXT NOT NULL,\
        fingerprint TEXT NOT NULL,\
        claimed_at TEXT NOT NULL)",
    // Source shards for clustered Mode B (#230). One row per (run, shard);
    // `owner`/`lease_expires_at`/`attempt` reuse Mode A's lease-fencing semantics
    // at shard granularity. `size_estimate` (an integer stored as TEXT) drives
    // skew-aware, largest-first claiming. `descriptor` is the opaque connector
    // shard spec, replayed to the worker that claims the shard.
    "CREATE TABLE IF NOT EXISTS faucet_serve_shards (\
        run_id TEXT NOT NULL,\
        shard_id TEXT NOT NULL,\
        descriptor TEXT NOT NULL,\
        size_estimate TEXT,\
        status TEXT NOT NULL,\
        owner TEXT,\
        lease_expires_at TEXT,\
        attempt TEXT NOT NULL,\
        finished_at TEXT,\
        PRIMARY KEY (run_id, shard_id))",
    "CREATE INDEX IF NOT EXISTS faucet_serve_shards_claim_idx \
        ON faucet_serve_shards (status, lease_expires_at)",
    // Dataset-update events (#1184): one row per (run, dataset) a terminal run
    // wrote, numbered by `faucet_serve_dataset_seq` inside the terminal
    // transaction so `seq` order is commit order. `rolled_back` is 0/1.
    "CREATE TABLE IF NOT EXISTS faucet_serve_dataset_events (\
        seq BIGINT PRIMARY KEY,\
        run_id TEXT NOT NULL,\
        tenant TEXT,\
        dataset_id TEXT NOT NULL,\
        dataset_uri TEXT NOT NULL,\
        records BIGINT NOT NULL,\
        quarantined BIGINT NOT NULL,\
        run_status TEXT NOT NULL,\
        finished_at TEXT NOT NULL,\
        depth BIGINT NOT NULL,\
        rolled_back BIGINT NOT NULL DEFAULT 0,\
        UNIQUE (run_id, dataset_id))",
    "CREATE INDEX IF NOT EXISTS faucet_serve_dataset_events_dataset_idx \
        ON faucet_serve_dataset_events (dataset_id, seq)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_dataset_events_run_idx \
        ON faucet_serve_dataset_events (run_id)",
    "CREATE TABLE IF NOT EXISTS faucet_serve_dataset_seq (\
        id TEXT PRIMARY KEY,\
        n BIGINT NOT NULL)",
    "INSERT INTO faucet_serve_dataset_seq (id, n) VALUES ('seq', 0) \
        ON CONFLICT (id) DO NOTHING",
    // Audit log for RBAC (#205). One row per mutating (or denied) control-plane
    // action. `id` is a time-ordered UUIDv7; `ts` is fixed-width RFC3339 so the
    // newest-first ordering and retention purge sort lexicographically.
    "CREATE TABLE IF NOT EXISTS faucet_serve_audit (\
        id TEXT PRIMARY KEY,\
        ts TEXT NOT NULL,\
        principal TEXT NOT NULL,\
        role TEXT NOT NULL,\
        action TEXT NOT NULL,\
        run_id TEXT,\
        config_fingerprint TEXT,\
        source_ip TEXT,\
        result TEXT NOT NULL,\
        target TEXT)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_audit_ts_idx \
        ON faucet_serve_audit (ts)",
    // The tenant an audited action was taken for (#709) — a companion table
    // rather than a column, so an existing audit table needs no migration.
    "CREATE TABLE IF NOT EXISTS faucet_serve_audit_tenants (\
        id TEXT PRIMARY KEY,\
        tenant TEXT NOT NULL)",
    // Persistent run logs (#529). `seq` is a zero-padded fixed-width string so it
    // sorts lexically = numerically; purged on its own retention window (`ts`).
    "CREATE TABLE IF NOT EXISTS faucet_serve_run_logs (\
        run_id TEXT NOT NULL,\
        seq TEXT NOT NULL,\
        ts TEXT NOT NULL,\
        level TEXT NOT NULL,\
        line TEXT NOT NULL,\
        PRIMARY KEY (run_id, seq))",
    "CREATE INDEX IF NOT EXISTS faucet_serve_run_logs_ts_idx \
        ON faucet_serve_run_logs (ts)",
    // Log delivery (#806): one row per run with persisted lines — the highest
    // captured sequence, the acknowledged watermark, export status and the
    // delivery lease (`owner` / `lease_expires_at`). Sequences are padded like
    // `faucet_serve_run_logs.seq`, `dropped` is an integer as TEXT.
    "CREATE TABLE IF NOT EXISTS faucet_serve_log_ship (\
        run_id TEXT PRIMARY KEY,\
        total_seq TEXT NOT NULL,\
        delivered_seq TEXT,\
        delivered_at TEXT,\
        dropped TEXT,\
        last_error TEXT,\
        last_attempt_at TEXT,\
        failing_since TEXT,\
        owner TEXT,\
        lease_expires_at TEXT,\
        notified TEXT)",
    // The persisted-line watermark of each instance writing a run (#862
    // M-099): delivery is acknowledged only up to the lowest live one.
    "CREATE TABLE IF NOT EXISTS faucet_serve_log_writers (\
        run_id TEXT NOT NULL,\
        instance TEXT NOT NULL,\
        persisted_seq TEXT NOT NULL,\
        updated_at TEXT NOT NULL,\
        PRIMARY KEY (run_id, instance))",
    // Data Movement Catalog (#279). Accumulating cross-run state, deliberately
    // NOT covered by `purge_expired` (the history is the value). Same
    // TEXT-columns + JSON `body` convention as the run tables: the dedicated
    // columns exist for filtering only; `body` is the source of truth on read.
    "CREATE TABLE IF NOT EXISTS faucet_catalog_datasets (\
        id TEXT PRIMARY KEY,\
        uri TEXT NOT NULL,\
        kind TEXT NOT NULL,\
        last_seen TEXT NOT NULL,\
        body TEXT NOT NULL)",
    // One row per (dataset, schema version); appended only on content change.
    // `version` is an integer stored as TEXT (cast on ORDER BY), matching the
    // shard table's `size_estimate` convention.
    "CREATE TABLE IF NOT EXISTS faucet_catalog_schema_versions (\
        dataset_id TEXT NOT NULL,\
        version TEXT NOT NULL,\
        recorded_at TEXT NOT NULL,\
        body TEXT NOT NULL,\
        PRIMARY KEY (dataset_id, version))",
    // One row per (source dataset, sink dataset) lineage edge.
    "CREATE TABLE IF NOT EXISTS faucet_catalog_edges (\
        src_id TEXT NOT NULL,\
        dst_id TEXT NOT NULL,\
        last_seen TEXT NOT NULL,\
        body TEXT NOT NULL,\
        PRIMARY KEY (src_id, dst_id))",
    // Per-run volume points, capped per dataset at `catalog::STATS_RETAIN`.
    "CREATE TABLE IF NOT EXISTS faucet_catalog_stats (\
        dataset_id TEXT NOT NULL,\
        recorded_at TEXT NOT NULL,\
        run_id TEXT NOT NULL,\
        records TEXT NOT NULL,\
        PRIMARY KEY (dataset_id, recorded_at))",
    // Per-run column profiles (#708), capped per dataset at
    // `catalog::PROFILE_RETAIN`; `body` is the `CatalogProfileRecord` JSON.
    "CREATE TABLE IF NOT EXISTS faucet_catalog_profiles (\
        dataset_id TEXT NOT NULL,\
        recorded_at TEXT NOT NULL,\
        run_id TEXT NOT NULL,\
        body TEXT NOT NULL,\
        PRIMARY KEY (dataset_id, recorded_at))",
    // Resolved+expanded config snapshots for `faucet plan --diff` (#374). One
    // row per pipeline (latest-wins upsert); `body` is the redacted
    // `ConfigSnapshot` JSON — no secret material is ever stored.
    "CREATE TABLE IF NOT EXISTS faucet_config_snapshots (\
        pipeline TEXT PRIMARY KEY,\
        recorded_at TEXT NOT NULL,\
        faucet_version TEXT NOT NULL,\
        body TEXT NOT NULL)",
    // Registered pipeline templates (#444), one row per (id, version). `body` is
    // the full `TemplateRecord` JSON — including the config document *verbatim*,
    // so `${env:…}` / `${vault:…}` stay unresolved tokens and no secret material
    // is ever persisted. `version` is an integer stored as TEXT (cast on
    // ORDER BY), matching the schema-version / shard-estimate convention.
    // Deliberately NOT purged by run retention: a template outlives its runs.
    "CREATE TABLE IF NOT EXISTS faucet_templates (\
        id TEXT NOT NULL,\
        version TEXT NOT NULL,\
        name TEXT,\
        created_at TEXT NOT NULL,\
        body TEXT NOT NULL,\
        PRIMARY KEY (id, version))",
    // Named channel pointers (#444): one row per (template, channel), each
    // aiming at a numeric version. `latest` is derived from `faucet_templates`
    // and never stored here. Deleting a version drops the channels aimed at it,
    // so a pointer can never dangle.
    "CREATE TABLE IF NOT EXISTS faucet_template_tags (\
        id TEXT NOT NULL,\
        tag TEXT NOT NULL,\
        version TEXT NOT NULL,\
        updated_at TEXT NOT NULL,\
        PRIMARY KEY (id, tag))",
    // Append-only launch log (#444): the source of truth for `stable` (newest
    // entry) and `previous` (the one before it), the derived template status, and
    // the launch/rollback audit trail. `seq` is an integer stored as TEXT (cast on
    // ORDER BY), matching the version/estimate convention elsewhere.
    "CREATE TABLE IF NOT EXISTS faucet_template_launches (\
        id TEXT NOT NULL,\
        seq TEXT NOT NULL,\
        version TEXT NOT NULL,\
        launched_at TEXT NOT NULL,\
        launched_by TEXT,\
        PRIMARY KEY (id, seq))",
    // Deprecation markers — the only *stored* part of a template's lifecycle
    // status (`draft` vs `launched` derives from the launch log).
    "CREATE TABLE IF NOT EXISTS faucet_template_deprecations (\
        id TEXT PRIMARY KEY,\
        deprecated_at TEXT NOT NULL,\
        deprecated_by TEXT,\
        reason TEXT)",
    // Test-bundle runs recorded on template versions (#856). `body` is the
    // whole `TemplateTestResult`; the newest `RESULTS_RETAIN` per version are
    // kept, and deleting a version or template deletes its rows.
    "CREATE TABLE IF NOT EXISTS faucet_template_test_results (\
        result_id TEXT PRIMARY KEY,\
        id TEXT NOT NULL,\
        version TEXT NOT NULL,\
        recorded_at TEXT NOT NULL,\
        body TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS faucet_template_test_results_version_idx \
        ON faucet_template_test_results (id, version, recorded_at)",
    // Server-wide settings (#856): the faucet release line templates were last
    // revalidated under.
    "CREATE TABLE IF NOT EXISTS faucet_serve_meta (\
        key TEXT PRIMARY KEY,\
        value TEXT NOT NULL,\
        updated_at TEXT NOT NULL)",
    // Per-version deprecation markers (#697).
    "CREATE TABLE IF NOT EXISTS faucet_template_version_deprecations (\
        id TEXT NOT NULL,\
        version TEXT NOT NULL,\
        deprecated_at TEXT NOT NULL,\
        deprecated_by TEXT,\
        reason TEXT,\
        PRIMARY KEY (id, version))",
    // Local sink output ledger (#587): one row per concrete local file a sink
    // opened. This is the provenance the retention GC deletes from — it may only
    // remove files listed here, never a glob or a directory — so the table is
    // deliberately NOT covered by `purge_expired`: losing a row would orphan the
    // file on disk forever. `deleted_at` is set when the file is collected and
    // the row is kept, which is what renders the output as *expired* rather than
    // as a dangling path. `path` is the natural key but `id` (sha256 prefix of
    // it) is the PK, so an output is addressable in a URL.
    "CREATE TABLE IF NOT EXISTS faucet_local_outputs (\
        id TEXT PRIMARY KEY,\
        path TEXT NOT NULL,\
        dataset_id TEXT NOT NULL,\
        pipeline TEXT NOT NULL,\
        last_written_at TEXT NOT NULL,\
        deleted_at TEXT,\
        body TEXT NOT NULL)",
    // Speeds the console's newest-first listing and the sweeper's age scan.
    "CREATE INDEX IF NOT EXISTS faucet_local_outputs_written_idx \
        ON faucet_local_outputs (last_written_at)",
    "CREATE INDEX IF NOT EXISTS faucet_local_outputs_dataset_idx \
        ON faucet_local_outputs (dataset_id)",
    // Cost & usage accounting (#704): one row per finished invocation,
    // append-only, never purged by run retention (a quarter's report must
    // not depend on the run-record window). The whole `UsageRecord` is the
    // JSON `body`; the columns are what the listing filters and orders by.
    "CREATE TABLE IF NOT EXISTS faucet_usage (\
        run_id TEXT NOT NULL,\
        row_id TEXT NOT NULL,\
        pipeline TEXT NOT NULL,\
        recorded_at TEXT NOT NULL,\
        tenant TEXT,\
        body TEXT NOT NULL,\
        PRIMARY KEY (run_id, row_id))",
    "CREATE INDEX IF NOT EXISTS faucet_usage_recorded_idx \
        ON faucet_usage (recorded_at)",
    "CREATE INDEX IF NOT EXISTS faucet_usage_pipeline_idx \
        ON faucet_usage (pipeline, recorded_at)",
    // Change requests (#703): plan → approve → run. Shared across cluster
    // instances; never purged by run retention (who approved what must
    // outlive the run). The whole `ChangeRequest` is the JSON `body`; the
    // columns are what the listing filters and orders by.
    "CREATE TABLE IF NOT EXISTS faucet_serve_changes (\
        id TEXT PRIMARY KEY,\
        kind TEXT NOT NULL,\
        status TEXT NOT NULL,\
        requester TEXT NOT NULL,\
        created_at TEXT NOT NULL,\
        expires_at TEXT NOT NULL,\
        tenant TEXT,\
        body TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS faucet_serve_changes_status_idx \
        ON faucet_serve_changes (status, created_at)",
    // Tenants (#709): tenants, their sealed connections, single-use
    // hosted-OAuth sessions, the run → tenant mapping (a listing filters by
    // it; the run's own body carries the tenant too) and the ledger of state
    // keys a tenant's runs used. Never purged by run retention except the
    // mapping, which is dropped with its run.
    "CREATE TABLE IF NOT EXISTS faucet_tenants (\
        id TEXT PRIMARY KEY,\
        updated_at TEXT NOT NULL,\
        body TEXT NOT NULL)",
    // Schedules made through the API (#1044): the record lives in `body`;
    // `tenant` (the owning tenant, NULL for a server-wide schedule) is a
    // column so deleting a tenant drops its schedules. Never purged by run
    // retention.
    "CREATE TABLE IF NOT EXISTS faucet_serve_schedules (\
        name TEXT PRIMARY KEY,\
        tenant TEXT,\
        updated_at TEXT NOT NULL,\
        body TEXT NOT NULL)",
    // Feeds and their hashed tokens (#1034); never purged by run retention.
    "CREATE TABLE IF NOT EXISTS faucet_feeds (\
        feed_key TEXT PRIMARY KEY,\
        uid TEXT NOT NULL,\
        tenant TEXT,\
        updated_at TEXT NOT NULL,\
        body TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS faucet_feed_tokens (\
        id TEXT PRIMARY KEY,\
        feed TEXT NOT NULL,\
        updated_at TEXT NOT NULL,\
        body TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS faucet_feed_tokens_feed_idx ON faucet_feed_tokens (feed)",
    "CREATE TABLE IF NOT EXISTS faucet_tenant_connections (\
        tenant TEXT NOT NULL,\
        name TEXT NOT NULL,\
        status TEXT NOT NULL,\
        updated_at TEXT NOT NULL,\
        body TEXT NOT NULL,\
        PRIMARY KEY (tenant, name))",
    "CREATE TABLE IF NOT EXISTS faucet_connect_sessions (\
        state TEXT PRIMARY KEY,\
        tenant TEXT NOT NULL,\
        expires_at TEXT NOT NULL,\
        body TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS faucet_tenant_runs (\
        run_id TEXT PRIMARY KEY,\
        tenant TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS faucet_tenant_runs_tenant_idx \
        ON faucet_tenant_runs (tenant)",
    // A run's labels, one row per key, so `GET /v1/runs?label=` filters in
    // SQL (#958). Written with the run, dropped with it.
    "CREATE TABLE IF NOT EXISTS faucet_serve_run_labels (\
        run_id TEXT NOT NULL,\
        key TEXT NOT NULL,\
        value TEXT NOT NULL,\
        PRIMARY KEY (run_id, key))",
    "CREATE INDEX IF NOT EXISTS faucet_serve_run_labels_kv_idx \
        ON faucet_serve_run_labels (key, value, run_id)",
    "CREATE TABLE IF NOT EXISTS faucet_tenant_state_refs (\
        tenant TEXT NOT NULL,\
        state_key TEXT NOT NULL,\
        body TEXT NOT NULL,\
        PRIMARY KEY (tenant, state_key))",
    "CREATE TABLE IF NOT EXISTS faucet_serve_trigger_edges (\
        trigger_name TEXT PRIMARY KEY,\
        ordinal TEXT NOT NULL,\
        armed TEXT NOT NULL)",
    // A clustered run's vault-sealed `secret: true` param values (#956), kept
    // out of the run's body and deleted once the run is terminal (v7).
    "CREATE TABLE IF NOT EXISTS faucet_serve_run_secrets (\
        run_id TEXT PRIMARY KEY,\
        stored_at TEXT NOT NULL,\
        sealed TEXT NOT NULL)",
    // The run-scoped budget ledger of a sharded run (v10): what the run's
    // shards, on any replica, have been granted against its ceilings.
    "CREATE TABLE IF NOT EXISTS faucet_serve_run_budgets (\
        run_id TEXT PRIMARY KEY,\
        records BIGINT NOT NULL,\
        bytes BIGINT NOT NULL,\
        last_records BIGINT NOT NULL,\
        last_bytes BIGINT NOT NULL,\
        updated_at TEXT NOT NULL)",
    // Data-flow policy versions (#1043): the server-managed policy and each
    // tenant's, append-only; the newest version of a scope is in force.
    "CREATE TABLE IF NOT EXISTS faucet_policy_versions (\
        scope TEXT NOT NULL,\
        version TEXT NOT NULL,\
        created_at TEXT NOT NULL,\
        body TEXT NOT NULL,\
        PRIMARY KEY (scope, version))",
];

/// The usage-listing cap for `filter`.
pub fn usage_limit(filter: &crate::usage::UsageFilter) -> usize {
    if filter.limit > 0 {
        filter.limit
    } else {
        crate::usage::DEFAULT_LIST_LIMIT
    }
}

/// How many successive keys a run-log line probes before it is dropped.
pub const SEQ_PROBES: u64 = 16;

/// Lines per multi-row run-log insert (6 binds each, under every engine's
/// bind limit).
pub const RUN_LOG_INSERT_ROWS: usize = 500;

/// A `LIMIT` both dialects accept: a 64-bit signed integer (a caller's
/// `usize::MAX` "no cap" would overflow it).
pub fn sql_limit(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

/// The change-request listing cap for `filter`.
pub fn change_limit(filter: &crate::serve::changes::ChangeListFilter) -> usize {
    if filter.limit > 0 {
        filter.limit
    } else {
        crate::serve::changes::DEFAULT_LIST_LIMIT
    }
}

/// SQL placeholder dialect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Postgres,
    Sqlite,
}

pub struct CallbackStmts {
    pub insert: String,
    pub claim: String,
    pub settle: String,
    pub status: String,
    pub purge: String,
    pub delete_tenant: String,
    pub lock_tenant: String,
}

impl CallbackStmts {
    fn new(dialect: Dialect) -> Self {
        let query = |sql: &str| match dialect {
            Dialect::Postgres => sql.to_owned(),
            Dialect::Sqlite => sql.replace('$', "?"),
        };
        let (lock, now, pos) = match dialect {
            Dialect::Postgres => (
                " FOR KEY SHARE",
                "CAST(extract(epoch FROM clock_timestamp()) * 1000000 AS BIGINT)",
                "strpos",
            ),
            Dialect::Sqlite => (
                "",
                "CAST(unixepoch('subsec') * 1000000 AS INTEGER)",
                "instr",
            ),
        };
        Self {
            insert: query(&format!(
                "INSERT INTO faucet_serve_completion_callbacks (run_id, tenant, state, due_at, body, host) \
                 VALUES ($1, $2, 'pending', {now}, $3, $4) ON CONFLICT (run_id) DO NOTHING",
            )),
            claim: query(&format!(
                "UPDATE faucet_serve_completion_callbacks \
                 SET claim = $1, lease_until = {now} + $2, \
                     attempts = CASE WHEN attempts < 0 OR attempts >= $3 THEN $3 + 1 ELSE attempts + 1 END \
                 WHERE run_id = (SELECT run_id FROM faucet_serve_completion_callbacks \
                     WHERE state = 'pending' AND due_at <= {now} \
                       AND (lease_until IS NULL OR lease_until <= {now}) \
                       AND (host IS NULL OR {pos}($4, ',' || host || ',') = 0) \
                     ORDER BY due_at, run_id LIMIT 1) \
                   AND state = 'pending' AND due_at <= {now} \
                   AND (lease_until IS NULL OR lease_until <= {now}) \
                 RETURNING run_id, body, attempts",
            )),
            settle: query(
                "UPDATE faucet_serve_completion_callbacks \
                 SET state = $3, due_at = $4, error = $5, claim = NULL, lease_until = NULL, \
                     attempts = attempts - $6, \
                     body = CASE WHEN $3 = 'pending' THEN body ELSE '' END \
                 WHERE run_id = $1 AND claim = $2",
            ),
            status: query(
                "SELECT state, attempts, error FROM faucet_serve_completion_callbacks \
                 WHERE run_id = $1",
            ),
            purge: query(
                "DELETE FROM faucet_serve_completion_callbacks \
                 WHERE state <> 'pending' AND due_at < $1",
            ),
            delete_tenant: query("DELETE FROM faucet_serve_completion_callbacks WHERE tenant = $1"),
            lock_tenant: query(&format!(
                "SELECT id FROM faucet_tenants WHERE id = $1 \
                 AND EXISTS (SELECT 1 FROM faucet_tenant_runs WHERE tenant = $1 AND run_id = $2){lock}"
            )),
        }
    }
}

/// The columns of a `faucet_serve_dataset_events` row, in [`decode_dataset_event`] order.
pub const DATASET_EVENT_COLUMNS: &str = "seq, run_id, tenant, dataset_id, dataset_uri, \
    records, quarantined, run_status, finished_at, depth, rolled_back";

/// Event rows inserted per statement (10 binds each).
pub const DATASET_EVENT_CHUNK: usize = 500;

/// Statements of the dataset-update events (#1184). Every one is written with
/// `$n` placeholders in textual order, which SQLite takes as `?`.
pub struct DatasetStmts {
    dialect: Dialect,
    /// `UPDATE ... SET n = n + $1 ... RETURNING n`: take `k` sequence numbers.
    /// The row stays locked until the terminal transaction commits, so `seq`
    /// order is commit order.
    pub counter_bump: String,
    /// Insert one event; a repeated `(run_id, dataset_id)` is ignored.
    pub insert_event: String,
    /// Stamp a run's events as decided. Params: at, run_id.
    pub mark_run: String,
    /// [`mark_run`](Self::mark_run) only while no release has decided them.
    pub mark_run_if_unset: String,
    /// A run's shards' datasets. Param: run_id.
    pub shard_datasets: String,
    /// Completed runs whose events nobody decided. Params: since, limit.
    pub sweep_select: String,
    pub newest_seq: String,
    pub oldest_seq: String,
    /// Mark a run's events rolled back. Param: run_id.
    pub mark_rolled_back: String,
    /// The highest `seq` among the events of runs a purge removes. Param: threshold.
    pub purge_max_seq: String,
    /// Delete those events. Param: threshold.
    pub purge_events: String,
    /// The highest `seq` of events whose run row is gone and that finished
    /// before the threshold. Param: threshold.
    pub orphan_max_seq: String,
    /// Delete those events. Param: threshold.
    pub purge_orphan_events: String,
    /// Delete a tenant's events. Param: tenant.
    pub delete_tenant: String,
    /// Bound the counter's lock wait (Postgres; SQLite serializes writers).
    pub lock_timeout: Option<String>,
    /// Take the counter row's lock without moving it; returns `n`.
    pub counter_lock: String,
}

/// How long a terminal write waits for the dataset-event counter's lock.
pub const DATASET_COUNTER_LOCK_WAIT: &str = "5s";

impl DatasetStmts {
    fn new(dialect: Dialect) -> Self {
        let query = |sql: &str| match dialect {
            Dialect::Postgres => sql.to_owned(),
            Dialect::Sqlite => sql.replace('$', "?"),
        };
        let purged = "SELECT run_id FROM faucet_serve_runs \
            WHERE status IN ('completed','failed','cancelled') \
            AND finished_at IS NOT NULL AND finished_at < $1";
        Self {
            dialect,
            counter_bump: query(
                "UPDATE faucet_serve_dataset_seq SET n = n + $1 WHERE id = 'seq' RETURNING n",
            ),
            counter_lock: query(
                "UPDATE faucet_serve_dataset_seq SET n = n WHERE id = 'seq' RETURNING n",
            ),
            insert_event: query(&format!(
                "INSERT INTO faucet_serve_dataset_events ({DATASET_EVENT_COLUMNS}) \
                 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,0) \
                 ON CONFLICT (run_id, dataset_id) DO NOTHING"
            )),
            mark_run: query(
                "UPDATE faucet_serve_runs SET dataset_events_at = $1 WHERE run_id = $2",
            ),
            mark_run_if_unset: query(
                "UPDATE faucet_serve_runs SET dataset_events_at = $1 \
                 WHERE run_id = $2 AND dataset_events_at IS NULL",
            ),
            shard_datasets: query(
                "SELECT shard_id, datasets FROM faucet_serve_shards WHERE run_id = $1 ORDER BY shard_id",
            ),
            sweep_select: query(
                "SELECT run_id, body FROM faucet_serve_runs \
                 WHERE status = 'completed' AND dataset_events_at IS NULL \
                 AND finished_at IS NOT NULL AND finished_at >= $1 \
                 ORDER BY finished_at, run_id LIMIT $2",
            ),
            newest_seq: query("SELECT n FROM faucet_serve_dataset_seq WHERE id = 'seq'"),
            oldest_seq: query("SELECT MIN(seq) AS m FROM faucet_serve_dataset_events"),
            mark_rolled_back: query(
                "UPDATE faucet_serve_dataset_events SET rolled_back = 1 WHERE run_id = $1",
            ),
            purge_max_seq: query(&format!(
                "SELECT MAX(seq) AS m FROM faucet_serve_dataset_events WHERE run_id IN ({purged})"
            )),
            purge_events: query(&format!(
                "DELETE FROM faucet_serve_dataset_events WHERE run_id IN ({purged})"
            )),
            orphan_max_seq: query(
                "SELECT MAX(seq) AS m FROM faucet_serve_dataset_events e \
                 WHERE finished_at < $1 AND NOT EXISTS \
                 (SELECT 1 FROM faucet_serve_runs r WHERE r.run_id = e.run_id)",
            ),
            purge_orphan_events: query(
                "DELETE FROM faucet_serve_dataset_events \
                 WHERE finished_at < $1 AND NOT EXISTS \
                 (SELECT 1 FROM faucet_serve_runs r \
                  WHERE r.run_id = faucet_serve_dataset_events.run_id)",
            ),
            delete_tenant: query("DELETE FROM faucet_serve_dataset_events WHERE tenant = $1"),
            lock_timeout: match dialect {
                Dialect::Postgres => Some(format!(
                    "SET LOCAL lock_timeout = '{DATASET_COUNTER_LOCK_WAIT}'"
                )),
                Dialect::Sqlite => None,
            },
        }
    }

    fn mark(&self, n: usize) -> String {
        match self.dialect {
            Dialect::Postgres => format!("${n}"),
            Dialect::Sqlite => "?".to_string(),
        }
    }

    /// The `(tenant IS NULL OR tenant IN (...))` clause for `scope`, with its
    /// placeholders numbered from `first`; the next free number comes back.
    fn scope_clause(
        &self,
        first: usize,
        scope: &crate::serve::history::EventScope,
    ) -> (String, usize) {
        let mut parts: Vec<String> = Vec::new();
        let mut next = first;
        if scope.server {
            parts.push("tenant IS NULL".to_string());
        }
        if !scope.tenants.is_empty() {
            let marks: Vec<String> = scope
                .tenants
                .iter()
                .map(|_| {
                    let m = self.mark(next);
                    next += 1;
                    m
                })
                .collect();
            parts.push(format!("tenant IN ({})", marks.join(",")));
        }
        if parts.is_empty() {
            parts.push("1=0".to_string());
        }
        (format!("({})", parts.join(" OR ")), next)
    }

    /// Events past a `seq` for a set of datasets and a scope, oldest first.
    /// Binds: after, each dataset id, each tenant, limit.
    pub fn events_after(
        &self,
        datasets: usize,
        scope: &crate::serve::history::EventScope,
    ) -> String {
        let marks: Vec<String> = (0..datasets).map(|i| self.mark(2 + i)).collect();
        let (clause, next) = self.scope_clause(2 + datasets, scope);
        format!(
            "SELECT {DATASET_EVENT_COLUMNS} FROM faucet_serve_dataset_events \
             WHERE seq > {} AND dataset_id IN ({}) AND {clause} ORDER BY seq LIMIT {}",
            self.mark(1),
            marks.join(","),
            self.mark(next)
        )
    }

    /// The filter of the events of one dataset past a `seq` that qualify.
    /// Binds: dataset id, used, min records, max quarantined, then the
    /// lower bound on `finished_at` when `not_before`, then each tenant.
    fn event_filter(
        &self,
        scope: &crate::serve::history::EventScope,
        completed_only: bool,
        not_before: bool,
        floor: bool,
    ) -> String {
        let at = 5 + usize::from(not_before) + usize::from(floor);
        let (clause, _) = self.scope_clause(at, scope);
        format!(
            "dataset_id = {} AND seq > {} AND rolled_back = 0 \
             AND records >= {} AND quarantined <= {}{}{}{} AND {clause}",
            self.mark(1),
            self.mark(2),
            self.mark(3),
            self.mark(4),
            if completed_only {
                " AND run_status = 'completed'"
            } else {
                ""
            },
            if not_before {
                format!(" AND finished_at >= {}", self.mark(5))
            } else {
                String::new()
            },
            // The oldest-update query only: nothing older than the window
            // counts as "waiting" (#1190, DSTRIG-L8).
            if floor {
                format!(
                    " AND finished_at >= {}",
                    self.mark(5 + usize::from(not_before))
                )
            } else {
                String::new()
            },
        )
    }

    /// The newest event of one dataset past a `seq` that qualifies (binds:
    /// see `event_filter`).
    pub fn event_newest(
        &self,
        scope: &crate::serve::history::EventScope,
        completed_only: bool,
        not_before: bool,
    ) -> String {
        format!(
            "SELECT {DATASET_EVENT_COLUMNS} FROM faucet_serve_dataset_events \
             WHERE {} ORDER BY seq DESC LIMIT 1",
            self.event_filter(scope, completed_only, not_before, false)
        )
    }

    /// The oldest qualifying event of one dataset past a `seq`: the first
    /// unused update, found on the `(dataset_id, seq)` index however many
    /// events that do not qualify precede it.
    pub fn event_oldest(
        &self,
        scope: &crate::serve::history::EventScope,
        completed_only: bool,
        not_before: bool,
        floor: bool,
    ) -> String {
        format!(
            "SELECT {DATASET_EVENT_COLUMNS} FROM faucet_serve_dataset_events \
             WHERE {} ORDER BY seq ASC LIMIT 1",
            self.event_filter(scope, completed_only, not_before, floor)
        )
    }

    /// How many qualifying events one dataset has past a `seq`, counted up
    /// to [`UNUSED_COUNT_CAP`].
    pub fn event_count(
        &self,
        scope: &crate::serve::history::EventScope,
        completed_only: bool,
        not_before: bool,
    ) -> String {
        format!(
            "SELECT COUNT(*) AS n FROM (SELECT 1 FROM faucet_serve_dataset_events \
             WHERE {} LIMIT {UNUSED_COUNT_CAP}) capped",
            self.event_filter(scope, completed_only, not_before, false)
        )
    }
}

/// Most unused qualifying events counted per dataset for a backlog figure.
pub const UNUSED_COUNT_CAP: usize = 1000;

/// Bind the parameters of [`DatasetStmts::event_filter`]-built statements:
/// dataset, used, min records, max quarantined, the optional lower bound,
/// then each tenant.
macro_rules! bind_event_filter {
    ($q:expr, $dataset:expr, $used:expr, $query:expr) => {
        $crate::serve::history::sql::bind_event_filter!($q, $dataset, $used, $query, false)
    };
    ($q:expr, $dataset:expr, $used:expr, $query:expr, $floor:expr) => {{
        let mut q = $q
            .bind($dataset)
            .bind($used)
            .bind($crate::serve::history::sql::count_i64($query.min_records))
            .bind($crate::serve::history::sql::count_i64(
                $query.max_quarantined,
            ));
        if let Some(nb) = $query.not_before {
            q = q.bind($crate::serve::history::sql::fmt_ts(nb));
        }
        if $floor {
            if let Some(f) = $query.oldest_floor {
                q = q.bind($crate::serve::history::sql::fmt_ts(f));
            }
        }
        for t in &$query.scope.tenants {
            q = q.bind(t);
        }
        q
    }};
}
pub(crate) use bind_event_filter;

/// The raw columns of one `faucet_serve_dataset_events` row.
pub struct DatasetEventColumns {
    pub seq: i64,
    pub run_id: String,
    pub tenant: Option<String>,
    pub dataset_id: String,
    pub dataset_uri: String,
    pub records: i64,
    pub quarantined: i64,
    pub run_status: String,
    pub finished_at: String,
    pub depth: i64,
    pub rolled_back: i64,
}

/// Decode a `faucet_serve_dataset_events` row.
pub fn decode_dataset_event(c: DatasetEventColumns) -> crate::serve::history::DatasetEvent {
    crate::serve::history::DatasetEvent {
        seq: c.seq,
        run_id: c.run_id,
        tenant: c.tenant,
        dataset_id: c.dataset_id,
        dataset_uri: c.dataset_uri,
        records: u64::try_from(c.records).unwrap_or(0),
        quarantined: u64::try_from(c.quarantined).unwrap_or(0),
        run_status: parse_status(&c.run_status),
        finished_at: parse_ts(&c.finished_at),
        depth: u32::try_from(c.depth).unwrap_or(u32::MAX),
        rolled_back: c.rolled_back != 0,
    }
}

/// Where a terminal write gets the dataset events it records (#1184).
pub enum TerminalEvents<'a> {
    /// The run's own datasets (possibly none).
    Given(&'a [crate::serve::history::DatasetWrite]),
    /// The union of the run's shards' datasets, read inside the transaction.
    ShardUnion,
}

/// A count as the `BIGINT` a dataset-event column holds.
pub fn count_i64(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// What a shard's `datasets` column holds.
pub enum ShardDatasets {
    /// `NULL`: the shard was finalized by a release that records none.
    Unknown,
    Known(Vec<crate::serve::history::DatasetWrite>),
}

/// Read a shard's stored `datasets` column; a value that does not decode is
/// as unknown as a missing one.
pub fn decode_shard_datasets(raw: Option<&str>) -> ShardDatasets {
    match raw {
        None => ShardDatasets::Unknown,
        Some(text) => match serde_json::from_str(text) {
            Ok(list) => ShardDatasets::Known(list),
            Err(_) => ShardDatasets::Unknown,
        },
    }
}

/// Prepared-statement text for a backend, built once per dialect at connect time.
pub struct Stmts {
    pub callbacks: CallbackStmts,
    /// Dataset-update events (#1184).
    pub datasets: DatasetStmts,
    /// (`cancel_requested` is intentionally NOT written by `upsert` — it is set
    /// only via `request_cancel` and cleared by `reclaim_requeue`; it defaults to
    /// NULL on insert.)
    pub upsert: String,
    /// `upsert` that leaves an existing row alone.
    pub insert_new: String,
    /// `upsert` that only updates an existing row (same binds).
    pub update_run: String,
    pub select_body: String,
    /// A run's owner and status (lease-ownership check).
    pub select_run_owner: String,
    /// A shard's owner and status (lease-ownership check).
    pub select_shard_owner: String,
    pub select_status: String,
    pub select_submitted: String,
    pub delete: String,
    pub list: String,
    pub purge_runs: String,
    pub purge_idem: String,
    /// Select non-terminal runs whose owning instance's lease has expired (or
    /// is unset) — the orphans this instance may safely fail. Param: `now`.
    pub select_orphans: String,
    /// Fail one orphan only if its lease is still expired (#789 SERVE-45):
    /// an owner that renewed between the scan and this write keeps its run.
    /// Params: status, finished_at, owner, lease, body, run_id, now.
    pub fail_orphan: String,
    /// Extend the lease of this instance's own non-terminal runs (heartbeat).
    /// Params: `new_lease_expiry`, `instance_id`.
    pub renew_leases: String,
    pub insert_idem: String,
    pub select_idem: String,
    pub takeover_idem: String,
    /// Delete the idempotency claim(s) that point at a given run — used when a
    /// run is deleted so a replay of the key starts fresh rather than 404-ing
    /// on the missing record (#146 M8). Scoped by `run_id`, so a newer run that
    /// re-claimed the same key keeps its claim.
    pub delete_idem_by_run: String,
    /// Cluster dispatcher: fetch the oldest pending runs in the given pools
    /// (`,a,b,`) up to a limit.
    pub select_pending: String,
    /// Pending-run counts per pool (#957).
    pub pending_by_pool: String,
    /// Pending runs submitted before a cutoff whose pool is not in a list.
    pub stranded_pending: String,
    /// Fail a still-pending run. Params: finished_at, body, run_id.
    pub fail_pending: String,
    /// Cluster dispatcher: atomically claim a pending run (set owner + running).
    pub claim_one: String,
    /// Cluster reclaimer: select expired running runs for requeue/fail evaluation.
    /// NOTE: `'queued'` is the single-instance status; cluster runs flow
    /// `pending → running`, so the failover reclaimer covers `'running'` only.
    pub reclaim_select: String,
    /// Cluster reclaimer: requeue an expired running run back to pending.
    pub reclaim_requeue: String,
    /// Cluster reclaimer: fail an expired running run that cannot be requeued.
    pub reclaim_fail: String,
    /// Finalize a run owned by this instance (terminal status update).
    pub finalize_owned: String,
    /// Requeue a run its owner gives up on at shutdown. Params: body, run_id, owner.
    pub release_owned: String,
    /// Cancel a pending run directly (transition pending → cancelled).
    pub cancel_pending: String,
    /// Request cancellation of an in-flight run owned by another instance.
    pub request_cancel: String,
    pub cancel_pending_shards: String,
    /// Cancel the pending shards of every running or `sharded` run whose
    /// cancel was requested. Param: finished_at.
    pub cancel_flagged_pending_shards: String,
    /// Start a claimed run, owner-fenced. Params: body, lease, run_id, owner.
    pub start_owned: String,
    /// The owner-fenced `running` → `sharded` flip of a split. Params: body,
    /// run_id, owner.
    pub coordinate_flip: String,
    /// What a split that wrote nothing found. Param: run_id.
    pub coordination_state: String,
    /// Whether a run has shard rows. Param: run_id.
    pub shards_exist: String,
    pub trigger_edge_init: String,
    pub trigger_edge_rise: String,
    /// The ordinal of an armed edge. Param: trigger.
    pub trigger_edge_armed: String,
    pub trigger_edge_rearm: String,
    pub trigger_edge_retract: String,
    pub trigger_edge_current: String,
    /// Mark crossing `ordinal` confirmed. Params: trigger, ordinal.
    pub trigger_edge_confirm: String,
    /// The ordinal of the latest crossing when disarmed and unconfirmed. Param: trigger.
    pub trigger_edge_pending: String,
    /// List run IDs owned by this instance that have a pending cancellation request.
    pub pending_cancellations: String,
    /// Upsert this instance's membership heartbeat into `faucet_serve_instances`.
    pub heartbeat_instance: String,
    /// Upsert this instance's capabilities into `faucet_serve_instance_caps`.
    pub heartbeat_caps: String,
    /// List instances whose last heartbeat is at or after a given threshold.
    pub live_instances: String,
    /// Prune instances whose last heartbeat is before a given threshold.
    pub prune_instances: String,
    /// Drop capability rows whose member was pruned.
    pub prune_instance_caps: String,
    // ── Source shards (Mode B, #230) ─────────────────────────────────────────
    /// Idempotent shard insert (`ON CONFLICT (run_id, shard_id) DO NOTHING`).
    pub insert_shard: String,
    /// Select claimable pending shards joined to their run body, largest first.
    pub claim_shards_select: String,
    /// Atomically claim one pending shard for this instance.
    pub claim_shard_one: String,
    /// Heartbeat this instance's running shards.
    pub renew_shard_leases: String,
    /// Select expired-lease running shards for requeue/fail evaluation.
    pub reclaim_shards_select: String,
    /// Requeue an expired running shard back to pending (attempt++).
    pub reclaim_shard_requeue: String,
    /// Fail an expired running shard that exhausted its attempts (poison).
    pub reclaim_shard_fail: String,
    /// Owner-fenced terminal write for one shard.
    pub finalize_shard: String,
    /// Owner-fenced hand-back of a running shard to `pending` (shutdown).
    pub release_shard: String,
    /// Status counts for a run's shards.
    pub shard_progress: String,
    /// Distinct run_ids for which THIS instance owns a `running` shard whose
    /// parent run has a pending cancellation request (cross-instance shard
    /// cancel, F10). Param: `instance_id`.
    pub pending_shard_cancellations: String,
    /// Select run_ids of `sharded` parents (candidates to finalize once all
    /// their shards are terminal, F11).
    pub select_sharded_parents: String,
    /// Status-fenced terminal write for a `sharded` parent (F11). A benign
    /// double-finalize across instances is a no-op: the guard requires the
    /// parent to still be `sharded`. Does NOT re-arm owner/lease.
    pub finalize_sharded_parent: String,
    /// `start_shard` (binds: lease, run id, shard id, owner, claim).
    pub start_shard: String,
    /// Run rows this instance holds `running` under a claim token (bind: owner).
    pub claims_held_runs: String,
    /// Shard rows this instance holds `running` under a claim token (bind: owner).
    pub claims_held_shards: String,
    /// Confirm an idempotency claim (binds: claimed_at, key, run id).
    pub confirm_idem: String,
    /// In-doubt takeover of an unconfirmed claim (binds: run id, fingerprint,
    /// claimed_at, key, old claimed_at).
    pub takeover_idem_in_doubt: String,
    /// Tag a confirmed idempotency claim with its request digest (binds: the
    /// `<run id>:<digest>` tag, key, run id).
    pub idem_set_digest: String,
    /// The run of an unexpired claim whose stored tag is `<its run id>:<digest>`
    /// (binds: key, digest, oldest `claimed_at` still live).
    pub idem_by_digest: String,
    /// Whether a run row exists (bind: run id).
    pub run_exists: String,
    /// Delete a run's shard rows (paired with [`delete`](Self::delete) so a
    /// deleted run leaves no orphaned shard rows behind, F25). Param: `run_id`.
    pub delete_shards_by_run: String,
    /// Purge shard rows whose parent run no longer exists (run-record purged by
    /// retention, F25). No params — a set-difference against `faucet_serve_runs`.
    pub purge_orphan_shards: String,
    // ── Audit log (RBAC, #205) ───────────────────────────────────────────────
    /// Append one audit record.
    pub insert_audit: String,
    /// Purge audit records older than a threshold (retention).
    pub purge_audit: String,
    /// One audit record by id (#998), with its tenant.
    pub get_audit: String,
    pub insert_audit_tenant: String,
    pub purge_audit_tenants: String,
    // ── Persistent run logs (#529) ────────────────────────────────────────────
    /// Insert one run-log line. Params: run_id, seq, ts, level, line.
    pub insert_run_log: String,
    /// A run's log lines with `seq > after` (excluding the truncation sentinel),
    /// oldest-first, capped. Param order: run_id, after_seq, limit.
    pub list_run_logs: String,
    /// Whether a run has a truncation sentinel row. Param: run_id.
    pub run_log_truncated: String,
    /// Purge run-log lines older than a threshold (retention).
    pub purge_run_logs: String,
    // ── Log delivery (#806) ──────────────────────────────────────────────────
    /// Create a run's delivery row or raise its `total_seq`. Params: run_id,
    /// total_seq.
    pub log_ship_touch: String,
    pub log_ship_select_all: String,
    pub log_ship_select_pending: String,
    /// Param: run_id.
    pub log_ship_select_one: String,
    /// Params: owner, lease_expires_at, run_id, owner, now.
    pub log_ship_claim: String,
    /// Params: delivered_seq, delivered_at, last_attempt_at, run_id, owner.
    pub log_ship_ack: String,
    /// Params: last_error, last_attempt_at, failing_since, run_id, owner.
    pub log_ship_fail: String,
    /// Params: run_id, owner.
    pub log_ship_release: String,
    /// Params: n (bigint), run_id.
    pub log_ship_add_dropped: String,
    /// Params: delivered_seq, delivered_at, lost lines (bigint), run_id, owner,
    /// the damaged delivered_seq text.
    pub log_ship_repair_delivered: String,
    pub log_ship_lock: String,
    pub log_ship_active_run: String,
    /// Params: total_seq, run_id, owner, the damaged total_seq text.
    pub log_ship_repair_total: String,
    /// Params: run_id, the damaged lease text.
    pub log_ship_clear_lease: String,
    /// Params: notified flags, run_id.
    pub log_ship_notified: String,
    /// Param: run_id.
    pub log_ship_delete: String,
    /// Params: run_id, instance, persisted_seq, updated_at.
    pub log_writer_mark: String,
    /// Params: run_id, instance.
    pub log_writer_done: String,
    /// Param: run_id.
    pub log_writer_delete: String,
    /// Params: run_id, live-after timestamp.
    pub log_writer_floor: String,
    /// Params: run_id, sentinel, after, after, through, through.
    pub run_log_stats: String,
    /// Params: run_id, sentinel.
    pub delete_damaged_run_logs: String,
    pub has_damaged_run_logs: String,
    /// Count and highest sequence of a run's readable lines. Params: run_id, sentinel.
    pub run_log_valid_range: String,
    /// Params: run_id, through, sentinel.
    pub delete_run_logs_through: String,
    // ── Data Movement Catalog (#279) ─────────────────────────────────────────
    /// One dataset body by id (the merge read + the detail head).
    pub catalog_select_dataset: String,
    /// Row-lock one dataset before a read-modify-write of its body. Param: id.
    pub catalog_lock_dataset: String,
    /// Upsert one dataset row (filter columns + body). Params: id, uri, kind,
    /// last_seen, body.
    /// Local-output ledger (#587). Read-modify-write on upsert (the sticky
    /// first-open fields live in the JSON `body`, and `observe` is the single
    /// shared implementation of that merge), so the write is a select + insert
    /// rather than a bare `ON CONFLICT DO UPDATE`.
    pub local_output_select: String,
    pub local_output_upsert: String,
    pub local_output_mark_deleted: String,
    /// Usage accounting (#704): append one invocation's record (idempotent per
    /// `(run_id, row_id)` so a retried write cannot double-count).
    pub usage_insert: String,
    /// Change requests (#703).
    pub change_upsert: String,
    pub change_select: String,
    pub change_transition: String,
    pub change_transition_from: String,
    /// Row-lock one change request for a compare-and-set. Param: id.
    pub change_lock: String,
    pub change_delete: String,
    pub usage_delete_run: String,
    pub usage_delete_tenant: String,
    pub tenant_upsert: String,
    /// Insert a tenant only when its id is free. Params: id, updated_at, body.
    pub tenant_insert_new: String,
    /// Replace a tenant's body only while it still equals the expected one.
    /// Params: updated_at, new body, id, expected body.
    pub tenant_replace: String,
    pub tenant_select: String,
    pub tenant_list: String,
    pub tenant_delete: String,
    pub tenant_delete_connections: String,
    pub tenant_delete_sessions: String,
    pub tenant_delete_runs: String,
    pub tenant_delete_state_refs: String,
    /// Delete the schedules a tenant owns (#1044). Param: tenant.
    pub tenant_delete_schedules: String,
    /// Insert a schedule unless one has its name. Params: name, tenant,
    /// updated_at, body.
    pub schedule_insert: String,
    /// Replace a schedule's body only while it still equals the expected one.
    /// Params: tenant, updated_at, new body, name, expected body.
    pub schedule_replace: String,
    pub schedule_select: String,
    pub schedule_list: String,
    /// `(name, stamp)` of every stored schedule, no bodies (#1190, SERVE-AUTO-L11).
    pub schedule_stamps: String,
    pub schedule_delete: String,
    /// Delete the tokens of a tenant's feeds, then the feeds (#1034). Param: tenant.
    pub tenant_delete_feed_tokens: String,
    pub tenant_delete_feeds: String,
    /// Insert a feed unless its key is taken. Params: key, uid, tenant,
    /// updated_at, body.
    pub feed_insert: String,
    /// Lock the tenant's row (its feed count is decided under it); #1190, SERVE-AUTO-L18.
    pub feed_tenant_lock: String,
    pub feed_tenant_bodies: String,
    /// Replace a feed's body only while it still equals the expected one.
    /// Params: updated_at, body, key, expected body.
    pub feed_replace: String,
    pub feed_select: String,
    pub feed_list: String,
    pub feed_count: String,
    /// Params: key.
    pub feed_delete_tokens: String,
    pub feed_delete: String,
    /// Params: uid.
    pub feed_remove_tokens: String,
    /// Params: key, expected body.
    pub feed_remove: String,
    /// Params: id, feed, updated_at, body.
    pub feed_token_insert: String,
    /// Params: updated_at, body, id, expected body.
    pub feed_token_replace: String,
    pub feed_token_delete: String,
    pub feed_token_list: String,
    pub feed_token_list_all: String,
    pub connection_upsert: String,
    /// Insert a connection only while its tenant row exists and no
    /// connection has its name; waits on a concurrent tenant delete. Params:
    /// tenant, name, status, updated_at, body, tenant.
    pub connection_insert_new: String,
    /// [`Stmts::connection_upsert`] only while the tenant row exists; waits
    /// on a concurrent tenant delete. Params as `connection_insert_new`.
    pub connection_upsert_in_tenant: String,
    /// Compare-and-set a connection on its stored `updated_at`. Params:
    /// status, updated_at, body, tenant, name, expected updated_at.
    pub connection_replace: String,
    pub connection_select: String,
    pub connection_list: String,
    pub connection_delete: String,
    pub session_insert: String,
    pub session_purge: String,
    pub session_take: String,
    pub tenant_run_link: String,
    /// Store a run's sealed secret params (#956). Params: run_id, stored_at, sealed.
    pub run_secrets_put: String,
    pub run_secrets_get: String,
    pub run_secrets_delete: String,
    /// Create a run's budget ledger row at zero. Params: run_id, updated_at.
    pub budget_init: String,
    /// Grant up to the wanted records / bytes, capped at the ceilings, in
    /// one statement; returns the totals and this grant. Params: run_id,
    /// want records, max records, want bytes, max bytes, updated_at.
    pub budget_grant: String,
    /// Return unspent allowance. Params: run_id, records, bytes, updated_at.
    pub budget_give_back: String,
    /// A run's granted totals. Param: run_id.
    pub budget_spent: String,
    /// Drop a run's ledger row. Param: run_id.
    pub budget_delete: String,
    /// Drop ledger rows whose run is gone.
    pub purge_orphan_budgets: String,
    /// Store one policy version unless it exists (#1043). Params: scope,
    /// padded version, created_at, body.
    pub policy_version_insert: String,
    /// A scope's versions, newest first. Params: scope, limit.
    pub policy_versions: String,
    /// One version. Params: scope, padded version.
    pub policy_version_get: String,
    /// Every version of a scope. Param: scope.
    pub policy_versions_delete: String,
    /// Delete the sealed params of terminal runs and of runs with no record
    /// stored before the param (an orphan threshold).
    pub sealed_params_purge: String,
    pub tenant_run_delete: String,
    pub purge_orphan_tenant_runs: String,
    /// Insert one `(run_id, key, value)` label row (#958).
    pub run_label_insert: String,
    /// Insert one label row unless the run already has that key (#975).
    pub run_label_insert_missing: String,
    /// `1` when the run has any label row. Param: run id.
    pub run_labels_exist: String,
    /// Drop every label row of one run.
    pub run_labels_delete: String,
    /// Mark a run's label rows complete (`labels_v = '1'`). Param: run id.
    pub run_labels_mark: String,
    /// Drop label rows whose run is gone. No params.
    pub purge_orphan_run_labels: String,
    pub state_ref_insert: String,
    pub state_ref_select: String,
    pub catalog_upsert_dataset: String,
    /// Every dataset body — filtering/ordering happens in shared pure code
    /// ([`catalog::filter_datasets`](super::catalog::filter_datasets)), so the
    /// memory and SQL backends can never disagree on semantics.
    pub catalog_select_datasets: String,
    /// Append one schema-timeline entry; `ON CONFLICT DO NOTHING` so a cluster
    /// replay of the same (dataset, version) is idempotent.
    pub catalog_insert_schema_version: String,
    /// Insert a dataset row only when none exists (a first observation's
    /// skeleton, inside its transaction). Params as `catalog_upsert_dataset`.
    pub catalog_insert_dataset_skeleton: String,
    /// One schema-timeline entry's body. Params: dataset_id, version.
    pub catalog_select_schema_version: String,
    /// Replace one entry's recorded_at and body (heal only). Params:
    /// recorded_at, body, dataset_id, version.
    pub catalog_replace_schema_version: String,
    /// A dataset's schema timeline, oldest first.
    pub catalog_select_schema_versions: String,
    /// Delete a dataset's schema versions up to and including `$2`.
    pub catalog_prune_schema_versions: String,
    /// Upsert one lineage edge. Params: src_id, dst_id, last_seen, body.
    pub catalog_upsert_edge: String,
    /// Every edge body, newest activity first.
    pub catalog_select_edges: String,
    /// One edge body by its key. Params: src_id, dst_id (R232).
    pub catalog_select_edge: String,
    /// Append one volume point. Params: dataset_id, recorded_at, run_id, records.
    pub catalog_insert_stat: String,
    /// A dataset's most recent volume points. Params: dataset_id, limit.
    pub catalog_select_stats: String,
    /// Drop volume points beyond the newest `STATS_RETAIN` for one dataset.
    /// Params: dataset_id, dataset_id, keep-limit.
    pub catalog_prune_stats: String,
    /// Append one column profile (#708). Params: dataset_id, recorded_at,
    /// run_id, body. `ON CONFLICT DO NOTHING` so a replay is idempotent.
    pub catalog_insert_profile: String,
    /// A dataset's most recent profile bodies, newest first. Params:
    /// dataset_id, limit.
    pub catalog_select_profiles: String,
    /// Drop profiles beyond the newest `PROFILE_RETAIN` for one dataset.
    /// Params: dataset_id, dataset_id, keep-limit.
    pub catalog_prune_profiles: String,
    /// Upsert the latest config snapshot for a pipeline (#374).
    /// Params: pipeline, recorded_at, faucet_version, body.
    pub catalog_upsert_config_snapshot: String,
    /// The latest config snapshot body for a pipeline. Param: pipeline.
    pub catalog_select_config_snapshot: String,
    /// Catalog purge (#789 SERVE-51): one lineage edge. Params: src_id, dst_id.
    pub catalog_delete_edge: String,
    /// The dataset row, its schema timeline, volume points and profiles.
    /// Param: dataset_id (each).
    pub catalog_delete_dataset: String,
    pub catalog_delete_dataset_versions: String,
    pub catalog_delete_dataset_stats: String,
    pub catalog_delete_dataset_profiles: String,
    /// Volume points and profiles one run recorded. Param: run_id (each).
    pub catalog_delete_run_stats: String,
    pub catalog_delete_run_profiles: String,
    /// Every config-snapshot pipeline name.
    pub catalog_select_snapshot_pipelines: String,
    /// One config snapshot. Param: pipeline.
    pub catalog_delete_config_snapshot: String,
    // ── Pipeline templates (#444) ────────────────────────────────────────────
    /// Insert one template version. Params: id, version, name, created_at, body.
    pub template_insert: String,
    /// One template version's body. Params: id, version.
    pub template_select_version: String,
    /// The latest version's body for an id. Param: id.
    pub template_select_latest: String,
    /// Every template body (latest-per-id folding happens in shared pure code,
    /// so the memory and SQL backends can never disagree).
    pub template_select_all: String,
    /// Version numbers for one id, newest first. Param: id.
    pub template_versions: String,
    /// Delete one version. Params: id, version.
    pub template_delete_version: String,
    /// Delete every version of an id. Param: id.
    pub template_delete_all: String,
    /// Upsert one channel pointer. Params: id, tag, version, updated_at, evidence.
    pub template_upsert_tag: String,
    /// Every channel pointer for an id. Param: id.
    pub template_select_tags: String,
    /// Delete one channel pointer. Params: id, tag.
    pub template_delete_tag: String,
    /// Delete every channel pointer for an id. Param: id.
    pub template_delete_tags_all: String,
    /// Delete the channel pointers aimed at one version. Params: id, version.
    pub template_delete_tags_for_version: String,
    /// Highest launch seq for a template (0 when never launched). Param: id.
    pub template_max_launch_seq: String,
    /// Append one launch entry. Params: id, seq, version, launched_at, launched_by, evidence.
    pub template_insert_launch: String,
    /// The launch log for a template, newest first. Param: id.
    pub template_select_launches: String,
    /// Delete every launch entry for a template. Param: id.
    pub template_delete_launches_all: String,
    /// Delete the launch entries naming one version. Params: id, version.
    pub template_delete_launches_for_version: String,
    /// Upsert the deprecation marker. Params: id, deprecated_at, deprecated_by, reason.
    pub template_upsert_deprecation: String,
    /// Read the deprecation marker. Param: id.
    pub template_select_deprecation: String,
    /// Clear the deprecation marker. Param: id.
    pub template_delete_deprecation: String,
    /// Upsert one version's deprecation marker. Params: id, version,
    /// deprecated_at, deprecated_by, reason.
    pub template_upsert_version_deprecation: String,
    /// Every version deprecation of a template. Param: id.
    pub template_select_version_deprecations: String,
    /// Clear one version's deprecation marker. Params: id, version.
    pub template_delete_version_deprecation: String,
    /// Clear every version deprecation of a template. Param: id.
    pub template_delete_version_deprecations_all: String,
    /// Record one test-bundle run. Params: id, version, recorded_at, body.
    pub template_insert_test: String,
    /// A template's test runs, newest first. Params: id, limit.
    pub template_select_tests: String,
    /// One version's test runs, newest first. Params: id, version, limit.
    pub template_select_tests_version: String,
    /// Keep the newest runs of one version. Params: id, version, id, version, keep.
    pub template_prune_tests: String,
    /// Delete one version's runs. Params: id, version.
    pub template_delete_tests_version: String,
    /// Delete every run of a template. Param: id.
    pub template_delete_tests_all: String,
    /// Every version of one template. Param: id.
    pub template_select_id_all: String,
    /// Every result of one template with its version. Param: id.
    pub template_select_tests_all: String,
    /// Take the write lock on one version's row, so a label move and a new
    /// test result for it serialize. Params: id, version.
    pub template_lock_version: String,
    /// Every channel pointer with its evidence. Param: id.
    pub template_select_tag_records: String,
    /// One server setting. Param: key.
    pub meta_select: String,
    /// Upsert one server setting. Params: key, value, updated_at.
    pub meta_upsert: String,
    /// Insert a setting that is not there yet. Params: key, value, updated_at.
    pub meta_insert_new: String,
    /// Replace a setting holding an expected value. Params: value, updated_at, key, expected.
    pub meta_replace: String,
    /// Remove one server setting. Param: key.
    pub meta_delete: String,
    pub meta_list: String,
    /// The database's own clock, in epoch microseconds (`now_us`). Leases and
    /// expiry decisions read it so every replica compares against one clock.
    pub db_now: String,
    /// Every member's advertised capabilities (`instance_id`, `capabilities`).
    pub instance_capabilities: String,
    /// The dialect these statements were built for. Needed by the one query that
    /// cannot be a fixed string: the local-output listing pushes its filter and
    /// `LIMIT` into SQL (#587), so the placeholder style has to be known at call
    /// time. See [`Stmts::local_output_query`].
    pub dialect: Dialect,
}

impl Stmts {
    pub fn new(dialect: Dialect) -> Self {
        match dialect {
            Dialect::Postgres => Self::postgres(),
            Dialect::Sqlite => Self::sqlite(),
        }
    }

    /// Build the local-output listing query for `filter`, returning the SQL and
    /// the `dataset_id` / `pipeline` binds in order.
    ///
    /// Bounded on purpose. `faucet_local_outputs` is deliberately never purged
    /// (rows outlive their files, kept as `expired`), so it only grows for the
    /// life of a deployment. A `SELECT body FROM …` with no predicate would make
    /// every console listing and every hourly sweep decode the whole table —
    /// O(all-outputs-ever) memory on a long-lived `serve`. So the filter's three
    /// clauses and the row cap go into SQL, where the indexes on
    /// `last_written_at` / `dataset_id` can serve them.
    ///
    /// The clauses are exact mirrors of
    /// [`ledger::matches`](crate::local_outputs::ledger::matches) — equality and
    /// `IS NULL`, nothing interpretive — which is what makes pushing `LIMIT` down
    /// safe: SQL cannot return a row the shared predicate would then drop, so the
    /// cap can never under-fill a page. The predicate still runs afterwards as a
    /// redundant check, and `local_output_backends_agree` pins the two together.
    pub fn local_output_query(
        &self,
        filter: &crate::local_outputs::LocalOutputFilter,
    ) -> (String, Vec<String>) {
        let mut sql = String::from("SELECT body FROM faucet_local_outputs");
        let mut binds: Vec<String> = Vec::new();
        let mut clauses: Vec<String> = Vec::new();
        if !filter.include_deleted {
            // The big win: expired rows accumulate forever and every bulk scope
            // ignores them, so they must not be read at all.
            clauses.push("deleted_at IS NULL".to_string());
        }
        if let Some(dataset_id) = &filter.dataset_id {
            binds.push(dataset_id.clone());
            clauses.push(format!("dataset_id={}", self.placeholder(binds.len())));
        }
        if let Some(pipeline) = &filter.pipeline {
            binds.push(pipeline.clone());
            clauses.push(format!("pipeline={}", self.placeholder(binds.len())));
        }
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        // `path` breaks ties so a limited page is identical on both backends —
        // `last_written_at` alone leaves tie order engine-defined.
        sql.push_str(" ORDER BY last_written_at DESC, path ASC");
        if filter.limit > 0 {
            sql.push_str(&format!(" LIMIT {}", filter.limit));
        }
        (sql, binds)
    }

    /// Build the usage listing query for `filter`: the SQL and its binds in
    /// order. Same rationale as [`Stmts::local_output_query`] — `faucet_usage`
    /// is never purged, so the window / pipeline clauses and the cap go into
    /// SQL where the `recorded_at` / `(pipeline, recorded_at)` indexes serve
    /// them. The clauses mirror [`UsageFilter::matches`](crate::usage::UsageFilter::matches)
    /// exactly (half-open `[since, until)`, equality on pipeline), and the
    /// predicate still runs on the decoded rows so the two cannot drift.
    pub fn usage_query(&self, filter: &crate::usage::UsageFilter) -> (String, Vec<String>) {
        let mut sql = String::from("SELECT body FROM faucet_usage");
        let mut binds: Vec<String> = Vec::new();
        let mut clauses: Vec<String> = Vec::new();
        if let Some(since) = filter.since {
            binds.push(fmt_ts(since));
            clauses.push(format!("recorded_at >= {}", self.placeholder(binds.len())));
        }
        if let Some(until) = filter.until {
            binds.push(fmt_ts(until));
            clauses.push(format!("recorded_at < {}", self.placeholder(binds.len())));
        }
        if let Some(pipeline) = &filter.pipeline {
            binds.push(pipeline.clone());
            clauses.push(format!("pipeline={}", self.placeholder(binds.len())));
        }
        if let Some(tenant) = &filter.tenant {
            binds.push(tenant.clone());
            clauses.push(format!("tenant={}", self.placeholder(binds.len())));
        }
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY recorded_at DESC, run_id ASC, row_id ASC");
        sql.push_str(&format!(" LIMIT {}", sql_limit(usage_limit(filter))));
        (sql, binds)
    }

    /// Build the catalog dataset listing query (#789 SERVE-50): the kind
    /// filter, the keyset cursor and (without a substring filter, which runs
    /// on the decoded rows) one row past the page are pushed into SQL, so a
    /// page does not load the whole never-purged table. The Rust pass in
    /// `catalog::filter_datasets` re-applies every clause.
    pub fn catalog_dataset_query(
        &self,
        filter: &crate::serve::history::catalog::CatalogListFilter,
    ) -> (String, Vec<String>) {
        let mut sql = self.catalog_select_datasets.clone();
        let mut binds: Vec<String> = Vec::new();
        let mut clauses: Vec<String> = Vec::new();
        if let Some(kind) = &filter.kind {
            binds.push(kind.clone());
            clauses.push(format!("kind={}", self.placeholder(binds.len())));
        }
        if let Some(q) = &filter.q {
            binds.push(like_contains(q));
            clauses.push(format!(
                "lower(uri) LIKE {} ESCAPE '\\'",
                self.placeholder(binds.len())
            ));
        }
        if let Some((ts, id)) = filter
            .cursor
            .as_deref()
            .and_then(crate::serve::history::catalog::decode_cursor)
        {
            let ts = fmt_ts(ts);
            binds.push(ts.clone());
            let a = self.placeholder(binds.len());
            binds.push(ts);
            let b = self.placeholder(binds.len());
            binds.push(id);
            let c = self.placeholder(binds.len());
            clauses.push(format!(
                "(last_seen < {a} OR (last_seen = {b} AND id < {c}))"
            ));
        }
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY last_seen DESC, id DESC");
        if filter.cursor.as_deref().is_none_or(|c| c.contains('~')) {
            sql.push_str(&format!(" LIMIT {}", sql_limit(filter.limit.max(1) + 1)));
        }
        (sql, binds)
    }

    /// `SELECT COUNT(*)` of the datasets `filter.kind` matches, for a first page whose rows were limited.
    pub fn catalog_count_query(
        &self,
        filter: &crate::serve::history::catalog::CatalogListFilter,
    ) -> (String, Vec<String>) {
        let mut binds: Vec<String> = Vec::new();
        let mut clauses: Vec<String> = Vec::new();
        if let Some(kind) = &filter.kind {
            binds.push(kind.clone());
            clauses.push(format!("kind={}", self.placeholder(binds.len())));
        }
        if let Some(q) = &filter.q {
            binds.push(like_contains(q));
            clauses.push(format!(
                "lower(uri) LIKE {} ESCAPE '\\'",
                self.placeholder(binds.len())
            ));
        }
        let mut sql = String::from("SELECT COUNT(*) AS n FROM faucet_catalog_datasets");
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        (sql, binds)
    }

    /// Build the change-request listing query for `filter` (#703): clauses
    /// mirror [`ChangeListFilter::matches`](crate::serve::changes::ChangeListFilter::matches)
    /// exactly, pushed into SQL so a never-purged table is not scanned whole.
    pub fn change_query(
        &self,
        filter: &crate::serve::changes::ChangeListFilter,
    ) -> (String, Vec<String>) {
        let mut sql = String::from("SELECT body FROM faucet_serve_changes");
        let mut binds: Vec<String> = Vec::new();
        let mut clauses: Vec<String> = Vec::new();
        if let Some(status) = filter.status {
            binds.push(status.as_str().to_string());
            clauses.push(format!("status={}", self.placeholder(binds.len())));
        }
        if let Some(kind) = filter.kind {
            binds.push(kind.as_str().to_string());
            clauses.push(format!("kind={}", self.placeholder(binds.len())));
        }
        if let Some(requester) = &filter.requester {
            binds.push(requester.clone());
            clauses.push(format!("requester={}", self.placeholder(binds.len())));
        }
        if let Some(tenant) = &filter.tenant {
            binds.push(tenant.clone());
            clauses.push(format!("tenant={}", self.placeholder(binds.len())));
        }
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY created_at DESC, id ASC");
        sql.push_str(&format!(" LIMIT {}", sql_limit(change_limit(filter))));
        (sql, binds)
    }

    /// How many fixed binds [`Stmts::list`] takes before the label clauses.
    pub const LIST_BINDS: usize = 16;

    /// The run-listing query: [`Stmts::list`]'s sixteen binds, then the
    /// clauses only some filters need — dataset, name substring and pool
    /// (#998), one per label filter (#958) — then the `LIMIT` bind. Returns
    /// the SQL and the extra binds, in bind order.
    pub fn list_query(&self, filter: &crate::serve::history::ListFilter) -> (String, Vec<String>) {
        let (mut sql, binds) = self.filter_clauses(self.list.clone(), filter);
        sql.push_str(&format!(
            " ORDER BY submitted_at DESC, run_id DESC LIMIT {}",
            self.placeholder(Self::LIST_BINDS + 1 + binds.len())
        ));
        (sql, binds)
    }

    /// The per-status count over the same filter as [`Stmts::list_query`]
    /// (#998): its sixteen binds (pass the cursor ones as NULL), then the
    /// extra binds; no `LIMIT`.
    pub fn count_query(&self, filter: &crate::serve::history::ListFilter) -> (String, Vec<String>) {
        let base = self
            .list
            .replacen("SELECT body FROM", "SELECT status, COUNT(*) AS n FROM", 1);
        let (mut sql, binds) = self.filter_clauses(base, filter);
        sql.push_str(" GROUP BY status");
        (sql, binds)
    }

    fn filter_clauses(
        &self,
        mut sql: String,
        filter: &crate::serve::history::ListFilter,
    ) -> (String, Vec<String>) {
        let mut binds = Vec::new();
        let next = |binds: &mut Vec<String>, v: String| {
            binds.push(v);
            self.placeholder(Self::LIST_BINDS + binds.len())
        };
        // LIKE prefilters cheaply; the JSON test matches as `RunRecord::touches_dataset` does.
        if let Some(id) = filter.dataset_id.as_deref() {
            // A run touches a dataset when an invocation's usage record names
            // it, an invocation names it as the dataset it wrote (a topology
            // node), or the event store recorded a write of it (the id there
            // is the one the run's own record derives from a URI), so the run
            // list and the dataset events agree (#1190, DSTRIG-L3). Each use
            // has its own binds: SQLite's placeholders are positional.
            let like_usage = next(&mut binds, dataset_like(id));
            let exact_usage = next(&mut binds, id.to_string());
            let json_usage = match self.dialect {
                Dialect::Postgres => format!(
                    "body::jsonb @> jsonb_build_object('invocations', jsonb_build_array(\
                     jsonb_build_object('usage', jsonb_build_object('dataset_id', {exact_usage}::text))))"
                ),
                Dialect::Sqlite => format!(
                    "EXISTS (SELECT 1 FROM json_each(body, '$.invocations') \
                     WHERE json_extract(value, '$.usage.dataset_id') = {exact_usage})"
                ),
            };
            let like_named = next(&mut binds, dataset_like(id));
            let exact_named = next(&mut binds, id.to_string());
            let json_named = match self.dialect {
                Dialect::Postgres => format!(
                    "body::jsonb @> jsonb_build_object('invocations', jsonb_build_array(\
                     jsonb_build_object('dataset', jsonb_build_object('dataset_id', {exact_named}::text))))"
                ),
                Dialect::Sqlite => format!(
                    "EXISTS (SELECT 1 FROM json_each(body, '$.invocations') \
                     WHERE json_extract(value, '$.dataset.dataset_id') = {exact_named})"
                ),
            };
            let recorded = next(&mut binds, id.to_string());
            sql.push_str(&format!(
                " AND ((body LIKE {like_usage} AND {json_usage}) \
                 OR (body LIKE {like_named} AND {json_named}) \
                 OR run_id IN (SELECT run_id FROM faucet_serve_dataset_events WHERE dataset_id = {recorded}))"
            ));
        }
        // A run a `dataset_updated` trigger started from this upstream run:
        // an exact element of the body's `upstream_runs` (#1184).
        if let Some(id) = filter.upstream_run.as_deref() {
            let like = next(&mut binds, upstream_like(id));
            let exact = next(&mut binds, id.to_string());
            let json = match self.dialect {
                Dialect::Postgres => format!(
                    "body LIKE {like} ESCAPE '\\' AND body::jsonb @> jsonb_build_object('upstream_runs', \
                     jsonb_build_array({exact}::text))"
                ),
                Dialect::Sqlite => format!(
                    "body LIKE {like} ESCAPE '\\' AND EXISTS (SELECT 1 FROM json_each(body, '$.upstream_runs') \
                     WHERE value = {exact})"
                ),
            };
            // Every run a dataset trigger starts carries the reserved
            // `trigger_depth` label, so the label index answers which runs to
            // look at; runs whose label rows are not complete yet (repaired at
            // startup) are still scanned, so none is missed. The scan of every
            // body is gone (#1190, DSTRIG-L20).
            sql.push_str(&format!(
                " AND (run_id IN (SELECT run_id FROM faucet_serve_run_labels WHERE key = 'trigger_depth') \
                 OR labels_v IS NULL) AND {json}"
            ));
        }
        // Case-sensitive substring on the run's title, without LIKE wildcards.
        if let Some(n) = filter.name_contains.as_deref() {
            let a = next(&mut binds, n.to_string());
            let b = next(&mut binds, n.to_string());
            let has = |hay: &str, p: &str| match self.dialect {
                Dialect::Postgres => format!("position({p}::text in {hay}) > 0"),
                Dialect::Sqlite => format!("instr({hay}, {p}) > 0"),
            };
            sql.push_str(&format!(
                " AND ({} OR (name IS NULL AND run_id IN (SELECT run_id FROM \
                 faucet_serve_run_labels WHERE key = 'pipeline' AND {})))",
                has("name", &a),
                has("value", &b)
            ));
        }
        if let Some(pool) = filter.pool.as_deref() {
            let p = next(&mut binds, pool.to_string());
            let cast = if matches!(self.dialect, Dialect::Postgres) {
                "::text"
            } else {
                ""
            };
            sql.push_str(&format!(" AND COALESCE(pool, 'default') = {p}{cast}"));
        }
        for f in &filter.labels {
            let key = next(&mut binds, f.key.clone());
            match &f.value {
                Some(v) => {
                    let value = next(&mut binds, v.clone());
                    sql.push_str(&format!(
                        " AND run_id IN (SELECT run_id FROM faucet_serve_run_labels \
                         WHERE key = {key} AND value = {value})"
                    ));
                }
                None => sql.push_str(&format!(
                    " AND run_id IN (SELECT run_id FROM faucet_serve_run_labels WHERE key = {key})"
                )),
            }
        }
        (sql, binds)
    }

    /// The per-status count of change requests matching `filter` (#998): the
    /// clauses of [`Stmts::change_query`] without its order and limit.
    pub fn change_count_query(
        &self,
        filter: &crate::serve::changes::ChangeListFilter,
    ) -> (String, Vec<String>) {
        let (sql, binds) = self.change_query(filter);
        let head = sql.split(" ORDER BY ").next().unwrap_or_default().replacen(
            "SELECT body FROM",
            "SELECT status, COUNT(*) AS n FROM",
            1,
        );
        (format!("{head} GROUP BY status"), binds)
    }

    /// Sets the statement timeout (bind: milliseconds, as text) for the
    /// transaction a lease statement runs in. `None` where the engine has no
    /// such setting (SQLite waits on its busy timeout).
    pub fn lease_statement_timeout(&self) -> Option<&'static str> {
        match self.dialect {
            Dialect::Postgres => Some("SELECT set_config('statement_timeout', $1, true)"),
            Dialect::Sqlite => None,
        }
    }

    /// Owner and status of `runs` runs and `shards` shards in one statement
    /// (binds: run ids…, then a run id and shard id per shard). A run row
    /// has an empty `shard_id`.
    pub fn leases_lost_query(&self, runs: usize, shards: usize) -> String {
        let mut n = 0usize;
        let mut next = || {
            n += 1;
            self.placeholder(n)
        };
        let mut parts = Vec::with_capacity(2);
        if runs > 0 {
            let ids: Vec<String> = (0..runs).map(|_| next()).collect();
            parts.push(format!(
                "SELECT run_id, '' AS shard_id, owner, status, claim FROM faucet_serve_runs \
                 WHERE run_id IN ({})",
                ids.join(",")
            ));
        }
        if shards > 0 {
            let pairs: Vec<String> = (0..shards)
                .map(|_| {
                    let run = next();
                    format!("(run_id={run} AND shard_id={})", next())
                })
                .collect();
            parts.push(format!(
                "SELECT run_id, shard_id, owner, status, claim FROM faucet_serve_shards WHERE {}",
                pairs.join(" OR ")
            ));
        }
        parts.join(" UNION ALL ")
    }

    /// [`insert_run_log`](Self::insert_run_log) for `rows` lines in one
    /// statement (binds per row: run_id, seq, ts, level, line, attrs).
    pub fn insert_run_logs_query(&self, rows: usize) -> String {
        let mut n = 0usize;
        let tuples: Vec<String> = (0..rows)
            .map(|_| {
                let marks: Vec<String> = (0..6)
                    .map(|_| {
                        n += 1;
                        self.placeholder(n)
                    })
                    .collect();
                format!("({})", marks.join(","))
            })
            .collect();
        format!(
            "INSERT INTO faucet_serve_run_logs (run_id, seq, ts, level, line, attrs) VALUES {} \
             ON CONFLICT (run_id, seq) DO NOTHING",
            tuples.join(",")
        )
    }

    /// `renew_leases` leaving out `skip` ids (binds: lease, owner, ids…).
    pub fn renew_leases_except_query(&self, skip: usize) -> String {
        if skip == 0 {
            return self.renew_leases.clone();
        }
        let ids: Vec<String> = (0..skip).map(|i| self.placeholder(i + 3)).collect();
        format!(
            "{} AND run_id NOT IN ({})",
            self.renew_leases,
            ids.join(",")
        )
    }

    /// A multi-row shard insert of `rows` rows (binds per row: run_id,
    /// shard_id, descriptor, size_estimate). No `ON CONFLICT`: a split inserts
    /// into a run with no shard rows, so a conflict is a broken invariant.
    pub fn insert_shards_query(&self, rows: usize) -> String {
        let values: Vec<String> = (0..rows)
            .map(|r| {
                let p: Vec<String> = (1..=4).map(|c| self.placeholder(r * 4 + c)).collect();
                format!("({},'pending','0')", p.join(","))
            })
            .collect();
        format!(
            "INSERT INTO faucet_serve_shards \
             (run_id, shard_id, descriptor, size_estimate, status, attempt) VALUES {}",
            values.join(",")
        )
    }

    /// `select_orphans` without this instance's own runs except `forgotten`
    /// ids (binds: now, owner, ids…).
    pub fn peer_orphans_query(&self, forgotten: usize) -> String {
        let owner = self.placeholder(2);
        let mut keep = format!("owner IS NULL OR owner <> {owner}");
        if forgotten > 0 {
            let ids: Vec<String> = (0..forgotten).map(|i| self.placeholder(i + 3)).collect();
            keep.push_str(&format!(" OR run_id IN ({})", ids.join(",")));
        }
        format!("{} AND ({keep})", self.select_orphans)
    }

    /// The dialect's positional placeholder for the `n`-th (1-based) bind.
    fn placeholder(&self, n: usize) -> String {
        match self.dialect {
            Dialect::Postgres => format!("${n}"),
            Dialect::Sqlite => "?".to_string(),
        }
    }

    fn postgres() -> Self {
        Self {
            callbacks: CallbackStmts::new(Dialect::Postgres),
            datasets: DatasetStmts::new(Dialect::Postgres),
            upsert: "INSERT INTO faucet_serve_runs \
                (run_id,name,status,submitted_at,finished_at,idempotency_key,owner,lease_expires_at,body,pool,\
                submitted_by) \
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) \
                ON CONFLICT (run_id) DO UPDATE SET \
                name=excluded.name,status=excluded.status,submitted_at=excluded.submitted_at,\
                finished_at=excluded.finished_at,idempotency_key=excluded.idempotency_key,\
                owner=excluded.owner,lease_expires_at=excluded.lease_expires_at,\
                body=excluded.body,pool=excluded.pool,\
                submitted_by=COALESCE(excluded.submitted_by,faucet_serve_runs.submitted_by)"
                .into(),
            insert_new: "INSERT INTO faucet_serve_runs \
                (run_id,name,status,submitted_at,finished_at,idempotency_key,owner,lease_expires_at,body,pool,\
                submitted_by) \
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT (run_id) DO NOTHING"
                .into(),
            update_run: "UPDATE faucet_serve_runs SET name=$2,status=$3,submitted_at=$4,\
                finished_at=$5,idempotency_key=$6,owner=$7,lease_expires_at=$8,body=$9,pool=$10,\
                submitted_by=COALESCE($11,submitted_by) \
                WHERE run_id=$1"
                .into(),
            select_body: "SELECT body FROM faucet_serve_runs WHERE run_id=$1".into(),
            select_run_owner: "SELECT owner, status, claim FROM faucet_serve_runs WHERE run_id=$1".into(),
            select_shard_owner: "SELECT owner, status, claim FROM faucet_serve_shards \
                WHERE run_id=$1 AND shard_id=$2"
                .into(),
            select_status: "SELECT status FROM faucet_serve_runs WHERE run_id=$1".into(),
            select_submitted: "SELECT submitted_at FROM faucet_serve_runs WHERE run_id=$1".into(),
            delete: "DELETE FROM faucet_serve_runs WHERE run_id=$1".into(),
            // Casts make the parameter types explicit so `$n IS NULL` cannot trip
            // Postgres' "could not determine data type of parameter" check.
            list: "SELECT body FROM faucet_serve_runs \
                WHERE ($1::text IS NULL OR position(',' || status || ',' in $2::text) > 0) \
                AND ($3::text IS NULL OR name = $4::text) \
                AND ($5::text IS NULL OR submitted_at >= $6::text) \
                AND ($7::text IS NULL OR submitted_at <= $8::text) \
                AND ($9::text IS NULL OR (submitted_at < $10::text \
                    OR (submitted_at = $11::text AND run_id < $12::text))) \
                AND ($13::text IS NULL OR run_id IN \
                    (SELECT run_id FROM faucet_tenant_runs WHERE tenant = $14::text)) \
                AND ($15::text IS NULL OR submitted_by = $16::text)"
                .into(),
            purge_runs: "DELETE FROM faucet_serve_runs \
                WHERE status IN ('completed','failed','cancelled') \
                AND finished_at IS NOT NULL AND finished_at < $1"
                .into(),
            purge_idem: "DELETE FROM faucet_serve_idem WHERE claimed_at < $1".into(),
            select_orphans: "SELECT body, owner, lease_expires_at FROM faucet_serve_runs \
                WHERE status IN ('queued','running') \
                AND (lease_expires_at IS NULL OR lease_expires_at < $1)"
                .into(),
            fail_orphan: "UPDATE faucet_serve_runs SET status=$1, finished_at=$2, owner=$3, \
                lease_expires_at=$4, body=$5 WHERE run_id=$6 \
                AND status IN ('queued','running') \
                AND (lease_expires_at IS NULL OR lease_expires_at < $7)"
                .into(),
            renew_leases: "UPDATE faucet_serve_runs SET lease_expires_at = $1 \
                WHERE owner = $2 AND status IN ('queued','running')"
                .into(),
            insert_idem: "INSERT INTO faucet_serve_idem (key,run_id,fingerprint,claimed_at,phase) \
                VALUES ($1,$2,$3,$4,'claimed') ON CONFLICT (key) DO NOTHING"
                .into(),
            select_idem: "SELECT run_id,fingerprint,claimed_at,phase FROM faucet_serve_idem WHERE key=$1"
                .into(),
            takeover_idem: "UPDATE faucet_serve_idem \
                SET run_id=$1,fingerprint=$2,claimed_at=$3,phase='claimed',request_digest=NULL \
                WHERE key=$4 AND claimed_at=$5"
                .into(),
            delete_idem_by_run: "DELETE FROM faucet_serve_idem WHERE run_id=$1".into(),
            select_pending: "SELECT run_id, body, submitted_at FROM faucet_serve_runs \
                WHERE status = 'pending' \
                AND strpos($1, ',' || COALESCE(pool, 'default') || ',') > 0 \
                AND (submitted_at, run_id) > ($2, $3) \
                ORDER BY submitted_at, run_id LIMIT $4"
                .into(),
            pending_by_pool: "SELECT COALESCE(pool, 'default') AS pool, COUNT(*) AS n \
                FROM faucet_serve_runs WHERE status = 'pending' \
                GROUP BY COALESCE(pool, 'default')"
                .into(),
            stranded_pending: "SELECT body FROM faucet_serve_runs \
                WHERE status = 'pending' AND submitted_at < $1 \
                AND strpos($2, ',' || COALESCE(pool, 'default') || ',') = 0"
                .into(),
            fail_pending: "UPDATE faucet_serve_runs \
                SET status = 'failed', finished_at = $1, body = $2 \
                WHERE run_id = $3 AND status = 'pending'"
                .into(),
            claim_one: "UPDATE faucet_serve_runs \
                SET owner = $1, status = 'running', lease_expires_at = $2, body = $3, \
                    claim = $4, claim_started = NULL \
                WHERE run_id = $5 AND status = 'pending'"
                .into(),
            reclaim_select: "SELECT body, owner, lease_expires_at, claim, claim_started FROM faucet_serve_runs \
                WHERE status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < $1)"
                .into(),
            // Preserve `cancel_requested` across a requeue (audit #321 M7): a
            // cross-instance cancel acknowledged while the owner was partitioned
            // must survive re-queueing so the next owner still honours it, rather
            // than the run silently running to completion despite the cancel.
            reclaim_requeue: "UPDATE faucet_serve_runs \
                SET status = 'pending', owner = NULL, lease_expires_at = NULL, \
                    claim = NULL, claim_started = NULL, body = $1 \
                WHERE run_id = $2 AND status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < $3)"
                .into(),
            reclaim_fail: "UPDATE faucet_serve_runs \
                SET status = 'failed', finished_at = $1, body = $2, owner = NULL, \
                    claim = NULL, claim_started = NULL \
                WHERE run_id = $3 AND status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < $4)"
                .into(),
            // Status-fenced (audit #321 L5): only finalize a still-non-terminal
            // record, so a stale zombie execution that shares the same owner (a
            // lease-lapse re-claim by the same instance) can never overwrite the
            // terminal record written by the live execution. First finalizer wins.
            release_owned: "UPDATE faucet_serve_runs \
                SET status = 'pending', owner = NULL, lease_expires_at = NULL, \
                    claim = NULL, claim_started = NULL, body = $1 \
                WHERE run_id = $2 AND owner = $3 AND claim IS NOT DISTINCT FROM $4 \
                AND status = 'running'"
                .into(),
            finalize_owned: "UPDATE faucet_serve_runs \
                SET status = $1, finished_at = $2, lease_expires_at = $3, body = $4 \
                WHERE run_id = $5 AND owner = $6 AND claim IS NOT DISTINCT FROM $7 \
                AND status NOT IN ('completed','failed','cancelled')"
                .into(),
            cancel_pending: "UPDATE faucet_serve_runs \
                SET status = 'cancelled', finished_at = $1, body = $2 \
                WHERE run_id = $3 AND status = 'pending'"
                .into(),
            request_cancel: "UPDATE faucet_serve_runs \
                SET cancel_requested = $1 WHERE run_id = $2 AND status IN ('running','sharded')"
                .into(),
            cancel_pending_shards: "UPDATE faucet_serve_shards \
                SET status = 'cancelled', finished_at = $1, datasets = '[]' \
                WHERE run_id = $2 AND status = 'pending'"
                .into(),
            trigger_edge_init: "INSERT INTO faucet_serve_trigger_edges (trigger_name, ordinal, armed) \
                VALUES ($1, $2, '1') ON CONFLICT (trigger_name) DO NOTHING"
                .into(),
            trigger_edge_rise: format!(
                "UPDATE faucet_serve_trigger_edges \
                 SET ordinal = CAST(CAST(ordinal AS BIGINT) + 1 AS TEXT), armed = '0' \
                 WHERE trigger_name = $1 AND armed = '1' AND {} RETURNING ordinal",
                is_count(Dialect::Postgres, "ordinal")
            ),
            trigger_edge_armed: "SELECT ordinal FROM faucet_serve_trigger_edges \
                WHERE trigger_name = $1 AND armed = '1'"
                .into(),
            trigger_edge_rearm: "UPDATE faucet_serve_trigger_edges SET armed = '1' \
                WHERE trigger_name = $1 AND armed = '0'"
                .into(),
            trigger_edge_retract: "UPDATE faucet_serve_trigger_edges \
                SET ordinal = CAST(CAST(ordinal AS BIGINT) - 1 AS TEXT), armed = '1' \
                WHERE trigger_name = $1 AND ordinal = $2 AND armed = '0' \
                AND (confirmed IS NULL OR confirmed <> ordinal)"
                .into(),
            trigger_edge_current: "SELECT ordinal FROM faucet_serve_trigger_edges \
                WHERE trigger_name = $1 AND armed = '0'"
                .into(),
            trigger_edge_confirm: "UPDATE faucet_serve_trigger_edges SET confirmed = $1 \
                WHERE trigger_name = $2 AND ordinal = $3 AND armed = '0'"
                .into(),
            trigger_edge_pending: "SELECT ordinal FROM faucet_serve_trigger_edges \
                WHERE trigger_name = $1 AND armed = '0' \
                AND (confirmed IS NULL OR confirmed <> ordinal)"
                .into(),
            cancel_flagged_pending_shards: "UPDATE faucet_serve_shards \
                SET status = 'cancelled', finished_at = $1, datasets = '[]' \
                WHERE status = 'pending' AND run_id IN \
                (SELECT run_id FROM faucet_serve_runs \
                WHERE status IN ('running', 'sharded') AND cancel_requested IS NOT NULL)"
                .into(),
            start_owned: "UPDATE faucet_serve_runs SET body = $1, lease_expires_at = $2, claim_started = '1' \
                WHERE run_id = $3 AND owner = $4 AND claim IS NOT DISTINCT FROM $5 \
                AND status = 'running'"
                .into(),
            coordinate_flip: "UPDATE faucet_serve_runs SET status = 'sharded', body = $1 \
                WHERE run_id = $2 AND owner = $3 AND claim IS NOT DISTINCT FROM $4 \
                AND status = 'running' AND cancel_requested IS NULL"
                .into(),
            coordination_state: "SELECT owner, status, cancel_requested, claim FROM faucet_serve_runs \
                WHERE run_id = $1"
                .into(),
            shards_exist: "SELECT run_id FROM faucet_serve_shards WHERE run_id = $1 LIMIT 1".into(),
            pending_cancellations: "SELECT run_id FROM faucet_serve_runs \
                WHERE status = 'running' AND owner = $1 AND cancel_requested IS NOT NULL"
                .into(),
            heartbeat_instance: "INSERT INTO faucet_serve_instances \
                (instance_id, started_at, last_heartbeat, listen, max_concurrent, in_flight) \
                VALUES ($1,$2,$3,$4,$5,$6) \
                ON CONFLICT (instance_id) DO UPDATE SET \
                last_heartbeat = excluded.last_heartbeat, listen = excluded.listen, \
                max_concurrent = excluded.max_concurrent, in_flight = excluded.in_flight"
                .into(),
            heartbeat_caps: "INSERT INTO faucet_serve_instance_caps \
                (instance_id, state_format, pools, capabilities, clock_offset_ms) \
                VALUES ($1,$2,$3,$4,$5) ON CONFLICT (instance_id) DO UPDATE SET \
                state_format = excluded.state_format, pools = excluded.pools, \
                capabilities = excluded.capabilities, clock_offset_ms = excluded.clock_offset_ms"
                .into(),
            live_instances: "SELECT i.instance_id, i.started_at, i.last_heartbeat, i.listen, \
                i.max_concurrent, i.in_flight, c.state_format, c.pools, c.capabilities, c.clock_offset_ms \
                FROM faucet_serve_instances i \
                LEFT JOIN faucet_serve_instance_caps c ON c.instance_id = i.instance_id \
                WHERE i.last_heartbeat >= $1"
                .into(),
            prune_instances: "DELETE FROM faucet_serve_instances WHERE last_heartbeat < $1".into(),
            prune_instance_caps: "DELETE FROM faucet_serve_instance_caps \
                WHERE instance_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_instances i \
                    WHERE i.instance_id = faucet_serve_instance_caps.instance_id)"
                .into(),
            insert_shard: "INSERT INTO faucet_serve_shards \
                (run_id, shard_id, descriptor, size_estimate, status, attempt) \
                VALUES ($1,$2,$3,$4,'pending','0') \
                ON CONFLICT (run_id, shard_id) DO NOTHING"
                .into(),
            claim_shards_select: format!(
                "SELECT s.run_id, s.shard_id, s.descriptor, r.body, -({size}) AS size_key \
                 FROM faucet_serve_shards s JOIN faucet_serve_runs r ON r.run_id = s.run_id \
                 WHERE s.status = 'pending' AND r.cancel_requested IS NULL \
                 AND strpos($1, ',' || COALESCE(r.pool, 'default') || ',') > 0 \
                 AND (-({size}), s.run_id, s.shard_id) > ($2, $3, $4) \
                 ORDER BY size_key, s.run_id, s.shard_id \
                 LIMIT $5",
                size = total_cast(Dialect::Postgres, "s.size_estimate")
            ),
            claim_shard_one: "UPDATE faucet_serve_shards \
                SET owner = $1, status = 'running', lease_expires_at = $2, \
                    claim = $3, claim_started = NULL \
                WHERE run_id = $4 AND shard_id = $5 AND status = 'pending'"
                .into(),
            renew_shard_leases: "UPDATE faucet_serve_shards SET lease_expires_at = $1 \
                WHERE owner = $2 AND status = 'running'"
                .into(),
            reclaim_shards_select: "SELECT run_id, shard_id, attempt, owner, lease_expires_at, claim, claim_started \
                FROM faucet_serve_shards \
                WHERE status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < $1)"
                .into(),
            reclaim_shard_requeue: "UPDATE faucet_serve_shards \
                SET status = 'pending', owner = NULL, lease_expires_at = NULL, \
                    claim = NULL, claim_started = NULL, attempt = $1 \
                WHERE run_id = $2 AND shard_id = $3 AND status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < $4)"
                .into(),
            reclaim_shard_fail: "UPDATE faucet_serve_shards \
                SET status = 'failed', finished_at = $1, datasets = '[]', owner = NULL, \
                    claim = NULL, claim_started = NULL \
                WHERE run_id = $2 AND shard_id = $3 AND status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < $4)"
                .into(),
            finalize_shard: "UPDATE faucet_serve_shards \
                SET status = $1, finished_at = $2, datasets = $3 \
                WHERE run_id = $4 AND shard_id = $5 AND owner = $6 \
                AND claim IS NOT DISTINCT FROM $7 AND status = 'running'"
                .into(),
            release_shard: "UPDATE faucet_serve_shards \
                SET status = 'pending', owner = NULL, lease_expires_at = NULL, \
                    claim = NULL, claim_started = NULL \
                WHERE run_id = $1 AND shard_id = $2 AND owner = $3 \
                AND claim IS NOT DISTINCT FROM $4 AND status = 'running'"
                .into(),
            shard_progress: "SELECT status, COUNT(*) AS n FROM faucet_serve_shards \
                WHERE run_id = $1 GROUP BY status"
                .into(),
            pending_shard_cancellations: "SELECT DISTINCT s.run_id \
                FROM faucet_serve_shards s \
                JOIN faucet_serve_runs r ON r.run_id = s.run_id \
                WHERE s.owner = $1 AND s.status = 'running' \
                AND r.cancel_requested IS NOT NULL"
                .into(),
            select_sharded_parents: "SELECT r.run_id FROM faucet_serve_runs r \
                WHERE r.status = 'sharded' AND r.run_id > $1 \
                AND EXISTS (SELECT 1 FROM faucet_serve_shards s WHERE s.run_id = r.run_id) \
                AND NOT EXISTS (SELECT 1 FROM faucet_serve_shards s WHERE s.run_id = r.run_id \
                    AND s.status NOT IN ('completed','failed','cancelled')) \
                ORDER BY r.run_id LIMIT $2"
                .into(),
            finalize_sharded_parent: "UPDATE faucet_serve_runs \
                SET status = $1, finished_at = $2, body = $3 \
                WHERE run_id = $4 AND status = 'sharded'"
                .into(),
            start_shard: "UPDATE faucet_serve_shards \
                SET lease_expires_at = $1, claim_started = '1' \
                WHERE run_id = $2 AND shard_id = $3 AND owner = $4 \
                AND claim IS NOT DISTINCT FROM $5 AND status = 'running'"
                .into(),
            claims_held_runs: "SELECT run_id, claim FROM faucet_serve_runs \
                WHERE owner = $1 AND status = 'running' AND claim IS NOT NULL"
                .into(),
            claims_held_shards: "SELECT run_id, shard_id, claim FROM faucet_serve_shards \
                WHERE owner = $1 AND status = 'running' AND claim IS NOT NULL"
                .into(),
            confirm_idem: "UPDATE faucet_serve_idem SET claimed_at = $1, phase = 'confirmed' \
                WHERE key = $2 AND run_id = $3"
                .into(),
            takeover_idem_in_doubt: "UPDATE faucet_serve_idem \
                SET run_id=$1,fingerprint=$2,claimed_at=$3,phase='claimed',request_digest=NULL \
                WHERE key=$4 AND claimed_at=$5 AND phase='claimed'"
                .into(),
            idem_set_digest: "UPDATE faucet_serve_idem SET request_digest = $1 \
                WHERE key = $2 AND run_id = $3"
                .into(),
            idem_by_digest: "SELECT run_id FROM faucet_serve_idem \
                WHERE key = $1 AND request_digest = run_id || ':' || $2 AND claimed_at > $3"
                .into(),
            run_exists: "SELECT run_id FROM faucet_serve_runs WHERE run_id = $1".into(),
            delete_shards_by_run: "DELETE FROM faucet_serve_shards WHERE run_id = $1".into(),
            purge_orphan_shards: "DELETE FROM faucet_serve_shards \
                WHERE run_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_runs r \
                    WHERE r.run_id = faucet_serve_shards.run_id)"
                .into(),
            insert_audit: "INSERT INTO faucet_serve_audit \
                (id, ts, principal, role, action, run_id, config_fingerprint, source_ip, result, \
                target, detail) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)"
                .into(),
            purge_audit: "DELETE FROM faucet_serve_audit WHERE ts < $1".into(),
            get_audit: "SELECT a.id AS id, ts, principal, role, action, run_id, \
                config_fingerprint, source_ip, result, a.target AS target, a.detail AS detail, \
                t.tenant AS tenant \
                FROM faucet_serve_audit a LEFT JOIN faucet_serve_audit_tenants t ON t.id = a.id \
                WHERE a.id = $1"
                .into(),
            insert_audit_tenant: "INSERT INTO faucet_serve_audit_tenants (id, tenant) \
                VALUES ($1,$2) ON CONFLICT (id) DO NOTHING"
                .into(),
            purge_audit_tenants: "DELETE FROM faucet_serve_audit_tenants \
                WHERE id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_audit a \
                    WHERE a.id = faucet_serve_audit_tenants.id)"
                .into(),
            insert_run_log: "INSERT INTO faucet_serve_run_logs \
                (run_id, seq, ts, level, line, attrs) VALUES ($1,$2,$3,$4,$5,$6) \
                ON CONFLICT (run_id, seq) DO NOTHING"
                .into(),
            list_run_logs: "SELECT seq, ts, level, line, attrs FROM faucet_serve_run_logs \
                WHERE run_id = $1 AND seq <> $2 AND ($3::text IS NULL OR seq > $4::text) \
                ORDER BY seq ASC LIMIT $5"
                .into(),
            run_log_truncated: "SELECT 1 FROM faucet_serve_run_logs \
                WHERE run_id = $1 AND seq = $2 LIMIT 1"
                .into(),
            purge_run_logs: "DELETE FROM faucet_serve_run_logs WHERE ts < $1".into(),
            log_ship_touch: "INSERT INTO faucet_serve_log_ship (run_id, total_seq) \
                VALUES ($1,$2) ON CONFLICT (run_id) DO UPDATE SET total_seq = \
                CASE WHEN excluded.total_seq > faucet_serve_log_ship.total_seq \
                THEN excluded.total_seq ELSE faucet_serve_log_ship.total_seq END"
                .into(),
            log_ship_select_all: LOG_SHIP_SELECT.into(),
            log_ship_select_pending: format!(
                "{LOG_SHIP_SELECT} WHERE delivered_seq IS NULL OR total_seq > delivered_seq \
                OR NOT ({}) OR NOT ({})",
                valid_seq(Dialect::Postgres, "delivered_seq"),
                valid_seq(Dialect::Postgres, "total_seq"),
            ),
            log_ship_select_one: format!("{LOG_SHIP_SELECT} WHERE run_id = $1"),
            log_ship_lock: "SELECT lease_expires_at FROM faucet_serve_log_ship \
                WHERE run_id = $1 AND owner = $2 FOR UPDATE"
                .into(),
            log_ship_active_run: "SELECT 1 FROM faucet_serve_runs WHERE run_id = $1 \
                AND status NOT IN ('completed', 'failed', 'cancelled')"
                .into(),
            log_ship_claim: "UPDATE faucet_serve_log_ship SET owner = $1, lease_expires_at = $2 \
                WHERE run_id = $3 AND (owner IS NULL OR owner = $4 \
                OR lease_expires_at IS NULL OR lease_expires_at < $5)"
                .into(),
            log_ship_ack: "UPDATE faucet_serve_log_ship SET delivered_seq = $1, \
                delivered_at = $2, last_attempt_at = $3, last_error = NULL, \
                failing_since = NULL, notified = REPLACE(COALESCE(notified, ''), 'f', '') \
                WHERE run_id = $4 AND owner = $5 \
                AND (delivered_seq IS NULL OR delivered_seq < $6)"
                .into(),
            log_ship_fail: "UPDATE faucet_serve_log_ship SET last_error = $1, \
                last_attempt_at = $2, failing_since = COALESCE(failing_since, $3) \
                WHERE run_id = $4 AND owner = $5"
                .into(),
            log_ship_release: "UPDATE faucet_serve_log_ship SET owner = NULL, \
                lease_expires_at = NULL WHERE run_id = $1 AND owner = $2"
                .into(),
            log_ship_add_dropped: format!(
                "UPDATE faucet_serve_log_ship SET dropped = {} WHERE run_id = $2",
                add_to_count(Dialect::Postgres, "dropped", "$1::bigint")
            ),
            log_ship_repair_delivered: format!(
                "UPDATE faucet_serve_log_ship SET delivered_seq = $1, \
                 delivered_at = $2, dropped = {} \
                 WHERE run_id = $4 AND owner = $5 \
                 AND delivered_seq = $6",
                add_to_count(Dialect::Postgres, "dropped", "$3::bigint")
            ),
            log_ship_repair_total: "UPDATE faucet_serve_log_ship SET total_seq = $1 \
                WHERE run_id = $2 AND owner = $3 AND total_seq = $4"
                .into(),
            log_ship_clear_lease: "UPDATE faucet_serve_log_ship SET lease_expires_at = NULL \
                WHERE run_id = $1 AND lease_expires_at = $2"
                .into(),
            log_ship_notified: "UPDATE faucet_serve_log_ship SET notified = $1 WHERE run_id = $2"
                .into(),
            log_ship_delete: "DELETE FROM faucet_serve_log_ship WHERE run_id = $1".into(),
            log_writer_mark: format!(
                "INSERT INTO faucet_serve_log_writers \
                 (run_id, instance, persisted_seq, updated_at) VALUES ($1,$2,$3,$4) \
                 ON CONFLICT (run_id, instance) DO UPDATE SET persisted_seq = \
                 CASE WHEN NOT {} \
                 OR excluded.persisted_seq > faucet_serve_log_writers.persisted_seq \
                 THEN excluded.persisted_seq ELSE faucet_serve_log_writers.persisted_seq END, \
                 updated_at = excluded.updated_at",
                valid_seq(Dialect::Postgres, "faucet_serve_log_writers.persisted_seq")
            ),
            log_writer_done: "DELETE FROM faucet_serve_log_writers \
                WHERE run_id = $1 AND instance = $2"
                .into(),
            log_writer_delete: "DELETE FROM faucet_serve_log_writers WHERE run_id = $1".into(),
            log_writer_floor: "SELECT instance, persisted_seq FROM faucet_serve_log_writers \
                WHERE run_id = $1 AND updated_at >= $2"
                .into(),
            run_log_stats: "SELECT COUNT(*) AS n, \
                CAST(COALESCE(SUM(OCTET_LENGTH(line)), 0) AS BIGINT) AS b, \
                MIN(seq) AS lo, MAX(seq) AS hi FROM faucet_serve_run_logs \
                WHERE run_id = $1 AND seq <> $2 AND ($3::text IS NULL OR seq > $4::text) \
                AND ($5::text IS NULL OR seq <= $6::text) AND "
                .to_string()
                + &valid_seq(Dialect::Postgres, "seq"),
            has_damaged_run_logs: format!(
                "SELECT 1 FROM faucet_serve_run_logs WHERE run_id = $1 AND NOT {} LIMIT 1",
                valid_seq(Dialect::Postgres, "seq")
            ),
            delete_damaged_run_logs: format!(
                "DELETE FROM faucet_serve_run_logs WHERE run_id = $1 AND seq <> $2 AND NOT {}",
                valid_seq(Dialect::Postgres, "seq")
            ),
            run_log_valid_range: format!(
                "SELECT COUNT(*) AS n, MAX(seq) AS hi FROM faucet_serve_run_logs \
                 WHERE run_id = $1 AND seq <> $2 AND {}",
                valid_seq(Dialect::Postgres, "seq")
            ),
            delete_run_logs_through: "DELETE FROM faucet_serve_run_logs \
                WHERE run_id = $1 AND seq <= $2 AND seq <> $3"
                .into(),
            catalog_select_dataset: "SELECT body FROM faucet_catalog_datasets WHERE id=$1".into(),
            catalog_lock_dataset: "UPDATE faucet_catalog_datasets SET id=id WHERE id=$1".into(),
            local_output_select: "SELECT body FROM faucet_local_outputs WHERE id=$1".into(),
            local_output_upsert: "INSERT INTO faucet_local_outputs \
                (id, path, dataset_id, pipeline, last_written_at, deleted_at, body) \
                VALUES ($1,$2,$3,$4,$5,$6,$7) \
                ON CONFLICT (id) DO UPDATE SET path=excluded.path, \
                dataset_id=excluded.dataset_id, pipeline=excluded.pipeline, \
                last_written_at=excluded.last_written_at, deleted_at=excluded.deleted_at, \
                body=excluded.body"
                .into(),
            local_output_mark_deleted: "UPDATE faucet_local_outputs \
                SET deleted_at=$2, body=$3 WHERE id=$1"
                .into(),
            usage_insert: "INSERT INTO faucet_usage \
                (run_id, row_id, pipeline, recorded_at, body, tenant) VALUES ($1,$2,$3,$4,$5,$6) \
                ON CONFLICT (run_id, row_id) DO NOTHING"
                .into(),
            change_upsert: "INSERT INTO faucet_serve_changes \
                (id, kind, status, requester, created_at, expires_at, body, tenant) \
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8) \
                ON CONFLICT (id) DO UPDATE SET kind=excluded.kind, status=excluded.status, \
                requester=excluded.requester, created_at=excluded.created_at, \
                expires_at=excluded.expires_at, body=excluded.body, tenant=excluded.tenant"
                .into(),
            change_select: "SELECT body FROM faucet_serve_changes WHERE id=$1".into(),
            change_lock: "UPDATE faucet_serve_changes SET id=id WHERE id=$1".into(),
            change_transition: "UPDATE faucet_serve_changes SET status=$1, expires_at=$2, \
                body=$3 WHERE id=$4 AND status=$5"
                .into(),
            change_transition_from: "UPDATE faucet_serve_changes SET status=$1, expires_at=$2, \
                body=$3 WHERE id=$4 AND status=$5 AND body=$6"
                .into(),
            change_delete: "DELETE FROM faucet_serve_changes WHERE id=$1".into(),
            usage_delete_run: "DELETE FROM faucet_usage WHERE run_id=$1".into(),
            usage_delete_tenant: "DELETE FROM faucet_usage WHERE tenant=$1".into(),
            tenant_upsert: "INSERT INTO faucet_tenants (id, updated_at, body) \
                VALUES ($1,$2,$3) \
                ON CONFLICT (id) DO UPDATE SET updated_at=excluded.updated_at, body=excluded.body"
                .into(),
            tenant_insert_new: "INSERT INTO faucet_tenants (id, updated_at, body) \
                VALUES ($1,$2,$3) ON CONFLICT (id) DO NOTHING"
                .into(),
            tenant_replace: "UPDATE faucet_tenants SET updated_at=$1, body=$2 \
                WHERE id=$3 AND body=$4"
                .into(),
            tenant_select: "SELECT body FROM faucet_tenants WHERE id=$1".into(),
            tenant_list: "SELECT body FROM faucet_tenants ORDER BY id".into(),
            tenant_delete: "DELETE FROM faucet_tenants WHERE id=$1".into(),
            tenant_delete_connections: "DELETE FROM faucet_tenant_connections WHERE tenant=$1"
                .into(),
            tenant_delete_sessions: "DELETE FROM faucet_connect_sessions WHERE tenant=$1".into(),
            tenant_delete_runs: "DELETE FROM faucet_tenant_runs WHERE tenant=$1".into(),
            tenant_delete_state_refs: "DELETE FROM faucet_tenant_state_refs WHERE tenant=$1"
                .into(),
            tenant_delete_schedules: "DELETE FROM faucet_serve_schedules WHERE tenant=$1".into(),
            schedule_insert: "INSERT INTO faucet_serve_schedules (name, tenant, updated_at, body) \
                VALUES ($1,$2,$3,$4) ON CONFLICT (name) DO NOTHING"
                .into(),
            schedule_replace: "UPDATE faucet_serve_schedules SET tenant=$1, updated_at=$2, \
                body=$3 WHERE name=$4 AND body=$5"
                .into(),
            schedule_select: "SELECT body FROM faucet_serve_schedules WHERE name=$1".into(),
            schedule_list: "SELECT body FROM faucet_serve_schedules ORDER BY name".into(),
            schedule_stamps: "SELECT name, updated_at || '~' || CAST(length(body) AS TEXT) AS stamp \
                FROM faucet_serve_schedules ORDER BY name"
                .into(),
            schedule_delete: "DELETE FROM faucet_serve_schedules WHERE name=$1".into(),
            tenant_delete_feed_tokens: "DELETE FROM faucet_feed_tokens WHERE feed IN (SELECT uid FROM faucet_feeds WHERE tenant=$1)"
                .into(),
            tenant_delete_feeds: "DELETE FROM faucet_feeds WHERE tenant=$1"
                .into(),
            feed_insert: "INSERT INTO faucet_feeds (feed_key, uid, tenant, updated_at, body) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (feed_key) DO NOTHING"
                .into(),
            feed_tenant_lock: "SELECT id FROM faucet_tenants WHERE id=$1 FOR UPDATE".into(),
            feed_tenant_bodies: "SELECT body FROM faucet_feeds WHERE tenant=$1".into(),
            feed_replace: "UPDATE faucet_feeds SET updated_at=$1, body=$2 WHERE feed_key=$3 AND body=$4"
                .into(),
            feed_select: "SELECT body FROM faucet_feeds WHERE feed_key=$1"
                .into(),
            feed_list: "SELECT body FROM faucet_feeds ORDER BY feed_key"
                .into(),
            feed_count: "SELECT COUNT(*) FROM faucet_feeds"
                .into(),
            feed_delete_tokens: "DELETE FROM faucet_feed_tokens WHERE feed IN (SELECT uid FROM faucet_feeds WHERE feed_key=$1)"
                .into(),
            feed_delete: "DELETE FROM faucet_feeds WHERE feed_key=$1"
                .into(),
            feed_remove_tokens: "DELETE FROM faucet_feed_tokens WHERE feed=$1"
                .into(),
            feed_remove: "DELETE FROM faucet_feeds WHERE feed_key=$1 AND body=$2"
                .into(),
            feed_token_insert: "INSERT INTO faucet_feed_tokens (id, feed, updated_at, body) VALUES ($1,$2,$3,$4) ON CONFLICT (id) DO NOTHING"
                .into(),
            feed_token_delete: "DELETE FROM faucet_feed_tokens WHERE id=$1 AND body=$2"
                .into(),
            feed_token_replace: "UPDATE faucet_feed_tokens SET updated_at=$1, body=$2 WHERE id=$3 AND body=$4"
                .into(),
            feed_token_list: "SELECT body FROM faucet_feed_tokens WHERE feed=$1 ORDER BY id"
                .into(),
            feed_token_list_all: "SELECT body FROM faucet_feed_tokens ORDER BY id"
                .into(),
            connection_replace: "UPDATE faucet_tenant_connections SET status=$1, updated_at=$2, \
                body=$3 WHERE tenant=$4 AND name=$5 AND updated_at=$6"
                .into(),
            connection_upsert: "INSERT INTO faucet_tenant_connections \
                (tenant, name, status, updated_at, body) VALUES ($1,$2,$3,$4,$5) \
                ON CONFLICT (tenant, name) DO UPDATE SET status=excluded.status, \
                updated_at=excluded.updated_at, body=excluded.body"
                .into(),
            connection_insert_new: "WITH t AS (SELECT id FROM faucet_tenants \
                WHERE id=$6 FOR KEY SHARE) \
                INSERT INTO faucet_tenant_connections \
                (tenant, name, status, updated_at, body) SELECT $1,$2,$3,$4,$5 FROM t \
                ON CONFLICT (tenant, name) DO NOTHING"
                .into(),
            connection_upsert_in_tenant: "WITH t AS (SELECT id FROM faucet_tenants \
                WHERE id=$6 FOR KEY SHARE) \
                INSERT INTO faucet_tenant_connections \
                (tenant, name, status, updated_at, body) SELECT $1,$2,$3,$4,$5 FROM t \
                ON CONFLICT (tenant, name) DO UPDATE SET status=excluded.status, \
                updated_at=excluded.updated_at, body=excluded.body"
                .into(),
            connection_select: "SELECT body FROM faucet_tenant_connections \
                WHERE tenant=$1 AND name=$2"
                .into(),
            connection_list: "SELECT body FROM faucet_tenant_connections \
                WHERE tenant=$1 ORDER BY name"
                .into(),
            connection_delete: "DELETE FROM faucet_tenant_connections \
                WHERE tenant=$1 AND name=$2"
                .into(),
            session_insert: "INSERT INTO faucet_connect_sessions (state, tenant, expires_at, body) \
                VALUES ($1,$2,$3,$4)"
                .into(),
            session_purge: "DELETE FROM faucet_connect_sessions WHERE expires_at < $1".into(),
            session_take: "DELETE FROM faucet_connect_sessions WHERE state=$1 RETURNING body"
                .into(),
            tenant_run_link: "INSERT INTO faucet_tenant_runs (run_id, tenant) VALUES ($1,$2) \
                ON CONFLICT (run_id) DO UPDATE SET tenant=excluded.tenant"
                .into(),
            run_secrets_put: "INSERT INTO faucet_serve_run_secrets (run_id, stored_at, sealed) \
                VALUES ($1,$2,$3) ON CONFLICT (run_id) DO UPDATE \
                SET stored_at=excluded.stored_at, sealed=excluded.sealed"
                .into(),
            run_secrets_get: "SELECT sealed FROM faucet_serve_run_secrets WHERE run_id=$1".into(),
            run_secrets_delete: "DELETE FROM faucet_serve_run_secrets WHERE run_id=$1".into(),
            budget_init: "INSERT INTO faucet_serve_run_budgets \
                (run_id, records, bytes, last_records, last_bytes, updated_at) \
                VALUES ($1,0,0,0,0,$2) ON CONFLICT (run_id) DO NOTHING"
                .into(),
            budget_grant: "UPDATE faucet_serve_run_budgets SET \
                last_records = GREATEST(LEAST($2, $3 - records), 0), \
                records = GREATEST(LEAST(records + $2, $3), records), \
                last_bytes = GREATEST(LEAST($4, $5 - bytes), 0), \
                bytes = GREATEST(LEAST(bytes + $4, $5), bytes), \
                updated_at = $6 \
                WHERE run_id=$1 RETURNING records, bytes, last_records, last_bytes"
                .into(),
            budget_give_back: "UPDATE faucet_serve_run_budgets SET \
                records = GREATEST(records - $2, 0), bytes = GREATEST(bytes - $3, 0), \
                updated_at = $4 WHERE run_id=$1"
                .into(),
            budget_spent: "SELECT records, bytes FROM faucet_serve_run_budgets WHERE run_id=$1"
                .into(),
            budget_delete: "DELETE FROM faucet_serve_run_budgets WHERE run_id=$1".into(),
            purge_orphan_budgets: "DELETE FROM faucet_serve_run_budgets \
                WHERE run_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_runs r \
                    WHERE r.run_id = faucet_serve_run_budgets.run_id)"
                .into(),
            policy_version_insert: "INSERT INTO faucet_policy_versions \
                (scope, version, created_at, body) VALUES ($1,$2,$3,$4) \
                ON CONFLICT (scope, version) DO NOTHING"
                .into(),
            policy_versions: "SELECT body FROM faucet_policy_versions WHERE scope=$1 \
                ORDER BY version DESC LIMIT $2"
                .into(),
            policy_version_get: "SELECT body FROM faucet_policy_versions \
                WHERE scope=$1 AND version=$2"
                .into(),
            policy_versions_delete: "DELETE FROM faucet_policy_versions WHERE scope=$1".into(),
            sealed_params_purge: "DELETE FROM faucet_serve_run_secrets WHERE EXISTS \
                (SELECT 1 FROM faucet_serve_runs r \
                    WHERE r.run_id = faucet_serve_run_secrets.run_id \
                    AND r.status IN ('completed','failed','cancelled')) \
                OR (stored_at < $1 AND run_id IS NOT NULL AND NOT EXISTS \
                    (SELECT 1 FROM faucet_serve_runs r \
                        WHERE r.run_id = faucet_serve_run_secrets.run_id))"
                .into(),
            tenant_run_delete: "DELETE FROM faucet_tenant_runs WHERE run_id=$1".into(),
            purge_orphan_tenant_runs: "DELETE FROM faucet_tenant_runs \
                WHERE run_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_runs r \
                    WHERE r.run_id = faucet_tenant_runs.run_id)"
                .into(),
            run_label_insert: "INSERT INTO faucet_serve_run_labels (run_id, key, value) \
                VALUES ($1,$2,$3) \
                ON CONFLICT (run_id, key) DO UPDATE SET value=excluded.value"
                .into(),
            run_label_insert_missing: "INSERT INTO faucet_serve_run_labels (run_id, key, value) \
                VALUES ($1,$2,$3) ON CONFLICT (run_id, key) DO NOTHING"
                .into(),
            run_labels_exist: "SELECT 1 FROM faucet_serve_run_labels WHERE run_id=$1 LIMIT 1"
                .into(),
            run_labels_delete: "DELETE FROM faucet_serve_run_labels WHERE run_id=$1".into(),
            run_labels_mark: "UPDATE faucet_serve_runs SET labels_v='1' WHERE run_id=$1".into(),
            purge_orphan_run_labels: "DELETE FROM faucet_serve_run_labels \
                WHERE run_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_runs r \
                    WHERE r.run_id = faucet_serve_run_labels.run_id)"
                .into(),
            state_ref_insert: "INSERT INTO faucet_tenant_state_refs (tenant, state_key, body) \
                VALUES ($1,$2,$3) ON CONFLICT (tenant, state_key) DO NOTHING"
                .into(),
            state_ref_select: "SELECT body FROM faucet_tenant_state_refs \
                WHERE tenant=$1 ORDER BY state_key"
                .into(),
            catalog_upsert_dataset: "INSERT INTO faucet_catalog_datasets \
                (id, uri, kind, last_seen, body) VALUES ($1,$2,$3,$4,$5) \
                ON CONFLICT (id) DO UPDATE SET uri=excluded.uri, kind=excluded.kind, \
                last_seen=excluded.last_seen, body=excluded.body"
                .into(),
            catalog_select_datasets: "SELECT body FROM faucet_catalog_datasets".into(),
            catalog_insert_schema_version: "INSERT INTO faucet_catalog_schema_versions \
                (dataset_id, version, recorded_at, body) VALUES ($1,$2,$3,$4) \
                ON CONFLICT (dataset_id, version) DO NOTHING"
                .into(),
            catalog_insert_dataset_skeleton: "INSERT INTO faucet_catalog_datasets \
                (id, uri, kind, last_seen, body) VALUES ($1,$2,$3,$4,$5) \
                ON CONFLICT (id) DO NOTHING"
                .into(),
            catalog_select_schema_version: "SELECT body FROM faucet_catalog_schema_versions \
                WHERE dataset_id=$1 AND version=$2"
                .into(),
            catalog_replace_schema_version: "UPDATE faucet_catalog_schema_versions \
                SET recorded_at=$1, body=$2 WHERE dataset_id=$3 AND version=$4"
                .into(),
            catalog_select_schema_versions: format!(
                "SELECT body FROM faucet_catalog_schema_versions \
                 WHERE dataset_id=$1 ORDER BY {} ASC",
                total_cast(Dialect::Postgres, "version")
            ),
            catalog_prune_schema_versions: format!(
                "DELETE FROM faucet_catalog_schema_versions \
                 WHERE dataset_id=$1 AND {} <= $2",
                total_cast(Dialect::Postgres, "version")
            ),
            catalog_upsert_edge: "INSERT INTO faucet_catalog_edges \
                (src_id, dst_id, last_seen, body) VALUES ($1,$2,$3,$4) \
                ON CONFLICT (src_id, dst_id) DO UPDATE SET \
                last_seen=excluded.last_seen, body=excluded.body"
                .into(),
            catalog_select_edges: "SELECT body FROM faucet_catalog_edges \
                ORDER BY last_seen DESC, src_id, dst_id"
                .into(),
            catalog_select_edge: "SELECT body FROM faucet_catalog_edges \
                WHERE src_id=$1 AND dst_id=$2"
                .into(),
            catalog_insert_stat: "INSERT INTO faucet_catalog_stats \
                (dataset_id, recorded_at, run_id, records) VALUES ($1,$2,$3,$4) \
                ON CONFLICT (dataset_id, recorded_at) DO NOTHING"
                .into(),
            catalog_select_stats: "SELECT recorded_at, run_id, records \
                FROM faucet_catalog_stats WHERE dataset_id=$1 \
                ORDER BY recorded_at DESC LIMIT $2"
                .into(),
            catalog_prune_stats: "DELETE FROM faucet_catalog_stats \
                WHERE dataset_id=$1 AND recorded_at NOT IN (\
                    SELECT recorded_at FROM faucet_catalog_stats WHERE dataset_id=$2 \
                    ORDER BY recorded_at DESC LIMIT $3)"
                .into(),
            catalog_insert_profile: "INSERT INTO faucet_catalog_profiles \
                (dataset_id, recorded_at, run_id, body) VALUES ($1,$2,$3,$4) \
                ON CONFLICT (dataset_id, recorded_at) DO NOTHING"
                .into(),
            catalog_select_profiles: "SELECT body FROM faucet_catalog_profiles \
                WHERE dataset_id=$1 ORDER BY recorded_at DESC LIMIT $2"
                .into(),
            catalog_prune_profiles: "DELETE FROM faucet_catalog_profiles \
                WHERE dataset_id=$1 AND recorded_at NOT IN (\
                    SELECT recorded_at FROM faucet_catalog_profiles WHERE dataset_id=$2 \
                    ORDER BY recorded_at DESC LIMIT $3)"
                .into(),
            catalog_upsert_config_snapshot: "INSERT INTO faucet_config_snapshots \
                (pipeline, recorded_at, faucet_version, body) VALUES ($1,$2,$3,$4) \
                ON CONFLICT (pipeline) DO UPDATE SET recorded_at=excluded.recorded_at, \
                faucet_version=excluded.faucet_version, body=excluded.body"
                .into(),
            catalog_select_config_snapshot:
                "SELECT body FROM faucet_config_snapshots WHERE pipeline=$1".into(),
            catalog_delete_edge: "DELETE FROM faucet_catalog_edges WHERE src_id=$1 AND dst_id=$2"
                .into(),
            catalog_delete_dataset: "DELETE FROM faucet_catalog_datasets WHERE id=$1".into(),
            catalog_delete_dataset_versions:
                "DELETE FROM faucet_catalog_schema_versions WHERE dataset_id=$1".into(),
            catalog_delete_dataset_stats: "DELETE FROM faucet_catalog_stats WHERE dataset_id=$1"
                .into(),
            catalog_delete_dataset_profiles:
                "DELETE FROM faucet_catalog_profiles WHERE dataset_id=$1".into(),
            catalog_delete_run_stats: "DELETE FROM faucet_catalog_stats WHERE run_id=$1".into(),
            catalog_delete_run_profiles: "DELETE FROM faucet_catalog_profiles WHERE run_id=$1"
                .into(),
            catalog_select_snapshot_pipelines: "SELECT pipeline FROM faucet_config_snapshots".into(),
            catalog_delete_config_snapshot:
                "DELETE FROM faucet_config_snapshots WHERE pipeline=$1".into(),
            template_insert: "INSERT INTO faucet_templates \
                (id, version, name, created_at, body) VALUES ($1,$2,$3,$4,$5)"
                .into(),
            template_select_version:
                "SELECT body FROM faucet_templates WHERE id=$1 AND version=$2".into(),
            template_select_latest: format!(
                "SELECT body FROM faucet_templates WHERE id=$1 ORDER BY {} DESC LIMIT 1",
                total_cast(Dialect::Postgres, "version")
            ),
            template_select_all: "SELECT body FROM faucet_templates".into(),
            template_versions: format!(
                "SELECT version FROM faucet_templates WHERE id=$1 ORDER BY {} DESC",
                total_cast(Dialect::Postgres, "version")
            ),
            template_delete_version: "DELETE FROM faucet_templates WHERE id=$1 AND version=$2"
                .into(),
            template_delete_all: "DELETE FROM faucet_templates WHERE id=$1".into(),
            template_upsert_tag: "INSERT INTO faucet_template_tags \
                (id, tag, version, updated_at, evidence) VALUES ($1,$2,$3,$4,$5) \
                ON CONFLICT (id, tag) DO UPDATE SET version=excluded.version, \
                updated_at=excluded.updated_at, evidence=excluded.evidence"
                .into(),
            template_select_tags: "SELECT tag, version FROM faucet_template_tags \
                WHERE id=$1 ORDER BY tag"
                .into(),
            template_delete_tag: "DELETE FROM faucet_template_tags WHERE id=$1 AND tag=$2".into(),
            template_delete_tags_all: "DELETE FROM faucet_template_tags WHERE id=$1".into(),
            template_delete_tags_for_version:
                "DELETE FROM faucet_template_tags WHERE id=$1 AND version=$2".into(),
            template_max_launch_seq: format!(
                "SELECT COALESCE(MAX({}), 0) AS v FROM faucet_template_launches WHERE id=$1",
                total_cast(Dialect::Postgres, "seq")
            ),
            template_insert_launch: "INSERT INTO faucet_template_launches \
                (id, seq, version, launched_at, launched_by, evidence) VALUES ($1,$2,$3,$4,$5,$6)"
                .into(),
            template_select_launches: format!(
                "SELECT seq, version, launched_at, launched_by, evidence \
                 FROM faucet_template_launches WHERE id=$1 ORDER BY {} DESC",
                total_cast(Dialect::Postgres, "seq")
            ),
            template_delete_launches_all: "DELETE FROM faucet_template_launches WHERE id=$1".into(),
            template_delete_launches_for_version:
                "DELETE FROM faucet_template_launches WHERE id=$1 AND version=$2".into(),
            template_upsert_deprecation: "INSERT INTO faucet_template_deprecations \
                (id, deprecated_at, deprecated_by, reason) VALUES ($1,$2,$3,$4) \
                ON CONFLICT (id) DO UPDATE SET deprecated_at=excluded.deprecated_at, \
                deprecated_by=excluded.deprecated_by, reason=excluded.reason"
                .into(),
            template_select_deprecation: "SELECT deprecated_at, deprecated_by, reason \
                FROM faucet_template_deprecations WHERE id=$1"
                .into(),
            template_delete_deprecation: "DELETE FROM faucet_template_deprecations WHERE id=$1"
                .into(),
            template_upsert_version_deprecation: "INSERT INTO faucet_template_version_deprecations \
                (id, version, deprecated_at, deprecated_by, reason) VALUES ($1,$2,$3,$4,$5) \
                ON CONFLICT (id, version) DO UPDATE SET deprecated_at=excluded.deprecated_at, \
                deprecated_by=excluded.deprecated_by, reason=excluded.reason"
                .into(),
            template_select_version_deprecations: format!(
                "SELECT version, deprecated_at, deprecated_by, reason \
                 FROM faucet_template_version_deprecations WHERE id=$1 ORDER BY {} DESC",
                total_cast(Dialect::Postgres, "version")
            ),
            template_delete_version_deprecation:
                "DELETE FROM faucet_template_version_deprecations WHERE id=$1 AND version=$2".into(),
            template_delete_version_deprecations_all:
                "DELETE FROM faucet_template_version_deprecations WHERE id=$1".into(),
            template_insert_test: "INSERT INTO faucet_template_test_results \
                (result_id, id, version, recorded_at, body) VALUES ($1,$2,$3,$4,$5)"
                .into(),
            template_select_tests: "SELECT version, body FROM faucet_template_test_results \
                WHERE id=$1 ORDER BY recorded_at DESC LIMIT $2"
                .into(),
            template_select_tests_version: "SELECT version, body FROM faucet_template_test_results \
                WHERE id=$1 AND version=$2 ORDER BY recorded_at DESC LIMIT $3"
                .into(),
            template_prune_tests: "DELETE FROM faucet_template_test_results \
                WHERE id=$1 AND version=$2 AND recorded_at NOT IN (\
                    SELECT recorded_at FROM faucet_template_test_results \
                    WHERE id=$3 AND version=$4 ORDER BY recorded_at DESC LIMIT $5)"
                .into(),
            template_delete_tests_version:
                "DELETE FROM faucet_template_test_results WHERE id=$1 AND version=$2".into(),
            template_delete_tests_all:
                "DELETE FROM faucet_template_test_results WHERE id=$1".into(),
            template_select_id_all: "SELECT body FROM faucet_templates WHERE id=$1".into(),
            template_select_tests_all: "SELECT version, body FROM faucet_template_test_results \
                WHERE id=$1 ORDER BY recorded_at DESC"
                .into(),
            template_lock_version: "UPDATE faucet_templates SET version=version \
                WHERE id=$1 AND version=$2"
                .into(),
            template_select_tag_records: "SELECT tag, version, evidence FROM faucet_template_tags \
                WHERE id=$1 ORDER BY tag"
                .into(),
            meta_select: "SELECT value FROM faucet_serve_meta WHERE key=$1".into(),
            meta_upsert: "INSERT INTO faucet_serve_meta (key, value, updated_at) \
                VALUES ($1,$2,$3) ON CONFLICT (key) DO UPDATE SET value=excluded.value, \
                updated_at=excluded.updated_at"
                .into(),
            meta_insert_new: "INSERT INTO faucet_serve_meta (key, value, updated_at) \
                VALUES ($1,$2,$3) ON CONFLICT (key) DO NOTHING"
                .into(),
            meta_replace: "UPDATE faucet_serve_meta SET value=$1, updated_at=$2 \
                WHERE key=$3 AND value=$4"
                .into(),
            meta_delete: "DELETE FROM faucet_serve_meta WHERE key=$1".into(),
            meta_list: "SELECT key, updated_at FROM faucet_serve_meta WHERE key LIKE $1 ESCAPE '\\'".into(),
            db_now: "SELECT CAST(extract(epoch FROM clock_timestamp()) * 1000000 AS BIGINT) AS now_us"
                .into(),
            instance_capabilities: "SELECT instance_id, capabilities FROM faucet_serve_instance_caps"
                .into(),
            dialect: Dialect::Postgres,
        }
    }

    fn sqlite() -> Self {
        Self {
            callbacks: CallbackStmts::new(Dialect::Sqlite),
            datasets: DatasetStmts::new(Dialect::Sqlite),
            upsert: "INSERT INTO faucet_serve_runs \
                (run_id,name,status,submitted_at,finished_at,idempotency_key,owner,lease_expires_at,body,pool,\
                submitted_by) \
                VALUES (?,?,?,?,?,?,?,?,?,?,?) \
                ON CONFLICT (run_id) DO UPDATE SET \
                name=excluded.name,status=excluded.status,submitted_at=excluded.submitted_at,\
                finished_at=excluded.finished_at,idempotency_key=excluded.idempotency_key,\
                owner=excluded.owner,lease_expires_at=excluded.lease_expires_at,\
                body=excluded.body,pool=excluded.pool,\
                submitted_by=COALESCE(excluded.submitted_by,faucet_serve_runs.submitted_by)"
                .into(),
            insert_new: "INSERT INTO faucet_serve_runs \
                (run_id,name,status,submitted_at,finished_at,idempotency_key,owner,lease_expires_at,body,pool,\
                submitted_by) \
                VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (run_id) DO NOTHING"
                .into(),
            update_run: "UPDATE faucet_serve_runs SET name=?2,status=?3,submitted_at=?4,\
                finished_at=?5,idempotency_key=?6,owner=?7,lease_expires_at=?8,body=?9,pool=?10,\
                submitted_by=COALESCE(?11,submitted_by) \
                WHERE run_id=?1"
                .into(),
            select_body: "SELECT body FROM faucet_serve_runs WHERE run_id=?".into(),
            select_run_owner: "SELECT owner, status, claim FROM faucet_serve_runs WHERE run_id=?".into(),
            select_shard_owner: "SELECT owner, status, claim FROM faucet_serve_shards \
                WHERE run_id=? AND shard_id=?"
                .into(),
            select_status: "SELECT status FROM faucet_serve_runs WHERE run_id=?".into(),
            select_submitted: "SELECT submitted_at FROM faucet_serve_runs WHERE run_id=?".into(),
            delete: "DELETE FROM faucet_serve_runs WHERE run_id=?".into(),
            list: "SELECT body FROM faucet_serve_runs \
                WHERE (? IS NULL OR instr(?, ',' || status || ',') > 0) \
                AND (? IS NULL OR name = ?) \
                AND (? IS NULL OR submitted_at >= ?) \
                AND (? IS NULL OR submitted_at <= ?) \
                AND (? IS NULL OR (submitted_at < ? \
                    OR (submitted_at = ? AND run_id < ?))) \
                AND (? IS NULL OR run_id IN \
                    (SELECT run_id FROM faucet_tenant_runs WHERE tenant = ?)) \
                AND (? IS NULL OR submitted_by = ?)"
                .into(),
            purge_runs: "DELETE FROM faucet_serve_runs \
                WHERE status IN ('completed','failed','cancelled') \
                AND finished_at IS NOT NULL AND finished_at < ?"
                .into(),
            purge_idem: "DELETE FROM faucet_serve_idem WHERE claimed_at < ?".into(),
            select_orphans: "SELECT body, owner, lease_expires_at FROM faucet_serve_runs \
                WHERE status IN ('queued','running') \
                AND (lease_expires_at IS NULL OR lease_expires_at < ?)"
                .into(),
            fail_orphan: "UPDATE faucet_serve_runs SET status=?, finished_at=?, owner=?, \
                lease_expires_at=?, body=? WHERE run_id=? \
                AND status IN ('queued','running') \
                AND (lease_expires_at IS NULL OR lease_expires_at < ?)"
                .into(),
            renew_leases: "UPDATE faucet_serve_runs SET lease_expires_at = ? \
                WHERE owner = ? AND status IN ('queued','running')"
                .into(),
            insert_idem: "INSERT INTO faucet_serve_idem (key,run_id,fingerprint,claimed_at,phase) \
                VALUES (?,?,?,?,'claimed') ON CONFLICT (key) DO NOTHING"
                .into(),
            select_idem: "SELECT run_id,fingerprint,claimed_at,phase FROM faucet_serve_idem WHERE key=?"
                .into(),
            takeover_idem: "UPDATE faucet_serve_idem \
                SET run_id=?,fingerprint=?,claimed_at=?,phase='claimed',request_digest=NULL \
                WHERE key=? AND claimed_at=?"
                .into(),
            delete_idem_by_run: "DELETE FROM faucet_serve_idem WHERE run_id=?".into(),
            select_pending: "SELECT run_id, body, submitted_at FROM faucet_serve_runs \
                WHERE status = 'pending' \
                AND instr(?, ',' || COALESCE(pool, 'default') || ',') > 0 \
                AND (submitted_at, run_id) > (?, ?) \
                ORDER BY submitted_at, run_id LIMIT ?"
                .into(),
            pending_by_pool: "SELECT COALESCE(pool, 'default') AS pool, COUNT(*) AS n \
                FROM faucet_serve_runs WHERE status = 'pending' \
                GROUP BY COALESCE(pool, 'default')"
                .into(),
            stranded_pending: "SELECT body FROM faucet_serve_runs \
                WHERE status = 'pending' AND submitted_at < ? \
                AND instr(?, ',' || COALESCE(pool, 'default') || ',') = 0"
                .into(),
            fail_pending: "UPDATE faucet_serve_runs \
                SET status = 'failed', finished_at = ?, body = ? \
                WHERE run_id = ? AND status = 'pending'"
                .into(),
            claim_one: "UPDATE faucet_serve_runs \
                SET owner = ?, status = 'running', lease_expires_at = ?, body = ?, \
                    claim = ?, claim_started = NULL \
                WHERE run_id = ? AND status = 'pending'"
                .into(),
            reclaim_select: "SELECT body, owner, lease_expires_at, claim, claim_started FROM faucet_serve_runs \
                WHERE status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < ?)"
                .into(),
            // Preserve `cancel_requested` across a requeue (audit #321 M7).
            reclaim_requeue: "UPDATE faucet_serve_runs \
                SET status = 'pending', owner = NULL, lease_expires_at = NULL, \
                    claim = NULL, claim_started = NULL, body = ? \
                WHERE run_id = ? AND status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < ?)"
                .into(),
            reclaim_fail: "UPDATE faucet_serve_runs \
                SET status = 'failed', finished_at = ?, body = ?, owner = NULL, \
                    claim = NULL, claim_started = NULL \
                WHERE run_id = ? AND status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < ?)"
                .into(),
            // Status-fenced (audit #321 L5): first finalizer wins.
            release_owned: "UPDATE faucet_serve_runs \
                SET status = 'pending', owner = NULL, lease_expires_at = NULL, \
                    claim = NULL, claim_started = NULL, body = ? \
                WHERE run_id = ? AND owner = ? AND claim IS ? \
                AND status = 'running'"
                .into(),
            finalize_owned: "UPDATE faucet_serve_runs \
                SET status = ?, finished_at = ?, lease_expires_at = ?, body = ? \
                WHERE run_id = ? AND owner = ? AND claim IS ? \
                AND status NOT IN ('completed','failed','cancelled')"
                .into(),
            cancel_pending: "UPDATE faucet_serve_runs \
                SET status = 'cancelled', finished_at = ?, body = ? \
                WHERE run_id = ? AND status = 'pending'"
                .into(),
            request_cancel: "UPDATE faucet_serve_runs \
                SET cancel_requested = ? WHERE run_id = ? AND status IN ('running','sharded')"
                .into(),
            cancel_pending_shards: "UPDATE faucet_serve_shards \
                SET status = 'cancelled', finished_at = ?, datasets = '[]' \
                WHERE run_id = ? AND status = 'pending'"
                .into(),
            trigger_edge_init: "INSERT INTO faucet_serve_trigger_edges (trigger_name, ordinal, armed) \
                VALUES (?, ?, '1') ON CONFLICT (trigger_name) DO NOTHING"
                .into(),
            trigger_edge_rise: format!(
                "UPDATE faucet_serve_trigger_edges \
                 SET ordinal = CAST(CAST(ordinal AS INTEGER) + 1 AS TEXT), armed = '0' \
                 WHERE trigger_name = ? AND armed = '1' AND {} RETURNING ordinal",
                is_count(Dialect::Sqlite, "ordinal")
            ),
            trigger_edge_armed: "SELECT ordinal FROM faucet_serve_trigger_edges \
                WHERE trigger_name = ? AND armed = '1'"
                .into(),
            trigger_edge_rearm: "UPDATE faucet_serve_trigger_edges SET armed = '1' \
                WHERE trigger_name = ? AND armed = '0'"
                .into(),
            trigger_edge_retract: "UPDATE faucet_serve_trigger_edges \
                SET ordinal = CAST(CAST(ordinal AS INTEGER) - 1 AS TEXT), armed = '1' \
                WHERE trigger_name = ? AND ordinal = ? AND armed = '0' \
                AND (confirmed IS NULL OR confirmed <> ordinal)"
                .into(),
            trigger_edge_current: "SELECT ordinal FROM faucet_serve_trigger_edges \
                WHERE trigger_name = ? AND armed = '0'"
                .into(),
            trigger_edge_confirm: "UPDATE faucet_serve_trigger_edges SET confirmed = ? \
                WHERE trigger_name = ? AND ordinal = ? AND armed = '0'"
                .into(),
            trigger_edge_pending: "SELECT ordinal FROM faucet_serve_trigger_edges \
                WHERE trigger_name = ? AND armed = '0' \
                AND (confirmed IS NULL OR confirmed <> ordinal)"
                .into(),
            cancel_flagged_pending_shards: "UPDATE faucet_serve_shards \
                SET status = 'cancelled', finished_at = ?, datasets = '[]' \
                WHERE status = 'pending' AND run_id IN \
                (SELECT run_id FROM faucet_serve_runs \
                WHERE status IN ('running', 'sharded') AND cancel_requested IS NOT NULL)"
                .into(),
            start_owned: "UPDATE faucet_serve_runs SET body = ?, lease_expires_at = ?, claim_started = '1' \
                WHERE run_id = ? AND owner = ? AND claim IS ? \
                AND status = 'running'"
                .into(),
            coordinate_flip: "UPDATE faucet_serve_runs SET status = 'sharded', body = ? \
                WHERE run_id = ? AND owner = ? AND claim IS ? \
                AND status = 'running' AND cancel_requested IS NULL"
                .into(),
            coordination_state: "SELECT owner, status, cancel_requested, claim FROM faucet_serve_runs \
                WHERE run_id = ?"
                .into(),
            shards_exist: "SELECT run_id FROM faucet_serve_shards WHERE run_id = ? LIMIT 1".into(),
            pending_cancellations: "SELECT run_id FROM faucet_serve_runs \
                WHERE status = 'running' AND owner = ? AND cancel_requested IS NOT NULL"
                .into(),
            heartbeat_instance: "INSERT INTO faucet_serve_instances \
                (instance_id, started_at, last_heartbeat, listen, max_concurrent, in_flight) \
                VALUES (?,?,?,?,?,?) \
                ON CONFLICT (instance_id) DO UPDATE SET \
                last_heartbeat = excluded.last_heartbeat, listen = excluded.listen, \
                max_concurrent = excluded.max_concurrent, in_flight = excluded.in_flight"
                .into(),
            heartbeat_caps: "INSERT INTO faucet_serve_instance_caps \
                (instance_id, state_format, pools, capabilities, clock_offset_ms) \
                VALUES (?,?,?,?,?) ON CONFLICT (instance_id) DO UPDATE SET \
                state_format = excluded.state_format, pools = excluded.pools, \
                capabilities = excluded.capabilities, clock_offset_ms = excluded.clock_offset_ms"
                .into(),
            live_instances: "SELECT i.instance_id, i.started_at, i.last_heartbeat, i.listen, \
                i.max_concurrent, i.in_flight, c.state_format, c.pools, c.capabilities, c.clock_offset_ms \
                FROM faucet_serve_instances i \
                LEFT JOIN faucet_serve_instance_caps c ON c.instance_id = i.instance_id \
                WHERE i.last_heartbeat >= ?"
                .into(),
            prune_instances: "DELETE FROM faucet_serve_instances WHERE last_heartbeat < ?".into(),
            prune_instance_caps: "DELETE FROM faucet_serve_instance_caps \
                WHERE instance_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_instances i \
                    WHERE i.instance_id = faucet_serve_instance_caps.instance_id)"
                .into(),
            insert_shard: "INSERT INTO faucet_serve_shards \
                (run_id, shard_id, descriptor, size_estimate, status, attempt) \
                VALUES (?,?,?,?,'pending','0') \
                ON CONFLICT (run_id, shard_id) DO NOTHING"
                .into(),
            claim_shards_select: format!(
                "SELECT s.run_id, s.shard_id, s.descriptor, r.body, -({size}) AS size_key \
                 FROM faucet_serve_shards s JOIN faucet_serve_runs r ON r.run_id = s.run_id \
                 WHERE s.status = 'pending' AND r.cancel_requested IS NULL \
                 AND instr(?, ',' || COALESCE(r.pool, 'default') || ',') > 0 \
                 AND (-({size}), s.run_id, s.shard_id) > (?, ?, ?) \
                 ORDER BY size_key, s.run_id, s.shard_id \
                 LIMIT ?",
                size = total_cast(Dialect::Sqlite, "s.size_estimate")
            ),
            claim_shard_one: "UPDATE faucet_serve_shards \
                SET owner = ?, status = 'running', lease_expires_at = ?, \
                    claim = ?, claim_started = NULL \
                WHERE run_id = ? AND shard_id = ? AND status = 'pending'"
                .into(),
            renew_shard_leases: "UPDATE faucet_serve_shards SET lease_expires_at = ? \
                WHERE owner = ? AND status = 'running'"
                .into(),
            reclaim_shards_select: "SELECT run_id, shard_id, attempt, owner, lease_expires_at, claim, claim_started \
                FROM faucet_serve_shards \
                WHERE status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < ?)"
                .into(),
            reclaim_shard_requeue: "UPDATE faucet_serve_shards \
                SET status = 'pending', owner = NULL, lease_expires_at = NULL, \
                    claim = NULL, claim_started = NULL, attempt = ? \
                WHERE run_id = ? AND shard_id = ? AND status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < ?)"
                .into(),
            reclaim_shard_fail: "UPDATE faucet_serve_shards \
                SET status = 'failed', finished_at = ?, datasets = '[]', owner = NULL, \
                    claim = NULL, claim_started = NULL \
                WHERE run_id = ? AND shard_id = ? AND status = 'running' \
                AND (lease_expires_at IS NULL OR lease_expires_at < ?)"
                .into(),
            finalize_shard: "UPDATE faucet_serve_shards \
                SET status = ?, finished_at = ?, datasets = ? \
                WHERE run_id = ? AND shard_id = ? AND owner = ? \
                AND claim IS ? AND status = 'running'"
                .into(),
            release_shard: "UPDATE faucet_serve_shards \
                SET status = 'pending', owner = NULL, lease_expires_at = NULL, \
                    claim = NULL, claim_started = NULL \
                WHERE run_id = ? AND shard_id = ? AND owner = ? \
                AND claim IS ? AND status = 'running'"
                .into(),
            shard_progress: "SELECT status, COUNT(*) AS n FROM faucet_serve_shards \
                WHERE run_id = ? GROUP BY status"
                .into(),
            pending_shard_cancellations: "SELECT DISTINCT s.run_id \
                FROM faucet_serve_shards s \
                JOIN faucet_serve_runs r ON r.run_id = s.run_id \
                WHERE s.owner = ? AND s.status = 'running' \
                AND r.cancel_requested IS NOT NULL"
                .into(),
            select_sharded_parents: "SELECT r.run_id FROM faucet_serve_runs r \
                WHERE r.status = 'sharded' AND r.run_id > $1 \
                AND EXISTS (SELECT 1 FROM faucet_serve_shards s WHERE s.run_id = r.run_id) \
                AND NOT EXISTS (SELECT 1 FROM faucet_serve_shards s WHERE s.run_id = r.run_id \
                    AND s.status NOT IN ('completed','failed','cancelled')) \
                ORDER BY r.run_id LIMIT $2"
                .into(),
            finalize_sharded_parent: "UPDATE faucet_serve_runs \
                SET status = ?, finished_at = ?, body = ? \
                WHERE run_id = ? AND status = 'sharded'"
                .into(),
            start_shard: "UPDATE faucet_serve_shards \
                SET lease_expires_at = ?, claim_started = '1' \
                WHERE run_id = ? AND shard_id = ? AND owner = ? \
                AND claim IS ? AND status = 'running'"
                .into(),
            claims_held_runs: "SELECT run_id, claim FROM faucet_serve_runs \
                WHERE owner = ? AND status = 'running' AND claim IS NOT NULL"
                .into(),
            claims_held_shards: "SELECT run_id, shard_id, claim FROM faucet_serve_shards \
                WHERE owner = ? AND status = 'running' AND claim IS NOT NULL"
                .into(),
            confirm_idem: "UPDATE faucet_serve_idem SET claimed_at = ?, phase = 'confirmed' \
                WHERE key = ? AND run_id = ?"
                .into(),
            takeover_idem_in_doubt: "UPDATE faucet_serve_idem \
                SET run_id=?,fingerprint=?,claimed_at=?,phase='claimed',request_digest=NULL \
                WHERE key=? AND claimed_at=? AND phase='claimed'"
                .into(),
            idem_set_digest: "UPDATE faucet_serve_idem SET request_digest = ? \
                WHERE key = ? AND run_id = ?"
                .into(),
            idem_by_digest: "SELECT run_id FROM faucet_serve_idem \
                WHERE key = ? AND request_digest = run_id || ':' || ? AND claimed_at > ?"
                .into(),
            run_exists: "SELECT run_id FROM faucet_serve_runs WHERE run_id = ?".into(),
            delete_shards_by_run: "DELETE FROM faucet_serve_shards WHERE run_id = ?".into(),
            purge_orphan_shards: "DELETE FROM faucet_serve_shards \
                WHERE run_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_runs r \
                    WHERE r.run_id = faucet_serve_shards.run_id)"
                .into(),
            insert_audit: "INSERT INTO faucet_serve_audit \
                (id, ts, principal, role, action, run_id, config_fingerprint, source_ip, result, \
                target, detail) VALUES (?,?,?,?,?,?,?,?,?,?,?)"
                .into(),
            purge_audit: "DELETE FROM faucet_serve_audit WHERE ts < ?".into(),
            get_audit: "SELECT a.id AS id, ts, principal, role, action, run_id, \
                config_fingerprint, source_ip, result, a.target AS target, a.detail AS detail, \
                t.tenant AS tenant \
                FROM faucet_serve_audit a LEFT JOIN faucet_serve_audit_tenants t ON t.id = a.id \
                WHERE a.id = ?"
                .into(),
            insert_audit_tenant: "INSERT INTO faucet_serve_audit_tenants (id, tenant) \
                VALUES (?,?) ON CONFLICT (id) DO NOTHING"
                .into(),
            purge_audit_tenants: "DELETE FROM faucet_serve_audit_tenants \
                WHERE id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_audit a \
                    WHERE a.id = faucet_serve_audit_tenants.id)"
                .into(),
            insert_run_log: "INSERT INTO faucet_serve_run_logs \
                (run_id, seq, ts, level, line, attrs) VALUES (?,?,?,?,?,?) \
                ON CONFLICT (run_id, seq) DO NOTHING"
                .into(),
            list_run_logs: "SELECT seq, ts, level, line, attrs FROM faucet_serve_run_logs \
                WHERE run_id = ? AND seq <> ? AND (? IS NULL OR seq > ?) \
                ORDER BY seq ASC LIMIT ?"
                .into(),
            run_log_truncated: "SELECT 1 FROM faucet_serve_run_logs \
                WHERE run_id = ? AND seq = ? LIMIT 1"
                .into(),
            purge_run_logs: "DELETE FROM faucet_serve_run_logs WHERE ts < ?".into(),
            log_ship_touch: "INSERT INTO faucet_serve_log_ship (run_id, total_seq) \
                VALUES (?,?) ON CONFLICT (run_id) DO UPDATE SET total_seq = \
                CASE WHEN excluded.total_seq > faucet_serve_log_ship.total_seq \
                THEN excluded.total_seq ELSE faucet_serve_log_ship.total_seq END"
                .into(),
            log_ship_select_all: LOG_SHIP_SELECT.into(),
            log_ship_select_pending: format!(
                "{LOG_SHIP_SELECT} WHERE delivered_seq IS NULL OR total_seq > delivered_seq \
                OR NOT ({}) OR NOT ({})",
                valid_seq(Dialect::Sqlite, "delivered_seq"),
                valid_seq(Dialect::Sqlite, "total_seq"),
            ),
            log_ship_select_one: format!("{LOG_SHIP_SELECT} WHERE run_id = ?"),
            log_ship_lock: "SELECT lease_expires_at FROM faucet_serve_log_ship \
                WHERE run_id = ? AND owner = ?"
                .into(),
            log_ship_active_run: "SELECT 1 FROM faucet_serve_runs WHERE run_id = ? \
                AND status NOT IN ('completed', 'failed', 'cancelled')"
                .into(),
            log_ship_claim: "UPDATE faucet_serve_log_ship SET owner = ?, lease_expires_at = ? \
                WHERE run_id = ? AND (owner IS NULL OR owner = ? \
                OR lease_expires_at IS NULL OR lease_expires_at < ?)"
                .into(),
            log_ship_ack: "UPDATE faucet_serve_log_ship SET delivered_seq = ?, \
                delivered_at = ?, last_attempt_at = ?, last_error = NULL, \
                failing_since = NULL, notified = REPLACE(COALESCE(notified, ''), 'f', '') \
                WHERE run_id = ? AND owner = ? \
                AND (delivered_seq IS NULL OR delivered_seq < ?)"
                .into(),
            log_ship_fail: "UPDATE faucet_serve_log_ship SET last_error = ?, \
                last_attempt_at = ?, failing_since = COALESCE(failing_since, ?) \
                WHERE run_id = ? AND owner = ?"
                .into(),
            log_ship_release: "UPDATE faucet_serve_log_ship SET owner = NULL, \
                lease_expires_at = NULL WHERE run_id = ? AND owner = ?"
                .into(),
            log_ship_add_dropped: format!(
                "UPDATE faucet_serve_log_ship SET dropped = {} WHERE run_id = ?2",
                add_to_count(Dialect::Sqlite, "dropped", "?1")
            ),
            log_ship_repair_delivered: format!(
                "UPDATE faucet_serve_log_ship SET delivered_seq = ?1, \
                 delivered_at = ?2, dropped = {} \
                 WHERE run_id = ?4 AND owner = ?5 \
                 AND delivered_seq = ?6",
                add_to_count(Dialect::Sqlite, "dropped", "?3")
            ),
            log_ship_repair_total: "UPDATE faucet_serve_log_ship SET total_seq = ? \
                WHERE run_id = ? AND owner = ? AND total_seq = ?"
                .into(),
            log_ship_clear_lease: "UPDATE faucet_serve_log_ship SET lease_expires_at = NULL \
                WHERE run_id = ? AND lease_expires_at = ?"
                .into(),
            log_ship_notified: "UPDATE faucet_serve_log_ship SET notified = ? WHERE run_id = ?"
                .into(),
            log_ship_delete: "DELETE FROM faucet_serve_log_ship WHERE run_id = ?".into(),
            log_writer_mark: format!(
                "INSERT INTO faucet_serve_log_writers \
                 (run_id, instance, persisted_seq, updated_at) VALUES (?,?,?,?) \
                 ON CONFLICT (run_id, instance) DO UPDATE SET persisted_seq = \
                 CASE WHEN NOT {} \
                 OR excluded.persisted_seq > faucet_serve_log_writers.persisted_seq \
                 THEN excluded.persisted_seq ELSE faucet_serve_log_writers.persisted_seq END, \
                 updated_at = excluded.updated_at",
                valid_seq(Dialect::Sqlite, "faucet_serve_log_writers.persisted_seq")
            ),
            log_writer_done: "DELETE FROM faucet_serve_log_writers \
                WHERE run_id = ? AND instance = ?"
                .into(),
            log_writer_delete: "DELETE FROM faucet_serve_log_writers WHERE run_id = ?".into(),
            log_writer_floor: "SELECT instance, persisted_seq FROM faucet_serve_log_writers \
                WHERE run_id = ? AND updated_at >= ?"
                .into(),
            run_log_stats: "SELECT COUNT(*) AS n, \
                CAST(COALESCE(SUM(LENGTH(CAST(line AS BLOB))), 0) AS INTEGER) AS b, \
                MIN(seq) AS lo, MAX(seq) AS hi FROM faucet_serve_run_logs \
                WHERE run_id = ? AND seq <> ? AND (? IS NULL OR seq > ?) \
                AND (? IS NULL OR seq <= ?) AND "
                .to_string()
                + &valid_seq(Dialect::Sqlite, "seq"),
            has_damaged_run_logs: format!(
                "SELECT 1 FROM faucet_serve_run_logs WHERE run_id = ? AND NOT {} LIMIT 1",
                valid_seq(Dialect::Sqlite, "seq")
            ),
            delete_damaged_run_logs: format!(
                "DELETE FROM faucet_serve_run_logs WHERE run_id = ? AND seq <> ? AND NOT {}",
                valid_seq(Dialect::Sqlite, "seq")
            ),
            run_log_valid_range: format!(
                "SELECT COUNT(*) AS n, MAX(seq) AS hi FROM faucet_serve_run_logs \
                 WHERE run_id = ? AND seq <> ? AND {}",
                valid_seq(Dialect::Sqlite, "seq")
            ),
            delete_run_logs_through: "DELETE FROM faucet_serve_run_logs \
                WHERE run_id = ? AND seq <= ? AND seq <> ?"
                .into(),
            catalog_select_dataset: "SELECT body FROM faucet_catalog_datasets WHERE id=?".into(),
            catalog_lock_dataset: "UPDATE faucet_catalog_datasets SET id=id WHERE id=?".into(),
            local_output_select: "SELECT body FROM faucet_local_outputs WHERE id=?".into(),
            local_output_upsert: "INSERT INTO faucet_local_outputs \
                (id, path, dataset_id, pipeline, last_written_at, deleted_at, body) \
                VALUES (?,?,?,?,?,?,?) \
                ON CONFLICT (id) DO UPDATE SET path=excluded.path, \
                dataset_id=excluded.dataset_id, pipeline=excluded.pipeline, \
                last_written_at=excluded.last_written_at, deleted_at=excluded.deleted_at, \
                body=excluded.body"
                .into(),
            local_output_mark_deleted: "UPDATE faucet_local_outputs \
                SET deleted_at=?2, body=?3 WHERE id=?1"
                .into(),
            usage_insert: "INSERT INTO faucet_usage \
                (run_id, row_id, pipeline, recorded_at, body, tenant) VALUES (?,?,?,?,?,?) \
                ON CONFLICT (run_id, row_id) DO NOTHING"
                .into(),
            change_upsert: "INSERT INTO faucet_serve_changes \
                (id, kind, status, requester, created_at, expires_at, body, tenant) \
                VALUES (?,?,?,?,?,?,?,?) \
                ON CONFLICT (id) DO UPDATE SET kind=excluded.kind, status=excluded.status, \
                requester=excluded.requester, created_at=excluded.created_at, \
                expires_at=excluded.expires_at, body=excluded.body, tenant=excluded.tenant"
                .into(),
            change_select: "SELECT body FROM faucet_serve_changes WHERE id=?".into(),
            change_lock: "UPDATE faucet_serve_changes SET id=id WHERE id=?".into(),
            change_transition: "UPDATE faucet_serve_changes SET status=?, expires_at=?, \
                body=? WHERE id=? AND status=?"
                .into(),
            change_transition_from: "UPDATE faucet_serve_changes SET status=?, expires_at=?, \
                body=? WHERE id=? AND status=? AND body=?"
                .into(),
            change_delete: "DELETE FROM faucet_serve_changes WHERE id=?".into(),
            usage_delete_run: "DELETE FROM faucet_usage WHERE run_id=?".into(),
            usage_delete_tenant: "DELETE FROM faucet_usage WHERE tenant=?".into(),
            tenant_upsert: "INSERT INTO faucet_tenants (id, updated_at, body) \
                VALUES (?,?,?) \
                ON CONFLICT (id) DO UPDATE SET updated_at=excluded.updated_at, body=excluded.body"
                .into(),
            tenant_insert_new: "INSERT INTO faucet_tenants (id, updated_at, body) \
                VALUES (?,?,?) ON CONFLICT (id) DO NOTHING"
                .into(),
            tenant_replace: "UPDATE faucet_tenants SET updated_at=?, body=? \
                WHERE id=? AND body=?"
                .into(),
            tenant_select: "SELECT body FROM faucet_tenants WHERE id=?".into(),
            tenant_list: "SELECT body FROM faucet_tenants ORDER BY id".into(),
            tenant_delete: "DELETE FROM faucet_tenants WHERE id=?".into(),
            tenant_delete_connections: "DELETE FROM faucet_tenant_connections WHERE tenant=?"
                .into(),
            tenant_delete_sessions: "DELETE FROM faucet_connect_sessions WHERE tenant=?".into(),
            tenant_delete_runs: "DELETE FROM faucet_tenant_runs WHERE tenant=?".into(),
            tenant_delete_state_refs: "DELETE FROM faucet_tenant_state_refs WHERE tenant=?"
                .into(),
            tenant_delete_schedules: "DELETE FROM faucet_serve_schedules WHERE tenant=?".into(),
            schedule_insert: "INSERT INTO faucet_serve_schedules (name, tenant, updated_at, body) \
                VALUES (?,?,?,?) ON CONFLICT (name) DO NOTHING"
                .into(),
            schedule_replace: "UPDATE faucet_serve_schedules SET tenant=?, updated_at=?, \
                body=? WHERE name=? AND body=?"
                .into(),
            schedule_select: "SELECT body FROM faucet_serve_schedules WHERE name=?".into(),
            schedule_list: "SELECT body FROM faucet_serve_schedules ORDER BY name".into(),
            schedule_stamps: "SELECT name, updated_at || '~' || CAST(length(body) AS TEXT) AS stamp \
                FROM faucet_serve_schedules ORDER BY name"
                .into(),
            schedule_delete: "DELETE FROM faucet_serve_schedules WHERE name=?".into(),
            tenant_delete_feed_tokens: "DELETE FROM faucet_feed_tokens WHERE feed IN (SELECT uid FROM faucet_feeds WHERE tenant=?)"
                .into(),
            tenant_delete_feeds: "DELETE FROM faucet_feeds WHERE tenant=?"
                .into(),
            feed_insert: "INSERT INTO faucet_feeds (feed_key, uid, tenant, updated_at, body) VALUES (?,?,?,?,?) ON CONFLICT (feed_key) DO NOTHING"
                .into(),
            // SQLite: the transaction is already exclusive (BEGIN IMMEDIATE).
            feed_tenant_lock: "SELECT id FROM faucet_tenants WHERE id=?".into(),
            feed_tenant_bodies: "SELECT body FROM faucet_feeds WHERE tenant=?".into(),
            feed_replace: "UPDATE faucet_feeds SET updated_at=?, body=? WHERE feed_key=? AND body=?"
                .into(),
            feed_select: "SELECT body FROM faucet_feeds WHERE feed_key=?"
                .into(),
            feed_list: "SELECT body FROM faucet_feeds ORDER BY feed_key"
                .into(),
            feed_count: "SELECT COUNT(*) FROM faucet_feeds"
                .into(),
            feed_delete_tokens: "DELETE FROM faucet_feed_tokens WHERE feed IN (SELECT uid FROM faucet_feeds WHERE feed_key=?)"
                .into(),
            feed_delete: "DELETE FROM faucet_feeds WHERE feed_key=?"
                .into(),
            feed_remove_tokens: "DELETE FROM faucet_feed_tokens WHERE feed=?"
                .into(),
            feed_remove: "DELETE FROM faucet_feeds WHERE feed_key=? AND body=?"
                .into(),
            feed_token_insert: "INSERT INTO faucet_feed_tokens (id, feed, updated_at, body) VALUES (?,?,?,?) ON CONFLICT (id) DO NOTHING"
                .into(),
            feed_token_delete: "DELETE FROM faucet_feed_tokens WHERE id=? AND body=?"
                .into(),
            feed_token_replace: "UPDATE faucet_feed_tokens SET updated_at=?, body=? WHERE id=? AND body=?"
                .into(),
            feed_token_list: "SELECT body FROM faucet_feed_tokens WHERE feed=? ORDER BY id"
                .into(),
            feed_token_list_all: "SELECT body FROM faucet_feed_tokens ORDER BY id"
                .into(),
            connection_replace: "UPDATE faucet_tenant_connections SET status=?, updated_at=?, \
                body=? WHERE tenant=? AND name=? AND updated_at=?"
                .into(),
            connection_upsert: "INSERT INTO faucet_tenant_connections \
                (tenant, name, status, updated_at, body) VALUES (?,?,?,?,?) \
                ON CONFLICT (tenant, name) DO UPDATE SET status=excluded.status, \
                updated_at=excluded.updated_at, body=excluded.body"
                .into(),
            connection_insert_new: "INSERT INTO faucet_tenant_connections \
                (tenant, name, status, updated_at, body) SELECT ?,?,?,?,? \
                WHERE EXISTS (SELECT 1 FROM faucet_tenants WHERE id=?) \
                ON CONFLICT (tenant, name) DO NOTHING"
                .into(),
            connection_upsert_in_tenant: "INSERT INTO faucet_tenant_connections \
                (tenant, name, status, updated_at, body) SELECT ?,?,?,?,? \
                WHERE EXISTS (SELECT 1 FROM faucet_tenants WHERE id=?) \
                ON CONFLICT (tenant, name) DO UPDATE SET status=excluded.status, \
                updated_at=excluded.updated_at, body=excluded.body"
                .into(),
            connection_select: "SELECT body FROM faucet_tenant_connections \
                WHERE tenant=? AND name=?"
                .into(),
            connection_list: "SELECT body FROM faucet_tenant_connections \
                WHERE tenant=? ORDER BY name"
                .into(),
            connection_delete: "DELETE FROM faucet_tenant_connections \
                WHERE tenant=? AND name=?"
                .into(),
            session_insert: "INSERT INTO faucet_connect_sessions (state, tenant, expires_at, body) \
                VALUES (?,?,?,?)"
                .into(),
            session_purge: "DELETE FROM faucet_connect_sessions WHERE expires_at < ?".into(),
            session_take: "DELETE FROM faucet_connect_sessions WHERE state=? RETURNING body"
                .into(),
            tenant_run_link: "INSERT INTO faucet_tenant_runs (run_id, tenant) VALUES (?,?) \
                ON CONFLICT (run_id) DO UPDATE SET tenant=excluded.tenant"
                .into(),
            run_secrets_put: "INSERT INTO faucet_serve_run_secrets (run_id, stored_at, sealed) \
                VALUES (?,?,?) ON CONFLICT (run_id) DO UPDATE \
                SET stored_at=excluded.stored_at, sealed=excluded.sealed"
                .into(),
            run_secrets_get: "SELECT sealed FROM faucet_serve_run_secrets WHERE run_id=?".into(),
            run_secrets_delete: "DELETE FROM faucet_serve_run_secrets WHERE run_id=?".into(),
            budget_init: "INSERT INTO faucet_serve_run_budgets \
                (run_id, records, bytes, last_records, last_bytes, updated_at) \
                VALUES (?1,0,0,0,0,?2) ON CONFLICT (run_id) DO NOTHING"
                .into(),
            budget_grant: "UPDATE faucet_serve_run_budgets SET \
                last_records = MAX(MIN(?2, ?3 - records), 0), \
                records = MAX(MIN(records + ?2, ?3), records), \
                last_bytes = MAX(MIN(?4, ?5 - bytes), 0), \
                bytes = MAX(MIN(bytes + ?4, ?5), bytes), \
                updated_at = ?6 \
                WHERE run_id=?1 RETURNING records, bytes, last_records, last_bytes"
                .into(),
            budget_give_back: "UPDATE faucet_serve_run_budgets SET \
                records = MAX(records - ?2, 0), bytes = MAX(bytes - ?3, 0), \
                updated_at = ?4 WHERE run_id=?1"
                .into(),
            budget_spent: "SELECT records, bytes FROM faucet_serve_run_budgets WHERE run_id=?"
                .into(),
            budget_delete: "DELETE FROM faucet_serve_run_budgets WHERE run_id=?".into(),
            purge_orphan_budgets: "DELETE FROM faucet_serve_run_budgets \
                WHERE run_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_runs r \
                    WHERE r.run_id = faucet_serve_run_budgets.run_id)"
                .into(),
            policy_version_insert: "INSERT INTO faucet_policy_versions \
                (scope, version, created_at, body) VALUES (?,?,?,?) \
                ON CONFLICT (scope, version) DO NOTHING"
                .into(),
            policy_versions: "SELECT body FROM faucet_policy_versions WHERE scope=? \
                ORDER BY version DESC LIMIT ?"
                .into(),
            policy_version_get: "SELECT body FROM faucet_policy_versions \
                WHERE scope=? AND version=?"
                .into(),
            policy_versions_delete: "DELETE FROM faucet_policy_versions WHERE scope=?".into(),
            sealed_params_purge: "DELETE FROM faucet_serve_run_secrets WHERE EXISTS \
                (SELECT 1 FROM faucet_serve_runs r \
                    WHERE r.run_id = faucet_serve_run_secrets.run_id \
                    AND r.status IN ('completed','failed','cancelled')) \
                OR (stored_at < ? AND run_id IS NOT NULL AND NOT EXISTS \
                    (SELECT 1 FROM faucet_serve_runs r \
                        WHERE r.run_id = faucet_serve_run_secrets.run_id))"
                .into(),
            tenant_run_delete: "DELETE FROM faucet_tenant_runs WHERE run_id=?".into(),
            purge_orphan_tenant_runs: "DELETE FROM faucet_tenant_runs \
                WHERE run_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_runs r \
                    WHERE r.run_id = faucet_tenant_runs.run_id)"
                .into(),
            run_label_insert: "INSERT INTO faucet_serve_run_labels (run_id, key, value) \
                VALUES (?,?,?) \
                ON CONFLICT (run_id, key) DO UPDATE SET value=excluded.value"
                .into(),
            run_label_insert_missing: "INSERT INTO faucet_serve_run_labels (run_id, key, value) \
                VALUES (?,?,?) ON CONFLICT (run_id, key) DO NOTHING"
                .into(),
            run_labels_exist: "SELECT 1 FROM faucet_serve_run_labels WHERE run_id=? LIMIT 1"
                .into(),
            run_labels_delete: "DELETE FROM faucet_serve_run_labels WHERE run_id=?".into(),
            run_labels_mark: "UPDATE faucet_serve_runs SET labels_v='1' WHERE run_id=?".into(),
            purge_orphan_run_labels: "DELETE FROM faucet_serve_run_labels \
                WHERE run_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM faucet_serve_runs r \
                    WHERE r.run_id = faucet_serve_run_labels.run_id)"
                .into(),
            state_ref_insert: "INSERT INTO faucet_tenant_state_refs (tenant, state_key, body) \
                VALUES (?,?,?) ON CONFLICT (tenant, state_key) DO NOTHING"
                .into(),
            state_ref_select: "SELECT body FROM faucet_tenant_state_refs \
                WHERE tenant=? ORDER BY state_key"
                .into(),
            catalog_upsert_dataset: "INSERT INTO faucet_catalog_datasets \
                (id, uri, kind, last_seen, body) VALUES (?,?,?,?,?) \
                ON CONFLICT (id) DO UPDATE SET uri=excluded.uri, kind=excluded.kind, \
                last_seen=excluded.last_seen, body=excluded.body"
                .into(),
            catalog_select_datasets: "SELECT body FROM faucet_catalog_datasets".into(),
            catalog_insert_schema_version: "INSERT INTO faucet_catalog_schema_versions \
                (dataset_id, version, recorded_at, body) VALUES (?,?,?,?) \
                ON CONFLICT (dataset_id, version) DO NOTHING"
                .into(),
            catalog_insert_dataset_skeleton: "INSERT INTO faucet_catalog_datasets \
                (id, uri, kind, last_seen, body) VALUES (?,?,?,?,?) \
                ON CONFLICT (id) DO NOTHING"
                .into(),
            catalog_select_schema_version: "SELECT body FROM faucet_catalog_schema_versions \
                WHERE dataset_id=? AND version=?"
                .into(),
            catalog_replace_schema_version: "UPDATE faucet_catalog_schema_versions \
                SET recorded_at=?, body=? WHERE dataset_id=? AND version=?"
                .into(),
            catalog_select_schema_versions: format!(
                "SELECT body FROM faucet_catalog_schema_versions \
                 WHERE dataset_id=? ORDER BY {} ASC",
                total_cast(Dialect::Sqlite, "version")
            ),
            catalog_prune_schema_versions: format!(
                "DELETE FROM faucet_catalog_schema_versions \
                 WHERE dataset_id=? AND {} <= ?",
                total_cast(Dialect::Sqlite, "version")
            ),
            catalog_upsert_edge: "INSERT INTO faucet_catalog_edges \
                (src_id, dst_id, last_seen, body) VALUES (?,?,?,?) \
                ON CONFLICT (src_id, dst_id) DO UPDATE SET \
                last_seen=excluded.last_seen, body=excluded.body"
                .into(),
            catalog_select_edges: "SELECT body FROM faucet_catalog_edges \
                ORDER BY last_seen DESC, src_id, dst_id"
                .into(),
            catalog_select_edge: "SELECT body FROM faucet_catalog_edges \
                WHERE src_id=? AND dst_id=?"
                .into(),
            catalog_insert_stat: "INSERT INTO faucet_catalog_stats \
                (dataset_id, recorded_at, run_id, records) VALUES (?,?,?,?) \
                ON CONFLICT (dataset_id, recorded_at) DO NOTHING"
                .into(),
            catalog_select_stats: "SELECT recorded_at, run_id, records \
                FROM faucet_catalog_stats WHERE dataset_id=? \
                ORDER BY recorded_at DESC LIMIT ?"
                .into(),
            catalog_prune_stats: "DELETE FROM faucet_catalog_stats \
                WHERE dataset_id=? AND recorded_at NOT IN (\
                    SELECT recorded_at FROM faucet_catalog_stats WHERE dataset_id=? \
                    ORDER BY recorded_at DESC LIMIT ?)"
                .into(),
            catalog_insert_profile: "INSERT INTO faucet_catalog_profiles \
                (dataset_id, recorded_at, run_id, body) VALUES (?,?,?,?) \
                ON CONFLICT (dataset_id, recorded_at) DO NOTHING"
                .into(),
            catalog_select_profiles: "SELECT body FROM faucet_catalog_profiles \
                WHERE dataset_id=? ORDER BY recorded_at DESC LIMIT ?"
                .into(),
            catalog_prune_profiles: "DELETE FROM faucet_catalog_profiles \
                WHERE dataset_id=? AND recorded_at NOT IN (\
                    SELECT recorded_at FROM faucet_catalog_profiles WHERE dataset_id=? \
                    ORDER BY recorded_at DESC LIMIT ?)"
                .into(),
            catalog_upsert_config_snapshot: "INSERT INTO faucet_config_snapshots \
                (pipeline, recorded_at, faucet_version, body) VALUES (?,?,?,?) \
                ON CONFLICT (pipeline) DO UPDATE SET recorded_at=excluded.recorded_at, \
                faucet_version=excluded.faucet_version, body=excluded.body"
                .into(),
            catalog_select_config_snapshot:
                "SELECT body FROM faucet_config_snapshots WHERE pipeline=?".into(),
            catalog_delete_edge: "DELETE FROM faucet_catalog_edges WHERE src_id=? AND dst_id=?"
                .into(),
            catalog_delete_dataset: "DELETE FROM faucet_catalog_datasets WHERE id=?".into(),
            catalog_delete_dataset_versions:
                "DELETE FROM faucet_catalog_schema_versions WHERE dataset_id=?".into(),
            catalog_delete_dataset_stats: "DELETE FROM faucet_catalog_stats WHERE dataset_id=?"
                .into(),
            catalog_delete_dataset_profiles:
                "DELETE FROM faucet_catalog_profiles WHERE dataset_id=?".into(),
            catalog_delete_run_stats: "DELETE FROM faucet_catalog_stats WHERE run_id=?".into(),
            catalog_delete_run_profiles: "DELETE FROM faucet_catalog_profiles WHERE run_id=?"
                .into(),
            catalog_select_snapshot_pipelines: "SELECT pipeline FROM faucet_config_snapshots".into(),
            catalog_delete_config_snapshot:
                "DELETE FROM faucet_config_snapshots WHERE pipeline=?".into(),
            template_insert: "INSERT INTO faucet_templates \
                (id, version, name, created_at, body) VALUES (?,?,?,?,?)"
                .into(),
            template_select_version: "SELECT body FROM faucet_templates WHERE id=? AND version=?"
                .into(),
            template_select_latest: format!(
                "SELECT body FROM faucet_templates WHERE id=? ORDER BY {} DESC LIMIT 1",
                total_cast(Dialect::Sqlite, "version")
            ),
            template_select_all: "SELECT body FROM faucet_templates".into(),
            template_versions: format!(
                "SELECT version FROM faucet_templates WHERE id=? ORDER BY {} DESC",
                total_cast(Dialect::Sqlite, "version")
            ),
            template_delete_version: "DELETE FROM faucet_templates WHERE id=? AND version=?".into(),
            template_delete_all: "DELETE FROM faucet_templates WHERE id=?".into(),
            template_upsert_tag: "INSERT INTO faucet_template_tags \
                (id, tag, version, updated_at, evidence) VALUES (?,?,?,?,?) \
                ON CONFLICT (id, tag) DO UPDATE SET version=excluded.version, \
                updated_at=excluded.updated_at, evidence=excluded.evidence"
                .into(),
            template_select_tags: "SELECT tag, version FROM faucet_template_tags \
                WHERE id=? ORDER BY tag"
                .into(),
            template_delete_tag: "DELETE FROM faucet_template_tags WHERE id=? AND tag=?".into(),
            template_delete_tags_all: "DELETE FROM faucet_template_tags WHERE id=?".into(),
            template_delete_tags_for_version:
                "DELETE FROM faucet_template_tags WHERE id=? AND version=?".into(),
            template_max_launch_seq: format!(
                "SELECT COALESCE(MAX({}), 0) AS v FROM faucet_template_launches WHERE id=?",
                total_cast(Dialect::Sqlite, "seq")
            ),
            template_insert_launch: "INSERT INTO faucet_template_launches \
                (id, seq, version, launched_at, launched_by, evidence) VALUES (?,?,?,?,?,?)"
                .into(),
            template_select_launches: format!(
                "SELECT seq, version, launched_at, launched_by, evidence \
                 FROM faucet_template_launches WHERE id=? ORDER BY {} DESC",
                total_cast(Dialect::Sqlite, "seq")
            ),
            template_delete_launches_all: "DELETE FROM faucet_template_launches WHERE id=?".into(),
            template_delete_launches_for_version:
                "DELETE FROM faucet_template_launches WHERE id=? AND version=?".into(),
            template_upsert_deprecation: "INSERT INTO faucet_template_deprecations \
                (id, deprecated_at, deprecated_by, reason) VALUES (?,?,?,?) \
                ON CONFLICT (id) DO UPDATE SET deprecated_at=excluded.deprecated_at, \
                deprecated_by=excluded.deprecated_by, reason=excluded.reason"
                .into(),
            template_select_deprecation: "SELECT deprecated_at, deprecated_by, reason \
                FROM faucet_template_deprecations WHERE id=?"
                .into(),
            template_delete_deprecation: "DELETE FROM faucet_template_deprecations WHERE id=?"
                .into(),
            template_upsert_version_deprecation: "INSERT INTO faucet_template_version_deprecations \
                (id, version, deprecated_at, deprecated_by, reason) VALUES (?,?,?,?,?) \
                ON CONFLICT (id, version) DO UPDATE SET deprecated_at=excluded.deprecated_at, \
                deprecated_by=excluded.deprecated_by, reason=excluded.reason"
                .into(),
            template_select_version_deprecations: format!(
                "SELECT version, deprecated_at, deprecated_by, reason \
                 FROM faucet_template_version_deprecations WHERE id=? ORDER BY {} DESC",
                total_cast(Dialect::Sqlite, "version")
            ),
            template_delete_version_deprecation:
                "DELETE FROM faucet_template_version_deprecations WHERE id=? AND version=?".into(),
            template_delete_version_deprecations_all:
                "DELETE FROM faucet_template_version_deprecations WHERE id=?".into(),
            template_insert_test: "INSERT INTO faucet_template_test_results \
                (result_id, id, version, recorded_at, body) VALUES (?,?,?,?,?)"
                .into(),
            template_select_tests: "SELECT version, body FROM faucet_template_test_results \
                WHERE id=? ORDER BY recorded_at DESC LIMIT ?"
                .into(),
            template_select_tests_version: "SELECT version, body FROM faucet_template_test_results \
                WHERE id=? AND version=? ORDER BY recorded_at DESC LIMIT ?"
                .into(),
            template_prune_tests: "DELETE FROM faucet_template_test_results \
                WHERE id=? AND version=? AND recorded_at NOT IN (\
                    SELECT recorded_at FROM faucet_template_test_results \
                    WHERE id=? AND version=? ORDER BY recorded_at DESC LIMIT ?)"
                .into(),
            template_delete_tests_version:
                "DELETE FROM faucet_template_test_results WHERE id=? AND version=?".into(),
            template_delete_tests_all:
                "DELETE FROM faucet_template_test_results WHERE id=?".into(),
            template_select_id_all: "SELECT body FROM faucet_templates WHERE id=?".into(),
            template_select_tests_all: "SELECT version, body FROM faucet_template_test_results \
                WHERE id=? ORDER BY recorded_at DESC"
                .into(),
            template_lock_version: "UPDATE faucet_templates SET version=version \
                WHERE id=? AND version=?"
                .into(),
            template_select_tag_records: "SELECT tag, version, evidence FROM faucet_template_tags \
                WHERE id=? ORDER BY tag"
                .into(),
            meta_select: "SELECT value FROM faucet_serve_meta WHERE key=?".into(),
            meta_upsert: "INSERT INTO faucet_serve_meta (key, value, updated_at) \
                VALUES (?,?,?) ON CONFLICT (key) DO UPDATE SET value=excluded.value, \
                updated_at=excluded.updated_at"
                .into(),
            meta_insert_new: "INSERT INTO faucet_serve_meta (key, value, updated_at) \
                VALUES (?,?,?) ON CONFLICT (key) DO NOTHING"
                .into(),
            meta_replace: "UPDATE faucet_serve_meta SET value=?, updated_at=? \
                WHERE key=? AND value=?"
                .into(),
            meta_delete: "DELETE FROM faucet_serve_meta WHERE key=?".into(),
            meta_list: "SELECT key, updated_at FROM faucet_serve_meta WHERE key LIKE ? ESCAPE '\\'".into(),
            db_now: "SELECT CAST(unixepoch('subsec') * 1000000 AS INTEGER) AS now_us".into(),
            instance_capabilities: "SELECT instance_id, capabilities FROM faucet_serve_instance_caps"
                .into(),
            dialect: Dialect::Sqlite,
        }
    }
}

/// Bounded retry count for the atomic idempotency claim (handles a claim being
/// purged concurrently between the insert attempt and the read-back) and for the
/// read-max-then-insert paths (template versions, launch-log seqs).
///
/// Sized for *contention*, not just for a lost race. SQLite serializes writers
/// and answers a write-write overlap on a deferred transaction with `database is
/// locked` **immediately** (waiting would deadlock), so `busy_timeout` does not
/// help there and the attempt budget is the only thing standing between a
/// concurrent writer and a surfaced error. With N concurrent writers each needing
/// its own turn, a budget of 4 is thinner than it looks: six writers on a loaded
/// machine exhausted it and failed a register (#457 CI).
pub const CLAIM_ATTEMPTS: usize = 8;

/// Distinguishes concurrent retriers so their backoffs do not re-collide.
///
/// Every waiter sleeping the *same* duration just reproduces the same race one
/// beat later. A per-call sequence number is a dependency-free way to stagger
/// them (the alternative, a random jitter, would mean pulling in an RNG here).
static RETRY_SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Sleep before a read-max-then-insert retry (no-op on the first attempt).
///
/// Exponential (5ms, 10ms, 20ms, …, capped) plus a per-caller stagger, so a set
/// of writers that collided on attempt 1 spreads out instead of colliding again.
/// Worst case across the whole budget is a few hundred milliseconds — cheap next
/// to failing a write the caller expected to succeed.
#[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
pub async fn retry_backoff(attempt: usize) {
    if attempt <= 1 {
        return;
    }
    const BASE_MS: u64 = 5;
    const CAP_MS: u64 = 160;
    let exp = BASE_MS
        .saturating_mul(1u64 << (attempt - 2).min(6))
        .min(CAP_MS);
    // 0..BASE_MS of per-caller offset, so equal-length sleeps do not re-align.
    let stagger =
        (RETRY_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed) as u64) % (BASE_MS + 1);
    tokio::time::sleep(std::time::Duration::from_millis(exp + stagger)).await;
}

/// Fixed-width RFC3339 (nanoseconds + `Z`) — lexicographically sortable.
pub fn fmt_ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
}

/// A database clock reading (epoch microseconds) as a UTC instant.
pub fn from_epoch_micros(us: i64) -> Result<DateTime<Utc>, HistoryError> {
    DateTime::from_timestamp_micros(us)
        .ok_or_else(|| HistoryError::Backend(format!("database clock out of range: {us}")))
}

/// Whether a member's comma-joined capability list holds `cap`.
pub fn advertises(capabilities: Option<&str>, cap: &str) -> bool {
    capabilities.is_some_and(|c| c.split(',').any(|x| x == cap))
}

/// The time a lease held by `owner` must be older than to count as expired.
/// In a cluster (some member advertises database-clock leases), a lease an
/// owner wrote on its own clock (it does not advertise them: a release before
/// them, or a member gone from the membership) gets one extra lease `grace`,
/// for that clock's skew from the database's. A single server advertises
/// nothing and its previous incarnation shared its clock: no grace.
pub fn reclaim_before(
    owner: Option<&str>,
    db_clock_owners: &std::collections::HashSet<String>,
    now: DateTime<Utc>,
    grace: Duration,
) -> String {
    let cut = match owner {
        Some(o) if !db_clock_owners.is_empty() && !db_clock_owners.contains(o) => {
            now - chrono::Duration::from_std(grace).unwrap_or_else(|_| chrono::Duration::days(1))
        }
        _ => now,
    };
    expired_by(cut)
}

/// The bound a stored lease must sort below to have expired at `now`: a lease
/// that ends at `now` has expired. (The database clock reads at millisecond
/// precision on SQLite, so a lease written and checked within one
/// millisecond compares equal.)
pub fn expired_by(now: DateTime<Utc>) -> String {
    fmt_ts(now + chrono::Duration::microseconds(1))
}

/// Whether a row's stored lease (`None`: never stamped) is older than `before`.
pub fn lease_older_than(lease: Option<&str>, before: &str) -> bool {
    lease.is_none_or(|l| l < before)
}

/// Shard rows per insert statement of a split (4 binds each: well under both
/// backends' bind limits).
pub const SHARD_INSERT_CHUNK: usize = 500;

/// What a split that wrote nothing found: this instance's own earlier split
/// (its answer lost, e.g. a dropped connection after the commit), a cancel,
/// or another owner.
pub fn coordination_outcome(
    owner: Option<&str>,
    status: &str,
    cancel_requested: bool,
    has_shards: bool,
    me: &str,
) -> super::CoordinateOutcome {
    use super::CoordinateOutcome;
    if status == "sharded" && owner == Some(me) && has_shards {
        CoordinateOutcome::Sharded { inserted: 0 }
    } else if status == "running" && owner == Some(me) && cancel_requested {
        CoordinateOutcome::CancelRequested
    } else {
        CoordinateOutcome::NotOwner
    }
}

/// The `faucet_serve_schema` row recording where the next run-label backfill
/// starts (#958).
pub const LABEL_BACKFILL_ID: &str = "run_labels_backfill_from";

/// Where the run-label backfill that starts at `now` lets the next one begin:
/// an hour earlier, so a peer's run submitted just before is still read.
pub fn label_backfill_mark(now: DateTime<Utc>) -> String {
    fmt_ts(now - chrono::Duration::hours(1))
}

/// Zero-pad a run-log sequence to a fixed 20 digits (the width of `u64::MAX`) so
/// it sorts lexically = numerically as a TEXT column (#529).
/// A stored queue_depth edge ordinal.
pub fn parse_edge_ordinal(raw: &str) -> Result<u64, HistoryError> {
    raw.parse()
        .map_err(|e| HistoryError::Backend(format!("trigger edge ordinal '{raw}': {e}")))
}

/// The stored ordinal of an armed edge the raise statement left alone: an
/// ordinal that is no count is refused; a concurrent raise is not.
pub fn edge_ordinal_to_raise(trigger: &str, stored: &str) -> Result<(), HistoryError> {
    if stored.len() <= 18 && !stored.is_empty() && stored.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(());
    }
    note_unparseable_value(StoredRow::Trigger, "ordinal", trigger, stored);
    Err(HistoryError::BackendClassified {
        message: format!(
            "trigger edge ordinal '{}' of trigger '{trigger}' is not a number; the edge was \
             not raised",
            shown_stored(stored)
        ),
        transience: Transience::Permanent,
    })
}

pub fn pad_seq(seq: u64) -> String {
    format!("{seq:020}")
}

/// Inverse of [`pad_seq`]: a stored sequence in its fixed 20-digit form. Any
/// other text is damage: the SQL statements compare these columns as text.
pub fn try_parse_seq(raw: &str) -> Option<u64> {
    (raw.len() == 20 && raw.bytes().all(|b| b.is_ascii_digit()))
        .then(|| raw.parse().ok())
        .flatten()
}

/// [`try_parse_seq`] for `table`'s row `row`; damage is logged and counted.
pub fn parse_stored_seq(
    raw: &str,
    table: StoredRow,
    column: &'static str,
    row: &str,
) -> Option<u64> {
    let parsed = try_parse_seq(raw);
    if parsed.is_none() {
        note_unparseable_value(table, column, row, raw);
    }
    parsed
}

/// A SQL predicate: the TEXT `column` holds 1 to 18 digits.
pub fn is_count(dialect: Dialect, column: &str) -> String {
    match dialect {
        Dialect::Postgres => format!("({column} ~ '^[0-9]{{1,18}}$')"),
        Dialect::Sqlite => {
            format!(
                "(length({column}) BETWEEN 1 AND 18 AND length({column}) = length(CAST({column} AS BLOB)) AND {column} NOT GLOB '*[^0-9]*')"
            )
        }
    }
}

/// A SQL integer for a TEXT column holding 1 to 18 digits; anything else is 0.
pub fn total_cast(dialect: Dialect, column: &str) -> String {
    let (ok, int) = (is_count(dialect, column), int_type(dialect));
    format!("(CASE WHEN {ok} THEN CAST({column} AS {int}) ELSE 0 END)")
}

fn int_type(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Postgres => "BIGINT",
        Dialect::Sqlite => "INTEGER",
    }
}

/// `SET dropped = …` adding the integer parameter `n` to a count stored as
/// TEXT; a stored value that is no count is replaced by `n`.
pub fn add_to_count(dialect: Dialect, column: &str, n: &str) -> String {
    let old = total_cast(dialect, column);
    let min = match dialect {
        Dialect::Postgres => "LEAST",
        Dialect::Sqlite => "MIN",
    };
    let max = 999_999_999_999_999_999_i64;
    format!("CAST({min}({max}, {old} + {min}({max}, {n})) AS TEXT)")
}

/// A SQL predicate: `column` holds a sequence [`try_parse_seq`] accepts.
pub fn valid_seq(dialect: Dialect, column: &str) -> String {
    let max = pad_seq(u64::MAX);
    match dialect {
        Dialect::Postgres => format!("({column} ~ '^[0-9]{{20}}$' AND {column} <= '{max}')"),
        Dialect::Sqlite => format!(
            "(length({column}) = 20 AND length(CAST({column} AS BLOB)) = 20 AND {column} NOT GLOB '*[^0-9]*' AND {column} <= '{max}')"
        ),
    }
}

/// Inverse of [`fmt_ts`]. An unparseable value reads as the Unix epoch rather
/// than failing the read: a single corrupt timestamp must not make a whole
/// template or audit row unusable. The epoch is the same on every read and is
/// plainly no real event time (#1112). Readers of stored rows use
/// [`parse_stored_ts`], which also reports the damage.
pub fn parse_ts(raw: &str) -> DateTime<Utc> {
    try_parse_ts(raw).unwrap_or(DateTime::UNIX_EPOCH)
}

/// Whether stored text reads as a timestamp.
pub fn is_stored_ts(raw: &str) -> bool {
    try_parse_ts(raw).is_some()
}

fn try_parse_ts(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw).ok().map(|d| d.to_utc())
}

/// Whether a statement failed because of the data it carried (SQLSTATE class
/// 22: invalid text, for example a NUL byte) rather than the store: retrying
/// the rows one by one isolates the offender (#1190, SERVE-AUTO-L20).
pub(crate) fn is_data_exception(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::Database(d) if d.code().is_some_and(|c| c.starts_with("22")))
}

/// The tables whose stored values are read leniently; the `table` label of
/// `faucet_serve_history_unparseable_timestamps_total` and
/// `faucet_serve_history_unparseable_values_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StoredRow {
    Audit,
    TemplateLaunch,
    TemplateDeprecation,
    TemplateVersionDeprecation,
    LogShip,
    CatalogStats,
    Instance,
    Shard,
    RunLog,
    LogWriter,
    Schema,
    Template,
    Trigger,
    FeedStatus,
}

/// The name [`StoredRow`] had while it labelled timestamps only (#1112).
pub type StoredTs = StoredRow;

impl StoredRow {
    pub fn label(self) -> &'static str {
        match self {
            StoredRow::Audit => "audit",
            StoredRow::TemplateLaunch => "template_launches",
            StoredRow::TemplateDeprecation => "template_deprecations",
            StoredRow::TemplateVersionDeprecation => "template_version_deprecations",
            StoredRow::LogShip => "log_ship",
            StoredRow::CatalogStats => "catalog_stats",
            StoredRow::Instance => "instances",
            StoredRow::Shard => "shards",
            StoredRow::RunLog => "run_logs",
            StoredRow::LogWriter => "log_writers",
            StoredRow::Schema => "schema",
            StoredRow::Template => "templates",
            StoredRow::Trigger => "trigger_edges",
            StoredRow::FeedStatus => "feed_status",
        }
    }
}

/// How many damaged rows are named in the log per process; past it they are
/// only counted.
const UNPARSEABLE_WARN_CAP: usize = 1024;

/// Whether (table, row, column) is named in the log now: once per process,
/// under one cap shared by every kind of value.
fn first_sighting(table: StoredRow, row: &str, column: &'static str) -> bool {
    type Seen = std::collections::HashSet<(StoredRow, String, &'static str)>;
    static WARNED: std::sync::Mutex<Option<Seen>> = std::sync::Mutex::new(None);
    let mut warned = WARNED.lock().unwrap_or_else(|e| e.into_inner());
    let warned = warned.get_or_insert_with(Default::default);
    warned.len() < UNPARSEABLE_WARN_CAP && warned.insert((table, row.to_string(), column))
}

/// Stored text as it may appear in a log line or an error.
pub fn shown_stored(raw: &str) -> String {
    crate::secrets::registry::redact(raw)
        .chars()
        .take(64)
        .collect()
}

/// Count a stored timestamp that did not parse, and name its row in the log
/// once per process.
fn note_unparseable(table: StoredRow, row: &str, raw: &str) {
    crate::serve::metrics::record_unparseable_timestamp(table.label());
    if !first_sighting(table, row, "") {
        return;
    }
    let shown = shown_stored(raw);
    tracing::warn!(
        table = table.label(),
        row,
        stored = %shown,
        "run history: a stored timestamp of {} row {row} is not a timestamp; it reads as a \
         marker value until the row is repaired",
        table.label()
    );
}

/// Count a stored number that did not parse, and name its row and column in
/// the log once per process.
pub fn note_unparseable_value(table: StoredRow, column: &'static str, row: &str, raw: &str) {
    note_unparseable_values(table, column, row, raw, 1);
}

/// [`note_unparseable_value`] for `n` values of one row key.
pub fn note_unparseable_values(
    table: StoredRow,
    column: &'static str,
    row: &str,
    raw: &str,
    n: u64,
) {
    crate::serve::metrics::record_unparseable_values(table.label(), column, n);
    if !first_sighting(table, row, column) {
        return;
    }
    let shown = shown_stored(raw);
    tracing::warn!(
        table = table.label(),
        row,
        column,
        stored = %shown,
        "run history: the stored {column} of {} row {row} is not a number; it reads as the \
         value that causes no side effect until the row is repaired",
        table.label()
    );
}

/// A stored number of `table`'s row `row`, parsed as written. One that does
/// not parse reads as absent, and is logged and counted.
pub fn parse_stored_num<T: std::str::FromStr>(
    raw: &str,
    table: StoredRow,
    column: &'static str,
    row: &str,
) -> Option<T> {
    let parsed = raw.parse().ok();
    if parsed.is_none() {
        note_unparseable_value(table, column, row, raw);
    }
    parsed
}

/// The marker [`stored_number_damaged`] recognises.
const STORED_NUMBER_DAMAGED: &str = "is not a readable number";

/// Whether an error is a read refused by [`require_stored_num`].
pub fn stored_number_damaged(e: &HistoryError) -> bool {
    e.to_string().contains(STORED_NUMBER_DAMAGED)
}

/// A stored number a read cannot go on without: damage is logged, counted and
/// returned as an error naming the row, the column and the stored text.
pub fn require_stored_num<T: std::str::FromStr>(
    raw: &str,
    table: StoredRow,
    column: &'static str,
    row: &str,
) -> Result<T, HistoryError> {
    parse_stored_num(raw, table, column, row).ok_or_else(|| HistoryError::BackendClassified {
        message: format!(
            "the stored {column} of {} row {row} {STORED_NUMBER_DAMAGED} ('{}'); repair or \
                 delete the row",
            table.label(),
            shown_stored(raw)
        ),
        transience: Transience::Permanent,
    })
}

pub(crate) fn test_result_version(raw: &str, id: &str) -> Result<u32, HistoryError> {
    raw.parse::<u32>()
        .ok()
        .filter(|version| version.to_string() == raw)
        .ok_or_else(|| {
            note_unparseable_value(StoredRow::Template, "test_result_version", id, raw);
            HistoryError::BackendClassified {
                message: format!(
                    "the stored test_result_version of template row {id} {STORED_NUMBER_DAMAGED} ('{}'); repair or delete the row",
                    shown_stored(raw)
                ),
                transience: Transience::Permanent,
            }
        })
}

/// A stored timestamp of `table`'s row `row`. One that does not parse reads
/// as the Unix epoch, and is logged and counted.
pub fn parse_stored_ts(raw: &str, table: StoredTs, row: &str) -> DateTime<Utc> {
    try_parse_ts(raw).unwrap_or_else(|| {
        note_unparseable(table, row, raw);
        DateTime::UNIX_EPOCH
    })
}

/// [`parse_stored_ts`] for a timestamp whose absence is the safe reading: one
/// that does not parse reads as absent.
pub fn parse_stored_ts_opt(raw: &str, table: StoredTs, row: &str) -> Option<DateTime<Utc>> {
    let parsed = try_parse_ts(raw);
    if parsed.is_none() {
        note_unparseable(table, row, raw);
    }
    parsed
}

/// True when a claim timestamped `claimed_at` (RFC3339) is older than `window`.
/// An unparseable or future timestamp is treated as **not** expired (safe: it
/// won't be silently re-claimed).
pub fn is_expired(claimed_at: &str, now: DateTime<Utc>, window: Duration) -> bool {
    match DateTime::parse_from_rfc3339(claimed_at) {
        Ok(t) => now
            .signed_duration_since(t.with_timezone(&Utc))
            .to_std()
            .map(|age| age >= window)
            .unwrap_or(false),
        Err(_) => false,
    }
}

/// RFC3339 timestamp `window` before `now` (the purge / expiry threshold).
pub fn threshold(now: DateTime<Utc>, window: Duration) -> String {
    let delta =
        chrono::Duration::from_std(window).unwrap_or_else(|_| chrono::Duration::days(36_500));
    fmt_ts(now - delta)
}

/// Wrap a driver error as a [`HistoryError`], classifying its transience here —
/// the one place the typed `sqlx::Error` is still intact. Every statement in
/// the macro below maps through this, so no caller has to grep the rendered
/// message to decide whether retrying is worthwhile (PRINCIPLES §6, #654 M1).
pub fn classify_backend_error(e: sqlx::Error) -> HistoryError {
    classified(e.to_string(), &e)
}

fn classified(message: String, e: &sqlx::Error) -> HistoryError {
    if let sqlx::Error::Database(db) = e
        && demoted_code(db.code().as_deref())
    {
        note_demoted_node();
    }
    let message = match e {
        sqlx::Error::Database(db) if db.code().as_deref() == Some("55P03") => {
            format!("{message} ({LOCK_TIMEOUT_TAG})")
        }
        _ => message,
    };
    if matches!(e, sqlx::Error::PoolTimedOut) {
        HistoryError::PoolTimedOut(message)
    } else if unreachable_of(e) {
        HistoryError::Unreachable(message)
    } else {
        HistoryError::BackendClassified {
            message,
            transience: transience_of(e),
        }
    }
}

/// The longest one lease statement (a renewal, the lost-lease check) may
/// take: two thirds of the lease TTL, so a statement that outlives it could
/// not have kept a lease alive anyway. At least a second.
pub fn lease_call_bound(lease_ttl: std::time::Duration) -> std::time::Duration {
    (lease_ttl * 2 / 3).max(std::time::Duration::from_secs(1))
}

/// Server-side TCP keepalive for one session, sized so the database notices
/// a vanished server (and frees the row locks its open transaction held)
/// within about a lease TTL.
pub fn session_keepalive_sql(lease_ttl: std::time::Duration) -> String {
    let idle = (lease_ttl.as_secs() / 3).max(1);
    let interval = (lease_ttl.as_secs() / 6).max(1);
    format!(
        "SET tcp_keepalives_idle = {idle}; SET tcp_keepalives_interval = {interval}; \
         SET tcp_keepalives_count = 3"
    )
}

/// Keys per lost-lease statement.
pub const LEASES_LOST_CHUNK: usize = 400;

/// The database a pool connects to.
pub trait PoolDb {
    type Db: sqlx::Database;
}

impl<DB: sqlx::Database> PoolDb for sqlx::Pool<DB> {
    type Db = DB;
}

/// Pure pool-state test behind `RunHistory::pool_saturated`.
pub fn saturated(size: u32, idle: usize, max: u32) -> bool {
    size >= max && idle == 0
}

/// Pool size of the SQL history backends: one per background loop (claim,
/// lease, log persist, log export, change expiry, trigger watchers) plus room
/// for request handlers.
pub const POOL_MAX_CONNECTIONS: u32 = 16;

/// The pools' `before_acquire` check: false (and counted) for a connection left inside a transaction (#1010).
pub fn usable_connection<C: sqlx::Connection>(conn: &C) -> bool {
    if conn.is_in_transaction() {
        tracing::warn!("run history: discarding a pooled connection left inside a transaction");
        metrics::counter!("faucet_serve_history_connections_discarded_total").increment(1);
        return false;
    }
    true
}

/// Whether a driver error means the database could not be reached, as opposed
/// to the database answering with an error.
pub fn unreachable_of(e: &sqlx::Error) -> bool {
    use sqlx::Error as E;
    match e {
        E::PoolTimedOut | E::PoolClosed | E::Io(_) | E::Tls(_) | E::WorkerCrashed => true,
        E::Database(db) => unreachable_code(db.code().as_deref()),
        _ => false,
    }
}

/// Pure code → reachability: Postgres class `08` (connection exception),
/// `57P01`–`57P03` (shutting down / cannot connect now), `53300` (no free
/// connection slot), and a node that stopped being the primary: `25006`
/// (`read_only_sql_transaction`, a standby after failover) and `57P04`
/// (`database_dropped`) (#1050). Only `25006` of class `25`: `25P02` (in a
/// failed transaction) is the caller's. A SQLite code never means
/// "unreachable": the database is a local file, so a failure to open it is a
/// configuration error.
pub fn unreachable_code(code: Option<&str>) -> bool {
    matches!(code, Some(c) if c.len() == SQLSTATE_LEN
        && (c.starts_with("08")
            || matches!(c, "57P01" | "57P02" | "57P03" | "53300")
            || demoted_code(Some(c))))
}

/// The codes of a node that is no longer the writable primary.
pub fn demoted_code(code: Option<&str>) -> bool {
    matches!(code, Some("25006" | "57P04"))
}

/// Milliseconds after [`process_epoch`] when a connection last reported a
/// demoted node (0 = never).
static DEMOTED_AT_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn process_epoch() -> std::time::Instant {
    static EPOCH: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    *EPOCH.get_or_init(std::time::Instant::now)
}

/// Record that a connection reached a demoted node: every connection opened
/// before now is closed rather than reused, so the pool reconnects to the new
/// primary (#1050).
pub fn note_demoted_node() {
    let ms = u64::try_from(process_epoch().elapsed().as_millis())
        .unwrap_or(u64::MAX)
        .max(1);
    DEMOTED_AT_MS.fetch_max(ms, std::sync::atomic::Ordering::AcqRel);
}

/// Whether a pooled connection of `age` was opened before the last demoted
/// node was reported, and must be closed.
pub fn opened_before_demotion(age: std::time::Duration) -> bool {
    let at = DEMOTED_AT_MS.load(std::sync::atomic::Ordering::Acquire);
    if at == 0 {
        return false;
    }
    let since = process_epoch()
        .elapsed()
        .saturating_sub(std::time::Duration::from_millis(at));
    age > since
}

/// How long a pooled connection lives: connections reach a new primary
/// within this after a failover (#1050).
pub const POOL_MAX_LIFETIME: std::time::Duration = std::time::Duration::from_secs(300);

/// [`classify_backend_error`] with a phase prefix, for the connect / DDL steps
/// whose message needs to name what was being attempted.
pub fn classify_backend_error_with_context(context: &str, e: sqlx::Error) -> HistoryError {
    classified(format!("{context}: {e}"), &e)
}

/// Transience of a driver error, from its variant (and, for a database-reported
/// failure, its code — see [`transience_of_code`]).
pub fn transience_of(e: &sqlx::Error) -> Transience {
    use sqlx::Error as E;
    match e {
        // The database answered, so connectivity is fine: the verdict is
        // entirely in the code it returned.
        E::Database(db) => transience_of_code(db.code().as_deref()),
        // No connection was available in time, or the link dropped mid-call.
        E::PoolTimedOut | E::Io(_) => Transience::Transient,
        // Deterministic request-side failures: the same call fails the same way
        // forever, so retrying only delays the report.
        E::Configuration(_)
        | E::InvalidArgument(_)
        | E::Protocol(_)
        | E::RowNotFound
        | E::TypeNotFound { .. }
        | E::ColumnIndexOutOfBounds { .. }
        | E::ColumnNotFound(_)
        | E::ColumnDecode { .. }
        | E::Encode(_)
        | E::Decode(_) => Transience::Permanent,
        // `sqlx::Error` is `#[non_exhaustive]` and grows; an unrecognised
        // variant is left `Unknown` rather than guessed at, so a driver upgrade
        // can never silently turn a recoverable failure into a fatal one.
        _ => Transience::Unknown,
    }
}

/// Length of a SQLSTATE, which the standard fixes at exactly five characters.
/// It is what separates the two dialects' code spaces here: a SQLite extended
/// result code is at most four digits (`primary | offset << 8`, and the largest
/// real offset keeps it under 10_000), while plenty of SQLSTATEs are all-digit
/// (`53300`), so *numeric-ness* alone cannot tell them apart.
const SQLSTATE_LEN: usize = 5;

/// Pure code → transience mapping, covering both dialects.
pub fn transience_of_code(code: Option<&str>) -> Transience {
    let Some(code) = code else {
        return Transience::Unknown;
    };
    if code.len() == SQLSTATE_LEN {
        return match code {
            // 57P03 cannot_connect_now: the server is still starting up.
            // 53300 too_many_connections: transient saturation.
            // 40001 / 40P01: serialization failure / deadlock — the canonical
            // "retry the transaction" codes.
            // 25006 / 57P04: a node demoted by failover; the new primary takes
            // the write once the pool reconnects (#1050).
            // 55P03 lock_not_available: the dataset-event counter's lock wait
            // ran out (#1184); the finalize retry takes it again.
            "57P03" | "53300" | "40001" | "40P01" | "25006" | "57P04" | "55P03" => {
                Transience::Transient
            }
            // Class 08 — connection exception (08000/08001/08003/08004/08006…).
            _ if code.starts_with("08") => Transience::Transient,
            // The database answered with a deterministic condition (syntax,
            // constraint, undefined object): retrying changes nothing.
            _ => Transience::Permanent,
        };
    }
    if let Ok(numeric) = code.parse::<i32>() {
        // SQLite's extended code packs the primary code in its low byte
        // (`SQLITE_BUSY_SNAPSHOT` = 517 = 5 | 2<<8), so mask before comparing;
        // matching the text `database is locked` misses every extended form.
        // SQLITE_BUSY (5) / SQLITE_LOCKED (6): another connection (or another
        // serve instance) holds the write lock — the startup WAL/DDL race, and
        // exactly what the busy timeout exists to ride out.
        return match numeric & 0xFF {
            5 | 6 => Transience::Transient,
            _ => Transience::Permanent,
        };
    }
    // Neither shape: a driver we don't know reporting something we can't read.
    Transience::Unknown
}

pub fn encode_body(rec: &RunRecord) -> Result<String, HistoryError> {
    serde_json::to_string(rec).map_err(|e| HistoryError::Backend(format!("encode run record: {e}")))
}

/// Whether a row in one of the `live` statuses is held by an instance other
/// than `me` (or by none: requeued for a peer to claim), or by this instance
/// under another claim than `ours` (#1168, R25: a re-claim of the same row).
pub fn held_by_peer(
    owner: Option<&str>,
    status: &str,
    me: &str,
    live: &[&str],
    stored_claim: Option<&str>,
    ours: Option<&str>,
) -> bool {
    live.contains(&status) && (owner != Some(me) || stored_claim != ours)
}

/// How many sharded parents one sweep pass examines (#1168, R30).
pub const SWEEP_BATCH: i64 = 100;

/// Sharded parents the sweep skipped, by run id: first seen, times skipped.
pub type BlockedMap = std::collections::BTreeMap<String, (chrono::DateTime<chrono::Utc>, u64)>;

/// Why the sweep skipped one sharded parent (#1168, R30).
#[derive(Debug)]
pub enum SweepSkip {
    /// The record was written by a binary whose format this one cannot read.
    Undecodable(String),
    /// Reading the parent's shard progress failed.
    Progress(String),
    /// The finalize write failed.
    Write(String),
    /// The connection is gone: the pass ends.
    Connection(crate::serve::history::HistoryError),
}

/// Whether a running row's claim never started anything: claimed by a new
/// binary (a token is set) and not yet marked started (#1168). A row an older
/// binary claimed has no token and keeps the bump/poison rule.
pub fn claim_never_started(claim: Option<&str>, claim_started: Option<&str>) -> bool {
    claim.is_some() && claim_started.is_none()
}

/// How many candidate rows a claim reads for `limit` free slots: a margin
/// past `limit` so rows it must skip do not starve the ones behind them.
pub fn claim_window(limit: usize) -> usize {
    limit.saturating_add(limit.max(16))
}

#[derive(Default)]
pub(crate) struct ClaimScan<K> {
    cursors: std::collections::VecDeque<(String, K)>,
}

impl<K> ClaimScan<K> {
    pub(crate) fn start(&mut self, pools: &str) -> Option<K> {
        let index = self.cursors.iter().position(|(scope, _)| scope == pools)?;
        self.cursors.remove(index).map(|(_, key)| key)
    }

    pub(crate) fn advance(&mut self, pools: String, key: K) {
        if self.cursors.len() == 16 {
            self.cursors.pop_front();
        }
        self.cursors.push_back((pools, key));
    }
}

pub(crate) fn claim_pools(pools: &[String]) -> String {
    let mut pools = pools.to_vec();
    pools.sort_unstable();
    pools.dedup();
    crate::serve::pools::bind_list(&pools)
}

pub fn decode_body(body: &str) -> Result<RunRecord, HistoryError> {
    serde_json::from_str(body).map_err(|e| HistoryError::Backend(format!("decode run record: {e}")))
}

/// Generic body (de)serialization for the catalog tables (#279).
pub fn encode_json<T: serde::Serialize>(value: &T, what: &str) -> Result<String, HistoryError> {
    serde_json::to_string(value).map_err(|e| HistoryError::Backend(format!("encode {what}: {e}")))
}

pub fn decode_json<T: serde::de::DeserializeOwned>(
    body: &str,
    what: &str,
) -> Result<T, HistoryError> {
    serde_json::from_str(body).map_err(|e| HistoryError::Backend(format!("decode {what}: {e}")))
}

/// Whether the text stored in a row is the record a compare-and-swap caller
/// expects, decided by reading the stored text and not by re-serializing the
/// caller's copy (#1190, SERVE-HIST-M1).
///
/// A caller holds a record decoded from the stored text. Re-encoding it with
/// this binary's serializer does not give the stored text back when a field
/// was added later with a serde default (a row written before the field
/// exists is re-emitted with it), so a swap guarded by the re-encoded text
/// could never match such a row. The comparison is structural (map order and
/// spelling of defaults do not matter); the statement that follows is guarded
/// by the stored text itself, so a concurrent write still loses the swap.
///
/// A stored body holding a key the running decode does not know was written by
/// a newer release; it answers `false` (a conflict) and is never replaced,
/// because the swap would drop that field.
pub fn stored_matches<T>(stored: &str, expected: &T, what: &str) -> Result<bool, HistoryError>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    let decoded: T = decode_json(stored, what)?;
    let raw: serde_json::Value = serde_json::from_str(stored)
        .map_err(|e| HistoryError::Backend(format!("decode {what}: {e}")))?;
    let decoded_value = serde_json::to_value(&decoded)
        .map_err(|e| HistoryError::Backend(format!("encode {what}: {e}")))?;
    let expected_value = serde_json::to_value(expected)
        .map_err(|e| HistoryError::Backend(format!("encode {what}: {e}")))?;
    if raw.is_object() && decoded_value.is_object() {
        if has_unread_key::<T>(&raw, &decoded_value, &raw, &decoded_value, &mut Vec::new()) {
            return Ok(false);
        }
        if raw != decoded_value {
            note_legacy_shape(what, stored);
        }
    }
    Ok(decoded_value == expected_value)
}

/// One step of a path into a JSON document.
#[derive(Clone)]
enum Step {
    Key(String),
    Index(usize),
}

/// Whether `raw` (at `path`) holds, at any depth, a non-null key the
/// re-serialized `known` lacks and the decoder never reads: a field a newer
/// release added. Keys the serializer merely omits at their default, or spells
/// differently (aliases), are read by the decoder and do not count. `root_raw`
/// and `decoded` are the whole documents the probes run on.
fn has_unread_key<T>(
    root_raw: &serde_json::Value,
    decoded: &serde_json::Value,
    raw: &serde_json::Value,
    known: &serde_json::Value,
    path: &mut Vec<Step>,
) -> bool
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    match (raw, known) {
        (serde_json::Value::Object(r), serde_json::Value::Object(k)) => {
            for (key, value) in r {
                path.push(Step::Key(key.clone()));
                let unread = match k.get(key) {
                    Some(known_value) => {
                        has_unread_key::<T>(root_raw, decoded, value, known_value, path)
                    }
                    None => !value.is_null() && !decoder_reads_path::<T>(root_raw, path, decoded),
                };
                path.pop();
                if unread {
                    return true;
                }
            }
            false
        }
        (serde_json::Value::Array(r), serde_json::Value::Array(k)) if r.len() == k.len() => {
            r.iter().zip(k).enumerate().any(|(i, (rv, kv))| {
                path.push(Step::Index(i));
                let unread = has_unread_key::<T>(root_raw, decoded, rv, kv, path);
                path.pop();
                unread
            })
        }
        _ => false,
    }
}

/// Whether decoding reads the value at `path` in `root_raw`: replacing it with
/// a probe makes the decode fail or come out different from `decoded`.
fn decoder_reads_path<T>(
    root_raw: &serde_json::Value,
    path: &[Step],
    decoded: &serde_json::Value,
) -> bool
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    [
        serde_json::Value::String("\u{0}faucet-probe".into()),
        serde_json::json!({ "\u{0}faucet-probe": [] }),
    ]
    .into_iter()
    .any(|probe| {
        let mut probed = root_raw.clone();
        let mut at = &mut probed;
        for step in path {
            let next = match (step, at) {
                (Step::Key(k), serde_json::Value::Object(m)) => m.get_mut(k),
                (Step::Index(i), serde_json::Value::Array(a)) => a.get_mut(*i),
                _ => None,
            };
            match next {
                Some(n) => at = n,
                None => return false,
            }
        }
        *at = probe;
        match serde_json::from_value::<T>(probed) {
            Err(_) => true,
            Ok(again) => serde_json::to_value(&again).is_ok_and(|v| &v != decoded),
        }
    })
}

/// One WARN per (kind, stored text) shape the first time a swap meets a row
/// whose stored text differs from its own re-encoding, so operators see legacy
/// rows being healed. Capped like the other stored-value notes.
fn note_legacy_shape(what: &str, stored: &str) {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};
    static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let seen = SEEN.get_or_init(|| Mutex::new(HashSet::new()));
    let Ok(mut seen) = seen.lock() else { return };
    if seen.len() >= 1024 {
        return;
    }
    if seen.insert(what.to_owned()) {
        tracing::warn!(
            kind = what,
            bytes = stored.len(),
            "a stored row was written before a newer field existed; this swap rewrites it in the current shape"
        );
    }
}

pub fn parse_status(s: &str) -> RunStatus {
    match s {
        "queued" => RunStatus::Queued,
        "pending" => RunStatus::Pending,
        "running" => RunStatus::Running,
        "sharded" => RunStatus::Sharded,
        "completed" => RunStatus::Completed,
        "cancelled" => RunStatus::Cancelled,
        _ => RunStatus::Failed,
    }
}

/// Generate a concrete `RunHistory` implementation over a specific `sqlx` pool.
/// `$name` is the backend struct, `$pool` its `sqlx` pool type. The struct holds
/// the pool, the idempotency retention window, and the dialect's [`Stmts`].
macro_rules! impl_sql_history {
    // `$begin_write` is the statement that opens a transaction which will
    // *write*. It is dialect-specific and load-bearing: SQLite's plain `BEGIN`
    // is **deferred**, so a transaction that reads and then writes must upgrade
    // its lock, and in WAL mode SQLite refuses that upgrade immediately with
    // `SQLITE_BUSY_SNAPSHOT` (code 517) rather than waiting on `busy_timeout` —
    // waiting could deadlock. `BEGIN IMMEDIATE` takes the write lock up front,
    // so contention becomes a *wait* the busy timeout absorbs instead of an
    // instant failure (#666). Postgres has no such distinction and passes
    // `BEGIN`.
    ($name:ident, $pool:ty, $begin_write:expr) => {
        /// SQL-backed [`RunHistory`](crate::serve::history::RunHistory). See
        /// [`crate::serve::history::sql`] for the shared schema + semantics.
        pub struct $name {
            pool: $pool,
            idem_retention: std::time::Duration,
            /// This serve instance's id, stamped as `owner` on every upsert.
            instance_id: String,
            /// How far ahead each upsert / heartbeat pushes a run's lease.
            lease_ttl: std::time::Duration,
            stmts: $crate::serve::history::sql::Stmts,
            run_scan: tokio::sync::Mutex<$crate::serve::history::sql::ClaimScan<(String, String)>>,
            shard_scan: tokio::sync::Mutex<$crate::serve::history::sql::ClaimScan<(i64, String, String)>>,
            /// Where the next sharded-parent sweep batch starts (#1168, R30).
            sweep_cursor: tokio::sync::Mutex<String>,
            /// Sharded parents this binary cannot decode, by run id.
            sweep_blocked: std::sync::Mutex<$crate::serve::history::sql::BlockedMap>,
            /// Template versions the server's own files pin.
            file_pins: std::sync::RwLock<Vec<$crate::serve::history::templates::Pin>>,
        }

        impl $name {
            /// The database's clock: every lease write and expiry decision
            /// reads it once, before any transaction it then opens.
            async fn read_db_now(
                &self,
            ) -> Result<chrono::DateTime<chrono::Utc>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.db_now)
                    .fetch_one(&self.pool)
                    .await
                    .map_err(backend)?;
                let us: i64 = row.try_get("now_us").map_err(backend)?;
                $crate::serve::history::sql::from_epoch_micros(us)
            }

            fn decode_event(
                &self,
                r: &<<$pool as $crate::serve::history::sql::PoolDb>::Db as sqlx::Database>::Row,
            ) -> Result<$crate::serve::history::DatasetEvent, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql::{self, DatasetEventColumns};
                let backend = sql::classify_backend_error;
                Ok(sql::decode_dataset_event(DatasetEventColumns {
                    seq: r.try_get("seq").map_err(backend)?,
                    run_id: r.try_get("run_id").map_err(backend)?,
                    tenant: r.try_get("tenant").map_err(backend)?,
                    dataset_id: r.try_get("dataset_id").map_err(backend)?,
                    dataset_uri: r.try_get("dataset_uri").map_err(backend)?,
                    records: r.try_get("records").map_err(backend)?,
                    quarantined: r.try_get("quarantined").map_err(backend)?,
                    run_status: r.try_get("run_status").map_err(backend)?,
                    finished_at: r.try_get("finished_at").map_err(backend)?,
                    depth: r.try_get("depth").map_err(backend)?,
                    rolled_back: r.try_get("rolled_back").map_err(backend)?,
                }))
            }

            async fn begin_terminal(
                &self,
                rec: &$crate::serve::history::RunRecord,
                notify: bool,
            ) -> Result<(
                sqlx::Transaction<'_, <$pool as $crate::serve::history::sql::PoolDb>::Db>,
                Option<$crate::serve::callback::CompletionDelivery>,
            ), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                let mut delivery = notify.then(|| $crate::serve::callback::CompletionDelivery::from_run(rec)).flatten();
                if delivery.is_some()
                    && let Some(tenant) = &rec.tenant
                    && sqlx::query(&self.stmts.callbacks.lock_tenant)
                        .bind(tenant)
                        .bind(&rec.run_id)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(backend)?
                        .is_none()
                {
                    delivery = None;
                }
                Ok((tx, delivery))
            }

            async fn commit_terminal(
                &self,
                mut tx: sqlx::Transaction<'_, <$pool as $crate::serve::history::sql::PoolDb>::Db>,
                rec: &$crate::serve::history::RunRecord,
                delivery: Option<$crate::serve::callback::CompletionDelivery>,
                rows: u64,
                events: $crate::serve::history::sql::TerminalEvents<'_>,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                if rows == 1 && let Some(delivery) = delivery {
                    sqlx::query(&self.stmts.callbacks.insert)
                        .bind(&rec.run_id)
                        .bind(&rec.tenant)
                        .bind(sql::encode_json(&delivery, "completion callback")?)
                        .bind($crate::serve::callback::delivery_host_column(&delivery))
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                // Lock order, in every terminal writer: tenant, the run row,
                // the callback row, then the event counter (#1184).
                let recorded = if rows == 1 {
                    self.record_dataset_events(&mut tx, rec, events).await?
                } else {
                    0
                };
                tx.commit().await.map_err(backend)?;
                if recorded > 0 {
                    $crate::serve::metrics::record_dataset_events(recorded as u64);
                }
                Ok(rows == 1)
            }

            /// The union of a run's shards' datasets, from rows of the shard
            /// table; empty (and counted `unknown`) when any shard was
            /// finalized by a release that records none (#1184).
            fn shard_union(
                &self,
                run_id: &str,
                rows: &[<<$pool as $crate::serve::history::sql::PoolDb>::Db as sqlx::Database>::Row],
            ) -> Result<Vec<$crate::serve::history::DatasetWrite>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql::{self, ShardDatasets};
                let backend = sql::classify_backend_error;
                let mut lists = Vec::new();
                let mut unknown = false;
                for row in rows {
                    let raw: Option<String> = row.try_get("datasets").map_err(backend)?;
                    match sql::decode_shard_datasets(raw.as_deref()) {
                        ShardDatasets::Known(list) => lists.extend(list),
                        ShardDatasets::Unknown => unknown = true,
                    }
                }
                if unknown {
                    // A shard finalized by a release that records no datasets:
                    // the parent's are unrecoverable.
                    $crate::serve::metrics::record_dataset_events_skipped("unknown", 1);
                    tracing::error!(
                        run_id,
                        "a shard of this run was finalized by a release that does not record \
                         dataset events; no dataset-update event is recorded for the run"
                    );
                    return Ok(Vec::new());
                }
                Ok($crate::serve::history::merge_dataset_writes(lists))
            }

            /// Take sequence numbers and insert `writes` as events of `rec`, in
            /// the open transaction (#1184). The counter row stays locked until
            /// the transaction commits, so `seq` order is commit order.
            async fn write_dataset_events(
                &self,
                tx: &mut sqlx::Transaction<'_, <$pool as $crate::serve::history::sql::PoolDb>::Db>,
                rec: &$crate::serve::history::RunRecord,
                writes: &[$crate::serve::history::DatasetWrite],
                at: Option<&str>,
            ) -> Result<(usize, Option<String>), $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                if writes.is_empty() {
                    return Ok((0, None));
                }
                if let Some(stmt) = &self.stmts.datasets.lock_timeout {
                    sqlx::query(stmt).execute(&mut **tx).await.map_err(backend)?;
                }
                let k = writes.len() as i64;
                let top: i64 = sqlx::query(&self.stmts.datasets.counter_bump)
                    .bind(k)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(backend)?
                    .try_get("n")
                    .map_err(backend)?;
                // The stamp is taken after the bump, which holds the counter
                // row until commit: a state that waited on the same lock (see
                // `dataset_events_fence`) was created before it, so an event
                // with a higher seq is stamped after that state's creation
                // (#1190, DSTRIG-L4).
                let given = at.is_some();
                let taken;
                let at: &str = match at {
                    Some(given) => given,
                    None => {
                        taken = self.tx_now(tx).await?;
                        &taken
                    }
                };
                let depth = i64::from($crate::serve::history::chain_depth(&rec.labels, &rec.upstream_runs));
                // Multi-row inserts of at most DATASET_EVENT_CHUNK rows (10 binds
                // each, far under SQLite's and Postgres' limits), so the counter
                // row stays locked for ceil(n/500) round trips, not n (#1190,
                // DSTRIG-L19). `seq` is still reserved contiguously.
                for (chunk_no, chunk) in writes.chunks(sql::DATASET_EVENT_CHUNK).enumerate() {
                    let mut values = Vec::with_capacity(chunk.len());
                    for row in 0..chunk.len() {
                        let first = row * 10 + 1;
                        let marks = (first..first + 10)
                            .map(|n| sql::bind_mark(&self.pool, n))
                            .collect::<Vec<_>>()
                            .join(",");
                        values.push(format!("({marks},0)"));
                    }
                    let text = format!(
                        "INSERT INTO faucet_serve_dataset_events ({}) VALUES {} \
                         ON CONFLICT (run_id, dataset_id) DO NOTHING",
                        sql::DATASET_EVENT_COLUMNS,
                        values.join(",")
                    );
                    let mut q = sqlx::query(&text);
                    for (j, w) in chunk.iter().enumerate() {
                        let i = chunk_no * sql::DATASET_EVENT_CHUNK + j;
                        q = q
                            .bind(top - k + 1 + i as i64)
                            .bind(&rec.run_id)
                            .bind(&rec.tenant)
                            .bind(&w.dataset_id)
                            .bind(&w.dataset_uri)
                            .bind(sql::count_i64(w.records))
                            .bind(sql::count_i64(w.quarantined))
                            .bind(rec.status.as_str())
                            .bind(at)
                            .bind(depth);
                    }
                    q.execute(&mut **tx).await.map_err(backend)?;
                }
                Ok((writes.len(), (!given).then(|| at.to_string())))
            }

            /// The database's clock inside an open transaction, as stored text.
            async fn tx_now(
                &self,
                tx: &mut sqlx::Transaction<'_, <$pool as $crate::serve::history::sql::PoolDb>::Db>,
            ) -> Result<String, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                let clock = sqlx::query(&self.stmts.db_now)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(backend)?;
                let us: i64 = clock.try_get("now_us").map_err(backend)?;
                Ok(sql::fmt_ts(sql::from_epoch_micros(us)?))
            }

            /// Record a terminal run's dataset-update events and stamp the run
            /// as decided, inside its terminal transaction (#1184). Returns the
            /// events written.
            async fn record_dataset_events(
                &self,
                tx: &mut sqlx::Transaction<'_, <$pool as $crate::serve::history::sql::PoolDb>::Db>,
                rec: &$crate::serve::history::RunRecord,
                events: $crate::serve::history::sql::TerminalEvents<'_>,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql::{self, TerminalEvents};
                let backend = sql::classify_backend_error;
                let writes: Vec<$crate::serve::history::DatasetWrite> = match events {
                    TerminalEvents::Given(given) => given.to_vec(),
                    TerminalEvents::ShardUnion => {
                        let rows = sqlx::query(&self.stmts.datasets.shard_datasets)
                            .bind(&rec.run_id)
                            .fetch_all(&mut **tx)
                            .await
                            .map_err(backend)?;
                        self.shard_union(&rec.run_id, &rows)?
                    }
                };
                let (written, taken) = self.write_dataset_events(tx, rec, &writes, None).await?;
                let at = match taken {
                    Some(at) => at,
                    None => self.tx_now(tx).await?,
                };
                sqlx::query(&self.stmts.datasets.mark_run)
                    .bind(&at)
                    .bind(&rec.run_id)
                    .execute(&mut **tx)
                    .await
                    .map_err(backend)?;
                Ok(written)
            }

            async fn finish_pending_cancel(
                &self,
                run_id: &str,
                notify: bool,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::RunStatus;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                // Read the pending run's body, flip it to Cancelled, and write back
                // conditional on it still being pending (loses the race to a claim).
                let Some(row) = sqlx::query(&self.stmts.select_body)
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(false);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                let mut rec = sql::decode_body(&body)?;
                if rec.status != RunStatus::Pending {
                    return Ok(false);
                }
                let now = chrono::Utc::now();
                rec.status = RunStatus::Cancelled;
                rec.finished_at = Some(now);
                let new_body = sql::encode_body(&rec)?;
                let (mut tx, delivery) = self.begin_terminal(&rec, notify).await?;
                let n: u64 = sqlx::query(&self.stmts.cancel_pending)
                    .bind(sql::fmt_ts(now))
                    .bind(&new_body)
                    .bind(run_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                self.commit_terminal(tx, &rec, delivery, n, $crate::serve::history::sql::TerminalEvents::Given(&[])).await
            }

            async fn lock_log_ship(
                &self,
                tx: &mut sqlx::Transaction<'_, <$pool as $crate::serve::history::sql::PoolDb>::Db>,
                run_id: &str,
            ) -> Result<Option<chrono::DateTime<chrono::Utc>>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.log_ship_lock)
                    .bind(run_id)
                    .bind(&self.instance_id)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(backend)?;
                let Some(row) = row else {
                    return Ok(None);
                };
                let lease: Option<String> = row.try_get("lease_expires_at").map_err(backend)?;
                let clock = sqlx::query(&self.stmts.db_now)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(backend)?;
                let us: i64 = clock.try_get("now_us").map_err(backend)?;
                let now = sql::from_epoch_micros(us)?;
                Ok(lease.filter(|raw| sql::parse_ts(raw) > now).map(|_| now))
            }

            /// The members that write their leases on the database's clock.
            async fn db_clock_owners(
                &self,
            ) -> Result<std::collections::HashSet<String>, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.instance_capabilities)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = std::collections::HashSet::new();
                for r in &rows {
                    let caps: Option<String> = r.try_get("capabilities").map_err(backend)?;
                    if $crate::serve::history::sql::advertises(
                        caps.as_deref(),
                        $crate::serve::history::CAP_DB_CLOCK,
                    ) {
                        out.insert(r.try_get::<String, _>("instance_id").map_err(backend)?);
                    }
                }
                Ok(out)
            }

            /// Fail non-terminal runs whose lease expired; with `peers`, not
            /// this instance's own runs except the forgotten ones (#1050).
            async fn recover_orphans_where(
                &self,
                peers: Option<&[String]>,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::RunStatus;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let now = chrono::Utc::now();
                let db_now = self.read_db_now().await?;
                let db_clock = self.db_clock_owners().await?;
                // Only non-terminal runs whose lease has expired (the owning
                // instance is presumed dead). A live instance heartbeats its
                // runs' leases into the future, so this never fails another
                // healthy instance's in-flight runs (#146 H7).
                let stmt = match peers {
                    Some(f) => self.stmts.peer_orphans_query(f.len()),
                    None => self.stmts.select_orphans.clone(),
                };
                let mut q = sqlx::query(&stmt).bind(sql::expired_by(db_now));
                if let Some(f) = peers {
                    q = q.bind(&self.instance_id);
                    for id in f {
                        q = q.bind(id);
                    }
                }
                let rows = q.fetch_all(&self.pool).await.map_err(backend)?;
                let mut count = 0usize;
                for r in &rows {
                    let body: String = r.try_get("body").map_err(backend)?;
                    let owner: Option<String> = r.try_get("owner").map_err(backend)?;
                    let held: Option<String> = r.try_get("lease_expires_at").map_err(backend)?;
                    let before =
                        sql::reclaim_before(owner.as_deref(), &db_clock, db_now, self.lease_ttl);
                    if !sql::lease_older_than(held.as_deref(), &before) {
                        continue;
                    }
                    let mut rec = match sql::decode_body(&body) {
                        Ok(rec) => rec,
                        Err(e) => {
                            tracing::warn!(error = %e, "orphan recovery: unreadable run record; skipped");
                            continue;
                        }
                    };
                    rec.status = RunStatus::Failed;
                    rec.finished_at = Some(now);
                    rec.error = Some(
                        "owning serve instance's lease expired before the run finished".into(),
                    );
                    if rec.elapsed_secs.is_none()
                        && let Some(started) = rec.started_at
                    {
                        rec.elapsed_secs = (now - started).to_std().ok().map(|d| d.as_secs_f64());
                    }
                    let lease = sql::fmt_ts(db_now + self.lease_ttl);
                    let (mut tx, delivery) = self.begin_terminal(&rec, true).await?;
                    let failed: u64 = sqlx::query(&self.stmts.fail_orphan)
                        .bind(rec.status.as_str())
                        .bind(rec.finished_at.map(sql::fmt_ts))
                        .bind(&self.instance_id)
                        .bind(&lease)
                        .bind(sql::encode_body(&rec)?)
                        .bind(&rec.run_id)
                        .bind(&before)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?
                        .rows_affected();
                    count += usize::from(
                        self.commit_terminal(tx, &rec, delivery, failed, $crate::serve::history::sql::TerminalEvents::Given(&[]))
                            .await?,
                    );
                }
                Ok(count)
            }


            /// A transaction whose statements the engine cuts off after
            /// [`lease_call_bound`]($crate::serve::history::sql::lease_call_bound);
            /// `None` where the engine has no statement timeout.
            async fn lease_tx(
                &self,
            ) -> Result<
                Option<
                    sqlx::Transaction<
                        'static,
                        <$pool as $crate::serve::history::sql::PoolDb>::Db,
                    >,
                >,
                $crate::serve::history::HistoryError,
            > {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(set) = self.stmts.lease_statement_timeout() else {
                    return Ok(None);
                };
                let bound = $crate::serve::history::sql::lease_call_bound(self.lease_ttl);
                let mut tx = self.pool.begin().await.map_err(backend)?;
                sqlx::query(set)
                    .bind(bound.as_millis().to_string())
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                Ok(Some(tx))
            }

            /// Assemble from an already-connected pool (used by `connect`).
            pub fn from_parts(
                pool: $pool,
                idem_retention: std::time::Duration,
                lease_ttl: std::time::Duration,
                instance_id: String,
                stmts: $crate::serve::history::sql::Stmts,
            ) -> Self {
                Self {
                    pool,
                    idem_retention,
                    instance_id,
                    lease_ttl,
                    stmts,
                    run_scan: Default::default(),
                    shard_scan: Default::default(),
                    sweep_cursor: Default::default(),
                    sweep_blocked: Default::default(),
                    file_pins: std::sync::RwLock::new(Vec::new()),
                }
            }

            $crate::serve::history::overview::overview_sql!();

            async fn lease_lost_inner(
                &self,
                run_id: &str,
                ours: Option<&$crate::serve::history::ClaimToken>,
                claim_aware: bool,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.select_run_owner)
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                let Some(row) = row else {
                    return Ok(false);
                };
                let owner: Option<String> = row.try_get("owner").map_err(backend)?;
                let status: String = row.try_get("status").map_err(backend)?;
                let stored: Option<String> = row.try_get("claim").map_err(backend)?;
                Ok($crate::serve::history::sql::held_by_peer(
                    owner.as_deref(),
                    &status,
                    &self.instance_id,
                    &["pending", "queued", "running"],
                    if claim_aware { stored.as_deref() } else { None },
                    ours.map(|c| c.as_str()),
                ))
            }

            async fn shard_lease_lost_inner(
                &self,
                run_id: &str,
                shard_id: &str,
                ours: Option<&$crate::serve::history::ClaimToken>,
                claim_aware: bool,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.select_shard_owner)
                    .bind(run_id)
                    .bind(shard_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                let Some(row) = row else {
                    return Ok(false);
                };
                let owner: Option<String> = row.try_get("owner").map_err(backend)?;
                let status: String = row.try_get("status").map_err(backend)?;
                let stored: Option<String> = row.try_get("claim").map_err(backend)?;
                Ok($crate::serve::history::sql::held_by_peer(
                    owner.as_deref(),
                    &status,
                    &self.instance_id,
                    &["pending", "running"],
                    if claim_aware { stored.as_deref() } else { None },
                    ours.map(|c| c.as_str()),
                ))
            }


            async fn claim_idem_inner(
                &self,
                key: &str,
                fingerprint: &str,
                run_id: &str,
                window: std::time::Duration,
                policy: Option<$crate::serve::history::InDoubtPolicy>,
            ) -> Result<$crate::serve::history::Claim, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::Claim;
                use $crate::serve::history::sql;

                let now = self.read_db_now().await?;
                let now_s = sql::fmt_ts(now);
                let backend = $crate::serve::history::sql::classify_backend_error;

                for _ in 0..sql::CLAIM_ATTEMPTS {
                    // 1) Atomic first-claim: the winner inserts exactly one row.
                    let inserted = sqlx::query(&self.stmts.insert_idem)
                        .bind(key)
                        .bind(run_id)
                        .bind(fingerprint)
                        .bind(&now_s)
                        .execute(&self.pool)
                        .await
                        .map_err(backend)?
                        .rows_affected();
                    if inserted == 1 {
                        return Ok(Claim::Fresh);
                    }
                    // 2) Conflict: inspect the existing claim.
                    let Some(row) = sqlx::query(&self.stmts.select_idem)
                        .bind(key)
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(backend)?
                    else {
                        // Vanished between the insert and the read — retry.
                        continue;
                    };
                    let existing_run: String = row.try_get("run_id").map_err(backend)?;
                    let existing_fp: String = row.try_get("fingerprint").map_err(backend)?;
                    let claimed_at: String = row.try_get("claimed_at").map_err(backend)?;
                    let phase: Option<String> = row.try_get("phase").map_err(backend)?;

                    if sql::is_expired(&claimed_at, now, window) {
                        // 3) Optimistic, expiry-guarded takeover: only the request
                        // that still sees `claimed_at` succeeds.
                        let took = sqlx::query(&self.stmts.takeover_idem)
                            .bind(run_id)
                            .bind(fingerprint)
                            .bind(&now_s)
                            .bind(key)
                            .bind(&claimed_at)
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?
                            .rows_affected();
                        if took == 1 {
                            return Ok(Claim::Fresh);
                        }
                        continue; // lost the race; re-evaluate
                    }
                    let Some(policy) = policy else {
                        return Ok(if existing_fp == fingerprint {
                            Claim::Replay(existing_run)
                        } else {
                            Claim::Conflict
                        });
                    };
                    // The in-doubt protocol (#1168, R56): the claim stands, but
                    // is its run recorded?
                    let recorded = sqlx::query(&self.stmts.run_exists)
                        .bind(&existing_run)
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(backend)?
                        .is_some();
                    if recorded {
                        return Ok(if existing_fp == fingerprint {
                            Claim::Replay(existing_run)
                        } else {
                            Claim::Conflict
                        });
                    }
                    // An original-key marker of a version-2 trigger fire has no run
                    // to record; it is never taken over as abandoned (#1168,
                    // CORE-R21), only expired with the idempotency window.
                    if existing_run.starts_with("trigmarker:") {
                        return Ok(if existing_fp == fingerprint {
                            Claim::Replay(existing_run)
                        } else {
                            Claim::Conflict
                        });
                    }
                    if phase.as_deref() != Some("claimed") {
                        // Confirmed, or written before confirmation existed:
                        // retention removed the run; never take the key over.
                        return Ok(if existing_fp == fingerprint {
                            Claim::RunRemoved(existing_run)
                        } else {
                            Claim::Conflict
                        });
                    }
                    let in_doubt = !sql::is_expired(&claimed_at, now, policy.after);
                    if in_doubt || !policy.takeover {
                        return Ok(if existing_fp == fingerprint {
                            Claim::InDoubt(existing_run)
                        } else {
                            Claim::Conflict
                        });
                    }
                    // Abandoned by a submitter that never recorded its run:
                    // optimistic takeover. A live submitter's confirm changes
                    // `claimed_at` and `phase`, so one of the two writes loses.
                    let took = sqlx::query(&self.stmts.takeover_idem_in_doubt)
                        .bind(run_id)
                        .bind(fingerprint)
                        .bind(&now_s)
                        .bind(key)
                        .bind(&claimed_at)
                        .execute(&self.pool)
                        .await
                        .map_err(backend)?
                        .rows_affected();
                    if took == 1 {
                        metrics::counter!("faucet_serve_idempotency_in_doubt_total", "outcome" => "taken_over").increment(1);
                        tracing::warn!(
                            abandoned_run = %existing_run,
                            "idempotency: took over a claim whose run was never recorded"
                        );
                        return Ok(Claim::Fresh);
                    }
                    continue;
                }
                // Pathological contention only. Conservative: a 409 is safer than
                // risking a duplicate run.
                tracing::warn!(
                    key,
                    "idempotency claim exhausted retries; reporting conflict"
                );
                Ok(Claim::Conflict)
            }


            /// Finalize one all-terminal `sharded` parent (#1168, R30).
            async fn sweep_one(
                &self,
                run_id: &str,
            ) -> Result<
                Option<$crate::serve::history::RunRecord>,
                $crate::serve::history::sql::SweepSkip,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::RunHistory as _;
                use $crate::serve::history::RunStatus;
                use $crate::serve::history::sql::{self, SweepSkip};
                let conn = |e: sqlx::Error| {
                    let e = sql::classify_backend_error(e);
                    if e.is_unreachable() {
                        SweepSkip::Connection(e)
                    } else {
                        SweepSkip::Write(e.to_string())
                    }
                };
                let progress = self
                    .shard_progress(run_id)
                    .await
                    .map_err(|e| {
                        if e.is_unreachable() {
                            SweepSkip::Connection(e)
                        } else {
                            SweepSkip::Progress(e.to_string())
                        }
                    })?;
                if !progress.all_terminal() {
                    return Ok(None);
                }
                let (status, error) = progress.parent_outcome();
                // Read-modify-write the body so the surfaced record stays
                // consistent (status, finished_at, error) with the column.
                let Some(body_row) = sqlx::query(&self.stmts.select_body)
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(conn)?
                else {
                    return Ok(None);
                };
                let body: String = body_row.try_get("body").map_err(conn)?;
                let mut rec = sql::decode_body(&body)
                    .map_err(|e| SweepSkip::Undecodable(e.to_string()))?;
                if rec.status != RunStatus::Sharded {
                    return Ok(None);
                }
                let now = chrono::Utc::now();
                rec.status = status;
                rec.finished_at = Some(now);
                if error.is_some() {
                    rec.error = error;
                }
                let new_body = sql::encode_body(&rec)
                    .map_err(|e| SweepSkip::Write(e.to_string()))?;
                let (mut tx, delivery) = self
                    .begin_terminal(&rec, true)
                    .await
                    .map_err(|e| {
                        if e.is_unreachable() {
                            SweepSkip::Connection(e)
                        } else {
                            SweepSkip::Write(e.to_string())
                        }
                    })?;
                let n: u64 = sqlx::query(&self.stmts.finalize_sharded_parent)
                    .bind(rec.status.as_str())
                    .bind(sql::fmt_ts(now))
                    .bind(&new_body)
                    .bind(run_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(conn)?
                    .rows_affected();
                let won = self
                    .commit_terminal(tx, &rec, delivery, n, $crate::serve::history::sql::TerminalEvents::ShardUnion)
                    .await
                    .map_err(|e| {
                        if e.is_unreachable() {
                            SweepSkip::Connection(e)
                        } else {
                            SweepSkip::Write(e.to_string())
                        }
                    })?;
                if !won {
                    return Ok(None);
                }
                $crate::serve::metrics::record_run_finished(
                    rec.status,
                    rec.status.finished_reason(),
                );
                tracing::info!(
                    run_id,
                    shards = progress.total,
                    failed = progress.failed,
                    "sharded run finalized by sweep (F11)"
                );
                Ok(Some(rec))
            }

            /// Count and remember one parent the sweep skipped.
            fn note_sweep_skip(&self, run_id: &str, skip: &$crate::serve::history::sql::SweepSkip) {
                use $crate::serve::history::sql::SweepSkip;
                let reason = match skip {
                    SweepSkip::Undecodable(_) => "undecodable",
                    SweepSkip::Progress(_) => "progress",
                    SweepSkip::Write(_) | SweepSkip::Connection(_) => "write",
                };
                metrics::counter!("faucet_serve_sweep_skipped_total", "reason" => reason)
                    .increment(1);
                let mut blocked = self
                    .sweep_blocked
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let SweepSkip::Undecodable(why) = skip {
                    let entry = blocked
                        .entry(run_id.to_string())
                        .or_insert_with(|| (chrono::Utc::now(), 0));
                    entry.1 += 1;
                    // Loud once an hour per run: a parent only a newer binary
                    // can read stays `sharded` until one does.
                    if entry.1 == 1 || entry.1 % 1800 == 0 {
                        tracing::error!(
                            run_id,
                            error = %why,
                            first_seen = %entry.0,
                            "cluster: a sharded run whose shards are all terminal cannot be \
                             finalized by this binary (its record is unreadable here); it is \
                             left for a binary that can read it"
                        );
                    }
                } else {
                    tracing::warn!(run_id, reason, "cluster: sweep skipped a sharded parent");
                }
            }

            /// Drop the blocked entries a batch over `(start, upper]` (`None`:
            /// to the end) covered without skipping them again.
            fn reconcile_sweep_blocked(&self, start: &str, upper: Option<&str>, noted: &[String]) {
                let mut blocked = self
                    .sweep_blocked
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                blocked.retain(|id, _| {
                    let covered = id.as_str() > start && upper.is_none_or(|u| id.as_str() <= u);
                    !covered || noted.contains(id)
                });
            }

            /// Decode one `faucet_serve_log_ship` row (#806).
            fn decode_log_ship_row<R>(
                r: &R,
            ) -> Result<
                $crate::serve::history::LogShipRow,
                $crate::serve::history::HistoryError,
            >
            where
                R: sqlx::Row,
                for<'c> &'c str: sqlx::ColumnIndex<R>,
                for<'v> String: sqlx::Decode<'v, R::Database> + sqlx::Type<R::Database>,
            {
                use $crate::serve::history::sql::{LogShipColumns, classify_backend_error, decode_log_ship};
                let s = |c: &str| r.try_get::<String, _>(c).map_err(classify_backend_error);
                let o = |c: &str| r.try_get::<Option<String>, _>(c).map_err(classify_backend_error);
                Ok(decode_log_ship(LogShipColumns {
                    run_id: s("run_id")?,
                    total_seq: s("total_seq")?,
                    delivered_seq: o("delivered_seq")?,
                    delivered_at: o("delivered_at")?,
                    dropped: o("dropped")?,
                    last_error: o("last_error")?,
                    last_attempt_at: o("last_attempt_at")?,
                    failing_since: o("failing_since")?,
                    owner: o("owner")?,
                    lease_expires_at: o("lease_expires_at")?,
                    notified: o("notified")?,
                }))
            }

            /// Run a statement returning at most one `body` row and decode it.
            /// The stored text of one row's body, for a swap guarded by the
            /// text itself (#1190, SERVE-HIST-M1).
            async fn stored_body_text(
                &self,
                stmt: &str,
                key: &str,
            ) -> Result<Option<String>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(row) = sqlx::query(stmt)
                    .bind(key)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(None);
                };
                Ok(Some(row.try_get("body").map_err(backend)?))
            }

            async fn select_one_body<T: serde::de::DeserializeOwned>(
                &self,
                stmt: &str,
                binds: &[&str],
                what: &str,
            ) -> Result<Option<T>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut query = sqlx::query(stmt);
                for b in binds {
                    query = query.bind(*b);
                }
                let Some(row) = query.fetch_optional(&self.pool).await.map_err(backend)? else {
                    return Ok(None);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                Ok(Some($crate::serve::history::sql::decode_json(&body, what)?))
            }

            /// Run a tenant-scoped connection write; whether it wrote a row.
            async fn connection_write_in_tenant(
                &self,
                stmt: &str,
                connection: &$crate::serve::history::tenants::ConnectionRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let n = sqlx::query(stmt)
                    .bind(&connection.tenant)
                    .bind(&connection.name)
                    .bind(connection.status.as_str())
                    .bind(sql::fmt_ts(connection.updated_at))
                    .bind(sql::encode_json(connection, "connection")?)
                    .bind(&connection.tenant)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n == 1)
            }

            /// Run a statement returning `body` rows and decode each.
            async fn select_bodies<T: serde::de::DeserializeOwned>(
                &self,
                stmt: &str,
                binds: &[&str],
                what: &str,
            ) -> Result<Vec<T>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut query = sqlx::query(stmt);
                for b in binds {
                    query = query.bind(*b);
                }
                let rows = query.fetch_all(&self.pool).await.map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let body: String = row.try_get("body").map_err(backend)?;
                    out.push($crate::serve::history::sql::decode_json(&body, what)?);
                }
                Ok(out)
            }

            /// [`select_bodies`](Self::select_bodies) that keeps going past a row
            /// that does not decode: it is reported under its key (`key_col`)
            /// with a fixed message, never its text (#1190, SERVE-HIST-M2).
            async fn select_bodies_lenient<T: serde::de::DeserializeOwned>(
                &self,
                stmt: &str,
                key_col: &str,
                what: &str,
            ) -> Result<$crate::serve::history::Lenient<T>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let keyed = stmt.replacen("SELECT body", &format!("SELECT {key_col} AS k, body"), 1);
                let rows = sqlx::query(&keyed)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                let mut unreadable = Vec::new();
                for row in rows {
                    let key: String = row.try_get("k").map_err(backend)?;
                    let body: String = row.try_get("body").map_err(backend)?;
                    match $crate::serve::history::sql::decode_json(&body, what) {
                        Ok(v) => out.push(v),
                        Err(_) => unreadable.push($crate::serve::history::Unreadable {
                            key,
                            error: format!("the stored {what} does not decode"),
                        }),
                    }
                }
                Ok($crate::serve::history::Lenient { rows: out, unreadable })
            }

            /// Borrow the underlying pool (tests close it to exercise fallback).
            pub fn pool(&self) -> &$pool {
                &self.pool
            }
        }

        #[async_trait::async_trait]
        impl $crate::serve::history::RunHistory for $name {
            async fn db_now(
                &self,
            ) -> Result<chrono::DateTime<chrono::Utc>, $crate::serve::history::HistoryError> {
                self.read_db_now().await
            }

            fn set_file_pins(&self, pins: Vec<$crate::serve::history::templates::Pin>) {
                if let Ok(mut p) = self.file_pins.write() {
                    *p = pins;
                }
            }

            fn file_pins(&self) -> Vec<$crate::serve::history::templates::Pin> {
                self.file_pins.read().map(|p| p.clone()).unwrap_or_default()
            }

            async fn claim_idempotency(
                &self,
                key: &str,
                fingerprint: &str,
                run_id: &str,
                window: std::time::Duration,
            ) -> Result<$crate::serve::history::Claim, $crate::serve::history::HistoryError> {
                self.claim_idem_inner(key, fingerprint, run_id, window, None)
                    .await
            }

            async fn claim_idempotency_confirmed(
                &self,
                key: &str,
                fingerprint: &str,
                run_id: &str,
                window: std::time::Duration,
                policy: $crate::serve::history::InDoubtPolicy,
            ) -> Result<$crate::serve::history::Claim, $crate::serve::history::HistoryError> {
                self.claim_idem_inner(key, fingerprint, run_id, window, Some(policy))
                    .await
            }

            async fn idempotency_set_digest(
                &self,
                key: &str,
                run_id: &str,
                digest: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.idem_set_digest)
                    .bind(format!("{run_id}:{digest}"))
                    .bind(key)
                    .bind(run_id)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn idempotency_by_digest(
                &self,
                key: &str,
                digest: &str,
                window: std::time::Duration,
            ) -> Result<Option<String>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let now = self.read_db_now().await?;
                let oldest = now
                    - chrono::Duration::from_std(window).unwrap_or_else(|_| chrono::Duration::days(3650));
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.idem_by_digest)
                    .bind(key)
                    .bind(digest)
                    .bind(sql::fmt_ts(oldest))
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                row.map(|r| r.try_get::<String, _>(0).map_err(backend))
                    .transpose()
            }

            async fn insert_new_confirming(
                &self,
                rec: &$crate::serve::history::RunRecord,
                idem_key: Option<&str>,
            ) -> Result<
                $crate::serve::history::AdmitOutcome,
                $crate::serve::history::HistoryError,
            > {
                use $crate::serve::history::AdmitOutcome;
                use $crate::serve::history::sql;
                let Some(key) = idem_key else {
                    return Ok(if self.insert_new(rec).await? {
                        AdmitOutcome::Inserted
                    } else {
                        AdmitOutcome::Exists
                    });
                };
                let body = sql::encode_body(rec)?;
                let submitted = sql::fmt_ts(rec.submitted_at);
                let finished = rec.finished_at.map(sql::fmt_ts);
                let db_now = self.read_db_now().await?;
                let lease = sql::fmt_ts(db_now + self.lease_ttl);
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                // The compare-and-swap that proves the claim is still this
                // run's: it row-locks the claim, and a takeover predicates on
                // the `claimed_at` and `phase` it changes (#1168, R56).
                let confirmed = sqlx::query(&self.stmts.confirm_idem)
                    .bind(sql::fmt_ts(db_now))
                    .bind(key)
                    .bind(&rec.run_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                if confirmed != 1 {
                    tx.rollback().await.map_err(backend)?;
                    return Ok(AdmitOutcome::ClaimLost);
                }
                let done = sqlx::query(&self.stmts.insert_new)
                    .bind(&rec.run_id)
                    .bind(rec.name.as_deref())
                    .bind(rec.status.as_str())
                    .bind(&submitted)
                    .bind(finished.as_deref())
                    .bind(rec.idempotency_key.as_deref())
                    .bind(&self.instance_id)
                    .bind(&lease)
                    .bind(&body)
                    .bind(&rec.pool)
                    .bind(rec.submitted_by.as_deref())
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                let inserted = done.rows_affected() == 1;
                if inserted {
                    for (k, v) in &rec.labels {
                        sqlx::query(&self.stmts.run_label_insert)
                            .bind(&rec.run_id)
                            .bind(k)
                            .bind(v)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                    }
                    sqlx::query(&self.stmts.run_labels_mark)
                        .bind(&rec.run_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                tx.commit().await.map_err(backend)?;
                Ok(if inserted {
                    AdmitOutcome::Inserted
                } else {
                    AdmitOutcome::Exists
                })
            }

            async fn upsert(
                &self,
                rec: &$crate::serve::history::RunRecord,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let body = sql::encode_body(rec)?;
                let submitted = sql::fmt_ts(rec.submitted_at);
                let finished = rec.finished_at.map(sql::fmt_ts);
                // Stamp this instance as the owner and start/renew the lease.
                // The owner/lease are SQL-column-only (never in the record body),
                // so the heartbeat can extend a lease without a body read-modify-
                // write race (#146 H7).
                let lease = sql::fmt_ts(self.read_db_now().await? + self.lease_ttl);
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                // Labels never change after submit: they are written with the
                // row, and a status update only fills them in when the row has
                // none (#975).
                let attempts = [
                    &self.stmts.update_run,
                    &self.stmts.insert_new,
                    &self.stmts.upsert,
                ];
                for (i, stmt) in attempts.into_iter().enumerate() {
                    let written = sqlx::query(stmt)
                        .bind(&rec.run_id)
                        .bind(rec.name.as_deref())
                        .bind(rec.status.as_str())
                        .bind(&submitted)
                        .bind(finished.as_deref())
                        .bind(rec.idempotency_key.as_deref())
                        .bind(&self.instance_id)
                        .bind(&lease)
                        .bind(&body)
                        .bind(&rec.pool)
                        .bind(rec.submitted_by.as_deref())
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?
                        .rows_affected();
                    if written == 0 {
                        continue;
                    }
                    if i == 1 {
                        for (k, v) in &rec.labels {
                            sqlx::query(&self.stmts.run_label_insert)
                                .bind(&rec.run_id)
                                .bind(k)
                                .bind(v)
                                .execute(&mut *tx)
                                .await
                                .map_err(backend)?;
                        }
                        sqlx::query(&self.stmts.run_labels_mark)
                            .bind(&rec.run_id)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                    } else if !rec.labels.is_empty()
                        && sqlx::query(&self.stmts.run_labels_exist)
                            .bind(&rec.run_id)
                            .fetch_optional(&mut *tx)
                            .await
                            .map_err(backend)?
                            .is_none()
                    {
                        // A row written without its labels (a v6 peer, or a
                        // concurrent insert) gets them on its next write.
                        for (k, v) in &rec.labels {
                            sqlx::query(&self.stmts.run_label_insert_missing)
                                .bind(&rec.run_id)
                                .bind(k)
                                .bind(v)
                                .execute(&mut *tx)
                                .await
                                .map_err(backend)?;
                        }
                        sqlx::query(&self.stmts.run_labels_mark)
                            .bind(&rec.run_id)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                    }
                    break;
                }
                tx.commit().await.map_err(backend)?;
                Ok(())
            }

            async fn insert_new(
                &self,
                rec: &$crate::serve::history::RunRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let body = sql::encode_body(rec)?;
                let submitted = sql::fmt_ts(rec.submitted_at);
                let finished = rec.finished_at.map(sql::fmt_ts);
                let lease = sql::fmt_ts(self.read_db_now().await? + self.lease_ttl);
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                let done = sqlx::query(&self.stmts.insert_new)
                    .bind(&rec.run_id)
                    .bind(rec.name.as_deref())
                    .bind(rec.status.as_str())
                    .bind(&submitted)
                    .bind(finished.as_deref())
                    .bind(rec.idempotency_key.as_deref())
                    .bind(&self.instance_id)
                    .bind(&lease)
                    .bind(&body)
                    .bind(&rec.pool)
                    .bind(rec.submitted_by.as_deref())
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                let inserted = done.rows_affected() == 1;
                if inserted {
                    for (k, v) in &rec.labels {
                        sqlx::query(&self.stmts.run_label_insert)
                            .bind(&rec.run_id)
                            .bind(k)
                            .bind(v)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                    }
                    sqlx::query(&self.stmts.run_labels_mark)
                        .bind(&rec.run_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                tx.commit().await.map_err(backend)?;
                Ok(inserted)
            }

            async fn get(
                &self,
                id: &str,
            ) -> Result<
                Option<$crate::serve::history::RunRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let row = sqlx::query(&self.stmts.select_body)
                    .bind(id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?;
                match row {
                    None => Ok(None),
                    Some(r) => {
                        let body: String = r
                            .try_get("body")
                            .map_err($crate::serve::history::sql::classify_backend_error)?;
                        Ok(Some(sql::decode_body(&body)?))
                    }
                }
            }

            async fn list(
                &self,
                filter: &$crate::serve::history::ListFilter,
            ) -> Result<$crate::serve::history::ListPage, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::ListPage;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;

                // Keyset pagination: a `<submitted_at>~<run_id>` cursor carries
                // its own position; a bare run id (the older form) is looked up,
                // and an unknown one starts from the top.
                let decoded = filter
                    .cursor
                    .as_deref()
                    .and_then($crate::serve::history::decode_run_cursor);
                let (cursor_ts, cur_id): (Option<String>, Option<String>) = match (&filter.cursor, decoded) {
                    (_, Some((ts, id))) => (Some(sql::fmt_ts(ts)), Some(id)),
                    (None, None) => (None, None),
                    (Some(c), None) => {
                        let ts = sqlx::query(&self.stmts.select_submitted)
                            .bind(c)
                            .fetch_optional(&self.pool)
                            .await
                            .map_err(backend)?
                            .map(|r| r.try_get::<String, _>("submitted_at"))
                            .transpose()
                            .map_err(backend)?;
                        let id = ts.as_ref().map(|_| c.clone());
                        (ts, id)
                    }
                };
                let cur_id = cur_id.as_deref();

                // Multi-status via a comma-wrapped membership test: bind
                // `,completed,failed,` and match `,<status>,` as a substring (the
                // clause is `position`/`instr` per dialect). None = every status.
                let status_s: Option<String> = if filter.status.is_empty() {
                    None
                } else {
                    Some(format!(
                        ",{},",
                        filter
                            .status
                            .iter()
                            .map(|s| s.as_str())
                            .collect::<Vec<_>>()
                            .join(",")
                    ))
                };
                let status_s = status_s.as_deref();
                let name_s = filter.name.as_deref();
                let since_s = filter.since.map(sql::fmt_ts);
                let until_s = filter.until.map(sql::fmt_ts);
                let limit = filter.limit.max(1);
                let fetch_n = limit as i64 + 1; // +1 to detect a next page

                let (list_sql, label_binds) = self
                    .stmts
                    .list_query(filter);
                let mut q = sqlx::query(&list_sql)
                    .bind(status_s)
                    .bind(status_s)
                    .bind(name_s)
                    .bind(name_s)
                    .bind(since_s.as_deref())
                    .bind(since_s.as_deref())
                    .bind(until_s.as_deref())
                    .bind(until_s.as_deref())
                    .bind(cursor_ts.as_deref())
                    .bind(cursor_ts.as_deref())
                    .bind(cursor_ts.as_deref())
                    .bind(cur_id)
                    .bind(filter.tenant.as_deref())
                    .bind(filter.tenant.as_deref())
                    .bind(filter.submitted_by.as_deref())
                    .bind(filter.submitted_by.as_deref());
                for b in &label_binds {
                    q = q.bind(b.as_str());
                }
                let rows = q
                    .bind(fetch_n)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;

                let mut runs = Vec::with_capacity(rows.len());
                for r in &rows {
                    let body: String = r.try_get("body").map_err(backend)?;
                    runs.push(sql::decode_body(&body)?);
                }
                let next_cursor = if runs.len() > limit {
                    Some($crate::serve::history::encode_run_cursor(&runs[limit - 1]))
                } else {
                    None
                };
                runs.truncate(limit);
                Ok(ListPage { runs, next_cursor })
            }

            async fn count_by_status(
                &self,
                filter: &$crate::serve::history::ListFilter,
            ) -> Result<
                $crate::serve::history::StatusCounts,
                $crate::serve::history::HistoryError,
            > {
                use $crate::serve::history::sql;
                let status_s: Option<String> = (!filter.status.is_empty()).then(|| {
                    format!(
                        ",{},",
                        filter
                            .status
                            .iter()
                            .map(|s| s.as_str())
                            .collect::<Vec<_>>()
                            .join(",")
                    )
                });
                let since_s = filter.since.map(sql::fmt_ts);
                let until_s = filter.until.map(sql::fmt_ts);
                let none: Option<&str> = None;
                let (count_sql, label_binds) = self
                    .stmts
                    .count_query(filter);
                let mut q = sqlx::query(&count_sql)
                    .bind(status_s.as_deref())
                    .bind(status_s.as_deref())
                    .bind(filter.name.as_deref())
                    .bind(filter.name.as_deref())
                    .bind(since_s.as_deref())
                    .bind(since_s.as_deref())
                    .bind(until_s.as_deref())
                    .bind(until_s.as_deref())
                    .bind(none)
                    .bind(none)
                    .bind(none)
                    .bind(none)
                    .bind(filter.tenant.as_deref())
                    .bind(filter.tenant.as_deref())
                    .bind(filter.submitted_by.as_deref())
                    .bind(filter.submitted_by.as_deref());
                for b in &label_binds {
                    q = q.bind(b.as_str());
                }
                {
                    use sqlx::Row as _;
                    let backend = $crate::serve::history::sql::classify_backend_error;
                    let mut counts = $crate::serve::history::StatusCounts::new();
                    for row in q.fetch_all(&self.pool).await.map_err(backend)? {
                        let status: String = row.try_get("status").map_err(backend)?;
                        let n: i64 = row.try_get("n").map_err(backend)?;
                        counts.insert(status, u64::try_from(n).unwrap_or_default());
                    }
                    Ok(counts)
                }
            }

            async fn delete(
                &self,
                id: &str,
            ) -> Result<$crate::serve::history::DeleteOutcome, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::DeleteOutcome;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let status: Option<String> = sqlx::query(&self.stmts.select_status)
                    .bind(id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                    .map(|r| r.try_get::<String, _>("status"))
                    .transpose()
                    .map_err(backend)?;
                match status {
                    None => Ok(DeleteOutcome::NotFound),
                    Some(s) if !sql::parse_status(&s).is_terminal() => {
                        Ok(DeleteOutcome::StillRunning)
                    }
                    Some(_) => {
                        let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                        sqlx::query(&self.stmts.delete)
                            .bind(id)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                        sqlx::query(&self.stmts.run_labels_delete)
                            .bind(id)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                        tx.commit().await.map_err(backend)?;
                        sqlx::query(&self.stmts.tenant_run_delete)
                            .bind(id)
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?;
                        // Drop the run's idempotency claim too, so a replay of
                        // the key starts fresh instead of 404-ing on the deleted
                        // record until the claim self-expires (#146 M8). Scoped
                        // by run_id, so a newer run that re-claimed the same key
                        // keeps its claim.
                        sqlx::query(&self.stmts.delete_idem_by_run)
                            .bind(id)
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?;
                        // Drop the run's shard rows too (Mode B, #230), so a
                        // deleted run leaves no orphaned shard rows that would
                        // otherwise leak unboundedly (F25).
                        sqlx::query(&self.stmts.delete_shards_by_run)
                            .bind(id)
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?;
                        sqlx::query(&self.stmts.budget_delete)
                            .bind(id)
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?;
                        Ok(DeleteOutcome::Deleted)
                    }
                }
            }

            async fn release_idempotency(
                &self,
                run_id: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                sqlx::query(&self.stmts.delete_idem_by_run)
                    .bind(run_id)
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?;
                Ok(())
            }

            async fn purge_expired(
                &self,
                retain_for: std::time::Duration,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let now = chrono::Utc::now();
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                // The events of the runs this purge removes go with them, and
                // the highest `seq` removed is kept in meta so a reader can tell
                // a purged event from one that never existed (#1184).
                {
                    use sqlx::Row as _;
                    let purged_max: Option<i64> = sqlx::query(&self.stmts.datasets.purge_max_seq)
                        .bind(sql::threshold(now, retain_for))
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(backend)?
                        .try_get("m")
                        .map_err(backend)?;
                    if let Some(max) = purged_max {
                        let prior: Option<i64> = sqlx::query(&self.stmts.meta_select)
                            .bind("dataset_events_purged_through")
                            .fetch_optional(&mut *tx)
                            .await
                            .map_err(backend)?
                            .and_then(|r| r.try_get::<String, _>("value").ok())
                            .and_then(|v| v.parse().ok());
                        sqlx::query(&self.stmts.meta_upsert)
                            .bind("dataset_events_purged_through")
                            .bind(prior.map_or(max, |p| p.max(max)).to_string())
                            .bind(sql::fmt_ts(now))
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                        sqlx::query(&self.stmts.datasets.purge_events)
                            .bind(sql::threshold(now, retain_for))
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                    }
                }
                // Events whose run was deleted by hand are found by no purge of
                // runs. They go once they are older than the retention window
                // (so an update nobody consumed yet is not lost at delete time),
                // and the purge mark advances for them too (#1190, DSTRIG-L5).
                {
                    use sqlx::Row as _;
                    let orphan_max: Option<i64> = sqlx::query(&self.stmts.datasets.orphan_max_seq)
                        .bind(sql::threshold(now, retain_for))
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(backend)?
                        .try_get("m")
                        .map_err(backend)?;
                    if let Some(max) = orphan_max {
                        let prior: Option<i64> = sqlx::query(&self.stmts.meta_select)
                            .bind("dataset_events_purged_through")
                            .fetch_optional(&mut *tx)
                            .await
                            .map_err(backend)?
                            .and_then(|r| r.try_get::<String, _>("value").ok())
                            .and_then(|v| v.parse().ok());
                        sqlx::query(&self.stmts.meta_upsert)
                            .bind("dataset_events_purged_through")
                            .bind(prior.map_or(max, |p| p.max(max)).to_string())
                            .bind(sql::fmt_ts(now))
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                        sqlx::query(&self.stmts.datasets.purge_orphan_events)
                            .bind(sql::threshold(now, retain_for))
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                    }
                }
                let removed = sqlx::query(&self.stmts.purge_runs)
                    .bind(sql::threshold(now, retain_for))
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?
                    .rows_affected() as usize;
                sqlx::query(&self.stmts.callbacks.purge)
                    .bind((now - retain_for).timestamp_micros())
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                tx.commit().await.map_err(backend)?;
                // Drop expired idempotency claims too (best-effort), on the
                // database's clock like the claims themselves.
                let db_now = self.read_db_now().await.unwrap_or(now);
                let _ = sqlx::query(&self.stmts.purge_idem)
                    .bind(sql::threshold(db_now, self.idem_retention))
                    .execute(&self.pool)
                    .await;
                // Drop membership rows that have not heartbeated within the
                // run-retention window (far longer than the lease, so this never
                // prunes a live member — that's `live_instances(ttl)`'s job).
                let _ = sqlx::query(&self.stmts.prune_instances)
                    .bind(sql::threshold(db_now, retain_for))
                    .execute(&self.pool)
                    .await;
                let _ = sqlx::query(&self.stmts.prune_instance_caps)
                    .execute(&self.pool)
                    .await;
                // Drop audit records older than the run-retention window (#205).
                let audit_removed = sqlx::query(&self.stmts.purge_audit)
                    .bind(sql::threshold(now, retain_for))
                    .execute(&self.pool)
                    .await
                    .map(|r| r.rows_affected())
                    .unwrap_or(0);
                // The orphan sweeps are whole-table anti-joins: they run when
                // a purge just removed rows they could now find, and otherwise
                // at most once per `ORPHAN_SWEEP_EVERY` per process (#1190,
                // SERVE-HIST-L4). A row left meanwhile is joined only by id,
                // so it is harmless until the next sweep.
                let sweep = sql::orphan_sweep_due(removed > 0, now.timestamp_millis());
                if sweep {
                    // Reclaim shard rows whose parent run was just purged (F25),
                    // and the other tables keyed by run id. Best-effort.
                    let _ = sqlx::query(&self.stmts.purge_orphan_run_labels)
                        .execute(&self.pool)
                        .await;
                    let _ = sqlx::query(&self.stmts.purge_orphan_shards)
                        .execute(&self.pool)
                        .await;
                    let _ = sqlx::query(&self.stmts.purge_orphan_tenant_runs)
                        .execute(&self.pool)
                        .await;
                    let _ = sqlx::query(&self.stmts.purge_orphan_budgets)
                        .execute(&self.pool)
                        .await;
                }
                if sweep || audit_removed > 0 {
                    let _ = sqlx::query(&self.stmts.purge_audit_tenants)
                        .execute(&self.pool)
                        .await;
                }
                Ok(removed)
            }

            async fn recover_orphans(&self) -> Result<usize, $crate::serve::history::HistoryError> {
                self.recover_orphans_where(None).await
            }

            async fn repair_labels(
                &self,
                limit: usize,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                let mut done = 0usize;
                let mut after = String::new();
                while done < limit {
                    let (n, last) = $crate::serve::history::sql::label_batch!(
                        &self.pool,
                        $begin_write,
                        &after,
                        $crate::serve::history::sql::LABEL_BATCH
                    )?;
                    if n == 0 {
                        break;
                    }
                    done += n;
                    after = last.unwrap_or(after);
                }
                Ok(done)
            }

            async fn recover_orphans_of_peers(
                &self,
                forgotten: &[String],
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                self.recover_orphans_where(Some(forgotten)).await
            }

            async fn renew_leases_except(
                &self,
                skip: &[String],
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let new_lease = sql::fmt_ts(self.read_db_now().await? + self.lease_ttl);
                let stmt = self.stmts.renew_leases_except_query(skip.len());
                let mut q = sqlx::query(&stmt).bind(new_lease).bind(&self.instance_id);
                for id in skip {
                    q = q.bind(id);
                }
                let mut tx = self.lease_tx().await?;
                let done = match tx.as_mut() {
                    Some(tx) => q.execute(&mut **tx).await,
                    None => q.execute(&self.pool).await,
                }
                .map_err(backend)?;
                if let Some(tx) = tx {
                    tx.commit().await.map_err(backend)?;
                }
                Ok(done.rows_affected() as usize)
            }

            async fn leases_lost(
                &self,
                keys: &[$crate::serve::history::LeaseKey],
            ) -> Result<Vec<$crate::serve::history::LeaseKey>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut lost = Vec::new();
                for chunk in keys.chunks($crate::serve::history::sql::LEASES_LOST_CHUNK) {
                    let (shards, runs): (Vec<&$crate::serve::history::LeaseKey>, Vec<&$crate::serve::history::LeaseKey>) =
                        chunk.iter().partition(|k| k.key.contains("::"));
                    let stmt = self.stmts.leases_lost_query(runs.len(), shards.len());
                    let mut q = sqlx::query(&stmt);
                    for lease in &runs {
                        q = q.bind(lease.key.as_str());
                    }
                    for lease in &shards {
                        let (run_id, shard_id) =
                            lease.key.split_once("::").unwrap_or((&lease.key, ""));
                        q = q.bind(run_id).bind(shard_id);
                    }
                    let mut tx = self.lease_tx().await?;
                    let rows = match tx.as_mut() {
                        Some(tx) => q.fetch_all(&mut **tx).await,
                        None => q.fetch_all(&self.pool).await,
                    }
                    .map_err(backend)?;
                    if let Some(tx) = tx {
                        tx.commit().await.map_err(backend)?;
                    }
                    for row in rows {
                        let run_id: String = row.try_get("run_id").map_err(backend)?;
                        let shard_id: String = row.try_get("shard_id").map_err(backend)?;
                        let owner: Option<String> = row.try_get("owner").map_err(backend)?;
                        let status: String = row.try_get("status").map_err(backend)?;
                        let stored_claim: Option<String> =
                            row.try_get("claim").map_err(backend)?;
                        let key = if shard_id.is_empty() {
                            run_id.clone()
                        } else {
                            crate::serve::registry::shard_key(&run_id, &shard_id)
                        };
                        let live: &[&str] = if shard_id.is_empty() {
                            &["pending", "queued", "running"]
                        } else {
                            &["pending", "running"]
                        };
                        // Every local execution of the key is judged on its own
                        // claim: a superseded attempt is lost, the live one is not.
                        for lease in chunk.iter().filter(|k| k.key == key) {
                            if $crate::serve::history::sql::held_by_peer(
                                owner.as_deref(),
                                &status,
                                &self.instance_id,
                                live,
                                stored_claim.as_deref(),
                                lease.claim.as_ref().map(|c| c.as_str()),
                            ) {
                                lost.push(lease.clone());
                            }
                        }
                    }
                }
                Ok(lost)
            }

            async fn probe_write(&self) -> Result<(), $crate::serve::history::HistoryError> {
                sqlx::query("UPDATE faucet_serve_schema SET version = version WHERE id = 'schema'")
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?;
                Ok(())
            }

            async fn lease_lost(
                &self,
                run_id: &str,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                self.lease_lost_inner(run_id, None, false).await
            }

            async fn lease_lost_claimed(
                &self,
                run_id: &str,
                claim: Option<&$crate::serve::history::ClaimToken>,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                self.lease_lost_inner(run_id, claim, true).await
            }

            async fn shard_lease_lost(
                &self,
                run_id: &str,
                shard_id: &str,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                self.shard_lease_lost_inner(run_id, shard_id, None, false)
                    .await
            }

            async fn shard_lease_lost_claimed(
                &self,
                run_id: &str,
                shard_id: &str,
                claim: Option<&$crate::serve::history::ClaimToken>,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                self.shard_lease_lost_inner(run_id, shard_id, claim, true)
                    .await
            }

            async fn renew_leases(&self) -> Result<usize, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let new_lease = sql::fmt_ts(self.read_db_now().await? + self.lease_ttl);
                let q = sqlx::query(&self.stmts.renew_leases)
                    .bind(&new_lease)
                    .bind(&self.instance_id);
                let mut tx = self.lease_tx().await?;
                let done = match tx.as_mut() {
                    Some(tx) => q.execute(&mut **tx).await,
                    None => q.execute(&self.pool).await,
                }
                .map_err(backend)?;
                if let Some(tx) = tx {
                    tx.commit().await.map_err(backend)?;
                }
                Ok(done.rows_affected() as usize)
            }

            async fn claim_pending(
                &self,
                limit: usize,
                pools: &[String],
            ) -> Result<Vec<$crate::serve::history::RunRecord>, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::RunStatus;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                if limit == 0 {
                    return Ok(Vec::new());
                }
                let lease = sql::fmt_ts(self.read_db_now().await? + self.lease_ttl);

                // 1. Candidate pending runs (oldest first), with their bodies.
                //    The window looks past `limit` so a few records this
                //    binary cannot read (a newer instance's, mid-upgrade) do
                //    not hold back every run behind them.
                let window = sql::claim_window(limit);
                let pools = sql::claim_pools(pools);
                let mut scan = self.run_scan.lock().await;
                let (submitted_at, last_id) = scan.start(&pools).unwrap_or_default();
                let rows = sqlx::query(&self.stmts.select_pending)
                    .bind(&pools)
                    .bind(&submitted_at)
                    .bind(&last_id)
                    .bind(window as i64)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;

                // Per-row conditional claim (1 SELECT + N guarded UPDATEs). The
                // batch is bounded by the caller's free permits (small), and this
                // is portable across Postgres + SQLite — deliberately NOT a
                // Postgres-only `FOR UPDATE SKIP LOCKED`. One row's problem
                // never discards the runs already won: those are owned by this
                // instance now, and must be returned to be run.
                let mut claimed = Vec::new();
                let mut last_examined = None;
                for row in &rows {
                    if claimed.len() >= limit {
                        break;
                    }
                    last_examined = Some(row);
                    let (run_id, body): (String, String) =
                        match (row.try_get("run_id"), row.try_get("body")) {
                            (Ok(id), Ok(body)) => (id, body),
                            (Err(e), _) | (_, Err(e)) => {
                                metrics::counter!("faucet_serve_claim_unreadable_total", "kind" => "run").increment(1);
                                tracing::warn!(error = %e, "claim: unreadable pending row; skipped");
                                continue;
                            }
                        };
                    // Flip the record to Running and rewrite the body so the column
                    // and the (source-of-truth) body stay consistent — a GET right
                    // after the claim must not show a stale `pending`.
                    let mut r = match sql::decode_body(&body) {
                        Ok(r) => r,
                        Err(e) => {
                            metrics::counter!("faucet_serve_claim_unreadable_total", "kind" => "run").increment(1);
                            tracing::warn!(
                                run_id = %run_id,
                                error = %e,
                                "claim: this instance cannot read the pending run's record; left \
                                 for an instance that can"
                            );
                            continue;
                        }
                    };
                    r.status = RunStatus::Running;
                    let new_body = sql::encode_body(&r)?;
                    // The claim's own identity (#1168): every later fenced
                    // write of this run presents it.
                    let token = $crate::serve::history::ClaimToken::mint();
                    // 2. Conditional claim — only the first committer wins.
                    let won = match sqlx::query(&self.stmts.claim_one)
                        .bind(&self.instance_id)
                        .bind(&lease)
                        .bind(&new_body)
                        .bind(token.as_str())
                        .bind(&run_id)
                        .execute(&self.pool)
                        .await
                    {
                        Ok(done) => done.rows_affected(),
                        Err(e) if claimed.is_empty() => return Err(backend(e)),
                        Err(e) => {
                            tracing::warn!(run_id = %run_id, error = %e, "claim: stopped early; keeping the runs already claimed");
                            break;
                        }
                    };
                    if won == 1 {
                        r.claim = Some(token);
                        claimed.push(r);
                    }
                }
                if claimed.len() < limit && rows.len() == window
                    && let Some(row) = last_examined
                    && let (Ok(at), Ok(id)) = (row.try_get("submitted_at"), row.try_get("run_id"))
                {
                    scan.advance(pools, (at, id));
                }
                Ok(claimed)
            }

            async fn reclaim_orphans(
                &self,
                max_attempts: u32,
            ) -> Result<$crate::serve::history::ReclaimReport, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::ReclaimReport;
                use $crate::serve::history::RunStatus;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let now = chrono::Utc::now();
                let now_s = sql::fmt_ts(now);
                let db_now = self.read_db_now().await?;
                let db_clock = self.db_clock_owners().await?;

                let rows = sqlx::query(&self.stmts.reclaim_select)
                    .bind(sql::expired_by(db_now))
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;

                let mut report = ReclaimReport::default();
                for row in &rows {
                    let body: String = row.try_get("body").map_err(backend)?;
                    let owner: Option<String> = row.try_get("owner").map_err(backend)?;
                    let held: Option<String> = row.try_get("lease_expires_at").map_err(backend)?;
                    let claim: Option<String> = row.try_get("claim").map_err(backend)?;
                    let claim_started: Option<String> =
                        row.try_get("claim_started").map_err(backend)?;
                    let before =
                        sql::reclaim_before(owner.as_deref(), &db_clock, db_now, self.lease_ttl);
                    if !sql::lease_older_than(held.as_deref(), &before) {
                        continue;
                    }
                    // A claim that never started anything cannot be a poison
                    // run: requeue it without spending an attempt (#1168).
                    let never_started = sql::claim_never_started(claim.as_deref(), claim_started.as_deref());
                    // A record this binary cannot read is left for an instance
                    // that can, rather than stopping every other reclaim.
                    let mut rec = match sql::decode_body(&body) {
                        Ok(rec) => rec,
                        Err(e) => {
                            tracing::warn!(error = %e, "reclaim: unreadable run record; skipped");
                            continue;
                        }
                    };
                    let next_attempt = rec.attempt + 1;
                    // Cap is on the attempts already made: a run that has been
                    // reclaimed fewer than `max_attempts` times gets another try;
                    // once it reaches the cap it is poisoned.
                    if never_started || rec.attempt < max_attempts {
                        // Re-queue for another instance to re-run.
                        if !never_started {
                            rec.attempt = next_attempt;
                        }
                        rec.status = RunStatus::Pending;
                        let new_body = sql::encode_body(&rec)?;
                        let n = sqlx::query(&self.stmts.reclaim_requeue)
                            .bind(&new_body)
                            .bind(&rec.run_id)
                            .bind(&before)
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?
                            .rows_affected();
                        if n == 1 {
                            report.requeued += 1;
                        }
                    } else {
                        // Poison: too many attempts.
                        rec.attempt = next_attempt;
                        rec.status = RunStatus::Failed;
                        rec.finished_at = Some(now);
                        rec.error = Some(format!(
                            "run reclaimed {next_attempt} times after its owning instance's \
                             lease expired; giving up (poison run)"
                        ));
                        if rec.elapsed_secs.is_none()
                            && let Some(started) = rec.started_at
                        {
                            rec.elapsed_secs =
                                (now - started).to_std().ok().map(|d| d.as_secs_f64());
                        }
                        let new_body = sql::encode_body(&rec)?;
                        let (mut tx, delivery) = self.begin_terminal(&rec, true).await?;
                        let n: u64 = sqlx::query(&self.stmts.reclaim_fail)
                            .bind(&now_s)
                            .bind(&new_body)
                            .bind(&rec.run_id)
                            .bind(&before)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?
                            .rows_affected();
                        if self.commit_terminal(tx, &rec, delivery, n, $crate::serve::history::sql::TerminalEvents::Given(&[])).await? {
                            report.failed += 1;
                        }
                    }
                }
                Ok(report)
            }

            async fn release_owned(
                &self,
                rec: &$crate::serve::history::RunRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let mut rec = rec.clone();
                rec.status = $crate::serve::history::RunStatus::Pending;
                rec.started_at = None;
                let n = sqlx::query(&self.stmts.release_owned)
                    .bind(sql::encode_body(&rec)?)
                    .bind(&rec.run_id)
                    .bind(&self.instance_id)
                    .bind(rec.fence().bind())
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?
                    .rows_affected();
                Ok(n == 1)
            }

            async fn finalize_owned(
                &self,
                rec: &$crate::serve::history::RunRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                let datasets = $crate::serve::history::dataset_writes_of(&rec.invocations);
                self.finalize_owned_with(rec, &datasets).await
            }

            async fn finalize_owned_with(
                &self,
                rec: &$crate::serve::history::RunRecord,
                datasets: &[$crate::serve::history::DatasetWrite],
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                // Defensive: a terminal record must carry finished_at, or
                // purge_runs (which requires finished_at IS NOT NULL) can never
                // reclaim it. Stamp it if a caller left it unset.
                let mut rec = rec.clone();
                if rec.status.is_terminal() && rec.finished_at.is_none() {
                    rec.finished_at = Some(chrono::Utc::now());
                }
                let body = sql::encode_body(&rec)?;
                let finished = rec.finished_at.map(sql::fmt_ts);
                let lease = sql::fmt_ts(self.read_db_now().await? + self.lease_ttl);
                let (mut tx, delivery) = self.begin_terminal(&rec, true).await?;
                let n: u64 = sqlx::query(&self.stmts.finalize_owned)
                    .bind(rec.status.as_str())
                    .bind(finished.as_deref())
                    .bind(&lease)
                    .bind(&body)
                    .bind(&rec.run_id)
                    .bind(&self.instance_id)
                    .bind(rec.fence().bind())
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                self.commit_terminal(
                    tx,
                    &rec,
                    delivery,
                    n,
                    $crate::serve::history::sql::TerminalEvents::Given(datasets),
                )
                .await
            }

            async fn finalize_sharded_parent(
                &self,
                run_id: &str,
                status: $crate::serve::history::RunStatus,
                finished_at: chrono::DateTime<chrono::Utc>,
                error: Option<String>,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::RunStatus;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                // Read the parent body, apply the terminal status, and write back
                // conditional on it still being `sharded` — so a concurrent
                // double-finalize from two instances has exactly one winner and
                // neither re-stamps owner/lease on the terminal record (F45).
                let Some(row) = sqlx::query(&self.stmts.select_body)
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(false);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                let mut rec = sql::decode_body(&body)?;
                if rec.status != RunStatus::Sharded {
                    return Ok(false);
                }
                rec.status = status;
                rec.finished_at = Some(finished_at);
                rec.error = error;
                let new_body = sql::encode_body(&rec)?;
                let (mut tx, delivery) = self.begin_terminal(&rec, true).await?;
                let n: u64 = sqlx::query(&self.stmts.finalize_sharded_parent)
                    .bind(status.as_str())
                    .bind(sql::fmt_ts(finished_at))
                    .bind(&new_body)
                    .bind(run_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                self.commit_terminal(
                    tx,
                    &rec,
                    delivery,
                    n,
                    $crate::serve::history::sql::TerminalEvents::ShardUnion,
                )
                .await
            }

            async fn dataset_events_after(
                &self,
                datasets: &[String],
                scope: &$crate::serve::history::EventScope,
                after: i64,
                limit: usize,
            ) -> Result<Vec<$crate::serve::history::DatasetEvent>, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                if datasets.is_empty() || (!scope.server && scope.tenants.is_empty()) {
                    return Ok(Vec::new());
                }
                let stmt = self.stmts.datasets.events_after(datasets.len(), scope);
                let mut q = sqlx::query(&stmt).bind(after);
                for d in datasets {
                    q = q.bind(d);
                }
                for t in &scope.tenants {
                    q = q.bind(t);
                }
                let rows = q
                    .bind(sql::sql_limit(limit))
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                rows.iter().map(|r| self.decode_event(r)).collect()
            }

            async fn dataset_events_newest(
                &self,
                query: &$crate::serve::history::NewestEvents,
            ) -> Result<Vec<$crate::serve::history::DatasetEvent>, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                if !query.scope.server && query.scope.tenants.is_empty() {
                    return Ok(Vec::new());
                }
                let nb = query.not_before.is_some();
                let stmt = self
                    .stmts
                    .datasets
                    .event_newest(&query.scope, query.completed_only, nb);
                let mut out = Vec::new();
                for (dataset, used) in &query.datasets {
                    let q = $crate::serve::history::sql::bind_event_filter!(sqlx::query(&stmt), dataset, *used, query);
                    if let Some(row) = q.fetch_optional(&self.pool).await.map_err(backend)? {
                        out.push(self.decode_event(&row)?);
                    }
                }
                Ok(out)
            }

            async fn dataset_events_unused(
                &self,
                query: &$crate::serve::history::NewestEvents,
            ) -> Result<Vec<$crate::serve::history::UnusedEvents>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                if !query.scope.server && query.scope.tenants.is_empty() {
                    return Ok(Vec::new());
                }
                let nb = query.not_before.is_some();
                let d = &self.stmts.datasets;
                let newest = d.event_newest(&query.scope, query.completed_only, nb);
                let floored = query.oldest_floor.is_some();
                let oldest = d.event_oldest(&query.scope, query.completed_only, nb, floored);
                let count = d.event_count(&query.scope, query.completed_only, nb);
                let mut out = Vec::new();
                for (dataset, used) in &query.datasets {
                    let Some(newest_row) = $crate::serve::history::sql::bind_event_filter!(sqlx::query(&newest), dataset, *used, query)
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(backend)?
                    else {
                        continue;
                    };
                    let newest = self.decode_event(&newest_row)?;
                    let oldest = match $crate::serve::history::sql::bind_event_filter!(sqlx::query(&oldest), dataset, *used, query, floored)
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(backend)?
                    {
                        Some(r) => self.decode_event(&r)?,
                        None => newest.clone(),
                    };
                    let waiting: i64 = $crate::serve::history::sql::bind_event_filter!(sqlx::query(&count), dataset, *used, query)
                        .fetch_one(&self.pool)
                        .await
                        .map_err(backend)?
                        .try_get("n")
                        .map_err(backend)?;
                    out.push($crate::serve::history::UnusedEvents {
                        oldest_at: oldest.finished_at,
                        newest,
                        waiting: u64::try_from(waiting).unwrap_or(0),
                    });
                }
                Ok(out)
            }

            async fn dataset_events_fence(
                &self,
            ) -> Result<(i64, chrono::DateTime<chrono::Utc>), $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                // The counter row's lock waits for every terminal write that
                // already bumped it (its events are in the count) and holds the
                // ones that come after until this returns; the clock is read
                // inside, so an event with a higher seq is stamped after it
                // (#1190, DSTRIG-L4).
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                if let Some(stmt) = &self.stmts.datasets.lock_timeout {
                    sqlx::query(stmt).execute(&mut *tx).await.map_err(backend)?;
                }
                let n: i64 = sqlx::query(&self.stmts.datasets.counter_lock)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(backend)?
                    .try_get("n")
                    .map_err(backend)?;
                let at = self.tx_now(&mut tx).await?;
                tx.commit().await.map_err(backend)?;
                Ok((n, sql::parse_ts(&at)))
            }

            async fn dataset_events_newest_seq(&self) -> Result<i64, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.datasets.newest_seq)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                row.map(|r| r.try_get::<i64, _>("n"))
                    .transpose()
                    .map_err(backend)
                    .map(|n| n.unwrap_or(0))
            }

            async fn dataset_events_oldest_seq(
                &self,
            ) -> Result<Option<i64>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.datasets.oldest_seq)
                    .fetch_one(&self.pool)
                    .await
                    .map_err(backend)?
                    .try_get::<Option<i64>, _>("m")
                    .map_err(backend)
            }

            async fn mark_run_rolled_back(
                &self,
                run_id: &str,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                let n = sqlx::query(&self.stmts.datasets.mark_rolled_back)
                    .bind(run_id)
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?
                    .rows_affected();
                Ok(n as usize)
            }

            async fn mark_run_datasets_rolled_back(
                &self,
                run_id: &str,
                dataset_ids: &[String],
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                if dataset_ids.is_empty() {
                    return Ok(0);
                }
                let mut total = 0usize;
                for chunk in dataset_ids.chunks(500) {
                    let text = format!(
                        "UPDATE faucet_serve_dataset_events SET rolled_back = 1 \
                         WHERE run_id = {} AND dataset_id IN ({})",
                        sql::bind_mark(&self.pool, 1),
                        sql::in_list(&self.pool, 2, chunk.len())
                    );
                    let mut q = sqlx::query(&text).bind(run_id);
                    for id in chunk {
                        q = q.bind(id);
                    }
                    total += q
                        .execute(&self.pool)
                        .await
                        .map_err(sql::classify_backend_error)?
                        .rows_affected() as usize;
                }
                Ok(total)
            }

            async fn reconcile_dataset_events(
                &self,
                limit: usize,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                // Only runs that finished after the upgrade created the table:
                // earlier history is never replayed.
                let Some(since) = self.meta_get("dataset_events_since").await? else {
                    return Ok(0);
                };
                let rows = sqlx::query(&self.stmts.datasets.sweep_select)
                    .bind(&since)
                    .bind(sql::sql_limit(limit))
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut settled = 0usize;
                for row in &rows {
                    let run_id: String = row.try_get("run_id").map_err(backend)?;
                    let body: String = row.try_get("body").map_err(backend)?;
                    let rec = match sql::decode_body(&body) {
                        Ok(rec) => rec,
                        Err(e) => {
                            // Decided with no events, so it never blocks the
                            // window of runs a tick looks at.
                            let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                            let at = self.tx_now(&mut tx).await?;
                            let marked = sqlx::query(&self.stmts.datasets.mark_run_if_unset)
                                .bind(&at)
                                .bind(&run_id)
                                .execute(&mut *tx)
                                .await
                                .map_err(backend)?
                                .rows_affected();
                            tx.commit().await.map_err(backend)?;
                            if marked == 1 {
                                tracing::error!(
                                    %run_id,
                                    error = %e,
                                    "dataset-event sweep: the run record cannot be decoded, so no dataset events \
                                     are recorded for it; no dataset_updated trigger fires for it"
                                );
                                $crate::serve::metrics::record_dataset_events_skipped("undecodable", 1);
                            }
                            continue;
                        }
                    };
                    let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                    // Run row first (the marker), then the counter: the order
                    // every terminal writer takes.
                    let at = self.tx_now(&mut tx).await?;
                    let marked = sqlx::query(&self.stmts.datasets.mark_run_if_unset)
                        .bind(&at)
                        .bind(&run_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?
                        .rows_affected();
                    if marked != 1 {
                        // Another instance settled it first.
                        tx.rollback().await.map_err(backend)?;
                        continue;
                    }
                    let writes: Vec<$crate::serve::history::DatasetWrite> =
                        if rec.labels.contains_key($crate::serve::handlers::dlq::LABEL_DLQ_REPLAY) {
                            // A replay is not a dataset update in this version.
                            Vec::new()
                        } else {
                            let shards = sqlx::query(&self.stmts.datasets.shard_datasets)
                                .bind(&run_id)
                                .fetch_all(&mut *tx)
                                .await
                                .map_err(backend)?;
                            if shards.is_empty() {
                                $crate::serve::history::dataset_writes_of(&rec.invocations)
                            } else {
                                self.shard_union(&run_id, &shards)?
                            }
                        };
                    // A recovered event carries the run's own finish time, not
                    // the sweep's: a trigger must not read an update that
                    // predates it as new.
                    let event_at = rec.finished_at.map(sql::fmt_ts).unwrap_or_else(|| at.clone());
                    let (written, _) = self
                        .write_dataset_events(&mut tx, &rec, &writes, Some(&event_at))
                        .await?;
                    tx.commit().await.map_err(backend)?;
                    if written > 0 {
                        $crate::serve::metrics::record_dataset_events(written as u64);
                    }
                    settled += 1;
                }
                if settled > 0 {
                    $crate::serve::metrics::record_dataset_events_reconciled(settled as u64);
                }
                Ok(settled)
            }

            fn durable_completion_callbacks(&self) -> bool {
                true
            }

            async fn claim_completion_callback(
                &self,
            ) -> Result<Option<$crate::serve::callback::ClaimedCompletion>, $crate::serve::history::HistoryError> {
                self.claim_completion_callback_excluding(&[]).await
            }

            async fn claim_completion_callback_excluding(
                &self,
                busy_hosts: &[String],
            ) -> Result<Option<$crate::serve::callback::ClaimedCompletion>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::{callback, history::sql};
                let backend = sql::classify_backend_error;
                let claim = uuid::Uuid::now_v7().to_string();
                let row = sqlx::query(&self.stmts.callbacks.claim)
                    .bind(&claim)
                    .bind(callback::CLAIM_LEASE_MICROS)
                    .bind(callback::DELIVERY_ATTEMPTS)
                    .bind($crate::serve::pools::bind_list(busy_hosts))
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                row.map(|row| {
                    let body: String = row.try_get("body").map_err(backend)?;
                    Ok(callback::ClaimedCompletion {
                        run_id: row.try_get("run_id").map_err(backend)?,
                        claim,
                        attempts: row.try_get("attempts").map_err(backend)?,
                        delivery: serde_json::from_str(&body),
                    })
                }).transpose()
            }

            async fn settle_completion_callback(
                &self,
                run_id: &str,
                claim: &str,
                outcome: &$crate::serve::callback::CompletionOutcome,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let (status, delay, error) = outcome.fields();
                let now = self.read_db_now().await?;
                let result = sqlx::query(&self.stmts.callbacks.settle)
                    .bind(run_id)
                    .bind(claim)
                    .bind(status)
                    .bind((now + delay).timestamp_micros())
                    .bind(error)
                    .bind(outcome.attempts_returned())
                    .execute(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?;
                Ok(result.rows_affected() == 1)
            }

            async fn completion_callback_status(
                &self,
                run_id: &str,
            ) -> Result<Option<$crate::serve::callback::CompletionStatus>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::{callback::CompletionStatus, history::sql};
                let backend = sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.callbacks.status)
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                row.map(|row| Ok(CompletionStatus {
                    state: row.try_get("state").map_err(backend)?,
                    attempts: row.try_get("attempts").map_err(backend)?,
                    error: row.try_get("error").map_err(backend)?,
                })).transpose()
            }

            async fn cancel_pending(
                &self,
                run_id: &str,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                self.finish_pending_cancel(run_id, true).await
            }

            async fn withdraw_pending(
                &self,
                run_id: &str,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                self.finish_pending_cancel(run_id, false).await
            }

            async fn pending_by_pool(
                &self,
            ) -> Result<Vec<(String, usize)>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.pending_by_pool)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for r in &rows {
                    let pool: String = r.try_get("pool").map_err(backend)?;
                    let n: i64 = r.try_get("n").map_err(backend)?;
                    out.push((pool, n.max(0) as usize));
                }
                Ok(out)
            }

            async fn stranded_pending(
                &self,
                served: &[String],
                before: chrono::DateTime<chrono::Utc>,
            ) -> Result<Vec<$crate::serve::history::RunRecord>, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.stranded_pending)
                    .bind(sql::fmt_ts(before))
                    .bind($crate::serve::pools::bind_list(served))
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for r in &rows {
                    let body: String = r.try_get("body").map_err(backend)?;
                    match sql::decode_body(&body) {
                        Ok(rec) => out.push(rec),
                        Err(e) => tracing::warn!(error = %e, "stranded pending run unreadable; skipped"),
                    }
                }
                Ok(out)
            }

            async fn fail_pending(
                &self,
                rec: &$crate::serve::history::RunRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let finished = sql::fmt_ts(rec.finished_at.unwrap_or_else(chrono::Utc::now));
                let (mut tx, delivery) = self.begin_terminal(rec, true).await?;
                let n: u64 = sqlx::query(&self.stmts.fail_pending)
                    .bind(&finished)
                    .bind(sql::encode_body(rec)?)
                    .bind(&rec.run_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                self.commit_terminal(tx, rec, delivery, n, $crate::serve::history::sql::TerminalEvents::Given(&[])).await
            }

            async fn request_cancel(
                &self,
                run_id: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let now = sql::fmt_ts(chrono::Utc::now());
                sqlx::query(&self.stmts.request_cancel)
                    .bind(&now)
                    .bind(run_id)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                sqlx::query(&self.stmts.cancel_pending_shards)
                    .bind(&now)
                    .bind(run_id)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn start_owned(
                &self,
                rec: &$crate::serve::history::RunRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let lease = sql::fmt_ts(self.read_db_now().await? + self.lease_ttl);
                let n = sqlx::query(&self.stmts.start_owned)
                    .bind(sql::encode_body(rec)?)
                    .bind(&lease)
                    .bind(&rec.run_id)
                    .bind(&self.instance_id)
                    .bind(rec.fence().bind())
                    .execute(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?
                    .rows_affected();
                Ok(n == 1)
            }

            async fn claims_held(
                &self,
            ) -> Result<
                Vec<$crate::serve::history::HeldClaim>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::{ClaimToken, HeldClaim};
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut held = Vec::new();
                for row in sqlx::query(&self.stmts.claims_held_runs)
                    .bind(&self.instance_id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?
                {
                    let run_id: String = row.try_get("run_id").map_err(backend)?;
                    let claim: String = row.try_get("claim").map_err(backend)?;
                    held.push(HeldClaim {
                        key: run_id,
                        claim: ClaimToken::from_stored(claim),
                    });
                }
                for row in sqlx::query(&self.stmts.claims_held_shards)
                    .bind(&self.instance_id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?
                {
                    let run_id: String = row.try_get("run_id").map_err(backend)?;
                    let shard_id: String = row.try_get("shard_id").map_err(backend)?;
                    let claim: String = row.try_get("claim").map_err(backend)?;
                    held.push(HeldClaim {
                        key: crate::serve::registry::shard_key(&run_id, &shard_id),
                        claim: ClaimToken::from_stored(claim),
                    });
                }
                Ok(held)
            }

            async fn coordinate_shards(
                &self,
                sharded: &$crate::serve::history::RunRecord,
                shards: &[$crate::serve::history::ShardInsert],
            ) -> Result<$crate::serve::history::CoordinateOutcome, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::{CoordinateOutcome, HistoryError, sql};
                let backend = sql::classify_backend_error;
                let run_id = &sharded.run_id;
                let body = sql::encode_body(sharded)?;
                let mut rows = Vec::with_capacity(shards.len());
                for s in shards {
                    let descriptor = serde_json::to_string(&s.descriptor).map_err(|e| {
                        HistoryError::Backend(format!("encode shard descriptor: {e}"))
                    })?;
                    rows.push((s.shard_id.as_str(), descriptor, s.size_estimate.map(|n| n.to_string())));
                }
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                let has_shards = sqlx::query(&self.stmts.shards_exist)
                    .bind(run_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(backend)?
                    .is_some();
                let flipped = if has_shards {
                    0
                } else {
                    sqlx::query(&self.stmts.coordinate_flip)
                        .bind(&body)
                        .bind(run_id)
                        .bind(&self.instance_id)
                        .bind(sharded.fence().bind())
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?
                        .rows_affected()
                };
                if flipped != 1 {
                    let row = sqlx::query(&self.stmts.coordination_state)
                        .bind(run_id)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(backend)?;
                    tx.rollback().await.map_err(backend)?;
                    let Some(row) = row else {
                        return Ok(CoordinateOutcome::NotOwner);
                    };
                    let owner: Option<String> = row.try_get("owner").map_err(backend)?;
                    let status: String = row.try_get("status").map_err(backend)?;
                    let cancel: Option<String> = row.try_get("cancel_requested").map_err(backend)?;
                    // Another claim of the row (even by this instance) holds it now.
                    let stored_claim: Option<String> = row.try_get("claim").map_err(backend)?;
                    if stored_claim.as_deref() != sharded.fence().bind() {
                        return Ok(CoordinateOutcome::NotOwner);
                    }
                    return Ok(sql::coordination_outcome(
                        owner.as_deref(),
                        &status,
                        cancel.is_some(),
                        has_shards,
                        &self.instance_id,
                    ));
                }
                for chunk in rows.chunks(sql::SHARD_INSERT_CHUNK) {
                    let stmt = self.stmts.insert_shards_query(chunk.len());
                    let mut q = sqlx::query(&stmt);
                    for (shard_id, descriptor, size) in chunk {
                        q = q.bind(run_id).bind(*shard_id).bind(descriptor).bind(size.as_deref());
                    }
                    if let Err(e) = q.execute(&mut *tx).await {
                        let _ = tx.rollback().await;
                        if e.as_database_error().is_some_and(|d| d.is_unique_violation()) {
                            return Err(HistoryError::Backend(format!(
                                "run {run_id}: a shard id is repeated in its split ({e}); nothing \
                                 was written"
                            )));
                        }
                        return Err(backend(e));
                    }
                }
                tx.commit().await.map_err(backend)?;
                Ok(CoordinateOutcome::Sharded {
                    inserted: shards.len(),
                })
            }

            async fn cancel_flagged_shards(
                &self,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let n = sqlx::query(&self.stmts.cancel_flagged_pending_shards)
                    .bind(sql::fmt_ts(chrono::Utc::now()))
                    .execute(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?
                    .rows_affected();
                Ok(n as usize)
            }

            async fn pending_cancellations(
                &self,
            ) -> Result<Vec<String>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.pending_cancellations)
                    .bind(&self.instance_id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut ids = Vec::with_capacity(rows.len());
                for r in &rows {
                    ids.push(r.try_get::<String, _>("run_id").map_err(backend)?);
                }
                Ok(ids)
            }

            async fn heartbeat_instance(
                &self,
                beat: &$crate::serve::history::InstanceHeartbeat,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let now = sql::fmt_ts(self.read_db_now().await?);
                sqlx::query(&self.stmts.heartbeat_instance)
                    .bind(&self.instance_id)
                    .bind(sql::fmt_ts(beat.started_at))
                    .bind(&now)
                    .bind(beat.listen.as_deref())
                    .bind(beat.max_concurrent.to_string())
                    .bind(beat.in_flight.to_string())
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                sqlx::query(&self.stmts.heartbeat_caps)
                    .bind(&self.instance_id)
                    .bind(beat.state_format.to_string())
                    .bind($crate::serve::pools::encode(&beat.pools))
                    .bind(beat.capabilities.join(","))
                    .bind(beat.clock_offset_ms.map(|ms| ms.to_string()))
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn live_instances(
                &self,
                ttl: std::time::Duration,
            ) -> Result<Vec<$crate::serve::history::InstanceRecord>, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::InstanceRecord;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let now = self.read_db_now().await?;
                let rows = sqlx::query(&self.stmts.live_instances)
                    .bind(sql::threshold(now, ttl))
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for r in &rows {
                    let started: String = r.try_get("started_at").map_err(backend)?;
                    let hb: String = r.try_get("last_heartbeat").map_err(backend)?;
                    let mc: Option<String> = r.try_get("max_concurrent").map_err(backend)?;
                    let inf: Option<String> = r.try_get("in_flight").map_err(backend)?;
                    let fmt: Option<String> = r.try_get("state_format").map_err(backend)?;
                    let pools: Option<String> = r.try_get("pools").map_err(backend)?;
                    let caps: Option<String> = r.try_get("capabilities").map_err(backend)?;
                    let offset: Option<String> = r.try_get("clock_offset_ms").map_err(backend)?;
                    let instance_id: String = r.try_get("instance_id").map_err(backend)?;
                    let parse_dt =
                        |s: &str| sql::parse_stored_ts(s, sql::StoredTs::Instance, &instance_id);
                    let num = |raw: &Option<String>, column: &'static str| {
                        raw.as_deref().and_then(|raw| {
                            sql::parse_stored_num::<u32>(
                                raw,
                                sql::StoredRow::Instance,
                                column,
                                &instance_id,
                            )
                        })
                    };
                    out.push(InstanceRecord {
                        started_at: parse_dt(&started),
                        last_heartbeat: parse_dt(&hb),
                        instance_id: instance_id.clone(),
                        listen: r.try_get("listen").map_err(backend)?,
                        max_concurrent: num(&mc, "max_concurrent").unwrap_or(0),
                        in_flight: num(&inf, "in_flight").unwrap_or(0),
                        state_format: num(&fmt, "state_format").unwrap_or(0),
                        pools: $crate::serve::pools::decode(pools.as_deref()),
                        capabilities: caps.map(|c| {
                            c.split(',')
                                .filter(|x| !x.is_empty())
                                .map(str::to_string)
                                .collect()
                        }),
                        clock_offset_ms: offset.as_deref().and_then(|raw| {
                            sql::parse_stored_num(
                                raw,
                                sql::StoredRow::Instance,
                                "clock_offset_ms",
                                &instance_id,
                            )
                        }),
                    });
                }
                Ok(out)
            }

            // ── Source shards (Mode B, #230) ─────────────────────────────────

            async fn insert_shards(
                &self,
                run_id: &str,
                shards: &[$crate::serve::history::ShardInsert],
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use $crate::serve::history::HistoryError;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut inserted = 0usize;
                for s in shards {
                    let descriptor = serde_json::to_string(&s.descriptor).map_err(|e| {
                        HistoryError::Backend(format!("encode shard descriptor: {e}"))
                    })?;
                    let size = s.size_estimate.map(|n| n.to_string());
                    let n = sqlx::query(&self.stmts.insert_shard)
                        .bind(run_id)
                        .bind(&s.shard_id)
                        .bind(&descriptor)
                        .bind(size.as_deref())
                        .execute(&self.pool)
                        .await
                        .map_err(backend)?
                        .rows_affected();
                    inserted += n as usize;
                }
                Ok(inserted)
            }

            async fn claim_shards(
                &self,
                limit: usize,
                pools: &[String],
            ) -> Result<
                Vec<$crate::serve::history::ClaimedShard>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::ClaimedShard;
                use $crate::serve::history::HistoryError;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                if limit == 0 {
                    return Ok(Vec::new());
                }
                let lease = sql::fmt_ts(self.read_db_now().await? + self.lease_ttl);

                // 1. Candidate pending shards (largest estimated size first),
                //    joined to their parent run body.
                let window = sql::claim_window(limit);
                let pools = sql::claim_pools(pools);
                let mut scan = self.shard_scan.lock().await;
                let (size, last_run, last_shard) = scan.start(&pools).unwrap_or_else(|| {
                    (i64::MIN, String::new(), String::new())
                });
                let rows = sqlx::query(&self.stmts.claim_shards_select)
                    .bind(&pools)
                    .bind(size)
                    .bind(&last_run)
                    .bind(&last_shard)
                    .bind(window as i64)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;

                // 2. Per-row conditional claim (portable; not FOR UPDATE SKIP LOCKED).
                //    Each row is decoded before it is claimed, and a later
                //    row's failure never discards a shard already won.
                let mut claimed = Vec::new();
                let mut last_examined = None;
                for row in &rows {
                    if claimed.len() >= limit {
                        break;
                    }
                    last_examined = Some(row);
                    let decoded = (|| -> Result<_, HistoryError> {
                        let run_id: String = row.try_get("run_id").map_err(backend)?;
                        let shard_id: String = row.try_get("shard_id").map_err(backend)?;
                        let descriptor_s: String = row.try_get("descriptor").map_err(backend)?;
                        let body: String = row.try_get("body").map_err(backend)?;
                        let descriptor: serde_json::Value = serde_json::from_str(&descriptor_s)
                            .map_err(|e| {
                                HistoryError::Backend(format!("decode shard descriptor: {e}"))
                            })?;
                        let run = sql::decode_body(&body)?;
                        Ok((run_id, shard_id, descriptor, run))
                    })();
                    let (run_id, shard_id, descriptor, run) = match decoded {
                        Ok(d) => d,
                        Err(e) => {
                            metrics::counter!("faucet_serve_claim_unreadable_total", "kind" => "shard").increment(1);
                            tracing::warn!(error = %e, "claim: unreadable shard row; left for an instance that can read it");
                            continue;
                        }
                    };
                    let token = $crate::serve::history::ClaimToken::mint();
                    let won = match sqlx::query(&self.stmts.claim_shard_one)
                        .bind(&self.instance_id)
                        .bind(&lease)
                        .bind(token.as_str())
                        .bind(&run_id)
                        .bind(&shard_id)
                        .execute(&self.pool)
                        .await
                    {
                        Ok(done) => done.rows_affected(),
                        Err(e) if claimed.is_empty() => return Err(backend(e)),
                        Err(e) => {
                            tracing::warn!(run_id = %run_id, shard_id = %shard_id, error = %e, "claim: stopped early; keeping the shards already claimed");
                            break;
                        }
                    };
                    if won == 1 {
                        claimed.push(ClaimedShard {
                            run_id,
                            shard_id,
                            descriptor,
                            run,
                            claim: token,
                        });
                    }
                }
                if claimed.len() < limit && rows.len() == window
                    && let Some(row) = last_examined
                    && let (Ok(size), Ok(run), Ok(shard)) = (
                        row.try_get("size_key"),
                        row.try_get("run_id"),
                        row.try_get("shard_id"),
                    )
                {
                    scan.advance(pools, (size, run, shard));
                }
                Ok(claimed)
            }

            async fn renew_shard_leases(
                &self,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let lease = sql::fmt_ts(self.read_db_now().await? + self.lease_ttl);
                let q = sqlx::query(&self.stmts.renew_shard_leases)
                    .bind(&lease)
                    .bind(&self.instance_id);
                let mut tx = self.lease_tx().await?;
                let done = match tx.as_mut() {
                    Some(tx) => q.execute(&mut **tx).await,
                    None => q.execute(&self.pool).await,
                }
                .map_err(backend)?;
                if let Some(tx) = tx {
                    tx.commit().await.map_err(backend)?;
                }
                Ok(done.rows_affected() as usize)
            }

            async fn reclaim_shards(
                &self,
                max_attempts: u32,
            ) -> Result<$crate::serve::history::ReclaimReport, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::ReclaimReport;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let now_s = sql::fmt_ts(chrono::Utc::now());
                let db_now = self.read_db_now().await?;
                let db_clock = self.db_clock_owners().await?;

                let rows = sqlx::query(&self.stmts.reclaim_shards_select)
                    .bind(sql::expired_by(db_now))
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;

                let mut report = ReclaimReport::default();
                for row in &rows {
                    let owner: Option<String> = row.try_get("owner").map_err(backend)?;
                    let held: Option<String> = row.try_get("lease_expires_at").map_err(backend)?;
                    let before =
                        sql::reclaim_before(owner.as_deref(), &db_clock, db_now, self.lease_ttl);
                    if !sql::lease_older_than(held.as_deref(), &before) {
                        continue;
                    }
                    let run_id: String = row.try_get("run_id").map_err(backend)?;
                    let shard_id: String = row.try_get("shard_id").map_err(backend)?;
                    let claim: Option<String> = row.try_get("claim").map_err(backend)?;
                    let claim_started: Option<String> =
                        row.try_get("claim_started").map_err(backend)?;
                    let never_started =
                        sql::claim_never_started(claim.as_deref(), claim_started.as_deref());
                    let attempt_s: String = row.try_get("attempt").map_err(backend)?;
                    let parsed: Option<u32> = sql::parse_stored_num(
                        &attempt_s,
                        sql::StoredRow::Shard,
                        "attempt",
                        &format!("{run_id}/{shard_id}"),
                    );
                    // A damaged count stays at the limit (failed, not retried), even
                    // for a claim that never started.
                    let attempt = parsed.unwrap_or(max_attempts);
                    let never_started = never_started && parsed.is_some();
                    if never_started || attempt < max_attempts {
                        let next = if never_started { attempt } else { attempt + 1 }.to_string();
                        let n = sqlx::query(&self.stmts.reclaim_shard_requeue)
                            .bind(&next)
                            .bind(&run_id)
                            .bind(&shard_id)
                            .bind(&before)
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?
                            .rows_affected();
                        if n == 1 {
                            report.requeued += 1;
                        }
                    } else {
                        let n = sqlx::query(&self.stmts.reclaim_shard_fail)
                            .bind(&now_s)
                            .bind(&run_id)
                            .bind(&shard_id)
                            .bind(&before)
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?
                            .rows_affected();
                        if n == 1 {
                            report.failed += 1;
                        }
                    }
                }
                if report.requeued > 0 {
                    sqlx::query(&self.stmts.cancel_flagged_pending_shards)
                        .bind(&now_s)
                        .execute(&self.pool)
                        .await
                        .map_err(backend)?;
                }
                Ok(report)
            }

            async fn finalize_shard(
                &self,
                run_id: &str,
                shard_id: &str,
                outcome: $crate::serve::history::ShardOutcome,
                fence: $crate::serve::history::Fence<'_>,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                self.finalize_shard_with(run_id, shard_id, outcome, fence, &[]).await
            }

            async fn finalize_shard_with(
                &self,
                run_id: &str,
                shard_id: &str,
                outcome: $crate::serve::history::ShardOutcome,
                fence: $crate::serve::history::Fence<'_>,
                datasets: &[$crate::serve::history::DatasetWrite],
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let status = outcome.as_str();
                let now_s = sql::fmt_ts(chrono::Utc::now());
                let n = sqlx::query(&self.stmts.finalize_shard)
                    .bind(status)
                    .bind(&now_s)
                    .bind(sql::encode_json(&datasets, "shard datasets")?)
                    .bind(run_id)
                    .bind(shard_id)
                    .bind(&self.instance_id)
                    .bind(fence.bind())
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n == 1)
            }

            async fn start_shard(
                &self,
                run_id: &str,
                shard_id: &str,
                fence: $crate::serve::history::Fence<'_>,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let lease = sql::fmt_ts(self.read_db_now().await? + self.lease_ttl);
                let n = sqlx::query(&self.stmts.start_shard)
                    .bind(&lease)
                    .bind(run_id)
                    .bind(shard_id)
                    .bind(&self.instance_id)
                    .bind(fence.bind())
                    .execute(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?
                    .rows_affected();
                Ok(n == 1)
            }

            async fn release_shard(
                &self,
                run_id: &str,
                shard_id: &str,
                fence: $crate::serve::history::Fence<'_>,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                let n = sqlx::query(&self.stmts.release_shard)
                    .bind(run_id)
                    .bind(shard_id)
                    .bind(&self.instance_id)
                    .bind(fence.bind())
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?
                    .rows_affected();
                Ok(n == 1)
            }

            async fn shard_progress(
                &self,
                run_id: &str,
            ) -> Result<$crate::serve::history::ShardProgress, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::ShardProgress;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.shard_progress)
                    .bind(run_id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut p = ShardProgress::default();
                for row in &rows {
                    let status: String = row.try_get("status").map_err(backend)?;
                    let n: i64 = row.try_get("n").map_err(backend)?;
                    let n = n.max(0) as usize;
                    p.total += n;
                    match status.as_str() {
                        "completed" => p.completed += n,
                        "failed" => p.failed += n,
                        "running" => p.running += n,
                        "cancelled" => p.cancelled += n,
                        _ => p.pending += n,
                    }
                }
                Ok(p)
            }

            async fn pending_shard_cancellations(
                &self,
            ) -> Result<Vec<String>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.pending_shard_cancellations)
                    .bind(&self.instance_id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut ids = Vec::with_capacity(rows.len());
                for r in &rows {
                    ids.push(r.try_get::<String, _>("run_id").map_err(backend)?);
                }
                Ok(ids)
            }

            async fn trigger_edge_rise(
                &self,
                trigger: &str,
            ) -> Result<Option<u64>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                // A fresh edge starts at the current millisecond so its ordinals
                // never repeat keys an older, per-process counter already used.
                let seed = chrono::Utc::now().timestamp_millis().max(0).to_string();
                sqlx::query(&self.stmts.trigger_edge_init)
                    .bind(trigger)
                    .bind(&seed)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                let row = sqlx::query(&self.stmts.trigger_edge_rise)
                    .bind(trigger)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                let Some(row) = row else {
                    let armed = sqlx::query(&self.stmts.trigger_edge_armed)
                        .bind(trigger)
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(backend)?;
                    if let Some(armed) = armed {
                        let stored: String = armed.try_get("ordinal").map_err(backend)?;
                        $crate::serve::history::sql::edge_ordinal_to_raise(trigger, &stored)?;
                    }
                    return Ok(None);
                };
                let ordinal: String = row.try_get("ordinal").map_err(backend)?;
                $crate::serve::history::sql::parse_edge_ordinal(&ordinal).map(Some)
            }

            async fn trigger_edge_rearm(
                &self,
                trigger: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.trigger_edge_rearm)
                    .bind(trigger)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn trigger_edge_current(
                &self,
                trigger: &str,
            ) -> Result<Option<u64>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.trigger_edge_current)
                    .bind(trigger)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                let Some(row) = row else {
                    return Ok(None);
                };
                let ordinal: String = row.try_get("ordinal").map_err(backend)?;
                $crate::serve::history::sql::parse_edge_ordinal(&ordinal).map(Some)
            }

            async fn trigger_edge_confirm(
                &self,
                trigger: &str,
                ordinal: u64,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.trigger_edge_confirm)
                    .bind(ordinal.to_string())
                    .bind(trigger)
                    .bind(ordinal.to_string())
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn trigger_edge_pending(
                &self,
                trigger: &str,
            ) -> Result<Option<u64>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.trigger_edge_pending)
                    .bind(trigger)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                let Some(row) = row else {
                    return Ok(None);
                };
                let ordinal: String = row.try_get("ordinal").map_err(backend)?;
                $crate::serve::history::sql::parse_edge_ordinal(&ordinal).map(Some)
            }

            async fn trigger_edge_retract(
                &self,
                trigger: &str,
                ordinal: u64,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.trigger_edge_retract)
                    .bind(trigger)
                    .bind(ordinal.to_string())
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn finalize_completed_sharded_parents(
                &self,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                Ok(self.finalize_completed_sharded_parents_records().await?.len())
            }

            async fn finalize_completed_sharded_parents_records(
                &self,
            ) -> Result<Vec<$crate::serve::history::RunRecord>, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::sql::{self, SweepSkip};
                let backend = $crate::serve::history::sql::classify_backend_error;

                // A bounded, ordered batch of `sharded` parents whose shards are
                // all terminal (#1168, R30). The status-fenced UPDATE makes a
                // concurrent finalize (here or in `maybe_finalize_parent`) a
                // benign no-op. One parent's problem (a record a newer binary
                // wrote, a failed statement) is counted and skipped, never
                // allowed to hold back the rest; only a lost connection ends
                // the pass.
                let mut cursor = self.sweep_cursor.lock().await;
                let rows = sqlx::query(&self.stmts.select_sharded_parents)
                    .bind(cursor.as_str())
                    .bind(sql::SWEEP_BATCH)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut last = None;
                let start = cursor.clone();
                let mut noted: Vec<String> = Vec::new();
                let mut finalized = Vec::new();
                for row in &rows {
                    let run_id: String = row.try_get("run_id").map_err(backend)?;
                    last = Some(run_id.clone());
                    match self.sweep_one(&run_id).await {
                        Ok(Some(rec)) => finalized.push(rec),
                        Ok(None) => {}
                        Err(skip) => {
                            if let SweepSkip::Connection(e) = skip {
                                return Err(e);
                            }
                            if matches!(skip, SweepSkip::Undecodable(_)) {
                                noted.push(run_id.clone());
                            }
                            self.note_sweep_skip(&run_id, &skip);
                        }
                    }
                }
                let full = (rows.len() as i64) >= sql::SWEEP_BATCH;
                // A blocked parent in the range this batch covered that was not
                // skipped again is no longer blocked (finalized by a binary that
                // can read it, or no longer terminal-ready).
                self.reconcile_sweep_blocked(
                    &start,
                    if full { last.as_deref() } else { None },
                    &noted,
                );
                // Wrap to the start once a batch comes back short.
                *cursor = match last {
                    Some(id) if full => id,
                    _ => String::new(),
                };
                Ok(finalized)
            }

            fn sweep_blocked(&self) -> Vec<$crate::serve::history::BlockedParent> {
                self.sweep_blocked
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .iter()
                    .map(|(run_id, (first_seen, skips))| $crate::serve::history::BlockedParent {
                        run_id: run_id.clone(),
                        first_seen: *first_seen,
                        skips: *skips,
                    })
                    .collect()
            }

            // ── Audit log (RBAC, #205) ───────────────────────────────────────

            async fn record_audit(
                &self,
                entry: &$crate::serve::history::AuditEntry,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let insert = sqlx::query(&self.stmts.insert_audit)
                    .bind(&entry.id)
                    .bind(sql::fmt_ts(entry.timestamp))
                    .bind(&entry.principal)
                    .bind(&entry.role)
                    .bind(&entry.action)
                    .bind(entry.run_id.as_deref())
                    .bind(entry.config_fingerprint.as_deref())
                    .bind(entry.source_ip.as_deref())
                    .bind(&entry.result)
                    .bind(entry.target.as_deref())
                    .bind(entry.detail.as_deref());
                let Some(tenant) = &entry.tenant else {
                    insert.execute(&self.pool).await.map_err(backend)?;
                    return Ok(());
                };
                // The entry and its tenant in one commit.
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                insert.execute(&mut *tx).await.map_err(backend)?;
                sqlx::query(&self.stmts.insert_audit_tenant)
                    .bind(&entry.id)
                    .bind(tenant)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                tx.commit().await.map_err(backend)?;
                Ok(())
            }

            async fn list_audit(
                &self,
                filter: &$crate::serve::history::AuditFilter,
            ) -> Result<
                Vec<$crate::serve::history::AuditEntry>,
                $crate::serve::history::HistoryError,
            > {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let (text, binds) = sql::audit_query(sql::dialect_of(&self.pool), filter);
                let mut query = sqlx::query(&text);
                for b in &binds {
                    query = query.bind(b);
                }
                let rows = query
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                rows.iter().map(sql::decode_audit_row).collect()
            }

            async fn policy_refusal_counts(
                &self,
                tenant: Option<&str>,
                since: chrono::DateTime<chrono::Utc>,
            ) -> Result<(usize, usize), $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let dialect = sql::dialect_of(&self.pool);
                let mut counts = [0usize; 2];
                for (slot, submit_only) in counts.iter_mut().zip([false, true]) {
                    let (text, binds) = sql::refusal_count_query(dialect, tenant, since, submit_only);
                    let mut query = sqlx::query(&text);
                    for b in &binds {
                        query = query.bind(b);
                    }
                    let n: i64 = query
                        .fetch_one(&self.pool)
                        .await
                        .map_err(backend)?
                        .try_get("n")
                        .map_err(backend)?;
                    *slot = usize::try_from(n).unwrap_or(0);
                }
                Ok((counts[0], counts[1]))
            }

            async fn connection_status_counts(
                &self,
            ) -> Result<(u64, u64), $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(
                    "SELECT status, COUNT(*) AS n FROM faucet_tenant_connections GROUP BY status",
                )
                .fetch_all(&self.pool)
                .await
                .map_err(backend)?;
                let (mut active, mut reauth) = (0u64, 0u64);
                for r in &rows {
                    let status: String = r.try_get("status").map_err(backend)?;
                    let n: i64 = r.try_get("n").map_err(backend)?;
                    let n = u64::try_from(n).unwrap_or(0);
                    match status.as_str() {
                        "active" => active += n,
                        "needs_reauth" => reauth += n,
                        _ => {}
                    }
                }
                Ok((active, reauth))
            }

            async fn get_audit(
                &self,
                id: &str,
            ) -> Result<
                Option<$crate::serve::history::AuditEntry>,
                $crate::serve::history::HistoryError,
            > {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.get_audit)
                    .bind(id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                row.as_ref()
                    .map($crate::serve::history::sql::decode_audit_row)
                    .transpose()
            }

            // ── Persistent run logs (#529) ────────────────────────────────────

            async fn record_run_logs(
                &self,
                run_id: &str,
                lines: &[$crate::serve::history::RunLogLine],
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                if lines.is_empty() {
                    return Ok(());
                }
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut tx = self.pool.begin().await.map_err(backend)?;
                let mut max_seq: Option<u64> = None;
                // A statement per chunk; a taken key undoes it for the one-by-one path below.
                let all_landed = lines.len() > 1 && {
                    use sqlx::Acquire as _;
                    let attrs: Vec<Option<String>> = lines
                        .iter()
                        .map(|l| {
                            if l.attrs.is_empty() {
                                None
                            } else {
                                serde_json::to_string(&l.attrs).ok()
                            }
                        })
                        .collect();
                    let seqs: Vec<String> = lines.iter().map(|l| sql::pad_seq(l.seq)).collect();
                    let mut attempt = tx.begin().await.map_err(backend)?;
                    let mut landed = true;
                    let mut at = 0usize;
                    for chunk in lines.chunks(sql::RUN_LOG_INSERT_ROWS) {
                        let stmt = self.stmts.insert_run_logs_query(chunk.len());
                        let mut q = sqlx::query(&stmt);
                        for (i, l) in chunk.iter().enumerate() {
                            q = q
                                .bind(run_id)
                                .bind(&seqs[at + i])
                                .bind(&l.ts)
                                .bind(&l.level)
                                .bind(&l.line)
                                .bind(attrs[at + i].as_deref());
                        }
                        at += chunk.len();
                        match q.execute(&mut *attempt).await {
                            Ok(written) if written.rows_affected() == chunk.len() as u64 => {}
                            Ok(_) => {
                                landed = false;
                                break;
                            }
                            // One line the store rejects as text: retry line by
                            // line below and drop only that line (#1190,
                            // SERVE-AUTO-L20).
                            Err(e) if sql::is_data_exception(&e) => {
                                landed = false;
                                break;
                            }
                            Err(e) => return Err(backend(e)),
                        }
                    }
                    if landed {
                        attempt.commit().await.map_err(backend)?;
                        max_seq = lines
                            .iter()
                            .map(|l| l.seq)
                            .filter(|seq| *seq != $crate::serve::history::RUN_LOG_TRUNCATED_SEQ)
                            .max();
                    } else {
                        attempt.rollback().await.map_err(backend)?;
                    }
                    landed
                };
                for l in lines.iter().filter(|_| !all_landed) {
                    // A key another instance already wrote for this run moves
                    // to the next free one instead of dropping the line. The
                    // truncation sentinel is written once, as is.
                    let sentinel = l.seq == $crate::serve::history::RUN_LOG_TRUNCATED_SEQ;
                    let attempts = if sentinel { 1 } else { sql::SEQ_PROBES };
                    let attrs = if l.attrs.is_empty() {
                        None
                    } else {
                        serde_json::to_string(&l.attrs).ok()
                    };
                    for bump in 0..attempts {
                        let seq = l.seq.saturating_add(bump);
                        // A savepoint per line when several came together, so
                        // a line the store rejects ends only itself.
                        use sqlx::Acquire as _;
                        let isolate = lines.len() > 1;
                        let query = sqlx::query(&self.stmts.insert_run_log)
                            .bind(run_id)
                            .bind(sql::pad_seq(seq))
                            .bind(&l.ts)
                            .bind(&l.level)
                            .bind(&l.line)
                            .bind(attrs.as_deref());
                        let outcome = if isolate {
                            let mut one = tx.begin().await.map_err(backend)?;
                            match query.execute(&mut *one).await {
                                Ok(r) => {
                                    one.commit().await.map_err(backend)?;
                                    Ok(r)
                                }
                                Err(e) => {
                                    one.rollback().await.map_err(backend)?;
                                    Err(e)
                                }
                            }
                        } else {
                            query.execute(&mut *tx).await
                        };
                        let written = match outcome {
                            Ok(r) => r.rows_affected(),
                            Err(e) if sql::is_data_exception(&e) => {
                                $crate::serve::metrics::run_log_line_rejected("invalid_text");
                                if isolate {
                                    break;
                                }
                                // A lone line: the transaction is spent with it.
                                return Ok(());
                            }
                            Err(e) => return Err(backend(e)),
                        };
                        if written == 1 {
                            if !sentinel {
                                max_seq = Some(max_seq.map_or(seq, |m| m.max(seq)));
                            }
                            break;
                        }
                    }
                }
                if let Some(max) = max_seq {
                    sqlx::query(&self.stmts.log_ship_touch)
                        .bind(run_id)
                        .bind(sql::pad_seq(max))
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                    // The database's clock, as the delivery floor compares it
                    // (#1190, SERVE-HIST-L9).
                    let marked_at = self.tx_now(&mut tx).await?;
                    sqlx::query(&self.stmts.log_writer_mark)
                        .bind(run_id)
                        .bind(&self.instance_id)
                        .bind(sql::pad_seq(max))
                        .bind(marked_at)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                tx.commit().await.map_err(backend)?;
                Ok(())
            }

            async fn list_run_logs(
                &self,
                run_id: &str,
                after_seq: Option<u64>,
                limit: usize,
            ) -> Result<
                $crate::serve::history::RunLogPage,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                use $crate::serve::history::{RunLogLine, RunLogPage, RUN_LOG_TRUNCATED_SEQ};
                let backend = $crate::serve::history::sql::classify_backend_error;
                let sentinel = sql::pad_seq(RUN_LOG_TRUNCATED_SEQ);
                let mut after = after_seq.map(sql::pad_seq);
                let limit = limit.max(1);
                let mut out = Vec::new();
                while out.len() < limit {
                    let want = limit - out.len();
                    let rows = sqlx::query(&self.stmts.list_run_logs)
                        .bind(run_id)
                        .bind(&sentinel)
                        .bind(after.as_deref())
                        .bind(after.as_deref())
                        .bind(want as i64)
                        .fetch_all(&self.pool)
                        .await
                        .map_err(backend)?;
                    for r in &rows {
                        let raw: String = r.try_get("seq").map_err(backend)?;
                        let seq =
                            sql::parse_stored_seq(&raw, sql::StoredRow::RunLog, "seq", run_id);
                        after = Some(raw);
                        let Some(seq) = seq else {
                            continue;
                        };
                        let attrs: Option<String> = r.try_get("attrs").map_err(backend)?;
                        out.push(RunLogLine {
                            seq,
                            ts: r.try_get("ts").map_err(backend)?,
                            level: r.try_get("level").map_err(backend)?,
                            line: r.try_get("line").map_err(backend)?,
                            attrs: attrs
                                .and_then(|a| serde_json::from_str(&a).ok())
                                .unwrap_or_default(),
                        });
                    }
                    if rows.len() < want {
                        break;
                    }
                }
                let truncated = sqlx::query(&self.stmts.run_log_truncated)
                    .bind(run_id)
                    .bind(&sentinel)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                    .is_some();
                Ok(RunLogPage { lines: out, truncated })
            }

            async fn purge_run_logs(
                &self,
                older_than: std::time::Duration,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let cutoff = sql::threshold(chrono::Utc::now(), older_than);
                let res = sqlx::query(&self.stmts.purge_run_logs)
                    .bind(cutoff)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(res.rows_affected() as usize)
            }

            // ── Log delivery (#806) ──────────────────────────────────────────

            async fn log_ship_rows(
                &self,
                pending_only: bool,
            ) -> Result<
                Vec<$crate::serve::history::LogShipRow>,
                $crate::serve::history::HistoryError,
            > {
                let stmt = if pending_only {
                    &self.stmts.log_ship_select_pending
                } else {
                    &self.stmts.log_ship_select_all
                };
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let rows = sqlx::query(stmt)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?;
                for r in &rows {
                    let lease: Option<String> = r
                        .try_get("lease_expires_at")
                        .map_err(sql::classify_backend_error)?;
                    let Some(lease) = lease.filter(|l| !sql::is_stored_ts(l)) else {
                        continue;
                    };
                    let run_id: String =
                        r.try_get("run_id").map_err(sql::classify_backend_error)?;
                    if let Err(e) = sqlx::query(&self.stmts.log_ship_clear_lease)
                        .bind(&run_id)
                        .bind(&lease)
                        .execute(&self.pool)
                        .await
                    {
                        tracing::warn!(
                            run_id = %run_id, error = %e,
                            "clearing an unreadable log-delivery lease failed; retried next pass"
                        );
                    }
                }
                rows.iter().map(Self::decode_log_ship_row).collect()
            }

            async fn log_ship_repair(
                &self,
                run_id: &str,
            ) -> Result<
                $crate::serve::history::LogShipRepair,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                let mut done = $crate::serve::history::LogShipRepair::default();
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                let Some(now) = self.lock_log_ship(&mut tx, run_id).await? else {
                    return Ok(done);
                };
                let Some(row) = sqlx::query(&self.stmts.log_ship_select_one)
                    .bind(run_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(done);
                };
                let total: String = row.try_get("total_seq").map_err(backend)?;
                let delivered: Option<String> = row.try_get("delivered_seq").map_err(backend)?;
                let total = Some(total).filter(|t| sql::try_parse_seq(t).is_none());
                let mut delivered = delivered.filter(|d| sql::try_parse_seq(d).is_none());
                if delivered.is_some() {
                    let live = now - chrono::Duration::from_std(
                        $crate::serve::log_export::WRITER_STALE,
                    )
                    .unwrap_or_default();
                    let active_run = sqlx::query(&self.stmts.log_ship_active_run)
                        .bind(run_id)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(backend)?
                        .is_some();
                    let active_writer = sqlx::query(&self.stmts.log_writer_floor)
                        .bind(run_id)
                        .bind(sql::fmt_ts(live))
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(backend)?
                        .is_some();
                    if active_run || active_writer {
                        delivered = None;
                    }
                }
                if total.is_none() && delivered.is_none() {
                    return Ok(done);
                }
                let range = sqlx::query(&self.stmts.run_log_valid_range)
                    .bind(run_id)
                    .bind(sql::pad_seq($crate::serve::history::RUN_LOG_TRUNCATED_SEQ))
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(backend)?;
                let lines: i64 = range.try_get("n").map_err(backend)?;
                let newest: Option<String> = range.try_get("hi").map_err(backend)?;
                if let Some(damaged) = delivered {
                    let lost = lines.max(0);
                    let at = newest.as_ref().map(|_| sql::fmt_ts(now));
                    let n = sqlx::query(&self.stmts.log_ship_repair_delivered)
                        .bind(newest.as_deref())
                        .bind(at)
                        .bind(lost)
                        .bind(run_id)
                        .bind(&self.instance_id)
                        .bind(&damaged)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?
                        .rows_affected();
                    if n == 1 {
                        done.position_reset = true;
                        done.lost_lines = lost as u64;
                    }
                }
                if let Some(damaged) = total {
                    let n = sqlx::query(&self.stmts.log_ship_repair_total)
                        .bind(newest.unwrap_or_else(|| sql::pad_seq(0)))
                        .bind(run_id)
                        .bind(&self.instance_id)
                        .bind(&damaged)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?
                        .rows_affected();
                    done.total_reset = n == 1;
                }
                tx.commit().await.map_err(backend)?;
                Ok(done)
            }

            async fn delete_damaged_run_logs(
                &self,
                run_id: &str,
            ) -> Result<u64, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                let found = sqlx::query(&self.stmts.has_damaged_run_logs)
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                if found.is_none() {
                    return Ok(0);
                }
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                if self.lock_log_ship(&mut tx, run_id).await?.is_none() {
                    return Ok(0);
                }
                let n = sqlx::query(&self.stmts.delete_damaged_run_logs)
                    .bind(run_id)
                    .bind(sql::pad_seq($crate::serve::history::RUN_LOG_TRUNCATED_SEQ))
                    .execute(&mut *tx)
                    .await
                    .map_err(sql::classify_backend_error)?
                    .rows_affected();
                if n > 0 {
                    sqlx::query(&self.stmts.log_ship_add_dropped)
                        .bind(i64::try_from(n).unwrap_or(i64::MAX))
                        .bind(run_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                tx.commit().await.map_err(backend)?;
                if n > 0 {
                    sql::note_unparseable_values(
                        sql::StoredRow::RunLog,
                        "seq",
                        run_id,
                        "(deleted lines)",
                        n,
                    );
                }
                Ok(n)
            }

            async fn log_ship_row(
                &self,
                run_id: &str,
            ) -> Result<
                Option<$crate::serve::history::LogShipRow>,
                $crate::serve::history::HistoryError,
            > {
                let row = sqlx::query(&self.stmts.log_ship_select_one)
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?;
                row.as_ref().map(Self::decode_log_ship_row).transpose()
            }

            async fn log_ship_claim(
                &self,
                run_id: &str,
                ttl: std::time::Duration,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let now = self.read_db_now().await?;
                let until = now + chrono::Duration::from_std(ttl).unwrap_or_default();
                let res = sqlx::query(&self.stmts.log_ship_claim)
                    .bind(&self.instance_id)
                    .bind(sql::fmt_ts(until))
                    .bind(run_id)
                    .bind(&self.instance_id)
                    .bind(sql::fmt_ts(now))
                    .execute(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?;
                Ok(res.rows_affected() == 1)
            }

            async fn log_ship_ack(
                &self,
                run_id: &str,
                delivered_seq: u64,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let now = sql::fmt_ts(chrono::Utc::now());
                let res = sqlx::query(&self.stmts.log_ship_ack)
                    .bind(sql::pad_seq(delivered_seq))
                    .bind(&now)
                    .bind(&now)
                    .bind(run_id)
                    .bind(&self.instance_id)
                    .bind(sql::pad_seq(delivered_seq))
                    .execute(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?;
                Ok(res.rows_affected() == 1)
            }

            async fn log_ship_fail(
                &self,
                run_id: &str,
                error: &str,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let now = sql::fmt_ts(chrono::Utc::now());
                let res = sqlx::query(&self.stmts.log_ship_fail)
                    .bind(error)
                    .bind(&now)
                    .bind(&now)
                    .bind(run_id)
                    .bind(&self.instance_id)
                    .execute(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?;
                Ok(res.rows_affected() == 1)
            }

            async fn log_ship_release(
                &self,
                run_id: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                sqlx::query(&self.stmts.log_ship_release)
                    .bind(run_id)
                    .bind(&self.instance_id)
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?;
                Ok(())
            }

            async fn log_ship_add_dropped(
                &self,
                run_id: &str,
                n: u64,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                sqlx::query(&self.stmts.log_ship_add_dropped)
                    .bind(i64::try_from(n).unwrap_or(i64::MAX))
                    .bind(run_id)
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?;
                Ok(())
            }

            async fn log_ship_mark_notified(
                &self,
                run_id: &str,
                failure: bool,
                drop: bool,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                sqlx::query(&self.stmts.log_ship_notified)
                    .bind($crate::serve::history::sql::notified_flags(failure, drop))
                    .bind(run_id)
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?;
                Ok(())
            }

            async fn log_ship_forget(
                &self,
                run_id: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                sqlx::query(&self.stmts.log_ship_delete)
                    .bind(run_id)
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?;
                sqlx::query(&self.stmts.log_writer_delete)
                    .bind(run_id)
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?;
                Ok(())
            }

            async fn log_ship_writer_mark(
                &self,
                run_id: &str,
                through: u64,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                sqlx::query(&self.stmts.log_writer_mark)
                    .bind(run_id)
                    .bind(&self.instance_id)
                    .bind(sql::pad_seq(through))
                    .bind(sql::fmt_ts(self.read_db_now().await?))
                    .execute(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?;
                Ok(())
            }

            async fn log_ship_writer_done(
                &self,
                run_id: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                sqlx::query(&self.stmts.log_writer_done)
                    .bind(run_id)
                    .bind(&self.instance_id)
                    .execute(&self.pool)
                    .await
                    .map_err($crate::serve::history::sql::classify_backend_error)?;
                Ok(())
            }

            async fn log_ship_writer_floor(
                &self,
                run_id: &str,
                stale_after: std::time::Duration,
            ) -> Result<Option<u64>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let live = self.read_db_now().await?
                    - chrono::Duration::from_std(stale_after).unwrap_or_default();
                let rows = sqlx::query(&self.stmts.log_writer_floor)
                    .bind(run_id)
                    .bind(sql::fmt_ts(live))
                    .fetch_all(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?;
                let mut floor: Option<u64> = None;
                for r in &rows {
                    let instance: String =
                        r.try_get("instance").map_err(sql::classify_backend_error)?;
                    let raw: String =
                        r.try_get("persisted_seq").map_err(sql::classify_backend_error)?;
                    let seq = sql::parse_stored_seq(
                        &raw,
                        sql::StoredRow::LogWriter,
                        "persisted_seq",
                        &format!("{run_id}/{instance}"),
                    )
                    .unwrap_or(0);
                    floor = Some(floor.map_or(seq, |f| f.min(seq)));
                }
                Ok(floor)
            }

            async fn run_log_stats(
                &self,
                run_id: &str,
                after: Option<u64>,
                through: Option<u64>,
            ) -> Result<
                $crate::serve::history::RunLogStats,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                let after = after.map(sql::pad_seq);
                let through = through.map(sql::pad_seq);
                let r = sqlx::query(&self.stmts.run_log_stats)
                    .bind(run_id)
                    .bind(sql::pad_seq($crate::serve::history::RUN_LOG_TRUNCATED_SEQ))
                    .bind(after.as_deref())
                    .bind(after.as_deref())
                    .bind(through.as_deref())
                    .bind(through.as_deref())
                    .fetch_one(&self.pool)
                    .await
                    .map_err(backend)?;
                let n: i64 = r.try_get("n").map_err(backend)?;
                let b: i64 = r.try_get("b").map_err(backend)?;
                let lo: Option<String> = r.try_get("lo").map_err(backend)?;
                let hi: Option<String> = r.try_get("hi").map_err(backend)?;
                Ok($crate::serve::history::RunLogStats {
                    lines: n.max(0) as u64,
                    bytes: b.max(0) as u64,
                    min_seq: lo.as_deref().and_then(|raw| {
                        sql::parse_stored_seq(raw, sql::StoredRow::RunLog, "seq", run_id)
                    }),
                    max_seq: hi.as_deref().and_then(|raw| {
                        sql::parse_stored_seq(raw, sql::StoredRow::RunLog, "seq", run_id)
                    }),
                })
            }

            async fn delete_run_logs_through(
                &self,
                run_id: &str,
                through: u64,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let res = sqlx::query(&self.stmts.delete_run_logs_through)
                    .bind(run_id)
                    .bind(sql::pad_seq(through))
                    .bind(sql::pad_seq($crate::serve::history::RUN_LOG_TRUNCATED_SEQ))
                    .execute(&self.pool)
                    .await
                    .map_err(sql::classify_backend_error)?;
                Ok(res.rows_affected() as usize)
            }

            // ── Data Movement Catalog (#279) ─────────────────────────────────

            async fn catalog_record(
                &self,
                update: &$crate::serve::history::catalog::CatalogUpdate,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::catalog;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let now_s = sql::fmt_ts(update.recorded_at);

                for obs in update.sources.iter().chain(std::iter::once(&update.sink)) {
                    let id = catalog::dataset_id(&obs.uri);
                    // Read-merge-write under a row lock, so a concurrent
                    // annotation (owners / consumers live in the same body) is
                    // never overwritten by a body computed before it.
                    let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                    // A first observation inserts a skeleton row first: the lock
                    // below locks nothing when the row does not exist yet, so two
                    // instances observing a new dataset together would both
                    // compute version 1. The skeleton lives inside this
                    // transaction (no reader sees it; a rollback removes it) and
                    // a concurrent first observer's insert waits on it, then
                    // reads the committed full body.
                    let skeleton = catalog::skeleton(obs, &update.run_id, &update.pipeline, update.recorded_at);
                    let created = sqlx::query(&self.stmts.catalog_insert_dataset_skeleton)
                        .bind(&skeleton.id)
                        .bind(&skeleton.uri)
                        .bind(&skeleton.kind)
                        .bind(&now_s)
                        .bind(sql::encode_json(&skeleton, "catalog dataset")?)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?
                        .rows_affected()
                        == 1;
                    sqlx::query(&self.stmts.catalog_lock_dataset)
                        .bind(&id)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                    let existing = sqlx::query(&self.stmts.catalog_select_dataset)
                        .bind(&id)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(backend)?
                        .map(|r| r.try_get::<String, _>("body"))
                        .transpose()
                        .map_err(backend)?
                        .map(|b| {
                            sql::decode_json::<catalog::CatalogDataset>(&b, "catalog dataset")
                        })
                        .transpose()?;
                    // The creator treats its own skeleton as absent, so
                    // `first_seen`, `roles` and `runs` are what they always were.
                    let existing = if created { None } else { existing };
                    let (ds, new_version) = catalog::apply_observation(
                        existing.as_ref(),
                        obs,
                        &update.run_id,
                        &update.pipeline,
                        &update.row,
                        update.recorded_at,
                    );
                    sqlx::query(&self.stmts.catalog_upsert_dataset)
                        .bind(&ds.id)
                        .bind(&ds.uri)
                        .bind(&ds.kind)
                        .bind(&now_s)
                        .bind(sql::encode_json(&ds, "catalog dataset")?)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                    // The timeline row commits with the dataset body, or neither
                    // does: a failure here rolls the whole observation back.
                    if let Some(v) = &new_version {
                        sqlx::query(&self.stmts.catalog_insert_schema_version)
                            .bind(&v.dataset_id)
                            .bind(v.version.to_string())
                            .bind(sql::fmt_ts(v.recorded_at))
                            .bind(sql::encode_json(v, "catalog schema version")?)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                        // The timeline is bounded: versions older than the
                        // newest SCHEMA_VERSION_RETAIN go, in the same
                        // transaction (#1190, SERVE-HIST-L12). The newest row,
                        // which the heal above relies on, is never touched.
                        let oldest_kept = i64::from(v.version)
                            .saturating_sub(catalog::SCHEMA_VERSION_RETAIN as i64);
                        if oldest_kept > 0 {
                            sqlx::query(&self.stmts.catalog_prune_schema_versions)
                                .bind(&v.dataset_id)
                                .bind(oldest_kept)
                                .execute(&mut *tx)
                                .await
                                .map_err(backend)?;
                        }
                    } else if let Some(v) = existing.as_ref().and_then(catalog::heal_version) {
                        // Repair the gap the older two-step write could leave:
                        // the latest version's timeline row missing (or holding
                        // another schema than the dataset's own). Read first: the
                        // steady state finds the row intact and writes nothing.
                        // Only a backend error propagates; a row that cannot be
                        // decoded is damage to replace, never a reason to fail
                        // every later observation of the dataset.
                        let stored = sqlx::query(&self.stmts.catalog_select_schema_version)
                            .bind(&v.dataset_id)
                            .bind(v.version.to_string())
                            .fetch_optional(&mut *tx)
                            .await
                            .map_err(backend)?
                            .map(|r| r.try_get::<String, _>("body"))
                            .transpose()
                            .map_err(backend)?;
                        match stored {
                            None => {
                                sqlx::query(&self.stmts.catalog_insert_schema_version)
                                    .bind(&v.dataset_id)
                                    .bind(v.version.to_string())
                                    .bind(sql::fmt_ts(v.recorded_at))
                                    .bind(sql::encode_json(&v, "catalog schema version")?)
                                    .execute(&mut *tx)
                                    .await
                                    .map_err(backend)?;
                                tracing::debug!(
                                    dataset = %v.dataset_id,
                                    version = v.version,
                                    "healed a missing catalog schema version"
                                );
                            }
                            Some(body) => {
                                let agrees = sql::decode_json::<catalog::CatalogSchemaVersion>(
                                    &body,
                                    "catalog schema version",
                                )
                                .map(|s| s.schema_hash == v.schema_hash);
                                if !agrees.as_ref().is_ok_and(|a| *a) {
                                    sqlx::query(&self.stmts.catalog_replace_schema_version)
                                        .bind(sql::fmt_ts(v.recorded_at))
                                        .bind(sql::encode_json(&v, "catalog schema version")?)
                                        .bind(&v.dataset_id)
                                        .bind(v.version.to_string())
                                        .execute(&mut *tx)
                                        .await
                                        .map_err(backend)?;
                                    if agrees.is_err() {
                                        tracing::warn!(
                                            dataset = %v.dataset_id,
                                            version = v.version,
                                            "replaced a catalog schema version that could not be read"
                                        );
                                    } else {
                                        tracing::debug!(
                                            dataset = %v.dataset_id,
                                            version = v.version,
                                            "replaced a catalog schema version that disagreed with its dataset"
                                        );
                                    }
                                }
                            }
                        }
                    }
                    tx.commit().await.map_err(backend)?;
                    sqlx::query(&self.stmts.catalog_insert_stat)
                        .bind(&id)
                        .bind(&now_s)
                        .bind(&update.run_id)
                        .bind(obs.records.to_string())
                        .execute(&self.pool)
                        .await
                        .map_err(backend)?;
                    sqlx::query(&self.stmts.catalog_prune_stats)
                        .bind(&id)
                        .bind(&id)
                        .bind(catalog::STATS_RETAIN as i64)
                        .execute(&self.pool)
                        .await
                        .map_err(backend)?;
                }

                // One edge per input dataset — a merge/join sink has several
                // (#459). Each edge is read, merged and written inside one
                // transaction serialised by the sink dataset's row lock (the row
                // the loop above just wrote, so it exists): two observations of
                // one edge read the same count one after the other, never
                // together (R232). All of an update's edges share the one
                // transaction, so a merge/join takes the lock once.
                let dst_id = catalog::dataset_id(&update.sink.uri);
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                sqlx::query(&self.stmts.catalog_lock_dataset)
                    .bind(&dst_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                // Two inputs sharing one URI collapse to one edge advanced once
                // (#466 L2): remember which keys this transaction already wrote.
                let mut before: std::collections::HashMap<
                    String,
                    Option<catalog::CatalogLineageEdge>,
                > = std::collections::HashMap::new();
                for source in &update.sources {
                    let src_id = catalog::dataset_id(&source.uri);
                    if !before.contains_key(&src_id) {
                        let existing = sqlx::query(&self.stmts.catalog_select_edge)
                            .bind(&src_id)
                            .bind(&dst_id)
                            .fetch_optional(&mut *tx)
                            .await
                            .map_err(backend)?
                            .map(|r| r.try_get::<String, _>("body"))
                            .transpose()
                            .map_err(backend)?
                            .map(|b| sql::decode_json::<catalog::CatalogLineageEdge>(&b, "catalog edge"))
                            .transpose()?;
                        before.insert(src_id.clone(), existing);
                    }
                    let edge = catalog::apply_edge(
                        before.get(&src_id).and_then(|e| e.as_ref()),
                        update,
                        source,
                    );
                    sqlx::query(&self.stmts.catalog_upsert_edge)
                        .bind(&edge.src_id)
                        .bind(&edge.dst_id)
                        .bind(&now_s)
                        .bind(sql::encode_json(&edge, "catalog edge")?)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                tx.commit().await.map_err(backend)?;
                Ok(())
            }

            async fn catalog_annotate(
                &self,
                dataset_id: &str,
                annotation: &$crate::serve::history::catalog::CatalogAnnotation,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::catalog;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                sqlx::query(&self.stmts.catalog_lock_dataset)
                    .bind(dataset_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                let Some(row) = sqlx::query(&self.stmts.catalog_select_dataset)
                    .bind(dataset_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(false);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                let mut ds: catalog::CatalogDataset =
                    sql::decode_json(&body, "catalog dataset")?;
                catalog::apply_annotation_checked(&mut ds, annotation)
                    .map_err($crate::serve::history::HistoryError::Rejected)?;
                sqlx::query(&self.stmts.catalog_upsert_dataset)
                    .bind(&ds.id)
                    .bind(&ds.uri)
                    .bind(&ds.kind)
                    .bind(sql::fmt_ts(ds.last_seen))
                    .bind(sql::encode_json(&ds, "catalog dataset")?)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                tx.commit().await.map_err(backend)?;
                Ok(true)
            }

            async fn catalog_list_datasets(
                &self,
                filter: &$crate::serve::history::catalog::CatalogListFilter,
            ) -> Result<
                $crate::serve::history::catalog::CatalogDatasetPage,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::catalog;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let (sql_text, binds) = self.stmts.catalog_dataset_query(filter);
                let mut query = sqlx::query(&sql_text);
                for bind in &binds {
                    query = query.bind(bind);
                }
                let rows = query.fetch_all(&self.pool).await.map_err(backend)?;
                let mut all = Vec::with_capacity(rows.len());
                for r in &rows {
                    let body: String = r.try_get("body").map_err(backend)?;
                    all.push(sql::decode_json(&body, "catalog dataset")?);
                }
                let mut page = catalog::filter_datasets(all, filter);
                if filter.cursor.is_none() {
                    let (count_text, count_binds) = self.stmts.catalog_count_query(filter);
                    let mut count = sqlx::query(&count_text);
                    for bind in &count_binds {
                        count = count.bind(bind);
                    }
                    let n: i64 = count
                        .fetch_one(&self.pool)
                        .await
                        .map_err(backend)?
                        .try_get("n")
                        .map_err(backend)?;
                    page.total = Some(usize::try_from(n).unwrap_or(0));
                }
                Ok(page)
            }

            async fn catalog_get_dataset(
                &self,
                id: &str,
            ) -> Result<
                Option<$crate::serve::history::catalog::CatalogDatasetDetail>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::catalog;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(row) = sqlx::query(&self.stmts.catalog_select_dataset)
                    .bind(id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(None);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                let dataset: catalog::CatalogDataset =
                    sql::decode_json(&body, "catalog dataset")?;

                let rows = sqlx::query(&self.stmts.catalog_select_schema_versions)
                    .bind(id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut schema_timeline = Vec::with_capacity(rows.len());
                for r in &rows {
                    let body: String = r.try_get("body").map_err(backend)?;
                    schema_timeline.push(sql::decode_json(&body, "catalog schema version")?);
                }

                let rows = sqlx::query(&self.stmts.catalog_select_stats)
                    .bind(id)
                    .bind(catalog::STATS_DETAIL_LIMIT as i64)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut stats = Vec::with_capacity(rows.len());
                for r in &rows {
                    let recorded: String = r.try_get("recorded_at").map_err(backend)?;
                    let run_id: String = r.try_get("run_id").map_err(backend)?;
                    let records: String = r.try_get("records").map_err(backend)?;
                    let Some(records) = sql::parse_stored_num(
                        &records,
                        sql::StoredRow::CatalogStats,
                        "records",
                        &format!("{id}/{run_id}"),
                    ) else {
                        continue;
                    };
                    stats.push(catalog::CatalogStatsPoint {
                        recorded_at: $crate::serve::history::sql::parse_stored_ts(
                            &recorded,
                            $crate::serve::history::sql::StoredTs::CatalogStats,
                            &format!("{id}/{run_id}"),
                        ),
                        run_id,
                        records,
                    });
                }

                let (edges, bad) = self.catalog_edges_touching(&[id.to_string()]).await?;
                let skipped_edges = bad.len();
                let edges: Vec<_> = edges.into_iter().map(|e| e.externally_visible()).collect();
                let (downstream, rest): (Vec<_>, Vec<_>) =
                    edges.into_iter().partition(|e| e.src_id == id);
                let upstream = rest.into_iter().filter(|e| e.dst_id == id).collect();
                let profile = catalog::profile_view(
                    self.catalog_profile_history(id, catalog::PROFILE_DETAIL_LIMIT)
                        .await?,
                );
                Ok(Some(catalog::CatalogDatasetDetail {
                    dataset,
                    schema_timeline,
                    stats,
                    upstream,
                    downstream,
                    profile,
                    partial: skipped_edges > 0,
                    skipped_edges,
                }))
            }

            async fn catalog_record_profile(
                &self,
                dataset_id: &str,
                record: &$crate::serve::history::catalog::CatalogProfileRecord,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::catalog;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.catalog_insert_profile)
                    .bind(dataset_id)
                    .bind(sql::fmt_ts(record.recorded_at))
                    .bind(&record.run_id)
                    .bind(sql::encode_json(record, "catalog profile")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                sqlx::query(&self.stmts.catalog_prune_profiles)
                    .bind(dataset_id)
                    .bind(dataset_id)
                    .bind(catalog::PROFILE_RETAIN as i64)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn catalog_profile_history(
                &self,
                dataset_id: &str,
                limit: usize,
            ) -> Result<
                Vec<$crate::serve::history::catalog::CatalogProfileRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.catalog_select_profiles)
                    .bind(dataset_id)
                    .bind(limit as i64)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for r in &rows {
                    let body: String = r.try_get("body").map_err(backend)?;
                    out.push(sql::decode_json(&body, "catalog profile")?);
                }
                Ok(out)
            }

            async fn catalog_lineage(
                &self,
                root: Option<&str>,
                depth: u32,
            ) -> Result<
                Vec<$crate::serve::history::catalog::CatalogLineageEdge>,
                $crate::serve::history::HistoryError,
            > {
                Ok(self.catalog_lineage_report(root, depth).await?.edges)
            }

            /// The external view: writers without their column-lineage facets.
            async fn catalog_lineage_report(
                &self,
                root: Option<&str>,
                depth: u32,
            ) -> Result<
                $crate::serve::history::catalog::LineageReport,
                $crate::serve::history::HistoryError,
            > {
                let mut report = self.catalog_lineage_walk(root, depth, true).await?;
                report.edges = report
                    .edges
                    .into_iter()
                    .map(|e| e.externally_visible())
                    .collect();
                Ok(report)
            }

            /// Edges with every writer's facet: what impact analysis reads. A
            /// frontier query when rooted (only the edges touching the walked
            /// slice are loaded).
            async fn catalog_lineage_full(
                &self,
                root: Option<&str>,
                depth: u32,
            ) -> Result<
                $crate::serve::history::catalog::LineageReport,
                $crate::serve::history::HistoryError,
            > {
                self.catalog_lineage_walk(root, depth, false).await
            }

            async fn catalog_purge(
                &self,
                prefix: &str,
                runs: &[String],
            ) -> Result<
                $crate::serve::history::catalog::CatalogPurgeReport,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::catalog;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let edges = self.catalog_all_edges().await?;
                let mut attribution = std::collections::BTreeMap::new();
                for r in sqlx::query(&self.stmts.catalog_select_datasets)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?
                {
                    let body: String = r.try_get("body").map_err(backend)?;
                    let d: catalog::CatalogDataset = sql::decode_json(&body, "catalog dataset")?;
                    attribution.insert(d.id.clone(), (d.pipeline, d.last_run_id));
                }
                let purged: std::collections::HashSet<String> = runs.iter().cloned().collect();
                let plan = catalog::plan_purge(&edges, &attribution, prefix, &purged);
                let mut tx = self.pool.begin().await.map_err(backend)?;
                for (src, dst) in &plan.edges {
                    sqlx::query(&self.stmts.catalog_delete_edge)
                        .bind(src)
                        .bind(dst)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                for id in &plan.datasets {
                    for stmt in [
                        &self.stmts.catalog_delete_dataset,
                        &self.stmts.catalog_delete_dataset_versions,
                        &self.stmts.catalog_delete_dataset_stats,
                        &self.stmts.catalog_delete_dataset_profiles,
                    ] {
                        sqlx::query(stmt)
                            .bind(id)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                    }
                }
                for (id, (pipeline, run)) in &plan.reattribute {
                    let Some(row) = sqlx::query(&self.stmts.catalog_select_dataset)
                        .bind(id)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(backend)?
                    else {
                        continue;
                    };
                    let body: String = row.try_get("body").map_err(backend)?;
                    let mut ds: catalog::CatalogDataset =
                        sql::decode_json(&body, "catalog dataset")?;
                    ds.pipeline = pipeline.clone();
                    ds.last_run_id = run.clone();
                    sqlx::query(&self.stmts.catalog_upsert_dataset)
                        .bind(&ds.id)
                        .bind(&ds.uri)
                        .bind(&ds.kind)
                        .bind(sql::fmt_ts(ds.last_seen))
                        .bind(sql::encode_json(&ds, "catalog dataset")?)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                for run in runs {
                    for stmt in [
                        &self.stmts.catalog_delete_run_stats,
                        &self.stmts.catalog_delete_run_profiles,
                    ] {
                        sqlx::query(stmt)
                            .bind(run)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                    }
                }
                let mut config_snapshots = 0;
                for r in sqlx::query(&self.stmts.catalog_select_snapshot_pipelines)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(backend)?
                {
                    let pipeline: String = r.try_get("pipeline").map_err(backend)?;
                    if pipeline.starts_with(prefix) {
                        sqlx::query(&self.stmts.catalog_delete_config_snapshot)
                            .bind(&pipeline)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                        config_snapshots += 1;
                    }
                }
                tx.commit().await.map_err(backend)?;
                Ok(catalog::CatalogPurgeReport {
                    datasets: plan.datasets.len(),
                    edges: plan.edges.len(),
                    config_snapshots,
                })
            }

            async fn catalog_record_config_snapshot(
                &self,
                snapshot: &$crate::serve::history::catalog::ConfigSnapshot,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.catalog_upsert_config_snapshot)
                    .bind(&snapshot.pipeline)
                    .bind(sql::fmt_ts(snapshot.recorded_at))
                    .bind(&snapshot.faucet_version)
                    .bind(sql::encode_json(snapshot, "config snapshot")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn catalog_last_config_snapshot(
                &self,
                pipeline: &str,
            ) -> Result<
                Option<$crate::serve::history::catalog::ConfigSnapshot>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(row) = sqlx::query(&self.stmts.catalog_select_config_snapshot)
                    .bind(pipeline)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(None);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                Ok(Some(sql::decode_json(&body, "config snapshot")?))
            }

            // ── Local sink output ledger (#587) ──────────────────────────────

            async fn local_output_record(
                &self,
                obs: &$crate::local_outputs::LocalOutputObservation,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::local_outputs::LocalOutputRecord;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let id = $crate::local_outputs::ledger::output_id(&obs.path);

                // Read-modify-write so the sticky first-open fields survive a
                // re-run, using the same `observe` merge the memory backend uses —
                // the two must never disagree about whether a file is faucet's own.
                // A concurrent writer racing here can only lose a `last_written_at`
                // refresh, which the next run restores; it can never flip
                // `pre_existing`, because both racers read the same stored value.
                let existing: Option<LocalOutputRecord> =
                    match sqlx::query(&self.stmts.local_output_select)
                        .bind(&id)
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(backend)?
                    {
                        Some(row) => {
                            let body: String = row.try_get("body").map_err(backend)?;
                            Some(sql::decode_json(&body, "local output")?)
                        }
                        None => None,
                    };
                let rec = match existing {
                    Some(mut rec) => {
                        rec.observe(obs);
                        rec
                    }
                    None => LocalOutputRecord::new(obs),
                };

                sqlx::query(&self.stmts.local_output_upsert)
                    .bind(&rec.id)
                    .bind(&rec.path)
                    .bind(&rec.dataset_id)
                    .bind(&rec.pipeline)
                    .bind(sql::fmt_ts(rec.last_written_at))
                    .bind(rec.deleted_at.map(sql::fmt_ts))
                    .bind(sql::encode_json(&rec, "local output")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn local_output_list(
                &self,
                filter: &$crate::local_outputs::LocalOutputFilter,
            ) -> Result<
                Vec<$crate::local_outputs::LocalOutputRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                // Filter + cap pushed into SQL so a never-purged table cannot
                // grow into an unbounded scan; see `Stmts::local_output_query`.
                let (sql, binds) = self.stmts.local_output_query(filter);
                let mut query = sqlx::query(&sql);
                for bind in &binds {
                    query = query.bind(bind);
                }
                let rows = query.fetch_all(&self.pool).await.map_err(backend)?;
                // Filtering runs through the shared pure predicate rather than in
                // SQL, so this backend and the in-memory one cannot drift on what
                // the filter means (the same reason `catalog_list_datasets` does).
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let body: String = row.try_get("body").map_err(backend)?;
                    let rec: $crate::local_outputs::LocalOutputRecord =
                        sql::decode_json(&body, "local output")?;
                    // Redundant by construction (the WHERE mirrors it exactly),
                    // kept so the shared predicate stays the single definition of
                    // what the filter means.
                    if $crate::local_outputs::ledger::matches(&rec, filter) {
                        out.push(rec);
                    }
                }
                Ok(out)
            }

            async fn local_output_get(
                &self,
                id: &str,
            ) -> Result<
                Option<$crate::local_outputs::LocalOutputRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(row) = sqlx::query(&self.stmts.local_output_select)
                    .bind(id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(None);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                Ok(Some(sql::decode_json(&body, "local output")?))
            }

            async fn local_output_mark_deleted(
                &self,
                id: &str,
                at: chrono::DateTime<chrono::Utc>,
                bytes: u64,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(mut rec) =
                    $crate::serve::history::RunHistory::local_output_get(self, id).await?
                else {
                    return Ok(false);
                };
                rec.deleted_at = Some(at);
                rec.deleted_bytes = Some(bytes);
                let n = sqlx::query(&self.stmts.local_output_mark_deleted)
                    .bind(id)
                    .bind(sql::fmt_ts(at))
                    .bind(sql::encode_json(&rec, "local output")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            // ── Tenants (#709) ───────────────────────────────────────────────

            async fn tenant_upsert(
                &self,
                tenant: &$crate::serve::history::tenants::TenantRecord,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.tenant_upsert)
                    .bind(&tenant.id)
                    .bind(sql::fmt_ts(tenant.updated_at))
                    .bind(sql::encode_json(tenant, "tenant")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn tenant_insert(
                &self,
                tenant: &$crate::serve::history::tenants::TenantRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let n = sqlx::query(&self.stmts.tenant_insert_new)
                    .bind(&tenant.id)
                    .bind(sql::fmt_ts(tenant.updated_at))
                    .bind(sql::encode_json(tenant, "tenant")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn tenant_replace(
                &self,
                expected: &$crate::serve::history::tenants::TenantRecord,
                new: &$crate::serve::history::tenants::TenantRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(stored) = self
                    .stored_body_text(&self.stmts.tenant_select, &expected.id)
                    .await?
                else {
                    return Ok(false);
                };
                if !sql::stored_matches(&stored, expected, "tenant")? {
                    return Ok(false);
                }
                let n = sqlx::query(&self.stmts.tenant_replace)
                    .bind(sql::fmt_ts(new.updated_at))
                    .bind(sql::encode_json(new, "tenant")?)
                    .bind(&expected.id)
                    .bind(&stored)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn tenant_get(
                &self,
                id: &str,
            ) -> Result<Option<$crate::serve::history::tenants::TenantRecord>, $crate::serve::history::HistoryError> {
                self.select_one_body(&self.stmts.tenant_select, &[id], "tenant")
                    .await
            }

            async fn tenant_list(&self) -> Result<Vec<$crate::serve::history::tenants::TenantRecord>, $crate::serve::history::HistoryError> {
                self.select_bodies(&self.stmts.tenant_list, &[], "tenant").await
            }

            async fn schedule_insert(
                &self,
                schedule: &$crate::serve::history::schedules::ScheduleRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let n = sqlx::query(&self.stmts.schedule_insert)
                    .bind(schedule.name())
                    .bind(schedule.tenant.as_deref())
                    .bind(sql::fmt_ts(schedule.updated_at))
                    .bind(sql::encode_json(schedule, "schedule")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn schedule_replace(
                &self,
                expected: &$crate::serve::history::schedules::ScheduleRecord,
                new: &$crate::serve::history::schedules::ScheduleRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(stored) = self
                    .stored_body_text(&self.stmts.schedule_select, expected.name())
                    .await?
                else {
                    return Ok(false);
                };
                if !sql::stored_matches(&stored, expected, "schedule")? {
                    return Ok(false);
                }
                // The row's `updated_at` moves with every replace (a replace that
                // keeps the record's own time still advances it by a tick), so
                // the change stamp `schedule_stamps` reads (that time plus the
                // body length) never repeats. The stored time can therefore
                // differ from the record's own by one tick; the replace
                // compares body text (`stored_matches`), never the two.
                let stamped_at = if new.updated_at > expected.updated_at {
                    new.updated_at
                } else {
                    expected.updated_at + chrono::Duration::microseconds(1)
                };
                let n = sqlx::query(&self.stmts.schedule_replace)
                    .bind(new.tenant.as_deref())
                    .bind(sql::fmt_ts(stamped_at))
                    .bind(sql::encode_json(new, "schedule")?)
                    .bind(expected.name())
                    .bind(&stored)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn schedule_get(
                &self,
                name: &str,
            ) -> Result<Option<$crate::serve::history::schedules::ScheduleRecord>, $crate::serve::history::HistoryError> {
                self.select_one_body(&self.stmts.schedule_select, &[name], "schedule")
                    .await
            }

            async fn schedule_list(&self) -> Result<Vec<$crate::serve::history::schedules::ScheduleRecord>, $crate::serve::history::HistoryError> {
                self.select_bodies(&self.stmts.schedule_list, &[], "schedule").await
            }

            async fn schedule_stamps(
                &self,
            ) -> Result<Option<Vec<(String, String)>>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.schedule_stamps)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for r in &rows {
                    out.push((
                        r.try_get("name").map_err(backend)?,
                        r.try_get("stamp").map_err(backend)?,
                    ));
                }
                Ok(Some(out))
            }

            async fn schedule_list_lenient(
                &self,
            ) -> Result<$crate::serve::history::Lenient<$crate::serve::history::schedules::ScheduleRecord>, $crate::serve::history::HistoryError> {
                self.select_bodies_lenient(&self.stmts.schedule_list, "name", "schedule").await
            }

            async fn feed_list_lenient(
                &self,
            ) -> Result<$crate::serve::history::Lenient<$crate::serve::history::feeds::FeedRecord>, $crate::serve::history::HistoryError> {
                self.select_bodies_lenient(&self.stmts.feed_list, "feed_key", "feed").await
            }

            async fn feed_token_list_lenient(
                &self,
                feed: Option<&str>,
            ) -> Result<$crate::serve::history::Lenient<$crate::serve::history::feeds::FeedTokenRecord>, $crate::serve::history::HistoryError> {
                match feed {
                    Some(f) => Ok($crate::serve::history::Lenient::all(self.feed_token_list(Some(f)).await?)),
                    None => self
                        .select_bodies_lenient(&self.stmts.feed_token_list_all, "feed", "feed token")
                        .await,
                }
            }

            async fn tenant_list_lenient(
                &self,
            ) -> Result<$crate::serve::history::Lenient<$crate::serve::history::tenants::TenantRecord>, $crate::serve::history::HistoryError> {
                self.select_bodies_lenient(&self.stmts.tenant_list, "id", "tenant").await
            }

            async fn schedule_delete(&self, name: &str) -> Result<bool, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let n = sqlx::query(&self.stmts.schedule_delete)
                    .bind(name)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn schedule_delete_expecting(
                &self,
                name: &str,
                id: &str,
                revision: u64,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                // Read the stored text, compare the identity and revision in
                // it, and delete only while that very text is still stored.
                let Some(row) = sqlx::query(&self.stmts.schedule_select)
                    .bind(name)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(false);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                let record: $crate::serve::history::schedules::ScheduleRecord =
                    sql::decode_json(&body, "schedule")?;
                if record.id != id || record.revision != revision {
                    return Ok(false);
                }
                let n = sqlx::query(&format!(
                    "DELETE FROM faucet_serve_schedules WHERE name={} AND body={}",
                    sql::bind_mark(&self.pool, 1),
                    sql::bind_mark(&self.pool, 2),
                ))
                .bind(name)
                .bind(&body)
                .execute(&self.pool)
                .await
                .map_err(backend)?
                .rows_affected();
                Ok(n > 0)
            }

            async fn feed_insert(
                &self,
                feed: &$crate::serve::history::feeds::FeedRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let n = sqlx::query(&self.stmts.feed_insert)
                    .bind(feed.key())
                    .bind(&feed.uid)
                    .bind(feed.tenant())
                    .bind(sql::fmt_ts(feed.updated_at))
                    .bind(sql::encode_json(feed, "feed")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn feed_insert_limited(
                &self,
                feed: &$crate::serve::history::feeds::FeedRecord,
                tenant_max: u64,
                other_feeds: u64,
            ) -> Result<$crate::serve::history::feeds::FeedInsert, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::feeds::{FeedInsert, FeedRecord};
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(tenant) = feed.tenant() else {
                    return Ok(if self.feed_insert(feed).await? {
                        FeedInsert::Inserted
                    } else {
                        FeedInsert::Exists
                    });
                };
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                // The tenant's row serializes its creators: the count below is
                // read, and the row inserted, under it.
                sqlx::query(&self.stmts.feed_tenant_lock)
                    .bind(tenant)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(backend)?;
                let rows = sqlx::query(&self.stmts.feed_tenant_bodies)
                    .bind(tenant)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(backend)?;
                let mut owned = other_feeds;
                for row in rows {
                    let body: String = row.try_get("body").map_err(backend)?;
                    // A body this release cannot read counts as a live feed:
                    // the limit fails closed.
                    let live = sql::decode_json::<FeedRecord>(&body, "feed")
                        .map_or(true, |r| r.live());
                    if live {
                        owned += 1;
                    }
                }
                if owned >= tenant_max {
                    return Ok(FeedInsert::Limit(owned));
                }
                let n = sqlx::query(&self.stmts.feed_insert)
                    .bind(feed.key())
                    .bind(&feed.uid)
                    .bind(feed.tenant())
                    .bind(sql::fmt_ts(feed.updated_at))
                    .bind(sql::encode_json(feed, "feed")?)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                tx.commit().await.map_err(backend)?;
                Ok(if n > 0 {
                    FeedInsert::Inserted
                } else {
                    FeedInsert::Exists
                })
            }

            async fn feed_replace(
                &self,
                expected: &$crate::serve::history::feeds::FeedRecord,
                new: &$crate::serve::history::feeds::FeedRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                if new.key() != expected.key() {
                    return Ok(false);
                }
                let Some(stored) = self
                    .stored_body_text(&self.stmts.feed_select, &expected.key())
                    .await?
                else {
                    return Ok(false);
                };
                if !sql::stored_matches(&stored, expected, "feed")? {
                    return Ok(false);
                }
                let n = sqlx::query(&self.stmts.feed_replace)
                    .bind(sql::fmt_ts(new.updated_at))
                    .bind(sql::encode_json(new, "feed")?)
                    .bind(expected.key())
                    .bind(&stored)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn feed_get(
                &self,
                key: &str,
            ) -> Result<Option<$crate::serve::history::feeds::FeedRecord>, $crate::serve::history::HistoryError> {
                self.select_one_body(&self.stmts.feed_select, &[key], "feed").await
            }

            async fn feed_list(&self) -> Result<Vec<$crate::serve::history::feeds::FeedRecord>, $crate::serve::history::HistoryError> {
                self.select_bodies(&self.stmts.feed_list, &[], "feed").await
            }

            async fn feed_count(&self) -> Result<u64, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let n: i64 = sqlx::query_scalar(&self.stmts.feed_count)
                    .fetch_one(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(u64::try_from(n).unwrap_or(0))
            }

            async fn feed_delete(&self, key: &str) -> Result<bool, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                sqlx::query(&self.stmts.feed_delete_tokens)
                    .bind(key)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                let n = sqlx::query(&self.stmts.feed_delete)
                    .bind(key)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                tx.commit().await.map_err(backend)?;
                Ok(n > 0)
            }

            async fn feed_remove(
                &self,
                expected: &$crate::serve::history::feeds::FeedRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(stored) = self
                    .stored_body_text(&self.stmts.feed_select, &expected.key())
                    .await?
                else {
                    return Ok(false);
                };
                if !sql::stored_matches(&stored, expected, "feed")? {
                    return Ok(false);
                }
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                let n = sqlx::query(&self.stmts.feed_remove)
                    .bind(expected.key())
                    .bind(&stored)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                if n > 0 {
                    sqlx::query(&self.stmts.feed_remove_tokens)
                        .bind(&expected.uid)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                tx.commit().await.map_err(backend)?;
                Ok(n > 0)
            }

            async fn feed_token_insert(
                &self,
                token: &$crate::serve::history::feeds::FeedTokenRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let n = sqlx::query(&self.stmts.feed_token_insert)
                    .bind(&token.id)
                    .bind(&token.feed)
                    .bind(sql::fmt_ts(token.created_at))
                    .bind(sql::encode_json(token, "feed token")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn feed_token_replace(
                &self,
                expected: &$crate::serve::history::feeds::FeedTokenRecord,
                new: &$crate::serve::history::feeds::FeedTokenRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                if new.id != expected.id {
                    return Ok(false);
                }
                let select = format!(
                    "SELECT body FROM faucet_feed_tokens WHERE id={}",
                    sql::bind_mark(&self.pool, 1)
                );
                let Some(stored) = self
                    .stored_body_text(&select, &expected.id)
                    .await?
                else {
                    return Ok(false);
                };
                if !sql::stored_matches(&stored, expected, "feed token")? {
                    return Ok(false);
                }
                let n = sqlx::query(&self.stmts.feed_token_replace)
                    .bind(sql::fmt_ts(chrono::Utc::now()))
                    .bind(sql::encode_json(new, "feed token")?)
                    .bind(&expected.id)
                    .bind(&stored)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn feed_token_delete(
                &self,
                expected: &$crate::serve::history::feeds::FeedTokenRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let select = format!(
                    "SELECT body FROM faucet_feed_tokens WHERE id={}",
                    sql::bind_mark(&self.pool, 1)
                );
                let Some(stored) = self.stored_body_text(&select, &expected.id).await? else {
                    return Ok(false);
                };
                if !sql::stored_matches(&stored, expected, "feed token")? {
                    return Ok(false);
                }
                let n = sqlx::query(&self.stmts.feed_token_delete)
                    .bind(&expected.id)
                    .bind(&stored)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn feed_token_list(
                &self,
                feed: Option<&str>,
            ) -> Result<Vec<$crate::serve::history::feeds::FeedTokenRecord>, $crate::serve::history::HistoryError> {
                match feed {
                    Some(f) => {
                        self.select_bodies(&self.stmts.feed_token_list, &[f], "feed token")
                            .await
                    }
                    None => {
                        self.select_bodies(&self.stmts.feed_token_list_all, &[], "feed token")
                            .await
                    }
                }
            }

            async fn tenant_delete(&self, id: &str) -> Result<bool, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                // The tenant row goes first: its lock makes a racing tenant-scoped
                // connection write wait, and the deletes below see what it wrote.
                let n = sqlx::query(&self.stmts.tenant_delete)
                    .bind(id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                for stmt in [
                    &self.stmts.callbacks.delete_tenant,
                    &self.stmts.datasets.delete_tenant,
                    &self.stmts.tenant_delete_connections,
                    &self.stmts.tenant_delete_sessions,
                    &self.stmts.tenant_delete_runs,
                    &self.stmts.tenant_delete_state_refs,
                    &self.stmts.tenant_delete_schedules,
                    &self.stmts.tenant_delete_feed_tokens,
                    &self.stmts.tenant_delete_feeds,
                ] {
                    sqlx::query(stmt)
                        .bind(id)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                tx.commit().await.map_err(backend)?;
                Ok(n > 0)
            }

            async fn connection_replace(
                &self,
                connection: &$crate::serve::history::tenants::ConnectionRecord,
                expected_updated_at: chrono::DateTime<chrono::Utc>,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let done = sqlx::query(&self.stmts.connection_replace)
                    .bind(connection.status.as_str())
                    .bind(sql::fmt_ts(connection.updated_at))
                    .bind(sql::encode_json(connection, "connection")?)
                    .bind(&connection.tenant)
                    .bind(&connection.name)
                    .bind(sql::fmt_ts(expected_updated_at))
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(done.rows_affected() == 1)
            }

            async fn connection_upsert(
                &self,
                connection: &$crate::serve::history::tenants::ConnectionRecord,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.connection_upsert)
                    .bind(&connection.tenant)
                    .bind(&connection.name)
                    .bind(connection.status.as_str())
                    .bind(sql::fmt_ts(connection.updated_at))
                    .bind(sql::encode_json(connection, "connection")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn connection_insert_new(
                &self,
                connection: &$crate::serve::history::tenants::ConnectionRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                self.connection_write_in_tenant(&self.stmts.connection_insert_new, connection)
                    .await
            }

            async fn connection_upsert_in_tenant(
                &self,
                connection: &$crate::serve::history::tenants::ConnectionRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                self.connection_write_in_tenant(&self.stmts.connection_upsert_in_tenant, connection)
                    .await
            }

            async fn connection_get(
                &self,
                tenant: &str,
                name: &str,
            ) -> Result<Option<$crate::serve::history::tenants::ConnectionRecord>, $crate::serve::history::HistoryError> {
                self.select_one_body(&self.stmts.connection_select, &[tenant, name], "connection")
                    .await
            }

            async fn connection_list(
                &self,
                tenant: &str,
            ) -> Result<Vec<$crate::serve::history::tenants::ConnectionRecord>, $crate::serve::history::HistoryError> {
                self.select_bodies(&self.stmts.connection_list, &[tenant], "connection")
                    .await
            }

            async fn connection_delete(&self, tenant: &str, name: &str) -> Result<bool, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let n = sqlx::query(&self.stmts.connection_delete)
                    .bind(tenant)
                    .bind(name)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn connect_session_put(
                &self,
                session: &$crate::serve::history::tenants::ConnectSession,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.session_purge)
                    .bind(sql::fmt_ts(chrono::Utc::now()))
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                sqlx::query(&self.stmts.session_insert)
                    .bind(&session.state)
                    .bind(&session.tenant)
                    .bind(sql::fmt_ts(session.expires_at))
                    .bind(sql::encode_json(session, "connect session")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn connect_session_take(
                &self,
                state: &str,
            ) -> Result<Option<$crate::serve::history::tenants::ConnectSession>, $crate::serve::history::HistoryError> {
                self.select_one_body(&self.stmts.session_take, &[state], "connect session")
                    .await
            }

            async fn run_secrets_put(
                &self,
                run_id: &str,
                sealed: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.run_secrets_put)
                    .bind(run_id)
                    .bind($crate::serve::history::sql::fmt_ts(chrono::Utc::now()))
                    .bind(sealed)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn run_secrets_get(
                &self,
                run_id: &str,
            ) -> Result<Option<String>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.run_secrets_get)
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                row.map(|r| r.try_get::<String, _>("sealed").map_err(backend))
                    .transpose()
            }

            async fn policy_version_insert(
                &self,
                record: &$crate::serve::history::policies::PolicyVersionRecord,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let body = serde_json::to_string(record)
                    .map_err(|e| $crate::serve::history::HistoryError::Backend(e.to_string()))?;
                let done = sqlx::query(&self.stmts.policy_version_insert)
                    .bind(&record.scope)
                    .bind($crate::serve::history::policies::padded(record.version))
                    .bind($crate::serve::history::sql::fmt_ts(record.created_at))
                    .bind(body)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(done.rows_affected() == 1)
            }

            async fn policy_versions(
                &self,
                scope: &str,
                limit: usize,
            ) -> Result<
                Vec<$crate::serve::history::policies::PolicyVersionRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let cap = if limit == 0 { usize::MAX } else { limit };
                let rows = sqlx::query(&self.stmts.policy_versions)
                    .bind(scope)
                    .bind($crate::serve::history::sql::sql_limit(cap))
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                rows.iter()
                    .map(|r| {
                        let body: String = r.try_get("body").map_err(backend)?;
                        $crate::serve::history::sql::decode_json(&body, "policy version")
                    })
                    .collect()
            }

            async fn policy_version_get(
                &self,
                scope: &str,
                version: u32,
            ) -> Result<
                Option<$crate::serve::history::policies::PolicyVersionRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.policy_version_get)
                    .bind(scope)
                    .bind($crate::serve::history::policies::padded(version))
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                row.map(|r| {
                    let body: String = r.try_get("body").map_err(backend)?;
                    $crate::serve::history::sql::decode_json(&body, "policy version")
                })
                .transpose()
            }

            async fn policy_versions_delete(
                &self,
                scope: &str,
            ) -> Result<u64, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let done = sqlx::query(&self.stmts.policy_versions_delete)
                    .bind(scope)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(done.rows_affected())
            }

            async fn budget_grant(
                &self,
                run_id: &str,
                want: (u64, u64),
                max: (Option<u64>, Option<u64>),
            ) -> Result<faucet_core::BudgetGrant, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let clamp = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);
                let now = $crate::serve::history::sql::fmt_ts(chrono::Utc::now());
                sqlx::query(&self.stmts.budget_init)
                    .bind(run_id)
                    .bind(&now)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                let row = sqlx::query(&self.stmts.budget_grant)
                    .bind(run_id)
                    .bind(clamp(want.0))
                    .bind(max.0.map_or(i64::MAX, clamp))
                    .bind(clamp(want.1))
                    .bind(max.1.map_or(i64::MAX, clamp))
                    .bind(&now)
                    .fetch_one(&self.pool)
                    .await
                    .map_err(backend)?;
                let get = |c: &str| -> Result<u64, $crate::serve::history::HistoryError> {
                    Ok(row.try_get::<i64, _>(c).map_err(backend)?.max(0) as u64)
                };
                Ok(faucet_core::BudgetGrant::new(
                    get("last_records")?,
                    get("last_bytes")?,
                    get("records")?,
                    get("bytes")?,
                ))
            }

            async fn budget_give_back(
                &self,
                run_id: &str,
                records: u64,
                bytes: u64,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let clamp = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);
                sqlx::query(&self.stmts.budget_give_back)
                    .bind(run_id)
                    .bind(clamp(records))
                    .bind(clamp(bytes))
                    .bind($crate::serve::history::sql::fmt_ts(chrono::Utc::now()))
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn budget_spent(
                &self,
                run_id: &str,
            ) -> Result<Option<(u64, u64)>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.budget_spent)
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                row.map(|r| {
                    Ok((
                        r.try_get::<i64, _>("records").map_err(backend)?.max(0) as u64,
                        r.try_get::<i64, _>("bytes").map_err(backend)?.max(0) as u64,
                    ))
                })
                .transpose()
            }

            async fn run_secrets_delete(
                &self,
                run_id: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.run_secrets_delete)
                    .bind(run_id)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn run_secrets_purge_terminal(
                &self,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let orphaned_before =
                    chrono::Utc::now() - $crate::serve::history::RUN_SECRETS_ORPHAN_GRACE;
                Ok(sqlx::query(&self.stmts.sealed_params_purge)
                    .bind($crate::serve::history::sql::fmt_ts(orphaned_before))
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected() as usize)
            }

            async fn tenant_run_link(&self, run_id: &str, tenant: &str) -> Result<(), $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.tenant_run_link)
                    .bind(run_id)
                    .bind(tenant)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn tenant_state_ref_add(
                &self,
                state_ref: &$crate::serve::history::tenants::TenantStateRef,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.state_ref_insert)
                    .bind(&state_ref.tenant)
                    .bind(state_ref.ledger_key())
                    .bind(sql::encode_json(state_ref, "tenant state ref")?)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn tenant_state_refs(
                &self,
                tenant: &str,
            ) -> Result<Vec<$crate::serve::history::tenants::TenantStateRef>, $crate::serve::history::HistoryError> {
                self.select_bodies(&self.stmts.state_ref_select, &[tenant], "tenant state ref")
                    .await
            }

            // ── Change requests (#703) ───────────────────────────────────────

            async fn change_delete(
                &self,
                id: &str,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let n = sqlx::query(&self.stmts.change_delete)
                    .bind(id)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected();
                Ok(n > 0)
            }

            async fn usage_delete_runs(
                &self,
                run_ids: &[String],
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut total = 0usize;
                for id in run_ids {
                    total += sqlx::query(&self.stmts.usage_delete_run)
                        .bind(id)
                        .execute(&self.pool)
                        .await
                        .map_err(backend)?
                        .rows_affected() as usize;
                }
                Ok(total)
            }

            async fn usage_delete_tenant(
                &self,
                tenant: &str,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                Ok(sqlx::query(&self.stmts.usage_delete_tenant)
                    .bind(tenant)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?
                    .rows_affected() as usize)
            }

            async fn change_upsert(
                &self,
                change: &$crate::serve::changes::ChangeRequest,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.change_upsert)
                    .bind(&change.id)
                    .bind(change.kind.as_str())
                    .bind(change.status.as_str())
                    .bind(&change.requester)
                    .bind(sql::fmt_ts(change.created_at))
                    .bind(sql::fmt_ts(change.expires_at))
                    .bind(sql::encode_json(change, "change request")?)
                    .bind(change.tenant.as_deref())
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn change_transition(
                &self,
                change: &$crate::serve::changes::ChangeRequest,
                from: $crate::serve::changes::ChangeStatus,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let done = sqlx::query(&self.stmts.change_transition)
                    .bind(change.status.as_str())
                    .bind(sql::fmt_ts(change.expires_at))
                    .bind(sql::encode_json(change, "change request")?)
                    .bind(&change.id)
                    .bind(from.as_str())
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(done.rows_affected() == 1)
            }

            async fn change_transition_from(
                &self,
                change: &$crate::serve::changes::ChangeRequest,
                before: &$crate::serve::changes::ChangeRequest,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                use sqlx::Row as _;
                // Compare-and-set on what identifies the version the caller
                // read (status + `updated_at`), not on the encoded body text,
                // which another binary version may render differently.
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                sqlx::query(&self.stmts.change_lock)
                    .bind(&change.id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                let Some(row) = sqlx::query(&self.stmts.change_select)
                    .bind(&change.id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(false);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                let stored: $crate::serve::changes::ChangeRequest =
                    sql::decode_json(&body, "change request")?;
                if stored.status != before.status || stored.updated_at != before.updated_at {
                    return Ok(false);
                }
                let done = sqlx::query(&self.stmts.change_transition)
                    .bind(change.status.as_str())
                    .bind(sql::fmt_ts(change.expires_at))
                    .bind(sql::encode_json(change, "change request")?)
                    .bind(&change.id)
                    .bind(before.status.as_str())
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                tx.commit().await.map_err(backend)?;
                Ok(done.rows_affected() == 1)
            }

            async fn change_get(
                &self,
                id: &str,
            ) -> Result<
                Option<$crate::serve::changes::ChangeRequest>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(row) = sqlx::query(&self.stmts.change_select)
                    .bind(id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(None);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                Ok(Some(sql::decode_json(&body, "change request")?))
            }

            async fn change_list(
                &self,
                filter: &$crate::serve::changes::ChangeListFilter,
            ) -> Result<
                Vec<$crate::serve::changes::ChangeRequest>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let (sql, binds) = self.stmts.change_query(filter);
                let mut query = sqlx::query(&sql);
                for bind in &binds {
                    query = query.bind(bind);
                }
                let rows = query.fetch_all(&self.pool).await.map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let body: String = row.try_get("body").map_err(backend)?;
                    let rec: $crate::serve::changes::ChangeRequest =
                        sql::decode_json(&body, "change request")?;
                    if filter.matches(&rec) {
                        out.push(rec);
                    }
                }
                out.truncate(sql::change_limit(filter));
                Ok(out)
            }

            async fn change_counts(
                &self,
                filter: &$crate::serve::changes::ChangeListFilter,
            ) -> Result<
                $crate::serve::history::StatusCounts,
                $crate::serve::history::HistoryError,
            > {
                let (sql, binds) = self.stmts.change_count_query(filter);
                let mut query = sqlx::query(&sql);
                for bind in &binds {
                    query = query.bind(bind);
                }
                {
                    use sqlx::Row as _;
                    let backend = $crate::serve::history::sql::classify_backend_error;
                    let mut counts = $crate::serve::history::StatusCounts::new();
                    for row in query.fetch_all(&self.pool).await.map_err(backend)? {
                        let status: String = row.try_get("status").map_err(backend)?;
                        let n: i64 = row.try_get("n").map_err(backend)?;
                        counts.insert(status, u64::try_from(n).unwrap_or_default());
                    }
                    Ok(counts)
                }
            }

            // ── Cost & usage accounting (#704) ───────────────────────────────

            async fn usage_record(
                &self,
                record: &$crate::usage::UsageRecord,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.usage_insert)
                    .bind(&record.run_id)
                    .bind(&record.row)
                    .bind(&record.pipeline)
                    .bind(sql::fmt_ts(record.recorded_at))
                    .bind(sql::encode_json(record, "usage record")?)
                    .bind(record.tenant.as_deref())
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn usage_list(
                &self,
                filter: &$crate::usage::UsageFilter,
            ) -> Result<Vec<$crate::usage::UsageRecord>, $crate::serve::history::HistoryError>
            {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let (sql, binds) = self.stmts.usage_query(filter);
                let mut query = sqlx::query(&sql);
                for bind in &binds {
                    query = query.bind(bind);
                }
                let rows = query.fetch_all(&self.pool).await.map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let body: String = row.try_get("body").map_err(backend)?;
                    let rec: $crate::usage::UsageRecord = sql::decode_json(&body, "usage record")?;
                    if filter.matches(&rec) {
                        out.push(rec);
                    }
                }
                out.truncate(sql::usage_limit(filter));
                Ok(out)
            }

            async fn overview_aggregates(
                &self,
                q: &$crate::serve::history::overview::OverviewQuery,
            ) -> Result<
                $crate::serve::history::overview::OverviewAggregates,
                $crate::serve::history::HistoryError,
            > {
                self.overview_from_sql(q).await
            }

            // ── Pipeline-template registry (#444) ────────────────────────────

            async fn template_register(
                &self,
                draft: &$crate::serve::history::templates::TemplateDraft,
            ) -> Result<
                $crate::serve::history::templates::TemplateRecord,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::HistoryError;
                use $crate::serve::history::{sql, templates};
                let backend = $crate::serve::history::sql::classify_backend_error;
                let id = draft.id.to_string();

                // Read-max-then-insert inside a transaction. Two concurrent
                // registers can still both read the same max under READ
                // COMMITTED; the primary key then rejects one of them, and the
                // retry picks up the winner's version — so a register never
                // silently overwrites another (F: lost-update).
                for attempt in 1..=sql::CLAIM_ATTEMPTS {
                    sql::retry_backoff(attempt).await;
                    // Opening the transaction and reading the current max are as
                    // contention-prone as the insert itself (SQLite answers a
                    // write-write overlap with `database is locked` immediately,
                    // since waiting would deadlock). Feed those failures into the
                    // same retry rather than aborting the register.
                    let mut tx = match self.pool.begin_with($begin_write).await {
                        Ok(tx) => tx,
                        Err(e) if attempt < sql::CLAIM_ATTEMPTS => {
                            tracing::debug!(
                                template = %id, attempt, error = %e,
                                "template version transaction lost a race; retrying"
                            );
                            continue;
                        }
                        Err(e) => return Err(backend(e)),
                    };
                    let stored = match sqlx::query(&self.stmts.template_versions)
                        .bind(&id)
                        .fetch_all(&mut *tx)
                        .await
                    {
                        Ok(rows) => match sqlx::query(&self.stmts.meta_select)
                            .bind(format!("template_hwm:{id}"))
                            .fetch_optional(&mut *tx)
                            .await
                        {
                            Ok(mark) => Ok((rows, mark)),
                            Err(e) => Err(e),
                        },
                        Err(e) => Err(e),
                    };
                    let (rows, mark) = match stored {
                        Ok(stored) => stored,
                        Err(e) if attempt < sql::CLAIM_ATTEMPTS => {
                            let _ = tx.rollback().await;
                            tracing::debug!(
                                template = %id, attempt, error = %e,
                                "template version read lost a race; retrying"
                            );
                            continue;
                        }
                        Err(e) => {
                            let _ = tx.rollback().await;
                            return Err(backend(e));
                        }
                    };
                    let mut max: u32 = 0;
                    for r in &rows {
                        let v: String = r.try_get("version").map_err(backend)?;
                        max = max.max(sql::require_stored_num(
                            &v,
                            sql::StoredRow::Template,
                            "version",
                            &id,
                        )?);
                    }
                    if let Some(mark) = mark {
                        let v: String = mark.try_get("value").map_err(backend)?;
                        max = max.max(sql::require_stored_num(
                            &v,
                            sql::StoredRow::Template,
                            "version_high_water_mark",
                            &id,
                        )?);
                    }
                    let latest = match sqlx::query(&self.stmts.template_select_latest)
                        .bind(&id)
                        .fetch_optional(&mut *tx)
                        .await
                    {
                        Ok(latest) => latest,
                        Err(e) if attempt < sql::CLAIM_ATTEMPTS => {
                            let _ = tx.rollback().await;
                            tracing::debug!(
                                template = %id, attempt, error = %e,
                                "template kind read lost a race; retrying"
                            );
                            continue;
                        }
                        Err(e) => {
                            let _ = tx.rollback().await;
                            return Err(backend(e));
                        }
                    };
                    if let Some(latest) = latest {
                        let body: String = latest.try_get("body").map_err(backend)?;
                        let existing: templates::TemplateRecord =
                            sql::decode_json(&body, "pipeline template")?;
                        if existing.kind != draft.kind {
                            let _ = tx.rollback().await;
                            return Err(HistoryError::TemplateKindConflict {
                                id,
                                existing: existing.kind,
                                requested: draft.kind,
                            });
                        }
                    }
                    let next = max.saturating_add(1);
                    let record = templates::TemplateRecord {
                        id: id.clone(),
                        version: next,
                        kind: draft.kind,
                        name: draft.name.clone(),
                        description: draft.description.clone(),
                        body: draft.body.clone(),
                        format: draft.format,
                        params: draft.params.clone(),
                        created_at: chrono::Utc::now(),
                        created_by: draft.created_by.clone(),
                    };
                    let insert = sqlx::query(&self.stmts.template_insert)
                        .bind(&id)
                        .bind(next.to_string())
                        .bind(&record.name)
                        .bind(sql::fmt_ts(record.created_at))
                        .bind(sql::encode_json(&record, "pipeline template")?)
                        .execute(&mut *tx)
                        .await;
                    // The high-water mark outlives a deleted newest version,
                    // so its number is never reassigned to another body.
                    let insert = match insert {
                        Ok(done) => sqlx::query(&self.stmts.meta_upsert)
                            .bind(format!("template_hwm:{id}"))
                            .bind(next.to_string())
                            .bind(sql::fmt_ts(record.created_at))
                            .execute(&mut *tx)
                            .await
                            .map(|_| done),
                        Err(e) => Err(e),
                    };
                    match insert {
                        Ok(_) => {
                            // The commit is as contention-prone as every other
                            // step and must retry with them. In WAL mode a
                            // transaction that read and then wrote can be
                            // refused at COMMIT with `database is locked` when
                            // another writer committed in between — SQLite
                            // answers that immediately rather than waiting on
                            // `busy_timeout`, because waiting could deadlock.
                            // Returning here (the previous behaviour) aborted a
                            // register that the very next attempt would have
                            // completed, which is what made #666 flake.
                            if let Err(e) = tx.commit().await {
                                if attempt < sql::CLAIM_ATTEMPTS {
                                    tracing::debug!(
                                        template = %id, attempt, error = %e,
                                        "template version commit lost a race; retrying"
                                    );
                                    continue;
                                }
                                return Err(backend(e));
                            }
                            // Bound the version history so a template
                            // re-registered on every deploy can't grow forever.
                            match self.template_versions(&id).await {
                                Ok(keep) => self.prune_after_register(&id, keep).await,
                                Err(e) => tracing::warn!(
                                    template = %id, error = %e,
                                    "listing template versions for pruning failed; pruning skipped"
                                ),
                            }
                            return Ok(record);
                        }
                        Err(e) if attempt < sql::CLAIM_ATTEMPTS => {
                            let _ = tx.rollback().await;
                            tracing::debug!(
                                template = %id, attempt, error = %e,
                                "template version insert lost a race; retrying with the next version"
                            );
                        }
                        Err(e) => {
                            let _ = tx.rollback().await;
                            return Err(backend(e));
                        }
                    }
                }
                Err(HistoryError::Backend(format!(
                    "could not assign a version for template '{id}' after {} attempts",
                    sql::CLAIM_ATTEMPTS
                )))
            }

            async fn template_get(
                &self,
                id: &str,
                version: Option<u32>,
            ) -> Result<
                Option<$crate::serve::history::templates::TemplateRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = match version {
                    Some(v) => sqlx::query(&self.stmts.template_select_version)
                        .bind(id)
                        .bind(v.to_string())
                        .fetch_optional(&self.pool)
                        .await,
                    None => sqlx::query(&self.stmts.template_select_latest)
                        .bind(id)
                        .fetch_optional(&self.pool)
                        .await,
                }
                .map_err(backend)?;
                let Some(row) = row else {
                    return Ok(None);
                };
                let body: String = row.try_get("body").map_err(backend)?;
                Ok(Some(sql::decode_json(&body, "pipeline template")?))
            }

            async fn template_list(
                &self,
            ) -> Result<
                Vec<$crate::serve::history::templates::TemplateSummary>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::{sql, templates};
                let backend = $crate::serve::history::sql::classify_backend_error;
                // Two steps, so the list reads one body per template and not
                // every retained version of each (#1190, SERVE-HIST-L6): the
                // ids and versions first (a version that does not parse fails
                // the read, #1126), then only the winning bodies.
                let mut all = Vec::new();
                for attempt in 0..2 {
                    let rows = sqlx::query("SELECT id, version FROM faucet_templates")
                        .fetch_all(&self.pool)
                        .await
                        .map_err(backend)?;
                    let mut best: std::collections::BTreeMap<String, (u32, String)> =
                        std::collections::BTreeMap::new();
                    for r in &rows {
                        let id: String = r.try_get("id").map_err(backend)?;
                        let text: String = r.try_get("version").map_err(backend)?;
                        let v = sql::require_stored_num::<u32>(
                            &text,
                            sql::StoredRow::Template,
                            "version",
                            &id,
                        )?;
                        match best.get(&id) {
                            Some((have, _)) if *have >= v => {}
                            _ => {
                                best.insert(id, (v, text));
                            }
                        }
                    }
                    let winners: Vec<(&String, &(u32, String))> = best.iter().collect();
                    all = Vec::with_capacity(winners.len());
                    for chunk in winners.chunks(100) {
                        let mut text = String::from("SELECT body FROM faucet_templates WHERE ");
                        let mut n = 0usize;
                        let groups: Vec<String> = chunk
                            .iter()
                            .map(|_| {
                                let g = format!(
                                    "(id = {} AND version = {})",
                                    sql::bind_mark(&self.pool, n + 1),
                                    sql::bind_mark(&self.pool, n + 2)
                                );
                                n += 2;
                                g
                            })
                            .collect();
                        text.push_str(&groups.join(" OR "));
                        let mut query = sqlx::query(&text);
                        for (id, (_, version)) in chunk {
                            query = query.bind(id.as_str()).bind(version.as_str());
                        }
                        for r in query.fetch_all(&self.pool).await.map_err(backend)? {
                            let body: String = r.try_get("body").map_err(backend)?;
                            all.push(sql::decode_json(&body, "pipeline template")?);
                        }
                    }
                    // A template pruned or deleted between the two reads: read
                    // the ids again once.
                    if all.len() == winners.len() || attempt == 1 {
                        break;
                    }
                }
                Ok(templates::latest_per_id(all))
            }

            async fn template_versions(
                &self,
                id: &str,
            ) -> Result<Vec<u32>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.template_versions)
                    .bind(id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for r in &rows {
                    let v: String = r.try_get("version").map_err(backend)?;
                    out.push($crate::serve::history::sql::require_stored_num(
                        &v,
                        $crate::serve::history::sql::StoredRow::Template,
                        "version",
                        id,
                    )?);
                }
                Ok(out)
            }

            async fn template_delete(
                &self,
                id: &str,
                version: Option<u32>,
            ) -> Result<usize, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                match version {
                    Some(v) => Ok(self
                        .delete_template_version(id, v, false)
                        .await?
                        .unwrap_or(0) as usize),
                    None => {
                        // One write transaction: an interrupted delete must not
                        // leave version bodies without their channels, launch
                        // log and deprecations (#1168 R235).
                        let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                        for stmt in [
                            &self.stmts.template_delete_tags_all,
                            &self.stmts.template_delete_launches_all,
                            &self.stmts.template_delete_deprecation,
                            &self.stmts.template_delete_version_deprecations_all,
                            &self.stmts.template_delete_tests_all,
                        ] {
                            sqlx::query(stmt)
                                .bind(id)
                                .execute(&mut *tx)
                                .await
                                .map_err(backend)?;
                        }
                        let deleted = sqlx::query(&self.stmts.template_delete_all)
                            .bind(id)
                            .execute(&mut *tx)
                            .await
                            .map_err(backend)?;
                        tx.commit().await.map_err(backend)?;
                        Ok(deleted.rows_affected() as usize)
                    }
                }
            }

            async fn template_prune_version(
                &self,
                id: &str,
                version: u32,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                Ok(self
                    .delete_template_version(id, version, true)
                    .await?
                    .is_some_and(|removed| removed > 0))
            }

            async fn template_set_tag(
                &self,
                id: &str,
                tag: &str,
                version: u32,
                evidence: Option<&$crate::serve::history::templates::EvidenceClaim>,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut tx = self.pool.begin().await.map_err(backend)?;
                let v = version.to_string();
                let locked = sqlx::query(&self.stmts.template_lock_version)
                    .bind(id)
                    .bind(&v)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                if locked.rows_affected() == 0 {
                    return Err($crate::serve::history::HistoryError::VersionNotFound {
                        id: id.to_string(),
                        version,
                    });
                }
                if let Some(claim) = evidence {
                    let rows = sqlx::query(&self.stmts.template_select_tests_version)
                        .bind(id)
                        .bind(&v)
                        .bind($crate::serve::history::templates::RESULTS_RETAIN as i64)
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(backend)?;
                    let bodies = rows
                            .iter()
                            .map(|r| sqlx::Row::try_get::<String, _>(r, "body"))
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(backend)?;
                        claim.check(&sql::decode_test_bodies(&bodies)?)?;
                }
                sqlx::query(&self.stmts.template_upsert_tag)
                    .bind(id)
                    .bind(tag)
                    .bind(&v)
                    .bind(sql::fmt_ts(chrono::Utc::now()))
                    .bind(evidence.map(|c| c.result_id.clone()))
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                tx.commit().await.map_err(backend)?;
                Ok(())
            }

            async fn template_tag_records(
                &self,
                id: &str,
            ) -> Result<
                Vec<$crate::serve::history::templates::TagRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.template_select_tag_records)
                    .bind(id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for r in &rows {
                    let tag: String = r.try_get("tag").map_err(backend)?;
                    let version: String = r.try_get("version").map_err(backend)?;
                    let evidence: Option<String> = r.try_get("evidence").map_err(backend)?;
                    let version = $crate::serve::history::sql::require_stored_num(
                        &version,
                        $crate::serve::history::sql::StoredRow::Template,
                        "tag_version",
                        &format!("{id}:{tag}"),
                    )?;
                    out.push($crate::serve::history::templates::TagRecord {
                        tag,
                        version,
                        evidence,
                    });
                }
                Ok(out)
            }

            async fn meta_get(
                &self,
                key: &str,
            ) -> Result<Option<String>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let row = sqlx::query(&self.stmts.meta_select)
                    .bind(key)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
                row.map(|r| r.try_get::<String, _>("value"))
                    .transpose()
                    .map_err(backend)
            }

            async fn meta_compare_and_set(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &str,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let now = sql::fmt_ts(chrono::Utc::now());
                let done = match expected {
                    None => sqlx::query(&self.stmts.meta_insert_new)
                        .bind(key)
                        .bind(value)
                        .bind(now)
                        .execute(&self.pool)
                        .await,
                    Some(old) => sqlx::query(&self.stmts.meta_replace)
                        .bind(value)
                        .bind(now)
                        .bind(key)
                        .bind(old)
                        .execute(&self.pool)
                        .await,
                }
                .map_err(backend)?;
                Ok(done.rows_affected() == 1)
            }

            async fn meta_list(
                &self,
                prefix: &str,
            ) -> Result<Vec<(String, chrono::DateTime<chrono::Utc>)>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = sql::classify_backend_error;
                let mut pattern = String::with_capacity(prefix.len() + 1);
                for c in prefix.chars() {
                    if matches!(c, '%' | '_' | '\\') {
                        pattern.push('\\');
                    }
                    pattern.push(c);
                }
                pattern.push('%');
                let rows = sqlx::query(&self.stmts.meta_list)
                    .bind(pattern)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let key: String = row.try_get("key").map_err(backend)?;
                    let at: String = row.try_get("updated_at").map_err(backend)?;
                    out.push((key, sql::parse_ts(&at)));
                }
                Ok(out)
            }

            async fn meta_delete(
                &self,
                key: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.meta_delete)
                    .bind(key)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn meta_put(
                &self,
                key: &str,
                value: &str,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                sqlx::query(&self.stmts.meta_upsert)
                    .bind(key)
                    .bind(value)
                    .bind(sql::fmt_ts(chrono::Utc::now()))
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn template_tags(
                &self,
                id: &str,
            ) -> Result<
                std::collections::BTreeMap<String, u32>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.template_select_tags)
                    .bind(id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = std::collections::BTreeMap::new();
                for r in &rows {
                    let tag: String = r.try_get("tag").map_err(backend)?;
                    let version: String = r.try_get("version").map_err(backend)?;
                    let n = $crate::serve::history::sql::require_stored_num(
                        &version,
                        $crate::serve::history::sql::StoredRow::Template,
                        "tag_version",
                        &format!("{id}:{tag}"),
                    )?;
                    out.insert(tag, n);
                }
                Ok(out)
            }

            async fn template_delete_tag(
                &self,
                id: &str,
                tag: &str,
            ) -> Result<bool, $crate::serve::history::HistoryError> {
                let backend = $crate::serve::history::sql::classify_backend_error;
                let result = sqlx::query(&self.stmts.template_delete_tag)
                    .bind(id)
                    .bind(tag)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(result.rows_affected() > 0)
            }

            async fn template_launch_expecting(
                &self,
                id: &str,
                version: u32,
                launched_by: Option<&str>,
                evidence: Option<&$crate::serve::history::templates::EvidenceClaim>,
                expect_stable: Option<Option<u32>>,
            ) -> Result<Option<u32>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                use $crate::serve::history::HistoryError;
                use $crate::serve::history::{sql, templates};
                let backend = $crate::serve::history::sql::classify_backend_error;

                // Re-launching what is already stable is a no-op: appending would
                // make `previous` a duplicate of `stable` and destroy the rollback
                // target.
                let existing = self.template_launches(id).await?;
                if templates::stable_version(&existing) == Some(version) {
                    return Ok(None);
                }
                // Read-max-then-insert with a bounded PK-conflict retry, exactly
                // like version assignment: two concurrent launches must produce
                // two distinct entries, never a lost write.
                for attempt in 1..=sql::CLAIM_ATTEMPTS {
                    sql::retry_backoff(attempt).await;
                    let mut tx = match self.pool.begin().await {
                        Ok(tx) => tx,
                        Err(e) if attempt < sql::CLAIM_ATTEMPTS => {
                            tracing::debug!(template = %id, attempt, error = %e, "launch: begin failed; retrying");
                            continue;
                        }
                        Err(e) => return Err(backend(e)),
                    };
                    // The version's row lock serializes this move with a new
                    // test result for the same version (#856).
                    match sqlx::query(&self.stmts.template_lock_version)
                        .bind(id)
                        .bind(version.to_string())
                        .execute(&mut *tx)
                        .await
                    {
                        Ok(r) if r.rows_affected() == 0 => {
                            return Err(HistoryError::VersionNotFound {
                                id: id.to_string(),
                                version,
                            });
                        }
                        Ok(_) => {}
                        Err(_) if attempt < sql::CLAIM_ATTEMPTS => continue,
                        Err(e) => return Err(backend(e)),
                    }
                    // Re-check under the lock: a concurrent launch of the same
                    // version may have committed since the read above.
                    let newest: Option<String> = match sqlx::query(&self.stmts.template_select_launches)
                        .bind(id)
                        .fetch_optional(&mut *tx)
                        .await
                    {
                        Ok(row) => row
                            .map(|r| r.try_get::<String, _>("version"))
                            .transpose()
                            .map_err(backend)?,
                        Err(_) if attempt < sql::CLAIM_ATTEMPTS => continue,
                        Err(e) => return Err(backend(e)),
                    };
                    let found: Option<u32> = newest
                        .as_deref()
                        .map(|raw| {
                            sql::require_stored_num(
                                raw,
                                sql::StoredRow::TemplateLaunch,
                                "version",
                                id,
                            )
                        })
                        .transpose()?;
                    if found == Some(version) {
                        return Ok(None);
                    }
                    if let Some(expected) = expect_stable {
                        if found != expected {
                            return Err(HistoryError::LaunchRaced {
                                id: id.to_string(),
                                expected,
                                found,
                            });
                        }
                    }
                    if let Some(claim) = evidence {
                        let rows = sqlx::query(&self.stmts.template_select_tests_version)
                            .bind(id)
                            .bind(version.to_string())
                            .bind(templates::RESULTS_RETAIN as i64)
                            .fetch_all(&mut *tx)
                            .await
                            .map_err(backend)?;
                        let bodies = rows
                            .iter()
                            .map(|r| sqlx::Row::try_get::<String, _>(r, "body"))
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(backend)?;
                        claim.check(&sql::decode_test_bodies(&bodies)?)?;
                    }
                    // As in `template_register`: a contended *read* is transient,
                    // so let the loop retry instead of failing the launch.
                    let row = match sqlx::query(&self.stmts.template_max_launch_seq)
                        .bind(id)
                        .fetch_one(&mut *tx)
                        .await
                    {
                        Ok(row) => row,
                        Err(e) if attempt < sql::CLAIM_ATTEMPTS => {
                            tracing::debug!(
                                template = %id, attempt, error = %e,
                                "launch-log seq read lost a race; retrying"
                            );
                            continue;
                        }
                        Err(e) => return Err(backend(e)),
                    };
                    let max: i64 = row.try_get("v").map_err(backend)?;
                    let seq = (max as u32).saturating_add(1);
                    let insert = sqlx::query(&self.stmts.template_insert_launch)
                        .bind(id)
                        .bind(seq.to_string())
                        .bind(version.to_string())
                        .bind(sql::fmt_ts(chrono::Utc::now()))
                        .bind(launched_by)
                        .bind(evidence.map(|c| c.result_id.clone()))
                        .execute(&mut *tx)
                        .await;
                    let insert = match insert {
                        Ok(_) => tx.commit().await,
                        Err(e) => Err(e),
                    };
                    match insert {
                        Ok(_) => return Ok(Some(seq)),
                        Err(e) if attempt < sql::CLAIM_ATTEMPTS => {
                            tracing::debug!(
                                template = %id, attempt, error = %e,
                                "launch-log insert lost a race; retrying with the next seq"
                            );
                        }
                        Err(e) => return Err(backend(e)),
                    }
                }
                Err(HistoryError::Backend(format!(
                    "could not append a launch for template '{id}' after {} attempts",
                    sql::CLAIM_ATTEMPTS
                )))
            }

            async fn template_launches(
                &self,
                id: &str,
            ) -> Result<
                Vec<$crate::serve::history::templates::LaunchRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::{sql, templates};
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.template_select_launches)
                    .bind(id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for r in &rows {
                    let seq: String = r.try_get("seq").map_err(backend)?;
                    let version: String = r.try_get("version").map_err(backend)?;
                    let launched_at: String = r.try_get("launched_at").map_err(backend)?;
                    let launched_by: Option<String> = r.try_get("launched_by").map_err(backend)?;
                    let evidence: Option<String> = r.try_get("evidence").map_err(backend)?;
                    let seq: u32 =
                        sql::require_stored_num(&seq, sql::StoredRow::TemplateLaunch, "seq", id)?;
                    let version: u32 = sql::require_stored_num(
                        &version,
                        sql::StoredRow::TemplateLaunch,
                        "version",
                        &format!("{id}#{seq}"),
                    )?;
                    out.push(templates::LaunchRecord {
                        seq,
                        version,
                        launched_at: sql::parse_stored_ts(
                            &launched_at,
                            sql::StoredTs::TemplateLaunch,
                            &format!("{id}#{seq}"),
                        ),
                        launched_by,
                        evidence,
                    });
                }
                Ok(out)
            }

            async fn template_set_deprecation(
                &self,
                id: &str,
                record: Option<&$crate::serve::history::templates::DeprecationRecord>,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                match record {
                    Some(r) => {
                        sqlx::query(&self.stmts.template_upsert_deprecation)
                            .bind(id)
                            .bind(sql::fmt_ts(r.deprecated_at))
                            .bind(r.deprecated_by.as_deref())
                            .bind(r.reason.as_deref())
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?;
                    }
                    None => {
                        sqlx::query(&self.stmts.template_delete_deprecation)
                            .bind(id)
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?;
                    }
                }
                Ok(())
            }

            async fn template_record_test(
                &self,
                result: &$crate::serve::history::templates::TemplateTestResult,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::{sql, templates};
                let backend = $crate::serve::history::sql::classify_backend_error;
                let version = result.version.to_string();
                let mut tx = self.pool.begin().await.map_err(backend)?;
                let locked = sqlx::query(&self.stmts.template_lock_version)
                    .bind(&result.id)
                    .bind(&version)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                if locked.rows_affected() != 1 {
                    return Err($crate::serve::history::HistoryError::Backend(format!(
                        "template '{}' v{} no longer exists; its test result was not recorded",
                        result.id, result.version
                    )));
                }
                sqlx::query(&self.stmts.template_insert_test)
                    .bind(&result.result_id)
                    .bind(&result.id)
                    .bind(&version)
                    .bind(sql::fmt_ts(result.recorded_at))
                    .bind(sql::encode_json(result, "template test result")?)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                tx.commit().await.map_err(backend)?;
                sqlx::query(&self.stmts.template_prune_tests)
                    .bind(&result.id)
                    .bind(&version)
                    .bind(&result.id)
                    .bind(&version)
                    .bind(templates::RESULTS_RETAIN as i64)
                    .execute(&self.pool)
                    .await
                    .map_err(backend)?;
                Ok(())
            }

            async fn template_records(
                &self,
                id: &str,
            ) -> Result<
                Vec<$crate::serve::history::templates::TemplateRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.template_select_id_all)
                    .bind(id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out: Vec<$crate::serve::history::templates::TemplateRecord> =
                    Vec::with_capacity(rows.len());
                for r in &rows {
                    let body: String = r.try_get("body").map_err(backend)?;
                    out.push(sql::decode_json(&body, "pipeline template")?);
                }
                out.sort_by_key(|r| std::cmp::Reverse(r.version));
                Ok(out)
            }

            async fn template_test_results_lenient(
                &self,
                id: &str,
            ) -> Result<
                (
                    Vec<$crate::serve::history::templates::TemplateTestResult>,
                    std::collections::BTreeSet<u32>,
                ),
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.template_select_tests_all)
                    .bind(id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                let mut broken = std::collections::BTreeSet::new();
                for r in &rows {
                    let raw: String = r.try_get("version").map_err(backend)?;
                    let body: String = r.try_get("body").map_err(backend)?;
                    let Ok(version) = sql::test_result_version(&raw, id) else {
                        continue;
                    };
                    match sql::decode_json::<$crate::serve::history::templates::TemplateTestResult>(
                        &body, "template test result",
                    ) {
                        Ok(result) if result.version == version => out.push(result),
                        _ => {
                            broken.insert(version);
                        }
                    }
                }
                Ok((out, broken))
            }

            async fn template_test_results(
                &self,
                id: &str,
                version: Option<u32>,
                limit: usize,
            ) -> Result<
                Vec<$crate::serve::history::templates::TemplateTestResult>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let limit = i64::try_from(limit).unwrap_or(i64::MAX);
                let rows = match version {
                    Some(v) => sqlx::query(&self.stmts.template_select_tests_version)
                        .bind(id)
                        .bind(v.to_string())
                        .bind(limit)
                        .fetch_all(&self.pool)
                        .await,
                    None => sqlx::query(&self.stmts.template_select_tests)
                        .bind(id)
                        .bind(limit)
                        .fetch_all(&self.pool)
                        .await,
                }
                .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for r in &rows {
                    let raw: String = r.try_get("version").map_err(backend)?;
                    let body: String = r.try_get("body").map_err(backend)?;
                    let version = sql::test_result_version(&raw, id)?;
                    let result = sql::decode_json::<$crate::serve::history::templates::TemplateTestResult>(
                        &body, "template test result",
                    )?;
                    if result.version != version {
                        return Err($crate::serve::history::HistoryError::BackendClassified {
                            message: format!("template {id} test result version differs from its row"),
                            transience: $crate::serve::history::Transience::Permanent,
                        });
                    }
                    out.push(result);
                }
                Ok(out)
            }

            async fn template_set_version_deprecation(
                &self,
                id: &str,
                version: u32,
                record: Option<&$crate::serve::history::templates::DeprecationRecord>,
            ) -> Result<(), $crate::serve::history::HistoryError> {
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                match record {
                    Some(r) => {
                        sqlx::query(&self.stmts.template_upsert_version_deprecation)
                            .bind(id)
                            .bind(version.to_string())
                            .bind(sql::fmt_ts(r.deprecated_at))
                            .bind(r.deprecated_by.as_deref())
                            .bind(r.reason.as_deref())
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?;
                    }
                    None => {
                        sqlx::query(&self.stmts.template_delete_version_deprecation)
                            .bind(id)
                            .bind(version.to_string())
                            .execute(&self.pool)
                            .await
                            .map_err(backend)?;
                    }
                }
                Ok(())
            }

            async fn template_version_deprecations(
                &self,
                id: &str,
            ) -> Result<
                Vec<$crate::serve::history::templates::VersionDeprecation>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::{sql, templates};
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.template_select_version_deprecations)
                    .bind(id)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let version: String = row.try_get("version").map_err(backend)?;
                    let version: u32 = sql::require_stored_num(
                        &version,
                        sql::StoredRow::TemplateVersionDeprecation,
                        "version",
                        id,
                    )?;
                    let at: String = row.try_get("deprecated_at").map_err(backend)?;
                    out.push(templates::VersionDeprecation {
                        version,
                        record: templates::DeprecationRecord {
                            deprecated_at: sql::parse_stored_ts(
                                &at,
                                sql::StoredTs::TemplateVersionDeprecation,
                                &format!("{id}@{version}"),
                            ),
                            deprecated_by: row.try_get("deprecated_by").map_err(backend)?,
                            reason: row.try_get("reason").map_err(backend)?,
                        },
                    });
                }
                Ok(out)
            }

            async fn template_deprecation(
                &self,
                id: &str,
            ) -> Result<
                Option<$crate::serve::history::templates::DeprecationRecord>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::{sql, templates};
                let backend = $crate::serve::history::sql::classify_backend_error;
                let Some(row) = sqlx::query(&self.stmts.template_select_deprecation)
                    .bind(id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                else {
                    return Ok(None);
                };
                let at: String = row.try_get("deprecated_at").map_err(backend)?;
                Ok(Some(templates::DeprecationRecord {
                    deprecated_at: sql::parse_stored_ts(&at, sql::StoredTs::TemplateDeprecation, id),
                    deprecated_by: row.try_get("deprecated_by").map_err(backend)?,
                    reason: row.try_get("reason").map_err(backend)?,
                }))
            }

            fn pool_saturated(&self) -> bool {
                $crate::serve::history::sql::saturated(
                    self.pool.size(),
                    self.pool.num_idle(),
                    self.pool.options().get_max_connections(),
                )
            }

            fn degraded(&self) -> bool {
                // A live SQL backend is never self-degraded; the FallbackHistory
                // wrapper owns degradation when the backend becomes unreachable.
                false
            }
        }

        impl $name {
            /// Delete one template version with its channels, launch entries,
            /// version deprecation and test results, in one write transaction
            /// behind the version's row lock, so a launch or channel move
            /// cannot land between the cascade and the version delete and
            /// leave a pointer at a version that no longer exists. With
            /// `keep_labelled`, a version a channel, the launched version or
            /// the rollback target names is kept instead (`None`): the check
            /// runs under the same lock, after any promotion that committed
            /// first (#1168 R234).
            async fn delete_template_version(
                &self,
                id: &str,
                v: u32,
                keep_labelled: bool,
            ) -> Result<Option<u64>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut tx = self.pool.begin_with($begin_write).await.map_err(backend)?;
                let vs = v.to_string();
                sqlx::query(&self.stmts.template_lock_version)
                    .bind(id)
                    .bind(&vs)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                if keep_labelled {
                    // An unreadable stored number names no version we can
                    // prove free, so it keeps the version too.
                    let names = |raw: &str| raw.parse::<u32>().map_or(true, |n| n == v);
                    let tags = sqlx::query(&self.stmts.template_select_tag_records)
                        .bind(id)
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(backend)?;
                    for r in &tags {
                        let pointed: String = r.try_get("version").map_err(backend)?;
                        if names(&pointed) {
                            tx.rollback().await.map_err(backend)?;
                            return Ok(None);
                        }
                    }
                    let rows = sqlx::query(&self.stmts.template_select_launches)
                        .bind(id)
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(backend)?;
                    let mut launched = Vec::with_capacity(rows.len());
                    for r in &rows {
                        let raw: String = r.try_get("version").map_err(backend)?;
                        match raw.parse::<u32>() {
                            Ok(n) => launched.push(n),
                            Err(_) => {
                                tx.rollback().await.map_err(backend)?;
                                return Ok(None);
                            }
                        }
                    }
                    let stable = launched.first().copied();
                    let previous = stable.and_then(|s| launched.iter().copied().find(|n| *n != s));
                    if stable == Some(v) || previous == Some(v) {
                        tx.rollback().await.map_err(backend)?;
                        return Ok(None);
                    }
                }
                for stmt in [
                    &self.stmts.template_delete_tags_for_version,
                    &self.stmts.template_delete_launches_for_version,
                    &self.stmts.template_delete_version_deprecation,
                    &self.stmts.template_delete_tests_version,
                ] {
                    sqlx::query(stmt)
                        .bind(id)
                        .bind(&vs)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                let deleted = sqlx::query(&self.stmts.template_delete_version)
                    .bind(id)
                    .bind(&vs)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                // The last version: the template-level deprecation goes too,
                // as a whole-template delete would remove it.
                let remaining = sqlx::query(&self.stmts.template_versions)
                    .bind(id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(backend)?;
                if remaining.is_empty() {
                    sqlx::query(&self.stmts.template_delete_deprecation)
                        .bind(id)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                tx.commit().await.map_err(backend)?;
                Ok(Some(deleted.rows_affected()))
            }

            /// The lineage walk; `slim` reads the edges without their writers'
            /// facets (the external view).
            async fn catalog_lineage_walk(
                &self,
                root: Option<&str>,
                depth: u32,
                slim: bool,
            ) -> Result<
                $crate::serve::history::catalog::LineageReport,
                $crate::serve::history::HistoryError,
            > {
                use $crate::serve::history::catalog;
                let Some(root) = root else {
                    // The whole graph: an unreadable edge is left out and
                    // counted, as in a rooted read (#1168, R412).
                    let rows = self.catalog_select_all_edges(slim).await?;
                    let mut edges = Vec::with_capacity(rows.len());
                    let mut skipped = 0usize;
                    for body in &rows {
                        match $crate::serve::history::sql::decode_json(body, "catalog edge") {
                            Ok(e) => edges.push(e),
                            Err(e) => {
                                skipped += 1;
                                $crate::serve::metrics::record_unparseable_values(
                                    "catalog_edges",
                                    "body",
                                    1,
                                );
                                tracing::warn!(error = %e, "run history: an unreadable lineage edge was left out");
                            }
                        }
                    }
                    return Ok(catalog::LineageReport { edges, skipped });
                };
                // Walk outward from the root over only the edges that touch
                // the frontier, decoding only those rows (#1168, R412).
                let mut frontier = vec![root.to_string()];
                let mut reached: std::collections::HashSet<String> =
                    std::collections::HashSet::from([root.to_string()]);
                let mut kept: std::collections::BTreeMap<
                    (String, String),
                    catalog::CatalogLineageEdge,
                > = std::collections::BTreeMap::new();
                // Each unreadable edge counts once, however many hops reach it.
                let mut skipped_keys = std::collections::BTreeSet::new();
                for _ in 0..depth.max(1) {
                    let mut next = Vec::new();
                    let (found, bad) = self.catalog_edges_touching_as(&frontier, slim).await?;
                    skipped_keys.extend(bad);
                    for e in found {
                        for end in [&e.src_id, &e.dst_id] {
                            if reached.insert(end.clone()) {
                                next.push(end.clone());
                            }
                        }
                        kept.entry((e.src_id.clone(), e.dst_id.clone())).or_insert(e);
                    }
                    if next.is_empty() {
                        break;
                    }
                    frontier = next;
                }
                let mut edges: Vec<_> = kept.into_values().collect();
                edges.sort_by(|a, b| {
                    b.last_seen
                        .cmp(&a.last_seen)
                        .then_with(|| a.src_id.cmp(&b.src_id))
                        .then_with(|| a.dst_id.cmp(&b.dst_id))
                });
                Ok(catalog::LineageReport {
                    edges,
                    skipped: skipped_keys.len(),
                })
            }

            /// Every row of the whole edge graph, newest first; `slim` reads
            /// the bodies without writer facets and falls back to the plain
            /// statement when a body is not valid JSON (each row is then
            /// judged on its own by the caller).
            async fn catalog_select_all_edges(
                &self,
                slim: bool,
            ) -> Result<Vec<String>, $crate::serve::history::HistoryError> {
                use sqlx::Row as _;
                let backend = $crate::serve::history::sql::classify_backend_error;
                if slim {
                    let query = format!(
                        "SELECT {} AS body FROM faucet_catalog_edges \
                         ORDER BY last_seen DESC, src_id, dst_id",
                        $crate::serve::history::sql::slim_edge_body(&self.pool)
                    );
                    if let Ok(rows) = sqlx::query(&query).fetch_all(&self.pool).await {
                        return rows
                            .iter()
                            .map(|r| r.try_get("body").map_err(backend))
                            .collect();
                    }
                }
                let rows = sqlx::query(&self.stmts.catalog_select_edges)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                rows.iter()
                    .map(|r| r.try_get("body").map_err(backend))
                    .collect()
            }

            /// Every edge with one end in `ids`, newest activity first. Only the
            /// matching rows are read and decoded; one that does not decode is
            /// skipped, logged and counted, never failing the read (#1168, R412).
            async fn catalog_edges_touching(
                &self,
                ids: &[String],
            ) -> Result<
                (
                    Vec<$crate::serve::history::catalog::CatalogLineageEdge>,
                    std::collections::BTreeSet<(String, String)>,
                ),
                $crate::serve::history::HistoryError,
            > {
                self.catalog_edges_touching_as(ids, false).await
            }

            async fn catalog_edges_touching_as(
                &self,
                ids: &[String],
                slim: bool,
            ) -> Result<
                (
                    Vec<$crate::serve::history::catalog::CatalogLineageEdge>,
                    std::collections::BTreeSet<(String, String)>,
                ),
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let mut skipped = std::collections::BTreeSet::new();
                let mut seen = std::collections::HashSet::new();
                let mut edges: Vec<$crate::serve::history::catalog::CatalogLineageEdge> =
                    Vec::new();
                for chunk in ids.chunks(sql::EDGE_CHUNK) {
                    let n = chunk.len();
                    let select = |body: &str| {
                        format!(
                            "SELECT src_id, dst_id, {body} AS body FROM faucet_catalog_edges \
                             WHERE src_id IN ({}) OR dst_id IN ({}) \
                             ORDER BY last_seen DESC, src_id, dst_id",
                            sql::in_list(&self.pool, 1, n),
                            sql::in_list(&self.pool, n + 1, n),
                        )
                    };
                    let run = |query: String| async move {
                        let mut q = sqlx::query(&query);
                        for id in chunk.iter().chain(chunk.iter()) {
                            q = q.bind(id);
                        }
                        q.fetch_all(&self.pool).await
                    };
                    let fetched = if slim {
                        match run(select(sql::slim_edge_body(&self.pool))).await {
                            Ok(rows) => rows,
                            // A body that is not valid JSON fails the slim
                            // statement: read the plain one, row by row.
                            Err(_) => run(select("body")).await.map_err(backend)?,
                        }
                    } else {
                        run(select("body")).await.map_err(backend)?
                    };
                    for r in fetched {
                        let src: String = r.try_get("src_id").map_err(backend)?;
                        let dst: String = r.try_get("dst_id").map_err(backend)?;
                        if !seen.insert((src.clone(), dst.clone())) {
                            continue;
                        }
                        let body: String = r.try_get("body").map_err(backend)?;
                        match sql::decode_json(&body, "catalog edge") {
                            Ok(edge) => edges.push(edge),
                            Err(e) => {
                                skipped.insert((src.clone(), dst.clone()));
                                $crate::serve::metrics::record_unparseable_values(
                                    "catalog_edges",
                                    "body",
                                    1,
                                );
                                tracing::warn!(
                                    src,
                                    dst,
                                    error = %e,
                                    "run history: a lineage edge next to the requested dataset \
                                     is unreadable and was left out"
                                );
                            }
                        }
                    }
                }
                edges.sort_by(|a, b| {
                    b.last_seen
                        .cmp(&a.last_seen)
                        .then_with(|| a.src_id.cmp(&b.src_id))
                        .then_with(|| a.dst_id.cmp(&b.dst_id))
                });
                Ok((edges, skipped))
            }

            /// Every catalog lineage edge, newest activity first (#279).
            async fn catalog_all_edges(
                &self,
            ) -> Result<
                Vec<$crate::serve::history::catalog::CatalogLineageEdge>,
                $crate::serve::history::HistoryError,
            > {
                use sqlx::Row as _;
                use $crate::serve::history::sql;
                let backend = $crate::serve::history::sql::classify_backend_error;
                let rows = sqlx::query(&self.stmts.catalog_select_edges)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(backend)?;
                let mut edges = Vec::with_capacity(rows.len());
                for r in &rows {
                    let body: String = r.try_get("body").map_err(backend)?;
                    edges.push(sql::decode_json(&body, "catalog edge")?);
                }
                Ok(edges)
            }
        }
    };
}

pub(crate) use impl_sql_history;

#[cfg(test)]
mod tests {
    #[test]
    fn claim_scan_keeps_the_latest_sixteen_pool_filters() {
        let mut scan = super::ClaimScan::default();
        for index in 0..17 {
            scan.advance(format!(",pool-{index},"), index);
        }
        assert_eq!(scan.start(",pool-0,"), None);
        assert_eq!(scan.start(",pool-1,"), Some(1));
        assert_eq!(scan.start(",pool-16,"), Some(16));
        assert_eq!(scan.start(",pool-16,"), None);
    }

    /// #1112: a damaged log-shipping timestamp reads as absent, except
    /// `failing_since`, which reads as the epoch so the failure notification
    /// is still raised; each damaged field is counted.
    #[test]
    fn damaged_log_ship_timestamps_read_as_absent_or_the_epoch() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        let columns = |bad: &str| super::LogShipColumns {
            run_id: format!("run-{bad}"),
            total_seq: super::pad_seq(9),
            delivered_seq: Some(super::pad_seq(4)),
            delivered_at: Some(bad.to_string()),
            dropped: None,
            last_error: Some("collector down".into()),
            last_attempt_at: Some(bad.to_string()),
            failing_since: Some(bad.to_string()),
            owner: Some("inst".into()),
            lease_expires_at: Some(bad.to_string()),
            notified: None,
        };
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let row = metrics::with_local_recorder(&recorder, || {
            super::decode_log_ship(columns("not-a-time"))
        });
        assert_eq!(
            row.delivered_at, None,
            "no retention purge on a damaged time"
        );
        assert_eq!(row.last_attempt_at, None);
        assert_eq!(row.lease_expires_at, None);
        assert_eq!(row.failing_since, Some(chrono::DateTime::UNIX_EPOCH));
        assert_eq!(row.delivered_seq, Some(4));
        let counted: u64 = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| {
                key.key().name() == "faucet_serve_history_unparseable_timestamps_total"
                    && key.key().labels().any(|l| l.value() == "log_ship")
            })
            .map(|(.., v)| match v {
                DebugValue::Counter(n) => n,
                other => panic!("{other:?}"),
            })
            .sum();
        assert_eq!(counted, 4);

        let good = super::fmt_ts(chrono::Utc::now());
        let row = super::decode_log_ship(columns(&good));
        assert!(row.delivered_at.is_some() && row.lease_expires_at.is_some());
        assert_eq!(row.failing_since.map(super::fmt_ts), Some(good));
    }

    #[test]
    fn the_orphan_sweeps_follow_removals_or_the_cadence() {
        use std::sync::atomic::AtomicI64;
        let last = AtomicI64::new(0);
        let every = 1_000;
        assert!(
            super::orphan_sweep_due_with(&last, false, 5_000, every),
            "first, after the cadence"
        );
        assert!(!super::orphan_sweep_due_with(&last, false, 5_500, every));
        assert!(
            super::orphan_sweep_due_with(&last, true, 5_600, every),
            "a purge that removed rows always sweeps"
        );
        assert!(
            !super::orphan_sweep_due_with(&last, false, 6_000, every),
            "and restarts the cadence"
        );
        assert!(super::orphan_sweep_due_with(&last, false, 6_700, every));
    }

    /// #1190 SERVE-HIST-L5: only the present filters appear, in bind order.
    #[test]
    fn the_audit_listing_carries_only_the_filters_it_has() {
        use crate::serve::history::AuditFilter;
        let none = AuditFilter {
            limit: 7,
            ..Default::default()
        };
        let (text, binds) = super::audit_query(super::Dialect::Sqlite, &none);
        assert!(
            !text.contains("WHERE") && text.ends_with("LIMIT 7"),
            "{text}"
        );
        assert!(binds.is_empty());
        let filter = AuditFilter {
            principal: Some("alice".into()),
            tenant: Some("acme".into()),
            result: Some("ok".into()),
            before: Some("id9".into()),
            limit: 0,
            ..Default::default()
        };
        let (text, binds) = super::audit_query(super::Dialect::Postgres, &filter);
        assert!(text.contains("principal = $1"), "{text}");
        assert!(
            text.contains("tenant = $2") && text.contains("result = $3"),
            "{text}"
        );
        assert!(
            text.contains("id = $4") && text.contains("id = $5") && text.contains("a.id < $6"),
            "{text}"
        );
        assert!(
            text.ends_with("LIMIT 1"),
            "a zero limit reads as one: {text}"
        );
        assert_eq!(binds, vec!["alice", "acme", "ok", "id9", "id9", "id9"]);
        let (text, _) = super::audit_query(super::Dialect::Sqlite, &filter);
        assert!(
            text.contains("principal = ?") && !text.contains('$'),
            "{text}"
        );
    }

    #[test]
    fn a_catalog_search_is_pushed_into_sql_and_escaped() {
        assert_eq!(super::like_contains("Ab_%\\c"), "%ab\\_\\%\\\\c%");
        let stmts = super::Stmts::new(super::Dialect::Sqlite);
        let filter = crate::serve::history::catalog::CatalogListFilter {
            kind: Some("csv".into()),
            q: Some("s3://B_".into()),
            limit: 10,
            ..Default::default()
        };
        let (text, binds) = stmts.catalog_dataset_query(&filter);
        assert!(
            text.contains("kind=?") && text.contains("lower(uri) LIKE ? ESCAPE"),
            "{text}"
        );
        assert!(
            text.ends_with("LIMIT 11"),
            "a search is a bounded page too: {text}"
        );
        assert_eq!(binds, vec!["csv".to_string(), "%s3://b\\_%".to_string()]);
        let (count, count_binds) = stmts.catalog_count_query(&filter);
        assert!(count.contains("kind=? AND lower(uri) LIKE ?"), "{count}");
        assert_eq!(count_binds, binds);
    }

    #[test]
    fn concurrent_index_builds_wait_longer_than_the_migration_lock_timeout() {
        assert!(super::CONCURRENT_INDEX_LOCK_TIMEOUT_MS > super::migration_lock_timeout_ms() * 10);
    }

    /// PR #1194 round 2 (R2C4): the connection a concurrent index build used
    /// goes back on the migration's short `lock_timeout`, not the long one.
    #[test]
    fn a_migration_connection_is_restored_to_the_short_lock_timeout() {
        let short = super::restore_lock_timeout_sql();
        let long = super::set_lock_timeout_sql(super::CONCURRENT_INDEX_LOCK_TIMEOUT_MS);
        assert_ne!(short, long);
        assert_eq!(
            short,
            format!(
                "SET lock_timeout = '{}ms'",
                super::migration_lock_timeout_ms()
            )
        );
    }

    #[test]
    fn indexes_build_concurrently_on_postgres_only() {
        let pg = super::post_migration_statements(super::Dialect::Postgres);
        let lite = super::post_migration_statements(super::Dialect::Sqlite);
        assert_eq!(pg.len(), lite.len());
        assert!(
            pg.iter()
                .all(|s| s.starts_with("CREATE INDEX CONCURRENTLY IF NOT EXISTS "))
        );
        assert!(
            lite.iter()
                .all(|s| s.starts_with("CREATE INDEX IF NOT EXISTS "))
        );
        let names: Vec<_> = pg
            .iter()
            .filter_map(|s| super::created_index_name(s))
            .collect();
        assert!(names.contains(&"faucet_serve_audit_principal_idx"));
        assert!(names.contains(&"faucet_serve_runs_terminal_finished_idx"));
        assert!(names.contains(&"faucet_serve_dataset_events_finished_idx"));
        assert!(names.contains(&"faucet_serve_completion_callbacks_claim_idx"));
        assert_eq!(names.len(), pg.len());
    }

    #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
    struct Swap {
        name: String,
        #[serde(default)]
        id: String,
    }

    #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
    struct Skipped {
        name: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        paused: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        tags: Vec<String>,
        #[serde(default, alias = "old_note", skip_serializing_if = "String::is_empty")]
        note: String,
    }

    /// PR #1194 review: a row an older release stored with keys the serializer
    /// now omits (defaults) or spells differently (aliases) is no conflict; a
    /// key no decoder reads still is one.
    #[test]
    fn stored_matches_accepts_omitted_defaults_and_aliases() {
        let expected = Skipped {
            name: "a".into(),
            paused: false,
            tags: vec![],
            note: "n".into(),
        };
        let stored = r#"{"name":"a","paused":false,"tags":[],"old_note":"n"}"#;
        assert!(super::stored_matches(stored, &expected, "t").unwrap());
        let newer = r#"{"name":"a","paused":false,"tags":[],"old_note":"n","future":{"x":1}}"#;
        assert!(!super::stored_matches(newer, &expected, "t").unwrap());
    }

    #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
    struct Inner {
        id: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        on: bool,
    }

    #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
    struct Nested {
        name: String,
        inner: Inner,
        list: Vec<Inner>,
    }

    /// PR #1194 review (D-6): a key a newer release added inside a nested
    /// object or array element is a conflict too, while a nested default the
    /// serializer omits is not.
    #[test]
    fn stored_matches_checks_nested_keys() {
        let expected = Nested {
            name: "a".into(),
            inner: Inner {
                id: "i".into(),
                on: false,
            },
            list: vec![Inner {
                id: "l".into(),
                on: false,
            }],
        };
        let same = r#"{"name":"a","inner":{"id":"i","on":false},"list":[{"id":"l","on":false}]}"#;
        assert!(super::stored_matches(same, &expected, "t").unwrap());
        let nested_new = r#"{"name":"a","inner":{"id":"i","future":1},"list":[{"id":"l"}]}"#;
        assert!(!super::stored_matches(nested_new, &expected, "t").unwrap());
        let element_new = r#"{"name":"a","inner":{"id":"i"},"list":[{"id":"l","future":[1]}]}"#;
        assert!(!super::stored_matches(element_new, &expected, "t").unwrap());
    }

    /// #1190 SERVE-HIST-M1: the guard is decided from the stored text.
    #[test]
    fn stored_matches_reads_the_stored_text() {
        let expected = Swap {
            name: "a".into(),
            id: String::new(),
        };
        // Stored before `id` existed: still the same record.
        assert!(super::stored_matches(r#"{"name":"a"}"#, &expected, "t").unwrap());
        // Key order does not matter.
        assert!(super::stored_matches(r#"{"id":"","name":"a"}"#, &expected, "t").unwrap());
        // Another record.
        assert!(!super::stored_matches(r#"{"name":"b"}"#, &expected, "t").unwrap());
        // A key written by a newer release: a conflict, never a swap.
        assert!(!super::stored_matches(r#"{"name":"a","new":1}"#, &expected, "t").unwrap());
        // Damage surfaces as an error, not a silent conflict.
        assert!(super::stored_matches("not json", &expected, "t").is_err());
    }

    /// #1126: a sequence reads only in its stored form, and an all-zero one
    /// is the number 0, not damage.
    #[test]
    fn a_stored_sequence_reads_only_in_its_padded_form() {
        use super::{pad_seq, try_parse_seq};
        for seq in [0, 1, 42, u64::MAX - 1, u64::MAX] {
            assert_eq!(try_parse_seq(&pad_seq(seq)), Some(seq));
        }
        for raw in [
            "",
            "7",
            "x",
            "0000000000000000000x",
            "+0000000000000000007",
            "99999999999999999999",
            "000000000000000000007",
        ] {
            assert_eq!(try_parse_seq(raw), None, "{raw:?}");
        }
    }

    /// #1126: damage is counted under its table and column, a parsed or
    /// refused value is what the reader asked for, and the refusal is typed
    /// permanent and shows at most 64 characters of the stored text.
    #[test]
    fn a_damaged_number_is_counted_and_a_required_one_is_refused() {
        use super::{StoredRow, parse_stored_num, parse_stored_seq, require_stored_num};
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let long = "z".repeat(200);
        let err = metrics::with_local_recorder(&recorder, || {
            assert_eq!(
                parse_stored_num::<u32>("12", StoredRow::Shard, "attempt", "unit/a"),
                Some(12)
            );
            assert_eq!(
                parse_stored_num::<u32>("-1", StoredRow::Shard, "attempt", "unit/a"),
                None
            );
            assert_eq!(
                parse_stored_num::<i64>("-1", StoredRow::Instance, "clock_offset_ms", "unit"),
                Some(-1)
            );
            assert_eq!(
                parse_stored_seq("12", StoredRow::RunLog, "seq", "unit-run"),
                None
            );
            assert_eq!(
                require_stored_num::<u32>("3", StoredRow::Template, "version", "unit-t").unwrap(),
                3
            );
            require_stored_num::<u32>(&long, StoredRow::Template, "version", "unit-t").unwrap_err()
        });
        assert!(super::stored_number_damaged(&err), "{err}");
        assert!(!err.is_retriable());
        let text = err.to_string();
        assert!(
            text.contains("unit-t") && text.contains("version"),
            "{text}"
        );
        assert!(text.contains(&"z".repeat(64)) && !text.contains(&"z".repeat(65)));
        let counted: std::collections::BTreeMap<String, u64> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name() == "faucet_serve_history_unparseable_values_total")
            .map(|(key, _, _, v)| {
                let labels: Vec<_> = key.key().labels().map(|l| l.value().to_string()).collect();
                match v {
                    DebugValue::Counter(n) => (labels.join("."), n),
                    other => panic!("{other:?}"),
                }
            })
            .collect();
        assert_eq!(counted.len(), 3, "{counted:?}");
        assert!(counted.values().all(|n| *n == 1), "{counted:?}");

        let labels: std::collections::HashSet<_> = [
            StoredRow::Shard,
            StoredRow::RunLog,
            StoredRow::LogWriter,
            StoredRow::Schema,
            StoredRow::Template,
            StoredRow::Trigger,
        ]
        .map(StoredRow::label)
        .into();
        assert_eq!(labels.len(), 6);
    }

    /// #1126: a schema version that is no number is refused with the repair
    /// statement; an edge ordinal the raise statement would not cast is too.
    #[test]
    fn a_damaged_schema_version_or_edge_ordinal_is_refused() {
        assert_eq!(super::stored_schema_version("10").unwrap(), 10);
        let err = super::stored_schema_version("1O").unwrap_err();
        assert!(super::schema_version_damaged(&err) && !err.is_retriable());
        assert!(!super::schema_too_new(&err));
        assert!(
            err.to_string()
                .contains("UPDATE faucet_serve_schema SET version='<N>' WHERE id='schema'"),
            "{err}"
        );
        assert!(!super::schema_version_damaged(&super::newer_schema_error(
            99
        )));

        assert!(super::edge_ordinal_to_raise("unit", "1732700000000").is_ok());
        for raw in ["", "next", "-1", "1234567890123456789"] {
            let err = super::edge_ordinal_to_raise("unit", raw).unwrap_err();
            assert!(err.to_string().contains("trigger 'unit'"), "{err}");
        }
    }

    /// #1126: the casts and predicates are total in both dialects.
    #[test]
    fn the_sql_number_tests_cover_both_dialects() {
        use super::{Dialect, add_to_count, is_count, total_cast, valid_seq};
        assert!(is_count(Dialect::Postgres, "c").contains("~ '^[0-9]{1,18}$'"));
        assert!(is_count(Dialect::Sqlite, "c").contains("NOT GLOB '*[^0-9]*'"));
        assert!(total_cast(Dialect::Postgres, "c").ends_with("THEN CAST(c AS BIGINT) ELSE 0 END)"));
        assert!(total_cast(Dialect::Sqlite, "c").ends_with("THEN CAST(c AS INTEGER) ELSE 0 END)"));
        for (dialect, param, cap) in [
            (Dialect::Postgres, "$1::bigint", "LEAST("),
            (Dialect::Sqlite, "?1", "MIN("),
        ] {
            let add = add_to_count(dialect, "dropped", param);
            assert_eq!(add.matches(param).count(), 1, "{add}");
            assert_eq!(add.matches(cap).count(), 2, "{add}");
        }
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            assert!(valid_seq(dialect, "seq").contains("seq <= '18446744073709551615'"));
        }
    }

    #[test]
    fn a_stored_timestamp_keeps_parsing_in_every_accepted_spelling() {
        use super::{StoredTs, parse_stored_ts, parse_stored_ts_opt};
        for raw in [
            "2026-11-25T10:00:00Z",
            "2026-11-25T12:00:00+02:00",
            "2026-11-25t10:00:00z",
            "2026-11-25 10:00:00Z",
        ] {
            let want = chrono::DateTime::parse_from_rfc3339("2026-11-25T10:00:00Z").unwrap();
            assert_eq!(
                parse_stored_ts(raw, StoredTs::Audit, "spelling"),
                want,
                "{raw}"
            );
            assert_eq!(
                parse_stored_ts_opt(raw, StoredTs::Audit, "spelling"),
                Some(want.to_utc())
            );
        }
        assert_eq!(super::parse_ts("nope"), chrono::DateTime::UNIX_EPOCH);
        let labels: std::collections::HashSet<_> = [
            StoredTs::Audit,
            StoredTs::TemplateLaunch,
            StoredTs::TemplateDeprecation,
            StoredTs::TemplateVersionDeprecation,
            StoredTs::LogShip,
            StoredTs::CatalogStats,
            StoredTs::Instance,
        ]
        .map(StoredTs::label)
        .into();
        assert_eq!(labels.len(), 7, "one label per table");
    }

    #[test]
    fn database_clock_readings_and_owner_keyed_lease_thresholds() {
        use chrono::TimeZone as _;
        let t = super::from_epoch_micros(1_700_000_000_123_456).unwrap();
        assert_eq!(
            super::fmt_ts(t),
            "2023-11-14T22:13:20.123456000Z",
            "a reading renders in the stored lease format"
        );
        assert!(super::from_epoch_micros(i64::MAX).is_err());
        assert!(super::advertises(
            Some("policy_pin,db_clock_leases"),
            "db_clock_leases"
        ));
        assert!(!super::advertises(
            Some("db_clock_leases_v2"),
            "db_clock_leases"
        ));
        assert!(!super::advertises(None, "db_clock_leases"));

        let now = chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 30).unwrap();
        let grace = std::time::Duration::from_secs(30);
        let fresh: std::collections::HashSet<String> = ["new".to_string()].into();
        assert_eq!(
            super::reclaim_before(Some("new"), &fresh, now, grace),
            super::expired_by(now)
        );
        assert_eq!(
            super::reclaim_before(None, &fresh, now, grace),
            super::expired_by(now)
        );
        let old = super::reclaim_before(Some("old"), &fresh, now, grace);
        assert_eq!(old, super::expired_by(now - chrono::Duration::seconds(30)));
        assert!(
            super::lease_older_than(Some(&super::fmt_ts(now)), &super::expired_by(now)),
            "a lease ending now has expired"
        );
        let single = std::collections::HashSet::new();
        assert_eq!(
            super::reclaim_before(Some("old"), &single, now, grace),
            super::expired_by(now),
            "a single server has no members on another clock"
        );
        assert!(super::lease_older_than(None, &old));
        assert!(super::lease_older_than(
            Some("2025-12-31T23:59:59.000000000Z"),
            &old
        ));
        assert!(!super::lease_older_than(
            Some("2026-01-01T00:00:00.001000000Z"),
            &old
        ));
    }

    #[test]
    fn a_pool_is_saturated_only_when_full_and_nothing_is_idle() {
        assert!(super::saturated(16, 0, 16));
        assert!(!super::saturated(16, 1, 16));
        assert!(!super::saturated(3, 0, 16));
    }

    use super::*;

    #[test]
    fn a_newer_database_is_readable_only_when_it_says_so() {
        assert!(!readable_by_this_binary(None));
        assert!(readable_by_this_binary(Some(MIN_READABLE_SCHEMA)));
        assert!(readable_by_this_binary(Some(SCHEMA_VERSION)));
        assert!(!readable_by_this_binary(Some(SCHEMA_VERSION + 1)));
    }

    #[test]
    fn edge_ordinals_parse_or_name_the_bad_value() {
        assert_eq!(parse_edge_ordinal("42").unwrap(), 42);
        let err = parse_edge_ordinal("x1").unwrap_err().to_string();
        assert!(err.contains("trigger edge ordinal 'x1'"), "{err}");
    }

    #[test]
    fn postgres_shard_statements_are_built() {
        // SQLite tests only build the Sqlite statement set; exercise the
        // Postgres shard-statement construction too (Mode B, #230).
        let s = Stmts::new(Dialect::Postgres);
        assert!(s.insert_shard.contains("faucet_serve_shards"));
        assert!(s.insert_shard.contains("ON CONFLICT"));
        assert!(s.claim_shards_select.contains("JOIN faucet_serve_runs"));
        assert!(s.claim_shard_one.contains("'running'"));
        assert!(s.renew_shard_leases.contains("lease_expires_at"));
        assert!(s.reclaim_shards_select.contains("'running'"));
        assert!(s.reclaim_shard_requeue.contains("'pending'"));
        assert!(s.reclaim_shard_fail.contains("'failed'"));
        assert!(s.finalize_shard.contains("owner"));
        assert!(s.shard_progress.contains("GROUP BY"));
    }

    #[test]
    fn fmt_ts_is_fixed_width_and_sortable() {
        let a = fmt_ts(
            DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .to_utc(),
        );
        let b = fmt_ts(
            DateTime::parse_from_rfc3339("2026-01-01T00:00:01Z")
                .unwrap()
                .to_utc(),
        );
        assert!(a.ends_with('Z'));
        assert_eq!(a.len(), b.len(), "fixed width");
        assert!(a < b, "lexicographic order matches chronological order");
    }

    #[test]
    fn is_expired_respects_window() {
        let now = Utc::now();
        let old = fmt_ts(now - chrono::Duration::seconds(120));
        assert!(is_expired(&old, now, Duration::from_secs(60)));
        assert!(!is_expired(&old, now, Duration::from_secs(600)));
        // Unparseable → not expired (conservative).
        assert!(!is_expired("not-a-timestamp", now, Duration::ZERO));
    }

    #[test]
    fn parse_status_round_trips_known_and_defaults_failed() {
        for s in [
            RunStatus::Queued,
            RunStatus::Pending,
            RunStatus::Running,
            RunStatus::Completed,
            RunStatus::Failed,
            RunStatus::Cancelled,
        ] {
            assert_eq!(parse_status(s.as_str()), s);
        }
        assert_eq!(parse_status("garbage"), RunStatus::Failed);
    }

    #[test]
    fn body_round_trips() {
        let rec = RunRecord::queued(
            "r1".into(),
            Some("n".into()),
            Default::default(),
            Some("idem".into()),
            Utc::now(),
        );
        let encoded = encode_body(&rec).unwrap();
        let decoded = decode_body(&encoded).unwrap();
        assert_eq!(decoded.run_id, "r1");
        assert_eq!(decoded.idempotency_key.as_deref(), Some("idem"));
    }

    /// An invocation's row account survives the body encoding (#879).
    #[test]
    fn body_round_trips_the_row_account() {
        let mut rec = RunRecord::queued("r1".into(), None, Default::default(), None, Utc::now());
        let inv: crate::serve::history::InvocationRecord =
            serde_json::from_value(serde_json::json!({
                "row_id": "r",
                "parent_record_key": null,
                "records_written": 2,
                "error": null,
                "rows": { "offered": 3, "accepted": 2, "failed": 1 }
            }))
            .unwrap();
        rec.invocations.push(inv);
        let decoded = decode_body(&encode_body(&rec).unwrap()).unwrap();
        let rows = decoded.invocations[0].rows.expect("rows persisted");
        assert_eq!((rows.offered, rows.accepted, rows.failed), (3, 2, 1));
        let old: crate::serve::history::InvocationRecord =
            serde_json::from_value(serde_json::json!({
                "row_id": "r", "parent_record_key": null, "records_written": 0, "error": null
            }))
            .unwrap();
        assert!(
            old.rows.is_none(),
            "a record written before #879 still loads"
        );
    }

    /// A minimal [`sqlx::error::DatabaseError`] so the `Database` arm can be
    /// classified without a live server — the codes are what the drivers really
    /// report (SQLite: extended result code; Postgres: SQLSTATE).
    #[derive(Debug)]
    struct FakeDbError(&'static str);

    impl std::fmt::Display for FakeDbError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "db error {}", self.0)
        }
    }
    impl std::error::Error for FakeDbError {}

    impl sqlx::error::DatabaseError for FakeDbError {
        fn message(&self) -> &str {
            "db error"
        }
        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(std::borrow::Cow::Borrowed(self.0))
        }
        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn db(code: &'static str) -> sqlx::Error {
        sqlx::Error::Database(Box::new(FakeDbError(code)))
    }

    #[test]
    fn sqlite_busy_and_locked_codes_are_transient_including_extended_forms() {
        // SQLITE_BUSY = 5, SQLITE_LOCKED = 6; the extended forms pack the
        // primary code in the low byte (SQLITE_BUSY_SNAPSHOT = 517,
        // SQLITE_LOCKED_SHAREDCACHE = 262), which a text match on
        // "database is locked" would miss entirely.
        for code in ["5", "6", "517", "262", "261"] {
            assert_eq!(
                transience_of(&db(code)),
                Transience::Transient,
                "sqlite code {code}"
            );
        }
        // SQLITE_ERROR (1) / SQLITE_CONSTRAINT (19) / SQLITE_CONSTRAINT_UNIQUE
        // (2067): deterministic, no retry.
        for code in ["1", "19", "2067"] {
            assert_eq!(
                transience_of(&db(code)),
                Transience::Permanent,
                "sqlite code {code}"
            );
        }
    }

    #[test]
    fn postgres_sqlstates_split_transient_from_permanent() {
        for code in [
            "57P03", "53300", "40001", "40P01", "08006", "08000", "08003",
        ] {
            assert_eq!(
                transience_of(&db(code)),
                Transience::Transient,
                "sqlstate {code}"
            );
        }
        // 42601 syntax error, 42P01 undefined table, 23505 unique violation.
        for code in ["42601", "42P01", "23505"] {
            assert_eq!(
                transience_of(&db(code)),
                Transience::Permanent,
                "sqlstate {code}"
            );
        }
    }

    #[test]
    fn non_database_variants_classify_from_the_variant() {
        assert_eq!(
            transience_of(&sqlx::Error::PoolTimedOut),
            Transience::Transient
        );
        assert_eq!(
            transience_of(&sqlx::Error::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "reset"
            ))),
            Transience::Transient
        );
        assert_eq!(
            transience_of(&sqlx::Error::RowNotFound),
            Transience::Permanent
        );
        assert_eq!(
            transience_of(&sqlx::Error::ColumnNotFound("nope".into())),
            Transience::Permanent
        );
        // A variant we don't map (and every future one) stays Unknown, so a
        // driver upgrade can't silently make a recoverable failure fatal.
        assert_eq!(
            transience_of(&sqlx::Error::WorkerCrashed),
            Transience::Unknown
        );
        // A database error with no code at all is likewise unclassified, as is
        // one in neither dialect's shape.
        assert_eq!(transience_of_code(None), Transience::Unknown);
        assert_eq!(transience_of_code(Some("nonsense")), Transience::Unknown);
    }

    #[test]
    fn code_length_separates_the_two_dialects() {
        // `53300` is an all-digit SQLSTATE: read as a SQLite code its low byte
        // would be 52 (an unknown code → Permanent), so a numeric-first parse
        // silently dropped too_many_connections out of the transient set.
        assert_eq!(transience_of_code(Some("53300")), Transience::Transient);
        // …while the 3-digit SQLite extended code 517 must not be read as a
        // (truncated) SQLSTATE.
        assert_eq!(transience_of_code(Some("517")), Transience::Transient);
    }

    #[test]
    fn classify_backend_error_carries_the_verdict_and_keeps_the_message() {
        let err = classify_backend_error(db("57P03"));
        assert_eq!(err.transience(), Transience::Transient);
        assert!(err.is_retriable());
        assert!(
            err.to_string().starts_with("run-history backend error:"),
            "display is unchanged for users: {err}"
        );

        let err = classify_backend_error(db("42601"));
        assert_eq!(err.transience(), Transience::Permanent);
        assert!(
            !err.is_retriable(),
            "a syntax error must not be retried at the connect gate"
        );
    }

    #[test]
    fn only_a_backend_that_cannot_be_reached_is_unreachable() {
        for code in ["08006", "08001", "57P01", "57P03", "53300"] {
            assert!(unreachable_code(Some(code)), "{code}");
        }
        for code in ["40001", "23505", "42601"] {
            assert!(!unreachable_code(Some(code)), "{code}");
        }
        assert!(
            !unreachable_code(Some("5")),
            "SQLITE_BUSY is contention, not reachability"
        );
        assert!(
            !unreachable_code(Some("14")),
            "SQLITE_CANTOPEN is configuration"
        );
        assert!(!unreachable_code(None));
        assert!(unreachable_of(&sqlx::Error::PoolTimedOut));
        assert!(unreachable_of(&sqlx::Error::PoolClosed));
        assert!(unreachable_of(&sqlx::Error::Io(std::io::Error::other(
            "reset"
        ))));
        assert!(!unreachable_of(&sqlx::Error::RowNotFound));
        let err = classify_backend_error(sqlx::Error::PoolTimedOut);
        assert!(err.is_unreachable());
        assert!(err.is_pool_timeout());
        assert!(!classify_backend_error(sqlx::Error::PoolClosed).is_pool_timeout());
        assert_eq!(err.transience(), Transience::Transient);
        assert!(err.to_string().starts_with("run-history backend error:"));
        let err = classify_backend_error(db("08006"));
        assert!(err.is_unreachable());
        assert!(!classify_backend_error(db("23505")).is_unreachable());
    }

    #[test]
    fn a_demoted_node_trips_and_retires_older_connections() {
        for code in ["25006", "57P04"] {
            assert!(unreachable_code(Some(code)), "{code}");
            assert_eq!(transience_of_code(Some(code)), Transience::Transient);
            assert!(demoted_code(Some(code)));
        }
        assert!(!unreachable_code(Some("25P02")), "in a failed transaction");
        assert!(!demoted_code(Some("25P02")));
        let young = std::time::Duration::from_millis(1);
        let err = classify_backend_error(db("25006"));
        assert!(err.is_unreachable());
        #[allow(clippy::disallowed_methods)] // the report time must be strictly after `young`
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(
            opened_before_demotion(std::time::Duration::from_secs(3600)),
            "a connection opened before the report is closed"
        );
        assert!(!opened_before_demotion(young), "one opened since is kept");
    }

    #[test]
    fn the_sweep_and_renewal_queries_leave_out_what_they_are_told() {
        for d in [Dialect::Postgres, Dialect::Sqlite] {
            let s = Stmts::new(d);
            assert_eq!(s.renew_leases_except_query(0), s.renew_leases);
            let q = s.renew_leases_except_query(2);
            assert!(q.contains("AND run_id NOT IN ("), "{q}");
            let q = s.peer_orphans_query(0);
            assert!(q.contains("owner IS NULL OR owner <>"), "{q}");
            assert!(!q.contains("run_id IN"), "{q}");
            let q = s.peer_orphans_query(1);
            assert!(q.contains("OR run_id IN ("), "{q}");
        }
        let pg = Stmts::new(Dialect::Postgres).peer_orphans_query(2);
        assert!(pg.contains("owner <> $2") && pg.contains("$3,$4"), "{pg}");
    }

    #[test]
    fn context_variant_names_the_phase_and_keeps_the_verdict() {
        let err = classify_backend_error_with_context("creating run-history schema", db("5"));
        assert_eq!(err.transience(), Transience::Transient);
        assert!(
            err.to_string()
                .contains("creating run-history schema: error returned from database"),
            "the phase that failed must survive classification: {err}"
        );
    }

    #[test]
    fn postgres_and_sqlite_statements_differ_only_in_placeholders() {
        let pg = Stmts::new(Dialect::Postgres);
        let lite = Stmts::new(Dialect::Sqlite);
        assert!(pg.upsert.contains("$1") && lite.upsert.contains('?'));
        assert!(pg.list.contains("$13") && lite.list.contains('?'));
        let (q, _) = pg.list_query(&Default::default());
        assert!(
            q.ends_with(&format!("LIMIT ${}", Stmts::LIST_BINDS + 1)),
            "{q}"
        );
        // Both target the same tables / conflict targets.
        assert!(pg.insert_idem.contains("ON CONFLICT (key) DO NOTHING"));
        assert!(lite.insert_idem.contains("ON CONFLICT (key) DO NOTHING"));
        assert!(pg.claim_one.contains("$3") && lite.claim_one.contains('?'));
        assert!(pg.heartbeat_instance.contains("faucet_serve_instances"));
        assert!(lite.heartbeat_instance.contains("faucet_serve_instances"));
    }

    #[test]
    fn list_query_adds_one_clause_per_label_filter_before_the_limit() {
        use crate::serve::history::labels::LabelFilter;
        let f = crate::serve::history::ListFilter {
            labels: vec![
                LabelFilter::parse("team:data").unwrap(),
                LabelFilter::parse("env").unwrap(),
            ],
            ..Default::default()
        };
        let (q, binds) = Stmts::new(Dialect::Postgres).list_query(&f);
        assert_eq!(binds, ["team", "data", "env"]);
        // The submitter filter (#998) takes binds 15 and 16, so labels start at 17.
        assert!(q.contains("submitted_by = $16::text"), "{q}");
        assert!(q.contains("WHERE key = $17 AND value = $18)"), "{q}");
        assert!(q.contains("WHERE key = $19)"), "{q}");
        assert!(
            q.ends_with("ORDER BY submitted_at DESC, run_id DESC LIMIT $20"),
            "{q}"
        );
        let (q, binds) = Stmts::new(Dialect::Sqlite).list_query(&f);
        assert_eq!(binds.len(), 3);
        assert_eq!(q.matches("faucet_serve_run_labels").count(), 2);
        assert!(q.ends_with("LIMIT ?"), "{q}");
    }

    #[test]
    fn count_query_groups_the_list_filter_by_status_without_a_limit() {
        use crate::serve::history::labels::LabelFilter;
        let f = crate::serve::history::ListFilter {
            labels: vec![LabelFilter::parse("team:data").unwrap()],
            ..Default::default()
        };
        let (q, binds) = Stmts::new(Dialect::Postgres).count_query(&f);
        assert_eq!(binds, ["team", "data"]);
        assert!(
            q.starts_with("SELECT status, COUNT(*) AS n FROM faucet_serve_runs"),
            "{q}"
        );
        assert!(q.contains("WHERE key = $17 AND value = $18)"), "{q}");
        assert!(q.ends_with(" GROUP BY status"), "{q}");
        assert!(!q.contains("LIMIT") && !q.contains("ORDER BY"), "{q}");
        let (q, binds) = Stmts::new(Dialect::Sqlite).count_query(&Default::default());
        assert!(binds.is_empty());
        assert_eq!(q.matches('?').count(), Stmts::LIST_BINDS, "{q}");
    }

    #[test]
    fn a_dataset_filter_matches_the_usage_field_exactly_before_the_limit() {
        // The LIKE alone also matched the field anywhere in the body (a label),
        // and case-insensitively on SQLite; the JSON test pins the usage field.
        let f = crate::serve::history::ListFilter {
            dataset_id: Some("471f19a6".into()),
            ..Default::default()
        };
        let (q, binds) = Stmts::new(Dialect::Postgres).list_query(&f);
        let like = r#"%"dataset_id":"471f19a6"%"#;
        assert_eq!(binds, [like, "471f19a6", like, "471f19a6", "471f19a6"]);
        assert!(q.contains("((body LIKE $17 AND body::jsonb @> "), "{q}");
        assert!(q.contains("'dataset_id', $18::text"), "{q}");
        assert!(
            q.contains("'dataset', jsonb_build_object('dataset_id', $20::text)"),
            "{q}"
        );
        assert!(
            q.contains("faucet_serve_dataset_events WHERE dataset_id = $21"),
            "{q}"
        );
        assert!(q.ends_with("LIMIT $22"), "{q}");
        let f = crate::serve::history::ListFilter {
            dataset_id: Some("ab-1".into()),
            ..Default::default()
        };
        let (q, binds) = Stmts::new(Dialect::Sqlite).count_query(&f);
        assert_eq!(binds.len(), 5);
        assert!(q.contains("json_each(body, '$.invocations')"), "{q}");
        assert!(q.ends_with("dataset_id = ?)) GROUP BY status"), "{q}");
    }

    #[test]
    fn name_and_pool_filters_bind_after_the_fixed_binds() {
        let f = crate::serve::history::ListFilter {
            name_contains: Some("50%_off".into()),
            pool: Some("gpu".into()),
            ..Default::default()
        };
        let (q, binds) = Stmts::new(Dialect::Postgres).list_query(&f);
        assert_eq!(binds, ["50%_off", "50%_off", "gpu"]);
        assert!(
            q.contains("AND (position($17::text in name) > 0 OR (name IS NULL"),
            "{q}"
        );
        assert!(
            q.contains("key = 'pipeline' AND position($18::text in value) > 0"),
            "{q}"
        );
        assert!(
            q.contains("AND COALESCE(pool, 'default') = $19::text"),
            "{q}"
        );
        assert!(!q.contains("LIKE"), "{q}");
        let (q, _) = Stmts::new(Dialect::Sqlite).count_query(&f);
        assert!(q.contains("AND (instr(name, ?) > 0 OR"), "{q}");
        assert!(
            q.contains("AND COALESCE(pool, 'default') = ? GROUP BY"),
            "{q}"
        );
    }

    #[test]
    fn change_count_query_keeps_the_filter_and_drops_order_and_limit() {
        use crate::serve::changes::{ChangeKind, ChangeListFilter};
        let filter = ChangeListFilter {
            kind: Some(ChangeKind::Run),
            requester: Some("bob".into()),
            limit: 5,
            ..Default::default()
        };
        let (q, binds) = Stmts::new(Dialect::Postgres).change_count_query(&filter);
        assert_eq!(binds, ["run", "bob"]);
        assert_eq!(
            q,
            "SELECT status, COUNT(*) AS n FROM faucet_serve_changes \
             WHERE kind=$1 AND requester=$2 GROUP BY status"
        );
        let (q, _) = Stmts::new(Dialect::Sqlite).change_count_query(&ChangeListFilter::default());
        assert_eq!(
            q,
            "SELECT status, COUNT(*) AS n FROM faucet_serve_changes GROUP BY status"
        );
    }

    #[test]
    fn body_labels_reads_string_labels_only() {
        assert_eq!(
            body_labels(r#"{"labels":{"a":"1","b":2}}"#),
            vec![("a".to_string(), "1".to_string())]
        );
        assert!(body_labels("not json").is_empty());
        assert!(body_labels(r#"{"run_id":"x"}"#).is_empty());
    }
}
