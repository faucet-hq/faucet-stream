//! Run rollback for the MySQL sink (#706): the before-image journal written
//! alongside upserts/deletes, the kept previous table of an overwrite, and the
//! per-mode undo.
//!
//! Append and upsert undo run in one transaction, with the undo's tombstone
//! written inside it. The overwrite undo is a single atomic `RENAME TABLE`
//! (MySQL auto-commits DDL, so a transaction cannot span it — the rename itself
//! is the atomic unit, as in the swap), bracketed by a two-phase tombstone: an
//! `undoing` row committed before the first statement and the `undone` row
//! after the last, so a retry knows from the rows and tables where it stopped.
//! The undo needs InnoDB, as the sink does everywhere.

use crate::config::MysqlColumnMapping;
use crate::sink::{
    MysqlDriver, bind_key, is_binary_type, legacy_scope_key, quote_ident_mysql, scope_key,
};
use faucet_core::FaucetError;
use faucet_core::rollback::{
    JournalEntry, JournalSql, RollbackMode, RollbackOptions, RollbackOutcome, TOMBSTONE_TABLE,
    already_undone, key_json, parse_tombstone_image, plan_keys, plan_restore, tombstone_image,
    tombstone_key, tombstone_restored_key, tombstone_undoing_key,
};
use serde_json::Value;
use sqlx::{MySqlConnection, Row};

const MAX_MYSQL_PARAMS: usize = 65535;

/// The tombstone rows of one run against one table, with the counts each holds.
#[derive(Default)]
struct Tombstones {
    /// The undo committed.
    undone: Option<(u64, u64)>,
    /// A non-transactional undo started and has not recorded its end.
    undoing: Option<(u64, u64)>,
    /// An in-place undo replaced the rows (written in that transaction) and has
    /// not recorded its end (G-SQL-L2).
    restored: Option<(u64, u64)>,
}

/// The journal SQL of the MySQL dialect: InnoDB caps an index at 3072 bytes
/// and utf8mb4 text is 4 bytes a character, so the key is a stored SHA-256 of
/// the JSON rather than the JSON itself (which stays readable in `key_json`).
fn journal_sql() -> JournalSql {
    faucet_common_sql::SqlDialect::journal_sql(&faucet_common_sql::dialects::Mysql)
        .expect("the mysql dialect journals")
}

fn sink_err(context: &str, e: impl std::fmt::Display) -> FaucetError {
    FaucetError::Sink(format!("mysql rollback: {context}: {e}"))
}

/// A column as the journal sees it: name, lowercase `DATA_TYPE`, `EXTRA`.
#[derive(Clone)]
pub(crate) struct JournalColumn {
    pub(crate) name: String,
    pub(crate) data_type: String,
    pub(crate) extra: String,
}

impl JournalColumn {
    /// A stored or virtual generated column: the database computes it, so it
    /// is neither journaled nor restored (#789 SQL-107).
    fn is_generated(&self) -> bool {
        let extra = self.extra.to_ascii_lowercase();
        extra.contains("generated") && !extra.contains("default_generated")
    }

    /// The value as it goes into the before-image, typed so the restore binds
    /// it back exactly: binary as unwrapped base64 (`TO_BASE64` breaks lines
    /// every 76 characters; the form every faucet source emits,
    /// decoded by the insert path for binary columns), BIT as its unsigned
    /// integer, DECIMAL as its exact text — `JSON_OBJECT` alone renders binary
    /// as `"base64:typeNN:…"` text and DECIMAL as a JSON number that is parsed
    /// through `f64` (#789 SQL-75).
    fn image_expr(&self) -> String {
        let q = quote_ident_mysql(&self.name);
        match self.data_type.as_str() {
            "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
                format!("REPLACE(TO_BASE64({q}), CHAR(10 USING ascii), '')")
            }
            "bit" => format!("CAST({q} AS UNSIGNED)"),
            "decimal" => format!("CAST({q} AS CHAR)"),
            _ => q,
        }
    }
}

/// `CAST(JSON_OBJECT(?, <c1>, …) AS CHAR)` over the journaled columns — the
/// row as JSON text — and the column names to bind to its placeholders, in
/// order.
fn row_json_expr(columns: &[JournalColumn]) -> (String, Vec<String>) {
    let journaled: Vec<&JournalColumn> = columns.iter().filter(|c| !c.is_generated()).collect();
    let parts: Vec<String> = journaled
        .iter()
        .map(|c| format!("?, {}", c.image_expr()))
        .collect();
    (
        format!("CAST(JSON_OBJECT({}) AS CHAR)", parts.join(", ")),
        journaled.iter().map(|c| c.name.clone()).collect(),
    )
}

/// MySQL's identifier limit in bytes.
const MYSQL_IDENT_MAX: usize = 64;

impl MysqlDriver {
    /// [`table_exists`](Self::table_exists) on the connection already held.
    async fn table_exists_on(
        &self,
        conn: &mut sqlx::MySqlConnection,
        table: &str,
    ) -> Result<bool, FaucetError> {
        let exists: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM information_schema.tables \
             WHERE table_schema = DATABASE() AND table_name = ?",
        )
        .bind(table)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|e| FaucetError::Sink(format!("MySQL table probe failed: {e}")))?;
        Ok(exists.is_some())
    }

    /// `<table>__faucet_prev` — the replaced table an overwrite keeps.
    pub(crate) fn previous_table_name(&self) -> String {
        faucet_common_sql::bounded_table_name(
            &self.config.table_name,
            faucet_core::rollback::PREVIOUS_TABLE_SUFFIX,
            MYSQL_IDENT_MAX,
        )
    }

    /// For each `key` column, whether it stores raw bytes (so its key values
    /// are decoded per `binary_encoding`, as the upsert stored them).
    async fn binary_key_columns(
        &self,
        conn: &mut MySqlConnection,
    ) -> Result<Vec<bool>, FaucetError> {
        let columns = crate::sink::table_columns(&mut *conn, &self.config.table_name).await?;
        Ok(self
            .config
            .write
            .key
            .iter()
            .map(|k| {
                columns
                    .iter()
                    .any(|(name, t)| name.eq_ignore_ascii_case(k) && is_binary_type(t))
            })
            .collect())
    }

    fn bind_key_tuple<'q>(
        &self,
        mut q: sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>,
        tuple: &'q [(String, Value)],
        binary: &[bool],
    ) -> Result<sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>, FaucetError> {
        for (i, (column, v)) in tuple.iter().enumerate() {
            q = bind_key(
                q,
                v,
                binary.get(i).copied().unwrap_or(false),
                self.config.binary_encoding,
            )
            .map_err(|e| sink_err(&format!("key column {column}"), e))?;
        }
        Ok(q)
    }

    async fn columns_of(
        &self,
        conn: &mut MySqlConnection,
        table: &str,
    ) -> Result<Vec<String>, FaucetError> {
        let rows = sqlx::query(
            "SELECT CAST(COLUMN_NAME AS CHAR) AS COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_NAME = ? AND TABLE_SCHEMA = DATABASE() ORDER BY ORDINAL_POSITION",
        )
        .bind(table)
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| sink_err("read table columns", e))?;
        Ok(rows
            .iter()
            .map(|r| r.get::<String, _>("COLUMN_NAME"))
            .collect())
    }

    /// The target's columns for the before-image, described once and reused
    /// while every field of the page's records is among them. A record with a
    /// field the cached set lacks (a column added since) describes the table
    /// again, so a before-image never silently leaves a column out.
    async fn cached_journal_columns(
        &self,
        conn: &mut MySqlConnection,
        plan: &faucet_core::WritePlan,
    ) -> Result<Vec<JournalColumn>, FaucetError> {
        let lock = |m: &std::sync::Mutex<Option<Vec<JournalColumn>>>| {
            m.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        };
        if let Some(cached) = lock(&self.journal_columns_cache) {
            // Each distinct field name is checked once, without allocating.
            let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
            let covered = plan
                .upserts
                .iter()
                .filter_map(serde_json::Value::as_object)
                .flat_map(|o| o.keys())
                .all(|k| {
                    !seen.insert(k.as_str())
                        || cached.iter().any(|c| c.name.eq_ignore_ascii_case(k))
                });
            if covered {
                return Ok(cached);
            }
        }
        let fresh = self.journal_columns(conn).await?;
        *self
            .journal_columns_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(fresh.clone());
        Ok(fresh)
    }

    /// Forget the described columns: the table was rebuilt (an overwrite swap)
    /// or altered (schema evolution), so types and generated flags may differ.
    pub(crate) fn invalidate_journal_columns(&self) {
        *self
            .journal_columns_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    /// Forget the described columns now and again when the returned guard
    /// drops (on success or failure), so a write that described the table
    /// while a swap or an ALTER was running cannot keep the stale set.
    pub(crate) fn invalidating_journal_columns(&self) -> JournalColumnsGuard<'_> {
        self.invalidate_journal_columns();
        JournalColumnsGuard(&self.journal_columns_cache)
    }

    /// The target's columns with their types, for the before-image.
    async fn journal_columns(
        &self,
        conn: &mut MySqlConnection,
    ) -> Result<Vec<JournalColumn>, FaucetError> {
        let rows = sqlx::query(
            "SELECT CAST(COLUMN_NAME AS CHAR) AS COLUMN_NAME, \
                    CAST(DATA_TYPE AS CHAR) AS DATA_TYPE, CAST(EXTRA AS CHAR) AS EXTRA \
             FROM INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_NAME = ? AND TABLE_SCHEMA = DATABASE() ORDER BY ORDINAL_POSITION",
        )
        .bind(&self.config.table_name)
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| sink_err("read table columns", e))?;
        Ok(rows
            .iter()
            .map(|r| JournalColumn {
                name: r.get("COLUMN_NAME"),
                data_type: r.get::<String, _>("DATA_TYPE").to_ascii_lowercase(),
                extra: r.get::<Option<String>, _>("EXTRA").unwrap_or_default(),
            })
            .collect())
    }

    /// Create the journal table. MySQL commits the open transaction on any
    /// `CREATE TABLE` — even `IF NOT EXISTS` on a table that exists — so this
    /// runs on its own connection **before** a write transaction begins
    /// (#789 SQL-74).
    pub(crate) async fn ensure_journal(&self) -> Result<(), FaucetError> {
        use std::sync::atomic::Ordering;
        if self.journal_ready.load(Ordering::Relaxed) {
            return Ok(());
        }
        sqlx::query(&journal_sql().create())
            .execute(&self.pool)
            .await
            .map_err(|e| sink_err("create journal", e))?;
        self.journal_ready.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Record the pre-run image of every key `plan` touches, on `conn`
    /// (inside the caller's transaction). A key already journaled for the run
    /// is skipped (the first page to touch a key holds its true before-image);
    /// a key with no current row is journaled with a null image so the restore
    /// deletes it.
    pub(crate) async fn journal_plan(
        &self,
        conn: &mut MySqlConnection,
        plan: &faucet_core::WritePlan,
        run_id: &str,
    ) -> Result<(), FaucetError> {
        let key = &self.config.write.key;
        let keys = plan_keys(plan, key);
        if keys.is_empty() {
            return Ok(());
        }
        let table_ref = quote_ident_mysql(&self.config.table_name);
        let columns = self.cached_journal_columns(&mut *conn, plan).await?;
        let binary: Vec<bool> = key
            .iter()
            .map(|k| {
                columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(k) && is_binary_type(&c.data_type))
            })
            .collect();
        let (row_expr, names) = row_json_expr(&columns);
        let sql = journal_sql();

        let per = (MAX_MYSQL_PARAMS.saturating_sub(names.len()) / (key.len().max(1) * 4)).max(1);
        for chunk in keys.chunks(per) {
            // Attribute each current row to its key by position: re-deriving
            // the key from the row's text misses a row whose stored form
            // differs from the record's (a case-variant key under a `_ci`
            // collation), and a missed row would be journaled as created by
            // the run and deleted on rollback (#789 SQL-32).
            let select = positional_key_select(&table_ref, key, &row_expr, chunk.len());
            let mut q = sqlx::query(&select);
            for name in &names {
                q = q.bind(name);
            }
            for kt in chunk {
                q = self.bind_key_tuple(q, &kt.0, &binary)?;
            }
            let rows = q
                .fetch_all(&mut *conn)
                .await
                .map_err(|e| sink_err("read before-images", e))?;
            let mut before: std::collections::HashMap<usize, String> =
                std::collections::HashMap::with_capacity(rows.len());
            for r in rows {
                let idx: i64 = r.get("__faucet_idx");
                let text: String = r.get("row_json");
                if let Ok(idx) = usize::try_from(idx) {
                    before.insert(idx, text);
                }
            }
            let insert = sql.insert(chunk.len());
            let mut q = sqlx::query(&insert);
            for (idx, kt) in chunk.iter().enumerate() {
                let kj = key_json(kt);
                let img = before.get(&idx).cloned();
                q = q
                    .bind(run_id)
                    .bind(&self.config.table_name)
                    .bind(kj)
                    .bind(img);
            }
            q.execute(&mut *conn)
                .await
                .map_err(|e| sink_err("write journal", e))?;
        }
        Ok(())
    }

    async fn journal_entries(
        &self,
        conn: &mut MySqlConnection,
        run_id: &str,
    ) -> Result<Vec<JournalEntry>, FaucetError> {
        let rows = sqlx::query(&journal_sql().select())
            .bind(run_id)
            .bind(&self.config.table_name)
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| sink_err("read journal", e))?;
        rows.iter()
            .map(|r| {
                let key: String = r.get(0);
                let before: Option<String> = r.get(1);
                JournalEntry::decode(&key, before.as_deref())
            })
            .collect()
    }

    /// Journaled keys whose current row was written by another run since.
    async fn count_conflicts(
        &self,
        conn: &mut MySqlConnection,
        entries: &[JournalEntry],
        run_id: &str,
        run_col: &str,
    ) -> Result<u64, FaucetError> {
        if entries.is_empty() {
            return Ok(0);
        }
        let columns = self.columns_of(&mut *conn, &self.config.table_name).await?;
        if !columns.iter().any(|c| c == run_col) {
            return Ok(0);
        }
        let key = &self.config.write.key;
        let table_ref = quote_ident_mysql(&self.config.table_name);
        let sql = journal_sql();
        let binary = self.binary_key_columns(&mut *conn).await?;
        let per = ((MAX_MYSQL_PARAMS - 1) / key.len().max(1)).max(1);
        let mut total = 0u64;
        for chunk in entries.chunks(per) {
            let (predicate, _) = sql.keys_in(key, chunk.len(), 0);
            let count_sql = format!(
                "SELECT count(*) AS n FROM {table_ref} WHERE {predicate} AND NOT ({c} <=> ?)",
                c = quote_ident_mysql(run_col)
            );
            // The key values live as long as the query: they are bound by
            // reference, not copied.
            let tuples: Vec<_> = chunk.iter().map(|e| e.tuple(key)).collect();
            let mut q = sqlx::query(&count_sql);
            for t in &tuples {
                q = self.bind_key_tuple(q, &t.0, &binary)?;
            }
            q = q.bind(run_id);
            let row = q
                .fetch_one(&mut *conn)
                .await
                .map_err(|e| sink_err("count conflicts", e))?;
            total += row.get::<i64, _>("n") as u64;
        }
        Ok(total)
    }

    /// Journaled keys with a before-image whose row is gone and which another
    /// run journaled later: such a key was deleted by that run, and restoring
    /// the before-image would resurrect it.
    async fn count_vanished(
        &self,
        conn: &mut MySqlConnection,
        entries: &[JournalEntry],
        run_id: &str,
    ) -> Result<u64, FaucetError> {
        let restorable = faucet_core::rollback::restorable(entries);
        if restorable.is_empty() {
            return Ok(0);
        }
        let later: Vec<String> = sqlx::query_scalar(&journal_sql().later_matching_keys())
            .bind(&self.config.table_name)
            .bind(run_id)
            .bind(run_id)
            .bind(&self.config.table_name)
            .bind(run_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| sink_err("read later journals", e))?;
        let key = &self.config.write.key;
        let restorable = faucet_core::rollback::touched_later(&restorable, &later, key);
        if restorable.is_empty() {
            return Ok(0);
        }
        let table_ref = quote_ident_mysql(&self.config.table_name);
        let sql = journal_sql();
        let binary = self.binary_key_columns(&mut *conn).await?;
        let per = (MAX_MYSQL_PARAMS / key.len().max(1)).max(1);
        let mut present = 0u64;
        for chunk in restorable.chunks(per) {
            let (predicate, _) = sql.keys_in(key, chunk.len(), 0);
            let count_sql = format!("SELECT count(*) AS n FROM {table_ref} WHERE {predicate}");
            // The key values live as long as the query: they are bound by
            // reference, not copied.
            let tuples: Vec<_> = chunk.iter().map(|e| e.tuple(key)).collect();
            let mut q = sqlx::query(&count_sql);
            for t in &tuples {
                q = self.bind_key_tuple(q, &t.0, &binary)?;
            }
            let row = q
                .fetch_one(&mut *conn)
                .await
                .map_err(|e| sink_err("count vanished keys", e))?;
            present += row.get::<i64, _>("n") as u64;
        }
        Ok((restorable.len() as u64).saturating_sub(present))
    }

    pub(crate) fn rollback_supported(&self) -> bool {
        matches!(self.config.column_mapping, MysqlColumnMapping::AutoMap)
    }

    pub(crate) async fn rollback_run_impl(
        &self,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        if !self.rollback_supported() {
            return Err(FaucetError::Sink(
                "mysql rollback requires column_mapping: auto_map".into(),
            ));
        }
        // Created before any connection is held: the calls below that run
        // while one is held find the journal ready without touching the pool
        // (a single-connection pool would otherwise wait on itself).
        self.ensure_journal().await?;
        // A committed undo left a tombstone: a repeat answers from it.
        let tomb = self.undo_tombstones(run_id).await?;
        if let Some((deleted, restored)) = tomb.undone {
            return Ok(already_undone(deleted, restored));
        }
        if !self.table_exists(&self.config.table_name).await? {
            return Ok(RollbackOutcome::nothing(format!(
                "table {} does not exist",
                self.config.table_name
            )));
        }
        if matches!(opts.mode, RollbackMode::Overwrite) {
            let mut conn = self
                .pool
                .acquire()
                .await
                .map_err(|e| sink_err("acquire", e))?;
            if let Some((_, restored)) = tomb.undoing {
                if !self
                    .table_exists_on(&mut conn, &self.previous_table_name())
                    .await?
                {
                    // The swap ran before the failure: finish what is left.
                    return self.finish_undoing(&mut conn, run_id, restored, opts).await;
                }
                if let Some((_, rows)) = tomb.restored {
                    // The in-place restore committed (its marker is part of that
                    // transaction) and only the kept table is left to drop. The
                    // target now holds the restored rows, which the conflict
                    // check would read as a later run's.
                    return self.finish_restored(&mut conn, run_id, rows, opts).await;
                }
                if opts.dry_run {
                    // The `undoing` marker is written before the undo's first
                    // statement, so an undo is in progress, possibly with its
                    // in-place rows already replaced: a dry run says so, and a
                    // caller never reads the counts as "untouched".
                    return Ok(RollbackOutcome {
                        restored,
                        applied: false,
                        note: Some(faucet_core::rollback::UNDO_IN_PROGRESS_NOTE.into()),
                        ..Default::default()
                    });
                }
            }
            return self.rollback_overwrite(&mut conn, run_id, opts).await;
        }
        self.ensure_journal().await?;
        let mut tx = self.pool.begin().await.map_err(|e| sink_err("begin", e))?;
        let outcome = match opts.mode {
            RollbackMode::Append => self.rollback_append(&mut tx, run_id, opts).await?,
            RollbackMode::Upsert | RollbackMode::Overwrite => {
                self.rollback_upsert(&mut tx, run_id, opts).await?
            }
        };
        if outcome.applied && !opts.dry_run && outcome.note.is_none() {
            self.write_tombstone(
                &mut tx,
                run_id,
                &tombstone_key(&self.config.table_name),
                outcome.deleted,
                outcome.restored,
            )
            .await?;
        }
        if outcome.applied && !opts.dry_run {
            tx.commit().await.map_err(|e| sink_err("commit", e))?;
        } else {
            tx.rollback()
                .await
                .map_err(|e| sink_err("rollback tx", e))?;
        }
        Ok(outcome)
    }

    /// The tombstone rows of `run_id` for this table: the committed undo and
    /// the overwrite swap's "in progress" marker.
    async fn undo_tombstones(&self, run_id: &str) -> Result<Tombstones, FaucetError> {
        if !self
            .table_exists(faucet_core::rollback::RUN_JOURNAL_TABLE)
            .await?
        {
            return Ok(Tombstones::default());
        }
        let rows = sqlx::query(&journal_sql().select())
            .bind(run_id)
            .bind(TOMBSTONE_TABLE)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| sink_err("read tombstone", e))?;
        let (undone, undoing, restored) = (
            tombstone_key(&self.config.table_name),
            tombstone_undoing_key(&self.config.table_name),
            tombstone_restored_key(&self.config.table_name),
        );
        let mut out = Tombstones::default();
        for r in &rows {
            let key: String = r.get(0);
            let image: Option<String> = r.get(1);
            let counts = parse_tombstone_image(image.as_deref());
            if key == undone {
                out.undone = Some(counts);
            } else if key == undoing {
                out.undoing = Some(counts);
            } else if key == restored {
                out.restored = Some(counts);
            }
        }
        Ok(out)
    }

    /// Insert one tombstone row (`INSERT IGNORE`: a repeat is a no-op).
    async fn write_tombstone(
        &self,
        conn: &mut MySqlConnection,
        run_id: &str,
        key: &str,
        deleted: u64,
        restored: u64,
    ) -> Result<(), FaucetError> {
        sqlx::query(&journal_sql().insert(1))
            .bind(run_id)
            .bind(TOMBSTONE_TABLE)
            .bind(key)
            .bind(Some(tombstone_image(deleted, restored)))
            .execute(&mut *conn)
            .await
            .map_err(|e| sink_err("write tombstone", e))?;
        Ok(())
    }

    /// Drop one tombstone row by its key.
    async fn delete_tombstone(
        &self,
        conn: &mut MySqlConnection,
        run_id: &str,
        key: &str,
    ) -> Result<(), FaucetError> {
        let table = quote_ident_mysql(faucet_core::rollback::RUN_JOURNAL_TABLE);
        sqlx::query(&format!(
            "DELETE FROM {table} WHERE run_id = ? AND table_name = ? AND key_json = ?"
        ))
        .bind(run_id)
        .bind(TOMBSTONE_TABLE)
        .bind(key)
        .execute(&mut *conn)
        .await
        .map_err(|e| sink_err("drop tombstone", e))?;
        Ok(())
    }

    /// The swap's last step and the tombstone flip: `undone` first, then the
    /// `undoing` marker goes, so a crash between them still reads as done.
    async fn complete_undo(
        &self,
        conn: &mut MySqlConnection,
        run_id: &str,
        restored: u64,
    ) -> Result<(), FaucetError> {
        self.write_tombstone(
            &mut *conn,
            run_id,
            &tombstone_key(&self.config.table_name),
            0,
            restored,
        )
        .await?;
        self.delete_tombstone(
            &mut *conn,
            run_id,
            &tombstone_undoing_key(&self.config.table_name),
        )
        .await?;
        // The in-place undo's marker (absent for every other undo).
        self.delete_tombstone(
            &mut *conn,
            run_id,
            &tombstone_restored_key(&self.config.table_name),
        )
        .await
    }

    /// A retry that finds the in-place restore committed (the `restored`
    /// marker) with the kept table still there: drop it and record the undo.
    async fn finish_restored(
        &self,
        conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
        run_id: &str,
        restored: u64,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        if opts.dry_run {
            return Ok(RollbackOutcome {
                restored,
                applied: false,
                note: Some(faucet_core::rollback::UNDO_IN_PROGRESS_NOTE.into()),
                ..Default::default()
            });
        }
        let prev = quote_ident_mysql(&self.previous_table_name());
        sqlx::query(&format!("DROP TABLE IF EXISTS {prev}"))
            .execute(&mut **conn)
            .await
            .map_err(|e| sink_err("drop previous table", e))?;
        self.complete_undo(conn, run_id, restored).await?;
        Ok(RollbackOutcome {
            restored,
            applied: true,
            ..Default::default()
        })
    }

    /// A retry that finds the swap done (the kept table is gone, the `undoing`
    /// marker is there): drop the leftover old table and record the undo.
    async fn finish_undoing(
        &self,
        conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
        run_id: &str,
        restored: u64,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        if opts.dry_run {
            return Ok(RollbackOutcome {
                restored,
                applied: false,
                note: Some(faucet_core::rollback::UNDO_IN_PROGRESS_NOTE.into()),
                ..Default::default()
            });
        }
        let old = quote_ident_mysql(&self.old_table_name());
        sqlx::query(&format!("DROP TABLE IF EXISTS {old}"))
            .execute(&mut **conn)
            .await
            .map_err(|e| sink_err("drop old table", e))?;
        self.complete_undo(conn, run_id, restored).await?;
        Ok(RollbackOutcome {
            restored,
            applied: true,
            ..Default::default()
        })
    }

    async fn rollback_append(
        &self,
        conn: &mut MySqlConnection,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        let col = &opts.run_id_column;
        let columns = self.columns_of(&mut *conn, &self.config.table_name).await?;
        if !columns.iter().any(|c| c == col) {
            return Err(FaucetError::Sink(format!(
                "mysql rollback: table {} has no {col} column, so the run's rows cannot be \
                 identified (enable metadata_columns with run_id, or use the journal for upserts)",
                self.config.table_name
            )));
        }
        let sql = journal_sql();
        let table_ref = quote_ident_mysql(&self.config.table_name);
        let count: i64 = sqlx::query_scalar(&sql.count_by_run(&table_ref, col))
            .bind(run_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| sink_err("count run rows", e))?;
        if count == 0 {
            return Ok(RollbackOutcome::nothing("no rows carry this run id"));
        }
        if opts.dry_run {
            return Ok(RollbackOutcome {
                deleted: count as u64,
                applied: false,
                note: Some("dry run".into()),
                ..Default::default()
            });
        }
        let res = sqlx::query(&sql.delete_by_run(&table_ref, col))
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .map_err(|e| sink_err("delete run rows", e))?;
        Ok(RollbackOutcome {
            deleted: res.rows_affected(),
            applied: true,
            ..Default::default()
        })
    }

    async fn rollback_upsert(
        &self,
        conn: &mut MySqlConnection,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        if self.config.write.key.is_empty() {
            return Err(FaucetError::Sink(
                "mysql rollback: the sink config has no `key`, so journaled keys cannot be \
                 addressed"
                    .into(),
            ));
        }
        let entries = self.journal_entries(&mut *conn, run_id).await?;
        if entries.is_empty() {
            return Ok(RollbackOutcome::nothing(
                "no journal rows for this run (was `rollback.journal` enabled when it ran?)",
            ));
        }
        let mut conflicts = self
            .count_conflicts(&mut *conn, &entries, run_id, &opts.run_id_column)
            .await?;
        conflicts += self.count_vanished(&mut *conn, &entries, run_id).await?;
        if conflicts > 0 && !opts.force {
            return Ok(RollbackOutcome::blocked(conflicts));
        }
        let (deletes, restores) = plan_restore(&entries);
        if opts.dry_run {
            return Ok(RollbackOutcome {
                deleted: deletes.len() as u64,
                restored: restores.len() as u64,
                conflicts,
                applied: false,
                note: Some("dry run".into()),
            });
        }
        let key = &self.config.write.key;
        let tuples: Vec<faucet_core::KeyTuple> = deletes.iter().map(|e| e.tuple(key)).collect();
        let deleted = self.delete_by_keys(&mut *conn, &tuples).await? as u64;
        let restored = if restores.is_empty() {
            0
        } else {
            self.insert_auto_map_with_conflict(
                &mut *conn,
                &restores,
                Some(key),
                crate::config::BinaryEncoding::Base64,
            )
            .await? as u64
        };
        sqlx::query(&journal_sql().delete_table())
            .bind(run_id)
            .bind(&self.config.table_name)
            .execute(&mut *conn)
            .await
            .map_err(|e| sink_err("clear journal", e))?;
        Ok(RollbackOutcome {
            deleted,
            restored,
            conflicts,
            applied: true,
            note: None,
        })
    }

    /// Swap the kept previous table back with one atomic `RENAME TABLE`.
    async fn rollback_overwrite(
        &self,
        conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        if !self
            .table_exists_on(conn, &self.previous_table_name())
            .await?
        {
            return Err(FaucetError::Sink(format!(
                "mysql rollback: no previous copy {} of {} exists (was `rollback.keep_previous` \
                 enabled when the run overwrote it?)",
                self.previous_table_name(),
                self.config.table_name
            )));
        }
        let target = quote_ident_mysql(&self.config.table_name);
        let prev = quote_ident_mysql(&self.previous_table_name());
        let old = quote_ident_mysql(&self.old_table_name());
        let col = &opts.run_id_column;
        let columns = self.columns_of(conn, &self.config.table_name).await?;
        // The kept table is the image before the *latest* overwrite; if the
        // target no longer holds this run's rows, a later run replaced them.
        let conflicts: i64 = if columns.iter().any(|c| c == col) {
            sqlx::query_scalar(&format!(
                "SELECT count(*) FROM {target} WHERE NOT ({c} <=> ?)",
                c = quote_ident_mysql(col)
            ))
            .bind(run_id)
            .fetch_one(&mut **conn)
            .await
            .map_err(|e| sink_err("count conflicts", e))?
        } else {
            0
        };
        if conflicts > 0 && !opts.force {
            return Ok(RollbackOutcome::blocked(conflicts as u64));
        }
        let restored: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {prev}"))
            .fetch_one(&mut **conn)
            .await
            .map_err(|e| sink_err("count previous rows", e))?;
        // Replacing the rows of a table other tables reference would cascade
        // into, break or be blocked by them, as the overwrite commit refuses.
        let deps = crate::sink::table_dependents(conn, &self.config.table_name).await?;
        if !deps.referenced_by.is_empty() {
            return Err(crate::sink::referenced_overwrite_error(
                &self.config.table_name,
                &deps.referenced_by,
            ));
        }
        if opts.dry_run {
            return Ok(RollbackOutcome {
                restored: restored as u64,
                conflicts: conflicts as u64,
                applied: false,
                note: Some("dry run".into()),
                ..Default::default()
            });
        }
        // The swap is DDL, which auto-commits: record that it started, in a
        // statement of its own, so a retry knows to look at the tables.
        self.ensure_journal().await?;
        self.write_tombstone(
            conn,
            run_id,
            &tombstone_undoing_key(&self.config.table_name),
            0,
            restored as u64,
        )
        .await?;
        // A target with foreign keys or triggers gets its rows back in place,
        // keeping its definition (#789 SQL-108).
        if !deps.pinned.is_empty() {
            // The `restored` marker commits with the rows, so a crash before the
            // kept table is dropped never leaves the restored rows unmarked.
            let marker = crate::sink::TxStatement {
                sql: journal_sql().insert(1),
                binds: vec![
                    Some(run_id.to_string()),
                    Some(TOMBSTONE_TABLE.to_string()),
                    Some(tombstone_restored_key(&self.config.table_name)),
                    Some(tombstone_image(0, restored as u64)),
                ],
            };
            crate::sink::replace_rows_in_place_with(
                conn,
                &self.config.table_name,
                &self.previous_table_name(),
                &[marker],
            )
            .await?;
            sqlx::query(&format!("DROP TABLE IF EXISTS {prev}"))
                .execute(&mut **conn)
                .await
                .map_err(|e| sink_err("drop previous table", e))?;
            self.complete_undo(conn, run_id, restored as u64).await?;
            return Ok(RollbackOutcome {
                restored: restored as u64,
                conflicts: conflicts as u64,
                applied: true,
                ..Default::default()
            });
        }
        for stmt in [
            format!("DROP TABLE IF EXISTS {old}"),
            format!("RENAME TABLE {target} TO {old}, {prev} TO {target}"),
            format!("DROP TABLE IF EXISTS {old}"),
        ] {
            sqlx::query(&stmt)
                .execute(&mut **conn)
                .await
                .map_err(|e| sink_err("restore previous table", e))?;
        }
        self.complete_undo(conn, run_id, restored as u64).await?;
        Ok(RollbackOutcome {
            restored: restored as u64,
            conflicts: conflicts as u64,
            applied: true,
            ..Default::default()
        })
    }

    /// Drop the journal rows of `run_id` for this table.
    pub(crate) async fn forget_run_impl(&self, run_id: &str) -> Result<(), FaucetError> {
        self.ensure_journal().await?;
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| sink_err("acquire", e))?;
        sqlx::query(&journal_sql().delete_table())
            .bind(run_id)
            .bind(&self.config.table_name)
            .execute(&mut *conn)
            .await
            .map_err(|e| sink_err("forget run", e))?;
        // The undo's tombstone rows live exactly as long as the intent.
        sqlx::query(&journal_sql().delete_table())
            .bind(run_id)
            .bind(TOMBSTONE_TABLE)
            .execute(&mut *conn)
            .await
            .map_err(|e| sink_err("forget tombstone", e))?;
        Ok(())
    }

    /// Set (or clear) the exactly-once watermark for `scope`.
    pub(crate) async fn rewind_commit_token_impl(
        &self,
        scope: &str,
        token: Option<&str>,
    ) -> Result<(), FaucetError> {
        self.ensure_commit_table().await?;
        let t = quote_ident_mysql(faucet_core::idempotency::COMMIT_TOKEN_TABLE);
        let s = quote_ident_mysql(faucet_core::idempotency::COMMIT_TOKEN_SCOPE_COL);
        let k = quote_ident_mysql(faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL);
        match token {
            Some(token) => sqlx::query(&format!(
                "INSERT INTO {t} ({s}, {k}) VALUES (?, ?) ON DUPLICATE KEY UPDATE {k} = VALUES({k})"
            ))
            .bind(scope_key(scope))
            .bind(token)
            .execute(&self.pool)
            .await,
            None => {
                sqlx::query(&format!("DELETE FROM {t} WHERE {s} = ?"))
                    .bind(scope_key(scope))
                    .execute(&self.pool)
                    .await
            }
        }
        .map_err(|e| sink_err("rewind commit token", e))?;
        if let Some(legacy) = legacy_scope_key(scope) {
            sqlx::query(&format!("DELETE FROM {t} WHERE {s} = ?"))
                .bind(legacy)
                .execute(&self.pool)
                .await
                .map_err(|e| sink_err("rewind commit token", e))?;
        }
        Ok(())
    }

    /// The `mysql` source config that reads this destination back.
    pub(crate) fn readback_source_impl(&self) -> Option<(String, Value)> {
        if !self.rollback_supported() {
            return None;
        }
        Some((
            "mysql".to_string(),
            serde_json::json!({
                "connection_url": self.config.connection_url,
                "query": format!("SELECT * FROM {}", quote_ident_mysql(&self.config.table_name)),
                "max_connections": 2,
            }),
        ))
    }
}

/// `SELECT idx, <row json>` over a `UNION ALL` list of `(idx, key…)` joined
/// to the target, so each current row comes back tagged with the position of
/// the key that matched it.
fn positional_key_select(table_ref: &str, key: &[String], row_expr: &str, rows: usize) -> String {
    let keys: Vec<String> = (0..rows)
        .map(|idx| {
            let cells: Vec<String> = std::iter::once(format!("{idx} AS __faucet_idx"))
                .chain((0..key.len()).map(|i| format!("? AS __faucet_k{i}")))
                .collect();
            format!("SELECT {}", cells.join(", "))
        })
        .collect();
    let join: Vec<String> = key
        .iter()
        .enumerate()
        .map(|(i, k)| format!("t.{} = v.__faucet_k{i}", quote_ident_mysql(k)))
        .collect();
    format!(
        "SELECT v.__faucet_idx, {row_expr} AS row_json FROM ({}) AS v \
         JOIN {table_ref} AS t ON {}",
        keys.join(" UNION ALL "),
        join.join(" AND ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// C7: the guard empties the described-columns cache when it drops, so an
    /// overwrite swap or an ALTER never leaves stale types behind.
    #[test]
    fn the_journal_columns_guard_clears_the_cache_on_drop() {
        let cache = std::sync::Mutex::new(Some(vec![JournalColumn {
            name: "a".into(),
            data_type: "int".into(),
            extra: String::new(),
        }]));
        {
            let _guard = JournalColumnsGuard(&cache);
            assert!(cache.lock().unwrap().is_some());
        }
        assert!(cache.lock().unwrap().is_none());
    }

    #[test]
    fn row_json_expr_quotes_names_and_identifiers() {
        let col = |name: &str, data_type: &str, extra: &str| JournalColumn {
            name: name.into(),
            data_type: data_type.into(),
            extra: extra.into(),
        };
        assert_eq!(
            row_json_expr(&[col("id", "int", ""), col("o'k", "varchar", "")]),
            (
                "CAST(JSON_OBJECT(?, `id`, ?, `o'k`) AS CHAR)".to_string(),
                vec!["id".to_string(), "o'k".to_string()]
            )
        );
        assert_eq!(
            row_json_expr(&[
                col("b", "varbinary", ""),
                col("f", "bit", ""),
                col("d", "decimal", ""),
                col("g", "int", "STORED GENERATED"),
                col("ts", "timestamp", "DEFAULT_GENERATED"),
            ]),
            (
                "CAST(JSON_OBJECT(?, REPLACE(TO_BASE64(`b`), CHAR(10 USING ascii), ''), \
                 ?, CAST(`f` AS UNSIGNED), \
                 ?, CAST(`d` AS CHAR), ?, `ts`) AS CHAR)"
                    .to_string(),
                vec!["b".into(), "f".into(), "d".into(), "ts".into()]
            )
        );
    }

    #[test]
    fn journal_column_names_are_bound_not_spliced() {
        let col = |name: &str| JournalColumn {
            name: name.into(),
            data_type: "varchar".into(),
            extra: String::new(),
        };
        let (expr, names) = row_json_expr(&[col("a\\"), col("b', 1) -- ")]);
        assert_eq!(expr, "CAST(JSON_OBJECT(?, `a\\`, ?, `b', 1) -- `) AS CHAR)");
        assert_eq!(names, vec!["a\\".to_string(), "b', 1) -- ".to_string()]);
    }

    #[test]
    fn journal_ddl_uses_mysql_spellings() {
        let sql = journal_sql();
        assert!(
            sql.create().contains("before_json LONGTEXT"),
            "{}",
            sql.create()
        );
        assert!(
            sql.create()
                .contains("PRIMARY KEY (run_id, table_name, key_hash)"),
            "{}",
            sql.create()
        );
        assert!(sql.create().contains("SHA2(key_json, 256)"));
        assert!(
            sql.insert(1).starts_with("INSERT IGNORE INTO"),
            "{}",
            sql.insert(1)
        );
        assert!(sql.insert(2).ends_with("(?, ?, ?, ?), (?, ?, ?, ?)"));
    }
}

/// Clears the journal-columns cache when dropped (see
/// `invalidating_journal_columns`).
pub(crate) struct JournalColumnsGuard<'a>(&'a std::sync::Mutex<Option<Vec<JournalColumn>>>);

impl Drop for JournalColumnsGuard<'_> {
    fn drop(&mut self) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}
