//! Run rollback for the PostgreSQL sink (#706): the before-image journal
//! written alongside upserts/deletes, the kept previous table of an overwrite,
//! and the per-mode undo.
//!
//! Every undo is one transaction — Postgres runs `TRUNCATE` and DDL
//! transactionally, so a failure mid-restore leaves the destination exactly as
//! it was. The conflict guard reads the run-id column the metadata decorator
//! stamps: a journaled key whose current row carries a *different* run id was
//! changed by a later run and blocks the rollback unless `force` is set.

use crate::config::PostgresColumnMapping;
use crate::sink::{
    PostgresDriver, bootstrap_lock_key, pg_bind_text_with, qualified_table_ref, run_bootstrap_ddl,
};
use faucet_common_sql::SqlDialect;
use faucet_common_sql::dialects::Postgres;
use faucet_core::FaucetError;
use faucet_core::rollback::{
    JournalEntry, JournalSql, RollbackMode, RollbackOptions, RollbackOutcome, TOMBSTONE_TABLE,
    already_undone, key_json, parse_tombstone_image, plan_keys, plan_restore, tombstone_image,
    tombstone_key,
};
use faucet_core::util::quote_ident;
use serde_json::Value;
use sqlx::Row;

const MAX_PG_PARAMS: usize = 65535;

/// The journal column marking rows written with a UTC clock (`NULL`: a row
/// journaled before the marker, whose clock zone is unknown).
const CLOCK_BASIS_COLUMN: &str = "utc_basis";

fn journal_sql() -> JournalSql {
    Postgres
        .journal_sql()
        .expect("the postgres dialect journals")
}

fn sink_err(context: &str, e: impl std::fmt::Display) -> FaucetError {
    FaucetError::Sink(format!("postgres rollback: {context}: {e}"))
}

impl PostgresDriver {
    /// `<table>__faucet_prev` — the replaced table an overwrite keeps.
    pub(crate) fn previous_table_name(&self) -> String {
        crate::sink::derived_table_name(
            &self.config.table_name,
            faucet_core::rollback::PREVIOUS_TABLE_SUFFIX,
        )
    }

    fn target_ref(&self) -> String {
        qualified_table_ref(self.config.schema.as_deref(), &self.config.table_name)
    }

    fn previous_ref(&self) -> String {
        qualified_table_ref(self.config.schema.as_deref(), &self.previous_table_name())
    }

    /// The journal lives next to the target (same schema), so one database
    /// can hold several journaled destinations.
    fn journal_ref(&self) -> String {
        qualified_table_ref(
            self.config.schema.as_deref(),
            faucet_core::rollback::RUN_JOURNAL_TABLE,
        )
    }

    /// Create the journal when it is missing. The existence probe comes first
    /// so the bootstrap lock — held to the caller's commit when `conn` is in a
    /// transaction — is only ever taken by the first journaled write (#828).
    async fn ensure_journal(&self, conn: &mut sqlx::PgConnection) -> Result<(), FaucetError> {
        let exists: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
            .bind(self.journal_ref())
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| sink_err("probe journal", e))?;
        if exists.is_some() {
            self.ensure_utc_default(conn).await;
            return Ok(());
        }
        let sql = journal_sql().create().replace(
            &quote_ident(faucet_core::rollback::RUN_JOURNAL_TABLE),
            &self.journal_ref(),
        );
        run_bootstrap_ddl(
            &mut *conn,
            &bootstrap_lock_key(self.config.schema.as_deref()),
            &[sql],
        )
        .await
        .map_err(|e| sink_err("create journal", e))?;
        self.ensure_utc_default(conn).await;
        Ok(())
    }

    /// Whether the journal carries the clock-basis marker column.
    async fn journal_has_basis(&self, conn: &mut sqlx::PgConnection) -> Result<bool, FaucetError> {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = $1::regclass \
             AND attname = $2 AND NOT attisdropped)",
        )
        .bind(self.journal_ref())
        .bind(CLOCK_BASIS_COLUMN)
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| sink_err("probe the journal's clock marker", e))
    }

    /// A journal created by an earlier release stamps `recorded_at` in the
    /// session's zone. Switch its default to UTC once, and add the
    /// [`CLOCK_BASIS_COLUMN`] marker (default `TRUE`, `NULL` for every row
    /// already there) so the conflict check knows which rows carry a clock of
    /// unknown zone and never orders them by time against newer rows. The
    /// probes come first and each `ALTER` runs only when needed, under a short
    /// `lock_timeout`; a failure (no privilege, a busy table) is logged and the
    /// run goes on: without the marker the conflict check counts every other
    /// run that journaled a key (CORE-DATA-L14).
    async fn ensure_utc_default(&self, conn: &mut sqlx::PgConnection) {
        let current: Result<Option<String>, _> = sqlx::query_scalar(
            "SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d \
             JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum \
             WHERE d.adrelid = $1::regclass AND a.attname = 'recorded_at'",
        )
        .bind(self.journal_ref())
        .fetch_optional(&mut *conn)
        .await;
        let needs_utc = match current {
            Ok(Some(default)) => !default.to_ascii_uppercase().contains("UTC"),
            Ok(None) => false,
            Err(e) => {
                tracing::warn!(error = %e, "could not read the rollback journal's clock default");
                false
            }
        };
        let needs_marker = !self.journal_has_basis(&mut *conn).await.unwrap_or(true);
        if !needs_utc && !needs_marker {
            return;
        }
        let journal = self.journal_ref();
        let mut alters = Vec::new();
        // Old rows stay NULL: the marker is added without a default first.
        if needs_marker {
            alters.push(format!(
                "ALTER TABLE {journal} ADD COLUMN IF NOT EXISTS {CLOCK_BASIS_COLUMN} BOOLEAN"
            ));
            alters.push(format!(
                "ALTER TABLE {journal} ALTER COLUMN {CLOCK_BASIS_COLUMN} SET DEFAULT TRUE"
            ));
        }
        if needs_utc {
            alters.push(format!(
                "ALTER TABLE {journal} ALTER COLUMN recorded_at SET DEFAULT \
                 (now() AT TIME ZONE 'UTC')"
            ));
        }
        let done = async {
            sqlx::query("SET lock_timeout = '3s'")
                .execute(&mut *conn)
                .await?;
            let mut r = Ok(());
            for alter in &alters {
                if let Err(e) = sqlx::query(alter).execute(&mut *conn).await {
                    r = Err(e);
                    break;
                }
            }
            sqlx::query("RESET lock_timeout")
                .execute(&mut *conn)
                .await?;
            r
        }
        .await;
        match done {
            Ok(()) => tracing::warn!(
                "the rollback journal now stamps UTC and marks its clock basis; entries journaled \
                 before this release carry the writing session's zone, so an upsert rollback \
                 treats a key they share with another run as a conflict (blocked unless \
                 `--force`) instead of ordering them by time"
            ),
            Err(e) => tracing::warn!(
                error = %e,
                "could not switch the rollback journal's clock to UTC; an upsert rollback treats \
                 every key another run journaled as a conflict until it can"
            ),
        }
    }

    /// Record the pre-run image of every key `plan` touches, on `conn`
    /// (inside the caller's transaction). A key the run already journaled is
    /// skipped — the first page to touch a key holds its true before-image; a
    /// key with no current row is journaled with a null image so the restore
    /// deletes it.
    pub(crate) async fn journal_plan(
        &self,
        conn: &mut sqlx::PgConnection,
        plan: &faucet_core::WritePlan,
        run_id: &str,
    ) -> Result<(), FaucetError> {
        let key = &self.config.write.key;
        let keys = plan_keys(plan, key);
        if keys.is_empty() {
            return Ok(());
        }
        self.ensure_journal(&mut *conn).await?;
        let table_ref = self.target_ref();
        let udts: std::collections::HashMap<String, String> = self
            .discover_columns(&mut *conn, &table_ref)
            .await?
            .into_iter()
            .collect();
        let key_udts: Vec<String> = key
            .iter()
            .map(|k| udts.get(k).cloned().unwrap_or_else(|| "text".to_string()))
            .collect();
        let sql = journal_sql();

        // The journal insert binds four values per key (#789 SQL-80).
        let per = (MAX_PG_PARAMS / key.len().max(4)).max(1);
        for chunk in keys.chunks(per) {
            // 1) Current rows for the chunk's keys, as JSON, attributed to each
            // key by its position: re-deriving the key from the row's text
            // misses a row whose stored form differs from the record's (an
            // uppercase UUID, a padded number), and a missed row would be
            // journaled as created by the run and deleted on rollback
            // (#789 SQL-32).
            let select = positional_key_select(&table_ref, key, &key_udts, chunk.len());
            let mut q = sqlx::query_as::<_, (i32, String)>(&select);
            for kt in chunk {
                for ((_, v), udt) in kt.0.iter().zip(key_udts.iter()) {
                    q = q.bind(
                        pg_bind_text_with(Some(v), udt, self.config.binary_encoding).map_err(
                            |e| FaucetError::Sink(format!("rollback journal: key column: {e}")),
                        )?,
                    );
                }
            }
            let rows = q
                .fetch_all(&mut *conn)
                .await
                .map_err(|e| sink_err("read before-images", e))?;
            let mut before: std::collections::HashMap<usize, String> =
                std::collections::HashMap::with_capacity(rows.len());
            for (idx, text) in rows {
                if let Ok(idx) = usize::try_from(idx) {
                    before.insert(idx, text);
                }
            }

            // 2) One journal row per key (null image = the run created it).
            let insert = sql.insert(chunk.len()).replace(
                &quote_ident(faucet_core::rollback::RUN_JOURNAL_TABLE),
                &self.journal_ref(),
            );
            let insert = cast_journal_placeholders(&insert, chunk.len());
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
        conn: &mut sqlx::PgConnection,
        run_id: &str,
    ) -> Result<Vec<JournalEntry>, FaucetError> {
        let select = journal_sql().select().replace(
            &quote_ident(faucet_core::rollback::RUN_JOURNAL_TABLE),
            &self.journal_ref(),
        );
        let rows = sqlx::query(&select)
            .bind(run_id)
            .bind(&self.config.table_name)
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| sink_err("read journal", e))?;
        rows.iter()
            .map(|r| {
                let key: String = r.get(0);
                let before: Option<Value> = r.try_get(1).map_err(|e| sink_err("journal row", e))?;
                let before_text = before.map(|v| v.to_string());
                JournalEntry::decode(&key, before_text.as_deref())
            })
            .collect()
    }

    /// Whether `column` exists on the target (the run-id column may be absent
    /// when the run was not stamped).
    async fn has_column(
        &self,
        conn: &mut sqlx::PgConnection,
        column: &str,
    ) -> Result<bool, FaucetError> {
        let cols = self
            .discover_columns(&mut *conn, &self.target_ref())
            .await?;
        Ok(cols.iter().any(|(c, _)| c == column))
    }

    /// Journaled keys whose current row was written by another run since.
    async fn count_conflicts(
        &self,
        conn: &mut sqlx::PgConnection,
        entries: &[JournalEntry],
        run_id: &str,
        run_col: &str,
    ) -> Result<u64, FaucetError> {
        if entries.is_empty() || !self.has_column(&mut *conn, run_col).await? {
            return Ok(0);
        }
        let entries: Vec<&JournalEntry> = entries.iter().collect();
        self.count_rows_for(conn, &entries, Some((run_id, run_col)))
            .await
    }

    /// Journaled keys with a before-image whose row is gone and which another
    /// run journaled later: such a key was deleted by that run, and restoring
    /// the before-image would resurrect it.
    async fn count_vanished(
        &self,
        conn: &mut sqlx::PgConnection,
        entries: &[JournalEntry],
        run_id: &str,
    ) -> Result<u64, FaucetError> {
        let restorable = faucet_core::rollback::restorable(entries);
        if restorable.is_empty() {
            return Ok(0);
        }
        // Rows journaled before the clock switched to UTC carry an unknown
        // zone: they are ordered by the marker column, never by the clock. A
        // journal without the marker (its ALTER was refused) cannot order any
        // run by time, so any other run that touched a key counts.
        let by = if self.journal_has_basis(&mut *conn).await? {
            faucet_core::rollback::LaterKeys::ClockOrUnknownBasis(CLOCK_BASIS_COLUMN)
        } else {
            faucet_core::rollback::LaterKeys::AnyRun
        };
        let select = journal_sql().later_matching_keys_by(by).replace(
            &quote_ident(faucet_core::rollback::RUN_JOURNAL_TABLE),
            &self.journal_ref(),
        );
        let later: Vec<String> = sqlx::query_scalar(&select)
            .bind(&self.config.table_name)
            .bind(run_id)
            .bind(run_id)
            .bind(&self.config.table_name)
            .bind(run_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| sink_err("read later journals", e))?;
        let restorable =
            faucet_core::rollback::touched_later(&restorable, &later, &self.config.write.key);
        if restorable.is_empty() {
            return Ok(0);
        }
        let present = self.count_rows_for(conn, &restorable, None).await?;
        Ok((restorable.len() as u64).saturating_sub(present))
    }

    /// Rows matching the journaled keys, optionally only those whose run-id
    /// column is not `run_id`.
    async fn count_rows_for(
        &self,
        conn: &mut sqlx::PgConnection,
        entries: &[&JournalEntry],
        other_run: Option<(&str, &str)>,
    ) -> Result<u64, FaucetError> {
        let key = &self.config.write.key;
        let table_ref = self.target_ref();
        let udts: std::collections::HashMap<String, String> = self
            .discover_columns(&mut *conn, &table_ref)
            .await?
            .into_iter()
            .collect();
        let key_udts: Vec<String> = key
            .iter()
            .map(|k| udts.get(k).cloned().unwrap_or_else(|| "text".to_string()))
            .collect();
        let sql = journal_sql();
        let per = ((MAX_PG_PARAMS - 1) / key.len().max(1)).max(1);
        let mut total = 0u64;
        for chunk in entries.chunks(per) {
            let (predicate, next) = sql.keys_in(key, chunk.len(), 0);
            let predicate = cast_key_placeholders(&predicate, &key_udts, key.len());
            let count_sql = match other_run {
                Some((_, run_col)) => format!(
                    "SELECT count(*) FROM {table_ref} WHERE {predicate} AND {c} IS DISTINCT FROM ${n}",
                    c = quote_ident(run_col),
                    n = next + 1
                ),
                None => format!("SELECT count(*) FROM {table_ref} WHERE {predicate}"),
            };
            let tuples: Vec<_> = chunk.iter().map(|e| e.tuple(key)).collect();
            let mut q = sqlx::query_scalar::<_, i64>(&count_sql);
            for e in &tuples {
                for ((_, v), udt) in e.0.iter().zip(key_udts.iter()) {
                    q = q.bind(
                        pg_bind_text_with(Some(v), udt, self.config.binary_encoding).map_err(
                            |e| FaucetError::Sink(format!("rollback journal: key column: {e}")),
                        )?,
                    );
                }
            }
            if let Some((run_id, _)) = other_run {
                q = q.bind(run_id);
            }
            total += q
                .fetch_one(&mut *conn)
                .await
                .map_err(|e| sink_err("count conflicts", e))? as u64;
        }
        Ok(total)
    }

    pub(crate) fn rollback_supported(&self) -> bool {
        matches!(self.config.column_mapping, PostgresColumnMapping::AutoMap)
    }

    pub(crate) async fn rollback_run_impl(
        &self,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        if !self.rollback_supported() {
            return Err(FaucetError::Sink(
                "postgres rollback requires column_mapping: auto_map".into(),
            ));
        }
        // A committed undo left a tombstone (written in its own transaction):
        // a repeat answers from it and touches nothing, so a retry after a
        // failure between the undo and the state rewind never depends on
        // finding the rows gone, or the kept previous table still there.
        if let Some((deleted, restored)) = self.undo_tombstone(run_id).await? {
            return Ok(already_undone(deleted, restored));
        }
        if !self.table_exists(&self.config.table_name).await? {
            return Ok(RollbackOutcome::nothing(format!(
                "table {} does not exist",
                self.config.table_name
            )));
        }
        if !opts.dry_run {
            // The journal is created outside the undo transaction, so the
            // transaction holds only the tombstone write.
            let mut conn = self
                .pool
                .acquire()
                .await
                .map_err(|e| sink_err("acquire", e))?;
            self.ensure_journal(&mut conn).await?;
        }
        let mut tx = self.pool.begin().await.map_err(|e| sink_err("begin", e))?;
        let outcome = match opts.mode {
            RollbackMode::Append => self.rollback_append(&mut tx, run_id, opts).await?,
            RollbackMode::Upsert => self.rollback_upsert(&mut tx, run_id, opts).await?,
            RollbackMode::Overwrite => self.rollback_overwrite(&mut tx, run_id, opts).await?,
        };
        if outcome.applied && !opts.dry_run && outcome.note.is_none() {
            self.write_tombstone(&mut tx, run_id, &outcome).await?;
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

    /// What a committed undo of `run_id` against this table did, when its
    /// tombstone exists.
    async fn undo_tombstone(&self, run_id: &str) -> Result<Option<(u64, u64)>, FaucetError> {
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| sink_err("acquire", e))?;
        let exists: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
            .bind(self.journal_ref())
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| sink_err("probe journal", e))?;
        if exists.is_none() {
            return Ok(None);
        }
        let select = journal_sql().select().replace(
            &quote_ident(faucet_core::rollback::RUN_JOURNAL_TABLE),
            &self.journal_ref(),
        );
        let want = tombstone_key(&self.config.table_name);
        let rows = sqlx::query(&select)
            .bind(run_id)
            .bind(TOMBSTONE_TABLE)
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| sink_err("read tombstone", e))?;
        for r in &rows {
            let key: String = r.get(0);
            if key == want {
                let image: Option<Value> =
                    r.try_get(1).map_err(|e| sink_err("tombstone row", e))?;
                return Ok(Some(parse_tombstone_image(
                    image.map(|v| v.to_string()).as_deref(),
                )));
            }
        }
        Ok(None)
    }

    /// Record, inside the undo transaction, that this undo committed.
    async fn write_tombstone(
        &self,
        conn: &mut sqlx::PgConnection,
        run_id: &str,
        outcome: &RollbackOutcome,
    ) -> Result<(), FaucetError> {
        let insert = journal_sql().insert(1).replace(
            &quote_ident(faucet_core::rollback::RUN_JOURNAL_TABLE),
            &self.journal_ref(),
        );
        let insert = cast_journal_placeholders(&insert, 1);
        sqlx::query(&insert)
            .bind(run_id)
            .bind(TOMBSTONE_TABLE)
            .bind(tombstone_key(&self.config.table_name))
            .bind(Some(tombstone_image(outcome.deleted, outcome.restored)))
            .execute(&mut *conn)
            .await
            .map_err(|e| sink_err("write tombstone", e))?;
        Ok(())
    }

    async fn rollback_append(
        &self,
        conn: &mut sqlx::PgConnection,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        let col = &opts.run_id_column;
        if !self.has_column(&mut *conn, col).await? {
            return Err(FaucetError::Sink(format!(
                "postgres rollback: table {} has no {col} column, so the run's rows cannot be \
                 identified (enable metadata_columns with run_id, or use the journal for upserts)",
                self.config.table_name
            )));
        }
        let sql = journal_sql();
        let table_ref = self.target_ref();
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
        conn: &mut sqlx::PgConnection,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        if self.config.write.key.is_empty() {
            return Err(FaucetError::Sink(
                "postgres rollback: the sink config has no `key`, so journaled keys cannot be \
                 addressed"
                    .into(),
            ));
        }
        self.ensure_journal(&mut *conn).await?;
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
            self.restore_images(&mut *conn, run_id, &restores).await?
        };
        let delete_journal = journal_sql().delete_table().replace(
            &quote_ident(faucet_core::rollback::RUN_JOURNAL_TABLE),
            &self.journal_ref(),
        );
        sqlx::query(&delete_journal)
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

    async fn rollback_overwrite(
        &self,
        conn: &mut sqlx::PgConnection,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        if !self.table_exists(&self.previous_table_name()).await? {
            return Err(FaucetError::Sink(format!(
                "postgres rollback: no previous copy {} of {} exists (was `rollback.keep_previous` \
                 enabled when the run overwrote it?)",
                self.previous_table_name(),
                self.config.table_name
            )));
        }
        let target = self.target_ref();
        let prev = self.previous_ref();
        let col = &opts.run_id_column;
        // A scoped (windowed) overwrite replaced only its window: the rows
        // outside it carry earlier runs' ids and are not this run's to undo,
        // so the guard and the restore cover the window alone.
        let window = self
            .config
            .scope
            .as_ref()
            .map(|scope| scope.render_where_literal(&quote_ident(scope.column())));
        let in_window = window
            .as_deref()
            .map(|w| format!(" AND ({w})"))
            .unwrap_or_default();
        let where_window = window
            .as_deref()
            .map(|w| format!(" WHERE {w}"))
            .unwrap_or_default();
        // The kept copy is the image before the *latest* overwrite; if the
        // target no longer holds this run's rows, a later run replaced them.
        let conflicts: i64 = if self.has_column(&mut *conn, col).await? {
            sqlx::query_scalar(&format!(
                "SELECT count(*) FROM {target} WHERE {c} IS DISTINCT FROM $1{in_window}",
                c = quote_ident(col)
            ))
            .bind(run_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| sink_err("count conflicts", e))?
        } else {
            0
        };
        if conflicts > 0 && !opts.force {
            return Ok(RollbackOutcome::blocked(conflicts as u64));
        }
        let restored: i64 =
            sqlx::query_scalar(&format!("SELECT count(*) FROM {prev}{where_window}"))
                .fetch_one(&mut *conn)
                .await
                .map_err(|e| sink_err("count previous rows", e))?;
        if opts.dry_run {
            return Ok(RollbackOutcome {
                restored: restored as u64,
                conflicts: conflicts as u64,
                applied: false,
                note: Some("dry run".into()),
                ..Default::default()
            });
        }
        // Columns the kept copy has that the target can take: the target may
        // have gained columns since (schema evolution), and generated columns
        // are recomputed rather than written (#789 SQL-107).
        let kept: Vec<String> = self
            .discover_columns(&mut *conn, &prev)
            .await?
            .into_iter()
            .map(|(c, _)| c)
            .collect();
        let roles = crate::sink::column_roles(&mut *conn, &target).await?;
        let clear = match &window {
            Some(pred) => vec![format!("DELETE FROM {target} WHERE {pred}")],
            None => crate::sink::clear_statements(
                &target,
                &crate::sink::referencing_foreign_keys(&mut *conn, &target).await?,
            )?,
        };
        let copy = roles.copy_statements(&target, &prev, window.as_deref(), |c| {
            kept.iter().any(|k| k == c)
        });
        let statements = clear
            .into_iter()
            .chain(copy)
            .chain([format!("DROP TABLE {prev}")]);
        for stmt in statements {
            sqlx::query(&stmt)
                .execute(&mut *conn)
                .await
                .map_err(|e| sink_err("restore previous table", e))?;
        }
        Ok(RollbackOutcome {
            restored: restored as u64,
            conflicts: conflicts as u64,
            applied: true,
            ..Default::default()
        })
    }

    /// Re-insert the journaled before-images of `run_id` server-side: each
    /// image is expanded with `jsonb_populate_record` into the target's row
    /// type, so NUMERIC, timestamps and nested JSON come back exactly instead
    /// of passing through an `f64` (#789 SQL-49). Generated columns are left
    /// to the database; identity values are restored as they were.
    async fn restore_images(
        &self,
        conn: &mut sqlx::PgConnection,
        run_id: &str,
        images: &[Value],
    ) -> Result<u64, FaucetError> {
        let target = self.target_ref();
        let roles = crate::sink::column_roles(&mut *conn, &target).await?;
        let columns: Vec<String> = roles
            .insertable
            .into_iter()
            .filter(|c| {
                images
                    .iter()
                    .any(|img| img.as_object().is_some_and(|o| o.contains_key(c)))
            })
            .collect();
        if columns.is_empty() {
            return Ok(0);
        }
        let sql = restore_from_journal_sql(
            &target,
            &self.journal_ref(),
            &columns,
            &self.config.write.key,
        );
        let res = sqlx::query(&sql)
            .bind(run_id)
            .bind(&self.config.table_name)
            .execute(&mut *conn)
            .await
            .map_err(|e| sink_err("restore before-images", e))?;
        Ok(res.rows_affected())
    }

    /// Drop the journal rows of `run_id` for this table.
    pub(crate) async fn forget_run_impl(&self, run_id: &str) -> Result<(), FaucetError> {
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| sink_err("acquire", e))?;
        self.ensure_journal(&mut conn).await?;
        let delete_journal = journal_sql().delete_table().replace(
            &quote_ident(faucet_core::rollback::RUN_JOURNAL_TABLE),
            &self.journal_ref(),
        );
        sqlx::query(&delete_journal)
            .bind(run_id)
            .bind(&self.config.table_name)
            .execute(&mut *conn)
            .await
            .map_err(|e| sink_err("forget run", e))?;
        // The undo's tombstone lives exactly as long as the intent.
        sqlx::query(&delete_journal)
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
        match token {
            Some(token) => {
                sqlx::query(&Postgres.commit_token_upsert_sql())
                    .bind(scope)
                    .bind(token)
                    .execute(&self.pool)
                    .await
            }
            None => {
                sqlx::query(&Postgres.commit_token_delete_sql())
                    .bind(scope)
                    .execute(&self.pool)
                    .await
            }
        }
        .map_err(|e| sink_err("rewind commit token", e))?;
        Ok(())
    }

    /// The `postgres` source config that reads this destination back.
    pub(crate) fn readback_source_impl(&self) -> Option<(String, Value)> {
        if !self.rollback_supported() {
            return None;
        }
        Some((
            "postgres".to_string(),
            serde_json::json!({
                "connection_url": self.config.connection_url,
                "query": format!("SELECT * FROM {}", self.target_ref()),
                "max_connections": 2,
            }),
        ))
    }

    /// Inside the overwrite swap: keep a copy of the target as
    /// `<table>__faucet_prev` (replacing an older copy) before it is cleared.
    pub(crate) async fn keep_previous_copy(
        &self,
        conn: &mut sqlx::PgConnection,
    ) -> Result<(), FaucetError> {
        let target = self.target_ref();
        let prev = self.previous_ref();
        for stmt in [
            format!("DROP TABLE IF EXISTS {prev}"),
            format!("CREATE TABLE {prev} AS SELECT * FROM {target}"),
        ] {
            sqlx::query(&stmt)
                .execute(&mut *conn)
                .await
                .map_err(|e| sink_err("keep previous copy", e))?;
        }
        Ok(())
    }
}

/// Postgres binds every key value as text; `(k) IN (($1, $2), …)` needs each
/// placeholder cast to its column's type. Rewrites `$n` → `$n::udt` in a
/// `keys_in` predicate, cycling through the key columns' types.
fn cast_key_placeholders(predicate: &str, key_udts: &[String], key_len: usize) -> String {
    let mut out = String::with_capacity(predicate.len() + key_udts.len() * 8);
    let mut chars = predicate.chars().peekable();
    let mut idx = 0usize;
    while let Some(c) = chars.next() {
        out.push(c);
        if c == '$' {
            let mut digits = String::new();
            while let Some(d) = chars.peek().filter(|d| d.is_ascii_digit()) {
                digits.push(*d);
                chars.next();
            }
            out.push_str(&digits);
            if !digits.is_empty() {
                let cast = Postgres.placeholder(0, Some(&key_udts[idx % key_len.max(1)]));
                out.push_str(&cast["$0".len()..]);
                idx += 1;
            }
        }
    }
    out
}

/// `SELECT idx, row_to_json(t)` over a `VALUES (idx, key…)` list joined to
/// the target, so each current row comes back tagged with the position of the
/// key that matched it.
fn positional_key_select(
    table_ref: &str,
    key: &[String],
    key_udts: &[String],
    rows: usize,
) -> String {
    let mut values = Vec::with_capacity(rows);
    let mut p = 1;
    for idx in 0..rows {
        let mut cells = vec![idx.to_string()];
        for udt in key_udts {
            cells.push(Postgres.placeholder(p, Some(udt)));
            p += 1;
        }
        values.push(format!("({})", cells.join(", ")));
    }
    let names: Vec<String> = std::iter::once("__faucet_idx".to_string())
        .chain((0..key.len()).map(|i| format!("__faucet_k{i}")))
        .collect();
    let join: Vec<String> = key
        .iter()
        .enumerate()
        .map(|(i, k)| format!("t.{} = v.__faucet_k{i}", quote_ident(k)))
        .collect();
    format!(
        "SELECT v.__faucet_idx, row_to_json(t)::text FROM (VALUES {}) AS v({}) \
         JOIN {table_ref} AS t ON {}",
        values.join(", "),
        names.join(", "),
        join.join(" AND ")
    )
}

/// `INSERT … SELECT` of every journaled image of one run (`$1` run id, `$2`
/// table name) through `jsonb_populate_record(NULL::<target>, image)`,
/// upserting by `key`.
fn restore_from_journal_sql(
    target: &str,
    journal: &str,
    columns: &[String],
    key: &[String],
) -> String {
    let cols = columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let picked = columns
        .iter()
        .map(|c| format!("r.{}", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "INSERT INTO {target} ({cols}) OVERRIDING SYSTEM VALUE SELECT {picked} FROM {journal} j \
         CROSS JOIN LATERAL jsonb_populate_record(NULL::{target}, j.before_json) r \
         WHERE j.run_id = $1 AND j.table_name = $2 AND j.before_json IS NOT NULL {}",
        crate::sink::on_conflict_clause(key, columns)
    )
}

/// The journal insert binds `before_json` as text; cast it to `jsonb`.
fn cast_journal_placeholders(insert: &str, rows: usize) -> String {
    let mut out = insert.to_string();
    for row in 0..rows {
        let n = row * 4 + 4;
        out = out.replacen(&format!("${n})"), &format!("${n}::jsonb)"), 1);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_select_quotes_type_names_that_need_it() {
        let sql = positional_key_select(
            "\"t\"",
            &["id".into(), "kind".into()],
            &["int4".into(), "Kind Enum".into()],
            1,
        );
        assert!(sql.contains("(0, $1::int4, $2::\"Kind Enum\")"), "{sql}");
        let (pred, _) = journal_sql().keys_in(&["a".into()], 1, 0);
        let cast = cast_key_placeholders(&pred, &["My\"Type".into()], 1);
        assert!(cast.ends_with("(($1::\"My\"\"Type\"))"), "{cast}");
    }

    #[test]
    fn key_placeholders_get_column_casts() {
        let (pred, _) = journal_sql().keys_in(&["a".into(), "b".into()], 2, 0);
        let cast = cast_key_placeholders(&pred, &["int4".into(), "text".into()], 2);
        assert_eq!(
            cast,
            "(\"a\", \"b\") IN (($1::int4, $2::text), ($3::int4, $4::text))"
        );
    }

    #[test]
    fn restore_expands_images_into_the_row_type() {
        let sql = restore_from_journal_sql(
            "\"s\".\"t\"",
            "\"s\".\"_faucet_run_journal\"",
            &["id".into(), "amount".into()],
            &["id".into()],
        );
        assert!(
            sql.starts_with(
                "INSERT INTO \"s\".\"t\" (\"id\", \"amount\") OVERRIDING SYSTEM VALUE \
                 SELECT r.\"id\", r.\"amount\" FROM \"s\".\"_faucet_run_journal\" j"
            ),
            "{sql}"
        );
        assert!(sql.contains("jsonb_populate_record(NULL::\"s\".\"t\", j.before_json) r"));
        assert!(sql.contains("ON CONFLICT"), "{sql}");
    }

    #[test]
    fn journal_insert_casts_the_image_to_jsonb() {
        let sql = cast_journal_placeholders(&journal_sql().insert(2), 2);
        assert!(
            sql.contains("($1, $2, $3, $4::jsonb), ($5, $6, $7, $8::jsonb)"),
            "{sql}"
        );
        assert!(sql.ends_with(" ON CONFLICT DO NOTHING"));
    }
}
