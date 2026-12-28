//! Run rollback for the SQLite sink (#706): the before-image journal written
//! alongside upserts/deletes, the kept previous table of an overwrite, and the
//! per-mode undo. Every undo runs in one `BEGIN IMMEDIATE` transaction, so a
//! failure mid-restore leaves the destination exactly as it was.

use crate::config::SqliteColumnMapping;
use crate::sink::quote_ident_sqlite;
use crate::sink::{BEGIN_WRITE, SqliteDriver};
use faucet_core::FaucetError;
use faucet_core::rollback::{
    JournalEntry, JournalSql, RollbackMode, RollbackOptions, RollbackOutcome, canonical_key,
    key_json, plan_restore,
};
use serde_json::Value;
use sqlx::Row;

type Tx<'c> = sqlx::Transaction<'c, sqlx::Sqlite>;

/// SQLite's default bind-variable ceiling.
const MAX_SQLITE_PARAMS: usize = 32766;

/// SQLite's default ceiling on the terms of one compound `SELECT`.
const MAX_COMPOUND_TERMS: usize = 500;

/// What the rows matching one journaled key say about it: whether any row
/// matches, and whether one of them still carries the run being undone.
#[derive(Debug, Clone, Copy, Default)]
struct Reach {
    any: bool,
    mine: bool,
}

fn journal_sql() -> JournalSql {
    faucet_common_sql::SqlDialect::journal_sql(&faucet_common_sql::dialects::Sqlite)
        .expect("the sqlite dialect journals")
}

fn sink_err(context: &str, e: impl std::fmt::Display) -> FaucetError {
    FaucetError::Sink(format!("sqlite rollback: {context}: {e}"))
}

/// Marker key of a journaled BLOB value: `{"__faucet_blob_hex": "<hex>"}`.
const BLOB_HEX_KEY: &str = "__faucet_blob_hex";

/// `json_object('c1', <c1>, …)` over `columns` — the row as JSON text. REALs
/// are printed with 17 significant digits (`json_object` keeps only 15) and
/// BLOBs as a hex marker object (`json_object` refuses BLOBs) (#789 SQL-71).
fn row_json_expr(columns: &[String]) -> String {
    let parts: Vec<String> = columns
        .iter()
        .map(|c| {
            let q = quote_ident_sqlite(c);
            format!(
                "'{}', CASE typeof({q}) \
                 WHEN 'real' THEN CASE WHEN abs({q}) < 9e999 THEN json(printf('%!.17g', {q})) ELSE {q} END \
                 WHEN 'blob' THEN json_object('{BLOB_HEX_KEY}', hex({q})) \
                 ELSE {q} END",
                c.replace('\'', "''")
            )
        })
        .collect();
    format!("json_object({})", parts.join(", "))
}

/// Restore journaled before-images directly in SQLite to preserve REAL and BLOB values.
fn restore_from_journal_sql(table_ref: &str, columns: &[String], key: &[String]) -> String {
    let exprs: Vec<String> = (1..=columns.len())
        .map(|p| {
            format!(
                "(SELECT CASE WHEN field.type = 'object' \
                 THEN unhex(json_extract(field.value, '$.{BLOB_HEX_KEY}')) \
                 ELSE field.value END FROM json_each(j.before_json) AS field WHERE field.key = ?{p})"
            )
        })
        .collect();
    let insert = format!(
        "INSERT INTO {table_ref} ({cols}) SELECT {exprs} FROM {journal} j \
         WHERE j.run_id = ?{r} AND j.table_name = ?{t} AND j.before_json IS NOT NULL",
        cols = crate::sink::column_list(columns),
        exprs = exprs.join(", "),
        journal = quote_ident_sqlite(faucet_core::rollback::RUN_JOURNAL_TABLE),
        r = columns.len() + 1,
        t = columns.len() + 2,
    );
    format!("{insert} {}", crate::sink::on_conflict_clause(key, columns))
}

impl SqliteDriver {
    /// `<table>__faucet_prev` — the replaced table an overwrite keeps.
    pub(crate) fn previous_table(&self) -> String {
        format!(
            "{}{}",
            self.config.table_name,
            faucet_core::rollback::PREVIOUS_TABLE_SUFFIX
        )
    }

    async fn columns_of(
        &self,
        tx: &mut sqlx::SqliteConnection,
        table: &str,
    ) -> Result<Vec<String>, FaucetError> {
        let rows = sqlx::query("SELECT name FROM pragma_table_info(?) ORDER BY cid")
            .bind(table)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| sink_err("read table columns", e))?;
        Ok(rows.iter().map(|r| r.get::<String, _>("name")).collect())
    }

    async fn ensure_journal(&self, tx: &mut sqlx::SqliteConnection) -> Result<(), FaucetError> {
        sqlx::query(&journal_sql().create())
            .execute(&mut *tx)
            .await
            .map_err(|e| sink_err("create journal", e))?;
        Ok(())
    }

    /// Record the pre-run image of every key `plan` touches, inside the
    /// caller's transaction. A key already journaled for the run is skipped
    /// (the first page to touch a key holds its true before-image); a key with
    /// no current row is journaled with a null image so the restore deletes it.
    pub(crate) async fn journal_plan(
        &self,
        tx: &mut sqlx::SqliteConnection,
        plan: &faucet_core::WritePlan,
        run_id: &str,
    ) -> Result<(), FaucetError> {
        let key = &self.config.write.key;
        let keys = typed_plan_keys(plan, key);
        if keys.is_empty() {
            return Ok(());
        }
        self.ensure_journal(tx).await?;
        let table_ref = quote_ident_sqlite(&self.config.table_name);
        let columns = self.columns_of(tx, &self.config.table_name).await?;
        let row_expr = row_json_expr(&columns);
        let sql = journal_sql();

        let per = (MAX_SQLITE_PARAMS / (key.len().max(1) * 4)).max(1);
        for chunk in keys.chunks(per) {
            // Attribute each current row to its key by position, binding the
            // key's typed values as the upsert does: re-deriving the key from
            // the row's text misses a row stored as `1` for the key `true`,
            // or as `2.0` for `2`, and a missed row would be journaled as
            // created by the run and deleted on rollback (#789 SQL-32).
            let select = positional_key_select(&table_ref, key, &row_expr, chunk.len());
            let mut q = sqlx::query(&select);
            for (_, typed) in chunk {
                for (_, v) in &typed.0 {
                    q = crate::sink::bind_value(q, v);
                }
            }
            let rows = q
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| sink_err("read before-images", e))?;
            let mut before: std::collections::HashMap<usize, String> =
                std::collections::HashMap::with_capacity(rows.len());
            for r in rows {
                let idx: i64 = r.get(0);
                let text: String = r.get(1);
                if let Ok(idx) = usize::try_from(idx) {
                    before.insert(idx, text);
                }
            }
            let insert = sql.insert(chunk.len());
            let mut q = sqlx::query(&insert);
            for (idx, (kt, _)) in chunk.iter().enumerate() {
                let kj = key_json(kt);
                let img = before.get(&idx).cloned();
                q = q
                    .bind(run_id)
                    .bind(&self.config.table_name)
                    .bind(kj)
                    .bind(img);
            }
            q.execute(&mut *tx)
                .await
                .map_err(|e| sink_err("write journal", e))?;
        }
        Ok(())
    }

    async fn journal_entries(
        &self,
        tx: &mut Tx<'_>,
        run_id: &str,
    ) -> Result<Vec<JournalEntry>, FaucetError> {
        let rows = sqlx::query(&journal_sql().select())
            .bind(run_id)
            .bind(&self.config.table_name)
            .fetch_all(&mut **tx)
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
    /// A key text can stand for several stored keys (`"true"` for the text
    /// `'true'` and for the `'1'` a boolean became), so an entry conflicts
    /// only when none of the rows it reaches still carries this run.
    async fn count_conflicts(
        &self,
        tx: &mut Tx<'_>,
        entries: &[JournalEntry],
        run_id: &str,
        run_col: &str,
    ) -> Result<u64, FaucetError> {
        if entries.is_empty() {
            return Ok(0);
        }
        let columns = self.columns_of(tx, &self.config.table_name).await?;
        if !columns.iter().any(|c| c == run_col) {
            return Ok(0);
        }
        let reach = self.entry_reach(tx, entries, run_id, run_col).await?;
        Ok(reach.iter().filter(|r| r.any && !r.mine).count() as u64)
    }

    /// Per entry, whether some row matches its key and whether one of those
    /// carries `run_id` in `run_col`.
    async fn entry_reach<E: std::borrow::Borrow<JournalEntry>>(
        &self,
        tx: &mut Tx<'_>,
        entries: &[E],
        run_id: &str,
        run_col: &str,
    ) -> Result<Vec<Reach>, FaucetError> {
        let key = &self.config.write.key;
        let table_ref = quote_ident_sqlite(&self.config.table_name);
        let c = quote_ident_sqlite(run_col);
        let per = (MAX_SQLITE_PARAMS / (key.len().max(1) * MAX_KEY_FORMS + 1))
            .clamp(1, MAX_COMPOUND_TERMS);
        let mut reach = vec![Reach::default(); entries.len()];
        for (n, chunk) in entries.chunks(per).enumerate() {
            let mut binds = Vec::new();
            let terms: Vec<String> = chunk
                .iter()
                .enumerate()
                .map(|(i, e)| {
                    binds.push(Value::String(run_id.to_string()));
                    let predicate = entry_predicate(key, e.borrow(), &mut binds);
                    format!("SELECT {i}, {c} IS ? FROM {table_ref} WHERE {predicate}")
                })
                .collect();
            let sql = terms.join(" UNION ALL ");
            let mut q = sqlx::query(&sql);
            for v in &binds {
                q = crate::sink::bind_value(q, v);
            }
            let rows = q
                .fetch_all(&mut **tx)
                .await
                .map_err(|e| sink_err("match journaled keys", e))?;
            for r in rows {
                let i: i64 = r.get(0);
                let mine: bool = r.get(1);
                if let Some(slot) = usize::try_from(i)
                    .ok()
                    .and_then(|i| reach.get_mut(n * per + i))
                {
                    slot.any = true;
                    slot.mine |= mine;
                }
            }
        }
        Ok(reach)
    }

    /// Journaled keys with a before-image whose row is gone and which another
    /// run journaled later: such a key was deleted by that run, and restoring
    /// the before-image would resurrect it.
    async fn count_vanished(
        &self,
        tx: &mut Tx<'_>,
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
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| sink_err("read later journals", e))?;
        let key = &self.config.write.key;
        let restorable = faucet_core::rollback::touched_later(&restorable, &later, key);
        if restorable.is_empty() {
            return Ok(0);
        }
        let table_ref = quote_ident_sqlite(&self.config.table_name);
        let per = (MAX_SQLITE_PARAMS / (key.len().max(1) * MAX_KEY_FORMS)).max(1);
        let mut present = 0u64;
        for chunk in restorable.chunks(per) {
            let (predicate, binds) = stored_keys_predicate(key, chunk);
            let count_sql = format!("SELECT count(*) FROM {table_ref} WHERE {predicate}");
            let mut q = sqlx::query_scalar::<_, i64>(&count_sql);
            for v in &binds {
                q = bind_key_value_scalar(q, v);
            }
            present += q
                .fetch_one(&mut **tx)
                .await
                .map_err(|e| sink_err("count vanished keys", e))? as u64;
        }
        Ok((restorable.len() as u64).saturating_sub(present))
    }

    /// Delete the rows of journaled keys the run created. The journal holds
    /// each key as text; the row holds it as the upsert stored it (`true` as
    /// `1`, an integer in an untyped column as an integer), so every stored
    /// form of the text is matched. When some row of an entry still carries
    /// this run, only such rows are deleted: another row reached by the same
    /// text (`'true'` beside the `'1'` a boolean became) is not the run's.
    async fn delete_journaled(
        &self,
        tx: &mut Tx<'_>,
        entries: &[&JournalEntry],
        run_id: &str,
        run_col: &str,
    ) -> Result<u64, FaucetError> {
        if entries.is_empty() {
            return Ok(0);
        }
        let columns = self.columns_of(tx, &self.config.table_name).await?;
        let (mine, other): (Vec<&JournalEntry>, Vec<&JournalEntry>) =
            if columns.iter().any(|c| c == run_col) {
                let reach = self.entry_reach(tx, entries, run_id, run_col).await?;
                let (m, o): (Vec<_>, Vec<_>) =
                    entries.iter().zip(&reach).partition(|(_, r)| r.mine);
                (
                    m.into_iter().map(|(e, _)| *e).collect(),
                    o.into_iter().map(|(e, _)| *e).collect(),
                )
            } else {
                (Vec::new(), entries.to_vec())
            };
        let key = &self.config.write.key;
        let table_ref = quote_ident_sqlite(&self.config.table_name);
        let per = ((MAX_SQLITE_PARAMS - 1) / (key.len().max(1) * MAX_KEY_FORMS)).max(1);
        let mut deleted = 0u64;
        for (group, only_mine) in [(&mine, true), (&other, false)] {
            for chunk in group.chunks(per) {
                let (predicate, mut binds) = stored_keys_predicate(key, chunk);
                let sql = if only_mine {
                    binds.push(Value::String(run_id.to_string()));
                    format!(
                        "DELETE FROM {table_ref} WHERE ({predicate}) AND {} IS ?",
                        quote_ident_sqlite(run_col)
                    )
                } else {
                    format!("DELETE FROM {table_ref} WHERE {predicate}")
                };
                let mut q = sqlx::query(&sql);
                for v in &binds {
                    q = crate::sink::bind_value(q, v);
                }
                deleted += q
                    .execute(&mut **tx)
                    .await
                    .map_err(|e| sink_err("delete created rows", e))?
                    .rows_affected();
            }
        }
        Ok(deleted)
    }

    pub(crate) fn rollback_supported(&self) -> bool {
        matches!(self.config.column_mapping, SqliteColumnMapping::AutoMap)
    }

    pub(crate) async fn rollback_run_impl(
        &self,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        if !self.rollback_supported() {
            return Err(FaucetError::Sink(
                "sqlite rollback requires column_mapping: auto_map".into(),
            ));
        }
        if !self.table_exists(&self.config.table_name).await? {
            return Ok(RollbackOutcome::nothing(format!(
                "table {} does not exist",
                self.config.table_name
            )));
        }
        let mut tx = self
            .pool
            .begin_with(BEGIN_WRITE)
            .await
            .map_err(|e| sink_err("begin", e))?;
        let outcome = match opts.mode {
            RollbackMode::Append => self.rollback_append(&mut tx, run_id, opts).await?,
            RollbackMode::Upsert => self.rollback_upsert(&mut tx, run_id, opts).await?,
            RollbackMode::Overwrite => self.rollback_overwrite(&mut tx, run_id, opts).await?,
        };
        if outcome.applied && !opts.dry_run {
            tx.commit().await.map_err(|e| sink_err("commit", e))?;
        } else {
            tx.rollback()
                .await
                .map_err(|e| sink_err("rollback tx", e))?;
        }
        Ok(outcome)
    }

    async fn rollback_append(
        &self,
        tx: &mut Tx<'_>,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        let col = &opts.run_id_column;
        let columns = self.columns_of(tx, &self.config.table_name).await?;
        if !columns.iter().any(|c| c == col) {
            return Err(FaucetError::Sink(format!(
                "sqlite rollback: table {} has no {col} column, so the run's rows cannot be \
                 identified (enable metadata_columns with run_id, or use the journal for upserts)",
                self.config.table_name
            )));
        }
        let sql = journal_sql();
        let table_ref = quote_ident_sqlite(&self.config.table_name);
        let count: i64 = sqlx::query_scalar(&sql.count_by_run(&table_ref, col))
            .bind(run_id)
            .fetch_one(&mut **tx)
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
            .execute(&mut **tx)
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
        tx: &mut Tx<'_>,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        if self.config.write.key.is_empty() {
            return Err(FaucetError::Sink(
                "sqlite rollback: the sink config has no `key`, so journaled keys cannot be \
                 addressed"
                    .into(),
            ));
        }
        self.ensure_journal(tx).await?;
        let entries = self.journal_entries(tx, run_id).await?;
        if entries.is_empty() {
            return Ok(RollbackOutcome::nothing(
                "no journal rows for this run (was `rollback.journal` enabled when it ran?)",
            ));
        }
        let key = &self.config.write.key;
        if entries.iter().any(|entry| {
            entry.key.len() != key.len()
                || key
                    .iter()
                    .any(|column| entry.key.get(column).is_none_or(Value::is_null))
        }) {
            return Err(FaucetError::Sink(
                "sqlite rollback: configured key columns differ from the run journal; \
                 use the key configuration that wrote the original run"
                    .into(),
            ));
        }
        let mut conflicts = self
            .count_conflicts(tx, &entries, run_id, &opts.run_id_column)
            .await?;
        conflicts += self.count_vanished(tx, &entries, run_id).await?;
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
        let deleted = self
            .delete_journaled(tx, &deletes, run_id, &opts.run_id_column)
            .await?;
        let restored = if restores.is_empty() {
            0
        } else {
            self.restore_images(tx, run_id, &restores).await?
        };
        sqlx::query(&journal_sql().delete_table())
            .bind(run_id)
            .bind(&self.config.table_name)
            .execute(&mut **tx)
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
        tx: &mut Tx<'_>,
        run_id: &str,
        opts: &RollbackOptions,
    ) -> Result<RollbackOutcome, FaucetError> {
        // Probe on the transaction's own connection: with the default
        // single-connection pool a query sent to `&self.pool` would wait
        // forever for the connection this transaction holds.
        let prev_exists: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
        )
        .bind(self.previous_table())
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| sink_err("probe previous table", e))?;
        if prev_exists == 0 {
            return Err(FaucetError::Sink(format!(
                "sqlite rollback: no previous copy {} of {} exists (was `rollback.keep_previous` \
                 enabled when the run overwrote it?)",
                self.previous_table(),
                self.config.table_name
            )));
        }
        let target = quote_ident_sqlite(&self.config.table_name);
        let prev = quote_ident_sqlite(&self.previous_table());
        let col = &opts.run_id_column;
        let columns = self.columns_of(tx, &self.config.table_name).await?;
        // The kept copy is the image before the *latest* overwrite; if the
        // target no longer holds this run's rows, a later run replaced them.
        let conflicts: i64 = if columns.iter().any(|c| c == col) {
            sqlx::query_scalar(&format!(
                "SELECT count(*) FROM {target} WHERE {c} IS NOT ?",
                c = quote_ident_sqlite(col)
            ))
            .bind(run_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| sink_err("count conflicts", e))?
        } else {
            0
        };
        if conflicts > 0 && !opts.force {
            return Ok(RollbackOutcome::blocked(conflicts as u64));
        }
        let restored: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {prev}"))
            .fetch_one(&mut **tx)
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
        // Columns the kept copy has and the target can take: the target may
        // have gained columns since (schema evolution), and a generated column
        // cannot be inserted into.
        let kept = self.columns_of(tx, &self.previous_table()).await?;
        let insertable = crate::sink::insertable_columns(tx, &self.config.table_name).await?;
        let cols = crate::sink::column_list(
            &kept
                .into_iter()
                .filter(|c| insertable.contains(c))
                .collect::<Vec<_>>(),
        );
        for stmt in [
            format!("DELETE FROM {target}"),
            format!("INSERT INTO {target} ({cols}) SELECT {cols} FROM {prev}"),
            format!("DROP TABLE {prev}"),
        ] {
            sqlx::query(&stmt)
                .execute(&mut **tx)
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

    /// Re-insert the journaled before-images of `run_id` (upserting by key)
    /// over the columns the images carry that the target can still take.
    async fn restore_images(
        &self,
        tx: &mut Tx<'_>,
        run_id: &str,
        images: &[Value],
    ) -> Result<u64, FaucetError> {
        let insertable = crate::sink::insertable_columns(tx, &self.config.table_name).await?;
        let columns: Vec<String> = insertable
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
            &quote_ident_sqlite(&self.config.table_name),
            &columns,
            &self.config.write.key,
        );
        let mut q = sqlx::query(&sql);
        for c in &columns {
            q = q.bind(c);
        }
        let res = q
            .bind(run_id)
            .bind(&self.config.table_name)
            .execute(&mut **tx)
            .await
            .map_err(|e| sink_err("restore before-images", e))?;
        Ok(res.rows_affected())
    }

    /// Drop the journal rows of `run_id` for this table.
    pub(crate) async fn forget_run_impl(&self, run_id: &str) -> Result<(), FaucetError> {
        let mut tx = self
            .pool
            .begin_with(BEGIN_WRITE)
            .await
            .map_err(|e| sink_err("begin", e))?;
        self.ensure_journal(&mut tx).await?;
        sqlx::query(&journal_sql().delete_table())
            .bind(run_id)
            .bind(&self.config.table_name)
            .execute(&mut *tx)
            .await
            .map_err(|e| sink_err("forget run", e))?;
        tx.commit().await.map_err(|e| sink_err("commit", e))?;
        Ok(())
    }

    /// Set (or clear) the exactly-once watermark for `scope`.
    pub(crate) async fn rewind_commit_token_impl(
        &self,
        scope: &str,
        token: Option<&str>,
    ) -> Result<(), FaucetError> {
        self.ensure_commit_table().await?;
        let t = quote_ident_sqlite(faucet_core::idempotency::COMMIT_TOKEN_TABLE);
        let s = quote_ident_sqlite(faucet_core::idempotency::COMMIT_TOKEN_SCOPE_COL);
        let k = quote_ident_sqlite(faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL);
        match token {
            Some(token) => {
                sqlx::query(&format!(
                    "INSERT INTO {t} ({s}, {k}) VALUES (?, ?) ON CONFLICT({s}) DO UPDATE SET {k} = excluded.{k}, updated_at = datetime('now')"
                ))
                .bind(scope)
                .bind(token)
                .execute(&self.pool)
                .await
            }
            None => {
                sqlx::query(&format!("DELETE FROM {t} WHERE {s} = ?"))
                    .bind(scope)
                    .execute(&self.pool)
                    .await
            }
        }
        .map_err(|e| sink_err("rewind commit token", e))?;
        Ok(())
    }

    /// The `sqlite` source config that reads this destination back.
    pub(crate) fn readback_source_impl(&self) -> Option<(String, Value)> {
        if !self.rollback_supported() {
            return None;
        }
        Some((
            "sqlite".to_string(),
            serde_json::json!({
                "database_url": self.config.database_url,
                "query": format!("SELECT * FROM {}", quote_ident_sqlite(&self.config.table_name)),
                "max_connections": 1,
            }),
        ))
    }

    /// Inside the overwrite swap: keep a copy of the target as
    /// `<table>__faucet_prev` (replacing an older copy) before it is cleared.
    pub(crate) async fn keep_previous_copy(&self, tx: &mut Tx<'_>) -> Result<(), FaucetError> {
        let target = quote_ident_sqlite(&self.config.table_name);
        let prev = quote_ident_sqlite(&self.previous_table());
        for stmt in [
            format!("DROP TABLE IF EXISTS {prev}"),
            format!("CREATE TABLE {prev} AS SELECT * FROM {target}"),
        ] {
            sqlx::query(&stmt)
                .execute(&mut **tx)
                .await
                .map_err(|e| sink_err("keep previous copy", e))?;
        }
        Ok(())
    }
}

fn bind_key_value_scalar<'q>(
    q: sqlx::query::QueryScalar<'q, sqlx::Sqlite, i64, sqlx::sqlite::SqliteArguments<'q>>,
    v: &Value,
) -> sqlx::query::QueryScalar<'q, sqlx::Sqlite, i64, sqlx::sqlite::SqliteArguments<'q>> {
    match v {
        Value::Null => q.bind(None::<String>),
        Value::Bool(b) => q.bind(*b),
        Value::String(s) => q.bind(s.clone()),
        Value::Number(n) if n.is_i64() => q.bind(n.as_i64()),
        Value::Number(n) if n.is_u64() => q.bind(n.to_string()),
        Value::Number(n) => q.bind(n.as_f64()),
        other => q.bind(other.to_string()),
    }
}

/// Most JSON values one journaled key text can stand for (text, integer and
/// float, or text and boolean).
const MAX_KEY_FORMS: usize = 3;

/// The journal canonical text of one key value.
fn canonical_text(v: &Value) -> Option<String> {
    let tuple = faucet_core::write_mode::KeyTuple(vec![(String::new(), v.clone())]);
    match canonical_key(&tuple).0.into_iter().next()?.1 {
        Value::String(s) => Some(s),
        _ => None,
    }
}

/// The JSON values an upsert could have keyed by `text`: every value whose
/// journal canonical text is `text` — the string itself, the integer and the
/// integral float it spells (`7` and `7.0` both journal as `"7"`), a
/// non-integral number, or the boolean. `"007"` stands for the string only:
/// no number journals as `"007"`.
fn key_origins(text: &str) -> Vec<Value> {
    let mut forms = vec![Value::String(text.to_string())];
    match text {
        "true" => forms.push(Value::Bool(true)),
        "false" => forms.push(Value::Bool(false)),
        _ => {
            if let Ok(n) = serde_json::from_str::<serde_json::Number>(text) {
                let n = Value::Number(n);
                if canonical_text(&n).as_deref() == Some(text) {
                    if let Some(f) = n
                        .as_i64()
                        .filter(|i| i.unsigned_abs() < (1u64 << 53))
                        .and_then(|i| serde_json::Number::from_f64(i as f64))
                    {
                        forms.push(n);
                        forms.push(Value::Number(f));
                    } else {
                        forms.push(n);
                    }
                }
            }
        }
    }
    forms
}

/// `(k1 = ? OR k1 = ? …) AND …` per entry, joined with `OR`, matching the row
/// each origin of the entry's key ([`key_origins`]) addresses, with its bind
/// values in order. Each value is bound as the upsert binds it and compared
/// with the key column directly, so SQLite applies the column's affinity just
/// as it did when the upsert stored and matched the key: `true` reaches the
/// `'1'` a TEXT column stored for it, `"007"` the `7` an INTEGER column
/// stored, and nothing reaches a row the key's values could not have written.
fn stored_keys_predicate<E: std::borrow::Borrow<JournalEntry>>(
    key: &[String],
    entries: &[E],
) -> (String, Vec<Value>) {
    let mut binds = Vec::new();
    let rows: Vec<String> = entries
        .iter()
        .map(|e| entry_predicate(key, e.borrow(), &mut binds))
        .collect();
    (rows.join(" OR "), binds)
}

/// One entry's part of [`stored_keys_predicate`].
fn entry_predicate(key: &[String], entry: &JournalEntry, binds: &mut Vec<Value>) -> String {
    let cols: Vec<String> = entry
        .tuple(key)
        .0
        .iter()
        .map(|(c, v)| {
            let col = quote_ident_sqlite(c);
            match v {
                Value::String(text) => {
                    let forms = key_origins(text);
                    let alts = vec![format!("{col} = ?"); forms.len()].join(" OR ");
                    binds.extend(forms);
                    format!("({alts})")
                }
                Value::Null => format!("{col} IS NULL"),
                other => {
                    binds.push(other.clone());
                    format!("{col} = ?")
                }
            }
        })
        .collect();
    format!("({})", cols.join(" AND "))
}

/// The plan's distinct keys as `(canonical, typed)` pairs: the canonical
/// tuple names the journal row, the typed one is bound to find the current row
/// exactly as the upsert matched it.
fn typed_plan_keys(
    plan: &faucet_core::WritePlan,
    key: &[String],
) -> Vec<(
    faucet_core::write_mode::KeyTuple,
    faucet_core::write_mode::KeyTuple,
)> {
    let mut seen = std::collections::HashSet::new();
    let upserts = plan
        .upserts
        .iter()
        .filter_map(|r| faucet_core::write_mode::record_key(r, key));
    upserts
        .chain(plan.deletes.iter().cloned())
        .filter_map(|typed| {
            let canonical = canonical_key(&typed);
            seen.insert(key_json(&canonical))
                .then_some((canonical, typed))
        })
        .collect()
}

/// `SELECT idx, <row json>` over a `VALUES (idx, key…)` CTE joined to the
/// target, so each current row comes back tagged with its key's position.
fn positional_key_select(table_ref: &str, key: &[String], row_expr: &str, rows: usize) -> String {
    let marks = vec!["?"; key.len()].join(", ");
    let values: Vec<String> = (0..rows).map(|idx| format!("({idx}, {marks})")).collect();
    let names: Vec<String> = std::iter::once("__faucet_idx".to_string())
        .chain((0..key.len()).map(|i| format!("__faucet_k{i}")))
        .collect();
    let join: Vec<String> = key
        .iter()
        .enumerate()
        .map(|(i, k)| format!("{table_ref}.{} = v.__faucet_k{i}", quote_ident_sqlite(k)))
        .collect();
    format!(
        "WITH v({}) AS (VALUES {}) SELECT v.__faucet_idx, {row_expr} FROM v JOIN {table_ref} ON {}",
        names.join(", "),
        values.join(", "),
        join.join(" AND ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_origins_are_the_values_that_journal_as_the_text() {
        use serde_json::json;
        assert_eq!(key_origins("true"), vec![json!("true"), json!(true)]);
        assert_eq!(key_origins("7"), vec![json!("7"), json!(7), json!(7.0)]);
        assert_eq!(key_origins("7.5"), vec![json!("7.5"), json!(7.5)]);
        assert_eq!(key_origins("007"), vec![json!("007")]);
        assert_eq!(key_origins("-0"), vec![json!("-0")]);
        assert_eq!(key_origins("abc"), vec![json!("abc")]);
        for v in key_origins("7").iter().chain(&key_origins("7.5")) {
            let text = canonical_text(v).unwrap();
            assert!(text == "7" || text == "7.5", "{v} journals as {text}");
        }
    }

    #[test]
    fn row_json_expr_quotes_names_and_identifiers() {
        let expr = row_json_expr(&["id".into(), "o'k".into()]);
        assert!(
            expr.starts_with("json_object('id', CASE typeof(`id`)"),
            "{expr}"
        );
        assert!(expr.contains("'o''k', CASE typeof(`o'k`)"), "{expr}");
        assert!(expr.contains("printf('%!.17g', `id`)"), "{expr}");
        assert!(
            expr.contains("json_object('__faucet_blob_hex', hex(`id`))"),
            "{expr}"
        );
    }

    #[test]
    fn restore_sql_reads_each_column_from_the_journal() {
        let sql = restore_from_journal_sql("`t`", &["id".into(), "b".into()], &["id".into()]);
        assert!(
            sql.starts_with("INSERT INTO `t` (`id`, `b`) SELECT (SELECT CASE"),
            "{sql}"
        );
        assert!(sql.contains("unhex(json_extract(field.value, '$.__faucet_blob_hex'))"));
        assert!(sql.contains("j.run_id = ?3 AND j.table_name = ?4"), "{sql}");
        assert!(
            sql.ends_with("ON CONFLICT(`id`) DO UPDATE SET `b` = excluded.`b`"),
            "{sql}"
        );
    }

    #[test]
    fn journal_ddl_uses_sqlite_spellings() {
        let sql = journal_sql();
        assert!(
            sql.create().contains("DEFAULT (datetime('now'))"),
            "{}",
            sql.create()
        );
        assert!(
            sql.insert(1).starts_with("INSERT OR IGNORE INTO"),
            "{}",
            sql.insert(1)
        );
        assert!(sql.insert(1).ends_with("(?, ?, ?, ?)"));
    }
}
