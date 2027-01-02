//! Run rollback for the SQLite sink (#706): the before-image journal written
//! alongside upserts/deletes, the kept previous table of an overwrite, and the
//! per-mode undo. Every undo runs in one `BEGIN IMMEDIATE` transaction, so a
//! failure mid-restore leaves the destination exactly as it was.

use crate::config::SqliteColumnMapping;
use crate::sink::quote_ident_sqlite;
use crate::sink::{BEGIN_WRITE, SqliteDriver};
use faucet_core::FaucetError;
use faucet_core::rollback::{
    JournalEntry, JournalSql, RollbackMode, RollbackOptions, RollbackOutcome, TOMBSTONE_TABLE,
    already_undone, canonical_key, key_json, parse_tombstone_image, tombstone_image, tombstone_key,
};
use serde_json::Value;
use sqlx::{Row, TypeInfo, ValueRef};

type Tx<'c> = sqlx::Transaction<'c, sqlx::Sqlite>;

/// SQLite's default bind-variable ceiling.
const MAX_SQLITE_PARAMS: usize = 32766;

const MAX_LEGACY_CANDIDATES: usize = 500;

/// Journal keys (and restored rows) one rollback statement carries.
const KEYS_PER_STATEMENT: usize = 500;

struct KeyColumn {
    name: String,
    affinity: &'static str,
    collation: String,
}

struct JournalKeys(Vec<KeyColumn>);

const JOURNAL: &str = faucet_core::rollback::RUN_JOURNAL_TABLE;
const KEY_STAGE: &str = "temp._faucet_journal_keys";

fn affinity(declared: &str, strict: bool) -> &'static str {
    let declared = declared.to_ascii_uppercase();
    if declared.contains("INT") {
        "INTEGER"
    } else if crate::sink::has_text_affinity(&declared) {
        "TEXT"
    } else if declared.is_empty() || declared.contains("BLOB") || (strict && declared == "ANY") {
        "BLOB"
    } else if ["REAL", "FLOA", "DOUB"]
        .iter()
        .any(|kind| declared.contains(kind))
    {
        "REAL"
    } else {
        "NUMERIC"
    }
}

impl JournalKeys {
    async fn load(
        tx: &mut sqlx::SqliteConnection,
        table: &str,
        key: &[String],
    ) -> Result<Self, FaucetError> {
        let strict: bool = sqlx::query_scalar(
            "SELECT strict FROM pragma_table_list WHERE schema = 'main' AND name = ? COLLATE NOCASE",
        )
        .bind(table)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| sink_err("read journal key table", e))?;
        let columns = sqlx::query("SELECT name, type, pk FROM pragma_table_xinfo(?, 'main')")
            .bind(table)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| sink_err("read journal key columns", e))?;
        let indexes = sqlx::query(
            "SELECT il.name, x.name, x.coll FROM pragma_index_list(?, 'main') il,              pragma_index_xinfo(il.name, 'main') x              WHERE il.[unique] = 1 AND il.partial = 0 AND x.key = 1 ORDER BY il.name, x.seqno",
        )
        .bind(table)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| sink_err("read journal key indexes", e))?;
        let mut by_index =
            std::collections::BTreeMap::<String, Vec<(Option<String>, String)>>::new();
        for row in indexes {
            by_index
                .entry(row.get(0))
                .or_default()
                .push((row.get(1), row.get(2)));
        }
        let mut matches = by_index.values().filter_map(|index| {
            if index.len() != key.len() {
                return None;
            }
            key.iter()
                .map(|column| {
                    index
                        .iter()
                        .find(|(name, _)| {
                            name.as_ref()
                                .is_some_and(|name| name.eq_ignore_ascii_case(column))
                        })
                        .map(|(_, collation)| collation.to_ascii_uppercase())
                })
                .collect::<Option<Vec<_>>>()
        });
        let collations = if let Some(first) = matches.next() {
            if matches.any(|other| other != first) {
                return Err(sink_err(
                    "journal key",
                    "matching unique indexes use different collations",
                ));
            }
            first
        } else if key.len() == 1
            && columns.iter().filter(|r| r.get::<i64, _>(2) != 0).count() == 1
            && columns.iter().any(|r| {
                r.get::<String, _>(0).eq_ignore_ascii_case(&key[0])
                    && r.get::<String, _>(1).eq_ignore_ascii_case("INTEGER")
                    && r.get::<i64, _>(2) == 1
            })
        {
            vec!["BINARY".into()]
        } else {
            return Err(sink_err(
                "journal key",
                "configured columns need an unambiguous unique key",
            ));
        };
        let mut result = Vec::new();
        for (name, collation) in key.iter().zip(collations) {
            if !matches!(collation.as_str(), "BINARY" | "NOCASE" | "RTRIM") {
                return Err(sink_err("journal key", "unsupported unique-key collation"));
            }
            let declared = columns
                .iter()
                .find(|r| r.get::<String, _>(0).eq_ignore_ascii_case(name))
                .ok_or_else(|| sink_err("journal key", "configured key column is missing"))?
                .get::<String, _>(1);
            result.push(KeyColumn {
                name: name.clone(),
                affinity: affinity(&declared, strict),
                collation,
            });
        }
        Ok(Self(result))
    }

    async fn stage(&self, tx: &mut sqlx::SqliteConnection) -> Result<(), FaucetError> {
        let cols = self
            .0
            .iter()
            .enumerate()
            .map(|(i, c)| format!("k{i} {}", c.affinity))
            .collect::<Vec<_>>()
            .join(", ");
        sqlx::query(&format!(
            "CREATE TEMP TABLE {KEY_STAGE} (pos INTEGER, {cols})"
        ))
        .execute(&mut *tx)
        .await
        .map_err(|e| sink_err("stage journal keys", e))?;
        Ok(())
    }

    async fn normalize(
        &self,
        tx: &mut sqlx::SqliteConnection,
        keys: &[faucet_core::write_mode::KeyTuple],
    ) -> Result<Vec<faucet_core::write_mode::KeyTuple>, FaucetError> {
        let names = (0..self.0.len())
            .map(|i| format!("k{i}"))
            .collect::<Vec<_>>();
        let marks = vec!["?"; self.0.len()].join(", ");
        let columns = names.join(", ");
        let per = (MAX_SQLITE_PARAMS / (self.0.len() + 1)).max(1);
        let mut result = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(per) {
            let values = (0..chunk.len())
                .map(|i| format!("({i}, {marks})"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("INSERT INTO {KEY_STAGE} VALUES {values} RETURNING pos, {columns}");
            let mut q = sqlx::query(&sql);
            for key in chunk {
                for (_, value) in &key.0 {
                    q = crate::sink::bind_value(q, value);
                }
            }
            let mut rows = q
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| sink_err("normalize journal keys", e))?;
            rows.sort_by_key(|row| row.get::<i64, _>(0));
            for row in rows {
                let mut key = Vec::with_capacity(self.0.len());
                for (index, column) in self.0.iter().enumerate() {
                    let mut value = read_key_value(&row, index + 1)?;
                    match &mut value {
                        Value::Number(n) if n.is_f64() => {
                            let f = n.as_f64().expect("real from SQLite");
                            if f.fract() == 0.0 && f >= i64::MIN as f64 && f < -(i64::MIN as f64) {
                                value = Value::from(f as i64);
                            }
                        }
                        Value::String(text) if column.collation == "NOCASE" => {
                            if text.contains('\0') {
                                return Err(sink_err("journal key", "NOCASE key contains a NUL"));
                            }
                            text.make_ascii_lowercase();
                        }
                        Value::String(text) if column.collation == "RTRIM" => {
                            text.truncate(text.trim_end_matches(' ').len());
                        }
                        _ => {}
                    }
                    key.push((column.name.clone(), value));
                }
                result.push(faucet_core::write_mode::KeyTuple(key));
            }
            sqlx::query(&format!("DELETE FROM {KEY_STAGE}"))
                .execute(&mut *tx)
                .await
                .map_err(|e| sink_err("clear staged journal keys", e))?;
        }
        Ok(result)
    }

    async fn before_images(
        &self,
        tx: &mut sqlx::SqliteConnection,
        table: &str,
        image: &BeforeImage,
        keys: &[faucet_core::write_mode::KeyTuple],
        delete: bool,
    ) -> Result<Vec<Option<String>>, FaucetError> {
        let names = (0..self.0.len())
            .map(|i| format!("k{i}"))
            .collect::<Vec<_>>();
        let marks = vec!["?"; self.0.len()].join(", ");
        let values = (0..keys.len())
            .map(|i| format!("({i}, {marks})"))
            .collect::<Vec<_>>()
            .join(", ");
        let matches = if delete {
            let columns = self
                .0
                .iter()
                .map(|c| format!("t.{}", quote_ident_sqlite(&c.name)))
                .collect::<Vec<_>>();
            let binds = names
                .iter()
                .map(|name| format!("v.{name}"))
                .collect::<Vec<_>>();
            format!("({}) IN (({}))", columns.join(", "), binds.join(", "))
        } else {
            self.0
                .iter()
                .zip(&names)
                .map(|(column, name)| {
                    format!(
                        "t.{} COLLATE {} = v.{name}",
                        quote_ident_sqlite(&column.name),
                        column.collation
                    )
                })
                .collect::<Vec<_>>()
                .join(" AND ")
        };
        let target = quote_ident_sqlite(table);
        let sql = format!(
            "WITH v(pos, {}) AS (VALUES {values}) SELECT v.pos, {} FROM v JOIN {target} t ON {matches}",
            names.join(", "),
            image.projection
        );
        let mut query = sqlx::query(&sql);
        for key in keys {
            query = bind_tuple(query, key);
        }
        let mut before = vec![None; keys.len()];
        for row in query
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| sink_err("read before-images", e))?
        {
            let pos = row.get::<i64, _>(0) as usize;
            if before[pos].replace(image.encode(&row)?).is_some() {
                return Err(sink_err(
                    "journal key",
                    "comparison matched multiple destination rows",
                ));
            }
        }
        Ok(before)
    }

    /// For each of `keys`, whether a row of `table` carries it and, when the
    /// table has the run-id column `run_col`, whether that row belongs to
    /// `run_id` (`None`: no row). One statement per chunk of [`KEYS_PER_STATEMENT`]
    /// keys instead of one per key (G-SQL-L4); the comparison is the one
    /// [`predicate`](Self::predicate) makes per key (no column affinity, the
    /// unique index's collation), so the outcome is the same. A key matching
    /// several rows is an error, as it was.
    async fn reach(
        &self,
        tx: &mut sqlx::SqliteConnection,
        table: &str,
        run_col: Option<&str>,
        run_id: &str,
        keys: &[faucet_core::write_mode::KeyTuple],
    ) -> Result<Vec<Option<bool>>, FaucetError> {
        let names = (0..self.0.len())
            .map(|i| format!("k{i}"))
            .collect::<Vec<_>>();
        let marks = vec!["?"; self.0.len()].join(", ");
        let target = quote_ident_sqlite(table);
        let on = self
            .0
            .iter()
            .zip(&names)
            .map(|(c, name)| {
                format!(
                    "+t.{} COLLATE {} = v.{name}",
                    quote_ident_sqlite(&c.name),
                    c.collation
                )
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let owner = match run_col {
            Some(col) => format!("t.{} IS ?", quote_ident_sqlite(col)),
            None => "1".to_string(),
        };
        let per = self.keys_per_statement();
        let mut out = vec![None; keys.len()];
        for (chunk_index, chunk) in keys.chunks(per).enumerate() {
            let values = (0..chunk.len())
                .map(|i| format!("({i}, {marks})"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "WITH v(pos, {}) AS (VALUES {values}) SELECT v.pos, {owner} FROM v JOIN {target} t ON {on}",
                names.join(", ")
            );
            let mut q = sqlx::query(&sql);
            for key in chunk {
                q = bind_tuple(q, key);
            }
            if run_col.is_some() {
                q = q.bind(run_id.to_string());
            }
            let mut seen = vec![false; chunk.len()];
            for row in q
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| sink_err("match journal key", e))?
            {
                let pos = row.get::<i64, _>(0) as usize;
                if std::mem::replace(&mut seen[pos], true) {
                    return Err(sink_err("journal key", "key matches multiple rows"));
                }
                let owned = if run_col.is_some() {
                    row.get::<bool, _>(1)
                } else {
                    true
                };
                out[chunk_index * per + pos] = Some(owned);
            }
        }
        Ok(out)
    }

    /// Keys one statement carries: [`KEYS_PER_STATEMENT`], fewer when the bind
    /// limit allows fewer.
    fn keys_per_statement(&self) -> usize {
        KEYS_PER_STATEMENT
            .min(MAX_SQLITE_PARAMS / (self.0.len() + 1).max(1))
            .max(1)
    }

    /// Delete the rows carrying `keys`, one statement per chunk (an `OR` of
    /// [`predicate`](Self::predicate)'s terms). Returns the rows deleted.
    async fn delete_keys(
        &self,
        tx: &mut sqlx::SqliteConnection,
        table: &str,
        keys: &[faucet_core::write_mode::KeyTuple],
    ) -> Result<u64, FaucetError> {
        let target = quote_ident_sqlite(table);
        let term = format!("({})", self.predicate());
        let mut deleted = 0;
        for chunk in keys.chunks(self.keys_per_statement()) {
            let predicate = vec![term.as_str(); chunk.len()].join(" OR ");
            let sql = format!("DELETE FROM {target} WHERE {predicate}");
            let mut q = sqlx::query(&sql);
            for key in chunk {
                q = bind_tuple(q, key);
            }
            deleted += q
                .execute(&mut *tx)
                .await
                .map_err(|e| sink_err("delete created row", e))?
                .rows_affected();
        }
        Ok(deleted)
    }

    fn signature(&self) -> String {
        let mut columns: Vec<_> = self
            .0
            .iter()
            .map(|c| {
                (
                    c.name.to_ascii_lowercase(),
                    c.affinity,
                    c.collation.as_str(),
                )
            })
            .collect();
        columns.sort_unstable();
        serde_json::to_string(&columns).expect("journal layout serializes")
    }

    fn predicate(&self) -> String {
        self.0
            .iter()
            .map(|c| {
                format!(
                    "+{} COLLATE {} = ?",
                    quote_ident_sqlite(&c.name),
                    c.collation
                )
            })
            .collect::<Vec<_>>()
            .join(" AND ")
    }
}

fn read_key_value(row: &sqlx::sqlite::SqliteRow, index: usize) -> Result<Value, FaucetError> {
    let raw = row
        .try_get_raw(index)
        .map_err(|e| sink_err("read normalized journal key", e))?;
    match raw.type_info().name() {
        "INTEGER" => row.try_get::<i64, _>(index).map(Value::from),
        "TEXT" => row.try_get::<String, _>(index).map(Value::from),
        "REAL" => {
            let real: f64 = row
                .try_get(index)
                .map_err(|e| sink_err("read normalized journal key", e))?;
            return serde_json::Number::from_f64(real)
                .map(Value::Number)
                .ok_or_else(|| sink_err("journal key", "non-finite normalized REAL key"));
        }
        _ => return Err(sink_err("journal key", "unsupported normalized key type")),
    }
    .map_err(|e| sink_err("read normalized journal key", e))
}

fn typed_key_json(signature: &str, tuple: &faucet_core::write_mode::KeyTuple) -> String {
    let mut ordered = tuple.clone();
    ordered
        .0
        .sort_unstable_by(|left, right| left.0.cmp(&right.0));
    serde_json::json!(["sqlite-v1", signature, key_json(&ordered)]).to_string()
}

fn journal_entry(
    key: &str,
    before: Option<&str>,
) -> Result<(Option<String>, JournalEntry), FaucetError> {
    if key.starts_with('[') {
        let (version, signature, typed): (String, String, String) = serde_json::from_str(key)
            .map_err(|_| sink_err("journal key", "invalid typed journal format"))?;
        if version != "sqlite-v1" {
            return Err(sink_err("journal key", "unknown typed journal version"));
        }
        return JournalEntry::decode(&typed, before).map(|entry| (Some(signature), entry));
    }
    JournalEntry::decode(key, before).map(|entry| (None, entry))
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

struct BeforeImage {
    columns: Vec<String>,
    projection: String,
}

impl BeforeImage {
    fn new(columns: Vec<String>) -> Self {
        let mut fields = Vec::with_capacity(columns.len());
        let mut real_columns = Vec::with_capacity(columns.len());
        for column in &columns {
            let name = column.replace('\'', "''");
            let quoted = format!("t.{}", quote_ident_sqlite(column));
            fields.push(format!(
                "'{name}', CASE typeof({quoted}) \
                 WHEN 'real' THEN NULL \
                 WHEN 'blob' THEN json_object('{BLOB_HEX_KEY}', hex({quoted})) \
                 ELSE {quoted} END"
            ));
            real_columns.push(format!(
                "CASE WHEN typeof({quoted}) = 'real' THEN {quoted} END"
            ));
        }
        Self {
            columns,
            projection: format!(
                "json_object({}), {}",
                fields.join(", "),
                real_columns.join(", ")
            ),
        }
    }

    fn encode(&self, row: &sqlx::sqlite::SqliteRow) -> Result<String, FaucetError> {
        let json: &str = row
            .try_get(1)
            .map_err(|e| sink_err("read before-image", e))?;
        let mut fields: serde_json::Map<String, Value> =
            serde_json::from_str(json).map_err(|e| sink_err("decode before-image", e))?;
        for (i, column) in self.columns.iter().enumerate() {
            let real: Option<f64> = row
                .try_get(i + 2)
                .map_err(|e| sink_err("read before-image REAL", e))?;
            if let Some(real) = real {
                let number = serde_json::Number::from_f64(real)
                    .ok_or_else(|| sink_err("before-image", "non-finite REAL value"))?;
                fields.insert(column.clone(), Value::Number(number));
            }
        }
        Ok(Value::Object(fields).to_string())
    }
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
        let columns = self.columns_of(tx, JOURNAL).await?;
        for column in ["first_touch", "last_touch"] {
            if !columns.iter().any(|name| name == column) {
                sqlx::query(&format!(
                    "ALTER TABLE {JOURNAL} ADD COLUMN {column} INTEGER"
                ))
                .execute(&mut *tx)
                .await
                .map_err(|e| sink_err("upgrade journal", e))?;
            }
        }
        if self
            .journal_indexed
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(());
        }
        // Two per-page statements would otherwise scan the whole journal:
        // the touch-order `max(last_touch)` and the legacy-journal probe
        // (`run_id`, `table_name` compared NOCASE, `first_touch IS NULL`).
        // `IF NOT EXISTS`: a no-op once built. Building it on an existing very
        // large journal takes the write lock once, at first use.
        for ddl in [
            format!(
                "CREATE INDEX IF NOT EXISTS faucet_run_journal_last_touch ON {JOURNAL} (last_touch)"
            ),
            format!(
                "CREATE INDEX IF NOT EXISTS faucet_run_journal_run_touch ON {JOURNAL} \
                 (run_id, table_name COLLATE NOCASE, first_touch)"
            ),
        ] {
            sqlx::query(&ddl)
                .execute(&mut *tx)
                .await
                .map_err(|e| sink_err("index journal", e))?;
        }
        self.journal_indexes_pending
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// A write transaction committed: the indexes a page built in it are
    /// durable, so later pages stop re-issuing them.
    pub(crate) fn journal_indexes_committed(&self) {
        if self
            .journal_indexes_pending
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            self.journal_indexed
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    pub(crate) async fn journal_plan(
        &self,
        tx: &mut sqlx::SqliteConnection,
        plan: &faucet_core::WritePlan,
        run_id: &str,
    ) -> Result<(), FaucetError> {
        let key = &self.config.write.key;
        let upserts = plan
            .upserts
            .iter()
            .filter_map(|row| faucet_core::write_mode::record_key(row, key))
            .collect::<Vec<_>>();
        if upserts.is_empty() && plan.deletes.is_empty() {
            return Ok(());
        }
        self.ensure_journal(tx).await?;
        let table = &self.config.table_name;
        let layout = JournalKeys::load(tx, table, key).await?;
        let signature = layout.signature();
        layout.stage(tx).await?;
        let legacy: bool = sqlx::query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM {JOURNAL} WHERE run_id = ? AND table_name = ? COLLATE NOCASE AND first_touch IS NULL)"
        )).bind(run_id).bind(table).fetch_one(&mut *tx).await.map_err(|e| sink_err("read journal version", e))?;
        if legacy {
            return Err(sink_err(
                "journal key",
                "cannot extend a run with a legacy journal",
            ));
        }
        let image = BeforeImage::new(self.columns_of(tx, table).await?);
        let generation: i64 = sqlx::query_scalar(&format!(
            "SELECT coalesce(max(last_touch), 0) FROM {JOURNAL}"
        ))
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| sink_err("read journal ordering", e))?;
        let generation = generation
            .checked_add(1)
            .ok_or_else(|| sink_err("journal", "touch order exhausted"))?;
        let per = (MAX_SQLITE_PARAMS / key.len().max(6)).max(1);
        for (inputs, deletes) in [(&upserts[..], false), (&plan.deletes[..], true)] {
            for inputs in inputs.chunks(per) {
                let normalized = layout.normalize(tx, inputs).await?;
                let before = layout
                    .before_images(tx, table, &image, &normalized, false)
                    .await?;
                if deletes
                    && layout
                        .before_images(tx, table, &image, inputs, true)
                        .await?
                        != before
                {
                    return Err(sink_err(
                        "journal key",
                        "delete comparison does not identify the unique destination row",
                    ));
                }
                let writes: Vec<_> = normalized
                    .into_iter()
                    .zip(before)
                    .filter(|(_, image)| !deletes || image.is_some())
                    .collect();
                if writes.is_empty() {
                    continue;
                }
                let values = vec!["(?, lower(?), ?, ?, ?, ?)"; writes.len()].join(", ");
                let sql = format!(
                    "INSERT INTO {JOURNAL} (run_id, table_name, key_json, before_json, first_touch, last_touch)                      VALUES {values} ON CONFLICT(run_id, table_name, key_json)                      DO UPDATE SET last_touch = excluded.last_touch"
                );
                let mut query = sqlx::query(&sql);
                for (key, before) in writes {
                    query = query
                        .bind(run_id)
                        .bind(table)
                        .bind(typed_key_json(&signature, &key))
                        .bind(before)
                        .bind(generation)
                        .bind(generation);
                }
                query
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| sink_err("write journal", e))?;
            }
        }
        sqlx::query(&format!("DROP TABLE {KEY_STAGE}"))
            .execute(&mut *tx)
            .await
            .map_err(|e| sink_err("drop staged journal keys", e))?;
        Ok(())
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
        // A committed undo left a tombstone (written in its own transaction): a
        // repeat answers from it and touches nothing.
        if let Some((deleted, restored)) = self.undo_tombstone(run_id).await? {
            return Ok(already_undone(deleted, restored));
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
        if outcome.applied && !opts.dry_run && outcome.note.is_none() {
            // SQLite DDL is transactional, so the journal is created inside
            // the undo's own transaction when it is missing.
            self.ensure_journal(&mut tx).await?;
            sqlx::query(&journal_sql().insert(1))
                .bind(run_id)
                .bind(TOMBSTONE_TABLE)
                .bind(tombstone_key(&self.config.table_name))
                .bind(tombstone_image(outcome.deleted, outcome.restored))
                .execute(&mut *tx)
                .await
                .map_err(|e| sink_err("write tombstone", e))?;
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
        if !self.table_exists(JOURNAL).await? {
            return Ok(None);
        }
        let rows = sqlx::query(&journal_sql().select())
            .bind(run_id)
            .bind(TOMBSTONE_TABLE)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| sink_err("read tombstone", e))?;
        let want = tombstone_key(&self.config.table_name);
        for r in &rows {
            let key: String = r.get(0);
            if key == want {
                let image: Option<String> = r.get(1);
                return Ok(Some(parse_tombstone_image(image.as_deref())));
            }
        }
        Ok(None)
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
        let key = &self.config.write.key;
        if key.is_empty() {
            return Err(sink_err("journal key", "the sink config has no `key`"));
        }
        self.ensure_journal(tx).await?;
        let table = &self.config.table_name;
        let rows = sqlx::query(&format!(
            "SELECT key_json, before_json, first_touch, recorded_at FROM {JOURNAL}              WHERE run_id = ? AND table_name = ? COLLATE NOCASE"
        )).bind(run_id).bind(table).fetch_all(&mut **tx).await.map_err(|e| sink_err("read journal", e))?;
        if rows.is_empty() {
            return Ok(RollbackOutcome::nothing(
                "no journal rows for this run (was `rollback.journal` enabled when it ran?)",
            ));
        }

        let layout = JournalKeys::load(tx, table, key).await?;
        let signature = layout.signature();
        layout.stage(tx).await?;
        let mut entries = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for row in &rows {
            let raw: String = row.get(0);
            let before: Option<String> = row.get(1);
            let (typed, entry) = journal_entry(&raw, before.as_deref())?;
            let tuples = resolved_keys(tx, &layout, key, typed.is_some(), &entry, true).await?;
            check_signature(typed.as_deref(), &signature)?;
            for tuple in tuples {
                if !seen.insert(key_json(&tuple)) {
                    return Err(sink_err(
                        "journal key",
                        "multiple journal rows describe the same SQLite key",
                    ));
                }
                entries.push((
                    tuple,
                    entry.before.clone(),
                    row.get::<Option<i64>, _>(2),
                    row.get::<Option<String>, _>(3),
                ));
            }
        }
        let mut image_keys = Vec::new();
        let mut expected = Vec::new();
        for (tuple, image, _, _) in &entries {
            if let Some(image) = image {
                let fields = image
                    .as_object()
                    .ok_or_else(|| sink_err("journal key", "invalid before-image"))?;
                let parts = key
                    .iter()
                    .map(|column| {
                        let value = fields
                            .iter()
                            .find(|(name, _)| name.eq_ignore_ascii_case(column))
                            .map(|(_, value)| value)
                            .filter(|value| value.is_string() || value.is_number())
                            .ok_or_else(|| {
                                sink_err(
                                    "journal key",
                                    "before-image has no supported value for a key column",
                                )
                            })?;
                        Ok((column.clone(), value.clone()))
                    })
                    .collect::<Result<Vec<_>, FaucetError>>()?;
                image_keys.push(faucet_core::write_mode::KeyTuple(parts));
                expected.push(tuple);
            }
        }
        for (actual, expected) in layout
            .normalize(tx, &image_keys)
            .await?
            .iter()
            .zip(expected)
        {
            if key_json(actual) != key_json(expected) {
                return Err(sink_err(
                    "journal key",
                    "before-image addresses a different key",
                ));
            }
        }
        let columns = self.columns_of(tx, table).await?;
        let has_run_col = columns.iter().any(|column| column == &opts.run_id_column);
        // One join per chunk of keys tells which have a row and whose it is.
        let tuples: Vec<_> = entries.iter().map(|(tuple, ..)| tuple.clone()).collect();
        let reached = layout
            .reach(
                tx,
                table,
                has_run_col.then_some(opts.run_id_column.as_str()),
                run_id,
                &tuples,
            )
            .await?;
        let mut conflicts = 0;
        let mut unchecked = std::collections::HashMap::new();
        let mut deletes = Vec::new();
        let mut restores = Vec::new();
        for ((tuple, before, first, recorded), present) in entries.into_iter().zip(reached) {
            let changed = present.is_some_and(|owned| !owned) && has_run_col;
            if changed {
                conflicts += 1;
            } else {
                unchecked.insert(key_json(&tuple), (first, recorded));
            }
            if let Some(image) = before {
                restores.push(image);
            } else {
                deletes.push(tuple);
            }
        }
        if !unchecked.is_empty() {
            let first = unchecked.values().filter_map(|(first, _)| *first).min();
            let time = unchecked
                .values()
                .filter_map(|(_, time)| time.as_deref())
                .min();
            let legacy = unchecked.values().any(|(first, _)| first.is_none());
            let later = sqlx::query(&format!(
                "SELECT key_json, last_touch, recorded_at FROM {JOURNAL} WHERE table_name = ? COLLATE NOCASE AND run_id <> ?                  AND CASE WHEN last_touch IS NOT NULL AND NOT ? THEN last_touch >= ?                      ELSE recorded_at >= ? OR recorded_at IS NULL OR ? IS NULL END"
            )).bind(table).bind(run_id).bind(legacy).bind(first).bind(time).bind(time)
                .fetch_all(&mut **tx).await.map_err(|e| sink_err("read later journals", e))?;
            for row in later {
                let raw: String = row.get(0);
                let last: Option<i64> = row.get(1);
                let time: Option<String> = row.get(2);
                let (typed, entry) = journal_entry(&raw, None)?;
                check_signature(typed.as_deref(), &signature)?;
                for tuple in resolved_keys(tx, &layout, key, typed.is_some(), &entry, false).await?
                {
                    let encoded = key_json(&tuple);
                    if unchecked.get(&encoded).is_some_and(|(first, recorded)| {
                        match (first, last) {
                            (Some(first), Some(last)) => last >= *first,
                            _ => match (&time, recorded) {
                                (Some(time), Some(recorded)) => time >= recorded,
                                _ => true,
                            },
                        }
                    }) {
                        unchecked.remove(&encoded);
                        conflicts += 1;
                    }
                }
            }
        }
        sqlx::query(&format!("DROP TABLE {KEY_STAGE}"))
            .execute(&mut **tx)
            .await
            .map_err(|e| sink_err("drop staged journal keys", e))?;
        if conflicts > 0 && !opts.force {
            return Ok(RollbackOutcome::blocked(conflicts));
        }
        if opts.dry_run {
            return Ok(RollbackOutcome {
                deleted: deletes.len() as u64,
                restored: restores.len() as u64,
                conflicts,
                applied: false,
                note: Some("dry run".into()),
            });
        }
        let deleted = layout.delete_keys(tx, table, &deletes).await?;
        let restored = if restores.is_empty() {
            0
        } else {
            self.restore_images(tx, &restores).await?
        };
        sqlx::query(&format!(
            "DELETE FROM {JOURNAL} WHERE run_id = ? AND table_name = ? COLLATE NOCASE"
        ))
        .bind(run_id)
        .bind(table)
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
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE",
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

    /// Re-insert the journaled before-images (upserting by key)
    /// over the columns the images carry that the target can still take.
    async fn restore_images(&self, tx: &mut Tx<'_>, images: &[Value]) -> Result<u64, FaucetError> {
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
        let table = quote_ident_sqlite(&self.config.table_name);
        let cols = crate::sink::column_list(&columns);
        let conflict = crate::sink::on_conflict_clause(&self.config.write.key, &columns);
        let per = KEYS_PER_STATEMENT
            .min(MAX_SQLITE_PARAMS / columns.len().max(1))
            .max(1);
        let mut restored = 0;
        // Rows go in page order, several to a statement (each is its own
        // upsert: a journaled key appears once, so none touches a row twice).
        for chunk in images.chunks(per) {
            let mut tuples = Vec::with_capacity(chunk.len());
            let mut binds: Vec<Option<&Value>> = Vec::new();
            for image in chunk {
                let values: Vec<&Value> = columns
                    .iter()
                    .map(|column| image.get(column).unwrap_or(&Value::Null))
                    .collect();
                tuples.push(format!(
                    "({})",
                    values
                        .iter()
                        .map(|value| if value.is_object() { "unhex(?)" } else { "?" })
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
                binds.extend(values.into_iter().map(Some));
            }
            let sql = format!(
                "INSERT INTO {table} ({cols}) VALUES {} {conflict}",
                tuples.join(", ")
            );
            let mut query = sqlx::query(&sql);
            for value in binds.into_iter().flatten() {
                if value.is_object() {
                    let hex = value
                        .get(BLOB_HEX_KEY)
                        .and_then(Value::as_str)
                        .ok_or_else(|| sink_err("restore before-image", "invalid BLOB marker"))?;
                    query = query.bind(hex);
                } else {
                    query = crate::sink::bind_value(query, value);
                }
            }
            restored += query
                .execute(&mut **tx)
                .await
                .map_err(|e| sink_err("restore before-images", e))?
                .rows_affected();
        }
        Ok(restored)
    }

    /// Drop the journal rows of `run_id` for this table.
    pub(crate) async fn forget_run_impl(&self, run_id: &str) -> Result<(), FaucetError> {
        let mut tx = self
            .pool
            .begin_with(BEGIN_WRITE)
            .await
            .map_err(|e| sink_err("begin", e))?;
        self.ensure_journal(&mut tx).await?;
        sqlx::query(&format!(
            "DELETE FROM {JOURNAL} WHERE run_id = ? AND table_name = ? COLLATE NOCASE"
        ))
        .bind(run_id)
        .bind(&self.config.table_name)
        .execute(&mut *tx)
        .await
        .map_err(|e| sink_err("forget run", e))?;
        // The undo's tombstone lives exactly as long as the intent.
        sqlx::query(&format!(
            "DELETE FROM {JOURNAL} WHERE run_id = ? AND table_name = ?"
        ))
        .bind(run_id)
        .bind(TOMBSTONE_TABLE)
        .execute(&mut *tx)
        .await
        .map_err(|e| sink_err("forget tombstone", e))?;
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

type KeyQuery<'a> = sqlx::query::Query<'a, sqlx::Sqlite, sqlx::sqlite::SqliteArguments<'a>>;

fn bind_tuple<'a>(
    mut q: KeyQuery<'a>,
    tuple: &'a faucet_core::write_mode::KeyTuple,
) -> KeyQuery<'a> {
    for (_, value) in &tuple.0 {
        q = crate::sink::bind_value(q, value);
    }
    q
}

fn check_signature(stored: Option<&str>, current: &str) -> Result<(), FaucetError> {
    if stored.is_some_and(|signature| signature != current) {
        return Err(sink_err(
            "journal key",
            "configured key columns, affinity or collation differ from the run journal",
        ));
    }
    Ok(())
}

fn entry_has_key(entry: &JournalEntry, key: &[String]) -> bool {
    entry.key.len() == key.len()
        && key
            .iter()
            .all(|c| entry.key.get(c).is_some_and(|v| !v.is_null()))
}

async fn resolved_keys(
    tx: &mut sqlx::SqliteConnection,
    layout: &JournalKeys,
    key: &[String],
    typed: bool,
    entry: &JournalEntry,
    require_single: bool,
) -> Result<Vec<faucet_core::write_mode::KeyTuple>, FaucetError> {
    use faucet_core::write_mode::KeyTuple;
    if !entry_has_key(entry, key) {
        return Err(sink_err(
            "journal key",
            "configured key columns differ from the run journal; use the key configuration that wrote the original run",
        ));
    }
    let key = entry.tuple(key);
    if typed {
        if key
            .0
            .iter()
            .any(|(_, value)| !(value.is_string() || value.is_number()))
        {
            return Err(sink_err("journal key", "invalid typed key"));
        }
        return Ok(vec![key]);
    }
    let mut candidates = vec![KeyTuple(Vec::new())];
    for (name, value) in key.0 {
        let text = value
            .as_str()
            .ok_or_else(|| sink_err("journal key", "invalid legacy key"))?;
        if text.starts_with(['[', '{']) && serde_json::from_str::<Value>(text).is_ok() {
            return Err(sink_err("journal key", "ambiguous legacy JSON key"));
        }
        let forms = key_origins(text);
        if candidates.len() * forms.len() > MAX_LEGACY_CANDIDATES {
            return Err(sink_err(
                "journal key",
                "too many legacy key interpretations",
            ));
        }
        candidates = candidates
            .into_iter()
            .flat_map(|candidate| {
                forms
                    .iter()
                    .map(|value| {
                        let mut tuple = candidate.clone();
                        tuple.0.push((name.clone(), value.clone()));
                        tuple
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
    }
    let mut seen = std::collections::HashSet::new();
    let mut normalized = layout.normalize(tx, &candidates).await?;
    normalized.retain(|tuple| seen.insert(key_json(tuple)));
    if require_single && normalized.len() != 1 {
        return Err(sink_err(
            "journal key",
            "ambiguous legacy key; no rows were changed",
        ));
    }
    Ok(normalized)
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn key_origins_are_the_values_that_journal_as_the_text() {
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
    fn before_image_projection_quotes_names_and_identifiers() {
        let image = BeforeImage::new(vec!["id".into(), "o'k".into()]);
        assert!(
            image
                .projection
                .starts_with("json_object('id', CASE typeof(t.`id`)")
        );
        assert!(image.projection.contains("'o''k', CASE typeof(t.`o'k`)"));
        assert!(
            image
                .projection
                .contains("json_object('__faucet_blob_hex', hex(t.`id`))")
        );
        assert!(
            image
                .projection
                .contains("CASE WHEN typeof(t.`id`) = 'real' THEN t.`id` END")
        );
    }

    async fn memory() -> sqlx::SqliteConnection {
        use sqlx::Connection;
        sqlx::SqliteConnection::connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite")
    }

    async fn run(conn: &mut sqlx::SqliteConnection, sql: &str) {
        sqlx::query(sql).execute(&mut *conn).await.expect(sql);
    }

    fn tuple(pairs: &[(&str, Value)]) -> faucet_core::write_mode::KeyTuple {
        faucet_core::write_mode::KeyTuple(
            pairs
                .iter()
                .map(|(name, value)| ((*name).to_string(), value.clone()))
                .collect(),
        )
    }

    fn err_text<T>(result: Result<T, FaucetError>) -> String {
        match result {
            Ok(_) => panic!("expected an error"),
            Err(e) => e.to_string(),
        }
    }

    #[tokio::test]
    async fn a_unique_index_of_another_width_falls_back_to_the_integer_primary_key() {
        let mut conn = memory().await;
        run(
            &mut conn,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, UNIQUE (a, b))",
        )
        .await;
        let keys = JournalKeys::load(&mut conn, "t", &["id".to_string()])
            .await
            .unwrap();
        assert_eq!(keys.0.len(), 1);
        assert_eq!(keys.0[0].collation, "BINARY");
        assert_eq!(keys.0[0].affinity, "INTEGER");
    }

    #[tokio::test]
    async fn unique_indexes_with_different_collations_are_refused() {
        let mut conn = memory().await;
        run(&mut conn, "CREATE TABLE t (name TEXT)").await;
        run(
            &mut conn,
            "CREATE UNIQUE INDEX a ON t (name COLLATE NOCASE)",
        )
        .await;
        run(&mut conn, "CREATE UNIQUE INDEX b ON t (name)").await;
        let err = err_text(JournalKeys::load(&mut conn, "t", &["name".to_string()]).await);
        assert!(err.contains("different collations"), "{err}");
    }

    #[tokio::test]
    async fn a_key_without_a_unique_index_is_refused() {
        let mut conn = memory().await;
        run(&mut conn, "CREATE TABLE t (name TEXT, other TEXT)").await;
        let err = err_text(JournalKeys::load(&mut conn, "t", &["name".to_string()]).await);
        assert!(err.contains("unambiguous unique key"), "{err}");
    }

    #[tokio::test]
    async fn a_nocase_key_holding_nul_is_refused() {
        let mut conn = memory().await;
        run(&mut conn, "CREATE TABLE t (name TEXT)").await;
        run(
            &mut conn,
            "CREATE UNIQUE INDEX a ON t (name COLLATE NOCASE)",
        )
        .await;
        let keys = JournalKeys::load(&mut conn, "t", &["name".to_string()])
            .await
            .unwrap();
        keys.stage(&mut conn).await.unwrap();
        let err = err_text(
            keys.normalize(&mut conn, &[tuple(&[("name", json!("a\u{0}b"))])])
                .await,
        );
        assert!(err.contains("NOCASE key contains a NUL"), "{err}");
    }

    #[tokio::test]
    async fn a_comparison_matching_two_rows_is_refused() {
        let mut conn = memory().await;
        run(&mut conn, "CREATE TABLE t (name TEXT, v TEXT)").await;
        run(&mut conn, "INSERT INTO t VALUES ('A', '1'), ('a', '2')").await;
        let keys = JournalKeys(vec![KeyColumn {
            name: "name".into(),
            affinity: "TEXT",
            collation: "NOCASE".into(),
        }]);
        let image = BeforeImage::new(vec!["name".into(), "v".into()]);
        let err = err_text(
            keys.before_images(
                &mut conn,
                "t",
                &image,
                &[tuple(&[("name", json!("a"))])],
                false,
            )
            .await,
        );
        assert!(err.contains("matched multiple destination rows"), "{err}");
    }

    #[tokio::test]
    async fn a_blob_key_value_is_not_a_normalized_key() {
        let mut conn = memory().await;
        let row = sqlx::query("SELECT x'00ff'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        let err = err_text(read_key_value(&row, 0));
        assert!(err.contains("unsupported normalized key type"), "{err}");
    }

    #[test]
    fn an_unknown_typed_journal_version_is_refused() {
        let key = serde_json::json!(["sqlite-v9", "sig", "{}"]).to_string();
        let err = err_text(journal_entry(&key, None));
        assert!(err.contains("unknown typed journal version"), "{err}");
        let err = err_text(journal_entry("[1, 2", None));
        assert!(err.contains("invalid typed journal format"), "{err}");
    }

    #[test]
    fn a_journal_from_another_key_layout_is_refused() {
        check_signature(None, "now").unwrap();
        check_signature(Some("now"), "now").unwrap();
        let err = err_text(check_signature(Some("then"), "now"));
        assert!(err.contains("differ from the run journal"), "{err}");
    }

    #[tokio::test]
    async fn typed_and_legacy_keys_are_checked_before_they_are_used() {
        let mut conn = memory().await;
        let one = JournalKeys(vec![KeyColumn {
            name: "id".into(),
            affinity: "BLOB",
            collation: "BINARY".into(),
        }]);
        let key = vec!["id".to_string()];

        let typed = JournalEntry::decode(r#"{"id":true}"#, None).unwrap();
        let err = err_text(resolved_keys(&mut conn, &one, &key, true, &typed, true).await);
        assert!(err.contains("invalid typed key"), "{err}");

        let json_text = JournalEntry::decode(r#"{"id":"[1]"}"#, None).unwrap();
        let err = err_text(resolved_keys(&mut conn, &one, &key, false, &json_text, true).await);
        assert!(err.contains("ambiguous legacy JSON key"), "{err}");

        let wide: Vec<String> = (0..6).map(|i| format!("k{i}")).collect();
        let layout = JournalKeys(
            wide.iter()
                .map(|name| KeyColumn {
                    name: name.clone(),
                    affinity: "BLOB",
                    collation: "BINARY".into(),
                })
                .collect(),
        );
        let raw =
            serde_json::Value::Object(wide.iter().map(|name| (name.clone(), json!("7"))).collect())
                .to_string();
        let many = JournalEntry::decode(&raw, None).unwrap();
        let err = err_text(resolved_keys(&mut conn, &layout, &wide, false, &many, false).await);
        assert!(err.contains("too many legacy key interpretations"), "{err}");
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
