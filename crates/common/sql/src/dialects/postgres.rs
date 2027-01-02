//! PostgreSQL.

use crate::dialect::{SqlDialect, TableTarget};
use crate::mapping::ColumnMatching;
use faucet_core::rollback::JournalSql;
use faucet_core::{FaucetError, LogicalType, SqlBaseType};

/// PostgreSQL: double-quoted identifiers, `$n::type` placeholders (the bound
/// text goes through the column type's input function), 65535 parameters,
/// `ON CONFLICT … DO UPDATE SET … = EXCLUDED.…`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Postgres;

/// PostgreSQL's per-statement bind-parameter ceiling.
pub const PARAM_LIMIT: usize = 65535;

fn quote(name: &str) -> String {
    faucet_core::util::quote_ident(name)
}

fn is_plain_type_name(t: &str) -> bool {
    t.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && t.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn placeholder(n: usize) -> String {
    format!("${n}")
}

impl SqlDialect for Postgres {
    fn name(&self) -> &'static str {
        "postgres"
    }

    fn quote_ident(&self, name: &str) -> String {
        quote(name)
    }

    /// A type name that is not a plain lower-case identifier (a catalog
    /// `typname` such as `MyEnum` or one holding spaces or quotes) is quoted.
    fn placeholder(&self, n: usize, sql_type: Option<&str>) -> String {
        match sql_type {
            Some(t) if is_plain_type_name(t) => format!("${n}::{t}"),
            Some(t) => format!("${n}::{}", quote(t)),
            None => placeholder(n),
        }
    }

    fn write_placeholder(&self, out: &mut String, n: usize, sql_type: Option<&str>) {
        use std::fmt::Write as _;
        // Writing to a `String` cannot fail.
        let _ = match sql_type {
            Some(t) if is_plain_type_name(t) => write!(out, "${n}::{t}"),
            Some(t) => write!(out, "${n}::{}", quote(t)),
            None => write!(out, "${n}"),
        };
    }

    fn param_limit(&self) -> usize {
        PARAM_LIMIT
    }

    fn column_matching(&self) -> ColumnMatching {
        ColumnMatching::Exact
    }

    fn type_name(&self, t: SqlBaseType) -> &'static str {
        match t {
            SqlBaseType::Integer => "bigint",
            SqlBaseType::Double => "double precision",
            SqlBaseType::Boolean => "boolean",
            SqlBaseType::Text => "text",
            SqlBaseType::Json => "jsonb",
        }
    }

    fn time_fraction_digits(&self) -> Option<usize> {
        Some(6)
    }

    fn declared_type_name(&self, t: &LogicalType) -> Option<String> {
        Some(match t {
            LogicalType::Int64 => "bigint".into(),
            LogicalType::Float64 => "double precision".into(),
            LogicalType::Bool => "boolean".into(),
            LogicalType::String => "text".into(),
            LogicalType::Decimal { .. } => {
                super::declared_decimal(t, 1000, Some("numeric"), "numeric")?
            }
            LogicalType::Date => "date".into(),
            LogicalType::Time => "time".into(),
            LogicalType::Timestamp { tz: true } => "timestamptz".into(),
            LogicalType::Timestamp { tz: false } => "timestamp".into(),
            LogicalType::Uuid => "uuid".into(),
            LogicalType::Bytes => "bytea".into(),
            LogicalType::Json => "jsonb".into(),
            _ => return None,
        })
    }

    fn declared_key_type_name(&self, t: &LogicalType) -> Option<String> {
        self.declared_type_name(t)
    }

    /// An integer column that starts receiving fractions becomes exact
    /// `numeric`, never `double precision`, which would round every stored
    /// value above 2^53.
    fn widened_type_name(&self, from: Option<SqlBaseType>, to: SqlBaseType) -> &'static str {
        match (from, to) {
            (Some(SqlBaseType::Integer), SqlBaseType::Double) => "numeric",
            _ => self.type_name(to),
        }
    }

    fn upsert_tail(&self, key: &[String], columns: &[String]) -> Option<String> {
        let key_list = key.iter().map(|k| quote(k)).collect::<Vec<_>>().join(", ");
        let updates: Vec<String> = columns
            .iter()
            .filter(|c| !key.iter().any(|k| k == *c))
            .map(|c| format!("{q} = EXCLUDED.{q}", q = quote(c)))
            .collect();
        Some(if updates.is_empty() {
            format!("ON CONFLICT ({key_list}) DO NOTHING")
        } else {
            format!(
                "ON CONFLICT ({key_list}) DO UPDATE SET {}",
                updates.join(", ")
            )
        })
    }

    fn json_table_columns(&self, column: &str) -> Result<String, FaucetError> {
        Ok(format!(
            "{} bigserial PRIMARY KEY, {} jsonb NOT NULL",
            quote("id"),
            quote(column)
        ))
    }

    fn add_column_sql(
        &self,
        target: &TableTarget,
        column: &str,
        t: SqlBaseType,
    ) -> Result<String, FaucetError> {
        Ok(format!(
            "ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}",
            target.reference,
            quote(column),
            self.type_name(t)
        ))
    }

    fn alter_column_type_sql(
        &self,
        target: &TableTarget,
        column: &str,
        type_name: &str,
    ) -> Result<Option<String>, FaucetError> {
        let q = quote(column);
        Ok(Some(format!(
            "ALTER TABLE {} ALTER COLUMN {q} TYPE {type_name} USING {q}::{type_name}",
            target.reference
        )))
    }

    fn drop_not_null_sql(
        &self,
        target: &TableTarget,
        column: &str,
    ) -> Result<Option<String>, FaucetError> {
        Ok(Some(format!(
            "ALTER TABLE {} ALTER COLUMN {} DROP NOT NULL",
            target.reference,
            quote(column)
        )))
    }

    /// `ON COMMIT DROP` scopes the table to the cleanup's transaction, so no
    /// drop is needed and concurrent cleanups never collide on the name.
    fn cleanup_create_sql(
        &self,
        _target: &TableTarget,
        key: &[String],
        key_types: &[Option<&str>],
    ) -> Result<String, FaucetError> {
        let cols = key
            .iter()
            .zip(key_types)
            .map(|(k, t)| format!("{} {}", quote(k), t.unwrap_or("text")))
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!(
            "CREATE TEMP TABLE {} ({cols}) ON COMMIT DROP",
            self.cleanup_keys_table()
        ))
    }

    fn cleanup_delete_sql(
        &self,
        target: &TableTarget,
        scope: &[String],
        scope_types: &[Option<&str>],
        key: &[String],
    ) -> Result<String, FaucetError> {
        let scope_pred = scope
            .iter()
            .enumerate()
            .map(|(i, c)| {
                format!(
                    "t.{} = {}",
                    quote(c),
                    self.placeholder(i + 1, scope_types.get(i).copied().flatten())
                )
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let join_pred = key
            .iter()
            .map(|k| {
                let q = quote(k);
                format!("c.{q} = t.{q}")
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        Ok(format!(
            "DELETE FROM {} t WHERE {}NOT EXISTS (SELECT 1 FROM {} c WHERE {join_pred})",
            target.reference,
            crate::dialect::scope_and(&scope_pred),
            self.cleanup_keys_table()
        ))
    }

    fn cleanup_absent_keys_sql(
        &self,
        target: &TableTarget,
        scope: &[String],
        scope_types: &[Option<&str>],
        key: &[String],
    ) -> Result<Option<String>, FaucetError> {
        self.cleanup_absent_keys_typed_sql(target, scope, scope_types, key, &[])
    }

    /// A `bytea` key renders as unwrapped base64 (the form the writes
    /// decode), not `json_build_object`'s `\x…` hex text.
    fn cleanup_absent_keys_typed_sql(
        &self,
        target: &TableTarget,
        scope: &[String],
        scope_types: &[Option<&str>],
        key: &[String],
        key_types: &[Option<&str>],
    ) -> Result<Option<String>, FaucetError> {
        let pairs = key
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let col = format!("t.{}", quote(k));
                let value = if key_types
                    .get(i)
                    .copied()
                    .flatten()
                    .is_some_and(|t| t.trim().eq_ignore_ascii_case("bytea"))
                {
                    format!("replace(encode({col}, 'base64'), E'\\n', '')")
                } else {
                    col
                };
                format!("{}, {value}", self.quote_literal(k))
            })
            .collect::<Vec<_>>()
            .join(", ");
        let delete = self.cleanup_delete_sql(target, scope, scope_types, key)?;
        Ok(Some(delete.replacen(
            "DELETE FROM ",
            &format!("SELECT json_build_object({pairs})::text FROM "),
            1,
        )))
    }

    fn cleanup_table_display(&self, target: &TableTarget) -> String {
        target.reference.clone()
    }

    fn commit_token_table_sql(&self) -> String {
        let (t, s, k) = self.commit_token_names();
        format!(
            "CREATE TABLE IF NOT EXISTS {t} ({s} TEXT PRIMARY KEY, {k} TEXT NOT NULL, updated_at TIMESTAMPTZ DEFAULT now())"
        )
    }

    fn commit_token_upsert_sql(&self) -> String {
        let (t, s, k) = self.commit_token_names();
        format!(
            "INSERT INTO {t} ({s}, {k}) VALUES ($1, $2) ON CONFLICT ({s}) DO UPDATE SET {k} = EXCLUDED.{k}, updated_at = now()"
        )
    }

    fn commit_token_adopt_sql(&self) -> String {
        let (t, s, k) = self.commit_token_names();
        format!(
            "INSERT INTO {t} ({s}, {k}) VALUES ($1, $2) ON CONFLICT ({s}) DO UPDATE SET {k} = EXCLUDED.{k}, updated_at = now() WHERE {t}.{k} < EXCLUDED.{k}"
        )
    }

    fn journal_sql(&self) -> Option<JournalSql> {
        Some(JournalSql {
            quote,
            placeholder,
            before_type: "JSONB",
            insert_prefix: "INSERT",
            insert_suffix: " ON CONFLICT DO NOTHING",
            // UTC, so the zone-less column orders runs the same whatever the
            // session's TimeZone (CORE-DATA-L14).
            now: "(now() AT TIME ZONE 'UTC')",
            key_column: faucet_core::rollback::KEY_COLUMN_TEXT,
            primary_key: faucet_core::rollback::PRIMARY_KEY_TEXT,
        })
    }

    fn no_matching_column_message(
        &self,
        index: usize,
        fields: &[&String],
        columns: &[&String],
        _table: &str,
    ) -> String {
        format!(
            "postgres: record {index} has no field matching a column of the target table \
             (record fields: {fields:?}; table columns: {columns:?}) — column names are case-sensitive"
        )
    }
}
