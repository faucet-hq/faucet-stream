//! Cloud Spanner sink implementation.
//!
//! Records are written as batched **mutations** (`Insert` for append,
//! `InsertOrUpdate` for upsert, `Delete` for delete mode), one atomic
//! `Commit` per chunk. Values are encoded against the destination column
//! types read once from `INFORMATION_SCHEMA` (see
//! [`faucet_common_spanner::encode`]). Exactly-once delivery commits the
//! page's mutations and a `faucet_commit_token` watermark row in a single
//! read-write transaction.

use crate::config::SpannerSinkConfig;
use async_trait::async_trait;
use faucet_common_spanner::decode::SpannerJson;
use faucet_common_spanner::encode::{EncodedKind, canonical_kind, encode_to_kind};
use faucet_common_spanner::quote_ident_spanner;
use faucet_common_spanner::types::{SpannerType, parse_spanner_type, spanner_type_to_json_schema};
use faucet_core::CallExt as _;
use faucet_core::driver::{
    CleanupDriver, CommitTokenDriver, DriverSink, PageWrite, RowPolicy, SchemaDriver, SinkDriver,
};
use faucet_core::{CallSlot, FaucetError};
use gcloud_googleapis::spanner::admin::database::v1::UpdateDatabaseDdlRequest;
use gcloud_googleapis::spanner::v1::Mutation;
use gcloud_spanner::client::Client;
use gcloud_spanner::key::Key;
use gcloud_spanner::mutation::{delete, insert_or_update};
use gcloud_spanner::statement::{Statement, ToKind};
use gcloud_spanner::value::CommitTimestamp;
use prost_types::value::Kind;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

/// Conservative bound on mutated cells per commit. Spanner rejects commits
/// above ~80,000 mutated cells (rows × columns, **plus** secondary-index
/// amplification the client cannot see), so the sink chunks well below it.
const CELL_BUDGET: usize = 60_000;

/// Estimated value bytes after which an append / upsert commit chunk closes.
/// Spanner's commit limit is about 100 MiB; half of it leaves room for the
/// estimate undercounting protobuf framing and index entries.
const COMMIT_BYTE_BUDGET: usize = 50 * 1024 * 1024;

/// Hard limits of one Spanner commit, used by the exactly-once path (a page
/// commits atomically with its token and cannot be split): 80,000 mutated
/// cells and about 100 MiB. Only a page that certainly cannot commit is
/// refused; the byte figure is an estimate that undercounts framing, so it is
/// compared with 95 MiB.
const COMMIT_CELL_LIMIT: usize = 80_000;
const COMMIT_BYTE_LIMIT: usize = 95 * 1024 * 1024;

/// Live table metadata read from `INFORMATION_SCHEMA` (cached per sink).
#[derive(Debug, Clone)]
struct TableMeta {
    /// The table's declared name (the config may spell it in another case).
    table: String,
    /// `(name, type, nullable)` in declared column order.
    columns: Vec<(String, SpannerType, bool)>,
    /// PRIMARY KEY column names, in key order.
    pk: Vec<String>,
    /// The column names, indexed for per-field lookups.
    resolver: faucet_core::columns::ColumnResolver,
    /// Lower-cased names of `GENERATED ALWAYS AS (...)` columns: Spanner
    /// computes them and rejects a commit that writes one.
    generated: HashSet<String>,
}

impl TableMeta {
    fn new(table: String, columns: Vec<(String, SpannerType, bool)>, pk: Vec<String>) -> Self {
        let resolver = faucet_core::columns::ColumnResolver::new(
            columns.iter().map(|(c, _, _)| c.clone()).collect(),
            faucet_core::ColumnMatching::CaseInsensitive,
        );
        Self {
            table,
            columns,
            pk,
            resolver,
            generated: HashSet::new(),
        }
    }

    /// `self` with `generated` (column names, any case) marked as computed by
    /// Spanner and never written.
    fn with_generated(mut self, generated: impl IntoIterator<Item = String>) -> Self {
        self.generated = generated.into_iter().map(|g| g.to_lowercase()).collect();
        self
    }

    /// Whether `col` is a generated (read-only) column.
    fn is_generated(&self, col: &str) -> bool {
        !self.generated.is_empty() && self.generated.contains(&col.to_lowercase())
    }

    fn type_of(&self, col: &str) -> Option<&SpannerType> {
        self.column(col).map(|(_, ty, _)| ty)
    }

    fn has_column(&self, col: &str) -> bool {
        self.column(col).is_some()
    }

    /// The column `name` addresses: GoogleSQL identifiers are
    /// case-insensitive, so the exact spelling, else one equal ignoring ASCII
    /// case.
    fn column(&self, name: &str) -> Option<&(String, SpannerType, bool)> {
        self.resolver.index_of(name).map(|i| &self.columns[i])
    }

    fn names(&self) -> Vec<String> {
        self.columns.iter().map(|(c, _, _)| c.clone()).collect()
    }

    /// `key` spelled as the table declares its columns.
    fn canonical_key(&self, key: &[String]) -> Vec<String> {
        key.iter()
            .map(|k| {
                self.column(k)
                    .map_or_else(|| k.clone(), |(c, _, _)| c.clone())
            })
            .collect()
    }
}

/// `record` with each field renamed to the spelling of the column it
/// addresses (exact, else equal ignoring case), so the mutation and its key
/// read the value the table will hold; borrowed when no field needs renaming.
/// Two fields that both fold onto one column with neither spelled exactly are
/// an error: picking one would drop the other silently.
fn canonical_object<'a>(
    record: &'a Value,
    meta: &TableMeta,
) -> Result<Cow<'a, serde_json::Map<String, Value>>, String> {
    let obj = record
        .as_object()
        .ok_or_else(|| "record is not a JSON object".to_string())?;
    if let Some(fold) = meta.resolver.ambiguous_fold(obj) {
        return Err(format!(
            "fields `{}` and `{}` both name column `{}`; keep one of them",
            fold.first, fold.second, fold.column
        ));
    }
    Ok(meta.resolver.canonical_record(obj))
}

/// A page with every record renamed by [`canonical_object`]; the page itself
/// when no record needs it. `refused(index, record, reason)` decides what a
/// record that cannot be renamed becomes: an error for the page, a
/// replacement, or itself.
fn canonical_page<'a>(
    records: &'a [Value],
    meta: &TableMeta,
    mut refused: impl FnMut(usize, &Value, String) -> Result<Option<Value>, FaucetError>,
) -> Result<Cow<'a, [Value]>, FaucetError> {
    let mut owned: Option<Vec<Value>> = None;
    for (idx, record) in records.iter().enumerate() {
        let replacement = match canonical_object(record, meta) {
            Ok(Cow::Borrowed(_)) => None,
            Ok(Cow::Owned(renamed)) => Some(Value::Object(renamed)),
            Err(reason) => refused(idx, record, reason)?,
        };
        match (replacement, owned.as_mut()) {
            (Some(value), Some(page)) => page.push(value),
            (Some(value), None) => {
                let mut page = Vec::with_capacity(records.len());
                page.extend_from_slice(&records[..idx]);
                page.push(value);
                owned = Some(page);
            }
            (None, Some(page)) => page.push(record.clone()),
            (None, None) => {}
        }
    }
    Ok(owned.map_or(Cow::Borrowed(records), Cow::Owned))
}

/// [`canonical_object`] by scanning every column per record. The reference
/// the indexed lookup is checked against.
#[cfg(test)]
fn canonical_record(record: &Value, names: &[String]) -> Result<Value, String> {
    let obj = record
        .as_object()
        .ok_or_else(|| "record is not a JSON object".to_string())?;
    for column in names {
        if obj.contains_key(column) {
            continue;
        }
        let folded: Vec<&String> = obj
            .keys()
            .filter(|k| k.eq_ignore_ascii_case(column))
            .collect();
        if let [a, b, ..] = folded.as_slice() {
            return Err(format!(
                "fields `{a}` and `{b}` both name column `{column}`; keep one of them"
            ));
        }
    }
    Ok(Value::Object(faucet_core::canonical_record(
        obj,
        names,
        faucet_core::ColumnMatching::CaseInsensitive,
    )))
}

/// The input rows each commit chunk stands for: `covers` is the rows of every
/// planned mutation in order, `lens` the number of mutations in each chunk.
fn split_covers(covers: Vec<Vec<usize>>, lens: &[usize]) -> Vec<Vec<usize>> {
    let mut covers = covers.into_iter();
    lens.iter()
        .map(|n| covers.by_ref().take(*n).flatten().collect())
        .collect()
}

/// Fail the rows of a chunk that was cut (outcome unknown) or never sent, with
/// `cause`, unless they already failed for their own reason.
fn fail_cut_rows(outcomes: &mut [faucet_core::RowOutcome], rows: Vec<usize>, cause: &FaucetError) {
    let mut failed = faucet_core::driver::RowOutcomes::new();
    failed.fail_undecided(rows, cause, "spanner");
    for (idx, outcome) in failed.into_map() {
        if outcomes[idx].is_ok() {
            outcomes[idx] = outcome;
        }
    }
}

/// One planned mutation plus the number of cells it mutates (drives the
/// per-commit cell budget).
#[derive(Debug)]
struct Planned {
    mutation: Mutation,
    cells: usize,
    /// Estimated encoded size of the mutation's values, for the per-commit
    /// byte budget.
    bytes: usize,
}

/// Estimated encoded size of one value: text and bytes by length, scalars as
/// eight, lists and structs as the sum of their members.
fn kind_bytes(kind: &Kind) -> usize {
    match kind {
        Kind::StringValue(s) => s.len(),
        Kind::ListValue(l) => l
            .values
            .iter()
            .map(|v| v.kind.as_ref().map_or(0, kind_bytes))
            .sum::<usize>()
            .max(8),
        Kind::StructValue(s) => s
            .fields
            .iter()
            .map(|(k, v)| k.len() + v.kind.as_ref().map_or(0, kind_bytes))
            .sum::<usize>()
            .max(8),
        _ => 8,
    }
}

/// A write mutation built straight from owned values (no per-cell copy).
fn write_mutation(op: WriteOp, table: &str, cols: &[&str], kinds: Vec<Kind>) -> Mutation {
    use gcloud_googleapis::spanner::v1::mutation::{Operation, Write};
    let write = Write {
        table: table.to_string(),
        columns: cols.iter().map(|c| (*c).to_string()).collect(),
        values: vec![prost_types::ListValue {
            values: kinds
                .into_iter()
                .map(|k| prost_types::Value { kind: Some(k) })
                .collect(),
        }],
    };
    Mutation {
        operation: Some(match op {
            WriteOp::Insert => Operation::Insert(write),
            WriteOp::InsertOrUpdate => Operation::InsertOrUpdate(write),
        }),
    }
}

/// Which write mutation to build for a data row.
#[derive(Clone, Copy, PartialEq)]
enum WriteOp {
    /// Append mode — duplicate PKs fail the commit.
    Insert,
    /// Upsert mode — Spanner's native keyed upsert.
    InsertOrUpdate,
}

/// Build the mutation for one record: columns are the intersection of the
/// record's top-level fields with the table's columns, encoded per column
/// type. Fields with no matching column are dropped with a one-shot warning
/// (`warned` dedups across the sink's lifetime). A record with *no* matching
/// column, a non-object record, or an encode failure is an `Err` naming the
/// column.
fn build_row_mutation(
    table: &str,
    record: &Value,
    meta: &TableMeta,
    op: WriteOp,
    warned: &mut HashSet<String>,
) -> Result<Planned, String> {
    let obj = canonical_object(record, meta)?;

    let mut cols: Vec<&str> = Vec::new();
    let mut vals: Vec<Kind> = Vec::new();
    let mut bytes = 0usize;
    for (name, ty, _) in &meta.columns {
        if let Some(v) = obj.get(name) {
            if meta.is_generated(name) {
                if warned.insert(name.clone()) {
                    tracing::warn!(
                        column = %name,
                        table = %table,
                        "column is generated by Spanner; its value is dropped (warned once per column)"
                    );
                }
                continue;
            }
            let kind = encode_to_kind(v, ty).map_err(|e| format!("column `{name}`: {e}"))?;
            bytes += kind_bytes(&kind);
            cols.push(name.as_str());
            vals.push(kind);
        }
    }
    for key in obj.keys() {
        if !meta.has_column(key) && warned.insert(key.clone()) {
            tracing::warn!(
                field = %key,
                table = %table,
                "record field has no matching Spanner column; dropping it (warned once per field)"
            );
        }
    }
    if cols.is_empty() {
        return Err("record has no fields matching table columns".into());
    }

    let cells = cols.len();
    Ok(Planned {
        mutation: write_mutation(op, table, &cols, vals),
        cells,
        bytes,
    })
}

/// Encode a key tuple into **PRIMARY KEY column order**, which may differ from
/// the configured `key` order — Spanner keys are always addressed in PK order.
///
/// Encoding through the destination column type is also what makes two key
/// values comparable: an INT64 key written as the JSON number `1` and the same
/// key read back from Spanner both land as `StringValue("1")`.
fn encode_key_in_pk_order(
    key_tuple: &faucet_core::KeyTuple,
    meta: &TableMeta,
) -> Result<Vec<Kind>, String> {
    let mut vals: Vec<Kind> = Vec::with_capacity(meta.pk.len());
    for pk_col in &meta.pk {
        let (_, v) = key_tuple
            .0
            .iter()
            .find(|(col, _)| col == pk_col)
            .or_else(|| {
                key_tuple
                    .0
                    .iter()
                    .find(|(col, _)| col.eq_ignore_ascii_case(pk_col))
            })
            .ok_or_else(|| format!("delete key is missing PK column `{pk_col}`"))?;
        let ty = meta
            .type_of(pk_col)
            .ok_or_else(|| format!("PK column `{pk_col}` not found in table metadata"))?;
        vals.push(encode_to_kind(v, ty).map_err(|e| format!("key column `{pk_col}`: {e}"))?);
    }
    Ok(vals)
}

/// Wrap PK-ordered encoded values into a `Delete` mutation.
fn delete_mutation_from_kinds(table: &str, kinds: Vec<Kind>) -> Planned {
    let cells = kinds.len().max(1);
    let vals: Vec<EncodedKind> = kinds.into_iter().map(EncodedKind).collect();
    let refs: Vec<&dyn ToKind> = vals.iter().map(|v| v as &dyn ToKind).collect();
    let bytes = vals.iter().map(|v| kind_bytes(&v.0)).sum::<usize>() + table.len();
    Planned {
        mutation: delete(table, Key::composite(&refs)),
        cells,
        bytes,
    }
}

/// An exactly-once page commits atomically with its token, so it cannot be
/// split: refuse (non-retriably, with the fix) a page that certainly exceeds
/// one commit, instead of retrying Spanner's INVALID_ARGUMENT forever.
fn check_exactly_once_fits(planned: &[Planned]) -> Result<(), FaucetError> {
    let cells: usize = planned.iter().map(|p| p.cells).sum::<usize>() + 3;
    let bytes: usize = planned.iter().map(|p| p.bytes).sum();
    if cells > COMMIT_CELL_LIMIT || bytes > COMMIT_BYTE_LIMIT {
        return Err(FaucetError::Config(format!(
            "spanner exactly-once: the page holds about {cells} mutated cells and {bytes} bytes, \
             past one Spanner commit ({COMMIT_CELL_LIMIT} cells, about 100 MiB); a page commits \
             atomically with its token and cannot be split, so lower the source `batch_size` (the \
             page size) until it fits"
        )));
    }
    Ok(())
}

/// Whether a metadata error says `IS_GENERATED` is not a column of this
/// Spanner build's `INFORMATION_SCHEMA.COLUMNS`.
fn lacks_is_generated(message: &str) -> bool {
    message.to_lowercase().contains("is_generated")
}

/// Build the delete mutation for one planned key tuple.
fn build_delete_mutation(
    table: &str,
    key_tuple: &faucet_core::KeyTuple,
    meta: &TableMeta,
) -> Result<Planned, String> {
    Ok(delete_mutation_from_kinds(
        table,
        encode_key_in_pk_order(key_tuple, meta)?,
    ))
}

/// Split planned mutations into commit-sized chunks: at most `batch_size`
/// rows (0 = unbounded) and at most [`CELL_BUDGET`] cells per chunk. A single
/// row above the budget still ships alone — Spanner, not the sink, is the
/// authority on rejecting it.
fn chunk_by_cells(planned: Vec<Planned>, batch_size: usize, budget: usize) -> Vec<Vec<Mutation>> {
    chunk_planned(planned, batch_size, budget, COMMIT_BYTE_BUDGET)
}

/// [`chunk_by_cells`] with an explicit byte budget: a chunk also closes before
/// its estimated value bytes would pass `byte_budget`.
fn chunk_planned(
    planned: Vec<Planned>,
    batch_size: usize,
    budget: usize,
    byte_budget: usize,
) -> Vec<Vec<Mutation>> {
    let row_cap = if batch_size == 0 {
        usize::MAX
    } else {
        batch_size
    };
    let mut chunks: Vec<Vec<Mutation>> = Vec::new();
    let mut current: Vec<Mutation> = Vec::new();
    let mut cells = 0usize;
    let mut bytes = 0usize;
    for p in planned {
        if !current.is_empty()
            && (cells + p.cells > budget
                || bytes + p.bytes > byte_budget
                || current.len() >= row_cap)
        {
            chunks.push(std::mem::take(&mut current));
            cells = 0;
            bytes = 0;
        }
        cells += p.cells;
        bytes += p.bytes;
        current.push(p.mutation);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

// ---------------------------------------------------------------------------
// Scoped cleanup (issue #478)
// ---------------------------------------------------------------------------

/// SQL expression converting the STRING-bound scope parameter `@name` into the
/// destination column's type.
///
/// Scope values are bound as STRING and cast in SQL rather than bound at their
/// native type: the client derives a parameter's Spanner type from the *Rust*
/// type it is given, and a cleanup scope carries `serde_json::Value`s whose
/// destination type is only known at runtime from `INFORMATION_SCHEMA`. Casting
/// in the statement keeps one binding path for every column type — the same
/// trick the BigQuery cleanup uses with `JSON_VALUE(@scope, …)`.
///
/// Types with no equality semantics (JSON, ARRAY, STRUCT/PROTO) are refused
/// rather than silently compared.
fn scope_cast_expr(param: &str, ty: &SpannerType) -> Result<String, String> {
    Ok(match ty {
        // Already a STRING parameter — no conversion needed.
        SpannerType::String => format!("@{param}"),
        SpannerType::Bool => format!("CAST(@{param} AS BOOL)"),
        SpannerType::Int64 => format!("CAST(@{param} AS INT64)"),
        SpannerType::Float32 => format!("CAST(@{param} AS FLOAT32)"),
        SpannerType::Float64 => format!("CAST(@{param} AS FLOAT64)"),
        SpannerType::Timestamp => format!("CAST(@{param} AS TIMESTAMP)"),
        SpannerType::Date => format!("CAST(@{param} AS DATE)"),
        SpannerType::Numeric => format!("CAST(@{param} AS NUMERIC)"),
        // BYTES travel base64-encoded everywhere else in this connector, so
        // decode rather than reinterpreting the text's UTF-8 bytes.
        SpannerType::Bytes => format!("FROM_BASE64(@{param})"),
        SpannerType::Json | SpannerType::Array(_) | SpannerType::Other => {
            return Err(
                "column type does not support equality and cannot be used in a cleanup scope"
                    .into(),
            );
        }
    })
}

/// Canonical text form of a scope value for its STRING-bound parameter.
///
/// Routed through [`encode_to_kind`] so the scope value is validated against
/// the destination column type exactly like a written value would be (an INT64
/// column rejects `1.5` here rather than at the server).
fn scope_param_text(value: &Value, ty: &SpannerType) -> Result<String, String> {
    match encode_to_kind(value, ty)? {
        Kind::StringValue(s) => Ok(s),
        Kind::BoolValue(b) => Ok(b.to_string()),
        Kind::NumberValue(n) => Ok(n.to_string()),
        // `CleanupPolicy::new` already refuses a null scope value; this is the
        // backstop, because `col = NULL` is never true and would silently make
        // the cleanup a no-op instead of an error.
        Kind::NullValue(_) => Err("scope value is null".into()),
        _ => Err("scope value is not a scalar".into()),
    }
}

/// `SELECT <pk…> FROM <table> WHERE <col> = <expr> AND …` — reads the primary
/// keys of every row the invocation claimed to be authoritative for.
fn build_scope_select_sql(table: &str, pk: &[String], preds: &[(String, String)]) -> String {
    let cols = pk
        .iter()
        .map(|c| quote_ident_spanner(c))
        .collect::<Vec<_>>()
        .join(", ");
    let where_clause = preds
        .iter()
        .map(|(col, expr)| format!("{} = {expr}", quote_ident_spanner(col)))
        .collect::<Vec<_>>()
        .join(" AND ");
    // No predicate: a complete-read cleanup covers the whole table.
    if where_clause.is_empty() {
        return format!("SELECT {cols} FROM {}", quote_ident_spanner(table));
    }
    format!(
        "SELECT {cols} FROM {} WHERE {where_clause}",
        quote_ident_spanner(table)
    )
}

/// Canonical, hashable form of one encoded key value.
///
/// Length-prefixed so concatenating a composite key cannot alias: the tuples
/// `("ab", "c")` and `("a", "bc")` must not produce the same fingerprint.
fn kind_fingerprint(kind: &Kind) -> String {
    let (tag, body) = match kind {
        Kind::NullValue(_) => ('n', String::new()),
        Kind::BoolValue(b) => ('b', b.to_string()),
        Kind::NumberValue(f) => ('f', format!("{f:?}")),
        Kind::StringValue(s) => ('s', s.clone()),
        // A PK column is always a scalar, so these are unreachable in practice;
        // fall back to the structural form rather than aliasing distinct keys.
        other => ('x', format!("{other:?}")),
    };
    format!("{tag}{}:{body}", body.len())
}

/// A PK-ordered key tuple in Spanner's own rendering of each column type, so a
/// written key and the live key it produced fingerprint alike (SQL-31).
fn canonical_tuple(vals: Vec<Kind>, meta: &TableMeta) -> Vec<Kind> {
    vals.into_iter()
        .zip(&meta.pk)
        .map(|(kind, col)| match meta.type_of(col) {
            Some(ty) => canonical_kind(kind, ty),
            None => kind,
        })
        .collect()
}

/// Fingerprint of a whole PK-ordered key tuple.
fn tuple_fingerprint(vals: &[Kind]) -> String {
    vals.iter()
        .map(kind_fingerprint)
        .collect::<Vec<_>>()
        .join("|")
}

/// Pure: the live rows in the scope that this run did not write.
///
/// An empty `seen` set leaves every live row stale — the source reported the
/// scope empty, which is exactly the case scoped cleanup exists for.
fn stale_key_rows(live: Vec<Vec<Kind>>, seen: &HashSet<String>) -> Vec<Vec<Kind>> {
    live.into_iter()
        .filter(|vals| !seen.contains(&tuple_fingerprint(vals)))
        .collect()
}

/// Refuse a cleanup whose delete set would exceed the per-commit cell budget.
///
/// Why refuse instead of chunking: the read and the delete must be one
/// transaction (Spanner locks the rows it read, so nothing can slip into the
/// scope between deciding and deleting), and a transaction commits exactly
/// once. Chunking would therefore mean several commits — a partial cleanup,
/// with every chunk after the first deciding from an already-stale snapshot.
/// [`CELL_BUDGET`] rows is far above the per-parent scopes this feature targets
/// (and above what core's own key ceiling makes reachable), so refusing loudly
/// beats half-cleaning silently.
fn check_cleanup_cell_budget(
    rows: usize,
    cells_per_row: usize,
    budget: usize,
) -> Result<(), String> {
    let cells = rows.saturating_mul(cells_per_row.max(1));
    if cells > budget {
        return Err(format!(
            "{rows} stale row(s) in the claimed scope would mutate {cells} cells, above the \
             {budget}-cell budget for a single Spanner commit. Nothing was deleted — the read \
             and the delete must commit together, so this cannot be split without leaving the \
             destination half-cleaned. Narrow the completeness claim (`complete_for`) so each \
             invocation covers fewer rows"
        ));
    }
    Ok(())
}

/// Upsert/delete requires the configured `key` to be exactly the table's
/// PRIMARY KEY columns (Spanner mutations always key on the PK). Order is
/// irrelevant — set equality — and so is ASCII case, as in GoogleSQL.
fn validate_key_matches_pk(key: &[String], pk: &[String], table: &str) -> Result<(), FaucetError> {
    let key_set: HashSet<String> = key.iter().map(|s| s.to_ascii_lowercase()).collect();
    let pk_set: HashSet<String> = pk.iter().map(|s| s.to_ascii_lowercase()).collect();
    if key_set != pk_set {
        return Err(FaucetError::Config(format!(
            "spanner sink: write key {key:?} must equal table `{table}`'s PRIMARY KEY columns \
             {pk:?} (Spanner mutations always key on the primary key)"
        )));
    }
    Ok(())
}

/// Map a [`faucet_core::SqlBaseType`] to the Spanner DDL keyword used when
/// adding a column during schema evolution. Integers land as `INT64` and
/// floats as `FLOAT64` — Spanner's widest numeric types.
fn spanner_keyword(t: faucet_core::SqlBaseType) -> &'static str {
    use faucet_core::SqlBaseType::*;
    match t {
        Integer => "INT64",
        Double => "FLOAT64",
        Boolean => "BOOL",
        Text => "STRING(MAX)",
        Json => "JSON",
    }
}

/// The column type a declared column (#955) is created as; `None` keeps
/// `STRING(MAX)`. `NUMERIC` is fixed at 38 digits, 9 after the point; a
/// timestamp without a zone has no Spanner counterpart.
fn spanner_declared_type(t: &faucet_core::LogicalType) -> Option<&'static str> {
    use faucet_core::LogicalType as L;
    Some(match *t {
        L::Int64 => "INT64",
        L::Float64 => "FLOAT64",
        L::Bool => "BOOL",
        L::Decimal {
            precision: Some(p),
            scale,
        } if scale.unwrap_or(0) <= 9 && p.saturating_sub(scale.unwrap_or(0)) <= 29 => "NUMERIC",
        L::Date => "DATE",
        L::Timestamp { tz: true } => "TIMESTAMP",
        L::Bytes => "BYTES(MAX)",
        L::Json => "JSON",
        _ => return None,
    })
}

/// Whether `value` fits the column a declared `t` creates (#975): a declared
/// decimal created as `NUMERIC` holds 29 integer and 9 fractional digits; one
/// created as `STRING(MAX)` holds any digits; a `TIMESTAMP` keeps nanoseconds.
fn spanner_fits(t: &faucet_core::LogicalType, value: &Value) -> bool {
    use faucet_core::LogicalType as L;
    match *t {
        L::Decimal { .. } if spanner_declared_type(t) == Some("NUMERIC") => L::Decimal {
            precision: Some(38),
            scale: Some(9),
        }
        .accepts(value),
        L::Decimal { .. } => L::Decimal {
            precision: None,
            scale: None,
        }
        .accepts(value),
        _ => t.accepts(value) && t.fits_fraction(value, 9),
    }
}

/// Render a [`SpannerType`] back to its DDL form, used when re-emitting a
/// column to relax `NOT NULL`. `Other` (STRUCT/PROTO) cannot be re-emitted.
fn spanner_type_ddl(ty: &SpannerType) -> Result<String, String> {
    Ok(match ty {
        SpannerType::Bool => "BOOL".into(),
        SpannerType::Int64 => "INT64".into(),
        SpannerType::Float32 => "FLOAT32".into(),
        SpannerType::Float64 => "FLOAT64".into(),
        SpannerType::Timestamp => "TIMESTAMP".into(),
        SpannerType::Date => "DATE".into(),
        SpannerType::String => "STRING(MAX)".into(),
        SpannerType::Bytes => "BYTES(MAX)".into(),
        SpannerType::Numeric => "NUMERIC".into(),
        SpannerType::Json => "JSON".into(),
        SpannerType::Array(inner) => format!("ARRAY<{}>", spanner_type_ddl(inner)?),
        SpannerType::Other => {
            return Err("cannot re-emit a STRUCT/PROTO column in DDL".into());
        }
    })
}

/// `ALTER TABLE <t> ADD COLUMN IF NOT EXISTS <c> <kw>` — idempotent addition.
/// New columns are always nullable (Spanner requires a default for NOT NULL
/// additions, and drift additions are nullable by construction).
fn build_add_column_sql(table: &str, col: &str, t: faucet_core::SqlBaseType) -> String {
    format!(
        "ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}",
        quote_ident_spanner(table),
        quote_ident_spanner(col),
        spanner_keyword(t)
    )
}

/// `ALTER TABLE <t> ALTER COLUMN <c> <TYPE>` — re-emitting the column at its
/// current type *without* `NOT NULL` relaxes the null constraint (Spanner has
/// no `DROP NOT NULL`). Idempotent.
fn build_alter_column_sql(table: &str, col: &str, type_ddl: &str) -> String {
    format!(
        "ALTER TABLE {} ALTER COLUMN {} {}",
        quote_ident_spanner(table),
        quote_ident_spanner(col),
        type_ddl
    )
}

/// Commit-token watermark table name. Spanner (GoogleSQL) identifiers must
/// start with a letter, so the canonical `_faucet_commit_token` used by the
/// other SQL sinks (`faucet_core::idempotency::COMMIT_TOKEN_TABLE`) is not a
/// valid Spanner table name — this sink drops the leading underscore.
pub(crate) const SPANNER_COMMIT_TOKEN_TABLE: &str = "faucet_commit_token";

/// DDL for the commit-token watermark table (exactly-once). `updated_at` is a
/// commit-timestamp column so replays are debuggable without a clock source.
fn commit_token_ddl() -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {t} ({s} STRING(MAX) NOT NULL, {k} STRING(MAX) NOT NULL, \
         updated_at TIMESTAMP OPTIONS (allow_commit_timestamp=true)) PRIMARY KEY ({s})",
        t = quote_ident_spanner(SPANNER_COMMIT_TOKEN_TABLE),
        s = quote_ident_spanner(faucet_core::idempotency::COMMIT_TOKEN_SCOPE_COL),
        k = quote_ident_spanner(faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL),
    )
}

/// Render cached metadata as the `infer_schema`-shaped object
/// (`{"type":"object","properties":{…}}`) the drift pass diffs against.
fn current_schema_json(meta: &TableMeta) -> Value {
    let mut props = serde_json::Map::new();
    for (name, ty, nullable) in &meta.columns {
        props.insert(name.clone(), accepted_schema(ty, *nullable));
    }
    serde_json::json!({ "type": "object", "properties": props })
}

/// The JSON types the encoder writes into a column of `ty`, as the drift pass
/// should see them: a `STRING` or `JSON` column takes any value (scalars as
/// their text, containers as JSON), `NUMERIC` takes numbers and decimal text.
/// Reporting `STRING` as string-only made every number or boolean field of an
/// auto-created (all-`STRING`) table look incompatible.
fn accepted_schema(ty: &SpannerType, nullable: bool) -> Value {
    let any = ["string", "number", "integer", "boolean", "object", "array"];
    let types: Vec<&str> = match ty {
        SpannerType::String | SpannerType::Json => any.to_vec(),
        SpannerType::Numeric => vec!["string", "number", "integer"],
        _ => return spanner_type_to_json_schema(ty, nullable),
    };
    let mut types: Vec<Value> = types.into_iter().map(Value::from).collect();
    if nullable {
        types.push(Value::from("null"));
    }
    serde_json::json!({ "type": types })
}

fn sink_err(context: &str, e: impl std::fmt::Display) -> FaucetError {
    FaucetError::Sink(format!("spanner {context}: {e}"))
}

/// A sink that writes JSON records to a Cloud Spanner table.
pub struct SpannerSink {
    inner: DriverSink<SpannerDriver>,
}

/// The connector's I/O primitives (RFC 0014).
pub(crate) struct SpannerDriver {
    config: SpannerSinkConfig,
    client: Client,
    /// Cached table metadata; `None` until first use, cleared by
    /// [`evolve_schema`](faucet_core::Sink::evolve_schema).
    meta: tokio::sync::RwLock<Option<Arc<TableMeta>>>,
    /// One-shot commit-token-table creation guard.
    token_table_ready: tokio::sync::OnceCell<()>,
    /// Record fields already warned-about as having no matching column.
    warned_fields: std::sync::Mutex<HashSet<String>>,
    /// The source's declared columns (#955).
    declared: faucet_core::DeclaredSlot,
}

impl SpannerSink {
    /// Create a new Spanner sink. Validates the config and builds the client
    /// (session pool). Table metadata is read lazily on first write.
    pub async fn new(config: SpannerSinkConfig) -> Result<Self, FaucetError> {
        Ok(Self {
            inner: DriverSink::new(SpannerDriver::new(config).await?),
        })
    }
}

#[async_trait]
impl faucet_core::Sink for SpannerSink {
    faucet_core::forward_sink!(inner);
}

impl SpannerDriver {
    async fn new(config: SpannerSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let client = config.connection.connect().await?;
        Ok(Self {
            config,
            client,
            meta: tokio::sync::RwLock::new(None),
            token_table_ready: tokio::sync::OnceCell::new(),
            warned_fields: std::sync::Mutex::new(HashSet::new()),
            declared: faucet_core::DeclaredSlot::new(),
        })
    }

    /// [`read_meta`](Self::read_meta) as one `metadata` call (#880).
    async fn fetch_meta(&self, calls: &CallSlot) -> Result<Option<TableMeta>, FaucetError> {
        calls.call_once("metadata", self.read_meta()).await
    }

    /// Read `(columns, pk)` for the target table from `INFORMATION_SCHEMA`.
    /// Returns `Ok(None)` when the table does not exist.
    async fn read_meta(&self) -> Result<Option<TableMeta>, FaucetError> {
        let mut columns: Vec<(String, SpannerType, bool)> = Vec::new();
        let mut table = self.config.table_name.clone();
        {
            let mut tx = self
                .client
                .single()
                .await
                .map_err(|e| sink_err("metadata read", e))?;
            let mut stmt = Statement::new(
                "SELECT c.COLUMN_NAME AS name, c.SPANNER_TYPE AS spanner_type, \
                 c.IS_NULLABLE AS is_nullable, c.TABLE_NAME AS table_name \
                 FROM INFORMATION_SCHEMA.COLUMNS c \
                 WHERE c.TABLE_SCHEMA = '' AND LOWER(c.TABLE_NAME) = LOWER(@table) \
                 ORDER BY c.ORDINAL_POSITION",
            );
            stmt.add_param("table", &self.config.table_name);
            let mut iter = tx
                .query(stmt)
                .await
                .map_err(|e| sink_err("metadata query", e))?;
            while let Some(row) = iter
                .next()
                .await
                .map_err(|e| sink_err("metadata read", e))?
            {
                let name = row
                    .column_by_name::<String>("name")
                    .map_err(|e| sink_err("metadata decode", e))?;
                let ty = row
                    .column_by_name::<String>("spanner_type")
                    .map_err(|e| sink_err("metadata decode", e))?;
                let nullable = row
                    .column_by_name::<String>("is_nullable")
                    .map_err(|e| sink_err("metadata decode", e))?;
                table = row
                    .column_by_name::<String>("table_name")
                    .map_err(|e| sink_err("metadata decode", e))?;
                columns.push((name, parse_spanner_type(&ty), nullable == "YES"));
            }
        }
        if columns.is_empty() {
            return Ok(None);
        }
        let generated = self.read_generated().await?;

        let mut pk: Vec<String> = Vec::new();
        {
            let mut tx = self
                .client
                .single()
                .await
                .map_err(|e| sink_err("metadata read", e))?;
            let mut stmt = Statement::new(
                "SELECT ic.COLUMN_NAME AS name FROM INFORMATION_SCHEMA.INDEX_COLUMNS ic \
                 WHERE ic.TABLE_SCHEMA = '' AND LOWER(ic.TABLE_NAME) = LOWER(@table) \
                 AND ic.INDEX_NAME = 'PRIMARY_KEY' ORDER BY ic.ORDINAL_POSITION",
            );
            stmt.add_param("table", &self.config.table_name);
            let mut iter = tx
                .query(stmt)
                .await
                .map_err(|e| sink_err("primary-key query", e))?;
            while let Some(row) = iter
                .next()
                .await
                .map_err(|e| sink_err("primary-key read", e))?
            {
                pk.push(
                    row.column_by_name::<String>("name")
                        .map_err(|e| sink_err("primary-key decode", e))?,
                );
            }
        }
        Ok(Some(
            TableMeta::new(table, columns, pk).with_generated(generated),
        ))
    }

    /// Names of the table's `GENERATED ALWAYS` columns. A separate query so a
    /// Spanner build whose `INFORMATION_SCHEMA.COLUMNS` lacks `IS_GENERATED`
    /// (an older emulator) reads as "none generated" instead of failing every
    /// write; any other failure still surfaces.
    async fn read_generated(&self) -> Result<Vec<String>, FaucetError> {
        let mut tx = self
            .client
            .single()
            .await
            .map_err(|e| sink_err("metadata read", e))?;
        let mut stmt = Statement::new(
            "SELECT c.COLUMN_NAME AS name FROM INFORMATION_SCHEMA.COLUMNS c \
             WHERE c.TABLE_SCHEMA = '' AND LOWER(c.TABLE_NAME) = LOWER(@table) \
             AND c.IS_GENERATED = 'ALWAYS'",
        );
        stmt.add_param("table", &self.config.table_name);
        let mut iter = match tx.query(stmt).await {
            Ok(iter) => iter,
            Err(e) if lacks_is_generated(&e.to_string()) => return Ok(Vec::new()),
            Err(e) => return Err(sink_err("generated-column query", e)),
        };
        let mut out = Vec::new();
        loop {
            match iter.next().await {
                Ok(Some(row)) => out.push(
                    row.column_by_name::<String>("name")
                        .map_err(|e| sink_err("generated-column decode", e))?,
                ),
                Ok(None) => break,
                Err(e) if out.is_empty() && lacks_is_generated(&e.to_string()) => {
                    return Ok(Vec::new());
                }
                Err(e) => return Err(sink_err("generated-column read", e)),
            }
        }
        Ok(out)
    }

    /// Cached metadata, fetched on first use. Errors when the table is absent
    /// — every caller here is a write path that requires it.
    async fn require_meta(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<Arc<TableMeta>, FaucetError> {
        if let Some(meta) = self.meta.read().await.as_ref() {
            return Ok(Arc::clone(meta));
        }
        let mut slot = self.meta.write().await;
        // Another writer may have raced us here.
        if let Some(meta) = slot.as_ref() {
            return Ok(Arc::clone(meta));
        }
        let fetched = match self.fetch_meta(calls).await? {
            Some(m) => m,
            None => {
                self.create_target(calls, records).await?;
                self.fetch_meta(calls).await?.ok_or_else(|| {
                    FaucetError::Sink(format!(
                        "spanner table `{}` does not exist in {} even after CREATE TABLE",
                        self.config.table_name,
                        self.config.connection.database_path()
                    ))
                })?
            }
        };
        let arc = Arc::new(fetched);
        *slot = Some(Arc::clone(&arc));
        Ok(arc)
    }

    /// The write spec with `key` spelled as the table declares its columns,
    /// matching records already renamed by [`canonical_record`].
    fn keyed_spec(&self, meta: &TableMeta) -> faucet_core::WriteSpec {
        let mut spec = self.config.write.clone();
        spec.key = meta.canonical_key(&spec.key);
        if let Some(marker) = spec.delete_marker.as_mut()
            && let Some((c, _, _)) = meta.column(&marker.field)
        {
            marker.field = c.clone();
        }
        spec
    }

    /// Plan the whole page into mutations (mode-aware). Returns the planned
    /// mutations and the written-row count, or the first failure.
    fn plan_page(
        &self,
        records: &[Value],
        meta: &TableMeta,
        append_op: WriteOp,
    ) -> Result<(Vec<Planned>, usize), FaucetError> {
        let table = &meta.table;
        let mut warned = self
            .warned_fields
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if matches!(self.config.write.write_mode, faucet_core::WriteMode::Append) {
            let mut planned = Vec::with_capacity(records.len());
            for (idx, record) in records.iter().enumerate() {
                let p = build_row_mutation(table, record, meta, append_op, &mut warned).map_err(
                    |msg| FaucetError::Sink(format!("spanner append: row {idx}: {msg}")),
                )?;
                planned.push(p);
            }
            let count = planned.len();
            return Ok((planned, count));
        }

        validate_key_matches_pk(&self.config.write.key, &meta.pk, table)?;
        let records = canonical_page(records, meta, |idx, _, msg| {
            Err(FaucetError::Sink(format!(
                "spanner {}: row {idx}: {msg}",
                self.config.write.write_mode.as_str()
            )))
        })?;
        let spec = self.keyed_spec(meta);
        if let Some((idx, msg)) = faucet_core::key_failures(&records, &spec).first() {
            return Err(FaucetError::Sink(format!(
                "spanner {}: row {idx}: {msg}",
                self.config.write.write_mode.as_str()
            )));
        }
        // Mutations of one commit apply in list order, so the list follows the
        // page's ordered runs (R59/R60).
        let plans = faucet_core::write_mode::plan_writes_runs_with(
            &records,
            &spec,
            faucet_core::write_mode::text_fold_exact,
        );
        let mut planned = Vec::with_capacity(records.len());
        for plan in &plans {
            for record in &plan.upserts {
                let p =
                    build_row_mutation(table, record, meta, WriteOp::InsertOrUpdate, &mut warned)
                        .map_err(|msg| FaucetError::Sink(format!("spanner upsert: {msg}")))?;
                planned.push(p);
            }
            for key_tuple in &plan.deletes {
                let p = build_delete_mutation(table, key_tuple, meta)
                    .map_err(|msg| FaucetError::Sink(format!("spanner delete: {msg}")))?;
                planned.push(p);
            }
        }
        let count = planned.len();
        Ok((planned, count))
    }

    /// Create the target table from the first page (#580).
    ///
    /// Spanner requires a primary key on every table and faucet has no basis
    /// to invent one, so this needs `key:` — which `write_mode: upsert`/
    /// `delete` already require and which Spanner requires to equal the PK.
    /// Without it, a made-up key column would be worse than a clear error:
    /// it becomes the table's physical layout and cannot be changed later.
    async fn create_target(&self, calls: &CallSlot, records: &[Value]) -> Result<(), FaucetError> {
        if !self.config.create_table {
            return Err(faucet_core::missing_target_error(
                "spanner sink",
                &self.config.table_name,
            ));
        }
        let key = &self.config.write.key;
        if key.is_empty() {
            return Err(FaucetError::Sink(format!(
                "spanner sink: table `{}` does not exist and cannot be auto-created without \
                 `key:` — Spanner requires a primary key on every table, and inventing one \
                 would bake a wrong physical layout in permanently. Set `key:` to the \
                 intended primary-key column(s), or create the table yourself and set \
                 `create_table: false`.",
                self.config.table_name
            )));
        }
        let declared = self.declared.get();
        let Some(columns) =
            faucet_core::plan_columns_declared_with(records, declared.as_ref(), &spanner_fits)
        else {
            return Err(FaucetError::Sink(format!(
                "spanner sink: table `{}` does not exist and the first page carried no \
                 inferable columns to create it from",
                self.config.table_name
            )));
        };
        for k in key {
            if !columns.iter().any(|c| &c.name == k) {
                return Err(FaucetError::Sink(format!(
                    "spanner sink: key column `{k}` is not present in the first page, so the \
                     auto-created table would have a primary key no record can fill"
                )));
            }
        }
        // Key columns must be NOT NULL — Spanner rejects a null in a primary
        // key, so a nullable key column would fail every write.
        let cols: Vec<String> = columns
            .iter()
            .map(|c| {
                let null = if key.iter().any(|k| k == &c.name) {
                    " NOT NULL"
                } else {
                    ""
                };
                let ty = c
                    .declared
                    .as_ref()
                    .and_then(spanner_declared_type)
                    .unwrap_or("STRING(MAX)");
                format!("{} {ty}{null}", quote_ident_spanner(&c.name))
            })
            .collect();
        let pk: Vec<String> = key.iter().map(|k| quote_ident_spanner(k)).collect();
        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS {} ({}) PRIMARY KEY ({})",
            quote_ident_spanner(&self.config.table_name),
            cols.join(", "),
            pk.join(", ")
        );
        self.run_ddl(calls, vec![ddl]).await
    }
    /// Run DDL statements through the admin API, bounded by
    /// `ddl_timeout_secs`.
    async fn run_ddl(&self, calls: &CallSlot, statements: Vec<String>) -> Result<(), FaucetError> {
        calls.call_once("ddl", self.submit_ddl(statements)).await
    }

    async fn submit_ddl(&self, statements: Vec<String>) -> Result<(), FaucetError> {
        let admin = self.config.connection.connect_admin().await?;
        let mut op = admin
            .database()
            .update_database_ddl(
                UpdateDatabaseDdlRequest {
                    database: self.config.connection.database_path(),
                    statements,
                    ..Default::default()
                },
                None,
            )
            .await
            .map_err(|e| sink_err("DDL submit", e))?;
        let timeout = Duration::from_secs(self.config.ddl_timeout_secs);
        match tokio::time::timeout(timeout, op.wait(None)).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(sink_err("DDL operation", e)),
            Err(_) => Err(FaucetError::Sink(format!(
                "spanner DDL operation did not complete within {}s (ddl_timeout_secs)",
                self.config.ddl_timeout_secs
            ))),
        }
    }

    /// Ensure the commit-token watermark table exists (once per sink).
    async fn ensure_token_table(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.token_table_ready
            .get_or_try_init(|| async { self.run_ddl(calls, vec![commit_token_ddl()]).await })
            .await?;
        Ok(())
    }

    /// Delete rows in `scope` whose key was not written by this run (#478).
    ///
    /// Spanner mutations address the primary key, so "delete everything in the
    /// scope except these keys" cannot be expressed as a mutation alone: the
    /// scope's live keys have to be read first. Both halves run inside **one
    /// read-write transaction** — Spanner locks the rows the transaction read,
    /// so no concurrent writer can change them between the decision and the
    /// delete, and the whole delete set commits or none of it does. A partial
    /// delete would remove rows the run actually wrote.
    ///
    /// An empty `seen` set is meaningful, not a no-op — it means the source
    /// reported the scope as empty, so every live row in it is stale. That is
    /// the case this feature exists for.
    async fn cleanup_scope_impl(
        &self,
        calls: &CallSlot,
        scope: &std::collections::BTreeMap<String, Value>,
        seen: &faucet_core::SeenKeys,
    ) -> Result<u64, FaucetError> {
        let table = &self.config.table_name;
        let key = &self.config.write.key;
        if key.is_empty() {
            return Err(FaucetError::Sink(
                "spanner cleanup requires a non-empty `key`".to_string(),
            ));
        }
        let meta = self.require_meta(calls, &[]).await?;
        // The delete is by primary key, so the same PK-equality rule the
        // upsert/delete write path enforces applies here.
        validate_key_matches_pk(key, &meta.pk, table)?;

        // Build the scope SELECT and its parameters up front, so a config error
        // (unknown column, non-comparable type, mistyped value) fails before a
        // transaction is ever opened.
        let mut preds: Vec<(String, String)> = Vec::with_capacity(scope.len());
        let mut params: Vec<(String, String)> = Vec::with_capacity(scope.len());
        for (idx, (col, value)) in scope.iter().enumerate() {
            let ty = meta.type_of(col).ok_or_else(|| {
                FaucetError::Sink(format!(
                    "spanner cleanup: column `{col}` does not exist on table `{table}` — the \
                     completeness claim and `key` are in destination column terms"
                ))
            })?;
            let name = format!("scope_{idx}");
            let expr = scope_cast_expr(&name, ty).map_err(|e| {
                FaucetError::Sink(format!("spanner cleanup: scope column `{col}`: {e}"))
            })?;
            let text = scope_param_text(value, ty).map_err(|e| {
                FaucetError::Sink(format!("spanner cleanup: scope column `{col}`: {e}"))
            })?;
            preds.push((col.clone(), expr));
            params.push((name, text));
        }
        let sql = build_scope_select_sql(table, &meta.pk, &preds);

        // Fingerprint what this run wrote, encoded through the destination
        // column types so it compares like-for-like with what Spanner returns.
        let mut seen_fingerprints = HashSet::with_capacity(seen.len());
        for key_tuple in seen.keys() {
            let vals = encode_key_in_pk_order(key_tuple, &meta)
                .map_err(|e| FaucetError::Sink(format!("spanner cleanup: {e}")))?;
            seen_fingerprints.insert(tuple_fingerprint(&canonical_tuple(vals, &meta)));
        }

        let plan = Arc::new(CleanupPlan {
            table: table.clone(),
            sql,
            params,
            meta: Arc::clone(&meta),
            seen: seen_fingerprints,
        });
        let (_, outcome) = calls
            .call_once("commit", async {
                Ok(self
                    .client
                    .read_write_transaction(move |tx| {
                        let plan = Arc::clone(&plan);
                        // The nested `Result` is deliberate: a *logical* failure (an
                        // undecodable key, a delete set over the cell budget) comes back
                        // as `Ok(Err(msg))` with **nothing buffered**, so the transaction
                        // commits no mutations and the message survives intact. The outer
                        // `Err` stays reserved for the client's own transport/ABORTED
                        // handling, whose retry semantics must not be disturbed.
                        Box::pin(async move {
                            Ok::<Result<u64, String>, gcloud_spanner::client::Error>(
                                run_cleanup_txn(tx, &plan).await,
                            )
                        })
                    })
                    .await)
            })
            .await?
            .map_err(|e| sink_err("cleanup", e))?;
        let deleted = outcome.map_err(|e| FaucetError::Sink(format!("spanner cleanup: {e}")))?;

        tracing::info!(
            table = %table,
            deleted,
            written_keys = seen.len(),
            "Spanner scoped cleanup complete"
        );
        Ok(deleted)
    }
}

/// Everything [`run_cleanup_txn`] needs, shared across transaction attempts.
///
/// The retry closure is `Fn` and must hold no state between attempts, so this
/// is immutable and every attempt rebuilds its statement and mutations from it.
struct CleanupPlan {
    table: String,
    sql: String,
    params: Vec<(String, String)>,
    meta: Arc<TableMeta>,
    /// Fingerprints of the key tuples this run wrote.
    seen: HashSet<String>,
}

/// One attempt at the read-then-delete cleanup transaction.
///
/// Returns the number of rows buffered for deletion. `Err` carries a logical
/// failure with **no mutation buffered**, so the transaction commits nothing.
async fn run_cleanup_txn(
    tx: &mut gcloud_spanner::transaction_rw::ReadWriteTransaction,
    plan: &CleanupPlan,
) -> Result<u64, String> {
    let mut stmt = Statement::new(plan.sql.clone());
    for (name, text) in &plan.params {
        stmt.add_param(name, text);
    }

    // Read every live primary key in the scope. Scoped in its own block so the
    // row iterator's borrow of `tx` ends before the mutations are buffered.
    let mut live: Vec<Vec<Kind>> = Vec::new();
    {
        let mut iter = tx
            .query(stmt)
            .await
            .map_err(|e| format!("scope read failed: {e}"))?;
        while let Some(row) = iter
            .next()
            .await
            .map_err(|e| format!("scope read failed: {e}"))?
        {
            let mut vals = Vec::with_capacity(plan.meta.pk.len());
            for (idx, pk_col) in plan.meta.pk.iter().enumerate() {
                let decoded = row
                    .column::<SpannerJson>(idx)
                    .map_err(|e| format!("key column `{pk_col}`: {e}"))?
                    .0;
                let ty = plan
                    .meta
                    .type_of(pk_col)
                    .ok_or_else(|| format!("PK column `{pk_col}` not found in table metadata"))?;
                // Re-encode so a live key and a written key are compared in the
                // one canonical form (see `encode_key_in_pk_order`).
                vals.push(
                    encode_to_kind(&decoded, ty)
                        .map_err(|e| format!("key column `{pk_col}`: {e}"))?,
                );
            }
            live.push(canonical_tuple(vals, &plan.meta));
        }
    }

    let stale = stale_key_rows(live, &plan.seen);
    if stale.is_empty() {
        return Ok(0);
    }
    check_cleanup_cell_budget(stale.len(), plan.meta.pk.len(), CELL_BUDGET)?;

    let deleted = stale.len() as u64;
    let mutations: Vec<Mutation> = stale
        .into_iter()
        .map(|vals| delete_mutation_from_kinds(&plan.table, vals).mutation)
        .collect();
    tx.buffer_write(mutations);
    Ok(deleted)
}

#[async_trait]
impl SinkDriver for SpannerDriver {
    fn capabilities(&self, derived: faucet_core::Capabilities) -> faucet_core::Capabilities {
        derived
            .to_builder()
            .declared_types(self.config.create_table)
            .build()
    }

    fn set_declared_columns(&self, columns: faucet_core::DeclaredColumns) {
        self.declared.set(columns);
    }

    /// A run that wrote nothing creates the declared table (#955).
    async fn complete_run(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        if !self.config.create_table
            || self.config.write.key.is_empty()
            || self.meta.read().await.is_some()
            || self.declared.for_empty_run().is_none()
        {
            return Ok(());
        }
        self.require_meta(calls, &[]).await.map(|_| ())
    }

    /// Every read, commit and DDL operation runs through the call context,
    /// once (#880).
    fn call_context(&self) -> faucet_core::CallContext {
        faucet_core::CallContext::new()
            .without_timeout()
            .without_retry()
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(SpannerSinkConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "spanner"
    }

    fn write_modes(&self) -> &'static [faucet_core::WriteMode] {
        &[
            faucet_core::WriteMode::Append,
            faucet_core::WriteMode::Upsert,
            faucet_core::WriteMode::Delete,
        ]
    }

    fn dedups_by_key(&self) -> bool {
        self.config.write.dedups_by_key()
    }

    fn dataset_uri(&self) -> String {
        format!(
            "spanner://{}/{}/{}/{}",
            self.config.connection.project_id,
            self.config.connection.instance,
            self.config.connection.database,
            self.config.table_name
        )
    }

    /// Preflight probes (`faucet doctor`): `auth` runs `SELECT 1`; `schema`
    /// verifies the target table exists and — for upsert/delete — that the
    /// configured `key` equals the table's PRIMARY KEY. Non-mutating.
    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};

        let started = std::time::Instant::now();
        let select_one = async {
            let ping = async {
                let mut tx = self.client.single().await.map_err(|e| e.to_string())?;
                let mut iter = tx
                    .query(Statement::new("SELECT 1"))
                    .await
                    .map_err(|e| e.to_string())?;
                iter.next().await.map_err(|e| e.to_string())?;
                Ok::<(), String>(())
            };
            match calls.call_once("query", async { Ok(ping.await) }).await {
                Ok(r) => r,
                Err(e) => Err(e.to_string()),
            }
        };
        let auth = match tokio::time::timeout(ctx.timeout, select_one).await {
            Ok(Ok(())) => Probe::pass("auth", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                e,
                "check project/instance/database and credentials",
            ),
            Err(_) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                "timed out",
                "check project/instance/database and credentials",
            ),
        };

        let started = std::time::Instant::now();
        let schema = match tokio::time::timeout(ctx.timeout, self.fetch_meta(calls)).await {
            Ok(Ok(Some(meta))) => {
                if matches!(self.config.write.write_mode, faucet_core::WriteMode::Append) {
                    Probe::pass("schema", started.elapsed())
                } else {
                    match validate_key_matches_pk(
                        &self.config.write.key,
                        &meta.pk,
                        &self.config.table_name,
                    ) {
                        Ok(()) => Probe::pass("schema", started.elapsed()),
                        Err(e) => Probe::fail_hint(
                            "schema",
                            started.elapsed(),
                            e.to_string(),
                            "set `key` to exactly the table's PRIMARY KEY columns",
                        ),
                    }
                }
            }
            Ok(Ok(None)) if self.config.create_table && !self.config.write.key.is_empty() => {
                Probe::skip(
                    "schema",
                    format!(
                        "table `{}` does not exist yet; it will be created on first write",
                        self.config.table_name
                    ),
                )
            }
            Ok(Ok(None)) if self.config.create_table => Probe::fail_hint(
                "schema",
                started.elapsed(),
                format!(
                    "table `{}` does not exist, and `create_table` cannot create it without `key:`",
                    self.config.table_name
                ),
                "set `key:` to the PRIMARY KEY columns the table should have, or create the table",
            ),
            Ok(Ok(None)) => Probe::fail_hint(
                "schema",
                started.elapsed(),
                format!("table `{}` does not exist", self.config.table_name),
                "create the table, or set `create_table: true`",
            ),
            Ok(Err(e)) => Probe::fail("schema", started.elapsed(), e.to_string()),
            Err(_) => Probe::fail("schema", started.elapsed(), "timed out"),
        };

        Ok(CheckReport {
            probes: vec![auth, schema],
        })
    }

    async fn write(
        &self,
        calls: &CallSlot,
        records: &[Value],
        policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        match policy {
            RowPolicy::PerRow => Ok(PageWrite::from_outcomes(
                self.write_rows(calls, records).await?,
            )),
            _ => {
                let n = self.write_records(calls, records).await?;
                Ok(PageWrite::reported(if self.dedups_by_key() {
                    faucet_core::WriteReport::keyed(records.len(), n)
                } else {
                    faucet_core::WriteReport::accepted(n)
                }))
            }
        }
    }

    async fn flush(&self, _calls: &CallSlot) -> Result<(), FaucetError> {
        // Every commit is already durable; nothing is buffered client-side.
        Ok(())
    }

    fn commit_tokens(&self) -> Option<&dyn CommitTokenDriver> {
        Some(self)
    }

    fn cleanup(&self) -> Option<&dyn CleanupDriver> {
        Some(self)
    }

    fn schema(&self) -> Option<&dyn SchemaDriver> {
        Some(self)
    }
}

#[async_trait]
impl CommitTokenDriver for SpannerDriver {
    /// Read the last committed watermark token for `scope` from the
    /// `faucet_commit_token` table. `Ok(None)` when the table (or row) does
    /// not exist yet.
    async fn last_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        calls
            .call_once("query", self.read_committed_token(&self.token_key(scope)))
            .await
    }

    /// The destination qualifies the watermark row key (R321).
    fn token_qualifier(&self) -> Option<String> {
        Some(SinkDriver::dataset_uri(self))
    }

    async fn legacy_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        calls
            .call_once("query", self.read_committed_token(scope))
            .await
    }

    /// Advance-only: a read-write transaction reads the qualified row and
    /// writes the legacy token only when none is stored or it is lower.
    async fn adopt_token(
        &self,
        calls: &CallSlot,
        scope: &str,
        legacy_token: &str,
    ) -> Result<(), FaucetError> {
        self.ensure_token_table(calls).await?;
        let key = self.token_key(scope);
        let token = legacy_token.to_string();
        let read_sql = format!(
            "SELECT {tok} FROM {table} WHERE {scope_col} = @scope",
            tok = faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL,
            table = SPANNER_COMMIT_TOKEN_TABLE,
            scope_col = faucet_core::idempotency::COMMIT_TOKEN_SCOPE_COL,
        );
        calls
            .call_once("adopt", async {
                self.client
                    .read_write_transaction(move |tx| {
                        let read_sql = read_sql.clone();
                        let key = key.clone();
                        let token = token.clone();
                        Box::pin(async move {
                            let mut stmt = Statement::new(read_sql);
                            stmt.add_param("scope", &key);
                            let stored: Option<String> = {
                                let mut iter = tx.query(stmt).await?;
                                match iter.next().await? {
                                    Some(row) => Some(row.column::<String>(0)?),
                                    None => None,
                                }
                            };
                            if stored.as_deref().is_none_or(|s| s < token.as_str()) {
                                tx.buffer_write(vec![insert_or_update(
                                    SPANNER_COMMIT_TOKEN_TABLE,
                                    &[
                                        faucet_core::idempotency::COMMIT_TOKEN_SCOPE_COL,
                                        faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL,
                                        "updated_at",
                                    ],
                                    &[&key, &token, &CommitTimestamp::new()],
                                )]);
                            }
                            Ok::<(), gcloud_spanner::client::Error>(())
                        })
                    })
                    .await
                    .map(|_| ())
                    .map_err(|e| sink_err("adopt legacy token", e))
            })
            .await
    }

    async fn write_with_token(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        let n = self.write_idempotent(calls, records, scope, token).await?;
        Ok(if self.dedups_by_key() {
            faucet_core::WriteReport::keyed(records.len(), n)
        } else {
            faucet_core::WriteReport::accepted(n)
        })
    }
}

#[async_trait]
impl SchemaDriver for SpannerDriver {
    /// Read the live destination schema from `INFORMATION_SCHEMA` as an
    /// `infer_schema`-shaped object, or `None` when the table does not exist
    /// yet (issue #194). Always fetches fresh — the drift pass caches on its
    /// side and refreshes after `evolve`.
    async fn current_schema(&self, calls: &CallSlot) -> Result<Option<Value>, FaucetError> {
        Ok(self
            .fetch_meta(calls)
            .await?
            .map(|m| current_schema_json(&m)))
    }

    fn evolvable(&self) -> bool {
        true
    }

    fn column_matching(&self) -> faucet_core::ColumnMatching {
        faucet_core::ColumnMatching::CaseInsensitive
    }

    /// Apply additive schema evolution: new columns via `ADD COLUMN IF NOT
    /// EXISTS`; nullability relaxations by re-emitting the column at its
    /// current type without `NOT NULL`. Spanner cannot change a column's base
    /// type (e.g. INT64→FLOAT64), so a base-type widening is a typed error —
    /// set `allow_type_widening: false` so the drift policy classifies it
    /// `incompatible` and routes it via `on_incompatible` instead.
    async fn evolve(
        &self,
        calls: &CallSlot,
        evolution: &faucet_core::SchemaEvolution,
    ) -> Result<(), FaucetError> {
        let table = &self.config.table_name;
        let mut statements: Vec<String> = Vec::new();

        let existing = if evolution.additions.is_empty() {
            Vec::new()
        } else {
            self.fetch_meta(calls)
                .await?
                .map(|m| m.names())
                .unwrap_or_default()
        };
        for c in &evolution.additions {
            if let Some(column) = faucet_core::column_for_field(
                &c.name,
                &existing,
                faucet_core::ColumnMatching::CaseInsensitive,
            ) {
                tracing::debug!(
                    field = %c.name,
                    column,
                    "spanner evolve: the field already names a column; no ADD COLUMN"
                );
                continue;
            }
            let t =
                faucet_core::json_schema_base_type(&c.to).unwrap_or(faucet_core::SqlBaseType::Text);
            statements.push(build_add_column_sql(table, &c.name, t));
        }

        // Widenings: Spanner can only "widen" nullability. A widening whose
        // base type actually changes is unsupported.
        let meta = if evolution.widenings.is_empty() && evolution.relax_nullability.is_empty() {
            None
        } else {
            Some(self.require_meta(calls, &[]).await?)
        };
        for c in &evolution.widenings {
            let from_base = c.from.as_ref().and_then(faucet_core::json_schema_base_type);
            let to_base = faucet_core::json_schema_base_type(&c.to);
            if from_base != to_base {
                return Err(FaucetError::Sink(format!(
                    "spanner cannot widen column `{}`'s base type ({:?} -> {:?}): Spanner does \
                     not support changing a column's type; set `allow_type_widening: false` so \
                     the drift policy treats this as incompatible",
                    c.name, from_base, to_base
                )));
            }
            let meta = meta.as_ref().expect("meta fetched when widenings present");
            let ty = meta.type_of(&c.name).ok_or_else(|| {
                FaucetError::Sink(format!(
                    "spanner widen: column `{}` not found in table `{table}`",
                    c.name
                ))
            })?;
            let ddl = spanner_type_ddl(ty).map_err(|e| {
                FaucetError::Sink(format!("spanner widen column `{}`: {e}", c.name))
            })?;
            statements.push(build_alter_column_sql(table, &c.name, &ddl));
        }
        for col in &evolution.relax_nullability {
            let meta = meta
                .as_ref()
                .expect("meta fetched when relaxations present");
            let ty = meta.type_of(col).ok_or_else(|| {
                FaucetError::Sink(format!(
                    "spanner relax: column `{col}` not found in table `{table}`"
                ))
            })?;
            let ddl = spanner_type_ddl(ty)
                .map_err(|e| FaucetError::Sink(format!("spanner relax column `{col}`: {e}")))?;
            statements.push(build_alter_column_sql(table, col, &ddl));
        }

        if !statements.is_empty() {
            self.run_ddl(calls, statements).await?;
            // The table changed shape — drop the cached metadata.
            *self.meta.write().await = None;
        }
        Ok(())
    }
}

#[async_trait]
impl CleanupDriver for SpannerDriver {
    async fn delete_absent(
        &self,
        calls: &CallSlot,
        scope: &std::collections::BTreeMap<String, Value>,
        seen: &faucet_core::SeenKeys,
    ) -> Result<u64, FaucetError> {
        self.cleanup_scope_impl(calls, scope, seen).await
    }
}

impl SpannerDriver {
    /// Write records as batched mutations, one atomic commit per chunk
    /// (`batch_size` rows and ≤60,000 cells per commit). Append mode uses
    /// `InsertOrUpdate`, so replaying a page whose earlier chunk already
    /// committed (or that committed before a crash) converges instead of
    /// failing every retry on `ALREADY_EXISTS`; upsert/delete are planned via
    /// [`faucet_core::plan_writes`].
    async fn write_records(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<usize, FaucetError> {
        if records.is_empty() {
            return Ok(0);
        }
        let meta = self.require_meta(calls, records).await?;
        let (planned, count) = self.plan_page(records, &meta, WriteOp::InsertOrUpdate)?;
        for chunk in chunk_by_cells(planned, self.config.batch_size, CELL_BUDGET) {
            self.client
                .apply(chunk)
                .within(calls, "commit")
                .await?
                .map_err(|e| sink_err("commit", e))?;
        }
        tracing::info!(
            table = %self.config.table_name,
            rows = count,
            "Spanner write complete"
        );
        Ok(count)
    }

    /// Write a batch and report per-row outcomes: a row whose key cannot be
    /// extracted or whose values cannot be encoded fails on its own (and is
    /// DLQ-routed); the rest are committed.
    async fn write_rows(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        let mut outcomes: Vec<faucet_core::RowOutcome> = records.iter().map(|_| Ok(())).collect();
        if records.is_empty() {
            return Ok(outcomes);
        }
        let meta = self.require_meta(calls, records).await?;
        let table = &meta.table;
        let mode = self.config.write.write_mode.as_str();
        let mut ambiguous: Vec<(usize, String)> = Vec::new();
        let canonical = canonical_page(records, &meta, |idx, r, msg| {
            Ok(r.is_object().then(|| {
                ambiguous.push((idx, msg));
                Value::Null
            }))
        })?;
        let records: &[Value] = &canonical;
        let spec = self.keyed_spec(&meta);
        let mut planned: Vec<Planned> = Vec::with_capacity(records.len());
        // The input rows each planned mutation stands for, in `planned` order
        // (a keyed page coalesces rows sharing a key into one mutation).
        let mut covers: Vec<Vec<usize>> = Vec::with_capacity(records.len());
        if matches!(self.config.write.write_mode, faucet_core::WriteMode::Append) {
            let mut warned = self
                .warned_fields
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for (idx, record) in records.iter().enumerate() {
                match build_row_mutation(table, record, &meta, WriteOp::InsertOrUpdate, &mut warned)
                {
                    Ok(p) => {
                        planned.push(p);
                        covers.push(vec![idx]);
                    }
                    Err(msg) => {
                        outcomes[idx] = Err(FaucetError::Sink(format!("spanner append: {msg}")));
                    }
                }
            }
        } else {
            validate_key_matches_pk(&self.config.write.key, &meta.pk, table)?;
            let plan_failed = faucet_core::key_failures(records, &spec);
            let plans = faucet_core::write_mode::plan_writes_runs_with(
                records,
                &spec,
                faucet_core::write_mode::text_fold_exact,
            );
            // Each record's key text, computed once and reused below.
            let record_keys: Vec<Option<String>> = records
                .iter()
                .map(|record| {
                    faucet_core::write_mode::record_key(record, &spec.key)
                        .map(|k| faucet_core::key_to_doc_id(&k, ""))
                })
                .collect();
            let mut rows_by_key: std::collections::HashMap<&str, Vec<usize>> =
                std::collections::HashMap::new();
            for (idx, key) in record_keys.iter().enumerate() {
                if let Some(key) = key {
                    rows_by_key.entry(key.as_str()).or_default().push(idx);
                }
            }
            let mut failed_keys: std::collections::HashMap<String, String> =
                std::collections::HashMap::new();
            {
                let mut warned = self
                    .warned_fields
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for plan in &plans {
                    for record in &plan.upserts {
                        let key = faucet_core::write_mode::record_key(record, &spec.key)
                            .map(|k| faucet_core::key_to_doc_id(&k, ""));
                        match build_row_mutation(
                            table,
                            record,
                            &meta,
                            WriteOp::InsertOrUpdate,
                            &mut warned,
                        ) {
                            Ok(p) => {
                                planned.push(p);
                                covers.push(
                                    key.as_deref()
                                        .and_then(|k| rows_by_key.get(k))
                                        .cloned()
                                        .unwrap_or_default(),
                                );
                            }
                            Err(msg) => {
                                if let Some(key) = key {
                                    failed_keys.insert(key, msg);
                                }
                            }
                        }
                    }
                    for key_tuple in &plan.deletes {
                        match build_delete_mutation(table, key_tuple, &meta) {
                            Ok(p) => {
                                planned.push(p);
                                covers.push(
                                    rows_by_key
                                        .get(faucet_core::key_to_doc_id(key_tuple, "").as_str())
                                        .cloned()
                                        .unwrap_or_default(),
                                );
                            }
                            Err(msg) => {
                                failed_keys.insert(faucet_core::key_to_doc_id(key_tuple, ""), msg);
                            }
                        }
                    }
                }
            }
            if !failed_keys.is_empty() {
                for (idx, key) in record_keys.iter().enumerate() {
                    let msg = key.as_ref().and_then(|k| failed_keys.get(k));
                    if let Some(msg) = msg {
                        outcomes[idx] = Err(FaucetError::Sink(format!("spanner {mode}: {msg}")));
                    }
                }
            }
            for (idx, msg) in &plan_failed {
                outcomes[*idx] = Err(FaucetError::Sink(format!("spanner {mode}: {msg}")));
            }
        }
        for (idx, msg) in ambiguous {
            outcomes[idx] = Err(FaucetError::Sink(format!("spanner {mode}: {msg}")));
        }
        let chunks = chunk_by_cells(planned, self.config.batch_size, CELL_BUDGET);
        let lens: Vec<usize> = chunks.iter().map(Vec::len).collect();
        let mut chunk_rows = split_covers(covers, &lens).into_iter();
        let mut committed = false;
        let mut cut: Option<(FaucetError, Vec<usize>)> = None;
        for chunk in chunks {
            let rows = chunk_rows.next().unwrap_or_default();
            if cut.is_some() {
                // Not sent: an earlier chunk already failed.
                if let Some((_, later)) = cut.as_mut() {
                    later.extend(rows);
                }
                continue;
            }
            let sent = match self.client.apply(chunk).within(calls, "commit").await {
                Ok(r) => r.map_err(|e| sink_err("commit", e)),
                Err(e) => Err(e),
            };
            match sent {
                Ok(_) => committed = true,
                Err(e) => cut = Some((e, rows)),
            }
        }
        if let Some((cause, rows)) = cut {
            if !committed {
                // Nothing landed: the page fails as a whole, as before.
                return Err(cause);
            }
            // Earlier chunks committed and keep their outcomes; the cut chunk
            // and every later one fail (outcome unknown or not sent).
            fail_cut_rows(&mut outcomes, rows, &cause);
        }
        Ok(outcomes)
    }

    /// Commit the page's mutations **and** the `(scope, token)` watermark in
    /// one read-write transaction — on crash either both land or neither
    /// does. The whole page is a single commit here (no re-chunking), so it
    /// is bounded by Spanner's ~80,000-cell commit limit: size the source's
    /// `batch_size` down for very wide tables.
    async fn write_idempotent(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<usize, FaucetError> {
        calls
            .call_once(
                "commit",
                self.commit_idempotent(calls, records, scope, token),
            )
            .await
    }
}

/// What a watermark-checked commit attempt decided.
enum Verdict {
    /// The page and its token were buffered and committed.
    Written,
    /// This exact page was committed by an earlier attempt: nothing buffered.
    AlreadyCommitted,
    /// Another writer's token at or past this page's sequence: nothing buffered.
    Ahead,
}

impl SpannerDriver {
    /// The watermark row key for `scope` on this destination (R321).
    fn token_key(&self, scope: &str) -> String {
        faucet_core::idempotency::token_store_scope(scope, Some(&SinkDriver::dataset_uri(self)))
    }

    /// Read the last committed watermark token stored under the row key `scope`.
    async fn read_committed_token(&self, scope: &str) -> Result<Option<String>, FaucetError> {
        let mut tx = self
            .client
            .single()
            .await
            .map_err(|e| sink_err("token read", e))?;
        let scope_key = scope.to_string();
        match tx
            .read_row(
                SPANNER_COMMIT_TOKEN_TABLE,
                &[faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL],
                Key::new(&scope_key),
            )
            .await
        {
            Ok(Some(row)) => Ok(Some(
                row.column_by_name::<String>(faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL)
                    .map_err(|e| sink_err("token decode", e))?,
            )),
            Ok(None) => Ok(None),
            // First exactly-once run: the watermark table hasn't been created
            // yet — that's "no token", not an error.
            // The typed status is authoritative. A message-based fallback here
            // would fire only for statuses that are NOT NotFound —
            // PermissionDenied / Unavailable / DeadlineExceeded whose text
            // happens to mention the table — and reporting those as "no token
            // committed" re-writes already-committed pages, i.e. silent
            // duplicate delivery under the one mode that promises otherwise.
            Err(status) if status.code() == gcloud_gax::grpc::Code::NotFound => Ok(None),
            Err(status) => Err(sink_err("token read", status)),
        }
    }

    /// The transaction behind [`write_batch_idempotent`](faucet_core::Sink::write_batch_idempotent).
    async fn commit_idempotent(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<usize, FaucetError> {
        self.ensure_token_table(calls).await?;
        let meta = self.require_meta(calls, records).await?;
        // Plan before the transaction so planning failures abort cleanly. The
        // page commits atomically with its token and a committed page is never
        // replayed, so append keeps `Insert` and a real duplicate key fails.
        let (planned, count) = self.plan_page(records, &meta, WriteOp::Insert)?;
        check_exactly_once_fits(&planned)?;

        let mut mutations: Vec<Mutation> = planned.into_iter().map(|p| p.mutation).collect();
        let scope_owned = self.token_key(scope);
        // The token may carry a `#<bookmark>` suffix — stored verbatim,
        // never parsed.
        let token_owned = token.to_string();
        mutations.push(insert_or_update(
            SPANNER_COMMIT_TOKEN_TABLE,
            &[
                faucet_core::idempotency::COMMIT_TOKEN_SCOPE_COL,
                faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL,
                "updated_at",
            ],
            &[&scope_owned, &token_owned, &CommitTimestamp::new()],
        ));

        // The closure retries on ABORTED and must not keep state between
        // attempts: it clones the pre-built mutation set per attempt. Each
        // attempt first reads the scope's stored watermark inside the
        // transaction (the shared lock makes a concurrent same-scope writer
        // abort and retry into the verdict below), so a delayed lower sequence
        // can never commit after a newer one and move the watermark backward.
        let mutations = Arc::new(mutations);
        let read_sql = format!(
            "SELECT {tok} FROM {table} WHERE {scope_col} = @scope",
            tok = faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL,
            table = SPANNER_COMMIT_TOKEN_TABLE,
            scope_col = faucet_core::idempotency::COMMIT_TOKEN_SCOPE_COL,
        );
        let (_, verdict) = self
            .client
            .read_write_transaction(move |tx| {
                let mutations = Arc::clone(&mutations);
                let read_sql = read_sql.clone();
                let scope = scope_owned.clone();
                let token = token_owned.clone();
                Box::pin(async move {
                    let mut stmt = Statement::new(read_sql);
                    stmt.add_param("scope", &scope);
                    let stored: Option<String> = {
                        let mut iter = tx.query(stmt).await?;
                        match iter.next().await? {
                            Some(row) => Some(row.column::<String>(0)?),
                            None => None,
                        }
                    };
                    // The nested `Result` follows `run_cleanup_txn`: a logical
                    // verdict returns with nothing buffered, so the transaction
                    // commits no mutations and ABORTED retry is undisturbed.
                    match faucet_core::check_watermark(stored.as_deref(), &token) {
                        faucet_core::WatermarkCheck::Behind => {
                            tx.buffer_write(mutations.as_ref().clone());
                            Ok::<Verdict, gcloud_spanner::client::Error>(Verdict::Written)
                        }
                        faucet_core::WatermarkCheck::Committed => Ok(Verdict::AlreadyCommitted),
                        // `Ahead`, and any verdict added later: fail closed.
                        _ => Ok(Verdict::Ahead),
                    }
                })
            })
            .await
            .map_err(|e| sink_err("idempotent commit", e))?;
        match verdict {
            Verdict::Written | Verdict::AlreadyCommitted => {}
            Verdict::Ahead => {
                return Err(faucet_core::watermark_ahead_error(scope, token));
            }
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn chunk_rows_follow_the_mutations_and_a_cut_fails_it_and_every_later_chunk() {
        // Mutations cover rows [0], [1,2] (a coalesced key), [3], [4]; chunks of
        // 2, 1 and 1 mutations.
        let covers = vec![vec![0], vec![1, 2], vec![3], vec![4]];
        let chunks = split_covers(covers, &[2, 1, 1]);
        assert_eq!(chunks, vec![vec![0, 1, 2], vec![3], vec![4]]);

        // Chunk 1 committed; chunk 2 was cut; chunk 3 was never sent. Row 5
        // had already failed for its own reason and keeps it.
        let mut outcomes: Vec<faucet_core::RowOutcome> = (0..6).map(|_| Ok(())).collect();
        outcomes[5] = Err(FaucetError::Sink("bad key".into()));
        let cause = FaucetError::Sink("commit failed".into());
        let mut later = chunks[1].clone();
        later.extend(chunks[2].clone());
        later.push(5);
        fail_cut_rows(&mut outcomes, later, &cause);
        for committed in [0, 1, 2] {
            assert!(outcomes[committed].is_ok(), "row {committed} committed");
        }
        for failed in [3, 4] {
            assert!(outcomes[failed].is_err(), "row {failed} was cut or unsent");
        }
        assert!(
            matches!(&outcomes[5], Err(FaucetError::Sink(m)) if m == "bad key"),
            "an earlier failure is kept"
        );
    }
    use super::*;
    use faucet_core::{WriteMode, WriteSpec};
    use gcloud_googleapis::spanner::v1::mutation::Operation;
    use gcloud_spanner::mutation::insert;
    use serde_json::json;

    fn meta() -> TableMeta {
        TableMeta::new(
            "t".into(),
            vec![
                ("id".into(), SpannerType::Int64, false),
                ("name".into(), SpannerType::String, true),
                ("score".into(), SpannerType::Float64, true),
                ("meta".into(), SpannerType::Json, true),
            ],
            vec!["id".into()],
        )
    }

    fn composite_meta() -> TableMeta {
        TableMeta::new(
            "t".into(),
            vec![
                ("tenant".into(), SpannerType::String, false),
                ("id".into(), SpannerType::Int64, false),
                ("v".into(), SpannerType::String, true),
            ],
            vec!["tenant".into(), "id".into()],
        )
    }

    fn write_columns(m: &Mutation) -> Vec<String> {
        match m.operation.as_ref().expect("operation") {
            Operation::Insert(w) | Operation::InsertOrUpdate(w) => w.columns.clone(),
            other => panic!("expected write mutation, got {other:?}"),
        }
    }

    #[test]
    fn row_mutation_intersects_columns_and_encodes() {
        let mut warned = HashSet::new();
        let p = build_row_mutation(
            "t",
            &json!({"id": 1, "name": "a", "unknown": true}),
            &meta(),
            WriteOp::Insert,
            &mut warned,
        )
        .unwrap();
        assert_eq!(p.cells, 2);
        assert_eq!(write_columns(&p.mutation), vec!["id", "name"]);
        // Unknown field warned exactly once.
        assert!(warned.contains("unknown"));
        // A second record with the same unknown field doesn't re-insert.
        let before = warned.len();
        build_row_mutation(
            "t",
            &json!({"id": 2, "unknown": false}),
            &meta(),
            WriteOp::Insert,
            &mut warned,
        )
        .unwrap();
        assert_eq!(warned.len(), before);
    }

    fn mixed_case_meta() -> TableMeta {
        TableMeta::new(
            "Users".into(),
            vec![
                ("UserId".into(), SpannerType::Int64, false),
                ("Email".into(), SpannerType::String, true),
            ],
            vec!["UserId".into()],
        )
    }

    fn written_columns(p: &Planned) -> Vec<String> {
        match &p.mutation.operation {
            Some(Operation::Insert(w) | Operation::InsertOrUpdate(w)) => w.columns.clone(),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn fields_match_columns_ignoring_case_and_an_exact_spelling_wins() {
        let mut warned = HashSet::new();
        let m = mixed_case_meta();
        let p = build_row_mutation(
            "Users",
            &json!({"userid": 1, "email": "a@x"}),
            &m,
            WriteOp::Insert,
            &mut warned,
        )
        .unwrap();
        assert_eq!(written_columns(&p), vec!["UserId", "Email"]);
        assert!(warned.is_empty(), "no field was dropped: {warned:?}");
        let exact = canonical_record(&json!({"UserId": 1, "userid": 2}), &m.names()).unwrap();
        assert_eq!(exact, json!({"UserId": 1}));
        assert!(m.has_column("userid") && m.type_of("EMAIL").is_some());
        assert_eq!(
            m.canonical_key(&["userid".into()]),
            vec!["UserId".to_string()]
        );
    }

    #[test]
    fn the_indexed_rename_matches_a_scan_of_every_column() {
        let wide = TableMeta::new(
            "Wide".into(),
            vec![
                ("UserId".into(), SpannerType::Int64, false),
                ("Email".into(), SpannerType::String, true),
                ("Ab".into(), SpannerType::String, true),
                ("AB".into(), SpannerType::String, true),
            ],
            vec!["UserId".into()],
        );
        let records = [
            json!({"UserId": 1, "Email": "a"}),
            json!({"userid": 1, "EMAIL": "a", "extra": true}),
            json!({"UserId": 1, "userid": 2}),
            json!({"userid": 1, "USERID": 2}),
            json!({"email": "a", "eMail": "b", "userid": 1, "USERID": 2}),
            json!({"Ab": "x", "aB": "y"}),
            json!({"ab": "x", "aB": "y"}),
            json!({"AB": "x", "Ab": "y", "ab": "z"}),
            json!({"unrelated": 1}),
            json!({}),
            json!([1, 2]),
            json!("text"),
        ];
        for m in [mixed_case_meta(), wide, meta()] {
            for record in &records {
                let expected = canonical_record(record, &m.names());
                let got = canonical_object(record, &m).map(|o| Value::Object(o.into_owned()));
                assert_eq!(got, expected, "{record} into {}", m.table);
            }
        }
    }

    #[test]
    fn a_page_is_copied_only_when_a_record_is_renamed() {
        let m = mixed_case_meta();
        let settled = [json!({"UserId": 1}), json!({"UserId": 2, "Email": "b"})];
        let page = canonical_page(&settled, &m, |_, _, msg| Err(FaucetError::Sink(msg))).unwrap();
        assert!(matches!(page, Cow::Borrowed(_)));

        let mixed = [
            json!({"UserId": 1}),
            json!({"userid": 2}),
            json!("text"),
            json!({"userid": 3, "USERID": 4}),
            json!({"UserId": 5}),
        ];
        let mut refused = Vec::new();
        let page = canonical_page(&mixed, &m, |idx, record, msg| {
            Ok(record.is_object().then(|| {
                refused.push((idx, msg));
                Value::Null
            }))
        })
        .unwrap();
        assert_eq!(
            page.as_ref(),
            [
                json!({"UserId": 1}),
                json!({"UserId": 2}),
                json!("text"),
                Value::Null,
                json!({"UserId": 5}),
            ]
        );
        assert_eq!(refused.len(), 1);
        assert_eq!(refused[0].0, 3);
        assert!(refused[0].1.contains("both name column `UserId`"));

        let err = canonical_page(&mixed, &m, |idx, _, msg| {
            Err(FaucetError::Sink(format!("row {idx}: {msg}")))
        })
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Sink error: row 2: record is not a JSON object"
        );
    }

    #[test]
    fn two_fields_folding_onto_one_column_fail_the_row() {
        let mut warned = HashSet::new();
        let err = build_row_mutation(
            "Users",
            &json!({"UserId": 1, "email": "a", "EMAIL": "b"}),
            &mixed_case_meta(),
            WriteOp::Insert,
            &mut warned,
        )
        .unwrap_err();
        assert!(err.contains("both name column `Email`"), "{err}");
    }

    #[test]
    fn key_and_pk_compare_ignoring_case() {
        assert!(validate_key_matches_pk(&["userid".into()], &["UserId".into()], "t").is_ok());
        let kt = faucet_core::KeyTuple(vec![("userid".into(), json!(7))]);
        assert!(build_delete_mutation("Users", &kt, &mixed_case_meta()).is_ok());
    }

    #[test]
    fn row_mutation_rejects_non_objects_and_no_matches() {
        let mut warned = HashSet::new();
        assert!(
            build_row_mutation("t", &json!([1]), &meta(), WriteOp::Insert, &mut warned)
                .unwrap_err()
                .contains("not a JSON object")
        );
        assert!(
            build_row_mutation(
                "t",
                &json!({"nope": 1}),
                &meta(),
                WriteOp::Insert,
                &mut warned
            )
            .unwrap_err()
            .contains("no fields matching")
        );
    }

    #[test]
    fn row_mutation_surfaces_encode_errors_with_column_name() {
        let mut warned = HashSet::new();
        let err = build_row_mutation(
            "t",
            &json!({"id": "not-an-int-at-all"}),
            &meta(),
            WriteOp::Insert,
            &mut warned,
        )
        .unwrap_err();
        assert!(err.contains("column `id`"), "err: {err}");
    }

    #[test]
    fn upsert_op_builds_insert_or_update() {
        let mut warned = HashSet::new();
        let p = build_row_mutation(
            "t",
            &json!({"id": 1}),
            &meta(),
            WriteOp::InsertOrUpdate,
            &mut warned,
        )
        .unwrap();
        assert!(matches!(
            p.mutation.operation,
            Some(Operation::InsertOrUpdate(_))
        ));
    }

    #[test]
    fn delete_mutation_reorders_keys_into_pk_order() {
        // WriteSpec key order differs from PK order.
        let kt = faucet_core::KeyTuple(vec![
            ("id".into(), json!(7)),
            ("tenant".into(), json!("acme")),
        ]);
        let p = build_delete_mutation("t", &kt, &composite_meta()).unwrap();
        assert_eq!(p.cells, 2);
        let Some(Operation::Delete(d)) = &p.mutation.operation else {
            panic!("expected delete");
        };
        let keys = &d.key_set.as_ref().expect("key set").keys;
        assert_eq!(keys.len(), 1);
        // PK order is (tenant, id) — first value must be the tenant string.
        let vals = &keys[0].values;
        assert_eq!(
            vals[0].kind,
            Some(prost_types::value::Kind::StringValue("acme".into()))
        );
        assert_eq!(
            vals[1].kind,
            Some(prost_types::value::Kind::StringValue("7".into()))
        );
    }

    #[test]
    fn delete_mutation_errors_on_missing_pk_column() {
        let kt = faucet_core::KeyTuple(vec![("id".into(), json!(7))]);
        let err = build_delete_mutation("t", &kt, &composite_meta()).unwrap_err();
        assert!(err.contains("missing PK column `tenant`"));
    }

    fn planned(cells: usize) -> Planned {
        Planned {
            mutation: insert("t", &["a"], &[&"x".to_string()]),
            cells,
            bytes: 0,
        }
    }

    #[test]
    fn chunking_respects_cell_budget() {
        let chunks = chunk_by_cells(vec![planned(40), planned(40), planned(40)], 0, 100);
        assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), vec![2, 1]);
    }

    #[test]
    fn chunking_respects_row_cap() {
        let chunks = chunk_by_cells((0..5).map(|_| planned(1)).collect(), 2, 1000);
        assert_eq!(
            chunks.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
    }

    #[test]
    fn chunking_lets_an_oversized_row_ship_alone() {
        let chunks = chunk_by_cells(vec![planned(500), planned(1)], 0, 100);
        assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), vec![1, 1]);
    }

    #[test]
    fn chunking_zero_batch_size_is_cell_bounded_only() {
        let chunks = chunk_by_cells((0..100).map(|_| planned(1)).collect(), 0, 1000);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].len(), 100);
    }

    #[test]
    fn chunking_empty_input_is_empty() {
        assert!(chunk_by_cells(vec![], 10, 100).is_empty());
    }

    #[test]
    fn key_pk_validation_is_order_insensitive_set_equality() {
        let key = vec!["id".to_string(), "tenant".to_string()];
        let pk = vec!["tenant".to_string(), "id".to_string()];
        assert!(validate_key_matches_pk(&key, &pk, "t").is_ok());
        let err = validate_key_matches_pk(&["id".to_string()], &pk, "t").unwrap_err();
        assert!(err.to_string().contains("PRIMARY KEY"));
        assert!(matches!(err, FaucetError::Config(_)));
    }

    #[test]
    fn add_column_ddl() {
        assert_eq!(
            build_add_column_sql("t", "email", faucet_core::SqlBaseType::Text),
            "ALTER TABLE `t` ADD COLUMN IF NOT EXISTS `email` STRING(MAX)"
        );
        assert_eq!(
            build_add_column_sql("t", "n", faucet_core::SqlBaseType::Integer),
            "ALTER TABLE `t` ADD COLUMN IF NOT EXISTS `n` INT64"
        );
        assert_eq!(
            build_add_column_sql("t", "j", faucet_core::SqlBaseType::Json),
            "ALTER TABLE `t` ADD COLUMN IF NOT EXISTS `j` JSON"
        );
    }

    #[test]
    fn alter_column_ddl_reemits_type_without_not_null() {
        assert_eq!(
            build_alter_column_sql("t", "name", "STRING(MAX)"),
            "ALTER TABLE `t` ALTER COLUMN `name` STRING(MAX)"
        );
    }

    #[test]
    fn declared_columns_map_to_spanner_types() {
        use faucet_core::LogicalType as L;
        let dec = |p, sc| L::Decimal {
            precision: Some(p),
            scale: Some(sc),
        };
        assert_eq!(spanner_declared_type(&dec(12, 2)), Some("NUMERIC"));
        assert_eq!(spanner_declared_type(&dec(40, 2)), None);
        assert_eq!(
            spanner_declared_type(&L::Decimal {
                precision: None,
                scale: None
            }),
            None
        );
        assert_eq!(
            spanner_declared_type(&L::Timestamp { tz: true }),
            Some("TIMESTAMP")
        );
        assert_eq!(spanner_declared_type(&L::Timestamp { tz: false }), None);
        assert_eq!(spanner_declared_type(&L::Date), Some("DATE"));
        assert_eq!(spanner_declared_type(&L::Uuid), None);
        assert_eq!(spanner_declared_type(&L::Bytes), Some("BYTES(MAX)"));
        assert_eq!(spanner_declared_type(&L::Int64), Some("INT64"));
    }

    #[test]
    fn a_timestamp_beyond_nanoseconds_keeps_the_inferred_type() {
        use faucet_core::LogicalType as L;
        let ts = L::Timestamp { tz: true };
        assert!(spanner_fits(&ts, &json!("2024-01-01T00:00:00.123456789Z")));
        assert!(!spanner_fits(
            &ts,
            &json!("2024-01-01T00:00:00.1234567891Z")
        ));
    }

    #[test]
    fn spanner_type_ddl_round_trips() {
        assert_eq!(spanner_type_ddl(&SpannerType::Int64).unwrap(), "INT64");
        assert_eq!(
            spanner_type_ddl(&SpannerType::Array(Box::new(SpannerType::Float64))).unwrap(),
            "ARRAY<FLOAT64>"
        );
        assert_eq!(spanner_type_ddl(&SpannerType::Bytes).unwrap(), "BYTES(MAX)");
        assert!(spanner_type_ddl(&SpannerType::Other).is_err());
    }

    #[test]
    fn commit_token_ddl_shape() {
        let ddl = commit_token_ddl();
        assert!(ddl.contains("CREATE TABLE IF NOT EXISTS `faucet_commit_token`"));
        assert!(ddl.contains("`scope` STRING(MAX) NOT NULL"));
        assert!(ddl.contains("`token` STRING(MAX) NOT NULL"));
        assert!(ddl.contains("allow_commit_timestamp=true"));
        assert!(ddl.ends_with("PRIMARY KEY (`scope`)"));
    }

    #[test]
    fn accepted_schema_lets_string_and_json_columns_take_any_value() {
        let any = json!({"type": ["string", "number", "integer", "boolean", "object", "array"]});
        assert_eq!(accepted_schema(&SpannerType::String, false), any);
        assert_eq!(
            accepted_schema(&SpannerType::Json, true),
            json!({"type": ["string", "number", "integer", "boolean", "object", "array", "null"]})
        );
        assert_eq!(
            accepted_schema(&SpannerType::Numeric, false),
            json!({"type": ["string", "number", "integer"]})
        );
        assert_eq!(
            accepted_schema(&SpannerType::Int64, true),
            json!({"type": ["integer", "null"]})
        );
    }

    #[test]
    fn current_schema_json_shape() {
        let schema = current_schema_json(&meta());
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["properties"]["id"]["type"], "integer");
        assert_eq!(
            schema["properties"]["name"]["type"],
            json!([
                "string", "number", "integer", "boolean", "object", "array", "null"
            ])
        );
        assert_eq!(
            schema["properties"]["score"]["type"],
            json!(["number", "null"])
        );
    }

    #[test]
    fn table_meta_lookups() {
        let m = meta();
        assert!(m.has_column("id"));
        assert!(!m.has_column("missing"));
        assert_eq!(m.type_of("score"), Some(&SpannerType::Float64));
        assert_eq!(m.type_of("missing"), None);
    }

    /// Offline plan_page coverage through a sink built without a server —
    /// exercised via the pure helpers instead (plan_page requires a client).
    #[test]
    fn write_spec_key_reorder_composite_delete_encodes_types() {
        let kt = faucet_core::KeyTuple(vec![
            ("tenant".into(), json!("t1")),
            ("id".into(), json!(9_007_199_254_740_993_i64)),
        ]);
        let p = build_delete_mutation("t", &kt, &composite_meta()).unwrap();
        let Some(Operation::Delete(d)) = &p.mutation.operation else {
            panic!("expected delete");
        };
        let vals = &d.key_set.as_ref().unwrap().keys[0].values;
        // INT64 keys travel string-encoded, losslessly.
        assert_eq!(
            vals[1].kind,
            Some(prost_types::value::Kind::StringValue(
                "9007199254740993".into()
            ))
        );
    }

    // --- scoped cleanup (issue #478) ---

    #[test]
    fn scope_cast_expr_per_column_type() {
        let e = |ty| scope_cast_expr("scope_0", &ty).unwrap();
        // STRING is already the bound parameter's type — no cast.
        assert_eq!(e(SpannerType::String), "@scope_0");
        assert_eq!(e(SpannerType::Int64), "CAST(@scope_0 AS INT64)");
        assert_eq!(e(SpannerType::Bool), "CAST(@scope_0 AS BOOL)");
        assert_eq!(e(SpannerType::Float64), "CAST(@scope_0 AS FLOAT64)");
        assert_eq!(e(SpannerType::Float32), "CAST(@scope_0 AS FLOAT32)");
        assert_eq!(e(SpannerType::Timestamp), "CAST(@scope_0 AS TIMESTAMP)");
        assert_eq!(e(SpannerType::Date), "CAST(@scope_0 AS DATE)");
        assert_eq!(e(SpannerType::Numeric), "CAST(@scope_0 AS NUMERIC)");
        // BYTES travel base64-encoded, so decode rather than reinterpret.
        assert_eq!(e(SpannerType::Bytes), "FROM_BASE64(@scope_0)");
    }

    #[test]
    fn scope_cast_expr_refuses_types_without_equality() {
        for ty in [
            SpannerType::Json,
            SpannerType::Array(Box::new(SpannerType::Int64)),
            SpannerType::Other,
        ] {
            let err = scope_cast_expr("p", &ty).unwrap_err();
            assert!(err.contains("does not support equality"), "{err}");
        }
    }

    #[test]
    fn scope_param_text_renders_scalars_and_validates_against_the_column() {
        assert_eq!(
            scope_param_text(&json!(42), &SpannerType::Int64).unwrap(),
            "42"
        );
        assert_eq!(
            scope_param_text(&json!("eu"), &SpannerType::String).unwrap(),
            "eu"
        );
        assert_eq!(
            scope_param_text(&json!(true), &SpannerType::Bool).unwrap(),
            "true"
        );
        assert_eq!(
            scope_param_text(&json!(1.5), &SpannerType::Float64).unwrap(),
            "1.5"
        );
        // Type mismatches surface here, not at the server.
        assert!(scope_param_text(&json!(1.5), &SpannerType::Int64).is_err());
        // Backstop for a null the core policy already refuses: `col = NULL` is
        // never true, which would silently make the cleanup a no-op.
        let err = scope_param_text(&Value::Null, &SpannerType::Int64).unwrap_err();
        assert!(err.contains("null"), "{err}");
    }

    #[test]
    fn scope_select_sql_quotes_and_ands() {
        let sql = build_scope_select_sql(
            "orders",
            &["id".into()],
            &[("contact_id".into(), "CAST(@scope_0 AS INT64)".into())],
        );
        assert_eq!(
            sql,
            "SELECT `id` FROM `orders` WHERE `contact_id` = CAST(@scope_0 AS INT64)"
        );

        let sql = build_scope_select_sql(
            "orders",
            &["tenant".into(), "id".into()],
            &[
                ("region".into(), "@scope_0".into()),
                ("kind".into(), "@scope_1".into()),
            ],
        );
        assert_eq!(
            sql,
            "SELECT `tenant`, `id` FROM `orders` WHERE `region` = @scope_0 AND `kind` = @scope_1"
        );
    }

    #[test]
    fn scope_select_sql_without_a_scope_reads_the_whole_table() {
        assert_eq!(
            build_scope_select_sql("orders", &["id".into()], &[]),
            "SELECT `id` FROM `orders`"
        );
    }

    #[test]
    fn key_fingerprints_do_not_alias_across_composite_boundaries() {
        let s = |v: &str| Kind::StringValue(v.into());
        assert_ne!(
            tuple_fingerprint(&[s("ab"), s("c")]),
            tuple_fingerprint(&[s("a"), s("bc")]),
            "a length-prefixed fingerprint must keep these distinct"
        );
        // Different kinds carrying the same text are distinct too.
        assert_ne!(
            kind_fingerprint(&s("true")),
            kind_fingerprint(&Kind::BoolValue(true))
        );
        // …and equal values fingerprint equally.
        assert_eq!(kind_fingerprint(&s("x")), kind_fingerprint(&s("x")));
    }

    #[test]
    fn written_and_live_keys_compare_after_encoding() {
        // The source may hand a stringified integer while Spanner returns a JSON
        // number for the same INT64 key; encoding both through the destination
        // column type is what makes them compare equal.
        let written = encode_key_in_pk_order(
            &faucet_core::KeyTuple(vec![("id".into(), json!("7"))]),
            &meta(),
        )
        .unwrap();
        let live = vec![encode_to_kind(&json!(7), &SpannerType::Int64).unwrap()];
        assert_eq!(tuple_fingerprint(&written), tuple_fingerprint(&live));
    }

    #[test]
    fn stale_rows_are_the_live_keys_this_run_did_not_write() {
        let k = |n: &str| vec![Kind::StringValue(n.into())];
        let live = vec![k("1"), k("2"), k("3")];
        let seen: HashSet<String> = [k("1"), k("3")]
            .iter()
            .map(|v| tuple_fingerprint(v))
            .collect();
        assert_eq!(stale_key_rows(live, &seen), vec![k("2")]);
    }

    #[test]
    fn written_keys_match_their_canonical_live_form() {
        let meta = TableMeta::new(
            "t".into(),
            vec![
                ("id".into(), SpannerType::Int64, false),
                ("at".into(), SpannerType::Timestamp, false),
                ("amt".into(), SpannerType::Numeric, false),
            ],
            vec!["id".into(), "at".into(), "amt".into(), "gone".into()],
        );
        let s = |v: &str| Kind::StringValue(v.into());
        let written = canonical_tuple(
            vec![s("007"), s("2024-01-01T00:00:00+00:00"), s("1.50"), s("x")],
            &meta,
        );
        let live = canonical_tuple(
            vec![s("7"), s("2024-01-01T00:00:00Z"), s("1.5"), s("x")],
            &meta,
        );
        assert_eq!(tuple_fingerprint(&written), tuple_fingerprint(&live));
        let seen: HashSet<String> = [tuple_fingerprint(&written)].into_iter().collect();
        assert!(
            stale_key_rows(vec![live], &seen).is_empty(),
            "nothing the run wrote is stale"
        );
    }

    #[test]
    fn an_empty_seen_set_makes_every_live_row_stale() {
        // The motivating case: the source reported the scope empty, so all of
        // it must go. This must never be treated as "nothing to do".
        let live = vec![
            vec![Kind::StringValue("1".into())],
            vec![Kind::StringValue("2".into())],
        ];
        let stale = stale_key_rows(live.clone(), &HashSet::new());
        assert_eq!(stale, live);
    }

    #[test]
    fn cleanup_cell_budget_refuses_rather_than_half_cleaning() {
        assert!(check_cleanup_cell_budget(10, 2, 100).is_ok());
        assert!(check_cleanup_cell_budget(50, 2, 100).is_ok());
        let err = check_cleanup_cell_budget(51, 2, 100).unwrap_err();
        assert!(err.contains("102 cells"), "{err}");
        assert!(err.contains("Nothing was deleted"), "{err}");
        assert!(err.contains("complete_for"), "{err}");
        // A zero-width PK still counts one cell per row rather than dividing by
        // zero or reporting a free delete.
        assert!(check_cleanup_cell_budget(101, 0, 100).is_err());
    }

    #[test]
    fn cleanup_deletes_address_the_primary_key_in_pk_order() {
        let stale = vec![vec![
            Kind::StringValue("acme".into()),
            Kind::StringValue("7".into()),
        ]];
        let p = delete_mutation_from_kinds("t", stale.into_iter().next().unwrap());
        assert_eq!(p.cells, 2);
        let Some(Operation::Delete(d)) = &p.mutation.operation else {
            panic!("expected delete");
        };
        let vals = &d.key_set.as_ref().expect("key set").keys[0].values;
        assert_eq!(
            vals[0].kind,
            Some(prost_types::value::Kind::StringValue("acme".into()))
        );
        assert_eq!(
            vals[1].kind,
            Some(prost_types::value::Kind::StringValue("7".into()))
        );
    }

    #[test]
    fn plan_writes_integration_with_write_spec() {
        // Sanity: plan_writes + our builders compose (dedup by key, delete marker).
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            delete_marker: Some(faucet_core::DeleteMarker {
                field: "__op".into(),
                values: vec!["d".into()],
            }),
            rollback: None,
        };
        let page = vec![
            json!({"id": 1, "name": "a"}),
            json!({"id": 1, "name": "b"}),
            json!({"id": 2, "__op": "d"}),
            json!({"name": "no-key"}),
        ];
        let plan = faucet_core::plan_writes(&page, &spec);
        assert_eq!(plan.upserts.len(), 1); // last-write-wins dedup
        assert_eq!(plan.deletes.len(), 1);
        assert_eq!(plan.failed.len(), 1);
        let mut warned = HashSet::new();
        for u in &plan.upserts {
            build_row_mutation("t", u, &meta(), WriteOp::InsertOrUpdate, &mut warned).unwrap();
        }
        for d in &plan.deletes {
            build_delete_mutation("t", d, &meta()).unwrap();
        }
    }

    #[test]
    fn a_chunk_closes_at_the_byte_budget_and_a_huge_row_ships_alone() {
        let big = |bytes: usize| Planned {
            mutation: insert("t", &["a"], &[&"x".to_string()]),
            cells: 1,
            bytes,
        };
        let chunks = chunk_planned(vec![big(40), big(40), big(40)], 0, 1_000, 100);
        assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), [2, 1]);
        let chunks = chunk_planned(vec![big(10), big(500), big(10)], 0, 1_000, 100);
        assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), [1, 1, 1]);
        // the default wrapper still honours rows and cells
        let chunks = chunk_by_cells(vec![big(1), big(1), big(1)], 2, 1_000);
        assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), [2, 1]);
    }

    #[test]
    fn exactly_once_refuses_only_a_page_that_cannot_fit_one_commit() {
        let p = |cells: usize, bytes: usize| Planned {
            mutation: insert("t", &["a"], &[&"x".to_string()]),
            cells,
            bytes,
        };
        assert!(check_exactly_once_fits(&[p(79_000, 1024)]).is_ok());
        assert!(check_exactly_once_fits(&[p(10, COMMIT_BYTE_LIMIT)]).is_ok());
        let e = check_exactly_once_fits(&[p(80_001, 0)]).unwrap_err();
        assert!(
            matches!(e, FaucetError::Config(ref m) if m.contains("batch_size")),
            "{e}"
        );
        let e = check_exactly_once_fits(&[p(10, COMMIT_BYTE_LIMIT + 1)]).unwrap_err();
        assert!(matches!(e, FaucetError::Config(_)), "{e}");
    }

    #[test]
    fn kind_bytes_estimates_by_content() {
        assert_eq!(kind_bytes(&Kind::StringValue("abcd".into())), 4);
        assert_eq!(kind_bytes(&Kind::BoolValue(true)), 8);
        let list = Kind::ListValue(prost_types::ListValue {
            values: vec![
                prost_types::Value {
                    kind: Some(Kind::StringValue("abcdefghijkl".into())),
                },
                prost_types::Value {
                    kind: Some(Kind::NumberValue(1.0)),
                },
            ],
        });
        assert_eq!(kind_bytes(&list), 20);
    }

    #[test]
    fn generated_columns_are_never_written_and_warned_once() {
        let meta = TableMeta::new(
            "t".into(),
            vec![
                ("id".into(), SpannerType::Int64, false),
                ("total".into(), SpannerType::Int64, true),
            ],
            vec!["id".into()],
        )
        .with_generated(["TOTAL".to_string()]);
        assert!(meta.is_generated("total") && !meta.is_generated("id"));
        let mut warned = HashSet::new();
        let p = build_row_mutation(
            "t",
            &json!({"id": 1, "total": 5}),
            &meta,
            WriteOp::InsertOrUpdate,
            &mut warned,
        )
        .unwrap();
        assert_eq!(p.cells, 1);
        assert!(warned.contains("total"));
        // only generated columns present -> the existing "no fields" error
        let err = build_row_mutation(
            "t",
            &json!({"total": 5}),
            &meta,
            WriteOp::Insert,
            &mut warned,
        )
        .unwrap_err();
        assert!(err.contains("no fields matching"), "{err}");
    }

    #[test]
    fn hand_built_mutations_equal_the_library_built_ones() {
        let cols = ["a", "b", "c"];
        let kinds = vec![
            Kind::StringValue("1".into()),
            Kind::NullValue(0),
            Kind::BoolValue(true),
        ];
        let vals: Vec<EncodedKind> = kinds.iter().cloned().map(EncodedKind).collect();
        let refs: Vec<&dyn ToKind> = vals.iter().map(|v| v as &dyn ToKind).collect();
        assert_eq!(
            write_mutation(WriteOp::Insert, "t", &cols, kinds.clone()),
            insert("t", &cols, &refs)
        );
        assert_eq!(
            write_mutation(WriteOp::InsertOrUpdate, "t", &cols, kinds),
            insert_or_update("t", &cols, &refs)
        );
    }

    #[test]
    fn a_missing_is_generated_column_reads_as_none_generated() {
        assert!(lacks_is_generated("Column not found: c.IS_GENERATED"));
        assert!(!lacks_is_generated("deadline exceeded"));
    }
}
