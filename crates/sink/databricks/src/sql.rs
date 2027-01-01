//! Pure SQL generation for the Databricks sink — no I/O.
//!
//! Every value crosses the wire as a **string cell** (or SQL `NULL`) and is
//! cast to the destination column's declared type on the server, whether the
//! rows arrive inline (`FROM VALUES`) or from a staged all-string Parquet file
//! (`read_files` / `COPY INTO`). One rule for both paths means the insert path
//! and the staged path can never disagree about how a value lands.

use std::ops::Range;

use faucet_common_sql::SqlDialect;
use faucet_common_sql::dialects::Databricks;

use faucet_core::drift::{SchemaEvolution, SqlBaseType, adds_null, base_widened};
use faucet_core::idempotency::{
    COMMIT_TOKEN_SCOPE_COL, COMMIT_TOKEN_TABLE, COMMIT_TOKEN_TOKEN_COL,
};
use faucet_core::{FaucetError, PlannedColumn, json_schema_base_type};
use serde_json::{Map, Value, json};

/// Exactly-once append: the pipeline scope a row was written under.
pub const EO_SCOPE_COL: &str = "_faucet_scope";
/// Exactly-once append: the page sequence a row was written under.
pub const EO_SEQ_COL: &str = "_faucet_seq";
/// Merge source column carrying `'u'` (upsert) or `'d'` (delete).
pub const OP_COL: &str = "__faucet_op";

const UPDATED_AT_COL: &str = "updated_at";

/// A column of the destination table, as `information_schema.columns` reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableColumn {
    /// Column name.
    pub name: String,
    /// `full_data_type`, e.g. `bigint`, `decimal(10,2)`, `struct<a:int>`.
    pub full_type: String,
    /// Whether the column accepts NULL.
    pub nullable: bool,
    /// The column's `DEFAULT` expression (`column_default`), if any.
    pub default: Option<String>,
    /// `GENERATED ALWAYS` (an identity or a generated column): the table
    /// computes it and refuses an explicit value.
    pub generated_always: bool,
}

impl TableColumn {
    pub fn new(name: impl Into<String>, full_type: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            full_type: full_type.into(),
            nullable: true,
            default: None,
            generated_always: false,
        }
    }

    fn is_eo(&self) -> bool {
        self.name.eq_ignore_ascii_case(EO_SCOPE_COL) || self.name.eq_ignore_ascii_case(EO_SEQ_COL)
    }
}

/// `catalog.schema.table`, quoted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRef {
    pub catalog: Option<String>,
    pub schema: String,
    pub table: String,
}

impl TableRef {
    pub fn new(catalog: Option<&str>, schema: &str, table: &str) -> Self {
        Self {
            catalog: catalog.map(str::to_owned),
            schema: schema.to_owned(),
            table: table.to_owned(),
        }
    }

    /// Another table in the same schema.
    pub fn sibling(&self, table: &str) -> Self {
        Self {
            table: table.to_owned(),
            ..self.clone()
        }
    }

    /// The quoted, qualified name.
    pub fn sql(&self) -> String {
        match &self.catalog {
            Some(c) => format!(
                "{}.{}.{}",
                quote_ident(c),
                quote_ident(&self.schema),
                quote_ident(&self.table)
            ),
            None => format!("{}.{}", quote_ident(&self.schema), quote_ident(&self.table)),
        }
    }

    /// Unquoted dotted name, for messages and dataset URIs.
    pub fn display(&self) -> String {
        match &self.catalog {
            Some(c) => format!("{c}.{}.{}", self.schema, self.table),
            None => format!("{}.{}", self.schema, self.table),
        }
    }
}

/// Backtick-quote an identifier (a backtick inside is doubled).
pub fn quote_ident(s: &str) -> String {
    Databricks.quote_ident(s)
}

/// The byte length of [`string_literal`]`(s)`: quotes plus one escape byte
/// per `\` and `'`.
pub fn literal_len(s: &str) -> usize {
    s.len() + 2 + s.bytes().filter(|b| matches!(b, b'\\' | b'\'')).count()
}

/// A Databricks SQL string literal. Databricks processes backslash escapes
/// inside literals (and treats `''` as two adjacent literals, not an escaped
/// quote), so both `\` and `'` are backslash-escaped.
pub fn string_literal(s: &str) -> String {
    Databricks.quote_literal(s)
}

/// The string cell a JSON value travels as (`None` = SQL NULL). Nested values
/// travel as JSON text.
pub fn cell_text(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(n.to_string()),
        other => Some(other.to_string()),
    }
}

/// [`cell_text`] for a column of `full_type`: a `VARIANT` column receives the
/// value's JSON text (`parse_json` then restores it with its own type — the
/// string `"123"` stays a string, and non-JSON text is not rejected).
pub fn cell_text_for(v: &Value, full_type: &str) -> Option<String> {
    if full_type.trim().eq_ignore_ascii_case("variant") && !v.is_null() {
        return Some(v.to_string());
    }
    cell_text(v)
}

fn cell_literal(c: &Option<String>) -> String {
    match c {
        None => "NULL".to_owned(),
        Some(s) => string_literal(s),
    }
}

/// Convert a string expression to the column's declared type.
pub fn cast_expr(expr: &str, full_type: &str) -> String {
    let t = full_type.trim().to_ascii_lowercase();
    if t == "string" {
        expr.to_owned()
    } else if t.starts_with("struct") || t.starts_with("array") || t.starts_with("map") {
        // FAILFAST: a value that does not fit the type fails the statement
        // instead of being nulled field by field (PERMISSIVE, the default).
        format!(
            "from_json({expr}, {}, map('mode', 'FAILFAST'))",
            string_literal(full_type.trim())
        )
    } else if t == "variant" {
        format!("parse_json({expr})")
    } else if t == "binary" {
        // Binary values travel as standard base64 text (the fidelity
        // rendering); `CAST(… AS binary)` would store the text's UTF-8 bytes.
        // `to_binary` decodes and fails on text that is not base64.
        format!("to_binary({expr}, 'BASE64')")
    } else {
        format!("CAST({expr} AS {})", full_type.trim())
    }
}

/// Databricks type keyword for a planned / evolved column.
pub fn base_type_sql(t: SqlBaseType) -> &'static str {
    Databricks.type_name(t)
}

/// `CREATE TABLE IF NOT EXISTS … USING DELTA` from planned columns, plus the
/// exactly-once bookkeeping columns when `eo`.
pub fn create_table_sql(table: &TableRef, cols: &[PlannedColumn], eo: bool) -> String {
    let mut defs: Vec<String> = cols
        .iter()
        .map(|c| {
            format!(
                "{} {}",
                quote_ident(&c.name),
                Databricks.planned_type_name(c, false)
            )
        })
        .collect();
    if eo {
        defs.push(format!("{} STRING", quote_ident(EO_SCOPE_COL)));
        defs.push(format!("{} BIGINT", quote_ident(EO_SEQ_COL)));
    }
    format!(
        "CREATE TABLE IF NOT EXISTS {} ({}) USING DELTA",
        table.sql(),
        defs.join(", ")
    )
}

/// The table columns a freshly created table has (what [`create_table_sql`] made).
pub fn planned_table_columns(cols: &[PlannedColumn], eo: bool) -> Vec<TableColumn> {
    let mut out: Vec<TableColumn> = cols
        .iter()
        .map(|c| {
            TableColumn::new(
                &c.name,
                Databricks.planned_type_name(c, false).to_ascii_lowercase(),
            )
        })
        .collect();
    if eo {
        out.extend(eo_columns());
    }
    out
}

fn eo_columns() -> [TableColumn; 2] {
    [
        TableColumn::new(EO_SCOPE_COL, "string"),
        TableColumn::new(EO_SEQ_COL, "bigint"),
    ]
}

/// The exactly-once bookkeeping columns missing from `cols`.
pub fn missing_eo_columns(cols: &[TableColumn]) -> Vec<TableColumn> {
    eo_columns()
        .into_iter()
        .filter(|e| !cols.iter().any(|c| c.name.eq_ignore_ascii_case(&e.name)))
        .collect()
}

/// `ALTER TABLE … ADD COLUMNS (…)`.
pub fn add_columns_sql(table: &TableRef, cols: &[TableColumn]) -> String {
    format!(
        "ALTER TABLE {} ADD COLUMNS ({})",
        table.sql(),
        cols.iter()
            .map(|c| format!(
                "{} {}",
                quote_ident(&c.name),
                c.full_type.to_ascii_uppercase()
            ))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// Column listing for a table (binds `:faucet_schema` and `:faucet_table`).
pub fn describe_sql(catalog: Option<&str>) -> String {
    let src = match catalog {
        Some(c) => format!("{}.information_schema.columns", quote_ident(c)),
        None => "information_schema.columns".to_owned(),
    };
    format!(
        "SELECT column_name, full_data_type, is_nullable, column_default, \
         CASE WHEN identity_generation = 'ALWAYS' OR is_generated = 'ALWAYS' \
         THEN 'YES' ELSE 'NO' END FROM {src} \
         WHERE lower(table_schema) = lower(:faucet_schema) AND lower(table_name) = lower(:faucet_table) \
         ORDER BY ordinal_position"
    )
}

/// The tables of `:faucet_schema` whose names start with `:faucet_prefix`
/// (case-insensitively), one `table_name` per row.
pub fn staging_tables_sql(catalog: Option<&str>) -> String {
    let src = match catalog {
        Some(c) => format!("{}.information_schema.tables", quote_ident(c)),
        None => "information_schema.tables".to_owned(),
    };
    format!(
        "SELECT table_name FROM {src} \
         WHERE lower(table_schema) = lower(:faucet_schema) \
         AND startswith(lower(table_name), lower(:faucet_prefix))"
    )
}

/// Decode [`describe_sql`] rows.
pub fn columns_from_rows(rows: Vec<Vec<Option<String>>>) -> Vec<TableColumn> {
    rows.into_iter()
        .filter_map(|r| {
            let mut it = r.into_iter();
            let name = it.next().flatten()?;
            let full_type = it.next().flatten().unwrap_or_else(|| "string".into());
            let nullable = !matches!(it.next().flatten().as_deref(), Some("NO"));
            let default = it.next().flatten().filter(|d| !d.trim().is_empty());
            let generated_always = matches!(it.next().flatten().as_deref(), Some("YES"));
            Some(TableColumn {
                name,
                full_type,
                nullable,
                default,
                generated_always,
            })
        })
        .collect()
}

/// A JSON-Schema fragment for a column (the drift policy's view).
pub fn json_fragment(col: &TableColumn) -> Value {
    let t = col.full_type.trim().to_ascii_lowercase();
    let base = match t.as_str() {
        "tinyint" | "smallint" | "int" | "integer" | "bigint" | "long" | "byte" | "short" => {
            "integer"
        }
        "float" | "double" | "real" => "number",
        "boolean" => "boolean",
        _ if t.starts_with("decimal") => "number",
        _ if t.starts_with("struct") || t.starts_with("map") || t == "variant" => "object",
        _ if t.starts_with("array") => "array",
        _ => "string",
    };
    if col.nullable {
        json!({ "type": [base, "null"] })
    } else {
        json!({ "type": base })
    }
}

/// The `infer_schema`-shaped destination schema; the exactly-once bookkeeping
/// columns are hidden.
pub fn schema_from_columns(cols: &[TableColumn]) -> Value {
    let mut props = Map::new();
    for c in cols.iter().filter(|c| !c.is_eo()) {
        props.insert(c.name.clone(), json_fragment(c));
    }
    json!({ "type": "object", "properties": props })
}

/// A page projected onto the destination's columns: the table columns the
/// page carries (table order) and one string cell per column per row.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Matrix {
    pub columns: Vec<TableColumn>,
    pub rows: Vec<Vec<Option<String>>>,
}

impl Matrix {
    /// Estimated SQL-literal bytes of each row.
    pub fn row_sizes(&self) -> Vec<usize> {
        self.rows
            .iter()
            .map(|r| {
                r.iter()
                    .map(|c| c.as_ref().map_or(4, |s| literal_len(s) + 2))
                    .sum::<usize>()
                    + 4
            })
            .collect()
    }

    /// Estimated size of the whole page.
    pub fn estimated_bytes(&self) -> usize {
        self.row_sizes().iter().sum()
    }

    /// Append a trailing column (e.g. the merge op) with a cell per row.
    pub fn push_column(&mut self, col: TableColumn, cells: Vec<Option<String>>) {
        self.columns.push(col);
        for (row, cell) in self.rows.iter_mut().zip(cells) {
            row.push(cell);
        }
    }
}

/// The field written to `column`: the exactly-named one, else the first
/// equal to it ignoring case ([`faucet_core::ColumnMatching::CaseInsensitive`]).
fn field_for<'a>(
    obj: &'a serde_json::Map<String, Value>,
    column: &str,
) -> Option<(&'a String, &'a Value)> {
    obj.get_key_value(column)
        .or_else(|| obj.iter().find(|(k, _)| k.eq_ignore_ascii_case(column)))
}

/// Project `records` onto `table` (matched case-insensitively). Keys the table
/// does not have are reported, never dropped.
#[cfg(test)]
pub fn build_matrix(records: &[Value], table: &[TableColumn]) -> Result<Matrix, FaucetError> {
    build_matrix_inner(records, table, None).map(|(m, _)| m)
}

/// [`build_matrix`] for a write: a `GENERATED ALWAYS` column (an identity or
/// generated column the table computes and refuses an explicit value for) is
/// never offered, so a record's value for it is dropped and the write does not
/// fail on it (the table still knows the column, so it is not "missing"). A
/// `key` column is kept: a keyed write matches on it. Returns the names of the
/// generated columns whose values were dropped (for a warning); a record that
/// carries only generated columns is refused, because it would insert nothing.
pub fn build_matrix_writable(
    records: &[Value],
    table: &[TableColumn],
    key: &[String],
) -> Result<(Matrix, Vec<String>), FaucetError> {
    build_matrix_inner(records, table, Some(key))
}

/// Positions of the records that carry only `GENERATED ALWAYS` columns (nothing
/// of them can be written), so the per-row path can fail those rows alone.
pub fn generated_only_rows(records: &[Value], table: &[TableColumn]) -> Vec<usize> {
    records
        .iter()
        .enumerate()
        .filter(|(_, r)| {
            r.as_object().is_some_and(|o| {
                !o.is_empty()
                    && o.keys().all(|k| {
                        table
                            .iter()
                            .find(|c| c.name.eq_ignore_ascii_case(k))
                            .is_some_and(|c| c.generated_always)
                    })
            })
        })
        .map(|(i, _)| i)
        .collect()
}

fn build_matrix_inner(
    records: &[Value],
    table: &[TableColumn],
    skip_generated: Option<&[String]>,
) -> Result<(Matrix, Vec<String>), FaucetError> {
    let skipped = |c: &TableColumn| {
        skip_generated.is_some_and(|key| {
            c.generated_always && !key.iter().any(|k| k.eq_ignore_ascii_case(&c.name))
        })
    };
    let mut dropped: Vec<String> = Vec::new();
    let mut present = vec![false; table.len()];
    let mut unknown: Vec<String> = Vec::new();
    let mut column_of: std::collections::HashMap<&str, Option<usize>> =
        std::collections::HashMap::new();
    for r in records {
        let obj = r.as_object().ok_or_else(|| {
            FaucetError::Sink("databricks sink: records must be JSON objects".into())
        })?;
        let mut writable = obj.is_empty();
        for k in obj.keys() {
            let column = *column_of
                .entry(k.as_str())
                .or_insert_with(|| table.iter().position(|c| c.name.eq_ignore_ascii_case(k)));
            match column {
                Some(i) if skipped(&table[i]) => {
                    if !dropped.contains(&table[i].name) {
                        dropped.push(table[i].name.clone());
                    }
                }
                Some(i) => {
                    present[i] = true;
                    writable = true;
                }
                None => {
                    writable = true;
                    if !unknown.contains(k) {
                        unknown.push(k.clone());
                    }
                }
            }
        }
        if !writable {
            return Err(FaucetError::Sink(
                "databricks sink: a record carries only GENERATED ALWAYS columns, which the \
                 table computes, so nothing of it can be written"
                    .into(),
            ));
        }
    }
    if !unknown.is_empty() {
        unknown.sort();
        return Err(FaucetError::Sink(format!(
            "databricks sink: column(s) {} are not in the destination table; add them \
             (e.g. `schema: {{ on_drift: evolve }}`) or drop them (`on_drift: ignore`)",
            unknown.join(", ")
        )));
    }
    let columns: Vec<TableColumn> = table
        .iter()
        .zip(&present)
        .filter(|(_, p)| **p)
        .map(|(c, _)| c.clone())
        .collect();
    let nested: Vec<(&TableColumn, NestedType)> = columns
        .iter()
        .filter_map(|c| match parse_nested_type(&c.full_type) {
            Some(NestedType::Scalar) | None => None,
            Some(t) => Some((c, t)),
        })
        .collect();
    if !nested.is_empty() {
        let mut unknown_nested: Vec<String> = Vec::new();
        for r in records {
            let obj = r.as_object().expect("checked above");
            for (c, t) in &nested {
                if let Some((k, v)) = field_for(obj, &c.name) {
                    unknown_nested_keys(v, t, k, &mut unknown_nested);
                }
            }
        }
        if !unknown_nested.is_empty() {
            unknown_nested.sort();
            return Err(FaucetError::Sink(format!(
                "databricks sink: nested field(s) {} are not in the destination column's type \
                 and would be dropped; add them to the column type or drop them with a transform",
                unknown_nested.join(", ")
            )));
        }
    }
    let rows = records
        .iter()
        .map(|r| {
            let obj = r.as_object().expect("checked above");
            columns
                .iter()
                .map(|c| field_for(obj, &c.name).and_then(|(_, v)| cell_text_for(v, &c.full_type)))
                .collect()
        })
        .collect();
    Ok((Matrix { columns, rows }, dropped))
}

/// A Databricks complex type, as far as nested-key checks need it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum NestedType {
    Struct(Vec<(String, NestedType)>),
    Array(Box<NestedType>),
    Map(Box<NestedType>),
    Scalar,
}

/// Parse a `full_data_type` (`struct<a:int,b:array<struct<x:string>>>`, any
/// case, spacing, backticked names, `NOT NULL` / `COMMENT '…'` field
/// modifiers). `None` when the text is not understood — the check is then
/// skipped rather than refusing a write it cannot judge.
pub(crate) fn parse_nested_type(text: &str) -> Option<NestedType> {
    let chars: Vec<char> = text.chars().collect();
    let mut pos = 0;
    let t = parse_type(&chars, &mut pos)?;
    skip_ws(&chars, &mut pos);
    (pos == chars.len()).then_some(t)
}

fn skip_ws(c: &[char], pos: &mut usize) {
    while *pos < c.len() && c[*pos].is_whitespace() {
        *pos += 1;
    }
}

fn word(c: &[char], pos: &mut usize) -> String {
    let start = *pos;
    while *pos < c.len() && (c[*pos].is_ascii_alphanumeric() || c[*pos] == '_') {
        *pos += 1;
    }
    c[start..*pos].iter().collect()
}

fn expect(c: &[char], pos: &mut usize, ch: char) -> Option<()> {
    skip_ws(c, pos);
    (c.get(*pos) == Some(&ch)).then(|| *pos += 1)
}

fn field_name(c: &[char], pos: &mut usize) -> Option<String> {
    skip_ws(c, pos);
    if c.get(*pos) == Some(&'`') {
        *pos += 1;
        let mut name = String::new();
        loop {
            match c.get(*pos)? {
                '`' if c.get(*pos + 1) == Some(&'`') => {
                    name.push('`');
                    *pos += 2;
                }
                '`' => {
                    *pos += 1;
                    return Some(name);
                }
                ch => {
                    name.push(*ch);
                    *pos += 1;
                }
            }
        }
    }
    let w = word(c, pos);
    (!w.is_empty()).then_some(w)
}

/// Skip field modifiers (`NOT NULL`, `COMMENT '…'`) up to the next `,` / `>`.
fn skip_modifiers(c: &[char], pos: &mut usize) -> Option<()> {
    loop {
        skip_ws(c, pos);
        match c.get(*pos)? {
            ',' | '>' => return Some(()),
            '\'' | '"' => {
                let q = c[*pos];
                *pos += 1;
                while *pos < c.len() {
                    if c[*pos] == '\\' {
                        *pos += 2;
                        continue;
                    }
                    if c[*pos] == q {
                        break;
                    }
                    *pos += 1;
                }
                *pos += 1;
            }
            ch if ch.is_ascii_alphanumeric() || *ch == '_' => {
                word(c, pos);
            }
            _ => return None,
        }
    }
}

fn parse_type(c: &[char], pos: &mut usize) -> Option<NestedType> {
    skip_ws(c, pos);
    let w = word(c, pos);
    match w.to_ascii_lowercase().as_str() {
        "" => None,
        "struct" => {
            expect(c, pos, '<')?;
            let mut fields = Vec::new();
            skip_ws(c, pos);
            if c.get(*pos) == Some(&'>') {
                *pos += 1;
                return Some(NestedType::Struct(fields));
            }
            loop {
                let name = field_name(c, pos)?;
                skip_ws(c, pos);
                if c.get(*pos) == Some(&':') {
                    *pos += 1;
                }
                let t = parse_type(c, pos)?;
                skip_modifiers(c, pos)?;
                fields.push((name, t));
                match c.get(*pos)? {
                    ',' => *pos += 1,
                    _ => {
                        *pos += 1;
                        return Some(NestedType::Struct(fields));
                    }
                }
            }
        }
        "array" => {
            expect(c, pos, '<')?;
            let t = parse_type(c, pos)?;
            expect(c, pos, '>')?;
            Some(NestedType::Array(Box::new(t)))
        }
        "map" => {
            expect(c, pos, '<')?;
            parse_type(c, pos)?;
            expect(c, pos, ',')?;
            let v = parse_type(c, pos)?;
            expect(c, pos, '>')?;
            Some(NestedType::Map(Box::new(v)))
        }
        _ => {
            skip_ws(c, pos);
            if c.get(*pos) == Some(&'(') {
                while *pos < c.len() && c[*pos] != ')' {
                    *pos += 1;
                }
                expect(c, pos, ')')?;
            }
            Some(NestedType::Scalar)
        }
    }
}

/// Dotted paths of the keys in `v` that `t` has no field for. Spark's JSON
/// reader ignores such keys in every mode — even `FAILFAST` — so they would
/// vanish silently (#862 M-059). Field names match ignoring case, as Spark's
/// default resolution does.
pub(crate) fn unknown_nested_keys(v: &Value, t: &NestedType, path: &str, out: &mut Vec<String>) {
    match (t, v) {
        (NestedType::Struct(fields), Value::Object(obj)) => {
            for (k, child) in obj {
                let sub = format!("{path}.{k}");
                match fields.iter().find(|(n, _)| n.eq_ignore_ascii_case(k)) {
                    Some((_, ft)) => unknown_nested_keys(child, ft, &sub, out),
                    None => {
                        if !out.contains(&sub) {
                            out.push(sub);
                        }
                    }
                }
            }
        }
        (NestedType::Array(inner), Value::Array(items)) => {
            for item in items {
                unknown_nested_keys(item, inner, &format!("{path}[]"), out);
            }
        }
        (NestedType::Map(inner), Value::Object(obj)) => {
            for child in obj.values() {
                unknown_nested_keys(child, inner, &format!("{path}{{}}"), out);
            }
        }
        _ => {}
    }
}

/// Where a statement reads the page's string cells from.
#[derive(Debug, Clone, Copy)]
pub enum Relation<'a> {
    /// Inline `VALUES` rows (columns `v.c0 … v.cN`).
    Values(&'a [Vec<Option<String>>]),
    /// A staged all-string Parquet file (columns named like the table's).
    File(&'a str),
}

impl Relation<'_> {
    fn col(&self, i: usize, name: &str) -> String {
        match self {
            Relation::Values(_) => format!("v.c{i}"),
            Relation::File(_) => quote_ident(name),
        }
    }

    fn from(&self, width: usize) -> String {
        match self {
            Relation::Values(rows) => {
                let body = rows
                    .iter()
                    .map(|r| {
                        format!(
                            "({})",
                            r.iter().map(cell_literal).collect::<Vec<_>>().join(", ")
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let names = (0..width)
                    .map(|i| format!("c{i}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("VALUES {body} AS v({names})")
            }
            Relation::File(uri) => {
                format!("read_files({}, format => 'parquet')", string_literal(uri))
            }
        }
    }
}

fn projection(cols: &[TableColumn], rel: Relation<'_>) -> Vec<String> {
    cols.iter()
        .enumerate()
        .map(|(i, c)| {
            format!(
                "{} AS {}",
                cast_expr(&rel.col(i, &c.name), &c.full_type),
                quote_ident(&c.name)
            )
        })
        .collect()
}

fn col_list(cols: &[TableColumn]) -> String {
    cols.iter()
        .map(|c| quote_ident(&c.name))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `INSERT INTO t (cols) SELECT <casts> FROM <rel>`; `eo` appends the scope /
/// sequence literals.
pub fn insert_sql(
    table: &TableRef,
    cols: &[TableColumn],
    rel: Relation<'_>,
    eo: Option<(&str, u64)>,
) -> String {
    let mut names = col_list(cols);
    let mut proj = projection(cols, rel);
    if let Some((scope, seq)) = eo {
        names.push_str(&format!(
            ", {}, {}",
            quote_ident(EO_SCOPE_COL),
            quote_ident(EO_SEQ_COL)
        ));
        proj.push(string_literal(scope));
        proj.push(seq.to_string());
    }
    format!(
        "INSERT INTO {} ({names}) SELECT {} FROM {}",
        table.sql(),
        proj.join(", "),
        rel.from(cols.len())
    )
}

fn eo_predicate(scope: &str, seq: u64) -> String {
    format!(
        "{} = {} AND {} >= {seq}",
        quote_ident(EO_SCOPE_COL),
        string_literal(scope),
        quote_ident(EO_SEQ_COL)
    )
}

/// `REPLACE WHERE` takes no column list, so the exactly-once append projects
/// every table column; a `GENERATED ALWAYS` column refuses that value.
pub fn check_replace_where_columns(
    table: &TableRef,
    table_cols: &[TableColumn],
) -> Result<(), FaucetError> {
    let generated: Vec<&str> = table_cols
        .iter()
        .filter(|c| c.generated_always)
        .map(|c| c.name.as_str())
        .collect();
    if generated.is_empty() {
        return Ok(());
    }
    Err(FaucetError::Config(format!(
        "databricks sink: delivery: exactly_once appends with INSERT … REPLACE WHERE, which \
         must give every column of {} a value, but {} {} GENERATED ALWAYS; use \
         write_mode: upsert with a key (keyed exactly-once) or at-least-once delivery for \
         this table",
        table.sql(),
        generated.join(", "),
        if generated.len() == 1 { "is" } else { "are" }
    )))
}

/// The exactly-once append write: one atomic Delta commit that removes
/// whatever an earlier attempt of this page (or any later one) left under
/// `scope` and inserts the page. `table_cols` is the whole table in order,
/// because `REPLACE WHERE` takes no column list.
pub fn replace_where_sql(
    table: &TableRef,
    table_cols: &[TableColumn],
    page_cols: &[TableColumn],
    rel: Relation<'_>,
    scope: &str,
    seq: u64,
) -> String {
    let proj: Vec<String> = table_cols
        .iter()
        .map(|tc| {
            if tc.name.eq_ignore_ascii_case(EO_SCOPE_COL) {
                format!("{} AS {}", string_literal(scope), quote_ident(&tc.name))
            } else if tc.name.eq_ignore_ascii_case(EO_SEQ_COL) {
                format!("CAST({seq} AS BIGINT) AS {}", quote_ident(&tc.name))
            } else if let Some(i) = page_cols
                .iter()
                .position(|p| p.name.eq_ignore_ascii_case(&tc.name))
            {
                format!(
                    "{} AS {}",
                    cast_expr(&rel.col(i, &page_cols[i].name), &tc.full_type),
                    quote_ident(&tc.name)
                )
            } else {
                // A column the page does not carry takes its DEFAULT, not NULL
                // (SQL-10).
                format!(
                    "CAST({} AS {}) AS {}",
                    tc.default.as_deref().unwrap_or("NULL"),
                    tc.full_type,
                    quote_ident(&tc.name)
                )
            }
        })
        .collect();
    format!(
        "INSERT INTO {} REPLACE WHERE {} SELECT {} FROM {}",
        table.sql(),
        eo_predicate(scope, seq),
        proj.join(", "),
        rel.from(page_cols.len())
    )
}

/// Exactly-once empty page: drop anything an earlier attempt left.
pub fn delete_eo_sql(table: &TableRef, scope: &str, seq: u64) -> String {
    format!(
        "DELETE FROM {} WHERE {}",
        table.sql(),
        eo_predicate(scope, seq)
    )
}

/// The presence-flag column the sink adds for non-key merge column `i`.
pub fn presence_col(i: usize) -> String {
    format!("__faucet_has_{i}")
}

/// One `MERGE` applying upserts and deletes. `cols` are the merge columns
/// (key included); the relation then carries [`OP_COL`] and, for each non-key
/// column in order, a [`presence_col`] flag (`'1'` when the record carried the
/// column). A matched row updates only the columns its record carried, and an
/// inserted row takes a column's DEFAULT when its record did not carry it, so
/// an upsert never overwrites a stored value with NULL (SQL-10).
pub fn merge_sql(
    table: &TableRef,
    cols: &[TableColumn],
    key: &[String],
    rel: Relation<'_>,
) -> String {
    let is_key = |name: &str| key.iter().any(|k| k.eq_ignore_ascii_case(name));
    let mut proj = projection(cols, rel);
    proj.push(format!(
        "{} AS {}",
        rel.col(cols.len(), OP_COL),
        quote_ident(OP_COL)
    ));
    let mut flag: Vec<Option<String>> = Vec::with_capacity(cols.len());
    let mut next = cols.len() + 1;
    for c in cols {
        if is_key(&c.name) {
            flag.push(None);
            continue;
        }
        let name = presence_col(flag.iter().flatten().count());
        proj.push(format!(
            "{} AS {}",
            rel.col(next, &name),
            quote_ident(&name)
        ));
        next += 1;
        flag.push(Some(format!("s.{} = '1'", quote_ident(&name))));
    }
    let on = key
        .iter()
        .map(|k| format!("t.{0} = s.{0}", quote_ident(k)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let set: Vec<String> = cols
        .iter()
        .zip(&flag)
        .filter_map(|(c, f)| {
            f.as_ref().map(|f| {
                format!(
                    "t.{0} = CASE WHEN {f} THEN s.{0} ELSE t.{0} END",
                    quote_ident(&c.name)
                )
            })
        })
        .collect();
    let vals: Vec<String> = cols
        .iter()
        .zip(&flag)
        .map(|(c, f)| match f {
            None => format!("s.{}", quote_ident(&c.name)),
            Some(f) => format!(
                "CASE WHEN {f} THEN s.{} ELSE {} END",
                quote_ident(&c.name),
                c.default.as_deref().unwrap_or("NULL")
            ),
        })
        .collect();
    let op = quote_ident(OP_COL);
    let update = if set.is_empty() {
        String::new()
    } else {
        format!(" WHEN MATCHED THEN UPDATE SET {}", set.join(", "))
    };
    format!(
        "MERGE INTO {t} AS t USING (SELECT {proj} FROM {from}) AS s ON {on} \
         WHEN MATCHED AND s.{op} = 'd' THEN DELETE{update} \
         WHEN NOT MATCHED AND s.{op} = 'u' THEN INSERT ({names}) VALUES ({vals})",
        t = table.sql(),
        proj = proj.join(", "),
        from = rel.from(next),
        names = col_list(cols),
        vals = vals.join(", "),
    )
}

/// The presence flags for the non-key `cols` of each upsert record (`'1'` when
/// the record carries the column, matched like [`build_matrix`] ignoring case),
/// then `'0'` for each delete row. One `Vec` per flag column.
pub fn presence_flags(
    upserts: &[Value],
    deletes: usize,
    cols: &[TableColumn],
    key: &[String],
) -> Vec<Vec<Option<String>>> {
    cols.iter()
        .filter(|c| !key.iter().any(|k| k.eq_ignore_ascii_case(&c.name)))
        .map(|c| {
            let mut cells: Vec<Option<String>> = upserts
                .iter()
                .map(|r| {
                    let has = r
                        .as_object()
                        .is_some_and(|o| o.keys().any(|k| k.eq_ignore_ascii_case(&c.name)));
                    Some(if has { "1" } else { "0" }.to_owned())
                })
                .collect();
            cells.extend(std::iter::repeat_n(Some("0".to_owned()), deletes));
            cells
        })
        .collect()
}

/// `COPY INTO` one staged file. `COPY INTO` remembers every file it loaded
/// into a table and skips it on a repeat, so re-running this after an
/// ambiguous failure cannot load the file twice.
pub fn copy_into_sql(
    table: &TableRef,
    cols: &[TableColumn],
    dir_uri: &str,
    file_name: &str,
    copy_options: Option<&str>,
) -> String {
    let proj = projection(cols, Relation::File(""));
    let opts = match copy_options.map(str::trim).filter(|s| !s.is_empty()) {
        Some(o) => format!(" COPY_OPTIONS ({o})"),
        None => String::new(),
    };
    format!(
        "COPY INTO {} FROM (SELECT {} FROM {}) FILEFORMAT = PARQUET FILES = ({}){opts}",
        table.sql(),
        proj.join(", "),
        string_literal(dir_uri),
        string_literal(file_name)
    )
}

pub fn drop_table_sql(table: &TableRef) -> String {
    format!("DROP TABLE IF EXISTS {}", table.sql())
}

pub fn create_like_sql(staging: &TableRef, target: &TableRef) -> String {
    format!("CREATE TABLE {} LIKE {}", staging.sql(), target.sql())
}

/// The overwrite swap: one Delta commit replaces the target's contents. The
/// column list is the target's, without `GENERATED ALWAYS` columns (identity
/// or generated), which the target computes and refuses explicit values for.
pub fn insert_overwrite_sql(
    target: &TableRef,
    staging: &TableRef,
    target_cols: &[TableColumn],
) -> String {
    let cols: Vec<&TableColumn> = target_cols.iter().filter(|c| !c.generated_always).collect();
    if cols.len() == target_cols.len() {
        return format!(
            "INSERT OVERWRITE TABLE {} SELECT * FROM {}",
            target.sql(),
            staging.sql()
        );
    }
    let list = cols
        .iter()
        .map(|c| quote_ident(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "INSERT OVERWRITE TABLE {} ({list}) SELECT {list} FROM {}",
        target.sql(),
        staging.sql()
    )
}

pub fn rename_sql(from: &TableRef, to: &TableRef) -> String {
    format!("ALTER TABLE {} RENAME TO {}", from.sql(), to.sql())
}

/// The watermark table, a sibling of the target.
pub fn token_table(target: &TableRef) -> TableRef {
    target.sibling(COMMIT_TOKEN_TABLE)
}

pub fn token_table_ddl(target: &TableRef) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {} ({} STRING NOT NULL, {} STRING NOT NULL, {} TIMESTAMP) USING DELTA",
        token_table(target).sql(),
        quote_ident(COMMIT_TOKEN_SCOPE_COL),
        quote_ident(COMMIT_TOKEN_TOKEN_COL),
        quote_ident(UPDATED_AT_COL),
    )
}

/// Binds `:scope`.
pub fn token_select_sql(target: &TableRef) -> String {
    format!(
        "SELECT {} FROM {} WHERE {} = :scope LIMIT 1",
        quote_ident(COMMIT_TOKEN_TOKEN_COL),
        token_table(target).sql(),
        quote_ident(COMMIT_TOKEN_SCOPE_COL)
    )
}

/// Upsert the one watermark row per scope. Binds `:scope` and `:token`.
pub fn token_merge_sql(target: &TableRef) -> String {
    let scope = quote_ident(COMMIT_TOKEN_SCOPE_COL);
    let token = quote_ident(COMMIT_TOKEN_TOKEN_COL);
    let at = quote_ident(UPDATED_AT_COL);
    format!(
        "MERGE INTO {t} AS t USING (SELECT :scope AS {scope}, :token AS {token}) AS s \
         ON t.{scope} = s.{scope} \
         WHEN MATCHED THEN UPDATE SET t.{token} = s.{token}, t.{at} = current_timestamp() \
         WHEN NOT MATCHED THEN INSERT ({scope}, {token}, {at}) VALUES (s.{scope}, s.{token}, current_timestamp())",
        t = token_table(target).sql(),
    )
}

/// Advance-only adoption of a legacy token: insert the row, or raise a lower
/// token; never lower one. Binds `:scope` and `:token`.
pub fn token_adopt_sql(target: &TableRef) -> String {
    let scope = quote_ident(COMMIT_TOKEN_SCOPE_COL);
    let token = quote_ident(COMMIT_TOKEN_TOKEN_COL);
    let at = quote_ident(UPDATED_AT_COL);
    format!(
        "MERGE INTO {t} AS t USING (SELECT :scope AS {scope}, :token AS {token}) AS s \
         ON t.{scope} = s.{scope} \
         WHEN MATCHED AND t.{token} < s.{token} THEN UPDATE SET t.{token} = s.{token}, t.{at} = current_timestamp() \
         WHEN NOT MATCHED THEN INSERT ({scope}, {token}, {at}) VALUES (s.{scope}, s.{token}, current_timestamp())",
        t = token_table(target).sql(),
    )
}

/// Delete the watermark row for a scope. Binds `:scope`.
pub fn token_delete_sql(target: &TableRef) -> String {
    format!(
        "DELETE FROM {} WHERE {} = :scope",
        token_table(target).sql(),
        quote_ident(COMMIT_TOKEN_SCOPE_COL)
    )
}

/// Split rows into statement-sized ranges: at most `batch` rows (`0` = no row
/// limit) and at most `max_bytes` of literals (`overhead` = fixed statement
/// text). A single oversized row still gets its own range.
pub fn chunk_ranges(
    row_sizes: &[usize],
    batch: usize,
    max_bytes: usize,
    overhead: usize,
) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut bytes = overhead;
    for (i, sz) in row_sizes.iter().enumerate() {
        let rows = i - start;
        let over_rows = batch != 0 && rows >= batch;
        let over_bytes = rows > 0 && bytes + sz > max_bytes;
        if over_rows || over_bytes {
            out.push(start..i);
            start = i;
            bytes = overhead;
        }
        bytes += sz;
    }
    if start < row_sizes.len() {
        out.push(start..row_sizes.len());
    }
    out
}

fn is_narrow_numeric(t: &str) -> bool {
    matches!(
        t,
        "tinyint" | "smallint" | "int" | "integer" | "byte" | "short" | "float" | "real"
    )
}

/// The DDL applying an evolution against the table's current columns.
/// Idempotent by construction: columns that already exist are not re-added.
pub fn plan_evolution(
    table: &TableRef,
    evo: &SchemaEvolution,
    current: &[TableColumn],
) -> Result<Vec<String>, FaucetError> {
    let find = |name: &str| current.iter().find(|c| c.name.eq_ignore_ascii_case(name));
    let mut out = Vec::new();

    let adds: Vec<TableColumn> = evo
        .additions
        .iter()
        .filter(|a| find(&a.name).is_none())
        .map(|a| {
            let t = json_schema_base_type(&a.to).unwrap_or(SqlBaseType::Text);
            TableColumn::new(&a.name, base_type_sql(t).to_ascii_lowercase())
        })
        .collect();
    if !adds.is_empty() {
        out.push(add_columns_sql(table, &adds));
    }

    let mut relax: Vec<String> = Vec::new();
    let mut widen_enabled = false;
    for w in &evo.widenings {
        let Some(col) = find(&w.name) else { continue };
        let current_type = col.full_type.trim().to_ascii_lowercase();
        if let Some(from) = &w.from {
            if base_widened(from, &w.to) {
                let target = json_schema_base_type(&w.to);
                let already = match target {
                    Some(SqlBaseType::Double) => {
                        matches!(current_type.as_str(), "double")
                            || current_type.starts_with("decimal")
                    }
                    Some(SqlBaseType::Text | SqlBaseType::Json) => current_type == "string",
                    _ => false,
                };
                if !already {
                    if target == Some(SqlBaseType::Double) && is_narrow_numeric(&current_type) {
                        if !widen_enabled {
                            out.push(format!(
                                "ALTER TABLE {} SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')",
                                table.sql()
                            ));
                            widen_enabled = true;
                        }
                        out.push(format!(
                            "ALTER TABLE {} ALTER COLUMN {} TYPE DOUBLE",
                            table.sql(),
                            quote_ident(&col.name)
                        ));
                    } else {
                        return Err(FaucetError::Sink(format!(
                            "databricks sink: Delta cannot widen column `{}` from {} to {} in place \
                             (supported: tinyint/smallint/int/float → double); cast the column \
                             upstream or migrate the table",
                            col.name,
                            col.full_type,
                            target.map(base_type_sql).unwrap_or("STRING")
                        )));
                    }
                }
            }
            if adds_null(from, &w.to) && !col.nullable {
                relax.push(col.name.clone());
            }
        }
    }
    for name in &evo.relax_nullability {
        if let Some(col) = find(name)
            && !col.nullable
        {
            relax.push(col.name.clone());
        }
    }
    relax.sort();
    relax.dedup();
    for name in relax {
        out.push(format!(
            "ALTER TABLE {} ALTER COLUMN {} DROP NOT NULL",
            table.sql(),
            quote_ident(&name)
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::drift::ColumnChange;

    /// The value-fidelity corpus (#885): every cell this sink sends, read back
    /// by the column type it was sent for, is the value it came from.
    #[test]
    fn the_fidelity_corpus_encodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::flat_corpus();
        let mut landed = serde_json::Map::new();
        for (name, v) in sent.as_object().unwrap() {
            let ty = match v {
                serde_json::Value::String(_) => "STRING",
                serde_json::Value::Bool(_) => "BOOLEAN",
                serde_json::Value::Number(n) if n.is_f64() => "DOUBLE",
                serde_json::Value::Number(_) => "BIGINT",
                _ => "VARIANT",
            };
            let back = match (cell_text_for(v, ty), ty) {
                (None, _) => serde_json::Value::Null,
                (Some(text), "STRING") => serde_json::Value::String(text),
                (Some(text), _) => faucet_core::fidelity::from_str(&text).unwrap(),
            };
            landed.insert(name.clone(), back);
        }
        fidelity::assert_round_trip(
            &[sent],
            &[serde_json::Value::Object(landed)],
            fidelity::Tolerance::exact(),
        );
    }

    fn t() -> TableRef {
        TableRef::new(Some("main"), "sales", "orders")
    }

    fn cols() -> Vec<TableColumn> {
        vec![
            TableColumn::new("id", "bigint"),
            TableColumn::new("name", "string"),
            TableColumn::new("tags", "array<string>"),
        ]
    }

    #[test]
    fn identifiers_and_literals_escape() {
        assert_eq!(quote_ident("a`b"), "`a``b`");
        assert_eq!(string_literal(r"it's a \ path"), r"'it\'s a \\ path'");
        assert_eq!(t().sql(), "`main`.`sales`.`orders`");
        assert_eq!(t().display(), "main.sales.orders");
        let nocat = TableRef::new(None, "s", "x");
        assert_eq!(nocat.sql(), "`s`.`x`");
        assert_eq!(nocat.display(), "s.x");
        assert_eq!(t().sibling("y").table, "y");
    }

    #[test]
    fn cells_render_as_text() {
        assert_eq!(cell_text(&Value::Null), None);
        assert_eq!(cell_text(&json!("x")).as_deref(), Some("x"));
        assert_eq!(cell_text(&json!(true)).as_deref(), Some("true"));
        assert_eq!(cell_text(&json!(1.5)).as_deref(), Some("1.5"));
        assert_eq!(cell_text(&json!({"a": 1})).as_deref(), Some(r#"{"a":1}"#));
    }

    #[test]
    fn casts_follow_declared_type() {
        assert_eq!(cast_expr("x", "string"), "x");
        assert_eq!(cast_expr("x", "bigint"), "CAST(x AS bigint)");
        assert_eq!(cast_expr("x", "decimal(10,2)"), "CAST(x AS decimal(10,2))");
        assert_eq!(
            cast_expr("x", "struct<a:int>"),
            "from_json(x, 'struct<a:int>', map('mode', 'FAILFAST'))"
        );
        assert_eq!(
            cast_expr("x", "ARRAY<STRING>"),
            "from_json(x, 'ARRAY<STRING>', map('mode', 'FAILFAST'))"
        );
        assert_eq!(
            cast_expr("x", "map<string,int>"),
            "from_json(x, 'map<string,int>', map('mode', 'FAILFAST'))"
        );
        assert_eq!(cast_expr("x", "variant"), "parse_json(x)");
        // Binary arrives as base64 text and is decoded, not cast as text.
        assert_eq!(cast_expr("x", "binary"), "to_binary(x, 'BASE64')");
        assert_eq!(cast_expr("x", " BINARY "), "to_binary(x, 'BASE64')");
        let b64 = faucet_core::fidelity::binary(&[0xde, 0xad, 0xbe, 0xef]);
        assert_eq!(b64, serde_json::json!("3q2+7w=="));
    }

    #[test]
    fn create_table_with_and_without_eo_columns() {
        let planned =
            faucet_core::plan_columns(&[json!({"id": 1, "n": "a", "ok": true, "f": 1.5, "o": {}})])
                .unwrap();
        let sql = create_table_sql(&t(), &planned, false);
        assert_eq!(
            sql,
            "CREATE TABLE IF NOT EXISTS `main`.`sales`.`orders` (`f` DOUBLE, `id` BIGINT, `n` STRING, `o` STRING, `ok` BOOLEAN) USING DELTA"
        );
        let eo = create_table_sql(&t(), &planned, true);
        assert!(
            eo.ends_with("`ok` BOOLEAN, `_faucet_scope` STRING, `_faucet_seq` BIGINT) USING DELTA")
        );
        let tc = planned_table_columns(&planned, true);
        assert_eq!(tc.len(), 7);
        assert_eq!(tc[0], TableColumn::new("f", "double"));
        assert!(missing_eo_columns(&tc).is_empty());
        assert_eq!(missing_eo_columns(&cols()).len(), 2);
    }

    #[test]
    fn describe_and_decode() {
        assert!(describe_sql(Some("main")).contains("FROM `main`.information_schema.columns"));
        assert!(staging_tables_sql(Some("main")).contains("FROM `main`.information_schema.tables"));
        assert!(staging_tables_sql(None).contains("FROM information_schema.tables"));
        assert!(describe_sql(None).contains("FROM information_schema.columns"));
        let got = columns_from_rows(vec![
            vec![
                Some("id".into()),
                Some("bigint".into()),
                Some("NO".into()),
                Some("0".into()),
            ],
            vec![
                Some("e".into()),
                Some("int".into()),
                Some("YES".into()),
                Some(" ".into()),
            ],
            vec![Some("n".into()), None, Some("YES".into())],
            vec![None],
        ]);
        assert_eq!(
            got,
            vec![
                TableColumn {
                    name: "id".into(),
                    full_type: "bigint".into(),
                    nullable: false,
                    default: Some("0".into()),
                    generated_always: false,
                },
                TableColumn::new("e", "int"),
                TableColumn::new("n", "string"),
            ]
        );
    }

    #[test]
    fn schema_view_hides_eo_columns_and_maps_types() {
        let mut c = vec![
            TableColumn {
                name: "id".into(),
                full_type: "INT".into(),
                nullable: false,
                default: None,
                generated_always: false,
            },
            TableColumn::new("amt", "decimal(10,2)"),
            TableColumn::new("f", "float"),
            TableColumn::new("ok", "boolean"),
            TableColumn::new("s", "struct<a:int>"),
            TableColumn::new("v", "variant"),
            TableColumn::new("arr", "array<int>"),
            TableColumn::new("ts", "timestamp"),
        ];
        c.extend(missing_eo_columns(&[]));
        let s = schema_from_columns(&c);
        let p = &s["properties"];
        assert_eq!(p["id"], json!({"type": "integer"}));
        assert_eq!(p["amt"], json!({"type": ["number", "null"]}));
        assert_eq!(p["f"]["type"][0], json!("number"));
        assert_eq!(p["ok"]["type"][0], json!("boolean"));
        assert_eq!(p["s"]["type"][0], json!("object"));
        assert_eq!(p["v"]["type"][0], json!("object"));
        assert_eq!(p["arr"]["type"][0], json!("array"));
        assert_eq!(p["ts"]["type"][0], json!("string"));
        assert!(p.get("_faucet_seq").is_none() && p.get("_faucet_scope").is_none());
    }

    #[test]
    fn matrix_projects_onto_table_order_case_insensitively() {
        let recs = vec![
            json!({"NAME": "a", "id": 1}),
            json!({"id": 2, "tags": ["x"]}),
        ];
        let m = build_matrix(&recs, &cols()).unwrap();
        assert_eq!(
            m.columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            vec!["id", "name", "tags"]
        );
        assert_eq!(
            m.rows,
            vec![
                vec![Some("1".into()), Some("a".into()), None],
                vec![Some("2".into()), None, Some(r#"["x"]"#.into())],
            ]
        );
        assert_eq!(m.row_sizes(), vec![5 + 5 + 4 + 4, 5 + 4 + 9 + 4]);
        assert_eq!(m.estimated_bytes(), 18 + 22);
    }

    #[test]
    fn a_write_never_offers_a_generated_column_but_keeps_a_key() {
        let mut id = TableColumn::new("id", "bigint");
        id.generated_always = true;
        let table = vec![id, TableColumn::new("amount", "double")];
        let recs = [
            json!({"id": 1, "amount": 1.5}),
            json!({"ID": 2}),
            json!({"amount": 3.5}),
        ];
        // The second record carries only the generated column: refused.
        assert!(
            build_matrix_writable(&recs, &table, &[])
                .unwrap_err()
                .to_string()
                .contains("only GENERATED ALWAYS")
        );
        let (m, dropped) =
            build_matrix_writable(&[recs[0].clone(), recs[2].clone()], &table, &[]).unwrap();
        assert_eq!(
            dropped,
            vec!["id".to_string()],
            "once, however many records carry it"
        );
        assert_eq!(
            m.columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            ["amount"]
        );
        // A key column is matched on, so it stays.
        let (m, dropped) =
            build_matrix_writable(&[recs[0].clone()], &table, &["id".to_string()]).unwrap();
        assert!(dropped.is_empty());
        assert_eq!(m.columns.len(), 2);
        // The plain projection is unchanged.
        assert_eq!(
            build_matrix(&[recs[0].clone()], &table)
                .unwrap()
                .columns
                .len(),
            2
        );
    }

    #[test]
    fn generated_only_rows_are_found_by_position() {
        let mut gen_col = TableColumn::new("seq", "bigint");
        gen_col.generated_always = true;
        let table = vec![TableColumn::new("id", "bigint"), gen_col];
        let recs = vec![
            json!({"id": 1, "seq": 2}),
            json!({"SEQ": 3}),
            json!({"id": 4}),
        ];
        assert_eq!(generated_only_rows(&recs, &table), vec![1]);
    }

    #[test]
    fn build_matrix_resolves_repeated_and_mixed_case_keys_alike() {
        let recs: Vec<Value> = (0..50)
            .map(|i| match i % 3 {
                0 => json!({"id": i, "name": "a"}),
                1 => json!({"ID": i, "Name": "b"}),
                _ => json!({"id": i}),
            })
            .collect();
        let m = build_matrix(&recs, &cols()).unwrap();
        let names: Vec<&str> = m.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(
            names.contains(&"id") && names.contains(&"name"),
            "{names:?}"
        );
        assert_eq!(m.rows.len(), 50);

        let mut bad = recs.clone();
        bad.push(json!({"id": 1, "zzz": 1, "Extra": 2}));
        bad.push(json!({"zzz": 2, "Extra": 3}));
        let err = build_matrix(&bad, &cols()).unwrap_err().to_string();
        assert!(err.contains("column(s) Extra, zzz are not in"), "{err}");
    }

    #[test]
    fn the_size_estimate_counts_literal_escapes() {
        for s in ["", "plain", r"C:\dir\file", "it's", r#"{"a":"\u0041'"}"#] {
            assert_eq!(literal_len(s), string_literal(s).len(), "{s}");
        }
        let m = Matrix {
            columns: vec![],
            rows: vec![vec![Some(r"\\''".into())]],
        };
        assert_eq!(m.row_sizes(), vec![string_literal(r"\\''").len() + 2 + 4]);
    }

    #[test]
    fn nested_types_parse_in_every_spelling() {
        use super::{NestedType::*, parse_nested_type};
        assert_eq!(parse_nested_type("bigint"), Some(Scalar));
        assert_eq!(parse_nested_type("decimal(10,2)"), Some(Scalar));
        assert_eq!(
            parse_nested_type(
                "STRUCT<a: INT NOT NULL COMMENT 'x, y>', `b c`: ARRAY<STRUCT<x:STRING>>>"
            ),
            Some(Struct(vec![
                ("a".into(), Scalar),
                (
                    "b c".into(),
                    Array(Box::new(Struct(vec![("x".into(), Scalar)])))
                ),
            ]))
        );
        assert_eq!(
            parse_nested_type("map<string,struct<v:int>>"),
            Some(Map(Box::new(Struct(vec![("v".into(), Scalar)]))))
        );
        assert_eq!(parse_nested_type("struct<>"), Some(Struct(vec![])));
        assert_eq!(parse_nested_type("struct<a:int"), None);
        assert_eq!(parse_nested_type("array<int> trailing"), None);
        assert_eq!(
            parse_nested_type("struct<`a``b`:int>"),
            Some(Struct(vec![("a`b".into(), Scalar)]))
        );
        assert_eq!(parse_nested_type(""), None);
    }

    #[test]
    fn unknown_nested_keys_are_reported_not_dropped() {
        let table = vec![
            TableColumn::new("id", "bigint"),
            TableColumn::new(
                "meta",
                "struct<a:int,tags:array<struct<k:string>>,m:map<string,struct<v:int>>>",
            ),
        ];
        let err = build_matrix(
            &[json!({
                "id": 1,
                "meta": {"A": 1, "b": 2, "tags": [{"k": "x", "z": 1}], "m": {"q": {"v": 1, "w": 2}}}
            })],
            &table,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("meta.b, meta.m{}.w, meta.tags[].z"), "{err}");
        assert!(build_matrix(&[json!({"id": 1, "meta": {"a": 1, "tags": null}})], &table).is_ok());
    }

    #[test]
    fn matrix_writes_the_exactly_named_twin() {
        let m = build_matrix(
            &[json!({"NAME": "upper", "name": "exact", "id": 1})],
            &cols(),
        )
        .unwrap();
        let name = m.columns.iter().position(|c| c.name == "name").unwrap();
        assert_eq!(m.rows[0][name].as_deref(), Some("exact"));
    }

    #[test]
    fn matrix_reports_unknown_columns_and_non_objects() {
        let err = build_matrix(
            &[json!({"id": 1, "zz": 2, "aa": 3}), json!({"zz": 1})],
            &cols(),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("aa, zz"), "{err}");
        assert!(build_matrix(&[json!(1)], &cols()).is_err());
    }

    #[test]
    fn insert_from_values_and_file() {
        let c = &cols()[..2];
        let rows = vec![vec![Some("1".into()), Some("o'k".into())], vec![None, None]];
        let sql = insert_sql(&t(), c, Relation::Values(&rows), None);
        assert_eq!(
            sql,
            "INSERT INTO `main`.`sales`.`orders` (`id`, `name`) SELECT CAST(v.c0 AS bigint) AS `id`, v.c1 AS `name` \
             FROM VALUES ('1', 'o\\'k'), (NULL, NULL) AS v(c0, c1)"
        );
        let eo = insert_sql(
            &t(),
            c,
            Relation::File("/Volumes/a/b/c/f.parquet"),
            Some(("p::r", 7)),
        );
        assert_eq!(
            eo,
            "INSERT INTO `main`.`sales`.`orders` (`id`, `name`, `_faucet_scope`, `_faucet_seq`) \
             SELECT CAST(`id` AS bigint) AS `id`, `name` AS `name`, 'p::r', 7 \
             FROM read_files('/Volumes/a/b/c/f.parquet', format => 'parquet')"
        );
    }

    #[test]
    fn replace_where_projects_every_table_column() {
        let mut table = cols();
        table.extend(missing_eo_columns(&[]));
        let page = vec![TableColumn::new("name", "string")];
        let rows = vec![vec![Some("a".into())]];
        let sql = replace_where_sql(&t(), &table, &page, Relation::Values(&rows), "s", 3);
        assert_eq!(
            sql,
            "INSERT INTO `main`.`sales`.`orders` REPLACE WHERE `_faucet_scope` = 's' AND `_faucet_seq` >= 3 \
             SELECT CAST(NULL AS bigint) AS `id`, v.c0 AS `name`, CAST(NULL AS array<string>) AS `tags`, \
             's' AS `_faucet_scope`, CAST(3 AS BIGINT) AS `_faucet_seq` FROM VALUES ('a') AS v(c0)"
        );
        assert_eq!(
            delete_eo_sql(&t(), "s", 3),
            "DELETE FROM `main`.`sales`.`orders` WHERE `_faucet_scope` = 's' AND `_faucet_seq` >= 3"
        );
    }

    #[test]
    fn merge_applies_updates_deletes_inserts() {
        let mut c = cols()[..2].to_vec();
        c[1].default = Some("'n/a'".into());
        let rows = vec![
            vec![
                Some("1".into()),
                Some("a".into()),
                Some("u".into()),
                Some("1".into()),
            ],
            vec![Some("2".into()), None, Some("d".into()), Some("0".into())],
        ];
        let sql = merge_sql(&t(), &c, &["id".into()], Relation::Values(&rows));
        assert_eq!(
            sql,
            "MERGE INTO `main`.`sales`.`orders` AS t USING (SELECT CAST(v.c0 AS bigint) AS `id`, v.c1 AS `name`, \
             v.c2 AS `__faucet_op`, v.c3 AS `__faucet_has_0` FROM VALUES ('1', 'a', 'u', '1'), ('2', NULL, 'd', '0') \
             AS v(c0, c1, c2, c3)) AS s \
             ON t.`id` = s.`id` WHEN MATCHED AND s.`__faucet_op` = 'd' THEN DELETE \
             WHEN MATCHED THEN UPDATE SET t.`name` = CASE WHEN s.`__faucet_has_0` = '1' THEN s.`name` ELSE t.`name` END \
             WHEN NOT MATCHED AND s.`__faucet_op` = 'u' THEN INSERT (`id`, `name`) \
             VALUES (s.`id`, CASE WHEN s.`__faucet_has_0` = '1' THEN s.`name` ELSE 'n/a' END)"
        );
        let key_only = merge_sql(
            &t(),
            &cols()[..1],
            &["ID".into()],
            Relation::File("s3://b/k"),
        );
        assert!(!key_only.contains("UPDATE SET"));
        assert!(key_only.contains(
            "`__faucet_op` AS `__faucet_op` FROM read_files('s3://b/k', format => 'parquet')"
        ));
    }

    #[test]
    fn presence_flags_mark_carried_non_key_columns() {
        let c = cols();
        let flags = presence_flags(
            &[
                json!({"ID": 1, "Name": "a"}),
                json!({"id": 2, "tags": null}),
            ],
            1,
            &c,
            &["id".into()],
        );
        assert_eq!(
            flags,
            vec![
                vec![Some("1".into()), Some("0".into()), Some("0".into())],
                vec![Some("0".into()), Some("1".into()), Some("0".into())],
            ]
        );
        assert_eq!(presence_col(3), "__faucet_has_3");
    }

    #[test]
    fn replace_where_fills_an_absent_column_with_its_default() {
        let mut table = cols();
        table[2].default = Some("array('x')".into());
        let page = vec![TableColumn::new("id", "bigint")];
        let rows = vec![vec![Some("1".into())]];
        let sql = replace_where_sql(&t(), &table, &page, Relation::Values(&rows), "s", 1);
        assert!(
            sql.contains("CAST(array('x') AS array<string>) AS `tags`"),
            "{sql}"
        );
    }

    #[test]
    fn copy_into_with_and_without_options() {
        let sql = copy_into_sql(&t(), &cols()[..1], "s3://b/p/", "f.parquet", None);
        assert_eq!(
            sql,
            "COPY INTO `main`.`sales`.`orders` FROM (SELECT CAST(`id` AS bigint) AS `id` FROM 's3://b/p/') \
             FILEFORMAT = PARQUET FILES = ('f.parquet')"
        );
        let with = copy_into_sql(
            &t(),
            &cols()[..1],
            "d",
            "f",
            Some(" 'mergeSchema' = 'false' "),
        );
        assert!(with.ends_with("COPY_OPTIONS ('mergeSchema' = 'false')"));
        assert!(!copy_into_sql(&t(), &cols()[..1], "d", "f", Some("  ")).contains("COPY_OPTIONS"));
    }

    #[test]
    fn overwrite_and_token_statements() {
        let s = t().sibling("orders__faucet_ovw");
        assert_eq!(
            drop_table_sql(&s),
            "DROP TABLE IF EXISTS `main`.`sales`.`orders__faucet_ovw`"
        );
        assert_eq!(
            create_like_sql(&s, &t()),
            "CREATE TABLE `main`.`sales`.`orders__faucet_ovw` LIKE `main`.`sales`.`orders`"
        );
        assert_eq!(
            insert_overwrite_sql(&t(), &s, &[TableColumn::new("a", "int")]),
            "INSERT OVERWRITE TABLE `main`.`sales`.`orders` SELECT * FROM `main`.`sales`.`orders__faucet_ovw`"
        );
        let mut id = TableColumn::new("id", "bigint");
        id.generated_always = true;
        assert_eq!(
            insert_overwrite_sql(&t(), &s, &[id, TableColumn::new("a", "int")]),
            "INSERT OVERWRITE TABLE `main`.`sales`.`orders` (`a`) SELECT `a` FROM `main`.`sales`.`orders__faucet_ovw`"
        );
        assert_eq!(
            cell_text_for(&json!("123"), "VARIANT").as_deref(),
            Some("\"123\"")
        );
        assert_eq!(cell_text_for(&json!(5), "variant").as_deref(), Some("5"));
        assert_eq!(cell_text_for(&Value::Null, "variant"), None);
        assert_eq!(cell_text_for(&json!("x"), "string").as_deref(), Some("x"));
        let cols = columns_from_rows(vec![vec![
            Some("id".into()),
            Some("bigint".into()),
            Some("NO".into()),
            None,
            Some("YES".into()),
        ]]);
        assert!(cols[0].generated_always && !cols[0].nullable);
        assert!(describe_sql(None).contains("identity_generation = 'ALWAYS'"));
        assert_eq!(
            rename_sql(&s, &t()),
            "ALTER TABLE `main`.`sales`.`orders__faucet_ovw` RENAME TO `main`.`sales`.`orders`"
        );
        assert!(token_table_ddl(&t()).starts_with(
            "CREATE TABLE IF NOT EXISTS `main`.`sales`.`_faucet_commit_token` (`scope` STRING NOT NULL"
        ));
        assert_eq!(
            token_select_sql(&t()),
            "SELECT `token` FROM `main`.`sales`.`_faucet_commit_token` WHERE `scope` = :scope LIMIT 1"
        );
        assert!(
            token_merge_sql(&t()).contains("USING (SELECT :scope AS `scope`, :token AS `token`)")
        );
        assert_eq!(
            token_delete_sql(&t()),
            "DELETE FROM `main`.`sales`.`_faucet_commit_token` WHERE `scope` = :scope"
        );
    }

    #[test]
    fn chunking_respects_rows_and_bytes() {
        assert_eq!(chunk_ranges(&[10; 5], 2, 1000, 0), vec![0..2, 2..4, 4..5]);
        assert_eq!(chunk_ranges(&[10; 5], 0, 25, 0), vec![0..2, 2..4, 4..5]);
        assert_eq!(chunk_ranges(&[100, 1], 0, 50, 0), vec![0..1, 1..2]);
        assert_eq!(chunk_ranges(&[5; 3], 0, 30, 10), vec![0..3]);
        assert!(chunk_ranges(&[], 10, 10, 0).is_empty());
    }

    fn change(name: &str, from: Option<Value>, to: Value) -> ColumnChange {
        ColumnChange {
            name: name.into(),
            from,
            to,
        }
    }

    #[test]
    fn evolution_adds_missing_columns_only() {
        let evo = SchemaEvolution {
            additions: vec![
                change("email", None, json!({"type": "string"})),
                change("id", None, json!({"type": "integer"})),
                change("blank", None, json!({"type": "null"})),
            ],
            widenings: vec![],
            relax_nullability: vec![],
        };
        let sql = plan_evolution(&t(), &evo, &cols()).unwrap();
        assert_eq!(
            sql,
            vec![
                "ALTER TABLE `main`.`sales`.`orders` ADD COLUMNS (`email` STRING, `blank` STRING)"
            ]
        );
        assert!(
            plan_evolution(&t(), &SchemaEvolution::default(), &cols())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn evolution_widens_narrow_ints_and_relaxes_nullability() {
        let current = vec![
            TableColumn {
                name: "qty".into(),
                full_type: "int".into(),
                nullable: false,
                default: None,
                generated_always: false,
            },
            TableColumn::new("price", "float"),
            TableColumn::new("amt", "double"),
            TableColumn {
                name: "note".into(),
                full_type: "string".into(),
                nullable: false,
                default: None,
                generated_always: false,
            },
        ];
        let evo = SchemaEvolution {
            additions: vec![],
            widenings: vec![
                change(
                    "qty",
                    Some(json!({"type": "integer"})),
                    json!({"type": ["number", "null"]}),
                ),
                change(
                    "price",
                    Some(json!({"type": "integer"})),
                    json!({"type": "number"}),
                ),
                change(
                    "amt",
                    Some(json!({"type": "integer"})),
                    json!({"type": "number"}),
                ),
                change(
                    "gone",
                    Some(json!({"type": "integer"})),
                    json!({"type": "number"}),
                ),
                change(
                    "note",
                    Some(json!({"type": "string"})),
                    json!({"type": ["string", "null"]}),
                ),
            ],
            relax_nullability: vec!["note".into(), "qty".into(), "amt".into(), "nope".into()],
        };
        let sql = plan_evolution(&t(), &evo, &current).unwrap();
        assert_eq!(
            sql,
            vec![
                "ALTER TABLE `main`.`sales`.`orders` SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')",
                "ALTER TABLE `main`.`sales`.`orders` ALTER COLUMN `qty` TYPE DOUBLE",
                "ALTER TABLE `main`.`sales`.`orders` ALTER COLUMN `price` TYPE DOUBLE",
                "ALTER TABLE `main`.`sales`.`orders` ALTER COLUMN `note` DROP NOT NULL",
                "ALTER TABLE `main`.`sales`.`orders` ALTER COLUMN `qty` DROP NOT NULL",
            ]
        );
    }

    #[test]
    fn evolution_refuses_unsupported_widening() {
        let evo = SchemaEvolution {
            additions: vec![],
            widenings: vec![change(
                "id",
                Some(json!({"type": "integer"})),
                json!({"type": "number"}),
            )],
            relax_nullability: vec![],
        };
        let err = plan_evolution(&t(), &evo, &cols()).unwrap_err().to_string();
        assert!(err.contains("cannot widen column `id`"), "{err}");
        let to_text = SchemaEvolution {
            additions: vec![],
            widenings: vec![change(
                "name",
                Some(json!({"type": "integer"})),
                json!({"type": "string"}),
            )],
            relax_nullability: vec![],
        };
        assert!(plan_evolution(&t(), &to_text, &cols()).unwrap().is_empty());
    }
}
