//! Pure SQL / payload builders for the Redshift sink.
//!
//! Everything here is I/O-free and unit-tested: the `COPY` statement, the
//! multi-row `INSERT` statement, and the CSV / JSONL serializers. Keeping them
//! pure means the exact SQL a live cluster receives is asserted in tests without
//! a database.

use crate::config::RedshiftCopyFormat;
use faucet_common_sql::dialects::Redshift;
use faucet_common_sql::{SqlDialect, TableTarget};
use faucet_core::FaucetError;
use serde_json::Value;

/// Quote one identifier (PostgreSQL-style double quotes).
fn quote_ident(name: &str) -> String {
    Redshift.quote_ident(name)
}

/// The engine target of an already-quoted table reference.
fn target(table_ref: &str) -> TableTarget {
    TableTarget::new(table_ref, table_ref)
}

/// Build a schema-qualified, quoted table reference (`"schema"."table"` or
/// `"table"`).
pub(crate) fn qualified_table_ref(schema: Option<&str>, table: &str) -> String {
    match schema {
        Some(s) => format!("{}.{}", quote_ident(s), quote_ident(table)),
        None => quote_ident(table),
    }
}

/// `CREATE TABLE IF NOT EXISTS` for an auto-created target (#580).
///
/// No DISTKEY or SORTKEY: faucet has no basis to choose either, and the wrong
/// choice is baked into the table and has to be migrated out. An operator who
/// cares defines the table and sets `create_table: false`.
pub(crate) fn build_create_table_sql(
    table_ref: &str,
    columns: &[faucet_core::PlannedColumn],
) -> String {
    Redshift
        .create_table_sql(&target(table_ref), columns, &[])
        .expect("redshift CREATE TABLE")
}

/// Render a value as a single-quoted SQL string literal, doubling interior
/// single quotes so it is injection-safe.
pub(crate) fn sql_string_literal(s: &str) -> String {
    Redshift.quote_literal(s)
}

/// The `s3://bucket/key` URI for a staged object.
pub(crate) fn s3_uri(bucket: &str, key: &str) -> String {
    format!("s3://{bucket}/{key}")
}

/// Build the Redshift `COPY` statement.
///
/// For JSONL the column list is omitted (`FORMAT AS JSON 'auto ignorecase'` maps by key
/// name); for CSV the destination column order is passed explicitly. `s3_path`,
/// `iam_role`, and `region` are emitted as escaped string literals.
pub(crate) fn copy_statement(
    table_ref: &str,
    columns: Option<&[String]>,
    s3_path: &str,
    iam_role: &str,
    region: Option<&str>,
    format: RedshiftCopyFormat,
) -> String {
    let col_clause = match (format, columns) {
        // CSV needs an explicit, ordered column list.
        (RedshiftCopyFormat::Csv, Some(cols)) if !cols.is_empty() => {
            let list = cols
                .iter()
                .map(|c| quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            format!(" ({list})")
        }
        _ => String::new(),
    };

    let format_clause = match format {
        // Redshift folds column names to lower case; `ignorecase` matches
        // `userId` to `userid` instead of loading NULL (SQL-18).
        RedshiftCopyFormat::Jsonl => "FORMAT AS JSON 'auto ignorecase'".to_string(),
        RedshiftCopyFormat::Csv => {
            format!("FORMAT AS CSV NULL AS {}", sql_string_literal(CSV_NULL))
        }
    };

    // Values render instants as RFC 3339 (`2024-05-01T10:00:00Z`) and dates
    // as ISO 8601; COPY's default formats (`YYYY-MM-DD HH:MI:SS`) reject the
    // `T` separator and the offset, so let COPY recognise them.
    let mut sql = format!(
        "COPY {table_ref}{col_clause} FROM {} IAM_ROLE {} {format_clause} \
         TIMEFORMAT 'auto' DATEFORMAT 'auto'",
        sql_string_literal(s3_path),
        sql_string_literal(iam_role),
    );
    if let Some(r) = region.filter(|r| !r.trim().is_empty()) {
        sql.push_str(&format!(" REGION {}", sql_string_literal(r)));
    }
    sql
}

/// A `COPY` manifest listing `keys` in `bucket`, every entry mandatory, so
/// one `COPY` loads them all or nothing.
pub(crate) fn manifest_body(bucket: &str, keys: &[String]) -> Vec<u8> {
    let entries: Vec<serde_json::Value> = keys
        .iter()
        .map(|k| serde_json::json!({"url": s3_uri(bucket, k), "mandatory": true}))
        .collect();
    serde_json::to_vec(&serde_json::json!({ "entries": entries })).unwrap_or_default()
}

/// Build a multi-row `INSERT INTO table (cols) VALUES ($1,$2),($3,$4)…`.
/// Placeholders are numbered `$1..=$(num_rows*columns.len())`.
pub(crate) fn insert_statement(
    table_ref: &str,
    columns: &[String],
    casts: &[Option<&str>],
    num_rows: usize,
) -> String {
    Redshift
        .insert_sql(table_ref, columns, casts, num_rows)
        .expect("redshift INSERT")
}

/// The value of `record`'s field for destination column `column`: the exact key
/// when present, else a key equal to it ignoring case. Redshift folds unquoted
/// (and, by default, quoted) identifiers to lower case, so a `userId` field
/// feeds the `userid` column (SQL-19). The per-record reference; the write
/// paths use [`FoldedColumns`].
#[cfg(test)]
pub(crate) fn field<'a>(
    obj: &'a serde_json::Map<String, Value>,
    column: &str,
) -> Option<&'a Value> {
    obj.get(column).or_else(|| {
        let folded = column.to_lowercase();
        obj.iter()
            .find(|(k, _)| k.to_lowercase() == folded)
            .map(|(_, v)| v)
    })
}

/// A page's destination columns with their lower-cased spellings, built once
/// per page: the field lookup for a record then costs one exact hit per
/// column, and one pass over the record's keys (never one per missing column)
/// when any column needs the case-insensitive match (SQL-SINK-L10). Lookup is
/// by Unicode `to_lowercase`, exactly [`field`]'s rule.
pub(crate) struct FoldedColumns<'c> {
    columns: &'c [String],
    folded: Vec<String>,
}

impl<'c> FoldedColumns<'c> {
    pub(crate) fn new(columns: &'c [String]) -> Self {
        Self {
            columns,
            folded: columns.iter().map(|c| c.to_lowercase()).collect(),
        }
    }

    /// `obj`'s value for each column, in column order; `cells(obj)[i]` is
    /// `field(obj, columns[i])`.
    pub(crate) fn cells<'a>(
        &self,
        obj: &'a serde_json::Map<String, Value>,
    ) -> Vec<Option<&'a Value>> {
        let mut alternate: Option<std::collections::HashMap<std::borrow::Cow<'a, str>, &'a Value>> =
            None;
        self.columns
            .iter()
            .zip(&self.folded)
            .map(|(column, folded)| {
                if let Some(v) = obj.get(column) {
                    return Some(v);
                }
                alternate
                    .get_or_insert_with(|| {
                        let mut map = std::collections::HashMap::with_capacity(obj.len());
                        for (k, v) in obj {
                            let key = if k.is_ascii() && !k.bytes().any(|b| b.is_ascii_uppercase())
                            {
                                std::borrow::Cow::Borrowed(k.as_str())
                            } else {
                                std::borrow::Cow::Owned(k.to_lowercase())
                            };
                            // The first key (in record order) wins, as the
                            // linear scan did.
                            map.entry(key).or_insert(v);
                        }
                        map
                    })
                    .get(folded.as_str())
                    .copied()
            })
            .collect()
    }

    /// Whether `record` (a JSON object) carries a value for at least one column.
    pub(crate) fn shares_a_column(&self, record: &Value) -> bool {
        record
            .as_object()
            .is_some_and(|o| self.cells(o).iter().any(Option::is_some))
    }
}

/// Record fields (first-seen order) with no column in `known`
/// (lower-cased names), compared ignoring case as Redshift folds identifiers.
pub(crate) fn missing_fields(
    records: &[Value],
    known: &std::collections::HashSet<String>,
) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for key in records
        .iter()
        .filter_map(Value::as_object)
        .flat_map(|o| o.keys())
    {
        let folded = key.to_lowercase();
        if !known.contains(&folded) && seen.insert(folded) {
            out.push(key.clone());
        }
    }
    out
}

/// `ALTER TABLE … ADD COLUMN` for a field first seen after the table existed,
/// typed like an auto-created column.
pub(crate) fn add_column_sql(table_ref: &str, column: &faucet_core::PlannedColumn) -> String {
    Redshift
        .add_column_sql(&target(table_ref), &column.name, column.base_type)
        .expect("redshift ADD COLUMN")
}

/// The set of destination columns present in at least one record, preserving
/// the destination's declared order.
pub(crate) fn columns_present<'a>(
    records: &[Value],
    table_columns: &'a [String],
) -> Vec<&'a String> {
    let folded = FoldedColumns::new(table_columns);
    let mut seen = vec![false; table_columns.len()];
    for obj in records.iter().filter_map(Value::as_object) {
        if seen.iter().all(|s| *s) {
            break;
        }
        for (i, cell) in folded.cells(obj).into_iter().enumerate() {
            seen[i] |= cell.is_some();
        }
    }
    table_columns
        .iter()
        .zip(seen)
        .filter_map(|(c, s)| s.then_some(c))
        .collect()
}

/// Whether `record` (a JSON object) has at least one key matching a column in
/// `present`. A record that shares no column with the table carries nothing for
/// this destination; binding it would emit an all-NULL row, so the INSERT path
/// skips it (#466 L1). A non-object never shares a column.
#[cfg(test)]
pub(crate) fn shares_a_column(record: &Value, present: &[String]) -> bool {
    FoldedColumns::new(present).shares_a_column(record)
}

/// Serialize records as newline-delimited JSON (JSONL) bytes for `FORMAT AS
/// JSON 'auto ignorecase'`.
pub(crate) fn serialize_jsonl(records: &[Value]) -> Result<Vec<u8>, FaucetError> {
    let mut buf = Vec::new();
    for record in records {
        let line = serde_json::to_vec(record)
            .map_err(|e| FaucetError::Sink(format!("redshift: JSON serialization failed: {e}")))?;
        buf.extend_from_slice(&line);
        buf.push(b'\n');
    }
    Ok(buf)
}

/// The CSV cell that loads as SQL NULL (`NULL AS` in the CSV `COPY`); plain
/// text so no string-literal escaping applies. A string with this text is
/// quoted, so it loads as the text, not as NULL.
pub(crate) const CSV_NULL: &str = "__FAUCET_NULL__";

/// Render one CSV cell from a JSON value (RFC-4180 quoting). NULL is the
/// unquoted [`CSV_NULL`] marker and an empty string is `""`, so the two stay
/// distinct (an unquoted empty field would load as an empty string).
fn csv_cell(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => CSV_NULL.to_string(),
        Some(Value::String(s)) if s.is_empty() || s == CSV_NULL => {
            format!("\"{}\"", s.replace('"', "\"\""))
        }
        Some(Value::String(s)) => quote_csv(s),
        Some(Value::Bool(b)) => b.to_string(),
        Some(Value::Number(n)) => n.to_string(),
        // Arrays/objects have no scalar form — emit their JSON text, quoted.
        Some(other) => quote_csv(&other.to_string()),
    }
}

/// RFC-4180 field quoting: wrap in double quotes and double interior quotes when
/// the field contains a comma, quote, CR, or LF.
fn quote_csv(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

/// Serialize records as CSV, one row per record, columns in the given order.
pub(crate) fn serialize_csv(records: &[Value], columns: &[String]) -> Result<Vec<u8>, FaucetError> {
    let mut buf = String::new();
    let folded = FoldedColumns::new(columns);
    for record in records {
        let obj = record.as_object().ok_or_else(|| {
            FaucetError::Sink("redshift: CSV requires JSON object records".into())
        })?;
        let cells: Vec<String> = folded.cells(obj).into_iter().map(csv_cell).collect();
        buf.push_str(&cells.join(","));
        buf.push('\n');
    }
    Ok(buf.into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn fields_match_columns_ignoring_case() {
        let rec = json!({"userId": 1, "user_name": "a", "Exact": 1, "exact": 2});
        let obj = rec.as_object().unwrap();
        assert_eq!(field(obj, "userid"), Some(&json!(1)));
        assert_eq!(field(obj, "USER_NAME"), Some(&json!("a")));
        assert_eq!(field(obj, "exact"), Some(&json!(2)), "an exact key wins");
        assert_eq!(field(obj, "missing"), None);

        let cols = vec!["userid".to_string(), "user_name".to_string()];
        let records = vec![json!({"userId": 7, "User_Name": "x,y"})];
        assert_eq!(columns_present(&records, &cols).len(), 2);
        assert!(shares_a_column(&records[0], &cols));
        assert_eq!(
            String::from_utf8(serialize_csv(&records, &cols).unwrap()).unwrap(),
            "7,\"x,y\"\n"
        );
    }

    /// SQL-SINK-L10: the per-page index finds exactly what the per-cell linear
    /// `field` finds, over generated records with mixed-case, Unicode and
    /// case-colliding keys (the first colliding key wins, an exact key wins).
    #[test]
    fn folded_columns_equal_the_per_cell_lookup() {
        let keys = [
            "id", "ID", "Id", "userId", "userid", "USERID", "Straße", "STRASSE", "straße", "ΣΑΣ",
            "σας", "ς", "İx", "i̇x", "other", "Other", "a b", "A B",
        ];
        let cols: Vec<String> = [
            "id", "userid", "straße", "σας", "ix", "other", "a b", "none",
        ]
        .iter()
        .map(|c| c.to_string())
        .collect();
        let folded = FoldedColumns::new(&cols);
        let mut seed = 0xDEAD_BEEF_CAFE_F00Du64;
        let mut next = move |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        for _ in 0..500 {
            let mut m = serde_json::Map::new();
            for i in 0..next(8) {
                m.insert(keys[next(keys.len())].to_string(), json!(i));
            }
            let want: Vec<Option<&Value>> = cols.iter().map(|c| field(&m, c)).collect();
            assert_eq!(folded.cells(&m), want, "{m:?}");
        }
    }

    #[test]
    fn missing_fields_and_add_column() {
        let known: std::collections::HashSet<String> = ["id".to_string()].into();
        let recs = vec![
            json!({"ID": 1, "Extra": "x"}),
            json!({"extra": 2, "n": 1.5}),
            json!(3),
        ];
        assert_eq!(missing_fields(&recs, &known), vec!["Extra", "n"]);
        let planned = faucet_core::plan_columns(&recs[1..2]).unwrap();
        let n = planned.iter().find(|c| c.name == "n").unwrap();
        assert_eq!(
            add_column_sql("\"t\"", n),
            "ALTER TABLE \"t\" ADD COLUMN \"n\" DOUBLE PRECISION"
        );
    }

    #[test]
    fn table_ref_qualified_and_bare() {
        assert_eq!(qualified_table_ref(None, "events"), "\"events\"");
        assert_eq!(
            qualified_table_ref(Some("analytics"), "events"),
            "\"analytics\".\"events\""
        );
    }

    #[test]
    fn table_ref_escapes_quotes() {
        assert_eq!(
            qualified_table_ref(Some("we\"ird"), "ta\"ble"),
            "\"we\"\"ird\".\"ta\"\"ble\""
        );
    }

    #[test]
    fn a_manifest_lists_every_part_as_mandatory() {
        let body = manifest_body("b", &["p/1.jsonl".into(), "p/2.jsonl".into()]);
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"entries": [
                {"url": "s3://b/p/1.jsonl", "mandatory": true},
                {"url": "s3://b/p/2.jsonl", "mandatory": true},
            ]})
        );
    }

    #[test]
    fn string_literal_doubles_single_quotes() {
        assert_eq!(sql_string_literal("a'b"), "'a''b'");
        assert_eq!(sql_string_literal("plain"), "'plain'");
    }

    #[test]
    fn string_literal_doubles_backslashes() {
        assert_eq!(sql_string_literal("imports/a\\'b/"), "'imports/a\\\\''b/'");
    }

    #[test]
    fn copy_jsonl_omits_columns_and_uses_json_auto() {
        let sql = copy_statement(
            "\"public\".\"events\"",
            Some(&["id".into(), "name".into()]),
            "s3://bucket/staging/abc.jsonl",
            "arn:aws:iam::123:role/redshift",
            None,
            RedshiftCopyFormat::Jsonl,
        );
        assert_eq!(
            sql,
            "COPY \"public\".\"events\" FROM 's3://bucket/staging/abc.jsonl' \
             IAM_ROLE 'arn:aws:iam::123:role/redshift' FORMAT AS JSON 'auto ignorecase' \
             TIMEFORMAT 'auto' DATEFORMAT 'auto'"
        );
    }

    #[test]
    fn copy_csv_includes_ordered_columns() {
        let sql = copy_statement(
            "\"events\"",
            Some(&["id".into(), "name".into()]),
            "s3://b/k.csv",
            "arn:role",
            Some("us-east-1"),
            RedshiftCopyFormat::Csv,
        );
        assert_eq!(
            sql,
            "COPY \"events\" (\"id\", \"name\") FROM 's3://b/k.csv' IAM_ROLE 'arn:role' \
             FORMAT AS CSV NULL AS '__FAUCET_NULL__' TIMEFORMAT 'auto' DATEFORMAT 'auto' \
             REGION 'us-east-1'"
        );
    }

    #[test]
    fn copy_escapes_injection_in_role_and_path() {
        let sql = copy_statement(
            "\"t\"",
            None,
            "s3://b/k'; DROP TABLE t;--.jsonl",
            "arn'evil",
            None,
            RedshiftCopyFormat::Jsonl,
        );
        assert!(sql.contains("'s3://b/k''; DROP TABLE t;--.jsonl'"));
        assert!(sql.contains("IAM_ROLE 'arn''evil'"));
    }

    #[test]
    fn s3_uri_joins_bucket_and_key() {
        assert_eq!(
            s3_uri("my-bucket", "prefix/obj.jsonl"),
            "s3://my-bucket/prefix/obj.jsonl"
        );
    }

    #[test]
    fn insert_statement_numbers_placeholders_per_row() {
        let sql = insert_statement("\"t\"", &["a".into(), "b".into()], &[], 2);
        assert_eq!(
            sql,
            "INSERT INTO \"t\" (\"a\", \"b\") VALUES ($1, $2), ($3, $4)"
        );
    }

    #[test]
    fn insert_statement_single_row() {
        let sql = insert_statement("\"t\"", &["a".into()], &[Some("numeric(10,2)")], 1);
        assert_eq!(sql, "INSERT INTO \"t\" (\"a\") VALUES ($1::numeric(10,2))");
    }

    #[test]
    fn columns_present_is_union_in_table_order() {
        let table = vec!["id".to_string(), "name".to_string(), "email".to_string()];
        let records = vec![json!({"id": 1, "email": "a@b.c"}), json!({"name": "Bob"})];
        let present = columns_present(&records, &table);
        assert_eq!(
            present.into_iter().cloned().collect::<Vec<_>>(),
            vec!["id".to_string(), "name".to_string(), "email".to_string()]
        );
    }

    #[test]
    fn shares_a_column_detects_overlap_and_its_absence() {
        let cols = vec!["id".to_string(), "name".to_string()];
        assert!(shares_a_column(&json!({"id": 1}), &cols));
        assert!(shares_a_column(&json!({"name": "x", "extra": 9}), &cols));
        // No overlap → skipped (would otherwise be an all-NULL row, #466 L1).
        assert!(!shares_a_column(&json!({"unrelated": 1}), &cols));
        assert!(!shares_a_column(&json!({}), &cols));
        // A non-object never shares a column.
        assert!(!shares_a_column(&json!(42), &cols));
        assert!(!shares_a_column(&json!(null), &cols));
    }

    #[test]
    fn columns_present_drops_absent_columns() {
        let table = vec!["id".to_string(), "unused".to_string()];
        let records = vec![json!({"id": 1})];
        let present = columns_present(&records, &table);
        assert_eq!(present, vec![&"id".to_string()]);
    }

    #[test]
    fn serialize_jsonl_is_newline_delimited() {
        let out = serialize_jsonl(&[json!({"id": 1}), json!({"id": 2})]).unwrap();
        let text = String::from_utf8(out).unwrap();
        let lines: Vec<&str> = text.trim().split('\n').collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(
            serde_json::from_str::<Value>(lines[0]).unwrap()["id"],
            json!(1)
        );
    }

    #[test]
    fn serialize_csv_orders_columns_and_quotes() {
        let cols = vec!["id".to_string(), "note".to_string()];
        let records = vec![
            json!({"id": 1, "note": "hello, world"}),
            json!({"id": 2, "note": "quote\"inside"}),
            json!({"id": 3}), // missing note → the NULL marker
        ];
        let out = serialize_csv(&records, &cols).unwrap();
        let text = String::from_utf8(out).unwrap();
        let lines: Vec<&str> = text.trim_end().split('\n').collect();
        assert_eq!(lines[0], "1,\"hello, world\"");
        assert_eq!(lines[1], "2,\"quote\"\"inside\"");
        assert_eq!(lines[2], "3,__FAUCET_NULL__");
    }

    #[test]
    fn serialize_csv_renders_scalar_types() {
        let cols = vec!["b".to_string(), "n".to_string(), "nul".to_string()];
        let out = serialize_csv(&[json!({"b": true, "n": 4.5, "nul": null})], &cols).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "true,4.5,__FAUCET_NULL__\n"
        );
    }

    #[test]
    fn serialize_csv_keeps_null_and_empty_string_distinct() {
        let cols = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let out = serialize_csv(&[json!({"a": null, "b": "", "c": CSV_NULL})], &cols).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "__FAUCET_NULL__,\"\",\"__FAUCET_NULL__\"\n"
        );
    }

    #[test]
    fn serialize_csv_rejects_non_object() {
        assert!(serialize_csv(&[json!(5)], &["a".to_string()]).is_err());
    }

    #[test]
    fn create_table_sql_maps_each_inferred_type() {
        let cols = faucet_core::plan_columns(&[serde_json::json!({
            "id": 1, "name": "a", "amount": 1.5, "ok": true, "meta": {"k": 1}
        })])
        .expect("a plan");
        let sql = build_create_table_sql(r#""public"."events""#, &cols);
        assert!(sql.contains(r#""id" BIGINT"#), "{sql}");
        assert!(sql.contains(r#""name" VARCHAR(65535)"#), "{sql}");
        assert!(sql.contains(r#""amount" DOUBLE PRECISION"#), "{sql}");
        assert!(sql.contains(r#""ok" BOOLEAN"#), "{sql}");
        // Redshift has no JSON type; nested values land as the text the
        // writer already serialises them to.
        assert!(sql.contains(r#""meta" VARCHAR(65535)"#), "{sql}");
        assert!(sql.contains("IF NOT EXISTS"), "{sql}");
    }

    #[test]
    fn create_table_sql_picks_no_distkey_or_sortkey() {
        // Guessing either bakes a bad physical layout into the table that an
        // operator then has to migrate out of (#580).
        let cols = faucet_core::plan_columns(&[serde_json::json!({ "id": 1 })]).expect("plan");
        let sql = build_create_table_sql(r#""t""#, &cols);
        assert!(!sql.to_uppercase().contains("DISTKEY"), "{sql}");
        assert!(!sql.to_uppercase().contains("SORTKEY"), "{sql}");
    }
}
