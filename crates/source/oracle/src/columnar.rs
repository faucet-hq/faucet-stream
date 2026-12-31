//! The opt-in scalar columnar read (`columnar: true`, #1191), experimental.
//!
//! The shared decide / accumulate / demote machinery is
//! [`faucet_core::columnar::scalar`]; this module maps the statement's column
//! metadata onto it. A column is read into a scalar Arrow column only when its
//! Oracle type renders as exactly one JSON scalar shape through
//! [`faucet_common_oracle::column_to_json`], the decoder the row read uses, so
//! the batch equals the records the row path emits. A statement with any other
//! column (or `json_columns`) is read on rows as a whole; a cell that comes
//! out in another shape than its column's type demotes the rest of the
//! statement.
//!
//! The plan is made from the statement's `column_info()` in the reader thread,
//! before the first row is fetched, so the decision precedes the first page.

use faucet_common_oracle::oracle::sql_type::OracleType;
use faucet_common_oracle::{ExtractKind, Side, column_to_json, extract_kind, row_to_json};
use faucet_core::FaucetError;
use faucet_core::columnar::ScalarReadPage;
use faucet_core::columnar::scalar::{
    Cell, Demotion, Reason, ScalarKind, ScalarPager, ScalarSchema,
};
use serde_json::Value;

/// The scalar kind an Oracle column type has, or `None` when its values are
/// not one exact scalar shape (or the row path refuses the type, which the
/// row read then reports).
///
/// `NUMBER` is read as `Int64` only for a plain whole-number column
/// (`NUMBER(p, 0)`, `1 <= p <= 18`): precision 0, a fraction, a negative scale,
/// 19+ digits and `FLOAT` render as exact decimal text or as a number
/// depending on the value, so they read on rows. A `TIMESTAMP WITH [LOCAL]
/// TIME ZONE` reads on rows.
pub(crate) fn scalar_kind(ty: &OracleType) -> Option<ScalarKind> {
    Some(match extract_kind(ty).ok()? {
        ExtractKind::Number => match ty {
            OracleType::Number(precision, 0) if (1..=18).contains(precision) => ScalarKind::Int,
            _ => return None,
        },
        ExtractKind::Float => ScalarKind::Float,
        ExtractKind::Bool => ScalarKind::Bool,
        // Character data, base64 binary, ISO dates and timestamps, intervals.
        ExtractKind::Text
        | ExtractKind::Bytes
        | ExtractKind::Date
        | ExtractKind::Timestamp
        | ExtractKind::IntervalDs
        | ExtractKind::IntervalYm => ScalarKind::Text,
        ExtractKind::TimestampTz => return None,
    })
}

/// How a statement is read.
pub(crate) enum Start {
    /// Scalar batches, with the pager that builds them.
    Scalar(ScalarPager),
    /// The statement is read on rows.
    Rows(Reason),
}

/// Decide from the statement's described columns.
pub(crate) fn start(
    columns: &[faucet_common_oracle::oracle::ColumnInfo],
    json_columns: &[String],
    batch_size: usize,
) -> Start {
    if columns.is_empty() {
        return Start::Rows(Reason::EmptyColumns);
    }
    if !json_columns.is_empty() {
        return Start::Rows(Reason::UnsupportedType);
    }
    let mut names = Vec::with_capacity(columns.len());
    let mut kinds = Vec::with_capacity(columns.len());
    for c in columns {
        match scalar_kind(c.oracle_type()) {
            Some(kind) => kinds.push(kind),
            None => return Start::Rows(Reason::UnsupportedType),
        }
        names.push(c.name().to_string());
    }
    match ScalarSchema::new(names, kinds) {
        Some(schema) => Start::Scalar(ScalarPager::scalar(schema, batch_size)),
        None => Start::Rows(Reason::EmptyColumns),
    }
}

/// A decoded value in the shape the pager takes. Integers, booleans, text
/// and finite floats keep their own shape; anything else goes in as the value,
/// which the pager refuses (a demotion) when the column's kind cannot hold it.
fn cell_of(value: &Value) -> Cell<'_> {
    match value {
        Value::Null => Cell::Null,
        Value::Bool(b) => Cell::Bool(*b),
        Value::String(s) => Cell::Text(s),
        Value::Number(n) => match n.as_i64() {
            Some(i) => Cell::Int(i),
            None if n.is_f64() => n
                .as_f64()
                .map_or_else(|| Cell::Value(value.clone()), Cell::Float),
            None => Cell::Value(value.clone()),
        },
        other => Cell::Value(other.clone()),
    }
}

/// Decode one row and hand it to the pager: cell by cell while it builds
/// batches (the cells are the row path's own), as a record once it is rows.
/// Returns the page the row completed and the demotion it caused, if any.
pub(crate) fn feed_row(
    pager: &mut ScalarPager,
    row: &faucet_common_oracle::oracle::Row,
    json_columns: &[String],
) -> Result<(Option<ScalarReadPage>, Option<Demotion>), FaucetError> {
    if !pager.is_scalar() {
        let page = pager.push_record(row_to_json(row, json_columns, Side::Source)?)?;
        return Ok((page, None));
    }
    let mut demotion = None;
    for (idx, (info, v)) in row.column_info().iter().zip(row.sql_values()).enumerate() {
        let value = column_to_json(info, v, json_columns, Side::Source)?;
        demotion = demotion.or(pager.cell(idx, cell_of(&value))?);
    }
    Ok((pager.end_row()?, demotion))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn every_column_type_is_classified() {
        use ScalarKind::*;
        let cases = [
            (OracleType::Number(1, 0), Some(Int)),
            (OracleType::Number(10, 0), Some(Int)),
            (OracleType::Number(18, 0), Some(Int)),
            (OracleType::Number(19, 0), None),
            (OracleType::Number(38, 0), None),
            (OracleType::Number(0, 0), None),
            (OracleType::Number(10, 2), None),
            (OracleType::Number(10, -2), None),
            (OracleType::Number(0, -127), None),
            (OracleType::Float(126), None),
            (OracleType::Int64, None),
            (OracleType::UInt64, None),
            (OracleType::BinaryFloat, Some(Float)),
            (OracleType::BinaryDouble, Some(Float)),
            (OracleType::Boolean, Some(Bool)),
            (OracleType::Varchar2(10), Some(Text)),
            (OracleType::NVarchar2(10), Some(Text)),
            (OracleType::Char(2), Some(Text)),
            (OracleType::NChar(2), Some(Text)),
            (OracleType::Long, Some(Text)),
            (OracleType::CLOB, Some(Text)),
            (OracleType::NCLOB, Some(Text)),
            (OracleType::Rowid, Some(Text)),
            (OracleType::Xml, Some(Text)),
            (OracleType::Raw(16), Some(Text)),
            (OracleType::LongRaw, Some(Text)),
            (OracleType::BLOB, Some(Text)),
            (OracleType::Date, Some(Text)),
            (OracleType::Timestamp(6), Some(Text)),
            (OracleType::TimestampTZ(6), None),
            (OracleType::TimestampLTZ(6), None),
            (OracleType::IntervalDS(2, 6), Some(Text)),
            (OracleType::IntervalYM(2), Some(Text)),
            (OracleType::Json, None),
            (OracleType::BFILE, None),
        ];
        for (ty, want) in cases {
            assert_eq!(scalar_kind(&ty), want, "{ty}");
        }
    }

    #[test]
    fn cells_keep_their_shape() {
        assert!(matches!(cell_of(&json!(null)), Cell::Null));
        assert!(matches!(cell_of(&json!(true)), Cell::Bool(true)));
        assert!(matches!(cell_of(&json!("a")), Cell::Text("a")));
        assert!(matches!(cell_of(&json!(-7)), Cell::Int(-7)));
        assert!(matches!(cell_of(&json!(1.5)), Cell::Float(f) if f == 1.5));
        // An integer above i64 is neither an Int nor a Float: the pager decides.
        assert!(matches!(cell_of(&json!(u64::MAX)), Cell::Value(_)));
        assert!(matches!(cell_of(&json!({"a": 1})), Cell::Value(_)));
    }
}
