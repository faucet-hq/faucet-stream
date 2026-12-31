//! The opt-in scalar columnar read (`columnar: true`, #1191).
//!
//! The shared decide / accumulate / demote machinery is
//! [`faucet_core::columnar::scalar`]; this module maps the statement's
//! described result shape onto it. A column is read into a scalar Arrow
//! column only when its SQL Server type renders as exactly one JSON scalar
//! shape through [`cell_value`], the decoder the row read uses, so the batch
//! equals the records the row path emits. A statement SQL Server could not
//! describe, or with any other column, is read on rows as a whole; a cell that
//! comes out in another shape than its column's type demotes the rest of the
//! statement.

use crate::convert::cell_value;
use crate::money::DescribedColumn;
use faucet_core::FaucetError;
use faucet_core::columnar::scalar::{
    Cell, Demotion, Reason, ScalarKind, ScalarPager, ScalarSchema,
};
use tiberius::{ColumnData, Row};

/// The scalar kind a described `system_type_name` has, or `None` when its
/// values are not one scalar shape (or the type is not known here). The type
/// is a string, so the match cannot be exhaustive: `None` is the rule for
/// anything not listed, and `every_type_name_is_classified` pins the table.
pub(crate) fn scalar_kind(system_type_name: &str) -> Option<ScalarKind> {
    let lower = system_type_name.trim().to_ascii_lowercase();
    let base = lower.split('(').next().unwrap_or("").trim();
    Some(match base {
        "tinyint" | "smallint" | "int" | "bigint" => ScalarKind::Int,
        "bit" => ScalarKind::Bool,
        "float" | "real" => ScalarKind::Float,
        // Exact decimals render as text at their scale; MONEY renders as exact
        // text whether the query was cast to DECIMAL(19,4) or not.
        "decimal" | "numeric" | "money" | "smallmoney" => ScalarKind::Text,
        "char" | "varchar" | "nchar" | "nvarchar" | "text" | "ntext" | "xml"
        | "uniqueidentifier" => ScalarKind::Text,
        // Base64 text.
        "binary" | "varbinary" | "image" | "timestamp" | "rowversion" => ScalarKind::Text,
        // Rendered by the temporal decoder as ISO text.
        "date" | "time" | "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset" => {
            ScalarKind::Text
        }
        // sql_variant, hierarchyid, geography, geometry, json, vector and any
        // type this table does not know.
        _ => return None,
    })
}

/// How a statement is read.
pub(crate) enum Start {
    /// Scalar batches, with the pager that builds them.
    Scalar(ScalarPager),
    /// The statement is read on rows.
    Rows(Reason),
}

/// Decide from the statement's described columns, checked against the first
/// row's own columns (the row is what the decoder reads).
pub(crate) fn start(described: Option<&[DescribedColumn]>, row: &Row, batch_size: usize) -> Start {
    let Some(described) = described else {
        return Start::Rows(Reason::DescribeFailed);
    };
    if described.is_empty() {
        return Start::Rows(Reason::EmptyColumns);
    }
    let actual = row.columns();
    if actual.len() != described.len() {
        return Start::Rows(Reason::Backend);
    }
    let mut names = Vec::with_capacity(described.len());
    let mut kinds = Vec::with_capacity(described.len());
    for (d, a) in described.iter().zip(actual) {
        if d.name.as_deref() != Some(a.name()) {
            return Start::Rows(Reason::Backend);
        }
        match d.type_name.as_deref().and_then(scalar_kind) {
            Some(kind) => kinds.push(kind),
            None => return Start::Rows(Reason::UnsupportedType),
        }
        names.push(a.name().to_string());
    }
    match ScalarSchema::new(names, kinds) {
        Some(schema) => Start::Scalar(ScalarPager::scalar(schema, batch_size)),
        None => Start::Rows(Reason::EmptyColumns),
    }
}

/// Feed one row's cells to the pager (scalar mode, or the remainder of a row
/// whose cell demoted it) and return the first demotion, if any. The caller
/// completes the row with [`ScalarPager::end_row`].
pub(crate) fn feed_row(
    pager: &mut ScalarPager,
    row: &Row,
) -> Result<Option<Demotion>, FaucetError> {
    let mut demotion = None;
    for (idx, (col, data)) in row.cells().enumerate() {
        // Integers, bits and text are handed over as they are (text borrowed
        // from the row, no allocation): `cell_value` would render the same
        // value. Everything else, floats (non-finite counted once, stored as
        // null), money, decimals, temporal values, goes through it.
        let cell = match data {
            ColumnData::U8(Some(n)) => Cell::Int(i64::from(*n)),
            ColumnData::I16(Some(n)) => Cell::Int(i64::from(*n)),
            ColumnData::I32(Some(n)) => Cell::Int(i64::from(*n)),
            ColumnData::I64(Some(n)) => Cell::Int(*n),
            ColumnData::Bit(Some(b)) => Cell::Bool(*b),
            ColumnData::String(Some(s)) => Cell::Text(s),
            ColumnData::U8(None)
            | ColumnData::I16(None)
            | ColumnData::I32(None)
            | ColumnData::I64(None)
            | ColumnData::Bit(None)
            | ColumnData::String(None) => Cell::Null,
            _ => Cell::Value(cell_value(row, idx, col, data)?),
        };
        demotion = demotion.or(pager.cell(idx, cell)?);
    }
    Ok(demotion)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_type_name_is_classified() {
        for t in ["tinyint", "smallint", "int", "bigint", " INT "] {
            assert_eq!(scalar_kind(t), Some(ScalarKind::Int), "{t}");
        }
        assert_eq!(scalar_kind("bit"), Some(ScalarKind::Bool));
        for t in ["float", "real", "float(53)"] {
            assert_eq!(scalar_kind(t), Some(ScalarKind::Float), "{t}");
        }
        for t in [
            "decimal(18,2)",
            "numeric(38,0)",
            "money",
            "smallmoney",
            "char(3)",
            "varchar(max)",
            "nchar(2)",
            "nvarchar(50)",
            "text",
            "ntext",
            "xml",
            "uniqueidentifier",
            "binary(4)",
            "varbinary(max)",
            "image",
            "timestamp",
            "date",
            "time(7)",
            "datetime",
            "datetime2(7)",
            "smalldatetime",
            "datetimeoffset(7)",
        ] {
            assert_eq!(scalar_kind(t), Some(ScalarKind::Text), "{t}");
        }
        for t in [
            "sql_variant",
            "hierarchyid",
            "geography",
            "geometry",
            "json",
            "vector(3)",
            "somethingnew",
            "",
        ] {
            assert_eq!(scalar_kind(t), None, "{t}");
        }
    }
}
