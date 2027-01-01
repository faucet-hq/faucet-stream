//! The opt-in scalar columnar read (`columnar: true`, #1191).
//!
//! The shared decide / accumulate / demote machinery is
//! [`faucet_core::columnar::scalar`]; this module maps the result's column
//! types onto it. The one cell decoder ([`SpannerJson`], the one
//! [`row_to_json`] also uses) feeds both the row path and the batch, so a batch
//! only ever holds what the row path would have emitted for the same cell. A
//! result with any column whose cells are not exactly one JSON scalar shape is
//! read on rows as a whole, and a cell of an unexpected shape demotes the rest
//! of the statement.

use faucet_common_spanner::decode::{SpannerJson, row_to_json};
use faucet_core::columnar::ScalarReadPage;
use faucet_core::columnar::scalar::{
    Cell, Demotion, Reason, ScalarKind, ScalarPager, ScalarSchema,
};
use faucet_core::{CallContext, FaucetError};
use gcloud_googleapis::spanner::v1::TypeCode;
use gcloud_googleapis::spanner::v1::struct_type::Field;
use gcloud_spanner::row::Row;
use serde_json::Value;

use crate::stream::decode_error;

/// The scalar kind a Spanner type code has, or `None` when its cells are not
/// exactly one scalar shape (the statement is then read on rows).
///
/// An exhaustive match over [`TypeCode`]: `JSON`, `ARRAY` and `STRUCT` render
/// as nested JSON, and an unspecified type has no decoder to rely on.
pub(crate) fn scalar_kind(code: TypeCode) -> Option<ScalarKind> {
    match code {
        TypeCode::Bool => Some(ScalarKind::Bool),
        TypeCode::Int64 | TypeCode::Enum => Some(ScalarKind::Int),
        TypeCode::Float64 | TypeCode::Float32 => Some(ScalarKind::Float),
        TypeCode::String
        | TypeCode::Timestamp
        | TypeCode::Date
        | TypeCode::Numeric
        | TypeCode::Uuid
        | TypeCode::Interval
        | TypeCode::Bytes
        | TypeCode::Proto => Some(ScalarKind::Text),
        TypeCode::Json | TypeCode::Array | TypeCode::Struct | TypeCode::Unspecified => None,
    }
}

fn field_kind(field: &Field) -> Option<ScalarKind> {
    let code = field
        .r#type
        .as_ref()
        .and_then(|t| TypeCode::try_from(t.code).ok())
        .unwrap_or(TypeCode::Unspecified);
    scalar_kind(code)
}

/// How a statement is read.
pub(crate) enum Start {
    /// Scalar batches, with the pager that builds them.
    Scalar(ScalarPager),
    /// The statement is read on rows.
    Rows(Reason),
}

/// Decide from the result's column metadata (before any row is decoded).
pub(crate) fn start(fields: &[Field], batch_size: usize) -> Start {
    // An unnamed column is refused by the row path with its own error; reading
    // on rows reproduces it.
    if fields.is_empty() || fields.iter().any(|f| f.name.is_empty()) {
        return Start::Rows(Reason::EmptyColumns);
    }
    let mut kinds = Vec::with_capacity(fields.len());
    for field in fields {
        match field_kind(field) {
            Some(kind) => kinds.push(kind),
            None => return Start::Rows(Reason::UnsupportedType),
        }
    }
    let names = fields.iter().map(|f| f.name.clone()).collect();
    match ScalarSchema::new(names, kinds) {
        Some(schema) => Start::Scalar(ScalarPager::scalar(schema, batch_size)),
        // Duplicate names are refused by the row path with its own error.
        None => Start::Rows(Reason::EmptyColumns),
    }
}

/// Count and log a scalar read served on rows.
pub(crate) fn note_fallback(calls: &CallContext, reason: Reason, detail: &str) {
    calls.scalar_fallback(reason.as_str());
    faucet_core::columnar::scalar::log_fallback_once(calls, "spanner", reason, detail);
}

/// Count and log the one demotion of a statement's read.
fn note_demotion(calls: &CallContext, demotion: Option<Demotion>) {
    if let Some(d) = demotion {
        calls.scalar_fallback(d.reason.as_str());
        tracing::info!(
            row = d.row,
            column = %d.column,
            reason = d.reason.as_str(),
            "Spanner columnar read demoted to rows for the rest of the statement"
        );
    }
}

/// The state of one scalar read, decided from the result's columns.
pub(crate) struct ScalarState {
    pager: ScalarPager,
}

impl ScalarState {
    pub(crate) fn new(fields: &[Field], batch_size: usize, calls: &CallContext) -> Self {
        let pager = match start(fields, batch_size) {
            Start::Scalar(pager) => pager,
            Start::Rows(reason) => {
                note_fallback(
                    calls,
                    reason,
                    "the result has a column with no exact scalar kind",
                );
                ScalarPager::rows(batch_size)
            }
        };
        Self { pager }
    }

    /// Feed one result row. Returns a page when the row completed one.
    pub(crate) fn row(
        &mut self,
        row: &Row,
        fields: &[Field],
        calls: &CallContext,
    ) -> Result<Option<ScalarReadPage>, FaucetError> {
        if !self.pager.is_scalar() {
            // Rows from the start, or demoted: the row path's own record.
            let record = row_to_json(row, fields).map_err(decode_error)?;
            return self.pager.push_record(record);
        }
        let mut demotion = None;
        for idx in 0..fields.len() {
            let SpannerJson(value) = row.column::<SpannerJson>(idx).map_err(decode_error)?;
            let step = match value {
                Value::String(text) => self.pager.cell(idx, Cell::Text(&text))?,
                other => self.pager.cell(idx, Cell::Value(other))?,
            };
            demotion = demotion.or(step);
        }
        note_demotion(calls, demotion);
        self.pager.end_row()
    }

    /// The statement ended: the final partial page, if any.
    pub(crate) fn finish(&mut self) -> Result<Option<ScalarReadPage>, FaucetError> {
        self.pager.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gcloud_googleapis::spanner::v1::Type;

    fn field(name: &str, code: TypeCode) -> Field {
        Field {
            name: name.into(),
            r#type: Some(Type {
                code: code.into(),
                ..Default::default()
            }),
        }
    }

    /// Every type code has a decision; the table is pinned.
    #[test]
    fn every_type_code_has_a_decision() {
        use ScalarKind::{Bool, Float, Int, Text};
        let table = [
            (TypeCode::Bool, Some(Bool)),
            (TypeCode::Int64, Some(Int)),
            (TypeCode::Enum, Some(Int)),
            (TypeCode::Float64, Some(Float)),
            (TypeCode::Float32, Some(Float)),
            (TypeCode::String, Some(Text)),
            (TypeCode::Timestamp, Some(Text)),
            (TypeCode::Date, Some(Text)),
            (TypeCode::Numeric, Some(Text)),
            (TypeCode::Uuid, Some(Text)),
            (TypeCode::Interval, Some(Text)),
            (TypeCode::Bytes, Some(Text)),
            (TypeCode::Proto, Some(Text)),
            (TypeCode::Json, None),
            (TypeCode::Array, None),
            (TypeCode::Struct, None),
            (TypeCode::Unspecified, None),
        ];
        for (code, kind) in table {
            assert_eq!(scalar_kind(code), kind, "{code:?}");
        }
    }

    #[test]
    fn a_scalar_result_starts_as_batches() {
        let fields = [field("id", TypeCode::Int64), field("s", TypeCode::String)];
        match start(&fields, 10) {
            Start::Scalar(pager) => assert!(pager.is_scalar()),
            Start::Rows(r) => panic!("expected scalar, got rows ({})", r.as_str()),
        }
    }

    #[test]
    fn nested_unnamed_duplicate_and_empty_results_start_as_rows() {
        let rows_reason = |fields: &[Field]| match start(fields, 10) {
            Start::Rows(r) => r,
            Start::Scalar(_) => panic!("expected rows"),
        };
        assert_eq!(
            rows_reason(&[field("id", TypeCode::Int64), field("j", TypeCode::Json)]),
            Reason::UnsupportedType
        );
        assert_eq!(
            rows_reason(&[field("a", TypeCode::Array)]),
            Reason::UnsupportedType
        );
        assert_eq!(
            rows_reason(&[field("s", TypeCode::Struct)]),
            Reason::UnsupportedType
        );
        assert_eq!(
            rows_reason(&[Field {
                name: "x".into(),
                r#type: None
            }]),
            Reason::UnsupportedType
        );
        assert_eq!(
            rows_reason(&[field("", TypeCode::Int64)]),
            Reason::EmptyColumns
        );
        assert_eq!(
            rows_reason(&[field("a", TypeCode::Int64), field("a", TypeCode::Int64)]),
            Reason::EmptyColumns
        );
        assert_eq!(rows_reason(&[]), Reason::EmptyColumns);
    }

    #[test]
    fn column_names_differing_by_case_are_distinct_columns() {
        let fields = [field("A", TypeCode::Int64), field("a", TypeCode::Int64)];
        assert!(matches!(start(&fields, 10), Start::Scalar(_)));
    }
}
