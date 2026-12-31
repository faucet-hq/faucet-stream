//! The opt-in scalar columnar read (`columnar: true`, #1191).
//!
//! The shared decide / accumulate / demote machinery is
//! [`faucet_core::columnar::scalar`]; this module maps the manifest's column
//! types onto it. The one cell decoder ([`decode_cell`]) feeds both the row
//! path and the batch, so a batch only ever holds what the row path would have
//! emitted for the same cell. A result with any column whose cells are not
//! exactly one JSON scalar shape is read on rows as a whole, and a cell of an
//! unexpected shape demotes the rest of the statement.
//!
//! Everything here is verified against canned Statement Execution API
//! responses (the service has no local emulator): it proves the decoders agree,
//! not the real service's typing.

use crate::convert::{
    ColumnInfo, TypeKind, check_row_width, decode_cell, kind_of_type, row_into_json,
};
use faucet_core::columnar::ScalarReadPage;
use faucet_core::columnar::scalar::{
    Cell, Demotion, Reason, ScalarKind, ScalarPager, ScalarSchema,
};
use faucet_core::{CallContext, FaucetError};
use serde_json::Value;

/// The scalar kind a column type has, or `None` when its cells are not exactly
/// one scalar shape (the statement is then read on rows).
///
/// An exhaustive match over [`TypeKind`], the table the row decoder also uses:
/// `ARRAY` / `MAP` / `STRUCT` render as nested JSON and a type the connector
/// does not know is not claimed.
pub(crate) fn scalar_kind(type_name: &str) -> Option<ScalarKind> {
    match kind_of_type(type_name) {
        TypeKind::Bool => Some(ScalarKind::Bool),
        TypeKind::Int => Some(ScalarKind::Int),
        TypeKind::Float => Some(ScalarKind::Float),
        TypeKind::Text => Some(ScalarKind::Text),
        TypeKind::Nested | TypeKind::Unknown => None,
    }
}

/// How a statement is read.
pub(crate) enum Start {
    /// Scalar batches, with the pager that builds them.
    Scalar(ScalarPager),
    /// The statement is read on rows.
    Rows(Reason),
}

/// Decide from the result's columns (before any row is decoded).
pub(crate) fn start(columns: &[ColumnInfo], batch_size: usize) -> Start {
    if columns.is_empty() {
        return Start::Rows(Reason::EmptyColumns);
    }
    let mut kinds = Vec::with_capacity(columns.len());
    for col in columns {
        match scalar_kind(&col.type_name) {
            Some(kind) => kinds.push(kind),
            None => return Start::Rows(Reason::UnsupportedType),
        }
    }
    let names = columns.iter().map(|c| c.name.clone()).collect();
    match ScalarSchema::new(names, kinds) {
        Some(schema) => Start::Scalar(ScalarPager::scalar(schema, batch_size)),
        // Duplicate names are refused by the row path with its own error.
        None => Start::Rows(Reason::EmptyColumns),
    }
}

/// Count and log a scalar read served on rows.
pub(crate) fn note_fallback(calls: &CallContext, reason: Reason, detail: &str) {
    calls.scalar_fallback(reason.as_str());
    faucet_core::columnar::scalar::log_fallback_once("databricks", reason, detail);
}

/// Count and log the one demotion of a statement's read.
fn note_demotion(calls: &CallContext, demotion: Option<Demotion>) {
    if let Some(d) = demotion {
        calls.scalar_fallback(d.reason.as_str());
        tracing::info!(
            row = d.row,
            column = %d.column,
            reason = d.reason.as_str(),
            "Databricks columnar read demoted to rows for the rest of the statement"
        );
    }
}

/// The state of one scalar read, decided from the result's columns.
pub(crate) struct ScalarState {
    pager: ScalarPager,
}

impl ScalarState {
    pub(crate) fn new(columns: &[ColumnInfo], batch_size: usize, calls: &CallContext) -> Self {
        let pager = match start(columns, batch_size) {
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
        row: Vec<Value>,
        columns: &[ColumnInfo],
        index: usize,
        calls: &CallContext,
    ) -> Result<Option<ScalarReadPage>, FaucetError> {
        check_row_width(row.len(), columns.len(), index)?;
        if !self.pager.is_scalar() {
            // Rows from the start, or demoted: the row path's own record.
            return self.pager.push_record(row_into_json(row, columns));
        }
        let mut demotion = None;
        for (idx, (cell, col)) in row.into_iter().zip(columns).enumerate() {
            let step = match decode_cell(Some(cell), &col.type_name) {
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

    #[test]
    fn kinds_follow_the_row_decoders_shapes() {
        use ScalarKind::{Bool, Float, Int, Text};
        let table: &[(&str, Option<ScalarKind>)] = &[
            ("BOOLEAN", Some(Bool)),
            ("boolean", Some(Bool)),
            ("BYTE", Some(Int)),
            ("SHORT", Some(Int)),
            ("INT", Some(Int)),
            ("LONG", Some(Int)),
            ("Long", Some(Int)),
            ("FLOAT", Some(Float)),
            ("DOUBLE", Some(Float)),
            ("DECIMAL", Some(Text)),
            ("STRING", Some(Text)),
            ("CHAR", Some(Text)),
            ("VARCHAR", Some(Text)),
            ("DATE", Some(Text)),
            ("TIMESTAMP", Some(Text)),
            ("TIMESTAMP_NTZ", Some(Text)),
            ("TIMESTAMP_LTZ", Some(Text)),
            ("BINARY", Some(Text)),
            ("INTERVAL", Some(Text)),
            ("VARIANT", Some(Text)),
            ("ARRAY", None),
            ("MAP", None),
            ("STRUCT", None),
            ("NULL", None),
            ("USER_DEFINED_TYPE", None),
            ("GEOGRAPHY", None),
            ("", None),
        ];
        for (ty, want) in table {
            assert_eq!(scalar_kind(ty), *want, "{ty}");
        }
    }

    #[test]
    fn every_type_kind_has_a_decision() {
        // The plan and the row decoder read one table: a kind added to
        // `TypeKind` fails to compile in `scalar_kind` until it is decided.
        for (ty, kind) in [
            ("BOOLEAN", TypeKind::Bool),
            ("LONG", TypeKind::Int),
            ("DOUBLE", TypeKind::Float),
            ("STRUCT", TypeKind::Nested),
            ("STRING", TypeKind::Text),
            ("SOMETHING_NEW", TypeKind::Unknown),
        ] {
            assert_eq!(kind_of_type(ty), kind, "{ty}");
        }
    }

    fn col(name: &str, ty: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            type_name: ty.into(),
        }
    }

    #[test]
    fn start_decides_from_the_columns() {
        assert!(matches!(
            start(&[col("a", "INT"), col("b", "STRING")], 10),
            Start::Scalar(_)
        ));
        assert!(matches!(
            start(&[col("a", "INT"), col("b", "ARRAY")], 10),
            Start::Rows(Reason::UnsupportedType)
        ));
        assert!(matches!(
            start(&[col("a", "INT"), col("b", "NEW_TYPE")], 10),
            Start::Rows(Reason::UnsupportedType)
        ));
        assert!(matches!(start(&[], 10), Start::Rows(Reason::EmptyColumns)));
        // Two columns of one name: the row path raises its own error.
        assert!(matches!(
            start(&[col("a", "INT"), col("a", "INT")], 10),
            Start::Rows(Reason::EmptyColumns)
        ));
    }

    #[test]
    fn rows_drive_through_the_pager_and_demote_on_a_surprise() {
        let calls = CallContext::default();
        let columns = [col("id", "LONG"), col("s", "STRING")];
        let mut state = ScalarState::new(&columns, 2, &calls);
        let row = |id: &str, s: &str| vec![Value::String(id.into()), Value::String(s.into())];
        assert!(
            state
                .row(row("1", "a"), &columns, 0, &calls)
                .unwrap()
                .is_none()
        );
        let page = state.row(row("2", "b"), &columns, 1, &calls).unwrap();
        assert!(matches!(page, Some(ScalarReadPage::Batch(_))));
        // An integer past i64 stays a string on the row path: a surprise.
        assert!(
            state
                .row(row("123456789012345678901234", "c"), &columns, 2, &calls)
                .unwrap()
                .is_none()
        );
        let page = state.row(row("4", "d"), &columns, 3, &calls).unwrap();
        let Some(ScalarReadPage::Rows(page)) = page else {
            panic!("the surprising page and the rest are rows");
        };
        assert_eq!(page.records.len(), 2);
        assert_eq!(page.records[0]["id"], "123456789012345678901234");
        assert_eq!(page.records[1]["id"], 4);
        // A row of the wrong width is refused as on the row path.
        let err = state
            .row(vec![], &columns, 4, &calls)
            .err()
            .expect("a short row is refused");
        assert!(err.to_string().contains("row 4"), "{err}");
        assert!(state.finish().unwrap().is_none());
    }
}
