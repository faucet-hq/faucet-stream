//! The opt-in scalar columnar read (`columnar: true`, #1191).
//!
//! The shared decide / accumulate / demote machinery is
//! [`faucet_core::columnar::scalar`]; this module maps the statement's decode
//! plan onto it. A column is read into a scalar Arrow column only when its
//! decoder yields exactly one JSON scalar shape (bool, integer, float, text),
//! so the batch equals the records the row path emits; a statement with any
//! other column (`json`, `timetz`, `interval`, an undecided decoder) is read on
//! rows as a whole. A cell the planned decoder cannot read (the row path's
//! cascade then decides it) or that comes out in another shape demotes the rest
//! of the statement. Only the PostgreSQL wire path reads batches.

use crate::plan::{DecodeKind, DecodePlan};
use faucet_core::FaucetError;
use faucet_core::columnar::scalar::{
    Cell, Demotion, Reason, ScalarKind, ScalarPager, ScalarSchema,
};
use sqlx::postgres::PgRow;
use sqlx::{Row, ValueRef};

/// The scalar kind a decoder's values have, or `None` when its values are not
/// one scalar shape. Exhaustive on purpose: a new decoder must decide here.
pub(crate) fn scalar_kind(kind: DecodeKind) -> Option<ScalarKind> {
    match kind {
        // A parsed JSON document is any JSON value; a time with an offset and
        // an interval are not covered by a differential test yet.
        DecodeKind::Json { .. }
        | DecodeKind::JsonValue
        | DecodeKind::TimeTz
        | DecodeKind::Interval
        | DecodeKind::Probe => None,
        DecodeKind::Bool => Some(ScalarKind::Bool),
        DecodeKind::Int2 | DecodeKind::Int4 | DecodeKind::Int8 => Some(ScalarKind::Int),
        DecodeKind::Float4 | DecodeKind::Float8 => Some(ScalarKind::Float),
        // Rendered as text by the row path: text, decimals, temporal values,
        // uuids and base64 binary.
        DecodeKind::Text
        | DecodeKind::TimestampTz
        | DecodeKind::Timestamp
        | DecodeKind::Date
        | DecodeKind::Time
        | DecodeKind::Uuid
        | DecodeKind::Numeric
        | DecodeKind::Decimal
        | DecodeKind::Bytes => Some(ScalarKind::Text),
    }
}

/// How a statement is read.
pub(crate) enum Start {
    /// Scalar batches, with the pager that builds them.
    Scalar(ScalarPager),
    /// The statement is read on rows.
    Rows(Reason),
}

/// Decide from the statement's plan (the first row's columns).
pub(crate) fn start(plan: &DecodePlan, batch_size: usize) -> Start {
    let columns = &plan.columns;
    if columns.is_empty() {
        return Start::Rows(Reason::EmptyColumns);
    }
    let mut kinds = Vec::with_capacity(columns.len());
    for column in columns {
        match scalar_kind(column.kind) {
            Some(kind) => kinds.push(kind),
            None => return Start::Rows(Reason::UnsupportedType),
        }
    }
    let names = columns.iter().map(|c| c.name.clone()).collect();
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
    plan: &DecodePlan,
    row: &PgRow,
) -> Result<Option<Demotion>, FaucetError> {
    let mut demotion = None;
    for (idx, column) in plan.columns.iter().enumerate() {
        // Plain text: borrowed straight from the wire, no allocation. The row
        // path decodes the same bytes with the same decoder.
        if column.kind == DecodeKind::Text
            && let Ok(raw) = row.try_get_raw(idx)
        {
            if raw.is_null() {
                demotion = demotion.or(pager.cell(idx, Cell::Null)?);
                continue;
            }
            if let Ok(text) = raw.as_str() {
                demotion = demotion.or(pager.cell(idx, Cell::Text(text))?);
                continue;
            }
        }
        // Decoded exactly as the row path decodes it; a non-finite float is
        // counted here, once, and stored as null.
        let value = column.decode(row, idx)?;
        demotion = demotion.or(pager.cell(idx, Cell::Value(value))?);
    }
    Ok(demotion)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every decoder is classified, and only one scalar shape each.
    #[test]
    fn every_decoder_kind_is_classified() {
        for kind in [
            DecodeKind::Json { jsonb: true },
            DecodeKind::Json { jsonb: false },
            DecodeKind::JsonValue,
            DecodeKind::TimeTz,
            DecodeKind::Interval,
            DecodeKind::Probe,
        ] {
            assert_eq!(scalar_kind(kind), None, "{kind:?}");
        }
        assert_eq!(scalar_kind(DecodeKind::Bool), Some(ScalarKind::Bool));
        for kind in [DecodeKind::Int2, DecodeKind::Int4, DecodeKind::Int8] {
            assert_eq!(scalar_kind(kind), Some(ScalarKind::Int), "{kind:?}");
        }
        for kind in [DecodeKind::Float4, DecodeKind::Float8] {
            assert_eq!(scalar_kind(kind), Some(ScalarKind::Float), "{kind:?}");
        }
        let texts = [
            DecodeKind::Text,
            DecodeKind::TimestampTz,
            DecodeKind::Timestamp,
            DecodeKind::Date,
            DecodeKind::Time,
            DecodeKind::Uuid,
            DecodeKind::Numeric,
            DecodeKind::Decimal,
            DecodeKind::Bytes,
        ];
        for kind in texts {
            assert_eq!(scalar_kind(kind), Some(ScalarKind::Text), "{kind:?}");
        }
    }
}
