//! The opt-in scalar columnar read (`columnar: true`, #1191).
//!
//! The shared decide / accumulate / demote machinery is
//! [`faucet_core::columnar::scalar`]; this module maps the response header's
//! column types onto it. A column is read into a scalar Arrow column only when
//! its decoded cells are exactly one JSON scalar shape, so the batch equals the
//! records the row path emits: the one [`CompactDecoder`] decodes both, and a
//! batch only holds what that decoder produced. A statement with any other
//! column is read on rows as a whole, and a cell of an unexpected shape demotes
//! the rest of the statement.

use crate::decode::{CompactDecoder, unwrapped};
use faucet_core::columnar::ScalarReadPage;
use faucet_core::columnar::scalar::{
    Cell, Demotion, Reason, ScalarKind, ScalarPager, ScalarSchema,
};
use faucet_core::{CallContext, FaucetError};
use serde_json::Value;

/// The scalar kind a ClickHouse column type has, or `None` when its cells are
/// not exactly one scalar shape (the statement is then read on rows).
///
/// `Nullable(..)` and `LowCardinality(..)` wrappers are ignored in either
/// order and parameterised names are matched by their base name. Floats are
/// rows on purpose: ClickHouse prints an integer-valued float as `1`, which the
/// row path emits as an integer, so a Float column would demote almost always.
pub(crate) fn scalar_kind(type_name: &str) -> Option<ScalarKind> {
    let t = unwrapped(type_name);
    let base = t.split_once('(').map_or(t, |(base, _)| base).trim();
    match base {
        "Int8" | "Int16" | "Int32" | "Int64" | "UInt8" | "UInt16" | "UInt32" => {
            Some(ScalarKind::Int)
        }
        // The only unsigned type that can pass i64::MAX: typed per page.
        "UInt64" => Some(ScalarKind::U64),
        "Bool" => Some(ScalarKind::Bool),
        "String" | "FixedString" | "Date" | "Date32" | "DateTime" | "DateTime64" | "UUID"
        | "IPv4" | "IPv6" | "Enum8" | "Enum16" => Some(ScalarKind::Text),
        // Floats (see above), 128/256-bit integers, decimals, arrays, tuples,
        // maps, JSON, aggregate states, geo types and anything unknown.
        _ => None,
    }
}

/// How a statement is read.
pub(crate) enum Start {
    /// Scalar batches, with the pager that builds them.
    Scalar(ScalarPager),
    /// The statement is read on rows.
    Rows(Reason),
}

/// Decide from the response header (before any row is decoded).
pub(crate) fn start(names: &[String], types: &[String], batch_size: usize) -> Start {
    if names.is_empty() {
        return Start::Rows(Reason::EmptyColumns);
    }
    let mut kinds = Vec::with_capacity(types.len());
    for ty in types {
        match scalar_kind(ty) {
            Some(kind) => kinds.push(kind),
            None => return Start::Rows(Reason::UnsupportedType),
        }
    }
    match ScalarSchema::new(names.to_vec(), kinds) {
        Some(schema) => Start::Scalar(ScalarPager::scalar(schema, batch_size)),
        None => Start::Rows(Reason::EmptyColumns),
    }
}

/// Count and log a scalar read served on rows.
pub(crate) fn note_fallback(calls: &CallContext, reason: Reason, detail: &str) {
    calls.scalar_fallback(reason.as_str());
    faucet_core::columnar::scalar::log_fallback_once(calls, "clickhouse", reason, detail);
}

/// Count and log the one demotion of a statement's read.
fn note_demotion(calls: &CallContext, demotion: Option<Demotion>) {
    if let Some(d) = demotion {
        calls.scalar_fallback(d.reason.as_str());
        tracing::info!(
            row = d.row,
            column = %d.column,
            reason = d.reason.as_str(),
            "ClickHouse columnar read demoted to rows for the rest of the statement"
        );
    }
}

/// The state of one scalar read: undecided until the header arrives.
pub(crate) struct ScalarState {
    pager: Option<ScalarPager>,
    decided: bool,
    batch_size: usize,
}

impl ScalarState {
    pub(crate) fn new(batch_size: usize) -> Self {
        Self {
            pager: None,
            decided: false,
            batch_size,
        }
    }

    /// Feed one response line. Returns a page when the line completed one.
    pub(crate) fn line(
        &mut self,
        decoder: &mut CompactDecoder,
        line: &[u8],
        calls: &CallContext,
    ) -> Result<Option<ScalarReadPage>, FaucetError> {
        let cells = decoder.push_cells(line)?;
        if !self.decided
            && let Some((names, types)) = decoder.header()
        {
            self.decided = true;
            self.pager = Some(match start(names, types, self.batch_size) {
                Start::Scalar(pager) => pager,
                Start::Rows(reason) => {
                    note_fallback(
                        calls,
                        reason,
                        "the statement has a column with no exact scalar kind",
                    );
                    ScalarPager::rows(self.batch_size)
                }
            });
        }
        let Some(cells) = cells else {
            return Ok(None);
        };
        let pager = self.pager.as_mut().ok_or_else(|| {
            FaucetError::Source("ClickHouse: a data row arrived before the column header".into())
        })?;
        if !pager.is_scalar() {
            // Rows from the start, or demoted: the decoder's record, as the row path.
            return pager.push_record(decoder.record(cells));
        }
        let mut demotion = None;
        for (idx, value) in cells.into_iter().enumerate() {
            let step = if let Value::String(text) = &value {
                pager.cell(idx, Cell::Text(text))?
            } else {
                pager.cell(idx, Cell::Value(value))?
            };
            demotion = demotion.or(step);
        }
        note_demotion(calls, demotion);
        pager.end_row()
    }

    /// The statement ended: the final partial page, if any.
    pub(crate) fn finish(&mut self) -> Result<Option<ScalarReadPage>, FaucetError> {
        match self.pager.as_mut() {
            Some(pager) => pager.finish(),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_follow_the_row_decoders_shapes() {
        use ScalarKind::{Bool, Int, Text, U64};
        let table: &[(&str, Option<ScalarKind>)] = &[
            ("Int8", Some(Int)),
            ("Int16", Some(Int)),
            ("Int32", Some(Int)),
            ("Int64", Some(Int)),
            ("UInt8", Some(Int)),
            ("UInt16", Some(Int)),
            ("UInt32", Some(Int)),
            ("UInt64", Some(U64)),
            ("Bool", Some(Bool)),
            ("String", Some(Text)),
            ("FixedString(16)", Some(Text)),
            ("Date", Some(Text)),
            ("Date32", Some(Text)),
            ("DateTime", Some(Text)),
            ("DateTime('UTC')", Some(Text)),
            ("DateTime64(3, 'UTC')", Some(Text)),
            ("UUID", Some(Text)),
            ("IPv4", Some(Text)),
            ("IPv6", Some(Text)),
            ("Enum8('a' = 1, 'b' = 2)", Some(Text)),
            ("Enum16('a' = 1)", Some(Text)),
            ("Nullable(Int32)", Some(Int)),
            ("LowCardinality(String)", Some(Text)),
            ("LowCardinality(Nullable(String))", Some(Text)),
            ("Nullable(LowCardinality(UInt64))", Some(U64)),
            ("Float32", None),
            ("Float64", None),
            ("BFloat16", None),
            ("Nullable(Float64)", None),
            ("Int128", None),
            ("Int256", None),
            ("UInt128", None),
            ("UInt256", None),
            ("Decimal(38, 10)", None),
            ("Decimal32(2)", None),
            ("Array(Int64)", None),
            ("Tuple(a Int32, b String)", None),
            ("Map(String, Int32)", None),
            ("Nested(a Int32)", None),
            ("JSON", None),
            ("Object('json')", None),
            ("Variant(Int32, String)", None),
            ("Dynamic", None),
            ("SimpleAggregateFunction(sum, UInt64)", None),
            ("AggregateFunction(count)", None),
            ("Point", None),
            ("SomethingNew", None),
        ];
        for (ty, want) in table {
            assert_eq!(scalar_kind(ty), *want, "{ty}");
        }
    }

    #[test]
    fn start_decides_from_the_header() {
        let names = |n: &[&str]| n.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let ok = start(&names(&["a", "b"]), &names(&["Int32", "String"]), 10);
        assert!(matches!(ok, Start::Scalar(_)));
        let float = start(&names(&["a"]), &names(&["Float64"]), 10);
        assert!(matches!(float, Start::Rows(Reason::UnsupportedType)));
        let empty = start(&[], &[], 10);
        assert!(matches!(empty, Start::Rows(Reason::EmptyColumns)));
    }

    fn drive(lines: &[&str], batch_size: usize) -> Vec<ScalarReadPage> {
        let calls = CallContext::new();
        let mut decoder = CompactDecoder::default();
        let mut state = ScalarState::new(batch_size);
        let mut pages = Vec::new();
        for line in lines {
            pages.extend(state.line(&mut decoder, line.as_bytes(), &calls).unwrap());
        }
        decoder.finish().unwrap();
        pages.extend(state.finish().unwrap());
        pages
    }

    /// The rows a page holds, as the row path's records.
    fn records(pages: Vec<ScalarReadPage>) -> Vec<Value> {
        pages
            .into_iter()
            .flat_map(|p| match p {
                ScalarReadPage::Rows(p) => p.records,
                ScalarReadPage::Batch(p) => faucet_core::record_batch_to_values(&p.batch).unwrap(),
            })
            .collect()
    }

    const HEADER: [&str; 2] = [
        r#"["id","name","n"]"#,
        r#"["UInt64","Nullable(String)","Nullable(Int32)"]"#,
    ];

    #[test]
    fn a_scalar_read_equals_the_decoder_rows() {
        let mut lines = HEADER.to_vec();
        lines.extend([
            r#"["18446744073709551615","a",-7]"#,
            r#"["1",null,null]"#,
            r#"["2","c",3]"#,
        ]);
        let pages = drive(&lines, 2);
        assert_eq!(pages.len(), 2);
        assert!(pages.iter().all(|p| matches!(p, ScalarReadPage::Batch(_))));
        assert_eq!(
            records(pages),
            CompactDecoder::decode_all(&lines.join("\n")).unwrap()
        );
    }

    #[test]
    fn an_unsupported_column_reads_the_whole_statement_on_rows() {
        let lines = [
            r#"["id","f"]"#,
            r#"["Int32","Float64"]"#,
            r#"[1,1]"#,
            r#"[2,0.5]"#,
        ];
        let pages = drive(&lines, 10);
        assert!(matches!(pages.as_slice(), [ScalarReadPage::Rows(_)]));
        assert_eq!(
            records(pages),
            CompactDecoder::decode_all(&lines.join("\n")).unwrap()
        );
    }

    /// A cell whose shape the column cannot hold demotes the rest of the read
    /// without changing a value: the page in flight is completed as rows.
    #[test]
    fn a_surprising_cell_demotes_and_keeps_every_value() {
        let lines = [
            r#"["id","s"]"#,
            r#"["Int32","String"]"#,
            r#"[1,"a"]"#,
            r#"[2,7]"#,
            r#"[3,"c"]"#,
            r#"[4,"d"]"#,
        ];
        let pages = drive(&lines, 3);
        assert_eq!(pages.len(), 2);
        assert!(pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))));
        assert_eq!(
            records(pages),
            CompactDecoder::decode_all(&lines.join("\n")).unwrap()
        );
    }

    /// An unparseable integer cell falls back to its text in the decoder, which
    /// no Int column holds: a surprise, never a coerced value.
    #[test]
    fn an_unparseable_integer_cell_demotes() {
        let lines = [r#"["n"]"#, r#"["Int64"]"#, r#"["12"]"#, r#"["x"]"#];
        let pages = drive(&lines, 10);
        assert!(matches!(pages.as_slice(), [ScalarReadPage::Rows(_)]));
        assert_eq!(
            records(pages),
            CompactDecoder::decode_all(&lines.join("\n")).unwrap()
        );
    }

    /// The UInt64 kind is typed per page by value; an unparseable or
    /// out-of-range cell must demote to rows, never be coerced or lost.
    #[test]
    fn an_unparseable_uint64_cell_demotes() {
        for bad in ["x", "18446744073709551616"] {
            let lines = [
                r#"["n"]"#.to_string(),
                r#"["UInt64"]"#.to_string(),
                r#"["5"]"#.to_string(),
                format!(r#"["{bad}"]"#),
            ];
            let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
            let pages = drive(&refs, 10);
            assert!(
                pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))),
                "{bad} must demote"
            );
            assert_eq!(
                records(pages),
                CompactDecoder::decode_all(&lines.join("\n")).unwrap()
            );
        }
    }

    #[test]
    fn an_empty_result_emits_no_page() {
        assert!(drive(&[r#"["id"]"#, r#"["Int32"]"#], 10).is_empty());
    }

    #[test]
    fn the_uint64_page_type_follows_its_values() {
        let narrow = drive(&[r#"["n"]"#, r#"["UInt64"]"#, r#"["5"]"#], 10);
        let wide = drive(
            &[
                r#"["n"]"#,
                r#"["UInt64"]"#,
                r#"["5"]"#,
                r#"["18446744073709551615"]"#,
            ],
            10,
        );
        let ty = |pages: &[ScalarReadPage]| match &pages[0] {
            ScalarReadPage::Batch(p) => format!("{:?}", p.batch.schema().field(0).data_type()),
            ScalarReadPage::Rows(_) => panic!("rows"),
        };
        assert_eq!(ty(&narrow), "Int64");
        assert_eq!(ty(&wide), "UInt64");
    }
}
