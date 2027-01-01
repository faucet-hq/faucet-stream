//! Typed decoding of `JSONCompactEachRowWithNamesAndTypes` responses (#789
//! SQL-05, SQL-15).
//!
//! The query asks ClickHouse to quote every 64-bit-and-wider integer and every
//! decimal, so no value reaches `serde_json` as a lossy float. The header's
//! column types then decide the JSON shape: a quoted `Int8`…`UInt64` becomes an
//! exact JSON number again (so an integer cursor orders numerically), while
//! `Int128`…`UInt256` and `Decimal` stay exact strings.

use faucet_core::FaucetError;
use serde_json::{Map, Value};

/// The query settings the decoder relies on.
pub(crate) const SETTINGS: &[(&str, &str)] = &[
    ("default_format", "JSONCompactEachRowWithNamesAndTypes"),
    ("output_format_json_quote_64bit_integers", "1"),
    ("output_format_json_quote_decimals", "1"),
    // A decimal at its declared scale (`1.50`, not `1.5`).
    ("output_format_decimal_trailing_zeros", "1"),
    // RFC 3339 in UTC; the default `simple` format drops the zone offset.
    ("date_time_output_format", "iso"),
    // NaN / ±Inf as `"nan"` / `"inf"` / `"-inf"`, read as a counted `null`.
    ("output_format_json_quote_denormals", "1"),
];

/// How a column's quoted cells are turned back into JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// `Int8`…`Int64` / `UInt8`…`UInt64`: an exact JSON number.
    Integer,
    /// `Float32` / `Float64`: a number, or a non-finite word as a counted
    /// `null` (#885).
    Float,
    /// Everything else: the cell as ClickHouse rendered it.
    AsIs,
}

/// A type name without its `Nullable(` / `LowCardinality(` wrappers, in either
/// nesting order.
pub(crate) fn unwrapped(type_name: &str) -> &str {
    let mut t = type_name.trim();
    loop {
        let inner = ["Nullable(", "LowCardinality("]
            .iter()
            .find_map(|w| t.strip_prefix(w).and_then(|r| r.strip_suffix(')')));
        match inner {
            Some(i) => t = i.trim(),
            None => break,
        }
    }
    t
}

fn kind_of(type_name: &str) -> Kind {
    match unwrapped(type_name) {
        "Int8" | "Int16" | "Int32" | "Int64" | "UInt8" | "UInt16" | "UInt32" | "UInt64" => {
            Kind::Integer
        }
        "Float32" | "Float64" | "BFloat16" => Kind::Float,
        _ => Kind::AsIs,
    }
}

fn cell(kind: Kind, v: Value) -> Value {
    match (kind, v) {
        (Kind::Integer, Value::String(s)) => s
            .parse::<i64>()
            .map(Value::from)
            .or_else(|_| s.parse::<u64>().map(Value::from))
            .unwrap_or(Value::String(s)),
        (Kind::Float, Value::String(s)) => {
            faucet_core::fidelity::number_text(&s).unwrap_or(Value::String(s))
        }
        (_, v) => v,
    }
}

#[derive(Debug)]
enum State {
    Names,
    Types(Vec<String>),
    Rows(Vec<String>, Vec<String>, Vec<Kind>),
}

/// Line-at-a-time decoder: the first line names the columns, the second gives
/// their types, every later line is one row.
#[derive(Debug)]
pub(crate) struct CompactDecoder {
    state: State,
}

impl Default for CompactDecoder {
    fn default() -> Self {
        Self {
            state: State::Names,
        }
    }
}

fn strings(line: Value, what: &str) -> Result<Vec<String>, FaucetError> {
    match line {
        Value::Array(a) => a
            .into_iter()
            .map(|v| match v {
                Value::String(s) => Ok(s),
                other => Err(FaucetError::Source(format!(
                    "ClickHouse: expected a column {what}, got {other}"
                ))),
            })
            .collect(),
        other => Err(FaucetError::Source(format!(
            "ClickHouse: expected the column {what} header, got {other}"
        ))),
    }
}

impl CompactDecoder {
    /// Feed one response line; returns a record for a data row.
    pub(crate) fn push_line(&mut self, line: &[u8]) -> Result<Option<Value>, FaucetError> {
        Ok(self.push_cells(line)?.map(|cells| self.record(cells)))
    }

    /// The record a data row's decoded cells make (the row path's shape: one
    /// key per column, in header order).
    pub(crate) fn record(&self, cells: Vec<Value>) -> Value {
        let State::Rows(names, ..) = &self.state else {
            return Value::Null;
        };
        let mut map = Map::with_capacity(names.len());
        for (name, v) in names.iter().zip(cells) {
            map.insert(name.clone(), v);
        }
        Value::Object(map)
    }

    /// The column names and type names, once the header has been read.
    #[cfg_attr(not(feature = "arrow"), allow(dead_code))]
    pub(crate) fn header(&self) -> Option<(&[String], &[String])> {
        match &self.state {
            State::Rows(names, types, _) => Some((names, types)),
            _ => None,
        }
    }

    /// Feed one response line; returns the decoded cells of a data row, the
    /// one decoding both the row path ([`push_line`](Self::push_line)) and the
    /// scalar columnar read use.
    pub(crate) fn push_cells(&mut self, line: &[u8]) -> Result<Option<Vec<Value>>, FaucetError> {
        let text = std::str::from_utf8(line)
            .map_err(|e| FaucetError::Source(format!("ClickHouse: non-UTF-8 response line: {e}")))?
            .trim();
        if text.is_empty() {
            return Ok(None);
        }
        let value: Value = faucet_core::fidelity::from_str(text).map_err(|e| {
            FaucetError::Source(format!("ClickHouse: failed to parse response line: {e}"))
        })?;
        match std::mem::replace(&mut self.state, State::Names) {
            State::Names => {
                let names = strings(value, "names")?;
                faucet_core::util::check_unique_columns("ClickHouse", &names)?;
                self.state = State::Types(names);
                Ok(None)
            }
            State::Types(names) => {
                let types = strings(value, "types")?;
                if types.len() != names.len() {
                    return Err(FaucetError::Source(format!(
                        "ClickHouse: {} column names but {} types",
                        names.len(),
                        types.len()
                    )));
                }
                let kinds = types.iter().map(|t| kind_of(t)).collect();
                self.state = State::Rows(names, types, kinds);
                Ok(None)
            }
            State::Rows(names, types, kinds) => {
                let cells = match value {
                    Value::Array(cells) if cells.len() == names.len() => cells
                        .into_iter()
                        .zip(&kinds)
                        .map(|(v, kind)| cell(*kind, v))
                        .collect::<Vec<_>>(),
                    other => {
                        return Err(FaucetError::Source(format!(
                            "ClickHouse: expected a row of {} cells, got {other}",
                            names.len()
                        )));
                    }
                };
                self.state = State::Rows(names, types, kinds);
                Ok(Some(cells))
            }
        }
    }

    /// The response ended: it must have carried the column header (names and
    /// types). ClickHouse sends both lines even for an empty result, so a body
    /// that stops before them was cut short (a dropped connection, a proxy
    /// error page) and must not read as "no rows".
    pub(crate) fn finish(self) -> Result<(), FaucetError> {
        match self.state {
            State::Rows(..) => Ok(()),
            State::Names => Err(FaucetError::Source(
                "ClickHouse: the response ended before the column header (an empty or truncated \
                 body)"
                    .into(),
            )),
            State::Types(_) => Err(FaucetError::Source(
                "ClickHouse: the response ended after the column names, before the types (a \
                 truncated body)"
                    .into(),
            )),
        }
    }

    /// Decode a whole buffered response body.
    pub(crate) fn decode_all(body: &str) -> Result<Vec<Value>, FaucetError> {
        let mut decoder = Self::default();
        let mut rows = Vec::new();
        for line in body.lines() {
            if let Some(row) = decoder.push_line(line.as_bytes())? {
                rows.push(row);
            }
        }
        decoder.finish()?;
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_finite_floats_are_counted_nulls() {
        assert_eq!(kind_of("Nullable(Float64)"), Kind::Float);
        assert_eq!(cell(Kind::Float, Value::String("nan".into())), Value::Null);
        assert_eq!(cell(Kind::Float, Value::String("-inf".into())), Value::Null);
        assert_eq!(
            cell(Kind::Float, serde_json::json!(1.5)),
            serde_json::json!(1.5)
        );
        assert_eq!(
            cell(Kind::Float, Value::String("x".into())),
            serde_json::json!("x")
        );
    }
    use serde_json::json;

    /// R228: the header (names and types) must arrive, even for no rows.
    #[test]
    fn a_body_that_ends_before_the_header_is_an_error() {
        for body in ["", "[\"a\"]", "\n\n"] {
            let e = CompactDecoder::decode_all(body).unwrap_err().to_string();
            assert!(e.contains("ended"), "{body:?}: {e}");
        }
        assert!(
            CompactDecoder::decode_all("[\"a\"]\n[\"Int32\"]")
                .unwrap()
                .is_empty()
        );
    }

    fn decode(lines: &[&str]) -> Result<Vec<Value>, FaucetError> {
        CompactDecoder::decode_all(&lines.join("\n"))
    }

    #[test]
    fn a_header_naming_one_column_twice_is_refused() {
        let err = decode(&[r#"["id","id"]"#, r#"["Int64","Int64"]"#, "[1,2]"]).unwrap_err();
        assert!(
            err.to_string()
                .contains("ClickHouse query returns two columns named \"id\""),
            "{err}"
        );
    }

    #[test]
    fn integers_become_exact_numbers_and_wide_values_stay_exact_strings() {
        let rows = decode(&[
            r#"["id","n","big","price","name","f"]"#,
            r#"["UInt64","Nullable(Int32)","Int128","Decimal(38, 10)","LowCardinality(String)","Float64"]"#,
            r#"["18446744073709551615",-7,"170141183460469231731687303715884105727","12345678901234567890.0123456789","a",1.5]"#,
            r#"["99",null,"1","0.1000000000","b",2]"#,
        ])
        .unwrap();
        assert_eq!(rows[0]["id"], json!(18_446_744_073_709_551_615u64));
        assert_eq!(rows[0]["n"], json!(-7));
        assert_eq!(
            rows[0]["big"],
            json!("170141183460469231731687303715884105727")
        );
        assert_eq!(rows[0]["price"], json!("12345678901234567890.0123456789"));
        assert_eq!(rows[0]["name"], json!("a"));
        assert_eq!(rows[0]["f"], json!(1.5));
        assert_eq!(rows[1]["id"], json!(99));
        assert_eq!(rows[1]["n"], json!(null));
    }

    #[test]
    fn an_unparseable_integer_cell_is_kept_as_text() {
        assert_eq!(cell(Kind::Integer, json!("x")), json!("x"));
        assert_eq!(cell(Kind::Integer, json!("-5")), json!(-5));
        assert_eq!(kind_of("Nullable(LowCardinality(UInt8))"), Kind::Integer);
        assert_eq!(kind_of("Array(Int64)"), Kind::AsIs);
    }

    #[test]
    fn malformed_responses_are_typed_errors() {
        assert!(decode(&["not json"]).is_err());
        assert!(decode(&[r#"{"a":1}"#]).is_err());
        assert!(decode(&[r#"["a"]"#, r#"[1]"#]).is_err());
        assert!(decode(&[r#"["a","b"]"#, r#"["Int8"]"#]).is_err());
        assert!(decode(&[r#"["a"]"#, r#"["Int8"]"#, r#"[1,2]"#]).is_err());
        let mut d = CompactDecoder::default();
        assert!(d.push_line(&[0xff, 0xfe]).is_err());
        assert_eq!(d.push_line(b"   ").unwrap(), None);
        assert!(decode(&[r#"["a"]"#, r#"["Int8"]"#]).unwrap().is_empty());
    }
}
