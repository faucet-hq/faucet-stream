//! Tabular response-body parsing for `response_format: csv | excel` (#497).
//!
//! Turns a downloaded file body into a `Vec<Value>` of JSON objects, so an
//! authenticated file endpoint (a cloud-drive `…/content` download, a
//! signed export URL, …) can be consumed through the same REST source that
//! already owns auth, retry, and context substitution.

use faucet_core::FaucetError;
use serde_json::{Map, Value};

/// Parse CSV bytes into records. When `has_headers`, the first row supplies
/// field names; otherwise fields are named `column_0`, `column_1`, … Values are
/// strings (matching the `csv` source). Streaming RFC-4180 via `csv-async`, so
/// quoted fields with embedded newlines are handled correctly.
pub async fn parse_csv(
    bytes: &[u8],
    delimiter: u8,
    has_headers: bool,
) -> Result<Vec<Value>, FaucetError> {
    use futures::StreamExt as _;
    let mut rdr = csv_async::AsyncReaderBuilder::new()
        .has_headers(false)
        .delimiter(delimiter)
        .flexible(true)
        .create_reader(bytes);
    let mut records = rdr.records();
    let mut headers: Option<Vec<String>> = None;
    let mut out = Vec::new();
    while let Some(rec) = records.next().await {
        let rec = rec.map_err(|e| FaucetError::Source(format!("rest: CSV parse error: {e}")))?;
        if has_headers && headers.is_none() {
            let names = name_empty_headers(rec.iter().map(str::to_string).collect());
            check_unique_headers(&names, "CSV")?;
            headers = Some(names);
            continue;
        }
        let mut obj = Map::new();
        for (i, field) in rec.iter().enumerate() {
            let key = headers
                .as_ref()
                .and_then(|h| h.get(i).cloned())
                .unwrap_or_else(|| format!("column_{i}"));
            obj.insert(key, Value::String(field.to_string()));
        }
        out.push(Value::Object(obj));
    }
    Ok(out)
}

/// Name empty CSV header cells `column_<i>` (as the Excel path does) when
/// more than one is empty, so a header row like `id,amount,,` keeps every
/// column instead of colliding on `""`. A single empty name is kept as is.
fn name_empty_headers(mut names: Vec<String>) -> Vec<String> {
    if names.iter().filter(|n| n.is_empty()).count() > 1 {
        for (i, name) in names.iter_mut().enumerate() {
            if name.is_empty() {
                *name = format!("column_{i}");
            }
        }
    }
    names
}

/// Refuse a header row that repeats a name: rows are keyed by header, so the
/// later column would silently replace the earlier one.
fn check_unique_headers(names: &[String], what: &str) -> Result<(), FaucetError> {
    let mut seen = std::collections::HashMap::with_capacity(names.len());
    for (i, name) in names.iter().enumerate() {
        if let Some(first) = seen.insert(name.as_str(), i) {
            let shown = if name.is_empty() { "(empty)" } else { name };
            return Err(FaucetError::Source(format!(
                "decode `parse`: {what} header {shown:?} repeats at columns {first} and {i}; rows \
                 are keyed by header name, so one column would be lost — rename one of them"
            )));
        }
    }
    Ok(())
}

/// Refuse a worksheet whose used range is too large to hold densely, before
/// it is read whole.
#[cfg(feature = "excel")]
fn check_sheet_extent<RS: std::io::Read + std::io::Seek>(
    wb: &mut calamine::Xlsx<RS>,
    name: &str,
    what: &str,
) -> Result<(), FaucetError> {
    let mut cells = match wb.worksheet_cells_reader(name) {
        Ok(cells) => cells,
        Err(calamine::XlsxError::NotAWorksheet(_)) => return Ok(()),
        Err(e) => {
            return Err(FaucetError::Source(format!(
                "{what}: reading sheet '{name}': {e}"
            )));
        }
    };
    let mut extent = faucet_core::file_format::SheetExtent::default();
    while let Some(cell) = cells
        .next_cell()
        .map_err(|e| FaucetError::Source(format!("{what}: reading sheet '{name}': {e}")))?
    {
        if !matches!(cell.get_value(), calamine::DataRef::Empty) {
            extent.add(cell.get_position());
        }
    }
    extent.check(what)
}

/// Parse Excel bytes into records. Requires the `excel` feature.
#[cfg(feature = "excel")]
pub fn parse_excel(
    bytes: &[u8],
    sheet: Option<&str>,
    header_row: usize,
) -> Result<Vec<Value>, FaucetError> {
    use calamine::{Reader, Xlsx};
    let cursor = std::io::Cursor::new(bytes.to_vec());
    let mut wb: Xlsx<_> = calamine::open_workbook_from_rs(cursor)
        .map_err(|e| FaucetError::Source(format!("rest: opening Excel workbook: {e}")))?;
    let names = wb.sheet_names().to_vec();
    let name = match sheet {
        Some(s) if names.iter().any(|n| n == s) => s.to_string(),
        Some(s) => match s.parse::<usize>() {
            Ok(idx) => names.get(idx).cloned().ok_or_else(|| {
                FaucetError::Source(format!("rest: Excel sheet index {idx} out of range"))
            })?,
            Err(_) => {
                return Err(FaucetError::Source(format!(
                    "rest: Excel sheet '{s}' not found (available: {})",
                    names.join(", ")
                )));
            }
        },
        None => names
            .first()
            .cloned()
            .ok_or_else(|| FaucetError::Source("rest: Excel workbook has no worksheets".into()))?,
    };
    check_sheet_extent(&mut wb, &name, "rest: Excel")?;
    let range = wb
        .worksheet_range(&name)
        .map_err(|e| FaucetError::Source(format!("rest: reading Excel sheet '{name}': {e}")))?;
    let Some(header_at) = faucet_core::file_format::xlsx_header_index(
        range.start().map(|(row, _)| row),
        range.height(),
        header_row,
        "xml: Excel",
        &name,
    )?
    else {
        return Ok(Vec::new());
    };
    let headers: Vec<String> = range
        .rows()
        .nth(header_at)
        .expect("header index is within the used range")
        .iter()
        .enumerate()
        .map(|(i, cell)| {
            Some(cell_to_string(cell))
                .filter(|k| !k.is_empty())
                .unwrap_or_else(|| format!("column_{i}"))
        })
        .collect();
    check_unique_headers(&headers, "Excel")?;
    let mut out = Vec::new();
    for row in range.rows().skip(header_at + 1) {
        let mut obj = Map::new();
        for (i, cell) in row.iter().enumerate() {
            let key = headers
                .get(i)
                .cloned()
                .unwrap_or_else(|| format!("column_{i}"));
            obj.insert(key, cell_to_value(cell));
        }
        out.push(Value::Object(obj));
    }
    Ok(out)
}

/// Stub when the `excel` feature is off — error loudly rather than mis-parse an
/// Excel blob as CSV.
#[cfg(not(feature = "excel"))]
pub fn parse_excel(
    _bytes: &[u8],
    _sheet: Option<&str>,
    _header_row: usize,
) -> Result<Vec<Value>, FaucetError> {
    Err(FaucetError::Config(
        "rest: `response_format: excel` requires the crate's `excel` feature — rebuild the CLI \
         with `--features source-rest-excel`"
            .into(),
    ))
}

#[cfg(feature = "excel")]
/// An Excel date/time cell as text: `YYYY-MM-DD` for a whole day, an ISO
/// timestamp otherwise, an ISO 8601 duration for a time span. The workbook's
/// 1904 date system is honoured. A serial outside chrono's range keeps the
/// raw number.
fn excel_datetime_text(dt: &calamine::ExcelDateTime) -> String {
    if dt.is_duration() {
        return dt
            .as_duration()
            .map_or_else(|| dt.as_f64().to_string(), |d| d.to_string());
    }
    match dt.as_datetime() {
        Some(t) if t.time() == chrono::NaiveTime::MIN => t.date().to_string(),
        Some(t) => t.format("%Y-%m-%dT%H:%M:%S%.f").to_string(),
        None => dt.as_f64().to_string(),
    }
}

#[cfg(feature = "excel")]
fn cell_to_string(cell: &calamine::Data) -> String {
    use calamine::Data;
    match cell {
        Data::String(s) => s.clone(),
        Data::Empty => String::new(),
        Data::DateTime(dt) => excel_datetime_text(dt),
        other => other.to_string(),
    }
}

#[cfg(feature = "excel")]
fn cell_to_value(cell: &calamine::Data) -> Value {
    use calamine::Data;
    match cell {
        Data::Empty => Value::Null,
        Data::String(s) => Value::String(s.clone()),
        Data::Bool(b) => Value::Bool(*b),
        Data::Int(i) => Value::from(*i),
        Data::Float(f) => faucet_core::fidelity::float64(*f),
        Data::DateTime(dt) => Value::String(excel_datetime_text(dt)),
        Data::DateTimeIso(s) | Data::DurationIso(s) => Value::String(s.clone()),
        Data::Error(e) => Value::String(format!("{e:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "excel")]
    #[test]
    fn excel_header_row_is_an_absolute_worksheet_row() {
        let mut book = rust_xlsxwriter::Workbook::new();
        let sheet = book.add_worksheet();
        sheet.write_string(2, 0, "id").unwrap();
        sheet.write_number(3, 0, 11).unwrap();
        sheet.write_number(4, 0, 22).unwrap();
        let bytes = book.save_to_buffer().unwrap();

        let expected = vec![
            serde_json::json!({"id": 11.0}),
            serde_json::json!({"id": 22.0}),
        ];
        assert_eq!(parse_excel(&bytes, None, 2).unwrap(), expected);
        assert_eq!(parse_excel(&bytes, None, 0).unwrap(), expected);
        let err = parse_excel(&bytes, None, 1).unwrap_err();
        assert!(matches!(err, FaucetError::Source(_)));
        assert!(err.to_string().contains("header_row 1 is blank"), "{err}");
    }

    #[cfg(feature = "excel")]
    #[test]
    fn a_sheet_whose_cells_span_too_large_a_range_is_refused() {
        let mut book = rust_xlsxwriter::Workbook::new();
        let ws = book.add_worksheet();
        ws.write_string(0, 0, "id").unwrap();
        ws.write_string(1_048_575, 16_383, "far").unwrap();
        let err = parse_excel(&book.save_to_buffer().unwrap(), None, 0)
            .unwrap_err()
            .to_string();
        assert!(err.contains("used range spans"), "{err}");
    }

    #[cfg(feature = "excel")]
    #[test]
    fn a_repeated_excel_header_is_refused() {
        let mut wb = rust_xlsxwriter::Workbook::new();
        let ws = wb.add_worksheet();
        for (col, v) in ["id", "amount", "amount"].iter().enumerate() {
            ws.write_string(0, col as u16, *v).unwrap();
            ws.write_string(1, col as u16, "1").unwrap();
        }
        let err = parse_excel(&wb.save_to_buffer().unwrap(), None, 0)
            .unwrap_err()
            .to_string();
        assert!(err.contains("Excel header \"amount\" repeats"), "{err}");
    }

    #[tokio::test]
    async fn empty_csv_headers_are_named_only_when_they_would_collide() {
        let recs = parse_csv(b"id,amount,,\n1,2,3,4\n", b',', true)
            .await
            .unwrap();
        assert_eq!(recs[0]["column_2"], "3");
        assert_eq!(recs[0]["column_3"], "4");
        let recs = parse_csv(b"id,,x\n1,2,3\n", b',', true).await.unwrap();
        assert_eq!(recs[0][""], "2");
        let err = parse_csv(b"column_2,,\n1,2,3\n", b',', true)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("\"column_2\" repeats"), "{err}");
    }

    #[tokio::test]
    async fn csv_with_headers() {
        let recs = parse_csv(b"id,name\n1,Alice\n2,Bob\n", b',', true)
            .await
            .unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0]["id"], "1");
        assert_eq!(recs[0]["name"], "Alice");
        assert_eq!(recs[1]["name"], "Bob");
    }

    #[tokio::test]
    async fn csv_without_headers_generates_names() {
        let recs = parse_csv(b"1,Alice\n", b',', false).await.unwrap();
        assert_eq!(recs[0]["column_0"], "1");
        assert_eq!(recs[0]["column_1"], "Alice");
    }

    #[tokio::test]
    async fn csv_custom_delimiter_and_embedded_newline() {
        let recs = parse_csv(b"a;b\n1;\"x\ny\"\n", b';', true).await.unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0]["b"], "x\ny");
    }

    #[cfg(not(feature = "excel"))]
    #[test]
    fn excel_without_feature_errors() {
        assert!(
            parse_excel(b"x", None, 0)
                .unwrap_err()
                .to_string()
                .contains("excel")
        );
    }

    #[cfg(feature = "excel")]
    #[test]
    fn cell_conversions_cover_all_variants() {
        use calamine::Data;
        assert_eq!(cell_to_value(&Data::Empty), Value::Null);
        assert_eq!(
            cell_to_value(&Data::String("s".into())),
            Value::String("s".into())
        );
        assert_eq!(cell_to_value(&Data::Bool(true)), Value::Bool(true));
        assert_eq!(cell_to_value(&Data::Int(7)), Value::from(7i64));
        assert_eq!(cell_to_value(&Data::Float(1.5)), Value::from(1.5));
        // API-40: a date cell used to come out as its serial number ("44000").
        let date = |serial: f64, kind, is_1904| {
            Data::DateTime(calamine::ExcelDateTime::new(serial, kind, is_1904))
        };
        use calamine::ExcelDateTimeType::{DateTime, TimeDelta};
        assert_eq!(
            cell_to_value(&date(44_000.0, DateTime, false)),
            "2020-06-18"
        );
        assert_eq!(
            cell_to_value(&date(44_000.5, DateTime, false)),
            "2020-06-18T12:00:00"
        );
        assert_eq!(cell_to_value(&date(0.0, DateTime, true)), "1904-01-01");
        assert_eq!(
            cell_to_string(&date(44_000.0, DateTime, false)),
            "2020-06-18"
        );
        assert!(
            cell_to_value(&date(1.5, TimeDelta, false))
                .as_str()
                .unwrap()
                .starts_with("P")
        );
        assert_eq!(cell_to_value(&date(1e12, DateTime, false)), "1000000000000");
        assert!(cell_to_value(&Data::DateTimeIso("2020".into())).is_string());
        assert!(cell_to_value(&Data::DurationIso("PT1H".into())).is_string());
        assert!(cell_to_value(&Data::Error(calamine::CellErrorType::Div0)).is_string());
        assert_eq!(cell_to_string(&Data::String("k".into())), "k");
        assert_eq!(cell_to_string(&Data::Empty), "");
        assert_eq!(cell_to_string(&Data::Int(3)), "3");
    }

    #[cfg(feature = "excel")]
    #[test]
    fn excel_sheet_selection_and_error_paths() {
        let xlsx = include_bytes!("../tests/fixtures/sample.xlsx");
        // Numeric-index sheet selection (second sheet).
        let recs = parse_excel(xlsx, Some("1"), 0).unwrap();
        assert_eq!(recs[0]["k"], "x");
        // Out-of-range numeric index.
        assert!(
            parse_excel(xlsx, Some("99"), 0)
                .unwrap_err()
                .to_string()
                .contains("out of range")
        );
        // Named sheet not found.
        assert!(
            parse_excel(xlsx, Some("Nope"), 0)
                .unwrap_err()
                .to_string()
                .contains("not found")
        );
        // header_row beyond the sheet.
        assert!(
            parse_excel(xlsx, None, 9999)
                .unwrap_err()
                .to_string()
                .contains("beyond the sheet")
        );
        // Malformed workbook bytes.
        assert!(parse_excel(b"not-a-workbook", None, 0).is_err());
    }
}
