//! Excel (`.xlsx`) read/write for the file connectors (#604).
//!
//! **Excel is not streamable.** A workbook is a zip container whose central
//! directory sits at the end, and `calamine` parses a whole worksheet into a
//! range before the first cell is readable. So both directions hold the whole
//! object in memory, and callers must size `batch_size` accordingly — the one
//! format in this module where peak memory is the file rather than the page.
//! [`FileFormat::requires_whole_object`](super::FileFormat::requires_whole_object)
//! reports this so a connector can pick its read strategy without a match on
//! the format.

use crate::error::FaucetError;
use serde_json::{Map, Value};

/// The worksheet a written workbook gets when the config names none.
pub const DEFAULT_SHEET: &str = "Sheet1";

/// Refuse a worksheet whose used range is too large to hold densely, before
/// it is read whole.
fn check_sheet_extent<RS: std::io::Read + std::io::Seek>(
    wb: &mut calamine::Xlsx<RS>,
    name: &str,
    header_row: usize,
    what: &str,
    max_decoded_bytes: u64,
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
    let mut extent = super::SheetExtent::default();
    while let Some(cell) = cells
        .next_cell_with_formula_metadata()
        .map_err(|e| FaucetError::Source(format!("{what}: reading sheet '{name}': {e}")))?
    {
        if matches!(cell.value, calamine::DataRef::Empty) {
            let (row, col) = cell.pos;
            if cell.formula.is_some() && row as usize >= header_row {
                return Err(FaucetError::Source(format!(
                    "{what}: sheet '{name}', row {}, column {}: formula has no cached result; \
                     recalculate and save the workbook",
                    u64::from(row) + 1,
                    u64::from(col) + 1
                )));
            }
        } else {
            extent.add(cell.pos);
        }
    }
    extent.check_within(what, max_decoded_bytes)
}

/// Check each part's declared size, and read the shared-string table through
/// a capped inflate. Input that is not a readable zip is left for the
/// workbook reader to report.
fn check_parts(bytes: &[u8], limit: u64) -> Result<(), FaucetError> {
    let Ok(mut zip) = zip::ZipArchive::new(std::io::Cursor::new(bytes)) else {
        return Ok(());
    };
    for i in 0..zip.len() {
        let Ok(mut part) = zip.by_index(i) else {
            continue;
        };
        let name = String::from_utf8_lossy(part.name_raw()).into_owned();
        if part.size() > limit {
            return Err(super::budget::exceeded(
                &format!("xlsx part '{name}'"),
                limit,
            ));
        }
        if name.to_ascii_lowercase().ends_with("sharedstrings.xml") {
            check_shared_strings(&mut part, &name, limit)?;
        }
    }
    Ok(())
}

/// Reads at most `left` bytes, then fails and sets `over` if more follow.
struct Capped<R> {
    inner: R,
    left: u64,
    over: bool,
}

impl<R: std::io::Read> std::io::Read for Capped<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.left == 0 {
            let mut probe = [0u8; 1];
            if self.inner.read(&mut probe)? == 0 {
                return Ok(0);
            }
            self.over = true;
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "part larger than its limit",
            ));
        }
        let want = buf
            .len()
            .min(usize::try_from(self.left).unwrap_or(usize::MAX));
        let n = self.inner.read(&mut buf[..want])?;
        self.left -= n as u64;
        Ok(n)
    }
}

/// Refuse a shared-string table whose `uniqueCount` is more than one string
/// per four bytes of the part, or whose strings alone would pass the limit.
fn check_shared_strings<R: std::io::Read>(
    part: R,
    name: &str,
    limit: u64,
) -> Result<(), FaucetError> {
    use quick_xml::events::Event;
    let too_big = || super::budget::exceeded(&format!("xlsx part '{name}'"), limit);
    let mut capped = Capped {
        inner: part,
        left: limit,
        over: false,
    };
    let mut xml = quick_xml::Reader::from_reader(std::io::BufReader::new(&mut capped));
    let config = xml.config_mut();
    config.check_end_names = false;
    config.trim_text(false);
    config.check_comments = false;
    config.expand_empty_elements = true;
    let mut buf = Vec::new();
    let mut declared: Option<u64> = None;
    loop {
        buf.clear();
        match xml.read_event_into(&mut buf) {
            Ok(Event::Start(e)) if e.local_name().as_ref() == "sst" => {
                declared = e
                    .attributes()
                    .with_checks(false)
                    .flatten()
                    .find(|a| a.key.as_ref() == "uniqueCount")
                    .and_then(|a| a.value.parse::<u64>().ok());
                break;
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(_) => break,
        }
    }
    let mut rest = xml.into_inner();
    let drained = std::io::copy(&mut rest, &mut std::io::sink());
    drop(rest);
    if capped.over {
        return Err(too_big());
    }
    if drained.is_err() {
        return Ok(());
    }
    let size = limit - capped.left;
    if let Some(n) = declared {
        if n.saturating_mul(4) > size {
            return Err(FaucetError::Source(format!(
                "xlsx: '{name}' declares {n} shared strings, more than its {size} bytes can hold"
            )));
        }
        if n.saturating_mul(std::mem::size_of::<String>() as u64) > limit {
            return Err(too_big());
        }
    }
    Ok(())
}

/// Parse a workbook into records.
///
/// `sheet` is a worksheet name, or an index as a string; `header_row` is the
/// 0-based row supplying field names. Cells keep their Excel type — a number
/// stays a JSON number — rather than being stringified, because a spreadsheet
/// is one of the few sources that actually knows its types.
pub fn decode(
    bytes: &[u8],
    sheet: Option<&str>,
    header_row: usize,
) -> Result<Vec<Value>, FaucetError> {
    decode_bounded(
        bytes,
        sheet,
        header_row,
        super::budget::MAX_DEFAULT_DECODED_BYTES,
    )
}

/// [`decode`], refusing a workbook whose parts decompress to more than
/// `max_decoded_bytes`, or whose shared-string table declares more strings
/// than its part could hold, before the workbook is opened.
pub fn decode_bounded(
    bytes: &[u8],
    sheet: Option<&str>,
    header_row: usize,
    max_decoded_bytes: u64,
) -> Result<Vec<Value>, FaucetError> {
    use calamine::{Reader, Xlsx};
    check_parts(bytes, max_decoded_bytes)?;
    // Borrow the body rather than copying it: `&[u8]` is `Read + Seek`, so a
    // `to_vec()` here would be a second whole-file allocation on top of the one
    // calamine makes.
    let mut wb: Xlsx<_> = calamine::open_workbook_from_rs(std::io::Cursor::new(bytes))
        .map_err(|e| FaucetError::Source(format!("xlsx: opening workbook: {e}")))?;
    let names = wb.sheet_names().to_vec();
    let name = resolve_sheet(&names, sheet)?;
    check_sheet_extent(&mut wb, &name, header_row, "xlsx", max_decoded_bytes)?;
    let range = wb
        .worksheet_range(&name)
        .map_err(|e| FaucetError::Source(format!("xlsx: reading sheet '{name}': {e}")))?;
    let Some(header_at) = super::xlsx_header_index(
        range.start().map(|(row, _)| row),
        range.height(),
        header_row,
        "xlsx",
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
        .map(|(i, c)| {
            let label = cell_to_string(c);
            if label.is_empty() {
                format!("column_{i}")
            } else {
                label
            }
        })
        .collect();
    // Rows are keyed by header, so a repeated (or blank-defaulted) label would
    // silently drop a column (CORE-37) — the CSV reader's rule.
    let mut seen = std::collections::HashMap::with_capacity(headers.len());
    for (i, header) in headers.iter().enumerate() {
        if let Some(first) = seen.insert(header.as_str(), i) {
            return Err(FaucetError::Source(format!(
                "xlsx: sheet '{name}' repeats the header `{header}` at columns {first} \
                 and {i}; rows are keyed by header, so one column would be lost — rename it"
            )));
        }
    }
    // A calamine range is rectangular, so every row is exactly as wide as the
    // header and each cell has its own (now unique) key.
    let timestamps = timestamp_columns(range.rows().skip(header_at + 1));
    // Every row is an object holding one value per header: charge the least it
    // can hold before any row is built, then each row as it is built, so a
    // sheet decoding past `max_decoded_bytes` is refused rather than exhausting
    // memory.
    let mut budget = super::budget::DecodeBudget::new(max_decoded_bytes);
    let what = format!("xlsx sheet '{name}'");
    let per_row = headers.iter().fold(0u64, |acc, h| {
        acc.saturating_add(std::mem::size_of::<Value>() as u64)
            .saturating_add(h.len() as u64)
    });
    let rows = range.height().saturating_sub(header_at + 1) as u64;
    budget.charge(rows.saturating_mul(per_row), &what)?;
    budget.reset();
    let mut out = Vec::new();
    for row in range.rows().skip(header_at + 1) {
        let obj: Map<String, Value> = headers
            .iter()
            .cloned()
            .zip(
                row.iter()
                    .enumerate()
                    .map(|(i, c)| cell_to_value_in(c, timestamps.get(i).copied().unwrap_or(false))),
            )
            .collect();
        let obj = Value::Object(obj);
        budget.charge_value(&obj, &what)?;
        out.push(obj);
    }
    Ok(out)
}

/// A name, an index-as-string, or the first sheet.
///
/// A name that looks like a number is tried as a name **first**, so a worksheet
/// genuinely called "2024" is not read as sheet index 2024 (or, worse, as a
/// different sheet that happens to be at that index).
fn resolve_sheet(names: &[String], sheet: Option<&str>) -> Result<String, FaucetError> {
    match sheet {
        Some(s) if names.iter().any(|n| n == s) => Ok(s.to_string()),
        Some(s) => match s.parse::<usize>() {
            Ok(idx) => names.get(idx).cloned().ok_or_else(|| {
                FaucetError::Source(format!(
                    "xlsx: sheet index {idx} out of range ({} sheets)",
                    names.len()
                ))
            }),
            Err(_) => Err(FaucetError::Source(format!(
                "xlsx: sheet '{s}' not found (available: {})",
                names.join(", ")
            ))),
        },
        None => names
            .first()
            .cloned()
            .ok_or_else(|| FaucetError::Source("xlsx: workbook has no worksheets".into())),
    }
}

/// Write records as a single-worksheet workbook.
///
/// Columns are the first-seen union of every record's keys, so a record that
/// gains a field mid-page widens the sheet rather than losing the field.
/// Numbers and booleans are written as their Excel types; everything else is
/// text, with nested structure re-serialized as JSON rather than dropped.
pub fn encode(records: &[Value], sheet: Option<&str>) -> Result<Vec<u8>, FaucetError> {
    use rust_xlsxwriter::{Workbook, Worksheet};
    super::require_objects(records, "xlsx")?;
    let headers = super::header_union(records);
    let mut book = Workbook::new();
    let mut ws = Worksheet::new();
    let sheet = sheet.unwrap_or(DEFAULT_SHEET);
    ws.set_name(sheet)
        .map_err(|e| FaucetError::Sink(format!("xlsx: naming the worksheet: {e}")))?;
    if records
        .last()
        .and_then(Value::as_object)
        .is_some_and(|record| {
            record
                .values()
                .all(|value| value.is_null() || value.as_str() == Some(""))
        })
    {
        return Err(FaucetError::Sink(format!(
            "xlsx: sheet '{sheet}', row {}: the last record needs a populated cell",
            records.len() + 1
        )));
    }

    let err = |e: rust_xlsxwriter::XlsxError| FaucetError::Sink(format!("xlsx: writing: {e}"));
    for (col, h) in headers.iter().enumerate() {
        ws.write_string(0, col as u16, h.as_str()).map_err(err)?;
    }
    for (row, r) in records.iter().enumerate() {
        let row = (row + 1) as u32;
        for (col, h) in headers.iter().enumerate() {
            let col = col as u16;
            match r.get(h) {
                None | Some(Value::Null) => {}
                Some(Value::Bool(b)) => {
                    ws.write_boolean(row, col, *b).map_err(err)?;
                }
                Some(Value::Number(n)) => match exact_f64(n) {
                    Some(f) => {
                        ws.write_number(row, col, f).map_err(err)?;
                    }
                    // Not exactly representable as a double; write the exact
                    // digits as text instead.
                    None => {
                        ws.write_string(row, col, n.to_string().as_str())
                            .map_err(err)?;
                    }
                },
                Some(other) => {
                    ws.write_string(row, col, super::cell_text(other).as_str())
                        .map_err(err)?;
                }
            }
        }
    }
    book.push_worksheet(ws);
    book.save_to_buffer()
        .map_err(|e| FaucetError::Sink(format!("xlsx: finishing the workbook: {e}")))
}

/// The double form of `n`, but only when that conversion is **exact**.
///
/// xlsx stores every number as an IEEE double, so an integer past 2^53 has no
/// exact cell representation: writing 9007199254740993 as a number stores
/// 9007199254740992 and the run reports success. That is silent corruption of
/// exactly the values — bigint ids, ledger amounts in minor units — most
/// likely to be beyond the range. Returning `None` routes them to text, which
/// keeps every digit; the caller's read-back then yields a string rather than
/// a wrong number, which is visible.
fn exact_f64(n: &serde_json::Number) -> Option<f64> {
    /// Largest integer with an exact f64 (2^53).
    const MAX_EXACT: i64 = 9_007_199_254_740_992;
    if let Some(i) = n.as_i64() {
        return (-MAX_EXACT..=MAX_EXACT).contains(&i).then_some(i as f64);
    }
    if let Some(u) = n.as_u64() {
        return (u <= MAX_EXACT as u64).then_some(u as f64);
    }
    // A float literal is already a double; nothing is lost by writing it.
    n.as_f64()
}

/// An integral double becomes an integer; anything else stays a float.
fn float_to_value(f: f64) -> Value {
    if f.fract() == 0.0 && (i64::MIN as f64..-(i64::MIN as f64)).contains(&f) {
        return Value::from(f as i64);
    }
    serde_json::Number::from_f64(f)
        .map(Value::Number)
        .unwrap_or(Value::Null)
}

/// An Excel date/time cell as text: `YYYY-MM-DD` for a whole day, an ISO
/// timestamp otherwise, an ISO 8601 duration for a time span. The workbook's
/// 1904 date system is honoured. A serial outside chrono's range keeps the
/// raw number.
fn excel_datetime_text(dt: &calamine::ExcelDateTime) -> String {
    excel_datetime_text_in(dt, false)
}

/// [`excel_datetime_text`], always as a timestamp when `timestamp` (a column
/// that holds times), so a value at midnight has its neighbours' shape.
fn excel_datetime_text_in(dt: &calamine::ExcelDateTime, timestamp: bool) -> String {
    if dt.is_duration() {
        return dt
            .as_duration()
            .map_or_else(|| dt.as_f64().to_string(), |d| d.to_string());
    }
    match dt.as_datetime() {
        Some(t) if !timestamp && t.time() == chrono::NaiveTime::MIN => t.date().to_string(),
        Some(t) => t.format("%Y-%m-%dT%H:%M:%S%.f").to_string(),
        None => dt.as_f64().to_string(),
    }
}

fn cell_to_string(cell: &calamine::Data) -> String {
    use calamine::Data;
    match cell {
        Data::String(s) => s.clone(),
        Data::Empty => String::new(),
        Data::DateTime(dt) => excel_datetime_text(dt),
        other => other.to_string(),
    }
}

#[cfg(test)]
fn cell_to_value(cell: &calamine::Data) -> Value {
    cell_to_value_in(cell, false)
}

/// Which columns hold a date/time cell with a time of day: their date/time
/// cells are all written as timestamps.
fn timestamp_columns<'a>(rows: impl Iterator<Item = &'a [calamine::Data]>) -> Vec<bool> {
    let mut out = Vec::new();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if let calamine::Data::DateTime(dt) = cell
                && dt.is_datetime()
                && dt
                    .as_datetime()
                    .is_some_and(|t| t.time() != chrono::NaiveTime::MIN)
            {
                if out.len() <= i {
                    out.resize(i + 1, false);
                }
                out[i] = true;
            }
        }
    }
    out
}

fn cell_to_value_in(cell: &calamine::Data, timestamp: bool) -> Value {
    use calamine::Data;
    match cell {
        Data::Empty => Value::Null,
        Data::String(s) => Value::String(s.clone()),
        Data::Bool(b) => Value::Bool(*b),
        Data::Int(i) => Value::from(*i),
        // xlsx stores every number as a double, so an integer and its float
        // form are the same cell. Mapping an integral double back to an
        // integer is what makes a write→read round trip faithful; without it
        // every count comes back as `1.0`.
        Data::Float(f) => float_to_value(*f),
        Data::DateTime(dt) => Value::String(excel_datetime_text_in(dt, timestamp)),
        Data::DateTimeIso(s) | Data::DurationIso(s) => Value::String(s.clone()),
        Data::Error(e) => Value::String(format!("{e:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_non_object_record_is_refused_not_written_as_an_empty_row() {
        let recs = vec![serde_json::json!({"a": 1}), serde_json::json!("b")];
        let err = encode(&recs, None).unwrap_err().to_string();
        assert!(err.contains("record 1 is not a JSON object"), "{err}");
    }
    use serde_json::json;

    /// `encode`'s workbook with its shared-string part replaced by `sst`.
    fn with_shared_strings(sst: &[u8]) -> Vec<u8> {
        with_replaced_part("xl/sharedStrings.xml", sst)
    }

    fn with_replaced_part(target: &str, contents: &[u8]) -> Vec<u8> {
        use std::io::{Read, Write};
        let base = encode(&[json!({"name": "a"})], None).unwrap();
        let mut zip = zip::ZipArchive::new(std::io::Cursor::new(base)).unwrap();
        let mut out = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        let mut found = false;
        for i in 0..zip.len() {
            let mut part = zip.by_index(i).unwrap();
            let name = String::from_utf8_lossy(part.name_raw()).into_owned();
            let mut body = Vec::new();
            part.read_to_end(&mut body).unwrap();
            if name == target {
                body = contents.to_vec();
                found = true;
            }
            out.start_file(name, opts).unwrap();
            out.write_all(&body).unwrap();
        }
        assert!(found, "the workbook has no {target} part");
        out.finish().unwrap().into_inner()
    }

    #[test]
    fn a_workbook_declaring_more_strings_than_it_holds_is_refused() {
        let bomb = with_shared_strings(
            br#"<?xml version="1.0" encoding="UTF-8"?><sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="1" uniqueCount="10000000000000"><si><t>name</t></si><si><t>a</t></si></sst>"#,
        );
        assert!(bomb.len() < 16 * 1024, "{}", bomb.len());
        let err = decode(&bomb, None, 0).unwrap_err();
        assert!(
            err.to_string()
                .contains("declares 10000000000000 shared strings"),
            "{err}"
        );
    }

    #[test]
    fn a_shared_string_count_above_the_true_count_is_accepted_within_the_part() {
        let ok = with_shared_strings(
            br#"<?xml version="1.0" encoding="UTF-8"?><sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="99" uniqueCount="5"><si><t>name</t></si><si><t>a</t></si></sst>"#,
        );
        assert_eq!(decode(&ok, None, 0).unwrap(), vec![json!({"name": "a"})]);
    }

    #[test]
    fn a_shared_string_part_that_inflates_past_the_limit_is_refused() {
        let mut sst = br#"<?xml version="1.0" encoding="UTF-8"?><sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" uniqueCount="2"><si><t>name</t></si><si><t>a</t></si>"#.to_vec();
        sst.extend(std::iter::repeat_n(b' ', 200_000));
        sst.extend_from_slice(b"</sst>");
        let bomb = with_shared_strings(&sst);
        assert!(bomb.len() < 16 * 1024, "{}", bomb.len());
        let err = decode_bounded(&bomb, None, 0, 64 * 1024).unwrap_err();
        assert!(err.to_string().contains("max_decoded_bytes"), "{err}");
        assert_eq!(
            decode_bounded(&bomb, None, 0, 1 << 20).unwrap(),
            vec![json!({"name": "a"})]
        );
    }

    #[test]
    fn strings_that_would_pass_the_limit_are_refused() {
        let mut sst = br#"<?xml version="1.0" encoding="UTF-8"?><sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" uniqueCount="40000"><si><t>name</t></si><si><t>a</t></si>"#.to_vec();
        sst.extend(std::iter::repeat_n(b' ', 200_000));
        sst.extend_from_slice(b"</sst>");
        let err = decode_bounded(&with_shared_strings(&sst), None, 0, 300_000).unwrap_err();
        assert!(err.to_string().contains("max_decoded_bytes"), "{err}");
    }

    #[test]
    fn input_that_is_not_a_zip_is_left_to_the_workbook_reader() {
        let err = decode(b"not a workbook", None, 0).unwrap_err();
        assert!(err.to_string().contains("opening workbook"), "{err}");
        assert!(check_parts(b"not a workbook", 10).is_ok());
    }

    #[test]
    fn a_workbook_round_trips_with_its_types() {
        let recs = vec![
            json!({"id": 1, "name": "ada", "ok": true}),
            json!({"id": 2, "name": "grace", "ok": false}),
        ];
        let bytes = encode(&recs, None).expect("encode");
        let back = decode(&bytes, None, 0).expect("decode");
        assert_eq!(back, recs, "numbers and booleans survive as themselves");
    }

    #[test]
    fn columns_are_the_union_and_a_missing_cell_is_null() {
        let bytes = encode(&[json!({"a": 1}), json!({"b": 2})], None).expect("encode");
        let back = decode(&bytes, None, 0).expect("decode");
        assert_eq!(
            back,
            vec![json!({"a": 1, "b": null}), json!({"a": null, "b": 2})]
        );
    }

    #[test]
    fn a_trailing_record_without_a_cell_fails_to_encode() {
        for last in [json!({}), json!({"value": null}), json!({"value": ""})] {
            let err = encode(&[json!({"value": 1}), last], Some("Data")).unwrap_err();
            assert!(matches!(err, FaucetError::Sink(_)));
            assert!(err.to_string().contains("sheet 'Data', row 3"), "{err}");
        }
        let err = encode(&[json!({})], None).unwrap_err();
        assert!(err.to_string().contains("row 2"), "{err}");
    }

    #[test]
    fn blank_rows_before_a_populated_last_row_keep_their_positions() {
        let records = [
            json!({}),
            json!({"id": 1}),
            json!({"id": ""}),
            json!({"id": null}),
            json!({"id": 0, "flag": false, "space": " "}),
        ];
        let bytes = encode(&records, None).unwrap();
        assert_eq!(
            decode(&bytes, None, 0).unwrap(),
            vec![
                json!({"id": null, "flag": null, "space": null}),
                json!({"id": 1, "flag": null, "space": null}),
                json!({"id": null, "flag": null, "space": null}),
                json!({"id": null, "flag": null, "space": null}),
                records[4].clone(),
            ]
        );
    }

    fn with_sheet_rows(rows: &str) -> Vec<u8> {
        let xml = format!(
            r#"<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>{rows}</sheetData></worksheet>"#
        );
        with_replaced_part("xl/worksheets/sheet1.xml", xml.as_bytes())
    }

    #[test]
    fn missing_formula_caches_fail_even_at_the_end_of_a_sheet() {
        for (rows, position) in [
            (
                r#"<row r="2"><c r="A2"><f>1+1</f></c></row>"#,
                "row 2, column 1",
            ),
            (
                r#"<row r="2"><c r="A2" t="n"><f>1+1</f><v/></c></row>"#,
                "row 2, column 1",
            ),
            (
                r#"<row r="2"><c r="A2" t="str"><f>IF(TRUE,"","x")</f></c></row>"#,
                "row 2, column 1",
            ),
            (
                r#"<row r="2"><c r="A2"><f t="shared" si="0" ref="A2:A3">1+1</f><v>2</v></c></row><row r="3"><c r="A3"><f t="shared" si="0"/></c></row>"#,
                "row 3, column 1",
            ),
        ] {
            let data = with_sheet_rows(&format!(
                r#"<row r="1"><c r="A1" t="str"><v>value</v></c></row>{rows}"#
            ));
            let err = decode(&data, None, 0).unwrap_err();
            assert!(matches!(err, FaucetError::Source(_)));
            let message = err.to_string();
            assert!(message.contains(position), "{message}");
            assert!(
                message.contains("formula has no cached result"),
                "{message}"
            );
        }
    }

    #[test]
    fn cached_empty_strings_and_other_typed_results_are_read() {
        let data = with_sheet_rows(concat!(
            r#"<row r="1"><c r="A1" t="str"><v>value</v></c></row>"#,
            r#"<row r="2"><c r="A2"><f>1-1</f><v>0</v></c></row>"#,
            r#"<row r="3"><c r="A3" t="b"><f>FALSE()</f><v>0</v></c></row>"#,
            r#"<row r="4"><c r="A4" t="e"><f>1/0</f><v>#DIV/0!</v></c></row>"#,
            r#"<row r="5"><c r="A5" t="str"><f>IF(TRUE,"","x")</f><v/></c></row>"#,
            r#"<row r="6"><c r="A6" t="str"><f>IF(TRUE,"","x")</f><v></v></c></row>"#,
        ));
        assert_eq!(
            decode(&data, None, 0).unwrap(),
            vec![
                json!({"value": 0}),
                json!({"value": false}),
                json!({"value": "Div0"}),
                json!({"value": ""}),
                json!({"value": ""}),
            ]
        );
    }

    #[test]
    fn an_explicit_header_skips_uncached_formulas_only_above_it() {
        let data = with_sheet_rows(concat!(
            r#"<row r="1"><c r="A1"><f>1+1</f></c></row>"#,
            r#"<row r="2"><c r="A2" t="str"><v>value</v></c></row>"#,
            r#"<row r="3"><c r="A3"><v>3</v></c></row>"#,
        ));
        assert_eq!(decode(&data, None, 1).unwrap(), vec![json!({"value": 3})]);
        let err = decode(&data, None, 0).unwrap_err().to_string();
        assert!(err.contains("row 1, column 1"), "{err}");

        let data = with_sheet_rows(concat!(
            r#"<row r="1"><c r="A1" t="str"><v>preamble</v></c></row>"#,
            r#"<row r="2"><c r="A2"><f>1+1</f></c></row>"#,
            r#"<row r="3"><c r="A3"><v>3</v></c></row>"#,
        ));
        let err = decode(&data, None, 1).unwrap_err().to_string();
        assert!(err.contains("row 2, column 1"), "{err}");
    }

    #[test]
    fn numeric_cells_at_the_signed_integer_boundaries_keep_their_value() {
        let lower = i64::MIN as f64;
        let upper = -lower;
        let values = [lower.next_down(), lower, upper.next_down(), upper];
        let mut book = rust_xlsxwriter::Workbook::new();
        let sheet = book.add_worksheet();
        sheet.write_string(0, 0, "value").unwrap();
        for (row, value) in values.into_iter().enumerate() {
            sheet.write_number(row as u32 + 1, 0, value).unwrap();
        }
        let rows = decode(&book.save_to_buffer().unwrap(), None, 0).unwrap();
        assert_eq!(rows[0]["value"], json!(lower.next_down()));
        assert_eq!(rows[1]["value"].as_i64(), Some(i64::MIN));
        assert_eq!(rows[2]["value"].as_i64(), Some(9_223_372_036_854_774_784));
        assert_eq!(rows[3]["value"], json!(upper));
        assert!(rows[3]["value"].as_i64().is_none());
    }

    #[test]
    fn repeated_or_colliding_headers_are_refused() {
        let bytes = encode(
            &[json!({"a": "x", "b": "x"}), json!({"a": 1, "b": 2})],
            None,
        )
        .expect("encode");
        let err = decode(&bytes, None, 1).expect_err("dup").to_string();
        assert!(err.contains("`x` at columns 0 and 1"), "{err}");
        // A blank header defaults to `column_<i>`, which may collide with a real one.
        let bytes = encode(
            &[json!({"a": null, "b": "column_0"}), json!({"a": 1, "b": 2})],
            None,
        )
        .expect("encode");
        let err = decode(&bytes, None, 1).expect_err("blank").to_string();
        assert!(err.contains("`column_0`"), "{err}");
    }

    #[test]
    fn a_named_sheet_is_written_and_selected_back() {
        let bytes = encode(&[json!({"a": 1})], Some("Data")).expect("encode");
        assert!(decode(&bytes, Some("Data"), 0).is_ok());
        // An index selects it too.
        assert!(decode(&bytes, Some("0"), 0).is_ok());
        let err = decode(&bytes, Some("Nope"), 0).expect_err("missing sheet");
        assert!(err.to_string().contains("available: Data"), "{err}");
    }

    #[test]
    fn an_empty_workbook_reads_back_as_zero_records_not_an_error() {
        // A sink that wrote an empty page produces exactly this; failing here
        // would turn "no data" into a pipeline failure.
        let bytes = encode(&[], None).expect("encode");
        for header_row in [0, 2] {
            assert!(decode(&bytes, None, header_row).expect("decode").is_empty());
        }
    }

    #[test]
    fn a_header_row_beyond_the_sheet_is_an_error_naming_the_row() {
        let bytes = encode(&[json!({"a": 1})], None).expect("encode");
        let err = decode(&bytes, None, 99).expect_err("out of range");
        assert!(err.to_string().contains("header_row 99"), "{err}");
    }

    #[test]
    fn a_sheet_whose_cells_span_too_large_a_range_is_refused() {
        let mut book = rust_xlsxwriter::Workbook::new();
        let ws = book.add_worksheet();
        ws.write_string(0, 0, "id").unwrap();
        ws.write_string(1_048_575, 16_383, "far").unwrap();
        let err = decode(&book.save_to_buffer().unwrap(), None, 0)
            .unwrap_err()
            .to_string();
        assert!(err.contains("used range spans"), "{err}");
    }

    #[test]
    fn header_row_counts_sheet_rows_even_below_leading_blank_rows() {
        let mut book = rust_xlsxwriter::Workbook::new();
        let ws = book.add_worksheet();
        ws.write_string(2, 0, "id").unwrap();
        ws.write_string(2, 1, "name").unwrap();
        for (r, (id, name)) in [(1.0, "a"), (2.0, "b")].into_iter().enumerate() {
            ws.write_number(3 + r as u32, 0, id).unwrap();
            ws.write_string(3 + r as u32, 1, name).unwrap();
        }
        let bytes = book.save_to_buffer().unwrap();
        let want = vec![json!({"id": 1, "name": "a"}), json!({"id": 2, "name": "b"})];
        assert_eq!(decode(&bytes, None, 2).unwrap(), want);
        // The default still means the first row with content.
        assert_eq!(decode(&bytes, None, 0).unwrap(), want);
        let err = decode(&bytes, None, 1).unwrap_err().to_string();
        assert!(err.contains("header_row 1 is blank"), "{err}");
    }

    #[test]
    fn an_interior_blank_header_uses_positional_names() {
        let mut book = rust_xlsxwriter::Workbook::new();
        let sheet = book.add_worksheet();
        sheet.write_string(0, 0, "preamble").unwrap();
        sheet.write_number(2, 0, 1).unwrap();
        sheet.write_number(2, 1, 2).unwrap();
        let bytes = book.save_to_buffer().unwrap();

        assert_eq!(
            decode(&bytes, None, 1).unwrap(),
            vec![json!({"column_0": 1, "column_1": 2})]
        );
    }

    #[test]
    fn nested_structure_is_kept_as_json_text_rather_than_dropped() {
        let bytes = encode(&[json!({"a": {"k": 1}})], None).expect("encode");
        let back = decode(&bytes, None, 0).expect("decode");
        assert_eq!(back, vec![json!({"a": r#"{"k":1}"#})]);
    }

    #[test]
    fn a_sheet_index_out_of_range_names_the_count() {
        let bytes = encode(&[json!({"a": 1})], None).expect("encode");
        let err = decode(&bytes, Some("7"), 0).expect_err("index 7");
        assert!(err.to_string().contains("out of range"), "{err}");
    }

    #[test]
    fn a_non_string_header_cell_is_stringified_rather_than_dropped() {
        // A worksheet whose header row holds numbers still names its columns;
        // dropping them would silently shift every value.
        let bytes = encode(&[json!({"2024": "q1", "flag": true})], None).expect("encode");
        let back = decode(&bytes, None, 0).expect("decode");
        assert_eq!(back, vec![json!({"2024": "q1", "flag": true})]);
    }

    #[test]
    fn a_blank_cell_reads_back_as_null() {
        let bytes = encode(&[json!({"a": 1, "b": null})], None).expect("encode");
        let back = decode(&bytes, None, 0).expect("decode");
        assert_eq!(back, vec![json!({"a": 1, "b": null})]);
    }

    #[test]
    fn not_a_workbook_is_an_error_not_a_panic() {
        let err = decode(b"id,name\n1,ada\n", None, 0).expect_err("csv is not xlsx");
        assert!(err.to_string().contains("opening workbook"), "{err}");
    }

    #[test]
    fn an_integral_double_reads_back_as_an_integer() {
        // xlsx has only doubles, so without this a round-tripped count comes
        // back as `1.0` and every downstream equality check breaks.
        assert_eq!(float_to_value(1.0), json!(1));
        assert_eq!(float_to_value(-3.0), json!(-3));
        assert_eq!(float_to_value(1.5), json!(1.5));
        assert_eq!(float_to_value(f64::NAN), Value::Null);
    }

    #[test]
    fn a_sheet_named_like_a_number_is_matched_by_name_first() {
        let bytes = encode(&[json!({"a": 1})], Some("2024")).expect("encode");
        // Without the name-first rule this would be read as index 2024.
        assert!(decode(&bytes, Some("2024"), 0).is_ok());
    }

    /// Every `calamine::Data` variant maps to a JSON value. xlsx has no type
    /// system of its own beyond these, so an unmapped variant would silently
    /// become the wrong JSON type on read-back.
    #[test]
    fn every_cell_variant_decodes_to_its_json_shape() {
        use calamine::{CellErrorType, Data, ExcelDateTime, ExcelDateTimeType};
        assert_eq!(cell_to_value(&Data::Empty), Value::Null);
        assert_eq!(cell_to_value(&Data::String("s".into())), json!("s"));
        assert_eq!(cell_to_value(&Data::Bool(true)), json!(true));
        assert_eq!(cell_to_value(&Data::Int(-7)), json!(-7));
        assert_eq!(cell_to_value(&Data::Float(2.5)), json!(2.5));
        // An integral double comes back as an integer, not `3.0`.
        assert_eq!(cell_to_value(&Data::Float(3.0)), json!(3));
        assert_eq!(
            cell_to_value(&Data::DateTimeIso("2026-01-02T03:04:05".into())),
            json!("2026-01-02T03:04:05")
        );
        assert_eq!(
            cell_to_value(&Data::DurationIso("PT1H".into())),
            json!("PT1H")
        );
        // An error cell becomes text rather than being dropped, so a bad cell
        // is visible downstream instead of vanishing.
        assert_eq!(
            cell_to_value(&Data::Error(CellErrorType::Div0)),
            json!("Div0")
        );
        let dt = |v, ty, is_1904| Data::DateTime(ExcelDateTime::new(v, ty, is_1904));
        assert_eq!(
            cell_to_value(&dt(45000.5, ExcelDateTimeType::DateTime, false)),
            json!("2023-03-15T12:00:00")
        );
        assert_eq!(
            cell_to_value(&dt(45000.0, ExcelDateTimeType::DateTime, false)),
            json!("2023-03-15")
        );
        assert_eq!(
            cell_to_value(&dt(43538.0, ExcelDateTimeType::DateTime, true)),
            json!("2023-03-15"),
            "the 1904 date system is honoured"
        );
        assert_eq!(
            cell_to_value(&dt(1.5, ExcelDateTimeType::TimeDelta, false)),
            json!("PT129600S")
        );
        assert_eq!(
            cell_to_string(&dt(45000.0, ExcelDateTimeType::DateTime, false)),
            "2023-03-15"
        );
        assert_eq!(
            cell_to_value(&dt(1e12, ExcelDateTimeType::DateTime, false)),
            json!("1000000000000")
        );
    }

    /// #862 L-168: in a column that holds times, a value at midnight is a
    /// timestamp like its neighbours; a date-only column stays dates.
    #[test]
    fn a_midnight_value_in_a_timestamp_column_keeps_the_timestamp_shape() {
        use calamine::{Data, ExcelDateTime, ExcelDateTimeType};
        let dt = |v| Data::DateTime(ExcelDateTime::new(v, ExcelDateTimeType::DateTime, false));
        let rows = [
            vec![dt(45000.0), dt(45000.0), Data::Int(1)],
            vec![dt(45000.5), dt(45001.0), Data::Empty],
        ];
        let cols = timestamp_columns(rows.iter().map(Vec::as_slice));
        assert_eq!(cols, vec![true]);
        assert_eq!(
            cell_to_value_in(&rows[0][0], cols[0]),
            json!("2023-03-15T00:00:00")
        );
        assert_eq!(cell_to_value_in(&rows[0][1], false), json!("2023-03-15"));
        let span = Data::DateTime(ExcelDateTime::new(1.5, ExcelDateTimeType::TimeDelta, false));
        assert_eq!(cell_to_value_in(&span, true), json!("PT129600S"));
    }

    /// Header cells are read as text. An empty header must be the empty
    /// string, not the word "Empty" — that string becomes a record key.
    #[test]
    fn header_cells_stringify_without_leaking_the_debug_form() {
        use calamine::Data;
        assert_eq!(cell_to_string(&Data::String("name".into())), "name");
        assert_eq!(cell_to_string(&Data::Empty), "");
        assert_eq!(cell_to_string(&Data::Int(3)), "3");
        assert_eq!(cell_to_string(&Data::Bool(true)), "true");
    }

    /// `float_to_value` is what keeps a write→read round trip faithful; a
    /// non-finite double has no JSON number form and must not panic.
    #[test]
    fn a_non_finite_double_becomes_null_rather_than_panicking() {
        assert_eq!(float_to_value(f64::NAN), Value::Null);
        assert_eq!(float_to_value(f64::INFINITY), Value::Null);
        assert_eq!(float_to_value(-0.0), json!(0));
    }

    /// The guard that decides number-vs-text. Every branch matters: an i64
    /// past 2^53, a u64 past it, and a plain float that is always exact.
    #[test]
    fn only_exactly_representable_numbers_are_written_as_numbers() {
        use serde_json::Number;
        let n = |v: &str| -> Number { serde_json::from_str(v).expect("number") };
        assert_eq!(exact_f64(&n("0")), Some(0.0));
        assert_eq!(exact_f64(&n("-1")), Some(-1.0));
        assert_eq!(exact_f64(&n("9007199254740992")), Some(9007199254740992.0));
        assert_eq!(
            exact_f64(&n("-9007199254740992")),
            Some(-9007199254740992.0)
        );
        // One past 2^53 in each direction has no exact double.
        assert_eq!(exact_f64(&n("9007199254740993")), None);
        assert_eq!(exact_f64(&n("-9007199254740993")), None);
        assert_eq!(exact_f64(&n("9223372036854775807")), None);
        // A u64 beyond i64::MAX takes the unsigned branch.
        assert_eq!(exact_f64(&n("18446744073709551615")), None);
        // A float literal is already a double, so nothing is lost.
        assert_eq!(exact_f64(&n("1.5")), Some(1.5));
        assert_eq!(exact_f64(&n("1e300")), Some(1e300));
    }

    /// The regression itself, end to end: a bigint must survive as digits.
    /// Writing it as a number stores 9007199254740992 and reports success —
    /// silent corruption of exactly the ids most likely to be that large.
    #[test]
    fn an_integer_past_2_53_keeps_its_digits_instead_of_rounding() {
        let recs = vec![json!({ "id": 9007199254740993i64, "small": 42 })];
        let bytes = encode(&recs, None).expect("encode");
        let back = decode(&bytes, None, 0).expect("decode");
        assert_eq!(back.len(), 1);
        assert_eq!(
            back[0]["id"],
            Value::String("9007199254740993".into()),
            "the exact digits must survive, as text"
        );
        // A value inside the exact range is still a typed number.
        assert_eq!(back[0]["small"], json!(42));
    }

    /// #789 FILE-07: a date-formatted cell in a real workbook reads back as a
    /// date, not the serial number.
    #[test]
    fn a_date_cell_reads_back_as_a_date() {
        use rust_xlsxwriter::{ExcelDateTime, Format, Workbook};
        let mut wb = Workbook::new();
        let ws = wb.add_worksheet();
        ws.write_string(0, 0, "day").unwrap();
        ws.write_string(0, 1, "at").unwrap();
        let date = Format::new().set_num_format("yyyy-mm-dd");
        let stamp = Format::new().set_num_format("yyyy-mm-dd hh:mm:ss");
        ws.write_datetime_with_format(1, 0, ExcelDateTime::from_ymd(2023, 3, 15).unwrap(), &date)
            .unwrap();
        ws.write_datetime_with_format(
            1,
            1,
            ExcelDateTime::parse_from_str("2023-03-15 12:30:00").unwrap(),
            &stamp,
        )
        .unwrap();
        let bytes = wb.save_to_buffer().unwrap();
        assert_eq!(
            decode(&bytes, None, 0).unwrap(),
            vec![json!({"day": "2023-03-15", "at": "2023-03-15T12:30:00"})]
        );
    }
}
