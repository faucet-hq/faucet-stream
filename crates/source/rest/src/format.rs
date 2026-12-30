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
/// CSV dialect for the REST reader. `flexible` is always on — a short or long
/// row is padded/kept rather than erroring, matching every other CSV path in
/// the repo — so only the three characters that actually vary live here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CsvDialect {
    /// Field delimiter.
    pub delimiter: u8,
    /// Whether the first row names the fields.
    pub has_headers: bool,
    /// Quote character.
    pub quote: u8,
}

impl Default for CsvDialect {
    fn default() -> Self {
        Self {
            delimiter: b',',
            has_headers: true,
            quote: b'"',
        }
    }
}

/// Parse CSV bytes with an explicit dialect (#670 L29).
pub async fn parse_csv_with(bytes: &[u8], dialect: CsvDialect) -> Result<Vec<Value>, FaucetError> {
    parse_csv_inner(bytes, dialect, &[]).await
}

/// [`parse_csv_with`], mapping any field equal to one of `null_values` to JSON
/// `null` (`csv_null_values`, #754). Headers are never mapped.
pub async fn parse_csv_with_nulls(
    bytes: &[u8],
    dialect: CsvDialect,
    null_values: &[String],
) -> Result<Vec<Value>, FaucetError> {
    parse_csv_inner(bytes, dialect, null_values).await
}

pub async fn parse_csv(
    bytes: &[u8],
    delimiter: u8,
    has_headers: bool,
) -> Result<Vec<Value>, FaucetError> {
    parse_csv_inner(
        bytes,
        CsvDialect {
            delimiter,
            has_headers,
            ..Default::default()
        },
        &[],
    )
    .await
}

async fn parse_csv_inner(
    bytes: &[u8],
    dialect: CsvDialect,
    nulls: &[String],
) -> Result<Vec<Value>, FaucetError> {
    let CsvDialect {
        delimiter,
        has_headers,
        quote,
    } = dialect;
    use futures::StreamExt as _;
    let mut rdr = csv_async::AsyncReaderBuilder::new()
        .has_headers(false)
        .delimiter(delimiter)
        .quote(quote)
        .flexible(true)
        .create_reader(bytes);
    let mut records = rdr.records();
    let mut headers: Option<Vec<String>> = None;
    let mut out = Vec::new();
    while let Some(rec) = records.next().await {
        let rec = rec.map_err(|e| FaucetError::Source(format!("rest: CSV parse error: {e}")))?;
        if has_headers && headers.is_none() {
            headers = Some(header_names(&rec)?);
            continue;
        }
        out.push(Value::Object(csv_record_to_object(
            &rec,
            headers.as_deref(),
            nulls,
        )?));
    }
    Ok(out)
}

/// The single definition of how a CSV record becomes a JSON object — header-
/// derived keys with the `column_<i>` fallback, all-`String` values. Shared by
/// the `Value` path ([`parse_csv`]) and both NDJSON converters so the encodings
/// can never drift apart (the parity tests additionally pin them byte-identical).
fn csv_record_to_object(
    rec: &csv_async::StringRecord,
    headers: Option<&[String]>,
    nulls: &[String],
) -> Result<Map<String, Value>, FaucetError> {
    use serde_json::map::Entry;

    let mut obj = Map::new();
    for (i, field) in rec.iter().enumerate() {
        let key = headers
            .and_then(|h| h.get(i).cloned())
            .unwrap_or_else(|| format!("column_{i}"));
        match obj.entry(key) {
            Entry::Vacant(entry) => {
                let value = if is_null_field(field, nulls) {
                    Value::Null
                } else {
                    Value::String(field.to_string())
                };
                entry.insert(value);
            }
            Entry::Occupied(entry) => {
                let location = rec
                    .position()
                    .map(|pos| format!(" line {}", pos.line()))
                    .unwrap_or_default();
                return Err(FaucetError::Source(format!(
                    "rest: CSV{location}: extra field at column {i} (0-based) would overwrite header {:?}. Rename that header",
                    entry.key()
                )));
            }
        }
    }
    Ok(obj)
}

/// The header row's names; a repeated name is refused, since rows are keyed by
/// header and the later column would silently replace the earlier one.
fn header_names(rec: &csv_async::StringRecord) -> Result<Vec<String>, FaucetError> {
    let names = name_empty_headers(rec.iter().map(str::to_string).collect());
    check_unique_headers(&names, "CSV")?;
    Ok(names)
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

fn check_unique_headers(names: &[String], what: &str) -> Result<(), FaucetError> {
    let mut seen = std::collections::HashMap::with_capacity(names.len());
    for (i, name) in names.iter().enumerate() {
        if let Some(first) = seen.insert(name.as_str(), i) {
            let shown = if name.is_empty() { "(empty)" } else { name };
            return Err(FaucetError::Source(format!(
                "rest: {what} header {shown:?} repeats at columns {first} and {i}; rows are \
                 keyed by header name, so one column would be lost — rename one of them"
            )));
        }
    }
    Ok(())
}

fn is_null_field(field: &str, nulls: &[String]) -> bool {
    nulls.iter().any(|n| n == field)
}

/// [`csv_record_to_object`] serialized as one NDJSON line (no trailing newline).
fn csv_record_to_ndjson_line(
    rec: &csv_async::StringRecord,
    headers: Option<&[String]>,
    nulls: &[String],
) -> Result<String, FaucetError> {
    let record = csv_record_to_object(rec, headers, nulls)?;
    serde_json::to_string(&Value::Object(record))
        .map_err(|e| FaucetError::Source(format!("rest: CSV→NDJSON encode error: {e}")))
}

/// Stream CSV bytes straight to newline-delimited JSON **without materializing a
/// `Vec<Value>`** — the native byte-passthrough source path (#633).
///
/// Emits the *identical* NDJSON the `Value` path would (`parse_csv` →
/// `serde_json::to_string` per record): the same header-derived keys (missing →
/// `column_<i>`) and the same all-`String` values, so switching to this path does
/// not change the bytes BigQuery loads (and hence its autodetected schema). The
/// difference is memory: one record is held at a time instead of the whole page,
/// so peak is `O(output bytes)` (~1× the data) rather than `Vec<serde_json::Value>`'s
/// ~15–20× overhead. Returns the NDJSON bytes and the data-row count.
pub async fn csv_to_ndjson(
    bytes: &[u8],
    delimiter: u8,
    has_headers: bool,
) -> Result<(Vec<u8>, u64), FaucetError> {
    csv_to_ndjson_with_nulls(bytes, delimiter, has_headers, &[]).await
}

/// [`csv_to_ndjson`] with `csv_null_values` mapping (#754).
pub async fn csv_to_ndjson_with_nulls(
    bytes: &[u8],
    delimiter: u8,
    has_headers: bool,
    null_values: &[String],
) -> Result<(Vec<u8>, u64), FaucetError> {
    csv_to_ndjson_with_options(bytes, delimiter, b'"', has_headers, null_values).await
}

/// [`csv_to_ndjson_with_nulls`] with an explicit quote character, so a
/// `csv_quote` other than `"` parses exactly as the `Value` path does.
pub async fn csv_to_ndjson_with_options(
    bytes: &[u8],
    delimiter: u8,
    quote: u8,
    has_headers: bool,
    null_values: &[String],
) -> Result<(Vec<u8>, u64), FaucetError> {
    use futures::StreamExt as _;
    let mut rdr = csv_async::AsyncReaderBuilder::new()
        .has_headers(false)
        .delimiter(delimiter)
        .quote(quote)
        .flexible(true)
        .create_reader(bytes);
    let mut records = rdr.records();
    let mut headers: Option<Vec<String>> = None;
    let mut out: Vec<u8> = Vec::new();
    let mut count = 0u64;
    while let Some(rec) = records.next().await {
        let rec = rec.map_err(|e| FaucetError::Source(format!("rest: CSV parse error: {e}")))?;
        if has_headers && headers.is_none() {
            headers = Some(header_names(&rec)?);
            continue;
        }
        let line = csv_record_to_ndjson_line(&rec, headers.as_deref(), null_values)?;
        out.extend_from_slice(line.as_bytes());
        out.push(b'\n');
        count += 1;
    }
    Ok((out, count))
}

/// Chunk size at which the streaming converter yields accumulated NDJSON.
const NDJSON_STREAM_CHUNK: usize = 256 * 1024;

/// Stream CSV from an async reader straight to NDJSON **chunks**, holding only one
/// record + a bounded (~256 KiB) output buffer at a time — never the whole page
/// (#633). This is the true-streaming form of [`csv_to_ndjson`]: fed the HTTP
/// response body, it lets `load_native` push bytes into a resumable upload with
/// peak memory independent of the page/row count. Per-record encoding is
/// byte-identical to [`csv_to_ndjson`] / the `Value` path (all-`String` fields,
/// header-derived keys, `column_<i>` fallback).
pub fn csv_reader_to_ndjson_stream<R>(
    reader: R,
    delimiter: u8,
    has_headers: bool,
) -> impl futures::Stream<Item = Result<Vec<u8>, FaucetError>> + Send
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    csv_reader_to_ndjson_stream_with_nulls(reader, delimiter, has_headers, Vec::new())
}

/// [`csv_reader_to_ndjson_stream`] with `csv_null_values` mapping (#754).
pub fn csv_reader_to_ndjson_stream_with_nulls<R>(
    reader: R,
    delimiter: u8,
    has_headers: bool,
    null_values: Vec<String>,
) -> impl futures::Stream<Item = Result<Vec<u8>, FaucetError>> + Send
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    csv_reader_to_ndjson_stream_with_options(reader, delimiter, b'"', has_headers, null_values)
}

/// [`csv_reader_to_ndjson_stream_with_nulls`] with an explicit quote character,
/// so a `csv_quote` other than `"` parses exactly as the `Value` path does.
pub fn csv_reader_to_ndjson_stream_with_options<R>(
    reader: R,
    delimiter: u8,
    quote: u8,
    has_headers: bool,
    null_values: Vec<String>,
) -> impl futures::Stream<Item = Result<Vec<u8>, FaucetError>> + Send
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    use futures::StreamExt as _;
    async_stream::try_stream! {
        let mut rdr = csv_async::AsyncReaderBuilder::new()
            .has_headers(false)
            .delimiter(delimiter)
            .quote(quote)
            .flexible(true)
            .create_reader(reader);
        let mut records = rdr.records();
        let mut headers: Option<Vec<String>> = None;
        let mut buf: Vec<u8> = Vec::with_capacity(NDJSON_STREAM_CHUNK + 4096);
        while let Some(rec) = records.next().await {
            let rec = rec.map_err(|e| match e.kind() {
                csv_async::ErrorKind::Io(io) => read_error("CSV", io),
                _ => FaucetError::Source(format!("rest: CSV parse error: {e}")),
            })?;
            if has_headers && headers.is_none() {
                headers = Some(header_names(&rec)?);
                continue;
            }
            let line = csv_record_to_ndjson_line(&rec, headers.as_deref(), &null_values)?;
            buf.extend_from_slice(line.as_bytes());
            buf.push(b'\n');
            if buf.len() >= NDJSON_STREAM_CHUNK {
                yield std::mem::take(&mut buf);
            }
        }
        if !buf.is_empty() {
            yield buf;
        }
    }
}

/// Decode CSV from an `AsyncRead` into **bounded pages** of records (#626).
///
/// The `Value`-path twin of [`csv_reader_to_ndjson_stream`]: the reader is fed
/// straight from the HTTP body, and records are emitted in `page_size` chunks,
/// so peak memory is one page rather than the whole result set. The buffering
/// [`parse_csv`] keeps its exact per-record semantics — `flexible(true)`,
/// header-derived keys, `column_<i>` fallback, all-`String` values — so a
/// config that switches onto this path sees identical records.
///
/// `page_size == 0` means "no batching" (the house sentinel): everything lands
/// in one page, matching [`parse_csv`].
pub fn csv_reader_to_value_pages<R>(
    reader: R,
    delimiter: u8,
    has_headers: bool,
    page_size: usize,
) -> impl futures::Stream<Item = Result<Vec<Value>, FaucetError>> + Send
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    csv_reader_to_value_pages_with(
        reader,
        CsvDialect {
            delimiter,
            has_headers,
            ..Default::default()
        },
        page_size,
    )
}

/// [`csv_reader_to_value_pages`] with an explicit dialect (#670 L29).
pub fn csv_reader_to_value_pages_with<R>(
    reader: R,
    dialect: CsvDialect,
    page_size: usize,
) -> impl futures::Stream<Item = Result<Vec<Value>, FaucetError>> + Send
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    csv_reader_to_value_pages_with_nulls(reader, dialect, page_size, Vec::new())
}

/// [`csv_reader_to_value_pages_with`] with `csv_null_values` mapping (#754).
pub fn csv_reader_to_value_pages_with_nulls<R>(
    reader: R,
    dialect: CsvDialect,
    page_size: usize,
    null_values: Vec<String>,
) -> impl futures::Stream<Item = Result<Vec<Value>, FaucetError>> + Send
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    let CsvDialect {
        delimiter,
        has_headers,
        quote,
    } = dialect;
    use futures::StreamExt as _;
    async_stream::try_stream! {
        let mut rdr = csv_async::AsyncReaderBuilder::new()
            .has_headers(false)
            .delimiter(delimiter)
            .quote(quote)
            .flexible(true)
            .create_reader(reader);
        let mut records = rdr.records();
        let mut headers: Option<Vec<String>> = None;
        let mut page: Vec<Value> = Vec::with_capacity(if page_size == 0 { 1024 } else { page_size });
        while let Some(rec) = records.next().await {
            let rec = rec.map_err(|e| match e.kind() {
                csv_async::ErrorKind::Io(io) => read_error("CSV", io),
                _ => FaucetError::Source(format!("rest: CSV parse error: {e}")),
            })?;
            if has_headers && headers.is_none() {
                headers = Some(header_names(&rec)?);
                continue;
            }
            page.push(Value::Object(csv_record_to_object(
                &rec,
                headers.as_deref(),
                &null_values,
            )?));
            if page_size != 0 && page.len() >= page_size {
                yield std::mem::replace(&mut page, Vec::with_capacity(page_size));
            }
        }
        // A trailing partial page, and the empty-result case: a header-only (or
        // zero-byte) body must yield nothing rather than an error.
        if !page.is_empty() {
            yield page;
        }
    }
}

/// A read error from a streamed body, worded for a line over the cap a
/// [`line_capped`](faucet_core::file_format::line_capped) reader enforces.
fn read_error(what: &str, e: &std::io::Error) -> FaucetError {
    match e
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<faucet_core::file_format::LineTooLong>())
    {
        Some(too_long) => FaucetError::Source(format!(
            "rest: a {what} line is longer than {} bytes (the HTTP client's response size \
             limit) — is the body missing its newlines?",
            too_long.max
        )),
        None => FaucetError::Source(format!("rest: {what} read error: {e}")),
    }
}

fn jsonl_line(line: &str, n: usize) -> Result<Option<Value>, FaucetError> {
    let line = line.trim_start_matches('\u{feff}').trim();
    if line.is_empty() {
        return Ok(None);
    }
    faucet_core::fidelity::from_str(line)
        .map(Some)
        .map_err(|e| FaucetError::Source(format!("rest: JSONL line {n} is not valid JSON: {e}")))
}

/// Parse a whole JSON Lines body (#768). Blank lines are skipped.
pub fn parse_jsonl(bytes: &[u8]) -> Result<Vec<Value>, FaucetError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|e| FaucetError::Source(format!("rest: JSONL body is not UTF-8: {e}")))?;
    let mut out = Vec::new();
    for (i, line) in text.lines().enumerate() {
        if let Some(v) = jsonl_line(line, i + 1)? {
            out.push(v);
        }
    }
    Ok(out)
}

/// Stream a JSON Lines body into pages of `page_size` records (#768). Only one
/// line and one page are held at a time; `0` means one page for the whole body.
pub fn jsonl_reader_to_value_pages<R>(
    reader: R,
    page_size: usize,
) -> impl futures::Stream<Item = Result<Vec<Value>, FaucetError>> + Send
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    use tokio::io::AsyncBufReadExt as _;
    async_stream::try_stream! {
        let mut lines = tokio::io::BufReader::new(reader).lines();
        let cap = if page_size == 0 { 1024 } else { page_size };
        let mut page: Vec<Value> = Vec::with_capacity(cap);
        let mut n = 0usize;
        while let Some(line) = lines
            .next_line()
            .await
            .map_err(|e| read_error("JSONL", &e))?
        {
            n += 1;
            if let Some(v) = jsonl_line(&line, n)? {
                page.push(v);
                if page_size != 0 && page.len() >= page_size {
                    yield std::mem::replace(&mut page, Vec::with_capacity(cap));
                }
            }
        }
        if !page.is_empty() {
            yield page;
        }
    }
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
    // Borrow the body rather than copying it: `&[u8]` is `Read + Seek`, so the
    // `to_vec()` here was a second whole-file allocation before calamine made
    // its own (#624).
    let cursor = std::io::Cursor::new(bytes);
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
        "rest: Excel",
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
    let timestamps = timestamp_columns(range.rows().skip(header_at + 1));
    let mut out = Vec::new();
    for row in range.rows().skip(header_at + 1) {
        let mut obj = Map::new();
        for (i, cell) in row.iter().enumerate() {
            let key = headers
                .get(i)
                .cloned()
                .unwrap_or_else(|| format!("column_{i}"));
            obj.insert(
                key,
                cell_to_value_in(cell, timestamps.get(i).copied().unwrap_or(false)),
            );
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
    excel_datetime_text_in(dt, false)
}

/// [`excel_datetime_text`], always as a timestamp when `timestamp` (a column
/// that holds times), so a value at midnight has its neighbours' shape.
#[cfg(feature = "excel")]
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

#[cfg(all(feature = "excel", test))]
fn cell_to_value(cell: &calamine::Data) -> Value {
    cell_to_value_in(cell, false)
}

/// Which columns hold a date/time cell with a time of day: their date/time
/// cells are all written as timestamps.
#[cfg(feature = "excel")]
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

#[cfg(feature = "excel")]
fn cell_to_value_in(cell: &calamine::Data, timestamp: bool) -> Value {
    use calamine::Data;
    match cell {
        Data::Empty => Value::Null,
        Data::String(s) => Value::String(s.clone()),
        Data::Bool(b) => Value::Bool(*b),
        Data::Int(i) => Value::from(*i),
        Data::Float(f) => faucet_core::fidelity::float64(*f),
        Data::DateTime(dt) => Value::String(excel_datetime_text_in(dt, timestamp)),
        Data::DateTimeIso(s) | Data::DurationIso(s) => Value::String(s.clone()),
        Data::Error(e) => Value::String(format!("{e:?}")),
    }
}

/// Stream a CSV body as Arrow `RecordBatch`es of `batch_size` rows (#635).
///
/// The columnar twin of [`csv_reader_to_value_pages`], and deliberately built
/// on the same `csv_async` reader rather than `arrow-csv`: `arrow-csv` is
/// synchronous and wants a whole `Read`, which would reintroduce the buffering
/// #626 removed, and its type **inference** would break column parity with the
/// `Value` path. Every column is `Utf8`, matching the all-STRING behaviour the
/// NDJSON path had to be pinned to — BigQuery autodetect on a Bulk export
/// guesses types per file and disagrees across pages.
///
/// Column names come from the header row, or `column_<i>` without one, so a
/// batch's schema is field-for-field what `csv_record_to_object` produces.
/// A short row is padded with nulls. A row longer than the first fails the
/// read: the `Value` path keeps its extra fields as `column_<i>`, which a
/// fixed batch schema cannot, so dropping them would lose data silently.
#[cfg(feature = "arrow")]
pub fn csv_reader_to_record_batches<R>(
    reader: R,
    delimiter: u8,
    has_headers: bool,
    batch_size: usize,
) -> impl futures::Stream<Item = Result<arrow::record_batch::RecordBatch, FaucetError>> + Send
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    csv_reader_to_record_batches_with(
        reader,
        CsvDialect {
            delimiter,
            has_headers,
            ..Default::default()
        },
        batch_size,
    )
}

/// [`csv_reader_to_record_batches`] with an explicit dialect (#670 L29).
#[cfg(feature = "arrow")]
pub fn csv_reader_to_record_batches_with<R>(
    reader: R,
    dialect: CsvDialect,
    batch_size: usize,
) -> impl futures::Stream<Item = Result<arrow::record_batch::RecordBatch, FaucetError>> + Send
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    csv_reader_to_record_batches_with_nulls(reader, dialect, batch_size, Vec::new())
}

/// [`csv_reader_to_record_batches_with`] with `csv_null_values` mapping (#754).
#[cfg(feature = "arrow")]
pub fn csv_reader_to_record_batches_with_nulls<R>(
    reader: R,
    dialect: CsvDialect,
    batch_size: usize,
    null_values: Vec<String>,
) -> impl futures::Stream<Item = Result<arrow::record_batch::RecordBatch, FaucetError>> + Send
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    let CsvDialect {
        delimiter,
        has_headers,
        quote,
    } = dialect;
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema};
    use futures::StreamExt as _;
    use std::sync::Arc;

    async_stream::try_stream! {
        let mut rdr = csv_async::AsyncReaderBuilder::new()
            .has_headers(false)
            .delimiter(delimiter)
            .quote(quote)
            .flexible(true)
            .create_reader(reader);
        let mut records = rdr.records();
        let mut headers: Option<Vec<String>> = None;
        // One `Vec<Option<String>>` per column; transposed into arrays on flush.
        let mut cols: Vec<Vec<Option<String>>> = Vec::new();
        let mut schema: Option<Arc<Schema>> = None;
        let mut rows = 0usize;
        let cap = if batch_size == 0 { 1024 } else { batch_size };

        while let Some(rec) = records.next().await {
            let rec = rec.map_err(|e| match e.kind() {
                csv_async::ErrorKind::Io(io) => read_error("CSV", io),
                _ => FaucetError::Source(format!("rest: CSV parse error: {e}")),
            })?;
            if has_headers && headers.is_none() {
                headers = Some(header_names(&rec)?);
                continue;
            }
            // The first data row fixes the column set when there is no header.
            if schema.is_none() {
                let names: Vec<String> = match &headers {
                    Some(h) => h.clone(),
                    None => (0..rec.len()).map(|i| format!("column_{i}")).collect(),
                };
                cols = vec![Vec::with_capacity(cap); names.len()];
                schema = Some(Arc::new(Schema::new(
                    names
                        .into_iter()
                        .map(|n| Field::new(n, DataType::Utf8, true))
                        .collect::<Vec<_>>(),
                )));
            }
            if rec.len() > cols.len() {
                let line = rec.position().map_or(0, |p| p.line());
                Err(FaucetError::Source(format!(
                    "rest: CSV line {line} has {} fields but the header has {}; the columnar \
                     path cannot keep the extra fields — fix the export or read it row by row",
                    rec.len(),
                    cols.len()
                )))?;
            }
            for (i, col) in cols.iter_mut().enumerate() {
                // A field the row does not have is null, never a silent shift.
                col.push(
                    rec.get(i)
                        .filter(|f| !is_null_field(f, &null_values))
                        .map(str::to_string),
                );
            }
            rows += 1;
            if batch_size != 0 && rows >= batch_size {
                let sch = schema.clone().expect("schema set above");
                let arrays: Vec<arrow::array::ArrayRef> = cols
                    .iter_mut()
                    .map(|c| Arc::new(StringArray::from(std::mem::take(c))) as arrow::array::ArrayRef)
                    .collect();
                rows = 0;
                yield arrow::record_batch::RecordBatch::try_new(sch, arrays).map_err(|e| {
                    FaucetError::Source(format!("rest: building an Arrow batch: {e}"))
                })?;
            }
        }
        // Trailing partial batch. A header-only or zero-byte body yields
        // nothing, matching `csv_reader_to_value_pages`.
        if rows > 0 {
            let sch = schema.clone().expect("schema set with the first row");
            let arrays: Vec<arrow::array::ArrayRef> = cols
                .iter_mut()
                .map(|c| Arc::new(StringArray::from(std::mem::take(c))) as arrow::array::ArrayRef)
                .collect();
            yield arrow::record_batch::RecordBatch::try_new(sch, arrays).map_err(|e| {
                FaucetError::Source(format!("rest: building an Arrow batch: {e}"))
            })?;
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "excel")]
    #[test]
    fn excel_header_row_is_an_absolute_worksheet_row() {
        let mut book = rust_xlsxwriter::Workbook::new();
        let sheet = book.add_worksheet();
        sheet.write_string(2, 0, "Report").unwrap();
        sheet.write_string(3, 0, "id").unwrap();
        sheet.write_number(4, 0, 11).unwrap();
        sheet.write_number(5, 0, 22).unwrap();
        let bytes = book.save_to_buffer().unwrap();

        assert_eq!(
            super::parse_excel(&bytes, None, 3).unwrap(),
            vec![
                serde_json::json!({"id": 11.0}),
                serde_json::json!({"id": 22.0})
            ]
        );
    }

    #[cfg(feature = "excel")]
    #[test]
    fn a_sheet_whose_cells_span_too_large_a_range_is_refused() {
        let mut book = rust_xlsxwriter::Workbook::new();
        let ws = book.add_worksheet();
        ws.write_string(0, 0, "id").unwrap();
        ws.write_string(1_048_575, 16_383, "far").unwrap();
        let err = super::parse_excel(&book.save_to_buffer().unwrap(), None, 0)
            .unwrap_err()
            .to_string();
        assert!(err.contains("used range spans"), "{err}");
    }

    #[test]
    fn empty_csv_headers_are_named_only_when_they_would_collide() {
        let names = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            super::name_empty_headers(names(&["id", "", "x", ""])),
            names(&["id", "column_1", "x", "column_3"])
        );
        assert_eq!(
            super::name_empty_headers(names(&["id", "", "x"])),
            names(&["id", "", "x"])
        );
        let collided = super::name_empty_headers(names(&["column_1", "", ""]));
        assert!(super::check_unique_headers(&collided, "CSV").is_err());
    }

    mod jsonl {
        use super::super::*;
        use futures::StreamExt as _;

        #[test]
        fn parse_jsonl_skips_blank_lines_and_bom() {
            let recs = parse_jsonl(b"\xEF\xBB\xBF{\"a\":1}\n\n  \r\n{\"a\":2}\r\n").unwrap();
            assert_eq!(
                recs,
                vec![serde_json::json!({"a":1}), serde_json::json!({"a":2})]
            );
            assert!(parse_jsonl(b"").unwrap().is_empty());
        }

        #[test]
        fn parse_jsonl_names_the_bad_line() {
            let err = parse_jsonl(b"{\"a\":1}\nnot json\n").unwrap_err();
            assert!(err.to_string().contains("line 2"), "{err}");
            assert!(parse_jsonl(&[0xff, 0xfe]).is_err());
        }

        async fn pages(body: &'static [u8], size: usize) -> Vec<Result<Vec<Value>, FaucetError>> {
            jsonl_reader_to_value_pages(body, size).collect().await
        }

        #[tokio::test]
        async fn streams_pages_of_page_size() {
            let body: &'static [u8] = b"{\"i\":1}\n{\"i\":2}\n\n{\"i\":3}\n{\"i\":4}\n{\"i\":5}";
            let got = pages(body, 2).await;
            let sizes: Vec<usize> = got.iter().map(|p| p.as_ref().unwrap().len()).collect();
            assert_eq!(sizes, vec![2, 2, 1]);
            let whole = pages(body, 0).await;
            assert_eq!(whole.len(), 1);
            assert_eq!(whole[0].as_ref().unwrap().len(), 5);
            assert!(pages(b"\n\n", 2).await.is_empty());
        }

        #[tokio::test]
        async fn stream_errors_on_bad_line_and_bad_utf8() {
            let got = pages(b"{\"i\":1}\n{oops\n", 10).await;
            assert!(got[0].as_ref().unwrap_err().to_string().contains("line 2"));
            let got = pages(b"\xff\xfe\n", 10).await;
            assert!(
                got[0]
                    .as_ref()
                    .unwrap_err()
                    .to_string()
                    .contains("read error")
            );
        }
    }

    /// #626 — the bounded-memory CSV page decoder.
    mod value_pages {
        use super::*;

        use futures::StreamExt as _;

        async fn pages(body: &'static str, page_size: usize) -> Vec<Vec<Value>> {
            let reader = std::io::Cursor::new(body.as_bytes());
            csv_reader_to_value_pages(reader, b',', true, page_size)
                .map(|p| p.expect("decodes"))
                .collect()
                .await
        }

        #[tokio::test]
        async fn records_are_split_into_bounded_pages() {
            // The property the whole change exists for: peak memory is a page,
            // not the result set.
            let body = "id,name\n1,a\n2,b\n3,c\n4,d\n5,e\n";
            let got = pages(body, 2).await;
            assert_eq!(
                got.iter().map(Vec::len).collect::<Vec<_>>(),
                vec![2, 2, 1],
                "pages must cap at page_size, with a partial final page"
            );
            let ids: Vec<&str> = got
                .iter()
                .flatten()
                .map(|r| r["id"].as_str().unwrap())
                .collect();
            assert_eq!(
                ids,
                vec!["1", "2", "3", "4", "5"],
                "no record lost at a boundary"
            );
        }

        #[tokio::test]
        async fn a_page_size_of_zero_means_one_page() {
            // The house "no batching" sentinel, matching `parse_csv`.
            let got = pages("id\n1\n2\n3\n", 0).await;
            assert_eq!(got.len(), 1);
            assert_eq!(got[0].len(), 3);
        }

        #[tokio::test]
        async fn the_header_is_carried_across_pages() {
            // The header arrives in the first chunk only; every later page must
            // still get named fields rather than `column_0`.
            let got = pages("id,name\n1,a\n2,b\n3,c\n", 1).await;
            assert_eq!(got.len(), 3);
            for page in &got {
                assert!(
                    page[0].get("name").is_some(),
                    "later pages lost the header: {page:?}"
                );
            }
        }

        #[tokio::test]
        async fn a_quoted_field_with_newlines_is_one_record() {
            // A record straddling a read-chunk edge must not be split. The
            // embedded newline is the case that would break a line-splitting
            // decoder.
            let body = "id,note\n1,\"line one\nline two\"\n2,plain\n";
            let got = pages(body, 10).await;
            let flat: Vec<&Value> = got.iter().flatten().collect();
            assert_eq!(flat.len(), 2, "two records, not three");
            assert_eq!(
                flat[0]["note"].as_str().unwrap(),
                "line one\nline two",
                "the embedded newline survives"
            );
        }

        #[tokio::test]
        async fn an_empty_body_yields_no_pages() {
            assert!(pages("", 100).await.is_empty());
            // Header-only is also zero records, not an error.
            assert!(pages("id,name\n", 100).await.is_empty());
        }

        #[tokio::test]
        async fn a_ragged_row_is_tolerated_like_the_buffered_decoder() {
            // `flexible(true)` parity with `parse_csv` — a short row must not
            // fail the stream.
            let got = pages("a,b\n1\n2,3\n", 100).await;
            let flat: Vec<&Value> = got.iter().flatten().collect();
            assert_eq!(flat.len(), 2);
        }

        #[tokio::test]
        async fn streamed_pages_match_the_buffered_decoder_exactly() {
            // The equivalence that lets a config switch paths silently.
            let body = "id,name\n1,ada\n2,grace\n3,\"quoted, comma\"\n";
            let streamed: Vec<Value> = pages(body, 2).await.into_iter().flatten().collect();
            let buffered = parse_csv(body.as_bytes(), b',', true)
                .await
                .expect("parses");
            assert_eq!(streamed, buffered);
        }
    }
    use super::*;

    #[tokio::test]
    async fn a_csv_extra_field_cannot_overwrite_a_header() {
        use futures::StreamExt as _;
        use serde_json::json;

        let csv: &[u8] = b"column_2,id\nfirst,1\n,2,extra\n";
        let dialect = CsvDialect::default();
        let nulls = vec![String::new()];
        let buffered = parse_csv_with_nulls(csv, dialect, &nulls).await;
        let buffered_ndjson = csv_to_ndjson_with_nulls(csv, b',', true, &nulls).await;

        let pages = csv_reader_to_value_pages_with_nulls(csv, dialect, 1, nulls.clone());
        futures::pin_mut!(pages);
        let first = pages.next().await.unwrap().unwrap();
        assert_eq!(first, vec![json!({"column_2": "first", "id": "1"})]);
        let next = pages.next().await.unwrap();
        assert!(pages.next().await.is_none());

        let chunks = csv_reader_to_ndjson_stream_with_nulls(csv, b',', true, nulls);
        futures::pin_mut!(chunks);
        let chunk = chunks.next().await.unwrap();
        assert!(chunks.next().await.is_none());

        for err in [
            buffered.unwrap_err(),
            buffered_ndjson.unwrap_err(),
            next.unwrap_err(),
            chunk.unwrap_err(),
        ] {
            let FaucetError::Source(message) = err else {
                panic!("expected a source error, got {err}");
            };
            assert!(message.contains("CSV line 3"), "{message}");
            assert!(message.contains("column 2 (0-based)"), "{message}");
            assert!(
                message.contains("overwrite header \"column_2\""),
                "{message}"
            );
        }

        #[cfg(feature = "arrow")]
        {
            let batches = csv_reader_to_record_batches_with(csv, dialect, 1);
            futures::pin_mut!(batches);
            assert_eq!(batches.next().await.unwrap().unwrap().num_rows(), 1);
            let err = batches.next().await.unwrap().unwrap_err();
            assert!(
                err.to_string()
                    .contains("line 3 has 3 fields but the header has 2"),
                "{err}"
            );
            assert!(batches.next().await.is_none());
        }
    }

    #[tokio::test]
    async fn ragged_csv_keeps_non_colliding_extra_fields() {
        use futures::TryStreamExt as _;
        use serde_json::json;

        let csv: &[u8] = b"column_3,id\nfirst\nsecond,2,extra\n";
        let expected = vec![
            json!({"column_3": "first"}),
            json!({"column_3": "second", "id": "2", "column_2": "extra"}),
        ];
        assert_eq!(parse_csv(csv, b',', true).await.unwrap(), expected);

        let pages: Vec<_> = csv_reader_to_value_pages(csv, b',', true, 1)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(pages.into_iter().flatten().collect::<Vec<_>>(), expected);

        let (ndjson, count) = csv_to_ndjson(csv, b',', true).await.unwrap();
        assert_eq!(count, 2);
        assert_eq!(parse_jsonl(&ndjson).unwrap(), expected);

        let chunks: Vec<_> = csv_reader_to_ndjson_stream(csv, b',', true)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(chunks.concat(), ndjson);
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

    /// A non-default `csv_quote` must parse identically on the native NDJSON
    /// converters and the `Value` path (#789 API-10).
    #[tokio::test]
    async fn a_custom_quote_parses_the_same_on_the_native_and_value_paths() {
        use futures::StreamExt as _;
        let csv = b"id,note\n1,'a, b'\n2,'it''s'\n";
        let dialect = CsvDialect {
            quote: b'\'',
            ..Default::default()
        };
        let expected = parse_csv_with(csv, dialect).await.unwrap();
        assert_eq!(expected[0]["note"], "a, b");
        assert_eq!(expected[1]["note"], "it's");

        let (buffered, rows) = csv_to_ndjson_with_options(csv, b',', b'\'', true, &[])
            .await
            .unwrap();
        assert_eq!(rows, 2);
        let streamed: Vec<u8> = csv_reader_to_ndjson_stream_with_options(
            std::io::Cursor::new(csv.to_vec()),
            b',',
            b'\'',
            true,
            Vec::new(),
        )
        .map(|chunk| chunk.unwrap())
        .concat()
        .await;
        for ndjson in [buffered, streamed] {
            let parsed: Vec<Value> = String::from_utf8(ndjson)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            assert_eq!(parsed, expected);
        }
    }

    /// The native NDJSON converter (#633) must produce byte-identical output to
    /// the `Value` path (`parse_csv` → one `serde_json::to_string` per record), so
    /// switching paths never changes what the sink loads.
    #[tokio::test]
    async fn csv_to_ndjson_matches_value_path_bytes() {
        let csv = b"id,name\n1,Alice\n2,Bob\n";
        let (ndjson, rows) = csv_to_ndjson(csv, b',', true).await.unwrap();
        assert_eq!(rows, 2);
        let expected: String = parse_csv(csv, b',', true)
            .await
            .unwrap()
            .iter()
            .map(|r| format!("{}\n", serde_json::to_string(r).unwrap()))
            .collect();
        assert_eq!(String::from_utf8(ndjson).unwrap(), expected);
    }

    #[tokio::test]
    async fn csv_to_ndjson_handles_quoted_fields_and_custom_delimiter() {
        // A quoted field containing the delimiter and a newline stays one record.
        let csv = b"a;b\n\"x;y\";\"line1\nline2\"\n";
        let (ndjson, rows) = csv_to_ndjson(csv, b';', true).await.unwrap();
        assert_eq!(rows, 1);
        let line = String::from_utf8(ndjson).unwrap();
        let v: serde_json::Value = serde_json::from_str(line.trim_end()).unwrap();
        assert_eq!(v["a"], "x;y");
        assert_eq!(v["b"], "line1\nline2");
    }

    #[tokio::test]
    async fn csv_reader_stream_matches_buffered_ndjson() {
        use futures::StreamExt as _;
        // A big enough input to cross the 256 KiB chunk boundary (multi-chunk path).
        let mut csv = String::from("id,name\n");
        for i in 0..20_000 {
            csv.push_str(&format!("{i},name-{i}-padding-to-grow-the-row\n"));
        }
        let reader = std::io::Cursor::new(csv.clone().into_bytes());
        let chunks: Vec<Vec<u8>> = csv_reader_to_ndjson_stream(reader, b',', true)
            .map(|r| r.unwrap())
            .collect()
            .await;
        assert!(chunks.len() > 1, "large input should yield multiple chunks");
        let streamed: Vec<u8> = chunks.concat();
        let (buffered, rows) = csv_to_ndjson(csv.as_bytes(), b',', true).await.unwrap();
        assert_eq!(rows, 20_000);
        // Byte-identical to the buffered converter (and thus the Value path).
        assert_eq!(streamed, buffered);
    }

    #[tokio::test]
    async fn csv_reader_stream_small_input_single_chunk() {
        use futures::StreamExt as _;
        let reader = std::io::Cursor::new(b"a,b\n1,2\n3,4\n".to_vec());
        let chunks: Vec<Vec<u8>> = csv_reader_to_ndjson_stream(reader, b',', true)
            .map(|r| r.unwrap())
            .collect()
            .await;
        let out = String::from_utf8(chunks.concat()).unwrap();
        assert_eq!(out.lines().count(), 2);
        let v: serde_json::Value = serde_json::from_str(out.lines().next().unwrap()).unwrap();
        assert_eq!(v["a"], "1");
        assert_eq!(v["b"], "2");
    }

    #[tokio::test]
    async fn csv_to_ndjson_missing_header_uses_column_index() {
        // A row wider than the header falls back to `column_<i>` — same as parse_csv.
        let (ndjson, rows) = csv_to_ndjson(b"a\n1,2\n", b',', true).await.unwrap();
        assert_eq!(rows, 1);
        let v: serde_json::Value =
            serde_json::from_str(String::from_utf8(ndjson).unwrap().trim_end()).unwrap();
        assert_eq!(v["a"], "1");
        assert_eq!(v["column_1"], "2");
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

    /// #862 L-168: a midnight value in a column that holds times keeps the
    /// timestamp shape.
    #[cfg(feature = "excel")]
    #[test]
    fn a_midnight_value_in_a_timestamp_column_keeps_the_timestamp_shape() {
        use calamine::{Data, ExcelDateTime, ExcelDateTimeType};
        let dt = |v| Data::DateTime(ExcelDateTime::new(v, ExcelDateTimeType::DateTime, false));
        let rows = [vec![dt(45000.0), dt(45000.0)], vec![dt(45000.5)]];
        let cols = timestamp_columns(rows.iter().map(Vec::as_slice));
        assert_eq!(cols, vec![true]);
        assert_eq!(
            cell_to_value_in(&rows[0][0], cols[0]),
            Value::String("2023-03-15T00:00:00".into())
        );
        assert_eq!(
            cell_to_value_in(&rows[0][1], false),
            Value::String("2023-03-15".into())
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
        assert!(
            cell_to_value(&Data::DateTime(calamine::ExcelDateTime::new(
                44_000.0,
                calamine::ExcelDateTimeType::DateTime,
                false
            )))
            .is_string()
        );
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

    /// #635 — the Arrow-columnar CSV decoder. Every test here asserts against
    /// the `Value` path, because the only thing that makes the columnar path
    /// safe to select automatically is that it produces the *same data*.
    #[cfg(feature = "arrow")]
    mod record_batches {
        use super::super::*;
        use futures::StreamExt as _;

        #[tokio::test]
        async fn a_row_longer_than_the_header_fails_instead_of_dropping_fields() {
            let r = std::io::Cursor::new(b"a,b\n1,2\n3,4,5\n".to_vec());
            let s = csv_reader_to_record_batches(r, b',', true, 10);
            futures::pin_mut!(s);
            let err = s.next().await.unwrap().unwrap_err().to_string();
            assert!(err.contains("line 3 has 3 fields"), "{err}");
        }

        #[tokio::test]
        async fn a_repeated_header_fails_the_columnar_read() {
            let r = std::io::Cursor::new(b"Id,Name,Name\n1,Alice,Smith\n".to_vec());
            let s = csv_reader_to_record_batches(r, b',', true, 10);
            futures::pin_mut!(s);
            let err = s.next().await.unwrap().unwrap_err().to_string();
            assert!(err.contains("\"Name\" repeats at columns 1 and 2"), "{err}");
        }

        async fn batches(
            csv: &str,
            has_headers: bool,
            batch_size: usize,
        ) -> Vec<arrow::record_batch::RecordBatch> {
            let r = std::io::Cursor::new(csv.as_bytes().to_vec());
            let s = csv_reader_to_record_batches(r, b',', has_headers, batch_size);
            futures::pin_mut!(s);
            let mut out = Vec::new();
            while let Some(b) = s.next().await {
                out.push(b.expect("batch"));
            }
            out
        }

        async fn values(csv: &str, has_headers: bool, page_size: usize) -> Vec<Value> {
            let r = std::io::Cursor::new(csv.as_bytes().to_vec());
            let s = csv_reader_to_value_pages(r, b',', has_headers, page_size);
            futures::pin_mut!(s);
            let mut out = Vec::new();
            while let Some(p) = s.next().await {
                out.extend(p.expect("page"));
            }
            out
        }

        /// The property the automatic path selection rests on: same rows, same
        /// columns, same strings as the `Value` decoder.
        #[tokio::test]
        async fn a_batch_carries_exactly_what_the_value_path_carries() {
            let csv = "id,name\n1,ada\n2,grace\n3,hopper\n";
            let bs = batches(csv, true, 2).await;
            let vs = values(csv, true, 2).await;

            let rows: usize = bs.iter().map(|b| b.num_rows()).sum();
            assert_eq!(rows, vs.len(), "row count must match the Value path");

            let back: Vec<Value> = bs
                .iter()
                .flat_map(|b| faucet_core::columnar::record_batch_to_values(b).expect("to values"))
                .collect();
            assert_eq!(back, vs, "columnar and Value decoders must agree");
        }

        /// Every column is Utf8 — never inferred. Inference is what made the
        /// NDJSON path disagree with itself across pages of one Bulk export.
        #[tokio::test]
        async fn every_column_is_utf8_and_named_from_the_header() {
            let bs = batches("id,amount,ok\n1,2.5,true\n", true, 0).await;
            assert_eq!(bs.len(), 1);
            let sch = bs[0].schema();
            let names: Vec<&str> = sch.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(names, vec!["id", "amount", "ok"]);
            for f in sch.fields() {
                assert_eq!(
                    f.data_type(),
                    &arrow::datatypes::DataType::Utf8,
                    "column `{}` must stay Utf8, not be inferred",
                    f.name()
                );
                assert!(f.is_nullable(), "a short row must be expressible as null");
            }
        }

        /// Without a header the columns are positional, matching
        /// `csv_record_to_object`'s `column_<i>`.
        #[tokio::test]
        async fn headerless_columns_are_positional_and_match_the_value_path() {
            let csv = "1,ada\n2,grace\n";
            let bs = batches(csv, false, 0).await;
            let sch = bs[0].schema();
            let names: Vec<&str> = sch.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(names, vec!["column_0", "column_1"]);
            let back = faucet_core::columnar::record_batch_to_values(&bs[0]).expect("values");
            assert_eq!(back, values(csv, false, 0).await);
        }

        /// `batch_size` bounds the batch, which is the whole point: peak memory
        /// is one batch, not one Bulk export.
        #[tokio::test]
        async fn batch_size_bounds_each_batch_and_zero_means_one_batch() {
            let mut csv = String::from("id\n");
            for i in 0..5 {
                csv.push_str(&format!("{i}\n"));
            }
            let bs = batches(&csv, true, 2).await;
            assert_eq!(
                bs.iter().map(|b| b.num_rows()).collect::<Vec<_>>(),
                vec![2, 2, 1],
                "the trailing partial batch must still be emitted"
            );
            let one = batches(&csv, true, 0).await;
            assert_eq!(one.len(), 1);
            assert_eq!(one[0].num_rows(), 5);
        }

        /// A header-only or empty body yields no batch at all — the caller
        /// turns that into the same empty page the `Value` path emits.
        #[tokio::test]
        async fn a_header_only_or_empty_body_yields_no_batch() {
            assert!(batches("id,name\n", true, 0).await.is_empty());
            assert!(batches("", true, 0).await.is_empty());
            assert!(values("id,name\n", true, 0).await.is_empty());
        }

        /// A ragged row must null-pad, never shift a value into the wrong
        /// column — the failure mode that silently corrupts a whole export.
        #[tokio::test]
        async fn a_short_row_pads_with_null_rather_than_shifting() {
            let csv = "a,b,c\n1,2,3\n4,5\n";
            let bs = batches(csv, true, 0).await;
            let back = faucet_core::columnar::record_batch_to_values(&bs[0]).expect("values");
            assert_eq!(back[0]["c"], Value::String("3".into()));
            assert_eq!(back[1]["a"], Value::String("4".into()));
            assert_eq!(back[1]["b"], Value::String("5".into()));
            assert_eq!(back[1]["c"], Value::Null, "the missing field is null");
        }
    }

    /// #670 L29 — a CSV export quoted with something other than `"` was
    /// unreadable: the quote characters were parsed as literal content and any
    /// delimiter inside a quoted field split the row. The dialect's `quote`
    /// fixes that; the default stays `"`.
    mod quote_dialect {
        use super::super::*;

        #[tokio::test]
        async fn a_non_default_quote_char_is_honoured() {
            // `'`-quoted, with the delimiter *inside* a quoted field.
            let csv = b"id,name\n1,'Doe, Jane'\n";
            let out = parse_csv_with(
                csv,
                CsvDialect {
                    delimiter: b',',
                    has_headers: true,
                    quote: b'\'',
                },
            )
            .await
            .expect("parse");
            assert_eq!(out.len(), 1);
            assert_eq!(
                out[0]["name"],
                serde_json::json!("Doe, Jane"),
                "the quoted comma must not split the row: {:?}",
                out[0]
            );
        }

        /// The old behaviour, pinned: with the default `"` quote the same bytes
        /// are mis-parsed — which is exactly why the knob was needed.
        #[tokio::test]
        async fn the_default_quote_still_treats_apostrophes_literally() {
            let csv = b"id,name\n1,'Doe, Jane'\n";
            let out = parse_csv(csv, b',', true).await.expect("parse");
            assert_eq!(out.len(), 1);
            assert_eq!(
                out[0]["name"],
                serde_json::json!("'Doe"),
                "default dialect splits on the embedded comma: {:?}",
                out[0]
            );
        }

        #[tokio::test]
        async fn the_dialect_default_matches_the_legacy_signature() {
            let csv = b"a,b\n1,2\n";
            let via_default = parse_csv_with(csv, CsvDialect::default()).await.unwrap();
            let via_legacy = parse_csv(csv, b',', true).await.unwrap();
            assert_eq!(via_default, via_legacy);
        }
    }

    mod null_values {
        use super::*;
        use futures::StreamExt as _;
        use serde_json::json;

        const BULK: &[u8] = b"Id,CloseDate,Amount\n001,,NULL\n002,2024-06-01,5\n";

        fn nulls() -> Vec<String> {
            vec![String::new(), "NULL".into()]
        }

        #[tokio::test]
        async fn every_path_maps_listed_values_to_null_identically() {
            let value = parse_csv_with_nulls(BULK, CsvDialect::default(), &nulls())
                .await
                .unwrap();
            assert_eq!(
                value[0],
                json!({"Id": "001", "CloseDate": null, "Amount": null})
            );
            assert_eq!(value[1]["CloseDate"], json!("2024-06-01"));

            let (ndjson, n) = csv_to_ndjson_with_nulls(BULK, b',', true, &nulls())
                .await
                .unwrap();
            assert_eq!(n, 2);
            let mut streamed = Vec::new();
            let mut s = Box::pin(csv_reader_to_ndjson_stream_with_nulls(
                BULK,
                b',',
                true,
                nulls(),
            ));
            while let Some(chunk) = s.next().await {
                streamed.extend(chunk.unwrap());
            }
            assert_eq!(ndjson, streamed);
            let from_ndjson: Vec<Value> = ndjson
                .split(|b| *b == b'\n')
                .filter(|l| !l.is_empty())
                .map(|l| serde_json::from_slice(l).unwrap())
                .collect();
            assert_eq!(from_ndjson, value);

            let mut pages = Box::pin(csv_reader_to_value_pages_with_nulls(
                BULK,
                CsvDialect::default(),
                1,
                nulls(),
            ));
            let mut paged = Vec::new();
            while let Some(p) = pages.next().await {
                paged.extend(p.unwrap());
            }
            assert_eq!(paged, value);
        }

        #[tokio::test]
        async fn headers_are_never_mapped_and_the_default_is_unchanged() {
            let csv = b"NULL,b\nNULL,\n";
            let out = parse_csv_with_nulls(csv, CsvDialect::default(), &["NULL".into()])
                .await
                .unwrap();
            assert_eq!(out[0], json!({"NULL": null, "b": ""}));
            let legacy = parse_csv(csv, b',', true).await.unwrap();
            assert_eq!(legacy[0], json!({"NULL": "NULL", "b": ""}));
        }

        #[cfg(feature = "arrow")]
        #[tokio::test]
        async fn record_batches_carry_nulls() {
            use arrow::array::Array as _;
            let mut s = Box::pin(csv_reader_to_record_batches_with_nulls(
                BULK,
                CsvDialect::default(),
                0,
                nulls(),
            ));
            let batch = s.next().await.unwrap().unwrap();
            assert!(batch.column(1).is_null(0));
            assert!(batch.column(2).is_null(0));
            assert!(!batch.column(1).is_null(1));
        }
    }

    #[cfg(feature = "excel")]
    #[test]
    fn excel_date_cells_become_iso_text() {
        use calamine::{Data, ExcelDateTime, ExcelDateTimeType};
        let dt = |v, ty| Data::DateTime(ExcelDateTime::new(v, ty, false));
        assert_eq!(
            cell_to_value(&dt(45000.0, ExcelDateTimeType::DateTime)),
            serde_json::json!("2023-03-15")
        );
        assert_eq!(
            cell_to_value(&dt(1.5, ExcelDateTimeType::TimeDelta)),
            serde_json::json!("PT129600S")
        );
        assert_eq!(
            cell_to_value(&dt(1e12, ExcelDateTimeType::DateTime)),
            serde_json::json!("1000000000000")
        );
        assert_eq!(
            cell_to_string(&dt(45000.5, ExcelDateTimeType::DateTime)),
            "2023-03-15T12:00:00"
        );
    }
}
