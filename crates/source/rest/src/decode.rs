//! Response-decode pipeline (#515).
//!
//! A declarative chain applied to the raw response **body** before record
//! extraction, so a source can consume payloads that aren't plain JSON —
//! including files embedded in a JSON/SOAP envelope:
//!
//! ```yaml
//! decode:
//!   - extract: "$.d.reportBytes"          # pull a field out of the envelope
//!   - base64                               # base64 → bytes
//!   - unzip: { member: "*.csv" }           # or `gunzip`
//!   - parse: { format: csv, has_headers: true }
//! ```
//!
//! Steps compose left-to-right over a byte buffer; the terminal `parse` step
//! turns the bytes into records. Without an explicit `parse`, the bytes are
//! parsed as JSON.

use base64::Engine;
use faucet_core::FaucetError;
use jsonpath_rust::JsonPath;
use quick_xml::events::Event;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::io::{Cursor, Read};

/// A byte-chain step with no parameters (`- base64`, `- gunzip`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SimpleStep {
    /// Base64-decode the (UTF-8 text) buffer into bytes.
    Base64,
    /// Gzip-decompress the buffer.
    Gunzip,
}

/// Select a member of a zip archive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(deny_unknown_fields)]
pub struct UnzipSpec {
    /// Glob (`*.csv`, `prefix*`, `*mid*`, or an exact name) selecting the member.
    /// When omitted, the first file entry is used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member: Option<String>,
}

/// Final-parse format for a decode chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "snake_case")]
pub enum ParseFormat {
    /// JSON (default).
    #[default]
    Json,
    /// Delimited text.
    Csv,
    /// Excel workbook (requires the crate's `excel` feature).
    Xlsx,
    /// XML → JSON.
    Xml,
}

fn default_has_headers() -> bool {
    true
}

/// Parse the decoded bytes into records.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ParseSpec {
    /// Output format.
    pub format: ParseFormat,
    /// JSONPath selecting the record array (json/xml). When omitted, an array
    /// body becomes the records and an object becomes a single record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-format" = "jsonpath"))]
    pub records_path: Option<String>,
    /// CSV delimiter byte (default `,`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "faucet_core::config::byte_char::deserialize_option"
    )]
    pub delimiter: Option<u8>,
    /// Whether the first CSV row is a header (default `true`).
    #[serde(default = "default_has_headers")]
    pub has_headers: bool,
    /// Excel worksheet name / index-as-string (default: first).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sheet: Option<String>,
    /// 0-based Excel header row (default `0`).
    #[serde(default)]
    pub header_row: usize,
}

/// One step of the decode chain.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(extend("x-faucet-union" = "external"))]
#[serde(untagged)]
pub enum DecodeStep {
    /// Parameterless byte step (`base64` / `gunzip`).
    Simple(SimpleStep),
    /// Pull a (string) field out of a JSON body first.
    Extract {
        /// JSONPath to a string field whose value becomes the buffer.
        extract: String,
    },
    /// Select a member from a zip archive.
    Unzip {
        /// Member selector.
        unzip: UnzipSpec,
    },
    /// Terminal parse into records.
    Parse {
        /// Parse options.
        parse: ParseSpec,
    },
}

/// A decode chain that can be run **streaming**, and the CSV dialect to run it
/// with (#626).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CsvStreamPlan {
    /// CSV delimiter byte.
    pub delimiter: u8,
    /// Whether the first row names the fields.
    pub has_headers: bool,
}

/// Classify a decode chain as streamable, or not.
///
/// Only `[{ parse: { format: csv } }]` streams. Every other step needs the
/// whole body before it can produce anything, and saying so explicitly is the
/// point of this function — a chain that *looks* close (say `gunzip` then
/// `csv`) must fall back rather than silently mis-decode:
///
/// - `extract` / `parse: json` parse a complete JSON document;
/// - `unzip` needs the archive's central directory, which is at the **end**;
/// - `parse: xlsx` needs the whole workbook (calamine is not incremental);
/// - `parse: xml` parses a complete document;
/// - `base64` / `gunzip` are byte steps that would need their own streaming
///   wrappers before the CSV reader could be fed from them.
///
/// A `records_path` on the parse step also disqualifies it: that selects into a
/// parsed document, which a row-at-a-time reader never materializes.
pub fn csv_stream_plan(steps: &[DecodeStep]) -> Option<CsvStreamPlan> {
    let [DecodeStep::Parse { parse }] = steps else {
        return None;
    };
    if parse.format != ParseFormat::Csv || parse.records_path.is_some() {
        return None;
    }
    Some(CsvStreamPlan {
        delimiter: parse.delimiter.unwrap_or(b','),
        has_headers: parse.has_headers,
    })
}

/// Run the decode chain over the response body, returning records.
pub async fn run_decode(body: &[u8], steps: &[DecodeStep]) -> Result<Vec<Value>, FaucetError> {
    run_decode_with_nulls(body, steps, &[]).await
}

/// [`run_decode`], with a `parse: csv` step mapping fields equal to any of
/// `csv_null_values` to JSON `null` (#754).
pub async fn run_decode_with_nulls(
    body: &[u8],
    steps: &[DecodeStep],
    csv_null_values: &[String],
) -> Result<Vec<Value>, FaucetError> {
    run_decode_with_csv(body, steps, csv_null_values, b'"').await
}

/// [`run_decode_with_nulls`], with a `parse: csv` step quoting fields with
/// `csv_quote` (the source's `csv_quote`), as `response_format: csv` does.
pub async fn run_decode_with_csv(
    body: &[u8],
    steps: &[DecodeStep],
    csv_null_values: &[String],
    csv_quote: u8,
) -> Result<Vec<Value>, FaucetError> {
    let body = body.to_vec();
    let owned_steps = steps.to_vec();
    // Base64 / gunzip / unzip are CPU-bound and can be large: run them off the
    // async runtime (API-42).
    let (buf, parse) = tokio::task::spawn_blocking(move || decode_bytes(body, &owned_steps))
        .await
        .map_err(|e| FaucetError::Source(format!("decode: worker failed: {e}")))??;
    // No explicit `parse` → default to JSON.
    let parse = parse.unwrap_or(ParseSpec {
        format: ParseFormat::Json,
        records_path: None,
        delimiter: None,
        has_headers: true,
        sheet: None,
        header_row: 0,
    });
    parse_records(&buf, &parse, csv_null_values, csv_quote).await
}

/// Largest buffer a decompression step may produce (1 GiB); a bigger member
/// fails instead of exhausting memory.
pub const MAX_DECODED_BYTES: u64 = 1 << 30;

/// Run the byte steps up to the first `parse`, returning the buffer and that
/// `parse` step (if any).
fn decode_bytes(
    mut buf: Vec<u8>,
    steps: &[DecodeStep],
) -> Result<(Vec<u8>, Option<ParseSpec>), FaucetError> {
    for step in steps {
        match step {
            DecodeStep::Extract { extract } => {
                let v: Value = faucet_core::fidelity::from_slice(&buf).map_err(|e| {
                    FaucetError::Source(format!("decode `extract`: body is not JSON: {e}"))
                })?;
                let s = jsonpath_first_string(&v, extract).ok_or_else(|| {
                    FaucetError::Source(format!(
                        "decode `extract`: '{extract}' matched no string field"
                    ))
                })?;
                buf = s.into_bytes();
            }
            DecodeStep::Simple(SimpleStep::Base64) => {
                let text = std::str::from_utf8(&buf).map_err(|e| {
                    FaucetError::Source(format!("decode `base64`: buffer is not UTF-8 text: {e}"))
                })?;
                buf = base64::engine::general_purpose::STANDARD
                    .decode(text.trim())
                    .map_err(|e| FaucetError::Source(format!("decode `base64`: {e}")))?;
            }
            DecodeStep::Simple(SimpleStep::Gunzip) => {
                buf = read_capped(
                    flate2::read::GzDecoder::new(Cursor::new(&buf)),
                    MAX_DECODED_BYTES,
                    "gunzip",
                )?;
            }
            DecodeStep::Unzip { unzip } => {
                buf = unzip_member(&buf, unzip.member.as_deref())?;
            }
            DecodeStep::Parse { parse } => return Ok((buf, Some(parse.clone()))),
        }
    }
    Ok((buf, None))
}

/// Read `reader` to the end, failing once it yields more than `cap` bytes.
fn read_capped(reader: impl Read, cap: u64, step: &str) -> Result<Vec<u8>, FaucetError> {
    let mut out = Vec::new();
    reader
        .take(cap + 1)
        .read_to_end(&mut out)
        .map_err(|e| FaucetError::Source(format!("decode `{step}`: {e}")))?;
    if out.len() as u64 > cap {
        return Err(FaucetError::Source(format!(
            "decode `{step}`: the decompressed data exceeds {cap} bytes"
        )));
    }
    Ok(out)
}

/// Check every `parse.records_path` at load time, so a typo fails the config
/// rather than every run yielding zero records (API-62).
pub fn validate_steps(steps: &[DecodeStep]) -> Result<(), FaucetError> {
    for step in steps {
        if let DecodeStep::Parse { parse } = step
            && let Some(path) = &parse.records_path
        {
            Value::Null.query(path).map_err(|e| {
                FaucetError::Config(format!(
                    "decode `parse`: invalid `records_path` '{path}': {e}"
                ))
            })?;
        }
    }
    Ok(())
}

fn jsonpath_first_string(v: &Value, path: &str) -> Option<String> {
    let results = v.query(path).ok()?;
    match results.first()? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Minimal glob: `*` matches any run. Supports `*.ext`, `prefix*`, `*mid*`,
/// `*a*b*`, and exact names.
fn glob_match(pattern: &str, name: &str) -> bool {
    if !pattern.contains('*') {
        return pattern == name;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    let mut pos = 0usize;
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() {
            continue;
        }
        if i == 0 {
            if !name[pos..].starts_with(part) {
                return false;
            }
            pos += part.len();
        } else if i == parts.len() - 1 {
            return name[pos..].ends_with(part);
        } else {
            match name[pos..].find(part) {
                Some(idx) => pos += idx + part.len(),
                None => return false,
            }
        }
    }
    true
}

fn unzip_member(bytes: &[u8], member: Option<&str>) -> Result<Vec<u8>, FaucetError> {
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes))
        .map_err(|e| FaucetError::Source(format!("decode `unzip`: not a valid zip: {e}")))?;
    let mut matched: Vec<(usize, String)> = Vec::new();
    for i in 0..archive.len() {
        let f = archive
            .by_index(i)
            .map_err(|e| FaucetError::Source(format!("decode `unzip`: {e}")))?;
        let name = f
            .name()
            .map_err(|e| FaucetError::Source(format!("decode `unzip`: {e}")))?;
        if f.is_file() && member.is_none_or(|pat| glob_match(pat, &name)) {
            matched.push((i, name.into_owned()));
        }
    }
    let selector = member
        .map(|m| format!("'{m}'"))
        .unwrap_or_else(|| "any".into());
    let idx = match matched.as_slice() {
        [(idx, _)] => *idx,
        [] => {
            return Err(FaucetError::Source(format!(
                "decode `unzip`: no member matched {selector}"
            )));
        }
        several => {
            let names: Vec<&str> = several.iter().map(|(_, n)| n.as_str()).collect();
            return Err(FaucetError::Source(format!(
                "decode `unzip`: {} members match {selector} ({}); set `member` to select exactly one",
                several.len(),
                names.join(", ")
            )));
        }
    };
    let f = archive
        .by_index(idx)
        .map_err(|e| FaucetError::Source(format!("decode `unzip`: {e}")))?;
    read_capped(f, MAX_DECODED_BYTES, "unzip")
}

async fn parse_records(
    bytes: &[u8],
    spec: &ParseSpec,
    csv_null_values: &[String],
    csv_quote: u8,
) -> Result<Vec<Value>, FaucetError> {
    match spec.format {
        ParseFormat::Json => {
            let v: Value = faucet_core::fidelity::from_slice(bytes)
                .map_err(|e| FaucetError::Source(format!("decode `parse` json: {e}")))?;
            records_from_value(v, spec.records_path.as_deref())
        }
        ParseFormat::Csv => {
            let dialect = crate::format::CsvDialect {
                delimiter: spec.delimiter.unwrap_or(b','),
                has_headers: spec.has_headers,
                quote: csv_quote,
            };
            crate::format::parse_csv_with_nulls(bytes, dialect, csv_null_values)
                .await
                .map_err(|e| FaucetError::Source(format!("decode `parse` csv: {e}")))
        }
        ParseFormat::Xlsx => {
            crate::format::parse_excel(bytes, spec.sheet.as_deref(), spec.header_row)
                .map_err(|e| FaucetError::Source(format!("decode `parse` xlsx: {e}")))
        }
        ParseFormat::Xml => {
            let v = xml_to_json(bytes)?;
            records_from_value(v, spec.records_path.as_deref())
        }
    }
}

/// Turn a JSON value into records: apply `records_path` if given, else an array
/// becomes the records and any other value becomes a single record.
fn records_from_value(v: Value, records_path: Option<&str>) -> Result<Vec<Value>, FaucetError> {
    match records_path {
        Some(path) => v
            .query(path)
            .map(|ms| ms.into_iter().cloned().collect())
            .map_err(|e| {
                FaucetError::Source(format!(
                    "decode `parse`: invalid `records_path` '{path}': {e}"
                ))
            }),
        None => Ok(match v {
            Value::Array(a) => a,
            other => vec![other],
        }),
    }
}

/// One open element in the compact XML decoder: its object and its accumulated
/// text. The stack is seeded with a synthetic document-root frame.
type XmlFrame = (Map<String, Value>, String);

/// Unbalanced-input error for the compact XML decoder.
///
/// The frame stack is seeded with one synthetic document-root frame, so
/// *balanced* input never empties it — but an unbalanced extra `</x>` pops the
/// root, and the frame access that follows used to `.expect()`, i.e. panic on
/// untrusted network input inside a live pipeline. `quick_xml`'s
/// `check_end_names` happens to reject the mismatch first, but that is a
/// dependency default, not an invariant this code owns (#654 L25) — so the
/// shortfall is reported as a typed error.
fn unbalanced_xml(detail: &str) -> FaucetError {
    FaucetError::Source(format!(
        "decode `parse` xml: malformed XML: {detail}; the document has more closing \
         than opening tags"
    ))
}

/// Borrow the innermost open frame, or report unbalanced input.
fn top_frame<'a>(stack: &'a mut [XmlFrame], detail: &str) -> Result<&'a mut XmlFrame, FaucetError> {
    stack.last_mut().ok_or_else(|| unbalanced_xml(detail))
}

/// Pop the innermost open frame, or report unbalanced input.
fn pop_frame(stack: &mut Vec<XmlFrame>, detail: &str) -> Result<XmlFrame, FaucetError> {
    stack.pop().ok_or_else(|| unbalanced_xml(detail))
}

/// Compact XML → JSON: each element becomes an object of its children; repeated
/// child tags become arrays; attributes are `@name`; text is `#text` (or the
/// value directly when an element has only text).
fn xml_to_json(bytes: &[u8]) -> Result<Value, FaucetError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|e| FaucetError::Source(format!("decode `parse` xml: not UTF-8: {e}")))?;
    let mut reader = quick_xml::Reader::from_str(text);
    // A stack of (object, text-accumulator) frames; index 0 is the document root.
    let mut stack: Vec<(Map<String, Value>, String)> = vec![(Map::new(), String::new())];

    fn local(name: &str) -> String {
        name.rsplit(':').next().unwrap_or_default().to_string()
    }
    fn bad(m: impl std::fmt::Display) -> FaucetError {
        FaucetError::Source(format!("decode `parse` xml: {m}"))
    }
    fn attrs(e: &quick_xml::events::BytesStart) -> Result<Map<String, Value>, FaucetError> {
        let mut m = Map::new();
        for a in e.attributes() {
            let a = a.map_err(|e| bad(format!("malformed attribute: {e}")))?;
            let v = a
                .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                .map_err(|e| bad(format!("attribute `{}`: {e}", a.key.as_ref())))?;
            m.insert(
                format!("@{}", local(a.key.as_ref())),
                Value::String(v.into_owned()),
            );
        }
        Ok(m)
    }
    fn reference(r: &quick_xml::events::BytesRef<'_>) -> Result<String, FaucetError> {
        if let Some(ch) = r
            .resolve_char_ref()
            .map_err(|e| bad(format!("invalid character reference `&{};`: {e}", &**r)))?
        {
            return Ok(ch.to_string());
        }
        quick_xml::escape::resolve_predefined_entity(r)
            .map(str::to_string)
            .ok_or_else(|| bad(format!("undefined entity reference `&{};`", &**r)))
    }
    fn insert_child(parent: &mut Map<String, Value>, key: String, val: Value) {
        match parent.get_mut(&key) {
            Some(Value::Array(arr)) => arr.push(val),
            Some(existing) => {
                let prev = existing.take();
                parent.insert(key, Value::Array(vec![prev, val]));
            }
            None => {
                parent.insert(key, val);
            }
        }
    }
    fn finish(obj: Map<String, Value>, text: String) -> Value {
        let trimmed = text.trim();
        if obj.is_empty() {
            Value::String(trimmed.to_string())
        } else {
            let mut obj = obj;
            if !trimmed.is_empty() {
                obj.insert("#text".to_string(), Value::String(trimmed.to_string()));
            }
            Value::Object(obj)
        }
    }

    loop {
        let event = reader.read_event().map_err(bad)?;
        let text = match &event {
            Event::Eof => break,
            Event::Start(e) => {
                // `stack[0]` is the synthetic document root.
                if stack.len() > faucet_core::util::MAX_XML_DEPTH {
                    return Err(faucet_core::util::xml_too_deep());
                }
                stack.push((attrs(e)?, String::new()));
                continue;
            }
            Event::Empty(e) => {
                let name = local(e.name().as_ref());
                let val = finish(attrs(e)?, String::new());
                let top = top_frame(&mut stack, "element after the document root closed")?;
                insert_child(&mut top.0, name, val);
                continue;
            }
            Event::End(e) => {
                let name = local(e.name().as_ref());
                let detail = format!("unexpected end tag `</{name}>`");
                let (obj, text) = pop_frame(&mut stack, &detail)?;
                let val = finish(obj, text);
                let top = top_frame(&mut stack, &detail)?;
                insert_child(&mut top.0, name, val);
                continue;
            }
            Event::Text(t) => t.xml10_content().into_owned(),
            Event::CData(t) => t.xml10_content().into_owned(),
            Event::GeneralRef(r) => reference(r)?,
            _ => continue,
        };
        top_frame(&mut stack, "text after the document root closed")?
            .1
            .push_str(&text);
    }
    if stack.len() != 1 {
        return Err(bad(
            "the document ended inside an open element — the body is truncated or not closed",
        ));
    }
    let (root, _) = stack.pop().unwrap_or_default();
    Ok(Value::Object(root))
}

#[cfg(test)]
mod tests {

    /// #626 — which decode chains may stream.
    ///
    /// The classifier is the safety boundary: saying "yes" to a chain that
    /// needs the whole body would mis-decode silently, so each "no" is pinned.
    mod stream_plan {
        use super::*;

        #[test]
        fn a_truncated_xml_body_fails_to_parse() {
            let err = xml_to_json(b"<a><b><c>1</c>").unwrap_err();
            assert!(err.to_string().contains("truncated"), "{err}");
            assert!(xml_to_json(b"<a><b>1</b></a>").is_ok());
        }

        fn parse(format: ParseFormat) -> DecodeStep {
            DecodeStep::Parse {
                parse: ParseSpec {
                    format,
                    records_path: None,
                    delimiter: None,
                    has_headers: true,
                    sheet: None,
                    header_row: 0,
                },
            }
        }

        #[test]
        fn a_bare_csv_parse_streams_with_its_dialect() {
            let plan = csv_stream_plan(&[parse(ParseFormat::Csv)]).expect("streamable");
            assert_eq!(plan.delimiter, b',');
            assert!(plan.has_headers);

            let mut tabbed = parse(ParseFormat::Csv);
            if let DecodeStep::Parse { parse } = &mut tabbed {
                parse.delimiter = Some(b'\t');
                parse.has_headers = false;
            }
            let plan = csv_stream_plan(&[tabbed]).expect("streamable");
            assert_eq!(plan.delimiter, b'\t');
            assert!(!plan.has_headers);
        }

        #[test]
        fn every_other_terminal_format_is_buffered() {
            for f in [ParseFormat::Json, ParseFormat::Xml] {
                assert!(
                    csv_stream_plan(&[parse(f)]).is_none(),
                    "{f:?} parses a complete document and cannot stream"
                );
            }
        }

        #[test]
        fn a_records_path_disqualifies_streaming() {
            // `records_path` selects into a parsed document, which a
            // row-at-a-time reader never materializes.
            let mut step = parse(ParseFormat::Csv);
            if let DecodeStep::Parse { parse } = &mut step {
                parse.records_path = Some("$.rows".into());
            }
            assert!(csv_stream_plan(&[step]).is_none());
        }

        #[test]
        fn a_byte_step_before_the_parse_disqualifies_streaming() {
            // gunzip/base64 would each need their own streaming wrapper; until
            // then the chain must fall back rather than decode garbage.
            for pre in [SimpleStep::Gunzip, SimpleStep::Base64] {
                assert!(
                    csv_stream_plan(&[DecodeStep::Simple(pre), parse(ParseFormat::Csv)]).is_none(),
                    "{pre:?} before the parse must fall back to buffered"
                );
            }
            // ...and an `extract` prefix, which needs a whole JSON document.
            assert!(
                csv_stream_plan(&[
                    DecodeStep::Extract {
                        extract: "$.data".into()
                    },
                    parse(ParseFormat::Csv)
                ])
                .is_none()
            );
        }

        #[test]
        fn an_empty_chain_does_not_stream() {
            // No decode chain at all means `response_format` handles the body.
            assert!(csv_stream_plan(&[]).is_none());
        }
    }
    use super::*;
    use serde_json::json;

    fn parse_json() -> ParseSpec {
        ParseSpec {
            format: ParseFormat::Json,
            records_path: None,
            delimiter: None,
            has_headers: true,
            sheet: None,
            header_row: 0,
        }
    }

    #[test]
    fn glob_matches_common_patterns() {
        assert!(glob_match("*.csv", "report.csv"));
        assert!(!glob_match("*.csv", "report.txt"));
        assert!(glob_match("data*", "data_2024.csv"));
        assert!(glob_match("*part*", "x_part_1"));
        assert!(glob_match("exact.csv", "exact.csv"));
        assert!(!glob_match("exact.csv", "other.csv"));
        assert!(glob_match("*a*b*", "xxaxxbxx"));
        assert!(!glob_match("*a*b*", "xxbxxaxx"));
    }

    #[tokio::test]
    async fn extract_base64_json_chain() {
        // A JSON envelope holding a base64-encoded JSON array.
        let inner = br#"[{"id":1},{"id":2}]"#;
        let b64 = base64::engine::general_purpose::STANDARD.encode(inner);
        let body = json!({ "d": { "payload": b64 } }).to_string();
        let steps = vec![
            DecodeStep::Extract {
                extract: "$.d.payload".into(),
            },
            DecodeStep::Simple(SimpleStep::Base64),
            DecodeStep::Parse {
                parse: parse_json(),
            },
        ];
        let recs = run_decode(body.as_bytes(), &steps).await.unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[1]["id"], 2);
    }

    #[tokio::test]
    async fn a_gunzip_csv_chain_honours_the_source_csv_quote() {
        use flate2::{Compression, write::GzEncoder};
        use std::io::Write;
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(b"Id,Note\n1,'a, b'\n").unwrap();
        let gz = enc.finish().unwrap();
        let steps = vec![
            DecodeStep::Simple(SimpleStep::Gunzip),
            DecodeStep::Parse {
                parse: ParseSpec {
                    format: ParseFormat::Csv,
                    ..parse_json()
                },
            },
        ];
        let recs = run_decode_with_csv(&gz, &steps, &[], b'\'').await.unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0]["Note"], "a, b");
        assert_eq!(recs[0].as_object().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn gunzip_csv_chain() {
        use flate2::{Compression, write::GzEncoder};
        use std::io::Write;
        let csv = b"a,b\n1,2\n3,4\n";
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(csv).unwrap();
        let gz = enc.finish().unwrap();
        let steps = vec![
            DecodeStep::Simple(SimpleStep::Gunzip),
            DecodeStep::Parse {
                parse: ParseSpec {
                    format: ParseFormat::Csv,
                    ..parse_json()
                },
            },
        ];
        let recs = run_decode(&gz, &steps).await.unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0]["a"], "1");
        assert_eq!(recs[1]["b"], "4");
    }

    #[tokio::test]
    async fn unzip_member_glob_chain() {
        use std::io::Write;
        use zip::write::SimpleFileOptions;
        let mut cur = Cursor::new(Vec::new());
        {
            let mut zw = zip::ZipWriter::new(&mut cur);
            let opts = SimpleFileOptions::default();
            zw.start_file("notes.txt", opts).unwrap();
            zw.write_all(b"ignore").unwrap();
            zw.start_file("data.csv", opts).unwrap();
            zw.write_all(b"x\n9\n").unwrap();
            zw.finish().unwrap();
        }
        let zip_bytes = cur.into_inner();
        let steps = vec![
            DecodeStep::Unzip {
                unzip: UnzipSpec {
                    member: Some("*.csv".into()),
                },
            },
            DecodeStep::Parse {
                parse: ParseSpec {
                    format: ParseFormat::Csv,
                    ..parse_json()
                },
            },
        ];
        let recs = run_decode(&zip_bytes, &steps).await.unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0]["x"], "9");
    }

    #[tokio::test]
    async fn default_parse_is_json_and_records_path_works() {
        let body = br#"{"items":[{"n":1},{"n":2}]}"#;
        // No parse step → default json, whole object is one record.
        let recs = run_decode(body, &[]).await.unwrap();
        assert_eq!(recs.len(), 1);
        // With records_path → the array.
        let steps = vec![DecodeStep::Parse {
            parse: ParseSpec {
                records_path: Some("$.items[*]".into()),
                ..parse_json()
            },
        }];
        let recs = run_decode(body, &steps).await.unwrap();
        assert_eq!(recs.len(), 2);
    }

    #[test]
    fn xml_to_json_handles_repeated_elements_and_attrs() {
        let xml = br#"<root><row id="1"><n>a</n></row><row id="2"><n>b</n></row></root>"#;
        let v = xml_to_json(xml).unwrap();
        let rows = &v["root"]["row"];
        assert!(rows.is_array());
        assert_eq!(rows[0]["@id"], "1");
        assert_eq!(rows[0]["n"], "a");
        assert_eq!(rows[1]["n"], "b");
    }

    #[tokio::test]
    async fn xml_parse_with_records_path() {
        let xml = br#"<root><row><n>a</n></row><row><n>b</n></row></root>"#;
        let steps = vec![DecodeStep::Parse {
            parse: ParseSpec {
                format: ParseFormat::Xml,
                records_path: Some("$.root.row[*]".into()),
                ..parse_json()
            },
        }];
        let recs = run_decode(xml, &steps).await.unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[1]["n"], "b");
    }

    #[tokio::test]
    async fn base64_on_non_utf8_errors() {
        let steps = vec![DecodeStep::Simple(SimpleStep::Base64)];
        assert!(run_decode(&[0xff, 0xfe], &steps).await.is_err());
    }

    #[tokio::test]
    async fn extract_missing_field_errors() {
        let steps = vec![DecodeStep::Extract {
            extract: "$.nope".into(),
        }];
        assert!(run_decode(br#"{"a":1}"#, &steps).await.is_err());
    }

    #[tokio::test]
    async fn unzip_no_match_errors() {
        use std::io::Write;
        use zip::write::SimpleFileOptions;
        let mut cur = Cursor::new(Vec::new());
        {
            let mut zw = zip::ZipWriter::new(&mut cur);
            zw.start_file("a.txt", SimpleFileOptions::default())
                .unwrap();
            zw.write_all(b"x").unwrap();
            zw.finish().unwrap();
        }
        let steps = vec![DecodeStep::Unzip {
            unzip: UnzipSpec {
                member: Some("*.csv".into()),
            },
        }];
        assert!(run_decode(&cur.into_inner(), &steps).await.is_err());
    }

    #[test]
    fn decode_step_deserializes_mixed_forms() {
        let steps: Vec<DecodeStep> = serde_json::from_value(json!([
            "base64",
            "gunzip",
            { "extract": "$.x" },
            { "unzip": { "member": "*.csv" } },
            { "parse": { "format": "csv" } }
        ]))
        .unwrap();
        assert_eq!(steps.len(), 5);
        assert!(matches!(steps[0], DecodeStep::Simple(SimpleStep::Base64)));
        assert!(matches!(steps[1], DecodeStep::Simple(SimpleStep::Gunzip)));
        assert!(matches!(steps[2], DecodeStep::Extract { .. }));
        assert!(matches!(steps[3], DecodeStep::Unzip { .. }));
        assert!(matches!(steps[4], DecodeStep::Parse { .. }));
    }

    // ─── Unbalanced-XML frame guards (#654 L25) ─────────────────────────────

    /// An unbalanced extra `</x>` drains the synthetic root frame. That must be
    /// a typed error, never a panic — a panic here would take down a live
    /// pipeline on attacker-controlled input.
    #[test]
    fn top_frame_on_empty_stack_is_a_typed_error() {
        let mut empty: Vec<XmlFrame> = Vec::new();
        let err = top_frame(&mut empty, "text after the document root closed")
            .expect_err("an empty frame stack must error, not panic");
        let FaucetError::Source(msg) = err else {
            panic!("unbalanced XML must be FaucetError::Source, got {err:?}");
        };
        assert_eq!(
            msg,
            "decode `parse` xml: malformed XML: text after the document root closed; \
             the document has more closing than opening tags"
        );
    }

    #[test]
    fn pop_frame_on_empty_stack_is_a_typed_error() {
        let mut empty: Vec<XmlFrame> = Vec::new();
        let err = pop_frame(&mut empty, "unexpected end tag `</a>`")
            .expect_err("an empty frame stack must error, not panic");
        let FaucetError::Source(msg) = err else {
            panic!("unbalanced XML must be FaucetError::Source, got {err:?}");
        };
        assert_eq!(
            msg,
            "decode `parse` xml: malformed XML: unexpected end tag `</a>`; \
             the document has more closing than opening tags"
        );
    }

    #[test]
    fn frame_helpers_return_the_innermost_frame_when_present() {
        let mut stack: Vec<XmlFrame> =
            vec![(Map::new(), "root".into()), (Map::new(), "inner".into())];
        assert_eq!(
            top_frame(&mut stack, "unused").expect("frame present").1,
            "inner"
        );
        assert_eq!(
            pop_frame(&mut stack, "unused").expect("frame present").1,
            "inner"
        );
        assert_eq!(
            top_frame(&mut stack, "unused").expect("frame present").1,
            "root",
            "popping must expose the enclosing frame"
        );
    }

    #[test]
    fn xml_to_json_rejects_unbalanced_end_tag_without_panicking() {
        // `quick_xml`'s `check_end_names` currently rejects this before the
        // frame stack can underflow; either way the contract is the same — a
        // typed `Source` error naming the malformed document, no panic.
        let err =
            xml_to_json(b"<a><b>1</b></a></a>").expect_err("an extra closing tag must be rejected");
        assert!(
            matches!(err, FaucetError::Source(_)),
            "malformed XML must surface as FaucetError::Source, got {err:?}"
        );
    }

    #[test]
    fn xml_to_json_refuses_nesting_beyond_the_shared_limit() {
        let max = faucet_core::util::MAX_XML_DEPTH;
        let doc = |d: usize| format!("{}x{}", "<a>".repeat(d), "</a>".repeat(d));
        assert!(xml_to_json(doc(max).as_bytes()).is_ok());
        for d in [max + 1, 500_000] {
            let err = xml_to_json(doc(d).as_bytes()).unwrap_err();
            assert!(err.to_string().contains("nesting exceeds"), "{err}");
        }
    }

    #[test]
    fn xml_to_json_keeps_the_balanced_happy_path() {
        // Byte-parity guard: the typed-error refactor must not shift decoding.
        let v = xml_to_json(b"<r><a x=\"1\">hi</a><a>there</a></r>").expect("balanced XML decodes");
        assert_eq!(
            v,
            json!({"r": {"a": [{"@x": "1", "#text": "hi"}, "there"]}})
        );
    }

    #[test]
    fn xml_parse_resolves_references_and_refuses_undefined_ones() {
        let v =
            xml_to_json(br#"<r><v p:a="A &amp; B">x &lt; &#65;<![CDATA[&z]]></v></r>"#).unwrap();
        assert_eq!(v["r"]["v"]["@a"], "A & B");
        assert_eq!(v["r"]["v"]["#text"], "x < A&z");
        for (xml, want) in [
            (&b"<r>&nbsp;</r>"[..], "undefined entity"),
            (&b"<r>&#0;</r>"[..], "invalid character reference"),
            (&br#"<r a="1" a="2"/>"#[..], "malformed attribute"),
            (&br#"<r a="&x;"/>"#[..], "attribute `a`"),
        ] {
            let err = xml_to_json(xml).unwrap_err();
            assert!(err.to_string().contains(want), "{err}");
        }
    }

    fn two_csv_zip() -> Vec<u8> {
        use std::io::Write;
        use zip::write::SimpleFileOptions;
        let mut cur = Cursor::new(Vec::new());
        {
            let mut zw = zip::ZipWriter::new(&mut cur);
            let opts = SimpleFileOptions::default();
            zw.start_file("a.csv", opts).unwrap();
            zw.write_all(b"x\n1\n").unwrap();
            zw.start_file("b.csv", opts).unwrap();
            zw.write_all(b"x\n2\n").unwrap();
            zw.finish().unwrap();
        }
        cur.into_inner()
    }

    #[tokio::test]
    async fn unzip_refuses_several_matching_members() {
        // API-42: only the first matching member used to be read, silently.
        for member in [Some("*.csv".to_string()), None] {
            let steps = vec![DecodeStep::Unzip {
                unzip: UnzipSpec { member },
            }];
            let err = run_decode(&two_csv_zip(), &steps).await.unwrap_err();
            assert!(err.to_string().contains("2 members match"), "{err}");
            assert!(err.to_string().contains("a.csv, b.csv"), "{err}");
        }
        let steps = vec![
            DecodeStep::Unzip {
                unzip: UnzipSpec {
                    member: Some("b.*".into()),
                },
            },
            DecodeStep::Parse {
                parse: ParseSpec {
                    format: ParseFormat::Csv,
                    ..parse_json()
                },
            },
        ];
        assert_eq!(
            run_decode(&two_csv_zip(), &steps).await.unwrap()[0]["x"],
            "2"
        );
    }

    #[test]
    fn decompression_is_capped() {
        let data = [7u8; 64];
        assert_eq!(read_capped(&data[..], 64, "gunzip").unwrap().len(), 64);
        let err = read_capped(&data[..], 63, "gunzip").unwrap_err();
        assert!(err.to_string().contains("exceeds 63 bytes"), "{err}");
    }

    #[tokio::test]
    async fn an_invalid_parse_records_path_is_an_error_not_zero_records() {
        // API-62: a JSONPath syntax error used to yield an empty list.
        let steps = vec![DecodeStep::Parse {
            parse: ParseSpec {
                records_path: Some("$.items[".into()),
                ..parse_json()
            },
        }];
        let err = run_decode(br#"{"items":[1]}"#, &steps).await.unwrap_err();
        assert!(err.to_string().contains("invalid `records_path`"), "{err}");
        let err = validate_steps(&steps).unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)), "{err:?}");
        assert!(
            validate_steps(&[DecodeStep::Parse {
                parse: parse_json()
            }])
            .is_ok()
        );
    }
}
