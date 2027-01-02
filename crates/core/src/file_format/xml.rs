//! XML read/write for the file connectors (#604).
//!
//! The decoder is the compact element→object mapping the REST source has used
//! since #515: each element becomes an object of its children, repeated child
//! tags become arrays, attributes are `@name`, and text is `#text` (or the
//! value directly when an element has only text). Namespaces are stripped to
//! their local name, except on attributes whose local names would collide
//! (`a:id` and `b:id` stay `@a:id` / `@b:id`).
//!
//! XML has **no canonical record boundary**, so one is declared
//! ([`XmlOptions::record_element`](super::XmlOptions)). A custom selector that
//! misses in a non-empty document is reported as a source error.

use crate::error::FaucetError;
use quick_xml::events::{BytesEnd, BytesStart, BytesText, Event};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::HashSet;

/// Parse XML bytes into records.
///
/// A custom `record_element` selects the outermost matching descendants of
/// the document root in document order. If none match, a matching root is one
/// record. A missing match is an error for a non-empty root. The default name
/// (`record`) uses direct children or a chain of single wrappers, then falls
/// back to the root's children if they all have one name.
pub fn decode(bytes: &[u8], record_element: &str) -> Result<Vec<Value>, FaucetError> {
    if record_element != super::default_record_element() {
        let (text, encoding) = xml_text(bytes)?;
        return parse(&text, encoding, Some(record_element)).map(|(_, records)| records);
    }

    let mut doc = to_json(bytes)?;
    if let Some(path) = default_records_path(&doc, record_element) {
        // Moved out of the document, which is dropped right after.
        let mut found = &mut doc;
        for key in &path {
            found = match found.get_mut(key.as_str()) {
                Some(next) => next,
                None => unreachable!("the path was read from this document"),
            };
        }
        return Ok(match found.take() {
            Value::Array(items) => items,
            other => vec![other],
        });
    }
    match root_children(&doc) {
        Some(children) => Ok(children),
        None if is_empty_document(&doc) => Ok(Vec::new()),
        None => Err(FaucetError::Source(format!(
            "xml: no <{record_element}> elements, and the document root has no repeated child to \
             use instead — set `xml.record_element` to the element that delimits one record"
        ))),
    }
}

/// The default record element: directly under the root, or as the only
/// child of a chain of single (non-repeated) wrapper elements below it
/// (`<export><rows><record/>…</rows></export>`). An element that has other
/// children besides `name` is a record itself, so its `name` field is data;
/// so is a `name` below a wrapper that holds only text.
///
/// Returned as the keys leading to it from the document, so the caller can
/// move the value out.
fn default_records_path(doc: &Value, name: &str) -> Option<Vec<String>> {
    let (root_key, root) = doc.as_object()?.iter().next()?;
    let root = root.as_object()?;
    let mut path = vec![root_key.clone()];
    if root.contains_key(name) {
        path.push(name.to_string());
        return Some(path);
    }
    let mut map = root;
    loop {
        let mut real = map
            .iter()
            .filter(|(k, _)| !k.starts_with('@') && *k != "#text");
        match (real.next(), real.next()) {
            (Some((k, found)), None) if k == name => {
                // A text-only element is a field of a one-row document, not
                // the record list.
                path.push(k.clone());
                return matches!(found, Value::Object(_) | Value::Array(_)).then_some(path);
            }
            (Some((k, Value::Object(child))), None) => {
                path.push(k.clone());
                map = child;
            }
            _ => return None,
        }
    }
}

/// Whether the document is a single element with no children and no text.
fn is_empty_document(doc: &Value) -> bool {
    let Some(root) = doc.as_object().and_then(|m| m.values().next()) else {
        return true;
    };
    match root {
        Value::String(s) => s.trim().is_empty(),
        Value::Object(map) => map.is_empty(),
        _ => false,
    }
}

/// The document root's children, when the root wraps exactly one repeated
/// element. Returns `None` for a root with several differently-named children,
/// where "the records" would be a guess.
fn root_children(doc: &Value) -> Option<Vec<Value>> {
    let root = doc.as_object()?.values().next()?;
    let map = root.as_object()?;
    let real: Vec<(&String, &Value)> = map
        .iter()
        .filter(|(k, _)| !k.starts_with('@') && *k != "#text")
        .collect();
    match real.as_slice() {
        [(_, Value::Array(items))] => Some(items.to_vec()),
        [(_, single)] => Some(vec![(*single).clone()]),
        _ => None,
    }
}

/// Any writer failure, whatever `quick_xml` calls it in this version.
fn err<E: std::fmt::Display>(e: E) -> FaucetError {
    FaucetError::Sink(format!("xml: {e}"))
}

/// Write records as XML: `<root><record>…</record>…</root>`.
///
/// Scalars become text elements; a nested object becomes a nested element; an
/// array becomes a repeated element, which is the shape [`decode`] reads back.
pub fn encode(
    records: &[Value],
    root_element: &str,
    record_element: &str,
) -> Result<Vec<u8>, FaucetError> {
    for (what, name) in [("root", root_element), ("record", record_element)] {
        if !legal_element_name(name) {
            return Err(FaucetError::Sink(format!(
                "xml: the {what} element name `{name}` is not a legal XML element name"
            )));
        }
    }
    let mut w = quick_xml::Writer::new(Vec::new());
    // A prefixed name needs its prefix bound to a namespace to be
    // namespace-well-formed: both prefixes are declared once, on the root, so
    // no record carries (and decodes back as) a namespace attribute.
    w.write_event(Event::Start(root_start(root_element, record_element)))
        .map_err(err)?;
    for (index, r) in records.iter().enumerate() {
        w.write_event(Event::Start(BytesStart::new(record_element)))
            .map_err(err)?;
        write_value(&mut w, r, record_element, index + 1)?;
        w.write_event(Event::End(BytesEnd::new(record_element)))
            .map_err(err)?;
    }
    w.write_event(Event::End(BytesEnd::new(root_element)))
        .map_err(err)?;
    Ok(w.into_inner())
}

fn write_value(
    w: &mut quick_xml::Writer<Vec<u8>>,
    v: &Value,
    field: &str,
    record: usize,
) -> Result<(), FaucetError> {
    match v {
        Value::Object(map) => {
            let mut names = HashSet::with_capacity(map.len());
            for (k, child) in map {
                let name = sanitize(k);
                if !names.insert(name.clone()) {
                    return Err(FaucetError::Sink(format!(
                        "xml: record {record} has sibling fields with the same XML element name after substitution"
                    )));
                }
                match child {
                    Value::Array(items) => {
                        for item in items {
                            w.write_event(Event::Start(BytesStart::new(&name)))
                                .map_err(err)?;
                            write_value(w, item, k, record)?;
                            w.write_event(Event::End(BytesEnd::new(&name)))
                                .map_err(err)?;
                        }
                    }
                    other => {
                        w.write_event(Event::Start(BytesStart::new(&name)))
                            .map_err(err)?;
                        write_value(w, other, k, record)?;
                        w.write_event(Event::End(BytesEnd::new(&name)))
                            .map_err(err)?;
                    }
                }
            }
            Ok(())
        }
        Value::Null => Ok(()),
        other => {
            let text = super::cell_text(other);
            if let Some(c) = text.chars().find(|c| !is_xml_char(*c)) {
                return Err(FaucetError::Sink(format!(
                    "xml: field `{field}` holds the character U+{:04X}, which XML 1.0 \
                     cannot represent",
                    c as u32
                )));
            }
            w.write_event(Event::Text(BytesText::new(&text)))
                .map_err(err)
        }
    }
}

fn is_xml_char(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r' | '\u{20}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}' | '\u{10000}'..)
}

/// The root element's start, declaring each distinct prefix of the root and
/// record names (`m:rows` gets `xmlns:m="urn:faucet-stream:m"`); [`decode`]
/// reads elements back by local name, so the URN never matters.
fn root_start(root: &str, record: &str) -> BytesStart<'static> {
    let mut start = BytesStart::new(root.to_owned());
    let mut declared: Vec<&str> = Vec::new();
    for name in [root, record] {
        if let Some((prefix, _)) = name.split_once(':')
            && !declared.contains(&prefix)
        {
            declared.push(prefix);
            start.push_attribute((
                format!("xmlns:{prefix}").as_str(),
                format!("urn:faucet-stream:{prefix}").as_str(),
            ));
        }
    }
    start
}

/// A legal element name for the root or record element: an XML name, or one
/// prefix and a local name (`m:row`, which [`decode`] reads back by its local
/// name) each of which is one.
fn legal_element_name(name: &str) -> bool {
    let part = |part: &str| {
        let mut chars = part.chars();
        chars.next().is_some_and(name_start) && chars.all(name_char)
    };
    match name.split_once(':') {
        Some((prefix, local)) => part(prefix) && part(local),
        None => part(name),
    }
}

fn name_start(c: char) -> bool {
    matches!(
        c,
        'A'..='Z' | '_' | 'a'..='z'
            | '\u{C0}'..='\u{D6}' | '\u{D8}'..='\u{F6}' | '\u{F8}'..='\u{2FF}'
            | '\u{370}'..='\u{37D}' | '\u{37F}'..='\u{1FFF}' | '\u{200C}'..='\u{200D}'
            | '\u{2070}'..='\u{218F}' | '\u{2C00}'..='\u{2FEF}' | '\u{3001}'..='\u{D7FF}'
            | '\u{F900}'..='\u{FDCF}' | '\u{FDF0}'..='\u{FFFD}' | '\u{10000}'..='\u{EFFFF}'
    )
}

fn name_char(c: char) -> bool {
    name_start(c)
        || matches!(c, '-' | '.' | '0'..='9' | '\u{B7}' | '\u{300}'..='\u{36F}' | '\u{203F}'..='\u{2040}')
}

fn sanitize(key: &str) -> String {
    if key.is_empty() {
        return "field".into();
    }
    let mut out = String::with_capacity(key.len());
    for (i, c) in key.chars().enumerate() {
        let legal = if i == 0 { name_start(c) } else { name_char(c) };
        out.push(if legal { c } else { '_' });
    }
    out
}

/// One open element: its object and its accumulated text.
type Frame = (Map<String, Value>, String);

fn unbalanced(detail: &str) -> FaucetError {
    FaucetError::Source(format!(
        "xml: malformed XML: {detail}; the document has more closing than opening tags"
    ))
}

fn top(stack: &mut [Option<Frame>]) -> Result<&mut Option<Frame>, FaucetError> {
    stack
        .last_mut()
        .ok_or_else(|| unbalanced("missing parent frame"))
}

fn attrs(e: &BytesStart) -> Result<Map<String, Value>, FaucetError> {
    let mut parsed: Vec<(String, String)> = Vec::new();
    for a in e.attributes() {
        let a = a.map_err(|e| FaucetError::Source(format!("xml: malformed attribute: {e}")))?;
        let v = a
            .normalized_value(quick_xml::XmlVersion::Implicit1_0)
            .map_err(|e| {
                FaucetError::Source(format!("xml: attribute `{}`: {e}", a.key.as_ref()))
            })?;
        let qname = a.key.as_ref().to_string();
        parsed.push((qname, v.into_owned()));
    }
    let mut seen: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for (q, _) in &parsed {
        *seen.entry(local(q)).or_default() += 1;
    }
    let mut m = Map::new();
    for (q, v) in parsed {
        let short = local(&q);
        let key = if seen.get(&short).copied().unwrap_or(0) > 1 {
            format!("@{q}")
        } else {
            format!("@{short}")
        };
        m.insert(key, Value::String(v));
    }
    Ok(m)
}

fn local(name: &str) -> String {
    name.rsplit(':').next().unwrap_or_default().to_string()
}

/// Resolve `&name;` (the five XML entities) or a character reference.
fn reference(r: &quick_xml::events::BytesRef<'_>) -> Result<String, FaucetError> {
    if let Some(ch) = r.resolve_char_ref().map_err(|e| {
        FaucetError::Source(format!(
            "xml: invalid character reference `&{};`: {e}",
            &**r
        ))
    })? {
        return Ok(ch.to_string());
    }
    quick_xml::escape::resolve_predefined_entity(r)
        .map(str::to_string)
        .ok_or_else(|| FaucetError::Source(format!("xml: undefined entity reference `&{};`", &**r)))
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

/// The deepest element nesting [`to_json`] accepts (shared by every XML
/// converter, see [`crate::util::MAX_XML_DEPTH`]).
pub use crate::util::MAX_XML_DEPTH;

fn encoding_error(detail: &str) -> FaucetError {
    FaucetError::Source(format!("xml: {detail}"))
}

fn xml_text(bytes: &[u8]) -> Result<(Cow<'_, str>, Option<&'static str>), FaucetError> {
    if bytes.starts_with(&[0, 0, 0xFE, 0xFF]) || bytes.starts_with(&[0xFF, 0xFE, 0, 0]) {
        return Err(encoding_error("UTF-32 is unsupported"));
    }
    type ReadUnit = fn([u8; 2]) -> u16;
    let (payload, read_unit, encoding): (&[u8], ReadUnit, _) = match bytes {
        [0xFF, 0xFE, payload @ ..] => (payload, u16::from_le_bytes, "UTF-16LE"),
        [0xFE, 0xFF, payload @ ..] => (payload, u16::from_be_bytes, "UTF-16BE"),
        _ => {
            let text = std::str::from_utf8(bytes)
                .map_err(|e| FaucetError::Source(format!("xml: not UTF-8: {e}")))?;
            return Ok((Cow::Borrowed(text), None));
        }
    };
    let (units, remainder) = payload.as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(encoding_error("UTF-16 input has an incomplete code unit"));
    }
    let mut text = String::new();
    text.try_reserve_exact(units.len() * 3)
        .map_err(|_| encoding_error("could not allocate a UTF-16 decoding buffer"))?;
    for ch in char::decode_utf16(units.iter().copied().map(read_unit)) {
        text.push(ch.map_err(|_| encoding_error("UTF-16 input contains an unpaired surrogate"))?);
    }
    Ok((Cow::Owned(text), Some(encoding)))
}

fn check_encoding(
    decl: &quick_xml::events::BytesDecl<'_>,
    encoding: &str,
) -> Result<(), FaucetError> {
    if let Some(declared) = decl.encoding() {
        let declared =
            declared.map_err(|_| encoding_error("malformed XML encoding declaration"))?;
        if !declared.eq_ignore_ascii_case("UTF-16") && !declared.eq_ignore_ascii_case(encoding) {
            return Err(encoding_error(
                "XML encoding declaration disagrees with the UTF-16 BOM",
            ));
        }
    }
    Ok(())
}

/// Compact XML → JSON.
pub fn to_json(bytes: &[u8]) -> Result<Value, FaucetError> {
    let (text, encoding) = xml_text(bytes)?;
    parse(&text, encoding, None).map(|(root, _)| Value::Object(root))
}

fn parse(
    text: &str,
    encoding: Option<&str>,
    selector: Option<&str>,
) -> Result<(Map<String, Value>, Vec<Value>), FaucetError> {
    let mut reader = quick_xml::Reader::from_str(text);
    reader.config_mut().expand_empty_elements = true;
    let mut stack = vec![Some((Map::new(), String::new()))];
    let mut names = Vec::new();
    let mut records = Vec::new();
    let mut selected_depth = None;
    let mut root_has_children = false;
    // The `@name` keys of the root's own namespace declarations: not data.
    let mut root_ns: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut root_nonempty = None;
    let mut root_matches = false;
    let mut root_seen = false;
    let mut doctype_seen = false;

    loop {
        let position = reader.buffer_position();
        match reader
            .read_event()
            .map_err(|e| FaucetError::Source(format!("xml: {e}")))?
        {
            Event::Eof => break,
            Event::Start(e) => {
                if names.len() >= MAX_XML_DEPTH {
                    return Err(FaucetError::Source(format!(
                        "xml: elements are nested more than {MAX_XML_DEPTH} levels deep"
                    )));
                }
                let name = local(e.name().as_ref());
                let depth = names.len() + 1;
                if depth == 1 && std::mem::replace(&mut root_seen, true) {
                    return Err(FaucetError::Source(
                        "xml: multiple document elements".into(),
                    ));
                }
                if selector.is_some() {
                    root_has_children |= depth == 2;
                    if depth > 1 && selected_depth.is_none() && selector == Some(name.as_str()) {
                        selected_depth = Some(depth);
                    }
                }
                if depth == 1 && selector.is_some() {
                    for a in e.attributes().flatten() {
                        let key = a.key.as_ref().to_string();
                        if key == "xmlns" {
                            root_ns.insert("@xmlns".into());
                        } else if key.starts_with("xmlns:") {
                            root_ns.insert(format!("@{}", local(&key)));
                        }
                    }
                }
                let obj = attrs(&e)?;
                let retain = selector.is_none() || depth == 1 || selected_depth.is_some();
                stack.push(retain.then_some((obj, String::new())));
                names.push(name);
            }
            Event::Text(t) => {
                let content = t.xml10_content();
                if names.is_empty() {
                    if !content.trim_matches([' ', '\t', '\r', '\n']).is_empty() {
                        return Err(FaucetError::Source(
                            "xml: text outside the document element".into(),
                        ));
                    }
                } else if let Some((_, text)) = top(&mut stack)? {
                    text.push_str(&content);
                }
            }
            Event::CData(t) => {
                if names.is_empty() {
                    return Err(FaucetError::Source(
                        "xml: content outside the document element".into(),
                    ));
                }
                if let Some((_, text)) = top(&mut stack)? {
                    text.push_str(&t.xml10_content());
                }
            }
            Event::GeneralRef(r) => {
                if names.is_empty() {
                    return Err(FaucetError::Source(
                        "xml: content outside the document element".into(),
                    ));
                }
                let value = reference(&r)?;
                if let Some((_, text)) = top(&mut stack)? {
                    text.push_str(&value);
                }
            }
            Event::End(_) => {
                let depth = names.len();
                let name = names
                    .pop()
                    .ok_or_else(|| unbalanced("unmatched closing tag"))?;
                let frame = stack
                    .pop()
                    .ok_or_else(|| unbalanced("unmatched closing tag"))?;
                if let Some((obj, text)) = frame {
                    if depth == 1 && selector.is_some() {
                        root_matches = selector == Some(name.as_str());
                        // Attributes alone (`<rows count="0"/>`) are an empty
                        // export, not data the selector failed to find, unless
                        // an attribute carries the record element's own name
                        // (the records were written as attributes): then it is
                        // data the decoder does not read, and is refused. Any
                        // attribute-only root is logged, since an error reply
                        // (`<Error code="17"/>`) has the same shape.
                        let attributes_name_the_record = selector.is_some_and(|record| {
                            obj.keys().any(|k| {
                                !root_ns.contains(k) && k.strip_prefix('@') == Some(record)
                            })
                        });
                        if !root_has_children
                            && obj
                                .keys()
                                .any(|k| k.starts_with('@') && !root_ns.contains(k))
                        {
                            tracing::warn!(
                                "xml: the document element has attributes and no children; \
                                 reading it as an empty export"
                            );
                        }
                        root_nonempty = Some(
                            root_has_children
                                || attributes_name_the_record
                                || !text.trim_matches([' ', '\t', '\r', '\n']).is_empty(),
                        );
                    } else {
                        let val = finish(obj, text);
                        if selected_depth == Some(depth) {
                            records.push(val);
                            selected_depth = None;
                        } else if let Some((parent, _)) = top(&mut stack)? {
                            insert_child(parent, name, val);
                        }
                    }
                }
            }
            Event::Decl(decl) => {
                if position != 0 {
                    return Err(FaucetError::Source(
                        "xml: declaration must be at the start of the document".into(),
                    ));
                }
                if let Some(encoding) = encoding {
                    check_encoding(&decl, encoding)?;
                }
            }
            Event::DocType(_) if root_seen || std::mem::replace(&mut doctype_seen, true) => {
                return Err(FaucetError::Source(
                    "xml: document type must occur once before the document element".into(),
                ));
            }
            _ => {}
        }
    }
    if let Some(open) = names.last() {
        return Err(FaucetError::Source(format!(
            "xml: document ended inside <{open}> — the input is truncated or not closed"
        )));
    }
    if !root_seen {
        return Err(FaucetError::Source("xml: missing document element".into()));
    }
    let Some(Some((root, _))) = stack.pop() else {
        return Err(unbalanced("document root closed twice"));
    };
    if let Some(selector) = selector {
        let nonempty = root_nonempty.unwrap_or_default();
        if records.is_empty() && root_matches {
            let (document, _) = parse(text, encoding, None)?;
            records.extend(document.into_values());
        } else if records.is_empty() && nonempty {
            return Err(FaucetError::Source(format!(
                "xml: no <{selector}> descendants of the document root — check `xml.record_element`"
            )));
        }
    }
    Ok((root, records))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_default_record_name_only_matches_directly_under_the_root() {
        let xml = b"<exports><item><id>1</id><record>A-1</record></item>\
                    <item><id>2</id><record>B-2</record></item></exports>";
        assert_eq!(
            decode(xml, "record").expect("decode"),
            vec![
                json!({"id": "1", "record": "A-1"}),
                json!({"id": "2", "record": "B-2"})
            ]
        );
        // A named element is still found at any depth.
        assert_eq!(
            decode(xml, "id").expect("decode"),
            vec![json!("1"), json!("2")]
        );
    }

    #[test]
    fn the_default_record_name_is_found_below_single_wrapper_elements() {
        let xml = b"<export><rows><record><id>1</id></record>\
                    <record><id>2</id></record></rows></export>";
        assert_eq!(
            decode(xml, "record").expect("decode"),
            vec![json!({"id": "1"}), json!({"id": "2"})]
        );
        let xml = b"<response><meta a=\"1\"><records><record><id>1</id></record></records></meta></response>";
        assert_eq!(
            decode(xml, "record").expect("decode"),
            vec![json!({"id": "1"})]
        );
        // One row that carries a `record` field is still one row, also when
        // that field is its only one.
        let xml = b"<exports><item><id>1</id><record>A-1</record></item></exports>";
        assert_eq!(
            decode(xml, "record").expect("decode"),
            vec![json!({"id": "1", "record": "A-1"})]
        );
        let xml = b"<exports><item><record>A-1</record></item></exports>";
        assert_eq!(
            decode(xml, "record").expect("decode"),
            vec![json!({"record": "A-1"})]
        );
        let xml = b"<exports><rows><record><id>1</id></record></rows></exports>";
        assert_eq!(
            decode(xml, "record").expect("decode"),
            vec![json!({"id": "1"})]
        );
    }

    #[test]
    fn a_document_cut_between_records_is_an_error() {
        let xml = br#"<records><record><a>1</a></record><record><a>2"#;
        let err = decode(xml, "record").unwrap_err().to_string();
        assert!(err.contains("ended inside <a>"), "{err}");
        let err = decode(b"<records><record><a>1</a></record>", "record")
            .unwrap_err()
            .to_string();
        assert!(err.contains("ended inside <records>"), "{err}");
    }

    #[test]
    fn namespaced_attributes_with_one_local_name_keep_their_prefix() {
        let xml = br#"<rows xmlns:a="u:a" xmlns:b="u:b"><row a:id="1" b:id="2" n="x"/></rows>"#;
        assert_eq!(
            decode(xml, "row").expect("decode"),
            vec![json!({"@a:id": "1", "@b:id": "2", "@n": "x"})]
        );
    }

    #[test]
    fn a_named_record_element_selects_the_records() {
        let xml = br#"<rows><row><id>1</id><n>a</n></row><row><id>2</id><n>b</n></row></rows>"#;
        assert_eq!(
            decode(xml, "row").expect("decode"),
            vec![json!({"id": "1", "n": "a"}), json!({"id": "2", "n": "b"})]
        );
    }

    #[test]
    fn many_attributes_parse_and_a_duplicate_name_is_refused() {
        // RUSTSEC-2026-0194 is fixed in quick-xml 0.41+, so the duplicate-name
        // check is back on: a repeated attribute is malformed XML, not "last wins".
        let many: String = (0..50_000).map(|i| format!(" a{i}=\"{i}\"")).collect();
        let xml = format!("<rows><row{many} id=\"1\"/></rows>");
        let rows = decode(xml.as_bytes(), "row").expect("decode");
        assert_eq!(rows[0]["@a49999"], json!("49999"));
        let err = decode(br#"<rows><row id="1" id="2"/></rows>"#, "row").expect_err("dup");
        assert!(err.to_string().contains("malformed attribute"), "{err}");
    }

    #[test]
    fn references_resolve_and_undefined_entities_fail() {
        let v = to_json(br#"<r><v a="A &amp; B">x &lt; &#65;<![CDATA[&z]]></v></r>"#).unwrap();
        assert_eq!(v["r"]["v"]["@a"], json!("A & B"));
        assert_eq!(v["r"]["v"]["#text"], json!("x < A&z"));
        let err = to_json(b"<r>&nbsp;</r>").expect_err("undefined");
        assert!(err.to_string().contains("undefined entity"), "{err}");
        let err = to_json(b"<r>&#0;</r>").expect_err("bad char ref");
        assert!(
            err.to_string().contains("invalid character reference"),
            "{err}"
        );
        let err = to_json(br#"<r a="&nbsp;"/>"#).expect_err("attr");
        assert!(err.to_string().contains("attribute `a`"), "{err}");
    }

    fn nested(depth: usize) -> Vec<u8> {
        format!("{}x{}", "<a>".repeat(depth), "</a>".repeat(depth)).into_bytes()
    }

    #[test]
    fn a_hostile_nesting_depth_is_refused_rather_than_overflowing_the_stack() {
        let err = decode(&nested(250_000), "row").expect_err("too deep");
        assert!(err.to_string().contains("nested more than"), "{err}");
    }

    #[test]
    fn nesting_up_to_the_limit_still_decodes() {
        let v = to_json(&nested(MAX_XML_DEPTH)).expect("at the limit");
        let mut cur = &v;
        for _ in 0..MAX_XML_DEPTH {
            cur = &cur["a"];
        }
        assert_eq!(cur, &json!("x"));
        assert!(to_json(&nested(MAX_XML_DEPTH + 1)).is_err());
    }

    #[test]
    fn a_custom_selector_keeps_document_order_and_owns_nested_matches() {
        let xml = br#"<row xmlns:p="urn:rows"><a><row id="1"><row id="nested"/></row></a><b><p:row id="2"/></b><a><row id="3"/><row/></a></row>"#;
        assert_eq!(
            decode(xml, "row").expect("decode"),
            vec![
                json!({"@id": "1", "row": {"@id": "nested"}}),
                json!({"@id": "2"}),
                json!({"@id": "3"}),
                json!(""),
            ]
        );
    }

    #[test]
    fn a_custom_selector_uses_a_matching_root_without_matching_descendants() {
        for (xml, expected) in [
            (
                r#"<p:row xmlns:p="urn:rows" id="7"><p:field>a</p:field><field>b</field> text </p:row>"#,
                json!({"@p": "urn:rows", "@id": "7", "field": ["a", "b"], "#text": "text"}),
            ),
            ("<row> some text </row>", json!("some text")),
            ("<row/>", json!("")),
            ("<row> \r\n\t </row>", json!("")),
        ] {
            assert_eq!(
                decode(xml.as_bytes(), "row").expect("decode"),
                vec![expected]
            );
        }

        let xml = utf16("<row><id>1</id></row>", true);
        assert_eq!(
            decode(&xml, "row").expect("decode"),
            vec![json!({"id": "1"})]
        );
    }

    #[test]
    fn both_record_selectors_require_one_complete_document() {
        for selector in ["record", "row"] {
            for invalid in [
                "<a><record/></a><b><row/></b>",
                "outside<a/>",
                "<a/>outside",
                "<a/><![CDATA[ ]]>",
                "<a/><!DOCTYPE a>",
                "<!-- only -->",
                "<a/><?xml version='1.0'?>",
            ] {
                assert!(
                    decode(invalid.as_bytes(), selector).is_err(),
                    "{selector}: {invalid}"
                );
            }
            assert!(
                decode(b"<!-- before --><a/> \n<!-- after -->", selector)
                    .unwrap()
                    .is_empty()
            );
        }
        assert_eq!(
            decode(b"<a><wrapper><row><id>7</id></row></wrapper></a>", "row").unwrap(),
            [json!({"id": "7"})]
        );
    }

    #[test]
    fn a_custom_selector_miss_requires_an_empty_root() {
        for xml in [
            "<rows><summary>empty export</summary></rows>",
            "<rows><summary/><totals/></rows>",
            "<rows>text</rows>",
            "<rows row='x'/>",
            "<rows>&#160;</rows>",
        ] {
            let err = decode(xml.as_bytes(), "row").expect_err("missing descendant");
            assert!(matches!(err, FaucetError::Source(_)));
            assert!(err.to_string().contains("no <row> descendants"), "{err}");
        }
        for xml in ["<rows/>", "<rows> \r\n\t </rows>", "<rows count='0'/>"] {
            assert!(
                decode(xml.as_bytes(), "row")
                    .expect("empty root")
                    .is_empty()
            );
        }
        assert!(decode(b"", "row").is_err());
    }

    #[test]
    fn references_and_cdata_outside_the_root_are_refused() {
        for xml in ["<a/>&amp;", "&amp;<a/>", "<a/><![CDATA[x]]>"] {
            let err = decode(xml.as_bytes(), "").unwrap_err().to_string();
            assert!(err.contains("outside the document element"), "{xml}: {err}");
        }
        let err = decode(b"<a/><!DOCTYPE a>", "").unwrap_err().to_string();
        assert!(err.contains("document type must occur once"), "{err}");
    }

    #[test]
    fn custom_selection_validates_input_after_a_match() {
        for xml in [
            "<rows><row id='1'/>",
            "<rows><row id='1'/><summary id='1' id='2'/></rows>",
            "<rows><row id='1'/><summary>&unknown;</summary></rows>",
            "<rows><row id='1'/></rows><summary/>",
            "<rows><row id='1'/></rows>trailing text",
            "<row><id>1</id>",
            "<row><id>1</id></row><summary/>",
            "<row/>trailing text",
        ] {
            let err = decode(xml.as_bytes(), "row").expect_err("malformed document");
            assert!(matches!(err, FaucetError::Source(_)), "{err}");
        }
    }

    #[test]
    fn a_single_record_is_still_a_list_of_one() {
        let xml = br#"<rows><row><id>1</id></row></rows>"#;
        assert_eq!(
            decode(xml, "row").expect("decode"),
            vec![json!({"id": "1"})]
        );
    }

    #[test]
    fn the_record_element_is_found_at_any_depth() {
        let xml = br#"<env><body><rows><row><id>1</id></row></rows></body></env>"#;
        assert_eq!(
            decode(xml, "row").expect("decode"),
            vec![json!({"id": "1"})]
        );
    }

    #[test]
    fn without_a_match_the_roots_children_are_used() {
        // `<rows><row/>…</rows>` read with the default `record` name still
        // works, rather than silently returning nothing.
        let xml = br#"<rows><row><id>1</id></row><row><id>2</id></row></rows>"#;
        assert_eq!(decode(xml, "record").expect("decode").len(), 2);
    }

    #[test]
    fn a_self_closing_element_and_cdata_decode() {
        let v = to_json(br#"<r><e/><c><![CDATA[raw <>&]]></c><!-- ignored --></r>"#).expect("json");
        assert_eq!(v["r"]["e"], json!(""));
        assert_eq!(v["r"]["c"], json!("raw <>&"));
    }

    #[test]
    fn three_repeated_elements_accumulate_into_one_array() {
        // The second occurrence promotes the value to an array; the third
        // takes the push branch.
        let recs = decode(br#"<rs><r>a</r><r>b</r><r>c</r></rs>"#, "r").expect("decode");
        assert_eq!(recs, vec![json!("a"), json!("b"), json!("c")]);
    }

    #[test]
    fn a_root_wrapping_a_single_child_still_yields_one_record() {
        // `root_children` has a distinct arm for a lone non-array child.
        let recs = decode(br#"<rows><row><id>1</id></row></rows>"#, "record").expect("decode");
        assert_eq!(recs, vec![json!({"id": "1"})]);
    }

    #[test]
    fn emptiness_is_judged_on_the_root_shape() {
        assert!(is_empty_document(&json!({})));
        assert!(is_empty_document(&json!({"r": ""})));
        assert!(is_empty_document(&json!({"r": "   "})));
        assert!(is_empty_document(&json!({"r": {}})));
        assert!(!is_empty_document(&json!({"r": "text"})));
        assert!(!is_empty_document(&json!({"r": {"a": 1}})));
        assert!(!is_empty_document(&json!({"r": [1]})));
    }

    #[test]
    fn the_writer_error_helper_is_prefixed() {
        assert_eq!(err("boom").to_string(), "Sink error: xml: boom");
    }

    #[test]
    fn an_empty_document_reads_back_as_zero_records_not_an_error() {
        let bytes = encode(&[], "records", "record").expect("encode");
        assert_eq!(
            String::from_utf8(bytes.clone()).unwrap(),
            "<records></records>"
        );
        assert!(decode(&bytes, "record").expect("decode").is_empty());
    }

    #[test]
    fn an_ambiguous_root_is_an_error_naming_the_option() {
        let xml = br#"<doc><a>1</a><b>2</b></doc>"#;
        let err = decode(xml, "record").expect_err("ambiguous");
        assert!(err.to_string().contains("xml.record_element"), "{err}");
    }

    #[test]
    fn attributes_text_and_namespaces_map_compactly() {
        let xml = br#"<r><x ns:k="v">t</x></r>"#;
        let v = to_json(xml).expect("json");
        assert_eq!(v["r"]["x"]["@k"], json!("v"));
        assert_eq!(v["r"]["x"]["#text"], json!("t"));
    }

    #[test]
    fn unbalanced_input_is_a_typed_error_not_a_panic() {
        // Untrusted input must never panic a live pipeline. `quick_xml`'s own
        // `check_end_names` usually rejects the mismatch first, so the message
        // is normally its — the guard here is that the frame-stack accesses
        // report rather than `.expect()`, whichever layer catches it.
        let err = to_json(b"<a></a></a>").expect_err("unbalanced");
        assert!(matches!(err, FaucetError::Source(_)), "{err}");
        assert!(unbalanced("x").to_string().contains("malformed XML"));
    }

    #[test]
    fn encode_refuses_text_and_names_xml_cannot_represent() {
        let err = encode(&[json!({"note": "line\u{1}break"})], "rs", "r")
            .unwrap_err()
            .to_string();
        assert!(err.contains("`note`") && err.contains("U+0001"), "{err}");
        assert!(encode(&[json!({"t": "tab\tand\nnewline é"})], "rs", "r").is_ok());
        // One prefix and a local name is a legal element name (declared on the
        // root when written); see the prefixed round-trip test.
        assert!(encode(&[], "ns:rows", "r").is_ok());
        for bad in ["", "1rows", "a b", "a:b:c", ":r", "r:", "x²", "\u{301}a"] {
            assert!(encode(&[], bad, "r").is_err(), "{bad:?}");
            assert!(encode(&[], "rs", bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn encode_round_trips_through_decode() {
        let recs = vec![json!({"id": "1", "n": "a"}), json!({"id": "2", "n": "b"})];
        let bytes = encode(&recs, "records", "record").expect("encode");
        assert_eq!(
            String::from_utf8(bytes.clone()).unwrap(),
            "<records><record><id>1</id><n>a</n></record><record><id>2</id><n>b</n></record></records>"
        );
        assert_eq!(decode(&bytes, "record").expect("decode"), recs);
    }

    #[test]
    fn an_array_field_becomes_a_repeated_element() {
        let bytes = encode(&[json!({"t": ["a", "b"]})], "rs", "r").expect("encode");
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            "<rs><r><t>a</t><t>b</t></r></rs>"
        );
    }

    #[test]
    fn a_key_that_is_not_a_legal_element_name_is_substituted_not_rejected() {
        let bytes = encode(&[json!({"a b/c": 1, "2x": 2})], "rs", "r").expect("encode");
        let s = String::from_utf8(bytes).unwrap();
        assert!(s.contains("<a_b_c>1</a_b_c>"), "{s}");
        assert!(s.contains("<_x>2</_x>"), "{s}");
    }

    #[test]
    fn a_prefixed_root_or_record_name_is_written_and_read_back() {
        let bytes = encode(&[json!({"id": 1})], "m:rows", "m:row").unwrap();
        assert_eq!(
            String::from_utf8(bytes.clone()).unwrap(),
            "<m:rows xmlns:m=\"urn:faucet-stream:m\"><m:row><id>1</id></m:row></m:rows>"
        );
        assert_eq!(decode(&bytes, "row").unwrap(), [json!({"id": "1"})]);
        // Different prefixes are each declared once, on the root, and no
        // record decodes with a namespace field.
        let bytes = encode(&[json!({"id": 1})], "a:rows", "b:row").unwrap();
        let text = String::from_utf8(bytes.clone()).unwrap();
        assert!(
            text.starts_with(
                "<a:rows xmlns:a=\"urn:faucet-stream:a\" xmlns:b=\"urn:faucet-stream:b\">"
            ),
            "{text}"
        );
        assert_eq!(text.matches("xmlns").count(), 2, "{text}");
        assert_eq!(decode(&bytes, "row").unwrap(), [json!({"id": "1"})]);
        // An empty prefixed export is empty, with nothing to warn about.
        assert!(
            decode(b"<m:rows xmlns:m=\"urn:x\"/>", "row")
                .unwrap()
                .is_empty()
        );
        for bad in ["a:b:c", ":a", "a:", "1a", "a b", ""] {
            assert!(encode(&[], bad, "row").is_err(), "{bad:?}");
            assert!(encode(&[], "rows", bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn xml_name_character_ranges_apply_to_framing_and_fields() {
        for valid in ["é", "\u{200C}r", "a\u{301}", "a·b", "\u{10000}"] {
            assert!(encode(&[], valid, valid).is_ok(), "{valid:?}");
        }
        let bytes = encode(&[json!({"x²": "one", "a\u{301}": "two"})], "rs", "r").expect("encode");
        assert_eq!(
            decode(&bytes, "r").expect("decode"),
            vec![json!({"x_": "one", "a\u{301}": "two"})]
        );
    }

    #[test]
    fn colliding_xml_field_names_fail_with_a_scoped_error() {
        for record in [
            json!({"customer id": "one", "customer_id": "two"}),
            json!({"nested": [{"customer id": "one", "customer_id": "two"}]}),
            json!({"": "one", "field": "two"}),
            json!({"x²": "one", "x_": "two"}),
            json!({"customer id": [], "customer_id": "two"}),
        ] {
            let err = encode(&[json!({"id": "first"}), record], "rows", "row")
                .expect_err("colliding fields");
            assert!(matches!(err, FaucetError::Sink(_)));
            let message = err.to_string();
            assert!(message.contains("record 2 has sibling fields"), "{message}");
            assert!(!message.contains("customer"), "{message}");
        }
        let bytes = encode(
            &[json!({"a": {"customer id": "one"}, "b": {"customer_id": "two"}})],
            "rows",
            "row",
        )
        .expect("independent objects");
        assert_eq!(
            decode(&bytes, "row").expect("decode"),
            vec![json!({"a": {"customer_id": "one"}, "b": {"customer_id": "two"}})]
        );
    }

    fn utf16(text: &str, little_endian: bool) -> Vec<u8> {
        let mut bytes = if little_endian {
            vec![0xFF, 0xFE]
        } else {
            vec![0xFE, 0xFF]
        };
        for unit in text.encode_utf16() {
            bytes.extend(if little_endian {
                unit.to_le_bytes()
            } else {
                unit.to_be_bytes()
            });
        }
        bytes
    }

    #[test]
    fn bom_marked_utf16_uses_the_same_mapping_as_utf8() {
        let body = r#"<rows><row label="café">あ😀 &amp; data</row></rows>"#;
        let expected = vec![json!({"@label": "café", "#text": "あ😀 & data"})];
        for (little_endian, endian_encoding) in [(true, "utf-16le"), (false, "utf-16be")] {
            for declaration in [
                String::new(),
                r#"<?xml version="1.0" encoding="UTF-16"?>"#.to_owned(),
                format!(r#"<?xml version="1.0" encoding="{endian_encoding}"?>"#),
            ] {
                let bytes = utf16(&format!("{declaration}{body}"), little_endian);
                assert_eq!(decode(&bytes, "row").unwrap(), expected);
                assert_eq!(to_json(&bytes).unwrap(), to_json(body.as_bytes()).unwrap());
            }
        }
        let bom_utf8 = format!("\u{FEFF}{body}");
        assert_eq!(decode(bom_utf8.as_bytes(), "row").unwrap(), expected);
    }

    #[test]
    fn utf16_refuses_incomplete_units_invalid_surrogates_and_encoding_mismatches() {
        let mut odd = utf16("<rows/>", true);
        odd.push(0);
        let mut surrogate = utf16("<rows/>", false);
        surrogate.extend(0xD800u16.to_be_bytes());
        let contradictory = utf16(r#"<?xml version="1.0" encoding="UTF-8"?><rows/>"#, true);
        let wrong_endian = utf16(r#"<?xml version="1.0" encoding="UTF-16BE"?><rows/>"#, true);
        let malformed = utf16(r#"<?xml version="1.0" encoding=UTF-16?><rows/>"#, false);
        for (bytes, expected) in [
            (odd, "incomplete code unit"),
            (surrogate, "unpaired surrogate"),
            (contradictory, "disagrees with the UTF-16 BOM"),
            (wrong_endian, "disagrees with the UTF-16 BOM"),
            (malformed, "malformed XML encoding declaration"),
            (vec![0xFF, 0xFE, 0, 0], "UTF-32 is unsupported"),
        ] {
            let err = to_json(&bytes).expect_err("invalid encoding");
            assert!(matches!(err, FaucetError::Source(_)));
            assert!(err.to_string().contains(expected), "{err}");
        }
    }

    #[test]
    fn self_closing_elements_count_toward_the_depth_limit() {
        let depth = MAX_XML_DEPTH - 1;
        let xml = format!("{}<leaf/>{}", "<a>".repeat(depth), "</a>".repeat(depth));
        assert_eq!(decode(xml.as_bytes(), "leaf").unwrap(), vec![json!("")]);

        let depth = MAX_XML_DEPTH;
        let xml = format!("{}<leaf/>{}", "<a>".repeat(depth), "</a>".repeat(depth));
        let err = decode(xml.as_bytes(), "leaf").expect_err("too deep");
        assert!(err.to_string().contains("nested more than"), "{err}");
    }

    #[test]
    fn a_null_field_writes_an_empty_element() {
        let bytes = encode(&[json!({"a": null})], "rs", "r").expect("encode");
        assert_eq!(String::from_utf8(bytes).unwrap(), "<rs><r><a></a></r></rs>");
    }
}
