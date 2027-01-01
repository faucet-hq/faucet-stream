//! Shared by `registry_capability_parity.rs` and `pool_size_validation.rs`:
//! a minimal, type-valid config instance synthesized from a connector's JSON
//! Schema.
#![allow(dead_code)]

use serde_json::{Map, Value, json};

/// Recursive deep-merge: object values merge key-by-key, everything else in
/// `overlay` replaces `base`.
pub fn deep_merge(base: &mut Value, overlay: Value) {
    match (base, overlay) {
        (Value::Object(b), Value::Object(o)) => {
            for (k, v) in o {
                deep_merge(b.entry(k).or_insert(Value::Null), v);
            }
        }
        (b, o) => *b = o,
    }
}

/// Synthesize a minimal, type-valid config instance from a connector's JSON
/// Schema: resolve `$ref`, take the first `enum`/`oneOf` variant, and fill every
/// `required` field with a field-name-aware placeholder. Enough to satisfy
/// `serde` + a lazily-constructing `new()`.
pub fn synthesize(schema: &Value, defs: &Map<String, Value>, field: &str, depth: u32) -> Value {
    if depth > 12 {
        return Value::Null;
    }
    if let Some(r) = schema.get("$ref").and_then(Value::as_str) {
        let name = r.rsplit('/').next().unwrap_or(r);
        return match defs.get(name) {
            Some(target) => synthesize(target, defs, field, depth + 1),
            None => Value::Null,
        };
    }
    if let Some(c) = schema.get("const") {
        return c.clone();
    }
    if let Some(first) = schema
        .get("enum")
        .and_then(Value::as_array)
        .and_then(|a| a.first())
    {
        return first.clone();
    }
    for combinator in ["oneOf", "anyOf", "allOf"] {
        if let Some(first) = schema
            .get(combinator)
            .and_then(Value::as_array)
            .and_then(|a| a.first())
        {
            return synthesize(first, defs, field, depth + 1);
        }
    }

    let ty = schema.get("type").and_then(|t| match t {
        Value::String(s) => Some(s.clone()),
        Value::Array(a) => a
            .iter()
            .filter_map(Value::as_str)
            .find(|s| *s != "null")
            .map(String::from),
        _ => None,
    });

    let is_object =
        ty.as_deref() == Some("object") || (ty.is_none() && schema.get("properties").is_some());
    if is_object {
        let props = schema
            .get("properties")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let required: Vec<String> = schema
            .get("required")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(String::from)
                    .collect()
            })
            .unwrap_or_default();
        let mut obj = Map::new();
        for name in &required {
            if let Some(prop) = props.get(name) {
                obj.insert(name.clone(), synthesize(prop, defs, name, depth + 1));
            }
        }
        return Value::Object(obj);
    }

    match ty.as_deref() {
        Some("string") => Value::String(placeholder_string(field)),
        Some("integer") | Some("number") => json!(1),
        Some("boolean") => json!(false),
        Some("array") => json!([]),
        _ => Value::Null,
    }
}

/// A plausible placeholder for a required string field, keyed off its name so a
/// lazily-validating `new()` (URL / host parsing) still accepts it.
pub fn placeholder_string(field: &str) -> String {
    let f = field.to_ascii_lowercase();
    if f.contains("broker") || f.contains("bootstrap") {
        "localhost:9092".into()
    } else if f.contains("url") || f.contains("uri") || f.contains("endpoint") {
        "http://localhost:1/".into()
    } else if f.contains("host") {
        "localhost".into()
    } else if f.contains("path") || f.contains("file") {
        "/tmp/faucet_parity_probe".into()
    } else if f.contains("region") {
        "us-east-1".into()
    } else {
        "x".into()
    }
}

/// [`synthesize`] of a whole config schema, with `overlay` deep-merged on top.
pub fn minimal_config_with(schema: &Value, overlay: Option<Value>) -> Value {
    let empty = Map::new();
    let defs = schema
        .get("$defs")
        .or_else(|| schema.get("definitions"))
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let mut cfg = synthesize(schema, defs, "", 0);
    if let Some(overlay) = overlay {
        deep_merge(&mut cfg, overlay);
    }
    cfg
}
