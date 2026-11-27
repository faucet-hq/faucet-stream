//! Subset comparison of two JSON Schemas, shared by the committed-schema
//! freshness tests.

use serde_json::Value;

/// Every node in `sub` must be present (deep-equal) in `sup`. Collects the
/// JSON pointer of every divergence.
pub fn divergences(sub: &Value, sup: &Value, path: String, out: &mut Vec<String>) {
    match (sub, sup) {
        (Value::Object(a), Value::Object(b)) => {
            for (k, va) in a {
                match b.get(k) {
                    Some(vb) => divergences(va, vb, format!("{path}/{k}"), out),
                    None => out.push(format!("{path}/{k}")),
                }
            }
        }
        (Value::Array(a), Value::Array(b)) => {
            // Order-insensitive containment: every element of `sub` must be a
            // *subset* of some element of `sup` (handles connector `oneOf`),
            // so a smaller feature set than the one the file was generated
            // under (fewer feature-gated fields) still passes.
            for (i, va) in a.iter().enumerate() {
                if !b.iter().any(|vb| is_subset(va, vb)) {
                    out.push(format!("{path}/{i}"));
                }
            }
        }
        _ if sub == sup => {}
        _ => out.push(path),
    }
}

pub fn is_subset(sub: &Value, sup: &Value) -> bool {
    let mut out = Vec::new();
    divergences(sub, sup, String::new(), &mut out);
    out.is_empty()
}
