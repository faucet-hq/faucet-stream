//! Typed reads of a tool call's arguments (#1190 MCP-M2, L5, L11).
//!
//! An absent or `null` argument is `None`; a present value of the wrong JSON
//! type is an error naming the key, the expected and the actual type, never a
//! silent default: `"dry_run": "true"` must not turn into a real run.

use serde_json::Value;

fn kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn wrong(key: &str, expected: &str, got: &Value) -> String {
    format!(
        "invalid arguments: {key}: expected {expected}, got {}",
        kind(got)
    )
}

fn present<'a>(args: &'a Value, key: &str) -> Option<&'a Value> {
    args.get(key).filter(|v| !v.is_null())
}

/// An optional boolean argument.
pub fn opt_bool(args: &Value, key: &str) -> Result<Option<bool>, String> {
    match present(args, key) {
        None => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(v) => Err(wrong(key, "boolean", v)),
    }
}

/// An optional boolean argument, `false` when absent.
pub fn flag(args: &Value, key: &str) -> Result<bool, String> {
    Ok(opt_bool(args, key)?.unwrap_or(false))
}

/// An optional string argument.
pub fn opt_str<'a>(args: &'a Value, key: &str) -> Result<Option<&'a str>, String> {
    match present(args, key) {
        None => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(v) => Err(wrong(key, "string", v)),
    }
}

/// An optional non-negative integer argument.
pub fn opt_u64(args: &Value, key: &str) -> Result<Option<u64>, String> {
    match present(args, key) {
        None => Ok(None),
        Some(v) => v.as_u64().map(Some).ok_or_else(|| wrong(key, "integer", v)),
    }
}

/// An optional object argument.
pub fn opt_object<'a>(
    args: &'a Value,
    key: &str,
) -> Result<Option<&'a serde_json::Map<String, Value>>, String> {
    match present(args, key) {
        None => Ok(None),
        Some(Value::Object(m)) => Ok(Some(m)),
        Some(v) => Err(wrong(key, "object", v)),
    }
}

/// An optional object whose every value is a string (`env`).
pub fn opt_string_map(
    args: &Value,
    key: &str,
) -> Result<Option<std::collections::BTreeMap<String, String>>, String> {
    let Some(m) = opt_object(args, key)? else {
        return Ok(None);
    };
    m.iter()
        .map(|(k, v)| match v {
            Value::String(s) => Ok((k.clone(), s.clone())),
            other => Err(wrong(&format!("{key}.{k}"), "string", other)),
        })
        .collect::<Result<_, _>>()
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_wrong_type_is_an_error_and_absent_or_null_is_none() {
        let a = json!({"dry_run": "true", "n": 3, "s": 1, "o": [], "nul": null});
        assert_eq!(
            opt_bool(&a, "dry_run").unwrap_err(),
            "invalid arguments: dry_run: expected boolean, got string"
        );
        assert_eq!(opt_bool(&a, "missing").unwrap(), None);
        assert_eq!(opt_bool(&a, "nul").unwrap(), None);
        assert!(!flag(&a, "missing").unwrap());
        assert!(flag(&json!({"f": true}), "f").unwrap());
        assert!(
            opt_str(&a, "s")
                .unwrap_err()
                .contains("expected string, got number")
        );
        assert_eq!(opt_str(&json!({"s": "x"}), "s").unwrap(), Some("x"));
        assert_eq!(opt_u64(&a, "n").unwrap(), Some(3));
        assert!(opt_u64(&json!({"n": -1}), "n").is_err());
        assert!(
            opt_u64(&json!({"n": "3"}), "n")
                .unwrap_err()
                .contains("integer")
        );
        assert!(
            opt_object(&a, "o")
                .unwrap_err()
                .contains("expected object, got array")
        );
        assert!(opt_object(&json!({"o": {}}), "o").unwrap().is_some());
    }

    #[test]
    fn a_string_map_refuses_a_non_string_value_and_names_it() {
        let ok = opt_string_map(&json!({"env": {"A": "1"}}), "env")
            .unwrap()
            .unwrap();
        assert_eq!(ok["A"], "1");
        let err = opt_string_map(&json!({"env": {"A": 1}}), "env").unwrap_err();
        assert!(err.contains("env.A: expected string, got number"), "{err}");
        assert!(opt_string_map(&json!({}), "env").unwrap().is_none());
    }
}
