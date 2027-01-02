//! Cumulative stream schema for records whose schema is inferred.
//!
//! Pure logic: the first page's inferred schema is sent as-is; each later page
//! is folded in, and a new `SCHEMA` message is needed only when the fold
//! widened something (a new field, a new type, a field turning nullable).

use faucet_core::Value;
use serde_json::{Map, json};

/// Fold `page` (an `infer_schema` object) into `current`. Returns whether
/// `current` changed. Widening is recursive: a new key inside a nested object,
/// or a new element type inside an array, widens the schema too.
pub fn widen(current: &mut Value, page: &Value) -> bool {
    let empty = Map::new();
    let page_props = page
        .get("properties")
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    if !current.get("properties").is_some_and(Value::is_object) {
        *current = json!({"type": "object", "properties": {}});
    }
    let props = current
        .get_mut("properties")
        .and_then(Value::as_object_mut)
        .expect("properties object ensured above");
    widen_object(props, page_props)
}

/// Fold an object's `page_props` into `props` (new key -> added nullable, key
/// missing from the page -> nullable, shared key -> types and nested shape).
fn widen_object(props: &mut Map<String, Value>, page_props: &Map<String, Value>) -> bool {
    let mut changed = false;
    for (key, schema) in page_props {
        match props.get_mut(key) {
            None => {
                let mut schema = schema.clone();
                add_type(&mut schema, "null");
                props.insert(key.clone(), schema);
                changed = true;
            }
            Some(existing) => {
                for t in types(schema) {
                    changed |= add_type(existing, &t);
                }
                changed |= widen_nested(existing, schema);
            }
        }
    }
    for (key, existing) in props.iter_mut() {
        if !page_props.contains_key(key) {
            changed |= add_type(existing, "null");
        }
    }
    changed
}

/// Fold the nested shape (`properties` of an object, `items` of an array) of
/// `page` into `existing`, when `existing` admits that type.
fn widen_nested(existing: &mut Value, page: &Value) -> bool {
    let kinds = types(existing);
    let mut changed = false;
    if kinds.iter().any(|t| t == "object")
        && let Some(page_props) = page.get("properties").and_then(Value::as_object)
        && let Some(obj) = existing.as_object_mut()
    {
        let props = obj
            .entry("properties")
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(props) = props.as_object_mut() {
            changed |= widen_object(props, page_props);
        }
    }
    if kinds.iter().any(|t| t == "array")
        && let Some(page_items) = page.get("items")
        && page_items.is_object()
        && let Some(obj) = existing.as_object_mut()
    {
        match obj.get_mut("items") {
            None => {
                obj.insert("items".into(), page_items.clone());
                changed = true;
            }
            Some(items) if items.is_object() => {
                for t in types(page_items) {
                    changed |= add_type(items, &t);
                }
                changed |= widen_nested(items, page_items);
            }
            Some(_) => {}
        }
    }
    changed
}

fn types(schema: &Value) -> Vec<String> {
    match schema.get("type") {
        Some(Value::String(t)) => vec![t.clone()],
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(|t| t.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

/// Add `t` to `schema.type`; returns whether it was missing. A schema without
/// a `type` accepts everything and is left alone.
fn add_type(schema: &mut Value, t: &str) -> bool {
    let Some(obj) = schema.as_object_mut() else {
        return false;
    };
    let current = match obj.get("type") {
        Some(Value::String(s)) => vec![s.clone()],
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(|x| x.as_str().map(str::to_string))
            .collect(),
        _ => return false,
    };
    if current.iter().any(|c| c == t) {
        return false;
    }
    let mut all = current;
    all.push(t.to_string());
    obj.insert(
        "type".into(),
        Value::Array(all.into_iter().map(Value::String).collect()),
    );
    true
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_new_nested_key_widens_the_schema() {
        let mut cur = json!({"type": "object", "properties": {
            "addr": {"type": ["object", "null"], "properties": {"city": {"type": "string"}}}
        }});
        let page = json!({"type": "object", "properties": {
            "addr": {"type": "object", "properties": {
                "city": {"type": "string"}, "zip": {"type": "string"}
            }}
        }});
        assert!(widen(&mut cur, &page));
        assert_eq!(
            cur["properties"]["addr"]["properties"]["zip"]["type"],
            json!(["string", "null"])
        );
        assert!(!widen(&mut cur, &page));
    }

    #[test]
    fn a_new_array_element_type_widens_items_and_a_missing_nested_key_turns_nullable() {
        let mut cur = json!({"type": "object", "properties": {
            "tags": {"type": "array", "items": {"type": "integer"}},
            "addr": {"type": "object", "properties": {"city": {"type": "string"}}}
        }});
        let page = json!({"type": "object", "properties": {
            "tags": {"type": "array", "items": {"type": "string"}},
            "addr": {"type": "object", "properties": {}}
        }});
        assert!(widen(&mut cur, &page));
        assert_eq!(
            cur["properties"]["tags"]["items"]["type"],
            json!(["integer", "string"])
        );
        assert_eq!(
            cur["properties"]["addr"]["properties"]["city"]["type"],
            json!(["string", "null"])
        );
        assert!(!widen(&mut cur, &page));
    }

    #[test]
    fn an_array_of_objects_gaining_a_key_widens() {
        let mut cur = json!({"type": "object", "properties": {
            "rows": {"type": "array", "items": {"type": "object", "properties": {"a": {"type": "integer"}}}}
        }});
        let page = json!({"type": "object", "properties": {
            "rows": {"type": "array", "items": {"type": "object", "properties": {"a": {"type": "integer"}, "b": {"type": "string"}}}}
        }});
        assert!(widen(&mut cur, &page));
        assert!(cur["properties"]["rows"]["items"]["properties"]["b"].is_object());
    }

    use super::*;

    #[test]
    fn first_page_initializes() {
        let mut cur = Value::Null;
        let page = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
        assert!(widen(&mut cur, &page));
        assert_eq!(cur["properties"]["id"]["type"], json!(["integer", "null"]));
    }

    #[test]
    fn identical_page_is_no_change() {
        let page = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
        let mut cur = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
        assert!(!widen(&mut cur, &page));
        assert_eq!(cur, page);
    }

    #[test]
    fn widens_types_new_fields_and_missing_fields() {
        let mut cur = json!({"type": "object", "properties": {
            "id": {"type": "integer"},
            "gone": {"type": "string"},
            "any": {}
        }});
        let page = json!({"type": "object", "properties": {
            "id": {"type": ["number", "null"]},
            "new": {"type": "boolean"},
            "any": {"type": "string"}
        }});
        assert!(widen(&mut cur, &page));
        assert_eq!(
            cur["properties"]["id"]["type"],
            json!(["integer", "number", "null"])
        );
        assert_eq!(cur["properties"]["new"]["type"], json!(["boolean", "null"]));
        assert_eq!(cur["properties"]["gone"]["type"], json!(["string", "null"]));
        assert_eq!(cur["properties"]["any"], json!({}));
        assert!(!widen(&mut cur, &page));
    }

    #[test]
    fn untyped_page_fields_add_nothing() {
        let mut cur = json!({"type": "object", "properties": {"x": {"type": "string"}}});
        let page = json!({"type": "object", "properties": {"x": {}}});
        assert!(!widen(&mut cur, &page));
        assert_eq!(cur["properties"]["x"]["type"], json!("string"));
    }

    #[test]
    fn non_object_property_schemas_are_left_alone() {
        let mut cur = json!({"type": "object", "properties": {"x": true}});
        let page = json!({"type": "object", "properties": {"x": {"type": "string"}}});
        assert!(!widen(&mut cur, &page));
        let mut cur = json!({"type": "object", "properties": {"x": true}});
        assert!(!widen(
            &mut cur,
            &json!({"type": "object", "properties": {}})
        ));
    }
}
