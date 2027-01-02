//! JSON Schema inference from record samples.
//!
//! Given a slice of JSON values (records from a REST API), produces a JSON Schema
//! that is valid for all of them.  The algorithm:
//!
//! * Each field type is inferred independently per record then **merged** across records.
//! * A field absent from some records gets `"null"` added to its type.
//! * `"integer"` widens to `"number"` when the same field is an integer in some records
//!   and a float in others.
//! * Nested objects are recursively inferred and merged.

use serde_json::{Map, Value, json};
use std::collections::HashSet;

/// Infer a JSON Schema `object` descriptor from a slice of record values.
///
/// Non-object top-level values are ignored.  Returns an empty-properties
/// object schema when `records` is empty or contains no objects.
pub fn infer_schema(records: &[Value]) -> Value {
    let objects: Vec<&Map<String, Value>> = records.iter().filter_map(|r| r.as_object()).collect();
    infer_schema_of_objects(&objects)
}

/// [`infer_schema`] over the object records of a page, already picked out
/// (CORE-PIPE-L3: a caller holding borrowed or copy-on-write maps infers from
/// them without building a `Value` page).
pub(crate) fn infer_schema_of_objects(objects: &[&Map<String, Value>]) -> Value {
    if objects.is_empty() {
        return json!({"type": "object", "properties": {}});
    }

    // Collect all field names across all records.
    let all_keys: HashSet<&String> = objects.iter().flat_map(|o| o.keys()).collect();

    let mut properties = Map::new();

    for key in all_keys {
        let values: Vec<&Value> = objects.iter().filter_map(|o| o.get(key)).collect();
        let records_with_key = values.len();

        let mut field_schema = fold_schemas(values).unwrap_or_else(|| json!({}));

        // Fields absent from some records are implicitly nullable.
        if records_with_key < objects.len() {
            add_null_type(&mut field_schema);
        }

        properties.insert(key.clone(), field_schema);
    }

    json!({
        "type": "object",
        "properties": Value::Object(properties)
    })
}

// ── Internal helpers ──────────────────────────────────────────────────────────

fn infer_value_schema(v: &Value) -> Value {
    match v {
        Value::Null => json!({"type": "null"}),
        Value::Bool(_) => json!({"type": "boolean"}),
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                json!({"type": "integer"})
            } else {
                json!({"type": "number"})
            }
        }
        Value::String(_) => json!({"type": "string"}),
        Value::Array(arr) => {
            let items = fold_schemas(arr.iter()).unwrap_or_else(|| json!({}));
            array_schema(items)
        }
        Value::Object(map) => {
            let props: Map<String, Value> = map
                .iter()
                .map(|(k, v)| (k.clone(), infer_value_schema(v)))
                .collect();
            json!({"type": "object", "properties": Value::Object(props)})
        }
    }
}

const T_NULL: u8 = 1;
const T_BOOLEAN: u8 = 2;
const T_INTEGER: u8 = 4;
const T_NUMBER: u8 = 8;
const T_STRING: u8 = 16;

/// The scalar type bit of a value, `None` for an array or object.
fn scalar_bit(v: &Value) -> Option<u8> {
    match v {
        Value::Null => Some(T_NULL),
        Value::Bool(_) => Some(T_BOOLEAN),
        Value::Number(n) => Some(if n.is_i64() || n.is_u64() {
            T_INTEGER
        } else {
            T_NUMBER
        }),
        Value::String(_) => Some(T_STRING),
        Value::Array(_) | Value::Object(_) => None,
    }
}

/// The schema of a set of scalar types, as the pairwise merge yields it: the
/// union of the types, `integer` dropped when `number` is present, sorted, one
/// type a string and several an array.
fn scalar_schema(mask: u8) -> Value {
    let mut types = Vec::with_capacity(4);
    // Sorted order: boolean, integer, null, number, string.
    if mask & T_BOOLEAN != 0 {
        types.push("boolean".to_owned());
    }
    if mask & T_INTEGER != 0 && mask & T_NUMBER == 0 {
        types.push("integer".to_owned());
    }
    if mask & T_NULL != 0 {
        types.push("null".to_owned());
    }
    if mask & T_NUMBER != 0 {
        types.push("number".to_owned());
    }
    if mask & T_STRING != 0 {
        types.push("string".to_owned());
    }
    json!({ "type": make_type_value(types) })
}

/// `values.map(infer_value_schema).reduce(merge_schemas)`: a run of scalar
/// values folds into a type mask with no allocation per value; the first
/// array or object materialises the schema so far and the rest go through the
/// general merge (CORE-DATA-L8).
fn fold_schemas<'a>(values: impl IntoIterator<Item = &'a Value>) -> Option<Value> {
    let mut mask = 0u8;
    let mut acc: Option<Value> = None;
    for v in values {
        match (&mut acc, scalar_bit(v)) {
            (None, Some(bit)) => mask |= bit,
            (slot, _) => {
                let next = infer_value_schema(v);
                let prior = match slot.take() {
                    Some(a) => Some(a),
                    None if mask != 0 => Some(scalar_schema(mask)),
                    None => None,
                };
                *slot = Some(match prior {
                    Some(a) => merge_schemas(a, next),
                    None => next,
                });
            }
        }
    }
    acc.or_else(|| (mask != 0).then(|| scalar_schema(mask)))
}

/// The one shape of an array schema: `items` is present only when the element
/// type is known. An empty array (or an array of unknowns) is `{"type":"array"}`,
/// the same shape [`merge_schemas`] produces, so one empty array and several
/// hash alike (R553).
fn array_schema(items: Value) -> Value {
    if is_unknown_schema(&items) {
        json!({"type": "array"})
    } else {
        json!({"type": "array", "items": items})
    }
}

/// Merge two schemas into one that is valid for both.
fn merge_schemas(mut a: Value, mut b: Value) -> Value {
    // Two equal single-scalar schemas merge to themselves.
    if is_single_scalar_schema(&a) && a == b {
        return a;
    }
    let types_a = collect_types(&a);
    let types_b = collect_types(&b);
    let mut types = types_a.union(&types_b).cloned().collect::<Vec<_>>();

    // Numeric widening: integer + number → number.
    if types.contains(&"integer".to_string()) && types.contains(&"number".to_string()) {
        types.retain(|t| t != "integer");
    }
    types.sort();
    types.dedup();

    // Build the merged schema, preserving *both* `properties` (when the union
    // includes `object`) and `items` (when it includes `array`). The previous
    // implementation returned early on `object` and dropped any array `items`,
    // so a field that was an array in some records and an object in others
    // lost its element shape (#78/#35).
    // Two untyped fragments carry no information — return the unknown schema
    // `{}` rather than a malformed `{"type": []}` (#78/#35).
    if types.is_empty() {
        return json!({});
    }

    let has_object = types.iter().any(|t| t == "object");
    let has_array = types.iter().any(|t| t == "array");
    // Which sides are objects: a side that is `null` / `string` is not an
    // object *missing* keys, so it must not make the other side's properties
    // nullable (R552).
    let a_obj = types_a.contains("object");
    let b_obj = types_b.contains("object");

    let mut result = Map::new();
    result.insert("type".to_string(), make_type_value(types));

    if has_object {
        let props = match (a_obj, b_obj) {
            (true, true) => merge_properties(take_properties(&mut a), take_properties(&mut b)),
            (true, false) => take_properties(&mut a),
            (false, true) => take_properties(&mut b),
            (false, false) => Map::new(),
        };
        result.insert("properties".to_string(), Value::Object(props));
    }

    if has_array {
        // Merge the element schemas from whichever side(s) carried `items`.
        // Omit `items` entirely when the element type is genuinely unknown
        // (e.g. only empty arrays were seen) rather than emitting `items: {}`.
        let items = match (take_entry(&mut a, "items"), take_entry(&mut b, "items")) {
            (Some(x), Some(y)) => Some(merge_schemas(x, y)),
            (Some(x), None) | (None, Some(x)) => Some(x),
            (None, None) => None,
        };
        if let Some(items) = items
            && !is_unknown_schema(&items)
        {
            result.insert("items".to_string(), items);
        }
    }

    Value::Object(result)
}

/// `{"type": "<one scalar type>"}` and nothing else.
fn is_single_scalar_schema(schema: &Value) -> bool {
    let Value::Object(m) = schema else {
        return false;
    };
    m.len() == 1
        && matches!(
            m.get("type"),
            Some(Value::String(t)) if matches!(t.as_str(), "null" | "boolean" | "integer" | "number" | "string")
        )
}

/// Take the value at `key` out of a schema object.
fn take_entry(schema: &mut Value, key: &str) -> Option<Value> {
    schema.as_object_mut()?.remove(key)
}

/// The `properties` of a schema by move (an empty map when there are none).
fn take_properties(schema: &mut Value) -> Map<String, Value> {
    match take_entry(schema, "properties") {
        Some(Value::Object(p)) => p,
        _ => Map::new(),
    }
}

/// A schema carrying no information — `{}` or `null`. Used to decide whether
/// an array's `items` is worth emitting.
fn is_unknown_schema(schema: &Value) -> bool {
    match schema {
        Value::Object(m) => m.is_empty(),
        Value::Null => true,
        _ => false,
    }
}

fn merge_properties(a: Map<String, Value>, mut b: Map<String, Value>) -> Map<String, Value> {
    let mut result = Map::new();
    for (key, left) in a {
        match b.remove(&key) {
            // Keys in both: merge.
            Some(right) => {
                result.insert(key, merge_schemas(left, right));
            }
            // Keys only in A: field can be absent → nullable.
            None => {
                let mut s = left;
                add_null_type(&mut s);
                result.insert(key, s);
            }
        }
    }
    // Keys only in B: field can be absent → nullable.
    for (key, mut s) in b {
        add_null_type(&mut s);
        result.insert(key, s);
    }
    result
}

fn collect_types(schema: &Value) -> HashSet<String> {
    match schema.get("type") {
        Some(Value::String(t)) => std::iter::once(t.clone()).collect(),
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(String::from))
            .collect(),
        _ => HashSet::new(),
    }
}

/// Add `"null"` to the type of `schema` if not already present.
fn add_null_type(schema: &mut Value) {
    let mut types = collect_types(schema);
    if types.contains("null") {
        return;
    }
    types.insert("null".to_string());
    let new_type = make_type_value(types.into_iter().collect());
    match schema {
        // Insert (not just overwrite) so a type-less `{}` fragment is still
        // marked nullable instead of silently dropping the null.
        Value::Object(map) => {
            map.insert("type".to_string(), new_type);
        }
        // A non-object fragment (e.g. a bare `null`) becomes a minimal
        // nullable object schema.
        _ => *schema = json!({ "type": new_type }),
    }
}

fn make_type_value(mut types: Vec<String>) -> Value {
    types.sort();
    types.dedup();
    if types.len() == 1 {
        Value::String(types.remove(0))
    } else {
        Value::Array(types.into_iter().map(Value::String).collect())
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    mod reference {
        //! Schema inference exactly as it was before CORE-DATA-L8 (the oracle).
        use super::super::*;
        pub fn infer_schema_of_objects(objects: &[&Map<String, Value>]) -> Value {
            if objects.is_empty() {
                return json!({"type": "object", "properties": {}});
            }

            // Collect all field names across all records.
            let all_keys: HashSet<&String> = objects.iter().flat_map(|o| o.keys()).collect();

            let mut properties = Map::new();

            for key in all_keys {
                let values: Vec<&Value> = objects.iter().filter_map(|o| o.get(key)).collect();
                let records_with_key = values.len();

                let mut field_schema = values
                    .into_iter()
                    .map(infer_value_schema)
                    .reduce(merge_schemas)
                    .unwrap_or_else(|| json!({}));

                // Fields absent from some records are implicitly nullable.
                if records_with_key < objects.len() {
                    add_null_type(&mut field_schema);
                }

                properties.insert(key.clone(), field_schema);
            }

            json!({
                "type": "object",
                "properties": Value::Object(properties)
            })
        }

        fn infer_value_schema(v: &Value) -> Value {
            match v {
                Value::Null => json!({"type": "null"}),
                Value::Bool(_) => json!({"type": "boolean"}),
                Value::Number(n) => {
                    if n.is_i64() || n.is_u64() {
                        json!({"type": "integer"})
                    } else {
                        json!({"type": "number"})
                    }
                }
                Value::String(_) => json!({"type": "string"}),
                Value::Array(arr) => {
                    let items = arr
                        .iter()
                        .map(infer_value_schema)
                        .reduce(merge_schemas)
                        .unwrap_or_else(|| json!({}));
                    array_schema(items)
                }
                Value::Object(map) => {
                    let props: Map<String, Value> = map
                        .iter()
                        .map(|(k, v)| (k.clone(), infer_value_schema(v)))
                        .collect();
                    json!({"type": "object", "properties": Value::Object(props)})
                }
            }
        }

        /// The one shape of an array schema: `items` is present only when the element
        /// type is known. An empty array (or an array of unknowns) is `{"type":"array"}`,
        /// the same shape [`merge_schemas`] produces, so one empty array and several
        /// hash alike (R553).
        fn array_schema(items: Value) -> Value {
            if is_unknown_schema(&items) {
                json!({"type": "array"})
            } else {
                json!({"type": "array", "items": items})
            }
        }

        /// Merge two schemas into one that is valid for both.
        fn merge_schemas(a: Value, b: Value) -> Value {
            let mut types = collect_types(&a)
                .union(&collect_types(&b))
                .cloned()
                .collect::<Vec<_>>();

            // Numeric widening: integer + number → number.
            if types.contains(&"integer".to_string()) && types.contains(&"number".to_string()) {
                types.retain(|t| t != "integer");
            }
            types.sort();
            types.dedup();

            // Build the merged schema, preserving *both* `properties` (when the union
            // includes `object`) and `items` (when it includes `array`). The previous
            // implementation returned early on `object` and dropped any array `items`,
            // so a field that was an array in some records and an object in others
            // lost its element shape (#78/#35).
            // Two untyped fragments carry no information — return the unknown schema
            // `{}` rather than a malformed `{"type": []}` (#78/#35).
            if types.is_empty() {
                return json!({});
            }

            let has_object = types.iter().any(|t| t == "object");
            let has_array = types.iter().any(|t| t == "array");
            // Which sides are objects: a side that is `null` / `string` is not an
            // object *missing* keys, so it must not make the other side's properties
            // nullable (R552).
            let a_obj = collect_types(&a).contains("object");
            let b_obj = collect_types(&b).contains("object");

            let mut result = Map::new();
            result.insert("type".to_string(), make_type_value(types));

            if has_object {
                let props = match (a_obj, b_obj) {
                    (true, true) => {
                        merge_properties(extract_properties(&a), extract_properties(&b))
                    }
                    (true, false) => extract_properties(&a),
                    (false, true) => extract_properties(&b),
                    (false, false) => Map::new(),
                };
                result.insert("properties".to_string(), Value::Object(props));
            }

            if has_array {
                // Merge the element schemas from whichever side(s) carried `items`.
                // Omit `items` entirely when the element type is genuinely unknown
                // (e.g. only empty arrays were seen) rather than emitting `items: {}`.
                let items = match (a.get("items").cloned(), b.get("items").cloned()) {
                    (Some(x), Some(y)) => Some(merge_schemas(x, y)),
                    (Some(x), None) | (None, Some(x)) => Some(x),
                    (None, None) => None,
                };
                if let Some(items) = items
                    && !is_unknown_schema(&items)
                {
                    result.insert("items".to_string(), items);
                }
            }

            Value::Object(result)
        }

        /// A schema carrying no information — `{}` or `null`. Used to decide whether
        /// an array's `items` is worth emitting.
        fn is_unknown_schema(schema: &Value) -> bool {
            match schema {
                Value::Object(m) => m.is_empty(),
                Value::Null => true,
                _ => false,
            }
        }

        fn merge_properties(a: Map<String, Value>, b: Map<String, Value>) -> Map<String, Value> {
            let keys_a: HashSet<String> = a.keys().cloned().collect();
            let keys_b: HashSet<String> = b.keys().cloned().collect();
            let mut result = Map::new();

            // Keys in both: merge.
            for key in keys_a.intersection(&keys_b) {
                result.insert(key.clone(), merge_schemas(a[key].clone(), b[key].clone()));
            }
            // Keys only in A: field can be absent → nullable.
            for key in keys_a.difference(&keys_b) {
                let mut s = a[key].clone();
                add_null_type(&mut s);
                result.insert(key.clone(), s);
            }
            // Keys only in B: field can be absent → nullable.
            for key in keys_b.difference(&keys_a) {
                let mut s = b[key].clone();
                add_null_type(&mut s);
                result.insert(key.clone(), s);
            }

            result
        }

        fn collect_types(schema: &Value) -> HashSet<String> {
            match schema.get("type") {
                Some(Value::String(t)) => std::iter::once(t.clone()).collect(),
                Some(Value::Array(arr)) => arr
                    .iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect(),
                _ => HashSet::new(),
            }
        }

        fn extract_properties(schema: &Value) -> Map<String, Value> {
            schema
                .get("properties")
                .and_then(|p| p.as_object())
                .cloned()
                .unwrap_or_default()
        }

        /// Add `"null"` to the type of `schema` if not already present.
        fn add_null_type(schema: &mut Value) {
            let mut types = collect_types(schema);
            if types.contains("null") {
                return;
            }
            types.insert("null".to_string());
            let new_type = make_type_value(types.into_iter().collect());
            match schema {
                // Insert (not just overwrite) so a type-less `{}` fragment is still
                // marked nullable instead of silently dropping the null.
                Value::Object(map) => {
                    map.insert("type".to_string(), new_type);
                }
                // A non-object fragment (e.g. a bare `null`) becomes a minimal
                // nullable object schema.
                _ => *schema = json!({ "type": new_type }),
            }
        }

        fn make_type_value(mut types: Vec<String>) -> Value {
            types.sort();
            types.dedup();
            if types.len() == 1 {
                Value::String(types.remove(0))
            } else {
                Value::Array(types.into_iter().map(Value::String).collect())
            }
        }
    }

    /// Deterministic generator for the differential test.
    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) as usize
        }
    }

    fn random_value(g: &mut Lcg, depth: usize) -> Value {
        let kinds = if depth >= 3 { 6 } else { 8 };
        match g.next() % kinds {
            0 => Value::Null,
            1 => json!(g.next().is_multiple_of(2)),
            2 => json!((g.next() % 1000) as i64 - 500),
            3 => json!((g.next() % 1000) as f64 / 7.0),
            4 => json!(format!("s{}", g.next() % 50)),
            5 => json!(u64::MAX - (g.next() % 3) as u64),
            6 => Value::Array(
                (0..g.next() % 4)
                    .map(|_| random_value(g, depth + 1))
                    .collect(),
            ),
            _ => {
                let mut m = Map::new();
                for _ in 0..g.next() % 4 {
                    m.insert(format!("k{}", g.next() % 5), random_value(g, depth + 1));
                }
                Value::Object(m)
            }
        }
    }

    /// CORE-DATA-L8: schema inference feeds the catalog's schema hash, so its
    /// output must not move. The scalar-accumulator version equals the
    /// original implementation on generated pages of every shape (mixed
    /// scalars, nulls, nested objects and arrays, missing keys, non-objects).
    #[test]
    fn inference_equals_the_original_implementation() {
        let mut g = Lcg(0xC0FFEE);
        for round in 0..1500 {
            let n = g.next() % 12;
            let records: Vec<Value> = (0..n)
                .map(|_| match g.next() % 12 {
                    0 => random_value(&mut g, 2),
                    _ => {
                        let mut m = Map::new();
                        for _ in 0..1 + g.next() % 6 {
                            if !g.next().is_multiple_of(5) {
                                m.insert(format!("f{}", g.next() % 7), random_value(&mut g, 0));
                            }
                        }
                        Value::Object(m)
                    }
                })
                .collect();
            let objects: Vec<&Map<String, Value>> =
                records.iter().filter_map(Value::as_object).collect();
            assert_eq!(
                infer_schema(&records),
                reference::infer_schema_of_objects(&objects),
                "round {round}: {records:?}"
            );
        }
    }

    /// Hand-picked shapes the random corpus reaches only by luck.
    #[test]
    fn inference_equals_the_original_on_known_hard_shapes() {
        let pages = [
            vec![json!({"a": 1}), json!({"a": 2.5}), json!({"a": 3})],
            vec![
                json!({"a": 1}),
                json!({"a": "x"}),
                json!({"a": 2.5}),
                json!({"a": null}),
            ],
            vec![
                json!({"a": null}),
                json!({"a": {"b": 1}}),
                json!({"a": {"c": "x"}}),
            ],
            vec![
                json!({"a": {"b": 1}}),
                json!({"a": null}),
                json!({"a": "s"}),
            ],
            vec![
                json!({"a": [1, 2]}),
                json!({"a": []}),
                json!({"a": ["x"]}),
                json!({"a": 7}),
            ],
            vec![json!({"a": [[1], ["x", null]]}), json!({"a": [[]]})],
            vec![json!({"a": 1, "b": true}), json!({"b": false}), json!({})],
            vec![json!({"a": 18446744073709551615u64}), json!({"a": -1})],
            vec![
                json!({"a": {"x": {"y": [1, {"z": null}]}}}),
                json!({"a": {"x": {"y": [2.5]}}}),
            ],
            vec![json!(1), json!("x")],
            vec![],
        ];
        for page in &pages {
            let objects: Vec<&Map<String, Value>> =
                page.iter().filter_map(Value::as_object).collect();
            assert_eq!(
                infer_schema(page),
                reference::infer_schema_of_objects(&objects),
                "{page:?}"
            );
        }
    }

    #[test]
    fn add_null_type_marks_typeless_schema_nullable() {
        // A type-less `{}` fragment (an unknown field) must still be marked
        // nullable when absent from some records — previously the missing
        // `type` key meant the null was silently dropped.
        let mut s = json!({});
        add_null_type(&mut s);
        assert_eq!(s, json!({"type": "null"}));
    }

    #[test]
    fn add_null_type_adds_null_to_existing_type() {
        let mut s = json!({"type": "string"});
        add_null_type(&mut s);
        assert_eq!(s["type"], json!(["null", "string"]));
    }

    #[test]
    fn add_null_type_is_idempotent_when_already_nullable() {
        let mut s = json!({"type": ["null", "string"]});
        add_null_type(&mut s);
        assert_eq!(s["type"], json!(["null", "string"]));
    }

    #[test]
    fn test_infer_schema_basic_types() {
        let records = vec![json!({"id": 1, "name": "Alice", "score": 9.5, "active": true})];
        let schema = infer_schema(&records);
        let props = &schema["properties"];
        assert_eq!(props["id"]["type"], "integer");
        assert_eq!(props["name"]["type"], "string");
        assert_eq!(props["score"]["type"], "number");
        assert_eq!(props["active"]["type"], "boolean");
    }

    #[test]
    fn test_infer_schema_nullable_absent_field() {
        let records = vec![json!({"id": 1, "email": "a@example.com"}), json!({"id": 2})];
        let schema = infer_schema(&records);
        let props = &schema["properties"];
        assert_eq!(props["id"]["type"], "integer");
        // email is absent in second record → nullable
        let email_type = &props["email"]["type"];
        assert!(
            email_type == &json!(["null", "string"]) || email_type == &json!(["string", "null"]),
            "expected nullable string, got {email_type}"
        );
    }

    #[test]
    fn test_infer_schema_explicit_null_value() {
        let records = vec![json!({"tag": "foo"}), json!({"tag": null})];
        let schema = infer_schema(&records);
        let tag_type = &schema["properties"]["tag"]["type"];
        assert!(
            tag_type == &json!(["null", "string"]) || tag_type == &json!(["string", "null"]),
            "expected nullable string, got {tag_type}"
        );
    }

    #[test]
    fn test_infer_schema_integer_widens_to_number() {
        let records = vec![json!({"val": 42}), json!({"val": 3.15})];
        let schema = infer_schema(&records);
        assert_eq!(schema["properties"]["val"]["type"], "number");
    }

    #[test]
    fn test_infer_schema_array_field() {
        let records = vec![json!({"tags": ["rust", "api"]})];
        let schema = infer_schema(&records);
        assert_eq!(schema["properties"]["tags"]["type"], "array");
        assert_eq!(schema["properties"]["tags"]["items"]["type"], "string");
    }

    #[test]
    fn test_infer_schema_nested_object() {
        let records = vec![
            json!({"address": {"city": "NYC", "zip": "10001"}}),
            json!({"address": {"city": "LA"}}),
        ];
        let schema = infer_schema(&records);
        let addr = &schema["properties"]["address"];
        assert_eq!(addr["type"], "object");
        assert_eq!(addr["properties"]["city"]["type"], "string");
        // zip absent from second record → nullable
        let zip_type = &addr["properties"]["zip"]["type"];
        assert!(
            zip_type == &json!(["null", "string"]) || zip_type == &json!(["string", "null"]),
            "expected nullable string, got {zip_type}"
        );
    }

    #[test]
    fn test_infer_schema_empty_records() {
        let schema = infer_schema(&[]);
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["properties"], json!({}));
    }

    #[test]
    fn test_infer_schema_skips_non_objects() {
        // Top-level arrays and primitives are ignored.
        let records = vec![json!("string"), json!(42), json!({"id": 1})];
        let schema = infer_schema(&records);
        assert_eq!(schema["properties"]["id"]["type"], "integer");
    }

    #[test]
    fn test_add_null_type_idempotent() {
        let mut s = json!({"type": ["null", "string"]});
        add_null_type(&mut s);
        // Should not duplicate "null".
        assert_eq!(s["type"], json!(["null", "string"]));
    }

    #[test]
    fn test_merge_schemas_object_merges_properties() {
        let a = json!({"type": "object", "properties": {"x": {"type": "integer"}}});
        let b = json!({"type": "object", "properties": {"y": {"type": "string"}}});
        let merged = merge_schemas(a, b);
        assert_eq!(merged["type"], "object");
        // x is absent from b → nullable in merged
        let x_type = &merged["properties"]["x"]["type"];
        assert!(
            x_type == &json!(["integer", "null"]) || x_type == &json!(["null", "integer"]),
            "got {x_type}"
        );
        // y is absent from a → nullable in merged
        let y_type = &merged["properties"]["y"]["type"];
        assert!(
            y_type == &json!(["null", "string"]) || y_type == &json!(["string", "null"]),
            "got {y_type}"
        );
    }

    #[test]
    fn test_merge_schemas_array_items_merged() {
        let a = json!({"type": "array", "items": {"type": "integer"}});
        let b = json!({"type": "array", "items": {"type": "string"}});
        let merged = merge_schemas(a, b);
        assert_eq!(merged["type"], "array");
        let items_type = &merged["items"]["type"];
        assert!(
            items_type == &json!(["integer", "string"])
                || items_type == &json!(["string", "integer"]),
            "got {items_type}"
        );
    }

    #[test]
    fn test_merge_schemas_array_object_union_preserves_items_and_properties() {
        // Regression for #78/#35: a field that is an array in some records and
        // an object in others must keep *both* the array `items` and the
        // object `properties`, not silently drop the array shape.
        let arr = json!({"type": "array", "items": {"type": "integer"}});
        let obj = json!({"type": "object", "properties": {"k": {"type": "string"}}});
        let merged = merge_schemas(arr, obj);
        let types = &merged["type"];
        assert!(
            types == &json!(["array", "object"]) || types == &json!(["object", "array"]),
            "got {types}"
        );
        assert_eq!(merged["items"]["type"], "integer", "array items dropped");
        // R552: the array variant is not an object missing `k`, so `k` keeps
        // the type it has on the only object variant (it was nullable before).
        assert_eq!(merged["properties"]["k"]["type"], "string");
    }

    #[test]
    fn test_merge_schemas_unknown_array_items_omitted() {
        // Two empty arrays carry no element info → omit `items` rather than
        // emitting a meaningless `items: {}` (#78/#35).
        let a = json!({"type": "array", "items": {}});
        let b = json!({"type": "array", "items": {}});
        let merged = merge_schemas(a, b);
        assert_eq!(merged["type"], "array");
        assert!(merged.get("items").is_none(), "got {merged}");
    }

    /// A nullable object alternative does not make the object's properties
    /// nullable: `null` is not an object missing keys (R552).
    #[test]
    fn a_null_alternative_leaves_nested_properties_required() {
        let s = infer_schema(&[json!({"details": {"code": "x"}}), json!({"details": null})]);
        let details = &s["properties"]["details"];
        assert_eq!(details["type"], json!(["null", "object"]));
        assert_eq!(details["properties"]["code"]["type"], json!("string"));
    }

    #[test]
    fn two_objects_still_make_disjoint_keys_nullable() {
        let s = infer_schema(&[json!({"d": {"a": 1}}), json!({"d": {"b": 2}})]);
        let d = &s["properties"]["d"]["properties"];
        assert_eq!(d["a"]["type"], json!(["integer", "null"]));
        assert_eq!(d["b"]["type"], json!(["integer", "null"]));
    }

    #[test]
    fn a_string_or_object_union_keeps_the_object_properties_verbatim() {
        let s = infer_schema(&[json!({"v": "text"}), json!({"v": {"k": 1}})]);
        let v = &s["properties"]["v"];
        assert_eq!(v["type"], json!(["object", "string"]));
        assert_eq!(v["properties"]["k"]["type"], json!("integer"));
    }

    /// One empty array and several infer the same schema, with no `items`
    /// (R553).
    #[test]
    fn empty_arrays_have_one_inferred_shape() {
        let one = infer_schema(&[json!({"a": []})]);
        let two = infer_schema(&[json!({"a": []}), json!({"a": []})]);
        assert_eq!(one, two);
        assert_eq!(one["properties"]["a"], json!({"type": "array"}));
        // A known element type is still recorded.
        let known = infer_schema(&[json!({"a": [1]})]);
        assert_eq!(known["properties"]["a"]["items"]["type"], json!("integer"));
    }
}
