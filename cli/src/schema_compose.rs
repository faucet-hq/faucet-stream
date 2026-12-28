//! Compose the top-level JSON Schema for a whole `faucet.yaml` config (#213).
//!
//! `faucet schema source <name>` already emits per-connector schemas, but there
//! was no single schema for the *entire* config document. This module builds
//! one by taking the derived [`PipelineConfig`](crate::config::PipelineConfig)
//! schema (which covers `version` / `name` / `pipeline` / `matrix` /
//! `execution` / `auth` / `vars` / `params` / `schedule` / `lineage` / `quality` / `dlq` /
//! … — every block whose type derives `JsonSchema`) and layering per-connector
//! discrimination on top: the `source` / `sink` positions become a `oneOf` over
//! the compiled-in connector kinds, each branch pinning `type: <kind>` and
//! embedding that connector's own config schema.
//!
//! Editors (the VS Code YAML extension, JetBrains) consume the emitted schema
//! for autocomplete, inline docs, and as-you-type validation via a
//! `# yaml-language-server: $schema=…` header.
//!
//! **Interpolation tolerance.** faucet configs pervasively use `${env:…}` /
//! `${vars:…}` / `${now.*}` placeholders — a string standing in for a typed
//! value. So every embedded connector-config subtree is *relaxed*: `required`
//! is dropped, `additionalProperties` is opened, and every declared scalar type
//! also accepts a `string`. This keeps property/description autocomplete while
//! never rejecting a valid-but-interpolated config. The strict top-level grammar
//! (unknown-key rejection, `version`, block shapes) is preserved.

use crate::registry::{sink_kinds, sink_schema, source_kinds, source_schema};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

/// Build the composed top-level config schema.
pub fn config_schema() -> Value {
    config_schema_for(&source_kinds(), &sink_kinds())
}

fn config_schema_for(sources: &[&str], sinks: &[&str]) -> Value {
    let mut root = serde_json::to_value(faucet_core::schema_for!(crate::config::PipelineConfig))
        .unwrap_or_else(|_| json!({"type": "object"}));

    let root_obj = match root.as_object_mut() {
        Some(o) => o,
        None => return root,
    };
    root_obj.insert(
        "title".into(),
        json!("faucet pipeline configuration (faucet.yaml / faucet.json)"),
    );

    // Accumulate namespaced connector-config `$defs` here, then merge once.
    let mut extra_defs: Map<String, Value> = Map::new();
    let spec_props = connector_spec_properties(root_obj);
    let source_union = connector_union(
        "source",
        sources,
        source_schema,
        true,
        &spec_props,
        &mut extra_defs,
    );
    let sink_union = connector_union(
        "sink",
        sinks,
        sink_schema,
        false,
        &spec_props,
        &mut extra_defs,
    );

    let defs_key = if root_obj.contains_key("definitions") && !root_obj.contains_key("$defs") {
        "definitions"
    } else {
        "$defs"
    };
    let defs = root_obj
        .entry(defs_key.to_string())
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .expect("$defs is an object");
    for (k, v) in extra_defs {
        defs.insert(k, v);
    }
    defs.insert("SourceConnector".into(), source_union);
    defs.insert("SinkConnector".into(), sink_union);

    // Point the source/sink positions of PipelineSpec at the discriminated
    // unions. When the derived schema uses a different `$defs` key we mirror it.
    let ref_prefix = format!("#/{defs_key}/");
    if let Some(pipeline_spec) = defs.get_mut("PipelineSpec").and_then(Value::as_object_mut)
        && let Some(props) = pipeline_spec
            .get_mut("properties")
            .and_then(Value::as_object_mut)
    {
        retarget_property(
            props,
            "source",
            &format!("{ref_prefix}SourceConnector"),
            false,
        );
        retarget_property(props, "sink", &format!("{ref_prefix}SinkConnector"), false);
        retarget_property(
            props,
            "sources",
            &format!("{ref_prefix}SourceConnector"),
            true,
        );
        retarget_property(props, "sinks", &format!("{ref_prefix}SinkConnector"), true);
    }

    add_editor_grammar(&mut root, defs_key, &spec_props);
    root
}

fn add_editor_grammar(root: &mut Value, defs_key: &str, spec_props: &Map<String, Value>) {
    let mut defs = root[defs_key].take();
    let defs = defs.as_object_mut().expect("config definitions");
    let ref_prefix = format!("#/{defs_key}/");
    let mut properties = root["properties"].take();
    let properties = properties.as_object_mut().expect("config properties");
    let version = properties.get_mut("version").expect("config version");
    version["const"] = version["default"].clone();

    let mut literal_definitions = BTreeSet::new();
    for key in ["params", "requires_faucet", "kind"] {
        if let Some(schema) = properties.get(key) {
            literal_refs(schema, &ref_prefix, defs, &mut literal_definitions);
        }
    }

    let mut partials = Map::new();
    for (role, def) in [("source", "SourceConnector"), ("sink", "SinkConnector")] {
        let mut fields = spec_props.clone();
        if role == "sink" {
            fields.remove("transforms");
            fields.remove("inherit_transforms");
        }
        let inherited = json!({
            "type": "object",
            "properties": fields,
            "additionalProperties": false
        });
        let mut inherited = partial_overlay(inherited, defs, &ref_prefix, &mut partials);
        inherited["properties"]["config"] = json!(true);
        partials.insert(
            format!("Partial_{def}"),
            json!({"anyOf": [
                {"$ref": format!("{ref_prefix}{def}")},
                inherited
            ]}),
        );
    }
    let partial_properties: Map<String, Value> = properties
        .iter()
        .map(|(key, schema)| {
            (
                key.clone(),
                partial_overlay(schema.clone(), defs, &ref_prefix, &mut partials),
            )
        })
        .collect();
    defs.append(&mut partials);
    let mut partial_properties = partial_properties;
    let token_ref = format!("{ref_prefix}WholeParameter");
    for props in [&mut *properties, &mut partial_properties] {
        for (key, schema) in props.iter_mut() {
            if !matches!(key.as_str(), "params" | "requires_faucet" | "kind") {
                allow_parameter(schema, &token_ref, true);
            }
        }
    }
    for (name, schema) in defs.iter_mut() {
        let declaration = name.strip_prefix("Partial_").unwrap_or(name);
        if !literal_definitions.contains(declaration)
            && !name.starts_with("source_")
            && !name.starts_with("sink_")
        {
            allow_parameter(schema, &token_ref, false);
        }
    }
    defs.insert(
        "WholeParameter".into(),
        json!({
            "type": "string",
            "pattern": r"^\$\{param\.[A-Za-z_][A-Za-z0-9_]*\}(?![\s\S])"
        }),
    );
    defs.insert(
        "CompositionOverlay".into(),
        json!({
            "type": "object",
            "properties": partial_properties,
            "additionalProperties": false
        }),
    );

    let extends = json!({
        "description": "Path to a base config, or a list of base paths in merge order.",
        "anyOf": [
            {"type": "string"},
            {"type": "array", "items": {"type": "string"}}
        ]
    });
    let profiles = json!({
        "description": "Named config overlays, applied after inheritance.",
        "type": "object",
        "additionalProperties": {"$ref": format!("{ref_prefix}CompositionOverlay")}
    });
    let mut editor_properties = properties.clone();
    editor_properties.extend([("extends".into(), extends), ("profiles".into(), profiles)]);
    let overlay = &defs["CompositionOverlay"]["properties"];
    for (key, schema) in overlay.as_object().expect("overlay properties") {
        editor_properties.insert(key.clone(), schema.clone());
    }

    let required = root["required"].take();
    root.as_object_mut()
        .expect("editor config schema")
        .remove("required");
    root["properties"] = Value::Object(editor_properties);
    root["if"] = json!({
        "required": ["extends"],
        "properties": {"extends": {"anyOf": [
            {"type": "string"},
            {"type": "array", "minItems": 1}
        ]}}
    });
    root["else"] = json!({
        "properties": std::mem::take(properties),
        "required": required
    });
    root[defs_key] = Value::Object(std::mem::take(defs));
}

fn partial_overlay(
    mut schema: Value,
    defs: &Map<String, Value>,
    ref_prefix: &str,
    partials: &mut Map<String, Value>,
) -> Value {
    let Some(node) = schema.as_object_mut() else {
        return schema;
    };
    if let Some(name) = node
        .get("$ref")
        .and_then(Value::as_str)
        .and_then(|r| r.strip_prefix(ref_prefix))
        && let Some(original) = defs.get(name)
    {
        let partial = format!("Partial_{name}");
        if !partials.contains_key(&partial) {
            partials.insert(partial.clone(), Value::Null);
            let overlay = partial_overlay(original.clone(), defs, ref_prefix, partials);
            partials.insert(partial.clone(), overlay);
        }
        node.insert("$ref".into(), json!(format!("{ref_prefix}{partial}")));
    }
    node.remove("required");
    if let Some(properties) = node.get_mut("properties").and_then(Value::as_object_mut) {
        for value in properties.values_mut() {
            *value = partial_overlay(value.take(), defs, ref_prefix, partials);
        }
    }
    if let Some(value) = node.get_mut("additionalProperties") {
        *value = partial_overlay(value.take(), defs, ref_prefix, partials);
    }
    if let Some(branches) = node.remove("oneOf") {
        node.insert("anyOf".into(), branches);
    }
    for keyword in ["anyOf", "allOf"] {
        if let Some(branches) = node.get_mut(keyword).and_then(Value::as_array_mut) {
            for branch in branches {
                *branch = partial_overlay(branch.take(), defs, ref_prefix, partials);
            }
        }
    }
    schema
}

fn literal_refs(
    schema: &Value,
    ref_prefix: &str,
    defs: &Map<String, Value>,
    seen: &mut BTreeSet<String>,
) {
    match schema {
        Value::Object(node) => {
            if let Some(name) = node
                .get("$ref")
                .and_then(Value::as_str)
                .and_then(|r| r.strip_prefix(ref_prefix))
                && seen.insert(name.into())
                && let Some(def) = defs.get(name)
            {
                literal_refs(def, ref_prefix, defs, seen);
            }
            for child in node.values() {
                literal_refs(child, ref_prefix, defs, seen);
            }
        }
        Value::Array(items) => {
            for child in items {
                literal_refs(child, ref_prefix, defs, seen);
            }
        }
        _ => {}
    }
}

fn allow_parameter(schema: &mut Value, token_ref: &str, at_value: bool) {
    let Some(node) = schema.as_object_mut() else {
        return;
    };
    if let Some(properties) = node.get_mut("properties").and_then(Value::as_object_mut) {
        for value in properties.values_mut() {
            allow_parameter(value, token_ref, true);
        }
    }
    for key in ["additionalProperties", "items"] {
        if let Some(value) = node.get_mut(key) {
            allow_parameter(value, token_ref, true);
        }
    }
    for key in ["oneOf", "anyOf", "allOf", "prefixItems"] {
        if let Some(branches) = node.get_mut(key).and_then(Value::as_array_mut) {
            for branch in &mut *branches {
                allow_parameter(branch, token_ref, key == "prefixItems");
            }
            if key == "oneOf"
                && let Some(discriminator) = union_discriminator(branches)
            {
                let dynamic: Vec<_> = branches
                    .iter()
                    .map(|branch| {
                        let mut branch = branch.clone();
                        branch["properties"][discriminator.as_str()] = json!({"$ref": token_ref});
                        branch
                    })
                    .collect();
                branches.push(json!({"anyOf": dynamic}));
            }
        }
    }
    if at_value
        && !node.get("const").is_some_and(Value::is_string)
        && ["type", "$ref", "oneOf", "anyOf", "allOf", "enum", "const"]
            .iter()
            .any(|key| node.contains_key(*key))
    {
        let mut wrapper = Map::new();
        for key in ["title", "description", "default", "examples", "deprecated"] {
            if let Some(annotation) = node.remove(key) {
                wrapper.insert(key.into(), annotation);
            }
        }
        wrapper.insert("anyOf".into(), json!([schema.take(), {"$ref": token_ref}]));
        *schema = Value::Object(wrapper);
    }
}

fn union_discriminator(branches: &[Value]) -> Option<String> {
    let properties = branches.first()?.get("properties")?.as_object()?;
    properties
        .keys()
        .find(|key| {
            let mut values = BTreeSet::new();
            branches.iter().all(|branch| {
                branch["required"].as_array().is_some_and(|fields| {
                    fields
                        .iter()
                        .any(|field| field.as_str() == Some(key.as_str()))
                }) && branch["properties"][*key]["const"]
                    .as_str()
                    .is_some_and(|tag| values.insert(tag))
            })
        })
        .cloned()
}

/// Replace a `PipelineSpec` property that references `ConnectorSpec` with one
/// that references the discriminated union. `map_valued` handles the
/// `sources` / `sinks` maps (`additionalProperties`), otherwise the singular
/// nullable `source` / `sink`.
fn retarget_property(
    props: &mut Map<String, Value>,
    key: &str,
    target_ref: &str,
    map_valued: bool,
) {
    let Some(old) = props.get(key) else {
        return;
    };
    let description = old.get("description").cloned();
    let mut new = if map_valued {
        json!({
            "type": ["object", "null"],
            "additionalProperties": { "$ref": target_ref },
        })
    } else {
        json!({ "anyOf": [ { "$ref": target_ref }, { "type": "null" } ] })
    };
    if let (Some(d), Some(node)) = (description, new.as_object_mut()) {
        node.insert("description".into(), d);
    }
    props.insert(key.to_string(), new);
}

/// The connector-level keys `ConnectorSpec` accepts besides `type` / `config`
/// (`transforms`, `status`, `tags`, `complete_for`, `attributes`, …), taken
/// from its derived schema so a new key reaches every connector variant.
fn connector_spec_properties(root: &Map<String, Value>) -> Map<String, Value> {
    let mut props = ["$defs", "definitions"]
        .iter()
        .find_map(|k| root.get(*k)?.get("ConnectorSpec")?.get("properties"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    props.remove("type");
    props.remove("config");
    props
}

/// Build a `oneOf` connector schema discriminated by `type`, embedding each
/// kind's (relaxed) config schema. `source_side` connectors additionally allow
/// `transforms` / `inherit_transforms` at the connector level.
fn connector_union(
    ns: &str,
    kinds: &[&str],
    schema_fn: fn(&str) -> crate::error::CliResult<Value>,
    source_side: bool,
    spec_props: &Map<String, Value>,
    extra_defs: &mut Map<String, Value>,
) -> Value {
    let mut variants = Vec::new();
    for &kind in kinds {
        // The connector's typed config schema powers editor autocomplete, but
        // it is *advisory*, not hard-rejecting: faucet threads the raw `config`
        // Value straight through to the connector's own `Deserialize`, and a
        // connector's serde shape can differ from its schemars projection (e.g.
        // an enum accepting both a bare string and a `{type: …}` object). So we
        // wrap it as `anyOf: [<typed>, true]` — editors still surface the typed
        // fields, but a config the connector accepts is never flagged invalid.
        let typed = match schema_fn(kind) {
            Ok(s) => embed_config(s, &format!("{ns}_{kind}"), extra_defs),
            Err(_) => json!(true),
        };
        let config = json!({ "anyOf": [typed, true] });
        let mut props = Map::new();
        props.insert("type".into(), json!({ "const": kind }));
        props.insert("config".into(), config);
        for (key, schema) in spec_props {
            if !source_side && matches!(key.as_str(), "transforms" | "inherit_transforms") {
                continue;
            }
            props.insert(key.clone(), schema.clone());
        }
        variants.push(json!({
            "type": "object",
            "title": kind,
            "properties": props,
            "required": ["type"],
            "additionalProperties": false,
        }));
    }
    if variants.is_empty() {
        Value::Bool(false)
    } else {
        json!({ "oneOf": variants })
    }
}

/// Take a connector's standalone config schema, lift its internal `$defs` into
/// the shared map under a namespace (rewriting refs so they don't collide),
/// strip the schema metadata, and relax it for interpolation tolerance.
fn embed_config(mut schema: Value, ns: &str, extra_defs: &mut Map<String, Value>) -> Value {
    // Pull out and namespace the connector's own definitions.
    if let Some(obj) = schema.as_object_mut() {
        for key in ["$defs", "definitions"] {
            if let Some(Value::Object(inner)) = obj.remove(key) {
                for (name, mut def) in inner {
                    let ns_name = format!("{ns}__{name}");
                    rewrite_refs(&mut def, ns);
                    relax_for_interpolation(&mut def);
                    extra_defs.insert(ns_name, def);
                }
            }
        }
        obj.remove("$schema");
        obj.remove("$id");
    }
    rewrite_refs(&mut schema, ns);
    relax_for_interpolation(&mut schema);
    schema
}

/// Rewrite every `#/$defs/X` / `#/definitions/X` ref to `#/$defs/{ns}__X` so a
/// connector's definitions can live alongside every other connector's in one
/// shared `$defs` map without name collisions.
fn rewrite_refs(value: &mut Value, ns: &str) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(r)) = map.get_mut("$ref") {
                for prefix in ["#/$defs/", "#/definitions/"] {
                    if let Some(name) = r.strip_prefix(prefix) {
                        *r = format!("#/$defs/{ns}__{name}");
                        break;
                    }
                }
            }
            for v in map.values_mut() {
                rewrite_refs(v, ns);
            }
        }
        Value::Array(arr) => {
            for v in arr {
                rewrite_refs(v, ns);
            }
        }
        _ => {}
    }
}

/// Relax a connector-config schema so interpolated configs still validate:
/// drop `required`, open `additionalProperties`, and let every declared scalar
/// type also be a `string` (a `${…}` placeholder). Recurses through
/// `properties`, `items`, `additionalProperties`, and `oneOf`/`anyOf`/`allOf`.
fn relax_for_interpolation(value: &mut Value) {
    let Value::Object(map) = value else {
        if let Value::Array(arr) = value {
            for v in arr {
                relax_for_interpolation(v);
            }
        }
        return;
    };

    map.remove("required");

    // A `$ref` node's target is relaxed where it is defined; don't touch it.
    if !map.contains_key("$ref") {
        // Allow a string wherever a typed scalar is expected.
        if let Some(t) = map.get_mut("type") {
            *t = allow_string(std::mem::take(t));
        }
        // Open objects so extra (interpolated / future) keys don't fail.
        if map
            .get("additionalProperties")
            .map(|v| v == &json!(false))
            .unwrap_or(false)
        {
            map.insert("additionalProperties".into(), json!(true));
        }
    }

    for (k, v) in map.iter_mut() {
        // `enum`/`const` values are data, not schemas — leave them intact.
        if k == "enum" || k == "const" {
            continue;
        }
        relax_for_interpolation(v);
    }
}

/// Broaden an interpolatable scalar `type` to also accept a `string` (a
/// `${…}` placeholder). Only `integer` / `number` / `boolean` are broadened:
/// an `${env:…}` substitution replaces a scalar, never an object/array, and
/// broadening an object/array type would let a bare-string `oneOf` unit variant
/// (e.g. `column_mapping: auto_map`) also match its object sibling — an
/// `oneOf` ambiguity that fails validation.
fn allow_string(t: Value) -> Value {
    match &t {
        Value::String(s) if matches!(s.as_str(), "integer" | "number" | "boolean") => {
            json!([s, "string"])
        }
        // Arrays like `["integer","null"]` → add "string" only when a numeric /
        // boolean type is present (never for object/array/string unions).
        Value::Array(arr)
            if arr
                .iter()
                .any(|v| matches!(v.as_str(), Some("integer" | "number" | "boolean")))
                && !arr.iter().any(|v| v == &json!("string")) =>
        {
            let mut arr = arr.clone();
            arr.push(json!("string"));
            Value::Array(arr)
        }
        _ => t,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_retargeted_property_keeps_its_description() {
        let mut props = Map::new();
        props.insert(
            "source".into(),
            json!({"description": "what is read", "$ref": "#/x"}),
        );
        props.insert(
            "sinks".into(),
            json!({"description": "named sinks", "type": "object"}),
        );
        props.insert("sink".into(), json!({"$ref": "#/x"}));
        retarget_property(&mut props, "source", "#/s", false);
        retarget_property(&mut props, "sinks", "#/k", true);
        retarget_property(&mut props, "sink", "#/k", false);
        retarget_property(&mut props, "absent", "#/k", false);
        assert_eq!(props["source"]["description"], "what is read");
        assert_eq!(props["source"]["anyOf"][0]["$ref"], "#/s");
        assert_eq!(props["sinks"]["description"], "named sinks");
        assert_eq!(props["sinks"]["additionalProperties"]["$ref"], "#/k");
        assert!(props["sink"].get("description").is_none());
        assert!(!props.contains_key("absent"));
    }

    #[test]
    fn unavailable_connector_unions_are_valid_and_keep_nullable_slots() {
        let source = ["example-source"];
        let sink = ["example-sink"];
        for (sources, sinks) in [
            (&[][..], &[][..]),
            (&source[..], &[][..]),
            (&[][..], &sink[..]),
            (&source[..], &sink[..]),
        ] {
            let schema = config_schema_for(sources, sinks);
            jsonschema::draft202012::meta::validate(&schema).unwrap();
            let validator = jsonschema::validator_for(&schema).unwrap();

            assert!(validator.is_valid(&json!({
                "version": 1,
                "pipeline": { "source": null, "sink": null, "sources": {}, "sinks": null }
            })));
            assert!(validator.is_valid(&json!({
                "version": 1,
                "pipeline": { "sources": null, "sinks": {} }
            })));

            for (single, named, def, kinds, kind) in [
                ("source", "sources", "SourceConnector", sources, source[0]),
                ("sink", "sinks", "SinkConnector", sinks, sink[0]),
            ] {
                assert_eq!(schema["$defs"][def] == false, kinds.is_empty());
                assert_eq!(
                    validator.is_valid(&json!({
                        "version": 1, "pipeline": { (single): { "type": kind } }
                    })),
                    !kinds.is_empty()
                );
                assert_eq!(
                    validator.is_valid(&json!({
                        "version": 1, "pipeline": { (named): { "example": { "type": kind } } }
                    })),
                    !kinds.is_empty()
                );
            }
        }
    }

    #[test]
    fn composed_schema_has_top_level_grammar() {
        let s = config_schema();
        assert_eq!(s["type"], "object");
        let props = &s["properties"];
        for key in [
            "version",
            "name",
            "pipeline",
            "matrix",
            "execution",
            "auth",
            "vars",
            "params",
        ] {
            assert!(
                props.get(key).is_some(),
                "missing top-level property `{key}`"
            );
        }
    }

    #[cfg(all(feature = "source-csv", feature = "sink-jsonl"))]
    #[test]
    fn source_and_sink_unions_discriminate_by_kind() {
        let s = config_schema();
        let defs = s.get("$defs").or_else(|| s.get("definitions")).unwrap();
        let source_union = &defs["SourceConnector"]["oneOf"];
        let has_csv = source_union
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["properties"]["type"]["const"] == json!("csv"));
        assert!(has_csv, "source union should have a csv branch");

        let sink_union = &defs["SinkConnector"]["oneOf"];
        let has_jsonl = sink_union
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["properties"]["type"]["const"] == json!("jsonl"));
        assert!(has_jsonl, "sink union should have a jsonl branch");
    }

    #[cfg(all(feature = "source-csv", feature = "sink-jsonl"))]
    #[test]
    fn connector_variants_accept_every_connector_spec_key() {
        let s = config_schema();
        let defs = s.get("$defs").or_else(|| s.get("definitions")).unwrap();
        let branch = |union: &str, kind: &str| {
            defs[union]["oneOf"]
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v["properties"]["type"]["const"] == json!(kind))
                .unwrap()["properties"]
                .clone()
        };
        let src = branch("SourceConnector", "csv");
        for key in ["complete_for", "status", "tags", "attributes", "transforms"] {
            assert!(src.get(key).is_some(), "source variant lacks `{key}`");
        }
        let sink = branch("SinkConnector", "jsonl");
        for key in ["status", "tags", "attributes"] {
            assert!(sink.get(key).is_some(), "sink variant lacks `{key}`");
        }
        assert!(sink.get("transforms").is_none());

        let doc = json!({
            "version": 1,
            "pipeline": {
                "source": { "type": "csv", "config": { "path": "a.csv" },
                            "tags": ["x"], "status": "available",
                            "complete_for": { "scope": { "id": 1 }, "on_missing": "delete" } },
                "sink": { "type": "jsonl", "config": { "path": "o.jsonl" }, "tags": ["y"] }
            }
        });
        let validator = jsonschema::validator_for(&s).unwrap();
        let errors: Vec<String> = validator.iter_errors(&doc).map(|e| e.to_string()).collect();
        assert!(errors.is_empty(), "{errors:?}");
    }

    #[test]
    fn allow_string_broadens_only_interpolatable_scalars() {
        assert_eq!(allow_string(json!("integer")), json!(["integer", "string"]));
        assert_eq!(allow_string(json!("number")), json!(["number", "string"]));
        assert_eq!(allow_string(json!("boolean")), json!(["boolean", "string"]));
        // Left alone: strings, objects, arrays, and null (broadening these
        // would create `oneOf` ambiguity).
        assert_eq!(allow_string(json!("string")), json!("string"));
        assert_eq!(allow_string(json!("object")), json!("object"));
        assert_eq!(allow_string(json!("array")), json!("array"));
        assert_eq!(
            allow_string(json!(["integer", "null"])),
            json!(["integer", "null", "string"])
        );
        // An object/string union (an enum unit variant + its object sibling)
        // must NOT gain another string.
        assert_eq!(
            allow_string(json!(["object", "null"])),
            json!(["object", "null"])
        );
    }

    #[test]
    fn relax_drops_required_and_opens_objects() {
        let mut v = json!({
            "type": "object",
            "required": ["a"],
            "additionalProperties": false,
            "properties": { "a": { "type": "integer" } }
        });
        relax_for_interpolation(&mut v);
        assert!(v.get("required").is_none());
        assert_eq!(v["additionalProperties"], json!(true));
        assert_eq!(v["properties"]["a"]["type"], json!(["integer", "string"]));
    }

    #[test]
    fn rewrite_refs_namespaces_defs() {
        let mut v = json!({ "$ref": "#/$defs/Auth" });
        rewrite_refs(&mut v, "source_rest");
        assert_eq!(v["$ref"], json!("#/$defs/source_rest__Auth"));
    }
}
