//! Every connector config field that looks like it names an external
//! resource — a path, a URL, a command — carries the `x-faucet-resource`
//! schema annotation (#881), or is listed with a reason in
//! `scripts/resource-annotation-allow.txt`. `faucet serve` checks annotated
//! fields against its reference policy generically, so an un-annotated field
//! would be open to a caller-supplied config. Runs over every connector this
//! build compiles in (all of them in the CI `--all-features` jobs).

use faucet_cli::registry::{sink_kinds, sink_schema, source_kinds, source_schema};
use faucet_conformance::schema_quality::{
    alternatives, annotation, is_string_like, looks_like_resource,
};
use faucet_core::resolve::{FORMAT_ANNOTATION, RESOURCE_ANNOTATION};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// A field is settled when it carries `x-faucet-resource`, or an
/// `x-faucet-format` saying its text is not a path or URL the host could be
/// made to read (a JSONPath, an object key, a name).
fn is_annotated(root: &Value, node: &Value) -> bool {
    annotation(root, node, RESOURCE_ANNOTATION).is_some()
        || annotation(root, node, FORMAT_ANNOTATION)
            .and_then(Value::as_str)
            .is_some_and(|f| !matches!(f, "path" | "uri"))
}

/// `(dotted path, annotated)` for every resource-looking string field.
fn resource_like_fields(
    root: &Value,
    node: &Value,
    prefix: &str,
    out: &mut BTreeMap<String, bool>,
    depth: usize,
) {
    if depth > 12 {
        return;
    }
    for a in alternatives(root, node) {
        if let Some(Value::Object(props)) = a.get("properties") {
            for (k, v) in props {
                let p = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                if looks_like_resource(k) && is_string_like(root, v) {
                    let annotated = is_annotated(root, v);
                    let e = out.entry(p.clone()).or_insert(annotated);
                    *e |= annotated;
                }
                resource_like_fields(root, v, &p, out, depth + 1);
            }
        }
        if let Some(items) = a.get("items").filter(|i| i.is_object()) {
            resource_like_fields(root, items, &format!("{prefix}[]"), out, depth + 1);
        }
    }
}

fn allow_list() -> BTreeSet<(String, String)> {
    let text = include_str!("../../scripts/resource-annotation-allow.txt");
    let mut out = BTreeSet::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (entry, reason) = line
            .split_once('#')
            .unwrap_or_else(|| panic!("line {}: an entry needs a `# reason`", i + 1));
        assert!(
            !reason.trim().is_empty(),
            "line {}: an entry needs a reason",
            i + 1
        );
        let mut parts = entry.split_whitespace();
        let (Some(connector), Some(field), None) = (parts.next(), parts.next(), parts.next())
        else {
            panic!("line {}: expected `<side>:<kind> <field>`", i + 1);
        };
        out.insert((connector.to_string(), field.to_string()));
    }
    out
}

fn connectors() -> Vec<(String, Value)> {
    let mut out = Vec::new();
    for kind in source_kinds() {
        out.push((format!("source:{kind}"), source_schema(kind).unwrap()));
    }
    for kind in sink_kinds() {
        out.push((format!("sink:{kind}"), sink_schema(kind).unwrap()));
    }
    out
}

#[test]
fn every_resource_field_is_annotated_or_allow_listed() {
    let allowed = allow_list();
    let mut missing = Vec::new();
    let mut used = BTreeSet::new();
    let mut compiled = BTreeSet::new();
    for (connector, schema) in connectors() {
        compiled.insert(connector.clone());
        let mut fields = BTreeMap::new();
        resource_like_fields(&schema, &schema, "", &mut fields, 0);
        for (field, annotated) in fields {
            let key = (connector.clone(), field.clone());
            if allowed.contains(&key) {
                used.insert(key);
            } else if !annotated {
                missing.push(format!("{connector} {field}"));
            }
        }
    }
    assert!(
        missing.is_empty(),
        "connector config fields that look like a path, URL or command but carry no \
         `x-faucet-resource` annotation (add `#[schemars(extend(\"x-faucet-resource\" = \
         \"path\"|\"url\"|\"command\"))]`, or list them with a reason in \
         scripts/resource-annotation-allow.txt):\n  {}",
        missing.join("\n  ")
    );
    let stale: Vec<String> = allowed
        .iter()
        .filter(|k| compiled.contains(&k.0) && !used.contains(*k))
        .map(|(c, f)| format!("{c} {f}"))
        .collect();
    assert!(
        stale.is_empty(),
        "scripts/resource-annotation-allow.txt lists fields that no longer exist or no \
         longer look like a resource:\n  {}",
        stale.join("\n  ")
    );
}

#[test]
fn a_format_hint_settles_a_field_only_when_it_is_not_a_path_or_url() {
    let root = serde_json::json!({});
    let field = |key: &str, value: &str| serde_json::json!({ "type": "string", key: value });
    assert!(is_annotated(&root, &field(RESOURCE_ANNOTATION, "path")));
    assert!(is_annotated(&root, &field(FORMAT_ANNOTATION, "jsonpath")));
    assert!(is_annotated(&root, &field(FORMAT_ANNOTATION, "object-key")));
    assert!(!is_annotated(&root, &field(FORMAT_ANNOTATION, "path")));
    assert!(!is_annotated(&root, &field(FORMAT_ANNOTATION, "uri")));
    assert!(!is_annotated(
        &root,
        &serde_json::json!({ "type": "string" })
    ));
}

#[test]
fn the_heuristic_recognises_resource_names() {
    for name in [
        "path",
        "ca_path",
        "token_url",
        "connection_uri",
        "tls_cert",
        "executable",
        "host",
        "storage_host",
        "emulator_host",
        "brokers",
        "servers",
    ] {
        assert!(looks_like_resource(name), "{name}");
    }
    for name in [
        "batch_size",
        "pathological",
        "urlish",
        "file_format",
        "hostname_case",
    ] {
        assert!(!looks_like_resource(name), "{name}");
    }
}
