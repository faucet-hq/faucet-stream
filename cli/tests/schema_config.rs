//! Tests for the composed top-level config JSON Schema (`faucet schema config`,
//! #213).
//!
//! The current schema covers the compiled-in connectors. On slim builds,
//! shipped examples are checked against the committed full schema.

#[path = "support/schema_subset.rs"]
mod schema_subset;

use faucet_cli::schema_compose::config_schema;
use schema_subset::divergences;
use serde_json::{Value, json};
use std::path::Path;

/// Every shipped example config that is a full pipeline document must validate
/// against the composed schema. Compose-time-only fragments (`extends:` /
/// `!include` / `profiles:`) and non-config example files are skipped.
#[test]
fn shipped_examples_validate_against_composed_schema() {
    let schema = if cfg!(feature = "full") {
        config_schema()
    } else {
        committed_config_schema()
    };
    let validator = jsonschema::validator_for(&schema).expect("composed schema compiles");

    let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples");
    let mut checked = 0usize;
    for entry in std::fs::read_dir(&examples).expect("examples dir") {
        let path = entry.unwrap().path();
        let ext = path.extension().and_then(|s| s.to_str()).unwrap_or("");
        if !matches!(ext, "yaml" | "yml") {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        // Compose-time directives are stripped before `PipelineConfig` parsing;
        // the raw document would fail the strict (deny-unknown-fields) schema.
        if text.contains("!include") {
            continue;
        }
        let value: Value = match faucet_cli::yaml::from_str(&text) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let Some(obj) = value.as_object() else {
            continue;
        };
        // Only validate full pipeline documents.
        if !obj.contains_key("pipeline") {
            continue;
        }
        if obj.contains_key("extends") || obj.contains_key("profiles") {
            continue;
        }
        let errors: Vec<String> = validator
            .iter_errors(&value)
            .map(|e| e.to_string())
            .collect();
        assert!(
            errors.is_empty(),
            "example `{}` failed schema validation:\n{}",
            path.display(),
            errors.join("\n")
        );
        checked += 1;
    }
    assert!(checked > 0, "no example configs were validated");
}

/// The composed schema rejects an unknown top-level key (the top-level grammar
/// stays strict — `deny_unknown_fields`).
#[test]
fn rejects_unknown_top_level_key() {
    let schema = config_schema();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let bad = json!({
        "version": 1,
        "pipeline": {},
        "not_a_real_top_level_key": true,
    });
    assert!(
        !validator.is_valid(&bad),
        "unknown top-level key must be rejected"
    );
}

/// The composed schema rejects an unknown connector `type`.
#[test]
fn rejects_unknown_connector_kind() {
    let schema = config_schema();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let bad = json!({
        "version": 1,
        "pipeline": { "source": { "type": "not-a-connector", "config": {} } },
    });
    assert!(
        !validator.is_valid(&bad),
        "unknown connector kind must be rejected"
    );
}

#[test]
fn current_build_schema_is_valid_draft_2020_12() {
    jsonschema::draft202012::meta::validate(&config_schema()).unwrap();
}

#[test]
fn editor_checks_composition_before_inheritance() {
    let schema = config_schema();
    let validator = jsonschema::validator_for(&schema).unwrap();
    for valid in [
        json!({"extends": ["base.yaml"], "pipeline": {"source": {"config": {"path": "data.jsonl"}}}}),
        json!({"extends": "base.yaml", "pipeline": {"sources": {"input": {"config": {}}}}}),
        json!({"pipeline": {}, "profiles": {"dev": {"pipeline": {"sink": {"config": {}}}}}}),
        json!({"pipeline": {}, "profiles": {"dev": {"pipeline": {"state": {"config": {}}}}}}),
    ] {
        assert!(validator.is_valid(&valid), "{valid}");
    }
    for invalid in [
        json!({"name": "no-base"}),
        json!({"extends": [], "name": "no-base"}),
        json!({"extends": ["base.yaml", 4]}),
        json!({"extends": "base.yaml", "pipline": {}}),
        json!({"pipeline": {"source": {"config": {}}}}),
        json!({"pipeline": {}, "profiles": []}),
        json!({"pipeline": {}, "profiles": {"dev": false}}),
        json!({"pipeline": {}, "profiles": {"dev": {"pipline": {}}}}),
        json!({"pipeline": {}, "profiles": {"dev": {"pipeline": {"sink": {"confg": {}}}}}}),
        json!({"extends": "base.yaml", "pipeline": {"source": {"type": "unknown"}}}),
        json!({"extends": "base.yaml", "pipeline": {"transforms": [{"config": {}}]}}),
    ] {
        assert!(!validator.is_valid(&invalid), "{invalid}");
    }
}

#[cfg(all(feature = "source-file", feature = "sink-file"))]
#[test]
fn editor_accepts_the_shipped_composition_documents_after_include_expansion() {
    let schema = config_schema();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/compose");
    let base = std::fs::read_to_string(root.join("base.yaml")).unwrap();
    let base: Value = faucet_cli::yaml::from_str(&base).unwrap();
    assert!(validator.is_valid(&base));

    let app = std::fs::read_to_string(root.join("app.yaml")).unwrap();
    let mut app: faucet_cli::yaml::Value = faucet_cli::yaml::from_str(&app).unwrap();
    let faucet_cli::yaml::Value::Tagged(include) = &app["pipeline"]["transforms"] else {
        panic!("expected a YAML include");
    };
    let fragment = std::fs::read_to_string(root.join(include.value.as_str().unwrap())).unwrap();
    app["pipeline"]["transforms"] = faucet_cli::yaml::from_str(&fragment).unwrap();
    let app = serde_json::to_value(app).unwrap();
    assert!(validator.is_valid(&app), "{app}");
}

#[test]
fn editor_accepts_whole_parameters_at_typed_value_positions() {
    use faucet_cli::params::{BindMode, bind_document};
    let schema = config_schema();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let doc = json!({
        "version": "${param._version}",
        "params": {
            "_version": {"type": "int", "default": 1},
            "parallelism": {"type": "int", "default": 3},
            "enabled": {"type": "bool", "default": true},
            "on_error": {"type": "string", "default": "stop"},
            "dependencies": {"type": "list", "items": {"type": "string"}, "default": ["users"]}
        },
        "pipeline": {},
        "execution": {"max_concurrent": "${param.parallelism}", "on_error": "${param.on_error}"},
        "metadata_columns": {"enabled": "${param.enabled}"},
        "matrix": [{"depends_on": "${param.dependencies}"}]
    });
    assert!(validator.is_valid(&doc));
    let mut bound = doc.clone();
    bind_document(&mut bound, &Default::default(), BindMode::Strict).unwrap();
    assert!(validator.is_valid(&bound));
    let config = faucet_cli::config::PipelineConfig::from_value(bound.clone()).unwrap();
    assert_eq!(config.version, 1);
    assert_eq!(bound["metadata_columns"]["enabled"], true);
    assert_eq!(bound["execution"]["max_concurrent"], 3);
    assert_eq!(bound["execution"]["on_error"], "stop");
    assert_eq!(bound["matrix"][0]["depends_on"], json!(["users"]));

    for bad in [
        "3",
        "prefix ${param.parallelism}",
        "${param.parallelism} trailing",
        "${param.parallelism}
",
        "${param.0bad}",
        "${param.part.path}",
        "$${param.parallelism}",
    ] {
        let mut invalid = doc.clone();
        invalid["execution"]["max_concurrent"] = json!(bad);
        assert!(!validator.is_valid(&invalid), "{bad:?}");
    }
    let mut invalid = doc;
    invalid["params"]["parallelism"]["type"] = json!("${param.on_error}");
    assert!(!validator.is_valid(&invalid));
}

#[test]
fn editor_pins_the_literal_version_in_full_and_partial_documents() {
    let schema = config_schema();
    let validator = jsonschema::validator_for(&schema).unwrap();
    for mut doc in [
        json!({"version": 1, "pipeline": {}}),
        json!({"version": 1, "extends": "base.yaml"}),
        json!({"pipeline": {}, "profiles": {"dev": {"version": 1}}}),
    ] {
        assert!(validator.is_valid(&doc), "{doc}");
        let scope = if doc.get("profiles").is_some() {
            &mut doc["profiles"]["dev"]
        } else {
            &mut doc
        };
        scope["version"] = json!(2);
        assert!(!validator.is_valid(&doc), "{doc}");
    }
}

/// A minimal valid document validates.
#[cfg(all(feature = "source-csv", feature = "sink-jsonl"))]
#[test]
fn minimal_valid_document_passes() {
    let schema = config_schema();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let good = json!({
        "version": 1,
        "pipeline": { "source": { "type": "csv", "config": { "path": "in.csv" } }, "sink": { "type": "jsonl", "config": { "path": "out.jsonl" } } },
    });
    let errors: Vec<String> = validator
        .iter_errors(&good)
        .map(|e| e.to_string())
        .collect();
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

/// The committed `schemas/faucet.schema.json` (generated under `--all-features`)
/// covers the current build's composed schema. Guards against forgetting to
/// regenerate after a connector/config change: every node the current build
/// emits must be present in the committed file. Regenerate with:
/// `cargo run --all-features -- schema config > schemas/faucet.schema.json`.
///
/// A **subset** check (not exact equality) so a smaller feature set than
/// `--all-features` — which produces fewer connector `oneOf` branches / config
/// fields — still passes, while an added or changed schema node in the current
/// build (in the all-features CI job the two are identical) is caught.
#[test]
fn committed_schema_covers_current_build() {
    let current = config_schema();
    let committed = committed_config_schema();
    let stale = current_schema_divergences(&current, &committed, !cfg!(feature = "full"));
    if !stale.is_empty() {
        // Every stale node in one run, each printed whole: a bare JSON
        // pointer inside an order-insensitive `oneOf` names the *current*
        // build's index, so the node itself says which connector it is.
        for path in &stale {
            let node = node_at(&current, path).map_or_else(
                || "<node not found>".to_string(),
                |v| serde_json::to_string(v).expect("serialize"),
            );
            eprintln!("divergent node at {path}: {node}");
        }
        panic!(
            "schemas/faucet.schema.json is stale at {} node(s): {stale:?} — regenerate with \
             `cargo test -p faucet-cli --all-features --test schema_config -- --ignored regenerate`",
            stale.len()
        );
    }
}

/// Under the `full` build (every feature, which is what generates the
/// committed file) the other direction holds too: every node of the committed
/// schema must still be emitted, so a removed field, enum value or connector
/// cannot linger in `schemas/faucet.schema.json`.
#[cfg(feature = "full")]
#[test]
fn committed_schema_has_nothing_the_full_build_dropped() {
    let current = config_schema();
    let committed = committed_config_schema();
    let mut dropped = Vec::new();
    divergences(&committed, &current, String::new(), &mut dropped);
    assert!(
        dropped.is_empty(),
        "schemas/faucet.schema.json still carries {dropped:?}, which the full build no longer \
         emits — regenerate with \
         `cargo test -p faucet-cli --all-features --test schema_config -- --ignored regenerate`"
    );
}

fn committed_config_schema() -> Value {
    serde_json::from_str(include_str!("../../schemas/faucet.schema.json"))
        .expect("committed schema parses")
}

fn current_schema_divergences(current: &Value, committed: &Value, slim: bool) -> Vec<String> {
    let mut stale = Vec::new();
    divergences(current, committed, String::new(), &mut stale);
    if slim {
        stale.retain(|path| {
            let is_connector_union = matches!(
                path.as_str(),
                "/$defs/SourceConnector"
                    | "/$defs/SinkConnector"
                    | "/definitions/SourceConnector"
                    | "/definitions/SinkConnector"
            );
            !(is_connector_union
                && node_at(current, path) == Some(&Value::Bool(false))
                && node_at(committed, path)
                    .and_then(|union| union.get("oneOf"))
                    .and_then(Value::as_array)
                    .is_some_and(|variants| !variants.is_empty()))
        });
    }
    stale
}

#[test]
fn slim_comparison_only_excuses_unavailable_connector_definitions() {
    let committed = json!({
        "$defs": {
            "SourceConnector": { "oneOf": [{ "type": "object" }] },
            "SinkConnector": { "oneOf": [{ "type": "object" }] },
            "Other": { "type": "object" }
        },
        "properties": { "SourceConnector": { "type": "integer" } }
    });
    let mut current = committed.clone();
    current["$defs"]["SourceConnector"] = json!(false);
    current["$defs"]["SinkConnector"] = json!(false);
    assert!(current_schema_divergences(&current, &committed, true).is_empty());
    assert_eq!(
        current_schema_divergences(&current, &committed, false).len(),
        2
    );

    current["$defs"]["Other"] = json!(false);
    current["properties"]["SourceConnector"] = json!(false);
    let mut stale = current_schema_divergences(&current, &committed, true);
    stale.sort();
    assert_eq!(stale, ["/$defs/Other", "/properties/SourceConnector"]);

    let mut broken = committed.clone();
    broken["$defs"]["SourceConnector"] = json!({"oneOf": []});
    assert!(
        current_schema_divergences(&current, &broken, true)
            .iter()
            .any(|path| path == "/$defs/SourceConnector")
    );
}

fn node_at<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('/')
        .filter(|s| !s.is_empty())
        .try_fold(root, |v: &Value, seg| match v {
            Value::Object(m) => m.get(seg),
            Value::Array(a) => seg.parse::<usize>().ok().and_then(|i| a.get(i)),
            _ => None,
        })
}

/// Regenerate `schemas/faucet.schema.json` from **this test binary's** view of
/// the composed schema.
///
/// Ignored by default, so it never runs in CI. It exists because the binary's
/// `faucet schema config` output and the test binary's `config_schema()` can
/// differ: a test build unifies features across dev-dependencies, so a
/// hand-run `cargo run -- schema config` can emit a field the checked build
/// does not, and the committed file then fails the very test it is meant to
/// satisfy. Run with:
///
/// ```text
/// cargo test -p faucet-cli --all-features --test schema_config -- --ignored regenerate
/// ```
#[test]
#[ignore]
fn regenerate_committed_schema() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../schemas/faucet.schema.json");
    let mut text = serde_json::to_string_pretty(&config_schema()).expect("serialize");
    text.push('\n');
    std::fs::write(path, text).expect("write the committed schema");
}
