use super::*;
use serde_json::json;

fn findings(schema: &Value) -> Vec<Finding> {
    check("source:example", schema, &Options::default())
}

fn of(schema: &Value, check: Check) -> Vec<(String, String)> {
    findings(schema)
        .into_iter()
        .filter(|f| f.check == check)
        .map(|f| (f.pointer, f.message))
        .collect()
}

fn pointers(schema: &Value, check: Check) -> Vec<String> {
    of(schema, check).into_iter().map(|(p, _)| p).collect()
}

fn field(node: Value) -> Value {
    json!({ "type": "object", "properties": { "value": node } })
}

fn described(mut node: Value) -> Value {
    node["description"] = json!("What it is.");
    field(node)
}

#[test]
fn a_typed_documented_schema_has_no_findings() {
    let schema = json!({
        "type": "object",
        "properties": {
            "table": { "description": "Target table.", "type": "string" },
            "batch_size": { "description": "Rows per page.", "type": "integer" },
            "tags": {
                "description": "Labels.",
                "type": "array",
                "items": { "type": "string" }
            },
            "headers": {
                "description": "Extra headers.",
                "type": "object",
                "additionalProperties": { "type": "string" }
            },
            "mode": { "description": "Write mode.", "$ref": "#/$defs/Mode" },
            "nested": { "description": "Options.", "$ref": "#/$defs/Nested" }
        },
        "$defs": {
            "Mode": { "type": "string", "enum": ["append", "upsert"] },
            "Nested": {
                "type": "object",
                "properties": { "depth": { "description": "How deep.", "type": "integer" } }
            }
        }
    });
    assert_eq!(findings(&schema), Vec::new());
    assert_config_schema_quality("example", &schema);
    assert!(
        inspect("t", &schema, &Options::default())
            .waivers
            .is_empty()
    );
}

#[test]
fn untyped_shapes_are_refused() {
    for (node, why) in [
        (json!({}), "it has no type"),
        (json!(true), "it accepts any value"),
        (json!(7), "it is not a schema"),
        (json!({ "type": "object" }), "no declared fields"),
        (
            json!({ "type": "object", "additionalProperties": true }),
            "no declared fields",
        ),
        (
            json!({ "type": "object", "additionalProperties": {} }),
            "a map of untyped values",
        ),
        (json!({ "type": "array" }), "an array with no item type"),
        (
            json!({ "type": ["array", "null"], "items": {} }),
            "an array of untyped items",
        ),
        (
            json!({ "type": "array", "items": { "type": "object" } }),
            "an array of untyped items",
        ),
        (
            json!({ "type": "array", "prefixItems": [{ "type": "string" }, {}] }),
            "a tuple with an untyped item",
        ),
        (
            json!({ "anyOf": [{ "type": "string" }, {}] }),
            "one of its alternatives accepts any value",
        ),
        (json!({ "allOf": [{}, true] }), "it accepts any value"),
        (json!({ "$ref": "#/$defs/Missing" }), "does not resolve"),
        (json!({ "$ref": "#/$defs/Any" }), "it accepts any value"),
    ] {
        let mut schema = field(node.clone());
        schema["$defs"] = json!({ "Any": true });
        let hits = of(&schema, Check::Untyped);
        assert_eq!(hits.len(), 1, "{node}: {hits:?}");
        assert_eq!(hits[0].0, "/properties/value", "{node}");
        assert!(hits[0].1.contains(why), "{node}: {}", hits[0].1);
    }
}

#[test]
fn typed_shapes_pass() {
    for node in [
        json!(false),
        json!({ "type": "string" }),
        json!({ "const": "x" }),
        json!({ "enum": [1, 2] }),
        json!({ "type": "object", "properties": {} }),
        json!({ "properties": { "a": { "description": "A.", "type": "string" } } }),
        json!({ "type": "object", "additionalProperties": false }),
        json!({ "type": "object", "additionalProperties": { "type": "integer" } }),
        json!({ "type": "array", "items": { "type": "string" } }),
        json!({ "items": { "type": "string" } }),
        json!({ "type": "array", "prefixItems": [{ "type": "string" }] }),
        json!({ "anyOf": [{ "type": "string" }, { "type": "null" }] }),
        json!({ "allOf": [{ "type": "string" }, {}] }),
        json!({ "$ref": "#/$defs/Tree" }),
    ] {
        let mut schema = field(node.clone());
        schema["$defs"] = json!({
            "Tree": { "anyOf": [
                { "type": "string" },
                { "type": "array", "items": { "$ref": "#/$defs/Tree" } }
            ] }
        });
        assert_eq!(of(&schema, Check::Untyped), Vec::new(), "{node}");
    }
}

#[test]
fn a_reference_chain_past_the_hop_limit_reads_as_typed() {
    let mut defs = serde_json::Map::new();
    for i in 0..(MAX_REF_HOPS + 2) {
        defs.insert(
            format!("D{i}"),
            json!({ "$ref": format!("#/$defs/D{}", i + 1) }),
        );
    }
    let mut schema = field(json!({ "$ref": "#/$defs/D0" }));
    schema["$defs"] = Value::Object(defs);
    assert_eq!(of(&schema, Check::Untyped), Vec::new());
}

#[test]
fn the_root_schema_itself_must_be_typed() {
    let hits = of(&json!({ "type": "object" }), Check::Untyped);
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0, "");
    assert!(hits[0].1.starts_with("the schema is untyped"), "{hits:?}");
    let f = &findings(&json!({ "type": "object" }))[0];
    assert_eq!((f.owner.as_str(), f.path.as_str()), ("source:example", "-"));
}

#[test]
fn an_opaque_reason_satisfies_the_untyped_check_and_is_recorded() {
    for node in [
        json!({ "x-faucet-opaque": "arbitrary HTTP JSON body" }),
        json!({ "$ref": "#/$defs/Body" }),
        json!({ "type": "array", "items": { "x-faucet-opaque": "arbitrary HTTP JSON body" } }),
        json!({
            "type": "object",
            "additionalProperties": { "$ref": "#/$defs/Body" }
        }),
    ] {
        let mut schema = field(node.clone());
        schema["$defs"] = json!({ "Body": { "x-faucet-opaque": "arbitrary HTTP JSON body" } });
        assert_eq!(of(&schema, Check::Untyped), Vec::new(), "{node}");
        let report = inspect("source:example", &schema, &Options::default());
        assert!(
            report
                .waivers
                .iter()
                .all(|w| w.kind == WaiverKind::Opaque && w.reason == "arbitrary HTTP JSON body"),
            "{node}"
        );
        assert!(!report.waivers.is_empty(), "{node}");
    }
    let report = inspect(
        "source:example",
        &field(json!({ "x-faucet-opaque": " why " })),
        &Options::default(),
    );
    let w = &report.waivers[0];
    assert_eq!(w.pointer, "/properties/value");
    assert_eq!(
        (w.owner.as_str(), w.path.as_str()),
        ("source:example", "value")
    );
    assert_eq!(w.reason, "why");
    assert_eq!(w.kind.as_str(), "opaque");
}

#[test]
fn an_opaque_annotation_needs_a_reason_and_an_untyped_field() {
    for reason in [json!(""), json!("  "), json!(true)] {
        let hits = of(&field(json!({ "x-faucet-opaque": reason })), Check::Untyped);
        assert_eq!(hits.len(), 1, "{hits:?}");
        assert!(hits[0].1.contains("non-empty reason"), "{hits:?}");
    }
    let hits = of(
        &field(json!({ "type": "string", "x-faucet-opaque": "no" })),
        Check::Untyped,
    );
    assert_eq!(hits.len(), 1);
    assert!(hits[0].1.contains("typed but carries"), "{hits:?}");
    let deep = json!({ "type": "array", "items": { "type": "array", "items": {
        "type": "array", "items": { "type": "array", "items": { "type": "array", "items": {
        "type": "array", "items": { "type": "array", "items": { "type": "array", "items": {
        "type": "array", "items": { "type": "array", "items": {
            "x-faucet-opaque": "too deep to count"
        } } } } } } } } } } });
    assert_eq!(
        pointers(&field(deep), Check::Untyped),
        ["/properties/value"]
    );
}

#[test]
fn every_property_needs_its_own_description() {
    let schema = json!({
        "type": "object",
        "properties": {
            "a": { "type": "string" },
            "b": { "type": "string", "description": "  " },
            "c": { "$ref": "#/$defs/Inner" },
            "d": { "description": "Fine.", "type": "string" }
        },
        "$defs": {
            "Inner": {
                "description": "A described type does not describe the field.",
                "type": "object",
                "properties": { "x~y/z": { "type": "integer" } }
            }
        }
    });
    assert_eq!(
        pointers(&schema, Check::Description),
        [
            "/properties/a",
            "/properties/b",
            "/properties/c",
            "/$defs/Inner/properties/x~0y~1z"
        ]
    );
    let inner = findings(&schema)
        .into_iter()
        .find(|f| f.pointer.starts_with("/$defs"))
        .unwrap();
    assert_eq!(
        (inner.owner.as_str(), inner.path.as_str()),
        ("def:Inner", "x~y/z")
    );
    assert_eq!(
        inner.to_string(),
        "source:example /$defs/Inner/properties/x~0y~1z: description: the property has no \
         description (add a doc comment to the field)"
    );
}

#[test]
fn tag_content_and_variant_keys_are_described_by_their_variant() {
    let adjacent = json!({
        "oneOf": [
            {
                "description": "No authentication.",
                "type": "object",
                "properties": { "type": { "type": "string", "const": "none" } }
            },
            {
                "description": "A bearer token.",
                "type": "object",
                "properties": {
                    "type": { "type": "string", "const": "bearer" },
                    "config": {
                        "type": "object",
                        "properties": { "token": { "type": "string" } }
                    }
                }
            },
            { "$ref": "#/$defs/Elsewhere" }
        ],
        "$defs": { "Elsewhere": { "type": "object", "properties": {} } },
        "x-faucet-union": "untagged:fixture"
    });
    let hits = findings(&adjacent)
        .into_iter()
        .filter(|f| f.check == Check::Description)
        .collect::<Vec<_>>();
    assert_eq!(hits.len(), 1, "{hits:?}");
    assert_eq!(
        hits[0].pointer,
        "/oneOf/1/properties/config/properties/token"
    );
    assert_eq!(hits[0].path, "<bearer>.config.token");
    let external = json!({
        "oneOf": [
            {
                "description": "One JSON column.",
                "type": "object",
                "properties": { "jsonb": { "type": "object", "properties": {} } },
                "additionalProperties": false
            },
            { "description": "One column per field.", "type": "string", "const": "auto_map" }
        ],
        "x-faucet-union": "external"
    });
    assert_eq!(findings(&external), Vec::new());
}

#[test]
fn an_undescribed_variant_is_reported_once_at_the_variant() {
    let schema = json!({
        "oneOf": [
            {
                "type": "object",
                "properties": {
                    "type": { "const": "basic" },
                    "config": { "type": "object", "properties": {} }
                }
            },
            {
                "description": "Described.",
                "type": "object",
                "properties": { "type": { "const": "none" } }
            }
        ]
    });
    let hits = of(&schema, Check::Description);
    assert_eq!(hits.len(), 1, "{hits:?}");
    assert_eq!(hits[0].0, "/oneOf/0");
    assert!(hits[0].1.contains("variant has no description"));
}

#[test]
fn fields_that_only_resemble_a_variant_shape_still_need_a_description() {
    let internally_tagged = json!({
        "oneOf": [
            {
                "description": "A.",
                "type": "object",
                "properties": { "type": { "const": "a" }, "path": { "type": "string" } }
            },
            {
                "description": "B.",
                "type": "object",
                "properties": {
                    "type": { "const": "b" },
                    "size": { "type": "integer", "description": "Size." }
                }
            }
        ]
    });
    assert_eq!(
        pointers(&internally_tagged, Check::Description),
        ["/oneOf/0/properties/path"]
    );
    let open_single_key = json!({
        "anyOf": [
            {
                "description": "A struct in an option.",
                "type": "object",
                "properties": { "only": { "type": "string" } }
            },
            { "type": "null" }
        ]
    });
    assert_eq!(
        pointers(&open_single_key, Check::Description),
        ["/anyOf/0/properties/only"]
    );
    let three_fields = json!({
        "oneOf": [{
            "description": "Three fields.",
            "type": "object",
            "properties": {
                "type": { "const": "a" },
                "x": { "type": "string" },
                "y": { "type": "string", "description": "Y." }
            }
        }]
    });
    assert_eq!(
        pointers(&three_fields, Check::Description),
        ["/oneOf/0/properties/x"]
    );
    let all_of = json!({
        "allOf": [{
            "description": "Not a variant.",
            "type": "object",
            "properties": { "type": { "const": "a" } }
        }]
    });
    assert_eq!(
        pointers(&all_of, Check::Description),
        ["/allOf/0/properties/type"]
    );
}

fn tagged(tag: &str, value: &str) -> Value {
    json!({
        "description": "A variant.",
        "type": "object",
        "properties": { tag: { "type": "string", "const": value } }
    })
}

fn keyed_branch(key: &str) -> Value {
    json!({
        "description": "A variant.",
        "type": "object",
        "properties": { key: { "description": "Its body.", "type": "string" } },
        "required": [key],
        "additionalProperties": false
    })
}

fn union_messages(schema: &Value) -> Vec<String> {
    of(schema, Check::Union)
        .into_iter()
        .map(|(_, m)| m)
        .collect()
}

#[test]
fn unions_outside_the_check_pass() {
    for schema in [
        json!({ "anyOf": [{ "$ref": "#/$defs/S" }, { "type": "null" }] }),
        json!({ "anyOf": [{ "$ref": "#/$defs/S" }, { "const": null }] }),
        json!({ "oneOf": [{ "const": "a" }, { "const": "b" }] }),
        json!({ "anyOf": [{ "type": "string" }, { "type": "integer" }] }),
        json!({ "oneOf": [tagged("type", "a"), tagged("type", "b")] }),
        json!({ "oneOf": [tagged("mode", "a"), { "$ref": "#/$defs/T" }, { "type": "null" }] }),
        json!({ "anyOf": [{ "$ref": "#/$defs/U" }, tagged("type", "c")] }),
        json!({ "oneOf": [tagged("type", "a"), { "type": "string", "const": "auto" }] }),
    ] {
        let mut schema = schema;
        schema["$defs"] = json!({
            "S": { "type": "object", "properties": {} },
            "T": tagged("mode", "b"),
            "U": { "oneOf": [tagged("type", "a"), tagged("type", "b")] }
        });
        assert_eq!(union_messages(&schema), Vec::<String>::new(), "{schema}");
    }
}

#[test]
fn an_untagged_union_of_objects_is_refused() {
    for (schema, why) in [
        (
            json!({ "oneOf": [tagged("type", "a"), tagged("type", "a")] }),
            "share no `const` property",
        ),
        (
            json!({ "oneOf": [tagged("type", "a"), tagged("kind", "b")] }),
            "share no `const` property",
        ),
        (
            json!({ "anyOf": [{ "type": "integer" }, keyed_branch("max")] }),
            "share no `const` property",
        ),
        (
            json!({ "anyOf": [{ "type": "object" }, { "type": "string" }] }),
            "declares no properties",
        ),
    ] {
        let hits = of(&schema, Check::Union);
        assert_eq!(hits.len(), 1, "{schema}: {hits:?}");
        assert_eq!(hits[0].0, "");
        assert!(hits[0].1.contains(why), "{}", hits[0].1);
        assert!(hits[0].1.contains("x-faucet-union"), "{}", hits[0].1);
    }
}

#[test]
fn a_nested_union_is_located_by_its_branch() {
    let schema = json!({
        "type": "object",
        "properties": {
            "auth": {
                "description": "Auth.",
                "oneOf": [
                    {
                        "description": "By reference.",
                        "type": "object",
                        "properties": {
                            "pick": {
                                "description": "Either.",
                                "anyOf": [keyed_branch("a"), keyed_branch("b")]
                            },
                            "other": { "description": "Other.", "type": "string" }
                        }
                    },
                    { "$ref": "#/$defs/Inline" },
                    { "type": "string", "const": "none" }
                ],
                "x-faucet-union": "untagged:fixture"
            }
        },
        "$defs": { "Inline": { "type": "object", "properties": {} } }
    });
    let f = findings(&schema)
        .into_iter()
        .find(|f| f.check == Check::Union)
        .unwrap();
    assert_eq!(f.pointer, "/properties/auth/oneOf/0/properties/pick");
    assert_eq!(f.path, "auth<0>.pick");
    let branches = &schema["properties"]["auth"]["oneOf"];
    assert_eq!(branch_label(&branches[1], 1).as_deref(), Some("Inline"));
    assert_eq!(branch_label(&branches[2], 2).as_deref(), Some("none"));
    assert_eq!(branch_label(&keyed_branch("a"), 0), None);
}

#[test]
fn an_external_union_is_verified() {
    let ok = json!({
        "oneOf": [keyed_branch("jsonb"), keyed_branch("json"), { "type": "string", "const": "auto_map" }],
        "x-faucet-union": "external"
    });
    assert_eq!(union_messages(&ok), Vec::<String>::new());
    for (schema, why) in [
        (
            json!({ "oneOf": [keyed_branch("a"), keyed_branch("a")], "x-faucet-union": "external" }),
            "two branches use the key `a`",
        ),
        (
            json!({ "oneOf": [keyed_branch("a"), tagged_pair()], "x-faucet-union": "external" }),
            "does not have exactly one property",
        ),
        (
            json!({ "oneOf": [keyed_branch("a"), { "type": "integer" }], "x-faucet-union": "external" }),
            "neither an object nor a string",
        ),
        (
            json!({ "oneOf": [keyed_branch("a"), { "description": "?" }], "x-faucet-union": "external" }),
            "neither an object nor a string",
        ),
    ] {
        let hits = union_messages(&schema);
        assert_eq!(hits.len(), 1, "{schema}");
        assert!(hits[0].contains(why), "{}", hits[0]);
        assert!(hits[0].contains("external` does not hold"), "{}", hits[0]);
    }
}

fn tagged_pair() -> Value {
    json!({
        "description": "A variant.",
        "type": "object",
        "properties": {
            "type": { "const": "x" },
            "config": { "description": "Body.", "type": "string" }
        }
    })
}

#[test]
fn a_keyed_union_is_verified() {
    let reference = json!({
        "description": "A shared provider.",
        "type": "object",
        "properties": { "ref": { "description": "Its name.", "type": "string" } },
        "required": ["ref"]
    });
    let ok = json!({
        "anyOf": [reference, { "$ref": "#/$defs/Inline" }],
        "x-faucet-union": "key:ref",
        "$defs": { "Inline": { "oneOf": [tagged("type", "a"), tagged("type", "b")] } }
    });
    assert_eq!(union_messages(&ok), Vec::<String>::new());
    let alone = json!({
        "anyOf": [reference, { "$ref": "#/$defs/Nothing" }],
        "x-faucet-union": "key:ref",
        "$defs": { "Nothing": { "anyOf": [{ "type": "null" }] } }
    });
    assert_eq!(union_messages(&alone), Vec::<String>::new());
    let only = json!({ "anyOf": [reference, reference], "x-faucet-union": "key:other" });
    for (schema, why) in [
        (only, "0 branches declare `other`"),
        (
            json!({ "anyOf": [reference, reference], "x-faucet-union": "key:ref" }),
            "2 branches declare `ref`",
        ),
        (
            json!({ "anyOf": [reference, tagged("type", "a")], "x-faucet-union": "key:" }),
            "no key is named",
        ),
        (
            json!({ "anyOf": [reference, { "type": "string" }], "x-faucet-union": "key:ref" }),
            "a branch is not an object",
        ),
        (
            json!({ "anyOf": [keyed_optional(), tagged("type", "a")], "x-faucet-union": "key:ref" }),
            "does not require it",
        ),
        (
            json!({
                "anyOf": [reference, keyed_branch("a"), keyed_branch("b")],
                "x-faucet-union": "key:ref"
            }),
            "of the other branches",
        ),
    ] {
        let hits = union_messages(&schema);
        assert_eq!(hits.len(), 1, "{schema}");
        assert!(hits[0].contains(why), "{}", hits[0]);
    }
}

fn keyed_optional() -> Value {
    json!({
        "description": "Optional key.",
        "type": "object",
        "properties": { "ref": { "description": "Its name.", "type": "string" } }
    })
}

#[test]
fn a_by_type_union_is_verified() {
    for ok in [
        json!({ "anyOf": [{ "type": "boolean" }, keyed_optional()], "x-faucet-union": "by-type" }),
        json!({
            "anyOf": [
                { "type": ["integer", "null"] },
                { "enum": ["a", "b"] },
                { "const": true },
                { "properties": {} },
                { "type": "array", "items": { "type": "string" } }
            ],
            "x-faucet-union": "by-type"
        }),
    ] {
        assert_eq!(union_messages(&ok), Vec::<String>::new(), "{ok}");
    }
    for (schema, why) in [
        (
            json!({
                "anyOf": [{ "type": "integer" }, { "type": "number" }, keyed_optional()],
                "x-faucet-union": "by-type"
            }),
            "two branches accept a JSON number",
        ),
        (
            json!({
                "anyOf": [keyed_optional(), { "const": { "a": 1 } }],
                "x-faucet-union": "by-type"
            }),
            "two branches accept a JSON object",
        ),
        (
            json!({
                "anyOf": [keyed_optional(), { "description": "?" }],
                "x-faucet-union": "by-type"
            }),
            "branch 1 declares no JSON type",
        ),
        (
            json!({
                "anyOf": [keyed_optional(), { "type": "mystery" }, { "enum": [null, [1], 2] }],
                "x-faucet-union": "by-type"
            }),
            "branch 1 declares no JSON type",
        ),
    ] {
        let hits = union_messages(&schema);
        assert_eq!(hits.len(), 1, "{schema}");
        assert!(hits[0].contains(why), "{}", hits[0]);
    }
}

#[test]
fn an_untagged_union_needs_a_reason_and_a_known_class() {
    let schema = json!({
        "anyOf": [keyed_optional(), keyed_branch("b")],
        "x-faucet-union": "untagged: both shapes are accepted "
    });
    assert_eq!(union_messages(&schema), Vec::<String>::new());
    let report = inspect("block:x", &schema, &Options::default());
    let w = &report.waivers[0];
    assert_eq!(w.kind, WaiverKind::Union);
    assert_eq!(w.kind.as_str(), "union");
    assert_eq!(w.reason, "both shapes are accepted");
    assert_eq!((w.owner.as_str(), w.path.as_str()), ("block:x", "-"));
    for (class, why) in [
        (json!("untagged:"), "must be external, key:<name>, by-type"),
        (json!("tagged"), "must be external, key:<name>, by-type"),
        (json!(1), "must be a string"),
    ] {
        let mut bad = schema.clone();
        bad["x-faucet-union"] = class;
        let hits = union_messages(&bad);
        assert_eq!(hits.len(), 1);
        assert!(hits[0].contains(why), "{}", hits[0]);
    }
    let stray = described(json!({ "type": "string", "x-faucet-union": "external" }));
    let hits = of(&stray, Check::Union);
    assert_eq!(hits[0].0, "/properties/value");
    assert!(hits[0].1.contains("no `oneOf` / `anyOf`"), "{hits:?}");
}

#[test]
fn a_self_referential_union_terminates() {
    let schema = json!({
        "anyOf": [{ "$ref": "#" }, tagged("type", "a")],
    });
    assert_eq!(of(&schema, Check::Union).len(), 1);
}

fn numeric(name: &str, node: Value) -> Value {
    let mut node = node;
    node["description"] = json!("A number.");
    json!({ "type": "object", "properties": { name: node } })
}

#[test]
fn duration_names_need_a_unit_that_agrees() {
    for (name, unit) in [
        ("timeout_secs", "seconds"),
        ("started_secs", "unix-seconds"),
        ("max_wait_seconds", "seconds"),
        ("poll_ms", "milliseconds"),
        ("publish_time_millis", "unix-milliseconds"),
        ("window_mins", "minutes"),
        ("window_minutes", "minutes"),
        ("lookback_hours", "hours"),
        ("retention_days", "days"),
        ("timeout", "seconds"),
        ("request_timeout", "milliseconds"),
        ("max_backoff", "seconds"),
        ("poll_interval", "hours"),
        ("delay", "seconds"),
        ("cooldown", "seconds"),
        ("ttl", "days"),
        ("duration", "minutes"),
        ("lifetime", "seconds"),
    ] {
        let bare = numeric(name, json!({ "type": "integer" }));
        let hits = of(&bare, Check::Format);
        assert_eq!(hits.len(), 1, "{name}");
        assert!(hits[0].1.contains("add `x-faucet-unit`"), "{}", hits[0].1);
        let ok = numeric(
            name,
            json!({ "type": ["integer", "null"], "x-faucet-unit": unit }),
        );
        assert_eq!(of(&ok, Check::Format), Vec::new(), "{name} {unit}");
    }
    for (name, unit) in [
        ("timeout_secs", "milliseconds"),
        ("poll_ms", "seconds"),
        ("retention_days", "unix-seconds"),
        ("timeout", "unix-seconds"),
    ] {
        let hits = of(
            &numeric(name, json!({ "type": "number", "x-faucet-unit": unit })),
            Check::Format,
        );
        assert_eq!(hits.len(), 1, "{name} {unit}");
        assert!(
            hits[0].1.contains("disagrees with the name"),
            "{}",
            hits[0].1
        );
    }
}

#[test]
fn only_numeric_fields_with_a_duration_name_need_a_unit() {
    for (name, node) in [
        ("batch_size", json!({ "type": "integer" })),
        ("ms", json!({ "type": "integer" })),
        ("days", json!({ "type": "integer" })),
        ("terms", json!({ "type": "integer" })),
        ("timeout", json!({ "type": "string" })),
        ("retry_backoff", json!({ "$ref": "#/$defs/Backoff" })),
        (
            "max_ms",
            json!({ "type": "integer", "x-faucet-unit": "none: a count of messages" }),
        ),
    ] {
        let mut schema = numeric(name, node);
        schema["$defs"] = json!({ "Backoff": { "type": "object", "properties": {} } });
        assert_eq!(of(&schema, Check::Format), Vec::new(), "{name}");
    }
    for node in [
        json!({ "$ref": "#/$defs/Secs" }),
        json!({ "anyOf": [{ "$ref": "#/$defs/Secs" }, { "type": "null" }] }),
    ] {
        let mut schema = numeric("idle_timeout", node);
        schema["$defs"] = json!({ "Secs": { "type": "integer" } });
        assert_eq!(of(&schema, Check::Format).len(), 1);
    }
    let waived = numeric(
        "max_ms",
        json!({ "type": "integer", "x-faucet-unit": "none: a count" }),
    );
    let report = inspect("sink:x", &waived, &Options::default());
    assert_eq!(report.waivers[0].kind, WaiverKind::Unit);
    assert_eq!(report.waivers[0].kind.as_str(), "unit");
    assert_eq!(report.waivers[0].reason, "a count");
}

#[test]
fn unit_and_format_values_come_from_a_fixed_vocabulary() {
    for unit in [json!("fortnights"), json!("none:"), json!(5)] {
        let hits = of(
            &numeric("size", json!({ "type": "integer", "x-faucet-unit": unit })),
            Check::Format,
        );
        assert_eq!(hits.len(), 1, "{hits:?}");
        assert!(
            hits[0].1.contains("`x-faucet-unit` must be one of"),
            "{hits:?}"
        );
    }
    for format in [json!("regex"), json!(false)] {
        let hits = of(
            &numeric(
                "label",
                json!({ "type": "string", "x-faucet-format": format }),
            ),
            Check::Format,
        );
        assert_eq!(hits.len(), 1, "{hits:?}");
        assert!(
            hits[0].1.contains("`x-faucet-format` must be one of"),
            "{hits:?}"
        );
    }
    for format in FORMATS {
        let ok = numeric(
            "label",
            json!({ "type": "string", "x-faucet-format": format }),
        );
        assert_eq!(of(&ok, Check::Format), Vec::new(), "{format}");
    }
}

#[test]
fn resource_names_need_a_resource_or_format_hint() {
    for node in [
        json!({ "type": "string" }),
        json!({ "type": ["string", "null"] }),
        json!({ "type": "array", "items": { "type": "string" } }),
        json!({ "anyOf": [{ "$ref": "#/$defs/Text" }, { "type": "null" }] }),
    ] {
        let mut schema = numeric("records_path", node.clone());
        schema["$defs"] = json!({ "Text": { "type": "string" } });
        let hits = of(&schema, Check::Format);
        assert_eq!(hits.len(), 1, "{node}");
        assert!(hits[0].1.contains("reads as a path, URL, host or command"));
    }
    for node in [
        json!({ "type": "string", "x-faucet-resource": "path" }),
        json!({ "type": "string", "x-faucet-format": "jsonpath" }),
        json!({ "$ref": "#/$defs/Hinted" }),
        json!({ "type": "integer" }),
        json!({ "type": "array", "items": true }),
        json!({ "type": "array", "items": { "type": "integer" } }),
    ] {
        let mut schema = numeric("records_path", node.clone());
        schema["$defs"] = json!({ "Hinted": { "type": "string", "x-faucet-format": "uri" } });
        assert_eq!(of(&schema, Check::Format), Vec::new(), "{node}");
    }
    assert_eq!(
        of(
            &numeric("label", json!({ "type": "string" })),
            Check::Format
        ),
        Vec::new()
    );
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

#[test]
fn string_and_annotation_lookups_follow_references_and_alternatives() {
    let root = json!({
        "$defs": {
            "Text": { "type": "string", "x-faucet-resource": "url" },
            "Loop": { "anyOf": [{ "$ref": "#/$defs/Loop" }] },
            "Spin": { "$ref": "#/$defs/Spin" }
        }
    });
    let via_ref = json!({ "$ref": "#/$defs/Text" });
    assert!(is_string_like(&root, &via_ref));
    assert_eq!(
        annotation(&root, &via_ref, "x-faucet-resource"),
        Some(&json!("url"))
    );
    assert!(!is_string_like(&root, &json!({ "$ref": "#/$defs/Loop" })));
    assert!(!is_string_like(&root, &json!({ "$ref": "#/$defs/Spin" })));
    assert_eq!(
        annotation(&root, &json!({ "type": "integer" }), "x-faucet-resource"),
        None
    );
    assert_eq!(
        deref(&root, &json!({ "$ref": "#/$defs/Spin" })),
        &json!({ "$ref": "#/$defs/Spin" })
    );
}

fn text(description: &str) -> Value {
    json!({
        "type": "object",
        "properties": { "value": { "type": ["string", "null"], "description": description } }
    })
}

#[test]
fn a_string_whose_description_lists_its_values_is_a_review_item() {
    for description in [
        "Compression codec. One of `snappy`, `zstd`.",
        "Supported: `snappy` and `zstd`.",
        "Allowed values are `a-1` / `b_2`.\n\nDefaults to `a-1`.",
        "The mode must be `append` or `upsert`",
        "`append`, `upsert`, or `delete`.",
        "Use `a` / `b` | `c` here",
        "`x`, `1`, `a`, `b` or `c`",
    ] {
        let hits = of(&text(description), Check::Enum);
        assert_eq!(hits.len(), 1, "{description}");
        assert_eq!(hits[0].0, "/properties/value");
    }
    for description in [
        "A free-form label.",
        "One of `snappy`. Also see `zstd`, `gzip`.",
        "One of the `a b` values, `c`.",
        "Pick any, e.g. `a`, `b`, `c`.",
        "Tokens such as `a`, `b`, `c`…",
        "Tokens such as `a`, `b`, `c`...",
        "Uses `a` with `b` and then `c`.",
        "`a`, `b`, `1`, `c`",
        "An unclosed `tick, `b`",
    ] {
        assert_eq!(
            of(&text(description), Check::Enum),
            Vec::new(),
            "{description}"
        );
    }
    let listed = "One of `a`, `b`.";
    for node in [
        json!({ "type": "string", "enum": ["a", "b"], "description": listed }),
        json!({ "type": "string", "const": "a", "description": listed }),
        json!({ "type": "string", "pattern": "^[ab]$", "description": listed }),
        json!({ "type": "integer", "description": listed }),
        json!({ "type": "string" }),
    ] {
        let mut node = node;
        if node.get("description").is_none() {
            node["description"] = json!("Plain.");
        }
        assert_eq!(of(&field(node.clone()), Check::Enum), Vec::new(), "{node}");
    }
}

#[test]
fn review_items_can_be_left_out_and_never_fail_the_assertion() {
    let schema = text("One of `snappy`, `zstd`.");
    assert_eq!(check("t", &schema, &Options::default()).len(), 1);
    assert_eq!(check("t", &schema, &Options::rules_only()), Vec::new());
    assert_config_schema_quality("example", &schema);
    assert!(Check::Enum.is_review());
    for check in [
        Check::Untyped,
        Check::Description,
        Check::Union,
        Check::Format,
    ] {
        assert!(!check.is_review(), "{check}");
    }
    assert_eq!(
        [
            Check::Untyped,
            Check::Description,
            Check::Enum,
            Check::Union,
            Check::Format
        ]
        .map(|c| c.to_string()),
        ["untyped", "description", "enum", "union", "format"]
    );
}

#[test]
#[should_panic(
    expected = "example: the config schema breaks 2 quality rule(s):\n  /properties/value: description"
)]
fn the_assertion_lists_every_finding() {
    assert_config_schema_quality("example", &field(json!({})));
}

#[test]
fn nested_fields_are_walked_and_named_by_their_path() {
    let schema = json!({
        "type": "object",
        "properties": {
            "requests": {
                "description": "Requests.",
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": { "body": {} }
                }
            },
            "by_name": {
                "description": "Named.",
                "type": "object",
                "additionalProperties": {
                    "type": "object",
                    "properties": { "body": { "description": "Body.", "type": "string" } }
                }
            },
            "pair": {
                "description": "A pair.",
                "type": "array",
                "prefixItems": [
                    { "type": "object", "properties": { "left": { "type": "string" } } },
                    { "type": "string" }
                ]
            }
        },
        "definitions": {
            "Old": { "type": "object", "properties": { "legacy": { "type": "string" } } }
        }
    });
    let located: Vec<(String, String, String)> = findings(&schema)
        .into_iter()
        .map(|f| (f.pointer, f.owner, f.path))
        .collect();
    let has = |pointer: &str, owner: &str, path: &str| {
        located.contains(&(pointer.to_string(), owner.to_string(), path.to_string()))
    };
    assert!(
        has(
            "/properties/requests/items/properties/body",
            "source:example",
            "requests[].body"
        ),
        "{located:?}"
    );
    assert!(has(
        "/properties/pair/prefixItems/0/properties/left",
        "source:example",
        "pair.left"
    ));
    assert!(has(
        "/definitions/Old/properties/legacy",
        "def:Old",
        "legacy"
    ));
    assert!(
        !located.iter().any(|l| l.2.starts_with("by_name")),
        "{located:?}"
    );
    let waived = json!({
        "type": "object",
        "properties": { "by_name": {
            "description": "Named.",
            "type": "object",
            "additionalProperties": { "x-faucet-opaque": "user values" }
        } }
    });
    let report = inspect("t", &waived, &Options::default());
    assert_eq!(report.findings, Vec::new());
    assert_eq!(report.waivers[0].path, "by_name{}");
}
