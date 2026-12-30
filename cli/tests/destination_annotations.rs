//! Every sink says where it writes with the `x-faucet-destination` schema
//! annotation (#1168 R240), or is listed with a reason in
//! `scripts/destination-annotation-allow.txt`. A template composed over a sink
//! is checked for two streams writing one destination after its parameters
//! bind, by the annotated fields; a sink without the annotation falls back to
//! its whole configuration, which is never weaker but is coarser to read.

use faucet_cli::registry::{sink_kinds, sink_schema};
use faucet_core::resolve::{DestinationRole, destination_fields};
use std::collections::BTreeSet;

fn allow_list() -> BTreeSet<String> {
    let text = include_str!("../../scripts/destination-annotation-allow.txt");
    let mut out = BTreeSet::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (kind, reason) = line
            .split_once('#')
            .unwrap_or_else(|| panic!("line {}: an entry needs a `# reason`", i + 1));
        assert!(
            !reason.trim().is_empty(),
            "line {}: an entry needs a reason",
            i + 1
        );
        assert!(
            out.insert(kind.trim().to_string()),
            "line {}: repeated entry",
            i + 1
        );
    }
    out
}

#[test]
fn every_sink_declares_its_destination_or_is_listed() {
    let allowed = allow_list();
    let mut missing = Vec::new();
    let mut stale = Vec::new();
    let mut seen = BTreeSet::new();
    for kind in sink_kinds() {
        seen.insert(kind.to_string());
        let schema = sink_schema(kind).unwrap();
        let fields = destination_fields(&schema);
        let annotated = !fields.is_empty();
        if annotated {
            assert!(
                fields.iter().any(|f| f.role == DestinationRole::Object),
                "sink '{kind}' annotates a connection but no object field"
            );
        }
        match (annotated, allowed.contains(kind)) {
            (false, false) => missing.push(kind.to_string()),
            (true, true) => stale.push(format!("{kind} now declares its destination")),
            _ => {}
        }
    }
    // A listed kind that this build does not compile is only stale under the
    // full build, which compiles every sink.
    if cfg!(feature = "full") {
        for kind in &allowed {
            if !seen.contains(kind) {
                stale.push(format!("{kind} is not a sink"));
            }
        }
    }
    assert!(
        missing.is_empty(),
        "sinks with no `x-faucet-destination` field and no entry in \
         scripts/destination-annotation-allow.txt: {missing:?}"
    );
    assert!(stale.is_empty(), "stale allow-list entries: {stale:?}");
}

/// A field the annotation names exists, and a connection or object name that
/// differs in any annotated field is a different identity.
#[test]
fn annotated_fields_change_the_identity() {
    use faucet_cli::destination::declared_destination;
    use serde_json::json;
    let schema = sink_schema("postgres").unwrap();
    let a = json!({"connection_url": "postgres://h1/db", "table_name": "t", "schema": "s"});
    let id = |c: &serde_json::Value| declared_destination("postgres", c, Some(&schema)).unwrap();
    for (field, other) in [
        ("connection_url", json!("postgres://h2/db")),
        ("table_name", json!("u")),
        ("schema", json!("z")),
    ] {
        let mut b = a.clone();
        b[field] = other;
        assert_ne!(id(&a), id(&b), "{field}");
    }
    let mut tuned = a.clone();
    tuned["batch_size"] = json!(7);
    assert_eq!(id(&a), id(&tuned), "tuning keys are not identity");
}
