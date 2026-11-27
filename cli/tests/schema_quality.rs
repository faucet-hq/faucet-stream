//! The config schema quality gate (#1030): every schema `faucet schema` emits
//! is typed, documented, has discriminated unions and carries unit and format
//! hints, or says why not in `scripts/schema-quality-allow.txt`. The rules
//! are `faucet_conformance::schema_quality`; this test runs them over every
//! target this build compiles in and checks the ledger both ways.
//!
//! `SCHEMA_QUALITY_REPORT=<path>` also writes every finding to `<path>`, one
//! JSON object per line.
//!
//! The per-target snapshots live in `schemas/targets/<class>/<name>.json`.
//! Regenerate them with:
//!
//! ```text
//! cargo test -p faucet-cli --all-features --test schema_quality -- --ignored regenerate
//! ```

#[path = "support/schema_subset.rs"]
mod schema_subset;

use faucet_cli::commands::schema::{SchemaTargetId, TargetClass, all_targets, target_schema};
use faucet_conformance::schema_quality::{Check, Options, Report, inspect};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// Classes outside the gate and the snapshots: `config` is the composition of
/// the other targets and has its own freshness test (`schema_config.rs`);
/// `grammar` targets are reference text, not JSON Schemas.
const UNGATED: &[TargetClass] = &[TargetClass::Config, TargetClass::Grammar];

const LEDGER: &str = include_str!("../../scripts/schema-quality-allow.txt");
const LEDGER_KINDS: &[&str] = &["opaque", "union", "unit", "enum"];

fn gated() -> Vec<(SchemaTargetId, Value)> {
    all_targets()
        .into_iter()
        .filter(|t| !UNGATED.contains(&t.class))
        .map(|t| {
            let schema = target_schema(&t).unwrap_or_else(|e| panic!("{}: {e}", t.id()));
            (t, schema)
        })
        .collect()
}

type LedgerKey = (String, String, String);

/// `(check, owner, path) → reason` from ledger text. Refuses a line with no
/// reason, a malformed line, an unknown check and a repeated entry.
fn parse_ledger(text: &str) -> Result<BTreeMap<LedgerKey, String>, String> {
    let mut out = BTreeMap::new();
    for (i, line) in text.lines().enumerate() {
        let n = i + 1;
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (entry, reason) = line
            .split_once('#')
            .ok_or(format!("line {n}: an entry needs a `# reason`"))?;
        if reason.trim().is_empty() {
            return Err(format!("line {n}: an entry needs a reason"));
        }
        let mut parts = entry.split_whitespace();
        let (Some(check), Some(owner), Some(path), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(format!(
                "line {n}: expected `<check> <owner> <path>  # reason`"
            ));
        };
        if !LEDGER_KINDS.contains(&check) {
            return Err(format!(
                "line {n}: unknown check `{check}` (one of {})",
                LEDGER_KINDS.join(", ")
            ));
        }
        let key = (check.to_string(), owner.to_string(), path.to_string());
        if out.insert(key, reason.trim().to_string()).is_some() {
            return Err(format!(
                "line {n}: `{check} {owner} {path}` is listed twice"
            ));
        }
    }
    Ok(out)
}

#[derive(Default)]
struct Gate {
    /// Broken rules and ledger mismatches, as report lines.
    problems: BTreeSet<String>,
    /// Every finding the ledger does not settle, as JSON report rows.
    rows: Vec<Value>,
    used: BTreeSet<LedgerKey>,
    owners: BTreeSet<String>,
}

impl Gate {
    fn target(
        &mut self,
        id: &SchemaTargetId,
        schema: &Value,
        ledger: &BTreeMap<LedgerKey, String>,
    ) {
        let target = id.id();
        self.owners.insert(target.clone());
        for key in ["$defs", "definitions"] {
            if let Some(Value::Object(defs)) = schema.get(key) {
                self.owners.extend(defs.keys().map(|d| format!("def:{d}")));
            }
        }
        let Report {
            findings, waivers, ..
        } = inspect(&target, schema, &Options::default());
        for f in findings {
            let key = (f.check.to_string(), f.owner.clone(), f.path.clone());
            if f.check.is_review() && ledger.contains_key(&key) {
                self.used.insert(key);
                continue;
            }
            self.problems.insert(format!(
                "{} {}: {}: {} [{} {}]",
                f.target, f.pointer, f.check, f.message, f.owner, f.path
            ));
            self.rows.push(json!({
                "target": f.target,
                "pointer": f.pointer,
                "check": f.check.as_str(),
                "message": f.message,
                "owner": f.owner,
                "path": f.path,
            }));
        }
        for w in waivers {
            let key = (w.kind.as_str().to_string(), w.owner.clone(), w.path.clone());
            let line = format!("{} {} {}", key.0, key.1, key.2);
            let problem = match ledger.get(&key) {
                Some(reason) if *reason == w.reason => None,
                Some(reason) => Some(format!(
                    "the ledger reason for `{line}` is `{reason}` but the annotation says `{}`",
                    w.reason
                )),
                None => Some(format!(
                    "`{line}  # {}` is annotated but not in scripts/schema-quality-allow.txt",
                    w.reason
                )),
            };
            self.used.insert(key);
            if let Some(problem) = problem {
                self.rows.push(json!({
                    "target": w.target,
                    "pointer": w.pointer,
                    "check": "ledger",
                    "message": problem,
                    "owner": w.owner,
                    "path": w.path,
                }));
                self.problems
                    .insert(format!("{} {}: ledger: {problem}", w.target, w.pointer));
            }
        }
    }

    /// Ledger lines nothing matched. A line whose owner this build does not
    /// compile is kept unless `every_owner_is_compiled`.
    fn stale(
        &self,
        ledger: &BTreeMap<LedgerKey, String>,
        every_owner_is_compiled: bool,
    ) -> Vec<String> {
        ledger
            .keys()
            .filter(|k| !self.used.contains(*k))
            .filter(|k| every_owner_is_compiled || self.owners.contains(&k.1))
            .map(|(check, owner, path)| format!("{check} {owner} {path}"))
            .collect()
    }
}

fn write_report(path: &Path, rows: &[Value]) {
    let mut text = String::new();
    for row in rows {
        text.push_str(&row.to_string());
        text.push('\n');
    }
    std::fs::write(path, text).unwrap_or_else(|e| panic!("write {}: {e}", path.display()));
}

#[test]
fn every_schema_target_passes_the_quality_gate() {
    let ledger =
        parse_ledger(LEDGER).unwrap_or_else(|e| panic!("scripts/schema-quality-allow.txt: {e}"));
    let mut gate = Gate::default();
    for (id, schema) in gated() {
        gate.target(&id, &schema, &ledger);
    }
    if let Some(path) = std::env::var_os("SCHEMA_QUALITY_REPORT") {
        write_report(Path::new(&path), &gate.rows);
    }
    let stale = gate.stale(&ledger, cfg!(feature = "full"));
    assert!(
        gate.problems.is_empty(),
        "{} config schema quality finding(s), as `<target> <pointer>: <check>: <message> \
         [<owner> <path>]`. Fix the field (a type, a doc comment, a `const` tag, an \
         `x-faucet-unit` / `x-faucet-format` / `x-faucet-resource` hint), or annotate it with \
         its reason (`x-faucet-opaque`, `x-faucet-union: untagged:<reason>`, `x-faucet-unit: \
         none:<reason>`) and add the `<check> <owner> <path>  # reason` line to \
         scripts/schema-quality-allow.txt; an `enum` review item needs an `enum` or its \
         ledger line:\n  {}",
        gate.problems.len(),
        gate.problems
            .iter()
            .cloned()
            .collect::<Vec<_>>()
            .join("\n  ")
    );
    assert!(
        stale.is_empty(),
        "scripts/schema-quality-allow.txt lists entries no schema needs any more:\n  {}",
        stale.join("\n  ")
    );
}

#[test]
fn schema_output_is_deterministic() {
    for (id, first) in gated() {
        let again = target_schema(&id).unwrap();
        assert_eq!(first.to_string(), again.to_string(), "{}", id.id());
    }
}

fn snapshot_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../schemas/targets")
}

fn snapshot_path(root: &Path, id: &SchemaTargetId) -> PathBuf {
    root.join(id.class.as_str())
        .join(format!("{}.json", id.name))
}

fn snapshots_present(test: &str) -> Option<PathBuf> {
    let root = snapshot_root();
    if root.is_dir() {
        return Some(root);
    }
    eprintln!(
        "{test}: skipped — schemas/targets/ does not exist yet. Generate it with \
         `cargo test -p faucet-cli --all-features --test schema_quality -- --ignored regenerate`"
    );
    None
}

fn read_snapshot(path: &Path) -> Result<Value, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("{}: {e} (regenerate the snapshots)", path.display()))?;
    serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
}

/// Every node this build emits is in the committed snapshot of its target.
fn uncovered(root: &Path, targets: &[(SchemaTargetId, Value)]) -> Vec<String> {
    let mut out = Vec::new();
    for (id, current) in targets {
        match read_snapshot(&snapshot_path(root, id)) {
            Err(e) => out.push(e),
            Ok(committed) => {
                let mut stale = Vec::new();
                schema_subset::divergences(current, &committed, String::new(), &mut stale);
                out.extend(
                    stale
                        .into_iter()
                        .map(|p| format!("{} is stale at {p}", id.id())),
                );
            }
        }
    }
    out
}

/// Equality that also compares the order of object keys, which `Value`'s own
/// equality ignores.
fn same_in_order(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((ka, va), (kb, vb))| ka == kb && same_in_order(va, vb))
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_in_order(a, b))
        }
        _ => a == b,
    }
}

/// Every snapshot equals what this build emits, key order included, and no
/// snapshot file is left without a target.
fn inexact(root: &Path, targets: &[(SchemaTargetId, Value)]) -> Vec<String> {
    let mut out = Vec::new();
    let mut expected = BTreeSet::new();
    for (id, current) in targets {
        let path = snapshot_path(root, id);
        match read_snapshot(&path) {
            Err(e) => out.push(e),
            Ok(committed) if !same_in_order(&committed, current) => {
                out.push(format!("{} differs from {}", id.id(), path.display()));
            }
            Ok(_) => {}
        }
        expected.insert(path);
    }
    for file in snapshot_files(root) {
        if !expected.contains(&file) {
            out.push(format!("{} has no schema target", file.display()));
        }
    }
    out
}

fn snapshot_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(classes) = std::fs::read_dir(root) else {
        return out;
    };
    for class in classes.flatten().filter(|c| c.path().is_dir()) {
        if let Ok(files) = std::fs::read_dir(class.path()) {
            out.extend(
                files
                    .flatten()
                    .map(|f| f.path())
                    .filter(|p| p.extension().is_some_and(|e| e == "json")),
            );
        }
    }
    out.sort();
    out
}

fn write_snapshots(root: &Path, targets: &[(SchemaTargetId, Value)]) {
    let mut written = BTreeSet::new();
    for (id, schema) in targets {
        let path = snapshot_path(root, id);
        std::fs::create_dir_all(path.parent().expect("a class directory")).expect("create");
        let staged = path.with_extension("json.tmp");
        std::fs::write(&staged, format!("{schema:#}\n")).expect("write a snapshot");
        std::fs::rename(&staged, &path).expect("move a snapshot into place");
        written.insert(path);
    }
    for file in snapshot_files(root) {
        if !written.contains(&file) {
            std::fs::remove_file(&file).expect("remove a snapshot with no target");
        }
    }
}

const REGENERATE: &str =
    "cargo test -p faucet-cli --all-features --test schema_quality -- --ignored regenerate";

#[test]
fn snapshots_cover_current_build() {
    let Some(root) = snapshots_present("snapshots_cover_current_build") else {
        return;
    };
    let stale = uncovered(&root, &gated());
    assert!(
        stale.is_empty(),
        "schemas/targets/ is stale — regenerate with `{REGENERATE}`:\n  {}",
        stale.join("\n  ")
    );
}

#[cfg(feature = "full")]
#[test]
fn snapshots_are_exact() {
    let Some(root) = snapshots_present("snapshots_are_exact") else {
        return;
    };
    let wrong = inexact(&root, &gated());
    assert!(
        wrong.is_empty(),
        "schemas/targets/ does not match the full build — regenerate with `{REGENERATE}`:\n  {}",
        wrong.join("\n  ")
    );
}

/// Rewrite `schemas/targets/` from this test binary's view of every target.
/// Run it under `--all-features`, the build the exact comparison uses.
#[test]
#[ignore]
fn regenerate_snapshots() {
    write_snapshots(&snapshot_root(), &gated());
}

fn target(class: TargetClass, name: &str, schema: Value) -> (SchemaTargetId, Value) {
    (SchemaTargetId::new(class, name), schema)
}

#[test]
fn snapshots_round_trip_and_catch_drift() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("targets");
    let full = json!({
        "type": "object",
        "properties": { "b": { "type": "string" }, "a": { "type": "integer" } }
    });
    let targets = vec![
        target(TargetClass::Source, "one", full.clone()),
        target(TargetClass::Block, "two", json!({ "type": "string" })),
    ];
    assert_eq!(snapshot_files(&root), Vec::<PathBuf>::new());
    write_snapshots(&root, &targets);
    assert_eq!(
        snapshot_files(&root),
        [root.join("block/two.json"), root.join("source/one.json")]
    );
    let text = std::fs::read_to_string(root.join("source/one.json")).unwrap();
    assert!(
        text.ends_with("}\n") && text.find("\"b\"") < text.find("\"a\""),
        "{text}"
    );
    assert_eq!(uncovered(&root, &targets), Vec::<String>::new());
    assert_eq!(inexact(&root, &targets), Vec::<String>::new());

    let slim = vec![target(
        TargetClass::Source,
        "one",
        json!({ "type": "object", "properties": { "a": { "type": "integer" } } }),
    )];
    assert_eq!(uncovered(&root, &slim), Vec::<String>::new());
    let wrong = inexact(&root, &slim);
    assert_eq!(wrong.len(), 2, "{wrong:?}");
    assert!(wrong[0].starts_with("source:one differs from"), "{wrong:?}");
    assert!(
        wrong[1].ends_with("two.json has no schema target"),
        "{wrong:?}"
    );

    let reordered = vec![target(
        TargetClass::Source,
        "one",
        json!({
            "type": "object",
            "properties": { "a": { "type": "integer" }, "b": { "type": "string" } }
        }),
    )];
    assert_eq!(uncovered(&root, &reordered), Vec::<String>::new());
    assert_eq!(inexact(&root, &reordered).len(), 2);

    let grown = vec![
        target(
            TargetClass::Source,
            "one",
            json!({ "type": "object", "properties": { "c": { "type": "integer" } } }),
        ),
        target(TargetClass::Sink, "new", full),
    ];
    let stale = uncovered(&root, &grown);
    assert_eq!(stale.len(), 2, "{stale:?}");
    assert_eq!(stale[0], "source:one is stale at /properties/c");
    assert!(
        stale[1].contains("new.json") && stale[1].contains("regenerate"),
        "{stale:?}"
    );
    assert_eq!(inexact(&root, &grown).len(), 3);

    std::fs::write(root.join("source/one.json"), "{ not json").unwrap();
    assert!(uncovered(&root, &slim)[0].contains("one.json"));

    write_snapshots(&root, &slim);
    assert_eq!(snapshot_files(&root), [root.join("source/one.json")]);
    assert_eq!(inexact(&root, &slim), Vec::<String>::new());
}

#[test]
fn the_ledger_format_is_checked() {
    let ok = parse_ledger(
        "# a comment\n\nopaque source:rest body   # arbitrary HTTP JSON body\n\
         union def:TlsWire -  # `true` or a block\n",
    )
    .unwrap();
    assert_eq!(ok.len(), 2);
    assert_eq!(
        ok[&(
            "opaque".to_string(),
            "source:rest".to_string(),
            "body".to_string()
        )],
        "arbitrary HTTP JSON body"
    );
    for (text, why) in [
        ("opaque source:rest body", "needs a `# reason`"),
        ("opaque source:rest body  #  ", "needs a reason"),
        (
            "opaque source:rest  # why",
            "expected `<check> <owner> <path>",
        ),
        (
            "opaque source:rest body extra  # why",
            "expected `<check> <owner> <path>",
        ),
        ("untyped source:rest body  # why", "unknown check `untyped`"),
        (
            "unit a b  # one\nunit a b  # two",
            "line 2: `unit a b` is listed twice",
        ),
    ] {
        let err = parse_ledger(text).unwrap_err();
        assert!(err.contains(why), "{text}: {err}");
    }
}

#[test]
fn the_gate_matches_annotations_and_review_items_against_the_ledger() {
    let schema = json!({
        "type": "object",
        "properties": {
            "body": { "description": "Body.", "x-faucet-opaque": "arbitrary HTTP JSON body" },
            "extra": { "description": "Extra.", "x-faucet-opaque": "user values" },
            "codec": { "description": "One of `snappy`, `zstd`.", "type": "string" },
            "level": { "description": "One of `fast`, `best`.", "type": "string" },
            "shared": { "description": "Shared.", "$ref": "#/$defs/Shared" },
            "untyped": { "description": "Untyped." }
        },
        "$defs": {
            "Shared": {
                "type": "object",
                "properties": { "raw": { "description": "Raw.", "x-faucet-opaque": "old reason" } }
            }
        }
    });
    let ledger = parse_ledger(
        "opaque source:x body  # arbitrary HTTP JSON body\n\
         opaque def:Shared raw  # new reason\n\
         enum source:x codec  # values are open-ended\n\
         enum source:x gone  # no longer a field\n\
         unit def:Elsewhere size  # another build's type\n",
    )
    .unwrap();
    let mut gate = Gate::default();
    gate.target(
        &SchemaTargetId::new(TargetClass::Source, "x"),
        &schema,
        &ledger,
    );
    let problems: Vec<&String> = gate.problems.iter().collect();
    assert_eq!(problems.len(), 4, "{problems:#?}");
    let has = |needle: &str| problems.iter().any(|p| p.contains(needle));
    assert!(has("/properties/untyped: untyped:"), "{problems:#?}");
    assert!(has("/properties/level: enum:"), "{problems:#?}");
    assert!(
        has("`opaque source:x extra  # user values` is annotated but not in"),
        "{problems:#?}"
    );
    assert!(
        has(
            "the ledger reason for `opaque def:Shared raw` is `new reason` but the annotation says `old reason`"
        ),
        "{problems:#?}"
    );
    assert_eq!(gate.rows.len(), 4);
    assert!(
        gate.rows
            .iter()
            .any(|r| r["check"] == "ledger" && r["owner"] == "def:Shared")
    );
    assert!(
        gate.rows
            .iter()
            .any(|r| r["check"] == Check::Untyped.as_str() && r["path"] == "untyped")
    );
    assert_eq!(gate.stale(&ledger, false), ["enum source:x gone"]);
    assert_eq!(
        gate.stale(&ledger, true),
        ["enum source:x gone", "unit def:Elsewhere size"]
    );

    let dir = tempfile::tempdir().unwrap();
    let report = dir.path().join("findings.jsonl");
    write_report(&report, &gate.rows);
    let text = std::fs::read_to_string(&report).unwrap();
    assert_eq!(text.lines().count(), 4);
    for line in text.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for key in ["target", "pointer", "check", "message", "owner", "path"] {
            assert!(row[key].is_string(), "{line}");
        }
    }
}

#[test]
fn the_gate_leaves_out_the_composed_schema_and_grammar_references() {
    let ids: Vec<String> = gated().iter().map(|(t, _)| t.id()).collect();
    assert!(
        !ids.iter()
            .any(|i| i == "config:config" || i == "grammar:secrets")
    );
    for id in [
        "source:rest",
        "sink:stdout",
        "state:file",
        "block:dlq",
        "block:schema",
    ] {
        assert!(ids.iter().any(|i| i == id), "{id}");
    }
}
