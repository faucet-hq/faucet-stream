//! Config schema quality: the rules a connector, transform or block schema
//! must meet so tools that read it (typed SDK generators, editors, `faucet
//! init`) get typed, documented fields.
//!
//! [`check`] is pure: it takes the JSON Schema a target emits and returns one
//! [`Finding`] per rule broken, each naming a JSON pointer into that schema.
//! [`assert_config_schema_quality`] is the same check as a test assertion.
//!
//! | Check | Rule | Satisfied by |
//! |---|---|---|
//! | `untyped` | a field is not `{}` / `true`, an object with no declared fields, or an array / map of those | a type, or `x-faucet-opaque: "<reason>"` |
//! | `description` | every property has its own non-empty `description` | rustdoc on the field; a tag, an adjacently tagged content property and an externally tagged variant key use their variant's |
//! | `union` | a `oneOf` / `anyOf` with an object branch is told apart by a `const` property | `x-faucet-union`: `external`, `key:<name>`, `by-type` (each verified) or `untagged:<reason>` |
//! | `format` | a numeric field named like a duration carries `x-faucet-unit`; a string field named like a path, URL or host carries `x-faucet-resource` or `x-faucet-format` | the annotation |
//! | `enum` (review) | a string field whose description lists its values | an `enum`, or a reviewer's decision |

use crate::resolve::{
    FORMAT_ANNOTATION, OPAQUE_ANNOTATION, RESOURCE_ANNOTATION, UNION_ANNOTATION, UNIT_ANNOTATION,
};
use serde_json::Value;
use std::collections::BTreeSet;

/// Values [`UNIT_ANNOTATION`] takes, besides `none:<reason>`.
pub const UNITS: &[&str] = &[
    "seconds",
    "milliseconds",
    "minutes",
    "hours",
    "days",
    "unix-seconds",
    "unix-milliseconds",
];

/// Values [`FORMAT_ANNOTATION`] takes.
pub const FORMATS: &[&str] = &[
    "uri",
    "host",
    "path",
    "jsonpath",
    "json-pointer",
    "duration",
    "email",
    "object-key",
    "name",
    "pem",
];

const RESOURCE_EXACT: &[&str] = &[
    "path",
    "paths",
    "file",
    "files",
    "dir",
    "directory",
    "url",
    "urls",
    "uri",
    "endpoint",
    "command",
    "executable",
    "program",
    "connection_string",
    "warehouse",
    "location",
    "database",
    "socket",
    "host",
    "hosts",
    "brokers",
    "servers",
    "bootstrap_servers",
    "connect_string",
];

const RESOURCE_SUFFIXES: &[&str] = &[
    "_path",
    "_paths",
    "_file",
    "_files",
    "_dir",
    "_url",
    "_urls",
    "_uri",
    "_endpoint",
    "_command",
    "_cert",
    "_pkcs12",
    "_location",
    "_executable",
    "_host",
    "_hosts",
    "_servers",
    "_brokers",
];

const UNIT_SUFFIXES: &[(&str, &[&str])] = &[
    ("secs", &["seconds", "unix-seconds"]),
    ("seconds", &["seconds", "unix-seconds"]),
    ("ms", &["milliseconds", "unix-milliseconds"]),
    ("millis", &["milliseconds", "unix-milliseconds"]),
    ("mins", &["minutes"]),
    ("minutes", &["minutes"]),
    ("hours", &["hours"]),
    ("days", &["days"]),
];

const DURATION_WORDS: &[&str] = &[
    "timeout", "backoff", "interval", "delay", "cooldown", "ttl", "duration", "lifetime",
];

const DURATION_UNITS: &[&str] = &["seconds", "milliseconds", "minutes", "hours", "days"];

const ENUM_LEADS: &[&str] = &["one of", "supported", "allowed", "must be"];

const ENUM_JOINERS: &[&str] = &["/", "|", ",", "or", ", or"];

const MAX_REF_HOPS: usize = 64;

/// Whether a config field named `name` looks like it names an external
/// resource: a path, a URL, a host or a command. The one heuristic behind the
/// `x-faucet-resource` lint and the `format` check.
pub fn looks_like_resource(name: &str) -> bool {
    RESOURCE_EXACT.contains(&name) || RESOURCE_SUFFIXES.iter().any(|s| name.ends_with(s))
}

/// `node` with every `$ref` followed (at most 64 hops) against `root`.
pub fn deref<'a>(root: &'a Value, mut node: &'a Value) -> &'a Value {
    for _ in 0..MAX_REF_HOPS {
        match node
            .get("$ref")
            .and_then(Value::as_str)
            .and_then(|r| r.strip_prefix('#'))
            .and_then(|p| root.pointer(p))
        {
            Some(next) => node = next,
            None => return node,
        }
    }
    node
}

/// `node`, what it refers to, and every `oneOf` / `anyOf` / `allOf` branch
/// under it (each with what it refers to): every schema a value of `node`
/// may be read against.
pub fn alternatives<'a>(root: &'a Value, node: &'a Value) -> Vec<&'a Value> {
    let mut out = Vec::new();
    collect_alternatives(root, node, &mut out, 0);
    out
}

fn collect_alternatives<'a>(
    root: &'a Value,
    node: &'a Value,
    out: &mut Vec<&'a Value>,
    depth: usize,
) {
    if depth > 16 {
        return;
    }
    out.push(node);
    let r = deref(root, node);
    out.push(r);
    for key in ["oneOf", "anyOf", "allOf"] {
        if let Some(Value::Array(bs)) = r.get(key) {
            for b in bs {
                collect_alternatives(root, b, out, depth + 1);
            }
        }
    }
}

fn type_names(node: &Value) -> Vec<&str> {
    match node.get("type") {
        Some(Value::String(t)) => vec![t.as_str()],
        Some(Value::Array(ts)) => ts.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

/// Whether `node` is a string or a list of strings in any of its `$ref` /
/// `oneOf` / `anyOf` / `allOf` alternatives.
pub fn is_string_like(root: &Value, node: &Value) -> bool {
    alternatives(root, node).iter().any(|a| {
        let types = type_names(a);
        types.contains(&"string")
            || (types.contains(&"array")
                && a.get("items")
                    .filter(|i| i.is_object())
                    .is_some_and(|i| is_string_like(root, i)))
    })
}

/// The value of `annotation` on `node` or any of its alternatives.
pub fn annotation<'a>(root: &'a Value, node: &'a Value, annotation: &str) -> Option<&'a Value> {
    alternatives(root, node)
        .into_iter()
        .find_map(|a| a.get(annotation))
}

/// One rule of the quality gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum Check {
    /// A field that takes any JSON.
    Untyped,
    /// A property with no description.
    Description,
    /// A string field whose description lists its values. A review item:
    /// see [`Check::is_review`].
    Enum,
    /// A union of objects with nothing to tell its branches apart.
    Union,
    /// A duration, path or URL with no unit or format hint.
    Format,
}

impl Check {
    /// The check's name in reports and in the ledger.
    pub fn as_str(self) -> &'static str {
        match self {
            Check::Untyped => "untyped",
            Check::Description => "description",
            Check::Enum => "enum",
            Check::Union => "union",
            Check::Format => "format",
        }
    }

    /// Whether a hit is a heuristic for a reviewer to decide rather than a
    /// rule a schema can be shown to break.
    pub fn is_review(self) -> bool {
        matches!(self, Check::Enum)
    }
}

impl std::fmt::Display for Check {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One broken rule.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Finding {
    /// The target the schema belongs to, as given to [`check`].
    pub target: String,
    /// RFC 6901 pointer to the node, into the target's schema.
    pub pointer: String,
    /// The rule broken.
    pub check: Check,
    /// What is wrong and how to fix it.
    pub message: String,
    /// The type that owns the node: `def:<Name>` under `$defs`, else `target`.
    pub owner: String,
    /// The node's field path inside its owner (`<bearer>.config.token`,
    /// `requests[]`), `-` for the owner itself.
    pub path: String,
}

impl std::fmt::Display for Finding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} {}: {}: {}",
            self.target, self.pointer, self.check, self.message
        )
    }
}

/// The kind of annotation a [`Waiver`] records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum WaiverKind {
    /// `x-faucet-opaque: "<reason>"`.
    Opaque,
    /// `x-faucet-union: "untagged:<reason>"`.
    Union,
    /// `x-faucet-unit: "none:<reason>"`.
    Unit,
}

impl WaiverKind {
    /// The kind's name in the ledger.
    pub fn as_str(self) -> &'static str {
        match self {
            WaiverKind::Opaque => "opaque",
            WaiverKind::Union => "union",
            WaiverKind::Unit => "unit",
        }
    }
}

/// An annotation that satisfies a check by stating a reason instead of
/// tightening the schema. A reviewed tree keeps a ledger line per waiver.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Waiver {
    /// The target the schema belongs to.
    pub target: String,
    /// RFC 6901 pointer to the annotated node.
    pub pointer: String,
    /// Which annotation it is.
    pub kind: WaiverKind,
    /// As [`Finding::owner`].
    pub owner: String,
    /// As [`Finding::path`].
    pub path: String,
    /// The reason the annotation gives.
    pub reason: String,
}

/// What [`inspect`] found in one schema.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Report {
    /// Every broken rule.
    pub findings: Vec<Finding>,
    /// Every reasoned annotation.
    pub waivers: Vec<Waiver>,
}

/// How [`check`] runs.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Options {
    /// Report review items ([`Check::is_review`]). Default `true`.
    pub review: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options { review: true }
    }
}

impl Options {
    /// [`Options::default`] without the review items.
    pub fn rules_only() -> Self {
        Options { review: false }
    }
}

/// Every rule `schema` breaks. `target` names the schema in the findings.
pub fn check(target: &str, schema: &Value, options: &Options) -> Vec<Finding> {
    inspect(target, schema, options).findings
}

/// [`check`], plus every reasoned annotation the schema carries.
pub fn inspect(target: &str, schema: &Value, options: &Options) -> Report {
    let mut walk = Walk {
        root: schema,
        target,
        options,
        report: Report::default(),
        undescribed_variants: BTreeSet::new(),
    };
    let root = Loc::root(target);
    walk.typed(schema, &root, "the schema");
    walk.visit(schema, &root, None);
    for key in ["$defs", "definitions"] {
        if let Some(Value::Object(defs)) = schema.get(key) {
            for (name, def) in defs {
                walk.visit(def, &Loc::def(key, name), None);
            }
        }
    }
    walk.report
}

/// Assert that `schema`, the config schema of connector `kind`, breaks no
/// rule of the quality gate. Review items ([`Check::is_review`]) do not fail.
///
/// ```ignore
/// assert_config_schema_quality("example", &source.config_schema());
/// ```
pub fn assert_config_schema_quality(kind: &str, schema: &Value) {
    let findings = check(kind, schema, &Options::rules_only());
    assert!(
        findings.is_empty(),
        "{kind}: the config schema breaks {} quality rule(s):\n  {}",
        findings.len(),
        findings
            .iter()
            .map(|f| format!("{}: {}: {}", f.pointer, f.check, f.message))
            .collect::<Vec<_>>()
            .join("\n  ")
    );
}

#[derive(Debug, Clone)]
struct Loc {
    pointer: String,
    owner: String,
    path: String,
}

impl Loc {
    fn root(target: &str) -> Self {
        Loc {
            pointer: String::new(),
            owner: target.to_string(),
            path: String::new(),
        }
    }

    fn def(key: &str, name: &str) -> Self {
        Loc {
            pointer: format!("/{key}/{}", escape(name)),
            owner: format!("def:{name}"),
            path: String::new(),
        }
    }

    fn property(&self, name: &str) -> Self {
        let mut path = self.path.clone();
        if !path.is_empty() {
            path.push('.');
        }
        path.push_str(name);
        Loc {
            pointer: format!("{}/properties/{}", self.pointer, escape(name)),
            owner: self.owner.clone(),
            path,
        }
    }

    fn keyword(&self, key: &str, mark: &str) -> Self {
        Loc {
            pointer: format!("{}/{key}", self.pointer),
            owner: self.owner.clone(),
            path: format!("{}{mark}", self.path),
        }
    }

    fn branch(&self, key: &str, index: usize, branch: &Value) -> Self {
        let mut path = self.path.clone();
        if let Some(label) = branch_label(branch, index) {
            path.push('<');
            path.push_str(&label);
            path.push('>');
        }
        Loc {
            pointer: format!("{}/{key}/{index}", self.pointer),
            owner: self.owner.clone(),
            path,
        }
    }

    fn path(&self) -> String {
        if self.path.is_empty() {
            "-".to_string()
        } else {
            self.path.clone()
        }
    }
}

fn escape(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

fn properties(node: &Value) -> Option<&serde_json::Map<String, Value>> {
    node.get("properties").and_then(Value::as_object)
}

fn const_tag(node: &Value) -> Option<(&str, &Value)> {
    properties(node)?
        .iter()
        .find_map(|(k, v)| v.get("const").map(|c| (k.as_str(), c)))
}

fn branch_label(branch: &Value, index: usize) -> Option<String> {
    if let Some((_, Value::String(tag))) = const_tag(branch) {
        return Some(tag.clone());
    }
    if let Some(Value::String(tag)) = branch.get("const") {
        return Some(tag.clone());
    }
    if let Some(name) = branch
        .get("$ref")
        .and_then(Value::as_str)
        .and_then(|r| r.rsplit('/').next())
    {
        return Some(name.to_string());
    }
    if properties(branch).is_some_and(|p| p.len() == 1) {
        return None;
    }
    Some(index.to_string())
}

fn described(node: &Value) -> bool {
    node.get("description")
        .and_then(Value::as_str)
        .is_some_and(|d| !d.trim().is_empty())
}

fn is_null_branch(node: &Value) -> bool {
    node.get("type").and_then(Value::as_str) == Some("null")
        || node.get("const").is_some_and(Value::is_null)
}

fn union_of(node: &Value) -> Option<&Vec<Value>> {
    ["oneOf", "anyOf"]
        .iter()
        .find_map(|k| node.get(*k).and_then(Value::as_array))
}

fn is_object_schema(node: &Value) -> bool {
    type_names(node).contains(&"object") || properties(node).is_some()
}

struct Walk<'a> {
    root: &'a Value,
    target: &'a str,
    options: &'a Options,
    report: Report,
    undescribed_variants: BTreeSet<String>,
}

impl<'a> Walk<'a> {
    fn find(&mut self, loc: &Loc, check: Check, message: impl Into<String>) {
        if check.is_review() && !self.options.review {
            return;
        }
        self.report.findings.push(Finding {
            target: self.target.to_string(),
            pointer: loc.pointer.clone(),
            check,
            message: message.into(),
            owner: loc.owner.clone(),
            path: loc.path(),
        });
    }

    fn waive(&mut self, loc: &Loc, kind: WaiverKind, reason: &str) {
        self.report.waivers.push(Waiver {
            target: self.target.to_string(),
            pointer: loc.pointer.clone(),
            kind,
            owner: loc.owner.clone(),
            path: loc.path(),
            reason: reason.trim().to_string(),
        });
    }

    fn visit(&mut self, node: &'a Value, loc: &Loc, branch_of: Option<(&'a [Value], &Loc)>) {
        self.annotations(node, loc);
        self.union(node, loc);
        if let Some(props) = properties(node) {
            for (name, child) in props {
                let at = loc.property(name);
                self.property(name, child, node, branch_of, &at);
                self.visit(child, &at, None);
            }
        }
        for (key, mark) in [("items", "[]"), ("additionalProperties", "{}")] {
            if let Some(child) = node.get(key).filter(|c| c.is_object()) {
                self.visit(child, &loc.keyword(key, mark), None);
            }
        }
        for key in ["oneOf", "anyOf", "allOf", "prefixItems"] {
            if let Some(Value::Array(branches)) = node.get(key) {
                let union = matches!(key, "oneOf" | "anyOf");
                for (i, branch) in branches.iter().enumerate() {
                    let at = loc.branch(key, i, branch);
                    self.visit(branch, &at, union.then_some((branches.as_slice(), &at)));
                }
            }
        }
    }

    fn annotations(&mut self, node: &Value, loc: &Loc) {
        if let Some(reason) = node.get(OPAQUE_ANNOTATION) {
            match reason.as_str().map(str::trim) {
                Some(r) if !r.is_empty() => self.waive(loc, WaiverKind::Opaque, r),
                _ => self.find(
                    loc,
                    Check::Untyped,
                    format!("`{OPAQUE_ANNOTATION}` must be a non-empty reason"),
                ),
            }
        }
        if let Some(unit) = node.get(UNIT_ANNOTATION) {
            let text = unit.as_str().unwrap_or("");
            match reason_after(text, "none:") {
                Some(reason) => self.waive(loc, WaiverKind::Unit, reason),
                None if UNITS.contains(&text) => {}
                None => self.find(
                    loc,
                    Check::Format,
                    format!(
                        "`{UNIT_ANNOTATION}` must be one of {} or `none:<reason>`, got {unit}",
                        UNITS.join(", ")
                    ),
                ),
            }
        }
        if let Some(format) = node.get(FORMAT_ANNOTATION)
            && !format.as_str().is_some_and(|f| FORMATS.contains(&f))
        {
            self.find(
                loc,
                Check::Format,
                format!(
                    "`{FORMAT_ANNOTATION}` must be one of {}, got {format}",
                    FORMATS.join(", ")
                ),
            );
        }
        if node.get(UNION_ANNOTATION).is_some() && union_of(node).is_none() {
            self.find(
                loc,
                Check::Union,
                format!("`{UNION_ANNOTATION}` is on a node with no `oneOf` / `anyOf`"),
            );
        }
    }

    fn property(
        &mut self,
        name: &str,
        node: &'a Value,
        parent: &'a Value,
        branch_of: Option<(&'a [Value], &Loc)>,
        loc: &Loc,
    ) {
        self.description(name, node, parent, branch_of, loc);
        self.typed(node, loc, "the field");
        self.enum_hint(node, loc);
        self.unit(name, node, loc);
        self.resource(name, node, loc);
    }

    fn description(
        &mut self,
        name: &str,
        node: &Value,
        parent: &Value,
        branch_of: Option<(&[Value], &Loc)>,
        loc: &Loc,
    ) {
        if described(node) {
            return;
        }
        if let Some((branches, branch)) = branch_of
            && described_by_variant(name, node, parent, branches)
        {
            if !described(parent) && self.undescribed_variants.insert(branch.pointer.clone()) {
                self.find(
                    branch,
                    Check::Description,
                    "the variant has no description (add a doc comment to the enum variant)",
                );
            }
            return;
        }
        self.find(
            loc,
            Check::Description,
            "the property has no description (add a doc comment to the field)",
        );
    }

    fn typed(&mut self, node: &'a Value, loc: &Loc, what: &str) {
        let untyped = untyped_reason(self.root, node, &mut Vec::new());
        let opaque = find_opaque(self.root, node, 0);
        match (untyped, opaque) {
            (Some(_), Some(_)) => {}
            (Some(why), None) => self.find(
                loc,
                Check::Untyped,
                format!(
                    "{what} is untyped ({why}): give it a type, or mark it \
                     `{OPAQUE_ANNOTATION}: \"<reason>\"`"
                ),
            ),
            (None, _) => {
                if node.get(OPAQUE_ANNOTATION).is_some() {
                    self.find(
                        loc,
                        Check::Untyped,
                        format!("{what} is typed but carries `{OPAQUE_ANNOTATION}`: remove it"),
                    );
                }
            }
        }
    }

    fn enum_hint(&mut self, node: &Value, loc: &Loc) {
        let closed = ["enum", "const", "pattern"]
            .iter()
            .any(|k| node.get(*k).is_some());
        if closed || !type_names(node).contains(&"string") {
            return;
        }
        let description = node
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("");
        if lists_values(description) {
            self.find(
                loc,
                Check::Enum,
                "the description lists the values this string takes: make it an `enum`, or \
                 record why it stays open",
            );
        }
    }

    fn unit(&mut self, name: &str, node: &Value, loc: &Loc) {
        let Some(allowed) = duration_units(name) else {
            return;
        };
        if !is_numeric(self.root, node, 0) {
            return;
        }
        match node.get(UNIT_ANNOTATION).and_then(Value::as_str) {
            None => self.find(
                loc,
                Check::Format,
                format!(
                    "the name reads as a duration or instant: add `{UNIT_ANNOTATION}` ({}), \
                     or `none:<reason>`",
                    allowed.join(" | ")
                ),
            ),
            Some(unit) if UNITS.contains(&unit) && !allowed.contains(&unit) => self.find(
                loc,
                Check::Format,
                format!(
                    "`{UNIT_ANNOTATION}: {unit}` disagrees with the name `{name}` (expected {})",
                    allowed.join(" | ")
                ),
            ),
            Some(_) => {}
        }
    }

    fn resource(&mut self, name: &str, node: &Value, loc: &Loc) {
        if !looks_like_resource(name) || !is_string_like(self.root, node) {
            return;
        }
        let hinted = [RESOURCE_ANNOTATION, FORMAT_ANNOTATION]
            .iter()
            .any(|a| annotation(self.root, node, a).is_some());
        if !hinted {
            self.find(
                loc,
                Check::Format,
                format!(
                    "the name reads as a path, URL, host or command: add `{RESOURCE_ANNOTATION}` \
                     (path | url | command) or `{FORMAT_ANNOTATION}` ({})",
                    FORMATS.join(" | ")
                ),
            );
        }
    }

    fn union(&mut self, node: &'a Value, loc: &Loc) {
        let Some(declared) = union_of(node) else {
            return;
        };
        let direct: Vec<&Value> = declared.iter().filter(|b| !is_null_branch(b)).collect();
        if direct.len() < 2 {
            return;
        }
        let mut branches = Vec::new();
        for branch in direct {
            flatten(self.root, branch, &mut branches, 0);
        }
        let objects: Vec<&Value> = branches
            .iter()
            .copied()
            .filter(|b| is_object_schema(b))
            .collect();
        if objects.is_empty() {
            return;
        }
        let verdict = match node.get(UNION_ANNOTATION) {
            None => const_tagged(&objects).map_err(|why| {
                format!(
                    "{why}: tag the branches with a `const` property, or add \
                     `{UNION_ANNOTATION}` (external | key:<name> | by-type | untagged:<reason>)"
                )
            }),
            Some(Value::String(class)) => self.declared_union(class, &branches, &objects, loc),
            Some(other) => Err(format!(
                "`{UNION_ANNOTATION}` must be a string, got {other}"
            )),
        };
        if let Err(message) = verdict {
            self.find(loc, Check::Union, message);
        }
    }

    fn declared_union(
        &mut self,
        class: &str,
        branches: &[&Value],
        objects: &[&Value],
        loc: &Loc,
    ) -> Result<(), String> {
        if class == "external" {
            return external(branches, objects)
                .map_err(|why| format!("`{UNION_ANNOTATION}: external` does not hold: {why}"));
        }
        if class == "by-type" {
            return by_type(branches)
                .map_err(|why| format!("`{UNION_ANNOTATION}: by-type` does not hold: {why}"));
        }
        if let Some(key) = class.strip_prefix("key:") {
            return keyed(key, branches, objects)
                .map_err(|why| format!("`{UNION_ANNOTATION}: {class}` does not hold: {why}"));
        }
        match reason_after(class, "untagged:") {
            Some(reason) => {
                self.waive(loc, WaiverKind::Union, reason);
                Ok(())
            }
            None => Err(format!(
                "`{UNION_ANNOTATION}` must be external, key:<name>, by-type or \
                 untagged:<reason>, got `{class}`"
            )),
        }
    }
}

fn reason_after<'s>(value: &'s str, prefix: &str) -> Option<&'s str> {
    value
        .strip_prefix(prefix)
        .map(str::trim)
        .filter(|r| !r.is_empty())
}

fn described_by_variant(name: &str, node: &Value, parent: &Value, branches: &[Value]) -> bool {
    if node.get("const").is_some() {
        return true;
    }
    match properties(parent).map_or(0, serde_json::Map::len) {
        1 => parent.get("additionalProperties") == Some(&Value::Bool(false)),
        2 => {
            const_tag(parent).is_some()
                && branches.iter().filter_map(properties).all(|siblings| {
                    siblings
                        .iter()
                        .all(|(k, v)| k == name || v.get("const").is_some())
                })
        }
        _ => false,
    }
}

fn untyped_reason<'a>(
    root: &'a Value,
    node: &'a Value,
    stack: &mut Vec<&'a str>,
) -> Option<&'static str> {
    let object = match node {
        Value::Bool(true) => return Some("it accepts any value"),
        Value::Bool(false) => return None,
        Value::Object(o) => o,
        _ => return Some("it is not a schema"),
    };
    if let Some(reference) = object.get("$ref").and_then(Value::as_str) {
        if stack.contains(&reference) || stack.len() >= MAX_REF_HOPS {
            return None;
        }
        let Some(next) = reference.strip_prefix('#').and_then(|p| root.pointer(p)) else {
            return Some("its `$ref` does not resolve");
        };
        stack.push(reference);
        let verdict = untyped_reason(root, next, stack);
        stack.pop();
        return verdict;
    }
    if object.contains_key("const") || object.contains_key("enum") {
        return None;
    }
    if let Some(branches) = union_of(node).filter(|b| !b.is_empty()) {
        return branches
            .iter()
            .find_map(|b| untyped_reason(root, b, stack))
            .map(|_| "one of its alternatives accepts any value");
    }
    if let Some(Value::Array(parts)) = object.get("allOf")
        && !parts.is_empty()
    {
        return parts
            .iter()
            .all(|p| untyped_reason(root, p, stack).is_some())
            .then_some("it accepts any value");
    }
    let types = type_names(node);
    let is_object = types.contains(&"object") || object.contains_key("properties");
    let is_array = types.contains(&"array") || object.contains_key("items");
    if types.is_empty() && !is_object && !is_array {
        return Some("it has no type");
    }
    if is_object && !object.contains_key("properties") {
        match object.get("additionalProperties") {
            None | Some(Value::Bool(true)) => return Some("an object with no declared fields"),
            Some(values) if untyped_reason(root, values, stack).is_some() => {
                return Some("a map of untyped values");
            }
            Some(_) => {}
        }
    }
    if is_array {
        let tuple = object.get("prefixItems").and_then(Value::as_array);
        match object.get("items") {
            None if tuple.is_some_and(|t| !t.is_empty()) => {
                if tuple
                    .into_iter()
                    .flatten()
                    .any(|item| untyped_reason(root, item, stack).is_some())
                {
                    return Some("a tuple with an untyped item");
                }
            }
            None => return Some("an array with no item type"),
            Some(items) if untyped_reason(root, items, stack).is_some() => {
                return Some("an array of untyped items");
            }
            Some(_) => {}
        }
    }
    None
}

fn find_opaque<'a>(root: &'a Value, node: &'a Value, depth: usize) -> Option<&'a Value> {
    if depth > 8 {
        return None;
    }
    if let Some(reason) = node.get(OPAQUE_ANNOTATION) {
        return Some(reason);
    }
    let resolved = deref(root, node);
    if let Some(reason) = resolved.get(OPAQUE_ANNOTATION) {
        return Some(reason);
    }
    ["items", "additionalProperties"]
        .iter()
        .filter_map(|k| resolved.get(*k))
        .find_map(|child| find_opaque(root, child, depth + 1))
}

fn flatten<'a>(root: &'a Value, branch: &'a Value, out: &mut Vec<&'a Value>, depth: usize) {
    let resolved = deref(root, branch);
    match union_of(resolved) {
        Some(inner) if depth < 8 && !is_object_schema(resolved) => {
            for b in inner.iter().filter(|b| !is_null_branch(b)) {
                flatten(root, b, out, depth + 1);
            }
        }
        _ => out.push(resolved),
    }
}

fn const_tagged(objects: &[&Value]) -> Result<(), String> {
    let Some(first) = objects.first().and_then(|o| properties(o)) else {
        return Err("an object branch declares no properties".to_string());
    };
    let tagged = first.iter().any(|(key, tag)| {
        let mut seen = Vec::new();
        tag.get("const").is_some()
            && objects.iter().all(|o| {
                let tag = properties(o)
                    .and_then(|p| p.get(key))
                    .and_then(|t| t.get("const"));
                match tag {
                    Some(c) if !seen.contains(&c) => {
                        seen.push(c);
                        true
                    }
                    _ => false,
                }
            })
    });
    if tagged {
        Ok(())
    } else {
        Err("the object branches share no `const` property with a distinct value each".to_string())
    }
}

fn external(branches: &[&Value], objects: &[&Value]) -> Result<(), String> {
    let mut keys = Vec::new();
    for object in objects {
        let props = properties(object).filter(|p| p.len() == 1);
        let Some(key) = props.and_then(|p| p.keys().next()) else {
            return Err("an object branch does not have exactly one property".to_string());
        };
        if keys.contains(&key) {
            return Err(format!("two branches use the key `{key}`"));
        }
        keys.push(key);
    }
    let strings = branches
        .iter()
        .filter(|b| !is_object_schema(b))
        .all(|b| scalar_classes(b).is_some_and(|c| c == ["string"]));
    if strings {
        Ok(())
    } else {
        Err("a branch is neither an object nor a string".to_string())
    }
}

fn keyed(key: &str, branches: &[&Value], objects: &[&Value]) -> Result<(), String> {
    if key.is_empty() {
        return Err("no key is named".to_string());
    }
    if branches.len() != objects.len() {
        return Err("a branch is not an object".to_string());
    }
    let (with, rest): (Vec<&Value>, Vec<&Value>) = objects
        .iter()
        .copied()
        .partition(|o| properties(o).is_some_and(|p| p.contains_key(key)));
    let [selected] = with.as_slice() else {
        return Err(format!(
            "{} branches declare `{key}`, expected exactly one",
            with.len()
        ));
    };
    let required = selected
        .get("required")
        .and_then(Value::as_array)
        .is_some_and(|r| r.iter().any(|v| v.as_str() == Some(key)));
    if !required {
        return Err(format!(
            "the branch that declares `{key}` does not require it"
        ));
    }
    if rest.is_empty() {
        return Ok(());
    }
    const_tagged(&rest).map_err(|why| format!("of the other branches, {why}"))
}

fn scalar_classes(node: &Value) -> Option<Vec<&'static str>> {
    let class = |t: &str| match t {
        "integer" | "number" => Some("number"),
        "string" => Some("string"),
        "boolean" => Some("boolean"),
        "array" => Some("array"),
        "object" => Some("object"),
        "null" => Some("null"),
        _ => None,
    };
    let of_value = |v: &Value| match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    };
    let mut classes: Vec<&'static str> = type_names(node).into_iter().filter_map(class).collect();
    if classes.is_empty() {
        if let Some(c) = node.get("const") {
            classes.push(of_value(c));
        } else if let Some(Value::Array(values)) = node.get("enum") {
            classes.extend(values.iter().map(of_value));
        } else if properties(node).is_some() {
            classes.push("object");
        }
    }
    classes.sort_unstable();
    classes.dedup();
    (!classes.is_empty()).then_some(classes)
}

fn by_type(branches: &[&Value]) -> Result<(), String> {
    let mut seen: Vec<&'static str> = Vec::new();
    for (i, branch) in branches.iter().enumerate() {
        let Some(classes) = scalar_classes(branch) else {
            return Err(format!("branch {i} declares no JSON type"));
        };
        if let Some(shared) = classes.iter().find(|c| seen.contains(c)) {
            return Err(format!("two branches accept a JSON {shared}"));
        }
        seen.extend(classes);
    }
    Ok(())
}

fn duration_units(name: &str) -> Option<&'static [&'static str]> {
    let last = name.rsplit('_').next().unwrap_or(name);
    if let Some((_, units)) = UNIT_SUFFIXES
        .iter()
        .find(|(suffix, _)| *suffix == last && name.len() > last.len())
    {
        return Some(units);
    }
    DURATION_WORDS.contains(&last).then_some(DURATION_UNITS)
}

fn is_numeric(root: &Value, node: &Value, depth: usize) -> bool {
    let resolved = deref(root, node);
    let types = type_names(resolved);
    if types.contains(&"integer") || types.contains(&"number") {
        return true;
    }
    depth < 4
        && union_of(resolved)
            .is_some_and(|branches| branches.iter().any(|b| is_numeric(root, b, depth + 1)))
}

fn code_spans(text: &str) -> Vec<(usize, usize)> {
    let ticks: Vec<usize> = text.match_indices('`').map(|(i, _)| i).collect();
    ticks
        .as_chunks::<2>()
        .0
        .iter()
        .map(|[open, close]| (open + 1, *close))
        .collect()
}

fn is_identifier(text: &str) -> bool {
    text.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn lists_values(description: &str) -> bool {
    let spans = code_spans(description);
    let identifier = |&(start, end): &(usize, usize)| is_identifier(&description[start..end]);
    let lower = description.to_ascii_lowercase();
    let led = ENUM_LEADS.iter().any(|lead| {
        lower.match_indices(*lead).any(|(at, _)| {
            let rest = &lower[at..];
            let end = at
                + [". ", ".\n", "\n\n"]
                    .iter()
                    .filter_map(|stop| rest.find(*stop))
                    .min()
                    .unwrap_or(rest.len());
            spans
                .iter()
                .filter(|s| s.0 > at && s.1 <= end && identifier(s))
                .count()
                >= 2
        })
    });
    if led {
        return true;
    }
    if ["e.g.", "…", "..."].iter().any(|m| description.contains(m)) {
        return false;
    }
    let mut run = 0usize;
    let mut previous: Option<(usize, usize)> = None;
    for span in &spans {
        let joined = previous
            .is_some_and(|p| ENUM_JOINERS.contains(&description[p.1 + 1..span.0 - 1].trim()));
        run = match (identifier(span), joined) {
            (true, true) => run + 1,
            (true, false) => 1,
            (false, _) => 0,
        };
        if run >= 3 {
            return true;
        }
        previous = identifier(span).then_some(*span);
    }
    false
}

#[cfg(test)]
mod tests;
