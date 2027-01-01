//! The fired event (`TriggerEvent`) and pure derivations from it:
//! `${trigger.*}` text substitution, the deterministic idempotency key, and the
//! auto run-labels. No IO.

use std::collections::BTreeMap;

/// A concrete event that fired a trigger.
#[derive(Debug, Clone)]
pub enum TriggerEvent {
    Object {
        bucket: String,
        key: String,
        size: u64,
        last_modified: String, // RFC3339
        /// The object's ETag, when the store reports one: two rewrites of one
        /// object within one timestamp tick differ by it.
        etag: Option<String>,
        /// The shape of the idempotency key: `1` is the original
        /// (bucket, key, time), `2` adds the ETag. Chosen when the event is
        /// built, from what every live member understands.
        key_v: u8,
    },
    /// One poll-cycle's worth of new objects (batch mode).
    ObjectBatch {
        bucket: String,
        count: usize,
        /// Max last_modified seen this batch (for the idempotency key).
        watermark: String,
        /// A digest of the batch's members (key, time and ETag of each).
        digest: String,
        /// The shape of the idempotency key (see [`TriggerEvent::Object`]):
        /// `2` keys on the digest of what the batch holds.
        key_v: u8,
    },
    Webhook {
        method: String,
        body: String,
        headers: BTreeMap<String, String>, // lowercased header names
        query: BTreeMap<String, String>,
        /// Pre-resolved idempotency key (dedupe header value or a UUID).
        idem: String,
    },
    QueueDepth {
        queue: String,
        depth: u64,
        /// Rising-edge ordinal (so re-arm + re-cross → distinct run).
        edge: u64,
    },
    /// Watched datasets were updated by completed runs (#1184). Everything
    /// here is fixed in the trigger's stored state before the fire, so every
    /// replica builds the same event.
    DatasetUpdated {
        /// The idempotency key: `trig:<name>:<epoch>:<gen>` (a tenant's fire
        /// appends `:<tenant>` at the fire path).
        key: String,
        /// The runs whose updates this fire consumes, newest update first.
        upstream_runs: Vec<String>,
        /// The datasets the fire covers (catalog ids).
        dataset_ids: Vec<String>,
        /// The one dataset's URI when the fire covers exactly one.
        dataset_uri: Option<String>,
        /// Records the consumed updates wrote, summed.
        records: u64,
        /// The fire's chain depth: 1 + the deepest consumed update's.
        depth: u32,
    },
}

impl TriggerEvent {
    pub fn type_label(&self) -> &'static str {
        match self {
            TriggerEvent::Object { .. } | TriggerEvent::ObjectBatch { .. } => "object_arrival",
            TriggerEvent::Webhook { .. } => "webhook",
            TriggerEvent::QueueDepth { .. } => "queue_depth",
            TriggerEvent::DatasetUpdated { .. } => "dataset_updated",
        }
    }

    /// Map `${trigger.<token>}` → value. `fired_at` is supplied by the caller
    /// (so this stays pure / clock-free).
    fn lookup(&self, token: &str, name: &str, fired_at: &str) -> Option<String> {
        match token {
            "name" => return Some(name.to_string()),
            "type" => return Some(self.type_label().to_string()),
            "fired_at" => return Some(fired_at.to_string()),
            _ => {}
        }
        match self {
            TriggerEvent::Object {
                bucket,
                key,
                size,
                last_modified,
                ..
            } => match token {
                "object_key" => Some(key.clone()),
                "bucket" => Some(bucket.clone()),
                "size" => Some(size.to_string()),
                "last_modified" => Some(last_modified.clone()),
                _ => None,
            },
            TriggerEvent::ObjectBatch { bucket, count, .. } => match token {
                "bucket" => Some(bucket.clone()),
                "object_count" => Some(count.to_string()),
                _ => None,
            },
            TriggerEvent::Webhook {
                method,
                body,
                headers,
                query,
                ..
            } => {
                // HTTP header names are case-insensitive (looked up lowercased); URI query
                // keys are case-sensitive per the URI spec and matched verbatim.
                if let Some(h) = token.strip_prefix("header.") {
                    return headers.get(&h.to_ascii_lowercase()).cloned();
                }
                if let Some(q) = token.strip_prefix("query.") {
                    return query.get(q).cloned();
                }
                match token {
                    "method" => Some(method.clone()),
                    "body" => Some(body.clone()),
                    _ => None,
                }
            }
            TriggerEvent::QueueDepth { queue, depth, .. } => match token {
                "queue" => Some(queue.clone()),
                "depth" => Some(depth.to_string()),
                _ => None,
            },
            TriggerEvent::DatasetUpdated {
                upstream_runs,
                dataset_ids,
                dataset_uri,
                records,
                depth,
                ..
            } => match token {
                "upstream_run" => upstream_runs.first().cloned(),
                "upstream_runs" => Some(upstream_runs.join(",")),
                "dataset_ids" => Some(dataset_ids.join(",")),
                "dataset_uri" => dataset_uri.clone(),
                "records" => Some(records.to_string()),
                "depth" => Some(depth.to_string()),
                _ => None,
            },
        }
    }
}

/// Substitute every `${trigger.<token>}` in a config document. The document is
/// parsed and each string scalar is substituted on its own with the raw value,
/// so a token inside a quoted or longer scalar stays a single string with no
/// quotes added, and a value holding `:`, quotes or newlines cannot change the
/// document's shape. An unknown token is an error (never silently passed
/// through). Returns the re-rendered document.
pub fn substitute(
    text: &str,
    event: &TriggerEvent,
    name: &str,
    fired_at: &str,
) -> Result<String, String> {
    substitute_tracked(text, event, name, fired_at)
        .map(|s| s.text)
        .map_err(|e| e.message)
}

/// Why a substitution failed, and whether the event's sender caused it (a
/// value it sent is refused where the config places it, or a header or
/// query value the config needs is missing) rather than the trigger's own
/// configuration (a malformed document, a token the trigger never has).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubstituteError {
    pub message: String,
    pub by_sender: bool,
}

impl SubstituteError {
    fn config(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            by_sender: false,
        }
    }
}

impl std::fmt::Display for SubstituteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// A value the event's sender chose (a webhook body, header or query value,
/// an object key) and where it landed in the config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventValue {
    /// The token, e.g. `body` or `object_key`.
    pub token: String,
    pub value: String,
    /// Whether the value starts its scalar (it decides what kind of path or
    /// URL the scalar is).
    pub leads: bool,
}

/// A substituted config and the sender-chosen values it now carries, for the
/// caller to check against the server's reference policy.
#[derive(Debug, Clone, Default)]
pub struct Substitution {
    pub text: String,
    pub event_values: Vec<EventValue>,
    /// Where in the substituted document each sender-chosen value landed:
    /// the scalar holding it, under the name `trigger:<token>`
    /// ([`trigger_field_name`]).
    pub caller_fields: crate::params::CallerFields,
}

/// The name a sender-chosen `${trigger.<token>}` value is recorded under in
/// [`Substitution::caller_fields`].
pub fn trigger_field_name(token: &str) -> String {
    format!("trigger:{token}")
}

/// [`substitute`], also returning the sender-chosen values it placed.
pub fn substitute_tracked(
    text: &str,
    event: &TriggerEvent,
    name: &str,
    fired_at: &str,
) -> Result<Substitution, SubstituteError> {
    if !text.contains("${trigger.") {
        return Ok(Substitution {
            text: text.to_string(),
            ..Default::default()
        });
    }
    let mut doc: crate::yaml::Value = crate::yaml::from_str(text)
        .map_err(|e| SubstituteError::config(format!("pipeline config is not valid YAML: {e}")))?;
    let mut event_values = Vec::new();
    let mut caller_fields = crate::params::CallerFields::default();
    let root = doc.clone();
    let mut walk = Walk {
        event,
        name,
        fired_at,
        root: &root,
        seen: &mut event_values,
        fields: &mut caller_fields,
    };
    walk.value(&mut doc, None, "", &Scope::Unknown)?;
    let text = crate::yaml::to_string(&doc)
        .map_err(|e| SubstituteError::config(format!("re-rendering pipeline config: {e}")))?;
    Ok(Substitution {
        text,
        event_values,
        caller_fields,
    })
}

/// The top-level fields of a connector or transform kind that hold a SQL
/// statement and that name a path or URL, read from its config schema
/// (`x-faucet-sql`, `x-faucet-resource`), so a plugin is judged like a
/// built-in.
#[derive(Debug, Default)]
struct KindFields {
    sql: std::collections::BTreeSet<String>,
    resources: std::collections::BTreeSet<String>,
}

fn kind_fields(kind: &str) -> std::sync::Arc<KindFields> {
    type Cache = std::sync::RwLock<std::collections::HashMap<String, std::sync::Arc<KindFields>>>;
    static CACHE: std::sync::OnceLock<Cache> = std::sync::OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    if let Some(hit) = cache.read().ok().and_then(|c| c.get(kind).cloned()) {
        return hit;
    }
    let mut fields = KindFields::default();
    let schemas = [
        crate::registry::source_schema(kind).ok(),
        crate::registry::sink_schema(kind).ok(),
        crate::transforms::transform_schema(kind).ok(),
    ];
    for schema in schemas.iter().flatten() {
        fields.sql.extend(faucet_core::resolve::sql_fields(schema));
        fields.resources.extend(
            faucet_core::resolve::annotated_fields(schema)
                .into_iter()
                .filter(|(path, kind)| {
                    !path.contains(['.', '[', '{'])
                        && *kind != faucet_core::resolve::ResourceKind::Command
                })
                .map(|(path, _)| path),
        );
    }
    let fields = std::sync::Arc::new(fields);
    // An unknown kind (a name a sender chose) is not cached (#1190, SERVE-CORE-L1).
    if schemas.iter().any(Option::is_some)
        && let Ok(mut c) = cache.write()
    {
        c.insert(kind.to_string(), std::sync::Arc::clone(&fields));
    }
    fields
}

/// What the walk knows about the node it is at.
#[derive(Clone)]
enum Scope {
    /// Outside any connector or transform the walk could name.
    Unknown,
    /// The config object of a known kind: its children are its fields.
    Object(std::sync::Arc<KindFields>),
    /// A direct field of a known kind's config.
    Field(std::sync::Arc<KindFields>),
    /// Nested below a known kind's top-level fields.
    Inside,
}

/// What a scalar's placement says about the value landing in it.
#[derive(Clone, Copy)]
enum Landing {
    /// The kind's schema says it: whether the field is a SQL statement, and
    /// whether it names a path or URL.
    Known { sql: bool, path: bool },
    /// No kind to ask: judged by the key's name and the value's shape.
    Unknown,
}

struct Walk<'a> {
    event: &'a TriggerEvent,
    name: &'a str,
    fired_at: &'a str,
    root: &'a crate::yaml::Value,
    seen: &'a mut Vec<EventValue>,
    fields: &'a mut crate::params::CallerFields,
}

impl Walk<'_> {
    fn value(
        &mut self,
        v: &mut crate::yaml::Value,
        key: Option<&str>,
        ptr: &str,
        scope: &Scope,
    ) -> Result<(), SubstituteError> {
        match v {
            crate::yaml::Value::String(s) if s.contains("${trigger.") => {
                let before = self.seen.len();
                let lone = s.starts_with("${trigger.") && s.find('}') == Some(s.len() - 1);
                let landing = match scope {
                    Scope::Unknown => Landing::Unknown,
                    Scope::Field(f) => Landing::Known {
                        sql: key.is_some_and(|k| f.sql.contains(k)),
                        path: key.is_some_and(|k| f.resources.contains(k)),
                    },
                    Scope::Object(_) | Scope::Inside => Landing::Known {
                        sql: false,
                        path: false,
                    },
                };
                *s = substitute_with(
                    s,
                    self.event,
                    self.name,
                    self.fired_at,
                    Some(Placement {
                        key,
                        landing,
                        seen: self.seen,
                        escape: true,
                    }),
                )?;
                let how = if lone {
                    crate::params::caller::Wrote::Whole
                } else {
                    crate::params::caller::Wrote::Part
                };
                for ev in &self.seen[before..] {
                    let name = trigger_field_name(&ev.token);
                    self.fields.insert_as(ptr, name.clone(), how);
                    self.fields.add_text(name, ev.value.clone());
                }
            }
            crate::yaml::Value::Sequence(items) => {
                for (i, item) in items.iter_mut().enumerate() {
                    self.value(item, key, &format!("{ptr}/{i}"), scope)?;
                }
            }
            crate::yaml::Value::Mapping(map) => {
                let kind = mapping_kind(map, key, self.root);
                for (k, item) in map.iter_mut() {
                    let child = match (&kind, scope) {
                        (Some(kind), _) => {
                            let f = kind_fields(kind);
                            if k.as_str() == Some("config") {
                                Scope::Object(f)
                            } else {
                                Scope::Field(f)
                            }
                        }
                        (None, Scope::Object(f)) => Scope::Field(std::sync::Arc::clone(f)),
                        (None, Scope::Unknown) => Scope::Unknown,
                        (None, _) => Scope::Inside,
                    };
                    // A non-string key is recorded at its mapping (errs wide).
                    let at = match k.as_str() {
                        Some(k) => crate::params::caller::child(ptr, k),
                        None => ptr.to_string(),
                    };
                    self.value(item, k.as_str(), &at, &child)?;
                }
            }
            crate::yaml::Value::Tagged(tagged) => {
                self.value(&mut tagged.value, key, ptr, scope)?;
            }
            _ => {}
        }
        Ok(())
    }
}

/// The connector or transform kind a mapping configures: its own `type`, or
/// — for a matrix row's `source:` / `sink:` override — the `type` of the
/// template its `ref` (else the default template) names.
fn mapping_kind(
    map: &crate::yaml::Mapping,
    key: Option<&str>,
    root: &crate::yaml::Value,
) -> Option<String> {
    if let Some(t) = map.get("type").and_then(crate::yaml::Value::as_str) {
        return Some(t.to_string());
    }
    let side = match key {
        Some("source") => "source",
        Some("sink") => "sink",
        _ => return None,
    };
    let pipeline = root.get("pipeline")?;
    let named = pipeline.get(format!("{side}s"));
    let template = match map.get("ref").and_then(crate::yaml::Value::as_str) {
        Some(r) => named.and_then(|n| n.get(r)),
        None => pipeline
            .get(side)
            .or_else(|| named.and_then(|n| n.get("default"))),
    }?;
    template
        .get("type")
        .and_then(crate::yaml::Value::as_str)
        .map(str::to_string)
}

/// Substitute every `${trigger.<token>}` in one string with the raw value.
pub fn substitute_plain(
    text: &str,
    event: &TriggerEvent,
    name: &str,
    fired_at: &str,
) -> Result<String, String> {
    substitute_with(text, event, name, fired_at, None).map_err(|e| e.message)
}

/// Substitute every `${trigger.<token>}` in a template trigger's param
/// `param`, checking each sender-chosen value as config substitution does.
/// Where the template places the param is not known here, so the value is
/// judged by the param's name and its own shape: no `..` segment in a value
/// that reads as a path, no whole statement for a param named like one, and
/// the returned values go through the caller reference policy.
pub fn substitute_param(
    text: &str,
    param: &str,
    event: &TriggerEvent,
    name: &str,
    fired_at: &str,
) -> Result<Substitution, SubstituteError> {
    let mut event_values = Vec::new();
    let text = substitute_with(
        text,
        event,
        name,
        fired_at,
        Some(Placement {
            key: Some(param),
            landing: Landing::Unknown,
            seen: &mut event_values,
            escape: false,
        }),
    )?;
    Ok(Substitution {
        text,
        event_values,
        ..Default::default()
    })
}

/// Where a config substitution lands: the mapping key of the scalar, and the
/// sender-chosen values placed so far.
struct Placement<'a> {
    key: Option<&'a str>,
    landing: Landing,
    seen: &'a mut Vec<EventValue>,
    /// Write `${` in a value as `$${` (a config document goes through the
    /// interpolation pass next; a template param does not).
    escape: bool,
}

/// Keys that may hold a statement, for a scalar outside any connector or
/// transform the walk could name.
const SQL_KEYS: &[&str] = &["query", "sql", "statement", "where", "filter"];

/// Whether the field a value lands in runs it as a statement.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Statement {
    No,
    /// The kind's schema marks the field as SQL.
    Sql,
    /// No kind to ask, and the key's name is one a statement often has.
    Maybe,
}

/// Whether `token` takes its value from the event's sender rather than the
/// trigger's own configuration.
fn sender_chosen(event: &TriggerEvent, token: &str) -> bool {
    match event {
        TriggerEvent::Object { .. } => token == "object_key",
        TriggerEvent::Webhook { .. } => {
            token == "body" || token.starts_with("header.") || token.starts_with("query.")
        }
        // The URI is the writer's own config text: another run's author chose
        // it, so it is screened like an object key.
        TriggerEvent::DatasetUpdated { .. } => token == "dataset_uri",
        _ => false,
    }
}

/// With a [`Placement`] (a config document), each `${` an event value carries
/// is written as `$${`, so the interpolation pass the config goes through
/// next keeps it literal instead of resolving a directive the event's author
/// smuggled in, and a sender-chosen value is checked against where it lands.
fn substitute_with(
    text: &str,
    event: &TriggerEvent,
    name: &str,
    fired_at: &str,
    mut placement: Option<Placement<'_>>,
) -> Result<String, SubstituteError> {
    let statement = match placement.as_ref() {
        None => Statement::No,
        Some(Placement {
            landing: Landing::Known { sql, .. },
            ..
        }) => {
            if *sql {
                Statement::Sql
            } else {
                Statement::No
            }
        }
        Some(Placement {
            landing: Landing::Unknown,
            key,
            ..
        }) => {
            if key.is_some_and(|k| SQL_KEYS.contains(&k.to_ascii_lowercase().as_str())) {
                Statement::Maybe
            } else {
                Statement::No
            }
        }
    };
    let sql = statement != Statement::No;
    // A scalar with no whitespace or quotes around its tokens is a path, a URL
    // or a name; anything else (a query, free text) is treated as text a
    // quote or `;` could rewrite.
    let free_text = sql
        || without_tokens(text)
            .chars()
            .any(|c| c.is_whitespace() || "'\"`".contains(c));
    let url = placement.is_some() && is_http_url(text);
    let mut out = String::with_capacity(text.len());
    let mut baseline = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${trigger.") {
        out.push_str(&rest[..start]);
        baseline.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            return Err(SubstituteError::config("unterminated `${trigger.…}` token"));
        };
        let token = &after[8..end];
        let leads = out.is_empty() && start == 0;
        // The value is the whole scalar: it lands as one string and cannot
        // reach the text around it.
        let whole = leads && after[end + 1..].is_empty();
        let Some(v) = event.lookup(token, name, fired_at) else {
            // A header or query value the request did not carry is the
            // sender's to supply; any other unknown token is the config's.
            return Err(SubstituteError {
                message: format!(
                    "unknown `${{trigger.{token}}}` token for {} trigger '{name}'",
                    event.type_label()
                ),
                by_sender: sender_chosen(event, token),
            });
        };
        match placement.as_mut() {
            Some(p) => {
                if sender_chosen(event, token) {
                    // A whole value is checked for `..` only where it names a
                    // path or URL: a body parsed as data may hold the text.
                    let path_field = match p.landing {
                        Landing::Known { path, .. } => path,
                        Landing::Unknown => {
                            !v.chars().any(char::is_whitespace)
                                && !v.trim_start().starts_with(['{', '['])
                        }
                    };
                    let spliced = (!whole)
                        .then(|| {
                            crate::params::bind::embedded_splice_refusal(
                                &v,
                                text,
                                &rest[start..start + 2 + end + 1],
                                sql,
                                url,
                            )
                        })
                        .flatten();
                    if let Some(why) =
                        placement_refusal(&v, &out, whole, statement, p.key, path_field, free_text)
                            .or(spliced)
                    {
                        return Err(SubstituteError {
                            message: format!(
                                "the `${{trigger.{token}}}` value {why}; the event was not run"
                            ),
                            by_sender: true,
                        });
                    }
                    p.seen.push(EventValue {
                        token: token.to_string(),
                        value: v.clone(),
                        leads,
                    });
                }
                if p.escape {
                    out.push_str(&v.replace("${", "$${"));
                } else {
                    out.push_str(&v);
                }
            }
            None => out.push_str(&v),
        }
        baseline.push('_');
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    baseline.push_str(rest);
    if placement.as_ref().is_some_and(|p| p.escape)
        && crate::params::bind::assembles_directive(&baseline, &out)
    {
        return Err(SubstituteError {
            message: "the `${trigger.…}` values combine with the text around them into an \
                      interpolation directive (`${…}`); event values are literal data and may \
                      not assemble one, so the event was not run"
                .into(),
            by_sender: true,
        });
    }
    Ok(out)
}

/// Whether a scalar is an `http://` / `https://` URL.
fn is_http_url(text: &str) -> bool {
    let t = text.trim_start().to_ascii_lowercase();
    t.starts_with("http://") || t.starts_with("https://")
}

/// `text` with its `${trigger.…}` tokens removed.
fn without_tokens(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${trigger.") {
        out.push_str(&rest[..start]);
        match rest[start..].find('}') {
            Some(end) => rest = &rest[start + end + 1..],
            None => return out,
        }
    }
    out.push_str(rest);
    out
}

/// Why a sender-chosen value may not land where it does, if it may not. `before`
/// is the scalar's text ahead of the value; `path_field` says whether a whole
/// value lands in a field naming a path or URL.
fn placement_refusal(
    v: &str,
    before: &str,
    whole: bool,
    statement: Statement,
    key: Option<&str>,
    path_field: bool,
    free_text: bool,
) -> Option<String> {
    // A whole value cannot reach the text around it; one that names a path
    // still may not climb directories.
    if !whole && v.chars().any(char::is_control) {
        return Some("contains a control character".into());
    }
    let path_like = !whole || path_field;
    if path_like && v.split(['/', '\\']).any(|seg| seg == "..") {
        return Some(
            "contains a `..` path segment, which could climb out of the directory the config names"
                .into(),
        );
    }
    if whole {
        match statement {
            Statement::Sql => {
                return Some(
                    "would be a whole SQL statement; splice it into a query the config writes \
                     instead"
                        .into(),
                );
            }
            Statement::Maybe => {
                return Some(format!(
                    "would be the whole `{}` value, which may be a statement the connector runs; \
                     splice it into one the config writes instead",
                    key.unwrap_or_default()
                ));
            }
            Statement::No => {}
        }
    }
    if !whole
        && free_text
        && let Some(c) = v.chars().find(|c| ['\'', '"', '`', ';', '\\'].contains(c))
    {
        return Some(format!(
            "contains `{c}`, and the config splices it into a longer string (a query, free \
             text), where it could change the meaning of the text around it; use the token as \
             a whole value"
        ));
    }
    if let Some(i) = before.rfind("://")
        && !before[i + 3..].contains(['/', '?', '#'])
        && !v
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-')
    {
        return Some(
            "would be part of a URL's host and holds characters a host name cannot".into(),
        );
    }
    None
}

/// Deterministic idempotency key for the event (see spec §9).
pub fn idempotency_key(name: &str, event: &TriggerEvent) -> String {
    cap_key(name, derived_key(name, event))
}

/// The longest derived key left as written; a longer one is replaced by the
/// SHA-256 of the whole key (#1190, SERVE-CORE-L25), so it still names the
/// same event, fits the stored key cap, and every key shorter than this stays
/// byte-identical with the ones an older release stored.
const MAX_DERIVED_KEY_BYTES: usize = 1800;

fn cap_key(name: &str, key: String) -> String {
    if key.len() <= MAX_DERIVED_KEY_BYTES {
        return key;
    }
    use sha2::{Digest, Sha256};
    let hex: String = Sha256::digest(key.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("trig:{name}:~{hex}")
}

fn derived_key(name: &str, event: &TriggerEvent) -> String {
    match event {
        TriggerEvent::Object {
            bucket,
            key,
            last_modified,
            etag,
            key_v,
            ..
        } => {
            if *key_v >= 2 {
                // A rewrite with the same timestamp but another ETag is
                // another event (#1168, CORE-R21).
                format!(
                    "trig:{name}:{bucket}:{key}:{last_modified}:{}",
                    etag.as_deref().unwrap_or("")
                )
            } else {
                format!("trig:{name}:{bucket}:{key}:{last_modified}")
            }
        }
        TriggerEvent::ObjectBatch {
            watermark,
            digest,
            key_v,
            ..
        } => {
            if *key_v >= 2 {
                // Two listings with the same newest time but different
                // members are different batches.
                format!("trig:{name}:{watermark}:{digest}")
            } else {
                format!("trig:{name}:{watermark}")
            }
        }
        TriggerEvent::Webhook { idem, .. } => format!("trig:{name}:{idem}"),
        TriggerEvent::QueueDepth { edge, .. } => format!("trig:{name}:edge:{edge}"),
        TriggerEvent::DatasetUpdated { key, .. } => key.clone(),
    }
}

/// The version-1 key of an event built with a version-2 key, claimed beside it
/// so a peer still deriving version-1 keys cannot fire the same event a second
/// time (#1168, CORE-R21). `None` for events keyed the original way.
pub fn legacy_key(name: &str, event: &TriggerEvent) -> Option<String> {
    legacy_key_uncapped(name, event).map(|k| cap_key(name, k))
}

fn legacy_key_uncapped(name: &str, event: &TriggerEvent) -> Option<String> {
    match event {
        TriggerEvent::Object {
            bucket,
            key,
            last_modified,
            key_v,
            ..
        } if *key_v >= 2 => Some(format!("trig:{name}:{bucket}:{key}:{last_modified}")),
        TriggerEvent::ObjectBatch {
            watermark, key_v, ..
        } if *key_v >= 2 => Some(format!("trig:{name}:{watermark}")),
        _ => None,
    }
}

/// Auto labels attached to the enqueued run (low-cardinality by construction).
pub fn labels(name: &str, event: &TriggerEvent) -> BTreeMap<String, String> {
    let mut m = BTreeMap::new();
    m.insert("faucet.trigger.name".into(), name.to_string());
    m.insert("faucet.trigger.type".into(), event.type_label().to_string());
    match event {
        TriggerEvent::Object { bucket, key, .. } => {
            m.insert("faucet.trigger.bucket".into(), bucket.clone());
            m.insert(
                "faucet.trigger.object_key".into(),
                crate::serve::history::labels::clamp_value(key),
            );
        }
        TriggerEvent::ObjectBatch { bucket, count, .. } => {
            m.insert("faucet.trigger.bucket".into(), bucket.clone());
            m.insert("faucet.trigger.object_count".into(), count.to_string());
        }
        TriggerEvent::QueueDepth { queue, depth, .. } => {
            m.insert("faucet.trigger.queue".into(), queue.clone());
            m.insert("faucet.trigger.depth".into(), depth.to_string());
        }
        TriggerEvent::Webhook { method, .. } => {
            m.insert("faucet.trigger.method".into(), method.clone());
        }
        TriggerEvent::DatasetUpdated {
            upstream_runs,
            dataset_ids,
            depth,
            ..
        } => {
            use crate::serve::history::labels::clamp_value;
            // The newest upstream run only, never truncated: the full list is
            // `RunRecord.upstream_runs`.
            m.insert(
                "trigger_upstream_run".into(),
                clamp_value(upstream_runs.first().map(String::as_str).unwrap_or("")),
            );
            m.insert(
                "trigger_upstream_dataset".into(),
                clamp_value(&dataset_ids.join(",")),
            );
            m.insert("trigger_depth".into(), depth.to_string());
        }
    }
    m
}

/// Render a `{field}` run-name template against trigger fields.
pub fn render_name(template: &str, event: &TriggerEvent, name: &str, fired_at: &str) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        out.push_str(&rest[..start]);
        let after = &rest[start + 1..];
        if let Some(end) = after.find('}') {
            let token = &after[..end];
            out.push_str(&event.lookup(token, name, fired_at).unwrap_or_default());
            rest = &after[end + 1..];
        } else {
            out.push('{');
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_long_derived_key_is_hashed_and_a_short_one_is_unchanged() {
        let long = "k".repeat(4000);
        let e = TriggerEvent::Webhook {
            idem: long.clone(),
            body: String::new(),
            headers: Default::default(),
            query: Default::default(),
            method: "POST".into(),
        };
        let key = idempotency_key("hook", &e);
        assert!(key.len() < 100 && key.starts_with("trig:hook:~"), "{key}");
        assert_eq!(key, idempotency_key("hook", &e), "deterministic");
        let other = TriggerEvent::Webhook {
            idem: format!("{long}x"),
            body: String::new(),
            headers: Default::default(),
            query: Default::default(),
            method: "POST".into(),
        };
        assert_ne!(key, idempotency_key("hook", &other));
        let short = TriggerEvent::Webhook {
            idem: "abc".into(),
            body: String::new(),
            headers: Default::default(),
            query: Default::default(),
            method: "POST".into(),
        };
        assert_eq!(idempotency_key("hook", &short), "trig:hook:abc");
    }

    use super::*;

    /// An event value spliced into a longer config string may not carry text
    /// that could rewrite it (end a SQL literal, climb out of a directory); as
    /// a whole scalar it may.
    #[test]
    fn a_spliced_event_value_cannot_rewrite_the_text_around_it() {
        let obj = |key: &str| TriggerEvent::Object {
            bucket: "b".into(),
            key: key.into(),
            size: 1,
            last_modified: "t".into(),
            etag: None,
            key_v: 1,
        };
        let spliced = "query: \"SELECT * FROM t WHERE k = '${trigger.object_key}'\"\n";
        for bad in ["x' OR '1'='1", "a;b", "../../etc/passwd", "a\nb", "a\\b"] {
            let err = substitute(spliced, &obj(bad), "n", "f").unwrap_err();
            assert!(err.contains("trigger.object_key"), "{bad}: {err}");
        }
        let ok = substitute(spliced, &obj("incoming/2026-10-21.csv"), "n", "f").unwrap();
        assert!(ok.contains("k = 'incoming/2026-10-21.csv'"), "{ok}");
        // A whole-scalar value lands as one string, whatever it holds.
        let whole = substitute("key: ${trigger.object_key}\n", &obj("x' OR 1;"), "n", "f").unwrap();
        assert_eq!(parsed(&whole)["key"], "x' OR 1;");
        let path = substitute("path: out/${trigger.object_key}\n", &obj("../up"), "n", "f");
        assert!(path.is_err());
    }

    #[test]
    fn sender_values_are_recorded_where_they_land() {
        let hook = TriggerEvent::Webhook {
            method: "POST".into(),
            body: "b".into(),
            headers: [("x-host".to_string(), "h.example".to_string())].into(),
            query: Default::default(),
            idem: "i".into(),
        };
        let doc = "pipeline:\n  source:\n    config:\n      url: ${trigger.header.x-host}\n      \
                   tags: [\"a/${trigger.body}\", \"${trigger.name}\"]\n  a/b: ${trigger.body}\n\
                   1: ${trigger.body}\n";
        let sub = substitute_tracked(doc, &hook, "n", "f").unwrap();
        let f = &sub.caller_fields;
        assert!(f.only_trigger_values());
        let at = |p: &str| {
            f.iter()
                .find(|(ptr, _)| ptr.as_str() == p)
                .map(|(_, n)| n.iter().cloned().collect::<Vec<_>>())
                .unwrap_or_default()
        };
        assert_eq!(
            at("/pipeline/source/config/url"),
            vec!["trigger:header.x-host"]
        );
        assert_eq!(at("/pipeline/source/config/tags/0"), vec!["trigger:body"]);
        assert!(at("/pipeline/source/config/tags/1").is_empty());
        assert_eq!(at("/pipeline/a~1b"), vec!["trigger:body"]);
        let only = substitute_tracked(
            "url: ${trigger.header.x-host}\ntag: a/${trigger.body}\n",
            &hook,
            "n",
            "f",
        )
        .unwrap()
        .caller_fields;
        assert_eq!(
            only.shown("/url", "h.example").as_deref(),
            Some("h.example")
        );
        assert_eq!(only.shown("/tag", "a/b").as_deref(), Some("…b"));
        // A key that is not a string records its value at the mapping above.
        assert!(f.iter().any(|(p, _)| p.is_empty()));
        let none = substitute_tracked("a: ${trigger.name}\n", &hook, "n", "f").unwrap();
        assert!(none.caller_fields.is_empty());
    }

    /// A value placed in a path, a URL or a name may hold quotes and `;`
    /// (they cannot end anything there); one placed in a URL's host may hold
    /// only host-name characters; a whole SQL statement from the sender is
    /// refused (#934).
    #[test]
    fn a_sender_value_is_checked_against_where_it_lands() {
        let obj = |key: &str| TriggerEvent::Object {
            bucket: "b".into(),
            key: key.into(),
            size: 1,
            last_modified: "t".into(),
            etag: None,
            key_v: 1,
        };
        for doc in [
            "prefix: in/${trigger.object_key}\n",
            "path: \"s3://bucket/${trigger.object_key}\"\n",
        ] {
            let sub = substitute_tracked(doc, &obj("O'Brien;2026.csv"), "n", "f").unwrap();
            assert!(sub.text.contains("O'Brien;2026.csv"), "{}", sub.text);
            assert_eq!(
                sub.event_values,
                vec![EventValue {
                    token: "object_key".into(),
                    value: "O'Brien;2026.csv".into(),
                    leads: false,
                }]
            );
        }
        let hook = |h: &str| TriggerEvent::Webhook {
            method: "POST".into(),
            body: "SELECT 1".into(),
            headers: [("x-region".to_string(), h.to_string())].into(),
            query: Default::default(),
            idem: "i".into(),
        };
        let host = "url: \"https://${trigger.header.x-region}.api.example/v1\"\n";
        assert!(substitute(host, &hook("eu-1"), "n", "f").is_ok());
        for bad in ["internal.corp/x#", "a@b", "h:1"] {
            let err = substitute(host, &hook(bad), "n", "f").unwrap_err();
            assert!(err.contains("host"), "{bad}: {err}");
        }
        // Outside any connector the key's name is all there is to go on.
        let err = substitute("query: ${trigger.body}\n", &hook("x"), "n", "f").unwrap_err();
        assert!(err.contains("whole `query` value"), "{err}");
        // A value from the trigger's own configuration is not the sender's.
        let sub = substitute_tracked("b: ${trigger.bucket}/x\n", &obj("k"), "n", "f").unwrap();
        assert!(sub.event_values.is_empty());
        let sub = substitute_tracked("p: ${trigger.object_key}\n", &obj("/abs"), "n", "f").unwrap();
        assert!(sub.event_values[0].leads);
        assert_eq!(without_tokens("a${trigger.x}b${trigger.y"), "ab");
    }

    fn body_hook(body: &str) -> TriggerEvent {
        TriggerEvent::Webhook {
            method: "POST".into(),
            body: body.into(),
            headers: Default::default(),
            query: Default::default(),
            idem: "i".into(),
        }
    }

    /// A whole value is refused as a statement only in a field the
    /// connector's schema marks as SQL: a GraphQL document, a search or a
    /// document-store filter is not one (#934).
    #[cfg(all(
        feature = "source-postgres",
        feature = "source-graphql",
        feature = "source-elasticsearch",
        feature = "source-mongodb"
    ))]
    #[test]
    fn a_whole_value_is_a_statement_only_where_the_schema_says_sql() {
        let doc = |kind: &str, key: &str| {
            format!(
                "pipeline:\n  source:\n    type: {kind}\n    config:\n      {key}: ${{trigger.body}}\n"
            )
        };
        let gql = "{ orders(first: 10) { id } }";
        let sub = substitute(&doc("graphql", "query"), &body_hook(gql), "n", "f").unwrap();
        assert!(sub.contains("orders(first: 10)"), "{sub}");
        for (kind, key, body) in [
            ("elasticsearch", "query", r#"{"match":{"a":"b"}}"#),
            ("mongodb", "filter", r#"{"a":1}"#),
        ] {
            substitute(&doc(kind, key), &body_hook(body), "n", "f").unwrap();
        }
        let err =
            substitute(&doc("postgres", "query"), &body_hook("SELECT 1"), "n", "f").unwrap_err();
        assert!(err.contains("whole SQL statement"), "{err}");
        // A matrix row's override is judged by the template it selects.
        let row = "pipeline:\n  sources:\n    pg: {type: postgres, config: {query: x}}\n    gql: {type: graphql, config: {query: x}}\nmatrix:\n  - id: a\n    source: {ref: pg, config: {query: \"${trigger.body}\"}}\n";
        assert!(substitute(row, &body_hook("SELECT 1"), "n", "f").is_err());
        let row = row.replace("ref: pg", "ref: gql");
        substitute(&row, &body_hook(gql), "n", "f").unwrap();
        // Nested below a SQL source's top-level fields is not the statement.
        let nested = "pipeline:\n  source:\n    type: postgres\n    config:\n      replication:\n        query: ${trigger.body}\n";
        substitute(nested, &body_hook("SELECT 1"), "n", "f").unwrap();
    }

    /// A whole value is checked for a `..` segment only where it names a
    /// path or URL; a body parsed as data may hold the text (#934).
    #[cfg(feature = "source-csv")]
    #[test]
    fn a_whole_value_is_checked_for_dot_dot_only_where_it_names_a_path() {
        let json = r#"{"u":"a/../b","v":".."}"#;
        // Outside any connector: compact JSON is not a path.
        let sub = substitute("payload: ${trigger.body}\n", &body_hook(json), "n", "f").unwrap();
        assert_eq!(parsed(&sub)["payload"], json);
        let err = substitute("p: ${trigger.body}\n", &body_hook("a/../b"), "n", "f").unwrap_err();
        assert!(err.contains("`..`"), "{err}");
        // A connector's path field refuses it whole; another field takes it.
        let path =
            "pipeline:\n  source:\n    type: csv\n    config:\n      path: ${trigger.body}\n";
        let err = substitute(path, &body_hook("in/../../etc"), "n", "f").unwrap_err();
        assert!(err.contains("`..`"), "{err}");
        let other =
            "pipeline:\n  source:\n    type: csv\n    config:\n      delimiter: ${trigger.body}\n";
        substitute(other, &body_hook("a/../b"), "n", "f").unwrap();
    }

    #[test]
    fn directives_carried_by_event_values_stay_literal_through_interpolation() {
        let e = TriggerEvent::Object {
            bucket: "b".into(),
            key: "incoming/${env:HOME}/x$${env:HOME}.csv".into(),
            size: 1,
            last_modified: "t".into(),
            etag: None,
            key_v: 1,
        };
        let out = substitute("path: data/${trigger.object_key}\n", &e, "n", "f").unwrap();
        let resolved = crate::interpolate::interpolate(&out).unwrap();
        let path = parsed(&resolved)["path"].as_str().unwrap().to_string();
        assert_eq!(
            crate::interpolate::unescape(&path),
            "data/incoming/${env:HOME}/x$${env:HOME}.csv",
            "consumed as the literal key, never resolved"
        );
        assert_eq!(
            substitute_plain("${trigger.object_key}", &e, "n", "f").unwrap(),
            "incoming/${env:HOME}/x$${env:HOME}.csv"
        );
    }

    #[test]
    fn a_long_object_key_label_is_clamped() {
        let e = TriggerEvent::Object {
            bucket: "b".into(),
            key: "k".repeat(1000),
            size: 1,
            last_modified: "2026-06-12T10:00:00Z".into(),
            etag: None,
            key_v: 1,
        };
        let l = labels("n", &e);
        assert_eq!(
            l["faucet.trigger.object_key"].len(),
            crate::serve::history::labels::MAX_LABEL_VALUE_LEN
        );
        assert!(crate::serve::history::labels::validate(&l, &[]).is_ok());
    }

    fn obj() -> TriggerEvent {
        TriggerEvent::Object {
            bucket: "b".into(),
            key: "incoming/2026/data:set.json".into(),
            size: 42,
            last_modified: "2026-06-12T10:00:00Z".into(),
            etag: None,
            key_v: 1,
        }
    }

    fn parsed(text: &str) -> serde_json::Value {
        crate::yaml::from_str(text).unwrap()
    }

    #[test]
    fn substitutes_object_key_into_bare_quoted_and_embedded_scalars() {
        let out = substitute(
            "key: ${trigger.object_key}\nquoted: \"${trigger.object_key}\"\nprefix: in/${trigger.object_key}\nsize: ${trigger.size}\nlist: ['${trigger.bucket}']\n",
            &obj(),
            "t",
            "2026-06-12T10:00:01Z",
        )
        .unwrap();
        let v = parsed(&out);
        assert_eq!(v["key"], "incoming/2026/data:set.json");
        assert_eq!(v["quoted"], "incoming/2026/data:set.json");
        assert_eq!(v["prefix"], "in/incoming/2026/data:set.json");
        assert_eq!(v["size"], "42", "a whole-scalar token stays a string");
        assert_eq!(v["list"][0], "b");
    }

    #[test]
    fn a_document_without_tokens_passes_through_unchanged() {
        let text = "# keep me\nname: x\n";
        assert_eq!(substitute(text, &obj(), "t", "now").unwrap(), text);
        let tagged = substitute("x: !Keep ${trigger.bucket}\n", &obj(), "t", "now").unwrap();
        assert_eq!(tagged.trim(), "x: !Keep b");
        assert!(substitute("a: [${trigger.bucket}", &obj(), "t", "now").is_err());
        assert!(substitute("a: ${trigger.bucket", &obj(), "t", "now").is_err());
    }

    /// A refusal the sender caused is told apart from a config error, so the
    /// webhook can answer the sender's mistakes with 422 and keep reporting
    /// the trigger's own as failures.
    #[test]
    fn a_substitution_error_says_whether_the_sender_caused_it() {
        let hook = TriggerEvent::Webhook {
            method: "POST".into(),
            body: "a/../b".into(),
            headers: Default::default(),
            query: Default::default(),
            idem: "i".into(),
        };
        let by_sender = |doc: &str| {
            substitute_tracked(doc, &hook, "n", "f")
                .unwrap_err()
                .by_sender
        };
        assert!(by_sender("p: in/${trigger.body}\n"), "a refused value");
        assert!(
            by_sender("p: ${trigger.header.x-missing}\n"),
            "a missing header"
        );
        assert!(
            by_sender("p: ${trigger.query.missing}\n"),
            "a missing query value"
        );
        assert!(
            !by_sender("p: ${trigger.object_key}\n"),
            "a token webhooks never have"
        );
        assert!(!by_sender("p: [${trigger.body}\n"), "a malformed document");
        assert!(!by_sender("p: ${trigger.body\n"), "an unterminated token");
    }

    #[test]
    fn unknown_token_errors() {
        let err = substitute("x: ${trigger.nope}", &obj(), "t", "now").unwrap_err();
        assert!(err.contains("trigger.nope"), "{err}");
    }

    #[test]
    fn webhook_header_and_query_tokens() {
        let mut headers = BTreeMap::new();
        headers.insert("x-tenant".into(), "acme".into());
        let mut query = BTreeMap::new();
        query.insert("mode".into(), "full".into());
        let e = TriggerEvent::Webhook {
            method: "POST".into(),
            body: "{}".into(),
            headers,
            query,
            idem: "k1".into(),
        };
        let out = substitute(
            "t: ${trigger.header.X-Tenant}\nm: \"${trigger.query.mode}\"",
            &e,
            "h",
            "now",
        )
        .unwrap();
        let v = parsed(&out);
        assert_eq!(
            (v["t"].as_str(), v["m"].as_str()),
            (Some("acme"), Some("full"))
        );
    }

    #[test]
    fn idempotency_keys_are_deterministic() {
        assert_eq!(
            idempotency_key("t", &obj()),
            "trig:t:b:incoming/2026/data:set.json:2026-06-12T10:00:00Z"
        );
        let q = TriggerEvent::QueueDepth {
            queue: "jobs".into(),
            depth: 9,
            edge: 3,
        };
        assert_eq!(idempotency_key("d", &q), "trig:d:edge:3");
    }

    #[test]
    fn version_two_keys_tell_same_time_rewrites_and_batches_apart() {
        // #1168 CORE-R21.
        let object = |etag: Option<&str>, key_v: u8| TriggerEvent::Object {
            bucket: "b".into(),
            key: "k".into(),
            size: 1,
            last_modified: "2026-06-12T10:00:00Z".into(),
            etag: etag.map(str::to_string),
            key_v,
        };
        assert_eq!(
            idempotency_key("t", &object(Some("a"), 1)),
            idempotency_key("t", &object(Some("b"), 1)),
            "version 1 ignores the ETag"
        );
        assert_eq!(
            idempotency_key("t", &object(Some("a"), 2)),
            "trig:t:b:k:2026-06-12T10:00:00Z:a"
        );
        assert_ne!(
            idempotency_key("t", &object(Some("a"), 2)),
            idempotency_key("t", &object(Some("b"), 2))
        );
        assert_eq!(
            idempotency_key("t", &object(None, 2)),
            "trig:t:b:k:2026-06-12T10:00:00Z:"
        );
        let batch = |digest: &str, key_v: u8| TriggerEvent::ObjectBatch {
            bucket: "b".into(),
            count: 2,
            watermark: "2026-06-12T10:00:00Z".into(),
            digest: digest.into(),
            key_v,
        };
        assert_eq!(
            idempotency_key("t", &batch("x", 1)),
            "trig:t:2026-06-12T10:00:00Z"
        );
        assert_eq!(
            idempotency_key("t", &batch("x", 2)),
            "trig:t:2026-06-12T10:00:00Z:x"
        );
        assert_ne!(
            idempotency_key("t", &batch("x", 2)),
            idempotency_key("t", &batch("y", 2))
        );
        // A version-2 event also names its version-1 key; version 1 names none.
        assert_eq!(
            legacy_key("t", &batch("x", 2)).as_deref(),
            Some("trig:t:2026-06-12T10:00:00Z")
        );
        assert_eq!(
            legacy_key("t", &object(Some("a"), 2)).as_deref(),
            Some("trig:t:b:k:2026-06-12T10:00:00Z")
        );
        assert!(legacy_key("t", &object(Some("a"), 1)).is_none());
    }

    #[test]
    fn renders_name_template() {
        let n = render_name("{name}:{object_key}", &obj(), "t", "now");
        assert_eq!(n, "t:incoming/2026/data:set.json");
    }

    #[test]
    fn substitutes_a_multiline_value_as_one_scalar() {
        let mut headers = BTreeMap::new();
        let mut query = BTreeMap::new();
        headers.insert("x-h".into(), "v".into());
        query.insert("q".into(), "v".into());
        let e = TriggerEvent::Webhook {
            method: "POST".into(),
            body: "line1\nline2".into(),
            headers,
            query,
            idem: "k".into(),
        };
        let out = substitute("b: ${trigger.body}\nc: 1\n", &e, "h", "now").unwrap();
        let v = parsed(&out);
        assert_eq!(v["b"], "line1\nline2");
        assert_eq!(v["c"], 1, "the value cannot add or move keys");
    }

    fn query_hook(pairs: &[(&str, &str)]) -> TriggerEvent {
        TriggerEvent::Webhook {
            method: "POST".into(),
            body: String::new(),
            headers: Default::default(),
            query: pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            idem: "i".into(),
        }
    }

    #[test]
    fn adjacent_sender_values_cannot_form_a_directive() {
        let split = query_hook(&[("a", "$"), ("b", "{env:HOME}")]);
        for doc in [
            "name: \"${trigger.query.a}${trigger.query.b}\"\n",
            "name: \"run-$${trigger.query.b}\"\n",
        ] {
            let err = substitute_tracked(doc, &split, "n", "f").unwrap_err();
            assert!(err.by_sender, "{doc}");
            assert!(
                err.message.contains("interpolation directive"),
                "{}",
                err.message
            );
        }
        // The operator's directive stays; a value's own `${` stays literal.
        let own = query_hook(&[("a", "x"), ("b", "${env:HOME}")]);
        let sub = substitute_tracked(
            "name: \"${env:USER}-${trigger.query.a}-${trigger.query.b}\"\n",
            &own,
            "n",
            "f",
        )
        .unwrap();
        assert!(
            sub.text.contains("${env:USER}-x-$${env:HOME}"),
            "{}",
            sub.text
        );
    }

    #[test]
    fn trigger_splices_follow_the_param_placement_rules() {
        let id = |v: &str| query_hook(&[("id", v)]);
        let unquoted = "query: \"SELECT * FROM t WHERE id = ${trigger.query.id}\"\n";
        let err = substitute_tracked(unquoted, &id("1 OR 1=1 --"), "n", "f").unwrap_err();
        assert!(err.by_sender);
        assert!(
            err.message.contains("unquoted in SQL text"),
            "{}",
            err.message
        );
        assert!(substitute(unquoted, &id("42"), "n", "f").is_ok());
        assert!(substitute(unquoted, &id("-4.5"), "n", "f").is_ok());
        let quoted = "query: \"SELECT * FROM t WHERE id = '${trigger.query.id}'\"\n";
        assert!(substitute(quoted, &id("1 OR 1=1"), "n", "f").is_ok());

        let f = |v: &str| query_hook(&[("f", v)]);
        let url = "url: \"https://api.example/v1/items?f=${trigger.query.f}\"\n";
        for bad in ["x&limit=0", "x#frag", "a b", "x?y"] {
            let err = substitute_tracked(url, &f(bad), "n", "f").unwrap_err();
            assert!(
                err.message.contains("inside a URL"),
                "{bad}: {}",
                err.message
            );
        }
        assert!(substitute(url, &f("abc"), "n", "f").is_ok());
        let segment = "url: \"https://api.example/v1/${trigger.query.f}/items\"\n";
        let err = substitute(segment, &f("../admin"), "n", "f").unwrap_err();
        assert!(err.contains(".."), "{err}");
        // An object key in an object-store path keeps its spaces.
        let obj = TriggerEvent::Object {
            bucket: "b".into(),
            key: "in/my file & more.csv".into(),
            size: 1,
            last_modified: "t".into(),
            etag: None,
            key_v: 1,
        };
        assert!(substitute("path: \"s3://b/${trigger.object_key}\"\n", &obj, "n", "f").is_ok());
    }

    fn dataset_event() -> TriggerEvent {
        TriggerEvent::DatasetUpdated {
            key: "trig:roll:e1:3".into(),
            upstream_runs: vec!["run-b".into(), "run-a".into()],
            dataset_ids: vec!["aaaaaaaaaaaaaaaa".into(), "bbbbbbbbbbbbbbbb".into()],
            dataset_uri: None,
            records: 42,
            depth: 2,
        }
    }

    #[test]
    fn dataset_event_tokens_and_labels() {
        let e = dataset_event();
        assert_eq!(e.type_label(), "dataset_updated");
        assert_eq!(idempotency_key("roll", &e), "trig:roll:e1:3");
        assert_eq!(legacy_key("roll", &e), None);
        let text = "e: ${trigger.upstream_runs}\na: ${trigger.upstream_run}\nb: ${trigger.records}\nc: ${trigger.depth}\nd: ${trigger.dataset_ids}\n";
        let out = substitute(text, &e, "roll", "now").unwrap();
        let doc = parsed(&out);
        assert_eq!(doc["a"], "run-b");
        assert_eq!(doc["e"], "run-b,run-a");
        assert_eq!(doc["b"], "42");
        assert_eq!(doc["c"], "2");
        assert_eq!(doc["d"], "aaaaaaaaaaaaaaaa,bbbbbbbbbbbbbbbb");
        let l = labels("roll", &e);
        assert_eq!(l["trigger_upstream_run"], "run-b");
        assert_eq!(
            l["trigger_upstream_dataset"],
            "aaaaaaaaaaaaaaaa,bbbbbbbbbbbbbbbb"
        );
        assert_eq!(l["trigger_depth"], "2");
        assert_eq!(l["faucet.trigger.type"], "dataset_updated");
        assert_eq!(
            render_name("{type}-{depth}", &e, "roll", "now"),
            "dataset_updated-2"
        );
    }

    #[test]
    fn the_dataset_uri_token_exists_for_one_dataset_and_is_sender_chosen() {
        let mut e = dataset_event();
        let err = substitute("u: ${trigger.dataset_uri}\n", &e, "roll", "now").unwrap_err();
        assert!(err.contains("dataset_uri"), "{err}");
        if let TriggerEvent::DatasetUpdated {
            dataset_ids,
            dataset_uri,
            ..
        } = &mut e
        {
            dataset_ids.truncate(1);
            *dataset_uri = Some("file:///data/out.csv".into());
        }
        let out = substitute("u: ${trigger.dataset_uri}\n", &e, "roll", "now").unwrap();
        assert_eq!(parsed(&out)["u"], "file:///data/out.csv");
        assert!(sender_chosen(&e, "dataset_uri"));
        assert!(!sender_chosen(&e, "upstream_run"));
        assert!(!sender_chosen(&e, "records"));
        // Spliced into a longer string it is screened like an object key.
        let mut bad = e.clone();
        if let TriggerEvent::DatasetUpdated { dataset_uri, .. } = &mut bad {
            *dataset_uri = Some("x' OR '1'='1".into());
        }
        let spliced = "query: \"SELECT * FROM t WHERE k = '${trigger.dataset_uri}'\"\n";
        assert!(substitute(spliced, &bad, "roll", "now").is_err());
    }

    #[test]
    fn a_dataset_event_has_no_value_for_an_unknown_token() {
        let e = dataset_event();
        assert_eq!(e.lookup("nope", "roll", "now"), None);
        assert_eq!(e.lookup("records", "roll", "now").as_deref(), Some("42"));
    }
}
