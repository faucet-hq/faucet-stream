//! Which rows write the same physical destination (#789).
//!
//! A `write_mode: overwrite` destination is replaced by one atomic swap, so
//! every row that writes it has to take part in the same swap; a run that
//! includes only some of them replaces the table with a subset. Content
//! verification has the mirror-image problem: a row whose destination other
//! rows also write cannot be compared against that destination on its own.

use std::collections::{HashMap, HashSet};

use faucet_core::Value;

use crate::error::{CliError, CliResult};
use crate::expand::{ExpandedNode, NodeRole};
use crate::interpolate::{Directive, iter_directives};

/// Sink config keys that tune *how* a sink writes, not *where*. Two rows whose
/// configs differ only in these write the same destination. The fallback when
/// a sink does not report its destination ([`Identities::resolve`]).
const NON_IDENTITY_KEYS: &[&str] = &[
    "batch_size",
    "max_connections",
    "concurrency",
    "write_mode",
    "key",
    "delete_marker",
    "create_table",
    "column_mapping",
    "on_unknown_field",
    "timeout_secs",
    "batch_atomicity",
    "rollback",
    "scope",
    "_overwrite_staging",
    "_activate_version",
    faucet_core::idempotency::OVERWRITE_RUN_KEY,
];

/// Whether a node's sink is configured for `write_mode: overwrite`.
pub fn is_overwrite(node: &ExpandedNode) -> bool {
    node.sink.config.get("write_mode").and_then(Value::as_str) == Some("overwrite")
}

/// Whether an overwrite replaces only a scoped window (#518) rather than the
/// whole destination.
pub fn is_scoped(node: &ExpandedNode) -> bool {
    node.sink.config.get("scope").is_some_and(|s| !s.is_null())
}

/// A whole-destination overwrite.
fn is_full_overwrite(node: &ExpandedNode) -> bool {
    is_overwrite(node) && !is_scoped(node)
}

fn has_runtime_token(v: &Value) -> bool {
    match v {
        Value::String(s) => iter_directives(s)
            .any(|(_, d)| matches!(d, Directive::Deferred { id, .. } if id != "now")),
        Value::Array(a) => a.iter().any(has_runtime_token),
        Value::Object(m) => m.values().any(has_runtime_token),
        _ => false,
    }
}

/// A stable identity for the destination a node's sink writes, when it can be
/// known before the run: `None` when the sink config carries a per-invocation
/// token (`${parent.*}`, `${dim.*}`), whose destinations differ at run time.
/// Derived from the config alone; [`Identities`] adds what sinks report.
pub fn destination_key(node: &ExpandedNode) -> Option<String> {
    Identities::default().key(node)
}

/// Destination identities the sinks themselves report (#862 L-044): the
/// normalised [`Sink::dataset_uri`](faucet_core::Sink::dataset_uri), keyed by
/// node id. A node without one falls back to the config identity.
#[derive(Debug, Default, Clone)]
pub struct Identities(HashMap<String, String>);

impl Identities {
    /// The config identity of `node`'s destination; `None` for a
    /// per-invocation one.
    pub fn key(&self, node: &ExpandedNode) -> Option<String> {
        if has_runtime_token(&node.sink.config) {
            return None;
        }
        Some(identity(&node.sink.kind, &node.sink.config))
    }

    /// Whether two nodes write one destination: their configs say so, or both
    /// sinks report the same one.
    pub fn same(&self, a: &ExpandedNode, b: &ExpandedNode) -> bool {
        let (Some(ka), Some(kb)) = (self.key(a), self.key(b)) else {
            return false;
        };
        ka == kb || matches!((self.0.get(&a.id), self.0.get(&b.id)), (Some(x), Some(y)) if x == y)
    }

    /// Ask the sinks where they write. Only nodes that could share a
    /// destination with a `relevant` node are built: same sink kind, no
    /// per-invocation token, at least two such nodes. Identical configs build
    /// once. A sink that cannot be built, or reports no destination, keeps the
    /// config identity.
    pub async fn resolve(
        nodes: &[ExpandedNode],
        auth: &crate::auth_catalog::AuthCatalog,
        relevant: impl Fn(&ExpandedNode) -> bool,
    ) -> Self {
        let kinds: HashSet<&str> = nodes
            .iter()
            .filter(|n| relevant(n))
            .map(|n| n.sink.kind.as_str())
            .collect();
        let candidates: Vec<&ExpandedNode> = nodes
            .iter()
            .filter(|n| kinds.contains(n.sink.kind.as_str()) && !has_runtime_token(&n.sink.config))
            .collect();
        let mut per_kind: HashMap<&str, usize> = HashMap::new();
        for n in &candidates {
            *per_kind.entry(n.sink.kind.as_str()).or_default() += 1;
        }
        let mut by_config: HashMap<String, Option<String>> = HashMap::new();
        let mut out = HashMap::new();
        for n in candidates
            .into_iter()
            .filter(|n| per_kind[n.sink.kind.as_str()] > 1)
        {
            let config_key = format!(
                "{}\u{0}{}",
                n.sink.kind,
                serde_json::to_string(&n.sink.config).unwrap_or_default()
            );
            let reported = match by_config.get(&config_key) {
                Some(r) => r.clone(),
                None => {
                    let r = reported_identity(&n.sink.kind, &n.sink.config, auth).await;
                    by_config.insert(config_key, r.clone());
                    r
                }
            };
            if let Some(r) = reported {
                out.insert(n.id.clone(), r);
            }
        }
        Self(out)
    }
}

/// Sinks on the shared file writer: their reported dataset URI names a
/// bucket and prefix (or a directory), not the files a row's `path` template
/// writes, so it cannot tell two rows' destinations apart.
const FILE_WRITING_KINDS: &[&str] = &[
    "file",
    "jsonl",
    "csv",
    "parquet",
    "s3",
    "gcs",
    "azure-blob",
    "sftp",
];

/// The destination a built sink reports, normalised; `None` when the sink
/// cannot be built or reports the uninformative default `<name>://unknown`.
/// A file-writing sink is identified by the files its config names
/// ([`sink_shared_destination`](crate::registry::sink_shared_destination)),
/// never by its coarser dataset URI: rows writing different files under one
/// prefix are different destinations.
pub async fn reported_identity(
    kind: &str,
    config: &Value,
    auth: &crate::auth_catalog::AuthCatalog,
) -> Option<String> {
    if FILE_WRITING_KINDS.contains(&kind) {
        return crate::registry::sink_shared_destination(kind, config)
            .and_then(|dest| uri_identity(kind, &dest));
    }
    let sink = crate::registry::build_sink(kind, config.clone(), auth)
        .await
        .map_err(|e| {
            tracing::debug!(sink = kind, error = %e, "destination identity: sink not built; using its config")
        })
        .ok()?;
    uri_identity(kind, &sink.dataset_uri())
}

fn uri_identity(kind: &str, uri: &str) -> Option<String> {
    let uri = faucet_core::redact_uri_credentials(uri.trim());
    let uri = uri.trim_end_matches('/');
    (!uri.is_empty() && !uri.ends_with("://unknown")).then(|| format!("{kind}\u{0}uri\u{0}{uri}"))
}

/// The destination identity of a resolved sink config: the kind plus every
/// config key except the ones that only tune how the sink writes.
pub fn identity(kind: &str, config: &Value) -> String {
    let mut cfg = config.clone();
    if let Value::Object(map) = &mut cfg {
        for k in NON_IDENTITY_KEYS {
            map.remove(*k);
        }
    }
    format!(
        "{kind}\u{0}{}",
        serde_json::to_string(&cfg).unwrap_or_default()
    )
}

/// A short, credential-free description of a node's destination for messages.
pub fn describe(node: &ExpandedNode) -> String {
    for field in [
        "table",
        "table_name",
        "table_id",
        "collection",
        "index",
        "path",
    ] {
        if let Some(v) = node.sink.config.get(field).and_then(Value::as_str) {
            return format!("{} {v}", node.sink.kind);
        }
    }
    node.sink.kind.clone()
}

/// Rows other than `node` in `all` that write the same destination.
pub fn peers<'a>(node: &ExpandedNode, all: &'a [ExpandedNode]) -> Vec<&'a ExpandedNode> {
    peers_with(&Identities::default(), node, all)
}

/// [`peers`] by the given identities.
pub fn peers_with<'a>(
    ids: &Identities,
    node: &ExpandedNode,
    all: &'a [ExpandedNode],
) -> Vec<&'a ExpandedNode> {
    all.iter()
        .filter(|n| n.id != node.id && ids.same(node, n))
        .collect()
}

/// Refuse a run whose selection (`--select`/`--only`/`--skip`/`--tag`, a
/// parked `status:`, a serve/MCP/template selection) leaves out a row that
/// shares a full-overwrite destination with a selected row (#789 CLI-04).
pub fn check_overwrite_selection(all: &[ExpandedNode], selected: &[ExpandedNode]) -> CliResult<()> {
    check_overwrite_selection_with(&Identities::default(), all, selected)
}

/// [`check_overwrite_selection`] with the destinations the sinks report.
pub async fn check_overwrite_selection_resolved(
    all: &[ExpandedNode],
    selected: &[ExpandedNode],
    auth: &crate::auth_catalog::AuthCatalog,
) -> CliResult<()> {
    if all.len() == selected.len() || !selected.iter().any(is_full_overwrite) {
        return Ok(());
    }
    let ids = Identities::resolve(all, auth, is_full_overwrite).await;
    check_overwrite_selection_with(&ids, all, selected)
}

/// [`check_overwrite_selection`] by the given identities.
pub fn check_overwrite_selection_with(
    ids: &Identities,
    all: &[ExpandedNode],
    selected: &[ExpandedNode],
) -> CliResult<()> {
    let chosen: HashSet<&str> = selected.iter().map(|n| n.id.as_str()).collect();
    for node in selected.iter().filter(|n| is_full_overwrite(n)) {
        let left_out: Vec<&str> = peers_with(ids, node, all)
            .into_iter()
            .filter(|p| !chosen.contains(p.id.as_str()))
            .map(|p| p.id.as_str())
            .collect();
        if !left_out.is_empty() {
            return Err(CliError::Config(format!(
                "row '{}' replaces {} with `write_mode: overwrite`, but row(s) {} also write it \
                 and are not part of this run — the swap would delete their rows. Run them \
                 together (widen the selection or `--status`), or give the rows separate \
                 destinations",
                node.id,
                describe(node),
                quoted(&left_out)
            )));
        }
    }
    Ok(())
}

fn quoted(ids: &[&str]) -> String {
    ids.iter()
        .map(|i| format!("'{i}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Execution level of every node: roots and rows with no in-set prerequisite
/// are 0; a row runs one level after its parent and every `depends_on` row.
fn levels(nodes: &[ExpandedNode]) -> HashMap<&str, usize> {
    let by_id: HashMap<&str, &ExpandedNode> = nodes.iter().map(|n| (n.id.as_str(), n)).collect();
    fn level<'a>(
        id: &'a str,
        by_id: &HashMap<&'a str, &'a ExpandedNode>,
        memo: &mut HashMap<&'a str, usize>,
        visiting: &mut HashSet<&'a str>,
    ) -> usize {
        if let Some(l) = memo.get(id) {
            return *l;
        }
        let Some(node) = by_id.get(id) else {
            return 0;
        };
        if !visiting.insert(id) {
            return 0;
        }
        let mut prereqs: Vec<&'a str> = node.depends_on.iter().map(String::as_str).collect();
        if let NodeRole::Child { parent_id, .. } = &node.role {
            prereqs.push(parent_id.as_str());
        }
        let l = prereqs
            .into_iter()
            .filter(|p| by_id.contains_key(p))
            .map(|p| level(p, by_id, memo, visiting) + 1)
            .max()
            .unwrap_or(0);
        visiting.remove(id);
        memo.insert(id, l);
        l
    }
    let mut memo = HashMap::new();
    let mut visiting = HashSet::new();
    for n in nodes {
        level(n.id.as_str(), &by_id, &mut memo, &mut visiting);
    }
    memo
}

/// Refuse rows that share a full-overwrite destination but run in different
/// execution levels (#789 CLI-04): each level commits its own swap, so the
/// later level would replace the earlier one's rows.
pub fn check_overwrite_levels(nodes: &[ExpandedNode]) -> CliResult<()> {
    check_overwrite_levels_with(&Identities::default(), nodes)
}

/// [`check_overwrite_levels`] by the given identities.
pub fn check_overwrite_levels_with(ids: &Identities, nodes: &[ExpandedNode]) -> CliResult<()> {
    let level_of = levels(nodes);
    for node in nodes.iter().filter(|n| is_full_overwrite(n)) {
        for peer in peers_with(ids, node, nodes) {
            if level_of.get(peer.id.as_str()) != level_of.get(node.id.as_str()) {
                return Err(CliError::Config(format!(
                    "rows '{}' and '{}' both replace {} with `write_mode: overwrite`, but one \
                     runs after the other (`parent:` / `depends_on`), so the second swap would \
                     delete the first row's data — give them separate destinations or make \
                     them run at the same level",
                    node.id,
                    peer.id,
                    describe(node)
                )));
            }
        }
    }
    Ok(())
}

/// Refuse post-run content verification where it cannot be meaningful
/// (#789 CLI-08 / CLI-09): an overwrite row (verify would read the old table,
/// before the swap) and a row whose destination other rows also write (a
/// partition chunk, or several rows on one table), whose source covers only
/// part of what the destination holds.
pub fn check_verify_scope(node: &ExpandedNode, all: &[ExpandedNode]) -> CliResult<()> {
    if is_overwrite(node) {
        return Err(CliError::Config(format!(
            "verify: row '{}' writes with `write_mode: overwrite`, which swaps the new data in \
             after the run, so a post-run check would read the replaced table — set \
             `verify.after_run: false` and run `faucet verify` once the run has finished",
            node.id
        )));
    }
    check_owns_destination(node, all)
}

/// Refuse to verify a row whose destination other rows also write: its source
/// covers only part of what the destination holds (#789 CLI-08).
pub fn check_owns_destination(node: &ExpandedNode, all: &[ExpandedNode]) -> CliResult<()> {
    check_owns_destination_with(&Identities::default(), node, all)
}

/// [`check_owns_destination`] with the destinations the sinks report.
pub async fn check_owns_destination_resolved(
    node: &ExpandedNode,
    all: &[ExpandedNode],
    auth: &crate::auth_catalog::AuthCatalog,
) -> CliResult<()> {
    let ids = Identities::resolve(all, auth, |n| n.id == node.id).await;
    check_owns_destination_with(&ids, node, all)
}

/// [`check_owns_destination`] by the given identities.
pub fn check_owns_destination_with(
    ids: &Identities,
    node: &ExpandedNode,
    all: &[ExpandedNode],
) -> CliResult<()> {
    let shared: Vec<&str> = peers_with(ids, node, all)
        .iter()
        .map(|p| p.id.as_str())
        .collect();
    if !shared.is_empty() {
        return Err(CliError::Config(format!(
            "verify: row '{}' shares {} with row(s) {}, so its source covers only part of the \
             destination — every other row's data would count as a difference (and \
             `allow_delete` would remove it). Verify rows that own their destination",
            node.id,
            describe(node),
            quoted(&shared)
        )));
    }
    Ok(())
}

/// Sinks whose destination comes from each record or the request itself, so
/// two streams to one are never "the same destination": never compared.
const ALWAYS_DYNAMIC_KINDS: &[&str] = &["http", "stdout"];

/// The destination of one composed stream's sink, for the template check:
/// the identity to compare and the config fields it was made of (names only,
/// never values, so a refusal cannot leak a secret or a URL).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredDestination {
    /// Equal for two streams that write one destination.
    pub identity: String,
    /// The config fields that make it up.
    pub fields: Vec<String>,
}

/// The destination a sink config names, by what `schema` annotates with
/// `x-faucet-destination` (`faucet_core::resolve::destination_fields`): exactly
/// the annotated connection and object fields, with an object name folded to
/// lower case only where the annotation says the backend resolves it
/// case-insensitively. A sink with no annotation is identified by its whole
/// config minus the tuning keys ([`identity`]), never by less. `None` when the
/// destination is not known before the run: a per-record destination
/// (`x-faucet-destination-dynamic` field set, `ALWAYS_DYNAMIC_KINDS`), a
/// per-invocation token in a destination field, or no object field set.
pub fn declared_destination(
    kind: &str,
    config: &Value,
    schema: Option<&Value>,
) -> Option<DeclaredDestination> {
    use faucet_core::resolve::{DestinationRole, destination_dynamic_fields, destination_fields};
    if ALWAYS_DYNAMIC_KINDS.contains(&kind) {
        return None;
    }
    let annotated = schema.map(destination_fields).unwrap_or_default();
    if annotated.is_empty() {
        if has_runtime_token(config) {
            return None;
        }
        return Some(DeclaredDestination {
            identity: identity(kind, config),
            fields: vec!["the whole sink config".into()],
        });
    }
    let set = |name: &str| config.get(name).filter(|v| !v.is_null());
    if schema
        .map(destination_dynamic_fields)
        .unwrap_or_default()
        .iter()
        .any(|f| set(f).is_some())
    {
        return None;
    }
    let mut parts = Vec::new();
    let mut fields = Vec::new();
    let mut any_object = false;
    // An unset `schema` is the dialect's default one, so `schema: public` and
    // no schema name the same table.
    let default_schema = default_schema(kind, config).map(|s| Value::String(s.into()));
    for f in &annotated {
        let explicit = set(&f.name);
        let v = match explicit {
            Some(v) => v,
            None if f.name == "schema" => match &default_schema {
                Some(d) => d,
                None => continue,
            },
            None => continue,
        };
        if has_runtime_token(v) {
            return None;
        }
        let text = match v {
            Value::String(t) if f.case_insensitive => t.trim().to_lowercase(),
            Value::String(t) => t.trim().to_string(),
            other => other.to_string(),
        };
        // A default schema alone names no destination: an object must be set.
        any_object |= f.role == DestinationRole::Object && explicit.is_some();
        parts.push(format!("{}={text}", f.name));
        fields.push(f.name.clone());
    }
    // Named in a fixed order, so a message does not depend on whether the
    // build keeps schema keys in declaration order.
    fields.sort();
    any_object.then(|| DeclaredDestination {
        identity: format!("{kind}\u{0}{}", parts.join("\u{0}")),
        fields,
    })
}

/// The schema a SQL sink uses when its config names none, where that can be
/// known from the config: PostgreSQL and Redshift resolve an unqualified name
/// through `search_path`, whose default is `public` unless the connection sets
/// one (a `search_path` anywhere in the config makes it unknown). Anything the
/// server or the login decides (a SQL Server user's default schema, a
/// Snowflake or Databricks session default) is not known here, so it is not
/// normalised: a missed collision is preferred to refusing a valid config.
/// Set `schema` explicitly where two streams could meet.
fn default_schema(kind: &str, config: &Value) -> Option<&'static str> {
    match kind {
        "postgres" | "redshift" if !config.to_string().contains("search_path") => Some("public"),
        _ => None,
    }
}

/// Two streams of one composed template that write one destination once the
/// template's parameters are bound (#1168 R240). `doc` is the bound document a
/// composition produced (`pipeline.sinks.<ref>` templates + one `matrix` row
/// per stream); each row's sink config is the sink template's config with the
/// row's merged over it, exactly as `expand` merges them, without resolving
/// any `${env:}` / `${secret:}` token (such a value compares as its token
/// text). A stream whose destination is not known before the run is not
/// compared. The refusal names both streams and the config fields, never a
/// value. `None` when every stream has its own destination.
pub fn bound_template_collision(doc: &Value) -> Option<String> {
    let rows = doc.get("matrix").and_then(Value::as_array)?;
    let sinks = doc.pointer("/pipeline/sinks");
    let mut seen: HashMap<String, String> = HashMap::new();
    for row in rows {
        let id = row.get("id").and_then(Value::as_str).unwrap_or("?");
        let Some(sink) = row.get("sink") else {
            continue;
        };
        let reference = sink.get("ref").and_then(Value::as_str).unwrap_or("default");
        let template = sinks.and_then(|s| s.get(reference));
        // A composed document names a connector `type` (`kind` is the older
        // spelling): a stream whose kind cannot be read is skipped, never the
        // whole check.
        let kind = ["type", "kind"].iter().find_map(|key| {
            sink.get(key)
                .or_else(|| template.and_then(|t| t.get(key)))
                .and_then(Value::as_str)
        });
        let Some(kind) = kind else { continue };
        let mut config = template
            .and_then(|t| t.get("config"))
            .cloned()
            .unwrap_or_else(|| Value::Object(Default::default()));
        if let Some(own) = sink.get("config") {
            crate::merge::merge_value(&mut config, own.clone());
        }
        let schema = crate::registry::cached_connector_schema(false, kind);
        let Some(dest) = declared_destination(kind, &config, schema.as_deref()) else {
            continue;
        };
        if let Some(first) = seen.insert(dest.identity, id.to_string()) {
            return Some(format!(
                "streams '{first}' and '{id}' write the same destination once the parameters are \
                 bound ({kind}: {}) — give each stream its own (use ${{stream}} or a per-stream \
                 param in the sink template's `per_stream`); to union several sources into one \
                 table, use a matrix config instead of a template",
                dest.fields.join(", ")
            ));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::json;

    fn spec(kind: &str, config: Value) -> crate::config::ConnectorSpec {
        crate::config::ConnectorSpec {
            kind: kind.into(),
            config,
            transforms: None,
            inherit_transforms: true,
            status: None,
            tags: Vec::new(),
            complete_for: None,
            attributes: Default::default(),
        }
    }

    fn node(id: &str, role: NodeRole, deps: &[&str], sink: Value) -> ExpandedNode {
        ExpandedNode {
            opt_outs: Vec::new(),
            sink_attested: true,
            sink_destination_static: false,
            dlq_attested: true,
            id: id.into(),
            row_index: 0,
            weight: None,
            role,
            source: spec("csv", json!({})),
            sink: spec("sqlite", sink),
            transforms: Vec::new(),
            state: None,
            dlq: None,
            sla: None,
            profiling: None,
            #[cfg(feature = "policy")]
            policy: None,
            delivery: faucet_core::DeliveryMode::AtLeastOnce,
            delivery_guarantee: faucet_core::DeliveryGuarantee::AtLeastOnce,
            #[cfg(feature = "quality")]
            quality: None,
            #[cfg(feature = "contract")]
            contract: None,
            #[cfg(feature = "masking")]
            masking: None,
            sink_ref: "default".into(),
            schema: None,
            depends_on: deps.iter().map(|d| d.to_string()).collect(),
            status: crate::config::SourceStatus::Active,
            tags: Vec::new(),
            cleanup_scope: None,
            metadata_columns: None,
            #[cfg(feature = "catalog")]
            local_outputs: None,
            deferred_refs: Vec::new(),
            source_override: None,
            legacy_state_ids: Vec::new(),
        }
    }

    fn ow(table: &str) -> Value {
        json!({"database_url": "sqlite:x.db", "table_name": table, "write_mode": "overwrite"})
    }

    #[test]
    fn destination_key_ignores_write_knobs_and_skips_runtime_tokens() {
        let a = node("a", NodeRole::Root, &[], ow("t"));
        let mut b_cfg = ow("t");
        b_cfg["batch_size"] = json!(5);
        let b = node("b", NodeRole::Root, &[], b_cfg);
        assert_eq!(destination_key(&a), destination_key(&b));
        let c = node("c", NodeRole::Root, &[], ow("t_${p.id}"));
        assert!(destination_key(&c).is_none());
        let d = node("d", NodeRole::Root, &[], ow("t_${now.date}"));
        assert!(destination_key(&d).is_some());
        assert_eq!(describe(&a), "sqlite t");
        let mut bare = a.clone();
        bare.sink.config = json!({});
        assert_eq!(describe(&bare), "sqlite");
    }

    #[test]
    fn selection_that_drops_an_overwrite_peer_is_refused() {
        let us = node("us", NodeRole::Root, &[], ow("customers"));
        let eu = node("eu", NodeRole::Root, &[], ow("customers"));
        let other = node("other", NodeRole::Root, &[], ow("orders"));
        let all = vec![us.clone(), eu.clone(), other.clone()];
        let e = check_overwrite_selection(&all, std::slice::from_ref(&eu))
            .unwrap_err()
            .to_string();
        assert!(e.contains("'us'") && e.contains("customers"), "{e}");
        check_overwrite_selection(&all, &[us, eu]).unwrap();
        check_overwrite_selection(&all, &[other]).unwrap();

        let mut scoped_cfg = ow("customers");
        scoped_cfg["scope"] = json!({"column": "d"});
        let scoped = node("scoped", NodeRole::Root, &[], scoped_cfg);
        let peer = node("peer", NodeRole::Root, &[], ow("customers"));
        check_overwrite_selection(&[scoped.clone(), peer], &[scoped]).unwrap();
    }

    #[test]
    fn overwrite_peers_in_different_levels_are_refused() {
        let first = node("first", NodeRole::Root, &[], ow("t"));
        let second = node("second", NodeRole::Root, &["first"], ow("t"));
        let e = check_overwrite_levels(&[first.clone(), second])
            .unwrap_err()
            .to_string();
        assert!(e.contains("'first'") && e.contains("'second'"), "{e}");

        let sibling = node("sibling", NodeRole::Root, &[], ow("t"));
        check_overwrite_levels(&[first.clone(), sibling]).unwrap();

        let child = node(
            "child",
            NodeRole::Child {
                parent_id: "first".into(),
                parent_key: "id".into(),
            },
            &["missing"],
            ow("other"),
        );
        check_overwrite_levels(&[first, child]).unwrap();
    }

    #[cfg(feature = "sink-sqlite")]
    #[tokio::test]
    async fn the_destination_a_sink_reports_finds_peers_the_config_misses() {
        let dir = tempfile::tempdir().unwrap();
        let db = format!("sqlite:{}", dir.path().join("x.db").display());
        let cfg = |timeout: u64| {
            json!({"database_url": db, "table_name": "t", "write_mode": "overwrite",
                   "column_mapping": "auto_map", "busy_timeout_secs": timeout})
        };
        let first = node("first", NodeRole::Root, &[], cfg(5));
        let second = node("second", NodeRole::Root, &["first"], cfg(9));
        let nodes = vec![first.clone(), second.clone()];
        check_overwrite_levels(&nodes).unwrap();
        let auth = crate::auth_catalog::AuthCatalog::new();
        let reported = reported_identity("sqlite", &first.sink.config, &auth).await;
        assert!(reported.is_some(), "the sqlite sink reports its table");
        let ids = Identities::resolve(&nodes, &auth, is_overwrite).await;
        assert!(ids.same(&first, &second), "{ids:?}");
        let e = check_overwrite_levels_with(&ids, &nodes)
            .unwrap_err()
            .to_string();
        assert!(e.contains("'second'"), "{e}");

        let e = check_overwrite_selection_resolved(&nodes, std::slice::from_ref(&first), &auth)
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("'second'"), "{e}");
        check_overwrite_selection_resolved(&nodes, &nodes, &auth)
            .await
            .unwrap();

        let plain = node(
            "plain",
            NodeRole::Root,
            &[],
            json!({"database_url": db, "table_name": "t", "column_mapping": "auto_map"}),
        );
        let other = node(
            "other",
            NodeRole::Root,
            &[],
            json!({"database_url": db, "table_name": "t", "column_mapping": "auto_map", "busy_timeout_secs": 1}),
        );
        let e = check_owns_destination_resolved(&plain, &[plain.clone(), other.clone()], &auth)
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("'other'"), "{e}");

        assert!(
            reported_identity("sqlite", &json!({"nope": 1}), &auth)
                .await
                .is_none()
        );
        assert!(uri_identity("x", "x://unknown").is_none());
        assert!(uri_identity("x", " ").is_none());
        assert_eq!(
            uri_identity("pg", "postgres://u:p@h/db?table=t/"),
            uri_identity("pg", "postgres://u:q@h/db?table=t")
        );
    }

    /// Object-store rows writing different files under one prefix report the
    /// same dataset URI; they are different destinations, so they never share
    /// one overwrite swap (each stages under its own template).
    #[tokio::test]
    async fn file_sinks_are_identified_by_the_files_they_write() {
        let auth = crate::auth_catalog::AuthCatalog::new();
        let cfg = |path: &str| json!({"bucket": "b", "prefix": "exports/", "path": path, "write_mode": "overwrite"});
        let users = reported_identity("s3", &cfg("users.jsonl"), &auth).await;
        let orders = reported_identity("s3", &cfg("orders.jsonl"), &auth).await;
        assert!(users.as_deref().is_some_and(|u| u.contains("users.jsonl")));
        assert_ne!(users, orders);
        assert_eq!(
            reported_identity("s3", &cfg("users.jsonl"), &auth).await,
            users
        );
        assert!(
            reported_identity("s3", &json!({"bucket": "b", "prefix": "exports/"}), &auth)
                .await
                .is_none(),
            "no path: unique names per run, the config identity decides"
        );
        let mut a = node("a", NodeRole::Root, &[], cfg("users.jsonl"));
        let mut b = node("b", NodeRole::Root, &[], cfg("orders.jsonl"));
        a.sink.kind = "s3".into();
        b.sink.kind = "s3".into();
        let nodes = vec![a.clone(), b.clone()];
        let ids = Identities::resolve(&nodes, &auth, is_overwrite).await;
        assert!(!ids.same(&a, &b), "{ids:?}");
        check_overwrite_selection_resolved(&nodes, std::slice::from_ref(&a), &auth)
            .await
            .unwrap();
    }

    #[test]
    fn levels_survive_a_dependency_cycle() {
        let a = node("a", NodeRole::Root, &["b"], ow("t"));
        let b = node("b", NodeRole::Root, &["a"], ow("u"));
        let nodes = [a, b];
        assert_eq!(levels(&nodes).len(), 2);
    }

    #[test]
    fn verify_scope_refuses_overwrite_and_shared_destinations() {
        let o = node("o", NodeRole::Root, &[], ow("t"));
        assert!(
            check_verify_scope(&o, std::slice::from_ref(&o))
                .unwrap_err()
                .to_string()
                .contains("after_run")
        );
        let a = node("a", NodeRole::Root, &[], json!({"table_name": "t"}));
        let b = node("b", NodeRole::Root, &[], json!({"table_name": "t"}));
        let e = check_verify_scope(&a, &[a.clone(), b.clone()])
            .unwrap_err()
            .to_string();
        assert!(e.contains("'b'"), "{e}");
        let c = node("c", NodeRole::Root, &[], json!({"table_name": "c"}));
        check_verify_scope(&c, &[a, b, c.clone()]).unwrap();
    }

    fn pg_schema() -> Value {
        json!({"type":"object","properties":{
            "connection_url":{"type":"string","x-faucet-destination":"connection"},
            "table_name":{"type":"string","x-faucet-destination":"object:ci"},
            "schema":{"type":["string","null"],"x-faucet-destination":"object"},
            "subject_field":{"type":["string","null"],"x-faucet-destination-dynamic":true},
            "batch_size":{"type":"integer"}
        }})
    }

    #[test]
    fn a_declared_destination_is_the_annotated_fields_only() {
        let schema = pg_schema();
        let d = |c: Value| declared_destination("postgres", &c, Some(&schema));
        let base =
            json!({"connection_url": "postgres://h/db", "table_name": "Orders", "schema": "s"});
        let a = d(base.clone()).unwrap();
        assert_eq!(a.fields, vec!["connection_url", "schema", "table_name"]);
        // Tuning is not identity.
        let mut tuned = base.clone();
        tuned["batch_size"] = json!(5);
        assert_eq!(d(tuned).unwrap(), a);
        // A ci object folds, a plain one and a connection do not.
        let mut folded = base.clone();
        folded["table_name"] = json!(" orders ");
        assert_eq!(d(folded).unwrap(), a);
        let mut other_schema = base.clone();
        other_schema["schema"] = json!("S");
        assert_ne!(d(other_schema).unwrap(), a);
        let mut other_host = base.clone();
        other_host["connection_url"] = json!("postgres://h2/db");
        assert_ne!(d(other_host).unwrap(), a);
        // No object field set: unknown, never compared.
        assert!(d(json!({"connection_url": "postgres://h/db"})).is_none());
        assert!(d(json!({"table_name": null})).is_none());
        // A per-record destination and a run-time token are not compared.
        assert!(d(json!({"table_name": "t", "subject_field": "f"})).is_none());
        assert!(d(json!({"table_name": "t_${parent.id}"})).is_none());
        assert!(d(json!({"table_name": "t_${now.date}"})).is_some());
        // Always-dynamic kinds.
        assert!(declared_destination("http", &json!({"url": "u"}), None).is_none());
        assert!(declared_destination("stdout", &json!({}), None).is_none());
    }

    #[test]
    fn an_unannotated_sink_is_compared_by_its_whole_config() {
        let a = declared_destination("x", &json!({"topic": "a", "batch_size": 1}), None).unwrap();
        let b = declared_destination("x", &json!({"topic": "a", "batch_size": 9}), None).unwrap();
        let c = declared_destination("x", &json!({"topic": "b"}), None).unwrap();
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert!(declared_destination("x", &json!({"topic": "${parent.t}"}), None).is_none());
    }

    fn bound(rows: Vec<Value>) -> Value {
        json!({
            "pipeline": {"sinks": {"default": {
                "type": "postgres",
                "config": {"connection_url": "postgres://secret-host/db"}
            }}},
            "matrix": rows
        })
    }

    fn row(id: &str, table: &str) -> Value {
        json!({"id": id, "sink": {"ref": "default", "config": {"table_name": table}}})
    }

    #[test]
    fn an_unset_schema_is_the_dialects_default_schema() {
        let mut doc = bound(vec![row("a", "t"), row("b", "t")]);
        doc["matrix"][1]["sink"]["config"]["schema"] = json!("public");
        assert!(bound_template_collision(&doc).is_some());
        doc["matrix"][1]["sink"]["config"]["schema"] = json!("other");
        assert!(bound_template_collision(&doc).is_none());
        // Not knowable from the config: not normalised.
        assert_eq!(default_schema("mssql", &json!({})), None);
        assert_eq!(default_schema("kafka", &json!({})), None);
        assert_eq!(default_schema("postgres", &json!({})), Some("public"));
        // A connection that sets its search_path has an unknown default.
        let url = json!({"connection_url": "postgres://h/db?options=-csearch_path%3Dapp"});
        assert_eq!(default_schema("postgres", &url), None);
    }

    #[test]
    fn the_older_kind_spelling_and_a_row_without_a_sink_are_handled() {
        let mut doc = bound(vec![json!({"id": "x"}), row("a", "t"), row("b", "t")]);
        doc["pipeline"]["sinks"]["default"] = json!({
            "kind": "postgres",
            "config": {"connection_url": "postgres://h/db"}
        });
        assert!(bound_template_collision(&doc).is_some());
        // No readable kind: that stream is skipped, the others still compared.
        doc["pipeline"]["sinks"]["default"] = json!({"config": {}});
        assert!(bound_template_collision(&doc).is_none());
    }

    #[test]
    fn two_streams_bound_to_one_table_are_refused_without_naming_a_value() {
        let why =
            bound_template_collision(&bound(vec![row("a", "t"), row("b", "T"), row("c", "u")]));
        // `table_name` is exact on postgres: `t` and `T` are two tables.
        assert!(why.is_none(), "{why:?}");
        let why =
            bound_template_collision(&bound(vec![row("a", "t"), row("c", "u"), row("b", "t")]))
                .unwrap();
        assert!(why.contains("'a' and 'b'"), "{why}");
        assert!(why.contains("table_name"), "{why}");
        assert!(!why.contains("secret-host"), "{why}");
        assert!(
            why.contains("matrix config"),
            "names the escape hatch: {why}"
        );
        // One stream, distinct streams, and a stream with no table are fine.
        assert!(bound_template_collision(&bound(vec![row("a", "t")])).is_none());
        assert!(
            bound_template_collision(&bound(vec![
                json!({"id": "a", "sink": {"ref": "default"}}),
                json!({"id": "b", "sink": {"ref": "default"}}),
            ]))
            .is_none()
        );
        assert!(bound_template_collision(&json!({"pipeline": {}})).is_none());
    }

    #[test]
    fn the_sink_template_config_is_merged_under_the_row() {
        // The table comes from the sink template for both rows.
        let doc = json!({
            "pipeline": {"sinks": {"default": {"kind": "postgres",
                "config": {"connection_url": "postgres://h/db", "table_name": "shared"}}}},
            "matrix": [
                {"id": "a", "sink": {"ref": "default"}},
                {"id": "b", "sink": {"ref": "default", "config": {"batch_size": 3}}}
            ]
        });
        assert!(bound_template_collision(&doc).is_some());
        // A row's own connection is a different destination.
        let doc = json!({
            "pipeline": {"sinks": {"default": {"kind": "postgres",
                "config": {"connection_url": "postgres://h/db", "table_name": "shared"}}}},
            "matrix": [
                {"id": "a", "sink": {"ref": "default"}},
                {"id": "b", "sink": {"ref": "default", "config": {"connection_url": "postgres://h2/db"}}}
            ]
        });
        assert!(bound_template_collision(&doc).is_none());
    }

    #[test]
    fn a_token_valued_destination_compares_as_text_and_a_row_never_meets_itself() {
        let one = |t: &str| row("a", t);
        assert!(bound_template_collision(&bound(vec![one("${secret:T}")])).is_none());
        assert!(
            bound_template_collision(&bound(vec![
                row("a", "${secret:T}"),
                row("b", "${secret:U}")
            ]))
            .is_none()
        );
        assert!(
            bound_template_collision(&bound(vec![
                row("a", "${secret:T}"),
                row("b", "${secret:T}")
            ]))
            .is_some()
        );
        // Per-invocation tokens are not compared.
        assert!(
            bound_template_collision(&bound(vec![
                row("a", "t_${parent.id}"),
                row("b", "t_${parent.id}")
            ]))
            .is_none()
        );
    }
}
