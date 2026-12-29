//! Pure planning logic for the discovery-driven request matrix (#501).
//!
//! A `discover:` row enumerates a value-set at runtime (build source → drain →
//! project `select` → dedup); a `for_each: [dims]` row fans out over the
//! **cartesian product** of those value-sets, one invocation per tuple.
//!
//! Everything here is pure (no I/O): projection, dedup, the cartesian product,
//! the per-tuple interpolation context, and the tuple state-key suffix — so the
//! fan-out semantics are unit-testable without a network. The only I/O (running
//! the discovery source) lives in the executor and feeds [`Dim::values`].

use serde_json::{Map, Value};
use std::collections::HashMap;

/// Hard ceiling on the number of invocations a single `for_each` row may expand
/// to. A cartesian product multiplies quickly; above this the run fails rather
/// than silently spawning an unbounded fleet.
pub const MAX_MATRIX_PRODUCT: usize = 10_000;

/// One resolved discovery dimension: the discovery row id, the alias its
/// projected value is exposed under, and the deduped value-set.
#[derive(Debug, Clone, PartialEq)]
pub struct Dim {
    /// Discovery row id (the `${<id>.<alias>}` reference target).
    pub id: String,
    /// Alias the projected value is exposed under.
    pub alias: String,
    /// Projected, deduped values (first-seen order).
    pub values: Vec<Value>,
}

/// A **collected (list-valued) dimension** (#531): a chained `discover:` row
/// (`for_each: [...]` + `collect: true`) that publishes the *whole* deduped
/// value-set as one list per upstream tuple, keyed by that tuple. A consuming
/// row injects the list into one request (`${<id>.<alias>}` → comma-joined),
/// rather than fanning out one invocation per element.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectedDim {
    /// Discovery row id (the `${<id>.<alias>}` reference target).
    pub id: String,
    /// Alias the collected list is exposed under.
    pub alias: String,
    /// The upstream discovery dimension ids this row fanned out over, in order;
    /// used to compute the tuple key both when storing and when injecting.
    pub dims: Vec<String>,
    /// The collected list per upstream tuple, keyed by [`collected_tuple_key`].
    pub by_tuple: HashMap<String, Vec<Value>>,
}

/// A canonical, symmetric key for one upstream tuple over `dims`, derived from a
/// per-tuple interpolation context (`{dim_id: {alias: value}}`). Both the
/// storing side (the chained discovery, over its own `for_each` dims) and the
/// reading side (a consuming `for_each` row, whose dims are a superset) compute
/// the same key for the same tuple, so a collected list looks up correctly. Pure.
pub fn collected_tuple_key(dims: &[String], ctx: &HashMap<String, Value>) -> String {
    dims.iter()
        .map(|d| {
            let v = ctx.get(d).cloned().unwrap_or(Value::Null);
            format!("{d}={}", serde_json::to_string(&v).unwrap_or_default())
        })
        .collect::<Vec<_>>()
        .join("&")
}

pub(crate) const MAX_DISCOVERY_BYTES: usize = 16 * 1024 * 1024;

pub(crate) fn value_bytes(value: &Value) -> usize {
    let own = std::mem::size_of::<Value>();
    own.saturating_add(match value {
        Value::String(value) => value.len(),
        Value::Array(values) => values.iter().fold(0usize, |size, value| {
            size.saturating_add(value_bytes(value))
        }),
        Value::Object(values) => values.iter().fold(0usize, |size, (key, value)| {
            size.saturating_add(key.len())
                .saturating_add(value_bytes(value))
        }),
        _ => 0,
    })
}

pub(crate) fn reserve_context_bytes(
    remaining: &mut usize,
    bytes: usize,
) -> crate::error::CliResult<()> {
    *remaining = remaining.checked_sub(bytes).ok_or_else(|| {
        crate::error::CliError::Config(format!(
            "fan_out tuple contexts exceed the {MAX_DISCOVERY_BYTES}-byte limit"
        ))
    })?;
    Ok(())
}

pub fn inject_collected(
    ctx: &mut HashMap<String, Value>,
    collected: &[CollectedDim],
) -> crate::error::CliResult<()> {
    let mut remaining = MAX_DISCOVERY_BYTES;
    for dim in collected {
        inject_collected_dim(ctx, dim, &mut remaining)?;
    }
    Ok(())
}

pub(crate) fn inject_collected_dim(
    ctx: &mut HashMap<String, Value>,
    dim: &CollectedDim,
    remaining: &mut usize,
) -> crate::error::CliResult<()> {
    use crate::error::CliError;
    if let Some(axis) = dim.dims.iter().find(|axis| !ctx.contains_key(*axis)) {
        return Err(CliError::Config(format!(
            "fan_out: collected row '{}' requires consumer axis '{axis}'",
            dim.id
        )));
    }
    let key = collected_tuple_key(&dim.dims, ctx);
    let values = dim.by_tuple.get(&key).ok_or_else(|| {
        CliError::Config(format!(
            "fan_out: collected row '{}' has no result for the consumer tuple",
            dim.id
        ))
    })?;
    let bytes = values
        .iter()
        .fold(dim.id.len() + dim.alias.len(), |size, value| {
            size.saturating_add(value_bytes(value))
        });
    reserve_context_bytes(remaining, bytes)?;
    ctx.insert(
        dim.id.clone(),
        Value::Object(Map::from_iter([(
            dim.alias.clone(),
            Value::Array(values.clone()),
        )])),
    );
    Ok(())
}

/// Project `select` (a JSONPath; a bare `a.b` path is read as `$.a.b`) from
/// each record and dedup the results in first-seen order. A path matching
/// several values in one record (a wildcard) contributes each. `null` /
/// missing projections are skipped. `$` (or `""`) selects the whole record.
/// An invalid path projects nothing — [`check_select`] refuses it at load
/// time. Pure.
pub fn project_dedup(records: &[Value], select: &str) -> Vec<Value> {
    project_dedup_counted(records, select).values
}

/// What [`project_dedup_counted`] produced.
#[derive(Debug, Clone, PartialEq)]
pub struct Projection {
    /// The distinct projected values, first-seen order.
    pub values: Vec<Value>,
    /// Records whose projection was missing or `null`.
    pub skipped: usize,
}

/// [`project_dedup`], also counting the records it skipped. Pure.
pub fn project_dedup_counted(records: &[Value], select: &str) -> Projection {
    let mut acc = ProjectionAcc::new(select);
    acc.push(records);
    acc.finish()
}

/// [`project_dedup_counted`] fed page by page, holding only the distinct
/// projected values, never the records.
#[derive(Debug)]
pub struct ProjectionAcc {
    path: Option<String>,
    seen: std::collections::HashSet<String>,
    out: Vec<Value>,
    skipped: usize,
    records: usize,
}

impl ProjectionAcc {
    pub fn new(select: &str) -> Self {
        Self {
            path: select_path(select),
            seen: Default::default(),
            out: Vec::new(),
            skipped: 0,
            records: 0,
        }
    }

    /// Project one page of records.
    pub fn push(&mut self, records: &[Value]) {
        self.try_push(records, usize::MAX, |_| Ok(()))
            .expect("unlimited projection");
    }

    pub(crate) fn try_push(
        &mut self,
        records: &[Value],
        limit: usize,
        mut reserve: impl FnMut(usize) -> crate::error::CliResult<()>,
    ) -> crate::error::CliResult<()> {
        self.records += records.len();
        for rec in records {
            let matches = match &self.path {
                None => vec![rec],
                Some(p) => faucet_core::util::query_records(rec, p).unwrap_or_default(),
            };
            let mut any = false;
            for v in matches {
                if v.is_null() {
                    continue;
                }
                any = true;
                let bytes = value_bytes(v);
                if limit != usize::MAX && bytes > MAX_DISCOVERY_BYTES {
                    return Err(crate::error::CliError::Config(format!(
                        "fan_out discovery value exceeds the {MAX_DISCOVERY_BYTES}-byte limit"
                    )));
                }
                let key = faucet_core::util::canonical_json(v);
                if !self.seen.contains(&key) {
                    if self.out.len() >= limit {
                        return Err(crate::error::CliError::Config(format!(
                            "fan_out discovery exceeds the {limit}-value limit"
                        )));
                    }
                    reserve(bytes.saturating_add(key.len()))?;
                    self.seen.insert(key);
                    self.out.push(v.clone());
                }
            }
            if !any {
                self.skipped += 1;
            }
        }
        Ok(())
    }

    /// Records seen so far.
    pub fn records(&self) -> usize {
        self.records
    }

    pub fn finish(self) -> Projection {
        Projection {
            values: self.out,
            skipped: self.skipped,
        }
    }
}

/// Refuse a `fan_out.select` that is not a valid JSONPath. Pure.
pub fn check_select(select: &str) -> Result<(), String> {
    match select_path(select) {
        None => Ok(()),
        Some(p) => faucet_core::util::extract_records(&Value::Null, Some(&p))
            .map(|_| ())
            .map_err(|e| e.to_string()),
    }
}

/// The JSONPath `select` names; `None` = the whole record. A bare or
/// `$.`-prefixed dot path whose segments are not JSONPath shorthand names
/// (`account-id`, `meta.2fa_id`) keeps its earlier meaning: each segment is a
/// key looked up verbatim.
fn select_path(select: &str) -> Option<String> {
    let s = select.trim();
    if s.is_empty() || s == "$" {
        return None;
    }
    let path = if s.starts_with('$') {
        s.to_string()
    } else {
        format!("$.{s}")
    };
    if parses(&path) {
        return Some(path);
    }
    Some(
        dot_path_as_brackets(s)
            .filter(|p| parses(p))
            .unwrap_or(path),
    )
}

fn parses(path: &str) -> bool {
    faucet_core::util::extract_records(&Value::Null, Some(path)).is_ok()
}

/// `a.b-c` / `$.a.b-c` / `$id` / `Account Name` as `$['a']['b-c']`, for a
/// dot path that names no bracket selector; `None` otherwise. Any other text
/// in a segment (a space, `@`, `*`, `(`, `?`) is part of the key: inside
/// `['…']` it cannot mean anything else.
fn dot_path_as_brackets(select: &str) -> Option<String> {
    let body = select
        .strip_prefix("$.")
        .or_else(|| select.strip_prefix('$'))
        .unwrap_or(select);
    if body.is_empty() || body.contains(['[', ']']) || body.chars().any(char::is_control) {
        return None;
    }
    let mut out = String::from("$");
    for seg in body.split('.') {
        let quote = if !seg.contains('\'') {
            '\''
        } else if !seg.contains('"') {
            '"'
        } else {
            return None;
        };
        if seg.is_empty() || seg.contains('\\') {
            return None;
        }
        out.push('[');
        out.push(quote);
        out.push_str(seg);
        out.push(quote);
        out.push(']');
    }
    Some(out)
}

/// Text identity of a value for dedup, with object keys sorted so two
/// objects that compare equal always produce the same key.
/// The number of invocations `dims` expands to (the product of the value-set
/// sizes). Returns `0` if any dimension is empty. Saturating, so it never
/// overflows; compare against [`MAX_MATRIX_PRODUCT`]. Pure.
pub fn product_size(dims: &[Dim]) -> usize {
    if dims.is_empty() {
        return 0;
    }
    dims.iter()
        .map(|d| d.values.len())
        .try_fold(1usize, |acc, n| acc.checked_mul(n))
        .unwrap_or(usize::MAX)
}

/// Build the cartesian product of the dimensions as per-tuple interpolation
/// contexts. Each context maps `dim_id -> { alias: value }`, so a token
/// `${dim_id.alias}` resolves to that tuple's value via the same
/// `interpolate_record` path the parent/child matrix uses. An empty dimension
/// yields no tuples. Pure.
pub fn cartesian(dims: &[Dim]) -> Vec<HashMap<String, Value>> {
    if dims.is_empty() || dims.iter().any(|d| d.values.is_empty()) {
        return Vec::new();
    }
    let mut out: Vec<HashMap<String, Value>> = vec![HashMap::new()];
    for dim in dims {
        let mut next = Vec::with_capacity(out.len() * dim.values.len());
        for base in &out {
            for v in &dim.values {
                let mut ctx = base.clone();
                let mut obj = Map::new();
                obj.insert(dim.alias.clone(), v.clone());
                ctx.insert(dim.id.clone(), Value::Object(obj));
                next.push(ctx);
            }
        }
        out = next;
    }
    out
}

/// Render one fan-out value as a state-key segment (#789 CLI-52/CLI-53) — see
/// [`faucet_core::state_key::encode_component`].
pub fn state_key_component(raw: &str, allow_separators: bool) -> String {
    faucet_core::state_key::encode_component(raw, allow_separators)
}

/// Typed product tuple suffix in declared dimension order. The version segment
/// keeps old untyped checkpoints out of the typed namespace.
pub fn tuple_state_key_suffix(dims: &[Dim], ctx: &HashMap<String, Value>) -> String {
    let mut suffix = String::from("tuple-v2");
    for dim in dims {
        let value = ctx
            .get(&dim.id)
            .and_then(|object| object.get(&dim.alias))
            .map(faucet_core::util::canonical_json)
            .unwrap_or_default();
        suffix.push('/');
        suffix.push_str(&state_key_component(&dim.alias, false));
        suffix.push(':');
        suffix.push_str(&state_key_component(&value, false));
    }
    suffix
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn project_dedup_dotpath_and_dollar() {
        let recs = vec![
            json!({"id": 1, "name": "a"}),
            json!({"id": 2, "name": "b"}),
            json!({"id": 1, "name": "c"}), // dup id
        ];
        assert_eq!(project_dedup(&recs, "$.id"), vec![json!(1), json!(2)]);
        assert_eq!(project_dedup(&recs, "id"), vec![json!(1), json!(2)]);
        // `$` selects whole records (all distinct here).
        assert_eq!(project_dedup(&recs, "$").len(), 3);
    }

    #[test]
    fn project_dedup_skips_null_and_missing() {
        let recs = vec![
            json!({"id": 1}),
            json!({"id": null}),
            json!({"other": 9}), // missing `id`
            json!({"id": 2}),
        ];
        assert_eq!(project_dedup(&recs, "$.id"), vec![json!(1), json!(2)]);
    }

    #[test]
    fn project_nested_path() {
        let recs = vec![
            json!({"meta": {"code": "X"}}),
            json!({"meta": {"code": "Y"}}),
        ];
        assert_eq!(
            project_dedup(&recs, "$.meta.code"),
            vec![json!("X"), json!("Y")]
        );
    }

    /// A dot path with keys JSONPath shorthand cannot spell still projects.
    #[test]
    fn legacy_dot_paths_still_project() {
        let recs = vec![json!({
            "account-id": 7,
            "id": 3,
            "Account Name": "Acme",
            "meta": {"2fa_id": "q", "o'k": 1, "display name": "d", "@type": "t", "n(1)?*": 5}
        })];
        assert_eq!(project_dedup(&recs, "account-id"), vec![json!(7)]);
        assert_eq!(project_dedup(&recs, "$.account-id"), vec![json!(7)]);
        assert_eq!(project_dedup(&recs, "meta.2fa_id"), vec![json!("q")]);
        assert_eq!(project_dedup(&recs, "$id"), vec![json!(3)]);
        assert_eq!(project_dedup(&recs, "meta.o'k"), vec![json!(1)]);
        assert_eq!(project_dedup(&recs, "Account Name"), vec![json!("Acme")]);
        assert_eq!(project_dedup(&recs, "$.Account Name"), vec![json!("Acme")]);
        assert_eq!(project_dedup(&recs, "meta.display name"), vec![json!("d")]);
        assert_eq!(project_dedup(&recs, "meta.@type"), vec![json!("t")]);
        assert_eq!(project_dedup(&recs, "meta.n(1)?*"), vec![json!(5)]);
        for p in ["Account Name", "meta.display name", "meta.@type"] {
            assert!(check_select(p).is_ok(), "{p}");
        }
    }

    #[test]
    fn select_is_jsonpath() {
        let recs = vec![
            json!({"account-id": "a", "items": [{"id": 1}, {"id": 2}], "a.b": "dotted"}),
            json!({"account-id": "b", "items": [{"id": 2}, {"id": 3}], "a.b": null}),
        ];
        assert_eq!(
            project_dedup(&recs, "$['account-id']"),
            vec![json!("a"), json!("b")]
        );
        assert_eq!(
            project_dedup(&recs, "$.items[0].id"),
            vec![json!(1), json!(2)]
        );
        assert_eq!(
            project_dedup(&recs, "$.items[*].id"),
            vec![json!(1), json!(2), json!(3)]
        );
        let p = project_dedup_counted(&recs, "$['a.b']");
        assert_eq!(p.values, vec![json!("dotted")]);
        assert_eq!(p.skipped, 1);
        assert_eq!(project_dedup_counted(&recs, "$.nope").skipped, 2);
    }

    #[test]
    fn an_invalid_select_is_refused() {
        assert!(check_select("$.items[").is_err());
        assert!(check_select("$['account-id']").is_ok());
        for legacy in ["account-id", "$.account-id", "meta.2fa_id", "$id"] {
            assert!(check_select(legacy).is_ok(), "{legacy}");
        }
        assert!(check_select("$.items[?").is_err());
        assert!(check_select("id").is_ok());
        assert!(check_select("$").is_ok());
    }

    fn dim(id: &str, alias: &str, vals: Vec<Value>) -> Dim {
        Dim {
            id: id.into(),
            alias: alias.into(),
            values: vals,
        }
    }

    #[test]
    fn cartesian_two_dims_is_product() {
        let dims = vec![
            dim("subs", "subsidiary_id", vec![json!(1), json!(2)]),
            dim(
                "fields",
                "field_id",
                vec![json!("a"), json!("b"), json!("c")],
            ),
        ];
        let ctxs = cartesian(&dims);
        assert_eq!(ctxs.len(), 6);
        // First tuple pairs the first value of each dim.
        assert_eq!(ctxs[0]["subs"]["subsidiary_id"], json!(1));
        assert_eq!(ctxs[0]["fields"]["field_id"], json!("a"));
        // Product covers every combination.
        let pairs: Vec<(Value, Value)> = ctxs
            .iter()
            .map(|c| {
                (
                    c["subs"]["subsidiary_id"].clone(),
                    c["fields"]["field_id"].clone(),
                )
            })
            .collect();
        assert!(pairs.contains(&(json!(2), json!("c"))));
    }

    #[test]
    fn cartesian_single_dim() {
        let dims = vec![dim("d", "v", vec![json!(1), json!(2)])];
        let ctxs = cartesian(&dims);
        assert_eq!(ctxs.len(), 2);
        assert_eq!(ctxs[1]["d"]["v"], json!(2));
    }

    #[test]
    fn cartesian_empty_dim_yields_nothing() {
        let dims = vec![dim("a", "x", vec![json!(1)]), dim("b", "y", vec![])];
        assert!(cartesian(&dims).is_empty());
        assert!(cartesian(&[]).is_empty());
    }

    #[test]
    fn product_size_math() {
        assert_eq!(product_size(&[]), 0);
        assert_eq!(
            product_size(&[
                dim("a", "x", vec![json!(1), json!(2)]),
                dim("b", "y", vec![json!(1)])
            ]),
            2
        );
        assert_eq!(
            product_size(&[dim("a", "x", vec![]), dim("b", "y", vec![json!(1)])]),
            0
        );
    }

    #[test]
    fn collected_tuple_key_symmetric_between_store_and_read() {
        // The chained discovery stores over its own dims; the consuming row reads
        // over its (superset) dims. For the shared upstream tuple the key matches.
        let dims = vec!["types".to_string()];
        let store_ctx: HashMap<String, Value> =
            [("types".to_string(), json!({"name": "deal"}))].into();
        // Consuming row's ctx also has an extra axis, but the key uses only `dims`.
        let read_ctx: HashMap<String, Value> = [
            ("types".to_string(), json!({"name": "deal"})),
            ("other".to_string(), json!({"x": 1})),
        ]
        .into();
        assert_eq!(
            collected_tuple_key(&dims, &store_ctx),
            collected_tuple_key(&dims, &read_ctx)
        );
    }

    #[test]
    fn inject_collected_puts_the_list_into_ctx() {
        let cd = CollectedDim {
            id: "props".into(),
            alias: "name".into(),
            dims: vec!["types".into()],
            by_tuple: [(
                collected_tuple_key(
                    &["types".into()],
                    &[("types".to_string(), json!({"name": "deal"}))].into(),
                ),
                vec![json!("amount"), json!("stage")],
            )]
            .into(),
        };
        let mut ctx: HashMap<String, Value> =
            [("types".to_string(), json!({"name": "deal"}))].into();
        inject_collected(&mut ctx, std::slice::from_ref(&cd)).unwrap();
        assert_eq!(ctx["props"]["name"], json!(["amount", "stage"]));

        let mut miss: HashMap<String, Value> =
            [("types".to_string(), json!({"name": "ticket"}))].into();
        assert!(inject_collected(&mut miss, std::slice::from_ref(&cd)).is_err());
        let mut empty = cd.clone();
        empty
            .by_tuple
            .insert(collected_tuple_key(&empty.dims, &miss), Vec::new());
        inject_collected(&mut miss, &[empty]).unwrap();
        assert_eq!(miss["props"]["name"], json!([]));

        assert!(
            inject_collected(&mut HashMap::new(), &[cd])
                .unwrap_err()
                .to_string()
                .contains("consumer axis")
        );
    }

    #[test]
    fn tuple_state_key_is_stable_and_ordered() {
        let dims = vec![
            dim("subs", "subsidiary_id", vec![json!(1)]),
            dim("fields", "field_id", vec![json!("a")]),
        ];
        let ctxs = cartesian(&dims);
        let suffix = tuple_state_key_suffix(&dims, &ctxs[0]);
        assert!(
            suffix.starts_with("tuple-v2/subsidiary_id:1/field_id:a.h"),
            "{suffix}"
        );
        faucet_core::state::validate_state_key(&format!("p::row::{suffix}")).unwrap();
    }

    #[test]
    fn typed_tuple_keys_never_reuse_an_untyped_checkpoint() {
        let dims = [dim("ids", "id", vec![json!(1), json!("1")])];
        let contexts = cartesian(&dims);
        let number = tuple_state_key_suffix(&dims, &contexts[0]);
        let text = tuple_state_key_suffix(&dims, &contexts[1]);
        assert_ne!(number, text);
        assert_ne!(number, "id:1");
        assert_ne!(text, "id:1");
    }

    #[test]
    fn projection_refuses_a_new_value_at_the_limit_but_allows_duplicates() {
        let mut projection = ProjectionAcc::new("$");
        projection
            .try_push(&[json!(1), json!(1)], 1, |_| Ok(()))
            .unwrap();
        assert!(projection.try_push(&[json!(2)], 1, |_| Ok(())).is_err());
        assert_eq!(projection.finish().values, vec![json!(1)]);
    }

    #[test]
    fn projection_stops_before_retaining_an_over_budget_match() {
        let mut projection = ProjectionAcc::new("$.values[*]");
        let input = [json!({"values": ["first", "second", "third"]})];
        let mut remaining = value_bytes(&json!("first")) + json!("first").to_string().len();
        let error = projection.try_push(&input, 10, |bytes| {
            reserve_context_bytes(&mut remaining, bytes)
        });
        assert!(error.is_err());
        assert_eq!(projection.finish().values, vec![json!("first")]);
    }

    #[test]
    fn tuple_state_key_encodes_values_outside_the_key_charset() {
        let dims = vec![dim(
            "users",
            "email",
            vec![
                json!("a@x.com"),
                json!("b@x.com"),
                json!("a b"),
                json!("x::y"),
            ],
        )];
        let ctxs = cartesian(&dims);
        let keys: Vec<String> = ctxs
            .iter()
            .map(|c| format!("p::row::{}", tuple_state_key_suffix(&dims, c)))
            .collect();
        for k in &keys {
            faucet_core::state::validate_state_key(k).unwrap();
        }
        let distinct: std::collections::HashSet<_> = keys.iter().collect();
        assert_eq!(distinct.len(), keys.len(), "{keys:?}");
        assert!(
            keys[0].starts_with("p::row::tuple-v2/email:ax.com.h"),
            "{}",
            keys[0]
        );
        assert_eq!(
            keys,
            ctxs.iter()
                .map(|c| format!("p::row::{}", tuple_state_key_suffix(&dims, c)))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn project_dedup_keeps_first_occurrence_order_across_many_values() {
        let mut recs: Vec<Value> = (0..5000).map(|i| json!({ "v": i % 2500 })).collect();
        recs.push(json!({ "v": { "b": 1, "a": 2 } }));
        recs.push(json!({ "v": { "a": 2, "b": 1 } }));
        recs.push(json!({ "v": "1" }));
        let out = project_dedup(&recs, "v");
        assert_eq!(out.len(), 2502);
        assert_eq!(out[0], json!(0));
        assert_eq!(out[2499], json!(2499));
        assert_eq!(out[2500], json!({ "a": 2, "b": 1 }));
        assert_eq!(out[2501], json!("1"));
    }

    #[test]
    fn state_key_component_keeps_legal_values_and_hashes_the_rest() {
        assert_eq!(state_key_component("cust-42_a.b", false), "cust-42_a.b");
        assert_eq!(state_key_component("a/b:c", true), "a/b:c");
        assert_ne!(state_key_component("a/b:c", false), "a/b:c");
        for raw in ["", "x::y", ":x", "y:", "émoji", &"z".repeat(65)] {
            let c = state_key_component(raw, true);
            assert!(c.contains(".h"), "{raw:?} → {c}");
            faucet_core::state::validate_state_key(&format!("p::r::{c}")).unwrap();
        }
        assert_ne!(
            state_key_component("a b", true),
            state_key_component("a  b", true)
        );
    }
}
