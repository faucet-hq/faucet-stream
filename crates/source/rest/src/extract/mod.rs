//! Record extraction from API responses.

pub mod jsonpath;

pub use jsonpath::extract_records;

use crate::config::RecordsMultiSpec;
use faucet_core::FaucetError;
use jsonpath_rust::JsonPath;
use serde_json::Value;
use std::collections::HashMap;

/// Central record-extraction entry point used by both the paginated stream loop
/// and the async-job fetch path. Routes to the right extraction mode:
///
/// - `records_multi` (#548) — several op-stamped arrays in one page.
/// - `record_ancestors` (#549) — nested `records_path` with enclosing ancestor
///   fields lifted onto each record.
/// - otherwise — the classic single `records_path` (or whole-body) extraction.
pub fn extract_configured(
    body: &Value,
    records_path: Option<&str>,
    record_ancestors: Option<&HashMap<String, String>>,
    records_multi: &[RecordsMultiSpec],
    op_field: &str,
) -> Result<Vec<Value>, FaucetError> {
    if !records_multi.is_empty() {
        return extract_multi(body, records_multi, op_field);
    }
    match record_ancestors {
        Some(anc) if !anc.is_empty() => {
            let rp = records_path.ok_or_else(|| {
                FaucetError::Config("rest: `record_ancestors` requires `records_path`".into())
            })?;
            extract_with_ancestors(body, rp, anc)
        }
        _ => extract_records(body, records_path),
    }
}

/// Multi-array fan-out (#548): extract every configured array and stamp each
/// record with its spec's op value under `op_field`. All records from all specs
/// are returned in one flat vec (declared order), for emission in one page.
pub fn extract_multi(
    body: &Value,
    specs: &[RecordsMultiSpec],
    op_field: &str,
) -> Result<Vec<Value>, FaucetError> {
    let mut out = Vec::new();
    for spec in specs {
        let records = extract_records(body, Some(&spec.path))?;
        for mut rec in records {
            if let Some(map) = rec.as_object_mut() {
                map.insert(op_field.to_owned(), Value::String(spec.op.clone()));
            }
            out.push(rec);
        }
    }
    Ok(out)
}

/// Split a nested `records_path` into `(ancestor_path, remainder)` at the FIRST
/// array wildcard `[*]`. For `"$.data[*].data.object"` this yields
/// `("$.data[*]", ".data.object")`. Returns `None` when there is no `[*]`.
fn split_ancestor_path(records_path: &str) -> Option<(String, String)> {
    let idx = records_path.find("[*]")?;
    let ancestor = format!("{}[*]", &records_path[..idx]);
    let remainder = records_path[idx + "[*]".len()..].to_owned();
    Some((ancestor, remainder))
}

/// The JSONPath a path relative to a node stands for: an empty one is the
/// node itself (`None`).
fn relative_query(rel: &str) -> Option<String> {
    let rel = rel.trim();
    if rel.is_empty() {
        None
    } else if rel.starts_with('$') {
        Some(rel.to_owned())
    } else if rel.starts_with('.') || rel.starts_with('[') {
        Some(format!("${rel}"))
    } else {
        Some(format!("$.{rel}"))
    }
}

/// A relative path parsed at most once per extraction, at its first use (so a
/// bad path fails exactly where it used to: never on a page with no ancestor
/// element, at the first element otherwise).
struct Relative {
    query: Option<String>,
    compiled: std::cell::OnceCell<Result<jsonpath_rust::parser::model::JpQuery, String>>,
}

impl Relative {
    fn new(rel: &str) -> Self {
        Self {
            query: relative_query(rel),
            compiled: std::cell::OnceCell::new(),
        }
    }

    /// The values matched relative to `node`; an empty path is the node.
    /// Same result as `node.query(..)` on the equivalent absolute path: that
    /// call is `js_path_process(&parse_json_path(path)?, node)`.
    fn run(&self, node: &Value) -> Result<Vec<Value>, FaucetError> {
        let Some(query) = &self.query else {
            return Ok(vec![node.clone()]);
        };
        let compiled = self.compiled.get_or_init(|| {
            jsonpath_rust::parser::parse_json_path(query).map_err(|e| format!("{e}"))
        });
        let compiled = compiled
            .as_ref()
            .map_err(|e| FaucetError::JsonPath(e.clone()))?;
        let results = jsonpath_rust::query::js_path_process(compiled, node)
            .map_err(|e| FaucetError::JsonPath(format!("{e}")))?;
        Ok(results.into_iter().map(|r| r.val().clone()).collect())
    }
}

/// Envelope-ancestor lifting (#549): select each `[*]` array-element ancestor,
/// resolve the leaf record(s) beneath it, and copy the named ancestor-relative
/// paths onto every emitted record.
pub fn extract_with_ancestors(
    body: &Value,
    records_path: &str,
    ancestors: &HashMap<String, String>,
) -> Result<Vec<Value>, FaucetError> {
    let (ancestor_path, remainder) = split_ancestor_path(records_path).ok_or_else(|| {
        FaucetError::Config(format!(
            "rest: `record_ancestors` requires a `records_path` containing an array wildcard `[*]` \
             (got '{records_path}')"
        ))
    })?;

    let ancestor_nodes = body
        .query(&ancestor_path)
        .map_err(|e| FaucetError::JsonPath(format!("{e}")))?;

    // Each relative path is parsed once for the whole page, not once per
    // ancestor element (GAP12-L2).
    let lifted_paths: Vec<(&String, Relative)> = ancestors
        .iter()
        .map(|(dest, rel)| (dest, Relative::new(rel)))
        .collect();
    let leaf_path = Relative::new(&remainder);

    let mut out = Vec::new();
    for anc in ancestor_nodes {
        // Resolve the ancestor field values once per ancestor element.
        let mut lifted: Vec<(String, Value)> = Vec::with_capacity(ancestors.len());
        for (dest, rel) in &lifted_paths {
            if let Some(v) = rel.run(anc)?.into_iter().next() {
                lifted.push(((*dest).clone(), v));
            }
        }
        // Resolve the leaf record(s) beneath this ancestor and stamp them.
        for mut leaf in leaf_path.run(anc)? {
            if let Some(map) = leaf.as_object_mut() {
                for (dest, v) in &lifted {
                    map.insert(dest.clone(), v.clone());
                }
            }
            out.push(leaf);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event_feed() -> Value {
        // Event-feed-shaped body: an outer `data[*]` envelope carrying the
        // event id/created, with the real object nested at `.data.object`.
        json!({
            "data": [
                {
                    "id": "evt_1",
                    "created": 1000,
                    "type": "invoice.paid",
                    "data": { "object": { "id": "in_1", "amount": 500 } }
                },
                {
                    "id": "evt_2",
                    "created": 2000,
                    "type": "invoice.paid",
                    "data": { "object": { "id": "in_2", "amount": 700 } }
                }
            ]
        })
    }

    /// `query_relative` and `extract_with_ancestors` as they were before the
    /// paths were parsed once: the oracle for the differential test.
    fn reference_query_relative(node: &Value, rel: &str) -> Result<Vec<Value>, FaucetError> {
        let rel = rel.trim();
        if rel.is_empty() {
            return Ok(vec![node.clone()]);
        }
        let query = if rel.starts_with('$') {
            rel.to_owned()
        } else if rel.starts_with('.') || rel.starts_with('[') {
            format!("${rel}")
        } else {
            format!("$.{rel}")
        };
        let results = node
            .query(&query)
            .map_err(|e| FaucetError::JsonPath(format!("{e}")))?;
        Ok(results.into_iter().cloned().collect())
    }

    fn reference_extract(
        body: &Value,
        records_path: &str,
        ancestors: &HashMap<String, String>,
    ) -> Result<Vec<Value>, FaucetError> {
        let (ancestor_path, remainder) = split_ancestor_path(records_path).unwrap();
        let nodes = body
            .query(&ancestor_path)
            .map_err(|e| FaucetError::JsonPath(format!("{e}")))?;
        let mut out = Vec::new();
        for anc in nodes {
            let mut lifted: Vec<(String, Value)> = Vec::new();
            for (dest, rel) in ancestors {
                if let Some(v) = reference_query_relative(anc, rel)?.into_iter().next() {
                    lifted.push((dest.clone(), v));
                }
            }
            for mut leaf in reference_query_relative(anc, &remainder)? {
                if let Some(map) = leaf.as_object_mut() {
                    for (dest, v) in &lifted {
                        map.insert(dest.clone(), v.clone());
                    }
                }
                out.push(leaf);
            }
        }
        Ok(out)
    }

    /// GAP12-L2: the once-parsed paths extract what the per-element parse did,
    /// for absolute, dotted, bracketed and empty relative paths, filters, a
    /// path that matches nothing, a malformed path on a page with ancestors
    /// (same error) and on a page with none (no error).
    #[test]
    fn compiled_relative_paths_equal_the_per_element_parse() {
        let body = json!({"data": [
            {"id": "a", "meta": {"k": 1}, "tags": ["x", "y"], "items": [{"n": 1}, {"n": 2}]},
            {"id": "b", "meta": {"k": 2}, "tags": [], "items": []},
            {"id": "c", "items": [{"n": 3}]}
        ], "empty": []});
        let leafs = [
            "$.data[*]",
            "$.data[*].items[*]",
            "$.data[*].items[?@.n > 1]",
            "$.data[*].meta",
            "$.data[*].tags[*]",
            "$.data[*].missing",
        ];
        let rels: [&[(&str, &str)]; 5] = [
            &[],
            &[("i", "id")],
            &[("i", ".id"), ("k", "meta.k"), ("t", "$.tags[0]")],
            &[("n", "items[0].n"), ("none", "nope.deeper"), ("w", " ")],
            &[("f", "items[?@.n > 1].n")],
        ];
        for leaf in leafs {
            for r in rels {
                let ancestors: HashMap<String, String> = r
                    .iter()
                    .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
                    .collect();
                let new = extract_with_ancestors(&body, leaf, &ancestors);
                let old = reference_extract(&body, leaf, &ancestors);
                match (new, old) {
                    (Ok(a), Ok(b)) => assert_eq!(a, b, "{leaf} {r:?}"),
                    (Err(a), Err(b)) => assert_eq!(a.to_string(), b.to_string()),
                    (a, b) => panic!("{leaf} {r:?}: {a:?} vs {b:?}"),
                }
            }
        }
        // A malformed relative path: an error where there is an element, none
        // where there is not.
        let bad = HashMap::from([("x".to_owned(), "a[".to_owned())]);
        let new = extract_with_ancestors(&body, "$.data[*].id", &bad).unwrap_err();
        let old = reference_extract(&body, "$.data[*].id", &bad).unwrap_err();
        assert_eq!(new.to_string(), old.to_string());
        assert!(
            extract_with_ancestors(&body, "$.empty[*].id", &bad)
                .unwrap()
                .is_empty()
        );
        assert!(
            reference_extract(&body, "$.empty[*].id", &bad)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn record_ancestors_lifts_envelope_fields() {
        let anc = HashMap::from([
            ("event_id".to_owned(), "id".to_owned()),
            ("event_created".to_owned(), "created".to_owned()),
        ]);
        let out = extract_with_ancestors(&event_feed(), "$.data[*].data.object", &anc).unwrap();
        assert_eq!(out.len(), 2);

        assert_eq!(out[0]["id"], "in_1");
        assert_eq!(out[0]["amount"], 500);
        assert_eq!(out[0]["event_id"], "evt_1");
        assert_eq!(out[0]["event_created"], 1000);

        assert_eq!(out[1]["id"], "in_2");
        assert_eq!(out[1]["event_id"], "evt_2");
        assert_eq!(out[1]["event_created"], 2000);
    }

    #[test]
    fn record_ancestors_skips_absent_ancestor_fields() {
        // An ancestor-relative path that matches nothing is simply not copied.
        let anc = HashMap::from([("missing".to_owned(), "nope".to_owned())]);
        let out = extract_with_ancestors(&event_feed(), "$.data[*].data.object", &anc).unwrap();
        assert_eq!(out.len(), 2);
        assert!(out[0].get("missing").is_none());
        assert_eq!(out[0]["id"], "in_1");
    }

    #[test]
    fn split_ancestor_path_splits_at_first_wildcard() {
        assert_eq!(
            split_ancestor_path("$.data[*].data.object"),
            Some(("$.data[*]".to_owned(), ".data.object".to_owned()))
        );
        assert_eq!(
            split_ancestor_path("$.items[*]"),
            Some(("$.items[*]".to_owned(), String::new()))
        );
        assert_eq!(split_ancestor_path("$.data"), None);
    }

    #[test]
    fn extract_multi_stamps_op_marker() {
        let body = json!({
            "added":    [{"id": 1}, {"id": 2}],
            "modified": [{"id": 3}],
            "removed":  [{"id": 4}]
        });
        let specs = vec![
            RecordsMultiSpec {
                path: "$.added[*]".into(),
                op: "upsert".into(),
            },
            RecordsMultiSpec {
                path: "$.modified[*]".into(),
                op: "upsert".into(),
            },
            RecordsMultiSpec {
                path: "$.removed[*]".into(),
                op: "delete".into(),
            },
        ];
        let out = extract_multi(&body, &specs, "_op").unwrap();
        assert_eq!(out.len(), 4);
        assert_eq!(out[0]["id"], 1);
        assert_eq!(out[0]["_op"], "upsert");
        assert_eq!(out[2]["id"], 3);
        assert_eq!(out[2]["_op"], "upsert");
        assert_eq!(out[3]["id"], 4);
        assert_eq!(out[3]["_op"], "delete");
    }

    #[test]
    fn extract_multi_handles_missing_and_empty_arrays() {
        let body = json!({ "added": [{"id": 1}], "removed": [] });
        let specs = vec![
            RecordsMultiSpec {
                path: "$.added[*]".into(),
                op: "u".into(),
            },
            RecordsMultiSpec {
                path: "$.modified[*]".into(), // absent
                op: "u".into(),
            },
            RecordsMultiSpec {
                path: "$.removed[*]".into(), // empty
                op: "d".into(),
            },
        ];
        let out = extract_multi(&body, &specs, "_op").unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["_op"], "u");
    }

    #[test]
    fn extract_configured_routes_by_mode() {
        // Multi mode.
        let body = json!({ "added": [{"id": 1}], "removed": [{"id": 2}] });
        let specs = vec![
            RecordsMultiSpec {
                path: "$.added[*]".into(),
                op: "upsert".into(),
            },
            RecordsMultiSpec {
                path: "$.removed[*]".into(),
                op: "delete".into(),
            },
        ];
        let out = extract_configured(&body, None, None, &specs, "_op").unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[1]["_op"], "delete");

        // Ancestor mode.
        let anc = HashMap::from([("event_id".to_owned(), "id".to_owned())]);
        let out = extract_configured(
            &event_feed(),
            Some("$.data[*].data.object"),
            Some(&anc),
            &[],
            "_op",
        )
        .unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0]["event_id"], "evt_1");

        // Classic mode.
        let body = json!({ "items": [{"id": 9}] });
        let out = extract_configured(&body, Some("$.items[*]"), None, &[], "_op").unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["id"], 9);
    }
}
