//! PII detection + column-level masking policies (issue #206): a declarative,
//! destination-scoped policy that classifies sensitive fields — by field-name
//! pattern, by value detector (email / card-with-Luhn / SSN / phone / IPv4), or
//! by explicit field list — and rewrites them per action (`redact` / `hash` /
//! `tokenize` / `partial`).
//!
//! **Ordering.** The masking pass runs *first* in the page loop — before the
//! quality, contract, and schema-drift passes and before every sink write. So
//! every downstream consumer (those passes, the sink, the DLQ, and the
//! sink-side lineage sample) observes only masked values; PII never leaks to a
//! sink, a dead-letter queue, or a lineage facet. Masking is value-only and
//! key-preserving, and it keeps determinism (equal inputs → equal masked
//! outputs), non-null-ness, and per-key uniqueness, so the later quality /
//! contract checks stay meaningful over masked data.
//!
//! Masking never fails a run or quarantines a record: matching fields are
//! rewritten in place. The pipeline wires metrics in `instrumented_apply_masking`.

pub mod compile;
pub mod config;
pub mod detect;
mod hash;
pub mod proof;

pub use compile::CompiledMasking;
pub use config::{Detector, MaskAction, MaskRule, MaskingSpec, MatchSpec};
pub use proof::MaskingProof;

use compile::CompiledRule;
use serde_json::Value;

/// One field-masking event, for metrics/observability.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaskHit {
    /// The rule's stable label.
    pub rule: String,
    /// The action applied (`redact` / `hash` / `tokenize` / `partial`).
    pub action: &'static str,
    /// The value detector that matched, if the match was value-based.
    pub detector: Option<&'static str>,
}

/// Result of masking one page.
#[derive(Debug, Clone, Default)]
pub struct MaskingOutcome {
    /// The page with every matching field rewritten in place.
    pub records: Vec<Value>,
    /// One entry per masked field (order = discovery order).
    pub hits: Vec<MaskHit>,
}

/// How many fields one rule masked on a page, by the way the field matched.
/// The counted form of [`MaskHit`]: one entry per distinct
/// `(rule, action, detector)`, not one per masked field.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MaskCount {
    /// The rule's stable label.
    pub rule: std::sync::Arc<str>,
    /// The action applied (`redact` / `hash` / `tokenize` / `partial`).
    pub action: &'static str,
    /// The value detector that matched, if the match was value-based.
    pub detector: Option<&'static str>,
    /// Fields masked.
    pub count: u64,
}

/// Result of masking one page, counted ([`apply_masking_counted`]).
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct CountedMasking {
    /// The page with every matching field rewritten in place.
    pub records: Vec<Value>,
    /// Masked-field counts, by rule in declared order (name matches before
    /// value-detector matches of the same rule); zero counts are omitted.
    pub counts: Vec<MaskCount>,
}

/// Where a pass records its masked fields: one [`MaskHit`] each, or a counter
/// per rule and match kind (no allocation per field).
enum Tally {
    Hits(Vec<MaskHit>),
    /// Per rule: `[name matches, value-detector matches]`.
    Counts(Vec<[u64; 2]>),
}

impl Tally {
    fn record(&mut self, index: usize, rule: &CompiledRule, detector: Option<&'static str>) {
        match self {
            Tally::Hits(hits) => hits.push(hit(rule, detector)),
            Tally::Counts(counts) => counts[index][usize::from(detector.is_some())] += 1,
        }
    }
}

#[cfg(feature = "arrow")]
impl CompiledMasking {
    pub(crate) fn checks_values(&self) -> bool {
        self.rules.iter().any(|rule| rule.value_detector.is_some())
    }

    pub(crate) fn matches_string_rewrite(&self, name: &str, value: &Value) -> bool {
        !value.is_null()
            && first_match(value, name, self, None).is_some_and(|(rule, _)| match &rule.action {
                MaskAction::Redact { mask } => mask.is_string(),
                _ => true,
            })
    }
}

/// Apply the masking policy to one page. Pure: no metrics, no I/O, infallible.
///
/// Each record is walked depth-first; for every field (including nested object
/// keys and array elements, addressed by dot-path such as `user.contacts.0.email`)
/// the first rule that matches wins and its action rewrites the value. A
/// name-based match (`field_pattern` / `fields`) can target a whole subtree:
/// `redact` replaces it wholesale and the hash/tokenize/partial actions rewrite
/// every scalar leaf inside it. Value detectors operate on scalar leaves.
pub fn apply_masking(records: Vec<Value>, masking: &CompiledMasking) -> MaskingOutcome {
    let mut tally = Tally::Hits(Vec::new());
    let records = mask_page(records, masking, &mut tally);
    let Tally::Hits(hits) = tally else {
        unreachable!("the tally was built as a list of hits")
    };
    MaskingOutcome { records, hits }
}

/// [`apply_masking`] that counts what it masked instead of listing each
/// field: the records are identical and `counts` equals the tally of the hits
/// `apply_masking` reports, with no allocation per masked field.
pub fn apply_masking_counted(records: Vec<Value>, masking: &CompiledMasking) -> CountedMasking {
    let mut tally = Tally::Counts(vec![[0; 2]; masking.rules.len()]);
    let records = mask_page(records, masking, &mut tally);
    let Tally::Counts(slots) = tally else {
        unreachable!("the tally was built as counters")
    };
    let mut counts = Vec::new();
    for (rule, [named, detected]) in masking.rules.iter().zip(slots) {
        if named > 0 {
            counts.push(MaskCount {
                rule: rule.shared_label.clone(),
                action: rule.action_label,
                detector: None,
                count: named,
            });
        }
        if detected > 0 {
            counts.push(MaskCount {
                rule: rule.shared_label.clone(),
                action: rule.action_label,
                detector: rule.value_detector.map(detector_label),
                count: detected,
            });
        }
    }
    CountedMasking { records, counts }
}

fn mask_page(records: Vec<Value>, masking: &CompiledMasking, tally: &mut Tally) -> Vec<Value> {
    let mut out = Vec::with_capacity(records.len());
    let mut memo = NameMemo::default();
    for mut rec in records {
        mask_node(&mut rec, "", masking, tally, &mut memo);
        out.push(rec);
    }
    out
}

/// Recursively mask `node`, addressed by `path`. Returns nothing; mutates in
/// place and appends any hits.
fn mask_node(
    node: &mut Value,
    path: &str,
    m: &CompiledMasking,
    hits: &mut Tally,
    memo: &mut NameMemo,
) {
    if node.is_null() {
        return;
    }
    // 1. Does a rule match this node as a whole?
    if let Some((index, detector)) = first_match_index(node, path, m, Some(memo)) {
        let rule = &m.rules[index];
        match &rule.action {
            MaskAction::Redact { mask } => {
                *node = mask.clone();
                hits.record(index, rule, detector);
                return; // replaced wholesale — do not recurse
            }
            action => {
                if let Some(s) = scalar_to_string(node) {
                    *node = Value::String(apply_scalar_action(action, &s, &m.hasher));
                    hits.record(index, rule, detector);
                    return;
                }
                if matches!(node, Value::Object(_) | Value::Array(_)) {
                    mask_leaves(node, index, rule, action, &m.hasher, hits);
                    return;
                }
            }
        }
    }

    // 2. No terminal match — recurse into children.
    match node {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                // No name rule → the path is never read, so build none.
                if m.needs_paths {
                    mask_node(v, &child_path(path, k), m, hits, memo);
                } else {
                    mask_node(v, UNTRACKED_PATH, m, hits, memo);
                }
            }
        }
        Value::Array(items) => {
            for (i, v) in items.iter_mut().enumerate() {
                if m.needs_paths {
                    mask_node(v, &child_path(path, &i.to_string()), m, hits, memo);
                } else {
                    mask_node(v, UNTRACKED_PATH, m, hits, memo);
                }
            }
        }
        Value::Number(n) if m.stringify_numbers => *node = Value::String(n.to_string()),
        _ => {}
    }
}

/// Apply a scalar-only action to every scalar leaf of a name-matched subtree.
fn mask_leaves(
    node: &mut Value,
    index: usize,
    rule: &CompiledRule,
    action: &MaskAction,
    hasher: &hash::Hasher,
    hits: &mut Tally,
) {
    match node {
        Value::Object(map) => {
            for v in map.values_mut() {
                mask_leaves(v, index, rule, action, hasher, hits);
            }
        }
        Value::Array(items) => {
            for v in items.iter_mut() {
                mask_leaves(v, index, rule, action, hasher, hits);
            }
        }
        leaf => {
            if let Some(s) = scalar_to_string(leaf) {
                *leaf = Value::String(apply_scalar_action(action, &s, hasher));
                hits.record(index, rule, None);
            }
        }
    }
}

/// Which rule, if any, is the first whose *name* matches each dot-path seen
/// on one page. A name match is a pure function of the path, so it is decided
/// once per distinct path instead of once per value (CORE-DATA-L19). Bounded:
/// past the cap a path is decided each time, as before.
#[derive(Default)]
struct NameMemo {
    by_path: std::collections::HashMap<Box<str>, Option<usize>>,
}

/// Distinct paths remembered per page.
const NAME_MEMO_CAP: usize = 4096;

/// The index of the first rule whose name matches `path`: its field pattern
/// over the dot-path, or its explicit field list. The empty root path never
/// matches a name rule.
fn name_rule(path: &str, m: &CompiledMasking) -> Option<usize> {
    if path.is_empty() {
        return None;
    }
    m.rules.iter().position(|rule| {
        rule.field_pattern
            .as_ref()
            .is_some_and(|re| re.is_match(path))
            || rule.fields.contains(path)
    })
}

/// Find the first rule that matches `node` at `path`. Returns the rule and, if
/// the match was value-based, the detector that fired.
///
/// Rules are tried in declared order, each by name and then by value detector.
/// So the winner is the first rule *before* the first name match whose
/// detector fires, else the first name match itself.
#[cfg(any(feature = "arrow", test))]
fn first_match<'a>(
    node: &Value,
    path: &str,
    m: &'a CompiledMasking,
    memo: Option<&mut NameMemo>,
) -> Option<(&'a CompiledRule, Option<&'static str>)> {
    first_match_index(node, path, m, memo).map(|(i, detector)| (&m.rules[i], detector))
}

/// [`first_match`] answering with the rule's position in the policy.
fn first_match_index(
    node: &Value,
    path: &str,
    m: &CompiledMasking,
    memo: Option<&mut NameMemo>,
) -> Option<(usize, Option<&'static str>)> {
    let named = match memo {
        Some(memo) if m.needs_paths => match memo.by_path.get(path) {
            Some(found) => *found,
            None => {
                let found = name_rule(path, m);
                if memo.by_path.len() < NAME_MEMO_CAP {
                    memo.by_path.insert(path.into(), found);
                }
                found
            }
        },
        _ => name_rule(path, m),
    };
    let before = named.unwrap_or(m.rules.len());
    // Value-based: strings through every detector, numbers through the card
    // detector only.
    for (i, rule) in m.rules[..before].iter().enumerate() {
        if let Some(det) = rule.value_detector
            && detect::detects_value(det, node)
        {
            return Some((i, Some(detector_label(det))));
        }
    }
    named.map(|i| (i, None))
}

fn apply_scalar_action(action: &MaskAction, value: &str, hasher: &hash::Hasher) -> String {
    match action {
        MaskAction::Hash => hasher.digest_hex(value),
        MaskAction::Tokenize { prefix } => hasher.token(value, prefix.as_deref().unwrap_or("")),
        MaskAction::Partial {
            keep_last,
            mask_char,
        } => partial(value, *keep_last, mask_char.unwrap_or('*')),
        // Redact is handled at the node level (works on any type).
        MaskAction::Redact { .. } => "***".to_string(),
    }
}

/// Reveal only the last `keep_last` characters; replace the rest with
/// `mask_char`. Counts by Unicode scalar so multibyte strings mask correctly.
fn partial(value: &str, keep_last: usize, mask_char: char) -> String {
    let chars: Vec<char> = value.chars().collect();
    let n = chars.len();
    // Reveal at most `keep_last` trailing chars, but never the whole value
    // (a short secret with keep_last ≥ len would otherwise leak in the clear).
    let revealed = if keep_last >= n { 0 } else { keep_last };
    let masked_len = n - revealed;
    let mut s = String::with_capacity(n);
    for _ in 0..masked_len {
        s.push(mask_char);
    }
    s.extend(&chars[masked_len..]);
    s
}

/// String form of a scalar JSON value (`string` / `number` / `bool`); `None`
/// for null, objects, and arrays (nothing to mask as a scalar).
fn scalar_to_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// The path of a non-root node when no rule matches by name.
const UNTRACKED_PATH: &str = "*";

fn child_path(prefix: &str, key: &str) -> String {
    if prefix.is_empty() {
        key.to_string()
    } else {
        format!("{prefix}.{key}")
    }
}

fn hit(rule: &CompiledRule, detector: Option<&'static str>) -> MaskHit {
    MaskHit {
        rule: rule.label.clone(),
        action: rule.action_label,
        detector,
    }
}

fn detector_label(d: Detector) -> &'static str {
    match d {
        Detector::Email => "email",
        Detector::CreditCard => "credit_card",
        Detector::Ssn => "ssn",
        Detector::Phone => "phone",
        Detector::Ipv4 => "ipv4",
        Detector::PhoneLoose => "phone_loose",
        Detector::CreditCardLoose => "credit_card_loose",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn compile(v: Value) -> CompiledMasking {
        let spec: MaskingSpec = serde_json::from_value(v).unwrap();
        CompiledMasking::compile(&spec).unwrap()
    }

    /// Only a rule that writes a string into a matching value rewrites a
    /// numeric value as text: a null redaction keeps the column's type.
    #[cfg(feature = "arrow")]
    #[test]
    fn a_value_detector_rewrites_as_text_unless_it_redacts_to_null() {
        let rule = |action: Value| {
            compile(json!({
                "rules": [{ "match": { "value_detector": "credit_card" }, "action": action }]
            }))
        };
        let card = json!(4111111111111111_u64);
        let nulls = rule(json!({ "type": "redact", "mask": null }));
        assert!(nulls.checks_values());
        assert!(!nulls.matches_string_rewrite("card", &card));
        let text = rule(json!({ "type": "redact", "mask": "***" }));
        assert!(text.matches_string_rewrite("card", &card));
        let hashed = rule(json!({ "type": "hash" }));
        assert!(hashed.matches_string_rewrite("card", &card));
        assert!(!hashed.matches_string_rewrite("card", &Value::Null));
        assert!(!hashed.matches_string_rewrite("card", &json!(7)));
    }

    #[test]
    fn redact_replaces_named_field() {
        let m = compile(json!({
            "rules": [{ "match": { "field_pattern": "^email$" }, "action": { "type": "redact" } }]
        }));
        let out = apply_masking(vec![json!({"email": "a@b.com", "name": "Al"})], &m);
        assert_eq!(out.records[0], json!({"email": "***", "name": "Al"}));
        assert_eq!(out.hits.len(), 1);
        assert_eq!(out.hits[0].action, "redact");
        assert_eq!(out.hits[0].detector, None);
    }

    #[test]
    fn redact_custom_mask_value() {
        // Explicit null mask nulls the field (e.g. for a nullable DB column).
        let m = compile(json!({
            "rules": [{ "match": { "fields": ["ssn"] },
                        "action": { "type": "redact", "mask": null } }]
        }));
        let out = apply_masking(vec![json!({"ssn": "123-45-6789"})], &m);
        assert_eq!(out.records[0], json!({"ssn": null}));

        // A custom scalar mask replaces the value with that scalar.
        let m2 = compile(json!({
            "rules": [{ "match": { "fields": ["x"] },
                        "action": { "type": "redact", "mask": "REDACTED" } }]
        }));
        let out2 = apply_masking(vec![json!({"x": "secret"})], &m2);
        assert_eq!(out2.records[0], json!({"x": "REDACTED"}));
    }

    #[test]
    fn value_detector_matches_across_field_names() {
        let m = compile(json!({
            "rules": [{ "match": { "value_detector": "email" }, "action": { "type": "redact" } }]
        }));
        let out = apply_masking(
            vec![json!({"contact": "a@b.com", "note": "hi", "n": 5})],
            &m,
        );
        assert_eq!(
            out.records[0],
            json!({"contact": "***", "note": "hi", "n": 5})
        );
        assert_eq!(out.hits[0].detector, Some("email"));
    }

    #[test]
    fn numbers_are_not_phones_but_can_be_cards() {
        let m = compile(json!({
            "rules": [
                { "match": { "value_detector": "phone" }, "action": { "type": "redact" } },
                { "match": { "value_detector": "credit_card" }, "action": { "type": "redact" } }
            ]
        }));
        let out = apply_masking(
            vec![json!({
                "ts": 1717200000000u64, "amount": 4155552671u64, "flag": true,
                "tel": "415-555-2671", "cc": 4111111111111111u64
            })],
            &m,
        );
        assert_eq!(
            out.records[0],
            json!({"ts": "1717200000000", "amount": "4155552671", "flag": true,
                   "tel": "***", "cc": "***"}),
            "numbers are not phones (kept, as strings because a card rule can match numbers)"
        );
    }

    #[test]
    fn hash_is_deterministic_and_joinable() {
        let m = compile(json!({
            "key": "k",
            "rules": [{ "match": { "fields": ["uid"] }, "action": { "type": "hash" } }]
        }));
        let out = apply_masking(
            vec![
                json!({"uid": "u1"}),
                json!({"uid": "u1"}),
                json!({"uid": "u2"}),
            ],
            &m,
        );
        let h1 = out.records[0]["uid"].as_str().unwrap();
        assert_eq!(
            h1,
            out.records[1]["uid"].as_str().unwrap(),
            "same input → same hash"
        );
        assert_ne!(h1, out.records[2]["uid"].as_str().unwrap());
        assert_eq!(h1.len(), 64);
    }

    #[test]
    fn tokenize_with_prefix() {
        let m = compile(json!({
            "key": "k",
            "rules": [{ "match": { "fields": ["id"] },
                        "action": { "type": "tokenize", "prefix": "tok_" } }]
        }));
        let out = apply_masking(vec![json!({"id": "abc"})], &m);
        assert!(out.records[0]["id"].as_str().unwrap().starts_with("tok_"));
    }

    #[test]
    fn partial_keeps_last_n() {
        let m = compile(json!({
            "rules": [{ "match": { "fields": ["card"] },
                        "action": { "type": "partial", "keep_last": 4 } }]
        }));
        let out = apply_masking(vec![json!({"card": "4111111111111111"})], &m);
        assert_eq!(out.records[0]["card"], json!("************1111"));
    }

    #[test]
    fn partial_masks_all_when_keep_ge_len() {
        let m = compile(json!({
            "rules": [{ "match": { "fields": ["pin"] },
                        "action": { "type": "partial", "keep_last": 10 } }]
        }));
        let out = apply_masking(vec![json!({"pin": "1234"})], &m);
        assert_eq!(
            out.records[0]["pin"],
            json!("****"),
            "never reveal a short value whole"
        );
    }

    #[test]
    fn hash_coerces_number_to_string() {
        let m = compile(json!({
            "rules": [{ "match": { "fields": ["n"] }, "action": { "type": "hash" } }]
        }));
        let out = apply_masking(vec![json!({"n": 42})], &m);
        assert!(out.records[0]["n"].is_string());
    }

    #[test]
    fn nested_object_and_array_paths_masked() {
        let m = compile(json!({
            "rules": [{ "match": { "field_pattern": r"contacts\.\d+\.email" },
                        "action": { "type": "redact" } }]
        }));
        let out = apply_masking(
            vec![json!({
                "user": {"name": "Al"},
                "contacts": [ {"email": "a@b.com"}, {"email": "c@d.com"} ]
            })],
            &m,
        );
        assert_eq!(out.records[0]["contacts"][0]["email"], json!("***"));
        assert_eq!(out.records[0]["contacts"][1]["email"], json!("***"));
        assert_eq!(out.records[0]["user"]["name"], json!("Al"));
        assert_eq!(out.hits.len(), 2);
    }

    #[test]
    fn redact_whole_subtree_by_name() {
        let m = compile(json!({
            "rules": [{ "match": { "fields": ["address"] }, "action": { "type": "redact" } }]
        }));
        let out = apply_masking(
            vec![json!({"address": {"street": "1 Main", "zip": "94103"}, "id": 1})],
            &m,
        );
        assert_eq!(out.records[0], json!({"address": "***", "id": 1}));
    }

    #[test]
    fn a_number_matching_detector_writes_every_number_as_a_string() {
        let m = compile(json!({
            "key": "k",
            "rules": [{ "match": { "value_detector": "credit_card" }, "action": { "type": "hash" } }]
        }));
        let page1 = apply_masking(
            vec![json!({"acct": 12345, "amount": -1.5, "n": {"x": 7}, "ok": true, "z": null})],
            &m,
        );
        let page2 = apply_masking(vec![json!({"acct": 4111111111111111u64})], &m);
        assert_eq!(
            page1.records[0],
            json!({"acct": "12345", "amount": "-1.5", "n": {"x": "7"}, "ok": true, "z": null})
        );
        assert!(
            page1.hits.is_empty(),
            "a coerced number is not a masking hit"
        );
        let masked = page2.records[0]["acct"].as_str().unwrap();
        assert_eq!(masked.len(), 64, "the card is hashed, still a string");

        let plain = compile(json!({
            "rules": [{ "match": { "value_detector": "email" }, "action": { "type": "redact" } }]
        }));
        let out = apply_masking(vec![json!({"acct": 12345})], &plain);
        assert_eq!(out.records[0]["acct"], json!(12345));
    }

    #[test]
    fn first_matching_rule_wins() {
        let m = compile(json!({
            "rules": [
                { "name": "first", "match": { "fields": ["x"] }, "action": { "type": "redact" } },
                { "name": "second", "match": { "fields": ["x"] }, "action": { "type": "hash" } }
            ]
        }));
        let out = apply_masking(vec![json!({"x": "v"})], &m);
        assert_eq!(out.records[0]["x"], json!("***"));
        assert_eq!(out.hits[0].rule, "first");
    }

    #[test]
    fn scalar_action_on_container_masks_every_leaf_before_later_rules() {
        let m = compile(json!({
            "key": "k",
            "rules": [
                { "match": { "field_pattern": "^blob$" }, "action": { "type": "hash" } },
                { "match": { "value_detector": "email" }, "action": { "type": "redact" } }
            ]
        }));
        let out = apply_masking(vec![json!({"blob": {"e": "a@b.com"}})], &m);
        let e = out.records[0]["blob"]["e"].as_str().unwrap();
        assert_eq!(
            e.len(),
            64,
            "the name-matched hash rule wins over the detector"
        );
        assert_eq!(out.hits.len(), 1);
        assert_eq!(out.hits[0].action, "hash");
    }

    /// The per-value scan `first_match` replaced: the oracle.
    fn first_match_by_scan<'a>(
        node: &Value,
        path: &str,
        m: &'a CompiledMasking,
    ) -> Option<(&'a CompiledRule, Option<&'static str>)> {
        for rule in &m.rules {
            if !path.is_empty() {
                if let Some(re) = &rule.field_pattern
                    && re.is_match(path)
                {
                    return Some((rule, None));
                }
                if rule.fields.contains(path) {
                    return Some((rule, None));
                }
            }
            if let Some(det) = rule.value_detector
                && detect::detects_value(det, node)
            {
                return Some((rule, Some(detector_label(det))));
            }
        }
        None
    }

    /// `apply_masking` as it was before the tally could be counted: the oracle
    /// for the differential test (masking is the PII guarantee, so the masked
    /// records and the hit list must not move).
    mod reference {
        use super::super::*;

        pub fn apply_masking(records: Vec<Value>, masking: &CompiledMasking) -> MaskingOutcome {
            let mut out = MaskingOutcome {
                records: Vec::with_capacity(records.len()),
                hits: Vec::new(),
            };
            let mut memo = NameMemo::default();
            for mut rec in records {
                mask_node(&mut rec, "", masking, &mut out.hits, &mut memo);
                out.records.push(rec);
            }
            out
        }

        fn mask_node(
            node: &mut Value,
            path: &str,
            m: &CompiledMasking,
            hits: &mut Vec<MaskHit>,
            memo: &mut NameMemo,
        ) {
            if node.is_null() {
                return;
            }
            if let Some((rule, detector)) = first_match(node, path, m, Some(memo)) {
                match &rule.action {
                    MaskAction::Redact { mask } => {
                        *node = mask.clone();
                        hits.push(hit(rule, detector));
                        return;
                    }
                    action => {
                        if let Some(s) = scalar_to_string(node) {
                            *node = Value::String(apply_scalar_action(action, &s, &m.hasher));
                            hits.push(hit(rule, detector));
                            return;
                        }
                        if matches!(node, Value::Object(_) | Value::Array(_)) {
                            mask_leaves(node, rule, action, &m.hasher, hits);
                            return;
                        }
                    }
                }
            }
            match node {
                Value::Object(map) => {
                    for (k, v) in map.iter_mut() {
                        if m.needs_paths {
                            mask_node(v, &child_path(path, k), m, hits, memo);
                        } else {
                            mask_node(v, UNTRACKED_PATH, m, hits, memo);
                        }
                    }
                }
                Value::Array(items) => {
                    for (i, v) in items.iter_mut().enumerate() {
                        if m.needs_paths {
                            mask_node(v, &child_path(path, &i.to_string()), m, hits, memo);
                        } else {
                            mask_node(v, UNTRACKED_PATH, m, hits, memo);
                        }
                    }
                }
                Value::Number(n) if m.stringify_numbers => *node = Value::String(n.to_string()),
                _ => {}
            }
        }

        fn mask_leaves(
            node: &mut Value,
            rule: &CompiledRule,
            action: &MaskAction,
            hasher: &hash::Hasher,
            hits: &mut Vec<MaskHit>,
        ) {
            match node {
                Value::Object(map) => {
                    for v in map.values_mut() {
                        mask_leaves(v, rule, action, hasher, hits);
                    }
                }
                Value::Array(items) => {
                    for v in items.iter_mut() {
                        mask_leaves(v, rule, action, hasher, hits);
                    }
                }
                leaf => {
                    if let Some(s) = scalar_to_string(leaf) {
                        *leaf = Value::String(apply_scalar_action(action, &s, hasher));
                        hits.push(hit(rule, None));
                    }
                }
            }
        }
    }

    /// CORE-DATA-L20: the list form and the counted form mask exactly as the
    /// original did, and the counts are the tally of the original's hits, for
    /// policies that interleave name rules, detectors, each action and
    /// duplicate labels, over nested records with arrays and every scalar kind.
    #[test]
    fn masking_and_its_counts_equal_the_original_hit_list() {
        let policies = [
            json!([
                {"name": "mail", "match": {"value_detector": "email"}, "action": {"type": "redact"}},
                {"name": "by_name", "match": {"field_pattern": "(?i)mail"}, "action": {"type": "hash"}},
                {"match": {"fields": ["user.ssn", "user.phones"]}, "action": {"type": "partial", "keep_last": 2}},
                {"name": "ssn", "match": {"value_detector": "ssn"}, "action": {"type": "tokenize", "prefix": "t_"}}
            ]),
            json!([
                {"name": "dup", "match": {"field_pattern": "^a\\."}, "action": {"type": "hash"}},
                {"name": "dup", "match": {"fields": ["a.b", "c"]}, "action": {"type": "hash"}},
                {"name": "ip", "match": {"value_detector": "ipv4"}, "action": {"type": "redact", "mask": null}},
                {"match": {"field_pattern": "b$"}, "action": {"type": "redact", "mask": "XX"}}
            ]),
            json!([
                {"name": "card", "match": {"value_detector": "credit_card"}, "action": {"type": "redact"}},
                {"name": "phone", "match": {"value_detector": "phone"}, "action": {"type": "hash"}}
            ]),
            json!([{"match": {"fields": ["x", "tags"]}, "action": {"type": "tokenize"}}]),
        ];
        let strings = [
            "a@b.com",
            "123-45-6789",
            "10.0.0.1",
            "plain",
            "+14155552671",
            "4111111111111111",
            "",
        ];
        let mut state = 0x0123_4567_89AB_CDEF_u64;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize
        };
        fn build(next: &mut dyn FnMut() -> usize, depth: usize, strings: &[&str]) -> Value {
            let names = [
                "mail", "email", "a", "b", "c", "x", "tags", "user", "ssn", "phones", "ip",
            ];
            match next() % if depth >= 3 { 6 } else { 8 } {
                0 => Value::Null,
                1 => json!(next().is_multiple_of(2)),
                2 => json!(next() as u64 % 10_000),
                3 => json!(4111111111111111u64),
                4 | 5 => json!(strings[next() % strings.len()]),
                6 => Value::Array(
                    (0..next() % 4)
                        .map(|_| build(next, depth + 1, strings))
                        .collect(),
                ),
                _ => {
                    let mut m = serde_json::Map::new();
                    for _ in 0..1 + next() % 4 {
                        m.insert(
                            names[next() % names.len()].to_owned(),
                            build(next, depth + 1, strings),
                        );
                    }
                    Value::Object(m)
                }
            }
        }
        let mut total_hits = 0usize;
        for rules in &policies {
            let m = compile(json!({"key": "k", "rules": rules}));
            for _ in 0..300 {
                let page: Vec<Value> = (0..1 + next() % 6)
                    .map(|_| build(&mut next, 0, &strings))
                    .collect();
                let old = reference::apply_masking(page.clone(), &m);
                let listed = apply_masking(page.clone(), &m);
                assert_eq!(listed.records, old.records, "{page:?}");
                assert_eq!(listed.hits, old.hits, "{page:?}");
                total_hits += old.hits.len();
                let counted = apply_masking_counted(page.clone(), &m);
                assert_eq!(counted.records, old.records, "{page:?}");
                // The counts are the tally of the original's hits.
                let mut want: std::collections::BTreeMap<(String, &str, Option<&str>), u64> =
                    std::collections::BTreeMap::new();
                for h in &old.hits {
                    *want
                        .entry((h.rule.clone(), h.action, h.detector))
                        .or_default() += 1;
                }
                let mut got: std::collections::BTreeMap<(String, &str, Option<&str>), u64> =
                    std::collections::BTreeMap::new();
                for c in &counted.counts {
                    assert!(c.count > 0);
                    *got.entry((c.rule.to_string(), c.action, c.detector))
                        .or_default() += c.count;
                }
                assert_eq!(got, want, "{page:?}");
            }
        }
        assert!(
            total_hits > 500,
            "the corpus must mask something: {total_hits}"
        );
    }

    #[test]
    fn the_memoised_rule_choice_equals_the_per_value_scan() {
        // Rule orders that interleave name rules and detectors, with overlaps.
        let sets = [
            json!([
                {"match": {"value_detector": "email"}, "action": {"type": "redact"}},
                {"match": {"field_pattern": "mail"}, "action": {"type": "hash"}},
                {"match": {"fields": ["user.ssn"]}, "action": {"type": "hash"}},
                {"match": {"value_detector": "ssn"}, "action": {"type": "redact"}}
            ]),
            json!([
                {"match": {"field_pattern": "^a\\."}, "action": {"type": "hash"}},
                {"match": {"value_detector": "email"}, "action": {"type": "redact"}},
                {"match": {"fields": ["a.b", "c"]}, "action": {"type": "hash"}},
                {"match": {"field_pattern": "b$"}, "action": {"type": "redact"}}
            ]),
            json!([
                {"match": {"value_detector": "ipv4"}, "action": {"type": "redact"}},
                {"match": {"value_detector": "email"}, "action": {"type": "redact"}}
            ]),
            json!([{"match": {"fields": ["x"]}, "action": {"type": "redact"}}]),
        ];
        let paths = [
            "",
            "mail",
            "user.ssn",
            "a.b",
            "a.c",
            "c",
            "x",
            "b",
            "user.mail",
            "*",
        ];
        let values = [
            json!("a@b.com"),
            json!("123-45-6789"),
            json!("10.0.0.1"),
            json!("plain"),
            json!(42),
            json!(true),
            json!({"k": 1}),
            json!(["a@b.com"]),
        ];
        for rules in sets {
            let m = compile(json!({"key": "k", "rules": rules}));
            let mut memo = NameMemo::default();
            for path in paths {
                for value in &values {
                    // Twice: the second answer comes from the memo.
                    for _ in 0..2 {
                        let got = first_match(value, path, &m, Some(&mut memo));
                        let want = first_match_by_scan(value, path, &m);
                        assert_eq!(
                            got.map(|(r, d)| (r.label.clone(), d)),
                            want.map(|(r, d)| (r.label.clone(), d)),
                            "{path:?} {value}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn the_name_memo_stops_growing_at_its_cap_and_still_answers() {
        let m = compile(json!({
            "key": "k",
            "rules": [{"match": {"field_pattern": "^f[0-9]*7$"}, "action": {"type": "redact"}}]
        }));
        let mut memo = NameMemo::default();
        for i in 0..(NAME_MEMO_CAP + 500) {
            let path = format!("f{i}");
            let got = first_match(&json!("v"), &path, &m, Some(&mut memo)).is_some();
            assert_eq!(got, i % 10 == 7, "{path}");
        }
        assert_eq!(memo.by_path.len(), NAME_MEMO_CAP);
    }

    #[test]
    fn hash_on_name_matched_array_masks_each_element() {
        let m = compile(json!({
            "key": "k",
            "rules": [{ "match": { "fields": ["phones"] }, "action": { "type": "hash" } }]
        }));
        let out = apply_masking(
            vec![json!({"phones": ["+14155552671", "+14155550000", null], "id": 1})],
            &m,
        );
        let phones = out.records[0]["phones"].as_array().unwrap();
        for p in &phones[..2] {
            let s = p.as_str().unwrap();
            assert_eq!(s.len(), 64);
            assert!(!s.contains("415"));
        }
        assert_eq!(phones[2], json!(null));
        assert_eq!(out.records[0]["id"], json!(1));
        assert_eq!(out.hits.len(), 2);
    }

    #[test]
    fn partial_on_anchored_pattern_masks_nested_object_leaves() {
        let m = compile(json!({
            "rules": [{ "match": { "field_pattern": "^card$" },
                        "action": { "type": "partial", "keep_last": 4 } }]
        }));
        let out = apply_masking(
            vec![json!({"card": {"number": "4111111111111111", "exp": {"m": 12, "ok": true}}})],
            &m,
        );
        let card = &out.records[0]["card"];
        assert_eq!(card["number"], json!("************1111"));
        assert_eq!(card["exp"]["m"], json!("**"));
        assert_eq!(card["exp"]["ok"], json!("****"));
        assert_eq!(out.hits.len(), 3);
    }

    #[test]
    fn tokenize_on_anchored_pattern_masks_nested_object_leaves() {
        let m = compile(json!({
            "key": "k",
            "rules": [{ "match": { "field_pattern": "^card$" },
                        "action": { "type": "tokenize", "prefix": "tok_" } }]
        }));
        let out = apply_masking(vec![json!({"card": {"number": "4111111111111111"}})], &m);
        let n = out.records[0]["card"]["number"].as_str().unwrap();
        assert!(n.starts_with("tok_"));
        assert!(!n.contains("4111"));
        assert_eq!(out.hits.len(), 1);
    }

    #[test]
    fn null_is_not_masked() {
        let m = compile(json!({
            "rules": [{ "match": { "fields": ["x"] }, "action": { "type": "hash" } }]
        }));
        let out = apply_masking(vec![json!({"x": null})], &m);
        assert_eq!(out.records[0]["x"], json!(null));
        assert!(out.hits.is_empty());
    }

    #[test]
    fn null_is_not_redacted() {
        let m = compile(json!({
            "rules": [{ "match": { "fields": ["ssn"] }, "action": { "type": "redact" } }]
        }));
        let out = apply_masking(vec![json!({"ssn": null}), json!({"ssn": "123"})], &m);
        assert_eq!(out.records[0]["ssn"], json!(null));
        assert_eq!(out.records[1]["ssn"], json!("***"));
        assert_eq!(out.hits.len(), 1, "only the present value counts as masked");
    }

    #[test]
    fn non_object_record_untouched() {
        let m = compile(json!({
            "rules": [{ "match": { "value_detector": "email" }, "action": { "type": "redact" } }]
        }));
        // top-level string that is an email — root path is empty so name rules
        // don't fire, but value detector does.
        let out = apply_masking(vec![json!("a@b.com")], &m);
        assert_eq!(out.records[0], json!("***"));
    }

    #[test]
    fn no_match_leaves_page_untouched() {
        let m = compile(json!({
            "rules": [{ "match": { "fields": ["absent"] }, "action": { "type": "redact" } }]
        }));
        let page = vec![json!({"a": 1, "b": "x"})];
        let out = apply_masking(page.clone(), &m);
        assert_eq!(out.records, page);
        assert!(out.hits.is_empty());
    }
}
