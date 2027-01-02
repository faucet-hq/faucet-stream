//! Unified write-mode types + planner shared by every upsert-capable sink.

use crate::error::FaucetError;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::HashMap;

/// Write semantics for a sink. Serialized snake_case. Default `Append`.
// `#[non_exhaustive]`: this is a deliberate extension point — adding a write
// mode (as `Overwrite` was, #492) is an additive change that ships as a minor
// release. Downstream connectors that `match` on it must carry a wildcard arm;
// the built-in sinks already gate on the specific modes they implement. Kept a
// plain comment (not rustdoc) so the schema/rustdoc description is unchanged.
#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, schemars::JsonSchema, PartialEq, Eq,
)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WriteMode {
    /// Insert every record (today's behaviour).
    #[default]
    Append,
    /// Insert-or-update by `key`; optionally route delete-marked rows to deletes.
    Upsert,
    /// Delete by `key` for every record.
    Delete,
    /// Replace the entire destination with this run's records (truncate-load /
    /// full refresh). The old contents are swapped out atomically only after the
    /// run completes successfully, so a mid-run failure leaves them intact. No
    /// `key` is required — it is a whole-dataset operation, not a keyed one.
    Overwrite,
}

impl WriteMode {
    /// Lowercase wire name, for error messages.
    pub fn as_str(&self) -> &'static str {
        match self {
            WriteMode::Append => "append",
            WriteMode::Upsert => "upsert",
            WriteMode::Delete => "delete",
            WriteMode::Overwrite => "overwrite",
        }
    }
}

/// Identifies a record as a delete (vs. an upsert) by a marker field's value.
/// e.g. `{ field: "__op", values: ["d", "delete"] }`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema, PartialEq, Eq)]
pub struct DeleteMarker {
    /// Field name whose value flags a delete.
    pub field: String,
    /// Values of `field` that mean "this row is a delete".
    pub values: Vec<String>,
}

/// Scope for a **scoped/windowed overwrite** (#518): with `write_mode:
/// overwrite`, replace only the destination rows matching this scope instead of
/// truncating the whole table. The sink-side sibling of scoped cleanup (#478).
///
/// v1 supports a half-open date/number **window** on a single column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OverwriteScope {
    /// Replace rows where `column` is in the half-open range `[from, to)`.
    Window {
        /// The destination column to window on.
        column: String,
        /// Inclusive lower bound.
        #[schemars(extend("x-faucet-opaque" = "window bound of any JSON scalar type"))]
        from: Value,
        /// Exclusive upper bound.
        #[schemars(extend("x-faucet-opaque" = "window bound of any JSON scalar type"))]
        to: Value,
    },
}

impl OverwriteScope {
    /// The scoped column name.
    pub fn column(&self) -> &str {
        match self {
            OverwriteScope::Window { column, .. } => column,
        }
    }

    /// Validate the scope at config-load time.
    pub fn validate(&self) -> Result<(), FaucetError> {
        match self {
            OverwriteScope::Window { column, from, to } => {
                if column.trim().is_empty() {
                    return Err(FaucetError::Config(
                        "overwrite scope: window `column` must not be empty".into(),
                    ));
                }
                if from.is_null() || to.is_null() {
                    return Err(FaucetError::Config(
                        "overwrite scope: window `from`/`to` must not be null".into(),
                    ));
                }
                Ok(())
            }
        }
    }

    /// Render a SQL `WHERE` predicate over the (already-quoted) column using
    /// escaped SQL **literals** for the bounds. Literals (not bind params) are
    /// used so the engine coerces a string bound to the column's real type
    /// (`date >= '2024-06-01'` works; a text-typed bind param would not). String
    /// literals have their single quotes doubled, so a crafted bound cannot
    /// break out of the quotes.
    pub fn render_where_literal(&self, quoted_col: &str) -> String {
        self.render_where_with(quoted_col, sql_literal)
    }

    /// [`render_where_literal`](Self::render_where_literal) with a
    /// dialect-specific literal renderer, for dialects whose string literals
    /// give some other character (BigQuery's backslash) escape meaning.
    pub fn render_where_with(
        &self,
        quoted_col: &str,
        literal: impl Fn(&Value) -> String,
    ) -> String {
        match self {
            OverwriteScope::Window { from, to, .. } => format!(
                "{quoted_col} >= {} AND {quoted_col} < {}",
                literal(from),
                literal(to)
            ),
        }
    }
}

/// Render a JSON scalar as an **ANSI-standard** SQL literal: strings are
/// single-quoted with embedded quotes doubled (`''`), numbers and booleans pass
/// through in their canonical form, and anything else becomes `NULL`.
///
/// This is the house escaper for every dialect that follows the ANSI rule —
/// Postgres (with `standard_conforming_strings`, the default since 9.1), MySQL
/// under `NO_BACKSLASH_ESCAPES`, SQL Server, and SQLite. **Not BigQuery**:
/// GoogleSQL treats `\'` as an escaped quote, so a trailing backslash would
/// close the literal early. **Public so connectors escape
/// through one audited implementation instead of hand-rolling a third
/// convention** (#654 M14): the copies that existed before it was exported each
/// invented their own rules, so a fix to one reached none of the others.
///
/// A dialect whose string literals treat some *other* character as a
/// meta-character cannot use this function — doubling quotes alone does not
/// neutralise a trailing escape character. Such a dialect must keep its own
/// escaper, and that escaper's doc comment must state which extra characters it
/// escapes and why (see `faucet_common_clickhouse::sql_literal`, where a
/// backslash is a literal meta-character).
pub fn sql_literal(v: &Value) -> String {
    match v {
        Value::String(s) => format!("'{}'", s.replace('\'', "''")),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        // Validated non-null upstream; any residual maps to NULL (never matches
        // a range comparison, so the delete is a safe no-op rather than wrong).
        _ => "NULL".to_owned(),
    }
}

/// Shared write-mode config, embedded in each upsert-capable sink config via
/// `#[serde(flatten)]` so `write_mode` / `key` / `delete_marker` appear at the
/// sink-config top level.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct WriteSpec {
    /// Append (default), upsert, or delete.
    #[serde(default)]
    pub write_mode: WriteMode,
    /// Key columns. Required and non-empty for upsert/delete; ignored for append.
    #[serde(default)]
    pub key: Vec<String>,
    /// Optional. Upsert only: rows whose `field` matches one of `values` are
    /// deletes; all others are upserts. The marker field is stripped from
    /// upsert rows before writing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_marker: Option<DeleteMarker>,
    /// Runtime rollback settings (#706): the run id to journal under, the
    /// run-id column, and whether to journal before-images / keep a replaced
    /// table. Injected per invocation by the CLI when a config has a
    /// top-level `rollback:` block — not meant to be written by hand.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollback: Option<crate::rollback::RollbackWriteSpec>,
}

impl WriteSpec {
    /// The run id this invocation writes under, when rollback is on.
    pub fn rollback_run_id(&self) -> Option<&str> {
        self.rollback.as_ref().map(|r| r.run_id.as_str())
    }

    /// Whether upserts/deletes must journal before-images (#706).
    pub fn journals(&self) -> bool {
        self.rollback.as_ref().is_some_and(|r| r.journal)
    }

    /// Whether an overwrite keeps the replaced table (#706).
    pub fn keeps_previous(&self) -> bool {
        self.rollback.as_ref().is_some_and(|r| r.keep_previous)
    }

    /// Validate internal consistency at config-load time.
    pub fn validate(&self) -> Result<(), FaucetError> {
        if matches!(self.write_mode, WriteMode::Upsert | WriteMode::Delete) && self.key.is_empty() {
            return Err(FaucetError::Config(format!(
                "write_mode: {} requires a non-empty `key`",
                self.write_mode.as_str()
            )));
        }
        Ok(())
    }

    /// Whether this spec makes writes converge by key — `write_mode: upsert`
    /// or `delete` with a non-empty `key`. The canonical implementation of
    /// [`Sink::dedups_by_key`](crate::Sink::dedups_by_key) for sinks that
    /// flatten a `WriteSpec` into their config.
    pub fn dedups_by_key(&self) -> bool {
        matches!(self.write_mode, WriteMode::Upsert | WriteMode::Delete) && !self.key.is_empty()
    }

    /// Whether this spec requests full-destination replacement
    /// ([`WriteMode::Overwrite`]). The canonical implementation of
    /// [`Sink::is_overwrite`](crate::Sink::is_overwrite) for sinks that flatten
    /// a `WriteSpec` into their config.
    pub fn is_overwrite(&self) -> bool {
        matches!(self.write_mode, WriteMode::Overwrite)
    }
}

/// Ordered key column → value pairs, in `key` declaration order.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyTuple(pub Vec<(String, Value)>);

/// The partition of a page by write mode. Infallible to build — per-row
/// failures (missing/null key) land in `failed` with their original page index
/// so the caller can route them to a DLQ or abort.
#[derive(Debug, Default)]
pub struct WritePlan {
    /// Rows to insert-or-update, deduped (last-write-wins), marker stripped.
    pub upserts: Vec<Value>,
    /// Key tuples to delete, deduped.
    pub deletes: Vec<KeyTuple>,
    /// `(page_index, message)` for rows whose key could not be extracted.
    pub failed: Vec<(usize, String)>,
}

/// A [`WritePlan`] whose upserts borrow the page when the plan would only
/// repeat it: no row failed, no key repeats, every row is an upsert and no
/// row carries the delete-marker field. Any other page owns its upserts,
/// built exactly as [`plan_writes`] builds them.
#[derive(Debug, Default)]
#[non_exhaustive]
pub struct WritePlanRef<'a> {
    /// Rows to insert-or-update, deduped (last-write-wins), marker stripped.
    pub upserts: Cow<'a, [Value]>,
    /// Key tuples to delete, deduped.
    pub deletes: Vec<KeyTuple>,
    /// `(page_index, message)` for rows whose key could not be extracted.
    pub failed: Vec<(usize, String)>,
}

impl WritePlanRef<'_> {
    /// The owned plan, copying the upserts only when they borrow the page.
    pub fn into_owned(self) -> WritePlan {
        WritePlan {
            upserts: self.upserts.into_owned(),
            deletes: self.deletes,
            failed: self.failed,
        }
    }
}

/// What a key's last row does: upsert the page row at an index, or delete.
enum Action {
    Upsert(usize),
    Delete(KeyTuple),
}

/// Partition `page` into upserts + deletes per `spec`. The single place all six
/// sinks share. `WriteMode::Append` should never reach here (callers route
/// append separately); if it does, every row is treated as an upsert.
///
/// Keys deduplicate the way a typed SQL key column compares them: `7`, `7.0`
/// and `"7"` are one key. A sink that keeps those apart (a document store
/// matching on the JSON value) uses [`plan_writes_exact`].
pub fn plan_writes(page: &[Value], spec: &WriteSpec) -> WritePlan {
    plan_writes_borrowed(page, spec).into_owned()
}

/// [`plan_writes`] deduplicating only keys a document store treats as equal:
/// `7` and `"7"` stay two rows, while numbers compare by value, so `7` and
/// `7.0` are one — as a document store's `_id` match does (#862 M-018).
pub fn plan_writes_exact(page: &[Value], spec: &WriteSpec) -> WritePlan {
    plan_writes_exact_borrowed(page, spec).into_owned()
}

/// [`plan_writes`] without copying a page the plan would only repeat (see
/// [`WritePlanRef`]).
pub fn plan_writes_borrowed<'a>(page: &'a [Value], spec: &WriteSpec) -> WritePlanRef<'a> {
    plan_writes_by(page, spec, canonical)
}

/// [`plan_writes_exact`] without copying a page the plan would only repeat
/// (see [`WritePlanRef`]).
pub fn plan_writes_exact_borrowed<'a>(page: &'a [Value], spec: &WriteSpec) -> WritePlanRef<'a> {
    plan_writes_by(page, spec, |k| {
        let values: Vec<Value> = k.0.iter().map(|(_, v)| numeric_value(v)).collect();
        crate::util::canonical_json(&Value::Array(values))
    })
}

/// `v` with every whole float written as the integer it equals, so numbers
/// compare by value; other values are unchanged.
fn numeric_value(v: &Value) -> Value {
    match v {
        Value::Number(n) if n.is_f64() => {
            let f = n.as_f64().unwrap_or(f64::NAN);
            let whole = f.is_finite() && f.fract() == 0.0;
            if whole && f >= i64::MIN as f64 && f < i64::MAX as f64 {
                Value::from(f as i64)
            } else if whole && f >= 0.0 && f < u64::MAX as f64 {
                Value::from(f as u64)
            } else {
                v.clone()
            }
        }
        Value::Array(items) => Value::Array(items.iter().map(numeric_value).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), numeric_value(v)))
                .collect(),
        ),
        _ => v.clone(),
    }
}

fn plan_writes_by<'a>(
    page: &'a [Value],
    spec: &WriteSpec,
    canonical: impl Fn(&KeyTuple) -> String,
) -> WritePlanRef<'a> {
    debug_assert!(
        matches!(spec.write_mode, WriteMode::Upsert | WriteMode::Delete),
        "plan_writes is only for Upsert/Delete — Append and Overwrite are routed separately"
    );
    let mut failed = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    let mut order: Vec<Action> = Vec::new();
    let mut repeats_page = true;

    for (i, rec) in page.iter().enumerate() {
        let key_tuple = match extract_key(rec, &spec.key) {
            Ok(k) => k,
            Err(msg) => {
                failed.push((i, msg));
                repeats_page = false;
                continue;
            }
        };
        let canon = canonical(&key_tuple);

        let is_delete = match spec.write_mode {
            WriteMode::Delete => true,
            WriteMode::Upsert => is_delete_marked(rec, spec.delete_marker.as_ref()),
            WriteMode::Append | WriteMode::Overwrite => false,
        };

        let action = if is_delete {
            Action::Delete(key_tuple)
        } else {
            Action::Upsert(i)
        };
        repeats_page =
            repeats_page && !is_delete && !carries_marker(rec, spec.delete_marker.as_ref());

        match index.get(&canon) {
            Some(&slot) => {
                order[slot] = action;
                repeats_page = false;
            }
            None => {
                index.insert(canon, order.len());
                order.push(action);
            }
        }
    }

    if repeats_page {
        return WritePlanRef {
            upserts: Cow::Borrowed(page),
            deletes: Vec::new(),
            failed,
        };
    }
    let mut upserts = Vec::new();
    let mut deletes = Vec::new();
    for action in order {
        match action {
            Action::Upsert(i) => {
                upserts.push(strip_marker(page[i].clone(), spec.delete_marker.as_ref()))
            }
            Action::Delete(k) => deletes.push(k),
        }
    }
    WritePlanRef {
        upserts: Cow::Owned(upserts),
        deletes,
        failed,
    }
}

/// Split a keyed page into runs of consecutive upserts or deletes and plan
/// each run, so the runs apply in page order. One [`plan_writes`] over the
/// whole page applies every upsert before every delete; when a delete and a
/// later upsert address keys that differ in JSON but are equal under the
/// destination's collation (`"Bob"` / `"bob"`), that order deletes the row the
/// page re-inserted. Rows with no usable key are left out — the caller reports
/// them from its own [`plan_writes`] over the page.
///
/// Identity for de-duplication is typed and JSON-exact (`7`, `7.0` and `"7"`
/// are three keys); a run is also cut wherever a row's key is *weakly* equal
/// ([`weak_key_identity`]) to an earlier, typed-different key of the same run,
/// so keys the database may treat as one never share a statement.
pub fn plan_writes_ordered(page: &[Value], spec: &WriteSpec) -> Vec<WritePlan> {
    plan_writes_typed_ordered(page, spec)
}

/// [`plan_writes_ordered`] without copying a run the plan would only repeat
/// (see [`WritePlanRef`]).
pub fn plan_writes_ordered_borrowed<'a>(
    page: &'a [Value],
    spec: &WriteSpec,
) -> Vec<WritePlanRef<'a>> {
    plan_writes_typed_ordered_borrowed(page, spec)
}

/// Owned twin of [`plan_writes_typed_ordered_borrowed`].
pub fn plan_writes_typed_ordered(page: &[Value], spec: &WriteSpec) -> Vec<WritePlan> {
    plan_writes_typed_ordered_with(page, spec, text_fold_ascii_ci)
}

/// [`plan_writes_typed_ordered`] with the text fold of the destination's key
/// equality: [`text_fold_exact`] for a binary collation (nothing but identical
/// text collides, so non-ASCII keys never split a page), or a fold at least as
/// coarse as a case/accent-insensitive collation.
pub fn plan_writes_typed_ordered_with(
    page: &[Value],
    spec: &WriteSpec,
    fold: TextFold,
) -> Vec<WritePlan> {
    plan_writes_typed_ordered_borrowed_with(page, spec, fold)
        .into_iter()
        .map(WritePlanRef::into_owned)
        .collect()
}

/// The plans of a keyed page for a destination that applies one plan as upserts
/// then deletes: a single [`plan_writes`] plan when no two keys may be equal to
/// the database (order between the operations is then immaterial, and one
/// statement per kind is cheapest), else the ordered runs of
/// [`plan_writes_typed_ordered_with`].
pub fn plan_writes_runs_with(page: &[Value], spec: &WriteSpec, fold: TextFold) -> Vec<WritePlan> {
    if page_has_colliding_keys_with(page, spec, fold) {
        plan_writes_typed_ordered_with(page, spec, fold)
    } else {
        let mut plan = plan_writes(page, spec);
        plan.failed.clear();
        vec![plan]
    }
}

/// [`plan_writes_runs_with`] under the ASCII case/trailing-space fold.
pub fn plan_writes_runs(page: &[Value], spec: &WriteSpec) -> Vec<WritePlan> {
    plan_writes_runs_with(page, spec, text_fold_ascii_ci)
}

/// How a destination compares key text: maps text to a form that is equal for
/// every pair the database treats as equal (it may also equate more).
pub type TextFold = fn(&str) -> String;

/// Binary comparison: text is equal only when identical.
pub fn text_fold_exact(s: &str) -> String {
    s.to_owned()
}

/// ASCII case and trailing-space insensitive comparison.
pub fn text_fold_ascii_ci(s: &str) -> String {
    s.trim_end_matches(' ').to_ascii_lowercase()
}

/// Plan consecutive keyed operations without merging distinct JSON storage
/// types, cutting a new run where keys may be equal to the database.
#[doc(hidden)]
pub fn plan_writes_typed_ordered_borrowed<'a>(
    page: &'a [Value],
    spec: &WriteSpec,
) -> Vec<WritePlanRef<'a>> {
    plan_writes_typed_ordered_borrowed_with(page, spec, text_fold_ascii_ci)
}

/// [`plan_writes_typed_ordered_borrowed`] with an explicit [`TextFold`].
pub fn plan_writes_typed_ordered_borrowed_with<'a>(
    page: &'a [Value],
    spec: &WriteSpec,
    fold: TextFold,
) -> Vec<WritePlanRef<'a>> {
    plan_ordered_by(page, spec, typed_identity, fold)
}

fn typed_identity(key: &KeyTuple) -> String {
    let values: Vec<&Value> = key.0.iter().map(|(_, value)| value).collect();
    serde_json::to_string(&values).expect("JSON key serializes")
}

/// A superset of any database's key equality, used only to decide which keys
/// must not share one statement. Per component: numbers and numeric strings
/// fold to one canonical decimal text (`"01"`, `1`, `1.0`), booleans to
/// `1`/`0`, ASCII strings are lower-cased with trailing spaces trimmed, and
/// every non-ASCII string maps to one shared token (accent-insensitive
/// collations). Two identities are returned: the exact fold and a fold through
/// `f64`, so integers that a DOUBLE key column cannot tell apart also collide.
/// Two keys are weakly equal when they share either.
pub fn weak_key_identity(key: &KeyTuple) -> Vec<String> {
    weak_key_identity_with(key, text_fold_ascii_ci)
}

/// [`weak_key_identity`] under the destination's text fold.
pub fn weak_key_identity_with(key: &KeyTuple, fold: TextFold) -> Vec<String> {
    let mut exact = Vec::with_capacity(key.0.len());
    let mut approx = Vec::with_capacity(key.0.len());
    for (_, v) in &key.0 {
        let (e, a) = weak_component(v, fold);
        exact.push(e);
        approx.push(a);
    }
    vec![
        serde_json::to_string(&exact).expect("strings serialize"),
        format!(
            "~{}",
            serde_json::to_string(&approx).expect("strings serialize")
        ),
    ]
}

/// Keys seen so far in one statement group, to find a key the database may
/// treat as equal to an earlier, typed-different one.
#[derive(Default)]
struct Collisions {
    /// weak identity -> typed identity of the key that first claimed it
    weak: HashMap<String, String>,
}

impl Collisions {
    fn collides(&self, typed: &str, identities: &[String]) -> bool {
        identities
            .iter()
            .any(|w| self.weak.get(w).is_some_and(|t| t != typed))
    }

    fn insert(&mut self, typed: &str, identities: Vec<String>) {
        for w in identities {
            self.weak.entry(w).or_insert_with(|| typed.to_owned());
        }
    }

    fn clear(&mut self) {
        self.weak.clear();
    }

    /// [`Collisions::collides`] over the identities in `scratch`, without
    /// building owned strings.
    fn collides_buffered(&self, typed: &str, scratch: &WeakScratch) -> bool {
        [scratch.exact(), scratch.approx()]
            .into_iter()
            .any(|w| self.weak.get(w).is_some_and(|t| t != typed))
    }

    /// [`Collisions::insert`] over the identities in `scratch`; copies a
    /// string only when it is new.
    fn insert_buffered(&mut self, typed: &str, scratch: &WeakScratch) {
        for w in [scratch.exact(), scratch.approx()] {
            if !self.weak.contains_key(w) {
                self.weak.insert(w.to_owned(), typed.to_owned());
            }
        }
    }
}

/// The two strings of [`weak_key_identity_with`], written into buffers that
/// live across the rows of a page (the approximate one carries its `~`).
#[derive(Default)]
struct WeakScratch {
    exact: Vec<u8>,
    approx: Vec<u8>,
    components: Vec<(String, String)>,
}

impl WeakScratch {
    fn fill(&mut self, key: &KeyTuple, fold: TextFold) {
        self.components.clear();
        self.components
            .extend(key.0.iter().map(|(_, v)| weak_component(v, fold)));
        self.exact.clear();
        self.approx.clear();
        self.approx.push(b'~');
        Self::array(
            &mut self.exact,
            self.components.iter().map(|c| c.0.as_str()),
        );
        Self::array(
            &mut self.approx,
            self.components.iter().map(|c| c.1.as_str()),
        );
    }

    /// `serde_json::to_string` of a `Vec<String>`: `["a","b"]`, JSON-escaped.
    fn array<'s>(out: &mut Vec<u8>, items: impl Iterator<Item = &'s str>) {
        out.push(b'[');
        for (i, item) in items.enumerate() {
            if i > 0 {
                out.push(b',');
            }
            serde_json::to_writer(&mut *out, item).expect("a string serializes");
        }
        out.push(b']');
    }

    fn exact(&self) -> &str {
        std::str::from_utf8(&self.exact).expect("JSON text is UTF-8")
    }

    fn approx(&self) -> &str {
        std::str::from_utf8(&self.approx).expect("JSON text is UTF-8")
    }
}

/// Whether any two keys of a keyed page differ in JSON type or spelling yet
/// may be equal to the database ([`weak_key_identity`]). When none do, the
/// order of a page's upserts and deletes is immaterial and one plan per kind
/// is exact.
pub fn page_has_colliding_keys(page: &[Value], spec: &WriteSpec) -> bool {
    page_has_colliding_keys_with(page, spec, text_fold_ascii_ci)
}

/// [`page_has_colliding_keys`] under the destination's text fold.
pub fn page_has_colliding_keys_with(page: &[Value], spec: &WriteSpec, fold: TextFold) -> bool {
    let mut seen = Collisions::default();
    for rec in page {
        let Ok(key) = extract_key(rec, &spec.key) else {
            continue;
        };
        let typed = typed_identity(&key);
        let identities = weak_key_identity_with(&key, fold);
        if seen.collides(&typed, &identities) {
            return true;
        }
        seen.insert(&typed, identities);
    }
    false
}

fn weak_component(v: &Value, fold: TextFold) -> (String, String) {
    let text = match v {
        Value::Bool(b) => return (u8::from(*b).to_string(), u8::from(*b).to_string()),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        other => {
            let t = crate::util::canonical_json(other);
            return (t.clone(), t);
        }
    };
    let trimmed = text.trim();
    if let Some(dec) = decimal_text(trimmed) {
        let approx = dec
            .parse::<f64>()
            .map(|f| format!("{f:e}"))
            .unwrap_or_else(|_| dec.clone());
        return (dec, approx);
    }
    // Values a typed column of any dialect compares by meaning, not by text:
    // booleans, timestamps/dates and UUIDs.
    let lower = trimmed.to_ascii_lowercase();
    let boolean = match lower.as_str() {
        "true" | "t" | "yes" | "y" | "on" => Some("1"),
        "false" | "f" | "no" | "n" | "off" => Some("0"),
        _ => None,
    };
    if let Some(b) = boolean {
        return (b.to_owned(), b.to_owned());
    }
    if let Some(t) = temporal_text(trimmed) {
        return (t.clone(), t);
    }
    if let Some(u) = uuid_text(&lower) {
        return (u.clone(), u);
    }
    let t = fold(&text);
    (t.clone(), t)
}

/// `YYYY-MM-DD[( |T)HH:MM[:SS[.f]]][Z|+00:00]` as `YYYY-MM-DD HH:MM:SS[.f]`
/// (a date is midnight; a zero offset is UTC). A non-zero offset is left
/// alone: it cannot be folded without a calendar.
fn temporal_text(t: &str) -> Option<String> {
    let b = t.as_bytes();
    let digits = |r: std::ops::Range<usize>| {
        b.get(r.clone())
            .is_some_and(|d| d.iter().all(u8::is_ascii_digit))
    };
    if b.len() < 10
        || !digits(0..4)
        || b[4] != b'-'
        || !digits(5..7)
        || b[7] != b'-'
        || !digits(8..10)
    {
        return None;
    }
    let date = &t[..10];
    let mut rest = &t[10..];
    if rest.is_empty() {
        return Some(format!("{date} 00:00:00"));
    }
    rest = rest.strip_prefix([' ', 'T']).filter(|r| !r.is_empty())?;
    let zero_offset = ["Z", "z", "+00:00", "+0000", "+00"];
    let mut time = rest;
    for z in zero_offset {
        if let Some(t) = time.strip_suffix(z) {
            time = t;
            break;
        }
    }
    let tb = time.as_bytes();
    let ok = |r: std::ops::Range<usize>| {
        tb.get(r.clone())
            .is_some_and(|d| d.iter().all(u8::is_ascii_digit))
    };
    if tb.len() < 5 || !ok(0..2) || tb[2] != b':' || !ok(3..5) {
        return None;
    }
    let (secs, frac) = match tb.len() {
        5 => ("00", ""),
        8 if tb[5] == b':' && ok(6..8) => (&time[6..8], ""),
        n if n > 9
            && tb[5] == b':'
            && ok(6..8)
            && tb[8] == b'.'
            && tb[9..].iter().all(u8::is_ascii_digit) =>
        {
            (&time[6..8], &time[9..])
        }
        _ => return None,
    };
    let frac = frac.trim_end_matches('0');
    let frac = if frac.is_empty() {
        String::new()
    } else {
        format!(".{frac}")
    };
    Some(format!(
        "{date} {}:{}:{secs}{frac}",
        &time[0..2],
        &time[3..5]
    ))
}

/// 32 hex digits, with or without dashes and braces, lower-cased.
fn uuid_text(lower: &str) -> Option<String> {
    let t = lower.trim_matches(['{', '}']);
    let hex: String = t.chars().filter(|c| *c != '-').collect();
    (hex.len() == 32 && hex.bytes().all(|b| b.is_ascii_hexdigit()) && t.len() <= 38).then_some(hex)
}

/// `text` as canonical decimal text when it is a plain decimal or float
/// literal (`+01.50` -> `1.5`, `1e3` -> `1e3`), else `None`.
fn decimal_text(text: &str) -> Option<String> {
    let (sign, rest) = match text.as_bytes().first()? {
        b'-' => ("-", &text[1..]),
        b'+' => ("", &text[1..]),
        _ => ("", text),
    };
    let (mantissa, exp) = match rest.split_once(['e', 'E']) {
        Some((m, e)) => (m, Some(e)),
        None => (rest, None),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if (int.is_empty() && frac.is_empty()) || !digits(int) || !digits(frac) {
        return None;
    }
    if let Some(e) = exp {
        let e = e.strip_prefix(['+', '-']).unwrap_or(e);
        if e.is_empty() || !digits(e) {
            return None;
        }
        // Exponent forms are compared through the f64 identity only.
        return Some(format!("{sign}{}e", rest.to_ascii_lowercase()));
    }
    let int = int.trim_start_matches('0');
    let frac = frac.trim_end_matches('0');
    let int = if int.is_empty() { "0" } else { int };
    let negative = sign == "-" && !(int == "0" && frac.is_empty());
    let sign = if negative { "-" } else { "" };
    Some(if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    })
}

fn plan_ordered_by<'a>(
    page: &'a [Value],
    spec: &WriteSpec,
    identity: impl Fn(&KeyTuple) -> String,
    fold: TextFold,
) -> Vec<WritePlanRef<'a>> {
    let mut plans = Vec::new();
    let mut run_start: Option<usize> = None;
    let mut run_is_delete = false;
    let mut seen = Collisions::default();
    let mut scratch = WeakScratch::default();
    // Distinct integers of at most 2^53 in magnitude have distinct exact and
    // `f64` folds, so no two typed-different keys can collide: the weak
    // identities (most of the per-row cost) are not needed.
    let exact_ints = keys_are_exact_integers(page, &spec.key);
    let flush = |start: usize, end: usize, plans: &mut Vec<WritePlanRef<'a>>| {
        let mut plan = plan_writes_by(&page[start..end], spec, &identity);
        plan.failed.clear();
        plans.push(plan);
    };
    for (i, rec) in page.iter().enumerate() {
        let Ok(key) = extract_key(rec, &spec.key) else {
            continue;
        };
        let is_delete = match spec.write_mode {
            WriteMode::Delete => true,
            WriteMode::Upsert => is_delete_marked(rec, spec.delete_marker.as_ref()),
            WriteMode::Append | WriteMode::Overwrite => false,
        };
        let typed = identity(&key);
        // The weak identities are written into reused buffers: the collision
        // check borrows them, and only an insert copies them out.
        let has_identities = !exact_ints;
        if has_identities {
            scratch.fill(&key, fold);
        }
        let collides = has_identities && seen.collides_buffered(&typed, &scratch);
        match run_start {
            Some(start) if is_delete != run_is_delete || collides => {
                flush(start, i, &mut plans);
                run_start = Some(i);
                seen.clear();
            }
            Some(_) => {}
            None => run_start = Some(i),
        }
        run_is_delete = is_delete;
        if has_identities {
            seen.insert_buffered(&typed, &scratch);
        }
    }
    if let Some(start) = run_start {
        flush(start, page.len(), &mut plans);
    }
    plans
}

/// Whether every readable key component of the page is an integer that an
/// `f64` holds exactly (|n| <= 2^53). Rows with a missing or null key column
/// are skipped, as the planner skips them.
fn keys_are_exact_integers(page: &[Value], key: &[String]) -> bool {
    const LIMIT: i128 = 1 << 53;
    !key.is_empty()
        && page.iter().all(|rec| {
            let Some(obj) = rec.as_object() else {
                return true;
            };
            key.iter().all(|col| match obj.get(col) {
                None | Some(Value::Null) => true,
                Some(Value::Number(n)) => n
                    .as_i64()
                    .map(i128::from)
                    .or_else(|| n.as_u64().map(i128::from))
                    .is_some_and(|v| v.abs() <= LIMIT),
                Some(_) => false,
            })
        })
}

/// The rows of a keyed page whose key cannot be read, with the reason —
/// what [`plan_writes`] reports as `failed`, without planning the page.
pub fn key_failures(page: &[Value], spec: &WriteSpec) -> Vec<(usize, String)> {
    page.iter()
        .enumerate()
        .filter_map(|(i, rec)| key_error(rec, &spec.key).map(|m| (i, m)))
        .collect()
}

/// The key tuple of a record in `key` order, or `None` when a key column is
/// missing or null — the same rule [`plan_writes`] applies.
pub fn record_key(rec: &Value, key: &[String]) -> Option<KeyTuple> {
    extract_key(rec, key).ok()
}

/// Why [`extract_key`] refuses `rec`, without building the key.
fn key_error(rec: &Value, key: &[String]) -> Option<String> {
    let Some(obj) = rec.as_object() else {
        return Some("record is not a JSON object".to_string());
    };
    key.iter().find_map(|col| match obj.get(col) {
        None => Some(format!("missing key column '{col}'")),
        Some(Value::Null) => Some(format!("null value for key column '{col}'")),
        Some(_) => None,
    })
}

/// Pull the key columns out of a record in `key` order. Missing key or null
/// key value is an error.
fn extract_key(rec: &Value, key: &[String]) -> Result<KeyTuple, String> {
    let obj = rec
        .as_object()
        .ok_or_else(|| "record is not a JSON object".to_string())?;
    let mut out = Vec::with_capacity(key.len());
    for col in key {
        match obj.get(col) {
            None => return Err(format!("missing key column '{col}'")),
            Some(Value::Null) => return Err(format!("null value for key column '{col}'")),
            Some(v) => out.push((col.clone(), v.clone())),
        }
    }
    Ok(KeyTuple(out))
}

fn is_delete_marked(rec: &Value, marker: Option<&DeleteMarker>) -> bool {
    let Some(dm) = marker else { return false };
    let Some(v) = rec.get(&dm.field) else {
        return false;
    };
    let Some(s) = v.as_str() else { return false };
    dm.values.iter().any(|m| m == s)
}

fn carries_marker(rec: &Value, marker: Option<&DeleteMarker>) -> bool {
    marker.is_some_and(|dm| rec.get(&dm.field).is_some())
}

fn strip_marker(mut rec: Value, marker: Option<&DeleteMarker>) -> Value {
    if let (Some(dm), Value::Object(map)) = (marker, &mut rec) {
        map.remove(&dm.field);
    }
    rec
}

/// Stable canonical string for a key tuple, for dedup. Scalars compare by
/// their text, as a database compares a key column, so `7`, `7.0` and `"7"`
/// are one key — the rule `rollback::canonical_key` applies too.
fn canonical(k: &KeyTuple) -> String {
    let arr: Vec<String> = k.0.iter().map(|(_, v)| key_scalar_text(v)).collect();
    serde_json::to_string(&arr).expect("a Vec<String> always serializes")
}

pub(crate) fn key_scalar_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => match n.as_f64() {
            Some(f)
                if n.as_i64().is_none()
                    && n.as_u64().is_none()
                    && f.fract() == 0.0
                    && f.abs() < 9_007_199_254_740_992.0 =>
            {
                (f as i64).to_string()
            }
            _ => n.to_string(),
        },
        Value::Bool(b) => b.to_string(),
        other => crate::util::canonical_json(other),
    }
}

/// Render a key tuple into a single document id (Elasticsearch `_id`).
///
/// A single-column key is rendered as its plain string / JSON form (no
/// separator can collide). A **composite** key is rendered as a canonical JSON
/// array of its values rather than a separator-join: a plain join is not
/// injective — e.g. `["a_", "b"]` and `["a", "_b"]` both collapse to `"a__b"`
/// under separator `"_"`, silently overwriting two distinct rows with one. JSON
/// encoding escapes any separator-like characters in the values, so distinct key
/// tuples always map to distinct ids.
///
/// Assumes each key column has a consistent JSON type across records (the
/// normal case for SQL and CDC sources); it does not disambiguate, e.g., the
/// integer `7` from the string `"7"` in the same column.
pub fn key_to_doc_id(k: &KeyTuple, separator: &str) -> String {
    let _ = separator; // retained for API stability; no separator can collide now
    if k.0.len() == 1 {
        return match &k.0[0].1 {
            Value::String(s) => s.clone(),
            other => crate::util::canonical_json(other),
        };
    }
    let values: Vec<Value> = k.0.iter().map(|(_, v)| v.clone()).collect();
    crate::util::canonical_json(&Value::Array(values))
}

/// Build a Mongo/ES filter document `{ col: value, … }` from a key tuple.
pub fn key_to_filter(k: &KeyTuple) -> Map<String, Value> {
    k.0.iter().map(|(c, v)| (c.clone(), v.clone())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deterministic generator for the differential tests.
    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }
        fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
            &of[(self.next() as usize) % of.len()]
        }
    }

    fn sample_key_value(g: &mut Lcg) -> Value {
        let texts = [
            "a",
            "A",
            "a ",
            "Ab",
            "\u{e9}",
            "e",
            "01",
            "1",
            "1.0",
            " 1 ",
            "true",
            "T",
            "no",
            "2024-01-02",
            "2024-01-02 00:00:00",
            "2024-01-02T00:00:00Z",
            "550e8400-e29b-41d4-a716-446655440000",
            "q\"uote",
            "back\\slash",
            "",
        ];
        match g.next() % 6 {
            0 => json!(g.next() % 5),
            1 => json!((g.next() % 5) as f64 + 0.5),
            2 => json!(g.next().is_multiple_of(2)),
            3 => Value::String(g.pick(&texts).to_string()),
            4 => json!(9_007_199_254_740_993i64 + (g.next() % 3) as i64),
            _ => json!({"k": g.next() % 2}),
        }
    }

    /// `plan_ordered_by` as it was before the weak identities went through
    /// reusable buffers: the oracle for the differential test.
    fn reference_ordered<'a>(
        page: &'a [Value],
        spec: &WriteSpec,
        fold: TextFold,
    ) -> Vec<WritePlanRef<'a>> {
        let mut plans = Vec::new();
        let mut run_start: Option<usize> = None;
        let mut run_is_delete = false;
        let mut seen = Collisions::default();
        let exact_ints = keys_are_exact_integers(page, &spec.key);
        for (i, rec) in page.iter().enumerate() {
            let Ok(key) = extract_key(rec, &spec.key) else {
                continue;
            };
            let is_delete = match spec.write_mode {
                WriteMode::Delete => true,
                WriteMode::Upsert => is_delete_marked(rec, spec.delete_marker.as_ref()),
                WriteMode::Append | WriteMode::Overwrite => false,
            };
            let typed = typed_identity(&key);
            let identities = if exact_ints {
                Vec::new()
            } else {
                weak_key_identity_with(&key, fold)
            };
            let collides = seen.collides(&typed, &identities);
            match run_start {
                Some(start) if is_delete != run_is_delete || collides => {
                    let mut plan = plan_writes_by(&page[start..i], spec, typed_identity);
                    plan.failed.clear();
                    plans.push(plan);
                    run_start = Some(i);
                    seen.clear();
                }
                Some(_) => {}
                None => run_start = Some(i),
            }
            run_is_delete = is_delete;
            seen.insert(&typed, identities);
        }
        if let Some(start) = run_start {
            let mut plan = plan_writes_by(&page[start..], spec, typed_identity);
            plan.failed.clear();
            plans.push(plan);
        }
        plans
    }

    /// CORE-PIPE-L13: the buffered weak identities are the strings
    /// `weak_key_identity_with` builds, and the ordered planner plans every
    /// generated page exactly as the allocating version did.
    #[test]
    fn buffered_weak_identities_match_the_allocating_ones() {
        let mut g = Lcg(7);
        let mut scratch = WeakScratch::default();
        for round in 0..400 {
            let width = 1 + (round % 3);
            let key_cols: Vec<String> = (0..width).map(|i| format!("k{i}")).collect();
            let spec = WriteSpec {
                write_mode: WriteMode::Upsert,
                key: key_cols.clone(),
                delete_marker: Some(DeleteMarker {
                    field: "op".into(),
                    values: vec!["d".into()],
                }),
                ..Default::default()
            };
            let page: Vec<Value> = (0..30)
                .map(|_| {
                    let mut o = Map::new();
                    for c in &key_cols {
                        if !g.next().is_multiple_of(20) {
                            o.insert(c.clone(), sample_key_value(&mut g));
                        }
                    }
                    if g.next().is_multiple_of(4) {
                        o.insert("op".into(), json!("d"));
                    }
                    Value::Object(o)
                })
                .collect();
            for fold in [text_fold_ascii_ci as TextFold, text_fold_exact] {
                for rec in &page {
                    if let Ok(key) = extract_key(rec, &spec.key) {
                        scratch.fill(&key, fold);
                        let old = weak_key_identity_with(&key, fold);
                        assert_eq!(scratch.exact(), old[0]);
                        assert_eq!(scratch.approx(), old[1]);
                    }
                }
                let new = plan_ordered_by(&page, &spec, typed_identity, fold);
                let old = reference_ordered(&page, &spec, fold);
                assert_eq!(format!("{new:?}"), format!("{old:?}"), "round {round}");
            }
        }
    }

    /// CORE-PIPE-L13: the integer fast path applies only where no two distinct
    /// keys can fold together, and it plans exactly what the general path does.
    #[test]
    fn the_integer_key_fast_path_is_exact_and_bounded() {
        let key = vec!["id".to_owned()];
        let page = |ids: &[i64]| -> Vec<Value> { ids.iter().map(|i| json!({ "id": i })).collect() };
        assert!(keys_are_exact_integers(&page(&[1, -5, 1 << 53]), &key));
        assert!(!keys_are_exact_integers(&page(&[(1 << 53) + 1]), &key));
        assert!(!keys_are_exact_integers(&[json!({"id": "1"})], &key));
        assert!(!keys_are_exact_integers(&[json!({"id": 1.5})], &key));
        assert!(!keys_are_exact_integers(&[json!({"id": true})], &key));
        // A missing key column is skipped, as the planner skips the row.
        assert!(keys_are_exact_integers(
            &[json!({"id": 1}), json!({"x": 1})],
            &key
        ));
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: key.clone(),
            delete_marker: Some(DeleteMarker {
                field: "op".into(),
                values: vec!["d".into()],
            }),
            ..Default::default()
        };
        let rows = vec![
            json!({"id": 1, "v": 1}),
            json!({"id": 1, "op": "d"}),
            json!({"id": 2, "v": 2}),
        ];
        let plans = plan_writes_typed_ordered_borrowed(&rows, &spec);
        // Page order is kept: upsert 1, delete 1, upsert 2.
        assert_eq!(plans.len(), 3, "{plans:?}");
        assert_eq!(plans[1].deletes.len(), 1);
    }

    /// The plan as it was built when every row was cloned as it was read.
    fn reference_plan(page: &[Value], spec: &WriteSpec) -> WritePlan {
        enum Action {
            Upsert(Value),
            Delete(KeyTuple),
        }
        let mut plan = WritePlan::default();
        let mut index: HashMap<String, usize> = HashMap::new();
        let mut order: Vec<Action> = Vec::new();
        for (i, rec) in page.iter().enumerate() {
            let key_tuple = match extract_key(rec, &spec.key) {
                Ok(k) => k,
                Err(msg) => {
                    plan.failed.push((i, msg));
                    continue;
                }
            };
            let canon = canonical(&key_tuple);
            let is_delete = spec.write_mode == WriteMode::Delete
                || (spec.write_mode == WriteMode::Upsert
                    && is_delete_marked(rec, spec.delete_marker.as_ref()));
            let action = if is_delete {
                Action::Delete(key_tuple)
            } else {
                Action::Upsert(strip_marker(rec.clone(), spec.delete_marker.as_ref()))
            };
            match index.get(&canon) {
                Some(&slot) => order[slot] = action,
                None => {
                    index.insert(canon, order.len());
                    order.push(action);
                }
            }
        }
        for action in order {
            match action {
                Action::Upsert(v) => plan.upserts.push(v),
                Action::Delete(k) => plan.deletes.push(k),
            }
        }
        plan
    }

    #[test]
    fn plans_and_key_failures_match_the_row_cloning_planner() {
        let page = vec![
            serde_json::json!({"id": 1, "v": "a", "__op": "u"}),
            serde_json::json!({"id": 2, "v": "b"}),
            serde_json::json!({"id": 1, "v": "c", "__op": "d"}),
            serde_json::json!({"id": "1", "v": "d"}),
            serde_json::json!({"v": "no key"}),
            serde_json::json!({"id": null, "v": "null key"}),
            serde_json::json!("not an object"),
            serde_json::json!({"id": 2, "v": "e", "__op": "u"}),
            serde_json::json!({"id": 3, "tenant": "x", "__op": "d"}),
            serde_json::json!({"id": 3, "tenant": "x", "v": "back"}),
            serde_json::json!({"id": 1.0, "tenant": null}),
        ];
        let marker = DeleteMarker {
            field: "__op".into(),
            values: vec!["d".into()],
        };
        for write_mode in [WriteMode::Upsert, WriteMode::Delete] {
            for key in [vec!["id".to_string()], vec!["id".into(), "tenant".into()]] {
                for delete_marker in [None, Some(marker.clone())] {
                    let spec = WriteSpec {
                        write_mode,
                        key: key.clone(),
                        delete_marker,
                        ..WriteSpec::default()
                    };
                    let plan = plan_writes(&page, &spec);
                    let reference = reference_plan(&page, &spec);
                    assert_eq!(plan.upserts, reference.upserts, "{spec:?}");
                    assert_eq!(plan.deletes, reference.deletes, "{spec:?}");
                    assert_eq!(plan.failed, reference.failed, "{spec:?}");
                    assert_eq!(key_failures(&page, &spec), reference.failed, "{spec:?}");
                    for rec in &page {
                        assert_eq!(key_error(rec, &key), extract_key(rec, &key).err());
                    }
                    let ordered = plan_writes_ordered(&page, &spec);
                    let rows: usize = ordered
                        .iter()
                        .map(|p| p.upserts.len() + p.deletes.len())
                        .sum();
                    assert!(rows > 0 && ordered.iter().all(|p| p.failed.is_empty()));
                }
            }
        }
    }
    use serde_json::json;

    fn repeats_page(page: &[Value], spec: &WriteSpec, plan: &WritePlan) -> bool {
        plan.failed.is_empty()
            && plan.deletes.is_empty()
            && plan.upserts.len() == page.len()
            && page
                .iter()
                .all(|r| !carries_marker(r, spec.delete_marker.as_ref()))
    }

    fn assert_same_plan(got: &WritePlan, want: &WritePlan, what: &str) {
        assert_eq!(got.upserts, want.upserts, "{what}");
        assert_eq!(got.deletes, want.deletes, "{what}");
        assert_eq!(got.failed, want.failed, "{what}");
    }

    fn generated_pages() -> Vec<Vec<Value>> {
        let ids = [
            json!(1),
            json!(1.0),
            json!("1"),
            json!(2),
            json!("b"),
            json!(true),
            json!(null),
            json!([1, 2]),
            json!({"k": 1}),
        ];
        let ops = [None, Some(json!("d")), Some(json!("u")), Some(json!(7))];
        let mut rows = vec![json!("not an object"), json!(3), json!({"v": "no key"})];
        for (n, id) in ids.iter().enumerate() {
            for (m, op) in ops.iter().enumerate() {
                let mut row = json!({"id": id, "v": format!("{n}-{m}")});
                if m % 2 == 0 {
                    row["tenant"] = if n % 3 == 0 { json!(null) } else { json!("x") };
                }
                if let Some(op) = op {
                    row["__op"] = op.clone();
                }
                rows.push(row);
            }
        }
        let mut pages = vec![
            Vec::new(),
            vec![
                json!({"id": 1, "tenant": "x"}),
                json!({"id": 2, "tenant": "x"}),
            ],
            vec![
                json!({"id": 1, "tenant": "x"}),
                json!({"id": 1, "tenant": "y"}),
            ],
            vec![json!({"id": 1, "v": "a"}), json!({"id": "1", "v": "b"})],
            vec![json!({"id": 1, "v": "a"}), json!({"id": 1.0, "v": "b"})],
            vec![json!({"id": 1, "__op": "u", "tenant": "x"})],
            vec![json!({"id": 1, "__op": "d", "tenant": "x"})],
            vec![json!({"id": 1, "__op": null, "tenant": "x"})],
            vec![
                json!({"id": 1, "tenant": "x", "__op": "d"}),
                json!({"id": 1, "tenant": "x", "v": "back"}),
            ],
            vec![
                json!({"id": 1, "tenant": "x", "v": "first"}),
                json!({"id": 1, "tenant": "x", "__op": "d"}),
            ],
            vec![json!({"id": 1, "tenant": "x"}), json!("not an object")],
            vec![
                json!({"id": null, "tenant": "x"}),
                json!({"id": 2, "tenant": "x"}),
            ],
        ];
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..400 {
            let mut page = Vec::new();
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            for _ in 0..(state % 7) {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                page.push(rows[(state % rows.len() as u64) as usize].clone());
            }
            pages.push(page);
        }
        pages
    }

    #[test]
    fn borrowed_plans_match_the_row_cloning_planner() {
        let marker = DeleteMarker {
            field: "__op".into(),
            values: vec!["d".into()],
        };
        let (mut borrowed_seen, mut owned_seen) = (0usize, 0usize);
        for page in generated_pages() {
            for write_mode in [WriteMode::Upsert, WriteMode::Delete] {
                for key in [vec!["id".to_string()], vec!["id".into(), "tenant".into()]] {
                    for delete_marker in [None, Some(marker.clone())] {
                        let spec = WriteSpec {
                            write_mode,
                            key: key.clone(),
                            delete_marker,
                            ..WriteSpec::default()
                        };
                        let what = format!("{spec:?} {page:?}");
                        let reference = reference_plan(&page, &spec);
                        let owned = plan_writes(&page, &spec);
                        let borrowed = plan_writes_borrowed(&page, &spec);
                        assert_eq!(&borrowed.upserts[..], &owned.upserts[..], "{what}");
                        let is_borrowed = matches!(borrowed.upserts, Cow::Borrowed(_));
                        assert_eq!(
                            is_borrowed,
                            repeats_page(&page, &spec, &reference),
                            "{what}"
                        );
                        if is_borrowed {
                            borrowed_seen += 1;
                        } else {
                            owned_seen += 1;
                        }
                        assert_same_plan(&owned, &reference, &what);
                        assert_same_plan(&borrowed.into_owned(), &reference, &what);

                        let exact = plan_writes_exact(&page, &spec);
                        let exact_borrowed = plan_writes_exact_borrowed(&page, &spec);
                        assert_eq!(
                            matches!(exact_borrowed.upserts, Cow::Borrowed(_)),
                            repeats_page(&page, &spec, &exact),
                            "{what}"
                        );
                        assert_same_plan(&exact_borrowed.into_owned(), &exact, &what);

                        let ordered = plan_writes_ordered(&page, &spec);
                        let ordered_borrowed = plan_writes_ordered_borrowed(&page, &spec);
                        assert_eq!(ordered.len(), ordered_borrowed.len(), "{what}");
                        let mut cursor = 0usize;
                        for (run, run_borrowed) in ordered.iter().zip(ordered_borrowed) {
                            assert!(run_borrowed.failed.is_empty(), "{what}");
                            if let Cow::Borrowed(rows) = run_borrowed.upserts {
                                let start = page[cursor..]
                                    .iter()
                                    .position(|r| std::ptr::eq(r, &rows[0]))
                                    .map(|at| at + cursor);
                                assert!(rows.is_empty() || start.is_some(), "{what}");
                                cursor = start.unwrap_or(cursor) + rows.len();
                                assert!(run.deletes.is_empty(), "{what}");
                            }
                            assert_same_plan(&run_borrowed.into_owned(), run, &what);
                        }
                    }
                }
            }
        }
        assert!(borrowed_seen > 50 && owned_seen > 50);
    }

    #[test]
    fn exact_borrowed_planning_copies_only_pages_it_changes() {
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            ..Default::default()
        };
        let apart = vec![json!({"id": 7, "v": "a"}), json!({"id": "7", "v": "b"})];
        assert!(matches!(
            plan_writes_exact_borrowed(&apart, &spec).upserts,
            Cow::Borrowed(_)
        ));
        assert!(matches!(
            plan_writes_borrowed(&apart, &spec).upserts,
            Cow::Owned(_)
        ));
        let same = vec![json!({"id": 7, "v": "a"}), json!({"id": 7.0, "v": "b"})];
        let plan = plan_writes_exact_borrowed(&same, &spec);
        assert!(matches!(plan.upserts, Cow::Owned(_)));
        assert_eq!(plan.upserts.to_vec(), vec![json!({"id": 7.0, "v": "b"})]);
    }

    #[test]
    fn a_clean_upsert_page_is_not_copied() {
        let marker = DeleteMarker {
            field: "__op".into(),
            values: vec!["d".into()],
        };
        let page: Vec<Value> = (0..50)
            .map(|i| json!({"id": i, "name": format!("row-{i}")}))
            .collect();
        for delete_marker in [None, Some(marker)] {
            let spec = WriteSpec {
                write_mode: WriteMode::Upsert,
                key: vec!["id".into()],
                delete_marker,
                ..Default::default()
            };
            let plan = plan_writes_borrowed(&page, &spec);
            let Cow::Borrowed(rows) = plan.upserts else {
                panic!("a clean page must be borrowed");
            };
            assert!(std::ptr::eq(rows.as_ptr(), page.as_ptr()));
            assert_eq!(rows.len(), page.len());
            assert!(plan.deletes.is_empty() && plan.failed.is_empty());

            let runs = plan_writes_ordered_borrowed(&page, &spec);
            assert_eq!(runs.len(), 1);
            let Cow::Borrowed(rows) = &runs[0].upserts else {
                panic!("a clean run must be borrowed");
            };
            assert!(std::ptr::eq(rows.as_ptr(), page.as_ptr()));
        }
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            ..Default::default()
        };
        let empty = plan_writes_borrowed(&[], &spec);
        assert!(empty.upserts.is_empty());
        assert!(WritePlanRef::default().into_owned().upserts.is_empty());
    }

    #[test]
    fn exact_planning_keeps_keys_of_different_json_types_apart() {
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            ..Default::default()
        };
        let page = vec![
            json!({"id": 7, "v": "a"}),
            json!({"id": "7", "v": "b"}),
            json!({"id": 7, "v": "c"}),
        ];
        let exact = plan_writes_exact(&page, &spec);
        assert_eq!(
            exact.upserts,
            vec![json!({"id": 7, "v": "c"}), json!({"id": "7", "v": "b"})]
        );
        assert_eq!(
            plan_writes(&page, &spec).upserts,
            vec![json!({"id": 7, "v": "c"})]
        );
    }

    #[test]
    fn exact_planning_compares_numbers_by_value() {
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            ..Default::default()
        };
        let page = vec![
            json!({"id": 7, "v": 1}),
            json!({"id": 7.0, "v": 2}),
            json!({"id": 7.5, "v": 3}),
            json!({"id": {"a": [1.0]}, "v": 4}),
            json!({"id": {"a": [1]}, "v": 5}),
            json!({"id": 9_007_199_254_740_993_u64, "v": 6}),
            json!({"id": 9_007_199_254_740_992.0, "v": 7}),
            json!({"id": 1.8e19, "v": 8}),
            json!({"id": 1e300, "v": 9}),
        ];
        let v: Vec<Value> = plan_writes_exact(&page, &spec)
            .upserts
            .iter()
            .map(|r| r["v"].clone())
            .collect();
        assert_eq!(
            v,
            vec![
                json!(2),
                json!(3),
                json!(5),
                json!(6),
                json!(7),
                json!(8),
                json!(9)
            ]
        );
    }

    /// An object inserted in reverse-sorted key order (#817).
    fn login_then_id() -> Value {
        let mut m = serde_json::Map::new();
        m.insert("login".into(), json!("o"));
        m.insert("id".into(), json!(2));
        Value::Object(m)
    }

    #[test]
    fn object_key_values_render_with_sorted_keys() {
        assert_eq!(key_scalar_text(&login_then_id()), r#"{"id":2,"login":"o"}"#);
        let k = KeyTuple(vec![("k".into(), login_then_id())]);
        assert_eq!(key_to_doc_id(&k, "_"), r#"{"id":2,"login":"o"}"#);
    }

    fn upsert_spec(keys: &[&str]) -> WriteSpec {
        WriteSpec {
            write_mode: WriteMode::Upsert,
            key: keys.iter().map(|s| s.to_string()).collect(),
            delete_marker: None,
            rollback: None,
        }
    }

    #[test]
    fn ordered_plans_keep_page_order_across_upsert_delete_runs() {
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["name".into()],
            delete_marker: Some(DeleteMarker {
                field: "op".into(),
                values: vec!["d".into()],
            }),
            rollback: None,
        };
        let page = vec![
            json!({"name": "Bob", "op": "d"}),
            json!({"name": "bob", "v": 1}),
            json!({"name": "carl", "v": 2}),
            json!({"v": 3}),
            json!({"name": "dee", "op": "d"}),
        ];
        let plans = plan_writes_ordered(&page, &spec);
        let shape: Vec<(usize, usize)> = plans
            .iter()
            .map(|p| (p.upserts.len(), p.deletes.len()))
            .collect();
        assert_eq!(shape, vec![(0, 1), (2, 0), (0, 1)]);
        assert!(plans.iter().all(|p| p.failed.is_empty()));
        assert!(plan_writes_ordered(&[], &spec).is_empty());
    }

    #[test]
    fn upsert_extracts_key_and_keeps_row() {
        let plan = plan_writes(&[json!({"id": 1, "name": "a"})], &upsert_spec(&["id"]));
        assert_eq!(plan.upserts, vec![json!({"id": 1, "name": "a"})]);
        assert!(plan.deletes.is_empty());
        assert!(plan.failed.is_empty());
    }

    #[test]
    fn key_to_doc_id_single_key_is_plain() {
        let k = KeyTuple(vec![("id".into(), json!(7))]);
        assert_eq!(key_to_doc_id(&k, "_"), "7");
        let k = KeyTuple(vec![("name".into(), json!("alice"))]);
        assert_eq!(key_to_doc_id(&k, "_"), "alice");
    }

    #[test]
    fn key_to_doc_id_composite_is_injective() {
        // ["a_", "b"] and ["a", "_b"] must NOT collide (the F13 separator bug).
        let k1 = KeyTuple(vec![("x".into(), json!("a_")), ("y".into(), json!("b"))]);
        let k2 = KeyTuple(vec![("x".into(), json!("a")), ("y".into(), json!("_b"))]);
        let id1 = key_to_doc_id(&k1, "_");
        let id2 = key_to_doc_id(&k2, "_");
        assert_ne!(id1, id2, "distinct composite keys must map to distinct ids");
        // Mixed types also stay distinct.
        let k3 = KeyTuple(vec![("x".into(), json!(1)), ("y".into(), json!("2"))]);
        let k4 = KeyTuple(vec![("x".into(), json!("1")), ("y".into(), json!(2))]);
        assert_ne!(key_to_doc_id(&k3, "_"), key_to_doc_id(&k4, "_"));
    }

    #[test]
    fn missing_key_goes_to_failed_with_original_index() {
        let plan = plan_writes(
            &[json!({"id": 1}), json!({"name": "no-key"})],
            &upsert_spec(&["id"]),
        );
        assert_eq!(plan.upserts.len(), 1);
        assert_eq!(plan.failed.len(), 1);
        assert_eq!(plan.failed[0].0, 1, "failed row keeps its page index");
    }

    #[test]
    fn null_key_value_is_a_failure() {
        let plan = plan_writes(&[json!({"id": null})], &upsert_spec(&["id"]));
        assert!(plan.upserts.is_empty());
        assert_eq!(plan.failed.len(), 1);
    }

    #[test]
    fn ordered_plans_split_runs_and_skip_unkeyed_rows() {
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            delete_marker: Some(DeleteMarker {
                field: "op".into(),
                values: vec!["d".into()],
            }),
            ..Default::default()
        };
        let page = vec![
            json!({"id": 1, "v": "a"}),
            json!({"v": "no key"}),
            json!({"id": 1, "v": "b"}),
            json!({"id": 2, "op": "d"}),
            json!({"id": null}),
            json!({"id": 3, "op": "d"}),
            json!({"id": 2, "v": "c"}),
        ];
        let plans = plan_writes_ordered(&page, &spec);
        assert_eq!(plans.len(), 3);
        assert_eq!(plans[0].upserts, vec![json!({"id": 1, "v": "b"})]);
        assert!(plans[0].deletes.is_empty() && plans[0].failed.is_empty());
        assert_eq!(plans[1].deletes.len(), 2);
        assert!(plans[1].upserts.is_empty() && plans[1].failed.is_empty());
        assert_eq!(plans[2].upserts, vec![json!({"id": 2, "v": "c"})]);
        let failures = key_failures(&page, &spec);
        assert_eq!(
            failures.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            plan_writes(&page, &spec)
                .failed
                .iter()
                .map(|(i, _)| *i)
                .collect::<Vec<_>>()
        );
        assert_eq!(failures.len(), 2);
        assert!(plan_writes_ordered(&[], &spec).is_empty());
    }

    #[test]
    fn delete_marker_routes_to_deletes_and_strips_marker() {
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            delete_marker: Some(DeleteMarker {
                field: "__op".into(),
                values: vec!["d".into()],
            }),
            rollback: None,
        };
        let plan = plan_writes(
            &[
                json!({"id": 1, "name": "a", "__op": "u"}),
                json!({"id": 2, "__op": "d"}),
            ],
            &spec,
        );
        assert_eq!(plan.upserts, vec![json!({"id": 1, "name": "a"})]);
        assert_eq!(plan.deletes.len(), 1);
        assert_eq!(plan.deletes[0].0, vec![("id".to_string(), json!(2))]);
    }

    #[test]
    fn last_write_wins_dedup_keeps_final_upsert() {
        let plan = plan_writes(
            &[json!({"id": 1, "v": "old"}), json!({"id": 1, "v": "new"})],
            &upsert_spec(&["id"]),
        );
        assert_eq!(plan.upserts, vec![json!({"id": 1, "v": "new"})]);
    }

    #[test]
    fn mixed_json_types_of_one_key_dedup_as_one_key() {
        let plan = plan_writes(
            &[
                json!({"id": 7, "v": "a"}),
                json!({"id": 7.0, "v": "b"}),
                json!({"id": "7", "v": "c"}),
                json!({"id": 7.5, "v": "d"}),
            ],
            &upsert_spec(&["id"]),
        );
        assert_eq!(
            plan.upserts,
            vec![json!({"id": "7", "v": "c"}), json!({"id": 7.5, "v": "d"})]
        );
    }

    #[test]
    fn last_write_wins_delete_after_upsert_is_a_delete() {
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            delete_marker: Some(DeleteMarker {
                field: "__op".into(),
                values: vec!["d".into()],
            }),
            rollback: None,
        };
        let plan = plan_writes(
            &[json!({"id": 1, "__op": "u"}), json!({"id": 1, "__op": "d"})],
            &spec,
        );
        assert!(plan.upserts.is_empty());
        assert_eq!(plan.deletes.len(), 1);
    }

    #[test]
    fn delete_mode_routes_every_row_to_deletes() {
        let spec = WriteSpec {
            write_mode: WriteMode::Delete,
            key: vec!["id".into()],
            delete_marker: None,
            rollback: None,
        };
        let plan = plan_writes(&[json!({"id": 1}), json!({"id": 2})], &spec);
        assert!(plan.upserts.is_empty());
        assert_eq!(plan.deletes.len(), 2);
    }

    #[test]
    fn composite_key_tuple_is_ordered() {
        let plan = plan_writes(
            &[json!({"a": 1, "b": 2, "v": 9})],
            &upsert_spec(&["a", "b"]),
        );
        assert_eq!(plan.upserts.len(), 1);
        let plan2 = plan_writes(
            &[
                json!({"a": 1, "b": 2, "v": "x"}),
                json!({"a": 1, "b": 3, "v": "y"}),
            ],
            &upsert_spec(&["a", "b"]),
        );
        assert_eq!(plan2.upserts.len(), 2, "(1,2) and (1,3) are distinct keys");
    }

    #[test]
    fn validate_rejects_upsert_without_key() {
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec![],
            delete_marker: None,
            rollback: None,
        };
        assert!(spec.validate().is_err());
    }

    #[test]
    fn validate_allows_append_without_key() {
        assert!(WriteSpec::default().validate().is_ok());
    }

    #[test]
    fn dedups_by_key_requires_keyed_upsert_or_delete() {
        assert!(!WriteSpec::default().dedups_by_key());
        let upsert = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            delete_marker: None,
            rollback: None,
        };
        assert!(upsert.dedups_by_key());
        let delete = WriteSpec {
            write_mode: WriteMode::Delete,
            key: vec!["id".into()],
            delete_marker: None,
            rollback: None,
        };
        assert!(delete.dedups_by_key());
        // An (invalid) keyless upsert never claims keyed dedup.
        let keyless = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec![],
            delete_marker: None,
            rollback: None,
        };
        assert!(!keyless.dedups_by_key());
    }

    #[test]
    fn last_write_wins_upsert_after_delete_is_an_upsert() {
        // Inverse of the delete-after-upsert case: [delete, upsert] → upsert wins.
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            delete_marker: Some(DeleteMarker {
                field: "__op".into(),
                values: vec!["d".into()],
            }),
            rollback: None,
        };
        let plan = plan_writes(
            &[
                json!({"id": 1, "__op": "d"}),
                json!({"id": 1, "v": 9, "__op": "u"}),
            ],
            &spec,
        );
        assert!(plan.deletes.is_empty());
        assert_eq!(plan.upserts, vec![json!({"id": 1, "v": 9})]);
    }

    #[test]
    fn overwrite_mode_flags_and_needs_no_key() {
        let spec = WriteSpec {
            write_mode: WriteMode::Overwrite,
            ..Default::default()
        };
        assert!(spec.is_overwrite());
        assert!(!spec.dedups_by_key());
        // Overwrite is a whole-dataset op — no key required, so validate passes.
        assert!(spec.validate().is_ok());
        assert_eq!(WriteMode::Overwrite.as_str(), "overwrite");
        // Non-overwrite specs report false.
        assert!(!WriteSpec::default().is_overwrite());
        assert!(!upsert_spec(&["id"]).is_overwrite());
    }

    #[test]
    fn overwrite_scope_window_validates_and_renders() {
        let scope = OverwriteScope::Window {
            column: "posting_date".into(),
            from: json!("2024-06-01"),
            to: json!("2024-07-01"),
        };
        assert_eq!(scope.column(), "posting_date");
        assert!(scope.validate().is_ok());
        let whr = scope.render_where_literal("\"posting_date\"");
        assert_eq!(
            whr,
            "\"posting_date\" >= '2024-06-01' AND \"posting_date\" < '2024-07-01'"
        );

        // Empty column / null bounds are rejected.
        assert!(
            OverwriteScope::Window {
                column: " ".into(),
                from: json!(1),
                to: json!(2)
            }
            .validate()
            .is_err()
        );
        assert!(
            OverwriteScope::Window {
                column: "c".into(),
                from: json!(null),
                to: json!(2)
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn scope_window_number_bounds() {
        let scope = OverwriteScope::Window {
            column: "seq".into(),
            from: json!(100),
            to: json!(200),
        };
        assert!(scope.validate().is_ok());
        assert_eq!(
            scope.render_where_literal("`seq`"),
            "`seq` >= 100 AND `seq` < 200"
        );
    }

    #[test]
    fn sql_literal_renders_each_scalar_kind_by_the_ansi_rule() {
        // Strings: single-quoted, embedded quotes doubled — and *only* quotes,
        // since a backslash is an ordinary character under the ANSI rule.
        assert_eq!(sql_literal(&json!("plain")), "'plain'");
        assert_eq!(sql_literal(&json!("O'Brien")), "'O''Brien'");
        assert_eq!(sql_literal(&json!("a\\b")), "'a\\b'");
        // Every quote is doubled, not just the first: 5 interior quotes → 10.
        assert_eq!(sql_literal(&json!("'' ' ''")), "''''' '' '''''");
        // An empty string stays a valid (empty) literal, not bare quotes-less text.
        assert_eq!(sql_literal(&json!("")), "''");
        // Numbers and booleans pass through in canonical form.
        assert_eq!(sql_literal(&json!(42)), "42");
        assert_eq!(sql_literal(&json!(-1.5)), "-1.5");
        assert_eq!(sql_literal(&json!(true)), "true");
        assert_eq!(sql_literal(&json!(false)), "false");
        // Null and non-scalars degrade to NULL rather than injecting structure.
        assert_eq!(sql_literal(&Value::Null), "NULL");
        assert_eq!(sql_literal(&json!({"a": 1})), "NULL");
        assert_eq!(sql_literal(&json!([1, 2])), "NULL");
    }

    #[test]
    fn sql_literal_neutralises_a_quote_breakout_attempt() {
        // The whole point of the escaper: a crafted value must stay one literal.
        let out = sql_literal(&json!("x' OR 1=1 --"));
        assert_eq!(out, "'x'' OR 1=1 --'");
        // Exactly one opening and one closing quote delimit the literal: every
        // interior quote is part of a doubled pair.
        let interior = &out[1..out.len() - 1];
        assert!(
            interior.matches('\'').count().is_multiple_of(2),
            "unpaired quote inside literal: {out}"
        );
    }

    #[test]
    fn scope_literal_escapes_quotes() {
        // A crafted bound cannot break out of the string literal.
        let scope = OverwriteScope::Window {
            column: "c".into(),
            from: json!("x' OR '1'='1"),
            to: json!("z"),
        };
        let whr = scope.render_where_literal("\"c\"");
        assert!(whr.contains("'x'' OR ''1''=''1'"), "{whr}");
    }

    #[test]
    fn render_where_with_uses_the_dialect_renderer() {
        let scope = OverwriteScope::Window {
            column: "c".into(),
            from: json!("a"),
            to: json!(5),
        };
        let whr = scope.render_where_with("`c`", |v| format!("<{v}>"));
        assert_eq!(whr, "`c` >= <\"a\"> AND `c` < <5>");
    }

    #[test]
    fn overwrite_deserializes_from_wire() {
        let spec: WriteSpec = serde_json::from_value(json!({"write_mode": "overwrite"})).unwrap();
        assert_eq!(spec.write_mode, WriteMode::Overwrite);
        assert!(spec.is_overwrite());
    }

    #[test]
    fn empty_page_produces_empty_plan() {
        let plan = plan_writes(&[], &upsert_spec(&["id"]));
        assert!(plan.upserts.is_empty());
        assert!(plan.deletes.is_empty());
        assert!(plan.failed.is_empty());
    }

    #[test]
    fn delete_mode_dedups_repeated_key() {
        // Same key deleted twice in one page collapses to a single delete.
        let spec = WriteSpec {
            write_mode: WriteMode::Delete,
            key: vec!["id".into()],
            delete_marker: None,
            rollback: None,
        };
        let plan = plan_writes(&[json!({"id": 1}), json!({"id": 1})], &spec);
        assert_eq!(plan.deletes.len(), 1);
    }

    fn key_of(v: Value) -> KeyTuple {
        KeyTuple(vec![("id".into(), v)])
    }

    fn weakly_equal(a: Value, b: Value) -> bool {
        let (a, b) = (weak_key_identity(&key_of(a)), weak_key_identity(&key_of(b)));
        a.iter().any(|x| b.contains(x))
    }

    #[test]
    fn weak_identity_folds_what_a_database_may_treat_as_equal() {
        assert!(weakly_equal(json!("01"), json!(1)));
        assert!(weakly_equal(json!(1.0), json!(1)));
        assert!(weakly_equal(json!("1.0"), json!(1)));
        assert!(weakly_equal(json!(true), json!(1)));
        assert!(weakly_equal(json!("ABC"), json!("abc ")));
        // non-ASCII text is compared as written unless the dialect folds it
        assert!(!weakly_equal(json!("é"), json!("É")));
        // typed columns compare by meaning, not text
        assert!(weakly_equal(json!(true), json!("true")));
        assert!(weakly_equal(json!(false), json!("F")));
        assert!(weakly_equal(
            json!("2020-01-01"),
            json!("2020-01-01 00:00:00")
        ));
        assert!(weakly_equal(
            json!("2020-01-01T10:00:00Z"),
            json!("2020-01-01 10:00:00.000")
        ));
        assert!(!weakly_equal(
            json!("2020-01-01T10:00:00"),
            json!("2020-01-01T10:00:01")
        ));
        assert!(weakly_equal(
            json!("{6F9619FF-8B86-D011-B42D-00C04FC964FF}"),
            json!("6f9619ff8b86d011b42d00c04fc964ff")
        ));
        // integers a DOUBLE column cannot tell apart
        assert!(weakly_equal(
            json!(9_007_199_254_740_993_i64),
            json!(9_007_199_254_740_992_i64)
        ));
        assert!(!weakly_equal(json!("a"), json!("b")));
        assert!(!weakly_equal(json!(1), json!(2)));
        assert!(!weakly_equal(json!("-0"), json!("-1")));
    }

    #[test]
    fn ordered_planning_cuts_a_run_on_weak_but_not_typed_equality() {
        let spec = upsert_spec(&["id"]);
        let page = vec![
            json!({"id": 1, "v": 1}),
            json!({"id": 1.0, "v": 2}),
            json!({"id": "1", "v": 3}),
            json!({"id": 2, "v": 4}),
        ];
        let plans = plan_writes_typed_ordered(&page, &spec);
        let seen: Vec<Vec<i64>> = plans
            .iter()
            .map(|p| p.upserts.iter().map(|r| r["v"].as_i64().unwrap()).collect())
            .collect();
        assert_eq!(seen, vec![vec![1], vec![2], vec![3, 4]]);
    }

    #[test]
    fn ordered_planning_still_dedups_typed_equal_repeats_and_keeps_deletes_in_order() {
        let spec = WriteSpec {
            write_mode: WriteMode::Upsert,
            key: vec!["id".into()],
            delete_marker: Some(DeleteMarker {
                field: "op".into(),
                values: vec!["d".into()],
            }),
            ..WriteSpec::default()
        };
        let page = vec![
            json!({"id": 7, "v": 1}),
            json!({"id": 7, "v": 2}),
            json!({"id": "01", "op": "d"}),
            json!({"id": 1, "v": 9}),
        ];
        let plans = plan_writes_typed_ordered(&page, &spec);
        assert_eq!(plans.len(), 3);
        assert_eq!(plans[0].upserts.len(), 1);
        assert_eq!(plans[0].upserts[0]["v"], 2);
        assert_eq!(plans[1].deletes.len(), 1);
        assert_eq!(plans[2].upserts[0]["v"], 9);
    }

    #[test]
    fn many_distinct_non_ascii_keys_stay_in_one_run_and_exact_dialects_never_split() {
        let spec = upsert_spec(&["id"]);
        let page: Vec<Value> = (0..1000)
            .map(|i| json!({"id": format!("é{i}"), "v": i}))
            .collect();
        assert_eq!(plan_writes_typed_ordered(&page, &spec).len(), 1);
        assert!(!page_has_colliding_keys(&page, &spec));
        // case variants collide under the ASCII fold but not under binary equality
        let ci = vec![json!({"id": "abc"}), json!({"id": "ABC"})];
        assert_eq!(plan_writes_typed_ordered(&ci, &spec).len(), 2);
        assert_eq!(
            plan_writes_typed_ordered_with(&ci, &spec, text_fold_exact).len(),
            1
        );
        // a fold coarser than ASCII (accents) splits exactly the colliding pair
        fn strip_e(s: &str) -> String {
            s.replace('é', "e")
        }
        let accent = vec![
            json!({"id": "José"}),
            json!({"id": "Jose"}),
            json!({"id": "Zoë"}),
        ];
        assert_eq!(
            plan_writes_typed_ordered_with(&accent, &spec, strip_e).len(),
            2
        );
    }

    #[test]
    fn case_variants_of_a_key_never_share_a_run() {
        let spec = upsert_spec(&["id"]);
        let page = vec![
            json!({"id": "abc", "v": 1}),
            json!({"id": "ABC", "v": 2, "extra": 1}),
            json!({"id": "Abc", "v": 3}),
        ];
        assert_eq!(plan_writes_typed_ordered(&page, &spec).len(), 3);
    }

    #[test]
    fn plan_writes_runs_splits_case_variants() {
        let spec = upsert_spec(&["id"]);
        let page = vec![
            json!({"id": "abc", "v": 1}),
            json!({"id": "ABC", "v": 2, "extra": 1}),
        ];
        assert_eq!(plan_writes_runs(&page, &spec).len(), 2);
    }

    #[test]
    fn temporal_text_rejects_malformed_times() {
        assert_eq!(
            temporal_text("2020-01-01 10:00:00"),
            Some("2020-01-01 10:00:00".into())
        );
        assert_eq!(
            temporal_text("2020-01-01 10:00"),
            Some("2020-01-01 10:00:00".into())
        );
        assert_eq!(temporal_text("2020-01-01 1a:00"), None);
        assert_eq!(temporal_text("2020-01-01 10:00:0"), None);
        assert_eq!(temporal_text("2020-01-01 10:00:00x"), None);
        assert_eq!(temporal_text("2020-01-01 10:00:00.1x"), None);
        assert_eq!(
            temporal_text("2020-01-01 10:00:00.50"),
            Some("2020-01-01 10:00:00.5".into())
        );
    }

    #[test]
    fn decimal_text_handles_signs_and_exponents() {
        assert_eq!(decimal_text("+01.50"), Some("1.5".into()));
        assert_eq!(decimal_text("-0.0"), Some("0".into()));
        assert_eq!(decimal_text("-2"), Some("-2".into()));
        assert_eq!(decimal_text("1E3"), Some("1e3e".into()));
        assert_eq!(decimal_text("1e"), None);
        assert_eq!(decimal_text("1e+"), None);
        assert_eq!(decimal_text("1ex"), None);
        assert_eq!(decimal_text("."), None);
        assert_eq!(decimal_text("1a"), None);
        assert_eq!(decimal_text(""), None);
    }
}
