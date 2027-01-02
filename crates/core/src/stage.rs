//! Pipeline-level transform stages. A [`TransformStage`] wraps one of six
//! shapes:
//!
//! - [`TransformStage::Map`] holds an unchanged 1→1 [`RecordTransform`].
//! - [`TransformStage::Filter`] is a predicate-based 1→0|1 stage.
//! - [`TransformStage::Explode`] expands an array field into 1→0..N output
//!   records.
//! - [`TransformStage::CdcUnwrap`] normalizes a CDC change-event envelope
//!   (`{op, before, after, …}`) into a flat row plus a marker field; DDL and
//!   truncate events are dropped (1→0|1).
//! - [`TransformStage::Custom`] is an `Fn(Value) -> Vec<Value>` closure
//!   escape hatch for library callers.
//! - [`TransformStage::PageFn`] is a `Fn(Vec<Value>) -> Result<Vec<Value>,
//!   FaucetError>` whole-batch closure for transforms that need the full page
//!   at once (SQL, sort, dedup, top-N). Not addressable from YAML.
//!
//! [`apply_stages_to_page`] is the page-granular runner: per-record stages
//! (`Map`/`Filter`/`Explode`/`Custom`) flat-map over each record in order,
//! while `PageFn` stages receive and return the whole page slice. Declared
//! order is preserved, so `filter → sql → select` works as expected.
//! The observability wrapper [`crate::observability::instrumented_apply_stages`]
//! wraps `apply_stages_to_page` and aggregates per-page metrics.

use crate::error::FaucetError;
use crate::transform::{CompiledTransform, RecordTransform, compile as compile_record};
use serde_json::Value;
use std::sync::Arc;

/// Type alias for the page-level transform closure stored in
/// [`TransformStage::PageFn`] and [`CompiledStage::PageFn`].
pub type PageFnBox = Arc<dyn Fn(Vec<Value>) -> Result<Vec<Value>, FaucetError> + Send + Sync>;

/// Type alias for the columnar (Arrow) form of a page transform: a
/// `RecordBatch → RecordBatch` closure carried alongside a stage via
/// [`TransformingSource::new_with_batches`](crate::TransformingSource::new_with_batches)
/// so the stage can run on the opt-in columnar fast path (#375). Only present
/// with the `arrow` feature.
#[cfg(feature = "arrow")]
pub type PageFnBatchBox = Arc<
    dyn Fn(arrow::array::RecordBatch) -> Result<arrow::array::RecordBatch, FaucetError>
        + Send
        + Sync,
>;

/// One stage in a transform pipeline.
pub enum TransformStage {
    /// Existing 1→1 record transform. Wraps unchanged.
    Map(RecordTransform),
    /// Predicate-based 1→0|1 stage. Keeps the record iff the predicate
    /// evaluates true.
    #[cfg(feature = "transform-filter")]
    Filter(FilterSpec),
    /// Array-expansion 1→0..N stage. Fans the record out once per element
    /// of the targeted array; object elements are merged into the parent
    /// container with a prefix, scalars/arrays replace the leaf in place.
    #[cfg(feature = "transform-explode")]
    Explode(ExplodeSpec),
    /// CDC envelope → flat row + marker. 1→0|1.
    /// Normalizes `{op, before, after, …}` into a flat row stamped with
    /// `__op: "u"` (upsert) or `__op: "d"` (delete). DDL/truncate events
    /// are dropped entirely.
    #[cfg(feature = "transform-cdc-unwrap")]
    CdcUnwrap(CdcUnwrapSpec),
    /// Arbitrary 0..N closure for library callers (not addressable from YAML).
    Custom(Arc<dyn Fn(Value) -> Vec<Value> + Send + Sync>),
    /// Page-level closure: sees the whole page, returns a new page; fallible.
    /// The escape hatch for transforms that need the full batch at once (SQL,
    /// sort, dedup, top-N). Dependency-free; built by connectors/CLI, not
    /// addressable as a per-record stage.
    PageFn(PageFnBox),
}

impl std::fmt::Debug for TransformStage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Map(t) => f.debug_tuple("Map").field(t).finish(),
            #[cfg(feature = "transform-filter")]
            Self::Filter(s) => f.debug_tuple("Filter").field(s).finish(),
            #[cfg(feature = "transform-explode")]
            Self::Explode(s) => f.debug_tuple("Explode").field(s).finish(),
            #[cfg(feature = "transform-cdc-unwrap")]
            Self::CdcUnwrap(s) => f.debug_tuple("CdcUnwrap").field(s).finish(),
            Self::Custom(_) => write!(f, "Custom(<fn>)"),
            Self::PageFn(_) => write!(f, "PageFn(<fn>)"),
        }
    }
}

impl Clone for TransformStage {
    fn clone(&self) -> Self {
        match self {
            Self::Map(t) => Self::Map(t.clone()),
            #[cfg(feature = "transform-filter")]
            Self::Filter(s) => Self::Filter(s.clone()),
            #[cfg(feature = "transform-explode")]
            Self::Explode(s) => Self::Explode(s.clone()),
            #[cfg(feature = "transform-cdc-unwrap")]
            Self::CdcUnwrap(s) => Self::CdcUnwrap(s.clone()),
            Self::Custom(f) => Self::Custom(Arc::clone(f)),
            Self::PageFn(f) => Self::PageFn(Arc::clone(f)),
        }
    }
}

/// Pre-compiled stage. Per-record work is just lookup + comparison + flat-map.
pub enum CompiledStage {
    Map(CompiledTransform),
    #[cfg(feature = "transform-filter")]
    Filter(CompiledFilter),
    #[cfg(feature = "transform-explode")]
    Explode(CompiledExplode),
    #[cfg(feature = "transform-cdc-unwrap")]
    CdcUnwrap(CompiledCdcUnwrap),
    Custom(Arc<dyn Fn(Value) -> Vec<Value> + Send + Sync>),
    PageFn(PageFnBox),
}

impl std::fmt::Debug for CompiledStage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Map(_) => write!(f, "Map(<compiled>)"),
            #[cfg(feature = "transform-filter")]
            Self::Filter(cf) => f.debug_tuple("Filter").field(cf).finish(),
            #[cfg(feature = "transform-explode")]
            Self::Explode(e) => f.debug_tuple("Explode").field(e).finish(),
            #[cfg(feature = "transform-cdc-unwrap")]
            Self::CdcUnwrap(c) => f.debug_tuple("CdcUnwrap").field(c).finish(),
            Self::Custom(_) => write!(f, "Custom(<fn>)"),
            Self::PageFn(_) => write!(f, "PageFn(<fn>)"),
        }
    }
}

impl Clone for CompiledStage {
    fn clone(&self) -> Self {
        match self {
            Self::Map(t) => Self::Map(t.clone()),
            #[cfg(feature = "transform-filter")]
            Self::Filter(f) => Self::Filter(CompiledFilter {
                path: f.path.clone(),
                op: f.op,
                value: f.value.clone(),
            }),
            #[cfg(feature = "transform-explode")]
            Self::Explode(e) => Self::Explode(CompiledExplode {
                path: e.path.clone(),
                prefix: e.prefix.clone(),
                separator: e.separator.clone(),
                on_missing: e.on_missing,
            }),
            #[cfg(feature = "transform-cdc-unwrap")]
            Self::CdcUnwrap(c) => Self::CdcUnwrap(c.clone()),
            Self::Custom(f) => Self::Custom(Arc::clone(f)),
            Self::PageFn(f) => Self::PageFn(Arc::clone(f)),
        }
    }
}

// ── JSONPath subset: bare key | $.dot.path | $['bracketed key'] ─────────────

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathSegment {
    /// `.key` or `['key']` — addresses a JSON object field by name.
    Key(String),
}

/// Pre-parsed JSONPath. Bad syntax surfaces at `compile_stage` time, not per
/// record. The implementation is a hand-rolled parser for the v1 subset
/// (bare key, dot path, bracketed string key) — sufficient because we need
/// to walk parent-container chains for explode mutation, which the
/// `jsonpath_rust::query()` API doesn't expose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledPath {
    /// Normalised string form (always `$`-rooted) for error messages.
    pub normalised: String,
    /// Parsed segments. Empty = the record itself.
    segments: Vec<PathSegment>,
}

impl CompiledPath {
    /// Parse a v1-subset path. Rejects wildcards (`[*]`), recursive descent
    /// (`..`), and filter expressions (`[?(...)]`) at compile time.
    pub fn compile(raw: &str) -> Result<Self, FaucetError> {
        let normalised = if raw.starts_with('$') {
            raw.to_owned()
        } else {
            format!("$.{raw}")
        };
        // Helper: the canonical "v1 doesn't support this syntax" error.
        // Wildcards (`[*]`), recursive descent (`..`), and filters (`[?...]`)
        // are rejected at the *syntax* level — but those substrings can
        // legitimately appear *inside* a quoted bracket key (e.g.
        // `$['a..b']`, `$['x[*]y']`), which is the documented escape hatch
        // for unusual keys. So we only reject them when they appear as
        // structural syntax during tokenisation, not as content.
        let v1_syntax_err = || {
            FaucetError::Transform(format!(
                "invalid path '{raw}': only single-node paths are supported \
                 ('[*]', '..', '[?]' not allowed in this layer)"
            ))
        };
        let mut segments: Vec<PathSegment> = Vec::new();
        // Strip the leading `$`. The remainder is a series of `.<ident>` or
        // `['key']` chunks.
        let mut rest = &normalised[1..];
        while !rest.is_empty() {
            if let Some(after_dot) = rest.strip_prefix('.') {
                // Recursive descent `..` shows up here as an empty identifier
                // (the next char is another `.`). Reject with the v1 message.
                if after_dot.starts_with('.') {
                    return Err(v1_syntax_err());
                }
                // Read an identifier up to the next `.` or `[`.
                let end = after_dot.find(['.', '[']).unwrap_or(after_dot.len());
                let key = &after_dot[..end];
                if key.is_empty() {
                    return Err(FaucetError::Transform(format!(
                        "invalid path '{raw}': empty segment after '.'"
                    )));
                }
                segments.push(PathSegment::Key(key.to_owned()));
                rest = &after_dot[end..];
            } else if let Some(after_open) = rest.strip_prefix('[') {
                // Expect ['key'] or ["key"]. A wildcard (`[*]`) or filter
                // (`[?...]`) shows up here as an unquoted next-char — catch
                // those with the v1 message before the generic "needs a
                // quoted key" error.
                let next = after_open.chars().next().ok_or_else(|| {
                    FaucetError::Transform(format!("invalid path '{raw}': unterminated bracket"))
                })?;
                if next == '*' || next == '?' {
                    return Err(v1_syntax_err());
                }
                if next != '\'' && next != '"' {
                    return Err(FaucetError::Transform(format!(
                        "invalid path '{raw}': bracket form requires a quoted key"
                    )));
                }
                let quote = next;
                let after_quote = &after_open[quote.len_utf8()..];
                let close = after_quote.find(quote).ok_or_else(|| {
                    FaucetError::Transform(format!("invalid path '{raw}': unterminated quoted key"))
                })?;
                let key = &after_quote[..close];
                let after_close_quote = &after_quote[close + quote.len_utf8()..];
                let after_close_bracket = after_close_quote.strip_prefix(']').ok_or_else(|| {
                    FaucetError::Transform(format!(
                        "invalid path '{raw}': expected ']' after quoted key"
                    ))
                })?;
                segments.push(PathSegment::Key(key.to_owned()));
                rest = after_close_bracket;
            } else {
                return Err(FaucetError::Transform(format!(
                    "invalid path '{raw}': unexpected character at '{rest}'"
                )));
            }
        }
        if segments.is_empty() {
            return Err(FaucetError::Transform(format!(
                "invalid path '{raw}': empty (must address a key)"
            )));
        }
        Ok(Self {
            normalised,
            segments,
        })
    }

    /// All segments of the path.
    pub fn segments(&self) -> &[PathSegment] {
        &self.segments
    }

    /// Last segment's key (used for explode's default prefix).
    pub fn last_segment(&self) -> &str {
        match self.segments.last() {
            Some(PathSegment::Key(k)) => k,
            None => "",
        }
    }

    /// Return `(parent_segments, leaf_key)` for mutation. Top-level paths
    /// return `(&[], leaf)` — the parent is the record itself.
    pub fn parent_and_leaf(&self) -> (&[PathSegment], &str) {
        let n = self.segments.len();
        let parent = &self.segments[..n - 1];
        let leaf = match &self.segments[n - 1] {
            PathSegment::Key(k) => k.as_str(),
        };
        (parent, leaf)
    }

    /// Resolve the path against a value. Returns `Ok(None)` for missing
    /// (key absent or walking through a non-object); `Ok(Some(&v))` if found.
    pub fn resolve<'a>(&self, value: &'a Value) -> Result<Option<&'a Value>, FaucetError> {
        Self::resolve_segments(value, &self.segments)
    }

    /// Resolve an explicit slice of segments — used to walk the parent
    /// container chain returned by `parent_and_leaf`.
    pub fn resolve_segments<'a>(
        value: &'a Value,
        segments: &[PathSegment],
    ) -> Result<Option<&'a Value>, FaucetError> {
        let mut cur = value;
        for seg in segments {
            let PathSegment::Key(k) = seg;
            match cur {
                Value::Object(map) => match map.get(k) {
                    Some(v) => cur = v,
                    None => return Ok(None),
                },
                _ => return Ok(None),
            }
        }
        Ok(Some(cur))
    }

    /// Resolve a path that must end at an `Object` container, returning a
    /// mutable reference. Used by explode to mutate the parent container.
    /// Returns `Ok(None)` if any intermediate is missing or non-object.
    pub fn resolve_segments_mut<'a>(
        value: &'a mut Value,
        segments: &[PathSegment],
    ) -> Result<Option<&'a mut serde_json::Map<String, Value>>, FaucetError> {
        let mut cur = value;
        for seg in segments {
            let PathSegment::Key(k) = seg;
            match cur {
                Value::Object(map) => match map.get_mut(k) {
                    Some(v) => cur = v,
                    None => return Ok(None),
                },
                _ => return Ok(None),
            }
        }
        match cur {
            Value::Object(map) => Ok(Some(map)),
            _ => Ok(None),
        }
    }
}

// ── Filter spec ──

/// Predicate spec for [`TransformStage::Filter`]. Compiled into a
/// [`CompiledFilter`] at pipeline-build time; per-record work is a single
/// path resolve + comparison.
#[cfg(feature = "transform-filter")]
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct FilterSpec {
    /// JSONPath subset (bare key, dot path, bracketed string key).
    pub path: String,
    /// Comparison operator.
    pub op: FilterOp,
    /// Required for `eq`, `ne`, `in`, `not_in`. Forbidden for `exists`.
    /// For `in` / `not_in`, must be a JSON array.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
}

/// Comparison operator for [`FilterSpec`].
#[cfg(feature = "transform-filter")]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum FilterOp {
    /// `path == value` (JSON equality; missing path → false).
    Eq,
    /// `path != value` (JSON inequality; missing path → true).
    Ne,
    /// `path` is present and non-null.
    Exists,
    /// `path`'s value is a member of `value` (must be an array).
    /// Missing path → false.
    In,
    /// `path`'s value is NOT a member of `value` (must be an array).
    /// Missing path → true.
    NotIn,
}

#[cfg(feature = "transform-filter")]
impl std::fmt::Display for FilterOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            FilterOp::Eq => "eq",
            FilterOp::Ne => "ne",
            FilterOp::Exists => "exists",
            FilterOp::In => "in",
            FilterOp::NotIn => "not_in",
        })
    }
}

/// Pre-compiled filter: path parsed once, value cloned once.
///
/// `pub` (rather than the spec's `pub(crate)`) so it can sit inside the
/// `pub` [`CompiledStage::Filter`] variant without tripping the
/// `private_interfaces` lint — same shape as the already-`pub`
/// [`CompiledTransform`] sibling that backs [`CompiledStage::Map`].
#[cfg(feature = "transform-filter")]
#[derive(Debug)]
pub struct CompiledFilter {
    pub path: CompiledPath,
    pub op: FilterOp,
    pub value: Option<Value>,
}

#[cfg(feature = "transform-filter")]
impl CompiledFilter {
    fn compile(spec: &FilterSpec) -> Result<Self, FaucetError> {
        // Validate op/value combo at compile time so bad configs fail fast.
        match spec.op {
            FilterOp::Exists => {
                if spec.value.is_some() {
                    return Err(FaucetError::Transform(
                        "filter: op 'exists' must not have a `value`".to_owned(),
                    ));
                }
            }
            FilterOp::Eq | FilterOp::Ne => {
                if spec.value.is_none() {
                    return Err(FaucetError::Transform(format!(
                        "filter: op '{}' requires a `value`",
                        spec.op
                    )));
                }
            }
            FilterOp::In | FilterOp::NotIn => {
                if !matches!(spec.value, Some(Value::Array(_))) {
                    return Err(FaucetError::Transform(format!(
                        "filter: op '{}' requires an array `value`",
                        spec.op
                    )));
                }
            }
        }
        let path = CompiledPath::compile(&spec.path).map_err(|e| match e {
            FaucetError::Transform(msg) => FaucetError::Transform(format!("filter: {msg}")),
            other => other,
        })?;
        Ok(Self {
            path,
            op: spec.op,
            value: spec.value.clone(),
        })
    }

    fn evaluate(&self, rec: &Value) -> Result<bool, FaucetError> {
        let resolved = self.path.resolve(rec)?;
        Ok(match self.op {
            FilterOp::Eq => resolved
                .map(|v| json_eq(v, self.value.as_ref().unwrap()))
                .unwrap_or(false),
            FilterOp::Ne => resolved
                .map(|v| !json_eq(v, self.value.as_ref().unwrap()))
                .unwrap_or(true), // missing → keep
            FilterOp::Exists => matches!(resolved, Some(v) if !v.is_null()),
            FilterOp::In => match resolved {
                Some(v) => {
                    let arr = self
                        .value
                        .as_ref()
                        .unwrap()
                        .as_array()
                        .expect("compile validated");
                    arr.iter().any(|x| json_eq(v, x))
                }
                None => false,
            },
            FilterOp::NotIn => match resolved {
                Some(v) => {
                    let arr = self
                        .value
                        .as_ref()
                        .unwrap()
                        .as_array()
                        .expect("compile validated");
                    !arr.iter().any(|x| json_eq(v, x))
                }
                None => true, // missing → keep
            },
        })
    }
}

/// JSON equality with one number type: `1` equals `1.0`, however a source
/// rendered it. Strings and numbers stay distinct (`"1"` is not `1`).
#[cfg(feature = "transform-filter")]
fn json_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => number_eq(x, y),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| json_eq(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, p)| y.get(k).is_some_and(|q| json_eq(p, q)))
        }
        _ => a == b,
    }
}

#[cfg(feature = "transform-filter")]
fn number_eq(x: &serde_json::Number, y: &serde_json::Number) -> bool {
    let int = |n: &serde_json::Number| {
        n.as_i64()
            .map(i128::from)
            .or_else(|| n.as_u64().map(i128::from))
    };
    match (int(x), int(y)) {
        (Some(a), Some(b)) => a == b,
        (Some(i), None) => float_is_int(y.as_f64(), i),
        (None, Some(i)) => float_is_int(x.as_f64(), i),
        (None, None) => x.as_f64() == y.as_f64(),
    }
}

/// Whether the float `f` is exactly the integer `i` (no rounding either way).
#[cfg(feature = "transform-filter")]
fn float_is_int(f: Option<f64>, i: i128) -> bool {
    f.is_some_and(|f| {
        f.fract() == 0.0 && f.abs() < 2f64.powi(100) && f as i128 == i && i as f64 == f
    })
}

// ── Explode spec ──

/// Spec for [`TransformStage::Explode`]. Fans one record out into N records
/// based on the array at `path`. Compiled into a [`CompiledExplode`] at
/// pipeline-build time; per-record work is one path resolve + N clones +
/// N merges.
#[cfg(feature = "transform-explode")]
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct ExplodeSpec {
    /// JSONPath subset (bare key, dot path, bracketed string key).
    pub path: String,
    /// Prefix prepended to each element field when the element is an object.
    /// Defaults (when `None`) to the last segment of `path`. Empty string =
    /// no prefix (pure LATERAL FLATTEN).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// Separator between prefix and each element field. Default `"_"`.
    #[serde(default = "default_explode_separator")]
    pub separator: String,
    /// What to do when `path` doesn't yield a non-empty array.
    #[serde(default)]
    pub on_missing: OnMissing,
}

/// Behaviour when an [`ExplodeSpec`]'s `path` doesn't yield a non-empty
/// array. The default is `Passthrough` because silently dropping records
/// is the worst failure mode for ETL pipelines — surfacing the record
/// unchanged lets downstream stages decide.
#[cfg(feature = "transform-explode")]
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum OnMissing {
    /// Emit the original record unchanged.
    #[default]
    Passthrough,
    /// Emit zero records.
    Drop,
    /// Return [`FaucetError::Transform`].
    Error,
}

#[cfg(feature = "transform-explode")]
fn default_explode_separator() -> String {
    "_".to_owned()
}

/// Pre-compiled explode: path parsed once, prefix resolved once.
///
/// `pub` (rather than the spec's `pub(crate)`) so it can sit inside the
/// `pub` [`CompiledStage::Explode`] variant without tripping the
/// `private_interfaces` lint — same shape as the already-`pub`
/// [`CompiledFilter`] sibling that backs [`CompiledStage::Filter`].
#[cfg(feature = "transform-explode")]
#[derive(Debug)]
pub struct CompiledExplode {
    pub path: CompiledPath,
    pub prefix: String,
    pub separator: String,
    pub on_missing: OnMissing,
}

#[cfg(feature = "transform-explode")]
impl CompiledExplode {
    fn compile(spec: &ExplodeSpec) -> Result<Self, FaucetError> {
        let path = CompiledPath::compile(&spec.path).map_err(|e| match e {
            FaucetError::Transform(msg) => FaucetError::Transform(format!("explode: {msg}")),
            other => other,
        })?;
        let prefix = match &spec.prefix {
            Some(p) => p.clone(),
            None => path.last_segment().to_owned(),
        };
        Ok(Self {
            path,
            prefix,
            separator: spec.separator.clone(),
            on_missing: spec.on_missing,
        })
    }

    #[cfg(test)]
    fn apply(&self, rec: Value) -> Result<Vec<Value>, FaucetError> {
        self.apply_with_limit(rec, 0, crate::MAX_BATCH_SIZE)
    }

    #[cfg(test)]
    fn apply_with_limit(
        &self,
        rec: Value,
        produced: usize,
        limit: usize,
    ) -> Result<Vec<Value>, FaucetError> {
        self.apply_with_budget(rec, produced, limit, &mut 0, u64::MAX)
    }

    /// [`apply_with_limit`](Self::apply_with_limit) that also counts the
    /// estimated JSON bytes of each row as it is made, into `bytes`, and stops
    /// at the first row that takes the page past `max_bytes`: the bound holds
    /// while one record explodes, not after.
    fn apply_with_budget(
        &self,
        rec: Value,
        produced: usize,
        limit: usize,
        bytes: &mut u64,
        max_bytes: u64,
    ) -> Result<Vec<Value>, FaucetError> {
        let elements_count = match self.path.resolve(&rec)? {
            Some(Value::Array(elements)) if !elements.is_empty() => Some(elements.len()),
            _ => None,
        };
        let additional = elements_count.unwrap_or(usize::from(matches!(
            self.on_missing,
            OnMissing::Passthrough
        )));
        crate::batching::check_output_limit("explode output rows", produced, additional, limit)?;
        if elements_count.is_none() {
            return self.handle_missing(rec);
        }
        let (parent_segments, leaf) = self.path.parent_and_leaf();
        let parent_segments = parent_segments.to_vec();
        let leaf = leaf.to_owned();
        // Move the array out first so each per-element clone copies the record
        // without it: cloning the full record per element is O(N²) (CORE-30).
        let mut rec = rec;
        let elements = match CompiledPath::resolve_segments_mut(&mut rec, &parent_segments)?
            .and_then(|m| m.get_mut(&leaf))
        {
            Some(Value::Array(a)) => std::mem::take(a),
            _ => unreachable!("resolved as a non-empty array above"),
        };
        let mut out: Vec<Value> = Vec::with_capacity(elements.len());
        for element in elements {
            let mut child = rec.clone();
            self.merge_one(&mut child, &parent_segments, &leaf, element)?;
            *bytes = bytes.saturating_add(crate::usage::estimate_json_bytes(&child));
            if *bytes > max_bytes {
                return Err(FaucetError::BudgetExceeded {
                    budget: "explode output bytes".into(),
                    limit: max_bytes,
                    actual: *bytes,
                });
            }
            out.push(child);
        }
        Ok(out)
    }

    fn handle_missing(&self, rec: Value) -> Result<Vec<Value>, FaucetError> {
        match self.on_missing {
            OnMissing::Passthrough => Ok(vec![rec]),
            OnMissing::Drop => Ok(vec![]),
            OnMissing::Error => Err(FaucetError::Transform(format!(
                "explode: path '{}' did not yield a non-empty array",
                self.path.normalised
            ))),
        }
    }

    fn merge_one(
        &self,
        record: &mut Value,
        parent_segments: &[PathSegment],
        leaf: &str,
        element: Value,
    ) -> Result<(), FaucetError> {
        let Some(parent_map) = CompiledPath::resolve_segments_mut(record, parent_segments)? else {
            return Err(FaucetError::Transform(format!(
                "explode: parent container at '{}' unexpectedly missing during merge",
                self.path.normalised
            )));
        };
        match element {
            Value::Object(elem_map) => {
                parent_map.remove(leaf);
                for (k, v) in elem_map {
                    let new_key = if self.prefix.is_empty() {
                        k
                    } else {
                        format!("{}{}{}", self.prefix, self.separator, k)
                    };
                    if parent_map.contains_key(&new_key) {
                        return Err(FaucetError::Transform(format!(
                            "explode produced duplicate key '{new_key}'"
                        )));
                    }
                    parent_map.insert(new_key, v);
                }
            }
            other => {
                // Scalar / null / array — replace in place.
                parent_map.insert(leaf.to_owned(), other);
            }
        }
        Ok(())
    }
}

// ── CDC unwrap spec ──

/// Default field `cdc_unwrap` stamps the normalized op marker onto.
///
/// Reserved, and the value a `WriteSpec::delete_marker` must be pointed at for
/// a CDC → upsert mirror to delete rather than insert — so it is defined here
/// once and consumed by every surface that needs to agree on it (the serde
/// default below, the CLI decoder, the conformance battery). Not feature-gated:
/// consumers that never compile the transform still need the name (#654 M17).
pub const CDC_DEFAULT_MARKER_FIELD: &str = "__op";

/// Reserved key a CDC source stamps on a row image to list the columns the WAL
/// did **not** carry (Postgres TOAST columns whose value was unchanged).
///
/// It is envelope metadata, not data, so [`TransformStage::CdcUnwrap`] strips
/// it rather than letting it reach a sink as a real column (#670 L27). The
/// canonical producer is `faucet-source-postgres-cdc`; the name is duplicated
/// here (rather than depended on) because `faucet-core` must not depend on a
/// connector — the two are pinned equal by a test in that crate.
pub const CDC_UNCHANGED_TOAST_FIELD: &str = "__unchanged_toast__";

/// Spec for [`TransformStage::CdcUnwrap`]. Normalizes a CDC change-event
/// envelope (`{op, before, after, …}`) into a flat row plus a marker field,
/// so a downstream upsert sink never needs to understand CDC. A 1→0|1 stage:
/// DDL/truncate events are dropped, and an event with no usable row image
/// fails the run unless `on_missing_image: drop`.
#[cfg(feature = "transform-cdc-unwrap")]
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct CdcUnwrapSpec {
    /// Envelope field holding the operation. Default `"op"`.
    #[serde(default = "cdc_default_op_field")]
    pub op_field: String,
    /// Envelope field holding the post-image. Default `"after"`.
    #[serde(default = "cdc_default_after_field")]
    pub after_field: String,
    /// Envelope field holding the pre-image. Default `"before"`.
    #[serde(default = "cdc_default_before_field")]
    pub before_field: String,
    /// Optional fallback for the delete key when `before` is null (Mongo
    /// carries the key in `document_key`). Default `"document_key"`.
    #[serde(default = "cdc_default_key_field")]
    pub key_field: String,
    /// Field stamped on every emitted row. Default `"__op"`.
    #[serde(default = "cdc_default_marker_field")]
    pub marker_field: String,
    /// `op` values that mean delete. Default `["d", "delete"]` — the two
    /// spellings the built-in CDC sources emit (`postgres-cdc` uses the long
    /// form, `mysql-cdc` / `mongodb-cdc` / `mssql-cdc` the short one). Override
    /// for a feed that spells deletes differently.
    #[serde(default = "cdc_default_delete_ops")]
    pub delete_ops: Vec<String>,
    /// `op` values dropped entirely (1→0). Default `["ddl", "truncate"]`.
    #[serde(default = "cdc_default_drop_ops")]
    pub drop_ops: Vec<String>,
    /// What to do with an event this stage cannot turn into a row: an insert or
    /// update with no `after` object (mongodb-cdc with `full_document: off`, a
    /// DynamoDB `KEYS_ONLY` / `OLD_IMAGE` stream), or a delete with neither a
    /// `before` object nor a `key_field` object. Default `fail`, because
    /// dropping it leaves the mirror silently out of date.
    #[serde(default)]
    pub on_missing_image: CdcMissingImage,
    /// The row's key columns — the upsert sink's `key`. When an update's
    /// `before` image carries a different key than its `after` image (the
    /// source changed the primary key), a delete row for the old key is
    /// emitted ahead of the upsert, so the mirror does not keep a stale row
    /// under the old key. Empty (the default) disables the check.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub key: Vec<String>,
    /// What to do with an update whose `after` image is partial: the source
    /// listed columns it did not re-send (Postgres unchanged-TOAST columns,
    /// `__unchanged_toast__`). Each such column is first filled from the
    /// `before` image when it carries one (`REPLICA IDENTITY FULL`). A column
    /// still missing means the new row is unknown; an upsert sink would replace
    /// or null it. Default `fail`.
    #[serde(default)]
    pub on_partial_row: CdcPartialRow,
}

/// [`CdcUnwrapSpec::on_partial_row`] policy.
#[cfg(feature = "transform-cdc-unwrap")]
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum CdcPartialRow {
    /// Fail the run with a typed error naming the table and the columns.
    #[default]
    Fail,
    /// Emit the row without the missing columns. Safe only for a sink that
    /// appends or merges column-wise; an upsert that replaces the row loses
    /// those columns' values.
    Pass,
}

/// [`CdcUnwrapSpec::on_missing_image`] policy.
#[cfg(feature = "transform-cdc-unwrap")]
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum CdcMissingImage {
    /// Fail the run with a typed error naming the event.
    #[default]
    Fail,
    /// Drop the event with a warning (the pre-1.x behaviour).
    Drop,
}

#[cfg(feature = "transform-cdc-unwrap")]
fn cdc_default_op_field() -> String {
    "op".into()
}
#[cfg(feature = "transform-cdc-unwrap")]
fn cdc_default_after_field() -> String {
    "after".into()
}
#[cfg(feature = "transform-cdc-unwrap")]
fn cdc_default_before_field() -> String {
    "before".into()
}
#[cfg(feature = "transform-cdc-unwrap")]
fn cdc_default_key_field() -> String {
    "document_key".into()
}
#[cfg(feature = "transform-cdc-unwrap")]
fn cdc_default_marker_field() -> String {
    CDC_DEFAULT_MARKER_FIELD.into()
}
#[cfg(feature = "transform-cdc-unwrap")]
fn cdc_default_delete_ops() -> Vec<String> {
    vec!["d".into(), "delete".into()]
}
#[cfg(feature = "transform-cdc-unwrap")]
fn cdc_default_drop_ops() -> Vec<String> {
    vec!["ddl".into(), "truncate".into()]
}

#[cfg(feature = "transform-cdc-unwrap")]
impl Default for CdcUnwrapSpec {
    fn default() -> Self {
        Self {
            op_field: cdc_default_op_field(),
            after_field: cdc_default_after_field(),
            before_field: cdc_default_before_field(),
            key_field: cdc_default_key_field(),
            marker_field: cdc_default_marker_field(),
            delete_ops: cdc_default_delete_ops(),
            drop_ops: cdc_default_drop_ops(),
            on_missing_image: CdcMissingImage::Fail,
            key: Vec::new(),
            on_partial_row: CdcPartialRow::Fail,
        }
    }
}

/// Pre-compiled cdc_unwrap. `pub` so it can sit inside the `pub`
/// [`CompiledStage::CdcUnwrap`] variant without triggering the
/// `private_interfaces` lint — same shape as the already-`pub`
/// [`CompiledExplode`] sibling that backs [`CompiledStage::Explode`].
#[cfg(feature = "transform-cdc-unwrap")]
#[derive(Debug, Clone)]
pub struct CompiledCdcUnwrap {
    spec: CdcUnwrapSpec,
}

#[cfg(feature = "transform-cdc-unwrap")]
impl CompiledCdcUnwrap {
    fn compile(spec: &CdcUnwrapSpec) -> Result<Self, FaucetError> {
        Ok(Self { spec: spec.clone() })
    }

    fn apply(&self, mut rec: Value) -> Result<Vec<Value>, FaucetError> {
        let s = &self.spec;
        // The op is read through a borrow each time it is needed (it is a
        // string, so moving the row images out never touches it).
        let op_of = |rec: &Value| -> String {
            rec.get(&s.op_field)
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned()
        };
        let (is_drop, is_delete) = {
            let op = rec.get(&s.op_field).and_then(Value::as_str).unwrap_or("");
            (
                s.drop_ops.iter().any(|d| d == op),
                s.delete_ops.iter().any(|d| d == op),
            )
        };
        if is_drop {
            return Ok(vec![]);
        }
        // The row image is moved out of the envelope instead of cloned. The
        // `before` image and the `schema` / `table` names are read again later
        // for non-deletes, so an image configured under one of those names is
        // still cloned.
        let shared = |field: &str| {
            field == s.before_field
                || field == s.key_field && !is_delete
                || field == "schema"
                || field == "table"
        };
        let mut take = |field: &str| -> Option<Value> {
            let slot = rec
                .as_object_mut()?
                .get_mut(field)
                .filter(|v| v.is_object())?;
            if shared(field) && !(is_delete && field == s.before_field) {
                Some(slot.clone())
            } else {
                Some(std::mem::take(slot))
            }
        };
        let row = if is_delete {
            take(&s.before_field).or_else(|| take(&s.key_field))
        } else {
            take(&s.after_field)
        };
        let Some(Value::Object(mut map)) = row else {
            let op = op_of(&rec);
            let what = if is_delete {
                format!(
                    "a delete event (op {op:?}) has no `{}` object and no `{}` object to take its key from",
                    s.before_field, s.key_field
                )
            } else {
                format!(
                    "a change event (op {op:?}) has no `{}` object, so the new row is unknown — \
                     for mongodb-cdc set `full_document: update_lookup`, for a DynamoDB stream \
                     use the NEW_IMAGE or NEW_AND_OLD_IMAGES view type",
                    s.after_field
                )
            };
            return match s.on_missing_image {
                CdcMissingImage::Fail => Err(FaucetError::Transform(format!(
                    "cdc_unwrap: {what} (set `on_missing_image: drop` to skip such events)"
                ))),
                CdcMissingImage::Drop => {
                    tracing::warn!("cdc_unwrap: dropping an event: {what}");
                    Ok(vec![])
                }
            };
        };
        let elided = map.remove(CDC_UNCHANGED_TOAST_FIELD);
        if !is_delete {
            let op = rec.get(&s.op_field).and_then(Value::as_str).unwrap_or("");
            self.complete_partial_row(&rec, &mut map, elided, op)?;
        }
        let marker = if is_delete { "d" } else { "u" };
        map.insert(s.marker_field.clone(), Value::String(marker.to_string()));
        let mut out = Vec::with_capacity(2);
        if !is_delete && let Some(old) = self.moved_key(&rec, &map) {
            out.push(Value::Object(old));
        }
        out.push(Value::Object(map));
        Ok(out)
    }

    /// Fill the columns the source did not re-send from the `before` image, and
    /// apply `on_partial_row` to any still missing.
    fn complete_partial_row(
        &self,
        rec: &Value,
        map: &mut serde_json::Map<String, Value>,
        elided: Option<Value>,
        op: &str,
    ) -> Result<(), FaucetError> {
        let Some(Value::Array(cols)) = elided else {
            return Ok(());
        };
        let s = &self.spec;
        let before = rec.get(&s.before_field).and_then(Value::as_object);
        let mut missing = Vec::new();
        for col in cols.iter().filter_map(Value::as_str) {
            match before.and_then(|b| b.get(col)) {
                Some(v) => {
                    map.insert(col.to_owned(), v.clone());
                }
                None => missing.push(col.to_owned()),
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        let table = match (
            rec.get("schema").and_then(Value::as_str),
            rec.get("table").and_then(Value::as_str),
        ) {
            (Some(schema), Some(table)) => format!(" on {schema}.{table}"),
            (None, Some(table)) => format!(" on {table}"),
            _ => String::new(),
        };
        match s.on_partial_row {
            CdcPartialRow::Fail => Err(FaucetError::Transform(format!(
                "cdc_unwrap: a change event (op {op:?}){table} does not carry the current value \
                 of {} — the source did not re-send it (an unchanged out-of-line value) and the \
                 `{}` image has no copy, so an upsert would replace or null it. \
                 `ALTER TABLE … REPLICA IDENTITY FULL` on the source table prevents future \
                 partial rows but not this one: the change is already captured and the \
                 position does not advance past it, so every rerun fails here. Get past it \
                 with `on_partial_row: pass` for one run (an upsert sink then replaces or \
                 nulls these columns for the affected rows) or by resnapshotting the table; \
                 keep `on_partial_row: pass` only when the sink appends or merges \
                 column-wise",
                missing.join(", "),
                s.before_field
            ))),
            CdcPartialRow::Pass => Ok(()),
        }
    }

    /// A delete row for the old key when an update changed the row's `key`
    /// (#789 SQL-48): the `before` image's key columns, marked as a delete.
    fn moved_key(
        &self,
        rec: &Value,
        after: &serde_json::Map<String, Value>,
    ) -> Option<serde_json::Map<String, Value>> {
        let s = &self.spec;
        if s.key.is_empty() {
            return None;
        }
        let Some(Value::Object(before)) = rec.get(&s.before_field) else {
            return None;
        };
        let old: Option<serde_json::Map<String, Value>> = s
            .key
            .iter()
            .map(|k| before.get(k).map(|v| (k.clone(), v.clone())))
            .collect();
        let mut old = old?;
        if s.key.iter().all(|k| old.get(k) == after.get(k)) {
            return None;
        }
        old.insert(s.marker_field.clone(), Value::String("d".into()));
        Some(old)
    }
}

// ── Unpivot spec (#516) ──────────────────────────────────────────────────────

/// Spec for the `unpivot` transform — a wide/map → long reshape (1→0..N).
///
/// Compile it with [`UnpivotSpec::compile`] and attach it to a pipeline as a
/// [`TransformStage::Custom`] via [`UnpivotSpec::into_stage`].
///
/// Two forms:
/// - **wide** (default): each column in `columns` — or every field except
///   `id_fields` when `columns` is empty — becomes a row
///   `{<id_fields…>, <key_name>: <column name>, <value_name>: <cell>}`.
/// - **map** (`from` set): the object at `from` is expanded — each entry becomes
///   `{<id_fields…>, <key_name>: <entry key>, <value_name>: <entry value>}`.
///
/// Output rows carry only `id_fields` plus the key/value pair. When the reshape
/// yields no rows (missing `from`, or no columns) the original record is passed
/// through unchanged unless `drop_if_empty` is set — records are never silently
/// dropped by default.
#[cfg(feature = "transform-unpivot")]
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct UnpivotSpec {
    /// Fields copied verbatim onto every output row.
    #[serde(default)]
    pub id_fields: Vec<String>,
    /// Name of the emitted key column (holds the column name / entry key). Must
    /// differ from `value_name` and from every `id_fields` entry.
    pub key_name: String,
    /// Name of the emitted value column (holds the cell / entry value). Must
    /// differ from `key_name` and from every `id_fields` entry.
    pub value_name: String,
    /// Wide form: columns to unpivot. Empty = every field except `id_fields`.
    #[serde(default)]
    pub columns: Vec<String>,
    /// Map form: unpivot the entries of this object field instead of columns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// Skip entries/cells whose value is JSON `null`.
    #[serde(default)]
    pub drop_nulls: bool,
    /// Drop the record when the reshape yields no rows, instead of passing the
    /// original through.
    #[serde(default)]
    pub drop_if_empty: bool,
}

#[cfg(feature = "transform-unpivot")]
impl UnpivotSpec {
    /// Validate the spec, returning a reusable [`CompiledUnpivot`].
    pub fn compile(&self) -> Result<CompiledUnpivot, FaucetError> {
        CompiledUnpivot::compile(self)
    }

    /// Compile and wrap this reshape as a [`TransformStage::Custom`] (1→0..N),
    /// the object-safe way to attach it to any pipeline without a dedicated
    /// stage variant.
    pub fn into_stage(&self) -> Result<TransformStage, FaucetError> {
        let compiled = self.compile()?;
        Ok(TransformStage::Custom(Arc::new(move |rec| {
            compiled.apply(rec)
        })))
    }
}

/// Validated [`UnpivotSpec`] — apply it per record with [`CompiledUnpivot::apply`].
#[cfg(feature = "transform-unpivot")]
#[derive(Debug, Clone)]
pub struct CompiledUnpivot {
    spec: UnpivotSpec,
}

#[cfg(feature = "transform-unpivot")]
impl CompiledUnpivot {
    fn compile(spec: &UnpivotSpec) -> Result<Self, FaucetError> {
        if spec.key_name.trim().is_empty() || spec.value_name.trim().is_empty() {
            return Err(FaucetError::Transform(
                "unpivot: `key_name` and `value_name` must be non-empty".to_owned(),
            ));
        }
        if spec.key_name == spec.value_name {
            return Err(FaucetError::Transform(format!(
                "unpivot: key_name '{}' equals value_name; the label column would be \
                 overwritten by the value. Give them different names",
                spec.key_name
            )));
        }
        for name in [&spec.key_name, &spec.value_name] {
            if spec.id_fields.iter().any(|f| f == name) {
                return Err(FaucetError::Transform(format!(
                    "unpivot: '{name}' is also an id_field; the output column would overwrite \
                     the id value. Rename key_name/value_name or drop it from id_fields"
                )));
            }
        }
        Ok(Self { spec: spec.clone() })
    }

    /// Reshape one record into 0..N long-format rows.
    pub fn apply(&self, rec: Value) -> Vec<Value> {
        let s = &self.spec;
        let Value::Object(map) = &rec else {
            return vec![rec];
        };
        // id columns copied onto every output row.
        let mut id = serde_json::Map::new();
        for f in &s.id_fields {
            if let Some(v) = map.get(f) {
                id.insert(f.clone(), v.clone());
            }
        }
        let mut out: Vec<Value> = Vec::new();
        let mut emit = |k: String, v: Value| {
            if s.drop_nulls && v.is_null() {
                return;
            }
            let mut row = id.clone();
            row.insert(s.key_name.clone(), Value::String(k));
            row.insert(s.value_name.clone(), v);
            out.push(Value::Object(row));
        };
        match &s.from {
            Some(field) => {
                if let Some(Value::Object(obj)) = map.get(field) {
                    for (k, v) in obj {
                        emit(k.clone(), v.clone());
                    }
                }
            }
            None => {
                let skip: std::collections::HashSet<&str> =
                    s.id_fields.iter().map(String::as_str).collect();
                let cols: Vec<String> = if s.columns.is_empty() {
                    map.keys()
                        .filter(|k| !skip.contains(k.as_str()))
                        .cloned()
                        .collect()
                } else {
                    s.columns.clone()
                };
                for c in cols {
                    if let Some(v) = map.get(&c).cloned() {
                        emit(c, v);
                    }
                }
            }
        }
        if out.is_empty() && !s.drop_if_empty {
            vec![rec]
        } else {
            out
        }
    }
}

/// Compile a [`TransformStage`] into its [`CompiledStage`] form.
pub fn compile_stage(s: &TransformStage) -> Result<CompiledStage, FaucetError> {
    match s {
        TransformStage::Map(t) => Ok(CompiledStage::Map(compile_record(t)?)),
        #[cfg(feature = "transform-filter")]
        TransformStage::Filter(spec) => Ok(CompiledStage::Filter(CompiledFilter::compile(spec)?)),
        #[cfg(feature = "transform-explode")]
        TransformStage::Explode(spec) => {
            Ok(CompiledStage::Explode(CompiledExplode::compile(spec)?))
        }
        #[cfg(feature = "transform-cdc-unwrap")]
        TransformStage::CdcUnwrap(spec) => {
            Ok(CompiledStage::CdcUnwrap(CompiledCdcUnwrap::compile(spec)?))
        }
        TransformStage::Custom(f) => Ok(CompiledStage::Custom(Arc::clone(f))),
        TransformStage::PageFn(f) => Ok(CompiledStage::PageFn(Arc::clone(f))),
    }
}

/// Per-record stage runner. Returns 0..N output records. Pure; no metrics.
pub fn apply_stages(rec: Value, stages: &[CompiledStage]) -> Result<Vec<Value>, FaucetError> {
    let mut acc = vec![rec];
    for stage in stages {
        acc = apply_stage_to_records(acc, stage)?;
    }
    Ok(acc)
}

/// Run a CPU-bound page transform without pinning a runtime worker: on a
/// multi-thread runtime the worker hands its other tasks off first
/// (`block_in_place`); elsewhere (current-thread runtime, no runtime) it runs inline.
pub(crate) fn run_blocking<T>(heavy: bool, f: impl FnOnce() -> T) -> T {
    let multi_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if heavy && multi_thread {
        tokio::task::block_in_place(f)
    } else {
        f()
    }
}

/// Whether the caller runs on a multi-thread tokio runtime, where
/// [`run_in_place`] hands the worker's other tasks off before blocking.
///
/// `false` on a current-thread runtime and outside any runtime: there a
/// blocking call would stall the only thread, so a caller that would block
/// keeps its own off-thread route (e.g. `spawn_blocking` with owned data).
pub fn in_place_blocking_available() -> bool {
    tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
}

/// Run blocking work that only borrows its inputs without pinning a runtime
/// worker (`tokio::task::block_in_place`): the worker hands its other tasks
/// off first, so the work needs no `'static` data and no clone to satisfy
/// `spawn_blocking`.
///
/// Only call it when [`in_place_blocking_available`] is `true`; on any other
/// runtime flavour the work runs inline and blocks the calling thread. The
/// work runs to completion before this returns: no `.await` point inside, so a
/// cancelled caller can never observe it half done.
pub fn run_in_place<T>(f: impl FnOnce() -> T) -> T {
    run_blocking(true, f)
}

tokio::task_local! {
    static PAGE_JOB_CANCEL: crate::CancellationToken;
}

#[doc(hidden)]
pub fn page_job_cancellation() -> Option<crate::CancellationToken> {
    PAGE_JOB_CANCEL.try_with(Clone::clone).ok()
}

pub(crate) async fn run_page_job<T: Send + 'static>(
    job: impl FnOnce() -> Result<T, FaucetError> + Send + 'static,
) -> Result<T, FaucetError> {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return job();
    };
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let slots = SLOTS.get_or_init(|| {
        let parallelism = std::thread::available_parallelism().map_or(1, usize::from);
        tokio::sync::Semaphore::new(parallelism)
    });
    let permit = slots
        .acquire()
        .await
        .expect("the page job semaphore is never closed");
    let span = tracing::Span::current();
    let fidelity = crate::fidelity::NonFiniteCounter::current();
    let cancel = crate::CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let work = crate::http::inherit_reference_policy(PAGE_JOB_CANCEL.scope(cancel, async move {
        let _permit = permit;
        span.in_scope(|| crate::fidelity::propagate(&fidelity, job))
    }));
    match tokio::task::spawn_blocking(move || runtime.block_on(work)).await {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(FaucetError::Transform(format!(
            "page transform task: {error}"
        ))),
    }
}

/// [`apply_stages_to_page`] for async callers: when a stage is page-level
/// (SQL, WASM, a custom page fn — any may run for seconds), the page runs
/// without pinning the runtime worker, so other tasks on it keep running.
pub fn apply_stages_to_page_blocking(
    records: Vec<Value>,
    stages: &[CompiledStage],
) -> Result<Vec<Value>, FaucetError> {
    let heavy = stages.iter().any(|s| matches!(s, CompiledStage::PageFn(_)));
    run_blocking(heavy, || apply_stages_to_page(records, stages))
}

/// Page-granular stage runner. Per-record stages (`Map`/`Filter`/`Explode`/
/// `Custom`) flat-map over the current page; `PageFn` stages transform the whole
/// page at once. Preserves declared order, so `filter → sql → select` works.
pub fn apply_stages_to_page(
    mut records: Vec<Value>,
    stages: &[CompiledStage],
) -> Result<Vec<Value>, FaucetError> {
    for stage in stages {
        match stage {
            CompiledStage::PageFn(f) => {
                records = f(records)?;
            }
            per_record => {
                records = apply_stage_to_records(records, per_record)?;
            }
        }
    }
    Ok(records)
}

/// Run one per-record stage over `records`, in order, stopping at the first
/// record it fails on. A 1→1 stage rewrites the records in place and a filter
/// compacts them, so neither allocates per record.
fn apply_stage_to_records(
    mut records: Vec<Value>,
    stage: &CompiledStage,
) -> Result<Vec<Value>, FaucetError> {
    match stage {
        CompiledStage::Map(t) => {
            let one = std::slice::from_ref(t);
            for rec in &mut records {
                *rec = crate::transform::apply_all(rec.take(), one)?;
            }
            Ok(records)
        }
        #[cfg(feature = "transform-filter")]
        CompiledStage::Filter(f) => {
            let mut kept = 0;
            for at in 0..records.len() {
                if f.evaluate(&records[at])? {
                    records.swap(kept, at);
                    kept += 1;
                }
            }
            records.truncate(kept);
            Ok(records)
        }
        #[cfg(feature = "transform-explode")]
        CompiledStage::Explode(e) => {
            let limit = explode_limit(records.len());
            explode_page(records, e, limit, EXPLODE_PAGE_BYTES)
        }
        #[cfg(feature = "transform-cdc-unwrap")]
        CompiledStage::CdcUnwrap(c) => fan_out(records, |rec| c.apply(rec)),
        CompiledStage::Custom(f) => fan_out(records, |rec| Ok(f(rec))),
        CompiledStage::PageFn(_) => {
            if records.is_empty() {
                return Ok(records);
            }
            Err(FaucetError::Transform(
                "PageFn is a page-level stage and cannot run in a per-record context; \
                 use apply_stages_to_page"
                    .to_owned(),
            ))
        }
    }
}

/// Explode `records` with `e`, refusing more than `limit` rows or `max_bytes`
/// estimated JSON bytes in the output.
#[cfg(feature = "transform-explode")]
fn explode_page(
    records: Vec<Value>,
    e: &CompiledExplode,
    limit: usize,
    max_bytes: u64,
) -> Result<Vec<Value>, FaucetError> {
    let mut out = Vec::new();
    let mut bytes = 0u64;
    for record in records {
        let exploded = e.apply_with_budget(record, out.len(), limit, &mut bytes, max_bytes)?;
        out.extend(exploded);
    }
    Ok(out)
}

/// The most estimated JSON bytes one explode stage may produce for a page:
/// memory must not scale with records times fan-out whatever the row count.
#[cfg(feature = "transform-explode")]
const EXPLODE_PAGE_BYTES: u64 = 256 * 1024 * 1024;

/// The most records one explode stage may produce from a page of `input`
/// records: 10,000 per input record, never below [`crate::MAX_BATCH_SIZE`] (one
/// record may fan out that far) and never above four times it. A tighter
/// bound refused ordinary pages (a thousand orders of a few thousand lines
/// each); the row ceiling and [`EXPLODE_PAGE_BYTES`] together still stop a
/// runaway amplification from exhausting memory.
#[cfg(feature = "transform-explode")]
fn explode_limit(input: usize) -> usize {
    input
        .saturating_mul(10_000)
        .clamp(crate::MAX_BATCH_SIZE, 4 * crate::MAX_BATCH_SIZE)
}

fn fan_out(
    records: Vec<Value>,
    mut each: impl FnMut(Value) -> Result<Vec<Value>, FaucetError>,
) -> Result<Vec<Value>, FaucetError> {
    let mut next = Vec::with_capacity(records.len());
    for rec in records {
        next.extend(each(rec)?);
    }
    Ok(next)
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "transform-explode")]
    #[test]
    fn the_explode_limit_scales_with_the_page_and_is_capped() {
        use crate::MAX_BATCH_SIZE;
        assert_eq!(explode_limit(0), MAX_BATCH_SIZE);
        assert_eq!(explode_limit(1), MAX_BATCH_SIZE);
        assert_eq!(
            explode_limit(1000),
            4 * MAX_BATCH_SIZE,
            "1000 records of 2000 lines fit"
        );
        assert_eq!(explode_limit(usize::MAX), 4 * MAX_BATCH_SIZE);
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_bounds_the_output_bytes_of_a_page() {
        let compiled = CompiledExplode::compile(&ExplodeSpec {
            path: "items".into(),
            prefix: None,
            separator: "_".into(),
            on_missing: OnMissing::Passthrough,
        })
        .unwrap();
        let record = json!({"items": ["aaaaaaaaaa", "bbbbbbbbbb"]});
        assert_eq!(
            explode_page(vec![record.clone()], &compiled, 100, 1000)
                .unwrap()
                .len(),
            2
        );
        match explode_page(vec![record.clone(), record], &compiled, 100, 20) {
            Err(FaucetError::BudgetExceeded { budget, limit, .. }) => {
                assert_eq!((budget.as_str(), limit), ("explode output bytes", 20));
            }
            other => panic!("{other:?}"),
        }
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn json_eq_compares_two_non_integers_by_value() {
        assert!(json_eq(&json!(1.5), &json!(1.5)));
        assert!(!json_eq(&json!(1.5), &json!(2.5)));
    }
    use super::*;
    #[cfg(feature = "transform-keys-case")]
    use crate::transform::KeyCaseMode;
    use serde_json::json;

    #[tokio::test]
    async fn dropping_the_wait_cancels_the_blocking_page_job() {
        let (started, received) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let wait = tokio::spawn(run_page_job(move || {
            started.send(page_job_cancellation().unwrap()).unwrap();
            let _ = released.recv_timeout(std::time::Duration::from_secs(5));
            Ok(())
        }));
        let job = received.await.unwrap();
        wait.abort();
        assert!(wait.await.unwrap_err().is_cancelled());
        assert!(job.is_cancelled());
        release.send(()).unwrap();
    }

    #[cfg(all(
        feature = "transform-filter",
        feature = "transform-explode",
        feature = "transform-flatten"
    ))]
    fn apply_stages_reference(
        rec: Value,
        stages: &[CompiledStage],
    ) -> Result<Vec<Value>, FaucetError> {
        let mut acc = vec![rec];
        for stage in stages {
            let mut next: Vec<Value> = Vec::with_capacity(acc.len());
            for r in acc {
                next.extend(apply_one_stage(r, stage)?);
            }
            acc = next;
        }
        Ok(acc)
    }

    #[cfg(all(
        feature = "transform-filter",
        feature = "transform-explode",
        feature = "transform-flatten"
    ))]
    fn apply_stages_to_page_reference(
        mut records: Vec<Value>,
        stages: &[CompiledStage],
    ) -> Result<Vec<Value>, FaucetError> {
        for stage in stages {
            match stage {
                CompiledStage::PageFn(f) => {
                    records = f(records)?;
                }
                per_record => {
                    let mut next = Vec::with_capacity(records.len());
                    for r in records {
                        next.extend(apply_one_stage(r, per_record)?);
                    }
                    records = next;
                }
            }
        }
        Ok(records)
    }

    #[cfg(all(
        feature = "transform-filter",
        feature = "transform-explode",
        feature = "transform-flatten"
    ))]
    fn apply_one_stage(rec: Value, stage: &CompiledStage) -> Result<Vec<Value>, FaucetError> {
        match stage {
            CompiledStage::Map(t) => Ok(vec![crate::transform::apply_all(
                rec,
                std::slice::from_ref(t),
            )?]),
            #[cfg(feature = "transform-filter")]
            CompiledStage::Filter(f) => {
                if f.evaluate(&rec)? {
                    Ok(vec![rec])
                } else {
                    Ok(vec![])
                }
            }
            #[cfg(feature = "transform-explode")]
            CompiledStage::Explode(e) => e.apply(rec),
            #[cfg(feature = "transform-cdc-unwrap")]
            CompiledStage::CdcUnwrap(c) => c.apply(rec),
            CompiledStage::Custom(f) => Ok(f(rec)),
            CompiledStage::PageFn(_) => Err(FaucetError::Transform(
                "PageFn is a page-level stage and cannot run in a per-record context; \
                 use apply_stages_to_page"
                    .to_owned(),
            )),
        }
    }

    type CountingStage = (Arc<std::sync::Mutex<Vec<Value>>>, TransformStage);

    fn recording_custom() -> CountingStage {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let stage = TransformStage::Custom(Arc::new(move |rec: Value| {
            log.lock().unwrap().push(rec.clone());
            match rec.get("n").and_then(Value::as_i64) {
                Some(n) if n % 3 == 0 => vec![],
                Some(n) if n % 3 == 1 => vec![rec.clone(), json!({"n": n, "copy": true})],
                _ => vec![rec],
            }
        }));
        (seen, stage)
    }

    #[cfg(all(
        feature = "transform-filter",
        feature = "transform-explode",
        feature = "transform-flatten",
        feature = "transform-keys-case"
    ))]
    #[test]
    fn page_runner_matches_the_per_record_vec_implementation() {
        let page = || -> Vec<Value> {
            (0..40)
                .map(|n| match n % 8 {
                    0 => json!({"n": n, "items": [1, 2, 3], "keep": true}),
                    1 => json!({"n": n, "items": [], "keep": true}),
                    2 => json!({"n": n, "keep": false, "a": {"b": 1}}),
                    3 => json!({"n": n, "a": {"b": 1}, "a.b": 2, "keep": true}),
                    4 => json!(n),
                    5 => json!({"n": n, "items": "scalar", "keep": true}),
                    6 => json!({"n": n, "keep": true, "FooBar": 1, "foo_bar": 2}),
                    _ => json!({"n": n, "keep": true}),
                })
                .collect()
        };
        let keep = || {
            TransformStage::Filter(FilterSpec {
                path: "keep".into(),
                op: FilterOp::Eq,
                value: Some(json!(true)),
            })
        };
        let flatten = || {
            TransformStage::Map(RecordTransform::Flatten {
                separator: ".".into(),
            })
        };
        let snake = || {
            TransformStage::Map(RecordTransform::KeysCase {
                mode: KeyCaseMode::Snake,
                on_collision: Default::default(),
                suffix_keys: Vec::new(),
            })
        };
        let explode =
            || TransformStage::Explode(serde_json::from_value(json!({"path": "items"})).unwrap());
        let page_fn = || {
            TransformStage::PageFn(Arc::new(|mut records: Vec<Value>| {
                records.reverse();
                Ok(records)
            }))
        };
        let chains: Vec<Vec<TransformStage>> = vec![
            vec![],
            vec![keep()],
            vec![snake()],
            vec![flatten()],
            vec![keep(), flatten()],
            vec![flatten(), keep()],
            vec![snake(), flatten()],
            vec![explode()],
            vec![keep(), explode(), snake()],
            vec![recording_custom().1, keep()],
            vec![
                keep(),
                recording_custom().1,
                explode(),
                recording_custom().1,
            ],
            vec![page_fn(), keep(), page_fn(), explode()],
            vec![explode(), flatten(), snake(), keep()],
        ];
        let show = |r: Result<Vec<Value>, FaucetError>| match r {
            Ok(v) => format!("ok {}", Value::Array(v)),
            Err(e) => format!("err {e}"),
        };
        for (i, chain) in chains.iter().enumerate() {
            let compiled = compile(chain);
            assert_eq!(
                show(apply_stages_to_page(page(), &compiled)),
                show(apply_stages_to_page_reference(page(), &compiled)),
                "chain {i}"
            );
            for rec in page() {
                if compiled
                    .iter()
                    .any(|s| matches!(s, CompiledStage::PageFn(_)))
                {
                    continue;
                }
                assert_eq!(
                    show(apply_stages(rec.clone(), &compiled)),
                    show(apply_stages_reference(rec, &compiled)),
                    "chain {i}"
                );
            }
        }
    }

    #[test]
    fn a_custom_stage_sees_every_record_in_page_order_before_the_next_stage_runs() {
        let (first_seen, first) = recording_custom();
        let (second_seen, second) = recording_custom();
        let compiled = compile(&[first, second]);
        let page: Vec<Value> = (0..7).map(|n| json!({"n": n})).collect();
        let out = apply_stages_to_page(page.clone(), &compiled).unwrap();
        assert_eq!(*first_seen.lock().unwrap(), page);
        let after_first = vec![
            json!({"n": 1}),
            json!({"n": 1, "copy": true}),
            json!({"n": 2}),
            json!({"n": 4}),
            json!({"n": 4, "copy": true}),
            json!({"n": 5}),
        ];
        assert_eq!(*second_seen.lock().unwrap(), after_first);
        assert_eq!(out.len(), 10);
    }

    #[cfg(all(
        feature = "transform-filter",
        feature = "transform-flatten",
        feature = "transform-keys-case"
    ))]
    #[test]
    fn the_error_is_the_earliest_stage_then_the_earliest_record() {
        let filter = TransformStage::Filter(FilterSpec {
            path: "keep".into(),
            op: FilterOp::Exists,
            value: None,
        });
        let flatten = TransformStage::Map(RecordTransform::Flatten {
            separator: ".".into(),
        });
        let snake = TransformStage::Map(RecordTransform::KeysCase {
            mode: KeyCaseMode::Snake,
            on_collision: Default::default(),
            suffix_keys: Vec::new(),
        });
        let compiled = compile(&[filter, flatten, snake]);
        let page = vec![
            json!({"keep": 1, "FooBar": 1, "foo_bar": 2}),
            json!({"keep": 1, "x": {"y": 1}, "x.y": 2}),
            json!({"keep": 1, "p": {"q": 1}, "p.q": 2}),
        ];
        let err = apply_stages_to_page(page, &compiled).unwrap_err();
        assert!(err.to_string().contains("x.y"), "{err}");
    }

    #[test]
    fn a_page_fn_in_a_per_record_run_fails_only_when_a_record_reaches_it() {
        let drop_all = TransformStage::Custom(Arc::new(|_| Vec::new()));
        let page_fn = || TransformStage::PageFn(Arc::new(Ok));
        let err = apply_stages(json!({}), &compile(&[page_fn()])).unwrap_err();
        assert!(err.to_string().contains("page-level stage"), "{err}");
        let out = apply_stages(json!({}), &compile(&[drop_all, page_fn()])).unwrap();
        assert!(out.is_empty());
    }

    fn compile(stages: &[TransformStage]) -> Vec<CompiledStage> {
        stages
            .iter()
            .map(compile_stage)
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[cfg(feature = "transform-keys-case")]
    #[test]
    fn map_round_trip_with_keys_case() {
        let compiled = compile(&[TransformStage::Map(RecordTransform::KeysCase {
            mode: KeyCaseMode::Snake,
            on_collision: Default::default(),
            suffix_keys: Vec::new(),
        })]);
        let out = apply_stages(json!({"FooBar": 1}), &compiled).unwrap();
        assert_eq!(out, vec![json!({"foo_bar": 1})]);
    }

    #[test]
    fn empty_stage_list_is_identity() {
        let out = apply_stages(json!({"a": 1}), &[]).unwrap();
        assert_eq!(out, vec![json!({"a": 1})]);
    }

    #[test]
    fn custom_closure_can_drop_and_multiply() {
        // 0-output closure
        let drop_all: Arc<dyn Fn(Value) -> Vec<Value> + Send + Sync> = Arc::new(|_| vec![]);
        let stages = vec![CompiledStage::Custom(drop_all)];
        assert_eq!(
            apply_stages(json!({"a": 1}), &stages).unwrap(),
            Vec::<Value>::new()
        );

        // N-output closure
        let multiply: Arc<dyn Fn(Value) -> Vec<Value> + Send + Sync> =
            Arc::new(|v| vec![v.clone(), v.clone(), v]);
        let stages = vec![CompiledStage::Custom(multiply)];
        assert_eq!(apply_stages(json!({"a": 1}), &stages).unwrap().len(), 3);
    }

    // ── CompiledPath syntax ──

    #[test]
    fn path_bare_key_normalises_to_dollar_dot() {
        let p = CompiledPath::compile("status").expect("bare key compiles");
        assert_eq!(p.segments(), &[PathSegment::Key("status".to_owned())]);
    }

    #[test]
    fn path_dot_path() {
        let p = CompiledPath::compile("$.user.status").expect("dot path compiles");
        assert_eq!(
            p.segments(),
            &[
                PathSegment::Key("user".to_owned()),
                PathSegment::Key("status".to_owned()),
            ]
        );
    }

    #[test]
    fn path_bracketed_key_allows_dots_and_dashes() {
        let p = CompiledPath::compile("$['foo.bar']").expect("bracket form compiles");
        assert_eq!(p.segments(), &[PathSegment::Key("foo.bar".to_owned())]);

        let p2 = CompiledPath::compile("$['order-lines']").expect("dashes ok");
        assert_eq!(p2.segments(), &[PathSegment::Key("order-lines".to_owned())]);
    }

    #[test]
    fn path_rejects_wildcards() {
        for p in &["$.items[*]", "$..items", "$.items[?(@.x)]"] {
            let err = CompiledPath::compile(p).expect_err(p);
            let msg = format!("{err}");
            assert!(
                msg.contains("only single-node paths") || msg.contains("not allowed"),
                "expected v1-syntax error for {p}, got: {msg}"
            );
        }
    }

    #[test]
    fn path_bracketed_key_may_contain_jsonpath_metacharacters() {
        // These substrings would be syntax errors at the top level, but inside
        // a quoted bracket they're just content — the bracket form is the
        // documented escape hatch for unusual keys.
        for p in &["$['a..b']", "$['x[*]y']", "$['q[?z']", "$['weird key']"] {
            let parsed = CompiledPath::compile(p)
                .unwrap_or_else(|e| panic!("bracket key with metachars should compile: {p} → {e}"));
            assert_eq!(
                parsed.segments().len(),
                1,
                "bracket form should produce exactly one segment: {p}"
            );
        }
    }

    #[test]
    fn path_resolve_value_top_level() {
        let p = CompiledPath::compile("status").unwrap();
        let rec = json!({"status": "active", "other": 1});
        assert_eq!(p.resolve(&rec).unwrap(), Some(&json!("active")));
    }

    #[test]
    fn path_resolve_value_nested() {
        let p = CompiledPath::compile("$.user.status").unwrap();
        let rec = json!({"user": {"status": "active"}});
        assert_eq!(p.resolve(&rec).unwrap(), Some(&json!("active")));
    }

    #[test]
    fn path_resolve_missing_returns_none() {
        let p = CompiledPath::compile("$.nope").unwrap();
        let rec = json!({"x": 1});
        assert_eq!(p.resolve(&rec).unwrap(), None);
    }

    #[test]
    fn path_resolve_through_non_object_returns_none() {
        // "$.user.status" against {"user": 1} — user isn't an object.
        let p = CompiledPath::compile("$.user.status").unwrap();
        assert_eq!(p.resolve(&json!({"user": 1})).unwrap(), None);
    }

    #[test]
    fn path_parent_container_top_level() {
        // For top-level paths, parent is the record itself.
        let p = CompiledPath::compile("items").unwrap();
        let rec = json!({"id": 1, "items": [1]});
        let (parent, leaf) = p.parent_and_leaf();
        assert_eq!(parent, &[] as &[PathSegment]);
        assert_eq!(leaf, "items");
        // Resolving the parent on the record should give the record back.
        assert_eq!(
            CompiledPath::resolve_segments(&rec, parent).unwrap(),
            Some(&rec)
        );
    }

    #[test]
    fn path_parent_container_nested() {
        let p = CompiledPath::compile("$.user.items").unwrap();
        let rec = json!({"user": {"items": [1]}});
        let (parent, leaf) = p.parent_and_leaf();
        assert_eq!(parent, &[PathSegment::Key("user".to_owned())]);
        assert_eq!(leaf, "items");
        assert_eq!(
            CompiledPath::resolve_segments(&rec, parent).unwrap(),
            Some(&json!({"items": [1]}))
        );
    }

    #[test]
    fn path_last_segment_for_prefix_defaulting() {
        assert_eq!(
            CompiledPath::compile("items").unwrap().last_segment(),
            "items"
        );
        assert_eq!(
            CompiledPath::compile("$.user.items")
                .unwrap()
                .last_segment(),
            "items"
        );
        assert_eq!(
            CompiledPath::compile("$['order-lines']")
                .unwrap()
                .last_segment(),
            "order-lines"
        );
    }

    // ── Filter ──

    #[cfg(feature = "transform-filter")]
    fn filter(path: &str, op: FilterOp, value: Option<Value>) -> TransformStage {
        TransformStage::Filter(FilterSpec {
            path: path.to_owned(),
            op,
            value,
        })
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_eq_keeps_matching_drops_non_matching() {
        let stages = compile(&[filter("status", FilterOp::Eq, Some(json!("active")))]);
        assert_eq!(
            apply_stages(json!({"status": "active"}), &stages).unwrap(),
            vec![json!({"status": "active"})]
        );
        assert_eq!(
            apply_stages(json!({"status": "deleted"}), &stages).unwrap(),
            Vec::<Value>::new()
        );
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_eq_missing_path_drops() {
        let stages = compile(&[filter("status", FilterOp::Eq, Some(json!("active")))]);
        assert_eq!(
            apply_stages(json!({"other": 1}), &stages).unwrap(),
            Vec::<Value>::new()
        );
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_ne_keeps_missing_path() {
        let stages = compile(&[filter("deleted", FilterOp::Ne, Some(json!(true)))]);
        // "not equal to true" — record without the key is "satisfied by absence"
        assert_eq!(
            apply_stages(json!({"id": 1}), &stages).unwrap(),
            vec![json!({"id": 1})]
        );
        // explicit deleted=true → drop
        assert_eq!(
            apply_stages(json!({"id": 1, "deleted": true}), &stages).unwrap(),
            Vec::<Value>::new()
        );
        // explicit deleted=false → keep
        assert_eq!(
            apply_stages(json!({"id": 1, "deleted": false}), &stages).unwrap(),
            vec![json!({"id": 1, "deleted": false})]
        );
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_exists_requires_non_null_value() {
        let stages = compile(&[filter("status", FilterOp::Exists, None)]);
        assert_eq!(
            apply_stages(json!({"status": "active"}), &stages).unwrap(),
            vec![json!({"status": "active"})]
        );
        assert_eq!(
            apply_stages(json!({"status": null}), &stages).unwrap(),
            Vec::<Value>::new()
        );
        assert_eq!(
            apply_stages(json!({}), &stages).unwrap(),
            Vec::<Value>::new()
        );
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_in_keeps_when_member() {
        let stages = compile(&[filter(
            "status",
            FilterOp::In,
            Some(json!(["active", "pending"])),
        )]);
        assert_eq!(
            apply_stages(json!({"status": "active"}), &stages).unwrap(),
            vec![json!({"status": "active"})]
        );
        assert_eq!(
            apply_stages(json!({"status": "closed"}), &stages).unwrap(),
            Vec::<Value>::new()
        );
        assert_eq!(
            apply_stages(json!({}), &stages).unwrap(),
            Vec::<Value>::new()
        );
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_not_in_keeps_when_not_member_or_missing() {
        let stages = compile(&[filter(
            "status",
            FilterOp::NotIn,
            Some(json!(["banned", "deleted"])),
        )]);
        assert_eq!(
            apply_stages(json!({"status": "active"}), &stages).unwrap(),
            vec![json!({"status": "active"})]
        );
        assert_eq!(
            apply_stages(json!({"status": "banned"}), &stages).unwrap(),
            Vec::<Value>::new()
        );
        // missing path → keep
        assert_eq!(apply_stages(json!({}), &stages).unwrap(), vec![json!({})]);
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_type_strict_no_coercion() {
        // string "5" eq number 5 → false
        let stages = compile(&[filter("v", FilterOp::Eq, Some(json!(5)))]);
        assert_eq!(
            apply_stages(json!({"v": "5"}), &stages).unwrap(),
            Vec::<Value>::new()
        );
        assert_eq!(
            apply_stages(json!({"v": 5}), &stages).unwrap(),
            vec![json!({"v": 5})]
        );
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_compares_numbers_numerically_across_renderings() {
        let keep = |stage: TransformStage, rec: Value| {
            !apply_stages(rec, &compile(&[stage])).unwrap().is_empty()
        };
        assert!(keep(
            filter("c", FilterOp::Eq, Some(json!(2))),
            json!({"c": 2.0})
        ));
        assert!(keep(
            filter("c", FilterOp::Eq, Some(json!(2.0))),
            json!({"c": 2})
        ));
        assert!(!keep(
            filter("c", FilterOp::Ne, Some(json!(2))),
            json!({"c": 2.0})
        ));
        assert!(!keep(
            filter("c", FilterOp::Eq, Some(json!(2))),
            json!({"c": 2.5})
        ));
        assert!(keep(
            filter("c", FilterOp::In, Some(json!([1, 2]))),
            json!({"c": 2.0})
        ));
        assert!(!keep(
            filter("c", FilterOp::NotIn, Some(json!([1, 2]))),
            json!({"c": 1.0})
        ));
        assert!(keep(
            filter("c", FilterOp::Eq, Some(json!([1, {"a": 2}]))),
            json!({"c": [1.0, {"a": 2.0}]})
        ));
        // Integers past 2^53 still compare exactly.
        assert!(!keep(
            filter("c", FilterOp::Eq, Some(json!(9_007_199_254_740_993_u64))),
            json!({"c": 9_007_199_254_740_992.0})
        ));
        assert!(keep(
            filter("c", FilterOp::Eq, Some(json!(-3))),
            json!({"c": -3.0})
        ));
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_compile_rejects_in_with_non_array_value() {
        let err = compile_stage(&filter("v", FilterOp::In, Some(json!("notarray"))))
            .expect_err("non-array value");
        assert!(matches!(err, FaucetError::Transform(_)));
        assert!(format!("{err}").contains("requires an array"));
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_compile_rejects_exists_with_value() {
        let err = compile_stage(&filter("v", FilterOp::Exists, Some(json!("x"))))
            .expect_err("exists with value");
        assert!(matches!(err, FaucetError::Transform(_)));
        assert!(format!("{err}").contains("'exists'"));
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_compile_rejects_eq_with_missing_value() {
        let err = compile_stage(&filter("v", FilterOp::Eq, None)).expect_err("eq requires value");
        assert!(matches!(err, FaucetError::Transform(_)));
        assert!(format!("{err}").contains("requires a"));
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_compile_rejects_bad_path() {
        let err = compile_stage(&filter("$..nope", FilterOp::Exists, None)).expect_err("bad path");
        assert!(matches!(err, FaucetError::Transform(_)));
    }

    // ── Explode ──

    #[cfg(feature = "transform-explode")]
    fn explode(path: &str) -> TransformStage {
        TransformStage::Explode(ExplodeSpec {
            path: path.to_owned(),
            prefix: None,
            separator: "_".to_owned(),
            on_missing: OnMissing::Passthrough,
        })
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_object_default_prefix() {
        let stages = compile(&[explode("items")]);
        let out =
            apply_stages(json!({"id": 1, "items": [{"sku": "A", "qty": 2}]}), &stages).unwrap();
        assert_eq!(
            out,
            vec![json!({"id": 1, "items_sku": "A", "items_qty": 2})]
        );
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_object_custom_prefix_and_separator() {
        let stages = compile(&[TransformStage::Explode(ExplodeSpec {
            path: "items".to_owned(),
            prefix: Some("item".to_owned()),
            separator: "_".to_owned(),
            on_missing: OnMissing::Passthrough,
        })]);
        let out = apply_stages(
            json!({"id": 1, "items": [{"sku": "A"}, {"sku": "B"}]}),
            &stages,
        )
        .unwrap();
        assert_eq!(
            out,
            vec![
                json!({"id": 1, "item_sku": "A"}),
                json!({"id": 1, "item_sku": "B"}),
            ]
        );
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_object_empty_prefix_is_lateral_flatten() {
        let stages = compile(&[TransformStage::Explode(ExplodeSpec {
            path: "items".to_owned(),
            prefix: Some(String::new()),
            separator: "_".to_owned(),
            on_missing: OnMissing::Passthrough,
        })]);
        let out = apply_stages(json!({"id": 1, "items": [{"sku": "A"}]}), &stages).unwrap();
        assert_eq!(out, vec![json!({"id": 1, "sku": "A"})]);
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_scalar_replaces_in_place() {
        let stages = compile(&[explode("tags")]);
        let out = apply_stages(json!({"id": 1, "tags": ["rust", "etl"]}), &stages).unwrap();
        assert_eq!(
            out,
            vec![
                json!({"id": 1, "tags": "rust"}),
                json!({"id": 1, "tags": "etl"}),
            ]
        );
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_checks_the_remaining_output_limit_before_expanding() {
        let compiled = CompiledExplode::compile(&ExplodeSpec {
            path: "items".into(),
            prefix: None,
            separator: "_".into(),
            on_missing: OnMissing::Passthrough,
        })
        .unwrap();
        let record = json!({"items": [{"x": 1}, {"x": 2}]});
        let error = compiled.apply_with_limit(record.clone(), 2, 3).unwrap_err();
        assert!(matches!(
            error,
            FaucetError::BudgetExceeded {
                limit: 3,
                actual: 4,
                ..
            }
        ));
        assert_eq!(compiled.apply_with_limit(record, 1, 3).unwrap().len(), 2);
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_a_large_array_is_linear() {
        // Quadratic cloning made this ~10^9 value copies (CORE-30).
        let n = 40_000;
        let items: Vec<Value> = (0..n).map(|i| json!(i)).collect();
        let stages = compile(&[explode("$.user.items")]);
        let start = std::time::Instant::now();
        let out = apply_stages(json!({"id": 1, "user": {"items": items}}), &stages).unwrap();
        assert!(start.elapsed() < std::time::Duration::from_secs(20));
        assert_eq!(out.len(), n);
        assert_eq!(out[n - 1], json!({"id": 1, "user": {"items": n - 1}}));
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_nested_object_path() {
        let stages = compile(&[explode("$.user.items")]);
        let out = apply_stages(
            json!({"id": 1, "user": {"name": "A", "items": [{"x": 1}]}}),
            &stages,
        )
        .unwrap();
        // items field at $.user is removed; items_x added as a sibling of name
        assert_eq!(
            out,
            vec![json!({"id": 1, "user": {"name": "A", "items_x": 1}})]
        );
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_collision_errors() {
        let stages = compile(&[explode("items")]);
        let err = apply_stages(
            json!({"id": 1, "items_sku": "X", "items": [{"sku": "A"}]}),
            &stages,
        )
        .expect_err("collision on items_sku");
        assert!(format!("{err}").contains("items_sku"));
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_on_missing_passthrough_default() {
        let stages = compile(&[explode("items")]);
        // missing
        assert_eq!(
            apply_stages(json!({"id": 1}), &stages).unwrap(),
            vec![json!({"id": 1})]
        );
        // null
        assert_eq!(
            apply_stages(json!({"id": 1, "items": null}), &stages).unwrap(),
            vec![json!({"id": 1, "items": null})]
        );
        // non-array
        assert_eq!(
            apply_stages(json!({"id": 1, "items": "scalar"}), &stages).unwrap(),
            vec![json!({"id": 1, "items": "scalar"})]
        );
        // empty array
        assert_eq!(
            apply_stages(json!({"id": 1, "items": []}), &stages).unwrap(),
            vec![json!({"id": 1, "items": []})]
        );
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_on_missing_drop() {
        let stages = compile(&[TransformStage::Explode(ExplodeSpec {
            path: "items".to_owned(),
            prefix: None,
            separator: "_".to_owned(),
            on_missing: OnMissing::Drop,
        })]);
        assert_eq!(
            apply_stages(json!({"id": 1}), &stages).unwrap(),
            Vec::<Value>::new()
        );
        assert_eq!(
            apply_stages(json!({"id": 1, "items": []}), &stages).unwrap(),
            Vec::<Value>::new()
        );
        assert_eq!(
            apply_stages(json!({"id": 1, "items": null}), &stages).unwrap(),
            Vec::<Value>::new()
        );
        assert_eq!(
            apply_stages(json!({"id": 1, "items": "scalar"}), &stages).unwrap(),
            Vec::<Value>::new()
        );
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_on_missing_error() {
        let stages = compile(&[TransformStage::Explode(ExplodeSpec {
            path: "items".to_owned(),
            prefix: None,
            separator: "_".to_owned(),
            on_missing: OnMissing::Error,
        })]);
        let err = apply_stages(json!({"id": 1}), &stages).expect_err("missing → error");
        assert!(format!("{err}").contains("items"));
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_compile_rejects_bad_path() {
        let err = compile_stage(&TransformStage::Explode(ExplodeSpec {
            path: "$..items".to_owned(),
            prefix: None,
            separator: "_".to_owned(),
            on_missing: OnMissing::Passthrough,
        }))
        .expect_err("recursive descent");
        assert!(matches!(err, FaucetError::Transform(_)));
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn explode_default_prefix_for_nested_path_is_last_segment() {
        let stages = compile(&[explode("$.user.items")]);
        let out = apply_stages(json!({"user": {"items": [{"id": 1}]}}), &stages).unwrap();
        assert_eq!(out, vec![json!({"user": {"items_id": 1}})]);
    }

    #[cfg(all(feature = "transform-filter", feature = "transform-explode"))]
    #[test]
    fn filter_then_explode_filters_parents() {
        // filter drops the deleted parent before explosion happens.
        let stages = compile(&[
            filter("deleted", FilterOp::Ne, Some(json!(true))),
            explode("items"),
        ]);
        let parent = json!({"id": 1, "deleted": true, "items": [{"sku": "A"}]});
        assert_eq!(apply_stages(parent, &stages).unwrap(), Vec::<Value>::new());

        let kept = json!({"id": 2, "deleted": false, "items": [{"sku": "B"}]});
        let out = apply_stages(kept, &stages).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["items_sku"], json!("B"));
    }

    #[cfg(all(feature = "transform-filter", feature = "transform-explode"))]
    #[test]
    fn explode_then_filter_filters_children() {
        // explode first, then filter dropping certain children.
        let stages = compile(&[
            explode("items"),
            filter("items_status", FilterOp::Eq, Some(json!("active"))),
        ]);
        let rec = json!({
            "id": 1,
            "items": [
                {"id": 10, "status": "active"},
                {"id": 11, "status": "archived"},
                {"id": 12, "status": "active"},
            ]
        });
        let out = apply_stages(rec, &stages).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0]["items_id"], json!(10));
        assert_eq!(out[1]["items_id"], json!(12));
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn nested_explodes_multiply() {
        let stages = compile(&[explode("orders"), explode("orders_items")]);
        let rec = json!({
            "customer": "A",
            "orders": [
                {"id": 1, "items": [{"sku": "X"}, {"sku": "Y"}]},
                {"id": 2, "items": [{"sku": "Z"}]},
            ]
        });
        let out = apply_stages(rec, &stages).unwrap();
        assert_eq!(out.len(), 3);
    }

    // ── PageFn ──

    fn page_count_stage() -> CompiledStage {
        // Collapse the whole page into a single {"n": <count>} record.
        CompiledStage::PageFn(Arc::new(|recs: Vec<Value>| {
            Ok(vec![json!({ "n": recs.len() })])
        }))
    }

    #[test]
    fn page_fn_sees_whole_page() {
        let out = apply_stages_to_page(
            vec![json!({"a": 1}), json!({"a": 2}), json!({"a": 3})],
            &[page_count_stage()],
        )
        .unwrap();
        assert_eq!(out, vec![json!({"n": 3})]);
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn page_fn_interleaves_with_per_record_stages() {
        // filter (drop a==2) → page-count → (map identity). Count must see 2 rows.
        let compiled = compile(&[TransformStage::Filter(FilterSpec {
            path: "a".into(),
            op: FilterOp::Ne,
            value: Some(json!(2)),
        })]);
        let mut stages = compiled;
        stages.push(page_count_stage());
        let out = apply_stages_to_page(
            vec![json!({"a": 1}), json!({"a": 2}), json!({"a": 3})],
            &stages,
        )
        .unwrap();
        assert_eq!(out, vec![json!({"n": 2})]);
    }

    #[test]
    fn page_fn_only_per_record_path_matches_flat_map() {
        // A page of per-record stages routes identically through both runners.
        let compiled = compile(&[TransformStage::Map(RecordTransform::custom(
            |_| json!({"foo_bar": 1}),
        ))]);
        let page = vec![json!({"FooBar": 1}), json!({"BazQux": 2})];
        let via_page = apply_stages_to_page(page.clone(), &compiled).unwrap();
        let mut via_record = Vec::new();
        for r in page {
            via_record.extend(apply_stages(r, &compiled).unwrap());
        }
        assert_eq!(via_page, via_record);
    }

    #[test]
    fn page_fn_error_propagates() {
        let boom: CompiledStage =
            CompiledStage::PageFn(Arc::new(|_| Err(FaucetError::Transform("boom".into()))));
        let err = apply_stages_to_page(vec![json!({})], &[boom]).unwrap_err();
        assert!(matches!(err, FaucetError::Transform(m) if m == "boom"));
    }

    #[test]
    fn page_fn_in_per_record_context_errors() {
        let err = apply_stages(json!({"a": 1}), &[page_count_stage()]).unwrap_err();
        assert!(matches!(err, FaucetError::Transform(_)));
        assert!(format!("{err}").contains("per-record"));
    }

    #[test]
    fn page_fn_handles_empty_page() {
        // An empty page through page_count_stage yields vec![{"n": 0}] — no panic,
        // no error, and the PageFn closure correctly observes a zero-length slice.
        let out = apply_stages_to_page(vec![], &[page_count_stage()]).unwrap();
        assert_eq!(out, vec![json!({"n": 0})]);
    }

    // ── Debug formatting for the stage enums ───────────────────────────────────

    #[test]
    fn debug_transform_stage_all_variants() {
        assert_eq!(
            format!("{:?}", TransformStage::Custom(Arc::new(|v| vec![v]))),
            "Custom(<fn>)"
        );
        assert_eq!(
            format!("{:?}", TransformStage::PageFn(Arc::new(Ok))),
            "PageFn(<fn>)"
        );
        let dbg = format!(
            "{:?}",
            TransformStage::Map(RecordTransform::custom(|_| json!({"foo_bar": 1})))
        );
        assert!(dbg.starts_with("Map"), "{dbg}");

        #[cfg(feature = "transform-filter")]
        {
            let dbg = format!(
                "{:?}",
                TransformStage::Filter(FilterSpec {
                    path: "a".into(),
                    op: FilterOp::Exists,
                    value: None,
                })
            );
            assert!(dbg.starts_with("Filter"), "{dbg}");
        }
        #[cfg(feature = "transform-explode")]
        {
            let dbg = format!("{:?}", explode("items"));
            assert!(dbg.starts_with("Explode"), "{dbg}");
        }
    }

    #[test]
    fn debug_compiled_stage_all_variants() {
        assert_eq!(
            format!("{:?}", CompiledStage::Custom(Arc::new(|v| vec![v]))),
            "Custom(<fn>)"
        );
        assert_eq!(
            format!("{:?}", CompiledStage::PageFn(Arc::new(Ok))),
            "PageFn(<fn>)"
        );
        let map = compile(&[TransformStage::Map(RecordTransform::custom(
            |_| json!({"foo_bar": 1}),
        ))]);
        assert_eq!(format!("{:?}", map[0]), "Map(<compiled>)");

        #[cfg(feature = "transform-filter")]
        {
            let filter = compile(&[filter("a", FilterOp::Exists, None)]);
            let dbg = format!("{:?}", filter[0]);
            assert!(dbg.starts_with("Filter"), "{dbg}");
        }
        #[cfg(feature = "transform-explode")]
        {
            let exploded = compile(&[explode("items")]);
            let dbg = format!("{:?}", exploded[0]);
            assert!(dbg.starts_with("Explode"), "{dbg}");
        }
    }

    // ── Clone for the stage enums ──────────────────────────────────────────────

    #[test]
    fn clone_transform_stage_all_variants() {
        #[cfg_attr(
            not(any(feature = "transform-filter", feature = "transform-explode")),
            allow(unused_mut)
        )]
        let mut stages: Vec<TransformStage> = vec![
            TransformStage::Map(RecordTransform::custom(|_| json!({"foo_bar": 1}))),
            TransformStage::Custom(Arc::new(|v| vec![v])),
            TransformStage::PageFn(Arc::new(Ok)),
        ];
        #[cfg(feature = "transform-filter")]
        stages.push(filter("a", FilterOp::Exists, None));
        #[cfg(feature = "transform-explode")]
        stages.push(explode("items"));

        for s in &stages {
            let cloned = s.clone();
            // Both compile cleanly — proving the clone produced a usable stage.
            compile_stage(&cloned).expect("cloned stage compiles");
        }

        // Clone of Custom preserves behaviour (refcount bump, same closure).
        let custom = TransformStage::Custom(Arc::new(|v| vec![v.clone(), v]));
        // Clone the stage (the behaviour under test), then compile the clone.
        let cloned = custom.clone();
        let compiled_clone = compile(&[cloned]);
        assert_eq!(
            apply_stages(json!({"x": 1}), &compiled_clone)
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn clone_compiled_stage_all_variants() {
        #[cfg_attr(
            not(any(feature = "transform-filter", feature = "transform-explode")),
            allow(unused_mut)
        )]
        let mut specs: Vec<TransformStage> = vec![
            TransformStage::Map(RecordTransform::custom(|_| json!({"foo_bar": 1}))),
            TransformStage::Custom(Arc::new(|v| vec![v])),
            TransformStage::PageFn(Arc::new(Ok)),
        ];
        #[cfg(feature = "transform-filter")]
        specs.push(filter("status", FilterOp::Eq, Some(json!("active"))));
        #[cfg(feature = "transform-explode")]
        specs.push(explode("items"));

        let original = compile(&specs);
        let cloned: Vec<CompiledStage> = original.to_vec();
        assert_eq!(original.len(), cloned.len());
        // Confirm a cloned Map stage still transforms identically.
        let out = apply_stages(json!({"FooBar": 1}), std::slice::from_ref(&cloned[0])).unwrap();
        assert_eq!(out, vec![json!({"foo_bar": 1})]);
    }

    #[cfg(feature = "transform-filter")]
    #[test]
    fn clone_compiled_filter_preserves_predicate() {
        let original = compile(&[filter("status", FilterOp::Eq, Some(json!("active")))]);
        let cloned = vec![original[0].clone()];
        assert_eq!(
            apply_stages(json!({"status": "active"}), &cloned).unwrap(),
            vec![json!({"status": "active"})]
        );
        assert_eq!(
            apply_stages(json!({"status": "x"}), &cloned).unwrap(),
            Vec::<Value>::new()
        );
    }

    #[cfg(feature = "transform-explode")]
    #[test]
    fn clone_compiled_explode_preserves_behaviour() {
        let original = compile(&[explode("items")]);
        let cloned = vec![original[0].clone()];
        let out = apply_stages(json!({"id": 1, "items": [{"sku": "A"}]}), &cloned).unwrap();
        assert_eq!(out, vec![json!({"id": 1, "items_sku": "A"})]);
    }

    // ── compile_stage: Custom / PageFn pass-through ────────────────────────────

    #[test]
    fn compile_stage_custom_and_page_fn() {
        let custom =
            compile_stage(&TransformStage::Custom(Arc::new(|v| vec![v]))).expect("custom compiles");
        assert!(matches!(custom, CompiledStage::Custom(_)));
        let page = compile_stage(&TransformStage::PageFn(Arc::new(Ok))).expect("page fn compiles");
        assert!(matches!(page, CompiledStage::PageFn(_)));
    }

    // ── FilterOp Display ───────────────────────────────────────────────────────

    #[cfg(feature = "transform-filter")]
    #[test]
    fn filter_op_display_strings() {
        assert_eq!(FilterOp::Eq.to_string(), "eq");
        assert_eq!(FilterOp::Ne.to_string(), "ne");
        assert_eq!(FilterOp::Exists.to_string(), "exists");
        assert_eq!(FilterOp::In.to_string(), "in");
        assert_eq!(FilterOp::NotIn.to_string(), "not_in");
    }

    // ── CompiledPath::compile error branches ───────────────────────────────────

    #[test]
    fn path_empty_segment_after_dot_errors() {
        // "$.a." leaves a trailing empty identifier.
        let err = CompiledPath::compile("$.a.").expect_err("trailing dot");
        assert!(matches!(err, FaucetError::Transform(_)));
        assert!(format!("{err}").contains("empty segment after"), "{err}");
    }

    #[test]
    fn path_unterminated_bracket_errors() {
        let err = CompiledPath::compile("$[").expect_err("dangling open bracket");
        assert!(format!("{err}").contains("unterminated bracket"), "{err}");
    }

    #[test]
    fn path_bracket_requires_quoted_key_errors() {
        // `[0]` — numeric index isn't supported in the v1 subset.
        let err = CompiledPath::compile("$[0]").expect_err("unquoted bracket key");
        assert!(format!("{err}").contains("requires a quoted key"), "{err}");
    }

    #[test]
    fn path_unterminated_quoted_key_errors() {
        let err = CompiledPath::compile("$['oops").expect_err("missing closing quote");
        assert!(
            format!("{err}").contains("unterminated quoted key"),
            "{err}"
        );
    }

    #[test]
    fn path_missing_closing_bracket_errors() {
        // Quote closes but the `]` is missing.
        let err = CompiledPath::compile("$['key'").expect_err("missing closing bracket");
        assert!(
            format!("{err}").contains("expected ']' after quoted key"),
            "{err}"
        );
    }

    #[test]
    fn path_unexpected_character_errors() {
        // After `$`, a char that's neither `.` nor `[` is rejected.
        let err = CompiledPath::compile("$x").expect_err("unexpected char");
        assert!(format!("{err}").contains("unexpected character"), "{err}");
    }

    #[test]
    fn path_empty_must_address_a_key_errors() {
        // A bare `$` parses to zero segments.
        let err = CompiledPath::compile("$").expect_err("bare root has no key");
        assert!(
            format!("{err}").contains("empty (must address a key)"),
            "{err}"
        );
    }

    #[test]
    fn path_bracket_wildcard_and_filter_rejected() {
        // `[*]` and `[?...]` are caught as v1-syntax errors at the bracket layer.
        for p in &["$[*]", "$[?(@.x)]"] {
            let err = CompiledPath::compile(p).expect_err(p);
            assert!(
                format!("{err}").contains("not allowed")
                    || format!("{err}").contains("single-node"),
                "{p} → {err}"
            );
        }
    }

    // ── resolve_segments_mut branches ──────────────────────────────────────────

    #[test]
    fn resolve_segments_mut_returns_object_container() {
        let p = CompiledPath::compile("$.user").unwrap();
        let mut rec = json!({"user": {"name": "A"}});
        let map = CompiledPath::resolve_segments_mut(&mut rec, p.segments())
            .unwrap()
            .expect("user is an object container");
        map.insert("added".into(), json!(1));
        assert_eq!(rec, json!({"user": {"name": "A", "added": 1}}));
    }

    #[test]
    fn resolve_segments_mut_missing_intermediate_is_none() {
        let p = CompiledPath::compile("$.user.profile").unwrap();
        let mut rec = json!({"other": 1});
        let result = CompiledPath::resolve_segments_mut(&mut rec, p.segments()).unwrap();
        assert!(result.is_none(), "missing intermediate key → None");
    }

    #[test]
    fn resolve_segments_mut_through_non_object_is_none() {
        // Walking into a scalar mid-path yields None.
        let p = CompiledPath::compile("$.user.profile").unwrap();
        let mut rec = json!({"user": 5});
        let result = CompiledPath::resolve_segments_mut(&mut rec, p.segments()).unwrap();
        assert!(result.is_none(), "non-object intermediate → None");
    }

    #[test]
    fn resolve_segments_mut_leaf_non_object_is_none() {
        // The final value exists but isn't an object container.
        let p = CompiledPath::compile("$.name").unwrap();
        let mut rec = json!({"name": "scalar"});
        let result = CompiledPath::resolve_segments_mut(&mut rec, p.segments()).unwrap();
        assert!(result.is_none(), "scalar leaf is not an object container");
    }

    // ── CdcUnwrap ──

    #[test]
    fn cdc_default_marker_field_is_pinned() {
        // A sink's `delete_marker.field` is configured against this literal, so
        // moving it would make every existing CDC → upsert config stamp a
        // marker the sink no longer looks for.
        assert_eq!(CDC_DEFAULT_MARKER_FIELD, "__op");
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_spec_default_marker_uses_the_constant() {
        assert_eq!(
            CdcUnwrapSpec::default().marker_field,
            CDC_DEFAULT_MARKER_FIELD
        );
        // An omitted `marker_field` must land on the same value as the `Default`
        // impl — the serde path is the one real configs take.
        let decoded: CdcUnwrapSpec = serde_json::from_value(json!({})).unwrap();
        assert_eq!(decoded.marker_field, CDC_DEFAULT_MARKER_FIELD);
    }

    /// Pins the documented `delete_ops` default: the short code emitted by
    /// `mysql-cdc` / `mongodb-cdc` / `mssql-cdc` and the long one emitted by
    /// `postgres-cdc`, and nothing else.
    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_default_delete_ops_match_the_doc() {
        assert_eq!(CdcUnwrapSpec::default().delete_ops, vec!["d", "delete"]);
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    fn cdc_unwrap_default() -> TransformStage {
        TransformStage::CdcUnwrap(CdcUnwrapSpec::default())
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_postgres_insert_emits_after_with_marker() {
        let stages = compile(&[cdc_unwrap_default()]);
        let env = json!({"op": "insert", "before": null, "after": {"id": 1, "name": "a"}});
        let out = apply_stages(env, &stages).unwrap();
        assert_eq!(out, vec![json!({"id": 1, "name": "a", "__op": "u"})]);
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_mysql_short_ops() {
        let stages = compile(&[cdc_unwrap_default()]);
        let c = apply_stages(json!({"op": "c", "after": {"id": 1}}), &stages).unwrap();
        assert_eq!(c, vec![json!({"id": 1, "__op": "u"})]);
        let d = apply_stages(
            json!({"op": "d", "before": {"id": 2, "name": "x"}, "after": null}),
            &stages,
        )
        .unwrap();
        assert_eq!(d, vec![json!({"id": 2, "name": "x", "__op": "d"})]);
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_mongo_delete_uses_document_key() {
        let stages = compile(&[cdc_unwrap_default()]);
        let env = json!({"op": "d", "before": null, "after": null, "document_key": {"_id": "abc"}});
        let out = apply_stages(env, &stages).unwrap();
        assert_eq!(out, vec![json!({"_id": "abc", "__op": "d"})]);
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_mongo_replace_op_is_upsert() {
        let stages = compile(&[cdc_unwrap_default()]);
        let out = apply_stages(json!({"op": "r", "after": {"_id": "x", "v": 1}}), &stages).unwrap();
        assert_eq!(out, vec![json!({"_id": "x", "v": 1, "__op": "u"})]);
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_drops_ddl_and_truncate() {
        let stages = compile(&[cdc_unwrap_default()]);
        assert!(
            apply_stages(json!({"op": "ddl", "statement": "ALTER ..."}), &stages)
                .unwrap()
                .is_empty()
        );
        assert!(
            apply_stages(json!({"op": "truncate"}), &stages)
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    /// #670 L27 — the unchanged-TOAST marker is envelope metadata, so it must
    /// not survive into the flattened row. Left in, an upsert sink tries to
    /// write a literal `__unchanged_toast__` column.
    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_strips_the_unchanged_toast_marker() {
        let spec = CdcUnwrapSpec {
            on_partial_row: CdcPartialRow::Pass,
            ..CdcUnwrapSpec::default()
        };
        let stages = vec![compile_stage(&TransformStage::CdcUnwrap(spec)).unwrap()];
        let env = json!({
            "op": "update",
            "after": { "id": 1, "name": "a", CDC_UNCHANGED_TOAST_FIELD: ["blob"] },
        });
        let out = apply_stages(env, &stages).unwrap();
        assert_eq!(out.len(), 1);
        let row = out[0].as_object().unwrap();
        assert!(
            !row.contains_key(CDC_UNCHANGED_TOAST_FIELD),
            "the marker must not reach the sink: {row:?}"
        );
        // The real columns and the op marker survive.
        assert_eq!(row["id"], json!(1));
        assert_eq!(row["name"], json!("a"));
        assert_eq!(row[CDC_DEFAULT_MARKER_FIELD], json!("u"));
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_refuses_an_update_missing_an_unchanged_toast_value() {
        let stages =
            vec![compile_stage(&TransformStage::CdcUnwrap(CdcUnwrapSpec::default())).unwrap()];
        let env = json!({
            "op": "update", "schema": "public", "table": "docs", "before": null,
            "after": { "id": 1, "title": "x", CDC_UNCHANGED_TOAST_FIELD: ["body"] },
        });
        let err = apply_stages(env, &stages).unwrap_err().to_string();
        assert!(err.contains("public.docs"), "{err}");
        assert!(err.contains("body"), "{err}");
        assert!(err.contains("REPLICA IDENTITY FULL"), "{err}");
        assert!(
            err.contains("for one run") && err.contains("resnapshotting"),
            "the message names how to get past an already-captured change: {err}"
        );

        let bare = json!({
            "op": "update", "table": "docs",
            "after": { "id": 1, CDC_UNCHANGED_TOAST_FIELD: ["body"] },
        });
        let err = apply_stages(bare, &stages).unwrap_err().to_string();
        assert!(err.contains(" on docs "), "{err}");
        let nameless =
            json!({"op": "update", "after": { "id": 1, CDC_UNCHANGED_TOAST_FIELD: ["body"] }});
        assert!(apply_stages(nameless, &stages).is_err());
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_fills_unchanged_toast_values_from_the_before_image() {
        let stages =
            vec![compile_stage(&TransformStage::CdcUnwrap(CdcUnwrapSpec::default())).unwrap()];
        let env = json!({
            "op": "update",
            "before": { "id": 1, "title": "old", "body": "big" },
            "after": { "id": 1, "title": "new", CDC_UNCHANGED_TOAST_FIELD: ["body"] },
        });
        let out = apply_stages(env, &stages).unwrap();
        assert_eq!(
            out,
            vec![json!({"id": 1, "title": "new", "body": "big", "__op": "u"})]
        );
    }

    /// Deletes take the `before` image, which carries the marker too.
    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_strips_the_marker_from_a_delete_image_too() {
        let stages =
            vec![compile_stage(&TransformStage::CdcUnwrap(CdcUnwrapSpec::default())).unwrap()];
        let env = json!({
            "op": "delete",
            "before": { "id": 7, CDC_UNCHANGED_TOAST_FIELD: ["blob"] },
        });
        let out = apply_stages(env, &stages).unwrap();
        let row = out[0].as_object().unwrap();
        assert!(!row.contains_key(CDC_UNCHANGED_TOAST_FIELD));
        assert_eq!(row[CDC_DEFAULT_MARKER_FIELD], json!("d"));
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_deletes_the_old_key_when_an_update_moves_it() {
        let spec: CdcUnwrapSpec = serde_json::from_value(json!({"key": ["id"]})).unwrap();
        let stages = compile(&[TransformStage::CdcUnwrap(spec)]);
        let moved = json!({"op": "u", "before": {"id": 1, "v": "a"}, "after": {"id": 2, "v": "a"}});
        let out = apply_stages(moved.clone(), &stages).unwrap();
        assert_eq!(
            out,
            vec![
                json!({"id": 1, CDC_DEFAULT_MARKER_FIELD: "d"}),
                json!({"id": 2, "v": "a", CDC_DEFAULT_MARKER_FIELD: "u"}),
            ]
        );
        let same = json!({"op": "u", "before": {"id": 2, "v": "a"}, "after": {"id": 2, "v": "b"}});
        assert_eq!(apply_stages(same, &stages).unwrap().len(), 1);
        let no_before = json!({"op": "u", "before": null, "after": {"id": 2}});
        assert_eq!(apply_stages(no_before, &stages).unwrap().len(), 1);
        let partial_before = json!({"op": "u", "before": {"v": "a"}, "after": {"id": 2}});
        assert_eq!(apply_stages(partial_before, &stages).unwrap().len(), 1);
        let keyless = compile(&[cdc_unwrap_default()]);
        assert_eq!(apply_stages(moved, &keyless).unwrap().len(), 1);
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_an_event_without_a_row_image_fails_by_default() {
        let stages = compile(&[cdc_unwrap_default()]);
        let err = apply_stages(json!({"op": "u", "after": null}), &stages).unwrap_err();
        assert!(
            err.to_string().contains("full_document: update_lookup"),
            "{err}"
        );
        let err = apply_stages(json!({"op": "insert"}), &stages).unwrap_err();
        assert!(err.to_string().contains("on_missing_image"), "{err}");
        let err = apply_stages(json!({"op": "d", "before": null}), &stages).unwrap_err();
        assert!(err.to_string().contains("delete event"), "{err}");
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_drops_an_event_without_a_row_image_only_when_asked() {
        let spec: CdcUnwrapSpec =
            serde_json::from_value(json!({"on_missing_image": "drop"})).unwrap();
        assert_eq!(spec.on_missing_image, CdcMissingImage::Drop);
        let stages = compile(&[TransformStage::CdcUnwrap(spec)]);
        assert!(
            apply_stages(json!({"op": "insert", "after": null}), &stages)
                .unwrap()
                .is_empty()
        );
        assert!(
            apply_stages(json!({"op": "d"}), &stages)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            serde_json::from_value::<CdcUnwrapSpec>(json!({}))
                .unwrap()
                .on_missing_image,
            CdcMissingImage::Fail
        );
    }

    #[cfg(feature = "transform-cdc-unwrap")]
    #[test]
    fn cdc_unwrap_update_ops_emit_after_as_upsert() {
        let stages = compile(&[cdc_unwrap_default()]);
        // postgres-cdc long form: update uses the `after` image, not `before`.
        let pg = apply_stages(
            json!({"op": "update", "before": {"id": 1, "v": "old"}, "after": {"id": 1, "v": "new"}}),
            &stages,
        ).unwrap();
        assert_eq!(pg, vec![json!({"id": 1, "v": "new", "__op": "u"})]);
        // mysql/mongo short form.
        let my = apply_stages(json!({"op": "u", "after": {"id": 2, "v": 9}}), &stages).unwrap();
        assert_eq!(my, vec![json!({"id": 2, "v": 9, "__op": "u"})]);
    }

    #[cfg(feature = "transform-unpivot")]
    fn unpivot(spec: UnpivotSpec) -> Vec<CompiledStage> {
        vec![compile_stage(&spec.into_stage().unwrap()).unwrap()]
    }

    #[cfg(feature = "transform-unpivot")]
    fn upspec(id: &[&str], from: Option<&str>, cols: &[&str]) -> UnpivotSpec {
        UnpivotSpec {
            id_fields: id.iter().map(|s| s.to_string()).collect(),
            key_name: "k".into(),
            value_name: "v".into(),
            columns: cols.iter().map(|s| s.to_string()).collect(),
            from: from.map(String::from),
            drop_nulls: false,
            drop_if_empty: false,
        }
    }

    #[cfg(feature = "transform-unpivot")]
    #[test]
    fn unpivot_wide_all_non_id_columns() {
        let out = apply_stages(
            json!({"id": 7, "jan": 10, "feb": 20}),
            &unpivot(upspec(&["id"], None, &[])),
        )
        .unwrap();
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|r| r["id"] == json!(7)));
        let jan = out.iter().find(|r| r["k"] == json!("jan")).unwrap();
        assert_eq!(jan["v"], json!(10));
    }

    #[cfg(feature = "transform-unpivot")]
    #[test]
    fn unpivot_map_form_expands_object_entries() {
        let out = apply_stages(
            json!({"report_id": "r1", "cells": {"a": 1, "b": 2}}),
            &unpivot(upspec(&["report_id"], Some("cells"), &[])),
        )
        .unwrap();
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|r| r["report_id"] == json!("r1")));
    }

    #[cfg(feature = "transform-unpivot")]
    #[test]
    fn unpivot_selected_columns_and_drop_nulls() {
        let mut spec = upspec(&["id"], None, &["a", "b"]);
        spec.drop_nulls = true;
        let out =
            apply_stages(json!({"id": 1, "a": 5, "b": null, "c": 9}), &unpivot(spec)).unwrap();
        // only `a` emitted: `b` is null-dropped, `c` is not selected.
        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["k"], json!("a"));
        assert_eq!(out[0]["v"], json!(5));
    }

    #[cfg(feature = "transform-unpivot")]
    #[test]
    fn unpivot_empty_passes_record_through() {
        let out = apply_stages(
            json!({"id": 1}),
            &unpivot(upspec(&["id"], Some("missing"), &[])),
        )
        .unwrap();
        assert_eq!(out, vec![json!({"id": 1})]); // passthrough, never silently dropped
    }

    #[cfg(feature = "transform-unpivot")]
    #[test]
    fn unpivot_empty_key_name_rejected() {
        let mut spec = upspec(&[], None, &[]);
        spec.key_name = String::new();
        assert!(spec.into_stage().is_err());
        // `compile()` rejects it the same way.
        let mut spec2 = upspec(&[], None, &[]);
        spec2.key_name = String::new();
        assert!(spec2.compile().is_err());
    }

    #[cfg(feature = "transform-unpivot")]
    #[test]
    fn unpivot_refuses_name_collisions() {
        let mut same = upspec(&[], None, &[]);
        same.value_name = "k".into();
        assert!(
            same.compile()
                .unwrap_err()
                .to_string()
                .contains("equals value_name")
        );
        let mut key_id = upspec(&["k"], None, &[]);
        assert!(
            key_id
                .compile()
                .unwrap_err()
                .to_string()
                .contains("also an id_field")
        );
        key_id = upspec(&["v"], None, &[]);
        assert!(
            key_id
                .compile()
                .unwrap_err()
                .to_string()
                .contains("also an id_field")
        );
        // An explicit column list that overlaps the ids is allowed: the id is kept.
        assert!(upspec(&["a"], None, &["a", "b"]).compile().is_ok());
    }

    #[cfg(feature = "transform-unpivot")]
    #[test]
    fn unpivot_non_object_passes_through() {
        // A scalar (non-object) record is emitted unchanged, never dropped.
        let out = apply_stages(json!("scalar"), &unpivot(upspec(&["id"], None, &[]))).unwrap();
        assert_eq!(out, vec![json!("scalar")]);
    }

    #[cfg(feature = "transform-unpivot")]
    #[test]
    fn unpivot_spec_and_compiled_debug_and_clone() {
        let spec = upspec(&["id"], None, &["a", "b"]);
        assert!(format!("{spec:?}").contains("UnpivotSpec"));
        let _ = spec.clone();
        let compiled = spec.compile().unwrap();
        assert!(format!("{compiled:?}").contains("CompiledUnpivot"));
        let _ = compiled.clone();
    }

    #[test]
    fn in_place_blocking_is_unavailable_outside_a_runtime() {
        assert!(!in_place_blocking_available());
        assert_eq!(run_in_place(|| 3), 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn in_place_blocking_is_unavailable_on_a_current_thread_runtime() {
        assert!(!in_place_blocking_available());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn in_place_blocking_runs_borrowing_work_on_a_multi_thread_runtime() {
        assert!(in_place_blocking_available());
        let data = [1, 2, 3];
        let sum = run_in_place(|| data.iter().sum::<i32>());
        assert_eq!(sum, 6);
    }
}
