//! Incremental replication support.

use crate::error::FaucetError;
use chrono::{DateTime, NaiveDate, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cmp::Ordering;

pub mod cursor;
mod pass;

pub use pass::{PassEnd, ResumeRules, Truncation, bookmark_after_pass};

/// Determines how records are replicated from the source.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type")]
pub enum ReplicationMethod {
    /// All records are fetched on every run (default).
    #[default]
    FullTable,
    /// Only records where the `replication_key` field is strictly greater than
    /// the stored bookmark (`start_replication_value`) are kept.
    Incremental,
}

/// What to do with a record whose replication key is missing or `null` (#747).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum OnMissingKey {
    /// Keep the record, count it, and warn (default): dropping it would be
    /// silent data loss.
    #[default]
    Keep,
    /// Drop the record (counted and warned, never silent).
    Drop,
    /// Fail the run.
    Fail,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum KeyForm {
    TopLevel,
    DotPath(Vec<String>),
    Pointer,
}

/// A compiled replication key: a top-level field name, a dot path
/// (`fields.updated`, numeric segments index arrays), or an RFC 6901 JSON
/// Pointer (`/fields/updated`, for field names that contain a dot) (#747).
///
/// A dot path first tries the whole string as a literal top-level field, so a
/// flat column literally named `Account.LastModifiedDate` (a CSV header) still
/// resolves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationKey {
    raw: String,
    form: KeyForm,
}

impl ReplicationKey {
    /// Parse a user-facing key (see the type docs for the accepted forms).
    pub fn parse(raw: &str) -> Result<Self, FaucetError> {
        if raw.trim().is_empty() {
            return Err(FaucetError::Config(
                "replication_key must not be empty".to_owned(),
            ));
        }
        if raw.starts_with('/') {
            return Ok(Self {
                raw: raw.to_owned(),
                form: KeyForm::Pointer,
            });
        }
        if !raw.contains('.') {
            return Ok(Self::top_level(raw));
        }
        let segments: Vec<String> = raw.split('.').map(str::to_owned).collect();
        if segments.iter().any(String::is_empty) {
            return Err(FaucetError::Config(format!(
                "replication_key '{raw}': empty path segment (use the JSON Pointer form \
                 `/a/b` for field names that contain dots)"
            )));
        }
        Ok(Self {
            raw: raw.to_owned(),
            form: KeyForm::DotPath(segments),
        })
    }

    /// A literal top-level field name, never interpreted as a path.
    pub fn top_level(name: &str) -> Self {
        Self {
            raw: name.to_owned(),
            form: KeyForm::TopLevel,
        }
    }

    /// The key as configured.
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// Whether the key is a JSON Pointer (`/a/b`).
    pub fn is_pointer(&self) -> bool {
        self.form == KeyForm::Pointer
    }

    /// Whether the key addresses a nested value (dot path or pointer).
    pub fn is_nested(&self) -> bool {
        self.form != KeyForm::TopLevel
    }

    /// Resolve the key against one record.
    pub fn resolve<'a>(&self, record: &'a Value) -> Option<&'a Value> {
        match &self.form {
            KeyForm::TopLevel => record.get(&self.raw),
            KeyForm::Pointer => record.pointer(&self.raw),
            KeyForm::DotPath(segments) => {
                if let Some(v) = record.get(&self.raw) {
                    return Some(v);
                }
                segments.iter().try_fold(record, |cur, seg| match cur {
                    Value::Object(m) => m.get(seg),
                    Value::Array(a) => seg.parse::<usize>().ok().and_then(|i| a.get(i)),
                    _ => None,
                })
            }
        }
    }

    fn resolve_present<'a>(&self, record: &'a Value) -> Option<&'a Value> {
        self.resolve(record).filter(|v| !v.is_null())
    }
}

/// The result of [`filter_incremental_path`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct IncrementalFilter {
    /// Records to write.
    pub records: Vec<Value>,
    /// Records whose key was missing or `null` (kept or dropped per policy).
    pub missing: usize,
}

/// Filter `records` to those where `key > start`, using a compiled key.
///
/// A record whose key is missing or `null` is handled per `on_missing`
/// (counted in [`IncrementalFilter::missing`] either way); a record whose key
/// has a different JSON type than `start` is kept with a warning. Returns
/// `Err` only for [`OnMissingKey::Fail`].
pub fn filter_incremental_path(
    records: Vec<Value>,
    key: &ReplicationKey,
    start: &Value,
    on_missing: OnMissingKey,
) -> Result<IncrementalFilter, FaucetError> {
    filter_path(records, key, start, on_missing, false)
}

/// [`filter_incremental_path`] keeping `key >= start`: records sharing the
/// bookmark value are re-delivered rather than lost when written after the
/// previous run read that value (at-least-once at the boundary; a keyed upsert
/// sink absorbs the repeat).
pub fn filter_incremental_path_inclusive(
    records: Vec<Value>,
    key: &ReplicationKey,
    start: &Value,
    on_missing: OnMissingKey,
) -> Result<IncrementalFilter, FaucetError> {
    filter_path(records, key, start, on_missing, true)
}

fn filter_path(
    records: Vec<Value>,
    key: &ReplicationKey,
    start: &Value,
    on_missing: OnMissingKey,
    inclusive: bool,
) -> Result<IncrementalFilter, FaucetError> {
    let mut missing = 0usize;
    let mut kept = Vec::with_capacity(records.len());
    for r in records {
        let keep = match key.resolve_present(&r) {
            None => {
                missing += 1;
                match on_missing {
                    OnMissingKey::Keep => true,
                    OnMissingKey::Drop => false,
                    OnMissingKey::Fail => {
                        return Err(FaucetError::Source(format!(
                            "incremental replication: a record lacks replication_key '{}' \
                             (on_missing_key: fail)",
                            key.as_str()
                        )));
                    }
                }
            }
            Some(v) if !comparable(v, start) => {
                tracing::warn!(
                    key = key.as_str(),
                    "incremental replication: record key type does not match the bookmark \
                     type; keeping the record to avoid silently dropping data"
                );
                true
            }
            Some(v) if inclusive => !json_gt(start, v),
            Some(v) => json_gt(v, start),
        };
        if keep {
            kept.push(r);
        }
    }
    Ok(IncrementalFilter {
        records: kept,
        missing,
    })
}

/// Filter `records` to only those where `record[key] > start`.
///
/// `key` is a literal top-level field. Values compare by what they hold (see
/// [`json_gt`]): decimal strings numerically, timestamp strings as instants,
/// integers exactly (no `f64` precision loss), floats as `f64`, other strings
/// lexicographically.
///
/// Records missing the key (or holding `null`) are **kept** and a warning is
/// logged (#747): dropping them silently is data loss. Likewise a record whose
/// key value is a *different JSON type* than `start` is kept (#78/#27).
pub fn filter_incremental(records: Vec<Value>, key: &str, start: &Value) -> Vec<Value> {
    let out = filter_incremental_path(
        records,
        &ReplicationKey::top_level(key),
        start,
        OnMissingKey::Keep,
    )
    .unwrap_or_default();
    if out.missing > 0 {
        tracing::warn!(
            key,
            missing = out.missing,
            "incremental replication: {} record(s) lacked replication_key '{key}'; kept to \
             avoid silent data loss",
            out.missing
        );
    }
    out.records
}

/// Return the maximum non-null value of `key` across all records, if any.
///
/// Values of different kinds (decimal-looking, timestamps, other text, ...) are
/// not comparable as cursors, so the maximum is taken within the most common
/// kind of the page (ties go to the lowest kind, so the result never depends on
/// row order) and the others are ignored with a warning.
pub fn max_replication_value_path<'a>(
    records: &'a [Value],
    key: &ReplicationKey,
) -> Option<&'a Value> {
    max_in_dominant_class(records.iter().filter_map(|r| key.resolve_present(r)))
}

/// Return the maximum non-null value of `record[key]` across all records, if
/// any. Values of a kind other than the page's most common one are ignored
/// with a warning (see [`max_replication_value_path`]).
pub fn max_replication_value<'a>(records: &'a [Value], key: &str) -> Option<&'a Value> {
    max_in_dominant_class(
        records
            .iter()
            .filter_map(|r| r.get(key).filter(|v| !v.is_null())),
    )
}

fn max_in_dominant_class<'a>(values: impl Iterator<Item = &'a Value>) -> Option<&'a Value> {
    let values: Vec<(Class, &Value)> = values.map(|v| (classify(v), v)).collect();
    let mut counts = [0usize; 8];
    for (c, _) in &values {
        counts[*c as usize] += 1;
    }
    let present = counts.iter().filter(|n| **n > 0).count();
    // A cursor kind (number, timestamp) outranks other text: a few malformed
    // or empty values must not take the bookmark from the real cursor values
    // by being more numerous. Within the chosen group the most common class
    // wins; a tie goes to the lowest class.
    let structured = counts
        .iter()
        .enumerate()
        .any(|(i, n)| *n > 0 && is_cursor_class(class_of(i)));
    let dominant = counts
        .iter()
        .enumerate()
        .filter(|(i, n)| **n > 0 && (!structured || is_cursor_class(class_of(*i))))
        .rev()
        .max_by_key(|(_, n)| **n)
        .map(|(i, _)| i)?;
    if present > 1 {
        tracing::warn!(
            "incremental replication: the replication_key holds values of more than one kind \
             (numbers, timestamps, other text); the bookmark follows the cursor kind and \
             the rest are re-read every run"
        );
    }
    values
        .into_iter()
        .filter(|(c, _)| *c as usize == dominant)
        .map(|(_, v)| v)
        .max_by(|a, b| json_compare(a, b))
}

/// Whether a kind is one a cursor is normally made of (a number, or a
/// timestamp) rather than free text, a flag, or a container.
fn is_cursor_class(c: Class) -> bool {
    matches!(c, Class::Numeric | Class::Zoned | Class::Naive)
}

fn class_of(i: usize) -> Class {
    match i {
        0 => Class::Null,
        1 => Class::Bool,
        2 => Class::Numeric,
        3 => Class::Zoned,
        4 => Class::Naive,
        5 => Class::Text,
        6 => Class::Array,
        _ => Class::Object,
    }
}

/// Return the larger of two replication values of one kind (see [`json_gt`]),
/// falling back to `a` on a tie. Two values of different kinds are not
/// comparable as cursors: the one of the cursor kind (number, timestamp) is
/// kept over free text, and between two such kinds the lower one, so a single
/// malformed value on a later page never takes the running bookmark and the
/// result does not depend on page order.
pub fn max_value(a: Value, b: Value) -> Value {
    let (ca, cb) = (classify(&a), classify(&b));
    if ca != cb {
        let key = |c: Class| (!is_cursor_class(c), c);
        return if key(cb) < key(ca) { b } else { a };
    }
    match json_compare(&a, &b) {
        Ordering::Less => b,
        _ => a,
    }
}

/// The bookmark after a pass that started from `seed` (a configured or stored
/// start) and observed `observed`: the larger of the two when they are the
/// same kind, otherwise the observed value. A seed is a floor the source
/// started from, not an observation: a `2024-06-01` start beside `...Z`
/// timestamps from the API must not pin the bookmark at the seed because the
/// kind order ranks it higher.
pub fn max_over_seed(seed: Value, observed: Value) -> Value {
    if comparable(&seed, &observed) {
        max_value(seed, observed)
    } else {
        observed
    }
}

/// The kind of a replication value. Only values of the same kind are compared
/// as cursors; the variant order ranks the kinds for the total order
/// [`json_compare`] gives, so the result is always deterministic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Null = 0,
    Bool = 1,
    /// A JSON number or a string holding a decimal.
    Numeric = 2,
    /// A timestamp with an offset.
    Zoned = 3,
    /// A timestamp without an offset.
    Naive = 4,
    /// Any other string.
    Text = 5,
    Array = 6,
    Object = 7,
}

fn classify(v: &Value) -> Class {
    match v {
        Value::Null => Class::Null,
        Value::Bool(_) => Class::Bool,
        Value::Number(_) => Class::Numeric,
        Value::String(s) => {
            if Decimal::parse(s).is_some() {
                Class::Numeric
            } else {
                match Instant::parse(s) {
                    Some(Instant::Zoned(_)) => Class::Zoned,
                    Some(Instant::Naive(_)) => Class::Naive,
                    None => Class::Text,
                }
            }
        }
        Value::Array(_) => Class::Array,
        Value::Object(_) => Class::Object,
    }
}

/// Exact integer view of a JSON number (`i64` or `u64`), widened to `i128` so
/// both halves of the range compare without `f64` precision loss. `None` for
/// non-integral (floating) numbers.
fn number_as_i128(n: &serde_json::Number) -> Option<i128> {
    n.as_i64()
        .map(i128::from)
        .or_else(|| n.as_u64().map(i128::from))
}

/// Whether two replication values can be ordered against each other: the same
/// kind ([`Class`]) — a number and a decimal string count as one kind (sources
/// such as Oracle emit a `NUMBER` as a number when it fits `f64` exactly and as
/// a string otherwise). A timestamp with an offset and one without are not the
/// same kind: which instant the offset-less one names is unknown. A value of
/// another kind is kept by the filter and never becomes the bookmark.
fn comparable(a: &Value, b: &Value) -> bool {
    classify(a) == classify(b)
}

/// The decimal text of a number or a decimal string.
fn numeric_text(v: &Value) -> Option<std::borrow::Cow<'_, str>> {
    match v {
        Value::Number(n) => Some(std::borrow::Cow::Owned(n.to_string())),
        Value::String(s) if Decimal::parse(s).is_some() => Some(std::borrow::Cow::Borrowed(s)),
        _ => None,
    }
}

/// An exact decimal: `0.d₁d₂… × 10^exp` with no leading or trailing zero
/// digits (`digits` empty means zero). Arbitrary length, so a DECIMAL(38)
/// cursor orders exactly.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Decimal {
    negative: bool,
    digits: Vec<u8>,
    exp: i64,
}

impl Decimal {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let s = text.trim();
        let (negative, s) = match s.as_bytes().first()? {
            b'-' => (true, &s[1..]),
            b'+' => (false, &s[1..]),
            _ => (false, s),
        };
        let (mantissa, exponent) = match s.find(['e', 'E']) {
            Some(i) => (&s[..i], s[i + 1..].parse::<i64>().ok()?),
            None => (s, 0),
        };
        let (int, frac) = match mantissa.split_once('.') {
            Some((i, f)) => (i, f),
            None => (mantissa, ""),
        };
        if int.is_empty() && frac.is_empty()
            || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let mut digits: Vec<u8> = int.bytes().chain(frac.bytes()).map(|b| b - b'0').collect();
        let mut point = i64::try_from(int.len()).ok()?;
        let leading = digits.iter().take_while(|d| **d == 0).count();
        digits.drain(..leading);
        point -= i64::try_from(leading).ok()?;
        while digits.last() == Some(&0) {
            digits.pop();
        }
        let exp = if digits.is_empty() {
            0
        } else {
            point.checked_add(exponent)?
        };
        Some(Self {
            negative: negative && !digits.is_empty(),
            digits,
            exp,
        })
    }

    /// Whether the value has no fractional part.
    #[cfg_attr(not(feature = "contract"), allow(dead_code))]
    pub(crate) fn is_integral(&self) -> bool {
        self.digits.is_empty() || self.exp >= i64::try_from(self.digits.len()).unwrap_or(i64::MAX)
    }

    fn signum(&self) -> i8 {
        match (self.digits.is_empty(), self.negative) {
            (true, _) => 0,
            (false, true) => -1,
            (false, false) => 1,
        }
    }

    fn cmp_magnitude(&self, other: &Self) -> Ordering {
        self.exp
            .cmp(&other.exp)
            .then_with(|| self.digits.cmp(&other.digits))
    }
}

impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.signum().cmp(&other.signum()) {
            Ordering::Equal => match self.signum() {
                1 => self.cmp_magnitude(other),
                -1 => other.cmp_magnitude(self),
                _ => Ordering::Equal,
            },
            unequal => unequal,
        }
    }
}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A timestamp string as an instant: RFC 3339 with an offset (a space may
/// replace the `T`), compared in UTC; or the same without an offset, compared
/// as a local date-time against another offset-less value.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Instant {
    Zoned(DateTime<Utc>),
    Naive(chrono::NaiveDateTime),
}

impl Instant {
    fn parse(text: &str) -> Option<Self> {
        let s = text.trim();
        if s.len() < 19 || !s.as_bytes()[..4].iter().all(u8::is_ascii_digit) {
            return None;
        }
        let normalized = if s.as_bytes()[10] == b' ' {
            let mut t = s.to_string();
            t.replace_range(10..11, "T");
            std::borrow::Cow::Owned(t)
        } else {
            std::borrow::Cow::Borrowed(s)
        };
        if let Ok(dt) = DateTime::parse_from_rfc3339(&normalized) {
            return Some(Self::Zoned(dt.with_timezone(&Utc)));
        }
        chrono::NaiveDateTime::parse_from_str(&normalized, "%Y-%m-%dT%H:%M:%S%.f")
            .ok()
            .map(Self::Naive)
    }
}

/// Total ordering over JSON values used for replication bookmarks: values are
/// ranked by [`Class`] first, then compared within their class.
///
/// - Numbers: compared exactly as `i128` when both are integral (so cursors
///   above 2^53 don't lose precision); otherwise as `f64`, with NaN ordered
///   last. A number against a decimal string, or two decimal strings:
///   numerically and exactly (`"99" < "100"`).
/// - Timestamps of one kind: chronologically after normalizing offsets and
///   fraction widths.
/// - Other strings: lexicographically.
/// - Bools `false < true`, arrays element-wise, objects by serialized form.
/// - Different kinds: by the kind order (decimal-like, then timestamps with an
///   offset, without, then other text), so the result is always a total order.
///   The incremental filter does not use this to drop a row of another kind
///   ([`comparable`]).
pub(crate) fn json_compare(a: &Value, b: &Value) -> Ordering {
    let (ca, cb) = (classify(a), classify(b));
    if ca != cb {
        return ca.cmp(&cb);
    }
    match (a, b) {
        (Value::Number(an), Value::Number(bn)) => match (number_as_i128(an), number_as_i128(bn)) {
            (Some(ai), Some(bi)) => ai.cmp(&bi),
            _ => {
                let af = an.as_f64().unwrap_or(f64::NAN);
                let bf = bn.as_f64().unwrap_or(f64::NAN);
                af.partial_cmp(&bf).unwrap_or_else(|| {
                    // At least one NaN — order NaN last, deterministically.
                    match (af.is_nan(), bf.is_nan()) {
                        (false, true) => Ordering::Less,
                        (true, false) => Ordering::Greater,
                        _ => Ordering::Equal,
                    }
                })
            }
        },
        (Value::Number(_) | Value::String(_), Value::Number(_) | Value::String(_))
            if ca == Class::Numeric =>
        {
            match (numeric_text(a), numeric_text(b)) {
                (Some(x), Some(y)) => match (Decimal::parse(&x), Decimal::parse(&y)) {
                    (Some(x), Some(y)) => x.cmp(&y),
                    _ => Ordering::Equal,
                },
                _ => Ordering::Equal,
            }
        }
        (Value::String(x), Value::String(y)) => match (Instant::parse(x), Instant::parse(y)) {
            (Some(i), Some(j)) if ca == Class::Zoned || ca == Class::Naive => i.cmp(&j),
            _ => x.cmp(y),
        },
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Array(x), Value::Array(y)) => {
            for (xi, yi) in x.iter().zip(y.iter()) {
                let c = json_compare(xi, yi);
                if c != Ordering::Equal {
                    return c;
                }
            }
            x.len().cmp(&y.len())
        }
        // Objects have no natural order; use the serialized form for a stable
        // total order (objects as replication keys are pathological).
        (Value::Object(_), Value::Object(_)) => a.to_string().cmp(&b.to_string()),
        _ => Ordering::Equal,
    }
}

/// Total-order "greater than" over JSON values, using the same comparison
/// [`filter_incremental`] applies to replication keys (numbers and decimal
/// strings numerically, timestamp strings chronologically, other strings
/// lexicographically). Public
/// so callers bounding a replay window (e.g. `faucet backfill --to-bookmark`)
/// compare exactly like the incremental filter does.
pub fn json_gt(a: &Value, b: &Value) -> bool {
    json_compare(a, b) == Ordering::Greater
}

// ── Server-side incremental push-down (#513) ─────────────────────────────────

/// The placeholder replaced by the formatted bookmark inside a
/// [`ReplicationBind::template`].
pub const BIND_PLACEHOLDER: &str = "${bookmark}";

/// The default bound on change records a CDC source holds for one
/// in-progress transaction (its `max_staged_records`).
pub const DEFAULT_MAX_STAGED_RECORDS: usize = 1_000_000;

/// The serde default of a CDC source's `max_staged_records`:
/// [`DEFAULT_MAX_STAGED_RECORDS`].
pub fn default_max_staged_records() -> Option<usize> {
    Some(DEFAULT_MAX_STAGED_RECORDS)
}

fn default_bind_template() -> String {
    BIND_PLACEHOLDER.to_owned()
}

/// Where a rendered bookmark is injected into the outgoing request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BindTarget {
    /// A query-string parameter (default) — e.g. `?updated_after=…`.
    #[default]
    Query,
    /// A request header — e.g. `If-Modified-Since: …`.
    Header,
    /// A field of the JSON request body (POST-search APIs): a top-level field
    /// named by `name`, or any existing location addressed by a JSON Pointer
    /// `path` (#748).
    Body,
    /// A `{name}` placeholder in the request path.
    Path,
}

/// How the bookmark value is formatted before it is substituted into the
/// [`ReplicationBind::template`].
///
/// For every non-[`Raw`](BindFormat::Raw) format the bookmark is first parsed
/// into an instant: a string is read as RFC 3339, a bare `YYYY-MM-DD` date
/// (midnight UTC), or a naive `YYYY-MM-DDTHH:MM:SS` (assumed UTC); a JSON
/// number is read as **epoch seconds**. It is then re-emitted in the target
/// representation, so `epoch_ms` ← ISO string and `iso8601` ← epoch number both
/// work. A JSON number under `epoch_s` / `epoch_ms` is taken to be in that
/// unit already and emitted as its integer value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BindFormat {
    /// Emit the scalar verbatim (string as-is, number as its decimal form).
    /// The default; no timestamp parsing.
    #[default]
    Raw,
    /// RFC 3339 / ISO-8601 UTC timestamp, e.g. `2024-06-01T00:00:00Z`.
    Iso8601,
    /// Unix epoch **seconds** (integer).
    EpochS,
    /// Unix epoch **milliseconds** (integer).
    EpochMs,
    /// Calendar date `YYYY-MM-DD` (UTC).
    Date,
}

/// The JSON type a body-target bind writes (#748).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BindValueType {
    /// A JSON string (default).
    #[default]
    String,
    /// A JSON number (e.g. an `epoch_ms` bookmark an API requires unquoted).
    Number,
}

impl BindValueType {
    /// Convert a rendered bind value into the JSON value to write.
    pub fn to_value(self, rendered: &str) -> Result<Value, FaucetError> {
        match self {
            Self::String => Ok(Value::String(rendered.to_owned())),
            Self::Number => {
                let n: Option<serde_json::Number> = rendered
                    .parse::<i64>()
                    .map(serde_json::Number::from)
                    .ok()
                    .or_else(|| rendered.parse::<u64>().ok().map(serde_json::Number::from))
                    .or_else(|| {
                        rendered
                            .parse::<f64>()
                            .ok()
                            .and_then(serde_json::Number::from_f64)
                    });
                n.map(Value::Number).ok_or_else(|| {
                    FaucetError::Source(format!(
                        "bind: rendered value '{rendered}' is not a number (value_type: number)"
                    ))
                })
            }
        }
    }
}

fn unescape_pointer_token(token: &str) -> String {
    token.replace("~1", "/").replace("~0", "~")
}

/// Write `value` into `body` at the RFC 6901 JSON Pointer `pointer` (#748).
///
/// The pointer must address an existing scalar (or `null`) — or a missing
/// final key whose parent is an existing object. Intermediate objects and
/// array elements are never created, and an object/array target is refused
/// (a bind replaces a value; it does not merge).
pub fn set_body_pointer(body: &mut Value, pointer: &str, value: Value) -> Result<(), FaucetError> {
    if !pointer.starts_with('/') {
        return Err(FaucetError::Config(format!(
            "JSON Pointer '{pointer}' must start with '/'"
        )));
    }
    if let Some(slot) = body.pointer_mut(pointer) {
        if slot.is_object() || slot.is_array() {
            return Err(FaucetError::Source(format!(
                "request body location '{pointer}' holds an object or array; a bind replaces \
                 a scalar value"
            )));
        }
        *slot = value;
        return Ok(());
    }
    let cut = pointer.rfind('/').unwrap_or(0);
    let (parent, leaf) = (&pointer[..cut], &pointer[cut + 1..]);
    let parent_value = if parent.is_empty() {
        Some(body)
    } else {
        body.pointer_mut(parent)
    };
    match parent_value {
        Some(Value::Object(map)) => {
            map.insert(unescape_pointer_token(leaf), value);
            Ok(())
        }
        _ => Err(FaucetError::Source(format!(
            "request body has no location '{pointer}' (the pointer must resolve to an \
             existing value, or to a new key of an existing object)"
        ))),
    }
}

/// Load-time check of a bind's placement: a body bind needs exactly one of
/// `name` / `path`; every other target needs `name` and refuses `path`.
pub(crate) fn validate_bind_placement(
    what: &str,
    into: BindTarget,
    name: &str,
    path: Option<&str>,
) -> Result<(), FaucetError> {
    let has_name = !name.trim().is_empty();
    match (into, path) {
        (BindTarget::Body, Some(p)) => {
            if has_name {
                return Err(FaucetError::Config(format!(
                    "{what}: set either `name` (top-level body field) or `path` (JSON Pointer), \
                     not both"
                )));
            }
            if !p.starts_with('/') || p.len() < 2 {
                return Err(FaucetError::Config(format!(
                    "{what}: `path` must be a JSON Pointer such as `/filters/0/value`, got '{p}'"
                )));
            }
            Ok(())
        }
        (_, Some(_)) => Err(FaucetError::Config(format!(
            "{what}: `path` applies only to `into: body`"
        ))),
        (BindTarget::Body, None) if !has_name => Err(FaucetError::Config(format!(
            "{what}: `into: body` needs `name` (top-level field) or `path` (JSON Pointer)"
        ))),
        (_, None) if !has_name => Err(FaucetError::Config(format!(
            "{what}: `name` must not be empty"
        ))),
        _ => Ok(()),
    }
}

/// Declarative binding of the stored bookmark into the **outgoing request** —
/// "server-side incremental push-down" (#513).
///
/// Today faucet tracks bookmarks and filters incrementally *client-side* (after
/// download). A bind lets a source instead push the bookmark into the request
/// (query param / header / body field / path) so the server returns only the
/// new rows. The existing client-side [`filter_incremental`] stays active as a
/// safety net for servers that don't honour the filter exactly.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReplicationBind {
    /// Where to place the rendered value.
    #[serde(default)]
    pub into: BindTarget,
    /// The parameter / header / body-field / path-placeholder name. Optional
    /// only for `into: body` with a `path`.
    #[serde(default)]
    pub name: String,
    /// `into: body` only: an RFC 6901 JSON Pointer into the configured `body`
    /// (`/filterGroups/0/filters/0/value`) instead of a top-level `name` (#748).
    /// It must resolve to an existing scalar or to a new key of an existing
    /// object; array elements are never created.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-format" = "json-pointer"))]
    pub path: Option<String>,
    /// JSON type written by a body bind: `string` (default) or `number`.
    #[serde(default)]
    pub value_type: BindValueType,
    /// Template rendered with [`BIND_PLACEHOLDER`] (`${bookmark}`) replaced by
    /// the formatted bookmark. Defaults to the bare `${bookmark}`; set e.g.
    /// `"gte|${bookmark}"` (an operator-prefixed filter) or `"[${bookmark} TO *]"` (Lucene).
    #[serde(default = "default_bind_template")]
    pub template: String,
    /// How to format the bookmark before substitution.
    #[serde(default)]
    pub format: BindFormat,
    /// Optional JSONPath into the response body to advance the bookmark from,
    /// instead of `max(record[replication_key])`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advance_from: Option<String>,
    /// `into: path` only: percent-encode the bookmark text before it is placed
    /// in the URL path (default `true`), so a value holding `/`, `?` or `#`
    /// cannot address another resource. `false` substitutes it as written.
    #[serde(default = "default_encode_path")]
    pub encode_path: bool,
}

fn default_encode_path() -> bool {
    true
}

/// Percent-encode a bookmark for one URL path segment: unreserved characters,
/// `:` and `+` stay, and an existing `%XX` escape is kept rather than encoded
/// again, except an escape of `.`, `/` or `\` (`%2e`, `%2f`, `%5c`, any case):
/// many servers decode those back to a dot segment or a separator, so the `%`
/// is encoded and the text reaches the server literally.
fn encode_path_value(text: &str) -> String {
    use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
    const KEEP: &AsciiSet = &NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'.')
        .remove(b'_')
        .remove(b'~')
        .remove(b':')
        .remove(b'+');
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && bytes[i + 1].is_ascii_hexdigit()
            && bytes[i + 2].is_ascii_hexdigit()
        {
            out.extend(utf8_percent_encode(&text[start..i], KEEP));
            if matches!(
                text[i + 1..i + 3].to_ascii_lowercase().as_str(),
                "2e" | "2f" | "5c"
            ) {
                out.push_str("%25");
                out.push_str(&text[i + 1..i + 3]);
            } else {
                out.push_str(&text[i..i + 3]);
            }
            i += 3;
            start = i;
        } else {
            i += 1;
        }
    }
    out.extend(utf8_percent_encode(&text[start..], KEEP));
    out
}

impl ReplicationBind {
    /// Validate the binding at config-load time.
    pub fn validate(&self) -> Result<(), FaucetError> {
        validate_bind_placement(
            "replication bind",
            self.into,
            &self.name,
            self.path.as_deref(),
        )?;
        if !self.template.contains(BIND_PLACEHOLDER) {
            return Err(FaucetError::Config(format!(
                "replication bind: `template` must contain the `{BIND_PLACEHOLDER}` placeholder"
            )));
        }
        Ok(())
    }

    /// Render the binding for a concrete bookmark: format the value, then
    /// substitute it into the template.
    pub fn render(&self, bookmark: &Value) -> Result<String, FaucetError> {
        let formatted = format_bookmark(bookmark, self.format)?;
        Ok(self.template.replace(BIND_PLACEHOLDER, &formatted))
    }

    /// [`render`](Self::render) for a value that becomes part of a URL path
    /// (`into: path`): the bookmark text is percent-encoded so a `/`, `?`, `#`
    /// or space in it cannot change which resource is addressed, and `.` / `..`
    /// are refused. `:` and `+` stay as they are (date bookmarks keep their
    /// URLs), and an already percent-encoded value is not encoded twice. The
    /// operator's own template text is never encoded. `encode_path: false`
    /// substitutes the text as written (the same as `render`).
    pub fn render_path(&self, bookmark: &Value) -> Result<String, FaucetError> {
        let formatted = format_bookmark(bookmark, self.format)?;
        if !self.encode_path {
            return Ok(self.template.replace(BIND_PLACEHOLDER, &formatted));
        }
        if formatted == "." || formatted == ".." {
            return Err(FaucetError::Source(format!(
                "replication bind '{}': the bookmark value '{formatted}' is a path traversal \
                 segment and cannot be placed in the URL path",
                self.name
            )));
        }
        Ok(self
            .template
            .replace(BIND_PLACEHOLDER, &encode_path_value(&formatted)))
    }
}

/// Parse a bookmark value into a UTC instant (see [`BindFormat`] for the rules).
fn bookmark_instant(value: &Value) -> Result<DateTime<Utc>, FaucetError> {
    match value {
        Value::String(s) => {
            let s = s.trim();
            // The same spellings the bookmark ordering accepts (a space or `T`,
            // optional fractional seconds), so a value stored as the bookmark
            // always renders back; a naive instant is read as UTC.
            match Instant::parse(s) {
                Some(Instant::Zoned(dt)) => return Ok(dt),
                Some(Instant::Naive(ndt)) => {
                    return Ok(DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc));
                }
                None => {}
            }
            if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d")
                && let Some(ndt) = d.and_hms_opt(0, 0, 0)
            {
                return Ok(DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc));
            }
            Err(FaucetError::Config(format!(
                "replication bind: cannot parse bookmark '{s}' as a timestamp \
                 (expected RFC 3339, YYYY-MM-DD, or YYYY-MM-DDTHH:MM:SS)"
            )))
        }
        Value::Number(n) => {
            let secs = n.as_i64().or_else(|| n.as_f64().map(|f| f as i64));
            secs.and_then(|s| DateTime::<Utc>::from_timestamp(s, 0))
                .ok_or_else(|| {
                    FaucetError::Config(format!(
                        "replication bind: numeric bookmark {n} is out of range for epoch seconds"
                    ))
                })
        }
        other => Err(FaucetError::Config(format!(
            "replication bind: bookmark must be a string or number, got {other}"
        ))),
    }
}

/// Parse a bookmark value into a UTC instant (public wrapper over the internal
/// parser; see [`BindFormat`] for the accepted forms). Used by datetime window
/// slicing (#527) to resolve the sweep's start bound from the stored bookmark.
pub fn parse_instant(value: &Value) -> Result<DateTime<Utc>, FaucetError> {
    bookmark_instant(value)
}

/// Format an already-resolved UTC instant per [`BindFormat`]. Unlike
/// [`format_bookmark`] (which takes an arbitrary scalar and, for [`BindFormat::Raw`],
/// echoes it verbatim), this always has a real instant, so `Raw` and `Iso8601`
/// both emit an RFC 3339 UTC timestamp. Used to render window boundaries (#527).
pub fn format_instant(dt: DateTime<Utc>, format: BindFormat) -> String {
    match format {
        BindFormat::Raw | BindFormat::Iso8601 => {
            dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        }
        BindFormat::Date => dt.format("%Y-%m-%d").to_string(),
        BindFormat::EpochS => dt.timestamp().to_string(),
        BindFormat::EpochMs => dt.timestamp_millis().to_string(),
    }
}

/// Format a bookmark value per [`BindFormat`].
pub fn format_bookmark(value: &Value, format: BindFormat) -> Result<String, FaucetError> {
    match format {
        BindFormat::Raw => match value {
            Value::String(s) => Ok(s.clone()),
            Value::Number(n) => Ok(n.to_string()),
            Value::Bool(b) => Ok(b.to_string()),
            other => Err(FaucetError::Config(format!(
                "replication bind: cannot render {other} as a raw scalar"
            ))),
        },
        BindFormat::Iso8601 => {
            Ok(bookmark_instant(value)?.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        }
        BindFormat::Date => Ok(bookmark_instant(value)?.format("%Y-%m-%d").to_string()),
        BindFormat::EpochS | BindFormat::EpochMs if value.is_number() => Ok(epoch_number(value)),
        BindFormat::EpochS => Ok(bookmark_instant(value)?.timestamp().to_string()),
        BindFormat::EpochMs => Ok(bookmark_instant(value)?.timestamp_millis().to_string()),
    }
}

/// A numeric bookmark under an epoch bind is already in the bind's unit (an
/// `epoch_ms` cursor stores milliseconds), so it is emitted as the integer it
/// holds rather than re-read as seconds and scaled.
fn epoch_number(value: &Value) -> String {
    match value.as_i64() {
        Some(i) => i.to_string(),
        None => match value.as_u64() {
            Some(u) => u.to_string(),
            None => (value.as_f64().unwrap_or(0.0).trunc() as i64).to_string(),
        },
    }
}

#[cfg(test)]
mod inclusive_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_inclusive_filter_keeps_rows_at_the_bookmark() {
        let key = ReplicationKey::top_level("ts");
        let rows = vec![
            json!({"ts": 4}),
            json!({"ts": 5}),
            json!({"ts": 6}),
            json!({"ts": "x"}),
            json!({"id": 1}),
        ];
        let kept =
            filter_incremental_path_inclusive(rows.clone(), &key, &json!(5), OnMissingKey::Keep)
                .unwrap();
        assert_eq!(
            kept.records,
            vec![
                json!({"ts": 5}),
                json!({"ts": 6}),
                json!({"ts": "x"}),
                json!({"id": 1})
            ]
        );
        assert_eq!(kept.missing, 1);
        let strict = filter_incremental_path(rows, &key, &json!(5), OnMissingKey::Drop).unwrap();
        assert_eq!(strict.records, vec![json!({"ts": 6}), json!({"ts": "x"})]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seed_of_another_kind_never_pins_the_bookmark() {
        // A date seed and zoned observations are different kinds; the kind
        // order would keep the seed forever.
        let seed = json!("2024-06-01");
        let seen = json!("2024-07-15T00:00:00Z");
        assert_eq!(max_over_seed(seed.clone(), seen.clone()), seen);
        // Same kind: the larger wins, seed included.
        assert_eq!(max_over_seed(json!(5), json!(3)), json!(5));
        assert_eq!(max_over_seed(json!(5), json!(9)), json!(9));
    }
    use serde_json::json;

    #[test]
    fn max_replication_value_skips_nulls() {
        let records = vec![json!({"k": null}), json!({"k": null})];
        assert_eq!(max_replication_value(&records, "k"), None);
        let records = vec![json!({"k": null}), json!({"k": 3}), json!({})];
        assert_eq!(max_replication_value(&records, "k"), Some(&json!(3)));
    }

    #[test]
    fn mixed_zoned_and_naive_timestamps_are_kept() {
        let start = json!("2024-01-02T10:00:00Z");
        let records = vec![
            json!({"ts": "2024-01-02 11:00:00"}),
            json!({"ts": "2024-01-02T09:00:00Z"}),
            json!({"ts": "2024-01-02T11:00:00+00:00"}),
        ];
        let kept = filter_incremental(records, "ts", &start);
        assert_eq!(
            kept,
            vec![
                json!({"ts": "2024-01-02 11:00:00"}),
                json!({"ts": "2024-01-02T11:00:00+00:00"})
            ]
        );
    }

    #[test]
    fn test_filter_incremental_strings() {
        let records = vec![
            json!({"id": 1, "updated_at": "2024-01-01"}),
            json!({"id": 2, "updated_at": "2024-06-01"}),
            json!({"id": 3, "updated_at": "2024-12-01"}),
        ];
        let start = json!("2024-06-01");
        let filtered = filter_incremental(records, "updated_at", &start);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0]["id"], 3);
    }

    #[test]
    fn test_filter_incremental_numbers() {
        let records = vec![
            json!({"id": 1, "seq": 100}),
            json!({"id": 2, "seq": 200}),
            json!({"id": 3, "seq": 300}),
        ];
        let start = json!(150);
        let filtered = filter_incremental(records, "seq", &start);
        assert_eq!(filtered.len(), 2);
        assert_eq!(filtered[0]["id"], 2);
        assert_eq!(filtered[1]["id"], 3);
    }

    #[test]
    fn test_filter_incremental_missing_key_kept() {
        // #747: a record without the key used to be dropped silently.
        let records = vec![
            json!({"id": 1}),
            json!({"id": 2, "updated_at": "2024-12-01"}),
            json!({"id": 3, "updated_at": null}),
        ];
        let start = json!("2024-01-01");
        let filtered = filter_incremental(records, "updated_at", &start);
        assert_eq!(filtered.len(), 3);
    }

    #[test]
    fn replication_key_parse_forms() {
        assert!(!ReplicationKey::parse("updated").unwrap().is_nested());
        let dot = ReplicationKey::parse("fields.updated").unwrap();
        assert!(dot.is_nested() && !dot.is_pointer());
        assert_eq!(dot.as_str(), "fields.updated");
        let ptr = ReplicationKey::parse("/a.b/c").unwrap();
        assert!(ptr.is_pointer() && ptr.is_nested());
        assert!(ReplicationKey::parse(" ").is_err());
        assert!(ReplicationKey::parse("a..b").is_err());
        assert!(ReplicationKey::parse(".a").is_err());
    }

    #[test]
    fn replication_key_resolves_nested_array_and_pointer() {
        let r = json!({
            "fields": {"updated": "2024-06-01"},
            "items": [{"date": 1}, {"date": 2}],
            "a.b": {"c": 7},
            "x": 5
        });
        let k = |s: &str| ReplicationKey::parse(s).unwrap();
        assert_eq!(k("fields.updated").resolve(&r), Some(&json!("2024-06-01")));
        assert_eq!(k("items.1.date").resolve(&r), Some(&json!(2)));
        assert_eq!(k("items.x.date").resolve(&r), None);
        assert_eq!(k("items.9.date").resolve(&r), None);
        assert_eq!(k("x.y").resolve(&r), None);
        assert_eq!(k("/a.b/c").resolve(&r), Some(&json!(7)));
        assert_eq!(k("x").resolve(&r), Some(&json!(5)));
        let flat = json!({"Account.LastModifiedDate": "2024"});
        assert_eq!(
            k("Account.LastModifiedDate").resolve(&flat),
            Some(&json!("2024"))
        );
        assert_eq!(
            ReplicationKey::top_level("a.b").resolve(&r),
            Some(&json!({"c": 7}))
        );
    }

    #[test]
    fn filter_incremental_path_nested_and_policies() {
        let records = || {
            vec![
                json!({"id": 1, "fields": {"updated": "2024-01-01"}}),
                json!({"id": 2, "fields": {"updated": "2024-12-01"}}),
                json!({"id": 3, "fields": {}}),
                json!({"id": 4, "fields": {"updated": 5}}),
            ]
        };
        let key = ReplicationKey::parse("fields.updated").unwrap();
        let start = json!("2024-06-01");
        let keep = filter_incremental_path(records(), &key, &start, OnMissingKey::Keep).unwrap();
        let ids: Vec<i64> = keep
            .records
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, vec![2, 3, 4]);
        assert_eq!(keep.missing, 1);
        let drop = filter_incremental_path(records(), &key, &start, OnMissingKey::Drop).unwrap();
        assert_eq!(drop.records.len(), 2);
        assert_eq!(drop.missing, 1);
        let err = filter_incremental_path(records(), &key, &start, OnMissingKey::Fail).unwrap_err();
        assert!(err.to_string().contains("fields.updated"), "{err}");
    }

    #[test]
    fn max_replication_value_path_skips_missing_and_null() {
        let key = ReplicationKey::parse("fields.updated").unwrap();
        let records = vec![
            json!({"fields": {"updated": "2024-01-01"}}),
            json!({"fields": {"updated": null}}),
            json!({"fields": {"updated": "2024-12-01"}}),
            json!({}),
        ];
        assert_eq!(
            max_replication_value_path(&records, &key),
            Some(&json!("2024-12-01"))
        );
        assert!(max_replication_value_path(&records[1..2], &key).is_none());
    }

    #[test]
    fn on_missing_key_serde() {
        assert_eq!(OnMissingKey::default(), OnMissingKey::Keep);
        let v: OnMissingKey = serde_json::from_value(json!("fail")).unwrap();
        assert_eq!(v, OnMissingKey::Fail);
    }

    #[test]
    fn test_filter_incremental_equal_excluded() {
        let records = vec![
            json!({"id": 1, "updated_at": "2024-06-01"}),
            json!({"id": 2, "updated_at": "2024-06-02"}),
        ];
        let start = json!("2024-06-01");
        let filtered = filter_incremental(records, "updated_at", &start);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0]["id"], 2);
    }

    #[test]
    fn test_max_replication_value_strings() {
        let records = vec![
            json!({"updated_at": "2024-01-01"}),
            json!({"updated_at": "2024-12-01"}),
            json!({"updated_at": "2024-06-01"}),
        ];
        let max = max_replication_value(&records, "updated_at").unwrap();
        assert_eq!(max, &json!("2024-12-01"));
    }

    #[test]
    fn test_max_replication_value_numbers() {
        let records = vec![json!({"seq": 5}), json!({"seq": 10}), json!({"seq": 3})];
        let max = max_replication_value(&records, "seq").unwrap();
        assert_eq!(max, &json!(10));
    }

    #[test]
    fn test_max_replication_value_empty() {
        let records: Vec<Value> = vec![];
        assert!(max_replication_value(&records, "updated_at").is_none());
    }

    #[test]
    fn test_max_value_picks_larger_string() {
        assert_eq!(
            max_value(json!("2024-01-01"), json!("2024-06-01")),
            json!("2024-06-01")
        );
    }

    #[test]
    fn test_max_value_picks_larger_number() {
        assert_eq!(max_value(json!(5), json!(10)), json!(10));
    }

    #[test]
    fn test_max_value_keeps_the_cursor_kind_on_type_mismatch() {
        // Free text is not a cursor kind: it never takes the bookmark from a
        // number, whichever side it is on.
        assert_eq!(max_value(json!("string"), json!(5)), json!(5));
        assert_eq!(max_value(json!(5), json!("string")), json!(5));
    }

    #[test]
    fn junk_rows_never_take_the_bookmark_by_number_or_by_page_order() {
        let ts = |d: &str| json!({"t": format!("2024-01-0{d}T00:00:00Z")});
        let junk = json!({"t": ""});
        // More junk than timestamps on one page.
        let page = vec![
            ts("1"),
            junk.clone(),
            junk.clone(),
            ts("2"),
            junk.clone(),
            junk.clone(),
        ];
        assert_eq!(
            max_replication_value(&page, "t"),
            Some(&json!("2024-01-02T00:00:00Z"))
        );
        // A junk page after a timestamp page, and before it.
        let a = json!("2024-01-02T00:00:00Z");
        assert_eq!(max_value(a.clone(), json!("")), a);
        assert_eq!(max_value(json!(""), a.clone()), a);
        // Two cursor kinds pick the same one in either order.
        assert_eq!(
            max_value(json!("2024-01-02T00:00:00Z"), json!("2024-01-03T00:00:00")),
            max_value(json!("2024-01-03T00:00:00"), json!("2024-01-02T00:00:00Z")),
        );
    }

    #[test]
    fn filter_incremental_keeps_large_integer_beyond_f64_precision() {
        // Regression for #78/#27: integer cursors above 2^53 lose precision
        // when compared as f64, so a genuinely-greater value compared Equal
        // and was silently dropped.
        let two_pow_53 = 9_007_199_254_740_992_i64; // 2^53
        let records = vec![
            json!({"id": 1, "seq": two_pow_53 + 1}),
            json!({"id": 2, "seq": two_pow_53 + 2}),
        ];
        let start = json!(two_pow_53);
        let filtered = filter_incremental(records, "seq", &start);
        assert_eq!(
            filtered.len(),
            2,
            "both values are strictly greater than 2^53"
        );
    }

    #[test]
    fn json_compare_distinguishes_large_integers() {
        let a = json!(9_007_199_254_740_993_i64); // 2^53 + 1
        let b = json!(9_007_199_254_740_992_i64); // 2^53
        assert_eq!(json_compare(&a, &b), Ordering::Greater);
    }

    #[test]
    fn filter_incremental_keeps_records_on_type_mismatch() {
        // Regression for #78/#27: a bookmark/key type mismatch must not be
        // silently treated as "not greater" and the record dropped — that is
        // data loss. Keep the record instead.
        let records = vec![json!({"id": 1, "seq": 20_240_701})];
        let start = json!("2024-06-01"); // string bookmark vs numeric key
        let filtered = filter_incremental(records, "seq", &start);
        assert_eq!(filtered.len(), 1, "type mismatch must not silently drop");
    }

    fn cmp(a: Value, b: Value) -> Ordering {
        json_compare(&a, &b)
    }

    #[test]
    fn decimal_strings_order_numerically_and_exactly() {
        use Ordering::*;
        let cases = [
            ("99", "100", Less),
            ("100", "99", Greater),
            ("989", "99", Greater),
            ("007", "7", Equal),
            ("1.50", "1.5", Equal),
            ("0.000", "-0", Equal),
            ("-1", "0", Less),
            ("-10", "-9", Less),
            ("-0.5", "-0.25", Less),
            ("1e3", "999", Greater),
            ("1E-2", "0.01", Equal),
            ("+5", "5", Equal),
            (".5", "0.4", Greater),
            (
                "12345678901234567890123456789012345678",
                "12345678901234567890123456789012345677",
                Greater,
            ),
            (
                "0.000000000000000000000000000000000002",
                "0.000000000000000000000000000000000001",
                Greater,
            ),
        ];
        for (a, b, want) in cases {
            assert_eq!(cmp(json!(a), json!(b)), want, "{a} vs {b}");
        }
    }

    #[test]
    fn decimal_parse_rejects_what_is_not_a_number() {
        for text in [
            "",
            "-",
            ".",
            "1.2.3",
            "1e",
            "12a",
            "2024-06-01",
            "e5",
            "1e9999999999999999999",
        ] {
            assert!(Decimal::parse(text).is_none(), "{text:?}");
        }
    }

    #[test]
    fn a_decimal_string_bookmark_keeps_larger_rows() {
        let records: Vec<Value> = ["100", "989", "50", "99"]
            .iter()
            .map(|v| json!({ "k": v }))
            .collect();
        let kept = filter_incremental(records, "k", &json!("99"));
        let ks: Vec<&str> = kept.iter().map(|r| r["k"].as_str().unwrap()).collect();
        assert_eq!(ks, ["100", "989"]);
    }

    #[test]
    fn numbers_and_decimal_strings_compare_numerically() {
        assert_eq!(cmp(json!(100), json!("99")), Ordering::Greater);
        assert_eq!(
            cmp(json!("123456789012345678901234567890"), json!(5)),
            Ordering::Greater
        );
        assert_eq!(cmp(json!(2.5), json!("2.50")), Ordering::Equal);
        let records = vec![
            json!({"k": 7}),
            json!({"k": 123456789012345678901234567890_f64}),
        ];
        let kept = filter_incremental(records, "k", &json!("6.5"));
        assert_eq!(kept.len(), 2);
        assert_eq!(
            max_value(json!("12345678901234567890"), json!(12)),
            json!("12345678901234567890")
        );
        assert_eq!(max_value(json!("12"), json!(13)), json!(13));
    }

    #[test]
    fn timestamps_order_as_instants_across_offsets_and_fraction_widths() {
        use Ordering::*;
        let cases = [
            ("2024-01-01T10:00:00+05:00", "2024-01-01T06:00:00Z", Less),
            ("2024-01-01T10:00:00.5Z", "2024-01-01T10:00:00.45Z", Greater),
            ("2024-01-01T10:00:00Z", "2024-01-01T10:00:00.000Z", Equal),
            ("2024-01-01 10:00:00+00:00", "2024-01-01T09:59:59Z", Greater),
            ("2024-01-01T10:00:00.5", "2024-01-01T10:00:00.45", Greater),
            ("2024-01-01 10:00:00", "2024-01-01T09:00:00", Greater),
        ];
        for (a, b, want) in cases {
            assert_eq!(cmp(json!(a), json!(b)), want, "{a} vs {b}");
        }
        let records = vec![
            json!({"t": "2024-01-01T08:00:00+01:00"}),
            json!({"t": "2024-01-01T08:00:00-01:00"}),
        ];
        let kept = filter_incremental(records, "t", &json!("2024-01-01T08:00:00Z"));
        assert_eq!(kept, vec![json!({"t": "2024-01-01T08:00:00-01:00"})]);
    }

    #[test]
    fn mixed_or_unparseable_strings_follow_the_kind_order() {
        // Same kind: lexicographic for plain text.
        assert_eq!(cmp(json!("b"), json!("a")), Ordering::Greater);
        // Different kinds rank decimal-like < zoned < naive < other text,
        // whatever the spelling (lexicographic order made this cyclic).
        assert_eq!(
            cmp(json!("2024-01-01T10:00:00Z"), json!("2024-01-01T10:00:00")),
            Ordering::Less
        );
        assert_eq!(
            cmp(json!("2024-13-99T99:99:99"), json!("2024")),
            Ordering::Greater
        );
        assert_eq!(cmp(json!("abc"), json!(5)), Ordering::Greater);
        assert_eq!(cmp(json!(true), json!("1")), Ordering::Less);
    }

    /// CORE-PIPE-L7: the order is transitive and antisymmetric on a corpus that
    /// mixes every kind, so a page's maximum never depends on row order.
    #[test]
    fn json_compare_is_a_total_order_on_mixed_values() {
        let corpus: Vec<Value> = [
            json!("9"),
            json!("10"),
            json!("2a"),
            json!("12e4"),
            json!("abc"),
            json!("2024-01-01T00:00:00Z"),
            json!("2024-01-01T00:00:00"),
            json!(""),
            json!("1e9"),
            json!("1d9"),
            json!(3),
            json!(5),
            json!(2.5),
            json!(true),
            json!(null),
        ]
        .to_vec();
        for a in &corpus {
            for b in &corpus {
                assert_eq!(json_compare(a, b), json_compare(b, a).reverse(), "{a} {b}");
                for c in &corpus {
                    if json_compare(a, b) != Ordering::Greater
                        && json_compare(b, c) != Ordering::Greater
                    {
                        assert_ne!(json_compare(a, c), Ordering::Greater, "{a} {b} {c}");
                    }
                }
            }
        }
    }

    /// A page of timestamps with one foreign value keeps a timestamp as its
    /// bookmark, and later real timestamps are still read.
    #[test]
    fn a_foreign_kind_never_becomes_the_bookmark_or_starves_the_cursor() {
        let ts1 = json!({"t": "2024-01-01T00:00:00Z"});
        let ts2 = json!({"t": "2024-01-02T00:00:00Z"});
        let junk = json!({"t": ""});
        for page in [
            vec![ts1.clone(), junk.clone(), ts2.clone()],
            vec![junk.clone(), ts2.clone(), ts1.clone()],
        ] {
            assert_eq!(
                max_replication_value(&page, "t"),
                Some(&json!("2024-01-02T00:00:00Z"))
            );
        }
        let kept = filter_incremental(
            vec![json!({"t": "2024-01-03T00:00:00Z"}), junk],
            "t",
            &json!("2024-01-02T00:00:00Z"),
        );
        assert_eq!(
            kept.len(),
            2,
            "the foreign value is kept, the new row is read"
        );
        // A text cursor that is sometimes decimal-looking keeps both rows in
        // either order.
        for page in [
            vec![json!({"k": "123"}), json!({"k": "abc"})],
            vec![json!({"k": "abc"}), json!({"k": "123"})],
        ] {
            let bookmark = max_replication_value(&page, "k").cloned().unwrap();
            assert_eq!(bookmark, json!("123"));
            assert_eq!(filter_incremental(page, "k", &bookmark).len(), 1);
        }
    }

    // ── ReplicationBind (#513) ──────────────────────────────────────────────

    fn bind(into: BindTarget, template: &str, format: BindFormat) -> ReplicationBind {
        ReplicationBind {
            into,
            name: "updated_after".to_owned(),
            template: template.to_owned(),
            format,
            advance_from: None,
            encode_path: true,
            path: None,
            value_type: BindValueType::String,
        }
    }

    /// CORE-PIPE-L2: a bookmark placed in a URL path cannot change the path.
    #[test]
    fn render_path_encodes_the_value_and_never_twice() {
        let b = bind(BindTarget::Path, "v${bookmark}", BindFormat::Raw);
        assert_eq!(
            b.render_path(&json!("a/b?c#d e")).unwrap(),
            "va%2Fb%3Fc%23d%20e"
        );
        // Date bookmarks keep their spelling; an encoded value is not re-encoded.
        assert_eq!(
            b.render_path(&json!("2024-01-01T00:00:00+05:30")).unwrap(),
            "v2024-01-01T00:00:00+05:30"
        );
        assert_eq!(b.render_path(&json!("a%41b")).unwrap(), "va%41b");
        // An escape of `.`, `/` or `\` would be decoded by many servers back
        // to a dot segment or separator: it reaches the server literally.
        assert_eq!(b.render_path(&json!("a%2Fb")).unwrap(), "va%252Fb");
        assert_eq!(b.render_path(&json!("%2e%2E")).unwrap(), "v%252e%252E");
        assert_eq!(b.render_path(&json!("x%5Cy")).unwrap(), "vx%255Cy");
        assert_eq!(b.render_path(&json!("100%")).unwrap(), "v100%25");
        assert!(b.render_path(&json!("..")).is_err());
        assert!(b.render_path(&json!(".")).is_err());
        let mut raw = b.clone();
        raw.encode_path = false;
        assert_eq!(raw.render_path(&json!("a/b")).unwrap(), "va/b");
    }

    #[test]
    fn bind_defaults_template_to_bare_placeholder() {
        let b: ReplicationBind =
            serde_json::from_value(json!({ "name": "since" })).expect("deserializes");
        assert_eq!(b.into, BindTarget::Query);
        assert_eq!(b.template, "${bookmark}");
        assert_eq!(b.format, BindFormat::Raw);
        assert!(b.advance_from.is_none());
    }

    #[test]
    fn bind_render_raw_string_and_number() {
        let b = bind(BindTarget::Query, "${bookmark}", BindFormat::Raw);
        assert_eq!(b.render(&json!("2024-06-01")).unwrap(), "2024-06-01");
        assert_eq!(b.render(&json!(150)).unwrap(), "150");
    }

    #[test]
    fn bind_render_applies_operator_template() {
        let b = bind(BindTarget::Query, "gte|${bookmark}", BindFormat::Raw);
        assert_eq!(
            b.render(&json!("2024-06-01T00:00:00Z")).unwrap(),
            "gte|2024-06-01T00:00:00Z"
        );
        // Lucene range form.
        let l = bind(BindTarget::Query, "[${bookmark} TO *]", BindFormat::Raw);
        assert_eq!(l.render(&json!("20240601")).unwrap(), "[20240601 TO *]");
    }

    #[test]
    fn bind_format_iso8601_from_date_and_epoch() {
        let b = bind(BindTarget::Header, "${bookmark}", BindFormat::Iso8601);
        assert_eq!(
            b.render(&json!("2024-06-01")).unwrap(),
            "2024-06-01T00:00:00Z"
        );
        // Epoch seconds → ISO.
        assert_eq!(
            b.render(&json!(1_717_200_000)).unwrap(),
            "2024-06-01T00:00:00Z"
        );
    }

    #[test]
    fn bind_format_epoch_s_and_ms_from_iso() {
        let s = bind(BindTarget::Query, "${bookmark}", BindFormat::EpochS);
        assert_eq!(
            s.render(&json!("2024-06-01T00:00:00Z")).unwrap(),
            "1717200000"
        );
        let ms = bind(BindTarget::Query, "${bookmark}", BindFormat::EpochMs);
        assert_eq!(
            ms.render(&json!("2024-06-01T00:00:00Z")).unwrap(),
            "1717200000000"
        );
    }

    #[test]
    fn bind_format_date_truncates_datetime() {
        let b = bind(BindTarget::Query, "${bookmark}", BindFormat::Date);
        assert_eq!(
            b.render(&json!("2024-06-01T12:34:56Z")).unwrap(),
            "2024-06-01"
        );
    }

    #[test]
    fn bind_format_accepts_every_spelling_the_bookmark_ordering_stores() {
        let ms = bind(BindTarget::Query, "${bookmark}", BindFormat::EpochMs);
        assert_eq!(
            ms.render(&json!("2024-06-01T12:00:00.123")).unwrap(),
            "1717243200123"
        );
        assert_eq!(
            ms.render(&json!("2024-06-01 12:00:00")).unwrap(),
            "1717243200000"
        );
        assert_eq!(
            ms.render(&json!("2024-06-01 12:00:00.5+02:00")).unwrap(),
            "1717236000500"
        );
        assert!(ms.render(&json!("not a time")).is_err());
    }

    #[test]
    fn bind_format_naive_datetime_assumed_utc() {
        let b = bind(BindTarget::Query, "${bookmark}", BindFormat::Iso8601);
        assert_eq!(
            b.render(&json!("2024-06-01T08:00:00")).unwrap(),
            "2024-06-01T08:00:00Z"
        );
    }

    #[test]
    fn bind_format_unparseable_string_errors() {
        let b = bind(BindTarget::Query, "${bookmark}", BindFormat::Iso8601);
        assert!(b.render(&json!("not-a-date")).is_err());
    }

    #[test]
    fn bind_format_raw_rejects_composite() {
        let b = bind(BindTarget::Query, "${bookmark}", BindFormat::Raw);
        assert!(b.render(&json!({"a": 1})).is_err());
        assert!(b.render(&json!(null)).is_err());
    }

    #[test]
    fn bind_validate_rejects_empty_name_and_missing_placeholder() {
        let mut b = bind(BindTarget::Query, "${bookmark}", BindFormat::Raw);
        b.name = "  ".to_owned();
        assert!(b.validate().is_err());

        let mut b2 = bind(BindTarget::Query, "no placeholder here", BindFormat::Raw);
        b2.name = "since".to_owned();
        assert!(b2.validate().is_err());

        let ok = bind(BindTarget::Query, "gte|${bookmark}", BindFormat::Raw);
        assert!(ok.validate().is_ok());
    }

    #[test]
    fn bind_placement_validation() {
        let mut b = bind(BindTarget::Body, "${bookmark}", BindFormat::Raw);
        assert!(b.validate().is_ok());
        b.path = Some("/a/0/b".into());
        assert!(b.validate().unwrap_err().to_string().contains("not both"));
        b.name.clear();
        assert!(b.validate().is_ok());
        b.path = Some("a".into());
        assert!(b.validate().is_err());
        b.path = Some("/".into());
        assert!(b.validate().is_err());
        b.path = None;
        assert!(
            b.validate()
                .unwrap_err()
                .to_string()
                .contains("needs `name`")
        );
        let mut q = bind(BindTarget::Query, "${bookmark}", BindFormat::Raw);
        q.path = Some("/a".into());
        assert!(
            q.validate()
                .unwrap_err()
                .to_string()
                .contains("only to `into: body`")
        );
        let parsed: ReplicationBind = serde_json::from_value(json!({
            "into": "body", "path": "/f/0/v", "value_type": "number"
        }))
        .unwrap();
        assert!(parsed.validate().is_ok());
        assert_eq!(parsed.value_type, BindValueType::Number);
    }

    #[test]
    fn value_type_conversion() {
        assert_eq!(BindValueType::String.to_value("5").unwrap(), json!("5"));
        assert_eq!(BindValueType::Number.to_value("5").unwrap(), json!(5));
        assert_eq!(
            BindValueType::Number
                .to_value("18446744073709551615")
                .unwrap(),
            json!(18_446_744_073_709_551_615_u64)
        );
        assert_eq!(BindValueType::Number.to_value("1.5").unwrap(), json!(1.5));
        assert!(BindValueType::Number.to_value("x").is_err());
    }

    #[test]
    fn set_body_pointer_rules() {
        let mut body = json!({"filterGroups": [{"filters": [{"value": null}]}], "v": {}, "a/b": 1});
        set_body_pointer(&mut body, "/filterGroups/0/filters/0/value", json!("x")).unwrap();
        assert_eq!(body["filterGroups"][0]["filters"][0]["value"], json!("x"));
        set_body_pointer(&mut body, "/v/after", json!("c")).unwrap();
        assert_eq!(body["v"]["after"], json!("c"));
        set_body_pointer(&mut body, "/top", json!(1)).unwrap();
        assert_eq!(body["top"], json!(1));
        set_body_pointer(&mut body, "/a~1b", json!(2)).unwrap();
        assert_eq!(body["a/b"], json!(2));
        set_body_pointer(&mut body, "/v/x~1y~0z", json!(3)).unwrap();
        assert_eq!(body["v"]["x/y~z"], json!(3));
        assert!(set_body_pointer(&mut body, "/filterGroups/1/filters", json!(1)).is_err());
        assert!(set_body_pointer(&mut body, "/missing/leaf", json!(1)).is_err());
        assert!(set_body_pointer(&mut body, "/v", json!(1)).is_err());
        assert!(set_body_pointer(&mut body, "/filterGroups/0/filters/5", json!(1)).is_err());
        assert!(set_body_pointer(&mut body, "nope", json!(1)).is_err());
    }

    #[test]
    fn bind_format_bookmark_bool_raw() {
        assert_eq!(
            format_bookmark(&json!(true), BindFormat::Raw).unwrap(),
            "true"
        );
    }

    #[test]
    fn bind_format_non_scalar_bookmark_errors() {
        // A composite / null bookmark cannot be parsed into an instant.
        assert!(format_bookmark(&json!({"a": 1}), BindFormat::Iso8601).is_err());
        assert!(format_bookmark(&json!(null), BindFormat::EpochS).is_err());
    }

    #[test]
    fn numeric_bookmarks_keep_the_epoch_binds_unit() {
        assert_eq!(
            format_bookmark(&json!(1_717_200_000_000_i64), BindFormat::EpochMs).unwrap(),
            "1717200000000"
        );
        assert_eq!(
            format_bookmark(&json!(1_717_200_000), BindFormat::EpochS).unwrap(),
            "1717200000"
        );
        assert_eq!(
            format_bookmark(&json!(u64::MAX), BindFormat::EpochMs).unwrap(),
            u64::MAX.to_string()
        );
        assert_eq!(
            format_bookmark(&json!(1_717_200_000.9), BindFormat::EpochS).unwrap(),
            "1717200000"
        );
    }

    #[test]
    fn bind_format_out_of_range_epoch_errors() {
        // i64::MAX seconds is far outside chrono's representable range.
        assert!(format_bookmark(&json!(i64::MAX), BindFormat::Iso8601).is_err());
    }
}
