//! Typed state keys (#882, RFC 0013).
//!
//! Every key a pipeline reads or writes in its [`StateStore`] is built here
//! from its components and rendered one way:
//!
//! ```text
//! [{tenant}::]{pipeline}::{row}[::{sub}][::{shard}][::{suffix}]
//! [{tenant}::]{pipeline}::{pipeline-level suffix}
//! ```
//!
//! A changed rendering silently looks like a first run — a full re-sync or a
//! skipped incremental range — so the rendering is versioned
//! ([`KEY_SCHEME_VERSION`]) and every key can list what earlier schemes would
//! have rendered for it ([`StateKey::legacy_renderings`]).
//! [`migrate_state_key`] moves a value stored under one of those keys to the
//! current key at run start.

use crate::error::FaucetError;
use crate::state::StateStore;

/// Version of the key rendering this build writes.
///
/// * `1` — a child invocation's parent-key value rendered verbatim.
/// * `2` — the parent-key value is encoded by [`encode_component`] (#840), so a
///   value holding `::`, spaces or non-ASCII cannot split or break the key.
/// * `3` — the parent-key value is typed: a non-string value is tagged by its
///   JSON type (`_n.42` for the number 42, `_b.true`, `_z.null`, `_a.`/`_o.`
///   for arrays and objects), so the number `1` and the string `"1"` no longer
///   share one key. A string renders as in scheme 2 unless it starts like a
///   tag (`_n.`, `_s.`, …), which is prefixed `_s.`.
/// * `4` — a string parent key equal to a marker segment (`__lease__`,
///   `__status__`, `__sla__`, …) is prefixed `_s.`, so a child's key never
///   equals its row's marker key.
pub const KEY_SCHEME_VERSION: u32 = 4;

/// Separator between key components.
pub const KEY_SEPARATOR: &str = "::";

/// Longest raw value [`encode_component`] keeps verbatim.
pub const COMPONENT_MAX: usize = 64;

/// What a key holds besides a plain resume position.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum KeySuffix {
    /// `::__sla__` — freshness / volume SLA history of an invocation.
    Sla,
    /// `::__profiling__` — column-profile baseline of an invocation.
    Profiling,
    /// `::__rollback__` — the retained undoable runs of an invocation.
    RollbackIndex,
    /// `::__rollback__::{run}` — one undoable run's marker.
    RollbackRun(String),
    /// `::__status__` — the last run outcomes of an invocation.
    Status,
    /// `::__lease__` — held while a run of the invocation is in flight.
    Lease,
    /// `::__fan_out__` — pending matrix parent handoff.
    FanOut,
    /// `{pipeline}::__replication__` — the snapshot→CDC phase marker.
    Replication,
    /// `{pipeline}::__schedule__` — the standalone scheduler's cursor (the last
    /// scheduled tick it dispatched), for `schedule.catch_up`.
    Schedule,
    /// `{pipeline}::__backfill__::{range hash}` — a backfill's progress marker.
    Backfill(String),
    /// `{pipeline}::__serve_backfill__::{range hash}` — a served backfill range.
    ServeBackfill(String),
}

impl KeySuffix {
    /// Whether the suffix hangs off the pipeline rather than an invocation.
    pub fn is_pipeline_level(&self) -> bool {
        matches!(
            self,
            Self::Replication | Self::Schedule | Self::Backfill(_) | Self::ServeBackfill(_)
        )
    }

    fn render_into(&self, out: &mut String) {
        let (marker, tail) = match self {
            Self::Sla => ("__sla__", None),
            Self::Profiling => ("__profiling__", None),
            Self::RollbackIndex => ("__rollback__", None),
            Self::RollbackRun(run) => ("__rollback__", Some(run.as_str())),
            Self::Status => ("__status__", None),
            Self::Lease => ("__lease__", None),
            Self::FanOut => ("__fan_out__", None),
            Self::Replication => ("__replication__", None),
            Self::Schedule => ("__schedule__", None),
            Self::Backfill(h) => ("__backfill__", Some(h.as_str())),
            Self::ServeBackfill(h) => ("__serve_backfill__", Some(h.as_str())),
        };
        push(out, marker);
        if let Some(tail) = tail {
            push(out, tail);
        }
    }

    /// The suffix's rendering, without the leading separator.
    pub fn render(&self) -> String {
        let mut s = String::new();
        self.render_into(&mut s);
        s
    }

    /// The suffix as it ends a key, separator included (`::__lease__`).
    pub fn tail(&self) -> String {
        format!("{KEY_SEPARATOR}{}", self.render())
    }
}

fn push(out: &mut String, seg: &str) {
    if !out.is_empty() {
        out.push_str(KEY_SEPARATOR);
    }
    out.push_str(seg);
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Sub {
    /// A child invocation's parent-key value, as the parent produced it.
    Parent(String),
    /// A component already in key form (a product tuple, a parsed segment).
    Encoded(String),
    /// A child invocation's parent-key value with its JSON type: its scheme-3
    /// rendering and the text earlier schemes rendered it from.
    Typed {
        typed: String,
        text: String,
        is_string: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Head {
    Parts {
        tenant: Option<String>,
        pipeline: String,
        row: Option<String>,
        sub: Option<Sub>,
    },
    /// An invocation key [`StateKey::render`] produced earlier.
    Rendered(String),
}

/// A state key built from its components. See the [module docs](self).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StateKey {
    head: Head,
    shard: Option<String>,
    suffix: Option<KeySuffix>,
}

impl StateKey {
    /// The pipeline-level key namespace of `pipeline` (no row yet).
    pub fn pipeline(pipeline: impl Into<String>) -> Self {
        Self {
            head: Head::Parts {
                tenant: None,
                pipeline: pipeline.into(),
                row: None,
                sub: None,
            },
            shard: None,
            suffix: None,
        }
    }

    /// `{pipeline}::{row}` — a matrix row's (or topology sink node's) key.
    pub fn invocation(pipeline: impl Into<String>, row: impl Into<String>) -> Self {
        Self::pipeline(pipeline).with_row(row)
    }

    /// A key derived from an invocation key [`render`](Self::render) already
    /// produced — the base the per-invocation markers hang off.
    pub fn from_rendered(base: impl Into<String>) -> Self {
        Self {
            head: Head::Rendered(base.into()),
            shard: None,
            suffix: None,
        }
    }

    /// Place the key under `tenant` (`{tenant}::{pipeline}::…`, #709).
    pub fn with_tenant(mut self, tenant: Option<impl Into<String>>) -> Self {
        if let Head::Parts { tenant: t, .. } = &mut self.head {
            *t = tenant.map(Into::into);
        }
        self
    }

    /// The matrix row / topology node id.
    pub fn with_row(mut self, id: impl Into<String>) -> Self {
        if let Head::Parts { row, .. } = &mut self.head {
            *row = Some(id.into());
        }
        self
    }

    /// A child invocation's parent-key value, raw (a string); rendered through
    /// [`encode_component`] (and tagged `_s.` under scheme 3 when it starts
    /// like a type tag). Prefer [`with_parent_value`](Self::with_parent_value)
    /// when the value's JSON type is known.
    pub fn with_parent_key(mut self, raw: impl Into<String>) -> Self {
        if let Head::Parts { sub, .. } = &mut self.head {
            *sub = Some(Sub::Parent(raw.into()));
        }
        self
    }

    /// A child invocation's parent-key value, typed: the number `1` and the
    /// string `"1"` render as different keys (scheme 3). Earlier schemes
    /// rendered both from the value's text (a string unquoted, anything else
    /// as JSON), which [`legacy_renderings`](Self::legacy_renderings) keeps.
    pub fn with_parent_value(mut self, value: &serde_json::Value) -> Self {
        use serde_json::Value;
        let is_string = value.is_string();
        let (typed, text) = match value {
            Value::String(s) => (typed_string(s), s.clone()),
            other => {
                let tag = match other {
                    Value::Number(_) => 'n',
                    Value::Bool(_) => 'b',
                    Value::Null => 'z',
                    Value::Array(_) => 'a',
                    _ => 'o',
                };
                let text = other.to_string();
                (encode_component(&format!("_{tag}.{text}"), true), text)
            }
        };
        if let Head::Parts { sub, .. } = &mut self.head {
            *sub = Some(Sub::Typed {
                typed,
                text,
                is_string,
            });
        }
        self
    }

    /// A sub-invocation component already in key form (a product tuple suffix).
    pub fn with_sub(mut self, encoded: impl Into<String>) -> Self {
        if let Head::Parts { sub, .. } = &mut self.head {
            *sub = Some(Sub::Encoded(encoded.into()));
        }
        self
    }

    /// A shard of the invocation (`{base}::{shard}`).
    pub fn with_shard(mut self, shard: impl Into<String>) -> Self {
        self.shard = Some(shard.into());
        self
    }

    /// A marker suffix.
    pub fn with_suffix(mut self, suffix: KeySuffix) -> Self {
        self.suffix = Some(suffix);
        self
    }

    /// The tenant, when the key is built from components.
    pub fn tenant(&self) -> Option<&str> {
        match &self.head {
            Head::Parts { tenant, .. } => tenant.as_deref(),
            Head::Rendered(_) => None,
        }
    }

    /// The pipeline name, when the key is built from components.
    pub fn pipeline_name(&self) -> Option<&str> {
        match &self.head {
            Head::Parts { pipeline, .. } => Some(pipeline),
            Head::Rendered(_) => None,
        }
    }

    /// The row id, when the key is built from components.
    pub fn row(&self) -> Option<&str> {
        match &self.head {
            Head::Parts { row, .. } => row.as_deref(),
            Head::Rendered(_) => None,
        }
    }

    /// The rendered sub-invocation component.
    pub fn sub(&self) -> Option<String> {
        match &self.head {
            Head::Parts { sub: Some(s), .. } => Some(render_sub(s, KEY_SCHEME_VERSION)),
            _ => None,
        }
    }

    /// The shard id.
    pub fn shard(&self) -> Option<&str> {
        self.shard.as_deref()
    }

    /// The marker suffix.
    pub fn suffix(&self) -> Option<&KeySuffix> {
        self.suffix.as_ref()
    }

    /// `[{tenant}::]{pipeline}` — the first segments of every key of the
    /// pipeline; for a key built from a rendering, that rendering.
    pub fn namespace(&self) -> String {
        match &self.head {
            Head::Parts {
                tenant, pipeline, ..
            } => {
                let mut s = String::new();
                if let Some(t) = tenant {
                    push(&mut s, t);
                }
                push(&mut s, pipeline);
                s
            }
            Head::Rendered(base) => base.clone(),
        }
    }

    /// The prefix every key under this one starts with (`{key}::`).
    pub fn children_prefix(&self) -> String {
        format!("{}{KEY_SEPARATOR}", self.render())
    }

    /// The key under the current scheme.
    pub fn render(&self) -> String {
        self.render_scheme(KEY_SCHEME_VERSION)
    }

    /// The key as scheme `version` rendered it.
    pub fn render_scheme(&self, version: u32) -> String {
        let mut s = match &self.head {
            Head::Parts { row, sub, .. } => {
                let mut s = self.namespace();
                if let Some(row) = row {
                    push(&mut s, row);
                }
                if let Some(sub) = sub {
                    push(&mut s, &render_sub(sub, version));
                }
                s
            }
            Head::Rendered(base) => base.clone(),
        };
        if let Some(shard) = &self.shard {
            push(&mut s, shard);
        }
        if let Some(suffix) = &self.suffix {
            suffix.render_into(&mut s);
        }
        s
    }

    /// Every distinct, valid key an earlier scheme rendered for this key, newest
    /// scheme first — where [`migrate_state_key`] looks when the current key
    /// holds nothing.
    pub fn legacy_renderings(&self) -> Vec<String> {
        let current = self.render();
        let mut out: Vec<String> = Vec::new();
        for version in (1..KEY_SCHEME_VERSION).rev() {
            if version < 4 && self.sub_is_marker_name() {
                continue;
            }
            let old = self.render_scheme(version);
            if old != current
                && !out.contains(&old)
                && crate::state::validate_state_key(&old).is_ok()
            {
                out.push(old);
            }
        }
        out
    }

    /// Whether the parent-key value is a marker segment, which schemes before
    /// 4 rendered as the row's marker key itself.
    fn sub_is_marker_name(&self) -> bool {
        match &self.head {
            Head::Parts {
                sub: Some(Sub::Parent(raw)),
                ..
            } => is_marker_name(raw),
            Head::Parts {
                sub:
                    Some(Sub::Typed {
                        text,
                        is_string: true,
                        ..
                    }),
                ..
            } => is_marker_name(text),
            _ => false,
        }
    }

    /// Decode `key` under the namespace `[{tenant}::]{pipeline}`; `None` when it
    /// is outside it. A shard id cannot be told from a sub component, so it is
    /// returned as part of [`sub`](Self::sub); the rendering round-trips.
    pub fn parse(tenant: Option<&str>, pipeline: &str, key: &str) -> Option<Self> {
        let ns = StateKey::pipeline(pipeline).with_tenant(tenant).namespace();
        let rest = key.strip_prefix(&ns)?.strip_prefix(KEY_SEPARATOR)?;
        if rest.is_empty() {
            return None;
        }
        let segs: Vec<&str> = rest.split(KEY_SEPARATOR).collect();
        let join = |s: &[&str]| s.join(KEY_SEPARATOR);
        let base = StateKey::pipeline(pipeline).with_tenant(tenant);
        match segs[0] {
            "__replication__" if segs.len() == 1 => {
                return Some(base.with_suffix(KeySuffix::Replication));
            }
            "__schedule__" if segs.len() == 1 => {
                return Some(base.with_suffix(KeySuffix::Schedule));
            }
            "__backfill__" if segs.len() > 1 => {
                return Some(base.with_suffix(KeySuffix::Backfill(join(&segs[1..]))));
            }
            "__serve_backfill__" if segs.len() > 1 => {
                return Some(base.with_suffix(KeySuffix::ServeBackfill(join(&segs[1..]))));
            }
            _ => {}
        }
        let marker = segs.iter().enumerate().skip(1).find_map(|(i, s)| {
            let suffix = match *s {
                "__sla__" if i + 1 == segs.len() => KeySuffix::Sla,
                "__profiling__" if i + 1 == segs.len() => KeySuffix::Profiling,
                "__status__" if i + 1 == segs.len() => KeySuffix::Status,
                "__lease__" if i + 1 == segs.len() => KeySuffix::Lease,
                "__fan_out__" if i + 1 == segs.len() => KeySuffix::FanOut,
                "__rollback__" if i + 1 < segs.len() => {
                    KeySuffix::RollbackRun(join(&segs[i + 1..]))
                }
                "__rollback__" => KeySuffix::RollbackIndex,
                _ => return None,
            };
            Some((i, suffix))
        });
        let end = marker.as_ref().map_or(segs.len(), |(i, _)| *i);
        // A backfill unit's row id is `backfill::{range hash}::{unit}`.
        let row_end = if segs[0] == "backfill" && end > 1 {
            end
        } else {
            1
        };
        let mut parsed = base.with_row(join(&segs[..row_end]));
        if end > row_end {
            parsed = parsed.with_sub(join(&segs[row_end..end]));
        }
        if let Some((_, suffix)) = marker {
            parsed = parsed.with_suffix(suffix);
        }
        Some(parsed)
    }
}

/// Segments a key uses for its markers.
const MARKER_NAMES: &[&str] = &[
    "__sla__",
    "__profiling__",
    "__status__",
    "__lease__",
    "__rollback__",
    "__replication__",
    "__backfill__",
    "__serve_backfill__",
];

fn is_marker_name(raw: &str) -> bool {
    MARKER_NAMES.contains(&raw)
}

fn render_sub(sub: &Sub, version: u32) -> String {
    match sub {
        Sub::Parent(raw) if version >= 4 && is_marker_name(raw) => {
            encode_component(&format!("_s.{raw}"), true)
        }
        Sub::Typed {
            text,
            is_string: true,
            ..
        } if version >= 4 && is_marker_name(text) => encode_component(&format!("_s.{text}"), true),
        Sub::Parent(raw) if version >= 3 => typed_string(raw),
        Sub::Parent(raw) if version >= 2 => encode_component(raw, true),
        Sub::Parent(raw) => raw.clone(),
        Sub::Typed { typed, .. } if version >= 3 => typed.clone(),
        Sub::Typed { text, .. } if version >= 2 => encode_component(text, true),
        Sub::Typed { text, .. } => text.clone(),
        Sub::Encoded(s) => s.clone(),
    }
}

/// The type tags scheme 3 renders a non-string parent key with (`_n.42`).
const TYPE_TAGS: &[char] = &['s', 'n', 'b', 'z', 'a', 'o'];

/// A string parent key under scheme 3: as scheme 2 rendered it, unless it
/// starts like a type tag, which would let it collide with a non-string
/// value — then it is tagged `_s.` itself.
fn typed_string(raw: &str) -> String {
    let mut chars = raw.chars();
    let tag_like = chars.next() == Some('_')
        && chars.next().is_some_and(|c| TYPE_TAGS.contains(&c))
        && chars.next() == Some('.');
    if tag_like {
        encode_component(&format!("_s.{raw}"), true)
    } else {
        encode_component(raw, true)
    }
}

impl std::fmt::Display for StateKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.render())
    }
}

/// Render one raw value as a state-key component (#789 CLI-52/CLI-53). A value
/// made only of state-key characters is kept as is; anything else (an email, a
/// space, non-ASCII, `::`, an over-long value) becomes a readable prefix plus a
/// stable 64-bit hash of the raw value. `allow_separators` admits `:` and `/`
/// (a child's parent key, which stands alone after `::`); a path-like value
/// whose `/` segments a state key may not hold (empty, `.`, `..`, dot-leading)
/// is hashed too, so the rendered key always passes
/// [`validate_state_key`](crate::state::validate_state_key).
pub fn encode_component(raw: &str, allow_separators: bool) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.');
    let legal = |c: char| plain(c) || (allow_separators && matches!(c, ':' | '/'));
    if !raw.is_empty()
        && raw.len() <= COMPONENT_MAX
        && raw.chars().all(legal)
        && !raw.contains(KEY_SEPARATOR)
        && !raw.starts_with(':')
        && !raw.ends_with(':')
        && (!raw.contains('/')
            || raw
                .split('/')
                .all(|seg| !seg.is_empty() && !seg.starts_with('.')))
    {
        return raw.to_owned();
    }
    let readable: String = raw.chars().filter(|c| plain(*c)).take(32).collect();
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in raw.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{readable}.h{hash:016x}")
}

/// The row id of one backfill unit's invocation, `backfill::{range hash}::{unit}`
/// — namespaced away from every live row's key.
pub fn backfill_unit_row(range_hash: &str, unit: &str) -> String {
    ["backfill", range_hash, unit].join(KEY_SEPARATOR)
}

/// What [`migrate_state_key`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum KeyMigration {
    /// The current key already holds a value; nothing was looked up.
    Current,
    /// No candidate holds a value: a genuine first run.
    Fresh,
    /// The value under `from` now lives under the current key.
    Moved {
        /// The earlier key the value was found under.
        from: String,
    },
}

/// Move a value an earlier key scheme (or a renamed row) left under one of
/// `candidates` to `key`, when `key` holds nothing.
///
/// The first candidate holding a value wins. The value is claimed with
/// [`StateStore::compare_and_put`] against an absent entry, so a run that wrote
/// `key` meanwhile is never overwritten; the old key is deleted afterwards. A
/// crash in between leaves the value under both keys, and the next run sees the
/// current key and moves nothing. Counted in
/// `faucet_state_key_migrations_total{outcome}`.
pub async fn migrate_state_key(
    store: &dyn StateStore,
    key: &str,
    candidates: &[String],
) -> Result<KeyMigration, FaucetError> {
    if candidates.is_empty() {
        return Ok(KeyMigration::Fresh);
    }
    if store.get(key).await?.is_some() {
        return Ok(KeyMigration::Current);
    }
    for old in candidates.iter().filter(|c| c.as_str() != key) {
        let Some(value) = store.get(old).await? else {
            continue;
        };
        if !store.compare_and_put(key, None, &value).await? {
            metrics::counter!("faucet_state_key_migrations_total", "outcome" => "raced")
                .increment(1);
            return Ok(KeyMigration::Current);
        }
        if let Err(e) = store.delete(old).await {
            tracing::warn!(key = %old, error = %e, "legacy state key could not be removed");
        }
        metrics::counter!("faucet_state_key_migrations_total", "outcome" => "moved").increment(1);
        tracing::info!(from = %old, to = key, "moved state from the key an earlier release used");
        return Ok(KeyMigration::Moved { from: old.clone() });
    }
    Ok(KeyMigration::Fresh)
}

/// The refusal for a source whose legacy keys cannot be adopted on sight
/// ([`Source::legacy_state_keys_need_validation`](crate::Source)): when `key`
/// holds nothing and a legacy key holds a bookmark, fail naming both keys.
/// Nothing is moved or deleted.
pub async fn refuse_unvalidated_legacy(
    store: &dyn StateStore,
    key: &str,
    candidates: &[String],
) -> Result<(), FaucetError> {
    if store.get(key).await?.is_some() {
        return Ok(());
    }
    for old in candidates.iter().filter(|c| c.as_str() != key) {
        if store.get(old).await?.is_some() {
            return Err(FaucetError::State(format!(
                "state key '{key}' is empty but the earlier key '{old}' holds a bookmark. The \
                 earlier key named no server identity, so it may belong to another source and is \
                 not adopted automatically. If it is this source's, read it with \
                 `faucet state show {old}` and copy it with `faucet state set {key} <bookmark>`; \
                 to start fresh, delete '{old}'"
            )));
        }
    }
    Ok(())
}

/// Bring a bookmark held under a key the source used to derive differently
/// onto its current key, by the source's own rule: adopted on sight when its
/// earlier keys are unambiguous, refused with both keys named when they
/// ([`Source::legacy_state_keys_need_validation`](crate::Source)) could belong
/// to another source. The one path every caller (the pipeline and the CLI's
/// overwrite checkpoint) goes through.
pub async fn adopt_legacy_keys<S: crate::Source + ?Sized>(
    store: &dyn StateStore,
    key: &str,
    source: &S,
) -> Result<(), FaucetError> {
    let legacy = source.legacy_state_keys();
    if legacy.is_empty() {
        return Ok(());
    }
    if source.legacy_state_keys_need_validation() {
        refuse_unvalidated_legacy(store, key, &legacy).await
    } else {
        migrate_state_key(store, key, &legacy).await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn typed_parent_keys_tag_null_and_arrays() {
        let inv = || StateKey::invocation("p", "r");
        let null = inv().with_parent_value(&json!(null)).render();
        assert!(null.starts_with("p::r::_z."), "{null}");
        let arr = inv().with_parent_value(&json!([1])).render();
        assert!(arr.starts_with("p::r::_a."), "{arr}");
        assert_ne!(null, arr);
        crate::state::validate_state_key(&arr).unwrap();
    }
    use super::*;
    use crate::state::MemoryStateStore;
    use serde_json::json;

    #[test]
    fn a_marker_named_parent_key_never_renders_as_the_marker() {
        let lease = StateKey::invocation("p", "row").with_suffix(KeySuffix::Lease);
        for key in [
            StateKey::invocation("p", "row").with_parent_key("__lease__"),
            StateKey::invocation("p", "row").with_parent_value(&serde_json::json!("__lease__")),
        ] {
            assert_eq!(key.render(), "p::row::_s.__lease__");
            assert_ne!(key.render(), lease.render());
            assert_eq!(key.render_scheme(3), lease.render());
            assert!(
                key.legacy_renderings().is_empty(),
                "the marker is never adopted"
            );
            let parsed = StateKey::parse(None, "p", &key.render()).unwrap();
            assert_eq!(parsed.render(), key.render());
        }
        let plain = StateKey::invocation("p", "row").with_parent_key("__other__");
        assert_eq!(plain.render(), "p::row::__other__");
    }

    #[test]
    fn a_path_like_parent_key_always_renders_a_valid_state_key() {
        for raw in ["exports/2026/", "a//b", "a/./b", "a/../b", "x/.cfg", "/abs"] {
            let key = StateKey::invocation("p", "files")
                .with_parent_key(raw)
                .render();
            crate::state::validate_state_key(&key).unwrap_or_else(|e| panic!("{raw}: {e}"));
            assert!(key.contains(".h"), "{raw} is hashed: {key}");
        }
        // A well-formed path is still kept readable.
        assert_eq!(
            StateKey::invocation("p", "files")
                .with_parent_key("exports/2026")
                .render(),
            "p::files::exports/2026"
        );
    }

    #[test]
    fn renders_every_kind() {
        let inv = StateKey::invocation("p", "r");
        assert_eq!(inv.render(), "p::r");
        assert_eq!(StateKey::pipeline("p").render(), "p");
        assert_eq!(
            StateKey::invocation("p", "r")
                .with_tenant(Some("acme"))
                .render(),
            "acme::p::r"
        );
        assert_eq!(inv.clone().with_parent_key("42").render(), "p::r::42");
        assert_eq!(inv.clone().with_sub("a:1/b:2").render(), "p::r::a:1/b:2");
        assert_eq!(inv.clone().with_shard("s3").render(), "p::r::s3");
        let cases = [
            (KeySuffix::Sla, "p::r::__sla__"),
            (KeySuffix::Profiling, "p::r::__profiling__"),
            (KeySuffix::RollbackIndex, "p::r::__rollback__"),
            (KeySuffix::RollbackRun("x".into()), "p::r::__rollback__::x"),
            (KeySuffix::Status, "p::r::__status__"),
            (KeySuffix::Lease, "p::r::__lease__"),
            (KeySuffix::FanOut, "p::r::__fan_out__"),
        ];
        for (suffix, want) in cases {
            assert!(!suffix.is_pipeline_level());
            assert_eq!(inv.clone().with_suffix(suffix).render(), want);
        }
        for (suffix, want) in [
            (KeySuffix::Replication, "p::__replication__"),
            (KeySuffix::Schedule, "p::__schedule__"),
            (KeySuffix::Backfill("h".into()), "p::__backfill__::h"),
            (
                KeySuffix::ServeBackfill("h".into()),
                "p::__serve_backfill__::h",
            ),
        ] {
            assert!(suffix.is_pipeline_level());
            assert_eq!(StateKey::pipeline("p").with_suffix(suffix).render(), want);
        }
        assert_eq!(
            StateKey::from_rendered("p::r::7")
                .with_suffix(KeySuffix::Status)
                .to_string(),
            "p::r::7::__status__"
        );
        assert_eq!(
            KeySuffix::RollbackRun("x".into()).render(),
            "__rollback__::x"
        );
        assert_eq!(inv.children_prefix(), "p::r::");
        assert_eq!(KeySuffix::Lease.tail(), "::__lease__");
    }

    #[test]
    fn accessors_report_components() {
        let k = StateKey::invocation("p", "r")
            .with_tenant(Some("t"))
            .with_parent_key("a b")
            .with_shard("s")
            .with_suffix(KeySuffix::Lease);
        assert_eq!(k.tenant(), Some("t"));
        assert_eq!(k.pipeline_name(), Some("p"));
        assert_eq!(k.row(), Some("r"));
        assert_eq!(k.sub(), Some(encode_component("a b", true)));
        assert_eq!(k.shard(), Some("s"));
        assert_eq!(k.suffix(), Some(&KeySuffix::Lease));
        assert_eq!(k.namespace(), "t::p");
        let r = StateKey::from_rendered("x::y")
            .with_tenant(Some("ignored"))
            .with_row("ignored")
            .with_parent_key("ignored")
            .with_sub("ignored");
        assert_eq!(r.render(), "x::y");
        assert_eq!(
            (r.tenant(), r.pipeline_name(), r.row(), r.sub()),
            (None, None, None, None)
        );
        assert_eq!(r.namespace(), "x::y");
        assert_eq!(StateKey::invocation("p", "r").sub(), None);
    }

    #[test]
    fn parent_keys_are_encoded_and_remember_the_verbatim_scheme() {
        let k = StateKey::invocation("p", "r").with_parent_key("a b");
        assert_ne!(k.render(), "p::r::a b");
        assert_eq!(k.render_scheme(1), "p::r::a b");
        // `a b` is not a valid key, so scheme 1 has nothing to offer.
        assert!(k.legacy_renderings().is_empty());
        let k = StateKey::invocation("p", "r").with_parent_key("x::y");
        assert_eq!(k.legacy_renderings(), vec!["p::r::x::y".to_string()]);
        let k = StateKey::invocation("p", "r").with_parent_key("plain");
        assert!(k.legacy_renderings().is_empty());
    }

    #[test]
    fn typed_parent_keys_keep_numbers_and_strings_apart() {
        let inv = || StateKey::invocation("p", "r");
        let num = inv().with_parent_value(&json!(1));
        let text = inv().with_parent_value(&json!("1"));
        assert_eq!(num.render(), "p::r::_n.1");
        assert_eq!(text.render(), "p::r::1");
        assert_ne!(num.render(), text.render());
        // Both rendered `p::r::1` under scheme 2, where the number migrates from.
        assert_eq!(num.render_scheme(2), "p::r::1");
        assert_eq!(num.legacy_renderings(), vec!["p::r::1".to_string()]);
        assert!(
            text.legacy_renderings().is_empty(),
            "a plain string never moves"
        );
        // A string parent key equals `with_parent_key` of the same text.
        assert_eq!(text, inv().with_parent_value(&json!("1")));
        assert_eq!(text.render(), inv().with_parent_key("1").render());
        // A string shaped like a tag is tagged itself.
        let fake = inv().with_parent_value(&json!("_n.1"));
        assert_eq!(fake.render(), "p::r::_s._n.1");
        assert_eq!(fake.legacy_renderings(), vec!["p::r::_n.1".to_string()]);
        assert_eq!(inv().with_parent_key("_n.1").render(), "p::r::_s._n.1");
        for (v, want) in [
            (json!(true), "p::r::_b.true"),
            (json!(-2.5), "p::r::_n.-2.5"),
        ] {
            assert_eq!(inv().with_parent_value(&v).render(), want);
        }
        let obj = inv().with_parent_value(&json!({"a": 1})).render();
        assert!(obj.starts_with("p::r::_o.a1.h"), "{obj}");
        crate::state::validate_state_key(&obj).unwrap();
        assert_eq!(num.render_scheme(1), "p::r::1");
    }

    #[test]
    fn encode_component_keeps_legal_values_and_hashes_the_rest() {
        assert_eq!(encode_component("cust-42_a.b", false), "cust-42_a.b");
        assert_eq!(encode_component("a/b:c", true), "a/b:c");
        assert_ne!(encode_component("a/b:c", false), "a/b:c");
        for raw in ["", "x::y", ":x", "y:", "émoji", &"z".repeat(65)] {
            let c = encode_component(raw, true);
            assert!(c.contains(".h"), "{raw:?} → {c}");
            crate::state::validate_state_key(&format!("p::r::{c}")).unwrap();
        }
    }

    #[test]
    fn parse_round_trips_every_kind() {
        let keys = [
            "p::r",
            "p::r::42",
            "p::r::a:1/b:2",
            "p::r::__sla__",
            "p::r::__profiling__",
            "p::r::__rollback__",
            "p::r::__rollback__::run1",
            "p::r::7::__status__",
            "p::r::__lease__",
            "p::__replication__",
            "p::__backfill__::abc",
            "p::__serve_backfill__::abc",
            "p::backfill::h::2026-01-01",
            "p::backfill::h::u1::__status__",
            "p::backfill",
        ];
        for key in keys {
            let k = StateKey::parse(None, "p", key).unwrap_or_else(|| panic!("{key}"));
            assert_eq!(k.render(), key);
        }
        assert_eq!(backfill_unit_row("h", "u"), "backfill::h::u");
        let k = StateKey::parse(None, "p", "p::backfill::h::u1::__lease__").unwrap();
        assert_eq!(k.row(), Some("backfill::h::u1"));
        assert_eq!(k.suffix(), Some(&KeySuffix::Lease));
        let k = StateKey::parse(Some("t"), "p", "t::p::r::9").unwrap();
        assert_eq!(
            (k.tenant(), k.row(), k.sub()),
            (Some("t"), Some("r"), Some("9".into()))
        );
        assert!(StateKey::parse(None, "p", "q::r").is_none());
        assert!(StateKey::parse(None, "p", "p::").is_none());
        assert!(StateKey::parse(None, "p", "px::r").is_none());
    }

    #[tokio::test]
    async fn migration_moves_once_and_never_clobbers() {
        let store = MemoryStateStore::new();
        assert_eq!(
            migrate_state_key(&store, "p::new", &[]).await.unwrap(),
            KeyMigration::Fresh
        );
        assert_eq!(
            migrate_state_key(&store, "p::new", &["p::old".into()])
                .await
                .unwrap(),
            KeyMigration::Fresh
        );
        store.put("p::old", &json!({"page": 3})).await.unwrap();
        assert_eq!(
            migrate_state_key(&store, "p::new", &["p::new".into(), "p::old".into()])
                .await
                .unwrap(),
            KeyMigration::Moved {
                from: "p::old".into()
            }
        );
        assert_eq!(store.get("p::new").await.unwrap(), Some(json!({"page": 3})));
        assert_eq!(store.get("p::old").await.unwrap(), None);
        store.put("p::old", &json!(1)).await.unwrap();
        assert_eq!(
            migrate_state_key(&store, "p::new", &["p::old".into()])
                .await
                .unwrap(),
            KeyMigration::Current
        );
        assert_eq!(store.get("p::new").await.unwrap(), Some(json!({"page": 3})));
    }

    struct Racing(MemoryStateStore);

    #[async_trait::async_trait]
    impl StateStore for Racing {
        async fn get(&self, key: &str) -> Result<Option<serde_json::Value>, FaucetError> {
            self.0.get(key).await
        }
        async fn put(&self, key: &str, value: &serde_json::Value) -> Result<(), FaucetError> {
            self.0.put(key, value).await
        }
        async fn delete(&self, key: &str) -> Result<(), FaucetError> {
            self.0.delete(key).await
        }
        async fn compare_and_put(
            &self,
            _key: &str,
            _expected: Option<&serde_json::Value>,
            _value: &serde_json::Value,
        ) -> Result<bool, FaucetError> {
            Ok(false)
        }
    }

    /// Removes nothing: every delete fails.
    struct Sticky(MemoryStateStore);

    #[async_trait::async_trait]
    impl StateStore for Sticky {
        async fn get(&self, key: &str) -> Result<Option<serde_json::Value>, FaucetError> {
            self.0.get(key).await
        }
        async fn put(&self, key: &str, value: &serde_json::Value) -> Result<(), FaucetError> {
            self.0.put(key, value).await
        }
        async fn delete(&self, _key: &str) -> Result<(), FaucetError> {
            Err(FaucetError::State("read-only".into()))
        }
    }

    /// A legacy key that cannot be removed still moves: the value is under the
    /// current key, and the stale copy is left behind (a later run sees the
    /// current key first).
    #[tokio::test]
    async fn a_legacy_key_that_cannot_be_removed_still_moves() {
        let store = Sticky(MemoryStateStore::new());
        store.put("p::old", &json!(2)).await.unwrap();
        migrate_state_key(&store, "p::new", &["p::old".into()])
            .await
            .unwrap();
        assert_eq!(store.get("p::new").await.unwrap(), Some(json!(2)));
        assert_eq!(store.get("p::old").await.unwrap(), Some(json!(2)));
        let racing = Racing(MemoryStateStore::new());
        racing.put("k", &json!(1)).await.unwrap();
        racing.delete("k").await.unwrap();
        assert_eq!(racing.get("k").await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_concurrent_writer_wins_the_race() {
        let store = Racing(MemoryStateStore::new());
        store.put("p::old", &json!(1)).await.unwrap();
        assert_eq!(
            migrate_state_key(&store, "p::new", &["p::old".into()])
                .await
                .unwrap(),
            KeyMigration::Current
        );
        assert_eq!(store.get("p::old").await.unwrap(), Some(json!(1)));
    }
}

#[cfg(test)]
mod refuse_tests {
    use super::*;
    use crate::state::MemoryStateStore;
    use serde_json::json;

    #[tokio::test]
    async fn an_unvalidated_legacy_bookmark_is_refused_not_adopted() {
        let store = MemoryStateStore::new();
        let old = vec!["old".to_string()];
        refuse_unvalidated_legacy(&store, "new", &old)
            .await
            .unwrap();
        store
            .put("old", &json!({"file": "binlog.000001", "pos": 4}))
            .await
            .unwrap();
        let err = refuse_unvalidated_legacy(&store, "new", &old)
            .await
            .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("'new'") && text.contains("'old'"), "{text}");
        assert!(text.contains("faucet state show old"), "{text}");
        assert!(store.get("new").await.unwrap().is_none());
        assert!(store.get("old").await.unwrap().is_some());
        store.put("new", &json!(1)).await.unwrap();
        refuse_unvalidated_legacy(&store, "new", &old)
            .await
            .unwrap();
    }

    struct Legacy {
        validate: bool,
    }

    #[async_trait::async_trait]
    impl crate::Source for Legacy {
        async fn fetch_with_context(
            &self,
            _context: &std::collections::HashMap<String, serde_json::Value>,
        ) -> Result<Vec<serde_json::Value>, FaucetError> {
            Ok(Vec::new())
        }

        fn legacy_state_keys(&self) -> Vec<String> {
            vec!["old".to_string()]
        }

        fn legacy_state_keys_need_validation(&self) -> bool {
            self.validate
        }
    }

    /// F11: one helper decides adopt-or-refuse for every caller.
    #[tokio::test]
    async fn adopt_legacy_keys_follows_the_sources_own_rule() {
        let store = MemoryStateStore::new();
        store.put("old", &json!(1)).await.unwrap();
        adopt_legacy_keys(&store, "new", &Legacy { validate: true })
            .await
            .unwrap_err();
        assert!(store.get("new").await.unwrap().is_none());
        adopt_legacy_keys(&store, "new", &Legacy { validate: false })
            .await
            .unwrap();
        assert_eq!(store.get("new").await.unwrap(), Some(json!(1)));
        assert!(store.get("old").await.unwrap().is_none());
    }
}
