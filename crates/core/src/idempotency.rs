//! Exactly-once / idempotent delivery primitives.
//!
//! The pipeline issues a monotonic **commit token** for every page that carries
//! a bookmark. The token is persisted in the [`StateStore`](crate::state::StateStore)
//! value next to the bookmark and committed inside the sink's own transaction,
//! so a crash between "sink durably wrote" and "state persisted" is resolved on
//! resume by skipping pages the sink already committed. See
//! `docs/superpowers/specs/2026-06-09-exactly-once-delivery-design.md`.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Delivery guarantee for a pipeline run.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryMode {
    /// Today's behaviour: a page may be re-delivered after a crash between the
    /// sink write and the bookmark persist. Downstream must tolerate duplicates.
    #[default]
    AtLeastOnce,
    /// The sink durably records a per-page commit token atomically with the
    /// data; on resume the pipeline skips already-committed pages. Requires a
    /// state store, an idempotent sink, and a deterministic-replay source.
    ExactlyOnce,
}

/// How faithfully a [`Source`](crate::Source) **replays** its record stream
/// when resumed from a bookmark.
///
/// This is the source-side capability the effectively-once *atomic-watermark*
/// mechanism depends on: after a crash the pipeline re-anchors the source at a
/// persisted position, and correctness requires that nothing before that
/// position is re-emitted and nothing after it is skipped.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayGuarantee {
    /// Resuming from a bookmark may replay a *different* record stream
    /// (query-based sources whose upstream can mutate, sources without
    /// per-page bookmarks). The default.
    #[default]
    NonDeterministic,
    /// The source emits a complete resume position (bookmark) on **every**
    /// page, and resuming from any such bookmark continues the record stream
    /// at exactly that position — no record before the bookmark is re-emitted
    /// and none after it is skipped (immutable-log sources: CDC WAL/binlog/
    /// change streams, Kafka partitions).
    Deterministic,
}

/// The strongest delivery guarantee a [`Sink`](crate::Sink) can uphold.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkGuarantee {
    /// Plain writes: a replayed page is written again. The default.
    #[default]
    AtLeastOnce,
    /// The sink can dedup by key (`write_mode: upsert` with a configured
    /// `key`): re-applying a record with the same key converges instead of
    /// duplicating.
    KeyedUpsert,
    /// The sink can commit a page's rows **and** a commit token in one atomic
    /// transaction ([`Sink::write_batch_idempotent`](crate::Sink)).
    AtomicWatermark,
}

/// The mechanism through which a pipeline achieves effectively-once delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectivelyOnceMechanism {
    /// Deterministic-replay source + sink that commits data and a per-page
    /// commit token atomically; on resume already-committed pages are skipped
    /// (or the stream is re-anchored at the sink's recorded position).
    AtomicWatermark,
    /// The sink dedups by key (`write_mode: upsert`); replayed records
    /// converge on the same keyed row. Works with any source.
    KeyedUpsert,
}

/// The end-to-end guarantee a *pipeline* provides for a given
/// source × sink × config combination.
///
/// Deliberately no `ExactlyOnce` variant — distributed-consensus exactly-once
/// is not achievable here; effectively-once (idempotent at-least-once: each
/// record is *observably applied* once) is the ceiling, and
/// `delivery: exactly_once` in config is precisely documented as requesting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "guarantee", content = "via")]
pub enum DeliveryGuarantee {
    /// A crash between the sink write and the bookmark persist may re-deliver
    /// a page. Downstream must tolerate duplicates.
    AtLeastOnce,
    /// Idempotent at-least-once: each record is observably applied once.
    EffectivelyOnce(EffectivelyOnceMechanism),
}

impl std::fmt::Display for DeliveryGuarantee {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AtLeastOnce => write!(f, "at-least-once"),
            Self::EffectivelyOnce(EffectivelyOnceMechanism::AtomicWatermark) => {
                write!(f, "effectively-once (atomic watermark)")
            }
            Self::EffectivelyOnce(EffectivelyOnceMechanism::KeyedUpsert) => {
                write!(f, "effectively-once (keyed upsert)")
            }
        }
    }
}

/// Inputs to [`derive_delivery_guarantee`] — the facts about a concrete
/// source × sink × config combination the derivation keys off.
#[derive(Debug, Clone, Copy, Default)]
pub struct GuaranteeInputs {
    /// The source's replay capability.
    pub replay: ReplayGuarantee,
    /// Whether the sink commits data + token atomically
    /// (`Sink::supports_idempotent_writes`).
    pub sink_atomic: bool,
    /// Whether the sink is *configured* to dedup by key — `write_mode: upsert`
    /// (or `delete`) with a non-empty `key` (`Sink::dedups_by_key`).
    pub keyed_upsert_configured: bool,
    /// Whether a durable (non-memory) state store is configured. The
    /// atomic-watermark mechanism persists its cross-restart sequence here.
    pub durable_state: bool,
    /// Whether a DLQ is configured (incompatible with the atomic-watermark
    /// mechanism in this version).
    pub dlq: bool,
}

/// Derive the end-to-end [`DeliveryGuarantee`] a pipeline actually provides.
///
/// Preference order: the atomic-watermark mechanism (strongest bookkeeping,
/// no keyed-schema requirement) when the topology supports it, then keyed
/// upsert, then at-least-once. A sink that is both atomic and keyed reports
/// atomic-watermark when the source replays deterministically, and falls back
/// to keyed upsert otherwise.
pub fn derive_delivery_guarantee(i: &GuaranteeInputs) -> DeliveryGuarantee {
    if i.sink_atomic && i.replay == ReplayGuarantee::Deterministic && i.durable_state && !i.dlq {
        return DeliveryGuarantee::EffectivelyOnce(EffectivelyOnceMechanism::AtomicWatermark);
    }
    if i.keyed_upsert_configured {
        return DeliveryGuarantee::EffectivelyOnce(EffectivelyOnceMechanism::KeyedUpsert);
    }
    DeliveryGuarantee::AtLeastOnce
}

/// Reserved key marking the exactly-once state wrapper object.
const EO_MARKER: &str = "__faucet_eo";
const EO_BOOKMARK: &str = "bookmark";
const EO_SEQ: &str = "seq";

/// Width of the zero-padded decimal token. `u64::MAX` is 20 digits, so 20 makes
/// lexicographic order match numeric order for the full `u64` range.
const TOKEN_WIDTH: usize = 20;

/// Separator between the numeric sequence and the embedded resume bookmark in
/// a commit token. The prefix before it is always the fixed-width sequence.
const TOKEN_BOOKMARK_SEP: char = '#';

/// Render a page sequence as a fixed-width, lexicographically-ordered token.
pub fn format_token(seq: u64) -> String {
    format!("{seq:0TOKEN_WIDTH$}")
}

/// Render a commit token that carries the page's **resume bookmark** alongside
/// the sequence: `"{seq:020}#{bookmark-json}"`.
///
/// Sinks store the token opaquely, so the committed watermark doubles as a
/// durable record of *where the stream stood* when the page committed. On
/// resume the pipeline recovers that position from the sink
/// ([`parse_token_parts`]) and re-anchors the source there — closing the
/// crash window between "sink durably committed" and "state store persisted"
/// without requiring the source to replay identical page boundaries.
pub fn format_token_with_bookmark(seq: u64, bookmark: Option<&Value>) -> String {
    match bookmark {
        Some(bm) => format!("{seq:0TOKEN_WIDTH$}{TOKEN_BOOKMARK_SEP}{bm}"),
        None => format_token(seq),
    }
}

/// Parse the numeric sequence from a token produced by [`format_token`] or
/// [`format_token_with_bookmark`]. Returns `None` on garbage.
pub fn parse_token(s: &str) -> Option<u64> {
    let seq = match s.split_once(TOKEN_BOOKMARK_SEP) {
        Some((prefix, _)) => prefix,
        None => s,
    };
    seq.trim().parse::<u64>().ok()
}

/// Parse a stored commit token into `(seq, embedded_bookmark)`.
///
/// Tokens written before bookmarks were embedded (bare `format_token` output)
/// parse with `bookmark = None`. A bookmark suffix that is not valid JSON also
/// yields `None` for the bookmark — the sequence alone still drives the
/// skip-on-resume path.
pub fn parse_token_parts(s: &str) -> Option<(u64, Option<Value>)> {
    match s.split_once(TOKEN_BOOKMARK_SEP) {
        Some((prefix, suffix)) => {
            let seq = prefix.trim().parse::<u64>().ok()?;
            Some((seq, serde_json::from_str(suffix).ok()))
        }
        None => Some((s.trim().parse::<u64>().ok()?, None)),
    }
}

pub(crate) fn read_watermark(
    scope: &str,
    token: &str,
) -> Result<(u64, Option<Value>), crate::FaucetError> {
    parse_token_parts(token)
        .filter(|(_, bookmark)| bookmark.is_some() || !token.contains(TOKEN_BOOKMARK_SEP))
        .ok_or_else(|| {
            crate::FaucetError::Sink(format!(
                "exactly-once: the destination watermark for scope {scope:?} is malformed"
            ))
        })
}

/// What a destination's stored watermark says about a page about to be
/// written with an exactly-once token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WatermarkCheck {
    /// Nothing at or past this page is stored: write it.
    Behind,
    /// This exact page (same sequence and bookmark) is already committed, by
    /// an earlier attempt of the same write.
    Committed,
    /// Another writer committed this sequence or a later one, with a
    /// different token: the page must not be reported as written.
    Ahead,
}

/// Compare the `stored` watermark of a scope with the `token` of the page
/// about to be written. Only an exact match counts as this page's commit; a
/// stored token without a bookmark (written by a release before bookmarks
/// were embedded) matches on its sequence alone.
pub fn check_watermark(stored: Option<&str>, token: &str) -> WatermarkCheck {
    let Some((stored_seq, stored_bookmark)) = stored.and_then(parse_token_parts) else {
        return WatermarkCheck::Behind;
    };
    let Some(seq) = parse_token(token) else {
        return WatermarkCheck::Behind;
    };
    if stored_seq < seq {
        return WatermarkCheck::Behind;
    }
    let stored = stored.unwrap_or_default().trim();
    let legacy = stored_bookmark.is_none() && !stored.contains(TOKEN_BOOKMARK_SEP);
    if stored == token.trim() || (legacy && stored_seq == seq) {
        WatermarkCheck::Committed
    } else {
        WatermarkCheck::Ahead
    }
}

/// The error for a page whose scope already holds another writer's commit at
/// or past its sequence ([`WatermarkCheck::Ahead`]). Not retriable: the next
/// run resumes from the destination's watermark.
pub fn watermark_ahead_error(scope: &str, token: &str) -> crate::FaucetError {
    let page = parse_token(token).map_or_else(|| token.to_string(), |s| s.to_string());
    crate::FaucetError::Sink(format!(
        "exactly-once: the destination already holds a commit at or past page {page} \
         for scope {scope:?} (another writer finished it); the next run resumes from \
         the destination's watermark"
    ))
}

/// Wrap a bookmark + sequence into the exactly-once state value.
pub fn wrap_state(bookmark: Option<&Value>, seq: u64) -> Value {
    serde_json::json!({
        EO_MARKER: 1,
        EO_BOOKMARK: bookmark.cloned().unwrap_or(Value::Null),
        EO_SEQ: seq,
    })
}

/// Whether `value` is the exactly-once wrapper (`{"__faucet_eo": 1, …}`).
pub fn is_eo_envelope(value: &Value) -> bool {
    value.get(EO_MARKER).and_then(Value::as_u64) == Some(1)
}

/// Unwrap a stored state value into `(bookmark, seq)`. A versioned envelope
/// (#736) is looked through first.
///
/// A value that is the exactly-once wrapper object unwraps to its inner
/// bookmark + seq. Anything else is treated as a legacy/at-least-once **bare
/// bookmark** with `seq = 0` — so switching an existing pipeline to
/// `exactly_once` resumes cleanly (the sink's own watermark is authoritative).
pub fn unwrap_state(value: &Value) -> (Option<Value>, u64) {
    let peeled = crate::state_version::peel_versioned(value);
    let value = &peeled;
    if let Value::Object(map) = value
        && map.get(EO_MARKER).and_then(Value::as_u64) == Some(1)
    {
        let bookmark = match map.get(EO_BOOKMARK) {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.clone()),
        };
        let seq = map.get(EO_SEQ).and_then(Value::as_u64).unwrap_or(0);
        return (bookmark, seq);
    }
    // Legacy bare bookmark.
    let bookmark = if value.is_null() {
        None
    } else {
        Some(value.clone())
    };
    (bookmark, 0)
}

/// The bookmark an at-least-once run resumes from, given a stored state value
/// whose versioned envelope is already peeled. An exactly-once wrapper yields
/// its inner bookmark (`None` when it has none); any other value, including a
/// bare `null`, is returned unchanged.
pub(crate) fn resume_bookmark(stored: Value) -> Option<Value> {
    if !is_eo_envelope(&stored) {
        return Some(stored);
    }
    unwrap_state(&stored).0
}

/// Whether a stored state value is absent (or a stored `null`), a bare
/// at-least-once bookmark, or the exactly-once envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StateShape {
    /// Nothing stored, or a stored `null`: a stored `null` never restarts from
    /// scratch while the sink holds a position.
    Absent,
    /// A bare bookmark: written by an at-least-once run (or an older binary),
    /// with no sequence.
    Bare,
    /// The exactly-once envelope `{"__faucet_eo": 1, bookmark, seq}`.
    Envelope,
}

/// Classify a stored state value (versioned envelope peeled): its shape, the
/// bookmark it holds and its sequence (`0` for `Absent` and `Bare`). Separate
/// from the public [`unwrap_state`], which keeps treating everything that is
/// not the envelope as a bare bookmark.
pub(crate) fn classify_state(stored: Option<&Value>) -> (StateShape, Option<Value>, u64) {
    let Some(stored) = stored else {
        return (StateShape::Absent, None, 0);
    };
    let peeled = crate::state_version::peel_versioned(stored);
    if peeled.is_null() {
        return (StateShape::Absent, None, 0);
    }
    let (bookmark, seq) = unwrap_state(&peeled);
    if is_eo_envelope(&peeled) {
        (StateShape::Envelope, bookmark, seq)
    } else {
        (StateShape::Bare, bookmark, 0)
    }
}

/// What the sink's stored watermark token says.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum TokenView {
    /// No token stored.
    None,
    /// A token with no usable resume bookmark: written before bookmarks were
    /// embedded, by `adopt_legacy_watermark`, or with a suffix that is not
    /// valid JSON.
    SeqOnly(u64),
    /// A token carrying its page's resume bookmark.
    Bookmarked(u64, Value),
}

/// Read a stored token leniently: a truncated or non-JSON suffix is a
/// sequence-only token; only a sequence that does not parse is `None`.
#[cfg(test)]
pub(crate) fn token_view(token: Option<&str>) -> TokenView {
    match token.and_then(parse_token_parts) {
        None => TokenView::None,
        Some((seq, Some(bm))) => TokenView::Bookmarked(seq, bm),
        Some((seq, None)) => TokenView::SeqOnly(seq),
    }
}

/// How an exactly-once run reconciles the state store with the sink watermark.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Resume {
    /// Nothing to reconcile.
    Nothing,
    /// Re-anchor the source at the token's embedded bookmark and take its
    /// sequence (the crash window between a sink commit and the state write).
    ApplyToken,
    /// Keep the state's bookmark (its position is the newer one) and only
    /// raise the sequence to the sink's, so the next page numbers past the
    /// committed one.
    KeepStateAdoptSeq,
    /// A sequence-only token exactly one page ahead: the single accepted
    /// legacy count-skip (R391), done by `run_stream`.
    CountSkip,
    /// A sequence-only token two or more pages ahead on a state that can name
    /// its own position: replayed pages cannot be aligned.
    Refuse(String),
}

/// The one decision shared by `Pipeline::run`, the topology sink nodes and
/// (for a sequence-only token) the `run_stream` guard. `position_le` is the
/// source's position order: `Some(true)` = the first position is at or before
/// the second.
///
/// | state | token | decision |
/// |---|---|---|
/// | any | none, or sink seq <= state seq | `Nothing` |
/// | Absent / Envelope | bookmarked, sink ahead | `ApplyToken` |
/// | Bare | bookmarked, sink ahead | `ApplyToken` only when `position_le(state, token)` is `Some(true)`, else `KeepStateAdoptSeq` |
/// | Bare | seq-only, sink ahead | `KeepStateAdoptSeq` |
/// | Absent / Envelope | seq-only, one page ahead | `CountSkip` |
/// | Absent / Envelope | seq-only, two or more ahead | `Refuse` |
pub(crate) fn resume_decision(
    shape: StateShape,
    state_bookmark: Option<&Value>,
    state_seq: u64,
    token: &TokenView,
    position_le: impl Fn(&Value, &Value) -> Option<bool>,
) -> Resume {
    let (sink_seq, token_bookmark) = match token {
        TokenView::None => return Resume::Nothing,
        TokenView::SeqOnly(seq) => (*seq, None),
        TokenView::Bookmarked(seq, bm) => (*seq, Some(bm)),
    };
    if sink_seq <= state_seq {
        return Resume::Nothing;
    }
    match (shape, token_bookmark) {
        (StateShape::Absent | StateShape::Envelope, Some(_)) => Resume::ApplyToken,
        (StateShape::Bare, Some(bm)) => match state_bookmark.and_then(|s| position_le(s, bm)) {
            Some(true) => Resume::ApplyToken,
            // The state is the newer position, or the source cannot order the
            // two: keep the state (at most one duplicate page in the
            // old-binary at-least-once -> exactly-once crash window).
            _ => Resume::KeepStateAdoptSeq,
        },
        (StateShape::Bare, None) => Resume::KeepStateAdoptSeq,
        (StateShape::Absent | StateShape::Envelope, None) => {
            match count_skip_gap(sink_seq, state_seq) {
                CountSkipGap::One => Resume::CountSkip,
                CountSkipGap::Wide(gap) => {
                    Resume::Refuse(count_skip_refusal(sink_seq, state_seq, gap))
                }
            }
        }
    }
}

/// How far a sequence-only watermark is ahead of the state's sequence.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CountSkipGap {
    /// Exactly one page: the accepted legacy count-skip.
    One,
    /// Two or more pages.
    Wide(u64),
}

fn count_skip_gap(sink_seq: u64, state_seq: u64) -> CountSkipGap {
    match sink_seq.saturating_sub(state_seq) {
        1 => CountSkipGap::One,
        gap => CountSkipGap::Wide(gap),
    }
}

fn count_skip_refusal(sink_seq: u64, state_seq: u64, gap: u64) -> String {
    format!(
        "the sink's watermark is at seq {sink_seq}, {gap} pages ahead of the state (seq \
         {state_seq}), and the watermark carries no resume position (written by an earlier \
         release), so replayed pages cannot be aligned without risking skipped records. \
         Restore the state store to the sink's position, or reset both"
    )
}

/// The guard in `run_stream` where the legacy count-skip lives: a sequence-only
/// watermark (`token_has_bookmark == false`) ahead of `start_seq` is allowed to
/// skip exactly one page; two or more are refused. A bookmarked token never
/// reaches the skip (`Pipeline::run` and the topology re-anchor it), so a direct
/// caller holding one is not refused. Counts and warns for the one-page skip.
pub(crate) fn count_skip_check(
    scope: &str,
    pipeline: &str,
    row: &str,
    committed_seq: u64,
    start_seq: u64,
    token_has_bookmark: bool,
) -> Result<(), crate::FaucetError> {
    if token_has_bookmark || committed_seq <= start_seq {
        return Ok(());
    }
    match count_skip_gap(committed_seq, start_seq) {
        CountSkipGap::One => {
            tracing::warn!(
                state_key = scope,
                sink_seq = committed_seq,
                state_seq = start_seq,
                "exactly-once: the sink's watermark has no resume position and is one page ahead \
                 of the state; skipping that page by count (its replayed boundaries are assumed \
                 identical)"
            );
            metrics::counter!(
                "faucet_pipeline_legacy_skip_total",
                "pipeline" => pipeline.to_string(),
                "row" => row.to_string()
            )
            .increment(1);
            Ok(())
        }
        CountSkipGap::Wide(gap) => Err(crate::FaucetError::State(format!(
            "exactly-once: for '{scope}': {}",
            count_skip_refusal(committed_seq, start_seq, gap)
        ))),
    }
}

/// The position and sequence an exactly-once run (or topology sink node)
/// starts from once its state is reconciled with the sink's watermark.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Reconciled {
    /// The bookmark the state holds, replaced by the token's when it was applied.
    pub bookmark: Option<Value>,
    /// The sequence the next page follows.
    pub seq: u64,
    /// Whether the token's embedded bookmark replaced the state's, so the
    /// source must be re-anchored there.
    pub token_applied: bool,
}

/// Read the sink's watermark, adopt or refuse a legacy one, and decide through
/// [`resume_decision`] where the run starts. Read-only for the state store (the
/// caller converts a bare state afterwards) and shared by `Pipeline::run` and
/// the topology sink nodes.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn reconcile(
    sink: &dyn crate::Sink,
    position_le: impl Fn(&Value, &Value) -> Option<bool>,
    key: &str,
    shape: StateShape,
    state_bookmark: Option<Value>,
    state_seq: u64,
    destination_static: bool,
) -> Result<Reconciled, crate::FaucetError> {
    let mut seq = state_seq;
    // A watermark an earlier release stored under the unqualified key is
    // adopted, ignored or refused first. A bare state has no sequence to
    // compare with: the legacy sequence only raises the start sequence.
    if shape == StateShape::Bare {
        if let Some(legacy) = sink.legacy_committed_token(key).await?
            && let Some(legacy_seq) = parse_token(&legacy)
        {
            seq = seq.max(legacy_seq);
        }
    } else {
        adopt_legacy_watermark(sink, key, seq, destination_static).await?;
    }
    #[allow(deprecated)] // the engine still drives legacy sinks through this hook until 3b
    let token = sink.last_committed_token(key).await?;
    // The strict read refuses a malformed token.
    let view = match token.as_deref() {
        Some(t) => read_watermark(key, t).map(|(seq, bookmark)| match bookmark {
            Some(bm) => TokenView::Bookmarked(seq, bm),
            None => TokenView::SeqOnly(seq),
        })?,
        None => TokenView::None,
    };
    let sink_seq = match &view {
        TokenView::None => 0,
        TokenView::SeqOnly(s) | TokenView::Bookmarked(s, _) => *s,
    };
    let mut out = Reconciled {
        bookmark: state_bookmark.clone(),
        seq,
        token_applied: false,
    };
    match resume_decision(shape, state_bookmark.as_ref(), seq, &view, position_le) {
        Resume::Nothing | Resume::CountSkip => {}
        Resume::ApplyToken => {
            if let TokenView::Bookmarked(_, bm) = view {
                out.bookmark = Some(bm);
                out.seq = sink_seq;
                out.token_applied = true;
            }
        }
        Resume::KeepStateAdoptSeq => {
            tracing::info!(
                state_key = %key,
                state_seq = seq,
                sink_seq,
                "exactly-once: the sink's watermark is ahead of the state, but the state's \
                 position is not older than the token's; keeping the state's bookmark and \
                 adopting the sequence"
            );
            out.seq = seq.max(sink_seq);
        }
        Resume::Refuse(message) => {
            return Err(crate::FaucetError::State(format!(
                "exactly-once: for '{key}': {message}"
            )));
        }
    }
    Ok(out)
}

/// Register the HELP text of this module's metrics.
pub(crate) fn describe() {
    metrics::describe_counter!(
        "faucet_pipeline_legacy_skip_total",
        "Exactly-once pages skipped by count because the sink's watermark carried no resume position."
    );
}

/// Canonical watermark table the SQL sinks UPSERT the commit token into.
pub const COMMIT_TOKEN_TABLE: &str = "_faucet_commit_token";
/// Watermark column holding the pipeline state-key (`{name}::{row_id}`).
pub const COMMIT_TOKEN_SCOPE_COL: &str = "scope";
/// Watermark column holding the latest committed token.
pub const COMMIT_TOKEN_TOKEN_COL: &str = "token";

/// Iceberg snapshot summary property names.
pub const ICEBERG_SCOPE_PROP: &str = "faucet.commit-scope";
pub const ICEBERG_TOKEN_PROP: &str = "faucet.commit-token";

/// Suffix appended to a destination's name to form the staging relation an
/// in-flight `write_mode: overwrite` run writes into.
///
/// Reserved: the overwrite lifecycle creates, truncates, and **drops** whatever
/// carries this suffix, so a real destination named `<x>__faucet_ovw` would be
/// destroyed by `abort_overwrite`. Every sink derives its staging name from this
/// one constant so the reserved set stays enumerable by a collision check or an
/// orphan sweep (#654 M12).
pub const OVERWRITE_STAGING_SUFFIX: &str = "__faucet_ovw";
/// Suffix of the transient relation the *outgoing* destination is renamed to
/// mid-swap, on backends whose only atomic publish is a rename (MySQL, whose
/// DDL auto-commits so a transaction cannot span the swap).
///
/// Extends [`OVERWRITE_STAGING_SUFFIX`], so a sweep matching the base suffix as
/// a prefix catches this one too.
pub const OVERWRITE_STAGING_OLD_SUFFIX: &str = "__faucet_ovw_old";

/// Config key the CLI sets on every sink instance of one overwrite run (the
/// `begin`, writer and `commit` instances) to a per-run token from
/// [`new_overwrite_run_token`]. A sink that honours it stages under
/// [`overwrite_staging_suffix`]`(Some(token))`, so two concurrent overwrite
/// runs of one destination never drop or share each other's staging.
pub const OVERWRITE_RUN_KEY: &str = "_overwrite_run";

/// Length of an overwrite run token: 8 hex digits of the run's start (Unix
/// seconds) then 6 random hex digits.
pub const OVERWRITE_RUN_TOKEN_LEN: usize = 14;

/// How long another run's tokened staging is presumed in use. A `begin`
/// drops a sibling run's staging only once its token is older than this —
/// the staging of a crashed run. Liveness is judged from the token's start
/// time alone (there is no heartbeat), so the bound is generous: a week,
/// well past any single full refresh. A token stamped ahead of this host's
/// clock (another instance's clock runs fast) counts as live, and the SQL
/// sinks refuse to re-create a staging that was dropped while its target
/// exists rather than swapping in a partial table.
pub const ABANDONED_OVERWRITE_STAGING: std::time::Duration =
    std::time::Duration::from_secs(7 * 24 * 60 * 60);

/// A fresh overwrite run token (see [`OVERWRITE_RUN_KEY`]): lowercase hex,
/// valid unquoted in every SQL dialect, ordered by start time.
pub fn new_overwrite_run_token() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    overwrite_run_token_at(secs, &uuid::Uuid::new_v4().simple().to_string()[..6])
}

fn overwrite_run_token_at(secs: u64, random: &str) -> String {
    format!("{:08x}{random}", secs & 0xffff_ffff)
}

/// Whether `token` has the shape [`new_overwrite_run_token`] produces.
pub fn is_overwrite_run_token(token: &str) -> bool {
    token.len() == OVERWRITE_RUN_TOKEN_LEN
        && token
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The run's start (Unix seconds) a token records.
pub fn overwrite_run_started(token: &str) -> Option<u64> {
    is_overwrite_run_token(token)
        .then(|| u64::from_str_radix(&token[..8], 16).ok())
        .flatten()
}

/// Refuse a value under [`OVERWRITE_RUN_KEY`] that is not a token
/// [`new_overwrite_run_token`] made: it becomes part of a table name.
pub fn check_overwrite_run_token(token: &str) -> Result<(), crate::FaucetError> {
    if is_overwrite_run_token(token) {
        Ok(())
    } else {
        Err(crate::FaucetError::Config(format!(
            "`{OVERWRITE_RUN_KEY}` must be a {OVERWRITE_RUN_TOKEN_LEN}-character lowercase hex \
             overwrite run token, got {token:?}"
        )))
    }
}

/// The name prefix every tokened staging of `table` starts with
/// (`<table>__faucet_ovw_`), for a catalog query listing them.
pub fn overwrite_staging_prefix(table: &str) -> String {
    format!("{table}{OVERWRITE_STAGING_SUFFIX}_")
}

/// `text` as a SQL `LIKE` pattern matching it literally, escaping `%`, `_`
/// and `escape` itself with `escape`.
pub fn like_literal(text: &str, escape: char) -> String {
    let mut out = String::with_capacity(text.len() + 4);
    for c in text.chars() {
        if c == '%' || c == '_' || c == escape {
            out.push(escape);
        }
        out.push(c);
    }
    out
}

/// The staging suffix of an overwrite run: [`OVERWRITE_STAGING_SUFFIX`] alone
/// without a token (the name every release before tokens used), else
/// `__faucet_ovw_<token>`.
pub fn overwrite_staging_suffix(run: Option<&str>) -> String {
    match run {
        Some(token) => format!("{OVERWRITE_STAGING_SUFFIX}_{token}"),
        None => OVERWRITE_STAGING_SUFFIX.to_string(),
    }
}

/// The run token of `name` when it is a tokened staging of `table`
/// (`<table>__faucet_ovw_<token>`, compared ignoring ASCII case), lowercased;
/// `None` for any other name, including the untokened staging.
pub fn overwrite_staging_token(table: &str, name: &str) -> Option<String> {
    let prefix = overwrite_staging_prefix(table);
    let token = (name.len() == prefix.len() + OVERWRITE_RUN_TOKEN_LEN
        && name.is_char_boundary(prefix.len())
        && name[..prefix.len()].eq_ignore_ascii_case(&prefix))
    .then(|| name[prefix.len()..].to_ascii_lowercase())?;
    is_overwrite_run_token(&token).then_some(token)
}

/// Whether `name` is the tokened staging of `table` that another run left
/// behind long enough ago ([`ABANDONED_OVERWRITE_STAGING`]) to be dropped:
/// `<table>__faucet_ovw_<token>` with a token other than `own`, started
/// before `now_secs` minus the threshold. Names compare ignoring ASCII case
/// (a catalog may fold them). The untokened staging and the mid-swap
/// `__faucet_ovw_old` relation are never matched here.
pub fn abandoned_overwrite_staging(
    table: &str,
    name: &str,
    own: Option<&str>,
    now_secs: u64,
) -> bool {
    let Some(token) = overwrite_staging_token(table, name) else {
        return false;
    };
    overwrite_run_abandoned(&token, own, now_secs)
}

/// Whether overwrite run `token` belongs to another run than `own` that
/// started more than [`ABANDONED_OVERWRITE_STAGING`] before `now_secs`: its
/// staging is a crashed run's and may be dropped. For a backend whose staging
/// names do not follow `<table>__faucet_ovw_<token>`.
pub fn overwrite_run_abandoned(token: &str, own: Option<&str>, now_secs: u64) -> bool {
    if own.is_some_and(|o| o == token) {
        return false;
    }
    let Some(started) = overwrite_run_started(token) else {
        return false;
    };
    // Tokens keep 32 bits of seconds. A start less than half the range
    // ahead of now is another host's fast clock: live. Further ahead is the
    // previous era (the 32-bit wrap), read as one era back.
    let now = now_secs & 0xffff_ffff;
    let age = if started <= now {
        now - started
    } else if started - now < (1 << 31) {
        return false;
    } else {
        now + (1 << 32) - started
    };
    age > ABANDONED_OVERWRITE_STAGING.as_secs()
}

/// Length of the `__h:` + 64 hex-digit SHA-256 suffix appended to a shortened
/// scope.
const SCOPE_DIGEST_LEN: usize = 4 + 64;

/// Fit a watermark scope into a length-capped, indexable key column.
///
/// The scope is the pipeline state key — `{name}::{row}` for a root, plus
/// `::{parent_record_key}` for a child — and a child's key comes from *record
/// data*, so it has no length bound. The SQL sinks store it as a PRIMARY KEY, and
/// a key column cannot be unbounded (MySQL's index limit, SQL Server's 900-byte
/// key budget), so an over-long scope either errors or — under a non-strict MySQL
/// `sql_mode` — is **truncated**, silently collapsing two distinct rows onto one
/// watermark so one row's committed token suppresses the other's pages (#456 L1).
///
/// Scopes at or under `max` are returned verbatim, so every watermark written
/// before this existed still resolves. A longer one is replaced by a
/// deterministic, collision-resistant digest form (`__h:<64-hex>`), which is
/// stable across restarts — the only property the watermark needs.
pub fn scope_key(scope: &str, max: usize) -> String {
    if scope.len() <= max {
        return scope.to_owned();
    }
    use sha2::Digest;
    let digest = sha2::Sha256::digest(scope.as_bytes());
    let h: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    // Keep as much of the readable head as fits, so an operator inspecting the
    // watermark table can still tell which pipeline a row belongs to. Truncate on
    // a char boundary — a scope may hold non-ASCII.
    let room = max.saturating_sub(SCOPE_DIGEST_LEN);
    let mut head = 0usize;
    for (i, _) in scope.char_indices() {
        if i > room {
            break;
        }
        head = i;
    }
    let shortened = format!("{}__h:{h}", &scope[..head]);
    tracing::debug!(
        scope_len = scope.len(),
        max,
        "exactly-once scope exceeds the sink's key-column width; shortening with a digest"
    );
    shortened
}

/// The shortened form [`scope_key`] produced before faucet-core 1.13 (an
/// FNV-1a digest), for a sink to read and retire a watermark written then
/// (#862 M-017). `None` when `scope` fits in `max`: that form never changed.
pub fn legacy_scope_key(scope: &str, max: usize) -> Option<String> {
    const LEGACY_DIGEST_LEN: usize = 4 + 16;
    if scope.len() <= max {
        return None;
    }
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in scope.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x1000_0000_01b3);
    }
    let room = max.saturating_sub(LEGACY_DIGEST_LEN);
    let mut head = 0usize;
    for (i, _) in scope.char_indices() {
        if i > room {
            break;
        }
        head = i;
    }
    Some(format!("{}__h:{h:016x}", &scope[..head]))
}

#[cfg(test)]
mod tests {
    #[test]
    fn an_unreadable_page_token_is_behind() {
        use super::*;
        let stored = format_token(3);
        assert!(matches!(
            check_watermark(Some(&stored), "not-a-token"),
            WatermarkCheck::Behind
        ));
    }

    #[test]
    fn resume_bookmark_peels_only_the_exactly_once_wrapper() {
        use super::resume_bookmark;
        use serde_json::json;
        assert_eq!(
            resume_bookmark(wrap_state(Some(&json!({"lsn": 9})), 4)),
            Some(json!({"lsn": 9}))
        );
        assert_eq!(resume_bookmark(wrap_state(None, 4)), None);
        assert_eq!(resume_bookmark(json!("2026")), Some(json!("2026")));
        assert_eq!(resume_bookmark(Value::Null), Some(Value::Null));
        let not_eo = json!({"__faucet_eo": 2, "bookmark": 1});
        assert_eq!(resume_bookmark(not_eo.clone()), Some(not_eo));
    }

    #[test]
    fn only_an_exact_token_counts_as_this_pages_commit() {
        let bm = serde_json::json!({"o": 5});
        let ours = format_token_with_bookmark(7, Some(&bm));
        let theirs = format_token_with_bookmark(7, Some(&serde_json::json!({"o": 9})));
        assert_eq!(check_watermark(None, &ours), WatermarkCheck::Behind);
        assert_eq!(check_watermark(Some(""), &ours), WatermarkCheck::Behind);
        assert_eq!(
            check_watermark(Some(&format_token(6)), &ours),
            WatermarkCheck::Behind
        );
        assert_eq!(
            check_watermark(Some(&ours), &ours),
            WatermarkCheck::Committed
        );
        assert_eq!(check_watermark(Some(&theirs), &ours), WatermarkCheck::Ahead);
        assert_eq!(
            check_watermark(Some(&format_token_with_bookmark(8, Some(&bm))), &ours),
            WatermarkCheck::Ahead
        );
        assert_eq!(
            check_watermark(Some(&format_token(7)), &ours),
            WatermarkCheck::Committed
        );
        assert_eq!(
            check_watermark(Some(&format_token(8)), &ours),
            WatermarkCheck::Ahead
        );
        let err = watermark_ahead_error("p::r", &ours);
        assert!(!err.is_retriable());
        assert!(err.to_string().contains("at or past page 7"), "{err}");
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn token_round_trips_and_orders_lexicographically() {
        assert_eq!(format_token(42).len(), TOKEN_WIDTH);
        assert_eq!(parse_token(&format_token(42)), Some(42));
        assert_eq!(parse_token(&format_token(0)), Some(0));
        assert_eq!(parse_token(&format_token(u64::MAX)), Some(u64::MAX));
        assert!(format_token(9) < format_token(10));
        assert!(format_token(2) < format_token(1000));
    }

    #[test]
    fn parse_token_rejects_garbage() {
        assert_eq!(parse_token("abc"), None);
        assert_eq!(parse_token(""), None);
    }

    #[test]
    fn wrap_then_unwrap_preserves_bookmark_and_seq() {
        let bm = json!({"lsn": "0/16B2D58"});
        let wrapped = wrap_state(Some(&bm), 7);
        let (got_bm, got_seq) = unwrap_state(&wrapped);
        assert_eq!(got_bm, Some(bm));
        assert_eq!(got_seq, 7);
    }

    #[test]
    fn wrap_none_bookmark_unwraps_to_none() {
        let wrapped = wrap_state(None, 3);
        let (got_bm, got_seq) = unwrap_state(&wrapped);
        assert_eq!(got_bm, None);
        assert_eq!(got_seq, 3);
    }

    #[test]
    fn legacy_bare_bookmark_unwraps_with_seq_zero() {
        let (bm, seq) = unwrap_state(&json!("2024-12-01"));
        assert_eq!(bm, Some(json!("2024-12-01")));
        assert_eq!(seq, 0);
        let (bm2, seq2) = unwrap_state(&json!({"updated_at": "2024-12-01"}));
        assert_eq!(bm2, Some(json!({"updated_at": "2024-12-01"})));
        assert_eq!(seq2, 0);
    }

    #[test]
    fn object_with_non_sentinel_marker_is_treated_as_bare_bookmark() {
        // A legacy/user object that merely contains the key must NOT be misread
        // as an EO wrapper — only the typed sentinel `1` counts.
        let v = json!({"__faucet_eo": null, "offset": 500});
        let (bm, seq) = unwrap_state(&v);
        assert_eq!(bm, Some(v));
        assert_eq!(seq, 0);
    }

    #[test]
    fn null_value_unwraps_to_none_seq_zero() {
        let (bm, seq) = unwrap_state(&json!(null));
        assert_eq!(bm, None);
        assert_eq!(seq, 0);
    }

    #[test]
    fn token_with_bookmark_round_trips() {
        let bm = json!({"partition_offsets": [{"topic": "t", "partition": 0, "offset": 42}]});
        let token = format_token_with_bookmark(7, Some(&bm));
        assert!(token.starts_with(&format_token(7)));
        assert_eq!(parse_token(&token), Some(7));
        let (seq, parsed_bm) = parse_token_parts(&token).unwrap();
        assert_eq!(seq, 7);
        assert_eq!(parsed_bm, Some(bm));
    }

    #[test]
    fn token_with_no_bookmark_is_bare_and_back_compatible() {
        assert_eq!(format_token_with_bookmark(3, None), format_token(3));
        let (seq, bm) = parse_token_parts(&format_token(3)).unwrap();
        assert_eq!((seq, bm), (3, None));
    }

    #[test]
    fn token_with_bookmark_orders_lexicographically_on_prefix() {
        // The fixed-width numeric prefix keeps lexicographic order meaningful
        // even with an embedded bookmark (kafka side-topic folding compares
        // parsed sequences, but SQL MAX() naturally works too).
        let a = format_token_with_bookmark(9, Some(&json!({"o": 1})));
        let b = format_token_with_bookmark(10, Some(&json!({"o": 2})));
        assert!(a < b);
    }

    #[test]
    fn parse_token_parts_tolerates_garbage() {
        assert_eq!(parse_token_parts("abc"), None);
        assert_eq!(parse_token_parts(""), None);
        // Bad JSON suffix: sequence survives, bookmark is dropped.
        let (seq, bm) = parse_token_parts("00000000000000000005#{not json").unwrap();
        assert_eq!((seq, bm), (5, None));
        // parse_token ignores the suffix entirely.
        assert_eq!(parse_token("00000000000000000005#{not json"), Some(5));
    }

    #[test]
    fn derive_guarantee_prefers_atomic_then_keyed_then_at_least_once() {
        use ReplayGuarantee::*;
        let base = GuaranteeInputs {
            replay: Deterministic,
            sink_atomic: true,
            keyed_upsert_configured: false,
            durable_state: true,
            dlq: false,
        };
        assert_eq!(
            derive_delivery_guarantee(&base),
            DeliveryGuarantee::EffectivelyOnce(EffectivelyOnceMechanism::AtomicWatermark)
        );
        // Atomic path degrades without deterministic replay…
        let non_det = GuaranteeInputs {
            replay: NonDeterministic,
            ..base
        };
        assert_eq!(
            derive_delivery_guarantee(&non_det),
            DeliveryGuarantee::AtLeastOnce
        );
        // …but keyed upsert rescues it, source-independent.
        let keyed = GuaranteeInputs {
            keyed_upsert_configured: true,
            ..non_det
        };
        assert_eq!(
            derive_delivery_guarantee(&keyed),
            DeliveryGuarantee::EffectivelyOnce(EffectivelyOnceMechanism::KeyedUpsert)
        );
        // A DLQ or missing durable state disables atomic; keyed still applies.
        let dlq = GuaranteeInputs {
            dlq: true,
            keyed_upsert_configured: true,
            ..base
        };
        assert_eq!(
            derive_delivery_guarantee(&dlq),
            DeliveryGuarantee::EffectivelyOnce(EffectivelyOnceMechanism::KeyedUpsert)
        );
        let mem_state = GuaranteeInputs {
            durable_state: false,
            ..base
        };
        assert_eq!(
            derive_delivery_guarantee(&mem_state),
            DeliveryGuarantee::AtLeastOnce
        );
    }

    #[test]
    fn guarantee_display_is_human_readable() {
        assert_eq!(DeliveryGuarantee::AtLeastOnce.to_string(), "at-least-once");
        assert_eq!(
            DeliveryGuarantee::EffectivelyOnce(EffectivelyOnceMechanism::AtomicWatermark)
                .to_string(),
            "effectively-once (atomic watermark)"
        );
        assert_eq!(
            DeliveryGuarantee::EffectivelyOnce(EffectivelyOnceMechanism::KeyedUpsert).to_string(),
            "effectively-once (keyed upsert)"
        );
    }

    #[test]
    fn capability_enums_default_to_weakest() {
        assert_eq!(
            ReplayGuarantee::default(),
            ReplayGuarantee::NonDeterministic
        );
        assert_eq!(SinkGuarantee::default(), SinkGuarantee::AtLeastOnce);
    }

    #[test]
    fn delivery_mode_serde_is_snake_case_and_defaults_at_least_once() {
        assert_eq!(DeliveryMode::default(), DeliveryMode::AtLeastOnce);
        assert_eq!(
            serde_json::to_string(&DeliveryMode::ExactlyOnce).unwrap(),
            "\"exactly_once\""
        );
        let m: DeliveryMode = serde_json::from_str("\"at_least_once\"").unwrap();
        assert_eq!(m, DeliveryMode::AtLeastOnce);
    }

    #[test]
    fn overwrite_staging_suffixes_are_pinned() {
        // These are on-the-wire relation names: a live destination staged under
        // the old spelling would be stranded (and the new spelling's relation
        // dropped) if either value ever moved.
        assert_eq!(OVERWRITE_STAGING_SUFFIX, "__faucet_ovw");
        assert_eq!(OVERWRITE_STAGING_OLD_SUFFIX, "__faucet_ovw_old");
        assert_ne!(OVERWRITE_STAGING_SUFFIX, OVERWRITE_STAGING_OLD_SUFFIX);
        // An orphan sweep matching the base suffix as a prefix must also catch
        // the mid-swap relation.
        assert!(OVERWRITE_STAGING_OLD_SUFFIX.starts_with(OVERWRITE_STAGING_SUFFIX));
    }
}

#[cfg(test)]
mod overwrite_run_tests {
    use super::*;

    #[test]
    fn tokens_are_short_hex_and_record_their_start() {
        let t = new_overwrite_run_token();
        assert!(is_overwrite_run_token(&t), "{t}");
        assert_ne!(t, new_overwrite_run_token());
        let t = overwrite_run_token_at(0x6700_0000, "abcdef");
        assert_eq!(t, "67000000abcdef");
        assert_eq!(overwrite_run_started(&t), Some(0x6700_0000));
        for bad in [
            "",
            "67000000abcdeg",
            "67000000ABCDEF",
            "67000000abcde",
            "old",
        ] {
            assert!(!is_overwrite_run_token(bad), "{bad}");
        }
        assert_eq!(overwrite_staging_suffix(None), "__faucet_ovw");
        assert!(check_overwrite_run_token(&t).is_ok());
        assert!(check_overwrite_run_token("../x").is_err());
        assert_eq!(overwrite_staging_prefix("t"), "t__faucet_ovw_");
        assert_eq!(like_literal("a_b%c\\", '\\'), "a\\_b\\%c\\\\");
        assert_eq!(
            overwrite_staging_suffix(Some(&t)),
            "__faucet_ovw_67000000abcdef"
        );
    }

    #[test]
    fn only_another_runs_old_staging_is_abandoned() {
        let day = ABANDONED_OVERWRITE_STAGING.as_secs();
        let start = 0x6700_0000u64;
        let old = format!("t__faucet_ovw_{}", overwrite_run_token_at(start, "aaaaaa"));
        assert!(abandoned_overwrite_staging(
            "t",
            &old,
            None,
            start + day + 1
        ));
        assert!(abandoned_overwrite_staging(
            "T",
            &old.to_uppercase(),
            None,
            start + day + 1
        ));
        // Young: a run may still be using it.
        assert!(!abandoned_overwrite_staging("t", &old, None, start + day));
        // Our own staging is never another run's.
        assert!(!abandoned_overwrite_staging(
            "t",
            &old,
            Some("67000000aaaaaa"),
            start + 2 * day
        ));
        assert_eq!(
            overwrite_staging_token("t", "T__FAUCET_OVW_67000000AAAAAA").as_deref(),
            Some("67000000aaaaaa")
        );
        assert_eq!(overwrite_staging_token("t", "t__faucet_ovw"), None);
        assert!(overwrite_run_abandoned(
            "67000000aaaaaa",
            None,
            start + 2 * day
        ));
        assert!(!overwrite_run_abandoned(
            "67000000aaaaaa",
            Some("67000000aaaaaa"),
            start + 2 * day
        ));
        assert!(!overwrite_run_abandoned("nope", None, start + 2 * day));
        // Not a tokened staging of this table.
        for name in [
            "t__faucet_ovw",
            "t__faucet_ovw_old",
            "tt__faucet_ovw_67000000aaaaaa",
            "t__faucet_ovw_67000000aaaaaa_x",
            "t__faucet_ovw_zzzzzzzzaaaaaa",
        ] {
            assert!(
                !abandoned_overwrite_staging("t", name, None, start + 2 * day),
                "{name}"
            );
        }
        // A token past a 32-bit wrap is one era old, not in the future.
        let late = format!(
            "t__faucet_ovw_{}",
            overwrite_run_token_at(0xffff_ff00, "bbbbbb")
        );
        assert!(abandoned_overwrite_staging(
            "t",
            &late,
            None,
            (1 << 32) + day
        ));
    }

    /// A token stamped ahead of this host's clock is another instance's fast
    /// clock, so its run is live — never "one era old" and dropped (#934).
    #[test]
    fn a_token_from_a_fast_clock_is_live() {
        let start = 0x6700_0000u64;
        let token = overwrite_run_token_at(start, "cccccc");
        for behind in [1, 3600, ABANDONED_OVERWRITE_STAGING.as_secs() * 4] {
            assert!(
                !overwrite_run_abandoned(&token, None, start - behind),
                "{behind}s behind"
            );
        }
        assert!(ABANDONED_OVERWRITE_STAGING.as_secs() >= 7 * 24 * 60 * 60);
    }
}

#[cfg(test)]
mod scope_key_tests {
    use super::*;

    /// #456 L1: the SQL sinks store the scope as a length-capped PRIMARY KEY, so
    /// a long child scope (its key comes from record data and has no bound) either
    /// errored or — under a non-strict MySQL sql_mode — truncated, collapsing two
    /// rows onto one watermark.
    #[test]
    fn scope_key_passes_short_scopes_through_and_shortens_long_ones() {
        // Backwards compatible: anything that fit before is returned verbatim, so
        // watermarks written before this existed still resolve.
        assert_eq!(scope_key("pipe::row", 255), "pipe::row");
        let exactly = "x".repeat(255);
        assert_eq!(scope_key(&exactly, 255), exactly);

        // Over the cap: shortened, and within the cap.
        let long = format!("pipe::row::{}", "k".repeat(400));
        let key = scope_key(&long, 255);
        assert!(key.len() <= 255, "len {}", key.len());
        assert_ne!(key, long);
        // Keeps a readable head so the row is still attributable.
        assert!(key.starts_with("pipe::row::"), "{key}");
        assert!(key.contains("__h:"), "{key}");
    }

    #[test]
    fn scope_key_is_deterministic_and_distinguishes_scopes() {
        let a = format!("pipe::row::{}", "a".repeat(400));
        let b = format!("pipe::row::{}", "b".repeat(400));
        // Stable across calls — the watermark must resolve after a restart.
        assert_eq!(scope_key(&a, 255), scope_key(&a, 255));
        // Two distinct scopes must not collide onto one watermark. Under plain
        // truncation both of these would become the same 255-char prefix.
        assert_ne!(scope_key(&a, 255), scope_key(&b, 255));
        assert_eq!(&a[..255], &format!("pipe::row::{}", "a".repeat(400))[..255]);
    }

    #[test]
    fn scope_key_digest_is_sha256() {
        let long = format!("pipe::row::{}", "k".repeat(400));
        let key = scope_key(&long, 255);
        let (_, digest) = key.rsplit_once("__h:").unwrap();
        assert_eq!(digest.len(), 64);
        assert_eq!(
            &digest[..16],
            "4c5c3b297497a0a0",
            "pinned: a changed digest strands every shortened watermark"
        );
    }

    #[test]
    fn legacy_scope_key_reproduces_the_fnv_form() {
        assert_eq!(legacy_scope_key("short", 64), None);
        let long = "p::row::".to_string() + &"x".repeat(100);
        let legacy = legacy_scope_key(&long, 64).unwrap();
        assert!(legacy.len() <= 64, "{legacy}");
        assert!(legacy.starts_with("p::row::"), "{legacy}");
        let digest = legacy.rsplit_once("__h:").unwrap().1;
        assert_eq!(digest.len(), 16);
        assert_ne!(legacy, scope_key(&long, 64));
        assert_eq!(
            legacy_scope_key("é".repeat(40).as_str(), 30).unwrap().len(),
            4 + 16 + 10
        );
    }

    #[test]
    fn scope_key_truncates_on_a_char_boundary() {
        // A multi-byte head must not be split mid-character (that would panic).
        let long = format!("pipé::{}", "é".repeat(400));
        let key = scope_key(&long, 255);
        assert!(key.len() <= 255);
        assert!(key.contains("__h:"), "{key}");
    }
}

/// The key a width-unlimited watermark store files a scope's token under when
/// the destination qualifies it (R321): `scope` itself without a qualifier,
/// else `{scope}\u{1f}{qualifier}`. A width-limited store shortens the result
/// with [`scope_key`]. Pure.
pub fn token_store_scope(scope: &str, qualifier: Option<&str>) -> String {
    match qualifier {
        Some(q) => format!("{scope}\u{1f}{q}"),
        None => scope.to_string(),
    }
}

/// What to do about a watermark an earlier release stored under the
/// unqualified key. See [`plan_adoption`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Adoption {
    /// The qualified key is authoritative, or the legacy token is harmless.
    Nothing,
    /// Copy the legacy token into the qualified key (advance-only).
    Adopt,
    /// Neither adopting nor ignoring is safe: stop with this message.
    Refuse(String),
}

/// Decide the fate of a legacy (unqualified) watermark. Pure.
///
/// - the qualified token's sequence is at or above the legacy one, or there is
///   no legacy token, or the legacy sequence is at or below the state store's
///   (`start_seq`, which is ahead, so ignoring it cannot duplicate a page):
///   nothing to do;
/// - the legacy sequence is exactly `start_seq + 1` (the crash window of a
///   release that wrote its page and then died before the state store moved):
///   adopt it when the destination is static, refuse otherwise (the token may
///   belong to another destination);
/// - the legacy sequence is further ahead: refuse whatever the destination, it
///   may be another writer's token under the same scope (the collision this
///   qualification exists to end), and adopting it would re-anchor the source
///   past pages this sink never wrote.
pub fn plan_adoption(
    connector: &str,
    scope: &str,
    qualified_seq: Option<u64>,
    legacy_seq: Option<u64>,
    start_seq: u64,
    destination_static: bool,
) -> Adoption {
    let Some(legacy) = legacy_seq else {
        return Adoption::Nothing;
    };
    if qualified_seq.is_some_and(|q| q >= legacy) || legacy <= start_seq {
        return Adoption::Nothing;
    }
    if legacy == start_seq + 1 {
        if destination_static {
            return Adoption::Adopt;
        }
        return Adoption::Refuse(format!(
            "the {connector} destination holds a watermark for scope {scope:?} at page {legacy}, \
             ahead of the state store (page {start_seq}), and the sink destination is not static \
             (it contains run-time tokens or params), so the watermark may belong to another \
             destination. Reset the state, make the destination static, or delete the legacy \
             `_faucet_commit_token` row for this scope"
        ));
    }
    Adoption::Refuse(format!(
        "the {connector} destination holds a watermark for scope {scope:?} at page {legacy} \
         (the legacy `_faucet_commit_token` row), more than one page ahead of the state store \
         (page {start_seq}); it may be another writer's token under the same scope, so it is not \
         adopted. Either restore the state store to its previous position, or remove the legacy \
         token row to resume from the state store's position"
    ))
}

/// Run [`plan_adoption`] for `sink` before an exactly-once resume: read the
/// qualified token and the legacy one, adopt or refuse as decided, and count
/// the outcome. Does nothing for a sink with no legacy token (no qualified key,
/// or no legacy row). The legacy row is never deleted.
pub async fn adopt_legacy_watermark(
    sink: &dyn crate::Sink,
    scope: &str,
    start_seq: u64,
    destination_static: bool,
) -> Result<(), crate::FaucetError> {
    let connector = sink.connector_name();
    let Some(legacy) = sink.legacy_committed_token(scope).await? else {
        return Ok(());
    };
    #[allow(deprecated)] // the engine still drives legacy sinks through this hook until 3b
    let qualified = sink.last_committed_token(scope).await?;
    let decision = plan_adoption(
        connector,
        scope,
        qualified.as_deref().and_then(parse_token),
        parse_token(&legacy),
        start_seq,
        destination_static,
    );
    let outcome = match &decision {
        Adoption::Adopt => "adopted",
        Adoption::Refuse(_) => "refused",
        _ => "ignored",
    };
    metrics::counter!(
        "faucet_commit_token_adoptions_total",
        "connector" => connector.to_string(),
        "outcome" => outcome
    )
    .increment(1);
    match decision {
        Adoption::Adopt => {
            tracing::info!(
                connector,
                scope,
                legacy_seq = parse_token(&legacy),
                state_seq = start_seq,
                "adopting the legacy exactly-once watermark into the destination-qualified key"
            );
            sink.adopt_legacy_token(scope, &legacy).await
        }
        Adoption::Refuse(msg) => Err(crate::FaucetError::State(msg)),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod adoption_tests {
    use super::*;

    /// A sink holding a legacy and a qualified token, recording an adoption.
    struct Held {
        legacy: Option<String>,
        qualified: Option<String>,
        adopted: std::sync::Mutex<Option<String>>,
    }

    #[async_trait::async_trait]
    impl crate::Sink for Held {
        async fn write_batch(&self, r: &[serde_json::Value]) -> Result<usize, crate::FaucetError> {
            Ok(r.len())
        }
        async fn legacy_committed_token(
            &self,
            _scope: &str,
        ) -> Result<Option<String>, crate::FaucetError> {
            Ok(self.legacy.clone())
        }
        async fn last_committed_token(
            &self,
            _scope: &str,
        ) -> Result<Option<String>, crate::FaucetError> {
            Ok(self.qualified.clone())
        }
        async fn adopt_legacy_token(
            &self,
            _scope: &str,
            token: &str,
        ) -> Result<(), crate::FaucetError> {
            *self.adopted.lock().unwrap() = Some(token.to_string());
            Ok(())
        }
    }

    #[tokio::test]
    async fn adopt_legacy_watermark_adopts_refuses_or_ignores() {
        let held = |legacy: Option<u64>| Held {
            legacy: legacy.map(format_token),
            qualified: None,
            adopted: std::sync::Mutex::new(None),
        };
        // No legacy row: nothing to do.
        let none = held(None);
        adopt_legacy_watermark(&none, "k", 4, true).await.unwrap();
        assert!(none.adopted.lock().unwrap().is_none());
        // One page ahead, static: adopted.
        let one = held(Some(5));
        adopt_legacy_watermark(&one, "k", 4, true).await.unwrap();
        assert_eq!(
            one.adopted.lock().unwrap().as_deref(),
            Some(format_token(5).as_str())
        );
        // Further ahead: refused with a state error, nothing adopted.
        let far = held(Some(9));
        let err = adopt_legacy_watermark(&far, "k", 4, true)
            .await
            .unwrap_err();
        assert!(matches!(err, crate::FaucetError::State(_)), "{err}");
        assert!(far.adopted.lock().unwrap().is_none());
        // At or below the state store: ignored.
        let behind = held(Some(3));
        adopt_legacy_watermark(&behind, "k", 4, true).await.unwrap();
        assert!(behind.adopted.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn reconcile_raises_a_bare_sequence_and_refuses_a_wide_count_skip() {
        let unordered = |_: &serde_json::Value, _: &serde_json::Value| None::<bool>;
        // A bare state has no sequence of its own: a legacy watermark only
        // raises the start sequence, and the bookmark stays.
        let legacy = Held {
            legacy: Some(format_token(7)),
            qualified: None,
            adopted: std::sync::Mutex::new(None),
        };
        let out = reconcile(
            &legacy,
            unordered,
            "k",
            StateShape::Bare,
            Some(serde_json::json!(1)),
            2,
            true,
        )
        .await
        .unwrap();
        assert_eq!(out.seq, 7);
        assert_eq!(out.bookmark, Some(serde_json::json!(1)));
        assert!(!out.token_applied);
        // A sequence-only watermark several pages ahead of an enveloped state
        // cannot be count-skipped: refused, naming the scope.
        let wide = Held {
            legacy: None,
            qualified: Some(format_token(9)),
            adopted: std::sync::Mutex::new(None),
        };
        let err = reconcile(&wide, unordered, "k", StateShape::Envelope, None, 5, true)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, crate::FaucetError::State(m) if m.contains("exactly-once: for 'k'")),
            "{err}"
        );
    }

    #[test]
    fn the_token_store_scope_is_qualified_only_when_asked() {
        assert_eq!(token_store_scope("p::r", None), "p::r");
        assert_eq!(token_store_scope("p::r", Some("db.t")), "p::r\u{1f}db.t");
        assert_ne!(
            token_store_scope("p::r", Some("db.a")),
            token_store_scope("p::r", Some("db.b"))
        );
    }

    /// Every cell of the adoption decision, including the owner's rule: a legacy
    /// token above state + 1 is refused even for a static destination.
    #[test]
    fn the_adoption_decision_table() {
        let d = |q, l, s, st| plan_adoption("pg", "k", q, l, s, st);
        // No legacy token, or the state store is already at or past it.
        assert_eq!(d(None, None, 5, true), Adoption::Nothing);
        assert_eq!(d(None, Some(5), 5, true), Adoption::Nothing);
        assert_eq!(d(None, Some(3), 5, false), Adoption::Nothing);
        // The qualified key is authoritative once at or above the legacy seq.
        assert_eq!(d(Some(6), Some(6), 5, true), Adoption::Nothing);
        assert_eq!(d(Some(9), Some(6), 5, false), Adoption::Nothing);
        // Crash window (legacy == state + 1): adopt when static, refuse when not.
        assert_eq!(d(None, Some(6), 5, true), Adoption::Adopt);
        assert_eq!(d(Some(5), Some(6), 5, true), Adoption::Adopt);
        assert!(
            matches!(d(None, Some(6), 5, false), Adoption::Refuse(m) if m.contains("not static"))
        );
        // Further ahead: refused whatever the destination.
        for st in [true, false] {
            match d(None, Some(8), 5, st) {
                Adoption::Refuse(m) => {
                    assert!(m.contains("page 8") && m.contains("page 5"), "{m}");
                    assert!(
                        m.contains("restore the state store") && m.contains("remove the legacy"),
                        "{m}"
                    );
                }
                other => panic!("{other:?}"),
            }
        }
    }

    /// Text order of fixed-width tokens is sequence order, with or without a
    /// bookmark suffix (what the advance-only adoption compares).
    #[test]
    fn token_text_order_is_sequence_order() {
        let a = format_token(9);
        let b = format_token_with_bookmark(10, Some(&serde_json::json!({"pos": 1})));
        assert!(a < b);
        assert!(
            format_token_with_bookmark(9, Some(&serde_json::json!({"pos": 99}))) < format_token(10)
        );
    }
}

#[cfg(test)]
mod resume_tests {
    use super::*;
    use serde_json::json;

    fn le(a: &Value, b: &Value) -> Option<bool> {
        Some(a.as_i64()? <= b.as_i64()?)
    }

    fn none(_: &Value, _: &Value) -> Option<bool> {
        None
    }

    fn decide(
        shape: StateShape,
        state_bm: Option<Value>,
        state_seq: u64,
        token: &TokenView,
    ) -> Resume {
        resume_decision(shape, state_bm.as_ref(), state_seq, token, le)
    }

    #[test]
    fn a_state_is_classified_by_what_wrote_it() {
        assert_eq!(classify_state(None), (StateShape::Absent, None, 0));
        assert_eq!(
            classify_state(Some(&Value::Null)),
            (StateShape::Absent, None, 0),
            "a stored null is absent"
        );
        assert_eq!(
            classify_state(Some(&json!("pos"))),
            (StateShape::Bare, Some(json!("pos")), 0)
        );
        let env = wrap_state(Some(&json!(7)), 3);
        assert_eq!(
            classify_state(Some(&env)),
            (StateShape::Envelope, Some(json!(7)), 3)
        );
        assert_eq!(
            classify_state(Some(&wrap_state(None, 4))),
            (StateShape::Envelope, None, 4)
        );
    }

    #[test]
    fn a_token_is_read_leniently() {
        assert_eq!(token_view(None), TokenView::None);
        assert_eq!(token_view(Some("garbage")), TokenView::None);
        assert_eq!(token_view(Some(&format_token(3))), TokenView::SeqOnly(3));
        let bookmarked = format_token_with_bookmark(4, Some(&json!({"p": 1})));
        assert_eq!(
            token_view(Some(&bookmarked)),
            TokenView::Bookmarked(4, json!({"p": 1}))
        );
        // A truncated or non-JSON suffix follows the sequence-only rows.
        let truncated = format!("{}#{{\"p\":", format_token(5));
        assert_eq!(token_view(Some(&truncated)), TokenView::SeqOnly(5));
    }

    #[test]
    fn every_row_of_the_resume_table() {
        use StateShape::{Absent, Bare, Envelope};
        let bm = |n: i64, seq| TokenView::Bookmarked(seq, json!(n));
        // No token, or the sink is not ahead.
        assert_eq!(
            decide(Envelope, Some(json!(5)), 3, &TokenView::None),
            Resume::Nothing
        );
        assert_eq!(
            decide(Envelope, Some(json!(5)), 3, &bm(9, 3)),
            Resume::Nothing
        );
        assert_eq!(
            decide(Bare, Some(json!(5)), 0, &TokenView::SeqOnly(0)),
            Resume::Nothing
        );
        assert_eq!(decide(Absent, None, 0, &TokenView::None), Resume::Nothing);
        // Absent / Envelope + bookmarked and ahead: the token anchors, a stored
        // null never restarts from scratch while the sink holds a position.
        assert_eq!(
            decide(Envelope, Some(json!(5)), 3, &bm(9, 4)),
            Resume::ApplyToken
        );
        assert_eq!(decide(Absent, None, 0, &bm(9, 4)), Resume::ApplyToken);
        // Bare + bookmarked and ahead: decided by the position order.
        assert_eq!(
            decide(Bare, Some(json!(5)), 0, &bm(9, 4)),
            Resume::ApplyToken
        );
        assert_eq!(
            decide(Bare, Some(json!(9)), 0, &bm(9, 4)),
            Resume::ApplyToken
        );
        assert_eq!(
            decide(Bare, Some(json!(50)), 0, &bm(9, 4)),
            Resume::KeepStateAdoptSeq
        );
        // A source that cannot order positions never rewinds a bare state.
        assert_eq!(
            resume_decision(Bare, Some(&json!(5)), 0, &bm(9, 4), none),
            Resume::KeepStateAdoptSeq
        );
        // Bare + seq-only: never refused, never skipped.
        assert_eq!(
            decide(Bare, Some(json!(5)), 0, &TokenView::SeqOnly(8)),
            Resume::KeepStateAdoptSeq
        );
        // Absent / Envelope + seq-only: one page is the legacy count-skip,
        // two or more are refused.
        assert_eq!(
            decide(Envelope, Some(json!(5)), 3, &TokenView::SeqOnly(4)),
            Resume::CountSkip
        );
        assert_eq!(
            decide(Absent, None, 0, &TokenView::SeqOnly(1)),
            Resume::CountSkip
        );
        let refused = decide(Envelope, Some(json!(5)), 3, &TokenView::SeqOnly(5));
        assert!(
            matches!(&refused, Resume::Refuse(m) if m.contains("seq 5") && m.contains("2 pages")),
            "{refused:?}"
        );
        assert!(matches!(
            decide(Absent, None, 0, &TokenView::SeqOnly(9)),
            Resume::Refuse(_)
        ));
    }

    #[test]
    fn the_count_skip_guard_allows_one_page_and_counts_it() {
        // Bookmarked tokens never reach the skip; nothing ahead is fine.
        assert!(count_skip_check("k", "p", "r", 9, 0, true).is_ok());
        assert!(count_skip_check("k", "p", "r", 3, 3, false).is_ok());
        assert!(count_skip_check("k", "p", "r", 2, 3, false).is_ok());
        assert!(
            count_skip_check("k", "p", "r", 4, 3, false).is_ok(),
            "gap 1"
        );
        for committed in [5, 8] {
            let err = count_skip_check("k", "p", "r", committed, 3, false)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("'k'") && err.contains("resume position"),
                "{err}"
            );
        }
        describe();
    }
}
